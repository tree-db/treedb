package db

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"math"
	"os"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"

	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/valuelog"
)

func e5MakeVectorPayload(i int) []byte {
	buf := make([]byte, 512)
	x := uint64(i+1) * 0x9e3779b97f4a7c15
	for j := 0; j < len(buf); j += 4 {
		x ^= x << 13
		x ^= x >> 7
		x ^= x << 17
		bits := uint32(0x3f800000) | uint32(x&0x000fffff)
		binary.LittleEndian.PutUint32(buf[j:j+4], bits)
	}
	return buf
}

func e5WriteSealedSegmentWithFrameK(
	t *testing.T,
	d *DB,
	lane, seq uint32,
	codec valuelog.BlockCodec,
	count, frameK int,
	makeVal func(i int) []byte,
) (uint32, *valuelog.File) {
	t.Helper()
	fileID, err := valuelog.EncodeFileID(lane, seq)
	if err != nil {
		t.Fatalf("EncodeFileID(%d,%d): %v", lane, seq, err)
	}
	vlogDir := ValueLogDirPath(d.dir)
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	segPath := vlogDir + "/" + fmt.Sprintf("value-l%d-%06d.log", lane, seq)
	w, err := valuelog.NewWriter(segPath, fileID)
	if err != nil {
		t.Fatal(err)
	}
	if codec != valuelog.BlockCodecNone {
		w.SetBlockCompression(codec, true)
	}
	if frameK <= 0 {
		frameK = 16
	}
	recs := make([]valuelog.Record, count)
	for i := range recs {
		recs[i] = valuelog.Record{RID: uint64(i + 1), Value: makeVal(i)}
	}
	for start := 0; start < len(recs); start += frameK {
		end := start + frameK
		if end > len(recs) {
			end = len(recs)
		}
		if _, err := w.AppendFrame(0, nil, recs[start:end]); err != nil {
			_ = w.Close()
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := d.valueLogManager.Refresh(); err != nil {
		t.Fatalf("Refresh: %v", err)
	}
	set := d.valueLogManager.CurrentSetNoRefresh()
	if set == nil {
		t.Fatal("CurrentSetNoRefresh returned nil")
	}
	t.Cleanup(func() { _ = d.valueLogManager.Release(set) })
	vf := set.Files[fileID]
	if vf == nil {
		t.Fatalf("missing valuelog.File for fileID=%d", fileID)
	}
	if vf.IsCurrentWritable() {
		t.Fatalf("expected sealed segment for fileID=%d", fileID)
	}
	return fileID, vf
}

func e5WriteSealedSegment(
	t *testing.T,
	d *DB,
	lane, seq uint32,
	codec valuelog.BlockCodec,
	count int,
	makeVal func(i int) []byte,
) (uint32, *valuelog.File) {
	t.Helper()
	return e5WriteSealedSegmentWithFrameK(t, d, lane, seq, codec, count, 16, makeVal)
}

func TestEvaluateValueLogFileRewriteCompetition_CachesLZ4AndByteSplitWinners(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(Options{
		Dir:        dir,
		Durability: DurabilityWALOffRelaxed,
		ValueLog: ValueLogOptions{
			PointerThreshold: 64,
			Compression:      ValueLogCompressionAuto,
			BlockCodec:       ValueLogBlockZSTD,
			CompressionGoal:  CompressionGoalStorageDense,
		},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	// 1. ZSTDByteSplit4 upgrade winner under GoalStorageDense / TierColdCompact
	// (where PromotionTarget is ZSTD@Better, NOT ZSTDByteSplit4).
	_, vfByteSplit := e5WriteSealedSegment(t, d, 0, 1, valuelog.BlockCodecMinLZ, 128, e5MakeVectorPayload)
	coldDenseIntent := compresspolicy.Intent{
		Goal:            compresspolicy.GoalStorageDense,
		Tier:            compresspolicy.TierColdCompact,
		CalibrationMode: compresspolicy.CalibrationDeterministicPriors,
	}

	decBS1, probedBS1, err := evaluateValueLogFileRewriteCompetition(ctx, vfByteSplit, coldDenseIntent, compresspolicy.StreamValueVLog)
	if err != nil || !probedBS1 {
		t.Fatalf("cold ByteSplit4 competition: probed=%t err=%v", probedBS1, err)
	}
	if decBS1.WinnerCodec != valuelog.BlockCodecZSTDByteSplit4 || decBS1.Promotion.Action != compresspolicy.PromotionUpgrade {
		t.Fatalf("expected ZSTDByteSplit4 upgrade winner on cold probe, got winner=%v promo=%+v", decBS1.WinnerCodec, decBS1.Promotion)
	}
	if decBS1.ProbesRun != 1 {
		t.Fatalf("cold ByteSplit4 ProbesRun=%d want 1", decBS1.ProbesRun)
	}

	// Second call must hit the 64-bit sealed decision cache with 0 probes!
	decBS2, probedBS2, err := evaluateValueLogFileRewriteCompetition(ctx, vfByteSplit, coldDenseIntent, compresspolicy.StreamValueVLog)
	if err != nil || !probedBS2 {
		t.Fatalf("warm ByteSplit4 competition: probed=%t err=%v", probedBS2, err)
	}
	if decBS2.ProbesRun != 0 {
		t.Fatalf("warm ByteSplit4 ProbesRun=%d want 0 (ProbeSegmentWithOptionsContext re-ran!)", decBS2.ProbesRun)
	}
	if decBS2.WinnerCodec != decBS1.WinnerCodec ||
		decBS2.WinnerZSTDLevel != decBS1.WinnerZSTDLevel ||
		decBS2.KeepSource != decBS1.KeepSource ||
		decBS2.Geometry.K != decBS1.Geometry.K ||
		decBS2.Promotion.Action != decBS1.Promotion.Action ||
		decBS2.Promotion.TargetCodec != decBS1.Promotion.TargetCodec ||
		decBS2.Promotion.TargetZSTDLevel != decBS1.Promotion.TargetZSTDLevel ||
		decBS2.Promotion.SkipReason != decBS1.Promotion.SkipReason ||
		decBS2.Promotion.ShouldRewrite != decBS1.Promotion.ShouldRewrite ||
		decBS2.Counters != decBS1.Counters {
		t.Fatalf("warm ByteSplit4 decision mismatch:\ncold=%+v\nwarm=%+v", decBS1, decBS2)
	}

	// evaluateValueLogFilePromotion must also return the cached ZSTDByteSplit4 winner without re-probing.
	promoBS, promoProbedBS, err := evaluateValueLogFilePromotion(ctx, vfByteSplit, coldDenseIntent)
	if err != nil || !promoProbedBS || promoBS.TargetCodec != valuelog.BlockCodecZSTDByteSplit4 || promoBS.Action != compresspolicy.PromotionUpgrade {
		t.Fatalf("warm evaluateValueLogFilePromotion(ByteSplit4) = (%+v, %t, %v)", promoBS, promoProbedBS, err)
	}

	// 2. LZ4 incumbent KeepCurrent winner under GoalStorageDense / TierColdCompact
	// (where PromotionTarget is ZSTD@Better, NOT LZ4, so legacy 32-bit CachedSealedPromotion
	// dropped LZ4 to SealedPromotionUnknown on every pass!).
	// Use K=1 single-record frames of 4094 bytes (non-4B-aligned) with a 1024B repeated header
	// (~25% compressible > MinCompressibilitySave) and 3070B per-record high-entropy tail so
	// ZSTD and LZ4 tie within < 0.2% (< 0.5% cold hysteresis margin), keeping the LZ4 incumbent!
	_, vfLZ4Keep := e5WriteSealedSegmentWithFrameK(t, d, 0, 2, valuelog.BlockCodecLZ4, 16, 1, func(i int) []byte {
		buf := make([]byte, 4094)
		for k := 0; k < 1024; k++ {
			buf[k] = 'A'
		}
		x := uint64(i+1)*0x9e3779b97f4a7c15 + 0xd1b54a32d192ed03
		for j := 1024; j < len(buf); j++ {
			x ^= x >> 12
			x ^= x << 25
			x ^= x >> 27
			buf[j] = byte((x * 0x2545f4914f6cdd1d) >> 56)
		}
		return buf
	})
	decLZ4Keep1, probedLK1, err := evaluateValueLogFileRewriteCompetition(ctx, vfLZ4Keep, coldDenseIntent, compresspolicy.StreamValueVLog)
	if err != nil || !probedLK1 {
		t.Fatalf("cold LZ4 KeepCurrent competition: probed=%t err=%v", probedLK1, err)
	}
	if decLZ4Keep1.WinnerCodec != valuelog.BlockCodecLZ4 || !decLZ4Keep1.KeepSource || decLZ4Keep1.Promotion.Action != compresspolicy.PromotionKeepCurrent {
		t.Fatalf("expected LZ4 KeepCurrent winner on cold probe, got winner=%v keep=%t promo=%+v", decLZ4Keep1.WinnerCodec, decLZ4Keep1.KeepSource, decLZ4Keep1.Promotion)
	}
	if decLZ4Keep1.ProbesRun != 1 {
		t.Fatalf("cold LZ4 KeepCurrent ProbesRun=%d want 1", decLZ4Keep1.ProbesRun)
	}

	decLZ4Keep2, probedLK2, err := evaluateValueLogFileRewriteCompetition(ctx, vfLZ4Keep, coldDenseIntent, compresspolicy.StreamValueVLog)
	if err != nil || !probedLK2 {
		t.Fatalf("warm LZ4 KeepCurrent competition: probed=%t err=%v", probedLK2, err)
	}
	if decLZ4Keep2.ProbesRun != 0 {
		t.Fatalf("warm LZ4 KeepCurrent ProbesRun=%d want 0 (ProbeSegmentWithOptionsContext re-ran!)", decLZ4Keep2.ProbesRun)
	}
	if decLZ4Keep2.WinnerCodec != valuelog.BlockCodecLZ4 ||
		!decLZ4Keep2.KeepSource ||
		decLZ4Keep2.Geometry.K != decLZ4Keep1.Geometry.K ||
		decLZ4Keep2.Promotion.Action != compresspolicy.PromotionKeepCurrent ||
		decLZ4Keep2.Promotion.TargetCodec != valuelog.BlockCodecLZ4 ||
		decLZ4Keep2.Counters != decLZ4Keep1.Counters {
		t.Fatalf("warm LZ4 KeepCurrent mismatch:\ncold=%+v\nwarm=%+v", decLZ4Keep1, decLZ4Keep2)
	}
	promoLK, promoProbedLK, err := evaluateValueLogFilePromotion(ctx, vfLZ4Keep, coldDenseIntent)
	if err != nil || !promoProbedLK || promoLK.TargetCodec != valuelog.BlockCodecLZ4 || promoLK.Action != compresspolicy.PromotionKeepCurrent {
		t.Fatalf("warm evaluateValueLogFilePromotion(LZ4 KeepCurrent) = (%+v, %t, %v)", promoLK, promoProbedLK, err)
	}

	// 3. LZ4 Upgrade winner from raw uncompressed segment when explicit/policy target is LZ4.
	_, vfLZ4Up := e5WriteSealedSegment(t, d, 0, 3, valuelog.BlockCodecNone, 96, func(i int) []byte {
		return bytes.Repeat([]byte(fmt.Sprintf(`{"trace":%04d,"op":"search_code","repo":"tree-db/treedb"}`, i%12)), 8)
	})
	lz4UpgradeIntent := compresspolicy.Intent{
		Goal:            compresspolicy.GoalAuto,
		Tier:            compresspolicy.TierGen1WarmRewrite,
		CalibrationMode: compresspolicy.CalibrationDeterministicPriors,
		Override: compresspolicy.ExplicitOverride{
			HasMode:       true,
			Mode:          compresspolicy.ModeBlock,
			HasBlockCodec: true,
			BlockCodec:    valuelog.BlockCodecLZ4,
		},
	}
	decLZ4Up1, probedLU1, err := evaluateValueLogFileRewriteCompetition(ctx, vfLZ4Up, lz4UpgradeIntent, compresspolicy.StreamValueVLog)
	if err != nil || !probedLU1 {
		t.Fatalf("cold LZ4 Upgrade competition: probed=%t err=%v", probedLU1, err)
	}
	if decLZ4Up1.WinnerCodec != valuelog.BlockCodecLZ4 || decLZ4Up1.Promotion.Action != compresspolicy.PromotionUpgrade {
		t.Fatalf("expected LZ4 Upgrade winner on cold probe, got winner=%v promo=%+v", decLZ4Up1.WinnerCodec, decLZ4Up1.Promotion)
	}
	decLZ4Up2, probedLU2, err := evaluateValueLogFileRewriteCompetition(ctx, vfLZ4Up, lz4UpgradeIntent, compresspolicy.StreamValueVLog)
	if err != nil || !probedLU2 {
		t.Fatalf("warm LZ4 Upgrade competition: probed=%t err=%v", probedLU2, err)
	}
	if decLZ4Up2.ProbesRun != 0 || decLZ4Up2.WinnerCodec != valuelog.BlockCodecLZ4 || decLZ4Up2.Geometry.K != decLZ4Up1.Geometry.K || decLZ4Up2.Counters != decLZ4Up1.Counters {
		t.Fatalf("warm LZ4 Upgrade mismatch:\ncold=%+v\nwarm=%+v", decLZ4Up1, decLZ4Up2)
	}

	// 4. Raw incompressible winner + Snappy KeepCurrent winner + writable non-latching + policy key isolation.
	_, vfRaw := e5WriteSealedSegment(t, d, 0, 4, valuelog.BlockCodecMinLZ, 64, func(int) []byte {
		b := make([]byte, 512)
		_, _ = rand.Read(b)
		return b
	})
	decRaw1, probedR1, err := evaluateValueLogFileRewriteCompetition(ctx, vfRaw, coldDenseIntent, compresspolicy.StreamValueVLog)
	if err != nil || !probedR1 || decRaw1.WinnerCodec != valuelog.BlockCodecNone || decRaw1.ProbesRun != 1 {
		t.Fatalf("cold Raw competition unexpected: probed=%t err=%v dec=%+v", probedR1, err, decRaw1)
	}
	decRaw2, probedR2, err := evaluateValueLogFileRewriteCompetition(ctx, vfRaw, coldDenseIntent, compresspolicy.StreamValueVLog)
	if err != nil || !probedR2 || decRaw2.ProbesRun != 0 || decRaw2.WinnerCodec != valuelog.BlockCodecNone || !decRaw2.Promotion.Incompressible {
		t.Fatalf("warm Raw competition unexpected: probed=%t err=%v dec=%+v", probedR2, err, decRaw2)
	}
	if decRaw2.Counters != decRaw1.Counters || decRaw2.Competition.HoldoffActive != decRaw1.Competition.HoldoffActive || decRaw2.Competition.SkipReason != decRaw1.Competition.SkipReason {
		t.Fatalf("warm Raw incompressible counters/holdoff mismatch:\ncold=%+v\nwarm=%+v", decRaw1, decRaw2)
	}

	// Switching tier/policy on vfByteSplit must miss the cold-tier cache once, then cache the warm-tier decision.
	warmBalancedIntent := compresspolicy.Intent{
		Goal:            compresspolicy.GoalBalanced,
		Tier:            compresspolicy.TierGen1WarmRewrite,
		CalibrationMode: compresspolicy.CalibrationDeterministicPriors,
	}
	decWarm1, probedW1, err := evaluateValueLogFileRewriteCompetition(ctx, vfByteSplit, warmBalancedIntent, compresspolicy.StreamValueVLog)
	if err != nil || !probedW1 || decWarm1.ProbesRun != 1 {
		t.Fatalf("policy-switch probe expected 1 cold probe, got probed=%t err=%v probes=%d", probedW1, err, decWarm1.ProbesRun)
	}
	decWarm2, probedW2, err := evaluateValueLogFileRewriteCompetition(ctx, vfByteSplit, warmBalancedIntent, compresspolicy.StreamValueVLog)
	if err != nil || !probedW2 || decWarm2.ProbesRun != 0 || decWarm2.WinnerCodec != decWarm1.WinnerCodec || decWarm2.WinnerZSTDLevel != decWarm1.WinnerZSTDLevel {
		t.Fatalf("policy-switch warm cache hit mismatch: cold=%+v warm=%+v", decWarm1, decWarm2)
	}

	// Active writable segment must NEVER latch a cached decision.
	d.valueLogManager.PromoteCurrentWritable(vfByteSplit.ID)
	if !vfByteSplit.IsCurrentWritable() {
		t.Fatal("expected PromoteCurrentWritable to mark file writable")
	}
	decWrit1, _, err := evaluateValueLogFileRewriteCompetition(ctx, vfByteSplit, coldDenseIntent, compresspolicy.StreamValueVLog)
	if err != nil || decWrit1.ProbesRun != 1 {
		t.Fatalf("writable probe 1 expected ProbesRun=1, got %d err=%v", decWrit1.ProbesRun, err)
	}
	decWrit2, _, err := evaluateValueLogFileRewriteCompetition(ctx, vfByteSplit, coldDenseIntent, compresspolicy.StreamValueVLog)
	if err != nil || decWrit2.ProbesRun != 1 {
		t.Fatalf("writable file latched sealed decision! ProbesRun=%d want 1", decWrit2.ProbesRun)
	}

	// Demoting back to sealed bumps epoch and caches cleanly again (<= 1 probe after seal).
	d.valueLogManager.DemoteCurrentWritable(vfByteSplit.ID)
	decReseal1, _, err := evaluateValueLogFileRewriteCompetition(ctx, vfByteSplit, coldDenseIntent, compresspolicy.StreamValueVLog)
	if err != nil || decReseal1.ProbesRun != 1 {
		t.Fatalf("post-demote cold probe expected ProbesRun=1, got %d err=%v", decReseal1.ProbesRun, err)
	}
	decReseal2, _, err := evaluateValueLogFileRewriteCompetition(ctx, vfByteSplit, coldDenseIntent, compresspolicy.StreamValueVLog)
	if err != nil || decReseal2.ProbesRun != 0 {
		t.Fatalf("post-demote warm probe expected ProbesRun=0, got %d err=%v", decReseal2.ProbesRun, err)
	}
}

func TestValueLogRewriteOnlinePlan_WarmSegmentLedgerSurvivesCommitsZeroReachabilityScan(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
		LeafPrefixCompression:      true,
		IndexColumnarLeaves:        true,
		IndexPackedValuePtr:        true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	leafLog := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
	leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
	d.SetLeafPageLog(leafLog)
	t.Cleanup(func() { closeNoErr(t, leafLog) })
	t.Cleanup(func() { closeNoErr(t, d) })

	// Create 3 value_vlog segments: seg 1 (50% stale), seg 2 (100% live), seg 3 (active).
	ptrs1 := appendPointersInNewSegment(t, dir, 0, 1, 900_000, 8, func(i int) []byte {
		return bytes.Repeat([]byte{byte('a' + i)}, 1024)
	})
	ptrs2 := appendPointersInNewSegment(t, dir, 0, 2, 910_000, 6, func(i int) []byte {
		return bytes.Repeat([]byte{byte('k' + i)}, 1024)
	})
	ptrs3 := appendPointersInNewSegment(t, dir, 0, 3, 920_000, 4, func(i int) []byte {
		return bytes.Repeat([]byte{byte('u' + i)}, 1024)
	})
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	b := d.NewBatch().(*Batch)
	// Reference only 4 of 8 pointers in seg 1 -> 50% stale.
	for i := 0; i < 4; i++ {
		if err := b.SetPointer([]byte(fmt.Sprintf("s1-k%02d", i)), ptrs1[i]); err != nil {
			t.Fatalf("SetPointer seg1: %v", err)
		}
	}
	for i, p := range ptrs2 {
		if err := b.SetPointer([]byte(fmt.Sprintf("s2-k%02d", i)), p); err != nil {
			t.Fatalf("SetPointer seg2: %v", err)
		}
	}
	for i, p := range ptrs3 {
		if err := b.SetPointer([]byte(fmt.Sprintf("s3-k%02d", i)), p); err != nil {
			t.Fatalf("SetPointer seg3: %v", err)
		}
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("WriteSync initial: %v", err)
	}
	closeNoErr(t, b)
	if err := leafLog.Flush(); err != nil {
		t.Fatalf("leafLog.Flush: %v", err)
	}
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet after initial: %v", err)
	}

	// Start from cold ledger & cold cache: 1st ValueLogRewritePlan must run 1
	// reachability scan AND seed valueLogSegmentLedger with liveBytesValid=true!
	if ledger := d.valueLogSegmentLedger(); ledger != nil {
		ledger.invalidate()
	}
	clearRewritePlanLiveBytesCacheForTest(d)

	var reachabilityScans atomic.Int64
	unreg := registerRewritePlanLiveEstimateHook(func() {
		reachabilityScans.Add(1)
	})
	defer unreg()

	curState := d.state.Load()
	planOpts := ValueLogRewriteOnlineOptions{
		MinSegmentStaleRatio:                 0.30,
		MinSegmentStaleBytes:                 1,
		LeafGenerationProtectedRootIDs:       []uint64{curState.RootPageID, curState.SystemRootPageID},
		LeafGenerationProtectedSystemRootIDs: []uint64{curState.SystemRootPageID},
	}
	if _, err := d.ValueLogRewritePlan(ctx, planOpts); err != nil {
		t.Fatalf("cold ValueLogRewritePlan: %v", err)
	}
	if got := reachabilityScans.Load(); got != 1 {
		t.Fatalf("cold ValueLogRewritePlan reachabilityScans=%d want 1", got)
	}

	// Now perform multiple commits (new pointer writes, inline writes, pointer overwrites,
	// and deletes) that advance CommitSeq and mutate live bytes across segments!
	ptrs4 := appendPointersInNewSegment(t, dir, 0, 4, 930_000, 4, func(i int) []byte {
		return bytes.Repeat([]byte{byte('A' + i)}, 1536)
	})
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet seg4: %v", err)
	}

	// Commit +1: add pointers in seg 4 and inline keys.
	b2 := d.NewBatch().(*Batch)
	for i, p := range ptrs4 {
		if err := b2.SetPointer([]byte(fmt.Sprintf("s4-k%02d", i)), p); err != nil {
			t.Fatalf("SetPointer seg4: %v", err)
		}
	}
	if err := b2.Set([]byte("inline-1"), []byte("small-val")); err != nil {
		t.Fatalf("Set inline: %v", err)
	}
	if err := b2.WriteSync(); err != nil {
		t.Fatalf("WriteSync commit+1: %v", err)
	}
	closeNoErr(t, b2)

	// Commit +2: delete 2 keys from seg 2 (making seg 2 33% stale -> newly eligible!)
	// and overwrite 1 key in seg 1 with seg 4 pointer.
	b3 := d.NewBatch().(*Batch)
	if err := b3.Delete([]byte("s2-k00")); err != nil {
		t.Fatalf("Delete s2-k00: %v", err)
	}
	if err := b3.Delete([]byte("s2-k01")); err != nil {
		t.Fatalf("Delete s2-k01: %v", err)
	}
	if err := b3.SetPointer([]byte("s1-k00"), ptrs4[0]); err != nil {
		t.Fatalf("Overwrite s1-k00: %v", err)
	}
	if err := b3.WriteSync(); err != nil {
		t.Fatalf("WriteSync commit+2: %v", err)
	}
	closeNoErr(t, b3)
	if err := leafLog.Flush(); err != nil {
		t.Fatalf("leafLog.Flush after commits: %v", err)
	}
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet after commits: %v", err)
	}

	// Clear single-CommitSeq cache and verify ValueLogRewritePlan uses warm
	// valueLogSegmentLedger in O(segments) with ZERO reachability scans, even
	// when current-snapshot protected roots are passed!
	clearRewritePlanLiveBytesCacheForTest(d)
	reachabilityScans.Store(0)

	afterState := d.state.Load()
	warmOpts := ValueLogRewriteOnlineOptions{
		MinSegmentStaleRatio:                 0.30,
		MinSegmentStaleBytes:                 1,
		LeafGenerationProtectedRootIDs:       []uint64{afterState.RootPageID, afterState.SystemRootPageID},
		LeafGenerationProtectedSystemRootIDs: []uint64{afterState.SystemRootPageID},
	}
	warmPlan, err := d.ValueLogRewritePlan(ctx, warmOpts)
	if err != nil {
		t.Fatalf("warm ValueLogRewritePlan: %v", err)
	}
	if got := reachabilityScans.Load(); got != 0 {
		t.Fatalf("warm ValueLogRewritePlan after commits ran %d reachability scans, want 0!", got)
	}

	// Verify exact parity against a forced cold reachability scan!
	if ledger := d.valueLogSegmentLedger(); ledger != nil {
		ledger.invalidate()
	}
	clearRewritePlanLiveBytesCacheForTest(d)
	coldPlan, err := d.ValueLogRewritePlan(ctx, warmOpts)
	if err != nil {
		t.Fatalf("forced cold ValueLogRewritePlan: %v", err)
	}
	if reachabilityScans.Load() != 1 {
		t.Fatalf("forced cold ValueLogRewritePlan scans=%d want 1", reachabilityScans.Load())
	}
	if warmPlan.BytesTotal != coldPlan.BytesTotal ||
		warmPlan.BytesLive != coldPlan.BytesLive ||
		warmPlan.BytesStale != coldPlan.BytesStale ||
		!reflect.DeepEqual(warmPlan.SourceFileIDs, coldPlan.SourceFileIDs) ||
		!reflect.DeepEqual(warmPlan.SelectedSegments, coldPlan.SelectedSegments) {
		t.Fatalf("warm ledger plan != cold scan plan:\nwarm=%+v\ncold=%+v", warmPlan, coldPlan)
	}
}

func TestE5_CompactStorageFullCoPacksStalePrimaryAndRewriteLanesMonotonically(t *testing.T) {
	origCap := valuelog.MaxMappedSealedSegments
	t.Cleanup(func() { valuelog.MaxMappedSealedSegments = origCap })
	valuelog.MaxMappedSealedSegments = 16 // 1.5x threshold = 24 segments

	id := func(lane, seq uint32) uint32 {
		t.Helper()
		fid, err := valuelog.EncodeFileID(lane, seq)
		if err != nil {
			t.Fatalf("EncodeFileID(%d,%d): %v", lane, seq, err)
		}
		return fid
	}

	// Build a fragmented 28-segment inventory (> 24 = 1.5x * 16, ~336 MiB total ->
	// adaptive target = 21 MiB, ceiling = 10.5 MiB) containing:
	//   - 1 stale segment on lane 0 (20 MiB total, 10 MiB live = 50% stale)
	//   - 12 x 9 MiB sealed segments across striped primary producer lanes 0..3
	//   - 12 x 9 MiB sealed segments across rewrite lane 253
	//   - 3 x 36 MiB already-consolidated cold segments (> ceiling, must NOT be re-selected)
	files := make(map[uint32]*valuelog.File, 32)
	live := make(map[uint32]int64, 32)
	sizes := make(map[uint32]int64, 32)
	active := make(map[uint32]struct{})
	wantSelected := make(map[uint32]struct{})

	staleID := id(0, 1)
	files[staleID] = rewriteSelectorTestFile(t, "value-l0-000001.log", 20<<20)
	live[staleID] = 10 << 20
	sizes[staleID] = 20 << 20
	wantSelected[staleID] = struct{}{}

	for i := uint32(0); i < 12; i++ {
		lane := i % 4
		seq := 2 + i
		fid := id(lane, seq)
		files[fid] = rewriteSelectorTestFile(t, fmt.Sprintf("value-l%d-%06d.log", lane, seq), 9<<20)
		live[fid] = 9 << 20
		sizes[fid] = 9 << 20
		wantSelected[fid] = struct{}{}
	}
	for i := uint32(1); i <= 12; i++ {
		fid := id(defaultRewriteLaneID, i)
		files[fid] = rewriteSelectorTestFile(t, fmt.Sprintf("value-l%d-%06d.log", defaultRewriteLaneID, i), 9<<20)
		live[fid] = 9 << 20
		sizes[fid] = 9 << 20
		wantSelected[fid] = struct{}{}
	}
	var alreadyPacked []uint32
	for i := uint32(100); i < 103; i++ {
		fid := id(defaultRewriteLaneID, i)
		files[fid] = rewriteSelectorTestFile(t, fmt.Sprintf("value-l%d-%06d.log", defaultRewriteLaneID, i), 36<<20)
		live[fid] = 36 << 20
		sizes[fid] = 36 << 20
		alreadyPacked = append(alreadyPacked, fid)
	}
	// Active underfilled lanes on 0..3 and 253 must never be selected.
	for _, lane := range []uint32{0, 1, 2, 3, defaultRewriteLaneID} {
		fid := id(lane, 999)
		files[fid] = rewriteSelectorTestFile(t, fmt.Sprintf("value-l%d-000999.log", lane), 2<<20)
		live[fid] = 2 << 20
		sizes[fid] = 2 << 20
		active[fid] = struct{}{}
	}

	planOpts := compactStorageRewritePlanOptions(normalizeCompactStorageOptions(CompactStorageOptions{
		Mode: CompactStorageFull,
	}), nil)
	planOpts.compressionTier = compresspolicy.TierColdCompact
	planOpts.coalesceTargetSegmentBytes = 64 << 20
	planOpts.reservedRewriteLanes = []uint32{1, 2, 3} // striped producer lanes 1..3 reserved by caching.DB

	sel, _, err := selectRewriteSourceSegmentsWithStatsForCodecWithSizes(
		context.Background(), planOpts, files, active, live, false, sizes,
	)
	if err != nil {
		t.Fatalf("selectRewriteSourceSegmentsWithStatsForCodecWithSizes: %v", err)
	}
	for wantID := range wantSelected {
		if _, ok := sel[wantID]; !ok {
			lane, seq := valuelog.DecodeFileID(wantID)
			t.Fatalf("missing co-packed segment l%d-%d (%d) in CompactStorageFull selection (got %d/%d)",
				lane, seq, wantID, len(sel), len(wantSelected))
		}
	}
	for _, packedID := range alreadyPacked {
		if _, ok := sel[packedID]; ok {
			t.Fatalf("unexpectedly re-selected already-consolidated 36 MiB segment %d", packedID)
		}
	}

	// Subcase B: pre-selected stale rewrite-lane segment S1 (55 MiB live) +
	// small rewrite-lane peers U1..U4 (12 MiB live each) under target=64 MiB.
	// S1 + U1 exceeds 64 MiB so pass 1 with S1 in remainingPool produces cand=[];
	// allowFullCoPack must strip S1 from remainingPool and co-pack U1..U4!
	filesStalePool := map[uint32]*valuelog.File{
		id(defaultRewriteLaneID, 10): rewriteSelectorTestFile(t, "value-l253-000010.log", 80<<20),
	}
	liveStalePool := map[uint32]int64{id(defaultRewriteLaneID, 10): 55 << 20}
	sizesStalePool := map[uint32]int64{id(defaultRewriteLaneID, 10): 80 << 20}
	for i := uint32(11); i <= 14; i++ {
		fid := id(defaultRewriteLaneID, i)
		filesStalePool[fid] = rewriteSelectorTestFile(t, fmt.Sprintf("value-l253-%06d.log", i), 12<<20)
		liveStalePool[fid] = 12 << 20
		sizesStalePool[fid] = 12 << 20
	}
	// Pad inventory above 24 segments so adaptive ceiling > 12 MiB.
	for i := uint32(200); i < 222; i++ {
		fid := id(defaultRewriteLaneID, i)
		filesStalePool[fid] = rewriteSelectorTestFile(t, fmt.Sprintf("value-l253-%06d.log", i), 50<<20)
		liveStalePool[fid] = 50 << 20
		sizesStalePool[fid] = 50 << 20
	}
	selStalePool, _, err := selectRewriteSourceSegmentsWithStatsForCodecWithSizes(
		context.Background(), planOpts, filesStalePool, nil, liveStalePool, false, sizesStalePool,
	)
	if err != nil {
		t.Fatalf("selectRewriteSourceSegmentsWithStatsForCodecWithSizes(stalePool): %v", err)
	}
	for _, wantSeq := range []uint32{10, 11, 12, 13, 14} {
		fid := id(defaultRewriteLaneID, wantSeq)
		if _, ok := selStalePool[fid]; !ok {
			t.Fatalf("expected l253-%d co-packed after stripping oversized stale rewrite-lane peer, got %v", wantSeq, selStalePool)
		}
	}

	// Subcase C: pre-selected small stale rewrite-lane segment S1 (8 MiB live,
	// 16 MiB size = 50% stale) + single small rewrite-lane peer U1 (8 MiB live)
	// with non-empty unrelated coalesceSkipGroups. len(cand)==1 ([U1]) paired
	// with S1 must NOT be dropped by checkCandWithShrink!
	s1 := id(defaultRewriteLaneID, 30)
	u1 := id(defaultRewriteLaneID, 31)
	unrelatedA := id(defaultRewriteLaneID, 32)
	unrelatedB := id(defaultRewriteLaneID, 33)
	filesSinglePeer := map[uint32]*valuelog.File{
		s1: rewriteSelectorTestFile(t, "value-l253-000030.log", 16<<20),
		u1: rewriteSelectorTestFile(t, "value-l253-000031.log", 8<<20),
	}
	liveSinglePeer := map[uint32]int64{s1: 8 << 20, u1: 8 << 20}
	sizesSinglePeer := map[uint32]int64{s1: 16 << 20, u1: 8 << 20}
	for i := uint32(300); i < 324; i++ {
		fid := id(defaultRewriteLaneID, i)
		filesSinglePeer[fid] = rewriteSelectorTestFile(t, fmt.Sprintf("value-l253-%06d.log", i), 50<<20)
		liveSinglePeer[fid] = 50 << 20
		sizesSinglePeer[fid] = 50 << 20
	}
	planOptsSkip := planOpts
	skipKey := rewriteCoalesceGroupKey(64<<20, map[uint32]struct{}{
		unrelatedA: {},
		unrelatedB: {},
	}, map[uint32]int64{unrelatedA: 8 << 20, unrelatedB: 8 << 20}, map[uint32]int64{unrelatedA: 8 << 20, unrelatedB: 8 << 20})
	planOptsSkip.coalesceSkipGroups = map[string]struct{}{skipKey: {}}
	selSinglePeer, _, err := selectRewriteSourceSegmentsWithStatsForCodecWithSizes(
		context.Background(), planOptsSkip, filesSinglePeer, nil, liveSinglePeer, false, sizesSinglePeer,
	)
	if err != nil {
		t.Fatalf("selectRewriteSourceSegmentsWithStatsForCodecWithSizes(singlePeer): %v", err)
	}
	if _, ok := selSinglePeer[s1]; !ok {
		t.Fatalf("missing stale rewrite-lane segment s1 in singlePeer selection: %v", selSinglePeer)
	}
	if _, ok := selSinglePeer[u1]; !ok {
		t.Fatalf("missing 1-element co-packed peer u1 under coalesceSkipGroups: %v", selSinglePeer)
	}
}

func TestE5_SealedRewriteDecisionCacheKeyIsolationAndFailClosed(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d, err := Open(Options{
		Dir:                    dir,
		Durability:             DurabilityWALOffRelaxed,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { closeNoErr(t, d) })

	// 4-byte-aligned float32 ramp where ByteSplit4 wins under unpinned GoalAuto,
	// while ModeBlock + BlockCodecZSTD must pin plain ZSTD!
	_, vf := e5WriteSealedSegment(t, d, 0, 1, valuelog.BlockCodecMinLZ, 64, func(i int) []byte {
		const nFloats = 1024
		buf := make([]byte, nFloats*4)
		base := float32(1000.0) + float32(i)*0.125
		for j := 0; j < nFloats; j++ {
			v := base + float32(j)*0.00390625
			binary.LittleEndian.PutUint32(buf[j*4:(j+1)*4], math.Float32bits(v))
		}
		return buf
	})

	// 1. Standard distinct configurations must produce pairwise-distinct 21-bit keys.
	autoWarm := compresspolicy.Intent{
		Goal:            compresspolicy.GoalAuto,
		Tier:            compresspolicy.TierGen1WarmRewrite,
		CalibrationMode: compresspolicy.CalibrationDeterministicPriors,
	}
	modeBlockZSTD := autoWarm
	modeBlockZSTD.Override = compresspolicy.ExplicitOverride{
		HasMode:       true,
		Mode:          compresspolicy.ModeBlock,
		HasBlockCodec: true,
		BlockCodec:    valuelog.BlockCodecZSTD,
	}
	modeAutoZSTD := autoWarm
	modeAutoZSTD.Override = compresspolicy.ExplicitOverride{
		HasMode:       true,
		Mode:          compresspolicy.ModeAuto,
		HasBlockCodec: true,
		BlockCodec:    valuelog.BlockCodecZSTD,
	}
	bal := compresspolicy.Intent{
		Goal:            compresspolicy.GoalBalanced,
		Tier:            compresspolicy.TierGen1WarmRewrite,
		BalanceProfile:  compresspolicy.BalanceBalanced,
		CalibrationMode: compresspolicy.CalibrationDeterministicPriors,
	}
	balFast := bal
	balFast.BalanceProfile = compresspolicy.BalanceBalancedPreferFast
	accessSeq := bal
	accessSeq.Access = compresspolicy.AccessSequentialScan
	durStrict := bal
	durStrict.Durability = compresspolicy.DurabilityStrictFsync

	distinctCases := []struct {
		name   string
		intent compresspolicy.Intent
		stream compresspolicy.StreamClass
	}{
		{"autoWarm", autoWarm, compresspolicy.StreamValueVLog},
		{"modeBlockZSTD", modeBlockZSTD, compresspolicy.StreamValueVLog},
		{"modeAutoZSTD", modeAutoZSTD, compresspolicy.StreamValueVLog},
		{"balanceBalanced", bal, compresspolicy.StreamValueVLog},
		{"balanceBalancedPreferFast", balFast, compresspolicy.StreamValueVLog},
		{"accessPointRead", compresspolicy.Intent{Goal: compresspolicy.GoalBalanced, Tier: compresspolicy.TierGen1WarmRewrite, BalanceProfile: compresspolicy.BalanceBalanced, Access: compresspolicy.AccessPointRead, CalibrationMode: compresspolicy.CalibrationDeterministicPriors}, compresspolicy.StreamValueVLog},
		{"accessSeqScan", accessSeq, compresspolicy.StreamValueVLog},
		{"durabilityStrict", durStrict, compresspolicy.StreamValueVLog},
		{"streamLeafVLog", autoWarm, compresspolicy.StreamLeafVLog},
	}
	seenKeys := make(map[uint32]string, len(distinctCases))
	for _, tc := range distinctCases {
		k, ok := sealedRewriteDecisionCacheKey(tc.intent, tc.stream)
		if !ok {
			t.Fatalf("expected standard intent %s to be cacheable", tc.name)
		}
		if prev, dup := seenKeys[k]; dup {
			t.Fatalf("21-bit cache key collision (0x%x) between %s and %s", k, prev, tc.name)
		}
		seenKeys[k] = tc.name
	}

	// 2. Unkeyed custom dimensions (ObjectiveOverrides, Calibrator, Registry,
	// ModeDict, non-default AutoPolicy, HotValueLogMinLZ, DisableGenerational)
	// must fail closed (ok=false) and NEVER serve or overwrite cached decisions.
	customOverrideIntent := bal
	customOverrideIntent.ObjectiveOverrides = compresspolicy.BalanceObjectiveOverrides{EncodeTimeWeight: 99.0}
	if _, ok := sealedRewriteDecisionCacheKey(customOverrideIntent, compresspolicy.StreamValueVLog); ok {
		t.Fatal("expected non-zero ObjectiveOverrides to fail closed")
	}
	customCalIntent := bal
	customCalIntent.Calibrator = compresspolicy.NewCalibrator(compresspolicy.CalibrationLiveEWMA)
	if _, ok := sealedRewriteDecisionCacheKey(customCalIntent, compresspolicy.StreamValueVLog); ok {
		t.Fatal("expected custom Calibrator to fail closed")
	}
	modeDictIntent := autoWarm
	modeDictIntent.Override = compresspolicy.ExplicitOverride{HasMode: true, Mode: compresspolicy.ModeDict}
	if _, ok := sealedRewriteDecisionCacheKey(modeDictIntent, compresspolicy.StreamValueVLog); ok {
		t.Fatal("expected ModeDict to fail closed")
	}

	// 3. End-to-end cache isolation: unpinned autoWarm caches ZSTDByteSplit4,
	// then ModeBlock + BlockCodecZSTD MUST miss the cache, re-probe, and return
	// plain BlockCodecZSTD (never ZSTDByteSplit4!) across both competition and promotion!
	decAuto, _, err := evaluateValueLogFileRewriteCompetition(ctx, vf, autoWarm, compresspolicy.StreamValueVLog)
	if err != nil || decAuto.ProbesRun != 1 || decAuto.WinnerCodec != valuelog.BlockCodecZSTDByteSplit4 {
		t.Fatalf("autoWarm cold probe: probes=%d winner=%v err=%v", decAuto.ProbesRun, decAuto.WinnerCodec, err)
	}
	promoPin, probedPin, err := evaluateValueLogFilePromotion(ctx, vf, modeBlockZSTD)
	if err != nil || !probedPin || promoPin.TargetCodec != valuelog.BlockCodecZSTD {
		t.Fatalf("ModeBlock+ZSTD promotion leaked unpinned cache! got (%+v, probed=%t, err=%v)", promoPin, probedPin, err)
	}
	decPinWarm, _, err := evaluateValueLogFileRewriteCompetition(ctx, vf, modeBlockZSTD, compresspolicy.StreamValueVLog)
	if err != nil || decPinWarm.ProbesRun != 0 || decPinWarm.WinnerCodec != valuelog.BlockCodecZSTD {
		t.Fatalf("ModeBlock+ZSTD warm hit mismatch: probes=%d winner=%v err=%v", decPinWarm.ProbesRun, decPinWarm.WinnerCodec, err)
	}

	// BalanceBalanced vs BalanceBalancedPreferFast and AccessMixed vs AccessSequentialScan
	// must each miss on switch (ProbesRun=1) rather than colliding, and ObjectiveOverrides
	// must fail closed (ProbesRun=1 every call, never latching).
	decBal, _, err := evaluateValueLogFileRewriteCompetition(ctx, vf, bal, compresspolicy.StreamValueVLog)
	if err != nil || decBal.ProbesRun != 1 {
		t.Fatalf("BalanceBalanced expected cold probe (1), got %d err=%v", decBal.ProbesRun, err)
	}
	decBalFast, _, err := evaluateValueLogFileRewriteCompetition(ctx, vf, balFast, compresspolicy.StreamValueVLog)
	if err != nil || decBalFast.ProbesRun != 1 {
		t.Fatalf("BalanceBalancedPreferFast collided with BalanceBalanced! ProbesRun=%d want 1", decBalFast.ProbesRun)
	}
	decSeq, _, err := evaluateValueLogFileRewriteCompetition(ctx, vf, accessSeq, compresspolicy.StreamValueVLog)
	if err != nil || decSeq.ProbesRun != 1 {
		t.Fatalf("AccessSequentialScan collided with AccessMixed! ProbesRun=%d want 1 err=%v", decSeq.ProbesRun, err)
	}
	decSeqWarm, _, err := evaluateValueLogFileRewriteCompetition(ctx, vf, accessSeq, compresspolicy.StreamValueVLog)
	if err != nil || decSeqWarm.ProbesRun != 0 || decSeqWarm.Geometry.K != decSeq.Geometry.K {
		t.Fatalf("AccessSequentialScan warm hit mismatch: probes=%d geomK=%d want %d err=%v", decSeqWarm.ProbesRun, decSeqWarm.Geometry.K, decSeq.Geometry.K, err)
	}
	decOv1, _, err := evaluateValueLogFileRewriteCompetition(ctx, vf, customOverrideIntent, compresspolicy.StreamValueVLog)
	if err != nil || decOv1.ProbesRun != 1 {
		t.Fatalf("custom ObjectiveOverrides call 1 expected ProbesRun=1, got %d err=%v", decOv1.ProbesRun, err)
	}
	decOv2, _, err := evaluateValueLogFileRewriteCompetition(ctx, vf, customOverrideIntent, compresspolicy.StreamValueVLog)
	if err != nil || decOv2.ProbesRun != 1 {
		t.Fatalf("custom ObjectiveOverrides latched cache instead of failing closed! ProbesRun=%d want 1", decOv2.ProbesRun)
	}
	// And the previously cached accessSeq decision must still be intact (not overwritten by customOverrideIntent).
	decSeqStillWarm, _, err := evaluateValueLogFileRewriteCompetition(ctx, vf, accessSeq, compresspolicy.StreamValueVLog)
	if err != nil || decSeqStillWarm.ProbesRun != 0 {
		t.Fatalf("fail-closed ObjectiveOverrides clobbered cached accessSeq entry! ProbesRun=%d want 0", decSeqStillWarm.ProbesRun)
	}
}

func TestE5_SealedRewriteDecisionPackingAndConcurrency(t *testing.T) {
	codecs := []valuelog.BlockCodec{
		valuelog.BlockCodecNone,
		valuelog.BlockCodecSnappy,
		valuelog.BlockCodecLZ4,
		valuelog.BlockCodecZSTD,
		valuelog.BlockCodecZSTDByteSplit4,
		valuelog.BlockCodecMinLZ,
	}
	for _, c := range codecs {
		for lvl := uint8(0); lvl <= 2; lvl++ {
			in := valuelog.SealedRewriteDecision{
				PolicyKey:       valuelog.SealedRewritePolicyKeyMask,
				Probed:          true,
				Action:          uint8(compresspolicy.PromotionUpgrade),
				SkipReason:      uint8(compresspolicy.PromotionSkipParetoOptimal),
				ShouldRewrite:   true,
				Incompressible:  c == valuelog.BlockCodecNone,
				KeepSource:      false,
				WinnerCodec:     c,
				WinnerZSTDLevel: lvl,
				TargetZSTDLevel: (lvl + 1) % 3,
				CounterMode:     lvl,
				GeometryK:       128,
			}
			packed, ok := valuelog.PackSealedRewriteDecision(0xABCD, in)
			if !ok || packed == 0 {
				t.Fatalf("PackSealedRewriteDecision(%v, %d) failed", c, lvl)
			}
			ep16, got, ok := valuelog.UnpackSealedRewriteDecision(packed)
			if !ok || ep16 != 0xABCD || got != in {
				t.Fatalf("UnpackSealedRewriteDecision mismatch: ep=0x%x got=%+v want=%+v", ep16, got, in)
			}
		}
	}
	if _, ok := valuelog.PackSealedRewriteDecision(1, valuelog.SealedRewriteDecision{PolicyKey: valuelog.SealedRewritePolicyKeyMask + 1}); ok {
		t.Fatal("expected out-of-range PolicyKey rejected")
	}

	f := &valuelog.File{}
	epoch, ok := f.SealedCodecEpoch()
	if !ok {
		t.Fatal("expected fresh zero-value File to report sealed")
	}
	const keyA uint32 = 0x155AA
	want := valuelog.SealedRewriteDecision{
		PolicyKey:       keyA,
		Probed:          true,
		Action:          uint8(compresspolicy.PromotionUpgrade),
		WinnerCodec:     valuelog.BlockCodecLZ4,
		WinnerZSTDLevel: uint8(compresspolicy.ZSTDLevelFastest),
		GeometryK:       64,
	}
	if !f.SetCachedSealedRewriteDecisionIfEpoch(epoch, keyA, want) {
		t.Fatal("SetCachedSealedRewriteDecisionIfEpoch failed")
	}
	if got, hit := f.CachedSealedRewriteDecision(keyA); !hit || got != want {
		t.Fatalf("CachedSealedRewriteDecision(keyA)=(%+v, %t), want (%+v, true)", got, hit, want)
	}
	if _, hit := f.CachedSealedRewriteDecision(keyA ^ 1); hit {
		t.Fatal("different policyKey unexpectedly hit cache")
	}

	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 250; i++ {
				if ep, sealed := f.SealedCodecEpoch(); sealed {
					f.SetCachedSealedRewriteDecisionIfEpoch(ep, keyA, want)
				}
				_, _ = f.CachedSealedRewriteDecision(keyA)
			}
		}()
	}
	wg.Wait()
}
