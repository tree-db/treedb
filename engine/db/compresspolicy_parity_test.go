package db

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tree-db/compress/zstd"
	"treedb.dev/engine/page"
	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/valuelog"
)

func TestLeafPageBlockCodecFromOptions_Gen0VsGen1TierDistinction(t *testing.T) {
	// Gen 0 hot leaf honors AllowOuterLeafZSTD=false by routing ZSTD to MinLZ,
	// whereas Gen 1 warm rewrite settles directly to ZSTD regardless of the
	// Gen 0 opt-in flag.
	gen0 := leafPageBlockCodecForTier(
		compresspolicy.TierGen0HotLeaf,
		CompressionGoalAuto,
		DurabilityDurable,
		ValueLogCompressionBlock,
		ValueLogAutoBalanced,
		ValueLogBlockZSTD,
		true,
		false,
		false,
	)
	if gen0 != valuelog.BlockCodecMinLZ {
		t.Fatalf("Gen 0 leaf codec with AllowOuterLeafZSTD=false = %v, want MinLZ", gen0)
	}

	gen0OptIn := leafPageBlockCodecForTier(
		compresspolicy.TierGen0HotLeaf,
		CompressionGoalAuto,
		DurabilityDurable,
		ValueLogCompressionBlock,
		ValueLogAutoBalanced,
		ValueLogBlockZSTD,
		true,
		true,
		false,
	)
	if gen0OptIn != valuelog.BlockCodecZSTD {
		t.Fatalf("Gen 0 leaf codec with AllowOuterLeafZSTD=true = %v, want ZSTD", gen0OptIn)
	}

	gen1 := leafPageBlockCodecFromOptionsWithZSTD(
		ValueLogCompressionBlock,
		ValueLogAutoBalanced,
		ValueLogBlockZSTD,
		true,
		false,
	)
	if gen1 != valuelog.BlockCodecZSTD {
		t.Fatalf("Gen 1 leaf codec with AllowOuterLeafZSTD=false = %v, want ZSTD", gen1)
	}
}

func TestCompressPolicyParity_DBTargetCodecIsZSTD(t *testing.T) {
	goals := []CompressionGoal{
		CompressionGoalAuto,
		CompressionGoalBalanced,
		CompressionGoalWriteSpeed,
		CompressionGoalReadLatency,
		CompressionGoalStorageDense,
		CompressionGoalOff,
	}
	modes := []ValueLogCompressionMode{
		0,
		ValueLogCompressionOff,
		ValueLogCompressionBlock,
		ValueLogCompressionDict,
		ValueLogCompressionAuto,
	}
	codecs := []ValueLogBlockCodec{
		ValueLogBlockSnappy,
		ValueLogBlockLZ4,
		ValueLogBlockZSTD,
		ValueLogBlockMinLZ,
	}
	autoPolicies := []ValueLogAutoPolicy{
		ValueLogAutoBalanced,
		ValueLogAutoThroughput,
		ValueLogAutoSize,
	}
	genPolicies := []ValueLogGenerationPolicy{
		ValueLogGenerationDefault,
		ValueLogGenerationOff,
		ValueLogGenerationHotWarmCold,
	}

	for _, goal := range goals {
		for _, mode := range modes {
			for _, codec := range codecs {
				for _, ap := range autoPolicies {
					for _, gp := range genPolicies {
						d := &DB{
							indexOuterLeavesInValueLog: true,
							valueLogCompressionGoal:    goal,
							valueLogCompression:        mode,
							valueLogBlockCodec:         codec,
							valueLogAutoPolicy:         ap,
							valueLogGenerationPolicy:   gp,
						}
						want := compresspolicy.TargetCodecIsZSTD(d.compressPolicyIntent(compresspolicy.TierGen1WarmRewrite))
						if got := d.leafGenerationPackTargetCodecIsZSTD(); got != want {
							t.Fatalf("goal=%s mode=%d codec=%d ap=%d gp=%d: leafGenerationPackTargetCodecIsZSTD=%t want %t",
								goal, mode, codec, ap, gp, got, want)
						}
						if got := d.valueLogRewriteTargetCodecIsZSTD(); got != want {
							t.Fatalf("goal=%s mode=%d codec=%d ap=%d gp=%d: valueLogRewriteTargetCodecIsZSTD=%t want %t",
								goal, mode, codec, ap, gp, got, want)
						}
					}
				}
			}
		}
	}
}

func TestRewriteWriter_ReadLatencyBoundsFrameKAndRawBytes(t *testing.T) {
	dec := compresspolicy.Resolve(compresspolicy.Intent{
		Goal: compresspolicy.GoalReadLatency,
		Tier: compresspolicy.TierGen1WarmRewrite,
	}, compresspolicy.StreamObservation{})
	if dec.MaxFrameK != 8 || dec.TargetFrameBytes != 16<<10 {
		t.Fatalf("GoalReadLatency rewrite decision=(maxK=%d target=%d), want (8, 16KiB)", dec.MaxFrameK, dec.TargetFrameBytes)
	}

	dir := t.TempDir()
	w := newRewriteWriter(dir, 0, 0, 0)
	w.blockCompression = dec.Enabled
	w.blockCodec = dec.Codec
	w.blockBatchMaxKLimit = dec.MaxFrameK
	w.blockBatchMaxRawCap = dec.TargetFrameBytes
	if err := w.ensureWriter(); err != nil {
		t.Fatalf("ensureWriter: %v", err)
	}
	defer func() { _ = w.Close() }()

	if got := w.blockBatchMaxRawBytes(); got != 16<<10 {
		t.Fatalf("blockBatchMaxRawBytes()=%d want %d", got, 16<<10)
	}
	payload := bytes.Repeat([]byte("a"), 256)
	for i := 1; i <= 20; i++ {
		if _, err := w.appendBlockValue(uint64(i), payload); err != nil {
			t.Fatalf("appendBlockValue(%d): %v", i, err)
		}
		if len(w.pendingBlockRecords) > dec.MaxFrameK {
			t.Fatalf("pendingBlockRecords=%d exceeded GoalReadLatency MaxFrameK=%d at record %d",
				len(w.pendingBlockRecords), dec.MaxFrameK, i)
		}
	}
	if err := w.flushPendingBatches(); err != nil {
		t.Fatalf("flushPendingBatches: %v", err)
	}
}

func TestRewriteWriter_PropagatesBlockZSTDLevelAndClone(t *testing.T) {
	cases := []struct {
		name      string
		goal      CompressionGoal
		tier      compresspolicy.LifecycleTier
		wantLevel zstd.EncoderLevel
	}{
		{
			name:      "legacy_goal_auto_warm_keeps_fastest_parity",
			goal:      CompressionGoalAuto,
			tier:      compresspolicy.TierGen1WarmRewrite,
			wantLevel: zstd.SpeedFastest,
		},
		{
			name:      "legacy_goal_auto_cold_keeps_fastest_parity",
			goal:      CompressionGoalAuto,
			tier:      compresspolicy.TierColdCompact,
			wantLevel: zstd.SpeedFastest,
		},
		{
			name:      "goal_storage_dense_warm_uses_default",
			goal:      CompressionGoalStorageDense,
			tier:      compresspolicy.TierGen1WarmRewrite,
			wantLevel: zstd.SpeedDefault,
		},
		{
			name:      "goal_storage_dense_cold_uses_better",
			goal:      CompressionGoalStorageDense,
			tier:      compresspolicy.TierColdCompact,
			wantLevel: zstd.SpeedBetterCompression,
		},
		{
			name:      "goal_balanced_warm_uses_default",
			goal:      CompressionGoalBalanced,
			tier:      compresspolicy.TierGen1WarmRewrite,
			wantLevel: zstd.SpeedDefault,
		},
		{
			name:      "goal_balanced_cold_uses_better",
			goal:      CompressionGoalBalanced,
			tier:      compresspolicy.TierColdCompact,
			wantLevel: zstd.SpeedBetterCompression,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d := &DB{
				indexOuterLeavesInValueLog: true,
				valueLogCompressionGoal:    tc.goal,
				valueLogCompression:        ValueLogCompressionBlock,
				valueLogBlockCodec:         ValueLogBlockZSTD,
			}
			dec := compresspolicy.Resolve(d.compressPolicyIntent(tc.tier), compresspolicy.StreamObservation{})
			gotLevel := zstdEncoderLevelFromPolicy(dec.ZSTDLevel)
			if gotLevel != tc.wantLevel {
				t.Fatalf("resolved zstd level=%v want %v (dec=%+v)", gotLevel, tc.wantLevel, dec)
			}

			dir := t.TempDir()
			w := newRewriteWriter(dir, 0, 0, 0)
			w.ConfigureLeafLog(dir, rewriteLeafLogLaneID, 0)
			w.blockCompression = dec.Enabled
			w.blockCodec = dec.Codec
			w.leafBlockCodec = dec.Codec
			w.blockZSTDLevel = gotLevel
			w.leafBlockZSTDLevel = gotLevel
			w.blockBatchMaxKLimit = 8
			w.blockBatchMaxRawCap = 16 << 10
			defer func() { _ = w.Close() }()

			clonedAny, err := w.cloneLeafPageLogLane(newLeafLogSeqAllocator(0), newRewriteRIDAllocator(1, nil))
			if err != nil {
				t.Fatalf("cloneLeafPageLogLane: %v", err)
			}
			cloned := clonedAny.(*rewriteWriter)
			defer func() { _ = cloned.Close() }()
			if cloned.blockZSTDLevel != tc.wantLevel || cloned.leafBlockZSTDLevel != tc.wantLevel {
				t.Fatalf("cloned zstd levels=(%v,%v) want (%v,%v)",
					cloned.blockZSTDLevel, cloned.leafBlockZSTDLevel, tc.wantLevel, tc.wantLevel)
			}
			if cloned.blockBatchMaxKLimit != 8 || cloned.blockBatchMaxRawCap != 16<<10 {
				t.Fatalf("cloned batch limits=(%d,%d) want (8,%d)",
					cloned.blockBatchMaxKLimit, cloned.blockBatchMaxRawCap, 16<<10)
			}
		})
	}
}

func TestAllowRewriteDictForIntent_PolicyMatrix(t *testing.T) {
	// Legacy GoalAuto preserves value-dict suppression for Block/Off while
	// allowing leaf dicts whenever compression is enabled.
	autoBlockIntent := compresspolicyIntentFromOptions(
		compresspolicy.TierGen1WarmRewrite, CompressionGoalAuto, DurabilityDurable,
		ValueLogCompressionBlock, ValueLogAutoBalanced, ValueLogBlockZSTD, false, false,
	)
	if !allowRewriteDictForIntent(autoBlockIntent) {
		t.Fatalf("GoalAuto+Block expected leaf dict allowed for legacy parity")
	}
	if allowValueRewriteDictForIntent(autoBlockIntent) {
		t.Fatalf("GoalAuto+Block expected value dict disabled for legacy parity")
	}

	autoOffIntent := compresspolicyIntentFromOptions(
		compresspolicy.TierGen1WarmRewrite, CompressionGoalAuto, DurabilityDurable,
		ValueLogCompressionOff, ValueLogAutoBalanced, ValueLogBlockZSTD, false, false,
	)
	if allowRewriteDictForIntent(autoOffIntent) || allowValueRewriteDictForIntent(autoOffIntent) {
		t.Fatalf("GoalAuto+Off expected dicts disabled")
	}

	// Balanced and StorageDense permit dicts during rewrite/compaction.
	for _, goal := range []CompressionGoal{CompressionGoalBalanced, CompressionGoalStorageDense} {
		intent := compresspolicyIntentFromOptions(
			compresspolicy.TierGen1WarmRewrite, goal, DurabilityDurable,
			ValueLogCompressionBlock, ValueLogAutoBalanced, ValueLogBlockZSTD, false, false,
		)
		if !allowRewriteDictForIntent(intent) || !allowValueRewriteDictForIntent(intent) {
			t.Fatalf("goal=%s expected rewrite dicts permitted", goal)
		}
	}

	// Off, ReadLatency, and WriteSpeed suppress dicts during rewrite/compaction.
	for _, goal := range []CompressionGoal{
		CompressionGoalOff,
		CompressionGoalReadLatency,
		CompressionGoalWriteSpeed,
	} {
		intent := compresspolicyIntentFromOptions(
			compresspolicy.TierGen1WarmRewrite, goal, DurabilityDurable,
			ValueLogCompressionAuto, ValueLogAutoBalanced, ValueLogBlockZSTD, false, false,
		)
		if allowRewriteDictForIntent(intent) || allowValueRewriteDictForIntent(intent) {
			t.Fatalf("goal=%s expected rewrite dicts suppressed", goal)
		}
	}
}

func scanSegmentFrameStats(t *testing.T, segPath string) (frames int, maxK int, minlzFrames int, zstdFrames int, dictFrames int, compressedFrames int) {
	t.Helper()
	const recordFlagGrouped byte = 1 << 0
	data, err := os.ReadFile(segPath)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", segPath, err)
	}
	off := 0
	for off+valuelog.HeaderSize <= len(data) {
		valLen := int(binary.LittleEndian.Uint32(data[off+16 : off+20]))
		end := off + valuelog.HeaderSize + valLen
		if valLen <= 0 || end > len(data) {
			break
		}
		if data[off+5]&recordFlagGrouped != 0 {
			hdr, _, _, _, decErr := valuelog.DecodeFrame(data[off+valuelog.HeaderSize : end])
			if decErr != nil {
				t.Fatalf("DecodeFrame(%s@%d): %v", segPath, off, decErr)
			}
			frames++
			if int(hdr.K) > maxK {
				maxK = int(hdr.K)
			}
			if hdr.DictID != 0 {
				dictFrames++
			}
			if hdr.Flags&valuelog.FrameFlagCompressed != 0 {
				compressedFrames++
				switch valuelog.BlockCodec(hdr.Reserved) {
				case valuelog.BlockCodecMinLZ:
					minlzFrames++
				case valuelog.BlockCodecZSTD, valuelog.BlockCodecZSTDByteSplit4:
					zstdFrames++
				}
			}
		} else {
			frames++
			if maxK < 1 {
				maxK = 1
			}
		}
		off = end
	}
	return frames, maxK, minlzFrames, zstdFrames, dictFrames, compressedFrames
}

func TestStandaloneLeafPageLog_ReadLatencySplitsBatchesAtMaxK(t *testing.T) {
	dir := t.TempDir()
	log, err := NewStandaloneLeafPageLog(dir, StandaloneLeafPageLogOptions{
		CompressionGoal: CompressionGoalReadLatency,
		Compression:     ValueLogCompressionBlock,
		BlockCodec:      ValueLogBlockZSTD,
	})
	if err != nil {
		t.Fatalf("NewStandaloneLeafPageLog: %v", err)
	}
	pages := make([][]byte, 20)
	for i := range pages {
		pages[i] = bytes.Repeat([]byte(fmt.Sprintf("leaf-page-%02d-repetitive-payload-", i)), page.PageSize/32)[:page.PageSize]
	}
	batchLog, ok := log.(interface {
		AppendLeafPages([][]byte) ([]page.LeafLogPtr, error)
	})
	if !ok {
		_ = log.Close()
		t.Fatalf("standalone leaf log does not implement AppendLeafPages")
	}
	if _, err := batchLog.AppendLeafPages(pages); err != nil {
		_ = log.Close()
		t.Fatalf("AppendLeafPages: %v", err)
	}
	if err := log.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	leafDir := LeafLogDirPath(dir)
	entries, err := os.ReadDir(leafDir)
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", leafDir, err)
	}
	totalFrames := 0
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".log") {
			continue
		}
		frames, maxK, minlzFrames, zstdFrames, dictFrames, _ := scanSegmentFrameStats(t, filepath.Join(leafDir, e.Name()))
		totalFrames += frames
		if maxK > 8 {
			t.Fatalf("leaf segment %s maxK=%d exceeded GoalReadLatency limit 8", e.Name(), maxK)
		}
		if minlzFrames == 0 || zstdFrames != 0 || dictFrames != 0 {
			t.Fatalf("leaf segment %s expected MinLZ-only frames, got minlz=%d zstd=%d dict=%d",
				e.Name(), minlzFrames, zstdFrames, dictFrames)
		}
	}
	if totalFrames < 3 {
		t.Fatalf("expected 20 pages to split into >=3 frames (K<=8), got %d frames", totalFrames)
	}
}

func TestValueLogRewriteOffline_HonorsReadLatencyAndOff(t *testing.T) {
	dir := t.TempDir()
	baseOpts := Options{
		Dir:        dir,
		Durability: DurabilityWALOffRelaxed,
		ValueLog: ValueLogOptions{
			Compression:      ValueLogCompressionBlock,
			BlockCodec:       ValueLogBlockZSTD,
			PointerThreshold: 64,
		},
	}
	d, err := Open(baseOpts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	// Write a grouped K=16 ZSTD value-log segment directly and point keys at it.
	segPath := filepath.Join(ValueLogDirPath(dir), "value-l0-000001.log")
	fileID, err := valuelog.EncodeFileID(0, 1)
	if err != nil {
		_ = d.Close()
		t.Fatalf("EncodeFileID: %v", err)
	}
	w, err := valuelog.NewWriter(segPath, fileID)
	if err != nil {
		_ = d.Close()
		t.Fatalf("NewWriter: %v", err)
	}
	w.SetBlockCompression(valuelog.BlockCodecZSTD, true)
	const count = 16
	recs := make([]valuelog.Record, count)
	keys := make([][]byte, count)
	vals := make([][]byte, count)
	for i := 0; i < count; i++ {
		keys[i] = []byte(fmt.Sprintf("offline-k-%04d", i))
		vals[i] = bytes.Repeat([]byte(fmt.Sprintf(`{"id":%d,"payload":"offline_rewrite_zstd_source_payload_"}`, i)), 32)
		recs[i] = valuelog.Record{RID: uint64(i + 1), Value: vals[i]}
	}
	ptrs, err := w.AppendFrame(0, nil, recs)
	if err != nil {
		_ = w.Close()
		_ = d.Close()
		t.Fatalf("AppendFrame: %v", err)
	}
	if err := w.Close(); err != nil {
		_ = d.Close()
		t.Fatalf("Close writer: %v", err)
	}
	if err := d.valueLogManager.Refresh(); err != nil {
		_ = d.Close()
		t.Fatalf("Refresh: %v", err)
	}
	b := d.NewBatch()
	pb := b.(interface {
		SetPointer(key []byte, ptr page.ValuePtr) error
	})
	for i := 0; i < count; i++ {
		if err := pb.SetPointer(keys[i], ptrs[i]); err != nil {
			_ = b.Close()
			_ = d.Close()
			t.Fatalf("SetPointer(%d): %v", i, err)
		}
	}
	if err := b.WriteSync(); err != nil {
		_ = b.Close()
		_ = d.Close()
		t.Fatalf("WriteSync: %v", err)
	}
	_ = b.Close()
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// 1. Offline rewrite with CompressionGoalReadLatency must convert grouped
	// K=16 ZSTD -> MinLZ with K<=8 and zero dicts.
	readLatOpts := baseOpts
	readLatOpts.ValueLog.CompressionGoal = CompressionGoalReadLatency
	if _, err := ValueLogRewriteOffline(readLatOpts); err != nil {
		t.Fatalf("ValueLogRewriteOffline(read_latency): %v", err)
	}
	entries, err := os.ReadDir(ValueLogDirPath(dir))
	if err != nil {
		t.Fatalf("ReadDir(read_latency): %v", err)
	}
	sawMinLZ := false
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".log") {
			continue
		}
		_, maxK, minlzFrames, zstdFrames, dictFrames, _ := scanSegmentFrameStats(t, filepath.Join(ValueLogDirPath(dir), e.Name()))
		if maxK > 8 {
			t.Fatalf("offline read_latency segment %s maxK=%d > 8", e.Name(), maxK)
		}
		if zstdFrames != 0 || dictFrames != 0 {
			t.Fatalf("offline read_latency segment %s had zstd=%d dict=%d, want 0", e.Name(), zstdFrames, dictFrames)
		}
		if minlzFrames > 0 {
			sawMinLZ = true
		}
	}
	if !sawMinLZ {
		t.Fatalf("offline read_latency rewrite produced no MinLZ frames")
	}

	// 2. Offline rewrite with CompressionGoalOff must emit uncompressed records.
	offOpts := baseOpts
	offOpts.ValueLog.CompressionGoal = CompressionGoalOff
	if _, err := ValueLogRewriteOffline(offOpts); err != nil {
		t.Fatalf("ValueLogRewriteOffline(off): %v", err)
	}
	entries, err = os.ReadDir(ValueLogDirPath(dir))
	if err != nil {
		t.Fatalf("ReadDir(off): %v", err)
	}
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".log") {
			continue
		}
		_, _, minlzFrames, zstdFrames, dictFrames, compressedFrames := scanSegmentFrameStats(t, filepath.Join(ValueLogDirPath(dir), e.Name()))
		if compressedFrames != 0 || minlzFrames != 0 || zstdFrames != 0 || dictFrames != 0 {
			t.Fatalf("offline off segment %s had compressed=%d minlz=%d zstd=%d dict=%d, want all 0",
				e.Name(), compressedFrames, minlzFrames, zstdFrames, dictFrames)
		}
	}

	// Verify every key still reads back byte-identical.
	verifyDB, err := Open(baseOpts)
	if err != nil {
		t.Fatalf("Open(verify): %v", err)
	}
	defer func() { _ = verifyDB.Close() }()
	for i := 0; i < count; i++ {
		got, err := verifyDB.Get(keys[i])
		if err != nil {
			t.Fatalf("Get(%d): %v", i, err)
		}
		if !bytes.Equal(got, vals[i]) {
			t.Fatalf("Get(%d): payload mismatch len=%d want=%d", i, len(got), len(vals[i]))
		}
	}
}
