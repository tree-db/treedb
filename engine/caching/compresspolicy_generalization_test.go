package caching

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"path/filepath"
	"testing"

	"github.com/tree-db/compress/zstd"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/compression"
	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/valuelog"
)

func makeAlignedFloat32Batch(n, floatsPerRec int) []byte {
	buf := make([]byte, n*floatsPerRec*4)
	for i := 0; i < n*floatsPerRec; i++ {
		v := float32(1000.0 + float64(i%32)*0.001)
		binary.LittleEndian.PutUint32(buf[i*4:], math.Float32bits(v))
	}
	return buf
}

// TestCP5_ByteSplit4CandidateInAutoSelector verifies Task 1(a): aligned
// float32/uint32 payloads in Auto mode can probe and select
// BlockCodecZSTDByteSplit4 via CompeteCandidates.
func TestCP5_ByteSplit4CandidateInAutoSelector(t *testing.T) {
	if vlogBlockCodecCount < 5 {
		t.Fatalf("expected vlogBlockCodecCount >= 5 to include BlockCodecZSTDByteSplit4, got %d", vlogBlockCodecCount)
	}
	if idx := vlogBlockCodecIndex(valuelog.BlockCodecZSTDByteSplit4); idx == vlogBlockCodecIndex(valuelog.BlockCodecSnappy) {
		t.Fatalf("BlockCodecZSTDByteSplit4 collapsed to Snappy index %d", idx)
	}
	if got := normalizeSelectorBlockCodec(valuelog.BlockCodecZSTDByteSplit4); got != valuelog.BlockCodecZSTDByteSplit4 {
		t.Fatalf("normalizeSelectorBlockCodec(BlockCodecZSTDByteSplit4) = %v, want BlockCodecZSTDByteSplit4", got)
	}

	s := newVlogCompressionSelectorWithSeed(vlogAutoBalanced, 0, 0, valuelog.BlockCodecMinLZ)
	s.dwellBytes = 0
	s.exploreBytes = 0
	s.exploreRemaining = 0

	// 4-byte-aligned float32 record size.
	const unitBytes = 4096
	sample := makeAlignedFloat32Batch(1, unitBytes/4)
	if len(sample) != unitBytes || len(sample)%4 != 0 {
		t.Fatalf("invalid aligned sample len=%d", len(sample))
	}

	// ByteSplit4 wins decisively on ratio and acceptable throughput.
	for i := 0; i < 8; i++ {
		s.observe(vlogWriteOff, valuelog.BlockCodecNone, unitBytes, unitBytes, 4000, false)
		s.observe(vlogWriteBlock, valuelog.BlockCodecMinLZ, unitBytes, 3400, 4500, false)
		s.observe(vlogWriteBlock, valuelog.BlockCodecZSTD, unitBytes, 2600, 8000, false)
		s.observe(vlogWriteBlock, valuelog.BlockCodecZSTDByteSplit4, unitBytes, 900, 8500, false)
	}

	mode, codec, probe := s.choose(false, unitBytes, unitBytes)
	if probe {
		t.Fatalf("unexpected probe when exploreBytes=0")
	}
	if mode != vlogWriteBlock || codec != valuelog.BlockCodecZSTDByteSplit4 {
		t.Fatalf("aligned float32 batch expected BlockCodecZSTDByteSplit4, got mode=%v codec=%v", mode, codec)
	}

	// Unaligned payload length must NOT select BlockCodecZSTDByteSplit4.
	modeUnaligned, codecUnaligned, _ := s.choose(false, 4095, 4095)
	if modeUnaligned == vlogWriteBlock && codecUnaligned == valuelog.BlockCodecZSTDByteSplit4 {
		t.Fatalf("unaligned 4095-byte payload must not select BlockCodecZSTDByteSplit4")
	}
}

// TestCP5_COWAllowsDictLZ4 verifies Task 1(b): COW caching.DB no longer
// hard-disables dict_lz4 when CP2 budgeted COW dict_lz4 decoding is present.
func TestCP5_COWAllowsDictLZ4(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{
		Dir: dir,
	})
	if err != nil {
		t.Fatalf("open backend cow_btree: %v", err)
	}
	defer func() { _ = backend.Close() }()

	cached, err := Open(dir, backend, Options{
		MemtableMode:             "cow_btree",
		DisableWAL:               true,
		AllowUnsafe:              true,
		ValueLogPointerThreshold: 64,
		ValueLogCompression:      uint8(vlogCompressionAuto),
		ValueLogAutoPolicy:       uint8(vlogAutoThroughput),
	})
	if err != nil {
		t.Fatalf("open cached cow_btree: %v", err)
	}
	defer func() { _ = cached.Close() }()

	for i := range cached.lanes {
		s := cached.lanes[i].vlogCompressionSelector
		if s == nil {
			continue
		}
		if s.disableDictLZ4 {
			t.Fatalf("expected COW lane %d selector to allow dict_lz4 (disableDictLZ4=false)", i)
		}
	}

	sel := cached.lanes[0].vlogCompressionSelector
	sel.dwellBytes = 0
	sel.exploreBytes = 0
	sel.exploreRemaining = 0
	for i := 0; i < 8; i++ {
		sel.observeWithDictID(vlogWriteOff, valuelog.BlockCodecNone, 0, 1024, 1024, 1000, false)
		sel.observeWithDictID(vlogWriteBlock, valuelog.BlockCodecSnappy, 0, 1024, 700, 1000, false)
		sel.observeWithDictID(vlogWriteDictLZ4, valuelog.BlockCodecLZ4, 42, 1024, 300, 500, false)
		sel.observeWithDictID(vlogWriteDict, valuelog.BlockCodecZSTD, 42, 1024, 320, 1500, false)
	}
	mode, codec, _ := cached.resolveVlogWriteMode(&cached.lanes[0], 42, 1024, 1024, false)
	if mode != vlogWriteDictLZ4 || codec != valuelog.BlockCodecLZ4 {
		t.Fatalf("COW resolveVlogWriteMode expected vlogWriteDictLZ4/LZ4, got mode=%v codec=%v", mode, codec)
	}
}

// TestCP5_HotStreamLeafVLogAutoFrameLimits verifies Task 1(c): compressPolicyIntent
// populates Intent.Stream accurately and hot StreamLeafVLog writes under GoalAuto
// honor CP1's 16 KiB / K=4 limits rather than 32 KiB / K=8.
func TestCP5_HotStreamLeafVLogAutoFrameLimits(t *testing.T) {
	db := &DB{
		valueLogCompressionGoal:    compresspolicy.GoalAuto,
		valueLogCompressionMode:    uint8(vlogCompressionAuto),
		valueLogAutoPolicy:         uint8(vlogAutoBalanced),
		valueLogBlockCodec:         valuelog.BlockCodecMinLZ,
		valueLogBlockTargetBytes:   256 << 10,
		indexOuterLeavesInValueLog: true,
	}
	db.leafLog = lane{id: leafLogLaneID}
	valLane := &lane{id: 0}

	leafIntent := db.compressPolicyIntent(compresspolicy.TierGen0HotLeaf, valuelog.BlockCodecMinLZ)
	if leafIntent.Stream != compresspolicy.StreamLeafVLog {
		t.Fatalf("TierGen0HotLeaf Intent.Stream = %v, want StreamLeafVLog", leafIntent.Stream)
	}
	valIntent := db.compressPolicyIntent(compresspolicy.TierGen0HotValue, valuelog.BlockCodecMinLZ)
	if valIntent.Stream != compresspolicy.StreamValueVLog {
		t.Fatalf("TierGen0HotValue Intent.Stream = %v, want StreamValueVLog", valIntent.Stream)
	}

	targetBytes, maxK := db.compressionGoalFrameLimits(&db.leafLog)
	if targetBytes != compresspolicy.DefaultLeafVLogAutoTargetFrameBytes || maxK != compresspolicy.DefaultLeafVLogAutoMaxFrameK {
		t.Fatalf("GoalAuto StreamLeafVLog limits = (%d, %d), want (%d, %d)",
			targetBytes, maxK,
			compresspolicy.DefaultLeafVLogAutoTargetFrameBytes,
			compresspolicy.DefaultLeafVLogAutoMaxFrameK)
	}

	// Seed a compressible ratio so uncapped leaf grouping would pick > 4.
	minlzIdx := vlogBlockCodecIndex(valuelog.BlockCodecMinLZ)
	db.leafLog.vlogBlockRatioSamples[minlzIdx].Store(4)
	db.leafLog.vlogBlockRatioBits[minlzIdx].Store(math.Float64bits(0.10))

	gotK := db.chooseValueLogBlockWriteK(&db.leafLog, 64, 64*4096, valuelog.BlockCodecMinLZ)
	if gotK < 1 || gotK > compresspolicy.DefaultLeafVLogAutoMaxFrameK {
		t.Fatalf("GoalAuto StreamLeafVLog chooseValueLogBlockWriteK = %d, want 1..%d",
			gotK, compresspolicy.DefaultLeafVLogAutoMaxFrameK)
	}

	if rawLim := db.valueLogBlockRawLimit(&db.leafLog, vlogWriteBlock, valuelog.BlockCodecMinLZ, false); rawLim != compresspolicy.DefaultLeafVLogAutoTargetFrameBytes {
		t.Fatalf("GoalAuto StreamLeafVLog valueLogBlockRawLimit = %d, want %d",
			rawLim, compresspolicy.DefaultLeafVLogAutoTargetFrameBytes)
	}

	// ZSTD must not hit an arbitrary 8 KiB cliff on value_vlog vs 32 KiB for MinLZ.
	zstdLim := db.valueLogBlockRawLimit(valLane, vlogWriteBlock, valuelog.BlockCodecZSTD, false)
	minlzLim := db.valueLogBlockRawLimit(valLane, vlogWriteBlock, valuelog.BlockCodecMinLZ, false)
	if zstdLim != minlzLim {
		t.Fatalf("valueLogBlockRawLimit ZSTD (%d) != MinLZ (%d); remove hardcoded 8 KiB ZSTD cliff", zstdLim, minlzLim)
	}
}

// TestCP5_COWMaintenanceDetectsSuboptimalLZ4AndSnappy verifies Task 1(d):
// LZ4 and Snappy Gen0 COW value segments are recognized as suboptimal for
// warm promotion by cow_vlog_codec_maintenance.go / cow_checkpoint_fallback.go.
func TestCP5_COWMaintenanceDetectsSuboptimalLZ4AndSnappy(t *testing.T) {
	ctx := context.Background()
	for _, codec := range []valuelog.BlockCodec{
		valuelog.BlockCodecSnappy,
		valuelog.BlockCodecLZ4,
		valuelog.BlockCodecMinLZ,
	} {
		t.Run(fmt.Sprintf("codec_%d", codec), func(t *testing.T) {
			dir := t.TempDir()
			segPath := filepath.Join(dir, "value-l0-000001.log")
			fileID, err := valuelog.EncodeFileID(0, 1)
			if err != nil {
				t.Fatalf("EncodeFileID: %v", err)
			}
			w, err := valuelog.NewWriter(segPath, fileID)
			if err != nil {
				t.Fatalf("NewWriter: %v", err)
			}
			w.SetBlockCompression(codec, true)
			recs := make([]valuelog.Record, 8)
			payload := make([]byte, 2048)
			for i := range payload {
				payload[i] = byte('a' + (i % 16))
			}
			for i := range recs {
				recs[i] = valuelog.Record{RID: uint64(i + 1), Value: payload}
			}
			if _, err := w.AppendFrame(0, nil, recs); err != nil {
				_ = w.Close()
				t.Fatalf("AppendFrame: %v", err)
			}
			if err := w.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			intent := compresspolicy.Intent{
				Goal: compresspolicy.GoalBalanced,
				Tier: compresspolicy.TierGen1WarmRewrite,
			}
			sub, err := segmentEncodingSuboptimalForTier(ctx, segPath, intent)
			if err != nil {
				t.Fatalf("segmentEncodingSuboptimalForTier(%v): %v", codec, err)
			}
			if !sub {
				t.Fatalf("expected Gen0 %v segment to be flagged suboptimal for %v", codec, intent.Tier)
			}
		})
	}
}

// TestCP5_HotGen0ZSTDLevelFastestAndNoFakePriors verifies CP5 removes
// hardcoded ZSTDLevelDefault mislabeling of hot zstd.SpeedFastest and removes
// synthetic 0.89..0.93 / 0.88..0.97 priors on unprobed selectors.
func TestCP5_HotGen0ZSTDLevelFastestAndNoFakePriors(t *testing.T) {
	hotIntent := compresspolicy.Intent{Goal: compresspolicy.GoalAuto, Tier: compresspolicy.TierGen0HotValue, Stream: compresspolicy.StreamValueVLog}
	id := candidateIDFromVlogAutoForIntent(vlogAutoCandidateBlockZSTD, hotIntent)
	if id.ZSTDLevel != compresspolicy.ZSTDLevelFastest {
		t.Fatalf("hot Gen0 BlockCodecZSTD ZSTDLevel = %v, want ZSTDLevelFastest", id.ZSTDLevel)
	}
	warmIntent := compresspolicy.Intent{Goal: compresspolicy.GoalBalanced, Tier: compresspolicy.TierGen1WarmRewrite, Stream: compresspolicy.StreamValueVLog}
	warmID := candidateIDFromVlogAutoForIntent(vlogAutoCandidateBlockZSTD, warmIntent)
	if warmID.ZSTDLevel != compresspolicy.ZSTDLevelDefault {
		t.Fatalf("warm Gen1 BlockCodecZSTD ZSTDLevel = %v, want ZSTDLevelDefault", warmID.ZSTDLevel)
	}

	s := newVlogCompressionSelectorWithSeed(vlogAutoBalanced, 0, 0, valuelog.BlockCodecMinLZ)
	for _, c := range vlogAutoCandidatesWithDict {
		if m := s.metric(c); m.samples != 0 || m.ratio != 0 || m.throughput != 0 {
			t.Fatalf("unprobed candidate %v has fake prior %+v", c, m)
		}
	}
	s.seedDictCandidate(0.25)
	if m := s.metrics[vlogAutoCandidateDictLZ4]; m.samples != 0 || m.ratio != 0 || m.throughput != 0 {
		t.Fatalf("seeded dict_lz4 fabricated metrics %+v instead of unprobed seed hint", m)
	}
	if !s.seededCandidates[vlogAutoCandidateDictLZ4] || s.seededRatios[vlogAutoCandidateDictLZ4] != 0.25 {
		t.Fatalf("expected seeded dict_lz4 hint=0.25, got seeded=%t ratio=%v",
			s.seededCandidates[vlogAutoCandidateDictLZ4], s.seededRatios[vlogAutoCandidateDictLZ4])
	}
}

// TestCP5_CachedDecisionZeroAllocs verifies 0 extra steady-state heap allocs
// on cached hot selector decisions.
func TestCP5_CachedDecisionZeroAllocs(t *testing.T) {
	s := newVlogCompressionSelectorWithSeed(vlogAutoBalanced, 0, 0, valuelog.BlockCodecMinLZ)
	s.dwellBytes = 0
	s.exploreBytes = 0
	s.exploreRemaining = 0
	for i := 0; i < 8; i++ {
		s.observe(vlogWriteOff, valuelog.BlockCodecNone, 4096, 4096, 4000, false)
		s.observe(vlogWriteBlock, valuelog.BlockCodecMinLZ, 4096, 1200, 4500, false)
		s.observe(vlogWriteBlock, valuelog.BlockCodecLZ4, 4096, 1400, 4200, false)
	}
	// Warm the bounded CompetitionCache.
	mode, codec, probe := s.choose(false, 4096, 4096)
	if probe || mode != vlogWriteBlock {
		t.Fatalf("unexpected warmup result: mode=%v codec=%v probe=%t", mode, codec, probe)
	}
	allocs := testing.AllocsPerRun(200, func() {
		s.choose(false, 4096, 4096)
	})
	if allocs != 0 {
		t.Fatalf("cached steady-state selector choose() allocated %.2f allocs/run, want 0", allocs)
	}
}

// TestCP5_NonDictCodecScanIgnoresDictLZ4AndHonorsDisableGenerational verifies
// P1-1: dict_lz4 frames (Reserved == BlockCodecLZ4, DictID != 0) are never
// misclassified as plain LZ4 block frames, and DisableGenerational returns nil.
func TestCP5_NonDictCodecScanIgnoresDictLZ4AndHonorsDisableGenerational(t *testing.T) {
	ctx := context.Background()
	disabledIntent := compresspolicy.Intent{
		Goal:     compresspolicy.GoalBalanced,
		Tier:     compresspolicy.TierGen1WarmRewrite,
		Override: compresspolicy.ExplicitOverride{DisableGenerational: true},
	}
	if got := suboptimalGen0CodecsForIntent(disabledIntent); len(got) != 0 {
		t.Fatalf("suboptimalGen0CodecsForIntent(DisableGenerational=true) = %v, want empty", got)
	}

	dir := t.TempDir()
	values := make([][]byte, 32)
	var history bytes.Buffer
	for i := range values {
		v := []byte(fmt.Sprintf(`{"$type":"app.bsky.feed.post","createdAt":"2026-04-01T12:00:%02d.000Z","did":"did:plc:%08x","text":"dict_lz4 header scan regression record %06d repeated json payload"}`, i%60, uint32(i)*2654435761, i))
		values[i] = v
		history.Write(v)
	}
	dict, err := zstd.BuildDict(zstd.BuildDictOptions{
		ID:       1,
		Contents: values,
		History:  history.Bytes(),
		Offsets:  [3]int{1, 4, 8},
		Level:    zstd.SpeedFastest,
	})
	if err != nil || len(dict) == 0 {
		t.Fatalf("BuildDict: %v", err)
	}
	segPath := filepath.Join(dir, "value-l0-000001.log")
	fileID, err := valuelog.EncodeFileID(0, 1)
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}
	w, err := valuelog.NewWriter(segPath, fileID)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	w.SetDictCodec(valuelog.BlockCodecLZ4)
	recs := make([]valuelog.Record, len(values))
	for i, v := range values {
		recs[i] = valuelog.Record{RID: uint64(i + 1), Value: v}
	}
	if _, err := w.AppendFrame(77, dict, recs); err != nil {
		_ = w.Close()
		t.Fatalf("AppendFrame(dict_lz4): %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Confirm the raw valuelog helper still sees the frame tag (explaining the bug).
	hasDictLZ4, err := fileHasAnyBlockCodecFrames(ctx, segPath, valuelog.BlockCodecLZ4)
	if err != nil {
		t.Fatalf("fileHasAnyBlockCodecFrames(dict_lz4): %v", err)
	}
	if hasDictLZ4 {
		t.Fatalf("expected dict_lz4 segment NOT to match plain non-dict BlockCodecLZ4")
	}
	warmIntent := compresspolicy.Intent{
		Goal: compresspolicy.GoalBalanced,
		Tier: compresspolicy.TierGen1WarmRewrite,
	}
	sub, err := segmentEncodingSuboptimalForTier(ctx, segPath, warmIntent)
	if err != nil {
		t.Fatalf("segmentEncodingSuboptimalForTier(dict_lz4): %v", err)
	}
	if sub {
		t.Fatalf("expected dict_lz4-only segment NOT to be flagged suboptimal")
	}
}

// TestCP5_COWCodecUpgradeDoesNotSealLZ4OrSnappyOrDictLZ4 verifies P1-1:
// active-lane sealing for COW codec upgrade only targets rewritable non-dict
// MinLZ segments until #1187 (CP9a) wires LZ4/Snappy into ValueLogRewritePlan.
func TestCP5_COWCodecUpgradeDoesNotSealLZ4OrSnappyOrDictLZ4(t *testing.T) {
	ctx := context.Background()
	writeBlockSeg := func(t *testing.T, dir string, seq int, codec valuelog.BlockCodec) string {
		t.Helper()
		segPath := filepath.Join(dir, valueLogName(0, seq))
		fileID, err := valuelog.EncodeFileID(0, uint32(seq))
		if err != nil {
			t.Fatalf("EncodeFileID: %v", err)
		}
		w, err := valuelog.NewWriter(segPath, fileID)
		if err != nil {
			t.Fatalf("NewWriter: %v", err)
		}
		w.SetBlockCompression(codec, true)
		payload := bytes.Repeat([]byte("compressible-payload-data-"), 128)
		recs := []valuelog.Record{
			{RID: 1, Value: payload},
			{RID: 2, Value: payload},
		}
		if _, err := w.AppendFrame(0, nil, recs); err != nil {
			_ = w.Close()
			t.Fatalf("AppendFrame(%v): %v", codec, err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		return segPath
	}

	warmIntent := compresspolicy.Intent{
		Goal: compresspolicy.GoalBalanced,
		Tier: compresspolicy.TierGen1WarmRewrite,
	}
	for _, tc := range []struct {
		name      string
		codec     valuelog.BlockCodec
		wantFound bool
	}{
		{name: "lz4_not_sealed", codec: valuelog.BlockCodecLZ4, wantFound: false},
		{name: "snappy_not_sealed", codec: valuelog.BlockCodecSnappy, wantFound: false},
		{name: "minlz_sealed", codec: valuelog.BlockCodecMinLZ, wantFound: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			maindbDir := t.TempDir()
			backend, err := backenddb.Open(backenddb.Options{Dir: maindbDir})
			if err != nil {
				t.Fatalf("open backend: %v", err)
			}
			cached, err := Open(maindbDir, backend, Options{
				MemtableMode: "cow_btree",
				DisableWAL:   true,
				AllowUnsafe:  true,
			})
			if err != nil {
				_ = backend.Close()
				t.Fatalf("open cached: %v", err)
			}
			defer func() { _ = cached.Close() }()

			vlogDir := cached.valueLogDirForLane(&cached.lanes[0])
			segPath := writeBlockSeg(t, vlogDir, 1, tc.codec)
			cached.lanes[0].vlogMu.Lock()
			cached.lanes[0].vlogPath = segPath
			cached.lanes[0].vlogSeq = 1
			cached.lanes[0].vlogMu.Unlock()

			_, found, err := cached.findOneActiveSuboptimalValueLogLaneOffLock(ctx, 1, warmIntent)
			if err != nil {
				t.Fatalf("findOneActiveSuboptimalValueLogLaneOffLock: %v", err)
			}
			if found != tc.wantFound {
				t.Fatalf("findOneActiveSuboptimalValueLogLaneOffLock(%v) found=%t, want %t", tc.codec, found, tc.wantFound)
			}
		})
	}
}

// TestCP5_ObserveWithDictIDDoesNotMutateDefaultCalibrator verifies P1-2:
// end-to-end append wallNs passed to observeWithDictID must never poison the
// process-wide compresspolicy.DefaultCalibrator().
func TestCP5_ObserveWithDictIDDoesNotMutateDefaultCalibrator(t *testing.T) {
	s := newVlogCompressionSelectorWithSeed(vlogAutoBalanced, 0, 0, valuelog.BlockCodecMinLZ)
	id := candidateIDFromVlogAutoForIntent(vlogAutoCandidateBlockLZ4, s.effectiveIntent())
	cal := compresspolicy.DefaultCalibrator()
	beforeEnc, beforeDec := cal.EffectiveCosts(id, 16<<10)

	// Feed extreme end-to-end wall times (e.g., 50ms fsync stall) across many samples.
	for i := 0; i < 16; i++ {
		s.observeWithDictID(vlogWriteBlock, valuelog.BlockCodecLZ4, 0, 16<<10, 4<<10, 50_000_000, false)
	}

	afterEnc, afterDec := cal.EffectiveCosts(id, 16<<10)
	if afterEnc != beforeEnc || afterDec != beforeDec {
		t.Fatalf("DefaultCalibrator mutated by observeWithDictID wallNs: before=(enc=%v,dec=%v) after=(enc=%v,dec=%v)",
			beforeEnc, beforeDec, afterEnc, afterDec)
	}
}

// TestCP5_ByteSplit4AlignmentGuardAcrossSelectorPaths verifies P2-3:
// unaligned payloads (e.g. 4095 bytes or unaligned mixed batch) never select or
// probe BlockCodecZSTDByteSplit4 on any selector path.
func TestCP5_ByteSplit4AlignmentGuardAcrossSelectorPaths(t *testing.T) {
	s := newVlogCompressionSelectorWithSeed(vlogAutoBalanced, 0, 0, valuelog.BlockCodecMinLZ)
	s.metrics[vlogAutoCandidateOff] = vlogCandidateMetrics{ratio: 1.0, throughput: 1.0, samples: 8}
	s.metrics[vlogAutoCandidateBlockMinLZ] = vlogCandidateMetrics{ratio: 0.60, throughput: 1.0, samples: 8}
	s.metrics[vlogAutoCandidateBlockZSTDByteSplit4] = vlogCandidateMetrics{ratio: 0.15, throughput: 1.5, samples: 8}

	if got := s.preferredCandidateForPayload(false, 4095, 4095); got == vlogAutoCandidateBlockZSTDByteSplit4 {
		t.Fatalf("preferredCandidateForPayload selected ByteSplit4 for unaligned 4095B payload")
	}
	if got := s.preferredCandidateForPayload(false, 4095*4+2, 4096); got == vlogAutoCandidateBlockZSTDByteSplit4 {
		t.Fatalf("preferredCandidateForPayload selected ByteSplit4 for unaligned batch rawPayloadBytes")
	}

	// Probe & exploration paths with unaligned unitPayloadBytes (and ByteSplit4 unprobed).
	s2 := newVlogCompressionSelectorWithSeed(vlogAutoBalanced, 0, 0, valuelog.BlockCodecMinLZ)
	s2.currentCandidate = vlogAutoCandidateOff
	s2.metrics[vlogAutoCandidateBlockMinLZ] = vlogCandidateMetrics{ratio: 1.0, throughput: 1.0, samples: 8}
	s2.metrics[vlogAutoCandidateBlockLZ4] = vlogCandidateMetrics{ratio: 1.0, throughput: 1.0, samples: 8}
	s2.metrics[vlogAutoCandidateBlockSnappy] = vlogCandidateMetrics{ratio: 1.0, throughput: 1.0, samples: 8}
	s2.metrics[vlogAutoCandidateBlockZSTD] = vlogCandidateMetrics{ratio: 1.0, throughput: 1.0, samples: 8}
	if got := s2.preferredProbeCandidate(false, 4095); got == vlogAutoCandidateBlockZSTDByteSplit4 {
		t.Fatalf("preferredProbeCandidate selected ByteSplit4 for unaligned 4095B payload")
	}
	if got := s2.preferredProbeCandidateForPayload(false, 8191, 4096); got == vlogAutoCandidateBlockZSTDByteSplit4 {
		t.Fatalf("preferredProbeCandidateForPayload selected ByteSplit4 for unaligned rawPayloadBytes=8191")
	}
	if got := s2.preferredProbeCandidate(false, 0); got == vlogAutoCandidateBlockZSTDByteSplit4 {
		t.Fatalf("preferredProbeCandidate selected ByteSplit4 for unknown unitPayloadBytes=0")
	}
	if got := s2.preferredExplorationCandidate(false, 4095); got == vlogAutoCandidateBlockZSTDByteSplit4 {
		t.Fatalf("preferredExplorationCandidate selected ByteSplit4 for unaligned 4095B payload")
	}
	s2.currentCandidate = vlogAutoCandidateBlockMinLZ
	s2.metrics[vlogAutoCandidateBlockMinLZ] = vlogCandidateMetrics{ratio: 0.20, throughput: 1.0, samples: 8}
	if !s2.shouldSkipExploration(false, 4095) {
		t.Fatalf("shouldSkipExploration should not keep exploring solely for unaligned ByteSplit4")
	}

	// Fast-path lane ratio history must also exclude ByteSplit4 when unaligned.
	l := &lane{vlogCompressionSelector: newVlogCompressionSelector(vlogAutoBalanced, 0, 0)}
	for i := 0; i < largePayloadBlockCodecMinSamples; i++ {
		observeLaneVlogBlockRatio(l, valuelog.BlockCodecMinLZ, 4096, 2048)
		observeLaneVlogBlockRatio(l, valuelog.BlockCodecZSTDByteSplit4, 4096, 512)
	}
	if got, ok := chooseLargePayloadNoDictBlockCodecObservedForPolicyPayload(l, valuelog.BlockCodecMinLZ, vlogAutoBalanced, 4095, 4095); ok && got == valuelog.BlockCodecZSTDByteSplit4 {
		t.Fatalf("chooseLargePayloadNoDictBlockCodecObservedForPolicyPayload selected ByteSplit4 for unaligned 4095B")
	}
	if got, ok := chooseLargePayloadNoDictBlockCodecObservedForPolicy(l, valuelog.BlockCodecMinLZ, vlogAutoBalanced); ok && got == valuelog.BlockCodecZSTDByteSplit4 {
		t.Fatalf("chooseLargePayloadNoDictBlockCodecObservedForPolicy selected ByteSplit4 with unknown alignment")
	}
	if got, ok := chooseLargePayloadNoDictBlockCodecObservedForPolicyPayload(l, valuelog.BlockCodecMinLZ, vlogAutoBalanced, 4096, 4096); !ok || got != valuelog.BlockCodecZSTDByteSplit4 {
		t.Fatalf("expected aligned 4096B payload to still allow ByteSplit4, got (%v, %t)", got, ok)
	}
}

// TestCP5_ValueLogAutotuneScoreUsesConsistentWeights verifies P2-4:
// encode, decode, and I/O terms are all scaled by their exact BalanceObjectiveSpec weights.
func TestCP5_ValueLogAutotuneScoreUsesConsistentWeights(t *testing.T) {
	db := &DB{
		valueLogCompressionGoal: compresspolicy.GoalWriteSpeed,
		valueLogAutoPolicy:      uint8(vlogAutoBalanced),
		valueLogBlockCodec:      valuelog.BlockCodecMinLZ,
	}
	intent := db.compressPolicyIntent(compresspolicy.TierGen0HotValue, db.valueLogBlockCodec)
	_, spec := compresspolicy.ResolveBalanceObjective(intent, compresspolicy.SectionRoleDefault)

	prof := &vlogAutotuneProfile{
		TotalRatio:       0.5,
		EncodeNsEstimate: 2000,
		DecodeNsEstimate: 4000,
		AvgSampleBytes:   1000,
		K:                1,
		Codec:            valuelog.BlockCodecMinLZ,
	}
	const ioNsPerStored = 10.0
	decMult := spec.ExpectedDecodeMultiplier
	if decMult <= 0 {
		decMult = 1.0
	}
	wantCost := spec.EncodeTimeWeight*2.0 +
		spec.DecodeTimeWeight*decMult*4.0 +
		spec.SavedBytesWeight*ioNsPerStored*0.5
	wantScore := 1.0 / wantCost
	gotScore := db.valueLogAutotuneScore(prof, ioNsPerStored)
	if math.Abs(gotScore-wantScore) > 1e-12 {
		t.Fatalf("valueLogAutotuneScore = %.12f, want %.12f (spec=%+v)", gotScore, wantScore, spec)
	}
}

// TestCP5_RecoveryProbeTriesUnprobedBeforeFailedCodec verifies P2-5:
// negative unprobedPriorScore must never lose to positive ScoreGen0Candidate
// during recovery probing, so unprobed eligible codecs are actually probed.
func TestCP5_RecoveryProbeTriesUnprobedBeforeFailedCodec(t *testing.T) {
	s := newVlogCompressionSelectorWithSeed(vlogAutoBalanced, 0, 0, valuelog.BlockCodecMinLZ)
	// Mark MinLZ as measured and incompressible (ratio = 1.0, positive ScoreGen0Candidate).
	s.metrics[vlogAutoCandidateOff] = vlogCandidateMetrics{ratio: 1.0, throughput: 1.0, samples: 8}
	s.metrics[vlogAutoCandidateBlockMinLZ] = vlogCandidateMetrics{ratio: 1.0, throughput: 1.0, samples: 8}
	s.incompressibleStreak = compresspolicy.Gen0IncompressibleBypassStreak

	got := s.preferredProbeCandidate(false, 4096)
	if got == vlogAutoCandidateBlockMinLZ || got == vlogAutoCandidateOff {
		t.Fatalf("preferredProbeCandidate = %v, want an unprobed eligible codec instead of retrying failed MinLZ", got)
	}
	if s.metrics[got].samples != 0 {
		t.Fatalf("expected unprobed codec (samples=0), got %v with samples=%d", got, s.metrics[got].samples)
	}

	// Verify maybeSwitchWithPolicy never switches away from a measured incumbent
	// to an unprobed candidate due to incompatible score scales.
	s.currentCandidate = vlogAutoCandidateBlockMinLZ
	s.modeBytes = s.dwellBytes
	s.metrics[vlogAutoCandidateBlockMinLZ] = vlogCandidateMetrics{ratio: 0.5, throughput: 1.0, samples: 8}
	s.incompressibleStreak = 0
	if next := s.maybeSwitchWithPolicy(vlogAutoCandidateBlockLZ4, 1024, false, false); next != vlogAutoCandidateBlockMinLZ {
		t.Fatalf("maybeSwitchWithPolicy switched from measured MinLZ to unprobed LZ4: got %v", next)
	}
}

func TestCP5_ByteSplit4DwellRejectedOnUnaligned(t *testing.T) {
	s := newVlogCompressionSelectorWithSeed(vlogAutoBalanced, 0, 0, valuelog.BlockCodecMinLZ)
	s.currentCandidate = vlogAutoCandidateBlockZSTDByteSplit4
	s.modeBytes = 0
	s.dwellBytes = 1 << 20
	got := s.maybeSwitchWithPolicyForPayload(vlogAutoCandidateBlockMinLZ, 4095, false, true, 4095, 4095)
	if got == vlogAutoCandidateBlockZSTDByteSplit4 {
		t.Fatalf("dwell retained ByteSplit4 on unaligned 4095B payload")
	}
	// Aligned payload within dwell window still keeps ByteSplit4.
	s.currentCandidate = vlogAutoCandidateBlockZSTDByteSplit4
	s.modeBytes = 0
	gotAligned := s.maybeSwitchWithPolicyForPayload(vlogAutoCandidateBlockMinLZ, 4096, false, true, 4096, 4096)
	if gotAligned != vlogAutoCandidateBlockZSTDByteSplit4 {
		t.Fatalf("expected dwell to retain ByteSplit4 on aligned 4096B payload, got %v", gotAligned)
	}
	// ByteSplit4 seedCodec must fall back to Off rather than ByteSplit4 on unaligned payload.
	sBS := newVlogCompressionSelectorWithSeed(vlogAutoBalanced, 0, 0, valuelog.BlockCodecZSTDByteSplit4)
	sBS.currentCandidate = vlogAutoCandidateBlockZSTDByteSplit4
	sBS.modeBytes = 0
	sBS.dwellBytes = 1 << 20
	if gotBS := sBS.maybeSwitchWithPolicyForPayload(vlogAutoCandidateBlockZSTDByteSplit4, 4095, false, true, 4095, 4095); gotBS == vlogAutoCandidateBlockZSTDByteSplit4 {
		t.Fatalf("unaligned payload retained/selected ByteSplit4 when seedCodec=ByteSplit4")
	}
}

func TestCP5_AutotuneCandidatePreservesMeasuredDecodeCost(t *testing.T) {
	db := &DB{}
	const measured = int64(123456)
	got := db.valueLogAutotuneCandidate(&compression.ActiveProfile{
		AvgSampleBytes:   4096,
		DecodeNsEstimate: measured,
		TotalRatio:       0.5,
	}, 4)
	if got.DecodeNsEstimate != measured {
		t.Fatalf("DecodeNsEstimate = %d, want measured %d", got.DecodeNsEstimate, measured)
	}
}

func TestCompressPolicy_BalanceProfilePreservesExplicitBlockAndDictModes(t *testing.T) {
	for _, tc := range []struct {
		name     string
		rawMode  vlogCompressionMode
		wantMode vlogCompressionMode
	}{
		{name: "default_becomes_auto", rawMode: vlogCompressionDefault, wantMode: vlogCompressionAuto},
		{name: "auto_stays_auto", rawMode: vlogCompressionAuto, wantMode: vlogCompressionAuto},
		{name: "block_preserved", rawMode: vlogCompressionBlock, wantMode: vlogCompressionBlock},
		{name: "dict_preserved", rawMode: vlogCompressionDict, wantMode: vlogCompressionDict},
		{name: "off_preserved", rawMode: vlogCompressionOff, wantMode: vlogCompressionOff},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			backend, err := backenddb.Open(backenddb.Options{Dir: dir})
			if err != nil {
				t.Fatalf("open backend: %v", err)
			}
			cached, err := Open(dir, backend, Options{
				MemtableMode:           "cow_btree",
				DisableWAL:             true,
				AllowUnsafe:            true,
				ValueLogCompression:    uint8(tc.rawMode),
				ValueLogBalanceProfile: uint8(compresspolicy.BalanceReadHeavyFullSection),
				ValueLogPolicyConfig: &backenddb.CompressionPolicyConfig{
					SavedBytesWeight:   1.5,
					EncodeTimeWeight:   2.5,
					DecodeTimeWeight:   3.5,
					MinEncodeMBps:      120,
					MaxDecodeNsPerByte: 4.0,
					MaxReadAmpFactor:   3.0,
					CalibrationMode:    backenddb.CompressionCalibrationDeterministicPriors,
				},
			})
			if err != nil {
				_ = backend.Close()
				t.Fatalf("open cached: %v", err)
			}
			defer func() { _ = cached.Close() }()

			if cached.valueLogCompressionMode != uint8(tc.wantMode) {
				t.Fatalf("valueLogCompressionMode=%d, want %d", cached.valueLogCompressionMode, tc.wantMode)
			}
			intent := cached.compressPolicyIntent(compresspolicy.TierGen0HotValue, cached.valueLogBlockCodec)
			wantOv := compresspolicy.BalanceObjectiveOverrides{
				SavedBytesWeight:   1.5,
				EncodeTimeWeight:   2.5,
				DecodeTimeWeight:   3.5,
				MinEncodeMBps:      120,
				MaxDecodeNsPerByte: 4.0,
				MaxReadAmpFactor:   3.0,
			}
			if intent.ObjectiveOverrides != wantOv {
				t.Fatalf("ObjectiveOverrides=%+v, want %+v", intent.ObjectiveOverrides, wantOv)
			}
			if intent.CalibrationMode != compresspolicy.CalibrationDeterministicPriors {
				t.Fatalf("CalibrationMode=%v, want deterministic_priors", intent.CalibrationMode)
			}
		})
	}
}

func TestCompressPolicy_BalanceOffTemplateAndReadLatencyFrameLimits(t *testing.T) {
	dbOff := &DB{
		valueLogCompressionGoal: compresspolicy.GoalAuto,
		valueLogBalanceProfile:  compresspolicy.BalanceOff,
		valueLogTemplateEnabled: true,
	}
	if dbOff.templateCompressionEnabled() {
		t.Fatalf("expected BalanceOff to suppress templateCompressionEnabled()")
	}

	dbRL := &DB{
		valueLogCompressionGoal: compresspolicy.GoalAuto,
		valueLogBalanceProfile:  compresspolicy.BalanceReadLatency,
		valueLogBlockCodec:      valuelog.BlockCodecMinLZ,
	}
	targetBytes, maxK := dbRL.compressionGoalFrameLimits(nil)
	if targetBytes != 16<<10 || maxK != 8 {
		t.Fatalf("compressionGoalFrameLimits(BalanceReadLatency) = (%d, %d), want (16384, 8)", targetBytes, maxK)
	}
	if got := dbRL.valueLogBlockRawLimit(nil, vlogWriteBlock, valuelog.BlockCodecMinLZ, false); got != 16<<10 {
		t.Fatalf("valueLogBlockRawLimit(BalanceReadLatency) = %d, want 16384", got)
	}
	// BalanceReadLatency overrides legacy GoalStorageDense.
	dbOverrideRL := &DB{
		valueLogCompressionGoal: compresspolicy.GoalStorageDense,
		valueLogBalanceProfile:  compresspolicy.BalanceReadLatency,
		valueLogBlockCodec:      valuelog.BlockCodecMinLZ,
	}
	if tb, mk := dbOverrideRL.compressionGoalFrameLimits(nil); tb != 16<<10 || mk != 8 {
		t.Fatalf("compressionGoalFrameLimits(GoalStorageDense+BalanceReadLatency) = (%d, %d), want (16384, 8)", tb, mk)
	}
	// Dense BalanceProfile overrides legacy GoalReadLatency (no read-latency clamp).
	dbOverrideDense := &DB{
		valueLogCompressionGoal: compresspolicy.GoalReadLatency,
		valueLogBalanceProfile:  compresspolicy.BalanceBestCompressionBoundedSlow,
		valueLogBlockCodec:      valuelog.BlockCodecZSTD,
	}
	if tb, mk := dbOverrideDense.compressionGoalFrameLimits(nil); tb != 0 || mk != 0 {
		t.Fatalf("compressionGoalFrameLimits(GoalReadLatency+BalanceBestCompression) = (%d, %d), want (0, 0)", tb, mk)
	}
	// Explicit ModeBlock + BlockCodec still preserves BalanceReadLatency frame limits.
	dbRLBlock := &DB{
		valueLogCompressionGoal: compresspolicy.GoalAuto,
		valueLogBalanceProfile:  compresspolicy.BalanceReadLatency,
		valueLogCompressionMode: uint8(vlogCompressionBlock),
		valueLogBlockCodec:      valuelog.BlockCodecMinLZ,
	}
	if tb, mk := dbRLBlock.compressionGoalFrameLimits(nil); tb != 16<<10 || mk != 8 {
		t.Fatalf("compressionGoalFrameLimits(BalanceReadLatency+ModeBlock) = (%d, %d), want (16384, 8)", tb, mk)
	}
	if got := dbRLBlock.valueLogBlockRawLimit(nil, vlogWriteBlock, valuelog.BlockCodecMinLZ, false); got != 16<<10 {
		t.Fatalf("valueLogBlockRawLimit(BalanceReadLatency+ModeBlock) = %d, want 16384", got)
	}
}
