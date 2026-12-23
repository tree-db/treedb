package caching

import (
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"path/filepath"
	"testing"

	backenddb "treedb.dev/engine/db"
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
