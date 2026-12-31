package caching

import (
	"bytes"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/engine/page"
	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/valuelog"
)

func TestVlogCompressionSelector_EntersHoldAndProbes(t *testing.T) {
	s := newVlogCompressionSelector(vlogAutoBalanced, 1024, 256)

	mode, _, probe := s.choose(false, 128, 128)
	if mode != vlogWriteBlock || probe {
		t.Fatalf("initial choose: mode=%v probe=%t", mode, probe)
	}
	s.observe(vlogWriteBlock, valuelog.BlockCodecSnappy, 128, 128, 200, true)
	s.observe(vlogWriteBlock, valuelog.BlockCodecSnappy, 128, 128, 200, true)

	mode, _, probe = s.choose(false, 64, 64)
	if mode != vlogWriteOff || probe {
		t.Fatalf("expected hold bypass (off, no-probe), got mode=%v probe=%t", mode, probe)
	}

	// Consume hold bytes until probe boundary is reached.
	for i := 0; i < 8; i++ {
		mode, _, probe = s.choose(false, 64, 64)
		if probe {
			break
		}
	}
	if !probe {
		t.Fatalf("expected periodic probe during hold")
	}
	if mode != vlogWriteBlock {
		t.Fatalf("expected block probe mode, got %v", mode)
	}
}

func TestVlogCompressionSelector_ExplorationProbeOutsideHold(t *testing.T) {
	s := newVlogCompressionSelector(vlogAutoBalanced, 1024, 256)
	s.exploreBytes = 64
	s.exploreRemaining = 64
	initialCand := s.currentCandidate

	const payloadBytes = 64
	mode, codec, probe := s.choose(false, payloadBytes, payloadBytes)
	if !probe {
		t.Fatalf("expected exploration probe outside hold")
	}
	if mode != vlogWriteBlock {
		t.Fatalf("expected block exploration probe, got mode=%v", mode)
	}
	gotCand := blockCandidateFromCodec(codec)
	gotMode, gotCodec := candidateWriteMode(gotCand, s.seedCodec)
	if gotMode != vlogWriteBlock || gotCodec != codec {
		t.Fatalf("expected valid block codec exploration probe, got codec=%v (mapped candidate=%v -> mode=%v codec=%v)", codec, gotCand, gotMode, gotCodec)
	}
	aligned4 := isAligned4(payloadBytes)
	if !isBlockCandidate(gotCand) || gotCand == initialCand || !s.candidateAllowedLocked(gotCand) || (gotCand == vlogAutoCandidateBlockZSTDByteSplit4 && !aligned4) {
		t.Fatalf("expected allowed unsampled block candidate distinct from initial %v, got %v (codec=%v)", initialCand, gotCand, codec)
	}
	refRaw := int64(max(payloadBytes, 16<<10))
	gotScore := s.unprobedPriorScore(gotCand, refRaw)
	compared := 0
	for _, c := range s.availableCandidates(false) {
		if c == initialCand || c == vlogAutoCandidateOff || !isBlockCandidate(c) || !s.candidateAllowedLocked(c) {
			continue
		}
		if c == vlogAutoCandidateBlockZSTDByteSplit4 && !aligned4 {
			continue
		}
		compared++
		otherScore := s.unprobedPriorScore(c, refRaw)
		if !(gotScore >= otherScore) {
			t.Fatalf("expected highest-prior unsampled block candidate, got %v (codec=%v score=%g) < %v (score=%g)", gotCand, codec, gotScore, c, otherScore)
		}
	}
	if compared < 2 {
		t.Fatalf("expected multiple allowed unsampled block candidates to compare, got %d", compared)
	}
}

func TestVlogCompressionSelector_ExplorationProbesDictWhenAvailable(t *testing.T) {
	s := newVlogCompressionSelector(vlogAutoBalanced, 0, 0)
	s.exploreBytes = 64
	s.exploreRemaining = 64
	s.dwellBytes = 0

	// Warm block candidates so dict remains the least-sampled candidate.
	s.observe(vlogWriteBlock, valuelog.BlockCodecSnappy, 1024, 760, 900, false)
	s.observe(vlogWriteBlock, valuelog.BlockCodecLZ4, 1024, 780, 920, false)
	s.observe(vlogWriteBlock, valuelog.BlockCodecZSTD, 1024, 700, 880, false)
	s.observe(vlogWriteBlock, valuelog.BlockCodecZSTDByteSplit4, 1024, 705, 890, false)
	s.observe(vlogWriteBlock, valuelog.BlockCodecMinLZ, 1024, 710, 910, false)

	mode, _, probe := s.choose(true, 512, 512)
	if !probe {
		t.Fatalf("expected exploration probe with dict available")
	}
	if !isVlogWriteDictMode(mode) {
		t.Fatalf("expected dict exploration probe, got %v", mode)
	}
	// After observing the first dict candidate, the next exploration probe should
	// explore the other dict candidate (ZSTD-dict vs LZ4-dict).
	s.observe(mode, valuelog.BlockCodecLZ4, 1024, 420, 800, true)
	s.exploreRemaining = 64
	mode2, _, probe2 := s.choose(true, 512, 512)
	if !probe2 || !isVlogWriteDictMode(mode2) || mode2 == mode {
		t.Fatalf("expected second dict exploration probe for alternate dict codec, got mode=%v probe=%v (first=%v)", mode2, probe2, mode)
	}
}

func TestVlogCompressionSelector_DictSelectionByPolicy(t *testing.T) {
	s := newVlogCompressionSelector(vlogAutoBalanced, 0, 0)
	s.dwellBytes = 0

	// Establish an off baseline first.
	s.observe(vlogWriteOff, valuelog.BlockCodecSnappy, 1024, 1024, 1024, false)
	// Dict clearly beats block on ratio (even after real calibrated ZSTD decode cost).
	s.observe(vlogWriteBlock, valuelog.BlockCodecSnappy, 1024, 900, 1400, false)
	s.observe(vlogWriteDict, valuelog.BlockCodecSnappy, 1024, 256, 900, false)

	mode, _, _ := s.choose(true, 1024, 1024)
	if mode != vlogWriteDict {
		t.Fatalf("expected dict mode when dict beats block materially, got %v", mode)
	}
}

func TestVlogCompressionSelector_SeedDictCandidate_DoesNotBypassThroughputGate(t *testing.T) {
	s := newVlogCompressionSelector(vlogAutoThroughput, 0, 0)
	s.dwellBytes = 0
	s.metrics[vlogAutoCandidateOff] = vlogCandidateMetrics{ratio: 1.0, throughput: 0.70, samples: 16}
	s.metrics[vlogAutoCandidateBlockSnappy] = vlogCandidateMetrics{ratio: 0.58, throughput: 1.25, samples: 16}
	s.metrics[vlogAutoCandidateBlockLZ4] = vlogCandidateMetrics{ratio: 0.60, throughput: 1.30, samples: 16}

	s.seedDictCandidate(0.10)

	mode, _, _ := s.choose(true, 4096, 4096)
	if mode != vlogWriteBlock {
		t.Fatalf("expected unprobed seeded dict not to bypass block mode, got %v", mode)
	}
}

func TestDBSeedVlogCompressionSelectorsDictRatio(t *testing.T) {
	db := &DB{
		lanes: []lane{
			{vlogCompressionSelector: newVlogCompressionSelector(vlogAutoThroughput, 0, 0)},
			{vlogCompressionSelector: newVlogCompressionSelector(vlogAutoBalanced, 0, 0)},
		},
	}

	db.seedVlogCompressionSelectorsDictRatio(0.08, 0.12)

	for i := range db.lanes {
		s := db.lanes[i].vlogCompressionSelector
		if !s.seededCandidates[vlogAutoCandidateDict] {
			t.Fatalf("lane %d: expected dict candidate to be marked seeded/unprobed", i)
		}
		if s.metrics[vlogAutoCandidateDict].samples != 0 {
			t.Fatalf("lane %d: expected seeded dict to remain unprobed (samples=0), got %d", i, s.metrics[vlogAutoCandidateDict].samples)
		}
		if s.seededRatios[vlogAutoCandidateDict] > 0.12 || s.seededRatios[vlogAutoCandidateDict] <= 0 {
			t.Fatalf("lane %d: expected conservative seeded ratio in (0, 0.12], got %.3f", i, s.seededRatios[vlogAutoCandidateDict])
		}
	}
}

func TestVlogCompressionSelector_SeededDictGetsRealExplorationBeforeUnsampledBlockCodecs(t *testing.T) {
	s := newVlogCompressionSelector(vlogAutoSize, 0, 0)
	s.currentCandidate = vlogAutoCandidateBlockSnappy
	s.exploreBytes = 64
	s.exploreRemaining = 64
	s.dwellBytes = 0
	s.metrics[vlogAutoCandidateBlockSnappy] = vlogCandidateMetrics{ratio: 0.05, throughput: 0.90, samples: 8}
	s.seedDictCandidate(0.01)

	mode, _, probe := s.choose(true, 64, 4096)
	if !probe {
		t.Fatalf("expected seeded dict to force a real exploration probe")
	}
	if !isVlogWriteDictMode(mode) {
		t.Fatalf("expected dict exploration before unsampled block codecs, got %v", mode)
	}
}

func TestVlogCompressionSelector_SeededDictExplorationIndependentOfBlockSpeed(t *testing.T) {
	// Model the first exploration interval after publishing a dictionary.
	// The current block codec has measurements, the alternatives only priors.
	for _, speed := range []float64{0.0005, 0.90} {
		s := newVlogCompressionSelector(vlogAutoSize, 0, 0)
		s.metrics[vlogAutoCandidateBlockSnappy] = vlogCandidateMetrics{ratio: 0.65, throughput: speed, samples: 512}
		s.seedDictCandidate(0.254)

		mode, _, probe := s.choose(true, int(s.exploreRemaining), 245)
		if !probe || !isVlogWriteDictMode(mode) {
			t.Fatalf("block speed %g: wanted a dictionary probe, got mode=%v probe=%v", speed, mode, probe)
		}
	}
}

func TestVlogCompressionSelector_DwellPreventsFlap(t *testing.T) {
	s := newVlogCompressionSelectorWithSeed(vlogAutoBalanced, 0, 0, valuelog.BlockCodecSnappy)
	s.dwellBytes = 4096

	// Establish an off baseline first.
	s.observe(vlogWriteOff, valuelog.BlockCodecSnappy, 1024, 1024, 1024, false)
	// Dict looks materially better (even after real calibrated ZSTD decode cost),
	// but current mode should hold until dwell budget is spent.
	s.observe(vlogWriteBlock, valuelog.BlockCodecSnappy, 1024, 900, 1400, false)
	s.observe(vlogWriteDict, valuelog.BlockCodecSnappy, 1024, 256, 900, false)

	mode, _, _ := s.choose(true, 512, 512)
	if mode != vlogWriteBlock {
		t.Fatalf("expected dwell to keep block mode, got %v", mode)
	}
	mode, _, _ = s.choose(true, 4096, 4096)
	if mode != vlogWriteDict {
		t.Fatalf("expected mode switch after dwell, got %v", mode)
	}
}

func TestVlogCompressionSelector_BlockCodecSelection(t *testing.T) {
	s := newVlogCompressionSelector(vlogAutoThroughput, 0, 0)
	s.dwellBytes = 0
	s.observe(vlogWriteOff, valuelog.BlockCodecSnappy, 1024, 1024, 1500, false)
	// Snappy compresses slightly better but is slower.
	s.observe(vlogWriteBlock, valuelog.BlockCodecSnappy, 1024, 700, 1700, false)
	// LZ4 is much faster with close-enough ratio (beating raw even with real decode cost).
	s.observe(vlogWriteBlock, valuelog.BlockCodecLZ4, 1024, 740, 700, false)

	mode, codec, _ := s.choose(false, 1024, 1024)
	if mode != vlogWriteBlock {
		t.Fatalf("expected block mode, got %v", mode)
	}
	if codec != valuelog.BlockCodecLZ4 {
		t.Fatalf("expected lz4 selection, got %v", codec)
	}
}

func TestVlogCompressionSelector_SnapshotCounters(t *testing.T) {
	s := newVlogCompressionSelector(vlogAutoBalanced, 1024, 256)
	s.observe(vlogWriteOff, valuelog.BlockCodecSnappy, 256, 256, 256, false)
	s.observe(vlogWriteBlock, valuelog.BlockCodecLZ4, 512, 400, 600, true)
	s.observe(vlogWriteDict, valuelog.BlockCodecSnappy, 512, 280, 512, false)
	snap := s.snapshot()
	if snap.bytesByCandidate[vlogAutoCandidateOff] == 0 {
		t.Fatalf("expected off bytes > 0")
	}
	if snap.framesByCandidate[vlogAutoCandidateBlockLZ4] == 0 {
		t.Fatalf("expected lz4 frame count > 0")
	}
}

func TestVlogCompressionSelector_ConcurrentSmoke(t *testing.T) {
	s := newVlogCompressionSelector(vlogAutoBalanced, 4<<20, 512<<10)
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 2000; i++ {
				mode, codec, probe := s.choose(i%2 == 0, 512+(i%256), 512+(i%256))
				raw := 2048
				stored := 2048
				switch mode {
				case vlogWriteBlock:
					stored = 1500
				case vlogWriteDict:
					stored = 1200
				}
				s.observe(mode, codec, raw, stored, 1800, probe)
			}
		}(g)
	}
	wg.Wait()
}

func TestObserveVlogWriteMode_NonAutoUpdatesBlockRatioForK(t *testing.T) {
	db := &DB{
		valueLogCompressionMode:  uint8(vlogCompressionBlock),
		valueLogBlockTargetBytes: 4096,
	}
	l := &lane{}

	// Without observed block ratio we should be conservative (k=1).
	k0 := db.chooseValueLogBlockWriteK(l, 128, 128*256, valuelog.BlockCodecLZ4)
	if k0 != 1 {
		t.Fatalf("expected initial k=1 without signal, got %d", k0)
	}

	// Feed compressible observations in non-auto mode.
	for i := 0; i < 8; i++ {
		db.observeVlogWriteMode(l, vlogWriteBlock, valuelog.BlockCodecLZ4, 4096, 4096, 512, false, 1000)
	}

	k1 := db.chooseValueLogBlockWriteK(l, 128, 128*256, valuelog.BlockCodecLZ4)
	if k1 <= 1 {
		t.Fatalf("expected k>1 after non-auto block observations, got %d", k1)
	}
}

func TestChooseValueLogBlockWriteK_RecordsBlockKStats(t *testing.T) {
	db := &DB{
		valueLogCompressionMode:  uint8(vlogCompressionBlock),
		valueLogAutoPolicy:       uint8(vlogAutoSize),
		valueLogBlockTargetBytes: 4096,
	}
	l := &lane{}

	db.observeVlogWriteMode(l, vlogWriteBlock, valuelog.BlockCodecSnappy, 4096, 4096, 1024, false, 1000)
	k := db.chooseValueLogBlockWriteK(l, 64, 64*512, valuelog.BlockCodecSnappy)
	if k < 1 {
		t.Fatalf("invalid k=%d", k)
	}

	snap := snapshotLaneVlogBlockK(l)
	if snap.Count[0] == 0 {
		t.Fatalf("expected snappy k count > 0")
	}
	if snap.Sum[0] == 0 {
		t.Fatalf("expected snappy k sum > 0")
	}
	if snap.Max[0] == 0 {
		t.Fatalf("expected snappy k max > 0")
	}
}

func TestChooseValueLogBlockWriteK_ForcePointerLargePayloadUsesLargerTarget(t *testing.T) {
	l := &lane{}
	base := &DB{
		valueLogCompressionMode:  uint8(vlogCompressionBlock),
		valueLogBlockTargetBytes: 4096,
	}
	force := &DB{
		valueLogCompressionMode:  uint8(vlogCompressionBlock),
		valueLogBlockTargetBytes: 4096,
		forceValueLogPointers:    true,
	}

	// Seed a compressible observed ratio so K can grow above 1.
	base.observeVlogWriteMode(l, vlogWriteBlock, valuelog.BlockCodecSnappy, 4096, 4096, 1024, false, 1000)

	records := 64
	rawPayloadBytes := records * forcePointerAutoBlockMinPayloadBytes
	kBase := base.chooseValueLogBlockWriteK(l, records, rawPayloadBytes, valuelog.BlockCodecSnappy)
	kForce := force.chooseValueLogBlockWriteK(l, records, rawPayloadBytes, valuelog.BlockCodecSnappy)
	if kForce <= kBase {
		t.Fatalf("expected forced-pointer K to increase for large payloads, base=%d force=%d", kBase, kForce)
	}
}

func TestChooseValueLogBlockWriteK_ForcePointerAutoWithSelectorUsesLaneRatio(t *testing.T) {
	db := &DB{
		valueLogCompressionMode:  uint8(vlogCompressionAuto),
		valueLogAutoPolicy:       uint8(vlogAutoBalanced),
		valueLogBlockTargetBytes: 4096,
		forceValueLogPointers:    true,
	}
	selector := newVlogCompressionSelector(vlogAutoBalanced, 0, 0)
	selector.dwellBytes = 0
	l := &lane{vlogCompressionSelector: selector}

	// Large force-pointer payloads skip selector.observe() by design, but lane
	// block-ratio stats are still updated and should drive K selection.
	for i := 0; i < 8; i++ {
		db.observeVlogWriteMode(
			l,
			vlogWriteBlock,
			valuelog.BlockCodecSnappy,
			forcePointerAutoBlockMinPayloadBytes,
			forcePointerAutoBlockMinPayloadBytes,
			forcePointerAutoBlockMinPayloadBytes/4,
			false,
			1000,
		)
	}
	if samples := selector.metrics[vlogAutoCandidateBlockSnappy].samples; samples != 8 {
		t.Fatalf("expected selector samples to be recorded on forced-pointer path (no frozen learning), got %d", samples)
	}

	records := 128
	rawPayloadBytes := records * forcePointerAutoBlockMinPayloadBytes
	k := db.chooseValueLogBlockWriteK(l, records, rawPayloadBytes, valuelog.BlockCodecSnappy)
	if k <= 1 {
		t.Fatalf("expected k>1 using lane ratio for forced-pointer auto path, got %d", k)
	}
}

func TestChooseValueLogBlockWriteK_DictAggressiveUsesLaneRatio(t *testing.T) {
	db := &DB{
		valueLogCompressionMode:  uint8(vlogCompressionDict),
		valueLogAutoPolicy:       uint8(vlogAutoBalanced),
		valueLogBlockTargetBytes: 4096,
		valueLogAutotuneOptions:  valuelog.AutotuneOptions{Mode: valuelog.AutotuneAggressive},
	}
	selector := newVlogCompressionSelector(vlogAutoBalanced, 0, 0)
	l := &lane{vlogCompressionSelector: selector}

	// Seed lane block-ratio stats with a compressible signal.
	for i := 0; i < 8; i++ {
		db.observeVlogWriteMode(
			l,
			vlogWriteBlock,
			valuelog.BlockCodecSnappy,
			4096,
			4096,
			1024,
			false,
			1000,
		)
	}
	laneRatio := laneVlogBlockObservedRatio(l, valuelog.BlockCodecSnappy)
	if laneRatio >= 0.98 {
		t.Fatalf("expected compressible lane ratio signal, got %.6f", laneRatio)
	}

	// Poison selector block ratio to mimic noisy selector state in dict mode.
	selector.metrics[vlogAutoCandidateBlockSnappy] = vlogCandidateMetrics{ratio: 1.10, throughput: 1.0, samples: 16}

	const (
		records         = 128
		rawPayloadBytes = records * 256
	)
	got := db.chooseValueLogBlockWriteK(l, records, rawPayloadBytes, valuelog.BlockCodecSnappy)
	want := valuelog.ChooseBlockGroupK(records, rawPayloadBytes, db.valueLogBlockTargetBytes, laneRatio)
	if got != want {
		t.Fatalf("expected dict/aggressive K to follow lane ratio, got=%d want=%d lane_ratio=%.6f", got, want, laneRatio)
	}

	selectorRatio := selector.blockObservedRatio(valuelog.BlockCodecSnappy)
	selectorWant := valuelog.ChooseBlockGroupK(records, rawPayloadBytes, db.valueLogBlockTargetBytes, selectorRatio)
	if got == selectorWant {
		t.Fatalf("expected dict/aggressive K to ignore selector ratio=%.6f, got=%d selector_want=%d", selectorRatio, got, selectorWant)
	}
}

func TestChooseValueLogBlockWriteK_DictAggressiveWALOffForcePointersUsesMaxFrameK(t *testing.T) {
	db := &DB{
		valueLogCompressionMode:  uint8(vlogCompressionDict),
		valueLogAutoPolicy:       uint8(vlogAutoBalanced),
		valueLogBlockTargetBytes: 4096,
		valueLogAutotuneOptions:  valuelog.AutotuneOptions{Mode: valuelog.AutotuneAggressive},
		forceValueLogPointers:    true,
		disableJournal:           true,
	}
	selector := newVlogCompressionSelector(vlogAutoBalanced, 0, 0)
	l := &lane{vlogCompressionSelector: selector}

	const (
		records         = 256
		rawPayloadBytes = records * 128
	)
	got := db.chooseValueLogBlockWriteK(l, records, rawPayloadBytes, valuelog.BlockCodecLZ4)
	if got != valuelog.MaxFrameK {
		t.Fatalf("expected dict/aggressive WAL-off force-pointer K=%d, got=%d", valuelog.MaxFrameK, got)
	}
}

func TestChooseValueLogBlockWriteK_ForcePointerSmallPayloadKeepsBaseTarget(t *testing.T) {
	l := &lane{}
	base := &DB{
		valueLogCompressionMode:  uint8(vlogCompressionBlock),
		valueLogBlockTargetBytes: 4096,
	}
	force := &DB{
		valueLogCompressionMode:  uint8(vlogCompressionBlock),
		valueLogBlockTargetBytes: 4096,
		forceValueLogPointers:    true,
	}

	base.observeVlogWriteMode(l, vlogWriteBlock, valuelog.BlockCodecSnappy, 4096, 4096, 1024, false, 1000)

	records := 64
	rawPayloadBytes := records * (forcePointerAutoBlockMinPayloadBytes - 1)
	kBase := base.chooseValueLogBlockWriteK(l, records, rawPayloadBytes, valuelog.BlockCodecSnappy)
	kForce := force.chooseValueLogBlockWriteK(l, records, rawPayloadBytes, valuelog.BlockCodecSnappy)
	if kForce != kBase {
		t.Fatalf("expected forced-pointer small payload K to match base, base=%d force=%d", kBase, kForce)
	}
}

func TestChooseValueLogBlockWriteK_ForcePointerLargePayloadRespectsConfiguredLargeTarget(t *testing.T) {
	l := &lane{}
	configuredTargetBytes := forcePointerBlockTargetCompressedBytes + (16 << 10)
	base := &DB{
		valueLogCompressionMode:  uint8(vlogCompressionBlock),
		valueLogBlockTargetBytes: configuredTargetBytes,
	}
	force := &DB{
		valueLogCompressionMode:  uint8(vlogCompressionBlock),
		valueLogBlockTargetBytes: configuredTargetBytes,
		forceValueLogPointers:    true,
	}

	// Seed an observed ratio that keeps K below MaxFrameK so target differences
	// remain visible.
	base.observeVlogWriteMode(l, vlogWriteBlock, valuelog.BlockCodecSnappy, 4096, 4096, 2048, false, 1000)

	records := 256
	rawPayloadBytes := records * forcePointerAutoBlockMinPayloadBytes
	kBase := base.chooseValueLogBlockWriteK(l, records, rawPayloadBytes, valuelog.BlockCodecSnappy)
	kForce := force.chooseValueLogBlockWriteK(l, records, rawPayloadBytes, valuelog.BlockCodecSnappy)
	if kForce != kBase {
		t.Fatalf("expected forced-pointer K to preserve configured target>=32KiB, base=%d force=%d", kBase, kForce)
	}

	ratio := laneVlogBlockObservedRatio(l, valuelog.BlockCodecSnappy)
	want := valuelog.ChooseBlockGroupK(records, rawPayloadBytes, configuredTargetBytes, ratio)
	if kForce != want {
		t.Fatalf("expected forced-pointer K to use configured target=%d, got=%d want=%d", configuredTargetBytes, kForce, want)
	}
}

func TestChooseValueLogBlockWriteK_LiveLeafLogCapsGroupedFramesForColdReads(t *testing.T) {
	for _, tc := range []struct {
		name      string
		configure func(*DB)
	}{
		{name: "auto block"},
		{
			name: "dict aggressive fallback",
			configure: func(db *DB) {
				db.valueLogCompressionMode = uint8(vlogCompressionDict)
				db.valueLogAutotuneOptions.Mode = valuelog.AutotuneAggressive
				db.forceValueLogPointers = true
				db.disableJournal = true
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := &DB{
				valueLogCompressionMode:    uint8(vlogCompressionAuto),
				valueLogBlockTargetBytes:   forcePointerBlockTargetCompressedBytes,
				indexOuterLeavesInValueLog: true,
			}
			db.leafLog = lane{id: leafLogLaneID}
			if tc.configure != nil {
				tc.configure(db)
			}

			got := db.chooseValueLogBlockWriteK(&db.leafLog, 128, 128*page.PageSize, valuelog.BlockCodecSnappy)
			if got != 4 {
				t.Fatalf("live leaf-log GoalAuto K=%d, want CP1 StreamLeafVLog cap K=4", got)
			}
		})
	}
}

func TestChooseValueLogBlockWriteK_LiveLeafLogKeepsLeafTargetAfterObservedRatio(t *testing.T) {
	db := &DB{
		valueLogCompressionMode:    uint8(vlogCompressionAuto),
		valueLogAutoPolicy:         uint8(vlogAutoBalanced),
		valueLogBlockTargetBytes:   4096,
		indexOuterLeavesInValueLog: true,
	}
	db.leafLog = lane{id: leafLogLaneID}
	db.observeVlogWriteMode(&db.leafLog, vlogWriteBlock, valuelog.BlockCodecLZ4, 4*page.PageSize, page.PageSize, 2*page.PageSize, false, 1000)

	records := 64
	rawPayloadBytes := records * page.PageSize
	got := db.chooseValueLogBlockWriteK(&db.leafLog, records, rawPayloadBytes, valuelog.BlockCodecLZ4)
	want := valuelog.ChooseBlockGroupK(records, rawPayloadBytes, 16<<10, 0.5)
	if want > 4 {
		want = 4
	}
	if got != want {
		t.Fatalf("live leaf-log GoalAuto observed-ratio K=%d, want CP1 leaf target K=%d", got, want)
	}
	generic := valuelog.ChooseBlockGroupK(records, rawPayloadBytes, db.valueLogBlockTargetBytes, 0.5)
	if got <= generic {
		t.Fatalf("live leaf-log K=%d did not exceed generic target K=%d", got, generic)
	}
}

func TestPreferLeafPageBlockCodec_CompactedLeafPayloadsPreferZSTD(t *testing.T) {
	db := &DB{
		valueLogCompressionMode:    uint8(vlogCompressionAuto),
		valueLogAutoPolicy:         uint8(vlogAutoBalanced),
		indexOuterLeavesInValueLog: true,
	}
	db.leafLog = lane{id: leafLogLaneID}

	// CP5 (#1177, 81ec877e) + CP9a (#1187): StreamLeafVLog hot GoalAuto resolves
	// to LZ4 (fastest calibrated 4-16 KiB decode prior at 250 ns/KiB in
	// internal/compresspolicy/registry.go) rather than ZSTD.
	got, ok := db.preferLeafPageBlockCodec(&db.leafLog, 1024, valuelog.BlockCodecSnappy)
	if !ok || got != valuelog.BlockCodecLZ4 {
		t.Fatalf("compacted leaf payload codec=%v ok=%t, want lz4 override", got, ok)
	}

	got, ok = db.preferLeafPageBlockCodec(&db.leafLog, 1024, valuelog.BlockCodecLZ4)
	if ok || got != valuelog.BlockCodecLZ4 {
		t.Fatalf("explicit lz4 compacted leaf codec=%v ok=%t, want configured lz4 without override", got, ok)
	}

	db.valueLogAutoPolicy = uint8(vlogAutoThroughput)
	got, ok = db.preferLeafPageBlockCodec(&db.leafLog, 1024, valuelog.BlockCodecSnappy)
	if ok || got != valuelog.BlockCodecSnappy {
		t.Fatalf("throughput compacted leaf codec=%v ok=%t, want configured snappy without override", got, ok)
	}
}

func TestChooseValueLogRawWriteK_LiveLeafLogCapsGroupedFramesForColdReads(t *testing.T) {
	for _, tc := range []struct {
		name          string
		configure     func(*DB)
		autoRawBypass bool
		paused        bool
	}{
		{
			name: "external command-WAL raw",
			configure: func(db *DB) {
				db.disableJournal = true
				db.externalCommandWAL = true
				db.forceValueLogPointers = true
			},
		},
		{
			name: "paused wal-off raw",
			configure: func(db *DB) {
				db.disableJournal = true
			},
			paused: true,
		},
		{
			name: "off current raw K",
			configure: func(db *DB) {
				db.valueLogDictCurrentK.Store(uint32(leafLogBlockMaxK * 4))
			},
		},
		{
			name: "off force-pointer wal-off default",
			configure: func(db *DB) {
				db.forceValueLogPointers = true
				db.disableJournal = true
			},
		},
		{
			name: "auto raw bypass",
			configure: func(db *DB) {
				db.forceValueLogPointers = true
			},
			autoRawBypass: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := &DB{indexOuterLeavesInValueLog: true}
			db.leafLog = lane{id: leafLogLaneID}
			if tc.configure != nil {
				tc.configure(db)
			}

			got := db.chooseValueLogRawWriteK(&db.leafLog, leafLogBlockMaxK*4, 4096, tc.autoRawBypass, tc.paused)
			if got != leafLogBlockMaxK {
				t.Fatalf("live leaf-log raw K=%d, want capped K=%d", got, leafLogBlockMaxK)
			}
		})
	}
}

func TestChooseValueLogRawWriteK_WALOffRawPolicyUnchanged(t *testing.T) {
	for _, tc := range []struct {
		name          string
		configure     func(*DB)
		autoRawBypass bool
		paused        bool
		want          int
	}{
		{
			name: "paused wal-off raw",
			configure: func(db *DB) {
				db.disableJournal = true
			},
			paused: true,
			want:   valuelog.MaxFrameK,
		},
		{
			name: "off current raw K",
			configure: func(db *DB) {
				db.disableJournal = true
				db.valueLogDictCurrentK.Store(uint32(leafLogBlockMaxK * 4))
			},
			want: leafLogBlockMaxK * 4,
		},
		{
			name: "off force-pointer wal-off default",
			configure: func(db *DB) {
				db.forceValueLogPointers = true
				db.disableJournal = true
			},
			want: 16,
		},
		{
			name:          "wal-off auto raw bypass",
			configure:     func(db *DB) { db.disableJournal = true },
			autoRawBypass: true,
			want:          valuelog.MaxFrameK,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := &DB{indexOuterLeavesInValueLog: true}
			db.leafLog = lane{id: leafLogLaneID}
			if tc.configure != nil {
				tc.configure(db)
			}

			got := db.chooseValueLogRawWriteK(&lane{}, leafLogBlockMaxK*4, 4096, tc.autoRawBypass, tc.paused)
			if got != tc.want {
				t.Fatalf("non-leaf raw K=%d, want %d", got, tc.want)
			}
		})
	}
}

func TestChooseValueLogBlockWriteK_ThroughputFastPathUsesAveragePayload(t *testing.T) {
	db := &DB{
		valueLogCompressionMode:  uint8(vlogCompressionAuto),
		valueLogAutoPolicy:       uint8(vlogAutoThroughput),
		valueLogBlockTargetBytes: 4096,
	}
	selector := newVlogCompressionSelector(vlogAutoThroughput, 0, 0)
	l := &lane{vlogCompressionSelector: selector}

	records := 64
	avgPayloadBytes := throughputAutoBlockMinPayloadBytes / 2
	rawPayloadBytes := records * avgPayloadBytes

	obsRatio, obsSamples := selector.blockObservedRatioWithSamples(valuelog.BlockCodecSnappy)
	if obsSamples == 0 && obsRatio >= 0.98 {
		obsRatio = largePayloadBlockBootstrapRatio
	}
	got := db.chooseValueLogBlockWriteK(l, records, rawPayloadBytes, valuelog.BlockCodecSnappy)
	want := valuelog.ChooseFrameGeometry(valuelog.FrameGeometryBudget{
		Records:               records,
		RawPayloadBytes:       rawPayloadBytes,
		TargetCompressedBytes: db.valueLogBlockTargetBytes,
		ObservedRatio:         obsRatio,
		Codec:                 valuelog.BlockCodecSnappy,
		PointReadTrace:        true,
		MaxReadAmpFactor:      valuelog.DefaultPointReadMaxReadAmpFactor,
	}).K
	if got != want {
		t.Fatalf("expected geometry-bounded selector-ratio K for small average payloads, got=%d want=%d", got, want)
	}
	if got <= 1 {
		t.Fatalf("expected K>1 when avg payload=%d is below throughput fast-path threshold=%d", avgPayloadBytes, throughputAutoBlockMinPayloadBytes)
	}
}
func TestChooseValueLogBlockWriteK_ForcePointerLargePayloadKDistributionGuardrail(t *testing.T) {
	db := &DB{
		valueLogCompressionMode:  uint8(vlogCompressionBlock),
		valueLogAutoPolicy:       uint8(vlogAutoSize),
		valueLogBlockTargetBytes: 4096,
		forceValueLogPointers:    true,
	}
	l := &lane{}

	// Seed a stable compression ratio and then sample K repeatedly to catch
	// distribution regressions (for example, collapsing back toward k=1/8/16).
	db.observeVlogWriteMode(l, vlogWriteBlock, valuelog.BlockCodecSnappy, 4096, 4096, 2048, false, 1000)
	const (
		iterations = 64
		records    = 128
	)
	rawPayloadBytes := records * forcePointerAutoBlockMinPayloadBytes
	for i := 0; i < iterations; i++ {
		_ = db.chooseValueLogBlockWriteK(l, records, rawPayloadBytes, valuelog.BlockCodecSnappy)
	}

	idx := vlogBlockCodecIndex(valuelog.BlockCodecSnappy)
	snap := snapshotLaneVlogBlockK(l)
	count := snap.Count[idx]
	if count != iterations {
		t.Fatalf("expected %d K samples, got %d", iterations, count)
	}
	avgK := float64(snap.Sum[idx]) / float64(count)
	if avgK < 32 {
		t.Fatalf("expected avg K >= 32 for large forced-pointer payloads, got %.2f", avgK)
	}
	kEq1 := snap.Buckets[idx][vlogBlockKBucketIndex(1)]
	if kEq1 > count/20 { // <=5% may be k=1
		t.Fatalf("expected k=1 share <=5%%, k_eq_1=%d total=%d", kEq1, count)
	}
	var kGe32 uint64
	for bucket := vlogBlockKBucketIndex(32); bucket < vlogBlockKBucketCount; bucket++ {
		kGe32 += snap.Buckets[idx][bucket]
	}
	if kGe32*10 < count*9 { // >=90%
		t.Fatalf("expected >=90%% of samples with K>=32, got k_ge_32=%d total=%d", kGe32, count)
	}
}

func BenchmarkChooseValueLogBlockWriteK_ForcePointerLargePayloadDistribution(b *testing.B) {
	db := &DB{
		valueLogCompressionMode:  uint8(vlogCompressionBlock),
		valueLogBlockTargetBytes: 4096,
		forceValueLogPointers:    true,
	}
	l := &lane{}
	db.observeVlogWriteMode(l, vlogWriteBlock, valuelog.BlockCodecSnappy, 4096, 4096, 2048, false, 1000)

	const records = 128
	rawPayloadBytes := records * forcePointerAutoBlockMinPayloadBytes

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = db.chooseValueLogBlockWriteK(l, records, rawPayloadBytes, valuelog.BlockCodecSnappy)
	}
	b.StopTimer()

	idx := vlogBlockCodecIndex(valuelog.BlockCodecSnappy)
	snap := snapshotLaneVlogBlockK(l)
	count := snap.Count[idx]
	if count == 0 {
		b.Fatalf("expected non-zero K sample count")
	}
	avgK := float64(snap.Sum[idx]) / float64(count)
	b.ReportMetric(avgK, "k_avg")
	kEq1 := snap.Buckets[idx][vlogBlockKBucketIndex(1)]
	b.ReportMetric((float64(kEq1)*100.0)/float64(count), "k_eq_1_pct")
	var kGe32 uint64
	for bucket := vlogBlockKBucketIndex(32); bucket < vlogBlockKBucketCount; bucket++ {
		kGe32 += snap.Buckets[idx][bucket]
	}
	b.ReportMetric((float64(kGe32)*100.0)/float64(count), "k_ge_32_pct")
}

func TestVlogCompressionSelector_AvoidsOffWithStrongCompressionSignal(t *testing.T) {
	s := newVlogCompressionSelector(vlogAutoBalanced, 0, 0)
	s.dwellBytes = 0
	s.currentCandidate = vlogAutoCandidateOff
	s.metrics[vlogAutoCandidateOff] = vlogCandidateMetrics{ratio: 1.0, throughput: 1.0, samples: 16}
	s.metrics[vlogAutoCandidateBlockLZ4] = vlogCandidateMetrics{ratio: 0.50, throughput: 1.05, samples: 8}

	mode, codec, probe := s.choose(false, 4096, 4096)
	if probe {
		t.Fatalf("did not expect probe")
	}
	if mode != vlogWriteBlock {
		t.Fatalf("expected block mode, got %v", mode)
	}
	if codec != valuelog.BlockCodecLZ4 {
		t.Fatalf("expected lz4 codec, got %v", codec)
	}
}

func TestVlogCompressionSelector_AllowDictSampling(t *testing.T) {
	s := newVlogCompressionSelector(vlogAutoBalanced, 0, 0)
	if s.allowDictSampling(vlogWriteBlock) {
		t.Fatalf("expected dict sampling disabled before enough block signal")
	}
	s.metrics[vlogAutoCandidateBlockSnappy] = vlogCandidateMetrics{ratio: 0.92, throughput: 0.95, samples: 2}
	s.metrics[vlogAutoCandidateBlockLZ4] = vlogCandidateMetrics{ratio: 0.90, throughput: 0.90, samples: 2}
	if !s.allowDictSampling(vlogWriteBlock) {
		t.Fatalf("expected dict sampling once block signal is compressible")
	}
	s.currentCandidate = vlogAutoCandidateOff
	s.holdRemaining = 1024
	s.incompressibleStreak = 3
	if s.allowDictSampling(vlogWriteBlock) {
		t.Fatalf("expected dict sampling disabled during incompressible hold")
	}
	if !s.allowDictSampling(vlogWriteDict) {
		t.Fatalf("expected dict writes to keep dict sampling enabled")
	}
}

func TestVlogCompressionSelector_ExplorationSkipsOffWhenCompressionStrong(t *testing.T) {
	s := newVlogCompressionSelector(vlogAutoBalanced, 0, 0)
	s.currentCandidate = vlogAutoCandidateBlockLZ4
	s.exploreBytes = 64
	s.exploreRemaining = 64
	s.dwellBytes = 0
	s.metrics[vlogAutoCandidateBlockLZ4] = vlogCandidateMetrics{ratio: 0.50, throughput: 0.90, samples: 8}
	// Make snappy, zstd, zstd_bytesplit4, and minlz clearly dominated so off
	// would be the only alternate candidate without skip logic.
	s.metrics[vlogAutoCandidateBlockSnappy] = vlogCandidateMetrics{ratio: 1.20, throughput: 0.95, samples: 8}
	s.metrics[vlogAutoCandidateBlockZSTD] = vlogCandidateMetrics{ratio: 1.10, throughput: 0.80, samples: 8}
	s.metrics[vlogAutoCandidateBlockZSTDByteSplit4] = vlogCandidateMetrics{ratio: 1.12, throughput: 0.78, samples: 8}
	s.metrics[vlogAutoCandidateBlockMinLZ] = vlogCandidateMetrics{ratio: 1.15, throughput: 0.90, samples: 8}

	mode, codec, probe := s.choose(false, 64, 64)
	if probe {
		t.Fatalf("did not expect exploration probe when compression is clearly beneficial")
	}
	if mode != vlogWriteBlock || codec != valuelog.BlockCodecLZ4 {
		t.Fatalf("expected steady lz4 choice, got mode=%v codec=%v", mode, codec)
	}
}

func TestVlogCompressionSelector_ExplorationSkipsDominatedBlockCodec(t *testing.T) {
	s := newVlogCompressionSelector(vlogAutoBalanced, 0, 0)
	s.currentCandidate = vlogAutoCandidateBlockLZ4
	s.exploreBytes = 64
	s.exploreRemaining = 64
	s.dwellBytes = 0
	s.metrics[vlogAutoCandidateBlockLZ4] = vlogCandidateMetrics{ratio: 0.12, throughput: 0.90, samples: 8}
	s.metrics[vlogAutoCandidateBlockSnappy] = vlogCandidateMetrics{ratio: 0.26, throughput: 0.95, samples: 8}
	s.metrics[vlogAutoCandidateBlockZSTD] = vlogCandidateMetrics{ratio: 0.30, throughput: 0.80, samples: 8}
	s.metrics[vlogAutoCandidateBlockZSTDByteSplit4] = vlogCandidateMetrics{ratio: 0.31, throughput: 0.78, samples: 8}
	s.metrics[vlogAutoCandidateBlockMinLZ] = vlogCandidateMetrics{ratio: 0.28, throughput: 0.90, samples: 8}

	mode, codec, probe := s.choose(false, 64, 64)
	if probe {
		t.Fatalf("did not expect probe for dominated block codec")
	}
	if mode != vlogWriteBlock || codec != valuelog.BlockCodecLZ4 {
		t.Fatalf("expected lz4 steady choice, got mode=%v codec=%v", mode, codec)
	}
}

func TestVlogCompressionSelector_ExplorationStopsAfterStrongBlockSignal(t *testing.T) {
	s := newVlogCompressionSelector(vlogAutoBalanced, 0, 0)
	s.currentCandidate = vlogAutoCandidateBlockLZ4
	s.exploreBytes = 64
	s.exploreRemaining = 64
	s.dwellBytes = 0
	s.metrics[vlogAutoCandidateBlockLZ4] = vlogCandidateMetrics{ratio: 0.10, throughput: 0.90, samples: 8}
	s.metrics[vlogAutoCandidateBlockSnappy] = vlogCandidateMetrics{ratio: 0.22, throughput: 0.95, samples: 8}
	s.metrics[vlogAutoCandidateBlockZSTD] = vlogCandidateMetrics{ratio: 0.24, throughput: 0.80, samples: 8}
	s.metrics[vlogAutoCandidateBlockZSTDByteSplit4] = vlogCandidateMetrics{ratio: 0.25, throughput: 0.78, samples: 8}
	s.metrics[vlogAutoCandidateBlockMinLZ] = vlogCandidateMetrics{ratio: 0.23, throughput: 0.90, samples: 8}

	mode, codec, probe := s.choose(false, 64, 64)
	if probe {
		t.Fatalf("did not expect exploration probe after strong block signal")
	}
	if mode != vlogWriteBlock || codec != valuelog.BlockCodecLZ4 {
		t.Fatalf("expected lz4 steady choice, got mode=%v codec=%v", mode, codec)
	}
}

func TestVlogCompressionSelector_ExplorationContinuesUntilBothBlockCodecsSampled(t *testing.T) {
	s := newVlogCompressionSelector(vlogAutoBalanced, 0, 0)
	s.currentCandidate = vlogAutoCandidateBlockSnappy
	s.exploreBytes = 64
	s.exploreRemaining = 64
	s.dwellBytes = 0
	s.metrics[vlogAutoCandidateBlockSnappy] = vlogCandidateMetrics{ratio: 0.12, throughput: 0.95, samples: 8}
	// LZ4 unsampled while other block codecs are sampled: exploration should probe LZ4 before freezing.
	s.metrics[vlogAutoCandidateBlockZSTD] = vlogCandidateMetrics{ratio: 0.14, throughput: 0.80, samples: 8}
	s.metrics[vlogAutoCandidateBlockMinLZ] = vlogCandidateMetrics{ratio: 0.13, throughput: 0.96, samples: 8}
	s.metrics[vlogAutoCandidateBlockLZ4] = vlogCandidateMetrics{}

	mode, codec, probe := s.choose(false, 64, 64)
	if !probe {
		t.Fatalf("expected exploration probe before both block codecs are sampled")
	}
	if mode != vlogWriteBlock || codec != valuelog.BlockCodecLZ4 {
		t.Fatalf("expected lz4 exploration probe, got mode=%v codec=%v", mode, codec)
	}
}

func TestVlogCompressionSelector_ShouldSkipExploration_WhenAllAlternativesDominated(t *testing.T) {
	s := newVlogCompressionSelector(vlogAutoBalanced, 0, 0)
	s.currentCandidate = vlogAutoCandidateBlockLZ4
	s.metrics[vlogAutoCandidateBlockLZ4] = vlogCandidateMetrics{ratio: 0.013, throughput: 1.00, samples: 8}
	s.metrics[vlogAutoCandidateBlockSnappy] = vlogCandidateMetrics{ratio: 0.047, throughput: 0.95, samples: 8}
	s.metrics[vlogAutoCandidateBlockZSTD] = vlogCandidateMetrics{ratio: 0.051, throughput: 0.80, samples: 8}
	s.metrics[vlogAutoCandidateBlockZSTDByteSplit4] = vlogCandidateMetrics{ratio: 0.052, throughput: 0.78, samples: 8}
	s.metrics[vlogAutoCandidateBlockMinLZ] = vlogCandidateMetrics{ratio: 0.049, throughput: 0.90, samples: 8}
	s.metrics[vlogAutoCandidateOff] = vlogCandidateMetrics{ratio: 1.0, throughput: 1.0, samples: 8}
	if !s.shouldSkipExploration(false, 4096) {
		t.Fatalf("expected exploration skip when all alternatives are dominated")
	}
}

func TestVlogCompressionSelector_ShouldContinueExploration_WhenAlternativeNotDominated(t *testing.T) {
	s := newVlogCompressionSelector(vlogAutoBalanced, 0, 0)
	s.currentCandidate = vlogAutoCandidateBlockLZ4
	s.metrics[vlogAutoCandidateBlockLZ4] = vlogCandidateMetrics{ratio: 0.094, throughput: 0.90, samples: 8}
	s.metrics[vlogAutoCandidateBlockSnappy] = vlogCandidateMetrics{ratio: 0.125, throughput: 1.05, samples: 8}
	s.metrics[vlogAutoCandidateOff] = vlogCandidateMetrics{ratio: 1.0, throughput: 1.0, samples: 8}
	if s.shouldSkipExploration(false, 4096) {
		t.Fatalf("expected exploration to continue when block alternative is not dominated")
	}
}

func TestVlogCompressionSelector_ProbeSuccessCanSwitchCurrentCandidate(t *testing.T) {
	s := newVlogCompressionSelector(vlogAutoBalanced, 0, 0)
	s.currentCandidate = vlogAutoCandidateBlockSnappy
	s.metrics[vlogAutoCandidateBlockSnappy] = vlogCandidateMetrics{ratio: 0.14, throughput: 0.90, samples: 8}
	s.metrics[vlogAutoCandidateBlockLZ4] = vlogCandidateMetrics{ratio: 0.10, throughput: 0.88, samples: 8}

	s.observe(vlogWriteBlock, valuelog.BlockCodecLZ4, 4096, 410, 2000, true)
	if s.currentCandidate != vlogAutoCandidateBlockLZ4 {
		t.Fatalf("expected probe success to switch current candidate to lz4, got %v", s.currentCandidate)
	}
}

func TestVlogCompressionSelector_LargePayloadBalancedPrefersBestObserved(t *testing.T) {
	s := newVlogCompressionSelector(vlogAutoBalanced, 0, 0)
	setFreshSelectorCalibrator(s)
	s.dwellBytes = 0
	s.metrics[vlogAutoCandidateOff] = vlogCandidateMetrics{ratio: 1.0, throughput: 1.0, samples: 8}
	s.metrics[vlogAutoCandidateBlockSnappy] = vlogCandidateMetrics{ratio: 0.12, throughput: 1.05, samples: 8}
	s.metrics[vlogAutoCandidateBlockLZ4] = vlogCandidateMetrics{ratio: 0.015, throughput: 0.95, samples: 8}

	mode, codec, _ := s.choose(false, 2048, 2048)
	if mode != vlogWriteBlock || codec != valuelog.BlockCodecLZ4 {
		t.Fatalf("expected large-payload balanced mode to select lz4 via CompeteCandidates, got mode=%v codec=%v", mode, codec)
	}
}

func TestVlogCompressionSelector_LargePayloadThroughputPrefersDictOnStrongSizeWin(t *testing.T) {
	s := newVlogCompressionSelector(vlogAutoThroughput, 0, 0)
	s.dwellBytes = 0
	s.currentCandidate = vlogAutoCandidateBlockSnappy
	s.metrics[vlogAutoCandidateOff] = vlogCandidateMetrics{ratio: 1.0, throughput: 1.0, samples: 16}
	s.metrics[vlogAutoCandidateBlockSnappy] = vlogCandidateMetrics{ratio: 0.70, throughput: 1.10, samples: 16}
	s.metrics[vlogAutoCandidateBlockLZ4] = vlogCandidateMetrics{ratio: 0.74, throughput: 1.06, samples: 16}
	s.metrics[vlogAutoCandidateDict] = vlogCandidateMetrics{ratio: 0.08, throughput: 1.12, samples: 8}

	mode, _, probe := s.choose(true, 43<<10, 43<<10)
	if probe {
		t.Fatalf("did not expect probe for steady large-payload dict preference")
	}
	if mode != vlogWriteDict {
		t.Fatalf("expected dict mode for large payload with strong observed dict ratio, got %v", mode)
	}
}

func TestVlogCompressionSelector_LargePayloadThroughputKeepsBlockWithoutStrongDictSignal(t *testing.T) {
	s := newVlogCompressionSelector(vlogAutoThroughput, 0, 0)
	s.dwellBytes = 0
	s.currentCandidate = vlogAutoCandidateBlockSnappy
	s.metrics[vlogAutoCandidateOff] = vlogCandidateMetrics{ratio: 1.0, throughput: 0.70, samples: 16}
	s.metrics[vlogAutoCandidateBlockSnappy] = vlogCandidateMetrics{ratio: 0.70, throughput: 1.40, samples: 16}
	s.metrics[vlogAutoCandidateBlockLZ4] = vlogCandidateMetrics{ratio: 0.74, throughput: 1.35, samples: 16}
	s.metrics[vlogAutoCandidateDict] = vlogCandidateMetrics{ratio: 0.40, throughput: 0.30, samples: 8}

	mode, codec, probe := s.choose(true, 43<<10, 43<<10)
	if probe {
		t.Fatalf("did not expect probe in steady throughput selection")
	}
	if mode != vlogWriteBlock || (codec != valuelog.BlockCodecSnappy && codec != valuelog.BlockCodecLZ4) {
		t.Fatalf("expected fast block codec (snappy or lz4) to beat slow dict, got mode=%v codec=%v", mode, codec)
	}
}

func TestResolveVlogWriteMode_LargePayloadBalancedBypassesSelectorToConfiguredBlock(t *testing.T) {
	db := &DB{
		valueLogCompressionMode: uint8(vlogCompressionAuto),
		valueLogAutoPolicy:      uint8(vlogAutoBalanced),
		valueLogBlockCodec:      valuelog.BlockCodecSnappy,
	}
	l := &lane{vlogCompressionSelector: newVlogCompressionSelector(vlogAutoBalanced, 0, 0)}
	mode, codec, probe := db.resolveVlogWriteMode(l, 0, 2048, 2048, false)
	if mode != vlogWriteBlock || codec != valuelog.BlockCodecSnappy || probe {
		t.Fatalf("expected configured block codec without probe for large payload, got mode=%v codec=%v probe=%t", mode, codec, probe)
	}
}

func TestResolveVlogWriteMode_LargePayloadBalancedUsesObservedBetterBlockCodec(t *testing.T) {
	db := &DB{
		valueLogCompressionMode: uint8(vlogCompressionAuto),
		valueLogAutoPolicy:      uint8(vlogAutoBalanced),
		valueLogBlockCodec:      valuelog.BlockCodecSnappy,
	}
	l := &lane{vlogCompressionSelector: newVlogCompressionSelector(vlogAutoBalanced, 0, 0)}

	for i := 0; i < largePayloadBlockCodecMinSamples; i++ {
		observeLaneVlogBlockRatio(l, valuelog.BlockCodecSnappy, 4096, 3000)
		observeLaneVlogBlockRatio(l, valuelog.BlockCodecLZ4, 4096, 1800)
	}

	mode, codec, probe := db.resolveVlogWriteMode(l, 0, 2048, 2048, false)
	if mode != vlogWriteBlock || codec != valuelog.BlockCodecLZ4 || probe {
		t.Fatalf("expected observed better block codec for large payload, got mode=%v codec=%v probe=%t", mode, codec, probe)
	}
}

func TestChooseRetainedStorageFirstValueLogBlockWriteKUsesMaxFrameK(t *testing.T) {
	db := &DB{}
	l := &lane{}

	records := valuelog.MaxFrameK + 64
	rawPayloadBytes := records * 1024
	got := db.chooseRetainedStorageFirstValueLogBlockWriteK(l, records, rawPayloadBytes, valuelog.BlockCodecZSTD)

	if got != valuelog.MaxFrameK {
		t.Fatalf("retained storage-first K=%d want max frame K=%d", got, valuelog.MaxFrameK)
	}
}

func TestResolveVlogWriteMode_ThroughputPolicyBypassesSelectorForMediumPayload(t *testing.T) {
	db := &DB{
		valueLogCompressionMode: uint8(vlogCompressionAuto),
		valueLogAutoPolicy:      uint8(vlogAutoThroughput),
		valueLogBlockCodec:      valuelog.BlockCodecSnappy,
	}
	s := newVlogCompressionSelector(vlogAutoThroughput, 0, 0)
	s.dwellBytes = 0
	// Bias selector away from block so we can verify the throughput fast path
	// bypasses selector scoring for medium+ payloads.
	s.currentCandidate = vlogAutoCandidateOff
	s.metrics[vlogAutoCandidateOff] = vlogCandidateMetrics{ratio: 1.0, throughput: 1.0, samples: 16}
	s.metrics[vlogAutoCandidateBlockSnappy] = vlogCandidateMetrics{ratio: 0.99, throughput: 0.5, samples: 16}
	s.metrics[vlogAutoCandidateBlockLZ4] = vlogCandidateMetrics{ratio: 0.99, throughput: 0.5, samples: 16}
	l := &lane{vlogCompressionSelector: s}

	mode, codec, probe := db.resolveVlogWriteMode(l, 0, 256, 256, false)
	if mode != vlogWriteBlock || codec != valuelog.BlockCodecSnappy || probe {
		t.Fatalf("expected throughput policy medium payload to force configured block codec, got mode=%v codec=%v probe=%t", mode, codec, probe)
	}
}

func TestResolveVlogWriteMode_ThroughputPolicyLargePayloadWithDictCanPreferDict(t *testing.T) {
	db := &DB{
		valueLogCompressionMode: uint8(vlogCompressionAuto),
		valueLogAutoPolicy:      uint8(vlogAutoThroughput),
		valueLogBlockCodec:      valuelog.BlockCodecSnappy,
	}
	s := newVlogCompressionSelector(vlogAutoThroughput, 0, 0)
	s.dwellBytes = 0
	s.currentCandidate = vlogAutoCandidateBlockSnappy
	s.metrics[vlogAutoCandidateOff] = vlogCandidateMetrics{ratio: 1.0, throughput: 1.0, samples: 16}
	s.metrics[vlogAutoCandidateBlockSnappy] = vlogCandidateMetrics{ratio: 0.70, throughput: 1.10, samples: 16}
	s.metrics[vlogAutoCandidateBlockLZ4] = vlogCandidateMetrics{ratio: 0.74, throughput: 1.06, samples: 16}
	s.metrics[vlogAutoCandidateDict] = vlogCandidateMetrics{ratio: 0.08, throughput: 1.12, samples: 8}
	l := &lane{vlogCompressionSelector: s}

	mode, codec, probe := db.resolveVlogWriteMode(l, 9, 43<<10, 43<<10, false)
	if mode != vlogWriteDict || codec != valuelog.BlockCodecSnappy || probe {
		t.Fatalf("expected large payload with strong dict signal to choose dict mode, got mode=%v codec=%v probe=%t", mode, codec, probe)
	}
}

func TestObserveVlogWriteMode_ThroughputMediumStillObserves(t *testing.T) {
	db := &DB{
		valueLogCompressionMode: uint8(vlogCompressionAuto),
		valueLogAutoPolicy:      uint8(vlogAutoThroughput),
	}
	s := newVlogCompressionSelector(vlogAutoThroughput, 0, 0)
	l := &lane{vlogCompressionSelector: s}

	before := s.metrics[vlogAutoCandidateBlockSnappy].samples
	db.observeVlogWriteMode(l, vlogWriteBlock, valuelog.BlockCodecSnappy, throughputAutoBlockMinPayloadBytes, throughputAutoBlockMinPayloadBytes, throughputAutoBlockMinPayloadBytes/2, false, 1000)
	after := s.metrics[vlogAutoCandidateBlockSnappy].samples
	if after <= before {
		t.Fatalf("expected selector observe to record throughput medium payload so learning never freezes, samples %d -> %d", before, after)
	}
}

func TestObserveVlogWriteMode_ThroughputSmallStillObserves(t *testing.T) {
	db := &DB{
		valueLogCompressionMode: uint8(vlogCompressionAuto),
		valueLogAutoPolicy:      uint8(vlogAutoThroughput),
	}
	s := newVlogCompressionSelector(vlogAutoThroughput, 0, 0)
	l := &lane{vlogCompressionSelector: s}

	before := s.metrics[vlogAutoCandidateBlockSnappy].samples
	db.observeVlogWriteMode(l, vlogWriteBlock, valuelog.BlockCodecSnappy, throughputAutoBlockMinPayloadBytes-1, throughputAutoBlockMinPayloadBytes-1, throughputAutoBlockMinPayloadBytes-1, false, 1000)
	after := s.metrics[vlogAutoCandidateBlockSnappy].samples
	if after <= before {
		t.Fatalf("expected selector observe for small payloads, samples %d -> %d", before, after)
	}
}

func TestResolveVlogWriteMode_ForcePointersLargeBypassesSelectorToConfiguredBlock(t *testing.T) {
	db := &DB{
		valueLogCompressionMode: uint8(vlogCompressionAuto),
		valueLogAutoPolicy:      uint8(vlogAutoBalanced),
		valueLogBlockCodec:      valuelog.BlockCodecSnappy,
		forceValueLogPointers:   true,
	}
	s := newVlogCompressionSelector(vlogAutoBalanced, 0, 0)
	s.dwellBytes = 0
	s.currentCandidate = vlogAutoCandidateOff
	s.metrics[vlogAutoCandidateOff] = vlogCandidateMetrics{ratio: 1.0, throughput: 1.0, samples: 16}
	s.metrics[vlogAutoCandidateBlockSnappy] = vlogCandidateMetrics{ratio: 0.99, throughput: 0.5, samples: 16}
	l := &lane{vlogCompressionSelector: s}

	mode, codec, probe := db.resolveVlogWriteMode(l, 0, 1025, 1025, false)
	if mode != vlogWriteBlock || codec != valuelog.BlockCodecSnappy || probe {
		t.Fatalf("expected force-pointer large payload to force configured block codec, got mode=%v codec=%v probe=%t", mode, codec, probe)
	}
}

func TestResolveVlogWriteMode_StorageFirstValueLogWithDictCannotSelectOff(t *testing.T) {
	db := &DB{
		valueLogCompressionMode: uint8(vlogCompressionAuto),
		valueLogAutoPolicy:      uint8(vlogAutoBalanced),
		valueLogBlockCodec:      valuelog.BlockCodecSnappy,
		valueLogThreshold:       page.DefaultInlineThreshold,
	}
	s := newVlogCompressionSelector(vlogAutoBalanced, 0, 0)
	s.dwellBytes = 0
	s.exploreBytes = 0
	s.exploreRemaining = 0
	s.currentCandidate = vlogAutoCandidateOff
	s.metrics[vlogAutoCandidateOff] = vlogCandidateMetrics{ratio: 1.0, throughput: 1.0, samples: 16}
	s.metrics[vlogAutoCandidateBlockSnappy] = vlogCandidateMetrics{ratio: 0.99, throughput: 0.2, samples: 16}
	s.metrics[vlogAutoCandidateBlockLZ4] = vlogCandidateMetrics{ratio: 0.99, throughput: 0.2, samples: 16}
	s.metrics[vlogAutoCandidateDict] = vlogCandidateMetrics{ratio: 0.99, throughput: 0.2, samples: 16}
	l := &lane{vlogCompressionSelector: s}

	unitPayloadBytes := forcePointerAutoBlockMinPayloadBytes + 128
	mode, codec, probe := db.resolveVlogWriteMode(l, 7, unitPayloadBytes*4, unitPayloadBytes, false)
	if mode != vlogWriteBlock || codec != valuelog.BlockCodecSnappy || probe {
		t.Fatalf("expected storage-first value-log payload to remap selector off to block, got mode=%v codec=%v probe=%t", mode, codec, probe)
	}
}

func TestResolveVlogWriteMode_StorageFirstValueLogUsesDomainThreshold(t *testing.T) {
	db := &DB{
		valueLogCompressionMode: uint8(vlogCompressionAuto),
		valueLogAutoPolicy:      uint8(vlogAutoBalanced),
		valueLogBlockCodec:      valuelog.BlockCodecSnappy,
		valueLogThreshold:       1 << 20,
		valueLogDomainThresholds: []backenddb.ValueLogDomainThreshold{
			{Prefix: []byte("hot/"), InlineThreshold: page.DefaultInlineThreshold},
		},
	}
	s := newVlogCompressionSelector(vlogAutoBalanced, 0, 0)
	s.dwellBytes = 0
	s.exploreBytes = 0
	s.exploreRemaining = 0
	s.currentCandidate = vlogAutoCandidateOff
	s.metrics[vlogAutoCandidateOff] = vlogCandidateMetrics{ratio: 1.0, throughput: 1.0, samples: 16}
	s.metrics[vlogAutoCandidateBlockSnappy] = vlogCandidateMetrics{ratio: 0.99, throughput: 0.2, samples: 16}
	s.metrics[vlogAutoCandidateBlockLZ4] = vlogCandidateMetrics{ratio: 0.99, throughput: 0.2, samples: 16}
	s.metrics[vlogAutoCandidateDict] = vlogCandidateMetrics{ratio: 0.99, throughput: 0.2, samples: 16}
	l := &lane{vlogCompressionSelector: s}

	unitPayloadBytes := forcePointerAutoBlockMinPayloadBytes + 128
	mode, codec, probe := db.resolveVlogWriteMode(l, 7, unitPayloadBytes*4, unitPayloadBytes, false)
	if mode != vlogWriteBlock || codec != valuelog.BlockCodecSnappy || probe {
		t.Fatalf("expected domain-threshold value-log payload to remap selector off to block, got mode=%v codec=%v probe=%t", mode, codec, probe)
	}
}

func TestResolveVlogWriteMode_ThroughputValueLogWithDictCanSelectOff(t *testing.T) {
	db := &DB{
		valueLogCompressionMode: uint8(vlogCompressionAuto),
		valueLogAutoPolicy:      uint8(vlogAutoThroughput),
		valueLogBlockCodec:      valuelog.BlockCodecSnappy,
		valueLogThreshold:       page.DefaultInlineThreshold,
	}
	s := newVlogCompressionSelector(vlogAutoThroughput, 0, 0)
	s.dwellBytes = 0
	s.exploreBytes = 0
	s.exploreRemaining = 0
	s.currentCandidate = vlogAutoCandidateOff
	s.metrics[vlogAutoCandidateOff] = vlogCandidateMetrics{ratio: 1.0, throughput: 1.0, samples: 16}
	s.metrics[vlogAutoCandidateBlockSnappy] = vlogCandidateMetrics{ratio: 0.99, throughput: 0.2, samples: 16}
	s.metrics[vlogAutoCandidateBlockLZ4] = vlogCandidateMetrics{ratio: 0.99, throughput: 0.2, samples: 16}
	s.metrics[vlogAutoCandidateDict] = vlogCandidateMetrics{ratio: 0.99, throughput: 0.2, samples: 16}
	l := &lane{vlogCompressionSelector: s}

	unitPayloadBytes := forcePointerAutoBlockMinPayloadBytes + 128
	mode, _, probe := db.resolveVlogWriteMode(l, 7, unitPayloadBytes*4, unitPayloadBytes, false)
	if mode != vlogWriteOff || probe {
		t.Fatalf("expected throughput value-log payload to keep selector off, got mode=%v probe=%t", mode, probe)
	}
}

func TestObserveVlogWriteMode_ForcePointersLargeStillObserves(t *testing.T) {
	db := &DB{
		valueLogCompressionMode: uint8(vlogCompressionAuto),
		valueLogAutoPolicy:      uint8(vlogAutoBalanced),
		forceValueLogPointers:   true,
	}
	s := newVlogCompressionSelector(vlogAutoBalanced, 0, 0)
	l := &lane{vlogCompressionSelector: s}

	before := s.metrics[vlogAutoCandidateBlockSnappy].samples
	db.observeVlogWriteMode(l, vlogWriteBlock, valuelog.BlockCodecSnappy, forcePointerAutoBlockMinPayloadBytes, forcePointerAutoBlockMinPayloadBytes, forcePointerAutoBlockMinPayloadBytes, false, 1000)
	after := s.metrics[vlogAutoCandidateBlockSnappy].samples
	if after <= before {
		t.Fatalf("expected selector observe to record force-pointer large payload so learning never freezes, samples %d -> %d", before, after)
	}
}

func TestObserveVlogWriteMode_ForcePointersSmallStillObserves(t *testing.T) {
	db := &DB{
		valueLogCompressionMode: uint8(vlogCompressionAuto),
		valueLogAutoPolicy:      uint8(vlogAutoBalanced),
		forceValueLogPointers:   true,
	}
	s := newVlogCompressionSelector(vlogAutoBalanced, 0, 0)
	l := &lane{vlogCompressionSelector: s}

	before := s.metrics[vlogAutoCandidateBlockSnappy].samples
	db.observeVlogWriteMode(l, vlogWriteBlock, valuelog.BlockCodecSnappy, forcePointerAutoBlockMinPayloadBytes-1, forcePointerAutoBlockMinPayloadBytes-1, forcePointerAutoBlockMinPayloadBytes-1, false, 1000)
	after := s.metrics[vlogAutoCandidateBlockSnappy].samples
	if after <= before {
		t.Fatalf("expected selector observe for force-pointer sub-threshold payloads, samples %d -> %d", before, after)
	}
}

func TestObserveVlogWriteMode_UsesUnitPayloadForSkipDecision(t *testing.T) {
	db := &DB{
		valueLogCompressionMode: uint8(vlogCompressionAuto),
		valueLogAutoPolicy:      uint8(vlogAutoBalanced),
		forceValueLogPointers:   true,
	}
	s := newVlogCompressionSelector(vlogAutoBalanced, 0, 0)
	l := &lane{vlogCompressionSelector: s}

	before := s.metrics[vlogAutoCandidateBlockSnappy].samples
	rawPayload := forcePointerAutoBlockMinPayloadBytes * 8
	unitPayload := forcePointerAutoBlockMinPayloadBytes / 8
	db.observeVlogWriteMode(
		l,
		vlogWriteBlock,
		valuelog.BlockCodecSnappy,
		rawPayload,
		unitPayload,
		rawPayload/2,
		false,
		1000,
	)
	after := s.metrics[vlogAutoCandidateBlockSnappy].samples
	if after <= before {
		t.Fatalf("expected selector observe to use unit payload threshold, samples %d -> %d", before, after)
	}
}

func TestObserveVlogWriteMode_RecordsWriteModeBytesByBucket(t *testing.T) {
	db := &DB{}
	l := &lane{}

	db.observeVlogWriteMode(l, vlogWriteDict, valuelog.BlockCodecSnappy, 40<<10, 40<<10, 12<<10, false, 1000)
	db.observeVlogWriteMode(l, vlogWriteBlock, valuelog.BlockCodecLZ4, 3<<10, 3<<10, 2<<10, false, 1000)
	db.observeVlogWriteMode(l, vlogWriteOff, valuelog.BlockCodecSnappy, 700, 700, 700, false, 1000)

	snap := snapshotLaneVlogWriteMode(l)
	if got := snap.RawBytes[vlogWriteDict]; got != 40<<10 {
		t.Fatalf("dict raw bytes=%d", got)
	}
	if got := snap.StoredBytes[vlogWriteDict]; got != 12<<10 {
		t.Fatalf("dict stored bytes=%d", got)
	}
	if got := snap.BucketRawBytes[vlogWriteDict][vlogPayloadBucketIndex(40<<10)]; got != 40<<10 {
		t.Fatalf("dict bucket raw bytes=%d", got)
	}
	if got := snap.BucketRawBytes[vlogWriteBlock][vlogPayloadBucketIndex(3<<10)]; got != 3<<10 {
		t.Fatalf("block bucket raw bytes=%d", got)
	}
	if got := snap.BucketFrames[vlogWriteOff][vlogPayloadBucketIndex(700)]; got != 1 {
		t.Fatalf("off bucket frames=%d", got)
	}
}

func TestRecordLaneVlogPayloadKindObservation(t *testing.T) {
	l := &lane{}
	recordLaneVlogPayloadKindObservation(l, vlogPayloadKindOuterLeaf, 40<<10, 10<<10)
	recordLaneVlogPayloadKindObservation(l, vlogPayloadKindSingleValue, 8<<10, 4<<10)
	recordLaneVlogPayloadKindObservation(l, vlogPayloadKindMixed, 1024, 512)

	snap := snapshotLaneVlogPayloadKind(l)
	if got := snap.RawBytes[vlogPayloadKindOuterLeaf]; got != 40<<10 {
		t.Fatalf("outer-leaf raw bytes=%d", got)
	}
	if got := snap.StoredBytes[vlogPayloadKindSingleValue]; got != 4<<10 {
		t.Fatalf("single-value stored bytes=%d", got)
	}
	if got := snap.Frames[vlogPayloadKindMixed]; got != 1 {
		t.Fatalf("mixed frames=%d", got)
	}
}

func TestRecordLaneVlogPayloadSplitObservation(t *testing.T) {
	l := &lane{}
	recordLaneVlogPayloadSplitObservation(l, vlogPayloadSplitOuterLeaf, 40<<10, 10<<10, 10)
	recordLaneVlogPayloadSplitObservation(l, vlogPayloadSplitSingleValue, 8<<10, 4<<10, 20)

	snap := snapshotLaneVlogPayloadSplit(l)
	if got := snap.RawBytes[vlogPayloadSplitOuterLeaf]; got != 40<<10 {
		t.Fatalf("outer-leaf split raw bytes=%d", got)
	}
	if got := snap.StoredBytes[vlogPayloadSplitSingleValue]; got != 4<<10 {
		t.Fatalf("single-value split stored bytes=%d", got)
	}
	if got := snap.Records[vlogPayloadSplitOuterLeaf]; got != 10 {
		t.Fatalf("outer-leaf split records=%d", got)
	}
}

func TestRecordLaneVlogPayloadSplitFromSummary_LargeMixedDoesNotOverflow(t *testing.T) {
	l := &lane{}
	maxInt := int(^uint(0) >> 1)
	stored := maxInt - 7
	split := vlogPayloadRecordSplit{
		Kind:                vlogPayloadKindMixed,
		OuterLeafRecords:    1,
		SingleValueRecords:  1,
		OuterLeafRawBytes:   maxInt - 11,
		SingleValueRawBytes: maxInt - 13,
	}

	recordLaneVlogPayloadSplitFromSummary(l, split, stored)

	snap := snapshotLaneVlogPayloadSplit(l)
	outerStored := snap.StoredBytes[vlogPayloadSplitOuterLeaf]
	singleStored := snap.StoredBytes[vlogPayloadSplitSingleValue]
	if outerStored > uint64(stored) {
		t.Fatalf("outer stored bytes overflowed: outer=%d stored=%d", outerStored, stored)
	}
	if outerStored+singleStored != uint64(stored) {
		t.Fatalf("stored split mismatch: outer=%d single=%d total=%d", outerStored, singleStored, stored)
	}
}

func TestRecordLaneVlogOuterLeafCodecObservation(t *testing.T) {
	l := &lane{}
	recordLaneVlogOuterLeafCodecObservation(l, vlogOuterLeafCodecLZ4, 40<<10, 10<<10)
	recordLaneVlogOuterLeafCodecObservation(l, vlogOuterLeafCodecNone, 8<<10, 8<<10)
	recordLaneVlogOuterLeafCodecObservation(l, vlogOuterLeafCodecMixed, 1024, 512)

	snap := snapshotLaneVlogOuterLeafCodec(l)
	if got := snap.RawBytes[vlogOuterLeafCodecLZ4]; got != 40<<10 {
		t.Fatalf("outer-leaf lz4 raw bytes=%d", got)
	}
	if got := snap.StoredBytes[vlogOuterLeafCodecNone]; got != 8<<10 {
		t.Fatalf("outer-leaf none stored bytes=%d", got)
	}
	if got := snap.Frames[vlogOuterLeafCodecMixed]; got != 1 {
		t.Fatalf("outer-leaf mixed frames=%d", got)
	}
}

func TestStats_ExposeVlogWriteModeBreakdown(t *testing.T) {
	dir := t.TempDir()
	backend := &mockBackendWithStats{MockBackend: NewMockBackend()}
	db, err := Open(dir, backend, Options{
		DisableWAL:  true,
		AllowUnsafe: true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	db.observeVlogWriteMode(&db.lanes[0], vlogWriteDict, valuelog.BlockCodecSnappy, 40<<10, 40<<10, 10<<10, false, 1000)
	db.observeVlogWriteMode(&db.lanes[0], vlogWriteBlock, valuelog.BlockCodecLZ4, 8<<10, 8<<10, 4<<10, false, 1000)
	recordLaneVlogPayloadKindObservation(&db.lanes[0], vlogPayloadKindOuterLeaf, 40<<10, 10<<10)
	recordLaneVlogPayloadKindObservation(&db.lanes[0], vlogPayloadKindSingleValue, 8<<10, 4<<10)
	recordLaneVlogPayloadSplitObservation(&db.lanes[0], vlogPayloadSplitOuterLeaf, 40<<10, 10<<10, 10)
	recordLaneVlogPayloadSplitObservation(&db.lanes[0], vlogPayloadSplitSingleValue, 8<<10, 4<<10, 20)
	recordLaneVlogOuterLeafCodecObservation(&db.lanes[0], vlogOuterLeafCodecLZ4, 40<<10, 10<<10)
	recordLaneVlogOuterLeafCodecObservation(&db.lanes[0], vlogOuterLeafCodecNone, 8<<10, 8<<10)

	stats := db.Stats()
	if got := stats["treedb.cache.vlog_write_mode.raw_bytes.dict"]; got != "40960" {
		t.Fatalf("dict raw bytes stat=%q", got)
	}
	if got := stats["treedb.cache.vlog_write_mode.stored_ratio.block"]; got != "0.500000" {
		t.Fatalf("block stored ratio stat=%q", got)
	}
	if got := stats["treedb.cache.vlog_write_mode.bucket.frames.dict.le_49152"]; got != "1" {
		t.Fatalf("dict bucket frames stat=%q", got)
	}
	if got := stats["treedb.cache.vlog_payload_kind.raw_bytes.outer_leaf"]; got != "40960" {
		t.Fatalf("outer-leaf raw bytes stat=%q", got)
	}
	if got := stats["treedb.cache.vlog_payload_kind.stored_ratio.single_value"]; got != "0.500000" {
		t.Fatalf("single-value stored ratio stat=%q", got)
	}
	if got := stats["treedb.cache.vlog_payload_split.raw_bytes.outer_leaf"]; got != "40960" {
		t.Fatalf("payload split outer-leaf raw bytes stat=%q", got)
	}
	if got := stats["treedb.cache.vlog_payload_split.stored_ratio.single_value"]; got != "0.500000" {
		t.Fatalf("payload split single-value stored ratio stat=%q", got)
	}
	if got := stats["treedb.cache.vlog_payload_split.records.single_value"]; got != "20" {
		t.Fatalf("payload split single-value records stat=%q", got)
	}
	if got := stats["treedb.cache.vlog_outer_leaf_codec.raw_bytes.lz4"]; got != "40960" {
		t.Fatalf("outer-leaf codec lz4 raw bytes stat=%q", got)
	}
	if got := stats["treedb.cache.vlog_outer_leaf_codec.stored_ratio.none"]; got != "1.000000" {
		t.Fatalf("outer-leaf codec none stored ratio stat=%q", got)
	}
}

func sumOuterLeafCodecFramesFromStats(t *testing.T, stats map[string]string) uint64 {
	t.Helper()
	var total uint64
	for k, v := range stats {
		if !strings.HasPrefix(k, "treedb.cache.vlog_outer_leaf_codec.frames.") {
			continue
		}
		n, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			t.Fatalf("parse %s=%q: %v", k, v, err)
		}
		total += n
	}
	return total
}

func TestStats_VlogOuterLeafCodecIncludesSplitLeafLogLanes(t *testing.T) {
	dir := t.TempDir()
	backend, err := backenddb.Open(backenddb.Options{
		Dir:                        dir,
		IndexOuterLeavesInValueLog: true,
		Durability:                 backenddb.DurabilityWALOffRelaxed,
	})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	db, err := Open(dir, backend, Options{
		IndexOuterLeavesInValueLog: true,
		DisableWAL:                 true,
		AllowUnsafe:                true,
		FlushThreshold:             64 << 10,
	})
	if err != nil {
		_ = backend.Close()
		t.Fatalf("open caching db: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	val := bytes.Repeat([]byte("outer-leaf-split-stats-"), 12)
	for i := 0; i < 600; i++ {
		key := []byte(fmt.Sprintf("k/%06d", i))
		if err := db.Set(key, val); err != nil {
			t.Fatalf("Set(%d): %v", i, err)
		}
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	stats := db.Stats()
	framesTotal := sumOuterLeafCodecFramesFromStats(t, stats)
	if framesTotal == 0 {
		t.Fatalf("expected treedb.cache.vlog_outer_leaf_codec.frames.* sum > 0 after split leaf_vlog flush, got 0")
	}

	// Verify nil-lane skipping and *lane pointer deduplication across db.lanes,
	// db.leafLogAppendLanesSnapshot(), and &db.leafLog.
	auxLane := &lane{id: leafLogLaneID}
	recordLaneVlogOuterLeafCodecObservation(&db.leafLog, vlogOuterLeafCodecLZ4, 16<<10, 4<<10)
	recordLaneVlogOuterLeafCodecObservation(auxLane, vlogOuterLeafCodecLZ4, 8<<10, 2<<10)
	recordLaneVlogOuterLeafCodecObservation(&db.lanes[0], vlogOuterLeafCodecLZ4, 4<<10, 1<<10)

	db.leafLogAppendMu.Lock()
	prevAppendLanes := db.leafLogAppendLanes
	db.leafLogAppendLanes = []*lane{&db.leafLog, nil, &db.leafLog, auxLane, nil, auxLane}
	db.publishLeafLogAppendLanesLocked()
	db.leafLogAppendMu.Unlock()
	t.Cleanup(func() {
		db.leafLogAppendMu.Lock()
		db.leafLogAppendLanes = prevAppendLanes
		db.publishLeafLogAppendLanesLocked()
		db.leafLogAppendMu.Unlock()
	})

	after := db.Stats()
	wantRaw := snapshotLaneVlogOuterLeafCodec(&db.leafLog).RawBytes[vlogOuterLeafCodecLZ4] +
		snapshotLaneVlogOuterLeafCodec(auxLane).RawBytes[vlogOuterLeafCodecLZ4]
	for i := range db.lanes {
		wantRaw += snapshotLaneVlogOuterLeafCodec(&db.lanes[i]).RawBytes[vlogOuterLeafCodecLZ4]
	}
	wantStored := snapshotLaneVlogOuterLeafCodec(&db.leafLog).StoredBytes[vlogOuterLeafCodecLZ4] +
		snapshotLaneVlogOuterLeafCodec(auxLane).StoredBytes[vlogOuterLeafCodecLZ4]
	for i := range db.lanes {
		wantStored += snapshotLaneVlogOuterLeafCodec(&db.lanes[i]).StoredBytes[vlogOuterLeafCodecLZ4]
	}
	wantFrames := snapshotLaneVlogOuterLeafCodec(&db.leafLog).Frames[vlogOuterLeafCodecLZ4] +
		snapshotLaneVlogOuterLeafCodec(auxLane).Frames[vlogOuterLeafCodecLZ4]
	for i := range db.lanes {
		wantFrames += snapshotLaneVlogOuterLeafCodec(&db.lanes[i]).Frames[vlogOuterLeafCodecLZ4]
	}

	if got := after["treedb.cache.vlog_outer_leaf_codec.raw_bytes.lz4"]; got != strconv.FormatUint(wantRaw, 10) {
		t.Fatalf("deduped lz4 raw_bytes=%q want %d", got, wantRaw)
	}
	if got := after["treedb.cache.vlog_outer_leaf_codec.stored_bytes.lz4"]; got != strconv.FormatUint(wantStored, 10) {
		t.Fatalf("deduped lz4 stored_bytes=%q want %d", got, wantStored)
	}
	if got := after["treedb.cache.vlog_outer_leaf_codec.frames.lz4"]; got != strconv.FormatUint(wantFrames, 10) {
		t.Fatalf("deduped lz4 frames=%q want %d", got, wantFrames)
	}
}

func TestChooseValueLogRawWriteK_ExternalCommandWAL(t *testing.T) {
	for _, tc := range []struct {
		name              string
		rawBypass, paused bool
	}{
		{"off", false, false}, {"auto raw bypass", true, false}, {"paused", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := &DB{disableJournal: true, externalCommandWAL: true, forceValueLogPointers: true, valueLogBlockTargetBytes: 4096}
			if got := db.chooseValueLogRawWriteK(&lane{}, 32, 4096, tc.rawBypass, tc.paused); got != 1 {
				t.Fatalf("external command-WAL raw K=%d, want 1", got)
			}
		})
	}
}

func TestChooseValueLogLeafBlockCodec_HonorsZSTDAndAutoPolicy(t *testing.T) {
	db := &DB{
		valueLogCompressionMode:    uint8(vlogCompressionBlock),
		valueLogAutoPolicy:         uint8(vlogAutoBalanced),
		valueLogBlockCodec:         valuelog.BlockCodecZSTD,
		indexOuterLeavesInValueLog: true,
	}
	db.leafLog = lane{id: leafLogLaneID}

	// Block ZSTD downgrades live outer-leaf writes to MinLZ by default without
	// AllowOuterLeafZSTD opt-in, and falls back to LZ4 when HotLeafBlockCodecMinLZ is false.
	if got, ok := db.preferLeafPageBlockCodec(&db.leafLog, 4096, valuelog.BlockCodecZSTD); !ok || got != valuelog.BlockCodecMinLZ {
		t.Fatalf("block zstd without opt-in: codec=%v ok=%t want (minlz, true)", got, ok)
	}
	db.valueLogLeafHotMinLZDisabled = true
	if got, ok := db.preferLeafPageBlockCodec(&db.leafLog, 4096, valuelog.BlockCodecZSTD); !ok || got != valuelog.BlockCodecLZ4 {
		t.Fatalf("block zstd without opt-in (hot MinLZ disabled): codec=%v ok=%t want (lz4, true)", got, ok)
	}
	db.valueLogLeafHotMinLZDisabled = false

	// With AllowOuterLeafZSTD opt-in, ZSTD is preserved for block and dict modes.
	db.valueLogAllowOuterLeafZSTD = true
	if got, ok := db.preferLeafPageBlockCodec(&db.leafLog, 4096, valuelog.BlockCodecZSTD); ok || got != valuelog.BlockCodecZSTD {
		t.Fatalf("with opt-in block: codec=%v ok=%t want (zstd, false)", got, ok)
	}
	db.valueLogCompressionMode = uint8(vlogCompressionDict)
	if !db.valueLogDictAllowOuterLeaf() {
		t.Fatalf("with opt-in dict: valueLogDictAllowOuterLeaf()=false want true")
	}
	// Auto/balanced selects ZSTD for default Snappy candidate, while preserving explicit LZ4.
	db.valueLogCompressionMode = uint8(vlogCompressionAuto)
	if got, ok := db.preferLeafPageBlockCodec(&db.leafLog, 4096, valuelog.BlockCodecSnappy); !ok || got != valuelog.BlockCodecZSTD {
		t.Fatalf("auto/snappy: codec=%v ok=%t want (zstd, true)", got, ok)
	}
	if got, ok := db.preferLeafPageBlockCodec(&db.leafLog, 4096, valuelog.BlockCodecLZ4); ok || got != valuelog.BlockCodecLZ4 {
		t.Fatalf("auto/lz4: codec=%v ok=%t want (lz4, false)", got, ok)
	}
}

func TestVlogCompressionSelector_AutoIncludesAndSelectsMinLZ(t *testing.T) {
	s := newVlogCompressionSelector(vlogAutoBalanced, 0, 0)
	setFreshSelectorCalibrator(s)
	s.dwellBytes = 0
	s.exploreBytes = 0
	s.exploreRemaining = 0
	s.metrics[vlogAutoCandidateOff] = vlogCandidateMetrics{ratio: 1.0, throughput: 1.0, samples: 16}
	s.metrics[vlogAutoCandidateBlockSnappy] = vlogCandidateMetrics{ratio: 0.40, throughput: 1.10, samples: 16}
	s.metrics[vlogAutoCandidateBlockLZ4] = vlogCandidateMetrics{ratio: 0.36, throughput: 1.15, samples: 16}
	s.metrics[vlogAutoCandidateBlockZSTD] = vlogCandidateMetrics{ratio: 0.21, throughput: 0.50, samples: 16}
	s.metrics[vlogAutoCandidateBlockMinLZ] = vlogCandidateMetrics{ratio: 0.22, throughput: 1.35, samples: 16}

	mode, codec, probe := s.choose(false, 64<<10, 64<<10)
	if probe {
		t.Fatalf("unexpected probe when exploreBytes=0")
	}
	if mode != vlogWriteBlock || codec != valuelog.BlockCodecMinLZ {
		t.Fatalf("expected auto selector to pick BlockCodecMinLZ on Pareto win, got mode=%v codec=%v", mode, codec)
	}
}

func setFreshSelectorCalibrator(s *vlogCompressionSelector) {
	intent := s.effectiveIntent()
	intent.Calibrator = compresspolicy.NewCalibrator(compresspolicy.CalibrationLiveEWMA)
	s.setIntent(intent)
}

func TestVlogCompressionSelector_MinLZAdaptive16KiBDictCutoff(t *testing.T) {
	s := newVlogCompressionSelector(vlogAutoSize, 0, 0)
	setFreshSelectorCalibrator(s)
	s.dwellBytes = 0
	s.exploreBytes = 0
	s.exploreRemaining = 0
	s.metrics[vlogAutoCandidateOff] = vlogCandidateMetrics{ratio: 1.0, throughput: 1.0, samples: 8}
	s.metrics[vlogAutoCandidateDict] = vlogCandidateMetrics{ratio: 0.10, throughput: 1.05, samples: 8}
	s.metrics[vlogAutoCandidateBlockSnappy] = vlogCandidateMetrics{ratio: 0.45, throughput: 0.90, samples: 16}
	s.metrics[vlogAutoCandidateBlockLZ4] = vlogCandidateMetrics{ratio: 0.40, throughput: 0.95, samples: 8}
	s.metrics[vlogAutoCandidateBlockZSTD] = vlogCandidateMetrics{ratio: 0.25, throughput: 0.50, samples: 8}
	// MinLZ within 5% ratio of dict at higher throughput.
	s.metrics[vlogAutoCandidateBlockMinLZ] = vlogCandidateMetrics{ratio: 0.104, throughput: 1.10, samples: 8}

	// Above 16 KiB under vlogAutoSize (ObjectiveNetBytesCold), CompeteCandidates
	// picks the strictly smaller net-bytes winner (dict at 0.10 vs MinLZ 0.104).
	if mode, _, _ := s.choose(true, 64<<10, 64<<10); mode != vlogWriteDict {
		t.Fatalf("expected ObjectiveNetBytesCold (vlogAutoSize) to choose smaller dict (0.10 vs 0.104), got mode=%v", mode)
	}
	// Under vlogAutoBalanced (hot decode+encode aware), fast MinLZ beats dict
	// when MinLZ is within 4% ratio at higher throughput.
	sBal := newVlogCompressionSelector(vlogAutoBalanced, 0, 0)
	setFreshSelectorCalibrator(sBal)
	sBal.dwellBytes = 0
	sBal.exploreBytes = 0
	sBal.exploreRemaining = 0
	sBal.metrics = s.metrics
	if mode, codec, _ := sBal.choose(true, 64<<10, 64<<10); mode != vlogWriteBlock || codec != valuelog.BlockCodecMinLZ {
		t.Fatalf("expected vlogAutoBalanced to choose MinLZ over dict when within 4%% ratio at higher throughput, got mode=%v codec=%v", mode, codec)
	}

	// When dict ratio beats MinLZ materially, CompeteCandidates selects dict.
	s.metrics[vlogAutoCandidateDict] = vlogCandidateMetrics{ratio: 0.05, throughput: 1.12, samples: 8}
	s.metrics[vlogAutoCandidateBlockMinLZ] = vlogCandidateMetrics{ratio: 0.20, throughput: 1.10, samples: 8}
	if mode, _, _ := s.choose(true, 64<<10, 64<<10); mode != vlogWriteDict {
		t.Fatalf("expected dict selection when dict ratio is far better, got mode=%v", mode)
	}
}

func TestVlogAutoSelectorMinLZVsZSTDParetoGate_PreferredCandidate(t *testing.T) {
	cases := []struct {
		name      string
		policy    vlogAutoPolicy
		minlzRat  float64
		zstdRat   float64
		wantCodec vlogAutoCandidate
	}{
		// 2.7% ZSTD savings over MinLZ (1B Bluesky retained JSON profile): MinLZ wins under all policies (<3%).
		{name: "balanced_2p7pct_prefers_minlz", policy: vlogAutoBalanced, minlzRat: 0.220, zstdRat: 0.214, wantCodec: vlogAutoCandidateBlockMinLZ},
		{name: "throughput_2p7pct_prefers_minlz", policy: vlogAutoThroughput, minlzRat: 0.220, zstdRat: 0.214, wantCodec: vlogAutoCandidateBlockMinLZ},
		// CP5 (#1177, 81ec877e): preferredCandidate now delegates to CompeteCandidates
		// using continuous utility + calibrated registry.go priors instead of the
		// retired 3%/10%/25% shouldPreferMinLZOverZSTD gate.
		{name: "size_2p7pct_prefers_minlz", policy: vlogAutoSize, minlzRat: 0.220, zstdRat: 0.214, wantCodec: vlogAutoCandidateBlockZSTD},
		// 5% ZSTD savings over MinLZ: Size upgrades to ZSTD (>=3%), Balanced/Throughput keep MinLZ.
		{name: "balanced_5pct_prefers_minlz", policy: vlogAutoBalanced, minlzRat: 0.220, zstdRat: 0.209, wantCodec: vlogAutoCandidateBlockMinLZ},
		{name: "throughput_5pct_prefers_minlz", policy: vlogAutoThroughput, minlzRat: 0.220, zstdRat: 0.209, wantCodec: vlogAutoCandidateBlockMinLZ},
		{name: "size_5pct_prefers_zstd", policy: vlogAutoSize, minlzRat: 0.220, zstdRat: 0.209, wantCodec: vlogAutoCandidateBlockZSTD},
		// 12% ZSTD savings over MinLZ: Balanced & Size upgrade to ZSTD, Throughput
		// picks LZ4 (lowest calibrated decode prior: 250 ns/KiB vs MinLZ 1200 ns/KiB).
		{name: "balanced_12pct_prefers_zstd", policy: vlogAutoBalanced, minlzRat: 0.250, zstdRat: 0.220, wantCodec: vlogAutoCandidateBlockZSTD},
		{name: "throughput_12pct_prefers_minlz", policy: vlogAutoThroughput, minlzRat: 0.250, zstdRat: 0.220, wantCodec: vlogAutoCandidateBlockLZ4},
		{name: "size_12pct_prefers_zstd", policy: vlogAutoSize, minlzRat: 0.250, zstdRat: 0.220, wantCodec: vlogAutoCandidateBlockZSTD},
		// 30% ZSTD savings over MinLZ: Balanced & Size pick ZSTD; Throughput forbids
		// ZSTD at Gen0 and selects LZ4 on calibrated decode cost.
		{name: "balanced_30pct_prefers_zstd", policy: vlogAutoBalanced, minlzRat: 0.300, zstdRat: 0.210, wantCodec: vlogAutoCandidateBlockZSTD},
		{name: "throughput_30pct_prefers_zstd", policy: vlogAutoThroughput, minlzRat: 0.300, zstdRat: 0.210, wantCodec: vlogAutoCandidateBlockLZ4},
		{name: "size_30pct_prefers_zstd", policy: vlogAutoSize, minlzRat: 0.300, zstdRat: 0.210, wantCodec: vlogAutoCandidateBlockZSTD},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := newVlogCompressionSelector(tc.policy, 0, 0)
			setFreshSelectorCalibrator(s)
			s.metrics[vlogAutoCandidateOff] = vlogCandidateMetrics{ratio: 1.0, throughput: 1.0, samples: 16}
			s.metrics[vlogAutoCandidateBlockSnappy] = vlogCandidateMetrics{ratio: 0.45, throughput: 0.90, samples: 16}
			s.metrics[vlogAutoCandidateBlockLZ4] = vlogCandidateMetrics{ratio: 0.40, throughput: 0.90, samples: 16}
			// Give ZSTD slightly higher synthetic throughput so candidateScore picks ZSTD first,
			// exercising the Pareto gate directly.
			s.metrics[vlogAutoCandidateBlockZSTD] = vlogCandidateMetrics{ratio: tc.zstdRat, throughput: 1.15, samples: 16}
			s.metrics[vlogAutoCandidateBlockMinLZ] = vlogCandidateMetrics{ratio: tc.minlzRat, throughput: 1.05, samples: 16}

			got := s.preferredCandidate(false)
			if got != tc.wantCodec {
				t.Fatalf("preferredCandidate(policy=%v, minlz=%.3f, zstd=%.3f) = %v, want %v", tc.policy, tc.minlzRat, tc.zstdRat, got, tc.wantCodec)
			}
		})
	}
}

func TestVlogAutoSelectorMinLZVsZSTDParetoGate_ForcedFallbackAndInsufficientSamples(t *testing.T) {
	// Under CompeteCandidates, MinLZ wins over ZSTD when the ratio gap is
	// small (~3.5%) under balanced durability-aware hot scoring.
	s := newVlogCompressionSelector(vlogAutoBalanced, 0, 0)
	setFreshSelectorCalibrator(s)
	s.metrics[vlogAutoCandidateOff] = vlogCandidateMetrics{ratio: 1.0, throughput: 1.0, samples: 16}
	s.metrics[vlogAutoCandidateBlockZSTD] = vlogCandidateMetrics{ratio: 0.83, throughput: 1.05, samples: 8}
	s.metrics[vlogAutoCandidateBlockMinLZ] = vlogCandidateMetrics{ratio: 0.86, throughput: 1.05, samples: 8}
	// CP5 (#1177, 81ec877e): under CompeteCandidates, when net stored bytes
	// including frame header overhead exceed raw bytes (16432 > 16384 at ratio
	// 0.83/0.86 with calibrated decode cost), Off/raw legitimately wins.
	if got := s.preferredCandidate(false); got != vlogAutoCandidateOff {
		t.Fatalf("preferredCandidate expected Off under balanced utility when compression cost outweighs 0.83/0.86 ratio, got %v", got)
	}
}

func TestVlogCompressionSelector_RespectsDeterministicPriorsAndIntentCalibrator(t *testing.T) {
	// Poison a private calibrator to make MinLZ decode absurdly cheap and LZ4
	// absurdly expensive, then confirm competeGen0Locked and unprobedPriorScore
	// honor intent.Calibrator and ignore live EWMA under CalibrationDeterministicPriors.
	poisoned := compresspolicy.NewCalibrator(compresspolicy.CalibrationLiveEWMA)
	poisoned.ObserveDecode(compresspolicy.CandidateID{Codec: valuelog.BlockCodecMinLZ}, 16<<10, 16)
	poisoned.ObserveDecode(compresspolicy.CandidateID{Codec: valuelog.BlockCodecLZ4}, 16<<10, 16<<20)
	poisoned.ObserveDecode(compresspolicy.CandidateID{Codec: valuelog.BlockCodecZSTD}, 16<<10, 16<<20)

	setup := func(mode compresspolicy.CalibrationMode, cal *compresspolicy.Calibrator) *vlogCompressionSelector {
		s := newVlogCompressionSelector(vlogAutoThroughput, 0, 0)
		intent := s.effectiveIntent()
		intent.CalibrationMode = mode
		intent.Calibrator = cal
		s.setIntent(intent)
		s.metrics[vlogAutoCandidateOff] = vlogCandidateMetrics{ratio: 1.0, throughput: 1.0, samples: 16}
		s.metrics[vlogAutoCandidateBlockLZ4] = vlogCandidateMetrics{ratio: 0.40, throughput: 0.90, samples: 16}
		s.metrics[vlogAutoCandidateBlockZSTD] = vlogCandidateMetrics{ratio: 0.21, throughput: 1.15, samples: 16}
		s.metrics[vlogAutoCandidateBlockMinLZ] = vlogCandidateMetrics{ratio: 0.30, throughput: 1.05, samples: 16}
		return s
	}

	// Deterministic mode ignores the poisoned calibrator and is invariant across calibrators.
	// Live mode honors intent.Calibrator and switches to MinLZ.
	fresh := compresspolicy.NewCalibrator(compresspolicy.CalibrationLiveEWMA)
	detPoisoned := setup(compresspolicy.CalibrationDeterministicPriors, poisoned).preferredCandidate(false)
	detFresh := setup(compresspolicy.CalibrationDeterministicPriors, fresh).preferredCandidate(false)
	if detPoisoned != detFresh {
		t.Fatalf("deterministic mode varied with calibrator: poisoned=%v fresh=%v", detPoisoned, detFresh)
	}
	if got := setup(compresspolicy.CalibrationLiveEWMA, poisoned).preferredCandidate(false); got != vlogAutoCandidateBlockMinLZ {
		t.Fatalf("live mode ignored intent.Calibrator: got %v, want %v", got, vlogAutoCandidateBlockMinLZ)
	}

	// Also exercise unprobedPriorScore via preferredProbeCandidateForPayload
	// with multiple eligible zero-sample codecs.
	poisonedProbe := compresspolicy.NewCalibrator(compresspolicy.CalibrationLiveEWMA)
	poisonedProbe.ObserveDecode(compresspolicy.CandidateID{Codec: valuelog.BlockCodecMinLZ}, 16<<10, 16)
	poisonedProbe.ObserveDecode(compresspolicy.CandidateID{Codec: valuelog.BlockCodecSnappy}, 16<<10, 16<<20)
	poisonedProbe.ObserveDecode(compresspolicy.CandidateID{Codec: valuelog.BlockCodecLZ4}, 16<<10, 16<<20)
	poisonedProbe.ObserveDecode(compresspolicy.CandidateID{Codec: valuelog.BlockCodecZSTD}, 16<<10, 16<<20)
	setupProbe := func(mode compresspolicy.CalibrationMode, cal *compresspolicy.Calibrator) *vlogCompressionSelector {
		s := newVlogCompressionSelector(vlogAutoThroughput, 0, 0)
		intent := s.effectiveIntent()
		intent.CalibrationMode = mode
		intent.Calibrator = cal
		s.setIntent(intent)
		// Leave Snappy, LZ4, and MinLZ unprobed (samples=0).
		return s
	}
	detProbePoisoned := setupProbe(compresspolicy.CalibrationDeterministicPriors, poisonedProbe).preferredProbeCandidateForPayload(false, 16<<10, 16<<10)
	detProbeFresh := setupProbe(compresspolicy.CalibrationDeterministicPriors, fresh).preferredProbeCandidateForPayload(false, 16<<10, 16<<10)
	if detProbePoisoned != detProbeFresh {
		t.Fatalf("deterministic probe mode varied with calibrator: poisoned=%v fresh=%v", detProbePoisoned, detProbeFresh)
	}
	liveProbeFresh := setupProbe(compresspolicy.CalibrationLiveEWMA, fresh).preferredProbeCandidateForPayload(false, 16<<10, 16<<10)
	liveProbePoisoned := setupProbe(compresspolicy.CalibrationLiveEWMA, poisonedProbe).preferredProbeCandidateForPayload(false, 16<<10, 16<<10)
	if liveProbePoisoned != vlogAutoCandidateBlockMinLZ {
		t.Fatalf("live probe mode ignored intent.Calibrator: got %v (fresh=%v), want %v", liveProbePoisoned, liveProbeFresh, vlogAutoCandidateBlockMinLZ)
	}
	if liveProbePoisoned == liveProbeFresh {
		t.Fatalf("expected poisoned probe calibrator to change live winner, both got %v", liveProbePoisoned)
	}
}

func TestVlogAutoSelectorMinLZVsZSTDParetoGate_LargePayloadAndRetainedStorageFirst(t *testing.T) {
	cases := []struct {
		name      string
		policy    vlogAutoPolicy
		minlzByte int
		zstdByte  int
		wantCodec valuelog.BlockCodec
	}{
		{name: "balanced_2p7pct_prefers_minlz", policy: vlogAutoBalanced, minlzByte: 884, zstdByte: 860, wantCodec: valuelog.BlockCodecMinLZ},
		{name: "size_2p7pct_prefers_minlz", policy: vlogAutoSize, minlzByte: 884, zstdByte: 860, wantCodec: valuelog.BlockCodecMinLZ},
		{name: "balanced_5pct_prefers_minlz", policy: vlogAutoBalanced, minlzByte: 1000, zstdByte: 950, wantCodec: valuelog.BlockCodecMinLZ},
		{name: "size_5pct_prefers_zstd", policy: vlogAutoSize, minlzByte: 1000, zstdByte: 950, wantCodec: valuelog.BlockCodecZSTD},
		{name: "balanced_12pct_prefers_zstd", policy: vlogAutoBalanced, minlzByte: 1000, zstdByte: 880, wantCodec: valuelog.BlockCodecZSTD},
		{name: "throughput_12pct_prefers_minlz", policy: vlogAutoThroughput, minlzByte: 1000, zstdByte: 880, wantCodec: valuelog.BlockCodecMinLZ},
		{name: "throughput_30pct_prefers_zstd", policy: vlogAutoThroughput, minlzByte: 1000, zstdByte: 700, wantCodec: valuelog.BlockCodecZSTD},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			l := &lane{vlogCompressionSelector: newVlogCompressionSelector(tc.policy, 0, 0)}
			setFreshSelectorCalibrator(l.vlogCompressionSelector)
			for i := 0; i < largePayloadBlockCodecMinSamples; i++ {
				observeLaneVlogBlockRatio(l, valuelog.BlockCodecSnappy, 4096, 1800)
				observeLaneVlogBlockRatio(l, valuelog.BlockCodecLZ4, 4096, 1600)
				observeLaneVlogBlockRatio(l, valuelog.BlockCodecMinLZ, 4096, tc.minlzByte)
				observeLaneVlogBlockRatio(l, valuelog.BlockCodecZSTD, 4096, tc.zstdByte)
			}
			gotObs, ok := chooseLargePayloadNoDictBlockCodecObservedForPolicy(l, valuelog.BlockCodecSnappy, tc.policy)
			if !ok || gotObs != tc.wantCodec {
				t.Fatalf("chooseLargePayloadNoDictBlockCodecObservedForPolicy=%v (ok=%t), want %v", gotObs, ok, tc.wantCodec)
			}
		})
	}
}

func TestVlogAutoSelectorMinLZVsZSTDParetoGate_ChooseSwitchesAwayFromCurrentZSTD(t *testing.T) {
	s := newVlogCompressionSelector(vlogAutoBalanced, 0, 0)
	setFreshSelectorCalibrator(s)
	s.dwellBytes = 4 << 10
	s.exploreBytes = 0
	s.exploreRemaining = 0
	// Selector already settled on ZSTD before MinLZ accumulated >= 4 samples.
	s.currentCandidate = vlogAutoCandidateBlockZSTD
	s.modeBytes = 0
	s.metrics[vlogAutoCandidateOff] = vlogCandidateMetrics{ratio: 1.0, throughput: 1.0, samples: 16}
	s.metrics[vlogAutoCandidateBlockSnappy] = vlogCandidateMetrics{ratio: 0.45, throughput: 0.90, samples: 16}
	s.metrics[vlogAutoCandidateBlockLZ4] = vlogCandidateMetrics{ratio: 0.40, throughput: 0.90, samples: 16}
	// ZSTD has higher raw candidateScore (0.214 vs 0.220 = 2.7% savings, higher throughput),
	// so only the Pareto gate should switch away from ZSTD to MinLZ once dwellBytes is met.
	s.metrics[vlogAutoCandidateBlockZSTD] = vlogCandidateMetrics{ratio: 0.214, throughput: 1.15, samples: 16}
	s.metrics[vlogAutoCandidateBlockMinLZ] = vlogCandidateMetrics{ratio: 0.220, throughput: 1.05, samples: 16}

	// Below dwellBytes: stay on current ZSTD.
	mode, codec, probe := s.choose(false, 2<<10, 2<<10)
	if probe || mode != vlogWriteBlock || codec != valuelog.BlockCodecZSTD {
		t.Fatalf("before dwellBytes expected current ZSTD, got mode=%v codec=%v probe=%t", mode, codec, probe)
	}

	// Reaching dwellBytes: choose() must switch from ZSTD to MinLZ via Pareto gate.
	mode, codec, probe = s.choose(false, 2<<10, 2<<10)
	if probe || mode != vlogWriteBlock || codec != valuelog.BlockCodecMinLZ {
		t.Fatalf("after dwellBytes expected switch ZSTD->MinLZ, got mode=%v codec=%v probe=%t", mode, codec, probe)
	}
	if s.currentCandidate != vlogAutoCandidateBlockMinLZ {
		t.Fatalf("expected currentCandidate=MinLZ after switch, got %v", s.currentCandidate)
	}
}

func TestVlogAutoSelectorMinLZVsZSTDParetoGate_ReranksSuperiorNonZSTDCodec(t *testing.T) {
	// When ZSTD fails the Pareto gate against MinLZ, all remaining eligible
	// codecs must be re-ranked so a superior codec (here LZ4: smaller and faster
	// than MinLZ) wins instead of selecting dominated MinLZ.
	s := newVlogCompressionSelector(vlogAutoBalanced, 0, 0)
	setFreshSelectorCalibrator(s)
	s.dwellBytes = 4 << 10
	s.exploreBytes = 0
	s.exploreRemaining = 0
	s.currentCandidate = vlogAutoCandidateBlockZSTD
	s.modeBytes = 4 << 10
	s.metrics[vlogAutoCandidateOff] = vlogCandidateMetrics{ratio: 1.0, throughput: 1.0, samples: 16}
	s.metrics[vlogAutoCandidateBlockSnappy] = vlogCandidateMetrics{ratio: 0.45, throughput: 0.90, samples: 16}
	s.metrics[vlogAutoCandidateBlockZSTD] = vlogCandidateMetrics{ratio: 0.095, throughput: 1.60, samples: 16}
	s.metrics[vlogAutoCandidateBlockLZ4] = vlogCandidateMetrics{ratio: 0.098, throughput: 1.30, samples: 16}
	s.metrics[vlogAutoCandidateBlockMinLZ] = vlogCandidateMetrics{ratio: 0.100, throughput: 1.05, samples: 16}

	if got := s.preferredCandidate(false); got != vlogAutoCandidateBlockLZ4 {
		t.Fatalf("preferredCandidate = %v, want LZ4 (superior to MinLZ when ZSTD excluded)", got)
	}
	mode, codec, probe := s.choose(false, 2<<10, 2<<10)
	if probe || mode != vlogWriteBlock || codec != valuelog.BlockCodecLZ4 {
		t.Fatalf("choose() switching away from ZSTD = (mode=%v, codec=%v, probe=%t), want LZ4", mode, codec, probe)
	}
	if s.currentCandidate != vlogAutoCandidateBlockLZ4 {
		t.Fatalf("expected currentCandidate=LZ4 after switch, got %v", s.currentCandidate)
	}

	// Same dominance check in chooseLargePayloadNoDictBlockCodecObservedForPolicy.
	l := &lane{vlogCompressionSelector: newVlogCompressionSelector(vlogAutoBalanced, 0, 0)}
	for i := 0; i < largePayloadBlockCodecMinSamples; i++ {
		observeLaneVlogBlockRatio(l, valuelog.BlockCodecSnappy, 4096, 1800)
		observeLaneVlogBlockRatio(l, valuelog.BlockCodecZSTD, 4096, 950)
		observeLaneVlogBlockRatio(l, valuelog.BlockCodecLZ4, 4096, 980)
		observeLaneVlogBlockRatio(l, valuelog.BlockCodecMinLZ, 4096, 1000)
	}
	if got, ok := chooseLargePayloadNoDictBlockCodecObservedForPolicy(l, valuelog.BlockCodecSnappy, vlogAutoBalanced); !ok || got != valuelog.BlockCodecLZ4 {
		t.Fatalf("chooseLargePayloadNoDictBlockCodecObservedForPolicy = %v (ok=%t), want LZ4", got, ok)
	}
}
