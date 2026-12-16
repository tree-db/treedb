package compresspolicy

import (
	"testing"

	"treedb.dev/internal/valuelog"
)

func TestSelectGen0Candidate_UnmeasuredOffNormalizesToFastestCandidate(t *testing.T) {
	// Real CPU encode rates below 1.0 GB/s (e.g. MinLZ 0.45 GB/s, ZSTD 0.18 GB/s)
	// with unmeasured Off (Samples == 0) must NOT be falsely rejected by a
	// synthetic 1.01 GB/s throughput gate.
	intent := Intent{
		Goal:       GoalBalanced,
		Tier:       TierGen0HotValue,
		Durability: DurabilityRelaxed,
	}
	cands := []Gen0CandidateStats{
		{Codec: valuelog.BlockCodecMinLZ, Ratio: 0.25, ThroughputBytesPerNs: 0.45, Samples: 8},
		{Codec: valuelog.BlockCodecZSTD, Ratio: 0.24, ThroughputBytesPerNs: 0.18, Samples: 8},
	}

	sel := SelectGen0Candidate(intent, Gen0CandidateStats{}, cands)
	if sel.BypassToOff {
		t.Fatalf("unexpected BypassToOff for compressible candidates: %+v", sel)
	}
	if sel.Selected.Codec != valuelog.BlockCodecMinLZ || sel.SelectedIndex != 0 {
		t.Fatalf("selected=%+v (idx=%d), want MinLZ (idx=0)", sel.Selected, sel.SelectedIndex)
	}
	if sel.BaselineThroughputBytesPerNs != 0.45 {
		t.Fatalf("baseline=%.3f want 0.450 (fastest observed candidate)", sel.BaselineThroughputBytesPerNs)
	}
	if !sel.ZSTDDominatedByMinLZ {
		t.Fatalf("expected ZSTD (4%% extra savings < 10%%) to be dominated by MinLZ")
	}
}

func TestSelectGen0Candidate_RealMeasuredOffBaselineAndDurabilityWeights(t *testing.T) {
	off := Gen0CandidateStats{
		Codec:                valuelog.BlockCodecNone,
		Ratio:                1.0,
		ThroughputBytesPerNs: 2.0, // real measured 2.0 GB/s raw write
		Samples:              8,
	}

	// ZSTD saves 25% extra bytes over MinLZ (0.30 vs 0.40) at 0.35 GB/s vs MinLZ 0.90 GB/s.
	cands := []Gen0CandidateStats{
		{Codec: valuelog.BlockCodecMinLZ, Ratio: 0.40, ThroughputBytesPerNs: 0.90, Samples: 8},
		{Codec: valuelog.BlockCodecZSTD, Ratio: 0.30, ThroughputBytesPerNs: 0.35, Samples: 8},
	}

	// Under DurabilityStrictFsync, byte savings dominate NVMe fdatasync latency -> ZSTD wins.
	strictSel := SelectGen0Candidate(Intent{
		Goal:       GoalBalanced,
		Tier:       TierGen0HotValue,
		Durability: DurabilityStrictFsync,
	}, off, cands)
	if strictSel.Selected.Codec != valuelog.BlockCodecZSTD {
		t.Fatalf("DurabilityStrictFsync selected=%v want ZSTD (sel=%+v)", strictSel.Selected.Codec, strictSel)
	}
	if strictSel.BaselineThroughputBytesPerNs != 2.0 {
		t.Fatalf("DurabilityStrictFsync baseline=%.2f want 2.0", strictSel.BaselineThroughputBytesPerNs)
	}

	// Under DurabilityNoFsync, ZSTD (0.35 GB/s) fails the no-fsync throughput gate
	// (< 0.50 * MinLZ 0.90 GB/s) and throughput weighting -> MinLZ wins.
	noFsyncSel := SelectGen0Candidate(Intent{
		Goal:       GoalBalanced,
		Tier:       TierGen0HotValue,
		Durability: DurabilityNoFsync,
	}, off, cands)
	if noFsyncSel.Selected.Codec != valuelog.BlockCodecMinLZ {
		t.Fatalf("DurabilityNoFsync selected=%v want MinLZ (sel=%+v)", noFsyncSel.Selected.Codec, noFsyncSel)
	}
	if !noFsyncSel.ZSTDDominatedByMinLZ {
		t.Fatalf("DurabilityNoFsync expected ZSTD dominated when below no-fsync throughput gate")
	}

	// Even under DurabilityStrictFsync, if ZSTD only saves 5% over MinLZ (< 10%
	// GoalBalanced threshold), MinLZ wins the Pareto gate.
	narrowCands := []Gen0CandidateStats{
		{Codec: valuelog.BlockCodecMinLZ, Ratio: 0.40, ThroughputBytesPerNs: 0.90, Samples: 8},
		{Codec: valuelog.BlockCodecZSTD, Ratio: 0.38, ThroughputBytesPerNs: 0.35, Samples: 8},
	}
	narrowSel := SelectGen0Candidate(Intent{
		Goal:       GoalBalanced,
		Tier:       TierGen0HotValue,
		Durability: DurabilityStrictFsync,
	}, off, narrowCands)
	if narrowSel.Selected.Codec != valuelog.BlockCodecMinLZ || !narrowSel.ZSTDDominatedByMinLZ {
		t.Fatalf("DurabilityStrictFsync narrow margin selected=%v dominated=%t, want MinLZ dominated=true",
			narrowSel.Selected.Codec, narrowSel.ZSTDDominatedByMinLZ)
	}
}

func TestSelectGen0Candidate_IncompressibleFastBypass(t *testing.T) {
	intent := Intent{
		Goal:       GoalBalanced,
		Tier:       TierGen0HotValue,
		Durability: DurabilityStrictFsync,
	}
	incompCands := []Gen0CandidateStats{
		{Codec: valuelog.BlockCodecMinLZ, Ratio: 0.99, ThroughputBytesPerNs: 0.80, Samples: 4},
		{Codec: valuelog.BlockCodecZSTD, Ratio: 0.97, ThroughputBytesPerNs: 0.25, Samples: 4},
	}
	sel := SelectGen0Candidate(intent, Gen0CandidateStats{}, incompCands)
	if !sel.BypassToOff || !sel.Selected.IsOff() || sel.SelectedIndex != -1 {
		t.Fatalf("incompressible ratio>=0.96 expected BypassToOff, got %+v", sel)
	}
	if sel.HoldBytes != Gen0DefaultHoldBytes || sel.ProbeBytes != Gen0DefaultProbeBytes {
		t.Fatalf("hold/probe=(%d,%d) want (%d,%d)", sel.HoldBytes, sel.ProbeBytes, Gen0DefaultHoldBytes, Gen0DefaultProbeBytes)
	}

	// Single outlier incompressible sample (Samples == 1, streak < 2) must NOT
	// trigger 64 MiB fast-bypass holdoff prematurely.
	singleOutlier := SelectGen0CandidateWithStreak(intent, Gen0CandidateStats{}, []Gen0CandidateStats{
		{Codec: valuelog.BlockCodecMinLZ, Ratio: 0.99, ThroughputBytesPerNs: 0.80, Samples: 1},
	}, 1)
	if singleOutlier.BypassToOff {
		t.Fatalf("single outlier sample (samples=1, streak=1) must not trigger BypassToOff: %+v", singleOutlier)
	}

	// Streak >= 2 triggers fast-bypass even before all candidates have samples.
	streakSel := SelectGen0CandidateWithStreak(intent, Gen0CandidateStats{}, []Gen0CandidateStats{
		{Codec: valuelog.BlockCodecMinLZ, Ratio: 0.80, ThroughputBytesPerNs: 0.80, Samples: 1},
	}, 2)
	if !streakSel.BypassToOff || !streakSel.Selected.IsOff() {
		t.Fatalf("streak=2 expected BypassToOff, got %+v", streakSel)
	}

	// GoalStorageDense uses shorter hold/probe cadence so recovery is probed sooner.
	denseSel := SelectGen0Candidate(Intent{
		Goal:       GoalStorageDense,
		Tier:       TierGen0HotValue,
		Durability: DurabilityStrictFsync,
	}, Gen0CandidateStats{}, incompCands)
	if !denseSel.BypassToOff || denseSel.HoldBytes != Gen0DenseHoldBytes || denseSel.ProbeBytes != Gen0DenseProbeBytes {
		t.Fatalf("dense incompressible expected shorter hold/probe=(%d,%d), got %+v", Gen0DenseHoldBytes, Gen0DenseProbeBytes, denseSel)
	}
}

func TestSelectGen0Candidate_LeafAndGoalGuards(t *testing.T) {
	cands := []Gen0CandidateStats{
		{Codec: valuelog.BlockCodecLZ4, Ratio: 0.45, ThroughputBytesPerNs: 0.95, Samples: 8},
		{Codec: valuelog.BlockCodecMinLZ, Ratio: 0.35, ThroughputBytesPerNs: 0.90, Samples: 8},
		{Codec: valuelog.BlockCodecZSTD, Ratio: 0.20, ThroughputBytesPerNs: 0.60, Samples: 8},
		{Codec: valuelog.BlockCodecZSTD, IsDict: true, Ratio: 0.12, ThroughputBytesPerNs: 0.55, Samples: 8},
	}

	// GoalOff disables compression cleanly.
	offSel := SelectGen0Candidate(Intent{Goal: GoalOff, Tier: TierGen0HotValue}, Gen0CandidateStats{}, cands)
	if !offSel.Selected.IsOff() || offSel.BypassToOff {
		t.Fatalf("GoalOff expected Off without bypass flag, got %+v", offSel)
	}

	// GoalReadLatency forbids ZSTD and Dict.
	rlSel := SelectGen0Candidate(Intent{Goal: GoalReadLatency, Tier: TierGen0HotValue, Durability: DurabilityStrictFsync}, Gen0CandidateStats{}, cands)
	if rlSel.Selected.IsDict || IsZSTDCodec(rlSel.Selected.Codec) || rlSel.Selected.IsOff() {
		t.Fatalf("GoalReadLatency must select fast non-ZSTD non-dict codec, got %+v", rlSel.Selected)
	}

	// TierGen0HotLeaf without AllowOuterLeafZSTD excludes ZSTD and Dict, selecting MinLZ.
	leafSel := SelectGen0Candidate(Intent{Goal: GoalBalanced, Tier: TierGen0HotLeaf, Durability: DurabilityStrictFsync}, Gen0CandidateStats{}, cands)
	if leafSel.Selected.Codec != valuelog.BlockCodecMinLZ || leafSel.Selected.IsDict {
		t.Fatalf("TierGen0HotLeaf default expected MinLZ, got %+v", leafSel.Selected)
	}

	// TierGen0HotLeaf with DisableLeafHotMinLZ excludes both ZSTD and MinLZ -> LZ4.
	leafNoMinLZ := SelectGen0Candidate(Intent{
		Goal:       GoalBalanced,
		Tier:       TierGen0HotLeaf,
		Durability: DurabilityStrictFsync,
		Override:   ExplicitOverride{DisableLeafHotMinLZ: true},
	}, Gen0CandidateStats{}, cands)
	if leafNoMinLZ.Selected.Codec != valuelog.BlockCodecLZ4 {
		t.Fatalf("TierGen0HotLeaf DisableLeafHotMinLZ expected LZ4, got %+v", leafNoMinLZ.Selected)
	}

	// TierGen0HotLeaf with AllowOuterLeafZSTD allows ZSTD competition.
	leafZSTD := SelectGen0Candidate(Intent{
		Goal:       GoalBalanced,
		Tier:       TierGen0HotLeaf,
		Durability: DurabilityStrictFsync,
		Override:   ExplicitOverride{AllowOuterLeafZSTD: true},
	}, Gen0CandidateStats{}, cands)
	if !IsZSTDCodec(leafZSTD.Selected.Codec) {
		t.Fatalf("TierGen0HotLeaf AllowOuterLeafZSTD expected ZSTD/DictZSTD winner, got %+v", leafZSTD.Selected)
	}
}

func TestResolveCommandWALCompression(t *testing.T) {
	cases := []struct {
		name            string
		goal            CompressionGoal
		durability      DurabilitySensitivity
		rawLen          int
		probeRatio      float64
		wantMode        CommandWALMode
		wantCompeteHint bool
	}{
		{
			name:       "goal_off_returns_raw",
			goal:       GoalOff,
			durability: DurabilityStrictFsync,
			rawLen:     64 << 10,
			wantMode:   CommandWALModeRaw,
		},
		{
			name:       "small_payload_returns_raw",
			goal:       GoalBalanced,
			durability: DurabilityStrictFsync,
			rawLen:     4 << 10,
			wantMode:   CommandWALModeRaw,
		},
		{
			name:       "incompressible_probe_returns_raw",
			goal:       GoalStorageDense,
			durability: DurabilityStrictFsync,
			rawLen:     64 << 10,
			probeRatio: 0.97,
			wantMode:   CommandWALModeRaw,
		},
		{
			name:       "no_fsync_never_uses_zstd",
			goal:       GoalStorageDense,
			durability: DurabilityNoFsync,
			rawLen:     64 << 10,
			probeRatio: 0.30,
			wantMode:   CommandWALModeMinLZ,
		},
		{
			name:       "relaxed_never_uses_zstd",
			goal:       GoalBalanced,
			durability: DurabilityRelaxed,
			rawLen:     64 << 10,
			probeRatio: 0.30,
			wantMode:   CommandWALModeMinLZ,
		},
		{
			name:       "write_speed_strict_fsync_uses_minlz",
			goal:       GoalWriteSpeed,
			durability: DurabilityStrictFsync,
			rawLen:     64 << 10,
			probeRatio: 0.30,
			wantMode:   CommandWALModeMinLZ,
		},
		{
			name:       "read_latency_strict_fsync_uses_minlz",
			goal:       GoalReadLatency,
			durability: DurabilityStrictFsync,
			rawLen:     64 << 10,
			probeRatio: 0.30,
			wantMode:   CommandWALModeMinLZ,
		},
		{
			name:            "strict_fsync_balanced_competes_minlz_and_zstd",
			goal:            GoalBalanced,
			durability:      DurabilityStrictFsync,
			rawLen:          64 << 10,
			probeRatio:      0.30,
			wantMode:        CommandWALModeZSTD,
			wantCompeteHint: true,
		},
		{
			name:            "strict_fsync_storage_dense_uses_zstd",
			goal:            GoalStorageDense,
			durability:      DurabilityStrictFsync,
			rawLen:          64 << 10,
			probeRatio:      0.30,
			wantMode:        CommandWALModeZSTD,
			wantCompeteHint: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := ResolveCommandWALCompression(tc.goal, tc.durability, tc.rawLen, tc.probeRatio)
			if got.Mode != tc.wantMode || got.CompeteMinLZFirst != tc.wantCompeteHint {
				t.Fatalf("ResolveCommandWALCompression(%v,%v,%d,%.2f) = %+v, want mode=%v compete=%t",
					tc.goal, tc.durability, tc.rawLen, tc.probeRatio, got, tc.wantMode, tc.wantCompeteHint)
			}
		})
	}
}

func TestGen0ParetoZeroAllocs(t *testing.T) {
	intent := Intent{
		Goal:       GoalBalanced,
		Tier:       TierGen0HotValue,
		Durability: DurabilityStrictFsync,
	}
	off := Gen0CandidateStats{Codec: valuelog.BlockCodecNone, Ratio: 1.0, ThroughputBytesPerNs: 2.0, Samples: 8}
	cands := []Gen0CandidateStats{
		{Codec: valuelog.BlockCodecMinLZ, Ratio: 0.30, ThroughputBytesPerNs: 0.90, Samples: 8},
		{Codec: valuelog.BlockCodecZSTD, Ratio: 0.24, ThroughputBytesPerNs: 0.40, Samples: 8},
	}

	if allocs := testing.AllocsPerRun(100, func() {
		_ = ScoreGen0Candidate(intent, off, cands[0])
		_ = SelectGen0Candidate(intent, off, cands)
		_ = ResolveCommandWALCompression(GoalBalanced, DurabilityStrictFsync, 64<<10, 0.35)
	}); allocs != 0 {
		t.Fatalf("expected 0 allocs/op in Gen0 pareto helpers, got %.2f", allocs)
	}
}
