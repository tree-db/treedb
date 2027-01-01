package compresspolicy

import (
	"testing"

	"treedb.dev/internal/valuelog"
)

func TestCompeteCandidates_Gen0ParetoAndGuards(t *testing.T) {
	cands := []CandidateObservation{
		{ID: CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: 64 << 10, StoredPayloadBytes: 64 << 10, EncodeNs: 32_000, SampleCount: 8},
		{ID: CandidateID{Codec: valuelog.BlockCodecMinLZ}, RawBytes: 64 << 10, StoredPayloadBytes: 24 << 10, EncodeNs: 32_000, DecodeNs: 5_000, SampleCount: 8},
		{ID: CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: ZSTDLevelFastest}, RawBytes: 64 << 10, StoredPayloadBytes: 18 << 10, EncodeNs: 600_000, DecodeNs: 120_000, SampleCount: 8},
		{ID: CandidateID{Codec: valuelog.BlockCodecZSTD, IsDict: true}, RawBytes: 64 << 10, StoredPayloadBytes: 10 << 10, EncodeNs: 500_000, DecodeNs: 100_000, DictAvailable: true, SampleCount: 8},
	}

	// GoalOff disables compression cleanly.
	offRes, err := CompeteCandidates(Intent{Goal: GoalOff, Tier: TierGen0HotValue}, StreamValueVLog, ObjectiveAuto, CompetitionLimits{}, 0, cands)
	if err != nil || !offRes.Winner.IsRaw() {
		t.Fatalf("GoalOff expected raw winner, got res=%+v err=%v", offRes, err)
	}

	// GoalReadLatency forbids ZSTD and Dict.
	rlRes, err := CompeteCandidates(Intent{Goal: GoalReadLatency, Tier: TierGen0HotValue, Durability: DurabilityStrictFsync}, StreamValueVLog, ObjectiveAuto, CompetitionLimits{}, 0, cands)
	if err != nil || rlRes.Winner.IsDict || IsZSTDCodec(rlRes.Winner.Codec) || rlRes.Winner.IsRaw() {
		t.Fatalf("GoalReadLatency must select fast non-ZSTD non-dict codec, got res=%+v err=%v", rlRes, err)
	}

	// TierGen0HotLeaf without AllowOuterLeafZSTD excludes ZSTD and Dict, selecting MinLZ.
	leafRes, err := CompeteCandidates(Intent{Goal: GoalBalanced, Tier: TierGen0HotLeaf, Durability: DurabilityStrictFsync}, StreamLeafVLog, ObjectiveAuto, CompetitionLimits{}, 0, cands)
	if err != nil || leafRes.Winner.Codec != valuelog.BlockCodecMinLZ || leafRes.Winner.IsDict {
		t.Fatalf("TierGen0HotLeaf default expected MinLZ, got res=%+v err=%v", leafRes, err)
	}

	// TierGen0HotLeaf with AllowOuterLeafZSTD allows ZSTD competition.
	leafZSTDRes, err := CompeteCandidates(Intent{
		Goal:       GoalBalanced,
		Tier:       TierGen0HotLeaf,
		Durability: DurabilityStrictFsync,
		Override:   ExplicitOverride{AllowOuterLeafZSTD: true},
	}, StreamLeafVLog, ObjectiveAuto, CompetitionLimits{}, 0, cands)
	if err != nil || !IsZSTDCodec(leafZSTDRes.Winner.Codec) {
		t.Fatalf("TierGen0HotLeaf AllowOuterLeafZSTD expected ZSTD/DictZSTD winner, got res=%+v err=%v", leafZSTDRes, err)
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
		wantSkipReason  string
	}{
		{
			name:           "goal_off_returns_raw",
			goal:           GoalOff,
			durability:     DurabilityStrictFsync,
			rawLen:         64 << 10,
			wantMode:       CommandWALModeRaw,
			wantSkipReason: "goal_off",
		},
		{
			name:           "small_payload_returns_raw",
			goal:           GoalBalanced,
			durability:     DurabilityStrictFsync,
			rawLen:         4 << 10,
			wantMode:       CommandWALModeRaw,
			wantSkipReason: "below_min_size",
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
			name:            "auto_strict_fsync_uses_minlz",
			goal:            GoalAuto,
			durability:      DurabilityStrictFsync,
			rawLen:          64 << 10,
			probeRatio:      0.30,
			wantMode:        CommandWALModeMinLZ,
			wantCompeteHint: false,
		},
		{
			name:            "auto_above_minlz_block_strict_fsync_uses_zstd",
			goal:            GoalAuto,
			durability:      DurabilityStrictFsync,
			rawLen:          16 << 20,
			probeRatio:      0.30,
			wantMode:        CommandWALModeZSTD,
			wantCompeteHint: false,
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
			if tc.wantSkipReason != "" && got.Counters.SkipReason != tc.wantSkipReason {
				t.Fatalf("ResolveCommandWALCompression(%v,%v,%d,%.2f) skip_reason=%q, want %q",
					tc.goal, tc.durability, tc.rawLen, tc.probeRatio, got.Counters.SkipReason, tc.wantSkipReason)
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
		_ = ResolveCommandWALCompression(GoalBalanced, DurabilityStrictFsync, 64<<10, 0.35)
	}); allocs != 0 {
		t.Fatalf("expected 0 allocs/op in Gen0 pareto helpers, got %.2f", allocs)
	}
}

func TestCompeteCandidates_CommandWALReplaySafeAndCounters(t *testing.T) {
	// Strict fsync + GoalAuto: MinLZ and ZSTD both save 40% incl. headers,
	// with MinLZ faster -> MinLZ wins with bounded 5-key counters.
	cands := []CandidateObservation{
		{ID: CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: 64 << 10, HeaderBytes: 6, StoredPayloadBytes: 64 << 10, EncodeNs: 500, SampleCount: 4},
		{ID: CandidateID{Codec: valuelog.BlockCodecMinLZ}, RawBytes: 64 << 10, HeaderBytes: 6, StoredPayloadBytes: (64<<10)*6/10 - 6, EncodeNs: 80_000, DecodeNs: 25_000, SampleCount: 4},
		{ID: CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: ZSTDLevelDefault}, RawBytes: 64 << 10, HeaderBytes: 6, StoredPayloadBytes: (64<<10)*6/10 - 6, EncodeNs: 900_000, DecodeNs: 120_000, SampleCount: 4},
		// Dictionary candidate must always be excluded on StreamWAL.
		{ID: CandidateID{Codec: valuelog.BlockCodecZSTD, IsDict: true}, RawBytes: 64 << 10, HeaderBytes: 6, StoredPayloadBytes: 16 << 10, EncodeNs: 100_000, DictAvailable: true, SampleCount: 4},
	}
	lim := CompetitionLimits{MinCompressibilitySave: gen0CommandWALMinSavingsFraction}
	res, err := CompeteCandidates(Intent{Goal: GoalAuto, Tier: TierGen0CommandWAL, Durability: DurabilityStrictFsync}, StreamWAL, ObjectiveAuto, lim, 0, cands)
	if err != nil {
		t.Fatalf("CompeteCandidates(WAL strict): %v", err)
	}
	if res.Winner.Codec != valuelog.BlockCodecMinLZ {
		t.Fatalf("strict_fsync GoalAuto tie at 40%% saved: winner=%v, want minlz", res.Winner.Codec)
	}
	if res.Counters.RequestedIntent != "auto" || res.Counters.EffectiveIntent != "wal:balanced" || res.Counters.WinnerCodec != "minlz" || res.Counters.HoldoffActive {
		t.Fatalf("unexpected 5-key counters: %+v", res.Counters)
	}

	// Relaxed and no-fsync modes must exclude ZSTD even if ZSTD saves more bytes.
	zstdSmaller := []CandidateObservation{
		{ID: CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: 64 << 10, HeaderBytes: 6, StoredPayloadBytes: 64 << 10, EncodeNs: 500, SampleCount: 4},
		{ID: CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: ZSTDLevelDefault}, RawBytes: 64 << 10, HeaderBytes: 6, StoredPayloadBytes: 16 << 10, EncodeNs: 100_000, DecodeNs: 50_000, SampleCount: 4},
		{ID: CandidateID{Codec: valuelog.BlockCodecMinLZ}, RawBytes: 64 << 10, HeaderBytes: 6, StoredPayloadBytes: 40 << 10, EncodeNs: 80_000, DecodeNs: 25_000, SampleCount: 4},
	}
	for _, dur := range []DurabilitySensitivity{DurabilityRelaxed, DurabilityNoFsync} {
		got, err := CompeteCandidates(Intent{Goal: GoalStorageDense, Tier: TierGen0CommandWAL, Durability: dur}, StreamWAL, ObjectiveAuto, lim, 0, zstdSmaller)
		if err != nil {
			t.Fatalf("CompeteCandidates(dur=%s): %v", dur, err)
		}
		if got.Winner.Codec != valuelog.BlockCodecMinLZ || got.Counters.WinnerCodec != "minlz" {
			t.Fatalf("dur=%s got=%+v, want minlz (ZSTD excluded)", dur, got)
		}
	}

	// GoalOff bypasses cleanly to raw with bounded skip reason.
	offRes, err := CompeteCandidates(Intent{Goal: GoalOff, Tier: TierGen0CommandWAL, Durability: DurabilityStrictFsync}, StreamWAL, ObjectiveAuto, lim, 0, cands)
	if err != nil || !offRes.Winner.IsRaw() || offRes.Counters.SkipReason != "policy_disabled" {
		t.Fatalf("GoalOff got=%+v err=%v", offRes, err)
	}
}

func TestGen0IncompressibleHoldCadence_BalanceProfile(t *testing.T) {
	hold, probe := Gen0IncompressibleHoldCadence(Intent{
		Goal:           GoalAuto,
		BalanceProfile: BalanceBestCompressionBoundedSlow,
	})
	if hold != Gen0DenseHoldBytes || probe != Gen0DenseProbeBytes {
		t.Fatalf("BalanceBestCompressionBoundedSlow cadence = (%d, %d), want (%d, %d)",
			hold, probe, Gen0DenseHoldBytes, Gen0DenseProbeBytes)
	}
	holdDefault, probeDefault := Gen0IncompressibleHoldCadence(Intent{
		Goal:           GoalAuto,
		BalanceProfile: BalanceFastestPreferSpeed,
	})
	if holdDefault != Gen0DefaultHoldBytes || probeDefault != Gen0DefaultProbeBytes {
		t.Fatalf("BalanceFastestPreferSpeed cadence = (%d, %d), want (%d, %d)",
			holdDefault, probeDefault, Gen0DefaultHoldBytes, Gen0DefaultProbeBytes)
	}
}

func TestBalanceProfile_ModeOffOverrideWins(t *testing.T) {
	intent := Intent{
		Goal:           GoalAuto,
		Tier:           TierColdCompact,
		BalanceProfile: BalanceBestCompressionBoundedSlow,
		Override:       ExplicitOverride{HasMode: true, Mode: ModeOff},
	}
	dec := Resolve(intent, StreamObservation{})
	if dec.Enabled || dec.Codec != valuelog.BlockCodecNone {
		t.Fatalf("Resolve(best_compression + ModeOff) = %+v, want disabled/raw", dec)
	}
	prof, spec := ResolveBalanceObjective(intent, SectionRoleDefault)
	if prof != BalanceOff || spec != (BalanceObjectiveSpec{}) {
		t.Fatalf("ResolveBalanceObjective(best_compression + ModeOff) = (%v, %+v), want BalanceOff/zero", prof, spec)
	}
}

func TestBalanceProfile_ExplicitModeBlockAndEffectiveGoalLegality(t *testing.T) {
	// Explicit ModeBlock + LZ4 must remain LZ4 across Resolve and IsCandidateLegalForStream
	// even when paired with a non-Auto BalanceProfile.
	pinIntent := Intent{
		Goal:           GoalAuto,
		Tier:           TierColdCompact,
		BalanceProfile: BalanceReadHeavyFullSection,
		Override: ExplicitOverride{
			HasMode:       true,
			Mode:          ModeBlock,
			HasBlockCodec: true,
			BlockCodec:    valuelog.BlockCodecLZ4,
		},
	}
	if dec := Resolve(pinIntent, StreamObservation{}); !dec.Enabled || dec.Codec != valuelog.BlockCodecLZ4 {
		t.Fatalf("Resolve(ReadHeavy + ModeBlock + LZ4) = %+v, want enabled LZ4", dec)
	}
	if ex := IsCandidateLegalForStream(pinIntent, StreamValueVLog, CandidateID{Codec: valuelog.BlockCodecLZ4}, 16<<10, false); ex != CandidateExcludeNone {
		t.Fatalf("expected pinned LZ4 to remain legal under ReadHeavy+ModeBlock, got %v", ex)
	}
	snappyPin := pinIntent
	snappyPin.Override.BlockCodec = valuelog.BlockCodecSnappy
	if dec := Resolve(snappyPin, StreamObservation{}); !dec.Enabled || dec.Codec != valuelog.BlockCodecSnappy {
		t.Fatalf("Resolve(ReadHeavy + ModeBlock + Snappy) = %+v, want enabled Snappy", dec)
	}
	if ex := IsCandidateLegalForStream(snappyPin, StreamValueVLog, CandidateID{Codec: valuelog.BlockCodecSnappy}, 16<<10, false); ex != CandidateExcludeNone {
		t.Fatalf("expected pinned Snappy to remain legal under ReadHeavy+ModeBlock, got %v", ex)
	}
	// BalanceBestCompressionBoundedSlow maps to GoalStorageDense, so dict on hot leaf must be legal.
	bestLeafDict := Intent{
		Goal:           GoalAuto,
		Tier:           TierGen0HotLeaf,
		BalanceProfile: BalanceBestCompressionBoundedSlow,
	}
	if ex := IsCandidateLegalForStream(bestLeafDict, StreamLeafVLog, CandidateID{Codec: valuelog.BlockCodecZSTD, IsDict: true}, 16<<10, true); ex != CandidateExcludeNone {
		t.Fatalf("expected dict_zstd legal on hot leaf under BalanceBestCompressionBoundedSlow, got %v", ex)
	}

	// AllowsDict and IsCandidateLegalForStream must use effective goal for BalanceReadLatency.
	readLatIntent := Intent{
		Goal:           GoalAuto,
		Tier:           TierGen0HotValue,
		BalanceProfile: BalanceReadLatency,
	}
	if AllowsDict(readLatIntent) {
		t.Fatalf("AllowsDict(GoalAuto + BalanceReadLatency) = true, want false")
	}
	if ex := IsCandidateLegalForStream(readLatIntent, StreamValueVLog, CandidateID{Codec: valuelog.BlockCodecZSTD}, 16<<10, false); ex != CandidateExcludePolicyDisallows {
		t.Fatalf("expected ZSTD disallowed under GoalAuto+BalanceReadLatency, got %v", ex)
	}
	if !Gen0CandidateAllowed(bestLeafDict, Gen0CandidateStats{Codec: valuelog.BlockCodecZSTD}) {
		t.Fatalf("expected Gen0CandidateAllowed to allow ZSTD on hot leaf under BalanceBestCompressionBoundedSlow")
	}

	// Valid non-Auto BalanceProfile overrides non-Off legacy Goal across Resolve,
	// IsCandidateLegalForStream, AllowsDict, and Gen0CandidateAllowed.
	overrideRL := Intent{
		Goal:           GoalReadLatency,
		Tier:           TierGen1WarmRewrite,
		BalanceProfile: BalanceBestCompressionBoundedSlow,
	}
	if ex := IsCandidateLegalForStream(overrideRL, StreamValueVLog, CandidateID{Codec: valuelog.BlockCodecZSTD}, 16<<10, false); ex != CandidateExcludeNone {
		t.Fatalf("expected BalanceBestCompressionBoundedSlow to override GoalReadLatency for ZSTD, got %v", ex)
	}
	overrideDense := Intent{
		Goal:           GoalStorageDense,
		Tier:           TierGen1WarmRewrite,
		BalanceProfile: BalanceReadLatency,
	}
	if AllowsDict(overrideDense) {
		t.Fatalf("expected BalanceReadLatency to override GoalStorageDense in AllowsDict")
	}
	if ex := IsCandidateLegalForStream(overrideDense, StreamValueVLog, CandidateID{Codec: valuelog.BlockCodecZSTD}, 16<<10, false); ex != CandidateExcludePolicyDisallows {
		t.Fatalf("expected BalanceReadLatency to override GoalStorageDense for ZSTD, got %v", ex)
	}

	// Deterministic priors alone (BalanceAuto + zero overrides) must ignore measured timing swings.
	detIntent := Intent{Goal: GoalAuto, Tier: TierGen1WarmRewrite, CalibrationMode: CalibrationDeterministicPriors}
	cFast := []CandidateObservation{
		{ID: CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: 64 << 10, StoredPayloadBytes: 64 << 10, EncodeNs: 1_000, SampleCount: 8},
		{ID: CandidateID{Codec: valuelog.BlockCodecMinLZ}, RawBytes: 64 << 10, StoredPayloadBytes: 30 << 10, EncodeNs: 1_000, DecodeNs: 1_000, SampleCount: 8},
		{ID: CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: ZSTDLevelDefault}, RawBytes: 64 << 10, StoredPayloadBytes: 18 << 10, EncodeNs: 1_000, DecodeNs: 1_000, SampleCount: 8},
	}
	cSlow := []CandidateObservation{
		{ID: CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: 64 << 10, StoredPayloadBytes: 64 << 10, EncodeNs: 500_000, SampleCount: 8},
		{ID: CandidateID{Codec: valuelog.BlockCodecMinLZ}, RawBytes: 64 << 10, StoredPayloadBytes: 30 << 10, EncodeNs: 500_000, DecodeNs: 500_000, SampleCount: 8},
		{ID: CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: ZSTDLevelDefault}, RawBytes: 64 << 10, StoredPayloadBytes: 18 << 10, EncodeNs: 50_000_000, DecodeNs: 50_000_000, SampleCount: 8},
	}
	rFast, err := CompeteCandidates(detIntent, StreamValueVLog, ObjectiveAuto, CompetitionLimits{}, 0, cFast)
	if err != nil {
		t.Fatalf("CompeteCandidates(det, fast): %v", err)
	}
	rSlow, err := CompeteCandidates(detIntent, StreamValueVLog, ObjectiveAuto, CompetitionLimits{}, 0, cSlow)
	if err != nil {
		t.Fatalf("CompeteCandidates(det, slow): %v", err)
	}
	if rFast.Winner != rSlow.Winner {
		t.Fatalf("deterministic priors changed winner with measured timings: fast=%+v slow=%+v", rFast.Winner, rSlow.Winner)
	}
	// CalibrationDeterministicPriors preserves explicit ObjectiveNetBytesCold.
	rCold, err := CompeteCandidates(detIntent, StreamValueVLog, ObjectiveNetBytesCold, CompetitionLimits{}, 0, cSlow)
	if err != nil {
		t.Fatalf("CompeteCandidates(det, cold): %v", err)
	}
	if rCold.Objective != ObjectiveNetBytesCold || rCold.Winner.Codec != valuelog.BlockCodecZSTD {
		t.Fatalf("deterministic cold objective = (%v, %+v), want (ObjectiveNetBytesCold, ZSTD)", rCold.Objective, rCold.Winner)
	}
	// Gen0CandidateAllowed matches Resolve/IsCandidateLegalForStream for ModeBlock + ZSTD pin.
	zstdPin := Intent{
		Goal:           GoalAuto,
		Tier:           TierGen0HotValue,
		BalanceProfile: BalanceReadLatency,
		Override: ExplicitOverride{
			HasMode:       true,
			Mode:          ModeBlock,
			HasBlockCodec: true,
			BlockCodec:    valuelog.BlockCodecZSTD,
		},
	}
	if !Gen0CandidateAllowed(zstdPin, Gen0CandidateStats{Codec: valuelog.BlockCodecZSTD}) {
		t.Fatalf("expected Gen0CandidateAllowed to allow pinned ZSTD under BalanceReadLatency+ModeBlock")
	}
	// CalibrationDeterministicPriors evaluates MaxDecodeNsPerByte against priors,
	// not zero/huge wall-clock EncodeNs/DecodeNs observations.
	cZeroWall := []CandidateObservation{
		{ID: CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: 64 << 10, StoredPayloadBytes: 64 << 10, EncodeNs: 0, DecodeNs: 0, SampleCount: 8},
		{ID: CandidateID{Codec: valuelog.BlockCodecMinLZ}, RawBytes: 64 << 10, StoredPayloadBytes: 30 << 10, EncodeNs: 0, DecodeNs: 0, SampleCount: 8},
		{ID: CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: ZSTDLevelDefault}, RawBytes: 64 << 10, StoredPayloadBytes: 18 << 10, EncodeNs: 0, DecodeNs: 0, SampleCount: 8},
	}
	limDec := CompetitionLimits{MaxDecodeNsPerByte: 5.0}
	rZero, err := CompeteCandidates(detIntent, StreamValueVLog, ObjectiveAuto, limDec, 0, cZeroWall)
	if err != nil {
		t.Fatalf("CompeteCandidates(det, zero wall): %v", err)
	}
	rSlowLim, err := CompeteCandidates(detIntent, StreamValueVLog, ObjectiveAuto, limDec, 0, cSlow)
	if err != nil {
		t.Fatalf("CompeteCandidates(det, slow wall with lim): %v", err)
	}
	if rZero.Winner != rSlowLim.Winner || rZero.EligibleCount != rSlowLim.EligibleCount {
		t.Fatalf("deterministic priors validation differed by wall time: zero=%+v slow=%+v", rZero, rSlowLim)
	}
	if rZero.EligibleCount != 3 || rZero.Winner.Codec != valuelog.BlockCodecZSTD {
		t.Fatalf("deterministic priors should keep all 3 candidates eligible and pick ZSTD, got %+v", rZero)
	}
	// TrainProbeNs must be cleared under CalibrationDeterministicPriors (score and winner invariant).
	cProbe := []CandidateObservation{
		{ID: CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: 64 << 10, StoredPayloadBytes: 64 << 10, EncodeNs: 1_000, TrainProbeNs: 100_000_000, SampleCount: 8},
		{ID: CandidateID{Codec: valuelog.BlockCodecMinLZ}, RawBytes: 64 << 10, StoredPayloadBytes: 30 << 10, EncodeNs: 1_000, DecodeNs: 1_000, SampleCount: 8},
		{ID: CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: ZSTDLevelDefault}, RawBytes: 64 << 10, StoredPayloadBytes: 18 << 10, EncodeNs: 1_000, DecodeNs: 1_000, TrainProbeNs: 100_000_000, SampleCount: 8},
	}
	rProbe, err := CompeteCandidates(detIntent, StreamValueVLog, ObjectiveBalanced, CompetitionLimits{}, 0, cProbe)
	if err != nil {
		t.Fatalf("CompeteCandidates(det, probe): %v", err)
	}
	rNoProbe, err := CompeteCandidates(detIntent, StreamValueVLog, ObjectiveBalanced, CompetitionLimits{}, 0, cFast)
	if err != nil {
		t.Fatalf("CompeteCandidates(det, no probe): %v", err)
	}
	if rProbe.Winner != rNoProbe.Winner || rProbe.Score != rNoProbe.Score {
		t.Fatalf("deterministic priors leaked TrainProbeNs: probe=(%+v, %.8f) noProbe=(%+v, %.8f)", rProbe.Winner, rProbe.Score, rNoProbe.Winner, rNoProbe.Score)
	}
}

func TestBalanceObjectiveOverrides_ChangeCompetitionOutcome(t *testing.T) {
	cands := []CandidateObservation{
		{ID: CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: 64 << 10, StoredPayloadBytes: 64 << 10, EncodeNs: 32_000, SampleCount: 8},
		{ID: CandidateID{Codec: valuelog.BlockCodecMinLZ}, RawBytes: 64 << 10, StoredPayloadBytes: 30 << 10, EncodeNs: 64_000, DecodeNs: 16_000, SampleCount: 8},
		// ~33 MB/s encode (> 20 MB/s default floor for BalanceBestCompressionBoundedSlow), ~9.8 ns/B decode.
		{ID: CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: ZSTDLevelDefault}, RawBytes: 64 << 10, StoredPayloadBytes: 18 << 10, EncodeNs: 1_966_080, DecodeNs: 640_000, SampleCount: 8},
	}

	// Under BalanceBestCompressionBoundedSlow, ZSTD wins by default (tiny EncodeTimeWeight).
	baseRes, err := CompeteCandidates(
		Intent{Goal: GoalAuto, Tier: TierGen1WarmRewrite, BalanceProfile: BalanceBestCompressionBoundedSlow},
		StreamValueVLog,
		ObjectiveAuto,
		CompetitionLimits{},
		0,
		cands,
	)
	if err != nil || !IsZSTDCodec(baseRes.Winner.Codec) {
		t.Fatalf("baseline expected ZSTD winner, got res=%+v err=%v", baseRes, err)
	}

	// Raising EncodeTimeWeight flips the winner to MinLZ.
	fastWeightRes, err := CompeteCandidates(
		Intent{
			Goal:           GoalAuto,
			Tier:           TierGen1WarmRewrite,
			BalanceProfile: BalanceBestCompressionBoundedSlow,
			ObjectiveOverrides: BalanceObjectiveOverrides{
				EncodeTimeWeight: 10.0,
			},
		},
		StreamValueVLog,
		ObjectiveAuto,
		CompetitionLimits{},
		0,
		cands,
	)
	if err != nil || fastWeightRes.Winner.Codec != valuelog.BlockCodecMinLZ {
		t.Fatalf("EncodeTimeWeight override expected MinLZ winner, got res=%+v err=%v", fastWeightRes, err)
	}

	// Raising MinEncodeMBps excludes ZSTD (~33 MB/s < 100 MB/s) and flips winner to MinLZ.
	encFloorRes, err := CompeteCandidates(
		Intent{
			Goal:           GoalAuto,
			Tier:           TierGen1WarmRewrite,
			BalanceProfile: BalanceBestCompressionBoundedSlow,
			ObjectiveOverrides: BalanceObjectiveOverrides{
				MinEncodeMBps: 100.0,
			},
		},
		StreamValueVLog,
		ObjectiveAuto,
		CompetitionLimits{},
		0,
		cands,
	)
	if err != nil || encFloorRes.Winner.Codec != valuelog.BlockCodecMinLZ {
		t.Fatalf("MinEncodeMBps override expected MinLZ winner, got res=%+v err=%v", encFloorRes, err)
	}

	// MaxDecodeNsPerByte override excludes ZSTD even with BalanceAuto and an existing permissive limit.
	decCapRes, err := CompeteCandidates(
		Intent{
			Goal: GoalAuto,
			Tier: TierGen1WarmRewrite,
			ObjectiveOverrides: BalanceObjectiveOverrides{
				MaxDecodeNsPerByte: 2.0,
			},
		},
		StreamValueVLog,
		ObjectiveAuto,
		CompetitionLimits{MaxDecodeNsPerByte: 100.0},
		0,
		cands,
	)
	if err != nil || decCapRes.Winner.Codec != valuelog.BlockCodecMinLZ {
		t.Fatalf("MaxDecodeNsPerByte override expected MinLZ winner, got res=%+v err=%v", decCapRes, err)
	}
}

func TestResolveCommandWALCompression_SingleIncompressibleBatchNoHoldoff(t *testing.T) {
	dec := ResolveCommandWALCompression(GoalAuto, DurabilityStrictFsync, 400<<10, 0.99)
	if dec.Mode != CommandWALModeRaw {
		t.Fatalf("expected raw mode for incompressible probe, got %+v", dec)
	}
	if dec.Counters.SkipReason != "incompressible" {
		t.Fatalf("expected skip_reason=incompressible, got %+v", dec.Counters)
	}
	if dec.Counters.HoldoffActive {
		t.Fatalf("single-batch incompressible bypass must not set HoldoffActive=true, got %+v", dec.Counters)
	}
}

func TestResolveCommandWALCompressionForIntent_PreservesExplicitPins(t *testing.T) {
	cases := []struct {
		name           string
		intent         Intent
		rawLen         int
		probeRatio     float64
		wantMode       CommandWALMode
		wantCompete    bool
		wantWinner     string
		wantSkipReason string
	}{
		{
			name:        "unpinned_auto_strict_fsync_le_8mib_fast_path_minlz",
			intent:      Intent{Goal: GoalAuto, Tier: TierGen0CommandWAL, Durability: DurabilityStrictFsync},
			rawLen:      64 << 10,
			probeRatio:  0.30,
			wantMode:    CommandWALModeMinLZ,
			wantCompete: false,
			wantWinner:  "minlz",
		},
		{
			name:        "unpinned_auto_strict_fsync_exact_8mib_fast_path_minlz",
			intent:      Intent{Goal: GoalAuto, Tier: TierGen0CommandWAL, Durability: DurabilityStrictFsync},
			rawLen:      gen0CommandWALMinLZMaxBlockBytes,
			probeRatio:  0.30,
			wantMode:    CommandWALModeMinLZ,
			wantCompete: false,
			wantWinner:  "minlz",
		},
		{
			name:        "unpinned_auto_strict_fsync_above_8mib_uses_zstd",
			intent:      Intent{Goal: GoalAuto, Tier: TierGen0CommandWAL, Durability: DurabilityStrictFsync},
			rawLen:      gen0CommandWALMinLZMaxBlockBytes + 1,
			probeRatio:  0.30,
			wantMode:    CommandWALModeZSTD,
			wantCompete: false,
			wantWinner:  "zstd",
		},
		{
			name: "auto_mode_block_zstd_pin_le_8mib_strict_fsync",
			intent: Intent{
				Goal:       GoalAuto,
				Tier:       TierGen0CommandWAL,
				Durability: DurabilityStrictFsync,
				Override:   ExplicitOverride{HasMode: true, Mode: ModeBlock, HasBlockCodec: true, BlockCodec: valuelog.BlockCodecZSTD},
			},
			rawLen:      64 << 10,
			probeRatio:  0.30,
			wantMode:    CommandWALModeZSTD,
			wantCompete: false,
			wantWinner:  "zstd",
		},
		{
			name: "auto_default_mode_zstd_pin_le_8mib_strict_fsync",
			intent: Intent{
				Goal:       GoalAuto,
				Tier:       TierGen0CommandWAL,
				Durability: DurabilityStrictFsync,
				Override:   ExplicitOverride{HasBlockCodec: true, BlockCodec: valuelog.BlockCodecZSTD},
			},
			rawLen:      64 << 10,
			probeRatio:  0.30,
			wantMode:    CommandWALModeZSTD,
			wantCompete: false,
			wantWinner:  "zstd",
		},
		{
			name: "auto_zstd_pin_relaxed_returns_raw",
			intent: Intent{
				Goal:       GoalAuto,
				Tier:       TierGen0CommandWAL,
				Durability: DurabilityRelaxed,
				Override:   ExplicitOverride{HasMode: true, Mode: ModeBlock, HasBlockCodec: true, BlockCodec: valuelog.BlockCodecZSTD},
			},
			rawLen:         64 << 10,
			probeRatio:     0.30,
			wantMode:       CommandWALModeRaw,
			wantCompete:    false,
			wantWinner:     "raw",
			wantSkipReason: "policy_disallows",
		},
		{
			name: "auto_zstd_pin_no_fsync_returns_raw",
			intent: Intent{
				Goal:       GoalAuto,
				Tier:       TierGen0CommandWAL,
				Durability: DurabilityNoFsync,
				Override:   ExplicitOverride{HasBlockCodec: true, BlockCodec: valuelog.BlockCodecZSTD},
			},
			rawLen:         64 << 10,
			probeRatio:     0.30,
			wantMode:       CommandWALModeRaw,
			wantCompete:    false,
			wantWinner:     "raw",
			wantSkipReason: "policy_disallows",
		},
		{
			name: "auto_mode_block_lz4_pin_returns_raw",
			intent: Intent{
				Goal:       GoalAuto,
				Tier:       TierGen0CommandWAL,
				Durability: DurabilityStrictFsync,
				Override:   ExplicitOverride{HasMode: true, Mode: ModeBlock, HasBlockCodec: true, BlockCodec: valuelog.BlockCodecLZ4},
			},
			rawLen:         64 << 10,
			probeRatio:     0.30,
			wantMode:       CommandWALModeRaw,
			wantCompete:    false,
			wantWinner:     "raw",
			wantSkipReason: "policy_disallows",
		},
		{
			name: "auto_mode_block_minlz_pin_above_8mib_excludes_zstd",
			intent: Intent{
				Goal:       GoalAuto,
				Tier:       TierGen0CommandWAL,
				Durability: DurabilityStrictFsync,
				Override:   ExplicitOverride{HasMode: true, Mode: ModeBlock, HasBlockCodec: true, BlockCodec: valuelog.BlockCodecMinLZ},
			},
			rawLen:      gen0CommandWALMinLZMaxBlockBytes + 1,
			probeRatio:  0.30,
			wantMode:    CommandWALModeMinLZ,
			wantCompete: false,
			wantWinner:  "minlz",
		},
		{
			name: "auto_balance_fastest_with_mode_block_zstd_pin_preserves_pin",
			intent: Intent{
				Goal:           GoalAuto,
				BalanceProfile: BalanceFastestPreferSpeed,
				Tier:           TierGen0CommandWAL,
				Durability:     DurabilityStrictFsync,
				Override:       ExplicitOverride{HasMode: true, Mode: ModeBlock, HasBlockCodec: true, BlockCodec: valuelog.BlockCodecZSTD},
			},
			rawLen:      64 << 10,
			probeRatio:  0.30,
			wantMode:    CommandWALModeZSTD,
			wantCompete: false,
			wantWinner:  "zstd",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := ResolveCommandWALCompressionForIntent(tc.intent, tc.rawLen, tc.probeRatio)
			if got.Mode != tc.wantMode || got.CompeteMinLZFirst != tc.wantCompete {
				t.Fatalf("got=%+v want mode=%v compete=%t", got, tc.wantMode, tc.wantCompete)
			}
			if got.Counters.WinnerCodec != tc.wantWinner {
				t.Fatalf("winner_codec=%q want %q (got=%+v)", got.Counters.WinnerCodec, tc.wantWinner, got)
			}
			if tc.wantSkipReason != "" && got.Counters.SkipReason != tc.wantSkipReason {
				t.Fatalf("skip_reason=%q want %q (got=%+v)", got.Counters.SkipReason, tc.wantSkipReason, got)
			}
		})
	}
}
