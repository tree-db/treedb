package compresspolicy

import (
	"testing"

	"treedb.dev/internal/valuelog"
)

func TestCodecRegistry_SyntheticAutoSelectedAndGated(t *testing.T) {
	reg := NewCodecRegistry()
	magicID, err := reg.Register(CodecDescriptor{
		ID:                CandidateID{Codec: valuelog.BlockCodec(200)},
		Name:              "magic_fast_dense",
		OrderRank:         40,
		LegalStreams:      StreamMaskValueVLog | StreamMaskColumn,
		MinBlockBytes:     16,
		MaxBlockBytes:     16 << 20,
		EncoderStateBytes: 256 << 10,
		DecoderStateBytes: 128 << 10,
		SmallBlock: SizeBucketPriors{
			PriorEncodeNsPerKiB: 900,
			PriorDecodeNsPerKiB: 300,
		},
		LargeBlock: SizeBucketPriors{
			PriorEncodeNsPerKiB: 800,
			PriorDecodeNsPerKiB: 250,
		},
	})
	if err != nil {
		t.Fatalf("Register synthetic codec failed: %v", err)
	}
	if magicID.CodecSlot == 0 {
		t.Fatalf("expected auto-assigned non-zero CodecSlot")
	}

	WithScopedCodecRegistry(reg, func() {
		rawBytes := int64(128 << 10)
		cands := []CandidateObservation{
			{ID: CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: rawBytes, StoredPayloadBytes: rawBytes, EncodeNs: 1000, DecodeNs: 1000, SampleCount: 4},
			{ID: CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: ZSTDLevelFastest}, RawBytes: rawBytes, StoredPayloadBytes: int64(float64(rawBytes) * 0.31), EncodeNs: 300_000, DecodeNs: 115_000, SampleCount: 4},
			{ID: CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: ZSTDLevelDefault}, RawBytes: rawBytes, StoredPayloadBytes: int64(float64(rawBytes) * 0.30), EncodeNs: 960_000, DecodeNs: 135_000, SampleCount: 4},
			{ID: magicID, RawBytes: rawBytes, StoredPayloadBytes: int64(float64(rawBytes) * 0.24), EncodeNs: 100_000, DecodeNs: 32_000, SampleCount: 4},
		}

		// Auto-selected under BalanceBalancedPreferFast on legal stream.
		resFast, err := CompeteCandidates(
			Intent{Goal: GoalBalanced, Tier: TierGen1WarmRewrite, BalanceProfile: BalanceBalancedPreferFast, Registry: reg},
			StreamValueVLog, ObjectiveAuto, CompetitionLimits{}, 0, cands,
		)
		if err != nil {
			t.Fatalf("CompeteCandidates (BalancedPreferFast) error: %v", err)
		}
		if resFast.Winner != magicID {
			t.Fatalf("BalancedPreferFast winner = %s, want %s", resFast.Winner.Name(), "magic_fast_dense")
		}

		// Auto-selected under BalanceBestCompressionBoundedSlow on legal stream.
		resDense, err := CompeteCandidates(
			Intent{Goal: GoalStorageDense, Tier: TierColdCompact, BalanceProfile: BalanceBestCompressionBoundedSlow, Registry: reg},
			StreamValueVLog, ObjectiveAuto, CompetitionLimits{}, 0, cands,
		)
		if err != nil {
			t.Fatalf("CompeteCandidates (BestCompressionBoundedSlow) error: %v", err)
		}
		if resDense.Winner != magicID {
			t.Fatalf("BestCompressionBoundedSlow winner = %s, want %s", resDense.Winner.Name(), "magic_fast_dense")
		}

		// Rejected on StreamWAL (not in LegalStreams).
		if reason := IsCandidateLegalForStream(
			Intent{Goal: GoalBalanced, Tier: TierGen0CommandWAL, Registry: reg},
			StreamWAL, magicID, rawBytes, false,
		); reason != CandidateExcludeStreamIllegal {
			t.Fatalf("StreamWAL legality = %s, want %s", reason, CandidateExcludeStreamIllegal)
		}

		// Rejected when MinEncodeMBps ceiling is breached (slow encode).
		slowCands := make([]CandidateObservation, len(cands))
		copy(slowCands, cands)
		slowCands[3].EncodeNs = 20_000_000 // ~6.5 MB/s, breaches 20 MB/s floor
		resSlow, err := CompeteCandidates(
			Intent{Goal: GoalStorageDense, Tier: TierColdCompact, BalanceProfile: BalanceBestCompressionBoundedSlow, Registry: reg},
			StreamValueVLog, ObjectiveAuto, CompetitionLimits{}, 0, slowCands,
		)
		if err != nil {
			t.Fatalf("CompeteCandidates (slow ceiling) error: %v", err)
		}
		if resSlow.Winner == magicID {
			t.Fatalf("expected slow magic_fast_dense to be rejected by MinEncodeMBps ceiling")
		}

		// Rejected when MaxDecodeNsPerByte ceiling is breached.
		slowDecCands := make([]CandidateObservation, len(cands))
		copy(slowDecCands, cands)
		slowDecCands[3].DecodeNs = 500_000 // ~3.8 ns/B, breaches BalanceReadLatency 1.5 ns/B
		resDec, err := CompeteCandidates(
			Intent{Goal: GoalReadLatency, Tier: TierGen1WarmRewrite, BalanceProfile: BalanceReadLatency, Registry: reg},
			StreamValueVLog, ObjectiveAuto, CompetitionLimits{}, 0, slowDecCands,
		)
		if err != nil {
			t.Fatalf("CompeteCandidates (decode ceiling) error: %v", err)
		}
		if resDec.Winner == magicID {
			t.Fatalf("expected slow-decode magic_fast_dense to be rejected by MaxDecodeNsPerByte ceiling")
		}
	})
}

func TestBalanceProfiles_RealisticURLAndSortedDictSelections(t *testing.T) {
	rawBytes := int64(128 << 10)

	// Realistic >= 64 KiB URL/string observations: ZSTD-Fastest (0.310) vs ZSTD-Default (0.305).
	urlCands := []CandidateObservation{
		{ID: CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: rawBytes, StoredPayloadBytes: rawBytes, EncodeNs: 1280, DecodeNs: 1280, SampleCount: 4},
		{ID: CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: ZSTDLevelFastest}, RawBytes: rawBytes, StoredPayloadBytes: int64(float64(rawBytes) * 0.310), EncodeNs: 307_200, DecodeNs: 115_200, SampleCount: 4},
		{ID: CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: ZSTDLevelDefault}, RawBytes: rawBytes, StoredPayloadBytes: int64(float64(rawBytes) * 0.305), EncodeNs: 960_000, DecodeNs: 134_400, SampleCount: 4},
	}

	resURL, err := CompeteCandidates(
		Intent{Goal: GoalBalanced, Tier: TierGen1ColumnL1, BalanceProfile: BalanceBalancedPreferFast, CalibrationMode: CalibrationDeterministicPriors},
		StreamColumn, ObjectiveAuto, CompetitionLimits{}, 0, urlCands,
	)
	if err != nil {
		t.Fatalf("CompeteCandidates (URL BalancedPreferFast) error: %v", err)
	}
	wantFastest := CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: ZSTDLevelFastest}
	if resURL.Winner != wantFastest {
		t.Fatalf("URL BalancedPreferFast winner = %s, want %s", resURL.Winner.Name(), wantFastest.Name())
	}

	// Sorted dict observations: ZSTD-Default (0.22), MinLZ (0.26), ZSTD-Better (0.19).
	dictCands := []CandidateObservation{
		{ID: CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: rawBytes, StoredPayloadBytes: rawBytes, EncodeNs: 1280, DecodeNs: 1280, SampleCount: 4},
		{ID: CandidateID{Codec: valuelog.BlockCodecMinLZ}, RawBytes: rawBytes, StoredPayloadBytes: int64(float64(rawBytes) * 0.26), EncodeNs: 83_200, DecodeNs: 33_280, SampleCount: 4},
		{ID: CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: ZSTDLevelDefault}, RawBytes: rawBytes, StoredPayloadBytes: int64(float64(rawBytes) * 0.22), EncodeNs: 960_000, DecodeNs: 134_400, SampleCount: 4},
		{ID: CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: ZSTDLevelBetter}, RawBytes: rawBytes, StoredPayloadBytes: int64(float64(rawBytes) * 0.19), EncodeNs: 2_816_000, DecodeNs: 153_600, SampleCount: 4},
	}

	resReadHeavy, err := CompeteCandidates(
		Intent{Goal: GoalBalanced, Tier: TierGen1ColumnL1, BalanceProfile: BalanceReadHeavyFullSection, CalibrationMode: CalibrationDeterministicPriors},
		StreamColumn, ObjectiveAuto, CompetitionLimits{}, 0, dictCands,
	)
	if err != nil {
		t.Fatalf("CompeteCandidates (ReadHeavyFullSection) error: %v", err)
	}
	if resReadHeavy.Winner.Codec != valuelog.BlockCodecMinLZ {
		t.Fatalf("ReadHeavyFullSection winner = %s, want minlz", resReadHeavy.Winner.Name())
	}

	resBoundedDense, err := CompeteCandidates(
		Intent{Goal: GoalStorageDense, Tier: TierColdCompact, BalanceProfile: BalanceBestCompressionBoundedSlow, CalibrationMode: CalibrationDeterministicPriors},
		StreamColumn, ObjectiveAuto, CompetitionLimits{}, 0, dictCands,
	)
	if err != nil {
		t.Fatalf("CompeteCandidates (BestCompressionBoundedSlow) error: %v", err)
	}
	wantBetter := CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: ZSTDLevelBetter}
	if resBoundedDense.Winner != wantBetter {
		t.Fatalf("BestCompressionBoundedSlow winner = %s, want %s", resBoundedDense.Winner.Name(), wantBetter.Name())
	}
}

func TestCalibrator_LiveEWMAFlipsOn3xSpeedShift_DeterministicIgnoresObservations(t *testing.T) {
	rawBytes := int64(128 << 10)
	fastestID := CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: ZSTDLevelFastest}
	defaultID := CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: ZSTDLevelDefault}

	cands := []CandidateObservation{
		{ID: CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: rawBytes, StoredPayloadBytes: rawBytes, SampleCount: 4},
		{ID: fastestID, RawBytes: rawBytes, StoredPayloadBytes: int64(float64(rawBytes) * 0.310), SampleCount: 4},
		{ID: defaultID, RawBytes: rawBytes, StoredPayloadBytes: int64(float64(rawBytes) * 0.300), SampleCount: 4},
	}

	liveCal := NewCalibrator(CalibrationLiveEWMA)
	detCal := NewCalibrator(CalibrationDeterministicPriors)

	// Baseline: deterministic priors pick zstd_fastest.
	resBase, err := CompeteCandidates(
		Intent{Goal: GoalBalanced, Tier: TierGen1WarmRewrite, BalanceProfile: BalanceBalancedPreferFast, Calibrator: liveCal, CalibrationMode: CalibrationLiveEWMA},
		StreamValueVLog, ObjectiveAuto, CompetitionLimits{}, 0, cands,
	)
	if err != nil {
		t.Fatalf("baseline error: %v", err)
	}
	if resBase.Winner != fastestID {
		t.Fatalf("baseline winner = %s, want %s", resBase.Winner.Name(), fastestID.Name())
	}

	// Simulate 3x faster host CPU via many EWMA observations.
	for i := 0; i < 40; i++ {
		liveCal.ObserveEncode(fastestID, rawBytes, 102_400) // 800 ns/KiB (3x faster than 2400)
		liveCal.ObserveEncode(defaultID, rawBytes, 320_000) // 2500 ns/KiB (3x faster than 7500)
		detCal.ObserveEncode(fastestID, rawBytes, 102_400)
		detCal.ObserveEncode(defaultID, rawBytes, 320_000)
	}

	resLive, err := CompeteCandidates(
		Intent{Goal: GoalBalanced, Tier: TierGen1WarmRewrite, BalanceProfile: BalanceBalancedPreferFast, Calibrator: liveCal, CalibrationMode: CalibrationLiveEWMA},
		StreamValueVLog, ObjectiveAuto, CompetitionLimits{}, 0, cands,
	)
	if err != nil {
		t.Fatalf("live EWMA error: %v", err)
	}
	if resLive.Winner != defaultID {
		t.Fatalf("live EWMA after 3x speedup winner = %s, want %s", resLive.Winner.Name(), defaultID.Name())
	}

	resDet, err := CompeteCandidates(
		Intent{Goal: GoalBalanced, Tier: TierGen1WarmRewrite, BalanceProfile: BalanceBalancedPreferFast, Calibrator: detCal, CalibrationMode: CalibrationDeterministicPriors},
		StreamValueVLog, ObjectiveAuto, CompetitionLimits{}, 0, cands,
	)
	if err != nil {
		t.Fatalf("deterministic priors error: %v", err)
	}
	if resDet.Winner != fastestID {
		t.Fatalf("deterministic priors winner = %s, want %s (must ignore observations)", resDet.Winner.Name(), fastestID.Name())
	}

	// Verify semantic monotonicity: if BalanceBalancedPreferFast chooses zstd_default
	// at 3x speedup, BalanceBalanced must also choose zstd_default (never invert).
	resBal, err := CompeteCandidates(
		Intent{Goal: GoalBalanced, Tier: TierGen1WarmRewrite, BalanceProfile: BalanceBalanced, Calibrator: liveCal, CalibrationMode: CalibrationLiveEWMA},
		StreamValueVLog, ObjectiveAuto, CompetitionLimits{}, 0, cands,
	)
	if err != nil {
		t.Fatalf("BalanceBalanced after 3x speedup error: %v", err)
	}
	if resBal.Winner != defaultID {
		t.Fatalf("BalanceBalanced after 3x speedup winner = %s, want %s (must not invert vs BalanceBalancedPreferFast)", resBal.Winner.Name(), defaultID.Name())
	}

	// Verify WorkingSetMemoryWeight monotonicity across profiles.
	wSpeed := BalanceObjectiveSpecForProfile(BalanceFastestPreferSpeed).WorkingSetMemoryWeight
	wRead := BalanceObjectiveSpecForProfile(BalanceReadLatency).WorkingSetMemoryWeight
	wPrefFast := BalanceObjectiveSpecForProfile(BalanceBalancedPreferFast).WorkingSetMemoryWeight
	wBal := BalanceObjectiveSpecForProfile(BalanceBalanced).WorkingSetMemoryWeight
	wReadHeavy := BalanceObjectiveSpecForProfile(BalanceReadHeavyFullSection).WorkingSetMemoryWeight
	wDense := BalanceObjectiveSpecForProfile(BalanceBestCompressionBoundedSlow).WorkingSetMemoryWeight
	if !(wSpeed >= wRead && wRead >= wPrefFast && wPrefFast >= wBal && wBal >= wReadHeavy && wReadHeavy >= wDense) {
		t.Fatalf("WorkingSetMemoryWeight not monotonic: speed=%v read=%v pref_fast=%v bal=%v read_heavy=%v dense=%v",
			wSpeed, wRead, wPrefFast, wBal, wReadHeavy, wDense)
	}
}

func TestZeroAllocs_CompeteCandidatesAndEligibleCodecs(t *testing.T) {
	const rawBytes = 64 << 10
	cands := []CandidateObservation{
		{ID: CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: rawBytes, StoredPayloadBytes: rawBytes, EncodeNs: 640, DecodeNs: 640, SampleCount: 4},
		{ID: CandidateID{Codec: valuelog.BlockCodecMinLZ}, RawBytes: rawBytes, StoredPayloadBytes: 24 << 10, EncodeNs: 41_600, DecodeNs: 16_640, SampleCount: 4},
		{ID: CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: ZSTDLevelFastest}, RawBytes: rawBytes, StoredPayloadBytes: 20 << 10, EncodeNs: 153_600, DecodeNs: 57_600, SampleCount: 4},
		{ID: CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: ZSTDLevelDefault}, RawBytes: rawBytes, StoredPayloadBytes: 19 << 10, EncodeNs: 480_000, DecodeNs: 67_200, SampleCount: 4},
	}
	intent := Intent{
		Goal:            GoalBalanced,
		Tier:            TierGen1WarmRewrite,
		BalanceProfile:  BalanceBalancedPreferFast,
		CalibrationMode: CalibrationDeterministicPriors,
	}
	var out [12]CodecDescriptor
	caps := StreamCapabilities{DictAvailable: true}

	if allocs := testing.AllocsPerRun(100, func() {
		_, err := CompeteCandidates(intent, StreamValueVLog, ObjectiveAuto, CompetitionLimits{}, 0, cands)
		if err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("CompeteCandidates allocs/run = %v, want 0", allocs)
	}

	if allocs := testing.AllocsPerRun(100, func() {
		n := EligibleCodecsForStream(StreamValueVLog, rawBytes, caps, out[:])
		if n == 0 {
			t.Fatal("expected eligible codecs")
		}
	}); allocs != 0 {
		t.Fatalf("EligibleCodecsForStream allocs/run = %v, want 0", allocs)
	}
}

func TestBalanceProfile_ParseFormatAndCode5Bit(t *testing.T) {
	cases := []struct {
		raw  string
		want BalanceProfile
	}{
		{"auto", BalanceAuto},
		{"fastest_prefer_speed", BalanceFastestPreferSpeed},
		{"write_speed", BalanceFastestPreferSpeed},
		{"speed", BalanceFastestPreferSpeed},
		{"read_latency", BalanceReadLatency},
		{"balanced_prefer_fast", BalanceBalancedPreferFast},
		{"balanced", BalanceBalanced},
		{"read_heavy_full_section", BalanceReadHeavyFullSection},
		{"best_compression_bounded_slow", BalanceBestCompressionBoundedSlow},
		{"storage_dense", BalanceBestCompressionBoundedSlow},
		{"density", BalanceBestCompressionBoundedSlow},
		{"archive", BalanceBestCompressionBoundedSlow},
		{"off", BalanceOff},
		{"none", BalanceOff},
		{"disabled", BalanceOff},
	}
	for _, tc := range cases {
		got, ok := ParseBalanceProfile(tc.raw)
		if !ok || got != tc.want {
			t.Fatalf("ParseBalanceProfile(%q) = (%v, %v), want (%v, true)", tc.raw, got, ok, tc.want)
		}
		if code := got.Code5Bit(); code > 0x1f {
			t.Fatalf("Code5Bit(%v) = %d exceeds 5 bits", got, code)
		}
		if roundtrip, ok := ParseBalanceProfile(got.String()); !ok || roundtrip != got {
			t.Fatalf("roundtrip %q failed: (%v, %v)", got.String(), roundtrip, ok)
		}
	}
}

func TestCOWDictLZ4CapabilityGate(t *testing.T) {
	dictLZ4 := CandidateID{Codec: valuelog.BlockCodecLZ4, IsDict: true}
	defaultIntent := Intent{Goal: GoalBalanced, Tier: TierGen1WarmRewrite}
	if reason := IsCandidateLegalForStream(defaultIntent, StreamValueVLog, dictLZ4, 16<<10, true); reason != CandidateExcludeNone {
		t.Fatalf("default dict_lz4 legality = %s, want none", reason)
	}
	disabledIntent := Intent{
		Goal:     GoalBalanced,
		Tier:     TierGen1WarmRewrite,
		Override: ExplicitOverride{DisableCOWDictLZ4: true},
	}
	if reason := IsCandidateLegalForStream(disabledIntent, StreamValueVLog, dictLZ4, 16<<10, true); reason != CandidateExcludeUnsupported {
		t.Fatalf("DisableCOWDictLZ4 dict_lz4 legality = %s, want unsupported", reason)
	}
}

func TestResolveBalanceObjective_AutoMappings(t *testing.T) {
	cases := []struct {
		name   string
		intent Intent
		role   SectionRole
		want   BalanceProfile
	}{
		{"gen0_value", Intent{Goal: GoalAuto, Tier: TierGen0HotValue}, SectionRoleDefault, BalanceFastestPreferSpeed},
		{"gen0_hot_leaf", Intent{Goal: GoalAuto, Tier: TierGen0HotLeaf}, SectionRoleDefault, BalanceReadLatency},
		{"gen1_col_l1", Intent{Goal: GoalAuto, Tier: TierGen1ColumnL1}, SectionRoleDataGranule, BalanceBalancedPreferFast},
		{"full_dict", Intent{Goal: GoalAuto, Tier: TierGen1ColumnL1}, SectionRoleFullDictionary, BalanceReadHeavyFullSection},
		{"gen1_warm", Intent{Goal: GoalAuto, Tier: TierGen1WarmRewrite}, SectionRoleDefault, BalanceBalanced},
		{"cold", Intent{Goal: GoalAuto, Tier: TierColdCompact}, SectionRoleDefault, BalanceBestCompressionBoundedSlow},
		{"off", Intent{Goal: GoalOff, Tier: TierColdCompact}, SectionRoleDefault, BalanceOff},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, _ := ResolveBalanceObjective(tc.intent, tc.role)
			if got != tc.want {
				t.Fatalf("ResolveBalanceObjective = %v, want %v", got, tc.want)
			}
		})
	}
}

func BenchmarkCompeteCandidatesWithProfile(b *testing.B) {
	const rawBytes = 64 << 10
	cands := []CandidateObservation{
		{ID: CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: rawBytes, StoredPayloadBytes: rawBytes, EncodeNs: 640, DecodeNs: 640, SampleCount: 4},
		{ID: CandidateID{Codec: valuelog.BlockCodecLZ4}, RawBytes: rawBytes, StoredPayloadBytes: 28 << 10, EncodeNs: 54_400, DecodeNs: 12_800, SampleCount: 4},
		{ID: CandidateID{Codec: valuelog.BlockCodecMinLZ}, RawBytes: rawBytes, StoredPayloadBytes: 24 << 10, EncodeNs: 41_600, DecodeNs: 16_640, SampleCount: 4},
		{ID: CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: ZSTDLevelFastest}, RawBytes: rawBytes, StoredPayloadBytes: 20 << 10, EncodeNs: 153_600, DecodeNs: 57_600, SampleCount: 4},
		{ID: CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: ZSTDLevelDefault}, RawBytes: rawBytes, StoredPayloadBytes: 19 << 10, EncodeNs: 480_000, DecodeNs: 67_200, SampleCount: 4},
	}
	intent := Intent{
		Goal:            GoalBalanced,
		Tier:            TierGen1WarmRewrite,
		BalanceProfile:  BalanceBalancedPreferFast,
		CalibrationMode: CalibrationDeterministicPriors,
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := CompeteCandidatesWithProfile(intent, StreamValueVLog, SectionRoleDefault, CompetitionLimits{}, 0, cands); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkCalibratorObserveAndLookup(b *testing.B) {
	cal := NewCalibrator(CalibrationLiveEWMA)
	id := CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: ZSTDLevelFastest}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		cal.ObserveEncode(id, 64<<10, 150_000)
		_, _ = cal.EffectiveCosts(id, 64<<10)
	}
}
