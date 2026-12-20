package compresspolicy

import (
	"errors"
	"math"
	"testing"

	"treedb.dev/internal/valuelog"
)

func TestAutoCandidateCompetition(t *testing.T) {
	t.Run("cold_cheapest_outside_single_promotion_target", func(t *testing.T) {
		coldIntent := Intent{
			Goal:       GoalStorageDense,
			Tier:       TierColdCompact,
			Durability: DurabilityStrictFsync,
		}
		res, err := CompeteCandidates(coldIntent, StreamValueVLog, ObjectiveNetBytesCold, CompetitionLimits{}, 0, []CandidateObservation{
			{ID: CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: 10000, HeaderBytes: 20, StoredPayloadBytes: 10000, SampleCount: 4},
			{ID: CandidateID{Codec: valuelog.BlockCodecSnappy}, RawBytes: 10000, HeaderBytes: 40, StoredPayloadBytes: 5200, SampleCount: 4},
			{ID: CandidateID{Codec: valuelog.BlockCodecLZ4}, RawBytes: 10000, HeaderBytes: 40, StoredPayloadBytes: 4800, SampleCount: 4},
			{ID: CandidateID{Codec: valuelog.BlockCodecMinLZ}, RawBytes: 10000, HeaderBytes: 40, StoredPayloadBytes: 4500, SampleCount: 4},
			{ID: CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: ZSTDLevelFastest}, RawBytes: 10000, HeaderBytes: 40, StoredPayloadBytes: 3400, SampleCount: 4},
			{ID: CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: ZSTDLevelDefault}, RawBytes: 10000, HeaderBytes: 40, StoredPayloadBytes: 3100, SampleCount: 4},
			{ID: CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: ZSTDLevelBetter}, RawBytes: 10000, HeaderBytes: 40, StoredPayloadBytes: 3000, SampleCount: 4},
			{ID: CandidateID{Codec: valuelog.BlockCodecZSTDByteSplit4}, RawBytes: 10000, HeaderBytes: 40, StoredPayloadBytes: 2200, SampleCount: 4},
			{ID: CandidateID{Codec: valuelog.BlockCodecLZ4, IsDict: true}, RawBytes: 10000, HeaderBytes: 40, StoredPayloadBytes: 2500, DictAvailable: true, SampleCount: 4},
		})
		if err != nil {
			t.Fatalf("CompeteCandidates: %v", err)
		}
		if res.Winner.Codec != valuelog.BlockCodecZSTDByteSplit4 || res.NetStoredBytes != 2240 {
			t.Fatalf("expected ZSTDByteSplit4 (2240 B) to beat single target ZSTD/Better (3040 B), got %+v", res)
		}
		if res.Counters.WinnerCodec != "zstd_bytesplit4" || res.Counters.HoldoffActive {
			t.Fatalf("unexpected 5-key counters: %+v", res.Counters)
		}
	})

	t.Run("dict_loses_after_amortized_storage_charge", func(t *testing.T) {
		intent := Intent{Goal: GoalBalanced, Tier: TierGen1WarmRewrite, Durability: DurabilityStrictFsync}

		// Legacy AdmitDictionary now charges optional DictStorageBytes.
		dictDec := AdmitDictionary(intent, DictVerificationObservation{
			RawBytes:         100000,
			BestNoDictBytes:  40000,
			DictBytes:        32000,
			DictStorageBytes: 16000, // net 48000 > best no-dict 40000
			AvgRecordBytes:   512,
			SampleCount:      195,
		})
		if dictDec.Admit {
			t.Fatalf("AdmitDictionary should reject dict whose amortized storage pushes net bytes past no-dict: %+v", dictDec)
		}

		// Unified CompeteCandidates agrees when charging AmortizedDictBytes.
		res, err := CompeteCandidates(intent, StreamValueVLog, ObjectiveNetBytesCold, CompetitionLimits{}, 0, []CandidateObservation{
			{ID: CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: ZSTDLevelDefault}, RawBytes: 100000, HeaderBytes: 100, StoredPayloadBytes: 40000, SampleCount: 8},
			{ID: CandidateID{Codec: valuelog.BlockCodecZSTD, IsDict: true}, RawBytes: 100000, HeaderBytes: 100, StoredPayloadBytes: 32000, AmortizedDictBytes: 16000, DictAvailable: true, SampleCount: 8},
			{ID: CandidateID{Codec: valuelog.BlockCodecLZ4, IsDict: true}, RawBytes: 100000, HeaderBytes: 100, StoredPayloadBytes: 36000, AmortizedDictBytes: 16000, DictAvailable: true, SampleCount: 8},
		})
		if err != nil {
			t.Fatalf("CompeteCandidates: %v", err)
		}
		if res.Winner.IsDict || res.Winner.Codec != valuelog.BlockCodecZSTD {
			t.Fatalf("expected non-dict ZSTD to beat dicts after storage charge, got %+v", res)
		}
	})

	t.Run("hot_candidate_excluded_by_read_amp_ceiling", func(t *testing.T) {
		intent := Intent{Goal: GoalWriteSpeed, Tier: TierGen0HotValue, Durability: DurabilityNoFsync}
		res, err := CompeteCandidates(intent, StreamValueVLog, ObjectiveThroughputHot, CompetitionLimits{MaxReadAmpFactor: 3.0}, 0, []CandidateObservation{
			{ID: CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: 10000, StoredPayloadBytes: 10000, EncodeNs: 500, DecodeNs: 500, ReadAmpFactor: 1.0, SampleCount: 8},
			{ID: CandidateID{Codec: valuelog.BlockCodecMinLZ}, RawBytes: 10000, StoredPayloadBytes: 4000, EncodeNs: 200, DecodeNs: 100, ReadAmpFactor: 6.5, SampleCount: 8},
			{ID: CandidateID{Codec: valuelog.BlockCodecLZ4}, RawBytes: 10000, StoredPayloadBytes: 4500, EncodeNs: 400, DecodeNs: 200, ReadAmpFactor: 2.0, SampleCount: 8},
		})
		if err != nil {
			t.Fatalf("CompeteCandidates: %v", err)
		}
		if res.Winner.Codec != valuelog.BlockCodecLZ4 || res.ExcludedCount != 1 {
			t.Fatalf("expected MinLZ excluded by read-amp ceiling and LZ4 selected, got %+v", res)
		}
	})

	t.Run("disallowed_dict_codecs_and_stream_legality", func(t *testing.T) {
		intent := Intent{Goal: GoalBalanced, Tier: TierGen1WarmRewrite, Durability: DurabilityStrictFsync}
		for _, illegal := range []CandidateID{
			{Codec: valuelog.BlockCodecMinLZ, IsDict: true},
			{Codec: valuelog.BlockCodecSnappy, IsDict: true},
			{Codec: valuelog.BlockCodecZSTDByteSplit4, IsDict: true},
		} {
			if reason := IsCandidateLegalForStream(intent, StreamValueVLog, illegal, 1024, true); reason != CandidateExcludeDictCodecIllegal {
				t.Fatalf("%+v reason=%s, want dict_codec_illegal", illegal, reason)
			}
		}
		// ByteSplit4 requires >= 4 bytes and 4-byte alignment.
		if reason := IsCandidateLegalForStream(intent, StreamValueVLog, CandidateID{Codec: valuelog.BlockCodecZSTDByteSplit4}, 1023, false); reason != CandidateExcludeAlignment {
			t.Fatalf("unaligned ByteSplit4 reason=%s, want alignment", reason)
		}
		// WAL forbids dicts and relaxed ZSTD.
		walRelaxed := Intent{Goal: GoalBalanced, Tier: TierGen0CommandWAL, Durability: DurabilityRelaxed}
		if reason := IsCandidateLegalForStream(walRelaxed, StreamWAL, CandidateID{Codec: valuelog.BlockCodecZSTD, IsDict: true}, 4096, true); reason != CandidateExcludeStreamIllegal {
			t.Fatalf("WAL dict reason=%s, want stream_illegal", reason)
		}
		if reason := IsCandidateLegalForStream(walRelaxed, StreamWAL, CandidateID{Codec: valuelog.BlockCodecZSTD}, 4096, false); reason != CandidateExcludePolicyDisallows {
			t.Fatalf("WAL relaxed ZSTD reason=%s, want policy_disallows", reason)
		}
		// Column stream forbids value-log dicts.
		if reason := IsCandidateLegalForStream(intent, StreamColumn, CandidateID{Codec: valuelog.BlockCodecLZ4, IsDict: true}, 4096, true); reason != CandidateExcludeStreamIllegal {
			t.Fatalf("column dict reason=%s, want stream_illegal", reason)
		}
	})

	t.Run("real_encode_error_surfaced_speculative_probe_excluded", func(t *testing.T) {
		intent := Intent{Goal: GoalBalanced, Tier: TierGen0HotValue, Durability: DurabilityStrictFsync}
		boom := errors.New("real encode failure")
		_, err := CompeteCandidates(intent, StreamValueVLog, ObjectiveBalanced, CompetitionLimits{}, 0, []CandidateObservation{
			{ID: CandidateID{Codec: valuelog.BlockCodecLZ4}, RawBytes: 1024, StoredPayloadBytes: 512, EncodeErr: boom, SampleCount: 1},
		})
		if !errors.Is(err, boom) {
			t.Fatalf("expected real EncodeErr %v to surface, got %v", boom, err)
		}

		res, err := CompeteCandidates(intent, StreamValueVLog, ObjectiveBalanced, CompetitionLimits{}, 0, []CandidateObservation{
			{ID: CandidateID{Codec: valuelog.BlockCodecZSTD}, RawBytes: 4096, StoredPayloadBytes: 1000, ProbeFailed: true, SampleCount: 4},
			{ID: CandidateID{Codec: valuelog.BlockCodecLZ4}, RawBytes: 4096, StoredPayloadBytes: 2000, EncodeNs: 500, SampleCount: 4},
		})
		if err != nil {
			t.Fatalf("unexpected error for ProbeFailed: %v", err)
		}
		if res.Winner.Codec != valuelog.BlockCodecLZ4 || res.ExcludedCount != 1 {
			t.Fatalf("expected ProbeFailed excluded and LZ4 selected, got %+v", res)
		}
	})

	t.Run("hysteresis_ties_incompressible_bypass_overflow_and_no_samples", func(t *testing.T) {
		coldIntent := Intent{Goal: GoalStorageDense, Tier: TierColdCompact, Durability: DurabilityStrictFsync}

		// Incumbent within 0.5% hysteresis retained.
		hyst, err := CompeteCandidates(coldIntent, StreamValueVLog, ObjectiveNetBytesCold, CompetitionLimits{}, 0, []CandidateObservation{
			{ID: CandidateID{Codec: valuelog.BlockCodecLZ4}, RawBytes: 100000, StoredPayloadBytes: 40000, IsIncumbent: true, SampleCount: 4},
			{ID: CandidateID{Codec: valuelog.BlockCodecZSTD}, RawBytes: 100000, StoredPayloadBytes: 39900, SampleCount: 4}, // 0.25% better
		})
		if err != nil || !hyst.KeptIncumbent || hyst.Winner.Codec != valuelog.BlockCodecLZ4 || hyst.SkipReason != "within_hysteresis" {
			t.Fatalf("expected incumbent retained within hysteresis, got %+v err=%v", hyst, err)
		}

		// Exact tie breaks deterministically by OrderRank (Snappy < LZ4 < MinLZ).
		tie, err := CompeteCandidates(coldIntent, StreamValueVLog, ObjectiveNetBytesCold, CompetitionLimits{}, 0, []CandidateObservation{
			{ID: CandidateID{Codec: valuelog.BlockCodecMinLZ}, RawBytes: 10000, StoredPayloadBytes: 4000, SampleCount: 4},
			{ID: CandidateID{Codec: valuelog.BlockCodecLZ4}, RawBytes: 10000, StoredPayloadBytes: 4000, SampleCount: 4},
		})
		if err != nil || tie.Winner.Codec != valuelog.BlockCodecLZ4 {
			t.Fatalf("expected deterministic tie break to LZ4, got %+v err=%v", tie, err)
		}

		// Incompressible streak triggers bypass + holdoff + periodic probe cadence.
		bypass, err := CompeteCandidates(coldIntent, StreamValueVLog, ObjectiveBalanced, CompetitionLimits{}, Gen0IncompressibleBypassStreak, nil)
		if err != nil || !bypass.BypassToOff || !bypass.HoldoffActive || bypass.HoldBytes == 0 || bypass.ProbeBytes == 0 {
			t.Fatalf("expected incompressible holdoff bypass, got %+v err=%v", bypass, err)
		}

		// Zero-length / no samples / NaN excluded safely -> no_valid_probe.
		empty, err := CompeteCandidates(coldIntent, StreamValueVLog, ObjectiveBalanced, CompetitionLimits{}, 0, []CandidateObservation{
			{ID: CandidateID{Codec: valuelog.BlockCodecLZ4}, RawBytes: 0, StoredPayloadBytes: 0, SampleCount: 4},
			{ID: CandidateID{Codec: valuelog.BlockCodecZSTD}, RawBytes: 4096, StoredPayloadBytes: 1000, SampleCount: 0},
			{ID: CandidateID{Codec: valuelog.BlockCodecMinLZ}, RawBytes: 4096, StoredPayloadBytes: 1000, ReadAmpFactor: math.NaN(), SampleCount: 4},
		})
		if err != nil || empty.WinnerIndex != -1 || empty.SkipReason != "no_valid_probe" || empty.ExcludedCount != 3 {
			t.Fatalf("expected safe raw fallback with no_valid_probe, got %+v err=%v", empty, err)
		}

		// Overflow-safe NetStoredBytes addition.
		ov := CandidateObservation{HeaderBytes: math.MaxInt64 - 10, StoredPayloadBytes: 100, AmortizedDictBytes: 100}
		if got := ov.NetStoredBytes(); got != math.MaxInt64 {
			t.Fatalf("NetStoredBytes overflowed: got %d want MaxInt64", got)
		}
	})

	t.Run("cache_key_invalidation_across_all_dimensions", func(t *testing.T) {
		baseIntent := Intent{Goal: GoalBalanced, Tier: TierGen0HotValue, Durability: DurabilityStrictFsync}
		base := BuildCompetitionCacheKey(baseIntent, StreamValueVLog, ObjectiveBalanced, 1, 32<<10, 8)
		variants := []struct {
			name string
			key  CompetitionCacheKey
		}{
			{"intent_goal", BuildCompetitionCacheKey(Intent{Goal: GoalStorageDense, Tier: TierGen0HotValue, Durability: DurabilityStrictFsync}, StreamValueVLog, ObjectiveBalanced, 1, 32<<10, 8)},
			{"generation_tier", BuildCompetitionCacheKey(Intent{Goal: GoalBalanced, Tier: TierColdCompact, Durability: DurabilityStrictFsync}, StreamValueVLog, ObjectiveBalanced, 1, 32<<10, 8)},
			{"stream_class", BuildCompetitionCacheKey(baseIntent, StreamLeafVLog, ObjectiveBalanced, 1, 32<<10, 8)},
			{"dict_generation", BuildCompetitionCacheKey(baseIntent, StreamValueVLog, ObjectiveBalanced, 2, 32<<10, 8)},
			{"geometry_target", BuildCompetitionCacheKey(baseIntent, StreamValueVLog, ObjectiveBalanced, 1, 64<<10, 8)},
			{"geometry_max_k", BuildCompetitionCacheKey(baseIntent, StreamValueVLog, ObjectiveBalanced, 1, 32<<10, 16)},
			{"objective", BuildCompetitionCacheKey(baseIntent, StreamValueVLog, ObjectiveNetBytesCold, 1, 32<<10, 8)},
		}
		for _, v := range variants {
			if v.key == base {
				t.Fatalf("cache key failed to invalidate on %s", v.name)
			}
		}

		// Verify CompetitionCache Lookup/Store hits cleanly and isolates changed keys.
		var cache CompetitionCache
		want := CompetitionResult{Winner: CandidateID{Codec: valuelog.BlockCodecLZ4}, WinnerIndex: 1}
		cache.Store(base, want)
		if got, ok := cache.Lookup(base); !ok || got.Winner != want.Winner {
			t.Fatalf("expected cache hit for base key, got ok=%v res=%+v", ok, got)
		}
		if _, ok := cache.Lookup(variants[0].key); ok {
			t.Fatalf("expected cache miss after goal change")
		}
	})

	t.Run("zero_alloc_guardrails", func(t *testing.T) {
		intent := Intent{Goal: GoalBalanced, Tier: TierGen0HotValue, Durability: DurabilityStrictFsync}
		key := BuildCompetitionCacheKey(intent, StreamValueVLog, ObjectiveBalanced, 1, 32<<10, 8)
		var cache CompetitionCache
		cands := maximalCandidateSet()
		res, err := CompeteCandidates(intent, StreamValueVLog, ObjectiveBalanced, CompetitionLimits{}, 0, cands)
		if err != nil {
			t.Fatal(err)
		}
		cache.Store(key, res)

		cachedAllocs := testing.AllocsPerRun(100, func() {
			if _, ok := cache.Lookup(key); !ok {
				t.Fatal("cache miss")
			}
		})
		if cachedAllocs != 0 {
			t.Fatalf("cached decision allocated %.1f allocs/op, want 0", cachedAllocs)
		}

		compAllocs := testing.AllocsPerRun(100, func() {
			if _, err := CompeteCandidates(intent, StreamValueVLog, ObjectiveBalanced, CompetitionLimits{}, 0, cands); err != nil {
				t.Fatal(err)
			}
		})
		if compAllocs != 0 {
			t.Fatalf("CompeteCandidates allocated %.1f allocs/op, want 0", compAllocs)
		}
	})

	t.Run("write_speed_allows_settled_zstd_only", func(t *testing.T) {
		zstd := CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: ZSTDLevelDefault}
		for _, tc := range []struct {
			name   string
			intent Intent
			stream StreamClass
			want   CandidateExclusionReason
		}{
			{name: "gen0_hot_value_excluded", intent: Intent{Goal: GoalWriteSpeed, Tier: TierGen0HotValue}, stream: StreamValueVLog, want: CandidateExcludePolicyDisallows},
			{name: "gen1_warm_rewrite_allowed", intent: Intent{Goal: GoalWriteSpeed, Tier: TierGen1WarmRewrite}, stream: StreamValueVLog, want: CandidateExcludeNone},
			{name: "gen1_column_l1_allowed", intent: Intent{Goal: GoalWriteSpeed, Tier: TierGen1ColumnL1}, stream: StreamColumn, want: CandidateExcludeNone},
			{name: "gen1_warm_rewrite_disabled_gen_excluded", intent: Intent{Goal: GoalWriteSpeed, Tier: TierGen1WarmRewrite, Override: ExplicitOverride{DisableGenerational: true}}, stream: StreamValueVLog, want: CandidateExcludePolicyDisallows},
			{name: "gen1_column_l1_disabled_gen_excluded", intent: Intent{Goal: GoalWriteSpeed, Tier: TierGen1ColumnL1, Override: ExplicitOverride{DisableGenerational: true}}, stream: StreamColumn, want: CandidateExcludePolicyDisallows},
			{name: "cold_compact_allowed", intent: Intent{Goal: GoalWriteSpeed, Tier: TierColdCompact}, stream: StreamValueVLog, want: CandidateExcludeNone},
			{name: "cold_compact_disabled_gen_allowed", intent: Intent{Goal: GoalWriteSpeed, Tier: TierColdCompact, Override: ExplicitOverride{DisableGenerational: true}}, stream: StreamValueVLog, want: CandidateExcludeNone},
			{name: "gen0_hot_leaf_opt_in_allowed", intent: Intent{Goal: GoalWriteSpeed, Tier: TierGen0HotLeaf, Override: ExplicitOverride{AllowOuterLeafZSTD: true}}, stream: StreamLeafVLog, want: CandidateExcludeNone},
			{name: "gen0_hot_leaf_default_excluded", intent: Intent{Goal: GoalWriteSpeed, Tier: TierGen0HotLeaf}, stream: StreamLeafVLog, want: CandidateExcludePolicyDisallows},
		} {
			if got := IsCandidateLegalForStream(tc.intent, tc.stream, zstd, 16384, false); got != tc.want {
				t.Fatalf("%s: got=%v want=%v", tc.name, got, tc.want)
			}
		}
	})

	t.Run("hot_value_minlz_override_before_codec_pin", func(t *testing.T) {
		hotOverride := Intent{
			Goal: GoalAuto,
			Tier: TierGen0HotValue,
			Override: ExplicitOverride{
				HasMode:          true,
				Mode:             ModeBlock,
				HasBlockCodec:    true,
				BlockCodec:       valuelog.BlockCodecZSTD,
				HotValueLogMinLZ: true,
			},
		}
		if got := IsCandidateLegalForStream(hotOverride, StreamValueVLog, CandidateID{Codec: valuelog.BlockCodecMinLZ}, 16384, false); got != CandidateExcludeNone {
			t.Fatalf("hot MinLZ override rejected MinLZ: %v", got)
		}
		if got := IsCandidateLegalForStream(hotOverride, StreamValueVLog, CandidateID{Codec: valuelog.BlockCodecZSTD}, 16384, false); got != CandidateExcludePolicyDisallows {
			t.Fatalf("hot MinLZ override allowed ZSTD: %v", got)
		}
		if got := IsCandidateLegalForStream(hotOverride, StreamValueVLog, CandidateID{Codec: valuelog.BlockCodecLZ4}, 16384, false); got != CandidateExcludePolicyDisallows {
			t.Fatalf("hot MinLZ override allowed LZ4: %v", got)
		}

		// With generational maintenance disabled, the ZSTD pin applies directly.
		genOff := hotOverride
		genOff.Override.DisableGenerational = true
		if got := IsCandidateLegalForStream(genOff, StreamValueVLog, CandidateID{Codec: valuelog.BlockCodecMinLZ}, 16384, false); got != CandidateExcludePolicyDisallows {
			t.Fatalf("DisableGenerational allowed MinLZ under ZSTD pin: %v", got)
		}
		if got := IsCandidateLegalForStream(genOff, StreamValueVLog, CandidateID{Codec: valuelog.BlockCodecZSTD}, 16384, false); got != CandidateExcludeNone {
			t.Fatalf("DisableGenerational rejected ZSTD under ZSTD pin: %v", got)
		}

		// At Gen 1, the ZSTD pin applies directly even with HotValueLogMinLZ.
		gen1 := hotOverride
		gen1.Tier = TierGen1WarmRewrite
		if got := IsCandidateLegalForStream(gen1, StreamValueVLog, CandidateID{Codec: valuelog.BlockCodecMinLZ}, 16384, false); got != CandidateExcludePolicyDisallows {
			t.Fatalf("Gen1 allowed MinLZ under ZSTD pin: %v", got)
		}
		if got := IsCandidateLegalForStream(gen1, StreamValueVLog, CandidateID{Codec: valuelog.BlockCodecZSTD}, 16384, false); got != CandidateExcludeNone {
			t.Fatalf("Gen1 rejected ZSTD under ZSTD pin: %v", got)
		}
	})

	t.Run("hot_leaf_fast_downgrade_before_codec_pin", func(t *testing.T) {
		hotLeaf := Intent{
			Goal: GoalAuto,
			Tier: TierGen0HotLeaf,
			Override: ExplicitOverride{
				HasMode:       true,
				Mode:          ModeBlock,
				HasBlockCodec: true,
				BlockCodec:    valuelog.BlockCodecZSTD,
			},
		}
		if got := IsCandidateLegalForStream(hotLeaf, StreamLeafVLog, CandidateID{Codec: valuelog.BlockCodecMinLZ}, 16384, false); got != CandidateExcludeNone {
			t.Fatalf("hot leaf downgrade rejected MinLZ: %v", got)
		}
		if got := IsCandidateLegalForStream(hotLeaf, StreamLeafVLog, CandidateID{Codec: valuelog.BlockCodecZSTD}, 16384, false); got != CandidateExcludePolicyDisallows {
			t.Fatalf("hot leaf downgrade allowed ZSTD without AllowOuterLeafZSTD: %v", got)
		}
		hotLeafNoMinLZ := hotLeaf
		hotLeafNoMinLZ.Override.DisableLeafHotMinLZ = true
		if got := IsCandidateLegalForStream(hotLeafNoMinLZ, StreamLeafVLog, CandidateID{Codec: valuelog.BlockCodecLZ4}, 16384, false); got != CandidateExcludeNone {
			t.Fatalf("hot leaf DisableLeafHotMinLZ rejected LZ4: %v", got)
		}
		if got := IsCandidateLegalForStream(hotLeafNoMinLZ, StreamLeafVLog, CandidateID{Codec: valuelog.BlockCodecMinLZ}, 16384, false); got != CandidateExcludePolicyDisallows {
			t.Fatalf("hot leaf DisableLeafHotMinLZ allowed MinLZ: %v", got)
		}
	})

	t.Run("expanding_incumbent_cannot_be_resurrected_by_hysteresis", func(t *testing.T) {
		intent := Intent{Goal: GoalBalanced, Tier: TierGen0HotValue, Durability: DurabilityStrictFsync}
		cands := []CandidateObservation{
			{ID: CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: 16384, HeaderBytes: 20, StoredPayloadBytes: 16384, EncodeNs: 50, SampleCount: 8},
			// Expanding compressed incumbent (net > raw) must be discarded before incumbent/hysteresis handling.
			{ID: CandidateID{Codec: valuelog.BlockCodecMinLZ}, RawBytes: 16384, HeaderBytes: 60, StoredPayloadBytes: 16500, EncodeNs: 200, DecodeNs: 100, IsIncumbent: true, SampleCount: 8},
		}
		res, err := CompeteCandidates(intent, StreamValueVLog, ObjectiveBalanced, CompetitionLimits{}, 0, cands)
		if err != nil {
			t.Fatalf("CompeteCandidates: %v", err)
		}
		if !res.Winner.IsRaw() || res.KeptIncumbent {
			t.Fatalf("expanding incumbent resurrected over raw: %+v", res)
		}
	})

	t.Run("block_only_mode_rejects_dict_candidates", func(t *testing.T) {
		blockMinLZ := Intent{
			Goal: GoalAuto,
			Tier: TierGen0HotValue,
			Override: ExplicitOverride{
				HasMode:       true,
				Mode:          ModeBlock,
				HasBlockCodec: true,
				BlockCodec:    valuelog.BlockCodecMinLZ,
			},
		}
		dictZSTD := CandidateID{Codec: valuelog.BlockCodecZSTD, IsDict: true}
		dictLZ4 := CandidateID{Codec: valuelog.BlockCodecLZ4, IsDict: true}
		if got := IsCandidateLegalForStream(blockMinLZ, StreamValueVLog, dictZSTD, 16384, true); got != CandidateExcludePolicyDisallows {
			t.Fatalf("ModeBlock allowed dict_zstd: %v", got)
		}
		if got := IsCandidateLegalForStream(blockMinLZ, StreamValueVLog, dictLZ4, 16384, true); got != CandidateExcludePolicyDisallows {
			t.Fatalf("ModeBlock allowed dict_lz4: %v", got)
		}
		blockNoPin := Intent{
			Goal:     GoalAuto,
			Tier:     TierGen0HotValue,
			Override: ExplicitOverride{HasMode: true, Mode: ModeBlock},
		}
		if got := IsCandidateLegalForStream(blockNoPin, StreamValueVLog, dictZSTD, 16384, true); got != CandidateExcludePolicyDisallows {
			t.Fatalf("ModeBlock (no codec pin) allowed dict_zstd: %v", got)
		}
		// CompeteCandidates must select MinLZ over an available dict_zstd under ModeBlock.
		cands := []CandidateObservation{
			{ID: CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: 16384, StoredPayloadBytes: 16384, EncodeNs: 500, SampleCount: 4},
			{ID: CandidateID{Codec: valuelog.BlockCodecMinLZ}, RawBytes: 16384, StoredPayloadBytes: 9000, EncodeNs: 600, SampleCount: 4},
			{ID: dictZSTD, RawBytes: 16384, StoredPayloadBytes: 4000, EncodeNs: 400, DictAvailable: true, SampleCount: 4},
		}
		res, err := CompeteCandidates(blockMinLZ, StreamValueVLog, ObjectiveBalanced, CompetitionLimits{}, 0, cands)
		if err != nil {
			t.Fatal(err)
		}
		if res.Winner.IsDict || res.Winner.Codec != valuelog.BlockCodecMinLZ {
			t.Fatalf("ModeBlock winner=%s want minlz", res.Winner.Name())
		}
	})

	t.Run("nonbeneficial_candidate_excluded_from_throughput_baseline", func(t *testing.T) {
		intent := Intent{Goal: GoalWriteSpeed, Tier: TierGen0HotValue}
		base := []CandidateObservation{
			{ID: CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: 1000, StoredPayloadBytes: 1000, EncodeNs: 1000, SampleCount: 4},
			{ID: CandidateID{Codec: valuelog.BlockCodecLZ4}, RawBytes: 1000, StoredPayloadBytes: 500, EncodeNs: 2000, SampleCount: 4},
		}
		baseRes, err := CompeteCandidates(intent, StreamValueVLog, ObjectiveThroughputHot, CompetitionLimits{}, 0, base)
		if err != nil {
			t.Fatal(err)
		}
		if !baseRes.Winner.IsRaw() {
			t.Fatalf("baseline winner=%s want raw", baseRes.Winner.Name())
		}

		// Adding a super-fast expanding MinLZ probe (1100 B at 10 ns) must NOT
		// skew fastestTP or change the winner from raw to LZ4.
		withExpanding := append(append([]CandidateObservation(nil), base...), CandidateObservation{
			ID:                 CandidateID{Codec: valuelog.BlockCodecMinLZ},
			RawBytes:           1000,
			StoredPayloadBytes: 1100,
			EncodeNs:           10,
			SampleCount:        4,
		})
		res, err := CompeteCandidates(intent, StreamValueVLog, ObjectiveThroughputHot, CompetitionLimits{}, 0, withExpanding)
		if err != nil {
			t.Fatal(err)
		}
		if !res.Winner.IsRaw() {
			t.Fatalf("expanding probe skewed winner to %s, want raw", res.Winner.Name())
		}
	})
}

func maximalCandidateSet() []CandidateObservation {
	return []CandidateObservation{
		{ID: CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: 16384, HeaderBytes: 20, StoredPayloadBytes: 16384, EncodeNs: 50, SampleCount: 8},
		{ID: CandidateID{Codec: valuelog.BlockCodecSnappy}, RawBytes: 16384, HeaderBytes: 60, StoredPayloadBytes: 9000, EncodeNs: 400, DecodeNs: 200, SampleCount: 8},
		{ID: CandidateID{Codec: valuelog.BlockCodecLZ4}, RawBytes: 16384, HeaderBytes: 60, StoredPayloadBytes: 8200, EncodeNs: 450, DecodeNs: 180, SampleCount: 8},
		{ID: CandidateID{Codec: valuelog.BlockCodecMinLZ}, RawBytes: 16384, HeaderBytes: 60, StoredPayloadBytes: 7900, EncodeNs: 350, DecodeNs: 140, SampleCount: 8, IsIncumbent: true},
		{ID: CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: ZSTDLevelFastest}, RawBytes: 16384, HeaderBytes: 60, StoredPayloadBytes: 6400, EncodeNs: 1200, DecodeNs: 400, SampleCount: 8},
		{ID: CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: ZSTDLevelDefault}, RawBytes: 16384, HeaderBytes: 60, StoredPayloadBytes: 5800, EncodeNs: 2500, DecodeNs: 450, SampleCount: 8},
		{ID: CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: ZSTDLevelBetter}, RawBytes: 16384, HeaderBytes: 60, StoredPayloadBytes: 5500, EncodeNs: 4800, DecodeNs: 500, SampleCount: 8},
		{ID: CandidateID{Codec: valuelog.BlockCodecZSTDByteSplit4}, RawBytes: 16384, HeaderBytes: 60, StoredPayloadBytes: 5200, EncodeNs: 2900, DecodeNs: 600, SampleCount: 8},
		{ID: CandidateID{Codec: valuelog.BlockCodecLZ4, IsDict: true}, RawBytes: 16384, HeaderBytes: 60, StoredPayloadBytes: 5900, AmortizedDictBytes: 1024, EncodeNs: 500, DecodeNs: 220, DictAvailable: true, SampleCount: 8},
		{ID: CandidateID{Codec: valuelog.BlockCodecZSTD, IsDict: true}, RawBytes: 16384, HeaderBytes: 60, StoredPayloadBytes: 4900, AmortizedDictBytes: 1024, EncodeNs: 1800, DecodeNs: 500, DictAvailable: true, SampleCount: 8},
	}
}

func BenchmarkAutoCandidateCompetition(b *testing.B) {
	intent := Intent{Goal: GoalBalanced, Tier: TierGen0HotValue, Durability: DurabilityStrictFsync}
	key := BuildCompetitionCacheKey(intent, StreamValueVLog, ObjectiveBalanced, 1, 32<<10, 8)
	cands := maximalCandidateSet()
	res, err := CompeteCandidates(intent, StreamValueVLog, ObjectiveBalanced, CompetitionLimits{}, 0, cands)
	if err != nil {
		b.Fatal(err)
	}
	var cache CompetitionCache
	cache.Store(key, res)

	b.Run("cached_fast_decision", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, ok := cache.Lookup(key); !ok {
				b.Fatal("cache miss")
			}
		}
	})

	b.Run("maximal_10_candidates", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := CompeteCandidates(intent, StreamValueVLog, ObjectiveBalanced, CompetitionLimits{}, 0, cands); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func TestIsCandidateLegalForStream_ExhaustivePolicyParity(t *testing.T) {
	goals := []CompressionGoal{GoalAuto, GoalBalanced, GoalWriteSpeed, GoalReadLatency, GoalStorageDense, GoalOff}
	tiers := []struct {
		tier   LifecycleTier
		stream StreamClass
	}{
		{TierGen0HotValue, StreamValueVLog},
		{TierGen0HotLeaf, StreamLeafVLog},
		{TierGen0CommandWAL, StreamWAL},
		{TierGen0ColumnL0, StreamColumn},
		{TierGen1WarmRewrite, StreamValueVLog},
		{TierGen1ColumnL1, StreamColumn},
		{TierColdCompact, StreamValueVLog},
	}
	modes := []struct {
		has  bool
		mode CompressionMode
	}{
		{false, ModeDefault},
		{true, ModeDefault},
		{true, ModeOff},
		{true, ModeBlock},
		{true, ModeDict},
		{true, ModeAuto},
	}
	codecs := []struct {
		has   bool
		codec valuelog.BlockCodec
	}{
		{false, valuelog.BlockCodecNone},
		{true, valuelog.BlockCodecSnappy},
		{true, valuelog.BlockCodecLZ4},
		{true, valuelog.BlockCodecMinLZ},
		{true, valuelog.BlockCodecZSTD},
		{true, valuelog.BlockCodecZSTDByteSplit4},
	}
	candCodecs := []valuelog.BlockCodec{
		valuelog.BlockCodecNone,
		valuelog.BlockCodecSnappy,
		valuelog.BlockCodecLZ4,
		valuelog.BlockCodecMinLZ,
		valuelog.BlockCodecZSTD,
		valuelog.BlockCodecZSTDByteSplit4,
	}
	bools := []bool{false, true}

	streamSupportsCodec := func(stream StreamClass, codec valuelog.BlockCodec, dur DurabilitySensitivity) bool {
		switch stream {
		case StreamWAL:
			return codec == valuelog.BlockCodecMinLZ || (codec == valuelog.BlockCodecZSTD && dur == DurabilityStrictFsync)
		case StreamColumn:
			return codec == valuelog.BlockCodecMinLZ || codec == valuelog.BlockCodecZSTD
		default:
			return codec != valuelog.BlockCodecNone
		}
	}

	var checks int
	for _, goal := range goals {
		for _, ts := range tiers {
			for _, m := range modes {
				for _, c := range codecs {
					for _, allowLeafZSTD := range bools {
						for _, disableLeafMinLZ := range bools {
							for _, hotValMinLZ := range bools {
								for _, disableGen := range bools {
									intent := Intent{
										Goal:       goal,
										Tier:       ts.tier,
										Durability: DurabilityStrictFsync,
										Override: ExplicitOverride{
											HasMode:             m.has,
											Mode:                m.mode,
											HasBlockCodec:       c.has,
											BlockCodec:          c.codec,
											AllowOuterLeafZSTD:  allowLeafZSTD,
											DisableLeafHotMinLZ: disableLeafMinLZ,
											HotValueLogMinLZ:    hotValMinLZ,
											DisableGenerational: disableGen,
										},
									}
									dec := Resolve(intent, StreamObservation{})

									// Invariant 1: Resolve's own codec is always legal when stream-legal.
									if dec.Enabled && streamSupportsCodec(ts.stream, dec.Codec, intent.Durability) {
										checks++
										if reason := IsCandidateLegalForStream(intent, ts.stream, CandidateID{Codec: dec.Codec}, 16, true); reason != CandidateExcludeNone {
											t.Fatalf("Resolve self-consistency failed: intent=%+v stream=%s dec.Codec=%v reason=%s",
												intent, ts.stream, dec.Codec, reason)
										}
									}

									// Invariant 2: dict legality parity with AllowsDict + ModeBlock + hot-leaf guard + explicit Auto codec family.
									if ts.stream == StreamValueVLog || ts.stream == StreamLeafVLog {
										checks++
										wantDict := AllowsDict(intent) &&
											!(goal == GoalAuto && m.has && m.mode == ModeBlock) &&
											!(ts.stream == StreamLeafVLog && isGen0Tier(ts.tier) && !allowLeafZSTD && goal != GoalStorageDense)
										if wantDict && goal == GoalAuto && (!m.has || m.mode == ModeDefault || m.mode == ModeAuto) && c.has && isExplicitAutoBlockCodec(c.codec) {
											family := c.codec
											if hotValueMinLZDowngradeActive(intent) {
												family = valuelog.BlockCodecMinLZ
											} else if ts.stream == StreamLeafVLog && isGen0Tier(ts.tier) && !allowLeafZSTD && IsZSTDCodec(family) {
												family = hotLeafFastCodec(intent.Override)
											}
											wantDict = candidateMatchesCodecFamily(family, CandidateID{Codec: valuelog.BlockCodecZSTD, IsDict: true})
										}
										gotDict := IsCandidateLegalForStream(intent, ts.stream, CandidateID{Codec: valuelog.BlockCodecZSTD, IsDict: true}, 16, true) == CandidateExcludeNone
										if gotDict != wantDict {
											t.Fatalf("dict parity mismatch: intent=%+v stream=%s got=%v want=%v (AllowsDict=%v)",
												intent, ts.stream, gotDict, wantDict, AllowsDict(intent))
										}
									}

									// Invariant 3: Gen0CandidateAllowed parity for non-ModeBlock / non-ModeDict / non-explicit-override cases.
									// Note: on StreamLeafVLog under GoalWriteSpeed/GoalReadLatency, IsCandidateLegalForStream
									// intentionally narrows non-ZSTD candidates strictly to hotLeafFastCodec (matching
									// resolveSemanticGoal), whereas Gen0CandidateAllowed also admits Snappy/LZ4.
									if (ts.stream == StreamValueVLog || ts.stream == StreamLeafVLog) &&
										isGen0Tier(ts.tier) &&
										!(m.has && (m.mode == ModeBlock || m.mode == ModeDict)) &&
										!(goal == GoalAuto && c.has && isExplicitAutoBlockCodec(c.codec)) {
										for _, cc := range candCodecs {
											if cc == valuelog.BlockCodecNone {
												continue
											}
											if ts.stream == StreamLeafVLog && (goal == GoalWriteSpeed || goal == GoalReadLatency) && !IsZSTDCodec(cc) && cc != hotLeafFastCodec(intent.Override) {
												continue
											}
											// Preserve Resolve self-consistency for legacy GoalAuto hot-leaf
											// overrides where policy_test.go pins dec.Codec explicitly (e.g.
											// gen0_leaf_auto_balanced_snappy_upgrades_to_zstd).
											if ts.stream == StreamLeafVLog && goal == GoalAuto && hasLegacyOverride(intent.Override) && dec.Enabled && cc == dec.Codec {
												continue
											}
											// Gen0CandidateAllowed keeps its legacy origin/main predicate
											// rejecting non-dict IsZSTDCodec(cand.Codec) for any IsZSTDCodec
											// BlockCodec pin under HotValueLogMinLZ, whereas Resolve (and
											// therefore IsCandidateLegalForStream, Invariant 1) applies
											// hotValueMinLZDowngradeActive only to BlockCodecZSTD.
											if ts.tier == TierGen0HotValue && goal == GoalAuto && hotValMinLZ && !disableGen && c.has && c.codec == valuelog.BlockCodecZSTDByteSplit4 && IsZSTDCodec(cc) {
												continue
											}
											checks++
											want := Gen0CandidateAllowed(intent, Gen0CandidateStats{Codec: cc})
											got := IsCandidateLegalForStream(intent, ts.stream, CandidateID{Codec: cc}, 16, true) == CandidateExcludeNone
											if got != want {
												t.Fatalf("Gen0CandidateAllowed parity mismatch: intent=%+v stream=%s codec=%v got=%v want=%v",
													intent, ts.stream, cc, got, want)
											}
										}
									}

									// Invariant 4: explicit GoalAuto + ModeBlock pins match the exact
									// wire codec resolved by Resolve (distinct ZSTD vs ZSTDByteSplit4,
									// while allowing different ZSTD levels of the same wire codec).
									if goal == GoalAuto && m.has && m.mode == ModeBlock && dec.Enabled && !hotValueMinLZDowngradeActive(intent) {
										for _, cc := range candCodecs {
											if cc == valuelog.BlockCodecNone || !streamSupportsCodec(ts.stream, cc, intent.Durability) {
												continue
											}
											checks++
											want := cc == dec.Codec
											got := IsCandidateLegalForStream(intent, ts.stream, CandidateID{Codec: cc}, 16, true) == CandidateExcludeNone
											if got != want {
												t.Fatalf("ModeBlock exact codec parity mismatch: intent=%+v stream=%s cand=%v dec.Codec=%v got=%v want=%v",
													intent, ts.stream, cc, dec.Codec, got, want)
											}
										}
									}
								}
							}
						}
					}
				}
			}
		}
	}
	t.Logf("verified %d exhaustive legality parity checks", checks)

	// Explicit regression checks for the two Codex P2 cases.
	t.Run("storage_dense_hot_leaf_allows_dict", func(t *testing.T) {
		intent := Intent{
			Goal:     GoalStorageDense,
			Tier:     TierGen0HotLeaf,
			Override: ExplicitOverride{AllowOuterLeafZSTD: false},
		}
		if reason := IsCandidateLegalForStream(intent, StreamLeafVLog, CandidateID{Codec: valuelog.BlockCodecZSTD, IsDict: true}, 4096, true); reason != CandidateExcludeNone {
			t.Fatalf("expected GoalStorageDense hot leaf to allow dict, got %s", reason)
		}
	})
	t.Run("hot_leaf_mode_block_preserves_explicit_fast_codec_pin", func(t *testing.T) {
		for _, pin := range []valuelog.BlockCodec{valuelog.BlockCodecLZ4, valuelog.BlockCodecSnappy} {
			intent := Intent{
				Goal: GoalAuto,
				Tier: TierGen0HotLeaf,
				Override: ExplicitOverride{
					HasMode:            true,
					Mode:               ModeBlock,
					HasBlockCodec:      true,
					BlockCodec:         pin,
					AllowOuterLeafZSTD: false,
				},
			}
			if reason := IsCandidateLegalForStream(intent, StreamLeafVLog, CandidateID{Codec: pin}, 4096, false); reason != CandidateExcludeNone {
				t.Fatalf("expected explicit hot-leaf ModeBlock pin %v to remain legal, got %s", pin, reason)
			}
			if reason := IsCandidateLegalForStream(intent, StreamLeafVLog, CandidateID{Codec: valuelog.BlockCodecMinLZ}, 4096, false); reason == CandidateExcludeNone {
				t.Fatalf("expected non-pinned MinLZ to be excluded when hot-leaf ModeBlock is pinned to %v", pin)
			}
		}
	})
	t.Run("cold_mode_block_exact_zstd_vs_bytesplit4_pin", func(t *testing.T) {
		zstdPin := Intent{
			Goal: GoalAuto,
			Tier: TierColdCompact,
			Override: ExplicitOverride{
				HasMode:       true,
				Mode:          ModeBlock,
				HasBlockCodec: true,
				BlockCodec:    valuelog.BlockCodecZSTD,
			},
		}
		if reason := IsCandidateLegalForStream(zstdPin, StreamValueVLog, CandidateID{Codec: valuelog.BlockCodecZSTDByteSplit4}, 4096, false); reason != CandidateExcludePolicyDisallows {
			t.Fatalf("expected plain ZSTD pin to reject ByteSplit4, got %s", reason)
		}
		for _, lvl := range []ZSTDLevelHint{ZSTDLevelFastest, ZSTDLevelDefault, ZSTDLevelBetter} {
			if reason := IsCandidateLegalForStream(zstdPin, StreamValueVLog, CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: lvl}, 4096, false); reason != CandidateExcludeNone {
				t.Fatalf("expected plain ZSTD pin to allow ZSTD level %s, got %s", lvl, reason)
			}
		}

		bsPin := zstdPin
		bsPin.Override.BlockCodec = valuelog.BlockCodecZSTDByteSplit4
		if reason := IsCandidateLegalForStream(bsPin, StreamValueVLog, CandidateID{Codec: valuelog.BlockCodecZSTD}, 4096, false); reason != CandidateExcludePolicyDisallows {
			t.Fatalf("expected ByteSplit4 pin to reject plain ZSTD, got %s", reason)
		}
		if reason := IsCandidateLegalForStream(bsPin, StreamValueVLog, CandidateID{Codec: valuelog.BlockCodecZSTDByteSplit4}, 4096, false); reason != CandidateExcludeNone {
			t.Fatalf("expected ByteSplit4 pin to allow ByteSplit4, got %s", reason)
		}
	})
	t.Run("coderabbit_cache_limits_epoch_order_and_disabled_encode_err", func(t *testing.T) {
		intent := Intent{Goal: GoalWriteSpeed, Tier: TierGen0HotValue}
		cands := []CandidateObservation{
			{ID: CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: 1000, StoredPayloadBytes: 1000, EncodeNs: 1000, SampleCount: 4},
			{ID: CandidateID{Codec: valuelog.BlockCodecLZ4}, RawBytes: 1000, StoredPayloadBytes: 500, EncodeNs: 500, ReadAmpFactor: 2.0, SampleCount: 4},
		}
		ep1 := CompetitionDecisionEpoch(0, cands)
		k1 := BuildCompetitionCacheKeyWithEpoch(intent, StreamValueVLog, ObjectiveThroughputHot, 1, 32<<10, 8, CompetitionLimits{MaxReadAmpFactor: 3.0}, ep1)
		// Same inputs, same epoch -> identical key (cache hit).
		if k1 != BuildCompetitionCacheKeyWithEpoch(intent, StreamValueVLog, ObjectiveThroughputHot, 1, 32<<10, 8, CompetitionLimits{MaxReadAmpFactor: 3.0}, ep1) {
			t.Fatal("expected identical cache key within same epoch and limits")
		}
		// Lowering read-amp ceiling invalidates cache key.
		kDrop := BuildCompetitionCacheKeyWithEpoch(intent, StreamValueVLog, ObjectiveThroughputHot, 1, 32<<10, 8, CompetitionLimits{MaxReadAmpFactor: 1.5}, ep1)
		if kDrop == k1 {
			t.Fatal("expected cache key to invalidate when MaxReadAmpFactor changes")
		}
		// Changing incompressible streak invalidates epoch.
		if CompetitionDecisionEpoch(3, cands) == ep1 {
			t.Fatal("expected decision epoch to change when incompressible streak changes")
		}
		// Reordering observations invalidates epoch (WinnerIndex addresses old slice).
		rev := []CandidateObservation{cands[1], cands[0]}
		if CompetitionDecisionEpoch(0, rev) == ep1 {
			t.Fatal("expected decision epoch to change when observation slice order changes")
		}
		// Zero-alloc check for CompetitionDecisionEpoch + BuildCompetitionCacheKeyWithEpoch.
		allocs := testing.AllocsPerRun(100, func() {
			ep := CompetitionDecisionEpoch(0, cands)
			_ = BuildCompetitionCacheKeyWithEpoch(intent, StreamValueVLog, ObjectiveThroughputHot, 1, 32<<10, 8, CompetitionLimits{MaxReadAmpFactor: 3.0}, ep)
		})
		if allocs != 0 {
			t.Fatalf("epoch + cache key allocated %.1f allocs/op, want 0", allocs)
		}

		// EncodeErr surfaced even under GoalOff and GoalAuto + ModeOff.
		sentinelErr := errors.New("real encode failure")
		errCands := []CandidateObservation{
			{ID: CandidateID{Codec: valuelog.BlockCodecZSTD}, RawBytes: 1000, StoredPayloadBytes: 500, EncodeNs: 500, SampleCount: 1, EncodeErr: sentinelErr},
		}
		if _, err := CompeteCandidates(Intent{Goal: GoalOff, Tier: TierGen0HotValue}, StreamValueVLog, ObjectiveAuto, CompetitionLimits{}, 0, errCands); !errors.Is(err, sentinelErr) {
			t.Fatalf("GoalOff swallowed EncodeErr: got %v want %v", err, sentinelErr)
		}
		if _, err := CompeteCandidates(Intent{Goal: GoalAuto, Tier: TierGen0HotValue, Override: ExplicitOverride{HasMode: true, Mode: ModeOff}}, StreamValueVLog, ObjectiveAuto, CompetitionLimits{}, 0, errCands); !errors.Is(err, sentinelErr) {
			t.Fatalf("ModeOff swallowed EncodeErr: got %v want %v", err, sentinelErr)
		}
		// Error-free disabled call still returns raw / policy_disabled.
		offRes, err := CompeteCandidates(Intent{Goal: GoalOff, Tier: TierGen0HotValue}, StreamValueVLog, ObjectiveAuto, CompetitionLimits{}, 0, cands)
		if err != nil || !offRes.Winner.IsRaw() || offRes.SkipReason != "policy_disabled" {
			t.Fatalf("error-free GoalOff unexpected: res=%+v err=%v", offRes, err)
		}
	})
	t.Run("coderabbit_order_independent_hot_tie_break", func(t *testing.T) {
		intent := Intent{Goal: GoalWriteSpeed, Tier: TierGen0HotValue}
		snappy := CandidateObservation{ID: CandidateID{Codec: valuelog.BlockCodecSnappy}, RawBytes: 1000, StoredPayloadBytes: 500, EncodeNs: 1_000_000_002, SampleCount: 4}
		lz4 := CandidateObservation{ID: CandidateID{Codec: valuelog.BlockCodecLZ4}, RawBytes: 1000, StoredPayloadBytes: 500, EncodeNs: 1_000_000_001, SampleCount: 4}
		minlz := CandidateObservation{ID: CandidateID{Codec: valuelog.BlockCodecMinLZ}, RawBytes: 1000, StoredPayloadBytes: 500, EncodeNs: 1_000_000_000, SampleCount: 4}

		orders := [][]CandidateObservation{
			{minlz, lz4, snappy},
			{snappy, lz4, minlz},
			{lz4, minlz, snappy},
			{lz4, snappy, minlz},
		}
		var first CandidateID
		for i, order := range orders {
			res, err := CompeteCandidates(intent, StreamValueVLog, ObjectiveThroughputHot, CompetitionLimits{}, 0, order)
			if err != nil {
				t.Fatal(err)
			}
			if i == 0 {
				first = res.Winner
			} else if res.Winner != first {
				t.Fatalf("order %d changed winner: got %s want %s", i, res.Winner.Name(), first.Name())
			}
		}
	})
	t.Run("coderabbit_gen0_candidate_allowed_legacy_zstd_rejection", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			intent Intent
		}{
			{
				name: "auto_policy_size",
				intent: Intent{
					Goal: GoalAuto,
					Tier: TierGen0HotValue,
					Override: ExplicitOverride{
						HotValueLogMinLZ: true,
						HasBlockCodec:    true,
						BlockCodec:       valuelog.BlockCodecZSTD,
						HasAutoPolicy:    true,
						AutoPolicy:       AutoPolicySize,
					},
				},
			},
			{
				name: "mode_dict",
				intent: Intent{
					Goal: GoalAuto,
					Tier: TierGen0HotValue,
					Override: ExplicitOverride{
						HotValueLogMinLZ: true,
						HasMode:          true,
						Mode:             ModeDict,
						HasBlockCodec:    true,
						BlockCodec:       valuelog.BlockCodecZSTD,
					},
				},
			},
			{
				name: "bytesplit4_pin",
				intent: Intent{
					Goal: GoalAuto,
					Tier: TierGen0HotValue,
					Override: ExplicitOverride{
						HotValueLogMinLZ: true,
						HasBlockCodec:    true,
						BlockCodec:       valuelog.BlockCodecZSTDByteSplit4,
					},
				},
			},
		} {
			if Gen0CandidateAllowed(tc.intent, Gen0CandidateStats{Codec: valuelog.BlockCodecZSTD}) {
				t.Fatalf("%s: expected Gen0CandidateAllowed to reject non-dict ZSTD", tc.name)
			}
			if Gen0CandidateAllowed(tc.intent, Gen0CandidateStats{Codec: valuelog.BlockCodecZSTDByteSplit4}) {
				t.Fatalf("%s: expected Gen0CandidateAllowed to reject non-dict ZSTDByteSplit4", tc.name)
			}
		}
	})
	t.Run("codex_alpha_mismatched_sample_sizes_cold", func(t *testing.T) {
		coldIntent := Intent{Goal: GoalStorageDense, Tier: TierColdCompact}
		// With raw baseline at 10,000B, LZ4 measured on only 1,000B must be excluded
		// as incomparable so it cannot beat MinLZ measured on 10,000B.
		res, err := CompeteCandidates(coldIntent, StreamValueVLog, ObjectiveNetBytesCold, CompetitionLimits{}, 0, []CandidateObservation{
			{ID: CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: 10000, HeaderBytes: 20, StoredPayloadBytes: 10000, SampleCount: 4},
			{ID: CandidateID{Codec: valuelog.BlockCodecLZ4}, RawBytes: 1000, HeaderBytes: 20, StoredPayloadBytes: 500, SampleCount: 4},
			{ID: CandidateID{Codec: valuelog.BlockCodecMinLZ}, RawBytes: 10000, HeaderBytes: 20, StoredPayloadBytes: 4000, SampleCount: 4},
		})
		if err != nil {
			t.Fatal(err)
		}
		if res.Winner.Codec != valuelog.BlockCodecMinLZ || res.ExcludedCount != 1 {
			t.Fatalf("expected MinLZ to beat excluded mismatched LZ4, got %+v", res)
		}
		// Without a raw baseline, mismatched sample sizes must fail closed regardless of slice order.
		noRaw, err := CompeteCandidates(coldIntent, StreamValueVLog, ObjectiveNetBytesCold, CompetitionLimits{}, 0, []CandidateObservation{
			{ID: CandidateID{Codec: valuelog.BlockCodecLZ4}, RawBytes: 1000, HeaderBytes: 20, StoredPayloadBytes: 500, SampleCount: 4},
			{ID: CandidateID{Codec: valuelog.BlockCodecMinLZ}, RawBytes: 10000, HeaderBytes: 20, StoredPayloadBytes: 4000, SampleCount: 4},
		})
		if err != nil {
			t.Fatal(err)
		}
		if !noRaw.Winner.IsRaw() || noRaw.SkipReason != "no_valid_probe" || noRaw.ExcludedCount != 2 {
			t.Fatalf("expected no_valid_probe on mismatched sizes without raw baseline, got %+v", noRaw)
		}
	})
	t.Run("codex_alpha_missing_stored_payload_excluded", func(t *testing.T) {
		coldIntent := Intent{Goal: GoalStorageDense, Tier: TierColdCompact}
		res, err := CompeteCandidates(coldIntent, StreamValueVLog, ObjectiveNetBytesCold, CompetitionLimits{}, 0, []CandidateObservation{
			{ID: CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: 10000, HeaderBytes: 20, StoredPayloadBytes: 10000, SampleCount: 4},
			{ID: CandidateID{Codec: valuelog.BlockCodecZSTD}, RawBytes: 10000, HeaderBytes: 20, StoredPayloadBytes: 0, SampleCount: 4},
			{ID: CandidateID{Codec: valuelog.BlockCodecLZ4}, RawBytes: 10000, HeaderBytes: 20, StoredPayloadBytes: 4500, SampleCount: 4},
		})
		if err != nil {
			t.Fatal(err)
		}
		if res.Winner.Codec != valuelog.BlockCodecLZ4 || res.ExcludedCount != 1 {
			t.Fatalf("expected zero-payload ZSTD to be excluded and LZ4 to win, got %+v", res)
		}
	})
	t.Run("codex_alpha_unmeasured_hot_cpu_and_decode_ceiling", func(t *testing.T) {
		hotIntent := Intent{Goal: GoalWriteSpeed, Tier: TierGen0HotValue}
		// Untimed compressed candidate must NOT be awarded fastestTP under hot objective;
		// raw baseline retains its explicit fallback when untimed.
		res, err := CompeteCandidates(hotIntent, StreamValueVLog, ObjectiveThroughputHot, CompetitionLimits{}, 0, []CandidateObservation{
			{ID: CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: 10000, StoredPayloadBytes: 10000, SampleCount: 4},
			{ID: CandidateID{Codec: valuelog.BlockCodecMinLZ}, RawBytes: 10000, StoredPayloadBytes: 3500, EncodeNs: 0, DecodeNs: 0, SampleCount: 4},
			{ID: CandidateID{Codec: valuelog.BlockCodecLZ4}, RawBytes: 10000, StoredPayloadBytes: 4500, EncodeNs: 1000, DecodeNs: 500, SampleCount: 4},
		})
		if err != nil {
			t.Fatal(err)
		}
		if res.Winner.Codec != valuelog.BlockCodecLZ4 || res.ExcludedCount != 1 {
			t.Fatalf("expected untimed MinLZ excluded and timed LZ4 to win, got %+v", res)
		}
		// Under an active decode ceiling, missing DecodeNs on a compressed candidate must exclude it.
		ceilRes, err := CompeteCandidates(hotIntent, StreamValueVLog, ObjectiveThroughputHot, CompetitionLimits{MaxDecodeNsPerByte: 0.2}, 0, []CandidateObservation{
			{ID: CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: 10000, StoredPayloadBytes: 10000, SampleCount: 4},
			{ID: CandidateID{Codec: valuelog.BlockCodecMinLZ}, RawBytes: 10000, StoredPayloadBytes: 3500, EncodeNs: 500, DecodeNs: 0, SampleCount: 4},
			{ID: CandidateID{Codec: valuelog.BlockCodecLZ4}, RawBytes: 10000, StoredPayloadBytes: 4500, EncodeNs: 1000, DecodeNs: 1000, SampleCount: 4},
		})
		if err != nil {
			t.Fatal(err)
		}
		if ceilRes.Winner.Codec != valuelog.BlockCodecLZ4 || ceilRes.ExcludedCount != 1 {
			t.Fatalf("expected MinLZ with missing DecodeNs excluded under decode ceiling, got %+v", ceilRes)
		}
	})
	t.Run("codex_alpha_column_stream_rejects_bytesplit4", func(t *testing.T) {
		intent := Intent{Goal: GoalStorageDense, Tier: TierColdCompact}
		if reason := IsCandidateLegalForStream(intent, StreamColumn, CandidateID{Codec: valuelog.BlockCodecZSTDByteSplit4}, 1024, true); reason != CandidateExcludeStreamIllegal {
			t.Fatalf("expected StreamColumn to reject ZSTDByteSplit4 as stream_illegal, got %s", reason)
		}
		if reason := IsCandidateLegalForStream(intent, StreamColumn, CandidateID{Codec: valuelog.BlockCodecZSTD}, 1024, true); reason != CandidateExcludeNone {
			t.Fatalf("expected StreamColumn to allow ZSTD, got %s", reason)
		}
		if reason := IsCandidateLegalForStream(intent, StreamColumn, CandidateID{Codec: valuelog.BlockCodecMinLZ}, 1024, true); reason != CandidateExcludeNone {
			t.Fatalf("expected StreamColumn to allow MinLZ, got %s", reason)
		}
	})
	t.Run("codex_alpha_r2_raw_payload_frame_k_tiebreak_and_fallback_reason", func(t *testing.T) {
		coldIntent := Intent{Goal: GoalStorageDense, Tier: TierColdCompact}
		// 1) Raw observation with omitted/truncated StoredPayloadBytes (< RawBytes) is excluded
		//    so it cannot beat a valid 4,000B LZ4 candidate.
		rawRes, err := CompeteCandidates(coldIntent, StreamValueVLog, ObjectiveNetBytesCold, CompetitionLimits{}, 0, []CandidateObservation{
			{ID: CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: 10000, HeaderBytes: 20, StoredPayloadBytes: 0, SampleCount: 4},
			{ID: CandidateID{Codec: valuelog.BlockCodecLZ4}, RawBytes: 10000, HeaderBytes: 20, StoredPayloadBytes: 4000, SampleCount: 4},
		})
		if err != nil {
			t.Fatal(err)
		}
		if rawRes.Winner.Codec != valuelog.BlockCodecLZ4 || rawRes.ExcludedCount != 1 {
			t.Fatalf("expected truncated raw payload excluded and LZ4 winner, got %+v", rawRes)
		}

		// 2) Value-log FrameK accepts MaxFrameK (255) and excludes MaxFrameK+1 (256).
		kRes, err := CompeteCandidates(coldIntent, StreamValueVLog, ObjectiveNetBytesCold, CompetitionLimits{}, 0, []CandidateObservation{
			{ID: CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: 10000, StoredPayloadBytes: 10000, FrameK: 0, SampleCount: 4},
			{ID: CandidateID{Codec: valuelog.BlockCodecLZ4}, RawBytes: 10000, StoredPayloadBytes: 4000, FrameK: valuelog.MaxFrameK, SampleCount: 4},
			{ID: CandidateID{Codec: valuelog.BlockCodecZSTD}, RawBytes: 10000, StoredPayloadBytes: 3000, FrameK: valuelog.MaxFrameK + 1, SampleCount: 4},
		})
		if err != nil {
			t.Fatal(err)
		}
		if kRes.Winner.Codec != valuelog.BlockCodecLZ4 || kRes.ExcludedCount != 1 {
			t.Fatalf("expected FrameK=%d accepted and FrameK=%d excluded, got %+v", valuelog.MaxFrameK, valuelog.MaxFrameK+1, kRes)
		}

		// 3) Deterministic secondary tie-break across equal-rank dict ZSTD encodings
		//    (legacy BlockCodecNone vs BlockCodecZSTD, both OrderRank == 9) and FrameK.
		legacyDict := CandidateObservation{ID: CandidateID{Codec: valuelog.BlockCodecNone, IsDict: true}, RawBytes: 10000, StoredPayloadBytes: 3000, FrameK: 8, DictAvailable: true, SampleCount: 4}
		zstdDict := CandidateObservation{ID: CandidateID{Codec: valuelog.BlockCodecZSTD, IsDict: true}, RawBytes: 10000, StoredPayloadBytes: 3000, FrameK: 4, DictAvailable: true, SampleCount: 4}
		rA, err := CompeteCandidates(coldIntent, StreamValueVLog, ObjectiveNetBytesCold, CompetitionLimits{}, 0, []CandidateObservation{legacyDict, zstdDict})
		if err != nil {
			t.Fatal(err)
		}
		rB, err := CompeteCandidates(coldIntent, StreamValueVLog, ObjectiveNetBytesCold, CompetitionLimits{}, 0, []CandidateObservation{zstdDict, legacyDict})
		if err != nil {
			t.Fatal(err)
		}
		if rA.Winner != rB.Winner || rA.Winner.Codec != valuelog.BlockCodecNone || !rA.Winner.IsDict {
			t.Fatalf("equal-rank tie-break was order-dependent: rA=%+v rB=%+v", rA, rB)
		}

		// 4) Sole surviving raw baseline with only failed/unsupported/ceiling-excluded compressed probes
		//    preserves bounded fallback SkipReason ("no_valid_probe") instead of "none".
		hotIntent := Intent{Goal: GoalWriteSpeed, Tier: TierGen0HotValue}
		fbRes, err := CompeteCandidates(hotIntent, StreamValueVLog, ObjectiveThroughputHot, CompetitionLimits{MaxReadAmpFactor: 2.0}, 0, []CandidateObservation{
			{ID: CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: 10000, StoredPayloadBytes: 10000, SampleCount: 4},
			{ID: CandidateID{Codec: valuelog.BlockCodecLZ4}, RawBytes: 10000, StoredPayloadBytes: 4000, EncodeNs: 500, ProbeFailed: true, SampleCount: 4},
			{ID: CandidateID{Codec: valuelog.BlockCodecSnappy}, RawBytes: 10000, StoredPayloadBytes: 4500, EncodeNs: 500, EncoderUnsupported: true, SampleCount: 4},
			{ID: CandidateID{Codec: valuelog.BlockCodecMinLZ}, RawBytes: 10000, StoredPayloadBytes: 3800, EncodeNs: 500, ReadAmpFactor: 5.0, SampleCount: 4},
		})
		if err != nil {
			t.Fatal(err)
		}
		if !fbRes.Winner.IsRaw() || fbRes.SkipReason != "no_valid_probe" || fbRes.Counters.SkipReason != "no_valid_probe" || fbRes.ExcludedCount != 3 {
			t.Fatalf("expected fallback skip_reason=no_valid_probe with 3 excluded probes, got %+v", fbRes)
		}
	})
	t.Run("codex_alpha_r3_invalid_obs_cannot_poison_baseline_and_negative_dict_storage", func(t *testing.T) {
		coldIntent := Intent{Goal: GoalStorageDense, Tier: TierColdCompact}
		// 1) Malformed 1,000B ZSTD (zero stored payload) must NOT poison baselineRaw against valid 10,000B LZ4.
		res, err := CompeteCandidates(coldIntent, StreamValueVLog, ObjectiveNetBytesCold, CompetitionLimits{}, 0, []CandidateObservation{
			{ID: CandidateID{Codec: valuelog.BlockCodecZSTD}, RawBytes: 1000, HeaderBytes: 20, StoredPayloadBytes: 0, SampleCount: 4},
			{ID: CandidateID{Codec: valuelog.BlockCodecLZ4}, RawBytes: 10000, HeaderBytes: 20, StoredPayloadBytes: 4000, SampleCount: 4},
		})
		if err != nil {
			t.Fatal(err)
		}
		if res.Winner.Codec != valuelog.BlockCodecLZ4 || res.ExcludedCount != 1 {
			t.Fatalf("expected malformed 1000B ZSTD ignored for baseline and 10000B LZ4 winner, got %+v", res)
		}

		// Invalid raw observation (truncated StoredPayloadBytes) with different RawBytes must NOT override valid 10,000B raw+LZ4.
		rawPoison, err := CompeteCandidates(coldIntent, StreamValueVLog, ObjectiveNetBytesCold, CompetitionLimits{}, 0, []CandidateObservation{
			{ID: CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: 1000, HeaderBytes: 20, StoredPayloadBytes: 100, SampleCount: 4},
			{ID: CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: 10000, HeaderBytes: 20, StoredPayloadBytes: 10000, SampleCount: 4},
			{ID: CandidateID{Codec: valuelog.BlockCodecLZ4}, RawBytes: 10000, HeaderBytes: 20, StoredPayloadBytes: 4000, SampleCount: 4},
		})
		if err != nil {
			t.Fatal(err)
		}
		if rawPoison.Winner.Codec != valuelog.BlockCodecLZ4 || rawPoison.ExcludedCount != 1 {
			t.Fatalf("expected invalid 1000B raw ignored for baseline and 10000B LZ4 winner, got %+v", rawPoison)
		}

		// 2) Negative DictStorageBytes must be rejected by AdmitDictionary so it cannot make a losing dict win.
		adm := AdmitDictionary(coldIntent, DictVerificationObservation{
			SampleCount:      8,
			RawBytes:         100000,
			DictBytes:        45000,
			DictStorageBytes: -10000,
			BestNoDictBytes:  40000,
		})
		if adm.Admit || adm.Reason != "invalid_dict_storage_bytes" {
			t.Fatalf("expected AdmitDictionary to reject negative DictStorageBytes, got %+v", adm)
		}
	})
	t.Run("codex_alpha_r4_raw_ceilings_and_encode_ns_required", func(t *testing.T) {
		hotIntent := Intent{Goal: GoalWriteSpeed, Tier: TierGen0HotValue}
		// 1a) Over-ceiling raw incumbent (ReadAmpFactor > MaxReadAmpFactor) loses to eligible LZ4.
		raRes, err := CompeteCandidates(hotIntent, StreamValueVLog, ObjectiveThroughputHot, CompetitionLimits{MaxReadAmpFactor: 2.0}, 0, []CandidateObservation{
			{ID: CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: 10000, StoredPayloadBytes: 10000, EncodeNs: 100, ReadAmpFactor: 4.0, IsIncumbent: true, SampleCount: 4},
			{ID: CandidateID{Codec: valuelog.BlockCodecLZ4}, RawBytes: 10000, StoredPayloadBytes: 4500, EncodeNs: 500, DecodeNs: 200, ReadAmpFactor: 1.5, SampleCount: 4},
		})
		if err != nil {
			t.Fatal(err)
		}
		if raRes.Winner.Codec != valuelog.BlockCodecLZ4 || raRes.ExcludedCount != 1 {
			t.Fatalf("expected over-read-amp raw incumbent excluded and LZ4 winner, got %+v", raRes)
		}

		// 1b) Over-ceiling raw incumbent (DecodeNs/RawBytes > MaxDecodeNsPerByte) loses to eligible LZ4.
		dcRes, err := CompeteCandidates(hotIntent, StreamValueVLog, ObjectiveThroughputHot, CompetitionLimits{MaxDecodeNsPerByte: 0.2}, 0, []CandidateObservation{
			{ID: CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: 10000, StoredPayloadBytes: 10000, EncodeNs: 100, DecodeNs: 5000, IsIncumbent: true, SampleCount: 4},
			{ID: CandidateID{Codec: valuelog.BlockCodecLZ4}, RawBytes: 10000, StoredPayloadBytes: 4500, EncodeNs: 500, DecodeNs: 500, SampleCount: 4},
		})
		if err != nil {
			t.Fatal(err)
		}
		if dcRes.Winner.Codec != valuelog.BlockCodecLZ4 || dcRes.ExcludedCount != 1 {
			t.Fatalf("expected over-decode-ceiling raw incumbent excluded and LZ4 winner, got %+v", dcRes)
		}

		// 2) Decode-only and train-only compressed candidates (EncodeNs == 0) must be excluded
		//    under both ObjectiveThroughputHot and ObjectiveBalanced.
		for _, obj := range []CompetitionObjective{ObjectiveThroughputHot, ObjectiveBalanced} {
			res, err := CompeteCandidates(hotIntent, StreamValueVLog, obj, CompetitionLimits{}, 0, []CandidateObservation{
				{ID: CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: 10000, StoredPayloadBytes: 10000, SampleCount: 4},
				{ID: CandidateID{Codec: valuelog.BlockCodecMinLZ}, RawBytes: 10000, StoredPayloadBytes: 3500, EncodeNs: 0, DecodeNs: 100, SampleCount: 4},
				{ID: CandidateID{Codec: valuelog.BlockCodecSnappy}, RawBytes: 10000, StoredPayloadBytes: 3500, EncodeNs: 0, TrainProbeNs: 100, SampleCount: 4},
				{ID: CandidateID{Codec: valuelog.BlockCodecLZ4}, RawBytes: 10000, StoredPayloadBytes: 4500, EncodeNs: 1000, DecodeNs: 500, SampleCount: 4},
			})
			if err != nil {
				t.Fatal(err)
			}
			if res.Winner.Codec != valuelog.BlockCodecLZ4 || res.ExcludedCount != 2 {
				t.Fatalf("obj=%s: expected decode-only and train-only excluded and LZ4 winner, got %+v", obj, res)
			}
		}
	})
	t.Run("codex_alpha_r5_auto_codec_family_and_framed_raw_baseline", func(t *testing.T) {
		// 1) GoalAuto + ModeAuto + HasBlockCodec=LZ4 restricts both dict and non-dict
		//    candidates to the LZ4 family (out-of-family ZSTD / dict_zstd excluded).
		lz4Auto := Intent{
			Goal: GoalAuto,
			Tier: TierColdCompact,
			Override: ExplicitOverride{
				HasMode:       true,
				Mode:          ModeAuto,
				HasBlockCodec: true,
				BlockCodec:    valuelog.BlockCodecLZ4,
			},
		}
		if reason := IsCandidateLegalForStream(lz4Auto, StreamValueVLog, CandidateID{Codec: valuelog.BlockCodecZSTD}, 10000, true); reason != CandidateExcludePolicyDisallows {
			t.Fatalf("expected ZSTD disallowed under GoalAuto+ModeAuto+LZ4, got %s", reason)
		}
		if reason := IsCandidateLegalForStream(lz4Auto, StreamValueVLog, CandidateID{Codec: valuelog.BlockCodecZSTD, IsDict: true}, 10000, true); reason != CandidateExcludePolicyDisallows {
			t.Fatalf("expected dict_zstd disallowed under GoalAuto+ModeAuto+LZ4, got %s", reason)
		}
		if reason := IsCandidateLegalForStream(lz4Auto, StreamValueVLog, CandidateID{Codec: valuelog.BlockCodecLZ4, IsDict: true}, 10000, true); reason != CandidateExcludeNone {
			t.Fatalf("expected dict_lz4 allowed under GoalAuto+ModeAuto+LZ4, got %s", reason)
		}
		famRes, err := CompeteCandidates(lz4Auto, StreamValueVLog, ObjectiveNetBytesCold, CompetitionLimits{}, 0, []CandidateObservation{
			{ID: CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: 10000, StoredPayloadBytes: 10000, SampleCount: 4},
			{ID: CandidateID{Codec: valuelog.BlockCodecZSTD}, RawBytes: 10000, StoredPayloadBytes: 2000, SampleCount: 4},
			{ID: CandidateID{Codec: valuelog.BlockCodecZSTD, IsDict: true}, RawBytes: 10000, StoredPayloadBytes: 1500, DictAvailable: true, SampleCount: 4},
			{ID: CandidateID{Codec: valuelog.BlockCodecLZ4}, RawBytes: 10000, StoredPayloadBytes: 4500, SampleCount: 4},
		})
		if err != nil {
			t.Fatal(err)
		}
		if famRes.Winner.Codec != valuelog.BlockCodecLZ4 || famRes.ExcludedCount != 2 {
			t.Fatalf("expected out-of-family ZSTD/dict_zstd excluded and LZ4 winner, got %+v", famRes)
		}

		// 2) Framed raw baseline (1000B payload + 100B header = 1100B) vs compressed
		//    (880B payload + 100B header = 980B) = 10.9% savings, passing 5% gate.
		coldIntent := Intent{Goal: GoalStorageDense, Tier: TierColdCompact}
		frameRes, err := CompeteCandidates(coldIntent, StreamValueVLog, ObjectiveNetBytesCold, CompetitionLimits{MinCompressibilitySave: 0.05}, 0, []CandidateObservation{
			{ID: CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: 1000, HeaderBytes: 100, StoredPayloadBytes: 1000, SampleCount: 4},
			{ID: CandidateID{Codec: valuelog.BlockCodecLZ4}, RawBytes: 1000, HeaderBytes: 100, StoredPayloadBytes: 880, SampleCount: 4},
		})
		if err != nil {
			t.Fatal(err)
		}
		if frameRes.Winner.Codec != valuelog.BlockCodecLZ4 {
			t.Fatalf("expected LZ4 (980B vs 1100B framed raw = 10.9%% save) to pass 5%% gate, got %+v", frameRes)
		}
		wantRatio := 980.0 / 1100.0
		if math.Abs(frameRes.NetRatio-wantRatio) > 1e-6 {
			t.Fatalf("NetRatio=%f want %f", frameRes.NetRatio, wantRatio)
		}
	})

	t.Run("mode_dict_prefers_available_dict_and_rejects_oversized_single_frame", func(t *testing.T) {
		// 1) Explicit GoalAuto + ModeDict must prefer an eligible dictionary
		//    candidate even when a non-dict candidate is smaller.
		dictIntent := Intent{
			Goal:       GoalAuto,
			Tier:       TierGen1WarmRewrite,
			Durability: DurabilityStrictFsync,
			Override: ExplicitOverride{
				HasMode: true,
				Mode:    ModeDict,
			},
		}
		dictRes, err := CompeteCandidates(dictIntent, StreamValueVLog, ObjectiveNetBytesCold, CompetitionLimits{}, 0, []CandidateObservation{
			{ID: CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: 10000, StoredPayloadBytes: 10000, SampleCount: 4},
			{ID: CandidateID{Codec: valuelog.BlockCodecMinLZ}, RawBytes: 10000, StoredPayloadBytes: 2000, IsIncumbent: true, SampleCount: 4},
			{ID: CandidateID{Codec: valuelog.BlockCodecZSTD, IsDict: true}, RawBytes: 10000, StoredPayloadBytes: 3500, DictAvailable: true, SampleCount: 4},
		})
		if err != nil {
			t.Fatal(err)
		}
		if !dictRes.Winner.IsDict || dictRes.Winner.Codec != valuelog.BlockCodecZSTD {
			t.Fatalf("expected available ZSTD-dict to win under ModeDict over smaller non-dict MinLZ, got %+v", dictRes)
		}
		// Fallback to block/raw when no dictionary is available.
		fallbackRes, err := CompeteCandidates(dictIntent, StreamValueVLog, ObjectiveNetBytesCold, CompetitionLimits{}, 0, []CandidateObservation{
			{ID: CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: 10000, StoredPayloadBytes: 10000, SampleCount: 4},
			{ID: CandidateID{Codec: valuelog.BlockCodecMinLZ}, RawBytes: 10000, StoredPayloadBytes: 2000, SampleCount: 4},
			{ID: CandidateID{Codec: valuelog.BlockCodecZSTD, IsDict: true}, RawBytes: 10000, StoredPayloadBytes: 3500, DictAvailable: false, SampleCount: 4},
		})
		if err != nil {
			t.Fatal(err)
		}
		if fallbackRes.Winner.IsDict || fallbackRes.Winner.Codec != valuelog.BlockCodecMinLZ {
			t.Fatalf("expected fallback to MinLZ when no dict is available under ModeDict, got %+v", fallbackRes)
		}
		// Under ModeDict with eligible dicts, an excluded ultra-fast raw
		// observation must not skew throughput normalization or flip the dict winner.
		withoutRaw, err := CompeteCandidates(dictIntent, StreamValueVLog, ObjectiveThroughputHot, CompetitionLimits{}, 0, []CandidateObservation{
			{ID: CandidateID{Codec: valuelog.BlockCodecLZ4, IsDict: true}, RawBytes: 10000, StoredPayloadBytes: 4000, EncodeNs: 1000, DictAvailable: true, SampleCount: 4},
			{ID: CandidateID{Codec: valuelog.BlockCodecZSTD, IsDict: true}, RawBytes: 10000, StoredPayloadBytes: 3000, EncodeNs: 10000, DictAvailable: true, SampleCount: 4},
		})
		if err != nil {
			t.Fatal(err)
		}
		withFastRaw, err := CompeteCandidates(dictIntent, StreamValueVLog, ObjectiveThroughputHot, CompetitionLimits{}, 0, []CandidateObservation{
			{ID: CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: 10000, StoredPayloadBytes: 10000, EncodeNs: 10, SampleCount: 4},
			{ID: CandidateID{Codec: valuelog.BlockCodecLZ4, IsDict: true}, RawBytes: 10000, StoredPayloadBytes: 4000, EncodeNs: 1000, DictAvailable: true, SampleCount: 4},
			{ID: CandidateID{Codec: valuelog.BlockCodecZSTD, IsDict: true}, RawBytes: 10000, StoredPayloadBytes: 3000, EncodeNs: 10000, DictAvailable: true, SampleCount: 4},
		})
		if err != nil {
			t.Fatal(err)
		}
		if withoutRaw.Winner != withFastRaw.Winner || !withFastRaw.Winner.IsDict || withFastRaw.Winner.Codec != valuelog.BlockCodecLZ4 || math.Abs(withoutRaw.Score-withFastRaw.Score) > 1e-12 {
			t.Fatalf("expected ultra-fast excluded raw obs not to flip ModeDict winner or score (without=%+v with=%+v)", withoutRaw, withFastRaw)
		}

		// 2) Value-log single-frame observations exceeding limits.MaxRecordSize
		//    (65 MiB) are rejected (including when FrameK == 0), while
		//    multi-frame aggregates stay allowed.
		const sixtyFiveMiB = 65 * 1024 * 1024
		coldIntent := Intent{Goal: GoalStorageDense, Tier: TierColdCompact, Durability: DurabilityStrictFsync}
		for _, stream := range []StreamClass{StreamValueVLog, StreamLeafVLog} {
			lim := normalizeCompetitionLimits(coldIntent, ObjectiveNetBytesCold, CompetitionLimits{})
			singleReason := validateCandidateObservationIntrinsic(coldIntent, stream, ObjectiveNetBytesCold, CandidateObservation{
				ID:                 CandidateID{Codec: valuelog.BlockCodecZSTD},
				RawBytes:           sixtyFiveMiB,
				StoredPayloadBytes: 1024,
				SampleCount:        1,
				FrameK:             4,
			}, lim)
			if singleReason != CandidateExcludeIncomparable {
				t.Fatalf("stream=%s: expected 65 MiB single-frame obs rejected as incomparable, got %s", stream, singleReason)
			}
			singleNoFrameKReason := validateCandidateObservationIntrinsic(coldIntent, stream, ObjectiveNetBytesCold, CandidateObservation{
				ID:                 CandidateID{Codec: valuelog.BlockCodecZSTD},
				RawBytes:           sixtyFiveMiB,
				StoredPayloadBytes: 1024,
				SampleCount:        1,
				FrameK:             0,
			}, lim)
			if singleNoFrameKReason != CandidateExcludeIncomparable {
				t.Fatalf("stream=%s: expected 65 MiB single-sample obs with FrameK=0 rejected as incomparable, got %s", stream, singleNoFrameKReason)
			}
			singleNetReason := validateCandidateObservationIntrinsic(coldIntent, stream, ObjectiveNetBytesCold, CandidateObservation{
				ID:                 CandidateID{Codec: valuelog.BlockCodecZSTD},
				RawBytes:           1024,
				HeaderBytes:        1024,
				StoredPayloadBytes: sixtyFiveMiB,
				SampleCount:        1,
				FrameK:             4,
			}, lim)
			if singleNetReason != CandidateExcludeIncomparable {
				t.Fatalf("stream=%s: expected 65 MiB single-frame net stored obs rejected as incomparable, got %s", stream, singleNetReason)
			}
			aggReason := validateCandidateObservationIntrinsic(coldIntent, stream, ObjectiveNetBytesCold, CandidateObservation{
				ID:                 CandidateID{Codec: valuelog.BlockCodecZSTD},
				RawBytes:           sixtyFiveMiB,
				StoredPayloadBytes: 1024,
				SampleCount:        8,
				FrameK:             4,
			}, lim)
			if aggReason != CandidateExcludeNone {
				t.Fatalf("stream=%s: expected 65 MiB multi-frame aggregate allowed, got %s", stream, aggReason)
			}
		}
	})
}

func TestCompeteCandidates_BalancedNeverLessSizeWeightedThanThroughputHot(t *testing.T) {
	cands := []CandidateObservation{
		{ID: CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: 10000, StoredPayloadBytes: 10000, EncodeNs: 1953, DecodeNs: 1953, SampleCount: 1},
		{ID: CandidateID{Codec: valuelog.BlockCodecMinLZ}, RawBytes: 10000, StoredPayloadBytes: 6500, EncodeNs: 2149, DecodeNs: 1953, SampleCount: 1},
	}
	for _, dur := range []DurabilitySensitivity{DurabilityNoFsync, DurabilityRelaxed, DurabilityStrictFsync} {
		rlIntent := Intent{Goal: GoalReadLatency, Tier: TierGen1ColumnL1, Durability: dur}
		wsIntent := Intent{Goal: GoalWriteSpeed, Tier: TierGen1ColumnL1, Durability: dur}
		rlRes, err := CompeteCandidates(rlIntent, StreamColumn, ObjectiveThroughputHot, CompetitionLimits{}, 0, cands)
		if err != nil {
			t.Fatalf("dur=%s read_latency: %v", dur, err)
		}
		wsRes, err := CompeteCandidates(wsIntent, StreamColumn, ObjectiveBalanced, CompetitionLimits{}, 0, cands)
		if err != nil {
			t.Fatalf("dur=%s write_speed: %v", dur, err)
		}
		if wsRes.NetStoredBytes > rlRes.NetStoredBytes {
			t.Fatalf("dur=%s non-monotonic: write_speed balanced (%s, %dB) > read_latency hot (%s, %dB)",
				dur, wsRes.Winner.Name(), wsRes.NetStoredBytes, rlRes.Winner.Name(), rlRes.NetStoredBytes)
		}
	}
}
