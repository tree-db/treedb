package compresspolicy

import (
	"testing"

	"treedb.dev/internal/valuelog"
)

func TestPromotionTarget_TieredZSTDLevelsIncludingGoalAuto(t *testing.T) {
	legacyZSTDOverride := ExplicitOverride{
		HasMode:       true,
		Mode:          ModeBlock,
		HasBlockCodec: true,
		BlockCodec:    valuelog.BlockCodecZSTD,
		HasAutoPolicy: true,
		AutoPolicy:    AutoPolicyBalanced,
	}

	cases := []struct {
		name         string
		intent       Intent
		wantEnabled  bool
		wantCodec    valuelog.BlockCodec
		wantLevel    ZSTDLevelHint
		wantMinExtra float64
	}{
		{
			name:         "goal_auto_legacy_warm_gets_default_zstd",
			intent:       Intent{Goal: GoalAuto, Tier: TierGen1WarmRewrite, Override: legacyZSTDOverride},
			wantEnabled:  true,
			wantCodec:    valuelog.BlockCodecZSTD,
			wantLevel:    ZSTDLevelDefault,
			wantMinExtra: zstdMinExtraSaveBalanced,
		},
		{
			name:         "goal_auto_legacy_cold_gets_better_zstd",
			intent:       Intent{Goal: GoalAuto, Tier: TierColdCompact, Override: legacyZSTDOverride},
			wantEnabled:  true,
			wantCodec:    valuelog.BlockCodecZSTD,
			wantLevel:    ZSTDLevelBetter,
			wantMinExtra: zstdMinExtraSaveBalanced,
		},
		{
			name: "goal_auto_throughput_cold_keeps_throughput_margin",
			intent: Intent{
				Goal: GoalAuto,
				Tier: TierColdCompact,
				Override: ExplicitOverride{
					HasMode:       true,
					Mode:          ModeAuto,
					HasBlockCodec: true,
					BlockCodec:    valuelog.BlockCodecZSTD,
					HasAutoPolicy: true,
					AutoPolicy:    AutoPolicyThroughput,
				},
			},
			wantEnabled:  true,
			wantCodec:    valuelog.BlockCodecZSTD,
			wantLevel:    ZSTDLevelBetter,
			wantMinExtra: zstdMinExtraSaveReadLatency,
		},
		{
			name:         "goal_balanced_warm",
			intent:       Intent{Goal: GoalBalanced, Tier: TierGen1WarmRewrite},
			wantEnabled:  true,
			wantCodec:    valuelog.BlockCodecZSTD,
			wantLevel:    ZSTDLevelDefault,
			wantMinExtra: zstdMinExtraSaveBalanced,
		},
		{
			name:         "goal_balanced_cold",
			intent:       Intent{Goal: GoalBalanced, Tier: TierColdCompact},
			wantEnabled:  true,
			wantCodec:    valuelog.BlockCodecZSTD,
			wantLevel:    ZSTDLevelBetter,
			wantMinExtra: zstdMinExtraSaveStorageDense,
		},
		{
			name:         "goal_storage_dense_cold",
			intent:       Intent{Goal: GoalStorageDense, Tier: TierColdCompact},
			wantEnabled:  true,
			wantCodec:    valuelog.BlockCodecZSTD,
			wantLevel:    ZSTDLevelBetter,
			wantMinExtra: zstdMinExtraSaveStorageDense,
		},
		{
			name:         "goal_write_speed_cold",
			intent:       Intent{Goal: GoalWriteSpeed, Tier: TierColdCompact},
			wantEnabled:  true,
			wantCodec:    valuelog.BlockCodecZSTD,
			wantLevel:    ZSTDLevelDefault,
			wantMinExtra: zstdMinExtraSaveWriteSpeed,
		},
		{
			name:         "goal_read_latency_warm",
			intent:       Intent{Goal: GoalReadLatency, Tier: TierGen1WarmRewrite},
			wantEnabled:  true,
			wantCodec:    valuelog.BlockCodecMinLZ,
			wantLevel:    ZSTDLevelDefault,
			wantMinExtra: zstdMinExtraSaveReadLatency,
		},
		{
			name:        "goal_off",
			intent:      Intent{Goal: GoalOff, Tier: TierColdCompact},
			wantEnabled: false,
			wantCodec:   valuelog.BlockCodecNone,
			wantLevel:   ZSTDLevelFastest,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			enabled, codec, level, minExtra := PromotionTarget(tc.intent)
			if enabled != tc.wantEnabled || codec != tc.wantCodec || level != tc.wantLevel {
				t.Fatalf("PromotionTarget() = (%v, %v, %v, %.3f), want (%v, %v, %v, %.3f)",
					enabled, codec, level, minExtra, tc.wantEnabled, tc.wantCodec, tc.wantLevel, tc.wantMinExtra)
			}
			if tc.wantEnabled && (minExtra < tc.wantMinExtra-1e-9 || minExtra > tc.wantMinExtra+1e-9) {
				t.Fatalf("minExtraSave = %.4f, want %.4f", minExtra, tc.wantMinExtra)
			}
		})
	}
}

func TestPromotionCacheKey_DistinctAndFits13Bits(t *testing.T) {
	warmBalanced := PromotionCacheKey(Intent{Goal: GoalBalanced, Tier: TierGen1WarmRewrite})
	coldBalanced := PromotionCacheKey(Intent{Goal: GoalBalanced, Tier: TierColdCompact})
	warmWriteSpeed := PromotionCacheKey(Intent{Goal: GoalWriteSpeed, Tier: TierGen1WarmRewrite})
	coldWriteSpeed := PromotionCacheKey(Intent{Goal: GoalWriteSpeed, Tier: TierColdCompact})
	readLatency := PromotionCacheKey(Intent{Goal: GoalReadLatency, Tier: TierGen1WarmRewrite})

	keys := []uint16{warmBalanced, coldBalanced, warmWriteSpeed, coldWriteSpeed, readLatency}
	seen := make(map[uint16]bool, len(keys))
	for _, k := range keys {
		if k > 0x1FFF {
			t.Fatalf("cache key 0x%x exceeds 13-bit mask 0x1FFF", k)
		}
		if seen[k] {
			t.Fatalf("duplicate PromotionCacheKey 0x%x across distinct intents", k)
		}
		seen[k] = true
	}
}

func TestCompeteCandidates_PromotionParity(t *testing.T) {
	// Warm MinLZ incumbent upgraded to ZSTD when ZSTD beats MinLZ beyond margin.
	res, err := CompeteCandidates(
		Intent{Goal: GoalBalanced, Tier: TierGen1WarmRewrite},
		StreamValueVLog,
		ObjectiveAuto,
		CompetitionLimits{},
		0,
		[]CandidateObservation{
			{ID: CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: 100000, StoredPayloadBytes: 100000, SampleCount: 8},
			{ID: CandidateID{Codec: valuelog.BlockCodecMinLZ}, RawBytes: 100000, StoredPayloadBytes: 60000, SampleCount: 8, IsIncumbent: true},
			{ID: CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: ZSTDLevelDefault}, RawBytes: 100000, StoredPayloadBytes: 38000, SampleCount: 8},
		},
	)
	if err != nil {
		t.Fatalf("CompeteCandidates(upgrade): %v", err)
	}
	if res.Winner.Codec != valuelog.BlockCodecZSTD || res.KeptIncumbent {
		t.Fatalf("expected ZSTD upgrade, got %+v", res)
	}

	// Already-ZSTD incumbent kept when cold ZSTD probe saves < hysteresis margin.
	keepRes, err := CompeteCandidates(
		Intent{Goal: GoalStorageDense, Tier: TierColdCompact},
		StreamValueVLog,
		ObjectiveAuto,
		CompetitionLimits{},
		0,
		[]CandidateObservation{
			{ID: CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: 100000, StoredPayloadBytes: 100000, SampleCount: 8},
			{ID: CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: ZSTDLevelFastest}, RawBytes: 100000, StoredPayloadBytes: 40000, SampleCount: 8, IsIncumbent: true},
			{ID: CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: ZSTDLevelBetter}, RawBytes: 100000, StoredPayloadBytes: 39800, SampleCount: 8},
		},
	)
	if err != nil {
		t.Fatalf("CompeteCandidates(keep): %v", err)
	}
	if !keepRes.KeptIncumbent {
		t.Fatalf("expected incumbent ZSTD kept within hysteresis, got %+v", keepRes)
	}

	// Incompressible segment emits raw.
	rawRes, err := CompeteCandidates(
		Intent{Goal: GoalBalanced, Tier: TierGen1WarmRewrite},
		StreamValueVLog,
		ObjectiveAuto,
		CompetitionLimits{},
		0,
		[]CandidateObservation{
			{ID: CandidateID{Codec: valuelog.BlockCodecNone}, RawBytes: 100000, StoredPayloadBytes: 100000, SampleCount: 8},
			{ID: CandidateID{Codec: valuelog.BlockCodecMinLZ}, RawBytes: 100000, StoredPayloadBytes: 98000, SampleCount: 8, IsIncumbent: true},
			{ID: CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: ZSTDLevelDefault}, RawBytes: 100000, StoredPayloadBytes: 97000, SampleCount: 8},
		},
	)
	if err != nil {
		t.Fatalf("CompeteCandidates(raw): %v", err)
	}
	if !rawRes.Winner.IsRaw() {
		t.Fatalf("expected raw winner for incompressible segment, got %+v", rawRes)
	}
}

func TestAdmitDictionary_Rules(t *testing.T) {
	goodObs := DictVerificationObservation{
		RawBytes:        64 << 10,
		BestNoDictBytes: 24 << 10,
		DictBytes:       16 << 10, // 33% better than no-dict, 75% better than raw
		AvgRecordBytes:  4 << 10,
		SampleCount:     16,
	}

	cases := []struct {
		name      string
		intent    Intent
		obs       DictVerificationObservation
		wantAdmit bool
	}{
		{
			name:      "balanced_warm_admits_strong_dict",
			intent:    Intent{Goal: GoalBalanced, Tier: TierGen1WarmRewrite},
			obs:       goodObs,
			wantAdmit: true,
		},
		{
			name:      "storage_dense_cold_admits_strong_dict",
			intent:    Intent{Goal: GoalStorageDense, Tier: TierColdCompact},
			obs:       goodObs,
			wantAdmit: true,
		},
		{
			name:      "read_latency_rejects_dict",
			intent:    Intent{Goal: GoalReadLatency, Tier: TierGen1WarmRewrite},
			obs:       goodObs,
			wantAdmit: false,
		},
		{
			name:      "write_speed_rejects_dict",
			intent:    Intent{Goal: GoalWriteSpeed, Tier: TierColdCompact},
			obs:       goodObs,
			wantAdmit: false,
		},
		{
			name:      "goal_off_rejects_dict",
			intent:    Intent{Goal: GoalOff, Tier: TierColdCompact},
			obs:       goodObs,
			wantAdmit: false,
		},
		{
			name:   "avg_record_over_16kib_rejected",
			intent: Intent{Goal: GoalStorageDense, Tier: TierColdCompact},
			obs: DictVerificationObservation{
				RawBytes:        128 << 10,
				BestNoDictBytes: 40 << 10,
				DictBytes:       20 << 10,
				AvgRecordBytes:  (16 << 10) + 1,
				SampleCount:     8,
			},
			wantAdmit: false,
		},
		{
			name:   "derived_avg_record_over_16kib_rejected_when_field_zero",
			intent: Intent{Goal: GoalStorageDense, Tier: TierColdCompact},
			obs: DictVerificationObservation{
				RawBytes:        256 << 10,
				BestNoDictBytes: 40 << 10,
				DictBytes:       20 << 10,
				AvgRecordBytes:  0,
				SampleCount:     8, // 32 KiB derived avg > 16 KiB
			},
			wantAdmit: false,
		},
		{
			name:   "dict_above_85pct_raw_rejected",
			intent: Intent{Goal: GoalStorageDense, Tier: TierColdCompact},
			obs: DictVerificationObservation{
				RawBytes:        100000,
				BestNoDictBytes: 99000,
				DictBytes:       86000, // 0.86 >= 0.85
				AvgRecordBytes:  4096,
				SampleCount:     16,
			},
			wantAdmit: false,
		},
		{
			name:   "no_dict_codec_competitive_rejected_at_warm_10pct",
			intent: Intent{Goal: GoalBalanced, Tier: TierGen1WarmRewrite},
			obs: DictVerificationObservation{
				RawBytes:        100000,
				BestNoDictBytes: 40000,
				DictBytes:       38000, // only 5% better than no-dict < 10%
				AvgRecordBytes:  4096,
				SampleCount:     16,
			},
			wantAdmit: false,
		},
		{
			name:   "5pct_margin_admitted_at_cold_3pct",
			intent: Intent{Goal: GoalBalanced, Tier: TierColdCompact},
			obs: DictVerificationObservation{
				RawBytes:        100000,
				BestNoDictBytes: 40000,
				DictBytes:       38000, // 5% better than no-dict >= 3%
				AvgRecordBytes:  4096,
				SampleCount:     16,
			},
			wantAdmit: true,
		},
		{
			name:   "missing_no_dict_baseline_rejected",
			intent: Intent{Goal: GoalBalanced, Tier: TierColdCompact},
			obs: DictVerificationObservation{
				RawBytes:        100000,
				BestNoDictBytes: 0,
				DictBytes:       30000,
				AvgRecordBytes:  4096,
				SampleCount:     16,
			},
			wantAdmit: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := AdmitDictionary(tc.intent, tc.obs)
			if got.Admit != tc.wantAdmit {
				t.Fatalf("AdmitDictionary() = %+v, want admit=%v", got, tc.wantAdmit)
			}
		})
	}
}

func TestPromotionFunctions_ZeroAlloc(t *testing.T) {
	intent := Intent{Goal: GoalBalanced, Tier: TierGen1WarmRewrite}
	dictObs := DictVerificationObservation{
		RawBytes:        64 << 10,
		BestNoDictBytes: 24 << 10,
		DictBytes:       16 << 10,
		AvgRecordBytes:  4 << 10,
		SampleCount:     16,
	}
	if allocs := testing.AllocsPerRun(100, func() {
		_ = AdmitDictionary(intent, dictObs)
	}); allocs != 0 {
		t.Fatalf("AdmitDictionary allocs = %.1f, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(100, func() {
		_ = PromotionCacheKey(intent)
	}); allocs != 0 {
		t.Fatalf("PromotionCacheKey allocs = %.1f, want 0", allocs)
	}
}
