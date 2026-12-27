package compresspolicy

import (
	"math"
	"testing"

	"treedb.dev/internal/valuelog"
)

func TestColumnarEarlyExitConstants(t *testing.T) {
	if DefaultColumnarCheapSkipBytesPerRow != 0.15 {
		t.Fatalf("DefaultColumnarCheapSkipBytesPerRow=%v want 0.15", DefaultColumnarCheapSkipBytesPerRow)
	}
	if DefaultColumnarBalancedSkipZSTDRatio != 0.25 {
		t.Fatalf("DefaultColumnarBalancedSkipZSTDRatio=%v want 0.25", DefaultColumnarBalancedSkipZSTDRatio)
	}
	if DefaultColumnarSpeedSkipZSTDRatio != 0.60 {
		t.Fatalf("DefaultColumnarSpeedSkipZSTDRatio=%v want 0.60", DefaultColumnarSpeedSkipZSTDRatio)
	}
}

func TestShouldSkipExpensiveColumnarTrial(t *testing.T) {
	rawCand := CandidateID{Codec: valuelog.BlockCodecNone}
	minlzCand := CandidateID{Codec: valuelog.BlockCodecMinLZ}
	lz4Cand := CandidateID{Codec: valuelog.BlockCodecLZ4}
	snappyCand := CandidateID{Codec: valuelog.BlockCodecSnappy}
	zstdCand := CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: ZSTDLevelDefault}
	zstdByteSplitCand := CandidateID{Codec: valuelog.BlockCodecZSTDByteSplit4, ZSTDLevel: ZSTDLevelDefault}
	dictZSTDCand := CandidateID{Codec: valuelog.BlockCodecZSTD, IsDict: true}
	dictLegacyZSTDCand := CandidateID{Codec: valuelog.BlockCodecNone, IsDict: true}
	dictLZ4Cand := CandidateID{Codec: valuelog.BlockCodecLZ4, IsDict: true}
	customCand := CandidateID{CodecSlot: 7}

	tests := []struct {
		name            string
		goal            CompressionGoal
		obj             CompetitionObjective
		rawBytes        int64
		bestStoredBytes int64
		rowCount        int64
		cand            CandidateID
		wantSkip        bool
		wantReason      CandidateExclusionReason
	}{
		// Fail-open on invalid inputs.
		{name: "invalid_raw_zero", goal: GoalBalanced, obj: ObjectiveBalanced, rawBytes: 0, bestStoredBytes: 100, rowCount: 1000, cand: zstdCand, wantSkip: false, wantReason: CandidateExcludeNone},
		{name: "invalid_raw_neg", goal: GoalBalanced, obj: ObjectiveBalanced, rawBytes: -10, bestStoredBytes: 100, rowCount: 1000, cand: zstdCand, wantSkip: false, wantReason: CandidateExcludeNone},
		{name: "invalid_best_zero", goal: GoalBalanced, obj: ObjectiveBalanced, rawBytes: 1000, bestStoredBytes: 0, rowCount: 1000, cand: zstdCand, wantSkip: false, wantReason: CandidateExcludeNone},
		{name: "invalid_best_neg", goal: GoalBalanced, obj: ObjectiveBalanced, rawBytes: 1000, bestStoredBytes: -1, rowCount: 1000, cand: zstdCand, wantSkip: false, wantReason: CandidateExcludeNone},
		{name: "invalid_rows_zero", goal: GoalBalanced, obj: ObjectiveBalanced, rawBytes: 1000, bestStoredBytes: 100, rowCount: 0, cand: zstdCand, wantSkip: false, wantReason: CandidateExcludeNone},
		{name: "invalid_rows_neg", goal: GoalBalanced, obj: ObjectiveBalanced, rawBytes: 1000, bestStoredBytes: 100, rowCount: -5, cand: zstdCand, wantSkip: false, wantReason: CandidateExcludeNone},
		{name: "invalid_best_gt_raw", goal: GoalWriteSpeed, obj: ObjectiveThroughputHot, rawBytes: 1000, bestStoredBytes: 1001, rowCount: 10000, cand: zstdCand, wantSkip: false, wantReason: CandidateExcludeNone},
		{name: "invalid_inputs_fail_open_even_goal_off", goal: GoalOff, obj: ObjectiveAuto, rawBytes: 0, bestStoredBytes: 0, rowCount: 0, cand: zstdCand, wantSkip: false, wantReason: CandidateExcludeNone},

		// GoalOff always disallows when inputs are valid.
		{name: "goal_off_zstd", goal: GoalOff, obj: ObjectiveAuto, rawBytes: 1000, bestStoredBytes: 900, rowCount: 100, cand: zstdCand, wantSkip: true, wantReason: CandidateExcludePolicyDisallows},
		{name: "goal_off_wins_over_cold", goal: GoalOff, obj: ObjectiveNetBytesCold, rawBytes: 1000, bestStoredBytes: 100, rowCount: 1000, cand: zstdCand, wantSkip: true, wantReason: CandidateExcludePolicyDisallows},
		{name: "goal_off_minlz", goal: GoalOff, obj: ObjectiveThroughputHot, rawBytes: 1000, bestStoredBytes: 500, rowCount: 100, cand: minlzCand, wantSkip: true, wantReason: CandidateExcludePolicyDisallows},

		// GoalStorageDense and ObjectiveNetBytesCold never skip for floors.
		{name: "storage_dense_keeps_zstd_at_tiny_bpr", goal: GoalStorageDense, obj: ObjectiveAuto, rawBytes: 10000, bestStoredBytes: 100, rowCount: 10000, cand: zstdCand, wantSkip: false, wantReason: CandidateExcludeNone},
		{name: "storage_dense_wins_over_hot_obj", goal: GoalStorageDense, obj: ObjectiveThroughputHot, rawBytes: 10000, bestStoredBytes: 500, rowCount: 10000, cand: zstdCand, wantSkip: false, wantReason: CandidateExcludeNone},
		{name: "cold_obj_keeps_zstd_under_balanced", goal: GoalBalanced, obj: ObjectiveNetBytesCold, rawBytes: 10000, bestStoredBytes: 500, rowCount: 10000, cand: zstdCand, wantSkip: false, wantReason: CandidateExcludeNone},
		{name: "cold_obj_keeps_custom_under_auto", goal: GoalAuto, obj: ObjectiveNetBytesCold, rawBytes: 10000, bestStoredBytes: 100, rowCount: 10000, cand: customCand, wantSkip: false, wantReason: CandidateExcludeNone},
		{name: "cold_obj_keeps_zstd_under_read_latency", goal: GoalReadLatency, obj: ObjectiveNetBytesCold, rawBytes: 10000, bestStoredBytes: 500, rowCount: 10000, cand: zstdCand, wantSkip: false, wantReason: CandidateExcludeNone},
		{name: "cold_obj_keeps_zstd_under_write_speed", goal: GoalWriteSpeed, obj: ObjectiveNetBytesCold, rawBytes: 10000, bestStoredBytes: 500, rowCount: 10000, cand: zstdCand, wantSkip: false, wantReason: CandidateExcludeNone},

		// Raw is never skipped by cost/density floors.
		{name: "raw_never_skipped_balanced", goal: GoalBalanced, obj: ObjectiveBalanced, rawBytes: 10000, bestStoredBytes: 100, rowCount: 10000, cand: rawCand, wantSkip: false, wantReason: CandidateExcludeNone},
		{name: "raw_never_skipped_read_latency", goal: GoalReadLatency, obj: ObjectiveAuto, rawBytes: 10000, bestStoredBytes: 100, rowCount: 10000, cand: rawCand, wantSkip: false, wantReason: CandidateExcludeNone},
		{name: "raw_never_skipped_write_speed", goal: GoalWriteSpeed, obj: ObjectiveThroughputHot, rawBytes: 10000, bestStoredBytes: 100, rowCount: 10000, cand: rawCand, wantSkip: false, wantReason: CandidateExcludeNone},

		// GoalReadLatency skips ZSTD, ZSTDByteSplit4, and IsDict at <= 0.15 B/row or <= 0.60 ratio.
		{name: "read_latency_zstd_ratio_eq_060", goal: GoalReadLatency, obj: ObjectiveAuto, rawBytes: 1000, bestStoredBytes: 600, rowCount: 100, cand: zstdCand, wantSkip: true, wantReason: CandidateExcludeEncodeCeiling},
		{name: "read_latency_zstd_ratio_gt_060_bpr_gt_015", goal: GoalReadLatency, obj: ObjectiveAuto, rawBytes: 1000, bestStoredBytes: 601, rowCount: 100, cand: zstdCand, wantSkip: false, wantReason: CandidateExcludeNone},
		{name: "read_latency_bytesplit_ratio_le_060", goal: GoalReadLatency, obj: ObjectiveAuto, rawBytes: 1000, bestStoredBytes: 500, rowCount: 100, cand: zstdByteSplitCand, wantSkip: true, wantReason: CandidateExcludeEncodeCeiling},
		{name: "read_latency_dict_zstd_bpr_eq_015_high_ratio", goal: GoalReadLatency, obj: ObjectiveAuto, rawBytes: 100, bestStoredBytes: 90, rowCount: 600, cand: dictZSTDCand, wantSkip: true, wantReason: CandidateExcludeEncodeCeiling},
		{name: "read_latency_dict_lz4_bpr_le_015_wins_over_hot", goal: GoalReadLatency, obj: ObjectiveThroughputHot, rawBytes: 100, bestStoredBytes: 90, rowCount: 1000, cand: dictLZ4Cand, wantSkip: true, wantReason: CandidateExcludeEncodeCeiling},
		{name: "read_latency_dict_lz4_ratio_le_060", goal: GoalReadLatency, obj: ObjectiveAuto, rawBytes: 1000, bestStoredBytes: 600, rowCount: 100, cand: dictLZ4Cand, wantSkip: true, wantReason: CandidateExcludeEncodeCeiling},
		{name: "read_latency_dict_legacy_zstd_ratio_le_060", goal: GoalReadLatency, obj: ObjectiveAuto, rawBytes: 1000, bestStoredBytes: 550, rowCount: 100, cand: dictLegacyZSTDCand, wantSkip: true, wantReason: CandidateExcludeEncodeCeiling},
		{name: "read_latency_fast_minlz_allowed", goal: GoalReadLatency, obj: ObjectiveAuto, rawBytes: 1000, bestStoredBytes: 100, rowCount: 10000, cand: minlzCand, wantSkip: false, wantReason: CandidateExcludeNone},
		{name: "read_latency_custom_not_skipped", goal: GoalReadLatency, obj: ObjectiveAuto, rawBytes: 1000, bestStoredBytes: 100, rowCount: 10000, cand: customCand, wantSkip: false, wantReason: CandidateExcludeNone},

		// GoalWriteSpeed / ObjectiveThroughputHot skip ZSTD when ratio <= 0.60.
		{name: "write_speed_zstd_ratio_eq_060", goal: GoalWriteSpeed, obj: ObjectiveAuto, rawBytes: 1000, bestStoredBytes: 600, rowCount: 100, cand: zstdCand, wantSkip: true, wantReason: CandidateExcludeEncodeCeiling},
		{name: "write_speed_zstd_ratio_gt_060", goal: GoalWriteSpeed, obj: ObjectiveAuto, rawBytes: 1000, bestStoredBytes: 601, rowCount: 100, cand: zstdCand, wantSkip: false, wantReason: CandidateExcludeNone},
		{name: "write_speed_bytesplit_ratio_le_060", goal: GoalWriteSpeed, obj: ObjectiveAuto, rawBytes: 1000, bestStoredBytes: 500, rowCount: 100, cand: zstdByteSplitCand, wantSkip: true, wantReason: CandidateExcludeEncodeCeiling},
		{name: "write_speed_dict_legacy_zstd_ratio_le_060", goal: GoalWriteSpeed, obj: ObjectiveAuto, rawBytes: 1000, bestStoredBytes: 500, rowCount: 100, cand: dictLegacyZSTDCand, wantSkip: true, wantReason: CandidateExcludeEncodeCeiling},
		{name: "hot_obj_balanced_goal_uses_060", goal: GoalBalanced, obj: ObjectiveThroughputHot, rawBytes: 1000, bestStoredBytes: 550, rowCount: 100, cand: zstdCand, wantSkip: true, wantReason: CandidateExcludeEncodeCeiling},
		{name: "write_speed_does_not_skip_dict_lz4", goal: GoalWriteSpeed, obj: ObjectiveThroughputHot, rawBytes: 1000, bestStoredBytes: 100, rowCount: 10000, cand: dictLZ4Cand, wantSkip: false, wantReason: CandidateExcludeNone},
		{name: "write_speed_does_not_skip_custom", goal: GoalWriteSpeed, obj: ObjectiveThroughputHot, rawBytes: 1000, bestStoredBytes: 100, rowCount: 10000, cand: customCand, wantSkip: false, wantReason: CandidateExcludeNone},
		{name: "write_speed_does_not_skip_minlz", goal: GoalWriteSpeed, obj: ObjectiveThroughputHot, rawBytes: 1000, bestStoredBytes: 100, rowCount: 10000, cand: minlzCand, wantSkip: false, wantReason: CandidateExcludeNone},

		// GoalAuto / GoalBalanced / ObjectiveAuto / ObjectiveBalanced.
		{name: "auto_zstd_ratio_eq_025", goal: GoalAuto, obj: ObjectiveAuto, rawBytes: 1000, bestStoredBytes: 250, rowCount: 100, cand: zstdCand, wantSkip: true, wantReason: CandidateExcludeEncodeCeiling},
		{name: "auto_zstd_ratio_gt_025_bpr_gt_015", goal: GoalAuto, obj: ObjectiveAuto, rawBytes: 1000, bestStoredBytes: 251, rowCount: 100, cand: zstdCand, wantSkip: false, wantReason: CandidateExcludeNone},
		{name: "balanced_zstd_ratio_050_not_skipped", goal: GoalBalanced, obj: ObjectiveBalanced, rawBytes: 1000, bestStoredBytes: 500, rowCount: 100, cand: zstdCand, wantSkip: false, wantReason: CandidateExcludeNone},
		{name: "balanced_bytesplit_ratio_le_025", goal: GoalBalanced, obj: ObjectiveBalanced, rawBytes: 1000, bestStoredBytes: 200, rowCount: 100, cand: zstdByteSplitCand, wantSkip: true, wantReason: CandidateExcludeEncodeCeiling},
		{name: "balanced_custom_skipped_bpr_eq_015", goal: GoalBalanced, obj: ObjectiveBalanced, rawBytes: 1000, bestStoredBytes: 750, rowCount: 5000, cand: customCand, wantSkip: true, wantReason: CandidateExcludeEncodeCeiling},
		{name: "balanced_custom_kept_bpr_gt_015", goal: GoalBalanced, obj: ObjectiveBalanced, rawBytes: 1000, bestStoredBytes: 151, rowCount: 1000, cand: customCand, wantSkip: false, wantReason: CandidateExcludeNone},
		{name: "auto_dict_lz4_skipped_bpr_le_015", goal: GoalAuto, obj: ObjectiveBalanced, rawBytes: 1000, bestStoredBytes: 700, rowCount: 10000, cand: dictLZ4Cand, wantSkip: true, wantReason: CandidateExcludeEncodeCeiling},
		{name: "auto_dict_lz4_kept_ratio_020_bpr_gt_015", goal: GoalAuto, obj: ObjectiveBalanced, rawBytes: 1000, bestStoredBytes: 200, rowCount: 1000, cand: dictLZ4Cand, wantSkip: false, wantReason: CandidateExcludeNone},
		{name: "balanced_minlz_never_skipped_tiny_bpr", goal: GoalBalanced, obj: ObjectiveBalanced, rawBytes: 10000, bestStoredBytes: 100, rowCount: 10000, cand: minlzCand, wantSkip: false, wantReason: CandidateExcludeNone},
		{name: "balanced_lz4_never_skipped_tiny_bpr", goal: GoalBalanced, obj: ObjectiveBalanced, rawBytes: 10000, bestStoredBytes: 100, rowCount: 10000, cand: lz4Cand, wantSkip: false, wantReason: CandidateExcludeNone},
		{name: "balanced_snappy_never_skipped_tiny_bpr", goal: GoalBalanced, obj: ObjectiveBalanced, rawBytes: 10000, bestStoredBytes: 100, rowCount: 10000, cand: snappyCand, wantSkip: false, wantReason: CandidateExcludeNone},
		{name: "invalid_goal_treated_as_auto", goal: CompressionGoal(255), obj: ObjectiveAuto, rawBytes: 1000, bestStoredBytes: 250, rowCount: 100, cand: zstdCand, wantSkip: true, wantReason: CandidateExcludeEncodeCeiling},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			gotSkip, gotReason := ShouldSkipExpensiveColumnarTrial(tc.goal, tc.obj, tc.rawBytes, tc.bestStoredBytes, tc.rowCount, tc.cand)
			if gotSkip != tc.wantSkip || gotReason != tc.wantReason {
				t.Fatalf("got (%v, %s), want (%v, %s)", gotSkip, gotReason, tc.wantSkip, tc.wantReason)
			}
		})
	}
}

func TestFixedOverheadAmortizedRatio(t *testing.T) {
	tests := []struct {
		name               string
		rawBytes           int64
		sampleBytes        int64
		fixedOverheadBytes int64
		encodedSampleBytes int64
		want               float64
	}{
		// Invalid / fail-safe cases.
		{name: "raw_zero", rawBytes: 0, sampleBytes: 100, fixedOverheadBytes: 10, encodedSampleBytes: 50, want: 0},
		{name: "raw_neg", rawBytes: -100, sampleBytes: 100, fixedOverheadBytes: 10, encodedSampleBytes: 50, want: 0},
		{name: "sample_zero", rawBytes: 1000, sampleBytes: 0, fixedOverheadBytes: 10, encodedSampleBytes: 50, want: 0},
		{name: "sample_neg", rawBytes: 1000, sampleBytes: -10, fixedOverheadBytes: 10, encodedSampleBytes: 50, want: 0},
		{name: "overhead_neg", rawBytes: 1000, sampleBytes: 100, fixedOverheadBytes: -1, encodedSampleBytes: 50, want: 0},
		{name: "encoded_neg", rawBytes: 1000, sampleBytes: 100, fixedOverheadBytes: 10, encodedSampleBytes: -1, want: 0},
		{name: "projected_zero", rawBytes: 1000, sampleBytes: 100, fixedOverheadBytes: 0, encodedSampleBytes: 0, want: 0},

		// Valid projections.
		{name: "zero_overhead_2x", rawBytes: 1000, sampleBytes: 100, fixedOverheadBytes: 0, encodedSampleBytes: 50, want: 2.0},
		{name: "full_sample_with_overhead", rawBytes: 1000, sampleBytes: 1000, fixedOverheadBytes: 250, encodedSampleBytes: 250, want: 2.0},
		{name: "overhead_dominates_small_col", rawBytes: 1000, sampleBytes: 100, fixedOverheadBytes: 1500, encodedSampleBytes: 50, want: 0.5},
		{name: "overhead_amortizes_large_col", rawBytes: 100000, sampleBytes: 1000, fixedOverheadBytes: 1500, encodedSampleBytes: 200, want: 100000.0 / 21500.0},
		{name: "zero_encoded_positive_overhead", rawBytes: 4096, sampleBytes: 1024, fixedOverheadBytes: 64, encodedSampleBytes: 0, want: 64.0},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := FixedOverheadAmortizedRatio(tc.rawBytes, tc.sampleBytes, tc.fixedOverheadBytes, tc.encodedSampleBytes)
			if math.IsNaN(got) || math.IsInf(got, 0) {
				t.Fatalf("got non-finite %v", got)
			}
			if math.Abs(got-tc.want) > 1e-12 {
				t.Fatalf("got %.15g, want %.15g", got, tc.want)
			}
		})
	}
}

func TestEarlyExitHelpersZeroAlloc(t *testing.T) {
	zstdCand := CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: ZSTDLevelDefault}
	skipAllocs := testing.AllocsPerRun(1000, func() {
		_, _ = ShouldSkipExpensiveColumnarTrial(GoalBalanced, ObjectiveBalanced, 64<<10, 12<<10, 4096, zstdCand)
	})
	if skipAllocs != 0 {
		t.Fatalf("ShouldSkipExpensiveColumnarTrial allocs=%v want 0", skipAllocs)
	}
	ratioAllocs := testing.AllocsPerRun(1000, func() {
		_ = FixedOverheadAmortizedRatio(1<<20, 64<<10, 4096, 16<<10)
	})
	if ratioAllocs != 0 {
		t.Fatalf("FixedOverheadAmortizedRatio allocs=%v want 0", ratioAllocs)
	}
}

var (
	benchEarlyExitSkip   bool
	benchEarlyExitReason CandidateExclusionReason
)

func BenchmarkShouldSkipExpensiveColumnarTrial(b *testing.B) {
	zstdCand := CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: ZSTDLevelDefault}
	dictCand := CandidateID{Codec: valuelog.BlockCodecLZ4, IsDict: true}
	customCand := CandidateID{CodecSlot: 7}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		switch i & 3 {
		case 0:
			benchEarlyExitSkip, benchEarlyExitReason = ShouldSkipExpensiveColumnarTrial(GoalBalanced, ObjectiveBalanced, 64<<10, 14<<10, 4096, zstdCand)
		case 1:
			benchEarlyExitSkip, benchEarlyExitReason = ShouldSkipExpensiveColumnarTrial(GoalWriteSpeed, ObjectiveThroughputHot, 64<<10, 32<<10, 4096, zstdCand)
		case 2:
			benchEarlyExitSkip, benchEarlyExitReason = ShouldSkipExpensiveColumnarTrial(GoalReadLatency, ObjectiveAuto, 64<<10, 40<<10, 4096, dictCand)
		default:
			benchEarlyExitSkip, benchEarlyExitReason = ShouldSkipExpensiveColumnarTrial(GoalAuto, ObjectiveAuto, 64<<10, 4<<10, 32768, customCand)
		}
	}
}
