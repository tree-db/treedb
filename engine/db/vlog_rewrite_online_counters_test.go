package db

import (
	"testing"

	"github.com/tree-db/compress/zstd"
	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/valuelog"
)

func TestOnlineRewriteCounters_KeepCurrentAndHeterogeneousWinners(t *testing.T) {
	t.Run("keep_current_reports_retained_minlz_under_storage_dense", func(t *testing.T) {
		intent := compresspolicy.Intent{
			Goal: compresspolicy.GoalStorageDense,
			Tier: compresspolicy.TierColdCompact,
		}
		dec := compresspolicy.Resolve(intent, compresspolicy.StreamObservation{})
		promo := compresspolicy.PromotionDecision{
			Action:      compresspolicy.PromotionKeepCurrent,
			TargetCodec: valuelog.BlockCodecMinLZ,
		}
		skip, winnerEnabled, winnerCodec, winnerLevel := onlineRewriteDecisionSkipAndWinner(
			dec,
			map[uint32]compresspolicy.PromotionDecision{1: promo},
			promo,
			true,
			true,
			valuelog.BlockCodecZSTD,
			zstd.SpeedBetterCompression,
		)
		counters := buildOnlineRewriteCounters(intent, dec, promo, true, winnerEnabled, winnerCodec, winnerLevel, skip)
		if counters.EffectiveIntent != "value_vlog:net_bytes_cold" {
			t.Fatalf("EffectiveIntent=%q want value_vlog:net_bytes_cold", counters.EffectiveIntent)
		}
		if counters.WinnerCodec != "minlz" {
			t.Fatalf("WinnerCodec=%q want minlz for retained MinLZ incumbent under StorageDense", counters.WinnerCodec)
		}
		if counters.SkipReason != "none" {
			t.Fatalf("SkipReason=%q want none", counters.SkipReason)
		}
	})

	t.Run("heterogeneous_detected_for_matching_upgrade_action_with_different_codecs", func(t *testing.T) {
		intent := compresspolicy.Intent{
			Goal: compresspolicy.GoalStorageDense,
			Tier: compresspolicy.TierColdCompact,
		}
		dec := compresspolicy.Resolve(intent, compresspolicy.StreamObservation{})
		byFile := map[uint32]compresspolicy.PromotionDecision{
			1: {
				Action:          compresspolicy.PromotionUpgrade,
				TargetCodec:     valuelog.BlockCodecZSTD,
				TargetZSTDLevel: compresspolicy.ZSTDLevelBetter,
			},
			2: {
				Action:          compresspolicy.PromotionUpgrade,
				TargetCodec:     valuelog.BlockCodecZSTDByteSplit4,
				TargetZSTDLevel: compresspolicy.ZSTDLevelBetter,
			},
		}
		skip, winnerEnabled, winnerCodec, winnerLevel := onlineRewriteDecisionSkipAndWinner(
			dec,
			byFile,
			byFile[1],
			true,
			true,
			valuelog.BlockCodecZSTD,
			zstd.SpeedBetterCompression,
		)
		counters := buildOnlineRewriteCounters(intent, dec, byFile[1], true, winnerEnabled, winnerCodec, winnerLevel, skip)
		if counters.SkipReason != "heterogeneous_sources" {
			t.Fatalf("SkipReason=%q want heterogeneous_sources for ZSTD vs ZSTDByteSplit4 upgrades", counters.SkipReason)
		}
	})

	t.Run("heterogeneous_detected_for_matching_upgrade_action_with_different_zstd_levels", func(t *testing.T) {
		intent := compresspolicy.Intent{
			Goal: compresspolicy.GoalStorageDense,
			Tier: compresspolicy.TierColdCompact,
		}
		dec := compresspolicy.Resolve(intent, compresspolicy.StreamObservation{})
		byFile := map[uint32]compresspolicy.PromotionDecision{
			1: {
				Action:          compresspolicy.PromotionUpgrade,
				TargetCodec:     valuelog.BlockCodecZSTD,
				TargetZSTDLevel: compresspolicy.ZSTDLevelDefault,
			},
			2: {
				Action:          compresspolicy.PromotionUpgrade,
				TargetCodec:     valuelog.BlockCodecZSTD,
				TargetZSTDLevel: compresspolicy.ZSTDLevelBetter,
			},
		}
		skip, _, _, _ := onlineRewriteDecisionSkipAndWinner(
			dec,
			byFile,
			byFile[1],
			true,
			true,
			valuelog.BlockCodecZSTD,
			zstd.SpeedBetterCompression,
		)
		if skip != "heterogeneous_sources" {
			t.Fatalf("skip=%q want heterogeneous_sources for different ZSTD levels", skip)
		}
	})
}
