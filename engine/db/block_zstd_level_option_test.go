package db

import (
	"testing"

	"github.com/tree-db/compress/zstd"
	"treedb.dev/internal/compresspolicy"
)

func TestValueLogBlockZSTDLevel_PolicyOverrideAndValidation(t *testing.T) {
	t.Run("invalid_level_rejected", func(t *testing.T) {
		opts := Options{
			Dir: t.TempDir(),
			ValueLog: ValueLogOptions{
				BlockZSTDLevel: zstd.EncoderLevel(99),
			},
		}
		if _, err := Open(opts); err == nil {
			t.Fatalf("expected error for invalid ValueLog.BlockZSTDLevel=99, got nil")
		}
	})

	t.Run("explicit_levels_override_goal_auto_warm_and_cold", func(t *testing.T) {
		levels := []struct {
			enc  zstd.EncoderLevel
			hint compresspolicy.ZSTDLevelHint
		}{
			{zstd.SpeedFastest, compresspolicy.ZSTDLevelFastest},
			{zstd.SpeedDefault, compresspolicy.ZSTDLevelDefault},
			{zstd.SpeedBetterCompression, compresspolicy.ZSTDLevelBetter},
			{zstd.SpeedBestCompression, compresspolicy.ZSTDLevelBest},
		}
		for _, tc := range levels {
			d := &DB{
				indexOuterLeavesInValueLog: true,
				valueLogCompressionGoal:    CompressionGoalAuto,
				valueLogCompression:        ValueLogCompressionBlock,
				valueLogBlockCodec:         ValueLogBlockZSTD,
				valueLogBlockZSTDLevel:     tc.enc,
			}
			for _, tier := range []compresspolicy.LifecycleTier{
				compresspolicy.TierGen0HotValue,
				compresspolicy.TierGen1WarmRewrite,
				compresspolicy.TierColdCompact,
			} {
				intent := d.compressPolicyIntent(tier)
				dec := compresspolicy.Resolve(intent, compresspolicy.StreamObservation{})
				if dec.ZSTDLevel != tc.hint {
					t.Fatalf("level=%v tier=%v: Resolve.ZSTDLevel=%v want %v", tc.enc, tier, dec.ZSTDLevel, tc.hint)
				}
				if got := zstdEncoderLevelFromPolicy(dec.ZSTDLevel); got != tc.enc {
					t.Fatalf("level=%v tier=%v: zstdEncoderLevelFromPolicy=%v want %v", tc.enc, tier, got, tc.enc)
				}
				_, _, promoLvl, _ := compresspolicy.PromotionTarget(intent)
				if promoLvl != tc.hint {
					t.Fatalf("level=%v tier=%v: PromotionTarget level=%v want %v", tc.enc, tier, promoLvl, tc.hint)
				}
			}
		}
	})
}
