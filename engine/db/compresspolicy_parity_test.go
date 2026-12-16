package db

import (
	"testing"

	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/valuelog"
)

func TestLeafPageBlockCodecFromOptions_Gen0VsGen1TierDistinction(t *testing.T) {
	// Gen 0 hot leaf honors AllowOuterLeafZSTD=false by routing ZSTD to MinLZ,
	// whereas Gen 1 warm rewrite settles directly to ZSTD regardless of the
	// Gen 0 opt-in flag.
	gen0 := leafPageBlockCodecForTier(
		compresspolicy.TierGen0HotLeaf,
		CompressionGoalAuto,
		DurabilityDurable,
		ValueLogCompressionBlock,
		ValueLogAutoBalanced,
		ValueLogBlockZSTD,
		true,
		false,
		false,
	)
	if gen0 != valuelog.BlockCodecMinLZ {
		t.Fatalf("Gen 0 leaf codec with AllowOuterLeafZSTD=false = %v, want MinLZ", gen0)
	}

	gen0OptIn := leafPageBlockCodecForTier(
		compresspolicy.TierGen0HotLeaf,
		CompressionGoalAuto,
		DurabilityDurable,
		ValueLogCompressionBlock,
		ValueLogAutoBalanced,
		ValueLogBlockZSTD,
		true,
		true,
		false,
	)
	if gen0OptIn != valuelog.BlockCodecZSTD {
		t.Fatalf("Gen 0 leaf codec with AllowOuterLeafZSTD=true = %v, want ZSTD", gen0OptIn)
	}

	gen1 := leafPageBlockCodecFromOptionsWithZSTD(
		ValueLogCompressionBlock,
		ValueLogAutoBalanced,
		ValueLogBlockZSTD,
		true,
		false,
	)
	if gen1 != valuelog.BlockCodecZSTD {
		t.Fatalf("Gen 1 leaf codec with AllowOuterLeafZSTD=false = %v, want ZSTD", gen1)
	}
}

func TestCompressPolicyParity_DBTargetCodecIsZSTD(t *testing.T) {
	goals := []CompressionGoal{
		CompressionGoalAuto,
		CompressionGoalBalanced,
		CompressionGoalWriteSpeed,
		CompressionGoalReadLatency,
		CompressionGoalStorageDense,
		CompressionGoalOff,
	}
	modes := []ValueLogCompressionMode{
		0,
		ValueLogCompressionOff,
		ValueLogCompressionBlock,
		ValueLogCompressionDict,
		ValueLogCompressionAuto,
	}
	codecs := []ValueLogBlockCodec{
		ValueLogBlockSnappy,
		ValueLogBlockLZ4,
		ValueLogBlockZSTD,
		ValueLogBlockMinLZ,
	}
	autoPolicies := []ValueLogAutoPolicy{
		ValueLogAutoBalanced,
		ValueLogAutoThroughput,
		ValueLogAutoSize,
	}
	genPolicies := []ValueLogGenerationPolicy{
		ValueLogGenerationDefault,
		ValueLogGenerationOff,
		ValueLogGenerationHotWarmCold,
	}

	for _, goal := range goals {
		for _, mode := range modes {
			for _, codec := range codecs {
				for _, ap := range autoPolicies {
					for _, gp := range genPolicies {
						d := &DB{
							indexOuterLeavesInValueLog: true,
							valueLogCompressionGoal:    goal,
							valueLogCompression:        mode,
							valueLogBlockCodec:         codec,
							valueLogAutoPolicy:         ap,
							valueLogGenerationPolicy:   gp,
						}
						want := compresspolicy.TargetCodecIsZSTD(d.compressPolicyIntent(compresspolicy.TierGen1WarmRewrite))
						if got := d.leafGenerationPackTargetCodecIsZSTD(); got != want {
							t.Fatalf("goal=%s mode=%d codec=%d ap=%d gp=%d: leafGenerationPackTargetCodecIsZSTD=%t want %t",
								goal, mode, codec, ap, gp, got, want)
						}
						if got := d.valueLogRewriteTargetCodecIsZSTD(); got != want {
							t.Fatalf("goal=%s mode=%d codec=%d ap=%d gp=%d: valueLogRewriteTargetCodecIsZSTD=%t want %t",
								goal, mode, codec, ap, gp, got, want)
						}
					}
				}
			}
		}
	}
}
