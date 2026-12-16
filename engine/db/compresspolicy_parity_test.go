package db

import (
	"bytes"
	"testing"

	"github.com/tree-db/compress/zstd"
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

func TestRewriteWriter_ReadLatencyBoundsFrameKAndRawBytes(t *testing.T) {
	dec := compresspolicy.Resolve(compresspolicy.Intent{
		Goal: compresspolicy.GoalReadLatency,
		Tier: compresspolicy.TierGen1WarmRewrite,
	}, compresspolicy.StreamObservation{})
	if dec.MaxFrameK != 8 || dec.TargetFrameBytes != 16<<10 {
		t.Fatalf("GoalReadLatency rewrite decision=(maxK=%d target=%d), want (8, 16KiB)", dec.MaxFrameK, dec.TargetFrameBytes)
	}

	dir := t.TempDir()
	w := newRewriteWriter(dir, 0, 0, 0)
	w.blockCompression = dec.Enabled
	w.blockCodec = dec.Codec
	w.blockBatchMaxKLimit = dec.MaxFrameK
	w.blockBatchMaxRawCap = dec.TargetFrameBytes
	if err := w.ensureWriter(); err != nil {
		t.Fatalf("ensureWriter: %v", err)
	}
	defer func() { _ = w.Close() }()

	if got := w.blockBatchMaxRawBytes(); got != 16<<10 {
		t.Fatalf("blockBatchMaxRawBytes()=%d want %d", got, 16<<10)
	}
	payload := bytes.Repeat([]byte("a"), 256)
	for i := 1; i <= 20; i++ {
		if _, err := w.appendBlockValue(uint64(i), payload); err != nil {
			t.Fatalf("appendBlockValue(%d): %v", i, err)
		}
		if len(w.pendingBlockRecords) > dec.MaxFrameK {
			t.Fatalf("pendingBlockRecords=%d exceeded GoalReadLatency MaxFrameK=%d at record %d",
				len(w.pendingBlockRecords), dec.MaxFrameK, i)
		}
	}
	if err := w.flushPendingBatches(); err != nil {
		t.Fatalf("flushPendingBatches: %v", err)
	}
}

func TestRewriteWriter_PropagatesBlockZSTDLevelAndClone(t *testing.T) {
	cases := []struct {
		name      string
		goal      CompressionGoal
		tier      compresspolicy.LifecycleTier
		wantLevel zstd.EncoderLevel
	}{
		{
			name:      "legacy_goal_auto_warm_keeps_fastest_parity",
			goal:      CompressionGoalAuto,
			tier:      compresspolicy.TierGen1WarmRewrite,
			wantLevel: zstd.SpeedFastest,
		},
		{
			name:      "legacy_goal_auto_cold_keeps_fastest_parity",
			goal:      CompressionGoalAuto,
			tier:      compresspolicy.TierColdCompact,
			wantLevel: zstd.SpeedFastest,
		},
		{
			name:      "goal_storage_dense_warm_uses_default",
			goal:      CompressionGoalStorageDense,
			tier:      compresspolicy.TierGen1WarmRewrite,
			wantLevel: zstd.SpeedDefault,
		},
		{
			name:      "goal_storage_dense_cold_uses_better",
			goal:      CompressionGoalStorageDense,
			tier:      compresspolicy.TierColdCompact,
			wantLevel: zstd.SpeedBetterCompression,
		},
		{
			name:      "goal_balanced_warm_uses_default",
			goal:      CompressionGoalBalanced,
			tier:      compresspolicy.TierGen1WarmRewrite,
			wantLevel: zstd.SpeedDefault,
		},
		{
			name:      "goal_balanced_cold_uses_better",
			goal:      CompressionGoalBalanced,
			tier:      compresspolicy.TierColdCompact,
			wantLevel: zstd.SpeedBetterCompression,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d := &DB{
				indexOuterLeavesInValueLog: true,
				valueLogCompressionGoal:    tc.goal,
				valueLogCompression:        ValueLogCompressionBlock,
				valueLogBlockCodec:         ValueLogBlockZSTD,
			}
			dec := compresspolicy.Resolve(d.compressPolicyIntent(tc.tier), compresspolicy.StreamObservation{})
			gotLevel := zstdEncoderLevelFromPolicy(dec.ZSTDLevel)
			if gotLevel != tc.wantLevel {
				t.Fatalf("resolved zstd level=%v want %v (dec=%+v)", gotLevel, tc.wantLevel, dec)
			}

			dir := t.TempDir()
			w := newRewriteWriter(dir, 0, 0, 0)
			w.ConfigureLeafLog(dir, rewriteLeafLogLaneID, 0)
			w.blockCompression = dec.Enabled
			w.blockCodec = dec.Codec
			w.leafBlockCodec = dec.Codec
			w.blockZSTDLevel = gotLevel
			w.leafBlockZSTDLevel = gotLevel
			w.blockBatchMaxKLimit = 8
			w.blockBatchMaxRawCap = 16 << 10
			defer func() { _ = w.Close() }()

			clonedAny, err := w.cloneLeafPageLogLane(newLeafLogSeqAllocator(0), newRewriteRIDAllocator(1, nil))
			if err != nil {
				t.Fatalf("cloneLeafPageLogLane: %v", err)
			}
			cloned := clonedAny.(*rewriteWriter)
			defer func() { _ = cloned.Close() }()
			if cloned.blockZSTDLevel != tc.wantLevel || cloned.leafBlockZSTDLevel != tc.wantLevel {
				t.Fatalf("cloned zstd levels=(%v,%v) want (%v,%v)",
					cloned.blockZSTDLevel, cloned.leafBlockZSTDLevel, tc.wantLevel, tc.wantLevel)
			}
			if cloned.blockBatchMaxKLimit != 8 || cloned.blockBatchMaxRawCap != 16<<10 {
				t.Fatalf("cloned batch limits=(%d,%d) want (8,%d)",
					cloned.blockBatchMaxKLimit, cloned.blockBatchMaxRawCap, 16<<10)
			}
		})
	}
}

func TestAllowRewriteDictForGoal_SuppressesDictsForExplicitGoals(t *testing.T) {
	// Legacy GoalAuto preserves value-dict suppression for Block/Off while
	// allowing leaf dicts whenever compression is enabled.
	autoBlockDec := compresspolicy.Resolve(compresspolicyIntentFromOptions(
		compresspolicy.TierGen1WarmRewrite, CompressionGoalAuto, DurabilityDurable,
		ValueLogCompressionBlock, ValueLogAutoBalanced, ValueLogBlockZSTD, false, false,
	), compresspolicy.StreamObservation{})
	if !allowRewriteDictForGoal(CompressionGoalAuto, ValueLogCompressionBlock, autoBlockDec) {
		t.Fatalf("GoalAuto+Block expected leaf dict allowed for legacy parity")
	}
	if allowValueRewriteDictForGoal(CompressionGoalAuto, ValueLogCompressionBlock, autoBlockDec) {
		t.Fatalf("GoalAuto+Block expected value dict disabled for legacy parity")
	}

	autoOffDec := compresspolicy.Resolve(compresspolicyIntentFromOptions(
		compresspolicy.TierGen1WarmRewrite, CompressionGoalAuto, DurabilityDurable,
		ValueLogCompressionOff, ValueLogAutoBalanced, ValueLogBlockZSTD, false, false,
	), compresspolicy.StreamObservation{})
	if allowRewriteDictForGoal(CompressionGoalAuto, ValueLogCompressionOff, autoOffDec) {
		t.Fatalf("GoalAuto+Off expected dicts disabled")
	}

	// Explicit semantic goals suppress dict training/use unless dec.UseDict is true.
	for _, goal := range []CompressionGoal{
		CompressionGoalOff,
		CompressionGoalReadLatency,
		CompressionGoalWriteSpeed,
		CompressionGoalBalanced,
		CompressionGoalStorageDense,
	} {
		dec := compresspolicy.Resolve(compresspolicyIntentFromOptions(
			compresspolicy.TierGen1WarmRewrite, goal, DurabilityDurable,
			ValueLogCompressionAuto, ValueLogAutoBalanced, ValueLogBlockZSTD, false, false,
		), compresspolicy.StreamObservation{})
		if allowRewriteDictForGoal(goal, ValueLogCompressionAuto, dec) {
			t.Fatalf("goal=%s expected rewrite leaf dict suppressed", goal)
		}
		if allowValueRewriteDictForGoal(goal, ValueLogCompressionAuto, dec) {
			t.Fatalf("goal=%s expected rewrite value dict suppressed", goal)
		}
	}
}
