package compresspolicy

import (
	"testing"

	"treedb.dev/internal/valuelog"
)

func TestResolveColumnarSpec_GoalAndTierMatrix(t *testing.T) {
	t.Run("goal_off", func(t *testing.T) {
		for _, tier := range []LifecycleTier{TierGen0HotValue, TierGen0ColumnL0, TierGen1ColumnL1, TierColdCompact} {
			spec := ResolveColumnarSpec(Intent{Goal: GoalOff, Tier: tier}, 64<<10)
			if spec.Enabled || spec.AllowZSTD {
				t.Fatalf("GoalOff/%s = %+v, want Enabled=false AllowZSTD=false", tier, spec)
			}
			if got := ColumnarSpecProfileName(spec); got != "" {
				t.Fatalf("GoalOff/%s profile=%q want empty", tier, got)
			}
		}
	})

	t.Run("goal_read_latency_minlz_only", func(t *testing.T) {
		for _, tier := range []LifecycleTier{TierGen0HotValue, TierGen0ColumnL0, TierGen1ColumnL1, TierColdCompact} {
			spec := ResolveColumnarSpec(Intent{Goal: GoalReadLatency, Tier: tier}, 512<<10)
			if !spec.Enabled || spec.AllowZSTD {
				t.Fatalf("GoalReadLatency/%s = %+v, want Enabled=true AllowZSTD=false", tier, spec)
			}
			if spec.MinCompressBytes != DefaultColumnarMinCompressBytes || spec.MinSavingsRatio != DefaultColumnarMinSavingsRatio {
				t.Fatalf("GoalReadLatency/%s unexpected thresholds: %+v", tier, spec)
			}
			if got := ColumnarSpecProfileName(spec); got != "speed" {
				t.Fatalf("GoalReadLatency/%s profile=%q want speed", tier, got)
			}
		}
	})

	t.Run("goal_write_speed_tiers", func(t *testing.T) {
		l0 := ResolveColumnarSpec(Intent{Goal: GoalWriteSpeed, Tier: TierGen0ColumnL0}, 64<<10)
		if !l0.Enabled || !l0.AllowZSTD || l0.ZSTDLevel != ZSTDLevelFastest ||
			l0.ZSTDMinExtraSave != DefaultColumnarSpeedZSTDMinExtraSave ||
			l0.SkipZSTDWhenMinLZRatioLE != DefaultColumnarSpeedSkipZSTDRatio ||
			l0.ProbeZSTDOnMinLZReject {
			t.Fatalf("GoalWriteSpeed/L0 = %+v", l0)
		}
		if got := ColumnarSpecProfileName(l0); got != "speed" {
			t.Fatalf("GoalWriteSpeed/L0 profile=%q want speed", got)
		}

		l1 := ResolveColumnarSpec(Intent{Goal: GoalWriteSpeed, Tier: TierGen1ColumnL1}, 64<<10)
		if !l1.Enabled || !l1.AllowZSTD || l1.ZSTDLevel != ZSTDLevelDefault ||
			l1.ZSTDMinExtraSave != DefaultColumnarBalancedZSTDMinExtraSave ||
			l1.SkipZSTDWhenMinLZRatioLE != 0 {
			t.Fatalf("GoalWriteSpeed/L1 = %+v", l1)
		}
		if got := ColumnarSpecProfileName(l1); got != "balanced" {
			t.Fatalf("GoalWriteSpeed/L1 profile=%q want balanced", got)
		}

		l1NoGen := ResolveColumnarSpec(Intent{
			Goal:     GoalWriteSpeed,
			Tier:     TierGen1ColumnL1,
			Override: ExplicitOverride{DisableGenerational: true},
		}, 64<<10)
		if l1NoGen != l0 {
			t.Fatalf("GoalWriteSpeed/L1 DisableGenerational = %+v, want %+v", l1NoGen, l0)
		}

		cold := ResolveColumnarSpec(Intent{Goal: GoalWriteSpeed, Tier: TierColdCompact}, 64<<10)
		if !cold.Enabled || !cold.AllowZSTD || cold.ZSTDLevel != ZSTDLevelDefault {
			t.Fatalf("GoalWriteSpeed/Cold = %+v", cold)
		}
	})

	t.Run("goal_balanced_and_auto_tiers_and_large_block", func(t *testing.T) {
		for _, goal := range []CompressionGoal{GoalAuto, GoalBalanced} {
			l0 := ResolveColumnarSpec(Intent{Goal: goal, Tier: TierGen0ColumnL0}, 64<<10)
			if !l0.Enabled || !l0.AllowZSTD || l0.ZSTDLevel != ZSTDLevelFastest ||
				l0.ZSTDMinExtraSave != DefaultColumnarSpeedZSTDMinExtraSave ||
				l0.SkipZSTDWhenMinLZRatioLE != DefaultColumnarSpeedSkipZSTDRatio {
				t.Fatalf("%s/L0 = %+v", goal, l0)
			}
			if got := ColumnarSpecProfileName(l0); got != "speed" {
				t.Fatalf("%s/L0 profile=%q want speed", goal, got)
			}

			l1Small := ResolveColumnarSpec(Intent{Goal: goal, Tier: TierGen1ColumnL1}, 64<<10)
			if !l1Small.Enabled || !l1Small.AllowZSTD || l1Small.ZSTDLevel != ZSTDLevelDefault ||
				l1Small.ZSTDMinExtraSave != DefaultColumnarBalancedZSTDMinExtraSave ||
				l1Small.SkipZSTDWhenMinLZRatioLE != 0 {
				t.Fatalf("%s/L1(64KiB) = %+v", goal, l1Small)
			}

			l1Large := ResolveColumnarSpec(Intent{Goal: goal, Tier: TierGen1ColumnL1}, DefaultColumnarBalancedLargeBlockBytes)
			if l1Large.ZSTDMinExtraSave != DefaultColumnarBalancedLargeBlockZSTDMinExtraSave {
				t.Fatalf("%s/L1(256KiB) ZSTDMinExtraSave=%v want %v", goal, l1Large.ZSTDMinExtraSave, DefaultColumnarBalancedLargeBlockZSTDMinExtraSave)
			}

			cold := ResolveColumnarSpec(Intent{Goal: goal, Tier: TierColdCompact}, 64<<10)
			if !cold.Enabled || !cold.AllowZSTD || cold.ZSTDLevel != ZSTDLevelBetter {
				t.Fatalf("%s/Cold = %+v", goal, cold)
			}
			if got := ColumnarSpecProfileName(cold); got != "density" {
				t.Fatalf("%s/Cold profile=%q want density", goal, got)
			}
		}
	})

	t.Run("columnar_block_class_large_dictionary_threshold", func(t *testing.T) {
		if DefaultColumnarBalancedLargeDictZSTDMinExtraSave <= DefaultColumnarBalancedLargeBlockZSTDMinExtraSave ||
			DefaultColumnarBalancedLargeDictZSTDMinExtraSave >= 1.0 {
			t.Fatalf("DefaultColumnarBalancedLargeDictZSTDMinExtraSave=%v out of expected range", DefaultColumnarBalancedLargeDictZSTDMinExtraSave)
		}

		// Balanced / Auto at non-L0 tiers raise ZSTDMinExtraSave to 0.30 ONLY for
		// large (>= 256 KiB) dictionary blocks; small dicts stay 0.12 and regular
		// large blocks stay 0.15.
		for _, goal := range []CompressionGoal{GoalAuto, GoalBalanced} {
			for _, tier := range []LifecycleTier{TierGen0HotValue, TierGen1ColumnL1, TierGen1WarmRewrite, TierColdCompact} {
				smallReg := ResolveColumnarSpecForClass(Intent{Goal: goal, Tier: tier}, DefaultColumnarBalancedLargeBlockBytes-1, ColumnarBlockRegular)
				smallDict := ResolveColumnarSpecForClass(Intent{Goal: goal, Tier: tier}, DefaultColumnarBalancedLargeBlockBytes-1, ColumnarBlockDictionary)
				largeReg := ResolveColumnarSpecForClass(Intent{Goal: goal, Tier: tier}, DefaultColumnarBalancedLargeBlockBytes, ColumnarBlockRegular)
				largeDict := ResolveColumnarSpecForClass(Intent{Goal: goal, Tier: tier}, DefaultColumnarBalancedLargeBlockBytes, ColumnarBlockDictionary)

				if smallReg.ZSTDMinExtraSave != DefaultColumnarBalancedZSTDMinExtraSave || smallDict.ZSTDMinExtraSave != DefaultColumnarBalancedZSTDMinExtraSave {
					t.Fatalf("%s/%s small block extra-save reg=%v dict=%v want %v",
						goal, tier, smallReg.ZSTDMinExtraSave, smallDict.ZSTDMinExtraSave, DefaultColumnarBalancedZSTDMinExtraSave)
				}
				if largeReg.ZSTDMinExtraSave != DefaultColumnarBalancedLargeBlockZSTDMinExtraSave {
					t.Fatalf("%s/%s large regular extra-save=%v want %v",
						goal, tier, largeReg.ZSTDMinExtraSave, DefaultColumnarBalancedLargeBlockZSTDMinExtraSave)
				}
				if largeDict.ZSTDMinExtraSave != DefaultColumnarBalancedLargeDictZSTDMinExtraSave {
					t.Fatalf("%s/%s large dict extra-save=%v want %v",
						goal, tier, largeDict.ZSTDMinExtraSave, DefaultColumnarBalancedLargeDictZSTDMinExtraSave)
				}
			}

			// L0 remains on columnarSpeedSpec regardless of block class.
			l0Dict := ResolveColumnarSpecForClass(Intent{Goal: goal, Tier: TierGen0ColumnL0}, DefaultColumnarBalancedLargeBlockBytes, ColumnarBlockDictionary)
			if l0Dict != columnarSpeedSpec() {
				t.Fatalf("%s/L0 large dict = %+v want speed spec %+v", goal, l0Dict, columnarSpeedSpec())
			}
		}

		// GoalStorageDense, GoalReadLatency, GoalOff, and GoalWriteSpeed L0/no-gen
		// are unaffected by ColumnarBlockDictionary.
		for _, tier := range []LifecycleTier{TierGen0HotValue, TierGen0ColumnL0, TierGen1ColumnL1, TierColdCompact} {
			denseReg := ResolveColumnarSpecForClass(Intent{Goal: GoalStorageDense, Tier: tier}, 1<<20, ColumnarBlockRegular)
			denseDict := ResolveColumnarSpecForClass(Intent{Goal: GoalStorageDense, Tier: tier}, 1<<20, ColumnarBlockDictionary)
			if denseReg != denseDict || denseDict.ZSTDMinExtraSave != DefaultColumnarDensityZSTDMinExtraSave {
				t.Fatalf("GoalStorageDense/%s dict=%+v reg=%+v", tier, denseDict, denseReg)
			}

			rlReg := ResolveColumnarSpecForClass(Intent{Goal: GoalReadLatency, Tier: tier}, 1<<20, ColumnarBlockRegular)
			rlDict := ResolveColumnarSpecForClass(Intent{Goal: GoalReadLatency, Tier: tier}, 1<<20, ColumnarBlockDictionary)
			if rlReg != rlDict || rlDict.AllowZSTD {
				t.Fatalf("GoalReadLatency/%s dict=%+v reg=%+v", tier, rlDict, rlReg)
			}

			offDict := ResolveColumnarSpecForClass(Intent{Goal: GoalOff, Tier: tier}, 1<<20, ColumnarBlockDictionary)
			if offDict.Enabled {
				t.Fatalf("GoalOff/%s large dict unexpectedly enabled: %+v", tier, offDict)
			}
		}

		wsL0Dict := ResolveColumnarSpecForClass(Intent{Goal: GoalWriteSpeed, Tier: TierGen0ColumnL0}, 1<<20, ColumnarBlockDictionary)
		if wsL0Dict != columnarSpeedSpec() {
			t.Fatalf("GoalWriteSpeed/L0 large dict = %+v want speed spec", wsL0Dict)
		}
		wsL1Dict := ResolveColumnarSpecForClass(Intent{Goal: GoalWriteSpeed, Tier: TierGen1ColumnL1}, 1<<20, ColumnarBlockDictionary)
		if wsL1Dict.ZSTDMinExtraSave != DefaultColumnarBalancedLargeDictZSTDMinExtraSave {
			t.Fatalf("GoalWriteSpeed/L1 large dict ZSTDMinExtraSave=%v want %v", wsL1Dict.ZSTDMinExtraSave, DefaultColumnarBalancedLargeDictZSTDMinExtraSave)
		}
		wsL1NoGenDict := ResolveColumnarSpecForClass(Intent{
			Goal:     GoalWriteSpeed,
			Tier:     TierGen1ColumnL1,
			Override: ExplicitOverride{DisableGenerational: true},
		}, 1<<20, ColumnarBlockDictionary)
		if wsL1NoGenDict != columnarSpeedSpec() {
			t.Fatalf("GoalWriteSpeed/L1 DisableGenerational large dict = %+v want speed spec", wsL1NoGenDict)
		}
	})

	t.Run("goal_storage_dense_tiers", func(t *testing.T) {
		l0 := ResolveColumnarSpec(Intent{Goal: GoalStorageDense, Tier: TierGen0ColumnL0}, 64<<10)
		if !l0.Enabled || !l0.AllowZSTD || l0.ZSTDLevel != ZSTDLevelDefault ||
			l0.ZSTDMinExtraSave != DefaultColumnarDensityZSTDMinExtraSave || !l0.ProbeZSTDOnMinLZReject {
			t.Fatalf("GoalStorageDense/L0 = %+v", l0)
		}
		if got := ColumnarSpecProfileName(l0); got != "balanced" {
			t.Fatalf("GoalStorageDense/L0 profile=%q want balanced", got)
		}

		for _, tier := range []LifecycleTier{TierGen0HotValue, TierGen1ColumnL1, TierColdCompact} {
			spec := ResolveColumnarSpec(Intent{Goal: GoalStorageDense, Tier: tier}, 512<<10)
			if !spec.Enabled || !spec.AllowZSTD || spec.ZSTDLevel != ZSTDLevelBetter ||
				spec.ZSTDMinExtraSave != DefaultColumnarDensityZSTDMinExtraSave || !spec.ProbeZSTDOnMinLZReject {
				t.Fatalf("GoalStorageDense/%s = %+v", tier, spec)
			}
			if got := ColumnarSpecProfileName(spec); got != "density" {
				t.Fatalf("GoalStorageDense/%s profile=%q want density", tier, got)
			}
		}
	})

	t.Run("monotonicity_across_goals", func(t *testing.T) {
		for _, tier := range []LifecycleTier{TierGen0HotValue, TierGen0ColumnL0, TierGen1ColumnL1, TierColdCompact} {
			off := ResolveColumnarSpec(Intent{Goal: GoalOff, Tier: tier}, 64<<10)
			rl := ResolveColumnarSpec(Intent{Goal: GoalReadLatency, Tier: tier}, 64<<10)
			ws := ResolveColumnarSpec(Intent{Goal: GoalWriteSpeed, Tier: tier}, 64<<10)
			bal := ResolveColumnarSpec(Intent{Goal: GoalBalanced, Tier: tier}, 64<<10)
			den := ResolveColumnarSpec(Intent{Goal: GoalStorageDense, Tier: tier}, 64<<10)

			if off.Enabled || !rl.Enabled || rl.AllowZSTD {
				t.Fatalf("tier=%s unexpected off/read_latency: off=%+v rl=%+v", tier, off, rl)
			}
			if !ws.AllowZSTD || !bal.AllowZSTD || !den.AllowZSTD {
				t.Fatalf("tier=%s expected ZSTD allowed for ws/bal/den", tier)
			}
			if ws.ZSTDMinExtraSave < bal.ZSTDMinExtraSave || bal.ZSTDMinExtraSave < den.ZSTDMinExtraSave {
				t.Fatalf("tier=%s non-monotonic ZSTDMinExtraSave: ws=%v bal=%v den=%v",
					tier, ws.ZSTDMinExtraSave, bal.ZSTDMinExtraSave, den.ZSTDMinExtraSave)
			}
			if ws.ZSTDLevel > bal.ZSTDLevel || bal.ZSTDLevel > den.ZSTDLevel {
				t.Fatalf("tier=%s non-monotonic ZSTDLevel: ws=%s bal=%s den=%s",
					tier, ws.ZSTDLevel, bal.ZSTDLevel, den.ZSTDLevel)
			}
		}
	})
}

func TestColumnarProfileIntent(t *testing.T) {
	cases := []struct {
		raw      string
		wantGoal CompressionGoal
		wantTier LifecycleTier
		wantOK   bool
	}{
		{"", GoalBalanced, TierGen1ColumnL1, true},
		{"balanced", GoalBalanced, TierGen1ColumnL1, true},
		{" BALANCED ", GoalBalanced, TierGen1ColumnL1, true},
		{"speed", GoalWriteSpeed, TierGen0ColumnL0, true},
		{"density", GoalStorageDense, TierColdCompact, true},
		{"unknown", 0, 0, false},
	}
	for _, tc := range cases {
		got, ok := ColumnarProfileIntent(tc.raw)
		if ok != tc.wantOK {
			t.Fatalf("ColumnarProfileIntent(%q) ok=%v want %v", tc.raw, ok, tc.wantOK)
		}
		if ok && (got.Goal != tc.wantGoal || got.Tier != tc.wantTier) {
			t.Fatalf("ColumnarProfileIntent(%q) = %+v want goal=%s tier=%s", tc.raw, got, tc.wantGoal, tc.wantTier)
		}
	}
}

func TestResolveRowStorePreset(t *testing.T) {
	off := ResolveRowStorePreset(GoalOff, DurabilityStrictFsync)
	if off.Mode != ModeOff || off.BlockCodec != valuelog.BlockCodecNone || off.AllowOuterLeafZSTD {
		t.Fatalf("GoalOff preset = %+v", off)
	}

	rl := ResolveRowStorePreset(GoalReadLatency, DurabilityStrictFsync)
	if rl.Mode != ModeBlock || rl.BlockCodec != valuelog.BlockCodecMinLZ || rl.AllowOuterLeafZSTD || rl.ShouldUpgradeAtGen1 || rl.TargetBlockBytes != 16<<10 {
		t.Fatalf("GoalReadLatency preset = %+v", rl)
	}

	ws := ResolveRowStorePreset(GoalWriteSpeed, DurabilityStrictFsync)
	if ws.Mode != ModeBlock || ws.BlockCodec != valuelog.BlockCodecMinLZ || !ws.ShouldUpgradeAtGen1 || ws.UpgradeCodec != valuelog.BlockCodecZSTD || ws.TargetBlockBytes != 32<<10 {
		t.Fatalf("GoalWriteSpeed preset = %+v", ws)
	}

	balNoFsync := ResolveRowStorePreset(GoalBalanced, DurabilityNoFsync)
	if balNoFsync.Mode != ModeBlock || balNoFsync.BlockCodec != valuelog.BlockCodecMinLZ || !balNoFsync.ShouldUpgradeAtGen1 || balNoFsync.AllowOuterLeafZSTD {
		t.Fatalf("GoalBalanced/NoFsync preset = %+v", balNoFsync)
	}

	balStrict := ResolveRowStorePreset(GoalBalanced, DurabilityStrictFsync)
	if balStrict.Mode != ModeBlock || balStrict.BlockCodec != valuelog.BlockCodecZSTD || balStrict.AllowOuterLeafZSTD {
		t.Fatalf("GoalBalanced/StrictFsync preset = %+v", balStrict)
	}

	autoNoFsync := ResolveRowStorePreset(GoalAuto, DurabilityNoFsync)
	if autoNoFsync != balNoFsync {
		t.Fatalf("GoalAuto/NoFsync = %+v, want %+v", autoNoFsync, balNoFsync)
	}

	dense := ResolveRowStorePreset(GoalStorageDense, DurabilityNoFsync)
	if dense.Mode != ModeBlock || dense.BlockCodec != valuelog.BlockCodecZSTD || !dense.AllowOuterLeafZSTD || !dense.IndexOuterLeavesInVLog {
		t.Fatalf("GoalStorageDense preset = %+v", dense)
	}
}

func TestColumnarPolicyZeroAlloc(t *testing.T) {
	if testing.Short() {
		return
	}
	var spec ColumnarCodecSpec
	allocs := testing.AllocsPerRun(100, func() {
		spec = ResolveColumnarSpec(Intent{Goal: GoalBalanced, Tier: TierGen1ColumnL1}, 512<<10)
	})
	if allocs != 0 {
		t.Fatalf("ResolveColumnarSpec allocs=%.1f want 0 (spec=%+v)", allocs, spec)
	}
	dictAllocs := testing.AllocsPerRun(100, func() {
		spec = ResolveColumnarSpecForClass(Intent{Goal: GoalBalanced, Tier: TierGen1ColumnL1}, 512<<10, ColumnarBlockDictionary)
	})
	if dictAllocs != 0 {
		t.Fatalf("ResolveColumnarSpecForClass(dict) allocs=%.1f want 0 (spec=%+v)", dictAllocs, spec)
	}

	var preset RowStoreStoragePreset
	presetAllocs := testing.AllocsPerRun(100, func() {
		preset = ResolveRowStorePreset(GoalBalanced, DurabilityNoFsync)
	})
	if presetAllocs != 0 {
		t.Fatalf("ResolveRowStorePreset allocs=%.1f want 0 (preset=%+v)", presetAllocs, preset)
	}
}
