package compresspolicy

import (
	"math"
	"testing"

	"treedb.dev/internal/valuelog"
)

func TestCompressionGoalStringAndParse(t *testing.T) {
	goals := []struct {
		goal CompressionGoal
		name string
	}{
		{GoalAuto, "auto"},
		{GoalBalanced, "balanced"},
		{GoalWriteSpeed, "write_speed"},
		{GoalReadLatency, "read_latency"},
		{GoalStorageDense, "storage_dense"},
		{GoalOff, "off"},
	}
	for _, tc := range goals {
		if !tc.goal.Valid() {
			t.Fatalf("goal %v expected Valid()=true", tc.goal)
		}
		if got := tc.goal.String(); got != tc.name {
			t.Fatalf("goal %d String()=%q want %q", tc.goal, got, tc.name)
		}
		parsed, ok := ParseGoal(tc.name)
		if !ok || parsed != tc.goal {
			t.Fatalf("ParseGoal(%q)=(%v, %t) want (%v, true)", tc.name, parsed, ok, tc.goal)
		}
	}

	aliases := map[string]CompressionGoal{
		"AUTO":          GoalAuto,
		" balanced ":    GoalBalanced,
		"write-speed":   GoalWriteSpeed,
		"writespeed":    GoalWriteSpeed,
		"read-latency":  GoalReadLatency,
		"readlatency":   GoalReadLatency,
		"storage-dense": GoalStorageDense,
		"storagedense":  GoalStorageDense,
		"dense":         GoalStorageDense,
		"none":          GoalOff,
		"disabled":      GoalOff,
	}
	for raw, want := range aliases {
		got, ok := ParseGoal(raw)
		if !ok || got != want {
			t.Fatalf("ParseGoal(%q)=(%v, %t) want (%v, true)", raw, got, ok, want)
		}
	}

	for _, bad := range []string{"", "   ", "unknown", "fast", "zstd"} {
		if _, ok := ParseGoal(bad); ok {
			t.Fatalf("ParseGoal(%q) succeeded, want false", bad)
		}
	}
	if CompressionGoal(99).Valid() {
		t.Fatalf("CompressionGoal(99).Valid()=true, want false")
	}
}

func TestResolve_SemanticGoalMatrix(t *testing.T) {
	goals := []CompressionGoal{
		GoalAuto,
		GoalBalanced,
		GoalWriteSpeed,
		GoalReadLatency,
		GoalStorageDense,
		GoalOff,
	}
	tiers := []LifecycleTier{
		TierGen0HotValue,
		TierGen0HotLeaf,
		TierGen0CommandWAL,
		TierGen0ColumnL0,
		TierGen1WarmRewrite,
		TierGen1ColumnL1,
		TierColdCompact,
	}
	accesses := []AccessHint{
		AccessMixed,
		AccessPointRead,
		AccessSequentialScan,
	}
	durabilities := []DurabilitySensitivity{
		DurabilityNoFsync,
		DurabilityRelaxed,
		DurabilityStrictFsync,
	}

	for _, goal := range goals {
		for _, tier := range tiers {
			for _, access := range accesses {
				for _, dur := range durabilities {
					intent := Intent{
						Goal:       goal,
						Tier:       tier,
						Access:     access,
						Durability: dur,
					}
					dec := Resolve(intent, StreamObservation{})

					if goal == GoalOff {
						if dec.Enabled || dec.Codec != valuelog.BlockCodecNone || dec.ShouldUpgradeAtGen1 || dec.UseDict {
							t.Fatalf("GoalOff/%s/%s/%s = %+v, want disabled", tier, access, dur, dec)
						}
						continue
					}
					if !dec.Enabled {
						t.Fatalf("%s/%s/%s/%s unexpectedly disabled", goal, tier, access, dur)
					}
					if dec.TargetFrameBytes <= 0 || dec.MaxFrameK <= 0 {
						t.Fatalf("%s/%s/%s/%s invalid frame geometry target=%d maxK=%d", goal, tier, access, dur, dec.TargetFrameBytes, dec.MaxFrameK)
					}
					if dec.UseDict {
						t.Fatalf("%s/%s/%s/%s unexpected UseDict=true with zero observation", goal, tier, access, dur)
					}

					switch goal {
					case GoalWriteSpeed:
						if math.Abs(dec.ZSTDMinExtraSave-0.20) > 1e-9 {
							t.Fatalf("%s/%s ZSTDMinExtraSave=%v want 0.20", goal, tier, dec.ZSTDMinExtraSave)
						}
						switch tier {
						case TierGen0HotValue, TierGen0HotLeaf, TierGen0ColumnL0:
							if dec.Codec != valuelog.BlockCodecMinLZ {
								t.Fatalf("%s/%s codec=%v want MinLZ", goal, tier, dec.Codec)
							}
							if !dec.ShouldUpgradeAtGen1 || dec.UpgradeCodec != valuelog.BlockCodecZSTD || dec.UpgradeZSTDLevel != ZSTDLevelDefault {
								t.Fatalf("%s/%s upgrade=(%t,%v,%v) want (true,ZSTD,default)", goal, tier, dec.ShouldUpgradeAtGen1, dec.UpgradeCodec, dec.UpgradeZSTDLevel)
							}
						case TierGen0CommandWAL:
							if dec.Codec != valuelog.BlockCodecMinLZ || dec.ShouldUpgradeAtGen1 {
								t.Fatalf("%s/%s got (%v,%t) want (MinLZ,false)", goal, tier, dec.Codec, dec.ShouldUpgradeAtGen1)
							}
						case TierGen1WarmRewrite, TierGen1ColumnL1, TierColdCompact:
							if dec.Codec != valuelog.BlockCodecZSTD || dec.ZSTDLevel != ZSTDLevelDefault || dec.ShouldUpgradeAtGen1 {
								t.Fatalf("%s/%s got (%v,%v,%t) want (ZSTD,default,false)", goal, tier, dec.Codec, dec.ZSTDLevel, dec.ShouldUpgradeAtGen1)
							}
						}

					case GoalReadLatency:
						if math.Abs(dec.ZSTDMinExtraSave-0.25) > 1e-9 {
							t.Fatalf("%s/%s ZSTDMinExtraSave=%v want 0.25", goal, tier, dec.ZSTDMinExtraSave)
						}
						if dec.Codec != valuelog.BlockCodecMinLZ || dec.ShouldUpgradeAtGen1 || dec.UseDict {
							t.Fatalf("%s/%s got (%v,upgrade=%t,dict=%t) want (MinLZ,false,false)", goal, tier, dec.Codec, dec.ShouldUpgradeAtGen1, dec.UseDict)
						}
						if access == AccessPointRead && dec.MaxFrameK > 8 {
							t.Fatalf("%s/%s/%s MaxFrameK=%d want <=8", goal, tier, access, dec.MaxFrameK)
						}

					case GoalStorageDense:
						if math.Abs(dec.ZSTDMinExtraSave-0.03) > 1e-9 {
							t.Fatalf("%s/%s ZSTDMinExtraSave=%v want 0.03", goal, tier, dec.ZSTDMinExtraSave)
						}
						if dec.Codec != valuelog.BlockCodecZSTD || dec.ShouldUpgradeAtGen1 {
							t.Fatalf("%s/%s got (%v,upgrade=%t) want (ZSTD,false)", goal, tier, dec.Codec, dec.ShouldUpgradeAtGen1)
						}
						wantLevel := ZSTDLevelFastest
						if tier == TierGen1WarmRewrite || tier == TierGen1ColumnL1 {
							wantLevel = ZSTDLevelDefault
						} else if tier == TierColdCompact {
							wantLevel = ZSTDLevelBetter
						}
						if dec.ZSTDLevel != wantLevel {
							t.Fatalf("%s/%s ZSTDLevel=%v want %v", goal, tier, dec.ZSTDLevel, wantLevel)
						}

					case GoalBalanced, GoalAuto:
						wantSave := 0.10
						if tier == TierColdCompact {
							wantSave = 0.03
						}
						if math.Abs(dec.ZSTDMinExtraSave-wantSave) > 1e-9 {
							t.Fatalf("%s/%s ZSTDMinExtraSave=%v want %v", goal, tier, dec.ZSTDMinExtraSave, wantSave)
						}
						switch tier {
						case TierGen0HotValue:
							if dur == DurabilityNoFsync {
								if dec.Codec != valuelog.BlockCodecMinLZ || !dec.ShouldUpgradeAtGen1 || dec.UpgradeCodec != valuelog.BlockCodecZSTD || dec.UpgradeZSTDLevel != ZSTDLevelDefault {
									t.Fatalf("%s/%s/%s got %+v want MinLZ->ZSTD(default)", goal, tier, dur, dec)
								}
							} else {
								if dec.Codec != valuelog.BlockCodecZSTD || dec.ZSTDLevel != ZSTDLevelFastest || dec.ShouldUpgradeAtGen1 {
									t.Fatalf("%s/%s/%s got %+v want ZSTD(fastest), no upgrade", goal, tier, dur, dec)
								}
							}
						case TierGen0HotLeaf:
							if dec.Codec != valuelog.BlockCodecMinLZ || !dec.ShouldUpgradeAtGen1 || dec.UpgradeCodec != valuelog.BlockCodecZSTD || dec.UpgradeZSTDLevel != ZSTDLevelDefault {
								t.Fatalf("%s/%s got %+v want MinLZ->ZSTD(default)", goal, tier, dec)
							}
						case TierGen0CommandWAL:
							if dec.Codec != valuelog.BlockCodecMinLZ || dec.ShouldUpgradeAtGen1 {
								t.Fatalf("%s/%s got %+v want MinLZ, no upgrade", goal, tier, dec)
							}
						case TierGen0ColumnL0:
							if dec.Codec != valuelog.BlockCodecMinLZ || !dec.ShouldUpgradeAtGen1 || dec.UpgradeCodec != valuelog.BlockCodecZSTD {
								t.Fatalf("%s/%s got %+v want MinLZ->ZSTD", goal, tier, dec)
							}
						case TierGen1WarmRewrite, TierGen1ColumnL1:
							if dec.Codec != valuelog.BlockCodecZSTD || dec.ZSTDLevel != ZSTDLevelDefault || dec.ShouldUpgradeAtGen1 {
								t.Fatalf("%s/%s got %+v want ZSTD(default)", goal, tier, dec)
							}
						case TierColdCompact:
							if dec.Codec != valuelog.BlockCodecZSTD || dec.ZSTDLevel != ZSTDLevelBetter || dec.ShouldUpgradeAtGen1 {
								t.Fatalf("%s/%s got %+v want ZSTD(better)", goal, tier, dec)
							}
						}
					}
				}
			}
		}
	}
}

func TestResolve_LegacyOverrideParity(t *testing.T) {
	cases := []struct {
		name             string
		intent           Intent
		wantEnabled      bool
		wantCodec        valuelog.BlockCodec
		wantUpgrade      bool
		wantTargetIsZSTD bool
	}{
		{
			name: "mode_off_disables_all_tiers",
			intent: Intent{
				Goal: GoalAuto,
				Tier: TierGen1WarmRewrite,
				Override: ExplicitOverride{
					HasMode:       true,
					Mode:          ModeOff,
					HasBlockCodec: true,
					BlockCodec:    valuelog.BlockCodecZSTD,
				},
			},
			wantEnabled:      false,
			wantCodec:        valuelog.BlockCodecNone,
			wantUpgrade:      false,
			wantTargetIsZSTD: false,
		},
		{
			name: "gen0_leaf_block_zstd_without_opt_in_uses_minlz_and_upgrades",
			intent: Intent{
				Goal: GoalAuto,
				Tier: TierGen0HotLeaf,
				Override: ExplicitOverride{
					HasMode:            true,
					Mode:               ModeBlock,
					HasBlockCodec:      true,
					BlockCodec:         valuelog.BlockCodecZSTD,
					AllowOuterLeafZSTD: false,
				},
			},
			wantEnabled:      true,
			wantCodec:        valuelog.BlockCodecMinLZ,
			wantUpgrade:      true,
			wantTargetIsZSTD: true,
		},
		{
			name: "gen0_leaf_block_zstd_hot_minlz_disabled_falls_back_to_lz4",
			intent: Intent{
				Goal: GoalAuto,
				Tier: TierGen0HotLeaf,
				Override: ExplicitOverride{
					HasMode:             true,
					Mode:                ModeBlock,
					HasBlockCodec:       true,
					BlockCodec:          valuelog.BlockCodecZSTD,
					AllowOuterLeafZSTD:  false,
					DisableLeafHotMinLZ: true,
				},
			},
			wantEnabled:      true,
			wantCodec:        valuelog.BlockCodecLZ4,
			wantUpgrade:      true,
			wantTargetIsZSTD: true,
		},
		{
			name: "gen0_leaf_block_zstd_with_opt_in_keeps_zstd",
			intent: Intent{
				Goal: GoalAuto,
				Tier: TierGen0HotLeaf,
				Override: ExplicitOverride{
					HasMode:            true,
					Mode:               ModeBlock,
					HasBlockCodec:      true,
					BlockCodec:         valuelog.BlockCodecZSTD,
					AllowOuterLeafZSTD: true,
				},
			},
			wantEnabled:      true,
			wantCodec:        valuelog.BlockCodecZSTD,
			wantUpgrade:      false,
			wantTargetIsZSTD: true,
		},
		{
			name: "gen1_warm_rewrite_ignores_gen0_allow_outer_leaf_zstd_false",
			intent: Intent{
				Goal: GoalAuto,
				Tier: TierGen1WarmRewrite,
				Override: ExplicitOverride{
					HasMode:            true,
					Mode:               ModeBlock,
					HasBlockCodec:      true,
					BlockCodec:         valuelog.BlockCodecZSTD,
					AllowOuterLeafZSTD: false,
				},
			},
			wantEnabled:      true,
			wantCodec:        valuelog.BlockCodecZSTD,
			wantUpgrade:      false,
			wantTargetIsZSTD: true,
		},
		{
			name: "gen0_leaf_auto_balanced_snappy_upgrades_to_zstd",
			intent: Intent{
				Goal: GoalAuto,
				Tier: TierGen0HotLeaf,
				Override: ExplicitOverride{
					HasMode:       true,
					Mode:          ModeAuto,
					HasAutoPolicy: true,
					AutoPolicy:    AutoPolicyBalanced,
					HasBlockCodec: true,
					BlockCodec:    valuelog.BlockCodecSnappy,
				},
			},
			wantEnabled:      true,
			wantCodec:        valuelog.BlockCodecZSTD,
			wantUpgrade:      false,
			wantTargetIsZSTD: true,
		},
		{
			name: "gen0_leaf_auto_throughput_snappy_keeps_snappy",
			intent: Intent{
				Goal: GoalAuto,
				Tier: TierGen0HotLeaf,
				Override: ExplicitOverride{
					HasMode:       true,
					Mode:          ModeAuto,
					HasAutoPolicy: true,
					AutoPolicy:    AutoPolicyThroughput,
					HasBlockCodec: true,
					BlockCodec:    valuelog.BlockCodecSnappy,
				},
			},
			wantEnabled:      true,
			wantCodec:        valuelog.BlockCodecSnappy,
			wantUpgrade:      false,
			wantTargetIsZSTD: false,
		},
		{
			name: "gen0_leaf_auto_balanced_explicit_lz4_keeps_lz4",
			intent: Intent{
				Goal: GoalAuto,
				Tier: TierGen0HotLeaf,
				Override: ExplicitOverride{
					HasMode:       true,
					Mode:          ModeAuto,
					HasAutoPolicy: true,
					AutoPolicy:    AutoPolicyBalanced,
					HasBlockCodec: true,
					BlockCodec:    valuelog.BlockCodecLZ4,
				},
			},
			wantEnabled:      true,
			wantCodec:        valuelog.BlockCodecLZ4,
			wantUpgrade:      false,
			wantTargetIsZSTD: false,
		},
		{
			name: "gen0_hot_value_block_zstd_hot_minlz_enabled",
			intent: Intent{
				Goal: GoalAuto,
				Tier: TierGen0HotValue,
				Override: ExplicitOverride{
					HasMode:          true,
					Mode:             ModeBlock,
					HasBlockCodec:    true,
					BlockCodec:       valuelog.BlockCodecZSTD,
					HotValueLogMinLZ: true,
				},
			},
			wantEnabled:      true,
			wantCodec:        valuelog.BlockCodecMinLZ,
			wantUpgrade:      true,
			wantTargetIsZSTD: true,
		},
		{
			name: "gen0_hot_value_auto_size_opts_out_of_hot_minlz",
			intent: Intent{
				Goal: GoalAuto,
				Tier: TierGen0HotValue,
				Override: ExplicitOverride{
					HasMode:          true,
					Mode:             ModeAuto,
					HasAutoPolicy:    true,
					AutoPolicy:       AutoPolicySize,
					HasBlockCodec:    true,
					BlockCodec:       valuelog.BlockCodecZSTD,
					HotValueLogMinLZ: true,
				},
			},
			wantEnabled:      true,
			wantCodec:        valuelog.BlockCodecZSTD,
			wantUpgrade:      false,
			wantTargetIsZSTD: true,
		},
		{
			name: "gen0_hot_value_disable_generational_opts_out_of_hot_minlz",
			intent: Intent{
				Goal: GoalAuto,
				Tier: TierGen0HotValue,
				Override: ExplicitOverride{
					HasMode:             true,
					Mode:                ModeBlock,
					HasBlockCodec:       true,
					BlockCodec:          valuelog.BlockCodecZSTD,
					HotValueLogMinLZ:    true,
					DisableGenerational: true,
				},
			},
			wantEnabled:      true,
			wantCodec:        valuelog.BlockCodecZSTD,
			wantUpgrade:      false,
			wantTargetIsZSTD: true,
		},
		{
			name: "gen0_hot_value_dict_mode_opts_out_of_hot_minlz",
			intent: Intent{
				Goal: GoalAuto,
				Tier: TierGen0HotValue,
				Override: ExplicitOverride{
					HasMode:          true,
					Mode:             ModeDict,
					HasBlockCodec:    true,
					BlockCodec:       valuelog.BlockCodecZSTD,
					HotValueLogMinLZ: true,
				},
			},
			wantEnabled:      true,
			wantCodec:        valuelog.BlockCodecZSTD,
			wantUpgrade:      false,
			wantTargetIsZSTD: true,
		},
		{
			name: "gen1_auto_balanced_snappy_targets_zstd",
			intent: Intent{
				Goal: GoalAuto,
				Tier: TierGen1WarmRewrite,
				Override: ExplicitOverride{
					HasMode:       true,
					Mode:          ModeAuto,
					HasAutoPolicy: true,
					AutoPolicy:    AutoPolicyBalanced,
					HasBlockCodec: true,
					BlockCodec:    valuelog.BlockCodecSnappy,
				},
			},
			wantEnabled:      true,
			wantCodec:        valuelog.BlockCodecZSTD,
			wantUpgrade:      false,
			wantTargetIsZSTD: true,
		},
		{
			name: "gen1_auto_throughput_snappy_keeps_snappy",
			intent: Intent{
				Goal: GoalAuto,
				Tier: TierGen1WarmRewrite,
				Override: ExplicitOverride{
					HasMode:       true,
					Mode:          ModeAuto,
					HasAutoPolicy: true,
					AutoPolicy:    AutoPolicyThroughput,
					HasBlockCodec: true,
					BlockCodec:    valuelog.BlockCodecSnappy,
				},
			},
			wantEnabled:      true,
			wantCodec:        valuelog.BlockCodecSnappy,
			wantUpgrade:      false,
			wantTargetIsZSTD: false,
		},
		{
			name: "explicit_goal_write_speed_overrides_legacy_profile_block_zstd",
			intent: Intent{
				Goal: GoalWriteSpeed,
				Tier: TierGen0HotValue,
				Override: ExplicitOverride{
					HasMode:       true,
					Mode:          ModeBlock,
					HasBlockCodec: true,
					BlockCodec:    valuelog.BlockCodecZSTD,
				},
			},
			wantEnabled:      true,
			wantCodec:        valuelog.BlockCodecMinLZ,
			wantUpgrade:      true,
			wantTargetIsZSTD: true,
		},
		{
			name: "explicit_goal_write_speed_disable_generational_stays_minlz_at_gen1",
			intent: Intent{
				Goal: GoalWriteSpeed,
				Tier: TierGen1WarmRewrite,
				Override: ExplicitOverride{
					HasMode:             true,
					Mode:                ModeBlock,
					HasBlockCodec:       true,
					BlockCodec:          valuelog.BlockCodecZSTD,
					DisableGenerational: true,
				},
			},
			wantEnabled:      true,
			wantCodec:        valuelog.BlockCodecMinLZ,
			wantUpgrade:      false,
			wantTargetIsZSTD: false,
		},
		{
			name: "explicit_goal_read_latency_overrides_legacy_profile_block_zstd",
			intent: Intent{
				Goal: GoalReadLatency,
				Tier: TierGen1WarmRewrite,
				Override: ExplicitOverride{
					HasMode:       true,
					Mode:          ModeBlock,
					HasBlockCodec: true,
					BlockCodec:    valuelog.BlockCodecZSTD,
				},
			},
			wantEnabled:      true,
			wantCodec:        valuelog.BlockCodecMinLZ,
			wantUpgrade:      false,
			wantTargetIsZSTD: false,
		},
		{
			name: "goal_balanced_no_fsync_disable_generational_writes_zstd_directly",
			intent: Intent{
				Goal:       GoalBalanced,
				Tier:       TierGen0HotValue,
				Durability: DurabilityNoFsync,
				Override: ExplicitOverride{
					DisableGenerational: true,
				},
			},
			wantEnabled:      true,
			wantCodec:        valuelog.BlockCodecZSTD,
			wantUpgrade:      false,
			wantTargetIsZSTD: true,
		},
		{
			name: "gen0_leaf_auto_explicit_zstd_without_opt_in_uses_minlz",
			intent: Intent{
				Goal: GoalAuto,
				Tier: TierGen0HotLeaf,
				Override: ExplicitOverride{
					HasMode:            true,
					Mode:               ModeAuto,
					HasAutoPolicy:      true,
					AutoPolicy:         AutoPolicyBalanced,
					HasBlockCodec:      true,
					BlockCodec:         valuelog.BlockCodecZSTD,
					AllowOuterLeafZSTD: false,
				},
			},
			wantEnabled:      true,
			wantCodec:        valuelog.BlockCodecMinLZ,
			wantUpgrade:      true,
			wantTargetIsZSTD: true,
		},
		{
			name: "gen0_leaf_dict_explicit_zstd_without_opt_in_uses_minlz",
			intent: Intent{
				Goal: GoalAuto,
				Tier: TierGen0HotLeaf,
				Override: ExplicitOverride{
					HasMode:            true,
					Mode:               ModeDict,
					HasBlockCodec:      true,
					BlockCodec:         valuelog.BlockCodecZSTD,
					AllowOuterLeafZSTD: false,
				},
			},
			wantEnabled:      true,
			wantCodec:        valuelog.BlockCodecMinLZ,
			wantUpgrade:      true,
			wantTargetIsZSTD: true,
		},
		{
			name: "goal_auto_no_fsync_disable_generational_writes_zstd_directly",
			intent: Intent{
				Goal:       GoalAuto,
				Tier:       TierGen0HotValue,
				Durability: DurabilityNoFsync,
				Override: ExplicitOverride{
					DisableGenerational: true,
				},
			},
			wantEnabled:      true,
			wantCodec:        valuelog.BlockCodecZSTD,
			wantUpgrade:      false,
			wantTargetIsZSTD: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dec := Resolve(tc.intent, StreamObservation{})
			if dec.Enabled != tc.wantEnabled {
				t.Fatalf("Enabled=%t want %t (dec=%+v)", dec.Enabled, tc.wantEnabled, dec)
			}
			if dec.Codec != tc.wantCodec {
				t.Fatalf("Codec=%v want %v (dec=%+v)", dec.Codec, tc.wantCodec, dec)
			}
			if gotUpgrade := AllowsGen1CodecUpgrade(tc.intent); gotUpgrade != tc.wantUpgrade {
				t.Fatalf("AllowsGen1CodecUpgrade()=%t want %t (dec=%+v)", gotUpgrade, tc.wantUpgrade, dec)
			}
			if gotZSTD := TargetCodecIsZSTD(tc.intent); gotZSTD != tc.wantTargetIsZSTD {
				t.Fatalf("TargetCodecIsZSTD()=%t want %t (dec=%+v)", gotZSTD, tc.wantTargetIsZSTD, dec)
			}
		})
	}
}

func TestResolve_StreamObservationRefinements(t *testing.T) {
	t.Run("incompressible_streak_suppresses_gen0_balanced", func(t *testing.T) {
		dec := Resolve(Intent{
			Goal:       GoalBalanced,
			Tier:       TierGen0HotValue,
			Durability: DurabilityNoFsync,
		}, StreamObservation{IncompressibleStreak: IncompressibleBypassStreak})
		if dec.Enabled || dec.Codec != valuelog.BlockCodecNone || dec.ShouldUpgradeAtGen1 {
			t.Fatalf("expected incompressible suppression, got %+v", dec)
		}
	})

	t.Run("incompressible_streak_does_not_suppress_storage_dense", func(t *testing.T) {
		dec := Resolve(Intent{
			Goal: GoalStorageDense,
			Tier: TierGen0HotValue,
		}, StreamObservation{IncompressibleStreak: IncompressibleBypassStreak})
		if !dec.Enabled || dec.Codec != valuelog.BlockCodecZSTD {
			t.Fatalf("storage_dense should remain enabled, got %+v", dec)
		}
	})

	t.Run("pareto_ratio_gate_prefers_minlz_when_zstd_extra_savings_below_threshold", func(t *testing.T) {
		// GoalBalanced requires 10% extra savings: minlz=0.50 -> zstd must be <=0.45.
		// Observed zstd=0.47 saves only 6%, so MinLZ wins and Gen 1 upgrade is skipped.
		decNoFsync := Resolve(Intent{
			Goal:       GoalBalanced,
			Tier:       TierGen0HotValue,
			Durability: DurabilityNoFsync,
		}, StreamObservation{ObservedMinLZRatio: 0.50, ObservedZSTDRatio: 0.47})
		if decNoFsync.Codec != valuelog.BlockCodecMinLZ || decNoFsync.ShouldUpgradeAtGen1 || decNoFsync.UpgradeZSTDLevel != 0 {
			t.Fatalf("expected MinLZ without upgrade and zero UpgradeZSTDLevel, got %+v", decNoFsync)
		}

		// Pareto fallback on TierGen0HotLeaf with DisableLeafHotMinLZ honors LZ4.
		decLeafFallback := Resolve(Intent{
			Goal: GoalStorageDense,
			Tier: TierGen0HotLeaf,
			Override: ExplicitOverride{
				DisableLeafHotMinLZ: true,
			},
		}, StreamObservation{ObservedMinLZRatio: 0.50, ObservedZSTDRatio: 0.495})
		if decLeafFallback.Codec != valuelog.BlockCodecLZ4 {
			t.Fatalf("expected TierGen0HotLeaf Pareto fallback to LZ4 when DisableLeafHotMinLZ=true, got %+v", decLeafFallback)
		}

		// Identical borderline ratios under GoalStorageDense: Gen 0 hot value
		// falls back to MinLZ, while TierColdCompact retains ZSTD.
		obsBorderline := StreamObservation{ObservedMinLZRatio: 0.50, ObservedZSTDRatio: 0.495}
		decHotDense := Resolve(Intent{Goal: GoalStorageDense, Tier: TierGen0HotValue}, obsBorderline)
		decColdDense := Resolve(Intent{Goal: GoalStorageDense, Tier: TierColdCompact}, obsBorderline)
		if decHotDense.Codec != valuelog.BlockCodecMinLZ {
			t.Fatalf("GoalStorageDense Gen 0 hot with borderline ratios=%v, want MinLZ", decHotDense.Codec)
		}
		if decColdDense.Codec != valuelog.BlockCodecZSTD || decColdDense.ZSTDLevel != ZSTDLevelBetter {
			t.Fatalf("GoalStorageDense Cold with borderline ratios=(%v,%v), want (ZSTD,better)", decColdDense.Codec, decColdDense.ZSTDLevel)
		}

		// Under strict fsync, Gen 0 ZSTD falls back to MinLZ when extra savings are too small.
		decStrict := Resolve(Intent{
			Goal:       GoalBalanced,
			Tier:       TierGen0HotValue,
			Durability: DurabilityStrictFsync,
		}, StreamObservation{ObservedMinLZRatio: 0.50, ObservedZSTDRatio: 0.47})
		if decStrict.Codec != valuelog.BlockCodecMinLZ {
			t.Fatalf("expected strict-fsync Pareto fallback to MinLZ, got %+v", decStrict)
		}

		// When ZSTD saves 20% (0.40 vs 0.50), ZSTD stays selected and Gen 1 upgrade stays enabled.
		decWorthwhile := Resolve(Intent{
			Goal:       GoalBalanced,
			Tier:       TierGen0HotValue,
			Durability: DurabilityNoFsync,
		}, StreamObservation{ObservedMinLZRatio: 0.50, ObservedZSTDRatio: 0.40})
		if decWorthwhile.Codec != valuelog.BlockCodecMinLZ || !decWorthwhile.ShouldUpgradeAtGen1 {
			t.Fatalf("expected Gen 1 upgrade when ZSTD saves 20%%, got %+v", decWorthwhile)
		}
	})

	t.Run("dict_observation_respects_goal_and_record_size", func(t *testing.T) {
		obsGood := StreamObservation{
			AvgRecordBytes:     4 << 10,
			ObservedMinLZRatio: 0.60,
			DictAvailable:      true,
			DictRatio:          0.35,
		}
		if dec := Resolve(Intent{Goal: GoalBalanced, Tier: TierGen0HotValue}, obsGood); !dec.UseDict {
			t.Fatalf("expected UseDict=true for GoalBalanced small records with strong dict win, got %+v", dec)
		}
		if dec := Resolve(Intent{Goal: GoalReadLatency, Tier: TierGen0HotValue}, obsGood); dec.UseDict {
			t.Fatalf("expected UseDict=false for GoalReadLatency, got %+v", dec)
		}
		if dec := Resolve(Intent{Goal: GoalWriteSpeed, Tier: TierGen0HotValue}, obsGood); dec.UseDict {
			t.Fatalf("expected UseDict=false for GoalWriteSpeed, got %+v", dec)
		}
		obsLarge := obsGood
		obsLarge.AvgRecordBytes = 32 << 10
		if dec := Resolve(Intent{Goal: GoalBalanced, Tier: TierGen0HotValue}, obsLarge); dec.UseDict {
			t.Fatalf("expected UseDict=false above adaptive record size cutoff, got %+v", dec)
		}
	})
}

func TestAllowsDict_Matrix(t *testing.T) {
	cases := []struct {
		name   string
		intent Intent
		want   bool
	}{
		{"balanced_warm", Intent{Goal: GoalBalanced, Tier: TierGen1WarmRewrite}, true},
		{"storage_dense_warm", Intent{Goal: GoalStorageDense, Tier: TierGen1WarmRewrite}, true},
		{"storage_dense_cold", Intent{Goal: GoalStorageDense, Tier: TierColdCompact}, true},
		{"off_warm", Intent{Goal: GoalOff, Tier: TierGen1WarmRewrite}, false},
		{"read_latency_warm", Intent{Goal: GoalReadLatency, Tier: TierGen1WarmRewrite}, false},
		{"write_speed_warm", Intent{Goal: GoalWriteSpeed, Tier: TierGen1WarmRewrite}, false},
		{"balanced_command_wal", Intent{Goal: GoalBalanced, Tier: TierGen0CommandWAL}, false},
		{"balanced_column_l0", Intent{Goal: GoalBalanced, Tier: TierGen0ColumnL0}, false},
		{"legacy_auto_off", Intent{Goal: GoalAuto, Tier: TierGen1WarmRewrite, Override: ExplicitOverride{HasMode: true, Mode: ModeOff}}, false},
		{"legacy_auto_block_warm", Intent{Goal: GoalAuto, Tier: TierGen1WarmRewrite, Override: ExplicitOverride{HasMode: true, Mode: ModeBlock, HasBlockCodec: true, BlockCodec: valuelog.BlockCodecZSTD}}, true},
		{"legacy_auto_dict_leaf_no_opt_in", Intent{Goal: GoalAuto, Tier: TierGen0HotLeaf, Override: ExplicitOverride{HasMode: true, Mode: ModeDict, AllowOuterLeafZSTD: false}}, false},
		{"legacy_auto_dict_leaf_opt_in", Intent{Goal: GoalAuto, Tier: TierGen0HotLeaf, Override: ExplicitOverride{HasMode: true, Mode: ModeDict, AllowOuterLeafZSTD: true}}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := AllowsDict(tc.intent); got != tc.want {
				t.Fatalf("AllowsDict(%s)=%t want %t", tc.name, got, tc.want)
			}
		})
	}
}
