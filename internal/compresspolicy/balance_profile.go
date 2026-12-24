package compresspolicy

import (
	"fmt"
	"strings"
)

// BalanceProfile is a first-class semantic compression balance profile shared
// across value logs, outer leaves, WAL, and typed columnar storage.
// Values fit in 5 bits (Code5Bit) for compact wire/header stamps.
type BalanceProfile uint8

const (
	BalanceAuto                       BalanceProfile = 0
	BalanceFastestPreferSpeed         BalanceProfile = 1
	BalanceReadLatency                BalanceProfile = 2
	BalanceBalancedPreferFast         BalanceProfile = 3
	BalanceBalanced                   BalanceProfile = 4
	BalanceReadHeavyFullSection       BalanceProfile = 5
	BalanceBestCompressionBoundedSlow BalanceProfile = 6
	BalanceOff                        BalanceProfile = 7
)

// Valid reports whether p is a defined BalanceProfile value.
func (p BalanceProfile) Valid() bool {
	return p <= BalanceOff
}

// GoalForBalanceProfile maps a semantic BalanceProfile to its corresponding
// coarse CompressionGoal for callers that consult Resolve().
func GoalForBalanceProfile(p BalanceProfile) CompressionGoal {
	switch p {
	case BalanceOff:
		return GoalOff
	case BalanceFastestPreferSpeed:
		return GoalWriteSpeed
	case BalanceReadLatency:
		return GoalReadLatency
	case BalanceBalancedPreferFast, BalanceBalanced, BalanceReadHeavyFullSection:
		return GoalBalanced
	case BalanceBestCompressionBoundedSlow:
		return GoalStorageDense
	default:
		return GoalAuto
	}
}

// Code5Bit returns the 5-bit compact wire representation of p.
func (p BalanceProfile) Code5Bit() uint8 {
	return uint8(p) & 0x1f
}

// String returns the canonical snake_case token for p.
func (p BalanceProfile) String() string {
	switch p {
	case BalanceAuto:
		return "auto"
	case BalanceFastestPreferSpeed:
		return "fastest_prefer_speed"
	case BalanceReadLatency:
		return "read_latency"
	case BalanceBalancedPreferFast:
		return "balanced_prefer_fast"
	case BalanceBalanced:
		return "balanced"
	case BalanceReadHeavyFullSection:
		return "read_heavy_full_section"
	case BalanceBestCompressionBoundedSlow:
		return "best_compression_bounded_slow"
	case BalanceOff:
		return "off"
	default:
		return fmt.Sprintf("unknown(%d)", uint8(p))
	}
}

// ParseBalanceProfile parses a BalanceProfile token (case-insensitive, allowing
// "_" or "-" separators and documented aliases).
func ParseBalanceProfile(raw string) (BalanceProfile, bool) {
	norm := strings.ToLower(strings.TrimSpace(raw))
	norm = strings.ReplaceAll(norm, "-", "_")
	switch norm {
	case "auto":
		return BalanceAuto, true
	case "fastest_prefer_speed", "write_speed", "speed", "writespeed":
		return BalanceFastestPreferSpeed, true
	case "read_latency", "readlatency":
		return BalanceReadLatency, true
	case "balanced_prefer_fast", "balanced_fast":
		return BalanceBalancedPreferFast, true
	case "balanced":
		return BalanceBalanced, true
	case "read_heavy_full_section", "read_heavy":
		return BalanceReadHeavyFullSection, true
	case "best_compression_bounded_slow", "storage_dense", "storagedense", "density", "archive", "dense":
		return BalanceBestCompressionBoundedSlow, true
	case "off", "none", "disabled":
		return BalanceOff, true
	default:
		return BalanceAuto, false
	}
}

// SectionRole describes how a compressed section is read in practice so
// ResolveBalanceObjective can choose the appropriate semantic balance profile.
type SectionRole uint8

const (
	SectionRoleDefault SectionRole = iota
	SectionRoleDataGranule
	SectionRoleFullDictionary
	SectionRoleMetadata
)

// String returns the canonical snake_case name of r.
func (r SectionRole) String() string {
	switch r {
	case SectionRoleDefault:
		return "default"
	case SectionRoleDataGranule:
		return "data_granule"
	case SectionRoleFullDictionary:
		return "full_dictionary"
	case SectionRoleMetadata:
		return "metadata"
	default:
		return fmt.Sprintf("unknown(%d)", uint8(r))
	}
}

// BalanceObjectiveSpec defines the continuous utility weights and hard
// feasibility floors/ceilings used to score CodecDescriptors with zero
// size-threshold special-case branches.
//
// Effective cost per raw byte (lower is better; score = -cost):
//
//	cost = SavedBytesWeight * ratio
//	     + EncodeTimeWeight * (encNsPerB / cpuRefNsPerByte)
//	     + DecodeTimeWeight * ExpectedDecodeMultiplier * (decNsPerB / cpuRefNsPerByte)
//	     + WorkingSetMemoryWeight * (encoderStateBytes / memoryRefBytes)
type BalanceObjectiveSpec struct {
	// Continuous utility weights & multipliers.
	SavedBytesWeight         float64
	EncodeTimeWeight         float64
	DecodeTimeWeight         float64
	ExpectedDecodeMultiplier float64
	WorkingSetMemoryWeight   float64

	// Hard feasibility floors/ceilings (0 = unconstrained where applicable).
	MinCompressibilitySave float64
	MinEncodeMBps          float64
	MaxDecodeNsPerByte     float64
	MaxReadAmpFactor       float64
	MaxEncoderStateBytes   int64
	HysteresisMargin       float64
}

// MaxEncodeNsPerByte converts MinEncodeMBps (MB/s = 1e6 B/s) into an upper
// bound on encode latency in nanoseconds per raw byte (0 when unconstrained).
func (s BalanceObjectiveSpec) MaxEncodeNsPerByte() float64 {
	if s.MinEncodeMBps <= 0 {
		return 0
	}
	return 1000.0 / s.MinEncodeMBps
}

// Reference scales converting physical CPU time and encoder working-set memory
// into dimensionless byte-ratio equivalents for linear utility scoring.
const (
	objectiveCPURefNsPerByte float64 = 100.0    // 10 MB/s baseline exchange rate
	objectiveMemRefBytes     float64 = 16 << 20 // 16 MiB baseline encoder state
)

// PolicyConfig lets advanced Go callers configure semantic compression policy
// explicitly with optional custom objective, registry, and calibrator.
type PolicyConfig struct {
	Profile            BalanceProfile
	Objective          BalanceObjectiveSpec
	HasCustomObjective bool
	Registry           *CodecRegistry
	Calibrator         *Calibrator
	CalibrationMode    CalibrationMode
	DisableCOWDictLZ4  bool
}

// BalanceObjectiveSpecForProfile returns the canonical continuous utility
// weights and feasibility bounds for profile.
func BalanceObjectiveSpecForProfile(profile BalanceProfile) BalanceObjectiveSpec {
	switch profile {
	case BalanceOff:
		return BalanceObjectiveSpec{}

	case BalanceFastestPreferSpeed:
		return BalanceObjectiveSpec{
			SavedBytesWeight:         1.0,
			EncodeTimeWeight:         3.0,
			DecodeTimeWeight:         0.5,
			ExpectedDecodeMultiplier: 1.0,
			WorkingSetMemoryWeight:   0.015,
			MinCompressibilitySave:   PromotionMinCompressibilitySave,
			MinEncodeMBps:            200,
			MaxReadAmpFactor:         DefaultMaxHotReadAmpFactor,
			HysteresisMargin:         DefaultHotHysteresisMargin,
		}

	case BalanceReadLatency:
		return BalanceObjectiveSpec{
			SavedBytesWeight:         0.6,
			EncodeTimeWeight:         1.0,
			DecodeTimeWeight:         4.0,
			ExpectedDecodeMultiplier: 4.0,
			WorkingSetMemoryWeight:   0.010,
			MinCompressibilitySave:   PromotionMinCompressibilitySave,
			MaxDecodeNsPerByte:       1.5,
			MaxReadAmpFactor:         DefaultMaxHotReadAmpFactor,
			HysteresisMargin:         DefaultHotHysteresisMargin,
		}

	case BalanceBalancedPreferFast:
		return BalanceObjectiveSpec{
			SavedBytesWeight:         1.0,
			EncodeTimeWeight:         0.35,
			DecodeTimeWeight:         0.25,
			ExpectedDecodeMultiplier: 1.0,
			WorkingSetMemoryWeight:   0.002,
			MinCompressibilitySave:   PromotionMinCompressibilitySave,
			MinEncodeMBps:            50,
			MaxReadAmpFactor:         DefaultMaxHotReadAmpFactor,
			HysteresisMargin:         DefaultHotHysteresisMargin,
		}

	case BalanceReadHeavyFullSection:
		return BalanceObjectiveSpec{
			SavedBytesWeight:         1.0,
			EncodeTimeWeight:         0.05,
			DecodeTimeWeight:         0.80,
			ExpectedDecodeMultiplier: 8.0,
			WorkingSetMemoryWeight:   0.001,
			MinCompressibilitySave:   PromotionMinCompressibilitySave,
			MaxReadAmpFactor:         DefaultMaxColdReadAmpFactor,
			HysteresisMargin:         DefaultColdHysteresisMargin,
		}

	case BalanceBestCompressionBoundedSlow:
		return BalanceObjectiveSpec{
			SavedBytesWeight:         1.0,
			EncodeTimeWeight:         0.01,
			DecodeTimeWeight:         0.02,
			ExpectedDecodeMultiplier: 1.0,
			WorkingSetMemoryWeight:   0.0,
			MinCompressibilitySave:   PromotionMinCompressibilitySave,
			MinEncodeMBps:            20,
			MaxReadAmpFactor:         DefaultMaxColdReadAmpFactor,
			HysteresisMargin:         DefaultColdHysteresisMargin,
		}

	default: // BalanceBalanced, BalanceAuto
		return BalanceObjectiveSpec{
			SavedBytesWeight:         1.0,
			EncodeTimeWeight:         0.15,
			DecodeTimeWeight:         0.20,
			ExpectedDecodeMultiplier: 1.0,
			WorkingSetMemoryWeight:   0.001,
			MinCompressibilitySave:   PromotionMinCompressibilitySave,
			MaxReadAmpFactor:         DefaultMaxHotReadAmpFactor,
			HysteresisMargin:         DefaultHotHysteresisMargin,
		}
	}
}

// BalanceObjectiveOverrides carries optional positive overrides for continuous
// utility weights and hard feasibility bounds applied on top of the resolved
// BalanceObjectiveSpec. Zero values inherit the profile default.
// It is a flat value struct of float64 fields so Intent remains comparable.
type BalanceObjectiveOverrides struct {
	SavedBytesWeight   float64
	EncodeTimeWeight   float64
	DecodeTimeWeight   float64
	MinEncodeMBps      float64
	MaxDecodeNsPerByte float64
	MaxReadAmpFactor   float64
}

func applyBalanceObjectiveOverrides(spec BalanceObjectiveSpec, ov BalanceObjectiveOverrides) BalanceObjectiveSpec {
	if validPositiveFloat(ov.SavedBytesWeight) {
		spec.SavedBytesWeight = ov.SavedBytesWeight
	}
	if validPositiveFloat(ov.EncodeTimeWeight) {
		spec.EncodeTimeWeight = ov.EncodeTimeWeight
	}
	if validPositiveFloat(ov.DecodeTimeWeight) {
		spec.DecodeTimeWeight = ov.DecodeTimeWeight
	}
	if validPositiveFloat(ov.MinEncodeMBps) {
		spec.MinEncodeMBps = ov.MinEncodeMBps
	}
	if validPositiveFloat(ov.MaxDecodeNsPerByte) {
		spec.MaxDecodeNsPerByte = ov.MaxDecodeNsPerByte
	}
	if validPositiveFloat(ov.MaxReadAmpFactor) {
		spec.MaxReadAmpFactor = ov.MaxReadAmpFactor
	}
	return spec
}

// ResolveBalanceObjective deterministically maps (Intent, SectionRole) onto the
// effective BalanceProfile and BalanceObjectiveSpec.
func ResolveBalanceObjective(intent Intent, role SectionRole) (BalanceProfile, BalanceObjectiveSpec) {
	if intent.Goal == GoalOff || intent.BalanceProfile == BalanceOff ||
		(intent.Goal == GoalAuto && intent.Override.HasMode && intent.Override.Mode == ModeOff) {
		return BalanceOff, BalanceObjectiveSpec{}
	}
	if intent.BalanceProfile != BalanceAuto && intent.BalanceProfile.Valid() {
		return intent.BalanceProfile, applyBalanceObjectiveOverrides(
			BalanceObjectiveSpecForProfile(intent.BalanceProfile),
			intent.ObjectiveOverrides,
		)
	}

	var prof BalanceProfile
	switch intent.Goal {
	case GoalWriteSpeed:
		prof = BalanceFastestPreferSpeed
	case GoalReadLatency:
		prof = BalanceReadLatency
	case GoalStorageDense:
		prof = BalanceBestCompressionBoundedSlow
	case GoalBalanced:
		switch {
		case role == SectionRoleFullDictionary:
			prof = BalanceReadHeavyFullSection
		case intent.Tier == TierGen0HotLeaf && !intent.Override.AllowOuterLeafZSTD:
			prof = BalanceReadLatency
		case intent.Tier == TierGen0ColumnL0:
			prof = BalanceFastestPreferSpeed
		case intent.Tier == TierGen1ColumnL1:
			prof = BalanceBalancedPreferFast
		case intent.Tier == TierColdCompact:
			prof = BalanceBestCompressionBoundedSlow
		default:
			prof = BalanceBalanced
		}
	default: // GoalAuto
		switch {
		case role == SectionRoleFullDictionary:
			prof = BalanceReadHeavyFullSection
		case intent.Tier == TierGen0HotLeaf:
			if intent.Override.AllowOuterLeafZSTD {
				prof = BalanceBalancedPreferFast
			} else {
				prof = BalanceReadLatency
			}
		case intent.Tier == TierGen0HotValue, intent.Tier == TierGen0CommandWAL, intent.Tier == TierGen0ColumnL0:
			prof = BalanceFastestPreferSpeed
		case intent.Tier == TierGen1ColumnL1:
			prof = BalanceBalancedPreferFast
		case intent.Tier == TierGen1WarmRewrite:
			prof = BalanceBalanced
		case intent.Tier == TierColdCompact:
			prof = BalanceBestCompressionBoundedSlow
		default:
			prof = BalanceBalanced
		}
	}

	return prof, applyBalanceObjectiveOverrides(
		BalanceObjectiveSpecForProfile(prof),
		intent.ObjectiveOverrides,
	)
}
