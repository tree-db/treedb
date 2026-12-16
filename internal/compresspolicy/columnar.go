package compresspolicy

import (
	"strings"

	"treedb.dev/internal/valuelog"
)

const (
	// DefaultColumnarMinCompressBytes is the minimum raw payload length
	// eligible for columnar block compression; smaller payloads remain Raw.
	DefaultColumnarMinCompressBytes = 256
	// DefaultColumnarMinSavingsRatio requires a compressed payload to shrink
	// the raw block by at least 5% before replacing Raw.
	DefaultColumnarMinSavingsRatio = 0.05
	// DefaultColumnarBalancedZSTDMinExtraSave requires ZSTD to beat MinLZ by at
	// least 12% on regular balanced columnar blocks.
	DefaultColumnarBalancedZSTDMinExtraSave = 0.12
	// DefaultColumnarBalancedLargeBlockBytes is the raw payload size threshold
	// at which balanced columnar blocks raise the ZSTD upgrade bar to
	// DefaultColumnarBalancedLargeBlockZSTDMinExtraSave (regular large blocks)
	// or DefaultColumnarBalancedLargeDictZSTDMinExtraSave (large dictionary
	// blocks).
	DefaultColumnarBalancedLargeBlockBytes = 256 << 10
	// DefaultColumnarBalancedLargeBlockZSTDMinExtraSave requires ZSTD to beat
	// MinLZ by at least 15% on large balanced non-dictionary columnar blocks
	// (>= 256 KiB).
	DefaultColumnarBalancedLargeBlockZSTDMinExtraSave = 0.15
	// DefaultColumnarBalancedLargeDictZSTDMinExtraSave requires ZSTD to beat
	// MinLZ by at least 30% on large balanced part-level dictionary blocks
	// (>= 256 KiB). Unlike per-granule data blocks (small and lazily decoded
	// per surviving granule), a part's string dictionary must be decoded in
	// full when opened, making ZSTD's ~3-5x slower decode vs SIMD MinLZ
	// disproportionately costly when ZSTD only saves ~16-24% more space on
	// large string dictionaries.
	DefaultColumnarBalancedLargeDictZSTDMinExtraSave = 0.30
	// DefaultColumnarSpeedZSTDMinExtraSave requires ZSTD to beat MinLZ by at
	// least 25% on speed-biased columnar blocks.
	DefaultColumnarSpeedZSTDMinExtraSave = 0.25
	// DefaultColumnarDensityZSTDMinExtraSave requires ZSTD to beat MinLZ by at
	// least 3% on density-biased columnar blocks.
	DefaultColumnarDensityZSTDMinExtraSave = 0.03
	// DefaultColumnarSpeedSkipZSTDRatio skips ZSTD completely on speed-biased
	// columnar blocks when MinLZ already compresses to <= 60% of raw.
	DefaultColumnarSpeedSkipZSTDRatio = 0.60
)

// ColumnarBlockClass distinguishes regular columnar blocks (per-granule data
// and general metadata sections) from part-level string dictionary blocks when
// resolving balanced AutoCodec Pareto thresholds.
type ColumnarBlockClass uint8

const (
	// ColumnarBlockRegular represents per-granule data blocks and general
	// non-dictionary sections.
	ColumnarBlockRegular ColumnarBlockClass = iota
	// ColumnarBlockDictionary represents part-level string dictionary blocks,
	// which must be decoded in full on dictionary open rather than lazily per
	// pruned granule.
	ColumnarBlockDictionary
)

// ColumnarCodecSpec is the compiled AutoCodec admission, level, and Pareto
// selection plan for a single columnar block (granule or section).
type ColumnarCodecSpec struct {
	Enabled                  bool
	AllowZSTD                bool
	ZSTDLevel                ZSTDLevelHint
	MinCompressBytes         int
	MinSavingsRatio          float64
	ZSTDMinExtraSave         float64
	SkipZSTDWhenMinLZRatioLE float64
	ProbeZSTDOnMinLZReject   bool
}

func balancedColumnarZSTDMinExtraSave(blockBytes int, class ColumnarBlockClass) float64 {
	if blockBytes >= DefaultColumnarBalancedLargeBlockBytes {
		if class == ColumnarBlockDictionary {
			return DefaultColumnarBalancedLargeDictZSTDMinExtraSave
		}
		return DefaultColumnarBalancedLargeBlockZSTDMinExtraSave
	}
	return DefaultColumnarBalancedZSTDMinExtraSave
}

func columnarSpeedSpec() ColumnarCodecSpec {
	return ColumnarCodecSpec{
		Enabled:                  true,
		AllowZSTD:                true,
		ZSTDLevel:                ZSTDLevelFastest,
		MinCompressBytes:         DefaultColumnarMinCompressBytes,
		MinSavingsRatio:          DefaultColumnarMinSavingsRatio,
		ZSTDMinExtraSave:         DefaultColumnarSpeedZSTDMinExtraSave,
		SkipZSTDWhenMinLZRatioLE: DefaultColumnarSpeedSkipZSTDRatio,
		ProbeZSTDOnMinLZReject:   false,
	}
}

func columnarBalancedSpec(blockBytes int, level ZSTDLevelHint, class ColumnarBlockClass) ColumnarCodecSpec {
	return ColumnarCodecSpec{
		Enabled:                  true,
		AllowZSTD:                true,
		ZSTDLevel:                level,
		MinCompressBytes:         DefaultColumnarMinCompressBytes,
		MinSavingsRatio:          DefaultColumnarMinSavingsRatio,
		ZSTDMinExtraSave:         balancedColumnarZSTDMinExtraSave(blockBytes, class),
		SkipZSTDWhenMinLZRatioLE: 0,
		ProbeZSTDOnMinLZReject:   false,
	}
}

func columnarDenseSpec(level ZSTDLevelHint) ColumnarCodecSpec {
	return ColumnarCodecSpec{
		Enabled:                  true,
		AllowZSTD:                true,
		ZSTDLevel:                level,
		MinCompressBytes:         DefaultColumnarMinCompressBytes,
		MinSavingsRatio:          DefaultColumnarMinSavingsRatio,
		ZSTDMinExtraSave:         DefaultColumnarDensityZSTDMinExtraSave,
		SkipZSTDWhenMinLZRatioLE: 0,
		ProbeZSTDOnMinLZReject:   true,
	}
}

// ResolveColumnarSpec compiles a semantic (CompressionGoal, LifecycleTier)
// intent and raw block length into concrete columnar AutoCodec parameters for a
// regular columnar block (granule or non-dictionary section).
//
// Specialized columnar pre-transforms (ByteSplit4, delta/varint, front-coded
// string dictionaries) remain orthogonal; ResolveColumnarSpec governs outer
// block codec selection (Raw vs MinLZ vs ZSTD), ZSTD encoder level, Pareto
// MinLZ-vs-ZSTD extra-savings gates, and incompressible fast-reject behavior.
func ResolveColumnarSpec(intent Intent, blockBytes int) ColumnarCodecSpec {
	return ResolveColumnarSpecForClass(intent, blockBytes, ColumnarBlockRegular)
}

// ResolveColumnarSpecForClass compiles a semantic (CompressionGoal,
// LifecycleTier) intent, raw block length, and ColumnarBlockClass into concrete
// columnar AutoCodec parameters. Large part-level dictionary blocks
// (ColumnarBlockDictionary with blockBytes >= DefaultColumnarBalancedLargeBlockBytes)
// raise the balanced ZSTD upgrade bar to
// DefaultColumnarBalancedLargeDictZSTDMinExtraSave while leaving granules,
// small dictionaries, speed, and density policies unchanged.
func ResolveColumnarSpecForClass(intent Intent, blockBytes int, class ColumnarBlockClass) ColumnarCodecSpec {
	goal := intent.Goal
	if !goal.Valid() {
		goal = GoalAuto
	}

	switch goal {
	case GoalOff:
		return ColumnarCodecSpec{
			Enabled: false,
		}

	case GoalReadLatency:
		return ColumnarCodecSpec{
			Enabled:          true,
			AllowZSTD:        false,
			MinCompressBytes: DefaultColumnarMinCompressBytes,
			MinSavingsRatio:  DefaultColumnarMinSavingsRatio,
		}

	case GoalWriteSpeed:
		switch intent.Tier {
		case TierGen1ColumnL1, TierGen1WarmRewrite:
			if intent.Override.DisableGenerational {
				return columnarSpeedSpec()
			}
			return columnarBalancedSpec(blockBytes, ZSTDLevelDefault, class)
		case TierColdCompact:
			return columnarBalancedSpec(blockBytes, ZSTDLevelDefault, class)
		default: // TierGen0ColumnL0 or single-tier default
			return columnarSpeedSpec()
		}

	case GoalStorageDense:
		switch intent.Tier {
		case TierGen0ColumnL0:
			return columnarDenseSpec(ZSTDLevelDefault)
		default: // TierGen1ColumnL1, TierColdCompact, or single-tier default
			return columnarDenseSpec(ZSTDLevelBetter)
		}

	default: // GoalAuto, GoalBalanced
		switch intent.Tier {
		case TierGen0ColumnL0:
			return columnarSpeedSpec()
		case TierColdCompact:
			return columnarBalancedSpec(blockBytes, ZSTDLevelBetter, class)
		default: // TierGen1ColumnL1, TierGen1WarmRewrite, or single-tier default
			return columnarBalancedSpec(blockBytes, ZSTDLevelDefault, class)
		}
	}
}

// ColumnarProfileIntent maps a legacy AutoCodec profile name ("", "balanced",
// "speed", or "density") onto its canonical compresspolicy.Intent.
// Empty string maps to balanced (GoalBalanced, TierGen1ColumnL1).
func ColumnarProfileIntent(profile string) (Intent, bool) {
	switch strings.ToLower(strings.TrimSpace(profile)) {
	case "", "balanced":
		return Intent{Goal: GoalBalanced, Tier: TierGen1ColumnL1}, true
	case "speed":
		return Intent{Goal: GoalWriteSpeed, Tier: TierGen0ColumnL0}, true
	case "density":
		return Intent{Goal: GoalStorageDense, Tier: TierColdCompact}, true
	default:
		return Intent{}, false
	}
}

// ColumnarSpecProfileName returns the canonical 2-bit wire-header AutoCodec
// profile tag ("", "speed", "balanced", or "density") corresponding to spec.
func ColumnarSpecProfileName(spec ColumnarCodecSpec) string {
	if !spec.Enabled {
		return ""
	}
	if !spec.AllowZSTD || spec.SkipZSTDWhenMinLZRatioLE > 0 || spec.ZSTDLevel == ZSTDLevelFastest {
		return "speed"
	}
	if spec.ZSTDLevel == ZSTDLevelBetter {
		return "density"
	}
	return "balanced"
}

// RowStoreStoragePreset is the compiled value-log / outer-leaf compression
// preset for row-store storage helpers (ConfigureRowGroupValueLog and
// ConfigureRowStoreStorage).
type RowStoreStoragePreset struct {
	Goal                   CompressionGoal
	Mode                   CompressionMode
	BlockCodec             valuelog.BlockCodec
	AutoPolicy             AutoPolicy
	ZSTDLevel              ZSTDLevelHint
	AllowOuterLeafZSTD     bool
	IndexOuterLeavesInVLog bool
	TargetBlockBytes       int
	ShouldUpgradeAtGen1    bool
	UpgradeCodec           valuelog.BlockCodec
	UpgradeZSTDLevel       ZSTDLevelHint
}

// ResolveRowStorePreset compiles a semantic CompressionGoal and
// DurabilitySensitivity into concrete row-store value-log / outer-leaf storage
// settings backed by compresspolicy.Resolve.
func ResolveRowStorePreset(goal CompressionGoal, durability DurabilitySensitivity) RowStoreStoragePreset {
	if !goal.Valid() {
		goal = GoalAuto
	}
	effectiveGoal := goal
	if effectiveGoal == GoalAuto {
		effectiveGoal = GoalBalanced
	}

	if effectiveGoal == GoalOff {
		return RowStoreStoragePreset{
			Goal:       GoalOff,
			Mode:       ModeOff,
			BlockCodec: valuelog.BlockCodecNone,
		}
	}

	access := AccessMixed
	if effectiveGoal == GoalReadLatency {
		access = AccessPointRead
	}
	valDec := Resolve(Intent{
		Goal:       effectiveGoal,
		Tier:       TierGen0HotValue,
		Access:     access,
		Durability: durability,
	}, StreamObservation{})

	preset := RowStoreStoragePreset{
		Goal:                effectiveGoal,
		Mode:                ModeBlock,
		BlockCodec:          valDec.Codec,
		ZSTDLevel:           valDec.ZSTDLevel,
		TargetBlockBytes:    valDec.TargetFrameBytes,
		ShouldUpgradeAtGen1: valDec.ShouldUpgradeAtGen1,
		UpgradeCodec:        valDec.UpgradeCodec,
		UpgradeZSTDLevel:    valDec.UpgradeZSTDLevel,
	}

	switch effectiveGoal {
	case GoalReadLatency:
		preset.AutoPolicy = AutoPolicyThroughput
		preset.AllowOuterLeafZSTD = false
	case GoalWriteSpeed:
		preset.AutoPolicy = AutoPolicyThroughput
		preset.AllowOuterLeafZSTD = false
	case GoalStorageDense:
		preset.AutoPolicy = AutoPolicySize
		preset.AllowOuterLeafZSTD = true
		preset.IndexOuterLeavesInVLog = true
	default: // GoalBalanced
		preset.AutoPolicy = AutoPolicyBalanced
		preset.AllowOuterLeafZSTD = false
	}

	return preset
}
