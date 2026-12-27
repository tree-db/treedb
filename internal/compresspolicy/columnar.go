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
	// DefaultColumnarCheapSkipBytesPerRow skips expensive numeric/entropy
	// columnar trials under GoalAuto, GoalBalanced, and GoalReadLatency once a
	// fast codec already compresses to <= 0.15 bytes/row.
	DefaultColumnarCheapSkipBytesPerRow = 0.15
	// DefaultColumnarBalancedSkipZSTDRatio skips ZSTD on balanced/auto
	// columnar blocks when a fast codec already compresses to <= 25% of raw.
	// This is stricter than DefaultColumnarSpeedSkipZSTDRatio (0.60), which
	// remains unchanged for GoalWriteSpeed and ObjectiveThroughputHot.
	DefaultColumnarBalancedSkipZSTDRatio = 0.25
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
	// ColumnarBlockInteger represents integer/boolean/code column blocks.
	ColumnarBlockInteger
	// ColumnarBlockString represents variable-length string/byte column blocks.
	ColumnarBlockString
	// ColumnarBlockVector represents dense or packed vector column blocks.
	ColumnarBlockVector
	// ColumnarBlockNoisy represents incompressible/high-entropy blocks.
	ColumnarBlockNoisy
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
		Mode:                ModeAuto,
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

// ColumnarDataClass identifies the logical data class of a typed-column block
// for shared Auto cost competition (CompeteColumnarCandidates).
//
// Important distinction: ColumnarClassLargeDictionary refers to a **logical
// string dictionary** section (decoded in full when a columnar part is opened),
// NOT a value-log **compression dictionary**. Compression dictionaries are
// illegal on StreamColumn; only raw, MinLZ, and plain ZSTD are legal on
// StreamColumn (pre-transforms such as ByteSplit4 are separate steps encoded
// under plain ZSTD).
type ColumnarDataClass uint8

const (
	ColumnarClassRegular ColumnarDataClass = iota
	ColumnarClassInteger
	ColumnarClassString
	ColumnarClassLargeDictionary
	ColumnarClassVector
	ColumnarClassNoisy
)

// String returns the canonical bounded label for c.
func (c ColumnarDataClass) String() string {
	switch c {
	case ColumnarClassRegular:
		return "regular"
	case ColumnarClassInteger:
		return "integer"
	case ColumnarClassString:
		return "string"
	case ColumnarClassLargeDictionary:
		return "large_dictionary"
	case ColumnarClassVector:
		return "vector"
	case ColumnarClassNoisy:
		return "noisy"
	default:
		return "unknown"
	}
}

// ColumnarDataClassForBlock maps a ColumnarBlockClass and raw block length onto
// the corresponding ColumnarDataClass.
func ColumnarDataClassForBlock(class ColumnarBlockClass, blockBytes int) ColumnarDataClass {
	switch class {
	case ColumnarBlockDictionary:
		if blockBytes >= DefaultColumnarBalancedLargeBlockBytes {
			return ColumnarClassLargeDictionary
		}
		return ColumnarClassString
	case ColumnarBlockInteger:
		return ColumnarClassInteger
	case ColumnarBlockString:
		return ColumnarClassString
	case ColumnarBlockVector:
		return ColumnarClassVector
	case ColumnarBlockNoisy:
		return ColumnarClassNoisy
	default:
		return ColumnarClassRegular
	}
}

// DefaultLargeDictReadAmpFactor models the full-dictionary decode amplification
// penalty charged to ZSTD when opening a large (>= 256 KiB) logical string
// dictionary part (compared to lazy per-granule decode for regular blocks).
const DefaultLargeDictReadAmpFactor = 4.5

// ColumnarDecisionSummary exposes bounded, zero-allocation attribution for one
// typed-column block competition decision alongside the shared #652/#658
// 5-key BoundedDecisionCounters.
type ColumnarDecisionSummary struct {
	ObservedClass   string                  `json:"observed_class"`
	EligibleChoices int                     `json:"eligible_choices"`
	ActualCodec     string                  `json:"actual_codec"`
	FallbackReason  string                  `json:"fallback_reason"`
	Counters        BoundedDecisionCounters `json:"counters"`
}

func resolveColumnarCompetitionObjective(intent Intent) CompetitionObjective {
	switch intent.Goal {
	case GoalStorageDense:
		return ObjectiveNetBytesCold
	case GoalReadLatency:
		return ObjectiveThroughputHot
	case GoalWriteSpeed:
		switch intent.Tier {
		case TierGen1ColumnL1, TierGen1WarmRewrite, TierColdCompact:
			if intent.Override.DisableGenerational {
				return ObjectiveThroughputHot
			}
			return ObjectiveBalanced
		default:
			return ObjectiveThroughputHot
		}
	default: // GoalAuto, GoalBalanced
		switch intent.Tier {
		case TierGen0ColumnL0:
			return ObjectiveThroughputHot
		case TierColdCompact:
			return ObjectiveNetBytesCold
		default:
			return ObjectiveBalanced
		}
	}
}

// ColumnarEffectiveIntentLabel returns the canonical objective-based
// EffectiveIntent counter label for StreamColumn under intent (matching
// CompeteColumnarCandidates / CompeteCandidates).
func ColumnarEffectiveIntentLabel(intent Intent) string {
	effObj := resolveCompetitionObjective(intent, resolveColumnarCompetitionObjective(intent))
	return effectiveIntentLabel(StreamColumn, effObj)
}

// ColumnarEffectiveMaxReadAmpFactor returns the effective read-amplification
// ceiling enforced by CompeteColumnarCandidates for intent and lim.
func ColumnarEffectiveMaxReadAmpFactor(intent Intent, lim CompetitionLimits) float64 {
	effObj := resolveCompetitionObjective(intent, resolveColumnarCompetitionObjective(intent))
	effLim := normalizeCompetitionLimits(intent, effObj, lim)
	return effLim.MaxReadAmpFactor
}

// CompeteColumnarCandidates evaluates legal StreamColumn candidates using the
// shared #658 CompeteCandidates engine with zero heap allocations.
//
// Rules enforced:
//   - Filters exclusively to StreamColumn legal encodings (raw, MinLZ, and
//     plain ZSTD); compression dictionaries, Snappy, LZ4, and ZSTDByteSplit4
//     are rejected by IsCandidateLegalForStream.
//   - Accounts for transformMetaBytes in HeaderBytes for non-raw candidates.
//   - Distinguishes logical string dictionaries (ColumnarClassLargeDictionary)
//     by applying DefaultLargeDictReadAmpFactor to ZSTD when no explicit
//     ReadAmpFactor is already set, reflecting full-open decode amplification.
//   - Emits bounded ColumnarDecisionSummary attribution (observed_class,
//     eligible_choices, actual_codec, fallback_reason) plus #652/#658 counters.
func CompeteColumnarCandidates(
	intent Intent,
	blockBytes int,
	class ColumnarDataClass,
	transformMetaBytes int64,
	lim CompetitionLimits,
	cands []CandidateObservation,
) (CompetitionResult, ColumnarDecisionSummary, error) {
	if transformMetaBytes < 0 {
		transformMetaBytes = 0
	}
	obj := resolveColumnarCompetitionObjective(intent)

	// Apply transform metadata + large logical dictionary decode amplification
	// on a fixed stack buffer (zero heap allocations for standard <= 12 choices).
	var stackBuf [12]CandidateObservation
	work := cands
	if len(cands) <= len(stackBuf) {
		copy(stackBuf[:len(cands)], cands)
		work = stackBuf[:len(cands)]
	} else {
		work = make([]CandidateObservation, len(cands))
		copy(work, cands)
	}
	for i := range work {
		if work[i].ID.IsRaw() {
			continue
		}
		if transformMetaBytes > 0 && work[i].HeaderBytes >= 0 {
			work[i].HeaderBytes = satAddInt64(work[i].HeaderBytes, transformMetaBytes)
		}
		if class == ColumnarClassLargeDictionary && blockBytes >= DefaultColumnarBalancedLargeBlockBytes &&
			IsZSTDCodec(work[i].ID.Codec) && work[i].ReadAmpFactor <= 0 {
			work[i].ReadAmpFactor = DefaultLargeDictReadAmpFactor
		}
	}

	res, err := CompeteCandidates(intent, StreamColumn, obj, lim, 0, work)
	if err != nil {
		return CompetitionResult{}, ColumnarDecisionSummary{}, err
	}
	fallback := res.SkipReason
	if fallback == "none" {
		fallback = ""
	}
	summary := ColumnarDecisionSummary{
		ObservedClass:   class.String(),
		EligibleChoices: res.EligibleCount,
		ActualCodec:     res.Winner.Name(),
		FallbackReason:  fallback,
		Counters:        res.Counters,
	}
	return res, summary, nil
}
