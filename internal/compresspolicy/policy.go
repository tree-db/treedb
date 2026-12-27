package compresspolicy

import (
	"fmt"
	"math"
	"strings"

	"treedb.dev/internal/valuelog"
)

// CompressionGoal expresses the caller's high-level semantic compression intent
// across storage lifecycle tiers (Gen 0 hot writes, Gen >= 1 warm rewrites/packs,
// and cold compaction).
type CompressionGoal uint8

const (
	// GoalAuto preserves explicit low-level overrides when supplied, or applies
	// TreeDB's generation-tiered Pareto default when no explicit override is set.
	GoalAuto CompressionGoal = iota
	// GoalBalanced balances write throughput, read latency, and settled footprint
	// using durability-aware Gen 0 codecs and ZSTD at Gen >= 1.
	GoalBalanced
	// GoalWriteSpeed prioritizes Gen 0 ingest throughput with MinLZ and upgrades
	// settled Gen >= 1 data to ZSTD when generational maintenance is enabled.
	GoalWriteSpeed
	// GoalReadLatency prioritizes point-read decode latency with fast-decode
	// MinLZ frames, bounded frame grouping, and no dictionary overhead.
	GoalReadLatency
	// GoalStorageDense prioritizes minimal on-disk footprint using ZSTD across
	// Gen 0 (fastest), Gen >= 1 (default), and cold compaction (better).
	GoalStorageDense
	// GoalOff disables compression across all lifecycle tiers.
	GoalOff
)

// Valid reports whether g is a defined CompressionGoal value.
func (g CompressionGoal) Valid() bool {
	return g <= GoalOff
}

// String returns the canonical snake_case name of g.
func (g CompressionGoal) String() string {
	switch g {
	case GoalAuto:
		return "auto"
	case GoalBalanced:
		return "balanced"
	case GoalWriteSpeed:
		return "write_speed"
	case GoalReadLatency:
		return "read_latency"
	case GoalStorageDense:
		return "storage_dense"
	case GoalOff:
		return "off"
	default:
		return fmt.Sprintf("unknown(%d)", uint8(g))
	}
}

// ParseGoal parses a CompressionGoal token (case-insensitive, allowing "_" or "-"
// separators and common aliases such as "none" for "off").
func ParseGoal(raw string) (CompressionGoal, bool) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "auto":
		return GoalAuto, true
	case "balanced":
		return GoalBalanced, true
	case "write_speed", "write-speed", "writespeed":
		return GoalWriteSpeed, true
	case "read_latency", "read-latency", "readlatency":
		return GoalReadLatency, true
	case "storage_dense", "storage-dense", "storagedense", "dense":
		return GoalStorageDense, true
	case "off", "none", "disabled":
		return GoalOff, true
	default:
		return GoalAuto, false
	}
}

// LifecycleTier identifies where in the storage lifecycle a write or rewrite occurs.
type LifecycleTier uint8

const (
	TierGen0HotValue LifecycleTier = iota
	TierGen0HotLeaf
	TierGen0CommandWAL
	TierGen0ColumnL0
	TierGen1WarmRewrite
	TierGen1ColumnL1
	TierColdCompact
)

// String returns a human-readable name for the lifecycle tier.
func (t LifecycleTier) String() string {
	switch t {
	case TierGen0HotValue:
		return "gen0_hot_value"
	case TierGen0HotLeaf:
		return "gen0_hot_leaf"
	case TierGen0CommandWAL:
		return "gen0_command_wal"
	case TierGen0ColumnL0:
		return "gen0_column_l0"
	case TierGen1WarmRewrite:
		return "gen1_warm_rewrite"
	case TierGen1ColumnL1:
		return "gen1_column_l1"
	case TierColdCompact:
		return "cold_compact"
	default:
		return fmt.Sprintf("unknown(%d)", uint8(t))
	}
}

// AccessHint guides frame grouping size and K bounds for expected read patterns.
type AccessHint uint8

const (
	AccessMixed AccessHint = iota
	AccessPointRead
	AccessSequentialScan
)

// String returns a human-readable name for the access hint.
func (a AccessHint) String() string {
	switch a {
	case AccessMixed:
		return "mixed"
	case AccessPointRead:
		return "point_read"
	case AccessSequentialScan:
		return "sequential_scan"
	default:
		return fmt.Sprintf("unknown(%d)", uint8(a))
	}
}

// DurabilitySensitivity describes the fsync cost profile of Gen 0 writes.
// Under DurabilityNoFsync, larger temporary MinLZ segments do not pay an extra
// per-write fsync penalty before Gen 1 upgrade; under fsync-backed durability,
// smaller ZSTD Fastest frames can reduce fsync write amplification.
type DurabilitySensitivity uint8

const (
	DurabilityNoFsync DurabilitySensitivity = iota
	DurabilityRelaxed
	DurabilityStrictFsync
)

// String returns a human-readable name for the durability sensitivity.
func (d DurabilitySensitivity) String() string {
	switch d {
	case DurabilityNoFsync:
		return "no_fsync"
	case DurabilityRelaxed:
		return "relaxed"
	case DurabilityStrictFsync:
		return "strict_fsync"
	default:
		return fmt.Sprintf("unknown(%d)", uint8(d))
	}
}

// ZSTDLevelHint selects the relative ZSTD encoder speed/density level without
// coupling callers to an external compression library enum.
type ZSTDLevelHint uint8

const (
	ZSTDLevelFastest ZSTDLevelHint = iota
	ZSTDLevelDefault
	ZSTDLevelBetter
	ZSTDLevelBest
)

// String returns a human-readable name for the ZSTD level hint.
func (l ZSTDLevelHint) String() string {
	switch l {
	case ZSTDLevelFastest:
		return "fastest"
	case ZSTDLevelDefault:
		return "default"
	case ZSTDLevelBetter:
		return "better"
	case ZSTDLevelBest:
		return "best"
	default:
		return fmt.Sprintf("unknown(%d)", uint8(l))
	}
}

// CompressionMode mirrors ValueLogCompressionMode without importing engine/db.
type CompressionMode uint8

const (
	ModeDefault CompressionMode = iota
	ModeOff
	ModeBlock
	ModeDict
	ModeAuto
)

// AutoPolicy mirrors ValueLogAutoPolicy without importing engine/db.
type AutoPolicy uint8

const (
	AutoPolicyBalanced AutoPolicy = iota
	AutoPolicyThroughput
	AutoPolicySize
)

// ExplicitOverride captures explicit legacy or low-level compression overrides.
// When Intent.Goal is GoalAuto and legacy override fields are supplied, Resolve
// preserves exact legacy behavior. When Intent.Goal is an explicit semantic goal
// (GoalBalanced, GoalWriteSpeed, GoalReadLatency, GoalStorageDense, GoalOff),
// the semantic goal is authoritative while structural guards (DisableGenerational,
// DisableLeafHotMinLZ, AllowOuterLeafZSTD) continue to apply where appropriate.
type ExplicitOverride struct {
	HasMode             bool
	Mode                CompressionMode
	HasBlockCodec       bool
	BlockCodec          valuelog.BlockCodec
	HasAutoPolicy       bool
	AutoPolicy          AutoPolicy
	HasBlockZSTDLevel   bool
	BlockZSTDLevel      ZSTDLevelHint
	AllowOuterLeafZSTD  bool
	DisableLeafHotMinLZ bool
	HotValueLogMinLZ    bool
	DisableGenerational bool
	DisableCOWDictLZ4   bool
}

// StreamObservation carries optional runtime stream observations used to refine
// adaptive codec/dict choices. A zero StreamObservation yields a pure static
// policy decision.
type StreamObservation struct {
	PayloadBytes         int
	AvgRecordBytes       int
	ObservedMinLZRatio   float64
	ObservedZSTDRatio    float64
	IncompressibleStreak int
	DictAvailable        bool
	DictRatio            float64
}

// Intent is the full semantic input to the compression policy compiler.
type Intent struct {
	Goal               CompressionGoal
	Tier               LifecycleTier
	Stream             StreamClass
	Access             AccessHint
	Durability         DurabilitySensitivity
	Override           ExplicitOverride
	BalanceProfile     BalanceProfile
	ObjectiveOverrides BalanceObjectiveOverrides
	CalibrationMode    CalibrationMode
	Calibrator         *Calibrator
	Registry           *CodecRegistry
}

// Decision is the compiled compression plan for a given Intent and observation.
type Decision struct {
	Enabled             bool
	Codec               valuelog.BlockCodec
	ZSTDLevel           ZSTDLevelHint
	UseDict             bool
	TargetFrameBytes    int
	MaxFrameK           int
	ZSTDMinExtraSave    float64
	ShouldUpgradeAtGen1 bool
	UpgradeCodec        valuelog.BlockCodec
	UpgradeZSTDLevel    ZSTDLevelHint
}

const (
	// Pareto MinLZ-vs-ZSTD extra-savings thresholds.
	zstdMinExtraSaveWriteSpeed   = 0.20
	zstdMinExtraSaveReadLatency  = 0.25
	zstdMinExtraSaveBalanced     = 0.10
	zstdMinExtraSaveStorageDense = 0.03

	// IncompressibleBypassStreak is the consecutive incompressible streak at
	// which Gen 0 adaptive policies suppress compression to avoid wasted CPU.
	IncompressibleBypassStreak = 8

	// Default adaptive dictionary guardrails.
	adaptiveDictMaxAvgRecordBytes = 16 << 10
	adaptiveDictMaxRatio          = 0.85

	// DefaultLeafVLogAutoTargetFrameBytes bounds grouped raw frame size for
	// StreamLeafVLog under GoalAuto (<= 16 KiB raw, K <= 4 pages of 4 KiB).
	DefaultLeafVLogAutoTargetFrameBytes = 16 << 10
	// DefaultLeafVLogAutoMaxFrameK caps grouped outer-leaf frame size for
	// StreamLeafVLog under GoalAuto so single-leaf cache misses avoid high
	// read amplification.
	DefaultLeafVLogAutoMaxFrameK = 4
)

func isLeafVLogFastAuto(intent Intent) bool {
	if intent.Goal != GoalAuto || intent.Stream != StreamLeafVLog {
		return false
	}
	ov := intent.Override
	if ov.AllowOuterLeafZSTD {
		return false
	}
	if ov.HasBlockCodec && IsZSTDCodec(ov.BlockCodec) {
		return false
	}
	if intent.BalanceProfile != BalanceAuto && intent.BalanceProfile != BalanceReadLatency {
		return false
	}
	// Preserve explicit dictionary mode and explicit legacy ModeBlock pins on
	// settled (non-Gen0) tiers for callers that explicitly configure
	// ValueLogCompressionDict or ValueLogCompressionBlock.
	if ov.HasMode && (ov.Mode == ModeDict || ov.Mode == ModeBlock) && !isGen0Tier(intent.Tier) {
		return false
	}
	// Route through ResolveBalanceObjective: on TierGen0HotLeaf without
	// AllowOuterLeafZSTD, BalanceReadLatency enforces tight decode latency
	// under which LZ4 naturally outscores MinLZ and ZSTD.
	if isGen0Tier(intent.Tier) {
		prof, _ := ResolveBalanceObjective(intent, SectionRoleDefault)
		return prof == BalanceReadLatency
	}
	return true
}

func leafVLogAutoFastCodec(ov ExplicitOverride) valuelog.BlockCodec {
	if ov.HasBlockCodec && isExplicitAutoBlockCodec(ov.BlockCodec) && !IsZSTDCodec(ov.BlockCodec) {
		return ov.BlockCodec
	}
	if ov.HasBlockCodec && ov.BlockCodec == valuelog.BlockCodecSnappy &&
		((ov.HasMode && ov.Mode == ModeBlock) || (ov.HasAutoPolicy && ov.AutoPolicy == AutoPolicyThroughput)) {
		return valuelog.BlockCodecSnappy
	}
	// Benchmark-backed winner for 4-16 KiB prefix+columnar outer-leaf frames
	// (BenchmarkOuterLeafFrameCodecs_RandomAndSequentialDecode): LZ4 beats
	// MinLZ by 2.25x random single-leaf decode / 2.37x seq scan at K=4.
	return valuelog.BlockCodecLZ4
}

// IsZSTDCodec reports whether codec is a ZSTD block codec variant.
func IsZSTDCodec(codec valuelog.BlockCodec) bool {
	return codec == valuelog.BlockCodecZSTD || codec == valuelog.BlockCodecZSTDByteSplit4
}

// ShouldPreferMinLZOverZSTD reports whether MinLZ should be preferred over ZSTD
// given observed compressed/raw ratios and the minimum fractional extra savings
// required for ZSTD to justify its higher CPU cost.
func ShouldPreferMinLZOverZSTD(minExtraSave, minlzRatio, zstdRatio float64) bool {
	minlzRatio = normalizeRatio(minlzRatio)
	zstdRatio = normalizeRatio(zstdRatio)
	if minlzRatio <= 0 || zstdRatio <= 0 {
		return false
	}
	if minExtraSave < 0 {
		minExtraSave = 0
	}
	return zstdRatio > minlzRatio*(1.0-minExtraSave)+1e-9
}

func normalizeRatio(r float64) float64 {
	if math.IsNaN(r) || math.IsInf(r, 0) || r <= 0 {
		return 0
	}
	if r > 1.0 {
		return 1.0
	}
	return r
}

func hasLegacyOverride(ov ExplicitOverride) bool {
	return ov.HasMode || ov.HasBlockCodec || ov.HasAutoPolicy || ov.AllowOuterLeafZSTD || ov.HotValueLogMinLZ
}

func hotLeafFastCodec(ov ExplicitOverride) valuelog.BlockCodec {
	if ov.DisableLeafHotMinLZ {
		return valuelog.BlockCodecLZ4
	}
	return valuelog.BlockCodecMinLZ
}

func hotValueMinLZDowngradeActive(intent Intent) bool {
	ov := intent.Override
	if intent.Tier != TierGen0HotValue || intent.Goal != GoalAuto {
		return false
	}
	if !ov.HotValueLogMinLZ || ov.DisableGenerational || !ov.HasBlockCodec || ov.BlockCodec != valuelog.BlockCodecZSTD {
		return false
	}
	mode := ModeDefault
	if ov.HasMode {
		mode = ov.Mode
	}
	autoPolicy := AutoPolicyBalanced
	if ov.HasAutoPolicy {
		autoPolicy = ov.AutoPolicy
	}
	return mode == ModeBlock || ((mode == ModeDefault || mode == ModeAuto) && autoPolicy != AutoPolicySize)
}

func fallbackLegacyBlockCodec(codec valuelog.BlockCodec) valuelog.BlockCodec {
	switch codec {
	case valuelog.BlockCodecSnappy, valuelog.BlockCodecLZ4, valuelog.BlockCodecZSTD, valuelog.BlockCodecZSTDByteSplit4, valuelog.BlockCodecMinLZ:
		return codec
	default:
		return valuelog.BlockCodecSnappy
	}
}

func isExplicitAutoBlockCodec(codec valuelog.BlockCodec) bool {
	return codec == valuelog.BlockCodecLZ4 ||
		codec == valuelog.BlockCodecZSTD ||
		codec == valuelog.BlockCodecZSTDByteSplit4 ||
		codec == valuelog.BlockCodecMinLZ
}

func frameGeometry(intent Intent) (targetBytes int, maxK int) {
	goal, tier, access := effectiveGoal(intent), intent.Tier, intent.Access
	if goal == GoalOff {
		return 0, 0
	}
	if isLeafVLogFastAuto(intent) ||
		(goal == GoalAuto && tier == TierGen0HotLeaf && !intent.Override.AllowOuterLeafZSTD && !(intent.Override.HasBlockCodec && IsZSTDCodec(intent.Override.BlockCodec))) {
		return DefaultLeafVLogAutoTargetFrameBytes, DefaultLeafVLogAutoMaxFrameK
	}
	if goal == GoalReadLatency {
		switch tier {
		case TierGen0HotLeaf:
			return 32 << 10, 8
		default:
			switch access {
			case AccessPointRead:
				return 16 << 10, 4
			case AccessSequentialScan:
				return 32 << 10, 16
			default:
				return 16 << 10, 8
			}
		}
	}
	switch tier {
	case TierGen0HotLeaf:
		switch access {
		case AccessPointRead:
			return 16 << 10, 4
		case AccessSequentialScan:
			return 64 << 10, 16
		default:
			return 32 << 10, 8
		}
	case TierGen0CommandWAL:
		return 64 << 10, 32
	case TierGen0ColumnL0:
		return 64 << 10, 32
	case TierGen1WarmRewrite, TierGen1ColumnL1:
		switch access {
		case AccessPointRead:
			return 32 << 10, 16
		case AccessSequentialScan:
			return 256 << 10, 64
		default:
			return 64 << 10, 64
		}
	case TierColdCompact:
		switch access {
		case AccessPointRead:
			return 64 << 10, 16
		case AccessSequentialScan:
			return 256 << 10, 128
		default:
			return 128 << 10, 64
		}
	default: // TierGen0HotValue
		switch access {
		case AccessPointRead:
			return 16 << 10, 8
		case AccessSequentialScan:
			return 128 << 10, 64
		default:
			return 32 << 10, 32
		}
	}
}

func legacyZSTDMinExtraSave(policy AutoPolicy) float64 {
	switch policy {
	case AutoPolicyThroughput:
		return zstdMinExtraSaveReadLatency
	case AutoPolicySize:
		return zstdMinExtraSaveStorageDense
	default:
		return zstdMinExtraSaveBalanced
	}
}

func defaultZSTDLevelForTier(tier LifecycleTier, goal CompressionGoal) ZSTDLevelHint {
	switch tier {
	case TierColdCompact:
		if goal == GoalWriteSpeed {
			return ZSTDLevelDefault
		}
		return ZSTDLevelBetter
	case TierGen1WarmRewrite, TierGen1ColumnL1:
		return ZSTDLevelDefault
	default:
		return ZSTDLevelFastest
	}
}

// Resolve compiles Intent and StreamObservation into a single deterministic
// Decision across value-log, outer-leaf, WAL, and column tiers.
//
// For multi-candidate empirical comparison over an immutable sample, use
// CompeteCandidates (candidate_competition.go):
//   - Filters candidates BEFORE scoring by explicit intent, tier, stream class
//     (value_vlog/leaf_vlog/wal/column), encoder/reader support, alignment
//     (ByteSplit4 requires rawBytes >= 4 && rawBytes%4 == 0), dictionary legality
//     (only ZSTD and LZ4 support dicts; no MinLZ/Snappy/ByteSplit4 dicts),
//     dictionary availability, and feasibility ceilings (MaxReadAmpFactor,
//     MaxDecodeNsPerByte).
//   - Excludes failed speculative probes (ProbeFailed) with reason; surfaces
//     real EncodeErr immediately without swallowing.
//   - Charges headers + stored payload + amortized dictionary storage bytes and
//     encode + train/probe + decode CPU nanoseconds.
//   - Minimizes net stored bytes cold, maximizes throughput-weighted score hot,
//     retains a feasible incumbent within hysteresis, and breaks exact ties by
//     stable OrderRank.
//   - Emits bounded 5-key counters (requested_intent, effective_intent,
//     winner_codec, skip_reason, holdoff_active) with zero per-key or per-dict
//     cardinality.
func Resolve(intent Intent, obs StreamObservation) Decision {
	if intent.Goal == GoalOff || intent.BalanceProfile == BalanceOff ||
		(intent.Goal == GoalAuto && intent.Override.HasMode && intent.Override.Mode == ModeOff) {
		return Decision{
			Enabled: false,
			Codec:   valuelog.BlockCodecNone,
		}
	}
	var dec Decision
	if intent.Goal == GoalAuto && intent.Override.HasMode && intent.Override.Mode == ModeBlock &&
		intent.Override.HasBlockCodec &&
		(isExplicitAutoBlockCodec(intent.Override.BlockCodec) || intent.Override.BlockCodec == valuelog.BlockCodecSnappy) {
		dec = resolveLegacyOverride(intent, obs)
	} else {
		if intent.BalanceProfile != BalanceAuto && intent.BalanceProfile.Valid() {
			intent.Goal = GoalForBalanceProfile(intent.BalanceProfile)
		}

		if intent.Goal == GoalAuto && hasLegacyOverride(intent.Override) {
			dec = resolveLegacyOverride(intent, obs)
		} else {
			dec = resolveSemanticGoal(intent, obs)
		}
	}
	if dec.Enabled && intent.Override.HasBlockZSTDLevel {
		dec.ZSTDLevel = intent.Override.BlockZSTDLevel
		if dec.ShouldUpgradeAtGen1 {
			dec.UpgradeZSTDLevel = intent.Override.BlockZSTDLevel
		}
	}
	return dec
}

func resolveLegacyOverride(intent Intent, obs StreamObservation) Decision {
	ov := intent.Override
	mode := ModeDefault
	if ov.HasMode {
		mode = ov.Mode
	}
	if mode == ModeOff {
		return Decision{
			Enabled: false,
			Codec:   valuelog.BlockCodecNone,
		}
	}
	autoPolicy := AutoPolicyBalanced
	if ov.HasAutoPolicy {
		autoPolicy = ov.AutoPolicy
	}
	configured := valuelog.BlockCodecNone
	if ov.HasBlockCodec {
		configured = ov.BlockCodec
	}
	targetBytes, maxK := frameGeometry(intent)
	dec := Decision{
		Enabled:          true,
		ZSTDLevel:        ZSTDLevelFastest,
		TargetFrameBytes: targetBytes,
		MaxFrameK:        maxK,
		ZSTDMinExtraSave: legacyZSTDMinExtraSave(autoPolicy),
	}

	if isLeafVLogFastAuto(intent) {
		dec.Codec = leafVLogAutoFastCodec(ov)
		return dec
	}

	switch intent.Tier {
	case TierGen0HotLeaf:
		switch mode {
		case ModeDefault, ModeAuto:
			if isExplicitAutoBlockCodec(configured) {
				if IsZSTDCodec(configured) && !ov.AllowOuterLeafZSTD {
					dec.Codec = hotLeafFastCodec(ov)
					if !ov.DisableGenerational {
						dec.ShouldUpgradeAtGen1 = true
						dec.UpgradeCodec = valuelog.BlockCodecZSTD
						dec.UpgradeZSTDLevel = ZSTDLevelDefault
					}
				} else {
					dec.Codec = configured
				}
			} else if autoPolicy == AutoPolicyThroughput {
				dec.Codec = fallbackLegacyBlockCodec(configured)
			} else {
				dec.Codec = valuelog.BlockCodecZSTD
			}
		case ModeBlock:
			if IsZSTDCodec(configured) && !ov.AllowOuterLeafZSTD {
				dec.Codec = hotLeafFastCodec(ov)
				if !ov.DisableGenerational {
					dec.ShouldUpgradeAtGen1 = true
					dec.UpgradeCodec = valuelog.BlockCodecZSTD
					dec.UpgradeZSTDLevel = ZSTDLevelDefault
				}
			} else {
				dec.Codec = fallbackLegacyBlockCodec(configured)
			}
		case ModeDict:
			if IsZSTDCodec(configured) && !ov.AllowOuterLeafZSTD {
				dec.Codec = hotLeafFastCodec(ov)
				if !ov.DisableGenerational {
					dec.ShouldUpgradeAtGen1 = true
					dec.UpgradeCodec = valuelog.BlockCodecZSTD
					dec.UpgradeZSTDLevel = ZSTDLevelDefault
				}
			} else {
				dec.Codec = fallbackLegacyBlockCodec(configured)
			}
			dec.UseDict = obs.DictAvailable && ov.AllowOuterLeafZSTD
		default:
			dec.Codec = fallbackLegacyBlockCodec(configured)
		}

	case TierGen0HotValue:
		switch mode {
		case ModeBlock:
			dec.Codec = fallbackLegacyBlockCodec(configured)
		case ModeDict:
			dec.Codec = fallbackLegacyBlockCodec(configured)
			dec.UseDict = obs.DictAvailable
		case ModeDefault, ModeAuto:
			if isExplicitAutoBlockCodec(configured) {
				dec.Codec = configured
			} else if autoPolicy == AutoPolicyThroughput {
				dec.Codec = fallbackLegacyBlockCodec(configured)
			} else {
				dec.Codec = valuelog.BlockCodecZSTD
			}
		default:
			dec.Codec = fallbackLegacyBlockCodec(configured)
		}
		if hotValueMinLZDowngradeActive(intent) {
			dec.Codec = valuelog.BlockCodecMinLZ
			dec.ShouldUpgradeAtGen1 = true
			dec.UpgradeCodec = valuelog.BlockCodecZSTD
			dec.UpgradeZSTDLevel = ZSTDLevelDefault
		}

	case TierGen0CommandWAL, TierGen0ColumnL0:
		switch mode {
		case ModeDefault, ModeAuto:
			if isExplicitAutoBlockCodec(configured) {
				dec.Codec = configured
			} else {
				dec.Codec = valuelog.BlockCodecMinLZ
			}
		default:
			dec.Codec = fallbackLegacyBlockCodec(configured)
		}

	case TierGen1WarmRewrite, TierGen1ColumnL1, TierColdCompact:
		// Gen >= 1 rewrite/pack and cold compaction settle directly to the
		// configured target codec regardless of Gen 0 hot downgrades
		// (AllowOuterLeafZSTD and HotValueLogMinLZ apply only at Gen 0).
		switch mode {
		case ModeBlock, ModeDict:
			dec.Codec = fallbackLegacyBlockCodec(configured)
			if mode == ModeDict {
				dec.UseDict = obs.DictAvailable
			}
		case ModeDefault, ModeAuto:
			if isExplicitAutoBlockCodec(configured) {
				dec.Codec = configured
			} else if autoPolicy == AutoPolicyThroughput {
				dec.Codec = fallbackLegacyBlockCodec(configured)
			} else {
				dec.Codec = valuelog.BlockCodecZSTD
			}
		default:
			dec.Codec = fallbackLegacyBlockCodec(configured)
		}

	default:
		dec.Codec = fallbackLegacyBlockCodec(configured)
	}

	return dec
}

func resolveSemanticGoal(intent Intent, obs StreamObservation) Decision {
	ov := intent.Override
	goal := intent.Goal
	if !goal.Valid() {
		goal = GoalAuto
	}
	targetBytes, maxK := frameGeometry(intent)
	dec := Decision{
		Enabled:          true,
		ZSTDLevel:        defaultZSTDLevelForTier(intent.Tier, goal),
		TargetFrameBytes: targetBytes,
		MaxFrameK:        maxK,
	}

	if isLeafVLogFastAuto(intent) {
		dec.ZSTDMinExtraSave = zstdMinExtraSaveBalanced
		dec.Codec = leafVLogAutoFastCodec(ov)
		applyStreamObservation(&dec, intent, obs)
		return dec
	}

	switch goal {
	case GoalWriteSpeed:
		dec.ZSTDMinExtraSave = zstdMinExtraSaveWriteSpeed
		switch intent.Tier {
		case TierGen0HotLeaf:
			if ov.AllowOuterLeafZSTD {
				dec.Codec = valuelog.BlockCodecZSTD
				dec.ZSTDLevel = ZSTDLevelFastest
			} else {
				dec.Codec = hotLeafFastCodec(ov)
				if !ov.DisableGenerational {
					dec.ShouldUpgradeAtGen1 = true
					dec.UpgradeCodec = valuelog.BlockCodecZSTD
					dec.UpgradeZSTDLevel = ZSTDLevelDefault
				}
			}
		case TierGen0HotValue, TierGen0ColumnL0:
			dec.Codec = valuelog.BlockCodecMinLZ
			if !ov.DisableGenerational {
				dec.ShouldUpgradeAtGen1 = true
				dec.UpgradeCodec = valuelog.BlockCodecZSTD
				dec.UpgradeZSTDLevel = ZSTDLevelDefault
			}
		case TierGen0CommandWAL:
			dec.Codec = valuelog.BlockCodecMinLZ
		case TierGen1WarmRewrite, TierGen1ColumnL1:
			if ov.DisableGenerational {
				dec.Codec = valuelog.BlockCodecMinLZ
			} else {
				dec.Codec = valuelog.BlockCodecZSTD
				dec.ZSTDLevel = ZSTDLevelDefault
			}
		case TierColdCompact:
			dec.Codec = valuelog.BlockCodecZSTD
			dec.ZSTDLevel = ZSTDLevelDefault
		default:
			dec.Codec = valuelog.BlockCodecMinLZ
		}

	case GoalReadLatency:
		dec.ZSTDMinExtraSave = zstdMinExtraSaveReadLatency
		if intent.Tier == TierGen0HotLeaf {
			dec.Codec = hotLeafFastCodec(ov)
		} else {
			dec.Codec = valuelog.BlockCodecMinLZ
		}
		dec.UseDict = false
		dec.ShouldUpgradeAtGen1 = false

	case GoalStorageDense:
		dec.ZSTDMinExtraSave = zstdMinExtraSaveStorageDense
		dec.Codec = valuelog.BlockCodecZSTD
		dec.ZSTDLevel = defaultZSTDLevelForTier(intent.Tier, GoalStorageDense)
		dec.ShouldUpgradeAtGen1 = false

	case GoalBalanced, GoalAuto:
		dec.ZSTDMinExtraSave = zstdMinExtraSaveBalanced
		if intent.Tier == TierColdCompact {
			dec.ZSTDMinExtraSave = zstdMinExtraSaveStorageDense
		}
		switch intent.Tier {
		case TierGen0HotLeaf:
			if ov.AllowOuterLeafZSTD {
				dec.Codec = valuelog.BlockCodecZSTD
				dec.ZSTDLevel = ZSTDLevelFastest
			} else {
				dec.Codec = hotLeafFastCodec(ov)
				if !ov.DisableGenerational {
					dec.ShouldUpgradeAtGen1 = true
					dec.UpgradeCodec = valuelog.BlockCodecZSTD
					dec.UpgradeZSTDLevel = ZSTDLevelDefault
				}
			}
		case TierGen0HotValue:
			if intent.Durability == DurabilityNoFsync && !ov.DisableGenerational {
				dec.Codec = valuelog.BlockCodecMinLZ
				dec.ShouldUpgradeAtGen1 = true
				dec.UpgradeCodec = valuelog.BlockCodecZSTD
				dec.UpgradeZSTDLevel = ZSTDLevelDefault
			} else {
				dec.Codec = valuelog.BlockCodecZSTD
				dec.ZSTDLevel = ZSTDLevelFastest
			}
		case TierGen0CommandWAL:
			dec.Codec = valuelog.BlockCodecMinLZ
		case TierGen0ColumnL0:
			dec.Codec = valuelog.BlockCodecMinLZ
			if !ov.DisableGenerational {
				dec.ShouldUpgradeAtGen1 = true
				dec.UpgradeCodec = valuelog.BlockCodecZSTD
				dec.UpgradeZSTDLevel = ZSTDLevelDefault
			}
		case TierGen1WarmRewrite, TierGen1ColumnL1:
			dec.Codec = valuelog.BlockCodecZSTD
			dec.ZSTDLevel = ZSTDLevelDefault
		case TierColdCompact:
			dec.Codec = valuelog.BlockCodecZSTD
			dec.ZSTDLevel = ZSTDLevelBetter
		default:
			dec.Codec = valuelog.BlockCodecZSTD
		}
	}

	applyStreamObservation(&dec, intent, obs)
	return dec
}

func isGen0Tier(tier LifecycleTier) bool {
	switch tier {
	case TierGen0HotValue, TierGen0HotLeaf, TierGen0CommandWAL, TierGen0ColumnL0:
		return true
	default:
		return false
	}
}

func applyStreamObservation(dec *Decision, intent Intent, obs StreamObservation) {
	if dec == nil || !dec.Enabled {
		return
	}

	// Suppress Gen 0 compression after a sustained incompressible streak unless
	// storage density is explicitly prioritized.
	if isGen0Tier(intent.Tier) && intent.Goal != GoalStorageDense && obs.IncompressibleStreak >= IncompressibleBypassStreak {
		dec.Enabled = false
		dec.Codec = valuelog.BlockCodecNone
		dec.UseDict = false
		dec.ShouldUpgradeAtGen1 = false
		dec.UpgradeCodec = valuelog.BlockCodecNone
		dec.UpgradeZSTDLevel = 0
		return
	}

	// Apply Pareto MinLZ-vs-ZSTD gate when both ratios have been observed.
	if obs.ObservedMinLZRatio > 0 && obs.ObservedZSTDRatio > 0 {
		if ShouldPreferMinLZOverZSTD(dec.ZSTDMinExtraSave, obs.ObservedMinLZRatio, obs.ObservedZSTDRatio) {
			if IsZSTDCodec(dec.Codec) && !(intent.Goal == GoalStorageDense && intent.Tier == TierColdCompact) {
				if intent.Tier == TierGen0HotLeaf {
					dec.Codec = hotLeafFastCodec(intent.Override)
				} else {
					dec.Codec = valuelog.BlockCodecMinLZ
				}
			}
			if dec.ShouldUpgradeAtGen1 && IsZSTDCodec(dec.UpgradeCodec) {
				dec.ShouldUpgradeAtGen1 = false
				dec.UpgradeCodec = valuelog.BlockCodecNone
				dec.UpgradeZSTDLevel = 0
			}
		}
	}

	// Enable dictionary compression only when the goal permits dictionary
	// overhead, a trained dictionary is available, record size is within the
	// adaptive cutoff, and observed dictionary savings clear the policy margin.
	if obs.DictAvailable &&
		intent.Goal != GoalWriteSpeed &&
		intent.Goal != GoalReadLatency &&
		intent.Tier != TierGen0CommandWAL &&
		intent.Tier != TierGen0ColumnL0 {
		dictRatio := normalizeRatio(obs.DictRatio)
		leafAllowed := (intent.Tier != TierGen0HotLeaf && !isLeafVLogFastAuto(intent)) || intent.Goal == GoalStorageDense || intent.Override.AllowOuterLeafZSTD
		sizeAllowed := obs.AvgRecordBytes <= 0 || obs.AvgRecordBytes <= adaptiveDictMaxAvgRecordBytes
		ratioAllowed := dictRatio > 0 && dictRatio < adaptiveDictMaxRatio
		if ratioAllowed && obs.ObservedMinLZRatio > 0 {
			minlzRatio := normalizeRatio(obs.ObservedMinLZRatio)
			if minlzRatio > 0 && dictRatio > minlzRatio*(1.0-dec.ZSTDMinExtraSave)+1e-9 {
				ratioAllowed = false
			}
		}
		if leafAllowed && sizeAllowed && ratioAllowed {
			dec.UseDict = true
		}
	}
}

// TargetCodecIsZSTD reports whether the resolved codec (or Gen 1 upgrade target
// codec for Gen 0 intents) is a ZSTD variant.
func TargetCodecIsZSTD(intent Intent) bool {
	dec := Resolve(intent, StreamObservation{})
	if !dec.Enabled {
		return false
	}
	if IsZSTDCodec(dec.Codec) {
		return true
	}
	return dec.ShouldUpgradeAtGen1 && IsZSTDCodec(dec.UpgradeCodec)
}

// AllowsGen1CodecUpgrade reports whether a Gen 0 intent writes a fast codec that
// is eligible to upgrade to a denser codec in Gen >= 1 background maintenance
// or compaction.
func AllowsGen1CodecUpgrade(intent Intent) bool {
	dec := Resolve(intent, StreamObservation{})
	return dec.Enabled &&
		dec.ShouldUpgradeAtGen1 &&
		dec.UpgradeCodec != valuelog.BlockCodecNone &&
		dec.UpgradeCodec != dec.Codec
}

// effectiveGoal returns the semantic Goal governing intent after applying
// explicit Off/ModeOff checks and valid non-Auto BalanceProfile precedence
// (matching Resolve).
func effectiveGoal(intent Intent) CompressionGoal {
	if intent.Goal == GoalOff || intent.BalanceProfile == BalanceOff ||
		(intent.Goal == GoalAuto && intent.Override.HasMode && intent.Override.Mode == ModeOff) {
		return GoalOff
	}
	if intent.BalanceProfile != BalanceAuto && intent.BalanceProfile.Valid() {
		return GoalForBalanceProfile(intent.BalanceProfile)
	}
	return intent.Goal
}

// AllowsDict reports whether dictionary compression is permitted for intent.
// Goals that forbid dictionary overhead (GoalOff, GoalReadLatency,
// GoalWriteSpeed) and tiers that never use dictionaries (TierGen0CommandWAL,
// TierGen0ColumnL0) return false, while GoalBalanced, GoalStorageDense, and
// compatible GoalAuto intents return true.
func AllowsDict(intent Intent) bool {
	dec := Resolve(intent, StreamObservation{})
	if !dec.Enabled {
		return false
	}
	effGoal := effectiveGoal(intent)
	if effGoal == GoalOff || effGoal == GoalReadLatency || effGoal == GoalWriteSpeed {
		return false
	}
	if isLeafVLogFastAuto(intent) {
		return false
	}
	if intent.Tier == TierGen0CommandWAL || intent.Tier == TierGen0ColumnL0 {
		return false
	}
	if intent.Goal == GoalAuto && hasLegacyOverride(intent.Override) {
		ov := intent.Override
		if ov.HasMode && ov.Mode == ModeOff {
			return false
		}
		if intent.Tier == TierGen0HotLeaf && ov.HasMode && ov.Mode == ModeDict {
			return ov.AllowOuterLeafZSTD
		}
	}
	return true
}
