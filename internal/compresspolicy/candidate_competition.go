package compresspolicy

import (
	"fmt"
	"math"

	"treedb.dev/internal/limits"
	"treedb.dev/internal/valuelog"
)

// StreamClass identifies the physical stream whose legal encodings and
// feasibility limits govern candidate competition.
type StreamClass uint8

const (
	StreamValueVLog StreamClass = iota
	StreamLeafVLog
	StreamWAL
	StreamColumn
)

// String returns the canonical snake_case name of s.
func (s StreamClass) String() string {
	switch s {
	case StreamValueVLog:
		return "value_vlog"
	case StreamLeafVLog:
		return "leaf_vlog"
	case StreamWAL:
		return "wal"
	case StreamColumn:
		return "column"
	default:
		return fmt.Sprintf("unknown(%d)", uint8(s))
	}
}

// CompetitionObjective selects the primary optimization axis when ranking
// feasible candidates.
type CompetitionObjective uint8

const (
	ObjectiveAuto CompetitionObjective = iota
	ObjectiveThroughputHot
	ObjectiveNetBytesCold
	ObjectiveBalanced
)

// String returns the canonical snake_case name of o.
func (o CompetitionObjective) String() string {
	switch o {
	case ObjectiveAuto:
		return "auto"
	case ObjectiveThroughputHot:
		return "throughput_hot"
	case ObjectiveNetBytesCold:
		return "net_bytes_cold"
	case ObjectiveBalanced:
		return "balanced"
	default:
		return fmt.Sprintf("unknown(%d)", uint8(o))
	}
}

// CandidateID uniquely identifies one concrete compression candidate.
//
// Dictionary legality matches internal/valuelog: only ZSTD (wire tag 0 legacy /
// BlockCodecNone or BlockCodecZSTD) and LZ4 (wire tag 2) support dictionaries.
// MinLZ-dict, Snappy-dict, and ByteSplit4-dict do not exist on disk.
type CandidateID struct {
	Codec     valuelog.BlockCodec
	ZSTDLevel ZSTDLevelHint
	IsDict    bool
	CodecSlot uint16
}

// IsRaw reports whether c represents the uncompressed baseline.
func (c CandidateID) IsRaw() bool {
	return c.CodecSlot == 0 && !c.IsDict && c.Codec == valuelog.BlockCodecNone
}

// Name returns a bounded canonical name for metrics and diagnostics.
func (c CandidateID) Name() string {
	if c.CodecSlot != 0 {
		if d, ok := LookupCodecDescriptor(c); ok && d.Name != "" {
			return d.Name
		}
		return "custom_unknown"
	}
	if c.IsRaw() {
		return "raw"
	}
	if c.IsDict {
		switch c.Codec {
		case valuelog.BlockCodecNone, valuelog.BlockCodecZSTD:
			return "dict_zstd"
		case valuelog.BlockCodecLZ4:
			return "dict_lz4"
		default:
			return "dict_unsupported"
		}
	}
	switch c.Codec {
	case valuelog.BlockCodecSnappy:
		return "snappy"
	case valuelog.BlockCodecLZ4:
		return "lz4"
	case valuelog.BlockCodecMinLZ:
		return "minlz"
	case valuelog.BlockCodecZSTDByteSplit4:
		return "zstd_bytesplit4"
	case valuelog.BlockCodecZSTD:
		switch c.ZSTDLevel {
		case ZSTDLevelDefault:
			return "zstd_default"
		case ZSTDLevelBetter:
			return "zstd_better"
		default:
			return "zstd_fastest"
		}
	default:
		return "unknown"
	}
}

// OrderRank returns the stable deterministic tie-break rank for c.
func (c CandidateID) OrderRank() int {
	if c.CodecSlot != 0 {
		if d, ok := LookupCodecDescriptor(c); ok {
			return int(d.OrderRank)
		}
		return 99
	}
	if c.IsRaw() {
		return 0
	}
	if c.IsDict {
		switch c.Codec {
		case valuelog.BlockCodecLZ4:
			return 8
		case valuelog.BlockCodecNone, valuelog.BlockCodecZSTD:
			return 9
		default:
			return 99
		}
	}
	switch c.Codec {
	case valuelog.BlockCodecSnappy:
		return 1
	case valuelog.BlockCodecLZ4:
		return 2
	case valuelog.BlockCodecMinLZ:
		return 3
	case valuelog.BlockCodecZSTD:
		switch c.ZSTDLevel {
		case ZSTDLevelDefault:
			return 5
		case ZSTDLevelBetter:
			return 6
		default:
			return 4
		}
	case valuelog.BlockCodecZSTDByteSplit4:
		return 7
	default:
		return 99
	}
}

// CandidateExclusionReason records why a candidate was filtered before scoring.
type CandidateExclusionReason uint8

const (
	CandidateExcludeNone CandidateExclusionReason = iota
	CandidateExcludePolicyDisallows
	CandidateExcludeStreamIllegal
	CandidateExcludeUnsupported
	CandidateExcludeAlignment
	CandidateExcludeDictUnavailable
	CandidateExcludeDictCodecIllegal
	CandidateExcludeReadAmpCeiling
	CandidateExcludeDecodeCeiling
	CandidateExcludeEncodeCeiling
	CandidateExcludeStateSize
	CandidateExcludeIncomparable
	CandidateExcludeProbeFailed
	CandidateExcludeIncompressible
)

// String returns the canonical snake_case name of r.
func (r CandidateExclusionReason) String() string {
	switch r {
	case CandidateExcludeNone:
		return "none"
	case CandidateExcludePolicyDisallows:
		return "policy_disallows"
	case CandidateExcludeStreamIllegal:
		return "stream_illegal"
	case CandidateExcludeUnsupported:
		return "unsupported"
	case CandidateExcludeAlignment:
		return "alignment"
	case CandidateExcludeDictUnavailable:
		return "dict_unavailable"
	case CandidateExcludeDictCodecIllegal:
		return "dict_codec_illegal"
	case CandidateExcludeReadAmpCeiling:
		return "read_amp_ceiling"
	case CandidateExcludeDecodeCeiling:
		return "decode_ceiling"
	case CandidateExcludeEncodeCeiling:
		return "encode_ceiling"
	case CandidateExcludeStateSize:
		return "state_size"
	case CandidateExcludeIncomparable:
		return "incomparable"
	case CandidateExcludeProbeFailed:
		return "probe_failed"
	case CandidateExcludeIncompressible:
		return "incompressible"
	default:
		return fmt.Sprintf("unknown(%d)", uint8(r))
	}
}

const (
	// DefaultMaxHotReadAmpFactor caps point-read amplification for hot writes.
	// Calibrated later by treedb-bench#67 prior to #671.
	DefaultMaxHotReadAmpFactor = 4.0
	// DefaultMaxColdReadAmpFactor caps point-read amplification for cold rewrites.
	DefaultMaxColdReadAmpFactor = 8.0
	// DefaultHotHysteresisMargin preserves the incumbent within 1% hot.
	DefaultHotHysteresisMargin = 0.01
	// DefaultColdHysteresisMargin preserves the incumbent within 0.5% cold.
	DefaultColdHysteresisMargin = 0.005
)

// CompetitionLimits defines bounded feasibility ceilings and hysteresis margins.
// Zero fields resolve to conservative built-in defaults (calibrated in
// treedb-bench#67 before #671).
type CompetitionLimits struct {
	MaxReadAmpFactor          float64
	MaxDecodeNsPerByte        float64
	MinCompressibilitySave    float64
	IncompressibleBypassRatio float64
	HysteresisMargin          float64
}

func normalizeCompetitionLimits(intent Intent, obj CompetitionObjective, lim CompetitionLimits) CompetitionLimits {
	if !validPositiveFloat(lim.MaxReadAmpFactor) {
		if obj == ObjectiveNetBytesCold {
			lim.MaxReadAmpFactor = DefaultMaxColdReadAmpFactor
		} else {
			lim.MaxReadAmpFactor = DefaultMaxHotReadAmpFactor
		}
	}
	if lim.MaxDecodeNsPerByte < 0 || math.IsNaN(lim.MaxDecodeNsPerByte) || math.IsInf(lim.MaxDecodeNsPerByte, 0) {
		lim.MaxDecodeNsPerByte = 0
	}
	if !validPositiveFloat(lim.MinCompressibilitySave) || lim.MinCompressibilitySave >= 1.0 {
		lim.MinCompressibilitySave = PromotionMinCompressibilitySave
	}
	if !validPositiveFloat(lim.IncompressibleBypassRatio) || lim.IncompressibleBypassRatio > 1.0 {
		lim.IncompressibleBypassRatio = Gen0IncompressibleRatioThreshold
	}
	if lim.HysteresisMargin < 0 || math.IsNaN(lim.HysteresisMargin) || math.IsInf(lim.HysteresisMargin, 0) {
		lim.HysteresisMargin = 0
	}
	if lim.HysteresisMargin == 0 {
		if obj == ObjectiveNetBytesCold || intent.Goal == GoalStorageDense {
			lim.HysteresisMargin = DefaultColdHysteresisMargin
		} else {
			lim.HysteresisMargin = DefaultHotHysteresisMargin
		}
	}
	return lim
}

// CandidateObservation holds measured cost inputs for one immutable sample.
// Callers supply one observation per legal candidate (never per-record inside
// a WAL/flush/publish lock).
type CandidateObservation struct {
	ID                 CandidateID
	RawBytes           int64
	HeaderBytes        int64
	StoredPayloadBytes int64
	AmortizedDictBytes int64
	EncodeNs           int64
	TrainProbeNs       int64
	DecodeNs           int64
	ReadAmpFactor      float64 // <= 0 treated as 1.0 (unmeasured baseline)
	SampleCount        uint64
	FrameK             int
	DictAvailable      bool
	EncoderUnsupported bool
	ReaderUnsupported  bool
	ProbeFailed        bool
	EncodeErr          error // real encode failure; surfaced immediately, never swallowed
	IsIncumbent        bool
}

func satAddInt64(a, b int64) int64 {
	if b > 0 && a > math.MaxInt64-b {
		return math.MaxInt64
	}
	if b < 0 && a < math.MinInt64-b {
		return math.MinInt64
	}
	return a + b
}

// NetStoredBytes returns overflow-safe header + stored payload + amortized dict bytes.
func (o CandidateObservation) NetStoredBytes() int64 {
	return satAddInt64(satAddInt64(o.HeaderBytes, o.StoredPayloadBytes), o.AmortizedDictBytes)
}

// TotalCPUNs returns overflow-safe encode + train/probe + decode nanoseconds.
func (o CandidateObservation) TotalCPUNs() int64 {
	return satAddInt64(satAddInt64(o.EncodeNs, o.TrainProbeNs), o.DecodeNs)
}

// BoundedDecisionCounters implements the shared 5-key bounded observability
// contract folded from #652/#670. All fields have small fixed cardinality (no
// per-key or per-dict-ID labels).
type BoundedDecisionCounters struct {
	RequestedIntent string `json:"requested_intent"`
	EffectiveIntent string `json:"effective_intent"`
	WinnerCodec     string `json:"winner_codec"`
	SkipReason      string `json:"skip_reason"`
	HoldoffActive   bool   `json:"holdoff_active"`
}

// CompetitionResult is the deterministic output of CompeteCandidates.
type CompetitionResult struct {
	Winner         CandidateID
	WinnerIndex    int // index into cands, or -1 if fallback raw
	Objective      CompetitionObjective
	NetStoredBytes int64
	NetRatio       float64
	Score          float64
	KeptIncumbent  bool
	BypassToOff    bool
	HoldoffActive  bool
	HoldBytes      uint64
	ProbeBytes     uint64
	SkipReason     string
	EligibleCount  int
	ExcludedCount  int
	Counters       BoundedDecisionCounters
}

// CompetitionCacheKey invalidates cached competition results across intent,
// generation/tier, stream class, dictionary generation, geometry, and objective.
// It is a pure comparable value type so lookups allocate zero bytes.
type CompetitionCacheKey struct {
	Goal                CompressionGoal
	BalanceProfile      BalanceProfile
	CalibrationMode     CalibrationMode
	Tier                LifecycleTier
	Stream              StreamClass
	Durability          DurabilitySensitivity
	Objective           CompetitionObjective
	DictGeneration      uint64
	TargetFrameBytes    int
	MaxFrameK           int
	Limits              CompetitionLimits
	DecisionEpoch       uint64
	HasMode             bool
	Mode                CompressionMode
	HasBlockCodec       bool
	BlockCodec          valuelog.BlockCodec
	HasAutoPolicy       bool
	AutoPolicy          AutoPolicy
	AllowOuterLeafZSTD  bool
	DisableGenerational bool
	DisableLeafHotMinLZ bool
	HotValueLogMinLZ    bool
	DisableCOWDictLZ4   bool
}

// BuildCompetitionCacheKey constructs a cache key capturing all invalidation
// dimensions using default normalized limits and epoch 0. For full-result reuse
// across changing limits, holdoff state, or observation slices (where
// WinnerIndex addresses the caller slice), use BuildCompetitionCacheKeyWithEpoch.
func BuildCompetitionCacheKey(intent Intent, stream StreamClass, obj CompetitionObjective, dictGen uint64, targetFrameBytes, maxFrameK int) CompetitionCacheKey {
	return BuildCompetitionCacheKeyWithEpoch(intent, stream, obj, dictGen, targetFrameBytes, maxFrameK, CompetitionLimits{}, 0)
}

// BuildCompetitionCacheKeyWithEpoch constructs a cache key bound to effective
// normalized limits and a caller/observation decision epoch with zero allocations.
func BuildCompetitionCacheKeyWithEpoch(
	intent Intent,
	stream StreamClass,
	obj CompetitionObjective,
	dictGen uint64,
	targetFrameBytes, maxFrameK int,
	lim CompetitionLimits,
	decisionEpoch uint64,
) CompetitionCacheKey {
	effObj := resolveCompetitionObjective(intent, obj)
	effLim := normalizeCompetitionLimits(intent, effObj, lim)
	ov := intent.Override
	return CompetitionCacheKey{
		Goal:                intent.Goal,
		BalanceProfile:      intent.BalanceProfile,
		CalibrationMode:     intent.CalibrationMode,
		Tier:                intent.Tier,
		Stream:              stream,
		Durability:          intent.Durability,
		Objective:           effObj,
		DictGeneration:      dictGen,
		TargetFrameBytes:    targetFrameBytes,
		MaxFrameK:           maxFrameK,
		Limits:              effLim,
		DecisionEpoch:       decisionEpoch,
		HasMode:             ov.HasMode,
		Mode:                ov.Mode,
		HasBlockCodec:       ov.HasBlockCodec,
		BlockCodec:          ov.BlockCodec,
		HasAutoPolicy:       ov.HasAutoPolicy,
		AutoPolicy:          ov.AutoPolicy,
		AllowOuterLeafZSTD:  ov.AllowOuterLeafZSTD,
		DisableGenerational: ov.DisableGenerational,
		DisableLeafHotMinLZ: ov.DisableLeafHotMinLZ,
		HotValueLogMinLZ:    ov.HotValueLogMinLZ,
		DisableCOWDictLZ4:   ov.DisableCOWDictLZ4,
	}
}

// CompetitionDecisionEpoch computes a zero-allocation FNV-1a digest binding
// incompressible streak/holdoff state and the exact ordered observation slice
// (so cached WinnerIndex values cannot be reused after reordering).
func CompetitionDecisionEpoch(incompressibleStreak int, cands []CandidateObservation) uint64 {
	const (
		offset64 = uint64(14695981039346656037)
		prime64  = uint64(1099511628211)
	)
	mix := func(h, v uint64) uint64 {
		h ^= v
		h *= prime64
		return h
	}
	h := mix(offset64, uint64(incompressibleStreak))
	h = mix(h, uint64(len(cands)))
	for i := range cands {
		obs := cands[i]
		h = mix(h, uint64(obs.ID.Codec))
		h = mix(h, uint64(obs.ID.ZSTDLevel))
		h = mix(h, uint64(obs.ID.CodecSlot))
		if obs.ID.IsDict {
			h = mix(h, 1)
		}
		h = mix(h, uint64(obs.RawBytes))
		h = mix(h, uint64(obs.HeaderBytes))
		h = mix(h, uint64(obs.StoredPayloadBytes))
		h = mix(h, uint64(obs.AmortizedDictBytes))
		h = mix(h, uint64(obs.EncodeNs))
		h = mix(h, uint64(obs.TrainProbeNs))
		h = mix(h, uint64(obs.DecodeNs))
		h = mix(h, math.Float64bits(obs.ReadAmpFactor))
		h = mix(h, obs.SampleCount)
		h = mix(h, uint64(obs.FrameK))
		var flags uint64
		if obs.DictAvailable {
			flags |= 1 << 0
		}
		if obs.EncoderUnsupported {
			flags |= 1 << 1
		}
		if obs.ReaderUnsupported {
			flags |= 1 << 2
		}
		if obs.ProbeFailed {
			flags |= 1 << 3
		}
		if obs.EncodeErr != nil {
			flags |= 1 << 4
		}
		if obs.IsIncumbent {
			flags |= 1 << 5
		}
		h = mix(h, flags)
	}
	return h
}

const competitionCacheSlots = 8

type competitionCacheEntry struct {
	valid bool
	key   CompetitionCacheKey
	res   CompetitionResult
}

// CompetitionCache is a bounded, caller-owned, zero-allocation cache for
// repeated competition decisions under identical intent/stream/dict/geometry.
// Not safe for concurrent use without external synchronization.
type CompetitionCache struct {
	slots [competitionCacheSlots]competitionCacheEntry
	next  int
}

// Lookup returns the cached result for key with zero heap allocations.
func (c *CompetitionCache) Lookup(key CompetitionCacheKey) (CompetitionResult, bool) {
	if c == nil {
		return CompetitionResult{}, false
	}
	for i := range c.slots {
		if c.slots[i].valid && c.slots[i].key == key {
			return c.slots[i].res, true
		}
	}
	return CompetitionResult{}, false
}

// Store inserts or replaces key in the bounded ring cache with zero allocations.
func (c *CompetitionCache) Store(key CompetitionCacheKey, res CompetitionResult) {
	if c == nil {
		return
	}
	for i := range c.slots {
		if c.slots[i].valid && c.slots[i].key == key {
			c.slots[i].res = res
			return
		}
	}
	c.slots[c.next] = competitionCacheEntry{valid: true, key: key, res: res}
	c.next = (c.next + 1) % competitionCacheSlots
}

func resolveCompetitionObjective(intent Intent, obj CompetitionObjective) CompetitionObjective {
	if obj != ObjectiveAuto {
		return obj
	}
	switch intent.Tier {
	case TierGen1WarmRewrite, TierGen1ColumnL1, TierColdCompact:
		return ObjectiveNetBytesCold
	}
	if intent.Goal == GoalStorageDense || (intent.Goal == GoalAuto && intent.Override.HasAutoPolicy && intent.Override.AutoPolicy == AutoPolicySize) {
		return ObjectiveNetBytesCold
	}
	if intent.Goal == GoalWriteSpeed || intent.Goal == GoalReadLatency ||
		(intent.Goal == GoalAuto && intent.Override.HasAutoPolicy && intent.Override.AutoPolicy == AutoPolicyThroughput) {
		return ObjectiveThroughputHot
	}
	return ObjectiveBalanced
}

// ResolveEffectiveIntentLabel resolves the canonical objective-based
// EffectiveIntent counter label for stream under intent using the shared
// resolveCompetitionObjective policy.
func ResolveEffectiveIntentLabel(intent Intent, stream StreamClass, obj CompetitionObjective) string {
	return effectiveIntentLabel(stream, resolveCompetitionObjective(intent, obj))
}

// isDictWireCodecLegal reports whether codec supports dictionary compression on
// disk in internal/valuelog. Only legacy ZSTD (0/BlockCodecZSTD) and LZ4 (2) are legal.
func isDictWireCodecLegal(codec valuelog.BlockCodec) bool {
	return codec == valuelog.BlockCodecNone ||
		codec == valuelog.BlockCodecZSTD ||
		codec == valuelog.BlockCodecLZ4
}

func candidateMatchesCodecFamily(pin valuelog.BlockCodec, id CandidateID) bool {
	if id.IsDict {
		if IsZSTDCodec(pin) {
			return id.Codec == valuelog.BlockCodecNone || id.Codec == valuelog.BlockCodecZSTD
		}
		return id.Codec == pin
	}
	if IsZSTDCodec(pin) {
		return IsZSTDCodec(id.Codec)
	}
	return id.Codec == pin
}

// IsCandidateLegalForStream filters candidate identity against stream class,
// explicit intent, dictionary legality, and alignment before scoring.
// Policy legality delegates to Resolve / AllowsDict so it cannot drift from
// resolveLegacyOverride, resolveSemanticGoal, or Gen0CandidateAllowed.
func IsCandidateLegalForStream(intent Intent, stream StreamClass, id CandidateID, rawBytes int64, dictAvailable bool) CandidateExclusionReason {
	if id.IsRaw() {
		return CandidateExcludeNone
	}
	dec := Resolve(intent, StreamObservation{})
	if !dec.Enabled {
		return CandidateExcludePolicyDisallows
	}
	// Pluggable custom descriptor path (CodecSlot != 0): legality is governed
	// entirely by the registered CodecDescriptor.
	if id.CodecSlot != 0 {
		reg := currentCodecRegistry(intent.Registry)
		desc, ok := reg.Lookup(id)
		if !ok {
			return CandidateExcludeUnsupported
		}
		caps := StreamCapabilities{
			DictAvailable:     dictAvailable,
			DisableCOWDictLZ4: intent.Override.DisableCOWDictLZ4,
		}
		return desc.IsEligible(stream, rawBytes, caps)
	}
	// Enforce COW dict_lz4 capability gate when explicitly disabled by caller.
	if id.IsDict && id.Codec == valuelog.BlockCodecLZ4 && intent.Override.DisableCOWDictLZ4 {
		return CandidateExcludeUnsupported
	}
	if stream == StreamLeafVLog && isLeafVLogFastAuto(intent) {
		if id.IsDict || IsZSTDCodec(id.Codec) {
			return CandidateExcludePolicyDisallows
		}
		if id.Codec != dec.Codec {
			return CandidateExcludePolicyDisallows
		}
		return CandidateExcludeNone
	}
	// Explicit GoalAuto + ModeDefault/ModeAuto + concrete BlockCodec pin:
	// restrict both dictionary and non-dictionary candidates to the configured
	// codec family while preserving hot-tier downgrades.
	explicitAutoPin := intent.Goal == GoalAuto &&
		(!intent.Override.HasMode || intent.Override.Mode == ModeDefault || intent.Override.Mode == ModeAuto) &&
		intent.Override.HasBlockCodec &&
		isExplicitAutoBlockCodec(intent.Override.BlockCodec)
	if explicitAutoPin {
		family := intent.Override.BlockCodec
		if hotValueMinLZDowngradeActive(intent) {
			family = valuelog.BlockCodecMinLZ
		} else if stream == StreamLeafVLog && isGen0Tier(intent.Tier) && !intent.Override.AllowOuterLeafZSTD && IsZSTDCodec(family) {
			family = hotLeafFastCodec(intent.Override)
		}
		if !candidateMatchesCodecFamily(family, id) {
			return CandidateExcludePolicyDisallows
		}
	}
	effGoal := effectiveGoal(intent)
	if id.IsDict {
		if intent.Goal == GoalAuto && intent.Override.HasMode && intent.Override.Mode == ModeBlock {
			return CandidateExcludePolicyDisallows
		}
		if !isDictWireCodecLegal(id.Codec) {
			return CandidateExcludeDictCodecIllegal
		}
		if stream == StreamWAL || stream == StreamColumn {
			return CandidateExcludeStreamIllegal
		}
		if !AllowsDict(intent) {
			return CandidateExcludePolicyDisallows
		}
		if stream == StreamLeafVLog && isGen0Tier(intent.Tier) && !intent.Override.AllowOuterLeafZSTD && effGoal != GoalStorageDense {
			return CandidateExcludePolicyDisallows
		}
		if !dictAvailable {
			return CandidateExcludeDictUnavailable
		}
		return CandidateExcludeNone
	}

	// Non-dictionary concrete block codecs.
	switch id.Codec {
	case valuelog.BlockCodecSnappy, valuelog.BlockCodecLZ4, valuelog.BlockCodecZSTD, valuelog.BlockCodecZSTDByteSplit4, valuelog.BlockCodecMinLZ:
	default:
		return CandidateExcludeUnsupported
	}
	if id.Codec == valuelog.BlockCodecZSTDByteSplit4 && (rawBytes < 4 || rawBytes&3 != 0) {
		return CandidateExcludeAlignment
	}
	switch stream {
	case StreamWAL:
		if id.Codec != valuelog.BlockCodecMinLZ && id.Codec != valuelog.BlockCodecZSTD {
			return CandidateExcludeStreamIllegal
		}
		if id.Codec == valuelog.BlockCodecZSTD && intent.Durability != DurabilityStrictFsync {
			return CandidateExcludePolicyDisallows
		}
	case StreamColumn:
		// collections/autocodec.go and internal/typedcolumn/granule.go have no
		// ByteSplit4 wire codec tag, so only MinLZ and plain ZSTD are legal here.
		if id.Codec != valuelog.BlockCodecMinLZ && id.Codec != valuelog.BlockCodecZSTD {
			return CandidateExcludeStreamIllegal
		}
	}

	// Explicit GoalAuto + ModeBlock + concrete BlockCodec pin: delegate
	// directly to resolveLegacyOverride's resolved codec (which preserves
	// explicit fast-codec pins such as LZ4/Snappy on hot leaves and applies
	// AllowOuterLeafZSTD=false / HotValueLogMinLZ downgrades to ZSTD pins).
	if intent.Goal == GoalAuto && intent.Override.HasMode && intent.Override.Mode == ModeBlock {
		if hotValueMinLZDowngradeActive(intent) {
			if id.Codec != valuelog.BlockCodecMinLZ {
				return CandidateExcludePolicyDisallows
			}
			return CandidateExcludeNone
		}
		if id.Codec != dec.Codec {
			return CandidateExcludePolicyDisallows
		}
		return CandidateExcludeNone
	}

	// Explicit goal restrictions (matching resolveSemanticGoal and Gen0CandidateAllowed).
	switch effGoal {
	case GoalReadLatency:
		if IsZSTDCodec(id.Codec) {
			return CandidateExcludePolicyDisallows
		}
	case GoalWriteSpeed:
		if IsZSTDCodec(id.Codec) {
			settledAllowed := intent.Tier == TierColdCompact ||
				((intent.Tier == TierGen1WarmRewrite || intent.Tier == TierGen1ColumnL1) && !intent.Override.DisableGenerational)
			leafHotAllowed := stream == StreamLeafVLog && isGen0Tier(intent.Tier) && intent.Override.AllowOuterLeafZSTD
			if !settledAllowed && !leafHotAllowed {
				return CandidateExcludePolicyDisallows
			}
		}
	}

	if stream == StreamLeafVLog && isGen0Tier(intent.Tier) {
		fastLeaf := hotLeafFastCodec(intent.Override)
		explicitLegacy := intent.Goal == GoalAuto && hasLegacyOverride(intent.Override) &&
			((intent.Override.HasBlockCodec && isExplicitAutoBlockCodec(intent.Override.BlockCodec) && !IsZSTDCodec(intent.Override.BlockCodec) && id.Codec == intent.Override.BlockCodec) ||
				id.Codec == dec.Codec)
		if !explicitLegacy {
			if !intent.Override.AllowOuterLeafZSTD && effGoal != GoalStorageDense {
				if id.Codec != fastLeaf {
					return CandidateExcludePolicyDisallows
				}
			} else if id.Codec != fastLeaf && !IsZSTDCodec(id.Codec) {
				return CandidateExcludePolicyDisallows
			}
		}
	}

	if hotValueMinLZDowngradeActive(intent) && IsZSTDCodec(id.Codec) {
		return CandidateExcludePolicyDisallows
	}
	return CandidateExcludeNone
}

func commonSampleRawBytes(intent Intent, stream StreamClass, obj CompetitionObjective, lim CompetitionLimits, cands []CandidateObservation) int64 {
	var (
		hasRaw      bool
		rawBaseline int64
		rawMismatch bool
		hasAny      bool
		anyBaseline int64
		anyMismatch bool
	)
	for i := range cands {
		obs := cands[i]
		if validateCandidateObservationIntrinsic(intent, stream, obj, obs, lim) != CandidateExcludeNone {
			continue
		}
		if obs.ID.IsRaw() {
			if !hasRaw {
				hasRaw = true
				rawBaseline = obs.RawBytes
			} else if obs.RawBytes != rawBaseline {
				rawMismatch = true
			}
		}
		if !hasAny {
			hasAny = true
			anyBaseline = obs.RawBytes
		} else if obs.RawBytes != anyBaseline {
			anyMismatch = true
		}
	}
	if hasRaw {
		if rawMismatch {
			return -1
		}
		return rawBaseline
	}
	if !hasAny || anyMismatch {
		return -1
	}
	return anyBaseline
}

func validateCandidateObservationIntrinsic(
	intent Intent,
	stream StreamClass,
	obj CompetitionObjective,
	obs CandidateObservation,
	lim CompetitionLimits,
) CandidateExclusionReason {
	if obs.EncoderUnsupported || obs.ReaderUnsupported {
		return CandidateExcludeUnsupported
	}
	if obs.ProbeFailed {
		return CandidateExcludeProbeFailed
	}
	if obs.SampleCount == 0 || obs.RawBytes <= 0 || obs.HeaderBytes < 0 || obs.StoredPayloadBytes < 0 || obs.AmortizedDictBytes < 0 ||
		obs.EncodeNs < 0 || obs.TrainProbeNs < 0 || obs.DecodeNs < 0 {
		return CandidateExcludeIncomparable
	}
	if obs.FrameK < 0 || ((stream == StreamValueVLog || stream == StreamLeafVLog) && obs.FrameK > valuelog.MaxFrameK) {
		return CandidateExcludeIncomparable
	}
	if (stream == StreamValueVLog || stream == StreamLeafVLog) && limits.MaxRecordSize > 0 && obs.SampleCount == 1 {
		if obs.RawBytes > limits.MaxRecordSize || obs.NetStoredBytes() > limits.MaxRecordSize {
			return CandidateExcludeIncomparable
		}
	}
	if obs.ID.IsRaw() {
		if obs.StoredPayloadBytes < obs.RawBytes {
			return CandidateExcludeIncomparable
		}
	} else if obs.StoredPayloadBytes <= 0 {
		return CandidateExcludeIncomparable
	}
	if math.IsNaN(obs.ReadAmpFactor) || math.IsInf(obs.ReadAmpFactor, 0) {
		return CandidateExcludeIncomparable
	}
	if reason := IsCandidateLegalForStream(intent, stream, obs.ID, obs.RawBytes, obs.DictAvailable); reason != CandidateExcludeNone {
		return reason
	}
	if !obs.ID.IsRaw() {
		if (obj == ObjectiveThroughputHot || obj == ObjectiveBalanced) && obs.EncodeNs <= 0 {
			return CandidateExcludeIncomparable
		}
		readAmp := obs.ReadAmpFactor
		if readAmp <= 0 {
			readAmp = 1.0
		}
		if readAmp > lim.MaxReadAmpFactor {
			return CandidateExcludeReadAmpCeiling
		}
		if lim.MaxDecodeNsPerByte > 0 {
			if obs.DecodeNs <= 0 {
				return CandidateExcludeIncomparable
			}
			if float64(obs.DecodeNs)/float64(obs.RawBytes) > lim.MaxDecodeNsPerByte {
				return CandidateExcludeDecodeCeiling
			}
		}
	} else {
		// Enforce measured read-amp / decode ceilings on raw observations too
		// (keeping unmeasured raw costs allowed and preserving the emergency raw fallback).
		if obs.ReadAmpFactor > 0 && obs.ReadAmpFactor > lim.MaxReadAmpFactor {
			return CandidateExcludeReadAmpCeiling
		}
		if lim.MaxDecodeNsPerByte > 0 && obs.DecodeNs > 0 && float64(obs.DecodeNs)/float64(obs.RawBytes) > lim.MaxDecodeNsPerByte {
			return CandidateExcludeDecodeCeiling
		}
	}
	return CandidateExcludeNone
}

func validateCandidateObservation(
	intent Intent,
	stream StreamClass,
	obj CompetitionObjective,
	baselineRaw int64,
	obs CandidateObservation,
	lim CompetitionLimits,
) CandidateExclusionReason {
	if reason := validateCandidateObservationIntrinsic(intent, stream, obj, obs, lim); reason != CandidateExcludeNone {
		return reason
	}
	if baselineRaw <= 0 || obs.RawBytes != baselineRaw {
		return CandidateExcludeIncomparable
	}
	return CandidateExcludeNone
}

func candidateTieLess(a, b CandidateObservation) bool {
	if ra, rb := a.ID.OrderRank(), b.ID.OrderRank(); ra != rb {
		return ra < rb
	}
	if a.ID.Codec != b.ID.Codec {
		return a.ID.Codec < b.ID.Codec
	}
	if a.ID.ZSTDLevel != b.ID.ZSTDLevel {
		return a.ID.ZSTDLevel < b.ID.ZSTDLevel
	}
	if a.ID.IsDict != b.ID.IsDict {
		return !a.ID.IsDict
	}
	return a.FrameK < b.FrameK
}

// CompeteCandidates runs bounded, deterministic, zero-allocation candidate
// competition over an immutable sample set.
//
// Invariants:
//   - Real EncodeErr failures are returned immediately and never swallowed.
//   - Speculative ProbeFailed candidates are excluded cleanly.
//   - Every candidate is filtered by intent, tier, stream, encoder/reader
//     support, alignment, dict legality/availability, and feasibility ceilings
//     before scoring.
//   - Cold objectives minimize NetStoredBytes (header + stored payload +
//     amortized dict storage); hot objectives maximize throughput-weighted score.
//   - An incumbent within hysteresis is retained; exact ties break by OrderRank.
//   - When no valid compressed probe exists, returns incumbent (if feasible) or
//     raw with a bounded skip_reason.
func effectiveIntentLabel(stream StreamClass, obj CompetitionObjective) string {
	switch stream {
	case StreamValueVLog:
		switch obj {
		case ObjectiveThroughputHot:
			return "value_vlog:throughput_hot"
		case ObjectiveNetBytesCold:
			return "value_vlog:net_bytes_cold"
		case ObjectiveBalanced:
			return "value_vlog:balanced"
		default:
			return "value_vlog:auto"
		}
	case StreamLeafVLog:
		switch obj {
		case ObjectiveThroughputHot:
			return "leaf_vlog:throughput_hot"
		case ObjectiveNetBytesCold:
			return "leaf_vlog:net_bytes_cold"
		case ObjectiveBalanced:
			return "leaf_vlog:balanced"
		default:
			return "leaf_vlog:auto"
		}
	case StreamWAL:
		switch obj {
		case ObjectiveThroughputHot:
			return "wal:throughput_hot"
		case ObjectiveNetBytesCold:
			return "wal:net_bytes_cold"
		case ObjectiveBalanced:
			return "wal:balanced"
		default:
			return "wal:auto"
		}
	case StreamColumn:
		switch obj {
		case ObjectiveThroughputHot:
			return "column:throughput_hot"
		case ObjectiveNetBytesCold:
			return "column:net_bytes_cold"
		case ObjectiveBalanced:
			return "column:balanced"
		default:
			return "column:auto"
		}
	default:
		return "unknown:auto"
	}
}

func CompeteCandidates(
	intent Intent,
	stream StreamClass,
	obj CompetitionObjective,
	lim CompetitionLimits,
	incompressibleStreak int,
	cands []CandidateObservation,
) (CompetitionResult, error) {
	if (intent.BalanceProfile != BalanceAuto && intent.BalanceProfile.Valid()) ||
		intent.ObjectiveOverrides != (BalanceObjectiveOverrides{}) {
		return CompeteCandidatesWithProfile(intent, stream, SectionRoleDefault, lim, incompressibleStreak, cands)
	}
	var detStackBuf [12]CandidateObservation
	if intent.CalibrationMode == CalibrationDeterministicPriors && len(cands) > 0 {
		detReg := currentCodecRegistry(intent.Registry)
		var work []CandidateObservation
		if len(cands) <= len(detStackBuf) {
			work = detStackBuf[:len(cands)]
		} else {
			work = make([]CandidateObservation, len(cands))
		}
		copy(work, cands)
		for i := range work {
			if work[i].RawBytes <= 0 {
				continue
			}
			desc, ok := detReg.Lookup(work[i].ID)
			if !ok {
				continue
			}
			priors := desc.PriorsForBytes(work[i].RawBytes)
			work[i].TrainProbeNs = 0
			if priors.PriorEncodeNsPerKiB > 0 {
				enc := int64(priors.PriorEncodeNsPerKiB * float64(work[i].RawBytes) / 1024.0)
				if enc < 1 {
					enc = 1
				}
				work[i].EncodeNs = enc
			}
			if priors.PriorDecodeNsPerKiB > 0 {
				dec := int64(priors.PriorDecodeNsPerKiB * float64(work[i].RawBytes) / 1024.0)
				if dec < 1 {
					dec = 1
				}
				work[i].DecodeNs = dec
			}
		}
		cands = work
	}
	effObj := resolveCompetitionObjective(intent, obj)
	effLim := normalizeCompetitionLimits(intent, effObj, lim)
	holdBytes, probeBytes := Gen0IncompressibleHoldCadence(intent)

	requestedIntent := intent.Goal.String()
	effectiveIntent := effectiveIntentLabel(stream, effObj)

	// Surface real encode errors immediately before policy-disabled, scoring, or bypass.
	for i := range cands {
		if cands[i].EncodeErr != nil {
			return CompetitionResult{}, cands[i].EncodeErr
		}
	}

	if intent.Goal == GoalOff || (intent.Goal == GoalAuto && intent.Override.HasMode && intent.Override.Mode == ModeOff) {
		return CompetitionResult{
			Winner:      CandidateID{Codec: valuelog.BlockCodecNone},
			WinnerIndex: -1,
			Objective:   effObj,
			NetRatio:    1.0,
			SkipReason:  "policy_disabled",
			Counters: BoundedDecisionCounters{
				RequestedIntent: requestedIntent,
				EffectiveIntent: effectiveIntent,
				WinnerCodec:     "raw",
				SkipReason:      "policy_disabled",
				HoldoffActive:   false,
			},
		}, nil
	}

	// Fast-bypass on sustained incompressible streak.
	if incompressibleStreak >= Gen0IncompressibleBypassStreak {
		return CompetitionResult{
			Winner:        CandidateID{Codec: valuelog.BlockCodecNone},
			WinnerIndex:   -1,
			Objective:     effObj,
			NetRatio:      1.0,
			BypassToOff:   true,
			HoldoffActive: true,
			HoldBytes:     holdBytes,
			ProbeBytes:    probeBytes,
			SkipReason:    "incompressible_holdoff",
			Counters: BoundedDecisionCounters{
				RequestedIntent: requestedIntent,
				EffectiveIntent: effectiveIntent,
				WinnerCodec:     "raw",
				SkipReason:      "incompressible_holdoff",
				HoldoffActive:   true,
			},
		}, nil
	}

	baselineRaw := commonSampleRawBytes(intent, stream, effObj, effLim, cands)

	// Use the best feasible framed raw candidate's NetStoredBytes as the savings
	// and incompressibility baseline when available, falling back to RawBytes.
	savingsBase := baselineRaw
	hasRawFrame := false
	for i := range cands {
		obs := cands[i]
		if !obs.ID.IsRaw() {
			continue
		}
		if validateCandidateObservation(intent, stream, effObj, baselineRaw, obs, effLim) != CandidateExcludeNone {
			continue
		}
		rawNet := obs.NetStoredBytes()
		if rawNet > 0 && (!hasRawFrame || rawNet < savingsBase) {
			hasRawFrame = true
			savingsBase = rawNet
		}
	}
	ratioOf := func(net, rawBytes int64) float64 {
		base := savingsBase
		if base <= 0 {
			base = rawBytes
		}
		return float64(net) / float64(base)
	}

	// Pass 1: filter eligibility and find baseline throughput + incumbent.
	preferDictMode := intent.Goal == GoalAuto && intent.Override.HasMode && intent.Override.Mode == ModeDict
	var (
		eligibleCount   int
		excludedCount   int
		incumbentIdx    = -1
		incumbentNet    int64
		incumbentRatio  = 1.0
		fastestTP       float64
		fastestDictTP   float64
		maxCompSamples  uint64
		compEligible    int
		bestCompRatio   = math.Inf(1)
		hasEligibleDict bool
	)
	for i := range cands {
		obs := cands[i]
		reason := validateCandidateObservation(intent, stream, effObj, baselineRaw, obs, effLim)
		if reason != CandidateExcludeNone {
			excludedCount++
			continue
		}
		eligibleCount++
		net := obs.NetStoredBytes()
		ratio := ratioOf(net, obs.RawBytes)
		if !obs.ID.IsRaw() {
			compEligible++
			if obs.SampleCount > maxCompSamples {
				maxCompSamples = obs.SampleCount
			}
			if ratio < bestCompRatio {
				bestCompRatio = ratio
			}
		}
		// Exclude non-beneficial non-raw candidates from both incumbent selection
		// and throughput normalization so an unusable expanding probe cannot skew
		// relative throughput scores for remaining candidates.
		if !obs.ID.IsRaw() && ratio > 1.0-effLim.MinCompressibilitySave+promotionRatioEpsilon {
			continue
		}
		if preferDictMode && obs.ID.IsDict {
			hasEligibleDict = true
		}
		if obs.IsIncumbent && incumbentIdx < 0 {
			incumbentIdx = i
			incumbentNet = net
			incumbentRatio = ratio
		}
		if cpu := obs.TotalCPUNs(); cpu > 0 {
			tp := float64(obs.RawBytes) / float64(cpu)
			if tp > fastestTP {
				fastestTP = tp
			}
			if preferDictMode && obs.ID.IsDict && tp > fastestDictTP {
				fastestDictTP = tp
			}
		}
	}
	preferDictOnly := preferDictMode && hasEligibleDict
	if preferDictOnly {
		fastestTP = fastestDictTP
		if incumbentIdx >= 0 && !cands[incumbentIdx].ID.IsDict {
			incumbentIdx = -1
		}
	}

	// No valid probes at all: fall back safely to raw with explicit reason.
	if eligibleCount == 0 {
		return CompetitionResult{
			Winner:        CandidateID{Codec: valuelog.BlockCodecNone},
			WinnerIndex:   -1,
			Objective:     effObj,
			NetRatio:      1.0,
			EligibleCount: 0,
			ExcludedCount: excludedCount,
			SkipReason:    "no_valid_probe",
			Counters: BoundedDecisionCounters{
				RequestedIntent: requestedIntent,
				EffectiveIntent: effectiveIntent,
				WinnerCodec:     "raw",
				SkipReason:      "no_valid_probe",
			},
		}, nil
	}

	// Sustained incompressible stream detection across feasible compressed candidates.
	if compEligible > 0 && maxCompSamples >= Gen0IncompressibleBypassStreak && bestCompRatio >= effLim.IncompressibleBypassRatio {
		return CompetitionResult{
			Winner:        CandidateID{Codec: valuelog.BlockCodecNone},
			WinnerIndex:   -1,
			Objective:     effObj,
			NetRatio:      1.0,
			BypassToOff:   true,
			HoldoffActive: true,
			HoldBytes:     holdBytes,
			ProbeBytes:    probeBytes,
			EligibleCount: eligibleCount,
			ExcludedCount: excludedCount,
			SkipReason:    "incompressible",
			Counters: BoundedDecisionCounters{
				RequestedIntent: requestedIntent,
				EffectiveIntent: effectiveIntent,
				WinnerCodec:     "raw",
				SkipReason:      "incompressible",
				HoldoffActive:   true,
			},
		}, nil
	}

	if fastestTP <= 0 {
		fastestTP = 1.0
	}
	scoreOf := func(obs CandidateObservation) (score float64, net int64, ratio float64) {
		net = obs.NetStoredBytes()
		ratio = ratioOf(net, obs.RawBytes)
		if effObj == ObjectiveNetBytesCold {
			if ratio <= 0 {
				ratio = gen0MinCandidateRatio
			}
			return 1.0 / ratio, net, ratio
		}
		tp := fastestTP
		if cpu := obs.TotalCPUNs(); cpu > 0 {
			tp = float64(obs.RawBytes) / float64(cpu)
		} else if !obs.ID.IsRaw() {
			tp = 0
		}
		relTP := tp / fastestTP
		wT, wS := 0.65, 0.35
		if effObj == ObjectiveThroughputHot {
			wT, wS = 0.85, 0.15
		} else {
			wT, wS = gen0ScoreWeights(intent)
			// When a caller explicitly selects ObjectiveBalanced (e.g.
			// GoalWriteSpeed promoted to balanced at L1), never fall below
			// ObjectiveThroughputHot's size-to-throughput ratio (0.15/0.85),
			// while staying no denser than GoalBalanced across all durabilities.
			if effObj == ObjectiveBalanced && wS*0.85 < wT*0.15 {
				if intent.Durability == DurabilityNoFsync {
					wT, wS = 0.80, 0.20
				} else {
					wT, wS = 0.75, 0.25
				}
			}
		}
		normRatio := normalizeGen0Ratio(ratio)
		return wT*relTP + wS*(1.0/normRatio), net, ratio
	}

	// Pass 2: determine the order-independent maximum score (or minimum net
	// bytes cold) and incumbent score before applying OrderRank tie-breaking.
	var (
		hasBest  bool
		maxScore = -1.0
		minNet   int64
		incScore = -1.0
	)
	for i := range cands {
		obs := cands[i]
		if validateCandidateObservation(intent, stream, effObj, baselineRaw, obs, effLim) != CandidateExcludeNone {
			continue
		}
		if preferDictOnly && !obs.ID.IsDict {
			continue
		}
		s, net, ratio := scoreOf(obs)
		if !obs.ID.IsRaw() && ratio > 1.0-effLim.MinCompressibilitySave+promotionRatioEpsilon {
			if i == incumbentIdx {
				incumbentIdx = -1
			}
			continue
		}
		if i == incumbentIdx {
			incScore = s
		}
		if !hasBest {
			hasBest = true
			maxScore = s
			minNet = net
		} else if effObj == ObjectiveNetBytesCold {
			if net < minNet {
				minNet = net
				maxScore = s
			}
		} else if s > maxScore {
			maxScore = s
		}
	}

	// Pass 3: select the lowest OrderRank among candidates tied within epsilon
	// of the true maximum score (or minimum net bytes cold), so observation
	// order cannot change the winning codec. Incumbent hysteresis runs separately below.
	var (
		bestIdx   = -1
		bestScore = -1.0
		bestNet   int64
		bestRatio = 1.0
	)
	if hasBest {
		for i := range cands {
			obs := cands[i]
			if validateCandidateObservation(intent, stream, effObj, baselineRaw, obs, effLim) != CandidateExcludeNone {
				continue
			}
			if preferDictOnly && !obs.ID.IsDict {
				continue
			}
			s, net, ratio := scoreOf(obs)
			if !obs.ID.IsRaw() && ratio > 1.0-effLim.MinCompressibilitySave+promotionRatioEpsilon {
				continue
			}
			tiedAtBest := false
			if effObj == ObjectiveNetBytesCold {
				tiedAtBest = net == minNet
			} else {
				tiedAtBest = maxScore-s <= promotionRatioEpsilon
			}
			if !tiedAtBest {
				continue
			}
			if bestIdx < 0 || candidateTieLess(obs, cands[bestIdx]) {
				bestIdx = i
				bestScore = s
				bestNet = net
				bestRatio = ratio
			}
		}
	}

	// If no compressed candidate beat raw, return feasible incumbent or raw.
	if bestIdx < 0 {
		if incumbentIdx >= 0 {
			win := cands[incumbentIdx]
			return CompetitionResult{
				Winner:         win.ID,
				WinnerIndex:    incumbentIdx,
				Objective:      effObj,
				NetStoredBytes: incumbentNet,
				NetRatio:       incumbentRatio,
				Score:          incScore,
				KeptIncumbent:  true,
				EligibleCount:  eligibleCount,
				ExcludedCount:  excludedCount,
				SkipReason:     "incumbent_retained",
				Counters: BoundedDecisionCounters{
					RequestedIntent: requestedIntent,
					EffectiveIntent: effectiveIntent,
					WinnerCodec:     win.ID.Name(),
					SkipReason:      "incumbent_retained",
				},
			}, nil
		}
		return CompetitionResult{
			Winner:        CandidateID{Codec: valuelog.BlockCodecNone},
			WinnerIndex:   -1,
			Objective:     effObj,
			NetRatio:      1.0,
			EligibleCount: eligibleCount,
			ExcludedCount: excludedCount,
			SkipReason:    "no_beneficial_candidate",
			Counters: BoundedDecisionCounters{
				RequestedIntent: requestedIntent,
				EffectiveIntent: effectiveIntent,
				WinnerCodec:     "raw",
				SkipReason:      "no_beneficial_candidate",
			},
		}, nil
	}

	// Preserve feasible incumbent within hysteresis margin.
	keptIncumbent := false
	skipReason := "none"
	if incumbentIdx >= 0 && incumbentIdx != bestIdx {
		keep := false
		if effObj == ObjectiveNetBytesCold {
			if incumbentNet <= bestNet || float64(incumbentNet-bestNet) <= float64(incumbentNet)*effLim.HysteresisMargin+promotionRatioEpsilon {
				keep = true
			}
		} else if incScore >= bestScore*(1.0-effLim.HysteresisMargin)-promotionRatioEpsilon {
			keep = true
		}
		if keep {
			bestIdx = incumbentIdx
			bestNet = incumbentNet
			bestRatio = incumbentRatio
			bestScore = incScore
			keptIncumbent = true
			skipReason = "within_hysteresis"
		}
	}

	winner := cands[bestIdx].ID
	if winner.IsRaw() && !keptIncumbent && compEligible == 0 && excludedCount > 0 {
		skipReason = "no_valid_probe"
	}
	return CompetitionResult{
		Winner:         winner,
		WinnerIndex:    bestIdx,
		Objective:      effObj,
		NetStoredBytes: bestNet,
		NetRatio:       bestRatio,
		Score:          bestScore,
		KeptIncumbent:  keptIncumbent,
		EligibleCount:  eligibleCount,
		ExcludedCount:  excludedCount,
		SkipReason:     skipReason,
		Counters: BoundedDecisionCounters{
			RequestedIntent: requestedIntent,
			EffectiveIntent: effectiveIntent,
			WinnerCodec:     winner.Name(),
			SkipReason:      skipReason,
		},
	}, nil
}

// CompeteCandidatesWithProfile evaluates candidates using the semantic
// BalanceObjectiveSpec, CodecDescriptor registry, and optional EWMA Calibrator.
// Allocates zero heap bytes for <= 12 candidates.
func CompeteCandidatesWithProfile(
	intent Intent,
	stream StreamClass,
	role SectionRole,
	lim CompetitionLimits,
	incompressibleStreak int,
	cands []CandidateObservation,
) (CompetitionResult, error) {
	prof, spec := ResolveBalanceObjective(intent, role)
	effObj := resolveCompetitionObjective(intent, ObjectiveAuto)
	switch prof {
	case BalanceFastestPreferSpeed, BalanceReadLatency:
		effObj = ObjectiveThroughputHot
	case BalanceBestCompressionBoundedSlow, BalanceReadHeavyFullSection:
		effObj = ObjectiveNetBytesCold
	case BalanceBalanced, BalanceBalancedPreferFast:
		effObj = ObjectiveBalanced
	}

	effLim := lim
	if validPositiveFloat(intent.ObjectiveOverrides.MaxReadAmpFactor) || !validPositiveFloat(effLim.MaxReadAmpFactor) {
		effLim.MaxReadAmpFactor = spec.MaxReadAmpFactor
	}
	if validPositiveFloat(intent.ObjectiveOverrides.MaxDecodeNsPerByte) || effLim.MaxDecodeNsPerByte <= 0 {
		effLim.MaxDecodeNsPerByte = spec.MaxDecodeNsPerByte
	}
	if !validPositiveFloat(effLim.MinCompressibilitySave) || effLim.MinCompressibilitySave >= 1.0 {
		effLim.MinCompressibilitySave = spec.MinCompressibilitySave
	}
	if effLim.HysteresisMargin <= 0 {
		effLim.HysteresisMargin = spec.HysteresisMargin
	}
	effLim = normalizeCompetitionLimits(intent, effObj, effLim)
	maxEncNsPerB := spec.MaxEncodeNsPerByte()

	holdBytes, probeBytes := Gen0IncompressibleHoldCadence(intent)
	requestedIntent := prof.String()
	effectiveIntent := effectiveIntentLabel(stream, effObj)

	// Surface real encode errors immediately.
	for i := range cands {
		if cands[i].EncodeErr != nil {
			return CompetitionResult{}, cands[i].EncodeErr
		}
	}

	if prof == BalanceOff || intent.Goal == GoalOff || (intent.Goal == GoalAuto && intent.Override.HasMode && intent.Override.Mode == ModeOff) {
		return CompetitionResult{
			Winner:      CandidateID{Codec: valuelog.BlockCodecNone},
			WinnerIndex: -1,
			Objective:   effObj,
			NetRatio:    1.0,
			SkipReason:  "policy_disabled",
			Counters: BoundedDecisionCounters{
				RequestedIntent: requestedIntent,
				EffectiveIntent: effectiveIntent,
				WinnerCodec:     "raw",
				SkipReason:      "policy_disabled",
			},
		}, nil
	}

	if incompressibleStreak >= Gen0IncompressibleBypassStreak {
		return CompetitionResult{
			Winner:        CandidateID{Codec: valuelog.BlockCodecNone},
			WinnerIndex:   -1,
			Objective:     effObj,
			NetRatio:      1.0,
			BypassToOff:   true,
			HoldoffActive: true,
			HoldBytes:     holdBytes,
			ProbeBytes:    probeBytes,
			SkipReason:    "incompressible_holdoff",
			Counters: BoundedDecisionCounters{
				RequestedIntent: requestedIntent,
				EffectiveIntent: effectiveIntent,
				WinnerCodec:     "raw",
				SkipReason:      "incompressible_holdoff",
				HoldoffActive:   true,
			},
		}, nil
	}

	reg := currentCodecRegistry(intent.Registry)
	var cal *Calibrator
	if intent.CalibrationMode != CalibrationDeterministicPriors {
		cal = intent.Calibrator
	}

	var stackBuf [12]CandidateObservation
	work := cands
	if len(cands) <= len(stackBuf) {
		copy(stackBuf[:len(cands)], cands)
		work = stackBuf[:len(cands)]
	}

	effectiveEncDecNsPerByte := func(obs CandidateObservation, desc CodecDescriptor) (encNsPerB, decNsPerB float64) {
		if intent.CalibrationMode == CalibrationDeterministicPriors || cal == nil {
			priors := desc.PriorsForBytes(obs.RawBytes)
			encNsPerB = priors.PriorEncodeNsPerKiB / 1024.0
			decNsPerB = priors.PriorDecodeNsPerKiB / 1024.0
			// If caller supplied explicit measured EncodeNs/DecodeNs and no calibrator
			// is attached in live mode, honor the measured observation for ceiling checks.
			if intent.CalibrationMode != CalibrationDeterministicPriors && obs.RawBytes > 0 {
				if obs.EncodeNs > 0 {
					encNsPerB = float64(obs.EncodeNs) / float64(obs.RawBytes)
				}
				if obs.DecodeNs > 0 {
					decNsPerB = float64(obs.DecodeNs) / float64(obs.RawBytes)
				}
			}
			return encNsPerB, decNsPerB
		}
		encKiB, decKiB := cal.EffectiveCostsWithRegistry(reg, obs.ID, obs.RawBytes)
		return encKiB / 1024.0, decKiB / 1024.0
	}

	// Determine common baseline raw bytes.
	var (
		hasBaseline bool
		baselineRaw int64
		savingsBase int64
		hasRawFrame bool
	)
	for i := range work {
		obs := work[i]
		if obs.EncoderUnsupported || obs.ReaderUnsupported || obs.ProbeFailed || obs.SampleCount == 0 || obs.RawBytes <= 0 {
			continue
		}
		if obs.ID.IsRaw() {
			if !hasBaseline {
				hasBaseline = true
				baselineRaw = obs.RawBytes
			}
			net := obs.NetStoredBytes()
			if net > 0 && (!hasRawFrame || net < savingsBase) {
				hasRawFrame = true
				savingsBase = net
			}
		} else if !hasBaseline {
			hasBaseline = true
			baselineRaw = obs.RawBytes
		}
	}
	if !hasRawFrame {
		savingsBase = baselineRaw
	}

	var (
		eligibleCount int
		excludedCount int
		bestIdx       = -1
		bestScore     = math.Inf(-1)
		bestNet       int64
		bestRatio     = 1.0
		incumbentIdx  = -1
		incScore      = math.Inf(-1)
		incNet        int64
		incRatio      = 1.0
	)

	for i := range work {
		obs := work[i]
		if obs.EncoderUnsupported || obs.ReaderUnsupported || obs.ProbeFailed || obs.SampleCount == 0 || obs.RawBytes <= 0 {
			excludedCount++
			continue
		}
		if baselineRaw > 0 && obs.RawBytes != baselineRaw {
			excludedCount++
			continue
		}
		if obs.ID.IsRaw() {
			if obs.StoredPayloadBytes < obs.RawBytes {
				excludedCount++
				continue
			}
		} else if obs.StoredPayloadBytes <= 0 {
			excludedCount++
			continue
		}
		if reason := IsCandidateLegalForStream(intent, stream, obs.ID, obs.RawBytes, obs.DictAvailable); reason != CandidateExcludeNone {
			excludedCount++
			continue
		}
		desc, ok := reg.Lookup(obs.ID)
		if !ok {
			excludedCount++
			continue
		}
		encNsPerB, decNsPerB := effectiveEncDecNsPerByte(obs, desc)
		if !obs.ID.IsRaw() {
			readAmp := obs.ReadAmpFactor
			if readAmp <= 0 {
				readAmp = 1.0
			}
			if readAmp > effLim.MaxReadAmpFactor {
				excludedCount++
				continue
			}
			if effLim.MaxDecodeNsPerByte > 0 && decNsPerB > effLim.MaxDecodeNsPerByte {
				excludedCount++
				continue
			}
			if maxEncNsPerB > 0 && encNsPerB > maxEncNsPerB {
				excludedCount++
				continue
			}
			if spec.MaxEncoderStateBytes > 0 && desc.EncoderStateBytes > spec.MaxEncoderStateBytes {
				excludedCount++
				continue
			}
		}
		eligibleCount++
		net := obs.NetStoredBytes()
		ratio := float64(net) / float64(savingsBase)
		if !obs.ID.IsRaw() && ratio > 1.0-effLim.MinCompressibilitySave+promotionRatioEpsilon {
			continue
		}

		// Continuous physical linear utility (higher is better).
		encPenalty := spec.EncodeTimeWeight * (encNsPerB / objectiveCPURefNsPerByte)
		decPenalty := spec.DecodeTimeWeight * spec.ExpectedDecodeMultiplier * (decNsPerB / objectiveCPURefNsPerByte)
		memPenalty := spec.WorkingSetMemoryWeight * (float64(desc.EncoderStateBytes) / objectiveMemRefBytes)
		score := -(spec.SavedBytesWeight*ratio + encPenalty + decPenalty + memPenalty)

		if obs.IsIncumbent && incumbentIdx < 0 {
			incumbentIdx = i
			incScore = score
			incNet = net
			incRatio = ratio
		}
		if bestIdx < 0 || score > bestScore+promotionRatioEpsilon ||
			(math.Abs(score-bestScore) <= promotionRatioEpsilon && candidateTieLess(obs, work[bestIdx])) {
			bestIdx = i
			bestScore = score
			bestNet = net
			bestRatio = ratio
		}
	}

	if eligibleCount == 0 {
		return CompetitionResult{
			Winner:        CandidateID{Codec: valuelog.BlockCodecNone},
			WinnerIndex:   -1,
			Objective:     effObj,
			NetRatio:      1.0,
			EligibleCount: 0,
			ExcludedCount: excludedCount,
			SkipReason:    "no_valid_probe",
			Counters: BoundedDecisionCounters{
				RequestedIntent: requestedIntent,
				EffectiveIntent: effectiveIntent,
				WinnerCodec:     "raw",
				SkipReason:      "no_valid_probe",
			},
		}, nil
	}

	if bestIdx < 0 {
		return CompetitionResult{
			Winner:        CandidateID{Codec: valuelog.BlockCodecNone},
			WinnerIndex:   -1,
			Objective:     effObj,
			NetRatio:      1.0,
			EligibleCount: eligibleCount,
			ExcludedCount: excludedCount,
			SkipReason:    "no_beneficial_candidate",
			Counters: BoundedDecisionCounters{
				RequestedIntent: requestedIntent,
				EffectiveIntent: effectiveIntent,
				WinnerCodec:     "raw",
				SkipReason:      "no_beneficial_candidate",
			},
		}, nil
	}

	keptIncumbent := false
	skipReason := "none"
	if incumbentIdx >= 0 && incumbentIdx != bestIdx {
		diff := bestScore - incScore
		margin := effLim.HysteresisMargin
		if diff <= margin+promotionRatioEpsilon {
			bestIdx = incumbentIdx
			bestScore = incScore
			bestNet = incNet
			bestRatio = incRatio
			keptIncumbent = true
			skipReason = "within_hysteresis"
		}
	}

	winner := work[bestIdx].ID
	return CompetitionResult{
		Winner:         winner,
		WinnerIndex:    bestIdx,
		Objective:      effObj,
		NetStoredBytes: bestNet,
		NetRatio:       bestRatio,
		Score:          bestScore,
		KeptIncumbent:  keptIncumbent,
		EligibleCount:  eligibleCount,
		ExcludedCount:  excludedCount,
		SkipReason:     skipReason,
		Counters: BoundedDecisionCounters{
			RequestedIntent: requestedIntent,
			EffectiveIntent: effectiveIntent,
			WinnerCodec:     winner.Name(),
			SkipReason:      skipReason,
		},
	}, nil
}

// isExpensiveColumnarTrial reports whether cand is an expensive columnar trial
// (ZSTD / ByteSplit4, dictionary codec, or pluggable custom CodecSlot codec)
// as opposed to a raw baseline or fast non-dictionary block codec.
func isExpensiveColumnarTrial(cand CandidateID) bool {
	if cand.IsRaw() {
		return false
	}
	return IsZSTDCodec(cand.Codec) || cand.IsDict || cand.CodecSlot != 0
}

// isZSTDColumnarTrial reports whether cand uses a ZSTD block codec variant
// (including legacy dict_zstd represented as IsDict with BlockCodecNone).
func isZSTDColumnarTrial(cand CandidateID) bool {
	if IsZSTDCodec(cand.Codec) {
		return true
	}
	return cand.IsDict && cand.Codec == valuelog.BlockCodecNone
}

// ShouldSkipExpensiveColumnarTrial decides whether a deferred expensive columnar
// trial should be skipped given the best compressed size already found on the
// same block or granule (best_so_far early exit).
//
// Precedence and rules (zero allocations, deterministic):
//  1. Fail-open on invalid inputs: if rawBytes <= 0, bestStoredBytes <= 0,
//     rowCount <= 0, or bestStoredBytes > rawBytes, returns
//     (false, CandidateExcludeNone).
//  2. GoalOff always wins over objective: returns
//     (true, CandidateExcludePolicyDisallows).
//  3. GoalStorageDense or ObjectiveNetBytesCold never skips for early-exit
//     cost/density floors (preserves maximum density): returns
//     (false, CandidateExcludeNone).
//  4. Raw baseline is never skipped for early-exit floors.
//  5. GoalReadLatency wins over ObjectiveThroughputHot/ObjectiveBalanced: skips
//     ZSTD, ZSTDByteSplit4, and IsDict trials when
//     bestStoredBytes/rowCount <= DefaultColumnarCheapSkipBytesPerRow (0.15)
//     or bestStoredBytes/rawBytes <= DefaultColumnarSpeedSkipZSTDRatio (0.60),
//     returning (true, CandidateExcludeEncodeCeiling).
//  6. GoalWriteSpeed or ObjectiveThroughputHot: skips ZSTD trials when
//     bestStoredBytes/rawBytes <= DefaultColumnarSpeedSkipZSTDRatio (0.60),
//     returning (true, CandidateExcludeEncodeCeiling).
//  7. GoalAuto, GoalBalanced, ObjectiveAuto, or ObjectiveBalanced (and any
//     invalid goal treated as GoalAuto): skips expensive trials (ZSTD,
//     ZSTDByteSplit4, IsDict, or custom CodecSlot != 0) when
//     bestStoredBytes/rowCount <= DefaultColumnarCheapSkipBytesPerRow (0.15),
//     or skips ZSTD trials when
//     bestStoredBytes/rawBytes <= DefaultColumnarBalancedSkipZSTDRatio (0.25),
//     returning (true, CandidateExcludeEncodeCeiling).
//
// Reuses existing CandidateExclusionReason values so callers in autocodec and
// typedcolumn can adopt early-exit gating without enum/String() changes.
func ShouldSkipExpensiveColumnarTrial(
	goal CompressionGoal,
	objective CompetitionObjective,
	rawBytes, bestStoredBytes, rowCount int64,
	cand CandidateID,
) (skip bool, reason CandidateExclusionReason) {
	if rawBytes <= 0 || bestStoredBytes <= 0 || rowCount <= 0 || bestStoredBytes > rawBytes {
		return false, CandidateExcludeNone
	}
	if goal == GoalOff {
		return true, CandidateExcludePolicyDisallows
	}
	if !goal.Valid() {
		goal = GoalAuto
	}
	if goal == GoalStorageDense || objective == ObjectiveNetBytesCold {
		return false, CandidateExcludeNone
	}
	if cand.IsRaw() {
		return false, CandidateExcludeNone
	}

	bytesPerRow := float64(bestStoredBytes) / float64(rowCount)
	ratio := float64(bestStoredBytes) / float64(rawBytes)
	isZSTD := isZSTDColumnarTrial(cand)
	isExpensive := isExpensiveColumnarTrial(cand)

	if goal == GoalReadLatency {
		if (isZSTD || cand.IsDict) &&
			(bytesPerRow <= DefaultColumnarCheapSkipBytesPerRow || ratio <= DefaultColumnarSpeedSkipZSTDRatio) {
			return true, CandidateExcludeEncodeCeiling
		}
		return false, CandidateExcludeNone
	}

	if goal == GoalWriteSpeed || objective == ObjectiveThroughputHot {
		if isZSTD && ratio <= DefaultColumnarSpeedSkipZSTDRatio {
			return true, CandidateExcludeEncodeCeiling
		}
		return false, CandidateExcludeNone
	}

	// GoalAuto, GoalBalanced, ObjectiveAuto, ObjectiveBalanced.
	if isExpensive && bytesPerRow <= DefaultColumnarCheapSkipBytesPerRow {
		return true, CandidateExcludeEncodeCeiling
	}
	if isZSTD && ratio <= DefaultColumnarBalancedSkipZSTDRatio {
		return true, CandidateExcludeEncodeCeiling
	}
	return false, CandidateExcludeNone
}

// FixedOverheadAmortizedRatio projects the full-column compression ratio
// (rawBytes / projectedStoredBytes; higher is better) when a scheme incurs a
// fixed overhead (such as a dictionary or transform header) plus a sample
// payload scaled linearly from sampleBytes to rawBytes:
//
//	projected = fixedOverheadBytes + encodedSampleBytes * (rawBytes / sampleBytes)
//
// Fail-safe: returns 0 if rawBytes <= 0, sampleBytes <= 0,
// fixedOverheadBytes < 0, encodedSampleBytes < 0, projected <= 0, or if the
// result would be NaN or Inf.
func FixedOverheadAmortizedRatio(rawBytes, sampleBytes, fixedOverheadBytes, encodedSampleBytes int64) float64 {
	if rawBytes <= 0 || sampleBytes <= 0 || fixedOverheadBytes < 0 || encodedSampleBytes < 0 {
		return 0
	}
	projected := float64(fixedOverheadBytes) + float64(encodedSampleBytes)*(float64(rawBytes)/float64(sampleBytes))
	if projected <= 0 || math.IsNaN(projected) || math.IsInf(projected, 0) {
		return 0
	}
	ratio := float64(rawBytes) / projected
	if math.IsNaN(ratio) || math.IsInf(ratio, 0) {
		return 0
	}
	return ratio
}
