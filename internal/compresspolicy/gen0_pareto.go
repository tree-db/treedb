package compresspolicy

import (
	"fmt"
	"math"

	"treedb.dev/internal/valuelog"
)

const (
	// Gen0DefaultHoldBytes is the default incompressible bypass holdoff window.
	Gen0DefaultHoldBytes uint64 = 64 << 20
	// Gen0DefaultProbeBytes is the default periodic probe cadence during holdoff.
	Gen0DefaultProbeBytes uint64 = 8 << 20
	// Gen0DenseHoldBytes is a shorter holdoff window for storage-dense workloads
	// so compressibility recovery is detected sooner.
	Gen0DenseHoldBytes uint64 = 16 << 20
	// Gen0DenseProbeBytes is the probe cadence for storage-dense holdoff.
	Gen0DenseProbeBytes uint64 = 4 << 20

	// Gen0IncompressibleRatioThreshold is the compressed/raw ratio at or above
	// which a Gen 0 candidate is considered unable to save meaningful bytes.
	Gen0IncompressibleRatioThreshold = 0.96
	// Gen0IncompressibleBypassStreak is the consecutive incompressible sample
	// count that triggers fast-bypass to Off at Gen 0.
	Gen0IncompressibleBypassStreak = 2

	gen0MinCandidateRatio            = 0.01
	gen0MaxCandidateRatio            = 4.0
	gen0CommandWALCompressMinBytes   = 16 << 10
	gen0CommandWALCompressMaxBytes   = 128 << 20
	gen0CommandWALMinLZMaxBlockBytes = 8 << 20 // matches minlz.MaxBlockSize
	gen0CommandWALMinSavingsFraction = 0.125   // >= 12.5% reduction required
)

// Gen0CandidateStats holds measured empirical compression ratio and encode
// throughput for a single Gen 0 candidate (Off, Block*, or Dict*).
type Gen0CandidateStats struct {
	Codec                valuelog.BlockCodec
	IsDict               bool
	Ratio                float64 // compressed / raw bytes
	ThroughputBytesPerNs float64 // raw bytes / ns
	Samples              uint64
}

// IsOff reports whether s represents the uncompressed (Off) baseline.
func (s Gen0CandidateStats) IsOff() bool {
	return !s.IsDict && s.Codec == valuelog.BlockCodecNone
}

// CommandWALMode selects the Gen 0 command-WAL payload compression mode.
type CommandWALMode uint8

const (
	CommandWALModeRaw CommandWALMode = iota
	CommandWALModeMinLZ
	CommandWALModeZSTD
)

// String returns the canonical snake_case name of m.
func (m CommandWALMode) String() string {
	switch m {
	case CommandWALModeRaw:
		return "raw"
	case CommandWALModeMinLZ:
		return "minlz"
	case CommandWALModeZSTD:
		return "zstd"
	default:
		return fmt.Sprintf("unknown(%d)", uint8(m))
	}
}

// CommandWALDecision is the compiled Gen 0 command-WAL compression policy.
type CommandWALDecision struct {
	Mode              CommandWALMode
	CompeteMinLZFirst bool
	MinSavingsRatio   float64
	ZSTDMinExtraSave  float64
	// Counters records the shared 5-key bounded observability contract
	// (requested_intent, effective_intent, winner_codec, skip_reason, holdoff_active).
	Counters BoundedDecisionCounters
}

func validPositiveFloat(v float64) bool {
	return v > 0 && !math.IsNaN(v) && !math.IsInf(v, 0)
}

func normalizeGen0Ratio(r float64) float64 {
	if !validPositiveFloat(r) {
		return 1.0
	}
	if r < gen0MinCandidateRatio {
		return gen0MinCandidateRatio
	}
	if r > gen0MaxCandidateRatio {
		return gen0MaxCandidateRatio
	}
	return r
}

func normalizeGen0Throughput(tp float64) float64 {
	if !validPositiveFloat(tp) {
		return 1.0
	}
	if tp < 1e-9 {
		return 1e-9
	}
	return tp
}

// Gen0IncompressibleHoldCadence returns the policy holdoff and probe byte
// cadence when Gen 0 enters incompressible fast-bypass.
func Gen0IncompressibleHoldCadence(intent Intent) (holdBytes, probeBytes uint64) {
	goal := intent.Goal
	if goal == GoalAuto && intent.BalanceProfile != BalanceAuto && intent.BalanceProfile.Valid() {
		goal = GoalForBalanceProfile(intent.BalanceProfile)
	}
	if goal == GoalStorageDense ||
		(goal == GoalAuto && intent.Override.HasAutoPolicy && intent.Override.AutoPolicy == AutoPolicySize) {
		return Gen0DenseHoldBytes, Gen0DenseProbeBytes
	}
	return Gen0DefaultHoldBytes, Gen0DefaultProbeBytes
}

func gen0ScoreWeights(intent Intent) (wThroughput, wSize float64) {
	if intent.Goal == GoalOff || (intent.Goal == GoalAuto && intent.Override.HasMode && intent.Override.Mode == ModeOff) {
		return 1.0, 0.0
	}
	switch intent.Goal {
	case GoalStorageDense:
		return 0.10, 1.00
	case GoalWriteSpeed, GoalReadLatency:
		return 1.00, 0.05
	case GoalAuto:
		if intent.Override.HasAutoPolicy {
			switch intent.Override.AutoPolicy {
			case AutoPolicyThroughput:
				return 1.00, 0.05
			case AutoPolicySize:
				return 0.10, 1.00
			}
		}
	}
	// GoalBalanced and GoalAuto (balanced): durability-weighted Pareto balance.
	switch intent.Durability {
	case DurabilityStrictFsync:
		// Strict fsync rewards byte savings because shrinking written frames
		// directly reduces NVMe fdatasync latency and write amplification.
		return 0.35, 0.65
	case DurabilityNoFsync:
		// No-fsync prioritizes encode CPU throughput over marginal ratio gains.
		return 0.80, 0.20
	default: // DurabilityRelaxed
		return 0.65, 0.35
	}
}

// Deprecated: Gen0CandidateAllowed is retained only for remaining callers in
// engine/caching/vlog_compression_selector.go; new code must use
// CompeteCandidates.
//
// Gen0CandidateAllowed reports whether cand is permitted to compete at Gen 0
// under intent's semantic goal, tier, and structural guards.
func Gen0CandidateAllowed(intent Intent, cand Gen0CandidateStats) bool {
	if cand.IsOff() {
		return true
	}
	effGoal := effectiveGoal(intent)
	if effGoal == GoalOff {
		return false
	}
	// Match Resolve / IsCandidateLegalForStream for explicit GoalAuto + ModeBlock
	// concrete codec pins so BalanceProfile cannot reject a pinned codec.
	if intent.Goal == GoalAuto && intent.Override.HasMode && intent.Override.Mode == ModeBlock &&
		intent.Override.HasBlockCodec &&
		(isExplicitAutoBlockCodec(intent.Override.BlockCodec) || intent.Override.BlockCodec == valuelog.BlockCodecSnappy) {
		if cand.IsDict {
			return false
		}
		dec := Resolve(intent, StreamObservation{})
		return dec.Enabled && cand.Codec == dec.Codec
	}
	if cand.IsDict && !AllowsDict(intent) {
		return false
	}
	switch effGoal {
	case GoalReadLatency:
		if IsZSTDCodec(cand.Codec) || cand.IsDict {
			return false
		}
		if intent.Tier == TierGen0HotLeaf && intent.Override.DisableLeafHotMinLZ && cand.Codec == valuelog.BlockCodecMinLZ {
			return false
		}
		return true
	case GoalWriteSpeed:
		if cand.IsDict {
			return false
		}
		if IsZSTDCodec(cand.Codec) && !(intent.Tier == TierGen0HotLeaf && intent.Override.AllowOuterLeafZSTD) {
			return false
		}
		if intent.Tier == TierGen0HotLeaf && intent.Override.DisableLeafHotMinLZ && cand.Codec == valuelog.BlockCodecMinLZ {
			return false
		}
		return true
	}
	if intent.Tier == TierGen0HotLeaf {
		fastLeaf := hotLeafFastCodec(intent.Override)
		if !intent.Override.AllowOuterLeafZSTD && effGoal != GoalStorageDense {
			return !cand.IsDict && cand.Codec == fastLeaf
		}
		if cand.IsDict {
			return AllowsDict(intent)
		}
		return cand.Codec == fastLeaf || IsZSTDCodec(cand.Codec)
	}
	if intent.Tier == TierGen0HotValue &&
		intent.Goal == GoalAuto &&
		intent.Override.HotValueLogMinLZ &&
		!intent.Override.DisableGenerational &&
		intent.Override.HasBlockCodec &&
		IsZSTDCodec(intent.Override.BlockCodec) &&
		!cand.IsDict &&
		IsZSTDCodec(cand.Codec) {
		return false
	}
	return true
}

// Deprecated: ScoreGen0Candidate is retained only for remaining callers in
// engine/caching/vlog_compression_selector.go; new code must use
// CompeteCandidates.
//
// ScoreGen0Candidate computes the durability- and goal-weighted Pareto score
// for cand relative to offStats. Higher scores are better.
//
// When offStats carries a real measurement (Samples > 0 and ThroughputBytesPerNs > 0)
// or an explicit positive normalization baseline, cand's throughput is normalized
// relative to offStats.ThroughputBytesPerNs. Otherwise cand is normalized against
// itself (relative throughput = 1.0) so unmeasured Off never applies a synthetic
// 1.0 GB/s penalty.
func ScoreGen0Candidate(intent Intent, offStats Gen0CandidateStats, cand Gen0CandidateStats) float64 {
	ratio := normalizeGen0Ratio(cand.Ratio)
	if cand.IsOff() {
		ratio = 1.0
	}
	tp := normalizeGen0Throughput(cand.ThroughputBytesPerNs)
	base := 0.0
	if validPositiveFloat(offStats.ThroughputBytesPerNs) {
		base = normalizeGen0Throughput(offStats.ThroughputBytesPerNs)
	} else if validPositiveFloat(cand.ThroughputBytesPerNs) {
		base = tp
	} else {
		base = 1.0
	}
	relThroughput := normalizeGen0Throughput(tp / base)
	wT, wS := gen0ScoreWeights(intent)
	sizeScore := 1.0 / ratio
	return wT*relThroughput + wS*sizeScore
}

// Deprecated: ResolveCommandWALCompression is retained only for remaining
// callers in engine/db/command_wal_raw.go and internal/commitlog/command_frame.go;
// new code must use CompeteCandidates.
//
// ResolveCommandWALCompression compiles the Gen 0 command-WAL payload
// compression rule from semantic goal, durability sensitivity, raw payload size,
// and an optional compressibility probe ratio (<= 0 means unprobed).
//
// Rules:
//   - GoalOff, small/oversized payloads, or incompressible probe (ratio >= 0.96)
//     return CommandWALModeRaw.
//   - GoalWriteSpeed, GoalReadLatency, DurabilityNoFsync, DurabilityRelaxed,
//     and GoalAuto for single-block MinLZ payloads (<= 8 MiB) never use ZSTD;
//     they return CommandWALModeMinLZ.
//   - Explicit GoalBalanced, GoalStorageDense, and GoalAuto payloads above
//     8 MiB (where single-block MinLZ cannot run, e.g. 64 MiB bulk ingests)
//     under DurabilityStrictFsync enable ZSTD (CommandWALModeZSTD).
func ResolveCommandWALCompression(goal CompressionGoal, durability DurabilitySensitivity, rawLen int, probeRatio float64) CommandWALDecision {
	reqGoal := goal
	if !goal.Valid() {
		goal = GoalAuto
	}
	reqIntent := reqGoal.String()
	if !reqGoal.Valid() {
		reqIntent = GoalAuto.String()
	}
	effIntent := goal.String()
	if goal == GoalOff {
		return CommandWALDecision{
			Mode: CommandWALModeRaw,
			Counters: BoundedDecisionCounters{
				RequestedIntent: reqIntent,
				EffectiveIntent: effIntent,
				WinnerCodec:     "raw",
				SkipReason:      "goal_off",
			},
		}
	}
	if rawLen < gen0CommandWALCompressMinBytes {
		return CommandWALDecision{
			Mode: CommandWALModeRaw,
			Counters: BoundedDecisionCounters{
				RequestedIntent: reqIntent,
				EffectiveIntent: effIntent,
				WinnerCodec:     "raw",
				SkipReason:      "below_min_size",
			},
		}
	}
	if rawLen > gen0CommandWALCompressMaxBytes {
		return CommandWALDecision{
			Mode: CommandWALModeRaw,
			Counters: BoundedDecisionCounters{
				RequestedIntent: reqIntent,
				EffectiveIntent: effIntent,
				WinnerCodec:     "raw",
				SkipReason:      "above_max_size",
			},
		}
	}
	if validPositiveFloat(probeRatio) && normalizeGen0Ratio(probeRatio) >= Gen0IncompressibleRatioThreshold {
		return CommandWALDecision{
			Mode: CommandWALModeRaw,
			Counters: BoundedDecisionCounters{
				RequestedIntent: reqIntent,
				EffectiveIntent: effIntent,
				WinnerCodec:     "raw",
				SkipReason:      "incompressible",
				HoldoffActive:   false,
			},
		}
	}

	dec := Resolve(Intent{
		Goal:       goal,
		Tier:       TierGen0CommandWAL,
		Durability: durability,
	}, StreamObservation{PayloadBytes: rawLen})

	// Never use ZSTD on latency/write-speed goals, non-fsync/relaxed durability,
	// or GoalAuto payloads within MinLZ's 8 MiB single-block limit. Gen 0 Command
	// WAL frames are ephemeral crash-recovery logs discarded on checkpoint; on
	// bare-metal host111 NVMe (c=8192, p=32 b=256, fdatasync avg 29 us, 167.7x
	// coalesced), MinLZ-only (689,785.8 TPS, tx_p99=34.79ms) beats both GoalAuto
	// ZSTD competition (679,587.8 TPS, tx_p99=36.24ms, ZSTD burning 3.16%-5.24%
	// CPU) and raw (643,511.9 TPS, tx_p99=46.45ms). Above 8 MiB (e.g. default
	// 64 MiB bulk ingests), single-block MinLZ cannot run, so GoalAuto falls
	// back to ZSTD under DurabilityStrictFsync instead of writing raw (#2487).
	if goal == GoalWriteSpeed || goal == GoalReadLatency ||
		(goal == GoalAuto && rawLen <= gen0CommandWALMinLZMaxBlockBytes) ||
		durability == DurabilityNoFsync || durability == DurabilityRelaxed {
		return CommandWALDecision{
			Mode:              CommandWALModeMinLZ,
			CompeteMinLZFirst: false,
			MinSavingsRatio:   gen0CommandWALMinSavingsFraction,
			ZSTDMinExtraSave:  dec.ZSTDMinExtraSave,
			Counters: BoundedDecisionCounters{
				RequestedIntent: reqIntent,
				EffectiveIntent: effIntent,
				WinnerCodec:     "minlz",
				SkipReason:      "none",
			},
		}
	}

	// DurabilityStrictFsync (GoalStorageDense, explicit GoalBalanced, or
	// GoalAuto > 8 MiB): enable ZSTD (competing MinLZ vs ZSTD when within
	// MinLZ's 8 MiB single-block limit).
	competeFirst := goal != GoalStorageDense && rawLen <= gen0CommandWALMinLZMaxBlockBytes
	winner := "zstd"
	if competeFirst {
		winner = "minlz"
	}
	return CommandWALDecision{
		Mode:              CommandWALModeZSTD,
		CompeteMinLZFirst: competeFirst,
		MinSavingsRatio:   gen0CommandWALMinSavingsFraction,
		ZSTDMinExtraSave:  dec.ZSTDMinExtraSave,
		Counters: BoundedDecisionCounters{
			RequestedIntent: reqIntent,
			EffectiveIntent: effIntent,
			WinnerCodec:     winner,
			SkipReason:      "none",
		},
	}
}

// ResolveCommandWALCompressionForIntent compiles the Gen 0 command-WAL payload
// compression decision for a full Intent, preserving explicit codec pins on
// StreamWAL (including GoalAuto payloads <= 8 MiB that otherwise fast-path to
// MinLZ). Unpinned GoalAuto <= 8 MiB intents route straight to
// CommandWALModeMinLZ with zero ZSTD overhead.
func ResolveCommandWALCompressionForIntent(intent Intent, rawLen int, probeRatio float64) CommandWALDecision {
	if intent.Tier != TierGen0CommandWAL {
		intent.Tier = TierGen0CommandWAL
	}
	goal := intent.Goal
	if goal == GoalOff || intent.BalanceProfile == BalanceOff ||
		(goal == GoalAuto && intent.Override.HasMode && intent.Override.Mode == ModeOff) {
		dec := ResolveCommandWALCompression(GoalOff, intent.Durability, rawLen, probeRatio)
		dec.Counters.RequestedIntent = "off"
		dec.Counters.EffectiveIntent = "off"
		return dec
	}
	// Preserve explicit GoalAuto + ModeBlock + concrete codec pins even if
	// BalanceProfile is set (matching Resolve).
	explicitModeBlockPin := goal == GoalAuto && intent.Override.HasMode && intent.Override.Mode == ModeBlock &&
		intent.Override.HasBlockCodec &&
		(isExplicitAutoBlockCodec(intent.Override.BlockCodec) || intent.Override.BlockCodec == valuelog.BlockCodecSnappy)
	if !explicitModeBlockPin && intent.BalanceProfile != BalanceAuto && intent.BalanceProfile.Valid() {
		switch intent.BalanceProfile {
		case BalanceFastestPreferSpeed:
			goal = GoalWriteSpeed
		case BalanceReadLatency:
			goal = GoalReadLatency
		case BalanceBestCompressionBoundedSlow, BalanceReadHeavyFullSection:
			goal = GoalStorageDense
		default:
			goal = GoalBalanced
		}
	}
	dec := ResolveCommandWALCompression(goal, intent.Durability, rawLen, probeRatio)
	if dec.Mode == CommandWALModeRaw {
		return dec
	}
	// Preserve explicit codec eligibility on StreamWAL (e.g. GoalAuto with a
	// ZSTD, LZ4, or Snappy pin) so MinLZ/ZSTD fast paths never emit an
	// excluded codec.
	if intent.Goal == GoalAuto && (intent.Override.HasMode || intent.Override.HasBlockCodec) {
		minlzLegal := IsCandidateLegalForStream(intent, StreamWAL, CandidateID{Codec: valuelog.BlockCodecMinLZ}, int64(rawLen), false) == CandidateExcludeNone
		zstdLegal := IsCandidateLegalForStream(intent, StreamWAL, CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: ZSTDLevelFastest}, int64(rawLen), false) == CandidateExcludeNone
		switch dec.Mode {
		case CommandWALModeMinLZ:
			if !minlzLegal {
				if zstdLegal {
					dec.Mode = CommandWALModeZSTD
					dec.CompeteMinLZFirst = false
					dec.Counters.WinnerCodec = "zstd"
					dec.Counters.SkipReason = "none"
				} else {
					dec.Mode = CommandWALModeRaw
					dec.CompeteMinLZFirst = false
					dec.Counters.WinnerCodec = "raw"
					dec.Counters.SkipReason = "policy_disallows"
				}
			}
		case CommandWALModeZSTD:
			if !zstdLegal {
				if minlzLegal {
					dec.Mode = CommandWALModeMinLZ
					dec.CompeteMinLZFirst = false
					dec.Counters.WinnerCodec = "minlz"
					dec.Counters.SkipReason = "none"
				} else {
					dec.Mode = CommandWALModeRaw
					dec.CompeteMinLZFirst = false
					dec.Counters.WinnerCodec = "raw"
					dec.Counters.SkipReason = "policy_disallows"
				}
			} else if !minlzLegal {
				dec.CompeteMinLZFirst = false
				dec.Counters.WinnerCodec = "zstd"
			}
		}
	}
	return dec
}
