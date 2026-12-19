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

	gen0MinParetoSamples             = 4
	gen0MinCandidateRatio            = 0.01
	gen0MaxCandidateRatio            = 4.0
	gen0NoFsyncZSTDMinRelThroughput  = 0.50
	gen0CommandWALCompressMinBytes   = 16 << 10
	gen0CommandWALCompressMaxBytes   = 128 << 20
	gen0CommandWALMinSavingsFraction = 0.125 // >= 12.5% reduction required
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

// Gen0CandidateSelection is the outcome of empirical Gen 0 Pareto competition.
type Gen0CandidateSelection struct {
	Selected                     Gen0CandidateStats
	SelectedIndex                int // index into cands, or -1 if Off selected/bypassed
	Score                        float64
	OffScore                     float64
	BaselineThroughputBytesPerNs float64
	BypassToOff                  bool
	HoldBytes                    uint64
	ProbeBytes                   uint64
	ZSTDDominatedByMinLZ         bool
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
	if intent.Goal == GoalStorageDense ||
		(intent.Goal == GoalAuto && intent.Override.HasAutoPolicy && intent.Override.AutoPolicy == AutoPolicySize) {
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

func gen0SelectionMargin(intent Intent) float64 {
	if intent.Goal == GoalStorageDense ||
		(intent.Goal == GoalAuto && intent.Override.HasAutoPolicy && intent.Override.AutoPolicy == AutoPolicySize) {
		return 0.005
	}
	return 0.01
}

// Gen0CandidateAllowed reports whether cand is permitted to compete at Gen 0
// under intent's semantic goal, tier, and structural guards.
func Gen0CandidateAllowed(intent Intent, cand Gen0CandidateStats) bool {
	if cand.IsOff() {
		return true
	}
	if intent.Goal == GoalOff || (intent.Goal == GoalAuto && intent.Override.HasMode && intent.Override.Mode == ModeOff) {
		return false
	}
	if cand.IsDict && !AllowsDict(intent) {
		return false
	}
	switch intent.Goal {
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
		if !intent.Override.AllowOuterLeafZSTD && intent.Goal != GoalStorageDense {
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

func gen0BaselineThroughput(offStats Gen0CandidateStats, cands []Gen0CandidateStats) (baseline float64, offMeasured bool) {
	if offStats.Samples > 0 && validPositiveFloat(offStats.ThroughputBytesPerNs) {
		return normalizeGen0Throughput(offStats.ThroughputBytesPerNs), true
	}
	fastest := 0.0
	for i := range cands {
		c := cands[i]
		if c.Samples > 0 && validPositiveFloat(c.ThroughputBytesPerNs) && c.ThroughputBytesPerNs > fastest {
			fastest = c.ThroughputBytesPerNs
		}
	}
	if fastest > 0 {
		return normalizeGen0Throughput(fastest), false
	}
	if validPositiveFloat(offStats.ThroughputBytesPerNs) {
		return normalizeGen0Throughput(offStats.ThroughputBytesPerNs), false
	}
	return 1.0, false
}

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

func gen0ZSTDDominatedByMinLZ(intent Intent, dec Decision, offMeasured bool, baseline float64, cands []Gen0CandidateStats) bool {
	minlzIdx := -1
	zstdIdx := -1
	for i := range cands {
		c := cands[i]
		if c.IsDict || c.IsOff() {
			continue
		}
		if c.Codec == valuelog.BlockCodecMinLZ {
			if minlzIdx < 0 || c.Samples > cands[minlzIdx].Samples {
				minlzIdx = i
			}
		} else if IsZSTDCodec(c.Codec) {
			if zstdIdx < 0 || c.Samples > cands[zstdIdx].Samples {
				zstdIdx = i
			}
		}
	}
	if minlzIdx < 0 || zstdIdx < 0 {
		return false
	}
	minlz := cands[minlzIdx]
	zstd := cands[zstdIdx]
	if minlz.Samples < gen0MinParetoSamples || zstd.Samples < gen0MinParetoSamples {
		return false
	}
	if !Gen0CandidateAllowed(intent, minlz) {
		return false
	}
	minlzRatio := normalizeGen0Ratio(minlz.Ratio)
	zstdRatio := normalizeGen0Ratio(zstd.Ratio)
	if minlzRatio >= Gen0IncompressibleRatioThreshold {
		return false
	}
	if ShouldPreferMinLZOverZSTD(dec.ZSTDMinExtraSave, minlzRatio, zstdRatio) {
		return true
	}
	// Under DurabilityNoFsync (unless density is explicitly prioritized), ZSTD
	// must also clear a throughput gate relative to MinLZ and any measured Off
	// baseline so slow ZSTD frames do not stall un-fsynced hot ingest.
	isDense := intent.Goal == GoalStorageDense ||
		(intent.Goal == GoalAuto && intent.Override.HasAutoPolicy && intent.Override.AutoPolicy == AutoPolicySize)
	if intent.Durability == DurabilityNoFsync && !isDense {
		if validPositiveFloat(minlz.ThroughputBytesPerNs) && validPositiveFloat(zstd.ThroughputBytesPerNs) {
			if zstd.ThroughputBytesPerNs < minlz.ThroughputBytesPerNs*gen0NoFsyncZSTDMinRelThroughput {
				return true
			}
		}
		if offMeasured && baseline > 0 && validPositiveFloat(zstd.ThroughputBytesPerNs) {
			if zstd.ThroughputBytesPerNs < baseline*gen0NoFsyncZSTDMinRelThroughput {
				return true
			}
		}
	}
	return false
}

// SelectGen0Candidate empirically competes Gen 0 compression candidates against
// Off using real measured Off throughput (when available) or the fastest
// observed candidate throughput (when Off is unmeasured).
func SelectGen0Candidate(intent Intent, offStats Gen0CandidateStats, cands []Gen0CandidateStats) Gen0CandidateSelection {
	return SelectGen0CandidateWithStreak(intent, offStats, cands, 0)
}

// SelectGen0CandidateWithStreak runs SelectGen0Candidate while also accounting
// for an observed consecutive incompressible sample streak.
func SelectGen0CandidateWithStreak(intent Intent, offStats Gen0CandidateStats, cands []Gen0CandidateStats, incompressibleStreak int) Gen0CandidateSelection {
	offCand := Gen0CandidateStats{
		Codec:                valuelog.BlockCodecNone,
		IsDict:               false,
		Ratio:                1.0,
		ThroughputBytesPerNs: offStats.ThroughputBytesPerNs,
		Samples:              offStats.Samples,
	}
	holdBytes, probeBytes := Gen0IncompressibleHoldCadence(intent)

	dec := Resolve(intent, StreamObservation{})
	if !dec.Enabled {
		base, _ := gen0BaselineThroughput(offStats, cands)
		offEff := Gen0CandidateStats{Codec: valuelog.BlockCodecNone, Ratio: 1.0, ThroughputBytesPerNs: base, Samples: offStats.Samples}
		offScore := ScoreGen0Candidate(intent, offEff, offEff)
		return Gen0CandidateSelection{
			Selected:                     offCand,
			SelectedIndex:                -1,
			Score:                        offScore,
			OffScore:                     offScore,
			BaselineThroughputBytesPerNs: base,
			BypassToOff:                  false,
			HoldBytes:                    holdBytes,
			ProbeBytes:                   probeBytes,
		}
	}

	baseline, offMeasured := gen0BaselineThroughput(offStats, cands)
	offEff := Gen0CandidateStats{
		Codec:                valuelog.BlockCodecNone,
		Ratio:                1.0,
		ThroughputBytesPerNs: baseline,
		Samples:              offStats.Samples,
	}
	offScore := ScoreGen0Candidate(intent, offEff, offEff)

	// Fast-bypass immediately when sustained incompressible streak is observed.
	if incompressibleStreak >= Gen0IncompressibleBypassStreak {
		return Gen0CandidateSelection{
			Selected:                     offCand,
			SelectedIndex:                -1,
			Score:                        offScore,
			OffScore:                     offScore,
			BaselineThroughputBytesPerNs: baseline,
			BypassToOff:                  true,
			HoldBytes:                    holdBytes,
			ProbeBytes:                   probeBytes,
		}
	}

	// Inspect measured compressed candidates to detect incompressible streams
	// where even the best compressed candidate fails to save meaningful bytes.
	// Require sustained evidence (>= Gen0IncompressibleBypassStreak samples)
	// before triggering fast-bypass so a single outlier batch cannot lock a lane
	// into 64 MiB holdoff.
	measuredCompressed := 0
	var maxMeasuredSamples uint64
	bestMeasuredRatio := math.Inf(1)
	for i := range cands {
		c := cands[i]
		if c.IsOff() || c.Samples == 0 || !Gen0CandidateAllowed(intent, c) {
			continue
		}
		measuredCompressed++
		if c.Samples > maxMeasuredSamples {
			maxMeasuredSamples = c.Samples
		}
		r := normalizeGen0Ratio(c.Ratio)
		if r < bestMeasuredRatio {
			bestMeasuredRatio = r
		}
	}
	if measuredCompressed > 0 && maxMeasuredSamples >= Gen0IncompressibleBypassStreak && bestMeasuredRatio >= Gen0IncompressibleRatioThreshold {
		return Gen0CandidateSelection{
			Selected:                     offCand,
			SelectedIndex:                -1,
			Score:                        offScore,
			OffScore:                     offScore,
			BaselineThroughputBytesPerNs: baseline,
			BypassToOff:                  true,
			HoldBytes:                    holdBytes,
			ProbeBytes:                   probeBytes,
		}
	}

	zstdDominated := gen0ZSTDDominatedByMinLZ(intent, dec, offMeasured, baseline, cands)
	margin := gen0SelectionMargin(intent)

	bestIdx := -1
	bestScore := offScore
	for i := range cands {
		c := cands[i]
		if c.IsOff() || c.Samples == 0 || !Gen0CandidateAllowed(intent, c) {
			continue
		}
		if !c.IsDict && IsZSTDCodec(c.Codec) && zstdDominated {
			continue
		}
		r := normalizeGen0Ratio(c.Ratio)
		if r >= Gen0IncompressibleRatioThreshold {
			continue
		}
		score := ScoreGen0Candidate(intent, offEff, c)
		if bestIdx < 0 {
			if score > offScore*(1.0+margin) {
				bestIdx = i
				bestScore = score
			}
		} else if score > bestScore {
			bestIdx = i
			bestScore = score
		}
	}

	// When a compressed candidate shows strong byte savings (ratio <= 0.90) with
	// sufficient samples, avoid getting stuck in Off if throughput weighting was
	// borderline — unless throughput-only policy or strict no-fsync throughput
	// gate explicitly prefers Off.
	if bestIdx < 0 {
		isThroughputOnly := intent.Goal == GoalWriteSpeed ||
			intent.Goal == GoalReadLatency ||
			(intent.Goal == GoalAuto && intent.Override.HasAutoPolicy && intent.Override.AutoPolicy == AutoPolicyThroughput)
		forcedIdx := -1
		forcedScore := -1.0
		for i := range cands {
			c := cands[i]
			if c.IsOff() || c.Samples < gen0MinParetoSamples || !Gen0CandidateAllowed(intent, c) {
				continue
			}
			if !c.IsDict && IsZSTDCodec(c.Codec) && zstdDominated {
				continue
			}
			r := normalizeGen0Ratio(c.Ratio)
			if r > 0.90 {
				continue
			}
			if isThroughputOnly && offMeasured && baseline > 0 &&
				validPositiveFloat(c.ThroughputBytesPerNs) &&
				c.ThroughputBytesPerNs <= baseline {
				continue
			}
			score := ScoreGen0Candidate(intent, offEff, c)
			if score > forcedScore {
				forcedIdx = i
				forcedScore = score
			}
		}
		if forcedIdx >= 0 {
			bestIdx = forcedIdx
			bestScore = forcedScore
		}
	}

	if bestIdx < 0 {
		return Gen0CandidateSelection{
			Selected:                     offCand,
			SelectedIndex:                -1,
			Score:                        offScore,
			OffScore:                     offScore,
			BaselineThroughputBytesPerNs: baseline,
			BypassToOff:                  false,
			HoldBytes:                    holdBytes,
			ProbeBytes:                   probeBytes,
			ZSTDDominatedByMinLZ:         zstdDominated,
		}
	}

	return Gen0CandidateSelection{
		Selected:                     cands[bestIdx],
		SelectedIndex:                bestIdx,
		Score:                        bestScore,
		OffScore:                     offScore,
		BaselineThroughputBytesPerNs: baseline,
		BypassToOff:                  false,
		HoldBytes:                    holdBytes,
		ProbeBytes:                   probeBytes,
		ZSTDDominatedByMinLZ:         zstdDominated,
	}
}

// ResolveCommandWALCompression compiles the Gen 0 command-WAL payload
// compression rule from semantic goal, durability sensitivity, raw payload size,
// and an optional compressibility probe ratio (<= 0 means unprobed).
//
// Rules:
//   - GoalOff, small/oversized payloads, or incompressible probe (ratio >= 0.96)
//     return CommandWALModeRaw.
//   - GoalWriteSpeed, GoalReadLatency, DurabilityNoFsync, and DurabilityRelaxed
//     never use ZSTD; they return CommandWALModeMinLZ.
//   - DurabilityStrictFsync (and GoalStorageDense under strict fsync) enables
//     MinLZ-vs-ZSTD competition (CommandWALModeZSTD with CompeteMinLZFirst).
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

	// Never use ZSTD on latency/write-speed goals or non-fsync/relaxed durability.
	if goal == GoalWriteSpeed || goal == GoalReadLatency ||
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

	// DurabilityStrictFsync (including GoalStorageDense, GoalBalanced, GoalAuto):
	// compete MinLZ vs ZSTD so ZSTD is used when it saves meaningful fsync bytes.
	competeFirst := goal != GoalStorageDense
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

// ResolveCommandWALCompetition runs shared bounded candidate competition
// (CompeteCandidates) for StreamWAL using caller-measured, replay-safe
// observations. Dictionaries and codecs illegal on StreamWAL (including ZSTD
// under relaxed/no-fsync durability) are excluded unconditionally.
func ResolveCommandWALCompetition(goal CompressionGoal, durability DurabilitySensitivity, rawLen int, cands []CandidateObservation) (CommandWALDecision, error) {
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
		}, nil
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
		}, nil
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
		}, nil
	}
	intent := Intent{
		Goal:       goal,
		Tier:       TierGen0CommandWAL,
		Durability: durability,
	}
	dec := Resolve(intent, StreamObservation{PayloadBytes: rawLen})
	lim := CompetitionLimits{MinCompressibilitySave: gen0CommandWALMinSavingsFraction}
	res, err := CompeteCandidates(intent, StreamWAL, ObjectiveAuto, lim, 0, cands)
	if err != nil {
		return CommandWALDecision{}, err
	}
	mode := CommandWALModeRaw
	if !res.Winner.IsRaw() && !res.Winner.IsDict {
		switch res.Winner.Codec {
		case valuelog.BlockCodecMinLZ:
			mode = CommandWALModeMinLZ
		case valuelog.BlockCodecZSTD:
			mode = CommandWALModeZSTD
		}
	}
	return CommandWALDecision{
		Mode:              mode,
		CompeteMinLZFirst: mode == CommandWALModeZSTD && goal != GoalStorageDense,
		MinSavingsRatio:   gen0CommandWALMinSavingsFraction,
		ZSTDMinExtraSave:  dec.ZSTDMinExtraSave,
		Counters:          res.Counters,
	}, nil
}
