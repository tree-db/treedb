package compresspolicy

import (
	"fmt"
	"math"

	"treedb.dev/internal/valuelog"
)

// PromotionAction specifies the outcome of evaluating a sealed segment (or
// frame group) against the compression policy at Gen >= 1 or cold compaction.
type PromotionAction uint8

const (
	// PromotionKeepCurrent preserves the segment's existing encoding and skips
	// pure codec-upgrade rewrites.
	PromotionKeepCurrent PromotionAction = iota
	// PromotionUpgrade justifies re-encoding to TargetCodec at TargetZSTDLevel.
	PromotionUpgrade
	// PromotionKeepMinLZ keeps or emits fast-decode MinLZ instead of paying ZSTD
	// CPU when ZSTD does not beat MinLZ by the policy's extra-savings margin.
	PromotionKeepMinLZ
	// PromotionEmitRaw skips pure codec-upgrade rewrites and emits uncompressed
	// frames when rewriting for dead-byte GC (either because compression is
	// disabled or because the segment is empirically incompressible).
	PromotionEmitRaw
)

// String returns the canonical snake_case name for a PromotionAction.
func (a PromotionAction) String() string {
	switch a {
	case PromotionKeepCurrent:
		return "keep_current"
	case PromotionUpgrade:
		return "upgrade"
	case PromotionKeepMinLZ:
		return "keep_minlz"
	case PromotionEmitRaw:
		return "emit_raw"
	default:
		return fmt.Sprintf("unknown(%d)", uint8(a))
	}
}

// PromotionSkipReason classifies why a segment was not selected for codec or
// level upgrade.
type PromotionSkipReason uint8

const (
	PromotionSkipNone PromotionSkipReason = iota
	PromotionSkipPolicyDisabled
	PromotionSkipGoalDisallows
	PromotionSkipNoSamples
	PromotionSkipParetoOptimal
	PromotionSkipIncompressible
	PromotionSkipAlreadyOptimal
)

// String returns the canonical snake_case name for a PromotionSkipReason.
func (r PromotionSkipReason) String() string {
	switch r {
	case PromotionSkipNone:
		return "none"
	case PromotionSkipPolicyDisabled:
		return "policy_disabled"
	case PromotionSkipGoalDisallows:
		return "goal_disallows"
	case PromotionSkipNoSamples:
		return "no_samples"
	case PromotionSkipParetoOptimal:
		return "pareto_optimal"
	case PromotionSkipIncompressible:
		return "incompressible"
	case PromotionSkipAlreadyOptimal:
		return "already_optimal"
	default:
		return fmt.Sprintf("unknown(%d)", uint8(r))
	}
}

const (
	// PromotionMinCompressibilitySave is the minimum fractional byte reduction
	// versus raw payload bytes (5%) required to treat a segment as compressible.
	// Segments below this floor skip pure codec-upgrade rewrites and emit raw
	// uncompressed frames when rewritten for dead-byte reclamation.
	PromotionMinCompressibilitySave = 0.05

	promotionRatioEpsilon = 1e-9
)

// SegmentProbeObservation carries empirical byte measurements obtained from a
// bounded per-segment probe comparing actual on-disk stored bytes against
// candidate codecs/levels.
type SegmentProbeObservation struct {
	CurrentCodec         valuelog.BlockCodec
	CurrentStoredBytes   int64
	RawBytes             int64
	MinLZBytes           int64
	CandidateStoredBytes int64
	CandidateCodec       valuelog.BlockCodec
	CandidateZSTDLevel   ZSTDLevelHint
	AvgRecordBytes       int
	SampledFrames        int
}

// PromotionDecision is the single-source-of-truth decision returned by
// EvaluateSegmentPromotion for Gen >= 1 warm rewrites, leaf-generation packs,
// and cold compaction.
type PromotionDecision struct {
	Action          PromotionAction
	SkipReason      PromotionSkipReason
	TargetCodec     valuelog.BlockCodec
	TargetZSTDLevel ZSTDLevelHint
	ShouldRewrite   bool
	Incompressible  bool
	ExtraSaveFrac   float64
}

// DictVerificationObservation carries bounded holdout measurements comparing a
// candidate dictionary against both raw bytes and the best no-dict block codec.
type DictVerificationObservation struct {
	RawBytes         int64
	BestNoDictBytes  int64
	DictBytes        int64
	DictStorageBytes int64 // amortized shared dictionary storage bytes charged to this cohort
	AvgRecordBytes   int
	SampleCount      int
}

// DictAdmissionDecision reports whether a trained or cached dictionary is
// empirically justified for publication/attachment under an Intent.
type DictAdmissionDecision struct {
	Admit         bool
	Reason        string
	SavingsVsRaw  float64
	SavingsVsBest float64
}

// PromotionTarget compiles the candidate target codec, tiered ZSTD level, and
// minimum extra-savings margin for Gen >= 1 and cold compaction promotion
// evaluation.
//
// For explicit semantic goals, this mirrors Resolve(). For GoalAuto with legacy
// overrides resolving to ZSTD, PromotionTarget enables tiered ZSTD levels at
// Gen >= 1 (ZSTDLevelDefault) and Cold Compact (ZSTDLevelBetter) so GoalAuto
// benefits from tiered density whenever EvaluateSegmentPromotion proves the
// upgrade wins empirically.
func PromotionTarget(intent Intent) (enabled bool, codec valuelog.BlockCodec, level ZSTDLevelHint, minExtraSave float64) {
	dec := Resolve(intent, StreamObservation{})
	if !dec.Enabled || dec.Codec == valuelog.BlockCodecNone {
		return false, valuelog.BlockCodecNone, ZSTDLevelFastest, 0
	}

	codec = dec.Codec
	level = dec.ZSTDLevel
	minExtraSave = dec.ZSTDMinExtraSave

	// When invoked with a Gen 0 intent that upgrades at Gen 1, evaluate against
	// the configured Gen 1 upgrade target.
	if isGen0Tier(intent.Tier) && dec.ShouldUpgradeAtGen1 && dec.UpgradeCodec != valuelog.BlockCodecNone {
		codec = dec.UpgradeCodec
		level = dec.UpgradeZSTDLevel
	}

	if IsZSTDCodec(codec) && intent.Goal == GoalAuto {
		switch intent.Tier {
		case TierGen1WarmRewrite, TierGen1ColumnL1:
			if level < ZSTDLevelDefault {
				level = ZSTDLevelDefault
			}
		case TierColdCompact:
			if level < ZSTDLevelBetter {
				level = ZSTDLevelBetter
			}
		}
	}

	if minExtraSave < 0 {
		minExtraSave = 0
	}
	return true, codec, level, minExtraSave
}

// PromotionCacheKey encodes the policy-relevant dimensions of intent into a
// 13-bit key (0..0x1FFF) suitable for lock-free per-segment promotion verdict
// caching on sealed valuelog.File instances without growing File's struct size.
func PromotionCacheKey(intent Intent) uint16 {
	enabled, codec, level, minExtraSave := PromotionTarget(intent)
	if !enabled {
		codec = valuelog.BlockCodecNone
		level = ZSTDLevelFastest
		minExtraSave = 0
	}
	savePct := int(math.Round(minExtraSave * 100.0))
	if savePct < 0 {
		savePct = 0
	}
	if savePct > 31 {
		savePct = 31
	}
	// Layout (13 bits):
	//   bits 0..2:  tier (3 bits)
	//   bits 3..5:  codec (3 bits)
	//   bits 6..7:  zstd level (2 bits)
	//   bits 8..12: minExtraSavePct (5 bits, 0..31%)
	return uint16(intent.Tier&0x7) |
		(uint16(codec&0x7) << 3) |
		(uint16(level&0x3) << 6) |
		(uint16(savePct&0x1F) << 8)
}

// EvaluateSegmentPromotion evaluates whether a sealed segment (or frame group)
// should be upgraded to the target codec/level, kept in MinLZ/current codec,
// or emitted raw when rewritten for dead-byte reclamation.
//
// Invariants enforced:
//  1. Never blindly transcode MinLZ -> ZSTD or ZSTD Fastest -> Better.
//  2. Incompressible segments (neither MinLZ nor candidate saves >= 5% vs raw)
//     skip pure codec-upgrade rewrites and emit uncompressed (PromotionEmitRaw)
//     when rewritten for dead bytes.
//  3. When ZSTD does not beat actual on-disk MinLZ (or current ZSTD at
//     TierColdCompact) by at least minExtraSave, skip pure codec-upgrade
//     rewrites and preserve MinLZ (PromotionKeepMinLZ) or current codec
//     (PromotionKeepCurrent).
func EvaluateSegmentPromotion(intent Intent, obs SegmentProbeObservation) PromotionDecision {
	enabled, targetCodec, targetLevel, minExtraSave := PromotionTarget(intent)
	if !enabled || targetCodec == valuelog.BlockCodecNone {
		return PromotionDecision{
			Action:      PromotionEmitRaw,
			SkipReason:  PromotionSkipPolicyDisabled,
			TargetCodec: valuelog.BlockCodecNone,
		}
	}

	candCodec := obs.CandidateCodec
	candLevel := obs.CandidateZSTDLevel
	if candCodec == valuelog.BlockCodecNone {
		candCodec = targetCodec
		candLevel = targetLevel
	} else if IsZSTDCodec(candCodec) && candLevel < targetLevel && obs.CandidateStoredBytes <= 0 {
		candLevel = targetLevel
	}

	// GoalReadLatency always prefers fast-decode MinLZ over ZSTD, while still
	// emitting raw when a probed segment is empirically incompressible.
	if intent.Goal == GoalReadLatency {
		if obs.SampledFrames > 0 && obs.RawBytes > 0 {
			if isSegmentIncompressible(obs) {
				return PromotionDecision{
					Action:         PromotionEmitRaw,
					SkipReason:     PromotionSkipIncompressible,
					TargetCodec:    valuelog.BlockCodecNone,
					Incompressible: true,
				}
			}
		}
		return PromotionDecision{
			Action:      PromotionKeepMinLZ,
			SkipReason:  PromotionSkipGoalDisallows,
			TargetCodec: valuelog.BlockCodecMinLZ,
		}
	}

	if obs.SampledFrames <= 0 || obs.RawBytes <= 0 {
		return PromotionDecision{
			Action:          PromotionKeepCurrent,
			SkipReason:      PromotionSkipNoSamples,
			TargetCodec:     targetCodec,
			TargetZSTDLevel: targetLevel,
		}
	}

	// Incompressibility check: neither MinLZ, candidate, nor current on-disk
	// codec reduces stored bytes by at least PromotionMinCompressibilitySave (5%).
	if isSegmentIncompressible(obs) {
		return PromotionDecision{
			Action:         PromotionEmitRaw,
			SkipReason:     PromotionSkipIncompressible,
			TargetCodec:    valuelog.BlockCodecNone,
			Incompressible: true,
		}
	}

	// Non-ZSTD target policies (e.g. GoalWriteSpeed with GenerationOff at warm
	// tier, or explicit LZ4/Snappy/MinLZ override) never trigger ZSTD upgrades.
	if !IsZSTDCodec(targetCodec) {
		if targetCodec == valuelog.BlockCodecMinLZ {
			return PromotionDecision{
				Action:      PromotionKeepMinLZ,
				SkipReason:  PromotionSkipGoalDisallows,
				TargetCodec: valuelog.BlockCodecMinLZ,
			}
		}
		return PromotionDecision{
			Action:      PromotionKeepCurrent,
			SkipReason:  PromotionSkipGoalDisallows,
			TargetCodec: targetCodec,
		}
	}

	raw := float64(obs.RawBytes)
	maxCompressible := raw*(1.0-PromotionMinCompressibilitySave) + promotionRatioEpsilon
	minLZCompressible := obs.MinLZBytes > 0 && float64(obs.MinLZBytes) <= maxCompressible
	candCompressible := obs.CandidateStoredBytes > 0 && float64(obs.CandidateStoredBytes) <= maxCompressible

	// Case 1: Segment is already ZSTD on disk.
	// Only cold compaction targeting ZSTDLevelBetter (e.g. StorageDense,
	// Balanced, or tiered GoalAuto at TierColdCompact) may upgrade ZSTD->ZSTD,
	// and ONLY when the empirical cold-level probe beats current on-disk bytes
	// by at least minExtraSave.
	if IsZSTDCodec(obs.CurrentCodec) {
		if !(intent.Tier == TierColdCompact && targetLevel == ZSTDLevelBetter) {
			return PromotionDecision{
				Action:          PromotionKeepCurrent,
				SkipReason:      PromotionSkipAlreadyOptimal,
				TargetCodec:     obs.CurrentCodec,
				TargetZSTDLevel: targetLevel,
			}
		}
		baseline := obs.CurrentStoredBytes
		if baseline <= 0 {
			baseline = obs.RawBytes
		}
		extraSave := fractionalSavings(baseline, obs.CandidateStoredBytes)
		if candCompressible && beatsByMargin(baseline, obs.CandidateStoredBytes, minExtraSave) {
			return PromotionDecision{
				Action:          PromotionUpgrade,
				SkipReason:      PromotionSkipNone,
				TargetCodec:     candCodec,
				TargetZSTDLevel: candLevel,
				ShouldRewrite:   true,
				ExtraSaveFrac:   extraSave,
			}
		}
		return PromotionDecision{
			Action:          PromotionKeepCurrent,
			SkipReason:      PromotionSkipAlreadyOptimal,
			TargetCodec:     obs.CurrentCodec,
			TargetZSTDLevel: targetLevel,
			ExtraSaveFrac:   extraSave,
		}
	}

	// Case 2: Segment is currently MinLZ on disk.
	// Compare candidate ZSTD directly against actual on-disk MinLZ bytes.
	if obs.CurrentCodec == valuelog.BlockCodecMinLZ {
		baseline := obs.CurrentStoredBytes
		if baseline <= 0 {
			baseline = obs.MinLZBytes
		}
		if baseline <= 0 {
			baseline = obs.RawBytes
		}
		extraSave := fractionalSavings(baseline, obs.CandidateStoredBytes)
		if candCompressible && beatsByMargin(baseline, obs.CandidateStoredBytes, minExtraSave) {
			return PromotionDecision{
				Action:          PromotionUpgrade,
				SkipReason:      PromotionSkipNone,
				TargetCodec:     candCodec,
				TargetZSTDLevel: candLevel,
				ShouldRewrite:   true,
				ExtraSaveFrac:   extraSave,
			}
		}
		return PromotionDecision{
			Action:          PromotionKeepMinLZ,
			SkipReason:      PromotionSkipParetoOptimal,
			TargetCodec:     valuelog.BlockCodecMinLZ,
			TargetZSTDLevel: targetLevel,
			ExtraSaveFrac:   extraSave,
		}
	}

	// Case 3: Other fast codecs (LZ4, Snappy) or uncompressed frames.
	// Compare candidate ZSTD against the stronger of current on-disk bytes and
	// MinLZ bytes so we never pay ZSTD CPU when MinLZ is already Pareto-optimal.
	baseline := obs.CurrentStoredBytes
	if baseline <= 0 || baseline > obs.RawBytes {
		baseline = obs.RawBytes
	}
	if minLZCompressible && obs.MinLZBytes < baseline {
		baseline = obs.MinLZBytes
	}
	extraSave := fractionalSavings(baseline, obs.CandidateStoredBytes)
	if candCompressible && beatsByMargin(baseline, obs.CandidateStoredBytes, minExtraSave) {
		return PromotionDecision{
			Action:          PromotionUpgrade,
			SkipReason:      PromotionSkipNone,
			TargetCodec:     candCodec,
			TargetZSTDLevel: candLevel,
			ShouldRewrite:   true,
			ExtraSaveFrac:   extraSave,
		}
	}
	if minLZCompressible {
		return PromotionDecision{
			Action:          PromotionKeepMinLZ,
			SkipReason:      PromotionSkipParetoOptimal,
			TargetCodec:     valuelog.BlockCodecMinLZ,
			TargetZSTDLevel: targetLevel,
			ExtraSaveFrac:   extraSave,
		}
	}
	return PromotionDecision{
		Action:          PromotionKeepCurrent,
		SkipReason:      PromotionSkipParetoOptimal,
		TargetCodec:     obs.CurrentCodec,
		TargetZSTDLevel: targetLevel,
		ExtraSaveFrac:   extraSave,
	}
}

// AdmitDictionary enforces the single-source-of-truth dictionary admission
// policy:
//   - AllowsDict(intent) must be true,
//   - AvgRecordBytes must not exceed 16 KiB,
//   - DictBytes must be strictly below RawBytes * 0.85, and
//   - DictBytes must beat BestNoDictBytes by at least the policy's minExtraSave.
func AdmitDictionary(intent Intent, obs DictVerificationObservation) DictAdmissionDecision {
	if !AllowsDict(intent) {
		return DictAdmissionDecision{
			Admit:  false,
			Reason: "policy_disallows_dict",
		}
	}
	if obs.SampleCount <= 0 || obs.RawBytes <= 0 || obs.DictBytes <= 0 {
		return DictAdmissionDecision{
			Admit:  false,
			Reason: "insufficient_samples",
		}
	}
	avg := obs.AvgRecordBytes
	if avg <= 0 && obs.SampleCount > 0 {
		avg = int(obs.RawBytes / int64(obs.SampleCount))
	}
	if avg > adaptiveDictMaxAvgRecordBytes {
		return DictAdmissionDecision{
			Admit:  false,
			Reason: "avg_record_too_large",
		}
	}
	if obs.DictStorageBytes < 0 {
		return DictAdmissionDecision{
			Admit:  false,
			Reason: "invalid_dict_storage_bytes",
		}
	}
	netDictBytes := satAddInt64(obs.DictBytes, obs.DictStorageBytes)
	savingsVsRaw := fractionalSavings(obs.RawBytes, netDictBytes)
	if float64(netDictBytes) >= float64(obs.RawBytes)*adaptiveDictMaxRatio {
		return DictAdmissionDecision{
			Admit:        false,
			Reason:       "insufficient_raw_savings",
			SavingsVsRaw: savingsVsRaw,
		}
	}
	if obs.BestNoDictBytes <= 0 {
		return DictAdmissionDecision{
			Admit:        false,
			Reason:       "missing_no_dict_baseline",
			SavingsVsRaw: savingsVsRaw,
		}
	}
	_, _, _, minExtraSave := PromotionTarget(intent)
	if intent.Tier == TierColdCompact && intent.Goal == GoalAuto &&
		!(intent.Override.HasAutoPolicy && intent.Override.AutoPolicy == AutoPolicyThroughput) &&
		minExtraSave > zstdMinExtraSaveStorageDense {
		minExtraSave = zstdMinExtraSaveStorageDense
	}
	if minExtraSave <= 0 {
		minExtraSave = zstdMinExtraSaveBalanced
	}
	savingsVsBest := fractionalSavings(obs.BestNoDictBytes, netDictBytes)
	if !beatsByMargin(obs.BestNoDictBytes, netDictBytes, minExtraSave) {
		return DictAdmissionDecision{
			Admit:         false,
			Reason:        "no_dict_codec_competitive",
			SavingsVsRaw:  savingsVsRaw,
			SavingsVsBest: savingsVsBest,
		}
	}
	return DictAdmissionDecision{
		Admit:         true,
		Reason:        "admitted",
		SavingsVsRaw:  savingsVsRaw,
		SavingsVsBest: savingsVsBest,
	}
}

func isSegmentIncompressible(obs SegmentProbeObservation) bool {
	if obs.RawBytes <= 0 {
		return false
	}
	maxCompressible := float64(obs.RawBytes)*(1.0-PromotionMinCompressibilitySave) + promotionRatioEpsilon
	if obs.MinLZBytes > 0 && float64(obs.MinLZBytes) <= maxCompressible {
		return false
	}
	if obs.CandidateStoredBytes > 0 && float64(obs.CandidateStoredBytes) <= maxCompressible {
		return false
	}
	if obs.CurrentCodec != valuelog.BlockCodecNone && obs.CurrentStoredBytes > 0 && float64(obs.CurrentStoredBytes) <= maxCompressible {
		return false
	}
	return true
}

func beatsByMargin(baseline, candidate int64, minExtraSave float64) bool {
	if baseline <= 0 || candidate <= 0 {
		return false
	}
	if minExtraSave < 0 {
		minExtraSave = 0
	}
	return float64(candidate) <= float64(baseline)*(1.0-minExtraSave)+promotionRatioEpsilon
}

func fractionalSavings(baseline, candidate int64) float64 {
	if baseline <= 0 || candidate <= 0 {
		return 0
	}
	return float64(baseline-candidate) / float64(baseline)
}
