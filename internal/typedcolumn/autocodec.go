package typedcolumn

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"time"
	"unsafe"

	"github.com/tree-db/compress/zstd"
	"github.com/tree-db/minlz"
	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/valuelog"
)

// AutoCodecProfile selects the throughput-vs-density tradeoff used by
// EncodeAutoBlock when choosing between Raw, MinLZ, and ZSTD.
type AutoCodecProfile uint8

const (
	// AutoCodecBalanced is the default profile: fast-rejects incompressible
	// blocks after MinLZ, prefers MinLZ for fast-decode blocks, and upgrades to
	// ZSTD (SpeedDefault) when ZSTD saves at least 12% over MinLZ.
	AutoCodecBalanced AutoCodecProfile = iota
	// AutoCodecSpeed prioritizes encode/decode throughput: skips ZSTD completely
	// when MinLZ already compresses to <= 60% of raw, and otherwise requires ZSTD
	// to save at least 25% over MinLZ.
	AutoCodecSpeed
	// AutoCodecDensity prioritizes compressed size: uses ZSTD
	// SpeedBetterCompression, probes a 4 KiB sample even if MinLZ fails to shrink
	// the block, and upgrades to ZSTD when ZSTD saves at least 3% over MinLZ.
	AutoCodecDensity
)

func (p AutoCodecProfile) String() string {
	switch p {
	case AutoCodecBalanced:
		return "balanced"
	case AutoCodecSpeed:
		return "speed"
	case AutoCodecDensity:
		return "density"
	default:
		return fmt.Sprintf("auto_codec_profile_%d", p)
	}
}

// ParseAutoCodecProfile parses an AutoCodec profile name ("", "balanced",
// "speed", or "density") case-insensitively. Empty string defaults to
// AutoCodecBalanced.
func ParseAutoCodecProfile(raw string) (AutoCodecProfile, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "balanced":
		return AutoCodecBalanced, nil
	case "speed":
		return AutoCodecSpeed, nil
	case "density":
		return AutoCodecDensity, nil
	default:
		return 0, fmt.Errorf("typedcolumn: unsupported autocodec profile %q", raw)
	}
}

const (
	// DefaultAutoCodecMinCompressBytes is the minimum raw payload length
	// eligible for compression; smaller payloads stay CompressionNone.
	DefaultAutoCodecMinCompressBytes = compresspolicy.DefaultColumnarMinCompressBytes
	// DefaultAutoCodecMinSavingsRatio requires a compressed payload to shrink
	// the raw block by at least 5% before replacing Raw.
	DefaultAutoCodecMinSavingsRatio = compresspolicy.DefaultColumnarMinSavingsRatio
	// DefaultAutoCodecBalancedZSTDExtraSavingsRatio requires ZSTD to beat MinLZ
	// by at least 12% under AutoCodecBalanced on regular blocks.
	DefaultAutoCodecBalancedZSTDExtraSavingsRatio = compresspolicy.DefaultColumnarBalancedZSTDMinExtraSave
	// DefaultAutoCodecBalancedLargeBlockBytes is the raw payload size threshold
	// at which AutoCodecBalanced raises the ZSTD upgrade bar to
	// DefaultAutoCodecBalancedLargeBlockZSTDExtraSavingsRatio (regular large
	// blocks) or DefaultAutoCodecBalancedLargeDictZSTDExtraSavingsRatio (large
	// part-level dictionary blocks).
	DefaultAutoCodecBalancedLargeBlockBytes = compresspolicy.DefaultColumnarBalancedLargeBlockBytes
	// DefaultAutoCodecBalancedLargeBlockZSTDExtraSavingsRatio requires ZSTD to
	// beat MinLZ by at least 15% on large non-dictionary blocks (>= 256 KiB)
	// under AutoCodecBalanced when ZSTDExtraSavingsRatio is not explicitly
	// overridden.
	DefaultAutoCodecBalancedLargeBlockZSTDExtraSavingsRatio = compresspolicy.DefaultColumnarBalancedLargeBlockZSTDMinExtraSave
	// DefaultAutoCodecBalancedLargeDictZSTDExtraSavingsRatio requires ZSTD to
	// beat MinLZ by at least 30% on large (>= 256 KiB) part-level dictionary
	// blocks under AutoCodecBalanced when ZSTDExtraSavingsRatio is not
	// explicitly overridden. Unlike per-granule data blocks (decoded lazily
	// per surviving granule), a part's string dictionary is decoded in full
	// when opened, so large string dictionaries where ZSTD only beats MinLZ by
	// ~16-24% stay on SIMD MinLZ for ~3-5x faster decode while genuinely
	// high-leverage (>= 30%) blocks still upgrade to ZSTD.
	DefaultAutoCodecBalancedLargeDictZSTDExtraSavingsRatio = compresspolicy.DefaultColumnarBalancedLargeDictZSTDMinExtraSave
	// DefaultAutoCodecSpeedZSTDExtraSavingsRatio requires ZSTD to beat MinLZ by
	// at least 25% under AutoCodecSpeed.
	DefaultAutoCodecSpeedZSTDExtraSavingsRatio = compresspolicy.DefaultColumnarSpeedZSTDMinExtraSave
	// DefaultAutoCodecDensityZSTDExtraSavingsRatio requires ZSTD to beat MinLZ
	// by at least 3% under AutoCodecDensity.
	DefaultAutoCodecDensityZSTDExtraSavingsRatio = compresspolicy.DefaultColumnarDensityZSTDMinExtraSave
	// DefaultAutoCodecMaxDecodeBytes is the default fail-closed raw length cap
	// enforced by DecodeAutoBlock (64 MiB).
	DefaultAutoCodecMaxDecodeBytes = 64 << 20

	autoCodecDensitySampleBytes    = 4 << 10
	autoCodecMicroProbeBytes       = 16 << 10
	autoCodecMicroProbeSegments    = 4
	autoCodecMaxPooledScratchBytes = 4 << 20
)

// AutoCodecOptions configures AutoCodec block admission thresholds. Zero-value
// fields fall back to policy/profile defaults.
type AutoCodecOptions struct {
	Profile               AutoCodecProfile
	BalanceProfile        compresspolicy.BalanceProfile
	Goal                  compresspolicy.CompressionGoal
	HasGoal               bool
	Tier                  compresspolicy.LifecycleTier
	MinCompressBytes      int
	MinSavingsRatio       float64
	ZSTDExtraSavingsRatio float64
	MaxReadAmpFactor      float64
	MaxDecodeBytes        int
}

type normalizedAutoCodecOptions struct {
	spec           compresspolicy.ColumnarCodecSpec
	maxDecodeBytes int
}

type autoCodecEncodeStats struct {
	minlzTrials int
	zstdProbes  int
	zstdTrials  int
}

func normalizeAutoCodecOptions(opts AutoCodecOptions) (normalizedAutoCodecOptions, error) {
	return normalizeAutoCodecOptionsForBlock(opts, 0)
}

func normalizeAutoCodecOptionsForBlock(opts AutoCodecOptions, blockBytes int) (normalizedAutoCodecOptions, error) {
	return normalizeAutoCodecOptionsForBlockClass(opts, blockBytes, compresspolicy.ColumnarBlockRegular)
}

func normalizeAutoCodecOptionsForBlockClass(opts AutoCodecOptions, blockBytes int, class compresspolicy.ColumnarBlockClass) (normalizedAutoCodecOptions, error) {
	intent, err := resolveAutoCodecIntent(opts)
	if err != nil {
		return normalizedAutoCodecOptions{}, err
	}

	spec := compresspolicy.ResolveColumnarSpecForClass(intent, blockBytes, class)

	minBytes := opts.MinCompressBytes
	if minBytes < 0 {
		return normalizedAutoCodecOptions{}, fmt.Errorf("typedcolumn: autocodec min_compress_bytes=%d must be non-negative", minBytes)
	}
	if minBytes > 0 {
		spec.MinCompressBytes = minBytes
	}

	minSavings := opts.MinSavingsRatio
	if math.IsNaN(minSavings) || math.IsInf(minSavings, 0) || minSavings < 0 || minSavings >= 1 {
		return normalizedAutoCodecOptions{}, fmt.Errorf("typedcolumn: autocodec min_savings_ratio=%v must be in [0, 1)", minSavings)
	}
	if minSavings > 0 {
		spec.MinSavingsRatio = minSavings
	}

	extraSavings := opts.ZSTDExtraSavingsRatio
	if math.IsNaN(extraSavings) || math.IsInf(extraSavings, 0) || extraSavings < 0 || extraSavings >= 1 {
		return normalizedAutoCodecOptions{}, fmt.Errorf("typedcolumn: autocodec zstd_extra_savings_ratio=%v must be in [0, 1)", extraSavings)
	}
	if extraSavings > 0 {
		spec.ZSTDMinExtraSave = extraSavings
	}

	maxDecode := opts.MaxDecodeBytes
	if maxDecode < 0 {
		return normalizedAutoCodecOptions{}, fmt.Errorf("typedcolumn: autocodec max_decode_bytes=%d must be non-negative", maxDecode)
	}
	if maxDecode == 0 {
		maxDecode = DefaultAutoCodecMaxDecodeBytes
	}

	return normalizedAutoCodecOptions{
		spec:           spec,
		maxDecodeBytes: maxDecode,
	}, nil
}

var (
	autoCodecZstdDecoderPool sync.Pool
	autoCodecScratchPool     sync.Pool
)

// fillAutoCodecProbeSample populates a bounded deterministic prefix/strided
// sample from raw into dst[:0]. When len(raw) <= autoCodecMicroProbeBytes,
// raw is returned directly with zero copy.
func fillAutoCodecProbeSample(dst, raw []byte) []byte {
	if len(raw) <= autoCodecMicroProbeBytes {
		return raw
	}
	segLen := autoCodecMicroProbeBytes / autoCodecMicroProbeSegments
	if segLen <= 0 || len(raw) <= segLen {
		return raw
	}
	out := dst[:0]
	if cap(out) < autoCodecMicroProbeBytes {
		out = make([]byte, 0, autoCodecMicroProbeBytes)
	}
	maxStart := len(raw) - segLen
	for i := 0; i < autoCodecMicroProbeSegments; i++ {
		off := (maxStart * i) / (autoCodecMicroProbeSegments - 1)
		out = append(out, raw[off:off+segLen]...)
	}
	return out
}

func resolveAutoCodecBalanceObjective(opts AutoCodecOptions, class compresspolicy.ColumnarBlockClass) (compresspolicy.Intent, compresspolicy.BalanceProfile, compresspolicy.BalanceObjectiveSpec, error) {
	intent, err := resolveAutoCodecIntent(opts)
	if err != nil {
		return compresspolicy.Intent{}, compresspolicy.BalanceAuto, compresspolicy.BalanceObjectiveSpec{}, err
	}
	role := compresspolicy.SectionRoleDataGranule
	if class == compresspolicy.ColumnarBlockDictionary {
		role = compresspolicy.SectionRoleFullDictionary
	}
	balProfile, objSpec := compresspolicy.ResolveBalanceObjective(intent, role)
	return intent, balProfile, objSpec, nil
}

func getAutoCodecZstdEncoder(density bool) (*zstd.Encoder, error) {
	if density {
		return getZstdEncoderForLevel(compresspolicy.ZSTDLevelBetter)
	}
	return getZstdEncoderForLevel(compresspolicy.ZSTDLevelDefault)
}

func putAutoCodecZstdEncoder(density bool, enc *zstd.Encoder) {
	if density {
		putZstdEncoderForLevel(compresspolicy.ZSTDLevelBetter, enc)
		return
	}
	putZstdEncoderForLevel(compresspolicy.ZSTDLevelDefault, enc)
}

func getAutoCodecZstdDecoder(rawLen int) (*zstd.Decoder, bool, error) {
	if rawLen <= DefaultAutoCodecMaxDecodeBytes {
		if v := autoCodecZstdDecoderPool.Get(); v != nil {
			if dec, ok := v.(*zstd.Decoder); ok && dec != nil {
				return dec, true, nil
			}
		}
		dec, err := zstd.NewReader(nil,
			zstd.WithDecoderConcurrency(1),
			zstd.WithDecoderMaxMemory(DefaultAutoCodecMaxDecodeBytes),
			zstd.WithDecodeAllCapLimit(true),
		)
		return dec, err == nil, err
	}
	dec, err := zstd.NewReader(nil,
		zstd.WithDecoderConcurrency(1),
		zstd.WithDecoderMaxMemory(uint64(rawLen)),
		zstd.WithDecodeAllCapLimit(true),
	)
	return dec, false, err
}

func putAutoCodecZstdDecoder(dec *zstd.Decoder, pooled bool) {
	if dec == nil {
		return
	}
	if pooled {
		autoCodecZstdDecoderPool.Put(dec)
		return
	}
	dec.Close()
}

func getAutoCodecScratch(capacity int) *[]byte {
	if v := autoCodecScratchPool.Get(); v != nil {
		if buf, ok := v.(*[]byte); ok && buf != nil {
			if cap(*buf) < capacity {
				*buf = make([]byte, 0, capacity)
			} else {
				*buf = (*buf)[:0]
			}
			return buf
		}
	}
	b := make([]byte, 0, capacity)
	return &b
}

func putAutoCodecScratch(buf *[]byte) {
	if buf == nil || cap(*buf) > autoCodecMaxPooledScratchBytes {
		return
	}
	*buf = (*buf)[:0]
	autoCodecScratchPool.Put(buf)
}

func autoCodecMeetsSavings(compressedLen, referenceLen int, minSavingsRatio float64) bool {
	if compressedLen >= referenceLen || referenceLen <= 0 {
		return false
	}
	return float64(compressedLen) <= float64(referenceLen)*(1.0-minSavingsRatio)
}

// slicesOverlap reports whether a's backing array (up to cap(a)) overlaps with
// b's active bytes [0:len(b)].
func slicesOverlap(a, b []byte) bool {
	if cap(a) == 0 || len(b) == 0 {
		return false
	}
	aStart := uintptr(unsafe.Pointer(unsafe.SliceData(a)))
	aEnd := aStart + uintptr(cap(a)) - 1
	bStart := uintptr(unsafe.Pointer(unsafe.SliceData(b)))
	bEnd := bStart + uintptr(len(b)) - 1
	return aStart <= bEnd && bStart <= aEnd
}

// AutoCodecDecision exposes bounded attribution for a single EncodeAutoBlock
// selection, produced via compresspolicy.CompeteColumnarCandidates.
type AutoCodecDecision = compresspolicy.ColumnarDecisionSummary

// EncodeAutoBlock deterministically chooses Raw (CompressionNone),
// CompressionMinLZ, or CompressionZSTD for raw according to opts. The encoded
// payload is written into dst (reusing dst's backing array when sufficient and
// non-overlapping; if dst overlaps raw, a fresh output buffer is allocated).
func EncodeAutoBlock(dst, raw []byte, opts AutoCodecOptions) (Compression, []byte, error) {
	return encodeAutoBlock(dst, raw, opts, nil)
}

// EncodeAutoBlockWithDecision runs the same deterministic typed-column codec
// selection as EncodeAutoBlock and also returns bounded competition attribution
// (observed_class, eligible_choices, actual_codec, fallback_reason, and the
// shared 5-key BoundedDecisionCounters).
//
// Legal classes for StreamColumn: ColumnarBlockRegular (per-granule data and
// general sections) and ColumnarBlockDictionary (logical string dictionary
// sections decoded in full on open; distinct from value-log compression
// dictionaries, which are illegal on StreamColumn).
func EncodeAutoBlockWithDecision(dst, raw []byte, opts AutoCodecOptions, class compresspolicy.ColumnarBlockClass) (Compression, []byte, AutoCodecDecision, error) {
	return encodeAutoBlockWithClassAndDecision(dst, raw, opts, class, nil)
}

const (
	// typedColumnMinLZSIMDMinBytes matches MinLZ's 64 KiB SIMD crossover
	// (valuelog.MinLZSIMDMinBytes): payloads < 64 KiB use scalar LevelFastest
	// so cold reads and 4 KiB compressibility probes avoid pivco table decode
	// overhead, while >= 64 KiB use LevelFastestSIMD.
	typedColumnMinLZSIMDMinBytes = 64 << 10
)

func typedColumnMinLZEncodeLevel(rawLen int) int {
	if rawLen < typedColumnMinLZSIMDMinBytes {
		return minlz.LevelFastest
	}
	return minlz.LevelFastestSIMD
}

// typedColumnMinLZEncodeLevelForObjective selects MinLZ's scalar vs SIMD level
// from the 64 KiB pivco crossover and selects balanced vs fastest effort from
// the semantic BalanceObjectiveSpec (no hardcoded size cutoff beyond MinLZ's
// own SIMD crossover).
func typedColumnMinLZEncodeLevelForObjective(rawLen int, obj compresspolicy.BalanceObjectiveSpec) int {
	preferBalanced := obj.EncodeTimeWeight <= 0.15
	if rawLen < typedColumnMinLZSIMDMinBytes {
		if preferBalanced {
			return minlz.LevelBalanced
		}
		return minlz.LevelFastest
	}
	if preferBalanced {
		return minlz.LevelBalancedSIMD
	}
	return minlz.LevelFastestSIMD
}

func encodeAutoBlock(dst, raw []byte, opts AutoCodecOptions, stats *autoCodecEncodeStats) (Compression, []byte, error) {
	return encodeAutoBlockWithClass(dst, raw, opts, compresspolicy.ColumnarBlockRegular, stats)
}

func encodeAutoBlockWithClass(dst, raw []byte, opts AutoCodecOptions, class compresspolicy.ColumnarBlockClass, stats *autoCodecEncodeStats) (Compression, []byte, error) {
	codec, out, _, err := encodeAutoBlockWithClassAndDecision(dst, raw, opts, class, stats)
	return codec, out, err
}

func encodeAutoBlockWithClassAndLogicalSize(dst, raw []byte, opts AutoCodecOptions, class compresspolicy.ColumnarBlockClass, logicalSize int, stats *autoCodecEncodeStats) (Compression, []byte, error) {
	codec, out, _, err := encodeAutoBlockWithClassLogicalSizeAndDecision(dst, raw, opts, class, logicalSize, stats)
	return codec, out, err
}

func resolveAutoCodecIntent(opts AutoCodecOptions) (compresspolicy.Intent, error) {
	if !opts.BalanceProfile.Valid() {
		return compresspolicy.Intent{}, fmt.Errorf("typedcolumn: unsupported autocodec balance profile %d", opts.BalanceProfile)
	}
	if math.IsNaN(opts.MaxReadAmpFactor) || math.IsInf(opts.MaxReadAmpFactor, 0) || opts.MaxReadAmpFactor < 0 {
		return compresspolicy.Intent{}, fmt.Errorf("typedcolumn: autocodec max_read_amp_factor=%v must be non-negative finite", opts.MaxReadAmpFactor)
	}
	var intent compresspolicy.Intent
	if opts.HasGoal {
		if !opts.Goal.Valid() {
			return compresspolicy.Intent{}, fmt.Errorf("typedcolumn: unsupported autocodec compression goal %d", opts.Goal)
		}
		intent = compresspolicy.Intent{
			Goal:           opts.Goal,
			Tier:           opts.Tier,
			BalanceProfile: opts.BalanceProfile,
		}
	} else {
		switch opts.Profile {
		case AutoCodecBalanced:
			intent, _ = compresspolicy.ColumnarProfileIntent("balanced")
		case AutoCodecSpeed:
			intent, _ = compresspolicy.ColumnarProfileIntent("speed")
		case AutoCodecDensity:
			intent, _ = compresspolicy.ColumnarProfileIntent("density")
		default:
			return compresspolicy.Intent{}, fmt.Errorf("typedcolumn: unsupported autocodec profile %d", opts.Profile)
		}
		if opts.BalanceProfile != compresspolicy.BalanceAuto {
			intent.BalanceProfile = opts.BalanceProfile
		}
	}
	if opts.MaxReadAmpFactor > 0 {
		intent.ObjectiveOverrides.MaxReadAmpFactor = opts.MaxReadAmpFactor
	}
	return intent, nil
}

func autoCodecCandidateID(actual Compression, level compresspolicy.ZSTDLevelHint) compresspolicy.CandidateID {
	switch actual {
	case CompressionMinLZ:
		return compresspolicy.CandidateID{Codec: valuelog.BlockCodecMinLZ}
	case CompressionZSTD:
		return compresspolicy.CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: level}
	default:
		return compresspolicy.CandidateID{Codec: valuelog.BlockCodecNone}
	}
}

func autoCodecResultToDecision(intent compresspolicy.Intent, dataClass compresspolicy.ColumnarDataClass, eligible int, actual Compression, level compresspolicy.ZSTDLevelHint, fallback string) AutoCodecDecision {
	codecName := autoCodecCandidateID(actual, level).Name()
	skip := fallback
	if skip == "" {
		skip = "none"
	}
	return AutoCodecDecision{
		ObservedClass:   dataClass.String(),
		EligibleChoices: eligible,
		ActualCodec:     codecName,
		FallbackReason:  fallback,
		Counters: compresspolicy.BoundedDecisionCounters{
			RequestedIntent: intent.Goal.String(),
			EffectiveIntent: compresspolicy.ColumnarEffectiveIntentLabel(intent),
			WinnerCodec:     codecName,
			SkipReason:      skip,
		},
	}
}

func incompressibleObservedClass(dataClass compresspolicy.ColumnarDataClass) compresspolicy.ColumnarDataClass {
	if dataClass == compresspolicy.ColumnarClassRegular {
		return compresspolicy.ColumnarClassNoisy
	}
	return dataClass
}

// makeCalibratedColumnarCandidateObservation builds a CandidateObservation
// using CP1's Calibrator (EWMA in live mode, static CodecDescriptor priors in
// deterministic replay mode). Costs depend strictly on rawLen and calibrated
// ns/KiB rates (never on compressed output length).
// competeColumnarWithProfile routes StreamColumn competition through CP1's
// continuous absolute-cost CompeteCandidatesWithProfile engine (so raw=15ns/KiB
// priors do not crush compressors via relative tp/fastestTP normalization).
func competeColumnarWithProfile(
	intent compresspolicy.Intent,
	role compresspolicy.SectionRole,
	classSize int,
	dataClass compresspolicy.ColumnarDataClass,
	lim compresspolicy.CompetitionLimits,
	cands []compresspolicy.CandidateObservation,
) (compresspolicy.CompetitionResult, compresspolicy.ColumnarDecisionSummary, error) {
	var stackBuf [12]compresspolicy.CandidateObservation
	work := cands
	if len(cands) <= len(stackBuf) {
		copy(stackBuf[:len(cands)], cands)
		work = stackBuf[:len(cands)]
	} else {
		work = make([]compresspolicy.CandidateObservation, len(cands))
		copy(work, cands)
	}
	for i := range work {
		if work[i].ID.IsRaw() {
			continue
		}
		if dataClass == compresspolicy.ColumnarClassLargeDictionary &&
			classSize >= compresspolicy.DefaultColumnarBalancedLargeBlockBytes &&
			compresspolicy.IsZSTDCodec(work[i].ID.Codec) &&
			work[i].ReadAmpFactor <= 0 {
			work[i].ReadAmpFactor = compresspolicy.DefaultLargeDictReadAmpFactor
		}
	}
	if intent.Calibrator == nil {
		intent.CalibrationMode = compresspolicy.CalibrationDeterministicPriors
	}
	res, err := compresspolicy.CompeteCandidatesWithProfile(intent, compresspolicy.StreamColumn, role, lim, 0, work)
	if err != nil {
		return compresspolicy.CompetitionResult{}, compresspolicy.ColumnarDecisionSummary{}, err
	}
	fallback := res.SkipReason
	if fallback == "none" {
		fallback = ""
	}
	summary := compresspolicy.ColumnarDecisionSummary{
		ObservedClass:   dataClass.String(),
		EligibleChoices: res.EligibleCount,
		ActualCodec:     res.Winner.Name(),
		FallbackReason:  fallback,
		Counters:        res.Counters,
	}
	return res, summary, nil
}

// observeColumnarEncodeBounded records live encode timing in cal while
// rejecting extreme GC/scheduler/race-detector outlier spikes (> 5x prior) so
// process-wide EWMA estimates cannot be poisoned.
func observeColumnarEncodeBounded(cal *compresspolicy.Calibrator, id compresspolicy.CandidateID, rawBytes int64, elapsedNs int64) {
	if cal == nil || cal == compresspolicy.DefaultCalibrator() || cal.Mode() == compresspolicy.CalibrationDeterministicPriors || rawBytes < compresspolicy.CalibratorMinSampleBytes || elapsedNs <= 0 {
		return
	}
	if desc, ok := compresspolicy.LookupCodecDescriptor(id); ok {
		prior := desc.PriorsForBytes(rawBytes).PriorEncodeNsPerKiB
		sample := float64(elapsedNs) * 1024.0 / float64(rawBytes)
		if prior > 0 && sample > prior*5.0 {
			return
		}
	}
	cal.ObserveEncode(id, rawBytes, elapsedNs)
}

func makeCalibratedColumnarCandidateObservation(id compresspolicy.CandidateID, rawLen, storedLen int, probeFailed bool, cal *compresspolicy.Calibrator) compresspolicy.CandidateObservation {
	var encNs, decNs int64 = 1, 1
	if rawLen > 0 {
		encRate, decRate := cal.EffectiveCosts(id, int64(rawLen))
		if encRate <= 0 {
			encRate = 15
		}
		if decRate <= 0 {
			decRate = 15
		}
		encNs = int64(math.Ceil(float64(rawLen) * encRate / 1024.0))
		decNs = int64(math.Ceil(float64(rawLen) * decRate / 1024.0))
		if encNs < 1 {
			encNs = 1
		}
		if decNs < 1 {
			decNs = 1
		}
	}
	return compresspolicy.CandidateObservation{
		ID:                 id,
		RawBytes:           int64(rawLen),
		StoredPayloadBytes: int64(storedLen),
		EncodeNs:           encNs,
		DecodeNs:           decNs,
		SampleCount:        1,
		ProbeFailed:        probeFailed,
	}
}

func setRawFallbackReason(summary *AutoCodecDecision, anyCompressedMetSavings bool) {
	if summary.FallbackReason != "" {
		return
	}
	if anyCompressedMetSavings {
		summary.FallbackReason = "raw_cost_win"
	} else {
		summary.FallbackReason = "below_min_savings"
	}
	summary.Counters.SkipReason = summary.FallbackReason
}

func columnarCandidateToCompression(id compresspolicy.CandidateID) Compression {
	if id.IsRaw() {
		return CompressionNone
	}
	switch id.Codec {
	case valuelog.BlockCodecMinLZ:
		return CompressionMinLZ
	case valuelog.BlockCodecZSTD, valuelog.BlockCodecZSTDByteSplit4:
		return CompressionZSTD
	default:
		return CompressionNone
	}
}

func encodeAutoBlockWithClassAndDecision(dst, raw []byte, opts AutoCodecOptions, class compresspolicy.ColumnarBlockClass, stats *autoCodecEncodeStats) (Compression, []byte, AutoCodecDecision, error) {
	return encodeAutoBlockWithClassLogicalSizeAndDecision(dst, raw, opts, class, 0, stats)
}

func encodeAutoBlockWithClassLogicalSizeAndDecision(dst, raw []byte, opts AutoCodecOptions, class compresspolicy.ColumnarBlockClass, logicalSize int, stats *autoCodecEncodeStats) (Compression, []byte, AutoCodecDecision, error) {
	codec, out, dec, _, err := encodeAutoBlockWithClassLogicalSizeLevelAndDecision(dst, raw, opts, class, logicalSize, stats)
	return codec, out, dec, err
}

func parseZSTDLevelFromCandidateName(name string, fallback compresspolicy.ZSTDLevelHint) compresspolicy.ZSTDLevelHint {
	switch name {
	case "zstd_fastest":
		return compresspolicy.ZSTDLevelFastest
	case "zstd_default":
		return compresspolicy.ZSTDLevelDefault
	case "zstd_better":
		return compresspolicy.ZSTDLevelBetter
	default:
		return fallback
	}
}

func eligibleZSTDLevelsForStream(dst *[3]compresspolicy.ZSTDLevelHint, intent compresspolicy.Intent, rawLen int, spec compresspolicy.ColumnarCodecSpec) ([]compresspolicy.ZSTDLevelHint, bool) {
	var descBuf [compresspolicy.MaxRegisteredCodecs]compresspolicy.CodecDescriptor
	n := compresspolicy.EligibleCodecsForStream(compresspolicy.StreamColumn, int64(rawLen), compresspolicy.StreamCapabilities{}, descBuf[:])
	count := 0
	minlzEligible := false
	for i := 0; i < n; i++ {
		d := descBuf[i]
		if d.ID.CodecSlot != 0 {
			continue
		}
		if d.ID.Codec == valuelog.BlockCodecMinLZ {
			minlzEligible = true
			continue
		}
		if d.ID.Codec != valuelog.BlockCodecZSTD || d.ID.IsDict {
			continue
		}
		if compresspolicy.IsCandidateLegalForStream(intent, compresspolicy.StreamColumn, d.ID, int64(rawLen), false) != compresspolicy.CandidateExcludeNone {
			continue
		}
		// Keep level probing bounded to policy-relevant levels so fast/balanced
		// profiles don't burn heavier ZSTD CPU unless the policy enables it.
		if d.ID.ZSTDLevel == compresspolicy.ZSTDLevelBetter && spec.ZSTDLevel != compresspolicy.ZSTDLevelBetter {
			continue
		}
		if d.ID.ZSTDLevel == compresspolicy.ZSTDLevelDefault && spec.ZSTDLevel == compresspolicy.ZSTDLevelFastest {
			continue
		}
		if count < len(dst) {
			dst[count] = d.ID.ZSTDLevel
			count++
		}
	}
	return dst[:count], minlzEligible
}

func isValidPositiveFloat(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0) && v > 0
}

// autoCodecEffectiveMaxReadAmpFactor computes the effective read-amplification
// ceiling matching compresspolicy.CompeteCandidatesWithProfile for
// (intent, role, lim). Explicit Intent.ObjectiveOverrides.MaxReadAmpFactor
// (already folded into objSpec.MaxReadAmpFactor by ResolveBalanceObjective)
// takes highest precedence, followed by an explicit caller
// CompetitionLimits.MaxReadAmpFactor, then the semantic BalanceObjectiveSpec
// resolved for (intent, role) (e.g. 8.0 for SectionRoleFullDictionary under
// GoalBalanced/GoalAuto -> BalanceReadHeavyFullSection, vs 4.0 for
// BalanceFastestPreferSpeed / BalanceReadLatency / BalanceBalanced).
func autoCodecEffectiveMaxReadAmpFactor(
	intent compresspolicy.Intent,
	balProfile compresspolicy.BalanceProfile,
	objSpec compresspolicy.BalanceObjectiveSpec,
	lim compresspolicy.CompetitionLimits,
) float64 {
	if isValidPositiveFloat(intent.ObjectiveOverrides.MaxReadAmpFactor) {
		return objSpec.MaxReadAmpFactor
	}
	if isValidPositiveFloat(lim.MaxReadAmpFactor) {
		return lim.MaxReadAmpFactor
	}
	// Preserve hot L0 ingest's 4.0 read-amp ceiling for ephemeral L0 large
	// dictionaries unless the caller explicitly pinned a BalanceProfile or
	// MaxReadAmpFactor, while keeping BalanceReadHeavyFullSection (8.0) for
	// L1 / ColdCompact.
	if intent.Tier == compresspolicy.TierGen0ColumnL0 &&
		intent.BalanceProfile == compresspolicy.BalanceAuto &&
		(intent.Goal == compresspolicy.GoalBalanced || intent.Goal == compresspolicy.GoalAuto) {
		return compresspolicy.DefaultMaxHotReadAmpFactor
	}
	if isValidPositiveFloat(objSpec.MaxReadAmpFactor) {
		return objSpec.MaxReadAmpFactor
	}
	if competitionObjectiveForBalanceProfile(balProfile) == compresspolicy.ObjectiveNetBytesCold {
		return compresspolicy.DefaultMaxColdReadAmpFactor
	}
	return compresspolicy.DefaultMaxHotReadAmpFactor
}

// allowOverMinLZCapDictZSTDReadAmp reports whether a >8 MiB dictionary payload
// (where MinLZ is physically unavailable because minlz.MaxEncodedLen(rawLen) < 0)
// should lift the implicit large-dictionary read-amp ceiling to
// DefaultMaxColdReadAmpFactor so Raw vs ZSTD can compete instead of falling
// back to uncompressed CompressionNone.
//
// Fail-closed invariants:
//   - Only applies when minlz.MaxEncodedLen(rawLen) < 0 (MinLZ physically unavailable).
//   - Never overrides an explicit caller intent.ObjectiveOverrides.MaxReadAmpFactor
//     or an explicit lim.MaxReadAmpFactor below DefaultLargeDictReadAmpFactor.
//   - Never lifts explicit latency/speed/disabled balance profiles
//     (BalanceReadLatency, BalanceFastestPreferSpeed, BalanceOff).
func allowOverMinLZCapDictZSTDReadAmp(
	rawLen int,
	intent compresspolicy.Intent,
	balProfile compresspolicy.BalanceProfile,
	lim compresspolicy.CompetitionLimits,
) bool {
	if rawLen <= minlz.MaxBlockSize || minlz.MaxEncodedLen(rawLen) >= 0 {
		return false
	}
	if isValidPositiveFloat(intent.ObjectiveOverrides.MaxReadAmpFactor) {
		return false
	}
	if isValidPositiveFloat(lim.MaxReadAmpFactor) && lim.MaxReadAmpFactor < compresspolicy.DefaultLargeDictReadAmpFactor {
		return false
	}
	// Preserve hot L0 ingest's 4.0 read-amp ceiling for ephemeral L0 >8 MiB
	// dictionaries unless the caller explicitly pinned a BalanceProfile or
	// MaxReadAmpFactor.
	if intent.Tier == compresspolicy.TierGen0ColumnL0 &&
		intent.BalanceProfile == compresspolicy.BalanceAuto &&
		(intent.Goal == compresspolicy.GoalBalanced || intent.Goal == compresspolicy.GoalAuto) {
		return false
	}
	switch balProfile {
	case compresspolicy.BalanceAuto,
		compresspolicy.BalanceBalanced,
		compresspolicy.BalanceBalancedPreferFast,
		compresspolicy.BalanceReadHeavyFullSection,
		compresspolicy.BalanceBestCompressionBoundedSlow:
		return true
	default:
		return false
	}
}

func competitionObjectiveForBalanceProfile(prof compresspolicy.BalanceProfile) compresspolicy.CompetitionObjective {
	switch prof {
	case compresspolicy.BalanceFastestPreferSpeed, compresspolicy.BalanceReadLatency:
		return compresspolicy.ObjectiveThroughputHot
	case compresspolicy.BalanceBestCompressionBoundedSlow, compresspolicy.BalanceReadHeavyFullSection:
		return compresspolicy.ObjectiveNetBytesCold
	case compresspolicy.BalanceBalanced, compresspolicy.BalanceBalancedPreferFast:
		return compresspolicy.ObjectiveBalanced
	default:
		return compresspolicy.ObjectiveAuto
	}
}

func encodeAutoBlockWithClassLogicalSizeLevelAndDecision(dst, raw []byte, opts AutoCodecOptions, class compresspolicy.ColumnarBlockClass, logicalSize int, stats *autoCodecEncodeStats) (Compression, []byte, AutoCodecDecision, compresspolicy.ZSTDLevelHint, error) {
	return encodeAutoBlockWithClassLogicalSizeRowCountLevelAndDecision(dst, raw, opts, class, logicalSize, 0, stats)
}

func encodeAutoBlockWithClassLogicalSizeRowCountLevelAndDecision(dst, raw []byte, opts AutoCodecOptions, class compresspolicy.ColumnarBlockClass, logicalSize, rowCount int, stats *autoCodecEncodeStats) (Compression, []byte, AutoCodecDecision, compresspolicy.ZSTDLevelHint, error) {
	classSize := len(raw)
	if logicalSize > classSize {
		classSize = logicalSize
	}
	cfg, err := normalizeAutoCodecOptionsForBlockClass(opts, classSize, class)
	if err != nil {
		return CompressionNone, nil, AutoCodecDecision{}, 0, err
	}
	intent, balProfile, objSpec, err := resolveAutoCodecBalanceObjective(opts, class)
	if err != nil {
		return CompressionNone, nil, AutoCodecDecision{}, 0, err
	}
	compObj := competitionObjectiveForBalanceProfile(balProfile)
	dataClass := compresspolicy.ColumnarDataClassForBlock(class, classSize)
	if slicesOverlap(dst, raw) {
		dst = nil
	}

	spec := cfg.spec
	cal := intent.Calibrator
	if cal == nil || intent.CalibrationMode == compresspolicy.CalibrationDeterministicPriors {
		cal = nil
		intent.CalibrationMode = compresspolicy.CalibrationDeterministicPriors
	}
	// Fast path: GoalOff or tiny payloads remain Raw without touching any compressor.
	if !spec.Enabled {
		dec := autoCodecResultToDecision(intent, dataClass, 1, CompressionNone, 0, "policy_disabled")
		return CompressionNone, append(dst[:0], raw...), dec, 0, nil
	}
	if len(raw) < spec.MinCompressBytes {
		dec := autoCodecResultToDecision(intent, dataClass, 1, CompressionNone, 0, "below_min_compress_bytes")
		return CompressionNone, append(dst[:0], raw...), dec, 0, nil
	}

	role := compresspolicy.SectionRoleDataGranule
	if class == compresspolicy.ColumnarBlockDictionary {
		role = compresspolicy.SectionRoleFullDictionary
	}
	lim := compresspolicy.CompetitionLimits{
		MinCompressibilitySave: spec.MinSavingsRatio,
	}
	zstdLegal := spec.AllowZSTD &&
		compresspolicy.IsCandidateLegalForStream(
			intent,
			compresspolicy.StreamColumn,
			compresspolicy.CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: spec.ZSTDLevel},
			int64(len(raw)),
			false,
		) == compresspolicy.CandidateExcludeNone
	if opts.ZSTDExtraSavingsRatio > 0 && zstdLegal && !isValidPositiveFloat(intent.ObjectiveOverrides.MaxReadAmpFactor) {
		// An explicit caller ZSTDExtraSavingsRatio opts into controlling the
		// MinLZ-vs-ZSTD margin directly unless the caller also pinned an
		// explicit MaxReadAmpFactor ceiling.
		lim.MaxReadAmpFactor = compresspolicy.DefaultMaxColdReadAmpFactor
	}
	if class == compresspolicy.ColumnarBlockDictionary && zstdLegal &&
		allowOverMinLZCapDictZSTDReadAmp(len(raw), intent, balProfile, lim) &&
		lim.MaxReadAmpFactor < compresspolicy.DefaultMaxColdReadAmpFactor {
		// MinLZ is physically unavailable above minlz.MaxBlockSize (8 MiB), so
		// the only remaining choices are Raw vs ZSTD. Lift the implicit 4.0
		// read-amp ceiling to DefaultMaxColdReadAmpFactor unless the caller
		// pinned an explicit MaxReadAmpFactor or selected a latency/speed profile.
		lim.MaxReadAmpFactor = compresspolicy.DefaultMaxColdReadAmpFactor
	}
	effMaxReadAmp := autoCodecEffectiveMaxReadAmpFactor(intent, balProfile, objSpec, lim)
	zstdReadAmpRejected := dataClass == compresspolicy.ColumnarClassLargeDictionary &&
		classSize >= compresspolicy.DefaultColumnarBalancedLargeBlockBytes &&
		compresspolicy.DefaultLargeDictReadAmpFactor > effMaxReadAmp
	zstdEligible := zstdLegal && !zstdReadAmpRejected

	var zstdLevelBuf [3]compresspolicy.ZSTDLevelHint
	zstdLevels, _ := eligibleZSTDLevelsForStream(&zstdLevelBuf, intent, len(raw), spec)
	if len(zstdLevels) == 0 && zstdEligible {
		zstdLevelBuf[0] = spec.ZSTDLevel
		zstdLevels = zstdLevelBuf[:1]
	}

	// Try MinLZ first when the block fits within minlz.MaxBlockSize.
	// Use typedColumnMinLZEncodeLevel (64 KiB SIMD crossover) on the primary
	// block path rather than switching to LevelBalancedSIMD under balanced
	// goals, which can emit slightly larger frames than LevelFastestSIMD on
	// noisy byte-split floats and break size monotonicity across goals.
	// (typedColumnMinLZEncodeLevelForObjective is used for the 4 KiB >8 MiB
	// fallback probe.)
	minlzNeed := minlz.MaxEncodedLen(len(raw))
	if minlzNeed >= 0 {
		var minlzBuf []byte
		if cap(dst) < minlzNeed {
			minlzBuf = make([]byte, minlzNeed)
		} else {
			minlzBuf = dst[:minlzNeed]
		}
		if stats != nil {
			stats.minlzTrials++
		}
		minlzStart := time.Now()
		minlzOut, err := minlz.Encode(minlzBuf, raw, typedColumnMinLZEncodeLevel(len(raw)))
		minlzElapsed := time.Since(minlzStart).Nanoseconds()
		if err != nil && !errors.Is(err, minlz.ErrTooLarge) {
			return CompressionNone, nil, AutoCodecDecision{}, 0, fmt.Errorf("typedcolumn: autocodec minlz encode: %w", err)
		}
		if err == nil {
			observeColumnarEncodeBounded(cal, compresspolicy.CandidateID{Codec: valuelog.BlockCodecMinLZ}, int64(len(raw)), minlzElapsed)
			minlzLen := len(minlzOut)
			minlzMeetsMinSavings := autoCodecMeetsSavings(minlzLen, len(raw), spec.MinSavingsRatio)

			// Incompressible fast-reject: if MinLZ cannot shrink raw at all, skip
			// full ZSTD unless policy enables a 4 KiB density ZSTD probe.
			if minlzLen >= len(raw) {
				if !zstdEligible || !spec.ProbeZSTDOnMinLZReject {
					eligible := 2
					if zstdEligible {
						eligible = 2 + len(zstdLevels)
					}
					dec := autoCodecResultToDecision(intent, incompressibleObservedClass(dataClass), eligible, CompressionNone, 0, "incompressible")
					return CompressionNone, append(minlzBuf[:0], raw...), dec, 0, nil
				}
				c, out, dec, pErr := encodeAutoBlockZSTDProbeWithDecision(minlzBuf, raw, intent, class, dataClass, opts, cfg, lim, stats)
				lvl := compresspolicy.ZSTDLevelHint(0)
				if c == CompressionZSTD {
					lvl = parseZSTDLevelFromCandidateName(dec.ActualCodec, spec.ZSTDLevel)
				}
				return c, out, dec, lvl, pErr
			}

			// Filter ZSTD levels via best_so_far early-exit before running any
			// sample probe or ZSTD encoder when rowCount > 0 and no explicit
			// caller ZSTDExtraSavingsRatio override is set.
			activeZSTDLevels := zstdLevels
			if zstdEligible && rowCount > 0 && opts.ZSTDExtraSavingsRatio <= 0 {
				bestStoredBytes := len(raw)
				if minlzLen < bestStoredBytes {
					bestStoredBytes = minlzLen
				}
				var keptBuf [3]compresspolicy.ZSTDLevelHint
				kept := keptBuf[:0]
				for _, lvl := range zstdLevels {
					cand := autoCodecCandidateID(CompressionZSTD, lvl)
					if skip, _ := compresspolicy.ShouldSkipExpensiveColumnarTrial(
						intent.Goal,
						compObj,
						int64(len(raw)),
						int64(bestStoredBytes),
						int64(rowCount),
						cand,
					); skip {
						continue
					}
					kept = append(kept, lvl)
				}
				activeZSTDLevels = kept
			}

			// MinLZ-only, read-amp-rejected, or early-exit-skipped goal (e.g.
			// GoalReadLatency, GoalWriteSpeed@L0, balanced L1 large dictionary,
			// or best_so_far already below early-exit threshold): skip ZSTD
			// trial completely without allocating probeScratch or ZSTD encoders.
			if !zstdEligible || len(activeZSTDLevels) == 0 {
				if !minlzMeetsMinSavings {
					dec := autoCodecResultToDecision(intent, dataClass, 2, CompressionNone, 0, "below_min_savings")
					return CompressionNone, append(minlzBuf[:0], raw...), dec, 0, nil
				}
				cands := [2]compresspolicy.CandidateObservation{
					makeCalibratedColumnarCandidateObservation(compresspolicy.CandidateID{Codec: valuelog.BlockCodecNone}, len(raw), len(raw), false, cal),
					makeCalibratedColumnarCandidateObservation(compresspolicy.CandidateID{Codec: valuelog.BlockCodecMinLZ}, len(raw), minlzLen, false, cal),
				}
				res, summary, cErr := competeColumnarWithProfile(intent, role, classSize, dataClass, lim, cands[:])
				if cErr != nil {
					return CompressionNone, nil, AutoCodecDecision{}, 0, cErr
				}
				if columnarCandidateToCompression(res.Winner) == CompressionMinLZ {
					return CompressionMinLZ, minlzOut, summary, 0, nil
				}
				setRawFallbackReason(&summary, minlzMeetsMinSavings)
				summary.ActualCodec = "raw"
				summary.Counters.WinnerCodec = "raw"
				return CompressionNone, append(minlzBuf[:0], raw...), summary, 0, nil
			}

			// Multi-level ZSTD competition using bounded 16 KiB deterministic
			// strided/prefix micro-probing for large blocks (> 16 KiB) or direct
			// encode for small blocks (<= 16 KiB). Compare MinLZ and ZSTD on
			// the EXACT same probeInput bytes (apples-to-apples, zero frame-size
			// bias) and feed bounded measured EncodeNs into CP1's Calibrator.
			useSampleProbe := len(raw) > autoCodecMicroProbeBytes && opts.ZSTDExtraSavingsRatio <= 0 &&
				!(class == compresspolicy.ColumnarBlockDictionary && spec.ProbeZSTDOnMinLZReject)
			var probeScratch *[]byte
			probeInput := raw
			probeMinlzLen := minlzLen
			if useSampleProbe {
				probeScratch = getAutoCodecScratch(autoCodecMicroProbeBytes)
				probeInput = fillAutoCodecProbeSample(*probeScratch, raw)
				*probeScratch = probeInput
				if pNeed := minlz.MaxEncodedLen(len(probeInput)); pNeed >= 0 {
					pScratch := getAutoCodecScratch(pNeed)
					if pOut, pErr := minlz.Encode((*pScratch)[:pNeed], probeInput, typedColumnMinLZEncodeLevel(len(probeInput))); pErr == nil {
						probeMinlzLen = int((int64(len(pOut))*int64(len(raw)) + int64(len(probeInput)/2)) / int64(len(probeInput)))
						if probeMinlzLen <= 0 {
							probeMinlzLen = 1
						}
					}
					putAutoCodecScratch(pScratch)
				}
			}

			var candBuf [6]compresspolicy.CandidateObservation
			cands := candBuf[:0]
			cands = append(cands, makeCalibratedColumnarCandidateObservation(compresspolicy.CandidateID{Codec: valuelog.BlockCodecNone}, len(raw), len(raw), false, cal))
			cands = append(cands, makeCalibratedColumnarCandidateObservation(compresspolicy.CandidateID{Codec: valuelog.BlockCodecMinLZ}, len(raw), probeMinlzLen, !minlzMeetsMinSavings, cal))

			anyZSTDMeetsSavings := false
			var fullEncodedZSTD map[compresspolicy.ZSTDLevelHint]*[]byte
			scratchCap := minlzLen
			if useSampleProbe {
				scratchCap = len(probeInput)
			}
			for _, lvl := range activeZSTDLevels {
				zstdEnc, zErr := getZstdEncoderForLevel(lvl)
				if zErr != nil {
					if probeScratch != nil {
						putAutoCodecScratch(probeScratch)
					}
					for _, s := range fullEncodedZSTD {
						putAutoCodecScratch(s)
					}
					return CompressionNone, nil, AutoCodecDecision{}, 0, fmt.Errorf("typedcolumn: autocodec zstd encoder (%s): %w", lvl, zErr)
				}
				scratch := getAutoCodecScratch(scratchCap)
				if stats != nil {
					if useSampleProbe {
						stats.zstdProbes++
					} else {
						stats.zstdTrials++
					}
				}
				zStart := time.Now()
				zOut := zstdEnc.EncodeAll(probeInput, (*scratch)[:0])
				zElapsed := time.Since(zStart).Nanoseconds()
				*scratch = zOut
				putZstdEncoderForLevel(lvl, zstdEnc)

				id := compresspolicy.CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: lvl}
				observeColumnarEncodeBounded(cal, id, int64(len(probeInput)), zElapsed)

				projectedLen := len(zOut)
				if useSampleProbe && len(probeInput) > 0 {
					projectedLen = int((int64(len(zOut))*int64(len(raw)) + int64(len(probeInput)/2)) / int64(len(probeInput)))
					if projectedLen <= 0 {
						projectedLen = 1
					}
				}
				meetsSavings := autoCodecMeetsSavings(projectedLen, len(raw), spec.MinSavingsRatio)
				probeFailed := !meetsSavings
				if opts.ZSTDExtraSavingsRatio > 0 && minlzMeetsMinSavings {
					minlzRatio := float64(minlzLen) / float64(len(raw))
					zstdRatio := float64(projectedLen) / float64(len(raw))
					if projectedLen >= minlzLen || compresspolicy.ShouldPreferMinLZOverZSTD(spec.ZSTDMinExtraSave, minlzRatio, zstdRatio) {
						probeFailed = true
					}
				}
				if !probeFailed && meetsSavings {
					anyZSTDMeetsSavings = true
				}
				cands = append(cands, makeCalibratedColumnarCandidateObservation(id, len(raw), projectedLen, probeFailed, cal))
				if !useSampleProbe {
					if fullEncodedZSTD == nil {
						fullEncodedZSTD = make(map[compresspolicy.ZSTDLevelHint]*[]byte, len(activeZSTDLevels))
					}
					fullEncodedZSTD[lvl] = scratch
				} else {
					putAutoCodecScratch(scratch)
				}
			}
			if probeScratch != nil {
				putAutoCodecScratch(probeScratch)
			}

			if !minlzMeetsMinSavings && !anyZSTDMeetsSavings {
				for _, s := range fullEncodedZSTD {
					putAutoCodecScratch(s)
				}
				dec := autoCodecResultToDecision(intent, dataClass, len(cands), CompressionNone, 0, "below_min_savings")
				return CompressionNone, append(minlzBuf[:0], raw...), dec, 0, nil
			}

			res, summary, cErr := competeColumnarWithProfile(intent, role, classSize, dataClass, lim, cands)
			if cErr != nil {
				for _, s := range fullEncodedZSTD {
					putAutoCodecScratch(s)
				}
				return CompressionNone, nil, AutoCodecDecision{}, 0, cErr
			}

			winnerID := res.Winner
			winner := columnarCandidateToCompression(winnerID)
			if opts.ZSTDExtraSavingsRatio > 0 && zstdLegal && winner != CompressionZSTD {
				var zOnlyBuf [4]compresspolicy.CandidateObservation
				zOnly := zOnlyBuf[:0]
				for _, c := range cands[2:] {
					if !c.ProbeFailed && c.ID.Codec == valuelog.BlockCodecZSTD {
						zOnly = append(zOnly, c)
					}
				}
				if len(zOnly) >= 1 {
					zRes, zSummary, zErr := competeColumnarWithProfile(intent, role, classSize, dataClass, lim, zOnly)
					if zErr != nil {
						for _, s := range fullEncodedZSTD {
							putAutoCodecScratch(s)
						}
						return CompressionNone, nil, AutoCodecDecision{}, 0, zErr
					}
					if zRes.WinnerIndex >= 0 && columnarCandidateToCompression(zRes.Winner) == CompressionZSTD {
						winnerID = zRes.Winner
						winner = CompressionZSTD
						summary = zSummary
						summary.FallbackReason = ""
						summary.Counters.SkipReason = "none"
					}
				}
			}

			switch winner {
			case CompressionZSTD:
				winLevel := winnerID.ZSTDLevel
				if !useSampleProbe {
					buf := fullEncodedZSTD[winLevel]
					out := append(minlzBuf[:0], (*buf)...)
					for _, s := range fullEncodedZSTD {
						putAutoCodecScratch(s)
					}
					winName := winnerID.Name()
					summary.ActualCodec = winName
					summary.Counters.WinnerCodec = winName
					return CompressionZSTD, out, summary, winLevel, nil
				}
				// Full-encode the winning ZSTD level and verify against exact full-block size.
				zstdEnc, zErr := getZstdEncoderForLevel(winLevel)
				if zErr != nil {
					return CompressionNone, nil, AutoCodecDecision{}, 0, fmt.Errorf("typedcolumn: autocodec zstd encoder (%s): %w", winLevel, zErr)
				}
				scratch := getAutoCodecScratch(minlzLen)
				if stats != nil {
					stats.zstdTrials++
				}
				zStart := time.Now()
				zOut := zstdEnc.EncodeAll(raw, (*scratch)[:0])
				zElapsed := time.Since(zStart).Nanoseconds()
				*scratch = zOut
				putZstdEncoderForLevel(winLevel, zstdEnc)
				observeColumnarEncodeBounded(cal, winnerID, int64(len(raw)), zElapsed)

				zMeets := autoCodecMeetsSavings(len(zOut), len(raw), spec.MinSavingsRatio)
				exactCands := [3]compresspolicy.CandidateObservation{
					makeCalibratedColumnarCandidateObservation(compresspolicy.CandidateID{Codec: valuelog.BlockCodecNone}, len(raw), len(raw), false, cal),
					makeCalibratedColumnarCandidateObservation(compresspolicy.CandidateID{Codec: valuelog.BlockCodecMinLZ}, len(raw), minlzLen, !minlzMeetsMinSavings, cal),
					makeCalibratedColumnarCandidateObservation(winnerID, len(raw), len(zOut), !zMeets, cal),
				}
				exactRes, exactSummary, eErr := competeColumnarWithProfile(intent, role, classSize, dataClass, lim, exactCands[:])
				if eErr != nil {
					putAutoCodecScratch(scratch)
					return CompressionNone, nil, AutoCodecDecision{}, 0, eErr
				}
				exactWinner := columnarCandidateToCompression(exactRes.Winner)
				if exactWinner == CompressionZSTD && zMeets {
					out := append(minlzBuf[:0], zOut...)
					putAutoCodecScratch(scratch)
					winName := exactRes.Winner.Name()
					exactSummary.ActualCodec = winName
					exactSummary.Counters.WinnerCodec = winName
					return CompressionZSTD, out, exactSummary, exactRes.Winner.ZSTDLevel, nil
				}
				putAutoCodecScratch(scratch)
				if exactWinner == CompressionMinLZ && minlzMeetsMinSavings {
					exactSummary.ActualCodec = "minlz"
					exactSummary.Counters.WinnerCodec = "minlz"
					return CompressionMinLZ, minlzOut, exactSummary, 0, nil
				}
				exactSummary.ActualCodec = "raw"
				exactSummary.Counters.WinnerCodec = "raw"
				setRawFallbackReason(&exactSummary, minlzMeetsMinSavings || zMeets)
				return CompressionNone, append(minlzBuf[:0], raw...), exactSummary, 0, nil

			case CompressionMinLZ:
				for _, s := range fullEncodedZSTD {
					putAutoCodecScratch(s)
				}
				summary.ActualCodec = "minlz"
				summary.Counters.WinnerCodec = "minlz"
				return CompressionMinLZ, minlzOut, summary, 0, nil

			default:
				for _, s := range fullEncodedZSTD {
					putAutoCodecScratch(s)
				}
				if useSampleProbe && minlzMeetsMinSavings {
					// If the bounded 16 KiB micro-probe under-estimated full-block
					// compressibility (e.g. wide-vocabulary dictionaries whose
					// matches span beyond 4 KiB segments), re-evaluate Raw vs the
					// already-computed exact full-block MinLZ payload so a noisy
					// sample never discards a verified full-block MinLZ win.
					exactCands := [2]compresspolicy.CandidateObservation{
						makeCalibratedColumnarCandidateObservation(compresspolicy.CandidateID{Codec: valuelog.BlockCodecNone}, len(raw), len(raw), false, cal),
						makeCalibratedColumnarCandidateObservation(compresspolicy.CandidateID{Codec: valuelog.BlockCodecMinLZ}, len(raw), minlzLen, false, cal),
					}
					exactRes, exactSummary, eErr := competeColumnarWithProfile(intent, role, classSize, dataClass, lim, exactCands[:])
					if eErr != nil {
						return CompressionNone, nil, AutoCodecDecision{}, 0, eErr
					}
					if columnarCandidateToCompression(exactRes.Winner) == CompressionMinLZ {
						exactSummary.ActualCodec = "minlz"
						exactSummary.Counters.WinnerCodec = "minlz"
						return CompressionMinLZ, minlzOut, exactSummary, 0, nil
					}
					summary = exactSummary
				}
				summary.ActualCodec = "raw"
				summary.Counters.WinnerCodec = "raw"
				setRawFallbackReason(&summary, minlzMeetsMinSavings || anyZSTDMeetsSavings)
				return CompressionNone, append(minlzBuf[:0], raw...), summary, 0, nil
			}
		}
	}

	// Blocks exceeding minlz.MaxBlockSize (8 MiB): honor MinLZ-only /
	// ZSTD-disallowed goals and read-amp ceilings by staying Raw instead of
	// running a wasted ZSTD encode.
	if !zstdEligible {
		fallback := "block_exceeds_minlz_limit"
		if zstdLegal && zstdReadAmpRejected {
			fallback = "read_amp_ceiling"
		}
		dec := autoCodecResultToDecision(intent, dataClass, 1, CompressionNone, 0, fallback)
		return CompressionNone, append(dst[:0], raw...), dec, 0, nil
	}

	// Fallback for blocks exceeding minlz.MaxBlockSize (8 MiB): probe a 4 KiB
	// sample before running full ZSTD so huge incompressible blocks fast-reject.
	if !spec.ProbeZSTDOnMinLZReject {
		sampleLen := len(raw)
		if sampleLen > autoCodecDensitySampleBytes {
			sampleLen = autoCodecDensitySampleBytes
		}
		sample := raw[:sampleLen]
		sampleNeed := minlz.MaxEncodedLen(sampleLen)
		minlzRejected := false
		if sampleNeed >= 0 {
			scratch := getAutoCodecScratch(sampleNeed)
			sampleBuf := (*scratch)[:sampleNeed]
			if stats != nil {
				stats.minlzTrials++
			}
			sampleOut, err := minlz.Encode(sampleBuf, sample, typedColumnMinLZEncodeLevelForObjective(len(sample), objSpec))
			putAutoCodecScratch(scratch)
			if err != nil && !errors.Is(err, minlz.ErrTooLarge) {
				return CompressionNone, nil, AutoCodecDecision{}, 0, fmt.Errorf("typedcolumn: autocodec minlz probe: %w", err)
			}
			minlzRejected = err != nil || len(sampleOut) >= sampleLen
		}
		if minlzRejected && (class != compresspolicy.ColumnarBlockDictionary || len(raw) <= sampleLen) {
			dec := autoCodecResultToDecision(intent, incompressibleObservedClass(dataClass), 2, CompressionNone, 0, "incompressible")
			return CompressionNone, append(dst[:0], raw...), dec, 0, nil
		}
		trialLevel := spec.ZSTDLevel
		zstdEnc, err := getZstdEncoderForLevel(trialLevel)
		if err != nil {
			return CompressionNone, nil, AutoCodecDecision{}, 0, fmt.Errorf("typedcolumn: autocodec zstd encoder: %w", err)
		}
		if minlzRejected {
			// On >8 MiB dictionaries, a noisy leading 4 KiB prefix can mask a
			// compressible remainder. Run a bounded multi-offset ZSTD probe
			// before fast-rejecting to raw.
			maxOff := len(raw) - sampleLen
			offsets := [3]int{maxOff / 4, maxOff / 2, (maxOff * 3) / 4}
			var probeDst []byte
			compressible := false
			prevOff := 0
			for _, off := range offsets {
				if off <= prevOff || off > maxOff {
					continue
				}
				prevOff = off
				if stats != nil {
					stats.zstdProbes++
				}
				probeDst = zstdEnc.EncodeAll(raw[off:off+sampleLen], probeDst[:0])
				if len(probeDst) < sampleLen {
					compressible = true
					break
				}
			}
			if !compressible {
				putZstdEncoderForLevel(trialLevel, zstdEnc)
				dec := autoCodecResultToDecision(intent, incompressibleObservedClass(dataClass), 2, CompressionNone, 0, "incompressible")
				return CompressionNone, append(dst[:0], raw...), dec, 0, nil
			}
		}
		if stats != nil {
			stats.zstdTrials++
		}
		zStart := time.Now()
		zstdOut := zstdEnc.EncodeAll(raw, dst[:0])
		observeColumnarEncodeBounded(cal, compresspolicy.CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: trialLevel}, int64(len(raw)), time.Since(zStart).Nanoseconds())
		putZstdEncoderForLevel(trialLevel, zstdEnc)
		c, out, dec, fErr := finalizeColumnarRawVsZSTD(raw, zstdOut, intent, dataClass, trialLevel, lim)
		if c != CompressionZSTD {
			trialLevel = 0
		}
		return c, out, dec, trialLevel, fErr
	}
	c, out, dec, pErr := encodeAutoBlockZSTDProbeWithDecision(dst, raw, intent, class, dataClass, opts, cfg, lim, stats)
	lvl := compresspolicy.ZSTDLevelHint(0)
	if c == CompressionZSTD {
		lvl = parseZSTDLevelFromCandidateName(dec.ActualCodec, spec.ZSTDLevel)
	}
	return c, out, dec, lvl, pErr
}

func finalizeColumnarRawVsZSTD(raw, zstdOut []byte, intent compresspolicy.Intent, dataClass compresspolicy.ColumnarDataClass, level compresspolicy.ZSTDLevelHint, lim compresspolicy.CompetitionLimits) (Compression, []byte, AutoCodecDecision, error) {
	cal := intent.Calibrator
	if cal == nil || intent.CalibrationMode == compresspolicy.CalibrationDeterministicPriors {
		cal = nil
		intent.CalibrationMode = compresspolicy.CalibrationDeterministicPriors
	}
	minSave := lim.MinCompressibilitySave
	if minSave <= 0 {
		minSave = compresspolicy.PromotionMinCompressibilitySave
	}
	role := compresspolicy.SectionRoleDataGranule
	if dataClass == compresspolicy.ColumnarClassLargeDictionary {
		role = compresspolicy.SectionRoleFullDictionary
	}
	balProfile, objSpec := compresspolicy.ResolveBalanceObjective(intent, role)
	if dataClass == compresspolicy.ColumnarClassLargeDictionary &&
		allowOverMinLZCapDictZSTDReadAmp(len(raw), intent, balProfile, lim) &&
		lim.MaxReadAmpFactor < compresspolicy.DefaultMaxColdReadAmpFactor {
		lim.MaxReadAmpFactor = compresspolicy.DefaultMaxColdReadAmpFactor
	}
	effMaxReadAmp := autoCodecEffectiveMaxReadAmpFactor(intent, balProfile, objSpec, lim)
	zstdEligible := dataClass != compresspolicy.ColumnarClassLargeDictionary ||
		len(raw) < compresspolicy.DefaultColumnarBalancedLargeBlockBytes ||
		compresspolicy.DefaultLargeDictReadAmpFactor <= effMaxReadAmp
	zstdMetSavings := autoCodecMeetsSavings(len(zstdOut), len(raw), minSave)
	if !zstdMetSavings && zstdEligible {
		dec := autoCodecResultToDecision(intent, dataClass, 2, CompressionNone, 0, "below_min_savings")
		return CompressionNone, append(zstdOut[:0], raw...), dec, nil
	}
	zID := compresspolicy.CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: level}
	cands := [2]compresspolicy.CandidateObservation{
		makeCalibratedColumnarCandidateObservation(compresspolicy.CandidateID{Codec: valuelog.BlockCodecNone}, len(raw), len(raw), false, cal),
		makeCalibratedColumnarCandidateObservation(zID, len(raw), len(zstdOut), !zstdMetSavings, cal),
	}
	res, summary, err := competeColumnarWithProfile(intent, role, len(raw), dataClass, lim, cands[:])
	if err != nil {
		return CompressionNone, nil, AutoCodecDecision{}, err
	}
	if columnarCandidateToCompression(res.Winner) == CompressionZSTD {
		winName := res.Winner.Name()
		summary.ActualCodec = winName
		summary.Counters.WinnerCodec = winName
		return CompressionZSTD, zstdOut, summary, nil
	}
	summary.ActualCodec = "raw"
	summary.Counters.WinnerCodec = "raw"
	setRawFallbackReason(&summary, zstdEligible && zstdMetSavings)
	return CompressionNone, append(zstdOut[:0], raw...), summary, nil
}

func encodeAutoBlockZSTDProbeWithDecision(dst, raw []byte, intent compresspolicy.Intent, class compresspolicy.ColumnarBlockClass, dataClass compresspolicy.ColumnarDataClass, opts AutoCodecOptions, cfg normalizedAutoCodecOptions, lim compresspolicy.CompetitionLimits, stats *autoCodecEncodeStats) (Compression, []byte, AutoCodecDecision, error) {
	cal := intent.Calibrator
	if cal == nil || intent.CalibrationMode == compresspolicy.CalibrationDeterministicPriors {
		cal = nil
		intent.CalibrationMode = compresspolicy.CalibrationDeterministicPriors
	}
	spec := cfg.spec
	trialLevel := spec.ZSTDLevel
	zstdEnc, err := getZstdEncoderForLevel(trialLevel)
	if err != nil {
		return CompressionNone, nil, AutoCodecDecision{}, fmt.Errorf("typedcolumn: autocodec zstd encoder: %w", err)
	}
	defer putZstdEncoderForLevel(trialLevel, zstdEnc)

	if len(raw) > autoCodecDensitySampleBytes {
		sampleLen := autoCodecDensitySampleBytes
		sample := raw[:sampleLen]
		scratch := getAutoCodecScratch(sampleLen)
		if stats != nil {
			stats.zstdProbes++
		}
		zStart := time.Now()
		probeOut := zstdEnc.EncodeAll(sample, (*scratch)[:0])
		observeColumnarEncodeBounded(cal, compresspolicy.CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: trialLevel}, int64(len(sample)), time.Since(zStart).Nanoseconds())
		*scratch = probeOut
		probeOK := autoCodecMeetsSavings(len(probeOut), len(sample), spec.MinSavingsRatio)
		if !probeOK && class == compresspolicy.ColumnarBlockDictionary && len(raw) > minlz.MaxBlockSize {
			// On >8 MiB dictionaries, a noisy leading 4 KiB prefix can mask a
			// compressible remainder under Density too; probe bounded interior
			// offsets before rejecting to raw.
			maxOff := len(raw) - sampleLen
			offsets := [3]int{maxOff / 4, maxOff / 2, (maxOff * 3) / 4}
			prevOff := 0
			for _, off := range offsets {
				if off <= prevOff || off > maxOff {
					continue
				}
				prevOff = off
				if stats != nil {
					stats.zstdProbes++
				}
				probeOut = zstdEnc.EncodeAll(raw[off:off+sampleLen], probeOut[:0])
				*scratch = probeOut
				if autoCodecMeetsSavings(len(probeOut), sampleLen, spec.MinSavingsRatio) {
					probeOK = true
					break
				}
			}
		}
		putAutoCodecScratch(scratch)
		if !probeOK {
			dec := autoCodecResultToDecision(intent, incompressibleObservedClass(dataClass), 2, CompressionNone, 0, "incompressible_probe")
			return CompressionNone, append(dst[:0], raw...), dec, nil
		}
	}

	if stats != nil {
		stats.zstdTrials++
	}
	zStart := time.Now()
	zstdOut := zstdEnc.EncodeAll(raw, dst[:0])
	observeColumnarEncodeBounded(cal, compresspolicy.CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: trialLevel}, int64(len(raw)), time.Since(zStart).Nanoseconds())
	return finalizeColumnarRawVsZSTD(raw, zstdOut, intent, dataClass, trialLevel, lim)
}

// DecodeAutoBlock decodes a block produced by EncodeAutoBlock into dst (reusing
// dst's backing array when sufficient and non-overlapping; if dst overlaps
// payload, a fresh output buffer is allocated so in-place aliases cannot
// corrupt decompression). It fails closed on unsupported codecs (accepting only
// CompressionNone, CompressionMinLZ, and CompressionZSTD), negative or
// oversized rawLen (> maxDecodeBytes), corrupt payloads, and decoded length
// mismatches. When maxDecodeBytes == 0, DefaultAutoCodecMaxDecodeBytes (64 MiB)
// is used.
func DecodeAutoBlock(dst []byte, codec Compression, rawLen int, payload []byte, maxDecodeBytes int) ([]byte, error) {
	if maxDecodeBytes < 0 {
		return nil, fmt.Errorf("typedcolumn: autocodec invalid max_decode_bytes=%d", maxDecodeBytes)
	}
	if maxDecodeBytes == 0 {
		maxDecodeBytes = DefaultAutoCodecMaxDecodeBytes
	}
	if rawLen < 0 {
		return nil, fmt.Errorf("typedcolumn: autocodec negative raw_len=%d", rawLen)
	}
	if rawLen > maxDecodeBytes {
		return nil, fmt.Errorf("typedcolumn: autocodec raw_len=%d exceeds max_decode_bytes=%d", rawLen, maxDecodeBytes)
	}
	if slicesOverlap(dst, payload) {
		dst = nil
	}

	switch codec {
	case CompressionNone:
		if len(payload) != rawLen {
			return nil, fmt.Errorf("typedcolumn: autocodec raw payload length=%d want=%d", len(payload), rawLen)
		}
		return append(dst[:0], payload...), nil

	case CompressionMinLZ:
		if len(payload) == 0 {
			return nil, errors.New("typedcolumn: autocodec empty minlz payload")
		}
		isMLZ, decodedLen, err := minlz.IsMinLZ(payload)
		if err != nil {
			return nil, fmt.Errorf("typedcolumn: autocodec minlz decoded length: %w", err)
		}
		if !isMLZ {
			return nil, errors.New("typedcolumn: autocodec payload is not valid minlz")
		}
		if decodedLen < 0 || decodedLen > maxDecodeBytes {
			return nil, fmt.Errorf("typedcolumn: autocodec minlz decoded length=%d exceeds max_decode_bytes=%d", decodedLen, maxDecodeBytes)
		}
		if decodedLen != rawLen {
			return nil, fmt.Errorf("typedcolumn: autocodec minlz decoded length=%d want=%d", decodedLen, rawLen)
		}
		if cap(dst) < decodedLen {
			dst = make([]byte, decodedLen)
		} else {
			dst = dst[:decodedLen]
		}
		out, err := minlz.Decode(dst, payload)
		if err != nil {
			return nil, fmt.Errorf("typedcolumn: autocodec minlz decode: %w", err)
		}
		if len(out) != rawLen {
			return nil, fmt.Errorf("typedcolumn: autocodec minlz decoded length=%d want=%d", len(out), rawLen)
		}
		return out, nil

	case CompressionZSTD:
		if len(payload) == 0 {
			return nil, errors.New("typedcolumn: autocodec empty zstd payload")
		}
		dec, pooled, err := getAutoCodecZstdDecoder(rawLen)
		if err != nil {
			return nil, fmt.Errorf("typedcolumn: autocodec zstd decoder: %w", err)
		}
		defer putAutoCodecZstdDecoder(dec, pooled)
		decodeDst := dst[:0]
		needCap := rawLen + zstdDecodeFastSlack
		if rawLen > math.MaxInt-zstdDecodeFastSlack {
			needCap = rawLen
		}
		if cap(decodeDst) >= needCap {
			decodeDst = decodeDst[:0:needCap]
		} else {
			decodeDst = make([]byte, 0, needCap)
		}
		out, err := dec.DecodeAll(payload, decodeDst)
		if err != nil {
			return nil, fmt.Errorf("typedcolumn: autocodec zstd decode: %w", err)
		}
		if len(out) != rawLen {
			return nil, fmt.Errorf("typedcolumn: autocodec zstd decoded length=%d want=%d", len(out), rawLen)
		}
		return out, nil

	default:
		return nil, fmt.Errorf("typedcolumn: autocodec unsupported compression %s", codec)
	}
}
