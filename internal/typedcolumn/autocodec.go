package typedcolumn

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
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

	autoCodecSpeedSkipZSTDRatio    = compresspolicy.DefaultColumnarSpeedSkipZSTDRatio
	autoCodecDensitySampleBytes    = 4 << 10
	autoCodecMaxPooledScratchBytes = 4 << 20
)

// AutoCodecOptions configures AutoCodec block admission thresholds. Zero-value
// fields fall back to policy/profile defaults.
type AutoCodecOptions struct {
	Profile               AutoCodecProfile
	Goal                  compresspolicy.CompressionGoal
	HasGoal               bool
	Tier                  compresspolicy.LifecycleTier
	MinCompressBytes      int
	MinSavingsRatio       float64
	ZSTDExtraSavingsRatio float64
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
	var intent compresspolicy.Intent
	if opts.HasGoal {
		if !opts.Goal.Valid() {
			return normalizedAutoCodecOptions{}, fmt.Errorf("typedcolumn: unsupported autocodec compression goal %d", opts.Goal)
		}
		intent = compresspolicy.Intent{
			Goal: opts.Goal,
			Tier: opts.Tier,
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
			return normalizedAutoCodecOptions{}, fmt.Errorf("typedcolumn: unsupported autocodec profile %d", opts.Profile)
		}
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

// autoCodecMinFastestZSTDBlockBytes is the minimum block size at which
// balanced/Auto L1 AutoCodec trials switch from ZSTDLevelDefault
// (doubleFastEncoder) to ZSTDLevelFastest (fastEncoder). On blocks >= 64 KiB
// (URLs, semi-compressible strings, high-cardinality ints/floats), fastEncoder
// is 1.1x-2.2x faster with 0-2.9% size delta. Smaller blocks and sorted
// dictionaries keep ZSTDLevelDefault.
const autoCodecMinFastestZSTDBlockBytes = 64 << 10

func autoCodecTrialZSTDLevel(intent compresspolicy.Intent, spec compresspolicy.ColumnarCodecSpec, class compresspolicy.ColumnarBlockClass, opts AutoCodecOptions, blockBytes int) compresspolicy.ZSTDLevelHint {
	if spec.ZSTDLevel == compresspolicy.ZSTDLevelDefault &&
		(intent.Goal == compresspolicy.GoalAuto || intent.Goal == compresspolicy.GoalBalanced) &&
		intent.Tier == compresspolicy.TierGen1ColumnL1 &&
		class != compresspolicy.ColumnarBlockDictionary &&
		opts.ZSTDExtraSavingsRatio <= 0 &&
		blockBytes >= autoCodecMinFastestZSTDBlockBytes {
		return compresspolicy.ZSTDLevelFastest
	}
	return spec.ZSTDLevel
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
	if opts.HasGoal {
		if !opts.Goal.Valid() {
			return compresspolicy.Intent{}, fmt.Errorf("typedcolumn: unsupported autocodec compression goal %d", opts.Goal)
		}
		return compresspolicy.Intent{Goal: opts.Goal, Tier: opts.Tier}, nil
	}
	switch opts.Profile {
	case AutoCodecBalanced:
		intent, _ := compresspolicy.ColumnarProfileIntent("balanced")
		return intent, nil
	case AutoCodecSpeed:
		intent, _ := compresspolicy.ColumnarProfileIntent("speed")
		return intent, nil
	case AutoCodecDensity:
		intent, _ := compresspolicy.ColumnarProfileIntent("density")
		return intent, nil
	default:
		return compresspolicy.Intent{}, fmt.Errorf("typedcolumn: unsupported autocodec profile %d", opts.Profile)
	}
}

func autoCodecResultToDecision(intent compresspolicy.Intent, dataClass compresspolicy.ColumnarDataClass, eligible int, actual Compression, fallback string) AutoCodecDecision {
	codecName := "raw"
	switch actual {
	case CompressionMinLZ:
		codecName = "minlz"
	case CompressionZSTD:
		codecName = "zstd"
	}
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

// columnarCandidateCPUCost returns deterministic, input-size-based encode and
// decode CPU cost estimates (nanoseconds) for a StreamColumn candidate. Costs
// depend strictly on rawLen and codec/level (never on compressed output length)
// so CompeteCandidates does not double-count size savings as throughput gains.
func columnarCandidateCPUCost(id compresspolicy.CandidateID, rawLen int) (encodeNs, decodeNs int64) {
	if rawLen <= 0 {
		return 1, 1
	}
	var encRate, decRate int64 // ns per KiB of raw input
	if id.IsRaw() {
		encRate, decRate = 200, 200
	} else {
		switch id.Codec {
		case valuelog.BlockCodecMinLZ:
			encRate, decRate = 220, 200
		case valuelog.BlockCodecZSTD, valuelog.BlockCodecZSTDByteSplit4:
			switch id.ZSTDLevel {
			case compresspolicy.ZSTDLevelFastest:
				encRate, decRate = 280, 210
			case compresspolicy.ZSTDLevelBetter:
				encRate, decRate = 480, 210
			default:
				encRate, decRate = 290, 210
			}
		default:
			encRate, decRate = 200, 200
		}
	}
	n := int64(rawLen)
	encodeNs = (n*encRate + 1023) / 1024
	decodeNs = (n*decRate + 1023) / 1024
	if encodeNs < 1 {
		encodeNs = 1
	}
	if decodeNs < 1 {
		decodeNs = 1
	}
	return encodeNs, decodeNs
}

func makeColumnarCandidateObservation(id compresspolicy.CandidateID, rawLen, storedLen int, probeFailed bool) compresspolicy.CandidateObservation {
	encNs, decNs := columnarCandidateCPUCost(id, rawLen)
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
	classSize := len(raw)
	if logicalSize > classSize {
		classSize = logicalSize
	}
	cfg, err := normalizeAutoCodecOptionsForBlockClass(opts, classSize, class)
	if err != nil {
		return CompressionNone, nil, AutoCodecDecision{}, err
	}
	intent, err := resolveAutoCodecIntent(opts)
	if err != nil {
		return CompressionNone, nil, AutoCodecDecision{}, err
	}
	dataClass := compresspolicy.ColumnarDataClassForBlock(class, classSize)
	if slicesOverlap(dst, raw) {
		dst = nil
	}

	spec := cfg.spec
	// Fast path: GoalOff or tiny payloads remain Raw without touching any compressor.
	if !spec.Enabled {
		dec := autoCodecResultToDecision(intent, dataClass, 1, CompressionNone, "policy_disabled")
		return CompressionNone, append(dst[:0], raw...), dec, nil
	}
	if len(raw) < spec.MinCompressBytes {
		dec := autoCodecResultToDecision(intent, dataClass, 1, CompressionNone, "below_min_compress_bytes")
		return CompressionNone, append(dst[:0], raw...), dec, nil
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
	if opts.ZSTDExtraSavingsRatio > 0 && zstdLegal {
		// An explicit caller ZSTDExtraSavingsRatio opts into controlling the
		// MinLZ-vs-ZSTD margin directly, including on large logical string
		// dictionaries where default balanced/hot limits enforce 4.0 read-amp.
		lim.MaxReadAmpFactor = compresspolicy.DefaultMaxColdReadAmpFactor
	}
	zstdReadAmpRejected := dataClass == compresspolicy.ColumnarClassLargeDictionary &&
		classSize >= compresspolicy.DefaultColumnarBalancedLargeBlockBytes &&
		compresspolicy.DefaultLargeDictReadAmpFactor > compresspolicy.ColumnarEffectiveMaxReadAmpFactor(intent, lim)
	zstdEligible := zstdLegal && !zstdReadAmpRejected

	// Try MinLZ first when the block fits within minlz.MaxBlockSize.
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
		minlzOut, err := minlz.Encode(minlzBuf, raw, typedColumnMinLZEncodeLevel(len(raw)))
		if err != nil && !errors.Is(err, minlz.ErrTooLarge) {
			return CompressionNone, nil, AutoCodecDecision{}, fmt.Errorf("typedcolumn: autocodec minlz encode: %w", err)
		}
		if err == nil {
			minlzLen := len(minlzOut)
			minlzMeetsMinSavings := autoCodecMeetsSavings(minlzLen, len(raw), spec.MinSavingsRatio)

			// Incompressible fast-reject: if MinLZ cannot shrink raw at all, skip
			// full ZSTD unless policy enables a 4 KiB density ZSTD probe.
			if minlzLen >= len(raw) {
				if !zstdEligible || !spec.ProbeZSTDOnMinLZReject {
					eligible := 2
					if zstdEligible {
						eligible = 3
					}
					dec := autoCodecResultToDecision(intent, incompressibleObservedClass(dataClass), eligible, CompressionNone, "incompressible")
					return CompressionNone, append(minlzBuf[:0], raw...), dec, nil
				}
				c, out, dec, pErr := encodeAutoBlockZSTDProbeWithDecision(minlzBuf, raw, intent, class, dataClass, opts, cfg, lim, stats)
				return c, out, dec, pErr
			}

			// MinLZ-only or read-amp-rejected goal (e.g. GoalReadLatency,
			// GoalWriteSpeed@L0, or balanced L1 large dictionary where 4.5 > 4.0):
			// skip ZSTD trial completely.
			if !zstdEligible {
				if !minlzMeetsMinSavings {
					dec := autoCodecResultToDecision(intent, dataClass, 2, CompressionNone, "below_min_savings")
					return CompressionNone, append(minlzBuf[:0], raw...), dec, nil
				}
				cands := [2]compresspolicy.CandidateObservation{
					makeColumnarCandidateObservation(compresspolicy.CandidateID{Codec: valuelog.BlockCodecNone}, len(raw), len(raw), false),
					makeColumnarCandidateObservation(compresspolicy.CandidateID{Codec: valuelog.BlockCodecMinLZ}, len(raw), minlzLen, false),
				}
				res, summary, cErr := compresspolicy.CompeteColumnarCandidates(intent, classSize, dataClass, 0, lim, cands[:])
				if cErr != nil {
					return CompressionNone, nil, AutoCodecDecision{}, cErr
				}
				if columnarCandidateToCompression(res.Winner) == CompressionMinLZ {
					return CompressionMinLZ, minlzOut, summary, nil
				}
				setRawFallbackReason(&summary, minlzMeetsMinSavings)
				summary.ActualCodec = "raw"
				return CompressionNone, append(minlzBuf[:0], raw...), summary, nil
			}

			// Speed/L0 fast accept: skip ZSTD trial completely when MinLZ
			// already achieves <= SkipZSTDWhenMinLZRatioLE of raw.
			if spec.SkipZSTDWhenMinLZRatioLE > 0 &&
				minlzMeetsMinSavings &&
				float64(minlzLen) <= float64(len(raw))*spec.SkipZSTDWhenMinLZRatioLE {
				dec := autoCodecResultToDecision(intent, dataClass, 3, CompressionMinLZ, "speed_fast_accept")
				return CompressionMinLZ, minlzOut, dec, nil
			}

			// Trial ZSTD into a pooled scratch buffer so minlzOut in dst stays
			// intact with zero re-encoding and zero allocations if MinLZ wins.
			trialLevel := autoCodecTrialZSTDLevel(intent, spec, class, opts, len(raw))
			zstdEnc, err := getZstdEncoderForLevel(trialLevel)
			if err != nil {
				return CompressionNone, nil, AutoCodecDecision{}, fmt.Errorf("typedcolumn: autocodec zstd encoder: %w", err)
			}
			scratch := getAutoCodecScratch(minlzLen)
			if stats != nil {
				stats.zstdTrials++
			}
			zstdOut := zstdEnc.EncodeAll(raw, (*scratch)[:0])
			*scratch = zstdOut
			putZstdEncoderForLevel(trialLevel, zstdEnc)

			zstdLen := len(zstdOut)
			zstdMeetsMinSavings := autoCodecMeetsSavings(zstdLen, len(raw), spec.MinSavingsRatio)
			zstdProbeFailed := false
			if opts.ZSTDExtraSavingsRatio > 0 && minlzMeetsMinSavings {
				minlzRatio := float64(minlzLen) / float64(len(raw))
				zstdRatio := float64(zstdLen) / float64(len(raw))
				zstdProbeFailed = zstdLen >= minlzLen || compresspolicy.ShouldPreferMinLZOverZSTD(spec.ZSTDMinExtraSave, minlzRatio, zstdRatio)
			}
			// Enforce MinSavingsRatio strictly before calling the shared scorer
			// (which allows a 1e-9 tolerance). Candidates exactly at the
			// minimum remain eligible, and ZSTD remains eligible when MinLZ
			// misses the minimum but ZSTD meets it.
			if !minlzMeetsMinSavings && (zstdProbeFailed || !zstdMeetsMinSavings) {
				putAutoCodecScratch(scratch)
				dec := autoCodecResultToDecision(intent, dataClass, 3, CompressionNone, "below_min_savings")
				return CompressionNone, append(minlzBuf[:0], raw...), dec, nil
			}
			// Route final selection directly through the shared #658
			// CompeteColumnarCandidates engine without legacy ProbeFailed
			// suppression (only explicit caller ZSTDExtraSavingsRatio overrides
			// and strict MinSavingsRatio gates constrain candidates) so the
			// actual encoded output matches CompetitionResult.Winner.
			cands := [3]compresspolicy.CandidateObservation{
				makeColumnarCandidateObservation(compresspolicy.CandidateID{Codec: valuelog.BlockCodecNone}, len(raw), len(raw), false),
				makeColumnarCandidateObservation(compresspolicy.CandidateID{Codec: valuelog.BlockCodecMinLZ}, len(raw), minlzLen, !minlzMeetsMinSavings),
				makeColumnarCandidateObservation(compresspolicy.CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: spec.ZSTDLevel}, len(raw), zstdLen, zstdProbeFailed || !zstdMeetsMinSavings),
			}
			res, summary, cErr := compresspolicy.CompeteColumnarCandidates(intent, classSize, dataClass, 0, lim, cands[:])
			if cErr != nil {
				putAutoCodecScratch(scratch)
				return CompressionNone, nil, AutoCodecDecision{}, cErr
			}
			winner := columnarCandidateToCompression(res.Winner)
			if opts.ZSTDExtraSavingsRatio > 0 && zstdLegal && zstdMeetsMinSavings && (!minlzMeetsMinSavings || !zstdProbeFailed) {
				winner = CompressionZSTD
				summary.FallbackReason = ""
				summary.Counters.SkipReason = "none"
			}
			switch winner {
			case CompressionZSTD:
				out := append(minlzBuf[:0], zstdOut...)
				putAutoCodecScratch(scratch)
				summary.ActualCodec = "zstd"
				summary.Counters.WinnerCodec = "zstd"
				return CompressionZSTD, out, summary, nil
			case CompressionMinLZ:
				putAutoCodecScratch(scratch)
				summary.ActualCodec = "minlz"
				summary.Counters.WinnerCodec = "minlz"
				return CompressionMinLZ, minlzOut, summary, nil
			default:
				putAutoCodecScratch(scratch)
				summary.ActualCodec = "raw"
				summary.Counters.WinnerCodec = "raw"
				anyCompressedMetSavings := minlzMeetsMinSavings || (!zstdProbeFailed && zstdMeetsMinSavings)
				setRawFallbackReason(&summary, anyCompressedMetSavings)
				return CompressionNone, append(minlzBuf[:0], raw...), summary, nil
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
		dec := autoCodecResultToDecision(intent, dataClass, 1, CompressionNone, fallback)
		return CompressionNone, append(dst[:0], raw...), dec, nil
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
		if sampleNeed >= 0 {
			scratch := getAutoCodecScratch(sampleNeed)
			sampleBuf := (*scratch)[:sampleNeed]
			if stats != nil {
				stats.minlzTrials++
			}
			sampleOut, err := minlz.Encode(sampleBuf, sample, typedColumnMinLZEncodeLevel(len(sample)))
			putAutoCodecScratch(scratch)
			if err != nil && !errors.Is(err, minlz.ErrTooLarge) {
				return CompressionNone, nil, AutoCodecDecision{}, fmt.Errorf("typedcolumn: autocodec minlz probe: %w", err)
			}
			if err != nil || len(sampleOut) >= sampleLen {
				dec := autoCodecResultToDecision(intent, incompressibleObservedClass(dataClass), 2, CompressionNone, "incompressible")
				return CompressionNone, append(dst[:0], raw...), dec, nil
			}
		}
		trialLevel := autoCodecTrialZSTDLevel(intent, spec, class, opts, len(raw))
		zstdEnc, err := getZstdEncoderForLevel(trialLevel)
		if err != nil {
			return CompressionNone, nil, AutoCodecDecision{}, fmt.Errorf("typedcolumn: autocodec zstd encoder: %w", err)
		}
		if stats != nil {
			stats.zstdTrials++
		}
		zstdOut := zstdEnc.EncodeAll(raw, dst[:0])
		putZstdEncoderForLevel(trialLevel, zstdEnc)
		return finalizeColumnarRawVsZSTD(raw, zstdOut, intent, dataClass, spec.ZSTDLevel, lim)
	}
	return encodeAutoBlockZSTDProbeWithDecision(dst, raw, intent, class, dataClass, opts, cfg, lim, stats)
}

func finalizeColumnarRawVsZSTD(raw, zstdOut []byte, intent compresspolicy.Intent, dataClass compresspolicy.ColumnarDataClass, level compresspolicy.ZSTDLevelHint, lim compresspolicy.CompetitionLimits) (Compression, []byte, AutoCodecDecision, error) {
	minSave := lim.MinCompressibilitySave
	if minSave <= 0 {
		minSave = compresspolicy.PromotionMinCompressibilitySave
	}
	zstdEligible := dataClass != compresspolicy.ColumnarClassLargeDictionary ||
		len(raw) < compresspolicy.DefaultColumnarBalancedLargeBlockBytes ||
		compresspolicy.DefaultLargeDictReadAmpFactor <= compresspolicy.ColumnarEffectiveMaxReadAmpFactor(intent, lim)
	zstdMetSavings := autoCodecMeetsSavings(len(zstdOut), len(raw), minSave)
	if !zstdMetSavings && zstdEligible {
		dec := autoCodecResultToDecision(intent, dataClass, 2, CompressionNone, "below_min_savings")
		return CompressionNone, append(zstdOut[:0], raw...), dec, nil
	}
	cands := [2]compresspolicy.CandidateObservation{
		makeColumnarCandidateObservation(compresspolicy.CandidateID{Codec: valuelog.BlockCodecNone}, len(raw), len(raw), false),
		makeColumnarCandidateObservation(compresspolicy.CandidateID{Codec: valuelog.BlockCodecZSTD, ZSTDLevel: level}, len(raw), len(zstdOut), !zstdMetSavings),
	}
	res, summary, err := compresspolicy.CompeteColumnarCandidates(intent, len(raw), dataClass, 0, lim, cands[:])
	if err != nil {
		return CompressionNone, nil, AutoCodecDecision{}, err
	}
	if columnarCandidateToCompression(res.Winner) == CompressionZSTD {
		summary.ActualCodec = "zstd"
		summary.Counters.WinnerCodec = "zstd"
		return CompressionZSTD, zstdOut, summary, nil
	}
	summary.ActualCodec = "raw"
	summary.Counters.WinnerCodec = "raw"
	setRawFallbackReason(&summary, zstdEligible && zstdMetSavings)
	return CompressionNone, append(zstdOut[:0], raw...), summary, nil
}

func encodeAutoBlockZSTDProbeWithDecision(dst, raw []byte, intent compresspolicy.Intent, class compresspolicy.ColumnarBlockClass, dataClass compresspolicy.ColumnarDataClass, opts AutoCodecOptions, cfg normalizedAutoCodecOptions, lim compresspolicy.CompetitionLimits, stats *autoCodecEncodeStats) (Compression, []byte, AutoCodecDecision, error) {
	spec := cfg.spec
	trialLevel := autoCodecTrialZSTDLevel(intent, spec, class, opts, len(raw))
	zstdEnc, err := getZstdEncoderForLevel(trialLevel)
	if err != nil {
		return CompressionNone, nil, AutoCodecDecision{}, fmt.Errorf("typedcolumn: autocodec zstd encoder: %w", err)
	}
	defer putZstdEncoderForLevel(trialLevel, zstdEnc)

	if len(raw) > autoCodecDensitySampleBytes {
		sample := raw[:autoCodecDensitySampleBytes]
		scratch := getAutoCodecScratch(autoCodecDensitySampleBytes)
		if stats != nil {
			stats.zstdProbes++
		}
		probeOut := zstdEnc.EncodeAll(sample, (*scratch)[:0])
		*scratch = probeOut
		probeOK := autoCodecMeetsSavings(len(probeOut), len(sample), spec.MinSavingsRatio)
		putAutoCodecScratch(scratch)
		if !probeOK {
			dec := autoCodecResultToDecision(intent, incompressibleObservedClass(dataClass), 2, CompressionNone, "incompressible_probe")
			return CompressionNone, append(dst[:0], raw...), dec, nil
		}
	}

	if stats != nil {
		stats.zstdTrials++
	}
	zstdOut := zstdEnc.EncodeAll(raw, dst[:0])
	return finalizeColumnarRawVsZSTD(raw, zstdOut, intent, dataClass, spec.ZSTDLevel, lim)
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
