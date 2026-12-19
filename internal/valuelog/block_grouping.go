package valuelog

import (
	"math"

	"github.com/tree-db/compress/s2"
)

const (
	defaultBlockTargetCompressedBytes = 16384
	minBlockTargetCompressedBytes     = 256
	maxBlockTargetCompressedBytes     = 1 << 20
)

// NormalizeBlockTargetCompressedBytes returns a bounded grouped block target.
func NormalizeBlockTargetCompressedBytes(v int) int {
	if v <= 0 {
		return defaultBlockTargetCompressedBytes
	}
	if v < minBlockTargetCompressedBytes {
		return minBlockTargetCompressedBytes
	}
	if v > maxBlockTargetCompressedBytes {
		return maxBlockTargetCompressedBytes
	}
	return v
}

// ChooseBlockGroupK estimates grouped frame size K for block compression.
//
// observedRatio is stored/raw payload ratio. Values >= 0.98 are treated as
// expansion-risk/incompressible and force k=1.
func ChooseBlockGroupK(records, rawPayloadBytes, targetCompressedBytes int, observedRatio float64) int {
	if records <= 1 || rawPayloadBytes <= 0 {
		return 1
	}
	target := NormalizeBlockTargetCompressedBytes(targetCompressedBytes)
	if observedRatio <= 0 || math.IsNaN(observedRatio) || math.IsInf(observedRatio, 0) {
		observedRatio = 1.0
	}
	if observedRatio >= 0.98 {
		return 1
	}
	avgRaw := float64(rawPayloadBytes) / float64(records)
	if avgRaw <= 0 {
		return 1
	}
	estCompressedPerRecord := avgRaw * observedRatio
	if estCompressedPerRecord <= 0 {
		return 1
	}
	k := int(float64(target) / estCompressedPerRecord)
	if k < 1 {
		k = 1
	}
	if k > records {
		k = records
	}
	if k > MaxFrameK {
		k = MaxFrameK
	}
	return k
}

const (
	// DefaultPointReadMaxDecodedBytes caps default per-frame decoded bytes on
	// point-read traces when no explicit cap is configured.
	DefaultPointReadMaxDecodedBytes = 32 << 10
	// DefaultPointReadMaxReadAmpFactor caps default point-read amplification
	// (decoded frame bytes / average record bytes) on point-read traces.
	DefaultPointReadMaxReadAmpFactor = 16.0
	// DefaultFrameGeometryHysteresisMargin retains an eligible incumbent unless
	// a challenger beats its score by at least this relative margin.
	DefaultFrameGeometryHysteresisMargin = 0.05

	maxFrameGeometryCandidates = 12
	frameGeometryTieEpsilon    = 1e-9
)

// BlockGroupMetadataBytes returns the exact on-disk grouped-frame prefix bytes
// (header + RIDs + offset table) for a frame containing k records.
func BlockGroupMetadataBytes(k int) int {
	if k < 0 {
		k = 0
	}
	return FrameHeaderSize + k*8 + (k+1)*4
}

// FrameGeometryBudget bounds grouped frame size K across decode amplification,
// point-read vs sequential access, scratch memory, and dependent codec rules.
//
// Hot writers and cold rewriters reuse ChooseFrameGeometry with the same
// budget type: hot callers pass PointReadTrace=true with tighter
// MaxDecodedBytes / MaxReadAmpFactor / MaxScratchBytes; cold rewriters pass
// PointReadTrace=false to favor denser sequential groups within memory caps.
type FrameGeometryBudget struct {
	Records               int
	RawPayloadBytes       int
	MaxRecordBytes        int // largest single record in batch; >0 guards oversized single-record escape
	TargetCompressedBytes int
	ObservedRatio         float64
	Codec                 BlockCodec
	PointReadTrace        bool
	MaxDecodedBytes       int     // <=0 uses DefaultPointReadMaxDecodedBytes when PointReadTrace=true
	MaxReadAmpFactor      float64 // <=0 disables explicit cap (or uses DefaultPointReadMaxReadAmpFactor when PointReadTrace=true)
	MaxScratchBytes       int     // <=0 disables explicit scratch cap
	IncumbentK            int     // <=0 means no incumbent
	HysteresisMargin      float64 // <=0 uses DefaultFrameGeometryHysteresisMargin
	LowConfidence         bool    // true retains feasible IncumbentK (or 1) without switching
	ExplicitK             int     // >0 honors caller K clamped to [1, min(Records, MaxFrameK)]
}

// FrameGeometryDecision is the deterministic, zero-allocation output of
// ChooseFrameGeometry.
type FrameGeometryDecision struct {
	K                  int
	Reason             string
	EligibleCandidates int
	ExcludedCandidates int
	KeptIncumbent      bool
	EstimatedRawBytes  int
	EstimatedCompBytes int
	EstimatedScratch   int
	ReadAmpFactor      float64
	UsesMinLZSIMD      bool
}

func satAddInt64(a, b int64) int64 {
	if a > 0 && b > math.MaxInt64-a {
		return math.MaxInt64
	}
	if a < 0 && b < math.MinInt64-a {
		return math.MinInt64
	}
	return a + b
}

func estimateFrameScratchBytes(codec BlockCodec, rawBytes int64, k int) int64 {
	if rawBytes < 0 {
		rawBytes = 0
	}
	meta := int64(BlockGroupMetadataBytes(k))
	// Overflow-safe upper bound on simultaneously live encode/decode scratch:
	//   rawBytes (input buffer) +
	//   transformBytes (ByteSplit4 split-plane buffer when active) +
	//   compBound (worst-case encoded output buffer) +
	//   meta (grouped frame header, RIDs, and offsets).
	var compBound int64
	switch codec {
	case BlockCodecMinLZ:
		// MinLZ worst-case expansion is ~raw/6 + 64 bytes.
		compBound = satAddInt64(rawBytes, satAddInt64(rawBytes/6, 64))
	case BlockCodecSnappy:
		// encodeBlockPayloadWithLevelAndScratch allocates s2.MaxEncodedLen(raw)
		// (32 + raw + raw/6) for Snappy frames.
		if rawBytes > math.MaxInt/2 {
			return math.MaxInt64
		}
		maxSnappy := s2.MaxEncodedLen(int(rawBytes))
		if maxSnappy <= 0 {
			return math.MaxInt64
		}
		compBound = int64(maxSnappy)
	default:
		compBound = satAddInt64(rawBytes, satAddInt64(rawBytes/8, 128))
	}
	var transformBytes int64
	if codec == BlockCodecZSTDByteSplit4 {
		// encodeByteSplit4PayloadWithScratch retains both the full split-plane
		// buffer and per-plane compression scratch (~raw/4 + 128) simultaneously.
		transformBytes = satAddInt64(rawBytes, satAddInt64(rawBytes/4, 128))
	}
	total := satAddInt64(rawBytes, transformBytes)
	total = satAddInt64(total, compBound)
	total = satAddInt64(total, meta)
	return total
}

func satInt64ToInt(v int64) int {
	if v > math.MaxInt {
		return math.MaxInt
	}
	if v < math.MinInt {
		return math.MinInt
	}
	return int(v)
}

func addUniqueCandidateK(dst *[maxFrameGeometryCandidates]int, count *int, k, maxK int) {
	if k < 1 || k > maxK {
		return
	}
	for i := 0; i < *count; i++ {
		if dst[i] == k {
			return
		}
	}
	if *count >= maxFrameGeometryCandidates {
		return
	}
	dst[*count] = k
	*count++
}

func insertionSortInts(s []int) {
	for i := 1; i < len(s); i++ {
		v := s[i]
		j := i - 1
		for j >= 0 && s[j] > v {
			s[j+1] = s[j]
			j--
		}
		s[j+1] = v
	}
}

func evaluateFrameCandidate(
	k int,
	avgRaw float64,
	target int,
	ratio float64,
	codec BlockCodec,
	pointRead bool,
	maxDecoded int,
	maxReadAmp float64,
	maxScratch int,
) (eligible bool, estRaw, estComp, estScratch int, readAmp float64, usesSIMD bool, score float64) {
	rawF := avgRaw * float64(k)
	if math.IsNaN(rawF) || math.IsInf(rawF, 0) || rawF <= 0 {
		return false, 0, 0, 0, 0, false, 0
	}
	var raw64 int64
	if rawF >= float64(math.MaxInt64/2) {
		raw64 = math.MaxInt64 / 2
	} else {
		raw64 = int64(math.Ceil(rawF))
	}
	meta := int64(BlockGroupMetadataBytes(k))
	compF := rawF * ratio
	var comp64 int64
	if compF >= float64(math.MaxInt64/2) {
		comp64 = math.MaxInt64 / 2
	} else {
		comp64 = int64(math.Ceil(compF))
	}
	if comp64 <= math.MaxInt64-meta {
		comp64 += meta
	} else {
		comp64 = math.MaxInt64
	}
	scratch64 := estimateFrameScratchBytes(codec, raw64, k)
	readAmp = float64(raw64) / avgRaw
	if readAmp < 1.0 || math.IsNaN(readAmp) || math.IsInf(readAmp, 0) {
		readAmp = 1.0
	}
	usesSIMD = codec == BlockCodecMinLZ && raw64 >= MinLZSIMDMinBytes

	estRaw = satInt64ToInt(raw64)
	estComp = satInt64ToInt(comp64)
	estScratch = satInt64ToInt(scratch64)

	// Single-record escape (k==1) is always legal so callers can always make progress.
	if k > 1 {
		if maxDecoded > 0 && raw64 > int64(maxDecoded) {
			return false, estRaw, estComp, estScratch, readAmp, usesSIMD, 0
		}
		if maxReadAmp > 0 && readAmp > maxReadAmp+frameGeometryTieEpsilon {
			return false, estRaw, estComp, estScratch, readAmp, usesSIMD, 0
		}
		if maxScratch > 0 && scratch64 > int64(maxScratch) {
			return false, estRaw, estComp, estScratch, readAmp, usesSIMD, 0
		}
		if codec == BlockCodecZSTDByteSplit4 && (raw64 < 4 || raw64&3 != 0) {
			return false, estRaw, estComp, estScratch, readAmp, usesSIMD, 0
		}
	}

	// Score balances net stored-byte efficiency (compressed + frame metadata per
	// raw byte) against point-read amplification and MinLZ 64 KiB SIMD crossover.
	netRatio := float64(comp64) / float64(raw64)
	if netRatio <= 0 {
		netRatio = 1e-6
	}
	efficiency := 1.0 / netRatio
	if codec == BlockCodecMinLZ && usesSIMD {
		// Small deterministic bonus when reaching MinLZ's 64 KiB SIMD crossover.
		efficiency *= 1.05
	}
	if pointRead {
		// Penalize decoding excess records on point reads, while still rewarding
		// amortizing grouped metadata when safely inside the cap.
		ampPenalty := 1.0 + 0.01*float64(k-1)
		score = efficiency / ampPenalty
	} else {
		// Sequential/cold trace favors target-sized dense groups (lower metadata
		// per record) without going pointlessly past TargetCompressedBytes.
		score = efficiency
		if target > 0 && comp64 > int64(target)*2 {
			score /= 1.0 + float64(comp64-int64(target)*2)/float64(target*2)
		}
	}
	return true, estRaw, estComp, estScratch, readAmp, usesSIMD, score
}

// ChooseFrameGeometry selects a deterministic grouped frame size K inside the
// caller's decode, point-read amplification, scratch memory, and codec rules
// with zero heap allocations.
//
// Invariants:
//   - Never returns K < 1 or K > min(Records, MaxFrameK).
//   - Always keeps single-record escape (K=1) available.
//   - Oversized single records, incompressible drift (>= 0.98), and empty/single
//     batches return K=1.
//   - LowConfidence returns an eligible IncumbentK (or 1) without switching.
//   - Exact score ties break deterministically to the smaller K.
func ChooseFrameGeometry(b FrameGeometryBudget) FrameGeometryDecision {
	if b.Records <= 1 || b.RawPayloadBytes <= 0 {
		return FrameGeometryDecision{
			K:                  1,
			Reason:             "single_record",
			EligibleCandidates: 1,
			EstimatedRawBytes:  max(b.RawPayloadBytes, 0),
			EstimatedCompBytes: max(b.RawPayloadBytes, 0) + BlockGroupMetadataBytes(1),
			EstimatedScratch:   satInt64ToInt(estimateFrameScratchBytes(b.Codec, int64(max(b.RawPayloadBytes, 0)), 1)),
			ReadAmpFactor:      1.0,
		}
	}

	maxK := b.Records
	if maxK > MaxFrameK {
		maxK = MaxFrameK
	}
	if b.ExplicitK > 0 {
		k := b.ExplicitK
		if k > maxK {
			k = maxK
		}
		avgRaw := float64(b.RawPayloadBytes) / float64(b.Records)
		estRaw := satInt64ToInt(int64(math.Ceil(avgRaw * float64(k))))
		meta := BlockGroupMetadataBytes(k)
		ratio := b.ObservedRatio
		if ratio <= 0 || math.IsNaN(ratio) || math.IsInf(ratio, 0) {
			ratio = 1.0
		}
		estComp := satInt64ToInt(int64(math.Ceil(avgRaw*float64(k)*ratio))) + meta
		return FrameGeometryDecision{
			K:                  k,
			Reason:             "explicit_k",
			EligibleCandidates: 1,
			EstimatedRawBytes:  estRaw,
			EstimatedCompBytes: estComp,
			EstimatedScratch:   satInt64ToInt(estimateFrameScratchBytes(b.Codec, int64(estRaw), k)),
			ReadAmpFactor:      float64(k),
			UsesMinLZSIMD:      b.Codec == BlockCodecMinLZ && estRaw >= MinLZSIMDMinBytes,
		}
	}

	ratio := b.ObservedRatio
	if ratio <= 0 || math.IsNaN(ratio) || math.IsInf(ratio, 0) {
		ratio = 1.0
	}
	avgRaw := float64(b.RawPayloadBytes) / float64(b.Records)
	if ratio >= 0.98 {
		estRaw := satInt64ToInt(int64(math.Ceil(avgRaw)))
		return FrameGeometryDecision{
			K:                  1,
			Reason:             "incompressible",
			EligibleCandidates: 1,
			EstimatedRawBytes:  estRaw,
			EstimatedCompBytes: estRaw + BlockGroupMetadataBytes(1),
			EstimatedScratch:   satInt64ToInt(estimateFrameScratchBytes(b.Codec, int64(estRaw), 1)),
			ReadAmpFactor:      1.0,
		}
	}

	maxDecoded := b.MaxDecodedBytes
	if maxDecoded <= 0 && b.PointReadTrace {
		maxDecoded = DefaultPointReadMaxDecodedBytes
	}
	maxReadAmp := b.MaxReadAmpFactor
	if maxReadAmp <= 0 && b.PointReadTrace {
		maxReadAmp = DefaultPointReadMaxReadAmpFactor
	}
	if b.MaxRecordBytes > 0 && maxDecoded > 0 && b.MaxRecordBytes >= maxDecoded {
		estRaw := b.MaxRecordBytes
		estComp := satInt64ToInt(int64(math.Ceil(float64(estRaw)*ratio))) + BlockGroupMetadataBytes(1)
		return FrameGeometryDecision{
			K:                  1,
			Reason:             "oversized_single_record",
			EligibleCandidates: 1,
			EstimatedRawBytes:  estRaw,
			EstimatedCompBytes: estComp,
			EstimatedScratch:   satInt64ToInt(estimateFrameScratchBytes(b.Codec, int64(estRaw), 1)),
			ReadAmpFactor:      1.0,
		}
	}

	target := NormalizeBlockTargetCompressedBytes(b.TargetCompressedBytes)
	hysteresis := b.HysteresisMargin
	if hysteresis <= 0 || math.IsNaN(hysteresis) || math.IsInf(hysteresis, 0) {
		hysteresis = DefaultFrameGeometryHysteresisMargin
	}

	if b.LowConfidence {
		k := b.IncumbentK
		if k < 1 || k > maxK {
			k = 1
		}
		ok, estRaw, estComp, estScratch, readAmp, usesSIMD, _ := evaluateFrameCandidate(
			k, avgRaw, target, ratio, b.Codec, b.PointReadTrace, maxDecoded, maxReadAmp, b.MaxScratchBytes,
		)
		if !ok {
			k = 1
			_, estRaw, estComp, estScratch, readAmp, usesSIMD, _ = evaluateFrameCandidate(
				1, avgRaw, target, ratio, b.Codec, b.PointReadTrace, maxDecoded, maxReadAmp, b.MaxScratchBytes,
			)
		}
		return FrameGeometryDecision{
			K:                  k,
			Reason:             "low_confidence_incumbent",
			EligibleCandidates: 1,
			KeptIncumbent:      b.IncumbentK > 0 && k == b.IncumbentK,
			EstimatedRawBytes:  estRaw,
			EstimatedCompBytes: estComp,
			EstimatedScratch:   estScratch,
			ReadAmpFactor:      readAmp,
			UsesMinLZSIMD:      usesSIMD,
		}
	}

	// Build bounded, sorted candidate set on stack (zero heap allocations).
	var candK [maxFrameGeometryCandidates]int
	n := 0
	addUniqueCandidateK(&candK, &n, 1, maxK)
	baseK := ChooseBlockGroupK(b.Records, b.RawPayloadBytes, target, ratio)
	addUniqueCandidateK(&candK, &n, baseK, maxK)
	if b.IncumbentK > 0 {
		addUniqueCandidateK(&candK, &n, b.IncumbentK, maxK)
	}
	if b.Codec == BlockCodecMinLZ && avgRaw > 0 {
		simdK := int(math.Ceil(float64(MinLZSIMDMinBytes) / avgRaw))
		addUniqueCandidateK(&candK, &n, simdK, maxK)
	}
	for _, k := range [7]int{2, 4, 8, 16, 32, 64, 128} {
		addUniqueCandidateK(&candK, &n, k, maxK)
	}
	insertionSortInts(candK[:n])

	var (
		eligible    int
		excluded    int
		bestK       = 1
		bestScore   = -1.0
		bestRaw     int
		bestComp    int
		bestScratch int
		bestAmp     = 1.0
		bestSIMD    bool

		incEligible bool
		incScore    float64
		incRaw      int
		incComp     int
		incScratch  int
		incAmp      float64
		incSIMD     bool
	)
	for i := 0; i < n; i++ {
		k := candK[i]
		ok, estRaw, estComp, estScratch, readAmp, usesSIMD, score := evaluateFrameCandidate(
			k, avgRaw, target, ratio, b.Codec, b.PointReadTrace, maxDecoded, maxReadAmp, b.MaxScratchBytes,
		)
		if !ok {
			excluded++
			continue
		}
		eligible++
		if b.IncumbentK > 0 && k == b.IncumbentK {
			incEligible = true
			incScore = score
			incRaw = estRaw
			incComp = estComp
			incScratch = estScratch
			incAmp = readAmp
			incSIMD = usesSIMD
		}
		// Ascending candK means strict > breaks exact ties to the smaller K.
		if bestScore < 0 || score > bestScore+frameGeometryTieEpsilon {
			bestK = k
			bestScore = score
			bestRaw = estRaw
			bestComp = estComp
			bestScratch = estScratch
			bestAmp = readAmp
			bestSIMD = usesSIMD
		}
	}

	if incEligible && bestK != b.IncumbentK && incScore >= bestScore*(1.0-hysteresis)-frameGeometryTieEpsilon {
		return FrameGeometryDecision{
			K:                  b.IncumbentK,
			Reason:             "within_hysteresis",
			EligibleCandidates: eligible,
			ExcludedCandidates: excluded,
			KeptIncumbent:      true,
			EstimatedRawBytes:  incRaw,
			EstimatedCompBytes: incComp,
			EstimatedScratch:   incScratch,
			ReadAmpFactor:      incAmp,
			UsesMinLZSIMD:      incSIMD,
		}
	}

	reason := "budget_optimal"
	if excluded > 0 && bestK < baseK {
		reason = "capped_by_budget"
	} else if bestK == 1 && baseK == 1 {
		reason = "single_record_optimal"
	}
	return FrameGeometryDecision{
		K:                  bestK,
		Reason:             reason,
		EligibleCandidates: eligible,
		ExcludedCandidates: excluded,
		KeptIncumbent:      b.IncumbentK > 0 && bestK == b.IncumbentK,
		EstimatedRawBytes:  bestRaw,
		EstimatedCompBytes: bestComp,
		EstimatedScratch:   bestScratch,
		ReadAmpFactor:      bestAmp,
		UsesMinLZSIMD:      bestSIMD,
	}
}
