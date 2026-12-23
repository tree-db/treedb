package compression

import (
	"math"
	"time"

	"github.com/cespare/xxhash/v2"
	"github.com/pierrec/lz4/v4"
	"github.com/tree-db/compress/s2"
	"github.com/tree-db/compress/zstd"
	"github.com/tree-db/minlz"
	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/valuelog"
)

type ActiveProfile struct {
	DictHash          uint64
	DictBytes         int
	Dict              []byte
	DictCodec         string
	HistoryBytes      int
	K                 int
	PayloadRatio      float64
	TotalRatio        float64
	SingleSampleRatio float64
	DecodeNsEstimate  int64
	EncodeNsEstimate  int64
	AvgSampleBytes    int
	Samples           int
	Timestamp         time.Time

	// Holdout evidence comparing this dictionary against raw bytes and the
	// strongest eligible non-dictionary block codec on the same held-out groups.
	HoldoutRawBytes            int64
	HoldoutDictStoredBytes     int64
	HoldoutBestNoDictBytes     int64
	HoldoutBestNoDictCodec     string
	HoldoutBestNoDictEncodeNs  int64
	HoldoutBestNoDictDecodeNs  int64
	HoldoutAmortizedDictBytes  int64
	HoldoutBuildNs             int64
	HoldoutExpectedUsefulBytes uint64
	HoldoutLegacyRatio         float64
	HoldoutNetMarginBytes      int64
	HoldoutMinSavingsRatio     float64
}

// NoDictHoldoutBaseline holds the best legal non-dictionary block codec result
// measured on the exact same held-out groups as a candidate dictionary.
type NoDictHoldoutBaseline struct {
	Codec       string
	StoredBytes int64
	RawBytes    int64
	EncodeNs    int64
	DecodeNs    int64
}

type ChooseKOptions struct {
	CandidateK        []int
	IoNsPerStoredByte float64
	// Deterministic timing overrides (ns per raw byte).
	EncodeNsPerRawByte float64
	DecodeNsPerRawByte float64
	EncoderWorkspace   *zstd.DictEncodeWorkspace
	// PreboundedEval indicates samples were already bounded by
	// chooseKEvalSamples so repeated calls share the exact same record slice.
	PreboundedEval bool
	// DictCodec selects dict_zstd (zero / BlockCodecNone / BlockCodecZSTD) or
	// dict_lz4 (BlockCodecLZ4).
	DictCodec valuelog.BlockCodec
	// DisableCOWDictLZ4 excludes dict_lz4 when COW readers cannot decode it.
	DisableCOWDictLZ4 bool
	// Optional policy controls for unified geometry and baseline competition.
	Stream           compresspolicy.StreamClass
	Objective        compresspolicy.CompetitionObjective
	PointReadTrace   bool
	MaxReadAmpFactor float64
	MaxScratchBytes  int
}

type kScore struct {
	K            int
	payload      int
	meta         int
	raw          int
	totalBytes   int
	payloadRatio float64
	totalRatio   float64
	encodeNs     int64
	records      int
	score        float64
}

const (
	// Bound evaluation work so training cost stays predictable on long streams.
	// Use even down-sampling rather than prefix truncation to preserve shape.
	maxChooseKEvalSamples = 4096
	maxChooseKEvalBytes   = 128 << 10
	minChooseKEvalSamples = 64
	maxDecodeCostSamples  = 256
	maxDecodeCostBytes    = 128 << 10
	minDecodeCostSamples  = 32
)

func ChooseKForDict(dict []byte, samples [][]byte) (profile *ActiveProfile) {
	return ChooseKForDictOptions(dict, samples, ChooseKOptions{})
}

func ChooseKForDictOptions(dict []byte, samples [][]byte, opts ChooseKOptions) (profile *ActiveProfile) {
	defer func() {
		if r := recover(); r != nil {
			profile = nil
		}
	}()

	if len(samples) == 0 || len(dict) == 0 {
		return nil
	}
	ks := resolveCandidateK(opts.CandidateK)
	var eval [][]byte
	var rawTotal int64
	if opts.PreboundedEval {
		eval = samples
		for _, v := range eval {
			rawTotal += int64(len(v))
		}
	} else {
		eval, rawTotal = chooseKEvalSamples(samples, ks)
	}
	if rawTotal == 0 {
		return nil
	}

	isLZ4Dict := opts.DictCodec == valuelog.BlockCodecLZ4
	if isLZ4Dict && opts.DisableCOWDictLZ4 {
		return nil
	}
	dictCodecName := "dict_zstd"
	if isLZ4Dict {
		dictCodecName = "dict_lz4"
	}

	nsPerByte := opts.DecodeNsPerRawByte
	if nsPerByte <= 0 {
		if isLZ4Dict {
			nsPerByte = decodeCostEstimateLZ4(dict, eval)
		} else {
			nsPerByte = decodeCostEstimate(dict, eval, opts.EncoderWorkspace)
		}
	}
	var sharedEnc *zstd.Encoder
	if !isLZ4Dict && opts.EncoderWorkspace == nil {
		if enc, err := zstd.NewWriter(nil,
			zstd.WithEncoderDict(dict),
			zstd.WithEncoderLevel(zstd.SpeedFastest),
			zstd.WithEncoderConcurrency(1),
			zstd.WithEncoderCRC(false),
		); err == nil {
			sharedEnc = enc
		}
		if sharedEnc != nil {
			defer sharedEnc.Close()
		}
	}
	var concatScratch []byte
	var encodedScratch []byte
	scores := make([]kScore, 0, len(ks))
	var baseline kScore
	for _, k := range ks {
		if k <= 0 {
			continue
		}
		used := (len(eval) / k) * k
		if used == 0 {
			continue
		}
		payload, meta, raw, encodeNs := 0, 0, 0, int64(0)
		if isLZ4Dict {
			payload, meta, raw, encodeNs = batchTotalsLZ4Dict(dict, eval[:used], k, opts.EncodeNsPerRawByte, &concatScratch, &encodedScratch)
		} else if opts.EncoderWorkspace != nil {
			payload, meta, raw, encodeNs = batchTotalsWithEncodeWorkspace(opts.EncoderWorkspace, dict, eval[:used], k, opts.EncodeNsPerRawByte, &concatScratch, &encodedScratch)
		} else if sharedEnc != nil {
			payload, meta, raw, encodeNs = batchTotalsWithEncoder(sharedEnc, eval[:used], k, opts.EncodeNsPerRawByte, &concatScratch, &encodedScratch)
		} else {
			payload, meta, raw, encodeNs = batchTotals(dict, eval[:used], k, opts.EncodeNsPerRawByte)
		}
		if raw == 0 {
			continue
		}
		total := payload + meta
		kr := kScore{
			K:            k,
			payload:      payload,
			meta:         meta,
			raw:          raw,
			totalBytes:   total,
			payloadRatio: float64(payload) / float64(raw),
			totalRatio:   float64(total) / float64(raw),
			encodeNs:     encodeNs,
			records:      used,
		}
		if k == 1 {
			baseline = kr
		}
		scores = append(scores, kr)
	}
	if baseline.raw == 0 {
		return nil
	}
	avgRaw := float64(baseline.raw) / float64(len(eval))
	maxGeomK := 0
	if opts.PointReadTrace || opts.MaxReadAmpFactor > 0 || opts.MaxScratchBytes > 0 {
		geomCodec := valuelog.BlockCodecZSTD
		if isLZ4Dict {
			geomCodec = valuelog.BlockCodecLZ4
		}
		geom := valuelog.ChooseFrameGeometry(valuelog.FrameGeometryBudget{
			Records:          len(eval),
			RawPayloadBytes:  baseline.raw,
			ObservedRatio:    baseline.totalRatio,
			Codec:            geomCodec,
			PointReadTrace:   opts.PointReadTrace,
			MaxReadAmpFactor: opts.MaxReadAmpFactor,
			MaxScratchBytes:  opts.MaxScratchBytes,
		})
		if geom.K > 0 {
			maxGeomK = geom.K
		}
	}
	best := kScore{score: -math.MaxFloat64, K: 1}
	for _, kr := range scores {
		if kr.K == 1 {
			continue
		}
		if kr.raw == 0 {
			continue
		}
		if maxGeomK > 0 && kr.K > maxGeomK {
			continue
		}
		if opts.IoNsPerStoredByte > 0 {
			ioCost := float64(kr.totalBytes) * opts.IoNsPerStoredByte
			encCost := float64(kr.encodeNs)
			// 1x corpus decode cost; point-read amplification is accounted for
			// separately via FrameK / ReadAmpFactor in CompeteCandidates.
			decCost := nsPerByte * float64(kr.raw)
			totalCost := ioCost + encCost + decCost
			if totalCost <= 0 {
				continue
			}
			kr.score = float64(kr.raw) / totalCost
		} else {
			bytesSaved := (float64(baseline.totalBytes)/float64(baseline.raw) - float64(kr.totalBytes)/float64(kr.raw)) * avgRaw
			if bytesSaved < 0 {
				bytesSaved = 0
			}
			decCost := nsPerByte*avgRaw + 1.0
			if decCost <= 0 {
				decCost = 1
			}
			encCost := float64(kr.encodeNs)/float64(kr.records) + 1.0
			kr.score = bytesSaved / (decCost + encCost)
		}
		if best.score < 0 || kr.score > best.score*1.02 || (math.Abs(kr.score-best.score) <= best.score*0.02 && kr.K < best.K) {
			best = kr
		}
	}
	if best.K == 1 {
		best = baseline
	}
	encodeNsEstimate := int64(0)
	if best.records > 0 {
		encodeNsEstimate = best.encodeNs / int64(best.records)
	}
	var holdoutBase NoDictHoldoutBaseline
	if best.K > 0 && best.records > 0 && best.records <= len(eval) {
		holdoutBase = evaluateBestNoDictHoldoutOptions(
			eval[:best.records],
			best.K,
			opts.EncodeNsPerRawByte,
			opts.DecodeNsPerRawByte,
			opts.Stream,
			opts.Objective,
			&concatScratch,
			&encodedScratch,
		)
	}
	evalSamplesCount := best.records
	if evalSamplesCount <= 0 {
		evalSamplesCount = len(eval)
	}
	holdoutAvgRaw := avgRaw
	if best.records > 0 && best.raw > 0 {
		holdoutAvgRaw = float64(best.raw) / float64(best.records)
	}
	return &ActiveProfile{
		DictHash:                  xxhash.Sum64(dict),
		DictBytes:                 len(dict),
		Dict:                      dict,
		DictCodec:                 dictCodecName,
		K:                         best.K,
		PayloadRatio:              best.payloadRatio,
		TotalRatio:                best.totalRatio,
		SingleSampleRatio:         baseline.payloadRatio,
		DecodeNsEstimate:          projectDecodeNs(nsPerByte, holdoutAvgRaw, opts.DecodeNsPerRawByte <= 0),
		EncodeNsEstimate:          encodeNsEstimate,
		AvgSampleBytes:            int(holdoutAvgRaw),
		Samples:                   evalSamplesCount,
		Timestamp:                 time.Now(),
		HoldoutRawBytes:           int64(best.raw),
		HoldoutDictStoredBytes:    int64(best.totalBytes),
		HoldoutBestNoDictBytes:    holdoutBase.StoredBytes,
		HoldoutBestNoDictCodec:    holdoutBase.Codec,
		HoldoutBestNoDictEncodeNs: holdoutBase.EncodeNs,
		HoldoutBestNoDictDecodeNs: holdoutBase.DecodeNs,
		HoldoutLegacyRatio:        best.totalRatio,
	}
}

func valueLogFrameMetaBytes(k int) int64 {
	return int64(valuelog.HeaderSize + valuelog.BlockGroupMetadataBytes(k))
}

const byteSplit4MinBytes = 256

func byteSplit4MSB(src, dst []byte) []byte {
	n := len(src)
	if cap(dst) < n {
		dst = make([]byte, n)
	} else {
		dst = dst[:n]
	}
	elems := n >> 2
	p0 := dst[0:elems]
	p1 := dst[elems : elems*2]
	p2 := dst[elems*2 : elems*3]
	p3 := dst[elems*3 : elems*4]
	for i := 0; i < elems; i++ {
		off := i << 2
		p0[i] = src[off+3]
		p1[i] = src[off+2]
		p2[i] = src[off+1]
		p3[i] = src[off]
	}
	return dst
}

func byteUnsplit4MSB(src, dst []byte) []byte {
	n := len(src)
	if cap(dst) < n {
		dst = make([]byte, n)
	} else {
		dst = dst[:n]
	}
	elems := n >> 2
	p0 := src[0:elems]
	p1 := src[elems : elems*2]
	p2 := src[elems*2 : elems*3]
	p3 := src[elems*3 : elems*4]
	for i := 0; i < elems; i++ {
		off := i << 2
		dst[off+3] = p0[i]
		dst[off+2] = p1[i]
		dst[off+1] = p2[i]
		dst[off] = p3[i]
	}
	return dst
}

func evaluateBestNoDictHoldout(samples [][]byte, k int, encodeNsPerRawByte, decodeNsPerRawByte float64, concatScratch, encodedScratch *[]byte) NoDictHoldoutBaseline {
	return evaluateBestNoDictHoldoutOptions(
		samples,
		k,
		encodeNsPerRawByte,
		decodeNsPerRawByte,
		compresspolicy.StreamValueVLog,
		compresspolicy.ObjectiveBalanced,
		concatScratch,
		encodedScratch,
	)
}

// evaluateBestNoDictHoldoutOptions encodes the exact same held-out groups
// (samples[:used], k) with every registered stream-legal non-dictionary block
// codec (Raw, Snappy, LZ4, MinLZ, ZSTD, and ZSTDByteSplit4 when 4B-aligned),
// charging the exact same per-frame framing metadata used by batchTotals* and
// selecting the winner with compresspolicy.CompeteCandidates using 1x corpus
// EncodeNs and DecodeNs.
func evaluateBestNoDictHoldoutOptions(
	samples [][]byte,
	k int,
	encodeNsPerRawByte float64,
	decodeNsPerRawByte float64,
	stream compresspolicy.StreamClass,
	obj compresspolicy.CompetitionObjective,
	concatScratch *[]byte,
	encodedScratch *[]byte,
) NoDictHoldoutBaseline {
	if k <= 0 {
		return NoDictHoldoutBaseline{Codec: "raw"}
	}
	n := (len(samples) / k) * k
	if n == 0 {
		return NoDictHoldoutBaseline{Codec: "raw"}
	}
	samples = samples[:n]
	batches := n / k
	metaPerBatch := valueLogFrameMetaBytes(k)

	var (
		rawTotal    int64
		snappyTotal int64
		lz4Total    int64
		minlzTotal  int64
		zstdTotal   int64
		bs4Total    int64

		snappyEncNs int64
		lz4EncNs    int64
		minlzEncNs  int64
		zstdEncNs   int64
		bs4EncNs    int64
		bs4Eligible = true
	)
	zEnc, zErr := zstd.NewWriter(nil,
		zstd.WithEncoderLevel(zstd.SpeedFastest),
		zstd.WithEncoderConcurrency(1),
		zstd.WithEncoderCRC(false),
	)
	if zErr == nil && zEnc != nil {
		defer zEnc.Close()
	}

	buf := *concatScratch
	enc := *encodedScratch
	var bs4Buf []byte
	for b := 0; b < batches; b++ {
		start := b * k
		end := start + k
		total := 0
		for i := start; i < end; i++ {
			total += len(samples[i])
		}
		rawTotal += int64(total)
		if total < byteSplit4MinBytes || total&3 != 0 {
			bs4Eligible = false
		}
		if cap(buf) < total {
			buf = make([]byte, total)
		} else {
			buf = buf[:total]
		}
		pos := 0
		for i := start; i < end; i++ {
			copy(buf[pos:], samples[i])
			pos += len(samples[i])
		}

		// Snappy (via s2 Snappy-compatible wire encoding, matching valuelog).
		if need := s2.MaxEncodedLen(total); need >= 0 {
			if cap(enc) < need {
				enc = make([]byte, need)
			}
			t0 := time.Now()
			out := s2.EncodeSnappy(enc[:need], buf)
			if encodeNsPerRawByte <= 0 {
				snappyEncNs += time.Since(t0).Nanoseconds()
			}
			snappyTotal += int64(len(out)) + metaPerBatch
		} else {
			snappyTotal += int64(total) + metaPerBatch
		}

		// MinLZ using valuelog's calibrated 64 KiB SIMD crossover.
		level := valuelog.MinLZEncodeLevel(total)
		if need := minlz.MaxEncodedLen(total); need >= 0 {
			if cap(enc) < need {
				enc = make([]byte, need)
			}
			t0 := time.Now()
			out, err := minlz.Encode(enc[:need], buf, level)
			if encodeNsPerRawByte <= 0 {
				minlzEncNs += time.Since(t0).Nanoseconds()
			}
			if err == nil {
				minlzTotal += int64(len(out)) + metaPerBatch
			} else {
				minlzTotal += int64(total) + metaPerBatch
			}
		} else {
			minlzTotal += int64(total) + metaPerBatch
		}

		// LZ4 block.
		bound := lz4.CompressBlockBound(total)
		if cap(enc) < bound {
			enc = make([]byte, bound)
		}
		t0 := time.Now()
		sz, err := lz4.CompressBlock(buf, enc[:bound], nil)
		if encodeNsPerRawByte <= 0 {
			lz4EncNs += time.Since(t0).Nanoseconds()
		}
		if err == nil && sz > 0 {
			lz4Total += int64(sz) + metaPerBatch
		} else {
			lz4Total += int64(total) + metaPerBatch
		}

		// ZSTD without dictionary.
		if zEnc != nil {
			t0 := time.Now()
			zOut := zEnc.EncodeAll(buf, enc[:0])
			if encodeNsPerRawByte <= 0 {
				zstdEncNs += time.Since(t0).Nanoseconds()
			}
			zstdTotal += int64(len(zOut)) + metaPerBatch
		} else {
			zstdTotal += int64(total) + metaPerBatch
		}

		// ZSTDByteSplit4 (when every batch is >=256 B and 4-byte aligned).
		if bs4Eligible && zEnc != nil {
			t0 := time.Now()
			bs4Buf = byteSplit4MSB(buf, bs4Buf)
			zOut := zEnc.EncodeAll(bs4Buf, enc[:0])
			if encodeNsPerRawByte <= 0 {
				bs4EncNs += time.Since(t0).Nanoseconds()
			}
			bs4Total += int64(len(zOut)) + metaPerBatch
		}
	}
	*concatScratch = buf[:0]
	*encodedScratch = enc[:0]

	if encodeNsPerRawByte > 0 {
		est := int64(float64(rawTotal) * encodeNsPerRawByte)
		snappyEncNs, minlzEncNs, lz4EncNs, zstdEncNs, bs4EncNs = est, est, est, est, est
	}

	type baseCandidate struct {
		codec  valuelog.BlockCodec
		name   string
		stored int64
		encNs  int64
	}
	possible := []baseCandidate{
		{codec: valuelog.BlockCodecSnappy, name: "snappy", stored: snappyTotal, encNs: snappyEncNs},
		{codec: valuelog.BlockCodecMinLZ, name: "minlz", stored: minlzTotal, encNs: minlzEncNs},
		{codec: valuelog.BlockCodecLZ4, name: "lz4", stored: lz4Total, encNs: lz4EncNs},
		{codec: valuelog.BlockCodecZSTD, name: "zstd", stored: zstdTotal, encNs: zstdEncNs},
	}
	if bs4Eligible && bs4Total > 0 {
		possible = append(possible, baseCandidate{
			codec:  valuelog.BlockCodecZSTDByteSplit4,
			name:   "zstd_bytesplit4",
			stored: bs4Total,
			encNs:  bs4EncNs,
		})
	}

	byCodec := make(map[valuelog.BlockCodec]NoDictHoldoutBaseline, len(possible)+1)
	byCodec[valuelog.BlockCodecNone] = NoDictHoldoutBaseline{
		Codec:       "raw",
		StoredBytes: rawTotal,
		RawBytes:    rawTotal,
	}
	obs := make([]compresspolicy.CandidateObservation, 0, len(possible)+1)
	obs = append(obs, compresspolicy.CandidateObservation{
		ID:                 compresspolicy.CandidateID{Codec: valuelog.BlockCodecNone},
		RawBytes:           rawTotal,
		StoredPayloadBytes: rawTotal,
		SampleCount:        uint64(n),
		FrameK:             1,
		ReadAmpFactor:      1.0,
	})
	for _, cand := range possible {
		if cand.stored >= rawTotal {
			continue
		}
		nsPerByte := decodeNsPerRawByte
		if nsPerByte <= 0 {
			nsPerByte = noDictDecodeCostEstimate(cand.name, samples, k, concatScratch, encodedScratch)
		}
		var decNs int64
		if nsPerByte > 0 {
			// 1x corpus decode cost; point-read amplification is carried by ReadAmpFactor.
			decNs = projectDecodeNs(nsPerByte, float64(rawTotal), decodeNsPerRawByte <= 0)
		}
		byCodec[cand.codec] = NoDictHoldoutBaseline{
			Codec:       cand.name,
			StoredBytes: cand.stored,
			RawBytes:    rawTotal,
			EncodeNs:    cand.encNs,
			DecodeNs:    decNs,
		}
		obs = append(obs, compresspolicy.CandidateObservation{
			ID:                 compresspolicy.CandidateID{Codec: cand.codec},
			RawBytes:           rawTotal,
			StoredPayloadBytes: cand.stored,
			EncodeNs:           cand.encNs,
			DecodeNs:           decNs,
			SampleCount:        uint64(n),
			FrameK:             k,
			ReadAmpFactor:      float64(k),
		})
	}

	// Compare all eligible non-dict codecs using CompeteCandidates. When no
	// explicit objective is provided (default ObjectiveBalanced), evaluate
	// against the strongest net-bytes no-dict baseline so a dictionary cannot
	// claim byte savings that a plain no-dict codec already achieves, while
	// preserving exact 1x EncodeNs and DecodeNs for admission competition.
	baseObj := obj
	intent := compresspolicy.Intent{
		Goal:   compresspolicy.GoalAuto,
		Stream: stream,
	}
	if baseObj == compresspolicy.ObjectiveBalanced {
		baseObj = compresspolicy.ObjectiveNetBytesCold
		intent.Goal = compresspolicy.GoalStorageDense
	}
	if len(obs) > 1 {
		if res, err := compresspolicy.CompeteCandidates(intent, stream, baseObj, compresspolicy.CompetitionLimits{}, 0, obs); err == nil {
			if winner, ok := byCodec[res.Winner.Codec]; ok && res.Winner.Codec != valuelog.BlockCodecNone {
				return winner
			}
		}
	}
	best := byCodec[valuelog.BlockCodecNone]
	for _, cand := range obs {
		if cand.ID.Codec == valuelog.BlockCodecNone {
			continue
		}
		if b, ok := byCodec[cand.ID.Codec]; ok && b.StoredBytes < best.StoredBytes {
			best = b
		}
	}
	return best
}

func noDictDecodeCostEstimate(codec string, samples [][]byte, k int, concatScratch, encodedScratch *[]byte) float64 {
	if k <= 0 || len(samples) == 0 || codec == "" || codec == "raw" {
		return 0
	}
	n := (len(samples) / k) * k
	if n == 0 {
		return 0
	}
	batches := n / k
	buf := *concatScratch
	enc := *encodedScratch

	var zEnc *zstd.Encoder
	var zDec *zstd.Decoder
	if codec == "zstd" || codec == "zstd_bytesplit4" {
		var err error
		zEnc, err = zstd.NewWriter(nil,
			zstd.WithEncoderLevel(zstd.SpeedFastest),
			zstd.WithEncoderConcurrency(1),
			zstd.WithEncoderCRC(false),
		)
		if err != nil || zEnc == nil {
			return 0
		}
		defer zEnc.Close()
		zDec, err = zstd.NewReader(nil)
		if err != nil || zDec == nil {
			return 0
		}
		defer zDec.Close()
	}

	type encodedBatch struct {
		data   []byte
		rawLen int
	}
	encodedBatches := make([]encodedBatch, 0, batches)
	totalRaw := 0
	maxRawLen := 0
	var bs4Buf []byte
	for b := 0; b < batches; b++ {
		if totalRaw >= maxDecodeCostBytes && len(encodedBatches) > 0 {
			break
		}
		start := b * k
		end := start + k
		total := 0
		for i := start; i < end; i++ {
			total += len(samples[i])
		}
		if total == 0 {
			continue
		}
		if cap(buf) < total {
			buf = make([]byte, total)
		} else {
			buf = buf[:total]
		}
		pos := 0
		for i := start; i < end; i++ {
			copy(buf[pos:], samples[i])
			pos += len(samples[i])
		}

		var out []byte
		ok := false
		switch codec {
		case "snappy":
			if need := s2.MaxEncodedLen(total); need >= 0 {
				if cap(enc) < need {
					enc = make([]byte, need)
				}
				out = s2.EncodeSnappy(enc[:need], buf)
				ok = len(out) > 0
			}
		case "minlz":
			level := valuelog.MinLZEncodeLevel(total)
			if need := minlz.MaxEncodedLen(total); need >= 0 {
				if cap(enc) < need {
					enc = make([]byte, need)
				}
				var err error
				out, err = minlz.Encode(enc[:need], buf, level)
				ok = err == nil && len(out) > 0
			}
		case "lz4":
			bound := lz4.CompressBlockBound(total)
			if cap(enc) < bound {
				enc = make([]byte, bound)
			}
			sz, err := lz4.CompressBlock(buf, enc[:bound], nil)
			if err == nil && sz > 0 {
				out = enc[:sz]
				ok = true
			}
		case "zstd":
			out = zEnc.EncodeAll(buf, enc[:0])
			ok = len(out) > 0
		case "zstd_bytesplit4":
			if total >= byteSplit4MinBytes && total&3 == 0 {
				bs4Buf = byteSplit4MSB(buf, bs4Buf)
				out = zEnc.EncodeAll(bs4Buf, enc[:0])
				ok = len(out) > 0
			}
		}
		if !ok {
			continue
		}
		encodedBatches = append(encodedBatches, encodedBatch{
			data:   append([]byte(nil), out...),
			rawLen: total,
		})
		totalRaw += total
		if total > maxRawLen {
			maxRawLen = total
		}
	}
	*concatScratch = buf[:0]
	*encodedScratch = enc[:0]
	if totalRaw == 0 || len(encodedBatches) == 0 {
		return 0
	}

	outBuf := make([]byte, maxRawLen)
	var unsplitBuf []byte
	decodedRaw := 0
	started := time.Now()
	for _, eb := range encodedBatches {
		dst := outBuf[:eb.rawLen]
		switch codec {
		case "snappy":
			if dec, err := s2.Decode(dst, eb.data); err == nil && len(dec) > 0 {
				_ = dec[0]
				decodedRaw += eb.rawLen
			}
		case "minlz":
			if dec, err := minlz.Decode(dst, eb.data); err == nil && len(dec) > 0 {
				_ = dec[0]
				decodedRaw += eb.rawLen
			}
		case "lz4":
			if decN, err := lz4.UncompressBlock(eb.data, dst); err == nil && decN > 0 {
				_ = dst[0]
				decodedRaw += eb.rawLen
			}
		case "zstd":
			if dec, err := zDec.DecodeAll(eb.data, dst[:0]); err == nil && len(dec) > 0 {
				_ = dec[0]
				decodedRaw += eb.rawLen
			}
		case "zstd_bytesplit4":
			if dec, err := zDec.DecodeAll(eb.data, dst[:0]); err == nil && len(dec) == eb.rawLen {
				unsplitBuf = byteUnsplit4MSB(dec, unsplitBuf)
				if len(unsplitBuf) > 0 {
					_ = unsplitBuf[0]
				}
				decodedRaw += eb.rawLen
			}
		}
	}
	elapsed := time.Since(started).Nanoseconds()
	if decodedRaw == 0 {
		return 0
	}
	return measuredDecodeNsPerByte(elapsed, decodedRaw)
}

// A bounded decode pass can finish within one clock tick. Charge at least
// one nanosecond for the whole pass, not for each byte.
func measuredDecodeNsPerByte(elapsedNs int64, decodedRaw int) float64 {
	return float64(max(1, elapsedNs)) / float64(decodedRaw)
}

// projectDecodeNs computes 1x decode nanoseconds for rawBytes (no K multiplier).
// Point-read amplification from grouped K is carried separately via FrameK and
// ReadAmpFactor in compresspolicy.CompeteCandidates.
func projectDecodeNs(nsPerByte float64, rawBytes float64, measured bool) int64 {
	ns := int64(nsPerByte * rawBytes)
	// The per-record projection can truncate to zero even with a positive
	// pass duration. Preserve exact truncation for deterministic overrides.
	if measured && ns == 0 && nsPerByte > 0 && rawBytes > 0 {
		return 1
	}
	return ns
}

func gcdInt(a, b int) int {
	if a < 0 {
		a = -a
	}
	if b < 0 {
		b = -b
	}
	for b != 0 {
		a, b = b, a%b
	}
	return a
}

func lcmInt(a, b int) int {
	if a <= 0 || b <= 0 {
		return 0
	}
	g := gcdInt(a, b)
	if g == 0 {
		return 0
	}
	q := a / g
	if q > math.MaxInt/b {
		return 0
	}
	return q * b
}

// evalDictOnHoldout evaluates an existing dictionary (e.g. the current active
// incumbent) on the exact same held-out corpus used for a candidate profile.
func evalDictOnHoldout(dict []byte, k int, samples [][]byte, encodeWS *zstd.DictEncodeWorkspace, encodeNsPerRawByte float64, concatScratch, encodedScratch *[]byte) (storedBytes, rawBytes, encodeNs int64, ok bool) {
	if len(dict) == 0 || len(samples) == 0 {
		return 0, 0, 0, false
	}
	if k <= 0 {
		k = 1
	}
	used := (len(samples) / k) * k
	if used == 0 {
		k = 1
		used = len(samples)
	}
	var payload, meta, raw int
	if encodeWS != nil {
		payload, meta, raw, encodeNs = batchTotalsWithEncodeWorkspace(encodeWS, dict, samples[:used], k, encodeNsPerRawByte, concatScratch, encodedScratch)
	} else {
		payload, meta, raw, encodeNs = batchTotals(dict, samples[:used], k, encodeNsPerRawByte)
	}
	if raw <= 0 || payload <= 0 {
		return 0, 0, 0, false
	}
	return int64(payload + meta), int64(raw), encodeNs, true
}

// evalDictOnHoldoutExact evaluates dict over every record in samples using
// complete groups of k plus one trailing partial group for any remainder so
// incumbent and candidate comparisons always cover identical records.
func evalDictOnHoldoutExact(dict []byte, k int, samples [][]byte, encodeWS *zstd.DictEncodeWorkspace, encodeNsPerRawByte float64, concatScratch, encodedScratch *[]byte) (storedBytes, rawBytes, encodeNs int64, ok bool) {
	if len(dict) == 0 || len(samples) == 0 {
		return 0, 0, 0, false
	}
	if k <= 0 {
		k = 1
	}
	full := (len(samples) / k) * k
	var totalStored, totalRaw, totalEnc int64
	if full > 0 {
		s, r, e, okFull := evalDictOnHoldout(dict, k, samples[:full], encodeWS, encodeNsPerRawByte, concatScratch, encodedScratch)
		if !okFull {
			return 0, 0, 0, false
		}
		totalStored += s
		totalRaw += r
		totalEnc += e
	}
	if rem := len(samples) - full; rem > 0 {
		s, r, e, okRem := evalDictOnHoldout(dict, rem, samples[full:], encodeWS, encodeNsPerRawByte, concatScratch, encodedScratch)
		if !okRem {
			return 0, 0, 0, false
		}
		totalStored += s
		totalRaw += r
		totalEnc += e
	}
	if totalRaw <= 0 {
		return 0, 0, 0, false
	}
	return totalStored, totalRaw, totalEnc, true
}

func resolveCandidateK(candidateK []int) []int {
	if len(candidateK) == 0 {
		return normalizeCandidateK([]int{1, 2, 4, 8, 16, 32})
	}
	return normalizeCandidateK(candidateK)
}

func maxCandidateK(ks []int) int {
	maxK := 1
	for _, k := range ks {
		if k > maxK {
			maxK = k
		}
	}
	return maxK
}

func chooseKEvalSamples(samples [][]byte, ks []int) ([][]byte, int64) {
	minEvalSamples := minChooseKEvalSamples
	if maxK := maxCandidateK(ks); maxK*2 > minEvalSamples {
		minEvalSamples = maxK * 2
	}
	return boundEvalSamples(samples, maxChooseKEvalSamples, maxChooseKEvalBytes, minEvalSamples)
}

func boundEvalSamples(samples [][]byte, maxSamples int, maxBytes int64, minSamples int) ([][]byte, int64) {
	eval := samples
	if maxSamples > 0 && len(eval) > maxSamples {
		eval = evenlySampleRecords(eval, maxSamples)
	}
	var rawTotal int64
	for _, v := range eval {
		rawTotal += int64(len(v))
	}
	if rawTotal == 0 || maxBytes <= 0 || rawTotal <= maxBytes {
		return eval, rawTotal
	}
	if minSamples < 1 {
		minSamples = 1
	}
	if minSamples > len(eval) {
		minSamples = len(eval)
	}
	avgSampleBytes := rawTotal / int64(len(eval))
	if avgSampleBytes < 1 {
		avgSampleBytes = 1
	}
	targetSamples := int(maxBytes / avgSampleBytes)
	if targetSamples < minSamples {
		targetSamples = minSamples
	}
	if targetSamples < len(eval) {
		eval = evenlySampleRecords(eval, targetSamples)
		rawTotal = 0
		for _, v := range eval {
			rawTotal += int64(len(v))
		}
	}
	return eval, rawTotal
}

func normalizeCandidateK(values []int) []int {
	if len(values) == 0 {
		return values
	}
	out := make([]int, 0, len(values)+1)
	seen := make(map[int]struct{}, len(values)+1)
	add := func(v int) {
		if v <= 0 {
			return
		}
		if _, ok := seen[v]; ok {
			return
		}
		seen[v] = struct{}{}
		out = append(out, v)
	}
	add(1)
	for _, v := range values {
		add(v)
	}
	return out
}

func batchTotals(dict []byte, samples [][]byte, k int, encodeNsPerRawByte float64) (payload int, meta int, raw int, encodeNs int64) {
	if k <= 0 {
		return 0, 0, 0, 0
	}
	n := (len(samples) / k) * k
	if n == 0 {
		return 0, 0, 0, 0
	}
	samples = samples[:n]
	var enc *zstd.Encoder
	var err error
	if dict != nil {
		enc, err = zstd.NewWriter(nil,
			zstd.WithEncoderDict(dict),
			zstd.WithEncoderLevel(zstd.SpeedFastest),
			zstd.WithEncoderConcurrency(1),
			zstd.WithEncoderCRC(false),
		)
	} else {
		enc, err = zstd.NewWriter(nil,
			zstd.WithEncoderLevel(zstd.SpeedFastest),
			zstd.WithEncoderConcurrency(1),
			zstd.WithEncoderCRC(false),
		)
	}
	if err != nil {
		return 0, 0, 0, 0
	}
	defer enc.Close()
	var concatScratch []byte
	var encodedScratch []byte
	return batchTotalsWithEncoder(enc, samples, k, encodeNsPerRawByte, &concatScratch, &encodedScratch)
}

func batchTotalsWithEncoder(enc *zstd.Encoder, samples [][]byte, k int, encodeNsPerRawByte float64, concatScratch *[]byte, encodedScratch *[]byte) (payload int, meta int, raw int, encodeNs int64) {
	if enc == nil || k <= 0 {
		return 0, 0, 0, 0
	}
	n := (len(samples) / k) * k
	if n == 0 {
		return 0, 0, 0, 0
	}
	samples = samples[:n]
	batches := n / k
	buf := *concatScratch
	encoded := *encodedScratch
	started := time.Now()
	for b := 0; b < batches; b++ {
		start := b * k
		end := start + k
		total := 0
		for i := start; i < end; i++ {
			raw += len(samples[i])
			total += len(samples[i])
		}
		if cap(buf) < total {
			buf = make([]byte, total)
		} else {
			buf = buf[:total]
		}
		pos := 0
		for i := start; i < end; i++ {
			copy(buf[pos:], samples[i])
			pos += len(samples[i])
		}
		encoded = enc.EncodeAll(buf, encoded[:0])
		payload += len(encoded)
		// Account for full on-disk framing overhead using authoritative valuelog constants.
		meta += int(valueLogFrameMetaBytes(k))
	}
	if encodeNsPerRawByte > 0 {
		encodeNs = int64(float64(raw) * encodeNsPerRawByte)
	} else {
		encodeNs = time.Since(started).Nanoseconds()
	}
	*concatScratch = buf[:0]
	*encodedScratch = encoded[:0]
	return payload, meta, raw, encodeNs
}

func batchTotalsLZ4Dict(dict []byte, samples [][]byte, k int, encodeNsPerRawByte float64, concatScratch *[]byte, encodedScratch *[]byte) (payload int, meta int, raw int, encodeNs int64) {
	if len(dict) == 0 || k <= 0 {
		return 0, 0, 0, 0
	}
	n := (len(samples) / k) * k
	if n == 0 {
		return 0, 0, 0, 0
	}
	samples = samples[:n]
	batches := n / k
	metaPerBatch := int(valueLogFrameMetaBytes(k))
	buf := *concatScratch
	encoded := *encodedScratch
	var comp lz4.Compressor
	started := time.Now()
	for b := 0; b < batches; b++ {
		start := b * k
		end := start + k
		total := 0
		for i := start; i < end; i++ {
			raw += len(samples[i])
			total += len(samples[i])
		}
		if cap(buf) < total {
			buf = make([]byte, total)
		} else {
			buf = buf[:total]
		}
		pos := 0
		for i := start; i < end; i++ {
			copy(buf[pos:], samples[i])
			pos += len(samples[i])
		}
		bound := lz4.CompressBlockBound(total)
		if cap(encoded) < bound {
			encoded = make([]byte, bound)
		}
		sz, err := comp.CompressBlockWithDict(buf, encoded[:bound], dict)
		if err != nil || sz <= 0 {
			return 0, 0, 0, 0
		}
		payload += sz
		meta += metaPerBatch
	}
	if encodeNsPerRawByte > 0 {
		encodeNs = int64(float64(raw) * encodeNsPerRawByte)
	} else {
		encodeNs = time.Since(started).Nanoseconds()
	}
	*concatScratch = buf[:0]
	*encodedScratch = encoded[:0]
	return payload, meta, raw, encodeNs
}

func batchTotalsWithEncodeWorkspace(ws *zstd.DictEncodeWorkspace, dict []byte, samples [][]byte, k int, encodeNsPerRawByte float64, concatScratch *[]byte, encodedScratch *[]byte) (payload int, meta int, raw int, encodeNs int64) {
	if ws == nil || k <= 0 {
		return 0, 0, 0, 0
	}
	n := (len(samples) / k) * k
	if n == 0 {
		return 0, 0, 0, 0
	}
	samples = samples[:n]
	batches := n / k
	buf := *concatScratch
	encoded := *encodedScratch
	started := time.Now()
	for b := 0; b < batches; b++ {
		start := b * k
		end := start + k
		total := 0
		for i := start; i < end; i++ {
			raw += len(samples[i])
			total += len(samples[i])
		}
		if cap(buf) < total {
			buf = make([]byte, total)
		} else {
			buf = buf[:total]
		}
		pos := 0
		for i := start; i < end; i++ {
			copy(buf[pos:], samples[i])
			pos += len(samples[i])
		}
		var err error
		encoded, err = ws.EncodeAllWithDict(buf, encoded[:0], dict, zstd.SpeedFastest)
		if err != nil {
			return 0, 0, 0, 0
		}
		payload += len(encoded)
		// Account for full on-disk framing overhead using authoritative valuelog constants.
		meta += int(valueLogFrameMetaBytes(k))
	}
	if encodeNsPerRawByte > 0 {
		encodeNs = int64(float64(raw) * encodeNsPerRawByte)
	} else {
		encodeNs = time.Since(started).Nanoseconds()
	}
	*concatScratch = buf[:0]
	*encodedScratch = encoded[:0]
	return payload, meta, raw, encodeNs
}

func decodeCostEstimate(dict []byte, samples [][]byte, encodeWS *zstd.DictEncodeWorkspace) float64 {
	eval, _ := boundEvalSamples(samples, maxDecodeCostSamples, maxDecodeCostBytes, minDecodeCostSamples)
	n := len(eval)
	if n == 0 {
		return 0
	}
	totalRaw := 0
	var encoded []byte
	encodedFrames := make([][]byte, 0, n)
	if encodeWS != nil {
		for i := 0; i < n; i++ {
			totalRaw += len(eval[i])
			var err error
			encoded, err = encodeWS.EncodeAllWithDict(eval[i], encoded[:0], dict, zstd.SpeedFastest)
			if err != nil {
				return 0
			}
			encodedFrames = append(encodedFrames, append([]byte(nil), encoded...))
		}
	} else {
		enc, err := zstd.NewWriter(nil,
			zstd.WithEncoderDict(dict),
			zstd.WithEncoderLevel(zstd.SpeedFastest),
			zstd.WithEncoderConcurrency(1),
			zstd.WithEncoderCRC(false),
		)
		if err != nil {
			return 0
		}
		defer enc.Close()
		for i := 0; i < n; i++ {
			totalRaw += len(eval[i])
			encoded = enc.EncodeAll(eval[i], encoded[:0])
			encodedFrames = append(encodedFrames, append([]byte(nil), encoded...))
		}
	}
	dec, err := zstd.NewReader(nil, zstd.WithDecoderDicts(dict))
	if err != nil {
		return 0
	}
	defer dec.Close()

	var out []byte
	decodedRaw := 0
	start := time.Now()
	for i := 0; i < n; i++ {
		if decOut, decErr := dec.DecodeAll(encodedFrames[i], out[:0]); decErr == nil && len(decOut) > 0 {
			out = decOut
			_ = out[0]
			decodedRaw += len(eval[i])
		}
	}
	elapsed := time.Since(start)
	if totalRaw == 0 || decodedRaw == 0 {
		return 0
	}
	return measuredDecodeNsPerByte(elapsed.Nanoseconds(), decodedRaw)
}

func decodeCostEstimateLZ4(dict []byte, samples [][]byte) float64 {
	eval, _ := boundEvalSamples(samples, maxDecodeCostSamples, maxDecodeCostBytes, minDecodeCostSamples)
	n := len(eval)
	if n == 0 || len(dict) == 0 {
		return 0
	}
	type encodedFrame struct {
		data   []byte
		rawLen int
	}
	var comp lz4.Compressor
	var encoded []byte
	encodedFrames := make([]encodedFrame, 0, n)
	maxRaw := 0
	for i := 0; i < n; i++ {
		rawLen := len(eval[i])
		if rawLen == 0 {
			continue
		}
		bound := lz4.CompressBlockBound(rawLen)
		if cap(encoded) < bound {
			encoded = make([]byte, bound)
		}
		sz, err := comp.CompressBlockWithDict(eval[i], encoded[:bound], dict)
		if err != nil || sz <= 0 {
			continue
		}
		encodedFrames = append(encodedFrames, encodedFrame{
			data:   append([]byte(nil), encoded[:sz]...),
			rawLen: rawLen,
		})
		if rawLen > maxRaw {
			maxRaw = rawLen
		}
	}
	if len(encodedFrames) == 0 || maxRaw == 0 {
		return 0
	}
	outBuf := make([]byte, maxRaw)
	decodedRaw := 0
	start := time.Now()
	for _, f := range encodedFrames {
		dst := outBuf[:f.rawLen]
		if decN, err := lz4.UncompressBlockWithDict(f.data, dst, dict); err == nil && decN == f.rawLen {
			_ = dst[0]
			decodedRaw += f.rawLen
		}
	}
	elapsed := time.Since(start)
	if decodedRaw == 0 {
		return 0
	}
	return measuredDecodeNsPerByte(elapsed.Nanoseconds(), decodedRaw)
}

func evenlySampleRecords(samples [][]byte, limit int) [][]byte {
	if limit <= 0 || len(samples) <= limit {
		return samples
	}
	out := make([][]byte, 0, limit)
	last := -1
	for i := 0; i < limit; i++ {
		idx := (i * len(samples)) / limit
		if idx >= len(samples) {
			idx = len(samples) - 1
		}
		if idx <= last {
			idx = last + 1
			if idx >= len(samples) {
				idx = len(samples) - 1
			}
		}
		last = idx
		out = append(out, samples[idx])
	}
	return out
}
