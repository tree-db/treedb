package compression

import (
	"math"
	"time"

	"github.com/cespare/xxhash/v2"
	"github.com/pierrec/lz4/v4"
	"github.com/tree-db/compress/zstd"
	"github.com/tree-db/minlz"
)

type ActiveProfile struct {
	DictHash          uint64
	DictBytes         int
	Dict              []byte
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

	nsPerByte := opts.DecodeNsPerRawByte
	if nsPerByte <= 0 {
		nsPerByte = decodeCostEstimate(dict, eval, opts.EncoderWorkspace)
	}
	var sharedEnc *zstd.Encoder
	if opts.EncoderWorkspace == nil {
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
		if opts.EncoderWorkspace != nil {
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
	best := kScore{score: -math.MaxFloat64, K: 1}
	for _, kr := range scores {
		if kr.K == 1 {
			continue
		}
		if kr.raw == 0 {
			continue
		}
		if opts.IoNsPerStoredByte > 0 {
			ioCost := float64(kr.totalBytes) * opts.IoNsPerStoredByte
			encCost := float64(kr.encodeNs)
			totalCost := ioCost + encCost
			if totalCost <= 0 {
				continue
			}
			kr.score = float64(kr.raw) / totalCost
		} else {
			bytesSaved := (float64(baseline.totalBytes)/float64(baseline.raw) - float64(kr.totalBytes)/float64(kr.raw)) * avgRaw
			if bytesSaved < 0 {
				bytesSaved = 0
			}
			decCost := nsPerByte*float64(kr.K)*avgRaw + 1.0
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
		holdoutBase = evaluateBestNoDictHoldout(
			eval[:best.records],
			best.K,
			opts.EncodeNsPerRawByte,
			opts.DecodeNsPerRawByte,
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
		K:                         best.K,
		PayloadRatio:              best.payloadRatio,
		TotalRatio:                best.totalRatio,
		SingleSampleRatio:         baseline.payloadRatio,
		DecodeNsEstimate:          projectDecodeNs(nsPerByte, best.K, holdoutAvgRaw, opts.DecodeNsPerRawByte <= 0),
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

const (
	// Keep in sync with `internal/valuelog/valuelog.go`.
	valueLogHoldoutRecordHeaderBytes = 20 // valuelog.HeaderSize
	valueLogHoldoutFrameHeaderBytes  = 12 // valuelog.FrameHeaderSize
)

func valueLogFrameMetaBytes(k int) int64 {
	return int64(valueLogHoldoutRecordHeaderBytes + valueLogHoldoutFrameHeaderBytes + (k * 8) + ((k + 1) * 4))
}

// evaluateBestNoDictHoldout encodes the exact same held-out groups
// (samples[:used], k) with every non-dictionary block codec available in this
// package (MinLZ, LZ4, ZSTD) plus raw uncompressed bytes, charging the exact
// same per-frame framing metadata used by batchTotals*.
func evaluateBestNoDictHoldout(samples [][]byte, k int, encodeNsPerRawByte, decodeNsPerRawByte float64, concatScratch, encodedScratch *[]byte) NoDictHoldoutBaseline {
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
		rawTotal   int64
		minlzTotal int64
		lz4Total   int64
		zstdTotal  int64
		minlzEncNs int64
		lz4EncNs   int64
		zstdEncNs  int64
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
	for b := 0; b < batches; b++ {
		start := b * k
		end := start + k
		total := 0
		for i := start; i < end; i++ {
			total += len(samples[i])
		}
		rawTotal += int64(total)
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

		// MinLZ (scalar below 64 KiB, SIMD at/above 64 KiB, matching valuelog).
		level := minlz.LevelFastest
		if total >= 64<<10 {
			level = minlz.LevelFastestSIMD
		}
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
	}
	*concatScratch = buf[:0]
	*encodedScratch = enc[:0]

	if encodeNsPerRawByte > 0 {
		est := int64(float64(rawTotal) * encodeNsPerRawByte)
		minlzEncNs, lz4EncNs, zstdEncNs = est, est, est
	}
	best := NoDictHoldoutBaseline{
		Codec:       "raw",
		StoredBytes: rawTotal,
		RawBytes:    rawTotal,
	}
	if minlzTotal < best.StoredBytes {
		best = NoDictHoldoutBaseline{
			Codec:       "minlz",
			StoredBytes: minlzTotal,
			RawBytes:    rawTotal,
			EncodeNs:    minlzEncNs,
		}
	}
	if lz4Total < best.StoredBytes {
		best = NoDictHoldoutBaseline{
			Codec:       "lz4",
			StoredBytes: lz4Total,
			RawBytes:    rawTotal,
			EncodeNs:    lz4EncNs,
		}
	}
	if zstdTotal < best.StoredBytes {
		best = NoDictHoldoutBaseline{
			Codec:       "zstd",
			StoredBytes: zstdTotal,
			RawBytes:    rawTotal,
			EncodeNs:    zstdEncNs,
		}
	}
	if best.Codec != "raw" {
		nsPerByte := decodeNsPerRawByte
		if nsPerByte <= 0 {
			nsPerByte = noDictDecodeCostEstimate(best.Codec, samples, k, concatScratch, encodedScratch)
		}
		if nsPerByte > 0 {
			// Match the dictionary candidate's random-access decode model:
			// reading a record from a K-record frame decodes the entire frame.
			best.DecodeNs = projectDecodeNs(nsPerByte, k, float64(rawTotal), decodeNsPerRawByte <= 0)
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
	if codec == "zstd" {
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
		case "minlz":
			level := minlz.LevelFastest
			if total >= 64<<10 {
				level = minlz.LevelFastestSIMD
			}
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
	decodedRaw := 0
	started := time.Now()
	for _, eb := range encodedBatches {
		dst := outBuf[:eb.rawLen]
		switch codec {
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

func projectDecodeNs(nsPerByte float64, k int, rawBytes float64, measured bool) int64 {
	ns := int64(nsPerByte * float64(k) * rawBytes)
	// The per-record projection can truncate to zero even with a positive
	// pass duration. Preserve exact truncation for deterministic overrides.
	if measured && ns == 0 && nsPerByte > 0 && k > 0 && rawBytes > 0 {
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
		// Account for the full on-disk framing overhead:
		// - record header (CRC/version/flags/txn/bodyLen)
		// - frame header + dict_id + RID table + offsets table
		//
		// NOTE: Keep these constants in sync with `TreeDB/internal/valuelog/valuelog.go`.
		const (
			valueLogRecordHeaderBytes = 20 // valuelog.HeaderSize
			valueLogFrameHeaderBytes  = 12 // valuelog.FrameHeaderSize
		)
		meta += valueLogRecordHeaderBytes + valueLogFrameHeaderBytes + (k * 8) + ((k + 1) * 4)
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
		// Account for the full on-disk framing overhead:
		// - record header (CRC/version/flags/txn/bodyLen)
		// - frame header + dict_id + RID table + offsets table
		//
		// NOTE: Keep these constants in sync with `TreeDB/internal/valuelog/valuelog.go`.
		const (
			valueLogRecordHeaderBytes = 20 // valuelog.HeaderSize
			valueLogFrameHeaderBytes  = 12 // valuelog.FrameHeaderSize
		)
		meta += valueLogRecordHeaderBytes + valueLogFrameHeaderBytes + (k * 8) + ((k + 1) * 4)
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
		return 1.0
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
				return 1.0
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
			return 1.0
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
		return 1.0
	}
	defer dec.Close()

	var out []byte
	start := time.Now()
	for i := 0; i < n; i++ {
		out, _ = dec.DecodeAll(encodedFrames[i], out[:0])
		if len(out) > 0 {
			_ = out[0]
		}
	}
	elapsed := time.Since(start)
	if totalRaw == 0 {
		return 1.0
	}
	return measuredDecodeNsPerByte(elapsed.Nanoseconds(), totalRaw)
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
