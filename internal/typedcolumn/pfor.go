package typedcolumn

import (
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"math/bits"
	"slices"
	"sync"
)

const (
	// pforChunkSize is the fixed element count per Uint32PFOR chunk (except
	// for the final tail chunk when rows % pforChunkSize != 0).
	pforChunkSize = 1024

	uint32PFORVersion   = 1
	uint32PFORVersionV2 = 2
	// uint32PFORHeaderBytes is version (1B) + cardinality (4B LE).
	uint32PFORHeaderBytes = 5
	// uint32PFORChunkBaseHeaderBytes is b (1B) + maxBW (1B).
	uint32PFORChunkBaseHeaderBytes = 2
	// uint32PFORPatchHeaderBytes is patchCount (2B LE), present only when b < maxBW.
	uint32PFORPatchHeaderBytes = 2
	// uint32PFORPatchIndexBytes is idx (2B LE), sufficient for pforChunkSize <= 65536.
	uint32PFORPatchIndexBytes = 2
	// uint32PFORMaxBytesPerElem strictly bounds packed+patch bytes per element
	// for any valid 0 <= b <= maxBW <= 32:
	//   for k = ceil((maxBW-b)/8) in {1..4}, b <= 39-8k, so
	//   ceil(n*b/8) + n*(2+k) <= n*4 + n*3 = 7*n (worst case b=31, maxBW=32).
	uint32PFORMaxBytesPerElem = 7

	// Uint32PFOR v2 per-chunk modes:
	//   0 = Const:      [0x00][val: uvarint]
	//   1 = FOR-PFOR:   [0x01][b: 1B][maxBW: 1B][base: uvarint][if b<maxBW: patchCount 2B LE][packedLowBits][patches]
	//   2 = RLE:        [0x02][base: uvarint][runCount: uvarint][deltas: uvarint*runCount][lengths: uvarint*runCount]
	//   3 = RLE-Packed: [0x03][runCount: uvarint][lenBW: 1B][runVals FOR-PFOR body][packed (runLen-1) in lenBW bits]
	uint32PFORv2ModeConst     byte = 0
	uint32PFORv2ModeFORPFOR   byte = 1
	uint32PFORv2ModeRLE       byte = 2
	uint32PFORv2ModeRLEPacked byte = 3
)

func isValidUint32PFORVersion(v byte) bool {
	return v == uint32PFORVersion || v == uint32PFORVersionV2
}

// maxUint32PFORRawBytesChecked returns the checked worst-case raw payload size
// for EncodingUint32PFOR: 5 + chunks*(2+2) + rows*7.
func maxUint32PFORRawBytesChecked(rows int) (int, error) {
	if rows < 0 {
		return 0, fmt.Errorf("uint32_pfor negative rows=%d", rows)
	}
	if err := validateGranuleDecodeRows(rows); err != nil {
		return 0, err
	}
	chunks := 0
	if rows > 0 {
		chunks = (rows + pforChunkSize - 1) / pforChunkSize
	}
	chunkHeaders, err := checkedMulInt(chunks, uint32PFORChunkBaseHeaderBytes+uint32PFORPatchHeaderBytes, "uint32_pfor chunk header bytes")
	if err != nil {
		return 0, err
	}
	elemBytes, err := checkedMulInt(rows, uint32PFORMaxBytesPerElem, "uint32_pfor element bytes")
	if err != nil {
		return 0, err
	}
	total, err := checkedAddInt(uint32PFORHeaderBytes, chunkHeaders, "uint32_pfor raw bytes")
	if err != nil {
		return 0, err
	}
	return checkedAddInt(total, elemBytes, "uint32_pfor raw bytes")
}

func maxUint32PFORRawBytes(rows int) int {
	n, err := maxUint32PFORRawBytesChecked(rows)
	if err != nil {
		return -1
	}
	return n
}

func errUint32PFORTruncatedHeader() error {
	return errors.New("typedcolumn: uint32_pfor truncated header")
}

func errUint32PFORInvalidVersion(v byte) error {
	return fmt.Errorf("typedcolumn: uint32_pfor invalid version %d", v)
}

func errUint32PFORInvalidCardinality(cardinality uint32) error {
	return fmt.Errorf("typedcolumn: uint32_pfor invalid cardinality %d", cardinality)
}

func errUint32PFORCodeOutOfRange(code uint32, cardinality uint32) error {
	return fmt.Errorf("typedcolumn: uint32_pfor code %d outside cardinality %d", code, cardinality)
}

func errUint32PFORInvalidBitWidth(b int, maxBW int) error {
	return fmt.Errorf("typedcolumn: uint32_pfor invalid bit widths b=%d maxBW=%d", b, maxBW)
}

func errUint32PFORInvalidPatchCount(patchCount int, chunkLen int) error {
	return fmt.Errorf("typedcolumn: uint32_pfor invalid patch count %d for chunk len %d", patchCount, chunkLen)
}

func errUint32PFORInvalidPatchIndex(idx int, prevIdx int, chunkLen int) error {
	return fmt.Errorf("typedcolumn: uint32_pfor invalid patch index %d (prev=%d chunkLen=%d)", idx, prevIdx, chunkLen)
}

func errUint32PFORZeroPatchResidual() error {
	return errors.New("typedcolumn: uint32_pfor zero patch residual")
}

func errUint32PFORNonZeroPadding() error {
	return errors.New("typedcolumn: uint32_pfor non-zero padding bits")
}

func errUint32PFORTruncatedPayload() error {
	return errors.New("typedcolumn: uint32_pfor truncated payload")
}

func errUint32PFORTrailingBytes() error {
	return errors.New("typedcolumn: uint32_pfor trailing bytes")
}

// AssignFrequencyOrderedCodes assigns dense 0..K-1 dictionary codes to the
// unique string values in values, sorted by descending occurrence count with
// ties broken deterministically in ascending byte order.
//
// It returns:
//   - dict: the frequency-ordered unique dictionary values (dict[code] == value).
//   - codes: the remapped uint32 code for each input row (len(codes) == len(values)).
//
// Contract: dictionary code order produced by AssignFrequencyOrderedCodes is
// frequency-based, NOT lexical value order. Callers MUST keep
// DictionaryOrdered = false (preserving ReasonDictionaryOrderUnproven fail-closed
// guards in internal/columnsemantics) whenever frequency ordering is used.
func AssignFrequencyOrderedCodes(values []string) (dict []string, codes []uint32, err error) {
	if len(values) == 0 {
		return nil, nil, nil
	}
	counts := make(map[string]int)
	for _, v := range values {
		counts[v]++
	}
	if len(counts) > maxCodeCardinality {
		return nil, nil, fmt.Errorf("typedcolumn: frequency dictionary cardinality %d exceeds cap %d", len(counts), maxCodeCardinality)
	}
	dict = make([]string, 0, len(counts))
	for v := range counts {
		dict = append(dict, v)
	}
	slices.SortFunc(dict, func(a, b string) int {
		if ca, cb := counts[a], counts[b]; ca != cb {
			return cmp.Compare(cb, ca) // descending frequency
		}
		return cmp.Compare(a, b) // deterministic tie-break
	})
	codeOf := make(map[string]uint32, len(dict))
	for i, v := range dict {
		codeOf[v] = uint32(i)
	}
	codes = make([]uint32, len(values))
	for i, v := range values {
		codes[i] = codeOf[v]
	}
	return dict, codes, nil
}

// EncodeUint32PFOR encodes dictionary codes using chunked Patched Frame-of-Reference
// (Uint32PFOR v1/v2). Wire format:
//
//	header: version (1B = 1 or 2) | cardinality (4B LE)
//
//	v1 chunk:
//	  b (1B) | maxBW (1B) |
//	  [if b < maxBW: patchCount (2B LE)] |
//	  packedLowBits (ceil(chunkLen*b/8) B, LSB-first, zero-padded) |
//	  [if b < maxBW: patchCount * (idx 2B LE | residual ceil((maxBW-b)/8) B LE)]
//
//	v2 chunk (emitted only when strictly smaller than v1 across the granule):
//	  mode (1B):
//	    0 (Const):    val (uvarint)
//	    1 (FOR-PFOR): b (1B) | maxBW (1B) | base (uvarint) |
//	                  [if b < maxBW: patchCount (2B LE)] |
//	                  packedLowBits | [patches]   (encodes uint32(code - base))
//	    2 (RLE):      base (uvarint) | runCount (uvarint) |
//	                  deltas (uvarint * runCount) | lengths (uvarint * runCount)
//
// Patch exceptions are stored strictly sorted by ascending chunk-local index so
// decoding is one tight unpack pass plus one linear patch splice.
func EncodeUint32PFOR(codes []uint32, cardinality uint32) ([]byte, error) {
	return EncodeUint32PFORInto(nil, codes, cardinality)
}

func uvarintLen(u uint64) int {
	switch {
	case u < 1<<7:
		return 1
	case u < 1<<14:
		return 2
	case u < 1<<21:
		return 3
	case u < 1<<28:
		return 4
	case u < 1<<35:
		return 5
	case u < 1<<42:
		return 6
	case u < 1<<49:
		return 7
	case u < 1<<56:
		return 8
	case u < 1<<63:
		return 9
	default:
		return 10
	}
}

type pforChunkPlan struct {
	v1B          int
	v1MaxBW      int
	v1PatchCount int
	v1Cost       int

	v2Mode       byte
	v2Base       uint32
	v2B          int
	v2MaxBW      int
	v2PatchCount int
	v2RunCount   int
	v2LenBW      int
	v2Cost       int
}

var pforChunkPlanSlicePool = sync.Pool{
	New: func() any {
		s := make([]pforChunkPlan, 0, 512)
		return &s
	},
}

func selectPFORParamsForBase(chunk []uint32, base uint32) (bestB, maxBW, bestPatchCount, payloadCost int) {
	chunkLen := len(chunk)
	var hist [33]int
	for _, v := range chunk {
		d := v - base
		bw := bits.Len32(d)
		hist[bw]++
		if bw > maxBW {
			maxBW = bw
		}
	}
	bestB = maxBW
	bestPatchCount = 0
	payloadCost = (chunkLen*maxBW + 7) >> 3
	patchCount := 0
	for b := maxBW - 1; b >= 0; b-- {
		patchCount += hist[b+1]
		packedLen := (chunkLen*b + 7) >> 3
		resBytes := (maxBW - b + 7) >> 3
		cost := uint32PFORPatchHeaderBytes + packedLen + patchCount*(uint32PFORPatchIndexBytes+resBytes)
		if cost < payloadCost {
			payloadCost = cost
			bestB = b
			bestPatchCount = patchCount
		}
	}
	return bestB, maxBW, bestPatchCount, payloadCost
}

func planUint32PFORChunk(chunk []uint32, cardinality uint32) (pforChunkPlan, error) {
	chunkLen := len(chunk)
	var hist0 [33]int
	maxBW0 := 0
	minVal := chunk[0]
	maxVal := chunk[0]
	runs := 1
	prev := chunk[0]
	for _, v := range chunk {
		if v >= cardinality {
			return pforChunkPlan{}, errUint32PFORCodeOutOfRange(v, cardinality)
		}
		if v < minVal {
			minVal = v
		}
		if v > maxVal {
			maxVal = v
		}
		if v != prev {
			runs++
			prev = v
		}
		bw := bits.Len32(v)
		hist0[bw]++
		if bw > maxBW0 {
			maxBW0 = bw
		}
	}

	// Compute v1 (base = 0) optimal cost.
	v1B := maxBW0
	v1PatchCount := 0
	v1PayloadCost := (chunkLen*maxBW0 + 7) >> 3
	patchCount := 0
	for b := maxBW0 - 1; b >= 0; b-- {
		patchCount += hist0[b+1]
		packedLen := (chunkLen*b + 7) >> 3
		resBytes := (maxBW0 - b + 7) >> 3
		cost := uint32PFORPatchHeaderBytes + packedLen + patchCount*(uint32PFORPatchIndexBytes+resBytes)
		if cost < v1PayloadCost {
			v1PayloadCost = cost
			v1B = b
			v1PatchCount = patchCount
		}
	}
	v1Cost := uint32PFORChunkBaseHeaderBytes + v1PayloadCost

	plan := pforChunkPlan{
		v1B:          v1B,
		v1MaxBW:      maxBW0,
		v1PatchCount: v1PatchCount,
		v1Cost:       v1Cost,
		// Default v2 candidate: FOR-PFOR with base=0.
		v2Mode:       uint32PFORv2ModeFORPFOR,
		v2Base:       0,
		v2B:          v1B,
		v2MaxBW:      maxBW0,
		v2PatchCount: v1PatchCount,
		v2Cost:       1 + uint32PFORChunkBaseHeaderBytes + 1 + v1PayloadCost,
	}

	// Candidate A: Constant chunk.
	if minVal == maxVal {
		constCost := 1 + uvarintLen(uint64(minVal))
		if constCost < plan.v2Cost {
			plan.v2Mode = uint32PFORv2ModeConst
			plan.v2Base = minVal
			plan.v2Cost = constCost
		}
		return plan, nil
	}

	// Candidate B: FOR-PFOR with base = minVal (when minVal > 0).
	var minNonZero uint32
	nonZeroCount := 0
	if minVal > 0 {
		bF, maxBWF, pcF, pCostF := selectPFORParamsForBase(chunk, minVal)
		forCost := 1 + uint32PFORChunkBaseHeaderBytes + uvarintLen(uint64(minVal)) + pCostF
		if forCost < plan.v2Cost {
			plan.v2Mode = uint32PFORv2ModeFORPFOR
			plan.v2Base = minVal
			plan.v2B = bF
			plan.v2MaxBW = maxBWF
			plan.v2PatchCount = pcF
			plan.v2Cost = forCost
		}
	} else if v1B >= 8 {
		// Candidate C: Minority-zero clustered band (e.g. 5% ""=0 + 95% clustered URLs/Referers).
		// Only scanned when base-0 PFOR needed >= 8 bits/elem so fast skewed base-0 inputs
		// pay zero extra work.
		for _, v := range chunk {
			if v != 0 {
				nonZeroCount++
				if minNonZero == 0 || v < minNonZero {
					minNonZero = v
				}
			}
		}
		if minNonZero > 0 && nonZeroCount > chunkLen/2 && bits.Len32(maxVal-minNonZero) < v1B {
			bNZ, maxBWNZ, pcNZ, pCostNZ := selectPFORParamsForBase(chunk, minNonZero)
			forCost := 1 + uint32PFORChunkBaseHeaderBytes + uvarintLen(uint64(minNonZero)) + pCostNZ
			if forCost < plan.v2Cost {
				plan.v2Mode = uint32PFORv2ModeFORPFOR
				plan.v2Base = minNonZero
				plan.v2B = bNZ
				plan.v2MaxBW = maxBWNZ
				plan.v2PatchCount = pcNZ
				plan.v2Cost = forCost
			}
		}
	}

	// Candidate D: RLE (varint) — only worth scanning when runs*2+3 < best cost.
	if runs*2+3 < plan.v2Cost {
		rleCost := 1 + uvarintLen(uint64(minVal)) + uvarintLen(uint64(runs))
		prevV := chunk[0]
		runLen := uint64(1)
		rleCost += uvarintLen(uint64(prevV - minVal))
		for _, v := range chunk[1:] {
			if v == prevV {
				runLen++
				continue
			}
			rleCost += uvarintLen(runLen)
			rleCost += uvarintLen(uint64(v - minVal))
			prevV = v
			runLen = 1
			if rleCost >= plan.v2Cost {
				break
			}
		}
		rleCost += uvarintLen(runLen)
		if rleCost < plan.v2Cost {
			plan.v2Mode = uint32PFORv2ModeRLE
			plan.v2Base = minVal
			plan.v2RunCount = runs
			plan.v2Cost = rleCost
		}
	}

	// Candidate E: RLE-Packed (FOR-PFOR run values + bitpacked run lengths).
	// Huge win on clustered session-repeating codes (e.g. avg run 2..16 in a
	// narrow dictionary code band with occasional empty/0 codes).
	if runs < chunkLen*3/4 && runs >= 4 && runs+8 < plan.v2Cost {
		var runVals [pforChunkSize]uint32
		runVals[0] = chunk[0]
		ri := 1
		prevV := chunk[0]
		curLen := uint32(1)
		maxRunLen := uint32(1)
		rvMinNZ := uint32(0)
		rvNZCnt := 0
		if chunk[0] != 0 {
			rvMinNZ = chunk[0]
			rvNZCnt = 1
		}
		for _, v := range chunk[1:] {
			if v == prevV {
				curLen++
				continue
			}
			if curLen > maxRunLen {
				maxRunLen = curLen
			}
			runVals[ri] = v
			ri++
			prevV = v
			curLen = 1
			if v != 0 {
				rvNZCnt++
				if rvMinNZ == 0 || v < rvMinNZ {
					rvMinNZ = v
				}
			}
		}
		if curLen > maxRunLen {
			maxRunLen = curLen
		}
		rvSlice := runVals[:runs]
		lenBW := bits.Len32(maxRunLen - 1)
		packedLensBytes := (runs*lenBW + 7) >> 3
		headerBase := 1 + uvarintLen(uint64(runs)) + 1 + uint32PFORChunkBaseHeaderBytes + packedLensBytes

		tryBase := func(base uint32) {
			bR, maxBWR, pcR, pCostR := selectPFORParamsForBase(rvSlice, base)
			cost := headerBase + uvarintLen(uint64(base)) + pCostR
			if cost < plan.v2Cost {
				plan.v2Mode = uint32PFORv2ModeRLEPacked
				plan.v2Base = base
				plan.v2B = bR
				plan.v2MaxBW = maxBWR
				plan.v2PatchCount = pcR
				plan.v2RunCount = runs
				plan.v2LenBW = lenBW
				plan.v2Cost = cost
			}
		}
		if minVal > 0 {
			tryBase(minVal)
		} else {
			tryBase(0)
			if rvMinNZ > 0 && rvNZCnt > runs/2 && bits.Len32(maxVal-rvMinNZ) < maxBW0 {
				tryBase(rvMinNZ)
			}
		}
	}

	return plan, nil
}

// EncodeUint32PFORInto encodes codes into dst (appending) using Uint32PFOR v1 or v2.
func EncodeUint32PFORInto(dst []byte, codes []uint32, cardinality uint32) ([]byte, error) {
	if err := validateGranuleDecodeRows(len(codes)); err != nil {
		return nil, err
	}
	if cardinality == 0 || cardinality > maxCodeCardinality {
		return nil, errUint32PFORInvalidCardinality(cardinality)
	}
	if len(codes) == 0 {
		var hdr [uint32PFORHeaderBytes]byte
		hdr[0] = uint32PFORVersion
		binary.LittleEndian.PutUint32(hdr[1:5], cardinality)
		return append(dst, hdr[:]...), nil
	}

	numChunks := (len(codes) + pforChunkSize - 1) / pforChunkSize
	var stackPlans [64]pforChunkPlan
	var plans []pforChunkPlan
	var pooledPlans *[]pforChunkPlan
	if numChunks <= len(stackPlans) {
		plans = stackPlans[:numChunks]
	} else {
		pooledPlans = pforChunkPlanSlicePool.Get().(*[]pforChunkPlan)
		if cap(*pooledPlans) < numChunks {
			*pooledPlans = make([]pforChunkPlan, numChunks)
		} else {
			*pooledPlans = (*pooledPlans)[:numChunks]
		}
		plans = *pooledPlans
		defer func() {
			*pooledPlans = (*pooledPlans)[:0]
			pforChunkPlanSlicePool.Put(pooledPlans)
		}()
	}

	totalV1 := uint32PFORHeaderBytes
	totalV2 := uint32PFORHeaderBytes
	for ci := 0; ci < numChunks; ci++ {
		off := ci * pforChunkSize
		end := min(off+pforChunkSize, len(codes))
		plan, err := planUint32PFORChunk(codes[off:end], cardinality)
		if err != nil {
			return nil, err
		}
		plans[ci] = plan
		totalV1 += plan.v1Cost
		totalV2 += plan.v2Cost
	}

	useV2 := totalV2 < totalV1
	wantBytes := totalV1
	version := byte(uint32PFORVersion)
	if useV2 {
		wantBytes = totalV2
		version = uint32PFORVersionV2
	}
	if cap(dst)-len(dst) < wantBytes {
		grown := make([]byte, len(dst), max(len(dst)+wantBytes, cap(dst)*2))
		copy(grown, dst)
		dst = grown
	}

	var hdr [uint32PFORHeaderBytes]byte
	hdr[0] = version
	binary.LittleEndian.PutUint32(hdr[1:5], cardinality)
	dst = append(dst, hdr[:]...)

	if !useV2 {
		for ci := 0; ci < numChunks; ci++ {
			off := ci * pforChunkSize
			end := min(off+pforChunkSize, len(codes))
			p := plans[ci]
			dst = emitUint32PFORChunkPayload(dst, codes[off:end], 0, p.v1B, p.v1MaxBW, p.v1PatchCount, false)
		}
		return dst, nil
	}

	for ci := 0; ci < numChunks; ci++ {
		off := ci * pforChunkSize
		end := min(off+pforChunkSize, len(codes))
		chunk := codes[off:end]
		p := plans[ci]
		switch p.v2Mode {
		case uint32PFORv2ModeConst:
			dst = append(dst, uint32PFORv2ModeConst)
			dst = appendUvarintFast(dst, uint64(p.v2Base))
		case uint32PFORv2ModeFORPFOR:
			dst = append(dst, uint32PFORv2ModeFORPFOR)
			dst = emitUint32PFORChunkPayload(dst, chunk, p.v2Base, p.v2B, p.v2MaxBW, p.v2PatchCount, true)
		case uint32PFORv2ModeRLE:
			dst = append(dst, uint32PFORv2ModeRLE)
			dst = appendUvarintFast(dst, uint64(p.v2Base))
			dst = appendUvarintFast(dst, uint64(p.v2RunCount))
			prev := chunk[0]
			dst = appendUvarintFast(dst, uint64(prev-p.v2Base))
			for _, v := range chunk[1:] {
				if v != prev {
					dst = appendUvarintFast(dst, uint64(v-p.v2Base))
					prev = v
				}
			}
			prev = chunk[0]
			runLen := uint64(1)
			for _, v := range chunk[1:] {
				if v == prev {
					runLen++
					continue
				}
				dst = appendUvarintFast(dst, runLen)
				prev = v
				runLen = 1
			}
			dst = appendUvarintFast(dst, runLen)
		case uint32PFORv2ModeRLEPacked:
			var runVals [pforChunkSize]uint32
			var runLenM1 [pforChunkSize]uint32
			runVals[0] = chunk[0]
			ri := 0
			prev := chunk[0]
			curLen := uint32(1)
			for _, v := range chunk[1:] {
				if v == prev {
					curLen++
					continue
				}
				runLenM1[ri] = curLen - 1
				ri++
				runVals[ri] = v
				prev = v
				curLen = 1
			}
			runLenM1[ri] = curLen - 1
			rc := ri + 1
			dst = append(dst, uint32PFORv2ModeRLEPacked)
			dst = appendUvarintFast(dst, uint64(rc))
			dst = append(dst, byte(p.v2LenBW))
			dst = emitUint32PFORChunkPayload(dst, runVals[:rc], p.v2Base, p.v2B, p.v2MaxBW, p.v2PatchCount, true)
			dst = packUint32Bits(dst, runLenM1[:rc], p.v2LenBW)
		}
	}
	return dst, nil
}

func emitUint32PFORChunkPayload(dst []byte, chunk []uint32, base uint32, bestB, maxBW, bestPatchCount int, writeBase bool) []byte {
	dst = append(dst, byte(bestB), byte(maxBW))
	if writeBase {
		dst = appendUvarintFast(dst, uint64(base))
	}
	var shifted [pforChunkSize]uint32
	src := chunk
	if base != 0 {
		for i, v := range chunk {
			shifted[i] = v - base
		}
		src = shifted[:len(chunk)]
	}
	if bestB == maxBW {
		return packUint32Bits(dst, src, bestB)
	}
	var pcntBuf [2]byte
	binary.LittleEndian.PutUint16(pcntBuf[:], uint16(bestPatchCount))
	dst = append(dst, pcntBuf[:]...)
	dst = packUint32Bits(dst, src, bestB)

	resBits := maxBW - bestB
	resBytes := (resBits + 7) >> 3
	mask := uint32((uint64(1) << bestB) - 1)
	var patchBuf [2 + 4]byte
	for i, v := range src {
		if v > mask {
			res := v >> bestB
			binary.LittleEndian.PutUint16(patchBuf[0:2], uint16(i))
			binary.LittleEndian.PutUint32(patchBuf[2:6], res)
			dst = append(dst, patchBuf[:2+resBytes]...)
		}
	}
	return dst
}

// DecodeUint32PFOR decodes a Uint32PFOR v1 or v2 payload of rows elements, returning
// the decoded codes and the header cardinality. All invariants are validated
// fail-closed.
func DecodeUint32PFOR(raw []byte, rows int) ([]uint32, uint32, error) {
	return DecodeUint32PFORInto(nil, raw, rows)
}

// DecodeUint32PFORInto decodes a Uint32PFOR v1 or v2 payload of rows elements into
// dst, returning the resized slice and the header cardinality.
func DecodeUint32PFORInto(dst []uint32, raw []byte, rows int) ([]uint32, uint32, error) {
	if err := validateGranuleDecodeRows(rows); err != nil {
		return nil, 0, err
	}
	if len(raw) < uint32PFORHeaderBytes {
		return nil, 0, errUint32PFORTruncatedHeader()
	}
	version := raw[0]
	if !isValidUint32PFORVersion(version) {
		return nil, 0, errUint32PFORInvalidVersion(version)
	}
	cardinality := binary.LittleEndian.Uint32(raw[1:5])
	if cardinality == 0 || cardinality > maxCodeCardinality {
		return nil, 0, errUint32PFORInvalidCardinality(cardinality)
	}
	out := ensureUint32Len(dst, rows)
	pos := uint32PFORHeaderBytes

	if version == uint32PFORVersionV2 {
		for off := 0; off < rows; off += pforChunkSize {
			chunkLen := min(pforChunkSize, rows-off)
			var err error
			pos, err = decodeUint32PFORv2Chunk(out[off:off+chunkLen], raw, pos, cardinality)
			if err != nil {
				return nil, 0, err
			}
		}
		if pos != len(raw) {
			return nil, 0, errUint32PFORTrailingBytes()
		}
		return out, cardinality, nil
	}

	for off := 0; off < rows; off += pforChunkSize {
		chunkLen := min(pforChunkSize, rows-off)
		var err error
		pos, err = decodeUint32PFORBaseChunk(out[off:off+chunkLen], raw, pos, 0, cardinality)
		if err != nil {
			return nil, 0, err
		}
	}

	if pos != len(raw) {
		return nil, 0, errUint32PFORTrailingBytes()
	}
	return out, cardinality, nil
}

func decodeUint32PFORBaseChunk(dstChunk []uint32, raw []byte, pos int, base uint32, cardinality uint32) (int, error) {
	if len(raw)-pos < uint32PFORChunkBaseHeaderBytes {
		return 0, errUint32PFORTruncatedPayload()
	}
	b := int(raw[pos])
	maxBW := int(raw[pos+1])
	pos += uint32PFORChunkBaseHeaderBytes
	if b > 32 || maxBW > 32 || maxBW < b {
		return 0, errUint32PFORInvalidBitWidth(b, maxBW)
	}
	return decodeUint32PFORPackedBody(dstChunk, raw, pos, b, maxBW, base, cardinality)
}

func decodeUint32PFORPackedBody(dstChunk []uint32, raw []byte, pos int, b, maxBW int, base uint32, cardinality uint32) (int, error) {
	chunkLen := len(dstChunk)
	packedLen := (chunkLen*b + 7) >> 3

	if b == maxBW {
		if len(raw)-pos < packedLen {
			return 0, errUint32PFORTruncatedPayload()
		}
		if err := unpackUint32Bits(dstChunk, raw[pos:pos+packedLen], b); err != nil {
			return 0, err
		}
		pos += packedLen
	} else {
		if len(raw)-pos < uint32PFORPatchHeaderBytes {
			return 0, errUint32PFORTruncatedPayload()
		}
		patchCount := int(binary.LittleEndian.Uint16(raw[pos : pos+2]))
		pos += uint32PFORPatchHeaderBytes
		if patchCount <= 0 || patchCount > chunkLen {
			return 0, errUint32PFORInvalidPatchCount(patchCount, chunkLen)
		}
		resBits := maxBW - b
		resBytes := (resBits + 7) >> 3
		patchEntryBytes := uint32PFORPatchIndexBytes + resBytes
		patchBytes := patchCount * patchEntryBytes
		if len(raw)-pos < packedLen {
			return 0, errUint32PFORTruncatedPayload()
		}
		if err := unpackUint32Bits(dstChunk, raw[pos:pos+packedLen], b); err != nil {
			return 0, err
		}
		pos += packedLen
		if len(raw)-pos < patchBytes {
			return 0, errUint32PFORTruncatedPayload()
		}
		prevIdx := -1
		for p := 0; p < patchCount; p++ {
			idx := int(binary.LittleEndian.Uint16(raw[pos : pos+2]))
			pos += 2
			if idx >= chunkLen || idx <= prevIdx {
				return 0, errUint32PFORInvalidPatchIndex(idx, prevIdx, chunkLen)
			}
			prevIdx = idx
			var res uint32
			switch resBytes {
			case 1:
				res = uint32(raw[pos])
			case 2:
				res = uint32(binary.LittleEndian.Uint16(raw[pos : pos+2]))
			case 3:
				res = uint32(raw[pos]) | uint32(raw[pos+1])<<8 | uint32(raw[pos+2])<<16
			case 4:
				res = binary.LittleEndian.Uint32(raw[pos : pos+4])
			}
			pos += resBytes
			if res == 0 {
				return 0, errUint32PFORZeroPatchResidual()
			}
			if resBits < 32 && res >= (uint32(1)<<resBits) {
				return 0, errUint32PFORNonZeroPadding()
			}
			dstChunk[idx] |= res << b
		}
	}

	// Skip per-element range/wrap check only when bit width proves that
	// base + maxOffset < cardinality with zero uint32 wraparound.
	// When base > 0 and needsRangeCheck is true, reject any offset greater than
	// cardinality-1-base except the exact minority-zero sentinel (-base, which
	// wraps to code 0); this prevents wraparound to nonzero codes below base
	// (e.g. base=2, card=4, off=0xffffffff -> code=1).
	needsRangeCheck := maxBW == 32 || uint64(base)+((uint64(1)<<maxBW)-1) >= uint64(cardinality)
	if base == 0 {
		if needsRangeCheck {
			for _, v := range dstChunk {
				if v >= cardinality {
					return 0, errUint32PFORCodeOutOfRange(v, cardinality)
				}
			}
		}
		return pos, nil
	}
	if !needsRangeCheck {
		for i := range dstChunk {
			dstChunk[i] += base
		}
		return pos, nil
	}
	maxOff := cardinality - 1 - base
	zeroSentinel := -base
	for i, off := range dstChunk {
		if off > maxOff && off != zeroSentinel {
			return 0, errUint32PFORCodeOutOfRange(off+base, cardinality)
		}
		dstChunk[i] = off + base
	}
	return pos, nil
}

func fillConstantUint32(dst []uint32, val uint32) {
	n := len(dst)
	if n == 0 {
		return
	}
	_ = dst[n-1]
	i := 0
	for ; i+3 < n; i += 4 {
		dst[i] = val
		dst[i+1] = val
		dst[i+2] = val
		dst[i+3] = val
	}
	for ; i < n; i++ {
		dst[i] = val
	}
}

func decodeUint32PFORv2Chunk(dstChunk []uint32, raw []byte, pos int, cardinality uint32) (int, error) {
	if pos >= len(raw) {
		return 0, errUint32PFORTruncatedPayload()
	}
	mode := raw[pos]
	pos++
	switch mode {
	case uint32PFORv2ModeConst:
		val64, n, ok := readUvarintFast(raw, pos)
		if !ok {
			return 0, errUint32PFORTruncatedPayload()
		}
		pos += n
		if val64 >= uint64(cardinality) {
			return 0, errUint32PFORCodeOutOfRange(uint32(val64), cardinality)
		}
		fillConstantUint32(dstChunk, uint32(val64))
		return pos, nil

	case uint32PFORv2ModeFORPFOR:
		if len(raw)-pos < uint32PFORChunkBaseHeaderBytes {
			return 0, errUint32PFORTruncatedPayload()
		}
		b := int(raw[pos])
		maxBW := int(raw[pos+1])
		pos += uint32PFORChunkBaseHeaderBytes
		if b > 32 || maxBW > 32 || maxBW < b {
			return 0, errUint32PFORInvalidBitWidth(b, maxBW)
		}
		base64, n, ok := readUvarintFast(raw, pos)
		if !ok {
			return 0, errUint32PFORTruncatedPayload()
		}
		pos += n
		if base64 >= uint64(cardinality) {
			return 0, errUint32PFORCodeOutOfRange(uint32(base64), cardinality)
		}
		return decodeUint32PFORPackedBody(dstChunk, raw, pos, b, maxBW, uint32(base64), cardinality)

	case uint32PFORv2ModeRLE:
		chunkLen := len(dstChunk)
		base64, n, ok := readUvarintFast(raw, pos)
		if !ok {
			return 0, errUint32PFORTruncatedPayload()
		}
		pos += n
		if base64 >= uint64(cardinality) {
			return 0, errUint32PFORCodeOutOfRange(uint32(base64), cardinality)
		}
		rc64, n, ok := readUvarintFast(raw, pos)
		if !ok {
			return 0, errUint32PFORTruncatedPayload()
		}
		pos += n
		if rc64 == 0 || rc64 > uint64(chunkLen) {
			return 0, errUint32PFORTruncatedPayload()
		}
		runCount := int(rc64)
		var runVals [pforChunkSize]uint32
		for r := 0; r < runCount; r++ {
			delta64, vn, vok := readUvarintFast(raw, pos)
			if !vok {
				return 0, errUint32PFORTruncatedPayload()
			}
			pos += vn
			if delta64 > uint64(cardinality)-1-base64 {
				return 0, errUint32PFORCodeOutOfRange(uint32(base64+delta64), cardinality)
			}
			runVals[r] = uint32(base64 + delta64)
		}
		filled := 0
		for r := 0; r < runCount; r++ {
			rl64, ln, lok := readUvarintFast(raw, pos)
			if !lok || rl64 == 0 || rl64 > uint64(chunkLen-filled) {
				return 0, errUint32PFORTruncatedPayload()
			}
			pos += ln
			end := filled + int(rl64)
			fillConstantUint32(dstChunk[filled:end], runVals[r])
			filled = end
		}
		if filled != chunkLen {
			return 0, errUint32PFORTruncatedPayload()
		}
		return pos, nil

	case uint32PFORv2ModeRLEPacked:
		chunkLen := len(dstChunk)
		rc64, n, ok := readUvarintFast(raw, pos)
		if !ok {
			return 0, errUint32PFORTruncatedPayload()
		}
		pos += n
		if rc64 == 0 || rc64 > uint64(chunkLen) {
			return 0, errUint32PFORTruncatedPayload()
		}
		runCount := int(rc64)
		if pos >= len(raw) {
			return 0, errUint32PFORTruncatedPayload()
		}
		lenBW := int(raw[pos])
		pos++
		if lenBW > 10 {
			return 0, errUint32PFORInvalidBitWidth(lenBW, 10)
		}
		if len(raw)-pos < uint32PFORChunkBaseHeaderBytes {
			return 0, errUint32PFORTruncatedPayload()
		}
		b := int(raw[pos])
		maxBW := int(raw[pos+1])
		pos += uint32PFORChunkBaseHeaderBytes
		if b > 32 || maxBW > 32 || maxBW < b {
			return 0, errUint32PFORInvalidBitWidth(b, maxBW)
		}
		base64, n, ok := readUvarintFast(raw, pos)
		if !ok {
			return 0, errUint32PFORTruncatedPayload()
		}
		pos += n
		if base64 >= uint64(cardinality) {
			return 0, errUint32PFORCodeOutOfRange(uint32(base64), cardinality)
		}
		var runVals [pforChunkSize]uint32
		var err error
		pos, err = decodeUint32PFORPackedBody(runVals[:runCount], raw, pos, b, maxBW, uint32(base64), cardinality)
		if err != nil {
			return 0, err
		}
		packedLensBytes := (runCount*lenBW + 7) >> 3
		if len(raw)-pos < packedLensBytes {
			return 0, errUint32PFORTruncatedPayload()
		}
		var runLenM1 [pforChunkSize]uint32
		if err := unpackUint32Bits(runLenM1[:runCount], raw[pos:pos+packedLensBytes], lenBW); err != nil {
			return 0, err
		}
		pos += packedLensBytes
		filled := 0
		for r := 0; r < runCount; r++ {
			rl := int(runLenM1[r]) + 1
			if rl > chunkLen-filled {
				return 0, errUint32PFORTruncatedPayload()
			}
			end := filled + rl
			fillConstantUint32(dstChunk[filled:end], runVals[r])
			filled = end
		}
		if filled != chunkLen {
			return 0, errUint32PFORTruncatedPayload()
		}
		return pos, nil

	default:
		return 0, fmt.Errorf("typedcolumn: uint32_pfor invalid v2 chunk mode %d", mode)
	}
}

// validateUint32PFORPackedBody validates framing, padding, patches, and
// range/wrap bounds for a packed PFOR/FOR-PFOR body without expanding codes
// when the bit-width bound proves all values are in range.
func validateUint32PFORPackedBody(raw []byte, pos int, count int, b, maxBW int, base uint32, cardinality uint32, scratch *[pforChunkSize]uint32) (int, error) {
	needsRangeCheck := maxBW == 32 || uint64(base)+((uint64(1)<<maxBW)-1) >= uint64(cardinality)
	if needsRangeCheck {
		return decodeUint32PFORPackedBody(scratch[:count], raw, pos, b, maxBW, base, cardinality)
	}
	packedLen := (count*b + 7) >> 3
	if b == maxBW {
		if len(raw)-pos < packedLen {
			return 0, errUint32PFORTruncatedPayload()
		}
		if remBits := (count * b) & 7; remBits != 0 && packedLen > 0 {
			if raw[pos+packedLen-1]>>remBits != 0 {
				return 0, errUint32PFORNonZeroPadding()
			}
		}
		return pos + packedLen, nil
	}
	if len(raw)-pos < uint32PFORPatchHeaderBytes {
		return 0, errUint32PFORTruncatedPayload()
	}
	patchCount := int(binary.LittleEndian.Uint16(raw[pos : pos+2]))
	pos += uint32PFORPatchHeaderBytes
	if patchCount <= 0 || patchCount > count {
		return 0, errUint32PFORInvalidPatchCount(patchCount, count)
	}
	resBits := maxBW - b
	resBytes := (resBits + 7) >> 3
	patchEntryBytes := uint32PFORPatchIndexBytes + resBytes
	patchBytes := patchCount * patchEntryBytes
	if len(raw)-pos < packedLen {
		return 0, errUint32PFORTruncatedPayload()
	}
	if remBits := (count * b) & 7; remBits != 0 && packedLen > 0 {
		if raw[pos+packedLen-1]>>remBits != 0 {
			return 0, errUint32PFORNonZeroPadding()
		}
	}
	pos += packedLen
	if len(raw)-pos < patchBytes {
		return 0, errUint32PFORTruncatedPayload()
	}
	prevIdx := -1
	for p := 0; p < patchCount; p++ {
		idx := int(binary.LittleEndian.Uint16(raw[pos : pos+2]))
		pos += 2
		if idx >= count || idx <= prevIdx {
			return 0, errUint32PFORInvalidPatchIndex(idx, prevIdx, count)
		}
		prevIdx = idx
		var res uint32
		switch resBytes {
		case 1:
			res = uint32(raw[pos])
		case 2:
			res = uint32(binary.LittleEndian.Uint16(raw[pos : pos+2]))
		case 3:
			res = uint32(raw[pos]) | uint32(raw[pos+1])<<8 | uint32(raw[pos+2])<<16
		case 4:
			res = binary.LittleEndian.Uint32(raw[pos : pos+4])
		}
		pos += resBytes
		if res == 0 {
			return 0, errUint32PFORZeroPatchResidual()
		}
		if resBits < 32 && res >= (uint32(1)<<resBits) {
			return 0, errUint32PFORNonZeroPadding()
		}
	}
	return pos, nil
}

func validateUint32PFORv2Chunk(raw []byte, pos int, chunkLen int, cardinality uint32, scratch *[pforChunkSize]uint32) (int, error) {
	if pos >= len(raw) {
		return 0, errUint32PFORTruncatedPayload()
	}
	mode := raw[pos]
	pos++
	switch mode {
	case uint32PFORv2ModeConst:
		val64, n, ok := readUvarintFast(raw, pos)
		if !ok {
			return 0, errUint32PFORTruncatedPayload()
		}
		pos += n
		if val64 >= uint64(cardinality) {
			return 0, errUint32PFORCodeOutOfRange(uint32(val64), cardinality)
		}
		return pos, nil

	case uint32PFORv2ModeFORPFOR:
		if len(raw)-pos < uint32PFORChunkBaseHeaderBytes {
			return 0, errUint32PFORTruncatedPayload()
		}
		b := int(raw[pos])
		maxBW := int(raw[pos+1])
		pos += uint32PFORChunkBaseHeaderBytes
		if b > 32 || maxBW > 32 || maxBW < b {
			return 0, errUint32PFORInvalidBitWidth(b, maxBW)
		}
		base64, n, ok := readUvarintFast(raw, pos)
		if !ok {
			return 0, errUint32PFORTruncatedPayload()
		}
		pos += n
		if base64 >= uint64(cardinality) {
			return 0, errUint32PFORCodeOutOfRange(uint32(base64), cardinality)
		}
		return validateUint32PFORPackedBody(raw, pos, chunkLen, b, maxBW, uint32(base64), cardinality, scratch)

	case uint32PFORv2ModeRLE:
		base64, n, ok := readUvarintFast(raw, pos)
		if !ok {
			return 0, errUint32PFORTruncatedPayload()
		}
		pos += n
		if base64 >= uint64(cardinality) {
			return 0, errUint32PFORCodeOutOfRange(uint32(base64), cardinality)
		}
		rc64, n, ok := readUvarintFast(raw, pos)
		if !ok {
			return 0, errUint32PFORTruncatedPayload()
		}
		pos += n
		if rc64 == 0 || rc64 > uint64(chunkLen) {
			return 0, errUint32PFORTruncatedPayload()
		}
		runCount := int(rc64)
		maxDelta := uint64(cardinality) - 1 - base64
		for r := 0; r < runCount; r++ {
			delta64, vn, vok := readUvarintFast(raw, pos)
			if !vok {
				return 0, errUint32PFORTruncatedPayload()
			}
			pos += vn
			if delta64 > maxDelta {
				return 0, errUint32PFORCodeOutOfRange(uint32(base64+delta64), cardinality)
			}
		}
		filled := 0
		for r := 0; r < runCount; r++ {
			rl64, ln, lok := readUvarintFast(raw, pos)
			if !lok || rl64 == 0 || rl64 > uint64(chunkLen-filled) {
				return 0, errUint32PFORTruncatedPayload()
			}
			pos += ln
			filled += int(rl64)
		}
		if filled != chunkLen {
			return 0, errUint32PFORTruncatedPayload()
		}
		return pos, nil

	case uint32PFORv2ModeRLEPacked:
		rc64, n, ok := readUvarintFast(raw, pos)
		if !ok {
			return 0, errUint32PFORTruncatedPayload()
		}
		pos += n
		if rc64 == 0 || rc64 > uint64(chunkLen) {
			return 0, errUint32PFORTruncatedPayload()
		}
		runCount := int(rc64)
		if pos >= len(raw) {
			return 0, errUint32PFORTruncatedPayload()
		}
		lenBW := int(raw[pos])
		pos++
		if lenBW > 10 {
			return 0, errUint32PFORInvalidBitWidth(lenBW, 10)
		}
		if len(raw)-pos < uint32PFORChunkBaseHeaderBytes {
			return 0, errUint32PFORTruncatedPayload()
		}
		b := int(raw[pos])
		maxBW := int(raw[pos+1])
		pos += uint32PFORChunkBaseHeaderBytes
		if b > 32 || maxBW > 32 || maxBW < b {
			return 0, errUint32PFORInvalidBitWidth(b, maxBW)
		}
		base64, n, ok := readUvarintFast(raw, pos)
		if !ok {
			return 0, errUint32PFORTruncatedPayload()
		}
		pos += n
		if base64 >= uint64(cardinality) {
			return 0, errUint32PFORCodeOutOfRange(uint32(base64), cardinality)
		}
		var err error
		pos, err = validateUint32PFORPackedBody(raw, pos, runCount, b, maxBW, uint32(base64), cardinality, scratch)
		if err != nil {
			return 0, err
		}
		packedLensBytes := (runCount*lenBW + 7) >> 3
		if len(raw)-pos < packedLensBytes {
			return 0, errUint32PFORTruncatedPayload()
		}
		if lenBW == 0 {
			if runCount != chunkLen {
				return 0, errUint32PFORTruncatedPayload()
			}
			return pos, nil
		}
		if err := unpackUint32Bits(scratch[:runCount], raw[pos:pos+packedLensBytes], lenBW); err != nil {
			return 0, err
		}
		pos += packedLensBytes
		filled := 0
		for r := 0; r < runCount; r++ {
			rl := int(scratch[r]) + 1
			if rl > chunkLen-filled {
				return 0, errUint32PFORTruncatedPayload()
			}
			filled += rl
		}
		if filled != chunkLen {
			return 0, errUint32PFORTruncatedPayload()
		}
		return pos, nil

	default:
		return 0, fmt.Errorf("typedcolumn: uint32_pfor invalid v2 chunk mode %d", mode)
	}
}

func validateUint32PFORV2Chunks(raw []byte, pos int, rows int, cardinality uint32) error {
	var chunkScratch [pforChunkSize]uint32
	for off := 0; off < rows; off += pforChunkSize {
		chunkLen := min(pforChunkSize, rows-off)
		var err error
		pos, err = validateUint32PFORv2Chunk(raw, pos, chunkLen, cardinality, &chunkScratch)
		if err != nil {
			return err
		}
	}
	if pos != len(raw) {
		return errUint32PFORTrailingBytes()
	}
	return nil
}

func packUint32Bits(dst []byte, values []uint32, b int) []byte {
	if b == 0 || len(values) == 0 {
		return dst
	}
	packedLen := (len(values)*b + 7) >> 3
	start := len(dst)
	if cap(dst)-start < packedLen {
		grown := make([]byte, start+packedLen, max(start+packedLen, cap(dst)*2))
		copy(grown, dst)
		dst = grown
	} else {
		dst = dst[:start+packedLen]
	}
	out := dst[start : start+packedLen]
	switch b {
	case 8:
		for i, v := range values {
			out[i] = byte(v)
		}
		return dst
	case 16:
		for i, v := range values {
			binary.LittleEndian.PutUint16(out[i*2:], uint16(v))
		}
		return dst
	case 32:
		for i, v := range values {
			binary.LittleEndian.PutUint32(out[i*4:], v)
		}
		return dst
	}
	mask := uint32((uint64(1) << b) - 1)
	var acc uint64
	var accBits int
	pos := 0
	for _, v := range values {
		acc |= uint64(v&mask) << accBits
		accBits += b
		for accBits >= 8 {
			out[pos] = byte(acc)
			pos++
			acc >>= 8
			accBits -= 8
		}
	}
	if accBits > 0 {
		out[pos] = byte(acc)
	}
	return dst
}

func unpackUint32Bits(dst []uint32, src []byte, b int) error {
	n := len(dst)
	if n == 0 {
		return nil
	}
	if b == 0 {
		clear(dst)
		return nil
	}
	packedLen := (n*b + 7) >> 3
	if len(src) < packedLen {
		return errUint32PFORTruncatedPayload()
	}
	if remBits := (n * b) & 7; remBits != 0 {
		if src[packedLen-1]>>remBits != 0 {
			return errUint32PFORNonZeroPadding()
		}
	}
	switch b {
	case 8:
		i := 0
		for ; i+4 <= n; i += 4 {
			dst[i] = uint32(src[i])
			dst[i+1] = uint32(src[i+1])
			dst[i+2] = uint32(src[i+2])
			dst[i+3] = uint32(src[i+3])
		}
		for ; i < n; i++ {
			dst[i] = uint32(src[i])
		}
		return nil
	case 16:
		i := 0
		for ; i+4 <= n; i += 4 {
			w := binary.LittleEndian.Uint64(src[i*2:])
			dst[i] = uint32(uint16(w))
			dst[i+1] = uint32(uint16(w >> 16))
			dst[i+2] = uint32(uint16(w >> 32))
			dst[i+3] = uint32(uint16(w >> 48))
		}
		for ; i < n; i++ {
			dst[i] = uint32(binary.LittleEndian.Uint16(src[i*2:]))
		}
		return nil
	case 32:
		i := 0
		for ; i+2 <= n; i += 2 {
			w := binary.LittleEndian.Uint64(src[i*4:])
			dst[i] = uint32(w)
			dst[i+1] = uint32(w >> 32)
		}
		for ; i < n; i++ {
			dst[i] = binary.LittleEndian.Uint32(src[i*4:])
		}
		return nil
	}

	mask := uint32((uint64(1) << b) - 1)
	ub := uint(b)
	i := 0
	bitOff := 0
	srcLen := len(src)

	switch {
	case b <= 7:
		// 8 values = 8*b <= 56 bits (exact b bytes): one 64-bit load per 8 values.
		byteOff := 0
		for i+8 <= n && byteOff+8 <= srcLen {
			w := binary.LittleEndian.Uint64(src[byteOff:])
			dst[i] = uint32(w) & mask
			dst[i+1] = uint32(w>>ub) & mask
			dst[i+2] = uint32(w>>(2*ub)) & mask
			dst[i+3] = uint32(w>>(3*ub)) & mask
			dst[i+4] = uint32(w>>(4*ub)) & mask
			dst[i+5] = uint32(w>>(5*ub)) & mask
			dst[i+6] = uint32(w>>(6*ub)) & mask
			dst[i+7] = uint32(w>>(7*ub)) & mask
			byteOff += b
			i += 8
		}
		bitOff = byteOff * 8

	case b <= 15:
		// 8 values = 8*b <= 120 bits (exact b bytes): two 64-bit loads per 8 values.
		// First 4 values start at bit 0 (4*b <= 60 bits); next 4 start at bit 4*b
		// (midShift in {0, 4}, midShift + 4*b <= 64 bits).
		byteOff := 0
		halfBytes := (4 * b) >> 3
		midShift := uint((4 * b) & 7)
		for i+8 <= n && byteOff+halfBytes+8 <= srcLen {
			w0 := binary.LittleEndian.Uint64(src[byteOff:])
			dst[i] = uint32(w0) & mask
			dst[i+1] = uint32(w0>>ub) & mask
			dst[i+2] = uint32(w0>>(2*ub)) & mask
			dst[i+3] = uint32(w0>>(3*ub)) & mask
			w1 := binary.LittleEndian.Uint64(src[byteOff+halfBytes:]) >> midShift
			dst[i+4] = uint32(w1) & mask
			dst[i+5] = uint32(w1>>ub) & mask
			dst[i+6] = uint32(w1>>(2*ub)) & mask
			dst[i+7] = uint32(w1>>(3*ub)) & mask
			byteOff += b
			i += 8
		}
		bitOff = byteOff * 8

	case b <= 24:
		// 2 values = 2*b <= 48 bits (+ up to 7 alignment bits <= 55 <= 64 bits).
		for i+2 <= n && (bitOff>>3)+8 <= srcLen {
			w := binary.LittleEndian.Uint64(src[bitOff>>3:]) >> uint(bitOff&7)
			dst[i] = uint32(w) & mask
			dst[i+1] = uint32(w>>ub) & mask
			bitOff += 2 * b
			i += 2
		}

	default:
		// 25..31 bits (+ up to 7 alignment bits <= 38 <= 64 bits): one load per value.
		for i < n && (bitOff>>3)+8 <= srcLen {
			w := binary.LittleEndian.Uint64(src[bitOff>>3:]) >> uint(bitOff&7)
			dst[i] = uint32(w) & mask
			bitOff += b
			i++
		}
	}

	if i < n {
		pos := bitOff >> 3
		shift := bitOff & 7
		var acc uint64
		var accBits int
		if shift != 0 {
			acc = uint64(src[pos]) >> uint(shift)
			accBits = 8 - shift
			pos++
		}
		for ; i < n; i++ {
			for accBits < b {
				acc |= uint64(src[pos]) << accBits
				pos++
				accBits += 8
			}
			dst[i] = uint32(acc) & mask
			acc >>= ub
			accBits -= b
		}
	}
	return nil
}
