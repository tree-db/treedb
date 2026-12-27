package typedcolumn

import (
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"math/bits"
	"slices"
)

const (
	// pforChunkSize is the fixed element count per Uint32PFOR chunk (except
	// for the final tail chunk when rows % pforChunkSize != 0).
	pforChunkSize = 1024

	uint32PFORVersion = 1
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
)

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
// (Uint32PFOR v1). Wire format:
//
//	header: version (1B = 1) | cardinality (4B LE)
//	chunk:  b (1B) | maxBW (1B) |
//	        [if b < maxBW: patchCount (2B LE)] |
//	        packedLowBits (ceil(chunkLen*b/8) B, LSB-first, zero-padded) |
//	        [if b < maxBW: patchCount * (idx 2B LE | residual ceil((maxBW-b)/8) B LE)]
//
// Patch exceptions are stored strictly sorted by ascending chunk-local index so
// decoding is one tight unpack pass plus one linear patch splice.
func EncodeUint32PFOR(codes []uint32, cardinality uint32) ([]byte, error) {
	return EncodeUint32PFORInto(nil, codes, cardinality)
}

// EncodeUint32PFORInto encodes codes into dst (appending) using Uint32PFOR v1.
func EncodeUint32PFORInto(dst []byte, codes []uint32, cardinality uint32) ([]byte, error) {
	if err := validateGranuleDecodeRows(len(codes)); err != nil {
		return nil, err
	}
	if cardinality == 0 || cardinality > maxCodeCardinality {
		return nil, errUint32PFORInvalidCardinality(cardinality)
	}
	var hdr [uint32PFORHeaderBytes]byte
	hdr[0] = uint32PFORVersion
	binary.LittleEndian.PutUint32(hdr[1:5], cardinality)
	dst = append(dst, hdr[:]...)

	for off := 0; off < len(codes); off += pforChunkSize {
		end := min(off+pforChunkSize, len(codes))
		chunk := codes[off:end]
		var err error
		dst, err = encodeUint32PFORChunk(dst, chunk, cardinality)
		if err != nil {
			return nil, err
		}
	}
	return dst, nil
}

func encodeUint32PFORChunk(dst []byte, chunk []uint32, cardinality uint32) ([]byte, error) {
	chunkLen := len(chunk)
	var hist [33]int
	maxBW := 0
	for _, v := range chunk {
		if v >= cardinality {
			return nil, errUint32PFORCodeOutOfRange(v, cardinality)
		}
		bw := bits.Len32(v)
		hist[bw]++
		if bw > maxBW {
			maxBW = bw
		}
	}

	// Pick optimal b in [0..maxBW] minimizing:
	//   ceil(chunkLen*b/8) + patchHeader + patchCount*(idxBytes + residualBytes)
	// Iterate downward from maxBW so ties prefer fewer patches (faster decode).
	bestB := maxBW
	bestPatchCount := 0
	bestCost := uint32PFORChunkBaseHeaderBytes + ((chunkLen*maxBW + 7) >> 3)
	patchCount := 0
	for b := maxBW - 1; b >= 0; b-- {
		patchCount += hist[b+1]
		packedLen := (chunkLen*b + 7) >> 3
		resBytes := (maxBW - b + 7) >> 3
		cost := uint32PFORChunkBaseHeaderBytes + uint32PFORPatchHeaderBytes + packedLen + patchCount*(uint32PFORPatchIndexBytes+resBytes)
		if cost < bestCost {
			bestCost = cost
			bestB = b
			bestPatchCount = patchCount
		}
	}

	dst = append(dst, byte(bestB), byte(maxBW))
	if bestB == maxBW {
		return packUint32Bits(dst, chunk, bestB), nil
	}

	var pcntBuf [2]byte
	binary.LittleEndian.PutUint16(pcntBuf[:], uint16(bestPatchCount))
	dst = append(dst, pcntBuf[:]...)
	dst = packUint32Bits(dst, chunk, bestB)

	resBits := maxBW - bestB
	resBytes := (resBits + 7) >> 3
	mask := uint32((uint64(1) << bestB) - 1)
	var patchBuf [2 + 4]byte
	for i, v := range chunk {
		if v > mask {
			res := v >> bestB
			binary.LittleEndian.PutUint16(patchBuf[0:2], uint16(i))
			binary.LittleEndian.PutUint32(patchBuf[2:6], res)
			dst = append(dst, patchBuf[:2+resBytes]...)
		}
	}
	return dst, nil
}

// DecodeUint32PFOR decodes a Uint32PFOR v1 payload of rows elements, returning
// the decoded codes and the header cardinality. All invariants are validated
// fail-closed.
func DecodeUint32PFOR(raw []byte, rows int) ([]uint32, uint32, error) {
	return DecodeUint32PFORInto(nil, raw, rows)
}

// DecodeUint32PFORInto decodes a Uint32PFOR v1 payload of rows elements into
// dst, returning the resized slice and the header cardinality.
func DecodeUint32PFORInto(dst []uint32, raw []byte, rows int) ([]uint32, uint32, error) {
	if err := validateGranuleDecodeRows(rows); err != nil {
		return nil, 0, err
	}
	if len(raw) < uint32PFORHeaderBytes {
		return nil, 0, errUint32PFORTruncatedHeader()
	}
	if raw[0] != uint32PFORVersion {
		return nil, 0, errUint32PFORInvalidVersion(raw[0])
	}
	cardinality := binary.LittleEndian.Uint32(raw[1:5])
	if cardinality == 0 || cardinality > maxCodeCardinality {
		return nil, 0, errUint32PFORInvalidCardinality(cardinality)
	}
	out := ensureUint32Len(dst, rows)
	pos := uint32PFORHeaderBytes

	for off := 0; off < rows; off += pforChunkSize {
		chunkLen := min(pforChunkSize, rows-off)
		if len(raw)-pos < uint32PFORChunkBaseHeaderBytes {
			return nil, 0, errUint32PFORTruncatedPayload()
		}
		b := int(raw[pos])
		maxBW := int(raw[pos+1])
		pos += uint32PFORChunkBaseHeaderBytes
		if b > 32 || maxBW > 32 || maxBW < b {
			return nil, 0, errUint32PFORInvalidBitWidth(b, maxBW)
		}

		dstChunk := out[off : off+chunkLen]
		packedLen := (chunkLen*b + 7) >> 3

		if b == maxBW {
			if len(raw)-pos < packedLen {
				return nil, 0, errUint32PFORTruncatedPayload()
			}
			if err := unpackUint32Bits(dstChunk, raw[pos:pos+packedLen], b); err != nil {
				return nil, 0, err
			}
			pos += packedLen
		} else {
			if len(raw)-pos < uint32PFORPatchHeaderBytes {
				return nil, 0, errUint32PFORTruncatedPayload()
			}
			patchCount := int(binary.LittleEndian.Uint16(raw[pos : pos+2]))
			pos += uint32PFORPatchHeaderBytes
			if patchCount <= 0 || patchCount > chunkLen {
				return nil, 0, errUint32PFORInvalidPatchCount(patchCount, chunkLen)
			}
			resBits := maxBW - b
			resBytes := (resBits + 7) >> 3
			patchEntryBytes := uint32PFORPatchIndexBytes + resBytes
			patchBytes := patchCount * patchEntryBytes
			if len(raw)-pos < packedLen {
				return nil, 0, errUint32PFORTruncatedPayload()
			}
			if err := unpackUint32Bits(dstChunk, raw[pos:pos+packedLen], b); err != nil {
				return nil, 0, err
			}
			pos += packedLen
			if len(raw)-pos < patchBytes {
				return nil, 0, errUint32PFORTruncatedPayload()
			}
			prevIdx := -1
			for p := 0; p < patchCount; p++ {
				idx := int(binary.LittleEndian.Uint16(raw[pos : pos+2]))
				pos += 2
				if idx >= chunkLen || idx <= prevIdx {
					return nil, 0, errUint32PFORInvalidPatchIndex(idx, prevIdx, chunkLen)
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
					return nil, 0, errUint32PFORZeroPatchResidual()
				}
				if resBits < 32 && res >= (uint32(1)<<resBits) {
					return nil, 0, errUint32PFORNonZeroPadding()
				}
				dstChunk[idx] |= res << b
			}
		}

		// Every reconstructed element is strictly < (1 << maxBW). When
		// (1 << maxBW) <= cardinality, no element can exceed cardinality-1.
		if maxBW == 32 || (uint32(1)<<maxBW) > cardinality {
			for _, v := range dstChunk {
				if v >= cardinality {
					return nil, 0, errUint32PFORCodeOutOfRange(v, cardinality)
				}
			}
		}
	}

	if pos != len(raw) {
		return nil, 0, errUint32PFORTrailingBytes()
	}
	return out, cardinality, nil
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
		for i := 0; i < n; i++ {
			dst[i] = uint32(src[i])
		}
		return nil
	case 16:
		for i := 0; i < n; i++ {
			dst[i] = uint32(binary.LittleEndian.Uint16(src[i*2:]))
		}
		return nil
	case 32:
		for i := 0; i < n; i++ {
			dst[i] = binary.LittleEndian.Uint32(src[i*4:])
		}
		return nil
	}
	mask := uint32((uint64(1) << b) - 1)
	var acc uint64
	var accBits int
	pos := 0
	for i := 0; i < n; i++ {
		for accBits < b {
			acc |= uint64(src[pos]) << accBits
			pos++
			accBits += 8
		}
		dst[i] = uint32(acc) & mask
		acc >>= b
		accBits -= b
	}
	return nil
}
