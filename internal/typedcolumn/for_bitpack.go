package typedcolumn

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/bits"
)

const (
	forBitpackVersion     = 1
	forBitpackHeaderBytes = 10 // version (1) + bitWidth (1) + minValue (8)
	// forBitpackMaxAutoBitWidth caps automatic selection of EncodingFORBitpack
	// to values that save at least 1 byte/row (>=12.5%) over EncodingRawInt64.
	// Above 56 bits/row, bitpacking saves <12.5% while giving up 8-byte
	// alignment, zero-copy direct views, and SIMD unpack kernels. Explicit
	// EncodingFORBitpack requests continue to support all bit widths 0..64.
	forBitpackMaxAutoBitWidth = 56
)

// forBitpackBeneficial reports whether EncodingFORBitpack is strictly smaller
// than raw 8-byte int64 storage and within forBitpackMaxAutoBitWidth.
func forBitpackBeneficial(minVal, maxVal int64, rows int) bool {
	if rows <= 0 {
		return false
	}
	if bits.Len64(uint64(maxVal)-uint64(minVal)) > forBitpackMaxAutoBitWidth {
		return false
	}
	return forBitpackEncodedBytes(minVal, maxVal, rows) < rows*8
}

// forBitpackEncodedBytes returns the exact uncompressed byte size of an
// EncodingFORBitpack payload for rows int64 values spanning [minVal, maxVal].
func forBitpackEncodedBytes(minVal, maxVal int64, rows int) int {
	if rows <= 0 {
		return 0
	}
	span := uint64(maxVal) - uint64(minVal)
	bw := bits.Len64(span)
	if bw == 0 {
		return forBitpackHeaderBytes
	}
	return forBitpackHeaderBytes + (rows*bw+7)/8
}

func maxFORBitpackRawBytes(rows int) int {
	if rows <= 0 {
		return 0
	}
	return forBitpackHeaderBytes + rows*8
}

func maxFORBitpackRawBytesChecked(rows int) (int, error) {
	if rows <= 0 {
		return 0, nil
	}
	payloadBytes, err := checkedMulInt(rows, 8, "for_bitpack payload bytes")
	if err != nil {
		return 0, err
	}
	return checkedAddInt(forBitpackHeaderBytes, payloadBytes, "for_bitpack raw bytes")
}

// encodeFORBitpack encodes values into the v1 Frame-of-Reference bit-packed
// format:
//
//	[version:1B = 1][bitWidth:1B in 0..64][minValue:8B LE int64][packed offsets]
//
// Each element stores uint64(v) - uint64(minValue) using bitWidth LSB-first
// bits, which is exact across the full int64 range [math.MinInt64, math.MaxInt64].
func encodeFORBitpack(dst []byte, values []int64) []byte {
	n := len(values)
	if n == 0 {
		return dst[:0]
	}
	minVal, maxVal := minMax(values)
	span := uint64(maxVal) - uint64(minVal)
	bitWidth := uint8(bits.Len64(span))
	payloadBytes := 0
	if bitWidth > 0 {
		payloadBytes = (n*int(bitWidth) + 7) / 8
	}
	totalBytes := forBitpackHeaderBytes + payloadBytes
	if cap(dst) < totalBytes {
		dst = make([]byte, totalBytes)
	} else {
		dst = dst[:totalBytes]
	}
	dst[0] = forBitpackVersion
	dst[1] = bitWidth
	binary.LittleEndian.PutUint64(dst[2:10], uint64(minVal))
	if bitWidth > 0 {
		packDeltaBitpackBlock(dst[forBitpackHeaderBytes:], values, minVal, bitWidth)
	}
	return dst
}

func parseFORBitpackHeader(raw []byte, rows int) (uint8, int64, []byte, error) {
	if err := validateGranuleDecodeRows(rows); err != nil {
		return 0, 0, nil, err
	}
	if rows == 0 {
		if len(raw) != 0 {
			return 0, 0, nil, errFORBitpackTrailingBytes()
		}
		return 0, 0, nil, nil
	}
	if len(raw) < forBitpackHeaderBytes {
		return 0, 0, nil, errFORBitpackTruncatedHeader()
	}
	if raw[0] != forBitpackVersion {
		return 0, 0, nil, errFORBitpackInvalidVersion(raw[0])
	}
	bitWidth := raw[1]
	if bitWidth > 64 {
		return 0, 0, nil, errFORBitpackInvalidBitWidth(bitWidth)
	}
	minVal := int64(binary.LittleEndian.Uint64(raw[2:10]))
	payloadBytes := 0
	if bitWidth > 0 {
		payloadBytes = (rows*int(bitWidth) + 7) / 8
	}
	wantLen := forBitpackHeaderBytes + payloadBytes
	if len(raw) < wantLen {
		return 0, 0, nil, errFORBitpackTruncatedPayload()
	}
	if len(raw) > wantLen {
		return 0, 0, nil, errFORBitpackTrailingBytes()
	}
	payload := raw[forBitpackHeaderBytes:]
	if bitWidth > 0 {
		if remBits := uint(((uint64(rows) & 7) * uint64(bitWidth)) & 7); remBits != 0 {
			if payload[len(payload)-1]&^byte((1<<remBits)-1) != 0 {
				return 0, 0, nil, errFORBitpackNonZeroPadding()
			}
		}
	}
	return bitWidth, minVal, payload, nil
}

func forBitpackMaxOffset(minVal int64) uint64 {
	return uint64(math.MaxInt64) - uint64(minVal)
}

func forBitpackNeedsWrapCheck(minVal int64, bitWidth uint8) bool {
	if bitWidth == 0 {
		return false
	}
	maxAllowed := forBitpackMaxOffset(minVal)
	if bitWidth == 64 {
		return maxAllowed != math.MaxUint64
	}
	maxRepresentable := (uint64(1) << bitWidth) - 1
	return maxRepresentable > maxAllowed
}

func validateFORBitpackOffsets(payload []byte, rows int, bitWidth uint8, minVal int64) error {
	if !forBitpackNeedsWrapCheck(minVal, bitWidth) || rows == 0 {
		return nil
	}
	var buf [256]int64
	byteOff := 0
	for row := 0; row < rows; row += len(buf) {
		n := rows - row
		if n > len(buf) {
			n = len(buf)
		}
		chunkBytes := (n*int(bitWidth) + 7) / 8
		unpackDeltaBitpackValues(buf[:n], payload[byteOff:byteOff+chunkBytes], n, bitWidth, minVal)
		byteOff += chunkBytes
		for _, v := range buf[:n] {
			if v < minVal {
				return errFORBitpackOffsetOverflow()
			}
		}
	}
	return nil
}

func decodeFORBitpack(dst []int64, raw []byte, rows int) ([]int64, error) {
	bitWidth, minVal, payload, err := parseFORBitpackHeader(raw, rows)
	if err != nil {
		return nil, err
	}
	if rows == 0 {
		return dst[:0], nil
	}
	out := dst[:0]
	if cap(out) < rows {
		out = make([]int64, rows)
	} else {
		out = out[:rows]
	}
	if bitWidth == 0 {
		fillConstantInt64(out, minVal)
		return out, nil
	}
	unpackDeltaBitpackValues(out, payload, rows, bitWidth, minVal)
	if forBitpackNeedsWrapCheck(minVal, bitWidth) {
		for _, v := range out {
			if v < minVal {
				return nil, errFORBitpackOffsetOverflow()
			}
		}
	}
	return out, nil
}

func fillConstantInt64(dst []int64, val int64) {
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

func decodeFORBitpackAt(raw []byte, rows int, row int) (int64, error) {
	if row < 0 || row >= rows {
		return 0, fmt.Errorf("typedcolumn: row %d outside granule rows=%d", row, rows)
	}
	bitWidth, minVal, payload, err := parseFORBitpackHeader(raw, rows)
	if err != nil {
		return 0, err
	}
	var u uint64
	switch bitWidth {
	case 0:
		return minVal, nil
	case 8:
		u = uint64(payload[row])
	case 16:
		u = uint64(binary.LittleEndian.Uint16(payload[row*2:]))
	case 32:
		u = uint64(binary.LittleEndian.Uint32(payload[row*4:]))
	case 64:
		u = binary.LittleEndian.Uint64(payload[row*8:])
	default:
		u = readBitpackLSB(payload, row*int(bitWidth), bitWidth)
	}
	if u > forBitpackMaxOffset(minVal) {
		return 0, errFORBitpackOffsetOverflow()
	}
	return minVal + int64(u), nil
}

func findFORBitpackRow(raw []byte, rows int, target int64) (int, bool, error) {
	bitWidth, minVal, payload, err := parseFORBitpackHeader(raw, rows)
	if err != nil {
		return -1, false, err
	}
	if rows == 0 {
		return -1, false, nil
	}
	if err := validateFORBitpackOffsets(payload, rows, bitWidth, minVal); err != nil {
		return -1, false, err
	}
	if target < minVal {
		return -1, false, nil
	}
	wantDelta := uint64(target) - uint64(minVal)
	if bitWidth == 0 {
		if wantDelta != 0 {
			return -1, false, nil
		}
		return 0, rows > 1, nil
	}
	if bitWidth < 64 && wantDelta >= (uint64(1)<<bitWidth) {
		return -1, false, nil
	}
	found := -1
	switch bitWidth {
	case 8:
		want := byte(wantDelta)
		for i, b := range payload {
			if b == want {
				if found >= 0 {
					return found, true, nil
				}
				found = i
			}
		}
	case 16:
		want := uint16(wantDelta)
		for i := 0; i < rows; i++ {
			if binary.LittleEndian.Uint16(payload[i*2:]) == want {
				if found >= 0 {
					return found, true, nil
				}
				found = i
			}
		}
	case 32:
		want := uint32(wantDelta)
		for i := 0; i < rows; i++ {
			if binary.LittleEndian.Uint32(payload[i*4:]) == want {
				if found >= 0 {
					return found, true, nil
				}
				found = i
			}
		}
	case 64:
		for i := 0; i < rows; i++ {
			if binary.LittleEndian.Uint64(payload[i*8:]) == wantDelta {
				if found >= 0 {
					return found, true, nil
				}
				found = i
			}
		}
	default:
		w := uint(bitWidth)
		mask := (uint64(1) << w) - 1
		var buf uint64
		var avail uint
		bytePos := 0
		plen := len(payload)
		for i := 0; i < rows; i++ {
			var u uint64
			if avail >= w {
				u = buf & mask
				buf >>= w
				avail -= w
			} else if bytePos+8 <= plen {
				next := binary.LittleEndian.Uint64(payload[bytePos:])
				bytePos += 8
				need := w - avail
				u = (buf | (next << avail)) & mask
				buf = next >> need
				avail = 64 - need
			} else {
				var next uint64
				rem := plen - bytePos
				for b := 0; b < rem; b++ {
					next |= uint64(payload[bytePos+b]) << uint(b*8)
				}
				bytePos = plen
				need := w - avail
				u = (buf | (next << avail)) & mask
				buf = next >> need
				avail = uint(rem*8) - need
			}
			if u == wantDelta {
				if found >= 0 {
					return found, true, nil
				}
				found = i
			}
		}
	}
	return found, false, nil
}

func countSumFORBitpack(raw []byte, rows int) (int, int64, error) {
	bitWidth, minVal, payload, err := parseFORBitpackHeader(raw, rows)
	if err != nil {
		return 0, 0, err
	}
	if rows == 0 {
		return 0, 0, nil
	}
	if bitWidth == 0 {
		if minVal == 0 {
			return rows, 0, nil
		}
		if rows == 1 {
			return 1, minVal, nil
		}
		if minVal > 0 && minVal > math.MaxInt64/int64(rows) {
			return 0, 0, fmt.Errorf("typedcolumn: int64 sum overflow: rows=%d min=%d", rows, minVal)
		}
		if minVal < 0 && minVal < math.MinInt64/int64(rows) {
			return 0, 0, fmt.Errorf("typedcolumn: int64 sum overflow: rows=%d min=%d", rows, minVal)
		}
		return rows, int64(rows) * minVal, nil
	}
	// Overflow-free fast path for bitWidth <= 32 when |v_i| <= MaxInt64 / rows
	// guarantees no intermediate partial sum or total sum can overflow int64.
	if bitWidth <= 32 && minVal != math.MinInt64 {
		spanMax := int64((uint64(1) << bitWidth) - 1)
		if minVal <= math.MaxInt64-spanMax {
			maxPossible := minVal + spanMax
			minAbs := minVal
			if minAbs < 0 {
				minAbs = -minAbs
			}
			maxAbs := maxPossible
			if maxAbs < 0 {
				maxAbs = -maxAbs
			}
			if minAbs > maxAbs {
				maxAbs = minAbs
			}
			if maxAbs <= math.MaxInt64/int64(rows) {
				offsetSum := sumFORBitpackOffsets(payload, rows, bitWidth)
				return rows, int64(rows)*minVal + int64(offsetSum), nil
			}
		}
	}
	// Stack-chunked SIMD unpack + checked accumulation (0 heap allocs).
	// Chunk size 256 is a multiple of 8 so every chunk begins on an exact byte
	// boundary for all bitWidth in 1..64.
	var buf [256]int64
	var sum int64
	needsWrapCheck := forBitpackNeedsWrapCheck(minVal, bitWidth)
	byteOff := 0
	for row := 0; row < rows; row += len(buf) {
		n := rows - row
		if n > len(buf) {
			n = len(buf)
		}
		chunkBytes := (n*int(bitWidth) + 7) / 8
		unpackDeltaBitpackValues(buf[:n], payload[byteOff:byteOff+chunkBytes], n, bitWidth, minVal)
		byteOff += chunkBytes
		if needsWrapCheck {
			for _, v := range buf[:n] {
				if v < minVal {
					return 0, 0, errFORBitpackOffsetOverflow()
				}
			}
		}
		for _, v := range buf[:n] {
			if err := addCountSumInt64(&sum, v); err != nil {
				return 0, 0, err
			}
		}
	}
	return rows, sum, nil
}

func sumFORBitpackOffsets(payload []byte, rows int, bitWidth uint8) uint64 {
	var total uint64
	switch bitWidth {
	case 8:
		i := 0
		for ; i+3 < rows; i += 4 {
			total += uint64(payload[i]) + uint64(payload[i+1]) + uint64(payload[i+2]) + uint64(payload[i+3])
		}
		for ; i < rows; i++ {
			total += uint64(payload[i])
		}
	case 16:
		i := 0
		for ; i+3 < rows; i += 4 {
			total += uint64(binary.LittleEndian.Uint16(payload[i*2:])) +
				uint64(binary.LittleEndian.Uint16(payload[(i+1)*2:])) +
				uint64(binary.LittleEndian.Uint16(payload[(i+2)*2:])) +
				uint64(binary.LittleEndian.Uint16(payload[(i+3)*2:]))
		}
		for ; i < rows; i++ {
			total += uint64(binary.LittleEndian.Uint16(payload[i*2:]))
		}
	case 32:
		i := 0
		for ; i+3 < rows; i += 4 {
			total += uint64(binary.LittleEndian.Uint32(payload[i*4:])) +
				uint64(binary.LittleEndian.Uint32(payload[(i+1)*4:])) +
				uint64(binary.LittleEndian.Uint32(payload[(i+2)*4:])) +
				uint64(binary.LittleEndian.Uint32(payload[(i+3)*4:]))
		}
		for ; i < rows; i++ {
			total += uint64(binary.LittleEndian.Uint32(payload[i*4:]))
		}
	default:
		var buf [256]int64
		byteOff := 0
		for row := 0; row < rows; row += len(buf) {
			n := rows - row
			if n > len(buf) {
				n = len(buf)
			}
			chunkBytes := (n*int(bitWidth) + 7) / 8
			unpackDeltaBitpackValues(buf[:n], payload[byteOff:byteOff+chunkBytes], n, bitWidth, 0)
			byteOff += chunkBytes
			for _, v := range buf[:n] {
				total += uint64(v)
			}
		}
	}
	return total
}

//go:noinline
func errFORBitpackTruncatedHeader() error {
	return errors.New("typedcolumn: truncated for_bitpack header")
}

//go:noinline
func errFORBitpackInvalidVersion(v byte) error {
	return fmt.Errorf("typedcolumn: unsupported for_bitpack version %d", v)
}

//go:noinline
func errFORBitpackInvalidBitWidth(bw uint8) error {
	return fmt.Errorf("typedcolumn: invalid for_bitpack bit width %d", bw)
}

//go:noinline
func errFORBitpackTruncatedPayload() error {
	return errors.New("typedcolumn: truncated for_bitpack payload")
}

//go:noinline
func errFORBitpackNonZeroPadding() error {
	return errors.New("typedcolumn: non-zero for_bitpack trailing padding bits")
}

//go:noinline
func errFORBitpackTrailingBytes() error {
	return errors.New("typedcolumn: trailing for_bitpack bytes")
}

//go:noinline
func errFORBitpackOffsetOverflow() error {
	return errors.New("typedcolumn: for_bitpack offset overflows int64")
}
