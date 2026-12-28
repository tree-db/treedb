package typedcolumn

//go:generate sh -c "cd simdgen && go run . -pkg typedcolumn -out ../avo_kernels_amd64.s -stubs ../avo_kernels_stubs_amd64.go"

import (
	"encoding/binary"
	"fmt"
	"math/bits"
)

// bitPackedByteLen returns ceil(n*bitWidth/8) using overflow-safe uint64 arithmetic
// (safe even on 32-bit targets where n*int(bitWidth) can overflow signed int).
func bitPackedByteLen(n int, bitWidth uint8) uint64 {
	if n <= 0 || bitWidth == 0 {
		return 0
	}
	u := uint64(n)
	w := uint64(bitWidth)
	return (u>>3)*w + (((u&7)*w + 7) >> 3)
}

// UnpackBitPackedUint32 unpacks len(dst) LSB-first bit-packed unsigned integers
// of width bitWidth (0..32) from src into dst, failing closed on length mismatch
// or non-zero trailing padding bits.
func UnpackBitPackedUint32(dst []uint32, src []byte, bitWidth uint8) error {
	if bitWidth > 32 {
		return fmt.Errorf("typedcolumn: invalid uint32 bitpack width %d", bitWidth)
	}
	n := len(dst)
	if n == 0 {
		if len(src) != 0 {
			return fmt.Errorf("typedcolumn: trailing uint32 bitpack bytes=%d", len(src))
		}
		return nil
	}
	if bitWidth == 0 {
		if len(src) != 0 {
			return fmt.Errorf("typedcolumn: trailing uint32 bitpack bytes=%d for bitWidth=0", len(src))
		}
		clear(dst)
		return nil
	}
	need := bitPackedByteLen(n, bitWidth)
	if uint64(len(src)) != need {
		return fmt.Errorf("typedcolumn: uint32 bitpack bytes=%d want=%d", len(src), need)
	}
	if remBits := uint(((uint64(n) & 7) * uint64(bitWidth)) & 7); remBits != 0 {
		if src[len(src)-1]&^byte((1<<remBits)-1) != 0 {
			return fmt.Errorf("typedcolumn: non-zero uint32 bitpack trailing padding bits")
		}
	}
	unpackBitPackedUint32(dst, src, bitWidth)
	return nil
}

// UnpackBitPackedInt64 unpacks len(dst) LSB-first bit-packed unsigned offsets
// of width bitWidth (0..64) from src into dst, adding base to each element
// (wrapping 64-bit arithmetic), failing closed on length mismatch or non-zero
// trailing padding bits.
func UnpackBitPackedInt64(dst []int64, src []byte, bitWidth uint8, base int64) error {
	if bitWidth > 64 {
		return errDeltaBitpackInvalidBitWidth(bitWidth)
	}
	n := len(dst)
	if n == 0 {
		if len(src) != 0 {
			return errDeltaBitpackTrailingBytes()
		}
		return nil
	}
	if bitWidth == 0 {
		if len(src) != 0 {
			return errDeltaBitpackTrailingBytes()
		}
		for i := range dst {
			dst[i] = base
		}
		return nil
	}
	need := bitPackedByteLen(n, bitWidth)
	if uint64(len(src)) != need {
		return errDeltaBitpackTruncatedPayload()
	}
	return unpackDeltaBitpackBlock(dst, src, n, bitWidth, base)
}

// FilterInt64RangeMask evaluates low <= src[i] <= high across src, writing a
// 64-bit word bitmask into dst[:(len(src)+63)/64] (clearing all unused tail bits)
// and returning the total number of matching elements.
// Caller must ensure len(dst) >= (len(src)+63)/64.
func FilterInt64RangeMask(src []int64, low, high int64, dst []uint64) int {
	n := len(src)
	if n == 0 {
		return 0
	}
	words := (n + 63) / 64
	if low > high {
		clear(dst[:words])
		return 0
	}
	return filterInt64RangeMask(src, low, high, dst[:words])
}

// FilterUint8RangeMask evaluates low <= src[i] <= high across src, writing a
// 64-bit word bitmask into dst[:(len(src)+63)/64] (clearing all unused tail bits)
// and returning the total number of matching elements.
// Caller must ensure len(dst) >= (len(src)+63)/64.
func FilterUint8RangeMask(src []byte, low, high uint8, dst []uint64) int {
	n := len(src)
	if n == 0 {
		return 0
	}
	words := (n + 63) / 64
	_ = dst[words-1]
	if low > high {
		clear(dst[:words])
		return 0
	}
	return filterUint8RangeMask(src, low, high, dst[:words])
}

// FilterUint16RangeMask evaluates low <= uint16LE(src[2*i:2*i+2]) <= high across
// n little-endian uint16 elements in src, writing a 64-bit word bitmask into
// dst[:(n+63)/64] (clearing all unused tail bits) and returning the total number
// of matching elements.
// Caller must ensure len(src) >= 2*n and len(dst) >= (n+63)/64.
func FilterUint16RangeMask(src []byte, n int, low, high uint16, dst []uint64) int {
	if n <= 0 {
		return 0
	}
	words := (n + 63) / 64
	_ = dst[words-1]
	if low > high {
		clear(dst[:words])
		return 0
	}
	_ = src[n*2-1]
	return filterUint16RangeMask(src[:n*2], n, low, high, dst[:words])
}

// offsetRangeBounds maps signed range [low, high] relative to base into an
// unsigned offset range [loOff, hiOff] within [0, maxVal] without signed overflow.
// Returns empty=true if no non-wrapping base + offset (0 <= offset <= maxVal) matches.
func offsetRangeBounds(base, low, high int64, maxVal uint64) (loOff, hiOff uint64, empty bool) {
	if low > high || high < base {
		return 0, 0, true
	}
	if low > base {
		loOff = uint64(low) - uint64(base)
		if loOff > maxVal {
			return 0, 0, true
		}
	}
	hiOff = uint64(high) - uint64(base)
	if hiOff > maxVal {
		hiOff = maxVal
	}
	return loOff, hiOff, false
}

// FilterOffsetRangeMaskW8 evaluates low <= base + uint64(src[i]) <= high
// (non-wrapping signed sum) across n 8-bit unsigned offsets in src, writing a
// 64-bit word bitmask into dst[:(n+63)/64] (clearing all unused tail bits)
// and returning the total number of matching elements.
// Caller must ensure len(dst) >= (n+63)/64 and (when the range can match) len(src) >= n.
func FilterOffsetRangeMaskW8(src []byte, n int, base, low, high int64, dst []uint64) int {
	if n <= 0 {
		return 0
	}
	words := (n + 63) / 64
	_ = dst[words-1]
	lo, hi, empty := offsetRangeBounds(base, low, high, 0xFF)
	if empty {
		clear(dst[:words])
		return 0
	}
	_ = src[n-1]
	return filterUint8RangeMask(src[:n], uint8(lo), uint8(hi), dst[:words])
}

// FilterOffsetRangeMaskW16 evaluates low <= base + uint64(uint16LE(src[2*i:])) <= high
// (non-wrapping signed sum) across n 16-bit little-endian unsigned offsets in src,
// writing a 64-bit word bitmask into dst[:(n+63)/64] (clearing all unused tail bits)
// and returning the total number of matching elements.
// Caller must ensure len(dst) >= (n+63)/64 and (when the range can match) len(src) >= 2*n.
func FilterOffsetRangeMaskW16(src []byte, n int, base, low, high int64, dst []uint64) int {
	if n <= 0 {
		return 0
	}
	words := (n + 63) / 64
	_ = dst[words-1]
	lo, hi, empty := offsetRangeBounds(base, low, high, 0xFFFF)
	if empty {
		clear(dst[:words])
		return 0
	}
	_ = src[n*2-1]
	return filterUint16RangeMask(src[:n*2], n, uint16(lo), uint16(hi), dst[:words])
}

// --- Pure-Go scalar reference implementations (also fallback & differential oracle) ---

func unpackUint32CodesGeneric(dst []uint32, data []byte, width byte) uint32 {
	n := len(dst)
	if n == 0 {
		return 0
	}
	_ = dst[n-1]
	var maxCode uint32
	switch width {
	case 1:
		_ = data[n-1]
		for i := 0; i < n; i++ {
			c := uint32(data[i])
			dst[i] = c
			if c > maxCode {
				maxCode = c
			}
		}
	case 2:
		_ = data[n*2-1]
		for i := 0; i < n; i++ {
			c := uint32(binary.LittleEndian.Uint16(data[i*2:]))
			dst[i] = c
			if c > maxCode {
				maxCode = c
			}
		}
	default:
		_ = data[n*4-1]
		for i := 0; i < n; i++ {
			c := binary.LittleEndian.Uint32(data[i*4:])
			dst[i] = c
			if c > maxCode {
				maxCode = c
			}
		}
	}
	return maxCode
}

func countEqUintValidatedGeneric(data []byte, width byte, n int, target uint32) (int, uint32) {
	if n == 0 {
		return 0, 0
	}
	count := 0
	var maxCode uint32
	switch width {
	case 1:
		_ = data[n-1]
		for i := 0; i < n; i++ {
			c := uint32(data[i])
			if c > maxCode {
				maxCode = c
			}
			if c == target {
				count++
			}
		}
	case 2:
		_ = data[n*2-1]
		for i := 0; i < n; i++ {
			c := uint32(binary.LittleEndian.Uint16(data[i*2:]))
			if c > maxCode {
				maxCode = c
			}
			if c == target {
				count++
			}
		}
	default:
		_ = data[n*4-1]
		for i := 0; i < n; i++ {
			c := binary.LittleEndian.Uint32(data[i*4:])
			if c > maxCode {
				maxCode = c
			}
			if c == target {
				count++
			}
		}
	}
	return count, maxCode
}

func filterEqUintMaskValidatedGeneric(data []byte, width byte, n int, target uint32, dst []uint64) (int, uint32) {
	if n == 0 {
		return 0, 0
	}
	words := (n + 63) / 64
	_ = dst[words-1]
	count := 0
	var maxCode uint32
	for w := 0; w < words; w++ {
		base := w * 64
		end := base + 64
		if end > n {
			end = n
		}
		var mask uint64
		switch width {
		case 1:
			for i := base; i < end; i++ {
				c := uint32(data[i])
				if c > maxCode {
					maxCode = c
				}
				if c == target {
					mask |= uint64(1) << uint(i-base)
					count++
				}
			}
		case 2:
			for i := base; i < end; i++ {
				c := uint32(binary.LittleEndian.Uint16(data[i*2:]))
				if c > maxCode {
					maxCode = c
				}
				if c == target {
					mask |= uint64(1) << uint(i-base)
					count++
				}
			}
		default:
			for i := base; i < end; i++ {
				c := binary.LittleEndian.Uint32(data[i*4:])
				if c > maxCode {
					maxCode = c
				}
				if c == target {
					mask |= uint64(1) << uint(i-base)
					count++
				}
			}
		}
		dst[w] = mask
	}
	return count, maxCode
}

func unpackDeltaBitpackValuesGeneric(dst []int64, payload []byte, n int, bitWidth uint8, minDelta int64) {
	if n == 0 {
		return
	}
	_ = dst[n-1]
	switch bitWidth {
	case 8:
		_ = payload[n-1]
		for i := 0; i < n; i++ {
			dst[i] = minDelta + int64(payload[i])
		}
	case 16:
		_ = payload[n*2-1]
		for i := 0; i < n; i++ {
			dst[i] = minDelta + int64(binary.LittleEndian.Uint16(payload[i*2:]))
		}
	case 32:
		_ = payload[n*4-1]
		for i := 0; i < n; i++ {
			dst[i] = minDelta + int64(binary.LittleEndian.Uint32(payload[i*4:]))
		}
	case 64:
		_ = payload[n*8-1]
		for i := 0; i < n; i++ {
			dst[i] = minDelta + int64(binary.LittleEndian.Uint64(payload[i*8:]))
		}
	default:
		unpackDeltaBitpackGenericTail(dst, payload, 0, n, 0, bitWidth, minDelta)
	}
}

// unpackDeltaBitpackGenericTail unpacks dst[start:n] starting from exact byte
// boundary payload[bytePos:] (valid whenever start is a multiple of 8).
func unpackDeltaBitpackGenericTail(dst []int64, payload []byte, start, n, bytePos int, bitWidth uint8, minDelta int64) {
	if start >= n {
		return
	}
	_ = dst[n-1]
	w := uint(bitWidth)
	mask := (uint64(1) << w) - 1
	var buf uint64
	var avail uint
	plen := len(payload)
	for i := start; i < n; i++ {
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
		dst[i] = minDelta + int64(u)
	}
}

func unpackBitPackedUint32Generic(dst []uint32, payload []byte, bitWidth uint8) {
	n := len(dst)
	if n == 0 {
		return
	}
	_ = dst[n-1]
	switch bitWidth {
	case 8:
		_ = payload[n-1]
		for i := 0; i < n; i++ {
			dst[i] = uint32(payload[i])
		}
	case 16:
		_ = payload[n*2-1]
		for i := 0; i < n; i++ {
			dst[i] = uint32(binary.LittleEndian.Uint16(payload[i*2:]))
		}
	case 32:
		_ = payload[n*4-1]
		for i := 0; i < n; i++ {
			dst[i] = binary.LittleEndian.Uint32(payload[i*4:])
		}
	default:
		unpackBitPackedUint32GenericTail(dst, payload, 0, 0, bitWidth)
	}
}

func unpackBitPackedUint32GenericTail(dst []uint32, payload []byte, start, bytePos int, bitWidth uint8) {
	n := len(dst)
	if start >= n {
		return
	}
	_ = dst[n-1]
	w := uint(bitWidth)
	mask := (uint64(1) << w) - 1
	var buf uint64
	var avail uint
	plen := len(payload)
	for i := start; i < n; i++ {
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
		dst[i] = uint32(u)
	}
}

func filterInt64RangeMaskGeneric(src []int64, low, high int64, dst []uint64) int {
	n := len(src)
	if n == 0 {
		return 0
	}
	words := (n + 63) / 64
	_ = dst[words-1]
	count := 0
	for w := 0; w < words; w++ {
		base := w * 64
		end := base + 64
		if end > n {
			end = n
		}
		var mask uint64
		for i := base; i < end; i++ {
			v := src[i]
			if v >= low && v <= high {
				mask |= uint64(1) << uint(i-base)
				count++
			}
		}
		dst[w] = mask
	}
	return count
}

func filterUint8RangeMaskGeneric(src []byte, low, high uint8, dst []uint64) int {
	n := len(src)
	if n == 0 {
		return 0
	}
	words := (n + 63) / 64
	_ = dst[words-1]
	if low > high {
		clear(dst[:words])
		return 0
	}
	_ = src[n-1]
	count := 0
	for w := 0; w < words; w++ {
		base := w * 64
		end := base + 64
		if end > n {
			end = n
		}
		var mask uint64
		for i := base; i < end; i++ {
			v := src[i]
			if v >= low && v <= high {
				mask |= uint64(1) << uint(i-base)
				count++
			}
		}
		dst[w] = mask
	}
	return count
}

func filterUint16RangeMaskGeneric(src []byte, n int, low, high uint16, dst []uint64) int {
	if n <= 0 {
		return 0
	}
	words := (n + 63) / 64
	_ = dst[words-1]
	if low > high {
		clear(dst[:words])
		return 0
	}
	_ = src[n*2-1]
	count := 0
	for w := 0; w < words; w++ {
		base := w * 64
		end := base + 64
		if end > n {
			end = n
		}
		var mask uint64
		for i := base; i < end; i++ {
			v := binary.LittleEndian.Uint16(src[i*2:])
			if v >= low && v <= high {
				mask |= uint64(1) << uint(i-base)
				count++
			}
		}
		dst[w] = mask
	}
	return count
}

func unpackDeltaVarintsGeneric(out []int64, raw []byte, rows int, doubleDelta bool) error {
	if rows == 0 {
		if len(raw) != 0 {
			if doubleDelta {
				return errTrailingDoubleDeltaBytes()
			}
			return errTrailingDeltaBytes()
		}
		return nil
	}
	nraw := len(raw)
	if nraw < rows {
		if doubleDelta {
			return errMalformedDoubleDeltaVarint()
		}
		return errMalformedDeltaVarint()
	}
	_ = out[rows-1]
	_ = raw[nraw-1]

	if nraw == rows {
		i := 0
		for ; i+8 <= rows; i += 8 {
			w := binary.LittleEndian.Uint64(raw[i : i+8])
			if w&0x8080808080808080 != 0 {
				if doubleDelta {
					return errMalformedDoubleDeltaVarint()
				}
				return errMalformedDeltaVarint()
			}
			zz := ((w >> 1) & 0x7f7f7f7f7f7f7f7f) ^ ((w & 0x0101010101010101) * 0xff)
			o := out[i : i+8 : i+8]
			o[0] = int64(int8(zz))
			o[1] = int64(int8(zz >> 8))
			o[2] = int64(int8(zz >> 16))
			o[3] = int64(int8(zz >> 24))
			o[4] = int64(int8(zz >> 32))
			o[5] = int64(int8(zz >> 40))
			o[6] = int64(int8(zz >> 48))
			o[7] = int64(int8(zz >> 56))
		}
		for ; i < rows; i++ {
			b0 := raw[i]
			if b0 >= 0x80 {
				if doubleDelta {
					return errMalformedDoubleDeltaVarint()
				}
				return errMalformedDeltaVarint()
			}
			u := uint64(b0)
			out[i] = int64(u>>1) ^ -int64(u&1)
		}
		return nil
	}

	pos := 0
	i := 0
	if nraw == rows*2 {
		for i+4 <= rows && pos+8 <= nraw {
			w := binary.LittleEndian.Uint64(raw[pos : pos+8])
			if w&0x8080808080808080 != 0x0080008000800080 {
				break
			}
			packed := (w & 0x007f007f007f007f) | ((w & 0x7f007f007f007f00) >> 1)
			o := out[i : i+4 : i+4]
			u0 := packed & 0x3fff
			o[0] = int64(u0>>1) ^ -int64(u0&1)
			u1 := (packed >> 16) & 0x3fff
			o[1] = int64(u1>>1) ^ -int64(u1&1)
			u2 := (packed >> 32) & 0x3fff
			o[2] = int64(u2>>1) ^ -int64(u2&1)
			u3 := packed >> 48
			o[3] = int64(u3>>1) ^ -int64(u3&1)
			pos += 8
			i += 4
		}
	} else if nraw-rows <= rows>>4 {
		for i < rows && pos+8 <= nraw {
			w := binary.LittleEndian.Uint64(raw[pos : pos+8])
			if w&0x8080808080808080 == 0 && i+8 <= rows {
				zz := ((w >> 1) & 0x7f7f7f7f7f7f7f7f) ^ ((w & 0x0101010101010101) * 0xff)
				o := out[i : i+8 : i+8]
				o[0] = int64(int8(zz))
				o[1] = int64(int8(zz >> 8))
				o[2] = int64(int8(zz >> 16))
				o[3] = int64(int8(zz >> 24))
				o[4] = int64(int8(zz >> 32))
				o[5] = int64(int8(zz >> 40))
				o[6] = int64(int8(zz >> 48))
				o[7] = int64(int8(zz >> 56))
				pos += 8
				i += 8
				continue
			}
			b0 := raw[pos]
			if b0 < 0x80 {
				u := uint64(b0)
				out[i] = int64(u>>1) ^ -int64(u&1)
				pos++
				i++
				continue
			}
			b1 := raw[pos+1]
			if b1 < 0x80 {
				u := uint64(b0&0x7f) | uint64(b1)<<7
				out[i] = int64(u>>1) ^ -int64(u&1)
				pos += 2
				i++
				continue
			}
			u, n := binary.Uvarint(raw[pos:])
			if n <= 0 {
				if doubleDelta {
					return errMalformedDoubleDeltaVarint()
				}
				return errMalformedDeltaVarint()
			}
			out[i] = unzigzag(u)
			pos += n
			i++
		}
	}

	out = out[:rows]
	limit4 := nraw - 4
	for ; i < rows && pos <= limit4; i++ {
		w := binary.LittleEndian.Uint32(raw[pos : pos+4])
		term := ^w & 0x80808080
		if term != 0 {
			lowBit := term & -term
			v := w & (lowBit - 1)
			p := (v & 0x007f007f) | ((v & 0x7f007f00) >> 1)
			u := uint64(p&0x3fff) | uint64(p>>16)<<14
			out[i] = int64(u>>1) ^ -int64(u&1)
			pos += (bits.TrailingZeros32(term) >> 3) + 1
			continue
		}
		if pos+8 <= nraw {
			wHi := binary.LittleEndian.Uint32(raw[pos+4 : pos+8])
			termHi := ^wHi & 0x80808080
			if termHi != 0 {
				lo := (w & 0x007f007f) | ((w & 0x7f007f00) >> 1)
				uLo := uint64(lo&0x3fff) | uint64(lo>>16)<<14
				vHi := wHi & ((termHi & -termHi) - 1)
				hi := (vHi & 0x007f007f) | ((vHi & 0x7f007f00) >> 1)
				uHi := uint64(hi&0x3fff) | uint64(hi>>16)<<14
				u := uLo | (uHi << 28)
				out[i] = int64(u>>1) ^ -int64(u&1)
				pos += 5 + (bits.TrailingZeros32(termHi) >> 3)
				continue
			}
		}
		u, n := binary.Uvarint(raw[pos:])
		if n <= 0 {
			if doubleDelta {
				return errMalformedDoubleDeltaVarint()
			}
			return errMalformedDeltaVarint()
		}
		out[i] = unzigzag(u)
		pos += n
	}

	for ; i < rows; i++ {
		if pos >= nraw {
			if doubleDelta {
				return errMalformedDoubleDeltaVarint()
			}
			return errMalformedDeltaVarint()
		}
		b0 := raw[pos]
		if b0 < 0x80 {
			u := uint64(b0)
			out[i] = int64(u>>1) ^ -int64(u&1)
			pos++
			continue
		}
		if pos+1 < nraw {
			b1 := raw[pos+1]
			if b1 < 0x80 {
				u := uint64(b0&0x7f) | uint64(b1)<<7
				out[i] = int64(u>>1) ^ -int64(u&1)
				pos += 2
				continue
			}
		}
		u, n := binary.Uvarint(raw[pos:])
		if n <= 0 {
			if doubleDelta {
				return errMalformedDoubleDeltaVarint()
			}
			return errMalformedDeltaVarint()
		}
		out[i] = unzigzag(u)
		pos += n
	}
	if pos != nraw {
		if doubleDelta {
			return errTrailingDoubleDeltaBytes()
		}
		return errTrailingDeltaBytes()
	}
	return nil
}

// WidenInt8ToInt64 widens src into dst[:len(src)] using AVX2 VPMOVSXBQ when available.
func WidenInt8ToInt64(dst []int64, src []int8) {
	if len(src) == 0 {
		return
	}
	_ = dst[len(src)-1]
	widenInt8ToInt64(dst[:len(src)], src)
}

// WidenInt16ToInt64 widens src into dst[:len(src)] using AVX2 VPMOVSXWQ when available.
func WidenInt16ToInt64(dst []int64, src []int16) {
	if len(src) == 0 {
		return
	}
	_ = dst[len(src)-1]
	widenInt16ToInt64(dst[:len(src)], src)
}

// WidenInt32ToInt64 widens src into dst[:len(src)] using AVX2 VPMOVSXDQ when available.
func WidenInt32ToInt64(dst []int64, src []int32) {
	if len(src) == 0 {
		return
	}
	_ = dst[len(src)-1]
	widenInt32ToInt64(dst[:len(src)], src)
}

// WidenUint32ToInt64 zero-extends src into dst[:len(src)] using AVX2 VPMOVZXDQ when available.
func WidenUint32ToInt64(dst []int64, src []uint32) {
	if len(src) == 0 {
		return
	}
	_ = dst[len(src)-1]
	widenUint32ToInt64(dst[:len(src)], src)
}

func widenInt8ToInt64Generic(dst []int64, src []int8) {
	n := len(src)
	if n == 0 {
		return
	}
	_ = dst[n-1]
	_ = src[n-1]
	i := 0
	for ; i+3 < n; i += 4 {
		dst[i] = int64(src[i])
		dst[i+1] = int64(src[i+1])
		dst[i+2] = int64(src[i+2])
		dst[i+3] = int64(src[i+3])
	}
	for ; i < n; i++ {
		dst[i] = int64(src[i])
	}
}

func widenInt16ToInt64Generic(dst []int64, src []int16) {
	n := len(src)
	if n == 0 {
		return
	}
	_ = dst[n-1]
	_ = src[n-1]
	i := 0
	for ; i+3 < n; i += 4 {
		dst[i] = int64(src[i])
		dst[i+1] = int64(src[i+1])
		dst[i+2] = int64(src[i+2])
		dst[i+3] = int64(src[i+3])
	}
	for ; i < n; i++ {
		dst[i] = int64(src[i])
	}
}

func widenInt32ToInt64Generic(dst []int64, src []int32) {
	n := len(src)
	if n == 0 {
		return
	}
	_ = dst[n-1]
	_ = src[n-1]
	i := 0
	for ; i+3 < n; i += 4 {
		dst[i] = int64(src[i])
		dst[i+1] = int64(src[i+1])
		dst[i+2] = int64(src[i+2])
		dst[i+3] = int64(src[i+3])
	}
	for ; i < n; i++ {
		dst[i] = int64(src[i])
	}
}

func widenUint32ToInt64Generic(dst []int64, src []uint32) {
	n := len(src)
	if n == 0 {
		return
	}
	_ = dst[n-1]
	_ = src[n-1]
	i := 0
	for ; i+3 < n; i += 4 {
		dst[i] = int64(src[i])
		dst[i+1] = int64(src[i+1])
		dst[i+2] = int64(src[i+2])
		dst[i+3] = int64(src[i+3])
	}
	for ; i < n; i++ {
		dst[i] = int64(src[i])
	}
}
