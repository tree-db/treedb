//go:build amd64 && !purego && !noasm

package typedcolumn

import (
	"encoding/binary"

	"github.com/klauspost/cpuid/v2"
)

var (
	hasAvoAVX2       = cpuid.CPU.Supports(cpuid.AVX2)
	hasAvoAVX2Popcnt = cpuid.CPU.Supports(cpuid.AVX2, cpuid.POPCNT)
)

func unpackDeltaVarintsSIMD(out []int64, raw []byte, rows int, doubleDelta bool) error {
	if !hasAvoAVX2 || rows < 16 {
		return unpackDeltaVarintsGeneric(out, raw, rows, doubleDelta)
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

	// Exact all-1-byte stream: 32 bytes/iter AVX2 validation + unzigzag + sign-extend.
	if nraw == rows {
		if rows >= 32 {
			processed := unpackDeltaVarintsAll1ByteAVX2(&out[0], &raw[0], rows)
			if processed < 0 {
				if doubleDelta {
					return errMalformedDoubleDeltaVarint()
				}
				return errMalformedDeltaVarint()
			}
			for i := processed; i < rows; i++ {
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
		return unpackDeltaVarintsGeneric(out, raw, rows, doubleDelta)
	}

	// Mixed 1..10 byte stream: loop AVX2 bulk (16x1B / 8x2B / Masked-VByte 1..4B LUT / inline 5..8B)
	// and handle occasional 9..10B varints + final <16 byte tail in Go.
	i := 0
	pos := 0
	for rows-i >= 4 && nraw-pos >= 16 {
		dec, cons := unpackDeltaVarintsBulkAVX2(&out[i], &raw[pos], rows-i, nraw-pos)
		i += dec
		pos += cons
		if rows-i < 4 || nraw-pos < 16 {
			break
		}
		// Stopped on a >=9-byte (or malformed) varint; decode one varint via binary.Uvarint and continue.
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

	// Safe tail loop for remaining rows / final < 16 bytes.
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

func unpackUint32Codes(dst []uint32, data []byte, width byte) uint32 {
	n := len(dst)
	if !hasAvoAVX2 || n < 8 {
		return unpackUint32CodesGeneric(dst, data, width)
	}
	switch width {
	case 1:
		_ = data[n-1]
		return unpackUint8CodesToUint32AVX2(&dst[0], &data[0], n)
	case 2:
		_ = data[n*2-1]
		return unpackUint16CodesToUint32AVX2(&dst[0], &data[0], n)
	default:
		_ = data[n*4-1]
		return unpackUint32CodesAVX2(&dst[0], &data[0], n)
	}
}

func countEqUintValidated(data []byte, width byte, n int, target uint32) (int, uint32) {
	if !hasAvoAVX2Popcnt || n < 32 {
		return countEqUintValidatedGeneric(data, width, n, target)
	}
	switch width {
	case 1:
		_ = data[n-1]
		if target > 0xFF {
			// Still need maxCode validation; scan for target impossible? No, maxCode <= 255.
			// Use generic or AVX2 with dummy? Better: caller handles target > 0xFF when cardinality >= 256,
			// otherwise countEqUintValidatedGeneric handles any target > 0xFF cleanly.
			return countEqUintValidatedGeneric(data, width, n, target)
		}
		return countEqUint8ValidatedAVX2(&data[0], n, uint8(target))
	case 2:
		_ = data[n*2-1]
		if target > 0xFFFF {
			return countEqUintValidatedGeneric(data, width, n, target)
		}
		return countEqUint16ValidatedAVX2(&data[0], n, uint16(target))
	default:
		_ = data[n*4-1]
		return countEqUint32ValidatedAVX2(&data[0], n, target)
	}
}

func filterEqUintMaskValidated(data []byte, width byte, n int, target uint32, dst []uint64) (int, uint32) {
	if !hasAvoAVX2Popcnt || n < 64 {
		return filterEqUintMaskValidatedGeneric(data, width, n, target, dst)
	}
	full := n &^ 63
	var count int
	var maxCode uint32
	switch width {
	case 1:
		_ = data[n-1]
		if target > 0xFF {
			return filterEqUintMaskValidatedGeneric(data, width, n, target, dst)
		}
		count, maxCode = filterEqUint8MaskValidatedAVX2(&data[0], full, uint8(target), &dst[0])
	case 2:
		_ = data[n*2-1]
		if target > 0xFFFF {
			return filterEqUintMaskValidatedGeneric(data, width, n, target, dst)
		}
		count, maxCode = filterEqUint16MaskValidatedAVX2(&data[0], full, uint16(target), &dst[0])
	default:
		_ = data[n*4-1]
		count, maxCode = filterEqUint32MaskValidatedAVX2(&data[0], full, target, &dst[0])
	}
	if full < n {
		tailCount, tailMax := filterEqUintMaskValidatedGeneric(data[full*int(width):], width, n-full, target, dst[full>>6:])
		count += tailCount
		if tailMax > maxCode {
			maxCode = tailMax
		}
	}
	return count, maxCode
}

func unpackDeltaBitpackValues(dst []int64, payload []byte, n int, bitWidth uint8, minDelta int64) {
	if !hasAvoAVX2 || n < 8 {
		unpackDeltaBitpackValuesGeneric(dst, payload, n, bitWidth, minDelta)
		return
	}
	_ = dst[n-1]
	switch {
	case bitWidth == 8:
		_ = payload[n-1]
		unpackDeltaBitpackW8AVX2(&dst[0], &payload[0], n, minDelta)
	case bitWidth == 16:
		_ = payload[n*2-1]
		unpackDeltaBitpackW16AVX2(&dst[0], &payload[0], n, minDelta)
	case bitWidth == 32:
		_ = payload[n*4-1]
		unpackDeltaBitpackW32AVX2(&dst[0], &payload[0], n, minDelta)
	case bitWidth == 64:
		_ = payload[n*8-1]
		unpackDeltaBitpackW64AVX2(&dst[0], &payload[0], n, minDelta)
	case bitWidth >= 1 && bitWidth <= 15:
		done := unpackDeltaBitpackNarrowAVX2(&dst[0], &payload[0], n, len(payload), int(bitWidth), minDelta)
		if done < n {
			unpackDeltaBitpackGenericTail(dst, payload, done, n, (done*int(bitWidth))>>3, bitWidth, minDelta)
		}
	case bitWidth >= 17 && bitWidth <= 31:
		done := unpackDeltaBitpackWideAVX2(&dst[0], &payload[0], n, len(payload), int(bitWidth), minDelta)
		if done < n {
			unpackDeltaBitpackGenericTail(dst, payload, done, n, (done*int(bitWidth))>>3, bitWidth, minDelta)
		}
	default:
		unpackDeltaBitpackValuesGeneric(dst, payload, n, bitWidth, minDelta)
	}
}

func unpackBitPackedUint32(dst []uint32, payload []byte, bitWidth uint8) {
	n := len(dst)
	if !hasAvoAVX2 || n < 8 {
		unpackBitPackedUint32Generic(dst, payload, bitWidth)
		return
	}
	_ = dst[n-1]
	switch {
	case bitWidth == 8:
		_ = payload[n-1]
		unpackUint8CodesToUint32AVX2(&dst[0], &payload[0], n)
	case bitWidth == 16:
		_ = payload[n*2-1]
		unpackUint16CodesToUint32AVX2(&dst[0], &payload[0], n)
	case bitWidth == 32:
		_ = payload[n*4-1]
		unpackUint32CodesAVX2(&dst[0], &payload[0], n)
	case bitWidth >= 1 && bitWidth <= 24:
		done := unpackBitPackedUint32AVX2(&dst[0], &payload[0], n, len(payload), int(bitWidth))
		if done < n {
			unpackBitPackedUint32GenericTail(dst, payload, done, (done*int(bitWidth))>>3, bitWidth)
		}
	default:
		unpackBitPackedUint32Generic(dst, payload, bitWidth)
	}
}

func filterInt64RangeMask(src []int64, low, high int64, dst []uint64) int {
	n := len(src)
	if !hasAvoAVX2Popcnt || n < 64 {
		return filterInt64RangeMaskGeneric(src, low, high, dst)
	}
	full := n &^ 63
	count := filterInt64RangeMaskAVX2(&src[0], full, low, high, &dst[0])
	if full < n {
		count += filterInt64RangeMaskGeneric(src[full:], low, high, dst[full>>6:])
	}
	return count
}

func filterUint8RangeMask(src []byte, low, high uint8, dst []uint64) int {
	n := len(src)
	if !hasAvoAVX2Popcnt || n < 64 {
		return filterUint8RangeMaskGeneric(src, low, high, dst)
	}
	full := n &^ 63
	count := filterUint8RangeMaskAVX2(&src[0], full, low, high, &dst[0])
	if full < n {
		count += filterUint8RangeMaskGeneric(src[full:], low, high, dst[full>>6:])
	}
	return count
}

func filterUint16RangeMask(src []byte, n int, low, high uint16, dst []uint64) int {
	if !hasAvoAVX2Popcnt || n < 64 {
		return filterUint16RangeMaskGeneric(src, n, low, high, dst)
	}
	full := n &^ 63
	count := filterUint16RangeMaskAVX2(&src[0], full, low, high, &dst[0])
	if full < n {
		count += filterUint16RangeMaskGeneric(src[full*2:], n-full, low, high, dst[full>>6:])
	}
	return count
}

func widenInt8ToInt64(dst []int64, src []int8) {
	n := len(src)
	if !hasAvoAVX2 || n < 16 {
		widenInt8ToInt64Generic(dst, src)
		return
	}
	full := n &^ 3
	widenInt8ToInt64AVX2(&dst[0], &src[0], full)
	for i := full; i < n; i++ {
		dst[i] = int64(src[i])
	}
}

func widenInt16ToInt64(dst []int64, src []int16) {
	n := len(src)
	if !hasAvoAVX2 || n < 16 {
		widenInt16ToInt64Generic(dst, src)
		return
	}
	full := n &^ 3
	widenInt16ToInt64AVX2(&dst[0], &src[0], full)
	for i := full; i < n; i++ {
		dst[i] = int64(src[i])
	}
}

func widenInt32ToInt64(dst []int64, src []int32) {
	n := len(src)
	if !hasAvoAVX2 || n < 16 {
		widenInt32ToInt64Generic(dst, src)
		return
	}
	full := n &^ 3
	widenInt32ToInt64AVX2(&dst[0], &src[0], full)
	for i := full; i < n; i++ {
		dst[i] = int64(src[i])
	}
}

func widenUint32ToInt64(dst []int64, src []uint32) {
	n := len(src)
	if !hasAvoAVX2 || n < 16 {
		widenUint32ToInt64Generic(dst, src)
		return
	}
	full := n &^ 3
	widenUint32ToInt64AVX2(&dst[0], &src[0], full)
	for i := full; i < n; i++ {
		dst[i] = int64(src[i])
	}
}
