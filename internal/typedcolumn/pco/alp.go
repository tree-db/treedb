package pco

import (
	"encoding/binary"
	"errors"
	"math"
	"math/bits"
)

const (
	alpMaxSample      = 256
	alpMaxE64         = 18
	alpMaxE32         = 10
	alpMaxInt64       = float64(1 << 62)
	alpMaxCost64      = 48.0 // require <= 6.0 B/row est. so bloated bw=50..63 never steals FloatMult/Classic
	alpMaxCost32      = 24.0 // require <= 3.0 B/row est.
	alpExcBitCost64   = 72.0 // 8B patch + ~1B index delta uvarint
	alpExcBitCost32   = 40.0 // 4B patch + ~1B index delta uvarint
	alpMinOverheadB64 = 16   // >= 3B header + 11B e/f/bw/minVal + 1B packedLen + 1B patchCount
	alpMinOverheadB32 = 16
)

// Exact powers of 10 in IEEE-754 binary64 (10^0..10^18 < 2^53 * 2^18) and
// binary32 (5^10 = 9,765,625 < 2^24).
var pow10f64 = [alpMaxE64 + 1]float64{
	1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9,
	1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18,
}

var pow10f32 = [alpMaxE32 + 1]float32{
	1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10,
}

func alpDecodeFloat64(k int64, e, f uint8) float64 {
	return float64(k) * pow10f64[f] / pow10f64[e]
}

func alpEncodeFloat64(v float64, e, f uint8) (int64, bool) {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, false
	}
	scaled := v * pow10f64[e] / pow10f64[f]
	if !(math.Abs(scaled) <= alpMaxInt64) {
		return 0, false
	}
	k := int64(math.RoundToEven(scaled))
	if math.Float64bits(alpDecodeFloat64(k, e, f)) != math.Float64bits(v) {
		return 0, false
	}
	return k, true
}

func alpDecodeFloat32(k int64, e, f uint8) float32 {
	return float32(k) * pow10f32[f] / pow10f32[e]
}

func alpEncodeFloat32(v float32, e, f uint8) (int64, bool) {
	fv := float64(v)
	if math.IsNaN(fv) || math.IsInf(fv, 0) {
		return 0, false
	}
	scaled := fv * float64(pow10f32[e]) / float64(pow10f32[f])
	if !(math.Abs(scaled) <= alpMaxInt64) {
		return 0, false
	}
	k := int64(math.RoundToEven(scaled))
	if math.Float32bits(alpDecodeFloat32(k, e, f)) != math.Float32bits(v) {
		return 0, false
	}
	return k, true
}

// alpSampleIndex returns a deterministic, offset-varied index in bucket j of
// alpMaxSample stratified buckets over [0, n) so periodic exceptions (e.g.
// every 16th/20th/32nd row) do not alias onto the same phase.
func alpSampleIndex(j, n int) int {
	lo := (j * n) / alpMaxSample
	hi := ((j + 1) * n) / alpMaxSample
	span := hi - lo
	if span <= 1 {
		return lo
	}
	off := int((uint64(j) * 0x9e3779b97f4a7c15 >> 32) % uint64(span))
	return lo + off
}

func alpSelectParams64(values []float64) (bestE, bestF uint8, ok bool) {
	n := len(values)
	if n == 0 {
		return 0, 0, false
	}
	var sample [alpMaxSample]float64
	sn := 0
	if n <= alpMaxSample {
		for i := 0; i < n; i++ {
			v := values[i]
			if !math.IsNaN(v) && !math.IsInf(v, 0) {
				sample[sn] = v
				sn++
			}
		}
	} else {
		for j := 0; j < alpMaxSample; j++ {
			v := values[alpSampleIndex(j, n)]
			if !math.IsNaN(v) && !math.IsInf(v, 0) {
				sample[sn] = v
				sn++
			}
		}
	}
	if sn == 0 {
		return 0, 0, false
	}
	maxExc := sn / 10
	invSN := 1.0 / float64(sn)
	var bestCost float64
	for e := uint8(0); e <= alpMaxE64; e++ {
		for f := uint8(0); f <= e; f++ {
			var minVal, maxVal int64
			hasValid := false
			exc := 0
			bailed := false
			for i := 0; i < sn; i++ {
				k, valid := alpEncodeFloat64(sample[i], e, f)
				if !valid {
					exc++
					if exc > maxExc {
						bailed = true
						break
					}
					continue
				}
				if !hasValid {
					minVal = k
					maxVal = k
					hasValid = true
				} else if k < minVal {
					minVal = k
				} else if k > maxVal {
					maxVal = k
				}
			}
			if bailed || !hasValid {
				continue
			}
			bw := bits.Len64(uint64(maxVal) - uint64(minVal))
			cost := float64(bw) + float64(exc)*invSN*alpExcBitCost64
			if cost == 0 {
				return e, f, true
			}
			if cost >= alpMaxCost64 {
				continue
			}
			if !ok || cost < bestCost {
				bestCost = cost
				bestE = e
				bestF = f
				ok = true
			}
		}
	}
	return bestE, bestF, ok
}

func alpSelectParams32(values []float32) (bestE, bestF uint8, ok bool) {
	n := len(values)
	if n == 0 {
		return 0, 0, false
	}
	var sample [alpMaxSample]float32
	sn := 0
	if n <= alpMaxSample {
		for i := 0; i < n; i++ {
			v := values[i]
			fv := float64(v)
			if !math.IsNaN(fv) && !math.IsInf(fv, 0) {
				sample[sn] = v
				sn++
			}
		}
	} else {
		for j := 0; j < alpMaxSample; j++ {
			v := values[alpSampleIndex(j, n)]
			fv := float64(v)
			if !math.IsNaN(fv) && !math.IsInf(fv, 0) {
				sample[sn] = v
				sn++
			}
		}
	}
	if sn == 0 {
		return 0, 0, false
	}
	maxExc := sn / 10
	invSN := 1.0 / float64(sn)
	var bestCost float64
	for e := uint8(0); e <= alpMaxE32; e++ {
		for f := uint8(0); f <= e; f++ {
			var minVal, maxVal int64
			hasValid := false
			exc := 0
			bailed := false
			for i := 0; i < sn; i++ {
				k, valid := alpEncodeFloat32(sample[i], e, f)
				if !valid {
					exc++
					if exc > maxExc {
						bailed = true
						break
					}
					continue
				}
				if !hasValid {
					minVal = k
					maxVal = k
					hasValid = true
				} else if k < minVal {
					minVal = k
				} else if k > maxVal {
					maxVal = k
				}
			}
			if bailed || !hasValid {
				continue
			}
			bw := bits.Len64(uint64(maxVal) - uint64(minVal))
			cost := float64(bw) + float64(exc)*invSN*alpExcBitCost32
			if cost == 0 {
				return e, f, true
			}
			if cost >= alpMaxCost32 {
				continue
			}
			if !ok || cost < bestCost {
				bestCost = cost
				bestE = e
				bestF = f
				ok = true
			}
		}
	}
	return bestE, bestF, ok
}

// packALPBits packs n variable-width (bw in 0..64) LSB-first offsets from
// encoded[i]-minU, emitting 0 for indices listed in strictly-increasing patchIdxs.
func packALPBits(dst []byte, encoded []uint64, patchIdxs []uint64, minU uint64, bw uint8) []byte {
	n := len(encoded)
	if bw == 0 || n == 0 {
		return dst
	}
	wantBytes := int((uint64(n)*uint64(bw) + 7) >> 3)
	start := len(dst)
	if cap(dst)-start < wantBytes {
		grown := make([]byte, start+wantBytes)
		copy(grown, dst)
		dst = grown
	} else {
		dst = dst[:start+wantBytes]
	}
	out := dst[start:]

	nextPatch := 0
	nPatches := len(patchIdxs)
	switch bw {
	case 8:
		for i := 0; i < n; i++ {
			if nextPatch < nPatches && patchIdxs[nextPatch] == uint64(i) {
				out[i] = 0
				nextPatch++
			} else {
				out[i] = byte(encoded[i] - minU)
			}
		}
		return dst
	case 16:
		for i := 0; i < n; i++ {
			var v uint16
			if nextPatch < nPatches && patchIdxs[nextPatch] == uint64(i) {
				nextPatch++
			} else {
				v = uint16(encoded[i] - minU)
			}
			binary.LittleEndian.PutUint16(out[i*2:], v)
		}
		return dst
	case 32:
		for i := 0; i < n; i++ {
			var v uint32
			if nextPatch < nPatches && patchIdxs[nextPatch] == uint64(i) {
				nextPatch++
			} else {
				v = uint32(encoded[i] - minU)
			}
			binary.LittleEndian.PutUint32(out[i*4:], v)
		}
		return dst
	case 64:
		for i := 0; i < n; i++ {
			var v uint64
			if nextPatch < nPatches && patchIdxs[nextPatch] == uint64(i) {
				nextPatch++
			} else {
				v = encoded[i] - minU
			}
			binary.LittleEndian.PutUint64(out[i*8:], v)
		}
		return dst
	}

	var acc uint64
	var nbits uint
	pos := 0
	bwu := uint(bw)
	for i := 0; i < n; i++ {
		var val uint64
		if nextPatch < nPatches && patchIdxs[nextPatch] == uint64(i) {
			nextPatch++
		} else {
			val = encoded[i] - minU
		}
		if nbits+bwu > 64 {
			for nbits >= 8 {
				out[pos] = byte(acc)
				pos++
				acc >>= 8
				nbits -= 8
			}
		}
		if nbits+bwu <= 64 {
			acc |= val << nbits
			nbits += bwu
		} else {
			acc |= val << nbits
			for j := 0; j < 8; j++ {
				out[pos] = byte(acc)
				pos++
				acc >>= 8
			}
			rem := nbits + bwu - 64
			acc = val >> (64 - nbits)
			nbits = rem
		}
	}
	for nbits > 0 {
		out[pos] = byte(acc)
		pos++
		acc >>= 8
		if nbits >= 8 {
			nbits -= 8
		} else {
			nbits = 0
		}
	}
	return dst
}

// tryCompressALP64 attempts lossless ModeALP compression for float64 values.
// If ALP is ineligible or does not strictly beat rawLimit (rows*8 bytes),
// dst is restored to its original length and ok=false is returned.
func tryCompressALP64(dst []byte, values []float64, s *Scratch) ([]byte, bool) {
	n := len(values)
	if n == 0 {
		return dst, false
	}
	e, f, ok := alpSelectParams64(values)
	if !ok {
		return dst, false
	}

	rawLimit := n * 8
	maxBytes := MaxEncodedBytes(n, 8)
	encoded := s.ensurePrimary64(n)
	patchIdxs := s.alpPatches[:0]
	var minVal, maxVal int64
	hasValid := false

	for i, v := range values {
		if k, valid := alpEncodeFloat64(v, e, f); valid {
			encoded[i] = uint64(k)
			if !hasValid {
				minVal = k
				maxVal = k
				hasValid = true
			} else if k < minVal {
				minVal = k
			} else if k > maxVal {
				maxVal = k
			}
			continue
		}
		patchIdxs = append(patchIdxs, uint64(i))
		if uint64(len(patchIdxs))*9 >= uint64(rawLimit) {
			s.alpPatches = patchIdxs
			return dst, false
		}
	}
	s.alpPatches = patchIdxs
	if !hasValid {
		return dst, false
	}

	patchCount := len(patchIdxs)
	minU := uint64(minVal)
	bw := uint8(bits.Len64(uint64(maxVal) - minU))
	packedLen := (uint64(n)*uint64(bw) + 7) >> 3
	if packedLen+uint64(patchCount)*9+alpMinOverheadB64 >= uint64(rawLimit) {
		return dst, false
	}

	startLen := len(dst)
	dst = appendHeader(dst, DTypeFloat64, ModeALP, n)
	dst = append(dst, e, f, bw)
	dst = binary.LittleEndian.AppendUint64(dst, minU)
	dst = binary.AppendUvarint(dst, packedLen)
	dst = packALPBits(dst, encoded, patchIdxs, minU, bw)
	dst = binary.AppendUvarint(dst, uint64(patchCount))
	var prevIdx uint64
	for p := 0; p < patchCount; p++ {
		idx := patchIdxs[p]
		delta := idx
		if p > 0 {
			delta = idx - prevIdx
		}
		prevIdx = idx
		dst = binary.AppendUvarint(dst, delta)
		dst = binary.LittleEndian.AppendUint64(dst, math.Float64bits(values[idx]))
	}

	deltaLen := len(dst) - startLen
	if deltaLen >= rawLimit || deltaLen > maxBytes {
		return dst[:startLen], false
	}
	return dst, true
}

// tryCompressALP32 attempts lossless ModeALP compression for float32 values.
// If ALP is ineligible or does not strictly beat rawLimit (rows*4 bytes),
// dst is restored to its original length and ok=false is returned.
func tryCompressALP32(dst []byte, values []float32, s *Scratch) ([]byte, bool) {
	n := len(values)
	if n == 0 {
		return dst, false
	}
	e, f, ok := alpSelectParams32(values)
	if !ok {
		return dst, false
	}

	rawLimit := n * 4
	maxBytes := MaxEncodedBytes(n, 4)
	encoded := s.ensurePrimary64(n)
	patchIdxs := s.alpPatches[:0]
	var minVal, maxVal int64
	hasValid := false

	for i, v := range values {
		if k, valid := alpEncodeFloat32(v, e, f); valid {
			encoded[i] = uint64(k)
			if !hasValid {
				minVal = k
				maxVal = k
				hasValid = true
			} else if k < minVal {
				minVal = k
			} else if k > maxVal {
				maxVal = k
			}
			continue
		}
		patchIdxs = append(patchIdxs, uint64(i))
		if uint64(len(patchIdxs))*5 >= uint64(rawLimit) {
			s.alpPatches = patchIdxs
			return dst, false
		}
	}
	s.alpPatches = patchIdxs
	if !hasValid {
		return dst, false
	}

	patchCount := len(patchIdxs)
	minU := uint64(minVal)
	bw := uint8(bits.Len64(uint64(maxVal) - minU))
	packedLen := (uint64(n)*uint64(bw) + 7) >> 3
	if packedLen+uint64(patchCount)*5+alpMinOverheadB32 >= uint64(rawLimit) {
		return dst, false
	}

	startLen := len(dst)
	dst = appendHeader(dst, DTypeFloat32, ModeALP, n)
	dst = append(dst, e, f, bw)
	dst = binary.LittleEndian.AppendUint64(dst, minU)
	dst = binary.AppendUvarint(dst, packedLen)
	dst = packALPBits(dst, encoded, patchIdxs, minU, bw)
	dst = binary.AppendUvarint(dst, uint64(patchCount))
	var prevIdx uint64
	for p := 0; p < patchCount; p++ {
		idx := patchIdxs[p]
		delta := idx
		if p > 0 {
			delta = idx - prevIdx
		}
		prevIdx = idx
		dst = binary.AppendUvarint(dst, delta)
		dst = binary.LittleEndian.AppendUint32(dst, math.Float32bits(values[idx]))
	}

	deltaLen := len(dst) - startLen
	if deltaLen >= rawLimit || deltaLen > maxBytes {
		return dst[:startLen], false
	}
	return dst, true
}

func alpBitMaxOffset(bw uint8) uint64 {
	if bw == 64 {
		return math.MaxUint64
	}
	return (uint64(1) << bw) - 1
}

type alpBitUnpacker struct {
	buf   []byte
	pos   int
	acc   uint64
	nbits uint
}

func (u *alpBitUnpacker) refill() {
	if u.nbits > 56 || u.pos >= len(u.buf) {
		return
	}
	if u.pos+8 <= len(u.buf) {
		word := binary.LittleEndian.Uint64(u.buf[u.pos:])
		u.acc |= word << u.nbits
		consumed := (64 - u.nbits) >> 3
		u.pos += int(consumed)
		u.nbits += consumed << 3
		return
	}
	for u.nbits <= 56 && u.pos < len(u.buf) {
		u.acc |= uint64(u.buf[u.pos]) << u.nbits
		u.pos++
		u.nbits += 8
	}
}

func (u *alpBitUnpacker) readWide(bw uint8) uint64 {
	if u.nbits < 32 {
		u.refill()
	}
	lo := u.acc & 0xFFFFFFFF
	u.acc >>= 32
	u.nbits -= 32
	hiBits := uint(bw) - 32
	if u.nbits < hiBits {
		u.refill()
	}
	hi := u.acc & ((uint64(1) << hiBits) - 1)
	u.acc >>= hiBits
	u.nbits -= hiBits
	return lo | (hi << 32)
}

func parseALPPrefix(src []byte, rows int, maxE uint8) (e, f, bw uint8, minU uint64, packed []byte, rest []byte, err error) {
	if rows <= 0 {
		return 0, 0, 0, 0, nil, nil, errInvalidRowCount()
	}
	if len(src) < 11 {
		return 0, 0, 0, 0, nil, nil, errHeaderTruncated()
	}
	e = src[0]
	f = src[1]
	bw = src[2]
	if e > maxE || f > e || bw > 64 {
		return 0, 0, 0, 0, nil, nil, errInvalidModeParam()
	}
	minU = binary.LittleEndian.Uint64(src[3:11])
	pos := 11

	packedLen, read := binary.Uvarint(src[pos:])
	if read <= 0 {
		return 0, 0, 0, 0, nil, nil, errHeaderTruncated()
	}
	pos += read

	totalBits := uint64(rows) * uint64(bw)
	wantBytes := (totalBits + 7) >> 3
	if packedLen != wantBytes {
		return 0, 0, 0, 0, nil, nil, errALPPayloadLengthMismatch()
	}
	if packedLen > uint64(len(src)-pos) {
		return 0, 0, 0, 0, nil, nil, errHeaderTruncated()
	}
	packed = src[pos : pos+int(packedLen)]
	pos += int(packedLen)

	if totalBits > 0 {
		if tail := uint(totalBits & 7); tail != 0 {
			if packed[len(packed)-1]>>tail != 0 {
				return 0, 0, 0, 0, nil, nil, errALPNonZeroPadding()
			}
		}
	}
	return e, f, bw, minU, packed, src[pos:], nil
}

func decodeALP64(dst []float64, src []byte, rows int) error {
	e, f, bw, minU, packed, rest, err := parseALPPrefix(src, rows, alpMaxE64)
	if err != nil {
		return err
	}

	maxAllowed := uint64(math.MaxInt64) - minU
	checkOverflow := alpBitMaxOffset(bw) > maxAllowed
	pf := pow10f64[f]
	pe := pow10f64[e]
	_ = dst[rows-1]

	switch {
	case bw == 0:
		fill := alpDecodeFloat64(int64(minU), e, f)
		for i := 0; i < rows; i++ {
			dst[i] = fill
		}
	case bw == 8 && !checkOverflow:
		if e == 0 {
			for i := 0; i < rows; i++ {
				dst[i] = float64(int64(minU + uint64(packed[i])))
			}
		} else if f == 0 {
			for i := 0; i < rows; i++ {
				dst[i] = float64(int64(minU+uint64(packed[i]))) / pe
			}
		} else {
			for i := 0; i < rows; i++ {
				dst[i] = float64(int64(minU+uint64(packed[i]))) * pf / pe
			}
		}
	case bw == 16 && !checkOverflow:
		if e == 0 {
			for i := 0; i < rows; i++ {
				off := uint64(binary.LittleEndian.Uint16(packed[i*2:]))
				dst[i] = float64(int64(minU + off))
			}
		} else if f == 0 {
			for i := 0; i < rows; i++ {
				off := uint64(binary.LittleEndian.Uint16(packed[i*2:]))
				dst[i] = float64(int64(minU+off)) / pe
			}
		} else {
			for i := 0; i < rows; i++ {
				off := uint64(binary.LittleEndian.Uint16(packed[i*2:]))
				dst[i] = float64(int64(minU+off)) * pf / pe
			}
		}
	case bw == 32 && !checkOverflow:
		if e == 0 {
			for i := 0; i < rows; i++ {
				off := uint64(binary.LittleEndian.Uint32(packed[i*4:]))
				dst[i] = float64(int64(minU + off))
			}
		} else if f == 0 {
			for i := 0; i < rows; i++ {
				off := uint64(binary.LittleEndian.Uint32(packed[i*4:]))
				dst[i] = float64(int64(minU+off)) / pe
			}
		} else {
			for i := 0; i < rows; i++ {
				off := uint64(binary.LittleEndian.Uint32(packed[i*4:]))
				dst[i] = float64(int64(minU+off)) * pf / pe
			}
		}
	case bw == 64:
		for i := 0; i < rows; i++ {
			off := binary.LittleEndian.Uint64(packed[i*8:])
			if checkOverflow && off > maxAllowed {
				return errALPValueOverflow()
			}
			dst[i] = float64(int64(minU+off)) * pf / pe
		}
	case bw <= 56 && !checkOverflow:
		u := alpBitUnpacker{buf: packed}
		mask := (uint64(1) << bw) - 1
		bwu := uint(bw)
		if e == 0 {
			for i := 0; i < rows; i++ {
				if u.nbits < bwu {
					u.refill()
				}
				off := u.acc & mask
				u.acc >>= bwu
				u.nbits -= bwu
				dst[i] = float64(int64(minU + off))
			}
		} else if f == 0 {
			for i := 0; i < rows; i++ {
				if u.nbits < bwu {
					u.refill()
				}
				off := u.acc & mask
				u.acc >>= bwu
				u.nbits -= bwu
				dst[i] = float64(int64(minU+off)) / pe
			}
		} else {
			for i := 0; i < rows; i++ {
				if u.nbits < bwu {
					u.refill()
				}
				off := u.acc & mask
				u.acc >>= bwu
				u.nbits -= bwu
				dst[i] = float64(int64(minU+off)) * pf / pe
			}
		}
	default:
		u := alpBitUnpacker{buf: packed}
		var mask uint64
		if bw <= 56 {
			mask = (uint64(1) << bw) - 1
		}
		bwu := uint(bw)
		for i := 0; i < rows; i++ {
			var off uint64
			if bw <= 56 {
				if u.nbits < bwu {
					u.refill()
				}
				off = u.acc & mask
				u.acc >>= bwu
				u.nbits -= bwu
			} else {
				off = u.readWide(bw)
			}
			if checkOverflow && off > maxAllowed {
				return errALPValueOverflow()
			}
			dst[i] = float64(int64(minU+off)) * pf / pe
		}
	}

	patchCount, read := binary.Uvarint(rest)
	if read <= 0 {
		return errHeaderTruncated()
	}
	pos := read
	if patchCount > uint64(rows) {
		return errInvalidModeParam()
	}
	if patchCount > uint64(len(rest)-pos)/9 {
		return errHeaderTruncated()
	}
	var prevIdx uint64
	for p := uint64(0); p < patchCount; p++ {
		delta, read := binary.Uvarint(rest[pos:])
		if read <= 0 {
			return errHeaderTruncated()
		}
		pos += read
		var idx uint64
		if p == 0 {
			idx = delta
		} else {
			if delta == 0 || delta > uint64(rows)-1-prevIdx {
				return errInvalidModeParam()
			}
			idx = prevIdx + delta
		}
		if idx >= uint64(rows) {
			return errInvalidModeParam()
		}
		if pos+8 > len(rest) {
			return errHeaderTruncated()
		}
		dst[idx] = math.Float64frombits(binary.LittleEndian.Uint64(rest[pos : pos+8]))
		pos += 8
		prevIdx = idx
	}
	if pos != len(rest) {
		return errTrailingBytes()
	}
	return nil
}

func decodeALP32(dst []float32, src []byte, rows int) error {
	e, f, bw, minU, packed, rest, err := parseALPPrefix(src, rows, alpMaxE32)
	if err != nil {
		return err
	}

	maxAllowed := uint64(math.MaxInt64) - minU
	checkOverflow := alpBitMaxOffset(bw) > maxAllowed
	pf := pow10f32[f]
	pe := pow10f32[e]
	_ = dst[rows-1]

	switch {
	case bw == 0:
		fill := alpDecodeFloat32(int64(minU), e, f)
		for i := 0; i < rows; i++ {
			dst[i] = fill
		}
	case bw == 8 && !checkOverflow:
		if e == 0 {
			for i := 0; i < rows; i++ {
				dst[i] = float32(int64(minU + uint64(packed[i])))
			}
		} else if f == 0 {
			for i := 0; i < rows; i++ {
				dst[i] = float32(int64(minU+uint64(packed[i]))) / pe
			}
		} else {
			for i := 0; i < rows; i++ {
				dst[i] = float32(int64(minU+uint64(packed[i]))) * pf / pe
			}
		}
	case bw == 16 && !checkOverflow:
		if e == 0 {
			for i := 0; i < rows; i++ {
				off := uint64(binary.LittleEndian.Uint16(packed[i*2:]))
				dst[i] = float32(int64(minU + off))
			}
		} else if f == 0 {
			for i := 0; i < rows; i++ {
				off := uint64(binary.LittleEndian.Uint16(packed[i*2:]))
				dst[i] = float32(int64(minU+off)) / pe
			}
		} else {
			for i := 0; i < rows; i++ {
				off := uint64(binary.LittleEndian.Uint16(packed[i*2:]))
				dst[i] = float32(int64(minU+off)) * pf / pe
			}
		}
	case bw == 32 && !checkOverflow:
		if e == 0 {
			for i := 0; i < rows; i++ {
				off := uint64(binary.LittleEndian.Uint32(packed[i*4:]))
				dst[i] = float32(int64(minU + off))
			}
		} else if f == 0 {
			for i := 0; i < rows; i++ {
				off := uint64(binary.LittleEndian.Uint32(packed[i*4:]))
				dst[i] = float32(int64(minU+off)) / pe
			}
		} else {
			for i := 0; i < rows; i++ {
				off := uint64(binary.LittleEndian.Uint32(packed[i*4:]))
				dst[i] = float32(int64(minU+off)) * pf / pe
			}
		}
	case bw == 64:
		for i := 0; i < rows; i++ {
			off := binary.LittleEndian.Uint64(packed[i*8:])
			if checkOverflow && off > maxAllowed {
				return errALPValueOverflow()
			}
			dst[i] = float32(int64(minU+off)) * pf / pe
		}
	case bw <= 56 && !checkOverflow:
		u := alpBitUnpacker{buf: packed}
		mask := (uint64(1) << bw) - 1
		bwu := uint(bw)
		if e == 0 {
			for i := 0; i < rows; i++ {
				if u.nbits < bwu {
					u.refill()
				}
				off := u.acc & mask
				u.acc >>= bwu
				u.nbits -= bwu
				dst[i] = float32(int64(minU + off))
			}
		} else if f == 0 {
			for i := 0; i < rows; i++ {
				if u.nbits < bwu {
					u.refill()
				}
				off := u.acc & mask
				u.acc >>= bwu
				u.nbits -= bwu
				dst[i] = float32(int64(minU+off)) / pe
			}
		} else {
			for i := 0; i < rows; i++ {
				if u.nbits < bwu {
					u.refill()
				}
				off := u.acc & mask
				u.acc >>= bwu
				u.nbits -= bwu
				dst[i] = float32(int64(minU+off)) * pf / pe
			}
		}
	default:
		u := alpBitUnpacker{buf: packed}
		var mask uint64
		if bw <= 56 {
			mask = (uint64(1) << bw) - 1
		}
		bwu := uint(bw)
		for i := 0; i < rows; i++ {
			var off uint64
			if bw <= 56 {
				if u.nbits < bwu {
					u.refill()
				}
				off = u.acc & mask
				u.acc >>= bwu
				u.nbits -= bwu
			} else {
				off = u.readWide(bw)
			}
			if checkOverflow && off > maxAllowed {
				return errALPValueOverflow()
			}
			dst[i] = float32(int64(minU+off)) * pf / pe
		}
	}

	patchCount, read := binary.Uvarint(rest)
	if read <= 0 {
		return errHeaderTruncated()
	}
	pos := read
	if patchCount > uint64(rows) {
		return errInvalidModeParam()
	}
	if patchCount > uint64(len(rest)-pos)/5 {
		return errHeaderTruncated()
	}
	var prevIdx uint64
	for p := uint64(0); p < patchCount; p++ {
		delta, read := binary.Uvarint(rest[pos:])
		if read <= 0 {
			return errHeaderTruncated()
		}
		pos += read
		var idx uint64
		if p == 0 {
			idx = delta
		} else {
			if delta == 0 || delta > uint64(rows)-1-prevIdx {
				return errInvalidModeParam()
			}
			idx = prevIdx + delta
		}
		if idx >= uint64(rows) {
			return errInvalidModeParam()
		}
		if pos+4 > len(rest) {
			return errHeaderTruncated()
		}
		dst[idx] = math.Float32frombits(binary.LittleEndian.Uint32(rest[pos : pos+4]))
		pos += 4
		prevIdx = idx
	}
	if pos != len(rest) {
		return errTrailingBytes()
	}
	return nil
}

//go:noinline
func errALPPayloadLengthMismatch() error {
	return errors.New("pco: alp packed bitstream length mismatch")
}

//go:noinline
func errALPNonZeroPadding() error {
	return errors.New("pco: alp packed bitstream has non-zero padding bits")
}

//go:noinline
func errALPValueOverflow() error {
	return errors.New("pco: alp minVal+offset overflow")
}
