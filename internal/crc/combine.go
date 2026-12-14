package crc

// ieeeZeroByteShiftMats[i] is the 32x32 GF(2) linear operator that advances a
// raw (non-inverted) CRC-32/IEEE state by 2^i zero bytes (8 * 2^i zero bits).
// Having 63 powers covers every non-negative 64-bit int length without
// truncation or chunked looping.
var ieeeZeroByteShiftMats [63][32]uint32

// ieeeZeroByteShiftNibbles accelerates the low 32 bits of the zero-byte count
// (0..4 GiB-1) in base 4 (16 two-bit digits, non-zero digit values 1..3),
// pre-expanding each 32x32 GF(2) matrix into eight 4-bit nibble lookup tables
// so each matrix-vector multiply executes in 8 branchless table lookups.
var ieeeZeroByteShiftNibbles [16][3][8][16]uint32

func init() {
	var odd, even [32]uint32
	odd[0] = IEEE
	row := uint32(1)
	for n := 1; n < 32; n++ {
		odd[n] = row
		row <<= 1
	}
	gf2MatrixSquare(&even, &odd)                     // 2 zero bits
	gf2MatrixSquare(&odd, &even)                     // 4 zero bits
	gf2MatrixSquare(&ieeeZeroByteShiftMats[0], &odd) // 8 zero bits = 1 zero byte
	for i := 1; i < len(ieeeZeroByteShiftMats); i++ {
		gf2MatrixSquare(&ieeeZeroByteShiftMats[i], &ieeeZeroByteShiftMats[i-1])
	}

	var combined [32]uint32
	for d := 0; d < len(ieeeZeroByteShiftNibbles); d++ {
		m1 := &ieeeZeroByteShiftMats[2*d]
		m2 := &ieeeZeroByteShiftMats[2*d+1]
		gf2MatrixMul(&combined, m2, m1)
		buildGF2NibbleTable(&ieeeZeroByteShiftNibbles[d][0], m1)
		buildGF2NibbleTable(&ieeeZeroByteShiftNibbles[d][1], m2)
		buildGF2NibbleTable(&ieeeZeroByteShiftNibbles[d][2], &combined)
	}
}

func gf2MatrixTimes(mat *[32]uint32, vec uint32) uint32 {
	var sum uint32
	for i := 0; i < 32; i++ {
		sum ^= mat[i] & -(vec & 1)
		vec >>= 1
	}
	return sum
}

func gf2MatrixSquare(dst, src *[32]uint32) {
	for n := 0; n < 32; n++ {
		dst[n] = gf2MatrixTimes(src, src[n])
	}
}

func gf2MatrixMul(dst, a, b *[32]uint32) {
	for n := 0; n < 32; n++ {
		dst[n] = gf2MatrixTimes(a, b[n])
	}
}

func buildGF2NibbleTable(dst *[8][16]uint32, mat *[32]uint32) {
	for nib := 0; nib < 8; nib++ {
		base := nib * 4
		b0, b1, b2, b3 := mat[base], mat[base+1], mat[base+2], mat[base+3]
		dst[nib][0] = 0
		dst[nib][1] = b0
		dst[nib][2] = b1
		dst[nib][3] = b0 ^ b1
		dst[nib][4] = b2
		dst[nib][5] = b2 ^ b0
		dst[nib][6] = b2 ^ b1
		dst[nib][7] = b2 ^ b0 ^ b1
		dst[nib][8] = b3
		dst[nib][9] = b3 ^ b0
		dst[nib][10] = b3 ^ b1
		dst[nib][11] = b3 ^ b0 ^ b1
		dst[nib][12] = b3 ^ b2
		dst[nib][13] = b3 ^ b2 ^ b0
		dst[nib][14] = b3 ^ b2 ^ b1
		dst[nib][15] = b3 ^ b2 ^ b0 ^ b1
	}
}

func gf2NibbleTimes(tbl *[8][16]uint32, vec uint32) uint32 {
	return tbl[0][vec&0xf] ^
		tbl[1][(vec>>4)&0xf] ^
		tbl[2][(vec>>8)&0xf] ^
		tbl[3][(vec>>12)&0xf] ^
		tbl[4][(vec>>16)&0xf] ^
		tbl[5][(vec>>20)&0xf] ^
		tbl[6][(vec>>24)&0xf] ^
		tbl[7][vec>>28]
}

// gf2ShiftZeroBytes applies the linear GF(2) operator Z^n to vec, where Z
// shifts a raw (non-inverted) CRC-32/IEEE state by one zero byte.
// Callers must pass n <= math.MaxInt64 (bit 63 clear).
func gf2ShiftZeroBytes(vec uint32, n uint64) uint32 {
	if vec == 0 || n == 0 {
		return vec
	}
	low := uint32(n)
	for d := 0; low != 0; d, low = d+1, low>>2 {
		if digit := low & 3; digit != 0 {
			vec = gf2NibbleTimes(&ieeeZeroByteShiftNibbles[d][digit-1], vec)
		}
	}
	rem := n >> 32
	for bit := 32; rem != 0; bit, rem = bit+1, rem>>1 {
		if rem&1 != 0 {
			vec = gf2MatrixTimes(&ieeeZeroByteShiftMats[bit], vec)
		}
	}
	return vec
}

// Combine returns the CRC-32/IEEE checksum of a||b given crc1 = Checksum(a),
// crc2 = Checksum(b), and len2 = len(b).
//
// If len2 <= 0, Combine returns crc1.
func Combine(crc1, crc2 uint32, len2 int) uint32 {
	if len2 <= 0 {
		return crc1
	}
	return gf2ShiftZeroBytes(crc1, uint64(len2)) ^ crc2
}

// AppendZeros returns Update(sum, make([]byte, n)) under the CRC-32/IEEE
// polynomial without materializing or scanning the zero bytes.
//
// Because CRC-32/IEEE pre-XORs and post-XORs the register by 0xFFFFFFFF,
// advancing sum by n zero bytes shifts the raw (inverted) register and
// re-applies the final inversion: Z^n(sum^0xFFFFFFFF) ^ 0xFFFFFFFF.
//
// If n <= 0, AppendZeros returns sum.
func AppendZeros(sum uint32, n int) uint32 {
	if n <= 0 {
		return sum
	}
	return gf2ShiftZeroBytes(sum^0xffffffff, uint64(n)) ^ 0xffffffff
}
