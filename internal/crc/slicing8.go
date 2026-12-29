package crc

import "encoding/binary"

// crcSlicing8MaxLen is the input byte threshold below which pure-Go
// slicing-by-8 beats go-crc32-asm's sub-64-byte byte-at-a-time fallback.
const crcSlicing8MaxLen = 64

var ieeeSlicing8Table = makeIEEESlicing8Table()

func makeIEEESlicing8Table() [8][256]uint32 {
	var tab [8][256]uint32
	for i := 0; i < 256; i++ {
		c := uint32(i)
		for j := 0; j < 8; j++ {
			if c&1 != 0 {
				c = (c >> 1) ^ IEEE
			} else {
				c >>= 1
			}
		}
		tab[0][i] = c
	}
	for i := 0; i < 256; i++ {
		c := tab[0][i]
		for k := 1; k < 8; k++ {
			c = tab[0][byte(c)] ^ (c >> 8)
			tab[k][i] = c
		}
	}
	return tab
}

// updateIEEESlicing8 extends crc with p using the reflected CRC-32/IEEE
// polynomial via endian-safe 8-byte slicing.
func updateIEEESlicing8(crc uint32, p []byte) uint32 {
	if len(p) == 0 {
		return crc
	}
	crc = ^crc
	for len(p) >= 8 {
		v0 := binary.LittleEndian.Uint32(p[:4]) ^ crc
		v1 := binary.LittleEndian.Uint32(p[4:8])
		crc = ieeeSlicing8Table[0][byte(v1>>24)] ^
			ieeeSlicing8Table[1][byte(v1>>16)] ^
			ieeeSlicing8Table[2][byte(v1>>8)] ^
			ieeeSlicing8Table[3][byte(v1)] ^
			ieeeSlicing8Table[4][byte(v0>>24)] ^
			ieeeSlicing8Table[5][byte(v0>>16)] ^
			ieeeSlicing8Table[6][byte(v0>>8)] ^
			ieeeSlicing8Table[7][byte(v0)]
		p = p[8:]
	}
	for _, b := range p {
		crc = ieeeSlicing8Table[0][byte(crc)^b] ^ (crc >> 8)
	}
	return ^crc
}
