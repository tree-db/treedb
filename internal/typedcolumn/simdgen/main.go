// Command simdgen generates AVX2 amd64 assembly kernels and Go stub declarations
// for internal/typedcolumn using github.com/honeycombio/avo.
//
// Invoke from internal/typedcolumn via:
//
//	go generate .
package main

import (
	"fmt"

	. "github.com/honeycombio/avo/build"
	. "github.com/honeycombio/avo/operand"
	. "github.com/honeycombio/avo/reg"
)

func main() {
	ConstraintExpr("amd64,!purego,!noasm")

	// Shared RODATA constants and LUTs.
	ro := emitROData()

	// 1. Delta-varint unpacking (top columnar integer decode hotspot).
	genUnpackDeltaVarintsAll1Byte(ro)
	genUnpackDeltaVarintsBulk(ro)

	// 2. Low-cardinality uint32 code unpacking with fused cardinality max-check.
	genUnpackUint8CodesToUint32()
	genUnpackUint16CodesToUint32()
	genUnpackUint32Codes()

	// 3. Validated low-cardinality uint32 code count & bitmask filtering.
	genCountEqUint8Validated()
	genCountEqUint16Validated()
	genCountEqUint32Validated()
	genFilterEqUint8MaskValidated()
	genFilterEqUint16MaskValidated()
	genFilterEqUint32MaskValidated()

	// 4. Delta-bitpack block unpacking (byte-aligned 8/16/32/64 + general 1..15 & 17..31).
	genUnpackDeltaBitpackW8()
	genUnpackDeltaBitpackW16()
	genUnpackDeltaBitpackW32()
	genUnpackDeltaBitpackW64()
	genUnpackDeltaBitpackNarrow(ro)
	genUnpackDeltaBitpackWide(ro)

	// 5. General-purpose arbitrary bit-width (1..24) uint32 bit-packing unpack.
	genUnpackBitPackedUint32(ro)

	// 6. Vectorized int64 range predicate -> 64-bit word bitmask + match count.
	genFilterInt64RangeMask()

	// 7. Fused uint8/uint16 range predicate -> 64-bit word bitmask + match count.
	genFilterUint8RangeMask()
	genFilterUint16RangeMask()

	// 8. AVX2 integer widening (int8/int16/int32/uint32 -> int64) for cached granule scans.
	genWidenToInt64("widenInt8ToInt64AVX2", "*int8", 1, VPMOVSXBQ)
	genWidenToInt64("widenInt16ToInt64AVX2", "*int16", 2, VPMOVSXWQ)
	genWidenToInt64("widenInt32ToInt64AVX2", "*int32", 4, VPMOVSXDQ)
	genWidenToInt64("widenUint32ToInt64AVX2", "*uint32", 4, VPMOVZXDQ)

	Generate()
}

type roData struct {
	mask7f32     Mem
	mask0132     Mem
	mask7f00_16  Mem
	mask007f_16  Mem
	mul1_16384   Mem
	oneQ64       Mem
	varintMeta   Mem
	varintShuf   Mem
	narrowShift0 Mem
	narrowShift1 Mem
	narrowMask   Mem
	narrowB4     Mem
	wideShuf0    Mem
	wideShuf1    Mem
	wideShift0   Mem
	wideShift1   Mem
	wideMask     Mem
	wideB4       Mem
	u32Shuf      Mem
	u32Shift     Mem
	u32Mask      Mem
	u32B4        Mem
}

func emitROData() roData {
	var ro roData

	ro.mask7f32 = GLOBL("avoMask7f32", RODATA|NOPTR)
	for i := 0; i < 32; i += 8 {
		DATA(i, U64(0x7f7f7f7f7f7f7f7f))
	}

	ro.mask0132 = GLOBL("avoMask0132", RODATA|NOPTR)
	for i := 0; i < 32; i += 8 {
		DATA(i, U64(0x0101010101010101))
	}

	ro.mask7f00_16 = GLOBL("avoMask7f00_16", RODATA|NOPTR)
	DATA(0, U64(0x7f007f007f007f00))
	DATA(8, U64(0x7f007f007f007f00))

	ro.mask007f_16 = GLOBL("avoMask007f_16", RODATA|NOPTR)
	DATA(0, U64(0x007f007f007f007f))
	DATA(8, U64(0x007f007f007f007f))

	// VPMADDWD multiplier: [1, 16384, 1, 16384, 1, 16384, 1, 16384] as int16.
	ro.mul1_16384 = GLOBL("avoMul1_16384", RODATA|NOPTR)
	DATA(0, U64(0x4000000140000001))
	DATA(8, U64(0x4000000140000001))

	ro.oneQ64 = GLOBL("avoOneQ64", RODATA|NOPTR)
	for i := 0; i < 32; i += 8 {
		DATA(i, U64(1))
	}

	// Masked-VByte 8-bit LUT (256 entries) for up to 4 varints of length 1..4 bytes each.
	// meta[m] = (consumed << 4) | count, where count in 0..4, consumed in 0..8.
	// shuf[m] = 16-byte VPSHUFB mask placing each decoded varint into a 32-bit lane.
	var metaBytes [256]byte
	var shufBytes [256 * 16]byte
	for i := range shufBytes {
		shufBytes[i] = 0x80
	}
	for m := 0; m < 256; m++ {
		pos := 0
		count := 0
		for count < 4 && pos < 8 {
			q := pos
			for q < 8 && (m&(1<<uint(q))) != 0 {
				q++
			}
			if q >= 8 {
				break
			}
			length := q - pos + 1
			if length > 4 {
				break
			}
			base := m*16 + count*4
			for b := 0; b < length; b++ {
				shufBytes[base+b] = byte(pos + b)
			}
			pos = q + 1
			count++
		}
		metaBytes[m] = byte((pos << 4) | count)
	}
	ro.varintMeta = GLOBL("avoVarintMetaLUT", RODATA|NOPTR)
	for i, b := range metaBytes {
		DATA(i, U8(b))
	}
	ro.varintShuf = GLOBL("avoVarintShufLUT", RODATA|NOPTR)
	for i := 0; i < len(shufBytes); i += 8 {
		v := uint64(shufBytes[i]) |
			uint64(shufBytes[i+1])<<8 |
			uint64(shufBytes[i+2])<<16 |
			uint64(shufBytes[i+3])<<24 |
			uint64(shufBytes[i+4])<<32 |
			uint64(shufBytes[i+5])<<40 |
			uint64(shufBytes[i+6])<<48 |
			uint64(shufBytes[i+7])<<56
		DATA(i, U64(v))
	}

	// Narrow delta-bitpack tables for bw in 0..15 (indexed by bw).
	ro.narrowShift0 = GLOBL("avoNarrowShift0LUT", RODATA|NOPTR)
	for bw := 0; bw < 16; bw++ {
		for lane := 0; lane < 4; lane++ {
			DATA(bw*32+lane*8, U64(uint64(lane*bw)))
		}
	}
	ro.narrowShift1 = GLOBL("avoNarrowShift1LUT", RODATA|NOPTR)
	for bw := 0; bw < 16; bw++ {
		s4 := (4 * bw) & 7
		for lane := 0; lane < 4; lane++ {
			DATA(bw*32+lane*8, U64(uint64(s4+lane*bw)))
		}
	}
	ro.narrowMask = GLOBL("avoNarrowMaskLUT", RODATA|NOPTR)
	for bw := 0; bw < 16; bw++ {
		var mask uint64
		if bw > 0 {
			mask = (uint64(1) << uint(bw)) - 1
		}
		DATA(bw*8, U64(mask))
	}
	ro.narrowB4 = GLOBL("avoNarrowB4LUT", RODATA|NOPTR)
	for bw := 0; bw < 16; bw++ {
		DATA(bw*8, U64(uint64((4*bw)>>3)))
	}

	// Wide delta-bitpack tables for bw in 17..31 (indexed by bw - 17, 15 entries).
	ro.wideShuf0 = GLOBL("avoWideShuf0LUT", RODATA|NOPTR)
	for bw := 17; bw <= 31; bw++ {
		idx := bw - 17
		emitQwordShuf32(idx*32, bw, 0)
	}
	ro.wideShuf1 = GLOBL("avoWideShuf1LUT", RODATA|NOPTR)
	for bw := 17; bw <= 31; bw++ {
		idx := bw - 17
		emitQwordShuf32(idx*32, bw, (4*bw)&7)
	}
	ro.wideShift0 = GLOBL("avoWideShift0LUT", RODATA|NOPTR)
	for bw := 17; bw <= 31; bw++ {
		idx := bw - 17
		for lane := 0; lane < 4; lane++ {
			DATA(idx*32+lane*8, U64(uint64((lane*bw)&7)))
		}
	}
	ro.wideShift1 = GLOBL("avoWideShift1LUT", RODATA|NOPTR)
	for bw := 17; bw <= 31; bw++ {
		idx := bw - 17
		s4 := (4 * bw) & 7
		for lane := 0; lane < 4; lane++ {
			DATA(idx*32+lane*8, U64(uint64((s4+lane*bw)&7)))
		}
	}
	ro.wideMask = GLOBL("avoWideMaskLUT", RODATA|NOPTR)
	for bw := 17; bw <= 31; bw++ {
		idx := bw - 17
		DATA(idx*8, U64((uint64(1)<<uint(bw))-1))
	}
	ro.wideB4 = GLOBL("avoWideB4LUT", RODATA|NOPTR)
	for bw := 17; bw <= 31; bw++ {
		idx := bw - 17
		DATA(idx*8, U64(uint64((4*bw)>>3)))
	}

	// General uint32 bit-pack tables for bw in 0..24 (indexed by bw, 25 entries).
	// Low 128-bit lane holds bytes 0..15 from (src); high 128-bit lane holds bytes 0..15 from (src+b4).
	ro.u32Shuf = GLOBL("avoU32ShufLUT", RODATA|NOPTR)
	for bw := 0; bw <= 24; bw++ {
		var entry [32]byte
		for i := range entry {
			entry[i] = 0x80
		}
		if bw > 0 {
			for lane := 0; lane < 4; lane++ {
				bitPos := lane * bw
				bytePos := bitPos >> 3
				bitShift := bitPos & 7
				nBytes := (bitShift + bw + 7) >> 3
				for b := 0; b < nBytes && b < 4; b++ {
					entry[lane*4+b] = byte(bytePos + b)
				}
			}
			s4 := (4 * bw) & 7
			for lane := 0; lane < 4; lane++ {
				bitPos := s4 + lane*bw
				bytePos := bitPos >> 3
				bitShift := bitPos & 7
				nBytes := (bitShift + bw + 7) >> 3
				for b := 0; b < nBytes && b < 4; b++ {
					entry[16+lane*4+b] = byte(bytePos + b)
				}
			}
		}
		for o := 0; o < 32; o += 8 {
			v := uint64(entry[o]) |
				uint64(entry[o+1])<<8 |
				uint64(entry[o+2])<<16 |
				uint64(entry[o+3])<<24 |
				uint64(entry[o+4])<<32 |
				uint64(entry[o+5])<<40 |
				uint64(entry[o+6])<<48 |
				uint64(entry[o+7])<<56
			DATA(bw*32+o, U64(v))
		}
	}
	ro.u32Shift = GLOBL("avoU32ShiftLUT", RODATA|NOPTR)
	for bw := 0; bw <= 24; bw++ {
		s4 := (4 * bw) & 7
		for lane := 0; lane < 4; lane++ {
			DATA(bw*32+lane*4, U32(uint32((lane*bw)&7)))
		}
		for lane := 0; lane < 4; lane++ {
			DATA(bw*32+16+lane*4, U32(uint32((s4+lane*bw)&7)))
		}
	}
	ro.u32Mask = GLOBL("avoU32MaskLUT", RODATA|NOPTR)
	for bw := 0; bw <= 24; bw++ {
		var mask uint32
		if bw > 0 {
			mask = (uint32(1) << uint(bw)) - 1
		}
		DATA(bw*4, U32(mask))
	}
	ro.u32B4 = GLOBL("avoU32B4LUT", RODATA|NOPTR)
	for bw := 0; bw <= 24; bw++ {
		DATA(bw*8, U64(uint64((4*bw)>>3)))
	}

	return ro
}

func emitQwordShuf32(baseOffset, bw, startBit int) {
	var entry [32]byte
	for i := range entry {
		entry[i] = 0x80
	}
	for lane := 0; lane < 4; lane++ {
		bitPos := startBit + lane*bw
		bytePos := bitPos >> 3
		bitShift := bitPos & 7
		nBytes := (bitShift + bw + 7) >> 3
		for b := 0; b < nBytes && b < 8; b++ {
			entry[lane*8+b] = byte(bytePos + b)
		}
	}
	for o := 0; o < 32; o += 8 {
		v := uint64(entry[o]) |
			uint64(entry[o+1])<<8 |
			uint64(entry[o+2])<<16 |
			uint64(entry[o+3])<<24 |
			uint64(entry[o+4])<<32 |
			uint64(entry[o+5])<<40 |
			uint64(entry[o+6])<<48 |
			uint64(entry[o+7])<<56
		DATA(baseOffset+o, U64(v))
	}
}

// ============================================================================
// 1A. unpackDeltaVarintsAll1ByteAVX2
// ============================================================================

func genUnpackDeltaVarintsAll1Byte(ro roData) {
	TEXT("unpackDeltaVarintsAll1ByteAVX2", NOSPLIT, "func(dst *int64, src *byte, n int) int")
	Pragma("noescape")
	Doc("unpackDeltaVarintsAll1ByteAVX2 decodes 32-element chunks of 1-byte zigzag varints (<0x80).",
		"Returns the number of decoded elements (multiple of 32), or -1 if any byte >= 0x80.")

	dst := Load(Param("dst"), GP64())
	src := Load(Param("src"), GP64())
	n := Load(Param("n"), GP64())

	processed := GP64()
	XORQ(processed, processed)

	yZero := YMM()
	yMask7f := YMM()
	yMask01 := YMM()
	VPXOR(yZero, yZero, yZero)
	VMOVDQU(ro.mask7f32, yMask7f)
	VMOVDQU(ro.mask0132, yMask01)

	Label("loop32")
	CMPQ(n, U32(32))
	JL(LabelRef("done"))

	yIn := YMM()
	VMOVDQU(Mem{Base: src}, yIn)

	msb := GP32()
	VPMOVMSKB(yIn, msb)
	TESTL(msb, msb)
	JNZ(LabelRef("invalid"))

	// Vectorized unzigzag on 32 bytes: ((u >> 1) & 0x7f) ^ -(u & 1)
	yHalf := YMM()
	yOdd := YMM()
	VPSRLW(U8(1), yIn, yHalf)
	VPAND(yMask7f, yHalf, yHalf)
	VPAND(yMask01, yIn, yOdd)
	VPSUBB(yOdd, yZero, yOdd)
	VPXOR(yOdd, yHalf, yHalf)

	// Sign-extend low 16 bytes -> 16 int64s.
	xLo := yHalf.AsX()
	emitSignExtend16Int8ToInt64(xLo, dst, 0)

	// Sign-extend high 16 bytes -> 16 int64s.
	xHi := XMM()
	VEXTRACTI128(U8(1), yHalf, xHi)
	emitSignExtend16Int8ToInt64(xHi, dst, 128)

	ADDQ(U32(32), src)
	ADDQ(U32(256), dst)
	ADDQ(U32(32), processed)
	SUBQ(U32(32), n)
	JMP(LabelRef("loop32"))

	Label("invalid")
	XORQ(processed, processed)
	DECQ(processed)

	Label("done")
	VZEROUPPER()
	Store(processed, ReturnIndex(0))
	RET()
}

func emitSignExtend16Int8ToInt64(xSrc Register, dst GP64Reg, baseOff int) {
	y0 := YMM()
	y1 := YMM()
	y2 := YMM()
	y3 := YMM()
	xShift1 := XMM()
	xShift2 := XMM()
	xShift3 := XMM()

	VPMOVSXBQ(xSrc, y0)
	VMOVDQU(y0, Mem{Base: dst, Disp: baseOff})

	VPSRLDQ(U8(4), xSrc, xShift1)
	VPMOVSXBQ(xShift1, y1)
	VMOVDQU(y1, Mem{Base: dst, Disp: baseOff + 32})

	VPSRLDQ(U8(8), xSrc, xShift2)
	VPMOVSXBQ(xShift2, y2)
	VMOVDQU(y2, Mem{Base: dst, Disp: baseOff + 64})

	VPSRLDQ(U8(12), xSrc, xShift3)
	VPMOVSXBQ(xShift3, y3)
	VMOVDQU(y3, Mem{Base: dst, Disp: baseOff + 96})
}

type GP64Reg = Register

// ============================================================================
// 1B. unpackDeltaVarintsBulkAVX2
// ============================================================================

func genUnpackDeltaVarintsBulk(ro roData) {
	TEXT("unpackDeltaVarintsBulkAVX2", NOSPLIT, "func(dst *int64, src *byte, rows int, rawLen int) (decoded int, consumed int)")
	Pragma("noescape")
	Doc("unpackDeltaVarintsBulkAVX2 decodes mixed 1..8 byte zigzag varints using AVX2 Masked-VByte LUTs",
		"with dedicated 16x 1-byte and 8x 2-byte fast paths. Returns (decodedRows, consumedBytes).")

	dst := Load(Param("dst"), GP64())
	src := Load(Param("src"), GP64())
	rowsLeft := Load(Param("rows"), GP64())
	rawLen := Load(Param("rawLen"), GP64())

	CMPQ(rawLen, U32(16))
	JL(LabelRef("done"))

	// Safe end pointer: srcEndSafe = src + rawLen - 16
	srcEndSafe := GP64()
	LEAQ(Mem{Base: src, Index: rawLen, Scale: 1, Disp: -16}, srcEndSafe)

	metaBase := GP64()
	shufBase := GP64()
	LEAQ(ro.varintMeta, metaBase)
	LEAQ(ro.varintShuf, shufBase)

	yZero := YMM()
	yOne := YMM()
	VPXOR(yZero, yZero, yZero)
	VMOVDQU(ro.oneQ64, yOne)

	xMask7f00 := XMM()
	xMask007f := XMM()
	xMul := XMM()
	VMOVDQU(ro.mask7f00_16, xMask7f00)
	VMOVDQU(ro.mask007f_16, xMask007f)
	VMOVDQU(ro.mul1_16384, xMul)

	Label("loop")
	CMPQ(rowsLeft, U32(4))
	JL(LabelRef("done"))
	CMPQ(src, srcEndSafe)
	JA(LabelRef("done"))

	xIn := XMM()
	VMOVDQU(Mem{Base: src}, xIn)

	mask32 := GP32()
	VPMOVMSKB(xIn, mask32)

	// Fast path A: all 16 bytes are 1-byte varints (< 0x80).
	TESTL(mask32, mask32)
	JNZ(LabelRef("check2b"))
	CMPQ(rowsLeft, U32(16))
	JL(LabelRef("lut1to4"))

	xHalf := XMM()
	xOdd := XMM()
	VPSRLW(U8(1), xIn, xHalf)
	VPAND(ro.mask7f32, xHalf, xHalf)
	VPAND(ro.mask0132, xIn, xOdd)
	VPSUBB(xOdd, yZero.AsX(), xOdd)
	VPXOR(xOdd, xHalf, xHalf)
	emitSignExtend16Int8ToInt64(xHalf, dst, 0)

	ADDQ(U32(16), src)
	ADDQ(U32(128), dst)
	SUBQ(U32(16), rowsLeft)
	JMP(LabelRef("loop"))

	// Fast path B: all 16 bytes are 8 consecutive 2-byte varints (mask == 0x5555).
	Label("check2b")
	CMPL(mask32, U32(0x5555))
	JNE(LabelRef("lut1to4"))
	CMPQ(rowsLeft, U32(8))
	JL(LabelRef("lut1to4"))

	xHi := XMM()
	VPAND(xMask7f00, xIn, xHi)
	VPSRLW(U8(1), xHi, xHi)
	VPAND(xMask007f, xIn, xIn)
	VPOR(xHi, xIn, xIn) // 8 x 14-bit unsigned ints in XMM

	yLo4 := YMM()
	ySign := YMM()
	VPMOVZXWQ(xIn, yLo4)
	VPAND(yOne, yLo4, ySign)
	VPSRLQ(U8(1), yLo4, yLo4)
	VPSUBQ(ySign, yZero, ySign)
	VPXOR(ySign, yLo4, yLo4)
	VMOVDQU(yLo4, Mem{Base: dst})

	VPSRLDQ(U8(8), xIn, xIn)
	yHi4 := YMM()
	VPMOVZXWQ(xIn, yHi4)
	VPAND(yOne, yHi4, ySign)
	VPSRLQ(U8(1), yHi4, yHi4)
	VPSUBQ(ySign, yZero, ySign)
	VPXOR(ySign, yHi4, yHi4)
	VMOVDQU(yHi4, Mem{Base: dst, Disp: 32})

	ADDQ(U32(16), src)
	ADDQ(U32(64), dst)
	SUBQ(U32(8), rowsLeft)
	JMP(LabelRef("loop"))

	// General Masked-VByte 1..4 byte LUT path (1..4 varints per iteration, zero length branches).
	Label("lut1to4")
	m64 := GP64()
	MOVL(mask32, m64.As32())
	ANDQ(U32(0xFF), m64)

	meta := GP64()
	MOVBLZX(Mem{Base: metaBase, Index: m64, Scale: 1}, meta.As32())
	count := GP64()
	MOVQ(meta, count)
	ANDQ(U32(0x0F), count)
	JZ(LabelRef("slow5to8"))

	shufOff := GP64()
	MOVQ(m64, shufOff)
	SHLQ(U8(4), shufOff)
	VPSHUFB(Mem{Base: shufBase, Index: shufOff, Scale: 1}, xIn, xIn)

	// Pack 7+7 bits in each uint16 lane, then 14+14 bits in each uint32 lane via VPMADDWD.
	xTmp := XMM()
	VPAND(xMask7f00, xIn, xTmp)
	VPSRLW(U8(1), xTmp, xTmp)
	VPAND(xMask007f, xIn, xIn)
	VPOR(xTmp, xIn, xIn)
	VPMADDWD(xMul, xIn, xIn) // 4 x 28-bit unsigned ints

	yVal := YMM()
	ySgn := YMM()
	VPMOVZXDQ(xIn, yVal)
	VPAND(yOne, yVal, ySgn)
	VPSRLQ(U8(1), yVal, yVal)
	VPSUBQ(ySgn, yZero, ySgn)
	VPXOR(ySgn, yVal, yVal)
	VMOVDQU(yVal, Mem{Base: dst}) // Safe: rowsLeft >= 4

	consumed := GP64()
	MOVQ(meta, consumed)
	SHRQ(U8(4), consumed)
	ADDQ(consumed, src)
	SUBQ(count, rowsLeft)
	LEAQ(Mem{Base: dst, Index: count, Scale: 8}, dst)
	JMP(LabelRef("loop"))

	// Inline 5..8 byte varint decoder (falls back to Go only for 9..10B or invalid).
	Label("slow5to8")
	hiMask := GP32()
	MOVL(mask32, hiMask)
	SHRL(U8(4), hiMask)
	ANDL(U32(0x0F), hiMask)
	CMPL(hiMask, U32(0x0F))
	JE(LabelRef("done"))

	// wLo = uint32(src[0:4])
	wLo := GP64()
	MOVL(Mem{Base: src}, wLo.As32())
	t1 := GP64()
	MOVQ(wLo, t1)
	ANDQ(U32(0x7f007f00), t1)
	SHRQ(U8(1), t1)
	ANDQ(U32(0x007f007f), wLo)
	ORQ(t1, wLo)
	// uLo = (wLo & 0x3fff) | ((wLo >> 16) << 14)
	uLo := GP64()
	MOVQ(wLo, uLo)
	ANDQ(U32(0x3fff), uLo)
	SHRQ(U8(16), wLo)
	SHLQ(U8(14), wLo)
	ORQ(wLo, uLo)

	// wHi = uint32(src[4:8]), termHi = ^wHi & 0x80808080 (guaranteed nonzero).
	wHi := GP64()
	MOVL(Mem{Base: src, Disp: 4}, wHi.As32())
	termHi := GP32()
	MOVL(wHi.As32(), termHi)
	NOTL(termHi)
	ANDL(U32(0x80808080), termHi)

	lowBit := GP32()
	MOVL(termHi, lowBit)
	NEGL(lowBit)
	ANDL(termHi, lowBit)
	DECL(lowBit) // mask = (termHi & -termHi) - 1
	ANDL(lowBit, wHi.As32())

	t2 := GP64()
	MOVQ(wHi, t2)
	ANDQ(U32(0x7f007f00), t2)
	SHRQ(U8(1), t2)
	ANDQ(U32(0x007f007f), wHi)
	ORQ(t2, wHi)
	uHi := GP64()
	MOVQ(wHi, uHi)
	ANDQ(U32(0x3fff), uHi)
	SHRQ(U8(16), wHi)
	SHLQ(U8(14), wHi)
	ORQ(wHi, uHi)

	// u = uLo | (uHi << 28)
	SHLQ(U8(28), uHi)
	ORQ(uHi, uLo)

	// unzigzag: (u >> 1) ^ -(u & 1)
	sgn := GP64()
	MOVQ(uLo, sgn)
	ANDQ(U32(1), sgn)
	NEGQ(sgn)
	SHRQ(U8(1), uLo)
	XORQ(sgn, uLo)
	MOVQ(uLo, Mem{Base: dst})

	// nBytes = 5 + (bsfl(termHi) >> 3)
	nBytes := GP64()
	BSFL(termHi, nBytes.As32())
	SHRL(U8(3), nBytes.As32())
	ADDQ(U32(5), nBytes)
	ADDQ(nBytes, src)
	ADDQ(U32(8), dst)
	DECQ(rowsLeft)
	JMP(LabelRef("loop"))

	Label("done")
	origRows := Load(Param("rows"), GP64())
	origSrc := Load(Param("src"), GP64())
	SUBQ(rowsLeft, origRows)
	SUBQ(origSrc, src)
	VZEROUPPER()
	Store(origRows, Return("decoded"))
	Store(src, Return("consumed"))
	RET()
}

// ============================================================================
// 2. DecodeUint32CodesInto: unpack uint8/uint16/uint32 -> []uint32 + maxCode
// ============================================================================

func genUnpackUint8CodesToUint32() {
	TEXT("unpackUint8CodesToUint32AVX2", NOSPLIT, "func(dst *uint32, src *byte, n int) uint32")
	Pragma("noescape")
	Doc("unpackUint8CodesToUint32AVX2 zero-extends n bytes to uint32s and returns max(src).")

	dst := Load(Param("dst"), GP64())
	src := Load(Param("src"), GP64())
	n := Load(Param("n"), GP64())

	yMax := YMM()
	VPXOR(yMax, yMax, yMax)

	Label("loop32")
	CMPQ(n, U32(32))
	JL(LabelRef("loop8"))

	y0, y1, y2, y3 := YMM(), YMM(), YMM(), YMM()
	VPMOVZXBD(Mem{Base: src, Disp: 0}, y0)
	VPMOVZXBD(Mem{Base: src, Disp: 8}, y1)
	VPMOVZXBD(Mem{Base: src, Disp: 16}, y2)
	VPMOVZXBD(Mem{Base: src, Disp: 24}, y3)
	VPMAXUD(y0, yMax, yMax)
	VPMAXUD(y1, yMax, yMax)
	VPMAXUD(y2, yMax, yMax)
	VPMAXUD(y3, yMax, yMax)
	VMOVDQU(y0, Mem{Base: dst, Disp: 0})
	VMOVDQU(y1, Mem{Base: dst, Disp: 32})
	VMOVDQU(y2, Mem{Base: dst, Disp: 64})
	VMOVDQU(y3, Mem{Base: dst, Disp: 96})

	ADDQ(U32(32), src)
	ADDQ(U32(128), dst)
	SUBQ(U32(32), n)
	JMP(LabelRef("loop32"))

	Label("loop8")
	CMPQ(n, U32(8))
	JL(LabelRef("reduce"))

	yt := YMM()
	VPMOVZXBD(Mem{Base: src}, yt)
	VPMAXUD(yt, yMax, yMax)
	VMOVDQU(yt, Mem{Base: dst})
	ADDQ(U32(8), src)
	ADDQ(U32(32), dst)
	SUBQ(U32(8), n)
	JMP(LabelRef("loop8"))

	Label("reduce")
	maxCode := emitHorizontalMaxU32(yMax)

	Label("tail")
	TESTQ(n, n)
	JZ(LabelRef("done"))
	v := GP32()
	MOVBLZX(Mem{Base: src}, v)
	MOVL(v, Mem{Base: dst})
	CMPL(v, maxCode)
	CMOVLHI(v, maxCode)
	INCQ(src)
	ADDQ(U32(4), dst)
	DECQ(n)
	JMP(LabelRef("tail"))

	Label("done")
	VZEROUPPER()
	Store(maxCode, ReturnIndex(0))
	RET()
}

func genUnpackUint16CodesToUint32() {
	TEXT("unpackUint16CodesToUint32AVX2", NOSPLIT, "func(dst *uint32, src *byte, n int) uint32")
	Pragma("noescape")
	Doc("unpackUint16CodesToUint32AVX2 zero-extends n little-endian uint16s to uint32s and returns max(src).")

	dst := Load(Param("dst"), GP64())
	src := Load(Param("src"), GP64())
	n := Load(Param("n"), GP64())

	yMax := YMM()
	VPXOR(yMax, yMax, yMax)

	Label("loop32")
	CMPQ(n, U32(32))
	JL(LabelRef("loop8"))

	y0, y1, y2, y3 := YMM(), YMM(), YMM(), YMM()
	VPMOVZXWD(Mem{Base: src, Disp: 0}, y0)
	VPMOVZXWD(Mem{Base: src, Disp: 16}, y1)
	VPMOVZXWD(Mem{Base: src, Disp: 32}, y2)
	VPMOVZXWD(Mem{Base: src, Disp: 48}, y3)
	VPMAXUD(y0, yMax, yMax)
	VPMAXUD(y1, yMax, yMax)
	VPMAXUD(y2, yMax, yMax)
	VPMAXUD(y3, yMax, yMax)
	VMOVDQU(y0, Mem{Base: dst, Disp: 0})
	VMOVDQU(y1, Mem{Base: dst, Disp: 32})
	VMOVDQU(y2, Mem{Base: dst, Disp: 64})
	VMOVDQU(y3, Mem{Base: dst, Disp: 96})

	ADDQ(U32(64), src)
	ADDQ(U32(128), dst)
	SUBQ(U32(32), n)
	JMP(LabelRef("loop32"))

	Label("loop8")
	CMPQ(n, U32(8))
	JL(LabelRef("reduce"))

	yt := YMM()
	VPMOVZXWD(Mem{Base: src}, yt)
	VPMAXUD(yt, yMax, yMax)
	VMOVDQU(yt, Mem{Base: dst})
	ADDQ(U32(16), src)
	ADDQ(U32(32), dst)
	SUBQ(U32(8), n)
	JMP(LabelRef("loop8"))

	Label("reduce")
	maxCode := emitHorizontalMaxU32(yMax)

	Label("tail")
	TESTQ(n, n)
	JZ(LabelRef("done"))
	v := GP32()
	MOVWLZX(Mem{Base: src}, v)
	MOVL(v, Mem{Base: dst})
	CMPL(v, maxCode)
	CMOVLHI(v, maxCode)
	ADDQ(U32(2), src)
	ADDQ(U32(4), dst)
	DECQ(n)
	JMP(LabelRef("tail"))

	Label("done")
	VZEROUPPER()
	Store(maxCode, ReturnIndex(0))
	RET()
}

func genUnpackUint32Codes() {
	TEXT("unpackUint32CodesAVX2", NOSPLIT, "func(dst *uint32, src *byte, n int) uint32")
	Pragma("noescape")
	Doc("unpackUint32CodesAVX2 copies n little-endian uint32s to dst and returns max(src).")

	dst := Load(Param("dst"), GP64())
	src := Load(Param("src"), GP64())
	n := Load(Param("n"), GP64())

	yMax := YMM()
	VPXOR(yMax, yMax, yMax)

	Label("loop32")
	CMPQ(n, U32(32))
	JL(LabelRef("loop8"))

	y0, y1, y2, y3 := YMM(), YMM(), YMM(), YMM()
	VMOVDQU(Mem{Base: src, Disp: 0}, y0)
	VMOVDQU(Mem{Base: src, Disp: 32}, y1)
	VMOVDQU(Mem{Base: src, Disp: 64}, y2)
	VMOVDQU(Mem{Base: src, Disp: 96}, y3)
	VPMAXUD(y0, yMax, yMax)
	VPMAXUD(y1, yMax, yMax)
	VPMAXUD(y2, yMax, yMax)
	VPMAXUD(y3, yMax, yMax)
	VMOVDQU(y0, Mem{Base: dst, Disp: 0})
	VMOVDQU(y1, Mem{Base: dst, Disp: 32})
	VMOVDQU(y2, Mem{Base: dst, Disp: 64})
	VMOVDQU(y3, Mem{Base: dst, Disp: 96})

	ADDQ(U32(128), src)
	ADDQ(U32(128), dst)
	SUBQ(U32(32), n)
	JMP(LabelRef("loop32"))

	Label("loop8")
	CMPQ(n, U32(8))
	JL(LabelRef("reduce"))

	yt := YMM()
	VMOVDQU(Mem{Base: src}, yt)
	VPMAXUD(yt, yMax, yMax)
	VMOVDQU(yt, Mem{Base: dst})
	ADDQ(U32(32), src)
	ADDQ(U32(32), dst)
	SUBQ(U32(8), n)
	JMP(LabelRef("loop8"))

	Label("reduce")
	maxCode := emitHorizontalMaxU32(yMax)

	Label("tail")
	TESTQ(n, n)
	JZ(LabelRef("done"))
	v := GP32()
	MOVL(Mem{Base: src}, v)
	MOVL(v, Mem{Base: dst})
	CMPL(v, maxCode)
	CMOVLHI(v, maxCode)
	ADDQ(U32(4), src)
	ADDQ(U32(4), dst)
	DECQ(n)
	JMP(LabelRef("tail"))

	Label("done")
	VZEROUPPER()
	Store(maxCode, ReturnIndex(0))
	RET()
}

func emitHorizontalMaxU32(yMax VecVirtual) GPVirtual {
	xLo := yMax.AsX()
	xHi := XMM()
	VEXTRACTI128(U8(1), yMax, xHi)
	VPMAXUD(xHi, xLo, xLo)
	VPSRLDQ(U8(8), xLo, xHi)
	VPMAXUD(xHi, xLo, xLo)
	VPSRLDQ(U8(4), xLo, xHi)
	VPMAXUD(xHi, xLo, xLo)
	out := GP32()
	VMOVD(xLo, out)
	return out
}

func emitHorizontalMaxU16(yMax VecVirtual) GPVirtual {
	xLo := yMax.AsX()
	xHi := XMM()
	VEXTRACTI128(U8(1), yMax, xHi)
	VPMAXUW(xHi, xLo, xLo)
	VPSRLDQ(U8(8), xLo, xHi)
	VPMAXUW(xHi, xLo, xLo)
	VPSRLDQ(U8(4), xLo, xHi)
	VPMAXUW(xHi, xLo, xLo)
	VPSRLDQ(U8(2), xLo, xHi)
	VPMAXUW(xHi, xLo, xLo)
	out := GP32()
	VMOVD(xLo, out)
	ANDL(U32(0xFFFF), out)
	return out
}

func emitHorizontalMaxU8(yMax VecVirtual) GPVirtual {
	xLo := yMax.AsX()
	xHi := XMM()
	VEXTRACTI128(U8(1), yMax, xHi)
	VPMAXUB(xHi, xLo, xLo)
	VPSRLDQ(U8(8), xLo, xHi)
	VPMAXUB(xHi, xLo, xLo)
	VPSRLDQ(U8(4), xLo, xHi)
	VPMAXUB(xHi, xLo, xLo)
	VPSRLDQ(U8(2), xLo, xHi)
	VPMAXUB(xHi, xLo, xLo)
	VPSRLDQ(U8(1), xLo, xHi)
	VPMAXUB(xHi, xLo, xLo)
	out := GP32()
	VMOVD(xLo, out)
	ANDL(U32(0xFF), out)
	return out
}

// ============================================================================
// 3. Validated uint8/uint16/uint32 count & bitmask filter (single pass + max)
// ============================================================================

func genCountEqUint8Validated() {
	TEXT("countEqUint8ValidatedAVX2", NOSPLIT, "func(src *byte, n int, target uint8) (count int, maxCode uint32)")
	Pragma("noescape")
	Doc("countEqUint8ValidatedAVX2 counts occurrences of target in src[:n] while tracking max(src).")

	src := Load(Param("src"), GP64())
	n := Load(Param("n"), GP64())
	t := Load(Param("target"), GP32())

	xTarget := XMM()
	yTarget := YMM()
	VMOVD(t, xTarget)
	VPBROADCASTB(xTarget, yTarget)

	yMax := YMM()
	VPXOR(yMax, yMax, yMax)

	total := GP64()
	XORQ(total, total)

	Label("loop64")
	CMPQ(n, U32(64))
	JL(LabelRef("loop32"))

	y0, y1 := YMM(), YMM()
	VMOVDQU(Mem{Base: src, Disp: 0}, y0)
	VMOVDQU(Mem{Base: src, Disp: 32}, y1)
	VPMAXUB(y0, yMax, yMax)
	VPMAXUB(y1, yMax, yMax)
	VPCMPEQB(yTarget, y0, y0)
	VPCMPEQB(yTarget, y1, y1)

	m0, m1 := GP64(), GP64()
	VPMOVMSKB(y0, m0.As32())
	VPMOVMSKB(y1, m1.As32())
	SHLQ(U8(32), m1)
	ORQ(m1, m0)
	cnt := GP64()
	POPCNTQ(m0, cnt)
	ADDQ(cnt, total)

	ADDQ(U32(64), src)
	SUBQ(U32(64), n)
	JMP(LabelRef("loop64"))

	Label("loop32")
	CMPQ(n, U32(32))
	JL(LabelRef("reduce"))

	yt := YMM()
	VMOVDQU(Mem{Base: src}, yt)
	VPMAXUB(yt, yMax, yMax)
	VPCMPEQB(yTarget, yt, yt)
	m := GP64()
	VPMOVMSKB(yt, m.As32())
	c32 := GP64()
	POPCNTQ(m, c32)
	ADDQ(c32, total)
	ADDQ(U32(32), src)
	SUBQ(U32(32), n)
	JMP(LabelRef("loop32"))

	Label("reduce")
	maxCode := emitHorizontalMaxU8(yMax)
	ANDL(U32(0xFF), t)

	Label("tail")
	TESTQ(n, n)
	JZ(LabelRef("done"))
	v := GP32()
	MOVBLZX(Mem{Base: src}, v)
	CMPL(v, maxCode)
	CMOVLHI(v, maxCode)
	CMPL(v, t)
	JNE(LabelRef("tail_next"))
	INCQ(total)
	Label("tail_next")
	INCQ(src)
	DECQ(n)
	JMP(LabelRef("tail"))

	Label("done")
	VZEROUPPER()
	Store(total, Return("count"))
	Store(maxCode, Return("maxCode"))
	RET()
}

func genCountEqUint16Validated() {
	TEXT("countEqUint16ValidatedAVX2", NOSPLIT, "func(src *byte, n int, target uint16) (count int, maxCode uint32)")
	Pragma("noescape")
	Doc("countEqUint16ValidatedAVX2 counts occurrences of little-endian uint16 target in src[:2*n] while tracking max(src).")

	src := Load(Param("src"), GP64())
	n := Load(Param("n"), GP64())
	t := Load(Param("target"), GP32())

	xTarget := XMM()
	yTarget := YMM()
	VMOVD(t, xTarget)
	VPBROADCASTW(xTarget, yTarget)

	yMax := YMM()
	VPXOR(yMax, yMax, yMax)

	total := GP64()
	XORQ(total, total)

	Label("loop32")
	CMPQ(n, U32(32))
	JL(LabelRef("reduce"))

	y0, y1 := YMM(), YMM()
	VMOVDQU(Mem{Base: src, Disp: 0}, y0)
	VMOVDQU(Mem{Base: src, Disp: 32}, y1)
	VPMAXUW(y0, yMax, yMax)
	VPMAXUW(y1, yMax, yMax)
	VPCMPEQW(yTarget, y0, y0)
	VPCMPEQW(yTarget, y1, y1)
	// Pack 32 x int16 masks -> 32 x int8 masks (lane order irrelevant for POPCNT!).
	VPACKSSWB(y1, y0, y0)
	m := GP64()
	VPMOVMSKB(y0, m.As32())
	cnt := GP64()
	POPCNTQ(m, cnt)
	ADDQ(cnt, total)

	ADDQ(U32(64), src)
	SUBQ(U32(32), n)
	JMP(LabelRef("loop32"))

	Label("reduce")
	maxCode := emitHorizontalMaxU16(yMax)
	ANDL(U32(0xFFFF), t)

	Label("tail")
	TESTQ(n, n)
	JZ(LabelRef("done"))
	v := GP32()
	MOVWLZX(Mem{Base: src}, v)
	CMPL(v, maxCode)
	CMOVLHI(v, maxCode)
	CMPL(v, t)
	JNE(LabelRef("tail_next"))
	INCQ(total)
	Label("tail_next")
	ADDQ(U32(2), src)
	DECQ(n)
	JMP(LabelRef("tail"))

	Label("done")
	VZEROUPPER()
	Store(total, Return("count"))
	Store(maxCode, Return("maxCode"))
	RET()
}

func genCountEqUint32Validated() {
	TEXT("countEqUint32ValidatedAVX2", NOSPLIT, "func(src *byte, n int, target uint32) (count int, maxCode uint32)")
	Pragma("noescape")
	Doc("countEqUint32ValidatedAVX2 counts occurrences of little-endian uint32 target in src[:4*n] while tracking max(src).")

	src := Load(Param("src"), GP64())
	n := Load(Param("n"), GP64())
	t := Load(Param("target"), GP32())

	xTarget := XMM()
	yTarget := YMM()
	VMOVD(t, xTarget)
	VPBROADCASTD(xTarget, yTarget)

	yMax := YMM()
	VPXOR(yMax, yMax, yMax)

	total := GP64()
	XORQ(total, total)

	Label("loop32")
	CMPQ(n, U32(32))
	JL(LabelRef("reduce"))

	word := GP64()
	XORQ(word, word)
	for g := 0; g < 4; g++ {
		yk := YMM()
		VMOVDQU(Mem{Base: src, Disp: g * 32}, yk)
		VPMAXUD(yk, yMax, yMax)
		VPCMPEQD(yTarget, yk, yk)
		mk := GP64()
		VMOVMSKPS(yk, mk.As32())
		if g > 0 {
			SHLQ(U8(g*8), mk)
		}
		ORQ(mk, word)
	}
	cnt := GP64()
	POPCNTQ(word, cnt)
	ADDQ(cnt, total)

	ADDQ(U32(128), src)
	SUBQ(U32(32), n)
	JMP(LabelRef("loop32"))

	Label("reduce")
	maxCode := emitHorizontalMaxU32(yMax)

	Label("tail")
	TESTQ(n, n)
	JZ(LabelRef("done"))
	v := GP32()
	MOVL(Mem{Base: src}, v)
	CMPL(v, maxCode)
	CMOVLHI(v, maxCode)
	CMPL(v, t)
	JNE(LabelRef("tail_next"))
	INCQ(total)
	Label("tail_next")
	ADDQ(U32(4), src)
	DECQ(n)
	JMP(LabelRef("tail"))

	Label("done")
	VZEROUPPER()
	Store(total, Return("count"))
	Store(maxCode, Return("maxCode"))
	RET()
}

func genFilterEqUint8MaskValidated() {
	TEXT("filterEqUint8MaskValidatedAVX2", NOSPLIT, "func(src *byte, n int, target uint8, dst *uint64) (count int, maxCode uint32)")
	Pragma("noescape")
	Doc("filterEqUint8MaskValidatedAVX2 writes full 64-element bitmask words for src[i]==target and tracks max(src[:n&^63]).",
		"Caller handles the final n&63 tail elements.")

	src := Load(Param("src"), GP64())
	n := Load(Param("n"), GP64())
	t := Load(Param("target"), GP32())
	dst := Load(Param("dst"), GP64())

	xTarget := XMM()
	yTarget := YMM()
	VMOVD(t, xTarget)
	VPBROADCASTB(xTarget, yTarget)

	yMax := YMM()
	VPXOR(yMax, yMax, yMax)

	total := GP64()
	XORQ(total, total)

	Label("loop64")
	CMPQ(n, U32(64))
	JL(LabelRef("done"))

	y0, y1 := YMM(), YMM()
	VMOVDQU(Mem{Base: src, Disp: 0}, y0)
	VMOVDQU(Mem{Base: src, Disp: 32}, y1)
	VPMAXUB(y0, yMax, yMax)
	VPMAXUB(y1, yMax, yMax)
	VPCMPEQB(yTarget, y0, y0)
	VPCMPEQB(yTarget, y1, y1)

	m0, m1 := GP64(), GP64()
	VPMOVMSKB(y0, m0.As32())
	VPMOVMSKB(y1, m1.As32())
	SHLQ(U8(32), m1)
	ORQ(m1, m0)
	MOVQ(m0, Mem{Base: dst})
	cnt := GP64()
	POPCNTQ(m0, cnt)
	ADDQ(cnt, total)

	ADDQ(U32(64), src)
	ADDQ(U32(8), dst)
	SUBQ(U32(64), n)
	JMP(LabelRef("loop64"))

	Label("done")
	maxCode := emitHorizontalMaxU8(yMax)
	VZEROUPPER()
	Store(total, Return("count"))
	Store(maxCode, Return("maxCode"))
	RET()
}

func genFilterEqUint16MaskValidated() {
	TEXT("filterEqUint16MaskValidatedAVX2", NOSPLIT, "func(src *byte, n int, target uint16, dst *uint64) (count int, maxCode uint32)")
	Pragma("noescape")
	Doc("filterEqUint16MaskValidatedAVX2 writes full 64-element bitmask words for uint16 src[i]==target and tracks max(src[:n&^63]).")

	src := Load(Param("src"), GP64())
	n := Load(Param("n"), GP64())
	t := Load(Param("target"), GP32())
	dst := Load(Param("dst"), GP64())

	xTarget := XMM()
	yTarget := YMM()
	VMOVD(t, xTarget)
	VPBROADCASTW(xTarget, yTarget)

	yMax := YMM()
	VPXOR(yMax, yMax, yMax)

	total := GP64()
	XORQ(total, total)

	Label("loop64")
	CMPQ(n, U32(64))
	JL(LabelRef("done"))

	y0, y1, y2, y3 := YMM(), YMM(), YMM(), YMM()
	VMOVDQU(Mem{Base: src, Disp: 0}, y0)
	VMOVDQU(Mem{Base: src, Disp: 32}, y1)
	VMOVDQU(Mem{Base: src, Disp: 64}, y2)
	VMOVDQU(Mem{Base: src, Disp: 96}, y3)
	VPMAXUW(y0, yMax, yMax)
	VPMAXUW(y1, yMax, yMax)
	VPMAXUW(y2, yMax, yMax)
	VPMAXUW(y3, yMax, yMax)
	VPCMPEQW(yTarget, y0, y0)
	VPCMPEQW(yTarget, y1, y1)
	VPCMPEQW(yTarget, y2, y2)
	VPCMPEQW(yTarget, y3, y3)

	VPACKSSWB(y1, y0, y0)
	VPERMQ(U8(0xD8), y0, y0)
	VPACKSSWB(y3, y2, y2)
	VPERMQ(U8(0xD8), y2, y2)

	m0, m1 := GP64(), GP64()
	VPMOVMSKB(y0, m0.As32())
	VPMOVMSKB(y2, m1.As32())
	SHLQ(U8(32), m1)
	ORQ(m1, m0)
	MOVQ(m0, Mem{Base: dst})
	cnt := GP64()
	POPCNTQ(m0, cnt)
	ADDQ(cnt, total)

	ADDQ(U32(128), src)
	ADDQ(U32(8), dst)
	SUBQ(U32(64), n)
	JMP(LabelRef("loop64"))

	Label("done")
	maxCode := emitHorizontalMaxU16(yMax)
	VZEROUPPER()
	Store(total, Return("count"))
	Store(maxCode, Return("maxCode"))
	RET()
}

func genFilterEqUint32MaskValidated() {
	TEXT("filterEqUint32MaskValidatedAVX2", NOSPLIT, "func(src *byte, n int, target uint32, dst *uint64) (count int, maxCode uint32)")
	Pragma("noescape")
	Doc("filterEqUint32MaskValidatedAVX2 writes full 64-element bitmask words for uint32 src[i]==target and tracks max(src[:n&^63]).")

	src := Load(Param("src"), GP64())
	n := Load(Param("n"), GP64())
	t := Load(Param("target"), GP32())
	dst := Load(Param("dst"), GP64())

	xTarget := XMM()
	yTarget := YMM()
	VMOVD(t, xTarget)
	VPBROADCASTD(xTarget, yTarget)

	yMax := YMM()
	VPXOR(yMax, yMax, yMax)

	total := GP64()
	XORQ(total, total)

	Label("loop64")
	CMPQ(n, U32(64))
	JL(LabelRef("done"))

	word := GP64()
	XORQ(word, word)
	for g := 0; g < 8; g++ {
		yk := YMM()
		VMOVDQU(Mem{Base: src, Disp: g * 32}, yk)
		VPMAXUD(yk, yMax, yMax)
		VPCMPEQD(yTarget, yk, yk)
		mk := GP64()
		VMOVMSKPS(yk, mk.As32())
		if g > 0 {
			SHLQ(U8(g*8), mk)
		}
		ORQ(mk, word)
	}
	MOVQ(word, Mem{Base: dst})
	cnt := GP64()
	POPCNTQ(word, cnt)
	ADDQ(cnt, total)

	ADDQ(U32(256), src)
	ADDQ(U32(8), dst)
	SUBQ(U32(64), n)
	JMP(LabelRef("loop64"))

	Label("done")
	maxCode := emitHorizontalMaxU32(yMax)
	VZEROUPPER()
	Store(total, Return("count"))
	Store(maxCode, Return("maxCode"))
	RET()
}

// ============================================================================
// 4. Delta-bitpack block unpacking (byte-aligned 8/16/32/64 + 1..15 & 17..31)
// ============================================================================

func genUnpackDeltaBitpackW8() {
	TEXT("unpackDeltaBitpackW8AVX2", NOSPLIT, "func(dst *int64, src *byte, n int, minDelta int64)")
	Pragma("noescape")
	dst := Load(Param("dst"), GP64())
	src := Load(Param("src"), GP64())
	n := Load(Param("n"), GP64())
	minD := Load(Param("minDelta"), GP64())

	xMin := XMM()
	yMin := YMM()
	VMOVQ(minD, xMin)
	VPBROADCASTQ(xMin, yMin)

	Label("loop16")
	CMPQ(n, U32(16))
	JL(LabelRef("loop4"))
	for g := 0; g < 4; g++ {
		yk := YMM()
		VPMOVZXBQ(Mem{Base: src, Disp: g * 4}, yk)
		VPADDQ(yMin, yk, yk)
		VMOVDQU(yk, Mem{Base: dst, Disp: g * 32})
	}
	ADDQ(U32(16), src)
	ADDQ(U32(128), dst)
	SUBQ(U32(16), n)
	JMP(LabelRef("loop16"))

	Label("loop4")
	CMPQ(n, U32(4))
	JL(LabelRef("tail"))
	yt := YMM()
	VPMOVZXBQ(Mem{Base: src}, yt)
	VPADDQ(yMin, yt, yt)
	VMOVDQU(yt, Mem{Base: dst})
	ADDQ(U32(4), src)
	ADDQ(U32(32), dst)
	SUBQ(U32(4), n)
	JMP(LabelRef("loop4"))

	Label("tail")
	TESTQ(n, n)
	JZ(LabelRef("done"))
	v := GP64()
	MOVBLZX(Mem{Base: src}, v.As32())
	ADDQ(minD, v)
	MOVQ(v, Mem{Base: dst})
	INCQ(src)
	ADDQ(U32(8), dst)
	DECQ(n)
	JMP(LabelRef("tail"))

	Label("done")
	VZEROUPPER()
	RET()
}

func genUnpackDeltaBitpackW16() {
	TEXT("unpackDeltaBitpackW16AVX2", NOSPLIT, "func(dst *int64, src *byte, n int, minDelta int64)")
	Pragma("noescape")
	dst := Load(Param("dst"), GP64())
	src := Load(Param("src"), GP64())
	n := Load(Param("n"), GP64())
	minD := Load(Param("minDelta"), GP64())

	xMin := XMM()
	yMin := YMM()
	VMOVQ(minD, xMin)
	VPBROADCASTQ(xMin, yMin)

	Label("loop16")
	CMPQ(n, U32(16))
	JL(LabelRef("loop4"))
	for g := 0; g < 4; g++ {
		yk := YMM()
		VPMOVZXWQ(Mem{Base: src, Disp: g * 8}, yk)
		VPADDQ(yMin, yk, yk)
		VMOVDQU(yk, Mem{Base: dst, Disp: g * 32})
	}
	ADDQ(U32(32), src)
	ADDQ(U32(128), dst)
	SUBQ(U32(16), n)
	JMP(LabelRef("loop16"))

	Label("loop4")
	CMPQ(n, U32(4))
	JL(LabelRef("tail"))
	yt := YMM()
	VPMOVZXWQ(Mem{Base: src}, yt)
	VPADDQ(yMin, yt, yt)
	VMOVDQU(yt, Mem{Base: dst})
	ADDQ(U32(8), src)
	ADDQ(U32(32), dst)
	SUBQ(U32(4), n)
	JMP(LabelRef("loop4"))

	Label("tail")
	TESTQ(n, n)
	JZ(LabelRef("done"))
	v := GP64()
	MOVWLZX(Mem{Base: src}, v.As32())
	ADDQ(minD, v)
	MOVQ(v, Mem{Base: dst})
	ADDQ(U32(2), src)
	ADDQ(U32(8), dst)
	DECQ(n)
	JMP(LabelRef("tail"))

	Label("done")
	VZEROUPPER()
	RET()
}

func genUnpackDeltaBitpackW32() {
	TEXT("unpackDeltaBitpackW32AVX2", NOSPLIT, "func(dst *int64, src *byte, n int, minDelta int64)")
	Pragma("noescape")
	dst := Load(Param("dst"), GP64())
	src := Load(Param("src"), GP64())
	n := Load(Param("n"), GP64())
	minD := Load(Param("minDelta"), GP64())

	xMin := XMM()
	yMin := YMM()
	VMOVQ(minD, xMin)
	VPBROADCASTQ(xMin, yMin)

	Label("loop16")
	CMPQ(n, U32(16))
	JL(LabelRef("loop4"))
	for g := 0; g < 4; g++ {
		yk := YMM()
		VPMOVZXDQ(Mem{Base: src, Disp: g * 16}, yk)
		VPADDQ(yMin, yk, yk)
		VMOVDQU(yk, Mem{Base: dst, Disp: g * 32})
	}
	ADDQ(U32(64), src)
	ADDQ(U32(128), dst)
	SUBQ(U32(16), n)
	JMP(LabelRef("loop16"))

	Label("loop4")
	CMPQ(n, U32(4))
	JL(LabelRef("tail"))
	yt := YMM()
	VPMOVZXDQ(Mem{Base: src}, yt)
	VPADDQ(yMin, yt, yt)
	VMOVDQU(yt, Mem{Base: dst})
	ADDQ(U32(16), src)
	ADDQ(U32(32), dst)
	SUBQ(U32(4), n)
	JMP(LabelRef("loop4"))

	Label("tail")
	TESTQ(n, n)
	JZ(LabelRef("done"))
	v := GP64()
	MOVL(Mem{Base: src}, v.As32())
	ADDQ(minD, v)
	MOVQ(v, Mem{Base: dst})
	ADDQ(U32(4), src)
	ADDQ(U32(8), dst)
	DECQ(n)
	JMP(LabelRef("tail"))

	Label("done")
	VZEROUPPER()
	RET()
}

func genUnpackDeltaBitpackW64() {
	TEXT("unpackDeltaBitpackW64AVX2", NOSPLIT, "func(dst *int64, src *byte, n int, minDelta int64)")
	Pragma("noescape")
	dst := Load(Param("dst"), GP64())
	src := Load(Param("src"), GP64())
	n := Load(Param("n"), GP64())
	minD := Load(Param("minDelta"), GP64())

	xMin := XMM()
	yMin := YMM()
	VMOVQ(minD, xMin)
	VPBROADCASTQ(xMin, yMin)

	Label("loop16")
	CMPQ(n, U32(16))
	JL(LabelRef("loop4"))
	for g := 0; g < 4; g++ {
		yk := YMM()
		VMOVDQU(Mem{Base: src, Disp: g * 32}, yk)
		VPADDQ(yMin, yk, yk)
		VMOVDQU(yk, Mem{Base: dst, Disp: g * 32})
	}
	ADDQ(U32(128), src)
	ADDQ(U32(128), dst)
	SUBQ(U32(16), n)
	JMP(LabelRef("loop16"))

	Label("loop4")
	CMPQ(n, U32(4))
	JL(LabelRef("tail"))
	yt := YMM()
	VMOVDQU(Mem{Base: src}, yt)
	VPADDQ(yMin, yt, yt)
	VMOVDQU(yt, Mem{Base: dst})
	ADDQ(U32(32), src)
	ADDQ(U32(32), dst)
	SUBQ(U32(4), n)
	JMP(LabelRef("loop4"))

	Label("tail")
	TESTQ(n, n)
	JZ(LabelRef("done"))
	v := GP64()
	MOVQ(Mem{Base: src}, v)
	ADDQ(minD, v)
	MOVQ(v, Mem{Base: dst})
	ADDQ(U32(8), src)
	ADDQ(U32(8), dst)
	DECQ(n)
	JMP(LabelRef("tail"))

	Label("done")
	VZEROUPPER()
	RET()
}

func genUnpackDeltaBitpackNarrow(ro roData) {
	TEXT("unpackDeltaBitpackNarrowAVX2", NOSPLIT, "func(dst *int64, src *byte, n int, payloadLen int, bitWidth int, minDelta int64) int")
	Pragma("noescape")
	Doc("unpackDeltaBitpackNarrowAVX2 unpacks 8 elements/iter for bitWidth in 1..15 into dst with +minDelta.",
		"Returns the number of elements unpacked (multiple of 8); caller handles the safe tail.")

	dst := Load(Param("dst"), GP64())
	src := Load(Param("src"), GP64())
	rem := Load(Param("n"), GP64())
	byteRem := Load(Param("payloadLen"), GP64())
	bw := Load(Param("bitWidth"), GP64())
	minD := Load(Param("minDelta"), GP64())

	// Load per-bitWidth shift vectors, mask, and b4 offset.
	off32 := GP64()
	MOVQ(bw, off32)
	SHLQ(U8(5), off32) // bw * 32

	tbl := GP64()
	yShift0, yShift1, yMask, yMin := YMM(), YMM(), YMM(), YMM()
	LEAQ(ro.narrowShift0, tbl)
	VMOVDQU(Mem{Base: tbl, Index: off32, Scale: 1}, yShift0)
	LEAQ(ro.narrowShift1, tbl)
	VMOVDQU(Mem{Base: tbl, Index: off32, Scale: 1}, yShift1)
	LEAQ(ro.narrowMask, tbl)
	VPBROADCASTQ(Mem{Base: tbl, Index: bw, Scale: 8}, yMask)
	LEAQ(ro.narrowB4, tbl)
	b4 := GP64()
	MOVQ(Mem{Base: tbl, Index: bw, Scale: 8}, b4)

	xMin := XMM()
	VMOVQ(minD, xMin)
	VPBROADCASTQ(xMin, yMin)

	// minNeedBytes = b4 + 8 (max byte read by VPBROADCASTQ (src+b4)).
	minNeed := GP64()
	LEAQ(Mem{Base: b4, Disp: 8}, minNeed)

	unpacked := GP64()
	XORQ(unpacked, unpacked)

	Label("loop8")
	CMPQ(rem, U32(8))
	JL(LabelRef("done"))
	CMPQ(byteRem, minNeed)
	JL(LabelRef("done"))

	y0, y1 := YMM(), YMM()
	VPBROADCASTQ(Mem{Base: src}, y0)
	VPBROADCASTQ(Mem{Base: src, Index: b4, Scale: 1}, y1)
	VPSRLVQ(yShift0, y0, y0)
	VPSRLVQ(yShift1, y1, y1)
	VPAND(yMask, y0, y0)
	VPAND(yMask, y1, y1)
	VPADDQ(yMin, y0, y0)
	VPADDQ(yMin, y1, y1)
	VMOVDQU(y0, Mem{Base: dst, Disp: 0})
	VMOVDQU(y1, Mem{Base: dst, Disp: 32})

	ADDQ(bw, src)
	ADDQ(U32(64), dst)
	SUBQ(U32(8), rem)
	SUBQ(bw, byteRem)
	ADDQ(U32(8), unpacked)
	JMP(LabelRef("loop8"))

	Label("done")
	VZEROUPPER()
	Store(unpacked, ReturnIndex(0))
	RET()
}

func genUnpackDeltaBitpackWide(ro roData) {
	TEXT("unpackDeltaBitpackWideAVX2", NOSPLIT, "func(dst *int64, src *byte, n int, payloadLen int, bitWidth int, minDelta int64) int")
	Pragma("noescape")
	Doc("unpackDeltaBitpackWideAVX2 unpacks 8 elements/iter for bitWidth in 17..31 into dst with +minDelta.",
		"Returns the number of elements unpacked (multiple of 8); caller handles the safe tail.")

	dst := Load(Param("dst"), GP64())
	src := Load(Param("src"), GP64())
	rem := Load(Param("n"), GP64())
	byteRem := Load(Param("payloadLen"), GP64())
	bw := Load(Param("bitWidth"), GP64())
	minD := Load(Param("minDelta"), GP64())

	idx := GP64()
	LEAQ(Mem{Base: bw, Disp: -17}, idx)
	off32 := GP64()
	MOVQ(idx, off32)
	SHLQ(U8(5), off32) // (bw - 17) * 32

	tbl := GP64()
	yShuf0, yShuf1, yShift0, yShift1, yMask, yMin := YMM(), YMM(), YMM(), YMM(), YMM(), YMM()
	LEAQ(ro.wideShuf0, tbl)
	VMOVDQU(Mem{Base: tbl, Index: off32, Scale: 1}, yShuf0)
	LEAQ(ro.wideShuf1, tbl)
	VMOVDQU(Mem{Base: tbl, Index: off32, Scale: 1}, yShuf1)
	LEAQ(ro.wideShift0, tbl)
	VMOVDQU(Mem{Base: tbl, Index: off32, Scale: 1}, yShift0)
	LEAQ(ro.wideShift1, tbl)
	VMOVDQU(Mem{Base: tbl, Index: off32, Scale: 1}, yShift1)
	LEAQ(ro.wideMask, tbl)
	VPBROADCASTQ(Mem{Base: tbl, Index: idx, Scale: 8}, yMask)
	LEAQ(ro.wideB4, tbl)
	b4 := GP64()
	MOVQ(Mem{Base: tbl, Index: idx, Scale: 8}, b4)

	xMin := XMM()
	VMOVQ(minD, xMin)
	VPBROADCASTQ(xMin, yMin)

	// minNeedBytes = b4 + 16 (max byte read by VBROADCASTI128 (src+b4)).
	minNeed := GP64()
	LEAQ(Mem{Base: b4, Disp: 16}, minNeed)

	unpacked := GP64()
	XORQ(unpacked, unpacked)

	Label("loop8")
	CMPQ(rem, U32(8))
	JL(LabelRef("done"))
	CMPQ(byteRem, minNeed)
	JL(LabelRef("done"))

	y0, y1 := YMM(), YMM()
	VBROADCASTI128(Mem{Base: src}, y0)
	VBROADCASTI128(Mem{Base: src, Index: b4, Scale: 1}, y1)
	VPSHUFB(yShuf0, y0, y0)
	VPSHUFB(yShuf1, y1, y1)
	VPSRLVQ(yShift0, y0, y0)
	VPSRLVQ(yShift1, y1, y1)
	VPAND(yMask, y0, y0)
	VPAND(yMask, y1, y1)
	VPADDQ(yMin, y0, y0)
	VPADDQ(yMin, y1, y1)
	VMOVDQU(y0, Mem{Base: dst, Disp: 0})
	VMOVDQU(y1, Mem{Base: dst, Disp: 32})

	ADDQ(bw, src)
	ADDQ(U32(64), dst)
	SUBQ(U32(8), rem)
	SUBQ(bw, byteRem)
	ADDQ(U32(8), unpacked)
	JMP(LabelRef("loop8"))

	Label("done")
	VZEROUPPER()
	Store(unpacked, ReturnIndex(0))
	RET()
}

// ============================================================================
// 5. General arbitrary bit-width (1..24) uint32 bit-pack unpack (8 codes/iter)
// ============================================================================

func genUnpackBitPackedUint32(ro roData) {
	TEXT("unpackBitPackedUint32AVX2", NOSPLIT, "func(dst *uint32, src *byte, n int, payloadLen int, bitWidth int) int")
	Pragma("noescape")
	Doc("unpackBitPackedUint32AVX2 unpacks 8 LSB-first bit-packed uint32 codes per iteration for bitWidth in 1..24.",
		"Returns the number of codes unpacked (multiple of 8); caller handles the safe tail.")

	dst := Load(Param("dst"), GP64())
	src := Load(Param("src"), GP64())
	rem := Load(Param("n"), GP64())
	byteRem := Load(Param("payloadLen"), GP64())
	bw := Load(Param("bitWidth"), GP64())

	off32 := GP64()
	MOVQ(bw, off32)
	SHLQ(U8(5), off32) // bw * 32

	tbl := GP64()
	yShuf, yShift, yMask := YMM(), YMM(), YMM()
	LEAQ(ro.u32Shuf, tbl)
	VMOVDQU(Mem{Base: tbl, Index: off32, Scale: 1}, yShuf)
	LEAQ(ro.u32Shift, tbl)
	VMOVDQU(Mem{Base: tbl, Index: off32, Scale: 1}, yShift)
	LEAQ(ro.u32Mask, tbl)
	VPBROADCASTD(Mem{Base: tbl, Index: bw, Scale: 4}, yMask)
	LEAQ(ro.u32B4, tbl)
	b4 := GP64()
	MOVQ(Mem{Base: tbl, Index: bw, Scale: 8}, b4)

	minNeed := GP64()
	LEAQ(Mem{Base: b4, Disp: 16}, minNeed)

	unpacked := GP64()
	XORQ(unpacked, unpacked)

	Label("loop8")
	CMPQ(rem, U32(8))
	JL(LabelRef("done"))
	CMPQ(byteRem, minNeed)
	JL(LabelRef("done"))

	y0 := YMM()
	VMOVDQU(Mem{Base: src}, y0.AsX())
	VINSERTI128(U8(1), Mem{Base: src, Index: b4, Scale: 1}, y0, y0)
	VPSHUFB(yShuf, y0, y0)
	VPSRLVD(yShift, y0, y0)
	VPAND(yMask, y0, y0)
	VMOVDQU(y0, Mem{Base: dst})

	ADDQ(bw, src)
	ADDQ(U32(32), dst)
	SUBQ(U32(8), rem)
	SUBQ(bw, byteRem)
	ADDQ(U32(8), unpacked)
	JMP(LabelRef("loop8"))

	Label("done")
	VZEROUPPER()
	Store(unpacked, ReturnIndex(0))
	RET()
}

// ============================================================================
// 6. Vectorized int64 range predicate -> 64-bit word bitmask + match count
// ============================================================================

func genFilterInt64RangeMask() {
	TEXT("filterInt64RangeMaskAVX2", NOSPLIT, "func(src *int64, n int, low, high int64, dst *uint64) int")
	Pragma("noescape")
	Doc("filterInt64RangeMaskAVX2 evaluates low <= src[i] <= high for full 64-element blocks,",
		"writing 64-bit bitmask words to dst and returning the match count across src[:n&^63].")

	src := Load(Param("src"), GP64())
	n := Load(Param("n"), GP64())
	low := Load(Param("low"), GP64())
	high := Load(Param("high"), GP64())
	dst := Load(Param("dst"), GP64())

	xLow, xHigh := XMM(), XMM()
	yLow, yHigh := YMM(), YMM()
	VMOVQ(low, xLow)
	VPBROADCASTQ(xLow, yLow)
	VMOVQ(high, xHigh)
	VPBROADCASTQ(xHigh, yHigh)

	total := GP64()
	XORQ(total, total)

	Label("loop64")
	CMPQ(n, U32(64))
	JL(LabelRef("done"))

	word := GP64()
	XORQ(word, word)
	for g := 0; g < 16; g++ {
		yv, yLt, yGt := YMM(), YMM(), YMM()
		VMOVDQU(Mem{Base: src, Disp: g * 32}, yv)
		// outOfRange = (low > v) | (v > high)
		VPCMPGTQ(yv, yLow, yLt)
		VPCMPGTQ(yHigh, yv, yGt)
		VPOR(yGt, yLt, yLt)
		mk := GP64()
		VMOVMSKPD(yLt, mk.As32())
		if g > 0 {
			SHLQ(U8(g*4), mk)
		}
		ORQ(mk, word)
	}
	// Invert out-of-range bits -> in-range bits in one instruction.
	NOTQ(word)
	MOVQ(word, Mem{Base: dst})
	cnt := GP64()
	POPCNTQ(word, cnt)
	ADDQ(cnt, total)

	ADDQ(U32(512), src)
	ADDQ(U32(8), dst)
	SUBQ(U32(64), n)
	JMP(LabelRef("loop64"))

	Label("done")
	VZEROUPPER()
	Store(total, ReturnIndex(0))
	RET()
}

// ============================================================================
// 7. Fused uint8/uint16 range predicate -> 64-bit word bitmask + match count
// ============================================================================

func genFilterUint8RangeMask() {
	TEXT("filterUint8RangeMaskAVX2", NOSPLIT, "func(src *byte, n int, low uint8, high uint8, dst *uint64) int")
	Pragma("noescape")
	Doc("filterUint8RangeMaskAVX2 evaluates low <= src[i] <= high (with low <= high) for full 64-element blocks,",
		"writing 64-bit bitmask words to dst and returning the match count across src[:n&^63].",
		"Caller handles low > high and the final n&63 tail elements.")

	src := Load(Param("src"), GP64())
	n := Load(Param("n"), GP64())
	low := Load(Param("low"), GP32())
	high := Load(Param("high"), GP32())
	dst := Load(Param("dst"), GP64())

	// Unsigned range check without wraparound or NOT:
	// d = uint8(v - low); match iff sat_sub_u8(d, high - low) == 0.
	span := GP32()
	MOVL(high, span)
	SUBL(low, span)

	xLow, xSpan := XMM(), XMM()
	yLow, ySpan, yZero := YMM(), YMM(), YMM()
	VMOVD(low, xLow)
	VPBROADCASTB(xLow, yLow)
	VMOVD(span, xSpan)
	VPBROADCASTB(xSpan, ySpan)
	VPXOR(yZero, yZero, yZero)

	total := GP64()
	XORQ(total, total)

	Label("loop64")
	CMPQ(n, U32(64))
	JL(LabelRef("done"))

	y0, y1 := YMM(), YMM()
	VMOVDQU(Mem{Base: src, Disp: 0}, y0)
	VMOVDQU(Mem{Base: src, Disp: 32}, y1)
	VPSUBB(yLow, y0, y0)
	VPSUBB(yLow, y1, y1)
	VPSUBUSB(ySpan, y0, y0)
	VPSUBUSB(ySpan, y1, y1)
	VPCMPEQB(yZero, y0, y0)
	VPCMPEQB(yZero, y1, y1)

	m0, m1 := GP64(), GP64()
	VPMOVMSKB(y0, m0.As32())
	VPMOVMSKB(y1, m1.As32())
	SHLQ(U8(32), m1)
	ORQ(m1, m0)
	MOVQ(m0, Mem{Base: dst})
	cnt := GP64()
	POPCNTQ(m0, cnt)
	ADDQ(cnt, total)

	ADDQ(U32(64), src)
	ADDQ(U32(8), dst)
	SUBQ(U32(64), n)
	JMP(LabelRef("loop64"))

	Label("done")
	VZEROUPPER()
	Store(total, ReturnIndex(0))
	RET()
}

func genFilterUint16RangeMask() {
	TEXT("filterUint16RangeMaskAVX2", NOSPLIT, "func(src *byte, n int, low uint16, high uint16, dst *uint64) int")
	Pragma("noescape")
	Doc("filterUint16RangeMaskAVX2 evaluates low <= uint16LE(src[2*i:]) <= high (with low <= high) for full 64-element blocks,",
		"writing 64-bit bitmask words to dst and returning the match count across src[:2*(n&^63)].",
		"Caller handles low > high and the final n&63 tail elements.")

	src := Load(Param("src"), GP64())
	n := Load(Param("n"), GP64())
	low := Load(Param("low"), GP32())
	high := Load(Param("high"), GP32())
	dst := Load(Param("dst"), GP64())

	// Unsigned range check without wraparound or NOT:
	// d = uint16(v - low); match iff sat_sub_u16(d, high - low) == 0.
	span := GP32()
	MOVL(high, span)
	SUBL(low, span)

	xLow, xSpan := XMM(), XMM()
	yLow, ySpan, yZero := YMM(), YMM(), YMM()
	VMOVD(low, xLow)
	VPBROADCASTW(xLow, yLow)
	VMOVD(span, xSpan)
	VPBROADCASTW(xSpan, ySpan)
	VPXOR(yZero, yZero, yZero)

	total := GP64()
	XORQ(total, total)

	Label("loop64")
	CMPQ(n, U32(64))
	JL(LabelRef("done"))

	y0, y1, y2, y3 := YMM(), YMM(), YMM(), YMM()
	VMOVDQU(Mem{Base: src, Disp: 0}, y0)
	VMOVDQU(Mem{Base: src, Disp: 32}, y1)
	VMOVDQU(Mem{Base: src, Disp: 64}, y2)
	VMOVDQU(Mem{Base: src, Disp: 96}, y3)
	VPSUBW(yLow, y0, y0)
	VPSUBW(yLow, y1, y1)
	VPSUBW(yLow, y2, y2)
	VPSUBW(yLow, y3, y3)
	VPSUBUSW(ySpan, y0, y0)
	VPSUBUSW(ySpan, y1, y1)
	VPSUBUSW(ySpan, y2, y2)
	VPSUBUSW(ySpan, y3, y3)
	VPCMPEQW(yZero, y0, y0)
	VPCMPEQW(yZero, y1, y1)
	VPCMPEQW(yZero, y2, y2)
	VPCMPEQW(yZero, y3, y3)

	// Pure AVX2 pack (no BMI2 PEXT): restore exact 0..31 element order with VPERMQ $0xD8.
	VPACKSSWB(y1, y0, y0)
	VPERMQ(U8(0xD8), y0, y0)
	VPACKSSWB(y3, y2, y2)
	VPERMQ(U8(0xD8), y2, y2)

	m0, m1 := GP64(), GP64()
	VPMOVMSKB(y0, m0.As32())
	VPMOVMSKB(y2, m1.As32())
	SHLQ(U8(32), m1)
	ORQ(m1, m0)
	MOVQ(m0, Mem{Base: dst})
	cnt := GP64()
	POPCNTQ(m0, cnt)
	ADDQ(cnt, total)

	ADDQ(U32(128), src)
	ADDQ(U32(8), dst)
	SUBQ(U32(64), n)
	JMP(LabelRef("loop64"))

	Label("done")
	VZEROUPPER()
	Store(total, ReturnIndex(0))
	RET()
}

// genWidenToInt64 emits an AVX2 widening kernel converting n elements of width
// elemBytes (1, 2, or 4) from src into int64 lanes in dst using 4-way unrolled
// VPMOVSXBQ / VPMOVSXWQ / VPMOVSXDQ / VPMOVZXDQ (16 elements/iter) plus a
// 4-element tail loop. Caller guarantees len(dst) >= n and len(src) >= n and
// handles any remaining n%4 tail elements.
func genWidenToInt64(name, srcType string, elemBytes int, movInstr func(...Op)) {
	TEXT(name, NOSPLIT, fmt.Sprintf("func(dst *int64, src %s, n int)", srcType))
	Pragma("noescape")

	dst := Load(Param("dst"), GP64())
	src := Load(Param("src"), GP64())
	n := Load(Param("n"), GP64())

	y0, y1, y2, y3 := YMM(), YMM(), YMM(), YMM()

	Label("loop16")
	CMPQ(n, U32(16))
	JL(LabelRef("loop4"))

	movInstr(Mem{Base: src, Disp: 0}, y0)
	movInstr(Mem{Base: src, Disp: 4 * elemBytes}, y1)
	movInstr(Mem{Base: src, Disp: 8 * elemBytes}, y2)
	movInstr(Mem{Base: src, Disp: 12 * elemBytes}, y3)
	VMOVDQU(y0, Mem{Base: dst, Disp: 0})
	VMOVDQU(y1, Mem{Base: dst, Disp: 32})
	VMOVDQU(y2, Mem{Base: dst, Disp: 64})
	VMOVDQU(y3, Mem{Base: dst, Disp: 96})

	ADDQ(U32(16*elemBytes), src)
	ADDQ(U32(128), dst)
	SUBQ(U32(16), n)
	JMP(LabelRef("loop16"))

	Label("loop4")
	CMPQ(n, U32(4))
	JL(LabelRef("done"))

	movInstr(Mem{Base: src}, y0)
	VMOVDQU(y0, Mem{Base: dst})
	ADDQ(U32(4*elemBytes), src)
	ADDQ(U32(32), dst)
	SUBQ(U32(4), n)
	JMP(LabelRef("loop4"))

	Label("done")
	VZEROUPPER()
	RET()
}

// Keep fmt referenced if debug formatting is ever added.
var _ = fmt.Sprintf
