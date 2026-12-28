// Command simdgen generates AVX2 amd64 assembly kernels and Go stub declarations
// for package query using github.com/honeycombio/avo.
//
// Invoke from query/ via:
//
//	go generate .
package main

import (
	. "github.com/honeycombio/avo/build"
	. "github.com/honeycombio/avo/operand"
)

func main() {
	ConstraintExpr("amd64,!purego,!noasm")
	genIndexTwoByteAVX2()
	genIndexThreeByteAVX2()
	genIndexTwoByteAVX512()
	genIndexThreeByteAVX512()
	genPrefetchT0Batch8()
	Generate()
}

// genPrefetchT0Batch8 issues 8 PREFETCHT0 cache-line hints in a single leaf
// assembly call (~0.2 ns/pointer amortized overhead) to overlap L2/L3/DRAM
// latency across 8 in-flight hash probes or cold dictionary string slices.
func genPrefetchT0Batch8() {
	TEXT("prefetchT0Batch8", NOSPLIT, "func(ptrs *[8]*byte)")
	Pragma("noescape")

	base := Load(Param("ptrs"), GP64())
	for i := 0; i < 8; i++ {
		p := GP64()
		MOVQ(Mem{Base: base, Disp: i * 8}, p)
		PREFETCHT0(Mem{Base: p})
	}
	RET()
}

// genIndexTwoByteAVX2 emits an AVX2 two-byte substring prefilter scanning
// haystack[0:limit] for the first index pos where haystack[pos+offA] == bA AND
// haystack[pos+offB] == bB, processing 32 candidate positions per iteration.
//
// Caller guarantees limit >= 32 and len(haystack) >= limit + max(offA, offB) + 31
// (specifically, limit = (len(arena) - nLen + 1) &^ 31, so pos+offA+31 < len(arena)
// and pos+offB+31 < len(arena) for every iteration).
// Returns the first matching candidate offset in [0, limit), or -1 if none.
func genIndexTwoByteAVX2() {
	TEXT("indexTwoByteAVX2", NOSPLIT, "func(haystack *byte, limit int, offA int, offB int, bA byte, bB byte) int")
	Pragma("noescape")

	base := Load(Param("haystack"), GP64())
	limit := Load(Param("limit"), GP64())
	offA := Load(Param("offA"), GP64())
	offB := Load(Param("offB"), GP64())

	// Broadcast bA and bB into Y0 and Y1.
	xA, xB := XMM(), XMM()
	yA, yB := YMM(), YMM()
	bA := Load(Param("bA"), GP32())
	bB := Load(Param("bB"), GP32())
	VMOVD(bA, xA)
	VPBROADCASTB(xA, yA)
	VMOVD(bB, xB)
	VPBROADCASTB(xB, yB)

	pA := GP64()
	pB := GP64()
	MOVQ(base, pA)
	ADDQ(offA, pA)
	MOVQ(base, pB)
	ADDQ(offB, pB)

	pos := GP64()
	XORQ(pos, pos)

	y0, y1 := YMM(), YMM()
	mask := GP32()

	Label("loop32")
	CMPQ(pos, limit)
	JGE(LabelRef("not_found"))

	VMOVDQU(Mem{Base: pA}, y0)
	VPCMPEQB(yA, y0, y0)
	VMOVDQU(Mem{Base: pB}, y1)
	VPCMPEQB(yB, y1, y1)
	VPAND(y1, y0, y0)
	VPMOVMSKB(y0, mask)
	TESTL(mask, mask)
	JNZ(LabelRef("found"))

	ADDQ(U32(32), pA)
	ADDQ(U32(32), pB)
	ADDQ(U32(32), pos)
	JMP(LabelRef("loop32"))

	Label("found")
	bit := GP32()
	BSFL(mask, bit)
	ADDQ(bit.As64(), pos)
	VZEROUPPER()
	Store(pos, ReturnIndex(0))
	RET()

	Label("not_found")
	neg1 := GP64()
	MOVQ(I32(-1), neg1)
	VZEROUPPER()
	Store(neg1, ReturnIndex(0))
	RET()
}

// genIndexThreeByteAVX2 scans haystack[0:limit] for pos where haystack[pos+offA]==bA,
// haystack[pos+offB]==bB, and haystack[pos+offC]==bC (32 bytes/iter).
func genIndexThreeByteAVX2() {
	TEXT("indexThreeByteAVX2", NOSPLIT, "func(haystack *byte, limit int, offA int, offB int, offC int, bA byte, bB byte, bC byte) int")
	Pragma("noescape")

	base := Load(Param("haystack"), GP64())
	limit := Load(Param("limit"), GP64())
	offA := Load(Param("offA"), GP64())
	offB := Load(Param("offB"), GP64())
	offC := Load(Param("offC"), GP64())

	xA, xB, xC := XMM(), XMM(), XMM()
	yA, yB, yC := YMM(), YMM(), YMM()
	VMOVD(Load(Param("bA"), GP32()), xA)
	VPBROADCASTB(xA, yA)
	VMOVD(Load(Param("bB"), GP32()), xB)
	VPBROADCASTB(xB, yB)
	VMOVD(Load(Param("bC"), GP32()), xC)
	VPBROADCASTB(xC, yC)

	pA, pB, pC := GP64(), GP64(), GP64()
	MOVQ(base, pA)
	ADDQ(offA, pA)
	MOVQ(base, pB)
	ADDQ(offB, pB)
	MOVQ(base, pC)
	ADDQ(offC, pC)

	pos := GP64()
	XORQ(pos, pos)
	y0, y1 := YMM(), YMM()
	mask := GP32()
	mask2 := GP32()

	Label("loop32")
	CMPQ(pos, limit)
	JGE(LabelRef("not_found"))

	VMOVDQU(Mem{Base: pA}, y0)
	VPCMPEQB(yA, y0, y0)
	VMOVDQU(Mem{Base: pB}, y1)
	VPCMPEQB(yB, y1, y1)
	VPAND(y1, y0, y0)
	VPMOVMSKB(y0, mask)
	TESTL(mask, mask)
	JZ(LabelRef("next32"))
	VMOVDQU(Mem{Base: pC}, y1)
	VPCMPEQB(yC, y1, y1)
	VPMOVMSKB(y1, mask2)
	ANDL(mask2, mask)
	JNZ(LabelRef("found"))

	Label("next32")
	ADDQ(U32(32), pA)
	ADDQ(U32(32), pB)
	ADDQ(U32(32), pC)
	ADDQ(U32(32), pos)
	JMP(LabelRef("loop32"))

	Label("found")
	bit := GP32()
	BSFL(mask, bit)
	ADDQ(bit.As64(), pos)
	VZEROUPPER()
	Store(pos, ReturnIndex(0))
	RET()

	Label("not_found")
	neg1 := GP64()
	MOVQ(I32(-1), neg1)
	VZEROUPPER()
	Store(neg1, ReturnIndex(0))
	RET()
}

// genIndexTwoByteAVX512 scans haystack[0:limit] for pos where haystack[pos+offA]==bA
// and haystack[pos+offB]==bB using AVX-512BW (64 bytes/iter, 2x unrolled 128 B/iter).
func genIndexTwoByteAVX512() {
	TEXT("indexTwoByteAVX512", NOSPLIT, "func(haystack *byte, limit int, offA int, offB int, bA byte, bB byte) int")
	Pragma("noescape")

	base := Load(Param("haystack"), GP64())
	limit := Load(Param("limit"), GP64())
	offA := Load(Param("offA"), GP64())
	offB := Load(Param("offB"), GP64())

	zA, zB := ZMM(), ZMM()
	VPBROADCASTB(Load(Param("bA"), GP32()), zA)
	VPBROADCASTB(Load(Param("bB"), GP32()), zB)

	pA, pB := GP64(), GP64()
	MOVQ(base, pA)
	ADDQ(offA, pA)
	MOVQ(base, pB)
	ADDQ(offB, pB)

	pos := GP64()
	XORQ(pos, pos)
	lim128 := GP64()
	MOVQ(limit, lim128)
	SUBQ(U32(128), lim128)

	k1, k2, k3, k4, k5 := K(), K(), K(), K(), K()
	mask := GP64()

	Label("loop128")
	CMPQ(pos, lim128)
	JG(LabelRef("tail64"))

	VPCMPEQB(Mem{Base: pA}, zA, k1)
	VPCMPEQB(Mem{Base: pB}, zB, k2)
	KANDQ(k2, k1, k1)
	VPCMPEQB(Mem{Base: pA, Disp: 64}, zA, k3)
	VPCMPEQB(Mem{Base: pB, Disp: 64}, zB, k4)
	KANDQ(k4, k3, k3)
	KORQ(k3, k1, k5)
	KTESTQ(k5, k5)
	JNZ(LabelRef("found128"))

	ADDQ(U32(128), pA)
	ADDQ(U32(128), pB)
	ADDQ(U32(128), pos)
	JMP(LabelRef("loop128"))

	Label("found128")
	KMOVQ(k1, mask)
	TESTQ(mask, mask)
	JNZ(LabelRef("found_ret"))
	ADDQ(U32(64), pos)
	KMOVQ(k3, mask)
	JMP(LabelRef("found_ret"))

	Label("tail64")
	CMPQ(pos, limit)
	JGE(LabelRef("not_found"))
	VPCMPEQB(Mem{Base: pA}, zA, k1)
	VPCMPEQB(Mem{Base: pB}, zB, k2)
	KANDQ(k2, k1, k1)
	KMOVQ(k1, mask)
	TESTQ(mask, mask)
	JNZ(LabelRef("found_ret"))
	ADDQ(U32(64), pA)
	ADDQ(U32(64), pB)
	ADDQ(U32(64), pos)
	JMP(LabelRef("tail64"))

	Label("found_ret")
	bit := GP64()
	TZCNTQ(mask, bit)
	ADDQ(bit, pos)
	VZEROUPPER()
	Store(pos, ReturnIndex(0))
	RET()

	Label("not_found")
	neg1 := GP64()
	MOVQ(I32(-1), neg1)
	VZEROUPPER()
	Store(neg1, ReturnIndex(0))
	RET()
}

// genIndexThreeByteAVX512 scans haystack[0:limit] for pos where haystack[pos+offA]==bA,
// haystack[pos+offB]==bB, and haystack[pos+offC]==bC using AVX-512BW (2x unrolled 128 B/iter).
func genIndexThreeByteAVX512() {
	TEXT("indexThreeByteAVX512", NOSPLIT, "func(haystack *byte, limit int, offA int, offB int, offC int, bA byte, bB byte, bC byte) int")
	Pragma("noescape")

	base := Load(Param("haystack"), GP64())
	limit := Load(Param("limit"), GP64())
	offA := Load(Param("offA"), GP64())
	offB := Load(Param("offB"), GP64())
	offC := Load(Param("offC"), GP64())

	zA, zB, zC := ZMM(), ZMM(), ZMM()
	VPBROADCASTB(Load(Param("bA"), GP32()), zA)
	VPBROADCASTB(Load(Param("bB"), GP32()), zB)
	VPBROADCASTB(Load(Param("bC"), GP32()), zC)

	pA, pB, pC := GP64(), GP64(), GP64()
	MOVQ(base, pA)
	ADDQ(offA, pA)
	MOVQ(base, pB)
	ADDQ(offB, pB)
	MOVQ(base, pC)
	ADDQ(offC, pC)

	pos := GP64()
	XORQ(pos, pos)
	lim128 := GP64()
	MOVQ(limit, lim128)
	SUBQ(U32(128), lim128)

	k1, k2, k3, k4, k5 := K(), K(), K(), K(), K()
	mask := GP64()

	Label("loop128")
	CMPQ(pos, lim128)
	JG(LabelRef("tail64"))

	VPCMPEQB(Mem{Base: pA}, zA, k1)
	VPCMPEQB(Mem{Base: pB}, zB, k2)
	KANDQ(k2, k1, k1)
	VPCMPEQB(Mem{Base: pA, Disp: 64}, zA, k3)
	VPCMPEQB(Mem{Base: pB, Disp: 64}, zB, k4)
	KANDQ(k4, k3, k3)
	KORQ(k3, k1, k5)
	KTESTQ(k5, k5)
	JZ(LabelRef("next128"))

	// Lazy 3rd-byte check only when (A,B) matched in either 64B lane!
	VPCMPEQB(Mem{Base: pC}, zC, k2)
	KANDQ(k2, k1, k1)
	VPCMPEQB(Mem{Base: pC, Disp: 64}, zC, k4)
	KANDQ(k4, k3, k3)
	KORQ(k3, k1, k5)
	KTESTQ(k5, k5)
	JNZ(LabelRef("found128"))

	Label("next128")
	ADDQ(U32(128), pA)
	ADDQ(U32(128), pB)
	ADDQ(U32(128), pC)
	ADDQ(U32(128), pos)
	JMP(LabelRef("loop128"))

	Label("found128")
	KMOVQ(k1, mask)
	TESTQ(mask, mask)
	JNZ(LabelRef("found_ret"))
	ADDQ(U32(64), pos)
	KMOVQ(k3, mask)
	JMP(LabelRef("found_ret"))

	Label("tail64")
	CMPQ(pos, limit)
	JGE(LabelRef("not_found"))
	VPCMPEQB(Mem{Base: pA}, zA, k1)
	VPCMPEQB(Mem{Base: pB}, zB, k2)
	KANDQ(k2, k1, k1)
	KTESTQ(k1, k1)
	JZ(LabelRef("next64"))
	VPCMPEQB(Mem{Base: pC}, zC, k2)
	KANDQ(k2, k1, k1)
	KMOVQ(k1, mask)
	TESTQ(mask, mask)
	JNZ(LabelRef("found_ret"))
	Label("next64")
	ADDQ(U32(64), pA)
	ADDQ(U32(64), pB)
	ADDQ(U32(64), pC)
	ADDQ(U32(64), pos)
	JMP(LabelRef("tail64"))

	Label("found_ret")
	bit := GP64()
	TZCNTQ(mask, bit)
	ADDQ(bit, pos)
	VZEROUPPER()
	Store(pos, ReturnIndex(0))
	RET()

	Label("not_found")
	neg1 := GP64()
	MOVQ(I32(-1), neg1)
	VZEROUPPER()
	Store(neg1, ReturnIndex(0))
	RET()
}
