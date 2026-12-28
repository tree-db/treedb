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
