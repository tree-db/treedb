//go:build amd64 && !purego && !noasm

#include "textflag.h"

// func searchKeyPrefixBoundsAVX2(prefixes *uint32, n int, kpfx uint32) (lo int, hi int)
//
// Returns the full tie range [lo, hi) in a sorted non-decreasing uint32 slice
// where:
//   - lo = count of elements < kpfx  (first index >= kpfx, or n)
//   - hi = count of elements <= kpfx (first index > kpfx, or n)
//
// For n <= 64, runs a branch-free AVX2 32/8-way scan with scalar tail.
// For n > 64, runs a branch-free two-level 32-entry block-sample scan tracking
// both (bL, bU) block indices so multi-block tie runs spanning block boundaries
// (e.g., 31..32 or 63..64) resolve cleanly with at most two 32-entry AVX2 scans.
TEXT ·searchKeyPrefixBoundsAVX2(SB), NOSPLIT, $0-40
	MOVQ prefixes+0(FP), SI
	MOVQ n+8(FP), CX
	MOVL kpfx+16(FP), DX

	// Convert unsigned uint32 comparisons to signed int32 by flipping bit 31.
	MOVL         $0x80000000, AX
	VMOVD        AX, X0
	VPBROADCASTD X0, Y0          // Y0 = 8 x 0x80000000
	MOVL         DX, R8
	XORL         AX, R8
	VMOVD        R8, X1
	VPBROADCASTD X1, Y1          // Y1 = 8 x (kpfx ^ 0x80000000)

	CMPQ CX, $64
	JLE  direct_scan_zero_base

	// Two-level block-sample pass over 32-entry block endpoints prefixes[b*32+31].
	MOVQ CX, R9
	SHRQ $5, R9                  // R9 = numFull = n >> 5 (>= 2)
	XORQ R10, R10                // bL = 0
	XORQ R11, R11                // bU = 0
	LEAQ 124(SI), DI             // DI = &prefixes[31]
	MOVQ R9, R12                 // loop counter = numFull
	LEAQ 1(DX), R13              // R13 = uint64(kpfx) + 1

block_sample_loop:
	MOVL (DI), AX                // zero-extends uint32 into 64-bit AX
	CMPQ AX, DX                  // CF=1 iff AX < kpfx
	ADCQ $0, R10                 // bL += CF
	CMPQ AX, R13                 // CF=1 iff AX < kpfx+1 (AX <= kpfx)
	ADCQ $0, R11                 // bU += CF
	ADDQ $128, DI                // advance 32 uint32s
	DECQ R12
	JNZ  block_sample_loop

	CMPQ R10, R11
	JNE  multi_block_tie

	// Fast path: both lo and hi lie within block bL.
	MOVQ  R10, R8
	SHLQ  $5, R8                 // base = bL * 32
	SUBQ  R8, CX                 // remaining = n - base
	TESTQ CX, CX
	JLE   ret_base_base
	LEAQ  (SI)(R8*4), SI
	CMPQ  CX, $32
	JL    direct_scan_with_base

	// Full 32-entry AVX2 block scan.
	VMOVDQU   0(SI), Y2
	VMOVDQU   32(SI), Y3
	VMOVDQU   64(SI), Y4
	VMOVDQU   96(SI), Y5
	VPXOR     Y0, Y2, Y2
	VPXOR     Y0, Y3, Y3
	VPXOR     Y0, Y4, Y4
	VPXOR     Y0, Y5, Y5

	// Count elements < kpfx (Y1 > Y2..Y5).
	VPCMPGTD  Y2, Y1, Y6
	VPCMPGTD  Y3, Y1, Y7
	VPCMPGTD  Y4, Y1, Y8
	VPCMPGTD  Y5, Y1, Y9
	VPACKSSDW Y7, Y6, Y6
	VPACKSSDW Y9, Y8, Y8
	VPACKSSWB Y8, Y6, Y6
	VPMOVMSKB Y6, AX
	POPCNTL   AX, R10

	// Count elements > kpfx (Y2..Y5 > Y1).
	VPCMPGTD  Y1, Y2, Y6
	VPCMPGTD  Y1, Y3, Y7
	VPCMPGTD  Y1, Y4, Y8
	VPCMPGTD  Y1, Y5, Y9
	VPACKSSDW Y7, Y6, Y6
	VPACKSSDW Y9, Y8, Y8
	VPACKSSWB Y8, Y6, Y6
	VPMOVMSKB Y6, AX
	POPCNTL   AX, R11

	ADDQ R8, R10                 // lo = base + lt
	MOVQ $32, R12
	SUBQ R11, R12                // dU = 32 - gt
	ADDQ R8, R12                 // hi = base + dU
	VZEROUPPER
	MOVQ R10, lo+24(FP)
	MOVQ R12, hi+32(FP)
	RET

ret_base_base:
	VZEROUPPER
	MOVQ R8, lo+24(FP)
	MOVQ R8, hi+32(FP)
	RET

	// Multi-block tie run (bL < bU): lo is in full block bL; hi is in block bU (or tail).
multi_block_tie:
	MOVQ      R10, R8
	SHLQ      $5, R8             // baseL = bL * 32
	LEAQ      (SI)(R8*4), DI     // DI = &prefixes[baseL]
	VMOVDQU   0(DI), Y2
	VMOVDQU   32(DI), Y3
	VMOVDQU   64(DI), Y4
	VMOVDQU   96(DI), Y5
	VPXOR     Y0, Y2, Y2
	VPXOR     Y0, Y3, Y3
	VPXOR     Y0, Y4, Y4
	VPXOR     Y0, Y5, Y5
	VPCMPGTD  Y2, Y1, Y6
	VPCMPGTD  Y3, Y1, Y7
	VPCMPGTD  Y4, Y1, Y8
	VPCMPGTD  Y5, Y1, Y9
	VPACKSSDW Y7, Y6, Y6
	VPACKSSDW Y9, Y8, Y8
	VPACKSSWB Y8, Y6, Y6
	VPMOVMSKB Y6, AX
	POPCNTL   AX, R10
	ADDQ      R8, R10            // R10 = lo = baseL + dL

	MOVQ  R11, R9
	SHLQ  $5, R9                 // baseU = bU * 32
	SUBQ  R9, CX                 // remU = n - baseU
	TESTQ CX, CX
	JLE   multi_tie_hi_done
	LEAQ  (SI)(R9*4), DI         // DI = &prefixes[baseU]
	CMPQ  CX, $32
	JL    multi_tie_hi_tail

	// Full 32-entry block scan for hi (> kpfx).
	VMOVDQU   0(DI), Y2
	VMOVDQU   32(DI), Y3
	VMOVDQU   64(DI), Y4
	VMOVDQU   96(DI), Y5
	VPXOR     Y0, Y2, Y2
	VPXOR     Y0, Y3, Y3
	VPXOR     Y0, Y4, Y4
	VPXOR     Y0, Y5, Y5
	VPCMPGTD  Y1, Y2, Y6
	VPCMPGTD  Y1, Y3, Y7
	VPCMPGTD  Y1, Y4, Y8
	VPCMPGTD  Y1, Y5, Y9
	VPACKSSDW Y7, Y6, Y6
	VPACKSSDW Y9, Y8, Y8
	VPACKSSWB Y8, Y6, Y6
	VPMOVMSKB Y6, AX
	POPCNTL   AX, R11
	MOVQ      $32, R12
	SUBQ      R11, R12
	ADDQ      R12, R9            // hi = baseU + (32 - gt)
	JMP       multi_tie_hi_done

multi_tie_hi_tail:
	MOVQ CX, R14                 // total tail count
	XORQ R11, R11                // gt count

multi_tie_hi_tail8:
	CMPQ      CX, $8
	JL        multi_tie_hi_tail1
	VMOVDQU   (DI), Y2
	VPXOR     Y0, Y2, Y2
	VPCMPGTD  Y1, Y2, Y6
	VMOVMSKPS Y6, AX
	POPCNTL   AX, AX
	ADDQ      AX, R11
	ADDQ      $32, DI
	SUBQ      $8, CX
	JMP       multi_tie_hi_tail8

multi_tie_hi_tail1:
	TESTQ CX, CX
	JZ    multi_tie_hi_tail_done
	MOVL  (DI), AX
	CMPQ  DX, AX                 // CF=1 iff kpfx < AX (AX > kpfx)
	ADCQ  $0, R11
	ADDQ  $4, DI
	DECQ  CX
	JMP   multi_tie_hi_tail1

multi_tie_hi_tail_done:
	SUBQ R11, R14                // dU = remU - gt
	ADDQ R14, R9                 // hi = baseU + dU

multi_tie_hi_done:
	VZEROUPPER
	MOVQ R10, lo+24(FP)
	MOVQ R9, hi+32(FP)
	RET

direct_scan_zero_base:
	XORQ R8, R8                  // base = 0

direct_scan_with_base:
	MOVQ CX, R14                 // save total count for hi = base + (total - gt)
	XORQ R10, R10                // lt = 0
	XORQ R11, R11                // gt = 0

direct_loop32:
	CMPQ      CX, $32
	JL        direct_loop8
	VMOVDQU   0(SI), Y2
	VMOVDQU   32(SI), Y3
	VMOVDQU   64(SI), Y4
	VMOVDQU   96(SI), Y5
	VPXOR     Y0, Y2, Y2
	VPXOR     Y0, Y3, Y3
	VPXOR     Y0, Y4, Y4
	VPXOR     Y0, Y5, Y5

	VPCMPGTD  Y2, Y1, Y6
	VPCMPGTD  Y3, Y1, Y7
	VPCMPGTD  Y4, Y1, Y8
	VPCMPGTD  Y5, Y1, Y9
	VPACKSSDW Y7, Y6, Y6
	VPACKSSDW Y9, Y8, Y8
	VPACKSSWB Y8, Y6, Y6
	VPMOVMSKB Y6, AX
	POPCNTL   AX, AX
	ADDQ      AX, R10

	VPCMPGTD  Y1, Y2, Y6
	VPCMPGTD  Y1, Y3, Y7
	VPCMPGTD  Y1, Y4, Y8
	VPCMPGTD  Y1, Y5, Y9
	VPACKSSDW Y7, Y6, Y6
	VPACKSSDW Y9, Y8, Y8
	VPACKSSWB Y8, Y6, Y6
	VPMOVMSKB Y6, AX
	POPCNTL   AX, AX
	ADDQ      AX, R11

	ADDQ $128, SI
	SUBQ $32, CX
	JMP  direct_loop32

direct_loop8:
	CMPQ      CX, $8
	JL        direct_loop1
	VMOVDQU   (SI), Y2
	VPXOR     Y0, Y2, Y2
	VPCMPGTD  Y2, Y1, Y3
	VMOVMSKPS Y3, AX
	POPCNTL   AX, AX
	ADDQ      AX, R10
	VPCMPGTD  Y1, Y2, Y4
	VMOVMSKPS Y4, AX
	POPCNTL   AX, AX
	ADDQ      AX, R11
	ADDQ      $32, SI
	SUBQ      $8, CX
	JMP       direct_loop8

direct_loop1:
	TESTQ CX, CX
	JZ    direct_done
	MOVL  (SI), AX
	CMPQ  AX, DX                 // CF=1 iff AX < kpfx
	ADCQ  $0, R10
	CMPQ  DX, AX                 // CF=1 iff kpfx < AX (AX > kpfx)
	ADCQ  $0, R11
	ADDQ  $4, SI
	DECQ  CX
	JMP   direct_loop1

direct_done:
	ADDQ R8, R10                 // lo = base + lt
	SUBQ R11, R14                // dU = total - gt
	ADDQ R8, R14                 // hi = base + dU
	VZEROUPPER
	MOVQ R10, lo+24(FP)
	MOVQ R14, hi+32(FP)
	RET
