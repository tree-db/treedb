//go:build arm64 && !purego

#include "textflag.h"

// Short-vector ARMv8.0-A NEON dot product for 1 <= n < 32 float32 elements,
// matching dot_amd64.s's short-vector fast path and avoiding scalar fallback
// inside axiomhq/simd-go below its 32-element threshold.
// func dotFloat32ShortNEON(left, right *float32, n int) float32
TEXT ·dotFloat32ShortNEON(SB), NOSPLIT, $0-28
	MOVD left+0(FP), R0
	MOVD right+8(FP), R1
	MOVD n+16(FP), R2
	VEOR V0.B16, V0.B16, V0.B16

dot_short_neon_loop4:
	CMP $4, R2
	BLT dot_short_neon_reduce
	VLD1.P 16(R0), [V2.S4]
	VLD1.P 16(R1), [V3.S4]
	WORD $0x4E23CC40 // FMLA V0.4S, V2.4S, V3.4S
	SUB $4, R2
	B dot_short_neon_loop4

dot_short_neon_reduce:
	WORD $0x6E20D400 // FADDP V0.4S, V0.4S, V0.4S
	WORD $0x7E30D800 // FADDP S0, V0.2S
	CBZ R2, dot_short_neon_done

dot_short_neon_tail:
	FMOVS (R0), F1
	FMOVS (R1), F2
	FMULS F1, F2, F1
	FADDS F0, F1, F0
	ADD $4, R0
	ADD $4, R1
	SUB $1, R2
	CBNZ R2, dot_short_neon_tail

dot_short_neon_done:
	FMOVS F0, ret+24(FP)
	RET
