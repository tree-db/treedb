//go:build arm64 && !purego && !noasm

#include "textflag.h"

// func indexTwoByteNEON(haystack *byte, limit int, offA int, offB int, bA byte, bB byte) int
// Scans [0, limit) in 32-byte NEON chunks (2x 16-byte unrolled) with a 16-byte tail,
// returning the first pos in [0, limit) where haystack[pos+offA] == bA && haystack[pos+offB] == bB,
// or -1 if none. Caller guarantees limit >= 16 and limit%16 == 0.
TEXT ·indexTwoByteNEON(SB), NOSPLIT, $0-48
	MOVD  haystack+0(FP), R0
	MOVD  limit+8(FP), R1
	CMP   $16, R1
	BLT   not_found
	MOVD  offA+16(FP), R2
	MOVD  offB+24(FP), R3
	MOVBU bA+32(FP), R4
	MOVBU bB+33(FP), R5

	VDUP  R4, V0.B16
	VDUP  R5, V1.B16

	ADD   R2, R0, R6   // R6 = ptrA = haystack + offA
	MOVD  R6, R14      // R14 = ptrABase
	ADD   R3, R0, R7   // R7 = ptrB = haystack + offB
	ADD   R1, R14, R15 // R15 = ptrAEnd = ptrABase + limit

	CMP   $32, R1
	BLT   tail16
	SUB   $32, R15, R1 // R1 = ptrALoop32Limit = ptrAEnd - 32

loop32:
	CMP    R1, R6
	BHI    tail16
	VLD1.P (R6), [V2.B16, V3.B16]
	VLD1.P (R7), [V4.B16, V5.B16]
	VCMEQ  V0.B16, V2.B16, V2.B16
	VCMEQ  V1.B16, V4.B16, V4.B16
	VAND   V4.B16, V2.B16, V2.B16
	VCMEQ  V0.B16, V3.B16, V3.B16
	VCMEQ  V1.B16, V5.B16, V5.B16
	VAND   V5.B16, V3.B16, V3.B16
	VORR   V3.B16, V2.B16, V6.B16
	VADDP  V6.D2, V6.D2, V6.D2
	VMOV   V6.D[0], R9
	CBZ    R9, loop32

	// Match found in the 32-byte chunk just loaded (V2 = [pos..pos+15], V3 = [pos+16..pos+31]).
	SUB  R14, R6, R8
	SUB  $32, R8, R8
	VMOV V2.D[0], R9
	VMOV V2.D[1], R10
	ORR  R9, R10, R11
	CBNZ R11, found16_regs
	ADD  $16, R8
	VMOV V3.D[0], R9
	VMOV V3.D[1], R10
	B    found16_regs

tail16:
	SUB   R6, R15, R9
	CMP   $16, R9
	BLT   not_found
	VLD1  (R6), [V2.B16]
	VLD1  (R7), [V4.B16]
	VCMEQ V0.B16, V2.B16, V2.B16
	VCMEQ V1.B16, V4.B16, V4.B16
	VAND  V4.B16, V2.B16, V2.B16
	VMOV  V2.D[0], R9
	VMOV  V2.D[1], R10
	ORR   R9, R10, R11
	CBZ   R11, not_found
	SUB   R14, R6, R8

found16_regs:
	CBZ  R9, found_hi8
	RBIT R9, R9
	CLZ  R9, R9
	LSR  $3, R9, R9
	ADD  R9, R8, R8
	MOVD R8, ret+40(FP)
	RET

found_hi8:
	RBIT R10, R10
	CLZ  R10, R10
	LSR  $3, R10, R10
	ADD  $8, R10, R10
	ADD  R10, R8, R8
	MOVD R8, ret+40(FP)
	RET

not_found:
	MOVD $-1, R0
	MOVD R0, ret+40(FP)
	RET

// func indexThreeByteNEON(haystack *byte, limit int, offA int, offB int, offC int, bA byte, bB byte, bC byte) int
// Scans [0, limit) in 32-byte NEON chunks (2x 16-byte unrolled) with a 16-byte tail,
// lazily checking the 3rd byte only when both offA and offB match.
// Returns the first pos in [0, limit) where all three bytes match, or -1 if none.
// Caller guarantees limit >= 16 and limit%16 == 0.
TEXT ·indexThreeByteNEON(SB), NOSPLIT, $0-56
	MOVD  haystack+0(FP), R0
	MOVD  limit+8(FP), R1
	CMP   $16, R1
	BLT   not_found
	MOVD  offA+16(FP), R2
	MOVD  offB+24(FP), R3
	MOVD  offC+32(FP), R4
	MOVBU bA+40(FP), R5
	MOVBU bB+41(FP), R9
	MOVBU bC+42(FP), R10

	VDUP  R5, V0.B16
	VDUP  R9, V1.B16
	VDUP  R10, V7.B16

	ADD   R2, R0, R6   // R6 = ptrA = haystack + offA
	MOVD  R6, R14      // R14 = ptrABase
	ADD   R3, R0, R7   // R7 = ptrB = haystack + offB
	ADD   R4, R0, R12  // R12 = ptrCBase = haystack + offC
	ADD   R1, R14, R15 // R15 = ptrAEnd = ptrABase + limit

	CMP   $32, R1
	BLT   tail16
	SUB   $32, R15, R1 // R1 = ptrALoop32Limit = ptrAEnd - 32

loop32:
	CMP    R1, R6
	BHI    tail16
	VLD1.P (R6), [V2.B16, V3.B16]
	VLD1.P (R7), [V4.B16, V5.B16]
	VCMEQ  V0.B16, V2.B16, V2.B16
	VCMEQ  V1.B16, V4.B16, V4.B16
	VAND   V4.B16, V2.B16, V2.B16
	VCMEQ  V0.B16, V3.B16, V3.B16
	VCMEQ  V1.B16, V5.B16, V5.B16
	VAND   V5.B16, V3.B16, V3.B16
	VORR   V3.B16, V2.B16, V6.B16
	VADDP  V6.D2, V6.D2, V6.D2
	VMOV   V6.D[0], R9
	CBZ    R9, loop32

	// At least one 2-byte match in [pos..pos+31]; verify 3rd byte lazily.
	SUB   R14, R6, R8
	SUB   $32, R8, R8
	ADD   R8, R12, R13
	VLD1  (R13), [V4.B16, V5.B16]
	VCMEQ V7.B16, V4.B16, V4.B16
	VAND  V4.B16, V2.B16, V2.B16
	VCMEQ V7.B16, V5.B16, V5.B16
	VAND  V5.B16, V3.B16, V3.B16
	VORR  V3.B16, V2.B16, V6.B16
	VADDP V6.D2, V6.D2, V6.D2
	VMOV  V6.D[0], R9
	CBZ   R9, loop32

	VMOV  V2.D[0], R9
	VMOV  V2.D[1], R10
	ORR   R9, R10, R11
	CBNZ  R11, found16_regs
	ADD   $16, R8
	VMOV  V3.D[0], R9
	VMOV  V3.D[1], R10
	B     found16_regs

tail16:
	SUB   R6, R15, R9
	CMP   $16, R9
	BLT   not_found
	VLD1  (R6), [V2.B16]
	VLD1  (R7), [V4.B16]
	VCMEQ V0.B16, V2.B16, V2.B16
	VCMEQ V1.B16, V4.B16, V4.B16
	VAND  V4.B16, V2.B16, V2.B16
	VADDP V2.D2, V2.D2, V6.D2
	VMOV  V6.D[0], R9
	CBZ   R9, not_found
	SUB   R14, R6, R8
	ADD   R8, R12, R13
	VLD1  (R13), [V4.B16]
	VCMEQ V7.B16, V4.B16, V4.B16
	VAND  V4.B16, V2.B16, V2.B16
	VMOV  V2.D[0], R9
	VMOV  V2.D[1], R10
	ORR   R9, R10, R11
	CBZ   R11, not_found

found16_regs:
	CBZ  R9, found_hi8
	RBIT R9, R9
	CLZ  R9, R9
	LSR  $3, R9, R9
	ADD  R9, R8, R8
	MOVD R8, ret+48(FP)
	RET

found_hi8:
	RBIT R10, R10
	CLZ  R10, R10
	LSR  $3, R10, R10
	ADD  $8, R10, R10
	ADD  R10, R8, R8
	MOVD R8, ret+48(FP)
	RET

not_found:
	MOVD $-1, R0
	MOVD R0, ret+48(FP)
	RET

// func prefetchT0Batch8(ptrs *[8]*byte)
// Issues 8 non-faulting L1 data cache prefetch hints (PRFM PLDL1KEEP) for ptrs[0..7].
TEXT ·prefetchT0Batch8(SB), NOSPLIT, $0-8
	MOVD ptrs+0(FP), R0
	CBZ  R0, done
	LDP  0(R0), (R1, R2)
	PRFM (R1), PLDL1KEEP
	PRFM (R2), PLDL1KEEP
	LDP  16(R0), (R3, R4)
	PRFM (R3), PLDL1KEEP
	PRFM (R4), PLDL1KEEP
	LDP  32(R0), (R1, R2)
	PRFM (R1), PLDL1KEEP
	PRFM (R2), PLDL1KEEP
	LDP  48(R0), (R3, R4)
	PRFM (R3), PLDL1KEEP
	PRFM (R4), PLDL1KEEP
done:
	RET
