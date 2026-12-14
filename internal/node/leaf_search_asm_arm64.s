//go:build arm64 && !purego && !noasm

#include "textflag.h"

// func searchLeafColumnarV2BE8Asm(data *byte, dataLen int, keyDirStart int, headerEnd int, count int, target uint64) (idx int, found int)
//
// Performs a directory-indexed, branchless binary search for an 8-byte
// big-endian key in a columnar v2 leaf page. Returns (-1, 0) on any bounds
// violation, corruption, or non-8-byte key so the caller falls back to the
// exact scalar Go path.
TEXT ·searchLeafColumnarV2BE8Asm(SB), NOSPLIT, $0-64
	MOVD data+0(FP), R0
	MOVD dataLen+8(FP), R1
	MOVD keyDirStart+16(FP), R2
	MOVD headerEnd+24(FP), R3
	MOVD count+32(FP), R4
	MOVD target+40(FP), R5

	// Upfront O(1) validation: 0 < count <= 65535, 0 <= keyDirStart <= headerEnd <= dataLen,
	// and keyDirStart + count*2 + 2 <= dataLen so reading keyDir[h+1] is always in-bounds.
	CMP  $0, R4
	BLE  col_abort
	MOVD $0x10000, R12
	CMP  R12, R4
	BHI  col_abort
	CMP  $0, R2
	BLT  col_abort
	CMP  R2, R3
	BLT  col_abort
	CMP  R1, R3
	BGT  col_abort
	SUB  R2, R1, R12
	LSL  $1, R4, R13
	ADD  $2, R13, R13
	CMP  R13, R12
	BLT  col_abort

	ADD  R0, R2, R2 // R2 = &data[keyDirStart]
	MOVD $0, R6     // lo = 0
	MOVD R4, R7     // hi = count

col_loop:
	CMP R7, R6
	BGE col_done_loop

	// h = (lo + hi) >> 1
	ADD R7, R6, R8
	LSR $1, R8, R8
	ADD $1, R8, R9 // hNext = h + 1

	ADD   R8<<1, R2, R12
	MOVHU (R12), R10        // kStart = uint16(keyDir[h])
	MOVHU 2(R12), R11       // kEnd = uint16(keyDir[h+1])
	CMP   R4, R9
	CSEL  EQ, R1, R11, R11  // if h+1 == count { kEnd = dataLen }

	CMP  R3, R10            // kStart < headerEnd ?
	BLO  col_abort
	CMP  R1, R11            // kEnd > dataLen ?
	BHI  col_abort
	SUB  R10, R11, R12      // kEnd - kStart
	CMP  $8, R12            // must be 8 bytes
	BNE  col_abort

	MOVD (R0)(R10), R10     // load 8-byte key
	REV  R10, R10           // BE8 -> host uint64

	CMP  R5, R10            // unsigned compare entry vs target
	CSEL LO, R9, R6, R6     // if entry < target { lo = h + 1 }
	CSEL HS, R8, R7, R7     // if entry >= target { hi = h }
	B    col_loop

col_done_loop:
	CMP R4, R6
	BGE col_not_found

	ADD   $1, R6, R9        // loNext = lo + 1
	ADD   R6<<1, R2, R12
	MOVHU (R12), R10        // kStart = uint16(keyDir[lo])
	MOVHU 2(R12), R11       // kEnd = uint16(keyDir[lo+1])
	CMP   R4, R9
	CSEL  EQ, R1, R11, R11  // if lo+1 == count { kEnd = dataLen }

	CMP  R3, R10
	BLO  col_abort
	CMP  R1, R11
	BHI  col_abort
	SUB  R10, R11, R12
	CMP  $8, R12
	BNE  col_abort

	MOVD (R0)(R10), R10
	REV  R10, R10
	CMP  R5, R10
	CSET EQ, R12

	MOVD R6, idx+48(FP)
	MOVD R12, found+56(FP)
	RET

col_not_found:
	MOVD R6, idx+48(FP)
	MOVD ZR, found+56(FP)
	RET

col_abort:
	MOVD $-1, R12
	MOVD R12, idx+48(FP)
	MOVD ZR, found+56(FP)
	RET

// func searchLeafPlainBE8Asm(data *byte, dataLen int, count int, target uint64) (idx int, found int)
//
// Performs a directory-indexed, branchless binary search for an 8-byte
// big-endian key in a plain (non-columnar, non-prefix-compressed) leaf page.
// Returns (-1, 0) on any bounds violation, corruption, or non-8-byte key so
// the caller falls back to the exact scalar Go path.
TEXT ·searchLeafPlainBE8Asm(SB), NOSPLIT, $0-48
	MOVD data+0(FP), R0
	MOVD dataLen+8(FP), R1
	MOVD count+16(FP), R4
	MOVD target+24(FP), R5

	// Upfront O(1) validation: 0 < count <= 65535 and NodeHeaderSize(16) + count*2 <= dataLen.
	CMP  $0, R4
	BLE  plain_abort
	MOVD $0x10000, R12
	CMP  R12, R4
	BHI  plain_abort
	LSL  $1, R4, R12
	ADD  $16, R12, R12
	CMP  R1, R12
	BGT  plain_abort

	ADD  $16, R0, R2 // R2 = &data[NodeHeaderSize]
	MOVD $0, R6      // lo = 0
	MOVD R4, R7      // hi = count

plain_loop:
	CMP R7, R6
	BGE plain_done_loop

	// h = (lo + hi) >> 1
	ADD R7, R6, R8
	LSR $1, R8, R8
	ADD $1, R8, R9 // hNext = h + 1

	ADD   R8<<1, R2, R12
	MOVHU (R12), R10        // ptr = uint16(data[16 + h*2])
	CMP   $16, R10          // ptr < NodeHeaderSize ?
	BLO   plain_abort
	ADD   $15, R10, R11     // ptr + 7 + 8
	CMP   R1, R11           // ptr + 15 > dataLen ?
	BHI   plain_abort
	MOVHU (R0)(R10), R11    // keyLen = uint16(data[ptr])
	CMP   $8, R11
	BNE   plain_abort

	ADD  $7, R10, R10
	MOVD (R0)(R10), R10     // load 8-byte key at data[ptr+7]
	REV  R10, R10           // BE8 -> host uint64

	CMP  R5, R10
	CSEL LO, R9, R6, R6     // if entry < target { lo = h + 1 }
	CSEL HS, R8, R7, R7     // if entry >= target { hi = h }
	B    plain_loop

plain_done_loop:
	CMP R4, R6
	BGE plain_not_found

	ADD   R6<<1, R2, R12
	MOVHU (R12), R10
	CMP   $16, R10
	BLO   plain_abort
	ADD   $15, R10, R11
	CMP   R1, R11
	BHI   plain_abort
	MOVHU (R0)(R10), R11
	CMP   $8, R11
	BNE   plain_abort

	ADD  $7, R10, R10
	MOVD (R0)(R10), R10
	REV  R10, R10
	CMP  R5, R10
	CSET EQ, R12

	MOVD R6, idx+32(FP)
	MOVD R12, found+40(FP)
	RET

plain_not_found:
	MOVD R6, idx+32(FP)
	MOVD ZR, found+40(FP)
	RET

plain_abort:
	MOVD $-1, R12
	MOVD R12, idx+32(FP)
	MOVD ZR, found+40(FP)
	RET

// func searchLeafColumnarV2BE16Asm(data *byte, dataLen int, keyDirStart int, headerEnd int, count int, targetHi uint64, targetLo uint64) (idx int, found int)
//
// Performs a directory-indexed, branchless binary search for a 16-byte
// big-endian key in a columnar v2 leaf page. Returns (-1, 0) on any bounds
// violation, corruption, or non-16-byte key so the caller falls back to the
// exact scalar Go path.
TEXT ·searchLeafColumnarV2BE16Asm(SB), NOSPLIT, $0-72
	MOVD data+0(FP), R0
	MOVD dataLen+8(FP), R1
	MOVD keyDirStart+16(FP), R2
	MOVD headerEnd+24(FP), R3
	MOVD count+32(FP), R4
	MOVD targetHi+40(FP), R5
	MOVD targetLo+48(FP), R14

	CMP  $0, R4
	BLE  col16_abort
	MOVD $0x10000, R12
	CMP  R12, R4
	BHI  col16_abort
	CMP  $0, R2
	BLT  col16_abort
	CMP  R2, R3
	BLT  col16_abort
	CMP  R1, R3
	BGT  col16_abort
	SUB  R2, R1, R12
	LSL  $1, R4, R13
	ADD  $2, R13, R13
	CMP  R13, R12
	BLT  col16_abort

	ADD  R0, R2, R2 // R2 = &data[keyDirStart]
	MOVD $0, R6     // lo = 0
	MOVD R4, R7     // hi = count

col16_loop:
	CMP R7, R6
	BGE col16_done_loop

	ADD R7, R6, R8
	LSR $1, R8, R8
	ADD $1, R8, R9 // hNext = h + 1

	ADD   R8<<1, R2, R12
	MOVHU (R12), R10        // kStart
	MOVHU 2(R12), R11       // kEnd
	CMP   R4, R9
	CSEL  EQ, R1, R11, R11  // if h+1 == count { kEnd = dataLen }

	CMP  R3, R10            // kStart < headerEnd ?
	BLO  col16_abort
	CMP  R1, R11            // kEnd > dataLen ?
	BHI  col16_abort
	SUB  R10, R11, R12      // kEnd - kStart
	CMP  $16, R12           // must be 16 bytes
	BNE  col16_abort

	MOVD (R0)(R10), R13     // entryHi
	REV  R13, R13
	ADD  $8, R10, R10
	MOVD (R0)(R10), R11     // entryLo
	REV  R11, R11

	// Unsigned 128-bit compare: (R13:R11) < (R5:R14) -> LO (C=0).
	CMP  R14, R11
	SBCS R5, R13, R15
	CSEL LO, R9, R6, R6     // if entry < target { lo = h + 1 }
	CSEL HS, R8, R7, R7     // if entry >= target { hi = h }
	B    col16_loop

col16_done_loop:
	CMP R4, R6
	BGE col16_not_found

	ADD   $1, R6, R9
	ADD   R6<<1, R2, R12
	MOVHU (R12), R10
	MOVHU 2(R12), R11
	CMP   R4, R9
	CSEL  EQ, R1, R11, R11

	CMP  R3, R10
	BLO  col16_abort
	CMP  R1, R11
	BHI  col16_abort
	SUB  R10, R11, R12
	CMP  $16, R12
	BNE  col16_abort

	MOVD (R0)(R10), R13
	REV  R13, R13
	ADD  $8, R10, R10
	MOVD (R0)(R10), R11
	REV  R11, R11

	EOR  R5, R13, R13
	EOR  R14, R11, R11
	ORR  R11, R13, R13
	CMP  $0, R13
	CSET EQ, R12

	MOVD R6, idx+56(FP)
	MOVD R12, found+64(FP)
	RET

col16_not_found:
	MOVD R6, idx+56(FP)
	MOVD ZR, found+64(FP)
	RET

col16_abort:
	MOVD $-1, R12
	MOVD R12, idx+56(FP)
	MOVD ZR, found+64(FP)
	RET

// func searchLeafPlainBE16Asm(data *byte, dataLen int, count int, targetHi uint64, targetLo uint64) (idx int, found int)
//
// Performs a directory-indexed, branchless binary search for a 16-byte
// big-endian key in a plain (non-columnar, non-prefix-compressed) leaf page.
// Returns (-1, 0) on any bounds violation, corruption, or non-16-byte key so
// the caller falls back to the exact scalar Go path.
TEXT ·searchLeafPlainBE16Asm(SB), NOSPLIT, $0-56
	MOVD data+0(FP), R0
	MOVD dataLen+8(FP), R1
	MOVD count+16(FP), R4
	MOVD targetHi+24(FP), R5
	MOVD targetLo+32(FP), R14

	CMP  $0, R4
	BLE  plain16_abort
	MOVD $0x10000, R12
	CMP  R12, R4
	BHI  plain16_abort
	LSL  $1, R4, R12
	ADD  $16, R12, R12
	CMP  R1, R12
	BGT  plain16_abort

	ADD  $16, R0, R2 // R2 = &data[NodeHeaderSize]
	MOVD $0, R6      // lo = 0
	MOVD R4, R7      // hi = count

plain16_loop:
	CMP R7, R6
	BGE plain16_done_loop

	ADD R7, R6, R8
	LSR $1, R8, R8
	ADD $1, R8, R9 // hNext = h + 1

	ADD   R8<<1, R2, R12
	MOVHU (R12), R10        // ptr = uint16(data[16 + h*2])
	CMP   $16, R10          // ptr < NodeHeaderSize ?
	BLO   plain16_abort
	ADD   $23, R10, R11     // ptr + 7 + 16
	CMP   R1, R11           // ptr + 23 > dataLen ?
	BHI   plain16_abort
	MOVHU (R0)(R10), R11    // keyLen = uint16(data[ptr])
	CMP   $16, R11
	BNE   plain16_abort

	ADD  $7, R10, R10
	MOVD (R0)(R10), R13     // entryHi
	REV  R13, R13
	ADD  $8, R10, R10
	MOVD (R0)(R10), R11     // entryLo
	REV  R11, R11

	CMP  R14, R11
	SBCS R5, R13, R15
	CSEL LO, R9, R6, R6
	CSEL HS, R8, R7, R7
	B    plain16_loop

plain16_done_loop:
	CMP R4, R6
	BGE plain16_not_found

	ADD   R6<<1, R2, R12
	MOVHU (R12), R10
	CMP   $16, R10
	BLO   plain16_abort
	ADD   $23, R10, R11
	CMP   R1, R11
	BHI   plain16_abort
	MOVHU (R0)(R10), R11
	CMP   $16, R11
	BNE   plain16_abort

	ADD  $7, R10, R10
	MOVD (R0)(R10), R13
	REV  R13, R13
	ADD  $8, R10, R10
	MOVD (R0)(R10), R11
	REV  R11, R11

	EOR  R5, R13, R13
	EOR  R14, R11, R11
	ORR  R11, R13, R13
	CMP  $0, R13
	CSET EQ, R12

	MOVD R6, idx+40(FP)
	MOVD R12, found+48(FP)
	RET

plain16_not_found:
	MOVD R6, idx+40(FP)
	MOVD ZR, found+48(FP)
	RET

plain16_abort:
	MOVD $-1, R12
	MOVD R12, idx+40(FP)
	MOVD ZR, found+48(FP)
	RET

// func searchLeafColumnarV2VarlenAsm(data *byte, dataLen int, keyDirStart int, headerEnd int, count int, target *byte, targetLen int) (idx int, found int)
//
// Performs a directory-indexed binary search for any key with targetLen >= 8
// in a columnar v2 leaf page, using an 8-byte big-endian fast prefilter,
// word-aligned (8B) LCP skipping for long shared prefixes, and overlapping
// trailing 8-byte word comparison. Returns (-1, 0) on any bounds violation or
// invalid arguments.
TEXT ·searchLeafColumnarV2VarlenAsm(SB), NOSPLIT, $0-72
	MOVD data+0(FP), R0
	MOVD dataLen+8(FP), R1
	MOVD keyDirStart+16(FP), R2
	MOVD headerEnd+24(FP), R3
	MOVD count+32(FP), R4
	MOVD target+40(FP), R14
	MOVD targetLen+48(FP), R15

	CMP  $0, R4
	BLE  colv_abort
	MOVD $0x10000, R12
	CMP  R12, R4
	BHI  colv_abort
	CMP  $0, R2
	BLT  colv_abort
	CMP  R2, R3
	BLT  colv_abort
	CMP  R1, R3
	BGT  colv_abort
	SUB  R2, R1, R12
	LSL  $1, R4, R13
	ADD  $2, R13, R13
	CMP  R13, R12
	BLT  colv_abort
	CMP  $8, R15
	BLT  colv_abort

	ADD  R0, R2, R2   // R2 = &data[keyDirStart]
	MOVD (R14), R5    // R5 = target[0:8] BE
	REV  R5, R5
	MOVD $0, R6       // lo = 0
	MOVD R4, R7       // hi = count
	MOVD $0, R16      // loLCP = 0
	MOVD $0, R17      // hiLCP = 0

colv_loop:
	CMP R7, R6
	BGE colv_done_loop

	ADD R7, R6, R8
	LSR $1, R8, R8
	ADD $1, R8, R9    // hNext = h + 1

	ADD   R8<<1, R2, R12
	MOVHU (R12), R10        // kStart
	MOVHU 2(R12), R11       // kEnd
	CMP   R4, R9
	CSEL  EQ, R1, R11, R11  // if h+1 == count { kEnd = dataLen }

	CMP  R3, R10
	BLO  colv_abort
	CMP  R1, R11
	BHI  colv_abort
	CMP  R10, R11
	BLO  colv_abort
	SUB  R10, R11, R11      // R11 = kLen

	// Fast path when min(loLCP, hiLCP) == 0 and kLen >= 8: 1-word compare.
	CMP  R17, R16
	CSEL LO, R16, R17, R19  // R19 = skip = min(loLCP, hiLCP)
	CBNZ R19, colv_with_lcp
	CMP  $8, R11
	BLO  colv_short_key

	MOVD (R0)(R10), R12
	REV  R12, R12
	CMP  R5, R12
	BEQ  colv_first8_eq
	CSEL LO, R9, R6, R6     // if entry8 < target8 { lo = h + 1 }
	CSEL HI, R8, R7, R7     // if entry8 > target8 { hi = h }
	CSEL LO, ZR, R16, R16   // if entry8 < target8 { loLCP = 0 }
	CSEL HI, ZR, R17, R17   // if entry8 > target8 { hiLCP = 0 }
	B    colv_loop

colv_first8_eq:
	MOVD $8, R19            // off = 8
	B    colv_word_cmp

colv_with_lcp:
	CMP  R19, R11           // guard kLen < skip
	CSEL LO, ZR, R19, R19
	CMP  $8, R11
	BLO  colv_short_key

colv_word_cmp:
	// R10 = kStart, R11 = kLen (>= 8), R19 = off, R15 = targetLen.
	CMP  R15, R11
	CSEL LO, R11, R15, R20  // R20 = minLen = min(kLen, targetLen)

colv_word_loop:
	ADD  $8, R19, R21
	CMP  R20, R21
	BHI  colv_word_tail
	ADD  R10, R19, R22
	MOVD (R0)(R22), R12
	REV  R12, R12
	MOVD (R14)(R19), R13
	REV  R13, R13
	CMP  R13, R12
	BNE  colv_word_diff
	MOVD R21, R19
	B    colv_word_loop

colv_word_tail:
	CMP  R20, R19
	BGE  colv_len_tiebreak
	SUB  $8, R20, R21       // minLen - 8
	ADD  R10, R21, R22
	MOVD (R0)(R22), R12
	REV  R12, R12
	MOVD (R14)(R21), R13
	REV  R13, R13
	CMP  R13, R12
	BNE  colv_word_diff

colv_len_tiebreak:
	CMP  R15, R11           // kLen vs targetLen
	CSEL LO, R9, R6, R6
	CSEL HS, R8, R7, R7
	CSEL LO, R19, R16, R16
	CSEL HS, R19, R17, R17
	B    colv_loop

colv_word_diff:
	CSEL LO, R9, R6, R6
	CSEL HI, R8, R7, R7
	CSEL LO, R19, R16, R16
	CSEL HI, R19, R17, R17
	B    colv_loop

colv_short_key:
	MOVD $0, R19
colv_short_loop:
	CMP  R11, R19
	BGE  colv_short_lt
	ADD  R10, R19, R22
	MOVBU (R0)(R22), R12
	MOVBU (R14)(R19), R13
	CMP  R13, R12
	BLO  colv_short_lt
	BHI  colv_short_gt
	ADD  $1, R19, R19
	B    colv_short_loop

colv_short_lt:
	MOVD R9, R6
	MOVD $0, R16
	B    colv_loop

colv_short_gt:
	MOVD R8, R7
	MOVD $0, R17
	B    colv_loop

colv_done_loop:
	CMP R4, R6
	BGE colv_not_found

	ADD   $1, R6, R9
	ADD   R6<<1, R2, R12
	MOVHU (R12), R10
	MOVHU 2(R12), R11
	CMP   R4, R9
	CSEL  EQ, R1, R11, R11

	CMP  R3, R10
	BLO  colv_abort
	CMP  R1, R11
	BHI  colv_abort
	CMP  R10, R11
	BLO  colv_abort
	SUB  R10, R11, R11
	CMP  R15, R11
	BNE  colv_not_found

	MOVD $0, R19
colv_eq_loop:
	ADD  $8, R19, R21
	CMP  R15, R21
	BHI  colv_eq_tail
	ADD  R10, R19, R22
	MOVD (R0)(R22), R12
	MOVD (R14)(R19), R13
	CMP  R13, R12
	BNE  colv_not_found
	MOVD R21, R19
	B    colv_eq_loop

colv_eq_tail:
	CMP  R15, R19
	BGE  colv_found
	SUB  $8, R15, R21
	ADD  R10, R21, R22
	MOVD (R0)(R22), R12
	MOVD (R14)(R21), R13
	CMP  R13, R12
	BNE  colv_not_found

colv_found:
	MOVD R6, idx+56(FP)
	MOVD $1, R12
	MOVD R12, found+64(FP)
	RET

colv_not_found:
	MOVD R6, idx+56(FP)
	MOVD ZR, found+64(FP)
	RET

colv_abort:
	MOVD $-1, R12
	MOVD R12, idx+56(FP)
	MOVD ZR, found+64(FP)
	RET

// func searchLeafPlainVarlenAsm(data *byte, dataLen int, count int, target *byte, targetLen int) (idx int, found int)
//
// Performs a directory-indexed binary search for any key with targetLen >= 8
// in a plain leaf page, using an 8-byte big-endian fast prefilter, word-aligned
// (8B) LCP skipping, and overlapping trailing 8-byte word comparison. Returns
// (-1, 0) on any bounds violation or invalid arguments.
TEXT ·searchLeafPlainVarlenAsm(SB), NOSPLIT, $0-56
	MOVD data+0(FP), R0
	MOVD dataLen+8(FP), R1
	MOVD count+16(FP), R4
	MOVD target+24(FP), R14
	MOVD targetLen+32(FP), R15

	CMP  $0, R4
	BLE  plainv_abort
	MOVD $0x10000, R12
	CMP  R12, R4
	BHI  plainv_abort
	LSL  $1, R4, R12
	ADD  $16, R12, R12
	CMP  R1, R12
	BGT  plainv_abort
	CMP  $8, R15
	BLT  plainv_abort

	ADD  $16, R0, R2  // R2 = &data[NodeHeaderSize]
	MOVD (R14), R5
	REV  R5, R5
	MOVD $0, R6       // lo = 0
	MOVD R4, R7       // hi = count
	MOVD $0, R16      // loLCP = 0
	MOVD $0, R17      // hiLCP = 0

plainv_loop:
	CMP R7, R6
	BGE plainv_done_loop

	ADD R7, R6, R8
	LSR $1, R8, R8
	ADD $1, R8, R9

	ADD   R8<<1, R2, R12
	MOVHU (R12), R10        // ptr
	CMP   $16, R10
	BLO   plainv_abort
	ADD   $7, R10, R12      // ptr + 7
	CMP   R1, R12
	BHI   plainv_abort
	MOVHU (R0)(R10), R11    // kLen = uint16(data[ptr])
	MOVD  R12, R10          // R10 = kStart = ptr + 7
	ADD   R11, R12, R12     // kStart + kLen
	CMP   R1, R12
	BHI   plainv_abort

	CMP  R17, R16
	CSEL LO, R16, R17, R19  // skip = min(loLCP, hiLCP)
	CBNZ R19, plainv_with_lcp
	CMP  $8, R11
	BLO  plainv_short_key

	MOVD (R0)(R10), R12
	REV  R12, R12
	CMP  R5, R12
	BEQ  plainv_first8_eq
	CSEL LO, R9, R6, R6
	CSEL HI, R8, R7, R7
	CSEL LO, ZR, R16, R16
	CSEL HI, ZR, R17, R17
	B    plainv_loop

plainv_first8_eq:
	MOVD $8, R19
	B    plainv_word_cmp

plainv_with_lcp:
	CMP  R19, R11
	CSEL LO, ZR, R19, R19
	CMP  $8, R11
	BLO  plainv_short_key

plainv_word_cmp:
	CMP  R15, R11
	CSEL LO, R11, R15, R20

plainv_word_loop:
	ADD  $8, R19, R21
	CMP  R20, R21
	BHI  plainv_word_tail
	ADD  R10, R19, R22
	MOVD (R0)(R22), R12
	REV  R12, R12
	MOVD (R14)(R19), R13
	REV  R13, R13
	CMP  R13, R12
	BNE  plainv_word_diff
	MOVD R21, R19
	B    plainv_word_loop

plainv_word_tail:
	CMP  R20, R19
	BGE  plainv_len_tiebreak
	SUB  $8, R20, R21
	ADD  R10, R21, R22
	MOVD (R0)(R22), R12
	REV  R12, R12
	MOVD (R14)(R21), R13
	REV  R13, R13
	CMP  R13, R12
	BNE  plainv_word_diff

plainv_len_tiebreak:
	CMP  R15, R11
	CSEL LO, R9, R6, R6
	CSEL HS, R8, R7, R7
	CSEL LO, R19, R16, R16
	CSEL HS, R19, R17, R17
	B    plainv_loop

plainv_word_diff:
	CSEL LO, R9, R6, R6
	CSEL HI, R8, R7, R7
	CSEL LO, R19, R16, R16
	CSEL HI, R19, R17, R17
	B    plainv_loop

plainv_short_key:
	MOVD $0, R19
plainv_short_loop:
	CMP  R11, R19
	BGE  plainv_short_lt
	ADD  R10, R19, R22
	MOVBU (R0)(R22), R12
	MOVBU (R14)(R19), R13
	CMP  R13, R12
	BLO  plainv_short_lt
	BHI  plainv_short_gt
	ADD  $1, R19, R19
	B    plainv_short_loop

plainv_short_lt:
	MOVD R9, R6
	MOVD $0, R16
	B    plainv_loop

plainv_short_gt:
	MOVD R8, R7
	MOVD $0, R17
	B    plainv_loop

plainv_done_loop:
	CMP R4, R6
	BGE plainv_not_found

	ADD   R6<<1, R2, R12
	MOVHU (R12), R10
	CMP   $16, R10
	BLO   plainv_abort
	ADD   $7, R10, R12
	CMP   R1, R12
	BHI   plainv_abort
	MOVHU (R0)(R10), R11
	MOVD  R12, R10
	ADD   R11, R12, R12
	CMP   R1, R12
	BHI   plainv_abort

	CMP  R15, R11
	BNE  plainv_not_found

	MOVD $0, R19
plainv_eq_loop:
	ADD  $8, R19, R21
	CMP  R15, R21
	BHI  plainv_eq_tail
	ADD  R10, R19, R22
	MOVD (R0)(R22), R12
	MOVD (R14)(R19), R13
	CMP  R13, R12
	BNE  plainv_not_found
	MOVD R21, R19
	B    plainv_eq_loop

plainv_eq_tail:
	CMP  R15, R19
	BGE  plainv_found
	SUB  $8, R15, R21
	ADD  R10, R21, R22
	MOVD (R0)(R22), R12
	MOVD (R14)(R21), R13
	CMP  R13, R12
	BNE  plainv_not_found

plainv_found:
	MOVD R6, idx+40(FP)
	MOVD $1, R12
	MOVD R12, found+48(FP)
	RET

plainv_not_found:
	MOVD R6, idx+40(FP)
	MOVD ZR, found+48(FP)
	RET

plainv_abort:
	MOVD $-1, R12
	MOVD R12, idx+40(FP)
	MOVD ZR, found+48(FP)
	RET
