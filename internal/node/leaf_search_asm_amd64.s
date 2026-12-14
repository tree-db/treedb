//go:build amd64 && !purego && !noasm

#include "textflag.h"

// func searchLeafColumnarV2BE8Asm(data *byte, dataLen int, keyDirStart int, headerEnd int, count int, target uint64) (idx int, found int)
//
// Performs a directory-indexed, branchless binary search for an 8-byte
// big-endian key in a columnar v2 leaf page. Returns (-1, 0) on any bounds
// violation, corruption, or non-8-byte key so the caller falls back to the
// exact scalar Go path.
TEXT ·searchLeafColumnarV2BE8Asm(SB), NOSPLIT, $0-64
	MOVQ data+0(FP), DI
	MOVQ dataLen+8(FP), SI
	MOVQ keyDirStart+16(FP), R8
	MOVQ headerEnd+24(FP), R9
	MOVQ count+32(FP), R10
	MOVQ target+40(FP), R11

	// Upfront O(1) validation: 0 < count <= 65535, 0 <= keyDirStart <= headerEnd <= dataLen,
	// and keyDirStart + count*2 + 2 <= dataLen so reading keyDir[h+1] is always in-bounds.
	TESTQ R10, R10
	JLE   col_abort
	CMPQ  R10, $0x10000
	JA    col_abort
	TESTQ R8, R8
	JL    col_abort
	CMPQ  R9, R8
	JL    col_abort
	CMPQ  R9, SI
	JG    col_abort
	MOVQ  SI, CX
	SUBQ  R8, CX
	LEAQ  2(R10*2), DX
	CMPQ  CX, DX
	JL    col_abort

	ADDQ  DI, R8    // R8 = &data[keyDirStart]
	XORQ  AX, AX    // lo = 0
	MOVQ  R10, BX   // hi = count

col_loop:
	CMPQ  AX, BX
	JGE   col_done_loop

	// h = (lo + hi) >> 1
	LEAQ  (AX)(BX*1), CX
	SHRQ  $1, CX
	LEAQ  1(CX), DX // hNext = h + 1

	MOVWLZX (R8)(CX*2), R12  // kStart = uint16(keyDir[h])
	MOVWLZX 2(R8)(CX*2), R13 // kEnd = uint16(keyDir[h+1])
	CMPQ    DX, R10
	CMOVQEQ SI, R13          // if h+1 == count { kEnd = dataLen }

	CMPQ  R12, R9            // kStart < headerEnd ?
	JB    col_abort
	CMPQ  R13, SI            // kEnd > dataLen ?
	JA    col_abort
	SUBQ  R12, R13           // kEnd - kStart
	CMPQ  R13, $8            // must be 8 bytes
	JNE   col_abort

	MOVQ   (DI)(R12*1), R12  // load 8-byte key
	BSWAPQ R12               // BE8 -> host uint64

	CMPQ    R12, R11         // unsigned compare entry vs target
	CMOVQCS DX, AX           // if entry < target { lo = h + 1 }
	CMOVQCC CX, BX           // if entry >= target { hi = h }
	JMP     col_loop

col_done_loop:
	CMPQ  AX, R10
	JGE   col_not_found

	LEAQ    1(AX), DX        // loNext = lo + 1
	MOVWLZX (R8)(AX*2), R12  // kStart = uint16(keyDir[lo])
	MOVWLZX 2(R8)(AX*2), R13 // kEnd = uint16(keyDir[lo+1])
	CMPQ    DX, R10
	CMOVQEQ SI, R13          // if lo+1 == count { kEnd = dataLen }

	CMPQ  R12, R9
	JB    col_abort
	CMPQ  R13, SI
	JA    col_abort
	SUBQ  R12, R13
	CMPQ  R13, $8
	JNE   col_abort

	MOVQ    (DI)(R12*1), R12
	BSWAPQ  R12
	XORQ    CX, CX
	MOVQ    $1, DX
	CMPQ    R12, R11
	CMOVQEQ DX, CX

	MOVQ  AX, idx+48(FP)
	MOVQ  CX, found+56(FP)
	RET

col_not_found:
	MOVQ  AX, idx+48(FP)
	MOVQ  $0, found+56(FP)
	RET

col_abort:
	MOVQ  $-1, idx+48(FP)
	MOVQ  $0, found+56(FP)
	RET

// func searchLeafPlainBE8Asm(data *byte, dataLen int, count int, target uint64) (idx int, found int)
//
// Performs a directory-indexed, branchless binary search for an 8-byte
// big-endian key in a plain (non-columnar, non-prefix-compressed) leaf page.
// Returns (-1, 0) on any bounds violation, corruption, or non-8-byte key so
// the caller falls back to the exact scalar Go path.
TEXT ·searchLeafPlainBE8Asm(SB), NOSPLIT, $0-48
	MOVQ data+0(FP), DI
	MOVQ dataLen+8(FP), SI
	MOVQ count+16(FP), R10
	MOVQ target+24(FP), R11

	// Upfront O(1) validation: 0 < count <= 65535 and NodeHeaderSize(16) + count*2 <= dataLen.
	TESTQ R10, R10
	JLE   plain_abort
	CMPQ  R10, $0x10000
	JA    plain_abort
	LEAQ  16(R10*2), CX
	CMPQ  CX, SI
	JG    plain_abort

	LEAQ  16(DI), R8 // R8 = &data[NodeHeaderSize]
	XORQ  AX, AX     // lo = 0
	MOVQ  R10, BX    // hi = count

plain_loop:
	CMPQ  AX, BX
	JGE   plain_done_loop

	// h = (lo + hi) >> 1
	LEAQ  (AX)(BX*1), CX
	SHRQ  $1, CX
	LEAQ  1(CX), DX // hNext = h + 1

	MOVWLZX (R8)(CX*2), R12  // ptr = uint16(data[16 + h*2])
	CMPQ    R12, $16         // ptr < NodeHeaderSize ?
	JB      plain_abort
	LEAQ    15(R12), R13     // ptr + 7 + 8
	CMPQ    R13, SI          // ptr + 15 > dataLen ?
	JA      plain_abort
	MOVWLZX (DI)(R12*1), R13 // keyLen = uint16(data[ptr])
	CMPQ    R13, $8
	JNE     plain_abort

	MOVQ   7(DI)(R12*1), R12 // load 8-byte key at data[ptr+7]
	BSWAPQ R12               // BE8 -> host uint64

	CMPQ    R12, R11
	CMOVQCS DX, AX           // if entry < target { lo = h + 1 }
	CMOVQCC CX, BX           // if entry >= target { hi = h }
	JMP     plain_loop

plain_done_loop:
	CMPQ  AX, R10
	JGE   plain_not_found

	MOVWLZX (R8)(AX*2), R12
	CMPQ    R12, $16
	JB      plain_abort
	LEAQ    15(R12), R13
	CMPQ    R13, SI
	JA      plain_abort
	MOVWLZX (DI)(R12*1), R13
	CMPQ    R13, $8
	JNE     plain_abort

	MOVQ    7(DI)(R12*1), R12
	BSWAPQ  R12
	XORQ    CX, CX
	MOVQ    $1, DX
	CMPQ    R12, R11
	CMOVQEQ DX, CX

	MOVQ  AX, idx+32(FP)
	MOVQ  CX, found+40(FP)
	RET

plain_not_found:
	MOVQ  AX, idx+32(FP)
	MOVQ  $0, found+40(FP)
	RET

plain_abort:
	MOVQ  $-1, idx+32(FP)
	MOVQ  $0, found+40(FP)
	RET

// func searchLeafColumnarV2BE16Asm(data *byte, dataLen int, keyDirStart int, headerEnd int, count int, targetHi uint64, targetLo uint64) (idx int, found int)
//
// Performs a directory-indexed, branchless binary search for a 16-byte
// big-endian key in a columnar v2 leaf page. Returns (-1, 0) on any bounds
// violation, corruption, or non-16-byte key so the caller falls back to the
// exact scalar Go path.
TEXT ·searchLeafColumnarV2BE16Asm(SB), NOSPLIT, $0-72
	MOVQ data+0(FP), DI
	MOVQ dataLen+8(FP), SI
	MOVQ keyDirStart+16(FP), R8
	MOVQ headerEnd+24(FP), R9
	MOVQ count+32(FP), R10
	MOVQ targetHi+40(FP), R11
	MOVQ targetLo+48(FP), R15

	TESTQ R10, R10
	JLE   col16_abort
	CMPQ  R10, $0x10000
	JA    col16_abort
	TESTQ R8, R8
	JL    col16_abort
	CMPQ  R9, R8
	JL    col16_abort
	CMPQ  R9, SI
	JG    col16_abort
	MOVQ  SI, CX
	SUBQ  R8, CX
	LEAQ  2(R10*2), DX
	CMPQ  CX, DX
	JL    col16_abort

	ADDQ  DI, R8    // R8 = &data[keyDirStart]
	XORQ  AX, AX    // lo = 0
	MOVQ  R10, BX   // hi = count

col16_loop:
	CMPQ  AX, BX
	JGE   col16_done_loop

	LEAQ  (AX)(BX*1), CX
	SHRQ  $1, CX
	LEAQ  1(CX), DX // hNext = h + 1

	MOVWLZX (R8)(CX*2), R12  // kStart = uint16(keyDir[h])
	MOVWLZX 2(R8)(CX*2), R13 // kEnd = uint16(keyDir[h+1])
	CMPQ    DX, R10
	CMOVQEQ SI, R13          // if h+1 == count { kEnd = dataLen }

	CMPQ  R12, R9            // kStart < headerEnd ?
	JB    col16_abort
	CMPQ  R13, SI            // kEnd > dataLen ?
	JA    col16_abort
	SUBQ  R12, R13           // kEnd - kStart
	CMPQ  R13, $16           // must be 16 bytes
	JNE   col16_abort

	MOVQ   (DI)(R12*1), R13  // entryHi
	BSWAPQ R13
	MOVQ   8(DI)(R12*1), R12 // entryLo
	BSWAPQ R12

	// Unsigned 128-bit compare: (R13:R12) < (R11:R15) sets CF=1.
	CMPQ    R12, R15
	SBBQ    R11, R13
	CMOVQCS DX, AX           // if entry < target { lo = h + 1 }
	CMOVQCC CX, BX           // if entry >= target { hi = h }
	JMP     col16_loop

col16_done_loop:
	CMPQ  AX, R10
	JGE   col16_not_found

	LEAQ    1(AX), DX        // loNext = lo + 1
	MOVWLZX (R8)(AX*2), R12  // kStart
	MOVWLZX 2(R8)(AX*2), R13 // kEnd
	CMPQ    DX, R10
	CMOVQEQ SI, R13

	CMPQ  R12, R9
	JB    col16_abort
	CMPQ  R13, SI
	JA    col16_abort
	SUBQ  R12, R13
	CMPQ  R13, $16
	JNE   col16_abort

	MOVQ   (DI)(R12*1), R13
	BSWAPQ R13
	MOVQ   8(DI)(R12*1), R12
	BSWAPQ R12

	XORQ    R11, R13
	XORQ    R15, R12
	ORQ     R12, R13
	XORQ    CX, CX
	MOVQ    $1, DX
	TESTQ   R13, R13
	CMOVQEQ DX, CX

	MOVQ  AX, idx+56(FP)
	MOVQ  CX, found+64(FP)
	RET

col16_not_found:
	MOVQ  AX, idx+56(FP)
	MOVQ  $0, found+64(FP)
	RET

col16_abort:
	MOVQ  $-1, idx+56(FP)
	MOVQ  $0, found+64(FP)
	RET

// func searchLeafPlainBE16Asm(data *byte, dataLen int, count int, targetHi uint64, targetLo uint64) (idx int, found int)
//
// Performs a directory-indexed, branchless binary search for a 16-byte
// big-endian key in a plain (non-columnar, non-prefix-compressed) leaf page.
// Returns (-1, 0) on any bounds violation, corruption, or non-16-byte key so
// the caller falls back to the exact scalar Go path.
TEXT ·searchLeafPlainBE16Asm(SB), NOSPLIT, $0-56
	MOVQ data+0(FP), DI
	MOVQ dataLen+8(FP), SI
	MOVQ count+16(FP), R10
	MOVQ targetHi+24(FP), R11
	MOVQ targetLo+32(FP), R15

	TESTQ R10, R10
	JLE   plain16_abort
	CMPQ  R10, $0x10000
	JA    plain16_abort
	LEAQ  16(R10*2), CX
	CMPQ  CX, SI
	JG    plain16_abort

	LEAQ  16(DI), R8 // R8 = &data[NodeHeaderSize]
	XORQ  AX, AX     // lo = 0
	MOVQ  R10, BX    // hi = count

plain16_loop:
	CMPQ  AX, BX
	JGE   plain16_done_loop

	LEAQ  (AX)(BX*1), CX
	SHRQ  $1, CX
	LEAQ  1(CX), DX // hNext = h + 1

	MOVWLZX (R8)(CX*2), R12  // ptr = uint16(data[16 + h*2])
	CMPQ    R12, $16         // ptr < NodeHeaderSize ?
	JB      plain16_abort
	LEAQ    23(R12), R13     // ptr + 7 + 16
	CMPQ    R13, SI          // ptr + 23 > dataLen ?
	JA      plain16_abort
	MOVWLZX (DI)(R12*1), R13 // keyLen = uint16(data[ptr])
	CMPQ    R13, $16
	JNE     plain16_abort

	MOVQ   7(DI)(R12*1), R13  // entryHi
	BSWAPQ R13
	MOVQ   15(DI)(R12*1), R12 // entryLo
	BSWAPQ R12

	CMPQ    R12, R15
	SBBQ    R11, R13
	CMOVQCS DX, AX
	CMOVQCC CX, BX
	JMP     plain16_loop

plain16_done_loop:
	CMPQ  AX, R10
	JGE   plain16_not_found

	MOVWLZX (R8)(AX*2), R12
	CMPQ    R12, $16
	JB      plain16_abort
	LEAQ    23(R12), R13
	CMPQ    R13, SI
	JA      plain16_abort
	MOVWLZX (DI)(R12*1), R13
	CMPQ    R13, $16
	JNE     plain16_abort

	MOVQ   7(DI)(R12*1), R13
	BSWAPQ R13
	MOVQ   15(DI)(R12*1), R12
	BSWAPQ R12

	XORQ    R11, R13
	XORQ    R15, R12
	ORQ     R12, R13
	XORQ    CX, CX
	MOVQ    $1, DX
	TESTQ   R13, R13
	CMOVQEQ DX, CX

	MOVQ  AX, idx+40(FP)
	MOVQ  CX, found+48(FP)
	RET

plain16_not_found:
	MOVQ  AX, idx+40(FP)
	MOVQ  $0, found+48(FP)
	RET

plain16_abort:
	MOVQ  $-1, idx+40(FP)
	MOVQ  $0, found+48(FP)
	RET

// func searchLeafColumnarV2VarlenAsm(data *byte, dataLen int, keyDirStart int, headerEnd int, count int, target *byte, targetLen int) (idx int, found int)
//
// Performs a directory-indexed binary search for any key with targetLen >= 8
// in a columnar v2 leaf page, using an 8-byte big-endian fast prefilter,
// word-aligned (8B) LCP skipping for long shared prefixes, and overlapping
// trailing 8-byte word comparison. Returns (-1, 0) on any bounds violation or
// invalid arguments so the caller falls back to the exact scalar Go path.
TEXT ·searchLeafColumnarV2VarlenAsm(SB), NOSPLIT, $0-72
	MOVQ data+0(FP), DI
	MOVQ dataLen+8(FP), SI
	MOVQ keyDirStart+16(FP), R8
	MOVQ headerEnd+24(FP), R9
	MOVQ count+32(FP), R10
	MOVQ targetLen+48(FP), R11

	TESTQ R10, R10
	JLE   colv_abort
	CMPQ  R10, $0x10000
	JA    colv_abort
	TESTQ R8, R8
	JL    colv_abort
	CMPQ  R9, R8
	JL    colv_abort
	CMPQ  R9, SI
	JG    colv_abort
	MOVQ  SI, CX
	SUBQ  R8, CX
	LEAQ  2(R10*2), DX
	CMPQ  CX, DX
	JL    colv_abort
	CMPQ  R11, $8
	JL    colv_abort
	CMPQ  R11, $0x7fffffff
	JA    colv_abort

	ADDQ   DI, R8             // R8 = &data[keyDirStart]
	MOVQ   target+40(FP), R9  // R9 = target
	MOVQ   (R9), R15          // R15 = target[0:8] BE
	BSWAPQ R15
	XORQ   AX, AX             // lo = 0
	MOVQ   R10, BX            // hi = count
	XORQ   R10, R10           // R10 = (hiLCP << 32) | loLCP

colv_loop:
	CMPQ  AX, BX
	JGE   colv_done_loop

	LEAQ  (AX)(BX*1), CX
	SHRQ  $1, CX
	LEAQ  1(CX), DX // hNext = h + 1

	MOVWLZX (R8)(CX*2), R12  // kStart
	MOVWLZX 2(R8)(CX*2), R13 // kEnd
	CMPQ    DX, count+32(FP)
	CMOVQEQ SI, R13

	CMPQ  R12, headerEnd+24(FP)
	JB    colv_abort
	CMPQ  R13, SI
	JA    colv_abort
	CMPQ  R13, R12
	JB    colv_abort
	SUBQ  R12, R13           // R13 = kLen

	TESTQ R10, R10           // both loLCP and hiLCP == 0?
	JNZ   colv_with_lcp
	CMPQ  R13, $8
	JB    colv_short_key

	MOVQ   (DI)(R12*1), R11
	BSWAPQ R11
	CMPQ   R11, R15
	JE     colv_first8_eq
	CMOVQCS DX, AX           // if entry8 < target8 { lo = h + 1 }
	CMOVQCC CX, BX           // if entry8 > target8 { hi = h }
	JMP    colv_loop

colv_first8_eq:
	MOVQ  $8, DX             // off = 8
	JMP   colv_word_loop_body

colv_with_lcp:
	// DX = min(loLCP, hiLCP)
	MOVL  R10, DX
	MOVQ  R10, R11
	SHRQ  $32, R11
	CMPQ  R11, DX
	CMOVQCS R11, DX
	CMPQ  R13, DX            // guard kLen < skip on unsorted/corrupt pages
	JB    colv_reset_off
	CMPQ  R13, $8
	JB    colv_short_key
	JMP   colv_word_loop_body

colv_reset_off:
	XORQ  DX, DX
	CMPQ  R13, $8
	JB    colv_short_key

colv_word_loop_body:
	// R12 = kStart, R13 = kLen (>= 8), DX = off, CX = h.
	MOVQ  targetLen+48(FP), R11
	CMPQ  R13, R11
	CMOVQCS R13, R11         // R11 = minLen
	ADDQ  $8, DX
	CMPQ  DX, R11
	JA    colv_word_tail
	SUBQ  $8, DX
	LEAQ  (R12)(DX*1), R11
	MOVQ  (DI)(R11*1), R11
	BSWAPQ R11
	MOVQ  (R9)(DX*1), R15
	BSWAPQ R15
	CMPQ  R11, R15
	JNE   colv_word_diff
	ADDQ  $8, DX
	JMP   colv_word_loop_body

colv_word_tail:
	// DX == off + 8 > minLen (in R11); restore DX = off.
	SUBQ  $8, DX
	CMPQ  DX, R11
	JGE   colv_len_tiebreak
	// Overlapping final 8 bytes at minLen - 8 (valid since minLen >= 8).
	SUBQ  $8, R11            // R11 = minLen - 8
	MOVQ  (R9)(R11*1), R15
	BSWAPQ R15
	ADDQ  R12, R11           // kStart + minLen - 8
	MOVQ  (DI)(R11*1), R11
	BSWAPQ R11
	CMPQ  R11, R15
	JNE   colv_word_diff

colv_len_tiebreak:
	// First minLen bytes equal; tie-break on kLen (R13) vs targetLen.
	CMPQ  R13, targetLen+48(FP)
	JB    colv_set_lo
	JMP   colv_set_hi

colv_word_diff:
	// R11 (entry word) != R15 (target word); DX = matched word-aligned prefix (off).
	// Flags already set by CMPQ R11, R15!
	JB    colv_set_lo
	JMP   colv_set_hi

colv_short_key:
	// R12 = kStart, R13 = kLen (< 8), targetLen >= 8. Compare byte-by-byte.
	XORQ  DX, DX
colv_short_loop:
	CMPQ  DX, R13
	JGE   colv_short_lt
	LEAQ  (R12)(DX*1), R11
	MOVBLZX (DI)(R11*1), R11
	MOVBLZX (R9)(DX*1), R15
	CMPQ  R11, R15
	JB    colv_short_lt
	JA    colv_short_gt
	INCQ  DX
	JMP   colv_short_loop

colv_short_lt:
	XORQ  DX, DX
	JMP   colv_set_lo

colv_short_gt:
	XORQ  DX, DX
	JMP   colv_set_hi

colv_set_lo:
	LEAQ  1(CX), AX          // lo = h + 1
	SHRQ  $32, R10
	SHLQ  $32, R10
	ORQ   DX, R10            // loLCP = DX, keep hiLCP
	TESTQ R10, R10
	JNZ   colv_loop
	MOVQ  (R9), R15
	BSWAPQ R15
	JMP   colv_loop

colv_set_hi:
	MOVQ  CX, BX             // hi = h
	MOVL  R10, R10           // keep loLCP, clear hiLCP
	MOVQ  DX, R11
	SHLQ  $32, R11
	ORQ   R11, R10           // hiLCP = DX
	TESTQ R10, R10
	JNZ   colv_loop
	MOVQ  (R9), R15
	BSWAPQ R15
	JMP   colv_loop

colv_done_loop:
	CMPQ  AX, count+32(FP)
	JGE   colv_not_found

	LEAQ    1(AX), DX
	MOVWLZX (R8)(AX*2), R12
	MOVWLZX 2(R8)(AX*2), R13
	CMPQ    DX, count+32(FP)
	CMOVQEQ SI, R13

	CMPQ  R12, headerEnd+24(FP)
	JB    colv_abort
	CMPQ  R13, SI
	JA    colv_abort
	CMPQ  R13, R12
	JB    colv_abort
	SUBQ  R12, R13           // kLen
	MOVQ  targetLen+48(FP), R11
	CMPQ  R13, R11
	JNE   colv_not_found

	// Exact equality check for kLen == targetLen >= 8 (no BSWAP needed).
	XORQ  DX, DX
colv_eq_loop:
	LEAQ  8(DX), CX
	CMPQ  CX, R11
	JA    colv_eq_tail
	LEAQ  (R12)(DX*1), CX
	MOVQ  (DI)(CX*1), CX
	CMPQ  CX, (R9)(DX*1)
	JNE   colv_not_found
	ADDQ  $8, DX
	JMP   colv_eq_loop

colv_eq_tail:
	CMPQ  DX, R11
	JGE   colv_found
	SUBQ  $8, R11            // targetLen - 8
	LEAQ  (R12)(R11*1), CX
	MOVQ  (DI)(CX*1), CX
	CMPQ  CX, (R9)(R11*1)
	JNE   colv_not_found

colv_found:
	MOVQ  AX, idx+56(FP)
	MOVQ  $1, found+64(FP)
	RET

colv_not_found:
	MOVQ  AX, idx+56(FP)
	MOVQ  $0, found+64(FP)
	RET

colv_abort:
	MOVQ  $-1, idx+56(FP)
	MOVQ  $0, found+64(FP)
	RET

// func searchLeafPlainVarlenAsm(data *byte, dataLen int, count int, target *byte, targetLen int) (idx int, found int)
//
// Performs a directory-indexed binary search for any key with targetLen >= 8
// in a plain leaf page, using an 8-byte big-endian fast prefilter, word-aligned
// (8B) LCP skipping, and overlapping trailing 8-byte word comparison. Returns
// (-1, 0) on any bounds violation or invalid arguments.
TEXT ·searchLeafPlainVarlenAsm(SB), NOSPLIT, $0-56
	MOVQ data+0(FP), DI
	MOVQ dataLen+8(FP), SI
	MOVQ count+16(FP), R10
	MOVQ targetLen+32(FP), R11

	TESTQ R10, R10
	JLE   plainv_abort
	CMPQ  R10, $0x10000
	JA    plainv_abort
	LEAQ  16(R10*2), CX
	CMPQ  CX, SI
	JG    plainv_abort
	CMPQ  R11, $8
	JL    plainv_abort
	CMPQ  R11, $0x7fffffff
	JA    plainv_abort

	LEAQ   16(DI), R8         // R8 = &data[NodeHeaderSize]
	MOVQ   target+24(FP), R9  // R9 = target
	MOVQ   (R9), R15
	BSWAPQ R15
	XORQ   AX, AX             // lo = 0
	MOVQ   R10, BX            // hi = count
	XORQ   R10, R10           // R10 = (hiLCP << 32) | loLCP

plainv_loop:
	CMPQ  AX, BX
	JGE   plainv_done_loop

	LEAQ  (AX)(BX*1), CX
	SHRQ  $1, CX
	LEAQ  1(CX), DX

	MOVWLZX (R8)(CX*2), R12  // ptr
	CMPQ    R12, $16
	JB      plainv_abort
	LEAQ    7(R12), R11      // ptr + 7
	CMPQ    R11, SI
	JA      plainv_abort
	MOVWLZX (DI)(R12*1), R13 // kLen = uint16(data[ptr])
	MOVQ    R11, R12         // R12 = kStart = ptr + 7
	ADDQ    R13, R11         // kStart + kLen
	CMPQ    R11, SI
	JA      plainv_abort

	TESTQ R10, R10
	JNZ   plainv_with_lcp
	CMPQ  R13, $8
	JB    plainv_short_key

	MOVQ   (DI)(R12*1), R11
	BSWAPQ R11
	CMPQ   R11, R15
	JE     plainv_first8_eq
	CMOVQCS DX, AX
	CMOVQCC CX, BX
	JMP    plainv_loop

plainv_first8_eq:
	MOVQ  $8, DX
	JMP   plainv_word_loop_body

plainv_with_lcp:
	MOVL  R10, DX
	MOVQ  R10, R11
	SHRQ  $32, R11
	CMPQ  R11, DX
	CMOVQCS R11, DX
	CMPQ  R13, DX
	JB    plainv_reset_off
	CMPQ  R13, $8
	JB    plainv_short_key
	JMP   plainv_word_loop_body

plainv_reset_off:
	XORQ  DX, DX
	CMPQ  R13, $8
	JB    plainv_short_key

plainv_word_loop_body:
	MOVQ  targetLen+32(FP), R11
	CMPQ  R13, R11
	CMOVQCS R13, R11         // R11 = minLen
	ADDQ  $8, DX
	CMPQ  DX, R11
	JA    plainv_word_tail
	SUBQ  $8, DX
	LEAQ  (R12)(DX*1), R11
	MOVQ  (DI)(R11*1), R11
	BSWAPQ R11
	MOVQ  (R9)(DX*1), R15
	BSWAPQ R15
	CMPQ  R11, R15
	JNE   plainv_word_diff
	ADDQ  $8, DX
	JMP   plainv_word_loop_body

plainv_word_tail:
	SUBQ  $8, DX
	CMPQ  DX, R11
	JGE   plainv_len_tiebreak
	SUBQ  $8, R11
	MOVQ  (R9)(R11*1), R15
	BSWAPQ R15
	ADDQ  R12, R11
	MOVQ  (DI)(R11*1), R11
	BSWAPQ R11
	CMPQ  R11, R15
	JNE   plainv_word_diff

plainv_len_tiebreak:
	CMPQ  R13, targetLen+32(FP)
	JB    plainv_set_lo
	JMP   plainv_set_hi

plainv_word_diff:
	JB    plainv_set_lo
	JMP   plainv_set_hi

plainv_short_key:
	XORQ  DX, DX
plainv_short_loop:
	CMPQ  DX, R13
	JGE   plainv_short_lt
	LEAQ  (R12)(DX*1), R11
	MOVBLZX (DI)(R11*1), R11
	MOVBLZX (R9)(DX*1), R15
	CMPQ  R11, R15
	JB    plainv_short_lt
	JA    plainv_short_gt
	INCQ  DX
	JMP   plainv_short_loop

plainv_short_lt:
	XORQ  DX, DX
	JMP   plainv_set_lo

plainv_short_gt:
	XORQ  DX, DX
	JMP   plainv_set_hi

plainv_set_lo:
	LEAQ  1(CX), AX
	SHRQ  $32, R10
	SHLQ  $32, R10
	ORQ   DX, R10
	TESTQ R10, R10
	JNZ   plainv_loop
	MOVQ  (R9), R15
	BSWAPQ R15
	JMP   plainv_loop

plainv_set_hi:
	MOVQ  CX, BX
	MOVL  R10, R10
	MOVQ  DX, R11
	SHLQ  $32, R11
	ORQ   R11, R10
	TESTQ R10, R10
	JNZ   plainv_loop
	MOVQ  (R9), R15
	BSWAPQ R15
	JMP   plainv_loop

plainv_done_loop:
	CMPQ  AX, count+16(FP)
	JGE   plainv_not_found

	MOVWLZX (R8)(AX*2), R12
	CMPQ    R12, $16
	JB      plainv_abort
	LEAQ    7(R12), R11
	CMPQ    R11, SI
	JA      plainv_abort
	MOVWLZX (DI)(R12*1), R13
	MOVQ    R11, R12
	ADDQ    R13, R11
	CMPQ    R11, SI
	JA      plainv_abort

	MOVQ  targetLen+32(FP), R11
	CMPQ  R13, R11
	JNE   plainv_not_found

	XORQ  DX, DX
plainv_eq_loop:
	LEAQ  8(DX), CX
	CMPQ  CX, R11
	JA    plainv_eq_tail
	LEAQ  (R12)(DX*1), CX
	MOVQ  (DI)(CX*1), CX
	CMPQ  CX, (R9)(DX*1)
	JNE   plainv_not_found
	ADDQ  $8, DX
	JMP   plainv_eq_loop

plainv_eq_tail:
	CMPQ  DX, R11
	JGE   plainv_found
	SUBQ  $8, R11
	LEAQ  (R12)(R11*1), CX
	MOVQ  (DI)(CX*1), CX
	CMPQ  CX, (R9)(R11*1)
	JNE   plainv_not_found

plainv_found:
	MOVQ  AX, idx+40(FP)
	MOVQ  $1, found+48(FP)
	RET

plainv_not_found:
	MOVQ  AX, idx+40(FP)
	MOVQ  $0, found+48(FP)
	RET

plainv_abort:
	MOVQ  $-1, idx+40(FP)
	MOVQ  $0, found+48(FP)
	RET
