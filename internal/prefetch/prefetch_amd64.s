//go:build amd64 && !purego && !noasm

#include "textflag.h"

// func T0(ptr unsafe.Pointer)
TEXT ·T0(SB), NOSPLIT, $0-8
	MOVQ ptr+0(FP), AX
	TESTQ AX, AX
	JZ done
	PREFETCHT0 (AX)
done:
	RET

// func RangeT0(ptr unsafe.Pointer, n int)
TEXT ·RangeT0(SB), NOSPLIT, $0-16
	MOVQ ptr+0(FP), AX
	MOVQ n+8(FP), CX
	TESTQ AX, AX
	JZ done
	TESTQ CX, CX
	JLE done
loop:
	PREFETCHT0 (AX)
	ADDQ $64, AX
	SUBQ $64, CX
	JG loop
done:
	RET
