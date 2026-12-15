//go:build arm64 && !purego && !noasm

#include "textflag.h"

// func T0(ptr unsafe.Pointer)
TEXT ·T0(SB), NOSPLIT, $0-8
	MOVD ptr+0(FP), R0
	CBZ R0, done
	// PRFM PLDL1KEEP, [X0]
	WORD $0xf9800000
done:
	RET

// func RangeT0(ptr unsafe.Pointer, n int)
TEXT ·RangeT0(SB), NOSPLIT, $0-16
	MOVD ptr+0(FP), R0
	MOVD n+8(FP), R1
	CBZ R0, done
	CMP $0, R1
	BLE done
loop:
	// PRFM PLDL1KEEP, [X0]
	WORD $0xf9800000
	ADD $64, R0, R0
	SUBS $64, R1, R1
	BGT loop
done:
	RET
