package prefetch

import (
	"testing"
	"unsafe"
)

func TestPrefetchNoPanicAndZeroAlloc(t *testing.T) {
	// Nil / empty / negative inputs must be safe no-ops.
	T0(nil)
	RangeT0(nil, 0)
	RangeT0(nil, 128)
	Bytes(nil)
	Bytes([]byte{})
	Uint32Slice(nil)
	Uint32Slice([]uint32{})

	buf := make([]byte, 512)
	for i := range buf {
		buf[i] = byte(i)
	}
	T0(unsafe.Pointer(&buf[0]))
	RangeT0(unsafe.Pointer(&buf[0]), -64)
	RangeT0(unsafe.Pointer(&buf[0]), 0)
	RangeT0(unsafe.Pointer(&buf[0]), 1)
	RangeT0(unsafe.Pointer(&buf[0]), 64)
	RangeT0(unsafe.Pointer(&buf[0]), len(buf))
	Bytes(buf)

	u32 := make([]uint32, 64)
	for i := range u32 {
		u32[i] = uint32(i)
	}
	Uint32Slice(u32)

	allocs := testing.AllocsPerRun(100, func() {
		T0(unsafe.Pointer(&buf[0]))
		RangeT0(unsafe.Pointer(&buf[0]), len(buf))
		Bytes(buf)
		Uint32Slice(u32)
	})
	if allocs != 0 {
		t.Fatalf("expected 0 allocs/run, got %v", allocs)
	}
}
