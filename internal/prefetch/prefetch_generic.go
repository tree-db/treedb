//go:build purego || noasm || (!amd64 && !arm64)

package prefetch

import "unsafe"

// T0 is a no-op on platforms without assembly prefetch support or under -tags purego / -tags noasm.
func T0(ptr unsafe.Pointer) {}

// RangeT0 is a no-op on platforms without assembly prefetch support or under -tags purego / -tags noasm.
func RangeT0(ptr unsafe.Pointer, n int) {}

// Bytes is a no-op on platforms without assembly prefetch support or under -tags purego / -tags noasm.
func Bytes(b []byte) {}

// Uint32Slice is a no-op on platforms without assembly prefetch support or under -tags purego / -tags noasm.
func Uint32Slice(s []uint32) {}
