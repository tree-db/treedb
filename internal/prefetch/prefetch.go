//go:build (amd64 || arm64) && !purego && !noasm

package prefetch

import "unsafe"

// T0 issues a hardware prefetch hint (PREFETCHT0 on amd64, PRFM PLDL1KEEP on
// arm64) for the cache line containing ptr.
//
//go:noescape
func T0(ptr unsafe.Pointer)

// RangeT0 issues hardware prefetch hints in 64-byte cache-line strides
// covering [ptr, ptr+n).
//
//go:noescape
func RangeT0(ptr unsafe.Pointer, n int)

// Bytes prefetches the cache lines backing b into L1/L2 cache.
func Bytes(b []byte) {
	if len(b) == 0 {
		return
	}
	RangeT0(unsafe.Pointer(&b[0]), len(b))
}

// Uint32Slice prefetches the cache lines backing s into L1/L2 cache.
func Uint32Slice(s []uint32) {
	if len(s) == 0 {
		return
	}
	RangeT0(unsafe.Pointer(&s[0]), len(s)*4)
}
