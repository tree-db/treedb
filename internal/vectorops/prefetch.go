package vectorops

import (
	"unsafe"

	"treedb.dev/internal/prefetch"
)

// PrefetchT0 issues a hardware prefetch hint (PREFETCHT0 on amd64,
// PRFM PLDL1KEEP on arm64) for the cache line containing ptr.
func PrefetchT0(ptr unsafe.Pointer) {
	prefetch.T0(ptr)
}

// PrefetchRangeT0 issues hardware prefetch hints in 64-byte cache-line
// strides covering [ptr, ptr+n).
func PrefetchRangeT0(ptr unsafe.Pointer, n int) {
	prefetch.RangeT0(ptr, n)
}

// PrefetchBytes prefetches the cache lines backing b into L1/L2 cache.
func PrefetchBytes(b []byte) {
	prefetch.Bytes(b)
}

// PrefetchUint32Slice prefetches the cache lines backing s into L1/L2 cache.
func PrefetchUint32Slice(s []uint32) {
	prefetch.Uint32Slice(s)
}
