//go:build amd64 && !purego && !noasm

package tree

import "github.com/klauspost/cpuid/v2"

var useInternalRouteAVX2 = cpuid.CPU.Supports(cpuid.AVX2, cpuid.POPCNT)

//go:noescape
func searchKeyPrefixBoundsAVX2(prefixes *uint32, n int, kpfx uint32) (lo int, hi int)

func searchKeyPrefixBounds(prefixes []uint32, kpfx uint32) (int, int) {
	if useInternalRouteAVX2 && len(prefixes) >= 8 {
		return searchKeyPrefixBoundsAVX2(&prefixes[0], len(prefixes), kpfx)
	}
	return searchKeyPrefixBoundsScalar(prefixes, kpfx)
}
