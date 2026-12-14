//go:build !amd64 || purego || noasm

package tree

func searchKeyPrefixBounds(prefixes []uint32, kpfx uint32) (int, int) {
	return searchKeyPrefixBoundsScalar(prefixes, kpfx)
}
