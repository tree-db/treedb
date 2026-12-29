//go:build arm64 && !purego && !noasm

package query

//go:noescape
func indexTwoByteNEON(haystack *byte, limit int, offA int, offB int, bA byte, bB byte) int

//go:noescape
func indexThreeByteNEON(haystack *byte, limit int, offA int, offB int, offC int, bA byte, bB byte, bC byte) int

//go:noescape
func prefetchT0Batch8(ptrs *[8]*byte)
