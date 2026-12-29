//go:build (!amd64 && !arm64) || purego || noasm

package query

import "bytes"

func prefetchReadBatch8(_ *[8]*byte) {}

func indexNeedleFast(arena, needle []byte, _, _ int) int {
	nLen := len(needle)
	if nLen == 0 {
		return 0
	}
	if nLen > len(arena) {
		return -1
	}
	if nLen == 1 {
		return bytes.IndexByte(arena, needle[0])
	}
	return bytes.Index(arena, needle)
}

func indexNeedleFast3(arena, needle []byte, _, _, _ int) int {
	return indexNeedleFast(arena, needle, 0, 0)
}
