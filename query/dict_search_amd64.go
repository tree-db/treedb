//go:build amd64 && !purego && !noasm

package query

import (
	"bytes"

	"github.com/klauspost/cpuid/v2"
)

var hasDictSearchAVX2 = cpuid.CPU.Supports(cpuid.AVX2)

func prefetchReadBatch8(ptrs *[8]*byte) {
	prefetchT0Batch8(ptrs)
}

// indexNeedleFast searches arena for needle using an AVX2 two-byte (rarest-pair)
// prefilter when AVX2 is available and len(arena) >= len(needle)+31, falling
// back to bytes.Index for short tails or non-AVX2 hosts.
func indexNeedleFast(arena, needle []byte, offA, offB int) int {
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
	if !hasDictSearchAVX2 || len(arena)-nLen+1 < 32 {
		return bytes.Index(arena, needle)
	}
	bA := needle[offA]
	bB := needle[offB]
	pos := 0
	falsePos := 0
	const minPrefilterFalsePosBeforeCheck = 16
	totalCandidates := len(arena) - nLen + 1
	for pos+32 <= totalCandidates {
		bulkLimit := (totalCandidates - pos) &^ 31
		rel := indexTwoByteAVX2(&arena[pos], bulkLimit, offA, offB, bA, bB)
		if rel < 0 {
			pos += bulkLimit
			break
		}
		cand := pos + rel
		if bytes.Equal(arena[cand:cand+nLen], needle) {
			return cand
		}
		falsePos++
		pos = cand + 1
		// Density-based fallback to Go's Rabin-Karp / SIMD bytes.Index: only
		// bail out when the two-byte prefilter is genuinely non-selective on
		// repetitive input, bounding worst-case verification work while keeping
		// full AVX2 speed on multi-megabyte URL/text dictionaries.
		if falsePos >= minPrefilterFalsePosBeforeCheck && uint64(falsePos)*uint64(max(nLen, 64)) > uint64(pos) {
			break
		}
	}
	if pos < totalCandidates {
		if rel := bytes.Index(arena[pos:], needle); rel >= 0 {
			return pos + rel
		}
	}
	return -1
}
