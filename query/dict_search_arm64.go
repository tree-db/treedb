//go:build arm64 && !purego && !noasm

package query

import "bytes"

func prefetchReadBatch8(ptrs *[8]*byte) {
	prefetchT0Batch8(ptrs)
}

// indexNeedleFast searches arena for needle using ARM64 NEON (32 B/iter 2x unrolled
// with 16 B tail, lazy 3rd-byte check on nLen>=3), falling back to bytes.Index for
// short tails or adversarial high-false-positive inputs.
func indexNeedleFast(arena, needle []byte, offA, offB int) int {
	offC := offB
	if len(needle) >= 3 {
		_, _, offC = pickThreeByteOffsets(needle)
	}
	return indexNeedleFast3(arena, needle, offA, offB, offC)
}

func indexNeedleFast3(arena, needle []byte, offA, offB, offC int) int {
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
	totalCandidates := len(arena) - nLen + 1
	if totalCandidates < 16 {
		return bytes.Index(arena, needle)
	}
	bA := needle[offA]
	bB := needle[offB]
	pos := 0
	falsePos := 0
	const minPrefilterFalsePosBeforeCheck = 16
	if nLen >= 3 {
		bC := needle[offC]
		for pos+16 <= totalCandidates {
			bulkLimit := (totalCandidates - pos) &^ 15
			rel := indexThreeByteNEON(&arena[pos], bulkLimit, offA, offB, offC, bA, bB, bC)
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
			if falsePos >= minPrefilterFalsePosBeforeCheck && uint64(falsePos)*uint64(max(nLen, 64)) > uint64(pos) {
				break
			}
		}
	} else {
		for pos+16 <= totalCandidates {
			bulkLimit := (totalCandidates - pos) &^ 15
			rel := indexTwoByteNEON(&arena[pos], bulkLimit, offA, offB, bA, bB)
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
			if falsePos >= minPrefilterFalsePosBeforeCheck && uint64(falsePos)*uint64(max(nLen, 64)) > uint64(pos) {
				break
			}
		}
	}
	if pos < totalCandidates {
		if rel := bytes.Index(arena[pos:], needle); rel >= 0 {
			return pos + rel
		}
	}
	return -1
}
