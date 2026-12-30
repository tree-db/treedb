package memtable

import (
	"math"
	"unsafe"

	"treedb.dev/engine/page"
	"treedb.dev/internal/node"
)

const (
	cowBulkParallelMinEntries = 256
	cowBulkParallelMaxTasks   = 8
	cowBulkParallelMinChunk   = 64
)

// COWBulkParallelEnabled reports whether parallel prebuilt bulk encoding is
// supported in this build configuration.
func COWBulkParallelEnabled() bool {
	return bytesToStringZeroCopy
}

// BuildCOWPrebuiltBulkParallel encodes sorted non-delete entries into immutable
// key/value arenas and builds the run Bloom filter in parallel across
// runParallel when len(entries) >= cowBulkParallelMinEntries. Callers must
// first admit payloadCharge + sliceCharge from MeasureCOWPrebuiltBulk.
// Smaller inputs or nil runParallel fall back cleanly to BuildCOWPrebuiltBulk.
func BuildCOWPrebuiltBulkParallel(
	entries []COWMutation,
	payloadCharge uint64,
	runParallel func(tasks, work int, fn func(int)),
) *COWPrebuiltBulk {
	if len(entries) < cowBulkParallelMinEntries || runParallel == nil {
		return BuildCOWPrebuiltBulk(entries, payloadCharge)
	}
	if pb := buildCOWPrebuiltBulkForPrepare(entries, payloadCharge, true, nil, runParallel); pb != nil {
		return pb
	}
	return BuildCOWPrebuiltBulk(entries, payloadCharge)
}

func buildCOWPrebuiltBulkForPrepare(
	entries []COWMutation,
	payloadCharge uint64,
	withBloom bool,
	budget *COWBudget,
	runParallel func(tasks, work int, fn func(int)),
) *COWPrebuiltBulk {
	n := len(entries)
	if n < cowBulkParallelMinEntries || runParallel == nil || !bytesToStringZeroCopy {
		return nil
	}
	numTasks := n / cowBulkParallelMinChunk
	if numTasks < 2 {
		return nil
	}
	if numTasks > cowBulkParallelMaxTasks {
		numTasks = cowBulkParallelMaxTasks
	}
	chunk := (n + numTasks - 1) / numTasks
	numTasks = (n + chunk - 1) / chunk
	if numTasks < 2 {
		return nil
	}

	var (
		taskLo       [cowBulkParallelMaxTasks]int
		taskHi       [cowBulkParallelMaxTasks]int
		taskKeyStart [cowBulkParallelMaxTasks]int
		taskValStart [cowBulkParallelMaxTasks]int
		taskDeltas   [cowBulkParallelMaxTasks]cowLogicalDelta
	)

	var totalKeyBytes, totalValBytes, perValAdmitted, perKeyAdmitted uint64
	allEmptyInline := true
	curTask := 0
	nextBoundary := chunk
	taskLo[0] = 0
	taskKeyStart[0] = 0
	taskValStart[0] = 0
	for i := 0; i < n; i++ {
		if i == nextBoundary {
			taskHi[curTask] = i
			curTask++
			taskLo[curTask] = i
			if totalKeyBytes > uint64(math.MaxInt) || totalValBytes > uint64(math.MaxInt) {
				return nil
			}
			taskKeyStart[curTask] = int(totalKeyBytes)
			taskValStart[curTask] = int(totalValBytes)
			nextBoundary += chunk
		}
		e := &entries[i]
		if e.Flags&node.FlagPointer != 0 && e.Flags&node.FlagTombstone != 0 {
			return nil
		}
		kLen := uint64(len(e.Key))
		if kLen > ^uint64(0)-totalKeyBytes {
			return nil
		}
		totalKeyBytes += kLen
		kAlloc := cowAllocation(kLen)
		if kAlloc > ^uint64(0)-perKeyAdmitted {
			return nil
		}
		perKeyAdmitted += kAlloc
		if len(e.Value) == 0 && e.Revision == 0 && e.Ptr == (page.ValuePtr{}) {
			if e.Flags == node.FlagInline {
				continue
			}
			allEmptyInline = false
			if e.Flags == node.FlagTombstone {
				continue
			}
		} else {
			allEmptyInline = false
		}
		vSize := uint64(cowValueMetadataBytes + len(e.Value))
		if vSize > ^uint64(0)-totalValBytes {
			return nil
		}
		totalValBytes += vSize
		vAlloc := cowAllocation(vSize)
		if vAlloc > ^uint64(0)-perValAdmitted {
			return nil
		}
		perValAdmitted += vAlloc
	}
	taskHi[curTask] = n
	numTasks = curTask + 1
	if totalKeyBytes > uint64(math.MaxInt) || totalValBytes > uint64(math.MaxInt) {
		return nil
	}

	var (
		valArena, keyArena []byte
		needVal, needKey   bool
		valCharge          uint64
		keyCharge          uint64
	)
	valSide := perValAdmitted
	if !allEmptyInline && totalValBytes > 0 {
		valCharge = cowAllocation(totalValBytes)
		if valCharge > perValAdmitted || valCharge > payloadCharge {
			return nil
		}
		needVal = true
		valSide = valCharge
	}
	if totalKeyBytes > 0 {
		if valSide >= payloadCharge {
			return nil
		}
		keyCharge = cowAllocation(totalKeyBytes)
		if keyCharge > perKeyAdmitted || keyCharge > payloadCharge-valSide {
			return nil
		}
		needKey = true
	}

	var numWords int
	var bloomMask uint
	var scratchBlooms []uint64
	var bloomScratchLease COWExternalLease
	hasBloomScratchLease := false
	if withBloom {
		numWords = cowBulkBloomWords(n)
		if numWords > 0 {
			bloomMask = uint(numWords - 1)
			totalWords := uint64(numTasks) * uint64(numWords)
			if totalWords > uint64(math.MaxInt)/8 {
				return nil
			}
			scratchBytes := cowAllocation(totalWords * 8)
			if budget != nil {
				var serr error
				bloomScratchLease, serr = budget.AcquireExternalValue(scratchBytes)
				if serr != nil {
					// Fall back to serial cowBulkBuildAppend when temporary
					// worker-local Bloom scratch cannot be admitted.
					return nil
				}
				hasBloomScratchLease = true
			}
		}
	}
	if hasBloomScratchLease {
		defer bloomScratchLease.Close()
	}

	// Validate both arena bounds (and admit Bloom scratch) before allocating
	// any arena backing slice.
	_ = valCharge
	_ = keyCharge
	if needVal {
		valArena = make([]byte, totalValBytes)
	}
	if needKey {
		keyArena = make([]byte, totalKeyBytes)
	}
	runEntries := make([]cowDeltaEntry, n)
	if numWords > 0 {
		scratchBlooms = make([]uint64, numTasks*numWords)
	}

	// Ensure pointer arithmetic inside cowCopyKeyBytes matches exact slice bounds.
	_ = unsafe.Sizeof(cowDeltaEntry{})

	runParallel(numTasks, n, func(t int) {
		lo := taskLo[t]
		hi := taskHi[t]
		kOff := taskKeyStart[t]
		vOff := taskValStart[t]
		var localBloom []uint64
		if numWords > 0 {
			base := t * numWords
			localBloom = scratchBlooms[base : base+numWords]
		}
		var delta cowLogicalDelta
		for i := lo; i < hi; i++ {
			e := &entries[i]
			var ownedKey string
			if keyArena != nil && len(e.Key) > 0 {
				ownedKey = cowCopyKeyBytes(keyArena, kOff, e.Key)
				kOff += len(e.Key)
			}
			var val cowValue
			if allEmptyInline {
				val = cowEmptyInlineValue
				delta.bytes += int64(len(e.Key))
			} else if len(e.Value) == 0 && e.Revision == 0 && e.Ptr == (page.ValuePtr{}) && (e.Flags == node.FlagInline || e.Flags == node.FlagTombstone) {
				if e.Flags == node.FlagInline {
					val = cowEmptyInlineValue
				} else {
					val = cowEmptyTombstoneValue
				}
				delta.replace(len(e.Key), val, "")
			} else {
				val, vOff = cowEncodeValueInto(valArena, vOff, *e)
				delta.replace(len(e.Key), val, "")
			}
			runEntries[i] = cowDeltaEntry{key: ownedKey, value: val}
			if numWords > 0 {
				h := cowBulkBloomHashString(ownedKey)
				localBloom[uint(h>>16)&bloomMask] |= cowBulkBloomMask(uint32(h))
			}
		}
		taskDeltas[t] = delta
	})

	var logicalDelta cowLogicalDelta
	if allEmptyInline {
		if totalKeyBytes > math.MaxInt64 {
			logicalDelta.overflow = true
		} else {
			logicalDelta.bytes = int64(totalKeyBytes)
		}
	} else {
		for t := 0; t < numTasks; t++ {
			d := taskDeltas[t]
			if d.overflow || (d.bytes > 0 && logicalDelta.bytes > math.MaxInt64-d.bytes) || (d.bytes < 0 && logicalDelta.bytes < math.MinInt64-d.bytes) {
				logicalDelta.overflow = true
				logicalDelta.bytes = 0
				break
			}
			logicalDelta.bytes += d.bytes
		}
	}

	var runBloom cowBulkBloom
	var bloomCharge uint64
	if numWords > 0 {
		words := make([]uint64, numWords)
		for t := 0; t < numTasks; t++ {
			src := scratchBlooms[t*numWords : (t+1)*numWords]
			for w := 0; w < numWords; w++ {
				words[w] |= src[w]
			}
		}
		runBloom = cowBulkBloom{words: words}
		bloomCharge = cowBulkBloomCharge(n)
	}

	minKey := runEntries[0].key
	maxKey := runEntries[n-1].key
	return &COWPrebuiltBulk{
		entries:       runEntries,
		bloom:         runBloom,
		minKey:        minKey,
		maxKey:        maxKey,
		payloadCharge: payloadCharge,
		sliceCharge:   cowDeltaCharge(n) + bloomCharge,
		logicalDelta:  logicalDelta,
		sharedPrefix:  cowSharedPrefixU16(minKey, maxKey),
	}
}
