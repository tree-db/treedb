package ordinalset

import (
	"strconv"
	"sync"

	"github.com/jpg/goaring"
)

const (
	// maxSmallSorted is the cardinality ceiling for the inline sorted-slice
	// representation (Guardrail 3: avoids *goaring.Bitmap overhead below the
	// container crossover).
	maxSmallSorted = 64

	// maxPooledBitmapBytes caps retained *goaring.Bitmap allocations in
	// ordinalset's private pool (Guardrail 2). Any bitmap whose MemSize()
	// exceeds 4 MiB is dropped to GC instead of pooled.
	maxPooledBitmapBytes = 4 << 20

	// maxPooledBuilderItems bounds conservative input cardinality retained by
	// pooled *goaring.Builder scratch/free-lists so dense inputs compressed into
	// small run containers cannot pin > 4 MiB of builder scratch in the pool.
	maxPooledBuilderItems = 256 << 10

	// maxTotalMaterializedBytes caps aggregate retained bitmap bytes across a
	// multi-epoch FromRange / materializeAll / Builder.AddRange operation so
	// 4,096 near-full epochs (~4.8 GiB) fail closed before allocating.
	maxTotalMaterializedBytes = 256 << 20

	// maxSingleBitmapBytes is the 32-bit safety ceiling matching goaring's
	// internal uint32 offset limit (512 MiB, Guardrail 4).
	maxSingleBitmapBytes = 512 << 20

	// estBytesPerContainer is a conservative byte estimate per 65,536-ordinal
	// container (index entry + shape + minimum run payload).
	estBytesPerContainer = 20

	// estBuilderBytesPerContainer conservatively charges mutable goaring.Builder
	// scratch (24B part record + lookup page + run payload) separately from
	// finished bitmap size.
	estBuilderBytesPerContainer = 48

	// estBuilderBytesPerLookupPage charges each newly touched 256-container
	// lookup page (1 KiB) allocated by goaring.Builder for sparse ordinals.
	estBuilderBytesPerLookupPage = 1024

	// estBuilderBytesPerPoint conservatively charges mutable builder scratch
	// growth per promoted Add call.
	estBuilderBytesPerPoint = 8

	// estBuilderBytesPerRangeCall conservatively charges run-payload/slice growth
	// when an AddRange call touches already-charged container IDs.
	estBuilderBytesPerRangeCall = 64

	// maxBuilderScratchBytes caps cumulative mutable builder scratch estimated
	// across AddRange calls on a single Builder.
	maxBuilderScratchBytes = 256 << 20

	// estUnion32BitGrowthFactor conservatively bounds goaring memory.grow
	// doubling during pairwise bitmap union on 32-bit hosts.
	estUnion32BitGrowthFactor = 2

	// estDecoded32BitGrowthFactor conservatively bounds goaring memory.grow
	// doubling + container expansion when preflighting Decode on 32-bit hosts.
	estDecoded32BitGrowthFactor = 4

	// maxSorted32BitInputLen conservatively bounds pre-growth allocation on
	// 32-bit hosts before calling goaring.Builder.AddMany.
	maxSorted32BitInputLen = maxSingleBitmapBytes / 8

	// maxEpochsDefault caps the number of distinct 2^32-ordinal epochs inside
	// a single Set (Guardrail 5: 4,096 epochs spans ~17.5 trillion ordinals and
	// fails closed on high-entropy/hashed uint64 inputs).
	maxEpochsDefault = 4096

	// maxPooledEpochsCap caps the retained backing slice capacity of
	// Set.epochs when returned to setPool.
	maxPooledEpochsCap = 16

	// is32BitPlatform is a compile-time constant used to guard 32-bit
	// allocation growth paths.
	is32BitPlatform = strconv.IntSize == 32
)

// emptyBitmap is an immutable, zero-value goaring.Bitmap used strictly as a
// read-only operand for direct clone/reset calls so goaring's unbounded global
// scratch sync.Pool is never touched (Guardrail 2).
var emptyBitmap goaring.Bitmap

var (
	setPool = sync.Pool{
		New: func() any { return new(Set) },
	}
	bitmapPool = sync.Pool{
		New: func() any { return new(goaring.Bitmap) },
	}
	builderPool = sync.Pool{
		New: func() any { return new(goaring.Builder) },
	}
)

// AcquireSet returns a cleared *Set from ordinalset's private pool.
// Callers should return it with ReleaseSet when finished.
func AcquireSet() *Set {
	s := setPool.Get().(*Set)
	s.resetEmptyNoPool()
	return s
}

// ReleaseSet returns s and its eligible backing bitmaps (MemSize <= 4 MiB) to
// ordinalset's private pool. Oversized bitmaps (> 4 MiB) are dropped for GC.
// Calling ReleaseSet(nil) is a no-op.
func ReleaseSet(s *Set) {
	if s == nil {
		return
	}
	s.releaseBitmaps()
	s.kind = KindEmpty
	s.universe = 0
	s.count = 0
	if cap(s.small) > maxSmallSorted {
		s.small = nil
	} else {
		s.small = s.small[:0]
	}
	if cap(s.epochs) > maxPooledEpochsCap {
		s.epochs = nil
	} else {
		clear(s.epochs)
		s.epochs = s.epochs[:0]
	}
	setPool.Put(s)
}

func acquireBitmap() *goaring.Bitmap {
	return bitmapPool.Get().(*goaring.Bitmap)
}

func shouldDropBitmap(memSize int) bool {
	return memSize < 0 || memSize > maxPooledBitmapBytes
}

func releaseBitmap(bm *goaring.Bitmap) {
	if bm == nil {
		return
	}
	if shouldDropBitmap(bm.MemSize()) {
		return
	}
	// Reset via direct non-aliasing Or into bm with immutable empty operands.
	// Because bm != &emptyBitmap, goaring takes begin(bm, true) and bypasses
	// its global scratch pool.
	goaring.Or(bm, &emptyBitmap, &emptyBitmap)
	bitmapPool.Put(bm)
}

func acquireBuilder() *goaring.Builder {
	b := builderPool.Get().(*goaring.Builder)
	b.Reset()
	return b
}

func shouldDropBuilder(builtMemBytes int, addedItems uint64, oversize bool) bool {
	return oversize || addedItems > maxPooledBuilderItems || shouldDropBitmap(builtMemBytes)
}

func releaseBuilder(b *goaring.Builder, builtMemBytes int, addedItems uint64, oversize bool) {
	if b == nil {
		return
	}
	if shouldDropBuilder(builtMemBytes, addedItems, oversize) {
		return
	}
	b.Reset()
	builderPool.Put(b)
}

func estimateRangeEpochBytes(eLo, eHiExcl uint64) uint64 {
	if eLo >= eHiExcl {
		return 0
	}
	endIncl := eHiExcl - 1
	containers := (endIncl >> 16) - (eLo >> 16) + 1
	return containers * estBytesPerContainer
}

func estimateRangeTotalBytes(lo, hiExcl uint64) uint64 {
	if lo >= hiExcl {
		return 0
	}
	endIncl := hiExcl - 1
	startHi := uint32(lo >> 32)
	endHi := uint32(endIncl >> 32)
	var total uint64
	for hi := startHi; ; hi++ {
		var eLo, eHi uint64
		if hi == startHi {
			eLo = uint64(uint32(lo))
		}
		if hi == endHi {
			eHi = uint64(uint32(endIncl)) + 1
		} else {
			eHi = uint64(1) << 32
		}
		est := estimateRangeEpochBytes(eLo, eHi)
		if est > maxTotalMaterializedBytes || total > maxTotalMaterializedBytes-est {
			return maxTotalMaterializedBytes + 1
		}
		total += est
		if hi == endHi {
			break
		}
	}
	return total
}

func checkSortedInputLimit(is32Bit bool, n int) error {
	if is32Bit && uint64(n) > maxSorted32BitInputLen {
		return ErrOrdinalSetMemoryLimit
	}
	return nil
}

func maxEncodedBitmapBytes(is32Bit bool) uint64 {
	if is32Bit {
		return maxSingleBitmapBytes / estDecoded32BitGrowthFactor
	}
	return 0xffffffff // math.MaxUint32
}

func checkEncodedSizeLimit(is32Bit bool, encodedLen uint64) error {
	if encodedLen == 0 {
		return ErrCorruptOrdinalSet
	}
	if encodedLen > maxEncodedBitmapBytes(is32Bit) {
		return ErrOrdinalSetMemoryLimit
	}
	return nil
}

func checkEncodedDecodeLimit(is32Bit bool, encodedLen int) error {
	if encodedLen <= 0 {
		return ErrCorruptOrdinalSet
	}
	return checkEncodedSizeLimit(is32Bit, uint64(encodedLen))
}

func checkBitmapMemLimit(bm *goaring.Bitmap) error {
	if bm == nil {
		return nil
	}
	memSize := bm.MemSize()
	if memSize < 0 || uint64(memSize) > maxTotalMaterializedBytes {
		return ErrOrdinalSetMemoryLimit
	}
	return checkBitmapBytesLimit(is32BitPlatform, memSize)
}

func checkEpochMemAccum(total uint64, bm *goaring.Bitmap) (uint64, error) {
	if bm == nil {
		return total, nil
	}
	if err := checkBitmapMemLimit(bm); err != nil {
		return total, err
	}
	ms := uint64(bm.MemSize())
	if ms > maxTotalMaterializedBytes-total {
		return total, ErrOrdinalSetMemoryLimit
	}
	return total + ms, nil
}

func checkBitmapBytesLimit(is32Bit bool, memSize int) error {
	if is32Bit && (memSize < 0 || memSize > maxSingleBitmapBytes) {
		return ErrOrdinalSetMemoryLimit
	}
	return nil
}

func checkEstimated32BitBytes(is32Bit bool, estBytes uint64) error {
	if is32Bit && estBytes > maxSingleBitmapBytes {
		return ErrOrdinalSetMemoryLimit
	}
	return nil
}

// check32BitUnionBudget conservatively bounds goaring's allocation growth
// before executing a pairwise goaring.Or on 32-bit hosts.
func check32BitUnionBudget(is32Bit bool, a, b *goaring.Bitmap) error {
	if !is32Bit {
		return nil
	}
	var sum uint64
	if a != nil {
		if m := a.MemSize(); m < 0 {
			return ErrOrdinalSetMemoryLimit
		} else {
			sum += uint64(m)
		}
	}
	if b != nil {
		if m := b.MemSize(); m < 0 {
			return ErrOrdinalSetMemoryLimit
		} else if uint64(m) > maxSingleBitmapBytes || sum > maxSingleBitmapBytes-uint64(m) {
			return ErrOrdinalSetMemoryLimit
		} else {
			sum += uint64(m)
		}
	}
	if sum > maxSingleBitmapBytes/estUnion32BitGrowthFactor {
		return ErrOrdinalSetMemoryLimit
	}
	return nil
}
