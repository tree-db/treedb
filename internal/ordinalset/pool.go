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

	// maxSingleBitmapBytes is the 32-bit safety ceiling matching goaring's
	// internal uint32 offset limit (512 MiB, Guardrail 4).
	maxSingleBitmapBytes = 512 << 20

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

func releaseBuilder(b *goaring.Builder, builtMemBytes int) {
	if b == nil {
		return
	}
	if shouldDropBitmap(builtMemBytes) {
		return
	}
	b.Reset()
	builderPool.Put(b)
}

func checkBitmapMemLimit(bm *goaring.Bitmap) error {
	if bm == nil {
		return nil
	}
	return checkBitmapBytesLimit(is32BitPlatform, bm.MemSize())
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
