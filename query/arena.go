package query

import (
	"errors"
	"sync"
	"unsafe"

	"treedb.dev/collections"
)

const (
	defaultByteArenaChunkSize  = 64 << 10 // 64 KiB
	maxPooledArenaChunkBytes   = 1 << 20  // 1 MiB retention cap
	defaultValueArenaChunkSize = 4096
)

var (
	byteChunkPool = sync.Pool{
		New: func() any {
			b := make([]byte, 0, defaultByteArenaChunkSize)
			return &b
		},
	}

	valueChunkPool = sync.Pool{
		New: func() any {
			v := make([]Value, 0, defaultValueArenaChunkSize)
			return &v
		},
	}

	scratchPool = sync.Pool{
		New: func() any {
			return &ExecutorScratch{}
		},
	}
)

// ByteArena is a chunked bump allocator for query execution scratch and group keys.
// Chunks up to 1 MiB are pooled via sync.Pool; oversized chunks (> 1 MiB) are
// never returned to the pool so memory returns to the Go runtime promptly.
type ByteArena struct {
	chunks            [][]byte
	pooledFirst       *[]byte
	cur               []byte
	allocatedBytes    int64
	heapReservedBytes int64
	maxBytes          int64
	onReserve         func(delta int64) bool
	onRelease         func(delta int64)
}

// SetBudgetHooks installs optional reserve/release callbacks for charging
// backing-chunk allocations against a shared query memory budget before they
// are allocated and releasing freed capacity on Reset/Release.
// Callers must pass either both callbacks or both nil, and must Release the
// arena (AllocatedBytes() == 0) before installing, replacing, or clearing hooks.
func (a *ByteArena) SetBudgetHooks(onReserve func(delta int64) bool, onRelease func(delta int64)) error {
	if (onReserve == nil) != (onRelease == nil) {
		return errors.New("query: ByteArena.SetBudgetHooks requires both onReserve and onRelease or both nil")
	}
	if a.allocatedBytes != 0 || a.heapReservedBytes != 0 {
		return errors.New("query: ByteArena.SetBudgetHooks cannot change hooks while arena holds allocated chunks")
	}
	a.onReserve = onReserve
	a.onRelease = onRelease
	return nil
}

// NewByteArena creates a ByteArena with an optional hard memory cap (<= 0 means unlimited).
func NewByteArena(maxBytes int64) *ByteArena {
	return &ByteArena{maxBytes: maxBytes}
}

// SetMaxBytes updates the hard memory cap (<= 0 means unlimited).
func (a *ByteArena) SetMaxBytes(maxBytes int64) {
	a.maxBytes = maxBytes
}

// AllocatedBytes returns the total backing and heap-reserved bytes currently held by the arena.
func (a *ByteArena) AllocatedBytes() int64 {
	return a.allocatedBytes + a.heapReservedBytes
}

// UsedBytes returns the total bytes bumped across active chunks.
func (a *ByteArena) UsedBytes() int64 {
	var total int64
	for _, c := range a.chunks {
		total += int64(len(c))
	}
	return total
}

// hasEmptyRetainedChunk reports in O(1) whether Reset() left behind a single
// empty retained chunk with allocated backing storage. Reset retains at most
// one empty chunk and Alloc fills each new chunk before returning.
func (a *ByteArena) hasEmptyRetainedChunk() bool {
	return len(a.chunks) == 1 && len(a.cur) == 0 && a.allocatedBytes > 0
}

// remainingBudgetBytes returns the remaining heap headroom within the arena's
// maxBytes budget after subtracting currently retained arena capacity and
// Go-heap reservations (-1 if unlimited).
func (a *ByteArena) remainingBudgetBytes() int64 {
	if a == nil || a.maxBytes <= 0 {
		return -1
	}
	rem := a.maxBytes - a.allocatedBytes - a.heapReservedBytes
	if rem < 0 {
		return 0
	}
	return rem
}

// reclaimableRemainingBudgetBytes returns the maximum temporary heap
// reservation that reserveHeapBytes can satisfy, including a sole empty
// retained chunk left behind by Reset() that reserveHeapBytes can reclaim.
func (a *ByteArena) reclaimableRemainingBudgetBytes() int64 {
	if a == nil || a.maxBytes <= 0 {
		return -1
	}
	if a.hasEmptyRetainedChunk() {
		rem := a.maxBytes - a.heapReservedBytes
		if rem < 0 {
			return 0
		}
		return rem
	}
	return a.remainingBudgetBytes()
}

// reserveHeapBytes reserves need bytes for a Go-heap allocation (such as
// ARRAY_FILL) against both the arena's local maxBytes cap and any installed
// shared budget hooks (onReserve/onRelease). If Reset() left behind a sole
// empty retained chunk blocking the reservation, that idle chunk is released
// first while chunks with live bytes remain counted. Reserved heap bytes are
// released on Reset() or Release().
func (a *ByteArena) reserveHeapBytes(need int64) bool {
	if a == nil || need <= 0 {
		return true
	}
	if a.maxBytes > 0 && a.allocatedBytes+a.heapReservedBytes+need > a.maxBytes {
		if a.hasEmptyRetainedChunk() && a.heapReservedBytes+need <= a.maxBytes {
			a.releaseChunksOnly()
		} else {
			return false
		}
	}
	if a.onReserve != nil {
		if !a.onReserve(need) {
			if a.hasEmptyRetainedChunk() {
				a.releaseChunksOnly()
				if !a.onReserve(need) {
					return false
				}
			} else {
				return false
			}
		}
	}
	a.heapReservedBytes += need
	return true
}

func (a *ByteArena) releaseHeapBytes(n int64) {
	if a == nil || n <= 0 {
		return
	}
	if n > a.heapReservedBytes {
		n = a.heapReservedBytes
	}
	a.heapReservedBytes -= n
	if a.onRelease != nil && n > 0 {
		a.onRelease(n)
	}
}

// maxContiguousAlloc returns the largest single Alloc(n) that can currently
// succeed within the arena's maxBytes budget (-1 if unlimited).
func (a *ByteArena) maxContiguousAlloc() int64 {
	if a == nil || a.maxBytes <= 0 {
		return -1
	}
	if a.hasEmptyRetainedChunk() {
		rem := a.maxBytes - a.heapReservedBytes
		if rem < 0 {
			return 0
		}
		return rem
	}
	curFree := int64(cap(a.cur) - len(a.cur))
	remBudget := a.maxBytes - a.allocatedBytes - a.heapReservedBytes
	if remBudget > curFree {
		return remBudget
	}
	return curFree
}

func (a *ByteArena) ensureChunk(minCap int) error {
	// If Reset() retained an empty first chunk that is too small for minCap,
	// release it (including its shared-budget charge) before reserving a larger
	// replacement chunk so an empty retained chunk cannot cause spurious OOM.
	if a.hasEmptyRetainedChunk() {
		a.releaseChunksOnly()
	}
	if len(a.chunks) == 0 && minCap <= defaultByteArenaChunkSize {
		if a.maxBytes > 0 && a.heapReservedBytes+int64(defaultByteArenaChunkSize) > a.maxBytes {
			// Allocate an exact smaller chunk if the remaining configured cap is < 64 KiB.
			rem := a.maxBytes - a.heapReservedBytes
			if rem < int64(minCap) {
				return ErrMemoryLimitExceeded
			}
			chunkCap := int(rem)
			if chunkCap > defaultByteArenaChunkSize {
				chunkCap = defaultByteArenaChunkSize
			}
			if a.onReserve != nil {
				if !a.onReserve(int64(chunkCap)) {
					if minCap < chunkCap && a.onReserve(int64(minCap)) {
						chunkCap = minCap
					} else {
						return ErrMemoryLimitExceeded
					}
				}
			}
			buf := make([]byte, 0, chunkCap)
			a.chunks = append(a.chunks, buf)
			a.cur = buf
			a.allocatedBytes += int64(cap(buf))
			return nil
		}
		if a.onReserve != nil {
			if a.onReserve(int64(defaultByteArenaChunkSize)) {
				ptr := byteChunkPool.Get().(*[]byte)
				buf := (*ptr)[:0]
				actual := int64(cap(buf))
				if actual > int64(defaultByteArenaChunkSize) {
					if !a.onReserve(actual - int64(defaultByteArenaChunkSize)) {
						byteChunkPool.Put(ptr)
						buf = make([]byte, 0, defaultByteArenaChunkSize)
						a.chunks = append(a.chunks, buf)
						a.cur = buf
						a.allocatedBytes += int64(cap(buf))
						return nil
					}
				} else if actual < int64(defaultByteArenaChunkSize) && a.onRelease != nil {
					a.onRelease(int64(defaultByteArenaChunkSize) - actual)
				}
				a.pooledFirst = ptr
				a.chunks = append(a.chunks, buf)
				a.cur = buf
				a.allocatedBytes += actual
				return nil
			}
			if minCap < defaultByteArenaChunkSize && a.onReserve(int64(minCap)) {
				buf := make([]byte, 0, minCap)
				a.chunks = append(a.chunks, buf)
				a.cur = buf
				a.allocatedBytes += int64(cap(buf))
				return nil
			}
			return ErrMemoryLimitExceeded
		}
		ptr := byteChunkPool.Get().(*[]byte)
		buf := (*ptr)[:0]
		a.pooledFirst = ptr
		a.chunks = append(a.chunks, buf)
		a.cur = buf
		a.allocatedBytes += int64(cap(buf))
		return nil
	}

	chunkCap := defaultByteArenaChunkSize
	if minCap > chunkCap {
		chunkCap = minCap
	}
	if a.maxBytes > 0 && a.allocatedBytes+a.heapReservedBytes+int64(chunkCap) > a.maxBytes {
		// Try exact fit if within budget.
		if a.allocatedBytes+a.heapReservedBytes+int64(minCap) <= a.maxBytes {
			chunkCap = minCap
		} else {
			return ErrMemoryLimitExceeded
		}
	}
	if a.onReserve != nil {
		if !a.onReserve(int64(chunkCap)) {
			if minCap < chunkCap && a.onReserve(int64(minCap)) {
				chunkCap = minCap
			} else {
				return ErrMemoryLimitExceeded
			}
		}
	}
	buf := make([]byte, 0, chunkCap)
	a.chunks = append(a.chunks, buf)
	a.cur = buf
	a.allocatedBytes += int64(cap(buf))
	return nil
}

// Alloc reserves n bytes from the arena with zero per-call heap allocations
// when space remains in the active chunk.
func (a *ByteArena) Alloc(n int) ([]byte, error) {
	if n <= 0 {
		return nil, nil
	}
	if len(a.cur)+n > cap(a.cur) {
		if err := a.ensureChunk(n); err != nil {
			return nil, err
		}
	}
	start := len(a.cur)
	end := start + n
	a.cur = a.cur[:end]
	a.chunks[len(a.chunks)-1] = a.cur
	return a.cur[start:end:end], nil
}

// CopyBytes copies b into the arena and returns the arena-backed slice.
func (a *ByteArena) CopyBytes(b []byte) ([]byte, error) {
	if len(b) == 0 {
		return nil, nil
	}
	dst, err := a.Alloc(len(b))
	if err != nil {
		return nil, err
	}
	copy(dst, b)
	return dst, nil
}

// CopyString copies s into the arena and returns the arena-backed byte slice.
func (a *ByteArena) CopyString(s string) ([]byte, error) {
	if len(s) == 0 {
		return nil, nil
	}
	dst, err := a.Alloc(len(s))
	if err != nil {
		return nil, err
	}
	copy(dst, s)
	return dst, nil
}

// Reset clears the arena for reuse while retaining only the first chunk if its
// capacity is within maxPooledArenaChunkBytes (<= 1 MiB), and releases any
// Go-heap reservations accrued during the previous row evaluation.
func (a *ByteArena) Reset() {
	oldAlloc := a.allocatedBytes
	oldHeap := a.heapReservedBytes
	a.heapReservedBytes = 0
	if len(a.chunks) == 0 {
		a.cur = nil
		a.allocatedBytes = 0
		if totalFreed := oldAlloc + oldHeap; totalFreed > 0 && a.onRelease != nil {
			a.onRelease(totalFreed)
		}
		return
	}
	first := a.chunks[0]
	for i := 1; i < len(a.chunks); i++ {
		a.chunks[i] = nil
	}
	if cap(first) <= maxPooledArenaChunkBytes {
		first = first[:0]
		a.chunks = a.chunks[:1]
		a.chunks[0] = first
		a.cur = first
		a.allocatedBytes = int64(cap(first))
	} else {
		a.chunks[0] = nil
		a.chunks = a.chunks[:0]
		a.cur = nil
		a.allocatedBytes = 0
		a.pooledFirst = nil
	}
	if freed := (oldAlloc - a.allocatedBytes) + oldHeap; freed > 0 && a.onRelease != nil {
		a.onRelease(freed)
	}
}

func (a *ByteArena) releaseChunksOnly() {
	oldAlloc := a.allocatedBytes
	if a.pooledFirst != nil {
		buf := *a.pooledFirst
		if cap(buf) > 0 && cap(buf) <= maxPooledArenaChunkBytes {
			*a.pooledFirst = buf[:0]
			byteChunkPool.Put(a.pooledFirst)
		}
		a.pooledFirst = nil
	}
	for i := range a.chunks {
		a.chunks[i] = nil
	}
	a.chunks = a.chunks[:0]
	a.cur = nil
	a.allocatedBytes = 0
	if oldAlloc > 0 && a.onRelease != nil {
		a.onRelease(oldAlloc)
	}
}

// Release returns the initial pooled chunk (if <= 1 MiB) to sync.Pool and
// drops all oversized or secondary chunks as well as any Go-heap reservations.
func (a *ByteArena) Release() {
	a.releaseChunksOnly()
	if oldHeap := a.heapReservedBytes; oldHeap > 0 {
		a.heapReservedBytes = 0
		if a.onRelease != nil {
			a.onRelease(oldHeap)
		}
	}
}

const valueElemSize = int64(unsafe.Sizeof(Value{}))

// ValueArena is a chunked bump allocator for []Value slabs (group keys, arrays, objects).
type ValueArena struct {
	chunks         [][]Value
	pooledFirst    *[]Value
	cur            []Value
	allocatedBytes int64
	maxBytes       int64
}

// NewValueArena creates a ValueArena with an optional hard memory cap in bytes.
func NewValueArena(maxBytes int64) *ValueArena {
	return &ValueArena{maxBytes: maxBytes}
}

// SetMaxBytes updates the hard memory cap in bytes (<= 0 means unlimited).
func (a *ValueArena) SetMaxBytes(maxBytes int64) {
	a.maxBytes = maxBytes
}

// AllocatedBytes returns the backing bytes currently held by the arena.
func (a *ValueArena) AllocatedBytes() int64 {
	return a.allocatedBytes
}

func (a *ValueArena) ensureChunk(minElems int) error {
	if len(a.chunks) == 0 && minElems <= defaultValueArenaChunkSize {
		defaultBytes := int64(defaultValueArenaChunkSize) * valueElemSize
		if a.maxBytes > 0 && defaultBytes > a.maxBytes {
			maxElems := int(a.maxBytes / valueElemSize)
			if maxElems < minElems {
				return ErrMemoryLimitExceeded
			}
			buf := make([]Value, 0, maxElems)
			a.chunks = append(a.chunks, buf)
			a.cur = buf
			a.allocatedBytes += int64(cap(buf)) * valueElemSize
			return nil
		}
		ptr := valueChunkPool.Get().(*[]Value)
		buf := (*ptr)[:0]
		a.pooledFirst = ptr
		a.chunks = append(a.chunks, buf)
		a.cur = buf
		a.allocatedBytes += int64(cap(buf)) * valueElemSize
		return nil
	}

	chunkElems := defaultValueArenaChunkSize
	if minElems > chunkElems {
		chunkElems = minElems
	}
	chunkBytes := int64(chunkElems) * valueElemSize
	if a.maxBytes > 0 && a.allocatedBytes+chunkBytes > a.maxBytes {
		minBytes := int64(minElems) * valueElemSize
		if a.allocatedBytes+minBytes <= a.maxBytes {
			chunkElems = minElems
			chunkBytes = minBytes
		} else {
			return ErrMemoryLimitExceeded
		}
	}
	buf := make([]Value, 0, chunkElems)
	a.chunks = append(a.chunks, buf)
	a.cur = buf
	a.allocatedBytes += chunkBytes
	return nil
}

// Alloc reserves a slice of n Values from the arena.
func (a *ValueArena) Alloc(n int) ([]Value, error) {
	if n <= 0 {
		return nil, nil
	}
	if len(a.cur)+n > cap(a.cur) {
		if err := a.ensureChunk(n); err != nil {
			return nil, err
		}
	}
	start := len(a.cur)
	end := start + n
	a.cur = a.cur[:end]
	a.chunks[len(a.chunks)-1] = a.cur
	out := a.cur[start:end:end]
	clear(out)
	return out, nil
}

// Reset clears the arena for reuse while retaining only the first chunk if
// its byte footprint is within maxPooledArenaChunkBytes (<= 1 MiB).
func (a *ValueArena) Reset() {
	if len(a.chunks) == 0 {
		a.cur = nil
		a.allocatedBytes = 0
		return
	}
	first := a.chunks[0]
	for i := 1; i < len(a.chunks); i++ {
		clear(a.chunks[i])
		a.chunks[i] = nil
	}
	if int64(cap(first))*valueElemSize <= maxPooledArenaChunkBytes {
		clear(first)
		first = first[:0]
		a.chunks = a.chunks[:1]
		a.chunks[0] = first
		a.cur = first
		a.allocatedBytes = int64(cap(first)) * valueElemSize
	} else {
		clear(first)
		a.chunks = a.chunks[:0]
		a.cur = nil
		a.allocatedBytes = 0
		a.pooledFirst = nil
	}
}

// Release returns the initial pooled chunk (if <= 1 MiB) to sync.Pool.
func (a *ValueArena) Release() {
	if a.pooledFirst != nil {
		buf := *a.pooledFirst
		clear(buf)
		if int64(cap(buf))*valueElemSize > 0 && int64(cap(buf))*valueElemSize <= maxPooledArenaChunkBytes {
			*a.pooledFirst = buf[:0]
			valueChunkPool.Put(a.pooledFirst)
		}
		a.pooledFirst = nil
	}
	for i := range a.chunks {
		clear(a.chunks[i])
		a.chunks[i] = nil
	}
	a.chunks = a.chunks[:0]
	a.cur = nil
	a.allocatedBytes = 0
}

// ExecutorScratch holds pooled per-worker scratch buffers and arenas used
// during query execution.
type ExecutorScratch struct {
	Bytes     ByteArena
	Values    ValueArena
	RowArena  ByteArena
	Projected []collections.ProjectedScalar
	Tuple     []Value
	GroupKeys []Value
	JSONBuf   []byte
	DocBuf    []byte
}

// AcquireExecutorScratch obtains a pooled ExecutorScratch configured with maxMemBytes.
func AcquireExecutorScratch(maxMemBytes int64) *ExecutorScratch {
	s := scratchPool.Get().(*ExecutorScratch)
	s.Bytes.SetMaxBytes(maxMemBytes)
	s.Values.SetMaxBytes(maxMemBytes)
	s.RowArena.SetMaxBytes(maxMemBytes)
	return s
}

// Reset clears per-row scratch while keeping bounded pooled backing storage.
func (s *ExecutorScratch) Reset() {
	s.Bytes.Reset()
	s.Values.Reset()
	s.RowArena.Reset()
	clear(s.Projected)
	s.Projected = s.Projected[:0]
	clear(s.Tuple)
	s.Tuple = s.Tuple[:0]
	clear(s.GroupKeys)
	s.GroupKeys = s.GroupKeys[:0]
	if cap(s.JSONBuf) > maxPooledArenaChunkBytes {
		s.JSONBuf = nil
	} else {
		s.JSONBuf = s.JSONBuf[:0]
	}
	if cap(s.DocBuf) > maxPooledArenaChunkBytes {
		s.DocBuf = nil
	} else {
		s.DocBuf = s.DocBuf[:0]
	}
}

// Release returns all pooled chunks and the ExecutorScratch itself to sync.Pool.
func (s *ExecutorScratch) Release() {
	if s == nil {
		return
	}
	s.Bytes.Release()
	_ = s.Bytes.SetBudgetHooks(nil, nil)
	s.Values.Release()
	s.RowArena.Release()
	_ = s.RowArena.SetBudgetHooks(nil, nil)
	if cap(s.Projected) > 4096 {
		s.Projected = nil
	} else {
		clear(s.Projected)
		s.Projected = s.Projected[:0]
	}
	if cap(s.Tuple) > 4096 {
		s.Tuple = nil
	} else {
		clear(s.Tuple)
		s.Tuple = s.Tuple[:0]
	}
	if cap(s.GroupKeys) > 1024 {
		s.GroupKeys = nil
	} else {
		clear(s.GroupKeys)
		s.GroupKeys = s.GroupKeys[:0]
	}
	if cap(s.JSONBuf) > maxPooledArenaChunkBytes {
		s.JSONBuf = nil
	} else {
		s.JSONBuf = s.JSONBuf[:0]
	}
	if cap(s.DocBuf) > maxPooledArenaChunkBytes {
		s.DocBuf = nil
	} else {
		s.DocBuf = s.DocBuf[:0]
	}
	scratchPool.Put(s)
}

// EnsureTuple ensures s.Projected and s.Tuple have length n.
func (s *ExecutorScratch) EnsureTuple(n int) {
	if cap(s.Projected) < n {
		s.Projected = make([]collections.ProjectedScalar, n)
	} else {
		s.Projected = s.Projected[:n]
	}
	if cap(s.Tuple) < n {
		s.Tuple = make([]Value, n)
	} else {
		s.Tuple = s.Tuple[:n]
	}
}
