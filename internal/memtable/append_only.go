package memtable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math/bits"
	"sort"
	"sync"
	"sync/atomic"
	"unsafe"

	"golang.org/x/sys/cpu"

	batchpkg "treedb.dev/engine/batch"
	"treedb.dev/engine/page"
	"treedb.dev/internal/iterator"
	"treedb.dev/internal/node"
)

const (
	// Size accounting uses key+value/pointer payload bytes, not the in-memory
	// appendOnlyEntry struct footprint. A lower estimate reduces growth/copy
	// churn for pointer-heavy write paths.
	appendOnlyEstimatedBytesPerEntryPointer = 24
	appendOnlyInlineKeyLen                  = 8
	// Pool size-class boundaries. Min/Max initial entries are derived from
	// these shifts so the three constants can't drift out of sync.
	appendOnlyEntryPoolMinShift      = 7
	appendOnlyEntryPoolMaxShift      = 20
	appendOnlyEntryPoolClassCount    = appendOnlyEntryPoolMaxShift - appendOnlyEntryPoolMinShift + 1
	appendOnlyEntryPoolMaxCap        = 1 << appendOnlyEntryPoolMaxShift // 1 << 20
	appendOnlyEntryPoolRetainMaxCap  = 1 << 17
	appendOnlyMinInitialEntries      = 1 << appendOnlyEntryPoolMinShift // 128
	appendOnlyMaxInitialEntries      = 1 << appendOnlyEntryPoolMaxShift // 1 << 20
	appendOnlyIteratorPoolMaxCap     = 1 << 20
	appendOnlyIteratorPtrPoolMaxCap  = 1 << 20
	appendOnlyReusableKeyMaxCap      = 1 << 10
	appendOnlyKeyArenaDefaultChunk   = 2 << 10
	appendOnlyKeyArenaMaxChunk       = 64 << 10
	appendOnlyKeyArenaPoolMinShift   = 12 // 4 KiB
	appendOnlyKeyArenaPoolMaxShift   = 16 // 64 KiB
	appendOnlyKeyArenaPoolClassCount = appendOnlyKeyArenaPoolMaxShift - appendOnlyKeyArenaPoolMinShift + 1
	appendOnlyKeyArenaRetainChunks   = 32
	appendOnlyKeyArenaRetainMaxCap   = 1 << 20
	appendOnlyValueArenaMinShift     = 12
	appendOnlyValueArenaMaxShift     = 20
	appendOnlyValueArenaClassCount   = appendOnlyValueArenaMaxShift - appendOnlyValueArenaMinShift + 1
	appendOnlyValueArenaDefaultChunk = 32 << 10
	appendOnlyValueArenaPoolMaxCap   = 1 << appendOnlyValueArenaMaxShift
	appendOnlyValueArenaRetainMaxCap = 4 << 20
	appendOnlyValueArenaRetainChunks = 128
	appendOnlySortedRunMaxCount      = 256
	// AppendOnlyLazyLatestMaxDirtyEntries bounds how many unordered entries can
	// remain unindexed on a write-only lazy table before an incremental batch
	// flush advances latestIndexedCount. Keeping the unindexed suffix bounded
	// ensures neither Freeze() nor the first synchronous point read after a
	// multi-generation write burst can trigger an unbounded full-table rebuild.
	AppendOnlyLazyLatestMaxDirtyEntries = 4 << 10
	// When random writes break append-only ordering, the table falls back to a
	// latest-key map. Pre-size that map from the table's steady-state entry hint
	// (bounded above) so hot random-write ingestion does not repeatedly grow maps
	// from tiny capacity after the sorted-run fast path is exhausted.
	appendOnlyLatestIndexMaxReserve     = 8 << 10
	appendOnlyReuseOversizeFactor       = 4
	appendOnlyResetDropThresholdEntries = 1 << 15
	appendOnlyAggressiveGrowCutoff      = appendOnlyResetDropThresholdEntries * 2
	// Reserve calls usually know the near-term write batch size. Keep amortized
	// headroom so append-heavy commit paths do not repeatedly grow and copy the
	// entry slice while filling a large mutable memtable.
	appendOnlyReserveHeadroomDivisor = 1

	// keyLoc bit layout (uint32):
	//   bit 31:     1 = external slice in AppendOnly.extKeys, 0 = AppendOnly.keyArena.chunks
	//   bits 0..30: chunk or external slice index
	appendOnlyKeyLocExtBit  = uint32(1 << 31)
	appendOnlyKeyLocIdxMask = appendOnlyKeyLocExtBit - 1

	// valLoc bit layout (uint32):
	//   bits 24..31: entry flags byte (node.FlagInline / FlagTombstone / FlagPointer)
	//   bit 23:      1 = external slice in AppendOnly.extVals
	//   bit 22:      1 = borrowed external chunk slice in AppendOnly.borrowedValChunks
	//   bits 0..21:  chunk or external slice index (up to 4,194,303)
	appendOnlyValLocFlagsShift       = 24
	appendOnlyValLocExtBit           = uint32(1 << 23)
	appendOnlyValLocBorrowedChunkBit = uint32(1 << 22)
	appendOnlyValLocIdxMask          = appendOnlyValLocBorrowedChunkBit - 1

	// Bounded GC-surviving strong freelists fronting appendOnlyKeyArenaPools and
	// appendOnlyValueArenaPoolPtrs. Total strong retention across both pools is
	// capped at 16 MiB and drained to 0 on quiescent/pressure/close hooks.
	appendOnlyArenaStrongPoolMaxBytes      = uint64(16 << 20)
	appendOnlyKeyArenaStrongPoolMaxBytes   = uint64(8 << 20)
	appendOnlyValueArenaStrongPoolMaxBytes = uint64(12 << 20)
	// Bounded GC-surviving strong freelist fronting appendOnlySortItemPool and
	// appendOnlySortItem64Pool. 16 MiB covers 8 parallel flush workers holding
	// 2 simultaneous 32768-item slices; drained to 0 on quiescent/pressure hooks.
	appendOnlySortItemStrongPoolMaxBytes = uint64(16 << 20)
)

var appendOnlyEmptyKey = []byte{}

var appendOnlyEntryPoolRetainBudgetBytes = uint64(256 << 20)
var appendOnlyValueArenaPoolRetainBudgetBytes = uint64(64 << 20)

// Serializes package-pool replacement and retained entry backing accounting.
// Entry slices are held in bounded strong bins because sync.Pool can discard
// warm buffers at GC boundaries, which makes durable write-profile reuse
// unreliable.
var appendOnlyEntryPoolMu sync.Mutex
var appendOnlyEntryPoolPtrs [appendOnlyEntryPoolClassCount]atomic.Pointer[sync.Pool]
var appendOnlyEntryPoolBins [appendOnlyEntryPoolClassCount][][]appendOnlyEntry
var appendOnlyEntryPoolRetainedBytes atomic.Uint64
var appendOnlyEntryPoolRetainedBytesMax atomic.Uint64
var appendOnlyEntryPoolGetTotal atomic.Uint64
var appendOnlyEntryPoolPutTotal atomic.Uint64
var appendOnlyEntryPoolDropTotal atomic.Uint64
var appendOnlyEntryPoolDropBytesTotal atomic.Uint64
var appendOnlyEntryPoolAdmissionDropTotal atomic.Uint64
var appendOnlyEntryPoolAdmissionDropBytesTotal atomic.Uint64
var appendOnlyEntryReserveCallsTotal atomic.Uint64
var appendOnlyEntryReserveEntriesTotal atomic.Uint64
var appendOnlyEntryReserveGrowCallsTotal atomic.Uint64
var appendOnlyEntryReserveGrowBytesTotal atomic.Uint64
var appendOnlyEntryReserveSkippedGrowthAllocsTotal atomic.Uint64
var appendOnlyEntryReserveSkippedGrowthBytesTotal atomic.Uint64
var appendOnlyValueArenaPoolPtrs [appendOnlyValueArenaClassCount]atomic.Pointer[sync.Pool]
var appendOnlyArenaStrongMu sync.Mutex
var appendOnlyKeyArenaStrongBins [appendOnlyKeyArenaPoolClassCount][][]byte
var appendOnlyKeyArenaStrongBytes atomic.Uint64
var appendOnlyValueArenaStrongBins [appendOnlyValueArenaClassCount][][]byte
var appendOnlyValueArenaStrongBytes atomic.Uint64
var appendOnlyValueArenaPoolRetainedBytes atomic.Uint64
var appendOnlyValueArenaPoolRetainedBytesMax atomic.Uint64
var appendOnlyValueArenaPoolGetTotal atomic.Uint64
var appendOnlyValueArenaPoolPutTotal atomic.Uint64
var appendOnlyValueArenaPoolDropTotal atomic.Uint64
var appendOnlyValueArenaPoolDropBytesTotal atomic.Uint64
var appendOnlyValueArenaPoolAdmissionDropTotal atomic.Uint64
var appendOnlyValueArenaPoolAdmissionDropBytesTotal atomic.Uint64
var appendOnlyIteratorPool sync.Pool
var appendOnlyIteratorPtrPool sync.Pool
var appendOnlySortItemPool sync.Pool
var appendOnlySortItemStrongMu sync.Mutex
var appendOnlySortItemStrong []*[]appendOnlySortItem
var appendOnlySortItem64Strong []*[]appendOnlySortItem64
var appendOnlySortItemStrongBytes atomic.Uint64

type appendOnlySortItem struct {
	key []byte
	idx int
}

const (
	appendOnlySortItemSize   = uint64(unsafe.Sizeof(appendOnlySortItem{}))
	appendOnlySortItem64Size = uint64(unsafe.Sizeof(appendOnlySortItem64{}))
)

// appendOnlySortItemAllocCap rounds poolable sort-item capacities up to a
// power-of-two size class (min 256, max appendOnlyResetDropThresholdEntries)
// so memtables with slightly varying entry counts reuse the same pooled slices
// instead of missing the freelist on exact-capacity differences.
func appendOnlySortItemAllocCap(capacity int) int {
	if capacity <= 0 || capacity > appendOnlyResetDropThresholdEntries {
		return capacity
	}
	if capacity < 256 {
		return 256
	}
	pow2 := 1 << bits.Len(uint(capacity-1))
	if pow2 > appendOnlyResetDropThresholdEntries {
		return appendOnlyResetDropThresholdEntries
	}
	return pow2
}

func getAppendOnlySortItems(capacity int) (*[]appendOnlySortItem, []appendOnlySortItem) {
	if capacity <= 0 {
		return nil, nil
	}
	if capacity <= appendOnlyResetDropThresholdEntries {
		maxReuse := appendOnlyMaxReuseEntries(capacity)
		if appendOnlySortItemStrongBytes.Load() > 0 {
			appendOnlySortItemStrongMu.Lock()
			best := -1
			bestCap := 0
			for i := len(appendOnlySortItemStrong) - 1; i >= 0; i-- {
				c := cap(*appendOnlySortItemStrong[i])
				if c < capacity || c > maxReuse {
					continue
				}
				if best < 0 || c < bestCap {
					best = i
					bestCap = c
					if c == capacity {
						break
					}
				}
			}
			if best >= 0 {
				p := appendOnlySortItemStrong[best]
				last := len(appendOnlySortItemStrong) - 1
				appendOnlySortItemStrong[best] = appendOnlySortItemStrong[last]
				appendOnlySortItemStrong[last] = nil
				appendOnlySortItemStrong = appendOnlySortItemStrong[:last]
				sz := uint64(cap(*p)) * appendOnlySortItemSize
				if cur := appendOnlySortItemStrongBytes.Load(); cur >= sz {
					appendOnlySortItemStrongBytes.Store(cur - sz)
				} else {
					appendOnlySortItemStrongBytes.Store(0)
				}
				appendOnlySortItemStrongMu.Unlock()
				return p, (*p)[:0]
			}
			appendOnlySortItemStrongMu.Unlock()
		}
		if v := appendOnlySortItemPool.Get(); v != nil {
			if p, ok := v.(*[]appendOnlySortItem); ok && p != nil {
				items := *p
				if cap(items) >= capacity && cap(items) <= maxReuse {
					return p, items[:0]
				}
			}
		}
	}
	items := make([]appendOnlySortItem, 0, appendOnlySortItemAllocCap(capacity))
	return &items, items
}

func putAppendOnlySortItems(p *[]appendOnlySortItem, items []appendOnlySortItem) {
	if p == nil || cap(items) == 0 || cap(items) > appendOnlyResetDropThresholdEntries {
		return
	}
	// Clear key slice headers so neither the strong freelist nor sync.Pool
	// ever pins external memtable key arenas across flushes.
	clear(items)
	*p = items[:0]
	sz := uint64(cap(items)) * appendOnlySortItemSize
	if sz > 0 && sz <= appendOnlySortItemStrongPoolMaxBytes {
		appendOnlySortItemStrongMu.Lock()
		cur := appendOnlySortItemStrongBytes.Load()
		if cur+sz <= appendOnlySortItemStrongPoolMaxBytes {
			appendOnlySortItemStrong = append(appendOnlySortItemStrong, p)
			appendOnlySortItemStrongBytes.Store(cur + sz)
			appendOnlySortItemStrongMu.Unlock()
			return
		}
		appendOnlySortItemStrongMu.Unlock()
	}
	appendOnlySortItemPool.Put(p)
}

// AppendOnlySortItemStrongRetainedBytes returns total bytes currently held in
// the bounded GC-surviving sort-item strong freelist.
func AppendOnlySortItemStrongRetainedBytes() uint64 {
	return appendOnlySortItemStrongBytes.Load()
}

// ReleaseQuiescentAppendOnlySortItemPools trims the bounded strong sort-item
// freelist down to at most maxBytes.
func ReleaseQuiescentAppendOnlySortItemPools(maxBytes uint64) uint64 {
	if appendOnlySortItemStrongBytes.Load() <= maxBytes {
		return 0
	}
	appendOnlySortItemStrongMu.Lock()
	defer appendOnlySortItemStrongMu.Unlock()
	var dropped uint64
	if maxBytes == 0 {
		for i, p := range appendOnlySortItemStrong {
			if p != nil {
				dropped += uint64(cap(*p)) * appendOnlySortItemSize
			}
			appendOnlySortItemStrong[i] = nil
		}
		appendOnlySortItemStrong = nil
		for i, p := range appendOnlySortItem64Strong {
			if p != nil {
				dropped += uint64(cap(*p)) * appendOnlySortItem64Size
			}
			appendOnlySortItem64Strong[i] = nil
		}
		appendOnlySortItem64Strong = nil
		appendOnlySortItemStrongBytes.Store(0)
		return dropped
	}
	cur := appendOnlySortItemStrongBytes.Load()
	for len(appendOnlySortItemStrong) > 0 && cur > maxBytes {
		last := len(appendOnlySortItemStrong) - 1
		p := appendOnlySortItemStrong[last]
		appendOnlySortItemStrong[last] = nil
		appendOnlySortItemStrong = appendOnlySortItemStrong[:last]
		if p != nil {
			sz := uint64(cap(*p)) * appendOnlySortItemSize
			if cur >= sz {
				cur -= sz
			} else {
				cur = 0
			}
			dropped += sz
		}
	}
	if len(appendOnlySortItemStrong) == 0 {
		appendOnlySortItemStrong = nil
	}
	for len(appendOnlySortItem64Strong) > 0 && cur > maxBytes {
		last := len(appendOnlySortItem64Strong) - 1
		p := appendOnlySortItem64Strong[last]
		appendOnlySortItem64Strong[last] = nil
		appendOnlySortItem64Strong = appendOnlySortItem64Strong[:last]
		if p != nil {
			sz := uint64(cap(*p)) * appendOnlySortItem64Size
			if cur >= sz {
				cur -= sz
			} else {
				cur = 0
			}
			dropped += sz
		}
	}
	if len(appendOnlySortItem64Strong) == 0 {
		appendOnlySortItem64Strong = nil
	}
	appendOnlySortItemStrongBytes.Store(cur)
	return dropped
}

// DropAppendOnlySortItemPools drains the bounded strong sort-item freelist.
func DropAppendOnlySortItemPools() {
	ReleaseQuiescentAppendOnlySortItemPools(0)
}

// appendOnlyEntry is a compact (48 B), 100% pointer-free (noscan) record so
// Go's GC completely skips scanning AppendOnly.entries regardless of table size.
type appendOnlyEntry struct {
	ptr      page.ValuePtr
	revision page.EntryRevision
	keyLoc   uint32
	keyOff   uint32
	keyLen   uint32
	valLoc   uint32
	valOff   uint32
	valLen   uint32
}

func (e *appendOnlyEntry) flags() byte {
	return byte(e.valLoc >> appendOnlyValLocFlagsShift)
}

type appendOnlyDataView struct {
	keyChunks         [][]byte
	extKeys           [][]byte
	valChunks         [][]byte
	borrowedValChunks [][]byte
	extVals           [][]byte
}

// appendOnlyEntryKeyView returns a read-only view of ent's key bytes for
// internal comparisons (hash probes, binary search, sorting). Callers must not
// append to the returned slice; use appendOnlyEntryKeyFrom for slices exposed
// outside AppendOnly.
func appendOnlyEntryKeyView(ent *appendOnlyEntry, keyChunks, extKeys [][]byte) []byte {
	n := ent.keyLen
	if n == 0 {
		return appendOnlyEmptyKey
	}
	loc := ent.keyLoc
	if loc&appendOnlyKeyLocExtBit != 0 {
		return extKeys[loc&appendOnlyKeyLocIdxMask]
	}
	off := ent.keyOff
	return keyChunks[loc][off : off+n]
}

func appendOnlyEntryKeyFrom(ent *appendOnlyEntry, keyChunks, extKeys [][]byte) []byte {
	n := ent.keyLen
	if n == 0 {
		return appendOnlyEmptyKey
	}
	loc := ent.keyLoc
	if loc&appendOnlyKeyLocExtBit != 0 {
		return extKeys[loc&appendOnlyKeyLocIdxMask]
	}
	off := ent.keyOff
	return keyChunks[loc][off : off+n : off+n]
}

func appendOnlyEntryValueFrom(ent *appendOnlyEntry, valChunks, borrowedValChunks, extVals [][]byte) []byte {
	n := ent.valLen
	if n == 0 {
		return nil
	}
	loc := ent.valLoc
	idx := loc & appendOnlyValLocIdxMask
	if loc&appendOnlyValLocExtBit != 0 {
		return extVals[idx]
	}
	off := ent.valOff
	if loc&appendOnlyValLocBorrowedChunkBit != 0 {
		return borrowedValChunks[idx][off : off+n : off+n]
	}
	return valChunks[idx][off : off+n : off+n]
}

func (v appendOnlyDataView) entryKey(ent *appendOnlyEntry) []byte {
	if ent == nil {
		return nil
	}
	return appendOnlyEntryKeyFrom(ent, v.keyChunks, v.extKeys)
}

func (v appendOnlyDataView) entryValue(ent *appendOnlyEntry) []byte {
	if ent == nil {
		return nil
	}
	return appendOnlyEntryValueFrom(ent, v.valChunks, v.borrowedValChunks, v.extVals)
}

type appendOnlyValueArena struct {
	chunks    [][]byte
	retained  [][]byte
	retainedB int
	cur       []byte
	curPos    int
}

type appendOnlySortedRun struct {
	start int
	end   int
}

type appendOnlySortedRunCursor struct {
	run int
	idx int
	end int
}

type appendOnlyKeyArena struct {
	chunks       [][]byte
	retained     [][]byte
	retainedB    int
	cur          []byte
	curPos       int
	nextChunkCap int
}

var appendOnlyKeyArenaPools [appendOnlyKeyArenaPoolClassCount]sync.Pool

func appendOnlyKeyArenaPoolClass(capacity int) (int, bool) {
	if capacity < (1<<appendOnlyKeyArenaPoolMinShift) || capacity > (1<<appendOnlyKeyArenaPoolMaxShift) {
		return 0, false
	}
	if capacity&(capacity-1) != 0 {
		return 0, false
	}
	return bits.TrailingZeros(uint(capacity)) - appendOnlyKeyArenaPoolMinShift, true
}

func getAppendOnlyKeyArenaChunk(capacity int) []byte {
	if idx, ok := appendOnlyKeyArenaPoolClass(capacity); ok {
		if appendOnlyKeyArenaStrongBytes.Load() > 0 {
			appendOnlyArenaStrongMu.Lock()
			bin := appendOnlyKeyArenaStrongBins[idx]
			if n := len(bin); n > 0 {
				b := bin[n-1]
				bin[n-1] = nil
				appendOnlyKeyArenaStrongBins[idx] = bin[:n-1]
				sz := uint64(cap(b))
				if cur := appendOnlyKeyArenaStrongBytes.Load(); cur >= sz {
					appendOnlyKeyArenaStrongBytes.Store(cur - sz)
				} else {
					appendOnlyKeyArenaStrongBytes.Store(0)
				}
				appendOnlyArenaStrongMu.Unlock()
				if cap(b) >= capacity {
					return b[:cap(b)]
				}
			} else {
				appendOnlyArenaStrongMu.Unlock()
			}
		}
		if v := appendOnlyKeyArenaPools[idx].Get(); v != nil {
			if bp, ok := v.(*[]byte); ok && bp != nil && cap(*bp) >= capacity {
				b := *bp
				return b[:cap(b)]
			}
		}
	}
	return make([]byte, capacity)
}

func putAppendOnlyKeyArenaChunk(chunk []byte) {
	if chunk == nil {
		return
	}
	if idx, ok := appendOnlyKeyArenaPoolClass(cap(chunk)); ok {
		b := chunk[:0]
		sz := uint64(cap(b))
		if sz > 0 && sz <= appendOnlyKeyArenaStrongPoolMaxBytes {
			appendOnlyArenaStrongMu.Lock()
			keyBytes := appendOnlyKeyArenaStrongBytes.Load()
			valBytes := appendOnlyValueArenaStrongBytes.Load()
			if keyBytes+sz <= appendOnlyKeyArenaStrongPoolMaxBytes && keyBytes+valBytes+sz <= appendOnlyArenaStrongPoolMaxBytes {
				appendOnlyKeyArenaStrongBins[idx] = append(appendOnlyKeyArenaStrongBins[idx], b)
				appendOnlyKeyArenaStrongBytes.Store(keyBytes + sz)
				appendOnlyArenaStrongMu.Unlock()
				return
			}
			appendOnlyArenaStrongMu.Unlock()
		}
		appendOnlyKeyArenaPools[idx].Put(&b)
	}
}

// AppendOnlyKeyArenaStrongRetainedBytes returns the total bytes currently held
// in the bounded strong key-arena freelist.
func AppendOnlyKeyArenaStrongRetainedBytes() uint64 {
	return appendOnlyKeyArenaStrongBytes.Load()
}

// ReleaseQuiescentAppendOnlyKeyArenaPools trims the bounded strong key-arena
// freelist down to at most maxBytes, evicting largest size classes first.
func ReleaseQuiescentAppendOnlyKeyArenaPools(maxBytes uint64) uint64 {
	if appendOnlyKeyArenaStrongBytes.Load() <= maxBytes {
		return 0
	}
	appendOnlyArenaStrongMu.Lock()
	defer appendOnlyArenaStrongMu.Unlock()
	var dropped uint64
	if maxBytes == 0 {
		for class := range appendOnlyKeyArenaStrongBins {
			bin := appendOnlyKeyArenaStrongBins[class]
			for j := range bin {
				dropped += uint64(cap(bin[j]))
				bin[j] = nil
			}
			appendOnlyKeyArenaStrongBins[class] = nil
		}
		appendOnlyKeyArenaStrongBytes.Store(0)
		return dropped
	}
	cur := appendOnlyKeyArenaStrongBytes.Load()
	for class := len(appendOnlyKeyArenaStrongBins) - 1; class >= 0 && cur > maxBytes; class-- {
		bin := appendOnlyKeyArenaStrongBins[class]
		for len(bin) > 0 && cur > maxBytes {
			last := len(bin) - 1
			sz := uint64(cap(bin[last]))
			bin[last] = nil
			bin = bin[:last]
			if cur >= sz {
				cur -= sz
			} else {
				cur = 0
			}
			dropped += sz
		}
		if len(bin) == 0 {
			appendOnlyKeyArenaStrongBins[class] = nil
		} else {
			appendOnlyKeyArenaStrongBins[class] = bin
		}
	}
	appendOnlyKeyArenaStrongBytes.Store(cur)
	return dropped
}

// DropAppendOnlyKeyArenaPools drains the bounded strong key-arena freelist.
func DropAppendOnlyKeyArenaPools() {
	ReleaseQuiescentAppendOnlyKeyArenaPools(0)
}

type AppendOnly struct {
	mu sync.RWMutex

	entries                 []appendOnlyEntry
	baseEntriesLen          int
	orderedKey64            []uint64
	latest                  appendOnlyHashIndex
	latest64                appendOnlyHash64Index
	sortedRuns              []appendOnlySortedRun
	runCursorBuf            []appendOnlySortedRunCursor
	runMergeBuf             []appendOnlySortedRunCursor
	snapshot                []*appendOnlyEntry
	indexBuf                []int
	keyArena                appendOnlyKeyArena
	valueArena              appendOnlyValueArena
	borrowedValChunks       [][]byte
	extKeys                 [][]byte
	extVals                 [][]byte
	count                   int
	latestIndexedCount      int
	reserveHint             int
	batchReserveBase        *batchpkg.Entry
	batchReserveStart       int
	batchReserveEnd         int
	batchReserveGeneric     int
	batchReserveU64         int
	snapCount               int
	sizeBytes               int64
	latestIndexBuiltEntries atomic.Uint64

	ordered         bool
	latestDirty     bool
	lazyLatest      bool
	hasPointReaders atomic.Bool
	frozen          bool
	frozenFast      atomic.Bool
	hasPointers     atomic.Bool
	hasLast         bool
	lastIdx         int
	lastKey         []byte

	_                    cpu.CacheLinePad
	iteratorLeases       atomic.Int64
	iteratorLeaseWaiters atomic.Int32
	_                    cpu.CacheLinePad
	iteratorLeaseMu      sync.Mutex
	iteratorLeaseCond    *sync.Cond
}

type AppendOnlyEntryPoolStats struct {
	RetainedBytesEstimate    uint64
	RetainedBytesMaxEstimate uint64
	GetsTotal                uint64
	PutsTotal                uint64
	DropsTotal               uint64
	DropBytesTotal           uint64
	AdmissionDropsTotal      uint64
	AdmissionDropBytesTotal  uint64
}

type AppendOnlyEntryReserveStats struct {
	CallsTotal               uint64
	EntriesTotal             uint64
	GrowCallsTotal           uint64
	GrowBytesTotal           uint64
	SkippedGrowthAllocsTotal uint64
	SkippedGrowthBytesTotal  uint64
}

type AppendOnlyValueArenaStats struct {
	ActiveChunks   int64
	ActiveBytes    int64
	RetainedChunks int64
	RetainedBytes  int64
}

type AppendOnlyValueArenaPoolStats struct {
	RetainedBytesEstimate    uint64
	RetainedBytesMaxEstimate uint64
	GetsTotal                uint64
	PutsTotal                uint64
	DropsTotal               uint64
	DropBytesTotal           uint64
	AdmissionDropsTotal      uint64
	AdmissionDropBytesTotal  uint64
}

func (*AppendOnly) StableUnsafeIteratorSlices() bool { return true }

func (m *AppendOnly) noteMutablePointReaderRLocked() {
	if m.lazyLatest && !m.frozen && !m.hasPointReaders.Load() {
		m.hasPointReaders.Store(true)
	}
}

// SetLazyLatestIndex controls whether unordered latest-key hash-index
// construction is deferred in bounded chunks until a point reader, Freeze(),
// or sort/flush requires it. Standalone NewAppendOnly* constructors keep
// lazyLatest disabled by default.
func (m *AppendOnly) SetLazyLatestIndex(enabled bool) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.lazyLatest = enabled
	if !enabled && !m.ordered && m.latestDirty {
		m.syncLatestIndexLocked()
	} else if enabled && !m.frozen && !m.ordered && len(m.sortedRuns) == 0 && !m.hasPointReaders.Load() {
		m.reserveLazyLatestHeadroomLocked()
	}
	m.mu.Unlock()
}

// LatestIndexEntriesBuilt returns the number of entries indexed by batch
// latest-index sync/rebuild passes in the table's current generation.
func (m *AppendOnly) LatestIndexEntriesBuilt() uint64 {
	if m == nil {
		return 0
	}
	return m.latestIndexBuiltEntries.Load()
}

// LatestIndexRelocatedEntries returns the number of existing hash-index entries
// rehashed across appendOnlyHashIndex.grow and appendOnlyHash64Index.grow calls
// in the table's current generation.
func (m *AppendOnly) LatestIndexRelocatedEntries() uint64 {
	if m == nil {
		return 0
	}
	return m.latest.relocated.Load() + m.latest64.relocated.Load()
}

// LatestIndexCaps returns the current slot capacities of the generic and 8-byte
// latest-key hash indexes.
func (m *AppendOnly) LatestIndexCaps() (genericCap, u64Cap int) {
	if m == nil {
		return 0, 0
	}
	m.mu.RLock()
	genericCap = m.latest.cap()
	u64Cap = m.latest64.cap()
	m.mu.RUnlock()
	return genericCap, u64Cap
}

// PreferSortedPointProbes reports whether a sorted batch of point probes should
// use individual GetEntry lookups instead of one iterator scan. Frozen
// append-only tables can answer point probes without locks; for sparse random
// batches this avoids scanning the gaps between sorted keys.
func (m *AppendOnly) PreferSortedPointProbes(first, last []byte, refCount int) bool {
	if m == nil || refCount <= 0 {
		return false
	}
	if refCount == 1 {
		return true
	}
	frozen := m.frozenFast.Load()
	var (
		count   int
		ordered bool
	)
	if frozen {
		count = m.count
		ordered = m.ordered
	} else {
		m.mu.RLock()
		count = m.count
		ordered = m.ordered
		m.mu.RUnlock()
	}
	// Mutable unordered AppendOnly tables do not have a cached sorted view;
	// NewIterator acquires an exclusive write lock and sorts the entire table.
	// Prefer O(1) point probes instead of materializing a full sort.
	if !frozen && !ordered {
		return refCount <= 256 || refCount < count
	}
	if first64, ok := appendOnlyKeyU64(first); ok {
		if last64, ok := appendOnlyKeyU64(last); ok && last64 >= first64 {
			span := last64 - first64 + 1
			if span <= uint64(refCount*4) {
				return false
			}
		}
	}
	return refCount*4 < count || refCount <= 256
}

func appendOnlyMaxReuseEntries(length int) int {
	maxReuse := appendOnlyEntryPoolMaxCap
	if length <= appendOnlyEntryPoolMaxCap/appendOnlyReuseOversizeFactor {
		target := length
		if target < appendOnlyMinInitialEntries {
			target = appendOnlyMinInitialEntries
		}
		maxReuse = target * appendOnlyReuseOversizeFactor
		if maxReuse > appendOnlyEntryPoolMaxCap {
			maxReuse = appendOnlyEntryPoolMaxCap
		}
	}
	return maxReuse
}

func appendOnlyEntryPoolClassForLength(length int) (int, int, bool) {
	if length < 0 {
		length = 0
	}
	if length > appendOnlyEntryPoolRetainMaxCap {
		return 0, 0, false
	}
	capacity := appendOnlyMinInitialEntries
	if length > appendOnlyMinInitialEntries {
		capacity = 1 << bits.Len(uint(length-1))
	}
	if capacity > appendOnlyEntryPoolRetainMaxCap {
		return 0, 0, false
	}
	class := bits.Len(uint(capacity)) - 1 - appendOnlyEntryPoolMinShift
	if class < 0 || class >= appendOnlyEntryPoolClassCount {
		return 0, 0, false
	}
	return class, capacity, true
}

func appendOnlyEntryPoolClassForReusableCapacity(capacity int) (int, bool) {
	if capacity < appendOnlyMinInitialEntries || capacity > appendOnlyEntryPoolRetainMaxCap {
		return 0, false
	}
	class, _, ok := appendOnlyEntryPoolClassForLength(capacity)
	if !ok {
		return 0, false
	}
	return class, true
}

func appendOnlyEntryPoolForClass(class int) *sync.Pool {
	if class < 0 || class >= len(appendOnlyEntryPoolPtrs) {
		return nil
	}
	if pool := appendOnlyEntryPoolPtrs[class].Load(); pool != nil {
		return pool
	}
	pool := &sync.Pool{}
	if appendOnlyEntryPoolPtrs[class].CompareAndSwap(nil, pool) {
		return pool
	}
	return appendOnlyEntryPoolPtrs[class].Load()
}

func appendOnlyEntryPoolBytes(capacity int) uint64 {
	if capacity <= 0 {
		return 0
	}
	return uint64(capacity) * uint64(unsafe.Sizeof(appendOnlyEntry{}))
}

func tryAddAppendOnlyEntryPoolRetainedBytes(bytes uint64) bool {
	if bytes == 0 {
		return true
	}
	budget := appendOnlyEntryPoolRetainBudgetBytes
	if budget == 0 {
		return false
	}
	for {
		current := appendOnlyEntryPoolRetainedBytes.Load()
		if current >= budget || bytes > budget-current {
			return false
		}
		next := current + bytes
		if appendOnlyEntryPoolRetainedBytes.CompareAndSwap(current, next) {
			for {
				prev := appendOnlyEntryPoolRetainedBytesMax.Load()
				if next <= prev || appendOnlyEntryPoolRetainedBytesMax.CompareAndSwap(prev, next) {
					return true
				}
			}
		}
	}
}

func recordAppendOnlyEntryPoolAdmissionDrop(bytes uint64) {
	appendOnlyEntryPoolAdmissionDropTotal.Add(1)
	if bytes > 0 {
		appendOnlyEntryPoolAdmissionDropBytesTotal.Add(bytes)
	}
}

func subtractAppendOnlyEntryPoolRetainedBytes(bytes uint64) {
	if bytes == 0 {
		return
	}
	for {
		current := appendOnlyEntryPoolRetainedBytes.Load()
		if current == 0 {
			return
		}
		next := uint64(0)
		if current > bytes {
			next = current - bytes
		}
		if appendOnlyEntryPoolRetainedBytes.CompareAndSwap(current, next) {
			return
		}
	}
}

func dropAppendOnlyEntryPoolsLocked() {
	for i := range appendOnlyEntryPoolPtrs {
		appendOnlyEntryPoolPtrs[i].Store(&sync.Pool{})
		appendOnlyEntryPoolBins[i] = nil
	}
	if dropped := appendOnlyEntryPoolRetainedBytes.Swap(0); dropped > 0 {
		appendOnlyEntryPoolDropBytesTotal.Add(dropped)
	}
	appendOnlyEntryPoolDropTotal.Add(1)
}

// DropAppendOnlyEntryPools abandons package-level append-only entry slice pools.
// It is intended for cold transitions away from append-only mutable memtables,
// where retaining restore-sized warm buffers hurts steady-state RSS more than it
// helps near-term reuse.
func DropAppendOnlyEntryPools() {
	DropAppendOnlySortItemPools()
	appendOnlyEntryPoolMu.Lock()
	defer appendOnlyEntryPoolMu.Unlock()

	dropAppendOnlyEntryPoolsLocked()
}

// ReleaseQuiescentAppendOnlyEntryPools trims strong package-level append-only
// entry slice bins down to at most maxBytes, evicting largest size classes
// first so small warm buffers remain available for post-trim bursts while
// oversized spike arenas are released back to the Go runtime.
func ReleaseQuiescentAppendOnlyEntryPools(maxBytes uint64) uint64 {
	ReleaseQuiescentAppendOnlySortItemPools(0)
	appendOnlyEntryPoolMu.Lock()
	defer appendOnlyEntryPoolMu.Unlock()

	if maxBytes == 0 {
		dropped := appendOnlyEntryPoolRetainedBytes.Load()
		dropAppendOnlyEntryPoolsLocked()
		return dropped
	}
	if appendOnlyEntryPoolRetainedBytes.Load() <= maxBytes {
		return 0
	}
	var dropped uint64
	for class := len(appendOnlyEntryPoolBins) - 1; class >= 0 && appendOnlyEntryPoolRetainedBytes.Load() > maxBytes; class-- {
		bin := appendOnlyEntryPoolBins[class]
		for len(bin) > 0 && appendOnlyEntryPoolRetainedBytes.Load() > maxBytes {
			last := len(bin) - 1
			entries := bin[last]
			bin[last] = nil
			bin = bin[:last]
			bytes := appendOnlyEntryPoolBytes(cap(entries))
			subtractAppendOnlyEntryPoolRetainedBytes(bytes)
			dropped += bytes
		}
		if len(bin) == 0 {
			appendOnlyEntryPoolBins[class] = nil
		} else {
			appendOnlyEntryPoolBins[class] = bin
		}
	}
	if dropped > 0 {
		appendOnlyEntryPoolDropBytesTotal.Add(dropped)
		appendOnlyEntryPoolDropTotal.Add(1)
	}
	return dropped
}

func AppendOnlyEntryPoolDropTotal() uint64 {
	return appendOnlyEntryPoolDropTotal.Load()
}

func AppendOnlyEntryPoolStatsSnapshot() AppendOnlyEntryPoolStats {
	return AppendOnlyEntryPoolStats{
		RetainedBytesEstimate:    appendOnlyEntryPoolRetainedBytes.Load(),
		RetainedBytesMaxEstimate: appendOnlyEntryPoolRetainedBytesMax.Load(),
		GetsTotal:                appendOnlyEntryPoolGetTotal.Load(),
		PutsTotal:                appendOnlyEntryPoolPutTotal.Load(),
		DropsTotal:               appendOnlyEntryPoolDropTotal.Load(),
		DropBytesTotal:           appendOnlyEntryPoolDropBytesTotal.Load(),
		AdmissionDropsTotal:      appendOnlyEntryPoolAdmissionDropTotal.Load(),
		AdmissionDropBytesTotal:  appendOnlyEntryPoolAdmissionDropBytesTotal.Load(),
	}
}

func AppendOnlyEntryReserveStatsSnapshot() AppendOnlyEntryReserveStats {
	return AppendOnlyEntryReserveStats{
		CallsTotal:               appendOnlyEntryReserveCallsTotal.Load(),
		EntriesTotal:             appendOnlyEntryReserveEntriesTotal.Load(),
		GrowCallsTotal:           appendOnlyEntryReserveGrowCallsTotal.Load(),
		GrowBytesTotal:           appendOnlyEntryReserveGrowBytesTotal.Load(),
		SkippedGrowthAllocsTotal: appendOnlyEntryReserveSkippedGrowthAllocsTotal.Load(),
		SkippedGrowthBytesTotal:  appendOnlyEntryReserveSkippedGrowthBytesTotal.Load(),
	}
}

func appendOnlyValueArenaPoolForClass(class int) *sync.Pool {
	if class < 0 || class >= len(appendOnlyValueArenaPoolPtrs) {
		return nil
	}
	if pool := appendOnlyValueArenaPoolPtrs[class].Load(); pool != nil {
		return pool
	}
	pool := &sync.Pool{}
	if appendOnlyValueArenaPoolPtrs[class].CompareAndSwap(nil, pool) {
		return pool
	}
	return appendOnlyValueArenaPoolPtrs[class].Load()
}

func appendOnlyValueArenaPoolBytes(capacity int) uint64 {
	if capacity <= 0 {
		return 0
	}
	return uint64(capacity)
}

func tryAddAppendOnlyValueArenaPoolRetainedBytes(bytes uint64) bool {
	if bytes == 0 {
		return true
	}
	budget := appendOnlyValueArenaPoolRetainBudgetBytes
	if budget == 0 {
		return false
	}
	for {
		current := appendOnlyValueArenaPoolRetainedBytes.Load()
		if current >= budget || bytes > budget-current {
			return false
		}
		next := current + bytes
		if appendOnlyValueArenaPoolRetainedBytes.CompareAndSwap(current, next) {
			for {
				prev := appendOnlyValueArenaPoolRetainedBytesMax.Load()
				if next <= prev || appendOnlyValueArenaPoolRetainedBytesMax.CompareAndSwap(prev, next) {
					return true
				}
			}
		}
	}
}

func recordAppendOnlyValueArenaPoolAdmissionDrop(bytes uint64) {
	appendOnlyValueArenaPoolAdmissionDropTotal.Add(1)
	if bytes > 0 {
		appendOnlyValueArenaPoolAdmissionDropBytesTotal.Add(bytes)
	}
}

func subtractAppendOnlyValueArenaPoolRetainedBytes(bytes uint64) {
	if bytes == 0 {
		return
	}
	for {
		current := appendOnlyValueArenaPoolRetainedBytes.Load()
		if current == 0 {
			return
		}
		next := uint64(0)
		if current > bytes {
			next = current - bytes
		}
		if appendOnlyValueArenaPoolRetainedBytes.CompareAndSwap(current, next) {
			return
		}
	}
}

func dropAppendOnlyValueArenaPoolsLocked() {
	for i := range appendOnlyValueArenaStrongBins {
		bin := appendOnlyValueArenaStrongBins[i]
		for j := range bin {
			bin[j] = nil
		}
		appendOnlyValueArenaStrongBins[i] = nil
	}
	appendOnlyValueArenaStrongBytes.Store(0)
	for i := range appendOnlyValueArenaPoolPtrs {
		appendOnlyValueArenaPoolPtrs[i].Store(&sync.Pool{})
	}
	if dropped := appendOnlyValueArenaPoolRetainedBytes.Swap(0); dropped > 0 {
		appendOnlyValueArenaPoolDropBytesTotal.Add(dropped)
	}
	appendOnlyValueArenaPoolDropTotal.Add(1)
}

func dropAppendOnlyValueArenaPools() {
	appendOnlyArenaStrongMu.Lock()
	defer appendOnlyArenaStrongMu.Unlock()
	dropAppendOnlyValueArenaPoolsLocked()
}

// DropAppendOnlyValueArenaPools abandons package-level append-only value-arena
// chunk pools and strong freelists. Per-memtable active/retained arenas are unaffected.
func DropAppendOnlyValueArenaPools() {
	dropAppendOnlyValueArenaPools()
}

// AppendOnlyValueArenaStrongRetainedBytes returns the total bytes currently held
// in the bounded strong value-arena freelist.
func AppendOnlyValueArenaStrongRetainedBytes() uint64 {
	return appendOnlyValueArenaStrongBytes.Load()
}

// ReleaseQuiescentAppendOnlyValueArenaStrongPools trims only the bounded strong
// value-arena freelist down to maxBytes while preserving pool stats accounting.
func ReleaseQuiescentAppendOnlyValueArenaStrongPools(maxBytes uint64) uint64 {
	if appendOnlyValueArenaStrongBytes.Load() <= maxBytes {
		return 0
	}
	appendOnlyArenaStrongMu.Lock()
	defer appendOnlyArenaStrongMu.Unlock()
	cur := appendOnlyValueArenaStrongBytes.Load()
	if cur <= maxBytes {
		return 0
	}
	var dropped uint64
	for class := len(appendOnlyValueArenaStrongBins) - 1; class >= 0 && cur > maxBytes; class-- {
		bin := appendOnlyValueArenaStrongBins[class]
		for len(bin) > 0 && cur > maxBytes {
			last := len(bin) - 1
			sz := uint64(cap(bin[last]))
			bin[last] = nil
			bin = bin[:last]
			if cur >= sz {
				cur -= sz
			} else {
				cur = 0
			}
			subtractAppendOnlyValueArenaPoolRetainedBytes(sz)
			dropped += sz
		}
		if len(bin) == 0 {
			appendOnlyValueArenaStrongBins[class] = nil
		} else {
			appendOnlyValueArenaStrongBins[class] = bin
		}
	}
	appendOnlyValueArenaStrongBytes.Store(cur)
	if dropped > 0 {
		appendOnlyValueArenaPoolDropBytesTotal.Add(dropped)
		appendOnlyValueArenaPoolDropTotal.Add(1)
	}
	return dropped
}

// ReleaseQuiescentAppendOnlyValueArenaPools trims the package-level value-arena
// strong freelist down to maxBytes. Passing 0 drops both the strong freelist
// and underlying sync.Pools.
func ReleaseQuiescentAppendOnlyValueArenaPools(maxBytes uint64) uint64 {
	if maxBytes == 0 {
		appendOnlyArenaStrongMu.Lock()
		defer appendOnlyArenaStrongMu.Unlock()
		dropped := appendOnlyValueArenaPoolRetainedBytes.Load()
		if dropped == 0 && appendOnlyValueArenaStrongBytes.Load() == 0 {
			return 0
		}
		dropAppendOnlyValueArenaPoolsLocked()
		return dropped
	}
	return ReleaseQuiescentAppendOnlyValueArenaStrongPools(maxBytes)
}

func AppendOnlyValueArenaPoolDropTotal() uint64 {
	return appendOnlyValueArenaPoolDropTotal.Load()
}

func AppendOnlyValueArenaPoolStatsSnapshot() AppendOnlyValueArenaPoolStats {
	return AppendOnlyValueArenaPoolStats{
		RetainedBytesEstimate:    appendOnlyValueArenaPoolRetainedBytes.Load(),
		RetainedBytesMaxEstimate: appendOnlyValueArenaPoolRetainedBytesMax.Load(),
		GetsTotal:                appendOnlyValueArenaPoolGetTotal.Load(),
		PutsTotal:                appendOnlyValueArenaPoolPutTotal.Load(),
		DropsTotal:               appendOnlyValueArenaPoolDropTotal.Load(),
		DropBytesTotal:           appendOnlyValueArenaPoolDropBytesTotal.Load(),
		AdmissionDropsTotal:      appendOnlyValueArenaPoolAdmissionDropTotal.Load(),
		AdmissionDropBytesTotal:  appendOnlyValueArenaPoolAdmissionDropBytesTotal.Load(),
	}
}

func getAppendOnlyEntriesFromPool(length int, pool *sync.Pool) []appendOnlyEntry {
	if length < 0 {
		length = 0
	}
	if length > appendOnlyEntryPoolMaxCap {
		return make([]appendOnlyEntry, length)
	}
	if pool == nil {
		return make([]appendOnlyEntry, length)
	}
	if v := pool.Get(); v != nil {
		if entries, ok := v.([]appendOnlyEntry); ok && cap(entries) >= length {
			// Prevent huge retained entry slices from being reused for much smaller
			// memtables/iterators, which can otherwise pin large heaps after short-lived
			// spikes (e.g. state-sync restore).
			if cap(entries) <= appendOnlyMaxReuseEntries(length) {
				return entries[:length]
			}
		}
	}
	return make([]appendOnlyEntry, length)
}

func getAppendOnlyEntries(length int) []appendOnlyEntry {
	return getAppendOnlyEntriesWithPolicy(length, false, false)
}

func getAppendOnlyEntriesForGrowth(length int) []appendOnlyEntry {
	return getAppendOnlyEntriesWithPolicy(length, true, false)
}

func getAppendOnlyEntriesExact(length int) []appendOnlyEntry {
	return getAppendOnlyEntriesWithPolicy(length, false, true)
}

func getAppendOnlyEntriesWithPolicy(length int, roundToClassCap bool, exactCap bool) []appendOnlyEntry {
	if length < 0 {
		length = 0
	}
	class, classCap, ok := appendOnlyEntryPoolClassForLength(length)
	if !ok {
		return make([]appendOnlyEntry, length)
	}
	appendOnlyEntryPoolMu.Lock()
	bin := appendOnlyEntryPoolBins[class]
	best := -1
	bestCap := 0
	maxReuse := appendOnlyMaxReuseEntries(length)
	if exactCap {
		maxReuse = length
	}
	// Preserve smaller same-class buffers for future smaller requests instead
	// of popping and discarding them while looking for a larger backing.
	for i := len(bin) - 1; i >= 0; i-- {
		capacity := cap(bin[i])
		if capacity < length || capacity > maxReuse {
			continue
		}
		if best < 0 || capacity < bestCap {
			best = i
			bestCap = capacity
			if capacity == length {
				break
			}
		}
	}
	if best >= 0 {
		last := len(bin) - 1
		entries := bin[best]
		bin[best] = bin[last]
		bin[last] = nil
		bin = bin[:last]
		appendOnlyEntryPoolBins[class] = bin
		appendOnlyEntryPoolGetTotal.Add(1)
		subtractAppendOnlyEntryPoolRetainedBytes(appendOnlyEntryPoolBytes(cap(entries)))
		appendOnlyEntryPoolMu.Unlock()
		return entries[:length]
	}
	appendOnlyEntryPoolMu.Unlock()
	if roundToClassCap && classCap > length {
		return make([]appendOnlyEntry, length, classCap)
	}
	return make([]appendOnlyEntry, length)
}

func putAppendOnlyEntries(entries []appendOnlyEntry) {
	if entries == nil || cap(entries) == 0 {
		return
	}
	if cap(entries) > appendOnlyEntryPoolRetainMaxCap {
		recordAppendOnlyEntryPoolAdmissionDrop(appendOnlyEntryPoolBytes(cap(entries)))
		return
	}
	full := entries[:cap(entries)]
	class, ok := appendOnlyEntryPoolClassForReusableCapacity(cap(entries))
	if !ok {
		recordAppendOnlyEntryPoolAdmissionDrop(appendOnlyEntryPoolBytes(cap(entries)))
		return
	}
	appendOnlyEntryPoolMu.Lock()
	defer appendOnlyEntryPoolMu.Unlock()
	if appendOnlyEntryPoolForClass(class) != nil {
		bytes := appendOnlyEntryPoolBytes(cap(full))
		if !tryAddAppendOnlyEntryPoolRetainedBytes(bytes) {
			dropAppendOnlyEntryPoolsLocked()
			if !tryAddAppendOnlyEntryPoolRetainedBytes(bytes) {
				recordAppendOnlyEntryPoolAdmissionDrop(bytes)
				return
			}
		}
		appendOnlyEntryPoolPutTotal.Add(1)
		appendOnlyEntryPoolBins[class] = append(appendOnlyEntryPoolBins[class], full[:0])
	}
}

func getAppendOnlyIteratorEntries(length int) []appendOnlyEntry {
	if length < 0 {
		length = 0
	}
	if length > appendOnlyIteratorPoolMaxCap {
		return make([]appendOnlyEntry, length)
	}
	if v := appendOnlyIteratorPool.Get(); v != nil {
		if entries, ok := v.([]appendOnlyEntry); ok && cap(entries) >= length {
			return entries[:length]
		}
	}
	return make([]appendOnlyEntry, length)
}

func putAppendOnlyIteratorEntries(entries []appendOnlyEntry) {
	if entries == nil || cap(entries) == 0 || cap(entries) > appendOnlyIteratorPoolMaxCap {
		return
	}
	appendOnlyIteratorPool.Put(entries[:0])
}

func getAppendOnlyIteratorPtrs(length int) []*appendOnlyEntry {
	if length < 0 {
		length = 0
	}
	if length > appendOnlyIteratorPtrPoolMaxCap {
		return make([]*appendOnlyEntry, length)
	}
	if v := appendOnlyIteratorPtrPool.Get(); v != nil {
		if entries, ok := v.([]*appendOnlyEntry); ok && cap(entries) >= length {
			out := entries[:length]
			clear(out)
			return out
		}
	}
	return make([]*appendOnlyEntry, length)
}

func putAppendOnlyIteratorPtrs(entries []*appendOnlyEntry) {
	if entries == nil || cap(entries) == 0 || cap(entries) > appendOnlyIteratorPtrPoolMaxCap {
		return
	}
	clear(entries)
	appendOnlyIteratorPtrPool.Put(entries[:0])
}

func appendOnlyInitialEntriesForCapacity(capacity, estimatedBytesPerEntry int) int {
	if capacity <= 0 {
		capacity = defaultMemtableCapacity
	}
	if estimatedBytesPerEntry <= 0 {
		estimatedBytesPerEntry = appendOnlyEstimatedBytesPerEntryPointer
	}
	n := capacity / estimatedBytesPerEntry
	if n < appendOnlyMinInitialEntries {
		n = appendOnlyMinInitialEntries
	}
	if n > appendOnlyMaxInitialEntries {
		n = appendOnlyMaxInitialEntries
	}
	return n
}

func appendOnlyInitialEntriesForCount(entries int) int {
	if entries < appendOnlyMinInitialEntries {
		return appendOnlyMinInitialEntries
	}
	if entries > appendOnlyMaxInitialEntries {
		return appendOnlyMaxInitialEntries
	}
	return entries
}

func NewAppendOnlyWithCapacity(capacity int) *AppendOnly {
	return NewAppendOnlyWithCapacityEstimatedEntryBytes(capacity, appendOnlyEstimatedBytesPerEntryPointer)
}

func NewAppendOnlyWithCapacityEstimatedEntryBytes(capacity, estimatedBytesPerEntry int) *AppendOnly {
	n := appendOnlyInitialEntriesForCapacity(capacity, estimatedBytesPerEntry)
	return newAppendOnlyWithInitialEntries(n)
}

// NewAppendOnlyWithCapacityHint records the expected capacity without allocating
// entry backing until the first write or reservation. This is useful for mutable
// shards that may be rotated without receiving any writes.
func NewAppendOnlyWithCapacityHint(capacity, estimatedBytesPerEntry int) *AppendOnly {
	n := appendOnlyInitialEntriesForCapacity(capacity, estimatedBytesPerEntry)
	return newAppendOnlyWithInitialEntriesHint(n)
}

// NewAppendOnlyWithEntryCapacity creates an append-only table sized for an
// expected entry count instead of a byte-capacity estimate.
func NewAppendOnlyWithEntryCapacity(entries int) *AppendOnly {
	n := appendOnlyInitialEntriesForCount(entries)
	return newAppendOnlyWithInitialEntries(n)
}

func newAppendOnlyWithInitialEntries(n int) *AppendOnly {
	m := newAppendOnlyWithInitialEntriesHint(n)
	m.entries = getAppendOnlyEntries(n)
	return m
}

func newAppendOnlyWithInitialEntriesHint(n int) *AppendOnly {
	return &AppendOnly{
		baseEntriesLen: n,
		count:          0,
		ordered:        true,
		hasLast:        false,
		lastIdx:        -1,
		snapCount:      0,
		sizeBytes:      0,
	}
}

func (m *AppendOnly) dataViewLocked() appendOnlyDataView {
	return appendOnlyDataView{
		keyChunks:         m.keyArena.chunks,
		extKeys:           m.extKeys,
		valChunks:         m.valueArena.chunks,
		borrowedValChunks: m.borrowedValChunks,
		extVals:           m.extVals,
	}
}

func (m *AppendOnly) entryKeyLocked(ent *appendOnlyEntry) []byte {
	if ent == nil {
		return nil
	}
	return appendOnlyEntryKeyFrom(ent, m.keyArena.chunks, m.extKeys)
}

func (m *AppendOnly) entryValueLocked(ent *appendOnlyEntry) []byte {
	if ent == nil {
		return nil
	}
	return appendOnlyEntryValueFrom(ent, m.valueArena.chunks, m.borrowedValChunks, m.extVals)
}

// ExtValsLen reports the number of per-entry external value slice headers
// currently retained in m.extVals.
func (m *AppendOnly) ExtValsLen() int {
	if m == nil {
		return 0
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.extVals)
}

// BorrowedValChunkCount reports the number of borrowed external arena chunks
// registered on m.
func (m *AppendOnly) BorrowedValChunkCount() int {
	if m == nil {
		return 0
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.borrowedValChunks)
}

func cloneBytes(src []byte) []byte {
	if len(src) == 0 {
		return nil
	}
	dst := make([]byte, len(src))
	copy(dst, src)
	return dst
}

func appendOnlyValueArenaClassForLen(length int) (idx int, classCap int, ok bool) {
	if length <= 0 || length > appendOnlyValueArenaPoolMaxCap {
		return 0, 0, false
	}
	classCap = 1 << uint(bits.Len(uint(length-1)))
	minCap := 1 << appendOnlyValueArenaMinShift
	if classCap < minCap {
		classCap = minCap
	}
	if classCap > appendOnlyValueArenaPoolMaxCap {
		return 0, 0, false
	}
	shift := bits.Len(uint(classCap)) - 1
	idx = shift - appendOnlyValueArenaMinShift
	if idx < 0 || idx >= appendOnlyValueArenaClassCount {
		return 0, 0, false
	}
	return idx, classCap, true
}

func appendOnlyValueArenaClassForCap(capacity int) (idx int, ok bool) {
	minCap := 1 << appendOnlyValueArenaMinShift
	if capacity < minCap || capacity > appendOnlyValueArenaPoolMaxCap {
		return 0, false
	}
	if capacity&(capacity-1) != 0 {
		return 0, false
	}
	shift := bits.TrailingZeros(uint(capacity))
	idx = shift - appendOnlyValueArenaMinShift
	if idx < 0 || idx >= appendOnlyValueArenaClassCount {
		return 0, false
	}
	return idx, true
}

func getAppendOnlyValueArenaChunk(capacity int) []byte {
	if capacity <= 0 {
		capacity = appendOnlyValueArenaDefaultChunk
	}
	if capacity < appendOnlyValueArenaDefaultChunk {
		capacity = appendOnlyValueArenaDefaultChunk
	}
	if idx, classCap, ok := appendOnlyValueArenaClassForLen(capacity); ok {
		if appendOnlyValueArenaStrongBytes.Load() > 0 {
			appendOnlyArenaStrongMu.Lock()
			bin := appendOnlyValueArenaStrongBins[idx]
			if n := len(bin); n > 0 {
				b := bin[n-1]
				bin[n-1] = nil
				appendOnlyValueArenaStrongBins[idx] = bin[:n-1]
				sz := appendOnlyValueArenaPoolBytes(cap(b))
				if cur := appendOnlyValueArenaStrongBytes.Load(); cur >= sz {
					appendOnlyValueArenaStrongBytes.Store(cur - sz)
				} else {
					appendOnlyValueArenaStrongBytes.Store(0)
				}
				appendOnlyArenaStrongMu.Unlock()
				appendOnlyValueArenaPoolGetTotal.Add(1)
				subtractAppendOnlyValueArenaPoolRetainedBytes(sz)
				if cap(b) >= classCap {
					return b[:0]
				}
			} else {
				appendOnlyArenaStrongMu.Unlock()
			}
		}
		if pool := appendOnlyValueArenaPoolForClass(idx); pool != nil {
			if v := pool.Get(); v != nil {
				if b, ok := v.([]byte); ok {
					appendOnlyValueArenaPoolGetTotal.Add(1)
					subtractAppendOnlyValueArenaPoolRetainedBytes(appendOnlyValueArenaPoolBytes(cap(b)))
					if cap(b) >= classCap {
						return b[:0]
					}
				}
			}
		}
		return make([]byte, 0, classCap)
	}
	return make([]byte, 0, capacity)
}

func putAppendOnlyValueArenaChunk(chunk []byte) {
	if chunk == nil {
		return
	}
	bytes := appendOnlyValueArenaPoolBytes(cap(chunk))
	if idx, ok := appendOnlyValueArenaClassForCap(cap(chunk)); ok {
		if !tryAddAppendOnlyValueArenaPoolRetainedBytes(bytes) {
			recordAppendOnlyValueArenaPoolAdmissionDrop(bytes)
			return
		}
		if bytes > 0 && bytes <= appendOnlyValueArenaStrongPoolMaxBytes {
			appendOnlyArenaStrongMu.Lock()
			keyBytes := appendOnlyKeyArenaStrongBytes.Load()
			valBytes := appendOnlyValueArenaStrongBytes.Load()
			if valBytes+bytes <= appendOnlyValueArenaStrongPoolMaxBytes && keyBytes+valBytes+bytes <= appendOnlyArenaStrongPoolMaxBytes {
				appendOnlyValueArenaStrongBins[idx] = append(appendOnlyValueArenaStrongBins[idx], chunk[:0])
				appendOnlyValueArenaStrongBytes.Store(valBytes + bytes)
				appendOnlyValueArenaPoolPutTotal.Add(1)
				appendOnlyArenaStrongMu.Unlock()
				return
			}
			appendOnlyArenaStrongMu.Unlock()
		}
		if pool := appendOnlyValueArenaPoolForClass(idx); pool != nil {
			appendOnlyValueArenaPoolPutTotal.Add(1)
			pool.Put(chunk[:0])
			return
		}
		subtractAppendOnlyValueArenaPoolRetainedBytes(bytes)
		recordAppendOnlyValueArenaPoolAdmissionDrop(bytes)
	} else if bytes > 0 {
		recordAppendOnlyValueArenaPoolAdmissionDrop(bytes)
	}
}

func (a *appendOnlyValueArena) popRetained(minLen int) []byte {
	if len(a.retained) == 0 {
		return nil
	}
	for i := len(a.retained) - 1; i >= 0; i-- {
		chunk := a.retained[i]
		if cap(chunk) < minLen {
			continue
		}
		last := len(a.retained) - 1
		a.retained[i] = a.retained[last]
		a.retained[last] = nil
		a.retained = a.retained[:last]
		a.retainedB -= cap(chunk)
		if a.retainedB < 0 {
			a.retainedB = 0
		}
		return chunk[:0]
	}
	return nil
}

func (a *appendOnlyValueArena) retainChunk(chunk []byte) bool {
	if chunk == nil || cap(chunk) == 0 {
		return false
	}
	if len(a.retained) >= appendOnlyValueArenaRetainChunks {
		return false
	}
	next := a.retainedB + cap(chunk)
	if next > appendOnlyValueArenaRetainMaxCap {
		return false
	}
	a.retained = append(a.retained, chunk[:0])
	a.retainedB = next
	return true
}

func (a *appendOnlyValueArena) allocLoc(length int) (chunkIdx uint32, off uint32, dst []byte) {
	if length <= 0 {
		return 0, 0, nil
	}
	if a.cur == nil || cap(a.cur)-a.curPos < length {
		chunk := a.popRetained(length)
		if chunk == nil {
			chunk = getAppendOnlyValueArenaChunk(length)
		}
		full := chunk[:cap(chunk)]
		a.chunks = append(a.chunks, full)
		a.cur = full
		a.curPos = 0
	}
	chunkIdx = uint32(len(a.chunks) - 1)
	off = uint32(a.curPos)
	dst = a.cur[a.curPos : a.curPos+length : a.curPos+length]
	a.curPos += length
	return chunkIdx, off, dst
}

func (a *appendOnlyValueArena) alloc(length int) []byte {
	_, _, dst := a.allocLoc(length)
	return dst
}

func appendOnlyValueArenaChunksBytes(chunks [][]byte) int64 {
	var bytes int64
	for _, chunk := range chunks {
		bytes += int64(cap(chunk))
	}
	return bytes
}

func (a *appendOnlyValueArena) backingStats() AppendOnlyValueArenaStats {
	if a == nil {
		return AppendOnlyValueArenaStats{}
	}
	return AppendOnlyValueArenaStats{
		ActiveChunks:   int64(len(a.chunks)),
		ActiveBytes:    appendOnlyValueArenaChunksBytes(a.chunks),
		RetainedChunks: int64(len(a.retained)),
		RetainedBytes:  int64(a.retainedB),
	}
}

func (m *AppendOnly) ValueArenaBackingStats() AppendOnlyValueArenaStats {
	if m == nil {
		return AppendOnlyValueArenaStats{}
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.valueArena.backingStats()
}

func (a *appendOnlyValueArena) reset() {
	for i := range a.chunks {
		if !a.retainChunk(a.chunks[i]) {
			putAppendOnlyValueArenaChunk(a.chunks[i])
		}
		a.chunks[i] = nil
	}
	a.chunks = a.chunks[:0]
	a.cur = nil
	a.curPos = 0
}

func (a *appendOnlyValueArena) dropRetained() {
	for i := range a.retained {
		if a.retained[i] != nil {
			putAppendOnlyValueArenaChunk(a.retained[i])
			a.retained[i] = nil
		}
	}
	a.retained = nil
	a.retainedB = 0
}

func (a *appendOnlyKeyArena) popRetained(minLen int) []byte {
	for i := len(a.retained) - 1; i >= 0; i-- {
		chunk := a.retained[i]
		if cap(chunk) < minLen {
			continue
		}
		last := len(a.retained) - 1
		a.retained[i] = a.retained[last]
		a.retained[last] = nil
		a.retained = a.retained[:last]
		a.retainedB -= cap(chunk)
		if a.retainedB < 0 {
			a.retainedB = 0
		}
		return chunk[:cap(chunk)]
	}
	return nil
}

func (a *appendOnlyKeyArena) retainChunk(chunk []byte) bool {
	if chunk == nil || cap(chunk) == 0 {
		return false
	}
	if len(a.retained) >= appendOnlyKeyArenaRetainChunks {
		return false
	}
	next := a.retainedB + cap(chunk)
	if next > appendOnlyKeyArenaRetainMaxCap {
		return false
	}
	a.retained = append(a.retained, chunk[:0])
	a.retainedB = next
	return true
}

func (a *appendOnlyKeyArena) allocLoc(length int) (chunkIdx uint32, off uint32, dst []byte) {
	if length <= 0 {
		return 0, 0, nil
	}
	if a.cur == nil || cap(a.cur)-a.curPos < length {
		chunkCap := a.nextChunkCap
		if chunkCap < appendOnlyKeyArenaDefaultChunk {
			chunkCap = appendOnlyKeyArenaDefaultChunk
		}
		if length > chunkCap {
			chunkCap = 1 << uint(bits.Len(uint(length-1)))
		}
		chunk := a.popRetained(chunkCap)
		if chunk == nil {
			chunk = getAppendOnlyKeyArenaChunk(chunkCap)
		}
		if next := chunkCap * 2; next <= appendOnlyKeyArenaMaxChunk {
			a.nextChunkCap = next
		} else {
			a.nextChunkCap = appendOnlyKeyArenaMaxChunk
		}
		full := chunk[:cap(chunk)]
		a.chunks = append(a.chunks, full)
		a.cur = full
		a.curPos = 0
	}
	chunkIdx = uint32(len(a.chunks) - 1)
	off = uint32(a.curPos)
	dst = a.cur[a.curPos : a.curPos+length : a.curPos+length]
	a.curPos += length
	return chunkIdx, off, dst
}

func (a *appendOnlyKeyArena) alloc(length int) []byte {
	_, _, dst := a.allocLoc(length)
	return dst
}

func (a *appendOnlyKeyArena) reset() {
	for i := range a.chunks {
		if !a.retainChunk(a.chunks[i]) {
			putAppendOnlyKeyArenaChunk(a.chunks[i])
		}
		a.chunks[i] = nil
	}
	a.chunks = a.chunks[:0]
	a.cur = nil
	a.curPos = 0
	a.nextChunkCap = 0
}

func (a *appendOnlyKeyArena) dropRetained() {
	for i := range a.retained {
		if a.retained[i] != nil {
			putAppendOnlyKeyArenaChunk(a.retained[i])
			a.retained[i] = nil
		}
	}
	a.retained = nil
	a.retainedB = 0
}

func appendOnlyNextCapacity(current int) int {
	if current < appendOnlyMinInitialEntries {
		return appendOnlyMinInitialEntries
	}
	next := current * 2
	// Entry-heavy write paths can spend a disproportionate amount of time
	// copying entry arrays during growth, even when values themselves are
	// borrowed from batch arenas or stored inline. Grow more aggressively up to
	// the retained warm-reset window, then fall back to 2x to keep expansion
	// bounded once the memtable is already large.
	if current < appendOnlyAggressiveGrowCutoff {
		next = current * 4
	}
	if next <= current {
		return current + appendOnlyMinInitialEntries
	}
	return next
}

func appendOnlyReserveTargetCapacity(current, needed int) (target int, skippedGrowthAllocs int, skippedGrowthBytes uint64) {
	target = current
	if target < 0 {
		target = 0
	}
	if needed <= target {
		return target, 0, 0
	}
	for target < needed {
		next := appendOnlyNextCapacity(target)
		if next <= target || next < 0 {
			next = needed
		}
		if next < needed {
			skippedGrowthAllocs++
			skippedGrowthBytes += appendOnlyEntryPoolBytes(next)
		}
		target = next
	}
	if target > needed {
		headroom := needed / appendOnlyReserveHeadroomDivisor
		if headroom < appendOnlyMinInitialEntries {
			headroom = appendOnlyMinInitialEntries
		}
		maxInt := int(^uint(0) >> 1)
		boundedTarget := needed
		if needed > maxInt-headroom {
			boundedTarget = maxInt
		} else {
			boundedTarget += headroom
		}
		if target > boundedTarget {
			target = boundedTarget
		}
	}
	return target, skippedGrowthAllocs, skippedGrowthBytes
}

func (m *AppendOnly) growEntriesLocked(length int, poolPrev bool) bool {
	if length <= len(m.entries) {
		return false
	}
	if length <= cap(m.entries) {
		m.entries = m.entries[:length]
		return false
	}
	prev := m.entries
	grown := getAppendOnlyEntriesForGrowth(length)
	copy(grown, m.entries[:m.count])
	m.entries = grown
	if poolPrev {
		putAppendOnlyEntries(prev)
	}
	return true
}

func (m *AppendOnly) clearBatchWidthReserveLocked() {
	m.batchReserveBase = nil
	m.batchReserveStart = 0
	m.batchReserveEnd = 0
	m.batchReserveGeneric = 0
	m.batchReserveU64 = 0
}

func (m *AppendOnly) reserveLatestHashLocked(additional int) {
	m.reserveLatestHashCountOnlyLocked(additional)
}

func (m *AppendOnly) reserveLatestHashCountOnlyLocked(additional int) {
	if additional <= 0 || m.ordered || len(m.sortedRuns) > 0 || m.latestDirty {
		return
	}
	hasGeneric := m.latest.len() > 0
	hasU64 := m.latest64.len() > 0
	if hasGeneric == hasU64 {
		// Either neither index is populated yet, or both widths are populated and a
		// count-only reservation lacks per-width counts (speculatively growing both
		// would rehash an index that a single-width batch never uses).
		return
	}
	if hasGeneric {
		m.reserveLatestHashByWidthLocked(additional, 0)
		return
	}
	m.reserveLatestHashByWidthLocked(0, additional)
}

func (m *AppendOnly) reserveLatestHashByWidthLocked(genericAdd, u64Add int) {
	if m.ordered || len(m.sortedRuns) > 0 || m.latestDirty {
		return
	}
	if genericAdd > 0 && m.latest.len() > 0 {
		hashNeed := m.latest.len() + genericAdd
		if hashNeed < m.latest.len() {
			hashNeed = int(^uint(0) >> 1)
		}
		if m.latest.cap() == 0 || hashNeed > appendOnlyHashMaxLoad(m.latest.cap()) {
			m.latest.reserve(hashNeed)
		}
	}
	if u64Add > 0 && m.latest64.len() > 0 {
		hash64Need := m.latest64.len() + u64Add
		if hash64Need < m.latest64.len() {
			hash64Need = int(^uint(0) >> 1)
		}
		if m.latest64.cap() == 0 || hash64Need > appendOnlyHashMaxLoad(m.latest64.cap()) {
			m.latest64.reserve(hash64Need)
		}
	}
}

func reserveByteSliceTable(dst [][]byte, additional int) [][]byte {
	if len(dst) == 0 || additional <= 0 {
		return dst
	}
	needed := len(dst) + additional
	if needed < len(dst) || needed <= cap(dst) {
		return dst
	}
	newCap := cap(dst) * 2
	if newCap < needed {
		newCap = needed
	}
	grown := make([][]byte, len(dst), newCap)
	copy(grown, dst)
	return grown
}

func (m *AppendOnly) reserveEntryCapacityOnlyLocked(additional int) (needed int, grew bool) {
	if additional <= 0 {
		return m.count, false
	}
	needed = m.count + additional
	if needed < m.count {
		needed = int(^uint(0) >> 1)
	}
	if needed > m.reserveHint {
		m.reserveHint = needed
	}
	m.extKeys = reserveByteSliceTable(m.extKeys, additional)
	m.extVals = reserveByteSliceTable(m.extVals, additional)
	if needed <= len(m.entries) {
		return needed, false
	}
	if needed <= cap(m.entries) {
		m.entries = m.entries[:cap(m.entries)]
		return needed, false
	}
	current := len(m.entries)
	if m.baseEntriesLen > current {
		// A deferred table should reserve as though its planned baseline were
		// already present, including when a smaller warm backing was retained.
		current = m.baseEntriesLen
	}
	target, skippedGrowthAllocs, skippedGrowthBytes := appendOnlyReserveTargetCapacity(current, needed)
	if target <= len(m.entries) {
		return needed, false
	}
	appendOnlyEntryReserveCallsTotal.Add(1)
	appendOnlyEntryReserveEntriesTotal.Add(uint64(additional))
	if skippedGrowthAllocs > 0 {
		appendOnlyEntryReserveSkippedGrowthAllocsTotal.Add(uint64(skippedGrowthAllocs))
		appendOnlyEntryReserveSkippedGrowthBytesTotal.Add(skippedGrowthBytes)
	}
	if m.growEntriesLocked(target, true) {
		appendOnlyEntryReserveGrowCallsTotal.Add(1)
		appendOnlyEntryReserveGrowBytesTotal.Add(appendOnlyEntryPoolBytes(target))
	}
	return needed, true
}

func (m *AppendOnly) reserveAdditionalEntriesLocked(additional int) bool {
	if additional <= 0 {
		return false
	}
	m.clearBatchWidthReserveLocked()
	_, grew := m.reserveEntryCapacityOnlyLocked(additional)
	m.reserveLatestHashCountOnlyLocked(additional)
	return grew
}

func (m *AppendOnly) reserveAdditionalEntriesWithWidthsLocked(entries []batchpkg.Entry, additional, genericAdd, u64Add int, hasExactWidths bool) bool {
	if additional <= 0 {
		return false
	}
	if !hasExactWidths {
		return m.reserveAdditionalEntriesLocked(additional)
	}
	needed, grew := m.reserveEntryCapacityOnlyLocked(additional)
	m.batchReserveBase = unsafe.SliceData(entries)
	m.batchReserveStart = m.count
	m.batchReserveEnd = needed
	m.batchReserveGeneric = genericAdd
	m.batchReserveU64 = u64Add
	m.reserveLatestHashByWidthLocked(genericAdd, u64Add)
	return grew
}

func (m *AppendOnly) hasMatchingBatchWidthReserveLocked(entries []batchpkg.Entry, n int) bool {
	if n <= 0 || len(entries) == 0 || m.batchReserveBase == nil || m.batchReserveBase != unsafe.SliceData(entries) || m.batchReserveStart != m.count {
		return false
	}
	needed := m.count + n
	if needed < m.count {
		needed = int(^uint(0) >> 1)
	}
	return m.batchReserveEnd == needed && m.batchReserveGeneric+m.batchReserveU64 == n
}

func (m *AppendOnly) needsLatestHashWidthHintsLocked(trustedOrdered bool) bool {
	if trustedOrdered {
		return false
	}
	return !m.lazyLatest || m.hasPointReaders.Load() || (!m.ordered && len(m.sortedRuns) == 0 && !m.latestDirty && (m.latest.len() > 0 || m.latest64.len() > 0))
}

func (m *AppendOnly) reserveBatchEntriesLocked(entries []batchpkg.Entry, trustedOrdered bool) {
	n := len(entries)
	if n == 0 {
		return
	}
	if !m.needsLatestHashWidthHintsLocked(trustedOrdered) {
		m.clearBatchWidthReserveLocked()
		m.reserveEntryCapacityOnlyLocked(n)
		return
	}
	if m.hasMatchingBatchWidthReserveLocked(entries, n) {
		return
	}
	var genericAdd, u64Add int
	for i := range entries {
		if len(entries[i].Key) == appendOnlyInlineKeyLen {
			u64Add++
		} else {
			genericAdd++
		}
	}
	m.reserveAdditionalEntriesWithWidthsLocked(entries, n, genericAdd, u64Add, true)
}

func (m *AppendOnly) reserveIndexedBatchEntriesLocked(entries []batchpkg.Entry, idxs []int, trustedOrdered bool) {
	n := len(idxs)
	if n == 0 {
		return
	}
	if !m.needsLatestHashWidthHintsLocked(trustedOrdered) {
		m.clearBatchWidthReserveLocked()
		m.reserveEntryCapacityOnlyLocked(n)
		return
	}
	if m.hasMatchingBatchWidthReserveLocked(entries, n) {
		return
	}
	var genericAdd, u64Add int
	for _, idx := range idxs {
		if len(entries[idx].Key) == appendOnlyInlineKeyLen {
			u64Add++
		} else {
			genericAdd++
		}
	}
	m.reserveAdditionalEntriesWithWidthsLocked(entries, n, genericAdd, u64Add, true)
}

func (m *AppendOnly) reserveSelectedBatchEntriesLocked(entries []batchpkg.Entry, selectors []int, selector int, count int, trustedOrdered bool) {
	if count <= 0 {
		return
	}
	if !m.needsLatestHashWidthHintsLocked(trustedOrdered) {
		m.clearBatchWidthReserveLocked()
		m.reserveEntryCapacityOnlyLocked(count)
		return
	}
	if m.hasMatchingBatchWidthReserveLocked(entries, count) {
		return
	}
	var genericAdd, u64Add int
	for i := range entries {
		if i >= len(selectors) || selectors[i] != selector {
			continue
		}
		if len(entries[i].Key) == appendOnlyInlineKeyLen {
			u64Add++
		} else {
			genericAdd++
		}
	}
	totalAdd := genericAdd + u64Add
	reserveCount := count
	if totalAdd > reserveCount {
		reserveCount = totalAdd
	}
	m.reserveAdditionalEntriesWithWidthsLocked(entries, reserveCount, genericAdd, u64Add, true)
	if totalAdd != reserveCount {
		maxInt := int(^uint(0) >> 1)
		if totalAdd > maxInt-m.count {
			m.batchReserveEnd = maxInt
		} else {
			m.batchReserveEnd = m.count + totalAdd
		}
	}
}

// ReserveEntryCapacity pre-sizes entry/external-slice backing and records the
// target entry hint without growing either latest-key hash index. Callers that
// subsequently invoke a width-aware batch applier avoid speculatively rehashing
// an unused key-width index on mixed-width tables.
func (m *AppendOnly) ReserveEntryCapacity(additional int) {
	if m == nil || additional <= 0 {
		return
	}
	m.mu.Lock()
	m.clearBatchWidthReserveLocked()
	m.reserveEntryCapacityOnlyLocked(additional)
	m.mu.Unlock()
}

// ReserveBatchEntries reserves entry capacity and exact per-width hash-index
// capacity for entries, allowing subsequent batch appliers or per-entry loops
// at the same write offset to reuse the width counts without rescanning.
func (m *AppendOnly) ReserveBatchEntries(entries []batchpkg.Entry, trustedSorted bool) {
	if m == nil || len(entries) == 0 {
		return
	}
	m.mu.Lock()
	trustedOrdered := trustedSorted && m.canAppendTrustedSortedBatchLocked(entries)
	m.reserveBatchEntriesLocked(entries, trustedOrdered)
	m.mu.Unlock()
}

// ReserveIndexedBatchEntries reserves entry capacity and exact per-width
// hash-index capacity for entries[idxs...].
func (m *AppendOnly) ReserveIndexedBatchEntries(entries []batchpkg.Entry, idxs []int, trustedSorted bool) {
	if m == nil || len(idxs) == 0 {
		return
	}
	m.mu.Lock()
	trustedOrdered := trustedSorted && m.canAppendTrustedSortedFirstKeyLocked(entries[idxs[0]].Key)
	m.reserveIndexedBatchEntriesLocked(entries, idxs, trustedOrdered)
	m.mu.Unlock()
}

func (m *AppendOnly) ReserveAdditionalEntries(additional int) {
	if additional <= 0 {
		return
	}
	m.mu.Lock()
	m.reserveAdditionalEntriesLocked(additional)
	m.mu.Unlock()
}

func appendOnlyKeyU64(key []byte) (uint64, bool) {
	if len(key) != appendOnlyInlineKeyLen {
		return 0, false
	}
	return binary.BigEndian.Uint64(key), true
}

func appendOnlySortedRunValid(run appendOnlySortedRun, count int) bool {
	return run.start >= 0 && run.start < run.end && run.end <= count
}

func appendOnlySortedRunCursorLess(active []appendOnlyEntry, keyChunks, extKeys [][]byte, cursors []appendOnlySortedRunCursor, i, j int) bool {
	return bytes.Compare(
		appendOnlyEntryKeyFrom(&active[cursors[i].idx], keyChunks, extKeys),
		appendOnlyEntryKeyFrom(&active[cursors[j].idx], keyChunks, extKeys),
	) < 0
}

func appendOnlySortedRunCursorDown(active []appendOnlyEntry, keyChunks, extKeys [][]byte, cursors []appendOnlySortedRunCursor, i, n int) bool {
	orig := i
	for {
		child := 2*i + 1
		if child >= n || child < 0 {
			break
		}
		if right := child + 1; right < n && appendOnlySortedRunCursorLess(active, keyChunks, extKeys, cursors, right, child) {
			child = right
		}
		if !appendOnlySortedRunCursorLess(active, keyChunks, extKeys, cursors, child, i) {
			break
		}
		cursors[i], cursors[child] = cursors[child], cursors[i]
		i = child
	}
	return i > orig
}

func appendOnlySortedRunCursorUp(active []appendOnlyEntry, keyChunks, extKeys [][]byte, cursors []appendOnlySortedRunCursor, i int) {
	for i > 0 {
		parent := (i - 1) / 2
		if !appendOnlySortedRunCursorLess(active, keyChunks, extKeys, cursors, i, parent) {
			break
		}
		cursors[parent], cursors[i] = cursors[i], cursors[parent]
		i = parent
	}
}

func appendOnlySortedRunCursorHeapInit(active []appendOnlyEntry, keyChunks, extKeys [][]byte, cursors []appendOnlySortedRunCursor) {
	for i := len(cursors)/2 - 1; i >= 0; i-- {
		appendOnlySortedRunCursorDown(active, keyChunks, extKeys, cursors, i, len(cursors))
	}
}

func appendOnlySortedRunCursorHeapPop(active []appendOnlyEntry, keyChunks, extKeys [][]byte, cursors []appendOnlySortedRunCursor) (appendOnlySortedRunCursor, []appendOnlySortedRunCursor) {
	n := len(cursors) - 1
	cursors[0], cursors[n] = cursors[n], cursors[0]
	appendOnlySortedRunCursorDown(active, keyChunks, extKeys, cursors, 0, n)
	out := cursors[n]
	cursors[n] = appendOnlySortedRunCursor{}
	return out, cursors[:n]
}

func appendOnlySortedRunCursorHeapPush(active []appendOnlyEntry, keyChunks, extKeys [][]byte, cursors []appendOnlySortedRunCursor, cursor appendOnlySortedRunCursor) []appendOnlySortedRunCursor {
	cursors = append(cursors, cursor)
	appendOnlySortedRunCursorUp(active, keyChunks, extKeys, cursors, len(cursors)-1)
	return cursors
}

func entryValueSizeLen(flags byte, valLen int) int {
	if flags&node.FlagPointer != 0 {
		return page.ValuePtrSize + valLen
	}
	if flags&node.FlagTombstone != 0 {
		return 0
	}
	return valLen
}

func (m *AppendOnly) clearSnapshotLocked() {
	if m.snapshot != nil {
		m.snapshot = m.snapshot[:0]
	}
	m.snapCount = 0
}

func (m *AppendOnly) clearSortedRunsLocked() {
	if m.sortedRuns != nil {
		m.sortedRuns = m.sortedRuns[:0]
	}
	if m.runCursorBuf != nil {
		m.runCursorBuf = m.runCursorBuf[:0]
	}
	if m.runMergeBuf != nil {
		m.runMergeBuf = m.runMergeBuf[:0]
	}
}

func (m *AppendOnly) initSortedRunsAfterOrderBreakLocked(idx int) {
	m.clearSortedRunsLocked()
	if idx > 0 {
		m.sortedRuns = append(m.sortedRuns, appendOnlySortedRun{start: 0, end: idx})
	}
	m.sortedRuns = append(m.sortedRuns, appendOnlySortedRun{start: idx, end: idx + 1})
	m.latestIndexedCount = 0
	m.latestDirty = false
	m.clearSnapshotLocked()
}

func (m *AppendOnly) extendSortedRunsLocked(idx int, key []byte) {
	if len(m.sortedRuns) == 0 {
		return
	}
	last := &m.sortedRuns[len(m.sortedRuns)-1]
	if appendOnlySortedRunValid(*last, idx) {
		prev := m.entryKeyLocked(&m.entries[last.end-1])
		if bytes.Compare(key, prev) > 0 && last.end == idx {
			last.end = idx + 1
			m.latestDirty = false
			m.clearSnapshotLocked()
			return
		}
	}
	m.sortedRuns = append(m.sortedRuns, appendOnlySortedRun{start: idx, end: idx + 1})
	m.latestDirty = false
	m.clearSnapshotLocked()
	if len(m.sortedRuns) > appendOnlySortedRunMaxCount {
		m.clearSortedRunsLocked()
		m.latest.clear()
		m.latest64.clear()
		m.latestIndexedCount = 0
		m.latestDirty = m.count > 0
		m.clearSnapshotLocked()
		// Arbitrary point-write streams can create one run per write. When lazy
		// indexing is inactive, a point reader has already observed the table, or
		// the accumulated run entries already reach the dirty-tail cap, sync the
		// hash index immediately so the unindexed tail always stays strictly below
		// AppendOnlyLazyLatestMaxDirtyEntries.
		if !m.lazyLatest || m.hasPointReaders.Load() || m.count >= AppendOnlyLazyLatestMaxDirtyEntries {
			eagerTransition := !m.frozen && (!m.lazyLatest || m.hasPointReaders.Load())
			m.syncLatestIndexWithModeLocked(eagerTransition)
		}
	}
}

func (m *AppendOnly) lookupSortedRunsEntryLocked(key []byte) *appendOnlyEntry {
	if len(m.sortedRuns) == 0 || m.count == 0 {
		return nil
	}
	active := m.entries[:m.count]
	keyChunks := m.keyArena.chunks
	extKeys := m.extKeys
	for runIdx := len(m.sortedRuns) - 1; runIdx >= 0; runIdx-- {
		run := m.sortedRuns[runIdx]
		if !appendOnlySortedRunValid(run, len(active)) {
			continue
		}
		base := run.start
		n := run.end - run.start
		pos := sort.Search(n, func(i int) bool {
			return bytes.Compare(appendOnlyEntryKeyFrom(&active[base+i], keyChunks, extKeys), key) >= 0
		})
		if pos >= n {
			continue
		}
		ent := &active[base+pos]
		if bytes.Equal(appendOnlyEntryKeyFrom(ent, keyChunks, extKeys), key) {
			return ent
		}
	}
	return nil
}

func (m *AppendOnly) forEachSortedRunLatestLocked(visit func(*appendOnlyEntry)) {
	if len(m.sortedRuns) == 0 || m.count == 0 || visit == nil {
		return
	}
	active := m.entries[:m.count]
	keyChunks := m.keyArena.chunks
	extKeys := m.extKeys
	cursors := m.runCursorBuf[:0]
	for runIdx, run := range m.sortedRuns {
		if !appendOnlySortedRunValid(run, len(active)) {
			continue
		}
		cursors = append(cursors, appendOnlySortedRunCursor{run: runIdx, idx: run.start, end: run.end})
	}
	if len(cursors) == 0 {
		m.runCursorBuf = cursors[:0]
		return
	}
	appendOnlySortedRunCursorHeapInit(active, keyChunks, extKeys, cursors)
	popped := m.runMergeBuf[:0]
	for len(cursors) > 0 {
		var first appendOnlySortedRunCursor
		first, cursors = appendOnlySortedRunCursorHeapPop(active, keyChunks, extKeys, cursors)
		key := appendOnlyEntryKeyFrom(&active[first.idx], keyChunks, extKeys)
		chosen := first
		popped = append(popped[:0], first)
		for len(cursors) > 0 {
			next := cursors[0]
			if !bytes.Equal(appendOnlyEntryKeyFrom(&active[next.idx], keyChunks, extKeys), key) {
				break
			}
			next, cursors = appendOnlySortedRunCursorHeapPop(active, keyChunks, extKeys, cursors)
			if next.run > chosen.run {
				chosen = next
			}
			popped = append(popped, next)
		}
		visit(&active[chosen.idx])
		for _, cursor := range popped {
			cursor.idx++
			if cursor.idx < cursor.end {
				cursors = appendOnlySortedRunCursorHeapPush(active, keyChunks, extKeys, cursors, cursor)
			}
		}
	}
	m.runCursorBuf = cursors[:0]
	m.runMergeBuf = popped[:0]
}

func (m *AppendOnly) buildSortedRunLatestSnapshotLocked() []*appendOnlyEntry {
	if len(m.sortedRuns) == 0 || m.count == 0 {
		return nil
	}
	if m.snapshot != nil && m.snapCount == m.count {
		return m.snapshot
	}
	snapshot := m.snapshot
	if cap(snapshot) < m.count {
		snapshot = make([]*appendOnlyEntry, m.count)
	} else {
		snapshot = snapshot[:m.count]
	}
	used := 0
	m.forEachSortedRunLatestLocked(func(ent *appendOnlyEntry) {
		snapshot[used] = ent
		used++
	})
	clear(snapshot[used:])
	snapshot = snapshot[:used]
	m.snapshot = snapshot
	m.snapCount = m.count
	return snapshot
}

func (m *AppendOnly) buildSortedRunIteratorEntriesLocked() []appendOnlyEntry {
	if len(m.sortedRuns) == 0 || m.count == 0 {
		return getAppendOnlyIteratorEntries(0)
	}
	entries := getAppendOnlyIteratorEntries(m.count)
	used := 0
	m.forEachSortedRunLatestLocked(func(ent *appendOnlyEntry) {
		entries[used] = *ent
		used++
	})
	return entries[:used]
}

func (m *AppendOnly) buildSortedLatestIndicesLocked() []int {
	if m.count == 0 || m.ordered {
		return nil
	}
	if len(m.sortedRuns) > 0 {
		m.rebuildLatestIndexLocked()
	} else if m.latestDirty {
		m.syncLatestIndexLocked()
	} else if m.latest.len() == 0 && m.latest64.len() == 0 {
		m.rebuildLatestIndexLocked()
	}
	// The returned slice aliases m.indexBuf scratch storage. It is only valid
	// while m.mu is held and may be overwritten by the next call. When
	// m.count == 0 or m.ordered is true, this helper returns nil, which callers
	// may treat as "no indices" (equivalent to an empty result).
	need := m.latest.len() + m.latest64.len()
	if cap(m.indexBuf) < need {
		m.indexBuf = make([]int, 0, need)
	} else {
		m.indexBuf = m.indexBuf[:0]
	}
	active := m.entries[:m.count]
	// Fast path: all keys are 8-byte big-endian uint64s in m.latest64.
	// Sort directly on the pointer-free (key uint64, idx int) pairs using
	// byte-skipping LSD radix sort without dereferencing active[idx].
	if m.latest.len() == 0 && m.latest64.len() > 0 {
		itemsPtr, items := getAppendOnlySortItems64(need)
		for _, slot := range m.latest64.slots {
			if slot.entryPlus1 != 0 {
				idx := slot.entryPlus1 - 1
				if idx >= 0 && idx < len(active) {
					items = append(items, appendOnlySortItem64{key: slot.hash, idx: idx})
				}
			}
		}
		sortAppendOnlySortItems64(items)
		indices := m.indexBuf[:len(items)]
		for i, item := range items {
			indices[i] = item.idx
		}
		putAppendOnlySortItems64(itemsPtr, items)
		return indices
	}

	itemsPtr, items := getAppendOnlySortItems(need)
	keyChunks := m.keyArena.chunks
	extKeys := m.extKeys
	for _, slot := range m.latest.slots {
		if slot.entryPlus1 != 0 {
			idx := slot.entryPlus1 - 1
			if idx >= 0 && idx < len(active) {
				items = append(items, appendOnlySortItem{
					key: appendOnlyEntryKeyFrom(&active[idx], keyChunks, extKeys),
					idx: idx,
				})
			}
		}
	}
	for _, slot := range m.latest64.slots {
		if slot.entryPlus1 != 0 {
			idx := slot.entryPlus1 - 1
			if idx >= 0 && idx < len(active) {
				items = append(items, appendOnlySortItem{
					key: appendOnlyEntryKeyFrom(&active[idx], keyChunks, extKeys),
					idx: idx,
				})
			}
		}
	}
	sortAppendOnlySortItems(items)
	indices := m.indexBuf[:len(items)]
	for i, item := range items {
		indices[i] = item.idx
	}
	putAppendOnlySortItems(itemsPtr, items)
	return indices
}

func (m *AppendOnly) latestIndexReserveHintLocked(need int) int {
	if need < 0 {
		need = 0
	}
	reserve := need
	if m.reserveHint > reserve {
		reserve = m.reserveHint
	}
	if need > appendOnlySortedRunMaxCount && m.baseEntriesLen > reserve {
		reserve = m.baseEntriesLen
	}
	if reserve > appendOnlyLatestIndexMaxReserve {
		return appendOnlyLatestIndexMaxReserve
	}
	return reserve
}

func (m *AppendOnly) eagerLatestIndexBuildHintLocked() int {
	reserve := m.latestIndexReserveHintLocked(m.count)
	if m.reserveHint > reserve {
		hint := m.reserveHint
		if hint > appendOnlyEntryPoolRetainMaxCap {
			hint = appendOnlyEntryPoolRetainMaxCap
		}
		if hint > reserve {
			reserve = hint
		}
	}
	return reserve
}

func addClampedAppendOnlyEagerHint(a, b, c int) int {
	sum := 0
	for _, v := range [3]int{a, b, c} {
		if v <= 0 {
			continue
		}
		if v >= appendOnlyEntryPoolRetainMaxCap-sum {
			return appendOnlyEntryPoolRetainMaxCap
		}
		sum += v
	}
	return sum
}

func (m *AppendOnly) eagerFirstWidthReserveHintLocked(idx int, isU64 bool) int {
	totalHint := m.eagerLatestIndexBuildHintLocked()
	if idx >= m.batchReserveStart && idx < m.batchReserveEnd {
		// No entry of this width has been inserted yet (len == 0), so all entries
		// of this width in the active batch lie in [idx, batchReserveEnd).
		widthBatch := m.batchReserveGeneric
		if isU64 {
			widthBatch = m.batchReserveU64
		}
		outerRem := 0
		if totalHint > m.batchReserveEnd {
			outerRem = totalHint - m.batchReserveEnd
		}
		hint := addClampedAppendOnlyEagerHint(widthBatch, outerRem, 0)
		if hint < 1 {
			return 1
		}
		return hint
	}
	if totalHint > idx {
		return totalHint - idx
	}
	return 1
}

func appendOnlyScaleHintForWidth(totalHint, widthEntries, totalEntries int) int {
	if widthEntries <= 0 || totalHint <= 0 || totalEntries <= 0 {
		return 0
	}
	if widthEntries >= totalEntries {
		return totalHint
	}
	scaled := int((uint64(totalHint)*uint64(widthEntries) + uint64(totalEntries) - 1) / uint64(totalEntries))
	if scaled < 1 {
		return 1
	}
	return scaled
}

func (m *AppendOnly) rebuildLatestIndexLocked() {
	m.latest.clear()
	m.latest64.clear()
	m.latestIndexedCount = 0
	m.syncLatestIndexLocked()
}

func (m *AppendOnly) reserveLazyLatestHeadroomLocked() {
	if cur := m.latest.len(); cur > 0 {
		need := cur + AppendOnlyLazyLatestMaxDirtyEntries
		if need > cur {
			m.latest.reserve(need)
		}
	}
	if cur64 := m.latest64.len(); cur64 > 0 {
		need64 := cur64 + AppendOnlyLazyLatestMaxDirtyEntries
		if need64 > cur64 {
			m.latest64.reserve(need64)
		}
	}
}

func (m *AppendOnly) syncLatestIndexLocked() int {
	return m.syncLatestIndexWithModeLocked(!m.frozen && !m.lazyLatest)
}

func (m *AppendOnly) syncLatestIndexWithModeLocked(eagerWriteTransition bool) int {
	m.clearSortedRunsLocked()
	if m.count == 0 {
		m.latest.clear()
		m.latest64.clear()
		m.latestIndexedCount = 0
		m.latestDirty = false
		m.clearSnapshotLocked()
		if m.frozen {
			m.frozenFast.Store(true)
		}
		return 0
	}
	// Any sync that leaves the table in the mutable write-only lazy state
	// (write-batch syncs as well as mutable unordered iteration/sort syncs) must
	// exit with headroom for the next dirty tail so a subsequent point read or
	// Freeze() never resizes/rehashes either hash table.
	reserveNextDirtyBatch := !m.frozen && m.lazyLatest && !m.hasPointReaders.Load()
	start := m.latestIndexedCount
	if start <= 0 || start > m.count {
		m.latest.clear()
		m.latest64.clear()
		start = 0
	}
	built := m.count - start
	if built > 0 {
		active := m.entries[:m.count]
		hasBatchWidths := start == 0 && eagerWriteTransition && m.count > m.batchReserveStart && m.count <= m.batchReserveEnd
		var (
			genericCount     int
			u64Count         int
			batchGenericSeen int
			batchU64Seen     int
			genericHint      int
			u64Hint          int
		)
		for i := start; i < m.count; i++ {
			if active[i].keyLen == appendOnlyInlineKeyLen {
				u64Count++
				if hasBatchWidths && i >= m.batchReserveStart {
					batchU64Seen++
				}
			} else {
				genericCount++
				if hasBatchWidths && i >= m.batchReserveStart {
					batchGenericSeen++
				}
			}
		}
		if start == 0 && eagerWriteTransition {
			// Eager first hash-index build (e.g., exhausting 256 sorted runs mid-batch
			// before reaching 4,096 entries): use exact per-width counts when an active
			// batch slice is available, and for count-only reservations or configured
			// capacities size each present width using the remaining reserved entries
			// rather than extrapolating from the sorted-run prefix.
			totalHint := m.eagerLatestIndexBuildHintLocked()
			if hasBatchWidths {
				remBatchGeneric := m.batchReserveGeneric - batchGenericSeen
				if remBatchGeneric < 0 {
					remBatchGeneric = 0
				}
				remBatchU64 := m.batchReserveU64 - batchU64Seen
				if remBatchU64 < 0 {
					remBatchU64 = 0
				}
				outerRem := 0
				if totalHint > m.batchReserveEnd {
					outerRem = totalHint - m.batchReserveEnd
				}
				if genericCount > 0 {
					genericHint = addClampedAppendOnlyEagerHint(genericCount, remBatchGeneric, outerRem)
				}
				if u64Count > 0 {
					u64Hint = addClampedAppendOnlyEagerHint(u64Count, remBatchU64, outerRem)
				}
			} else {
				remHint := 0
				if totalHint > built {
					remHint = totalHint - built
				}
				if genericCount > 0 {
					genericHint = addClampedAppendOnlyEagerHint(genericCount, remHint, 0)
				}
				if u64Count > 0 {
					u64Hint = addClampedAppendOnlyEagerHint(u64Count, remHint, 0)
				}
			}
			if m.latest.len() == 0 && genericHint > 0 {
				m.latest.reserve(genericHint)
			}
			if m.latest64.len() == 0 && u64Hint > 0 {
				m.latest64.reserve(u64Hint)
			}
		} else if start > 0 || built < AppendOnlyLazyLatestMaxDirtyEntries {
			// Lazy incremental or sub-batch sync: size any previously absent index
			// strictly from its own dirty entries rather than the table's overall
			// entry-buffer reservation.
			genericHint = genericCount
			u64Hint = u64Count
			if m.latest.len() == 0 && genericHint > 0 {
				m.latest.reserve(genericHint)
			}
			if m.latest64.len() == 0 && u64Hint > 0 {
				m.latest64.reserve(u64Hint)
			}
		} else {
			// Lazy/frozen full rebuild across >= AppendOnlyLazyLatestMaxDirtyEntries
			// entries (e.g., crossing appendOnlySortedRunMaxCount after long sorted
			// runs): keep initial allocation hints bounded by
			// appendOnlyLatestIndexMaxReserve so duplicate-heavy histories do not
			// over-allocate multi-MiB slot tables, letting each index grow
			// organically with distinct keys.
			cappedHint := m.latestIndexReserveHintLocked(m.count)
			genericHint = appendOnlyScaleHintForWidth(cappedHint, genericCount, built)
			u64Hint = appendOnlyScaleHintForWidth(cappedHint, u64Count, built)
		}
		keyChunks := m.keyArena.chunks
		extKeys := m.extKeys
		for i := start; i < m.count; i++ {
			k := appendOnlyEntryKeyFrom(&active[i], keyChunks, extKeys)
			if k64, ok := appendOnlyKeyU64(k); ok {
				m.latest64.set(k64, i, u64Hint)
				continue
			}
			m.latest.set(active, keyChunks, extKeys, k, i, genericHint)
		}
		m.latestIndexBuiltEntries.Add(uint64(built))
	}
	if reserveNextDirtyBatch {
		m.reserveLazyLatestHeadroomLocked()
	}
	m.latestIndexedCount = m.count
	m.latestDirty = false
	m.clearSnapshotLocked()
	if m.frozen {
		m.frozenFast.Store(true)
	}
	return built
}

func (m *AppendOnly) updateLatestIndexLocked(key []byte, idx int) {
	m.updateLatestIndexWithHashLocked(key, 0, false, idx)
}

func (m *AppendOnly) updateLatestIndexWithHashLocked(key []byte, keyHash uint64, hasHash bool, idx int) {
	if idx < 0 || idx >= m.count {
		return
	}
	if !m.latestDirty && idx == m.latestIndexedCount {
		m.latestIndexedCount = idx + 1
	}
	if k64, ok := appendOnlyKeyU64(key); ok {
		hint := 0
		if m.latest64.len() == 0 {
			hint = m.eagerFirstWidthReserveHintLocked(idx, true)
		}
		m.latest64.set(k64, idx, hint)
		return
	}
	hint := 0
	if m.latest.len() == 0 {
		hint = m.eagerFirstWidthReserveHintLocked(idx, false)
	}
	if hasHash {
		m.latest.setWithHash(m.entries[:m.count], m.keyArena.chunks, m.extKeys, key, keyHash, idx, hint)
		return
	}
	m.latest.set(m.entries[:m.count], m.keyArena.chunks, m.extKeys, key, idx, hint)
}

func (m *AppendOnly) registerBorrowedValChunkLocked(chunk []byte, end uint64) (uint32, bool) {
	if len(chunk) == 0 || end > uint64(len(chunk)) {
		return 0, false
	}
	n := len(m.borrowedValChunks)
	if n > 0 {
		last := m.borrowedValChunks[n-1]
		if len(last) > 0 && &last[0] == &chunk[0] && end <= uint64(len(last)) {
			return uint32(n - 1), true
		}
	}
	if n >= int(appendOnlyValLocIdxMask) {
		return 0, false
	}
	m.borrowedValChunks = append(m.borrowedValChunks, chunk)
	return uint32(n), true
}

func (m *AppendOnly) appendEntryCoreLocked(key, value []byte, ptr page.ValuePtr, flags byte, revision page.EntryRevision, steal bool, borrowValue bool) (idx int, ent *appendOnlyEntry, storedKey []byte) {
	if m.count == len(m.entries) {
		if m.count < cap(m.entries) {
			m.entries = m.entries[:cap(m.entries)]
		} else {
			nextCap := appendOnlyNextCapacity(len(m.entries))
			if nextCap < m.baseEntriesLen {
				nextCap = m.baseEntriesLen
			}
			m.growEntriesLocked(nextCap, true)
		}
	}
	idx = m.count
	m.count++
	ent = &m.entries[idx]

	var (
		keyLoc uint32
		keyOff uint32
		keyLen uint32
	)
	if n := len(key); n > 0 {
		keyLen = uint32(n)
		if steal {
			extIdx := uint32(len(m.extKeys))
			m.extKeys = append(m.extKeys, key)
			keyLoc = appendOnlyKeyLocExtBit | extIdx
			storedKey = key
		} else {
			chunkIdx, off, dst := m.keyArena.allocLoc(n)
			copy(dst, key)
			keyLoc = chunkIdx
			keyOff = off
			storedKey = dst
		}
	} else {
		storedKey = appendOnlyEmptyKey
	}

	var (
		valLocLow uint32
		valOff    uint32
		valLen    uint32
	)
	if flags&node.FlagTombstone != 0 {
		ptr = page.ValuePtr{}
	} else if n := len(value); n > 0 {
		valLen = uint32(n)
		useExt := (steal || borrowValue) && len(m.extVals) < int(appendOnlyValLocIdxMask)
		if useExt {
			extIdx := uint32(len(m.extVals))
			m.extVals = append(m.extVals, value)
			valLocLow = appendOnlyValLocExtBit | extIdx
		} else {
			chunkIdx, off, dst := m.valueArena.allocLoc(n)
			copy(dst, value)
			valLocLow = chunkIdx
			valOff = off
		}
	}

	*ent = appendOnlyEntry{
		ptr:      ptr,
		revision: revision,
		keyLoc:   keyLoc,
		keyOff:   keyOff,
		keyLen:   keyLen,
		valLoc:   (uint32(flags) << appendOnlyValLocFlagsShift) | valLocLow,
		valOff:   valOff,
		valLen:   valLen,
	}
	if flags&node.FlagPointer != 0 {
		m.hasPointers.Store(true)
	}
	m.sizeBytes += int64(len(storedKey) + entryValueSizeLen(flags, int(valLen)))
	return idx, ent, storedKey
}

func (m *AppendOnly) appendEntryBorrowedChunkCoreLocked(key []byte, chunk []byte, valOff uint32, valLen uint32, fallbackValue []byte, ptr page.ValuePtr, flags byte, revision page.EntryRevision) (idx int, ent *appendOnlyEntry, storedKey []byte) {
	if m.count == len(m.entries) {
		if m.count < cap(m.entries) {
			m.entries = m.entries[:cap(m.entries)]
		} else {
			nextCap := appendOnlyNextCapacity(len(m.entries))
			if nextCap < m.baseEntriesLen {
				nextCap = m.baseEntriesLen
			}
			m.growEntriesLocked(nextCap, true)
		}
	}
	idx = m.count
	m.count++
	ent = &m.entries[idx]

	var (
		keyLoc uint32
		keyOff uint32
		keyLen uint32
	)
	if n := len(key); n > 0 {
		keyLen = uint32(n)
		chunkIdx, off, dst := m.keyArena.allocLoc(n)
		copy(dst, key)
		keyLoc = chunkIdx
		keyOff = off
		storedKey = dst
	} else {
		storedKey = appendOnlyEmptyKey
	}

	var (
		valLocLow  uint32
		storedOff  uint32
		storedVLen uint32
	)
	if flags&node.FlagTombstone != 0 {
		ptr = page.ValuePtr{}
	} else if valLen > 0 {
		storedVLen = valLen
		if chunkIdx, ok := m.registerBorrowedValChunkLocked(chunk, uint64(valOff)+uint64(valLen)); ok {
			valLocLow = appendOnlyValLocBorrowedChunkBit | chunkIdx
			storedOff = valOff
		} else if len(chunk) > 0 && uint64(valOff)+uint64(valLen) <= uint64(len(chunk)) {
			sub := chunk[valOff : valOff+valLen : valOff+valLen]
			if len(m.extVals) < int(appendOnlyValLocIdxMask) {
				extIdx := uint32(len(m.extVals))
				m.extVals = append(m.extVals, sub)
				valLocLow = appendOnlyValLocExtBit | extIdx
			} else {
				vChunkIdx, vOff, dst := m.valueArena.allocLoc(int(valLen))
				copy(dst, sub)
				valLocLow = vChunkIdx
				storedOff = vOff
			}
		} else if len(fallbackValue) > 0 {
			storedVLen = uint32(len(fallbackValue))
			vChunkIdx, vOff, dst := m.valueArena.allocLoc(len(fallbackValue))
			copy(dst, fallbackValue)
			valLocLow = vChunkIdx
			storedOff = vOff
		} else {
			storedVLen = 0
		}
	} else if len(fallbackValue) > 0 {
		storedVLen = uint32(len(fallbackValue))
		vChunkIdx, vOff, dst := m.valueArena.allocLoc(len(fallbackValue))
		copy(dst, fallbackValue)
		valLocLow = vChunkIdx
		storedOff = vOff
	}

	*ent = appendOnlyEntry{
		ptr:      ptr,
		revision: revision,
		keyLoc:   keyLoc,
		keyOff:   keyOff,
		keyLen:   keyLen,
		valLoc:   (uint32(flags) << appendOnlyValLocFlagsShift) | valLocLow,
		valOff:   storedOff,
		valLen:   storedVLen,
	}
	if flags&node.FlagPointer != 0 {
		m.hasPointers.Store(true)
	}
	m.sizeBytes += int64(len(storedKey) + entryValueSizeLen(flags, int(storedVLen)))
	return idx, ent, storedKey
}

func (m *AppendOnly) appendEntryBorrowedChunkTrustedOrderedLocked(key []byte, chunk []byte, valOff uint32, valLen uint32, fallbackValue []byte, ptr page.ValuePtr, flags byte, revision page.EntryRevision) *appendOnlyEntry {
	idx, ent, k := m.appendEntryBorrowedChunkCoreLocked(key, chunk, valOff, valLen, fallbackValue, ptr, flags, revision)
	m.lastIdx = idx
	m.lastKey = k
	m.hasLast = true
	return ent
}

func (m *AppendOnly) appendEntryBorrowedChunkWithHashLocked(key []byte, chunk []byte, valOff uint32, valLen uint32, fallbackValue []byte, ptr page.ValuePtr, flags byte, revision page.EntryRevision, keyHash uint64, hasHash bool) *appendOnlyEntry {
	idx, ent, k := m.appendEntryBorrowedChunkCoreLocked(key, chunk, valOff, valLen, fallbackValue, ptr, flags, revision)
	return m.finalizeAppendedEntryLocked(idx, ent, k, keyHash, hasHash)
}

func (m *AppendOnly) appendEntryBorrowedChunkLocked(key []byte, chunk []byte, valOff uint32, valLen uint32, fallbackValue []byte, ptr page.ValuePtr, flags byte, revision page.EntryRevision) *appendOnlyEntry {
	return m.appendEntryBorrowedChunkWithHashLocked(key, chunk, valOff, valLen, fallbackValue, ptr, flags, revision, 0, false)
}

func (m *AppendOnly) appendEntryKeyPartsLocked(first, second []byte, flags byte) *appendOnlyEntry {
	if m.count == len(m.entries) {
		nextCap := appendOnlyNextCapacity(len(m.entries))
		if nextCap < m.baseEntriesLen {
			nextCap = m.baseEntriesLen
		}
		m.growEntriesLocked(nextCap, true)
	}
	idx := m.count
	m.count++
	ent := &m.entries[idx]

	var (
		keyLoc    uint32
		keyOff    uint32
		keyLen    uint32
		storedKey []byte
	)
	if total := len(first) + len(second); total > 0 {
		chunkIdx, off, dst := m.keyArena.allocLoc(total)
		n := copy(dst, first)
		copy(dst[n:], second)
		keyLoc = chunkIdx
		keyOff = off
		keyLen = uint32(total)
		storedKey = dst
	} else {
		storedKey = appendOnlyEmptyKey
	}

	*ent = appendOnlyEntry{
		revision: page.LegacyEntryRevision,
		keyLoc:   keyLoc,
		keyOff:   keyOff,
		keyLen:   keyLen,
		valLoc:   uint32(flags) << appendOnlyValLocFlagsShift,
	}
	m.sizeBytes += int64(len(storedKey) + entryValueSizeLen(flags, 0))
	return m.finalizeAppendedEntryLocked(idx, ent, storedKey, 0, false)
}

func (m *AppendOnly) finalizeAppendedEntryLocked(idx int, ent *appendOnlyEntry, k []byte, keyHash uint64, hasHash bool) *appendOnlyEntry {
	if !m.hasLast {
		m.lastIdx = idx
		m.lastKey = k
		m.hasLast = true
		return ent
	}
	if m.ordered {
		cmp := bytes.Compare(k, m.lastKey)
		if cmp > 0 {
			m.lastIdx = idx
			m.lastKey = k
			return ent
		}
		m.ordered = false
		m.initSortedRunsAfterOrderBreakLocked(idx)
		return ent
	}
	if len(m.sortedRuns) > 0 {
		m.extendSortedRunsLocked(idx, k)
		return ent
	}
	if m.lazyLatest && !m.hasPointReaders.Load() {
		m.latestDirty = m.latestIndexedCount < m.count
		if m.count-m.latestIndexedCount >= AppendOnlyLazyLatestMaxDirtyEntries {
			m.syncLatestIndexLocked()
		}
		m.clearSnapshotLocked()
		return ent
	}
	if m.latestDirty {
		m.syncLatestIndexLocked()
	} else {
		m.updateLatestIndexWithHashLocked(k, keyHash, hasHash, idx)
	}
	m.clearSnapshotLocked()
	return ent
}

func (m *AppendOnly) appendEntryLocked(key, value []byte, ptr page.ValuePtr, flags byte, revision page.EntryRevision, steal bool, borrowValue bool) *appendOnlyEntry {
	return m.appendEntryWithHashLocked(key, value, ptr, flags, revision, steal, borrowValue, 0, false)
}

func (m *AppendOnly) appendEntryWithHashLocked(key, value []byte, ptr page.ValuePtr, flags byte, revision page.EntryRevision, steal bool, borrowValue bool, keyHash uint64, hasHash bool) *appendOnlyEntry {
	idx, ent, k := m.appendEntryCoreLocked(key, value, ptr, flags, revision, steal, borrowValue)
	return m.finalizeAppendedEntryLocked(idx, ent, k, keyHash, hasHash)
}

func (m *AppendOnly) appendEntryTrustedOrderedLocked(key, value []byte, ptr page.ValuePtr, flags byte, revision page.EntryRevision, steal bool, borrowValue bool) *appendOnlyEntry {
	idx, ent, k := m.appendEntryCoreLocked(key, value, ptr, flags, revision, steal, borrowValue)
	m.lastIdx = idx
	m.lastKey = k
	m.hasLast = true
	return ent
}

func (m *AppendOnly) Set(key, value []byte) {
	m.SetEntry(key, value, page.ValuePtr{}, node.FlagInline)
}

func (m *AppendOnly) SetSteal(key, value []byte) {
	m.SetEntrySteal(key, value, page.ValuePtr{}, node.FlagInline)
}

func (m *AppendOnly) SetEntry(key, value []byte, ptr page.ValuePtr, flags byte) {
	m.SetEntryWithRevision(key, value, ptr, flags, page.LegacyEntryRevision)
}

func (m *AppendOnly) SetEntryWithRevision(key, value []byte, ptr page.ValuePtr, flags byte, revision page.EntryRevision) {
	m.mu.Lock()
	m.appendEntryLocked(key, value, ptr, flags, revision, false, false)
	m.mu.Unlock()
}

// SetEntryWithRevisionHash is like SetEntryWithRevision but accepts a
// precomputed xxhash.Sum64(key) to avoid re-hashing key when updating the
// unordered latest-key hash index.
func (m *AppendOnly) SetEntryWithRevisionHash(key, value []byte, ptr page.ValuePtr, flags byte, revision page.EntryRevision, keyHash uint64) {
	m.mu.Lock()
	m.appendEntryWithHashLocked(key, value, ptr, flags, revision, false, false, keyHash, true)
	m.mu.Unlock()
}

func (m *AppendOnly) SetEntrySteal(key, value []byte, ptr page.ValuePtr, flags byte) {
	m.SetEntryStealWithRevision(key, value, ptr, flags, page.LegacyEntryRevision)
}

func (m *AppendOnly) SetEntryStealWithRevision(key, value []byte, ptr page.ValuePtr, flags byte, revision page.EntryRevision) {
	m.mu.Lock()
	m.appendEntryLocked(key, value, ptr, flags, revision, true, false)
	m.mu.Unlock()
}

// SetEntryStealWithRevisionHash is like SetEntryStealWithRevision but accepts a
// precomputed xxhash.Sum64(key).
func (m *AppendOnly) SetEntryStealWithRevisionHash(key, value []byte, ptr page.ValuePtr, flags byte, revision page.EntryRevision, keyHash uint64) {
	m.mu.Lock()
	m.appendEntryWithHashLocked(key, value, ptr, flags, revision, true, false, keyHash, true)
	m.mu.Unlock()
}

// SetInlineNilKeyParts stores an inline entry with a nil value and a key built
// from first+second. The key is copied into table-owned storage so callers can
// reuse or mutate both input slices after the call.
func (m *AppendOnly) SetInlineNilKeyParts(first, second []byte) {
	m.mu.Lock()
	m.appendEntryKeyPartsLocked(first, second, node.FlagInline)
	m.mu.Unlock()
}

func (m *AppendOnly) SetEntryBorrowValue(key, value []byte, ptr page.ValuePtr, flags byte) {
	m.SetEntryBorrowValueWithRevision(key, value, ptr, flags, page.LegacyEntryRevision)
}

func (m *AppendOnly) SetEntryBorrowValueWithRevision(key, value []byte, ptr page.ValuePtr, flags byte, revision page.EntryRevision) {
	m.mu.Lock()
	m.appendEntryLocked(key, value, ptr, flags, revision, false, true)
	m.mu.Unlock()
}

// SetEntryBorrowValueWithRevisionHash is like SetEntryBorrowValueWithRevision
// but accepts a precomputed xxhash.Sum64(key).
func (m *AppendOnly) SetEntryBorrowValueWithRevisionHash(key, value []byte, ptr page.ValuePtr, flags byte, revision page.EntryRevision, keyHash uint64) {
	m.mu.Lock()
	m.appendEntryWithHashLocked(key, value, ptr, flags, revision, false, true, keyHash, true)
	m.mu.Unlock()
}

// ApplyCopyEntryFunc appends n entries under a single mutex acquisition and
// entry-slice reservation, copying each key and value into table-owned storage.
func (m *AppendOnly) ApplyCopyEntryFunc(n int, entryAt func(int) (key, value []byte, ptr page.ValuePtr, flags byte)) {
	if m == nil || n <= 0 || entryAt == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.reserveAdditionalEntriesLocked(n)
	for i := 0; i < n; i++ {
		key, value, ptr, flags := entryAt(i)
		m.appendEntryLocked(key, value, ptr, flags, page.LegacyEntryRevision, false, false)
	}
}

// HasAnySortedLiveFunc reports whether any key returned by keyAt(0..n-1)
// (which must be in ascending byte order) currently exists as a non-tombstone
// entry in m. When m is ordered and keyAt(0) is strictly greater than m's
// maximum key, this completes in O(1) under a single read lock.
func (m *AppendOnly) HasAnySortedLiveFunc(n int, keyAt func(int) []byte) bool {
	if m == nil || n <= 0 || keyAt == nil {
		return false
	}
	m.mu.RLock()
	m.noteMutablePointReaderRLocked()
	if m.count == 0 {
		m.mu.RUnlock()
		return false
	}
	if m.ordered && m.hasLast && bytes.Compare(keyAt(0), m.lastKey) > 0 {
		m.mu.RUnlock()
		return false
	}
	if m.ordered || len(m.sortedRuns) > 0 || !m.latestDirty {
		for i := 0; i < n; i++ {
			if ent := m.lookupEntryLocked(keyAt(i)); ent != nil && ent.flags()&node.FlagTombstone == 0 {
				m.mu.RUnlock()
				return true
			}
		}
		m.mu.RUnlock()
		return false
	}
	m.mu.RUnlock()
	for i := 0; i < n; i++ {
		if _, _, flags, found := m.GetEntry(keyAt(i)); found && flags&node.FlagTombstone == 0 {
			return true
		}
	}
	return false
}

func (m *AppendOnly) Delete(key []byte) {
	m.SetEntry(key, nil, page.ValuePtr{}, node.FlagTombstone)
}

func (m *AppendOnly) DeleteSteal(key []byte) {
	m.SetEntrySteal(key, nil, page.ValuePtr{}, node.FlagTombstone)
}

// DeleteWithRevisionHash stores a tombstone using a precomputed xxhash.Sum64(key).
func (m *AppendOnly) DeleteWithRevisionHash(key []byte, revision page.EntryRevision, keyHash uint64) {
	m.SetEntryWithRevisionHash(key, nil, page.ValuePtr{}, node.FlagTombstone, revision, keyHash)
}

// DeleteStealWithRevisionHash steals key to store a tombstone using a precomputed xxhash.Sum64(key).
func (m *AppendOnly) DeleteStealWithRevisionHash(key []byte, revision page.EntryRevision, keyHash uint64) {
	m.SetEntryStealWithRevisionHash(key, nil, page.ValuePtr{}, node.FlagTombstone, revision, keyHash)
}

// DeleteKeyParts stores a tombstone whose key is built from first+second and
// copied into table-owned storage.
func (m *AppendOnly) DeleteKeyParts(first, second []byte) {
	m.mu.Lock()
	m.appendEntryKeyPartsLocked(first, second, node.FlagTombstone)
	m.mu.Unlock()
}

func (m *AppendOnly) PutWithCallback(key, value []byte, cb func(k, v []byte) error) error {
	k := cloneBytes(key)
	v := cloneBytes(value)
	if cb != nil {
		if err := cb(k, v); err != nil {
			return err
		}
	}
	m.mu.Lock()
	m.appendEntryLocked(k, v, page.ValuePtr{}, node.FlagInline, page.LegacyEntryRevision, true, false)
	m.mu.Unlock()
	return nil
}

func (m *AppendOnly) DeleteWithCallback(key []byte, cb func(k, v []byte) error) error {
	k := cloneBytes(key)
	if cb != nil {
		if err := cb(k, nil); err != nil {
			return err
		}
	}
	m.mu.Lock()
	m.appendEntryLocked(k, nil, page.ValuePtr{}, node.FlagTombstone, page.LegacyEntryRevision, true, false)
	m.mu.Unlock()
	return nil
}

func (m *AppendOnly) ApplyStealSortedBatch(entries []batchpkg.Entry, onKey func(key []byte)) {
	m.applyStealBatch(entries, onKey, false)
}

func (m *AppendOnly) ApplyStealSortedBatchTrusted(entries []batchpkg.Entry, onKey func(key []byte)) {
	m.applyStealBatch(entries, onKey, true)
}

func appendOnlyBatchEntryPayload(op batchpkg.Entry, storeInlinePtrValues bool) (value []byte, ptr page.ValuePtr, flags byte) {
	return batchEntryPayload(op, storeInlinePtrValues)
}

func (m *AppendOnly) canAppendTrustedSortedBatchLocked(entries []batchpkg.Entry) bool {
	if len(entries) == 0 || len(entries[0].Key) == 0 || !m.ordered {
		return false
	}
	return m.canAppendTrustedSortedFirstKeyLocked(entries[0].Key)
}

func (m *AppendOnly) canAppendTrustedSortedFirstKeyLocked(firstKey []byte) bool {
	if len(firstKey) == 0 || !m.ordered {
		return false
	}
	if m.count == 0 || !m.hasLast {
		return true
	}
	return bytes.Compare(firstKey, m.lastKey) > 0
}

type appendOnlyBorrowChunkMatch struct {
	full       []byte
	base       uintptr
	length     uintptr
	chunkIdx   uint32
	registered bool
}

func (m *AppendOnly) matchBorrowChunkLocked(
	borrowChunks [][]byte,
	cached *appendOnlyBorrowChunkMatch,
	value []byte,
) (chunkIdx uint32, off uint32, ok bool) {
	vlen := len(value)
	if vlen == 0 || len(borrowChunks) == 0 {
		return 0, 0, false
	}
	const maxUint32 = uintptr(^uint32(0))
	if uintptr(vlen) > maxUint32 {
		return 0, 0, false
	}
	vptr := uintptr(unsafe.Pointer(unsafe.SliceData(value)))
	if cached.registered && vptr >= cached.base {
		delta := vptr - cached.base
		if delta <= cached.length && uintptr(vlen) <= cached.length-delta && delta <= maxUint32 {
			return cached.chunkIdx, uint32(delta), true
		}
	}
	for i := range borrowChunks {
		c := borrowChunks[i]
		if cap(c) == 0 {
			continue
		}
		full := c[:cap(c)]
		base := uintptr(unsafe.Pointer(unsafe.SliceData(full)))
		if vptr < base {
			continue
		}
		delta := vptr - base
		fullLen := uintptr(len(full))
		if delta > fullLen || uintptr(vlen) > fullLen-delta || delta > maxUint32 {
			continue
		}
		idx, regOK := m.registerBorrowedValChunkLocked(full, uint64(delta)+uint64(vlen))
		if !regOK {
			return 0, 0, false
		}
		*cached = appendOnlyBorrowChunkMatch{
			full:       full,
			base:       base,
			length:     fullLen,
			chunkIdx:   idx,
			registered: true,
		}
		return idx, uint32(delta), true
	}
	return 0, 0, false
}

func (m *AppendOnly) appendEntryRegisteredBorrowedChunkCoreLocked(key []byte, chunkIdx uint32, valOff uint32, valLen uint32, ptr page.ValuePtr, flags byte, revision page.EntryRevision) (idx int, ent *appendOnlyEntry, storedKey []byte) {
	if m.count == len(m.entries) {
		if m.count < cap(m.entries) {
			m.entries = m.entries[:cap(m.entries)]
		} else {
			nextCap := appendOnlyNextCapacity(len(m.entries))
			if nextCap < m.baseEntriesLen {
				nextCap = m.baseEntriesLen
			}
			m.growEntriesLocked(nextCap, true)
		}
	}
	idx = m.count
	m.count++
	ent = &m.entries[idx]

	var (
		keyLoc uint32
		keyOff uint32
		keyLen uint32
	)
	if n := len(key); n > 0 {
		keyLen = uint32(n)
		kChunkIdx, kOff, dst := m.keyArena.allocLoc(n)
		copy(dst, key)
		keyLoc = kChunkIdx
		keyOff = kOff
		storedKey = dst
	} else {
		storedKey = appendOnlyEmptyKey
	}

	var (
		valLocLow  uint32
		storedOff  uint32
		storedVLen uint32
	)
	if flags&node.FlagTombstone != 0 {
		ptr = page.ValuePtr{}
	} else if valLen > 0 {
		valLocLow = appendOnlyValLocBorrowedChunkBit | chunkIdx
		storedOff = valOff
		storedVLen = valLen
	}

	*ent = appendOnlyEntry{
		ptr:      ptr,
		revision: revision,
		keyLoc:   keyLoc,
		keyOff:   keyOff,
		keyLen:   keyLen,
		valLoc:   (uint32(flags) << appendOnlyValLocFlagsShift) | valLocLow,
		valOff:   storedOff,
		valLen:   storedVLen,
	}
	if flags&node.FlagPointer != 0 {
		m.hasPointers.Store(true)
	}
	m.sizeBytes += int64(len(storedKey) + entryValueSizeLen(flags, int(storedVLen)))
	return idx, ent, storedKey
}

func (m *AppendOnly) appendEntryRegisteredBorrowedChunkTrustedOrderedLocked(key []byte, chunkIdx uint32, valOff uint32, valLen uint32, ptr page.ValuePtr, flags byte, revision page.EntryRevision) *appendOnlyEntry {
	idx, ent, k := m.appendEntryRegisteredBorrowedChunkCoreLocked(key, chunkIdx, valOff, valLen, ptr, flags, revision)
	m.lastIdx = idx
	m.lastKey = k
	m.hasLast = true
	return ent
}

func (m *AppendOnly) appendEntryRegisteredBorrowedChunkWithHashLocked(key []byte, chunkIdx uint32, valOff uint32, valLen uint32, ptr page.ValuePtr, flags byte, revision page.EntryRevision, keyHash uint64, hasHash bool) *appendOnlyEntry {
	idx, ent, k := m.appendEntryRegisteredBorrowedChunkCoreLocked(key, chunkIdx, valOff, valLen, ptr, flags, revision)
	return m.finalizeAppendedEntryLocked(idx, ent, k, keyHash, hasHash)
}

func (m *AppendOnly) appendEntryRegisteredBorrowedChunkLocked(key []byte, chunkIdx uint32, valOff uint32, valLen uint32, ptr page.ValuePtr, flags byte, revision page.EntryRevision) *appendOnlyEntry {
	return m.appendEntryRegisteredBorrowedChunkWithHashLocked(key, chunkIdx, valOff, valLen, ptr, flags, revision, 0, false)
}

func (m *AppendOnly) ApplyCopySortedBatchTrusted(entries []batchpkg.Entry, borrowValues bool, storeInlinePtrValues bool, onKey func(key []byte)) bool {
	if len(entries) == 0 {
		return false
	}
	borrowedValues := false
	m.mu.Lock()
	trustedOrdered := m.canAppendTrustedSortedBatchLocked(entries)
	m.reserveBatchEntriesLocked(entries, trustedOrdered)
	for i := range entries {
		op := entries[i]
		value, ptr, flags := appendOnlyBatchEntryPayload(op, storeInlinePtrValues)
		borrowValue := borrowValues && len(value) > 0
		if borrowValue {
			borrowedValues = true
		}
		if trustedOrdered {
			m.appendEntryTrustedOrderedLocked(op.Key, value, ptr, flags, op.Revision, false, borrowValue)
		} else {
			m.appendEntryLocked(op.Key, value, ptr, flags, op.Revision, false, borrowValue)
		}
		if onKey != nil {
			onKey(op.Key)
		}
	}
	m.clearBatchWidthReserveLocked()
	m.mu.Unlock()
	return borrowedValues
}

func (m *AppendOnly) ApplyCopySortedBatchFromChunksTrusted(entries []batchpkg.Entry, borrowChunks [][]byte, storeInlinePtrValues bool, onKey func(key []byte)) bool {
	if len(entries) == 0 {
		return false
	}
	borrowedValues := false
	m.mu.Lock()
	trustedOrdered := m.canAppendTrustedSortedBatchLocked(entries)
	m.reserveBatchEntriesLocked(entries, trustedOrdered)
	var cached appendOnlyBorrowChunkMatch
	for i := range entries {
		op := entries[i]
		value, ptr, flags := appendOnlyBatchEntryPayload(op, storeInlinePtrValues)
		if len(value) > 0 {
			borrowedValues = true
			if chunkIdx, off, ok := m.matchBorrowChunkLocked(borrowChunks, &cached, value); ok {
				if trustedOrdered {
					m.appendEntryRegisteredBorrowedChunkTrustedOrderedLocked(op.Key, chunkIdx, off, uint32(len(value)), ptr, flags, op.Revision)
				} else {
					m.appendEntryRegisteredBorrowedChunkLocked(op.Key, chunkIdx, off, uint32(len(value)), ptr, flags, op.Revision)
				}
				if onKey != nil {
					onKey(op.Key)
				}
				continue
			}
		}
		borrowValue := len(value) > 0
		if trustedOrdered {
			m.appendEntryTrustedOrderedLocked(op.Key, value, ptr, flags, op.Revision, false, borrowValue)
		} else {
			m.appendEntryLocked(op.Key, value, ptr, flags, op.Revision, false, borrowValue)
		}
		if onKey != nil {
			onKey(op.Key)
		}
	}
	m.clearBatchWidthReserveLocked()
	m.mu.Unlock()
	return borrowedValues
}

func (m *AppendOnly) ApplyIndexedBatchFromChunks(
	entries []batchpkg.Entry,
	idxs []int,
	hashes []uint64,
	hasHashes bool,
	trustedSorted bool,
	borrowChunks [][]byte,
	storeInlinePtrValues bool,
) (borrowed bool) {
	if m == nil || len(idxs) == 0 {
		return false
	}
	m.mu.Lock()
	trustedOrdered := trustedSorted && m.canAppendTrustedSortedFirstKeyLocked(entries[idxs[0]].Key)
	m.reserveIndexedBatchEntriesLocked(entries, idxs, trustedOrdered)
	var cached appendOnlyBorrowChunkMatch
	if trustedOrdered {
		for _, idx := range idxs {
			op := entries[idx]
			value, ptr, flags := appendOnlyBatchEntryPayload(op, storeInlinePtrValues)
			if len(value) > 0 {
				borrowed = true
				if chunkIdx, off, ok := m.matchBorrowChunkLocked(borrowChunks, &cached, value); ok {
					m.appendEntryRegisteredBorrowedChunkTrustedOrderedLocked(op.Key, chunkIdx, off, uint32(len(value)), ptr, flags, op.Revision)
					continue
				}
				m.appendEntryTrustedOrderedLocked(op.Key, value, ptr, flags, op.Revision, false, true)
				continue
			}
			m.appendEntryTrustedOrderedLocked(op.Key, value, ptr, flags, op.Revision, false, false)
		}
	} else {
		for _, idx := range idxs {
			op := entries[idx]
			value, ptr, flags := appendOnlyBatchEntryPayload(op, storeInlinePtrValues)
			var keyHash uint64
			useHash := hasHashes && idx < len(hashes)
			if useHash {
				keyHash = hashes[idx]
			}
			if len(value) > 0 {
				borrowed = true
				if chunkIdx, off, ok := m.matchBorrowChunkLocked(borrowChunks, &cached, value); ok {
					m.appendEntryRegisteredBorrowedChunkWithHashLocked(op.Key, chunkIdx, off, uint32(len(value)), ptr, flags, op.Revision, keyHash, useHash)
					continue
				}
				m.appendEntryWithHashLocked(op.Key, value, ptr, flags, op.Revision, false, true, keyHash, useHash)
				continue
			}
			m.appendEntryWithHashLocked(op.Key, value, ptr, flags, op.Revision, false, false, keyHash, useHash)
		}
	}
	m.clearBatchWidthReserveLocked()
	m.mu.Unlock()
	return borrowed
}

func (m *AppendOnly) ApplyIndexedBatch(
	entries []batchpkg.Entry,
	idxs []int,
	hashes []uint64,
	hasHashes bool,
	trustedSorted bool,
	borrowValues bool,
	copyValue func([]byte) []byte,
	storeInlinePtrValues bool,
) (borrowed bool) {
	if m == nil || len(idxs) == 0 {
		return false
	}
	m.mu.Lock()
	trustedOrdered := trustedSorted && m.canAppendTrustedSortedFirstKeyLocked(entries[idxs[0]].Key)
	m.reserveIndexedBatchEntriesLocked(entries, idxs, trustedOrdered)
	if trustedOrdered {
		for _, idx := range idxs {
			op := entries[idx]
			value, ptr, flags := appendOnlyBatchEntryPayload(op, storeInlinePtrValues)
			borrowValue := false
			if len(value) > 0 {
				if borrowValues {
					borrowValue = true
					borrowed = true
				} else if copyValue != nil {
					if copied := copyValue(value); len(copied) == len(value) {
						value = copied
						borrowValue = true
					}
				}
			}
			m.appendEntryTrustedOrderedLocked(op.Key, value, ptr, flags, op.Revision, false, borrowValue)
		}
	} else {
		for _, idx := range idxs {
			op := entries[idx]
			value, ptr, flags := appendOnlyBatchEntryPayload(op, storeInlinePtrValues)
			borrowValue := false
			if len(value) > 0 {
				if borrowValues {
					borrowValue = true
					borrowed = true
				} else if copyValue != nil {
					if copied := copyValue(value); len(copied) == len(value) {
						value = copied
						borrowValue = true
					}
				}
			}
			var keyHash uint64
			useHash := hasHashes && idx < len(hashes)
			if useHash {
				keyHash = hashes[idx]
			}
			m.appendEntryWithHashLocked(op.Key, value, ptr, flags, op.Revision, false, borrowValue, keyHash, useHash)
		}
	}
	m.clearBatchWidthReserveLocked()
	m.mu.Unlock()
	return borrowed
}

func (m *AppendOnly) ApplyIndexedBatchWithValueChunkCopier(
	entries []batchpkg.Entry,
	idxs []int,
	hashes []uint64,
	hasHashes bool,
	trustedSorted bool,
	copyValue func([]byte) (chunk []byte, off uint32, length uint32),
	storeInlinePtrValues bool,
) (copiedValues bool) {
	if m == nil || len(idxs) == 0 {
		return false
	}
	m.mu.Lock()
	trustedOrdered := trustedSorted && m.canAppendTrustedSortedFirstKeyLocked(entries[idxs[0]].Key)
	m.reserveIndexedBatchEntriesLocked(entries, idxs, trustedOrdered)
	if trustedOrdered {
		for _, idx := range idxs {
			op := entries[idx]
			value, ptr, flags := appendOnlyBatchEntryPayload(op, storeInlinePtrValues)
			var (
				chunk  []byte
				valOff uint32
				valLen uint32
			)
			if len(value) > 0 && copyValue != nil {
				c, off, n := copyValue(value)
				if int(n) == len(value) && uint64(off)+uint64(n) <= uint64(len(c)) {
					chunk, valOff, valLen = c, off, n
					copiedValues = true
				}
			}
			m.appendEntryBorrowedChunkTrustedOrderedLocked(op.Key, chunk, valOff, valLen, value, ptr, flags, op.Revision)
		}
	} else {
		for _, idx := range idxs {
			op := entries[idx]
			value, ptr, flags := appendOnlyBatchEntryPayload(op, storeInlinePtrValues)
			var (
				chunk  []byte
				valOff uint32
				valLen uint32
			)
			if len(value) > 0 && copyValue != nil {
				c, off, n := copyValue(value)
				if int(n) == len(value) && uint64(off)+uint64(n) <= uint64(len(c)) {
					chunk, valOff, valLen = c, off, n
					copiedValues = true
				}
			}
			var keyHash uint64
			useHash := hasHashes && idx < len(hashes)
			if useHash {
				keyHash = hashes[idx]
			}
			m.appendEntryBorrowedChunkWithHashLocked(op.Key, chunk, valOff, valLen, value, ptr, flags, op.Revision, keyHash, useHash)
		}
	}
	m.clearBatchWidthReserveLocked()
	m.mu.Unlock()
	return copiedValues
}

func (m *AppendOnly) ApplyCopySelectedSortedBatchTrusted(entries []batchpkg.Entry, selectors []int, selector int, count int, firstKey []byte, borrowValues bool, storeInlinePtrValues bool, onKey func(key []byte)) bool {
	if count <= 0 {
		return false
	}
	borrowedValues := false
	m.mu.Lock()
	trustedOrdered := m.canAppendTrustedSortedFirstKeyLocked(firstKey)
	m.reserveSelectedBatchEntriesLocked(entries, selectors, selector, count, trustedOrdered)
	for i := range entries {
		if i >= len(selectors) || selectors[i] != selector {
			continue
		}
		op := entries[i]
		value, ptr, flags := appendOnlyBatchEntryPayload(op, storeInlinePtrValues)
		borrowValue := borrowValues && len(value) > 0
		if borrowValue {
			borrowedValues = true
		}
		if trustedOrdered {
			m.appendEntryTrustedOrderedLocked(op.Key, value, ptr, flags, op.Revision, false, borrowValue)
		} else {
			m.appendEntryLocked(op.Key, value, ptr, flags, op.Revision, false, borrowValue)
		}
		if onKey != nil {
			onKey(op.Key)
		}
	}
	m.clearBatchWidthReserveLocked()
	m.mu.Unlock()
	return borrowedValues
}

func (m *AppendOnly) ApplyCopySortedBatchWithValueCopierTrusted(entries []batchpkg.Entry, copyValue func(value []byte) []byte, storeInlinePtrValues bool, onKey func(key []byte)) bool {
	if len(entries) == 0 {
		return false
	}
	copiedValues := false
	m.mu.Lock()
	trustedOrdered := m.canAppendTrustedSortedBatchLocked(entries)
	m.reserveBatchEntriesLocked(entries, trustedOrdered)
	for i := range entries {
		op := entries[i]
		value, ptr, flags := appendOnlyBatchEntryPayload(op, storeInlinePtrValues)
		borrowValue := false
		if len(value) > 0 && copyValue != nil {
			if copied := copyValue(value); len(copied) == len(value) {
				value = copied
				borrowValue = true
				copiedValues = true
			}
		}
		if trustedOrdered {
			m.appendEntryTrustedOrderedLocked(op.Key, value, ptr, flags, op.Revision, false, borrowValue)
		} else {
			m.appendEntryLocked(op.Key, value, ptr, flags, op.Revision, false, borrowValue)
		}
		if onKey != nil {
			onKey(op.Key)
		}
	}
	m.clearBatchWidthReserveLocked()
	m.mu.Unlock()
	return copiedValues
}

func (m *AppendOnly) ApplyCopySortedBatchWithValueChunkCopierTrusted(entries []batchpkg.Entry, copyValue func(value []byte) (chunk []byte, off uint32, length uint32), storeInlinePtrValues bool, onKey func(key []byte)) bool {
	if len(entries) == 0 {
		return false
	}
	copiedValues := false
	m.mu.Lock()
	trustedOrdered := m.canAppendTrustedSortedBatchLocked(entries)
	m.reserveBatchEntriesLocked(entries, trustedOrdered)
	for i := range entries {
		op := entries[i]
		value, ptr, flags := appendOnlyBatchEntryPayload(op, storeInlinePtrValues)
		var (
			chunk  []byte
			valOff uint32
			valLen uint32
		)
		if len(value) > 0 && copyValue != nil {
			c, off, n := copyValue(value)
			if int(n) == len(value) && uint64(off)+uint64(n) <= uint64(len(c)) {
				chunk, valOff, valLen = c, off, n
				copiedValues = true
			}
		}
		if trustedOrdered {
			m.appendEntryBorrowedChunkTrustedOrderedLocked(op.Key, chunk, valOff, valLen, value, ptr, flags, op.Revision)
		} else {
			m.appendEntryBorrowedChunkLocked(op.Key, chunk, valOff, valLen, value, ptr, flags, op.Revision)
		}
		if onKey != nil {
			onKey(op.Key)
		}
	}
	m.clearBatchWidthReserveLocked()
	m.mu.Unlock()
	return copiedValues
}

func (m *AppendOnly) ApplyCopySelectedSortedBatchWithValueChunkCopierTrusted(entries []batchpkg.Entry, selectors []int, selector int, count int, firstKey []byte, copyValue func(value []byte) (chunk []byte, off uint32, length uint32), storeInlinePtrValues bool, onKey func(key []byte)) bool {
	if count <= 0 {
		return false
	}
	copiedValues := false
	m.mu.Lock()
	trustedOrdered := m.canAppendTrustedSortedFirstKeyLocked(firstKey)
	m.reserveSelectedBatchEntriesLocked(entries, selectors, selector, count, trustedOrdered)
	for i := range entries {
		if i >= len(selectors) || selectors[i] != selector {
			continue
		}
		op := entries[i]
		value, ptr, flags := appendOnlyBatchEntryPayload(op, storeInlinePtrValues)
		var (
			chunk  []byte
			valOff uint32
			valLen uint32
		)
		if len(value) > 0 && copyValue != nil {
			c, off, n := copyValue(value)
			if int(n) == len(value) && uint64(off)+uint64(n) <= uint64(len(c)) {
				chunk, valOff, valLen = c, off, n
				copiedValues = true
			}
		}
		if trustedOrdered {
			m.appendEntryBorrowedChunkTrustedOrderedLocked(op.Key, chunk, valOff, valLen, value, ptr, flags, op.Revision)
		} else {
			m.appendEntryBorrowedChunkLocked(op.Key, chunk, valOff, valLen, value, ptr, flags, op.Revision)
		}
		if onKey != nil {
			onKey(op.Key)
		}
	}
	m.clearBatchWidthReserveLocked()
	m.mu.Unlock()
	return copiedValues
}

func (m *AppendOnly) ApplyCopySelectedSortedBatchWithValueCopierTrusted(entries []batchpkg.Entry, selectors []int, selector int, count int, firstKey []byte, copyValue func(value []byte) []byte, storeInlinePtrValues bool, onKey func(key []byte)) bool {
	if count <= 0 {
		return false
	}
	copiedValues := false
	m.mu.Lock()
	trustedOrdered := m.canAppendTrustedSortedFirstKeyLocked(firstKey)
	m.reserveSelectedBatchEntriesLocked(entries, selectors, selector, count, trustedOrdered)
	for i := range entries {
		if i >= len(selectors) || selectors[i] != selector {
			continue
		}
		op := entries[i]
		value, ptr, flags := appendOnlyBatchEntryPayload(op, storeInlinePtrValues)
		borrowValue := false
		if len(value) > 0 && copyValue != nil {
			if copied := copyValue(value); len(copied) == len(value) {
				value = copied
				borrowValue = true
				copiedValues = true
			}
		}
		if trustedOrdered {
			m.appendEntryTrustedOrderedLocked(op.Key, value, ptr, flags, op.Revision, false, borrowValue)
		} else {
			m.appendEntryLocked(op.Key, value, ptr, flags, op.Revision, false, borrowValue)
		}
		if onKey != nil {
			onKey(op.Key)
		}
	}
	m.clearBatchWidthReserveLocked()
	m.mu.Unlock()
	return copiedValues
}

func (m *AppendOnly) ApplyStealEntryFunc(count int, emit func(i int) (key, value []byte, ptr page.ValuePtr, flags byte, err error)) error {
	if count <= 0 {
		return nil
	}
	if emit == nil {
		return errors.New("memtable: nil entry emitter")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.reserveAdditionalEntriesLocked(count)
	for i := 0; i < count; i++ {
		key, value, ptr, flags, err := emit(i)
		if err != nil {
			return err
		}
		m.appendEntryLocked(key, value, ptr, flags, page.LegacyEntryRevision, true, false)
	}
	return nil
}

func (m *AppendOnly) ApplyStealEntryFuncWithRevision(count int, emit func(i int) (key, value []byte, ptr page.ValuePtr, flags byte, revision page.EntryRevision, err error)) error {
	if count <= 0 {
		return nil
	}
	if emit == nil {
		return errors.New("memtable: nil entry emitter")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.reserveAdditionalEntriesLocked(count)
	for i := 0; i < count; i++ {
		key, value, ptr, flags, revision, err := emit(i)
		if err != nil {
			return err
		}
		m.appendEntryLocked(key, value, ptr, flags, revision, true, false)
	}
	return nil
}

func (m *AppendOnly) applyStealBatch(entries []batchpkg.Entry, onKey func(key []byte), trustedOrder bool) {
	m.mu.Lock()
	trustedOrdered := trustedOrder && m.canAppendTrustedSortedBatchLocked(entries)
	m.reserveBatchEntriesLocked(entries, trustedOrdered)
	for i := range entries {
		op := entries[i]
		switch {
		case op.Type == batchpkg.OpDelete:
			if trustedOrdered {
				m.appendEntryTrustedOrderedLocked(op.Key, nil, page.ValuePtr{}, node.FlagTombstone, op.Revision, true, false)
			} else {
				m.appendEntryLocked(op.Key, nil, page.ValuePtr{}, node.FlagTombstone, op.Revision, true, false)
			}
		case op.IsPtr:
			if trustedOrdered {
				m.appendEntryTrustedOrderedLocked(op.Key, op.Value, op.ValuePtr, node.FlagPointer, op.Revision, true, false)
			} else {
				m.appendEntryLocked(op.Key, op.Value, op.ValuePtr, node.FlagPointer, op.Revision, true, false)
			}
		default:
			if trustedOrdered {
				m.appendEntryTrustedOrderedLocked(op.Key, op.Value, page.ValuePtr{}, node.FlagInline, op.Revision, true, false)
			} else {
				m.appendEntryLocked(op.Key, op.Value, page.ValuePtr{}, node.FlagInline, op.Revision, true, false)
			}
		}
		if onKey != nil {
			onKey(op.Key)
		}
	}
	m.clearBatchWidthReserveLocked()
	m.mu.Unlock()
}

func (m *AppendOnly) orderedLookupEntryLocked(key []byte) *appendOnlyEntry {
	if !m.ordered || m.count == 0 {
		return nil
	}
	active := m.entries[:m.count]
	if key64, ok := appendOnlyKeyU64(key); ok && len(m.orderedKey64) == len(active) {
		idx := sort.Search(len(m.orderedKey64), func(i int) bool {
			return m.orderedKey64[i] >= key64
		})
		if idx >= len(active) || m.orderedKey64[idx] != key64 {
			return nil
		}
		return &active[idx]
	}
	keyChunks := m.keyArena.chunks
	extKeys := m.extKeys
	idx := sort.Search(len(active), func(i int) bool {
		return bytes.Compare(appendOnlyEntryKeyView(&active[i], keyChunks, extKeys), key) >= 0
	})
	if idx >= len(active) {
		return nil
	}
	ent := &active[idx]
	if int(ent.keyLen) != len(key) || !bytes.Equal(appendOnlyEntryKeyView(ent, keyChunks, extKeys), key) {
		return nil
	}
	return ent
}

func (m *AppendOnly) getEntryFrozen(key []byte) ([]byte, page.ValuePtr, byte, page.EntryRevision, bool, bool) {
	return m.getEntryFrozenWithHash(key, 0, false)
}

func (m *AppendOnly) getEntryFrozenWithHash(key []byte, keyHash uint64, hasHash bool) ([]byte, page.ValuePtr, byte, page.EntryRevision, bool, bool) {
	if m == nil {
		return nil, page.ValuePtr{}, 0, page.LegacyEntryRevision, false, true
	}
	if m.ordered {
		ent := m.orderedLookupEntryLocked(key)
		if ent == nil {
			return nil, page.ValuePtr{}, 0, page.LegacyEntryRevision, false, true
		}
		return m.entryValueLocked(ent), ent.ptr, ent.flags(), ent.revision, true, true
	}
	if len(m.sortedRuns) > 0 {
		ent := m.lookupSortedRunsEntryLocked(key)
		if ent == nil {
			return nil, page.ValuePtr{}, 0, page.LegacyEntryRevision, false, true
		}
		return m.entryValueLocked(ent), ent.ptr, ent.flags(), ent.revision, true, true
	}
	if m.latestDirty {
		return nil, page.ValuePtr{}, 0, page.LegacyEntryRevision, false, false
	}
	if k64, ok := appendOnlyKeyU64(key); ok && m.latest64.len() > 0 {
		if idx, ok := m.latest64.get(k64); ok && idx >= 0 && idx < m.count {
			ent := &m.entries[idx]
			if bytes.Equal(m.entryKeyLocked(ent), key) {
				return m.entryValueLocked(ent), ent.ptr, ent.flags(), ent.revision, true, true
			}
		}
	}
	var (
		idx int
		ok  bool
	)
	if hasHash {
		idx, ok = m.latest.getWithHash(m.entries[:m.count], m.keyArena.chunks, m.extKeys, key, keyHash)
	} else {
		idx, ok = m.latest.get(m.entries[:m.count], m.keyArena.chunks, m.extKeys, key)
	}
	if ok {
		ent := &m.entries[idx]
		return m.entryValueLocked(ent), ent.ptr, ent.flags(), ent.revision, true, true
	}
	return nil, page.ValuePtr{}, 0, page.LegacyEntryRevision, false, true
}

func (m *AppendOnly) Get(key []byte) ([]byte, bool, bool) {
	if m.frozenFast.Load() {
		val, _, flags, _, found, ok := m.getEntryFrozen(key)
		if ok {
			if !found {
				return nil, false, false
			}
			if flags&node.FlagTombstone != 0 {
				return nil, true, true
			}
			return val, false, true
		}
	}
	for {
		m.mu.RLock()
		m.noteMutablePointReaderRLocked()
		if ent := m.orderedLookupEntryLocked(key); ent != nil {
			deleted := ent.flags()&node.FlagTombstone != 0
			val := m.entryValueLocked(ent)
			m.mu.RUnlock()
			if deleted {
				return nil, true, true
			}
			return val, false, true
		}
		if m.ordered {
			m.mu.RUnlock()
			return nil, false, false
		}

		if len(m.sortedRuns) > 0 {
			if ent := m.lookupSortedRunsEntryLocked(key); ent != nil {
				deleted := ent.flags()&node.FlagTombstone != 0
				val := m.entryValueLocked(ent)
				m.mu.RUnlock()
				if deleted {
					return nil, true, true
				}
				return val, false, true
			}
			m.mu.RUnlock()
			return nil, false, false
		}

		if !m.latestDirty {
			if k64, ok := appendOnlyKeyU64(key); ok && m.latest64.len() > 0 {
				if idx, ok := m.latest64.get(k64); ok && idx >= 0 && idx < m.count {
					ent := &m.entries[idx]
					if bytes.Equal(m.entryKeyLocked(ent), key) {
						deleted := ent.flags()&node.FlagTombstone != 0
						val := m.entryValueLocked(ent)
						m.mu.RUnlock()
						if deleted {
							return nil, true, true
						}
						return val, false, true
					}
				}
			}
			if idx, ok := m.latest.get(m.entries[:m.count], m.keyArena.chunks, m.extKeys, key); ok {
				ent := &m.entries[idx]
				deleted := ent.flags()&node.FlagTombstone != 0
				val := m.entryValueLocked(ent)
				m.mu.RUnlock()
				if deleted {
					return nil, true, true
				}
				return val, false, true
			}
			m.mu.RUnlock()
			return nil, false, false
		}
		m.mu.RUnlock()

		// Unordered but dirty: sync only the bounded unindexed tail.
		m.mu.Lock()
		if !m.ordered && m.latestDirty {
			if !m.frozen {
				m.hasPointReaders.Store(true)
			}
			m.syncLatestIndexLocked()
		}
		m.mu.Unlock()
	}
}

// GetWithHash is like Get but accepts a precomputed xxhash.Sum64(key).
func (m *AppendOnly) GetWithHash(key []byte, keyHash uint64) ([]byte, bool, bool) {
	val, _, flags, _, found := m.getEntryWithRevision(key, keyHash, true)
	if !found {
		return nil, false, false
	}
	if flags&node.FlagTombstone != 0 {
		return nil, true, true
	}
	return val, false, true
}

func (m *AppendOnly) GetEntry(key []byte) ([]byte, page.ValuePtr, byte, bool) {
	val, ptr, flags, _, found := m.GetEntryWithRevision(key)
	return val, ptr, flags, found
}

// GetEntryWithHash is like GetEntry but accepts a precomputed xxhash.Sum64(key).
func (m *AppendOnly) GetEntryWithHash(key []byte, keyHash uint64) ([]byte, page.ValuePtr, byte, bool) {
	val, ptr, flags, _, found := m.GetEntryWithRevisionHash(key, keyHash)
	return val, ptr, flags, found
}

func (m *AppendOnly) lookupEntryLocked(key []byte) *appendOnlyEntry {
	return m.lookupEntryWithHashLocked(key, 0, false)
}

func (m *AppendOnly) lookupEntryWithHashLocked(key []byte, keyHash uint64, hasHash bool) *appendOnlyEntry {
	if ent := m.orderedLookupEntryLocked(key); ent != nil {
		return ent
	}
	if m.ordered {
		return nil
	}
	if len(m.sortedRuns) > 0 {
		return m.lookupSortedRunsEntryLocked(key)
	}
	if m.latestDirty {
		return nil
	}
	if k64, ok := appendOnlyKeyU64(key); ok && m.latest64.len() > 0 {
		if idx, ok := m.latest64.get(k64); ok && idx >= 0 && idx < m.count {
			ent := &m.entries[idx]
			if bytes.Equal(m.entryKeyLocked(ent), key) {
				return ent
			}
		}
	}
	var (
		idx int
		ok  bool
	)
	if hasHash {
		idx, ok = m.latest.getWithHash(m.entries[:m.count], m.keyArena.chunks, m.extKeys, key, keyHash)
	} else {
		idx, ok = m.latest.get(m.entries[:m.count], m.keyArena.chunks, m.extKeys, key)
	}
	if ok {
		return &m.entries[idx]
	}
	return nil
}

func (m *AppendOnly) GetEntryWithRevision(key []byte) ([]byte, page.ValuePtr, byte, page.EntryRevision, bool) {
	return m.getEntryWithRevision(key, 0, false)
}

// GetEntryWithRevisionHash is like GetEntryWithRevision but accepts a
// precomputed xxhash.Sum64(key) to avoid re-hashing key on unordered hash
// index lookups.
func (m *AppendOnly) GetEntryWithRevisionHash(key []byte, keyHash uint64) ([]byte, page.ValuePtr, byte, page.EntryRevision, bool) {
	return m.getEntryWithRevision(key, keyHash, true)
}

func (m *AppendOnly) getEntryWithRevision(key []byte, keyHash uint64, hasHash bool) ([]byte, page.ValuePtr, byte, page.EntryRevision, bool) {
	if m.frozenFast.Load() {
		val, ptr, flags, revision, found, ok := m.getEntryFrozenWithHash(key, keyHash, hasHash)
		if ok {
			return val, ptr, flags, revision, found
		}
	}
	for {
		m.mu.RLock()
		m.noteMutablePointReaderRLocked()
		if ent := m.lookupEntryWithHashLocked(key, keyHash, hasHash); ent != nil {
			val := m.entryValueLocked(ent)
			ptr := ent.ptr
			flags := ent.flags()
			revision := ent.revision
			m.mu.RUnlock()
			return val, ptr, flags, revision, true
		}
		if m.ordered || len(m.sortedRuns) > 0 || !m.latestDirty {
			m.mu.RUnlock()
			return nil, page.ValuePtr{}, 0, page.LegacyEntryRevision, false
		}
		m.mu.RUnlock()

		// Unordered but dirty: sync only the bounded unindexed tail.
		m.mu.Lock()
		if !m.ordered && m.latestDirty {
			if !m.frozen {
				m.hasPointReaders.Store(true)
			}
			m.syncLatestIndexLocked()
		}
		m.mu.Unlock()
	}
}

func appendOnlyEntryInRange(ent *appendOnlyEntry, keyChunks, extKeys [][]byte, start, end []byte) bool {
	if ent == nil {
		return false
	}
	key := appendOnlyEntryKeyFrom(ent, keyChunks, extKeys)
	return bytes.Compare(key, start) >= 0 && (end == nil || bytes.Compare(key, end) < 0)
}

func (m *AppendOnly) seekGEEntryLocked(start, end []byte) *appendOnlyEntry {
	if m.count == 0 || (end != nil && bytes.Compare(start, end) >= 0) {
		return nil
	}
	active := m.entries[:m.count]
	keyChunks := m.keyArena.chunks
	extKeys := m.extKeys
	if m.ordered {
		idx := sort.Search(len(active), func(i int) bool {
			return bytes.Compare(appendOnlyEntryKeyFrom(&active[i], keyChunks, extKeys), start) >= 0
		})
		if idx < len(active) && appendOnlyEntryInRange(&active[idx], keyChunks, extKeys, start, end) {
			return &active[idx]
		}
		return nil
	}
	if len(m.sortedRuns) > 0 {
		var best *appendOnlyEntry
		bestRun := -1
		for runIdx, run := range m.sortedRuns {
			if !appendOnlySortedRunValid(run, len(active)) {
				continue
			}
			pos := sort.Search(run.end-run.start, func(i int) bool {
				return bytes.Compare(appendOnlyEntryKeyFrom(&active[run.start+i], keyChunks, extKeys), start) >= 0
			})
			if pos >= run.end-run.start {
				continue
			}
			ent := &active[run.start+pos]
			if !appendOnlyEntryInRange(ent, keyChunks, extKeys, start, end) {
				continue
			}
			if best == nil || bytes.Compare(appendOnlyEntryKeyFrom(ent, keyChunks, extKeys), appendOnlyEntryKeyFrom(best, keyChunks, extKeys)) < 0 ||
				(bytes.Equal(appendOnlyEntryKeyFrom(ent, keyChunks, extKeys), appendOnlyEntryKeyFrom(best, keyChunks, extKeys)) && runIdx > bestRun) {
				best, bestRun = ent, runIdx
			}
		}
		return best
	}
	// The unordered fallback keeps only a latest-key hash index. Scan those
	// indices without allocating; exact-start hits remain O(1) in GetAt's common
	// commit-then-read path, while arbitrary successors remain correct.
	var best *appendOnlyEntry
	consider := func(idx int) {
		if idx < 0 || idx >= len(active) {
			return
		}
		ent := &active[idx]
		if !appendOnlyEntryInRange(ent, keyChunks, extKeys, start, end) {
			return
		}
		if best == nil || bytes.Compare(appendOnlyEntryKeyFrom(ent, keyChunks, extKeys), appendOnlyEntryKeyFrom(best, keyChunks, extKeys)) < 0 {
			best = ent
		}
	}
	m.latest.forEach(consider)
	m.latest64.forEach(func(_ uint64, idx int) {
		consider(idx)
	})
	return best
}

func (m *AppendOnly) SeekGE(start, end []byte) ([]byte, []byte, page.ValuePtr, byte, page.EntryRevision, bool) {
	if end != nil && bytes.Compare(start, end) >= 0 {
		return nil, nil, page.ValuePtr{}, 0, page.LegacyEntryRevision, false
	}
	if m.frozenFast.Load() {
		if val, ptr, flags, revision, found, _ := m.getEntryFrozen(start); found {
			return start, val, ptr, flags, revision, true
		}
	}
	for {
		m.mu.RLock()
		m.noteMutablePointReaderRLocked()
		if !m.ordered && len(m.sortedRuns) == 0 && m.latestDirty {
			m.mu.RUnlock()
			m.mu.Lock()
			if !m.ordered && len(m.sortedRuns) == 0 && m.latestDirty {
				if !m.frozen {
					m.hasPointReaders.Store(true)
				}
				m.syncLatestIndexLocked()
			}
			m.mu.Unlock()
			continue
		}
		ent := m.lookupEntryLocked(start)
		if ent == nil {
			ent = m.seekGEEntryLocked(start, end)
		}
		if ent == nil {
			m.mu.RUnlock()
			return nil, nil, page.ValuePtr{}, 0, page.LegacyEntryRevision, false
		}
		key, val, ptr, flags, revision := m.entryKeyLocked(ent), m.entryValueLocked(ent), ent.ptr, ent.flags(), ent.revision
		m.mu.RUnlock()
		if flags&node.FlagTombstone != 0 {
			return key, nil, page.ValuePtr{}, flags, revision, true
		}
		if flags&node.FlagPointer == 0 {
			ptr = page.ValuePtr{}
		}
		return key, val, ptr, flags, revision, true
	}
}

func (m *AppendOnly) Size() int64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.sizeBytes
}

func (m *AppendOnly) Len() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.count
}

// EntryCapacity reports the retained append-only entry-slot capacity.
func (m *AppendOnly) EntryCapacity() int {
	if m == nil {
		return 0
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return cap(m.entries)
}

// EntryBackingBytes reports the retained backing bytes for entry slots.
func (m *AppendOnly) EntryBackingBytes() int64 {
	if m == nil {
		return 0
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return int64(cap(m.entries)) * int64(unsafe.Sizeof(appendOnlyEntry{}))
}

// EntryBufferCapacityBytes sums the backing capacities directly held by active
// entry key/value slices. Callers must account for shared arenas separately;
// this is allocation-free and does not materialize an iterator snapshot.
func (m *AppendOnly) EntryBufferCapacityBytes() int64 {
	if m == nil {
		return 0
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	var total int64
	for i := 0; i < m.count; i++ {
		ent := &m.entries[i]
		if ent.keyLen > 0 {
			if ent.keyLoc&appendOnlyKeyLocExtBit != 0 {
				idx := ent.keyLoc & appendOnlyKeyLocIdxMask
				if int(idx) < len(m.extKeys) {
					total += int64(cap(m.extKeys[idx]))
				}
			} else {
				total += int64(ent.keyLen)
			}
		}
		if ent.valLen > 0 {
			if ent.valLoc&appendOnlyValLocExtBit != 0 {
				idx := ent.valLoc & appendOnlyValLocIdxMask
				if int(idx) < len(m.extVals) {
					total += int64(cap(m.extVals[idx]))
				}
			} else {
				total += int64(ent.valLen)
			}
		}
	}
	return total
}

// TrimEntryCapacity shrinks retained entry-slot backing while preserving active
// entries. It is intended for maintenance boundaries after a transient ingest
// spike has left a live append-only memtable with large unused capacity.
func (m *AppendOnly) TrimEntryCapacity(maxEntries int) (before, after int64) {
	if m == nil {
		return 0, 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.waitIteratorLeasesLocked()

	before = int64(cap(m.entries)) * int64(unsafe.Sizeof(appendOnlyEntry{}))
	if maxEntries < m.count {
		maxEntries = m.count
	}
	if maxEntries > 0 && maxEntries < appendOnlyMinInitialEntries {
		maxEntries = appendOnlyMinInitialEntries
	}
	if cap(m.entries) <= maxEntries {
		return before, before
	}

	prev := m.entries
	next := getAppendOnlyEntriesExact(maxEntries)
	copy(next, m.entries[:m.count])
	m.entries = next
	if m.baseEntriesLen > maxEntries {
		m.baseEntriesLen = maxEntries
	}
	m.snapshot = nil
	m.snapCount = 0
	putAppendOnlyEntries(prev)

	after = int64(cap(m.entries)) * int64(unsafe.Sizeof(appendOnlyEntry{}))
	return before, after
}

func (m *AppendOnly) Freeze() {
	m.mu.Lock()
	if m.frozen {
		m.mu.Unlock()
		return
	}
	m.frozen = true
	if !m.ordered && m.latestDirty {
		m.syncLatestIndexLocked()
	}
	m.buildOrderedKey64Locked()
	m.frozenFast.Store(true)
	m.mu.Unlock()
}

func (m *AppendOnly) buildOrderedKey64Locked() {
	if !m.ordered || m.count == 0 {
		m.orderedKey64 = m.orderedKey64[:0]
		return
	}
	for i := 0; i < m.count; i++ {
		if m.entries[i].keyLen != appendOnlyInlineKeyLen {
			m.orderedKey64 = m.orderedKey64[:0]
			return
		}
	}
	if cap(m.orderedKey64) < m.count {
		m.orderedKey64 = make([]uint64, m.count)
	} else {
		m.orderedKey64 = m.orderedKey64[:m.count]
	}
	keyChunks := m.keyArena.chunks
	extKeys := m.extKeys
	for i := 0; i < m.count; i++ {
		m.orderedKey64[i] = binary.BigEndian.Uint64(appendOnlyEntryKeyFrom(&m.entries[i], keyChunks, extKeys))
	}
}

func (m *AppendOnly) acquireIteratorLeaseLocked() {
	m.iteratorLeases.Add(1)
}

func (m *AppendOnly) releaseIteratorLease() {
	if m.iteratorLeases.Add(-1) == 0 && m.iteratorLeaseWaiters.Load() > 0 {
		m.iteratorLeaseMu.Lock()
		if m.iteratorLeases.Load() == 0 && m.iteratorLeaseCond != nil {
			m.iteratorLeaseCond.Broadcast()
		}
		m.iteratorLeaseMu.Unlock()
	}
}

func (m *AppendOnly) waitIteratorLeasesLocked() {
	if m.iteratorLeases.Load() == 0 {
		return
	}
	m.iteratorLeaseMu.Lock()
	if m.iteratorLeaseCond == nil {
		m.iteratorLeaseCond = sync.NewCond(&m.iteratorLeaseMu)
	}
	m.iteratorLeaseWaiters.Add(1)
	for m.iteratorLeases.Load() > 0 {
		m.iteratorLeaseCond.Wait()
	}
	m.iteratorLeaseWaiters.Add(-1)
	m.iteratorLeaseMu.Unlock()
}

func (m *AppendOnly) Reset() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.waitIteratorLeasesLocked()
	m.resetLockedWithPolicy(0, 0, appendOnlyResetRetainObserved)
}

// Release returns large internal buffers to package pools when the table is no
// longer needed. Unlike Reset, it does not retain warm capacity on the table
// itself, so callers should only use it for short-lived tables they will drop.
func (m *AppendOnly) Release() {
	m.release(true, true)
}

// ReleaseDropEntries releases the table without returning its entry backing
// slice to the package pool. Use this for cold paths where the caller does not
// expect near-term append-only reuse and wants to shed post-spike heap.
func (m *AppendOnly) ReleaseDropEntries() {
	m.release(false, true)
}

func (m *AppendOnly) release(poolEntries, clearConfig bool) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.waitIteratorLeasesLocked()

	entries := m.entries
	m.entries = nil
	m.baseEntriesLen = 0
	m.orderedKey64 = nil
	m.latest.drop()
	m.latest.relocated.Store(0)
	m.latest64.drop()
	m.latest64.relocated.Store(0)
	m.sortedRuns = nil
	m.runCursorBuf = nil
	m.runMergeBuf = nil
	m.snapshot = nil
	m.indexBuf = nil
	m.keyArena.reset()
	m.keyArena.dropRetained()
	m.valueArena.reset()
	m.valueArena.dropRetained()
	clear(m.borrowedValChunks)
	m.borrowedValChunks = nil
	clear(m.extKeys)
	m.extKeys = nil
	clear(m.extVals)
	m.extVals = nil
	m.count = 0
	m.latestIndexedCount = 0
	m.reserveHint = 0
	m.clearBatchWidthReserveLocked()
	m.snapCount = 0
	m.sizeBytes = 0
	m.latestIndexBuiltEntries.Store(0)
	m.ordered = true
	m.latestDirty = false
	m.hasPointReaders.Store(false)
	if clearConfig {
		m.lazyLatest = false
	}
	m.frozen = false
	m.frozenFast.Store(false)
	m.hasPointers.Store(false)
	m.hasLast = false
	m.lastIdx = -1
	m.lastKey = nil
	if poolEntries {
		putAppendOnlyEntries(entries)
	}
}

// ResetWithCapacity resets the memtable and, when needed, shrinks retained
// internal buffers toward the capacity-derived baseline. Unlike Reset, callers
// provide a capacity estimate so post-spike entry retention can decay.
func (m *AppendOnly) ResetWithCapacity(capacity, estimatedBytesPerEntry int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.waitIteratorLeasesLocked()
	m.resetLockedWithPolicy(capacity, estimatedBytesPerEntry, appendOnlyResetRetainObserved)
}

func (m *AppendOnly) resetLocked(capacity, estimatedBytesPerEntry int) {
	m.resetLockedWithPolicy(capacity, estimatedBytesPerEntry, appendOnlyResetRetainObserved)
}

// ResetWithCapacityHard resets and clamps retained internal buffers to the
// capacity-derived baseline (without carrying over recent spike cardinality).
func (m *AppendOnly) ResetWithCapacityHard(capacity, estimatedBytesPerEntry int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.waitIteratorLeasesLocked()
	m.resetLockedWithPolicy(capacity, estimatedBytesPerEntry, appendOnlyResetPreallocate)
}

// ResetWithCapacityLimit resets the table and bounds retained entry backing
// without allocating a replacement array. Use this when recycling an idle
// table; the first write or reservation prepares deferred backing.
func (m *AppendOnly) ResetWithCapacityLimit(capacity, estimatedBytesPerEntry int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.waitIteratorLeasesLocked()
	m.resetLockedWithPolicy(capacity, estimatedBytesPerEntry, appendOnlyResetLimitOnly)
}

// ResetDropEntries resets the table for reuse without retaining entry backing.
// The next write will allocate from the normal minimum append-only capacity.
func (m *AppendOnly) ResetDropEntries() {
	m.release(false, false)
}

type appendOnlyResetPolicy uint8

const (
	appendOnlyResetRetainObserved appendOnlyResetPolicy = iota
	appendOnlyResetPreallocate
	appendOnlyResetLimitOnly
)

func (m *AppendOnly) resetLockedWithPolicy(capacity, estimatedBytesPerEntry int, policy appendOnlyResetPolicy) {
	retainObserved := policy == appendOnlyResetRetainObserved
	desiredEntries := m.baseEntriesLen
	if capacity > 0 {
		desiredEntries = appendOnlyInitialEntriesForCapacity(capacity, estimatedBytesPerEntry)
		m.baseEntriesLen = desiredEntries
	}
	if desiredEntries <= 0 {
		desiredEntries = appendOnlyMinInitialEntries
	}

	oldCount := m.count
	maxRetainedEntries := appendOnlyMaxReuseEntries(desiredEntries)
	retainedEntries := desiredEntries
	if retainObserved && oldCount > retainedEntries {
		retainedEntries = oldCount
		if retainedEntries > maxRetainedEntries {
			retainedEntries = maxRetainedEntries
		}
	}
	if len(m.borrowedValChunks) > 0 {
		clear(m.borrowedValChunks)
		if !retainObserved || cap(m.borrowedValChunks) >= appendOnlyResetDropThresholdEntries {
			m.borrowedValChunks = nil
		} else {
			m.borrowedValChunks = m.borrowedValChunks[:0]
		}
	} else if !retainObserved {
		m.borrowedValChunks = nil
	}
	if len(m.extKeys) > 0 {
		clear(m.extKeys)
		if !retainObserved || cap(m.extKeys) >= appendOnlyResetDropThresholdEntries {
			m.extKeys = nil
		} else {
			m.extKeys = m.extKeys[:0]
		}
	} else if !retainObserved {
		m.extKeys = nil
	}
	if len(m.extVals) > 0 {
		clear(m.extVals)
		if !retainObserved || cap(m.extVals) >= appendOnlyResetDropThresholdEntries {
			m.extVals = nil
		} else {
			m.extVals = m.extVals[:0]
		}
	} else if !retainObserved {
		m.extVals = nil
	}
	m.keyArena.reset()
	m.valueArena.reset()
	if !retainObserved {
		m.keyArena.dropRetained()
		m.valueArena.dropRetained()
	}
	// Clear small hash tables in-place; drop large ones so they don't pin hash
	// tables after one-off spikes.
	if !retainObserved || (oldCount > 0 && oldCount >= appendOnlyResetDropThresholdEntries) || m.latest.cap() >= appendOnlyResetDropThresholdEntries*2 || m.latest64.cap() >= appendOnlyResetDropThresholdEntries*2 {
		m.latest.drop()
		m.latest64.drop()
	} else {
		m.latest.clear()
		m.latest64.clear()
	}
	m.latest.relocated.Store(0)
	m.latest64.relocated.Store(0)
	m.clearSortedRunsLocked()
	// Snapshot/index buffers are only needed for unordered memtables; drop large
	// ones on reset to keep post-spike memory bounded.
	if !retainObserved || (cap(m.snapshot) > 0 && cap(m.snapshot) >= appendOnlyResetDropThresholdEntries) {
		m.snapshot = nil
		m.snapCount = 0
	} else {
		m.clearSnapshotLocked()
	}
	if !retainObserved || (cap(m.indexBuf) > 0 && cap(m.indexBuf) >= appendOnlyResetDropThresholdEntries) {
		m.indexBuf = nil
	} else if m.indexBuf != nil {
		m.indexBuf = m.indexBuf[:0]
	}
	m.count = 0
	m.latestIndexedCount = 0
	m.reserveHint = 0
	m.clearBatchWidthReserveLocked()
	m.sizeBytes = 0
	m.latestIndexBuiltEntries.Store(0)
	m.orderedKey64 = m.orderedKey64[:0]
	m.ordered = true
	m.latestDirty = false
	m.hasPointReaders.Store(false)
	m.frozen = false
	m.frozenFast.Store(false)
	m.hasPointers.Store(false)
	m.hasLast = false
	m.lastIdx = -1
	m.lastKey = nil

	if !retainObserved {
		if policy == appendOnlyResetLimitOnly {
			if cap(m.entries) > retainedEntries {
				prev := m.entries
				m.entries = nil
				putAppendOnlyEntries(prev)
			}
			return
		}
		if cap(m.entries) != retainedEntries {
			prev := m.entries
			m.entries = getAppendOnlyEntriesExact(retainedEntries)
			putAppendOnlyEntries(prev)
			return
		}
		if len(m.entries) != retainedEntries {
			m.entries = m.entries[:retainedEntries]
		}
		return
	}

	// If the entry slice grew far beyond the configured baseline, shrink it.
	// This avoids permanently ratcheting heap high-water when a workload briefly
	// spikes in write volume (common during state-sync restore), while still
	// keeping the next steady-state cycle warm if we just observed a larger-but-
	// still-bounded mutable memtable.
	if cap(m.entries) > maxRetainedEntries {
		m.replaceEntriesSlice(retainedEntries)
		return
	}
	if cap(m.entries) < retainedEntries {
		m.replaceEntriesSlice(retainedEntries)
		return
	}
	reuseEntries := retainedEntries
	if cap(m.entries) <= maxRetainedEntries && cap(m.entries) > reuseEntries {
		reuseEntries = cap(m.entries)
	}
	if len(m.entries) != reuseEntries {
		m.entries = m.entries[:reuseEntries]
	}
}

func (m *AppendOnly) replaceEntriesSlice(length int) {
	m.replaceEntriesSliceWithPolicy(length, true)
}

func (m *AppendOnly) replaceEntriesSliceWithPolicy(length int, poolPrev bool) {
	if length < 0 {
		length = 0
	}
	prev := m.entries
	m.entries = getAppendOnlyEntries(length)
	if poolPrev {
		putAppendOnlyEntries(prev)
	}
}

func (m *AppendOnly) prepareLatestIndexForSortLocked() int {
	if len(m.sortedRuns) > 0 {
		m.rebuildLatestIndexLocked()
	} else if m.latestDirty {
		m.syncLatestIndexLocked()
	} else if m.latest.len() == 0 && m.latest64.len() == 0 {
		m.rebuildLatestIndexLocked()
	}
	return m.latest.len() + m.latest64.len()
}

func (m *AppendOnly) buildSortedLatestSnapshotLocked() []*appendOnlyEntry {
	if m.count == 0 {
		return nil
	}
	if m.ordered {
		return nil
	}
	if len(m.sortedRuns) > 0 {
		return m.buildSortedRunLatestSnapshotLocked()
	}
	if m.snapshot != nil && m.snapCount == m.count {
		return m.snapshot
	}
	need := m.prepareLatestIndexForSortLocked()
	active := m.entries[:m.count]
	snapshot := m.snapshot
	if m.latest.len() == 0 && m.latest64.len() > 0 {
		itemsPtr, items := getAppendOnlySortItems64(need)
		for _, slot := range m.latest64.slots {
			if slot.entryPlus1 != 0 {
				idx := slot.entryPlus1 - 1
				if idx >= 0 && idx < len(active) {
					items = append(items, appendOnlySortItem64{key: slot.hash, idx: idx})
				}
			}
		}
		sortAppendOnlySortItems64(items)
		if cap(snapshot) < len(items) {
			snapshot = make([]*appendOnlyEntry, len(items))
		} else {
			snapshot = snapshot[:len(items)]
		}
		for i, item := range items {
			snapshot[i] = &active[item.idx]
		}
		putAppendOnlySortItems64(itemsPtr, items)
		m.snapshot = snapshot
		m.snapCount = m.count
		return snapshot
	}

	itemsPtr, items := getAppendOnlySortItems(need)
	keyChunks := m.keyArena.chunks
	extKeys := m.extKeys
	for _, slot := range m.latest.slots {
		if slot.entryPlus1 != 0 {
			idx := slot.entryPlus1 - 1
			if idx >= 0 && idx < len(active) {
				items = append(items, appendOnlySortItem{
					key: appendOnlyEntryKeyFrom(&active[idx], keyChunks, extKeys),
					idx: idx,
				})
			}
		}
	}
	for _, slot := range m.latest64.slots {
		if slot.entryPlus1 != 0 {
			idx := slot.entryPlus1 - 1
			if idx >= 0 && idx < len(active) {
				items = append(items, appendOnlySortItem{
					key: appendOnlyEntryKeyFrom(&active[idx], keyChunks, extKeys),
					idx: idx,
				})
			}
		}
	}
	sortAppendOnlySortItems(items)
	if cap(snapshot) < len(items) {
		snapshot = make([]*appendOnlyEntry, len(items))
	} else {
		snapshot = snapshot[:len(items)]
	}
	for i, item := range items {
		snapshot[i] = &active[item.idx]
	}
	putAppendOnlySortItems(itemsPtr, items)
	m.snapshot = snapshot
	m.snapCount = m.count
	return snapshot
}

func (m *AppendOnly) buildMutableSortedIteratorEntriesLocked() []appendOnlyEntry {
	if m.count == 0 {
		m.clearSnapshotLocked()
		return getAppendOnlyIteratorEntries(0)
	}
	if len(m.sortedRuns) > 0 {
		entries := m.buildSortedRunIteratorEntriesLocked()
		m.clearSnapshotLocked()
		return entries
	}
	need := m.prepareLatestIndexForSortLocked()
	active := m.entries[:m.count]
	if m.latest.len() == 0 && m.latest64.len() > 0 {
		itemsPtr, items := getAppendOnlySortItems64(need)
		for _, slot := range m.latest64.slots {
			if slot.entryPlus1 != 0 {
				idx := slot.entryPlus1 - 1
				if idx >= 0 && idx < len(active) {
					items = append(items, appendOnlySortItem64{key: slot.hash, idx: idx})
				}
			}
		}
		sortAppendOnlySortItems64(items)
		entries := getAppendOnlyIteratorEntries(len(items))
		for i, item := range items {
			entries[i] = active[item.idx]
		}
		putAppendOnlySortItems64(itemsPtr, items)
		m.clearSnapshotLocked()
		return entries
	}

	itemsPtr, items := getAppendOnlySortItems(need)
	keyChunks := m.keyArena.chunks
	extKeys := m.extKeys
	for _, slot := range m.latest.slots {
		if slot.entryPlus1 != 0 {
			idx := slot.entryPlus1 - 1
			if idx >= 0 && idx < len(active) {
				items = append(items, appendOnlySortItem{
					key: appendOnlyEntryKeyFrom(&active[idx], keyChunks, extKeys),
					idx: idx,
				})
			}
		}
	}
	for _, slot := range m.latest64.slots {
		if slot.entryPlus1 != 0 {
			idx := slot.entryPlus1 - 1
			if idx >= 0 && idx < len(active) {
				items = append(items, appendOnlySortItem{
					key: appendOnlyEntryKeyFrom(&active[idx], keyChunks, extKeys),
					idx: idx,
				})
			}
		}
	}
	sortAppendOnlySortItems(items)
	entries := getAppendOnlyIteratorEntries(len(items))
	for i, item := range items {
		entries[i] = active[item.idx]
	}
	putAppendOnlySortItems(itemsPtr, items)
	m.clearSnapshotLocked()
	return entries
}

var appendOnlyIterStructPool = sync.Pool{
	New: func() any {
		return &appendOnlyIterator{}
	},
}

func acquireAppendOnlyIterator(pooled bool) *appendOnlyIterator {
	if pooled {
		it := appendOnlyIterStructPool.Get().(*appendOnlyIterator)
		*it = appendOnlyIterator{pooled: true}
		return it
	}
	return &appendOnlyIterator{}
}

func findAppendOnlyEntryRangeStart(view appendOnlyDataView, entries []appendOnlyEntry, start, end []byte, reverse bool) (int, bool) {
	n := len(entries)
	if n == 0 {
		return -1, false
	}
	if start != nil && end != nil && bytes.Compare(start, end) >= 0 {
		return -1, false
	}
	if !reverse {
		idx := 0
		if start != nil {
			lo, hi := 0, n
			for lo < hi {
				mid := int(uint(lo+hi) >> 1)
				if bytes.Compare(view.entryKey(&entries[mid]), start) >= 0 {
					hi = mid
				} else {
					lo = mid + 1
				}
			}
			idx = lo
		}
		if idx >= n {
			return -1, false
		}
		if end != nil && bytes.Compare(view.entryKey(&entries[idx]), end) >= 0 {
			return -1, false
		}
		return idx, true
	}
	idx := n - 1
	if end != nil {
		lo, hi := 0, n
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			if bytes.Compare(view.entryKey(&entries[mid]), end) >= 0 {
				hi = mid
			} else {
				lo = mid + 1
			}
		}
		idx = lo - 1
	}
	if idx < 0 {
		return -1, false
	}
	if start != nil && bytes.Compare(view.entryKey(&entries[idx]), start) < 0 {
		return -1, false
	}
	return idx, true
}

func findAppendOnlyPtrRangeStart(view appendOnlyDataView, entryPtrs []*appendOnlyEntry, start, end []byte, reverse bool) (int, bool) {
	n := len(entryPtrs)
	if n == 0 {
		return -1, false
	}
	if start != nil && end != nil && bytes.Compare(start, end) >= 0 {
		return -1, false
	}
	if !reverse {
		idx := 0
		if start != nil {
			lo, hi := 0, n
			for lo < hi {
				mid := int(uint(lo+hi) >> 1)
				ent := entryPtrs[mid]
				if ent == nil || bytes.Compare(view.entryKey(ent), start) >= 0 {
					hi = mid
				} else {
					lo = mid + 1
				}
			}
			idx = lo
		}
		if idx >= n {
			return -1, false
		}
		ent := entryPtrs[idx]
		if ent == nil {
			return -1, false
		}
		if end != nil && bytes.Compare(view.entryKey(ent), end) >= 0 {
			return -1, false
		}
		return idx, true
	}
	idx := n - 1
	if end != nil {
		lo, hi := 0, n
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			ent := entryPtrs[mid]
			if ent == nil || bytes.Compare(view.entryKey(ent), end) >= 0 {
				hi = mid
			} else {
				lo = mid + 1
			}
		}
		idx = lo - 1
	}
	if idx < 0 {
		return -1, false
	}
	ent := entryPtrs[idx]
	if ent == nil {
		return -1, false
	}
	if start != nil && bytes.Compare(view.entryKey(ent), start) < 0 {
		return -1, false
	}
	return idx, true
}

// HasPointerEntries reports whether this table has recorded any value-log
// pointer entry since creation or its last reset.
func (m *AppendOnly) HasPointerEntries() bool {
	if m == nil {
		return false
	}
	return m.hasPointers.Load()
}

func (m *AppendOnly) NewIterator(start, end []byte) iterator.UnsafeIterator {
	return m.newIterator(start, end, false, false, false)
}

func (m *AppendOnly) NewReverseIterator(start, end []byte) iterator.UnsafeIterator {
	return m.newIterator(start, end, true, false, false)
}

// NewIteratorIfNonEmpty returns a pooled forward iterator positioned in
// [start, end), or nil if no entry falls in [start, end). Callers must close
// the returned iterator at most once.
func (m *AppendOnly) NewIteratorIfNonEmpty(start, end []byte) iterator.UnsafeIterator {
	return m.newIterator(start, end, false, true, true)
}

// NewReverseIteratorIfNonEmpty returns a pooled reverse iterator positioned in
// [start, end), or nil if no entry falls in [start, end). Callers must close
// the returned iterator at most once.
func (m *AppendOnly) NewReverseIteratorIfNonEmpty(start, end []byte) iterator.UnsafeIterator {
	return m.newIterator(start, end, true, true, true)
}

func (m *AppendOnly) newIterator(start, end []byte, reverse, skipEmpty, pooled bool) iterator.UnsafeIterator {
	if skipEmpty && start != nil && end != nil && bytes.Compare(start, end) >= 0 {
		return nil
	}
	m.mu.RLock()
	if m.ordered {
		entries := m.entries[:m.count]
		view := m.dataViewLocked()
		if skipEmpty {
			idx, ok := findAppendOnlyEntryRangeStart(view, entries, start, end, reverse)
			if !ok {
				m.mu.RUnlock()
				return nil
			}
			ent := &entries[idx]
			it := acquireAppendOnlyIterator(pooled)
			it.view = view
			it.entries = entries
			it.idx = idx
			it.cur = ent
			it.curKey = view.entryKey(ent)
			it.start = start
			it.end = end
			it.mu = &m.mu
			it.reverse = reverse
			return it
		}
		it := acquireAppendOnlyIterator(pooled)
		it.view = view
		it.entries = entries
		it.start = start
		it.end = end
		it.mu = &m.mu
		it.reverse = reverse
		if reverse {
			it.seekToReverseEnd(end)
		} else if start != nil {
			it.Seek(start)
		} else {
			it.refresh()
		}
		return it
	}
	if m.frozen {
		if m.count == 0 {
			m.mu.RUnlock()
			if skipEmpty {
				return nil
			}
			it := acquireAppendOnlyIterator(pooled)
			it.start = start
			it.end = end
			it.reverse = reverse
			if reverse {
				it.idx = -1
			}
			return it
		}
		if m.snapshot != nil && m.snapCount == m.count {
			snapshotPtrs := m.snapshot
			view := m.dataViewLocked()
			if skipEmpty {
				idx, ok := findAppendOnlyPtrRangeStart(view, snapshotPtrs, start, end, reverse)
				if !ok {
					m.mu.RUnlock()
					return nil
				}
				m.acquireIteratorLeaseLocked()
				m.mu.RUnlock()
				ent := snapshotPtrs[idx]
				it := acquireAppendOnlyIterator(pooled)
				it.view = view
				it.entryPtrs = snapshotPtrs
				it.idx = idx
				it.cur = ent
				it.curKey = view.entryKey(ent)
				it.start = start
				it.end = end
				it.leaseOwner = m
				it.leaseHeld = true
				it.reverse = reverse
				return it
			}
			m.acquireIteratorLeaseLocked()
			m.mu.RUnlock()
			it := acquireAppendOnlyIterator(pooled)
			it.view = view
			it.entryPtrs = snapshotPtrs
			it.start = start
			it.end = end
			it.leaseOwner = m
			it.leaseHeld = true
			it.reverse = reverse
			if reverse {
				it.seekToReverseEnd(end)
			} else if start != nil {
				it.Seek(start)
			} else {
				it.refresh()
			}
			return it
		}
	}
	m.mu.RUnlock()

	// Unordered iterators need a sorted latest-key view. Frozen memtables can
	// share a cached pointer snapshot, while mutable memtables materialize a
	// per-iterator copy without pinning an extra shared []*entry snapshot.
	m.mu.Lock()
	if m.frozen {
		snapshotPtrs := m.buildSortedLatestSnapshotLocked()
		view := m.dataViewLocked()
		if skipEmpty {
			idx, ok := findAppendOnlyPtrRangeStart(view, snapshotPtrs, start, end, reverse)
			if !ok {
				m.mu.Unlock()
				return nil
			}
			m.acquireIteratorLeaseLocked()
			m.mu.Unlock()
			ent := snapshotPtrs[idx]
			it := acquireAppendOnlyIterator(pooled)
			it.view = view
			it.entryPtrs = snapshotPtrs
			it.idx = idx
			it.cur = ent
			it.curKey = view.entryKey(ent)
			it.start = start
			it.end = end
			it.leaseOwner = m
			it.leaseHeld = true
			it.reverse = reverse
			return it
		}
		m.acquireIteratorLeaseLocked()
		m.mu.Unlock()
		it := acquireAppendOnlyIterator(pooled)
		it.view = view
		it.entryPtrs = snapshotPtrs
		it.start = start
		it.end = end
		it.leaseOwner = m
		it.leaseHeld = true
		it.reverse = reverse
		if reverse {
			it.seekToReverseEnd(end)
		} else if start != nil {
			it.Seek(start)
		} else {
			it.refresh()
		}
		return it
	}
	entries := m.buildMutableSortedIteratorEntriesLocked()
	view := m.dataViewLocked()
	if skipEmpty {
		idx, ok := findAppendOnlyEntryRangeStart(view, entries, start, end, reverse)
		if !ok {
			m.mu.Unlock()
			putAppendOnlyIteratorEntries(entries)
			return nil
		}
		m.acquireIteratorLeaseLocked()
		m.mu.Unlock()
		ent := &entries[idx]
		it := acquireAppendOnlyIterator(pooled)
		it.view = view
		it.entries = entries
		it.idx = idx
		it.cur = ent
		it.curKey = view.entryKey(ent)
		it.start = start
		it.end = end
		it.pooledEntries = true
		it.leaseOwner = m
		it.leaseHeld = true
		it.reverse = reverse
		return it
	}
	m.acquireIteratorLeaseLocked()
	m.mu.Unlock()
	it := acquireAppendOnlyIterator(pooled)
	it.view = view
	it.entries = entries
	it.start = start
	it.end = end
	it.pooledEntries = true
	it.leaseOwner = m
	it.leaseHeld = true
	it.reverse = reverse
	if reverse {
		it.seekToReverseEnd(end)
	} else if start != nil {
		it.Seek(start)
	} else {
		it.refresh()
	}
	return it
}

type appendOnlyIterator struct {
	view            appendOnlyDataView
	entries         []appendOnlyEntry
	entryPtrs       []*appendOnlyEntry
	idx             int
	cur             *appendOnlyEntry
	curKey          []byte
	start           []byte
	end             []byte
	mu              *sync.RWMutex
	pooledEntries   bool
	pooledEntryPtrs bool
	leaseOwner      *AppendOnly
	leaseHeld       bool
	reverse         bool
	pooled          bool
	closed          bool
}

func (it *appendOnlyIterator) len() int {
	if it.entryPtrs != nil {
		return len(it.entryPtrs)
	}
	return len(it.entries)
}

func (it *appendOnlyIterator) Len() int {
	if it == nil {
		return 0
	}
	return it.len()
}

func (*appendOnlyIterator) StableUnsafeIteratorSlices() bool { return true }

func (it *appendOnlyIterator) OrderedUniqueUnsafeIterator() bool { return it != nil && !it.reverse }

func (it *appendOnlyIterator) entryAt(idx int) *appendOnlyEntry {
	if idx < 0 {
		return nil
	}
	if it.entryPtrs != nil {
		if idx >= len(it.entryPtrs) {
			return nil
		}
		return it.entryPtrs[idx]
	}
	if idx >= len(it.entries) {
		return nil
	}
	return &it.entries[idx]
}

func (it *appendOnlyIterator) refresh() {
	ent := it.entryAt(it.idx)
	if ent == nil {
		it.cur = nil
		it.curKey = nil
		return
	}
	key := appendOnlyEntryKeyFrom(ent, it.view.keyChunks, it.view.extKeys)
	if it.start != nil && bytes.Compare(key, it.start) < 0 {
		it.cur = nil
		it.curKey = nil
		return
	}
	if it.end != nil && bytes.Compare(key, it.end) >= 0 {
		it.cur = nil
		it.curKey = nil
		return
	}
	it.cur = ent
	it.curKey = key
}

func (it *appendOnlyIterator) Valid() bool {
	return it.cur != nil
}

func (it *appendOnlyIterator) Next() {
	if it.reverse {
		it.idx--
		it.refresh()
		return
	}
	if it.idx < it.len() {
		it.idx++
	}
	it.refresh()
}

// AdvanceUnbounded advances a forward, unbounded iterator by one entry and
// returns the next key directly, avoiding reverse/range checks and separate
// Valid()+UnsafeKey() interface dispatches on hot flush-merge paths.
func (it *appendOnlyIterator) AdvanceUnbounded() ([]byte, bool) {
	if it.reverse || it.start != nil || it.end != nil {
		it.Next()
		if it.cur == nil {
			return nil, false
		}
		return it.curKey, true
	}
	nextIdx := it.idx + 1
	if it.entryPtrs != nil {
		if nextIdx >= len(it.entryPtrs) {
			it.idx = len(it.entryPtrs)
			it.cur = nil
			it.curKey = nil
			return nil, false
		}
		it.idx = nextIdx
		ent := it.entryPtrs[nextIdx]
		key := appendOnlyEntryKeyFrom(ent, it.view.keyChunks, it.view.extKeys)
		it.cur = ent
		it.curKey = key
		return key, true
	}
	if nextIdx >= len(it.entries) {
		it.idx = len(it.entries)
		it.cur = nil
		it.curKey = nil
		return nil, false
	}
	it.idx = nextIdx
	ent := &it.entries[nextIdx]
	key := appendOnlyEntryKeyFrom(ent, it.view.keyChunks, it.view.extKeys)
	it.cur = ent
	it.curKey = key
	return key, true
}

func (it *appendOnlyIterator) Seek(key []byte) {
	if !it.reverse {
		it.idx = sort.Search(it.len(), func(i int) bool {
			ent := it.entryAt(i)
			if ent == nil {
				return true
			}
			return bytes.Compare(it.view.entryKey(ent), key) >= 0
		})
		it.refresh()
		return
	}

	if key == nil || (it.end != nil && bytes.Compare(key, it.end) >= 0) {
		it.seekToReverseEnd(it.end)
		return
	}

	// Reverse Seek positions at the greatest key <= target key.
	n := it.len()
	pos := sort.Search(n, func(i int) bool {
		ent := it.entryAt(i)
		if ent == nil {
			return true
		}
		return bytes.Compare(it.view.entryKey(ent), key) > 0
	})
	it.idx = pos - 1
	it.refresh()
}

func (it *appendOnlyIterator) seekToReverseEnd(end []byte) {
	n := it.len()
	if n == 0 {
		it.idx = -1
		it.cur = nil
		it.curKey = nil
		return
	}
	if end == nil {
		it.idx = n - 1
		it.refresh()
		return
	}
	pos := sort.Search(n, func(i int) bool {
		ent := it.entryAt(i)
		if ent == nil {
			return true
		}
		return bytes.Compare(it.view.entryKey(ent), end) >= 0
	})
	it.idx = pos - 1
	it.refresh()
}

func (it *appendOnlyIterator) UnsafeKey() []byte {
	if it.cur == nil {
		return nil
	}
	return it.curKey
}

func (it *appendOnlyIterator) UnsafeValue() []byte {
	if it.cur == nil {
		return nil
	}
	if it.cur.flags()&node.FlagTombstone != 0 {
		return nil
	}
	return appendOnlyEntryValueFrom(it.cur, it.view.valChunks, it.view.borrowedValChunks, it.view.extVals)
}

func (it *appendOnlyIterator) UnsafeEntry() ([]byte, page.ValuePtr, byte) {
	val, ptr, flags, _ := it.UnsafeEntryWithRevision()
	return val, ptr, flags
}

func (it *appendOnlyIterator) UnsafeEntryWithRevision() ([]byte, page.ValuePtr, byte, page.EntryRevision) {
	if it.cur == nil {
		return nil, page.ValuePtr{}, 0, page.LegacyEntryRevision
	}
	return appendOnlyEntryValueFrom(it.cur, it.view.valChunks, it.view.borrowedValChunks, it.view.extVals), it.cur.ptr, it.cur.flags(), it.cur.revision
}

func (it *appendOnlyIterator) IsDeleted() bool {
	if it.cur == nil {
		return false
	}
	return it.cur.flags()&node.FlagTombstone != 0
}

func (it *appendOnlyIterator) Key() []byte {
	return it.UnsafeKey()
}

func (it *appendOnlyIterator) Value() []byte {
	return it.UnsafeValue()
}

func (it *appendOnlyIterator) KeyCopy(dst []byte) []byte {
	k := it.UnsafeKey()
	if k == nil {
		return nil
	}
	return append(dst[:0], k...)
}

func (it *appendOnlyIterator) ValueCopy(dst []byte) []byte {
	v := it.UnsafeValue()
	if v == nil {
		return nil
	}
	return append(dst[:0], v...)
}

func (it *appendOnlyIterator) Error() error { return nil }

func (it *appendOnlyIterator) Close() error {
	if it == nil || it.closed {
		return nil
	}
	it.closed = true
	if it.mu != nil {
		it.mu.RUnlock()
		it.mu = nil
	}
	if it.pooledEntries {
		putAppendOnlyIteratorEntries(it.entries)
		it.pooledEntries = false
	}
	if it.pooledEntryPtrs {
		putAppendOnlyIteratorPtrs(it.entryPtrs)
		it.pooledEntryPtrs = false
	}
	if it.leaseHeld && it.leaseOwner != nil {
		it.leaseOwner.releaseIteratorLease()
		it.leaseHeld = false
	}
	if it.pooled {
		*it = appendOnlyIterator{closed: true}
		appendOnlyIterStructPool.Put(it)
		return nil
	}
	it.view = appendOnlyDataView{}
	it.leaseOwner = nil
	it.entries = nil
	it.entryPtrs = nil
	it.cur = nil
	it.curKey = nil
	return nil
}

func (it *appendOnlyIterator) Domain() (start, end []byte) { return nil, it.end }
