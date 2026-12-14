package memtable

import (
	"encoding/binary"
	"math/rand"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

	batchpkg "treedb.dev/engine/batch"
)

func TestHashSortedStrongPools_Strict16MiBCapAndTrim(t *testing.T) {
	TrimHashSortedPools(0)
	t.Cleanup(func() { TrimHashSortedPools(0) })

	if got := HashSortedPoolRetainedBytes(); got != 0 {
		t.Fatalf("retained bytes after TrimHashSortedPools(0) = %d, want 0", got)
	}

	// Flood all three buffer kinds well past 16 MiB total.
	for i := 0; i < 16; i++ {
		putHashArenaChunk(make([]byte, 4<<20))
	}
	for i := 0; i < 8; i++ {
		putHashSortedEntries(make([]hashSortedEntry, 0, 1<<hashSortedEntryPoolMaxShift))
	}
	for i := 0; i < 8; i++ {
		putHashSortedSlots(make([]hashSortedHashSlot, 1<<hashSortedSlotPoolMaxShift))
	}
	// Also put small buffers to verify partial trim keeps small warm buffers.
	smallArena := make([]byte, 1<<hashArenaPoolMinShift)
	smallEntries := make([]hashSortedEntry, 0, 1<<hashSortedEntryPoolMinShift)
	smallSlots := make([]hashSortedHashSlot, 1<<hashSortedSlotPoolMinShift)

	// Drain to make room for small buffers + one large buffer of each kind, then re-test cap.
	retainedFlood := HashSortedPoolRetainedBytes()
	if retainedFlood <= 0 {
		t.Fatalf("expected non-zero strong pool retention after flood, got %d", retainedFlood)
	}
	if retainedFlood > hashSortedStrongPoolMaxBytes {
		t.Fatalf("strong pool retained %d bytes, exceeds strict 16 MiB cap (%d)", retainedFlood, hashSortedStrongPoolMaxBytes)
	}

	// Strongly retained buffers must survive GC.
	runtime.GC()
	runtime.GC()
	if got := HashSortedPoolRetainedBytes(); got != retainedFlood {
		t.Fatalf("strong pool did not survive GC: before=%d after=%d", retainedFlood, got)
	}

	// Reset and verify exact backing reuse across GC for each kind.
	TrimHashSortedPools(0)
	smallArenaPtr := &smallArena[0]
	smallEntriesPtr := &smallEntries[:1][0]
	smallSlotsPtr := &smallSlots[0]
	putHashArenaChunk(smallArena)
	putHashSortedEntries(smallEntries)
	putHashSortedSlots(smallSlots)
	putHashArenaChunk(make([]byte, 4<<20))
	putHashSortedEntries(make([]hashSortedEntry, 0, 1<<hashSortedEntryPoolMaxShift))
	putHashSortedSlots(make([]hashSortedHashSlot, 1<<hashSortedSlotPoolMaxShift))

	beforeTrim := HashSortedPoolRetainedBytes()
	smallBudget := int64(cap(smallArena)) + int64(cap(smallEntries))*hashSortedEntryByteSize + int64(len(smallSlots))*hashSortedSlotByteSize
	if beforeTrim <= smallBudget {
		t.Fatalf("expected large buffers retained before partial trim: before=%d small=%d", beforeTrim, smallBudget)
	}

	// Partial trim must evict largest classes first down to <= smallBudget.
	droppedPartial := TrimHashSortedPools(smallBudget)
	if droppedPartial == 0 {
		t.Fatalf("expected non-zero dropped bytes on partial trim")
	}
	afterPartial := HashSortedPoolRetainedBytes()
	if afterPartial != smallBudget {
		t.Fatalf("retained after partial trim=%d want %d", afterPartial, smallBudget)
	}

	// Surviving small buffers must still survive GC and return exact same backings.
	runtime.GC()
	runtime.GC()
	gotArena := getHashArenaChunk(cap(smallArena))
	gotEntries := getHashSortedEntries(cap(smallEntries))
	gotSlots := getHashSortedSlots(len(smallSlots))
	if &gotArena[0] != smallArenaPtr {
		t.Fatalf("small arena chunk did not reuse strong freelist backing across GC")
	}
	if &gotEntries[:1][0] != smallEntriesPtr {
		t.Fatalf("small entries slice did not reuse strong freelist backing across GC")
	}
	if &gotSlots[0] != smallSlotsPtr {
		t.Fatalf("small slots slice did not reuse strong freelist backing across GC")
	}
	if got := HashSortedPoolRetainedBytes(); got != 0 {
		t.Fatalf("expected 0 retained after popping all buffers, got %d", got)
	}

	// Put back and test TrimHashSortedPools(0).
	putHashArenaChunk(gotArena)
	putHashSortedEntries(gotEntries)
	putHashSortedSlots(gotSlots)
	droppedAll := TrimHashSortedPools(0)
	if droppedAll != smallBudget {
		t.Fatalf("TrimHashSortedPools(0) dropped=%d want %d", droppedAll, smallBudget)
	}
	if got := HashSortedPoolRetainedBytes(); got != 0 {
		t.Fatalf("retained after TrimHashSortedPools(0) = %d, want 0", got)
	}
	if droppedAgain := TrimHashSortedPools(0); droppedAgain != 0 {
		t.Fatalf("second TrimHashSortedPools(0) dropped=%d want 0", droppedAgain)
	}
}

func TestHashSortedStrongPools_ColdDiscardDoesNotPopulateStrongFreelist(t *testing.T) {
	TrimHashSortedPools(0)
	t.Cleanup(func() { TrimHashSortedPools(0) })

	indexer := NewHashSortedIndexer()
	defer indexer.Close()

	// 1. ResetWithCapacityLimit(0) must NOT push cold buffers into the strong freelist.
	m := NewHashSortedWithCapacityAndIndexer(2<<20, indexer)
	val := make([]byte, 256)
	for i := 0; i < 4000; i++ {
		var k [8]byte
		binary.BigEndian.PutUint64(k[:], uint64(i))
		m.Set(k[:], val)
	}
	// Clear any buffers pooled during growth so we isolate ResetWithCapacityLimit(0).
	TrimHashSortedPools(0)
	m.ResetWithCapacityLimit(0)
	if got := HashSortedPoolRetainedBytes(); got != 0 {
		t.Fatalf("ResetWithCapacityLimit(0) pushed %d bytes into strong freelist, want 0", got)
	}

	// 2. TrimQuiescent() must NOT push buffers into the strong freelist.
	for i := 0; i < 4000; i++ {
		var k [8]byte
		binary.BigEndian.PutUint64(k[:], uint64(10000+i))
		m.Set(k[:], val)
	}
	m.Reset()
	TrimHashSortedPools(0)
	if !m.TrimQuiescent() {
		t.Fatalf("expected TrimQuiescent to return true on empty table")
	}
	if got := HashSortedPoolRetainedBytes(); got != 0 {
		t.Fatalf("TrimQuiescent pushed %d bytes into strong freelist, want 0", got)
	}
}

func TestHashSortedReserveEntriesAndIndexTablePreSizing(t *testing.T) {
	TrimHashSortedPools(0)
	t.Cleanup(func() { TrimHashSortedPools(0) })

	// 1. EntryCapacityReserver pre-sizes both entries and indexTable.
	m := NewHashSorted()
	var reserver EntryCapacityReserver = m
	reserver.ReserveAdditionalEntries(3000)

	m.mu.RLock()
	entryCap := cap(m.entries)
	slotCap := m.indexTable.cap()
	m.mu.RUnlock()

	if entryCap < 3000 {
		t.Fatalf("EntryCapacity after ReserveAdditionalEntries(3000) = %d, want >= 3000", entryCap)
	}
	wantSlots := hashSortedHashCapForEntries(3000)
	if slotCap < wantSlots {
		t.Fatalf("indexTable.cap() after ReserveAdditionalEntries(3000) = %d, want >= %d", slotCap, wantSlots)
	}

	// 2. Growing entries returns old backing slice to strong freelist when no snapshot is active.
	TrimHashSortedPools(0)
	m2 := NewHashSorted()
	m2.ReserveAdditionalEntries(128)
	m2.mu.RLock()
	oldBacking := &m2.entries[:1][0]
	m2.mu.RUnlock()
	m2.ReserveAdditionalEntries(1024)
	if got := HashSortedPoolRetainedBytes(); got == 0 {
		t.Fatalf("expected old entries slice to be pooled into strong freelist on grow")
	}
	reused := getHashSortedEntries(128)
	if &reused[:1][0] != oldBacking {
		t.Fatalf("expected grown-away entries backing slice to be returned to pool")
	}
	putHashSortedEntries(reused)

	// 3. Batch apply pre-reserves entries and indexTable cleanly.
	m3 := NewHashSorted()
	batch := make([]batchpkg.Entry, 2500)
	for i := range batch {
		k := make([]byte, 8)
		binary.BigEndian.PutUint64(k, uint64(i))
		batch[i] = batchpkg.Entry{Type: batchpkg.OpPut, Key: k, Value: []byte("v")}
	}
	m3.ApplyCopySortedBatchTrusted(batch, false, true, nil)
	m3.mu.RLock()
	if cap(m3.entries) < 2500 {
		m3.mu.RUnlock()
		t.Fatalf("batch apply entries cap=%d want >= 2500", cap(m3.entries))
	}
	if m3.indexTable.cap() < hashSortedHashCapForEntries(2500) {
		m3.mu.RUnlock()
		t.Fatalf("batch apply slot cap=%d want >= %d", m3.indexTable.cap(), hashSortedHashCapForEntries(2500))
	}
	m3.mu.RUnlock()
}

func TestHashSortedEnsureIndexFrozen_ConcurrentWriteDuringEmptyFreeze(t *testing.T) {
	indexer := NewHashSortedIndexer()
	defer indexer.Close()

	for round := 0; round < 8; round++ {
		m := NewHashSortedWithCapacityAndIndexer(0, indexer)
		m.mu.Lock()
		m.sortedValid = false
		m.mu.Unlock()

		var writerDone atomic.Bool
		const nKeys = 2000
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			defer writerDone.Store(true)
			rng := rand.New(rand.NewSource(int64(500 + round)))
			for i := 0; i < nKeys; i++ {
				var k [16]byte
				binary.BigEndian.PutUint64(k[0:8], rng.Uint64())
				binary.BigEndian.PutUint64(k[8:16], uint64(i))
				m.Set(k[:], []byte("v"))
			}
		}()
		go func() {
			defer wg.Done()
			for !writerDone.Load() {
				m.ensureIndexFrozen()
				runtime.Gosched()
			}
			m.ensureIndexFrozen()
		}()
		wg.Wait()

		m.Freeze()
		m.ensureIndexFrozen()
		m.mu.RLock()
		n := m.indexTable.len()
		ok := m.sortedValid && len(m.sortedEntries) == nKeys && n == nKeys && m.sortedEntriesMatchItemsLocked(m.sortedEntries, n)
		m.mu.RUnlock()
		if !ok {
			t.Fatalf("round %d: post-empty-race freeze parity check failed (tableLen=%d)", round, n)
		}
	}
}
