package batch

import (
	"fmt"
	"runtime"
	"sync"
	"testing"
	"unsafe"

	"treedb.dev/engine/page"
)

func TestBatchReleaseClearsPointers(t *testing.T) {
	b := New(newMapValueReader(), page.DefaultInlineThreshold)
	if err := b.Set([]byte("k1"), []byte("v1")); err != nil {
		t.Fatalf("Set(k1): %v", err)
	}
	if err := b.Set([]byte("k2"), []byte("v2")); err != nil {
		t.Fatalf("Set(k2): %v", err)
	}

	entries := b.entries
	if len(entries) == 0 {
		t.Fatalf("expected entries to be populated")
	}

	Release(b)

	if b.reader != nil {
		t.Fatalf("expected reader to be cleared")
	}
	if b.inlineThreshold != 0 {
		t.Fatalf("expected inline threshold to be reset")
	}
	if !b.closed {
		t.Fatalf("expected batch to be marked closed")
	}
	for i, entry := range entries {
		if entry.Key != nil || entry.Value != nil || entry.IsPtr || entry.ValuePtr != (page.ValuePtr{}) {
			t.Fatalf("entry %d not cleared: %+v", i, entry)
		}
	}
}

func TestBatchReleaseDropsOversizedEntriesWithoutClearing(t *testing.T) {
	b := New(newMapValueReader(), page.DefaultInlineThreshold)
	key := []byte("large-key")
	value := []byte("large-value")
	b.entries = make([]Entry, 1, maxBatchPoolCap+1)
	b.entries[0] = Entry{Type: OpPut, Key: key, Value: value}
	entries := b.entries

	Release(b)

	if b.entries != nil {
		t.Fatalf("oversized entries retained with cap=%d", cap(b.entries))
	}
	if len(entries) != 1 || string(entries[0].Key) != string(key) || string(entries[0].Value) != string(value) {
		t.Fatalf("oversized discarded entries were cleared before drop: %+v", entries)
	}
}

func TestBatchReleaseRetainsDefaultMaxSizedEntries(t *testing.T) {
	b := New(newMapValueReader(), page.DefaultInlineThreshold)
	key := []byte("flush-sized-key")
	value := []byte("flush-sized-value")
	b.entries = make([]Entry, 1, maxBatchPoolCap)
	b.entries[0] = Entry{Type: OpPut, Key: key, Value: value}
	entries := b.entries

	Release(b)

	if b.entries == nil {
		t.Fatalf("max-sized entries were dropped")
	}
	if got := cap(b.entries); got != maxBatchPoolCap {
		t.Fatalf("retained entries cap=%d want %d", got, maxBatchPoolCap)
	}
	if len(entries) != 1 {
		t.Fatalf("captured entries len=%d want 1", len(entries))
	}
	if entries[0].Key != nil || entries[0].Value != nil || entries[0].IsPtr || entries[0].ValuePtr != (page.ValuePtr{}) {
		t.Fatalf("retained entries were not cleared: %+v", entries[0])
	}
}

func TestBatchReleaseDropsLargeEntryBatchFromDefaultPool(t *testing.T) {
	b := New(newMapValueReader(), page.DefaultInlineThreshold)
	b.entries = make([]Entry, 1, maxLargeEntryBatchPoolCap)

	Release(b)

	if b.entries != nil {
		t.Fatalf("default pool retained large entries with cap=%d", cap(b.entries))
	}
}

func TestLargeEntryBatchReleaseRetainsMaxSizedEntries(t *testing.T) {
	b := NewRetainingLargeEntries(newMapValueReader(), page.DefaultInlineThreshold)
	key := []byte("large-flush-sized-key")
	value := []byte("large-flush-sized-value")
	b.entries = make([]Entry, 1, maxLargeEntryBatchPoolCap)
	b.entries[0] = Entry{Type: OpPut, Key: key, Value: value}
	entries := b.entries

	Release(b)

	if b.entries == nil {
		t.Fatalf("large-entry pool dropped max-sized entries")
	}
	if got := cap(b.entries); got != maxLargeEntryBatchPoolCap {
		t.Fatalf("retained large entries cap=%d want %d", got, maxLargeEntryBatchPoolCap)
	}
	if len(entries) != 1 {
		t.Fatalf("captured entries len=%d want 1", len(entries))
	}
	if entries[0].Key != nil || entries[0].Value != nil || entries[0].IsPtr || entries[0].ValuePtr != (page.ValuePtr{}) {
		t.Fatalf("retained large entries were not cleared: %+v", entries[0])
	}
}

func drainStrongLargeEntryBatchesForTest() {
	for {
		b := popStrongLargeEntryBatch()
		if b == nil {
			break
		}
	}
	// Flush largeEntryBatchPool (both active and victim caches) so oversized
	// batches released by earlier tests cannot leak into isolated pool tests.
	runtime.GC()
	runtime.GC()
}

func TestStrongLargeEntryBatchSurvivesGCAndClearsReferences(t *testing.T) {
	drainStrongLargeEntryBatchesForTest()
	t.Cleanup(drainStrongLargeEntryBatchesForTest)

	const (
		workers   = 8
		batchSize = 8192
	)
	batches := make([]*Batch, workers)
	origDataPtrs := make(map[*Entry]struct{}, workers)
	capturedSlices := make([][]Entry, workers)

	for i := 0; i < workers; i++ {
		b := AcquireRetainingLargeEntries(newMapValueReader(), page.DefaultInlineThreshold)
		b.Reserve(batchSize)
		k := []byte(fmt.Sprintf("strong-key-%04d", i))
		v := []byte(fmt.Sprintf("strong-val-%04d", i))
		if err := b.SetView(k, v); err != nil {
			t.Fatalf("SetView(%d): %v", i, err)
		}
		if cap(b.entries) != batchSize {
			t.Fatalf("batch %d cap=%d want %d", i, cap(b.entries), batchSize)
		}
		origDataPtrs[unsafe.SliceData(b.entries)] = struct{}{}
		capturedSlices[i] = b.entries
		batches[i] = b
	}

	for _, b := range batches {
		if err := b.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		// Double-close must be a safe no-op and never push duplicate pointers.
		if err := b.Close(); err != nil {
			t.Fatalf("second Close: %v", err)
		}
	}

	for i, s := range capturedSlices {
		for j, entry := range s {
			if entry.Key != nil || entry.Value != nil || entry.IsPtr || entry.ValuePtr != (page.ValuePtr{}) {
				t.Fatalf("batch %d entry %d not cleared on Close: %+v", i, j, entry)
			}
		}
	}

	runtime.GC()
	runtime.GC()

	reused := 0
	seenBatches := make(map[*Batch]struct{}, workers)
	reacquired := make([]*Batch, workers)
	for i := 0; i < workers; i++ {
		b := AcquireRetainingLargeEntries(newMapValueReader(), page.DefaultInlineThreshold)
		reacquired[i] = b
		if _, dup := seenBatches[b]; dup {
			t.Fatalf("duplicate *Batch pointer %p popped from strongLargeEntryBatches", b)
		}
		seenBatches[b] = struct{}{}
		if cap(b.entries) >= batchSize {
			if _, ok := origDataPtrs[unsafe.SliceData(b.entries[:1])]; ok {
				reused++
			}
		}
	}
	for _, b := range reacquired {
		_ = b.Close()
	}

	if reused != workers {
		t.Fatalf("expected all %d large-entry batches (8x8192) to survive GC, got %d", workers, reused)
	}
}

func TestStrongLargeEntryBatchEnforcesTotalRetentionCap(t *testing.T) {
	drainStrongLargeEntryBatchesForTest()
	t.Cleanup(drainStrongLargeEntryBatchesForTest)

	const perBatchCap = 32768
	// 5 * 32768 = 163,840 > strongLargeEntryBatchMaxTotal (131,072).
	const count = 5
	batches := make([]*Batch, count)
	for i := 0; i < count; i++ {
		b := AcquireRetainingLargeEntries(newMapValueReader(), page.DefaultInlineThreshold)
		b.Reserve(perBatchCap)
		if err := b.Set([]byte("arena-key"), make([]byte, 256)); err != nil {
			t.Fatalf("Set(%d): %v", i, err)
		}
		batches[i] = b
	}
	for _, b := range batches {
		_ = b.Close()
	}

	strongLargeEntryBatchMu.Lock()
	gotCount := strongLargeEntryBatchCount
	gotEntries := strongLargeEntryBatchEntries
	gotBytes := 0
	for i := 0; i < strongLargeEntryBatchCount; i++ {
		sb := strongLargeEntryBatches[i]
		gotBytes += cap(sb.entries) * int(unsafe.Sizeof(Entry{}))
		for _, chunk := range sb.arenaChunks {
			gotBytes += cap(chunk)
		}
	}
	strongLargeEntryBatchMu.Unlock()

	if gotEntries > strongLargeEntryBatchMaxTotal {
		t.Fatalf("retained entries=%d exceeds ceiling %d", gotEntries, strongLargeEntryBatchMaxTotal)
	}
	const maxRetainedBytes = 18 << 20
	if gotBytes > maxRetainedBytes {
		t.Fatalf("retained bytes=%d (count=%d entries=%d) exceeds %d byte ceiling", gotBytes, gotCount, gotEntries, maxRetainedBytes)
	}
}

func TestLargeEntryBatchConcurrentPoolCycle(t *testing.T) {
	const (
		goroutines = 8
		iters      = 32
	)
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for g := 0; g < goroutines; g++ {
		go func(id int) {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				b := AcquireRetainingLargeEntries(newMapValueReader(), page.DefaultInlineThreshold)
				b.Reserve(4096)
				for k := 0; k < 16; k++ {
					key := []byte(fmt.Sprintf("g%02d-i%03d-k%02d", id, i, k))
					val := []byte(fmt.Sprintf("v%02d-%03d-%02d", id, i, k))
					if err := b.SetView(key, val); err != nil {
						t.Errorf("SetView: %v", err)
						return
					}
				}
				sorted := b.SortedEntries()
				if len(sorted) != 16 {
					t.Errorf("SortedEntries len=%d want 16", len(sorted))
					return
				}
				if err := b.Close(); err != nil {
					t.Errorf("Close: %v", err)
					return
				}
				if i%8 == 0 && id == 0 {
					runtime.GC()
				}
			}
		}(g)
	}
	wg.Wait()
}
