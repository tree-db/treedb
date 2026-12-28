package batch

import (
	"fmt"
	"runtime"
	"sync"
	"testing"
	"unsafe"

	"treedb.dev/engine/page"
)

func TestW24_AcquireBoundedRetainingLargeEntriesSurvivesGCAndZeroAllocs(t *testing.T) {
	t.Cleanup(drainStrongLargeEntryBatchesForTest)

	sizes := []int{
		strongLargeEntryBatchMinCap,
		8192,
		16384,
		32768,
		65536,
	}

	var reader ValueReader = newMapValueReader()

	for _, size := range sizes {
		t.Run(fmt.Sprintf("cap_%d", size), func(t *testing.T) {
			drainStrongLargeEntryBatchesForTest()

			b1 := AcquireBoundedRetainingLargeEntries(reader, -1, size)
			if cap(b1.entries) != size {
				t.Fatalf("cold miss cap=%d want %d", cap(b1.entries), size)
			}
			if len(b1.entries) != 0 {
				t.Fatalf("cold miss len=%d want 0", len(b1.entries))
			}
			if b1.inlineThreshold != page.DefaultInlineThreshold {
				t.Fatalf("inlineThreshold=%d want %d", b1.inlineThreshold, page.DefaultInlineThreshold)
			}
			if b1.poolKind != batchPoolKindLargeEntries || b1.maxPoolEntries != maxLargeEntryBatchPoolCap {
				t.Fatalf("unexpected pool metadata: kind=%d max=%d", b1.poolKind, b1.maxPoolEntries)
			}
			if !b1.sorted || !b1.compacted || b1.closed {
				t.Fatalf("unexpected initial flags: sorted=%v compacted=%v closed=%v", b1.sorted, b1.compacted, b1.closed)
			}

			origDataPtr := unsafe.SliceData(b1.entries[:1])
			if err := b1.SetView([]byte("w24-key"), []byte("w24-val")); err != nil {
				t.Fatalf("SetView: %v", err)
			}
			b1.SetInlineThresholdResolver(func([]byte) int { return 128 })
			if err := b1.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			runtime.GC()
			runtime.GC()

			b2 := AcquireBoundedRetainingLargeEntries(reader, page.DefaultInlineThreshold, size)
			if b2 != b1 {
				t.Fatalf("expected pooled batch %p after GC, got %p", b1, b2)
			}
			if cap(b2.entries) != size || len(b2.entries) != 0 {
				t.Fatalf("reacquired len=%d cap=%d want len=0 cap=%d", len(b2.entries), cap(b2.entries), size)
			}
			if unsafe.SliceData(b2.entries[:1]) != origDataPtr {
				t.Fatalf("reacquired batch did not reuse backing []Entry slice")
			}
			if b2.reader != reader || b2.inlineThreshold != page.DefaultInlineThreshold || b2.thresholdForKey != nil {
				t.Fatalf("reacquired batch fields not reinitialized cleanly")
			}
			if !b2.sorted || !b2.compacted || b2.closed {
				t.Fatalf("reacquired flags: sorted=%v compacted=%v closed=%v", b2.sorted, b2.compacted, b2.closed)
			}
			if err := b2.Close(); err != nil {
				t.Fatalf("Close(b2): %v", err)
			}

			allocs := testing.AllocsPerRun(50, func() {
				b := AcquireBoundedRetainingLargeEntries(reader, page.DefaultInlineThreshold, size)
				_ = b.Close()
			})
			if allocs != 0 {
				t.Fatalf("steady-state AcquireBoundedRetainingLargeEntries(%d)+Close allocs=%v want 0", size, allocs)
			}
		})
	}
}

func TestW24_AcquireBoundedRetainingLargeEntriesSmallestFitPreservesSmaller(t *testing.T) {
	drainStrongLargeEntryBatchesForTest()
	t.Cleanup(drainStrongLargeEntryBatchesForTest)

	// Allocate three distinct batches in unsorted capacity order before closing
	// them so all three populate strongLargeEntryBatches simultaneously.
	b4k := AcquireBoundedRetainingLargeEntries(nil, page.DefaultInlineThreshold, 4096)
	b16k := AcquireBoundedRetainingLargeEntries(nil, page.DefaultInlineThreshold, 16384)
	b8k := AcquireBoundedRetainingLargeEntries(nil, page.DefaultInlineThreshold, 8192)

	if err := b4k.Close(); err != nil {
		t.Fatalf("Close(b4k): %v", err)
	}
	if err := b16k.Close(); err != nil {
		t.Fatalf("Close(b16k): %v", err)
	}
	if err := b8k.Close(); err != nil {
		t.Fatalf("Close(b8k): %v", err)
	}

	strongLargeEntryBatchMu.Lock()
	gotCount := strongLargeEntryBatchCount
	strongLargeEntryBatchMu.Unlock()
	if gotCount != 3 {
		t.Fatalf("strongLargeEntryBatchCount=%d want 3", gotCount)
	}

	// Request 6000: must NOT over-borrow 8192 or 16384 (preserves exact budget
	// accounting and leaves {4096, 16384, 8192} intact in the freelist).
	got6k := AcquireBoundedRetainingLargeEntries(nil, page.DefaultInlineThreshold, 6000)
	if got6k == b4k || got6k == b8k || got6k == b16k {
		t.Fatalf("request 6000 unexpectedly borrowed mismatched pooled batch %p (cap=%d)", got6k, cap(got6k.entries))
	}
	if cap(got6k.entries) != 6000 {
		t.Fatalf("request 6000 cap=%d want 6000", cap(got6k.entries))
	}

	// Seed an 8192-cap batch that carries retained arenaChunks; bounded
	// acquisition for 8192 must skip it and select the arena-free b8k instead.
	arenaBatch := NewBoundedRetainingLargeEntries(nil, page.DefaultInlineThreshold, 8192)
	if err := arenaBatch.Set([]byte("k"), []byte("v")); err != nil {
		t.Fatalf("Set(arenaBatch): %v", err)
	}
	if err := arenaBatch.Close(); err != nil {
		t.Fatalf("Close(arenaBatch): %v", err)
	}

	got8k := AcquireBoundedRetainingLargeEntries(nil, page.DefaultInlineThreshold, 8192)
	if got8k != b8k || cap(got8k.entries) != 8192 || cap(got8k.arenaChunks) != 0 {
		t.Fatalf("request 8192 got %p (cap=%d arenaCap=%d), want arena-free b8k %p", got8k, cap(got8k.entries), cap(got8k.arenaChunks), b8k)
	}

	// Request 20000: larger than remaining pooled batches; must allocate fresh
	// exact-cap batch without discarding or evicting smaller pooled batches.
	got20k := AcquireBoundedRetainingLargeEntries(nil, page.DefaultInlineThreshold, 20000)
	if got20k == b4k || got20k == b16k || got20k == arenaBatch {
		t.Fatalf("request 20000 unexpectedly returned mismatched pooled batch %p", got20k)
	}
	if cap(got20k.entries) != 20000 {
		t.Fatalf("request 20000 cap=%d want 20000", cap(got20k.entries))
	}

	// Remaining arena-free batches {4096, 16384} must still be exact-selectable.
	got4k := AcquireBoundedRetainingLargeEntries(nil, page.DefaultInlineThreshold, 4096)
	if got4k != b4k || cap(got4k.entries) != 4096 {
		t.Fatalf("request 4096 got %p (cap=%d), want b4k %p (cap=4096)", got4k, cap(got4k.entries), b4k)
	}

	got16k := AcquireBoundedRetainingLargeEntries(nil, page.DefaultInlineThreshold, 16384)
	if got16k != b16k || cap(got16k.entries) != 16384 {
		t.Fatalf("request 16384 got %p (cap=%d), want b16k %p (cap=16384)", got16k, cap(got16k.entries), b16k)
	}

	// Only arenaBatch remains in the freelist.
	strongLargeEntryBatchMu.Lock()
	gotCount = strongLargeEntryBatchCount
	strongLargeEntryBatchMu.Unlock()
	if gotCount != 1 {
		t.Fatalf("expected only arenaBatch remaining in freelist, got count=%d", gotCount)
	}

	_ = got6k.Close()
	_ = got8k.Close()
	_ = got20k.Close()
	_ = got4k.Close()
	_ = got16k.Close()
}

func TestW24_AcquireBoundedRetainingLargeEntriesBoundsNoPollution(t *testing.T) {
	drainStrongLargeEntryBatchesForTest()
	t.Cleanup(drainStrongLargeEntryBatchesForTest)

	seeded := AcquireBoundedRetainingLargeEntries(nil, page.DefaultInlineThreshold, 8192)
	if err := seeded.Close(); err != nil {
		t.Fatalf("Close(seeded): %v", err)
	}

	// Requests below strongLargeEntryBatchMinCap (4096) must not over-borrow
	// from or push into strongLargeEntryBatches.
	for _, small := range []int{0, 256, strongLargeEntryBatchMinCap - 1} {
		b := AcquireBoundedRetainingLargeEntries(nil, page.DefaultInlineThreshold, small)
		if b == seeded {
			t.Fatalf("small request %d over-borrowed seeded 8192 batch", small)
		}
		if cap(b.entries) != small {
			t.Fatalf("small request %d cap=%d want %d", small, cap(b.entries), small)
		}
		if err := b.Close(); err != nil {
			t.Fatalf("Close(small=%d): %v", small, err)
		}

		strongLargeEntryBatchMu.Lock()
		gotCount := strongLargeEntryBatchCount
		gotEntries := strongLargeEntryBatchEntries
		strongLargeEntryBatchMu.Unlock()
		if gotCount != 1 || gotEntries != 8192 {
			t.Fatalf("after small=%d Close: count=%d entries=%d want 1, 8192", small, gotCount, gotEntries)
		}
	}

	// Requests above maxLargeEntryBatchPoolCap (262144) must not borrow from
	// or pollute strongLargeEntryBatches, and Close must drop oversized entries.
	oversized := maxLargeEntryBatchPoolCap + 1
	big := AcquireBoundedRetainingLargeEntries(nil, page.DefaultInlineThreshold, oversized)
	if big == seeded {
		t.Fatalf("oversized request %d unexpectedly borrowed seeded batch", oversized)
	}
	if cap(big.entries) != oversized {
		t.Fatalf("oversized request cap=%d want %d", cap(big.entries), oversized)
	}
	if err := big.Close(); err != nil {
		t.Fatalf("Close(oversized): %v", err)
	}
	if big.entries != nil {
		t.Fatalf("oversized batch retained entries with cap=%d after Close", cap(big.entries))
	}

	strongLargeEntryBatchMu.Lock()
	gotCount := strongLargeEntryBatchCount
	gotEntries := strongLargeEntryBatchEntries
	strongLargeEntryBatchMu.Unlock()
	if gotCount != 1 || gotEntries != 8192 {
		t.Fatalf("after oversized Close: count=%d entries=%d want 1, 8192", gotCount, gotEntries)
	}

	// The seeded 8192 batch must still be available.
	got := AcquireBoundedRetainingLargeEntries(nil, page.DefaultInlineThreshold, 8192)
	if got != seeded {
		t.Fatalf("expected seeded batch %p, got %p", seeded, got)
	}
	_ = got.Close()
}

func TestW24_AcquireBoundedRetainingLargeEntriesConcurrentRace(t *testing.T) {
	drainStrongLargeEntryBatchesForTest()
	t.Cleanup(drainStrongLargeEntryBatchesForTest)

	const (
		goroutines = 8
		iters      = 64
	)
	sizes := []int{256, 4096, 6000, 8192, 16384}

	var wg sync.WaitGroup
	wg.Add(goroutines)
	for g := 0; g < goroutines; g++ {
		go func(id int) {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				size := sizes[(id+i)%len(sizes)]
				b := AcquireBoundedRetainingLargeEntries(nil, page.DefaultInlineThreshold, size)
				if cap(b.entries) < size {
					t.Errorf("g=%d i=%d size=%d got cap=%d", id, i, size, cap(b.entries))
					_ = b.Close()
					return
				}
				if len(b.entries) != 0 {
					t.Errorf("g=%d i=%d size=%d got non-empty len=%d", id, i, size, len(b.entries))
					_ = b.Close()
					return
				}
				for k := 0; k < 16; k++ {
					key := []byte(fmt.Sprintf("w24-g%02d-i%03d-k%02d", id, i, k))
					val := []byte(fmt.Sprintf("val-%02d-%03d-%02d", id, i, k))
					if err := b.SetView(key, val); err != nil {
						t.Errorf("SetView: %v", err)
						_ = b.Close()
						return
					}
				}
				sorted := b.SortedEntries()
				if len(sorted) != 16 {
					t.Errorf("SortedEntries len=%d want 16", len(sorted))
					_ = b.Close()
					return
				}
				if err := b.Close(); err != nil {
					t.Errorf("Close: %v", err)
					return
				}
				if id == 0 && i%16 == 0 {
					runtime.GC()
				}
			}
		}(g)
	}
	wg.Wait()

	strongLargeEntryBatchMu.Lock()
	gotCount := strongLargeEntryBatchCount
	gotEntries := strongLargeEntryBatchEntries
	gotBytes := strongLargeEntryBatchBytes
	strongLargeEntryBatchMu.Unlock()

	if gotCount > strongLargeEntryBatchMaxCount {
		t.Fatalf("count=%d exceeds max %d", gotCount, strongLargeEntryBatchMaxCount)
	}
	if gotEntries > strongLargeEntryBatchMaxTotal {
		t.Fatalf("entries=%d exceeds max %d", gotEntries, strongLargeEntryBatchMaxTotal)
	}
	if gotBytes > strongLargeEntryBatchMaxBytes {
		t.Fatalf("bytes=%d exceeds max %d", gotBytes, strongLargeEntryBatchMaxBytes)
	}
}

func BenchmarkW24_AcquireBoundedRetainingLargeEntries(b *testing.B) {
	b.Cleanup(drainStrongLargeEntryBatchesForTest)

	for _, size := range []int{4096, 8192, 16384, 65536} {
		b.Run(fmt.Sprintf("cap_%d", size), func(b *testing.B) {
			drainStrongLargeEntryBatchesForTest()
			warm := AcquireBoundedRetainingLargeEntries(nil, page.DefaultInlineThreshold, size)
			_ = warm.Close()

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				batch := AcquireBoundedRetainingLargeEntries(nil, page.DefaultInlineThreshold, size)
				_ = batch.Close()
			}
		})
	}
}
