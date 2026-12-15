package memtable

import (
	"runtime"
	"testing"
)

func TestAppendOnlySortItemPool_ZeroAllocAcrossGC(t *testing.T) {
	DropAppendOnlySortItemPools()
	t.Cleanup(DropAppendOnlySortItemPools)

	const n = 8192

	t.Run("varlen_sort_items", func(t *testing.T) {
		p, items := getAppendOnlySortItems(n)
		items = items[:n]
		putAppendOnlySortItems(p, items)
		if AppendOnlySortItemStrongRetainedBytes() == 0 {
			t.Fatalf("expected strong freelist to retain returned sort-item slice")
		}

		runtime.GC()
		runtime.GC()

		// Measure the very first post-GC acquire directly so sync.Pool-only
		// eviction cannot hide behind a warm-up call.
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		p2, items2 := getAppendOnlySortItems(n)
		runtime.ReadMemStats(&after)
		putAppendOnlySortItems(p2, items2)

		if after.Mallocs-before.Mallocs != 0 {
			t.Fatalf("first post-GC getAppendOnlySortItems(%d) mallocs=%d, want 0", n, after.Mallocs-before.Mallocs)
		}
		if cap(items2) < n {
			t.Fatalf("reused slice cap=%d, want >= %d", cap(items2), n)
		}
	})

	t.Run("uint64_sort_items", func(t *testing.T) {
		p, items := getAppendOnlySortItems64(n)
		items = items[:n]
		putAppendOnlySortItems64(p, items)
		if AppendOnlySortItemStrongRetainedBytes() == 0 {
			t.Fatalf("expected strong freelist to retain returned sort-item64 slice")
		}

		runtime.GC()
		runtime.GC()

		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		p2, items2 := getAppendOnlySortItems64(n)
		runtime.ReadMemStats(&after)
		putAppendOnlySortItems64(p2, items2)

		if after.Mallocs-before.Mallocs != 0 {
			t.Fatalf("first post-GC getAppendOnlySortItems64(%d) mallocs=%d, want 0", n, after.Mallocs-before.Mallocs)
		}
		if cap(items2) < n {
			t.Fatalf("reused slice cap=%d, want >= %d", cap(items2), n)
		}
	})
}

func TestAppendOnlySortItemPool_ClearsKeyReferences(t *testing.T) {
	DropAppendOnlySortItemPools()
	t.Cleanup(DropAppendOnlySortItemPools)

	p, items := getAppendOnlySortItems(64)
	items = append(items,
		appendOnlySortItem{key: []byte("alpha"), idx: 1},
		appendOnlySortItem{key: []byte("beta"), idx: 2},
	)
	putAppendOnlySortItems(p, items)

	p2, items2 := getAppendOnlySortItems(64)
	defer putAppendOnlySortItems(p2, items2)
	backed := items2[:2]
	for i, it := range backed {
		if it.key != nil || it.idx != 0 {
			t.Fatalf("item[%d] not cleared: key=%v idx=%d", i, it.key, it.idx)
		}
	}
}

func TestAppendOnlySortItemPool_BoundedCapAndQuiescentDrain(t *testing.T) {
	DropAppendOnlySortItemPools()
	t.Cleanup(DropAppendOnlySortItemPools)

	const sliceCap = 16384
	sliceBytes := uint64(sliceCap) * appendOnlySortItemSize
	count := int(appendOnlySortItemStrongPoolMaxBytes/sliceBytes) + 8

	ptrs := make([]*[]appendOnlySortItem, count)
	slices := make([][]appendOnlySortItem, count)
	for i := 0; i < count; i++ {
		ptrs[i], slices[i] = getAppendOnlySortItems(sliceCap)
	}
	for i := 0; i < count; i++ {
		putAppendOnlySortItems(ptrs[i], slices[i])
	}

	retained := AppendOnlySortItemStrongRetainedBytes()
	if retained == 0 {
		t.Fatalf("expected non-zero strong retained bytes")
	}
	if retained > appendOnlySortItemStrongPoolMaxBytes {
		t.Fatalf("retained bytes=%d exceeds cap=%d", retained, appendOnlySortItemStrongPoolMaxBytes)
	}

	DropAppendOnlyEntryPools()
	if got := AppendOnlySortItemStrongRetainedBytes(); got != 0 {
		t.Fatalf("expected DropAppendOnlyEntryPools to drain sort-item strong pool to 0, got %d", got)
	}
}

func TestAppendOnlySortItemPool_VaryingSizesReusePow2Class(t *testing.T) {
	DropAppendOnlySortItemPools()
	t.Cleanup(DropAppendOnlySortItemPools)

	t.Run("varlen_sort_items", func(t *testing.T) {
		p, items := getAppendOnlySortItems(23500)
		if cap(items) != 32768 {
			t.Fatalf("cap=%d, want pow2 class 32768", cap(items))
		}
		putAppendOnlySortItems(p, items)

		runtime.GC()
		runtime.GC()

		for _, req := range []int{23750, 24000, 30000, 32768} {
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			p2, items2 := getAppendOnlySortItems(req)
			runtime.ReadMemStats(&after)
			putAppendOnlySortItems(p2, items2)
			if after.Mallocs-before.Mallocs != 0 {
				t.Fatalf("getAppendOnlySortItems(%d) mallocs=%d, want 0 (pow2 reuse)", req, after.Mallocs-before.Mallocs)
			}
		}
	})

	t.Run("uint64_sort_items", func(t *testing.T) {
		p, items := getAppendOnlySortItems64(23500)
		if cap(items) != 32768 {
			t.Fatalf("cap=%d, want pow2 class 32768", cap(items))
		}
		putAppendOnlySortItems64(p, items)

		runtime.GC()
		runtime.GC()

		for _, req := range []int{23750, 24000, 30000, 32768} {
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			p2, items2 := getAppendOnlySortItems64(req)
			runtime.ReadMemStats(&after)
			putAppendOnlySortItems64(p2, items2)
			if after.Mallocs-before.Mallocs != 0 {
				t.Fatalf("getAppendOnlySortItems64(%d) mallocs=%d, want 0 (pow2 reuse)", req, after.Mallocs-before.Mallocs)
			}
		}
	})
}
