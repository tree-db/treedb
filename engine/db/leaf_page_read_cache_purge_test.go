package db

import (
	"bytes"
	"testing"

	"treedb.dev/engine/page"
)

func TestPurgeReadCaches_SkipsPinnedLeafViewWithoutDeadlockAndPreservesAccounting(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{
		Dir:                      dir,
		Durability:               DurabilityWALOffRelaxed,
		LeafPageReadCacheEntries: 32,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	c := d.leafPageReadCache
	if c == nil {
		t.Fatal("expected non-nil leafPageReadCache")
	}

	const totalLeaves = 8
	ptrs := make([]page.LeafLogPtr, totalLeaves)
	pages := make([][]byte, totalLeaves)
	for i := 0; i < totalLeaves; i++ {
		ptr := page.LeafLogPtr{
			FileID: page.ValueLogFileID(uint32(i + 1)),
			Offset: uint64(64 + i*page.PageSize),
		}
		buf := bytes.Repeat([]byte{byte(0x20 + i)}, page.PageSize)
		ptrs[i] = ptr
		pages[i] = buf
		// Admit via repeated-miss probation (2 misses) so entries populate
		// backing slabs through the canonical read-miss path.
		c.storeReadMiss(ptr, buf, true)
		if !c.storeReadMiss(ptr, buf, true) {
			t.Fatalf("storeReadMiss(%d) did not admit entry", i)
		}
	}

	if got := c.entries.Load(); got != totalLeaves {
		t.Fatalf("entries before pin = %d, want %d", got, totalLeaves)
	}
	if !d.HasRetainedReadCaches() {
		t.Fatal("expected HasRetainedReadCaches() == true after populating leafPageReadCache")
	}

	// Borrow a read-locked zero-copy view on ptrs[0] (simulating an active
	// GetEntryExactWithPinnedCOWLeafView / ReadUnsafeView lease), then call
	// d.PurgeReadCaches() on the SAME goroutine to prove zero self-deadlock.
	pinnedView, lease, ok := c.getViewLocked(ptrs[0])
	if !ok || lease == nil {
		t.Fatal("expected getViewLocked hit on ptrs[0]")
	}
	released := false
	defer func() {
		if !released {
			lease.ReleaseLeafLogPageView()
		}
	}()

	d.PurgeReadCaches()

	// All 7 unpinned entries and unused slab pages must be reclaimed, while
	// the 1 pinned slot's bytes, entry count, backingBytes, and slabAllocatedBytes
	// remain intact and valid.
	if !bytes.Equal(pinnedView, pages[0]) {
		t.Fatal("pinned leaf view contents changed during PurgeReadCaches()")
	}
	if got := c.entries.Load(); got != 1 {
		t.Fatalf("entries while 1 slot pinned = %d, want 1", got)
	}
	if got := c.backingBytes.Load(); got != page.PageSize {
		t.Fatalf("backingBytes while 1 slot pinned = %d, want %d", got, page.PageSize)
	}
	if got := c.slabAllocatedBytes.Load(); got != page.PageSize {
		t.Fatalf("slabAllocatedBytes while 1 slot pinned = %d, want %d", got, page.PageSize)
	}
	if got, want := c.remainingSlabPages.Load(), int64(c.capacity-1); got != want {
		t.Fatalf("remainingSlabPages while 1 slot pinned = %d, want %d", got, want)
	}
	if !d.HasRetainedReadCaches() {
		t.Fatal("expected HasRetainedReadCaches() == true while 1 pinned slot retains backing")
	}

	// Release the pinned view and verify a second PurgeReadCaches() reclaims
	// the final slot and restores full slab page capacity.
	lease.ReleaseLeafLogPageView()
	released = true

	d.PurgeReadCaches()
	if got := c.entries.Load(); got != 0 {
		t.Fatalf("entries after unpin + PurgeReadCaches = %d, want 0", got)
	}
	if got := c.backingBytes.Load(); got != 0 {
		t.Fatalf("backingBytes after unpin + PurgeReadCaches = %d, want 0", got)
	}
	if got := c.slabAllocatedBytes.Load(); got != 0 {
		t.Fatalf("slabAllocatedBytes after unpin + PurgeReadCaches = %d, want 0", got)
	}
	if got, want := c.remainingSlabPages.Load(), int64(c.capacity); got != want {
		t.Fatalf("remainingSlabPages after unpin + PurgeReadCaches = %d, want %d", got, want)
	}
	if d.HasRetainedReadCaches() {
		t.Fatal("expected HasRetainedReadCaches() == false after unpin + PurgeReadCaches()")
	}
}
