package db

import (
	"bytes"
	"testing"
	"time"

	"treedb.dev/engine/page"
	"treedb.dev/internal/rootpublication"
	"treedb.dev/internal/valuelog"
)

func TestPurgeReadCaches_SkipsPinnedLeafViewWithoutDeadlockAndPreservesAccounting(t *testing.T) {
	// Use 256 entries (16 shards * 16 pages/shard; initial shard slab = 8 pages)
	// so every shard allocates a multi-page physical slab (8 * 4 KiB = 32 KiB)
	// and a multi-entry COW certificate slab (8 certs).
	dir := t.TempDir()
	d, err := Open(Options{
		Dir:                      dir,
		Durability:               DurabilityWALOffRelaxed,
		LeafPageReadCacheEntries: 256,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	c := d.leafPageReadCache
	if c == nil {
		t.Fatal("expected non-nil leafPageReadCache")
	}

	cert := leafPageCOWShapeCert{
		shape:    valuelog.COWRecordShape{},
		identity: rootpublication.StableIdentity{},
		valid:    true,
	}

	// Find 4 distinct pointers that hash into the SAME shard (shard 0) so multiple
	// slots share the exact same 8-page physical slab and 8-cert COW cert slab,
	// plus 8 pointers across other shards.
	var shard0Ptrs []page.LeafLogPtr
	var shard0Pages [][]byte
	var otherPtrs []page.LeafLogPtr
	for seq := uint32(1); len(shard0Ptrs) < 4 || len(otherPtrs) < 8; seq++ {
		ptr := page.LeafLogPtr{
			FileID: page.ValueLogFileID(seq),
			Offset: uint64(64 + int(seq)*page.PageSize),
		}
		bIdx := c.bucketIndex(newLeafPageReadCacheKey(ptr))
		if bIdx&(leafPageReadCacheSlabShards-1) == 0 {
			if len(shard0Ptrs) < 4 {
				buf := bytes.Repeat([]byte{byte(0x20 + len(shard0Ptrs))}, page.PageSize)
				shard0Ptrs = append(shard0Ptrs, ptr)
				shard0Pages = append(shard0Pages, buf)
				c.storeReadMissWithCOWPolicyAndShape(ptr, buf, true, false, valuelog.COWReadLimits{}, cert)
				if !c.storeReadMissWithCOWPolicyAndShape(ptr, buf, true, false, valuelog.COWReadLimits{}, cert) {
					t.Fatalf("storeReadMiss(shard0 seq=%d) did not admit entry", seq)
				}
			}
		} else if len(otherPtrs) < 8 {
			buf := bytes.Repeat([]byte{byte(0x60 + len(otherPtrs))}, page.PageSize)
			otherPtrs = append(otherPtrs, ptr)
			c.storeReadMissWithCOWPolicyAndShape(ptr, buf, true, false, valuelog.COWReadLimits{}, cert)
			if !c.storeReadMissWithCOWPolicyAndShape(ptr, buf, true, false, valuelog.COWReadLimits{}, cert) {
				t.Fatalf("storeReadMiss(other seq=%d) did not admit entry", seq)
			}
		}
	}

	const expectedPinnedSlabPages = int64(leafPageReadCacheMinShardSlabPages) // 8-page physical slab
	if got := c.entries.Load(); got != uint64(len(shard0Ptrs)+len(otherPtrs)) {
		t.Fatalf("entries before pin = %d, want %d", got, len(shard0Ptrs)+len(otherPtrs))
	}
	if !d.HasRetainedReadCaches() {
		t.Fatal("expected HasRetainedReadCaches() == true after populating leafPageReadCache")
	}

	// Pin 1 slot inside shard 0's 8-page physical slab, then call d.PurgeReadCaches()
	// on the SAME goroutine to prove zero self-deadlock and exact physical-slab accounting.
	pinnedView, lease, ok := c.getViewLocked(shard0Ptrs[0])
	if !ok || lease == nil {
		t.Fatal("expected getViewLocked hit on shard0Ptrs[0]")
	}
	released := false
	defer func() {
		if !released {
			lease.ReleaseLeafLogPageView()
		}
	}()

	d.PurgeReadCaches()

	// All 11 unpinned slots must be cleared (backingBytes == 4 KiB), all other
	// shards' slabs must be freed, AND shard 0's 8-page physical slab + 8-cert
	// COW cert slab must stay fully charged while 1 subslice/cert inside them
	// remains pinned in memory.
	if !bytes.Equal(pinnedView, shard0Pages[0]) {
		t.Fatal("pinned leaf view contents changed during PurgeReadCaches()")
	}
	if got := c.entries.Load(); got != 1 {
		t.Fatalf("entries while 1 slot pinned = %d, want 1", got)
	}
	if got := c.backingBytes.Load(); got != page.PageSize {
		t.Fatalf("backingBytes while 1 slot pinned = %d, want %d", got, page.PageSize)
	}
	wantPinnedSlabBytes := expectedPinnedSlabPages * page.PageSize
	if got := c.slabAllocatedBytes.Load(); got != wantPinnedSlabBytes {
		t.Fatalf("slabAllocatedBytes while 1 slot in 8-page slab pinned = %d, want %d (must keep live physical slab charged)", got, wantPinnedSlabBytes)
	}
	if got, want := c.remainingSlabPages.Load(), int64(c.capacity)-expectedPinnedSlabPages; got != want {
		t.Fatalf("remainingSlabPages while 1 slot in 8-page slab pinned = %d, want %d", got, want)
	}
	if got, want := c.remainingCOWCerts.Load(), int64(c.capacity)-expectedPinnedSlabPages; got != want {
		t.Fatalf("remainingCOWCerts while 1 slot in 8-cert slab pinned = %d, want %d", got, want)
	}
	if !d.HasRetainedReadCaches() {
		t.Fatal("expected HasRetainedReadCaches() == true while 1 pinned slot retains physical slab")
	}

	// Refill across all shards while shard0Ptrs[0] stays pinned and verify total
	// physical slab allocation NEVER exceeds the configured cache capacity budget.
	maxBudgetBytes := int64(c.capacity) * page.PageSize
	for seq := uint32(1000); seq < 1400; seq++ {
		ptr := page.LeafLogPtr{
			FileID: page.ValueLogFileID(seq),
			Offset: uint64(4096 + int(seq)*page.PageSize),
		}
		buf := bytes.Repeat([]byte{byte(seq)}, page.PageSize)
		c.storeReadMissWithCOWPolicyAndShape(ptr, buf, true, false, valuelog.COWReadLimits{}, cert)
		c.storeReadMissWithCOWPolicyAndShape(ptr, buf, true, false, valuelog.COWReadLimits{}, cert)
		if got := c.slabAllocatedBytes.Load(); got > maxBudgetBytes {
			t.Fatalf("slabAllocatedBytes during refill with pinned slab = %d > max budget %d", got, maxBudgetBytes)
		}
		if got := c.remainingSlabPages.Load(); got < 0 {
			t.Fatalf("remainingSlabPages went negative (%d) during refill", got)
		}
		if got := c.remainingCOWCerts.Load(); got < 0 {
			t.Fatalf("remainingCOWCerts went negative (%d) during refill", got)
		}
	}
	if !bytes.Equal(pinnedView, shard0Pages[0]) {
		t.Fatal("pinned leaf view mutated during concurrent cache refill")
	}

	// Release the pinned view and verify PurgeReadCaches() reclaims every slab
	// and restores 100% of page and COW cert capacity.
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
	if got, want := c.remainingCOWCerts.Load(), int64(c.capacity); got != want {
		t.Fatalf("remainingCOWCerts after unpin + PurgeReadCaches = %d, want %d", got, want)
	}
	if d.HasRetainedReadCaches() {
		t.Fatal("expected HasRetainedReadCaches() == false after unpin + PurgeReadCaches()")
	}
}

func TestPurgeReadCaches_NoDeadlockWhenBlockingClearOrBucketLockContendsWithPinnedLease(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{
		Dir:                      dir,
		Durability:               DurabilityWALOffRelaxed,
		LeafPageReadCacheEntries: 64,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	c := d.leafPageReadCache
	ptr := page.LeafLogPtr{
		FileID: page.ValueLogFileID(7),
		Offset: 4096,
	}
	buf := bytes.Repeat([]byte{0x42}, page.PageSize)
	c.storeReadMiss(ptr, buf, true)
	if !c.storeReadMiss(ptr, buf, true) {
		t.Fatal("expected ptr to be admitted")
	}

	// Case 1: Caller holds a pinned LeafPageViewLease while background compaction
	// runs blocking clearAndReleaseBacking() (holding clearMu + bucket.mu while
	// waiting on slot.mu.Lock()). Calling d.PurgeReadCaches() from the lease holder
	// must TryLock clearMu and return immediately instead of deadlocking.
	view, lease, ok := c.getViewLocked(ptr)
	if !ok || lease == nil {
		t.Fatal("expected getViewLocked hit")
	}

	blockingClearDone := make(chan struct{})
	go func() {
		defer close(blockingClearDone)
		d.clearLeafPageReadCacheBacking()
	}()

	// Wait until the blocking clear owns c.clearMu and is queued on slot.mu.Lock().
	deadline := time.Now().Add(2 * time.Second)
	for {
		if !c.clearMu.TryLock() {
			break
		}
		c.clearMu.Unlock()
		if time.Now().After(deadline) {
			lease.ReleaseLeafLogPageView()
			t.Fatal("timed out waiting for blocking clear to acquire clearMu")
		}
		time.Sleep(time.Millisecond)
	}

	purgeDone := make(chan struct{})
	go func() {
		defer close(purgeDone)
		d.PurgeReadCaches()
	}()
	select {
	case <-purgeDone:
	case <-time.After(2 * time.Second):
		lease.ReleaseLeafLogPageView()
		t.Fatal("PurgeReadCaches deadlocked waiting on clearMu held by blocking clear")
	}
	if !bytes.Equal(view, buf) {
		lease.ReleaseLeafLogPageView()
		t.Fatal("pinned view corrupted while blocking clear waited")
	}

	lease.ReleaseLeafLogPageView()
	select {
	case <-blockingClearDone:
	case <-time.After(2 * time.Second):
		t.Fatal("blocking clear did not finish after lease release")
	}

	// Case 2: Re-admit ptr, pin a lease, and have another goroutine hold bucket.mu
	// (simulating file-ID eviction blocked on slot.mu.Lock() without clearMu).
	// PurgeReadCaches() must TryLock bucket.mu, skip the busy bucket, and return immediately.
	c.storeReadMiss(ptr, buf, true)
	if !c.storeReadMiss(ptr, buf, true) {
		t.Fatal("expected ptr to be re-admitted")
	}
	_, lease2, ok := c.getViewLocked(ptr)
	if !ok || lease2 == nil {
		t.Fatal("expected second getViewLocked hit")
	}
	evictDone := make(chan struct{})
	go func() {
		defer close(evictDone)
		c.evictFileID(ptr.FileID)
	}()

	tbl := c.table.Load()
	bIdx := c.bucketIndex(newLeafPageReadCacheKey(ptr))
	deadline = time.Now().Add(2 * time.Second)
	for {
		if !tbl.buckets[bIdx].mu.TryLock() {
			break
		}
		tbl.buckets[bIdx].mu.Unlock()
		if time.Now().After(deadline) {
			lease2.ReleaseLeafLogPageView()
			t.Fatal("timed out waiting for evictFileID to acquire bucket.mu")
		}
		time.Sleep(time.Millisecond)
	}

	purgeDone2 := make(chan struct{})
	go func() {
		defer close(purgeDone2)
		d.PurgeReadCaches()
	}()
	select {
	case <-purgeDone2:
	case <-time.After(2 * time.Second):
		lease2.ReleaseLeafLogPageView()
		t.Fatal("PurgeReadCaches deadlocked waiting on bucket.mu held by evictFileID")
	}

	lease2.ReleaseLeafLogPageView()
	select {
	case <-evictDone:
	case <-time.After(2 * time.Second):
		t.Fatal("evictFileID did not finish after lease release")
	}
	d.PurgeReadCaches()
	if d.HasRetainedReadCaches() {
		t.Fatal("expected HasRetainedReadCaches() == false after final PurgeReadCaches()")
	}
}
