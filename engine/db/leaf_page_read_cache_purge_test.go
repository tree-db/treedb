package db

import (
	"bytes"
	"fmt"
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

func TestPurgeReadCaches_CertOnlyBackingAndStaleGenerationCertReconcile(t *testing.T) {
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
	cert := leafPageCOWShapeCert{
		shape:    valuelog.COWRecordShape{},
		identity: rootpublication.StableIdentity{},
		valid:    true,
	}
	ptr := page.LeafLogPtr{
		FileID: page.ValueLogFileID(11),
		Offset: 8192,
	}
	buf := bytes.Repeat([]byte{0x5a}, page.PageSize)
	c.storeReadMissWithCOWPolicyAndShape(ptr, buf, true, false, valuelog.COWReadLimits{}, cert)
	if !c.storeReadMissWithCOWPolicyAndShape(ptr, buf, true, false, valuelog.COWReadLimits{}, cert) {
		t.Fatal("expected ptr with COW cert to be admitted")
	}
	if c.cowCertAllocated.Load() <= 0 {
		t.Fatalf("expected cowCertAllocated > 0, got %d", c.cowCertAllocated.Load())
	}

	// Retire ptr via retireLeafPtrs: page backing returns to freePages
	// (entries==0, backingBytes==0) while zeroed cowCert remains attached to
	// the slot. Hold bucket.mu during the first online purge so the slot's
	// attached cowCert cannot be detached while reconcileSlabsOnNonBlockingClear
	// frees the page slab (all 8 pages are in freePages + uncarved tail);
	// verify certificate-only backing still keeps HasRetainedReadCaches() == true
	// and is reclaimed on the second purge.
	c.retireLeafPtrs([]page.LeafLogPtr{ptr})
	if got := c.entries.Load(); got != 0 {
		t.Fatalf("entries after retireLeafPtrs = %d, want 0", got)
	}
	if got := c.backingBytes.Load(); got != 0 {
		t.Fatalf("backingBytes after retireLeafPtrs = %d, want 0", got)
	}

	tbl := c.table.Load()
	bIdx := c.bucketIndex(newLeafPageReadCacheKey(ptr))
	// Clear page slabs via a direct shard reset of freePages? No: hold bucket.mu
	// during PurgeReadCaches so the slot's attached cowCert cannot be detached;
	// reconcileSlabsOnNonBlockingClear frees the page slab (all 8 pages are in
	// freePages + uncarved tail!), leaving entries==0, backingBytes==0,
	// slabAllocatedBytes==0, and ONLY cowCertAllocated > 0!
	tbl.buckets[bIdx].mu.Lock()
	d.PurgeReadCaches()
	tbl.buckets[bIdx].mu.Unlock()

	if got := c.slabAllocatedBytes.Load(); got != 0 {
		t.Fatalf("expected page slab freed (slabAllocatedBytes=0), got %d", got)
	}
	if got := c.cowCertAllocated.Load(); got <= 0 {
		t.Fatalf("expected cowCertAllocated > 0 while slot in skipped bucket retained cowCert, got %d", got)
	}
	if !d.HasRetainedReadCaches() {
		t.Fatal("expected HasRetainedReadCaches() == true when certificate-only slab remains allocated")
	}

	// Second PurgeReadCaches() with bucket uncontended must reclaim the cert slab.
	d.PurgeReadCaches()
	if got := c.cowCertAllocated.Load(); got != 0 {
		t.Fatalf("cowCertAllocated after second PurgeReadCaches = %d, want 0", got)
	}
	if got, want := c.remainingCOWCerts.Load(), int64(c.capacity); got != want {
		t.Fatalf("remainingCOWCerts after second PurgeReadCaches = %d, want %d", got, want)
	}
	if d.HasRetainedReadCaches() {
		t.Fatal("expected HasRetainedReadCaches() == false after certificate slab reclaimed")
	}

	// Now verify stale-generation carved certificate across blocking clear + refill + online purge:
	staleCert, staleGen, fromBudget := c.allocCOWShapeCertForBucket(bIdx)
	if !fromBudget || staleCert == nil {
		t.Fatal("expected budgeted COW cert allocation")
	}
	// Blocking clear retires staleGen and refunds unused certs in that slab,
	// leaving the 1 in-flight carved cert charged until recycled.
	d.clearLeafPageReadCacheBacking()
	if c.cowCertGenCurrent(bIdx, staleGen) {
		t.Fatal("expected staleGen to be retired after blocking clear")
	}
	// Re-admit ptr in the new generation (without cert), then verify stale-gen
	// check rejects attaching staleCert and refunds its remaining budget token.
	c.storeReadMiss(ptr, buf, true)
	if !c.storeReadMiss(ptr, buf, true) {
		t.Fatal("expected ptr to be re-admitted after blocking clear")
	}
	c.recycleCOWShapeCertForBucket(bIdx, staleCert, staleGen)

	d.PurgeReadCaches()
	if got := c.cowCertAllocated.Load(); got != 0 {
		t.Fatalf("cowCertAllocated after stale-gen cert recycle + purge = %d, want 0", got)
	}
	if got, want := c.remainingCOWCerts.Load(), int64(c.capacity); got != want {
		t.Fatalf("remainingCOWCerts after stale-gen cert recycle + purge = %d, want %d", got, want)
	}
}

func TestPurgeReadCaches_NonBlockingOnContendedShardsAndRefundsOrphanFreePages(t *testing.T) {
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
	cert := leafPageCOWShapeCert{
		shape:    valuelog.COWRecordShape{},
		identity: rootpublication.StableIdentity{},
		valid:    true,
	}
	ptr := page.LeafLogPtr{
		FileID: page.ValueLogFileID(21),
		Offset: 4096,
	}
	buf := bytes.Repeat([]byte{0x7b}, page.PageSize)
	c.storeReadMissWithCOWPolicyAndShape(ptr, buf, true, false, valuelog.COWReadLimits{}, cert)
	if !c.storeReadMissWithCOWPolicyAndShape(ptr, buf, true, false, valuelog.COWReadLimits{}, cert) {
		t.Fatal("expected ptr to be admitted")
	}

	bIdx := c.bucketIndex(newLeafPageReadCacheKey(ptr))
	shardIdx := bIdx & (leafPageReadCacheSlabShards - 1)
	slabShard := &c.slabShards[shardIdx]
	certShard := &c.cowCertShards[shardIdx]

	// 1. retireLeafPtrs must not wait on a contended slabShard.mu: calling it on
	// the same goroutine while slabShard.mu is locked must invalidate the entry
	// immediately and leave slot.data attached for reuse without deadlocking.
	slabShard.mu.Lock()
	if evicted := c.retireLeafPtrs([]page.LeafLogPtr{ptr}); evicted != 1 {
		slabShard.mu.Unlock()
		t.Fatalf("retireLeafPtrs with locked slabShard evicted = %d, want 1", evicted)
	}
	slabShard.mu.Unlock()
	if got := c.entries.Load(); got != 0 {
		t.Fatalf("entries after contended retireLeafPtrs = %d, want 0", got)
	}
	if got := c.backingBytes.Load(); got != page.PageSize {
		t.Fatalf("backingBytes after contended retireLeafPtrs = %d, want %d (backing kept attached)", got, page.PageSize)
	}

	// Re-admit ptr with COW cert, then lock BOTH slabShard.mu and certShard.mu
	// on the same goroutine and verify PurgeReadCaches() returns immediately
	// without waiting on either shard mutex while preserving retention tracking.
	c.storeReadMissWithCOWPolicyAndShape(ptr, buf, true, false, valuelog.COWReadLimits{}, cert)
	if !c.storeReadMissWithCOWPolicyAndShape(ptr, buf, true, false, valuelog.COWReadLimits{}, cert) {
		t.Fatal("expected ptr to be re-admitted")
	}
	slabShard.mu.Lock()
	certShard.mu.Lock()
	d.PurgeReadCaches()
	certShard.mu.Unlock()
	slabShard.mu.Unlock()

	if got := c.entries.Load(); got != 0 {
		t.Fatalf("entries after contended-shard PurgeReadCaches = %d, want 0", got)
	}
	if got := c.backingBytes.Load(); got != page.PageSize {
		t.Fatalf("backingBytes after contended-shard PurgeReadCaches = %d, want %d", got, page.PageSize)
	}
	if got := c.cowCertAllocated.Load(); got <= 0 {
		t.Fatalf("expected cowCertAllocated > 0 while certShard was busy, got %d", got)
	}
	if !d.HasRetainedReadCaches() {
		t.Fatal("expected HasRetainedReadCaches() == true when shards were busy during purge")
	}

	// Uncontended PurgeReadCaches() must now detach and reconcile both shards cleanly.
	d.PurgeReadCaches()
	if got := c.backingBytes.Load(); got != 0 {
		t.Fatalf("backingBytes after uncontended PurgeReadCaches = %d, want 0", got)
	}
	if got := c.slabAllocatedBytes.Load(); got != 0 {
		t.Fatalf("slabAllocatedBytes after uncontended PurgeReadCaches = %d, want 0", got)
	}
	if got := c.cowCertAllocated.Load(); got != 0 {
		t.Fatalf("cowCertAllocated after uncontended PurgeReadCaches = %d, want 0", got)
	}
	if d.HasRetainedReadCaches() {
		t.Fatal("expected HasRetainedReadCaches() == false after uncontended PurgeReadCaches")
	}

	// 2. Simulate a refill that survived a blocking clear (leaving a charged page
	// and cert on a slot after slabShard.slabs and certShard.slabs were emptied),
	// followed by retirement into freePages / freeCerts with len(slabs) == 0.
	// Verify the next nonblocking PurgeReadCaches() refunds unusedPagesLocked()
	// and unusedCertsLocked() instead of dropping freePages/freeCerts without refund.
	c.storeReadMissWithCOWPolicyAndShape(ptr, buf, true, false, valuelog.COWReadLimits{}, cert)
	if !c.storeReadMissWithCOWPolicyAndShape(ptr, buf, true, false, valuelog.COWReadLimits{}, cert) {
		t.Fatal("expected ptr to be admitted before blocking-clear race simulation")
	}

	// Hold bucket.mu while simulating the blocking-clear shard wipe after bucket
	// scan (dropping tracked slabs and refunding only unusedPagesLocked(), leaving
	// the 1 slot-resident page and 1 slot-resident cert charged).
	slabShard.mu.Lock()
	unusedPages := slabShard.unusedPagesLocked()
	slabShard.slab = nil
	slabShard.slabPos = 0
	slabShard.reserve = nil
	slabShard.freePages = nil
	slabShard.slabs = nil
	slabShard.nextSlabPages = 0
	slabShard.gen++
	slabShard.remainingPages += unusedPages
	c.remainingSlabPages.Add(unusedPages)
	c.slabAllocatedBytes.Add(-unusedPages * page.PageSize)
	slabShard.mu.Unlock()

	certShard.mu.Lock()
	unusedCerts := certShard.unusedCertsLocked()
	certShard.slab = nil
	certShard.slabPos = 0
	certShard.reserve = nil
	certShard.freeCerts = nil
	certShard.slabs = nil
	certShard.nextSlabLen = 0
	certShard.gen++
	certShard.remainingCerts += unusedCerts
	c.remainingCOWCerts.Add(unusedCerts)
	c.cowCertAllocated.Add(-unusedCerts)
	certShard.mu.Unlock()

	if got := c.slabAllocatedBytes.Load(); got != page.PageSize {
		t.Fatalf("expected 1 charged orphan page (%d bytes), got %d", page.PageSize, got)
	}
	if got := c.cowCertAllocated.Load(); got != 1 {
		t.Fatalf("expected 1 charged orphan cert, got %d", got)
	}

	// Retire the slot so its page moves into freePages while len(slabShard.slabs) == 0,
	// and move its cert into freeCerts while len(certShard.slabs) == 0.
	c.retireLeafPtrs([]page.LeafLogPtr{ptr})
	if got := c.backingBytes.Load(); got != 0 {
		t.Fatalf("backingBytes after retiring orphan page = %d, want 0", got)
	}
	if !d.HasRetainedReadCaches() {
		t.Fatal("expected HasRetainedReadCaches() == true while orphan freePages/cert remain charged")
	}

	d.PurgeReadCaches()
	if got := c.slabAllocatedBytes.Load(); got != 0 {
		t.Fatalf("slabAllocatedBytes after purging orphan freePages with no slabs = %d, want 0", got)
	}
	if got := c.cowCertAllocated.Load(); got != 0 {
		t.Fatalf("cowCertAllocated after purging orphan cert with no slabs = %d, want 0", got)
	}
	if got, want := c.remainingSlabPages.Load(), int64(c.capacity); got != want {
		t.Fatalf("remainingSlabPages after orphan refund = %d, want %d", got, want)
	}
	if got, want := c.remainingCOWCerts.Load(), int64(c.capacity); got != want {
		t.Fatalf("remainingCOWCerts after orphan refund = %d, want %d", got, want)
	}
	if d.HasRetainedReadCaches() {
		t.Fatal("expected HasRetainedReadCaches() == false after orphan refund")
	}
}

func TestPurgeReadCaches_ReclaimsCommandWALAndZipperIdleScratch(t *testing.T) {
	openBackend := func(dir string, lanes int) *DB {
		t.Helper()
		d, err := Open(Options{
			Dir:                      dir,
			CommandWAL:               true,
			JournalLanes:             lanes,
			DisableBackgroundPrune:   true,
			LeafPageReadCacheEntries: -1,
		})
		if err != nil {
			t.Fatalf("Open(lanes=%d): %v", lanes, err)
		}
		return d
	}

	val := bytes.Repeat([]byte("w18-e2-"), 16) // 112 B inline payload
	writeBatch := func(t *testing.T, d *DB, prefix string, start, count int) {
		t.Helper()
		b := d.NewBatch()
		defer func() { _ = b.Close() }()
		for i := start; i < start+count; i++ {
			k := []byte(fmt.Sprintf("%s/%06d", prefix, i))
			if err := b.Set(k, val); err != nil {
				t.Fatalf("Batch.Set(%d): %v", i, err)
			}
		}
		if err := b.WriteSync(); err != nil {
			t.Fatalf("Batch.WriteSync: %v", err)
		}
	}

	t.Run("SingleAndSiblingIsolation", func(t *testing.T) {
		dir1 := t.TempDir()
		dir2 := t.TempDir()
		d1 := openBackend(dir1, 1)
		d1Closed := false
		defer func() {
			if !d1Closed {
				_ = d1.Close()
			}
		}()
		d2 := openBackend(dir2, 1)
		defer func() { _ = d2.Close() }()

		writeBatch(t, d1, "k1", 0, 64)
		gen1 := d1.idx.Load()
		if gen1 == nil || gen1.zipper == nil {
			t.Fatal("expected non-nil gen1.zipper")
		}
		if !gen1.zipper.HasRetainedIdleScratch() {
			t.Fatal("expected gen1.zipper.HasRetainedIdleScratch() == true after batch commit")
		}
		if d1.commandJournal == nil || !d1.commandJournal.HasRetainedIdleBuffers() {
			t.Fatal("expected d1.commandJournal.HasRetainedIdleBuffers() == true after WriteSync")
		}
		if !d1.HasRetainedReadCaches() {
			t.Fatal("expected d1.HasRetainedReadCaches() == true when zipper scratch and command WAL hold idle buffers")
		}

		// Purge d1 and verify both domains drop to false.
		d1.PurgeReadCaches()
		if gen1.zipper.HasRetainedIdleScratch() {
			t.Fatal("expected gen1.zipper.HasRetainedIdleScratch() == false after PurgeReadCaches")
		}
		if d1.commandJournal.HasRetainedIdleBuffers() {
			t.Fatal("expected d1.commandJournal.HasRetainedIdleBuffers() == false after PurgeReadCaches")
		}
		if d1.HasRetainedReadCaches() {
			t.Fatal("expected d1.HasRetainedReadCaches() == false after PurgeReadCaches")
		}

		// Activity on sibling DB d2 must NOT flip idle d1 back to true.
		writeBatch(t, d2, "k2", 0, 64)
		if !d2.HasRetainedReadCaches() {
			t.Fatal("expected sibling d2.HasRetainedReadCaches() == true after batch commit")
		}
		if gen1.zipper.HasRetainedIdleScratch() {
			t.Fatal("sibling d2 activity dirtied idle d1 gen1.zipper.HasRetainedIdleScratch()")
		}
		if d1.HasRetainedReadCaches() {
			t.Fatal("sibling d2 activity dirtied idle d1.HasRetainedReadCaches()")
		}

		// Post-purge write + checkpoint + close + reopen parity.
		writeBatch(t, d1, "k1", 64, 32)
		if err := d1.Checkpoint(); err != nil {
			t.Fatalf("d1.Checkpoint: %v", err)
		}
		if err := d1.Close(); err != nil {
			t.Fatalf("d1.Close: %v", err)
		}
		d1Closed = true

		reopened := openBackend(dir1, 1)
		defer func() { _ = reopened.Close() }()
		for i := 0; i < 96; i++ {
			k := []byte(fmt.Sprintf("k1/%06d", i))
			got, err := reopened.Get(k)
			if err != nil {
				t.Fatalf("reopened.Get(%q): %v", k, err)
			}
			if !bytes.Equal(got, val) {
				t.Fatalf("reopened.Get(%q) mismatch", k)
			}
		}
	})

	t.Run("MultiLaneCommandJournalPool", func(t *testing.T) {
		dir := t.TempDir()
		d := openBackend(dir, 2)
		defer func() { _ = d.Close() }()

		writeBatch(t, d, "pool", 0, 64)
		if d.commandJournalPool == nil {
			t.Fatal("expected non-nil commandJournalPool for JournalLanes=2")
		}
		if !d.commandJournalPool.HasRetainedIdleBuffers() {
			t.Fatal("expected commandJournalPool.HasRetainedIdleBuffers() == true after WriteSync")
		}
		if !d.HasRetainedReadCaches() {
			t.Fatal("expected d.HasRetainedReadCaches() == true")
		}
		d.PurgeReadCaches()
		if d.commandJournalPool.HasRetainedIdleBuffers() {
			t.Fatal("expected commandJournalPool.HasRetainedIdleBuffers() == false after PurgeReadCaches")
		}
		if d.HasRetainedReadCaches() {
			t.Fatal("expected d.HasRetainedReadCaches() == false after PurgeReadCaches")
		}
	})
}
