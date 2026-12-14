package pager

import (
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"weak"

	"treedb.dev/engine/page"
)

func makeTestRouteEntry(pageID uint64, child uint64) *InternalRouteEntry {
	return &InternalRouteEntry{
		PageID:      pageID,
		Prefix:      []byte("pfx/"),
		SuffixData:  []byte("a" + "b"),
		SuffixEnds:  []uint16{1, 2},
		Children:    []uint64{child, child + 1},
		ChildRoutes: make([]atomic.Pointer[InternalRouteEntry], 2),
	}
}

func TestInternalRouteCacheBasicAndInvalidations(t *testing.T) {
	dir := t.TempDir()
	p, err := Open(filepath.Join(dir, "index.db"), 64*1024)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = p.Close() }()

	if _, err := p.Alloc(16); err != nil {
		t.Fatalf("Alloc: %v", err)
	}

	// Initially empty.
	if got := p.GetInternalRoute(2); got != nil {
		t.Fatalf("expected nil on cold cache, got %+v", got)
	}

	// Basic Put / Get / Invalidate.
	e2 := makeTestRouteEntry(2, 100)
	p.PutInternalRoute(2, e2)
	if got := p.GetInternalRoute(2); got != e2 {
		t.Fatalf("GetInternalRoute(2) = %p, want %p", got, e2)
	}
	p.InvalidateInternalRoute(2)
	if got := p.GetInternalRoute(2); got != nil {
		t.Fatalf("expected nil after InvalidateInternalRoute, got %+v", got)
	}

	// Mismatched PageID on Put is ignored.
	p.PutInternalRoute(2, makeTestRouteEntry(3, 200))
	if got := p.GetInternalRoute(2); got != nil {
		t.Fatalf("expected nil for mismatched PageID Put, got %+v", got)
	}

	// Write (writeViewWithWork) invalidates target page.
	p.PutInternalRoute(4, makeTestRouteEntry(4, 104))
	p.PutInternalRoute(5, makeTestRouteEntry(5, 105))
	blank := make([]byte, page.PageSize)
	if err := p.Write(4, blank); err != nil {
		t.Fatalf("Write(4): %v", err)
	}
	if got := p.GetInternalRoute(4); got != nil {
		t.Fatalf("expected nil after Write(4), got %+v", got)
	}
	if got := p.GetInternalRoute(5); got == nil {
		t.Fatalf("expected page 5 to remain cached after Write(4)")
	}

	// WriteAdjacentViewsWithWork (writeOwnedSpanWithWork) invalidates both pages.
	p.PutInternalRoute(6, makeTestRouteEntry(6, 106))
	p.PutInternalRoute(7, makeTestRouteEntry(7, 107))
	if _, _, ok, err := p.WriteAdjacentViewsWithWork(6, blank, blank, nil); err != nil || !ok {
		t.Fatalf("WriteAdjacentViewsWithWork(6): ok=%v err=%v", ok, err)
	}
	if got := p.GetInternalRoute(6); got != nil {
		t.Fatalf("expected nil after WriteAdjacentViewsWithWork on page 6")
	}
	if got := p.GetInternalRoute(7); got != nil {
		t.Fatalf("expected nil after WriteAdjacentViewsWithWork on page 7")
	}

	// GetForWrite invalidates target page.
	p.PutInternalRoute(8, makeTestRouteEntry(8, 108))
	if _, err := p.GetForWrite(8); err != nil {
		t.Fatalf("GetForWrite(8): %v", err)
	}
	if got := p.GetInternalRoute(8); got != nil {
		t.Fatalf("expected nil after GetForWrite(8)")
	}

	// MarkUnverified invalidates target page.
	p.MarkVerified(9)
	p.PutInternalRoute(9, makeTestRouteEntry(9, 109))
	p.MarkUnverified(9)
	if got := p.GetInternalRoute(9); got != nil {
		t.Fatalf("expected nil after MarkUnverified(9)")
	}

	// Truncate clears cache.
	p.PutInternalRoute(10, makeTestRouteEntry(10, 110))
	if err := p.Truncate(20); err != nil {
		t.Fatalf("Truncate(20): %v", err)
	}
	if got := p.GetInternalRoute(10); got != nil {
		t.Fatalf("expected nil after Truncate")
	}

	// SetPageCount clears cache.
	p.PutInternalRoute(11, makeTestRouteEntry(11, 111))
	p.SetPageCount(20)
	if got := p.GetInternalRoute(11); got != nil {
		t.Fatalf("expected nil after SetPageCount")
	}

	// Close clears cache.
	p.PutInternalRoute(12, makeTestRouteEntry(12, 112))
	if err := p.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := p.GetInternalRoute(12); got != nil {
		t.Fatalf("expected nil after Close")
	}
}

func TestInternalRouteCachePrimaryBankForwarding(t *testing.T) {
	dir := t.TempDir()
	primary, err := Open(filepath.Join(dir, "primary.db"), 64*1024)
	if err != nil {
		t.Fatalf("Open primary: %v", err)
	}
	defer func() { _ = primary.Close() }()

	companion, err := Open(filepath.Join(dir, "companion.db"), 64*1024)
	if err != nil {
		t.Fatalf("Open companion: %v", err)
	}
	defer func() { _ = companion.Close() }()

	if _, err := primary.Alloc(8); err != nil {
		t.Fatalf("primary.Alloc: %v", err)
	}
	if _, err := companion.Alloc(8); err != nil {
		t.Fatalf("companion.Alloc: %v", err)
	}
	if err := primary.AttachPrimaryBankPager(companion); err != nil {
		t.Fatalf("AttachPrimaryBankPager: %v", err)
	}

	bankID := page.PrimaryBankNamespace + 3
	orig := makeTestRouteEntry(bankID, 300)
	primary.PutInternalRoute(bankID, orig)

	// Original entry must not have been mutated.
	if orig.PageID != bankID {
		t.Fatalf("orig.PageID mutated to %d, want %d", orig.PageID, bankID)
	}

	// Both primary (namespaced) and companion (local) see the cached entry with local PageID.
	gotPrimary := primary.GetInternalRoute(bankID)
	gotCompanion := companion.GetInternalRoute(3)
	if gotPrimary == nil || gotCompanion == nil {
		t.Fatalf("expected cache hit on both primary (%v) and companion (%v)", gotPrimary, gotCompanion)
	}
	if gotPrimary != gotCompanion {
		t.Fatalf("expected identical cached pointer across primary and companion")
	}
	if gotCompanion.PageID != 3 {
		t.Fatalf("companion entry PageID = %d, want 3", gotCompanion.PageID)
	}

	// InvalidateInternalRoute forwards to companion.
	primary.InvalidateInternalRoute(bankID)
	if companion.GetInternalRoute(3) != nil || primary.GetInternalRoute(bankID) != nil {
		t.Fatalf("expected invalidation via primary to clear companion")
	}

	// Write via primary invalidates companion.
	primary.PutInternalRoute(bankID, makeTestRouteEntry(bankID, 301))
	if err := primary.Write(bankID, make([]byte, page.PageSize)); err != nil {
		t.Fatalf("primary.Write(bankID): %v", err)
	}
	if companion.GetInternalRoute(3) != nil {
		t.Fatalf("expected primary.Write(bankID) to invalidate companion")
	}

	// GetForWrite via primary invalidates companion.
	primary.PutInternalRoute(bankID, makeTestRouteEntry(bankID, 302))
	if _, err := primary.GetForWrite(bankID); err != nil {
		t.Fatalf("primary.GetForWrite(bankID): %v", err)
	}
	if companion.GetInternalRoute(3) != nil {
		t.Fatalf("expected primary.GetForWrite(bankID) to invalidate companion")
	}

	// MarkUnverified via primary invalidates companion.
	primary.MarkVerified(bankID)
	primary.PutInternalRoute(bankID, makeTestRouteEntry(bankID, 303))
	primary.MarkUnverified(bankID)
	if companion.GetInternalRoute(3) != nil {
		t.Fatalf("expected primary.MarkUnverified(bankID) to invalidate companion")
	}
}

func TestInternalRouteCacheZeroAllocs(t *testing.T) {
	dir := t.TempDir()
	p, err := Open(filepath.Join(dir, "index.db"), 64*1024)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = p.Close() }()

	if _, err := p.Alloc(8); err != nil {
		t.Fatalf("Alloc: %v", err)
	}

	missAllocs := testing.AllocsPerRun(1000, func() {
		if p.GetInternalRoute(2) != nil {
			t.Fatal("unexpected hit")
		}
	})
	if missAllocs != 0 {
		t.Fatalf("GetInternalRoute miss allocs = %v, want 0", missAllocs)
	}

	entry := makeTestRouteEntry(2, 42)
	p.PutInternalRoute(2, entry)
	hitAllocs := testing.AllocsPerRun(1000, func() {
		if p.GetInternalRoute(2) != entry {
			t.Fatal("expected hit")
		}
	})
	if hitAllocs != 0 {
		t.Fatalf("GetInternalRoute hit allocs = %v, want 0", hitAllocs)
	}
}

func TestInternalRouteCacheConcurrentRace(t *testing.T) {
	dir := t.TempDir()
	p, err := Open(filepath.Join(dir, "index.db"), 64*1024)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = p.Close() }()

	if _, err := p.Alloc(32); err != nil {
		t.Fatalf("Alloc: %v", err)
	}
	blank := make([]byte, page.PageSize)

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				pid := uint64(2 + (i+id)%20)
				switch (i + id) % 6 {
				case 0, 1:
					if e := p.GetInternalRoute(pid); e != nil && e.PageID != pid {
						t.Errorf("slot mismatch: got PageID %d for %d", e.PageID, pid)
					}
				case 2:
					p.PutInternalRoute(pid, makeTestRouteEntry(pid, pid*10))
				case 3:
					p.InvalidateInternalRoute(pid)
				case 4:
					p.MarkUnverified(pid)
				case 5:
					if id%2 == 0 {
						_, _ = p.GetForWrite(pid)
					} else {
						_ = p.Write(pid, blank)
					}
				}
			}
		}(g)
	}
	wg.Wait()
}

func cbSwizzleFindCollidingIDs(target uint64, want int) []uint64 {
	slot := internalRouteSlot(target)
	out := make([]uint64, 0, want)
	for id := uint64(2); len(out) < want; id++ {
		if id == target {
			continue
		}
		if internalRouteSlot(id) == slot {
			out = append(out, id)
		}
	}
	return out
}

func TestInternalRouteSwizzleHashEvictionAndPageReuseRace(t *testing.T) {
	t.Run("hash_collision_eviction_and_overwrite_invalidates", func(t *testing.T) {
		dir := t.TempDir()
		p, err := Open(filepath.Join(dir, "index.db"), 64*1024)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = p.Close() }()

		colliding := cbSwizzleFindCollidingIDs(2, 3)
		id0, id1, id2 := uint64(2), colliding[0], colliding[1]
		e0 := makeTestRouteEntry(id0, 100)
		e1 := makeTestRouteEntry(id1, 200)
		e2 := makeTestRouteEntry(id2, 300)

		p.PutInternalRoute(id0, e0)
		p.PutInternalRoute(id1, e1)
		if e0.IsInvalidated() || e1.IsInvalidated() {
			t.Fatalf("live entries must not be invalidated before eviction")
		}
		// Third colliding ID evicts one of {e0, e1}; evicted entry MUST be invalidated.
		p.PutInternalRoute(id2, e2)
		evictedCount := 0
		if e0.IsInvalidated() {
			evictedCount++
		}
		if e1.IsInvalidated() {
			evictedCount++
		}
		if evictedCount != 1 {
			t.Fatalf("expected exactly 1 hash-evicted entry invalidated, got %d (e0=%v e1=%v)", evictedCount, e0.IsInvalidated(), e1.IsInvalidated())
		}
		if e2.IsInvalidated() {
			t.Fatalf("newly inserted entry must not be invalidated")
		}

		// Overwriting same pageID invalidates prior entry.
		e2New := makeTestRouteEntry(id2, 301)
		p.PutInternalRoute(id2, e2New)
		if !e2.IsInvalidated() {
			t.Fatalf("overwritten entry e2 must be marked invalidated")
		}
		if e2New.IsInvalidated() || p.GetInternalRoute(id2) != e2New {
			t.Fatalf("replacement entry e2New must remain live")
		}

		// ClearInternalRouteCache bumps routeEpoch and rejects stale epoch entries.
		epBefore := p.RouteEpoch()
		if e2New.Epoch != epBefore {
			t.Fatalf("e2New.Epoch=%d, want %d", e2New.Epoch, epBefore)
		}
		p.ClearInternalRouteCache()
		if p.RouteEpoch() <= epBefore {
			t.Fatalf("RouteEpoch did not advance after ClearInternalRouteCache: %d <= %d", p.RouteEpoch(), epBefore)
		}
		if p.GetInternalRoute(id2) != nil {
			t.Fatalf("expected nil after ClearInternalRouteCache")
		}
	})

	t.Run("cross_pager_domain_isolation", func(t *testing.T) {
		dir := t.TempDir()
		primary, err := Open(filepath.Join(dir, "primary.db"), 64*1024)
		if err != nil {
			t.Fatalf("Open primary: %v", err)
		}
		defer func() { _ = primary.Close() }()

		companion, err := Open(filepath.Join(dir, "companion.db"), 64*1024)
		if err != nil {
			t.Fatalf("Open companion: %v", err)
		}
		defer func() { _ = companion.Close() }()

		if _, err := primary.Alloc(8); err != nil {
			t.Fatalf("primary.Alloc: %v", err)
		}
		if _, err := companion.Alloc(8); err != nil {
			t.Fatalf("companion.Alloc: %v", err)
		}
		if err := primary.AttachPrimaryBankPager(companion); err != nil {
			t.Fatalf("AttachPrimaryBankPager: %v", err)
		}

		bankID := page.PrimaryBankNamespace + 4
		orig := makeTestRouteEntry(bankID, 400)
		primary.PutInternalRoute(bankID, orig)

		got, owner := primary.GetInternalRouteWithOwner(bankID)
		if got == nil || owner != companion {
			t.Fatalf("GetInternalRouteWithOwner(bankID) = (%p, %p), want owner companion %p", got, owner, companion)
		}
		if localID, same := primary.ResolveLocalRouteID(bankID, companion); !same || localID != 4 {
			t.Fatalf("ResolveLocalRouteID(bankID, companion) = (%d, %v), want (4, true)", localID, same)
		}
		if _, same := primary.ResolveLocalRouteID(bankID, primary); same {
			t.Fatalf("ResolveLocalRouteID(bankID, primary) must be false across primary/companion boundary")
		}
		if _, same := primary.ResolveLocalRouteID(4, companion); same {
			t.Fatalf("ResolveLocalRouteID(local4, companion) must be false across companion/primary boundary")
		}
		// Companion ClearInternalRouteCache must bump only companion.RouteEpoch.
		primaryEp := primary.RouteEpoch()
		compEp := companion.RouteEpoch()
		companion.ClearInternalRouteCache()
		if companion.RouteEpoch() <= compEp {
			t.Fatalf("companion.RouteEpoch did not bump")
		}
		if primary.RouteEpoch() != primaryEp {
			t.Fatalf("primary.RouteEpoch unexpectedly changed")
		}

		// Overlay + fallback isolation.
		overlay, err := NewOverlay(64*1024, 1000, primary)
		if err != nil {
			t.Fatalf("NewOverlay: %v", err)
		}
		defer func() { _ = overlay.Close() }()

		baseEntry := makeTestRouteEntry(3, 300)
		primary.PutInternalRoute(3, baseEntry)
		ovEntry := makeTestRouteEntry(1002, 3)
		overlay.PutInternalRoute(1002, ovEntry)

		gotBase, baseOwner := overlay.GetInternalRouteWithOwner(3)
		if gotBase != baseEntry || baseOwner != primary {
			t.Fatalf("overlay lookup of fallback page returned (%p, %p), want (%p, %p)", gotBase, baseOwner, baseEntry, primary)
		}
		gotOv, ovOwner := overlay.GetInternalRouteWithOwner(1002)
		if gotOv != ovEntry || ovOwner != overlay {
			t.Fatalf("overlay lookup of local page returned (%p, %p), want (%p, %p)", gotOv, ovOwner, ovEntry, overlay)
		}
		if _, same := overlay.ResolveLocalRouteID(3, overlay); same {
			t.Fatalf("fallback page must not match overlay owner")
		}
		if localID, same := overlay.ResolveLocalRouteID(1002, overlay); !same || localID != 1002 {
			t.Fatalf("overlay page ResolveLocalRouteID = (%d, %v), want (1002, true)", localID, same)
		}
	})

	t.Run("concurrent_swizzle_hash_eviction_and_clear_race", func(t *testing.T) {
		dir := t.TempDir()
		p, err := Open(filepath.Join(dir, "race_swizzle.db"), 64*1024)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = p.Close() }()

		if _, err := p.Alloc(16); err != nil {
			t.Fatalf("Alloc: %v", err)
		}
		parentID := uint64(3)
		childID := uint64(4)
		colliding := cbSwizzleFindCollidingIDs(childID, 4)

		parent := makeTestRouteEntry(parentID, childID)
		p.PutInternalRoute(parentID, parent)
		p.PutInternalRoute(childID, makeTestRouteEntry(childID, 50))

		blank := make([]byte, page.PageSize)
		var wg sync.WaitGroup
		for g := 0; g < 6; g++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				for i := 0; i < 1000; i++ {
					pr, owner := p.GetInternalRouteWithOwner(parentID)
					if pr == nil || owner == nil {
						p.PutInternalRoute(parentID, makeTestRouteEntry(parentID, childID))
						continue
					}
					if c := pr.ChildRoutes[0].Load(); c != nil {
						if c.IsInvalidated() || c.Epoch != owner.RouteEpoch() || c.PageID != childID {
							pr.ClearSwizzledChild(0, c)
						}
					} else if next, nextOwner := p.GetInternalRouteWithOwner(childID); next != nil && nextOwner == owner {
						pr.SwizzleChild(0, next, owner.RouteEpoch())
					}
				}
			}(g)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 1000; i++ {
				switch i % 5 {
				case 0:
					p.PutInternalRoute(childID, makeTestRouteEntry(childID, uint64(50+i)))
				case 1:
					// Insert two distinct colliding IDs so the 2-way set overflows and
					// genuinely exercises hash-collision eviction of childID.
					c0 := colliding[(i/5)%len(colliding)]
					c1 := colliding[((i/5)+1)%len(colliding)]
					p.PutInternalRoute(c0, makeTestRouteEntry(c0, uint64(100+i)))
					p.PutInternalRoute(c1, makeTestRouteEntry(c1, uint64(200+i)))
				case 2:
					p.InvalidateInternalRoute(childID)
				case 3:
					_ = p.Write(childID, blank)
				case 4:
					if (i+1)%25 == 0 {
						p.ClearInternalRouteCache()
					}
				}
			}
		}()
		wg.Wait()
	})

	t.Run("evicted_swizzled_child_reclaimed_by_gc", func(t *testing.T) {
		dir := t.TempDir()
		p, err := Open(filepath.Join(dir, "gc_swizzle.db"), 64*1024)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = p.Close() }()

		parentID := uint64(3)
		childID := uint64(4)
		grandchildID := uint64(5)
		parent := makeTestRouteEntry(parentID, childID)
		p.PutInternalRoute(parentID, parent)

		childCleaned := make(chan struct{}, 1)
		grandchildCleaned := make(chan struct{}, 1)
		var childWP, grandchildWP weak.Pointer[InternalRouteEntry]
		func() {
			child := makeTestRouteEntry(childID, grandchildID)
			grandchild := makeTestRouteEntry(grandchildID, 99)
			p.PutInternalRoute(childID, child)
			p.PutInternalRoute(grandchildID, grandchild)
			runtime.AddCleanup(child, func(ch chan struct{}) {
				select {
				case ch <- struct{}{}:
				default:
				}
			}, childCleaned)
			runtime.AddCleanup(grandchild, func(ch chan struct{}) {
				select {
				case ch <- struct{}{}:
				default:
				}
			}, grandchildCleaned)
			// Swizzle parent -> child -> grandchild via eviction-unlinked SwizzleChild.
			if !parent.SwizzleChild(0, child, p.RouteEpoch()) {
				t.Fatalf("expected parent.SwizzleChild(0, child) to succeed")
			}
			if !child.SwizzleChild(0, grandchild, p.RouteEpoch()) {
				t.Fatalf("expected child.SwizzleChild(0, grandchild) to succeed")
			}
			childWP = weak.Make(child)
			grandchildWP = weak.Make(grandchild)
		}()

		// Evict child and grandchild from internalRoutes via hash collisions WITHOUT
		// re-traversing parent.ChildRoutes[0]; parent remains strongly live in cache.
		for _, id := range cbSwizzleFindCollidingIDs(childID, 3) {
			p.PutInternalRoute(id, makeTestRouteEntry(id, 1000))
		}
		for _, id := range cbSwizzleFindCollidingIDs(grandchildID, 3) {
			p.PutInternalRoute(id, makeTestRouteEntry(id, 2000))
		}
		// Immediately after eviction (before any read or GC), parent's swizzled slot must already be unlinked.
		if parent.SwizzledChild(0) != nil {
			t.Fatalf("expected parent.SwizzledChild(0) == nil immediately upon child eviction")
		}

		for i := 0; i < 20; i++ {
			runtime.GC()
			runtime.Gosched()
			if childWP.Value() == nil && grandchildWP.Value() == nil {
				break
			}
		}
		if childWP.Value() != nil {
			t.Fatalf("evicted swizzled child was retained by parent (weak still non-nil)")
		}
		if grandchildWP.Value() != nil {
			t.Fatalf("evicted swizzled grandchild was retained (weak still non-nil)")
		}
		// Wait briefly for asynchronous runtime.AddCleanup callbacks to fire.
		deadline := time.After(2 * time.Second)
		for _, ch := range []chan struct{}{childCleaned, grandchildCleaned} {
			select {
			case <-ch:
			case <-deadline:
				t.Fatalf("timed out waiting for AddCleanup callback after weak.Pointer cleared")
			}
		}
		if parent.SwizzledChild(0) != nil {
			t.Fatalf("expected parent.SwizzledChild(0) == nil after GC reclamation")
		}
		runtime.KeepAlive(parent)
	})

	t.Run("swizzle_rejects_mismatched_parent_epoch", func(t *testing.T) {
		dir := t.TempDir()
		p, err := Open(filepath.Join(dir, "epoch_swizzle.db"), 64*1024)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = p.Close() }()

		oldParent := makeTestRouteEntry(3, 4)
		p.PutInternalRoute(3, oldParent) // Epoch E

		p.ClearInternalRouteCache() // Epoch E+1
		newEpoch := p.RouteEpoch()
		newChild := makeTestRouteEntry(4, 99)
		p.PutInternalRoute(4, newChild) // Epoch E+1

		if oldParent.SwizzleChild(0, newChild, newEpoch) {
			t.Fatalf("SwizzleChild must reject parent from stale epoch %d when curEpoch=%d", oldParent.Epoch, newEpoch)
		}
		if oldParent.SwizzledChild(0) != nil {
			t.Fatalf("expected oldParent.SwizzledChild(0) == nil after rejected swizzle")
		}
	})

	t.Run("concurrent_same_page_put_never_duplicates_across_ways", func(t *testing.T) {
		dir := t.TempDir()
		p, err := Open(filepath.Join(dir, "no_dup_ways.db"), 64*1024)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = p.Close() }()

		const targetID = uint64(42)
		slot := internalRouteSlot(targetID)
		colliders := cbSwizzleFindCollidingIDs(targetID, 2)
		if len(colliders) < 2 {
			t.Fatalf("expected at least 2 colliding IDs for page %d", targetID)
		}

		// Repeatedly fill both ways of the target set with distinct colliders so
		// neither way holds targetID, then launch two synchronized publishers for
		// targetID to exercise victim selection concurrently and assert targetID
		// is never populated in both ways at once.
		for iter := 0; iter < 300; iter++ {
			p.PutInternalRoute(colliders[0], makeTestRouteEntry(colliders[0], uint64(100+iter)))
			p.PutInternalRoute(colliders[1], makeTestRouteEntry(colliders[1], uint64(200+iter)))

			start := make(chan struct{})
			var wg sync.WaitGroup
			for g := 0; g < 2; g++ {
				wg.Add(1)
				go func(id int) {
					defer wg.Done()
					<-start
					p.PutInternalRoute(targetID, makeTestRouteEntry(targetID, uint64(1000+id*1000+iter)))
				}(g)
			}
			close(start)
			wg.Wait()

			if c := p.internalRoutes.Load(); c != nil {
				set := &c[slot]
				set.mu.Lock()
				e0 := set.ways[0].Load()
				e1 := set.ways[1].Load()
				dup := e0 != nil && e1 != nil && e0.PageID == targetID && e1.PageID == targetID
				set.mu.Unlock()
				if dup {
					t.Fatalf("iter=%d: concurrent PutInternalRoute populated both ways with pageID=%d", iter, targetID)
				}
			}
			p.InvalidateInternalRoute(targetID)
		}
	})

	t.Run("clear_isolates_table_generations_and_advances_epoch", func(t *testing.T) {
		dir := t.TempDir()
		p, err := Open(filepath.Join(dir, "gen_isolation.db"), 64*1024)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = p.Close() }()

		const pageID = uint64(7)
		p.PutInternalRoute(pageID, makeTestRouteEntry(pageID, 10))
		tbl0 := p.internalRoutes.Load()
		ep0 := p.RouteEpoch()
		if tbl0 == nil {
			t.Fatalf("expected initial route table")
		}

		p.ClearInternalRouteCache()
		ep1 := p.RouteEpoch()
		if ep1 <= ep0 {
			t.Fatalf("expected RouteEpoch to advance across ClearInternalRouteCache: %d <= %d", ep1, ep0)
		}
		if p.internalRoutes.Load() != nil {
			t.Fatalf("expected nil internalRoutes after ClearInternalRouteCache")
		}

		p.PutInternalRoute(pageID, makeTestRouteEntry(pageID, 20))
		tbl1 := p.internalRoutes.Load()
		if tbl1 == nil || tbl1 == tbl0 {
			t.Fatalf("expected distinct route table instance after ClearInternalRouteCache")
		}
		got := p.GetInternalRoute(pageID)
		if got == nil || got.Epoch != ep1 {
			t.Fatalf("expected entry bound to generation epoch %d, got %+v", ep1, got)
		}

		// Concurrent PutInternalRoute + ClearInternalRouteCache stress: every
		// entry observed via GetInternalRoute must match the active table's
		// generation and never carry a future or stale mismatched epoch.
		var wg sync.WaitGroup
		var badEpoch atomic.Bool
		for g := 0; g < 4; g++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				for i := 0; i < 300; i++ {
					pid := uint64(10 + (i+id)%8)
					p.PutInternalRoute(pid, makeTestRouteEntry(pid, uint64(i)))
					if e := p.GetInternalRoute(pid); e != nil {
						if e.Epoch > p.RouteEpoch() {
							badEpoch.Store(true)
						}
					}
				}
			}(g)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 150; i++ {
				p.ClearInternalRouteCache()
			}
		}()
		wg.Wait()
		if badEpoch.Load() {
			t.Fatalf("observed cached entry with epoch exceeding current RouteEpoch")
		}

		// Deterministic delayed-publisher generation test: park a publisher right
		// after it loads generation table tblA (before locking tblA[slot].mu),
		// then clear the cache and publish freshEntry into generation tblB
		// (epoch E+1). Resuming the delayed publisher must invalidate its stale
		// entry without displacing or invalidating freshEntry.
		p.PutInternalRoute(pageID, makeTestRouteEntry(pageID, 30))
		tblA := p.internalRoutes.Load()
		if tblA == nil {
			t.Fatalf("expected active route table tblA")
		}
		staleEntry := makeTestRouteEntry(pageID, 31)
		freshEntry := makeTestRouteEntry(pageID, 32)

		tableLoaded := make(chan struct{})
		releasePublisher := make(chan struct{})
		var hookedOnce atomic.Bool
		hook := func() {
			if hookedOnce.CompareAndSwap(false, true) {
				close(tableLoaded)
				<-releasePublisher
			}
		}
		p.testAfterRouteTableLoad.Store(&hook)

		delayedDone := make(chan struct{})
		go func() {
			defer close(delayedDone)
			p.PutInternalRoute(pageID, staleEntry)
		}()
		select {
		case <-tableLoaded:
		case <-time.After(2 * time.Second):
			p.testAfterRouteTableLoad.Store(nil)
			close(releasePublisher)
			<-delayedDone
			t.Fatalf("delayed publisher did not reach table-load boundary")
		}
		p.testAfterRouteTableLoad.Store(nil)

		p.ClearInternalRouteCache()
		p.PutInternalRoute(pageID, freshEntry)
		close(releasePublisher)
		<-delayedDone

		if !staleEntry.IsInvalidated() {
			t.Fatalf("expected delayed staleEntry to be invalidated after generation change")
		}
		if freshEntry.IsInvalidated() {
			t.Fatalf("delayed publisher invalidated current-generation freshEntry")
		}
		if cur := p.GetInternalRoute(pageID); cur != freshEntry {
			t.Fatalf("delayed publisher displaced current route: got=%p want=%p", cur, freshEntry)
		}
	})
}
