package db

import (
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"slices"
	"sync"
	"testing"

	"treedb.dev/engine/batch"
	"treedb.dev/engine/page"
	"treedb.dev/internal/freelist"
	"treedb.dev/internal/pager"
)

func newTestAllocTrackerPager(t *testing.T, initialPages int) (*allocTracker, *freelist.Allocator, *pager.Pager) {
	t.Helper()
	p, err := pager.Open(filepath.Join(t.TempDir(), "alloc_tracker.db"), 64*4096)
	if err != nil {
		t.Fatalf("pager.Open: %v", err)
	}
	t.Cleanup(func() { _ = p.Close() })
	if initialPages > 0 {
		if _, err := p.Alloc(initialPages); err != nil {
			t.Fatalf("pager.Alloc(%d): %v", initialPages, err)
		}
	}
	a := freelist.New(p, 0)
	return newAllocTracker(a), a, p
}

func TestAllocTrackerAllocManyFreeManyAndFreeAll(t *testing.T) {
	tracker, alloc, _ := newTestAllocTrackerPager(t, 2)

	if ids, err := tracker.AllocMany(0, 0); err != nil || len(ids) != 0 {
		t.Fatalf("AllocMany(0, 0) = (%v, %v), want (nil, nil)", ids, err)
	}
	if err := tracker.FreeMany(nil); err != nil {
		t.Fatalf("FreeMany(nil) = %v, want nil", err)
	}

	ids, err := tracker.AllocMany(10, 0)
	if err != nil {
		t.Fatalf("AllocMany(10): %v", err)
	}
	if len(ids) != 10 {
		t.Fatalf("len(ids)=%d want 10", len(ids))
	}
	gotPages := tracker.Pages()
	slices.Sort(gotPages)
	wantPages := append([]uint64(nil), ids...)
	slices.Sort(wantPages)
	if !reflect.DeepEqual(gotPages, wantPages) {
		t.Fatalf("tracker.Pages()=%v want %v", gotPages, wantPages)
	}

	// Free middle/tail subset in one FreeMany call.
	toFree := []uint64{ids[2], ids[5], ids[8], ids[9]}
	if err := tracker.FreeMany(toFree); err != nil {
		t.Fatalf("FreeMany: %v", err)
	}
	gotPages = tracker.Pages()
	slices.Sort(gotPages)
	wantRemain := []uint64{ids[0], ids[1], ids[3], ids[4], ids[6], ids[7]}
	slices.Sort(wantRemain)
	if !reflect.DeepEqual(gotPages, wantRemain) {
		t.Fatalf("after FreeMany Pages()=%v want %v", gotPages, wantRemain)
	}
	if got := alloc.Head(); got == 0 {
		t.Fatal("expected freed pages to populate freelist head")
	}

	// FreeAll rolls back all remaining tracked pages.
	if err := tracker.FreeAll(); err != nil {
		t.Fatalf("FreeAll: %v", err)
	}
	if rem := tracker.Pages(); len(rem) != 0 {
		t.Fatalf("after FreeAll Pages()=%v want empty", rem)
	}
}

func TestAllocTrackerFreeManyPartialErrorRemovesCommittedPrefixOnly(t *testing.T) {
	// Pre-allocate enough pages to seed a freelist head leaving exactly 2 slots
	// free before FreeMany must allocate/init a new freelist head page.
	seedCount := page.MaxFreeIDs - 1 // 1 page becomes head, MaxFreeIDs-2 fill slots -> 2 free slots left
	tracker, alloc, p := newTestAllocTrackerPager(t, seedCount+10)

	seed := make([]uint64, seedCount)
	for i := range seed {
		seed[i] = uint64(i + 1) // valid non-zero page IDs
	}
	if err := alloc.FreeMany(seed); err != nil {
		t.Fatalf("seed alloc.FreeMany: %v", err)
	}

	// Allocate 3 tracked pages via tracker (reused from freelist).
	tracked, err := tracker.AllocMany(3, 0)
	if err != nil {
		t.Fatalf("tracker.AllocMany(3): %v", err)
	}
	// Refill the freelist head back to leaving exactly 2 slots free by freeing
	// 3 other valid unallocated pages directly into alloc.
	refill := []uint64{uint64(seedCount + 1), uint64(seedCount + 2), uint64(seedCount + 3)}
	if err := alloc.FreeMany(refill); err != nil {
		t.Fatalf("refill alloc.FreeMany: %v", err)
	}

	// Non-FreeManyError (page 0 validation) must remove 0 pages from tracker.
	if err := tracker.FreeMany([]uint64{tracked[0], 0, tracked[1]}); err == nil {
		t.Fatal("expected error freeing page 0")
	}
	if got := len(tracker.Pages()); got != 3 {
		t.Fatalf("after page-0 error tracked count=%d want 3", got)
	}

	// Trigger *freelist.FreeManyError{Processed: 2}:
	// tracked[0], tracked[1] fit in the 2 remaining slots of head;
	// outOfBounds fails initHeadWithFreeIDs; tracked[2] is unprocessed.
	outOfBounds := p.PageCount() + 100
	err = tracker.FreeMany([]uint64{tracked[0], tracked[1], outOfBounds, tracked[2]})
	var fe *freelist.FreeManyError
	if err == nil || !errors.As(err, &fe) {
		t.Fatalf("FreeMany err=%v, want *freelist.FreeManyError", err)
	}
	if fe.Processed != 2 {
		t.Fatalf("FreeManyError.Processed=%d want 2", fe.Processed)
	}

	// Only committed prefix (tracked[0], tracked[1]) may be removed; tracked[2] MUST remain.
	gotRemain := tracker.Pages()
	if !reflect.DeepEqual(gotRemain, []uint64{tracked[2]}) {
		t.Fatalf("remaining tracked pages=%v want [%d]", gotRemain, tracked[2])
	}
	if err := tracker.FreeAll(); err != nil {
		t.Fatalf("FreeAll remaining tracked page: %v", err)
	}
	if rem := tracker.Pages(); len(rem) != 0 {
		t.Fatalf("after FreeAll Pages()=%v want empty", rem)
	}
}

func TestBatchAllocTrackerLeasingReleaseUnusedAndRollback(t *testing.T) {
	tracker, _, _ := newTestAllocTrackerPager(t, 2)
	b := &batchAllocTracker{tracker: tracker}

	// batchAllocTracker intentionally does NOT implement AllocMany so Zipper
	// leaf coalescing preserves allocTracker's existing single-page Alloc contract.
	if _, implementsAllocMany := any(b).(interface {
		AllocMany(count int, hint uint64) ([]uint64, error)
	}); implementsAllocMany {
		t.Fatal("batchAllocTracker must not expose AllocMany")
	}

	// Allocate 5 pages (< nativeOrderedRootAllocBatchSize=32): tracker leases 32.
	used := make([]uint64, 0, 40)
	for i := 0; i < 5; i++ {
		id, err := b.Alloc(0)
		if err != nil {
			t.Fatalf("Alloc %d: %v", i, err)
		}
		used = append(used, id)
	}
	if leased := len(tracker.Pages()); leased != nativeOrderedRootAllocBatchSize {
		t.Fatalf("leased pages=%d want %d before ReleaseUnused", leased, nativeOrderedRootAllocBatchSize)
	}

	// ReleaseUnused returns the 27 unused tail IDs; only 5 used IDs stay tracked.
	if err := b.ReleaseUnused(); err != nil {
		t.Fatalf("ReleaseUnused: %v", err)
	}
	gotPages := tracker.Pages()
	slices.Sort(gotPages)
	wantUsed := append([]uint64(nil), used...)
	slices.Sort(wantUsed)
	if !reflect.DeepEqual(gotPages, wantUsed) {
		t.Fatalf("after ReleaseUnused Pages()=%v want %v", gotPages, wantUsed)
	}
	// Second ReleaseUnused is a safe no-op.
	if err := b.ReleaseUnused(); err != nil {
		t.Fatalf("second ReleaseUnused: %v", err)
	}

	// Allocate 35 more pages (crossing 32-page refill boundary -> 2 refills of 32).
	for i := 0; i < 35; i++ {
		id, err := b.Alloc(used[len(used)-1])
		if err != nil {
			t.Fatalf("Alloc +%d: %v", i, err)
		}
		used = append(used, id)
	}
	if err := b.ReleaseUnused(); err != nil {
		t.Fatalf("ReleaseUnused after 35 allocs: %v", err)
	}
	gotPages = tracker.Pages()
	slices.Sort(gotPages)
	wantUsed = append([]uint64(nil), used...)
	slices.Sort(wantUsed)
	if !reflect.DeepEqual(gotPages, wantUsed) {
		t.Fatalf("after second ReleaseUnused len=%d want %d", len(gotPages), len(wantUsed))
	}

	// FreeAll rolls back all 40 used IDs cleanly.
	if err := tracker.FreeAll(); err != nil {
		t.Fatalf("tracker.FreeAll: %v", err)
	}
	if rem := tracker.Pages(); len(rem) != 0 {
		t.Fatalf("after FreeAll Pages()=%v want empty", rem)
	}
}

func TestBatchAllocTrackerConcurrentAllocRace(t *testing.T) {
	tracker, _, _ := newTestAllocTrackerPager(t, 2)

	// 1) Multiple goroutines sharing ONE batchAllocTracker (opts.serialApply == false
	//    Zipper internal parallel workers) AND
	// 2) Multiple batchAllocTracker instances sharing ONE allocTracker (parallel
	//    BuildNativeOrderedRoot domain workers).
	const (
		numTrackers   = 4
		workersPerTrk = 4
		allocsPerWrk  = 40
	)
	batches := make([]*batchAllocTracker, numTrackers)
	for i := range batches {
		batches[i] = &batchAllocTracker{tracker: tracker}
	}

	var mu sync.Mutex
	seen := make(map[uint64]struct{}, numTrackers*workersPerTrk*allocsPerWrk)
	var wg sync.WaitGroup
	errs := make(chan error, numTrackers*workersPerTrk)

	for bi := 0; bi < numTrackers; bi++ {
		b := batches[bi]
		for wi := 0; wi < workersPerTrk; wi++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				local := make([]uint64, 0, allocsPerWrk)
				for k := 0; k < allocsPerWrk; k++ {
					id, err := b.Alloc(0)
					if err != nil {
						errs <- err
						return
					}
					local = append(local, id)
				}
				mu.Lock()
				for _, id := range local {
					if _, dup := seen[id]; dup {
						errs <- fmt.Errorf("duplicate allocated page id %d", id)
						mu.Unlock()
						return
					}
					seen[id] = struct{}{}
				}
				mu.Unlock()
			}()
		}
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	for i, b := range batches {
		if err := b.ReleaseUnused(); err != nil {
			t.Fatalf("batches[%d].ReleaseUnused: %v", i, err)
		}
	}

	gotPages := tracker.Pages()
	if len(gotPages) != len(seen) {
		t.Fatalf("tracked pages=%d want %d (leaked unused tail or missing page)", len(gotPages), len(seen))
	}
	for _, id := range gotPages {
		if _, ok := seen[id]; !ok {
			t.Fatalf("tracked page %d was not returned to any caller", id)
		}
	}
	if err := tracker.FreeAll(); err != nil {
		t.Fatalf("FreeAll: %v", err)
	}
	if rem := tracker.Pages(); len(rem) != 0 {
		t.Fatalf("after FreeAll Pages()=%v want empty", rem)
	}
}

func TestBuildNativeOrderedRootBatchAllocReleaseUnusedAndRollback(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:       dir,
		ChunkSize: 64 << 20,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db.Close()

	group, err := db.BeginRootPublicationBuildGroup()
	if err != nil {
		t.Fatalf("BeginRootPublicationBuildGroup: %v", err)
	}

	// Run 8 concurrent warm-style delta builds sharing group.tracker.
	const numDomains = 8
	var wg sync.WaitGroup
	errs := make(chan error, numDomains)
	roots := make([]uint64, numDomains)
	for d := 0; d < numDomains; d++ {
		wg.Add(1)
		go func(dom int) {
			defer wg.Done()
			b := batch.NewBoundedRetainingLargeEntries(nil, int(^uint(0)>>1), 128)
			defer b.CloseWithoutPooling()
			for k := 0; k < 40; k++ {
				key := []byte(fmt.Sprintf("dom-%02d-k-%04d", dom, k))
				val := []byte(fmt.Sprintf("val-%02d-%04d", dom, k))
				if err := b.AppendViewTrustedSortedUniqueWithRevision(key, val, page.EntryRevision(k+1)); err != nil {
					errs <- err
					return
				}
			}
			root, err := group.BuildNativeOrderedRoot(OrderedRootDeltaBatchPublishInput{
				BaseRoot: 0,
				Delta:    b,
			})
			if err != nil {
				errs <- err
				return
			}
			roots[dom] = root
		}(d)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		_ = group.Close()
		t.Fatal(err)
	}

	// Each small 40-key tree uses far fewer than 32 pages (~1-3 pages).
	// If unused batch tails were NOT released, 8 domains would leak ~240 pages.
	trackedCount := len(group.tracker.Pages())
	if trackedCount == 0 || trackedCount >= numDomains*nativeOrderedRootAllocBatchSize {
		_ = group.Close()
		t.Fatalf("unexpected tracked page count=%d for %d small domains (unused batch tails leaked?)", trackedCount, numDomains)
	}

	// Abandoning the group rolls back all tracked pages cleanly.
	if err := group.Close(); err != nil {
		t.Fatalf("group.Close rollback: %v", err)
	}
	if rem := len(group.tracker.Pages()); rem != 0 {
		t.Fatalf("after group.Close rollback tracker.Pages() len=%d want 0", rem)
	}
}

func TestBuildNativeOrderedRootGroupPinnedLeafReadSetLifecycle(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                        dir,
		ChunkSize:                  64 << 20,
		IndexOuterLeavesInValueLog: true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db.Close()
	leafLog, err := NewStandaloneLeafPageLog(dir, StandaloneLeafPageLogOptions{})
	if err != nil {
		t.Fatalf("NewStandaloneLeafPageLog: %v", err)
	}
	defer leafLog.Close()
	db.SetLeafPageLog(leafLog)

	// Seed a warm base root in outer-leaf mode so concurrent BuildNativeOrderedRoot
	// calls exercise leafPrefetchWindow -> pinnedValueLogLeafReader.
	group, err := db.BeginRootPublicationBuildGroup()
	if err != nil {
		t.Fatalf("BeginRootPublicationBuildGroup: %v", err)
	}
	seedBatch := batch.NewBoundedRetainingLargeEntries(nil, int(^uint(0)>>1), 256)
	defer seedBatch.CloseWithoutPooling()
	for k := 0; k < 128; k++ {
		key := []byte(fmt.Sprintf("seed-%04d", k))
		val := []byte(fmt.Sprintf("val-%04d", k))
		if err := seedBatch.AppendViewTrustedSortedUniqueWithRevision(key, val, page.EntryRevision(k+1)); err != nil {
			_ = group.Close()
			t.Fatalf("append seed: %v", err)
		}
	}
	baseRoot, err := group.BuildNativeOrderedRoot(OrderedRootDeltaBatchPublishInput{
		BaseRoot:      0,
		Delta:         seedBatch,
		StoragePolicy: OrderedRootStorageValueLogLeaves,
	})
	if err != nil {
		_ = group.Close()
		t.Fatalf("BuildNativeOrderedRoot seed: %v", err)
	}
	pinned := group.leafReadSet
	if pinned == nil {
		_ = group.Close()
		t.Fatal("expected group.leafReadSet to be lazily pinned for outer-leaf build")
	}
	if refs := pinned.RefCount.Load(); refs != 1 {
		_ = group.Close()
		t.Fatalf("pinned RefCount=%d want 1 after worker exit", refs)
	}

	// Run 8 concurrent warm delta builds against baseRoot sharing the same pinned set.
	const numWorkers = 8
	var wg sync.WaitGroup
	errs := make(chan error, numWorkers)
	for w := 0; w < numWorkers; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			b := batch.NewBoundedRetainingLargeEntries(nil, int(^uint(0)>>1), 64)
			defer b.CloseWithoutPooling()
			for k := 0; k < 32; k++ {
				key := []byte(fmt.Sprintf("seed-%04d", worker*12+k))
				val := []byte(fmt.Sprintf("upd-w%02d-%04d", worker, k))
				if err := b.AppendViewTrustedSortedUniqueWithRevision(key, val, page.EntryRevision(1000+k)); err != nil {
					errs <- err
					return
				}
			}
			if _, err := group.BuildNativeOrderedRoot(OrderedRootDeltaBatchPublishInput{
				BaseRoot:      baseRoot,
				Delta:         b,
				StoragePolicy: OrderedRootStorageValueLogLeaves,
			}); err != nil {
				errs <- err
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		_ = group.Close()
		t.Fatal(err)
	}
	if group.leafReadSet != pinned {
		_ = group.Close()
		t.Fatal("expected all concurrent workers to reuse the single group.leafReadSet")
	}
	if refs := pinned.RefCount.Load(); refs != 1 {
		_ = group.Close()
		t.Fatalf("pinned RefCount=%d want 1 after concurrent workers joined", refs)
	}

	// Closing/abandoning the group must release the pinned set cleanly (RefCount -> 0).
	if err := group.Close(); err != nil {
		t.Fatalf("group.Close: %v", err)
	}
	if group.leafReadSet != nil || group.leafReadReader != nil {
		t.Fatal("group.Close did not clear leafReadSet / leafReadReader")
	}
	if refs := pinned.RefCount.Load(); refs != 0 {
		t.Fatalf("pinned RefCount=%d want 0 after group.Close", refs)
	}
}
