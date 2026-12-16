package db

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync/atomic"
	"testing"

	"treedb.dev/internal/iterator"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
	"treedb.dev/internal/tree"
)

func TestValueLogRewriteOnline_OuterLeafReuseAvoidsPerBatchCandidateScans(t *testing.T) {
	for _, tc := range []struct {
		name           string
		collectionRoot bool
	}{
		{name: "user_root", collectionRoot: false},
		{name: "collection_root", collectionRoot: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, _ := openLeafGenerationGCTestDB(t)
			dir := d.Dir()

			const liveKeys = 16
			ptrs := appendPointersInNewSegment(t, dir, 0, 1, 30_000, 48, func(i int) []byte {
				return bytes.Repeat([]byte(fmt.Sprintf("outer-rewrite-val-%02d|", i)), 64)
			})
			_ = appendPointersInNewSegment(t, dir, 0, 2, 40_000, 1, func(int) []byte {
				return bytes.Repeat([]byte("active-outer-seg|"), 64)
			})
			if err := d.RefreshValueLogSet(); err != nil {
				t.Fatalf("RefreshValueLogSet: %v", err)
			}

			if tc.collectionRoot {
				ptrMT := memtable.NewAppendOnlyWithEntryCapacity(liveKeys)
				for i := 0; i < liveKeys; i++ {
					ptrMT.SetEntry([]byte(fmt.Sprintf("doc/%02d", i)), nil, ptrs[i], node.FlagPointer)
				}
				ptrMT.Freeze()
				_, _, err := d.PublishOrderedRootGroupWithSystemBuilder([]OrderedRootPublishInput{
					{
						BaseRoot:      0,
						Iter:          ptrMT.NewIterator(nil, nil),
						StoragePolicy: OrderedRootStorageValueLogLeaves,
					},
					{
						BaseRoot:      0,
						Iter:          mustFrozenRawMemtable(t, "term/x", "1", "term/y", "2").NewIterator(nil, nil),
						StoragePolicy: OrderedRootStorageValueLogLeaves,
					},
				}, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
					return mustFrozenRawMemtable(t,
						"collections/root/traces/docs", encodeMaintenanceRootID(rootIDs[0]),
						"collections/root/traces/bm25", encodeMaintenanceRootID(rootIDs[1]),
					).NewIterator(nil, nil), nil
				})
				if err != nil {
					t.Fatalf("publish collection roots: %v", err)
				}
			} else {
				b := d.NewBatch().(*Batch)
				for i := 0; i < liveKeys; i++ {
					if err := b.SetPointer([]byte(fmt.Sprintf("k/%02d", i)), ptrs[i]); err != nil {
						_ = b.Close()
						t.Fatalf("SetPointer(%d): %v", i, err)
					}
				}
				if err := b.WriteSync(); err != nil {
					_ = b.Close()
					t.Fatalf("WriteSync: %v", err)
				}
				if err := b.Close(); err != nil {
					t.Fatalf("Close batch: %v", err)
				}
			}

			// Warm the value-log reference tracker via read-only planning/scan
			// (matching CompactStorage's pre-rewrite audit).
			if _, err := d.referencedValueLogSegments(context.Background()); err != nil {
				t.Fatalf("warm referencedValueLogSegments: %v", err)
			}

			var fallbackScans atomic.Uint64
			d.testScanCandidateExternalReferencesHook = func() {
				fallbackScans.Add(1)
			}
			defer func() { d.testScanCandidateExternalReferencesHook = nil }()

			// Rewrite in 8 separate batches (BatchSize=2 across 16 keys).
			// Every commit must reuse the outer-leaf base closure + logical
			// tracker projection without falling back to leafrefscan.WalkRoots.
			stats, err := d.ValueLogRewriteOnline(context.Background(), ValueLogRewriteOnlineOptions{
				SourceFileIDs: []uint32{ptrs[0].FileID},
				BatchSize:     2,
			})
			if err != nil {
				t.Fatalf("ValueLogRewriteOnline: %v", err)
			}
			if stats.RecordsCopied != liveKeys {
				t.Fatalf("RecordsCopied=%d want %d", stats.RecordsCopied, liveKeys)
			}
			if got := fallbackScans.Load(); got != 0 {
				t.Fatalf("outer-leaf multi-batch rewrite triggered %d full-DB candidate fallback scans across 8 batches, want 0", got)
			}
			if stats.SourceSegmentsUnreferenced != 1 {
				t.Fatalf("SourceSegmentsUnreferenced=%d want 1", stats.SourceSegmentsUnreferenced)
			}

			// Verify every rewritten key reads back identically.
			if tc.collectionRoot {
				snap := d.AcquireSnapshot()
				if snap == nil {
					t.Fatal("AcquireSnapshot returned nil")
				}
				defer func() { _ = snap.Close() }()
				roots, err := maintenanceRootsForSnapshot(snap)
				if err != nil {
					t.Fatalf("maintenanceRootsForSnapshot: %v", err)
				}
				var docsRoot uint64
				for _, r := range roots {
					if string(r.descriptorKey) == "collections/root/traces/docs" {
						docsRoot = r.rootID
						break
					}
				}
				if docsRoot == 0 {
					t.Fatal("missing docs collection root")
				}
				for i := 0; i < liveKeys; i++ {
					want := bytes.Repeat([]byte(fmt.Sprintf("outer-rewrite-val-%02d|", i)), 64)
					got, err := snap.GetAtRoot(docsRoot, []byte(fmt.Sprintf("doc/%02d", i)))
					if err != nil {
						t.Fatalf("GetAtRoot(doc/%02d): %v", i, err)
					}
					if !bytes.Equal(got, want) {
						t.Fatalf("doc/%02d value mismatch", i)
					}
				}
			} else {
				for i := 0; i < liveKeys; i++ {
					want := bytes.Repeat([]byte(fmt.Sprintf("outer-rewrite-val-%02d|", i)), 64)
					got, err := d.Get([]byte(fmt.Sprintf("k/%02d", i)))
					if err != nil {
						t.Fatalf("Get(k/%02d): %v", i, err)
					}
					if !bytes.Equal(got, want) {
						t.Fatalf("k/%02d value mismatch", i)
					}
				}
			}
		})
	}
}

func TestValueLogRewriteOnline_MixedStoragePointerBackedDescriptorRetiresTrackerRef(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{
		Dir:                    dir,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer closeNoErr(t, d)
	leafLog := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
	leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
	defer func() { _ = leafLog.Close() }()
	d.SetLeafPageLog(leafLog)

	// Put collection data pointer in segment (lane 0, seq 1) and the system
	// root descriptor pointer in a separate segment (lane 0, seq 2).
	val := bytes.Repeat([]byte("mixed-storage-payload|"), 64)
	dataPtr := appendPointersInNewSegment(t, dir, 0, 1, 50_000, 1, func(int) []byte {
		return val
	})[0]
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet(data): %v", err)
	}

	_, rootIDs, err := d.PublishOrderedRootGroupWithSystemBuilder([]OrderedRootPublishInput{
		{
			BaseRoot:      0,
			Iter:          mustFrozenSystemPointerMemtable(t, "doc/p", dataPtr).NewIterator(nil, nil),
			StoragePolicy: OrderedRootStorageValueLogLeaves,
		},
	}, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
		descPtr := appendPointersInNewSegment(t, dir, 0, 2, 60_000, 1, func(int) []byte {
			return encodeMaintenanceRootID(rootIDs[0])
		})[0]
		if err := d.RefreshValueLogSet(); err != nil {
			return nil, err
		}
		return mustFrozenSystemPointerMemtable(t, maintenanceTestCollectionRootKey, descPtr).NewIterator(nil, nil), nil
	})
	if err != nil {
		t.Fatalf("PublishOrderedRootGroupWithSystemBuilder: %v", err)
	}
	if len(rootIDs) != 1 || rootIDs[0] == 0 {
		t.Fatalf("unexpected collection root IDs: %v", rootIDs)
	}

	// Warm incremental tracker before rewriting only the data segment.
	refsBefore, err := d.referencedValueLogSegments(context.Background())
	if err != nil {
		t.Fatalf("referencedValueLogSegments(before): %v", err)
	}
	if len(refsBefore) < 2 {
		t.Fatalf("expected both data and descriptor segments referenced before rewrite, got %v", refsBefore)
	}

	stats, err := d.ValueLogRewriteOnline(context.Background(), ValueLogRewriteOnlineOptions{
		SourceFileIDs: []uint32{dataPtr.FileID},
		BatchSize:     1,
	})
	if err != nil {
		t.Fatalf("ValueLogRewriteOnline: %v", err)
	}
	if stats.RecordsCopied != 1 {
		t.Fatalf("RecordsCopied=%d want 1", stats.RecordsCopied)
	}

	// Incremental tracker references must exactly match a full reachability scan:
	// replacing the pointer-backed system descriptor with an inline root ID must
	// retire the descriptor segment from the tracker as well.
	trackerRefs, src, err := d.referencedValueLogSegmentsWithSource(context.Background())
	if err != nil {
		t.Fatalf("referencedValueLogSegmentsWithSource: %v", err)
	}
	if src != valueLogRefResolutionSourceTracker {
		t.Fatalf("expected tracker resolution source, got %v", src)
	}
	scanCounts, _, err := d.scanValueLogRefCounts(context.Background())
	if err != nil {
		t.Fatalf("scanValueLogRefCounts: %v", err)
	}
	scanRefs := make(map[uint32]struct{}, len(scanCounts))
	for id, c := range scanCounts {
		if c > 0 {
			scanRefs[id] = struct{}{}
		}
	}
	if !reflect.DeepEqual(trackerRefs, scanRefs) {
		t.Fatalf("incremental tracker refs %v != full scan refs %v (stale pointer-backed descriptor ref leaked)", trackerRefs, scanRefs)
	}
}

type failingCurrentSegmentsLeafPageLog struct {
	LeafPageLog
	err error
}

func (f *failingCurrentSegmentsLeafPageLog) CurrentLeafPageLogSegmentsSnapshot() ([]LeafPageLogSegment, error) {
	return nil, f.err
}

func TestApplyRewriteSwapBatchSerialized_ReclaimsAllocatedPagesOnLeafLogError(t *testing.T) {
	d, _ := openLeafGenerationGCTestDB(t)
	dir := d.Dir()

	ptrs := appendPointersInNewSegment(t, dir, 0, 1, 70_000, 2, func(i int) []byte {
		return bytes.Repeat([]byte(fmt.Sprintf("reclaim-val-%d|", i)), 64)
	})
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}
	b := d.NewBatch().(*Batch)
	if err := b.SetPointer([]byte("k/0"), ptrs[0]); err != nil {
		_ = b.Close()
		t.Fatalf("SetPointer: %v", err)
	}
	if err := b.WriteSync(); err != nil {
		_ = b.Close()
		t.Fatalf("WriteSync: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("Close batch: %v", err)
	}
	if _, err := d.referencedValueLogSegments(context.Background()); err != nil {
		t.Fatalf("warm tracker: %v", err)
	}

	idx := d.idx.Load()
	before := idx.allocator.Counters()

	wantErr := errors.New("injected leaf-log current segments error")
	origLeafLog := d.leafPageLog
	d.leafPageLog = &failingCurrentSegmentsLeafPageLog{LeafPageLog: origLeafLog, err: wantErr}
	defer func() { d.leafPageLog = origLeafLog }()

	err := d.applyRewriteSwapBatchSerialized([]rewriteSwap{{
		key:    []byte("k/0"),
		oldPtr: ptrs[0],
		newPtr: ptrs[1],
	}}, false)
	if !errors.Is(err, wantErr) {
		t.Fatalf("applyRewriteSwapBatchSerialized err=%v want %v", err, wantErr)
	}

	after := idx.allocator.Counters()
	allocDelta := after.AllocPages - before.AllocPages
	freeDelta := after.FreePages - before.FreePages
	if allocDelta == 0 {
		t.Fatalf("expected serialized rewrite apply to allocate at least 1 replacement page before failing")
	}
	if freeDelta < allocDelta {
		t.Fatalf("leaked unpublished replacement pages on leaf-log error: allocDelta=%d freeDelta=%d", allocDelta, freeDelta)
	}
}

func TestValueLogRewriteOnline_AliasedUserAndCollectionRootFallsBackCleanly(t *testing.T) {
	d, _ := openLeafGenerationGCTestDB(t)
	dir := d.Dir()

	val := bytes.Repeat([]byte("aliased-user-root-val|"), 64)
	ptr := appendPointersInNewSegment(t, dir, 0, 1, 80_000, 1, func(int) []byte {
		return val
	})[0]
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}
	b := d.NewBatch().(*Batch)
	if err := b.SetPointer([]byte("k/alias"), ptr); err != nil {
		_ = b.Close()
		t.Fatalf("SetPointer: %v", err)
	}
	if err := b.WriteSync(); err != nil {
		_ = b.Close()
		t.Fatalf("WriteSync: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("Close batch: %v", err)
	}

	// Alias the current UserRootPageID via a collection root descriptor.
	d.mu.RLock()
	userRoot := d.meta.UserRootPageID
	d.mu.RUnlock()
	if _, err := d.PublishSystemRootIterator(mustFrozenRawMemtable(t,
		maintenanceTestCollectionRootKey, encodeMaintenanceRootID(userRoot),
	).NewIterator(nil, nil)); err != nil {
		t.Fatalf("PublishSystemRootIterator(alias): %v", err)
	}

	// Warm tracker so rewrite sees a valid tracker at baseSeq.
	if _, err := d.referencedValueLogSegments(context.Background()); err != nil {
		t.Fatalf("warm referencedValueLogSegments: %v", err)
	}

	// ValueLogRewriteOnline rewrites the user root first (splitting the alias)
	// and then the collection root. It must NOT underflow valueLogRefTracker.
	stats, err := d.ValueLogRewriteOnline(context.Background(), ValueLogRewriteOnlineOptions{
		SourceFileIDs: []uint32{ptr.FileID},
		BatchSize:     1,
	})
	if err != nil {
		t.Fatalf("ValueLogRewriteOnline(aliased root): %v", err)
	}
	if stats.RecordsCopied == 0 {
		t.Fatalf("expected rewritten records, stats=%+v", stats)
	}

	gotUser, err := d.Get([]byte("k/alias"))
	if err != nil {
		t.Fatalf("Get(k/alias): %v", err)
	}
	if !bytes.Equal(gotUser, val) {
		t.Fatalf("user root value mismatch after aliased rewrite")
	}
	gotColl := readCollectionRootValue(t, d, maintenanceTestCollectionRootKey, []byte("k/alias"))
	if !bytes.Equal(gotColl, val) {
		t.Fatalf("collection root value mismatch after aliased rewrite")
	}
}

func TestValueLogRewriteOnline_MultiRootOverlayDescriptorFailsClosedAndMatchesFullScan(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{
		Dir:                    dir,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer closeNoErr(t, d)
	leafLog := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
	leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
	defer func() { _ = leafLog.Close() }()
	d.SetLeafPageLog(leafLog)

	valA := bytes.Repeat([]byte("overlay-root-a|"), 64)
	valB := bytes.Repeat([]byte("overlay-root-b|"), 64)
	ptrA := appendPointersInNewSegment(t, dir, 0, 1, 90_000, 1, func(int) []byte { return valA })[0]
	ptrB := appendPointersInNewSegment(t, dir, 0, 2, 91_000, 1, func(int) []byte { return valB })[0]
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	// Publish a single multi-root overlay descriptor referencing both rootA and rootB.
	_, rootIDs, err := d.PublishOrderedRootGroupWithSystemBuilder([]OrderedRootPublishInput{
		{
			BaseRoot:      0,
			Iter:          mustFrozenSystemPointerMemtable(t, "doc/a", ptrA).NewIterator(nil, nil),
			StoragePolicy: OrderedRootStorageValueLogLeaves,
		},
		{
			BaseRoot:      0,
			Iter:          mustFrozenSystemPointerMemtable(t, "doc/b", ptrB).NewIterator(nil, nil),
			StoragePolicy: OrderedRootStorageValueLogLeaves,
		},
	}, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
		overlayVal := encodeCollectionRootDescriptorRootIDs(rootIDs)
		return mustFrozenRawMemtable(t, vacuumCollectionRootOverlayDescriptorPrefix+"users/primary", string(overlayVal)).NewIterator(nil, nil), nil
	})
	if err != nil {
		t.Fatalf("publish overlay roots: %v", err)
	}
	if len(rootIDs) != 2 {
		t.Fatalf("expected 2 overlay roots, got %v", rootIDs)
	}

	if _, err := d.referencedValueLogSegments(context.Background()); err != nil {
		t.Fatalf("warm referencedValueLogSegments: %v", err)
	}

	if _, err := d.ValueLogRewriteOnline(context.Background(), ValueLogRewriteOnlineOptions{
		SourceFileIDs: []uint32{ptrA.FileID},
		BatchSize:     1,
	}); err != nil {
		t.Fatalf("ValueLogRewriteOnline(overlay): %v", err)
	}

	trackerRefs, err := d.referencedValueLogSegments(context.Background())
	if err != nil {
		t.Fatalf("referencedValueLogSegments(after): %v", err)
	}
	scanCounts, _, err := d.scanValueLogRefCounts(context.Background())
	if err != nil {
		t.Fatalf("scanValueLogRefCounts: %v", err)
	}
	scanRefs := make(map[uint32]struct{}, len(scanCounts))
	for id, c := range scanCounts {
		if c > 0 {
			scanRefs[id] = struct{}{}
		}
	}
	if !reflect.DeepEqual(trackerRefs, scanRefs) {
		t.Fatalf("overlay rewrite tracker refs %v != full scan refs %v", trackerRefs, scanRefs)
	}
	if _, ok := trackerRefs[ptrB.FileID]; !ok {
		t.Fatalf("overlay rewrite dropped untouched ptrB.FileID=%d from tracker refs %v", ptrB.FileID, trackerRefs)
	}
	if _, ok := scanRefs[ptrB.FileID]; !ok {
		t.Fatalf("overlay rewrite dropped untouched ptrB.FileID=%d from full scan refs %v", ptrB.FileID, scanRefs)
	}

	// Verify the overlay descriptor preserved both roots and both values remain readable.
	idx := d.idx.Load()
	state := d.state.Load()
	sysTree := tree.New(idx.pager, newValueReader(state.ValueLogSet), state.SystemRootPageID)
	overlayKey := []byte(vacuumCollectionRootOverlayDescriptorPrefix + "users/primary")
	rawOverlay, err := sysTree.Get(overlayKey)
	if err != nil {
		t.Fatalf("read overlay descriptor after rewrite: %v", err)
	}
	gotRootIDs, err := decodeCollectionRootDescriptorRootIDs(overlayKey, rawOverlay, true)
	if err != nil {
		t.Fatalf("decode overlay descriptor after rewrite: %v", err)
	}
	if len(gotRootIDs) != 2 {
		t.Fatalf("overlay descriptor root count=%d want 2 (%v)", len(gotRootIDs), gotRootIDs)
	}
	if gotRootIDs[1] != rootIDs[1] {
		t.Fatalf("untouched overlay root changed: got %d want %d", gotRootIDs[1], rootIDs[1])
	}
	gotA, err := tree.New(idx.pager, newValueReader(state.ValueLogSet), gotRootIDs[0]).Get([]byte("doc/a"))
	if err != nil || !bytes.Equal(gotA, valA) {
		t.Fatalf("read rewritten doc/a: err=%v equal=%v", err, bytes.Equal(gotA, valA))
	}
	gotB, err := tree.New(idx.pager, newValueReader(state.ValueLogSet), gotRootIDs[1]).Get([]byte("doc/b"))
	if err != nil || !bytes.Equal(gotB, valB) {
		t.Fatalf("read untouched doc/b: err=%v equal=%v", err, bytes.Equal(gotB, valB))
	}
}

func TestCollectionDescriptorAliasCache_InvalidatesOnPublishEpochChangeAfterPageReuse(t *testing.T) {
	d, _ := openLeafGenerationGCTestDB(t)
	_, _, err := d.PublishOrderedRootGroupWithSystemBuilder([]OrderedRootPublishInput{
		{
			BaseRoot:      0,
			Iter:          mustFrozenRawMemtable(t, "k/0", "inline").NewIterator(nil, nil),
			StoragePolicy: OrderedRootStorageValueLogLeaves,
		},
	}, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
		return mustFrozenRawMemtable(t, "collections/root/c00/primary", encodeMaintenanceRootID(rootIDs[0])).NewIterator(nil, nil), nil
	})
	if err != nil {
		t.Fatalf("publish collection root: %v", err)
	}

	var builds atomic.Uint64
	unreg := registerValueLogRewriteAliasIndexBuildHook(func(uint64) {
		builds.Add(1)
	})
	defer unreg()

	idx := d.idx.Load()
	state := d.state.Load()
	sysRoot := state.SystemRootPageID
	epoch := d.systemRootPublishEpoch.Load()

	if _, err := d.loadOrBuildCollectionDescriptorAliasIndex(idx, state, sysRoot, epoch); err != nil {
		t.Fatalf("first load: %v", err)
	}
	if _, err := d.loadOrBuildCollectionDescriptorAliasIndex(idx, state, sysRoot, epoch); err != nil {
		t.Fatalf("cached load: %v", err)
	}
	if got := builds.Load(); got != 1 {
		t.Fatalf("same-epoch builds=%d want 1", got)
	}

	// Simulate page-ID reuse: identical (idx.id, sysRoot) at a newer publish epoch
	// must NOT hit the stale cache entry.
	if _, err := d.loadOrBuildCollectionDescriptorAliasIndex(idx, state, sysRoot, epoch+1); err != nil {
		t.Fatalf("new-epoch load: %v", err)
	}
	if got := builds.Load(); got != 2 {
		t.Fatalf("post-epoch-advance builds=%d want 2", got)
	}
}

func TestValueLogRewriteOnline_CapturesRotatedOuterLeafSegmentInAppliedDelta(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{
		Dir:                        dir,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer closeNoErr(t, d)

	// Configure a tiny leaf-log max size so a single rewrite batch rotates the
	// leaf log mid-apply across multiple segments.
	leafLog := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 4<<10)
	leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 4<<10)
	defer func() { _ = leafLog.Close() }()
	d.SetLeafPageLog(leafLog)

	const liveKeys = 48
	ptrs := appendPointersInNewSegment(t, dir, 0, 1, 98_000, 96, func(i int) []byte {
		return bytes.Repeat([]byte(fmt.Sprintf("rotate-leaf-val-%03d|", i)), 64)
	})
	_ = appendPointersInNewSegment(t, dir, 0, 2, 99_000, 1, func(int) []byte {
		return bytes.Repeat([]byte("active-rotate-seg|"), 64)
	})
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	ptrMT := memtable.NewAppendOnlyWithEntryCapacity(liveKeys)
	for i := 0; i < liveKeys; i++ {
		ptrMT.SetEntry([]byte(fmt.Sprintf("doc/%04d", i)), nil, ptrs[i], node.FlagPointer)
	}
	ptrMT.Freeze()

	if _, _, err := d.PublishOrderedRootGroupWithSystemBuilder([]OrderedRootPublishInput{
		{
			BaseRoot:      0,
			Iter:          ptrMT.NewIterator(nil, nil),
			StoragePolicy: OrderedRootStorageValueLogLeaves,
		},
	}, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
		return mustFrozenRawMemtable(t, maintenanceTestCollectionRootKey, encodeMaintenanceRootID(rootIDs[0])).NewIterator(nil, nil), nil
	}); err != nil {
		t.Fatalf("publish collection root: %v", err)
	}

	if _, err := d.referencedValueLogSegments(context.Background()); err != nil {
		t.Fatalf("warm referencedValueLogSegments: %v", err)
	}

	var candidateScans atomic.Uint64
	d.testScanCandidateExternalReferencesHook = func() {
		candidateScans.Add(1)
	}
	defer func() { d.testScanCandidateExternalReferencesHook = nil }()

	stats, err := d.ValueLogRewriteOnline(context.Background(), ValueLogRewriteOnlineOptions{
		SourceFileIDs: []uint32{ptrs[0].FileID},
		BatchSize:     24,
	})
	if err != nil {
		t.Fatalf("ValueLogRewriteOnline: %v", err)
	}
	if stats.RecordsCopied != liveKeys {
		t.Fatalf("RecordsCopied=%d want %d", stats.RecordsCopied, liveKeys)
	}
	if got := candidateScans.Load(); got != 0 {
		t.Fatalf("expected 0 per-batch candidate scans even across mid-apply leaf-log rotations, got %d", got)
	}

	trackerRefs, err := d.referencedValueLogSegments(context.Background())
	if err != nil {
		t.Fatalf("referencedValueLogSegments(after): %v", err)
	}
	scanCounts, _, err := d.scanValueLogRefCounts(context.Background())
	if err != nil {
		t.Fatalf("scanValueLogRefCounts: %v", err)
	}
	scanRefs := make(map[uint32]struct{}, len(scanCounts))
	for id, c := range scanCounts {
		if c > 0 {
			scanRefs[id] = struct{}{}
		}
	}
	for id := range scanRefs {
		if _, ok := trackerRefs[id]; !ok {
			t.Fatalf("tracker refs %v omitted live segment %d present in full scan %v", trackerRefs, id, scanRefs)
		}
	}
}

func TestValueLogRewriteOnline_CachesDescriptorAliasIndexAcrossBatches(t *testing.T) {
	d, _ := openLeafGenerationGCTestDB(t)
	dir := d.Dir()

	const liveKeys = 12
	ptrs := appendPointersInNewSegment(t, dir, 0, 1, 95_000, 36, func(i int) []byte {
		return bytes.Repeat([]byte(fmt.Sprintf("alias-cache-val-%02d|", i)), 64)
	})
	_ = appendPointersInNewSegment(t, dir, 0, 2, 96_000, 1, func(int) []byte {
		return bytes.Repeat([]byte("active-alias-seg|"), 64)
	})
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	ptrMT := memtable.NewAppendOnlyWithEntryCapacity(liveKeys)
	for i := 0; i < liveKeys; i++ {
		ptrMT.SetEntry([]byte(fmt.Sprintf("doc/%02d", i)), nil, ptrs[i], node.FlagPointer)
	}
	ptrMT.Freeze()

	inputs := make([]OrderedRootPublishInput, 0, 12)
	inputs = append(inputs, OrderedRootPublishInput{
		BaseRoot:      0,
		Iter:          ptrMT.NewIterator(nil, nil),
		StoragePolicy: OrderedRootStorageValueLogLeaves,
	})
	for i := 1; i < 12; i++ {
		inputs = append(inputs, OrderedRootPublishInput{
			BaseRoot:      0,
			Iter:          mustFrozenRawMemtable(t, fmt.Sprintf("k/%d", i), "inline").NewIterator(nil, nil),
			StoragePolicy: OrderedRootStorageValueLogLeaves,
		})
	}
	_, _, err := d.PublishOrderedRootGroupWithSystemBuilder(inputs, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
		kv := make([]any, 0, len(rootIDs)*2)
		for i, id := range rootIDs {
			kv = append(kv, fmt.Sprintf("collections/root/c%02d/primary", i), encodeMaintenanceRootID(id))
		}
		return mustFrozenRawMemtable(t, kv...).NewIterator(nil, nil), nil
	})
	if err != nil {
		t.Fatalf("publish 12 collection roots: %v", err)
	}

	if _, err := d.referencedValueLogSegments(context.Background()); err != nil {
		t.Fatalf("warm referencedValueLogSegments: %v", err)
	}

	var aliasBuilds atomic.Uint64
	unreg := registerValueLogRewriteAliasIndexBuildHook(func(uint64) {
		aliasBuilds.Add(1)
	})
	defer unreg()

	// Rewrite 12 keys in 6 separate batches (BatchSize=2). The alias index must
	// be built once on batch 1 and advanced in-memory across batches 2..6.
	stats, err := d.ValueLogRewriteOnline(context.Background(), ValueLogRewriteOnlineOptions{
		SourceFileIDs: []uint32{ptrs[0].FileID},
		BatchSize:     2,
	})
	if err != nil {
		t.Fatalf("ValueLogRewriteOnline: %v", err)
	}
	if stats.RecordsCopied != liveKeys {
		t.Fatalf("RecordsCopied=%d want %d", stats.RecordsCopied, liveKeys)
	}
	if got := aliasBuilds.Load(); got != 1 {
		t.Fatalf("collection descriptor alias index rebuilt %d times across 6 batches, want 1", got)
	}
}
