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
