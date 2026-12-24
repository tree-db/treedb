package db

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"testing"

	"treedb.dev/internal/iterator"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
)

func TestTreeUsesAllOuterLeafRefsMatchesCollectAndZeroAllocs(t *testing.T) {
	for _, tc := range []struct {
		name          string
		outerLeafMode bool
		want          bool
	}{
		{name: "pager_leaves", outerLeafMode: false, want: false},
		{name: "outer_leaf_vlog", outerLeafMode: true, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var d *DB
			if tc.outerLeafMode {
				d, _ = openLeafGenerationGCTestDB(t)
			} else {
				var err error
				d, err = Open(Options{
					Dir:                    t.TempDir(),
					DisableBackgroundPrune: true,
				})
				if err != nil {
					t.Fatalf("Open: %v", err)
				}
				defer closeNoErr(t, d)
			}

			policy := OrderedRootStoragePagerLeaves
			if tc.outerLeafMode {
				policy = OrderedRootStorageValueLogLeaves
			}
			mt := memtable.NewAppendOnlyWithEntryCapacity(128)
			for i := 0; i < 128; i++ {
				mt.Set([]byte(fmt.Sprintf("k/%04d", i)), bytes.Repeat([]byte("v"), 64))
			}
			mt.Freeze()

			_, rootIDs, err := d.PublishOrderedRootGroupWithSystemBuilder([]OrderedRootPublishInput{
				{
					BaseRoot:      0,
					Iter:          mt.NewIterator(nil, nil),
					StoragePolicy: policy,
				},
			}, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
				return mustFrozenRawMemtable(t,
					"collections/root/test/items", encodeMaintenanceRootID(rootIDs[0]),
				).NewIterator(nil, nil), nil
			})
			if err != nil {
				t.Fatalf("publish collection root: %v", err)
			}
			rootID := rootIDs[0]

			_, wantCollect, err := vacuumCollectLeafRefChildrenIfComplete(d.Pager(), rootID)
			if err != nil {
				t.Fatalf("vacuumCollectLeafRefChildrenIfComplete: %v", err)
			}
			got, err := treeUsesAllOuterLeafRefs(d.Pager(), rootID)
			if err != nil {
				t.Fatalf("treeUsesAllOuterLeafRefs: %v", err)
			}
			if got != tc.want || got != wantCollect {
				t.Fatalf("treeUsesAllOuterLeafRefs=%v want=%v collect=%v", got, tc.want, wantCollect)
			}

			allocs := testing.AllocsPerRun(50, func() {
				ok, err := treeUsesAllOuterLeafRefs(d.Pager(), rootID)
				if err != nil || ok != tc.want {
					t.Fatalf("treeUsesAllOuterLeafRefs=(%v,%v) want (%v,nil)", ok, err, tc.want)
				}
			})
			maxAllocs := 0.0
			if !tc.outerLeafMode {
				// Pure-pager roots may be fronted by a single PageTypePrimaryDirectory
				// whose validation allocates at most once at the root.
				maxAllocs = 1.0
			}
			if allocs > maxAllocs {
				t.Fatalf("treeUsesAllOuterLeafRefs allocated %.1f allocs/op, want <= %.1f", allocs, maxAllocs)
			}
		})
	}
}

func TestValueLogRewriteOnline_LazyAndCachedCollectionRootStorageInspection(t *testing.T) {
	for _, tc := range []struct {
		name          string
		outerLeafMode bool
	}{
		{name: "pager_leaves", outerLeafMode: false},
		{name: "outer_leaf_vlog", outerLeafMode: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var (
				d   *DB
				dir string
			)
			if tc.outerLeafMode {
				d, _ = openLeafGenerationGCTestDB(t)
				dir = d.Dir()
			} else {
				dir = t.TempDir()
				var err error
				d, err = Open(Options{
					Dir:                    dir,
					DisableBackgroundPrune: true,
				})
				if err != nil {
					t.Fatalf("Open: %v", err)
				}
				defer closeNoErr(t, d)
			}

			const liveKeys = 10
			ptrs := appendPointersInNewSegment(t, dir, 0, 1, 10_000, 30, func(i int) []byte {
				return bytes.Repeat([]byte(fmt.Sprintf("payload-%02d|", i)), 64)
			})
			_ = appendPointersInNewSegment(t, dir, 0, 2, 20_000, 1, func(int) []byte {
				return bytes.Repeat([]byte("active-seg|"), 64)
			})
			if err := d.RefreshValueLogSet(); err != nil {
				t.Fatalf("RefreshValueLogSet: %v", err)
			}

			policy := OrderedRootStoragePagerLeaves
			if tc.outerLeafMode {
				policy = OrderedRootStorageValueLogLeaves
			}

			ptrMT := memtable.NewAppendOnlyWithEntryCapacity(liveKeys)
			for i := 0; i < liveKeys; i++ {
				ptrMT.SetEntry([]byte(fmt.Sprintf("doc/%02d", i)), nil, ptrs[i], node.FlagPointer)
			}
			ptrMT.Freeze()

			_, rootIDs, err := d.PublishOrderedRootGroupWithSystemBuilder([]OrderedRootPublishInput{
				{
					BaseRoot:      0,
					Iter:          ptrMT.NewIterator(nil, nil),
					StoragePolicy: policy,
				},
				{
					BaseRoot:      0,
					Iter:          mustFrozenRawMemtable(t, "term/a", "p1", "term/b", "p2").NewIterator(nil, nil),
					StoragePolicy: policy,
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
			inlineRootID := rootIDs[1]

			var (
				inspectMu      sync.Mutex
				inspectedRoots = make(map[uint64]int)
				totalInspected int
			)
			unregInspect := registerValueLogRewriteInspectRootStorageHook(func(rootID uint64) {
				inspectMu.Lock()
				inspectedRoots[rootID]++
				totalInspected++
				inspectMu.Unlock()
			})
			defer unregInspect()

			// Phase 1: CompactStorage populates shared audit cache including
			// rootUsesAllOuterLeafRefs. ValueLogRewriteOnline runs 5 batches
			// (BatchSize=2 over 10 keys) with ZERO storage-policy tree walks.
			stats, err := d.CompactStorage(context.Background(), CompactStorageOptions{
				Mode:                           CompactStorageFull,
				ValueLogRewriteBatchSize:       2,
				DisableZeroByteValueLogCleanup: true,
			})
			if err != nil {
				t.Fatalf("CompactStorage: %v", err)
			}
			if stats.ValueLogRewrite.RecordsCopied != liveKeys {
				t.Fatalf("RecordsCopied=%d want %d", stats.ValueLogRewrite.RecordsCopied, liveKeys)
			}
			inspectMu.Lock()
			cachedTotal := totalInspected
			inlineInspected := inspectedRoots[inlineRootID]
			inspectMu.Unlock()
			if inlineInspected != 0 {
				t.Fatalf("inline-only root %d storage inspected %d times, want 0", inlineRootID, inlineInspected)
			}
			if cachedTotal != 0 {
				t.Fatalf("expected 0 storage-policy tree walks when shared audit cache is warm, got %d (%v)", cachedTotal, inspectedRoots)
			}

			// Phase 2: Cold cache miss (no prior audit) with BatchSize=2 across
			// all 10 keys (5 batches) must inspect the rewritten collection root
			// at most ONCE (never once per batch) and never inspect the
			// inline-only root that yields zero candidates.
			d.rewritePlanLiveBytesMu.Lock()
			d.rewritePlanLiveBytesCache = valueLogRewriteLiveBytesCache{}
			d.rewritePlanLiveBytesMu.Unlock()

			inspectMu.Lock()
			clear(inspectedRoots)
			totalInspected = 0
			inspectMu.Unlock()

			snap := d.AcquireSnapshot()
			if snap == nil {
				t.Fatal("AcquireSnapshot returned nil")
			}
			var sourceIDs []uint32
			for id := range d.valueOnlyValueLogFiles(snap.state.ValueLogSet.Files) {
				if id != 0 {
					sourceIDs = append(sourceIDs, id)
				}
			}
			_ = snap.Close()
			if len(sourceIDs) == 0 {
				t.Fatal("expected ordinary value-log segment after compact")
			}

			rwStats, err := d.ValueLogRewriteOnline(context.Background(), ValueLogRewriteOnlineOptions{
				SourceFileIDs: sourceIDs,
				BatchSize:     2,
			})
			if err != nil {
				t.Fatalf("cold ValueLogRewriteOnline: %v", err)
			}
			if rwStats.RecordsCopied != liveKeys {
				t.Fatalf("cold RecordsCopied=%d want %d", rwStats.RecordsCopied, liveKeys)
			}
			inspectMu.Lock()
			coldTotal := totalInspected
			coldInline := inspectedRoots[inlineRootID]
			inspectMu.Unlock()
			if coldInline != 0 {
				t.Fatalf("cold inline-only root %d inspected %d times, want 0", inlineRootID, coldInline)
			}
			if coldTotal != 1 {
				t.Fatalf("cold multi-batch rewrite inspected collection root storage %d times across 5 batches, want 1 (%v)", coldTotal, inspectedRoots)
			}

			// Verify every rewritten key still reads back identically.
			snap2 := d.AcquireSnapshot()
			if snap2 == nil {
				t.Fatal("AcquireSnapshot2 returned nil")
			}
			defer func() { _ = snap2.Close() }()
			roots, err := maintenanceRootsForSnapshot(snap2)
			if err != nil {
				t.Fatalf("maintenanceRootsForSnapshot: %v", err)
			}
			var curDocsRoot uint64
			for _, r := range roots {
				if string(r.descriptorKey) == "collections/root/traces/docs" {
					curDocsRoot = r.rootID
					break
				}
			}
			if curDocsRoot == 0 {
				t.Fatal("missing docs collection root")
			}
			for i := 0; i < liveKeys; i++ {
				want := bytes.Repeat([]byte(fmt.Sprintf("payload-%02d|", i)), 64)
				got, err := snap2.GetAtRoot(curDocsRoot, []byte(fmt.Sprintf("doc/%02d", i)))
				if err != nil {
					t.Fatalf("GetAtRoot(doc/%02d): %v", i, err)
				}
				if !bytes.Equal(got, want) {
					t.Fatalf("doc/%02d value mismatch after rewrite", i)
				}
			}
		})
	}
}

func TestTreeUsesAllOuterLeafRefs_MultiLevelPrefixCompressedZeroAllocs(t *testing.T) {
	d, _ := openLeafGenerationGCTestDB(t)
	mt := memtable.NewAppendOnlyWithEntryCapacity(4096)
	val := bytes.Repeat([]byte("v"), 512)
	for i := 0; i < 4096; i++ {
		mt.Set([]byte(fmt.Sprintf("trace/prefix/%06d/payload", i)), val)
	}
	mt.Freeze()

	_, rootIDs, err := d.PublishOrderedRootGroupWithSystemBuilder([]OrderedRootPublishInput{
		{
			BaseRoot:      0,
			Iter:          mt.NewIterator(nil, nil),
			StoragePolicy: OrderedRootStorageValueLogLeaves,
		},
	}, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
		return mustFrozenRawMemtable(t,
			"collections/root/traces/docs", encodeMaintenanceRootID(rootIDs[0]),
		).NewIterator(nil, nil), nil
	})
	if err != nil {
		t.Fatalf("publish multi-level collection root: %v", err)
	}
	rootID := rootIDs[0]

	// Confirm the published root is actually height >= 2 (root internal node
	// points to child internal pages rather than directly to outer leaf refs).
	rootData, err := d.Pager().Get(rootID)
	if err != nil {
		t.Fatalf("pager.Get(root): %v", err)
	}
	rootNode := node.NewNodeView(rootData)
	if rootNode.InternalLeafLogRefsEnabled() {
		t.Fatalf("expected height >= 2 multi-level internal tree, got height-1 leaf-log root")
	}

	_, wantCollect, err := vacuumCollectLeafRefChildrenIfComplete(d.Pager(), rootID)
	if err != nil {
		t.Fatalf("vacuumCollectLeafRefChildrenIfComplete: %v", err)
	}
	got, err := treeUsesAllOuterLeafRefs(d.Pager(), rootID)
	if err != nil {
		t.Fatalf("treeUsesAllOuterLeafRefs: %v", err)
	}
	if !got || !wantCollect {
		t.Fatalf("treeUsesAllOuterLeafRefs=%v wantCollect=%v, want both true", got, wantCollect)
	}

	allocs := testing.AllocsPerRun(20, func() {
		ok, err := treeUsesAllOuterLeafRefs(d.Pager(), rootID)
		if err != nil || !ok {
			t.Fatalf("treeUsesAllOuterLeafRefs=(%v,%v) want (true,nil)", ok, err)
		}
	})
	if allocs > 0 {
		t.Fatalf("treeUsesAllOuterLeafRefs multi-level allocated %.1f allocs/op, want 0", allocs)
	}
}
