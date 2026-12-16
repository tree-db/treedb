package db

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"treedb.dev/internal/iterator"
)

func TestCompactStorage_ValueLogRewriteReusesAuditCacheAndPrunesUnreferencedRoots(t *testing.T) {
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

			// Create a value-log segment with 20 records, keep only 1 live in ptrRootID
			// (so the segment has >90% dead bytes and is selected for rewrite).
			liveVal := bytes.Repeat([]byte("live-trace-payload|"), 64)
			ptrs := appendPointersInNewSegment(t, dir, 0, 1, 10_000, 20, func(i int) []byte {
				if i == 0 {
					return liveVal
				}
				return bytes.Repeat([]byte(fmt.Sprintf("dead-payload-%02d|", i)), 64)
			})
			// Seal the first segment by creating a newer active segment in lane 0.
			_ = appendPointersInNewSegment(t, dir, 0, 2, 20_000, 1, func(int) []byte {
				return bytes.Repeat([]byte("active-seg|"), 64)
			})
			if err := d.RefreshValueLogSet(); err != nil {
				t.Fatalf("RefreshValueLogSet: %v", err)
			}

			storagePolicy := OrderedRootStoragePagerLeaves
			if tc.outerLeafMode {
				storagePolicy = OrderedRootStorageValueLogLeaves
			}

			// Publish two collection roots:
			// 1. traces/docs: holds a live value_vlog pointer.
			// 2. traces/bm25: holds only inline values (zero value_vlog pointers).
			_, rootIDs, err := d.PublishOrderedRootGroupWithSystemBuilder([]OrderedRootPublishInput{
				{
					BaseRoot:      0,
					Iter:          mustFrozenSystemPointerMemtable(t, "doc/p", ptrs[0]).NewIterator(nil, nil),
					StoragePolicy: storagePolicy,
				},
				{
					BaseRoot:      0,
					Iter:          mustFrozenRawMemtable(t, "term/alpha", "postings-1", "term/beta", "postings-2").NewIterator(nil, nil),
					StoragePolicy: storagePolicy,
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
			ptrRootID, inlineRootID := rootIDs[0], rootIDs[1]

			var liveEstimateMisses atomic.Uint64
			unregLive := registerRewritePlanLiveEstimateHook(func() {
				liveEstimateMisses.Add(1)
			})
			defer unregLive()

			var scanMu sync.Mutex
			scannedRoots := make(map[uint64]int)
			unregScan := registerValueLogRewriteScanRootHook(func(rootID uint64) {
				scanMu.Lock()
				scannedRoots[rootID]++
				scanMu.Unlock()
			})
			defer unregScan()

			stats, err := d.CompactStorage(context.Background(), CompactStorageOptions{
				Mode:                           CompactStorageFull,
				DisableZeroByteValueLogCleanup: true,
			})
			if err != nil {
				t.Fatalf("CompactStorage: %v", err)
			}

			if got := liveEstimateMisses.Load(); got != 0 {
				t.Fatalf("value-log rewrite missed shared-audit live-bytes cache: estimate scans=%d want 0", got)
			}
			if stats.ValueLogRewrite.RecordsCopied == 0 {
				t.Fatalf("expected value-log rewrite to copy live record from stale segment, stats=%+v", stats.ValueLogRewrite)
			}

			scanMu.Lock()
			inlineScans := scannedRoots[inlineRootID]
			ptrScans := scannedRoots[ptrRootID]
			scanMu.Unlock()
			if inlineScans != 0 {
				t.Fatalf("inline-only collection root %d was scanned %d times during value-log rewrite, want 0", inlineRootID, inlineScans)
			}
			if ptrScans == 0 {
				t.Fatalf("pointer-bearing collection root %d was not scanned during value-log rewrite", ptrRootID)
			}

			// Verify the live value still reads back identically after rewrite.
			snap := d.AcquireSnapshot()
			if snap == nil {
				t.Fatal("AcquireSnapshot returned nil")
			}
			defer func() { _ = snap.Close() }()
			roots, err := maintenanceRootsForSnapshot(snap)
			if err != nil {
				t.Fatalf("maintenanceRootsForSnapshot: %v", err)
			}
			var currentPtrRoot uint64
			for _, r := range roots {
				if string(r.descriptorKey) == "collections/root/traces/docs" {
					currentPtrRoot = r.rootID
					break
				}
			}
			if currentPtrRoot == 0 {
				t.Fatal("missing rewritten collection root descriptor")
			}
			gotVal, err := snap.GetAtRoot(currentPtrRoot, []byte("doc/p"))
			if err != nil {
				t.Fatalf("GetAtRoot after rewrite: %v", err)
			}
			if !bytes.Equal(gotVal, liveVal) {
				t.Fatalf("rewritten value mismatch: got %d bytes want %d", len(gotVal), len(liveVal))
			}

			// Fail-closed check: clearing the live-bytes cache causes explicit
			// SourceFileIDs rewrite to scan all roots rather than skipping any.
			d.rewritePlanLiveBytesMu.Lock()
			d.rewritePlanLiveBytesCache = valueLogRewriteLiveBytesCache{}
			d.rewritePlanLiveBytesMu.Unlock()

			scanMu.Lock()
			clear(scannedRoots)
			scanMu.Unlock()

			var anyID uint32
			for id := range d.valueOnlyValueLogFiles(snap.state.ValueLogSet.Files) {
				if id != 0 {
					anyID = id
					break
				}
			}
			if anyID == 0 {
				t.Fatal("expected at least one ordinary value-log segment after rewrite")
			}
			if _, err := d.ValueLogRewriteOnline(context.Background(), ValueLogRewriteOnlineOptions{
				SourceFileIDs: []uint32{anyID},
			}); err != nil {
				t.Fatalf("ValueLogRewriteOnline cold cache: %v", err)
			}
			var currentInlineRoot uint64
			for _, r := range roots {
				if string(r.descriptorKey) == "collections/root/traces/bm25" {
					currentInlineRoot = r.rootID
					break
				}
			}
			scanMu.Lock()
			coldInlineScans := scannedRoots[currentInlineRoot]
			scanMu.Unlock()
			if coldInlineScans == 0 {
				t.Fatalf("expected cold-cache rewrite to fail closed and scan inline root %d", currentInlineRoot)
			}
		})
	}
}
