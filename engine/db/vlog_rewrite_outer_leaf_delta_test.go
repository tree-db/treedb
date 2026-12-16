package db

import (
	"bytes"
	"context"
	"fmt"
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
