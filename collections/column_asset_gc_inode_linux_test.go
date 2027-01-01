//go:build linux

package collections

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"treedb.dev/internal/rootpublication"
)

// Linux may immediately reuse the last unlinked inode for a new manifest.
// Check the lifetime itself instead of relying on the allocator to reuse it.
func TestColumnAssetGCUnlinkedInodeLivesThroughDeleteLease(t *testing.T) {
	if _, err := os.ReadDir("/proc/self/fd"); err != nil {
		t.Skipf("descriptor inspection unavailable: %v", err)
	}
	for _, failSync := range []bool{false, true} {
		name := "success"
		if failSync {
			name = "sync-error"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, columnAssetSegmentFileName(1))
			if err := os.WriteFile(path, []byte("segment"), 0o600); err != nil {
				t.Fatal(err)
			}
			info, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			open := func() bool {
				entries, err := os.ReadDir("/proc/self/fd")
				if err != nil {
					t.Fatal(err)
				}
				for _, entry := range entries {
					if current, err := os.Stat(filepath.Join("/proc/self/fd", entry.Name())); err == nil && os.SameFile(info, current) {
						return true
					}
				}
				return false
			}
			registry := rootpublication.NewIdentityPinRegistry()
			defer registry.Close()
			plan, found, err := planColumnAssetStableSegmentDelete(dir, 1)
			if err != nil || !found {
				t.Fatalf("plan found=%t err=%v", found, err)
			}
			var syncErr error
			if failSync {
				syncErr = errors.New("sync failed")
			}
			synced := false
			defer setColumnAssetGCTestHooks(nil, func(string) error {
				synced = true
				if _, err := os.Stat(path); !os.IsNotExist(err) {
					t.Errorf("unlinked segment stat: %v", err)
				}
				if err := registry.Observe(plan.childIdentity); !errors.Is(err, rootpublication.ErrResourceConflict) {
					t.Errorf("expected active deletion lease, got %v", err)
				}
				if !open() {
					t.Error("unlinked inode released before deletion lease completion")
				}
				return syncErr
			})()
			deleted, err := deleteColumnAssetSegmentWithStableLease(dir, 1, registry)
			if !deleted || !synced || !errors.Is(err, syncErr) {
				t.Fatalf("deleted=%t synced=%t err=%v", deleted, synced, err)
			}
			if open() || registry.ActiveIdentities() != 0 {
				t.Fatal("segment handle or deletion lease leaked")
			}
		})
	}
}

func TestColumnAssetGCBoundsPendingDeletes(t *testing.T) {
	requireColumnAssetExactDestructiveGCTest(t)
	for _, failSync := range []bool{false, true} {
		name := "success"
		if failSync {
			name = "sync-error"
		}
		t.Run(name, func(t *testing.T) {
			d := openCollectionCommandWALDB(t, prepareColumnAssetReachabilityCommandWALDirM15A(t))
			defer d.Close()
			col := openColumnStoreCollectionM10B(t, d)
			if _, err := col.Insert([]byte("e1"), []byte(`{"time_us":1,"kind":"like","did":"d1"}`)); err != nil {
				t.Fatal(err)
			}
			// Drain the delayed durable root publication from Insert so its
			// timer cannot fire mid-GC and invalidate the delete plan.
			if err := d.Checkpoint(); err != nil {
				t.Fatal(err)
			}
			var candidates []ColumnAssetRef
			for i := 0; i <= columnAssetDeleteBatchSize; i++ {
				candidates = append(candidates, writeColumnAssetGCCandidateSegmentM15B(t, d.ColumnAssetRootDir(), col, uint32(101+i), []byte("old")))
			}
			wantDeleted, wantSyncs := len(candidates), 2
			var syncErr error
			if failSync {
				wantDeleted, wantSyncs = columnAssetDeleteBatchSize, 1
				syncErr = errors.New("batch sync failed")
			}
			syncs := 0
			defer setColumnAssetGCTestHooks(nil, func(string) error {
				syncs++
				return syncErr
			})()
			stats, err := col.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{CandidateRefs: candidates})
			if !errors.Is(err, syncErr) || stats.SegmentsDeleted != wantDeleted || syncs != wantSyncs {
				t.Fatalf("deleted=%d syncs=%d err=%v, want %d/%d/%v", stats.SegmentsDeleted, syncs, err, wantDeleted, wantSyncs, syncErr)
			}
		})
	}
}
