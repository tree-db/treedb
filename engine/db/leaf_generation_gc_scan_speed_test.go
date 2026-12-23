package db

import (
	"context"
	"errors"
	"os"
	"sync/atomic"
	"testing"

	"treedb.dev/engine/page"
)

func TestLeafGenerationGC_ProtectedRootsReuseVisibleBaseScan(t *testing.T) {
	db, leafLog := openLeafGenerationGCTestDB(t)

	// Gen 1: unreachable after overwrite/rotation (should be reclaimed).
	writeLeafGenerationKeys(t, db, "k", 64, 'a')
	deadPath, _ := currentLeafSegmentOrFatal(t, leafLog)

	// Gen 2: referenced only by a detached protected system root descriptor.
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf gen2: %v", err)
	}
	collectionRootID, err := db.PublishOrderedRootIterator(0, mustFrozenSystemMemtable(t, systemRangeKVs(2048, nil)...).NewIterator(nil, nil))
	if err != nil {
		t.Fatalf("PublishOrderedRootIterator collection: %v", err)
	}
	protectedPath, protectedFileID := currentLeafSegmentOrFatal(t, leafLog)
	protectedRawFileID := page.ValueLogSegmentID(protectedFileID)
	refs := collectLeafRefIDsFromRoot(t, db, collectionRootID)
	refsFile := false
	for ptr := range refs {
		if ptr.FileID == protectedRawFileID {
			refsFile = true
			break
		}
	}
	if !refsFile {
		t.Fatalf("collection root refs do not include protected raw file id %d", protectedRawFileID)
	}
	protectedSystemRootID, err := db.PublishOrderedRootIterator(0, mustFrozenRawMemtable(t, maintenanceTestCollectionRootKey, encodeMaintenanceRootID(collectionRootID)).NewIterator(nil, nil))
	if err != nil {
		t.Fatalf("PublishOrderedRootIterator system: %v", err)
	}

	// Gen 3: referenced only by a detached protected ordinary root.
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf gen3: %v", err)
	}
	protectedUserRootID, err := db.PublishOrderedRootIterator(0, mustFrozenRawMemtable(t, "prot-k", []byte("prot-v")).NewIterator(nil, nil))
	if err != nil {
		t.Fatalf("PublishOrderedRootIterator user: %v", err)
	}

	// Gen 4: live current root overwriting Gen 1 keys.
	// Flush twice (or checkpoint) so both alternating durable slots converge
	// to the current root if the backend uses dual durable slots.
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf gen4: %v", err)
	}
	writeLeafGenerationKeys(t, db, "k", 64, 'z')
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint gen4: %v", err)
	}
	if err := db.refreshDurableRootFallback(); err != nil {
		t.Fatalf("refreshDurableRootFallback gen4: %v", err)
	}

	var scans atomic.Int64
	var rootSets []uint64
	restore := setMaintenanceReachabilityScanHookForTesting(func(res maintenanceReachabilityResult) {
		scans.Add(1)
		rootSets = append(rootSets, res.counters.RootSets)
	})
	defer restore()

	opts := LeafGenerationGCOptions{
		ProtectedRootIDs:       []uint64{protectedUserRootID, protectedUserRootID},
		ProtectedSystemRootIDs: []uint64{protectedSystemRootID, protectedSystemRootID},
	}

	dryStats, err := db.LeafGenerationGC(context.Background(), LeafGenerationGCOptions{
		DryRun:                 true,
		ProtectedRootIDs:       opts.ProtectedRootIDs,
		ProtectedSystemRootIDs: opts.ProtectedSystemRootIDs,
	})
	if err != nil {
		t.Fatalf("LeafGenerationGC dry-run: %v", err)
	}
	if got := scans.Load(); got != 1 {
		db.maintenanceMu.Lock()
		rr, rrErr := db.captureRecoverableRootSetForInspectionWithMaintenanceLockHeld(context.Background())
		db.maintenanceMu.Unlock()
		var rrRoots []RecoverableRoot
		if rrErr == nil && rr != nil {
			rrRoots = append([]RecoverableRoot(nil), rr.Roots()...)
			rr.Release()
		}
		st := db.State()
		t.Fatalf("dry-run maintenanceReachabilityScan calls=%d want 1 (rootSets=%v state={user:%d sys:%d seq:%d} recoverable=%+v rrErr=%v)",
			got, rootSets, st.RootPageID, st.SystemRootPageID, st.CommitSeq, rrRoots, rrErr)
	}
	if dryStats.GenerationsEligible != 1 {
		t.Fatalf("dry-run GenerationsEligible=%d want 1 (stats=%+v)", dryStats.GenerationsEligible, dryStats)
	}
	if dryStats.GenerationsRetiring != 0 {
		t.Fatalf("dry-run GenerationsRetiring=%d want 0 (stats=%+v)", dryStats.GenerationsRetiring, dryStats)
	}

	scans.Store(0)
	stats, err := db.LeafGenerationGC(context.Background(), opts)
	if err != nil {
		t.Fatalf("LeafGenerationGC: %v", err)
	}
	if got := scans.Load(); got != 1 {
		t.Fatalf("LeafGenerationGC maintenanceReachabilityScan calls=%d want 1", got)
	}
	if stats.GenerationsDeleted != 1 {
		t.Fatalf("GenerationsDeleted=%d want 1 (stats=%+v)", stats.GenerationsDeleted, stats)
	}
	if _, err := os.Stat(deadPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected unreachable gen1 segment %s to be deleted, stat err=%v", deadPath, err)
	}
	if _, err := os.Stat(protectedPath); err != nil {
		t.Fatalf("expected protected descriptor segment %s to remain live: %v", protectedPath, err)
	}
}

func TestLeafGenerationGC_FallbackDiffersReusesVisibleBaseScan(t *testing.T) {
	d, leafLog, _ := openCommandWALLeafGCTestDB(t)

	// Gen 1: in fallback durable root only after Gen 2 overwrite.
	writeLeafGenerationKeys(t, d, "k", 64, 'a')
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint gen1: %v", err)
	}
	if err := d.refreshDurableRootFallback(); err != nil {
		t.Fatalf("refreshDurableRootFallback gen1: %v", err)
	}
	path1, _ := currentLeafSegmentOrFatal(t, leafLog)

	// Gen 2: single synchronous write batch publishes into one alternating slot
	// while leaving the alternate durable slot on Gen 1.
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf gen2: %v", err)
	}
	writeLeafGenerationKeys(t, d, "k", 64, 'b')
	protectedRootID := d.State().RootPageID

	var rootSets []uint64
	restore := setMaintenanceReachabilityScanHookForTesting(func(res maintenanceReachabilityResult) {
		rootSets = append(rootSets, res.counters.RootSets)
	})
	defer restore()

	// Pass an extra protected root (the current user root plus a distinct
	// protected root slot test) so len(ProtectedRootIDs) > 0 always exercises
	// the non-empty protected-root code path.
	stats, err := d.LeafGenerationGC(context.Background(), LeafGenerationGCOptions{
		DryRun:           true,
		ProtectedRootIDs: []uint64{protectedRootID},
	})
	if err != nil {
		t.Fatalf("LeafGenerationGC dry-run: %v", err)
	}
	if stats.GenerationsRetiring != 1 {
		t.Fatalf("GenerationsRetiring=%d want 1 (fallback-only gen1; stats=%+v)", stats.GenerationsRetiring, stats)
	}
	if stats.GenerationsEligible != 0 {
		t.Fatalf("GenerationsEligible=%d want 0 (stats=%+v)", stats.GenerationsEligible, stats)
	}
	// First scan covers visible user + system.
	// Second scan covers only the uncovered fallback root (via ExplicitRootIDs
	// since the system root matches visibleState.SystemRootPageID).
	if len(rootSets) != 2 {
		t.Fatalf("expected 2 scans (visible, uncovered fallback), got %d (%v)", len(rootSets), rootSets)
	}
	if rootSets[1] != 1 {
		t.Fatalf("expected uncovered fallback scan to walk only 1 explicit user root, got RootSets=%d (all=%v)", rootSets[1], rootSets)
	}
	if _, err := os.Stat(path1); err != nil {
		t.Fatalf("expected fallback-protected gen1 segment %s to remain: %v", path1, err)
	}
}

func TestLeafGenerationGC_CancelDuringLiveScanSkipsApply(t *testing.T) {
	db, leafLog := openLeafGenerationGCTestDB(t)

	writeLeafGenerationKeys(t, db, "cancel-old", 64, 'a')
	oldPath, _ := currentLeafSegmentOrFatal(t, leafLog)
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf: %v", err)
	}
	writeLeafGenerationKeys(t, db, "cancel-new", 64, 'b')

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	unregister := registerLeafGenerationLiveScanHook(func() {
		cancel()
	})
	defer unregister()

	_, err := db.LeafGenerationGC(ctx, LeafGenerationGCOptions{})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err=%v want context.Canceled", err)
	}
	if _, statErr := os.Stat(oldPath); statErr != nil {
		t.Fatalf("expected canceled LeafGenerationGC to skip deleting %s: %v", oldPath, statErr)
	}
}

func TestMaintenanceReachabilityRoots_DeduplicatesProtectedSystemRootIDs(t *testing.T) {
	db, _ := openLeafGenerationGCTestDB(t)

	collectionRootID, err := db.PublishOrderedRootIterator(0, mustFrozenSystemMemtable(t, systemRangeKVs(64, nil)...).NewIterator(nil, nil))
	if err != nil {
		t.Fatalf("PublishOrderedRootIterator collection: %v", err)
	}
	systemRootID, err := db.PublishOrderedRootIterator(0, mustFrozenRawMemtable(t, maintenanceTestCollectionRootKey, encodeMaintenanceRootID(collectionRootID)).NewIterator(nil, nil))
	if err != nil {
		t.Fatalf("PublishOrderedRootIterator system: %v", err)
	}

	snap := db.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	defer func() { _ = snap.Close() }()

	dups := []uint64{systemRootID, systemRootID, systemRootID, snap.state.SystemRootPageID}
	roots, _, baseCount, err := maintenanceReachabilityRoots(context.Background(), snap, nil, dups, false, false)
	if err != nil {
		t.Fatalf("maintenanceReachabilityRoots: %v", err)
	}
	if len(roots) != baseCount+2 {
		t.Fatalf("len(roots)=%d want baseCount+2=%d (roots=%+v)", len(roots), baseCount+2, roots)
	}
}

func BenchmarkLeafGenerationGC_ProtectedRootsScan(b *testing.B) {
	db, leafLog := openLeafGenerationGCContentionBenchDB(b)
	protectedUserRootID, err := db.PublishOrderedRootIterator(0, mustFrozenSystemMemtable(b, systemRangeKVs(128, nil)...).NewIterator(nil, nil))
	if err != nil {
		b.Fatalf("PublishOrderedRootIterator: %v", err)
	}
	if err := leafLog.rotateLeaf(); err != nil {
		b.Fatalf("rotateLeaf: %v", err)
	}
	writeLeafGenerationBenchKeyRange(b, db, "bench-tail", 0, 1024, 'c')
	if err := db.refreshDurableRootFallback(); err != nil {
		b.Fatalf("refreshDurableRootFallback: %v", err)
	}

	var scans, pages atomic.Uint64
	restore := setMaintenanceReachabilityScanHookForTesting(func(res maintenanceReachabilityResult) {
		scans.Add(1)
		pages.Add(res.counters.PagesVisited)
	})
	defer restore()

	opts := LeafGenerationGCOptions{
		DryRun:           true,
		ProtectedRootIDs: []uint64{protectedUserRootID},
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := db.LeafGenerationGC(context.Background(), opts); err != nil {
			b.Fatalf("LeafGenerationGC: %v", err)
		}
	}
	b.StopTimer()
	if b.N > 0 {
		b.ReportMetric(float64(scans.Load())/float64(b.N), "scans/op")
		b.ReportMetric(float64(pages.Load())/float64(b.N), "pages/op")
	}
}
