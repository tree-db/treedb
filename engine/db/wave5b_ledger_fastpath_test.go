package db

import (
	"bytes"
	"context"
	"sync/atomic"
	"testing"
)

func TestLeafGenerationPlan_CurrentSnapshotProtectedRootsUseAndSeedLedger(t *testing.T) {
	db, leafLog, _ := openLeafLogLaneGCTestDB(t, 32<<10)
	t.Cleanup(func() { closeLeafLogLaneGCTestDB(t, db, leafLog) })

	val := bytes.Repeat([]byte("l"), 96)
	for round := 0; round < 3; round++ {
		b := db.NewBatch()
		for i := 0; i < 256; i++ {
			if err := b.Set(leafGenerationKey("prot", round*256+i), val); err != nil {
				t.Fatal(err)
			}
		}
		if err := b.WriteSync(); err != nil {
			t.Fatal(err)
		}
		_ = b.Close()
	}

	// Capture an older root before one more commit so we can also verify a
	// truly distinct older protected root still bypasses the ledger.
	oldState := db.state.Load()
	if oldState == nil || oldState.RootPageID == 0 {
		t.Fatal("expected published state before extra write")
	}
	b := db.NewBatch()
	if err := b.Set(leafGenerationKey("prot", 999999), val); err != nil {
		t.Fatal(err)
	}
	if err := b.WriteSync(); err != nil {
		t.Fatal(err)
	}
	_ = b.Close()

	curState := db.state.Load()
	if curState == nil || curState.RootPageID == oldState.RootPageID {
		t.Fatalf("expected root to advance: old=%d cur=%d", oldState.RootPageID, curState.RootPageID)
	}

	// Force cold ledger and clear live-stats cache.
	if ledger := db.leafGenerationLedger(); ledger != nil {
		ledger.invalidate()
	}
	db.clearLeafGenerationReachabilityCaches()

	var scans atomic.Int64
	unreg := registerLeafGenerationLiveScanHook(func() {
		scans.Add(1)
	})
	defer unreg()

	ctx := context.Background()
	curProtOpts := LeafGenerationPlanOptions{
		Force:                  true,
		ProtectedRootIDs:       []uint64{curState.RootPageID, curState.SystemRootPageID},
		ProtectedSystemRootIDs: []uint64{curState.SystemRootPageID},
	}

	// 1. Cold plan with current snapshot roots passed as ProtectedRootIDs
	// (matching caching.DB.publishedLeafGenerationProtectionIDs) runs 1 scan
	// and seeds leafGenerationLedger.
	plan1, err := db.LeafGenerationPlan(ctx, curProtOpts)
	if err != nil {
		t.Fatalf("cold LeafGenerationPlan: %v", err)
	}
	if got := scans.Load(); got != 1 {
		t.Fatalf("cold plan scans=%d want 1", got)
	}

	// Clear the in-memory live-stats cache so the second call MUST prove a
	// genuine leafGenerationLedger hit rather than a live-stats cache hit.
	db.clearLeafGenerationReachabilityCaches()
	scans.Store(0)
	plan2, err := db.LeafGenerationPlan(ctx, curProtOpts)
	if err != nil {
		t.Fatalf("warm LeafGenerationPlan: %v", err)
	}
	if got := scans.Load(); got != 0 {
		t.Fatalf("warm plan with current protected roots scans=%d want 0 (ledger miss)", got)
	}
	if len(plan2.Generations) != len(plan1.Generations) {
		t.Fatalf("warm plan generations=%d want %d", len(plan2.Generations), len(plan1.Generations))
	}

	// 2. A truly distinct older protected root must still bypass the ledger
	// and execute a reachability scan.
	db.clearLeafGenerationReachabilityCaches()
	scans.Store(0)
	oldProtOpts := LeafGenerationPlanOptions{
		Force:            true,
		ProtectedRootIDs: []uint64{oldState.RootPageID, curState.RootPageID},
	}
	if _, err := db.LeafGenerationPlan(ctx, oldProtOpts); err != nil {
		t.Fatalf("distinct protected root LeafGenerationPlan: %v", err)
	}
	if got := scans.Load(); got != 1 {
		t.Fatalf("distinct older protected root scans=%d want 1", got)
	}
}

func TestCompactStorageAudit_CurrentSnapshotProtectedRootsUseAndSeedLedgers(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                        dir,
		IndexOuterLeavesInValueLog: true,
		IndexPackedValuePtr:        true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	leafLog := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
	leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
	db.SetLeafPageLog(leafLog)
	t.Cleanup(func() {
		if err := leafLog.Close(); err != nil {
			t.Errorf("close leafLog: %v", err)
		}
	})
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("close db: %v", err)
		}
	})

	ptrs1 := appendPointersInNewSegment(t, dir, 0, 1, 262_000, 1, func(i int) []byte {
		return bytes.Repeat([]byte("a"), 256)
	})
	ptrs2 := appendPointersInNewSegment(t, dir, 0, 2, 262_001, 1, func(i int) []byte {
		return bytes.Repeat([]byte("b"), 256)
	})

	b := db.NewBatch().(*Batch)
	if err := b.SetPointer([]byte("k1"), ptrs1[0]); err != nil {
		t.Fatalf("set k1: %v", err)
	}
	if err := b.SetPointer([]byte("k2"), ptrs2[0]); err != nil {
		t.Fatalf("set k2: %v", err)
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("write batch: %v", err)
	}
	closeNoErr(t, b)
	if err := leafLog.Flush(); err != nil {
		t.Fatalf("flush leafLog: %v", err)
	}
	if err := db.RefreshValueLogSet(); err != nil {
		t.Fatalf("refresh value log set: %v", err)
	}

	curState := db.state.Load()
	if ledger := db.leafGenerationLedger(); ledger != nil {
		ledger.invalidate()
	}
	if ledger := db.valueLogSegmentLedger(); ledger != nil {
		ledger.invalidate()
	}

	csOpts := CompactStorageOptions{
		LeafGenerationProtectedRootIDs:       []uint64{curState.RootPageID, curState.SystemRootPageID},
		LeafGenerationProtectedSystemRootIDs: []uint64{curState.SystemRootPageID},
	}
	var auditScans atomic.Int64
	unregAudit := registerCompactStorageSharedAuditScanHook(func(compactStorageAuditCounters) {
		auditScans.Add(1)
	})
	defer unregAudit()

	ctx := context.Background()
	in1, raw1, _, err := db.compactStorageSharedAudit(ctx, csOpts, nil)
	if err != nil {
		t.Fatalf("cold compactStorageSharedAudit: %v", err)
	}
	in1.close()
	if got := auditScans.Load(); got != 1 {
		t.Fatalf("cold audit scans=%d want 1", got)
	}
	if len(raw1.valueLogReferencedSegmentsByRoot) == 0 || len(raw1.rootUsesAllOuterLeafRefs) == 0 {
		t.Fatalf("expected cold audit to populate rewrite root hints: segs=%v leaf=%v",
			raw1.valueLogReferencedSegmentsByRoot, raw1.rootUsesAllOuterLeafRefs)
	}

	auditScans.Store(0)
	in2, raw2, _, err := db.compactStorageSharedAudit(ctx, csOpts, nil)
	if err != nil {
		t.Fatalf("warm compactStorageSharedAudit: %v", err)
	}
	in2.close()
	if got := auditScans.Load(); got != 0 {
		t.Fatalf("warm audit with current protected roots scans=%d want 0 (ledger miss)", got)
	}
	if len(raw2.valueLogReferencedSegmentsByRoot) == 0 || len(raw2.rootUsesAllOuterLeafRefs) == 0 {
		t.Fatalf("expected warm ledger-hit audit to preserve rewrite root hints: segs=%v leaf=%v",
			raw2.valueLogReferencedSegmentsByRoot, raw2.rootUsesAllOuterLeafRefs)
	}
	cacheKey, ok := rewritePlanLiveBytesKeyForState(curState)
	if !ok {
		t.Fatal("expected cacheable rewritePlanLiveBytesKeyForState")
	}
	cachedSegs, cachedLeaf, ok := db.loadCachedValueLogRewriteRootHints(cacheKey)
	if !ok || len(cachedSegs) == 0 || len(cachedLeaf) == 0 {
		t.Fatalf("expected warm ledger-hit audit to preserve cached rewrite root hints: ok=%v segs=%v leaf=%v",
			ok, cachedSegs, cachedLeaf)
	}
}

func TestCompactStorageAudit_SessionHitWithDistinctProtectedRootDoesNotPoisonSnapshotCache(t *testing.T) {
	db, leafLog, _ := openLeafLogLaneGCTestDB(t, 32<<10)
	t.Cleanup(func() { closeLeafLogLaneGCTestDB(t, db, leafLog) })

	val := bytes.Repeat([]byte("p"), 96)
	b1 := db.NewBatch()
	for i := 0; i < 256; i++ {
		if err := b1.Set(leafGenerationKey("sess", i), val); err != nil {
			t.Fatal(err)
		}
	}
	if err := b1.WriteSync(); err != nil {
		t.Fatal(err)
	}
	_ = b1.Close()

	oldState := db.state.Load()
	if oldState == nil || oldState.RootPageID == 0 {
		t.Fatal("expected published state before overwrite")
	}

	b2 := db.NewBatch()
	for i := 0; i < 256; i++ {
		if err := b2.Set(leafGenerationKey("sess", i), bytes.Repeat([]byte("q"), 96)); err != nil {
			t.Fatal(err)
		}
	}
	if err := b2.WriteSync(); err != nil {
		t.Fatal(err)
	}
	_ = b2.Close()

	curState := db.state.Load()
	if curState == nil || curState.RootPageID == oldState.RootPageID {
		t.Fatalf("expected root to advance: old=%d cur=%d", oldState.RootPageID, curState.RootPageID)
	}

	ctx := context.Background()
	session := &compactStorageAuditSession{}
	csOpts := CompactStorageOptions{
		LeafGenerationProtectedRootIDs: []uint64{oldState.RootPageID},
	}

	// First audit populates the session with inflated totals including oldState.RootPageID.
	in1, _, _, err := db.compactStorageSharedAudit(ctx, csOpts, session)
	if err != nil {
		t.Fatalf("first protected audit: %v", err)
	}
	in1.close()

	// Clear the live-stats cache, then trigger a session hit on the same state.
	// The session hit must hash oldState.RootPageID into the cache key and must
	// NOT write protected totals under the unprotected snapshot-only key.
	db.clearLeafGenerationReachabilityCaches()
	in2, _, _, err := db.compactStorageSharedAudit(ctx, csOpts, session)
	if err != nil {
		t.Fatalf("session-hit protected audit: %v", err)
	}
	in2.close()

	unprotectedKey, ok := leafGenerationLiveStatsKeyForState(curState)
	if !ok {
		t.Fatal("expected cacheable unprotected live-stats key")
	}
	if leaked, found := db.loadCachedLeafGenerationLiveStats(unprotectedKey); found {
		t.Fatalf("session hit with distinct protected root poisoned unprotected live-stats cache: %+v", leaked)
	}
}
