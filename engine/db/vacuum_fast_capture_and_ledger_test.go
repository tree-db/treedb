package db

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"treedb.dev/engine/page"
	"treedb.dev/internal/iterator"
	"treedb.dev/internal/leafrefscan"
	"treedb.dev/internal/rootpublication"
	"treedb.dev/internal/valuelog"
)

func TestVacuumIndexOnline_OuterLeafFastCaptureSkipsReachabilityScanAndPreservesVlogLedger(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)
	dir := t.TempDir()
	opts := leafGenerationPackPublicationTestOptions(dir)
	opts.CommandWAL = true
	opts.Durability = DurabilityDurable
	database, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer closeNoErr(t, database)

	// Populate ordinary value_vlog pointers AND outer leaves so both ResourceValueLog
	// and ResourceOuterLeafPack exist in the durable closure.
	ptrs := appendPointersInNewSegment(t, database.dir, 0, 1, 50_000, 16, func(i int) []byte {
		return []byte(fmt.Sprintf("val-seg1-%04d-payload-for-vacuum-ledger-test", i))
	})
	appendPointersInNewSegment(t, database.dir, 0, 2, 60_000, 1, func(int) []byte {
		return []byte("active-segment-2")
	})
	if err := database.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}
	b := database.NewBatch().(*Batch)
	for i, ptr := range ptrs {
		if err := b.SetPointer([]byte(fmt.Sprintf("vptr-%04d", i)), ptr); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.WriteSync(); err != nil {
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}

	writeLeafGenerationKeys(t, database, "pack-live", 256, 'a')
	writeLeafGenerationKeys(t, database, "pack-drop", 256, 'b')
	if _, err := database.CompactStorage(context.Background(), CompactStorageOptions{Mode: CompactStorageExhaustive}); err != nil {
		t.Fatalf("initial CompactStorage: %v", err)
	}

	// Ensure the vlog segment ledger is seeded with liveBytesValid=true before vacuum.
	if _, err := database.CompactStoragePlan(context.Background(), CompactStorageOptions{Mode: CompactStorageFull}); err != nil {
		t.Fatalf("pre-vacuum CompactStoragePlan: %v", err)
	}
	// Overwrite pack-drop keys so at least one packed file becomes unreachable,
	// exercising the current-packed-reachability path during VacuumIndexOnline.
	writeLeafGenerationKeys(t, database, "pack-drop", 256, 'c')
	if err := database.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	ledger := database.valueLogSegmentLedger()
	if ledger == nil {
		t.Fatal("expected valueLogSegmentLedger on outer-leaf DB")
	}
	ledger.mu.RLock()
	preValid := ledger.valid
	preLiveBytesValid := ledger.liveBytesValid
	preTotalsLen := len(ledger.totals)
	preSeg1 := ledger.totals[ptrs[0].FileID]
	ledger.mu.RUnlock()
	if !preValid || !preLiveBytesValid || preTotalsLen == 0 || preSeg1.liveRefs != uint64(len(ptrs)) {
		t.Fatalf("expected valid pre-vacuum vlog ledger with liveBytesValid=true, got valid=%v liveBytesValid=%v len=%d seg1=%+v",
			preValid, preLiveBytesValid, preTotalsLen, preSeg1)
	}

	var fullReachScans atomic.Int64
	restoreScanHook := setMaintenanceReachabilityScanHookForTesting(func(maintenanceReachabilityResult) {
		fullReachScans.Add(1)
	})
	defer restoreScanHook()

	stats, err := database.VacuumIndexOnlineWithStats(context.Background())
	if err != nil {
		t.Fatalf("VacuumIndexOnlineWithStats: %v", err)
	}
	if !stats.ExactCandidateScan {
		t.Fatalf("expected ExactCandidateScan=true on packed outer-leaf vacuum, got %+v", stats)
	}
	if got := fullReachScans.Load(); got != 0 {
		t.Fatalf("VacuumIndexOnline triggered %d full maintenanceReachabilityScan(s) on outer-leaf DB; want 0", got)
	}

	// Verify both the vlog segment ledger and leaf generation ledger survived
	// the physical index incarnation swap intact.
	ledger.mu.RLock()
	postValid := ledger.valid
	postLiveBytesValid := ledger.liveBytesValid
	postSeg1 := ledger.totals[ptrs[0].FileID]
	postBasis := ledger.basis
	ledger.mu.RUnlock()
	if !postValid || !postLiveBytesValid {
		t.Fatalf("vlog segment ledger did not survive VacuumIndexOnline: valid=%v liveBytesValid=%v", postValid, postLiveBytesValid)
	}
	if postSeg1 != preSeg1 {
		t.Fatalf("vlog segment ledger totals drifted across vacuum: got %+v want %+v", postSeg1, preSeg1)
	}
	if postBasis.commitSeq != database.State().CommitSeq {
		t.Fatalf("vlog ledger commitSeq=%d want %d", postBasis.commitSeq, database.State().CommitSeq)
	}
	leafLedger := database.leafGenerationLedger()
	if leafLedger == nil {
		t.Fatal("expected leafGenerationLedger on outer-leaf DB")
	}
	leafLedger.mu.RLock()
	postLeafValid := leafLedger.valid
	postLeafIndexID := leafLedger.basis.incarnation.indexID
	leafLedger.mu.RUnlock()
	if !postLeafValid || postLeafIndexID != database.idx.Load().id {
		t.Fatalf("leafGenerationLedger did not survive VacuumIndexOnline: valid=%v indexID=%d want %d", postLeafValid, postLeafIndexID, database.idx.Load().id)
	}

	// Follow-up CompactStoragePlan must serve directly from the surviving
	// ledgers with 0 full reachability scans.
	fullReachScans.Store(0)
	if _, err := database.CompactStoragePlan(context.Background(), CompactStorageOptions{Mode: CompactStorageFull}); err != nil {
		t.Fatalf("post-vacuum CompactStoragePlan: %v", err)
	}
	if got := fullReachScans.Load(); got != 0 {
		t.Fatalf("post-vacuum CompactStoragePlan ran %d full reachability scan(s); want 0 (both ledgers survived vacuum)", got)
	}

	// Advance both durable meta-page slots past the ledger's tracked history
	// floor and verify follow-up ValueLogGC also skips full ref scans.
	if err := database.Checkpoint(); err != nil {
		t.Fatalf("post-vacuum Checkpoint 1: %v", err)
	}
	if err := database.Checkpoint(); err != nil {
		t.Fatalf("post-vacuum Checkpoint 2: %v", err)
	}
	var refScans atomic.Int64
	restoreRefHook := registerScanValueLogRefCountsHook(func() {
		refScans.Add(1)
	})
	_, gcErr := database.ValueLogGC(context.Background(), ValueLogGCOptions{DryRun: true})
	restoreRefHook()
	if gcErr != nil {
		t.Fatalf("post-vacuum ValueLogGC(DryRun): %v", gcErr)
	}
	if got := refScans.Load(); got != 0 {
		t.Fatalf("post-vacuum ValueLogGC(DryRun) ran %d full ref scan(s); want 0", got)
	}
	// Verify all value_vlog pointers remain readable and match after vacuum.
	for i, ptr := range ptrs {
		got, err := database.Get([]byte(fmt.Sprintf("vptr-%04d", i)))
		if err != nil {
			t.Fatalf("Get(vptr-%04d): %v", i, err)
		}
		want := fmt.Sprintf("val-seg1-%04d-payload-for-vacuum-ledger-test", i)
		if string(got) != want {
			t.Fatalf("Get(vptr-%04d)=%q want %q (ptr=%+v)", i, string(got), want, ptr)
		}
	}

	// Verify the rebuilt current durable closure still retains the ordinary value_vlog
	// dependency from source while tracking exact outer-leaf resources.
	curSet := database.durableRoot.slotResources[database.durableRoot.slot]
	foundVLog := false
	for _, entry := range stableResourcePhysicalIdentitiesForTest(t, curSet) {
		if entry.Kind == rootpublication.ResourceValueLog && entry.Generation == uint64(ptrs[0].FileID) {
			foundVLog = true
			break
		}
	}
	if !foundVLog {
		t.Fatalf("rebuilt durable closure lost ResourceValueLog fileID=%d", ptrs[0].FileID)
	}
}

func TestValueLogSegmentLedger_AdvanceIncarnationPreservesStateAndFailsClosedOnMismatch(t *testing.T) {
	inc1 := testLeafGenIncarnation()
	inc2 := inc1
	inc2.indexID = inc1.indexID + 1
	inc2.data.Generation++

	fid1, err := valuelog.EncodeFileID(0, 1)
	if err != nil {
		t.Fatal(err)
	}
	l := newValueLogSegmentLedger()
	basis1 := valueLogSegmentLedgerBasis{
		commitSeq:        10,
		userRootPageID:   100,
		systemRootPageID: 200,
		incarnation:      inc1,
	}
	l.seed(basis1, map[uint32]valueLogSegmentTotals{
		fid1: {liveRefs: 3, liveBytes: 1234, liveRecords: 3},
	}, true)
	l.mu.Lock()
	l.staged = []valueLogSegmentLedgerStagedRetirement{
		{lastReachableCommitSeq: 9, fileID: page.ValueLogFileID(99), refs: 1, bytes: 100},
	}
	l.mu.Unlock()

	basis2 := valueLogSegmentLedgerBasis{
		commitSeq:        11,
		userRootPageID:   10,
		systemRootPageID: 20,
		incarnation:      inc2,
	}
	if !l.advanceIncarnation(inc1.indexID, 10, 100, 200, basis2) {
		t.Fatal("expected advanceIncarnation to succeed on exact basis match")
	}
	l.mu.RLock()
	if !l.valid || !l.liveBytesValid || l.basis != basis2 || len(l.totals) != 1 || len(l.staged) != 1 {
		l.mu.RUnlock()
		t.Fatalf("unexpected ledger state after advanceIncarnation: valid=%v liveBytes=%v basis=%+v totals=%d staged=%d",
			l.valid, l.liveBytesValid, l.basis, len(l.totals), len(l.staged))
	}
	l.mu.RUnlock()

	// Mismatched oldIndexID must fail closed and invalidate.
	if l.advanceIncarnation(inc1.indexID, 11, 10, 20, basis2) {
		t.Fatal("expected advanceIncarnation to fail closed on mismatched oldIndexID")
	}
	l.mu.RLock()
	stillValid := l.valid
	l.mu.RUnlock()
	if stillValid {
		t.Fatal("expected ledger to be invalidated on mismatched advanceIncarnation")
	}
}

func TestVacuumIndexOnline_PointerBackedCollectionDescriptorRewriteDropsDeadValueLogAndInvalidatesTrackers(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)
	dir := t.TempDir()
	opts := leafGenerationPackPublicationTestOptions(dir)
	opts.Durability = DurabilityDurable
	d, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer closeNoErr(t, d)
	leafLog := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
	leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
	defer func() { _ = leafLog.Close() }()
	d.SetLeafPageLog(leafLog)

	// Put collection data pointer in segment (lane 0, seq 1) and the system
	// root descriptor pointer in its own exclusive segment (lane 0, seq 2).
	dataPtr := appendPointersInNewSegment(t, dir, 0, 1, 50_000, 1, func(int) []byte {
		return []byte("collection-data-segment-1-payload")
	})[0]
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet(data): %v", err)
	}
	var descPtr page.ValuePtr
	_, rootIDs, err := d.PublishOrderedRootGroupWithSystemBuilder([]OrderedRootPublishInput{
		{
			BaseRoot:      0,
			Iter:          mustFrozenSystemPointerMemtable(t, "doc/p", dataPtr).NewIterator(nil, nil),
			StoragePolicy: OrderedRootStorageValueLogLeaves,
		},
	}, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
		descPtr = appendPointersInNewSegment(t, dir, 0, 2, 60_000, 1, func(int) []byte {
			return encodeMaintenanceRootID(rootIDs[0])
		})[0]
		// Add a newer active segment so seq 2 is eligible for GC once unreferenced.
		appendPointersInNewSegment(t, dir, 0, 3, 70_000, 1, func(int) []byte {
			return []byte("active-head-segment-3")
		})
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

	// Add user-tree bloat so the collection root must move during vacuum,
	// forcing vacuumSystemRootRewriteIterator to rewrite the pointer-backed
	// descriptor inline (removing descPtr's sole reference to seg 2).
	writeLeafGenerationKeys(t, d, "bloat-before-vac", 64, 'x')
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	// Warm both valueLogRefTracker and valueLogSegmentLedger before vacuum.
	if _, err := d.CompactStoragePlan(context.Background(), CompactStorageOptions{Mode: CompactStorageFull}); err != nil {
		t.Fatalf("pre-vacuum CompactStoragePlan: %v", err)
	}

	stats, err := d.VacuumIndexOnlineWithStats(context.Background())
	if err != nil {
		t.Fatalf("VacuumIndexOnlineWithStats: %v", err)
	}
	if !stats.ExactCandidateScan {
		t.Fatalf("expected full exact candidate scan when pointer-backed descriptor is rewritten inline, got %+v", stats)
	}

	// The rebuilt current durable closure MUST NOT retain descPtr.FileID (seg 2),
	// while still retaining dataPtr.FileID (seg 1).
	curSet := d.durableRoot.slotResources[d.durableRoot.slot]
	var foundData, foundDesc bool
	for _, entry := range stableResourcePhysicalIdentitiesForTest(t, curSet) {
		if entry.Kind != rootpublication.ResourceValueLog {
			continue
		}
		if entry.Generation == uint64(dataPtr.FileID) {
			foundData = true
		}
		if entry.Generation == uint64(descPtr.FileID) {
			foundDesc = true
		}
	}
	if !foundData {
		t.Fatalf("rebuilt durable closure lost live data ResourceValueLog fileID=%d", dataPtr.FileID)
	}
	if foundDesc {
		t.Fatalf("rebuilt durable closure retained dead descriptor ResourceValueLog fileID=%d after inline rewrite", descPtr.FileID)
	}

	// Both valueLogRefTracker and valueLogSegmentLedger must have failed closed
	// rather than carrying forward a stale refcount for descPtr.FileID.
	if ledger := d.valueLogSegmentLedger(); ledger != nil {
		ledger.mu.RLock()
		valid := ledger.valid
		ledger.mu.RUnlock()
		if valid {
			t.Fatal("expected valueLogSegmentLedger to be invalidated when vacuum removed a descriptor ValuePtr")
		}
	}
	seq, gen := d.currentValueLogRefView()
	if refs, ok := d.valueLogRefTracker.referencedSetGeneration(seq, gen); ok {
		if _, stale := refs[descPtr.FileID]; stale {
			t.Fatalf("valueLogRefTracker retained stale descPtr.FileID=%d after inline descriptor rewrite: %v", descPtr.FileID, refs)
		}
	}
}

func TestLeafGenerationPlan_StaleOldIncarnationScanDoesNotOverwriteRebasedLedger(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)
	dir := t.TempDir()
	opts := leafGenerationPackPublicationTestOptions(dir)
	opts.CommandWAL = true
	opts.Durability = DurabilityDurable
	database, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer closeNoErr(t, database)

	writeLeafGenerationKeys(t, database, "plan-live", 256, 'a')
	writeLeafGenerationKeys(t, database, "plan-drop", 256, 'b')
	if _, err := database.CompactStorage(context.Background(), CompactStorageOptions{Mode: CompactStorageExhaustive}); err != nil {
		t.Fatalf("initial CompactStorage: %v", err)
	}
	if _, err := database.LeafGenerationPlan(context.Background(), LeafGenerationPlanOptions{Force: true}); err != nil {
		t.Fatalf("warm LeafGenerationPlan: %v", err)
	}
	// Overwrite keys so the ledger holds staged retirements prior to vacuum.
	writeLeafGenerationKeys(t, database, "plan-drop", 256, 'c')
	if err := database.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	leafLedger := database.leafGenerationLedger()
	if leafLedger == nil {
		t.Fatal("expected leafGenerationLedger")
	}
	// Clear the ledger momentarily so a concurrent LeafGenerationPlan takes the
	// cache-miss full-scan path on oldGen, then pause right before seeding.
	leafLedger.mu.Lock()
	savedBasis := leafLedger.basis
	savedMinTracked := leafLedger.minTrackedHistoryCommitSeq
	savedTotals := make(map[uint64]leafGenerationLiveTotals, len(leafLedger.totals))
	for id, totals := range leafLedger.totals {
		savedTotals[id] = totals
	}
	savedStaged := append([]leafGenerationLedgerStagedRetirement(nil), leafLedger.staged...)
	leafLedger.resetInvalidLocked()
	leafLedger.mu.Unlock()
	database.clearLeafGenerationReachabilityCaches()

	scanFinished := make(chan struct{})
	releaseSeed := make(chan struct{})
	var pausedOnce sync.Once
	restoreHook := registerLeafGenerationPlanPostScanHook(func() {
		pausedOnce.Do(func() {
			close(scanFinished)
			<-releaseSeed
		})
	})
	defer restoreHook()

	planDone := make(chan error, 1)
	go func() {
		_, planErr := database.LeafGenerationPlan(context.Background(), LeafGenerationPlanOptions{Force: true})
		planDone <- planErr
	}()

	select {
	case <-scanFinished:
	case <-time.After(5 * time.Second):
		close(releaseSeed)
		<-planDone
		t.Fatal("LeafGenerationPlan did not reach post-scan hook")
	}

	// Restore the valid pre-vacuum ledger state (with staged retirement history)
	// and run VacuumIndexOnline so cutover rebases the ledger onto newGen.id.
	leafLedger.mu.Lock()
	leafLedger.valid = true
	leafLedger.basis = savedBasis
	leafLedger.minTrackedHistoryCommitSeq = savedMinTracked
	leafLedger.totals = savedTotals
	leafLedger.staged = savedStaged
	leafLedger.mu.Unlock()

	oldIndexID := database.idx.Load().id
	if _, err := database.VacuumIndexOnlineWithStats(context.Background()); err != nil {
		close(releaseSeed)
		<-planDone
		t.Fatalf("VacuumIndexOnlineWithStats: %v", err)
	}
	newIndexID := database.idx.Load().id
	if newIndexID <= oldIndexID {
		close(releaseSeed)
		<-planDone
		t.Fatalf("expected newIndexID > oldIndexID, got %d <= %d", newIndexID, oldIndexID)
	}

	leafLedger.mu.RLock()
	rebasedBasis := leafLedger.basis
	rebasedMinTracked := leafLedger.minTrackedHistoryCommitSeq
	rebasedStagedLen := len(leafLedger.staged)
	leafLedger.mu.RUnlock()
	if rebasedBasis.incarnation.indexID != newIndexID {
		close(releaseSeed)
		<-planDone
		t.Fatalf("expected rebased ledger indexID=%d, got %d", newIndexID, rebasedBasis.incarnation.indexID)
	}

	// Unblock the stale old-incarnation planner scan and verify it does NOT
	// overwrite the rebased ledger or wipe its tracked history/staged entries.
	close(releaseSeed)
	select {
	case err := <-planDone:
		if err != nil {
			t.Fatalf("concurrent LeafGenerationPlan: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("concurrent LeafGenerationPlan timed out after release")
	}

	leafLedger.mu.RLock()
	afterValid := leafLedger.valid
	afterBasis := leafLedger.basis
	afterMinTracked := leafLedger.minTrackedHistoryCommitSeq
	afterStagedLen := len(leafLedger.staged)
	leafLedger.mu.RUnlock()
	if !afterValid {
		t.Fatal("stale old-incarnation planner scan invalidated the rebased leafGenerationLedger")
	}
	if afterBasis.incarnation.indexID != newIndexID {
		t.Fatalf("stale old-incarnation planner scan overwrote rebased indexID=%d with %d", newIndexID, afterBasis.incarnation.indexID)
	}
	if afterMinTracked != rebasedMinTracked || afterStagedLen != rebasedStagedLen {
		t.Fatalf("stale planner scan altered rebased history: minTracked %d->%d staged %d->%d",
			rebasedMinTracked, afterMinTracked, rebasedStagedLen, afterStagedLen)
	}
}

func TestAdvanceLeafGenerationLedgerAfterCommit_DelayedOldIncarnationCallbackDoesNotInvalidateRebasedLedger(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)
	dir := t.TempDir()
	opts := leafGenerationPackPublicationTestOptions(dir)
	opts.CommandWAL = true
	opts.Durability = DurabilityDurable
	database, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer closeNoErr(t, database)

	writeLeafGenerationKeys(t, database, "cb-live", 256, 'a')
	writeLeafGenerationKeys(t, database, "cb-drop", 256, 'b')
	if _, err := database.CompactStorage(context.Background(), CompactStorageOptions{Mode: CompactStorageExhaustive}); err != nil {
		t.Fatalf("initial CompactStorage: %v", err)
	}
	if _, err := database.LeafGenerationPlan(context.Background(), LeafGenerationPlanOptions{Force: true}); err != nil {
		t.Fatalf("warm LeafGenerationPlan: %v", err)
	}

	oldIndexID := database.idx.Load().id
	oldState := database.State()
	writeLeafGenerationKeys(t, database, "cb-drop", 256, 'c')
	if err := database.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	preVacState := database.State()

	if _, err := database.VacuumIndexOnlineWithStats(context.Background()); err != nil {
		t.Fatalf("VacuumIndexOnlineWithStats: %v", err)
	}
	newIndexID := database.idx.Load().id
	if newIndexID <= oldIndexID {
		t.Fatalf("expected newIndexID > oldIndexID, got %d <= %d", newIndexID, oldIndexID)
	}

	leafLedger := database.leafGenerationLedger()
	if leafLedger == nil {
		t.Fatal("expected leafGenerationLedger")
	}
	leafLedger.mu.RLock()
	beforeValid := leafLedger.valid
	beforeBasis := leafLedger.basis
	beforeMinTracked := leafLedger.minTrackedHistoryCommitSeq
	leafLedger.mu.RUnlock()
	if !beforeValid || beforeBasis.incarnation.indexID != newIndexID {
		t.Fatalf("expected valid rebased leaf ledger at indexID=%d, got valid=%v indexID=%d", newIndexID, beforeValid, beforeBasis.incarnation.indexID)
	}

	// Simulate a delayed pre-cutover commit callback resuming after vacuum
	// rebased the ledger onto newIndexID (both matching old commitSeq and a
	// stale commitSeq mismatch with db.state.Load()).
	database.advanceLeafGenerationLedgerAfterCommit(finalizeCommitPost{
		commitSeq:      preVacState.CommitSeq,
		oldState:       oldState,
		vlogRefIndexID: oldIndexID,
	})
	// Also verify direct invalidateIfNotSuperseded preserves rebased ledger.
	leafLedger.invalidateIfNotSuperseded(oldIndexID)

	leafLedger.mu.RLock()
	afterValid := leafLedger.valid
	afterBasis := leafLedger.basis
	afterMinTracked := leafLedger.minTrackedHistoryCommitSeq
	leafLedger.mu.RUnlock()
	if !afterValid {
		t.Fatal("delayed pre-cutover commit callback invalidated rebased leafGenerationLedger")
	}
	if afterBasis != beforeBasis || afterMinTracked != beforeMinTracked {
		t.Fatalf("delayed pre-cutover callback mutated rebased ledger: basis %+v->%+v minTracked %d->%d",
			beforeBasis, afterBasis, beforeMinTracked, afterMinTracked)
	}
}

func TestVacuumIndexOnline_RetainsReservedLeafLaneFileReachedOnlyViaValuePtrAcrossReopen(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)
	dir := t.TempDir()
	opts := leafGenerationPackPublicationTestOptions(dir)
	opts.CommandWAL = true
	opts.Durability = DurabilityDurable
	d, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	var leafLog *rewriteWriter
	closeFirst := func() {
		if d != nil {
			_ = d.Close()
			d = nil
		}
		if leafLog != nil {
			_ = leafLog.Close()
			leafLog = nil
		}
	}
	defer closeFirst()

	// Create and pack outer leaves first using DB's internally-owned leaf log,
	// then overwrite rll-drop keys so a packed leaf file becomes unreachable
	// and VacuumIndexOnline enters outer-leaf fast capture.
	writeLeafGenerationKeys(t, d, "rll-live", 256, 'a')
	writeLeafGenerationKeys(t, d, "rll-drop", 256, 'b')
	if _, err := d.CompactStorage(context.Background(), CompactStorageOptions{Mode: CompactStorageExhaustive}); err != nil {
		t.Fatalf("initial CompactStorage: %v", err)
	}
	writeLeafGenerationKeys(t, d, "rll-drop", 256, 'c')

	// Attach a leaf log writer after CompactStorage, append a payload to a
	// fresh manifest-registered raw leaf-log segment, and rotate before writing
	// the batch so valPtr.FileID is referenced ONLY via ValuePtr (zero LeafLogPtrs).
	leafLog = newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
	leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 500)
	d.SetLeafPageLog(leafLog)
	wantPayload := bytes.Repeat([]byte("R"), page.PageSize)
	leafPtr, err := leafLog.AppendLeafPage(wantPayload)
	if err != nil {
		t.Fatalf("AppendLeafPage: %v", err)
	}
	if err := leafLog.Flush(); err != nil {
		t.Fatalf("leafLog.Flush: %v", err)
	}
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf after append: %v", err)
	}
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}
	valPtr := leafPtr.ValuePtr()
	b := d.NewBatch().(*Batch)
	if err := b.SetPointer([]byte("reserved-val-key"), valPtr); err != nil {
		_ = b.Close()
		t.Fatal(err)
	}
	if err := b.WriteSync(); err != nil {
		_ = b.Close()
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	if _, err := d.VacuumIndexOnlineWithStats(context.Background()); err != nil {
		t.Fatalf("VacuumIndexOnlineWithStats: %v", err)
	}

	// Rebuilt durable closure MUST retain valPtr.FileID (classified as ResourceOuterLeafLog).
	curSet := d.durableRoot.slotResources[d.durableRoot.slot]
	foundReserved := false
	for _, entry := range stableResourcePhysicalIdentitiesForTest(t, curSet) {
		if entry.Kind == rootpublication.ResourceOuterLeafLog && entry.Generation == uint64(valPtr.FileID) {
			foundReserved = true
			break
		}
	}
	if !foundReserved {
		t.Fatalf("rebuilt durable closure dropped reserved-lane fileID=%d referenced via ValuePtr", valPtr.FileID)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	d = nil
	if err := leafLog.Close(); err != nil {
		t.Fatalf("leafLog.Close: %v", err)
	}
	leafLog = nil

	// Reopen and verify the ValuePtr payload remains intact and readable.
	reopened, err := Open(opts)
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer closeNoErr(t, reopened)
	got, err := reopened.Get([]byte("reserved-val-key"))
	if err != nil {
		t.Fatalf("Reopen Get: %v", err)
	}
	if !bytes.Equal(got, wantPayload) {
		t.Fatalf("Reopen Get len=%d mismatch want len=%d", len(got), len(wantPayload))
	}
}

func TestCollectionBasis_SplitsSharedRootDetectsAliasSplit(t *testing.T) {
	b := &collectionBasis{
		sourceToDest: map[uint64]uint64{10: 100, 20: 200},
		entries: []collectionEntry{
			{key: []byte("collections/root/a"), sourceRootIDs: []uint64{10}, clonedRootIDs: []uint64{100}},
			{key: []byte("collections/root/b"), sourceRootIDs: []uint64{20}, clonedRootIDs: []uint64{200}},
		},
	}
	if b.splitsSharedRoot(5, 6, 50, 60) {
		t.Fatal("expected distinct roots to report splitsSharedRoot=false")
	}
	// Collection root 10 aliased oldUserRoot=10, but newUserRoot=50 != 100 -> split!
	if !b.splitsSharedRoot(10, 6, 50, 60) {
		t.Fatal("expected user-root alias split to report splitsSharedRoot=true")
	}
	// Same destination page ID preserves alias -> not split.
	if b.splitsSharedRoot(10, 6, 100, 60) {
		t.Fatal("expected preserved user-root alias to report splitsSharedRoot=false")
	}
}

func TestVacuumIndexOnline_RetainsPackedLeafFileReachedOnlyViaValuePtrAcrossReopen(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)
	dir := t.TempDir()
	opts := leafGenerationPackPublicationTestOptions(dir)
	opts.CommandWAL = true
	opts.Durability = DurabilityDurable
	d, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}

	// Write keys and pack them into a packed outer-leaf generation file.
	writeLeafGenerationKeys(t, d, "pack-val-only", 256, 'p')
	if _, err := d.CompactStorage(context.Background(), CompactStorageOptions{Mode: CompactStorageExhaustive}); err != nil {
		_ = d.Close()
		t.Fatalf("initial CompactStorage: %v", err)
	}

	// Locate a real LeafLogPtr inside a packed outer-leaf generation.
	packedFiles := make(map[uint32]struct{})
	if m := d.leafGenerationManifest; m != nil {
		for _, g := range m.Generations {
			if g.State == leafGenerationStateSealed || g.State == leafGenerationStateWritable {
				for _, fid := range g.FileIDs {
					packedFiles[fid] = struct{}{}
				}
			}
		}
	}
	var packedLeafPtr page.LeafLogPtr
	curIdx := d.idx.Load()
	curState := d.State()
	if err := leafrefscan.WalkRoots(context.Background(), []uint64{curState.RootPageID}, curIdx.pager.Get, nil, func(ptr page.LeafLogPtr) error {
		if packedLeafPtr.FileID == 0 {
			if _, ok := packedFiles[ptr.FileID]; ok {
				packedLeafPtr = ptr
			}
		}
		return nil
	}); err != nil {
		_ = d.Close()
		t.Fatalf("WalkRoots: %v", err)
	}
	if packedLeafPtr.FileID == 0 {
		_ = d.Close()
		t.Fatal("expected at least one packed LeafLogPtr after CompactStorage")
	}

	// Store a regular ValuePtr pointing to that packed file, then overwrite ALL
	// original keys so the packed file has zero LeafLogPtrs and is reached ONLY
	// through the ValuePtr.
	valPtr := packedLeafPtr.ValuePtr()
	b := d.NewBatch().(*Batch)
	if err := b.SetPointer([]byte("packed-val-key"), valPtr); err != nil {
		_ = b.Close()
		_ = d.Close()
		t.Fatal(err)
	}
	if err := b.WriteSync(); err != nil {
		_ = b.Close()
		_ = d.Close()
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		_ = d.Close()
		t.Fatal(err)
	}
	wantPayload, err := d.Get([]byte("packed-val-key"))
	if err != nil || len(wantPayload) == 0 {
		_ = d.Close()
		t.Fatalf("pre-vacuum Get(packed-val-key) len=%d err=%v", len(wantPayload), err)
	}
	wantPayload = append([]byte(nil), wantPayload...)

	writeLeafGenerationKeys(t, d, "pack-val-only", 256, 'q')
	if err := d.Checkpoint(); err != nil {
		_ = d.Close()
		t.Fatalf("Checkpoint: %v", err)
	}

	if _, err := d.VacuumIndexOnlineWithStats(context.Background()); err != nil {
		_ = d.Close()
		t.Fatalf("VacuumIndexOnlineWithStats: %v", err)
	}

	// Rebuilt durable closure MUST retain valPtr.FileID (ResourceOuterLeafPack).
	curSet := d.durableRoot.slotResources[d.durableRoot.slot]
	foundPacked := false
	for _, entry := range stableResourcePhysicalIdentitiesForTest(t, curSet) {
		if entry.Kind == rootpublication.ResourceOuterLeafPack && entry.Generation == uint64(valPtr.FileID) {
			foundPacked = true
			break
		}
	}
	if !foundPacked {
		_ = d.Close()
		t.Fatalf("rebuilt durable closure dropped packed fileID=%d referenced only via ValuePtr", valPtr.FileID)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := Open(opts)
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer closeNoErr(t, reopened)
	got, err := reopened.Get([]byte("packed-val-key"))
	if err != nil {
		t.Fatalf("Reopen Get: %v", err)
	}
	if !bytes.Equal(got, wantPayload) {
		t.Fatalf("Reopen Get len=%d mismatch want len=%d", len(got), len(wantPayload))
	}
}

func TestLeafGenerationViewsHaveSameMembership(t *testing.T) {
	m1 := &leafGenerationManifest{
		ManifestRevision:    1,
		CurrentGenerationID: 2,
		Generations: []leafGenerationRecord{
			{GenerationID: 1, State: leafGenerationStateSealed, FileIDs: []uint32{10, 11}},
			{GenerationID: 2, State: leafGenerationStateWritable, FileIDs: []uint32{12}},
		},
	}
	m2 := &leafGenerationManifest{
		ManifestRevision:    2, // republished revision only
		CurrentGenerationID: 2,
		Generations: []leafGenerationRecord{
			{GenerationID: 1, State: leafGenerationStateSealed, FileIDs: []uint32{10, 11}},
			{GenerationID: 2, State: leafGenerationStateWritable, FileIDs: []uint32{12}},
		},
	}
	m3 := &leafGenerationManifest{
		ManifestRevision:    3,
		CurrentGenerationID: 2,
		Generations: []leafGenerationRecord{
			{GenerationID: 1, State: leafGenerationStateSealed, FileIDs: []uint32{10, 11}},
			{GenerationID: 2, State: leafGenerationStateWritable, FileIDs: []uint32{12, 13}},
		},
	}
	var dummy DB
	v1 := dummy.leafGenerationViewForManifest(m1)
	v2 := dummy.leafGenerationViewForManifest(m2)
	v3 := dummy.leafGenerationViewForManifest(m3)
	if !leafGenerationViewsHaveSameMembership(v1, v2) {
		t.Fatal("expected republished manifest with identical membership to match")
	}
	if leafGenerationViewsHaveSameMembership(v1, v3) {
		t.Fatal("expected added fileID in manifest to report membership changed")
	}
}

func TestLeafGenerationLedger_AdvanceIncarnationRejectsStaleStateVersion(t *testing.T) {
	inc1 := testLeafGenIncarnation()
	inc2 := inc1
	inc2.indexID = inc1.indexID + 1
	inc2.data.Generation++

	l := newLeafGenerationLedger()
	basis1 := leafGenerationLedgerBasis{
		commitSeq:                  10,
		userRootPageID:             100,
		systemRootPageID:           200,
		leafGenerationStateVersion: 3,
		manifestRevision:           5,
		incarnation:                inc1,
	}
	l.seed(basis1, map[uint64]leafGenerationLiveTotals{
		1: {LivePages: 4, LiveBytes: 16384},
	})

	nextBasis := leafGenerationLedgerBasis{
		commitSeq:                  11,
		userRootPageID:             101,
		systemRootPageID:           201,
		leafGenerationStateVersion: 5,
		manifestRevision:           7,
		incarnation:                inc2,
	}
	// Matching indexID, commitSeq, and roots, but oldState has a newer
	// LeafGenerationStateVersion (4 != ledger's 3): must fail closed.
	if l.advanceIncarnation(inc1.indexID, 10, 100, 200, 4, nextBasis) {
		t.Fatal("expected advanceIncarnation to reject stale LeafGenerationStateVersion")
	}
	l.mu.RLock()
	validAfterMismatch := l.valid
	l.mu.RUnlock()
	if validAfterMismatch {
		t.Fatal("expected ledger invalidated after LeafGenerationStateVersion mismatch")
	}

	// Re-seed and verify matching LeafGenerationStateVersion rebases cleanly.
	l.seed(basis1, map[uint64]leafGenerationLiveTotals{
		1: {LivePages: 4, LiveBytes: 16384},
	})
	if !l.advanceIncarnation(inc1.indexID, 10, 100, 200, 3, nextBasis) {
		t.Fatal("expected advanceIncarnation to succeed when LeafGenerationStateVersion matches")
	}
	l.mu.RLock()
	validAfterMatch := l.valid
	gotBasis := l.basis
	l.mu.RUnlock()
	if !validAfterMatch || gotBasis != nextBasis {
		t.Fatalf("unexpected rebased ledger state: valid=%v basis=%+v want %+v", validAfterMatch, gotBasis, nextBasis)
	}
}

func TestVacuumIndexOnline_PrimaryOverlayFlattenedInvalidatesVlogCaches(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)
	dir := t.TempDir()
	opts := leafGenerationPackPublicationTestOptions(dir)
	opts.CommandWAL = true
	opts.Durability = DurabilityDurable
	opts.IndexPrimaryDirectory = true
	d, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer closeNoErr(t, d)

	// Base segment 1 holds a pointer that will be kept; base segment 2 holds a
	// pointer that an overlay tombstone/overwrite will hide.
	livePtr := appendPointersInNewSegment(t, d.dir, 0, 1, 10_000, 1, func(int) []byte {
		return []byte("primary-overlay-live-payload")
	})[0]
	hiddenPtr := appendPointersInNewSegment(t, d.dir, 0, 2, 20_000, 1, func(int) []byte {
		return []byte("primary-overlay-hidden-payload")
	})[0]
	appendPointersInNewSegment(t, d.dir, 0, 3, 30_000, 1, func(int) []byte {
		return []byte("primary-overlay-active-head")
	})
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}
	b := d.NewBatch().(*Batch)
	if err := b.SetPointer([]byte("k-live"), livePtr); err != nil {
		_ = b.Close()
		t.Fatal(err)
	}
	if err := b.SetPointer([]byte("k-hide"), hiddenPtr); err != nil {
		_ = b.Close()
		t.Fatal(err)
	}
	if err := b.WriteSync(); err != nil {
		_ = b.Close()
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint base: %v", err)
	}

	// Delete k-hide in an overlay commit on top of the PRIMARY base.
	if err := d.DeleteSync([]byte("k-hide")); err != nil {
		t.Fatalf("DeleteSync(k-hide): %v", err)
	}
	// Warm the ledger/tracker before vacuum.
	if _, err := d.CompactStoragePlan(context.Background(), CompactStorageOptions{Mode: CompactStorageFull}); err != nil {
		t.Fatalf("pre-vacuum CompactStoragePlan: %v", err)
	}

	hadOverlay := false
	if st := d.State(); st != nil && st.primaryRoot != nil && st.primaryRoot.dataCommit < st.CommitSeq {
		hadOverlay = true
	}

	if _, err := d.VacuumIndexOnlineWithStats(context.Background()); err != nil {
		t.Fatalf("VacuumIndexOnlineWithStats: %v", err)
	}

	// Post-vacuum fresh reachability must match live refs: livePtr retained,
	// hiddenPtr absent. If an overlay was flattened, neither tracker nor ledger
	// may retain a stale count for hiddenPtr.FileID.
	if hadOverlay {
		if l := d.existingValueLogSegmentLedger(); l != nil {
			l.mu.RLock()
			stillValid := l.valid
			l.mu.RUnlock()
			if stillValid {
				t.Fatal("expected valueLogSegmentLedger invalidated after vacuum flattened PRIMARY overlay")
			}
		}
	}
	freshRefs, err := d.referencedValueLogSegments(context.Background())
	if err != nil {
		t.Fatalf("post-vacuum referencedValueLogSegments: %v", err)
	}
	if _, hasLive := freshRefs[livePtr.FileID]; !hasLive {
		t.Fatalf("expected livePtr.FileID=%d in post-vacuum refs: %v", livePtr.FileID, freshRefs)
	}
	if _, hasHidden := freshRefs[hiddenPtr.FileID]; hasHidden {
		t.Fatalf("expected hiddenPtr.FileID=%d absent after flattening overlay: %v", hiddenPtr.FileID, freshRefs)
	}

	// Rebuilt current durable dependency metadata must retain livePtr.FileID and
	// drop hiddenPtr.FileID (no shadowed base pointer leaked into slotResources).
	curSet := d.durableRoot.slotResources[d.durableRoot.slot]
	var depHasLive, depHasHidden bool
	for _, entry := range stableResourcePhysicalIdentitiesForTest(t, curSet) {
		if entry.Kind != rootpublication.ResourceValueLog {
			continue
		}
		if entry.Generation == uint64(livePtr.FileID) {
			depHasLive = true
		}
		if entry.Generation == uint64(hiddenPtr.FileID) {
			depHasHidden = true
		}
	}
	if !depHasLive {
		t.Fatalf("rebuilt durable dependency metadata lost livePtr.FileID=%d", livePtr.FileID)
	}
	if depHasHidden {
		t.Fatalf("rebuilt durable dependency metadata retained shadowed hiddenPtr.FileID=%d after flattening PRIMARY overlay", hiddenPtr.FileID)
	}
}

func TestVacuumIndexOnline_SharedRootAliasSplitInvalidatesTrackerAndLedgers(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)
	dir := t.TempDir()
	opts := leafGenerationPackPublicationTestOptions(dir)
	opts.Durability = DurabilityDurable
	d, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer closeNoErr(t, d)
	leafLog := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
	leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
	defer func() { _ = leafLog.Close() }()
	d.SetLeafPageLog(leafLog)

	// Populate a pointer-bearing user root.
	dataPtr := appendPointersInNewSegment(t, dir, 0, 1, 50_000, 1, func(int) []byte {
		return []byte("shared-root-alias-payload")
	})[0]
	appendPointersInNewSegment(t, dir, 0, 2, 60_000, 1, func(int) []byte {
		return []byte("shared-root-active-head")
	})
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}
	b := d.NewBatch().(*Batch)
	if err := b.SetPointer([]byte("u-live"), dataPtr); err != nil {
		_ = b.Close()
		t.Fatal(err)
	}
	if err := b.WriteSync(); err != nil {
		_ = b.Close()
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	aliasedUserRoot := d.State().RootPageID

	// Install an inline collection descriptor aliasing the pointer-bearing user
	// root (so systemValuePtrRemoved stays false during vacuum).
	mt := mustFrozenSystemMemtable(t, maintenanceTestCollectionRootKey, string(encodeMaintenanceRootID(aliasedUserRoot)))
	if _, _, err := d.PublishOrderedRootGroupWithSystemBuilder(nil, func([]uint64) (iterator.UnsafeIterator, error) {
		return mt.NewIterator(nil, nil), nil
	}); err != nil {
		t.Fatalf("PublishOrderedRootGroupWithSystemBuilder(inline alias): %v", err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	// Warm valueLogRefTracker, valueLogSegmentLedger, and leafGenerationLedger
	// and verify all three are valid before vacuum.
	if _, err := d.CompactStoragePlan(context.Background(), CompactStorageOptions{Mode: CompactStorageFull}); err != nil {
		t.Fatalf("pre-vacuum CompactStoragePlan: %v", err)
	}
	if _, err := d.referencedValueLogSegments(context.Background()); err != nil {
		t.Fatalf("pre-vacuum referencedValueLogSegments: %v", err)
	}
	preSeq, preGen := d.currentValueLogRefView()
	if _, ok := d.valueLogRefTracker.referencedSetGeneration(preSeq, preGen); !ok {
		t.Fatal("expected valueLogRefTracker valid before vacuum")
	}
	vlogLedger := d.valueLogSegmentLedger()
	if vlogLedger == nil {
		t.Fatal("expected valueLogSegmentLedger on outer-leaf DB")
	}
	vlogLedger.mu.RLock()
	preVlogValid := vlogLedger.valid
	vlogLedger.mu.RUnlock()
	if !preVlogValid {
		t.Fatal("expected valueLogSegmentLedger valid before vacuum")
	}
	leafLedger := d.leafGenerationLedger()
	if leafLedger == nil {
		t.Fatal("expected leafGenerationLedger on outer-leaf DB")
	}
	leafLedger.mu.RLock()
	preLeafValid := leafLedger.valid
	leafLedger.mu.RUnlock()
	if !preLeafValid {
		t.Fatal("expected leafGenerationLedger valid before vacuum")
	}

	if _, err := d.VacuumIndexOnlineWithStats(context.Background()); err != nil {
		t.Fatalf("VacuumIndexOnlineWithStats: %v", err)
	}

	// Confirm vacuum split the aliased user root and collection root into
	// distinct destination page IDs.
	postIdx := d.idx.Load()
	postState := d.State()
	descs, err := vacuumCollectCollectionRootDescriptors(postIdx.pager, d.valueLogManager, postState.SystemRootPageID)
	if err != nil {
		t.Fatalf("vacuumCollectCollectionRootDescriptors: %v", err)
	}
	var postCollRoot uint64
	for _, desc := range descs {
		if string(desc.key) == maintenanceTestCollectionRootKey {
			postCollRoot = desc.rootID
			break
		}
	}
	if postCollRoot == 0 || postCollRoot == postState.RootPageID {
		t.Fatalf("expected vacuum to split aliased root into distinct page IDs: user=%d coll=%d", postState.RootPageID, postCollRoot)
	}

	// Assert all three caches (tracker, vlog segment ledger, leaf generation
	// ledger) were invalidated immediately by cutover before any reseeding.
	postSeq, postGen := d.currentValueLogRefView()
	if _, ok := d.valueLogRefTracker.referencedSetGeneration(postSeq, postGen); ok {
		t.Fatal("expected valueLogRefTracker invalidated after shared-root alias split")
	}
	vlogLedger.mu.RLock()
	postVlogValid := vlogLedger.valid
	vlogLedger.mu.RUnlock()
	if postVlogValid {
		t.Fatal("expected valueLogSegmentLedger invalidated after shared-root alias split")
	}
	leafLedger.mu.RLock()
	postLeafValid := leafLedger.valid
	leafLedger.mu.RUnlock()
	if postLeafValid {
		t.Fatal("expected leafGenerationLedger invalidated after shared-root alias split")
	}
}

func TestLeafGenerationLedger_EnsureLoadedRestoresIndexIDForPostReopenVacuum(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)
	dir := t.TempDir()
	opts := leafGenerationPackPublicationTestOptions(dir)
	opts.CommandWAL = true
	opts.Durability = DurabilityDurable
	d, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	b := d.NewBatch()
	for i := 0; i < 64; i++ {
		k := []byte(fmt.Sprintf("reopen-vacuum-key-%03d", i))
		v := bytes.Repeat([]byte{'a' + byte(i%26)}, 128)
		if err := b.Set(k, v); err != nil {
			_ = b.Close()
			_ = d.Close()
			t.Fatalf("Set: %v", err)
		}
	}
	if err := b.WriteSync(); err != nil {
		_ = b.Close()
		_ = d.Close()
		t.Fatalf("WriteSync: %v", err)
	}
	_ = b.Close()
	if err := d.Checkpoint(); err != nil {
		_ = d.Close()
		t.Fatalf("Checkpoint: %v", err)
	}
	if _, err := d.CompactStoragePlan(context.Background(), CompactStorageOptions{Mode: CompactStorageFull}); err != nil {
		_ = d.Close()
		t.Fatalf("CompactStoragePlan: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := Open(opts)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer closeNoErr(t, reopened)

	// Run vacuum immediately after reopen (before any post-reopen commit or
	// explicit ledger load) and verify vacuum preloads the persisted
	// leaf_gen_ledger.meta with the current indexID and advances it cleanly.
	if _, err := reopened.VacuumIndexOnlineWithStats(context.Background()); err != nil {
		t.Fatalf("VacuumIndexOnlineWithStats: %v", err)
	}
	ledger := reopened.leafGenerationLedger()
	if ledger == nil {
		t.Fatal("expected leafGenerationLedger on reopened DB")
	}
	snap := reopened.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	postBasis, ok := captureLeafGenerationLedgerBasis(snap, reopened.leafGenerationManifest)
	_ = snap.Close()
	if !ok {
		t.Fatal("captureLeafGenerationLedgerBasis returned false")
	}
	if !ledger.isValidFor(postBasis) {
		t.Fatalf("expected persisted leafGenerationLedger preloaded and valid for post-vacuum basis %+v", postBasis)
	}
}

func TestCaptureRebuiltIndexOuterLeafFastPath_CounterParityWithOverlappingSharedLaneSegment(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)
	dir := t.TempDir()
	opts := leafGenerationPackPublicationTestOptions(dir)
	opts.Durability = DurabilityDurable
	d, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer closeNoErr(t, d)

	// Attach a shared-lane (lane 0) leaf page log so the rebuilt outer-leaf
	// file ID appears both in inherited ResourceValueLog descriptors and in
	// rebuilt outerRefs, plus add an ordinary value_vlog pointer on a separate
	// file ID so both overlapping and non-overlapping ResourceValueLog cases
	// are exercised.
	sharedLeafLog := newRewriteWriter(ValueLogDirPath(dir), 0, 10, 64<<20)
	defer func() { _ = sharedLeafLog.Close() }()
	d.SetLeafPageLog(sharedLeafLog)

	valPtr := appendPointersInNewSegment(t, dir, 0, 1, 10_000, 1, func(int) []byte {
		return []byte("counter-parity-value")
	})[0]
	appendPointersInNewSegment(t, dir, 0, 2, 20_000, 1, func(int) []byte {
		return []byte("counter-parity-active")
	})
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}
	b := d.NewBatch().(*Batch)
	if err := b.SetPointer([]byte("k-val"), valPtr); err != nil {
		_ = b.Close()
		t.Fatalf("SetPointer: %v", err)
	}
	if err := b.Set([]byte("k-inline"), bytes.Repeat([]byte("z"), 64)); err != nil {
		_ = b.Close()
		t.Fatalf("Set: %v", err)
	}
	if err := b.WriteSync(); err != nil {
		_ = b.Close()
		t.Fatalf("WriteSync: %v", err)
	}
	_ = b.Close()
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	if _, err := d.referencedValueLogSegments(context.Background()); err != nil {
		t.Fatalf("referencedValueLogSegments: %v", err)
	}

	idx := d.idx.Load()
	d.durablePublishMu.Lock()
	source := d.durableRoot.slotResources[d.durableRoot.slot]
	d.durablePublishMu.Unlock()
	d.mu.RLock()
	meta := d.meta
	d.mu.RUnlock()

	fastRes, _, fastWork, err := d.captureRebuiltIndexOuterLeafResourcesOnlyV1(context.Background(), idx.pager, meta, source, idx, meta.UserRootPageID, meta.SystemRootPageID, true)
	if err != nil {
		t.Fatalf("captureRebuiltIndexOuterLeafResourcesOnlyV1: %v", err)
	}
	defer func() { _ = d.releaseCapturedRootResources(fastRes) }()

	fullRes, fullWork, err := d.captureRebuiltIndexDurableResourcesWithWorkV1(idx.pager, meta, source)
	if err != nil {
		t.Fatalf("captureRebuiltIndexDurableResourcesWithWorkV1: %v", err)
	}
	defer func() { _ = d.releaseCapturedRootResources(fullRes) }()

	if fastWork.UniqueScannedExternalSegments != fullWork.UniqueScannedExternalSegments {
		t.Fatalf("UniqueScannedExternalSegments mismatch: fast=%d full=%d", fastWork.UniqueScannedExternalSegments, fullWork.UniqueScannedExternalSegments)
	}
	if fastWork.ReusedNonValueLogDescriptors != fullWork.ReusedNonValueLogDescriptors {
		t.Fatalf("ReusedNonValueLogDescriptors mismatch: fast=%d full=%d", fastWork.ReusedNonValueLogDescriptors, fullWork.ReusedNonValueLogDescriptors)
	}
}

func TestVacuumIndexOnline_BaseOnlyPrimaryRootPreservesProjectionAndLedgers(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)
	dir := t.TempDir()
	opts := leafGenerationPackPublicationTestOptions(dir)
	opts.CommandWAL = true
	opts.Durability = DurabilityDurable
	opts.IndexPrimaryDirectory = true
	d, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer closeNoErr(t, d)

	livePtr := appendPointersInNewSegment(t, d.dir, 0, 1, 10_000, 1, func(int) []byte {
		return []byte("base-only-primary-live")
	})[0]
	appendPointersInNewSegment(t, d.dir, 0, 2, 20_000, 1, func(int) []byte {
		return []byte("base-only-primary-active")
	})
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}
	b := d.NewBatch().(*Batch)
	if err := b.SetPointer([]byte("k-live"), livePtr); err != nil {
		_ = b.Close()
		t.Fatalf("SetPointer: %v", err)
	}
	if err := b.WriteSync(); err != nil {
		_ = b.Close()
		t.Fatalf("WriteSync: %v", err)
	}
	_ = b.Close()
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	// First vacuum materializes a base-only PRIMARY root (zero overlay entries).
	if _, err := d.VacuumIndexOnlineWithStats(context.Background()); err != nil {
		t.Fatalf("first VacuumIndexOnlineWithStats: %v", err)
	}
	st := d.State()
	idx := d.idx.Load()
	if vacuumPrimaryRootHasOverlayEntries(st.RootPageID, st.primaryRoot, idx.pager) {
		t.Fatalf("expected base-only PRIMARY root (root=%d) to report zero overlay entries", st.RootPageID)
	}

	// Warm value-log segment ledger and leaf-generation ledger on the base-only
	// PRIMARY root, then run a second vacuum with zero overlay entries.
	if _, err := d.CompactStoragePlan(context.Background(), CompactStorageOptions{Mode: CompactStorageFull}); err != nil {
		t.Fatalf("CompactStoragePlan: %v", err)
	}
	stats, err := d.VacuumIndexOnlineWithStats(context.Background())
	if err != nil {
		t.Fatalf("second VacuumIndexOnlineWithStats: %v", err)
	}
	if stats.DurableResourceProjectionFallbackReason == rebuiltDurableResourceFallbackValuePtrDelta {
		t.Fatalf("base-only PRIMARY root unexpectedly triggered ValuePtr-delta overlay fallback: %+v", stats)
	}
	if l := d.existingValueLogSegmentLedger(); l != nil {
		l.mu.RLock()
		stillValid := l.valid
		l.mu.RUnlock()
		if !stillValid {
			t.Fatal("expected valueLogSegmentLedger preserved across base-only PRIMARY vacuum")
		}
	}
}

func TestCaptureRebuiltIndexOuterLeafFastPath_OlderRecoverableRootProvesValueLogWithoutLedger(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)
	dir := t.TempDir()
	opts := leafGenerationPackPublicationTestOptions(dir)
	opts.CommandWAL = true
	opts.Durability = DurabilityDurable
	d, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer closeNoErr(t, d)

	rawLeafLog, err := NewStandaloneLeafPageLog(dir, StandaloneLeafPageLogOptions{MaxSegmentBytes: 1 << 30})
	if err != nil {
		t.Fatalf("NewStandaloneLeafPageLog: %v", err)
	}
	defer func() { _ = rawLeafLog.Close() }()
	d.SetLeafPageLog(rawLeafLog)

	valPtr1 := appendPointersInNewSegment(t, dir, 0, 1, 30_000, 1, func(int) []byte {
		return []byte("older-root-vlog-value-1")
	})[0]
	valPtr2 := appendPointersInNewSegment(t, dir, 0, 2, 30_100, 1, func(int) []byte {
		return []byte("older-root-vlog-value-2")
	})[0]
	appendPointersInNewSegment(t, dir, 0, 3, 30_200, 1, func(int) []byte {
		return []byte("older-root-vlog-active")
	})
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	b1 := d.NewBatch().(*Batch)
	if err := b1.SetPointer([]byte("k-val-1"), valPtr1); err != nil {
		_ = b1.Close()
		t.Fatalf("SetPointer k-val-1: %v", err)
	}
	if err := b1.WriteSync(); err != nil {
		_ = b1.Close()
		t.Fatalf("WriteSync b1: %v", err)
	}
	_ = b1.Close()
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint 1: %v", err)
	}

	// Second commit so the two durable root slots hold distinct commits.
	b2 := d.NewBatch().(*Batch)
	if err := b2.SetPointer([]byte("k-val-2"), valPtr2); err != nil {
		_ = b2.Close()
		t.Fatalf("SetPointer k-val-2: %v", err)
	}
	if err := b2.WriteSync(); err != nil {
		_ = b2.Close()
		t.Fatalf("WriteSync b2: %v", err)
	}
	_ = b2.Close()
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint 2: %v", err)
	}

	// Invalidate segment ledger so preservedValuePtrRefs is guaranteed nil,
	// matching projectCurrentPacked=false (rebuildRecoverableRootWithSharedV1).
	if l := d.existingValueLogSegmentLedger(); l != nil {
		l.invalidate()
	}

	idx := d.idx.Load()
	d.durablePublishMu.Lock()
	source := d.durableRoot.slotResources[d.durableRoot.slot]
	d.durablePublishMu.Unlock()
	d.mu.RLock()
	meta := d.meta
	d.mu.RUnlock()

	var fullScanCalls atomic.Int64
	d.testScanCandidateExternalReferencesHook = func() {
		fullScanCalls.Add(1)
	}
	t.Cleanup(func() { d.testScanCandidateExternalReferencesHook = nil })

	// Direct fast-path check with projectCurrentPacked=false (older recoverable root).
	fastRes, _, fastWork, err := d.captureRebuiltIndexOuterLeafResourcesOnlyV1(
		context.Background(), idx.pager, meta, source, idx, meta.UserRootPageID, meta.SystemRootPageID, false,
	)
	if err != nil {
		t.Fatalf("captureRebuiltIndexOuterLeafResourcesOnlyV1(projectCurrentPacked=false): %v", err)
	}
	defer func() { _ = d.releaseCapturedRootResources(fastRes) }()
	if got := fullScanCalls.Load(); got != 0 {
		t.Fatalf("fast capture unexpectedly triggered full candidate scan: calls=%d", got)
	}

	fullRes, fullWork, err := d.captureRebuiltIndexDurableResourcesWithWorkV1(idx.pager, meta, source)
	if err != nil {
		t.Fatalf("captureRebuiltIndexDurableResourcesWithWorkV1: %v", err)
	}
	defer func() { _ = d.releaseCapturedRootResources(fullRes) }()
	if fastWork.UniqueScannedExternalSegments != fullWork.UniqueScannedExternalSegments {
		t.Fatalf("UniqueScannedExternalSegments mismatch: fast=%d full=%d", fastWork.UniqueScannedExternalSegments, fullWork.UniqueScannedExternalSegments)
	}
	if fastWork.ReusedNonValueLogDescriptors != fullWork.ReusedNonValueLogDescriptors {
		t.Fatalf("ReusedNonValueLogDescriptors mismatch: fast=%d full=%d", fastWork.ReusedNonValueLogDescriptors, fullWork.ReusedNonValueLogDescriptors)
	}

	// Verify that a full online vacuum with distinct recoverable slots does not
	// fall back to full leaf_vlog decompression even with a cold segment ledger.
	fullScanCalls.Store(0)
	if _, err := d.VacuumIndexOnlineWithStats(context.Background()); err != nil {
		t.Fatalf("VacuumIndexOnlineWithStats: %v", err)
	}
	if got := fullScanCalls.Load(); got != 0 {
		t.Fatalf("VacuumIndexOnlineWithStats triggered full candidate scan: calls=%d want 0", got)
	}
}

func TestCaptureRebuiltIndexOuterLeafFastPath_DroppedSharedLaneLeafSegmentFallsBack(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)
	dir := t.TempDir()
	opts := leafGenerationPackPublicationTestOptions(dir)
	opts.Durability = DurabilityDurable
	d, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer closeNoErr(t, d)

	// Shared-lane (lane 0) outer-leaf log so the leaf file is classified as
	// ResourceValueLog in source and appears in sourceOuterRefs.
	sharedLeafLog := newRewriteWriter(ValueLogDirPath(dir), 0, 10, 64<<20)
	defer func() { _ = sharedLeafLog.Close() }()
	d.SetLeafPageLog(sharedLeafLog)

	b := d.NewBatch().(*Batch)
	if err := b.Set([]byte("k-shared"), bytes.Repeat([]byte("s"), 64)); err != nil {
		_ = b.Close()
		t.Fatalf("Set: %v", err)
	}
	if err := b.WriteSync(); err != nil {
		_ = b.Close()
		t.Fatalf("WriteSync: %v", err)
	}
	_ = b.Close()
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	// Capture source root (references sharedLeafLog on lane 0), then replace
	// with a reserved-lane leaf log and write a new root whose rebuilt
	// outerRefs no longer reference sharedLeafLog.
	idx := d.idx.Load()
	d.durablePublishMu.Lock()
	source := d.durableRoot.slotResources[d.durableRoot.slot]
	d.durablePublishMu.Unlock()
	d.mu.RLock()
	sourceMeta := d.meta
	d.mu.RUnlock()

	reservedLeafLog, err := NewStandaloneLeafPageLog(dir, StandaloneLeafPageLogOptions{MaxSegmentBytes: 1 << 30})
	if err != nil {
		t.Fatalf("NewStandaloneLeafPageLog: %v", err)
	}
	defer func() { _ = reservedLeafLog.Close() }()
	d.SetLeafPageLog(reservedLeafLog)

	b2 := d.NewBatch().(*Batch)
	if err := b2.Set([]byte("k-shared"), bytes.Repeat([]byte("t"), 64)); err != nil {
		_ = b2.Close()
		t.Fatalf("Set overwrite: %v", err)
	}
	if err := b2.WriteSync(); err != nil {
		_ = b2.Close()
		t.Fatalf("WriteSync overwrite: %v", err)
	}
	_ = b2.Close()
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint 2: %v", err)
	}
	d.mu.RLock()
	rebuiltMeta := d.meta
	d.mu.RUnlock()

	// Passing source (referencing lane-0 sharedLeafLog) with rebuiltMeta
	// (referencing only reservedLeafLog) and projectCurrentPacked=false must
	// detect that the dropped ResourceValueLog was in sourceOuterRefs and fall
	// back safely to errOuterLeafFastCaptureFallbackNeeded.
	_, _, _, fastErr := d.captureRebuiltIndexOuterLeafResourcesOnlyV1(
		context.Background(), idx.pager, rebuiltMeta, source, idx, sourceMeta.UserRootPageID, sourceMeta.SystemRootPageID, false,
	)
	if !errors.Is(fastErr, errOuterLeafFastCaptureFallbackNeeded) {
		t.Fatalf("expected errOuterLeafFastCaptureFallbackNeeded for dropped shared-lane leaf segment, got %v", fastErr)
	}
}

func TestCaptureRebuiltIndexOuterLeafFastPath_DropsUnreachableOuterLeafLogWithAllValuePtrProof(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)
	dir := t.TempDir()
	opts := leafGenerationPackPublicationTestOptions(dir)
	opts.CommandWAL = true
	opts.Durability = DurabilityDurable
	d, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer closeNoErr(t, d)

	leafLog1, err := NewStandaloneLeafPageLog(dir, StandaloneLeafPageLogOptions{MaxSegmentBytes: 1 << 30})
	if err != nil {
		t.Fatalf("NewStandaloneLeafPageLog 1: %v", err)
	}
	defer func() { _ = leafLog1.Close() }()
	d.SetLeafPageLog(leafLog1)

	b1 := d.NewBatch().(*Batch)
	if err := b1.Set([]byte("k-leaf-drop"), bytes.Repeat([]byte("a"), 64)); err != nil {
		_ = b1.Close()
		t.Fatalf("Set 1: %v", err)
	}
	if err := b1.WriteSync(); err != nil {
		_ = b1.Close()
		t.Fatalf("WriteSync 1: %v", err)
	}
	_ = b1.Close()
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint 1: %v", err)
	}

	// Capture source resources referencing leafLog1 (ResourceOuterLeafLog on lane 255).
	idx := d.idx.Load()
	d.durablePublishMu.Lock()
	source := d.durableRoot.slotResources[d.durableRoot.slot]
	d.durablePublishMu.Unlock()
	d.mu.RLock()
	sourceMeta := d.meta
	d.mu.RUnlock()

	diag, err := source.AcquirePhysicalDiagnostics()
	if err != nil {
		t.Fatalf("AcquirePhysicalDiagnostics: %v", err)
	}
	var oldLeafFileID uint32
	for _, desc := range diag.Physical() {
		if desc.Kind == rootpublication.ResourceOuterLeafLog {
			oldLeafFileID = uint32(desc.Generation)
			break
		}
	}
	_ = diag.CloseWithError()
	if oldLeafFileID == 0 {
		t.Fatal("expected ResourceOuterLeafLog descriptor in source")
	}

	// Rotate to a second reserved-lane leaf log and overwrite the key so
	// rebuiltMeta's outerRefs no longer contain oldLeafFileID.
	leafLog2, err := NewStandaloneLeafPageLog(dir, StandaloneLeafPageLogOptions{MaxSegmentBytes: 1 << 30})
	if err != nil {
		t.Fatalf("NewStandaloneLeafPageLog 2: %v", err)
	}
	defer func() { _ = leafLog2.Close() }()
	d.SetLeafPageLog(leafLog2)

	b2 := d.NewBatch().(*Batch)
	if err := b2.Set([]byte("k-leaf-drop"), bytes.Repeat([]byte("b"), 64)); err != nil {
		_ = b2.Close()
		t.Fatalf("Set 2: %v", err)
	}
	if err := b2.WriteSync(); err != nil {
		_ = b2.Close()
		t.Fatalf("WriteSync 2: %v", err)
	}
	_ = b2.Close()
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint 2: %v", err)
	}
	d.mu.RLock()
	rebuiltMeta := d.meta
	d.mu.RUnlock()

	curState := d.State()
	basis, ok := captureValueLogSegmentLedgerBasisForIdx(idx, curState.CommitSeq, curState.RootPageID, curState.SystemRootPageID)
	if !ok {
		t.Fatal("captureValueLogSegmentLedgerBasisForIdx failed")
	}
	l := d.valueLogSegmentLedger()

	// Case 1: Ledger tracks nonOrdinaryRefs with zero lane-255 ValuePtrs ->
	// captureRebuiltIndexOuterLeafResourcesOnlyV1 drops unreachable ResourceOuterLeafLog
	// without falling back to a full candidate scan.
	if !l.seedAndCatchUpWithDetails(
		basis,
		valueLogSegmentLedgerSeed{
			liveBytesValid:         true,
			nonOrdinaryRefsTracked: true,
		},
		0, nil, idx, curState.CommitSeq, curState.RootPageID, curState.SystemRootPageID,
	) {
		t.Fatal("seedAndCatchUpWithDetails failed")
	}
	fastRes, _, _, fastErr := d.captureRebuiltIndexOuterLeafResourcesOnlyV1(
		context.Background(), idx.pager, rebuiltMeta, source, idx, sourceMeta.UserRootPageID, sourceMeta.SystemRootPageID, true,
	)
	if fastErr != nil {
		t.Fatalf("expected fast capture to drop unreachable ResourceOuterLeafLog with all-ValuePtr proof, got %v", fastErr)
	}
	_ = d.releaseCapturedRootResources(fastRes)

	// Case 2: Fail-closed when nonOrdinaryRefs proves a ValuePtr still targets oldLeafFileID.
	l.invalidate()
	if !l.seedAndCatchUpWithDetails(
		basis,
		valueLogSegmentLedgerSeed{
			liveBytesValid:         true,
			nonOrdinaryRefs:        map[uint32]uint64{oldLeafFileID: 1},
			nonOrdinaryRefsTracked: true,
		},
		0, nil, idx, curState.CommitSeq, curState.RootPageID, curState.SystemRootPageID,
	) {
		t.Fatal("seedAndCatchUpWithDetails with nonOrdinaryRef failed")
	}
	_, _, _, fallbackErr := d.captureRebuiltIndexOuterLeafResourcesOnlyV1(
		context.Background(), idx.pager, rebuiltMeta, source, idx, sourceMeta.UserRootPageID, sourceMeta.SystemRootPageID, true,
	)
	if !errors.Is(fallbackErr, errOuterLeafFastCaptureFallbackNeeded) {
		t.Fatalf("expected errOuterLeafFastCaptureFallbackNeeded when non-ordinary ValuePtr targets oldLeafFileID, got %v", fallbackErr)
	}
}
