package db

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/leafrefscan"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
	"treedb.dev/internal/retainedalloc"
	"treedb.dev/internal/rootpublication"
	"treedb.dev/internal/valuelog"
)

func TestScanCandidateExternalReferencesSinglePassWhenNoExtraCollectionRoots(t *testing.T) {
	db, _ := openLeafGenerationGCTestDB(t)

	ptr := appendPointersInNewSegment(t, db.dir, 0, 1, 510_000, 1, func(int) []byte {
		return bytes.Repeat([]byte("single-pass-candidate-scan|"), 32)
	})[0]
	if err := db.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	writeLeafGenerationKeys(t, db, "outer", 512, 's')
	b := db.NewBatch().(*Batch)
	if err := b.SetPointer([]byte("ptr/key"), ptr); err != nil {
		t.Fatalf("SetPointer: %v", err)
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("WriteSync: %v", err)
	}
	closeNoErr(t, b)

	snap := db.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	defer closeNoErr(t, snap)

	var scanCalls atomic.Int64
	restore := setMaintenanceReachabilityScanHookForTesting(func(maintenanceReachabilityResult) {
		scanCalls.Add(1)
	})
	defer restore()

	var scanned candidateValueLogRefCountsV1
	refs, err := db.scanCandidateExternalReferencesWithCountsAndLimitsV1(snap, &scanned, nil)
	if err != nil {
		t.Fatalf("scanCandidateExternalReferencesWithCountsAndLimitsV1: %v", err)
	}
	defer scanned.counts.close()
	defer scanned.rawCounts.close()

	if got := scanCalls.Load(); got != 1 {
		t.Fatalf("maintenanceReachabilityScan calls=%d want 1 when no extra collection roots exist", got)
	}
	if _, ok := refs[ptr.FileID]; !ok {
		t.Fatalf("expected value-log file %d in references %v", ptr.FileID, refs)
	}
	if got := scanned.counts.get(ptr.FileID); got != 1 {
		t.Fatalf("scanned count for file %d = %d want 1", ptr.FileID, got)
	}
}

func TestLeafGenerationPackPublishSkipsFallbackCandidateScanAndAllowsGC(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)
	db, leafLog, _ := openLeafGenerationPackTestDB(t)

	// Populate generation 1, rotate to seal it, and overwrite half of its keys
	// so generation 1 is a sealed candidate with dead bytes.
	writeLeafGenerationKeys(t, db, "gen1", 512, 'a')
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf(1): %v", err)
	}
	writeLeafGenerationKeyRange(t, db, "gen1", 0, 256, 'z')
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint(1): %v", err)
	}

	plan, err := db.LeafGenerationPlan(t.Context(), LeafGenerationPlanOptions{Force: true})
	if err != nil {
		t.Fatalf("LeafGenerationPlan: %v", err)
	}
	if len(plan.CandidateGenerationIDs) == 0 {
		t.Fatalf("expected at least one sealed candidate generation, got plan=%+v", plan)
	}
	targetGen := plan.Candidates[0]
	targetGenID := targetGen.GenerationID
	targetFileIDs := make(map[uint32]struct{}, len(targetGen.FileIDs))
	for _, rawID := range targetGen.FileIDs {
		if rawID != 0 {
			targetFileIDs[page.ValueLogFileID(rawID)] = struct{}{}
		}
	}
	if len(targetFileIDs) == 0 {
		t.Fatalf("target generation %d has no file IDs: %+v", targetGenID, targetGen)
	}

	var scanCalls atomic.Int64
	restore := setMaintenanceReachabilityScanHookForTesting(func(maintenanceReachabilityResult) {
		scanCalls.Add(1)
	})
	defer restore()

	packStats, err := db.LeafGenerationPack(t.Context(), LeafGenerationPackOptions{
		GenerationIDs: []uint64{targetGenID},
		Force:         true,
		Sync:          true,
	})
	if err != nil {
		t.Fatalf("LeafGenerationPack: %v", err)
	}
	if packStats.LeafPagesCopied == 0 {
		t.Fatalf("expected LeafPagesCopied > 0, got %+v", packStats)
	}
	if got := scanCalls.Load(); got != 0 {
		t.Fatalf("LeafGenerationPack triggered %d fallback maintenanceReachabilityScan(s) under valueLogPublicationMu; want 0", got)
	}
	// Immediately after packing (before Checkpoint advances slots), verify the
	// newly selected durable slot dropped the evacuated source file IDs.
	db.durablePublishMu.Lock()
	selectedSlot := db.durableRoot.slotResources[db.durableRoot.slot]
	db.durablePublishMu.Unlock()
	if selectedSlot == nil {
		t.Fatal("expected non-nil durable root slot resources after pack")
	}
	diag, err := selectedSlot.AcquirePhysicalDiagnostics()
	if err != nil {
		t.Fatalf("AcquirePhysicalDiagnostics: %v", err)
	}
	for _, desc := range diag.Physical() {
		if desc.Generation <= uint64(^uint32(0)) {
			fid := uint32(desc.Generation)
			if _, stillPinned := targetFileIDs[fid]; stillPinned {
				_ = diag.CloseWithError()
				t.Fatalf("newly selected durable slot still pins evacuated target file %d (kind=%v)", fid, desc.Kind)
			}
		}
	}
	if err := diag.CloseWithError(); err != nil {
		t.Fatalf("CloseWithError: %v", err)
	}

	// Ensure subsequent Checkpoint + LeafGenerationGC actually retires or deletes targetGenID.
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint(post-pack): %v", err)
	}
	if _, err := db.LeafGenerationGC(t.Context(), LeafGenerationGCOptions{}); err != nil {
		t.Fatalf("LeafGenerationGC: %v", err)
	}
	postPlan, err := db.LeafGenerationPlan(t.Context(), LeafGenerationPlanOptions{Force: true})
	if err != nil {
		t.Fatalf("post-GC LeafGenerationPlan: %v", err)
	}
	for _, g := range postPlan.Generations {
		if g.GenerationID == targetGenID && g.State != leafGenerationStateRetiring && g.State != leafGenerationStateDeleted {
			t.Fatalf("target generation %d still in state=%q after Checkpoint+LeafGenerationGC", targetGenID, g.State)
		}
	}
}

type rotatingNoCreatedInventoryLeafLog struct {
	*rewriteWriter
	db                     *DB
	rotateAfterFirstAppend bool
	appends                int
	appendedFileIDs        []uint32
}

func (l *rotatingNoCreatedInventoryLeafLog) CreatedSegments() ([]LeafPageLogSegment, error) {
	// Simulate CommandWAL-style leaf appender that clears created-segment
	// records once registered, leaving only CurrentSegments().
	return nil, nil
}

func (l *rotatingNoCreatedInventoryLeafLog) CreatedLeafPageLogSegmentsSnapshot() ([]LeafPageLogSegment, error) {
	// Also override the snapshot provider interface that production
	// prepareRewriteOuterLeafDependencyReuse queries, so the test proves the
	// rotated late-appended segment is captured solely via recordingLeafPageLog.
	return nil, nil
}

func (l *rotatingNoCreatedInventoryLeafLog) AppendLeafPage(leafPage []byte) (page.LeafLogPtr, error) {
	ptr, err := l.rewriteWriter.AppendLeafPage(leafPage)
	if err != nil {
		return page.LeafLogPtr{}, err
	}
	l.appendedFileIDs = append(l.appendedFileIDs, ptr.ValueLogFileID())
	l.appends++
	if l.rotateAfterFirstAppend && l.appends == 1 {
		if rErr := l.rewriteWriter.rotateLeaf(); rErr != nil {
			return page.LeafLogPtr{}, rErr
		}
		if l.db != nil {
			if segs, sErr := l.rewriteWriter.CurrentLeafPageLogSegmentsSnapshot(); sErr == nil {
				for _, seg := range segs {
					l.db.queueLeafGenerationWritableFileID(seg.FileID)
				}
			}
			if l.db.valueLogManager != nil {
				if rErr := l.db.valueLogManager.Refresh(); rErr != nil {
					return page.LeafLogPtr{}, rErr
				}
			}
		}
	}
	return ptr, nil
}

func (l *rotatingNoCreatedInventoryLeafLog) AppendLeafPages(leafPages [][]byte) ([]page.LeafLogPtr, error) {
	ptrs := make([]page.LeafLogPtr, len(leafPages))
	for i, lp := range leafPages {
		ptr, err := l.AppendLeafPage(lp)
		if err != nil {
			return nil, err
		}
		ptrs[i] = ptr
	}
	return ptrs, nil
}

func (l *rotatingNoCreatedInventoryLeafLog) AppendLeafPageNoDict(leafPage []byte) (page.LeafLogPtr, error) {
	return l.AppendLeafPage(leafPage)
}

func (l *rotatingNoCreatedInventoryLeafLog) AppendLeafPagesNoDict(leafPages [][]byte) ([]page.LeafLogPtr, error) {
	return l.AppendLeafPages(leafPages)
}

func TestLeafGenerationPackPublishCapturesRotatedLateAppendLeafSegments(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)
	db, leafLog, _ := openLeafGenerationPackTestDB(t)

	// Create enough collection roots with long descriptor keys so SYSTEM spans
	// multiple outer leaves and descriptor publication writes >= 2 outer leaves.
	padName := bytes.Repeat([]byte("n"), 220)
	sysOps := make([]SystemKVOp, 0, 24)
	for c := 0; c < 24; c++ {
		colRoot, err := db.PublishOrderedRootIterator(0, mustFrozenSystemMemtable(t, systemRangeKVs(32, nil)...).NewIterator(nil, nil))
		if err != nil {
			t.Fatalf("PublishOrderedRootIterator(%d): %v", c, err)
		}
		sysOps = append(sysOps, SystemKVOp{
			Key:   []byte(fmt.Sprintf("%scol_%02d_%s", collectionRootDescriptorPrefix, c, padName)),
			Value: encodeMaintenanceRootID(colRoot),
		})
	}
	if err := db.ApplySystemOps(sysOps, true); err != nil {
		t.Fatalf("register collection roots: %v", err)
	}
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf: %v", err)
	}
	writeLeafGenerationKeys(t, db, "after-seal", 64, 'x')
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	plan, err := db.LeafGenerationPlan(t.Context(), LeafGenerationPlanOptions{Force: true})
	if err != nil {
		t.Fatalf("LeafGenerationPlan: %v", err)
	}
	if len(plan.CandidateGenerationIDs) == 0 {
		t.Fatalf("expected sealed candidate generation, got %+v", plan)
	}

	// Rotate to a brand-new registered segment that is NOT in the predecessor
	// durable slot closure before swapping in the rotating wrapper, so append 1
	// lands on this fresh segment and then immediately rotates away from it.
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("pre-pack rotateLeaf: %v", err)
	}
	if segs, err := leafLog.CurrentLeafPageLogSegmentsSnapshot(); err != nil {
		t.Fatalf("CurrentLeafPageLogSegmentsSnapshot: %v", err)
	} else {
		for _, seg := range segs {
			db.queueLeafGenerationWritableFileID(seg.FileID)
		}
	}
	if err := db.RefreshValueLogSet(); err != nil {
		t.Fatalf("pre-pack RefreshValueLogSet: %v", err)
	}
	prePackSlot := selectedDurableSlotPhysicalGenerations(t, db)

	// Swap in a rotating leaf log that clears CreatedSegments() and
	// CreatedLeafPageLogSegmentsSnapshot(), and rotates immediately after the
	// first late SYSTEM descriptor append.
	rotLog := &rotatingNoCreatedInventoryLeafLog{
		rewriteWriter:          leafLog,
		db:                     db,
		rotateAfterFirstAppend: true,
	}
	db.SetLeafPageLog(rotLog)

	var scanCalls atomic.Int64
	restore := setMaintenanceReachabilityScanHookForTesting(func(maintenanceReachabilityResult) {
		scanCalls.Add(1)
	})
	defer restore()

	if _, err := db.LeafGenerationPack(t.Context(), LeafGenerationPackOptions{
		GenerationIDs: []uint64{plan.CandidateGenerationIDs[0]},
		Force:         true,
		Sync:          true,
	}); err != nil {
		t.Fatalf("LeafGenerationPack: %v", err)
	}
	if got := scanCalls.Load(); got != 0 {
		t.Fatalf("expected 0 fallback scans, got %d", got)
	}
	if len(rotLog.appendedFileIDs) < 2 {
		t.Fatalf("expected >= 2 late-appended leaf writes to exercise rotation, got %v", rotLog.appendedFileIDs)
	}
	firstLateID := rotLog.appendedFileIDs[0]
	if _, inPre := prePackSlot[firstLateID]; inPre {
		t.Fatalf("expected first late-appended segment %d to be absent from predecessor closure", firstLateID)
	}
	if createdSnap, err := rotLog.CreatedLeafPageLogSegmentsSnapshot(); err != nil || len(createdSnap) != 0 {
		t.Fatalf("expected empty CreatedLeafPageLogSegmentsSnapshot, got %v err=%v", createdSnap, err)
	}
	if createdSegs, err := rotLog.CreatedSegments(); err != nil || len(createdSegs) != 0 {
		t.Fatalf("expected empty CreatedSegments, got %v err=%v", createdSegs, err)
	}
	for _, curID := range db.valueLogManager.CurrentWritableFileIDs() {
		if curID == firstLateID {
			t.Fatalf("expected rotated-away first late segment %d to be absent from CurrentWritableFileIDs()", firstLateID)
		}
	}
	distinct := make(map[uint32]struct{})
	for _, fid := range rotLog.appendedFileIDs {
		distinct[fid] = struct{}{}
	}
	if len(distinct) < 2 {
		t.Fatalf("expected late appends across >= 2 distinct rotated segments, got %v", rotLog.appendedFileIDs)
	}

	db.durablePublishMu.Lock()
	selectedSlot := db.durableRoot.slotResources[db.durableRoot.slot]
	db.durablePublishMu.Unlock()
	diag, err := selectedSlot.AcquirePhysicalDiagnostics()
	if err != nil {
		t.Fatalf("AcquirePhysicalDiagnostics: %v", err)
	}
	present := make(map[uint32]struct{})
	for _, desc := range diag.Physical() {
		if desc.Generation <= uint64(^uint32(0)) {
			present[uint32(desc.Generation)] = struct{}{}
		}
	}
	if err := diag.CloseWithError(); err != nil {
		t.Fatalf("CloseWithError: %v", err)
	}
	for fid := range distinct {
		if _, ok := present[fid]; !ok {
			t.Fatalf("late-appended rotated leaf segment %d missing from durable slot closure (present=%v)", fid, present)
		}
	}
}

func TestLeafGenerationPackPublishDropsValueLogBackedDescriptorSegment(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)
	db, leafLog, _ := openLeafGenerationPackTestDB(t)

	colRoot, err := db.PublishOrderedRootIterator(0, mustFrozenSystemMemtable(t, systemRangeKVs(64, nil)...).NewIterator(nil, nil))
	if err != nil {
		t.Fatalf("PublishOrderedRootIterator: %v", err)
	}
	descVal := encodeMaintenanceRootID(colRoot)
	ptr := appendPointersInNewSegment(t, db.dir, 0, 1, 512_000, 1, func(int) []byte { return descVal })[0]
	if err := db.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}
	if err := db.ApplySystemOps([]SystemKVOp{{
		Key:       []byte(collectionRootDescriptorPrefix + "vlog_backed_col"),
		ValuePtr:  ptr,
		IsPointer: true,
	}}, true); err != nil {
		t.Fatalf("ApplySystemOps(vlog descriptor): %v", err)
	}
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf: %v", err)
	}
	writeLeafGenerationKeys(t, db, "post-seal", 64, 'k')
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	plan, err := db.LeafGenerationPlan(t.Context(), LeafGenerationPlanOptions{Force: true})
	if err != nil {
		t.Fatalf("LeafGenerationPlan: %v", err)
	}
	if len(plan.CandidateGenerationIDs) == 0 {
		t.Fatalf("expected sealed candidate generation, got %+v", plan)
	}

	if _, err := db.LeafGenerationPack(t.Context(), LeafGenerationPackOptions{
		GenerationIDs: []uint64{plan.CandidateGenerationIDs[0]},
		Force:         true,
		Sync:          true,
	}); err != nil {
		t.Fatalf("LeafGenerationPack: %v", err)
	}

	// The value-log-backed descriptor was rewritten inline, so its old value-log
	// segment must no longer be pinned by the newly selected durable slot.
	db.durablePublishMu.Lock()
	selectedSlot := db.durableRoot.slotResources[db.durableRoot.slot]
	db.durablePublishMu.Unlock()
	diag, err := selectedSlot.AcquirePhysicalDiagnostics()
	if err != nil {
		t.Fatalf("AcquirePhysicalDiagnostics: %v", err)
	}
	for _, desc := range diag.Physical() {
		if desc.Generation <= uint64(^uint32(0)) && uint32(desc.Generation) == ptr.FileID {
			_ = diag.CloseWithError()
			t.Fatalf("newly selected durable slot still pins replaced descriptor value-log segment %d", ptr.FileID)
		}
	}
	if err := diag.CloseWithError(); err != nil {
		t.Fatalf("CloseWithError: %v", err)
	}
}

func TestLeafGenerationPackPreservesOrdinaryRawCensusForNextWrite(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)
	db, leafLog, _ := openLeafGenerationPackTestDB(t)

	// Populate gen1 with enough keys to span multiple outer leaves, rotate to
	// seal gen1, and overwrite a subset in gen2 so gen1 has both live and dead
	// leaves and is pack-eligible.
	writeLeafGenerationKeys(t, db, "census/a/", 512, 'a')
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf: %v", err)
	}
	writeLeafGenerationKeys(t, db, "census/a/", 128, 'b')
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	// Confirm the ordinary raw-leaf census is active before packing.
	db.valueLogRefTracker.mu.RLock()
	preRawValid := db.valueLogRefTracker.valid && db.valueLogRefTracker.rawValid
	db.valueLogRefTracker.mu.RUnlock()
	if !preRawValid {
		t.Fatal("expected active ordinary raw-leaf census before LeafGenerationPack")
	}

	plan, err := db.LeafGenerationPlan(t.Context(), LeafGenerationPlanOptions{Force: true})
	if err != nil {
		t.Fatalf("LeafGenerationPlan: %v", err)
	}
	if len(plan.CandidateGenerationIDs) == 0 {
		t.Fatalf("expected sealed candidate generation, got %+v", plan)
	}

	scans := 0
	restoreHook := db.SetScanCandidateExternalReferencesHookForTesting(func() { scans++ })
	defer restoreHook()

	if _, err := db.LeafGenerationPack(t.Context(), LeafGenerationPackOptions{
		GenerationIDs: []uint64{plan.CandidateGenerationIDs[0]},
		Force:         true,
		Sync:          true,
	}); err != nil {
		t.Fatalf("LeafGenerationPack: %v", err)
	}
	if scans != 0 {
		t.Fatalf("expected 0 fallback candidate scans during LeafGenerationPack, got %d", scans)
	}

	db.valueLogRefTracker.mu.RLock()
	postRawValid := db.valueLogRefTracker.valid && db.valueLogRefTracker.rawValid
	db.valueLogRefTracker.mu.RUnlock()
	if !postRawValid {
		t.Fatal("expected ordinary raw-leaf census to remain valid after LeafGenerationPack")
	}

	// Next ordinary destructive overwrite must project via the preserved census
	// with zero fallback candidate reachability scans.
	b := db.NewBatch()
	if err := b.Set([]byte("census/a/0000"), bytes.Repeat([]byte{'z'}, 128)); err != nil {
		_ = b.Close()
		t.Fatalf("Batch.Set: %v", err)
	}
	if err := b.WriteSync(); err != nil {
		_ = b.Close()
		t.Fatalf("Batch.WriteSync: %v", err)
	}
	_ = b.Close()
	if scans != 0 {
		t.Fatalf("expected 0 fallback candidate scans on next ordinary overwrite after pack, got %d", scans)
	}

	// Verify that when optional census preservation hits metadata capacity, the
	// required resource closure still admits and the pack succeeds (falling back
	// to omitting only the optional census).
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf(2): %v", err)
	}
	writeLeafGenerationKeys(t, db, "census/a/", 64, 'c')
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint(2): %v", err)
	}
	plan2, err := db.LeafGenerationPlan(t.Context(), LeafGenerationPlanOptions{Force: true})
	if err != nil {
		t.Fatalf("LeafGenerationPlan(2): %v", err)
	}
	if len(plan2.CandidateGenerationIDs) > 0 {
		// Install a custom budget on the metadata owner that permits the required
		// closure capture while refusing optional census cloning, proving
		// preserveOrdinaryRawCensusAcrossPack swallows capacity refusal cleanly
		// and never blocks a viable pack.
		owner := db.StableResourceIdentityPinRegistry().MetadataOwner()
		budget := &ordinaryCensusCapacityBudget{limit: ^uint64(0), refusal: retainedalloc.ErrCapacity}
		enrollment, err := owner.Enroll(budget)
		if err != nil {
			t.Fatalf("Enroll: %v", err)
		}
		defer enrollment.Close()

		snap := db.AcquireSnapshot()
		next := page.MetaPageBody{
			CommitSeq:        snap.state.CommitSeq + 1,
			UserRootPageID:   snap.state.RootPageID,
			SystemRootPageID: snap.state.SystemRootPageID,
		}
		delta := newValueLogRefDelta()
		delta.outerLeafDependencyReuse = true
		delta.rawExact = true
		delta.rawIndexID = snap.idx.id
		delta.rawInput = snap.state.RootPageID
		delta.rawOutput = snap.state.RootPageID
		budget.configure(owner.Bytes(), retainedalloc.ErrCapacity)
		var cand candidateValueLogRefCountsV1
		cErr := db.preserveOrdinaryRawCensusAcrossPack(snap.idx, next, delta, &cand)
		budget.configure(^uint64(0), retainedalloc.ErrCapacity)
		cand.counts.close()
		cand.rawCounts.close()
		releaseValueLogRefDelta(delta)
		_ = snap.Close()
		if cErr != nil {
			t.Fatalf("preserveOrdinaryRawCensusAcrossPack must swallow capacity errors, got %v", cErr)
		}
		if cand.rawEligible {
			t.Fatal("expected cand.rawEligible=false when metadata budget refused optional census clone")
		}
	}
}

func TestScanCandidateExternalReferencesPreservesMultiRootAndUnregisteredRetry(t *testing.T) {
	t.Run("unregistered_producer_segment_retry", func(t *testing.T) {
		db, _ := openLeafGenerationGCTestDB(t)
		writeLeafGenerationKeys(t, db, "outer", 256, 'u')

		// Create a segment on disk and write a pointer to it, WITHOUT calling RefreshValueLogSet.
		ptr := appendPointersInNewSegment(t, db.dir, 0, 7, 520_000, 1, func(int) []byte {
			return bytes.Repeat([]byte("unregistered-producer|"), 32)
		})[0]

		b := db.NewBatch().(*Batch)
		if err := b.SetPointer([]byte("ptr/unreg"), ptr); err != nil {
			t.Fatalf("SetPointer: %v", err)
		}
		if err := b.WriteSync(); err != nil {
			t.Fatalf("WriteSync: %v", err)
		}
		closeNoErr(t, b)

		// Build a fresh snapshot whose ValueLogSet does NOT yet include ptr.FileID
		// by constructing a filtered copy of the snapshot state.
		snap := db.AcquireSnapshot()
		if snap == nil {
			t.Fatal("AcquireSnapshot returned nil")
		}
		defer closeNoErr(t, snap)

		// Verify via a snapshot with a stripped ValueLogSet that ErrFileNotFound
		// triggers registerValuePointers + rebind + retry and succeeds.
		origSet := snap.state.ValueLogSet
		if origSet != nil {
			if snap.vlogPinned {
				// Keep origSet pinned for the duration of this test so its
				// *valuelog.File entries remain valid while snap temporarily
				// holds the synthetic filtered set, and clear snap.vlogPinned
				// so rebindCandidateValueLogSetWithLimitsV1 does not try to
				// release the synthetic set back to valueLogManager.
				defer func(s *valuelog.Set) {
					if err := db.valueLogManager.Release(s); err != nil {
						t.Errorf("Release origSet: %v", err)
					}
				}(origSet)
				snap.vlogPinned = false
			}
			stateCopy := *snap.state
			filteredFiles := make(map[uint32]*valuelog.File, len(origSet.Files))
			for id, f := range origSet.Files {
				if id != ptr.FileID {
					filteredFiles[id] = f
				}
			}
			emptySet := &valuelog.Set{Files: filteredFiles}
			stateCopy.ValueLogSet = emptySet
			snap.state = &stateCopy
			snap.reader.reconfigure(emptySet, db.leafPageReadCache)
		}

		var scanned candidateValueLogRefCountsV1
		refs, err := db.scanCandidateExternalReferencesWithCountsAndLimitsV1(snap, &scanned, nil)
		if err != nil {
			t.Fatalf("scanCandidateExternalReferencesWithCountsAndLimitsV1 unregistered retry: %v", err)
		}
		defer scanned.counts.close()
		defer scanned.rawCounts.close()

		if _, ok := refs[ptr.FileID]; !ok {
			t.Fatalf("expected unregistered file %d in references %v", ptr.FileID, refs)
		}
		if got := scanned.counts.get(ptr.FileID); got != 1 {
			t.Fatalf("scanned count for file %d = %d want 1", ptr.FileID, got)
		}
	})

	t.Run("multi_root_collection_descriptor_discovery", func(t *testing.T) {
		db, _ := openLeafGenerationGCTestDB(t)
		ptr := appendPointersInNewSegment(t, db.dir, 0, 9, 530_000, 1, func(int) []byte {
			return bytes.Repeat([]byte("collection-root-value|"), 32)
		})[0]
		if err := db.RefreshValueLogSet(); err != nil {
			t.Fatalf("RefreshValueLogSet: %v", err)
		}

		// Allocate a standalone leaf page as a collection root containing ptr.
		idx := db.idx.Load()
		colRootID, err := idx.allocator.Alloc(0)
		if err != nil {
			t.Fatalf("Alloc collection root: %v", err)
		}
		buf, err := idx.pager.GetForWrite(colRootID)
		if err != nil {
			t.Fatalf("GetForWrite: %v", err)
		}
		n := node.NewNode(buf)
		n.SetPageID(colRootID)
		n.SetType(page.PageTypeLeaf)
		if err := n.AddLeafEntry([]byte("col/k"), nil, node.FlagPointer, ptr); err != nil {
			t.Fatalf("AddLeafEntry: %v", err)
		}
		n.UpdateChecksum()

		var rootVal [8]byte
		binary.BigEndian.PutUint64(rootVal[:], colRootID)
		if err := db.ApplySystemOps([]SystemKVOp{
			{Key: []byte(collectionRootDescriptorPrefix + "col1"), Value: rootVal[:]},
		}, true); err != nil {
			t.Fatalf("ApplySystemOps collection descriptor: %v", err)
		}

		snap := db.AcquireSnapshot()
		if snap == nil {
			t.Fatal("AcquireSnapshot returned nil")
		}
		defer closeNoErr(t, snap)

		var scanned candidateValueLogRefCountsV1
		refs, err := db.scanCandidateExternalReferencesWithCountsAndLimitsV1(snap, &scanned, nil)
		if err != nil {
			t.Fatalf("scanCandidateExternalReferencesWithCountsAndLimitsV1 multi-root: %v", err)
		}
		defer scanned.counts.close()
		defer scanned.rawCounts.close()

		if _, ok := refs[ptr.FileID]; !ok {
			t.Fatalf("expected collection-root file %d in references %v", ptr.FileID, refs)
		}
		if got := scanned.counts.get(ptr.FileID); got != 1 {
			t.Fatalf("scanned count for collection file %d = %d want 1", ptr.FileID, got)
		}
		_ = fmt.Sprint(colRootID)
	})
}

func openHybridOuterLeafScanTestDB(t *testing.T) (dir string, baseOpts Options, remoteSegs []RemoteValueLogSegment, remoteLeafCounters []*countingRemoteSegmentReader, remoteLeafIDs map[uint32]struct{}) {
	t.Helper()
	database, leafLog, opts := openLeafLogLaneGCTestDB(t, 64<<10)
	dir = opts.Dir
	baseOpts = opts

	// Write enough keys with value-log pointers to create outer leaves in leaf_vlog
	// plus value payloads in value_vlog.
	ptrs := appendPointersInNewSegment(t, dir, 0, 1, 800_000, 32, func(i int) []byte {
		return []byte(fmt.Sprintf("hybrid-cold-vlog-%03d-%s", i, bytes.Repeat([]byte("c"), 128)))
	})
	if err := database.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}
	b := database.NewBatch().(*Batch)
	for i := 0; i < 96; i++ {
		k := fmt.Sprintf("cold/%04d", i)
		if i < len(ptrs) {
			if err := b.SetPointer([]byte(k), ptrs[i]); err != nil {
				t.Fatalf("SetPointer(%d): %v", i, err)
			}
		} else {
			if err := b.Set([]byte(k), bytes.Repeat([]byte("i"), 48)); err != nil {
				t.Fatalf("Set(%d): %v", i, err)
			}
		}
	}
	if err := errors.Join(b.WriteSync(), b.Close()); err != nil {
		t.Fatalf("WriteSync(seed): %v", err)
	}
	closeLeafLogLaneGCTestDB(t, database, leafLog)

	remotePaths := make(map[string]struct{})
	remoteLeafIDs = make(map[uint32]struct{})
	for _, sub := range []string{"leaf_vlog", "value_vlog"} {
		subDir := filepath.Join(dir, sub)
		entries, err := os.ReadDir(subDir)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			t.Fatalf("ReadDir(%s): %v", subDir, err)
		}
		for _, entry := range entries {
			if entry.IsDir() || filepath.Ext(entry.Name()) != ".log" {
				continue
			}
			fullPath := filepath.Join(subDir, entry.Name())
			raw, err := os.ReadFile(fullPath)
			if err != nil {
				t.Fatalf("ReadFile(%s): %v", fullPath, err)
			}
			if err := os.Remove(fullPath); err != nil {
				t.Fatalf("Remove(%s): %v", fullPath, err)
			}
			relPath := sub + "/" + entry.Name()
			remotePaths[relPath] = struct{}{}
			cr := &countingRemoteSegmentReader{r: bytes.NewReader(raw)}
			if sub == "leaf_vlog" {
				remoteLeafCounters = append(remoteLeafCounters, cr)
			}
			remoteSegs = append(remoteSegs, RemoteValueLogSegment{
				Path:   relPath,
				Size:   int64(len(raw)),
				Reader: cr,
			})
		}
	}
	if len(remoteLeafCounters) == 0 {
		t.Fatal("expected at least one remote leaf_vlog segment")
	}
	metaPath := filepath.Join(dir, valueLogRefCountsFileName)
	if err := os.Remove(metaPath); err != nil && !os.IsNotExist(err) {
		t.Fatalf("remove %s: %v", valueLogRefCountsFileName, err)
	}
	if err := RebindDurableRootSnapshotLayoutWithRemotePathsV1(context.Background(), dir, "", remotePaths); err != nil {
		t.Fatalf("RebindDurableRootSnapshotLayoutWithRemotePathsV1: %v", err)
	}
	return dir, baseOpts, remoteSegs, remoteLeafCounters, remoteLeafIDs
}

func TestMaintenanceReachabilityScan_SkipRemoteOuterLeavesAllowlistGuard(t *testing.T) {
	_, baseOpts, remoteSegs, remoteLeafCounters, _ := openHybridOuterLeafScanTestDB(t)
	openOpts := baseOpts
	openOpts.ValueLog.RemoteSegments = remoteSegs
	openOpts.ValueLog.AllowHybridRemoteReadWrite = true
	d, err := Open(openOpts)
	if err != nil {
		t.Fatalf("Open(hybrid): %v", err)
	}
	defer closeNoErr(t, d)

	snap := d.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	defer closeNoErr(t, snap)

	initFilter := d.recoveredRemoteDurableClosure.filter.Load()
	if !d.recoveredRemoteDurableClosure.valid || len(d.recoveredRemoteDurableClosure.outerFiles) == 0 || initFilter == nil || len(initFilter.outerLeaves) == 0 {
		t.Fatalf("expected valid recoveredRemoteDurableClosure on pure-remote hybrid DB, got valid=%v filter=%+v", d.recoveredRemoteDurableClosure.valid, initFilter)
	}
	skipFilter, _, ok := d.verifiedRemoteOuterLeafClosureForScan(snap)
	if !ok || skipFilter == nil {
		t.Fatalf("expected verifiedRemoteOuterLeafClosureForScan ok=true, got ok=%v filter=%+v", ok, skipFilter)
	}

	disallowed := []struct {
		name string
		opts maintenanceReachabilityScanOptions
	}{
		{
			name: "ValueLogRefCounts",
			opts: maintenanceReachabilityScanOptions{
				Collectors:                    maintenanceReachabilityValueLogRefCounts,
				SkipVerifiedRemoteOuterLeaves: skipFilter,
			},
		},
		{
			name: "ValueLogLiveBytes",
			opts: maintenanceReachabilityScanOptions{
				Collectors:                    maintenanceReachabilityValueLogLiveBytes,
				SkipVerifiedRemoteOuterLeaves: skipFilter,
			},
		},
		{
			name: "LeafGenerationTotals",
			opts: maintenanceReachabilityScanOptions{
				Collectors:                    maintenanceReachabilityLeafGenerationTotals,
				SkipVerifiedRemoteOuterLeaves: skipFilter,
			},
		},
		{
			name: "LeafFileIDs",
			opts: maintenanceReachabilityScanOptions{
				Collectors:                    maintenanceReachabilityLeafFileIDs,
				SkipVerifiedRemoteOuterLeaves: skipFilter,
			},
		},
		{
			name: "CombinedValueLogSegmentsAndRefCounts",
			opts: maintenanceReachabilityScanOptions{
				Collectors:                    maintenanceReachabilityValueLogSegments | maintenanceReachabilityValueLogRefCounts,
				SkipVerifiedRemoteOuterLeaves: skipFilter,
			},
		},
		{
			name: "ZeroCollectors",
			opts: maintenanceReachabilityScanOptions{
				Collectors:                    0,
				SkipVerifiedRemoteOuterLeaves: skipFilter,
			},
		},
		{
			name: "WithCountMetadata",
			opts: maintenanceReachabilityScanOptions{
				Collectors:                    maintenanceReachabilityValueLogSegments,
				CountMetadata:                 d.valueLogIdentityPins.MetadataOwner(),
				SkipVerifiedRemoteOuterLeaves: skipFilter,
			},
		},
		{
			name: "WithCollectGroupedFrameCounts",
			opts: maintenanceReachabilityScanOptions{
				Collectors:                    maintenanceReachabilityValueLogSegments,
				CollectGroupedFrameCounts:     true,
				SkipVerifiedRemoteOuterLeaves: skipFilter,
			},
		},
	}

	for _, tc := range disallowed {
		t.Run("Reject_"+tc.name, func(t *testing.T) {
			if _, err := d.maintenanceReachabilityScan(context.Background(), snap, tc.opts); err == nil {
				t.Fatalf("expected SkipVerifiedRemoteOuterLeaves error for %s, got nil", tc.name)
			}
		})
	}

	// Allowed combination must succeed in both streamDirect and memoized paths
	// with 0 remote outer-leaf reads.
	for _, disableStreamDirect := range []bool{false, true} {
		mode := "streamDirect"
		if disableStreamDirect {
			mode = "memoized"
		}
		t.Run("Allow_"+mode, func(t *testing.T) {
			for _, c := range remoteLeafCounters {
				c.reads.Store(0)
			}
			res, err := d.maintenanceReachabilityScan(context.Background(), snap, maintenanceReachabilityScanOptions{
				Collectors:                    maintenanceReachabilityValueLogSegments,
				SkipVerifiedRemoteOuterLeaves: skipFilter,
				disableStreamDirect:           disableStreamDirect,
			})
			if err != nil {
				t.Fatalf("maintenanceReachabilityScan(%s): %v", mode, err)
			}
			res.countRecords.close()
			if !res.skippedVerifiedRemoteOuterLeaves {
				t.Fatalf("%s: expected skippedVerifiedRemoteOuterLeaves=true", mode)
			}
			for i, c := range remoteLeafCounters {
				if got := c.reads.Load(); got != 0 {
					t.Fatalf("%s: remote leaf reader[%d] saw %d reads, want 0", mode, i, got)
				}
			}
		})
	}
}

func TestMaintenanceReachabilityScan_SkipRemoteOuterLeavesFailClosedOnMissingAndZombie(t *testing.T) {
	_, baseOpts, remoteSegs, remoteLeafCounters, _ := openHybridOuterLeafScanTestDB(t)
	openOpts := baseOpts
	openOpts.ValueLog.RemoteSegments = remoteSegs
	openOpts.ValueLog.AllowHybridRemoteReadWrite = true
	d, err := Open(openOpts)
	if err != nil {
		t.Fatalf("Open(hybrid): %v", err)
	}
	defer closeNoErr(t, d)
	skipFilter := d.recoveredRemoteDurableClosure.filter.Load()
	if !d.recoveredRemoteDurableClosure.valid || skipFilter == nil || len(skipFilter.outerLeaves) == 0 {
		t.Fatalf("expected non-empty verified remote leaf closure, got valid=%v filter=%+v", d.recoveredRemoteDurableClosure.valid, skipFilter)
	}

	runSub := func(t *testing.T, disableStreamDirect bool) {
		t.Run("NilValueLogSet", func(t *testing.T) {
			snap := d.AcquireSnapshot()
			if snap == nil {
				t.Fatal("AcquireSnapshot returned nil")
			}
			defer closeNoErr(t, snap)
			origState := *snap.state
			origState.ValueLogSet = nil
			snapView := &Snapshot{
				snapshotBody: &snapshotBody{
					db:     snap.db,
					idx:    snap.idx,
					state:  &origState,
					reader: newValueReader(nil),
				},
			}
			if _, err := d.maintenanceReachabilityScan(context.Background(), snapView, maintenanceReachabilityScanOptions{
				Collectors:                    maintenanceReachabilityValueLogSegments,
				SkipVerifiedRemoteOuterLeaves: skipFilter,
				disableStreamDirect:           disableStreamDirect,
			}); err == nil {
				t.Fatal("expected fail-closed error with nil ValueLogSet, got nil")
			}
		})

		t.Run("UnregisteredRemoteSegment", func(t *testing.T) {
			snap := d.AcquireSnapshot()
			if snap == nil {
				t.Fatal("AcquireSnapshot returned nil")
			}
			defer closeNoErr(t, snap)
			emptySet := &valuelog.Set{Files: map[uint32]*valuelog.File{}}
			origState := *snap.state
			origState.ValueLogSet = emptySet
			snapView := &Snapshot{
				snapshotBody: &snapshotBody{
					db:     snap.db,
					idx:    snap.idx,
					state:  &origState,
					reader: newValueReader(emptySet),
				},
			}
			if _, err := d.maintenanceReachabilityScan(context.Background(), snapView, maintenanceReachabilityScanOptions{
				Collectors:                    maintenanceReachabilityValueLogSegments,
				SkipVerifiedRemoteOuterLeaves: skipFilter,
				disableStreamDirect:           disableStreamDirect,
			}); !errors.Is(err, valuelog.ErrFileNotFound) {
				t.Fatalf("expected ErrFileNotFound for unregistered remote leaf segment, got %v", err)
			}
		})

		t.Run("UnverifiedRemoteLeafNotSkipped", func(t *testing.T) {
			snap := d.AcquireSnapshot()
			if snap == nil {
				t.Fatal("AcquireSnapshot returned nil")
			}
			defer closeNoErr(t, snap)
			for _, c := range remoteLeafCounters {
				c.reads.Store(0)
			}
			// Supply a non-nil filter whose outerFiles does NOT include the actual
			// remote leaf segment; the unverified remote leaf must be read.
			otherOnly := &verifiedRemoteOuterLeafFilter{
				outerFiles: map[uint32]*valuelog.File{page.ValueLogFileID(999_999): &valuelog.File{}},
			}
			res, err := d.maintenanceReachabilityScan(context.Background(), snap, maintenanceReachabilityScanOptions{
				Collectors:                    maintenanceReachabilityValueLogSegments,
				SkipVerifiedRemoteOuterLeaves: otherOnly,
				disableStreamDirect:           disableStreamDirect,
			})
			res.countRecords.close()
			if err != nil {
				t.Fatalf("maintenanceReachabilityScan(unverified leaf): %v", err)
			}
			if res.skippedVerifiedRemoteOuterLeaves {
				t.Fatal("expected skippedVerifiedRemoteOuterLeaves=false when remote leaf is not in skip filter")
			}
			var totalReads int64
			for _, c := range remoteLeafCounters {
				totalReads += c.reads.Load()
			}
			if totalReads == 0 {
				t.Fatal("expected unverified remote leaf segment to be read, got 0 reads")
			}
		})

		t.Run("ZombieRemoteSegmentNotSkipped", func(t *testing.T) {
			snap := d.AcquireSnapshot()
			if snap == nil {
				t.Fatal("AcquireSnapshot returned nil")
			}
			defer closeNoErr(t, snap)
			for _, c := range remoteLeafCounters {
				c.reads.Store(0)
			}
			// Mark every remote leaf_vlog segment as zombie on this snapshot set;
			// SkipVerifiedRemoteOuterLeaves must NOT skip zombie remote segments.
			var zombied []*valuelog.File
			for id, f := range snap.state.ValueLogSet.Files {
				if f != nil && f.IsRemote() && d.isLeafLogValueFileID(id) {
					f.IsZombie.Store(true)
					zombied = append(zombied, f)
				}
			}
			if len(zombied) == 0 {
				t.Fatal("expected at least one remote leaf_vlog file in ValueLogSet")
			}
			defer func() {
				for _, f := range zombied {
					f.IsZombie.Store(false)
				}
			}()
			res, err := d.maintenanceReachabilityScan(context.Background(), snap, maintenanceReachabilityScanOptions{
				Collectors:                    maintenanceReachabilityValueLogSegments,
				SkipVerifiedRemoteOuterLeaves: skipFilter,
				disableStreamDirect:           disableStreamDirect,
			})
			res.countRecords.close()
			var totalReads int64
			for _, c := range remoteLeafCounters {
				totalReads += c.reads.Load()
			}
			if err == nil && totalReads == 0 {
				t.Fatal("expected zombie remote leaf segment to be read or fail closed, not silently skipped")
			}
		})
	}

	t.Run("StreamDirect", func(t *testing.T) { runSub(t, false) })
	t.Run("Memoized", func(t *testing.T) { runSub(t, true) })
}

func TestScanCandidateExternalReferences_HybridSkipsRemoteOuterLeavesPreservesLocalAndInvalidTracker(t *testing.T) {
	dir, baseOpts, remoteSegs, remoteLeafCounters, _ := openHybridOuterLeafScanTestDB(t)
	openOpts := baseOpts
	openOpts.ValueLog.RemoteSegments = remoteSegs
	openOpts.ValueLog.AllowHybridRemoteReadWrite = true
	d, err := Open(openOpts)
	if err != nil {
		t.Fatalf("Open(hybrid): %v", err)
	}
	defer closeNoErr(t, d)

	// Attach a local leaf page log writer (with MinLeafSeq floored above
	// mounted remote leaf_vlog segments) so local hot writes create a local
	// leaf_vlog segment pointing to a local value_vlog segment while cold outer
	// leaves remain in remote leaf_vlog.
	leafLog, err := NewStandaloneLeafPageLog(dir, StandaloneLeafPageLogOptions{
		MaxSegmentBytes: 64 << 10,
		Compression:     ValueLogCompressionOff,
		MinLeafSeq:      d.RemoteValueLogMaxSeqByLane()[valuelog.ReservedLeafLogLaneID],
	})
	if err != nil {
		t.Fatalf("NewStandaloneLeafPageLog: %v", err)
	}
	defer func() {
		if err := leafLog.Close(); err != nil {
			t.Errorf("close leafLog: %v", err)
		}
	}()
	d.SetLeafPageLog(leafLog)

	localPtrs := appendPointersInNewSegment(t, dir, 0, 50, 900_000, 4, func(i int) []byte {
		return []byte(fmt.Sprintf("hybrid-local-vlog-%03d-%s", i, bytes.Repeat([]byte("l"), 128)))
	})
	localValueFileID := localPtrs[0].FileID
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet(local): %v", err)
	}
	b := d.NewBatch().(*Batch)
	for i, ptr := range localPtrs {
		if err := b.SetPointer([]byte(fmt.Sprintf("zzz-local/%04d", i)), ptr); err != nil {
			t.Fatalf("SetPointer(local %d): %v", i, err)
		}
	}
	if err := errors.Join(b.WriteSync(), b.Close()); err != nil {
		t.Fatalf("WriteSync(local): %v", err)
	}

	// Verify tracker stayed !valid across the hybrid open and write.
	d.valueLogRefTracker.mu.RLock()
	trackerValidBefore := d.valueLogRefTracker.valid
	d.valueLogRefTracker.mu.RUnlock()
	if trackerValidBefore {
		t.Fatal("expected valueLogRefTracker to remain !valid on hybrid DB before explicit GC scan")
	}

	// Identify local leaf_vlog file IDs present in ValueLogSet.
	snap := d.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	defer closeNoErr(t, snap)
	var localLeafFileIDs []uint32
	for id, f := range snap.state.ValueLogSet.Files {
		if f != nil && !f.IsRemote() && d.isLeafLogValueFileID(id) {
			localLeafFileIDs = append(localLeafFileIDs, id)
		}
	}
	if len(localLeafFileIDs) == 0 {
		t.Fatal("expected at least one local leaf_vlog segment after local hot write")
	}

	// 1. Exercise scanCandidateExternalReferencesWithCountsAndLimitsV1.
	for _, c := range remoteLeafCounters {
		c.reads.Store(0)
	}
	var scanned candidateValueLogRefCountsV1
	refs, err := d.scanCandidateExternalReferencesWithCountsAndLimitsV1(snap, &scanned, nil)
	if err != nil {
		t.Fatalf("scanCandidateExternalReferencesWithCountsAndLimitsV1: %v", err)
	}
	for i, c := range remoteLeafCounters {
		if got := c.reads.Load(); got != 0 {
			t.Fatalf("WithCountsAndLimits: remote leaf reader[%d] saw %d reads, want 0", i, got)
		}
	}
	if _, ok := refs[localValueFileID]; !ok {
		t.Fatalf("WithCountsAndLimits: missing local value_vlog file %d in refs %v", localValueFileID, refs)
	}
	for _, lid := range localLeafFileIDs {
		if _, ok := refs[lid]; !ok {
			t.Fatalf("WithCountsAndLimits: missing local leaf_vlog file %d in refs %v", lid, refs)
		}
	}
	for _, vid := range d.recoveredRemoteDurableClosure.valueLogIDs {
		if _, ok := refs[vid]; !ok {
			t.Fatalf("WithCountsAndLimits: missing verified remote value_vlog file %d in refs %v", vid, refs)
		}
	}
	// *scanned must remain zero-valued so finalizeQueuedRootPublicationV1 leaves
	// install.vlogRefCounts == nil and never poisons valueLogRefTracker.
	if scanned.counts.metadata != nil || scanned.idx != nil || scanned.commitSeq != 0 {
		t.Fatalf("WithCountsAndLimits populated scanned=%+v on skipped remote scan, want zero-valued", scanned)
	}
	d.valueLogRefTracker.mu.RLock()
	trackerValidAfter := d.valueLogRefTracker.valid
	d.valueLogRefTracker.mu.RUnlock()
	if trackerValidAfter {
		t.Fatal("expected valueLogRefTracker to remain !valid after skipped remote candidate scan")
	}

	// 2. Exercise scanCandidateExternalReferencesWithPreflightV1.
	for _, c := range remoteLeafCounters {
		c.reads.Store(0)
	}
	preflight, err := d.scanCandidateOuterLeafReferencesOnlyV1(context.Background(), snap)
	if err != nil {
		t.Fatalf("scanCandidateOuterLeafReferencesOnlyV1: %v", err)
	}
	preflightRefs, err := d.scanCandidateExternalReferencesWithPreflightV1(context.Background(), snap, preflight)
	if err != nil {
		t.Fatalf("scanCandidateExternalReferencesWithPreflightV1: %v", err)
	}
	for i, c := range remoteLeafCounters {
		if got := c.reads.Load(); got != 0 {
			t.Fatalf("WithPreflight: remote leaf reader[%d] saw %d reads, want 0", i, got)
		}
	}
	if _, ok := preflightRefs[localValueFileID]; !ok {
		t.Fatalf("WithPreflight: missing local value_vlog file %d in refs %v", localValueFileID, preflightRefs)
	}
	for _, lid := range localLeafFileIDs {
		if _, ok := preflightRefs[lid]; !ok {
			t.Fatalf("WithPreflight: missing local leaf_vlog file %d in refs %v", lid, preflightRefs)
		}
	}
	for _, vid := range d.recoveredRemoteDurableClosure.valueLogIDs {
		if _, ok := preflightRefs[vid]; !ok {
			t.Fatalf("WithPreflight: missing verified remote value_vlog file %d in refs %v", vid, preflightRefs)
		}
	}
}

func TestScanCandidateExternalReferences_HybridMixedPlacementRemoteLeafLocalValueLog(t *testing.T) {
	database, leafLog, opts := openLeafLogLaneGCTestDB(t, 64<<10)
	dir := opts.Dir

	// Seed keys whose outer leaves live in leaf_vlog and whose sole value
	// references target a value_vlog segment that will remain LOCAL on disk.
	ptrs := appendPointersInNewSegment(t, dir, 0, 1, 820_000, 16, func(i int) []byte {
		return []byte(fmt.Sprintf("mixed-local-vlog-%03d-%s", i, bytes.Repeat([]byte("m"), 128)))
	})
	localValueFileID := ptrs[0].FileID
	if err := database.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}
	b := database.NewBatch().(*Batch)
	for i, ptr := range ptrs {
		if err := b.SetPointer([]byte(fmt.Sprintf("cold-mixed/%04d", i)), ptr); err != nil {
			t.Fatalf("SetPointer(%d): %v", i, err)
		}
	}
	if err := errors.Join(b.WriteSync(), b.Close()); err != nil {
		t.Fatalf("WriteSync(seed): %v", err)
	}
	closeLeafLogLaneGCTestDB(t, database, leafLog)

	// Move ONLY leaf_vlog segments to remote backing; keep value_vlog local.
	leafDir := filepath.Join(dir, "leaf_vlog")
	entries, err := os.ReadDir(leafDir)
	if err != nil {
		t.Fatalf("ReadDir(leaf_vlog): %v", err)
	}
	var remoteSegs []RemoteValueLogSegment
	var remoteLeafCounters []*countingRemoteSegmentReader
	remotePaths := make(map[string]struct{})
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".log" {
			continue
		}
		fullPath := filepath.Join(leafDir, entry.Name())
		raw, err := os.ReadFile(fullPath)
		if err != nil {
			t.Fatalf("ReadFile(%s): %v", fullPath, err)
		}
		if err := os.Remove(fullPath); err != nil {
			t.Fatalf("Remove(%s): %v", fullPath, err)
		}
		relPath := "leaf_vlog/" + entry.Name()
		remotePaths[relPath] = struct{}{}
		cr := &countingRemoteSegmentReader{r: bytes.NewReader(raw)}
		remoteLeafCounters = append(remoteLeafCounters, cr)
		remoteSegs = append(remoteSegs, RemoteValueLogSegment{
			Path:   relPath,
			Size:   int64(len(raw)),
			Reader: cr,
		})
	}
	if len(remoteSegs) == 0 {
		t.Fatal("expected at least one remote leaf_vlog segment")
	}
	metaPath := filepath.Join(dir, valueLogRefCountsFileName)
	if err := os.Remove(metaPath); err != nil && !os.IsNotExist(err) {
		t.Fatalf("remove %s: %v", valueLogRefCountsFileName, err)
	}
	if err := RebindDurableRootSnapshotLayoutWithRemotePathsV1(context.Background(), dir, "", remotePaths); err != nil {
		t.Fatalf("RebindDurableRootSnapshotLayoutWithRemotePathsV1: %v", err)
	}

	openOpts := opts
	openOpts.ValueLog.RemoteSegments = remoteSegs
	openOpts.ValueLog.AllowHybridRemoteReadWrite = true
	d, err := Open(openOpts)
	if err != nil {
		t.Fatalf("Open(mixed hybrid): %v", err)
	}
	defer closeNoErr(t, d)

	// Because the recovered durable root contains a LOCAL ResourceValueLog,
	// recoveredRemoteDurableClosure MUST stay invalid (fail-closed).
	if d.recoveredRemoteDurableClosure.valid {
		t.Fatalf("expected recoveredRemoteDurableClosure.valid=false under mixed placement, got valid=%v valueLogIDs=%v", d.recoveredRemoteDurableClosure.valid, d.recoveredRemoteDurableClosure.valueLogIDs)
	}

	snap := d.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	defer closeNoErr(t, snap)

	// 1. scanCandidateExternalReferencesWithCountsAndLimitsV1 must read the remote
	// leaf and discover the local value_vlog segment.
	for _, c := range remoteLeafCounters {
		c.reads.Store(0)
	}
	var scanned candidateValueLogRefCountsV1
	refs, err := d.scanCandidateExternalReferencesWithCountsAndLimitsV1(snap, &scanned, nil)
	if err != nil {
		t.Fatalf("WithCountsAndLimits(mixed): %v", err)
	}
	defer scanned.counts.close()
	defer scanned.rawCounts.close()
	if _, ok := refs[localValueFileID]; !ok {
		t.Fatalf("WithCountsAndLimits(mixed): local value_vlog %d omitted from refs %v", localValueFileID, refs)
	}

	// 2. scanCandidateExternalReferencesWithPreflightV1 must also read the remote
	// leaf and discover the local value_vlog segment.
	for _, c := range remoteLeafCounters {
		c.reads.Store(0)
	}
	preflight, err := d.scanCandidateOuterLeafReferencesOnlyV1(context.Background(), snap)
	if err != nil {
		t.Fatalf("scanCandidateOuterLeafReferencesOnlyV1(mixed): %v", err)
	}
	preflightRefs, err := d.scanCandidateExternalReferencesWithPreflightV1(context.Background(), snap, preflight)
	if err != nil {
		t.Fatalf("WithPreflight(mixed): %v", err)
	}
	if _, ok := preflightRefs[localValueFileID]; !ok {
		t.Fatalf("WithPreflight(mixed): local value_vlog %d omitted from refs %v", localValueFileID, preflightRefs)
	}

	// 3. A live write + durable publication must capture the local value_vlog
	// segment in the selected durable slot's StableResourceSet.
	localLeafLog, err := NewStandaloneLeafPageLog(dir, StandaloneLeafPageLogOptions{
		MaxSegmentBytes: 64 << 10,
		Compression:     ValueLogCompressionOff,
		MinLeafSeq:      d.RemoteValueLogMaxSeqByLane()[valuelog.ReservedLeafLogLaneID],
	})
	if err != nil {
		t.Fatalf("NewStandaloneLeafPageLog(mixed): %v", err)
	}
	defer func() {
		if err := localLeafLog.Close(); err != nil {
			t.Errorf("close localLeafLog: %v", err)
		}
	}()
	d.SetLeafPageLog(localLeafLog)

	if err := d.SetSync([]byte("zzz-inline"), []byte("ok")); err != nil {
		t.Fatalf("SetSync(mixed): %v", err)
	}
	d.durablePublishMu.Lock()
	selectedSlot := d.durableRoot.slotResources[d.durableRoot.slot]
	d.durablePublishMu.Unlock()
	if selectedSlot == nil {
		t.Fatal("expected non-nil durable root slot resources after mixed hybrid write")
	}
	diag, err := selectedSlot.AcquirePhysicalDiagnostics()
	if err != nil {
		t.Fatalf("AcquirePhysicalDiagnostics(mixed): %v", err)
	}
	foundLocalValueLog := false
	for _, desc := range diag.Physical() {
		if desc.Kind == rootpublication.ResourceValueLog && desc.Generation == uint64(localValueFileID) {
			foundLocalValueLog = true
			break
		}
	}
	if err := diag.CloseWithError(); err != nil {
		t.Fatalf("CloseWithError(mixed): %v", err)
	}
	if !foundLocalValueLog {
		t.Fatalf("mixed hybrid durable publication omitted local value_vlog %d from StableResourceSet", localValueFileID)
	}
}

func TestScanCandidateExternalReferences_HybridMissingOrZombieNestedValueLogFailsClosed(t *testing.T) {
	t.Run("MissingRemoteNestedValueLog", func(t *testing.T) {
		dir, baseOpts, remoteSegs, remoteLeafCounters, _ := openHybridOuterLeafScanTestDB(t)
		openOpts := baseOpts
		openOpts.ValueLog.RemoteSegments = remoteSegs
		openOpts.ValueLog.AllowHybridRemoteReadWrite = true
		d, err := Open(openOpts)
		if err != nil {
			t.Fatalf("Open(hybrid): %v", err)
		}
		defer closeNoErr(t, d)

		if !d.recoveredRemoteDurableClosure.valid || len(d.recoveredRemoteDurableClosure.valueLogIDs) == 0 {
			t.Fatalf("expected valid closure with remote value_vlog IDs, got valid=%v valueLogIDs=%v", d.recoveredRemoteDurableClosure.valid, d.recoveredRemoteDurableClosure.valueLogIDs)
		}

		// Swap in a ValueLogManager containing ONLY the remote leaf_vlog
		// segments (omitting the nested remote value_vlog segment) so both
		// candidate scan paths observe a missing transitive value_vlog segment.
		missingVM, err := valuelog.NewManager(ValueLogDirPath(dir))
		if err != nil {
			t.Fatalf("valuelog.NewManager: %v", err)
		}
		var leafOnlySegs []RemoteValueLogSegment
		for _, seg := range remoteSegs {
			if filepath.Dir(seg.Path) == "leaf_vlog" {
				leafOnlySegs = append(leafOnlySegs, seg)
			}
		}
		if err := registerRemoteValueLogSegments(missingVM, dir, leafOnlySegs); err != nil {
			_ = missingVM.Close()
			t.Fatalf("registerRemoteValueLogSegments(leaf-only): %v", err)
		}
		origVM := d.valueLogManager
		d.valueLogManager = missingVM
		defer func() {
			d.valueLogManager = origVM
			_ = missingVM.Close()
		}()

		snap := d.AcquireSnapshot()
		if snap == nil {
			t.Fatal("AcquireSnapshot returned nil")
		}
		defer closeNoErr(t, snap)

		// Both scan paths must NOT skip the remote leaf and must fail closed.
		for _, c := range remoteLeafCounters {
			c.reads.Store(0)
		}
		var scanned candidateValueLogRefCountsV1
		if _, err := d.scanCandidateExternalReferencesWithCountsAndLimitsV1(snap, &scanned, nil); err == nil {
			scanned.counts.close()
			scanned.rawCounts.close()
			t.Fatal("WithCountsAndLimits: expected fail-closed error when nested remote value_vlog is missing")
		} else if !errors.Is(err, valuelog.ErrFileNotFound) && !errors.Is(err, rootpublication.ErrUnresolvedResource) {
			t.Fatalf("WithCountsAndLimits: got err=%v, want ErrFileNotFound or ErrUnresolvedResource", err)
		}
		var countsReads int64
		for _, c := range remoteLeafCounters {
			countsReads += c.reads.Load()
		}
		if countsReads == 0 {
			t.Fatal("WithCountsAndLimits: expected remote leaf to be read instead of skipped when nested value_vlog is missing")
		}

		for _, c := range remoteLeafCounters {
			c.reads.Store(0)
		}
		preflight, err := d.scanCandidateOuterLeafReferencesOnlyV1(context.Background(), snap)
		if err != nil {
			t.Fatalf("scanCandidateOuterLeafReferencesOnlyV1: %v", err)
		}
		if _, err := d.scanCandidateExternalReferencesWithPreflightV1(context.Background(), snap, preflight); !errors.Is(err, rootpublication.ErrUnresolvedResource) {
			t.Fatalf("WithPreflight: got err=%v, want ErrUnresolvedResource", err)
		}
		var preflightReads int64
		for _, c := range remoteLeafCounters {
			preflightReads += c.reads.Load()
		}
		if preflightReads == 0 {
			t.Fatal("WithPreflight: expected remote leaf to be read instead of skipped when nested value_vlog is missing")
		}
	})

	t.Run("ZombieRemoteNestedValueLog", func(t *testing.T) {
		_, baseOpts, remoteSegs, remoteLeafCounters, _ := openHybridOuterLeafScanTestDB(t)
		openOpts := baseOpts
		openOpts.ValueLog.RemoteSegments = remoteSegs
		openOpts.ValueLog.AllowHybridRemoteReadWrite = true
		d, err := Open(openOpts)
		if err != nil {
			t.Fatalf("Open(hybrid): %v", err)
		}
		defer closeNoErr(t, d)

		if !d.recoveredRemoteDurableClosure.valid || len(d.recoveredRemoteDurableClosure.valueLogIDs) == 0 {
			t.Fatalf("expected valid closure with remote value_vlog IDs, got valid=%v valueLogIDs=%v", d.recoveredRemoteDurableClosure.valid, d.recoveredRemoteDurableClosure.valueLogIDs)
		}
		nestedValueID := d.recoveredRemoteDurableClosure.valueLogIDs[0]
		set := d.valueLogManager.CurrentSetNoRefresh()
		if set == nil {
			t.Fatal("CurrentSetNoRefresh returned nil")
		}
		nestedFile := set.Files[nestedValueID]
		if nestedFile == nil {
			_ = d.valueLogManager.Release(set)
			t.Fatalf("missing remote value_vlog file %d in set", nestedValueID)
		}
		nestedFile.IsZombie.Store(true)
		defer func() {
			nestedFile.IsZombie.Store(false)
			_ = d.valueLogManager.Release(set)
		}()

		snap := d.AcquireSnapshot()
		if snap == nil {
			t.Fatal("AcquireSnapshot returned nil")
		}
		defer closeNoErr(t, snap)

		if _, _, ok := d.verifiedRemoteOuterLeafClosureForScan(snap); ok {
			t.Fatal("expected verifiedRemoteOuterLeafClosureForScan to fail closed when nested remote value_vlog is zombie")
		}

		// WithCountsAndLimits must read the remote leaf and fail closed on the
		// zombie value_vlog segment (never skipping the remote leaf).
		for _, c := range remoteLeafCounters {
			c.reads.Store(0)
		}
		var scanned candidateValueLogRefCountsV1
		if _, err := d.scanCandidateExternalReferencesWithCountsAndLimitsV1(snap, &scanned, nil); err == nil {
			scanned.counts.close()
			scanned.rawCounts.close()
			t.Fatal("WithCountsAndLimits(zombie nested value_vlog): expected fail-closed error, got nil")
		} else if !errors.Is(err, valuelog.ErrFileNotFound) && !errors.Is(err, rootpublication.ErrUnresolvedResource) {
			t.Fatalf("WithCountsAndLimits(zombie nested value_vlog): got err=%v, want ErrFileNotFound or ErrUnresolvedResource", err)
		}
		var countsReads int64
		for _, c := range remoteLeafCounters {
			countsReads += c.reads.Load()
		}
		if countsReads == 0 {
			t.Fatal("WithCountsAndLimits(zombie nested value_vlog): expected remote leaf to be read instead of skipped")
		}

		// WithPreflight must also not skip the remote leaf and must fail closed
		// when the zombie nested value_vlog segment is discovered.
		for _, c := range remoteLeafCounters {
			c.reads.Store(0)
		}
		preflight, err := d.scanCandidateOuterLeafReferencesOnlyV1(context.Background(), snap)
		if err != nil {
			t.Fatalf("scanCandidateOuterLeafReferencesOnlyV1: %v", err)
		}
		if _, err := d.scanCandidateExternalReferencesWithPreflightV1(context.Background(), snap, preflight); err == nil {
			t.Fatal("WithPreflight(zombie nested value_vlog): expected fail-closed error, got nil")
		} else if !errors.Is(err, valuelog.ErrFileNotFound) && !errors.Is(err, rootpublication.ErrUnresolvedResource) {
			t.Fatalf("WithPreflight(zombie nested value_vlog): got err=%v, want ErrFileNotFound or ErrUnresolvedResource", err)
		}
		var totalReads int64
		for _, c := range remoteLeafCounters {
			totalReads += c.reads.Load()
		}
		if totalReads == 0 {
			t.Fatal("WithPreflight(zombie nested value_vlog): expected remote leaf to be read instead of skipped")
		}
	})
}

func TestMaintenanceReachabilityScan_SkipVerifiedRemoteOuterLeavesExactRecordAndFileIdentity(t *testing.T) {
	_, baseOpts, remoteSegs, remoteLeafCounters, _ := openHybridOuterLeafScanTestDB(t)
	openOpts := baseOpts
	openOpts.ValueLog.RemoteSegments = remoteSegs
	openOpts.ValueLog.AllowHybridRemoteReadWrite = true
	d, err := Open(openOpts)
	if err != nil {
		t.Fatalf("Open(hybrid): %v", err)
	}
	defer closeNoErr(t, d)

	snap := d.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	defer closeNoErr(t, snap)

	filter, _, ok := d.verifiedRemoteOuterLeafClosureForScan(snap)
	if !ok || filter == nil || len(filter.outerLeaves) == 0 {
		t.Fatalf("expected valid verifiedRemoteOuterLeafFilter, got ok=%v filter=%+v", ok, filter)
	}

	// Pick one verified LeafLogPtr from the recovered closure.
	var validKey remoteVerifiedLeafPtr
	for k := range filter.outerLeaves {
		validKey = k
		break
	}
	validPtr := page.LeafLogPtr{
		FileID:           validKey.fileID,
		Offset:           validKey.offset,
		RecordLengthHint: validKey.recordLengthHint,
		SubIndex:         validKey.subIndex,
	}
	if !filter.matches(snap.state.ValueLogSet, validPtr) {
		t.Fatalf("expected exact recovered ptr %+v to match filter", validPtr)
	}
	// Flipping only LeafLogPtrFlagKnownNoValuePtrs preserves physical record match.
	if !filter.matches(snap.state.ValueLogSet, validPtr.WithKnownNoValuePtrs(true)) {
		t.Fatalf("expected ptr with LeafLogPtrFlagKnownNoValuePtrs to still match record identity")
	}

	// 1. Corrupt offset, subindex, high SubIndex bits, and recordLengthHint in
	// an allowlisted remote segment must NEVER match the skip filter.
	mutated := []struct {
		name string
		ptr  page.LeafLogPtr
	}{
		{"ZeroOffset", page.LeafLogPtr{FileID: validPtr.FileID, Offset: 0, RecordLengthHint: validPtr.RecordLengthHint, SubIndex: validPtr.SubIndex}},
		{"ShiftedOffset", page.LeafLogPtr{FileID: validPtr.FileID, Offset: validPtr.Offset + 16, RecordLengthHint: validPtr.RecordLengthHint, SubIndex: validPtr.SubIndex}},
		{"DifferentSubIndex", page.LeafLogPtr{FileID: validPtr.FileID, Offset: validPtr.Offset, RecordLengthHint: validPtr.RecordLengthHint, SubIndex: validPtr.SubIndex + 1}},
		{"CorruptHighSubIndexBit", page.LeafLogPtr{FileID: validPtr.FileID, Offset: validPtr.Offset, RecordLengthHint: validPtr.RecordLengthHint, SubIndex: validPtr.SubIndex | 0x8000}},
		{"DifferentRecordLengthHint", page.LeafLogPtr{FileID: validPtr.FileID, Offset: validPtr.Offset, RecordLengthHint: validPtr.RecordLengthHint ^ 0x10, SubIndex: validPtr.SubIndex}},
	}
	for _, tc := range mutated {
		if filter.matches(snap.state.ValueLogSet, tc.ptr) {
			t.Fatalf("%s: mutated ptr %+v matched filter, want false", tc.name, tc.ptr)
		}
	}

	// 2. Real maintenanceReachabilityScan with an allowlisted segment whose
	// outerLeaves set omits the actual reachable record (simulating an
	// unreachable valid record or mutated offset/subindex in an allowlisted
	// remote segment) must NOT skip and must read the remote leaf.
	for _, disableStreamDirect := range []bool{false, true} {
		mode := "streamDirect"
		if disableStreamDirect {
			mode = "memoized"
		}
		t.Run("UnverifiedRecordInAllowlistedSegment_"+mode, func(t *testing.T) {
			for _, c := range remoteLeafCounters {
				c.reads.Store(0)
			}
			staleOffsetFilter := &verifiedRemoteOuterLeafFilter{
				outerFiles: filter.outerFiles,
				outerLeaves: map[remoteVerifiedLeafPtr]struct{}{
					{
						fileID:           validPtr.FileID,
						offset:           validPtr.Offset + 4096,
						recordLengthHint: validPtr.RecordLengthHint,
						subIndex:         validPtr.SubIndex,
					}: {},
				},
			}
			res, err := d.maintenanceReachabilityScan(context.Background(), snap, maintenanceReachabilityScanOptions{
				Collectors:                    maintenanceReachabilityValueLogSegments,
				SkipVerifiedRemoteOuterLeaves: staleOffsetFilter,
				disableStreamDirect:           disableStreamDirect,
			})
			res.countRecords.close()
			if err != nil {
				t.Fatalf("maintenanceReachabilityScan(%s): %v", mode, err)
			}
			if res.skippedVerifiedRemoteOuterLeaves {
				t.Fatalf("%s: expected skippedVerifiedRemoteOuterLeaves=false for unverified record offset", mode)
			}
			var totalReads int64
			for _, c := range remoteLeafCounters {
				totalReads += c.reads.Load()
			}
			if totalReads == 0 {
				t.Fatalf("%s: expected remote leaf to be read when record offset is not in outerLeaves", mode)
			}
		})
	}

	// 3. Replaced *valuelog.File instance for the same allowlisted fileID must
	// fail immutable pointer-identity verification (never skipped).
	t.Run("ReplacedFileInstanceForAllowlistedID", func(t *testing.T) {
		replacedFiles := make(map[uint32]*valuelog.File, len(snap.state.ValueLogSet.Files))
		for id, f := range snap.state.ValueLogSet.Files {
			replacedFiles[id] = f
		}
		targetFileID := validPtr.ValueLogFileID()
		origFile := replacedFiles[targetFileID]
		if origFile == nil {
			t.Fatalf("missing remote leaf file %d in ValueLogSet", targetFileID)
		}
		// Build a distinct *valuelog.File instance for the same remote fileID.
		dupVM, err := valuelog.NewManager(t.TempDir())
		if err != nil {
			t.Fatalf("valuelog.NewManager(dup): %v", err)
		}
		defer func() { _ = dupVM.Close() }()
		if err := registerRemoteValueLogSegments(dupVM, baseOpts.Dir, remoteSegs); err != nil {
			t.Fatalf("registerRemoteValueLogSegments(dup): %v", err)
		}
		dupSet := dupVM.CurrentSetNoRefresh()
		if dupSet == nil || dupSet.Files[targetFileID] == nil {
			t.Fatalf("missing dup remote leaf file %d", targetFileID)
		}
		defer func() { _ = dupVM.Release(dupSet) }()
		dupFile := dupSet.Files[targetFileID]
		if dupFile == origFile {
			t.Fatal("expected distinct *valuelog.File pointer for dupFile")
		}
		replacedFiles[targetFileID] = dupFile
		replacedSet := &valuelog.Set{Files: replacedFiles}

		if filter.matches(replacedSet, validPtr) {
			t.Fatal("expected replaced *valuelog.File instance to fail matches(), got true")
		}
		origState := *snap.state
		origState.ValueLogSet = replacedSet
		snapView := &Snapshot{
			snapshotBody: &snapshotBody{
				db:     snap.db,
				idx:    snap.idx,
				state:  &origState,
				reader: newValueReader(replacedSet),
			},
		}
		if _, _, ok := d.verifiedRemoteOuterLeafClosureForScan(snapView); ok {
			t.Fatal("expected verifiedRemoteOuterLeafClosureForScan ok=false when remote leaf *valuelog.File was replaced")
		}
		for _, c := range remoteLeafCounters {
			c.reads.Store(0)
		}
		res, err := d.maintenanceReachabilityScan(context.Background(), snapView, maintenanceReachabilityScanOptions{
			Collectors:                    maintenanceReachabilityValueLogSegments,
			SkipVerifiedRemoteOuterLeaves: filter,
		})
		res.countRecords.close()
		if err != nil {
			t.Fatalf("maintenanceReachabilityScan(replaced file): %v", err)
		}
		if res.skippedVerifiedRemoteOuterLeaves {
			t.Fatal("expected skippedVerifiedRemoteOuterLeaves=false when *valuelog.File pointer identity changed")
		}
		var totalReads int64
		for _, c := range remoteLeafCounters {
			totalReads += c.reads.Load()
		}
		if totalReads == 0 {
			t.Fatal("expected remote leaf to be read when *valuelog.File pointer identity changed")
		}
	})
}

func TestScanCandidateExternalReferences_HybridNoSkippableRemoteLeavesPreservesCounts(t *testing.T) {
	dir, baseOpts, remoteSegs, remoteLeafCounters, _ := openHybridOuterLeafScanTestDB(t)
	openOpts := baseOpts
	openOpts.ValueLog.RemoteSegments = remoteSegs
	openOpts.ValueLog.AllowHybridRemoteReadWrite = true
	d, err := Open(openOpts)
	if err != nil {
		t.Fatalf("Open(hybrid): %v", err)
	}
	defer closeNoErr(t, d)

	initFilter := d.recoveredRemoteDurableClosure.filter.Load()
	if !d.recoveredRemoteDurableClosure.valid || initFilter == nil || len(initFilter.outerLeaves) == 0 {
		t.Fatalf("expected valid recovered closure on hybrid open, got valid=%v filter=%+v", d.recoveredRemoteDurableClosure.valid, initFilter)
	}

	leafLog, err := NewStandaloneLeafPageLog(dir, StandaloneLeafPageLogOptions{
		MaxSegmentBytes: 64 << 10,
		Compression:     ValueLogCompressionOff,
		MinLeafSeq:      d.RemoteValueLogMaxSeqByLane()[valuelog.ReservedLeafLogLaneID],
	})
	if err != nil {
		t.Fatalf("NewStandaloneLeafPageLog: %v", err)
	}
	defer func() {
		if err := leafLog.Close(); err != nil {
			t.Errorf("close leafLog: %v", err)
		}
	}()
	d.SetLeafPageLog(leafLog)

	// Replace every cold key with local values pointing to a local value_vlog
	// segment so the candidate root no longer references any skippable verified
	// remote outer leaves.
	localPtrs := appendPointersInNewSegment(t, dir, 0, 60, 950_000, 96, func(i int) []byte {
		return []byte(fmt.Sprintf("replaced-local-vlog-%03d-%s", i, bytes.Repeat([]byte("r"), 128)))
	})
	localValueFileID := localPtrs[0].FileID
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}
	b := d.NewBatch().(*Batch)
	for i := 0; i < 96; i++ {
		if err := b.SetPointer([]byte(fmt.Sprintf("cold/%04d", i)), localPtrs[i]); err != nil {
			t.Fatalf("SetPointer(%d): %v", i, err)
		}
	}
	if err := errors.Join(b.WriteSync(), b.Close()); err != nil {
		t.Fatalf("WriteSync(replace all cold): %v", err)
	}

	snap := d.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	defer closeNoErr(t, snap)

	for _, c := range remoteLeafCounters {
		c.reads.Store(0)
	}
	var scanned candidateValueLogRefCountsV1
	refs, err := d.scanCandidateExternalReferencesWithCountsAndLimitsV1(snap, &scanned, nil)
	if err != nil {
		t.Fatalf("scanCandidateExternalReferencesWithCountsAndLimitsV1: %v", err)
	}
	defer scanned.counts.close()
	defer scanned.rawCounts.close()

	for i, c := range remoteLeafCounters {
		if got := c.reads.Load(); got != 0 {
			t.Fatalf("remote leaf reader[%d] saw %d reads when all leaves are local, want 0", i, got)
		}
	}
	if _, ok := refs[localValueFileID]; !ok {
		t.Fatalf("missing local value_vlog %d in refs %v", localValueFileID, refs)
	}
	if scanned.idx != snap.idx || scanned.commitSeq != snap.state.CommitSeq || scanned.counts.metadata == nil {
		t.Fatalf("expected *scanned to be populated when no remote leaf is skippable, got %+v", scanned)
	}
	if got := scanned.counts.get(localValueFileID); got != uint64(len(localPtrs)) {
		t.Fatalf("scanned count for local value_vlog %d = %d, want %d", localValueFileID, got, len(localPtrs))
	}
}

func TestScanCandidateExternalReferences_HybridCollectionsFreshSystemLeafVlogLazyCompletion(t *testing.T) {
	// Build a collections-style DB with FreshSystemPagerLeaves == false (so
	// SystemRootPageID stores its leaves in leaf_vlog, matching
	// ProfileCommandWALDurable on real collections databases).
	dir := t.TempDir()
	opts := Options{
		Dir:                        dir,
		ChunkSize:                  64 * 1024,
		Durability:                 DurabilityWALOffRelaxed,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
		FreshSystemPagerLeaves:     false,
		FlushAdmissionPolicy:       FlushAdmissionPolicyExplicit,
		FlushApplyConcurrency:      4,
		FlushApplyMinEntries:       1,
		FlushApplyMinSpans:         1,
		FlushApplyMinBytes:         1,
		FlushApplySpanNative:       true,
		ValueLog: ValueLogOptions{
			Compression: ValueLogCompressionOff,
		},
	}
	database, err := Open(opts)
	if err != nil {
		t.Fatalf("Open(seed): %v", err)
	}
	leafLog, err := NewStandaloneLeafPageLog(dir, StandaloneLeafPageLogOptions{
		MaxSegmentBytes: 64 << 10,
		Compression:     ValueLogCompressionOff,
	})
	if err != nil {
		_ = database.Close()
		t.Fatalf("NewStandaloneLeafPageLog(seed): %v", err)
	}
	database.SetLeafPageLog(leafLog)

	// 1. Write user keys (creates user outer leaves in leaf_vlog seg 1).
	coldPtrs := appendPointersInNewSegment(t, dir, 0, 1, 860_000, 16, func(i int) []byte {
		return []byte(fmt.Sprintf("cold-col-vlog-%03d-%s", i, bytes.Repeat([]byte("k"), 128)))
	})
	if err := database.RefreshValueLogSet(); err != nil {
		closeLeafLogLaneGCTestDB(t, database, leafLog)
		t.Fatalf("RefreshValueLogSet: %v", err)
	}
	b := database.NewBatch().(*Batch)
	for i := 0; i < 64; i++ {
		if i < len(coldPtrs) {
			if err := b.SetPointer([]byte(fmt.Sprintf("user/%04d", i)), coldPtrs[i]); err != nil {
				t.Fatalf("SetPointer: %v", err)
			}
		} else {
			if err := b.Set([]byte(fmt.Sprintf("user/%04d", i)), bytes.Repeat([]byte("u"), 64)); err != nil {
				t.Fatalf("Set: %v", err)
			}
		}
	}
	if err := errors.Join(b.WriteSync(), b.Close()); err != nil {
		closeLeafLogLaneGCTestDB(t, database, leafLog)
		t.Fatalf("WriteSync(user): %v", err)
	}
	closeLeafLogLaneGCTestDB(t, database, leafLog)

	// 2. Reopen to rotate into a SEPARATE leaf_vlog segment for collection roots,
	// then publish two collection B+Trees whose outer leaves live exclusively in
	// that dedicated leaf_vlog segment.
	database2, err := Open(opts)
	if err != nil {
		t.Fatalf("Open(col seed): %v", err)
	}
	leafLog2, err := NewStandaloneLeafPageLog(dir, StandaloneLeafPageLogOptions{
		MaxSegmentBytes: 64 << 10,
		Compression:     ValueLogCompressionOff,
		MinLeafSeq:      1,
	})
	if err != nil {
		_ = database2.Close()
		t.Fatalf("NewStandaloneLeafPageLog(col seed): %v", err)
	}
	database2.SetLeafPageLog(leafLog2)
	// Write a dedicated value_vlog segment referenced ONLY by collection roots
	// so every collection outer leaf contains FlagPointer entries
	// (!ptr.HasKnownNoValuePtrs()) and exercises shouldSkipRemoteOuterLeaf
	// rather than the LeafLogPtrFlagKnownNoValuePtrs short-circuit.
	colValuePtrs := appendPointersInNewSegment(t, dir, 0, 2, 870_000, 16, func(i int) []byte {
		return []byte(fmt.Sprintf("cold-col-only-vlog-%03d-%s", i, bytes.Repeat([]byte("c"), 128)))
	})
	colValueFileID := colValuePtrs[0].FileID
	if err := database2.RefreshValueLogSet(); err != nil {
		closeLeafLogLaneGCTestDB(t, database2, leafLog2)
		t.Fatalf("RefreshValueLogSet(col seed): %v", err)
	}
	var colRootIDs []uint64
	colSysOps := make([]SystemKVOp, 0, 2)
	for c := 0; c < 2; c++ {
		mt := memtable.NewWithCapacity(0)
		for i := 0; i < 128; i++ {
			mt.SetEntry([]byte(fmt.Sprintf("c%02d/row/%06d", c, i)), nil, colValuePtrs[i%len(colValuePtrs)], node.FlagPointer)
		}
		mt.Freeze()
		colRoot, err := database2.PublishOrderedRootIterator(0, mt.NewIterator(nil, nil))
		if err != nil {
			closeLeafLogLaneGCTestDB(t, database2, leafLog2)
			t.Fatalf("PublishOrderedRootIterator(%d): %v", c, err)
		}
		colRootIDs = append(colRootIDs, colRoot)
		colSysOps = append(colSysOps, SystemKVOp{
			Key:   []byte(fmt.Sprintf("%scol_remote_%02d", collectionRootDescriptorPrefix, c)),
			Value: encodeMaintenanceRootID(colRoot),
		})
	}
	if err := database2.ApplySystemOps(colSysOps, true); err != nil {
		closeLeafLogLaneGCTestDB(t, database2, leafLog2)
		t.Fatalf("ApplySystemOps(col seed): %v", err)
	}
	closeLeafLogLaneGCTestDB(t, database2, leafLog2)

	// 3. Reopen once more to rotate into a third leaf_vlog segment for
	// SystemRootPageID descriptors so system leaves live in their own segment,
	// completely disjoint from the collection leaves segment!
	database3, err := Open(opts)
	if err != nil {
		t.Fatalf("Open(sys seed): %v", err)
	}
	leafLog3, err := NewStandaloneLeafPageLog(dir, StandaloneLeafPageLogOptions{
		MaxSegmentBytes: 64 << 10,
		Compression:     ValueLogCompressionOff,
		MinLeafSeq:      2,
	})
	if err != nil {
		_ = database3.Close()
		t.Fatalf("NewStandaloneLeafPageLog(sys seed): %v", err)
	}
	database3.SetLeafPageLog(leafLog3)
	// Rewrite SystemRootPageID descriptors into segment 3 so SystemRootPageID's
	// leaves live strictly in segment 3 while collection leaves stay in segment 2.
	if err := database3.ApplySystemOps(colSysOps, true); err != nil {
		closeLeafLogLaneGCTestDB(t, database3, leafLog3)
		t.Fatalf("ApplySystemOps(sys rotate): %v", err)
	}
	// Collect exact leaf_vlog FileIDs owned by the collection roots before closing.
	colLeafFileIDs := make(map[uint32]struct{})
	colSamplePtrs := make([]page.LeafLogPtr, 0, 4)
	if err := leafrefscan.WalkRoots(context.Background(), colRootIDs, database3.idx.Load().pager.Get, nil, func(ptr page.LeafLogPtr) error {
		if ptr.FileID != 0 {
			colLeafFileIDs[ptr.ValueLogFileID()] = struct{}{}
			if len(colSamplePtrs) < 4 {
				colSamplePtrs = append(colSamplePtrs, ptr)
			}
		}
		return nil
	}); err != nil {
		closeLeafLogLaneGCTestDB(t, database3, leafLog3)
		t.Fatalf("WalkRoots(col): %v", err)
	}
	if len(colLeafFileIDs) == 0 || len(colSamplePtrs) == 0 {
		closeLeafLogLaneGCTestDB(t, database3, leafLog3)
		t.Fatal("expected collection roots to have outer leaves in leaf_vlog")
	}
	for i, ptr := range colSamplePtrs {
		if ptr.HasKnownNoValuePtrs() {
			closeLeafLogLaneGCTestDB(t, database3, leafLog3)
			t.Fatalf("colSamplePtrs[%d] (%+v) unexpectedly has KnownNoValuePtrs=true; test must exercise shouldSkipRemoteOuterLeaf", i, ptr)
		}
	}
	sysLeafFileIDs := make(map[uint32]struct{})
	if err := leafrefscan.WalkRoots(context.Background(), []uint64{database3.meta.SystemRootPageID}, database3.idx.Load().pager.Get, nil, func(ptr page.LeafLogPtr) error {
		if ptr.FileID != 0 {
			sysLeafFileIDs[ptr.ValueLogFileID()] = struct{}{}
		}
		return nil
	}); err != nil {
		closeLeafLogLaneGCTestDB(t, database3, leafLog3)
		t.Fatalf("WalkRoots(sys): %v", err)
	}
	if len(sysLeafFileIDs) == 0 {
		closeLeafLogLaneGCTestDB(t, database3, leafLog3)
		t.Fatal("expected SystemRootPageID to have outer leaves in leaf_vlog under FreshSystemPagerLeaves=false")
	}
	closeLeafLogLaneGCTestDB(t, database3, leafLog3)

	// Move every leaf_vlog and value_vlog segment to remote backing with
	// per-fileID read counters.
	var remoteSegs []RemoteValueLogSegment
	countersByFileID := make(map[uint32]*countingRemoteSegmentReader)
	remotePaths := make(map[string]struct{})
	for _, sub := range []string{"leaf_vlog", "value_vlog"} {
		subDir := filepath.Join(dir, sub)
		entries, err := os.ReadDir(subDir)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			t.Fatalf("ReadDir(%s): %v", subDir, err)
		}
		for _, entry := range entries {
			if entry.IsDir() || filepath.Ext(entry.Name()) != ".log" {
				continue
			}
			fullPath := filepath.Join(subDir, entry.Name())
			raw, err := os.ReadFile(fullPath)
			if err != nil {
				t.Fatalf("ReadFile(%s): %v", fullPath, err)
			}
			if err := os.Remove(fullPath); err != nil {
				t.Fatalf("Remove(%s): %v", fullPath, err)
			}
			relPath := sub + "/" + entry.Name()
			remotePaths[relPath] = struct{}{}
			cr := &countingRemoteSegmentReader{r: bytes.NewReader(raw)}
			if fid, ok := valuelog.ParseSegmentFileID(relPath); ok {
				countersByFileID[fid] = cr
			}
			remoteSegs = append(remoteSegs, RemoteValueLogSegment{
				Path:   relPath,
				Size:   int64(len(raw)),
				Reader: cr,
			})
		}
	}
	metaPath := filepath.Join(dir, valueLogRefCountsFileName)
	if err := os.Remove(metaPath); err != nil && !os.IsNotExist(err) {
		t.Fatalf("remove %s: %v", valueLogRefCountsFileName, err)
	}
	if err := RebindDurableRootSnapshotLayoutWithRemotePathsV1(context.Background(), dir, "", remotePaths); err != nil {
		t.Fatalf("RebindDurableRootSnapshotLayoutWithRemotePathsV1: %v", err)
	}

	// 4. Cold hybrid Open must issue ZERO reads to user or collection remote
	// segments (SystemRootPageID itself may be probed once by hasSystemTemplateDefs
	// under FreshSystemPagerLeaves=false), and must mark collectionRootsPending=true.
	openOpts := opts
	openOpts.ValueLog.RemoteSegments = remoteSegs
	openOpts.ValueLog.AllowHybridRemoteReadWrite = true
	d, err := Open(openOpts)
	if err != nil {
		t.Fatalf("Open(hybrid collections): %v", err)
	}
	defer closeNoErr(t, d)

	for fid, cr := range countersByFileID {
		if _, isSys := sysLeafFileIDs[fid]; isSys {
			continue
		}
		if got := cr.reads.Load(); got != 0 {
			t.Fatalf("cold hybrid Open read non-system remote segment %d %d times, want 0", fid, got)
		}
	}
	if !d.recoveredRemoteDurableClosure.valid {
		t.Fatal("expected recoveredRemoteDurableClosure.valid=true on collections hybrid DB")
	}
	if !d.recoveredRemoteDurableClosure.collectionRootsPending.Load() {
		t.Fatal("expected collectionRootsPending=true after Open when SystemRootPageID uses remote leaf_vlog")
	}

	// 5. Attach local leaf log, write a hot local key with a local value_vlog
	// pointer (triggers live durable-root capture + lazy collection completion).
	hotLeafLog, err := NewStandaloneLeafPageLog(dir, StandaloneLeafPageLogOptions{
		MaxSegmentBytes: 64 << 10,
		Compression:     ValueLogCompressionOff,
		MinLeafSeq:      d.RemoteValueLogMaxSeqByLane()[valuelog.ReservedLeafLogLaneID],
	})
	if err != nil {
		t.Fatalf("NewStandaloneLeafPageLog(hot): %v", err)
	}
	defer func() {
		if err := hotLeafLog.Close(); err != nil {
			t.Errorf("close hotLeafLog: %v", err)
		}
	}()
	d.SetLeafPageLog(hotLeafLog)

	localPtrs := appendPointersInNewSegment(t, dir, 0, 70, 970_000, 2, func(i int) []byte {
		return []byte(fmt.Sprintf("hot-col-local-vlog-%03d-%s", i, bytes.Repeat([]byte("h"), 128)))
	})
	localValueFileID := localPtrs[0].FileID
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet(hot): %v", err)
	}
	for _, cr := range countersByFileID {
		cr.reads.Store(0)
	}
	hb := d.NewBatch().(*Batch)
	if err := hb.SetPointer([]byte("zzz-hot/0001"), localPtrs[0]); err != nil {
		t.Fatalf("SetPointer(hot): %v", err)
	}
	if err := errors.Join(hb.WriteSync(), hb.Close()); err != nil {
		t.Fatalf("WriteSync(hot): %v", err)
	}
	// Verify untouched collection remote leaf_vlog segments had 0 reads during
	// the live durable-root write!
	for colFID := range colLeafFileIDs {
		if _, alsoSys := sysLeafFileIDs[colFID]; alsoSys {
			continue
		}
		if cr := countersByFileID[colFID]; cr != nil && cr.reads.Load() != 0 {
			t.Fatalf("live hot WriteSync read untouched collection remote leaf_vlog %d %d times, want 0", colFID, cr.reads.Load())
		}
	}

	// 6. Exercise BOTH scanCandidateExternalReferencesWithCountsAndLimitsV1 and
	// scanCandidateExternalReferencesWithPreflightV1 directly.
	snap := d.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	defer closeNoErr(t, snap)

	for _, cr := range countersByFileID {
		cr.reads.Store(0)
	}
	var scanned candidateValueLogRefCountsV1
	refs, err := d.scanCandidateExternalReferencesWithCountsAndLimitsV1(snap, &scanned, nil)
	if err != nil {
		t.Fatalf("WithCountsAndLimits(collections): %v", err)
	}
	if d.recoveredRemoteDurableClosure.collectionRootsPending.Load() {
		t.Fatal("expected collectionRootsPending=false after candidate scan")
	}
	for colFID := range colLeafFileIDs {
		if _, alsoSys := sysLeafFileIDs[colFID]; alsoSys {
			continue
		}
		if cr := countersByFileID[colFID]; cr != nil && cr.reads.Load() != 0 {
			t.Fatalf("WithCountsAndLimits read untouched collection remote leaf_vlog %d %d times, want 0", colFID, cr.reads.Load())
		}
	}
	if _, ok := refs[localValueFileID]; !ok {
		t.Fatalf("WithCountsAndLimits(collections): missing local value_vlog %d in refs %v", localValueFileID, refs)
	}
	if _, ok := refs[colValueFileID]; !ok {
		t.Fatalf("WithCountsAndLimits(collections): missing collection remote value_vlog %d in refs %v", colValueFileID, refs)
	}
	for _, vid := range d.recoveredRemoteDurableClosure.valueLogIDs {
		if _, ok := refs[vid]; !ok {
			t.Fatalf("WithCountsAndLimits(collections): missing verified remote value_vlog %d in refs %v", vid, refs)
		}
	}

	for _, cr := range countersByFileID {
		cr.reads.Store(0)
	}
	preflight, err := d.scanCandidateOuterLeafReferencesOnlyV1(context.Background(), snap)
	if err != nil {
		t.Fatalf("scanCandidateOuterLeafReferencesOnlyV1(collections): %v", err)
	}
	preflightRefs, err := d.scanCandidateExternalReferencesWithPreflightV1(context.Background(), snap, preflight)
	if err != nil {
		t.Fatalf("WithPreflight(collections): %v", err)
	}
	for colFID := range colLeafFileIDs {
		if _, alsoSys := sysLeafFileIDs[colFID]; alsoSys {
			continue
		}
		if cr := countersByFileID[colFID]; cr != nil && cr.reads.Load() != 0 {
			t.Fatalf("WithPreflight read untouched collection remote leaf_vlog %d %d times, want 0", colFID, cr.reads.Load())
		}
	}
	if _, ok := preflightRefs[localValueFileID]; !ok {
		t.Fatalf("WithPreflight(collections): missing local value_vlog %d in refs %v", localValueFileID, preflightRefs)
	}
	if _, ok := preflightRefs[colValueFileID]; !ok {
		t.Fatalf("WithPreflight(collections): missing collection remote value_vlog %d in refs %v", colValueFileID, preflightRefs)
	}

	// 7. Verify exact collection LeafLogPtr matches filter, while mutated
	// offset/subindex on the collection pointer fails closed (does NOT match).
	completedFilter := d.recoveredRemoteDurableClosure.filter.Load()
	if completedFilter == nil {
		t.Fatal("expected non-nil completed filter")
	}
	colPtr := colSamplePtrs[0]
	if !completedFilter.matches(snap.state.ValueLogSet, colPtr) {
		t.Fatalf("expected verified collection ptr %+v to match completed filter", colPtr)
	}
	badOffset := colPtr
	badOffset.Offset += 16
	if completedFilter.matches(snap.state.ValueLogSet, badOffset) {
		t.Fatalf("mutated collection ptr offset %+v matched filter, want false", badOffset)
	}
	badSub := colPtr
	badSub.SubIndex++
	if completedFilter.matches(snap.state.ValueLogSet, badSub) {
		t.Fatalf("mutated collection ptr subindex %+v matched filter, want false", badSub)
	}
}

func TestRecoveredRemoteDurableClosure_EnforcesOuterLeafBudget(t *testing.T) {
	_, baseOpts, remoteSegs, _, _ := openHybridOuterLeafScanTestDB(t)

	t.Run("cap_limits_captured_entries", func(t *testing.T) {
		prev := maxRecoveredRemoteOuterLeaves
		maxRecoveredRemoteOuterLeaves = 1
		t.Cleanup(func() { maxRecoveredRemoteOuterLeaves = prev })

		openOpts := baseOpts
		openOpts.ValueLog.RemoteSegments = remoteSegs
		openOpts.ValueLog.AllowHybridRemoteReadWrite = true
		d, err := Open(openOpts)
		if err != nil {
			t.Fatalf("Open(hybrid): %v", err)
		}
		defer closeNoErr(t, d)

		filter := d.recoveredRemoteDurableClosure.filter.Load()
		if !d.recoveredRemoteDurableClosure.valid || filter == nil {
			t.Fatalf("expected valid closure with capped filter, got valid=%v filter=%+v", d.recoveredRemoteDurableClosure.valid, filter)
		}
		if len(filter.outerLeaves) != 1 {
			t.Fatalf("outerLeaves=%d, want 1", len(filter.outerLeaves))
		}
	})

	t.Run("zero_budget_fails_closed", func(t *testing.T) {
		prev := maxRecoveredRemoteOuterLeaves
		maxRecoveredRemoteOuterLeaves = 0
		t.Cleanup(func() { maxRecoveredRemoteOuterLeaves = prev })

		openOpts := baseOpts
		openOpts.ValueLog.RemoteSegments = remoteSegs
		openOpts.ValueLog.AllowHybridRemoteReadWrite = true
		d, err := Open(openOpts)
		if err != nil {
			t.Fatalf("Open(hybrid): %v", err)
		}
		defer closeNoErr(t, d)

		if d.recoveredRemoteDurableClosure.valid {
			t.Fatal("expected recoveredRemoteDurableClosure.valid=false with zero budget")
		}
	})
}
