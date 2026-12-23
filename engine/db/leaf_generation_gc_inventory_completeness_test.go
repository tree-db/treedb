package db

import (
	"context"
	"os"
	"testing"

	"treedb.dev/engine/page"
)

type nonReportingTestLeafLog struct{}

func (nonReportingTestLeafLog) AppendLeafPage([]byte) (page.LeafLogPtr, error) {
	return page.LeafLogPtr{}, nil
}
func (nonReportingTestLeafLog) Flush() error { return nil }
func (nonReportingTestLeafLog) Sync() error  { return nil }

type completeSnapshotTestLeafLog struct {
	nonReportingTestLeafLog
	segments []LeafPageLogSegment
}

func (l *completeSnapshotTestLeafLog) CurrentLeafPageLogSegmentsSnapshot() ([]LeafPageLogSegment, error) {
	return append([]LeafPageLogSegment(nil), l.segments...), nil
}

func TestLeafGenerationGC_DefersReclamationWhenInventoryIncomplete(t *testing.T) {
	database, leafLog := openLeafGenerationGCTestDB(t)

	writeLeafGenerationKeys(t, database, "inv", 256, 'a')
	path1, fileID1 := currentLeafSegmentOrFatal(t, leafLog)
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf 1->2: %v", err)
	}
	writeLeafGenerationKeys(t, database, "inv", 256, 'b')
	path2, fileID2 := currentLeafSegmentOrFatal(t, leafLog)
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf 2->3: %v", err)
	}
	writeLeafGenerationKeys(t, database, "inv", 256, 'c')
	path3, fileID3 := currentLeafSegmentOrFatal(t, leafLog)

	// Install a legacy single-segment reporter that reports only fileID3,
	// omitting fileID1 and fileID2. DetachSealedCurrentWriters stays false.
	legacy := &singleSegmentLegacyLeafLog{path: path3, fileID: fileID3}
	database.SetLeafPageLog(legacy)
	t.Cleanup(func() { database.SetLeafPageLog(leafLog) })

	dryStats, err := database.LeafGenerationGC(context.Background(), LeafGenerationGCOptions{DryRun: true})
	if err != nil {
		t.Fatalf("LeafGenerationGC(DryRun, legacy): %v", err)
	}
	if dryStats.GenerationsEligible != 0 || dryStats.BytesEligible != 0 {
		t.Fatalf("expected legacy dry-run to report 0 eligible, got %+v", dryStats)
	}

	stats, err := database.LeafGenerationGC(context.Background(), LeafGenerationGCOptions{ConvergeFallback: true})
	if err != nil {
		t.Fatalf("LeafGenerationGC(legacy): %v", err)
	}
	if stats.GenerationsEligible != 0 || stats.GenerationsDeleted != 0 || stats.FilesDeleted != 0 {
		t.Fatalf("expected legacy GC to defer reclamation, got %+v", stats)
	}
	if _, err := os.Stat(path1); err != nil {
		t.Fatalf("expected path1=%q preserved under legacy reporter, stat err=%v", path1, err)
	}
	if _, err := os.Stat(path2); err != nil {
		t.Fatalf("expected path2=%q preserved under legacy reporter, stat err=%v", path2, err)
	}

	// Non-reporting log must also defer reclamation.
	database.SetLeafPageLog(nonReportingTestLeafLog{})
	stats, err = database.LeafGenerationGC(context.Background(), LeafGenerationGCOptions{ConvergeFallback: true})
	if err != nil {
		t.Fatalf("LeafGenerationGC(non-reporting): %v", err)
	}
	if stats.GenerationsEligible != 0 || stats.GenerationsDeleted != 0 || stats.FilesDeleted != 0 {
		t.Fatalf("expected non-reporting GC to defer reclamation, got %+v", stats)
	}
	if _, err := os.Stat(path1); err != nil {
		t.Fatalf("expected path1=%q preserved under non-reporting log, stat err=%v", path1, err)
	}

	// Verify manifest records for fileID1 and fileID2 were not marked deleted.
	raw1, ok := rawLeafGenerationFileID(fileID1)
	if !ok {
		t.Fatalf("rawLeafGenerationFileID(fileID1=%d) failed", fileID1)
	}
	raw2, ok := rawLeafGenerationFileID(fileID2)
	if !ok {
		t.Fatalf("rawLeafGenerationFileID(fileID2=%d) failed", fileID2)
	}
	database.mu.RLock()
	for _, gen := range database.leafGenerationManifest.Generations {
		for _, fid := range gen.FileIDs {
			if (fid == raw1 || fid == raw2) && gen.State == leafGenerationStateDeleted {
				database.mu.RUnlock()
				t.Fatalf("generation %d (file %d) falsely marked deleted under incomplete inventory", gen.GenerationID, fid)
			}
		}
	}
	database.mu.RUnlock()

	// Once a complete snapshot provider is installed, reclamation proceeds.
	database.SetLeafPageLog(leafLog)
	reclaimStats, err := database.LeafGenerationGC(context.Background(), LeafGenerationGCOptions{ConvergeFallback: true})
	if err != nil {
		t.Fatalf("LeafGenerationGC(complete): %v", err)
	}
	if reclaimStats.GenerationsDeleted < 1 || reclaimStats.FilesDeleted < 1 {
		t.Fatalf("expected complete inventory GC to reclaim dead generations, got %+v", reclaimStats)
	}
	if _, err := os.Stat(path1); !os.IsNotExist(err) {
		t.Fatalf("expected path1=%q deleted after complete inventory GC, stat err=%v", path1, err)
	}
}

func TestLeafGenerationGC_DefersDeletedRecordZombificationWhenInventoryIncomplete(t *testing.T) {
	database, leafLog := openLeafGenerationGCTestDB(t)

	writeLeafGenerationKeys(t, database, "zomb", 256, 'a')
	path1, fileID1 := currentLeafSegmentOrFatal(t, leafLog)
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf 1->2: %v", err)
	}
	writeLeafGenerationKeys(t, database, "zomb", 256, 'b')
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf 2->3: %v", err)
	}
	writeLeafGenerationKeys(t, database, "zomb", 256, 'c')

	raw1, ok := rawLeafGenerationFileID(fileID1)
	if !ok {
		t.Fatalf("rawLeafGenerationFileID(fileID1=%d) failed", fileID1)
	}
	// Mark generation owning fileID1 as already deleted while its file still
	// exists on disk (simulating reopen where in-memory zombie state is empty).
	database.mu.Lock()
	cloned := database.leafGenerationManifest.clone()
	found := false
	for i := range cloned.Generations {
		for _, fid := range cloned.Generations[i].FileIDs {
			if fid == raw1 {
				cloned.Generations[i].State = leafGenerationStateDeleted
				found = true
			}
		}
	}
	if !found {
		database.mu.Unlock()
		t.Fatalf("did not find raw1=%d in manifest", raw1)
	}
	if err := database.replaceLeafGenerationManifest(cloned); err != nil {
		database.mu.Unlock()
		t.Fatalf("replaceLeafGenerationManifest: %v", err)
	}
	database.setLeafGenerationManifestLocked(cloned)
	database.mu.Unlock()
	if err := database.publishLeafGenerationState(false); err != nil {
		t.Fatalf("publishLeafGenerationState: %v", err)
	}

	// With an incomplete reporter, GC must NOT mark the file zombie or unlink it.
	database.SetLeafPageLog(nonReportingTestLeafLog{})
	t.Cleanup(func() { database.SetLeafPageLog(leafLog) })
	if _, err := database.LeafGenerationGC(context.Background(), LeafGenerationGCOptions{}); err != nil {
		t.Fatalf("LeafGenerationGC(non-reporting deleted): %v", err)
	}
	if _, err := os.Stat(path1); err != nil {
		t.Fatalf("expected path1=%q kept while inventory incomplete, stat err=%v", path1, err)
	}

	// With a complete snapshot provider installed, GC retries zombie deletion.
	database.SetLeafPageLog(leafLog)
	if _, err := database.LeafGenerationGC(context.Background(), LeafGenerationGCOptions{}); err != nil {
		t.Fatalf("LeafGenerationGC(complete deleted): %v", err)
	}
	if _, err := os.Stat(path1); !os.IsNotExist(err) {
		t.Fatalf("expected path1=%q unlinked once complete inventory restored, stat err=%v", path1, err)
	}
}

func TestCurrentLeafPageLogRawFileIDSetWithCompleteness_AndNilLogReclaims(t *testing.T) {
	database, leafLog := openLeafGenerationGCTestDB(t)
	writeLeafGenerationKeys(t, database, "nil", 256, 'a')
	path1, fileID1 := currentLeafSegmentOrFatal(t, leafLog)
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf 1->2: %v", err)
	}
	writeLeafGenerationKeys(t, database, "nil", 256, 'b')
	path2, fileID2 := currentLeafSegmentOrFatal(t, leafLog)
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf 2->3: %v", err)
	}
	writeLeafGenerationKeys(t, database, "nil", 256, 'c')

	raw2, ok := rawLeafGenerationFileID(fileID2)
	if !ok {
		t.Fatalf("rawLeafGenerationFileID(fileID2=%d) failed", fileID2)
	}

	// Empty lane group -> incomplete.
	emptyGroup := &leafPageLogLaneGroup{}
	database.setLeafPageLogRaw(emptyGroup)
	if _, complete, err := database.currentLeafPageLogRawFileIDSetWithCompleteness(); err != nil || complete {
		t.Fatalf("empty group: complete=%v err=%v, want false, nil", complete, err)
	}

	// Mixed lane group (complete + legacy single-segment) -> incomplete.
	completeLane := &completeSnapshotTestLeafLog{segments: []LeafPageLogSegment{{Path: path2, FileID: fileID2}}}
	legacyLane := &singleSegmentLegacyLeafLog{path: path1, fileID: fileID1}
	mixedGroup := &leafPageLogLaneGroup{lanes: []LeafPageLog{completeLane, legacyLane}}
	database.setLeafPageLogRaw(mixedGroup)
	gotIDs, complete, err := database.currentLeafPageLogRawFileIDSetWithCompleteness()
	if err != nil || complete {
		t.Fatalf("mixed group: complete=%v err=%v, want false, nil", complete, err)
	}
	if _, ok := gotIDs[raw2]; !ok {
		t.Fatalf("mixed group: expected observed raw2=%d in %v", raw2, gotIDs)
	}

	// Complete lane group -> complete.
	allCompleteGroup := &leafPageLogLaneGroup{lanes: []LeafPageLog{completeLane, completeLane}}
	database.setLeafPageLogRaw(allCompleteGroup)
	if _, complete, err := database.currentLeafPageLogRawFileIDSetWithCompleteness(); err != nil || !complete {
		t.Fatalf("all-complete group: complete=%v err=%v, want true, nil", complete, err)
	}

	// Wrapped legacy reporter -> incomplete.
	database.SetLeafPageLog(legacyLane)
	if _, complete, err := database.currentLeafPageLogRawFileIDSetWithCompleteness(); err != nil || complete {
		t.Fatalf("wrapped legacy: complete=%v err=%v, want false, nil", complete, err)
	}

	// Nil leafPageLog -> complete/empty, and reclamation succeeds.
	database.SetLeafPageLog(nil)
	t.Cleanup(func() { database.SetLeafPageLog(leafLog) })
	gotNilIDs, complete, err := database.currentLeafPageLogRawFileIDSetWithCompleteness()
	if err != nil || !complete || len(gotNilIDs) != 0 {
		t.Fatalf("nil leafPageLog: ids=%v complete=%v err=%v, want empty, true, nil", gotNilIDs, complete, err)
	}
	stats, err := database.LeafGenerationGC(context.Background(), LeafGenerationGCOptions{ConvergeFallback: true})
	if err != nil {
		t.Fatalf("LeafGenerationGC(nil leafPageLog): %v", err)
	}
	if stats.GenerationsDeleted < 1 || stats.FilesDeleted < 1 {
		t.Fatalf("expected nil leafPageLog GC to reclaim dead generation, got %+v", stats)
	}
	if _, err := os.Stat(path1); !os.IsNotExist(err) {
		t.Fatalf("expected path1=%q deleted with nil leafPageLog, stat err=%v", path1, err)
	}
}
