package db

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"treedb.dev/engine/page"
	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/iterator"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/valuelog"
)

func openCommandWALLeafGCTestDB(t *testing.T) (*DB, *rewriteWriter, string) {
	t.Helper()
	dir := t.TempDir()
	opts := Options{
		Dir:                        dir,
		CommandWAL:                 true,
		Durability:                 DurabilityWALOnRelaxed,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
		IndexPackedValuePtr:        true,
	}
	d, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	writer := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
	writer.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
	d.SetLeafPageLog(writer)
	t.Cleanup(func() {
		_ = writer.Close()
		_ = d.Close()
	})
	return d, writer, dir
}

func TestLeafGenerationGC_ConvergesFallbackSlotAndReclaimsDeadGeneration(t *testing.T) {
	d, leafLog, dir := openCommandWALLeafGCTestDB(t)

	writeLeafGenerationKeys(t, d, "k", 64, 'a')
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint gen1: %v", err)
	}
	if err := d.refreshDurableRootFallback(); err != nil {
		t.Fatalf("refreshDurableRootFallback gen1: %v", err)
	}
	path1, fileID1 := currentLeafSegmentOrFatal(t, leafLog)
	rawFileID1 := page.ValueLogSegmentID(fileID1)
	indexPath1 := leafGenerationRecordLengthIndexPath(dir, rawFileID1)

	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf: %v", err)
	}
	// Single synchronous write batch publishes gen2 into one alternating durable
	// meta slot while deterministically leaving the alternate durable slot on
	// the gen1 root established above.
	writeLeafGenerationKeys(t, d, "k", 64, 'b')
	path2, fileID2 := currentLeafSegmentOrFatal(t, leafLog)
	rawFileID2 := page.ValueLogSegmentID(fileID2)
	d.maintenanceMu.Lock()
	roots, err := d.captureRecoverableRootSetForInspectionWithMaintenanceLockHeld(context.Background())
	d.maintenanceMu.Unlock()
	if err != nil {
		t.Fatalf("captureRecoverableRootSetForInspection: %v", err)
	}
	if len(roots.roots) < 2 {
		roots.Release()
		t.Fatalf("expected distinct current and fallback recoverable roots, got %d (%+v)", len(roots.roots), roots.roots)
	}
	roots.Release()

	// Dry-run must not mutate durable slots and must report the older
	// fallback-protected generation as retiring rather than eligible.
	dryStats, err := d.LeafGenerationGC(context.Background(), LeafGenerationGCOptions{DryRun: true})
	if err != nil {
		t.Fatalf("LeafGenerationGC dry-run: %v", err)
	}
	if got, want := dryStats.GenerationsRetiring, 1; got != want {
		t.Fatalf("dry-run GenerationsRetiring=%d want %d (stats=%+v)", got, want, dryStats)
	}
	if dryStats.GenerationsEligible != 0 || dryStats.BytesEligible != 0 {
		t.Fatalf("dry-run unexpectedly marked fallback-protected generation eligible: %+v", dryStats)
	}
	if _, err := os.Stat(path1); err != nil {
		t.Fatalf("dry-run disturbed older generation: %v", err)
	}

	// Ordinary GC (ConvergeFallback: false) must preserve the fallback root
	// and leave the generation in retiring rather than deleting it.
	ordinaryStats, err := d.LeafGenerationGC(context.Background(), LeafGenerationGCOptions{})
	if err != nil {
		t.Fatalf("ordinary LeafGenerationGC: %v", err)
	}
	if got, want := ordinaryStats.GenerationsRetiring, 1; got != want {
		t.Fatalf("ordinary GenerationsRetiring=%d want %d (stats=%+v)", got, want, ordinaryStats)
	}
	if ordinaryStats.GenerationsDeleted != 0 || ordinaryStats.FilesDeleted != 0 {
		t.Fatalf("ordinary GC unexpectedly deleted fallback-protected generation: %+v", ordinaryStats)
	}
	if _, err := os.Stat(path1); err != nil {
		t.Fatalf("ordinary GC removed fallback-protected generation: %v", err)
	}

	// A single destructive LeafGenerationGC call with ConvergeFallback: true
	// must converge the stale durable fallback slot, drop conservative
	// outer-leaf pins if present, and reclaim the unreachable generation without
	// requiring a manual fallback refresh or extra writes.
	stats, err := d.LeafGenerationGC(context.Background(), LeafGenerationGCOptions{ConvergeFallback: true})
	if err != nil {
		t.Fatalf("LeafGenerationGC: %v", err)
	}
	if got, want := stats.GenerationsDeleted, 1; got != want {
		t.Fatalf("GenerationsDeleted=%d want %d (stats=%+v)", got, want, stats)
	}
	if got, want := stats.FilesDeleted, 1; got != want {
		t.Fatalf("FilesDeleted=%d want %d (stats=%+v)", got, want, stats)
	}
	if stats.BytesDeleted <= 0 {
		t.Fatalf("BytesDeleted=%d want > 0 (stats=%+v)", stats.BytesDeleted, stats)
	}
	if stats.GenerationsRetiring != 0 {
		t.Fatalf("GenerationsRetiring=%d want 0 (stats=%+v)", stats.GenerationsRetiring, stats)
	}
	if err := waitForPathRemoval(path1, 5*time.Second); err != nil {
		t.Fatalf("waitForPathRemoval(%s): %v", path1, err)
	}
	if err := waitForPathRemoval(indexPath1, 5*time.Second); err != nil {
		t.Fatalf("waitForPathRemoval(%s): %v", indexPath1, err)
	}
	if _, err := os.Stat(path2); err != nil {
		t.Fatalf("live leaf segment removed: %v", err)
	}
	manifestAfter := loadLeafGenerationManifestOrFatal(t, dir)
	if got, want := len(manifestAfter.Generations), 1; got != want {
		t.Fatalf("len(manifestAfter.Generations)=%d want %d (%+v)", got, want, manifestAfter.Generations)
	}
	if got := manifestAfter.Generations[0].FileIDs[0]; got != rawFileID2 {
		t.Fatalf("remaining fileID=%d want %d", got, rawFileID2)
	}

	// Verify fallback-slot durability: corrupt the newest meta page and reopen.
	newestSlot := d.metaPageID
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := leafLog.Close(); err != nil {
		t.Fatalf("leafLog Close: %v", err)
	}
	corruptIndexPageByte(t, dir, newestSlot)

	reopened, err := Open(Options{
		Dir:                        dir,
		CommandWAL:                 true,
		Durability:                 DurabilityWALOnRelaxed,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
		IndexPackedValuePtr:        true,
	})
	if err != nil {
		t.Fatalf("fallback reopen after GC: %v", err)
	}
	defer func() { _ = reopened.Close() }()

	wantVal := bytes.Repeat([]byte{'b'}, 32)
	for i := 0; i < 64; i++ {
		got, err := reopened.Get([]byte(fmt.Sprintf("k-%04d", i)))
		if err != nil {
			t.Fatalf("Get k-%04d after fallback reopen: %v", i, err)
		}
		if !bytes.Equal(got, wantVal) {
			t.Fatalf("k-%04d value mismatch after fallback reopen", i)
		}
	}
}

func TestLeafGenerationGC_PinnedSnapshotStillRetainsGenerationAcrossFallback(t *testing.T) {
	d, leafLog, _ := openCommandWALLeafGCTestDB(t)

	writeLeafGenerationKeys(t, d, "pin", 64, 'a')
	path1, _ := currentLeafSegmentOrFatal(t, leafLog)

	snap := d.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	defer func() {
		if snap != nil {
			_ = snap.Close()
		}
	}()

	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf: %v", err)
	}
	writeLeafGenerationKeys(t, d, "pin", 64, 'b')
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	heldStats, err := d.LeafGenerationGC(context.Background(), LeafGenerationGCOptions{ConvergeFallback: true})
	if err != nil {
		t.Fatalf("LeafGenerationGC while snapshot pinned: %v", err)
	}
	if heldStats.GenerationsDeleted != 0 || heldStats.FilesDeleted != 0 || heldStats.BytesDeleted != 0 {
		t.Fatalf("GC deleted generation pinned by snapshot: %+v", heldStats)
	}
	if got, want := heldStats.GenerationsRetiring, 1; got != want {
		t.Fatalf("GenerationsRetiring=%d want %d while pinned", got, want)
	}
	if _, err := os.Stat(path1); err != nil {
		t.Fatalf("pinned leaf segment missing: %v", err)
	}
	oldVal, err := snap.Get([]byte("pin-0000"))
	if err != nil || !bytes.Equal(oldVal, bytes.Repeat([]byte{'a'}, 32)) {
		t.Fatalf("pinned snapshot read=%q err=%v", oldVal, err)
	}

	if err := snap.Close(); err != nil {
		t.Fatalf("close snapshot: %v", err)
	}
	snap = nil

	stats, err := d.LeafGenerationGC(context.Background(), LeafGenerationGCOptions{ConvergeFallback: true})
	if err != nil {
		t.Fatalf("LeafGenerationGC after snapshot release: %v", err)
	}
	if got, want := stats.GenerationsDeleted, 1; got != want {
		t.Fatalf("GenerationsDeleted=%d want %d after release (stats=%+v)", got, want, stats)
	}
	if err := waitForPathRemoval(path1, 5*time.Second); err != nil {
		t.Fatalf("waitForPathRemoval(%s): %v", path1, err)
	}
}

type advancePackedSourcesTestLog struct {
	current       []LeafPageLogSegment
	advancedToSeq uint32
	advanceCalls  int
}

func (l *advancePackedSourcesTestLog) AppendLeafPage([]byte) (page.LeafLogPtr, error) {
	return page.LeafLogPtr{}, nil
}

func (l *advancePackedSourcesTestLog) Flush() error { return nil }
func (l *advancePackedSourcesTestLog) Sync() error  { return nil }

func (l *advancePackedSourcesTestLog) CurrentLeafPageLogSegmentsSnapshot() ([]LeafPageLogSegment, error) {
	return append([]LeafPageLogSegment(nil), l.current...), nil
}

func (l *advancePackedSourcesTestLog) AdvanceCompactStorageLeafPageLogSeqAtLeast(seq uint32) error {
	l.advanceCalls++
	l.advancedToSeq = seq
	return nil
}

func TestAdvanceLeafPageLogPastPackedSourcesRotatesMatchingLanes(t *testing.T) {
	fileID2, err := valuelog.EncodeFileID(rewriteLeafLogLaneID, 2)
	if err != nil {
		t.Fatalf("EncodeFileID(2): %v", err)
	}
	fileID10, err := valuelog.EncodeFileID(rewriteLeafLogLaneID, 10)
	if err != nil {
		t.Fatalf("EncodeFileID(10): %v", err)
	}
	fileID11, err := valuelog.EncodeFileID(rewriteLeafLogLaneID, 11)
	if err != nil {
		t.Fatalf("EncodeFileID(11): %v", err)
	}
	raw2 := page.ValueLogSegmentID(fileID2)
	raw10 := page.ValueLogSegmentID(fileID10)
	raw11 := page.ValueLogSegmentID(fileID11)

	log := &advancePackedSourcesTestLog{
		current: []LeafPageLogSegment{
			{Path: filepath.Join(t.TempDir(), "value-l255-000002.log"), FileID: fileID2},
		},
	}
	d := &DB{leafPageLog: log}

	// Disjoint source IDs must not trigger any rotation.
	if err := d.advanceLeafPageLogPastPackedSources([]uint32{raw10}, []uint32{raw11}); err != nil {
		t.Fatalf("disjoint advanceLeafPageLogPastPackedSources: %v", err)
	}
	if log.advanceCalls != 0 {
		t.Fatalf("disjoint advanceCalls=%d want 0", log.advanceCalls)
	}

	// Overlapping active lane writer must advance past the highest created seq.
	if err := d.advanceLeafPageLogPastPackedSources([]uint32{raw2, raw10}, []uint32{raw11}); err != nil {
		t.Fatalf("overlapping advanceLeafPageLogPastPackedSources: %v", err)
	}
	if log.advanceCalls != 1 || log.advancedToSeq != 11 {
		t.Fatalf("advanceCalls=%d advancedToSeq=%d want 1 / 11", log.advanceCalls, log.advancedToSeq)
	}
}

func TestLeafGenerationPackAndGC_ReclaimsSourcesWithoutManualFallbackRefresh(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)
	d, leafLog, dir := openCommandWALLeafGCTestDB(t)

	writeLeafGenerationKeys(t, d, "pack", 1024, 'a')
	path1, fileID1 := currentLeafSegmentOrFatal(t, leafLog)
	rawFileID1 := page.ValueLogSegmentID(fileID1)
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf: %v", err)
	}
	writeLeafGenerationKeyRange(t, d, "pack", 0, 512, 'b')
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint before pack: %v", err)
	}

	packStats, err := d.LeafGenerationPackFromPlan(context.Background(), LeafGenerationPackFromPlanOptions{
		Force:          true,
		MaxGenerations: 0,
		Sync:           true,
		LeafFrameK:     16,
		ReserveRIDs:    leafLog.reserveRecordRIDs,
	})
	if err != nil {
		t.Fatalf("LeafGenerationPackFromPlan: %v", err)
	}
	if packStats.GenerationsMatched == 0 || len(packStats.CreatedFileIDs) == 0 {
		t.Fatalf("unexpected pack stats: %+v", packStats)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint after pack: %v", err)
	}

	gcStats, err := d.LeafGenerationGC(context.Background(), LeafGenerationGCOptions{ConvergeFallback: true})
	if err != nil {
		t.Fatalf("LeafGenerationGC after pack: %v", err)
	}
	if gcStats.GenerationsDeleted == 0 || gcStats.FilesDeleted == 0 || gcStats.BytesDeleted <= 0 {
		t.Fatalf("expected LeafGenerationGC to reclaim packed source without manual fallback refresh: %+v", gcStats)
	}
	if err := waitForPathRemoval(path1, 5*time.Second); err != nil {
		t.Fatalf("packed source %s was not removed: %v", path1, err)
	}
	manifest := loadLeafGenerationManifestOrFatal(t, dir)
	for _, gen := range manifest.Generations {
		for _, fid := range gen.FileIDs {
			if fid == rawFileID1 {
				t.Fatalf("deleted packed source file %d still in manifest: %+v", rawFileID1, gen)
			}
		}
	}

	newestSlot := d.metaPageID
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := leafLog.Close(); err != nil {
		t.Fatalf("leafLog Close: %v", err)
	}
	corruptIndexPageByte(t, dir, newestSlot)

	reopened, err := Open(Options{
		Dir:                        dir,
		CommandWAL:                 true,
		Durability:                 DurabilityWALOnRelaxed,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
		IndexPackedValuePtr:        true,
	})
	if err != nil {
		t.Fatalf("fallback reopen after pack+GC: %v", err)
	}
	defer func() { _ = reopened.Close() }()

	got0, err := reopened.Get([]byte("pack-0000"))
	if err != nil || !bytes.Equal(got0, bytes.Repeat([]byte{'b'}, 32)) {
		t.Fatalf("pack-0000=%q err=%v", got0, err)
	}
	got900, err := reopened.Get([]byte("pack-0900"))
	if err != nil || !bytes.Equal(got900, bytes.Repeat([]byte{'a'}, 32)) {
		t.Fatalf("pack-0900=%q err=%v", got900, err)
	}
}

func TestLeafGenerationGC_OrdinaryGCReclaimsDeletedGenerationWithConservativePinsAfterFallbackRefresh(t *testing.T) {
	d, leafLog, dir := openCommandWALLeafGCTestDB(t)

	writeLeafGenerationKeys(t, d, "k", 64, 'a')
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint gen1: %v", err)
	}
	if err := d.RefreshCommandWALCheckpointFallback(); err != nil {
		t.Fatalf("RefreshCommandWALCheckpointFallback gen1: %v", err)
	}
	path1, fileID1 := currentLeafSegmentOrFatal(t, leafLog)
	rawFileID1 := page.ValueLogSegmentID(fileID1)

	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf: %v", err)
	}
	writeLeafGenerationKeys(t, d, "k", 64, 'b')
	path2, _ := currentLeafSegmentOrFatal(t, leafLog)

	// Before fallback refresh, ordinary GC (ConvergeFallback: false) must preserve
	// the older fallback root and keep gen1 retiring.
	beforeStats, err := d.LeafGenerationGC(context.Background(), LeafGenerationGCOptions{})
	if err != nil {
		t.Fatalf("ordinary LeafGenerationGC before fallback refresh: %v", err)
	}
	if beforeStats.GenerationsRetiring != 1 || beforeStats.GenerationsDeleted != 0 {
		t.Fatalf("ordinary GC before fallback refresh=%+v want retiring=1 deleted=0", beforeStats)
	}
	if _, err := os.Stat(path1); err != nil {
		t.Fatalf("ordinary GC removed fallback-protected gen1: %v", err)
	}

	// Converge the fallback slot via RefreshCommandWALCheckpointFallback. Even if
	// both durable slots still hold conservative outerLeafDependencyReuse pins for
	// gen1, ordinary LeafGenerationGC (ConvergeFallback: false) must drop those
	// stale pins and reclaim the already-deleted generation.
	if err := d.RefreshCommandWALCheckpointFallback(); err != nil {
		t.Fatalf("RefreshCommandWALCheckpointFallback gen2: %v", err)
	}
	afterStats, err := d.LeafGenerationGC(context.Background(), LeafGenerationGCOptions{})
	if err != nil {
		t.Fatalf("ordinary LeafGenerationGC after fallback refresh: %v", err)
	}
	if afterStats.GenerationsDeleted != 1 || afterStats.FilesDeleted != 1 || afterStats.BytesDeleted <= 0 {
		t.Fatalf("ordinary GC after fallback refresh did not reclaim dead gen1: %+v", afterStats)
	}
	if err := waitForPathRemoval(path1, 5*time.Second); err != nil {
		t.Fatalf("waitForPathRemoval(%s): %v", path1, err)
	}
	if _, err := os.Stat(path2); err != nil {
		t.Fatalf("live leaf segment removed: %v", err)
	}
	manifest := loadLeafGenerationManifestOrFatal(t, dir)
	for _, gen := range manifest.Generations {
		for _, fid := range gen.FileIDs {
			if fid == rawFileID1 {
				t.Fatalf("deleted generation file %d still in manifest: %+v", rawFileID1, gen)
			}
		}
	}
}

// publishOrderedCollectionLeafKeys publishes a delta against an ordered
// collection root (recorded under maintenanceTestCollectionRootKey). Unlike
// ordinary DATA batches, ordered multi-root publishes use
// planOuterLeafBaseDependencyReuseV1 (ordinaryRawProducer == false), so a
// second overwrite into an already-known leaf generation conservatively retains
// the superseded generation's durable pin even after all its leaves are dead.
func publishOrderedCollectionLeafKeys(t *testing.T, d *DB, baseRoot uint64, start, count int, fill byte, commandKey string) uint64 {
	t.Helper()
	mt, err := memtable.NewWithCapacityMode(64*1024, memtable.ModeHashSorted)
	if err != nil {
		t.Fatalf("memtable.NewWithCapacityMode: %v", err)
	}
	val := bytes.Repeat([]byte{fill}, 32)
	for i := 0; i < count; i++ {
		mt.Set([]byte(fmt.Sprintf("col-%04d", start+i)), val)
	}
	mt.Freeze()
	inputs := []OrderedRootDeltaPublishInput{{BaseRoot: baseRoot, Iter: mt.NewIterator(nil, nil)}}
	var roots []uint64
	if d.commandWAL {
		_, roots, err = d.PublishOrderedRootDeltaGroupWithCommandWALContextAndSystemDeltaBuilder(
			inputs,
			mustRawKVCommandWALIntent(t, d, commandKey, "1"),
			func(_ CommandWALPublishContext, roots []uint64) (iterator.UnsafeIterator, error) {
				return mustFrozenRawMemtable(t, maintenanceTestCollectionRootKey, encodeMaintenanceRootID(roots[0])).NewIterator(nil, nil), nil
			},
		)
	} else {
		_, roots, err = d.PublishOrderedRootDeltaGroupWithSystemDeltaBuilder(
			inputs,
			func(roots []uint64) (iterator.UnsafeIterator, error) {
				return mustFrozenRawMemtable(t, maintenanceTestCollectionRootKey, encodeMaintenanceRootID(roots[0])).NewIterator(nil, nil), nil
			},
		)
	}
	if err != nil {
		t.Fatalf("publishOrderedCollectionLeafKeys(%s): %v", commandKey, err)
	}
	return roots[0]
}

func TestLeafGenerationGC_OrdinaryGCPreservesDistinctFallbackRootWhenDeletedGenerationUnpruned(t *testing.T) {
	d, leafLog, dir := openCommandWALLeafGCTestDB(t)

	root := publishOrderedCollectionLeafKeys(t, d, 0, 0, 512, 'a', "cmd/g1")
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint gen1: %v", err)
	}
	if err := d.RefreshCommandWALCheckpointFallback(); err != nil {
		t.Fatalf("RefreshCommandWALCheckpointFallback gen1: %v", err)
	}
	path1, fileID1 := currentLeafSegmentOrFatal(t, leafLog)
	rawFileID1 := page.ValueLogSegmentID(fileID1)

	// Two-step overwrite into gen2: batch 1 rotates to gen2 while gen1 still
	// holds live keys [256,512), so the exact scan pins {gen1, gen2}; batch 2
	// overwrites the remaining keys into already-known gen2 so
	// planOuterLeafBaseDependencyReuseV1 conservatively retains gen1's durable
	// pin even though gen1 is now completely unreachable from the B-tree.
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf gen2: %v", err)
	}
	root = publishOrderedCollectionLeafKeys(t, d, root, 0, 256, 'b', "cmd/g2a")
	root = publishOrderedCollectionLeafKeys(t, d, root, 256, 256, 'b', "cmd/g2b")
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint gen2: %v", err)
	}
	if err := d.RefreshCommandWALCheckpointFallback(); err != nil {
		t.Fatalf("RefreshCommandWALCheckpointFallback gen2: %v", err)
	}
	path2, _ := currentLeafSegmentOrFatal(t, leafLog)

	// Publish gen3 into one durable slot without converging the fallback slot so
	// selected holds gen3 and fallback holds gen2, while gen1 is unreachable from
	// both recoverable roots yet still conservatively pinned by durable slots.
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf gen3: %v", err)
	}
	_ = publishOrderedCollectionLeafKeys(t, d, root, 0, 256, 'c', "cmd/g3")
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint gen3: %v", err)
	}
	path3, _ := currentLeafSegmentOrFatal(t, leafLog)

	d.durablePublishMu.Lock()
	selectedBefore := d.durableRoot.slotRecord[d.durableRoot.slot]
	fallbackBefore := d.durableRoot.slotRecord[d.durableRoot.slot^1]
	rootsEqualBefore := d.commandWALCheckpointRootsEqualLocked(selectedBefore, fallbackBefore)
	d.durablePublishMu.Unlock()
	if rootsEqualBefore || selectedBefore.AppliedCommandLSN == fallbackBefore.AppliedCommandLSN {
		t.Fatalf("expected distinct selected and fallback roots before GC: selected=%+v fallback=%+v", selectedBefore, fallbackBefore)
	}

	// Ordinary GC (ConvergeFallback: false) marks gen1 deleted, leaves it
	// unpruned (hasUnprunedDeleted == true) while conservative durable pins hold
	// it, and MUST preserve the distinct older gen2 fallback root.
	if _, err := d.LeafGenerationGC(context.Background(), LeafGenerationGCOptions{}); err != nil {
		t.Fatalf("ordinary LeafGenerationGC with distinct fallback: %v", err)
	}

	d.durablePublishMu.Lock()
	selectedAfter := d.durableRoot.slotRecord[d.durableRoot.slot]
	fallbackAfter := d.durableRoot.slotRecord[d.durableRoot.slot^1]
	rootsEqualAfter := d.commandWALCheckpointRootsEqualLocked(selectedAfter, fallbackAfter)
	d.durablePublishMu.Unlock()
	if rootsEqualAfter {
		t.Fatalf("ordinary GC unexpectedly converged distinct fallback root: selected=%+v fallback=%+v", selectedAfter, fallbackAfter)
	}
	if selectedAfter != selectedBefore || fallbackAfter != fallbackBefore {
		t.Fatalf("ordinary GC mutated durable slots: before=(%+v,%+v) after=(%+v,%+v)", selectedBefore, fallbackBefore, selectedAfter, fallbackAfter)
	}
	if _, err := os.Stat(path2); err != nil {
		t.Fatalf("fallback-protected gen2 segment removed: %v", err)
	}
	if _, err := os.Stat(path3); err != nil {
		t.Fatalf("live gen3 segment removed: %v", err)
	}
	manifestBeforeRefresh := loadLeafGenerationManifestOrFatal(t, dir)
	foundDeletedGen1 := false
	for _, gen := range manifestBeforeRefresh.Generations {
		for _, fid := range gen.FileIDs {
			if fid == rawFileID1 && gen.State == leafGenerationStateDeleted {
				foundDeletedGen1 = true
			}
		}
	}
	if !foundDeletedGen1 {
		t.Fatalf("expected gen1 (file %d) to remain unpruned deleted while slots diverge, manifest=%+v", rawFileID1, manifestBeforeRefresh.Generations)
	}

	// Once the caller explicitly converges the fallback slot onto gen3, ordinary
	// GC drops conservative durable pins and reclaims gen1 while keeping live gen2/gen3.
	if err := d.RefreshCommandWALCheckpointFallback(); err != nil {
		t.Fatalf("RefreshCommandWALCheckpointFallback gen3: %v", err)
	}
	if _, err := d.LeafGenerationGC(context.Background(), LeafGenerationGCOptions{}); err != nil {
		t.Fatalf("ordinary LeafGenerationGC after fallback convergence: %v", err)
	}
	if err := waitForPathRemoval(path1, 5*time.Second); err != nil {
		t.Fatalf("waitForPathRemoval(%s): %v", path1, err)
	}
	if _, err := os.Stat(path2); err != nil {
		t.Fatalf("live gen2 segment removed: %v", err)
	}
	if _, err := os.Stat(path3); err != nil {
		t.Fatalf("live gen3 segment removed: %v", err)
	}
}

func TestLeafGenerationGC_RefreshDeletedOuterLeafSlotsAbortsOnConcurrentWriteWithoutOverwritingFallback(t *testing.T) {
	t.Run("command_wal_staged_lsn_advance", func(t *testing.T) {
		d, leafLog, _ := openCommandWALLeafGCTestDB(t)

		root := publishOrderedCollectionLeafKeys(t, d, 0, 0, 512, 'a', "cmd/g1")
		if err := d.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint gen1: %v", err)
		}
		if err := d.RefreshCommandWALCheckpointFallback(); err != nil {
			t.Fatalf("RefreshCommandWALCheckpointFallback gen1: %v", err)
		}
		if err := leafLog.rotateLeaf(); err != nil {
			t.Fatalf("rotateLeaf gen2: %v", err)
		}
		root = publishOrderedCollectionLeafKeys(t, d, root, 0, 256, 'b', "cmd/g2a")
		_ = publishOrderedCollectionLeafKeys(t, d, root, 256, 256, 'b', "cmd/g2b")
		if err := d.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint gen2: %v", err)
		}
		if err := d.RefreshCommandWALCheckpointFallback(); err != nil {
			t.Fatalf("RefreshCommandWALCheckpointFallback gen2: %v", err)
		}

		// Transition gen1 into State == deleted while both converged slots still
		// conservatively pin gen1 in their StableResourceSets.
		outcome, err := d.leafGenerationGCWithOutcome(context.Background(), LeafGenerationGCOptions{}, true)
		if err != nil {
			t.Fatalf("leafGenerationGCWithOutcome: %v", err)
		}
		if !outcome.hasUnprunedDeleted {
			t.Fatalf("expected hasUnprunedDeleted=true while conservative pins remain, outcome=%+v", outcome)
		}

		d.durablePublishMu.Lock()
		beforeSelected := d.durableRoot.slotRecord[d.durableRoot.slot]
		d.durablePublishMu.Unlock()

		var hookFired bool
		var injectedCommitSeq uint64
		var injectedLSN uint64
		d.testCommandWALAfterBuilderAcquireHook = func() {
			if hookFired {
				return
			}
			hookFired = true
			d.testCommandWALAfterBuilderAcquireHook = nil
			payload, err := commitlog.EncodeRawKVBatchPayload(nil)
			if err != nil {
				t.Errorf("EncodeRawKVBatchPayload: %v", err)
				return
			}
			intent, err := d.NewCommandWALIntent(commitlog.CommandKindRawKVBatch, commitlog.CommandScopeRawKV, commitlog.PayloadFormatRawKVBatchV1, payload)
			if err != nil {
				t.Errorf("NewCommandWALIntent: %v", err)
				return
			}
			injectedLSN, err = d.AppendStagedCommandWALIntent(intent, true)
			if err != nil {
				t.Errorf("AppendStagedCommandWALIntent: %v", err)
				return
			}
			if err := d.PublishStagedCommandWALNoop(intent, true); err != nil {
				t.Errorf("PublishStagedCommandWALNoop: %v", err)
				return
			}
			if st := d.State(); st != nil {
				injectedCommitSeq = st.CommitSeq
			}
		}
		defer func() { d.testCommandWALAfterBuilderAcquireHook = nil }()

		refreshed, err := d.refreshDurableRootSlotsForDeletedOuterLeafFilesWithMode(nil, false)
		if err != nil {
			t.Fatalf("refreshDurableRootSlotsForDeletedOuterLeafFilesWithMode: %v", err)
		}
		if !hookFired {
			t.Fatal("expected testCommandWALAfterBuilderAcquireHook to fire")
		}
		if refreshed {
			t.Fatal("expected refreshDurableRootSlotsForDeletedOuterLeafFilesWithMode to abort cleanly without publishing")
		}
		if d.rootPublication != nil && d.rootPublication.coordinator != nil {
			if err := d.rootPublication.coordinator.WaitThrough(context.Background(), injectedCommitSeq); err != nil {
				t.Fatalf("WaitThrough injected publish: %v", err)
			}
		}

		d.durablePublishMu.Lock()
		gotSelected := d.durableRoot.slotRecord[d.durableRoot.slot]
		gotFallback := d.durableRoot.slotRecord[d.durableRoot.slot^1]
		d.durablePublishMu.Unlock()
		if gotSelected.CommitSeq != injectedCommitSeq || gotSelected.AppliedCommandLSN != injectedLSN {
			t.Fatalf("unexpected selected slot after concurrent publish: got=%+v want commitSeq=%d lsn=%d", gotSelected, injectedCommitSeq, injectedLSN)
		}
		if gotFallback != beforeSelected {
			t.Fatalf("refresh overwrote older fallback slot after concurrent publish: got=%+v want=%+v", gotFallback, beforeSelected)
		}
	})

	t.Run("non_command_wal_distinct_root_write", func(t *testing.T) {
		dir := t.TempDir()
		d, err := Open(Options{
			Dir:                        dir,
			CommandWAL:                 false,
			Durability:                 DurabilityWALOnRelaxed,
			DisableBackgroundPrune:     true,
			IndexOuterLeavesInValueLog: true,
			IndexPackedValuePtr:        true,
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		leafLog := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
		leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
		d.SetLeafPageLog(leafLog)
		t.Cleanup(func() {
			_ = leafLog.Close()
			_ = d.Close()
		})

		root := publishOrderedCollectionLeafKeys(t, d, 0, 0, 512, 'a', "cmd/g1")
		if err := d.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint gen1: %v", err)
		}
		if err := d.refreshDurableRootFallback(); err != nil {
			t.Fatalf("refreshDurableRootFallback gen1: %v", err)
		}
		if err := leafLog.rotateLeaf(); err != nil {
			t.Fatalf("rotateLeaf gen2: %v", err)
		}
		root = publishOrderedCollectionLeafKeys(t, d, root, 0, 256, 'b', "cmd/g2a")
		_ = publishOrderedCollectionLeafKeys(t, d, root, 256, 256, 'b', "cmd/g2b")
		if err := d.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint gen2: %v", err)
		}
		if err := d.refreshDurableRootFallback(); err != nil {
			t.Fatalf("refreshDurableRootFallback gen2: %v", err)
		}

		outcome, err := d.leafGenerationGCWithOutcome(context.Background(), LeafGenerationGCOptions{}, true)
		if err != nil {
			t.Fatalf("leafGenerationGCWithOutcome: %v", err)
		}
		if !outcome.hasUnprunedDeleted {
			t.Fatalf("expected hasUnprunedDeleted=true while conservative pins remain, outcome=%+v", outcome)
		}
		if err := leafLog.rotateLeaf(); err != nil {
			t.Fatalf("rotateLeaf gen3: %v", err)
		}

		d.durablePublishMu.Lock()
		beforeSelected := d.durableRoot.slotRecord[d.durableRoot.slot]
		d.durablePublishMu.Unlock()

		var hookFired bool
		var injectedCommitSeq uint64
		var injectedUserRoot uint64
		d.testCommandWALAfterBuilderAcquireHook = func() {
			if hookFired {
				return
			}
			hookFired = true
			d.testCommandWALAfterBuilderAcquireHook = nil
			// Use non-sync Write here: the outer publishCommandWALRootsWithConvergence
			// already holds a coordinator builder token, so a synchronous WaitThrough
			// inside this hook would wait for the outer builder to finish.
			b := d.NewBatch()
			val := bytes.Repeat([]byte{'c'}, 32)
			for i := 0; i < 64; i++ {
				if err := b.Set([]byte(fmt.Sprintf("k-%04d", i)), val); err != nil {
					t.Errorf("Set k-%04d: %v", i, err)
					_ = b.Close()
					return
				}
			}
			if err := b.Write(); err != nil {
				t.Errorf("Write: %v", err)
				_ = b.Close()
				return
			}
			if err := b.Close(); err != nil {
				t.Errorf("Close batch: %v", err)
				return
			}
			if st := d.State(); st != nil {
				injectedCommitSeq = st.CommitSeq
				injectedUserRoot = st.RootPageID
			}
		}
		defer func() { d.testCommandWALAfterBuilderAcquireHook = nil }()

		refreshed, err := d.refreshDurableRootSlotsForDeletedOuterLeafFilesWithMode(nil, false)
		if err != nil {
			t.Fatalf("refreshDurableRootSlotsForDeletedOuterLeafFilesWithMode: %v", err)
		}
		if !hookFired {
			t.Fatal("expected testCommandWALAfterBuilderAcquireHook to fire")
		}
		if refreshed {
			t.Fatal("expected refreshDurableRootSlotsForDeletedOuterLeafFilesWithMode to abort cleanly without publishing")
		}
		if d.rootPublication != nil && d.rootPublication.coordinator != nil {
			if err := d.rootPublication.coordinator.WaitThrough(context.Background(), injectedCommitSeq); err != nil {
				t.Fatalf("WaitThrough concurrent write: %v", err)
			}
		}

		d.durablePublishMu.Lock()
		gotSelected := d.durableRoot.slotRecord[d.durableRoot.slot]
		gotFallback := d.durableRoot.slotRecord[d.durableRoot.slot^1]
		d.durablePublishMu.Unlock()
		if gotSelected.CommitSeq != injectedCommitSeq || gotSelected.UserRootPageID != injectedUserRoot || gotSelected.UserRootPageID == beforeSelected.UserRootPageID {
			t.Fatalf("unexpected selected slot after concurrent write: got=%+v want commitSeq=%d userRoot=%d (before=%d)", gotSelected, injectedCommitSeq, injectedUserRoot, beforeSelected.UserRootPageID)
		}
		if gotFallback != beforeSelected {
			t.Fatalf("refresh overwrote distinct older fallback root after concurrent write: got=%+v want=%+v", gotFallback, beforeSelected)
		}
	})
}
