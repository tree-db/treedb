package db

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"treedb.dev/engine/page"
	"treedb.dev/internal/valuelog"
)

type multiLaneActiveWriterTestLog struct {
	LeafPageLog
	extra []LeafPageLogSegment
}

func (l *multiLaneActiveWriterTestLog) CurrentLeafPageLogSegmentsSnapshot() ([]LeafPageLogSegment, error) {
	base, err := leafPageLogCurrentSegments(l.LeafPageLog)
	if err != nil {
		return nil, err
	}
	out := make([]LeafPageLogSegment, 0, len(base)+len(l.extra))
	out = append(out, base...)
	out = append(out, l.extra...)
	return out, nil
}

func TestLeafGenerationPlan_ExcludesActiveMultiLaneWriters(t *testing.T) {
	db, leafLog := openLeafGenerationGCTestDB(t)

	// Gen 1 (file1): written first, later marked sealed in manifest but kept
	// active in a simulated multi-lane leafPageLog writer.
	writeLeafGenerationKeys(t, db, "lane1", 1024, 'a')
	path1, fileID1 := currentLeafSegmentOrFatal(t, leafLog)
	rawFileID1 := page.ValueLogSegmentID(fileID1)

	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf 1->2: %v", err)
	}
	// Gen 2 (file2): sealed and NOT an active writer; give it dead bytes in gen 3.
	writeLeafGenerationKeys(t, db, "lane2", 1024, 'b')
	_, fileID2 := currentLeafSegmentOrFatal(t, leafLog)
	rawFileID2 := page.ValueLogSegmentID(fileID2)

	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf 2->3: %v", err)
	}
	// Gen 3 (file3): current writable generation; overwrite half of gen 1 and gen 2
	// so both gen 1 and gen 2 have dead bytes.
	writeLeafGenerationKeyRange(t, db, "lane1", 0, 512, 'c')
	writeLeafGenerationKeyRange(t, db, "lane2", 0, 512, 'd')
	_, fileID3 := currentLeafSegmentOrFatal(t, leafLog)
	rawFileID3 := page.ValueLogSegmentID(fileID3)

	manifest := loadLeafGenerationManifestOrFatal(t, db.dir)
	gen1 := findLeafGenerationByFileID(t, manifest, rawFileID1)
	gen2 := findLeafGenerationByFileID(t, manifest, rawFileID2)
	gen3 := findLeafGenerationByFileID(t, manifest, rawFileID3)
	if gen1.State != leafGenerationStateSealed {
		t.Fatalf("gen1 state=%q, want %q", gen1.State, leafGenerationStateSealed)
	}
	if gen2.State != leafGenerationStateSealed {
		t.Fatalf("gen2 state=%q, want %q", gen2.State, leafGenerationStateSealed)
	}
	if gen3.State != leafGenerationStateWritable {
		t.Fatalf("gen3 state=%q, want %q", gen3.State, leafGenerationStateWritable)
	}

	// Simulate multi-lane writer where file1 is still an active append target
	// even though manifest marked gen1 as sealed.
	origLog := db.leafPageLog
	db.leafPageLog = &multiLaneActiveWriterTestLog{
		LeafPageLog: origLog,
		extra: []LeafPageLogSegment{
			{Path: path1, FileID: fileID1},
		},
	}
	defer func() { db.leafPageLog = origLog }()

	// 1. Normal dead-ratio plan must exclude gen1 (active_writer), keep gen3 as
	// writable_generation, and select gen2.
	plan, err := db.LeafGenerationPlan(context.Background(), LeafGenerationPlanOptions{})
	if err != nil {
		t.Fatalf("LeafGenerationPlan: %v", err)
	}
	entry1 := findLeafGenerationPlanEntry(t, plan, gen1.GenerationID)
	if entry1.Eligible || entry1.WholeGenerationGCEligible {
		t.Fatalf("active writer gen1 must not be eligible: %+v", entry1)
	}
	if got, want := entry1.SkipReason, leafGenerationPlanSkipActiveWriter; got != want {
		t.Fatalf("gen1 SkipReason=%q, want %q", got, want)
	}
	if slices.Contains(plan.CandidateGenerationIDs, gen1.GenerationID) {
		t.Fatalf("active writer gen1 unexpectedly in CandidateGenerationIDs=%v", plan.CandidateGenerationIDs)
	}
	entry2 := findLeafGenerationPlanEntry(t, plan, gen2.GenerationID)
	if !entry2.Eligible {
		t.Fatalf("non-active sealed gen2 should be eligible: %+v", entry2)
	}
	entry3 := findLeafGenerationPlanEntry(t, plan, gen3.GenerationID)
	if entry3.Eligible {
		t.Fatalf("writable gen3 should not be eligible: %+v", entry3)
	}
	if got, want := entry3.SkipReason, leafGenerationPlanSkipWritableGeneration; got != want {
		t.Fatalf("gen3 SkipReason=%q, want %q", got, want)
	}

	// 2. Force must still exclude active writer gen1.
	forced, err := db.LeafGenerationPlan(context.Background(), LeafGenerationPlanOptions{Force: true})
	if err != nil {
		t.Fatalf("LeafGenerationPlan(Force): %v", err)
	}
	forcedEntry1 := findLeafGenerationPlanEntry(t, forced, gen1.GenerationID)
	if forcedEntry1.Eligible || forcedEntry1.SkipReason != leafGenerationPlanSkipActiveWriter {
		t.Fatalf("forced gen1=%+v, want ineligible with SkipReason=%q", forcedEntry1, leafGenerationPlanSkipActiveWriter)
	}
	if slices.Contains(forced.CandidateGenerationIDs, gen1.GenerationID) {
		t.Fatalf("forced CandidateGenerationIDs unexpectedly includes active writer gen1: %v", forced.CandidateGenerationIDs)
	}

	// 3. Whole-generation GC eligibility must also be false for an active writer
	// even when all its live pages are overwritten.
	writeLeafGenerationKeyRange(t, db, "lane1", 512, 1024, 'e')
	planAllDead, err := db.LeafGenerationPlan(context.Background(), LeafGenerationPlanOptions{})
	if err != nil {
		t.Fatalf("LeafGenerationPlan(all dead): %v", err)
	}
	allDeadEntry1 := findLeafGenerationPlanEntry(t, planAllDead, gen1.GenerationID)
	if allDeadEntry1.Eligible || allDeadEntry1.WholeGenerationGCEligible {
		t.Fatalf("all-dead active writer gen1 must not be pack or GC eligible: %+v", allDeadEntry1)
	}
	if got, want := allDeadEntry1.SkipReason, leafGenerationPlanSkipActiveWriter; got != want {
		t.Fatalf("all-dead gen1 SkipReason=%q, want %q", got, want)
	}
}

func TestLeafGenerationPlan_SmallGenConsolidationAndCodecUpgradeSkipActiveWriters(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
		LeafPrefixCompression:      true,
		IndexColumnarLeaves:        true,
		IndexPackedValuePtr:        true,
		ValueLog: ValueLogOptions{
			Compression:        ValueLogCompressionBlock,
			BlockCodec:         ValueLogBlockZSTD,
			AllowOuterLeafZSTD: false,
			PointerThreshold:   512,
		},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer closeNoErr(t, db)

	leafLog := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
	defer func() {
		if err := leafLog.Close(); err != nil {
			t.Fatalf("leafLog Close: %v", err)
		}
	}()
	leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
	leafLog.blockCompression = true
	leafLog.blockCodec = valuelog.BlockCodecZSTD
	leafLog.leafBlockCodec = valuelog.BlockCodecMinLZ
	db.SetLeafPageLog(leafLog)

	// Gen 1 (file1): sealed with 0 dead bytes, small size, fast MinLZ frames, and
	// still held open as an active multi-lane writer.
	writeLeafGenerationKeys(t, db, "small1", 1024, 'a')
	path1, fileID1 := currentLeafSegmentOrFatal(t, leafLog)
	rawFileID1 := page.ValueLogSegmentID(fileID1)

	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf 1->2: %v", err)
	}
	// Gen 2 (file2): sealed with 0 dead bytes, small size, fast MinLZ frames,
	// NOT an active writer.
	writeLeafGenerationKeys(t, db, "small2", 1024, 'b')
	_, fileID2 := currentLeafSegmentOrFatal(t, leafLog)
	rawFileID2 := page.ValueLogSegmentID(fileID2)

	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf 2->3: %v", err)
	}
	// Gen 3 (file3): current writable generation.
	writeLeafGenerationKeys(t, db, "small3", 64, 'c')

	manifest := loadLeafGenerationManifestOrFatal(t, db.dir)
	gen1 := findLeafGenerationByFileID(t, manifest, rawFileID1)
	gen2 := findLeafGenerationByFileID(t, manifest, rawFileID2)
	if gen1.State != leafGenerationStateSealed || gen2.State != leafGenerationStateSealed {
		t.Fatalf("expected gen1 and gen2 sealed, got %q and %q", gen1.State, gen2.State)
	}

	origLog := db.leafPageLog
	db.leafPageLog = &multiLaneActiveWriterTestLog{
		LeafPageLog: origLog,
		extra: []LeafPageLogSegment{
			{Path: path1, FileID: fileID1},
		},
	}
	defer func() { db.leafPageLog = origLog }()

	// Small-generation consolidation must skip active writer gen1 (even when
	// standaloneCount=1 would otherwise consolidate a single small sealed gen).
	planConsol, err := db.LeafGenerationPlan(context.Background(), LeafGenerationPlanOptions{
		consolidateSmallGenerationMinBytes:        1,
		consolidateSmallGenerationMaxBytes:        64 << 20,
		consolidateSmallGenerationMinCount:        1,
		consolidateSmallGenerationStandaloneCount: 1,
	})
	if err != nil {
		t.Fatalf("LeafGenerationPlan(consolidation): %v", err)
	}
	consolEntry1 := findLeafGenerationPlanEntry(t, planConsol, gen1.GenerationID)
	if consolEntry1.Eligible || consolEntry1.SkipReason != leafGenerationPlanSkipActiveWriter {
		t.Fatalf("consolidation gen1=%+v, want ineligible active_writer", consolEntry1)
	}
	if slices.Contains(planConsol.CandidateGenerationIDs, gen1.GenerationID) {
		t.Fatalf("consolidation unexpectedly included active writer gen1: %v", planConsol.CandidateGenerationIDs)
	}
	consolEntry2 := findLeafGenerationPlanEntry(t, planConsol, gen2.GenerationID)
	if !consolEntry2.Eligible {
		t.Fatalf("consolidation should still select non-active small sealed gen2: %+v", consolEntry2)
	}

	// Codec-upgrade probing must also skip active writer gen1.
	planCodec, err := db.LeafGenerationPlan(context.Background(), LeafGenerationPlanOptions{
		repackCodecUpgradeToZSTD: true,
	})
	if err != nil {
		t.Fatalf("LeafGenerationPlan(codec upgrade): %v", err)
	}
	codecEntry1 := findLeafGenerationPlanEntry(t, planCodec, gen1.GenerationID)
	if codecEntry1.Eligible || codecEntry1.CodecUpgradeEligible || codecEntry1.SkipReason != leafGenerationPlanSkipActiveWriter {
		t.Fatalf("codec upgrade gen1=%+v, want ineligible active_writer", codecEntry1)
	}
	if slices.Contains(planCodec.CandidateGenerationIDs, gen1.GenerationID) {
		t.Fatalf("codec upgrade unexpectedly included active writer gen1: %v", planCodec.CandidateGenerationIDs)
	}
}

func TestLeafGenerationGC_RemovesCompanionAndOrphanedLenidxSidecars(t *testing.T) {
	db, leafLog := openLeafGenerationGCTestDB(t)

	writeLeafGenerationKeys(t, db, "gc", 1024, 'a')
	path1, fileID1 := currentLeafSegmentOrFatal(t, leafLog)
	rawFileID1 := page.ValueLogSegmentID(fileID1)
	lenidx1 := path1 + leafGenerationRecordLengthIndexSuffix

	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf: %v", err)
	}
	// Overwrite every key so gen 1 is completely dead.
	writeLeafGenerationKeys(t, db, "gc", 1024, 'b')
	path2, _ := currentLeafSegmentOrFatal(t, leafLog)
	lenidx2 := path2 + leafGenerationRecordLengthIndexSuffix

	// Ensure companion .lenidx files exist for both gen 1 and gen 2, plus an
	// orphaned .lenidx whose .log does not exist on disk and is not in manifest.
	if _, err := os.Stat(lenidx1); os.IsNotExist(err) {
		if err := os.WriteFile(lenidx1, []byte("TLGI-test-1"), 0o644); err != nil {
			t.Fatalf("write lenidx1: %v", err)
		}
	}
	if _, err := os.Stat(lenidx2); os.IsNotExist(err) {
		if err := os.WriteFile(lenidx2, []byte("TLGI-test-2"), 0o644); err != nil {
			t.Fatalf("write lenidx2: %v", err)
		}
	}
	orphanPath1 := filepath.Join(LeafLogDirPath(db.dir), "value-l255-999999.log"+leafGenerationRecordLengthIndexSuffix)
	if err := os.WriteFile(orphanPath1, []byte("TLGI-orphan-1"), 0o644); err != nil {
		t.Fatalf("write orphan lenidx 1: %v", err)
	}

	// Dry-run must not delete companion or orphaned .lenidx files.
	if _, err := db.LeafGenerationGC(context.Background(), LeafGenerationGCOptions{DryRun: true}); err != nil {
		t.Fatalf("LeafGenerationGC(DryRun): %v", err)
	}
	if _, err := os.Stat(lenidx1); err != nil {
		t.Fatalf("DryRun removed companion lenidx1: %v", err)
	}
	if _, err := os.Stat(orphanPath1); err != nil {
		t.Fatalf("DryRun removed orphan lenidx1: %v", err)
	}

	// Destructive GC must delete gen1 .log, its companion .lenidx, and the orphan .lenidx,
	// while preserving gen2 .log and its .lenidx.
	stats, err := db.LeafGenerationGC(context.Background(), LeafGenerationGCOptions{ConvergeFallback: true})
	if err != nil {
		t.Fatalf("LeafGenerationGC: %v", err)
	}
	if stats.GenerationsDeleted == 0 || stats.FilesDeleted == 0 {
		t.Fatalf("expected gen1 to be deleted, stats=%+v", stats)
	}
	if err := waitForPathRemoval(path1, 5*time.Second); err != nil {
		t.Fatalf("gen1 .log %s was not removed: %v", path1, err)
	}
	if _, err := os.Stat(lenidx1); !os.IsNotExist(err) {
		t.Fatalf("companion lenidx1 %s still present after GC (err=%v)", lenidx1, err)
	}
	if _, err := os.Stat(orphanPath1); !os.IsNotExist(err) {
		t.Fatalf("orphan lenidx %s still present after GC (err=%v)", orphanPath1, err)
	}
	if _, err := os.Stat(path2); err != nil {
		t.Fatalf("live gen2 .log %s was unexpectedly removed: %v", path2, err)
	}
	if _, err := os.Stat(lenidx2); err != nil {
		t.Fatalf("live gen2 .lenidx %s was unexpectedly removed: %v", lenidx2, err)
	}
	db.leafGenerationRecordLengthMu.RLock()
	_, cachedDead := db.leafGenerationRecordLengthByFile[rawFileID1]
	db.leafGenerationRecordLengthMu.RUnlock()
	if cachedDead {
		t.Fatalf("expected rawFileID1=%d to be evicted from leafGenerationRecordLengthByFile", rawFileID1)
	}

	// Also verify the fast-path in prepareLeafGenerationGCScan (when only the
	// current writable generation exists) still sweeps orphaned .lenidx files.
	orphanPath2 := filepath.Join(LeafLogDirPath(db.dir), "value-l255-999998.log"+leafGenerationRecordLengthIndexSuffix)
	if err := os.WriteFile(orphanPath2, []byte("TLGI-orphan-2"), 0o644); err != nil {
		t.Fatalf("write orphan lenidx 2: %v", err)
	}
	if _, err := db.LeafGenerationGC(context.Background(), LeafGenerationGCOptions{}); err != nil {
		t.Fatalf("LeafGenerationGC(fast path): %v", err)
	}
	if _, err := os.Stat(orphanPath2); !os.IsNotExist(err) {
		t.Fatalf("orphan lenidx %s still present after fast-path GC (err=%v)", orphanPath2, err)
	}
	if _, err := os.Stat(lenidx2); err != nil {
		t.Fatalf("live gen2 .lenidx %s was removed by fast-path GC: %v", lenidx2, err)
	}
}

func TestLeafGenerationPlan_ConcurrentSetLeafPageLogRace(t *testing.T) {
	db, leafLog := openLeafGenerationGCTestDB(t)

	writeLeafGenerationKeys(t, db, "race", 512, 'a')
	path1, fileID1 := currentLeafSegmentOrFatal(t, leafLog)
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf: %v", err)
	}
	writeLeafGenerationKeyRange(t, db, "race", 0, 256, 'b')

	wrappedLog := &multiLaneActiveWriterTestLog{
		LeafPageLog: leafLog,
		extra: []LeafPageLogSegment{
			{Path: path1, FileID: fileID1},
		},
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			if i%2 == 0 {
				db.SetLeafPageLog(wrappedLog)
			} else {
				db.SetLeafPageLog(leafLog)
			}
		}
	}()

	for i := 0; i < 64; i++ {
		if _, err := db.LeafGenerationPlan(context.Background(), LeafGenerationPlanOptions{}); err != nil {
			close(stop)
			wg.Wait()
			t.Fatalf("LeafGenerationPlan iter %d: %v", i, err)
		}
	}
	close(stop)
	wg.Wait()
	db.SetLeafPageLog(leafLog)
}
