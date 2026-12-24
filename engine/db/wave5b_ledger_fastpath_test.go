package db

import (
	"bytes"
	"context"
	"sync/atomic"
	"testing"
	"time"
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

func TestValueLogRewriteChunkPlan_YoungSegmentUsesLedgerAgeBlockedFastPath(t *testing.T) {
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
	seg1ID := ptrs1[0].FileID
	seg2ID := ptrs2[0].FileID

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

	set := db.valueLogManager.CurrentSetNoRefresh()
	size1 := fileSize(set.Files[seg1ID])
	size2 := fileSize(set.Files[seg2ID])
	_ = db.valueLogManager.Release(set)
	if size1 <= 100 || size2 <= 0 {
		t.Fatalf("unexpected segment sizes: seg1=%d seg2=%d", size1, size2)
	}

	var directCalls atomic.Int64
	hook := func(got *DB) {
		if got == db {
			directCalls.Add(1)
		}
	}
	testCollectValueLogLiveBytesByChunkDirectHook.Store(&hook)
	t.Cleanup(func() { testCollectValueLogLiveBytesByChunkDirectHook.Store(nil) })

	// 1. Cold ledger: ValueLogRewriteChunkPlan runs 1 direct walk and seeds
	// valueLogSegmentLedger with liveBytesValid=true.
	if ledger := db.valueLogSegmentLedger(); ledger != nil {
		ledger.invalidate()
	}
	ctx := context.Background()
	chunkBytes := int64(1 << 20)
	planOpts := ValueLogRewriteOnlineOptions{
		MinSegmentStaleBytes: 64,
		MinSegmentAge:        time.Hour,
	}
	directCalls.Store(0)
	planCold, err := db.ValueLogRewriteChunkPlan(ctx, planOpts, chunkBytes)
	if err != nil {
		t.Fatalf("cold ValueLogRewriteChunkPlan: %v", err)
	}
	if got := directCalls.Load(); got != 1 {
		t.Fatalf("cold chunk plan direct walk calls=%d want 1", got)
	}
	if planCold.AgeBlockedChunks != 1 || planCold.AgeBlockedBytesTotal != size1 || planCold.AgeBlockedMinRemainingAge <= 0 {
		t.Fatalf("cold age-blocked stats mismatch: %+v (want chunks=1 bytes=%d)", planCold, size1)
	}

	// 2. Warm ledger (seeded by the cold chunk plan!): even with MinSegmentAge
	// set and seg1 younger than MinSegmentAge, ValueLogRewriteChunkPlan must
	// skip the direct outer-leaf walk and still return exact AgeBlocked* stats.
	directCalls.Store(0)
	planWarm, err := db.ValueLogRewriteChunkPlan(ctx, planOpts, chunkBytes)
	if err != nil {
		t.Fatalf("warm ValueLogRewriteChunkPlan: %v", err)
	}
	if got := directCalls.Load(); got != 0 {
		t.Fatalf("warm chunk plan with young segment direct walk calls=%d want 0", got)
	}
	if planWarm.ChunksSelected != 0 {
		t.Fatalf("warm ChunksSelected=%d want 0", planWarm.ChunksSelected)
	}
	if planWarm.AgeBlockedChunks != planCold.AgeBlockedChunks ||
		planWarm.AgeBlockedBytesTotal != planCold.AgeBlockedBytesTotal ||
		planWarm.AgeBlockedBytesLive != planCold.AgeBlockedBytesLive ||
		planWarm.AgeBlockedBytesStale != planCold.AgeBlockedBytesStale ||
		planWarm.AgeBlockedMinRemainingAge <= 0 {
		t.Fatalf("warm age-blocked stats mismatch: got %+v want chunks=%d total=%d live=%d stale=%d",
			planWarm, planCold.AgeBlockedChunks, planCold.AgeBlockedBytesTotal, planCold.AgeBlockedBytesLive, planCold.AgeBlockedBytesStale)
	}

	// 3. Verify compactStorageSharedAudit also hits both ledgers when passed
	// current snapshot protected roots (simulating CachingDB).
	curState := db.state.Load()
	if ledger := db.leafGenerationLedger(); ledger != nil {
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

	in1, _, _, err := db.compactStorageSharedAudit(ctx, csOpts, nil)
	if err != nil {
		t.Fatalf("cold compactStorageSharedAudit: %v", err)
	}
	in1.close()
	if got := auditScans.Load(); got != 1 {
		t.Fatalf("cold audit scans=%d want 1", got)
	}

	auditScans.Store(0)
	in2, _, _, err := db.compactStorageSharedAudit(ctx, csOpts, nil)
	if err != nil {
		t.Fatalf("warm compactStorageSharedAudit: %v", err)
	}
	in2.close()
	if got := auditScans.Load(); got != 0 {
		t.Fatalf("warm audit with current protected roots scans=%d want 0 (ledger miss)", got)
	}
}

func TestValueLogRewriteChunkPlan_CrossChunkRecordColdWarmParity(t *testing.T) {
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

	// Sealed segment 1 has two live records where record 0 (~1500B) crosses the
	// 1024B chunk boundary into chunk 1 and record 1 (~500B) finishes chunk 1.
	// Active segment 2 has one live ~1500B record crossing the 1024B boundary.
	ptrs1 := appendPointersInNewSegment(t, dir, 0, 1, 263_000, 2, func(i int) []byte {
		if i == 0 {
			return bytes.Repeat([]byte("x"), 1500)
		}
		return bytes.Repeat([]byte("y"), 500)
	})
	ptrs2 := appendPointersInNewSegment(t, dir, 0, 2, 263_100, 1, func(int) []byte {
		return bytes.Repeat([]byte("z"), 1500)
	})

	b := db.NewBatch().(*Batch)
	if err := b.SetPointer([]byte("s1-r0"), ptrs1[0]); err != nil {
		t.Fatalf("set s1-r0: %v", err)
	}
	if err := b.SetPointer([]byte("s1-r1"), ptrs1[1]); err != nil {
		t.Fatalf("set s1-r1: %v", err)
	}
	if err := b.SetPointer([]byte("s2-r0"), ptrs2[0]); err != nil {
		t.Fatalf("set s2-r0: %v", err)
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

	var directCalls atomic.Int64
	hook := func(got *DB) {
		if got == db {
			directCalls.Add(1)
		}
	}
	testCollectValueLogLiveBytesByChunkDirectHook.Store(&hook)
	t.Cleanup(func() { testCollectValueLogLiveBytesByChunkDirectHook.Store(nil) })

	ctx := context.Background()
	const chunkBytes = int64(1024)

	checkParity := func(name string, planOpts ValueLogRewriteOnlineOptions, wantAgeBlocked bool) {
		t.Helper()
		if ledger := db.valueLogSegmentLedger(); ledger != nil {
			ledger.invalidate()
		}
		directCalls.Store(0)
		cold, err := db.ValueLogRewriteChunkPlan(ctx, planOpts, chunkBytes)
		if err != nil {
			t.Fatalf("%s cold ValueLogRewriteChunkPlan: %v", name, err)
		}
		if got := directCalls.Load(); got != 1 {
			t.Fatalf("%s cold direct walk calls=%d want 1", name, got)
		}

		directCalls.Store(0)
		warm, err := db.ValueLogRewriteChunkPlan(ctx, planOpts, chunkBytes)
		if err != nil {
			t.Fatalf("%s warm ValueLogRewriteChunkPlan: %v", name, err)
		}
		if got := directCalls.Load(); got != 0 {
			t.Fatalf("%s warm direct walk calls=%d want 0", name, got)
		}

		if cold.BytesTotal != warm.BytesTotal || cold.BytesLive != warm.BytesLive || cold.BytesStale != warm.BytesStale {
			t.Fatalf("%s overall bytes mismatch: cold=(total=%d live=%d stale=%d) warm=(total=%d live=%d stale=%d)",
				name, cold.BytesTotal, cold.BytesLive, cold.BytesStale, warm.BytesTotal, warm.BytesLive, warm.BytesStale)
		}
		if cold.BytesStale != 0 || warm.BytesStale != 0 {
			t.Fatalf("%s expected zero stale bytes for fully-live cross-chunk records: cold=%d warm=%d", name, cold.BytesStale, warm.BytesStale)
		}
		if cold.ChunksSelected != 0 || warm.ChunksSelected != 0 {
			t.Fatalf("%s expected 0 selected chunks for fully-live segments: cold=%d warm=%d", name, cold.ChunksSelected, warm.ChunksSelected)
		}
		if cold.AgeBlockedChunks != warm.AgeBlockedChunks ||
			cold.AgeBlockedBytesTotal != warm.AgeBlockedBytesTotal ||
			cold.AgeBlockedBytesLive != warm.AgeBlockedBytesLive ||
			cold.AgeBlockedBytesStale != warm.AgeBlockedBytesStale {
			t.Fatalf("%s age-blocked mismatch: cold=(chunks=%d total=%d live=%d stale=%d) warm=(chunks=%d total=%d live=%d stale=%d)",
				name,
				cold.AgeBlockedChunks, cold.AgeBlockedBytesTotal, cold.AgeBlockedBytesLive, cold.AgeBlockedBytesStale,
				warm.AgeBlockedChunks, warm.AgeBlockedBytesTotal, warm.AgeBlockedBytesLive, warm.AgeBlockedBytesStale)
		}
		if wantAgeBlocked && (warm.AgeBlockedChunks < 2 || warm.AgeBlockedBytesStale != 0) {
			t.Fatalf("%s expected >=2 fully-live age-blocked chunks, got chunks=%d stale=%d", name, warm.AgeBlockedChunks, warm.AgeBlockedBytesStale)
		}
	}

	// 1. Young multi-chunk sealed segment + active cross-chunk segment.
	checkParity("young_cross_chunk", ValueLogRewriteOnlineOptions{
		MinSegmentStaleBytes: 64,
		MinSegmentAge:        time.Hour,
	}, true)

	// 2. Mature multi-chunk sealed segment + active cross-chunk segment.
	checkParity("mature_cross_chunk", ValueLogRewriteOnlineOptions{
		MinSegmentStaleBytes: 64,
	}, false)
}

func TestValueLogRewriteChunkPlan_SkipsContinuationOnlyChunkAndChargesStartBudget(t *testing.T) {
	t.Run("continuation_only_chunk_skipped_and_falls_back_to_segment", func(t *testing.T) {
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
			_ = leafLog.Close()
			_ = db.Close()
		})

		// Segment 1 (chunkBytes=1024):
		// - Record 0 (live, ~1200B) starts at offset 0 (chunk 0) and continues ~176B into chunk 1.
		// - Record 1 (dead, ~800B) sits in chunk 1, making chunk 1 ~80% stale with NO live record starting in chunk 1.
		ptrs1 := appendPointersInNewSegment(t, dir, 0, 1, 264_000, 2, func(i int) []byte {
			if i == 0 {
				return bytes.Repeat([]byte("a"), 1200)
			}
			return bytes.Repeat([]byte("b"), 800)
		})
		ptrs2 := appendPointersInNewSegment(t, dir, 0, 2, 264_100, 1, func(int) []byte {
			return bytes.Repeat([]byte("c"), 512)
		})

		b := db.NewBatch().(*Batch)
		if err := b.SetPointer([]byte("live-r0"), ptrs1[0]); err != nil {
			t.Fatalf("set live-r0: %v", err)
		}
		if err := b.SetPointer([]byte("active-r0"), ptrs2[0]); err != nil {
			t.Fatalf("set active-r0: %v", err)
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

		plan, err := db.ValueLogRewriteChunkPlan(context.Background(), ValueLogRewriteOnlineOptions{
			MinSegmentStaleRatio: 0.30,
			MinSegmentStaleBytes: 512,
		}, 1024)
		if err != nil {
			t.Fatalf("ValueLogRewriteChunkPlan: %v", err)
		}
		if plan.ChunksSelected != 0 {
			t.Fatalf("continuation-only chunk must not be selected: got %+v", plan.SourceChunks)
		}
		if !plan.SegmentFallbackPossible || plan.SegmentFallbackPlan == nil || len(plan.SegmentFallbackPlan.SourceFileIDs) == 0 {
			t.Fatalf("expected segment fallback when only continuation chunk met stale threshold: %+v", plan)
		}
	})

	t.Run("max_source_bytes_charges_full_cross_chunk_record", func(t *testing.T) {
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
			_ = leafLog.Close()
			_ = db.Close()
		})

		// Segment 1 (chunkBytes=2048):
		// - Record 0 (dead, ~1100B) in chunk 0 [0, 1100)
		// - Record 1 (live, ~1800B) starts in chunk 0 (~948B in chunk 0, ~852B continuing into chunk 1)
		// - Record 2 (dead, ~1200B) in chunk 1
		// Segment 2 (chunkBytes=2048):
		// - Record 0 (dead, ~1000B) + Record 1 (live, ~900B) in chunk 0
		// Segment 3 keeps lane 0 active.
		ptrs1 := appendPointersInNewSegment(t, dir, 0, 1, 265_000, 3, func(i int) []byte {
			switch i {
			case 0:
				return bytes.Repeat([]byte("d"), 1100)
			case 1:
				return bytes.Repeat([]byte("l"), 1800)
			default:
				return bytes.Repeat([]byte("e"), 1200)
			}
		})
		ptrs2 := appendPointersInNewSegment(t, dir, 0, 2, 265_100, 2, func(i int) []byte {
			if i == 0 {
				return bytes.Repeat([]byte("f"), 1000)
			}
			return bytes.Repeat([]byte("g"), 900)
		})
		ptrs3 := appendPointersInNewSegment(t, dir, 0, 3, 265_200, 1, func(int) []byte {
			return bytes.Repeat([]byte("h"), 512)
		})

		b := db.NewBatch().(*Batch)
		if err := b.SetPointer([]byte("s1-live"), ptrs1[1]); err != nil {
			t.Fatalf("set s1-live: %v", err)
		}
		if err := b.SetPointer([]byte("s2-live"), ptrs2[1]); err != nil {
			t.Fatalf("set s2-live: %v", err)
		}
		if err := b.SetPointer([]byte("s3-active"), ptrs3[0]); err != nil {
			t.Fatalf("set s3-active: %v", err)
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

		// Chunk 0 of seg1 has ~948B overlap live in chunk 0, but its starting
		// record is ~1800B full physical bytes. Chunk 0 of seg2 has ~900B live.
		// With MaxSourceBytes=2100, overlap accounting would admit both (~948+900=1848 <= 2100),
		// whereas start-record accounting charges ~1800B for seg1 chunk 0 so adding seg2 (~2700 > 2100)
		// must be rejected (admitting only 1 chunk).
		plan, err := db.ValueLogRewriteChunkPlan(context.Background(), ValueLogRewriteOnlineOptions{
			MinSegmentStaleRatio: 0.30,
			MinSegmentStaleBytes: 512,
			MaxSourceBytes:       2100,
		}, 2048)
		if err != nil {
			t.Fatalf("ValueLogRewriteChunkPlan: %v", err)
		}
		if plan.ChunksSelected != 1 {
			t.Fatalf("expected MaxSourceBytes=2100 to admit only 1 chunk (charging full cross-chunk record ~1800B), got %d: %+v",
				plan.ChunksSelected, plan.SourceChunks)
		}
	})
}
