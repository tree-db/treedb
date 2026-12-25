package db

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"reflect"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/valuelog"
)

func e6InvalidateAllMaintenanceCachesAndLedgers(d *DB) {
	if d == nil {
		return
	}
	d.clearLeafGenerationReachabilityCaches()
	clearRewritePlanLiveBytesCacheForTest(d)
	if d.valueLogRefTracker != nil {
		d.valueLogRefTracker.invalidate()
	}
	if l := d.existingLeafGenerationLedger(); l != nil {
		l.invalidate()
	}
	if l := d.existingValueLogSegmentLedger(); l != nil {
		l.invalidate()
	}
}

func e6InstallCountingLeafVlogSet(
	t *testing.T,
	d *DB,
	wrapRawFileID func(rawFileID uint32) bool,
) map[uint32]*countingPrefixReaderAt {
	t.Helper()
	ctx := context.Background()
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	origMgr := d.valueLogManager
	origSet := origMgr.CurrentSetNoRefresh()
	if origSet == nil {
		t.Fatal("CurrentSetNoRefresh returned nil")
	}
	defer func() { _ = origMgr.Release(origSet) }()

	mgrDir := t.TempDir()
	newMgr, err := valuelog.NewManager(mgrDir)
	if err != nil {
		t.Fatalf("valuelog.NewManager: %v", err)
	}

	counters := make(map[uint32]*countingPrefixReaderAt)
	for id, f := range origSet.Files {
		if f == nil || f.Path == "" {
			continue
		}
		if d.isLeafLogValueFile(id, f) {
			rawID := page.ValueLogSegmentID(id)
			fidx, err := scanLeafGenerationFrameIndexWithContext(ctx, f, nil)
			if err != nil {
				_ = newMgr.Close()
				t.Fatalf("scanLeafGenerationFrameIndexWithContext(raw=%d): %v", rawID, err)
			}
			if wrapRawFileID == nil || wrapRawFileID(rawID) {
				rawBytes, err := os.ReadFile(f.Path)
				if err != nil {
					_ = newMgr.Close()
					t.Fatalf("ReadFile(%s): %v", f.Path, err)
				}
				counter := &countingPrefixReaderAt{base: bytes.NewReader(rawBytes)}
				if err := newMgr.RegisterRemoteReadOnlySegment(id, f.Path, int64(len(rawBytes)), counter, nil); err != nil {
					_ = newMgr.Close()
					t.Fatalf("RegisterRemoteReadOnlySegment(%d): %v", id, err)
				}
				counters[rawID] = counter
			} else {
				if err := newMgr.RegisterSegment(f.Path, id); err != nil {
					_ = newMgr.Close()
					t.Fatalf("RegisterSegment(leaf %d): %v", id, err)
				}
			}
			ws := newMgr.CurrentSetNoRefresh()
			if wf := ws.Files[id]; wf != nil {
				wf.SetSealedLeafFrameIndex(fidx)
			}
			_ = newMgr.Release(ws)
			continue
		}
		if err := newMgr.RegisterSegment(f.Path, id); err != nil {
			_ = newMgr.Close()
			t.Fatalf("RegisterSegment(value %d): %v", id, err)
		}
	}

	wrappedSet := newMgr.CurrentSetNoRefresh()
	d.mu.Lock()
	oldState := d.state.Load()
	oldStateSet := oldState.ValueLogSet
	newState := *oldState
	newState.ValueLogSet = wrappedSet
	d.valueLogManager = newMgr
	d.state.Store(&newState)
	d.publishSnapshotView(d.idx.Load(), &newState, newMgr, nil)
	d.mu.Unlock()

	t.Cleanup(func() {
		d.mu.Lock()
		cur := d.state.Load()
		curWrapped := cur.ValueLogSet
		restored := *cur
		if oldStateSet != nil {
			origMgr.Acquire(oldStateSet)
		}
		restored.ValueLogSet = oldStateSet
		d.valueLogManager = origMgr
		d.state.Store(&restored)
		d.publishSnapshotView(d.idx.Load(), &restored, origMgr, nil)
		d.mu.Unlock()
		if curWrapped != nil {
			_ = newMgr.Release(curWrapped)
		}
		_ = newMgr.Close()
	})
	if oldStateSet != nil {
		_ = origMgr.Release(oldStateSet)
	}
	return counters
}

func e6SumReadCalls(counters map[uint32]*countingPrefixReaderAt) (calls int64, bytesRead int64, maxRead int64) {
	for _, c := range counters {
		calls += c.calls.Load()
		bytesRead += c.total.Load()
		if m := c.maxRead.Load(); m > maxRead {
			maxRead = m
		}
	}
	return calls, bytesRead, maxRead
}

func e6ResetReadCalls(counters map[uint32]*countingPrefixReaderAt) {
	for _, c := range counters {
		c.calls.Store(0)
		c.total.Store(0)
		c.maxRead.Store(0)
	}
}

func TestMaintenanceReachabilityScan_ZeroLeafVlogPreadsAndZeroSortOnKnownNoValuePtrs(t *testing.T) {
	ctx := context.Background()

	t.Run("all_known_no_value_ptrs_with_ordinary_value_vlog", func(t *testing.T) {
		d, leafLog := openLeafGenerationGCTestDB(t)
		prevLimit := leafSubtreeCacheMaxPagerPagesOverride.Swap(1)
		defer leafSubtreeCacheMaxPagerPagesOverride.Store(prevLimit)

		// Generation 1: inline keys (KnownNoValuePtrs outer leaves).
		writeLeafGenerationKeys(t, d, "g1", 320, 'a')
		if err := leafLog.rotateLeaf(); err != nil {
			t.Fatalf("rotateLeaf 1: %v", err)
		}
		// Generation 2: overwrite half of g1 (creating dead bytes) + add g2 inline keys.
		writeLeafGenerationKeyRange(t, d, "g1", 0, 160, 'b')
		writeLeafGenerationKeys(t, d, "g2", 320, 'c')
		if err := leafLog.rotateLeaf(); err != nil {
			t.Fatalf("rotateLeaf 2: %v", err)
		}
		// Generation 3: more inline keys so 3 generations of KnownNoValuePtrs outer leaves exist.
		writeLeafGenerationKeys(t, d, "g3", 240, 'd')
		if err := leafLog.Flush(); err != nil {
			t.Fatalf("leafLog.Flush: %v", err)
		}

		// Create two ordinary value_vlog segments in lane 0 (seq=1 sealed &
		// unreferenced, seq=2 latest in lane) so valueLogProjection=true during
		// CompactStoragePlan and seq=1 is eligible for ValueLogGC.
		deadVlogPtr := appendPointersInNewSegment(t, d.dir, 0, 1, 700_000, 2, func(i int) []byte {
			return bytes.Repeat([]byte(fmt.Sprintf("dead-vlog-%d|", i)), 64)
		})[0]
		_ = appendPointersInNewSegment(t, d.dir, 0, 2, 700_100, 1, func(i int) []byte {
			return bytes.Repeat([]byte(fmt.Sprintf("active-vlog-%d|", i)), 64)
		})
		if err := d.RefreshValueLogSet(); err != nil {
			t.Fatalf("RefreshValueLogSet: %v", err)
		}

		// Capture ground-truth live totals before wrapping in countingPrefixReaderAt.
		snapBefore := d.AcquireSnapshot()
		if snapBefore == nil {
			t.Fatal("AcquireSnapshot before wrap returned nil")
		}
		wantMemo, err := d.maintenanceReachabilityScan(ctx, snapBefore, maintenanceReachabilityScanOptions{
			Collectors:              maintenanceReachabilityLeafGenerationTotals,
			DisableLeafSubtreeCache: true,
			disableStreamDirect:     true,
		})
		closeNoErr(t, snapBefore)
		if err != nil {
			t.Fatalf("reference memo scan: %v", err)
		}
		if len(wantMemo.leafGenerationLive.Generations) < 3 {
			t.Fatalf("expected >= 3 live leaf generations, got %+v", wantMemo.leafGenerationLive.Generations)
		}

		d.SetLeafPageLog(nil)
		counters := e6InstallCountingLeafVlogSet(t, d, nil)
		if len(counters) < 3 {
			t.Fatalf("expected >= 3 wrapped leaf_vlog segments, got %d", len(counters))
		}

		// 1. LeafGenerationPlan (streamDirect forced via leafSubtreeCacheMaxPagerPagesOverride=1):
		// must perform ZERO ReadAt calls on leaf_vlog.
		e6InvalidateAllMaintenanceCachesAndLedgers(d)
		e6ResetReadCalls(counters)
		leafPlan, err := d.LeafGenerationPlan(ctx, LeafGenerationPlanOptions{Force: true})
		if err != nil {
			t.Fatalf("LeafGenerationPlan: %v", err)
		}
		if calls, bytesRead, maxRead := e6SumReadCalls(counters); calls != 0 || bytesRead != 0 {
			t.Fatalf("LeafGenerationPlan issued %d ReadAt calls (%d bytes, maxRead=%d) on leaf_vlog; want 0",
				calls, bytesRead, maxRead)
		}
		if !reflect.DeepEqual(leafPlan.liveStats.Generations, wantMemo.leafGenerationLive.Generations) {
			t.Fatalf("LeafGenerationPlan liveStats=%+v != want %+v",
				leafPlan.liveStats.Generations, wantMemo.leafGenerationLive.Generations)
		}

		// 2. CompactStoragePlan (cold ledgers so full streamDirect reachability scan
		// runs with valueLogProjection=true because ordinary value_vlog exists):
		// must perform ZERO ReadAt calls on leaf_vlog and still detect deadVlogPtr.FileID.
		e6InvalidateAllMaintenanceCachesAndLedgers(d)
		e6ResetReadCalls(counters)
		cplan, err := d.CompactStoragePlan(ctx, CompactStorageOptions{Mode: CompactStorageFull})
		if err != nil {
			t.Fatalf("CompactStoragePlan: %v", err)
		}
		if calls, bytesRead, maxRead := e6SumReadCalls(counters); calls != 0 || bytesRead != 0 {
			t.Fatalf("CompactStoragePlan issued %d ReadAt calls (%d bytes, maxRead=%d) on KnownNoValuePtrs leaf_vlog; want 0",
				calls, bytesRead, maxRead)
		}
		if cplan.Audit.SharedScans != 1 || cplan.Audit.OuterLeafReads != 0 {
			t.Fatalf("CompactStoragePlan audit=%+v, want SharedScans=1 and OuterLeafReads=0", cplan.Audit)
		}
		if cplan.ValueLogGC.SegmentsEligible != 1 {
			t.Fatalf("expected unreferenced ordinary segment %d eligible for ValueLogGC, got %+v",
				deadVlogPtr.FileID, cplan.ValueLogGC)
		}
		if !reflect.DeepEqual(cplan.LeafGenerationPlan.liveStats.Generations, wantMemo.leafGenerationLive.Generations) {
			t.Fatalf("CompactStoragePlan leaf liveStats=%+v != want %+v",
				cplan.LeafGenerationPlan.liveStats.Generations, wantMemo.leafGenerationLive.Generations)
		}
	})

	t.Run("mixed_known_no_value_ptrs_and_live_value_ptr_generation", func(t *testing.T) {
		d, leafLog := openLeafGenerationGCTestDB(t)
		prevLimit := leafSubtreeCacheMaxPagerPagesOverride.Swap(1)
		defer leafSubtreeCacheMaxPagerPagesOverride.Store(prevLimit)

		// Generation 1 & 2: pure KnownNoValuePtrs inline leaves.
		writeLeafGenerationKeys(t, d, "inline-a", 300, 'x')
		_, segID1 := currentLeafSegmentOrFatal(t, leafLog)
		rawInline1 := page.ValueLogSegmentID(segID1)
		if err := leafLog.rotateLeaf(); err != nil {
			t.Fatalf("rotateLeaf 1: %v", err)
		}
		writeLeafGenerationKeys(t, d, "inline-b", 300, 'y')
		_, segID2 := currentLeafSegmentOrFatal(t, leafLog)
		rawInline2 := page.ValueLogSegmentID(segID2)
		if err := leafLog.rotateLeaf(); err != nil {
			t.Fatalf("rotateLeaf 2: %v", err)
		}

		// Generation 3: contains a live ValuePtr into ordinary value_vlog.
		liveVlogPtr := appendPointersInNewSegment(t, d.dir, 0, 1, 800_000, 1, func(int) []byte {
			return bytes.Repeat([]byte("live-ordinary-value|"), 64)
		})[0]
		if err := d.RefreshValueLogSet(); err != nil {
			t.Fatalf("RefreshValueLogSet: %v", err)
		}
		b := d.NewBatch().(*Batch)
		if err := b.SetPointer([]byte("zz/live-ptr"), liveVlogPtr); err != nil {
			_ = b.Close()
			t.Fatalf("SetPointer: %v", err)
		}
		if err := b.WriteSync(); err != nil {
			_ = b.Close()
			t.Fatalf("WriteSync: %v", err)
		}
		closeNoErr(t, b)
		if err := leafLog.Flush(); err != nil {
			t.Fatalf("leafLog.Flush: %v", err)
		}

		// Evict leaf page read cache so Generation 3's pointer leaf is actually read
		// during valueLogProjection, while Generation 1 & 2 are wrapped in counters.
		d.clearLeafPageReadCacheBacking()
		d.SetLeafPageLog(nil)
		counters := e6InstallCountingLeafVlogSet(t, d, func(rawID uint32) bool {
			return rawID == rawInline1 || rawID == rawInline2
		})
		if len(counters) != 2 {
			t.Fatalf("wrapped %d inline generations, want 2", len(counters))
		}

		e6InvalidateAllMaintenanceCachesAndLedgers(d)
		e6ResetReadCalls(counters)
		cplan, err := d.CompactStoragePlan(ctx, CompactStorageOptions{Mode: CompactStorageFull})
		if err != nil {
			t.Fatalf("CompactStoragePlan(mixed): %v", err)
		}
		if calls, bytesRead, maxRead := e6SumReadCalls(counters); calls != 0 || bytesRead != 0 {
			t.Fatalf("mixed CompactStoragePlan issued %d ReadAt calls (%d bytes, maxRead=%d) on KnownNoValuePtrs generations; want 0",
				calls, bytesRead, maxRead)
		}
		if cplan.ValueLogRewritePlan.BytesLive <= 0 || cplan.ValueLogGC.SegmentsEligible != 0 {
			t.Fatalf("expected live ValuePtr segment %d to be counted live: rewrite=%+v gc=%+v",
				liveVlogPtr.FileID, cplan.ValueLogRewritePlan, cplan.ValueLogGC)
		}
	})
}

func TestCollectRetainedValueLogLiveIDs_OuterLeavesWarmLedgersZeroScan(t *testing.T) {
	ctx := context.Background()
	d, leafLog := openLeafGenerationGCTestDB(t)

	// Two leaf generations + two ordinary value_vlog segments (one live, one dead).
	writeLeafGenerationKeys(t, d, "gen1", 256, 'a')
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf: %v", err)
	}
	writeLeafGenerationKeys(t, d, "gen2", 256, 'b')

	deadPtr := appendPointersInNewSegment(t, d.dir, 0, 1, 900_000, 1, func(int) []byte {
		return bytes.Repeat([]byte("dead-vlog-val|"), 64)
	})[0]
	livePtr := appendPointersInNewSegment(t, d.dir, 0, 2, 910_000, 1, func(int) []byte {
		return bytes.Repeat([]byte("live-vlog-val|"), 64)
	})[0]
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}
	b := d.NewBatch().(*Batch)
	if err := b.SetPointer([]byte("ptr/live"), livePtr); err != nil {
		_ = b.Close()
		t.Fatalf("SetPointer: %v", err)
	}
	if err := b.WriteSync(); err != nil {
		_ = b.Close()
		t.Fatalf("WriteSync: %v", err)
	}
	closeNoErr(t, b)

	// Warm both leafGenerationLedger and valueLogSegmentLedger via CompactStoragePlan.
	if _, err := d.CompactStoragePlan(ctx, CompactStorageOptions{Mode: CompactStorageFull}); err != nil {
		t.Fatalf("initial CompactStoragePlan: %v", err)
	}

	// Advance CommitSeq with an ordinary commit so single-commit caches miss
	// while both incremental ledgers stay warm at the new frontier.
	b2 := d.NewBatch().(*Batch)
	if err := b2.Set([]byte("inline/advance"), bytes.Repeat([]byte("v"), 64)); err != nil {
		_ = b2.Close()
		t.Fatalf("Set advance: %v", err)
	}
	if err := b2.WriteSync(); err != nil {
		_ = b2.Close()
		t.Fatalf("WriteSync advance: %v", err)
	}
	closeNoErr(t, b2)

	var scanCalls int
	restore := setMaintenanceReachabilityScanHookForTesting(func(maintenanceReachabilityResult) {
		scanCalls++
	})
	defer restore()

	// Pass non-empty protectedRootIDs matching current snapshot roots (just like
	// caching.DB's publishedLeafGenerationProtectionIDs does in steady state).
	sampleCurrentProtected := func() ([]uint64, []uint64) {
		st := d.state.Load()
		return []uint64{st.RootPageID, st.SystemRootPageID}, []uint64{st.SystemRootPageID}
	}
	liveIDs, stats, err := d.CollectRetainedValueLogLiveIDs(ctx, sampleCurrentProtected)
	if err != nil {
		t.Fatalf("CollectRetainedValueLogLiveIDs(warm): %v", err)
	}
	if !stats.FromTracker {
		t.Fatalf("expected FromTracker=true on warm ledgers with current-snapshot protected roots, got %+v", stats)
	}
	if scanCalls != 0 {
		t.Fatalf("expected 0 maintenanceReachabilityScan calls on warm ledgers, got %d", scanCalls)
	}
	if _, ok := liveIDs[livePtr.FileID]; !ok {
		t.Fatalf("missing live ordinary value_vlog fileID %d in %v", livePtr.FileID, liveIDs)
	}
	if _, ok := liveIDs[deadPtr.FileID]; ok {
		t.Fatalf("unexpected dead ordinary value_vlog fileID %d in %v", deadPtr.FileID, liveIDs)
	}

	// Verify every live leaf generation's canonical ValueLogFileID(rawFileID) is included.
	snap := d.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	leafBasis, ok := captureLeafGenerationLedgerBasis(snap, snap.state.LeafGenerations.sourceManifest)
	if !ok {
		closeNoErr(t, snap)
		t.Fatal("captureLeafGenerationLedgerBasis failed")
	}
	leafTotals, ok := d.leafGenerationLedger().lookupPlanTotals(d, leafBasis)
	if !ok {
		closeNoErr(t, snap)
		t.Fatal("expected warm leafGenerationLedger")
	}
	wantLeafIDs := 0
	for genID, tot := range leafTotals.Generations {
		if tot.LivePages <= 0 {
			continue
		}
		gen := snap.state.LeafGenerations.Generations[genID]
		for _, rawFileID := range gen.FileIDs {
			canonID := page.ValueLogFileID(rawFileID)
			wantLeafIDs++
			if _, present := liveIDs[canonID]; !present {
				closeNoErr(t, snap)
				t.Fatalf("missing canonical leaf_vlog ValueLogFileID(%d)=%d for live gen %d in %v",
					rawFileID, canonID, genID, liveIDs)
			}
		}
	}
	closeNoErr(t, snap)
	if wantLeafIDs < 2 {
		t.Fatalf("expected >= 2 live leaf_vlog canonical file IDs, checked %d", wantLeafIDs)
	}

	// Fail-closed check: an extra detached historical protected root outside
	// snap.state.{RootPageID, SystemRootPageID} must bypass the ledger shortcut
	// and scan that detached root.
	detachedPtr := appendPointersInNewSegment(t, d.dir, 0, 3, 920_000, 1, func(int) []byte {
		return bytes.Repeat([]byte("detached-vlog-val|"), 64)
	})[0]
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet(detached): %v", err)
	}
	b3 := d.NewBatch().(*Batch)
	if err := b3.SetPointer([]byte("ptr/detached"), detachedPtr); err != nil {
		_ = b3.Close()
		t.Fatalf("SetPointer(detached): %v", err)
	}
	if err := b3.WriteSync(); err != nil {
		_ = b3.Close()
		t.Fatalf("WriteSync(detached): %v", err)
	}
	closeNoErr(t, b3)
	detachedRoot := d.State().RootPageID

	b4 := d.NewBatch().(*Batch)
	if err := b4.Delete([]byte("ptr/detached")); err != nil {
		_ = b4.Close()
		t.Fatalf("Delete(detached): %v", err)
	}
	if err := b4.WriteSync(); err != nil {
		_ = b4.Close()
		t.Fatalf("WriteSync(delete detached): %v", err)
	}
	closeNoErr(t, b4)

	withExtraRoot, extraStats, err := d.CollectRetainedValueLogLiveIDs(ctx, func() ([]uint64, []uint64) {
		return []uint64{detachedRoot}, nil
	})
	if err != nil {
		t.Fatalf("CollectRetainedValueLogLiveIDs(extraRoot): %v", err)
	}
	if extraStats.FromTracker || scanCalls == 0 {
		t.Fatalf("expected extra protected root %d to bypass ledger shortcut (stats=%+v scanCalls=%d)",
			detachedRoot, extraStats, scanCalls)
	}
	if _, ok := withExtraRoot[detachedPtr.FileID]; !ok {
		t.Fatalf("expected extra protected root %d to retain segment %d in %v",
			detachedRoot, detachedPtr.FileID, withExtraRoot)
	}
}

func TestCompactStorageMetadataOnly_UsesWarmLedgersAfterCommitAdvance(t *testing.T) {
	ctx := context.Background()
	d, leafLog := openLeafGenerationGCTestDB(t)

	// Generation 1: write keys that will become 100% dead (LeafGC debt).
	writeLeafGenerationKeys(t, d, "gc-gen", 256, 'a')
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf 1: %v", err)
	}
	// Generation 2: write two key ranges far apart so overwriting the first
	// leaves the second's outer leaf pages untouched (partially live -> LeafPack debt).
	writeLeafGenerationKeys(t, d, "pack-dead", 400, 'b')
	writeLeafGenerationKeys(t, d, "zz-pack-live", 200, 'k')
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf 2: %v", err)
	}
	// Overwrite all of gc-gen and pack-dead in Generation 3 while leaving zz-pack-live in Generation 2.
	writeLeafGenerationKeys(t, d, "gc-gen", 256, 'c')
	writeLeafGenerationKeys(t, d, "pack-dead", 400, 'd')

	// Create ordinary value_vlog segments:
	// - seg1: unreferenced dead segment (ValueLogGC debt)
	// - seg2: 90% stale partially-live sealed segment (ValueLogRewrite debt)
	// - seg3: active latest segment in lane 0 (100% live)
	_ = appendPointersInNewSegment(t, d.dir, 0, 1, 950_000, 4, func(i int) []byte {
		return bytes.Repeat([]byte(fmt.Sprintf("dead-seg1-%d|", i)), 128)
	})
	seg2Ptrs := appendPointersInNewSegment(t, d.dir, 0, 2, 960_000, 20, func(i int) []byte {
		return bytes.Repeat([]byte(fmt.Sprintf("stale-seg2-%02d|", i)), 128)
	})
	seg3Ptrs := appendPointersInNewSegment(t, d.dir, 0, 3, 970_000, 4, func(i int) []byte {
		return bytes.Repeat([]byte(fmt.Sprintf("active-seg3-%02d|", i)), 128)
	})
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}
	pb := d.NewBatch().(*Batch)
	for i := 0; i < 2; i++ {
		if err := pb.SetPointer([]byte(fmt.Sprintf("vlog/seg2/%02d", i)), seg2Ptrs[i]); err != nil {
			_ = pb.Close()
			t.Fatalf("SetPointer seg2: %v", err)
		}
	}
	for i, p := range seg3Ptrs {
		if err := pb.SetPointer([]byte(fmt.Sprintf("vlog/seg3/%02d", i)), p); err != nil {
			_ = pb.Close()
			t.Fatalf("SetPointer seg3: %v", err)
		}
	}
	if err := pb.WriteSync(); err != nil {
		_ = pb.Close()
		t.Fatalf("WriteSync pointers: %v", err)
	}
	closeNoErr(t, pb)

	// Seed both warm ledgers via an initial Exhaustive CompactStoragePlan
	// (CompactStorageExhaustive admits partially-live small test generations
	// without requiring multi-MiB MinExpectedReclaimBytes).
	seedPlan, err := d.CompactStoragePlan(ctx, CompactStorageOptions{Mode: CompactStorageExhaustive})
	if err != nil {
		t.Fatalf("seed CompactStoragePlan: %v", err)
	}
	if seedPlan.RemainingDebt.LeafGCGenerations == 0 || seedPlan.RemainingDebt.LeafPackGenerations == 0 {
		t.Fatalf("expected non-zero initial leaf GC and pack debt, got %+v", seedPlan.RemainingDebt)
	}
	if seedPlan.RemainingDebt.ValueLogGCSegments == 0 || seedPlan.RemainingDebt.ValueLogRewriteSegments == 0 {
		t.Fatalf("expected non-zero initial value_vlog GC and rewrite debt, got %+v", seedPlan.RemainingDebt)
	}

	// Advance CommitSeq across 4 new commits so single-commit caches
	// (leafGenerationLiveStatsCache) are stale while incremental ledgers advance.
	startSeq := d.State().CommitSeq
	for step := 0; step < 4; step++ {
		b := d.NewBatch().(*Batch)
		if err := b.Set([]byte(fmt.Sprintf("advance/%02d", step)), bytes.Repeat([]byte("z"), 48)); err != nil {
			_ = b.Close()
			t.Fatalf("Set advance %d: %v", step, err)
		}
		if err := b.WriteSync(); err != nil {
			_ = b.Close()
			t.Fatalf("WriteSync advance %d: %v", step, err)
		}
		closeNoErr(t, b)
	}
	if gotSeq := d.State().CommitSeq; gotSeq < startSeq+4 {
		t.Fatalf("CommitSeq=%d want >= %d", gotSeq, startSeq+4)
	}

	var scanCalls int
	restore := setMaintenanceReachabilityScanHookForTesting(func(maintenanceReachabilityResult) {
		scanCalls++
	})
	defer restore()

	curState := d.state.Load()
	hitsBefore, fbBefore := fastPlanMmapReadTotal(d)
	metaPlan, err := d.CompactStoragePlan(ctx, CompactStorageOptions{
		Mode:                                 CompactStorageExhaustive,
		MetadataOnly:                         true,
		LeafGenerationProtectedRootIDs:       []uint64{curState.RootPageID, curState.SystemRootPageID},
		LeafGenerationProtectedSystemRootIDs: []uint64{curState.SystemRootPageID},
	})
	hitsAfter, fbAfter := fastPlanMmapReadTotal(d)
	if err != nil {
		t.Fatalf("MetadataOnly CompactStoragePlan after CommitSeq advance: %v", err)
	}
	if !metaPlan.Audit.MetadataFastPath || metaPlan.Audit.SharedScans != 0 || metaPlan.Audit.OuterLeafReads != 0 || scanCalls != 0 {
		t.Fatalf("expected O(segments+generations) MetadataFastPath with 0 scans, got audit=%+v scanCalls=%d",
			metaPlan.Audit, scanCalls)
	}
	if hitsAfter != hitsBefore || fbAfter != fbBefore {
		t.Fatalf("MetadataOnly plan issued unexpected vlog mmap/fallback reads: deltaHits=%d deltaFallbacks=%d",
			hitsAfter-hitsBefore, fbAfter-fbBefore)
	}
	if !metaPlan.RemainingDebt.LeafGenerationStatsKnown {
		t.Fatalf("MetadataOnly plan lost LeafGenerationStatsKnown after CommitSeq advance: debt=%+v", metaPlan.RemainingDebt)
	}
	if metaPlan.RemainingDebt.LeafGCGenerations == 0 || metaPlan.RemainingDebt.LeafGCBytes == 0 {
		t.Fatalf("MetadataOnly plan missed warm LeafGenerationGC debt after CommitSeq advance: debt=%+v", metaPlan.RemainingDebt)
	}
	if metaPlan.RemainingDebt.LeafPackGenerations == 0 || metaPlan.RemainingDebt.LeafPackBytes == 0 {
		t.Fatalf("MetadataOnly plan missed warm LeafGenerationPlan pack debt after CommitSeq advance: debt=%+v", metaPlan.RemainingDebt)
	}
	if metaPlan.RemainingDebt.ValueLogGCSegments == 0 || metaPlan.RemainingDebt.ValueLogGCBytes == 0 {
		t.Fatalf("MetadataOnly plan missed warm ValueLogGC debt after CommitSeq advance: debt=%+v", metaPlan.RemainingDebt)
	}
	if metaPlan.RemainingDebt.ValueLogRewriteSegments == 0 || metaPlan.RemainingDebt.ValueLogRewriteBytes == 0 {
		t.Fatalf("MetadataOnly plan missed warm ValueLogRewrite debt after CommitSeq advance: debt=%+v", metaPlan.RemainingDebt)
	}

	// Compare directly against a full non-MetadataOnly plan at the same CommitSeq.
	fullPlan, err := d.CompactStoragePlan(ctx, CompactStorageOptions{
		Mode:                                 CompactStorageExhaustive,
		LeafGenerationProtectedRootIDs:       []uint64{curState.RootPageID, curState.SystemRootPageID},
		LeafGenerationProtectedSystemRootIDs: []uint64{curState.SystemRootPageID},
	})
	if err != nil {
		t.Fatalf("reference full CompactStoragePlan: %v", err)
	}
	if metaPlan.RemainingDebt.LeafGCGenerations != fullPlan.RemainingDebt.LeafGCGenerations ||
		metaPlan.RemainingDebt.LeafGCBytes != fullPlan.RemainingDebt.LeafGCBytes ||
		metaPlan.RemainingDebt.LeafPackGenerations != fullPlan.RemainingDebt.LeafPackGenerations ||
		metaPlan.RemainingDebt.LeafPackBytes != fullPlan.RemainingDebt.LeafPackBytes ||
		metaPlan.RemainingDebt.ValueLogGCSegments != fullPlan.RemainingDebt.ValueLogGCSegments ||
		metaPlan.RemainingDebt.ValueLogGCBytes != fullPlan.RemainingDebt.ValueLogGCBytes ||
		metaPlan.RemainingDebt.ValueLogRewriteSegments != fullPlan.RemainingDebt.ValueLogRewriteSegments ||
		metaPlan.RemainingDebt.ValueLogRewriteBytes != fullPlan.RemainingDebt.ValueLogRewriteBytes {
		t.Fatalf("MetadataOnly warm-ledger debt mismatch vs full plan:\n meta=%+v\n full=%+v",
			metaPlan.RemainingDebt, fullPlan.RemainingDebt)
	}
}

func TestE6_ResolvePtrOffLockAndFastCodecFramesUseLeafFrameIndexZeroPreads(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	fileID, err := valuelog.EncodeFileID(rewriteLeafLogLaneID, 1)
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}
	rawFileID := page.ValueLogSegmentID(fileID)
	segPath := fmt.Sprintf("%s/value-l%d-%06d.log", dir, rewriteLeafLogLaneID, 1)
	w, err := valuelog.NewWriter(segPath, fileID)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	w.SetBlockCompression(valuelog.BlockCodecMinLZ, true)
	records := make([]valuelog.Record, 4)
	for i := range records {
		records[i] = valuelog.Record{
			RID:   uint64(i + 1),
			Value: bytes.Repeat([]byte{byte('a' + i)}, page.PageSize),
		}
	}
	ptrs, err := w.AppendFrame(0, nil, records)
	if err != nil {
		_ = w.Close()
		t.Fatalf("AppendFrame: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close writer: %v", err)
	}

	osFile, err := os.Open(segPath)
	if err != nil {
		t.Fatalf("Open segPath: %v", err)
	}
	fidx, err := scanLeafGenerationFrameIndexWithContext(ctx, &valuelog.File{ID: fileID, Path: segPath, File: osFile}, nil)
	_ = osFile.Close()
	if err != nil {
		t.Fatalf("scanLeafGenerationFrameIndexWithContext: %v", err)
	}
	if !fidx.FastBlockCodecKnown() || !fidx.HasFastBlockCodec() {
		t.Fatalf("expected FastBlockCodecKnown && HasFastBlockCodec on MinLZ grouped frame, got known=%t has=%t",
			fidx.FastBlockCodecKnown(), fidx.HasFastBlockCodec())
	}

	rawBytes, err := os.ReadFile(segPath)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	counter := &countingPrefixReaderAt{base: bytes.NewReader(rawBytes)}
	mgrDir := t.TempDir()
	mgr, err := valuelog.NewManager(mgrDir)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer func() { _ = mgr.Close() }()
	if err := mgr.RegisterRemoteReadOnlySegment(fileID, segPath, int64(len(rawBytes)), counter, nil); err != nil {
		t.Fatalf("RegisterRemoteReadOnlySegment: %v", err)
	}
	set := mgr.CurrentSetNoRefresh()
	defer func() { _ = mgr.Release(set) }()
	set.Files[fileID].SetSealedLeafFrameIndex(fidx)

	view := &leafGenerationView{
		Generations:      map[uint64]leafGenerationViewGeneration{1: {State: leafGenerationStateSealed, FileIDs: []uint32{rawFileID}}},
		FileToGeneration: map[uint32]uint64{rawFileID: 1},
	}
	ledger := newLeafGenerationLedger()
	var d DB
	var headerBuf [valuelog.HeaderSize + leafGenerationMaxFramePrefixLen]byte
	var offsetsBuf [valuelog.MaxFrameK + 1]uint32
	var sumShares int64
	for sub := range ptrs {
		lptr, err := page.LeafLogPtrFromValuePtr(ptrs[sub])
		if err != nil {
			t.Fatalf("LeafLogPtrFromValuePtr(%d): %v", sub, err)
		}
		lptr = lptr.WithKnownNoValuePtrs(sub%2 == 0)
		genID, share, ok := ledger.resolvePtrOffLock(&d, set, view, lptr, headerBuf[:], offsetsBuf[:])
		if !ok || genID != 1 || share <= 0 {
			t.Fatalf("resolvePtrOffLock(sub=%d) -> genID=%d share=%d ok=%t", sub, genID, share, ok)
		}
		sumShares += share
	}
	if sumShares != int64(len(rawBytes)) {
		t.Fatalf("sum of grouped frame byte shares = %d, want exact physical frame size %d", sumShares, len(rawBytes))
	}
	if calls := counter.calls.Load(); calls != 0 {
		t.Fatalf("resolvePtrOffLock issued %d ReadAt calls on LeafFrameIndex-backed segment; want 0", calls)
	}

	// Verify leafGenerationHasFastCodecFrames also uses LeafFrameIndex without disk ReadAt.
	localFile, err := os.Open(segPath)
	if err != nil {
		t.Fatalf("Open localFile: %v", err)
	}
	defer func() { _ = localFile.Close() }()
	vf := &valuelog.File{ID: fileID, Path: segPath, File: localFile}
	vf.SetSealedLeafFrameIndex(fidx)
	localSet := &valuelog.Set{Files: map[uint32]*valuelog.File{fileID: vf}}
	scanCount := withLeafGenerationRecordLengthIndexScanCounter(t)
	var hopCount int
	restoreHop := e2RegisterLeafGenerationFrameIndexScanHook(func(uint32) {
		hopCount++
	})
	defer restoreHop()
	hasFast, err := d.leafGenerationHasFastCodecFrames(ctx, localSet, []uint32{rawFileID})
	if err != nil || !hasFast {
		t.Fatalf("leafGenerationHasFastCodecFrames=(%t, %v), want (true, nil)", hasFast, err)
	}
	if scanCount.Load() != 0 || hopCount != 0 {
		t.Fatalf("leafGenerationHasFastCodecFrames unexpectedly scanned disk: legacy=%d hop=%d", scanCount.Load(), hopCount)
	}
}
