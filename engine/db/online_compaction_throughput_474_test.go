package db

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/iterator"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/rootpublication"
)

func TestMaintenanceReachabilityScan_StreamDirectWithDuplicateProtectedRoots(t *testing.T) {
	d, _ := openLeafGenerationGCTestDB(t)
	dir := d.Dir()

	ptrs := appendPointersInNewSegment(t, dir, 0, 1, 610_000, 16, func(i int) []byte {
		return bytes.Repeat([]byte(fmt.Sprintf("dup-prot-%02d|", i)), 64)
	})
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	mt, err := memtable.NewWithCapacityMode(0, memtable.ModeHashSorted)
	if err != nil {
		t.Fatalf("new memtable: %v", err)
	}
	payload := bytes.Repeat([]byte("inline-leaf-padding-"), 40)
	for i := 0; i < 300; i++ {
		key := []byte(fmt.Sprintf("k/%05d", i))
		if i%20 == 0 && i/20 < len(ptrs) {
			mt.SetEntry(key, nil, ptrs[i/20], 1)
		} else {
			mt.Set(key, payload)
		}
	}
	mt.Freeze()

	_, _, err = d.PublishOrderedRootGroupWithSystemBuilder([]OrderedRootPublishInput{{
		BaseRoot:      0,
		Iter:          mt.NewIterator(nil, nil),
		StoragePolicy: OrderedRootStorageValueLogLeaves,
	}}, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
		return mustFrozenRawMemtable(t,
			"collections/root/dupprot/primary", encodeMaintenanceRootID(rootIDs[0]),
		).NewIterator(nil, nil), nil
	})
	if err != nil {
		t.Fatalf("publish outer-leaf root: %v", err)
	}

	snap := d.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	defer closeNoErr(t, snap)

	collectors := maintenanceReachabilityLeafGenerationTotals |
		maintenanceReachabilityValueLogRefCounts |
		maintenanceReachabilityValueLogLiveBytes

	baseRes, err := d.maintenanceReachabilityScan(context.Background(), snap, maintenanceReachabilityScanOptions{
		Collectors:              collectors,
		DisableLeafSubtreeCache: true,
	})
	if err != nil {
		t.Fatalf("base scan: %v", err)
	}

	// Passing current RootPageID and SystemRootPageID as protected roots must
	// deduplicate against snap.state roots and keep streamDirect active.
	dupRes, err := d.maintenanceReachabilityScan(context.Background(), snap, maintenanceReachabilityScanOptions{
		Collectors:              collectors,
		ProtectedRootIDs:        []uint64{snap.state.RootPageID, snap.state.RootPageID},
		ProtectedSystemRootIDs:  []uint64{snap.state.SystemRootPageID},
		DisableLeafSubtreeCache: true,
	})
	if err != nil {
		t.Fatalf("duplicate-protected scan: %v", err)
	}

	if dupRes.rootUsesAllOuterLeafRefs == nil {
		t.Fatalf("expected streamDirect to activate when protected roots only duplicate snap.state roots")
	}
	if dupRes.counters.RootSets != baseRes.counters.RootSets {
		t.Fatalf("RootSets=%d want %d", dupRes.counters.RootSets, baseRes.counters.RootSets)
	}
	if dupRes.counters.MemoHits != 0 {
		t.Fatalf("expected zero MemoHits when no extra protected roots exist, got %d", dupRes.counters.MemoHits)
	}
	if !reflect.DeepEqual(dupRes.leafGenerationLive.Generations, baseRes.leafGenerationLive.Generations) {
		t.Fatalf("leaf totals mismatch: got=%+v want=%+v", dupRes.leafGenerationLive.Generations, baseRes.leafGenerationLive.Generations)
	}
	if !reflect.DeepEqual(dupRes.valueLogRefCounts, baseRes.valueLogRefCounts) {
		t.Fatalf("ref counts mismatch: got=%+v want=%+v", dupRes.valueLogRefCounts, baseRes.valueLogRefCounts)
	}
	if !reflect.DeepEqual(dupRes.valueLogLiveBytesBySegment, baseRes.valueLogLiveBytesBySegment) {
		t.Fatalf("live bytes mismatch: got=%+v want=%+v", dupRes.valueLogLiveBytesBySegment, baseRes.valueLogLiveBytesBySegment)
	}
	if !reflect.DeepEqual(dupRes.valueLogReferencedSegmentsByRoot, baseRes.valueLogReferencedSegmentsByRoot) {
		t.Fatalf("segmentsByRoot mismatch: got=%+v want=%+v", dupRes.valueLogReferencedSegmentsByRoot, baseRes.valueLogReferencedSegmentsByRoot)
	}
}

func TestMaintenanceReachabilityScan_StreamDirectWithDistinctProtectedRoot(t *testing.T) {
	d, leafLog := openLeafGenerationGCTestDB(t)
	dir := d.Dir()

	ptrs := appendPointersInNewSegment(t, dir, 0, 1, 620_000, 8, func(i int) []byte {
		return bytes.Repeat([]byte(fmt.Sprintf("distinct-prot-%02d|", i)), 64)
	})
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	// Commit 1: write enough keys with ~100B inline values to create >200 outer leaves
	// and a height-3 B+Tree (multiple child internal pages) so mutating a single
	// key leaves shared internal subtrees between oldRootID and new RootPageID.
	valPad := bytes.Repeat([]byte("shared-pad"), 10) // 100 bytes (inline)
	for base := 0; base < 8000; base += 1000 {
		batch := d.NewBatch()
		for i := 0; i < 1000; i++ {
			k := base + i
			if err := batch.Set([]byte(fmt.Sprintf("shared/%06d", k)), valPad); err != nil {
				_ = batch.Close()
				t.Fatalf("Set(%d): %v", k, err)
			}
		}
		if err := batch.WriteSync(); err != nil {
			_ = batch.Close()
			t.Fatalf("WriteSync(%d): %v", base, err)
		}
		closeNoErr(t, batch)
	}
	b := d.NewBatch().(*Batch)
	if err := b.SetPointer([]byte("ptr/0"), ptrs[0]); err != nil {
		t.Fatalf("SetPointer: %v", err)
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("WriteSync: %v", err)
	}
	closeNoErr(t, b)

	// Capture an older snapshot root before rotating leaf log and mutating a small subset.
	oldSnap := d.AcquireSnapshot()
	if oldSnap == nil {
		t.Fatal("AcquireSnapshot(old) returned nil")
	}
	oldRootID := oldSnap.state.RootPageID
	defer closeNoErr(t, oldSnap)

	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf: %v", err)
	}
	// Mutate only a few keys so most internal subtrees are shared between oldRootID and new RootPageID.
	b2 := d.NewBatch().(*Batch)
	if err := b2.SetPointer([]byte("ptr/1"), ptrs[1]); err != nil {
		t.Fatalf("SetPointer 2: %v", err)
	}
	if err := b2.Set([]byte("shared/000000"), bytes.Repeat([]byte("updated"), 16)); err != nil {
		t.Fatalf("Set updated: %v", err)
	}
	if err := b2.WriteSync(); err != nil {
		t.Fatalf("WriteSync 2: %v", err)
	}
	closeNoErr(t, b2)

	snap := d.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot(new) returned nil")
	}
	defer closeNoErr(t, snap)
	if oldRootID == snap.state.RootPageID {
		t.Fatalf("expected distinct oldRootID (%d) != current RootPageID (%d)", oldRootID, snap.state.RootPageID)
	}

	collectors := maintenanceReachabilityLeafFileIDs |
		maintenanceReachabilityValueLogRefCounts |
		maintenanceReachabilityValueLogLiveBytes

	baseRes, err := d.maintenanceReachabilityScan(context.Background(), snap, maintenanceReachabilityScanOptions{
		Collectors:              collectors,
		DisableLeafSubtreeCache: true,
	})
	if err != nil {
		t.Fatalf("base scan: %v", err)
	}

	// Distinct extra protected root without ProjectProtectedValueLog and without
	// per-root LeafGenerationTotals must activate streamDirect, skip shared
	// internal pages via visitedPages, preserve exact current-root value-log
	// counts/live bytes, and union all reachable leaf file IDs.
	protRes, err := d.maintenanceReachabilityScan(context.Background(), snap, maintenanceReachabilityScanOptions{
		Collectors:               collectors,
		ProtectedRootIDs:         []uint64{oldRootID},
		ProjectProtectedValueLog: false,
		DisableLeafSubtreeCache:  true,
	})
	if err != nil {
		t.Fatalf("distinct-protected scan: %v", err)
	}

	if protRes.rootUsesAllOuterLeafRefs == nil {
		t.Fatalf("expected streamDirect to activate for distinct protected root when !ProjectProtectedValueLog && !collectLeafTotals")
	}
	if _, ok := protRes.rootUsesAllOuterLeafRefs[oldRootID]; ok {
		t.Fatalf("did not expect extra protected root %d in rootUsesAllOuterLeafRefs", oldRootID)
	}
	if protRes.counters.RootSets != baseRes.counters.RootSets+1 {
		t.Fatalf("RootSets=%d want %d", protRes.counters.RootSets, baseRes.counters.RootSets+1)
	}
	if protRes.counters.MemoHits == 0 {
		t.Fatalf("expected shared internal pages to be skipped via visitedPages (MemoHits > 0)")
	}
	if !reflect.DeepEqual(protRes.valueLogRefCounts, baseRes.valueLogRefCounts) {
		t.Fatalf("valueLogRefCounts polluted by protected root: got=%+v want=%+v", protRes.valueLogRefCounts, baseRes.valueLogRefCounts)
	}
	if !reflect.DeepEqual(protRes.valueLogLiveBytesBySegment, baseRes.valueLogLiveBytesBySegment) {
		t.Fatalf("valueLogLiveBytesBySegment polluted by protected root: got=%+v want=%+v", protRes.valueLogLiveBytesBySegment, baseRes.valueLogLiveBytesBySegment)
	}
	if !reflect.DeepEqual(protRes.valueLogReferencedSegmentsByRoot, baseRes.valueLogReferencedSegmentsByRoot) {
		t.Fatalf("valueLogReferencedSegmentsByRoot mismatch: got=%+v want=%+v", protRes.valueLogReferencedSegmentsByRoot, baseRes.valueLogReferencedSegmentsByRoot)
	}
	if len(protRes.leafFileIDs) < len(baseRes.leafFileIDs) {
		t.Fatalf("expected protected root leafFileIDs >= base: prot=%+v base=%+v", protRes.leafFileIDs, baseRes.leafFileIDs)
	}

	// When collecting LeafGenerationTotals across distinct protected roots,
	// streamDirect activates via computeProtectedLeafMult and matches the
	// memoized reference path byte-for-byte.
	leafTotalsRes, err := d.maintenanceReachabilityScan(context.Background(), snap, maintenanceReachabilityScanOptions{
		Collectors:               maintenanceReachabilityLeafGenerationTotals,
		ProtectedRootIDs:         []uint64{oldRootID},
		ProjectProtectedValueLog: false,
		DisableLeafSubtreeCache:  true,
	})
	if err != nil {
		t.Fatalf("distinct-protected leaf totals scan: %v", err)
	}
	if leafTotalsRes.rootUsesAllOuterLeafRefs == nil {
		t.Fatalf("expected streamDirect to activate when collecting LeafGenerationTotals across distinct protected roots")
	}
	if leafTotalsRes.counters.MemoHits == 0 {
		t.Fatalf("expected visitedPages hits on shared internal pages for distinct protected root leaf totals")
	}
	memoLeafTotalsRes, err := d.maintenanceReachabilityScan(context.Background(), snap, maintenanceReachabilityScanOptions{
		Collectors:               maintenanceReachabilityLeafGenerationTotals,
		ProtectedRootIDs:         []uint64{oldRootID},
		ProjectProtectedValueLog: false,
		DisableLeafSubtreeCache:  true,
		disableStreamDirect:      true,
	})
	if err != nil {
		t.Fatalf("distinct-protected memo leaf totals scan: %v", err)
	}
	if !reflect.DeepEqual(leafTotalsRes.leafGenerationLive.Generations, memoLeafTotalsRes.leafGenerationLive.Generations) {
		t.Fatalf("streamDirect vs memo leaf totals mismatch:\n got=%+v\nwant=%+v",
			leafTotalsRes.leafGenerationLive.Generations, memoLeafTotalsRes.leafGenerationLive.Generations)
	}
	if leafTotalsRes.leafFrameProjections != memoLeafTotalsRes.leafFrameProjections {
		t.Fatalf("leafFrameProjections streamDirect=%d memo=%d",
			leafTotalsRes.leafFrameProjections, memoLeafTotalsRes.leafFrameProjections)
	}
}

func TestCompactStorage_PrePackIndexVacuumRunsWhenProtectedRootFuncReturnsEmpty(t *testing.T) {
	d, leafLog := openLeafGenerationGCTestDB(t)
	ctx := context.Background()

	const totalKeys = 3200
	const batchSize = 400
	for base := 0; base < totalKeys; base += batchSize {
		b := d.NewBatch()
		for i := 0; i < batchSize; i++ {
			k := base + i
			key := []byte(fmt.Sprintf("k/%06d", k))
			val := bytes.Repeat([]byte(fmt.Sprintf("payload-%06d|", k)), 6)
			if err := b.Set(key, val); err != nil {
				_ = b.Close()
				t.Fatalf("Set(%d): %v", k, err)
			}
		}
		if err := b.WriteSync(); err != nil {
			_ = b.Close()
			t.Fatalf("WriteSync(insert): %v", err)
		}
		closeNoErr(t, b)
	}
	for base := 0; base < totalKeys; base += batchSize {
		b := d.NewBatch()
		for i := 0; i < batchSize; i++ {
			k := base + i
			if k%7 == 0 {
				continue
			}
			if err := b.Delete([]byte(fmt.Sprintf("k/%06d", k))); err != nil {
				_ = b.Close()
				t.Fatalf("Delete(%d): %v", k, err)
			}
		}
		if err := b.WriteSync(); err != nil {
			_ = b.Close()
			t.Fatalf("WriteSync(delete): %v", err)
		}
		closeNoErr(t, b)
	}

	d.SetLeafPageLog(nil)
	closeNoErr(t, leafLog)

	prevMin := compactStoragePrePackIndexVacuumMinBytesOverride.Swap(1)
	defer compactStoragePrePackIndexVacuumMinBytesOverride.Store(prevMin)

	// Non-nil LeafGenerationProtectedRootIDPairFunc returning empty slices
	// (matching OpenBackendWithCachedLeafLog when no extra roots are pinned)
	// must allow pre-pack-index-vacuum to run.
	verify := packRefusalWitness(t, d)
	stats, err := d.CompactStorage(ctx, CompactStorageOptions{
		Mode:                               CompactStorageExhaustive,
		LeafPackForce:                      true,
		LeafPackMinExpectedReclaimBytes:    1,
		LeafPackMinExpectedReclaimRatioPPM: 1,
		LeafGenerationProtectedRootIDPairFunc: func() ([]uint64, []uint64) {
			return nil, nil
		},
	})
	if verify != nil {
		requirePackRefusal(t, err)
		verify(d)
		return
	}
	if err != nil {
		t.Fatalf("CompactStorage: %v", err)
	}

	prePackIdx := -1
	leafPackIdx := -1
	wantStatus := CompactStoragePhaseStatusSucceeded
	if runtime.GOOS == "windows" {
		wantStatus = CompactStoragePhaseStatusUnsupported
	}
	for i, ph := range stats.Phases {
		if ph.Name == "pre-pack-index-vacuum" {
			prePackIdx = i
			if ph.Status != wantStatus {
				t.Fatalf("pre-pack-index-vacuum status=%q reason=%q want %q", ph.Status, ph.Reason, wantStatus)
			}
		}
		if ph.Name == "leaf-generation-pack-1" && leafPackIdx == -1 {
			leafPackIdx = i
		}
	}
	if prePackIdx == -1 {
		t.Fatalf("expected pre-pack-index-vacuum phase when protected root func returns empty slices; phases=%+v", stats.Phases)
	}
	if leafPackIdx == -1 || prePackIdx >= leafPackIdx {
		t.Fatalf("expected pre-pack-index-vacuum (idx=%d) before leaf-generation-pack-1 (idx=%d)", prePackIdx, leafPackIdx)
	}
}

func TestCompactStorage_InitialAuditSeedsLeafPackCarrySkipsPass1Rescan(t *testing.T) {
	d, leafLog := openLeafGenerationGCTestDB(t)
	ctx := context.Background()

	// Create two sealed generations with dead space so leaf-generation-pack-1 runs.
	writeLeafGenerationKeys(t, d, "gen1", 400, 'a')
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf 1: %v", err)
	}
	// Delete most of gen1 to make it eligible for packing.
	b := d.NewBatch()
	for i := 0; i < 360; i++ {
		if err := b.Delete([]byte(fmt.Sprintf("gen1/%06d", i))); err != nil {
			_ = b.Close()
			t.Fatalf("Delete: %v", err)
		}
	}
	if err := b.WriteSync(); err != nil {
		_ = b.Close()
		t.Fatalf("WriteSync(delete): %v", err)
	}
	closeNoErr(t, b)
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf 2: %v", err)
	}
	writeLeafGenerationKeys(t, d, "gen2", 20, 'b')

	var inLeafPack1 bool
	var scansDuringLeafPack1 int
	restoreReach := setMaintenanceReachabilityScanHookForTesting(func(res maintenanceReachabilityResult) {
		if inLeafPack1 && res.leafGenerationLive.Generations != nil {
			scansDuringLeafPack1++
		}
	})
	defer restoreReach()

	d.compactStorageBeforePhase = func(phase string) {
		// On a refused phase the success-only After hook never runs.
		// Do not count a subsequent GC or audit scan as a pack rescan.
		inLeafPack1 = phase == "leaf-generation-pack-1"
	}
	d.compactStorageAfterPhase = func(phase string) {
		if phase == "leaf-generation-pack-1" {
			inLeafPack1 = false
		}
	}
	defer func() {
		d.compactStorageBeforePhase = nil
		d.compactStorageAfterPhase = nil
	}()

	verify := packRefusalWitness(t, d)
	stats, err := d.CompactStorage(ctx, CompactStorageOptions{
		Mode:                               CompactStorageFull,
		LeafPackMinExpectedReclaimBytes:    1,
		LeafPackMinExpectedReclaimRatioPPM: 1,
	})
	if err != nil {
		t.Fatalf("CompactStorage: %v", err)
	}
	if verify != nil {
		verify(d)
		if len(stats.LeafGenerationPacks) != 0 || scansDuringLeafPack1 != 0 {
			t.Fatalf("unexpected packs or scans: %+v %d", stats.LeafGenerationPacks, scansDuringLeafPack1)
		}
		for _, p := range stats.Phases {
			if p.Name == "leaf-generation-pack-1" && p.Skipped && p.Status == CompactStoragePhaseStatusUnsupported && p.Reason == p.Name+": "+leafGenerationPackPromotionPreflight().Error() {
				return
			}
		}
		t.Fatalf("missing unsupported promotion: %+v", stats.Phases)
	}
	if len(stats.LeafGenerationPacks) == 0 || !stats.LeafGenerationPacks[0].Ran {
		t.Fatalf("expected leaf-generation-pack-1 to run; packs=%+v", stats.LeafGenerationPacks)
	}
	if scansDuringLeafPack1 != 0 {
		t.Fatalf("expected initial audit to seed leaf-pack carry and skip pass-1 rescan, got %d reachability scans during leaf-generation-pack-1", scansDuringLeafPack1)
	}
}

func TestCompactStorage_DefersStaleRootErrorAcrossPhases(t *testing.T) {
	staleJoined := errors.Join(ErrRecoverableRootSetStale, rootpublication.ErrInvalidCandidate)
	wrappedStale := fmt.Errorf("leaf-generation-pack-1: %w", staleJoined)
	realErr := errors.New("disk I/O failure")

	if !IsCompactStorageOnlyStaleRootError(staleJoined) {
		t.Fatal("expected IsCompactStorageOnlyStaleRootError=true for joined stale + invalid candidate")
	}
	if !IsCompactStorageOnlyStaleRootError(wrappedStale) {
		t.Fatal("expected IsCompactStorageOnlyStaleRootError=true for wrapped joined stale error")
	}
	if IsCompactStorageOnlyStaleRootError(errors.Join(staleJoined, realErr)) {
		t.Fatal("expected IsCompactStorageOnlyStaleRootError=false when joined with real I/O error")
	}
	if IsCompactStorageOnlyStaleRootError(errors.Join(staleJoined, rootpublication.ErrRecoveryRequired)) {
		t.Fatal("expected IsCompactStorageOnlyStaleRootError=false when joined with ErrRecoveryRequired")
	}

	for _, phaseName := range []string{"value-log-rewrite", "system-metadata-gc"} {
		t.Run(phaseName, func(t *testing.T) {
			var database DB
			var stats CompactStorageStats
			err := database.runCompactStorageReclamationPhase(context.Background(), &stats, phaseName, func() error {
				return staleJoined
			})
			if err != nil {
				t.Fatalf("expected phase %q to defer stale root error, got err=%v", phaseName, err)
			}
			if len(stats.Phases) != 1 || stats.Phases[0].Status != CompactStoragePhaseStatusDeferred || !stats.Phases[0].Skipped {
				t.Fatalf("unexpected phase stats for %q: %+v", phaseName, stats.Phases)
			}
		})
	}
}

func BenchmarkMaintenanceReachabilityScan_ProtectedRoots(b *testing.B) {
	dir := b.TempDir()
	d, err := Open(Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
		LeafPrefixCompression:      true,
		IndexColumnarLeaves:        true,
		IndexPackedValuePtr:        true,
		LeafPageReadCacheEntries:   -1,
		ValueLog: ValueLogOptions{
			Compression:   ValueLogCompressionAuto,
			ReadIntegrity: IntegritySkipChecksums,
		},
	})
	if err != nil {
		b.Fatalf("Open: %v", err)
	}
	leafLog := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
	leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
	leafLog.blockCompression = true
	d.SetLeafPageLog(leafLog)
	b.Cleanup(func() {
		d.SetLeafPageLog(nil)
		_ = leafLog.Close()
		_ = d.Close()
	})

	const totalKeys = 16000
	val := bytes.Repeat([]byte("bench-outer-leaf-value-"), 8)
	for base := 0; base < totalKeys; base += 1000 {
		batch := d.NewBatch()
		for i := 0; i < 1000; i++ {
			k := base + i
			if err := batch.Set([]byte(fmt.Sprintf("k/%07d", k)), val); err != nil {
				_ = batch.Close()
				b.Fatalf("Set: %v", err)
			}
		}
		if err := batch.WriteSync(); err != nil {
			_ = batch.Close()
			b.Fatalf("WriteSync: %v", err)
		}
		_ = batch.Close()
	}

	snap := d.AcquireSnapshot()
	if snap == nil {
		b.Fatal("AcquireSnapshot returned nil")
	}
	b.Cleanup(func() { _ = snap.Close() })

	collectors := maintenanceReachabilityLeafGenerationTotals |
		maintenanceReachabilityValueLogRefCounts |
		maintenanceReachabilityValueLogLiveBytes

	b.Run("DuplicateProtectedRoots_StreamDirect", func(b *testing.B) {
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := d.maintenanceReachabilityScan(context.Background(), snap, maintenanceReachabilityScanOptions{
				Collectors:              collectors,
				ProtectedRootIDs:        []uint64{snap.state.RootPageID},
				ProtectedSystemRootIDs:  []uint64{snap.state.SystemRootPageID},
				DisableLeafSubtreeCache: true,
			})
			if err != nil {
				b.Fatalf("scan: %v", err)
			}
			if res.rootUsesAllOuterLeafRefs == nil {
				b.Fatal("expected streamDirect active")
			}
		}
	})
	_ = page.PageSize
}
