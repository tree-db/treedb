package db

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"reflect"
	"sync/atomic"
	"testing"

	batchpkg "treedb.dev/engine/batch"
	"treedb.dev/engine/page"
	"treedb.dev/internal/iterator"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
	"treedb.dev/internal/storagemaintenance"
	"treedb.dev/internal/valuelog"
)

func e7OpenPackAndVlogTestDB(t *testing.T) (*DB, *rewriteWriter, string) {
	t.Helper()
	dir := t.TempDir()
	d, err := Open(Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
		LeafPrefixCompression:      true,
		IndexColumnarLeaves:        true,
		IndexPackedValuePtr:        true,
		ValueLog: ValueLogOptions{
			PointerThreshold: 64,
			Compression:      ValueLogCompressionOff,
			ReadIntegrity:    IntegrityVerify,
		},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	leafLog := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
	leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
	d.SetLeafPageLog(leafLog)
	t.Cleanup(func() { closeNoErr(t, leafLog) })
	t.Cleanup(func() {
		if err := d.Close(); err != nil {
			logOriginalCleanupDiagnostic(t, err)
			t.Fatalf("close: %v", err)
		}
	})
	return d, leafLog, dir
}

func e7WriteVlogSegment(t *testing.T, dir string, lane, seq uint32, ridBase uint64, values [][]byte) (uint32, []page.ValuePtr) {
	t.Helper()
	fileID, err := valuelog.EncodeFileID(lane, seq)
	if err != nil {
		t.Fatalf("EncodeFileID(%d,%d): %v", lane, seq, err)
	}
	path := valuelog.SegmentPath(ValueLogDirPath(dir), fileID)
	w, err := valuelog.NewWriter(path, fileID)
	if err != nil {
		t.Fatalf("NewWriter(%s): %v", path, err)
	}
	ptrs := make([]page.ValuePtr, len(values))
	for i, val := range values {
		ptr, err := w.Append(0, nil, ridBase+uint64(i), val)
		if err != nil {
			_ = w.Close()
			t.Fatalf("Append(%d): %v", i, err)
		}
		ptrs[i] = ptr
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close(%s): %v", path, err)
	}
	registerTestValueLogProducer(t, dir, path, fileID)
	return fileID, ptrs
}

func e7AssertBothLedgersMatchColdScan(t *testing.T, d *DB, label string) {
	t.Helper()
	ctx := context.Background()
	snap := d.AcquireSnapshot()
	if snap == nil {
		t.Fatalf("%s: AcquireSnapshot returned nil", label)
	}
	defer func() { _ = snap.Close() }()

	// Forced cold scan bypassing leaf subtree cache and ledgers.
	cold, err := d.maintenanceReachabilityScan(ctx, snap, maintenanceReachabilityScanOptions{
		Collectors: maintenanceReachabilityValueLogRefCounts |
			maintenanceReachabilityValueLogLiveBytes |
			maintenanceReachabilityLeafGenerationTotals,
		DisableLeafSubtreeCache: true,
	})
	if err != nil {
		t.Fatalf("%s: cold maintenanceReachabilityScan: %v", label, err)
	}

	// 1. Verify leafGenerationLedger exact byte-for-byte parity.
	d.mu.RLock()
	manifest := d.leafGenerationManifest.clone()
	d.mu.RUnlock()
	leafBasis, ok := captureLeafGenerationLedgerBasis(snap, manifest)
	if !ok {
		t.Fatalf("%s: captureLeafGenerationLedgerBasis failed", label)
	}
	ll := d.existingLeafGenerationLedger()
	if ll == nil {
		t.Fatalf("%s: expected leafGenerationLedger", label)
	}
	gotLeaf, leafHit := ll.lookupPlanTotals(d, leafBasis)
	if !leafHit {
		ll.mu.RLock()
		valid, gotBasis := ll.valid, ll.basis
		ll.mu.RUnlock()
		t.Fatalf("%s: leafGenerationLedger miss (valid=%v basis=%+v want=%+v)", label, valid, gotBasis, leafBasis)
	}
	wantLeaf := make(map[uint64]leafGenerationLiveTotals, len(cold.leafGenerationLive.Generations))
	for genID, tot := range cold.leafGenerationLive.Generations {
		if genID == 0 || (tot.LivePages == 0 && tot.LiveBytes == 0) {
			continue
		}
		wantLeaf[genID] = tot
	}
	gotLeafClean := make(map[uint64]leafGenerationLiveTotals, len(gotLeaf.Generations))
	for genID, tot := range gotLeaf.Generations {
		if genID == 0 || (tot.LivePages == 0 && tot.LiveBytes == 0) {
			continue
		}
		gotLeafClean[genID] = tot
	}
	if !reflect.DeepEqual(gotLeafClean, wantLeaf) {
		t.Fatalf("%s: leafGenerationLedger mismatch:\ngot:  %+v\nwant: %+v", label, gotLeafClean, wantLeaf)
	}

	// 2. Verify valueLogSegmentLedger exact byte-for-byte parity.
	vlogBasis, ok := captureValueLogSegmentLedgerBasis(snap)
	if !ok {
		t.Fatalf("%s: captureValueLogSegmentLedgerBasis failed", label)
	}
	vl := d.existingValueLogSegmentLedger()
	if vl == nil {
		t.Fatalf("%s: expected valueLogSegmentLedger", label)
	}
	gotRefs, gotBytes, _, vlogHit := vl.lookupPlanTotals(d, vlogBasis, snap.state.ValueLogSet)
	if !vlogHit {
		vl.mu.RLock()
		valid, liveBytesValid, gotBasis := vl.valid, vl.liveBytesValid, vl.basis
		vl.mu.RUnlock()
		t.Fatalf("%s: valueLogSegmentLedger miss (valid=%v liveBytesValid=%v basis=%+v want=%+v)",
			label, valid, liveBytesValid, gotBasis, vlogBasis)
	}
	if !reflect.DeepEqual(gotRefs, cold.valueLogReferencedSegments) {
		t.Fatalf("%s: valueLogSegmentLedger refs mismatch:\ngot:  %v\nwant: %v", label, gotRefs, cold.valueLogReferencedSegments)
	}
	if !reflect.DeepEqual(gotBytes, cold.valueLogLiveBytesBySegment) {
		t.Fatalf("%s: valueLogSegmentLedger liveBytes mismatch:\ngot:  %v\nwant: %v", label, gotBytes, cold.valueLogLiveBytesBySegment)
	}
	vl.mu.RLock()
	for fid, cnt := range cold.valueLogRefCounts {
		if cnt == 0 || !isOrdinaryValueLogFileID(fid) {
			continue
		}
		if got := vl.totals[fid].liveRefs; got != cnt {
			vl.mu.RUnlock()
			t.Fatalf("%s: valueLogSegmentLedger file %d liveRefs=%d want %d", label, fid, got, cnt)
		}
	}
	vl.mu.RUnlock()
}

func e7MustPointerMemtable(t *testing.T, entries []struct {
	key string
	ptr page.ValuePtr
}) *memtable.AppendOnly {
	t.Helper()
	m := memtable.NewAppendOnlyWithEntryCapacity(len(entries))
	for _, e := range entries {
		m.SetEntry([]byte(e.key), nil, e.ptr, node.FlagPointer)
	}
	m.Freeze()
	return m
}

func TestLeafGenerationLedger_RemainsValidAcrossPackVlogRewriteAndStorageMaintenance(t *testing.T) {
	requireLeafGenerationPackPromotionSupport(t)
	ctx := context.Background()
	d, leafLog, dir := e7OpenPackAndVlogTestDB(t)

	// Create 3 sealed ordinary value_vlog segments with large values referenced
	// by BOTH user root and two collection roots (colA, colB).
	makeVals := func(prefix byte, count int) [][]byte {
		out := make([][]byte, count)
		for i := range out {
			out[i] = bytes.Repeat([]byte{prefix + byte(i%17)}, 512)
		}
		return out
	}
	_, userSeg1Ptrs := e7WriteVlogSegment(t, dir, 0, 1, 1000, makeVals('a', 60))
	_, colASeg2Ptrs := e7WriteVlogSegment(t, dir, 0, 2, 2000, makeVals('b', 60))
	_, colBSeg3Ptrs := e7WriteVlogSegment(t, dir, 0, 3, 3000, makeVals('c', 60))
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	// Generation 1: seed user root across multiple outer leaves + colA & colB.
	b1 := d.NewBatch().(*Batch)
	for i, ptr := range userSeg1Ptrs {
		b1.SetPointer([]byte(fmt.Sprintf("user/%04d", i)), ptr)
	}
	if err := b1.WriteSync(); err != nil {
		t.Fatalf("user seed WriteSync: %v", err)
	}
	_ = b1.Close()

	colADesc := append(append([]byte(nil), collectionRootDescriptorPrefixBytes...), "colA"...)
	colBDesc := append(append([]byte(nil), collectionRootDescriptorPrefixBytes...), "colB"...)
	colABatch := batchpkg.New(nil, 256)
	for i, ptr := range colASeg2Ptrs {
		colABatch.SetPointer([]byte(fmt.Sprintf("colA/%04d", i)), ptr)
	}
	colBBatch := batchpkg.New(nil, 256)
	for i, ptr := range colBSeg3Ptrs {
		colBBatch.SetPointer([]byte(fmt.Sprintf("colB/%04d", i)), ptr)
	}
	_, colRoots, err := d.PublishOrderedRootDeltaBatchGroupWithSystemDeltaBuilder(
		[]OrderedRootDeltaBatchPublishInput{
			{BaseRoot: 0, Delta: colABatch},
			{BaseRoot: 0, Delta: colBBatch},
		},
		func(newRoots []uint64) (iterator.UnsafeIterator, error) {
			sys := memtable.NewAppendOnlyWithEntryCapacity(2)
			sys.Set(colADesc, encodeCollectionRootDescriptorRootID(newRoots[0]))
			sys.Set(colBDesc, encodeCollectionRootDescriptorRootID(newRoots[1]))
			sys.Freeze()
			return sys.NewIterator(nil, nil), nil
		},
	)
	_ = colABatch.Close()
	_ = colBBatch.Close()
	if err != nil {
		t.Fatalf("initial collection publish: %v", err)
	}
	colARoot, colBRoot := colRoots[0], colRoots[1]
	if err := leafLog.Flush(); err != nil {
		t.Fatalf("leafLog.Flush gen1: %v", err)
	}

	// Rotate leaf generation so gen1 becomes sealed, then churn ~60% of user +
	// collection keys in gen2 so gen1 has dead leaves and value_vlog segments
	// 1/2/3 become sparse rewrite candidates.
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf gen1->gen2: %v", err)
	}
	b2 := d.NewBatch().(*Batch)
	for i := 0; i < 36; i++ {
		if err := b2.Delete([]byte(fmt.Sprintf("user/%04d", i))); err != nil {
			t.Fatalf("user delete: %v", err)
		}
	}
	for i := 0; i < 16; i++ {
		if err := b2.Set([]byte(fmt.Sprintf("user-inline/%04d", i)), bytes.Repeat([]byte{'x'}, 40)); err != nil {
			t.Fatalf("user inline set: %v", err)
		}
	}
	if err := b2.WriteSync(); err != nil {
		t.Fatalf("user churn WriteSync: %v", err)
	}
	_ = b2.Close()

	colAChurn := batchpkg.New(nil, 256)
	for i := 0; i < 36; i++ {
		_ = colAChurn.Delete([]byte(fmt.Sprintf("colA/%04d", i)))
	}
	colBChurn := batchpkg.New(nil, 256)
	for i := 0; i < 36; i++ {
		_ = colBChurn.Delete([]byte(fmt.Sprintf("colB/%04d", i)))
	}
	_, colRoots2, err := d.PublishOrderedRootDeltaBatchGroupWithSystemDeltaBuilder(
		[]OrderedRootDeltaBatchPublishInput{
			{BaseRoot: colARoot, Delta: colAChurn},
			{BaseRoot: colBRoot, Delta: colBChurn},
		},
		func(newRoots []uint64) (iterator.UnsafeIterator, error) {
			sys := memtable.NewAppendOnlyWithEntryCapacity(2)
			sys.Set(colADesc, encodeCollectionRootDescriptorRootID(newRoots[0]))
			sys.Set(colBDesc, encodeCollectionRootDescriptorRootID(newRoots[1]))
			sys.Freeze()
			return sys.NewIterator(nil, nil), nil
		},
	)
	_ = colAChurn.Close()
	_ = colBChurn.Close()
	if err != nil {
		t.Fatalf("churn collection publish: %v", err)
	}
	colARoot, colBRoot = colRoots2[0], colRoots2[1]
	if err := leafLog.Flush(); err != nil {
		t.Fatalf("leafLog.Flush gen2: %v", err)
	}

	// Rotate once more so gen2 is also sealed and gen3 is active writable.
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf gen2->gen3: %v", err)
	}
	writeLeafGenerationKeys(t, d, "gen3-live", 12, 'z')
	if err := leafLog.Flush(); err != nil {
		t.Fatalf("leafLog.Flush gen3: %v", err)
	}

	// Initial seed: one CompactStoragePlan + LeafGenerationPlan seeds BOTH ledgers.
	initialPlan, err := d.LeafGenerationPlan(ctx, LeafGenerationPlanOptions{Force: true})
	if err != nil {
		t.Fatalf("initial LeafGenerationPlan: %v", err)
	}
	if _, err := d.CompactStoragePlan(ctx, CompactStorageOptions{AllowStaleAuditSnapshot: true}); err != nil {
		t.Fatalf("initial CompactStoragePlan: %v", err)
	}
	e7AssertBothLedgersMatchColdScan(t, d, "after-initial-seed")

	// Pick sealed generations with live pages to pack across user + collections.
	var packGenIDs []uint64
	for _, g := range initialPlan.Generations {
		if g.State == leafGenerationStateSealed && g.LivePages > 0 {
			packGenIDs = append(packGenIDs, g.GenerationID)
		}
	}
	if len(packGenIDs) == 0 {
		t.Fatalf("expected at least 1 sealed leaf generation with live pages, plan=%+v", initialPlan)
	}

	// Hook maintenanceReachabilityScan AFTER initial seed. Every subsequent
	// maintenance step MUST trigger 0 reachability scans!
	var reachScans atomic.Int64
	restoreScanHook := setMaintenanceReachabilityScanHookForTesting(func(maintenanceReachabilityResult) {
		reachScans.Add(1)
	})
	defer restoreScanHook()

	// Step 1: LeafGenerationPack across user + collection + system roots (dual-root).
	packStats, err := d.LeafGenerationPack(ctx, LeafGenerationPackOptions{
		GenerationIDs: packGenIDs,
		Force:         true,
		Sync:          true,
	})
	if err != nil {
		t.Fatalf("LeafGenerationPack: %v", err)
	}
	if packStats.GenerationsMatched == 0 {
		t.Fatalf("expected LeafGenerationPack to pack generations, got stats=%+v", packStats)
	}
	if got := reachScans.Load(); got != 0 {
		t.Fatalf("LeafGenerationPack triggered %d reachability scan(s); want 0", got)
	}
	if ll := d.existingLeafGenerationLedger(); ll != nil {
		ll.drainPending(d)
		ll.mu.RLock()
		packLeafValid := ll.valid
		ll.mu.RUnlock()
		if !packLeafValid {
			t.Fatalf("LeafGenerationPack invalidated leafGenerationLedger (want valid)")
		}
	}
	if vl := d.existingValueLogSegmentLedger(); vl != nil && !vl.isValid() {
		t.Fatalf("LeafGenerationPack invalidated valueLogSegmentLedger (want valid)")
	}

	// Step 2: ValueLogRewriteOnline across both user root and collection roots.
	rewriteStats, err := d.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
		BatchSize:     32,
		SyncEachBatch: true,
	})
	if err != nil {
		t.Fatalf("ValueLogRewriteOnline: %v", err)
	}
	if rewriteStats.RecordsCopied == 0 {
		t.Fatalf("expected ValueLogRewriteOnline to copy records, got %+v", rewriteStats)
	}
	if got := reachScans.Load(); got != 0 {
		t.Fatalf("ValueLogRewriteOnline triggered %d reachability scan(s); want 0", got)
	}
	if ll := d.existingLeafGenerationLedger(); ll != nil {
		ll.drainPending(d)
		ll.mu.RLock()
		rewriteLeafValid := ll.valid
		ll.mu.RUnlock()
		if !rewriteLeafValid {
			t.Fatalf("ValueLogRewriteOnline invalidated leafGenerationLedger (want valid)")
		}
	}
	if vl := d.existingValueLogSegmentLedger(); vl != nil {
		vl.mu.RLock()
		rewriteVlogValid := vl.valid && vl.liveBytesValid
		vl.mu.RUnlock()
		if !rewriteVlogValid {
			t.Fatalf("ValueLogRewriteOnline invalidated valueLogSegmentLedger (want valid+liveBytesValid)")
		}
	}

	// Refresh current colARoot/colBRoot IDs after pack & rewrite relocated them.
	readDescRoot := func(descKey []byte) uint64 {
		val, found, err := d.GetSystemEntry(descKey)
		if err != nil || !found {
			t.Fatalf("GetSystemEntry(%q): found=%v err=%v", string(descKey), found, err)
		}
		ids, err := decodeCollectionRootDescriptorRootIDs(descKey, val.Value, false)
		if err != nil || len(ids) != 1 {
			t.Fatalf("decodeCollectionRootDescriptorRootIDs(%q): ids=%v err=%v", string(descKey), ids, err)
		}
		return ids[0]
	}
	colARoot = readDescRoot(colADesc)
	colBRoot = readDescRoot(colBDesc)

	// Step 3: StorageMaintenance ordered-root publish mutating colA & colB with
	// value_vlog pointers and updating both descriptors.
	_, maintSeg4Ptrs := e7WriteVlogSegment(t, dir, 0, 100, 4000, makeVals('d', 30))
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet(maintSeg): %v", err)
	}
	maintIterA := e7MustPointerMemtable(t, []struct {
		key string
		ptr page.ValuePtr
	}{
		{key: "colA/maint/0001", ptr: maintSeg4Ptrs[0]},
		{key: "colA/maint/0002", ptr: maintSeg4Ptrs[1]},
		{key: "colA/maint/0003", ptr: maintSeg4Ptrs[2]},
	}).NewIterator(nil, nil)
	maintIterB := e7MustPointerMemtable(t, []struct {
		key string
		ptr page.ValuePtr
	}{
		{key: "colB/maint/0001", ptr: maintSeg4Ptrs[10]},
		{key: "colB/maint/0002", ptr: maintSeg4Ptrs[11]},
	}).NewIterator(nil, nil)
	_, maintNewRoots, err := d.PublishOrderedRootDeltaGroupWithPreflightMaintenanceSystemDeltaBuilder(
		storagemaintenance.ColumnAssetRewritePlan(),
		[]StorageMaintenanceRootDeltaPublishInput{
			{BaseRoot: colARoot, Iter: maintIterA},
			{BaseRoot: colBRoot, Iter: maintIterB},
		},
		nil,
		func(newRoots []uint64) (iterator.UnsafeIterator, error) {
			sys := memtable.NewAppendOnlyWithEntryCapacity(2)
			sys.Set(colADesc, encodeCollectionRootDescriptorRootID(newRoots[0]))
			sys.Set(colBDesc, encodeCollectionRootDescriptorRootID(newRoots[1]))
			sys.Freeze()
			return sys.NewIterator(nil, nil), nil
		},
	)
	if err != nil {
		t.Fatalf("StorageMaintenance PublishOrderedRootDeltaGroup: %v", err)
	}
	if len(maintNewRoots) != 2 {
		t.Fatalf("unexpected maintNewRoots=%v", maintNewRoots)
	}
	if err := leafLog.Flush(); err != nil {
		t.Fatalf("leafLog.Flush post-maint: %v", err)
	}
	if got := reachScans.Load(); got != 0 {
		t.Fatalf("StorageMaintenance ordered-root publish triggered %d reachability scan(s); want 0", got)
	}
	if ll := d.existingLeafGenerationLedger(); ll != nil {
		ll.drainPending(d)
		ll.mu.RLock()
		maintLeafValid := ll.valid
		ll.mu.RUnlock()
		if !maintLeafValid {
			t.Fatalf("StorageMaintenance invalidated leafGenerationLedger (want valid)")
		}
	}
	if vl := d.existingValueLogSegmentLedger(); vl != nil {
		vl.mu.RLock()
		maintVlogValid := vl.valid && vl.liveBytesValid
		vl.mu.RUnlock()
		if !maintVlogValid {
			t.Fatalf("StorageMaintenance invalidated valueLogSegmentLedger (want valid+liveBytesValid)")
		}
	}

	// Step 4: LeafGenerationGC (reclaiming packed source generations).
	if _, err := d.LeafGenerationGC(ctx, LeafGenerationGCOptions{}); err != nil {
		t.Fatalf("LeafGenerationGC: %v", err)
	}
	if got := reachScans.Load(); got != 0 {
		t.Fatalf("LeafGenerationGC triggered %d reachability scan(s); want 0", got)
	}

	// Step 5: CompactStoragePlan (must hit both warm ledgers with 0 scans).
	if _, err := d.CompactStoragePlan(ctx, CompactStorageOptions{AllowStaleAuditSnapshot: true}); err != nil {
		t.Fatalf("final CompactStoragePlan: %v", err)
	}
	if got := reachScans.Load(); got != 0 {
		t.Fatalf("final CompactStoragePlan triggered %d reachability scan(s); want 0", got)
	}

	// Unhook scan counter before running forced cold scan parity verification.
	restoreScanHook()
	e7AssertBothLedgersMatchColdScan(t, d, "after-pack-vlog-rewrite-storage-maint-gc-plan")
}

func TestE7_ValueLogRewriteOnlinePreservesLedgersWhenRefTrackerCold(t *testing.T) {
	ctx := context.Background()
	for _, syncEachBatch := range []bool{false, true} {
		t.Run(fmt.Sprintf("sync_each_batch=%t", syncEachBatch), func(t *testing.T) {
			d, leafLog, dir := e7OpenPackAndVlogTestDB(t)
			makeVals := func(prefix byte, count int) [][]byte {
				out := make([][]byte, count)
				for i := range out {
					out[i] = bytes.Repeat([]byte{prefix + byte(i%13)}, 512)
				}
				return out
			}
			_, userPtrs := e7WriteVlogSegment(t, dir, 0, 1, 1000, makeVals('u', 40))
			_, colPtrs := e7WriteVlogSegment(t, dir, 0, 2, 2000, makeVals('v', 40))
			if err := d.RefreshValueLogSet(); err != nil {
				t.Fatalf("RefreshValueLogSet: %v", err)
			}

			b := d.NewBatch().(*Batch)
			for i, ptr := range userPtrs {
				b.SetPointer([]byte(fmt.Sprintf("u/%04d", i)), ptr)
			}
			if err := b.WriteSync(); err != nil {
				t.Fatalf("user WriteSync: %v", err)
			}
			_ = b.Close()

			descKey := append(append([]byte(nil), collectionRootDescriptorPrefixBytes...), "coldcol"...)
			colBatch := batchpkg.New(nil, 256)
			for i, ptr := range colPtrs {
				colBatch.SetPointer([]byte(fmt.Sprintf("c/%04d", i)), ptr)
			}
			_, colRoots, err := d.PublishOrderedRootDeltaBatchGroupWithSystemDeltaBuilder(
				[]OrderedRootDeltaBatchPublishInput{{BaseRoot: 0, Delta: colBatch}},
				func(newRoots []uint64) (iterator.UnsafeIterator, error) {
					sys := memtable.NewAppendOnlyWithEntryCapacity(1)
					sys.Set(descKey, encodeCollectionRootDescriptorRootID(newRoots[0]))
					sys.Freeze()
					return sys.NewIterator(nil, nil), nil
				},
			)
			_ = colBatch.Close()
			if err != nil {
				t.Fatalf("collection init publish: %v", err)
			}
			colRoot := colRoots[0]

			// Delete 60% of keys so both segments become rewrite candidates.
			bDel := d.NewBatch().(*Batch)
			for i := 0; i < 24; i++ {
				_ = bDel.Delete([]byte(fmt.Sprintf("u/%04d", i)))
			}
			if err := bDel.WriteSync(); err != nil {
				t.Fatalf("user del WriteSync: %v", err)
			}
			_ = bDel.Close()

			colDel := batchpkg.New(nil, 256)
			for i := 0; i < 24; i++ {
				_ = colDel.Delete([]byte(fmt.Sprintf("c/%04d", i)))
			}
			if _, _, err := d.PublishOrderedRootDeltaBatchGroupWithSystemDeltaBuilder(
				[]OrderedRootDeltaBatchPublishInput{{BaseRoot: colRoot, Delta: colDel}},
				func(newRoots []uint64) (iterator.UnsafeIterator, error) {
					sys := memtable.NewAppendOnlyWithEntryCapacity(1)
					sys.Set(descKey, encodeCollectionRootDescriptorRootID(newRoots[0]))
					sys.Freeze()
					return sys.NewIterator(nil, nil), nil
				},
			); err != nil {
				_ = colDel.Close()
				t.Fatalf("collection del publish: %v", err)
			}
			_ = colDel.Close()
			if err := leafLog.Flush(); err != nil {
				t.Fatalf("leafLog.Flush: %v", err)
			}

			// Seed both ledgers, then explicitly invalidate valueLogRefTracker.
			if _, err := d.LeafGenerationPlan(ctx, LeafGenerationPlanOptions{Force: true}); err != nil {
				t.Fatalf("seed LeafGenerationPlan: %v", err)
			}
			if _, err := d.CompactStoragePlan(ctx, CompactStorageOptions{AllowStaleAuditSnapshot: true}); err != nil {
				t.Fatalf("seed CompactStoragePlan: %v", err)
			}
			e7AssertBothLedgersMatchColdScan(t, d, "before-cold-tracker-rewrite")
			if d.valueLogRefTracker != nil {
				d.valueLogRefTracker.invalidate()
			}

			stats, err := d.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
				BatchSize:     16,
				SyncEachBatch: syncEachBatch,
			})
			if err != nil {
				t.Fatalf("ValueLogRewriteOnline: %v", err)
			}
			if stats.RecordsCopied == 0 {
				t.Fatalf("expected ValueLogRewriteOnline to copy records, got %+v", stats)
			}

			// Both ledgers MUST remain valid (with liveBytesValid=true) and
			// match a forced cold scan byte-for-byte even though
			// valueLogRefTracker was cold when ValueLogRewriteOnline began!
			e7AssertBothLedgersMatchColdScan(t, d, "after-cold-tracker-rewrite")
		})
	}
}

func TestE7_FailClosedOnCollectionDropDeleteRangeAndDualRootMismatch(t *testing.T) {
	ctx := context.Background()

	t.Run("DualRootMismatchWithoutPackVerified", func(t *testing.T) {
		l := newLeafGenerationLedger()
		inc := testLeafGenIncarnation()
		basis := leafGenerationLedgerBasis{
			commitSeq:                  10,
			userRootPageID:             100,
			systemRootPageID:           200,
			leafGenerationStateVersion: 1,
			manifestRevision:           1,
			incarnation:                inc,
		}
		if !l.seed(basis, map[uint64]leafGenerationLiveTotals{1: {LivePages: 2, LiveBytes: 8192}}) {
			t.Fatal("seed failed")
		}
		step := leafGenerationLedgerStep{
			indexID:                inc.indexID,
			commitSeq:              11,
			oldUserRootID:          100,
			oldSysRootID:           200,
			newUserRootID:          101, // user root changed
			newSysRootID:           201, // AND system root changed
			oldLeafGenStateVersion: 1,
			newLeafGenStateVersion: 2,
			newManifestRevision:    2,
			leafPtrsExact:          true,
			leafRawIndexID:         inc.indexID,
			leafRawInput:           100,
			leafRawOutput:          101,
		}
		rs := l.preResolveStepOffLock(nil, nil, step, nil, nil)
		l.mu.Lock()
		l.applyResolvedStepLocked(rs)
		stillValid := l.valid
		l.mu.Unlock()
		if stillValid {
			t.Fatal("expected dual-root transition without leafPtrsPackVerified to fail closed")
		}
	})

	t.Run("PackVerifiedDualRootMismatchesAndUnderflowFailClosed", func(t *testing.T) {
		inc := testLeafGenIncarnation()
		seedLedger := func() *leafGenerationLedger {
			l := newLeafGenerationLedger()
			basis := leafGenerationLedgerBasis{
				commitSeq:                  10,
				userRootPageID:             100,
				systemRootPageID:           200,
				leafGenerationStateVersion: 1,
				manifestRevision:           1,
				incarnation:                inc,
			}
			if !l.seed(basis, map[uint64]leafGenerationLiveTotals{1: {LivePages: 2, LiveBytes: 8192}}) {
				t.Fatal("seed failed")
			}
			return l
		}
		cases := []struct {
			name string
			rs   leafGenerationResolvedStep
		}{
			{
				name: "wrong-index-id",
				rs: leafGenerationResolvedStep{
					step: leafGenerationLedgerStep{
						indexID:                inc.indexID,
						commitSeq:              11,
						oldUserRootID:          100,
						oldSysRootID:           200,
						newUserRootID:          101,
						newSysRootID:           201,
						oldLeafGenStateVersion: 1,
						newLeafGenStateVersion: 2,
						newManifestRevision:    2,
						leafPtrsExact:          true,
						leafPtrsPackVerified:   true,
						leafRawIndexID:         inc.indexID + 99,
						leafRawInput:           100,
						leafRawOutput:          101,
					},
					resolved:  true,
					resolveOK: true,
				},
			},
			{
				name: "wrong-output-root",
				rs: leafGenerationResolvedStep{
					step: leafGenerationLedgerStep{
						indexID:                inc.indexID,
						commitSeq:              11,
						oldUserRootID:          100,
						oldSysRootID:           200,
						newUserRootID:          101,
						newSysRootID:           201,
						oldLeafGenStateVersion: 1,
						newLeafGenStateVersion: 2,
						newManifestRevision:    2,
						leafPtrsExact:          true,
						leafPtrsPackVerified:   true,
						leafRawIndexID:         inc.indexID,
						leafRawInput:           100,
						leafRawOutput:          999,
					},
					resolved:  true,
					resolveOK: true,
				},
			},
			{
				name: "commit-seq-gap",
				rs: leafGenerationResolvedStep{
					step: leafGenerationLedgerStep{
						indexID:                inc.indexID,
						commitSeq:              12, // gap: expected 11
						oldUserRootID:          100,
						oldSysRootID:           200,
						newUserRootID:          101,
						newSysRootID:           201,
						oldLeafGenStateVersion: 1,
						newLeafGenStateVersion: 2,
						newManifestRevision:    2,
						leafPtrsExact:          true,
						leafPtrsPackVerified:   true,
						leafRawIndexID:         inc.indexID,
						leafRawInput:           100,
						leafRawOutput:          101,
					},
					resolved:  true,
					resolveOK: true,
				},
			},
			{
				name: "missing-resolution",
				rs: leafGenerationResolvedStep{
					step: leafGenerationLedgerStep{
						indexID:                inc.indexID,
						commitSeq:              11,
						oldUserRootID:          100,
						oldSysRootID:           200,
						newUserRootID:          101,
						newSysRootID:           201,
						oldLeafGenStateVersion: 1,
						newLeafGenStateVersion: 2,
						newManifestRevision:    2,
						leafPtrsExact:          true,
						leafPtrsPackVerified:   true,
						leafRawIndexID:         inc.indexID,
						leafRawInput:           100,
						leafRawOutput:          101,
					},
					resolved:  true,
					resolveOK: false,
				},
			},
			{
				name: "underflow",
				rs: leafGenerationResolvedStep{
					step: leafGenerationLedgerStep{
						indexID:                inc.indexID,
						commitSeq:              11,
						oldUserRootID:          100,
						oldSysRootID:           200,
						newUserRootID:          101,
						newSysRootID:           201,
						oldLeafGenStateVersion: 1,
						newLeafGenStateVersion: 2,
						newManifestRevision:    2,
						leafPtrsExact:          true,
						leafPtrsPackVerified:   true,
						leafRawIndexID:         inc.indexID,
						leafRawInput:           100,
						leafRawOutput:          101,
					},
					resolved:  true,
					resolveOK: true,
					addByGen:  map[uint64]leafGenDelta{2: {pages: 1, bytes: 4096}},
					retByGen:  map[uint64]leafGenDelta{1: {pages: 3, bytes: 8192}}, // underflow: live is 2
				},
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				l := seedLedger()
				l.mu.Lock()
				l.applyResolvedStepLocked(tc.rs)
				stillValid := l.valid
				l.mu.Unlock()
				if stillValid {
					t.Fatalf("case %s: expected leafGenerationLedger to fail closed", tc.name)
				}
			})
		}

		// Positive control: exact dual-root pack step with matching indexID &
		// commitSeq == basis.commitSeq+1 succeeds and updates totals + staged.
		l := seedLedger()
		l.mu.Lock()
		l.applyResolvedStepLocked(leafGenerationResolvedStep{
			step: leafGenerationLedgerStep{
				indexID:                inc.indexID,
				commitSeq:              11,
				oldUserRootID:          100,
				oldSysRootID:           200,
				newUserRootID:          101,
				newSysRootID:           201,
				oldLeafGenStateVersion: 1,
				newLeafGenStateVersion: 2,
				newManifestRevision:    2,
				leafPtrsExact:          true,
				leafPtrsPackVerified:   true,
				leafRawIndexID:         inc.indexID,
				leafRawInput:           100,
				leafRawOutput:          101,
			},
			resolved:  true,
			resolveOK: true,
			addByGen:  map[uint64]leafGenDelta{2: {pages: 2, bytes: 7000}},
			retByGen:  map[uint64]leafGenDelta{1: {pages: 2, bytes: 8192}},
		})
		ok := l.valid && l.basis.commitSeq == 11 && l.basis.userRootPageID == 101 && l.basis.systemRootPageID == 201 &&
			l.totals[1] == (leafGenerationLiveTotals{}) && l.totals[2] == (leafGenerationLiveTotals{LivePages: 2, LiveBytes: 7000}) &&
			len(l.staged) == 1
		l.mu.Unlock()
		if !ok {
			t.Fatal("expected verified dual-root pack step to advance ledger totals and staged retirements")
		}
	})

	t.Run("LateAppendIncompleteFailsClosed", func(t *testing.T) {
		// When lateAppendIncomplete is true during LeafGenerationPack, packDelta
		// is nil (leafPtrsExact=false), so recordLeafGenerationLedgerCommitLocked
		// must fail closed on the next drain.
		d, leafLog, _ := e7OpenPackAndVlogTestDB(t)
		writeLeafGenerationKeys(t, d, "late", 32, 'l')
		if err := leafLog.Flush(); err != nil {
			t.Fatalf("leafLog.Flush: %v", err)
		}
		if _, err := d.LeafGenerationPlan(ctx, LeafGenerationPlanOptions{Force: true}); err != nil {
			t.Fatalf("seed LeafGenerationPlan: %v", err)
		}
		ll := d.existingLeafGenerationLedger()
		if ll == nil {
			t.Fatal("expected leafGenerationLedger")
		}
		// Simulate a pack commit whose packDelta was dropped due to
		// lateAppendIncomplete (delta == nil passed to recordLeafGenerationLedgerCommitLocked).
		oldState := d.state.Load()
		fakeNewState := *oldState
		fakeNewState.CommitSeq = oldState.CommitSeq + 1
		fakeNewState.RootPageID = oldState.RootPageID + 1000
		fakeNewState.SystemRootPageID = oldState.SystemRootPageID + 1000
		fakeNewState.LeafGenerationStateVersion = oldState.LeafGenerationStateVersion + 1
		d.recordLeafGenerationLedgerCommitLocked(d.idx.Load(), oldState, &fakeNewState, nil)
		ll.drainPending(d)
		ll.mu.RLock()
		stillValid := ll.valid
		ll.mu.RUnlock()
		if stillValid {
			t.Fatal("expected nil packDelta (lateAppendIncomplete) to fail closed on leafGenerationLedger")
		}
		if _, err := d.LeafGenerationPlan(ctx, LeafGenerationPlanOptions{Force: true}); err != nil {
			t.Fatalf("reseed LeafGenerationPlan: %v", err)
		}
		assertPlanMatchesFreshScan(t, d, "reseed-after-lateAppendIncomplete", 0)
	})

	t.Run("DeleteRangeFailsClosedAndReseedsCleanly", func(t *testing.T) {
		d, leafLog, _ := e7OpenPackAndVlogTestDB(t)
		writeLeafGenerationKeys(t, d, "dr", 40, 'm')
		if err := leafLog.Flush(); err != nil {
			t.Fatalf("leafLog.Flush: %v", err)
		}
		if _, err := d.LeafGenerationPlan(ctx, LeafGenerationPlanOptions{Force: true}); err != nil {
			t.Fatalf("seed LeafGenerationPlan: %v", err)
		}
		ll := d.existingLeafGenerationLedger()
		if ll == nil {
			t.Fatal("expected leafGenerationLedger")
		}

		b := d.NewBatch().(*Batch)
		if err := b.DeleteRange([]byte("dr/0000"), []byte("dr/0030")); err != nil {
			t.Fatalf("DeleteRange: %v", err)
		}
		if err := b.WriteSync(); err != nil {
			t.Fatalf("DeleteRange WriteSync: %v", err)
		}
		_ = b.Close()
		if err := leafLog.Flush(); err != nil {
			t.Fatalf("leafLog.Flush post-DeleteRange: %v", err)
		}

		ll.drainPending(d)
		ll.mu.RLock()
		stillValid := ll.valid
		ll.mu.RUnlock()
		if stillValid {
			t.Fatal("expected DeleteRange to fail closed on leafGenerationLedger")
		}
		// Re-seed cleanly and verify leafGenerationLedger parity.
		if _, err := d.LeafGenerationPlan(ctx, LeafGenerationPlanOptions{Force: true}); err != nil {
			t.Fatalf("reseed LeafGenerationPlan: %v", err)
		}
		assertPlanMatchesFreshScan(t, d, "reseed-after-DeleteRange", 0)
	})

	t.Run("WholeCollectionDropFailsClosedAndReseedsCleanly", func(t *testing.T) {
		d, leafLog, dir := e7OpenPackAndVlogTestDB(t)
		_, colPtrs := e7WriteVlogSegment(t, dir, 0, 1, 5000, [][]byte{
			bytes.Repeat([]byte{'q'}, 512),
			bytes.Repeat([]byte{'r'}, 512),
		})
		if err := d.RefreshValueLogSet(); err != nil {
			t.Fatalf("RefreshValueLogSet: %v", err)
		}
		// Keep one live user-root value_vlog pointer so valueLogSegmentLedger
		// has live ordinary segments to re-seed with liveBytesValid=true after drop.
		ub := d.NewBatch().(*Batch)
		ub.SetPointer([]byte("user/keep"), colPtrs[0])
		if err := ub.WriteSync(); err != nil {
			t.Fatalf("user keep WriteSync: %v", err)
		}
		_ = ub.Close()

		descKey := append(append([]byte(nil), collectionRootDescriptorPrefixBytes...), "dropme"...)
		initBatch := batchpkg.New(nil, 256)
		initBatch.SetPointer([]byte("k1"), colPtrs[0])
		initBatch.SetPointer([]byte("k2"), colPtrs[1])
		_, _, err := d.PublishOrderedRootDeltaBatchGroupWithSystemDeltaBuilder(
			[]OrderedRootDeltaBatchPublishInput{{BaseRoot: 0, Delta: initBatch}},
			func(newRoots []uint64) (iterator.UnsafeIterator, error) {
				sys := memtable.NewAppendOnlyWithEntryCapacity(1)
				sys.Set(descKey, encodeCollectionRootDescriptorRootID(newRoots[0]))
				sys.Freeze()
				return sys.NewIterator(nil, nil), nil
			},
		)
		_ = initBatch.Close()
		if err != nil {
			t.Fatalf("init collection publish: %v", err)
		}
		if err := leafLog.Flush(); err != nil {
			t.Fatalf("leafLog.Flush init: %v", err)
		}
		if _, err := d.CompactStoragePlan(ctx, CompactStorageOptions{AllowStaleAuditSnapshot: true}); err != nil {
			t.Fatalf("seed CompactStoragePlan: %v", err)
		}
		e7AssertBothLedgersMatchColdScan(t, d, "before-collection-drop")

		// Drop the collection by deleting its descriptor in SystemRootPageID.
		if _, _, err := d.PublishOrderedRootDeltaGroupWithSystemDeltaBuilder(
			nil,
			func([]uint64) (iterator.UnsafeIterator, error) {
				sys := memtable.NewAppendOnlyWithEntryCapacity(1)
				sys.Delete(descKey)
				sys.Freeze()
				return sys.NewIterator(nil, nil), nil
			},
		); err != nil {
			t.Fatalf("drop collection publish: %v", err)
		}
		if err := leafLog.Flush(); err != nil {
			t.Fatalf("leafLog.Flush drop: %v", err)
		}

		ll := d.existingLeafGenerationLedger()
		ll.drainPending(d)
		ll.mu.RLock()
		leafValid := ll.valid
		ll.mu.RUnlock()
		if leafValid {
			t.Fatal("expected whole-collection drop to fail closed on leafGenerationLedger")
		}
		vl := d.existingValueLogSegmentLedger()
		vl.mu.RLock()
		vlogStillExact := vl.valid && vl.liveBytesValid
		vl.mu.RUnlock()
		if vlogStillExact {
			t.Fatal("expected whole-collection drop to fail closed (drop exact liveBytesValid) on valueLogSegmentLedger")
		}

		// Re-seed cleanly and verify parity.
		if _, err := d.LeafGenerationPlan(ctx, LeafGenerationPlanOptions{Force: true}); err != nil {
			t.Fatalf("reseed LeafGenerationPlan: %v", err)
		}
		if _, err := d.CompactStoragePlan(ctx, CompactStorageOptions{AllowStaleAuditSnapshot: true}); err != nil {
			t.Fatalf("reseed CompactStoragePlan: %v", err)
		}
		e7AssertBothLedgersMatchColdScan(t, d, "reseed-after-collection-drop")
	})
}

func TestE7_NoteSourceLeafMovedUsesLeafFrameIndexZeroPreads(t *testing.T) {
	ctx := context.Background()
	d, leafLog, _ := e7OpenPackAndVlogTestDB(t)
	writeLeafGenerationKeys(t, d, "fidx", 64, 'f')
	if err := leafLog.Flush(); err != nil {
		t.Fatalf("leafLog.Flush: %v", err)
	}
	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf: %v", err)
	}
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	counters := e6InstallCountingLeafVlogSet(t, d, nil)
	if len(counters) == 0 {
		t.Fatal("expected at least 1 wrapped leaf_vlog segment")
	}

	snap := d.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot nil")
	}
	defer func() { _ = snap.Close() }()

	// Collect actual LeafLogPtrs from the user root internal pages.
	var ptrs []page.LeafLogPtr
	var collect func(pageID uint64)
	collect = func(pageID uint64) {
		if pageID == 0 {
			return
		}
		data, err := snap.idx.pager.Get(pageID)
		if err != nil {
			t.Fatalf("pager.Get(%d): %v", pageID, err)
		}
		n := node.NewNodeView(data)
		if n.Type() != page.PageTypeInternal {
			return
		}
		for i := uint16(0); i < n.Count(); i++ {
			_, ref, err := n.GetInternalEntryRefView(i)
			if err != nil {
				t.Fatalf("GetInternalEntryRefView: %v", err)
			}
			if ref.Kind == page.ChildRefLeafLog {
				ptrs = append(ptrs, ref.Log)
			} else {
				collect(ref.Page)
			}
		}
	}
	collect(snap.state.RootPageID)
	if len(ptrs) == 0 {
		t.Fatal("expected at least 1 LeafLogPtr in user root")
	}

	// Reset counters after setup.
	for _, c := range counters {
		c.calls.Store(0)
	}

	rwCtx := &leafRefRewriteCtx{
		ctx:                    ctx,
		db:                     d,
		sourceScan:             &leafGenerationScanContext{snap: snap, groupedFrames: newLeafGenerationGroupedFrameScanCache(64)},
		sourceGenerationByFile: snap.state.LeafGenerations.FileToGeneration,
	}
	for _, ptr := range ptrs {
		if err := rwCtx.noteSourceLeafMoved(ptr); err != nil {
			t.Fatalf("noteSourceLeafMoved(%+v): %v", ptr, err)
		}
	}

	var totalReads int64
	for rawID, c := range counters {
		n := c.calls.Load()
		if n > 0 {
			t.Logf("segment raw=%d had %d ReadAt calls", rawID, n)
		}
		totalReads += n
	}
	if totalReads != 0 {
		t.Fatalf("noteSourceLeafMoved issued %d ReadAt calls on LeafFrameIndex-backed segments; want 0", totalReads)
	}
	if len(rwCtx.sourceLiveMovedByGeneration) == 0 {
		t.Fatal("expected sourceLiveMovedByGeneration to record moved pages/bytes")
	}
	_ = os.DevNull
}

func TestE7_ValueLogRewriteOnline_MixedLeafCollectionRootFailsClosedAndPurePagerRootPreservesLedger(t *testing.T) {
	ctx := context.Background()

	t.Run("MixedPagerAndOuterLeafCollectionRootFailsClosed", func(t *testing.T) {
		d, leafLog, dir := e7OpenPackAndVlogTestDB(t)
		vals := make([][]byte, 40)
		for i := range vals {
			vals[i] = bytes.Repeat([]byte{'m' + byte(i%11)}, 512)
		}
		_, segPtrs := e7WriteVlogSegment(t, dir, 0, 1, 7000, vals)
		if err := d.RefreshValueLogSet(); err != nil {
			t.Fatalf("RefreshValueLogSet: %v", err)
		}

		// Keep user root non-empty with outer leaves so leafGenerationLedger
		// remains active even after the mixed collection root's outer leaf is
		// converted to a pager leaf during rewrite.
		writeLeafGenerationKeys(t, d, "user-mix", 16, 'u')

		// Build a pager-leaf subtree ("a/...") and an outer-leaf subtree ("m/...")
		// referencing only 16/40 records of seg 1 so seg 1 is a sparse rewrite
		// candidate.
		pagerBatch := batchpkg.New(nil, 256)
		for i := 0; i < 8; i++ {
			_ = pagerBatch.Set([]byte(fmt.Sprintf("a/%04d", i)), []byte("pager-inline"))
		}
		outerBatch := batchpkg.New(nil, 256)
		for i := 0; i < 16; i++ {
			outerBatch.SetPointer([]byte(fmt.Sprintf("m/%04d", i)), segPtrs[i])
		}
		tmpPagerDesc := append(append([]byte(nil), collectionRootDescriptorPrefixBytes...), "tmp-pager"...)
		tmpOuterDesc := append(append([]byte(nil), collectionRootDescriptorPrefixBytes...), "tmp-outer"...)
		_, tmpRoots, err := d.PublishOrderedRootDeltaBatchGroupWithSystemDeltaBuilder(
			[]OrderedRootDeltaBatchPublishInput{
				{BaseRoot: 0, Delta: pagerBatch, StoragePolicy: OrderedRootStoragePagerLeaves},
				{BaseRoot: 0, Delta: outerBatch, StoragePolicy: OrderedRootStorageValueLogLeaves},
			},
			func(newRoots []uint64) (iterator.UnsafeIterator, error) {
				sys := memtable.NewAppendOnlyWithEntryCapacity(2)
				sys.Set(tmpPagerDesc, encodeCollectionRootDescriptorRootID(newRoots[0]))
				sys.Set(tmpOuterDesc, encodeCollectionRootDescriptorRootID(newRoots[1]))
				sys.Freeze()
				return sys.NewIterator(nil, nil), nil
			},
		)
		_ = pagerBatch.Close()
		_ = outerBatch.Close()
		if err != nil {
			t.Fatalf("publish temp subtrees: %v", err)
		}
		pagerChildRoot, outerChildRoot := tmpRoots[0], tmpRoots[1]

		// Assemble a genuine mixed-leaf internal root pointing to pagerChildRoot
		// ("a/...") and outerChildRoot ("m/..."), then replace the two temp
		// descriptors with a single "mixed" collection descriptor.
		idx := d.idx.Load()
		mixedRootID, err := idx.allocator.Alloc(0)
		if err != nil {
			t.Fatalf("Alloc mixedRootID: %v", err)
		}
		buf, err := idx.pager.GetForWrite(mixedRootID)
		if err != nil {
			t.Fatalf("GetForWrite(%d): %v", mixedRootID, err)
		}
		b := node.NewBuilder(buf, page.PageTypeInternal)
		b.SetPageID(mixedRootID)
		if err := b.AddInternalChild([]byte("a/0000"), pagerChildRoot); err != nil {
			t.Fatalf("AddInternalChild(pager): %v", err)
		}
		if err := b.AddInternalChild([]byte("m/0000"), outerChildRoot); err != nil {
			t.Fatalf("AddInternalChild(outer): %v", err)
		}
		b.FinishNoNode()

		mixedDesc := append(append([]byte(nil), collectionRootDescriptorPrefixBytes...), "mixed"...)
		if _, _, err := d.PublishOrderedRootDeltaGroupWithSystemDeltaBuilder(
			nil,
			func([]uint64) (iterator.UnsafeIterator, error) {
				sys := memtable.NewAppendOnlyWithEntryCapacity(3)
				sys.Delete(tmpPagerDesc)
				sys.Delete(tmpOuterDesc)
				sys.Set(mixedDesc, encodeCollectionRootDescriptorRootID(mixedRootID))
				sys.Freeze()
				return sys.NewIterator(nil, nil), nil
			},
		); err != nil {
			t.Fatalf("attach mixed collection root: %v", err)
		}
		if err := leafLog.Flush(); err != nil {
			t.Fatalf("leafLog.Flush mixed: %v", err)
		}

		policy, zeroOuter, err := valueLogRewriteInspectCollectionRootStorage(d.Pager(), mixedRootID)
		if err != nil {
			t.Fatalf("valueLogRewriteInspectCollectionRootStorage: %v", err)
		}
		if policy != OrderedRootStoragePagerLeaves || zeroOuter {
			t.Fatalf("mixed root inspection = (policy=%v, zeroOuter=%v), want (OrderedRootStoragePagerLeaves, false)", policy, zeroOuter)
		}

		// Seed both ledgers and verify parity before rewrite.
		if _, err := d.LeafGenerationPlan(ctx, LeafGenerationPlanOptions{Force: true}); err != nil {
			t.Fatalf("seed LeafGenerationPlan: %v", err)
		}
		if _, err := d.CompactStoragePlan(ctx, CompactStorageOptions{AllowStaleAuditSnapshot: true}); err != nil {
			t.Fatalf("seed CompactStoragePlan: %v", err)
		}
		e7AssertBothLedgersMatchColdScan(t, d, "before-mixed-root-rewrite")

		// Run ValueLogRewriteOnline: rewriting "m/..." under OrderedRootStoragePagerLeaves
		// converts the touched outer leaf into a pager leaf, retiring its LeafLogPtr.
		// leafGenerationLedger MUST fail closed (NOT stamp setExactNoopLeafPtrs!).
		stats, err := d.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
			BatchSize:     32,
			SyncEachBatch: true,
		})
		if err != nil {
			t.Fatalf("ValueLogRewriteOnline(mixed): %v", err)
		}
		if stats.RecordsCopied == 0 {
			t.Fatalf("expected ValueLogRewriteOnline to copy records from mixed root, got %+v", stats)
		}

		ll := d.existingLeafGenerationLedger()
		ll.drainPending(d)
		ll.mu.RLock()
		stillValid := ll.valid
		ll.mu.RUnlock()
		if stillValid {
			t.Fatal("expected ValueLogRewriteOnline on mixed pager+outer-leaf collection root to fail closed on leafGenerationLedger")
		}

		// Re-seed via LeafGenerationPlan and verify exact byte-for-byte parity
		// against a forced cold scan (zero leaked live pages/bytes).
		if _, err := d.LeafGenerationPlan(ctx, LeafGenerationPlanOptions{Force: true}); err != nil {
			t.Fatalf("reseed LeafGenerationPlan: %v", err)
		}
		assertPlanMatchesFreshScan(t, d, "reseed-after-mixed-root-rewrite", 0)
	})

	t.Run("PurePagerLeafCollectionRootPreservesLedger", func(t *testing.T) {
		d, leafLog, dir := e7OpenPackAndVlogTestDB(t)
		vals := make([][]byte, 40)
		for i := range vals {
			vals[i] = bytes.Repeat([]byte{'p' + byte(i%9)}, 512)
		}
		_, segPtrs := e7WriteVlogSegment(t, dir, 0, 1, 8000, vals)
		if err := d.RefreshValueLogSet(); err != nil {
			t.Fatalf("RefreshValueLogSet: %v", err)
		}
		writeLeafGenerationKeys(t, d, "user-pure", 16, 'v')

		pagerBatch := batchpkg.New(nil, 256)
		for i := 0; i < 16; i++ {
			pagerBatch.SetPointer([]byte(fmt.Sprintf("p/%04d", i)), segPtrs[i])
		}
		pureDesc := append(append([]byte(nil), collectionRootDescriptorPrefixBytes...), "pure-pager"...)
		_, roots, err := d.PublishOrderedRootDeltaBatchGroupWithSystemDeltaBuilder(
			[]OrderedRootDeltaBatchPublishInput{
				{BaseRoot: 0, Delta: pagerBatch, StoragePolicy: OrderedRootStoragePagerLeaves},
			},
			func(newRoots []uint64) (iterator.UnsafeIterator, error) {
				sys := memtable.NewAppendOnlyWithEntryCapacity(1)
				sys.Set(pureDesc, encodeCollectionRootDescriptorRootID(newRoots[0]))
				sys.Freeze()
				return sys.NewIterator(nil, nil), nil
			},
		)
		_ = pagerBatch.Close()
		if err != nil {
			t.Fatalf("publish pure pager collection root: %v", err)
		}
		if err := leafLog.Flush(); err != nil {
			t.Fatalf("leafLog.Flush pure pager: %v", err)
		}

		policy, zeroOuter, err := valueLogRewriteInspectCollectionRootStorage(d.Pager(), roots[0])
		if err != nil {
			t.Fatalf("valueLogRewriteInspectCollectionRootStorage: %v", err)
		}
		if policy != OrderedRootStoragePagerLeaves || !zeroOuter {
			t.Fatalf("pure pager root inspection = (policy=%v, zeroOuter=%v), want (OrderedRootStoragePagerLeaves, true)", policy, zeroOuter)
		}

		if _, err := d.LeafGenerationPlan(ctx, LeafGenerationPlanOptions{Force: true}); err != nil {
			t.Fatalf("seed LeafGenerationPlan: %v", err)
		}
		if _, err := d.CompactStoragePlan(ctx, CompactStorageOptions{AllowStaleAuditSnapshot: true}); err != nil {
			t.Fatalf("seed CompactStoragePlan: %v", err)
		}
		e7AssertBothLedgersMatchColdScan(t, d, "before-pure-pager-rewrite")

		var reachScans atomic.Int64
		restore := setMaintenanceReachabilityScanHookForTesting(func(maintenanceReachabilityResult) {
			reachScans.Add(1)
		})
		stats, err := d.ValueLogRewriteOnline(ctx, ValueLogRewriteOnlineOptions{
			BatchSize:     32,
			SyncEachBatch: true,
		})
		restore()
		if err != nil {
			t.Fatalf("ValueLogRewriteOnline(pure pager): %v", err)
		}
		if stats.RecordsCopied == 0 {
			t.Fatalf("expected ValueLogRewriteOnline to copy records from pure pager root, got %+v", stats)
		}
		if got := reachScans.Load(); got != 0 {
			t.Fatalf("ValueLogRewriteOnline(pure pager) triggered %d reachability scan(s); want 0", got)
		}
		e7AssertBothLedgersMatchColdScan(t, d, "after-pure-pager-rewrite")
	})
}
