package db

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/bulk"
	"treedb.dev/internal/freelist"
	"treedb.dev/internal/iterator"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
	"treedb.dev/internal/pager"
	"treedb.dev/internal/tree"
)

func openOuterLeafInternalRepackTestDB(t *testing.T, dir string, prefixComp, compactCR bool) (*DB, *rewriteWriter) {
	t.Helper()
	opts := Options{
		Dir:                            dir,
		ChunkSize:                      64 << 10,
		Durability:                     DurabilityWALOffRelaxed,
		DisableBackgroundPrune:         true,
		IndexOuterLeavesInValueLog:     true,
		LeafPrefixCompression:          false,
		IndexColumnarLeaves:            false,
		IndexPackedValuePtr:            true,
		IndexInternalPrefixCompression: prefixComp,
		IndexInternalCompactChildRefs:  compactCR,
	}
	d, err := Open(opts)
	if err != nil {
		t.Fatalf("Open(%s): %v", dir, err)
	}
	leafLog := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
	leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
	d.SetLeafPageLog(leafLog)
	return d, leafLog
}

func makeInternalRepackKey(i int) []byte {
	return []byte(fmt.Sprintf("trace/prod/us-east-1/service-alpha/span/%08d-%048d", i, i*7919))
}

func makeInternalRepackVal(i int, version int) []byte {
	return []byte(fmt.Sprintf("v%04d:k%08d:%0240d", version, i, i))
}

type internalTreeEncodingStats struct {
	totalPages       uint64
	height1Pages     uint64
	height1UsedBytes uint64
	sparseHeight1    uint64
	heightGe2Pages   uint64
	sparseHeightGe2  uint64
	prefixPages      uint64
	compactCRPages   uint64
	uncompressedPgs  uint64
}

func (s internalTreeEncodingStats) height1AvgFillPct() float64 {
	if s.height1Pages == 0 {
		return 0
	}
	return 100.0 * float64(s.height1UsedBytes) / float64(s.height1Pages*page.PageSize)
}

func inspectInternalTreeEncodingStats(t *testing.T, p *pager.Pager, rootID uint64) internalTreeEncodingStats {
	t.Helper()
	var stats internalTreeEncodingStats
	seen := make(map[uint64]struct{})
	var walk func(uint64)
	walk = func(id uint64) {
		if id == 0 {
			return
		}
		if _, ok := seen[id]; ok {
			return
		}
		seen[id] = struct{}{}
		data, err := p.Get(id)
		if err != nil {
			t.Fatalf("pager.Get(%d): %v", id, err)
		}
		n := node.NewNode(data)
		if n.Type() != page.PageTypeInternal {
			t.Fatalf("expected internal page at %d, got type=%d", id, n.Type())
		}
		stats.totalPages++
		if n.InternalPrefixCompressedEnabled() {
			stats.prefixPages++
		} else {
			stats.uncompressedPgs++
		}
		if n.InternalCompactChildRefsEnabled() {
			stats.compactCRPages++
		}
		freeSpace := n.FreeSpace()
		if freeSpace < 0 {
			freeSpace = 0
		}
		used := page.PageSize - freeSpace
		isSparse := used*vacuumHeight1CoalesceFillDenominator < page.PageSize*vacuumHeight1CoalesceFillNumerator
		if n.InternalLeafLogRefsEnabled() {
			stats.height1Pages++
			stats.height1UsedBytes += uint64(used)
			if isSparse {
				stats.sparseHeight1++
			}
			return
		}
		stats.heightGe2Pages++
		if isSparse {
			stats.sparseHeightGe2++
		}
		for i := uint16(0); i < n.Count(); i++ {
			_, ref, err := n.GetInternalEntryRefView(i)
			if err != nil {
				t.Fatalf("GetInternalEntryRefView(%d, %d): %v", id, i, err)
			}
			if ref.Kind == page.ChildRefPage {
				walk(ref.Page)
			}
		}
	}
	walk(rootID)
	return stats
}

func verifyInternalRepackCollection(t *testing.T, p *pager.Pager, reader tree.ValueLogReader, rootID uint64, expected map[int]int) {
	t.Helper()
	tr := tree.New(p, reader, rootID)
	it := tr.Iterator(nil, nil)
	defer func() {
		if err := it.Close(); err != nil {
			t.Fatalf("close iterator on root %d: %v", rootID, err)
		}
	}()
	seen := 0
	for it.Valid() {
		k := it.Key()
		v := it.Value()
		var idx, ver int
		if _, err := fmt.Sscanf(string(v), "v%04d:k%08d:", &ver, &idx); err != nil {
			t.Fatalf("parse value %q at key %q: %v", v, k, err)
		}
		wantVer, ok := expected[idx]
		if !ok {
			t.Fatalf("unexpected surviving key idx=%d (%q)", idx, k)
		}
		if !bytes.Equal(k, makeInternalRepackKey(idx)) {
			t.Fatalf("key mismatch for idx=%d: got=%q want=%q", idx, k, makeInternalRepackKey(idx))
		}
		if ver != wantVer || !bytes.Equal(v, makeInternalRepackVal(idx, wantVer)) {
			t.Fatalf("value mismatch for idx=%d: got ver=%d want ver=%d", idx, ver, wantVer)
		}
		seen++
		it.Next()
	}
	if err := it.Error(); err != nil {
		t.Fatalf("iterator error on root %d: %v", rootID, err)
	}
	if seen != len(expected) {
		t.Fatalf("root %d entry count=%d want %d", rootID, seen, len(expected))
	}
}

func TestVacuumIndexOnlineUpgradesLegacyUncompressedInternalNodes(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on windows")
	}

	dir := t.TempDir()
	const totalEntries = 10000
	descKey := []byte(vacuumCollectionRootDescriptorPrefix + "legacy_spans")

	expected := make(map[int]int, totalEntries)
	prevExpected := make(map[int]int, totalEntries)

	// Step 1: Build a legacy outer-leaf collection DB with uncompressed internal nodes.
	d, leafLog := openOuterLeafInternalRepackTestDB(t, dir, false, false)
	mt, err := memtable.NewWithCapacityMode(4<<20, memtable.ModeBTree)
	if err != nil {
		t.Fatalf("memtable.NewWithCapacityMode: %v", err)
	}
	for i := 0; i < totalEntries; i++ {
		mt.Set(makeInternalRepackKey(i), makeInternalRepackVal(i, 0))
		expected[i] = 0
		prevExpected[i] = 0
	}
	mt.Freeze()

	_, roots, err := d.PublishOrderedRootGroupWithSystemBuilder([]OrderedRootPublishInput{{
		Iter:          mt.NewIterator(nil, nil),
		StoragePolicy: OrderedRootStorageValueLogLeaves,
	}}, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
		return mustFrozenRawMemtable(t, string(descKey), encodeCollectionRootDescriptorRootID(rootIDs[0])).NewIterator(nil, nil), nil
	})
	if err != nil {
		t.Fatalf("initial publish: %v", err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint initial: %v", err)
	}
	// Apply one small delta commit so both durable slots hold distinct roots.
	mtDelta, err := memtable.NewWithCapacityMode(4<<10, memtable.ModeBTree)
	if err != nil {
		t.Fatalf("memtable.NewWithCapacityMode delta: %v", err)
	}
	mtDelta.Set(makeInternalRepackKey(42), makeInternalRepackVal(42, 1))
	mtDelta.Freeze()
	expected[42] = 1
	_, roots, err = d.PublishOrderedRootDeltaGroupWithSystemDeltaBuilder([]OrderedRootDeltaPublishInput{{
		BaseRoot:      roots[0],
		Iter:          mtDelta.NewIterator(nil, nil),
		StoragePolicy: OrderedRootStorageValueLogLeaves,
	}}, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
		return mustFrozenRawMemtable(t, string(descKey), encodeCollectionRootDescriptorRootID(rootIDs[0])).NewIterator(nil, nil), nil
	})
	if err != nil {
		t.Fatalf("delta publish: %v", err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint delta: %v", err)
	}

	beforeStats := inspectInternalTreeEncodingStats(t, d.idx.Load().pager, roots[0])
	if beforeStats.totalPages < 10 || beforeStats.prefixPages != 0 || beforeStats.compactCRPages != 0 {
		t.Fatalf("expected legacy uncompressed internal pages before upgrade, got %+v", beforeStats)
	}

	if err := d.Close(); err != nil {
		t.Fatalf("Close legacy DB: %v", err)
	}
	if err := leafLog.Close(); err != nil {
		t.Fatalf("leafLog.Close: %v", err)
	}

	// Step 2: Reopen with InternalPrefixCompression + InternalCompactChildRefs enabled
	// and run VacuumIndexOnline.
	d, leafLog = openOuterLeafInternalRepackTestDB(t, dir, true, true)
	closed := false
	defer func() {
		if !closed {
			_ = d.Close()
			_ = leafLog.Close()
		}
	}()

	vacStats, err := d.VacuumIndexOnlineWithStats(context.Background())
	if err != nil {
		t.Fatalf("VacuumIndexOnlineWithStats: %v", err)
	}

	newPager := d.idx.Load().pager
	sel, err := selectDurableRootV1(newPager, newPager.PageCount(), nil, dependencyDirectoryStructureValidatorV2(newPager))
	if err != nil {
		t.Fatalf("selectDurableRootV1: %v", err)
	}
	activeSys := sel.SlotRecords[sel.Slot].SystemRootPageID
	olderSys := sel.SlotRecords[sel.Slot^1].SystemRootPageID
	activeRoot := readCollectionRootIDFromSystemRoot(t, newPager, d.valueLogManager, activeSys, descKey)
	olderRoot := readCollectionRootIDFromSystemRoot(t, newPager, d.valueLogManager, olderSys, descKey)

	afterStats := inspectInternalTreeEncodingStats(t, newPager, activeRoot)
	t.Logf("legacy upgrade pages: before=%+v after=%+v (reduction=%.1f%%, ReplacementPagerPages=%d)",
		beforeStats, afterStats, 100.0*(1.0-float64(afterStats.totalPages)/float64(beforeStats.totalPages)), vacStats.ReplacementPagerPages)

	if afterStats.uncompressedPgs != 0 || afterStats.prefixPages != afterStats.totalPages || afterStats.compactCRPages != afterStats.totalPages {
		t.Fatalf("expected all rebuilt internal pages upgraded to prefix+compact, got %+v", afterStats)
	}
	if afterStats.totalPages*100 >= beforeStats.totalPages*65 {
		t.Fatalf("expected >35%% page reduction after upgrading legacy internal nodes: before=%d after=%d",
			beforeStats.totalPages, afterStats.totalPages)
	}

	verifyInternalRepackCollection(t, newPager, d.valueLogManager, activeRoot, expected)
	verifyInternalRepackCollection(t, newPager, d.valueLogManager, olderRoot, prevExpected)

	if err := d.Close(); err != nil {
		t.Fatalf("Close upgraded DB: %v", err)
	}
	if err := leafLog.Close(); err != nil {
		t.Fatalf("leafLog.Close: %v", err)
	}
	closed = true

	// Step 3: Verify fallback-slot corruption recovery.
	indexPath := filepath.Join(dir, indexFileName)
	origIndexBytes, err := os.ReadFile(indexPath)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", indexPath, err)
	}
	_, fallbackSeq := corruptActiveMetaSlotOnDisk(t, dir)

	fbDB, fbLeafLog := openOuterLeafInternalRepackTestDB(t, dir, true, true)
	if fbDB.state.Load().CommitSeq != fallbackSeq {
		_ = fbDB.Close()
		_ = fbLeafLog.Close()
		t.Fatalf("fallback commitSeq=%d want %d", fbDB.state.Load().CommitSeq, fallbackSeq)
	}
	fbRoot := readCollectionRootIDFromSystemRoot(t, fbDB.idx.Load().pager, fbDB.valueLogManager, fbDB.state.Load().SystemRootPageID, descKey)
	verifyInternalRepackCollection(t, fbDB.idx.Load().pager, fbDB.valueLogManager, fbRoot, prevExpected)
	if err := fbDB.Close(); err != nil {
		_ = fbLeafLog.Close()
		t.Fatalf("Close fallback DB: %v", err)
	}
	if err := fbLeafLog.Close(); err != nil {
		t.Fatalf("fbLeafLog.Close: %v", err)
	}
	if err := os.WriteFile(indexPath, origIndexBytes, 0o644); err != nil {
		t.Fatalf("restore %s: %v", indexPath, err)
	}

	// Step 4: Reopen, checkpoint, and verify 0 leaked/unaccounted pages.
	reDB, reLeafLog := openOuterLeafInternalRepackTestDB(t, dir, true, true)
	reRoot := readCollectionRootIDFromSystemRoot(t, reDB.idx.Load().pager, reDB.valueLogManager, reDB.state.Load().SystemRootPageID, descKey)
	mtPost, err := memtable.NewWithCapacityMode(4<<10, memtable.ModeBTree)
	if err != nil {
		t.Fatalf("memtable post: %v", err)
	}
	mtPost.Set(makeInternalRepackKey(100), makeInternalRepackVal(100, 2))
	mtPost.Freeze()
	expected[100] = 2
	_, postRoots, err := reDB.PublishOrderedRootDeltaGroupWithSystemDeltaBuilder([]OrderedRootDeltaPublishInput{{
		BaseRoot:      reRoot,
		Iter:          mtPost.NewIterator(nil, nil),
		StoragePolicy: OrderedRootStorageValueLogLeaves,
	}}, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
		return mustFrozenRawMemtable(t, string(descKey), encodeCollectionRootDescriptorRootID(rootIDs[0])).NewIterator(nil, nil), nil
	})
	if err != nil {
		t.Fatalf("post-vacuum delta publish: %v", err)
	}
	if err := reDB.Checkpoint(); err != nil {
		t.Fatalf("post-vacuum Checkpoint: %v", err)
	}
	verifyInternalRepackCollection(t, reDB.idx.Load().pager, reDB.valueLogManager, postRoots[0], expected)

	rePager := reDB.idx.Load().pager
	reSel, err := selectDurableRootV1(rePager, rePager.PageCount(), nil, dependencyDirectoryStructureValidatorV2(rePager))
	if err != nil {
		t.Fatalf("selectDurableRootV1 before leak check: %v", err)
	}
	var liveCollectionRoots []uint64
	for slot := 0; slot < 2; slot++ {
		sysRoot := reSel.SlotRecords[slot].SystemRootPageID
		if sysRoot == 0 {
			continue
		}
		entries, err := vacuumCollectCollectionEntriesFromRoot(context.Background(), rePager, reDB.valueLogManager, sysRoot)
		if err != nil {
			t.Fatalf("collect slot %d collection roots: %v", slot, err)
		}
		for _, entry := range entries {
			liveCollectionRoots = append(liveCollectionRoots, entry.sourceRootIDs...)
		}
	}
	if err := reDB.Close(); err != nil {
		_ = reLeafLog.Close()
		t.Fatalf("reDB.Close: %v", err)
	}
	if err := reLeafLog.Close(); err != nil {
		t.Fatalf("reLeafLog.Close: %v", err)
	}
	if leaked := countUnaccountedIndexPagesWithExtraRootsForTest(t, indexPath, liveCollectionRoots); leaked != 0 {
		t.Fatalf("unaccounted (leaked) pages after legacy upgrade vacuum = %d, want 0", leaked)
	}
}

func TestVacuumIndexOnlineCoalescesSparseHeight1InternalNodesAndPreservesCOWSharing(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on windows")
	}

	dir := t.TempDir()
	d, leafLog := openOuterLeafInternalRepackTestDB(t, dir, true, true)
	closed := false
	defer func() {
		if !closed {
			_ = d.Close()
			_ = leafLog.Close()
		}
	}()

	const totalEntries = 100000
	descKey := []byte(vacuumCollectionRootDescriptorPrefix + "sparse_spans")

	expected := make(map[int]int, totalEntries)
	mt, err := memtable.NewWithCapacityMode(8<<20, memtable.ModeBTree)
	if err != nil {
		t.Fatalf("memtable.NewWithCapacityMode: %v", err)
	}
	for i := 0; i < totalEntries; i++ {
		mt.Set(makeInternalRepackKey(i), makeInternalRepackVal(i, 0))
		expected[i] = 0
	}
	mt.Freeze()

	_, roots, err := d.PublishOrderedRootGroupWithSystemBuilder([]OrderedRootPublishInput{{
		Iter:          mt.NewIterator(nil, nil),
		StoragePolicy: OrderedRootStorageValueLogLeaves,
	}}, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
		return mustFrozenRawMemtable(t, string(descKey), encodeCollectionRootDescriptorRootID(rootIDs[0])).NewIterator(nil, nil), nil
	})
	if err != nil {
		t.Fatalf("initial publish: %v", err)
	}
	rootID := roots[0]

	// Delete ~75% of keys in contiguous chunks so leaf pages are dropped and
	// height-1 internal nodes become sparse (< 60% full).
	mtDel, err := memtable.NewWithCapacityMode(8<<20, memtable.ModeBTree)
	if err != nil {
		t.Fatalf("memtable.NewWithCapacityMode delete: %v", err)
	}
	for i := 0; i < totalEntries; i++ {
		// Delete 6 out of every 8 groups of 20 keys (75% deleted in leaf-sized runs).
		if (i/20)%8 >= 2 {
			mtDel.Delete(makeInternalRepackKey(i))
			delete(expected, i)
		}
	}
	mtDel.Freeze()
	_, roots, err = d.PublishOrderedRootDeltaGroupWithSystemDeltaBuilder([]OrderedRootDeltaPublishInput{{
		BaseRoot:      rootID,
		Iter:          mtDel.NewIterator(nil, nil),
		StoragePolicy: OrderedRootStorageValueLogLeaves,
	}}, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
		return mustFrozenRawMemtable(t, string(descKey), encodeCollectionRootDescriptorRootID(rootIDs[0])).NewIterator(nil, nil), nil
	})
	if err != nil {
		t.Fatalf("delete publish: %v", err)
	}
	rootID = roots[0]

	beforeStats := inspectInternalTreeEncodingStats(t, d.idx.Load().pager, rootID)
	t.Logf("sparse before vacuum: %+v", beforeStats)
	if beforeStats.height1Pages < 4 || beforeStats.sparseHeight1 < 2 {
		t.Fatalf("expected multiple sparse height-1 internal pages before vacuum, got %+v", beforeStats)
	}

	// Step 1: First VacuumIndexOnline coalesces sparse height-1 internal nodes.
	firstStats, err := d.VacuumIndexOnlineWithStats(context.Background())
	if err != nil {
		t.Fatalf("first VacuumIndexOnlineWithStats: %v", err)
	}

	afterPager := d.idx.Load().pager
	afterRoot := readCollectionRootIDFromSystemRoot(t, afterPager, d.valueLogManager, d.state.Load().SystemRootPageID, descKey)
	afterStats := inspectInternalTreeEncodingStats(t, afterPager, afterRoot)
	t.Logf("sparse after vacuum: %+v (reduction=%.1f%%, ReplacementPagerPages=%d)",
		afterStats, 100.0*(1.0-float64(afterStats.totalPages)/float64(beforeStats.totalPages)), firstStats.ReplacementPagerPages)

	if afterStats.totalPages*100 >= beforeStats.totalPages*65 {
		t.Fatalf("expected >35%% page reduction after coalescing sparse height-1 nodes: before=%d after=%d",
			beforeStats.totalPages, afterStats.totalPages)
	}
	verifyInternalRepackCollection(t, afterPager, d.valueLogManager, afterRoot, expected)

	// Step 2: Follow-up VacuumIndexOnline with hot mutations on every cutover
	// attempt must hit O(1) dagBySource subtree COW sharing on the now-dense pages.
	var survivingKeys []int
	for k := range expected {
		survivingKeys = append(survivingKeys, k)
	}
	prevExpected := make(map[int]int, len(expected))
	for k, v := range expected {
		prevExpected[k] = v
	}
	applyOneHotMutation := func(curRoot uint64, keyIdx, ver int) uint64 {
		mtMut, err := memtable.NewWithCapacityMode(4<<10, memtable.ModeBTree)
		if err != nil {
			t.Fatalf("memtable mut: %v", err)
		}
		mtMut.Set(makeInternalRepackKey(keyIdx), makeInternalRepackVal(keyIdx, ver))
		mtMut.Freeze()
		_, nextRoots, err := d.PublishOrderedRootDeltaGroupWithSystemDeltaBuilder([]OrderedRootDeltaPublishInput{{
			BaseRoot:      curRoot,
			Iter:          mtMut.NewIterator(nil, nil),
			StoragePolicy: OrderedRootStorageValueLogLeaves,
		}}, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
			return mustFrozenRawMemtable(t, string(descKey), encodeCollectionRootDescriptorRootID(rootIDs[0])).NewIterator(nil, nil), nil
		})
		if err != nil {
			t.Fatalf("hot mutation publish: %v", err)
		}
		return nextRoots[0]
	}

	curMutRoot := afterRoot
	mutVersion := 0
	// Advance CommitSeq and diverge both durable slots before the follow-up
	// vacuum so it performs real work (not noop) and exercises subtree sharing.
	mutVersion++
	seedKey := survivingKeys[0]
	expected[seedKey] = mutVersion
	curMutRoot = applyOneHotMutation(curMutRoot, seedKey, mutVersion)
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint before second vacuum: %v", err)
	}
	prevExpected = make(map[int]int, len(expected))
	for k, v := range expected {
		prevExpected[k] = v
	}

	// Set a tight fenced cutover budget strictly smaller than the coalesced
	// tree's page count so follow-up vacuum can only succeed via O(1) dagBySource
	// subtree COW sharing on the now-dense height-1 pages.
	if afterStats.totalPages < 25 {
		t.Fatalf("expected >= 25 pages after coalescing for meaningful COW sharing budget check, got %d", afterStats.totalPages)
	}
	d.vacuumFencedCutoverMaxPagesOverride = afterStats.totalPages / 2
	defer func() { d.vacuumFencedCutoverMaxPagesOverride = 0 }()

	d.vacuumBeforeCutoverHook = func(_ int) {
		prevExpected = make(map[int]int, len(expected))
		for k, v := range expected {
			prevExpected[k] = v
		}
		mutVersion++
		keyIdx := survivingKeys[(mutVersion*131)%len(survivingKeys)]
		expected[keyIdx] = mutVersion
		curMutRoot = applyOneHotMutation(curMutRoot, keyIdx, mutVersion)
	}
	defer func() { d.vacuumBeforeCutoverHook = nil }()

	secondStats, err := d.VacuumIndexOnlineWithStats(context.Background())
	if err != nil {
		t.Fatalf("second VacuumIndexOnlineWithStats with hot mutations: %v", err)
	}

	t.Logf("second vacuum COW sharing stats: fenced=%d deferred=%d aborts=%d olderRebuilt=%d afterTotal=%d replacementPages=%d",
		secondStats.FencedFinalCutovers, secondStats.DeferredCutovers, secondStats.ConcurrentMutationAborts,
		secondStats.OlderRootRebuiltPages, afterStats.totalPages, secondStats.ReplacementPagerPages)

	if secondStats.FencedFinalCutovers == 0 {
		t.Fatalf("expected FencedFinalCutovers >= 1 on follow-up vacuum, got 0 (stats=%+v)", secondStats)
	}
	if secondStats.ConcurrentMutationAborts != 0 {
		t.Fatalf("expected ConcurrentMutationAborts == 0 on follow-up vacuum, got %d (stats=%+v)", secondStats.ConcurrentMutationAborts, secondStats)
	}
	if afterStats.totalPages >= 8 && secondStats.OlderRootRebuiltPages*2 >= afterStats.totalPages {
		t.Fatalf("expected O(1) subtree COW sharing on follow-up vacuum: olderRebuilt=%d vs treePages=%d",
			secondStats.OlderRootRebuiltPages, afterStats.totalPages)
	}

	p2 := d.idx.Load().pager
	sel2, err := selectDurableRootV1(p2, p2.PageCount(), nil, dependencyDirectoryStructureValidatorV2(p2))
	if err != nil {
		t.Fatalf("selectDurableRootV1 after second vacuum: %v", err)
	}
	activeRoot2 := readCollectionRootIDFromSystemRoot(t, p2, d.valueLogManager, sel2.SlotRecords[sel2.Slot].SystemRootPageID, descKey)
	olderRoot2 := readCollectionRootIDFromSystemRoot(t, p2, d.valueLogManager, sel2.SlotRecords[sel2.Slot^1].SystemRootPageID, descKey)
	verifyInternalRepackCollection(t, p2, d.valueLogManager, activeRoot2, expected)
	verifyInternalRepackCollection(t, p2, d.valueLogManager, olderRoot2, prevExpected)

	// Publish a small post-vacuum mutation and checkpoint so the older durable
	// slot from the second vacuum is actually superseded and reclaimed before
	// checking for unaccounted/leaked pages.
	oldFallbackSeq := sel2.SlotRecords[sel2.Slot^1].CommitSeq
	mutVersion++
	postKey := survivingKeys[len(survivingKeys)-1]
	expected[postKey] = mutVersion
	_ = applyOneHotMutation(activeRoot2, postKey, mutVersion)
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	p2 = d.idx.Load().pager
	sel3, err := selectDurableRootV1(p2, p2.PageCount(), nil, dependencyDirectoryStructureValidatorV2(p2))
	if err != nil {
		t.Fatalf("selectDurableRootV1 before leak check: %v", err)
	}
	for slot := 0; slot < 2; slot++ {
		if sel3.SlotRecords[slot].CommitSeq == oldFallbackSeq {
			t.Fatalf("expected old fallback commitSeq=%d to be superseded after post-vacuum Checkpoint, slots=[%d, %d]",
				oldFallbackSeq, sel3.SlotRecords[0].CommitSeq, sel3.SlotRecords[1].CommitSeq)
		}
	}
	var liveCollectionRoots []uint64
	for slot := 0; slot < 2; slot++ {
		sysRoot := sel3.SlotRecords[slot].SystemRootPageID
		if sysRoot == 0 {
			continue
		}
		entries, err := vacuumCollectCollectionEntriesFromRoot(context.Background(), p2, d.valueLogManager, sysRoot)
		if err != nil {
			t.Fatalf("collect slot %d collection roots: %v", slot, err)
		}
		for _, entry := range entries {
			liveCollectionRoots = append(liveCollectionRoots, entry.sourceRootIDs...)
		}
	}
	if err := d.Close(); err != nil {
		_ = leafLog.Close()
		t.Fatalf("Close: %v", err)
	}
	if err := leafLog.Close(); err != nil {
		t.Fatalf("leafLog.Close: %v", err)
	}
	closed = true

	indexPath := filepath.Join(dir, indexFileName)
	if leaked := countUnaccountedIndexPagesWithExtraRootsForTest(t, indexPath, liveCollectionRoots); leaked != 0 {
		t.Fatalf("unaccounted (leaked) pages after sparse coalesce + COW sharing vacuum = %d, want 0", leaked)
	}
}

func TestVacuumBuildInternalTreeFromLeafRefsUpgradesEncodingAndNeverDowngrades(t *testing.T) {
	srcPager, err := pager.Open(filepath.Join(t.TempDir(), "src.db"), 64<<10)
	if err != nil {
		t.Fatalf("pager.Open src: %v", err)
	}
	defer func() { _ = srcPager.Close() }()
	if _, err := srcPager.Alloc(2); err != nil {
		t.Fatal(err)
	}

	// Build a legacy uncompressed all-leafref internal tree.
	bLegacy, err := newVacuumInternalTreeBuilderWithOptions(srcPager, &pagerAllocator{p: srcPager}, false, false, false)
	if err != nil {
		t.Fatal(err)
	}
	const numLeaves = 300
	for i := 0; i < numLeaves; i++ {
		k := makeInternalRepackKey(i)
		ref := page.LeafLogChildRef(page.LeafLogPtr{FileID: 7, Offset: uint64(i+1) * 4096})
		if err := bLegacy.append(k, ref); err != nil {
			t.Fatal(err)
		}
	}
	legacyRoot, err := bLegacy.finish()
	if err != nil {
		t.Fatal(err)
	}
	legacyStats := inspectInternalTreeEncodingStats(t, srcPager, legacyRoot)
	if legacyStats.prefixPages != 0 || legacyStats.compactCRPages != 0 || legacyStats.totalPages < 4 {
		t.Fatalf("expected legacy uncompressed tree, got %+v", legacyStats)
	}

	// Upgrade via vacuumBuildInternalTreeFromLeafRefsWithOptionsAndObserver(prefix=true, compact=true).
	upPager, err := pager.Open(filepath.Join(t.TempDir(), "up.db"), 64<<10)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = upPager.Close() }()
	if _, err := upPager.Alloc(2); err != nil {
		t.Fatal(err)
	}
	upRoot, err := vacuumBuildInternalTreeFromLeafRefsWithOptionsAndObserver(
		srcPager, legacyRoot, upPager, &pagerAllocator{p: upPager}, false, true, true, nil,
	)
	if err != nil {
		t.Fatalf("upgrade build: %v", err)
	}
	upStats := inspectInternalTreeEncodingStats(t, upPager, upRoot)
	if upStats.uncompressedPgs != 0 || upStats.prefixPages != upStats.totalPages || upStats.compactCRPages != upStats.totalPages {
		t.Fatalf("expected upgraded tree with prefix+compact, got %+v", upStats)
	}
	if upStats.totalPages >= legacyStats.totalPages {
		t.Fatalf("expected upgraded tree to have fewer pages than legacy: legacy=%d upgraded=%d",
			legacyStats.totalPages, upStats.totalPages)
	}

	// Rebuilding the upgraded tree with (prefix=false, compact=false) must NOT downgrade it.
	noDownPager, err := pager.Open(filepath.Join(t.TempDir(), "nodown.db"), 64<<10)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = noDownPager.Close() }()
	if _, err := noDownPager.Alloc(2); err != nil {
		t.Fatal(err)
	}
	noDownRoot, err := vacuumBuildInternalTreeFromLeafRefsWithOptionsAndObserver(
		upPager, upRoot, noDownPager, &pagerAllocator{p: noDownPager}, false, false, false, nil,
	)
	if err != nil {
		t.Fatalf("no-downgrade build: %v", err)
	}
	noDownStats := inspectInternalTreeEncodingStats(t, noDownPager, noDownRoot)
	if noDownStats.uncompressedPgs != 0 || noDownStats.prefixPages != noDownStats.totalPages || noDownStats.compactCRPages != noDownStats.totalPages {
		t.Fatalf("expected already-compressed tree NOT to downgrade, got %+v", noDownStats)
	}
}

func TestVacuumIndexOnlineUpgradeNoPageSavingsPreservesCOWSharing(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on windows")
	}

	dir := t.TempDir()
	const totalEntries = 20000
	descKey := []byte(vacuumCollectionRootDescriptorPrefix + "incompressible_upgrade")

	// Use high-entropy keys without shared prefixes so upgrading to prefix
	// compression does not shrink dense height-1 pages; coalescing must reject
	// zero-savings runs and preserve source-keyed dagBySource sharing under a
	// tight fenced cutover budget on the very first upgrade vacuum.
	makeIncompKey := func(i int) []byte {
		h := uint64(i)*0x9e3779b97f4a7c15 ^ uint64(i>>3)*0xbf58476d1ce4e5b9
		h2 := h*0x94d049bb133111eb ^ (h >> 31)
		return []byte(fmt.Sprintf("%016x-%016x-%016x-%016x-%016x-%016x", h, h2, h^h2, h+uint64(i), h2^0xdeadbeefcafebabe, uint64(i)))
	}

	d, leafLog := openOuterLeafInternalRepackTestDB(t, dir, false, false)
	mt, err := memtable.NewWithCapacityMode(8<<20, memtable.ModeBTree)
	if err != nil {
		t.Fatalf("memtable.NewWithCapacityMode: %v", err)
	}
	for i := 0; i < totalEntries; i++ {
		mt.Set(makeIncompKey(i), makeInternalRepackVal(i, 0))
	}
	mt.Freeze()

	_, roots, err := d.PublishOrderedRootGroupWithSystemBuilder([]OrderedRootPublishInput{{
		Iter:          mt.NewIterator(nil, nil),
		StoragePolicy: OrderedRootStorageValueLogLeaves,
	}}, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
		return mustFrozenRawMemtable(t, string(descKey), encodeCollectionRootDescriptorRootID(rootIDs[0])).NewIterator(nil, nil), nil
	})
	if err != nil {
		t.Fatalf("initial publish: %v", err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint initial: %v", err)
	}

	applyDelta := func(dbInst *DB, curRoot uint64, idx, ver int) uint64 {
		mtD, err := memtable.NewWithCapacityMode(4<<10, memtable.ModeBTree)
		if err != nil {
			t.Fatalf("memtable delta: %v", err)
		}
		mtD.Set(makeIncompKey(idx), makeInternalRepackVal(idx, ver))
		mtD.Freeze()
		_, nextRoots, err := dbInst.PublishOrderedRootDeltaGroupWithSystemDeltaBuilder([]OrderedRootDeltaPublishInput{{
			BaseRoot:      curRoot,
			Iter:          mtD.NewIterator(nil, nil),
			StoragePolicy: OrderedRootStorageValueLogLeaves,
		}}, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
			return mustFrozenRawMemtable(t, string(descKey), encodeCollectionRootDescriptorRootID(rootIDs[0])).NewIterator(nil, nil), nil
		})
		if err != nil {
			t.Fatalf("delta publish: %v", err)
		}
		return nextRoots[0]
	}

	curRoot := applyDelta(d, roots[0], 1, 1)
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint delta: %v", err)
	}
	beforeStats := inspectInternalTreeEncodingStats(t, d.idx.Load().pager, curRoot)
	if beforeStats.totalPages < 40 || beforeStats.prefixPages != 0 {
		t.Fatalf("expected >=40 legacy uncompressed internal pages, got %+v", beforeStats)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close legacy DB: %v", err)
	}
	if err := leafLog.Close(); err != nil {
		t.Fatalf("leafLog.Close: %v", err)
	}

	// Reopen with InternalPrefixCompression enabled (without compact child refs
	// so high-entropy keys genuinely yield zero page-count savings) and run a
	// first-pass upgrade vacuum with hot mutations on every cutover under a
	// tight fenced cutover budget (< totalPages / 2).
	d, leafLog = openOuterLeafInternalRepackTestDB(t, dir, true, false)
	defer func() {
		_ = d.Close()
		_ = leafLog.Close()
	}()
	curRoot = readCollectionRootIDFromSystemRoot(t, d.idx.Load().pager, d.valueLogManager, d.state.Load().SystemRootPageID, descKey)
	d.vacuumFencedCutoverMaxPagesOverride = beforeStats.totalPages / 2
	defer func() { d.vacuumFencedCutoverMaxPagesOverride = 0 }()

	ver := 1
	d.vacuumBeforeCutoverHook = func(_ int) {
		ver++
		curRoot = applyDelta(d, curRoot, ver*97%totalEntries, ver)
	}
	defer func() { d.vacuumBeforeCutoverHook = nil }()

	stats, err := d.VacuumIndexOnlineWithStats(context.Background())
	if err != nil {
		t.Fatalf("first-pass upgrade VacuumIndexOnlineWithStats with incompressible keys + hot mutations: %v", err)
	}
	t.Logf("incompressible upgrade COW stats: before=%d fenced=%d deferred=%d aborts=%d olderRebuilt=%d replacement=%d",
		beforeStats.totalPages, stats.FencedFinalCutovers, stats.DeferredCutovers, stats.ConcurrentMutationAborts,
		stats.OlderRootRebuiltPages, stats.ReplacementPagerPages)

	if stats.FencedFinalCutovers == 0 {
		t.Fatalf("expected FencedFinalCutovers >= 1, got 0 (stats=%+v)", stats)
	}
	if stats.ConcurrentMutationAborts != 0 {
		t.Fatalf("expected ConcurrentMutationAborts == 0, got %d", stats.ConcurrentMutationAborts)
	}
	if stats.OlderRootRebuiltPages*2 >= beforeStats.totalPages {
		t.Fatalf("expected O(1) dagBySource sharing on zero-savings upgrade: olderRebuilt=%d vs beforePages=%d",
			stats.OlderRootRebuiltPages, beforeStats.totalPages)
	}
}

type cappedTestVacuumAlloc struct {
	base  vacuumCollectionAllocator
	cap   int
	alloc int
}

func (a *cappedTestVacuumAlloc) Alloc(hint uint64) (uint64, error) {
	if a.alloc >= a.cap {
		return 0, fmt.Errorf("cappedTestVacuumAlloc exceeded cap=%d", a.cap)
	}
	a.alloc++
	return a.base.Alloc(hint)
}

func (a *cappedTestVacuumAlloc) Free(id uint64) error {
	return a.base.Free(id)
}

func TestVacuumOversizedSeparatorUpgradeConverges(t *testing.T) {
	// Build a valid legacy uncompressed 2-leaf tree (height-2 root with empty
	// separator + 4056-byte separator pointing to two 1-entry height-1 pages).
	// Under prefix-only compression (without compact child refs), the 4056-byte
	// separator fits alone on a page but cannot share a parent with the empty
	// first separator, which would loop infinitely without convergence fallback.
	srcPager, err := pager.Open(filepath.Join(t.TempDir(), "src.db"), 64<<10)
	if err != nil {
		t.Fatalf("pager.Open src: %v", err)
	}
	defer func() { _ = srcPager.Close() }()
	if _, err := srcPager.Alloc(2); err != nil {
		t.Fatal(err)
	}
	hugeSep := bytes.Repeat([]byte("k"), 4056)

	child1, err := srcPager.Alloc(1)
	if err != nil {
		t.Fatal(err)
	}
	buf1, err := srcPager.GetForWrite(child1)
	if err != nil {
		t.Fatal(err)
	}
	b1 := node.NewBuilder(buf1, page.PageTypeInternal)
	b1.SetPageID(child1)
	if err := b1.AddInternalChildRef(nil, page.LeafLogChildRef(page.LeafLogPtr{FileID: 1, Offset: 4096})); err != nil {
		t.Fatalf("add child1: %v", err)
	}
	b1.Finish()

	child2, err := srcPager.Alloc(1)
	if err != nil {
		t.Fatal(err)
	}
	buf2, err := srcPager.GetForWrite(child2)
	if err != nil {
		t.Fatal(err)
	}
	b2 := node.NewBuilder(buf2, page.PageTypeInternal)
	b2.SetPageID(child2)
	if err := b2.AddInternalChildRef(hugeSep, page.LeafLogChildRef(page.LeafLogPtr{FileID: 1, Offset: 8192})); err != nil {
		t.Fatalf("add child2 (len=%d): %v", len(hugeSep), err)
	}
	b2.Finish()

	rootID, err := srcPager.Alloc(1)
	if err != nil {
		t.Fatal(err)
	}
	buf, err := srcPager.GetForWrite(rootID)
	if err != nil {
		t.Fatal(err)
	}
	b := node.NewBuilder(buf, page.PageTypeInternal)
	b.SetPageID(rootID)
	if err := b.AddInternalChildRef(nil, page.PageChildRef(child1)); err != nil {
		t.Fatalf("add root entry 0: %v", err)
	}
	if err := b.AddInternalChildRef(hugeSep, page.PageChildRef(child2)); err != nil {
		t.Fatalf("add root entry 1 (len=%d): %v", len(hugeSep), err)
	}
	b.Finish()

	// 1) Test acquireSubtree with prefix-only upgrade under a capped allocator.
	dst1, err := pager.Open(filepath.Join(t.TempDir(), "dst1.db"), 64<<10)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dst1.Close() }()
	if _, err := dst1.Alloc(2); err != nil {
		t.Fatal(err)
	}
	capped1 := &cappedTestVacuumAlloc{base: newTrackingVacuumCollectionAlloc(dst1), cap: 20}
	buildOpts := bulk.BuildOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  false,
	}
	shared := newVacuumSharedCollectionRoots(capped1, nil, buildOpts)
	destRoot1, _, handled, err := shared.acquireSubtree(srcPager, rootID, dst1, buildOpts, nil)
	if err != nil || !handled || destRoot1 == 0 {
		t.Fatalf("acquireSubtree oversized separator: dest=%d handled=%v allocs=%d err=%v", destRoot1, handled, capped1.alloc, err)
	}
	if _, err := shared.releaseDest(destRoot1); err != nil {
		t.Fatalf("releaseDest: %v", err)
	}

	// 2) Test streaming vacuumBuildInternalTreeFromLeafRefsWithOptionsAndObserver
	// under a capped allocator with prefix-only upgrade.
	dst2, err := pager.Open(filepath.Join(t.TempDir(), "dst2.db"), 64<<10)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dst2.Close() }()
	if _, err := dst2.Alloc(2); err != nil {
		t.Fatal(err)
	}
	capped2 := &cappedTestVacuumAlloc{base: newTrackingVacuumCollectionAlloc(dst2), cap: 20}
	destRoot2, err := vacuumBuildInternalTreeFromLeafRefsWithOptionsAndObserver(
		srcPager, rootID, dst2, capped2, false, true, false, nil,
	)
	if err != nil || destRoot2 == 0 {
		t.Fatalf("streaming rebuild oversized separator: dest=%d allocs=%d err=%v", destRoot2, capped2.alloc, err)
	}
	stats2 := inspectInternalTreeEncodingStats(t, dst2, destRoot2)
	if stats2.prefixPages == 0 {
		t.Fatalf("expected at least one prefix-compressed descendant in mixed-encoding tree, got %+v", stats2)
	}

	// 2b) Rebuilding the mixed-encoding oversized-separator tree (uncompressed
	// root above compressed descendants) with compression disabled must preserve
	// compressed descendants (no downgrade).
	dst2b, err := pager.Open(filepath.Join(t.TempDir(), "dst2b.db"), 64<<10)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dst2b.Close() }()
	if _, err := dst2b.Alloc(2); err != nil {
		t.Fatal(err)
	}
	capped2b := &cappedTestVacuumAlloc{base: newTrackingVacuumCollectionAlloc(dst2b), cap: 20}
	destRoot2b, err := vacuumBuildInternalTreeFromLeafRefsWithOptionsAndObserver(
		dst2, destRoot2, dst2b, capped2b, false, false, false, nil,
	)
	if err != nil || destRoot2b == 0 {
		t.Fatalf("mixed-encoding no-downgrade rebuild: dest=%d allocs=%d err=%v", destRoot2b, capped2b.alloc, err)
	}
	stats2b := inspectInternalTreeEncodingStats(t, dst2b, destRoot2b)
	if stats2b.prefixPages < stats2.prefixPages {
		t.Fatalf("expected mixed-encoding rebuild with compression disabled to preserve compressed descendants: before=%+v after=%+v", stats2, stats2b)
	}

	// 3) Verify streaming rebuild allows flushing a non-leftmost singleton parent
	// when two consecutive large separators (e.g. 3000B + 3000B) cannot fit on
	// the same page even uncompressed.
	dst3, err := pager.Open(filepath.Join(t.TempDir(), "dst3.db"), 64<<10)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dst3.Close() }()
	if _, err := dst3.Alloc(2); err != nil {
		t.Fatal(err)
	}
	bStream, err := newVacuumInternalTreeBuilderWithOptions(dst3, &cappedTestVacuumAlloc{base: newTrackingVacuumCollectionAlloc(dst3), cap: 30}, false, true, false)
	if err != nil {
		t.Fatal(err)
	}
	sepA := append([]byte("a"), bytes.Repeat([]byte("1"), 2999)...)
	sepB := append([]byte("b"), bytes.Repeat([]byte("2"), 2999)...)
	sepC := append([]byte("c"), bytes.Repeat([]byte("3"), 2999)...)
	for i, k := range [][]byte{nil, sepA, sepB, sepC} {
		if err := bStream.append(k, page.LeafLogChildRef(page.LeafLogPtr{FileID: 1, Offset: uint64(i+1) * 4096})); err != nil {
			t.Fatalf("bStream.append(%d): %v", i, err)
		}
	}
	if root3, err := bStream.finish(); err != nil || root3 == 0 {
		t.Fatalf("bStream.finish with consecutive 3000B separators: root=%d err=%v", root3, err)
	} else if stats3 := inspectInternalTreeEncodingStats(t, dst3, root3); stats3.uncompressedPgs != 0 {
		t.Fatalf("expected compressed singleton parents preserved when uncompressed fallback also overflows, got %+v", stats3)
	}

	// 4) Verify streaming rebuild converges when the first leaf separator is
	// nonempty (2245B + 1800B sharing a 200B prefix + unrelated 2000B key).
	dst4, err := pager.Open(filepath.Join(t.TempDir(), "dst4.db"), 64<<10)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dst4.Close() }()
	if _, err := dst4.Alloc(2); err != nil {
		t.Fatal(err)
	}
	bNonEmpty, err := newVacuumInternalTreeBuilderWithOptions(dst4, &cappedTestVacuumAlloc{base: newTrackingVacuumCollectionAlloc(dst4), cap: 20}, false, true, false)
	if err != nil {
		t.Fatal(err)
	}
	sharedPfx := bytes.Repeat([]byte("p"), 200)
	k1 := append(append([]byte(nil), sharedPfx...), bytes.Repeat([]byte("a"), 2045)...)
	k2 := append(append([]byte(nil), sharedPfx...), bytes.Repeat([]byte("b"), 1600)...)
	k3 := append([]byte("z"), bytes.Repeat([]byte("c"), 1999)...)
	for i, k := range [][]byte{k1, k2, k3} {
		if err := bNonEmpty.append(k, page.LeafLogChildRef(page.LeafLogPtr{FileID: 1, Offset: uint64(i+1) * 4096})); err != nil {
			t.Fatalf("bNonEmpty.append(%d): %v", i, err)
		}
	}
	if root4, err := bNonEmpty.finish(); err != nil || root4 == 0 {
		t.Fatalf("bNonEmpty.finish with nonempty 2245B first separator: root=%d err=%v", root4, err)
	}
}

func TestVacuumIndexOnlineModerateSavingsUpgradePreservesTwoSlotSharing(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on windows")
	}

	dir := t.TempDir()
	const totalEntries = 7500
	descKey := []byte(vacuumCollectionRootDescriptorPrefix + "moderate_upgrade")

	// 29-byte common prefix + high-entropy suffix yields modest (~15-20%)
	// prefix-compression savings per tree. Across two diverged durable slots,
	// coalescing must be rejected so source-keyed dagBySource sharing keeps
	// OlderRootRebuiltPages small and avoids inflating ReplacementPagerPages.
	makeModKey := func(i int) []byte {
		h := uint64(i)*0x9e3779b97f4a7c15 ^ uint64(i>>3)*0xbf58476d1ce4e5b9
		h2 := h*0x94d049bb133111eb ^ (h >> 31)
		return []byte(fmt.Sprintf("service/prod/span/v1/trace-id-%016x-%016x-%016x-%016x", h, h2, h^h2, uint64(i)))
	}

	d, leafLog := openOuterLeafInternalRepackTestDB(t, dir, false, false)
	mt, err := memtable.NewWithCapacityMode(4<<20, memtable.ModeBTree)
	if err != nil {
		t.Fatalf("memtable.NewWithCapacityMode: %v", err)
	}
	for i := 0; i < totalEntries; i++ {
		mt.Set(makeModKey(i), makeInternalRepackVal(i, 0))
	}
	mt.Freeze()

	_, roots, err := d.PublishOrderedRootGroupWithSystemBuilder([]OrderedRootPublishInput{{
		Iter:          mt.NewIterator(nil, nil),
		StoragePolicy: OrderedRootStorageValueLogLeaves,
	}}, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
		return mustFrozenRawMemtable(t, string(descKey), encodeCollectionRootDescriptorRootID(rootIDs[0])).NewIterator(nil, nil), nil
	})
	if err != nil {
		t.Fatalf("initial publish: %v", err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint initial: %v", err)
	}

	mtDelta, err := memtable.NewWithCapacityMode(4<<10, memtable.ModeBTree)
	if err != nil {
		t.Fatalf("memtable delta: %v", err)
	}
	mtDelta.Set(makeModKey(7), makeInternalRepackVal(7, 1))
	mtDelta.Freeze()
	_, roots, err = d.PublishOrderedRootDeltaGroupWithSystemDeltaBuilder([]OrderedRootDeltaPublishInput{{
		BaseRoot:      roots[0],
		Iter:          mtDelta.NewIterator(nil, nil),
		StoragePolicy: OrderedRootStorageValueLogLeaves,
	}}, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
		return mustFrozenRawMemtable(t, string(descKey), encodeCollectionRootDescriptorRootID(rootIDs[0])).NewIterator(nil, nil), nil
	})
	if err != nil {
		t.Fatalf("delta publish: %v", err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint delta: %v", err)
	}
	beforeStats := inspectInternalTreeEncodingStats(t, d.idx.Load().pager, roots[0])
	if beforeStats.totalPages < 20 || beforeStats.prefixPages != 0 {
		t.Fatalf("expected >=20 legacy uncompressed internal pages, got %+v", beforeStats)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close legacy DB: %v", err)
	}
	if err := leafLog.Close(); err != nil {
		t.Fatalf("leafLog.Close: %v", err)
	}

	// Reopen with prefix compression only (modest per-tree savings) and verify
	// two-slot sharing is preserved instead of duplicating the run.
	d, leafLog = openOuterLeafInternalRepackTestDB(t, dir, true, false)
	defer func() {
		_ = d.Close()
		_ = leafLog.Close()
	}()
	stats, err := d.VacuumIndexOnlineWithStats(context.Background())
	if err != nil {
		t.Fatalf("VacuumIndexOnlineWithStats: %v", err)
	}
	t.Logf("moderate upgrade two-slot stats: before=%d olderRebuilt=%d replacement=%d",
		beforeStats.totalPages, stats.OlderRootRebuiltPages, stats.ReplacementPagerPages)

	if stats.OlderRootRebuiltPages*2 >= beforeStats.totalPages {
		t.Fatalf("expected OlderRootRebuiltPages (%d) << beforePages (%d) via two-slot dagBySource sharing",
			stats.OlderRootRebuiltPages, beforeStats.totalPages)
	}
	if stats.ReplacementPagerPages >= beforeStats.totalPages*2 {
		t.Fatalf("expected ReplacementPagerPages (%d) < 2x beforePages (%d) without duplicate coalesced runs",
			stats.ReplacementPagerPages, beforeStats.totalPages)
	}
	// Verify zero speculative pager allocations were retained on rejected runs
	// (replacement pager PageCount must stay tightly bounded near 1x tree + metadata).
	if gotPageCount := d.idx.Load().pager.PageCount(); gotPageCount >= beforeStats.totalPages*2 {
		t.Fatalf("expected replacement pager PageCount (%d) < 2x beforePages (%d) with zero speculative allocations",
			gotPageCount, beforeStats.totalPages)
	}
}

func TestVacuumAcquireSubtreeUpgradeOverflowPreservesLegacySinglePageSharing(t *testing.T) {
	srcPager, err := pager.Open(filepath.Join(t.TempDir(), "src.db"), 64<<10)
	if err != nil {
		t.Fatalf("pager.Open src: %v", err)
	}
	defer func() { _ = srcPager.Close() }()
	if _, err := srcPager.Alloc(2); err != nil {
		t.Fatal(err)
	}

	// Build 5 fully packed legacy uncompressed height-1 pages with incompressible
	// keys (each page packed tightly enough that prefix-only compression with its
	// 32B headroom + footer would overflow into 2 pages).
	buildPackedHeight1 := func(bucket int, salt uint64) (uint64, []byte) {
		pid, err := srcPager.Alloc(1)
		if err != nil {
			t.Fatal(err)
		}
		buf, err := srcPager.GetForWrite(pid)
		if err != nil {
			t.Fatal(err)
		}
		b := node.NewBuilder(buf, page.PageTypeInternal)
		b.SetPageID(pid)
		var firstKey []byte
		for j := 0; j < 200; j++ {
			h := (uint64(bucket)*1000+uint64(j)+salt)*0x9e3779b97f4a7c15 ^ uint64(j)*0xbf58476d1ce4e5b9
			k := []byte(fmt.Sprintf("%02d-%04d-%016x-%016x-%016x-%016x-%016x",
				bucket, j, h, h^0xdeadbeef, h*3, h*7, h*13))
			ref := page.LeafLogChildRef(page.LeafLogPtr{FileID: 1, Offset: uint64(bucket*1000+j+1) * 4096})
			if err := b.AddInternalChildRef(k, ref); err != nil {
				break
			}
			if firstKey == nil {
				firstKey = append([]byte(nil), k...)
			}
		}
		b.Finish()
		return pid, firstKey
	}

	c0, k0 := buildPackedHeight1(0, 0)
	c1, k1 := buildPackedHeight1(1, 0)
	c2, k2 := buildPackedHeight1(2, 0)
	c3a, k3a := buildPackedHeight1(3, 0)
	c3b, k3b := buildPackedHeight1(3, 1000)

	buildParent := func(children []uint64, keys [][]byte) uint64 {
		pid, err := srcPager.Alloc(1)
		if err != nil {
			t.Fatal(err)
		}
		buf, err := srcPager.GetForWrite(pid)
		if err != nil {
			t.Fatal(err)
		}
		b := node.NewBuilder(buf, page.PageTypeInternal)
		b.SetPageID(pid)
		for i, ch := range children {
			k := keys[i]
			if i == 0 {
				k = nil
			}
			if err := b.AddInternalChildRef(k, page.PageChildRef(ch)); err != nil {
				t.Fatalf("add parent child %d: %v", i, err)
			}
		}
		b.Finish()
		return pid
	}

	rootA := buildParent([]uint64{c0, c1, c2, c3a}, [][]byte{k0, k1, k2, k3a})
	rootB := buildParent([]uint64{c0, c1, c2, c3b}, [][]byte{k0, k1, k2, k3b})

	dstPager, err := pager.Open(filepath.Join(t.TempDir(), "dst.db"), 64<<10)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dstPager.Close() }()
	if _, err := dstPager.Alloc(2); err != nil {
		t.Fatal(err)
	}
	alloc := newTrackingVacuumCollectionAlloc(dstPager)
	opts := bulk.BuildOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  false,
	}
	shared := newVacuumSharedCollectionRoots(alloc, nil, opts)

	destA, newlyA, handledA, err := shared.acquireSubtree(srcPager, rootA, dstPager, opts, nil)
	if err != nil || !handledA || destA == 0 {
		t.Fatalf("acquireSubtree rootA: dest=%d newly=%d handled=%v err=%v", destA, newlyA, handledA, err)
	}
	if newlyA != 5 {
		t.Fatalf("rootA newlyAllocated=%d want 5 (1 root + 4 single-page children without overflow splits)", newlyA)
	}

	destB, newlyB, handledB, err := shared.acquireSubtree(srcPager, rootB, dstPager, opts, nil)
	if err != nil || !handledB || destB == 0 {
		t.Fatalf("acquireSubtree rootB: dest=%d newly=%d handled=%v err=%v", destB, newlyB, handledB, err)
	}
	if newlyB != 2 {
		t.Fatalf("rootB newlyAllocated=%d want 2 (1 root + 1 diverged child, reusing 3 shared children via dagBySource)", newlyB)
	}

	if _, err := shared.releaseDest(destA); err != nil {
		t.Fatalf("releaseDest(destA): %v", err)
	}
	if _, err := shared.releaseDest(destB); err != nil {
		t.Fatalf("releaseDest(destB): %v", err)
	}
	if len(alloc.live) != 0 || alloc.doubleFrees != 0 {
		t.Fatalf("allocator mismatch: live=%d doubleFrees=%d", len(alloc.live), alloc.doubleFrees)
	}
}

func collectLeafRefsFromInternalRoot(t *testing.T, p *pager.Pager, rootID uint64) []internalRewriteEntry {
	t.Helper()
	var out []internalRewriteEntry
	var walk func(uint64, []byte)
	walk = func(id uint64, inheritedKey []byte) {
		data, err := p.Get(id)
		if err != nil {
			t.Fatalf("pager.Get(%d): %v", id, err)
		}
		n := node.NewNode(data)
		if n.Type() != page.PageTypeInternal {
			t.Fatalf("expected internal page at %d, got type=%d", id, n.Type())
		}
		for i := uint16(0); i < n.Count(); i++ {
			kv, ref, err := n.GetInternalEntryRefView(i)
			if err != nil {
				t.Fatalf("GetInternalEntryRefView(%d, %d): %v", id, i, err)
			}
			k := append([]byte(nil), kv...)
			if i == 0 && len(inheritedKey) > 0 {
				k = append([]byte(nil), inheritedKey...)
			}
			switch ref.Kind {
			case page.ChildRefLeafLog:
				out = append(out, internalRewriteEntry{key: k, ref: ref})
			case page.ChildRefPage:
				walk(ref.Page, k)
			default:
				t.Fatalf("unexpected child ref kind %d at page %d", ref.Kind, id)
			}
		}
	}
	walk(rootID, nil)
	return out
}

func buildSparseHeight3Tree(
	t *testing.T,
	p *pager.Pager,
	alloc func() uint64,
	leaves []internalRewriteEntry,
	leavesPerH1 int,
	h1PerH2 int,
	opts node.BuilderOptions,
) (rootID uint64, h2Pages []internalRewriteEntry) {
	t.Helper()
	var h1Pages []internalRewriteEntry
	for i := 0; i < len(leaves); i += leavesPerH1 {
		end := i + leavesPerH1
		if end > len(leaves) {
			end = len(leaves)
		}
		pid := alloc()
		buf, err := p.GetForWrite(pid)
		if err != nil {
			t.Fatalf("GetForWrite(%d): %v", pid, err)
		}
		b := node.NewBuilderWithOptions(buf, page.PageTypeInternal, opts)
		b.SetPageID(pid)
		for j := i; j < end; j++ {
			k := leaves[j].key
			if j == i {
				k = nil
			}
			if err := b.AddInternalChildRef(k, leaves[j].ref); err != nil {
				t.Fatalf("add h1 leaf %d: %v", j, err)
			}
		}
		b.Finish()
		h1Pages = append(h1Pages, internalRewriteEntry{
			key: append([]byte(nil), leaves[i].key...),
			ref: page.PageChildRef(pid),
		})
	}
	for i := 0; i < len(h1Pages); i += h1PerH2 {
		end := i + h1PerH2
		if end > len(h1Pages) {
			end = len(h1Pages)
		}
		pid := alloc()
		buf, err := p.GetForWrite(pid)
		if err != nil {
			t.Fatalf("GetForWrite(%d): %v", pid, err)
		}
		b := node.NewBuilderWithOptions(buf, page.PageTypeInternal, opts)
		b.SetPageID(pid)
		for j := i; j < end; j++ {
			k := h1Pages[j].key
			if j == i {
				k = nil
			}
			if err := b.AddInternalChildRef(k, h1Pages[j].ref); err != nil {
				t.Fatalf("add h2 child %d: %v", j, err)
			}
		}
		b.Finish()
		h2Pages = append(h2Pages, internalRewriteEntry{
			key: append([]byte(nil), h1Pages[i].key...),
			ref: page.PageChildRef(pid),
		})
	}
	rootID, err := wrapSplitInternalRoot(
		h2Pages,
		opts,
		0,
		func(_ uint64) (uint64, []byte, error) {
			pid := alloc()
			buf, err := p.GetForWrite(pid)
			return pid, buf, err
		},
		nil,
	)
	if err != nil {
		t.Fatalf("wrapSplitInternalRoot(h2Pages=%d): %v", len(h2Pages), err)
	}
	return rootID, h2Pages
}

func TestVacuumIndexOnlineCoalescesSparseHeightGe2InternalNodes(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on windows")
	}

	dir := t.TempDir()
	d, leafLog := openOuterLeafInternalRepackTestDB(t, dir, true, true)
	closed := false
	defer func() {
		if !closed {
			_ = d.Close()
			_ = leafLog.Close()
		}
	}()

	const totalEntries = 6000
	descKey := []byte(vacuumCollectionRootDescriptorPrefix + "sparse_height2_spans")
	expected := make(map[int]int, totalEntries)
	prevExpected := make(map[int]int, totalEntries)

	mt, err := memtable.NewWithCapacityMode(4<<20, memtable.ModeBTree)
	if err != nil {
		t.Fatalf("memtable.NewWithCapacityMode: %v", err)
	}
	for i := 0; i < totalEntries; i++ {
		mt.Set(makeInternalRepackKey(i), makeInternalRepackVal(i, 0))
		expected[i] = 0
		prevExpected[i] = 0
	}
	mt.Freeze()

	_, initRoots, err := d.PublishOrderedRootGroupWithSystemBuilder([]OrderedRootPublishInput{{
		Iter:          mt.NewIterator(nil, nil),
		StoragePolicy: OrderedRootStorageValueLogLeaves,
	}}, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
		return mustFrozenRawMemtable(t, string(descKey), encodeCollectionRootDescriptorRootID(rootIDs[0])).NewIterator(nil, nil), nil
	})
	if err != nil {
		t.Fatalf("initial publish: %v", err)
	}

	// Build a sparse height-3 tree over the exact same real leaf-log pages:
	// 2 leaves per height-1 page, 4 height-1 children per height-2 page (~5% fill),
	// yielding ~50+ sparse height-2 pages under a height-3 root.
	idx := d.idx.Load()
	leaves := collectLeafRefsFromInternalRoot(t, idx.pager, initRoots[0])
	if len(leaves) < 200 {
		t.Fatalf("expected >= 200 real leaf-log pages, got %d", len(leaves))
	}
	opts := node.BuilderOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  true,
	}
	sparseRoot, _ := buildSparseHeight3Tree(t, idx.pager, func() uint64 {
		pid, allocErr := idx.allocator.Alloc(0)
		if allocErr != nil {
			t.Fatalf("allocator.Alloc: %v", allocErr)
		}
		return pid
	}, leaves, 2, 4, opts)

	// Publish sparseRoot into the system tree (via a no-op delta publish on
	// sparseRoot) so both durable slots reference valid sparse height-3 roots.
	mtNoop, err := memtable.NewWithCapacityMode(4<<10, memtable.ModeBTree)
	if err != nil {
		t.Fatalf("memtable noop: %v", err)
	}
	mtNoop.Set(makeInternalRepackKey(0), makeInternalRepackVal(0, 0))
	mtNoop.Freeze()
	_, roots, err := d.PublishOrderedRootDeltaGroupWithSystemDeltaBuilder([]OrderedRootDeltaPublishInput{{
		BaseRoot:      sparseRoot,
		Iter:          mtNoop.NewIterator(nil, nil),
		StoragePolicy: OrderedRootStorageValueLogLeaves,
	}}, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
		return mustFrozenRawMemtable(t, string(descKey), encodeCollectionRootDescriptorRootID(rootIDs[0])).NewIterator(nil, nil), nil
	})
	if err != nil {
		t.Fatalf("publish sparse root: %v", err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint sparse root: %v", err)
	}

	// Apply a 1-key delta so active and superseded slots hold distinct roots
	// sharing almost all sparse height-2 pages.
	mtDelta, err := memtable.NewWithCapacityMode(4<<10, memtable.ModeBTree)
	if err != nil {
		t.Fatalf("memtable delta: %v", err)
	}
	mtDelta.Set(makeInternalRepackKey(77), makeInternalRepackVal(77, 1))
	mtDelta.Freeze()
	expected[77] = 1
	_, roots, err = d.PublishOrderedRootDeltaGroupWithSystemDeltaBuilder([]OrderedRootDeltaPublishInput{{
		BaseRoot:      roots[0],
		Iter:          mtDelta.NewIterator(nil, nil),
		StoragePolicy: OrderedRootStorageValueLogLeaves,
	}}, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
		return mustFrozenRawMemtable(t, string(descKey), encodeCollectionRootDescriptorRootID(rootIDs[0])).NewIterator(nil, nil), nil
	})
	if err != nil {
		t.Fatalf("delta publish: %v", err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint delta: %v", err)
	}

	beforeStats := inspectInternalTreeEncodingStats(t, d.idx.Load().pager, roots[0])
	t.Logf("sparse height>=2 before vacuum: %+v", beforeStats)
	if beforeStats.heightGe2Pages < 30 || beforeStats.sparseHeightGe2 < 25 {
		t.Fatalf("expected >= 30 sparse height>=2 pages before vacuum, got %+v", beforeStats)
	}

	vacStats, err := d.VacuumIndexOnlineWithStats(context.Background())
	if err != nil {
		t.Fatalf("VacuumIndexOnlineWithStats: %v", err)
	}

	newPager := d.idx.Load().pager
	sel, err := selectDurableRootV1(newPager, newPager.PageCount(), nil, dependencyDirectoryStructureValidatorV2(newPager))
	if err != nil {
		t.Fatalf("selectDurableRootV1: %v", err)
	}
	activeRoot := readCollectionRootIDFromSystemRoot(t, newPager, d.valueLogManager, sel.SlotRecords[sel.Slot].SystemRootPageID, descKey)
	olderRoot := readCollectionRootIDFromSystemRoot(t, newPager, d.valueLogManager, sel.SlotRecords[sel.Slot^1].SystemRootPageID, descKey)

	afterStats := inspectInternalTreeEncodingStats(t, newPager, activeRoot)
	t.Logf("sparse height>=2 after vacuum: %+v (h>=2: %d -> %d, %.1fx; total: %d -> %d; olderRebuilt=%d replacement=%d)",
		afterStats, beforeStats.heightGe2Pages, afterStats.heightGe2Pages,
		float64(beforeStats.heightGe2Pages)/float64(max(afterStats.heightGe2Pages, 1)),
		beforeStats.totalPages, afterStats.totalPages, vacStats.OlderRootRebuiltPages, vacStats.ReplacementPagerPages)

	if afterStats.heightGe2Pages*5 > beforeStats.heightGe2Pages {
		t.Fatalf("expected >= 5x reduction in height>=2 pages: before=%d after=%d",
			beforeStats.heightGe2Pages, afterStats.heightGe2Pages)
	}
	verifyInternalRepackCollection(t, newPager, d.valueLogManager, activeRoot, expected)
	verifyInternalRepackCollection(t, newPager, d.valueLogManager, olderRoot, prevExpected)

	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := leafLog.Close(); err != nil {
		t.Fatalf("leafLog.Close: %v", err)
	}
	closed = true

	// Verify fallback-slot corruption recovery.
	indexPath := filepath.Join(dir, indexFileName)
	origIndexBytes, err := os.ReadFile(indexPath)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", indexPath, err)
	}
	_, fallbackSeq := corruptActiveMetaSlotOnDisk(t, dir)
	fbDB, fbLeafLog := openOuterLeafInternalRepackTestDB(t, dir, true, true)
	if fbDB.state.Load().CommitSeq != fallbackSeq {
		_ = fbDB.Close()
		_ = fbLeafLog.Close()
		t.Fatalf("fallback commitSeq=%d want %d", fbDB.state.Load().CommitSeq, fallbackSeq)
	}
	fbRoot := readCollectionRootIDFromSystemRoot(t, fbDB.idx.Load().pager, fbDB.valueLogManager, fbDB.state.Load().SystemRootPageID, descKey)
	verifyInternalRepackCollection(t, fbDB.idx.Load().pager, fbDB.valueLogManager, fbRoot, prevExpected)
	if err := fbDB.Close(); err != nil {
		_ = fbLeafLog.Close()
		t.Fatalf("Close fallback DB: %v", err)
	}
	if err := fbLeafLog.Close(); err != nil {
		t.Fatalf("fbLeafLog.Close: %v", err)
	}
	if err := os.WriteFile(indexPath, origIndexBytes, 0o644); err != nil {
		t.Fatalf("restore %s: %v", indexPath, err)
	}

	// Reopen, apply post-vacuum mutation + checkpoint, and verify 0 leaked pages.
	reDB, reLeafLog := openOuterLeafInternalRepackTestDB(t, dir, true, true)
	reRoot := readCollectionRootIDFromSystemRoot(t, reDB.idx.Load().pager, reDB.valueLogManager, reDB.state.Load().SystemRootPageID, descKey)
	mtPost, err := memtable.NewWithCapacityMode(4<<10, memtable.ModeBTree)
	if err != nil {
		t.Fatalf("memtable post: %v", err)
	}
	mtPost.Set(makeInternalRepackKey(123), makeInternalRepackVal(123, 2))
	mtPost.Freeze()
	expected[123] = 2
	_, postRoots, err := reDB.PublishOrderedRootDeltaGroupWithSystemDeltaBuilder([]OrderedRootDeltaPublishInput{{
		BaseRoot:      reRoot,
		Iter:          mtPost.NewIterator(nil, nil),
		StoragePolicy: OrderedRootStorageValueLogLeaves,
	}}, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
		return mustFrozenRawMemtable(t, string(descKey), encodeCollectionRootDescriptorRootID(rootIDs[0])).NewIterator(nil, nil), nil
	})
	if err != nil {
		t.Fatalf("post-vacuum delta publish: %v", err)
	}
	if err := reDB.Checkpoint(); err != nil {
		t.Fatalf("post-vacuum Checkpoint: %v", err)
	}
	verifyInternalRepackCollection(t, reDB.idx.Load().pager, reDB.valueLogManager, postRoots[0], expected)

	rePager := reDB.idx.Load().pager
	reSel, err := selectDurableRootV1(rePager, rePager.PageCount(), nil, dependencyDirectoryStructureValidatorV2(rePager))
	if err != nil {
		t.Fatalf("selectDurableRootV1: %v", err)
	}
	var liveCollectionRoots []uint64
	for slot := 0; slot < 2; slot++ {
		sysRoot := reSel.SlotRecords[slot].SystemRootPageID
		if sysRoot == 0 {
			continue
		}
		entries, err := vacuumCollectCollectionEntriesFromRoot(context.Background(), rePager, reDB.valueLogManager, sysRoot)
		if err != nil {
			t.Fatalf("collect slot %d roots: %v", slot, err)
		}
		for _, entry := range entries {
			liveCollectionRoots = append(liveCollectionRoots, entry.sourceRootIDs...)
		}
	}
	if err := reDB.Close(); err != nil {
		_ = reLeafLog.Close()
		t.Fatalf("reDB.Close: %v", err)
	}
	if err := reLeafLog.Close(); err != nil {
		t.Fatalf("reLeafLog.Close: %v", err)
	}
	if leaked := countUnaccountedIndexPagesWithExtraRootsForTest(t, indexPath, liveCollectionRoots); leaked != 0 {
		t.Fatalf("unaccounted (leaked) pages after sparse height>=2 vacuum = %d, want 0", leaked)
	}
}

func TestVacuumIndexOnlineCoalesces47PctHeight1WithTwoSlotRunSharing(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on windows")
	}

	dir := t.TempDir()
	d, leafLog := openOuterLeafInternalRepackTestDB(t, dir, true, true)
	closed := false
	defer func() {
		if !closed {
			_ = d.Close()
			_ = leafLog.Close()
		}
	}()

	const totalEntries = 80000
	descKey := []byte(vacuumCollectionRootDescriptorPrefix + "half_full_spans")
	expected := make(map[int]int, totalEntries)

	mt, err := memtable.NewWithCapacityMode(8<<20, memtable.ModeBTree)
	if err != nil {
		t.Fatalf("memtable.NewWithCapacityMode: %v", err)
	}
	for i := 0; i < totalEntries; i++ {
		mt.Set(makeInternalRepackKey(i), makeInternalRepackVal(i, 0))
		expected[i] = 0
	}
	mt.Freeze()

	_, roots, err := d.PublishOrderedRootGroupWithSystemBuilder([]OrderedRootPublishInput{{
		Iter:          mt.NewIterator(nil, nil),
		StoragePolicy: OrderedRootStorageValueLogLeaves,
	}}, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
		return mustFrozenRawMemtable(t, string(descKey), encodeCollectionRootDescriptorRootID(rootIDs[0])).NewIterator(nil, nil), nil
	})
	if err != nil {
		t.Fatalf("initial publish: %v", err)
	}
	rootID := roots[0]

	// Delete ~54% of keys in 40-key (~3-leaf) chunks across a short 440-key
	// period (~4 cycles per height-1 page) so virtually every height-1 internal
	// node sits around ~45-50% fill (previously rejected by (len(run)+1)/2).
	mtDel, err := memtable.NewWithCapacityMode(8<<20, memtable.ModeBTree)
	if err != nil {
		t.Fatalf("memtable.NewWithCapacityMode delete: %v", err)
	}
	for i := 0; i < totalEntries; i++ {
		if (i/40)%11 >= 5 {
			mtDel.Delete(makeInternalRepackKey(i))
			delete(expected, i)
		}
	}
	mtDel.Freeze()
	_, roots, err = d.PublishOrderedRootDeltaGroupWithSystemDeltaBuilder([]OrderedRootDeltaPublishInput{{
		BaseRoot:      rootID,
		Iter:          mtDel.NewIterator(nil, nil),
		StoragePolicy: OrderedRootStorageValueLogLeaves,
	}}, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
		return mustFrozenRawMemtable(t, string(descKey), encodeCollectionRootDescriptorRootID(rootIDs[0])).NewIterator(nil, nil), nil
	})
	if err != nil {
		t.Fatalf("delete publish: %v", err)
	}
	rootID = roots[0]
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint after delete: %v", err)
	}

	var survivingKeys []int
	for k := range expected {
		survivingKeys = append(survivingKeys, k)
	}
	prevExpected := make(map[int]int, len(expected))
	for k, v := range expected {
		prevExpected[k] = v
	}

	applyMut := func(curRoot uint64, keyIdx, ver int) uint64 {
		mtMut, err := memtable.NewWithCapacityMode(4<<10, memtable.ModeBTree)
		if err != nil {
			t.Fatalf("memtable mut: %v", err)
		}
		mtMut.Set(makeInternalRepackKey(keyIdx), makeInternalRepackVal(keyIdx, ver))
		mtMut.Freeze()
		_, nextRoots, err := d.PublishOrderedRootDeltaGroupWithSystemDeltaBuilder([]OrderedRootDeltaPublishInput{{
			BaseRoot:      curRoot,
			Iter:          mtMut.NewIterator(nil, nil),
			StoragePolicy: OrderedRootStorageValueLogLeaves,
		}}, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
			return mustFrozenRawMemtable(t, string(descKey), encodeCollectionRootDescriptorRootID(rootIDs[0])).NewIterator(nil, nil), nil
		})
		if err != nil {
			t.Fatalf("mut publish: %v", err)
		}
		return nextRoots[0]
	}

	// Diverge active and superseded slots by 1 key so both slots share almost
	// all ~45-50% full height-1 runs.
	mutVer := 1
	expected[survivingKeys[0]] = mutVer
	rootID = applyMut(rootID, survivingKeys[0], mutVer)
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint diverged: %v", err)
	}

	beforeStats := inspectInternalTreeEncodingStats(t, d.idx.Load().pager, rootID)
	t.Logf("~47%% height-1 before vacuum: %+v", beforeStats)
	if beforeStats.height1Pages < 16 || beforeStats.sparseHeight1 < 8 {
		t.Fatalf("expected >= 16 height-1 pages (>= 8 sparse) before vacuum, got %+v", beforeStats)
	}

	// Tighten fenced cutover budget and inject concurrent hot mutations during
	// cutover to prove run-level DAG sharing keeps cutover bounded and safe.
	d.vacuumFencedCutoverMaxPagesOverride = beforeStats.totalPages / 2
	defer func() { d.vacuumFencedCutoverMaxPagesOverride = 0 }()

	curMutRoot := rootID
	d.vacuumBeforeCutoverHook = func(_ int) {
		prevExpected = make(map[int]int, len(expected))
		for k, v := range expected {
			prevExpected[k] = v
		}
		mutVer++
		keyIdx := survivingKeys[(mutVer*193)%len(survivingKeys)]
		expected[keyIdx] = mutVer
		curMutRoot = applyMut(curMutRoot, keyIdx, mutVer)
	}
	defer func() { d.vacuumBeforeCutoverHook = nil }()

	vacStats, err := d.VacuumIndexOnlineWithStats(context.Background())
	if err != nil {
		t.Fatalf("VacuumIndexOnlineWithStats: %v", err)
	}

	newPager := d.idx.Load().pager
	sel, err := selectDurableRootV1(newPager, newPager.PageCount(), nil, dependencyDirectoryStructureValidatorV2(newPager))
	if err != nil {
		t.Fatalf("selectDurableRootV1: %v", err)
	}
	activeRoot := readCollectionRootIDFromSystemRoot(t, newPager, d.valueLogManager, sel.SlotRecords[sel.Slot].SystemRootPageID, descKey)
	olderRoot := readCollectionRootIDFromSystemRoot(t, newPager, d.valueLogManager, sel.SlotRecords[sel.Slot^1].SystemRootPageID, descKey)
	afterStats := inspectInternalTreeEncodingStats(t, newPager, activeRoot)

	t.Logf("~47%% height-1 after vacuum: %+v (h1: %d -> %d, reduction=%.1f%%, olderRebuilt=%d, fenced=%d, aborts=%d, replacement=%d)",
		afterStats, beforeStats.height1Pages, afterStats.height1Pages,
		100.0*(1.0-float64(afterStats.height1Pages)/float64(beforeStats.height1Pages)),
		vacStats.OlderRootRebuiltPages, vacStats.FencedFinalCutovers, vacStats.ConcurrentMutationAborts, vacStats.ReplacementPagerPages)

	if vacStats.ConcurrentMutationAborts != 0 {
		t.Fatalf("expected ConcurrentMutationAborts == 0, got %d (stats=%+v)", vacStats.ConcurrentMutationAborts, vacStats)
	}
	if afterStats.height1Pages*100 > beforeStats.height1Pages*65 {
		t.Fatalf("expected >= 35%% height-1 page reduction: before=%d after=%d",
			beforeStats.height1Pages, afterStats.height1Pages)
	}
	if vacStats.OlderRootRebuiltPages*2 >= beforeStats.totalPages {
		t.Fatalf("expected two-slot run-level DAG sharing: olderRebuilt=%d vs beforeTotal=%d",
			vacStats.OlderRootRebuiltPages, beforeStats.totalPages)
	}

	verifyInternalRepackCollection(t, newPager, d.valueLogManager, activeRoot, expected)
	verifyInternalRepackCollection(t, newPager, d.valueLogManager, olderRoot, prevExpected)

	// Post-vacuum mutation + checkpoint + leak check.
	mutVer++
	postKey := survivingKeys[len(survivingKeys)-1]
	expected[postKey] = mutVer
	_ = applyMut(activeRoot, postKey, mutVer)
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("post-vacuum Checkpoint: %v", err)
	}
	p2 := d.idx.Load().pager
	sel2, err := selectDurableRootV1(p2, p2.PageCount(), nil, dependencyDirectoryStructureValidatorV2(p2))
	if err != nil {
		t.Fatalf("selectDurableRootV1 leak check: %v", err)
	}
	var liveCollectionRoots []uint64
	for slot := 0; slot < 2; slot++ {
		sysRoot := sel2.SlotRecords[slot].SystemRootPageID
		if sysRoot == 0 {
			continue
		}
		entries, err := vacuumCollectCollectionEntriesFromRoot(context.Background(), p2, d.valueLogManager, sysRoot)
		if err != nil {
			t.Fatalf("collect slot %d roots: %v", slot, err)
		}
		for _, entry := range entries {
			liveCollectionRoots = append(liveCollectionRoots, entry.sourceRootIDs...)
		}
	}
	if err := d.Close(); err != nil {
		_ = leafLog.Close()
		t.Fatalf("Close: %v", err)
	}
	if err := leafLog.Close(); err != nil {
		t.Fatalf("leafLog.Close: %v", err)
	}
	closed = true

	indexPath := filepath.Join(dir, indexFileName)
	if leaked := countUnaccountedIndexPagesWithExtraRootsForTest(t, indexPath, liveCollectionRoots); leaked != 0 {
		t.Fatalf("unaccounted (leaked) pages after ~47%% height-1 run-sharing vacuum = %d, want 0", leaked)
	}
}

func TestVacuumAcquireSubtreeCoalescedRunsSharingAndHeightGe2Collapse(t *testing.T) {
	srcPager, err := pager.Open(filepath.Join(t.TempDir(), "src.db"), 64<<10)
	if err != nil {
		t.Fatalf("pager.Open src: %v", err)
	}
	defer func() { _ = srcPager.Close() }()
	if _, err := srcPager.Alloc(2); err != nil {
		t.Fatal(err)
	}

	opts := node.BuilderOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  true,
	}
	// Create 256 synthetic leaf-log refs -> 128 sparse height-1 pages (2 leaves each)
	// -> 32 sparse height-2 pages (4 height-1 children each) -> 1 height-3 root.
	const numLeaves = 256
	leaves := make([]internalRewriteEntry, numLeaves)
	for i := 0; i < numLeaves; i++ {
		leaves[i] = internalRewriteEntry{
			key: makeInternalRepackKey(i),
			ref: page.LeafLogChildRef(page.LeafLogPtr{FileID: 3, Offset: uint64(i+1) * 4096}),
		}
	}
	allocSrc := func() uint64 {
		pid, allocErr := srcPager.Alloc(1)
		if allocErr != nil {
			t.Fatal(allocErr)
		}
		return pid
	}
	rootA, h2PagesA := buildSparseHeight3Tree(t, srcPager, allocSrc, leaves, 2, 4, opts)

	// Build a diverged rootB that replaces only h2PagesA[0] (updating leaf 0's
	// offset) and shares h2PagesA[1..31] verbatim with rootA.
	leavesB0 := append([]internalRewriteEntry(nil), leaves[:8]...)
	leavesB0[0].ref = page.LeafLogChildRef(page.LeafLogPtr{FileID: 4, Offset: 8192})
	_, h2B0 := buildSparseHeight3Tree(t, srcPager, allocSrc, leavesB0, 2, 4, opts)
	rootB := allocSrc()
	bufB, err := srcPager.GetForWrite(rootB)
	if err != nil {
		t.Fatal(err)
	}
	bRootB := node.NewBuilderWithOptions(bufB, page.PageTypeInternal, opts)
	bRootB.SetPageID(rootB)
	for i := range h2PagesA {
		e := h2PagesA[i]
		if i == 0 {
			e = h2B0[0]
		}
		k := e.key
		if i == 0 {
			k = nil
		}
		if err := bRootB.AddInternalChildRef(k, e.ref); err != nil {
			t.Fatalf("add rootB child %d: %v", i, err)
		}
	}
	bRootB.Finish()

	dstPager, err := pager.Open(filepath.Join(t.TempDir(), "dst.db"), 64<<10)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dstPager.Close() }()
	if _, err := dstPager.Alloc(2); err != nil {
		t.Fatal(err)
	}
	alloc := newTrackingVacuumCollectionAlloc(dstPager)
	buildOpts := bulk.BuildOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  true,
	}
	shared := newVacuumSharedCollectionRoots(alloc, nil, buildOpts)

	srcStats := inspectInternalTreeEncodingStats(t, srcPager, rootA)
	destA, newlyA, handledA, err := shared.acquireSubtree(srcPager, rootA, dstPager, buildOpts, nil)
	if err != nil || !handledA || destA == 0 {
		t.Fatalf("acquireSubtree rootA: dest=%d newly=%d handled=%v err=%v", destA, newlyA, handledA, err)
	}
	dstStatsA := inspectInternalTreeEncodingStats(t, dstPager, destA)
	t.Logf("acquireSubtree height>=2 coalesce: src=%+v dstA=%+v newlyA=%d", srcStats, dstStatsA, newlyA)
	if dstStatsA.heightGe2Pages*5 > srcStats.heightGe2Pages {
		t.Fatalf("expected >= 5x height>=2 reduction: src=%d dst=%d", srcStats.heightGe2Pages, dstStatsA.heightGe2Pages)
	}
	if dstStatsA.totalPages*4 > srcStats.totalPages {
		t.Fatalf("expected >= 4x total page reduction: src=%d dst=%d", srcStats.totalPages, dstStatsA.totalPages)
	}

	destB, newlyB, handledB, err := shared.acquireSubtree(srcPager, rootB, dstPager, buildOpts, nil)
	if err != nil || !handledB || destB == 0 {
		t.Fatalf("acquireSubtree rootB: dest=%d newly=%d handled=%v err=%v", destB, newlyB, handledB, err)
	}
	t.Logf("acquireSubtree rootB run-level sharing: newlyB=%d vs newlyA=%d", newlyB, newlyA)
	if newlyB >= newlyA {
		t.Fatalf("expected rootB to reuse coalesced runs from rootA: newlyB=%d newlyA=%d", newlyB, newlyA)
	}

	// Verify exact leaf-ref sequence in both destA and destB.
	gotA := collectLeafRefsFromInternalRoot(t, dstPager, destA)
	if len(gotA) != len(leaves) {
		t.Fatalf("destA leaf count=%d want %d", len(gotA), len(leaves))
	}
	for i := range leaves {
		if gotA[i].ref != leaves[i].ref {
			t.Fatalf("destA leaf[%d] ref=%+v want %+v", i, gotA[i].ref, leaves[i].ref)
		}
	}
	gotB := collectLeafRefsFromInternalRoot(t, dstPager, destB)
	if len(gotB) != len(leaves) {
		t.Fatalf("destB leaf count=%d want %d", len(gotB), len(leaves))
	}
	for i := range leaves {
		wantRef := leaves[i].ref
		if i == 0 {
			wantRef = leavesB0[0].ref
		}
		if gotB[i].ref != wantRef {
			t.Fatalf("destB leaf[%d] ref=%+v want %+v", i, gotB[i].ref, wantRef)
		}
	}

	// Release both roots and verify zero leaks / double-frees.
	if _, err := shared.releaseDest(destA); err != nil {
		t.Fatalf("releaseDest(destA): %v", err)
	}
	if _, err := shared.releaseDest(destB); err != nil {
		t.Fatalf("releaseDest(destB): %v", err)
	}
	if len(alloc.live) != 0 || alloc.doubleFrees != 0 {
		t.Fatalf("allocator mismatch after release: live=%d doubleFrees=%d", len(alloc.live), alloc.doubleFrees)
	}

	// Re-acquire rootA after all cached run entries became dead to verify stale
	// coalescedRuns entries are pruned cleanly and never dereferenced.
	destA2, newlyA2, handledA2, err := shared.acquireSubtree(srcPager, rootA, dstPager, buildOpts, nil)
	if err != nil || !handledA2 || destA2 == 0 || newlyA2 == 0 {
		t.Fatalf("re-acquire rootA after full release: dest=%d newly=%d handled=%v err=%v", destA2, newlyA2, handledA2, err)
	}
	if _, err := shared.releaseDest(destA2); err != nil {
		t.Fatalf("releaseDest(destA2): %v", err)
	}
	if len(alloc.live) != 0 || alloc.doubleFrees != 0 {
		t.Fatalf("allocator mismatch after re-acquire release: live=%d doubleFrees=%d", len(alloc.live), alloc.doubleFrees)
	}
}

func TestVacuumReconcileCollectionBasisDistinctRootsCollapseToSameDest(t *testing.T) {
	srcPager, err := pager.Open(filepath.Join(t.TempDir(), "src.db"), 64<<10)
	if err != nil {
		t.Fatalf("pager.Open src: %v", err)
	}
	defer func() { _ = srcPager.Close() }()
	if _, err := srcPager.Alloc(2); err != nil {
		t.Fatal(err)
	}

	opts := node.BuilderOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  true,
	}
	// Build two distinct source roots (root1 and root2) that point to the exact
	// same 2 sparse height-1 children so coalescing collapses both roots to the
	// same cached destination page.
	allocSrc := func() uint64 {
		pid, allocErr := srcPager.Alloc(1)
		if allocErr != nil {
			t.Fatal(allocErr)
		}
		return pid
	}
	leaves := make([]internalRewriteEntry, 4)
	for i := range leaves {
		leaves[i] = internalRewriteEntry{
			key: makeInternalRepackKey(i),
			ref: page.LeafLogChildRef(page.LeafLogPtr{FileID: 5, Offset: uint64(i+1) * 4096}),
		}
	}
	h1A := allocSrc()
	bufA, err := srcPager.GetForWrite(h1A)
	if err != nil {
		t.Fatal(err)
	}
	bA := node.NewBuilderWithOptions(bufA, page.PageTypeInternal, opts)
	bA.SetPageID(h1A)
	if err := bA.AddInternalChildRef(nil, leaves[0].ref); err != nil {
		t.Fatal(err)
	}
	if err := bA.AddInternalChildRef(leaves[1].key, leaves[1].ref); err != nil {
		t.Fatal(err)
	}
	bA.Finish()

	h1B := allocSrc()
	bufB, err := srcPager.GetForWrite(h1B)
	if err != nil {
		t.Fatal(err)
	}
	bB := node.NewBuilderWithOptions(bufB, page.PageTypeInternal, opts)
	bB.SetPageID(h1B)
	if err := bB.AddInternalChildRef(nil, leaves[2].ref); err != nil {
		t.Fatal(err)
	}
	if err := bB.AddInternalChildRef(leaves[3].key, leaves[3].ref); err != nil {
		t.Fatal(err)
	}
	bB.Finish()

	makeRoot := func() uint64 {
		rid := allocSrc()
		buf, err := srcPager.GetForWrite(rid)
		if err != nil {
			t.Fatal(err)
		}
		b := node.NewBuilderWithOptions(buf, page.PageTypeInternal, opts)
		b.SetPageID(rid)
		if err := b.AddInternalChildRef(nil, page.PageChildRef(h1A)); err != nil {
			t.Fatal(err)
		}
		if err := b.AddInternalChildRef(leaves[2].key, page.PageChildRef(h1B)); err != nil {
			t.Fatal(err)
		}
		b.Finish()
		return rid
	}
	root1 := makeRoot()
	root2 := makeRoot()
	if root1 == root2 {
		t.Fatalf("expected distinct source root IDs")
	}

	dstPager, err := pager.Open(filepath.Join(t.TempDir(), "dst.db"), 64<<10)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dstPager.Close() }()
	if _, err := dstPager.Alloc(2); err != nil {
		t.Fatal(err)
	}
	alloc := newTrackingVacuumCollectionAlloc(dstPager)
	buildOpts := bulk.BuildOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  true,
	}
	shared := newVacuumSharedCollectionRoots(alloc, nil, buildOpts)
	clone := func(sourceRootID uint64) (uint64, []uint64, error) {
		destID, _, handled, err := shared.acquireSubtree(srcPager, sourceRootID, dstPager, buildOpts, nil)
		if err != nil || !handled {
			return 0, nil, fmt.Errorf("acquireSubtree(%d): handled=%v err=%v", sourceRootID, handled, err)
		}
		return destID, nil, nil
	}
	reclaim := func(destRootID uint64, _ []uint64) error {
		_, err := shared.releaseDest(destRootID)
		return err
	}

	// Step 1: Both distinct source roots appear in the same initial basis.
	tok1 := collectionToken{indexGenerationID: 1, commitSeq: 1}
	entries1 := []collectionEntry{
		{key: []byte(vacuumCollectionRootDescriptorPrefix + "a"), sourceRootIDs: []uint64{root1}},
		{key: []byte(vacuumCollectionRootDescriptorPrefix + "b"), sourceRootIDs: []uint64{root2}},
	}
	basis1, _, err := reconcileCollectionBasisEntries(nil, entries1, tok1, clone, reclaim)
	if err != nil {
		t.Fatalf("reconcile basis1: %v", err)
	}
	dest1 := basis1.sourceToDest[root1]
	dest2 := basis1.sourceToDest[root2]
	if dest1 == 0 || dest1 != dest2 {
		t.Fatalf("expected distinct roots (%d, %d) to collapse to same dest, got dest1=%d dest2=%d", root1, root2, dest1, dest2)
	}
	if gotRef := shared.refCount(dest1); gotRef != 1 {
		t.Fatalf("expected basis1 to hold exactly 1 DAG ref on collapsed dest %d, got %d", dest1, gotRef)
	}

	// Step 2: Reconcile to a new basis where root1 is dropped and a third
	// distinct root (root3) with the same children is added while dest1 is
	// already owned by basis1.
	root3 := makeRoot()
	tok2 := collectionToken{indexGenerationID: 1, commitSeq: 2}
	entries2 := []collectionEntry{
		{key: []byte(vacuumCollectionRootDescriptorPrefix + "c"), sourceRootIDs: []uint64{root3}},
	}
	basis2, _, err := reconcileCollectionBasisEntries(basis1, entries2, tok2, clone, reclaim)
	if err != nil {
		t.Fatalf("reconcile basis2: %v", err)
	}
	if basis2.sourceToDest[root3] != dest1 {
		t.Fatalf("expected root3 to collapse to dest %d, got %d", dest1, basis2.sourceToDest[root3])
	}
	if gotRef := shared.refCount(dest1); gotRef != 1 {
		t.Fatalf("expected basis2 to hold exactly 1 DAG ref on dest %d across transition, got %d", dest1, gotRef)
	}

	// Step 3: Retire all roots from the basis and verify zero leaked pages.
	tok3 := collectionToken{indexGenerationID: 1, commitSeq: 3}
	if _, _, err := reconcileCollectionBasisEntries(basis2, nil, tok3, clone, reclaim); err != nil {
		t.Fatalf("reconcile empty basis3: %v", err)
	}
	if len(alloc.live) != 0 || alloc.doubleFrees != 0 {
		t.Fatalf("allocator mismatch after basis retirement: live=%d doubleFrees=%d", len(alloc.live), alloc.doubleFrees)
	}
}

func collectInternalTreePageSet(t *testing.T, p *pager.Pager, rootID uint64) map[uint64]struct{} {
	t.Helper()
	seen := make(map[uint64]struct{})
	var walk func(uint64)
	walk = func(id uint64) {
		if id == 0 {
			return
		}
		if _, ok := seen[id]; ok {
			return
		}
		seen[id] = struct{}{}
		data, err := p.Get(id)
		if err != nil {
			t.Fatalf("pager.Get(%d): %v", id, err)
		}
		n := node.NewNode(data)
		if n.Type() != page.PageTypeInternal {
			return
		}
		for i := uint16(0); i < n.Count(); i++ {
			_, ref, err := n.GetInternalEntryRefView(i)
			if err != nil {
				t.Fatalf("GetInternalEntryRefView(%d, %d): %v", id, i, err)
			}
			if ref.Kind == page.ChildRefPage {
				walk(ref.Page)
			}
		}
	}
	walk(rootID)
	return seen
}

func TestVacuumIndexOnlineMatchesVacuumIndexOfflineDensityParity(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on windows")
	}

	descKey := []byte(vacuumCollectionRootDescriptorPrefix + "start_ns_desc")
	randKey := []byte(vacuumCollectionRootDescriptorPrefix + "random_48pct")

	const descEntries = 100000
	const randEntries = 120000

	buildParityDB := func(dir string) (beforeDescStats, beforeRandStats internalTreeEncodingStats, beforeIndexPages uint64, descExpected, randExpected map[int]int) {
		d, leafLog := openOuterLeafInternalRepackTestDB(t, dir, true, true)
		descExpected = make(map[int]int, descEntries)
		randExpected = make(map[int]int, randEntries)

		mtDesc, err := memtable.NewWithCapacityMode(8<<20, memtable.ModeBTree)
		if err != nil {
			t.Fatalf("memtable desc: %v", err)
		}
		for i := 0; i < descEntries; i++ {
			mtDesc.Set(makeInternalRepackKey(i), makeInternalRepackVal(i, 0))
			descExpected[i] = 0
		}
		mtDesc.Freeze()

		mtRand, err := memtable.NewWithCapacityMode(8<<20, memtable.ModeBTree)
		if err != nil {
			t.Fatalf("memtable rand: %v", err)
		}
		for i := 0; i < randEntries; i++ {
			mtRand.Set(makeInternalRepackKey(i), makeInternalRepackVal(i, 0))
			randExpected[i] = 0
		}
		mtRand.Freeze()

		_, initRoots, err := d.PublishOrderedRootGroupWithSystemBuilder([]OrderedRootPublishInput{
			{Iter: mtDesc.NewIterator(nil, nil), StoragePolicy: OrderedRootStorageValueLogLeaves},
			{Iter: mtRand.NewIterator(nil, nil), StoragePolicy: OrderedRootStorageValueLogLeaves},
		}, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
			mtSys, err := memtable.NewWithCapacityMode(4<<10, memtable.ModeBTree)
			if err != nil {
				return nil, err
			}
			mtSys.Set(descKey, encodeCollectionRootDescriptorRootID(rootIDs[0]))
			mtSys.Set(randKey, encodeCollectionRootDescriptorRootID(rootIDs[1]))
			mtSys.Freeze()
			return mtSys.NewIterator(nil, nil), nil
		})
		if err != nil {
			t.Fatalf("initial publish: %v", err)
		}

		// 1) Make start_ns_desc a sparse height-3+ tree with ~2 H1 children per
		// H2 parent and ~2 leaves per H1 page (reproducing the production
		// start_ns_desc topology where parent-local coalescing cannot merge
		// across H2 parents).
		idx := d.idx.Load()
		descLeaves := collectLeafRefsFromInternalRoot(t, idx.pager, initRoots[0])
		if len(descLeaves) < 500 {
			t.Fatalf("expected >= 500 real leaf-log pages for start_ns_desc, got %d", len(descLeaves))
		}
		opts := node.BuilderOptions{
			InternalPrefixCompression: true,
			InternalCompactChildRefs:  true,
		}
		sparseDescRoot, _ := buildSparseHeight3Tree(t, idx.pager, func() uint64 {
			pid, allocErr := idx.allocator.Alloc(0)
			if allocErr != nil {
				t.Fatalf("allocator.Alloc: %v", allocErr)
			}
			return pid
		}, descLeaves, 2, 2, opts)

		// 2) Make random_48pct ~48%-fill by deleting ~52% of keys in leaf-sized runs.
		mtRandDel, err := memtable.NewWithCapacityMode(8<<20, memtable.ModeBTree)
		if err != nil {
			t.Fatalf("memtable rand del: %v", err)
		}
		for i := 0; i < randEntries; i++ {
			if (i/40)%11 >= 5 {
				mtRandDel.Delete(makeInternalRepackKey(i))
				delete(randExpected, i)
			}
		}
		mtRandDel.Freeze()
		mtDescNoop, err := memtable.NewWithCapacityMode(4<<10, memtable.ModeBTree)
		if err != nil {
			t.Fatalf("memtable desc noop: %v", err)
		}
		mtDescNoop.Set(makeInternalRepackKey(0), makeInternalRepackVal(0, 0))
		mtDescNoop.Freeze()

		_, roots, err := d.PublishOrderedRootDeltaGroupWithSystemDeltaBuilder([]OrderedRootDeltaPublishInput{
			{BaseRoot: sparseDescRoot, Iter: mtDescNoop.NewIterator(nil, nil), StoragePolicy: OrderedRootStorageValueLogLeaves},
			{BaseRoot: initRoots[1], Iter: mtRandDel.NewIterator(nil, nil), StoragePolicy: OrderedRootStorageValueLogLeaves},
		}, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
			mtSys, err := memtable.NewWithCapacityMode(4<<10, memtable.ModeBTree)
			if err != nil {
				return nil, err
			}
			mtSys.Set(descKey, encodeCollectionRootDescriptorRootID(rootIDs[0]))
			mtSys.Set(randKey, encodeCollectionRootDescriptorRootID(rootIDs[1]))
			mtSys.Freeze()
			return mtSys.NewIterator(nil, nil), nil
		})
		if err != nil {
			t.Fatalf("publish sparse trees: %v", err)
		}
		if err := d.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint sparse trees: %v", err)
		}

		// Apply a 1-key delta so both durable slots hold distinct roots.
		mtDelta, err := memtable.NewWithCapacityMode(4<<10, memtable.ModeBTree)
		if err != nil {
			t.Fatalf("memtable delta: %v", err)
		}
		mtDelta.Set(makeInternalRepackKey(17), makeInternalRepackVal(17, 1))
		mtDelta.Freeze()
		descExpected[17] = 1
		_, roots, err = d.PublishOrderedRootDeltaGroupWithSystemDeltaBuilder([]OrderedRootDeltaPublishInput{
			{BaseRoot: roots[0], Iter: mtDelta.NewIterator(nil, nil), StoragePolicy: OrderedRootStorageValueLogLeaves},
		}, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
			return mustFrozenRawMemtable(t, string(descKey), encodeCollectionRootDescriptorRootID(rootIDs[0])).NewIterator(nil, nil), nil
		})
		if err != nil {
			t.Fatalf("delta publish: %v", err)
		}
		if err := d.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint delta: %v", err)
		}

		beforeDescStats = inspectInternalTreeEncodingStats(t, d.idx.Load().pager, roots[0])
		beforeRandRoot := readCollectionRootIDFromSystemRoot(t, d.idx.Load().pager, d.valueLogManager, d.state.Load().SystemRootPageID, randKey)
		beforeRandStats = inspectInternalTreeEncodingStats(t, d.idx.Load().pager, beforeRandRoot)
		beforeIndexPages = d.idx.Load().pager.PageCount()

		if err := d.Close(); err != nil {
			t.Fatalf("Close base: %v", err)
		}
		if err := leafLog.Close(); err != nil {
			t.Fatalf("leafLog.Close base: %v", err)
		}
		return beforeDescStats, beforeRandStats, beforeIndexPages, descExpected, randExpected
	}

	offlineDir := filepath.Join(t.TempDir(), "offline")
	onlineDir := filepath.Join(t.TempDir(), "online")
	beforeDescStats, beforeRandStats, beforeIndexPages, descExpected, randExpected := buildParityDB(offlineDir)
	_, _, _, _, _ = buildParityDB(onlineDir)
	t.Logf("baseline: desc=%+v (h1Fill=%.1f%%) rand=%+v (h1Fill=%.1f%%) indexPages=%d",
		beforeDescStats, beforeDescStats.height1AvgFillPct(),
		beforeRandStats, beforeRandStats.height1AvgFillPct(),
		beforeIndexPages)

	// Run VacuumIndexOffline on offlineDir.
	offlineOpts := Options{
		Dir:                            offlineDir,
		ChunkSize:                      64 << 10,
		Durability:                     DurabilityWALOffRelaxed,
		DisableBackgroundPrune:         true,
		IndexOuterLeavesInValueLog:     true,
		LeafPrefixCompression:          false,
		IndexColumnarLeaves:            false,
		IndexPackedValuePtr:            true,
		IndexInternalPrefixCompression: true,
		IndexInternalCompactChildRefs:  true,
	}
	if err := VacuumIndexOffline(offlineOpts); err != nil {
		t.Fatalf("VacuumIndexOffline: %v", err)
	}
	offDB, offLeafLog := openOuterLeafInternalRepackTestDB(t, offlineDir, true, true)
	offPager := offDB.idx.Load().pager
	offIndexPages := offPager.PageCount()
	offDescRoot := readCollectionRootIDFromSystemRoot(t, offPager, offDB.valueLogManager, offDB.state.Load().SystemRootPageID, descKey)
	offRandRoot := readCollectionRootIDFromSystemRoot(t, offPager, offDB.valueLogManager, offDB.state.Load().SystemRootPageID, randKey)
	offDescStats := inspectInternalTreeEncodingStats(t, offPager, offDescRoot)
	offRandStats := inspectInternalTreeEncodingStats(t, offPager, offRandRoot)
	verifyInternalRepackCollection(t, offPager, offDB.valueLogManager, offDescRoot, descExpected)
	verifyInternalRepackCollection(t, offPager, offDB.valueLogManager, offRandRoot, randExpected)
	_ = offDB.Close()
	_ = offLeafLog.Close()

	// Run VacuumIndexOnline on onlineDir.
	onDB, onLeafLog := openOuterLeafInternalRepackTestDB(t, onlineDir, true, true)
	vacStats, err := onDB.VacuumIndexOnlineWithStats(context.Background())
	if err != nil {
		_ = onDB.Close()
		_ = onLeafLog.Close()
		t.Fatalf("VacuumIndexOnlineWithStats: %v", err)
	}
	onPager := onDB.idx.Load().pager
	onIndexPages := onPager.PageCount()
	onDescRoot := readCollectionRootIDFromSystemRoot(t, onPager, onDB.valueLogManager, onDB.state.Load().SystemRootPageID, descKey)
	onRandRoot := readCollectionRootIDFromSystemRoot(t, onPager, onDB.valueLogManager, onDB.state.Load().SystemRootPageID, randKey)
	onDescStats := inspectInternalTreeEncodingStats(t, onPager, onDescRoot)
	onRandStats := inspectInternalTreeEncodingStats(t, onPager, onRandRoot)
	verifyInternalRepackCollection(t, onPager, onDB.valueLogManager, onDescRoot, descExpected)
	verifyInternalRepackCollection(t, onPager, onDB.valueLogManager, onRandRoot, randExpected)
	_ = onDB.Close()
	_ = onLeafLog.Close()

	t.Logf("OFFLINE: indexPages=%d desc=%+v (h1Fill=%.1f%%) rand=%+v (h1Fill=%.1f%%)",
		offIndexPages, offDescStats, offDescStats.height1AvgFillPct(), offRandStats, offRandStats.height1AvgFillPct())
	t.Logf("ONLINE : indexPages=%d (replacement=%d olderRebuilt=%d) desc=%+v (h1Fill=%.1f%%) rand=%+v (h1Fill=%.1f%%)",
		onIndexPages, vacStats.ReplacementPagerPages, vacStats.OlderRootRebuiltPages,
		onDescStats, onDescStats.height1AvgFillPct(), onRandStats, onRandStats.height1AvgFillPct())

	// Assert >= 10x H>=2 reduction on start_ns_desc.
	if onDescStats.heightGe2Pages*10 > beforeDescStats.heightGe2Pages {
		t.Fatalf("expected >= 10x height>=2 reduction on start_ns_desc: before=%d after=%d",
			beforeDescStats.heightGe2Pages, onDescStats.heightGe2Pages)
	}
	// Assert >= 90% H1 fill on BOTH collections.
	if onDescStats.height1AvgFillPct() < 90.0 {
		t.Fatalf("expected >= 90%% H1 fill on start_ns_desc, got %.1f%% (%+v)", onDescStats.height1AvgFillPct(), onDescStats)
	}
	if onRandStats.height1AvgFillPct() < 90.0 {
		t.Fatalf("expected >= 90%% H1 fill on random_48pct, got %.1f%% (%+v)", onRandStats.height1AvgFillPct(), onRandStats)
	}
	// Assert total index.db page count within <= 5% of VacuumIndexOffline.
	if onIndexPages*100 > offIndexPages*105 {
		t.Fatalf("expected VacuumIndexOnline index.db pages (%d) within <= 5%% of VacuumIndexOffline (%d)",
			onIndexPages, offIndexPages)
	}
	// Assert each collection root matches offline page count within <= 5%.
	if onDescStats.totalPages*100 > offDescStats.totalPages*105 {
		t.Fatalf("expected online desc pages (%d) within <= 5%% of offline (%d)", onDescStats.totalPages, offDescStats.totalPages)
	}
	if onRandStats.totalPages*100 > offRandStats.totalPages*105 {
		t.Fatalf("expected online rand pages (%d) within <= 5%% of offline (%d)", onRandStats.totalPages, offRandStats.totalPages)
	}
}

func TestVacuumIndexOnlineStreamedRebuildCOWDeltaSharingAndFencedCutover(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on windows")
	}

	dir := t.TempDir()
	d, leafLog := openOuterLeafInternalRepackTestDB(t, dir, true, true)
	closed := false
	defer func() {
		if !closed {
			_ = d.Close()
			_ = leafLog.Close()
		}
	}()

	const totalEntries = 80000
	descKey := []byte(vacuumCollectionRootDescriptorPrefix + "streamed_cow_spans")
	expected := make(map[int]int, totalEntries)

	mt, err := memtable.NewWithCapacityMode(8<<20, memtable.ModeBTree)
	if err != nil {
		t.Fatalf("memtable: %v", err)
	}
	for i := 0; i < totalEntries; i++ {
		mt.Set(makeInternalRepackKey(i), makeInternalRepackVal(i, 0))
		expected[i] = 0
	}
	mt.Freeze()

	_, initRoots, err := d.PublishOrderedRootGroupWithSystemBuilder([]OrderedRootPublishInput{{
		Iter:          mt.NewIterator(nil, nil),
		StoragePolicy: OrderedRootStorageValueLogLeaves,
	}}, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
		return mustFrozenRawMemtable(t, string(descKey), encodeCollectionRootDescriptorRootID(rootIDs[0])).NewIterator(nil, nil), nil
	})
	if err != nil {
		t.Fatalf("initial publish: %v", err)
	}

	// Build a sparse height-3 tree over the real leaves so VacuumIndexOnline
	// genuinely stream-rebuilds it from scratch on the initial pass AND then
	// COW-patches it on every hot mutation + Slot B.
	idx := d.idx.Load()
	leaves := collectLeafRefsFromInternalRoot(t, idx.pager, initRoots[0])
	opts := node.BuilderOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  true,
	}
	sparseRoot, _ := buildSparseHeight3Tree(t, idx.pager, func() uint64 {
		pid, allocErr := idx.allocator.Alloc(0)
		if allocErr != nil {
			t.Fatalf("allocator.Alloc: %v", allocErr)
		}
		return pid
	}, leaves, 3, 3, opts)

	applyMut := func(curRoot uint64, keyIdx, ver int) uint64 {
		mtMut, err := memtable.NewWithCapacityMode(4<<10, memtable.ModeBTree)
		if err != nil {
			t.Fatalf("memtable mut: %v", err)
		}
		mtMut.Set(makeInternalRepackKey(keyIdx), makeInternalRepackVal(keyIdx, ver))
		mtMut.Freeze()
		_, nextRoots, err := d.PublishOrderedRootDeltaGroupWithSystemDeltaBuilder([]OrderedRootDeltaPublishInput{{
			BaseRoot:      curRoot,
			Iter:          mtMut.NewIterator(nil, nil),
			StoragePolicy: OrderedRootStorageValueLogLeaves,
		}}, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
			return mustFrozenRawMemtable(t, string(descKey), encodeCollectionRootDescriptorRootID(rootIDs[0])).NewIterator(nil, nil), nil
		})
		if err != nil {
			t.Fatalf("mut publish: %v", err)
		}
		return nextRoots[0]
	}

	rootID := applyMut(sparseRoot, 0, 0)
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint initial: %v", err)
	}
	prevExpected := make(map[int]int, len(expected))
	for k, v := range expected {
		prevExpected[k] = v
	}

	mutVer := 1
	expected[1] = mutVer
	rootID = applyMut(rootID, 1, mutVer)
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint diverged: %v", err)
	}

	// Tight fenced cutover budget strictly smaller than the dense tree's page
	// count (~50+ pages) so fenced cutover can ONLY succeed via O(delta) COW
	// patching and O(delta) estimation.
	d.vacuumFencedCutoverMaxPagesOverride = 30
	defer func() { d.vacuumFencedCutoverMaxPagesOverride = 0 }()

	curMutRoot := rootID
	d.vacuumBeforeCutoverHook = func(_ int) {
		prevExpected = make(map[int]int, len(expected))
		for k, v := range expected {
			prevExpected[k] = v
		}
		mutVer++
		keyIdx := (mutVer * 997) % totalEntries
		expected[keyIdx] = mutVer
		curMutRoot = applyMut(curMutRoot, keyIdx, mutVer)
	}
	defer func() { d.vacuumBeforeCutoverHook = nil }()

	vacStats, err := d.VacuumIndexOnlineWithStats(context.Background())
	if err != nil {
		t.Fatalf("VacuumIndexOnlineWithStats: %v", err)
	}

	newPager := d.idx.Load().pager
	sel, err := selectDurableRootV1(newPager, newPager.PageCount(), nil, dependencyDirectoryStructureValidatorV2(newPager))
	if err != nil {
		t.Fatalf("selectDurableRootV1: %v", err)
	}
	activeRoot := readCollectionRootIDFromSystemRoot(t, newPager, d.valueLogManager, sel.SlotRecords[sel.Slot].SystemRootPageID, descKey)
	olderRoot := readCollectionRootIDFromSystemRoot(t, newPager, d.valueLogManager, sel.SlotRecords[sel.Slot^1].SystemRootPageID, descKey)
	activeStats := inspectInternalTreeEncodingStats(t, newPager, activeRoot)

	activePages := collectInternalTreePageSet(t, newPager, activeRoot)
	olderPages := collectInternalTreePageSet(t, newPager, olderRoot)
	sharedCount := 0
	for pid := range olderPages {
		if _, ok := activePages[pid]; ok {
			sharedCount++
		}
	}
	sharePct := 100.0 * float64(sharedCount) / float64(max(len(activePages), 1))
	t.Logf("streamed COW fenced cutover: fenced=%d aborts=%d olderRebuilt=%d activePages=%d olderPages=%d shared=%d (%.1f%%) h1Fill=%.1f%%",
		vacStats.FencedFinalCutovers, vacStats.ConcurrentMutationAborts, vacStats.OlderRootRebuiltPages,
		len(activePages), len(olderPages), sharedCount, sharePct, activeStats.height1AvgFillPct())

	if vacStats.FencedFinalCutovers != 1 {
		t.Fatalf("expected FencedFinalCutovers == 1, got %d (stats=%+v)", vacStats.FencedFinalCutovers, vacStats)
	}
	if vacStats.ConcurrentMutationAborts != 0 {
		t.Fatalf("expected ConcurrentMutationAborts == 0, got %d", vacStats.ConcurrentMutationAborts)
	}
	if sharePct < 95.0 {
		t.Fatalf("expected >= 95%% page sharing between active and older roots via COW patching, got %.1f%% (%d/%d)",
			sharePct, sharedCount, len(activePages))
	}
	verifyInternalRepackCollection(t, newPager, d.valueLogManager, activeRoot, expected)
	verifyInternalRepackCollection(t, newPager, d.valueLogManager, olderRoot, prevExpected)

	// Verify fallback-slot corruption recovery.
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := leafLog.Close(); err != nil {
		t.Fatalf("leafLog.Close: %v", err)
	}
	closed = true

	indexPath := filepath.Join(dir, indexFileName)
	origIndexBytes, err := os.ReadFile(indexPath)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", indexPath, err)
	}
	_, fallbackSeq := corruptActiveMetaSlotOnDisk(t, dir)
	fbDB, fbLeafLog := openOuterLeafInternalRepackTestDB(t, dir, true, true)
	if fbDB.state.Load().CommitSeq != fallbackSeq {
		_ = fbDB.Close()
		_ = fbLeafLog.Close()
		t.Fatalf("fallback commitSeq=%d want %d", fbDB.state.Load().CommitSeq, fallbackSeq)
	}
	fbRoot := readCollectionRootIDFromSystemRoot(t, fbDB.idx.Load().pager, fbDB.valueLogManager, fbDB.state.Load().SystemRootPageID, descKey)
	verifyInternalRepackCollection(t, fbDB.idx.Load().pager, fbDB.valueLogManager, fbRoot, prevExpected)
	_ = fbDB.Close()
	_ = fbLeafLog.Close()
	if err := os.WriteFile(indexPath, origIndexBytes, 0o644); err != nil {
		t.Fatalf("restore %s: %v", indexPath, err)
	}

	// Reopen, mutate, checkpoint (retiring old fallback slot), and verify 0 leaked pages.
	reDB, reLeafLog := openOuterLeafInternalRepackTestDB(t, dir, true, true)
	reRoot := readCollectionRootIDFromSystemRoot(t, reDB.idx.Load().pager, reDB.valueLogManager, reDB.state.Load().SystemRootPageID, descKey)
	mtPost, err := memtable.NewWithCapacityMode(4<<10, memtable.ModeBTree)
	if err != nil {
		t.Fatalf("memtable post: %v", err)
	}
	mutVer++
	mtPost.Set(makeInternalRepackKey(555), makeInternalRepackVal(555, mutVer))
	mtPost.Freeze()
	expected[555] = mutVer
	_, postRoots, err := reDB.PublishOrderedRootDeltaGroupWithSystemDeltaBuilder([]OrderedRootDeltaPublishInput{{
		BaseRoot:      reRoot,
		Iter:          mtPost.NewIterator(nil, nil),
		StoragePolicy: OrderedRootStorageValueLogLeaves,
	}}, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
		return mustFrozenRawMemtable(t, string(descKey), encodeCollectionRootDescriptorRootID(rootIDs[0])).NewIterator(nil, nil), nil
	})
	if err != nil {
		t.Fatalf("post-vacuum publish: %v", err)
	}
	if err := reDB.Checkpoint(); err != nil {
		t.Fatalf("post-vacuum Checkpoint: %v", err)
	}
	verifyInternalRepackCollection(t, reDB.idx.Load().pager, reDB.valueLogManager, postRoots[0], expected)

	rePager := reDB.idx.Load().pager
	reSel, err := selectDurableRootV1(rePager, rePager.PageCount(), nil, dependencyDirectoryStructureValidatorV2(rePager))
	if err != nil {
		t.Fatalf("selectDurableRootV1 leak check: %v", err)
	}
	var liveCollectionRoots []uint64
	for slot := 0; slot < 2; slot++ {
		sysRoot := reSel.SlotRecords[slot].SystemRootPageID
		if sysRoot == 0 {
			continue
		}
		entries, err := vacuumCollectCollectionEntriesFromRoot(context.Background(), rePager, reDB.valueLogManager, sysRoot)
		if err != nil {
			t.Fatalf("collect slot %d roots: %v", slot, err)
		}
		for _, entry := range entries {
			liveCollectionRoots = append(liveCollectionRoots, entry.sourceRootIDs...)
		}
	}
	_ = reDB.Close()
	_ = reLeafLog.Close()

	if leaked := countUnaccountedIndexPagesWithExtraRootsForTest(t, indexPath, liveCollectionRoots); leaked != 0 {
		t.Fatalf("unaccounted (leaked) pages after streamed COW cutover vacuum = %d, want 0", leaked)
	}
}

func TestVacuumIndexOnlineStreamedRebuildLargeDiffFallbackZeroLeaks(t *testing.T) {
	srcPager, err := pager.Open(filepath.Join(t.TempDir(), "src.db"), 64<<10)
	if err != nil {
		t.Fatalf("pager.Open src: %v", err)
	}
	defer func() { _ = srcPager.Close() }()
	if _, err := srcPager.Alloc(2); err != nil {
		t.Fatal(err)
	}

	opts := node.BuilderOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  true,
	}
	const numLeaves = 3000
	leavesA := make([]internalRewriteEntry, numLeaves)
	leavesB := make([]internalRewriteEntry, numLeaves)
	for i := 0; i < numLeaves; i++ {
		k := makeInternalRepackKey(i)
		leavesA[i] = internalRewriteEntry{
			key: k,
			ref: page.LeafLogChildRef(page.LeafLogPtr{FileID: 1, Offset: uint64(i+1) * 4096}),
		}
		// Diverge massively from rootA: replace every leaf pointer.
		leavesB[i] = internalRewriteEntry{
			key: k,
			ref: page.LeafLogChildRef(page.LeafLogPtr{FileID: 2, Offset: uint64(i+1) * 4096}),
		}
	}
	allocSrc := func() uint64 {
		pid, allocErr := srcPager.Alloc(1)
		if allocErr != nil {
			t.Fatal(allocErr)
		}
		return pid
	}
	rootA, _ := buildSparseHeight3Tree(t, srcPager, allocSrc, leavesA, 10, 10, opts)
	rootB, _ := buildSparseHeight3Tree(t, srcPager, allocSrc, leavesB, 10, 10, opts)

	dstPager, err := pager.Open(filepath.Join(t.TempDir(), "dst.db"), 64<<10)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dstPager.Close() }()
	if _, err := dstPager.Alloc(2); err != nil {
		t.Fatal(err)
	}
	alloc := newTrackingVacuumCollectionAlloc(dstPager)
	buildOpts := bulk.BuildOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  true,
	}
	shared := newVacuumSharedCollectionRoots(alloc, nil, buildOpts)
	colKey := vacuumStreamedCollectionKey{
		sourcePager:   srcPager,
		descriptorKey: vacuumCollectionRootDescriptorPrefix + "large_diff",
		rootIndex:     0,
	}

	destA, newlyA, handledA, err := shared.acquireStreamedOrPatch(srcPager, colKey, rootA, dstPager, buildOpts, nil, true)
	if err != nil || !handledA || destA == 0 || newlyA == 0 {
		t.Fatalf("acquireStreamedOrPatch rootA: dest=%d newly=%d handled=%v err=%v", destA, newlyA, handledA, err)
	}
	// rootB diverges across 300+ source pages (> diffPageBudget), triggering
	// clean fallback to full streaming rebuild.
	destB, newlyB, handledB, err := shared.acquireStreamedOrPatch(srcPager, colKey, rootB, dstPager, buildOpts, nil, false)
	if err != nil || !handledB || destB == 0 || newlyB == 0 {
		t.Fatalf("acquireStreamedOrPatch rootB (large diff fallback): dest=%d newly=%d handled=%v err=%v", destB, newlyB, handledB, err)
	}
	t.Logf("large-diff fallback: newlyA=%d newlyB=%d", newlyA, newlyB)

	gotA := collectLeafRefsFromInternalRoot(t, dstPager, destA)
	if len(gotA) != len(leavesA) {
		t.Fatalf("destA leaf count=%d want %d", len(gotA), len(leavesA))
	}
	for i := range leavesA {
		if gotA[i].ref != leavesA[i].ref {
			t.Fatalf("destA leaf[%d] mismatch", i)
		}
	}
	gotB := collectLeafRefsFromInternalRoot(t, dstPager, destB)
	if len(gotB) != len(leavesB) {
		t.Fatalf("destB leaf count=%d want %d", len(gotB), len(leavesB))
	}
	for i := range leavesB {
		if gotB[i].ref != leavesB[i].ref {
			t.Fatalf("destB leaf[%d] mismatch", i)
		}
	}

	if _, err := shared.releaseDest(destA); err != nil {
		t.Fatalf("releaseDest(destA): %v", err)
	}
	if _, err := shared.releaseDest(destB); err != nil {
		t.Fatalf("releaseDest(destB): %v", err)
	}
	if len(alloc.live) != 0 || alloc.doubleFrees != 0 {
		t.Fatalf("allocator mismatch after large-diff fallback release: live=%d doubleFrees=%d", len(alloc.live), alloc.doubleFrees)
	}
}

func TestVacuumStreamedAnchorAdvanceInvalidatesOldSourceMapping(t *testing.T) {
	srcPager, err := pager.Open(filepath.Join(t.TempDir(), "src.db"), 64<<10)
	if err != nil {
		t.Fatalf("pager.Open src: %v", err)
	}
	defer func() { _ = srcPager.Close() }()
	if _, err := srcPager.Alloc(2); err != nil {
		t.Fatal(err)
	}

	opts := node.BuilderOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  true,
	}
	writeSingleH1 := func(pid uint64, fileID uint32) {
		buf, err := srcPager.GetForWrite(pid)
		if err != nil {
			t.Fatalf("GetForWrite(%d): %v", pid, err)
		}
		clear(buf)
		b := node.NewBuilderWithOptions(buf, page.PageTypeInternal, opts)
		b.SetPageID(pid)
		for i := 0; i < 4; i++ {
			k := makeInternalRepackKey(i)
			if i == 0 {
				k = nil
			}
			if err := b.AddInternalChildRef(k, page.LeafLogChildRef(page.LeafLogPtr{FileID: fileID, Offset: uint64(i+1) * 4096})); err != nil {
				t.Fatalf("add entry %d: %v", i, err)
			}
		}
		b.Finish()
	}

	root1, err := srcPager.Alloc(1)
	if err != nil {
		t.Fatal(err)
	}
	root2, err := srcPager.Alloc(1)
	if err != nil {
		t.Fatal(err)
	}
	writeSingleH1(root1, 1)
	writeSingleH1(root2, 1)

	dstPager, err := pager.Open(filepath.Join(t.TempDir(), "dst.db"), 64<<10)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dstPager.Close() }()
	if _, err := dstPager.Alloc(2); err != nil {
		t.Fatal(err)
	}
	alloc := newTrackingVacuumCollectionAlloc(dstPager)
	buildOpts := bulk.BuildOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  true,
	}
	shared := newVacuumSharedCollectionRoots(alloc, nil, buildOpts)
	colKey := vacuumStreamedCollectionKey{
		sourcePager:   srcPager,
		descriptorKey: vacuumCollectionRootDescriptorPrefix + "equiv_rekey",
		rootIndex:     0,
	}

	dest1, _, handled1, err := shared.acquireStreamedOrPatch(srcPager, colKey, root1, dstPager, buildOpts, nil, true)
	if err != nil || !handled1 || dest1 == 0 {
		t.Fatalf("acquire root1: dest=%d handled=%v err=%v", dest1, handled1, err)
	}
	// Advance anchor to equivalent root2 (same leaf-refs, different page ID).
	dest2, newly2, handled2, err := shared.acquireStreamedOrPatch(srcPager, colKey, root2, dstPager, buildOpts, nil, true)
	if err != nil || !handled2 || dest2 != dest1 || newly2 != 0 {
		t.Fatalf("acquire equivalent root2: dest=%d want %d newly=%d handled=%v err=%v", dest2, dest1, newly2, handled2, err)
	}
	// Release redundant basis ref (simulating reconcileCollectionBasisEntries).
	if _, err := shared.releaseDest(dest2); err != nil {
		t.Fatalf("release redundant ref: %v", err)
	}
	// Old source root1 must no longer be cached in dagBySource.
	if _, staleHit := shared.lookupDest(srcPager, root1); staleHit {
		t.Fatalf("stale dagBySource mapping survived anchor advance for root1=%d", root1)
	}

	// Simulate page-ID reuse of root1 with completely different contents (FileID=9).
	writeSingleH1(root1, 9)
	destRecycled, _, handledRec, err := shared.acquireStreamedOrPatch(srcPager, colKey, root1, dstPager, buildOpts, nil, false)
	if err != nil || !handledRec || destRecycled == 0 {
		t.Fatalf("acquire recycled root1: dest=%d handled=%v err=%v", destRecycled, handledRec, err)
	}
	if destRecycled == dest1 {
		t.Fatalf("recycled root1 erroneously returned stale dest1=%d", dest1)
	}
	gotRecycled := collectLeafRefsFromInternalRoot(t, dstPager, destRecycled)
	wantRecycled0 := page.LeafLogChildRef(page.LeafLogPtr{FileID: 9, Offset: 4096})
	if len(gotRecycled) != 4 || gotRecycled[0].ref != wantRecycled0 {
		t.Fatalf("expected recycled root1 contents FileID=9, got %+v", gotRecycled)
	}

	if _, err := shared.releaseDest(dest1); err != nil {
		t.Fatalf("release dest1: %v", err)
	}
	if _, err := shared.releaseDest(destRecycled); err != nil {
		t.Fatalf("release destRecycled: %v", err)
	}
	if len(alloc.live) != 0 || alloc.doubleFrees != 0 {
		t.Fatalf("allocator mismatch: live=%d doubleFrees=%d", len(alloc.live), alloc.doubleFrees)
	}
}

func TestVacuumStreamedEstimateDoesNotUnderestimateGrowingSmallAnchor(t *testing.T) {
	srcPager, err := pager.Open(filepath.Join(t.TempDir(), "src.db"), 64<<10)
	if err != nil {
		t.Fatalf("pager.Open src: %v", err)
	}
	defer func() { _ = srcPager.Close() }()
	if _, err := srcPager.Alloc(2); err != nil {
		t.Fatal(err)
	}

	opts := node.BuilderOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  true,
	}
	allocSrc := func() uint64 {
		pid, allocErr := srcPager.Alloc(1)
		if allocErr != nil {
			t.Fatal(allocErr)
		}
		return pid
	}

	// 1-page anchor with 2 leaves.
	rootSmall := allocSrc()
	buf, err := srcPager.GetForWrite(rootSmall)
	if err != nil {
		t.Fatal(err)
	}
	b := node.NewBuilderWithOptions(buf, page.PageTypeInternal, opts)
	b.SetPageID(rootSmall)
	if err := b.AddInternalChildRef(nil, page.LeafLogChildRef(page.LeafLogPtr{FileID: 1, Offset: 4096})); err != nil {
		t.Fatal(err)
	}
	if err := b.AddInternalChildRef(makeInternalRepackKey(1), page.LeafLogChildRef(page.LeafLogPtr{FileID: 1, Offset: 8192})); err != nil {
		t.Fatal(err)
	}
	b.Finish()

	// Grown successor with 300 leaves across 30+ source pages.
	grownLeaves := make([]internalRewriteEntry, 300)
	for i := range grownLeaves {
		grownLeaves[i] = internalRewriteEntry{
			key: makeInternalRepackKey(i),
			ref: page.LeafLogChildRef(page.LeafLogPtr{FileID: 2, Offset: uint64(i+1) * 4096}),
		}
	}
	rootGrown, _ := buildSparseHeight3Tree(t, srcPager, allocSrc, grownLeaves, 10, 10, opts)

	dstPager, err := pager.Open(filepath.Join(t.TempDir(), "dst.db"), 64<<10)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dstPager.Close() }()
	if _, err := dstPager.Alloc(2); err != nil {
		t.Fatal(err)
	}
	alloc := newTrackingVacuumCollectionAlloc(dstPager)
	buildOpts := bulk.BuildOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  true,
	}
	shared := newVacuumSharedCollectionRoots(alloc, nil, buildOpts)
	colKey := vacuumStreamedCollectionKey{
		sourcePager:   srcPager,
		descriptorKey: vacuumCollectionRootDescriptorPrefix + "growing_small",
		rootIndex:     0,
	}

	destSmall, newlySmall, handled, err := shared.acquireStreamedOrPatch(srcPager, colKey, rootSmall, dstPager, buildOpts, nil, true)
	if err != nil || !handled || newlySmall != 1 {
		t.Fatalf("acquire rootSmall: dest=%d newly=%d handled=%v err=%v", destSmall, newlySmall, handled, err)
	}

	const tightLimit = uint64(10)
	estNew, estRetired, _, canPatch, err := shared.estimateStreamedPatchCost(srcPager, colKey, rootGrown, tightLimit)
	if err != nil {
		t.Fatalf("estimateStreamedPatchCost: %v", err)
	}
	if canPatch && estNew <= tightLimit {
		t.Fatalf("expected growing small anchor estimate to exceed tightLimit=%d (or reject patch), got estNew=%d estRetired=%d",
			tightLimit, estNew, estRetired)
	}
	if _, err := shared.releaseDest(destSmall); err != nil {
		t.Fatalf("release destSmall: %v", err)
	}
	if len(alloc.live) != 0 || alloc.doubleFrees != 0 {
		t.Fatalf("allocator mismatch: live=%d doubleFrees=%d", len(alloc.live), alloc.doubleFrees)
	}
}

func TestVacuumStreamedRebuildDetectsNonLeftmostCycle(t *testing.T) {
	srcPager, err := pager.Open(filepath.Join(t.TempDir(), "src.db"), 64<<10)
	if err != nil {
		t.Fatalf("pager.Open src: %v", err)
	}
	defer func() { _ = srcPager.Close() }()
	if _, err := srcPager.Alloc(2); err != nil {
		t.Fatal(err)
	}

	// Build a malformed tree: valid leftmost leaf-log child (so
	// leftmostLeafIsLeafLog passes) and a second child pointing back to root.
	validLeafH1, err := srcPager.Alloc(1)
	if err != nil {
		t.Fatal(err)
	}
	bufLeaf, err := srcPager.GetForWrite(validLeafH1)
	if err != nil {
		t.Fatal(err)
	}
	bLeaf := node.NewBuilder(bufLeaf, page.PageTypeInternal)
	bLeaf.SetPageID(validLeafH1)
	if err := bLeaf.AddInternalChildRef(nil, page.LeafLogChildRef(page.LeafLogPtr{FileID: 1, Offset: 4096})); err != nil {
		t.Fatal(err)
	}
	bLeaf.Finish()

	cyclicRoot, err := srcPager.Alloc(1)
	if err != nil {
		t.Fatal(err)
	}
	bufRoot, err := srcPager.GetForWrite(cyclicRoot)
	if err != nil {
		t.Fatal(err)
	}
	bRoot := node.NewBuilder(bufRoot, page.PageTypeInternal)
	bRoot.SetPageID(cyclicRoot)
	if err := bRoot.AddInternalChildRef(nil, page.PageChildRef(validLeafH1)); err != nil {
		t.Fatal(err)
	}
	if err := bRoot.AddInternalChildRef(makeInternalRepackKey(10), page.PageChildRef(cyclicRoot)); err != nil {
		t.Fatal(err)
	}
	bRoot.Finish()

	for _, tc := range []struct {
		name      string
		buildOpts bulk.BuildOptions
	}{
		{name: "detectFlags_cycle", buildOpts: bulk.BuildOptions{InternalPrefixCompression: false, InternalCompactChildRefs: false}},
		{name: "walk_cycle", buildOpts: bulk.BuildOptions{InternalPrefixCompression: true, InternalCompactChildRefs: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dstPager, err := pager.Open(filepath.Join(t.TempDir(), "dst.db"), 64<<10)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = dstPager.Close() }()
			if _, err := dstPager.Alloc(2); err != nil {
				t.Fatal(err)
			}
			alloc := newTrackingVacuumCollectionAlloc(dstPager)
			shared := newVacuumSharedCollectionRoots(alloc, nil, tc.buildOpts)
			colKey := vacuumStreamedCollectionKey{
				sourcePager:   srcPager,
				descriptorKey: vacuumCollectionRootDescriptorPrefix + tc.name,
				rootIndex:     0,
			}
			_, _, _, err = shared.acquireStreamedOrPatch(srcPager, colKey, cyclicRoot, dstPager, tc.buildOpts, nil, true)
			if err == nil {
				t.Fatalf("expected cycle detection error, got nil")
			}
			if len(alloc.live) != 0 || alloc.doubleFrees != 0 {
				t.Fatalf("allocator mismatch after cycle error: live=%d doubleFrees=%d", len(alloc.live), alloc.doubleFrees)
			}
		})
	}
}

func TestVacuumStreamedAliasedDescriptorsPruneRecycledSourceMapping(t *testing.T) {
	srcPager, err := pager.Open(filepath.Join(t.TempDir(), "src.db"), 64<<10)
	if err != nil {
		t.Fatalf("pager.Open src: %v", err)
	}
	defer func() { _ = srcPager.Close() }()
	if _, err := srcPager.Alloc(2); err != nil {
		t.Fatal(err)
	}

	opts := node.BuilderOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  true,
	}
	writeSingleH1 := func(pid uint64, fileID uint32) {
		buf, err := srcPager.GetForWrite(pid)
		if err != nil {
			t.Fatalf("GetForWrite(%d): %v", pid, err)
		}
		clear(buf)
		b := node.NewBuilderWithOptions(buf, page.PageTypeInternal, opts)
		b.SetPageID(pid)
		for i := 0; i < 4; i++ {
			k := makeInternalRepackKey(i)
			if i == 0 {
				k = nil
			}
			if err := b.AddInternalChildRef(k, page.LeafLogChildRef(page.LeafLogPtr{FileID: fileID, Offset: uint64(i+1) * 4096})); err != nil {
				t.Fatalf("add entry %d: %v", i, err)
			}
		}
		b.Finish()
	}

	rootA, err := srcPager.Alloc(1)
	if err != nil {
		t.Fatal(err)
	}
	rootB, err := srcPager.Alloc(1)
	if err != nil {
		t.Fatal(err)
	}
	writeSingleH1(rootA, 1)
	writeSingleH1(rootB, 1)

	dstPager, err := pager.Open(filepath.Join(t.TempDir(), "dst.db"), 64<<10)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dstPager.Close() }()
	if _, err := dstPager.Alloc(2); err != nil {
		t.Fatal(err)
	}
	alloc := newTrackingVacuumCollectionAlloc(dstPager)
	buildOpts := bulk.BuildOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  true,
	}
	shared := newVacuumSharedCollectionRoots(alloc, nil, buildOpts)
	cloneWithKey := func(descriptorKey []byte, rootIndex int, sourceRootID uint64) (uint64, []uint64, error) {
		colKey := vacuumStreamedCollectionKey{
			sourcePager:   srcPager,
			descriptorKey: string(descriptorKey),
			rootIndex:     rootIndex,
		}
		destID, _, handled, err := shared.acquireStreamedOrPatch(srcPager, colKey, sourceRootID, dstPager, buildOpts, nil, true)
		if err != nil || !handled {
			return 0, nil, fmt.Errorf("acquireStreamedOrPatch(%d): handled=%v err=%v", sourceRootID, handled, err)
		}
		return destID, nil, nil
	}
	reclaim := func(destRootID uint64, _ []uint64) error {
		_, err := shared.releaseDest(destRootID)
		return err
	}

	keyX := []byte(vacuumCollectionRootDescriptorPrefix + "x")
	keyY := []byte(vacuumCollectionRootDescriptorPrefix + "y")

	// Step 1: Descriptors X and Y both reference rootA.
	b1, _, err := reconcileCollectionBasisEntriesWithKey(nil, []collectionEntry{
		{key: keyX, sourceRootIDs: []uint64{rootA}},
		{key: keyY, sourceRootIDs: []uint64{rootA}},
	}, collectionToken{indexGenerationID: 1, commitSeq: 1}, cloneWithKey, reclaim)
	if err != nil {
		t.Fatalf("reconcile b1: %v", err)
	}
	dest1 := b1.sourceToDest[rootA]

	// Step 2: X advances to equivalent rootB while Y retains rootA.
	b2, _, err := reconcileCollectionBasisEntriesWithKey(b1, []collectionEntry{
		{key: keyX, sourceRootIDs: []uint64{rootB}},
		{key: keyY, sourceRootIDs: []uint64{rootA}},
	}, collectionToken{indexGenerationID: 1, commitSeq: 2}, cloneWithKey, reclaim)
	if err != nil {
		t.Fatalf("reconcile b2: %v", err)
	}
	shared.pruneUnprotectedBasisMappings(srcPager, b1, b2)
	if b2.sourceToDest[rootB] != dest1 {
		t.Fatalf("expected equivalent rootB to reuse dest1=%d, got %d", dest1, b2.sourceToDest[rootB])
	}

	// Step 3: X disappears while Y still retains rootA (keeping dest1 alive!).
	// Pruning unprotected mappings must remove rootB from dagBySource and
	// remove X's anchor before b2's snapshot closes.
	b3, _, err := reconcileCollectionBasisEntriesWithKey(b2, []collectionEntry{
		{key: keyY, sourceRootIDs: []uint64{rootA}},
	}, collectionToken{indexGenerationID: 1, commitSeq: 3}, cloneWithKey, reclaim)
	if err != nil {
		t.Fatalf("reconcile b3: %v", err)
	}
	shared.pruneUnprotectedBasisMappings(srcPager, b2, b3)

	if _, staleHit := shared.lookupDest(srcPager, rootB); staleHit {
		t.Fatalf("stale dagBySource mapping survived for unprotected rootB=%d", rootB)
	}

	// Overwrite rootB with different contents (FileID=11) to simulate page-ID reuse.
	writeSingleH1(rootB, 11)
	colKeyX := vacuumStreamedCollectionKey{sourcePager: srcPager, descriptorKey: string(keyX), rootIndex: 0}
	destRecycled, _, handledRec, err := shared.acquireStreamedOrPatch(srcPager, colKeyX, rootB, dstPager, buildOpts, nil, false)
	if err != nil || !handledRec || destRecycled == 0 {
		t.Fatalf("acquire recycled rootB: dest=%d handled=%v err=%v", destRecycled, handledRec, err)
	}
	if destRecycled == dest1 {
		t.Fatalf("recycled rootB erroneously returned stale dest1=%d", dest1)
	}
	gotRecycled := collectLeafRefsFromInternalRoot(t, dstPager, destRecycled)
	wantRecycled0 := page.LeafLogChildRef(page.LeafLogPtr{FileID: 11, Offset: 4096})
	if len(gotRecycled) != 4 || gotRecycled[0].ref != wantRecycled0 {
		t.Fatalf("expected recycled rootB contents FileID=11, got %+v", gotRecycled)
	}

	if _, err := shared.releaseDest(destRecycled); err != nil {
		t.Fatalf("release destRecycled: %v", err)
	}
	if _, _, err := reconcileCollectionBasisEntriesWithKey(b3, nil, collectionToken{indexGenerationID: 1, commitSeq: 4}, cloneWithKey, reclaim); err != nil {
		t.Fatalf("retire b3: %v", err)
	}
	if len(alloc.live) != 0 || alloc.doubleFrees != 0 {
		t.Fatalf("allocator mismatch: live=%d doubleFrees=%d", len(alloc.live), alloc.doubleFrees)
	}
}

func TestVacuumStreamedEstimateAccountsForShrinkingWideSeparatorAnchor(t *testing.T) {
	srcPager, err := pager.Open(filepath.Join(t.TempDir(), "src.db"), 64<<10)
	if err != nil {
		t.Fatalf("pager.Open src: %v", err)
	}
	defer func() { _ = srcPager.Close() }()
	if _, err := srcPager.Alloc(2); err != nil {
		t.Fatal(err)
	}

	allocSrc := func() uint64 {
		pid, allocErr := srcPager.Alloc(1)
		if allocErr != nil {
			t.Fatal(allocErr)
		}
		return pid
	}

	// Build a 24-leaf tree with wide (~1800B) high-entropy separators so even
	// packed uncompressed pages hold only ~2 entries per page (>15 pages total).
	const numLeaves = 24
	leaves := make([]internalRewriteEntry, numLeaves)
	for i := 0; i < numLeaves; i++ {
		prefix := fmt.Sprintf("%04d-", i)
		k := append([]byte(prefix), bytes.Repeat([]byte{byte('a' + (i % 26))}, 1800)...)
		leaves[i] = internalRewriteEntry{
			key: k,
			ref: page.LeafLogChildRef(page.LeafLogPtr{FileID: 1, Offset: uint64(i+1) * 4096}),
		}
	}
	bWide, err := newVacuumInternalTreeBuilderWithOptions(srcPager, &pagerAllocator{p: srcPager}, false, false, false)
	if err != nil {
		t.Fatal(err)
	}
	for _, lf := range leaves {
		if err := bWide.append(lf.key, lf.ref); err != nil {
			t.Fatalf("bWide.append: %v", err)
		}
	}
	rootWide, err := bWide.finish()
	if err != nil {
		t.Fatalf("bWide.finish: %v", err)
	}

	// Shrink successor to only the first leaf reference (1 page, 23 deletes).
	rootShrunk := allocSrc()
	bufS, err := srcPager.GetForWrite(rootShrunk)
	if err != nil {
		t.Fatal(err)
	}
	bS := node.NewBuilder(bufS, page.PageTypeInternal)
	bS.SetPageID(rootShrunk)
	if err := bS.AddInternalChildRef(leaves[0].key, leaves[0].ref); err != nil {
		t.Fatal(err)
	}
	bS.Finish()

	dstPager, err := pager.Open(filepath.Join(t.TempDir(), "dst.db"), 64<<10)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dstPager.Close() }()
	if _, err := dstPager.Alloc(2); err != nil {
		t.Fatal(err)
	}
	alloc := newTrackingVacuumCollectionAlloc(dstPager)
	buildOpts := bulk.BuildOptions{}
	shared := newVacuumSharedCollectionRoots(alloc, nil, buildOpts)
	colKey := vacuumStreamedCollectionKey{
		sourcePager:   srcPager,
		descriptorKey: vacuumCollectionRootDescriptorPrefix + "shrinking_wide",
		rootIndex:     0,
	}

	destWide, newlyWide, handled, err := shared.acquireStreamedOrPatch(srcPager, colKey, rootWide, dstPager, buildOpts, nil, true)
	if err != nil || !handled || newlyWide < 12 {
		t.Fatalf("acquire rootWide: dest=%d newly=%d handled=%v err=%v", destWide, newlyWide, handled, err)
	}

	const tightLimit = uint64(10)
	estNew, estRetired, _, canPatch, err := shared.estimateStreamedPatchCost(srcPager, colKey, rootShrunk, tightLimit)
	if err != nil {
		t.Fatalf("estimateStreamedPatchCost: %v", err)
	}
	if canPatch && estNew+estRetired <= tightLimit {
		t.Fatalf("expected shrinking wide-separator anchor estimate (%d new + %d retired) to exceed tightLimit=%d (anchorPages=%d)",
			estNew, estRetired, tightLimit, newlyWide)
	}
	if canPatch && estRetired < newlyWide {
		t.Fatalf("expected estRetired (%d) >= anchorPages (%d) when shrinking to 1 leaf", estRetired, newlyWide)
	}

	if _, err := shared.releaseDest(destWide); err != nil {
		t.Fatalf("release destWide: %v", err)
	}
	if len(alloc.live) != 0 || alloc.doubleFrees != 0 {
		t.Fatalf("allocator mismatch: live=%d doubleFrees=%d", len(alloc.live), alloc.doubleFrees)
	}
}

func TestVacuumFencedEstimateDiffBudgetExhaustionFailsClosed(t *testing.T) {
	srcPager, err := pager.Open(filepath.Join(t.TempDir(), "src.db"), 64<<10)
	if err != nil {
		t.Fatalf("pager.Open src: %v", err)
	}
	defer func() { _ = srcPager.Close() }()
	if _, err := srcPager.Alloc(2); err != nil {
		t.Fatal(err)
	}

	opts := node.BuilderOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  true,
	}
	allocSrc := func() uint64 {
		pid, allocErr := srcPager.Alloc(1)
		if allocErr != nil {
			t.Fatal(allocErr)
		}
		return pid
	}

	// Build a large anchor tree (>100 pages) so shrinking to a 1-page older root
	// exhausts the estimator's limit-scaled diff cap (limit=10 -> cap=40).
	const numLeaves = 1200
	leaves := make([]internalRewriteEntry, numLeaves)
	for i := range leaves {
		leaves[i] = internalRewriteEntry{
			key: makeInternalRepackKey(i),
			ref: page.LeafLogChildRef(page.LeafLogPtr{FileID: 1, Offset: uint64(i+1) * 4096}),
		}
	}
	rootLarge, _ := buildSparseHeight3Tree(t, srcPager, allocSrc, leaves, 10, 10, opts)

	rootTiny := allocSrc()
	bufT, err := srcPager.GetForWrite(rootTiny)
	if err != nil {
		t.Fatal(err)
	}
	bT := node.NewBuilderWithOptions(bufT, page.PageTypeInternal, opts)
	bT.SetPageID(rootTiny)
	if err := bT.AddInternalChildRef(nil, leaves[0].ref); err != nil {
		t.Fatal(err)
	}
	bT.Finish()

	descKey := vacuumCollectionRootDescriptorPrefix + "exhaust_diff_cap"
	mtSys := mustFrozenRawMemtable(t, descKey, encodeCollectionRootDescriptorRootID(rootTiny))
	sysRoot, err := bulk.BuildWithOptions(mtSys.NewIterator(nil, nil), &pagerAllocator{p: srcPager}, srcPager, bulk.BuildOptions{})
	if err != nil {
		t.Fatalf("build sysRoot: %v", err)
	}

	dstPager, err := pager.Open(filepath.Join(t.TempDir(), "dst.db"), 64<<10)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dstPager.Close() }()
	if _, err := dstPager.Alloc(2); err != nil {
		t.Fatal(err)
	}
	alloc := newTrackingVacuumCollectionAlloc(dstPager)
	buildOpts := bulk.BuildOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  true,
	}
	shared := newVacuumSharedCollectionRoots(alloc, nil, buildOpts)
	colKey := vacuumStreamedCollectionKey{
		sourcePager:   srcPager,
		descriptorKey: descKey,
		rootIndex:     0,
	}
	destLarge, _, handled, err := shared.acquireStreamedOrPatch(srcPager, colKey, rootLarge, dstPager, buildOpts, nil, true)
	if err != nil || !handled {
		t.Fatalf("acquire rootLarge: handled=%v err=%v", handled, err)
	}

	// Estimator diff cap (40 pages) is exhausted before finishing diff(rootLarge, rootTiny).
	// Must fail closed (exceeded=true), NOT fall back to counting 1-page rootTiny.
	_, exceeded, err := vacuumEstimateFencedRootPages(context.Background(), srcPager, nil, 0, sysRoot, 10, shared)
	if err != nil {
		t.Fatalf("vacuumEstimateFencedRootPages: %v", err)
	}
	if !exceeded {
		t.Fatalf("expected diff-budget exhaustion to fail closed (exceeded=true) for limit=10")
	}

	if _, err := shared.releaseDest(destLarge); err != nil {
		t.Fatalf("release destLarge: %v", err)
	}
	if len(alloc.live) != 0 || alloc.doubleFrees != 0 {
		t.Fatalf("allocator mismatch: live=%d doubleFrees=%d", len(alloc.live), alloc.doubleFrees)
	}
}

func TestVacuumStreamedSecondAliasedDescriptorDivergesWithCOWSharing(t *testing.T) {
	srcPager, err := pager.Open(filepath.Join(t.TempDir(), "src.db"), 64<<10)
	if err != nil {
		t.Fatalf("pager.Open src: %v", err)
	}
	defer func() { _ = srcPager.Close() }()
	if _, err := srcPager.Alloc(2); err != nil {
		t.Fatal(err)
	}

	opts := node.BuilderOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  true,
	}
	allocSrc := func() uint64 {
		pid, allocErr := srcPager.Alloc(1)
		if allocErr != nil {
			t.Fatal(allocErr)
		}
		return pid
	}

	const numLeaves = 1500
	leaves := make([]internalRewriteEntry, numLeaves)
	for i := range leaves {
		leaves[i] = internalRewriteEntry{
			key: makeInternalRepackKey(i),
			ref: page.LeafLogChildRef(page.LeafLogPtr{FileID: 1, Offset: uint64(i+1) * 4096}),
		}
	}
	rootA, h2PagesA := buildSparseHeight3Tree(t, srcPager, allocSrc, leaves, 10, 10, opts)

	// Build rootB diverging from rootA by only 1 leaf in h2PagesA[0].
	leavesB0 := append([]internalRewriteEntry(nil), leaves[:100]...)
	leavesB0[0].ref = page.LeafLogChildRef(page.LeafLogPtr{FileID: 7, Offset: 8192})
	_, h2B0 := buildSparseHeight3Tree(t, srcPager, allocSrc, leavesB0, 10, 10, opts)
	h2PagesB := append([]internalRewriteEntry(nil), h2PagesA...)
	h2PagesB[0] = h2B0[0]
	rootB, err := wrapSplitInternalRoot(h2PagesB, opts, 0, func(_ uint64) (uint64, []byte, error) {
		pid := allocSrc()
		buf, werr := srcPager.GetForWrite(pid)
		return pid, buf, werr
	}, nil)
	if err != nil {
		t.Fatalf("wrapSplitInternalRoot rootB: %v", err)
	}

	dstPager, err := pager.Open(filepath.Join(t.TempDir(), "dst.db"), 64<<10)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dstPager.Close() }()
	if _, err := dstPager.Alloc(2); err != nil {
		t.Fatal(err)
	}
	alloc := newTrackingVacuumCollectionAlloc(dstPager)
	buildOpts := bulk.BuildOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  true,
	}
	shared := newVacuumSharedCollectionRoots(alloc, nil, buildOpts)
	cloneWithKey := func(descriptorKey []byte, rootIndex int, sourceRootID uint64) (uint64, []uint64, error) {
		colKey := vacuumStreamedCollectionKey{
			sourcePager:   srcPager,
			descriptorKey: string(descriptorKey),
			rootIndex:     rootIndex,
		}
		destID, _, handled, err := shared.acquireStreamedOrPatch(srcPager, colKey, sourceRootID, dstPager, buildOpts, nil, true)
		if err != nil || !handled {
			return 0, nil, fmt.Errorf("acquireStreamedOrPatch(%d): handled=%v err=%v", sourceRootID, handled, err)
		}
		return destID, nil, nil
	}
	reclaim := func(destRootID uint64, _ []uint64) error {
		_, err := shared.releaseDest(destRootID)
		return err
	}

	keyX := []byte(vacuumCollectionRootDescriptorPrefix + "alias_x")
	keyY := []byte(vacuumCollectionRootDescriptorPrefix + "alias_y")
	b1, _, err := reconcileCollectionBasisEntriesWithKey(nil, []collectionEntry{
		{key: keyX, sourceRootIDs: []uint64{rootA}},
		{key: keyY, sourceRootIDs: []uint64{rootA}},
	}, collectionToken{indexGenerationID: 1, commitSeq: 1}, cloneWithKey, reclaim)
	if err != nil {
		t.Fatalf("reconcile b1: %v", err)
	}
	shared.syncBasisStreamedAnchors(srcPager, b1)

	// Second alias Y must now have a live streamed anchor, so estimating and
	// acquiring rootB (1-leaf divergence inside h2PagesA[0]) is O(delta)
	// (~27 pages vs 166-page full tree), not a full rebuild.
	colKeyY := vacuumStreamedCollectionKey{sourcePager: srcPager, descriptorKey: string(keyY), rootIndex: 0}
	estNew, _, _, canPatch, err := shared.estimateStreamedPatchCost(srcPager, colKeyY, rootB, 40)
	if err != nil || !canPatch || estNew > 40 {
		t.Fatalf("expected second alias Y to have O(delta) patch estimate <= 40, got canPatch=%v estNew=%d err=%v", canPatch, estNew, err)
	}
	destB, newlyB, handledB, err := shared.acquireStreamedOrPatch(srcPager, colKeyY, rootB, dstPager, buildOpts, nil, false)
	if err != nil || !handledB || destB == 0 {
		t.Fatalf("acquire rootB for second alias Y: dest=%d newly=%d handled=%v err=%v", destB, newlyB, handledB, err)
	}
	if newlyB > 6 {
		t.Fatalf("expected O(delta) COW patch allocations <= 6 for second alias Y, got %d", newlyB)
	}

	if _, err := shared.releaseDest(destB); err != nil {
		t.Fatalf("release destB: %v", err)
	}
	if _, _, err := reconcileCollectionBasisEntriesWithKey(b1, nil, collectionToken{indexGenerationID: 1, commitSeq: 2}, cloneWithKey, reclaim); err != nil {
		t.Fatalf("retire b1: %v", err)
	}
	if len(alloc.live) != 0 || alloc.doubleFrees != 0 {
		t.Fatalf("allocator mismatch: live=%d doubleFrees=%d", len(alloc.live), alloc.doubleFrees)
	}
}

func TestVacuumStreamedRebuildWideSeparatorsLinearPagesAndBoundedHeight(t *testing.T) {
	srcPager, err := pager.Open(filepath.Join(t.TempDir(), "src.db"), 64<<10)
	if err != nil {
		t.Fatalf("pager.Open src: %v", err)
	}
	defer func() { _ = srcPager.Close() }()
	if _, err := srcPager.Alloc(2); err != nil {
		t.Fatal(err)
	}

	// Build a valid tree with 50 uncompressed 2100-byte separators (> PageSize/2).
	const numLeaves = 50
	leaves := make([]internalRewriteEntry, numLeaves)
	for i := 0; i < numLeaves; i++ {
		prefix := fmt.Sprintf("%04d-", i)
		k := append([]byte(prefix), bytes.Repeat([]byte{byte('a' + (i % 26))}, 2100)...)
		if i == 0 {
			k = nil
		}
		leaves[i] = internalRewriteEntry{
			key: k,
			ref: page.LeafLogChildRef(page.LeafLogPtr{FileID: 1, Offset: uint64(i+1) * 4096}),
		}
	}
	bSrc, err := newVacuumInternalTreeBuilderWithOptions(srcPager, &pagerAllocator{p: srcPager}, false, false, false)
	if err != nil {
		t.Fatal(err)
	}
	for _, lf := range leaves {
		if err := bSrc.append(lf.key, lf.ref); err != nil {
			t.Fatalf("bSrc.append: %v", err)
		}
	}
	srcRoot, err := bSrc.finish()
	if err != nil {
		t.Fatalf("bSrc.finish: %v", err)
	}

	dstPager, err := pager.Open(filepath.Join(t.TempDir(), "dst.db"), 64<<10)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dstPager.Close() }()
	if _, err := dstPager.Alloc(2); err != nil {
		t.Fatal(err)
	}
	alloc := newTrackingVacuumCollectionAlloc(dstPager)
	buildOpts := bulk.BuildOptions{}
	shared := newVacuumSharedCollectionRoots(alloc, nil, buildOpts)
	colKey := vacuumStreamedCollectionKey{
		sourcePager:   srcPager,
		descriptorKey: vacuumCollectionRootDescriptorPrefix + "wide_linear",
		rootIndex:     0,
	}

	destRoot, newly, handled, err := shared.acquireStreamedOrPatch(srcPager, colKey, srcRoot, dstPager, buildOpts, nil, true)
	if err != nil || !handled || destRoot == 0 {
		t.Fatalf("acquireStreamedOrPatch wide separators: dest=%d newly=%d handled=%v err=%v", destRoot, newly, handled, err)
	}
	// With empty first keys on non-leftmost internal pages, 50 leaves with 2100B
	// separators fit 2 per page -> ~25 H1 + ~13 H2 + ... <= 60 total pages and
	// height <= 8 (NOT quadratic ~325+ pages / height 25).
	if newly > 60 {
		t.Fatalf("expected linear page count <= 60 for 50 wide-separator leaves, got %d", newly)
	}
	// Measure tree height.
	height := 0
	cur := destRoot
	for {
		height++
		data, rerr := dstPager.Get(cur)
		if rerr != nil {
			t.Fatalf("dstPager.Get(%d): %v", cur, rerr)
		}
		n := node.NewNode(data)
		_, ref, rerr := n.GetInternalEntryRefView(0)
		if rerr != nil {
			t.Fatal(rerr)
		}
		if ref.Kind == page.ChildRefLeafLog {
			break
		}
		cur = ref.Page
	}
	if height > 8 {
		t.Fatalf("expected logarithmic height <= 8 for 50 wide-separator leaves, got %d", height)
	}

	got := collectLeafRefsFromInternalRoot(t, dstPager, destRoot)
	if len(got) != len(leaves) {
		t.Fatalf("leaf count=%d want %d", len(got), len(leaves))
	}
	for i := range leaves {
		if got[i].ref != leaves[i].ref {
			t.Fatalf("leaf[%d] ref mismatch", i)
		}
	}
	if _, err := shared.releaseDest(destRoot); err != nil {
		t.Fatalf("releaseDest: %v", err)
	}
	if len(alloc.live) != 0 || alloc.doubleFrees != 0 {
		t.Fatalf("allocator mismatch: live=%d doubleFrees=%d", len(alloc.live), alloc.doubleFrees)
	}
}

func TestVacuumStreamedSmallToLargeToSmallUpdatesAnchorPageCount(t *testing.T) {
	srcPager, err := pager.Open(filepath.Join(t.TempDir(), "src.db"), 64<<10)
	if err != nil {
		t.Fatalf("pager.Open src: %v", err)
	}
	defer func() { _ = srcPager.Close() }()
	if _, err := srcPager.Alloc(2); err != nil {
		t.Fatal(err)
	}

	allocSrc := func() uint64 {
		pid, allocErr := srcPager.Alloc(1)
		if allocErr != nil {
			t.Fatal(allocErr)
		}
		return pid
	}

	// Build 24 wide-separator leaves (~1800B each).
	const numLeaves = 24
	leaves := make([]internalRewriteEntry, numLeaves)
	for i := 0; i < numLeaves; i++ {
		prefix := fmt.Sprintf("%04d-", i)
		k := append([]byte(prefix), bytes.Repeat([]byte{byte('a' + (i % 26))}, 1800)...)
		if i == 0 {
			k = nil
		}
		leaves[i] = internalRewriteEntry{
			key: k,
			ref: page.LeafLogChildRef(page.LeafLogPtr{FileID: 1, Offset: uint64(i+1) * 4096}),
		}
	}

	// 1) Small 1-page root with only leaves[0].
	rootSmall := allocSrc()
	bufS, err := srcPager.GetForWrite(rootSmall)
	if err != nil {
		t.Fatal(err)
	}
	bS := node.NewBuilder(bufS, page.PageTypeInternal)
	bS.SetPageID(rootSmall)
	if err := bS.AddInternalChildRef(leaves[0].key, leaves[0].ref); err != nil {
		t.Fatal(err)
	}
	bS.Finish()

	// 2) Grown root with all 24 wide-separator leaves (>15 pages).
	bGrown, err := newVacuumInternalTreeBuilderWithOptions(srcPager, &pagerAllocator{p: srcPager}, false, false, false)
	if err != nil {
		t.Fatal(err)
	}
	for _, lf := range leaves {
		if err := bGrown.append(lf.key, lf.ref); err != nil {
			t.Fatal(err)
		}
	}
	rootGrown, err := bGrown.finish()
	if err != nil {
		t.Fatal(err)
	}

	// 3) Shrunk root back to leaves[0] (distinct page ID).
	rootShrunk := allocSrc()
	bufSh, err := srcPager.GetForWrite(rootShrunk)
	if err != nil {
		t.Fatal(err)
	}
	bSh := node.NewBuilder(bufSh, page.PageTypeInternal)
	bSh.SetPageID(rootShrunk)
	if err := bSh.AddInternalChildRef(leaves[0].key, leaves[0].ref); err != nil {
		t.Fatal(err)
	}
	bSh.Finish()

	dstPager, err := pager.Open(filepath.Join(t.TempDir(), "dst.db"), 64<<10)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dstPager.Close() }()
	if _, err := dstPager.Alloc(2); err != nil {
		t.Fatal(err)
	}
	alloc := newTrackingVacuumCollectionAlloc(dstPager)
	buildOpts := bulk.BuildOptions{}
	shared := newVacuumSharedCollectionRoots(alloc, nil, buildOpts)
	colKey := vacuumStreamedCollectionKey{
		sourcePager:   srcPager,
		descriptorKey: vacuumCollectionRootDescriptorPrefix + "grow_shrink",
		rootIndex:     0,
	}

	// Initial 1-page anchor.
	destSmall, newlySmall, handled1, err := shared.acquireStreamedOrPatch(srcPager, colKey, rootSmall, dstPager, buildOpts, nil, true)
	if err != nil || !handled1 || newlySmall != 1 {
		t.Fatalf("acquire rootSmall: dest=%d newly=%d handled=%v err=%v", destSmall, newlySmall, handled1, err)
	}
	// Grow via COW patch (advancing anchor).
	destGrown, newlyGrown, handled2, err := shared.acquireStreamedOrPatch(srcPager, colKey, rootGrown, dstPager, buildOpts, nil, true)
	if err != nil || !handled2 || newlyGrown < 12 {
		t.Fatalf("acquire rootGrown: dest=%d newly=%d handled=%v err=%v", destGrown, newlyGrown, handled2, err)
	}
	if _, err := shared.releaseDest(destSmall); err != nil {
		t.Fatalf("release destSmall: %v", err)
	}

	// Now estimate shrinking rootGrown -> rootShrunk under a tight limit=10.
	// Anchor page count must reflect the grown tree, NOT the original 1 page.
	const tightLimit = uint64(10)
	estNew, estRetired, _, canPatch, err := shared.estimateStreamedPatchCost(srcPager, colKey, rootShrunk, tightLimit)
	if err != nil {
		t.Fatalf("estimateStreamedPatchCost: %v", err)
	}
	if canPatch && estNew+estRetired <= tightLimit {
		t.Fatalf("expected grow->shrink estimate (%d new + %d retired) to exceed tightLimit=%d (grownPages=%d)",
			estNew, estRetired, tightLimit, newlyGrown)
	}

	if _, err := shared.releaseDest(destGrown); err != nil {
		t.Fatalf("release destGrown: %v", err)
	}
	if len(alloc.live) != 0 || alloc.doubleFrees != 0 {
		t.Fatalf("allocator mismatch: live=%d doubleFrees=%d", len(alloc.live), alloc.doubleFrees)
	}
}

func TestVacuumFencedEstimateFallbackCountsCachedDescendants(t *testing.T) {
	srcPager, err := pager.Open(filepath.Join(t.TempDir(), "src.db"), 64<<10)
	if err != nil {
		t.Fatalf("pager.Open src: %v", err)
	}
	defer func() { _ = srcPager.Close() }()
	if _, err := srcPager.Alloc(2); err != nil {
		t.Fatal(err)
	}

	opts := node.BuilderOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  true,
	}
	allocSrc := func() uint64 {
		pid, allocErr := srcPager.Alloc(1)
		if allocErr != nil {
			t.Fatal(allocErr)
		}
		return pid
	}

	// Build a 300-leaf child tree (~30+ pages) and cache it in shared.
	leaves := make([]internalRewriteEntry, 300)
	for i := range leaves {
		leaves[i] = internalRewriteEntry{
			key: makeInternalRepackKey(i),
			ref: page.LeafLogChildRef(page.LeafLogPtr{FileID: 1, Offset: uint64(i+1) * 4096}),
		}
	}
	childRoot, _ := buildSparseHeight3Tree(t, srcPager, allocSrc, leaves, 10, 10, opts)

	// Build a new wrapperRoot whose child is the already-cached childRoot.
	extraH1 := allocSrc()
	bufExtra, err := srcPager.GetForWrite(extraH1)
	if err != nil {
		t.Fatal(err)
	}
	bExtra := node.NewBuilderWithOptions(bufExtra, page.PageTypeInternal, opts)
	bExtra.SetPageID(extraH1)
	if err := bExtra.AddInternalChildRef(makeInternalRepackKey(999), page.LeafLogChildRef(page.LeafLogPtr{FileID: 1, Offset: 999 * 4096})); err != nil {
		t.Fatal(err)
	}
	bExtra.Finish()

	wrapperRoot := allocSrc()
	bufWrap, err := srcPager.GetForWrite(wrapperRoot)
	if err != nil {
		t.Fatal(err)
	}
	bWrap := node.NewBuilderWithOptions(bufWrap, page.PageTypeInternal, opts)
	bWrap.SetPageID(wrapperRoot)
	if err := bWrap.AddInternalChildRef(nil, page.PageChildRef(childRoot)); err != nil {
		t.Fatal(err)
	}
	if err := bWrap.AddInternalChildRef(makeInternalRepackKey(999), page.PageChildRef(extraH1)); err != nil {
		t.Fatal(err)
	}
	bWrap.Finish()

	// Build a minimal system root containing a descriptor for wrapperRoot.
	mtSys := mustFrozenRawMemtable(t, vacuumCollectionRootDescriptorPrefix+"new_wrapper", encodeCollectionRootDescriptorRootID(wrapperRoot))
	sysRoot, err := bulk.BuildWithOptions(mtSys.NewIterator(nil, nil), &pagerAllocator{p: srcPager}, srcPager, bulk.BuildOptions{})
	if err != nil {
		t.Fatalf("build sysRoot: %v", err)
	}

	dstPager, err := pager.Open(filepath.Join(t.TempDir(), "dst.db"), 64<<10)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dstPager.Close() }()
	if _, err := dstPager.Alloc(2); err != nil {
		t.Fatal(err)
	}
	alloc := newTrackingVacuumCollectionAlloc(dstPager)
	buildOpts := bulk.BuildOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  true,
	}
	shared := newVacuumSharedCollectionRoots(alloc, nil, buildOpts)
	colKeyChild := vacuumStreamedCollectionKey{
		sourcePager:   srcPager,
		descriptorKey: vacuumCollectionRootDescriptorPrefix + "existing_child",
		rootIndex:     0,
	}
	destChild, _, handled, err := shared.acquireStreamedOrPatch(srcPager, colKeyChild, childRoot, dstPager, buildOpts, nil, true)
	if err != nil || !handled {
		t.Fatalf("cache childRoot: handled=%v err=%v", handled, err)
	}

	// Estimating wrapperRoot under a tight budget (10 pages) MUST count the
	// cached childRoot descendants (since full streamed fallback walks them) and
	// exceed the budget.
	_, exceeded, err := vacuumEstimateFencedRootPages(context.Background(), srcPager, nil, 0, sysRoot, 10, shared)
	if err != nil {
		t.Fatalf("vacuumEstimateFencedRootPages: %v", err)
	}
	if !exceeded {
		t.Fatalf("expected fenced estimate for new wrapperRoot containing cached 30-page childRoot to exceed limit=10")
	}

	if _, err := shared.releaseDest(destChild); err != nil {
		t.Fatalf("release destChild: %v", err)
	}
	if len(alloc.live) != 0 || alloc.doubleFrees != 0 {
		t.Fatalf("allocator mismatch: live=%d doubleFrees=%d", len(alloc.live), alloc.doubleFrees)
	}
}

func TestVacuumStreamedCOWPatchWideSeparatorsLinearPagesAndBoundedHeight(t *testing.T) {
	srcPager, err := pager.Open(filepath.Join(t.TempDir(), "src.db"), 64<<10)
	if err != nil {
		t.Fatalf("pager.Open src: %v", err)
	}
	defer func() { _ = srcPager.Close() }()
	if _, err := srcPager.Alloc(2); err != nil {
		t.Fatal(err)
	}

	const numLeaves = 36
	leaves := make([]internalRewriteEntry, numLeaves)
	for i := 0; i < numLeaves; i++ {
		prefix := fmt.Sprintf("%04d-", i)
		k := append([]byte(prefix), bytes.Repeat([]byte{byte('a' + (i % 26))}, 2100)...)
		if i == 0 {
			k = nil
		}
		leaves[i] = internalRewriteEntry{
			key: k,
			ref: page.LeafLogChildRef(page.LeafLogPtr{FileID: 1, Offset: uint64(i+1) * 4096}),
		}
	}

	// 1-page anchor with only leaves[0].
	rootSmall, err := srcPager.Alloc(1)
	if err != nil {
		t.Fatal(err)
	}
	bufS, err := srcPager.GetForWrite(rootSmall)
	if err != nil {
		t.Fatal(err)
	}
	bS := node.NewBuilder(bufS, page.PageTypeInternal)
	bS.SetPageID(rootSmall)
	if err := bS.AddInternalChildRef(leaves[0].key, leaves[0].ref); err != nil {
		t.Fatal(err)
	}
	bS.Finish()

	// Grown root with 36 wide-separator (>PageSize/2) leaves (~35 source pages,
	// within the 64-page minimum diff budget so acquireStreamedOrPatch takes the
	// COW patch path).
	bGrown, err := newVacuumInternalTreeBuilderWithOptions(srcPager, &pagerAllocator{p: srcPager}, false, false, false)
	if err != nil {
		t.Fatal(err)
	}
	for _, lf := range leaves {
		if err := bGrown.append(lf.key, lf.ref); err != nil {
			t.Fatal(err)
		}
	}
	rootGrown, err := bGrown.finish()
	if err != nil {
		t.Fatal(err)
	}

	dstPager, err := pager.Open(filepath.Join(t.TempDir(), "dst.db"), 64<<10)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dstPager.Close() }()
	if _, err := dstPager.Alloc(2); err != nil {
		t.Fatal(err)
	}
	alloc := newTrackingVacuumCollectionAlloc(dstPager)
	buildOpts := bulk.BuildOptions{}
	shared := newVacuumSharedCollectionRoots(alloc, nil, buildOpts)
	colKey := vacuumStreamedCollectionKey{
		sourcePager:   srcPager,
		descriptorKey: vacuumCollectionRootDescriptorPrefix + "cow_wide_linear",
		rootIndex:     0,
	}

	destSmall, newlySmall, handled1, err := shared.acquireStreamedOrPatch(srcPager, colKey, rootSmall, dstPager, buildOpts, nil, true)
	if err != nil || !handled1 || newlySmall != 1 {
		t.Fatalf("acquire rootSmall: dest=%d newly=%d handled=%v err=%v", destSmall, newlySmall, handled1, err)
	}
	destGrown, newlyGrown, handled2, err := shared.acquireStreamedOrPatch(srcPager, colKey, rootGrown, dstPager, buildOpts, nil, true)
	if err != nil || !handled2 || destGrown == 0 {
		t.Fatalf("acquire rootGrown: dest=%d newly=%d handled=%v err=%v", destGrown, newlyGrown, handled2, err)
	}
	// Linear allocations (<= 50) and logarithmic height (<= 8), NOT quadratic.
	if newlyGrown > 50 {
		t.Fatalf("expected linear COW patch allocations <= 50 for 36 wide-separator leaves, got %d", newlyGrown)
	}
	height := 0
	cur := destGrown
	for {
		height++
		data, rerr := dstPager.Get(cur)
		if rerr != nil {
			t.Fatalf("dstPager.Get(%d): %v", cur, rerr)
		}
		n := node.NewNode(data)
		_, ref, rerr := n.GetInternalEntryRefView(0)
		if rerr != nil {
			t.Fatal(rerr)
		}
		if ref.Kind == page.ChildRefLeafLog {
			break
		}
		cur = ref.Page
	}
	if height > 8 {
		t.Fatalf("expected logarithmic COW patched height <= 8, got %d", height)
	}

	got := collectLeafRefsFromInternalRoot(t, dstPager, destGrown)
	if len(got) != len(leaves) {
		t.Fatalf("leaf count=%d want %d", len(got), len(leaves))
	}
	for i := range leaves {
		if got[i].ref != leaves[i].ref {
			t.Fatalf("leaf[%d] ref mismatch", i)
		}
	}

	if _, err := shared.releaseDest(destSmall); err != nil {
		t.Fatalf("release destSmall: %v", err)
	}
	if _, err := shared.releaseDest(destGrown); err != nil {
		t.Fatalf("release destGrown: %v", err)
	}
	if len(alloc.live) != 0 || alloc.doubleFrees != 0 {
		t.Fatalf("allocator mismatch: live=%d doubleFrees=%d", len(alloc.live), alloc.doubleFrees)
	}
}

func TestVacuumFencedEstimateChargesEquivalentRootDiffWork(t *testing.T) {
	srcPager, err := pager.Open(filepath.Join(t.TempDir(), "src.db"), 64<<10)
	if err != nil {
		t.Fatalf("pager.Open src: %v", err)
	}
	defer func() { _ = srcPager.Close() }()
	if _, err := srcPager.Alloc(2); err != nil {
		t.Fatal(err)
	}

	opts := node.BuilderOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  true,
	}
	allocSrc := func() uint64 {
		pid, allocErr := srcPager.Alloc(1)
		if allocErr != nil {
			t.Fatal(allocErr)
		}
		return pid
	}

	dstPager, err := pager.Open(filepath.Join(t.TempDir(), "dst.db"), 64<<10)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dstPager.Close() }()
	if _, err := dstPager.Alloc(2); err != nil {
		t.Fatal(err)
	}
	alloc := newTrackingVacuumCollectionAlloc(dstPager)
	buildOpts := bulk.BuildOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  true,
	}
	shared := newVacuumSharedCollectionRoots(alloc, nil, buildOpts)

	// Create 10 descriptors, each with an anchor rootA and a physically distinct
	// but logically equivalent rootB (0 delta ops, 2+ pages diffed per descriptor).
	mtSys, err := memtable.NewWithCapacityMode(4<<10, memtable.ModeBTree)
	if err != nil {
		t.Fatal(err)
	}
	var dests []uint64
	for dIdx := 0; dIdx < 10; dIdx++ {
		descKey := fmt.Sprintf("%sequiv_%02d", vacuumCollectionRootDescriptorPrefix, dIdx)
		leaves := make([]internalRewriteEntry, 8)
		for i := range leaves {
			leaves[i] = internalRewriteEntry{
				key: makeInternalRepackKey(dIdx*100 + i),
				ref: page.LeafLogChildRef(page.LeafLogPtr{FileID: uint32(dIdx + 1), Offset: uint64(i+1) * 4096}),
			}
		}
		rootA, _ := buildSparseHeight3Tree(t, srcPager, allocSrc, leaves, 4, 2, opts)
		rootB, _ := buildSparseHeight3Tree(t, srcPager, allocSrc, leaves, 4, 2, opts)
		colKey := vacuumStreamedCollectionKey{
			sourcePager:   srcPager,
			descriptorKey: descKey,
			rootIndex:     0,
		}
		destA, _, handled, err := shared.acquireStreamedOrPatch(srcPager, colKey, rootA, dstPager, buildOpts, nil, true)
		if err != nil || !handled {
			t.Fatalf("acquire rootA[%d]: handled=%v err=%v", dIdx, handled, err)
		}
		dests = append(dests, destA)
		mtSys.Set([]byte(descKey), encodeCollectionRootDescriptorRootID(rootB))
	}
	mtSys.Freeze()
	sysRoot, err := bulk.BuildWithOptions(mtSys.NewIterator(nil, nil), &pagerAllocator{p: srcPager}, srcPager, bulk.BuildOptions{})
	if err != nil {
		t.Fatalf("build sysRoot: %v", err)
	}

	// Aggregate budget of 15 pages must be exceeded across 10 equivalent-root
	// diffs (each diff traverses ~8 pages across rootA and rootB).
	_, exceeded, err := vacuumEstimateFencedRootPages(context.Background(), srcPager, nil, 0, sysRoot, 15, shared)
	if err != nil {
		t.Fatalf("vacuumEstimateFencedRootPages: %v", err)
	}
	if !exceeded {
		t.Fatalf("expected aggregate fenced estimate across 10 equivalent-root diffs to exceed limit=15")
	}

	for _, id := range dests {
		if _, err := shared.releaseDest(id); err != nil {
			t.Fatalf("releaseDest(%d): %v", id, err)
		}
	}
	if len(alloc.live) != 0 || alloc.doubleFrees != 0 {
		t.Fatalf("allocator mismatch: live=%d doubleFrees=%d", len(alloc.live), alloc.doubleFrees)
	}
}

func TestVacuumStreamedOlderSlotPromotedChildDoesNotLeakSourceMapping(t *testing.T) {
	srcPager, err := pager.Open(filepath.Join(t.TempDir(), "src.db"), 64<<10)
	if err != nil {
		t.Fatalf("pager.Open src: %v", err)
	}
	defer func() { _ = srcPager.Close() }()
	if _, err := srcPager.Alloc(2); err != nil {
		t.Fatal(err)
	}

	// Build 4 wide-separator leaves (~1800B) so the active tree has height 2
	// with 2 H1 children (2 leaves each).
	leaves := make([]internalRewriteEntry, 4)
	for i := range leaves {
		prefix := fmt.Sprintf("%04d-", i)
		k := append([]byte(prefix), bytes.Repeat([]byte{byte('a' + i)}, 1800)...)
		if i == 0 {
			k = nil
		}
		leaves[i] = internalRewriteEntry{
			key: k,
			ref: page.LeafLogChildRef(page.LeafLogPtr{FileID: 1, Offset: uint64(i+1) * 4096}),
		}
	}
	bAct, err := newVacuumInternalTreeBuilderWithOptions(srcPager, &pagerAllocator{p: srcPager}, false, false, false)
	if err != nil {
		t.Fatal(err)
	}
	for _, lf := range leaves {
		if err := bAct.append(lf.key, lf.ref); err != nil {
			t.Fatal(err)
		}
	}
	activeSrcRoot, err := bAct.finish()
	if err != nil {
		t.Fatal(err)
	}

	// Older-slot root contains only the first 2 leaves (matching the first H1
	// child of the packed active tree), so COW patching collapses/promotes that
	// shared child.
	olderSrcRoot, err := srcPager.Alloc(1)
	if err != nil {
		t.Fatal(err)
	}
	writeTwoLeafRoot := func(pid uint64, fileID uint32) {
		buf, werr := srcPager.GetForWrite(pid)
		if werr != nil {
			t.Fatal(werr)
		}
		clear(buf)
		b := node.NewBuilder(buf, page.PageTypeInternal)
		b.SetPageID(pid)
		for i := 0; i < 2; i++ {
			if err := b.AddInternalChildRef(leaves[i].key, page.LeafLogChildRef(page.LeafLogPtr{FileID: fileID, Offset: uint64(i+1) * 4096})); err != nil {
				t.Fatal(err)
			}
		}
		b.Finish()
	}
	writeTwoLeafRoot(olderSrcRoot, 1)

	dstPager, err := pager.Open(filepath.Join(t.TempDir(), "dst.db"), 64<<10)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dstPager.Close() }()
	if _, err := dstPager.Alloc(2); err != nil {
		t.Fatal(err)
	}
	alloc := newTrackingVacuumCollectionAlloc(dstPager)
	buildOpts := bulk.BuildOptions{}
	shared := newVacuumSharedCollectionRoots(alloc, nil, buildOpts)
	colKey := vacuumStreamedCollectionKey{
		sourcePager:   srcPager,
		descriptorKey: vacuumCollectionRootDescriptorPrefix + "older_promoted",
		rootIndex:     0,
	}

	destActive, _, handled1, err := shared.acquireStreamedOrPatch(srcPager, colKey, activeSrcRoot, dstPager, buildOpts, nil, true)
	if err != nil || !handled1 {
		t.Fatalf("acquire activeSrcRoot: handled=%v err=%v", handled1, err)
	}
	destOlder, _, handled2, err := shared.acquireStreamedOrPatch(srcPager, colKey, olderSrcRoot, dstPager, buildOpts, nil, false)
	if err != nil || !handled2 {
		t.Fatalf("acquire olderSrcRoot: handled=%v err=%v", handled2, err)
	}
	// Release older slot while active slot still pins the promoted shared child
	// (matching releaseOlderReplacement which clears olderBySource before release).
	shared.clearOlderSourceMappings()
	if _, err := shared.releaseDest(destOlder); err != nil {
		t.Fatalf("release destOlder: %v", err)
	}
	if _, staleHit := shared.lookupDest(srcPager, olderSrcRoot); staleHit {
		t.Fatalf("stale dagBySource mapping survived release of olderSrcRoot=%d", olderSrcRoot)
	}

	// Recycle olderSrcRoot with different contents (FileID=99).
	writeTwoLeafRoot(olderSrcRoot, 99)
	destRecycled, _, handled3, err := shared.acquireStreamedOrPatch(srcPager, colKey, olderSrcRoot, dstPager, buildOpts, nil, false)
	if err != nil || !handled3 {
		t.Fatalf("acquire recycled olderSrcRoot: handled=%v err=%v", handled3, err)
	}
	got := collectLeafRefsFromInternalRoot(t, dstPager, destRecycled)
	want0 := page.LeafLogChildRef(page.LeafLogPtr{FileID: 99, Offset: 4096})
	if len(got) != 2 || got[0].ref != want0 {
		t.Fatalf("expected recycled olderSrcRoot FileID=99, got %+v", got)
	}

	if _, err := shared.releaseDest(destRecycled); err != nil {
		t.Fatalf("release destRecycled: %v", err)
	}
	if _, err := shared.releaseDest(destActive); err != nil {
		t.Fatalf("release destActive: %v", err)
	}
	if len(alloc.live) != 0 || alloc.doubleFrees != 0 {
		t.Fatalf("allocator mismatch: live=%d doubleFrees=%d", len(alloc.live), alloc.doubleFrees)
	}
}

func TestVacuumFencedEstimateOlderSlotChargesDeletionHeavyAnchorTraversal(t *testing.T) {
	srcPager, err := pager.Open(filepath.Join(t.TempDir(), "src.db"), 64<<10)
	if err != nil {
		t.Fatalf("pager.Open src: %v", err)
	}
	defer func() { _ = srcPager.Close() }()
	if _, err := srcPager.Alloc(2); err != nil {
		t.Fatal(err)
	}

	const numLeaves = 32
	leaves := make([]internalRewriteEntry, numLeaves)
	for i := 0; i < numLeaves; i++ {
		prefix := fmt.Sprintf("%04d-", i)
		k := append([]byte(prefix), bytes.Repeat([]byte{byte('a' + (i % 26))}, 1800)...)
		if i == 0 {
			k = nil
		}
		leaves[i] = internalRewriteEntry{
			key: k,
			ref: page.LeafLogChildRef(page.LeafLogPtr{FileID: 1, Offset: uint64(i+1) * 4096}),
		}
	}
	bWide, err := newVacuumInternalTreeBuilderWithOptions(srcPager, &pagerAllocator{p: srcPager}, false, false, false)
	if err != nil {
		t.Fatal(err)
	}
	for _, lf := range leaves {
		if err := bWide.append(lf.key, lf.ref); err != nil {
			t.Fatal(err)
		}
	}
	rootWide, err := bWide.finish()
	if err != nil {
		t.Fatal(err)
	}

	// Shrunk older-slot root with only 2 leaves (30 deletes, 1 page).
	rootShrunk, err := srcPager.Alloc(1)
	if err != nil {
		t.Fatal(err)
	}
	bufS, err := srcPager.GetForWrite(rootShrunk)
	if err != nil {
		t.Fatal(err)
	}
	bS := node.NewBuilder(bufS, page.PageTypeInternal)
	bS.SetPageID(rootShrunk)
	for i := 0; i < 2; i++ {
		if err := bS.AddInternalChildRef(leaves[i].key, leaves[i].ref); err != nil {
			t.Fatal(err)
		}
	}
	bS.Finish()

	descKey := vacuumCollectionRootDescriptorPrefix + "del_heavy_older"
	mtSys := mustFrozenRawMemtable(t, descKey, encodeCollectionRootDescriptorRootID(rootShrunk))
	sysRoot, err := bulk.BuildWithOptions(mtSys.NewIterator(nil, nil), &pagerAllocator{p: srcPager}, srcPager, bulk.BuildOptions{})
	if err != nil {
		t.Fatalf("build sysRoot: %v", err)
	}

	dstPager, err := pager.Open(filepath.Join(t.TempDir(), "dst.db"), 64<<10)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dstPager.Close() }()
	if _, err := dstPager.Alloc(2); err != nil {
		t.Fatal(err)
	}
	alloc := newTrackingVacuumCollectionAlloc(dstPager)
	buildOpts := bulk.BuildOptions{}
	shared := newVacuumSharedCollectionRoots(alloc, nil, buildOpts)
	colKey := vacuumStreamedCollectionKey{
		sourcePager:   srcPager,
		descriptorKey: descKey,
		rootIndex:     0,
	}
	destWide, _, handled, err := shared.acquireStreamedOrPatch(srcPager, colKey, rootWide, dstPager, buildOpts, nil, true)
	if err != nil || !handled {
		t.Fatalf("acquire rootWide: handled=%v err=%v", handled, err)
	}

	// vacuumEstimateFencedRootPages MUST charge anchor traversal work for the
	// deletion-heavy older-slot patch and exceed limit=12.
	_, exceeded, err := vacuumEstimateFencedRootPages(context.Background(), srcPager, nil, 0, sysRoot, 12, shared)
	if err != nil {
		t.Fatalf("vacuumEstimateFencedRootPages: %v", err)
	}
	if !exceeded {
		t.Fatalf("expected deletion-heavy older-slot patch estimate to exceed limit=12")
	}

	if _, err := shared.releaseDest(destWide); err != nil {
		t.Fatalf("release destWide: %v", err)
	}
	if len(alloc.live) != 0 || alloc.doubleFrees != 0 {
		t.Fatalf("allocator mismatch: live=%d doubleFrees=%d", len(alloc.live), alloc.doubleFrees)
	}
}

func TestVacuumStreamedBothSlotsAdvanceToSameRootReusesDestination(t *testing.T) {
	srcPager, err := pager.Open(filepath.Join(t.TempDir(), "src.db"), 64<<10)
	if err != nil {
		t.Fatalf("pager.Open src: %v", err)
	}
	defer func() { _ = srcPager.Close() }()
	if _, err := srcPager.Alloc(2); err != nil {
		t.Fatal(err)
	}

	opts := node.BuilderOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  true,
	}
	allocSrc := func() uint64 {
		pid, allocErr := srcPager.Alloc(1)
		if allocErr != nil {
			t.Fatal(allocErr)
		}
		return pid
	}

	const numLeaves = 1200
	leavesA := make([]internalRewriteEntry, numLeaves)
	leavesB := make([]internalRewriteEntry, numLeaves)
	for i := 0; i < numLeaves; i++ {
		k := makeInternalRepackKey(i)
		leavesA[i] = internalRewriteEntry{
			key: k,
			ref: page.LeafLogChildRef(page.LeafLogPtr{FileID: 1, Offset: uint64(i+1) * 4096}),
		}
		leavesB[i] = internalRewriteEntry{
			key: k,
			ref: page.LeafLogChildRef(page.LeafLogPtr{FileID: 2, Offset: uint64(i+1) * 4096}),
		}
	}
	rootA, _ := buildSparseHeight3Tree(t, srcPager, allocSrc, leavesA, 10, 10, opts)
	rootB, _ := buildSparseHeight3Tree(t, srcPager, allocSrc, leavesB, 10, 10, opts)

	dstPager, err := pager.Open(filepath.Join(t.TempDir(), "dst.db"), 64<<10)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dstPager.Close() }()
	if _, err := dstPager.Alloc(2); err != nil {
		t.Fatal(err)
	}
	alloc := newTrackingVacuumCollectionAlloc(dstPager)
	buildOpts := bulk.BuildOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  true,
	}
	shared := newVacuumSharedCollectionRoots(alloc, nil, buildOpts)
	colKey := vacuumStreamedCollectionKey{
		sourcePager:   srcPager,
		descriptorKey: vacuumCollectionRootDescriptorPrefix + "shared_advance",
		rootIndex:     0,
	}

	// Initial active basis has rootA.
	destA, _, handledA, err := shared.acquireStreamedOrPatch(srcPager, colKey, rootA, dstPager, buildOpts, nil, true)
	if err != nil || !handledA {
		t.Fatalf("acquire rootA: handled=%v err=%v", handledA, err)
	}
	// Deferred catch-up rebuilds older slot first (updateAnchor=false) to rootB.
	destOlderB, newlyOlderB, handledOlderB, err := shared.acquireStreamedOrPatch(srcPager, colKey, rootB, dstPager, buildOpts, nil, false)
	if err != nil || !handledOlderB || newlyOlderB == 0 {
		t.Fatalf("acquire older rootB: dest=%d newly=%d handled=%v err=%v", destOlderB, newlyOlderB, handledOlderB, err)
	}
	// Active basis then advances to the exact same rootB (updateAnchor=true):
	// MUST reuse destOlderB with 0 newly allocated pages!
	destActiveB, newlyActiveB, handledActiveB, err := shared.acquireStreamedOrPatch(srcPager, colKey, rootB, dstPager, buildOpts, nil, true)
	if err != nil || !handledActiveB {
		t.Fatalf("acquire active rootB: dest=%d newly=%d handled=%v err=%v", destActiveB, newlyActiveB, handledActiveB, err)
	}
	if destActiveB != destOlderB || newlyActiveB != 0 {
		t.Fatalf("expected active basis to reuse older slot destB=%d with 0 allocs, got dest=%d newly=%d",
			destOlderB, destActiveB, newlyActiveB)
	}

	shared.clearOlderSourceMappings()
	if _, err := shared.releaseDest(destA); err != nil {
		t.Fatalf("release destA: %v", err)
	}
	if _, err := shared.releaseDest(destOlderB); err != nil {
		t.Fatalf("release destOlderB: %v", err)
	}
	if _, err := shared.releaseDest(destActiveB); err != nil {
		t.Fatalf("release destActiveB: %v", err)
	}
	if len(alloc.live) != 0 || alloc.doubleFrees != 0 {
		t.Fatalf("allocator mismatch: live=%d doubleFrees=%d", len(alloc.live), alloc.doubleFrees)
	}
}

func TestVacuumFencedEstimateNormalPatchBudgetExhaustionAllowsBoundedFallback(t *testing.T) {
	srcPager, err := pager.Open(filepath.Join(t.TempDir(), "src.db"), 64<<10)
	if err != nil {
		t.Fatalf("pager.Open src: %v", err)
	}
	defer func() { _ = srcPager.Close() }()
	if _, err := srcPager.Alloc(2); err != nil {
		t.Fatal(err)
	}

	opts := node.BuilderOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  true,
	}
	allocSrc := func() uint64 {
		pid, allocErr := srcPager.Alloc(1)
		if allocErr != nil {
			t.Fatal(allocErr)
		}
		return pid
	}

	// Build two disjoint ~100-page trees: diff exhausts the normal anchor patch
	// budget (~64-100 pages), while the remaining fenced budget (65536) easily
	// fits the attempted diff + full fallback rebuild.
	const numLeaves = 900
	leavesA := make([]internalRewriteEntry, numLeaves)
	leavesB := make([]internalRewriteEntry, numLeaves)
	for i := 0; i < numLeaves; i++ {
		k := makeInternalRepackKey(i)
		leavesA[i] = internalRewriteEntry{
			key: k,
			ref: page.LeafLogChildRef(page.LeafLogPtr{FileID: 1, Offset: uint64(i+1) * 4096}),
		}
		leavesB[i] = internalRewriteEntry{
			key: k,
			ref: page.LeafLogChildRef(page.LeafLogPtr{FileID: 2, Offset: uint64(i+1) * 4096}),
		}
	}
	rootA, _ := buildSparseHeight3Tree(t, srcPager, allocSrc, leavesA, 10, 10, opts)
	rootB, _ := buildSparseHeight3Tree(t, srcPager, allocSrc, leavesB, 10, 10, opts)

	descKey := vacuumCollectionRootDescriptorPrefix + "disjoint_bounded"
	mtSys := mustFrozenRawMemtable(t, descKey, encodeCollectionRootDescriptorRootID(rootB))
	sysRoot, err := bulk.BuildWithOptions(mtSys.NewIterator(nil, nil), &pagerAllocator{p: srcPager}, srcPager, bulk.BuildOptions{})
	if err != nil {
		t.Fatalf("build sysRoot: %v", err)
	}

	dstPager, err := pager.Open(filepath.Join(t.TempDir(), "dst.db"), 64<<10)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dstPager.Close() }()
	if _, err := dstPager.Alloc(2); err != nil {
		t.Fatal(err)
	}
	alloc := newTrackingVacuumCollectionAlloc(dstPager)
	buildOpts := bulk.BuildOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  true,
	}
	shared := newVacuumSharedCollectionRoots(alloc, nil, buildOpts)
	colKey := vacuumStreamedCollectionKey{
		sourcePager:   srcPager,
		descriptorKey: descKey,
		rootIndex:     0,
	}
	destA, _, handledA, err := shared.acquireStreamedOrPatch(srcPager, colKey, rootA, dstPager, buildOpts, nil, true)
	if err != nil || !handledA {
		t.Fatalf("acquire rootA: handled=%v err=%v", handledA, err)
	}

	// With default fenced budget (65536), normal patch budget exhaustion must
	// charge attempted diff + full fallback tree count and SUCCEED (exceeded=false).
	total, exceeded, err := vacuumEstimateFencedRootPages(context.Background(), srcPager, nil, 0, sysRoot, vacuumFencedCutoverMaxPages, shared)
	if err != nil {
		t.Fatalf("vacuumEstimateFencedRootPages: %v", err)
	}
	if exceeded || total == 0 || total > 500 {
		t.Fatalf("expected bounded fallback estimate under 65536 budget to succeed with 0 < total <= 500, got total=%d exceeded=%v", total, exceeded)
	}

	if _, err := shared.releaseDest(destA); err != nil {
		t.Fatalf("release destA: %v", err)
	}
	if len(alloc.live) != 0 || alloc.doubleFrees != 0 {
		t.Fatalf("allocator mismatch: live=%d doubleFrees=%d", len(alloc.live), alloc.doubleFrees)
	}
}

type splitRetryTraceAlloc struct {
	vacuumCollectionAllocator
	ids   []uint64
	freed []uint64
	live  map[uint64]int
}

func newSplitRetryTraceAlloc(base vacuumCollectionAllocator) *splitRetryTraceAlloc {
	return &splitRetryTraceAlloc{
		vacuumCollectionAllocator: base,
		live:                      make(map[uint64]int),
	}
}

func (a *splitRetryTraceAlloc) Alloc(hint uint64) (uint64, error) {
	id, err := a.vacuumCollectionAllocator.Alloc(hint)
	if err != nil {
		return 0, err
	}
	a.ids = append(a.ids, id)
	a.live[id]++
	if len(a.ids) > 20 {
		panic(fmt.Sprintf("split root retry loop: allocs=%v freed=%v", a.ids, a.freed))
	}
	return id, nil
}

func (a *splitRetryTraceAlloc) Free(id uint64) error {
	a.freed = append(a.freed, id)
	if a.live[id] <= 0 {
		return fmt.Errorf("double or unknown free of page %d", id)
	}
	a.live[id]--
	if a.live[id] == 0 {
		delete(a.live, id)
	}
	return a.vacuumCollectionAllocator.Free(id)
}

func (a *splitRetryTraceAlloc) FreeMany(ids []uint64) error {
	for _, id := range ids {
		if err := a.Free(id); err != nil {
			return err
		}
	}
	return nil
}

func TestVacuumAcquireSubtreeSplitRootCompactChildRetries(t *testing.T) {
	cases := []struct {
		name           string
		size           int
		enc            string
		gap            int
		spreadParent   bool
		freeIDs        []uint64
		wantErr        error
		wantRootPrefix bool
		wantRootComp   bool
		wantTotal      uint64
		wantPrefix     uint64
		wantCompact    uint64
	}{
		{
			name:           "legacy-4054-upgrade",
			size:           4054,
			enc:            "legacy",
			wantRootPrefix: true,
			wantRootComp:   false,
			wantTotal:      3,
			wantPrefix:     3,
			wantCompact:    0,
		},
		{
			name:           "legacy-4056-upgrade",
			size:           4056,
			enc:            "legacy",
			wantRootPrefix: false,
			wantRootComp:   false,
			wantTotal:      3,
			wantPrefix:     1,
			wantCompact:    0,
		},
		{
			name:           "prefix-4054-control",
			size:           4054,
			enc:            "prefix",
			wantRootPrefix: true,
			wantRootComp:   false,
			wantTotal:      3,
			wantPrefix:     3,
			wantCompact:    0,
		},
		{
			name:           "compact-4059-adjacent",
			size:           4059,
			enc:            "compact",
			wantRootPrefix: true,
			wantRootComp:   true,
			wantTotal:      3,
			wantPrefix:     3,
			wantCompact:    3,
		},
		{
			name:           "compact-4059-gap127",
			size:           4059,
			enc:            "compact",
			gap:            127,
			spreadParent:   true,
			wantRootPrefix: true,
			wantRootComp:   true,
			wantTotal:      3,
			wantPrefix:     3,
			wantCompact:    3,
		},
		{
			name:           "compact-4059-gap128-adj-split",
			size:           4059,
			enc:            "compact",
			gap:            128,
			spreadParent:   false,
			wantRootPrefix: true,
			wantRootComp:   true,
			wantTotal:      5,
			wantPrefix:     5,
			wantCompact:    5,
		},
		{
			name:           "compact-4059-gap128-spread-split",
			size:           4059,
			enc:            "compact",
			gap:            128,
			spreadParent:   true,
			wantRootPrefix: true,
			wantRootComp:   true,
			wantTotal:      7,
			wantPrefix:     7,
			wantCompact:    7,
		},
		{
			name:         "compact-4059-gap128-all-spread",
			size:         4059,
			enc:          "compact",
			gap:          128,
			spreadParent: true,
			freeIDs:      []uint64{2, 100, 228, 20, 148, 10, 138},
			wantErr:      errSplitInternalRootNonConverging,
		},
		{
			name:           "compact-4056-gap1048577-adj-split",
			size:           4056,
			enc:            "compact",
			gap:            1048577,
			spreadParent:   false,
			wantRootPrefix: true,
			wantRootComp:   true,
			wantTotal:      5,
			wantPrefix:     5,
			wantCompact:    5,
		},
		{
			name:           "compact-4056-gap1048577-spread-split",
			size:           4056,
			enc:            "compact",
			gap:            1048577,
			spreadParent:   true,
			wantRootPrefix: false,
			wantRootComp:   false,
			wantTotal:      5,
			wantPrefix:     4,
			wantCompact:    4,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			newPager := func(name string, gap int) *pager.Pager {
				path := filepath.Join(t.TempDir(), name)
				if gap != 0 {
					if err := os.WriteFile(path, nil, 0o600); err != nil {
						t.Fatal(err)
					}
					if err := os.Truncate(path, int64((gap/4096+1)*4096)*page.PageSize); err != nil {
						t.Fatal(err)
					}
				}
				p, err := pager.Open(path, 16<<20)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() {
					if err := p.Close(); err != nil {
						t.Fatal(err)
					}
				})
				if gap == 0 {
					if _, err := p.Alloc(2); err != nil {
						t.Fatal(err)
					}
				}
				return p
			}

			src := newPager("src", 0)
			sep := bytes.Repeat([]byte("k"), tc.size)
			opts := node.BuilderOptions{
				InternalPrefixCompression: tc.enc != "legacy",
				InternalCompactChildRefs:  tc.enc == "compact",
			}
			buildPage := func(keys [][]byte, refs ...page.ChildRef) uint64 {
				id, err := src.Alloc(1)
				if err != nil {
					t.Fatal(err)
				}
				buf, err := src.GetForWrite(id)
				if err != nil {
					t.Fatal(err)
				}
				b := node.NewBuilderWithOptions(buf, page.PageTypeInternal, opts)
				b.SetPageID(id)
				for j, k := range keys {
					if err := b.AddInternalChildRef(k, refs[j]); err != nil {
						t.Fatalf("AddInternalChildRef(%d, len=%d): %v", j, len(k), err)
					}
				}
				b.Finish()
				return id
			}

			left := buildPage([][]byte{nil}, page.LeafLogChildRef(page.LeafLogPtr{FileID: 1, Offset: 4096}))
			right := buildPage([][]byte{sep}, page.LeafLogChildRef(page.LeafLogPtr{FileID: 1, Offset: 8192}))
			root := buildPage([][]byte{nil, sep}, page.PageChildRef(left), page.PageChildRef(right))

			dst := newPager("dst", tc.gap)
			base := freelist.New(dst, 0)
			base.SetPreferAppend(false)
			base.SetFreelistRegion(0, 0)
			if len(tc.freeIDs) > 0 {
				for _, id := range tc.freeIDs {
					if err := base.Free(id); err != nil {
						t.Fatal(err)
					}
				}
			} else if tc.gap > 0 {
				g := uint64(tc.gap)
				third := uint64(21)
				if tc.spreadParent {
					third = 20 + g
				}
				for _, id := range []uint64{2, 31, 30, 20, third, 10, 10 + g} {
					if err := base.Free(id); err != nil {
						t.Fatal(err)
					}
				}
			}

			trace := newSplitRetryTraceAlloc(base)
			buildOpts := bulk.BuildOptions{InternalPrefixCompression: tc.enc == "legacy"}
			shared := newVacuumSharedCollectionRoots(trace, nil, buildOpts)
			destID, liveCount, handled, err := shared.acquireSubtree(src, root, dst, buildOpts, nil)
			t.Logf("dest=%d live=%d handled=%v alloc=%v freed=%v err=%v", destID, liveCount, handled, trace.ids, trace.freed, err)

			if tc.wantErr != nil {
				if err == nil || !bytes.Contains([]byte(err.Error()), []byte(tc.wantErr.Error())) {
					t.Fatalf("got err=%v, want %v", err, tc.wantErr)
				}
				if len(trace.live) != 0 || len(trace.freed) != len(trace.ids) {
					t.Fatalf("leaked pages on error: live=%v alloc=%v freed=%v", trace.live, trace.ids, trace.freed)
				}
				if len(shared.dagByDest) != 0 || len(shared.dagBySource) != 0 {
					t.Fatalf("leaked DAG entries on error: byDest=%d bySource=%d", len(shared.dagByDest), len(shared.dagBySource))
				}
				return
			}
			if err != nil {
				t.Fatalf("acquireSubtree: %v", err)
			}
			if !handled || destID == 0 {
				t.Fatalf("acquireSubtree declined: handled=%v destID=%d", handled, destID)
			}

			var (
				total   uint64
				prefix  uint64
				compact uint64
				leaves  []internalRewriteEntry
			)
			seen := make(map[uint64]struct{})
			var walk func(pid uint64, inherited []byte)
			walk = func(pid uint64, inherited []byte) {
				if _, dup := seen[pid]; dup {
					t.Fatalf("unexpected shared/cyclic page %d", pid)
				}
				seen[pid] = struct{}{}
				buf, gerr := dst.Get(pid)
				if gerr != nil {
					t.Fatalf("dst.Get(%d): %v", pid, gerr)
				}
				n := node.NewNode(buf)
				if !n.VerifyChecksum() {
					t.Fatalf("page %d checksum verification failed", pid)
				}
				if pid == destID {
					if n.InternalPrefixCompressedEnabled() != tc.wantRootPrefix || n.InternalCompactChildRefsEnabled() != tc.wantRootComp {
						t.Fatalf("root %d encoding prefix=%v compact=%v, want prefix=%v compact=%v",
							pid, n.InternalPrefixCompressedEnabled(), n.InternalCompactChildRefsEnabled(),
							tc.wantRootPrefix, tc.wantRootComp)
					}
				}
				total++
				if n.InternalPrefixCompressedEnabled() {
					prefix++
				}
				if n.InternalCompactChildRefsEnabled() {
					compact++
				}
				var prev []byte
				for j := uint16(0); j < n.Count(); j++ {
					k, ref, eerr := n.GetInternalEntryRefView(j)
					if eerr != nil {
						t.Fatalf("GetInternalEntryRefView(%d, %d): %v", pid, j, eerr)
					}
					if j > 0 && bytes.Compare(prev, k) >= 0 {
						t.Fatalf("page %d keys out of order at %d: prev_len=%d cur_len=%d", pid, j, len(prev), len(k))
					}
					prev = append(prev[:0], k...)
					effKey := append([]byte(nil), k...)
					if j == 0 && len(inherited) > 0 && len(effKey) == 0 {
						effKey = append([]byte(nil), inherited...)
					}
					if ref.Kind == page.ChildRefPage {
						walk(ref.Page, effKey)
					} else {
						leaves = append(leaves, internalRewriteEntry{key: effKey, ref: ref})
					}
				}
			}
			walk(destID, nil)

			if total != tc.wantTotal || liveCount != tc.wantTotal {
				t.Fatalf("page counts: reachable=%d returned=%d want=%d", total, liveCount, tc.wantTotal)
			}
			if prefix != tc.wantPrefix || compact != tc.wantCompact {
				t.Fatalf("encoding counts: prefix=%d compact=%d, want prefix=%d compact=%d", prefix, compact, tc.wantPrefix, tc.wantCompact)
			}
			if len(leaves) != 2 {
				t.Fatalf("leaf count=%d want 2", len(leaves))
			}
			wantL0 := page.LeafLogChildRef(page.LeafLogPtr{FileID: 1, Offset: 4096})
			wantL1 := page.LeafLogChildRef(page.LeafLogPtr{FileID: 1, Offset: 8192})
			if leaves[0].ref != wantL0 || len(leaves[0].key) != 0 {
				t.Fatalf("leaf[0]=(len=%d, %+v), want (len=0, %+v)", len(leaves[0].key), leaves[0].ref, wantL0)
			}
			if leaves[1].ref != wantL1 || !bytes.Equal(leaves[1].key, sep) {
				t.Fatalf("leaf[1]=(len=%d, %+v), want (len=%d, %+v)", len(leaves[1].key), leaves[1].ref, len(sep), wantL1)
			}

			if _, err := shared.releaseDest(destID); err != nil {
				t.Fatalf("releaseDest(%d): %v", destID, err)
			}
			if len(trace.live) != 0 || len(trace.freed) != len(trace.ids) {
				t.Fatalf("leaked pages after release: live=%v alloc=%v freed=%v", trace.live, trace.ids, trace.freed)
			}
			if len(shared.dagByDest) != 0 || len(shared.dagBySource) != 0 {
				t.Fatalf("leaked DAG entries after release: byDest=%d bySource=%d", len(shared.dagByDest), len(shared.dagBySource))
			}
		})
	}
}

func TestVacuumClonePagerTreeSplitRootCompactChildRetries(t *testing.T) {
	cases := []struct {
		name           string
		size           int
		gap            int
		freeIDs        []uint64
		wantErr        error
		wantRootPrefix bool
		wantRootComp   bool
		wantTotal      uint64
		wantPrefix     uint64
		wantCompact    uint64
		wantLiveOnErr  int
	}{
		{
			name:           "compact-4059-gap128-spread-split",
			size:           4059,
			gap:            128,
			wantRootPrefix: true,
			wantRootComp:   true,
			wantTotal:      7,
			wantPrefix:     7,
			wantCompact:    7,
		},
		{
			name:           "compact-4056-gap1048577-spread-split",
			size:           4056,
			gap:            1048577,
			wantRootPrefix: false,
			wantRootComp:   false,
			wantTotal:      5,
			wantPrefix:     4,
			wantCompact:    4,
		},
		{
			name:          "compact-4059-gap128-all-spread",
			size:          4059,
			gap:           128,
			freeIDs:       []uint64{2, 100, 228, 20, 148, 10, 138},
			wantErr:       errSplitInternalRootNonConverging,
			wantLiveOnErr: 4, // cloneNodeSplit children; all wrap-attempt pages freed
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			newPager := func(name string, gap int) *pager.Pager {
				path := filepath.Join(t.TempDir(), name)
				if gap != 0 {
					if err := os.WriteFile(path, nil, 0o600); err != nil {
						t.Fatal(err)
					}
					if err := os.Truncate(path, int64((gap/4096+1)*4096)*page.PageSize); err != nil {
						t.Fatal(err)
					}
				}
				p, err := pager.Open(path, 16<<20)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() {
					if err := p.Close(); err != nil {
						t.Fatal(err)
					}
				})
				if gap == 0 {
					if _, err := p.Alloc(2); err != nil {
						t.Fatal(err)
					}
				}
				return p
			}

			src := newPager("src", 0)
			sep := bytes.Repeat([]byte("k"), tc.size)
			opts := node.BuilderOptions{
				InternalPrefixCompression: true,
				InternalCompactChildRefs:  true,
			}
			buildPage := func(keys [][]byte, refs ...page.ChildRef) uint64 {
				id, err := src.Alloc(1)
				if err != nil {
					t.Fatal(err)
				}
				buf, err := src.GetForWrite(id)
				if err != nil {
					t.Fatal(err)
				}
				b := node.NewBuilderWithOptions(buf, page.PageTypeInternal, opts)
				b.SetPageID(id)
				for j, k := range keys {
					if err := b.AddInternalChildRef(k, refs[j]); err != nil {
						t.Fatalf("AddInternalChildRef(%d, len=%d): %v", j, len(k), err)
					}
				}
				b.Finish()
				return id
			}
			left := buildPage([][]byte{nil}, page.LeafLogChildRef(page.LeafLogPtr{FileID: 1, Offset: 4096}))
			right := buildPage([][]byte{sep}, page.LeafLogChildRef(page.LeafLogPtr{FileID: 1, Offset: 8192}))
			root := buildPage([][]byte{nil, sep}, page.PageChildRef(left), page.PageChildRef(right))

			dst := newPager("dst", tc.gap)
			base := freelist.New(dst, 0)
			base.SetPreferAppend(false)
			base.SetFreelistRegion(0, 0)
			if len(tc.freeIDs) > 0 {
				for _, id := range tc.freeIDs {
					if err := base.Free(id); err != nil {
						t.Fatal(err)
					}
				}
			} else {
				g := uint64(tc.gap)
				for _, id := range []uint64{2, 31, 30, 20, 20 + g, 10, 10 + g} {
					if err := base.Free(id); err != nil {
						t.Fatal(err)
					}
				}
			}

			trace := newSplitRetryTraceAlloc(base)
			destID, err := vacuumClonePagerTreeWithLeafRefs(src, root, trace, dst, false)
			t.Logf("dest=%d alloc=%v freed=%v err=%v", destID, trace.ids, trace.freed, err)

			if tc.wantErr != nil {
				if err == nil || !bytes.Contains([]byte(err.Error()), []byte(tc.wantErr.Error())) {
					t.Fatalf("got err=%v, want %v", err, tc.wantErr)
				}
				if len(trace.live) != tc.wantLiveOnErr {
					t.Fatalf("live pages on error=%d (%v), want %d (alloc=%v freed=%v)",
						len(trace.live), trace.live, tc.wantLiveOnErr, trace.ids, trace.freed)
				}
				return
			}
			if err != nil {
				t.Fatalf("vacuumClonePagerTreeWithLeafRefs: %v", err)
			}
			if destID == 0 {
				t.Fatalf("vacuumClonePagerTreeWithLeafRefs returned zero root")
			}

			var (
				total   uint64
				prefix  uint64
				compact uint64
				leaves  []internalRewriteEntry
			)
			seen := make(map[uint64]struct{})
			var walk func(pid uint64, inherited []byte)
			walk = func(pid uint64, inherited []byte) {
				if _, dup := seen[pid]; dup {
					t.Fatalf("unexpected shared/cyclic page %d", pid)
				}
				seen[pid] = struct{}{}
				buf, gerr := dst.Get(pid)
				if gerr != nil {
					t.Fatalf("dst.Get(%d): %v", pid, gerr)
				}
				n := node.NewNode(buf)
				if !n.VerifyChecksum() {
					t.Fatalf("page %d checksum verification failed", pid)
				}
				if pid == destID {
					if n.InternalPrefixCompressedEnabled() != tc.wantRootPrefix || n.InternalCompactChildRefsEnabled() != tc.wantRootComp {
						t.Fatalf("root %d encoding prefix=%v compact=%v, want prefix=%v compact=%v",
							pid, n.InternalPrefixCompressedEnabled(), n.InternalCompactChildRefsEnabled(),
							tc.wantRootPrefix, tc.wantRootComp)
					}
				}
				total++
				if n.InternalPrefixCompressedEnabled() {
					prefix++
				}
				if n.InternalCompactChildRefsEnabled() {
					compact++
				}
				var prev []byte
				for j := uint16(0); j < n.Count(); j++ {
					k, ref, eerr := n.GetInternalEntryRefView(j)
					if eerr != nil {
						t.Fatalf("GetInternalEntryRefView(%d, %d): %v", pid, j, eerr)
					}
					if j > 0 && bytes.Compare(prev, k) >= 0 {
						t.Fatalf("page %d keys out of order at %d: prev_len=%d cur_len=%d", pid, j, len(prev), len(k))
					}
					prev = append(prev[:0], k...)
					effKey := append([]byte(nil), k...)
					if j == 0 && len(inherited) > 0 && len(effKey) == 0 {
						effKey = append([]byte(nil), inherited...)
					}
					if ref.Kind == page.ChildRefPage {
						walk(ref.Page, effKey)
					} else {
						leaves = append(leaves, internalRewriteEntry{key: effKey, ref: ref})
					}
				}
			}
			walk(destID, nil)

			if total != tc.wantTotal || uint64(len(trace.live)) != tc.wantTotal {
				t.Fatalf("page counts: reachable=%d live=%d want=%d (alloc=%v freed=%v)",
					total, len(trace.live), tc.wantTotal, trace.ids, trace.freed)
			}
			if prefix != tc.wantPrefix || compact != tc.wantCompact {
				t.Fatalf("encoding counts: prefix=%d compact=%d, want prefix=%d compact=%d",
					prefix, compact, tc.wantPrefix, tc.wantCompact)
			}
			wantL0 := page.LeafLogChildRef(page.LeafLogPtr{FileID: 1, Offset: 4096})
			wantL1 := page.LeafLogChildRef(page.LeafLogPtr{FileID: 1, Offset: 8192})
			if len(leaves) != 2 || leaves[0].ref != wantL0 || len(leaves[0].key) != 0 || leaves[1].ref != wantL1 || !bytes.Equal(leaves[1].key, sep) {
				t.Fatalf("unexpected leaves: %+v", leaves)
			}
			for pid := range seen {
				if err := trace.Free(pid); err != nil {
					t.Fatalf("Free(%d): %v", pid, err)
				}
			}
			if len(trace.live) != 0 || len(trace.freed) != len(trace.ids) {
				t.Fatalf("leaked pages after release: live=%v alloc=%v freed=%v", trace.live, trace.ids, trace.freed)
			}
		})
	}
}

func TestVacuumRecordingAllocatorSplitRootRetryNoDuplicateFrees(t *testing.T) {
	// Exercise the prepared-SYSTEM cloning path: vacuumClonePagerTreeWithLeafRefs
	// allocating through vacuumRecordingAllocator over a base freelist when a
	// split-root retry frees and reallocates pages, then discarding recorded.pages
	// via freeVacuumRetired.
	const gap = 128
	newPager := func(name string, withGap bool) *pager.Pager {
		path := filepath.Join(t.TempDir(), name)
		if withGap {
			if err := os.WriteFile(path, nil, 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.Truncate(path, int64((gap/4096+1)*4096)*page.PageSize); err != nil {
				t.Fatal(err)
			}
		}
		p, err := pager.Open(path, 16<<20)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := p.Close(); err != nil {
				t.Fatal(err)
			}
		})
		if !withGap {
			if _, err := p.Alloc(2); err != nil {
				t.Fatal(err)
			}
		}
		return p
	}

	src := newPager("src", false)
	sep := bytes.Repeat([]byte("k"), 4059)
	opts := node.BuilderOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  true,
	}
	buildPage := func(keys [][]byte, refs ...page.ChildRef) uint64 {
		id, err := src.Alloc(1)
		if err != nil {
			t.Fatal(err)
		}
		buf, err := src.GetForWrite(id)
		if err != nil {
			t.Fatal(err)
		}
		b := node.NewBuilderWithOptions(buf, page.PageTypeInternal, opts)
		b.SetPageID(id)
		for j, k := range keys {
			if err := b.AddInternalChildRef(k, refs[j]); err != nil {
				t.Fatalf("AddInternalChildRef(%d, len=%d): %v", j, len(k), err)
			}
		}
		b.Finish()
		return id
	}
	left := buildPage([][]byte{nil}, page.LeafLogChildRef(page.LeafLogPtr{FileID: 1, Offset: 4096}))
	right := buildPage([][]byte{sep}, page.LeafLogChildRef(page.LeafLogPtr{FileID: 1, Offset: 8192}))
	root := buildPage([][]byte{nil, sep}, page.PageChildRef(left), page.PageChildRef(right))

	dst := newPager("dst", true)
	base := freelist.New(dst, 0)
	base.SetPreferAppend(false)
	base.SetFreelistRegion(0, 0)
	for _, id := range []uint64{2, 31, 30, 20, 20 + gap, 10, 10 + gap} {
		if err := base.Free(id); err != nil {
			t.Fatal(err)
		}
	}

	trace := newSplitRetryTraceAlloc(base)
	recorded := newVacuumRecordingAllocator(trace)

	destID, err := vacuumClonePagerTreeWithLeafRefs(src, root, recorded, dst, false)
	if err != nil || destID == 0 {
		t.Fatalf("vacuumClonePagerTreeWithLeafRefs: dest=%d err=%v (alloc=%v freed=%v recorded=%v)",
			destID, err, trace.ids, trace.freed, recorded.pages)
	}

	// Verify recorded.pages has unique IDs matching the exact live set.
	seenRecorded := make(map[uint64]struct{}, len(recorded.pages))
	for _, id := range recorded.pages {
		if _, dup := seenRecorded[id]; dup {
			t.Fatalf("duplicate page %d in recorded.pages=%v", id, recorded.pages)
		}
		seenRecorded[id] = struct{}{}
	}
	if len(seenRecorded) != len(trace.live) {
		t.Fatalf("recorded.pages=%v (unique=%d) != live=%v (len=%d)",
			recorded.pages, len(seenRecorded), trace.live, len(trace.live))
	}
	for id := range trace.live {
		if _, ok := seenRecorded[id]; !ok {
			t.Fatalf("live page %d missing from recorded.pages=%v", id, recorded.pages)
		}
	}

	// Discard recorded.pages via freeVacuumRetired on the underlying allocator
	// (as cutover abort paths pass systemAlloc, systemPages.pages);
	// splitRetryTraceAlloc.Free fails immediately on any duplicate/unknown free.
	if err := freeVacuumRetired(trace, recorded.pages); err != nil {
		t.Fatalf("freeVacuumRetired(trace, recorded.pages): %v (alloc=%v freed=%v)", err, trace.ids, trace.freed)
	}
	if len(trace.live) != 0 || len(trace.freed) != len(trace.ids) {
		t.Fatalf("leaked or duplicate frees after discard: live=%v alloc=%v freed=%v",
			trace.live, trace.ids, trace.freed)
	}
}

func TestLeafGenerationPackStagedSplitRootRetryRetiresFailedWrapperPages(t *testing.T) {
	// A compact 4,056-byte separator with descending child IDs spaced 1,048,577
	// apart overflows compact encoding (4,097B) and falls back to a plain
	// 2-entry root (4,096B). Using leafGenerationPackPublishAllocator, the
	// resetAttempt hook (same callback used by cloneLeafGenerationPackStagedNode
	// and leafRefRewriteCtx.rewriteNode via freeOptionalAllocatedPages) must
	// retire the 2 failed wrapper pages without touching the original split
	// pages, leaving only reachable pages in publishAlloc.Pages() and zero
	// duplicate retirements on Rollback().
	dst, err := pager.Open(filepath.Join(t.TempDir(), "dst.db"), 16<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dst.Close() }()
	if _, err := dst.Alloc(2); err != nil {
		t.Fatal(err)
	}
	baseAlloc := freelist.New(dst, 0)
	if err := baseAlloc.EnableCOWV1(freelist.MustNewFreelistGenerationV1(1, 2, nil, nil), freelist.NewReservationLedger()); err != nil {
		t.Fatalf("EnableCOWV1: %v", err)
	}
	publishAlloc := &leafGenerationPackPublishAllocator{
		pager:           dst,
		allocator:       baseAlloc,
		retireCommitSeq: 7,
	}

	sep := bytes.Repeat([]byte("k"), 4056)
	origPages := []internalRewriteEntry{
		{key: nil, ref: page.PageChildRef(1048587)},
		{key: sep, ref: page.PageChildRef(10)},
	}
	rootOpts := node.BuilderOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  true,
	}

	var allocIDs []uint64
	allocPage := func(hint uint64) (uint64, []byte, error) {
		pid, allocErr := publishAlloc.Alloc(hint)
		if allocErr != nil {
			return 0, nil, allocErr
		}
		buf, getErr := publishAlloc.pager.GetForWrite(pid)
		if getErr != nil {
			return 0, nil, errors.Join(getErr, freeOptionalAllocatedPages(publishAlloc, []uint64{pid}))
		}
		allocIDs = append(allocIDs, pid)
		return pid, buf, nil
	}
	resetAttempt := func() error {
		retErr := freeOptionalAllocatedPages(publishAlloc, allocIDs)
		allocIDs = nil
		return retErr
	}

	destRoot, err := wrapSplitInternalLevelWithRetry(buildSplitInternalLevel, origPages, rootOpts, 1, allocPage, nil, resetAttempt)
	if err != nil || destRoot == 0 {
		t.Fatalf("wrapSplitInternalLevelWithRetry: dest=%d err=%v", destRoot, err)
	}

	buf, err := dst.Get(destRoot)
	if err != nil {
		t.Fatalf("dst.Get(%d): %v", destRoot, err)
	}
	n := node.NewNode(buf)
	if !n.VerifyChecksum() {
		t.Fatalf("root %d checksum verification failed", destRoot)
	}
	if n.InternalPrefixCompressedEnabled() || n.InternalCompactChildRefsEnabled() {
		t.Fatalf("expected plain root after retry, got prefix=%v compact=%v",
			n.InternalPrefixCompressedEnabled(), n.InternalCompactChildRefsEnabled())
	}
	if n.Count() != 2 {
		t.Fatalf("root count=%d want 2", n.Count())
	}
	for i, want := range origPages {
		k, ref, eerr := n.GetInternalEntryRefView(uint16(i))
		if eerr != nil {
			t.Fatalf("GetInternalEntryRefView(%d): %v", i, eerr)
		}
		if ref != want.ref || !bytes.Equal(k, want.key) {
			t.Fatalf("entry %d mismatch: got (len=%d, %+v) want (len=%d, %+v)", i, len(k), ref, len(want.key), want.ref)
		}
	}

	livePages := publishAlloc.Pages()
	if len(livePages) != 1 || livePages[0] != destRoot {
		t.Fatalf("publishAlloc.Pages()=%v, want [%d]", livePages, destRoot)
	}
	beforeRollback := baseAlloc.COWPrepareProfileV1()
	if !beforeRollback.Valid || beforeRollback.AllocatedPages != 3 || beforeRollback.RetiredPages != 2 {
		t.Fatalf("profile before Rollback=%+v, want Valid=true AllocatedPages=3 RetiredPages=2", beforeRollback)
	}
	if err := publishAlloc.Rollback(); err != nil {
		t.Fatalf("publishAlloc.Rollback: %v", err)
	}
	afterRollback := baseAlloc.COWPrepareProfileV1()
	if !afterRollback.Valid || afterRollback.AllocatedPages != 3 || afterRollback.RetiredPages != 3 {
		t.Fatalf("profile after Rollback=%+v, want Valid=true AllocatedPages=3 RetiredPages=3", afterRollback)
	}
}

func TestOrdinaryLeafRelocationAllocTrackerSplitRootRetryRetiresFailedWrapperPages(t *testing.T) {
	for _, cow := range []bool{true, false} {
		t.Run(fmt.Sprintf("cow=%v", cow), func(t *testing.T) {
			dst, err := pager.Open(filepath.Join(t.TempDir(), "dst.db"), 16<<20)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = dst.Close() }()
			if _, err := dst.Alloc(2); err != nil {
				t.Fatal(err)
			}
			baseAlloc := freelist.New(dst, 0)
			if cow {
				if err := baseAlloc.EnableCOWV1(freelist.MustNewFreelistGenerationV1(1, 2, nil, nil), freelist.NewReservationLedger()); err != nil {
					t.Fatalf("EnableCOWV1: %v", err)
				}
			}
			tracker := newAllocTracker(baseAlloc)

			sep := bytes.Repeat([]byte("k"), 4056)
			origPages := []internalRewriteEntry{
				{key: nil, ref: page.PageChildRef(1048587)},
				{key: sep, ref: page.PageChildRef(10)},
			}
			rootOpts := node.BuilderOptions{
				InternalPrefixCompression: true,
				InternalCompactChildRefs:  true,
			}

			var allocIDs []uint64
			allocPage := func(hint uint64) (uint64, []byte, error) {
				pid, allocErr := tracker.Alloc(hint)
				if allocErr != nil {
					return 0, nil, allocErr
				}
				buf, getErr := dst.GetForWrite(pid)
				if getErr != nil {
					return 0, nil, errors.Join(getErr, freeOptionalAllocatedPages(tracker, []uint64{pid}))
				}
				allocIDs = append(allocIDs, pid)
				return pid, buf, nil
			}
			resetAttempt := func() error {
				retErr := freeOptionalAllocatedPages(tracker, allocIDs)
				allocIDs = nil
				return retErr
			}

			destRoot, err := wrapSplitInternalLevelWithRetry(buildSplitInternalLevel, origPages, rootOpts, 1, allocPage, nil, resetAttempt)
			if err != nil || destRoot == 0 {
				t.Fatalf("wrapSplitInternalLevelWithRetry: dest=%d err=%v", destRoot, err)
			}

			livePages := tracker.Pages()
			if len(livePages) != 1 || livePages[0] != destRoot {
				t.Fatalf("tracker.Pages()=%v, want [%d]", livePages, destRoot)
			}
			if cow {
				beforeFreeAll := baseAlloc.COWPrepareProfileV1()
				if !beforeFreeAll.Valid || beforeFreeAll.AllocatedPages != 3 || beforeFreeAll.RetiredPages != 2 {
					t.Fatalf("profile before FreeAll=%+v, want Valid=true AllocatedPages=3 RetiredPages=2", beforeFreeAll)
				}
				if err := tracker.FreeAll(); err != nil {
					t.Fatalf("tracker.FreeAll: %v", err)
				}
				afterFreeAll := baseAlloc.COWPrepareProfileV1()
				if !afterFreeAll.Valid || afterFreeAll.AllocatedPages != 3 || afterFreeAll.RetiredPages != 3 {
					t.Fatalf("profile after FreeAll=%+v, want Valid=true AllocatedPages=3 RetiredPages=3", afterFreeAll)
				}
			} else {
				if err := tracker.FreeAll(); err != nil {
					t.Fatalf("tracker.FreeAll: %v", err)
				}
				if got := baseAlloc.Counters().ReclaimablePages(); got != 2 {
					t.Fatalf("reclaimable after FreeAll=%d, want 2 unique freed pages", got)
				}
			}
		})
	}
}

func TestVacuumCowPatchInternalTreeStalledBridgeConverges(t *testing.T) {
	// Exercise a real 3 -> 2 -> 2 -> 1 transition through cowPatchInternalTree:
	// start with a valid height-2 compact tree whose left height-1 child (2)
	// is filled with distinct small keys and whose right child (4) holds a
	// 4,059-byte separator. Inserting one more key into child 2 splits it into
	// two height-1 pages [40, 41] separated by a short key, so patchNode emits
	// 3 rootPages [40, 41, 4]. Level 1 packs (40,41)->148 and (4)->20 (3 -> 2).
	// Level 2 stalls at 2 -> 2 with adjacent IDs [30, 31], shrinking compact
	// child-ref width from 4 to 2 bytes, so the single in-loop bridge lets
	// level 3 wrap into a single compact root (50).
	const gap = 128
	path := filepath.Join(t.TempDir(), "dst.db")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(path, 4096*page.PageSize); err != nil {
		t.Fatal(err)
	}
	dst, err := pager.Open(path, 16<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dst.Close() }()

	opts := node.BuilderOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  true,
	}

	// Fill page 2 with distinct small keys until full so one insert splits it
	// into two height-1 pages separated by a short key.
	var baseLeaves []internalRewriteEntry
	buf2 := make([]byte, page.PageSize)
	b2 := node.NewBuilderWithOptions(buf2, page.PageTypeInternal, opts)
	b2.SetPageID(2)
	for i := 0; ; i++ {
		var k []byte
		if i > 0 {
			k = []byte(fmt.Sprintf("a-%04d", i))
		}
		ref := page.LeafLogChildRef(page.LeafLogPtr{FileID: 1, Offset: uint64(i+1) * 4096})
		if err := b2.AddInternalChildRef(k, ref); errors.Is(err, node.ErrNodeFull) {
			break
		} else if err != nil {
			t.Fatalf("fill page 2 (%d): %v", i, err)
		}
		baseLeaves = append(baseLeaves, internalRewriteEntry{key: k, ref: ref})
	}
	b2.Finish()
	if err := dst.Write(2, buf2); err != nil {
		t.Fatalf("dst.Write(2): %v", err)
	}
	if len(baseLeaves) < 4 {
		t.Fatalf("expected >=4 leaves in packed page 2, got %d", len(baseLeaves))
	}

	// Page 4 holds the 4,059-byte separator; height-2 root 5 points to [2, 4]
	// (adjacent IDs fit 4,096B compact!).
	sep := bytes.Repeat([]byte("k"), 4059)
	sepLeaf := page.LeafLogChildRef(page.LeafLogPtr{FileID: 1, Offset: 1 << 20})
	writePage := func(id uint64, keys [][]byte, refs ...page.ChildRef) {
		buf := make([]byte, page.PageSize)
		b := node.NewBuilderWithOptions(buf, page.PageTypeInternal, opts)
		b.SetPageID(id)
		for i, k := range keys {
			if err := b.AddInternalChildRef(k, refs[i]); err != nil {
				t.Fatalf("AddInternalChildRef(%d, len=%d): %v", i, len(k), err)
			}
		}
		b.Finish()
		if err := dst.Write(id, buf); err != nil {
			t.Fatalf("dst.Write(%d): %v", id, err)
		}
	}
	writePage(4, [][]byte{sep}, sepLeaf)
	writePage(5, [][]byte{nil, sep}, page.PageChildRef(2), page.PageChildRef(4))

	base := freelist.New(dst, 0)
	base.SetPreferAppend(false)
	base.SetFreelistRegion(0, 0)
	// LIFO pop order (from right to left):
	// - patchNode writes split height-1 pages 40 and 41 -> rootPages = [40, 41, 4] (3 pages)
	// - Attempt 1 (compact): level 1 packs (40,41)->148, (4)->20; level 2 stalls (148)->30, (20)->31 -> frees
	// - Attempt 2 (plain): level 1 packs (40,41)->31, (4)->30; level 2 overflows (4099 > 4096) -> frees
	// - Attempt 3 (compact + 1 bridge): level 1 packs -> [148, 20], level 2 bridges -> [30, 31], level 3 -> 50
	for _, id := range []uint64{50, 31, 30, 20, 20 + gap, 41, 40} {
		if err := base.Free(id); err != nil {
			t.Fatal(err)
		}
	}

	trace := newSplitRetryTraceAlloc(base)
	for _, id := range []uint64{2, 4, 5} {
		trace.ids = append(trace.ids, id)
		trace.live[id] = 1
	}
	shared := newVacuumSharedCollectionRoots(trace, nil, bulk.BuildOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  true,
	})
	shared.dagByDest[2] = &vacuumSharedPageNode{destPageID: 2, refCount: 1}
	shared.dagByDest[4] = &vacuumSharedPageNode{destPageID: 4, refCount: 1}
	shared.dagByDest[5] = &vacuumSharedPageNode{destPageID: 5, children: []uint64{2, 4}, refCount: 1}

	extraKey := []byte(fmt.Sprintf("a-%04d", len(baseLeaves)))
	extraLeaf := page.LeafLogChildRef(page.LeafLogPtr{FileID: 2, Offset: 4096})
	ops := []vacuumLeafRefDeltaOp{{key: extraKey, childRef: extraLeaf}}

	newRoot, newly, err := shared.cowPatchInternalTree(dst, 5, ops, opts)
	t.Logf("newRoot=%d newly=%d alloc=%v freed=%v err=%v", newRoot, newly, trace.ids, trace.freed, err)
	if err != nil || newRoot == 0 {
		t.Fatalf("cowPatchInternalTree stalled bridge: root=%d newly=%d err=%v (alloc=%v freed=%v)",
			newRoot, newly, err, trace.ids, trace.freed)
	}

	// Verify checksums, separator ordering, and exact leaf references.
	var leaves []internalRewriteEntry
	seen := make(map[uint64]struct{})
	var walk func(pid uint64, inherited []byte)
	walk = func(pid uint64, inherited []byte) {
		if _, dup := seen[pid]; dup {
			t.Fatalf("unexpected shared/cyclic page %d", pid)
		}
		seen[pid] = struct{}{}
		buf, gerr := dst.Get(pid)
		if gerr != nil {
			t.Fatalf("dst.Get(%d): %v", pid, gerr)
		}
		n := node.NewNode(buf)
		if !n.VerifyChecksum() {
			t.Fatalf("page %d checksum verification failed", pid)
		}
		var prev []byte
		for j := uint16(0); j < n.Count(); j++ {
			k, ref, eerr := n.GetInternalEntryRefView(j)
			if eerr != nil {
				t.Fatalf("GetInternalEntryRefView(%d, %d): %v", pid, j, eerr)
			}
			if j > 0 && bytes.Compare(prev, k) >= 0 {
				t.Fatalf("page %d keys out of order at %d", pid, j)
			}
			prev = append(prev[:0], k...)
			effKey := append([]byte(nil), k...)
			if j == 0 && len(inherited) > 0 && len(effKey) == 0 {
				effKey = append([]byte(nil), inherited...)
			}
			if ref.Kind == page.ChildRefPage {
				walk(ref.Page, effKey)
			} else {
				leaves = append(leaves, internalRewriteEntry{key: effKey, ref: ref})
			}
		}
	}
	walk(newRoot, nil)

	wantLeaves := append(append([]internalRewriteEntry(nil), baseLeaves...),
		internalRewriteEntry{key: extraKey, ref: extraLeaf},
		internalRewriteEntry{key: sep, ref: sepLeaf},
	)
	if len(leaves) != len(wantLeaves) {
		t.Fatalf("leaf count=%d want %d", len(leaves), len(wantLeaves))
	}
	for i, want := range wantLeaves {
		if leaves[i].ref != want.ref || !bytes.Equal(leaves[i].key, want.key) {
			t.Fatalf("leaf[%d] mismatch: got (len=%d, %+v) want (len=%d, %+v)",
				i, len(leaves[i].key), leaves[i].ref, len(want.key), want.ref)
		}
	}

	// Release both old root (5) and new root (newRoot) — every allocated page
	// must be freed cleanly with zero leaks and zero DAG entries left.
	if _, err := shared.releaseDest(newRoot); err != nil {
		t.Fatalf("releaseDest(newRoot): %v", err)
	}
	if _, err := shared.releaseDest(5); err != nil {
		t.Fatalf("releaseDest(5): %v", err)
	}
	if len(trace.live) != 0 || len(trace.freed) != len(trace.ids) {
		t.Fatalf("leaked pages after release: live=%v alloc=%v freed=%v", trace.live, trace.ids, trace.freed)
	}
	if len(shared.dagByDest) != 0 || len(shared.dagBySource) != 0 {
		t.Fatalf("leaked DAG entries after release: byDest=%d bySource=%d", len(shared.dagByDest), len(shared.dagBySource))
	}

	// Also assert the literal 3 -> 2 -> 2 -> 1 wrapSplitInternalLevelWithRetry
	// transition directly (since patchNode's writePatchedInternalPages already
	// packs [40, 41, 4] -> [148, 20] before calling the wrapper).
	t.Run("wrap-3-to-2-to-2-to-1", func(t *testing.T) {
		p2Path := filepath.Join(t.TempDir(), "wrap.db")
		if err := os.WriteFile(p2Path, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Truncate(p2Path, 4096*page.PageSize); err != nil {
			t.Fatal(err)
		}
		p2, err := pager.Open(p2Path, 16<<20)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = p2.Close() }()
		fl := freelist.New(p2, 0)
		fl.SetPreferAppend(false)
		fl.SetFreelistRegion(0, 0)
		// Attempt 1 (compact): level 1 (3->2) pops 148, 20; level 2 (2->2) pops 30, 31 -> frees 148,20,30,31
		// Attempt 2 (plain): level 1 (3->2) pops 31, 30; level 2 overflows -> frees 31,30,20,148
		// Attempt 3 (compact + 1 bridge): level 1 pops 148,20 (3->2); level 2 pops 30,31 (2->2, bridge consumed); level 3 pops 50 (2->1)
		for _, id := range []uint64{50, 31, 30, 20, 20 + gap} {
			if err := fl.Free(id); err != nil {
				t.Fatal(err)
			}
		}
		tr := newSplitRetryTraceAlloc(fl)
		var allocIDs []uint64
		var levelSizes []int
		wrappedBuild := func(entries []internalRewriteEntry, o node.BuilderOptions, hint uint64, ap func(uint64) (uint64, []byte, error), wp func(uint64, []byte) error) ([]internalRewriteEntry, error) {
			next, berr := buildSplitPatchedInternalLevel(entries, o, hint, ap, wp)
			if berr == nil {
				levelSizes = append(levelSizes, len(next))
			}
			return next, berr
		}
		ap := func(hint uint64) (uint64, []byte, error) {
			pid, aerr := tr.Alloc(hint)
			if aerr != nil {
				return 0, nil, aerr
			}
			allocIDs = append(allocIDs, pid)
			return pid, make([]byte, page.PageSize), nil
		}
		wp := func(pid uint64, data []byte) error { return p2.Write(pid, data) }
		reset := func() error {
			for _, pid := range allocIDs {
				if ferr := tr.Free(pid); ferr != nil {
					return ferr
				}
			}
			allocIDs = nil
			return nil
		}
		three := []internalRewriteEntry{
			{key: nil, ref: page.PageChildRef(40)},
			{key: []byte("a"), ref: page.PageChildRef(41)},
			{key: sep, ref: page.PageChildRef(4)},
		}
		root, werr := wrapSplitInternalLevelWithRetry(wrappedBuild, three, opts, 5, ap, wp, reset)
		t.Logf("root=%d levelSizes=%v alloc=%v freed=%v err=%v", root, levelSizes, tr.ids, tr.freed, werr)
		if werr != nil || root != 50 {
			t.Fatalf("expected root=50 err=nil, got root=%d err=%v (levels=%v alloc=%v freed=%v)", root, werr, levelSizes, tr.ids, tr.freed)
		}
		// Final compact attempt must record 3 -> 2 -> 2 -> 1.
		tail := levelSizes[len(levelSizes)-3:]
		if len(levelSizes) < 3 || tail[0] != 2 || tail[1] != 2 || tail[2] != 1 {
			t.Fatalf("expected final attempt transitions [2 2 1], got levelSizes=%v", levelSizes)
		}
		if len(tr.live) != 5 {
			t.Fatalf("expected 5 live pages [148 20 30 31 50], got %v", tr.live)
		}
		if err := reset(); err != nil {
			t.Fatalf("cleanup reset: %v", err)
		}
		if len(tr.live) != 0 || len(tr.freed) != len(tr.ids) {
			t.Fatalf("leaked pages: live=%v alloc=%v freed=%v", tr.live, tr.ids, tr.freed)
		}
	})
}
