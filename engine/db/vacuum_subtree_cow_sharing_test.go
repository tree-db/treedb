package db

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"treedb.dev/engine/page"
	"treedb.dev/internal/bulk"
	"treedb.dev/internal/freelist"
	"treedb.dev/internal/iterator"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
	"treedb.dev/internal/pager"
	"treedb.dev/internal/rootpublication"
	"treedb.dev/internal/tree"
)

func openOuterLeafSubtreeTestDB(t *testing.T, dir string) (*DB, *rewriteWriter) {
	t.Helper()
	opts := Options{
		Dir:                        dir,
		ChunkSize:                  64 << 10,
		Durability:                 DurabilityWALOffRelaxed,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
		LeafPrefixCompression:      false,
		IndexColumnarLeaves:        false,
		IndexPackedValuePtr:        true,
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

func makeSubtreeHotKey(i int) []byte {
	// 120-byte keys without shared prefix compression keep internal fanout
	// modest so ~15k entries produce 100+ internal pages quickly in tests.
	return []byte(fmt.Sprintf("%08d-%0111d", i, i*7919))
}

func makeSubtreeHotVal(i int, version int) []byte {
	return []byte(fmt.Sprintf("v%04d:k%08d:%0240d", version, i, i))
}

func buildSubtreeHotInitialMemtable(t *testing.T, count int) memtable.Table {
	t.Helper()
	mt, err := memtable.NewWithCapacityMode(4<<20, memtable.ModeBTree)
	if err != nil {
		t.Fatalf("memtable.NewWithCapacityMode: %v", err)
	}
	for i := 0; i < count; i++ {
		mt.Set(makeSubtreeHotKey(i), makeSubtreeHotVal(i, 0))
	}
	mt.Freeze()
	return mt
}

func applySubtreeHotDelta(t *testing.T, d *DB, descKey []byte, baseRoot uint64, mutatedIdx int, version int) uint64 {
	t.Helper()
	mt, err := memtable.NewWithCapacityMode(4<<10, memtable.ModeBTree)
	if err != nil {
		t.Fatalf("memtable.NewWithCapacityMode: %v", err)
	}
	mt.Set(makeSubtreeHotKey(mutatedIdx), makeSubtreeHotVal(mutatedIdx, version))
	mt.Freeze()
	_, rootIDs, err := d.PublishOrderedRootDeltaGroupWithSystemDeltaBuilder([]OrderedRootDeltaPublishInput{{
		BaseRoot:      baseRoot,
		Iter:          mt.NewIterator(nil, nil),
		StoragePolicy: OrderedRootStorageValueLogLeaves,
	}}, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
		return mustFrozenRawMemtable(t, string(descKey), encodeCollectionRootDescriptorRootID(rootIDs[0])).NewIterator(nil, nil), nil
	})
	if err != nil {
		t.Fatalf("PublishOrderedRootDeltaGroupWithSystemDeltaBuilder v%d: %v", version, err)
	}
	return rootIDs[0]
}

func verifySubtreeHotCollection(t *testing.T, p *pager.Pager, reader tree.ValueLogReader, rootID uint64, count int, mutatedVersions map[int]int) {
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
		wantKey := makeSubtreeHotKey(seen)
		wantVer := mutatedVersions[seen]
		wantVal := makeSubtreeHotVal(seen, wantVer)
		if !bytes.Equal(it.Key(), wantKey) {
			t.Fatalf("root %d entry %d key mismatch: got=%q want=%q", rootID, seen, it.Key(), wantKey)
		}
		if !bytes.Equal(it.Value(), wantVal) {
			t.Fatalf("root %d entry %d (ver %d) value mismatch", rootID, seen, wantVer)
		}
		seen++
		it.Next()
	}
	if err := it.Error(); err != nil {
		t.Fatalf("iterator error on root %d: %v", rootID, err)
	}
	if seen != count {
		t.Fatalf("root %d entry count=%d want %d", rootID, seen, count)
	}
}

func TestVacuumIndexOnlineSubtreeCOWSharingSingleHotCollectionFencedCutover(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on windows")
	}

	dir := t.TempDir()
	d, leafLog := openOuterLeafSubtreeTestDB(t, dir)
	closed := false
	defer func() {
		if !closed {
			_ = d.Close()
			_ = leafLog.Close()
		}
	}()

	const hotEntries = 32000
	hotDescKey := []byte(vacuumCollectionRootDescriptorPrefix + "spans")

	mtInit := buildSubtreeHotInitialMemtable(t, hotEntries)
	_, initialRoots, err := d.PublishOrderedRootGroupWithSystemBuilder([]OrderedRootPublishInput{{
		Iter:          mtInit.NewIterator(nil, nil),
		StoragePolicy: OrderedRootStorageValueLogLeaves,
	}}, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
		return mustFrozenRawMemtable(t, string(hotDescKey), encodeCollectionRootDescriptorRootID(rootIDs[0])).NewIterator(nil, nil), nil
	})
	if err != nil {
		t.Fatalf("initial publish: %v", err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint v0: %v", err)
	}

	curRoot := initialRoots[0]
	hotPages, err := vacuumCountPagerTreePages(d.idx.Load().pager, curRoot)
	if err != nil {
		t.Fatalf("count hot collection internal pages: %v", err)
	}
	t.Logf("single hot outer-leaf collection internal pages=%d", hotPages)
	if hotPages < 80 {
		t.Fatalf("expected >= 80 internal pages in hot collection, got %d", hotPages)
	}

	// Mutate 1 key so durable slot 0 and durable slot 1 diverge by 1 COW path.
	mutatedVersions := map[int]int{}
	version := 1
	mutatedVersions[10] = version
	curRoot = applySubtreeHotDelta(t, d, hotDescKey, curRoot, 10, version)
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint v1: %v", err)
	}

	// Set a tight fenced cutover budget strictly smaller than the single hot
	// collection's page count. Without subtree-level COW sharing, fenced
	// cutover would charge all hotPages and abort with ErrVacuumConcurrentMutation.
	d.vacuumFencedCutoverMaxPagesOverride = hotPages / 3
	if d.vacuumFencedCutoverMaxPagesOverride < 32 {
		d.vacuumFencedCutoverMaxPagesOverride = 32
	}

	// On every cutover attempt, COW-mutate a single key in the hot collection
	// so every deferred pass and the fenced final cutover see a freshly mutated
	// root ID for the same large collection.
	prevVersions := make(map[int]int)
	d.vacuumBeforeCutoverHook = func(_ int) {
		prevVersions = make(map[int]int, len(mutatedVersions))
		for k, v := range mutatedVersions {
			prevVersions[k] = v
		}
		version++
		idx := (version * 997) % hotEntries
		mutatedVersions[idx] = version
		curRoot = applySubtreeHotDelta(t, d, hotDescKey, curRoot, idx, version)
	}

	stats, err := d.VacuumIndexOnlineWithStats(context.Background())
	if err != nil {
		t.Fatalf("VacuumIndexOnlineWithStats: %v", err)
	}
	t.Logf("subtree COW sharing stats: hotPages=%d budget=%d OlderRootRebuilds=%d OlderRootRebuiltPages=%d ReplacementPagerPages=%d Deferred=%d Fenced=%d",
		hotPages, d.vacuumFencedCutoverMaxPagesOverride, stats.OlderRootRebuilds, stats.OlderRootRebuiltPages,
		stats.ReplacementPagerPages, stats.DeferredCutovers, stats.FencedFinalCutovers)

	if !stats.WorkCompleted {
		t.Fatalf("expected WorkCompleted=true, stats=%+v", stats)
	}
	if stats.DeferredCutovers != vacuumCutoverMaxDefers {
		t.Fatalf("DeferredCutovers=%d want %d", stats.DeferredCutovers, vacuumCutoverMaxDefers)
	}
	if stats.FencedFinalCutovers != 1 {
		t.Fatalf("FencedFinalCutovers=%d want 1", stats.FencedFinalCutovers)
	}
	if stats.ConcurrentMutationAborts != 0 {
		t.Fatalf("ConcurrentMutationAborts=%d want 0", stats.ConcurrentMutationAborts)
	}
	if stats.OlderRootRebuilds == 0 {
		t.Fatalf("expected OlderRootRebuilds > 0, stats=%+v", stats)
	}
	if stats.OlderRootRebuiltPages >= hotPages/2 {
		t.Fatalf("expected OlderRootRebuiltPages (%d) << hotPages (%d) via subtree COW sharing; stats=%+v",
			stats.OlderRootRebuiltPages, hotPages, stats)
	}
	if stats.ReplacementPagerPages >= hotPages*3/2 {
		t.Fatalf("expected ReplacementPagerPages (%d) near 1x hotPages (%d), not 2x; stats=%+v",
			stats.ReplacementPagerPages, hotPages, stats)
	}

	// Verify BOTH durable slots directly in the replacement pager.
	newPager := d.idx.Load().pager
	sel, err := selectDurableRootV1(newPager, newPager.PageCount(), nil, dependencyDirectoryStructureValidatorV2(newPager))
	if err != nil {
		t.Fatalf("selectDurableRootV1 after vacuum: %v", err)
	}
	activeSlot := sel.Slot
	olderSlot := activeSlot ^ 1
	activeSys := sel.SlotRecords[activeSlot].SystemRootPageID
	olderSys := sel.SlotRecords[olderSlot].SystemRootPageID
	activeHot := readCollectionRootIDFromSystemRoot(t, newPager, d.valueLogManager, activeSys, hotDescKey)
	olderHot := readCollectionRootIDFromSystemRoot(t, newPager, d.valueLogManager, olderSys, hotDescKey)
	if activeHot == 0 || olderHot == 0 || activeHot == olderHot {
		t.Fatalf("expected distinct non-zero hot roots across slots: active=%d older=%d", activeHot, olderHot)
	}
	verifySubtreeHotCollection(t, newPager, d.valueLogManager, activeHot, hotEntries, mutatedVersions)
	verifySubtreeHotCollection(t, newPager, d.valueLogManager, olderHot, hotEntries, prevVersions)

	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := leafLog.Close(); err != nil {
		t.Fatalf("leafLog.Close: %v", err)
	}
	closed = true

	// Fallback-slot recovery check: save index.db, corrupt the active meta slot
	// in place (preserving outer-leaf-log file inodes recorded in the durable
	// dependency manifest), prove slot ^ 1 recovers 100% intact, then restore
	// index.db for the primary reopen check below.
	indexPath := filepath.Join(dir, indexFileName)
	origIndexBytes, err := os.ReadFile(indexPath)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", indexPath, err)
	}
	_, fallbackSeq := corruptActiveMetaSlotOnDisk(t, dir)

	fbDB, fbLeafLog := openOuterLeafSubtreeTestDB(t, dir)
	if fbDB.state.Load().CommitSeq != fallbackSeq {
		_ = fbDB.Close()
		_ = fbLeafLog.Close()
		t.Fatalf("fallback commitSeq=%d want %d", fbDB.state.Load().CommitSeq, fallbackSeq)
	}
	fbHot := readCollectionRootIDFromSystemRoot(t, fbDB.idx.Load().pager, fbDB.valueLogManager, fbDB.state.Load().SystemRootPageID, hotDescKey)
	verifySubtreeHotCollection(t, fbDB.idx.Load().pager, fbDB.valueLogManager, fbHot, hotEntries, prevVersions)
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

	// Reopen primary DB, perform subsequent COW commits + Checkpoint to
	// supersede slot ^ 1, close, and verify 0 unaccounted (leaked) index pages.
	reDB, reLeafLog := openOuterLeafSubtreeTestDB(t, dir)
	reRoot := readCollectionRootIDFromSystemRoot(t, reDB.idx.Load().pager, reDB.valueLogManager, reDB.state.Load().SystemRootPageID, hotDescKey)
	for step := 0; step < 4; step++ {
		version++
		idx := (version * 1301) % hotEntries
		mutatedVersions[idx] = version
		reRoot = applySubtreeHotDelta(t, reDB, hotDescKey, reRoot, idx, version)
	}
	if err := reDB.Checkpoint(); err != nil {
		_ = reDB.Close()
		_ = reLeafLog.Close()
		t.Fatalf("post-vacuum Checkpoint: %v", err)
	}
	verifySubtreeHotCollection(t, reDB.idx.Load().pager, reDB.valueLogManager, reRoot, hotEntries, mutatedVersions)
	// Collect collection root IDs from both durable slots before closing so
	// outer-leaf-backed system roots are resolved via valueLogManager.
	rePager := reDB.idx.Load().pager
	reSel, err := selectDurableRootV1(rePager, rePager.PageCount(), nil, dependencyDirectoryStructureValidatorV2(rePager))
	if err != nil {
		_ = reDB.Close()
		_ = reLeafLog.Close()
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
			_ = reDB.Close()
			_ = reLeafLog.Close()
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
		t.Fatalf("unaccounted (leaked) pages after VacuumIndexOnline + superseding slot^1 = %d, want 0", leaked)
	}
}

func countUnaccountedIndexPagesWithExtraRootsForTest(t *testing.T, indexPath string, extraRoots []uint64) uint64 {
	t.Helper()
	raw, err := os.ReadFile(indexPath)
	if err != nil {
		t.Fatalf("read %s: %v", indexPath, err)
	}
	src := rawTestIndexSource(raw)
	totalPages := uint64(len(raw) / page.PageSize)

	reachable := make(map[uint64]struct{})
	var walkTree func(uint64)
	walkTree = func(rootID uint64) {
		if rootID == 0 || rootID >= totalPages {
			return
		}
		if _, ok := reachable[rootID]; ok {
			return
		}
		reachable[rootID] = struct{}{}
		img, err := src.ReadPage(rootID)
		if err != nil {
			return
		}
		n := node.NewNode(img)
		if n.Type() == page.PageTypeInternal {
			for i := uint16(0); i < n.Count(); i++ {
				_, ref, err := n.GetInternalEntryRefView(i)
				if err == nil && ref.Kind == page.ChildRefPage {
					walkTree(ref.Page)
				}
			}
		}
	}

	var bestRec rootpublication.DurableRootRecordV1
	var bestSeq uint64
	for slot := uint64(0); slot < 2; slot++ {
		img, err := src.ReadPage(slot)
		if err != nil || !page.VerifyChecksumNonMutating(img) {
			continue
		}
		meta, err := page.DecodeDurableMetaV1(img[page.PageHeaderSize:])
		if err != nil || meta.CommitSeq == 0 {
			continue
		}
		recImg, err := src.ReadPage(meta.RootRecordPageID)
		if err != nil {
			continue
		}
		rec, err := rootpublication.DecodeDurableRootRecordV1(recImg, meta.RootRecordPageID, meta.RootRecordDigest)
		if err != nil {
			continue
		}
		walkTree(rec.UserRootPageID)
		walkTree(rec.SystemRootPageID)
		if rec.Directory.RootPageID != 0 {
			walkTree(rec.Directory.RootPageID)
		}
		if meta.CommitSeq > bestSeq {
			bestSeq = meta.CommitSeq
			bestRec = rec
		}
	}
	for _, rootID := range extraRoots {
		walkTree(rootID)
	}

	gen, err := freelist.LoadGenerationV1(src, bestRec.Freelist)
	if err != nil {
		t.Fatalf("LoadGenerationV1: %v", err)
	}
	highWater := gen.HighWater()
	if totalPages < highWater {
		highWater = totalPages
	}
	for id := range reachable {
		if id >= 2 && id < highWater && gen.Allocatable(id) {
			t.Fatalf("freelist corruption: reachable page %d is marked allocatable", id)
		}
	}
	var leaked uint64
	for id := uint64(2); id < highWater; id++ {
		if _, ok := reachable[id]; ok {
			continue
		}
		if gen.Allocatable(id) {
			continue
		}
		if unused, err := gen.SnapshotPageUnusedV1(id, ^uint64(0)); err == nil && unused {
			continue
		}
		img, err := src.ReadPage(id)
		if err != nil {
			continue
		}
		switch node.NewNode(img).Type() {
		case page.PageTypeFreelistGeneration,
			page.PageTypeFreelistIndex,
			page.PageTypeFreelistChunk,
			page.PageTypeFreelistReservation,
			page.PageTypeDependencyManifest,
			page.PageTypeDurableRootRecord:
			continue
		}
		leaked++
	}
	return leaked
}

type trackingVacuumCollectionAlloc struct {
	p           *pager.Pager
	live        map[uint64]struct{}
	allocCount  int
	freeCount   int
	doubleFrees int
}

func newTrackingVacuumCollectionAlloc(p *pager.Pager) *trackingVacuumCollectionAlloc {
	return &trackingVacuumCollectionAlloc{
		p:    p,
		live: make(map[uint64]struct{}),
	}
}

func (a *trackingVacuumCollectionAlloc) Alloc(_ uint64) (uint64, error) {
	id, err := a.p.Alloc(1)
	if err != nil {
		return 0, err
	}
	a.live[id] = struct{}{}
	a.allocCount++
	return id, nil
}

func (a *trackingVacuumCollectionAlloc) Free(id uint64) error {
	if _, ok := a.live[id]; !ok {
		a.doubleFrees++
		return fmt.Errorf("double free or unknown page %d", id)
	}
	delete(a.live, id)
	a.freeCount++
	return nil
}

func TestVacuumSharedCollectionRootsDAGRefcountStress(t *testing.T) {
	dir := t.TempDir()
	d, leafLog := openOuterLeafSubtreeTestDB(t, dir)
	defer func() {
		_ = d.Close()
		_ = leafLog.Close()
	}()

	const hotEntries = 6000
	hotDescKey := []byte(vacuumCollectionRootDescriptorPrefix + "dagstress")
	mtInit := buildSubtreeHotInitialMemtable(t, hotEntries)
	_, initialRoots, err := d.PublishOrderedRootGroupWithSystemBuilder([]OrderedRootPublishInput{{
		Iter:          mtInit.NewIterator(nil, nil),
		StoragePolicy: OrderedRootStorageValueLogLeaves,
	}}, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
		return mustFrozenRawMemtable(t, string(hotDescKey), encodeCollectionRootDescriptorRootID(rootIDs[0])).NewIterator(nil, nil), nil
	})
	if err != nil {
		t.Fatalf("initial publish: %v", err)
	}

	// Pin all generations via open snapshots so source page IDs are never
	// recycled while testing DAG sharing across 8 COW generations.
	const gens = 8
	snaps := make([]*Snapshot, 0, gens)
	sourceRoots := make([]uint64, 0, gens)
	curRoot := initialRoots[0]
	for g := 0; g < gens; g++ {
		if g > 0 {
			curRoot = applySubtreeHotDelta(t, d, hotDescKey, curRoot, (g*313)%hotEntries, g)
		}
		snap := d.AcquireSnapshot()
		if snap == nil {
			t.Fatalf("AcquireSnapshot gen %d returned nil", g)
		}
		snaps = append(snaps, snap)
		sourceRoots = append(sourceRoots, curRoot)
	}
	defer func() {
		for _, s := range snaps {
			_ = s.Close()
		}
	}()

	dstPager, err := pager.Open(filepath.Join(t.TempDir(), "dst.db"), 64<<10)
	if err != nil {
		t.Fatalf("pager.Open dst: %v", err)
	}
	defer func() { _ = dstPager.Close() }()
	if _, err := dstPager.Alloc(2); err != nil {
		t.Fatalf("dstPager.Alloc meta: %v", err)
	}

	alloc := newTrackingVacuumCollectionAlloc(dstPager)
	opts := bulk.BuildOptions{}
	shared := newVacuumSharedCollectionRoots(alloc, nil, opts)
	srcPager := snaps[0].idx.pager

	// Acquire gen 0 (full clone).
	dest0, newly0, handled, err := shared.acquireSubtree(srcPager, sourceRoots[0], dstPager, opts, nil)
	if err != nil || !handled || dest0 == 0 || newly0 < 20 {
		t.Fatalf("acquireSubtree gen0: dest=%d newly=%d handled=%v err=%v", dest0, newly0, handled, err)
	}

	// Acquire gen 1 (1-key COW delta): must allocate only O(height) pages!
	dest1, newly1, handled, err := shared.acquireSubtree(srcPager, sourceRoots[1], dstPager, opts, nil)
	if err != nil || !handled || dest1 == 0 {
		t.Fatalf("acquireSubtree gen1: dest=%d newly=%d handled=%v err=%v", dest1, newly1, handled, err)
	}
	if newly1 >= newly0/2 {
		t.Fatalf("expected gen1 newlyAllocated (%d) << gen0 (%d)", newly1, newly0)
	}

	// exclusivePages([dest0]) must contain ONLY dest0's exclusive COW path!
	excl0 := shared.exclusivePages([]uint64{dest0})
	if uint64(len(excl0)) == 0 || uint64(len(excl0)) >= newly0/2 {
		t.Fatalf("expected small exclusivePages for dest0: got %d (total=%d)", len(excl0), newly0)
	}

	// Verify countRetiredDAGPagesBounded with retained set from gen2.
	retained := make(map[uint64]struct{})
	diffCount, exceeded, err := vacuumCountPagerTreePagesBoundedWithShared(srcPager, sourceRoots[2], newly0/2, shared, retained)
	if err != nil || exceeded || diffCount == 0 || diffCount >= newly0/2 {
		t.Fatalf("bounded diff count for gen2: count=%d exceeded=%v err=%v (newly0=%d)", diffCount, exceeded, err, newly0)
	}
	retired1, exceeded := shared.countRetiredDAGPagesBounded([]uint64{dest1}, retained, newly0/2)
	if exceeded || retired1 >= newly0/2 {
		t.Fatalf("countRetiredDAGPagesBounded(dest1): retired=%d exceeded=%v (newly0=%d)", retired1, exceeded, newly0)
	}

	// Regression check: two older-only roots sharing descendants (refCount == 2
	// internally, 0 outside the retired set) must be captured by both
	// exclusivePages and countRetiredDAGPagesBounded!
	{
		// Acquire gen 2 as the "current basis", keeping dest0 and dest1 as two
		// distinct older-only roots. Any page present in BOTH dest0 and dest1
		// (e.g., an internal node along gen 1's path that gen 2 later mutated)
		// or simply passing [dest0, dest1] when neither is retained must capture
		// 100% of pages reachable exclusively from {dest0, dest1}.
		dest2, _, ok, err := shared.acquireSubtree(srcPager, sourceRoots[2], dstPager, opts, nil)
		if err != nil || !ok || dest2 == 0 {
			t.Fatalf("acquireSubtree gen2 for multi-root check: dest=%d ok=%v err=%v", dest2, ok, err)
		}
		exclPair := shared.exclusivePages([]uint64{dest0, dest1})
		exclSet := make(map[uint64]struct{}, len(exclPair))
		for _, id := range exclPair {
			exclSet[id] = struct{}{}
		}
		retiredPair, exceededPair := shared.countRetiredDAGPagesBounded([]uint64{dest0, dest1}, nil, uint64(alloc.allocCount))
		if exceededPair || retiredPair != uint64(len(exclSet)) {
			t.Fatalf("multi-root retired=%d (exceeded=%v) != exclusivePages len=%d", retiredPair, exceededPair, len(exclSet))
		}
		// Release dest2 so the sliding loop below starts cleanly from dest0/dest1.
		if _, err := shared.releaseDest(dest2); err != nil {
			t.Fatalf("releaseDest dest2: %v", err)
		}
		// Now dest0 and dest1 are the ONLY two roots in the DAG: every single
		// live page in alloc.live must be reported as exclusive to {dest0, dest1}
		// even though all unchanged internal nodes have refCount == 2!
		allExcl := shared.exclusivePages([]uint64{dest0, dest1})
		if len(allExcl) != len(alloc.live) {
			t.Fatalf("exclusivePages([dest0, dest1])=%d want %d (all live pages including refCount==2 shared descendants)", len(allExcl), len(alloc.live))
		}
		allRetired, exceededAll := shared.countRetiredDAGPagesBounded([]uint64{dest0, dest1}, nil, uint64(len(alloc.live)))
		if exceededAll || allRetired != uint64(len(alloc.live)) {
			t.Fatalf("countRetiredDAGPagesBounded([dest0, dest1])=%d (exceeded=%v) want %d", allRetired, exceededAll, len(alloc.live))
		}
	}

	// Simulate sliding basis + olderReplacement across gens 2..gens-1.
	activeBasis := dest1
	activeOlder := dest0
	for g := 2; g < gens; g++ {
		nextDest, newlyG, ok, err := shared.acquireSubtree(srcPager, sourceRoots[g], dstPager, opts, nil)
		if err != nil || !ok || nextDest == 0 {
			t.Fatalf("acquireSubtree gen %d: dest=%d ok=%v err=%v", g, nextDest, ok, err)
		}
		if newlyG >= newly0/2 {
			t.Fatalf("gen %d allocated %d pages, expected small COW delta (<< %d)", g, newlyG, newly0)
		}
		if _, err := shared.releaseDest(activeOlder); err != nil {
			t.Fatalf("releaseDest older gen %d: %v", g-2, err)
		}
		activeOlder = activeBasis
		activeBasis = nextDest
	}

	// Release remaining two roots: every allocated page must be freed exactly once.
	if _, err := shared.releaseDest(activeOlder); err != nil {
		t.Fatalf("releaseDest final older: %v", err)
	}
	if _, err := shared.releaseDest(activeBasis); err != nil {
		t.Fatalf("releaseDest final basis: %v", err)
	}
	if len(shared.dagByDest) != 0 || len(shared.dagBySource) != 0 {
		t.Fatalf("expected empty DAG tables after releasing all roots: dagByDest=%d dagBySource=%d",
			len(shared.dagByDest), len(shared.dagBySource))
	}
	if len(alloc.live) != 0 || alloc.doubleFrees != 0 || alloc.allocCount != alloc.freeCount {
		t.Fatalf("allocator accounting mismatch: live=%d alloc=%d free=%d doubleFrees=%d",
			len(alloc.live), alloc.allocCount, alloc.freeCount, alloc.doubleFrees)
	}
}

func TestVacuumIndexOnlineSubtreeCOWSharingConcurrentWritesRace(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on windows")
	}

	dir := t.TempDir()
	d, leafLog := openOuterLeafSubtreeTestDB(t, dir)
	defer func() {
		_ = d.Close()
		_ = leafLog.Close()
	}()

	const hotEntries = 6000
	hotDescKey := []byte(vacuumCollectionRootDescriptorPrefix + "spans_race")
	mtInit := buildSubtreeHotInitialMemtable(t, hotEntries)
	if _, _, err := d.PublishOrderedRootGroupWithSystemBuilder([]OrderedRootPublishInput{{
		Iter:          mtInit.NewIterator(nil, nil),
		StoragePolicy: OrderedRootStorageValueLogLeaves,
	}}, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
		return mustFrozenRawMemtable(t, string(hotDescKey), encodeCollectionRootDescriptorRootID(rootIDs[0])).NewIterator(nil, nil), nil
	}); err != nil {
		t.Fatalf("initial publish: %v", err)
	}

	stop := make(chan struct{})
	var mu sync.Mutex
	expectedVersions := make(map[int]int)
	var writeErr atomic.Value
	var inVacuum atomic.Bool
	var overlappingWrites atomic.Int64
	errGenSwapped := errors.New("writer saw vacuum index generation swap")
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for v := 1; ; v++ {
			select {
			case <-stop:
				return
			default:
			}
			idx := (v * 353) % hotEntries
			mt, err := memtable.NewWithCapacityMode(4<<10, memtable.ModeBTree)
			if err != nil {
				writeErr.Store(err)
				return
			}
			mt.Set(makeSubtreeHotKey(idx), makeSubtreeHotVal(idx, v))
			mt.Freeze()

			// Read current hot root under snapshot so COW delta chains cleanly
			// across vacuum index-generation swaps.
			snap := d.AcquireSnapshot()
			if snap == nil {
				writeErr.Store(errors.New("nil snapshot in writer"))
				return
			}
			snapGenID := snap.idx.id
			val, getErr := tree.New(snap.idx.pager, &snap.reader, snap.state.SystemRootPageID).Get(hotDescKey)
			_ = snap.Close()
			if getErr != nil || len(val) != 8 {
				writeErr.Store(fmt.Errorf("read hot descriptor: len=%d err=%v", len(val), getErr))
				return
			}
			baseRoot, err := decodeCollectionRootDescriptorRootIDs(hotDescKey, val, false)
			if err != nil {
				writeErr.Store(err)
				return
			}
			_, _, err = d.PublishOrderedRootDeltaGroupWithSystemDeltaBuilder([]OrderedRootDeltaPublishInput{{
				BaseRoot:      baseRoot[0],
				Iter:          mt.NewIterator(nil, nil),
				StoragePolicy: OrderedRootStorageValueLogLeaves,
			}}, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
				if cur := d.idx.Load(); cur == nil || cur.id != snapGenID {
					return nil, errGenSwapped
				}
				return mustFrozenRawMemtable(t, string(hotDescKey), encodeCollectionRootDescriptorRootID(rootIDs[0])).NewIterator(nil, nil), nil
			})
			if err != nil {
				if errors.Is(err, errGenSwapped) {
					continue
				}
				if cur := d.idx.Load(); cur != nil && cur.id != snapGenID {
					continue
				}
				writeErr.Store(err)
				return
			}
			mu.Lock()
			expectedVersions[idx] = v
			mu.Unlock()
			if inVacuum.Load() {
				overlappingWrites.Add(1)
			}
			time.Sleep(1 * time.Millisecond)
		}
	}()

	completed := 0
	for attempts := 0; attempts < 12 && completed < 3; attempts++ {
		inVacuum.Store(true)
		err := d.VacuumIndexOnline(context.Background())
		inVacuum.Store(false)
		if err != nil {
			if errors.Is(err, ErrRecoverableRootSetStale) || errors.Is(err, ErrVacuumConcurrentMutation) {
				continue
			}
			close(stop)
			wg.Wait()
			t.Fatalf("VacuumIndexOnline attempt %d: %v", attempts, err)
		}
		completed++
	}
	close(stop)
	wg.Wait()
	if completed < 3 {
		t.Fatalf("expected 3 completed VacuumIndexOnline cycles under concurrent writes, got %d", completed)
	}
	if overlappingWrites.Load() == 0 {
		t.Fatalf("expected at least one concurrent write overlapping VacuumIndexOnline, got 0")
	}
	if errVal := writeErr.Load(); errVal != nil {
		t.Fatalf("concurrent writer failed: %v", errVal.(error))
	}

	mu.Lock()
	finalExpected := make(map[int]int, len(expectedVersions))
	for k, v := range expectedVersions {
		finalExpected[k] = v
	}
	mu.Unlock()

	p := d.idx.Load().pager
	sysRoot := d.state.Load().SystemRootPageID
	finalHot := readCollectionRootIDFromSystemRoot(t, p, d.valueLogManager, sysRoot, hotDescKey)
	verifySubtreeHotCollection(t, p, d.valueLogManager, finalHot, hotEntries, finalExpected)
}

func TestVacuumCountPagerTreePagesBoundedWithSharedMixedTreeFallback(t *testing.T) {
	srcPager, err := pager.Open(filepath.Join(t.TempDir(), "src.db"), 64<<10)
	if err != nil {
		t.Fatalf("pager.Open src: %v", err)
	}
	defer func() { _ = srcPager.Close() }()
	if _, err := srcPager.Alloc(2); err != nil {
		t.Fatalf("srcPager.Alloc meta: %v", err)
	}

	// Build a 2-page all-leafref subtree (cachedSubtreeRoot -> leafRefChild).
	leafRefChildID, err := srcPager.Alloc(1)
	if err != nil {
		t.Fatal(err)
	}
	buf, err := srcPager.GetForWrite(leafRefChildID)
	if err != nil {
		t.Fatal(err)
	}
	b := node.NewBuilder(buf, page.PageTypeInternal)
	b.SetPageID(leafRefChildID)
	if err := b.AddInternalChildRef([]byte("a"), page.LeafLogChildRef(page.LeafLogPtr{FileID: 1, Offset: 4096})); err != nil {
		t.Fatal(err)
	}
	b.Finish()

	cachedSubtreeRootID, err := srcPager.Alloc(1)
	if err != nil {
		t.Fatal(err)
	}
	buf, err = srcPager.GetForWrite(cachedSubtreeRootID)
	if err != nil {
		t.Fatal(err)
	}
	b = node.NewBuilder(buf, page.PageTypeInternal)
	b.SetPageID(cachedSubtreeRootID)
	if err := b.AddInternalChildRef([]byte("a"), page.PageChildRef(leafRefChildID)); err != nil {
		t.Fatal(err)
	}
	b.Finish()

	// Build a pager-backed leaf branch.
	pagerLeafID, err := srcPager.Alloc(1)
	if err != nil {
		t.Fatal(err)
	}
	buf, err = srcPager.GetForWrite(pagerLeafID)
	if err != nil {
		t.Fatal(err)
	}
	lb := node.NewBuilder(buf, page.PageTypeLeaf)
	lb.SetPageID(pagerLeafID)
	if err := lb.AddLeafEntry([]byte("z"), []byte("val"), node.FlagInline, page.ValuePtr{}); err != nil {
		t.Fatal(err)
	}
	lb.Finish()

	// Mixed root combining the cached all-leafref subtree + pager leaf (4 pages total).
	mixedRootID, err := srcPager.Alloc(1)
	if err != nil {
		t.Fatal(err)
	}
	buf, err = srcPager.GetForWrite(mixedRootID)
	if err != nil {
		t.Fatal(err)
	}
	mb := node.NewBuilder(buf, page.PageTypeInternal)
	mb.SetPageID(mixedRootID)
	if err := mb.AddInternalChildRef([]byte("a"), page.PageChildRef(cachedSubtreeRootID)); err != nil {
		t.Fatal(err)
	}
	if err := mb.AddInternalChildRef([]byte("z"), page.PageChildRef(pagerLeafID)); err != nil {
		t.Fatal(err)
	}
	mb.Finish()

	// Pre-populate shared DAG with cachedSubtreeRootID.
	dstPager, err := pager.Open(filepath.Join(t.TempDir(), "dst.db"), 64<<10)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dstPager.Close() }()
	if _, err := dstPager.Alloc(2); err != nil {
		t.Fatal(err)
	}
	alloc := newTrackingVacuumCollectionAlloc(dstPager)
	opts := bulk.BuildOptions{}
	shared := newVacuumSharedCollectionRoots(alloc, nil, opts)
	destSubtree, newly, handled, err := shared.acquireSubtree(srcPager, cachedSubtreeRootID, dstPager, opts, nil)
	if err != nil || !handled || newly != 2 || destSubtree == 0 {
		t.Fatalf("acquireSubtree cachedSubtreeRootID: dest=%d newly=%d handled=%v err=%v", destSubtree, newly, handled, err)
	}

	// Estimating the mixed root must NOT discount the 2-page cached subtree and
	// must NOT populate retainedDests.
	retained := make(map[uint64]struct{})
	gotPages, exceeded, err := vacuumCountPagerTreePagesBoundedWithShared(srcPager, mixedRootID, 10, shared, retained)
	if err != nil || exceeded {
		t.Fatalf("mixed root count: pages=%d exceeded=%v err=%v", gotPages, exceeded, err)
	}
	if gotPages != 4 {
		t.Fatalf("mixed root count=%d want 4 (full tree without cached subtree discount)", gotPages)
	}
	if len(retained) != 0 {
		t.Fatalf("mixed root populated retainedDests=%v want empty", retained)
	}
	// Tight budget of 3 must fail closed (exceeded=true).
	_, exceeded, err = vacuumCountPagerTreePagesBoundedWithShared(srcPager, mixedRootID, 3, shared, retained)
	if err != nil || !exceeded {
		t.Fatalf("mixed root tight budget(3): exceeded=%v err=%v want exceeded=true", exceeded, err)
	}
	if _, err := shared.releaseDest(destSubtree); err != nil {
		t.Fatalf("releaseDest: %v", err)
	}

	// Regression: a non-DAG whole-root entry in bySource must NOT be discounted
	// as a recursive descendant of a different root.
	nonDAGDest, _, _, usedShared, err := shared.acquire(srcPager, pagerLeafID, opts, func(a vacuumCollectionAllocator) (uint64, error) {
		return a.Alloc(pagerLeafID)
	})
	if err != nil || !usedShared || nonDAGDest == 0 {
		t.Fatalf("acquire non-DAG pagerLeafID: dest=%d usedShared=%v err=%v", nonDAGDest, usedShared, err)
	}
	gotWithNonDAG, exceeded, err := vacuumCountPagerTreePagesBoundedWithShared(srcPager, mixedRootID, 10, shared, retained)
	if err != nil || exceeded || gotWithNonDAG != 4 {
		t.Fatalf("mixed root with cached non-DAG child: pages=%d exceeded=%v err=%v want 4", gotWithNonDAG, exceeded, err)
	}
	if _, err := shared.releaseDest(nonDAGDest); err != nil {
		t.Fatalf("releaseDest nonDAGDest: %v", err)
	}

	// Regression: if rollback Free() fails when acquireSubtree rejects a mixed
	// tree, the rollback error must be propagated instead of swallowed.
	errInjectedFree := errors.New("injected free failure")
	failFreeAlloc := &failingFreeVacuumCollectionAlloc{
		base:    alloc,
		freeErr: errInjectedFree,
	}
	failShared := newVacuumSharedCollectionRoots(failFreeAlloc, nil, opts)
	_, _, _, err = failShared.acquireSubtree(srcPager, mixedRootID, dstPager, opts, nil)
	if !errors.Is(err, errInjectedFree) {
		t.Fatalf("acquireSubtree mixed root with failing Free: err=%v want %v", err, errInjectedFree)
	}
}

type failingFreeVacuumCollectionAlloc struct {
	base    vacuumCollectionAllocator
	freeErr error
}

func (a *failingFreeVacuumCollectionAlloc) Alloc(hint uint64) (uint64, error) {
	return a.base.Alloc(hint)
}

func (a *failingFreeVacuumCollectionAlloc) Free(_ uint64) error {
	return a.freeErr
}
