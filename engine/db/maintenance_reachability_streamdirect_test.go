package db

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"reflect"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/iterator"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/valuelog"
)

func TestMaintenanceReachabilityScan_StreamDirectMultiRootWithProtectedRootsMatchesMemo(t *testing.T) {
	d, leafLog := openLeafGenerationGCTestDB(t)
	dir := d.Dir()

	// Seed ordinary value-log segment with both standalone and grouped records.
	vlogDir := ValueLogDirPath(dir)
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatalf("MkdirAll(vlogDir): %v", err)
	}
	vlogFileID, err := valuelog.EncodeFileID(0, 1)
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}
	vw, err := valuelog.NewWriter(valuelog.SegmentPath(vlogDir, vlogFileID), vlogFileID)
	if err != nil {
		t.Fatalf("valuelog.NewWriter: %v", err)
	}
	const (
		userKeys       = 400
		collectionKeys = 300
		numCollections = 3
	)
	totalSinglePtrs := userKeys + numCollections*collectionKeys
	ptrs := make([]page.ValuePtr, totalSinglePtrs)
	for i := 0; i < totalSinglePtrs; i++ {
		val := bytes.Repeat([]byte{byte('a' + i%23)}, 96)
		ptr, err := vw.Append(0, nil, uint64(i+1), val)
		if err != nil {
			_ = vw.Close()
			t.Fatalf("vw.Append(%d): %v", i, err)
		}
		ptrs[i] = ptr
	}
	groupedBase, err := vw.Append(0, nil, uint64(totalSinglePtrs+1), bytes.Repeat([]byte("grouped-multiroot|"), 24))
	if err != nil {
		_ = vw.Close()
		t.Fatalf("vw.Append grouped: %v", err)
	}
	closeNoErr(t, vw)
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	// Build a multi-level outer-leaf user tree so mutations share most internal pages.
	valPad := bytes.Repeat([]byte("multiroot-shared-pad"), 8) // inline padding
	for base := 0; base < 6000; base += 1000 {
		b := d.NewBatch()
		for i := 0; i < 1000; i++ {
			k := base + i
			if err := b.Set([]byte(fmt.Sprintf("shared/%06d", k)), valPad); err != nil {
				_ = b.Close()
				t.Fatalf("Set shared %d: %v", k, err)
			}
		}
		if err := b.WriteSync(); err != nil {
			_ = b.Close()
			t.Fatalf("WriteSync shared %d: %v", base, err)
		}
		closeNoErr(t, b)
	}
	groupedRecLen := page.ValuePtrRecordLength(groupedBase)
	b := d.NewBatch().(*Batch)
	for i := 0; i < userKeys; i++ {
		if err := b.SetPointer([]byte(fmt.Sprintf("u/%05d", i)), ptrs[i]); err != nil {
			_ = b.Close()
			t.Fatalf("SetPointer user %d: %v", i, err)
		}
	}
	for i := 0; i < 3; i++ {
		gp := groupedBase
		gp.Length = page.ValuePtrMarkGrouped(groupedRecLen, uint8(i))
		if err := b.SetPointer([]byte(fmt.Sprintf("u/grouped/%d", i)), gp); err != nil {
			_ = b.Close()
			t.Fatalf("SetPointer grouped %d: %v", i, err)
		}
	}
	if err := b.WriteSync(); err != nil {
		_ = b.Close()
		t.Fatalf("WriteSync user ptrs: %v", err)
	}
	closeNoErr(t, b)

	// Publish collection descriptor roots (baseRootCount = user + system + 3 collections = 5 > 2).
	// Give col-00 extra inline padding so it spans multiple internal child pages,
	// then publish a 4th collection root (c03) derived from col-00's root so two
	// distinct base roots genuinely share internal subtrees containing value-log pointers.
	ptrIdx := userKeys
	inputs := make([]OrderedRootPublishInput, 0, numCollections)
	for c := 0; c < numCollections; c++ {
		mt, err := memtable.NewWithCapacityMode(0, memtable.ModeHashSorted)
		if err != nil {
			t.Fatalf("new memtable %d: %v", c, err)
		}
		for j := 0; j < collectionKeys; j++ {
			mt.SetEntry([]byte(fmt.Sprintf("col-%02d/k-%05d", c, j)), nil, ptrs[ptrIdx], 1)
			ptrIdx++
		}
		if c == 0 {
			// Force col-00 above height 1 so c00 and c03 share internal pager
			// subtrees containing value-log pointers (not only root-level LeafLogPtrs).
			colPad := bytes.Repeat([]byte("col0-shared-pad"), 40) // 600B inline -> ~5 keys/leaf -> ~360 leaves
			for j := 0; j < 1800; j++ {
				mt.Set([]byte(fmt.Sprintf("col-00/p-%05d", j)), colPad)
			}
		}
		mt.Freeze()
		inputs = append(inputs, OrderedRootPublishInput{
			BaseRoot:      0,
			Iter:          mt.NewIterator(nil, nil),
			StoragePolicy: OrderedRootStorageValueLogLeaves,
		})
	}
	colRootIDs := make([]uint64, numCollections)
	_, publishedColRoots, err := d.PublishOrderedRootGroupWithSystemBuilder(inputs, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
		raw, err := memtable.NewWithCapacityMode(0, memtable.ModeHashSorted)
		if err != nil {
			return nil, err
		}
		for c, rid := range rootIDs {
			raw.Set([]byte(fmt.Sprintf("collections/root/c%02d/primary", c)), encodeMaintenanceRootID(rid))
		}
		raw.Freeze()
		return raw.NewIterator(nil, nil), nil
	})
	if err != nil {
		t.Fatalf("PublishOrderedRootGroupWithSystemBuilder: %v", err)
	}
	copy(colRootIDs, publishedColRoots)

	// Branch a 4th base collection root off colRootIDs[0] so c00 and c03 share
	// internal subtrees containing value-log pointers (baseRootCount=6).
	// Do not use PublishOrderedRootDeltaGroupWithSystemBuilder here: it assumes
	// BaseRoot is superseded and retires colRootIDs[0] and its replaced path
	// pages even when buildSystemIter keeps c00 live in the system root.
	mtOverlap, err := memtable.NewWithCapacityMode(0, memtable.ModeHashSorted)
	if err != nil {
		t.Fatalf("new memtable overlap: %v", err)
	}
	mtOverlap.Set([]byte("col-00/p-01799"), bytes.Repeat([]byte("col3-branch"), 12))
	mtOverlap.Freeze()
	overlapOpts, err := d.orderedRootPublishOptionsForPolicy(OrderedRootStorageValueLogLeaves)
	if err != nil {
		t.Fatalf("orderedRootPublishOptionsForPolicy(overlap): %v", err)
	}
	d.physicalRootRewritesMu.RLock()
	col0RetiredBefore := d.physicalRootRetiredSeq[colRootIDs[0]]
	d.physicalRootRewritesMu.RUnlock()
	overlapColRootID, overlapPost, err := func() (uint64, finalizeCommitPost, error) {
		d.teardownMu.RLock()
		defer d.teardownMu.RUnlock()
		d.publishPrepareMu.WaitWhileWriterWaiting()
		d.writeMu.Lock()
		overlapWriteLocked := true
		releaseOverlapWrite := func() {
			if overlapWriteLocked {
				d.writeMu.Unlock()
				overlapWriteLocked = false
			}
		}
		defer releaseOverlapWrite()

		d.mu.RLock()
		overlapUserRoot := d.meta.UserRootPageID
		overlapBaseSysRoot := d.meta.SystemRootPageID
		overlapBaseSeq := d.meta.CommitSeq
		d.mu.RUnlock()
		colRootID, _, overlapMetrics, overlapTouched, err := d.publishOrderedRootDeltaIterator(colRootIDs[0], mtOverlap.NewIterator(nil, nil), overlapOpts)
		if err != nil {
			return 0, finalizeCommitPost{}, fmt.Errorf("publishOrderedRootDeltaIterator(overlap): %w", err)
		}
		sysRaw, err := memtable.NewWithCapacityMode(0, memtable.ModeHashSorted)
		if err != nil {
			return 0, finalizeCommitPost{}, fmt.Errorf("new memtable system overlap: %w", err)
		}
		for c, rid := range colRootIDs {
			sysRaw.Set([]byte(fmt.Sprintf("collections/root/c%02d/primary", c)), encodeMaintenanceRootID(rid))
		}
		sysRaw.Set([]byte("collections/root/c03/primary"), encodeMaintenanceRootID(colRootID))
		sysRaw.Freeze()
		overlapSysRoot, overlapSysRetired, overlapSysMetrics, _, _, err := d.publishOrderedRootIterator(overlapBaseSysRoot, sysRaw.NewIterator(nil, nil), systemRootOrderedPublishOptions(d), true)
		if err != nil {
			return 0, finalizeCommitPost{}, fmt.Errorf("publishOrderedRootIterator(system overlap): %w", err)
		}
		mergeOrderedRootPublishMetrics(&overlapMetrics, overlapSysMetrics)
		// Deliberately omit the delta root's retired pages because c00
		// (colRootIDs[0]) remains live in the system root alongside c03.
		// Seal synchronously (sync=true) so the durable meta slots deterministically
		// advance to [overlapSeq, b2Seq] before b3 allocates pages — exercising the
		// exact #1266 reclamation window where prematurely retiring colRootIDs[0]
		// causes b3 to recycle colRootIDs[0] as snap.state.RootPageID (RootSets=7).
		post, err := d.finalizeCommitReleasingRootSerialization(
			overlapUserRoot, overlapSysRoot, overlapSysRetired, true, overlapMetrics, overlapTouched, true, nil, nil, nil,
			finalizeCommitOptions{closeTeardownPinned: true}, overlapBaseSeq,
			releaseOverlapWrite,
			nil,
		)
		return colRootID, post, err
	}()
	if overlapPost.accepted {
		d.observeLogicalOrderedRootPublication()
	}
	if err != nil {
		t.Fatalf("overlap commit: %v", err)
	}
	d.finalizeCommitPostWork(overlapPost)
	d.physicalRootRewritesMu.RLock()
	col0RetiredAfter := d.physicalRootRetiredSeq[colRootIDs[0]]
	d.physicalRootRewritesMu.RUnlock()
	if col0RetiredAfter != col0RetiredBefore {
		t.Fatalf("branching c03 retired live colRootIDs[0] (%d): retiredSeq %d -> %d",
			colRootIDs[0], col0RetiredBefore, col0RetiredAfter)
	}
	if overlapColRootID == colRootIDs[0] {
		t.Fatalf("expected distinct overlapping collection root != colRootIDs[0] (%d)", colRootIDs[0])
	}

	// Capture two distinct older snapshots across a leaf-log rotation so both
	// protected roots share internal subtrees with the current user root and
	// with each other, while adding unique leaf references in a newer generation.
	protSnap1 := d.AcquireSnapshot()
	if protSnap1 == nil {
		t.Fatal("AcquireSnapshot(prot1) returned nil")
	}
	protRoot1 := protSnap1.state.RootPageID
	defer closeNoErr(t, protSnap1)

	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf 1: %v", err)
	}
	b2 := d.NewBatch().(*Batch)
	if err := b2.Set([]byte("shared/000000"), bytes.Repeat([]byte("gen2-update-a"), 16)); err != nil {
		_ = b2.Close()
		t.Fatalf("Set gen2-a: %v", err)
	}
	if err := b2.WriteSync(); err != nil {
		_ = b2.Close()
		t.Fatalf("WriteSync gen2-a: %v", err)
	}
	closeNoErr(t, b2)

	protSnap2 := d.AcquireSnapshot()
	if protSnap2 == nil {
		t.Fatal("AcquireSnapshot(prot2) returned nil")
	}
	protRoot2 := protSnap2.state.RootPageID
	defer closeNoErr(t, protSnap2)

	if err := leafLog.rotateLeaf(); err != nil {
		t.Fatalf("rotateLeaf 2: %v", err)
	}
	b3 := d.NewBatch().(*Batch)
	if err := b3.Set([]byte("shared/005999"), bytes.Repeat([]byte("gen3-update-b"), 16)); err != nil {
		_ = b3.Close()
		t.Fatalf("Set gen3-b: %v", err)
	}
	// Add a detached grouped pointer alias to verify base-root dedupe stays exact.
	gpAlias := groupedBase
	gpAlias.Length = page.ValuePtrMarkGrouped(groupedRecLen, 3)
	if err := b3.SetPointer([]byte("u/grouped/3"), gpAlias); err != nil {
		_ = b3.Close()
		t.Fatalf("SetPointer grouped alias: %v", err)
	}
	if err := b3.WriteSync(); err != nil {
		_ = b3.Close()
		t.Fatalf("WriteSync gen3-b: %v", err)
	}
	closeNoErr(t, b3)

	snap := d.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot(current) returned nil")
	}
	defer closeNoErr(t, snap)
	expectedRoots := []struct {
		name string
		id   uint64
	}{
		{"user", snap.state.RootPageID},
		{"system", snap.state.SystemRootPageID},
		{"c00", colRootIDs[0]},
		{"c01", colRootIDs[1]},
		{"c02", colRootIDs[2]},
		{"c03", overlapColRootID},
		{"protRoot1", protRoot1},
		{"protRoot2", protRoot2},
	}
	seenRootIDs := make(map[uint64]string, len(expectedRoots))
	for _, r := range expectedRoots {
		if r.id == 0 {
			t.Fatalf("expected all 8 roots non-zero (%s=0): user=%d system=%d colRootIDs=%v overlapColRootID=%d protRoot1=%d protRoot2=%d",
				r.name, snap.state.RootPageID, snap.state.SystemRootPageID, colRootIDs, overlapColRootID, protRoot1, protRoot2)
		}
		if prev, dup := seenRootIDs[r.id]; dup {
			t.Fatalf("expected 8 distinct roots, but %s and %s share page %d: user=%d system=%d colRootIDs=%v overlapColRootID=%d protRoot1=%d protRoot2=%d",
				prev, r.name, r.id, snap.state.RootPageID, snap.state.SystemRootPageID, colRootIDs, overlapColRootID, protRoot1, protRoot2)
		}
		seenRootIDs[r.id] = r.name
	}

	// Pass protRoot1, protRoot2, plus a collection root duplicate to verify dedupe too.
	protectedRoots := []uint64{protRoot1, protRoot2, colRootIDs[0]}
	collectors := maintenanceReachabilityLeafGenerationTotals |
		maintenanceReachabilityLeafFileIDs |
		maintenanceReachabilityValueLogRefCounts |
		maintenanceReachabilityValueLogLiveBytes

	ctx := context.Background()
	streamRes, err := d.maintenanceReachabilityScan(ctx, snap, maintenanceReachabilityScanOptions{
		Collectors:               collectors,
		ProtectedRootIDs:         protectedRoots,
		ProjectProtectedValueLog: false,
		DisableLeafSubtreeCache:  true,
	})
	if err != nil {
		t.Fatalf("streamDirect multi-root protected scan: %v", err)
	}
	memoRes, err := d.maintenanceReachabilityScan(ctx, snap, maintenanceReachabilityScanOptions{
		Collectors:               collectors,
		ProtectedRootIDs:         protectedRoots,
		ProjectProtectedValueLog: false,
		DisableLeafSubtreeCache:  true,
		disableStreamDirect:      true,
	})
	if err != nil {
		t.Fatalf("memo multi-root protected scan: %v", err)
	}
	// Baseline non-protected streamDirect scan to cross-check rootUsesAllOuterLeafRefs.
	baseStreamRes, err := d.maintenanceReachabilityScan(ctx, snap, maintenanceReachabilityScanOptions{
		Collectors:              collectors,
		DisableLeafSubtreeCache: true,
	})
	if err != nil {
		t.Fatalf("streamDirect base multi-root scan: %v", err)
	}

	// Verify multi-root (baseRootCount > 2) with extra protected roots actually
	// activated streamDirect and skipped shared internal pages.
	if streamRes.rootUsesAllOuterLeafRefs == nil {
		t.Fatalf("expected streamDirect to activate on multi-root DB with extra protected roots")
	}
	if _, ok := streamRes.rootUsesAllOuterLeafRefs[protRoot1]; ok {
		t.Fatalf("extra protected root %d must not appear in rootUsesAllOuterLeafRefs", protRoot1)
	}
	if _, ok := streamRes.rootUsesAllOuterLeafRefs[protRoot2]; ok {
		t.Fatalf("extra protected root %d must not appear in rootUsesAllOuterLeafRefs", protRoot2)
	}
	if !reflect.DeepEqual(streamRes.rootUsesAllOuterLeafRefs, baseStreamRes.rootUsesAllOuterLeafRefs) {
		t.Fatalf("rootUsesAllOuterLeafRefs mismatch: stream=%+v base=%+v",
			streamRes.rootUsesAllOuterLeafRefs, baseStreamRes.rootUsesAllOuterLeafRefs)
	}
	if streamRes.counters.RootSets < 8 {
		roots, vrc, brc, rerr := maintenanceReachabilityRoots(ctx, snap, protectedRoots, nil, true, false)
		type rootDump struct {
			Kind          maintenanceRootKind
			RootID        uint64
			DescriptorKey string
		}
		dumped := make([]rootDump, len(roots))
		for i, r := range roots {
			dumped[i] = rootDump{
				Kind:          r.kind,
				RootID:        r.rootID,
				DescriptorKey: string(r.descriptorKey),
			}
		}
		t.Fatalf("expected RootSets >= 8 (user + system + 4 collections + 2 protected), got %d; user=%d system=%d colRootIDs=%v overlapColRootID=%d protRoot1=%d protRoot2=%d protectedRoots=%v collectedErr=%v baseRootCount=%d valueLogRootCount=%d collected=%+v",
			streamRes.counters.RootSets, snap.state.RootPageID, snap.state.SystemRootPageID,
			colRootIDs, overlapColRootID, protRoot1, protRoot2, protectedRoots,
			rerr, brc, vrc, dumped)
	}
	if streamRes.counters.MemoHits == 0 {
		t.Fatalf("expected shared internal pages to be skipped via visitedPages (MemoHits > 0)")
	}
	// Verify computeProtectedLeafMult accounts for its extra pager traversal
	// in PagesVisited and PhysicalBytesRead (strictly above the non-protected scan).
	if streamRes.counters.PagesVisited <= baseStreamRes.counters.PagesVisited {
		t.Fatalf("expected protected-root mult pass to increment PagesVisited: protected=%d base=%d",
			streamRes.counters.PagesVisited, baseStreamRes.counters.PagesVisited)
	}
	if streamRes.counters.PhysicalBytesRead <= baseStreamRes.counters.PhysicalBytesRead {
		t.Fatalf("expected protected-root mult pass to increment PhysicalBytesRead: protected=%d base=%d",
			streamRes.counters.PhysicalBytesRead, baseStreamRes.counters.PhysicalBytesRead)
	}
	// Also verify leaf-totals-only protected scan accounts for computeProtectedLeafMult reads.
	leafOnlyBase, err := d.maintenanceReachabilityScan(ctx, snap, maintenanceReachabilityScanOptions{
		Collectors:              maintenanceReachabilityLeafGenerationTotals,
		DisableLeafSubtreeCache: true,
	})
	if err != nil {
		t.Fatalf("leaf-only base scan: %v", err)
	}
	leafOnlyProt, err := d.maintenanceReachabilityScan(ctx, snap, maintenanceReachabilityScanOptions{
		Collectors:              maintenanceReachabilityLeafGenerationTotals,
		ProtectedRootIDs:        protectedRoots,
		DisableLeafSubtreeCache: true,
	})
	if err != nil {
		t.Fatalf("leaf-only protected scan: %v", err)
	}
	if leafOnlyProt.counters.PagesVisited <= leafOnlyBase.counters.PagesVisited ||
		leafOnlyProt.counters.PhysicalBytesRead <= leafOnlyBase.counters.PhysicalBytesRead {
		t.Fatalf("expected protected leaf-only scan to account for mult-pass reads: prot=%+v base=%+v",
			leafOnlyProt.counters, leafOnlyBase.counters)
	}
	if memoRes.rootUsesAllOuterLeafRefs != nil {
		t.Fatalf("expected memo reference path to leave rootUsesAllOuterLeafRefs nil")
	}
	if memoRes.counters.MemoHits == 0 {
		t.Fatalf("expected memo reference path to hit shared internal pages across c00/c03 and protected roots")
	}

	// Confirm the overlapping base roots (c00 & c03) both recorded vlogFileID
	// and produced multiplicity > unique pointer count in BOTH paths.
	if _, ok := streamRes.valueLogReferencedSegmentsByRoot[colRootIDs[0]][vlogFileID]; !ok {
		t.Fatalf("streamRes missing vlogFileID on base root c00=%d", colRootIDs[0])
	}
	if _, ok := streamRes.valueLogReferencedSegmentsByRoot[overlapColRootID][vlogFileID]; !ok {
		t.Fatalf("streamRes missing vlogFileID on overlapping base root c03=%d", overlapColRootID)
	}
	if _, ok := memoRes.valueLogReferencedSegmentsByRoot[overlapColRootID][vlogFileID]; !ok {
		t.Fatalf("memoRes missing vlogFileID on overlapping base root c03=%d", overlapColRootID)
	}

	// Byte-for-byte parity across every collector output.
	if !reflect.DeepEqual(streamRes.valueLogRefCounts, memoRes.valueLogRefCounts) {
		t.Fatalf("valueLogRefCounts mismatch: stream=%+v memo=%+v", streamRes.valueLogRefCounts, memoRes.valueLogRefCounts)
	}
	if !reflect.DeepEqual(streamRes.valueLogLiveBytesBySegment, memoRes.valueLogLiveBytesBySegment) {
		t.Fatalf("valueLogLiveBytesBySegment mismatch: stream=%+v memo=%+v", streamRes.valueLogLiveBytesBySegment, memoRes.valueLogLiveBytesBySegment)
	}
	if !reflect.DeepEqual(streamRes.valueLogReferencedSegments, memoRes.valueLogReferencedSegments) {
		t.Fatalf("valueLogReferencedSegments mismatch: stream=%+v memo=%+v", streamRes.valueLogReferencedSegments, memoRes.valueLogReferencedSegments)
	}
	if !reflect.DeepEqual(streamRes.valueLogReferencedSegmentsByRoot, memoRes.valueLogReferencedSegmentsByRoot) {
		t.Fatalf("valueLogReferencedSegmentsByRoot mismatch: stream=%+v memo=%+v", streamRes.valueLogReferencedSegmentsByRoot, memoRes.valueLogReferencedSegmentsByRoot)
	}
	if !reflect.DeepEqual(streamRes.leafGenerationLive.Generations, memoRes.leafGenerationLive.Generations) {
		t.Fatalf("leafGenerationLive mismatch:\n stream=%+v\n   memo=%+v",
			streamRes.leafGenerationLive.Generations, memoRes.leafGenerationLive.Generations)
	}
	if !reflect.DeepEqual(streamRes.leafFileIDs, memoRes.leafFileIDs) {
		t.Fatalf("leafFileIDs mismatch: stream=%+v memo=%+v", streamRes.leafFileIDs, memoRes.leafFileIDs)
	}
	// Because base roots walk without skipping visitedPages in streamDirect
	// (preserving exact value-log multiplicity across shared c00/c03 subtrees),
	// streamRes projects shared base-root leaf frames once per base root while
	// memo caches them once. All generation totals still match byte-for-byte above.
	if streamRes.leafFrameProjections < memoRes.leafFrameProjections {
		t.Fatalf("leafFrameProjections stream=%d < memo=%d", streamRes.leafFrameProjections, memoRes.leafFrameProjections)
	}
	// Shared internal subtrees between c00 and c03 count c00's pointers twice.
	wantMinRefs := uint64(totalSinglePtrs + 4 + collectionKeys)
	if streamRes.valueLogRefCounts[vlogFileID] != wantMinRefs {
		t.Fatalf("valueLogRefCounts[%d]=%d want %d (expected c00+c03 shared-subtree multiplicity)",
			vlogFileID, streamRes.valueLogRefCounts[vlogFileID], wantMinRefs)
	}
	if len(streamRes.leafGenerationLive.Generations) < 2 {
		t.Fatalf("expected >= 2 leaf generations in fixture, got %+v", streamRes.leafGenerationLive.Generations)
	}

	// Also verify the value-log-only (no leaf totals) path on baseRootCount > 2
	// with extra protected roots activates streamDirect and matches memo.
	vlogOnlyStream, err := d.maintenanceReachabilityScan(ctx, snap, maintenanceReachabilityScanOptions{
		Collectors:               maintenanceReachabilityValueLogRefCounts | maintenanceReachabilityValueLogLiveBytes,
		ProtectedRootIDs:         protectedRoots,
		ProjectProtectedValueLog: false,
		DisableLeafSubtreeCache:  true,
	})
	if err != nil {
		t.Fatalf("streamDirect vlog-only multi-root protected scan: %v", err)
	}
	if vlogOnlyStream.rootUsesAllOuterLeafRefs == nil || vlogOnlyStream.counters.MemoHits == 0 {
		t.Fatalf("expected streamDirect + MemoHits>0 for vlog-only multi-root protected scan, got rootUsesAll=%v memoHits=%d",
			vlogOnlyStream.rootUsesAllOuterLeafRefs != nil, vlogOnlyStream.counters.MemoHits)
	}
	if !reflect.DeepEqual(vlogOnlyStream.valueLogRefCounts, memoRes.valueLogRefCounts) {
		t.Fatalf("vlog-only refCounts mismatch: stream=%+v memo=%+v", vlogOnlyStream.valueLogRefCounts, memoRes.valueLogRefCounts)
	}
	if !reflect.DeepEqual(vlogOnlyStream.valueLogLiveBytesBySegment, memoRes.valueLogLiveBytesBySegment) {
		t.Fatalf("vlog-only liveBytes mismatch: stream=%+v memo=%+v", vlogOnlyStream.valueLogLiveBytesBySegment, memoRes.valueLogLiveBytesBySegment)
	}
	if !reflect.DeepEqual(vlogOnlyStream.valueLogReferencedSegmentsByRoot, memoRes.valueLogReferencedSegmentsByRoot) {
		t.Fatalf("vlog-only segmentsByRoot mismatch: stream=%+v memo=%+v", vlogOnlyStream.valueLogReferencedSegmentsByRoot, memoRes.valueLogReferencedSegmentsByRoot)
	}

	// Verify leaf-file-only scan (no value-log or leaf-total multiplicity needed)
	// skips shared internal subtrees across overlapping base roots (c00/c03) as
	// well as extra protected roots, matching memo file IDs and bounding PagesVisited.
	leafFilesStream, err := d.maintenanceReachabilityScan(ctx, snap, maintenanceReachabilityScanOptions{
		Collectors:               maintenanceReachabilityLeafFileIDs,
		ProtectedRootIDs:         protectedRoots,
		ProjectProtectedValueLog: false,
		DisableLeafSubtreeCache:  true,
	})
	if err != nil {
		t.Fatalf("streamDirect leaf-files-only multi-root protected scan: %v", err)
	}
	leafFilesMemo, err := d.maintenanceReachabilityScan(ctx, snap, maintenanceReachabilityScanOptions{
		Collectors:               maintenanceReachabilityLeafFileIDs,
		ProtectedRootIDs:         protectedRoots,
		ProjectProtectedValueLog: false,
		DisableLeafSubtreeCache:  true,
		disableStreamDirect:      true,
	})
	if err != nil {
		t.Fatalf("memo leaf-files-only multi-root protected scan: %v", err)
	}
	if leafFilesStream.rootUsesAllOuterLeafRefs == nil || leafFilesStream.counters.MemoHits == 0 {
		t.Fatalf("expected streamDirect + MemoHits>0 for leaf-files-only scan, got rootUsesAll=%v memoHits=%d",
			leafFilesStream.rootUsesAllOuterLeafRefs != nil, leafFilesStream.counters.MemoHits)
	}
	if !reflect.DeepEqual(leafFilesStream.leafFileIDs, memoRes.leafFileIDs) {
		t.Fatalf("leaf-files-only IDs mismatch: stream=%+v want=%+v", leafFilesStream.leafFileIDs, memoRes.leafFileIDs)
	}
	if leafFilesStream.counters.PagesVisited != leafFilesMemo.counters.PagesVisited {
		t.Fatalf("leaf-files-only scan revisited shared internal pages: stream PagesVisited=%d memo=%d (MemoHits=%d)",
			leafFilesStream.counters.PagesVisited, leafFilesMemo.counters.PagesVisited, leafFilesStream.counters.MemoHits)
	}
	if leafFilesStream.counters.PagesVisited >= vlogOnlyStream.counters.PagesVisited {
		t.Fatalf("expected leaf-files-only scan to visit fewer pages than value-log scan on overlapping base roots: leafFiles=%d vlogOnly=%d",
			leafFilesStream.counters.PagesVisited, vlogOnlyStream.counters.PagesVisited)
	}
	if _, ok := leafFilesStream.rootUsesAllOuterLeafRefs[overlapColRootID]; ok {
		t.Fatalf("overlapping base root c03=%d that skipped shared pages must not record rootUsesAllOuterLeafRefs", overlapColRootID)
	}
}

func TestMaintenanceReachabilityScan_SkipsProtectedLeafMultWithoutLeafScan(t *testing.T) {
	d, err := Open(Options{
		Dir:                    t.TempDir(),
		Durability:             DurabilityWALOffRelaxed,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer closeNoErr(t, d)

	valPad := bytes.Repeat([]byte("nolg-pad-"), 12)
	b1 := d.NewBatch()
	for i := 0; i < 600; i++ {
		if err := b1.Set([]byte(fmt.Sprintf("k/%05d", i)), valPad); err != nil {
			_ = b1.Close()
			t.Fatalf("Set(%d): %v", i, err)
		}
	}
	if err := b1.WriteSync(); err != nil {
		_ = b1.Close()
		t.Fatalf("WriteSync 1: %v", err)
	}
	closeNoErr(t, b1)

	protSnap := d.AcquireSnapshot()
	if protSnap == nil {
		t.Fatal("AcquireSnapshot(prot) returned nil")
	}
	protRootID := protSnap.state.RootPageID
	defer closeNoErr(t, protSnap)

	b2 := d.NewBatch()
	if err := b2.Set([]byte("k/00599"), bytes.Repeat([]byte("updated-"), 16)); err != nil {
		_ = b2.Close()
		t.Fatalf("Set update: %v", err)
	}
	if err := b2.WriteSync(); err != nil {
		_ = b2.Close()
		t.Fatalf("WriteSync 2: %v", err)
	}
	closeNoErr(t, b2)

	snap := d.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot(current) returned nil")
	}
	defer closeNoErr(t, snap)
	if snap.state.LeafGenerations != nil {
		t.Fatalf("expected nil LeafGenerations on plain DB fixture")
	}
	if protRootID == snap.state.RootPageID {
		t.Fatalf("expected distinct protected root != current root (%d)", snap.state.RootPageID)
	}

	ctx := context.Background()
	streamRes, err := d.maintenanceReachabilityScan(ctx, snap, maintenanceReachabilityScanOptions{
		Collectors:               maintenanceReachabilityLeafGenerationTotals,
		ProtectedRootIDs:         []uint64{protRootID},
		ProjectProtectedValueLog: false,
		DisableLeafSubtreeCache:  true,
	})
	if err != nil {
		t.Fatalf("streamDirect scan without LeafGenerations: %v", err)
	}
	memoRes, err := d.maintenanceReachabilityScan(ctx, snap, maintenanceReachabilityScanOptions{
		Collectors:               maintenanceReachabilityLeafGenerationTotals,
		ProtectedRootIDs:         []uint64{protRootID},
		ProjectProtectedValueLog: false,
		DisableLeafSubtreeCache:  true,
		disableStreamDirect:      true,
	})
	if err != nil {
		t.Fatalf("memo scan without LeafGenerations: %v", err)
	}
	if streamRes.rootUsesAllOuterLeafRefs == nil || streamRes.counters.MemoHits == 0 {
		t.Fatalf("expected streamDirect + MemoHits>0 when leafScan is nil, got rootUsesAll=%v memoHits=%d",
			streamRes.rootUsesAllOuterLeafRefs != nil, streamRes.counters.MemoHits)
	}
	// Without leafScan, computeProtectedLeafMult must not run, so streamDirect
	// must read no more pages or bytes than the single-pass memoized scan.
	if streamRes.counters.PagesVisited != memoRes.counters.PagesVisited {
		t.Fatalf("unexpected extra multiplicity pass when leafScan is nil: stream PagesVisited=%d memo=%d",
			streamRes.counters.PagesVisited, memoRes.counters.PagesVisited)
	}
	if streamRes.counters.PhysicalBytesRead != memoRes.counters.PhysicalBytesRead {
		t.Fatalf("unexpected extra multiplicity bytes when leafScan is nil: stream=%d memo=%d",
			streamRes.counters.PhysicalBytesRead, memoRes.counters.PhysicalBytesRead)
	}
	if len(streamRes.leafGenerationLive.Generations) != 0 {
		t.Fatalf("expected empty leafGenerationLive when leafScan is nil, got %+v", streamRes.leafGenerationLive.Generations)
	}
}
