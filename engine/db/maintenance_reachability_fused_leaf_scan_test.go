package db

import (
	"bytes"
	"context"
	"fmt"
	"reflect"
	"testing"

	"treedb.dev/internal/iterator"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/valuelog"
)

func TestMaintenanceReachabilityScan_FusedParallelLeafScanMatchesMemo(t *testing.T) {
	d, _ := openLeafGenerationGCTestDB(t)
	dir := d.Dir()

	// Seed a value-log segment and publish enough keys across multiple commits
	// so the outer-leaf B+Tree spans >= 64 grouped outer leaves (triggering the
	// multi-worker parallel fan-out in flushPendingOuterLeaves).
	ptrs := appendPointersInNewSegment(t, dir, 0, 1, 50_000, 16, func(i int) []byte {
		return bytes.Repeat([]byte(fmt.Sprintf("fused-val-%02d|", i)), 64)
	})
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	mt, err := memtable.NewWithCapacityMode(0, memtable.ModeHashSorted)
	if err != nil {
		t.Fatalf("new memtable: %v", err)
	}
	payload := bytes.Repeat([]byte("inline-leaf-padding-"), 40) // ~800B -> ~4 keys/leaf -> ~64+ leaves
	for i := 0; i < 300; i++ {
		key := []byte(fmt.Sprintf("k/%05d", i))
		if i%20 == 0 && i/20 < len(ptrs) {
			mt.SetEntry(key, nil, ptrs[i/20], 1) // FlagPointer
		} else {
			mt.Set(key, payload)
		}
	}
	mt.Freeze()

	_, rootIDs, err := d.PublishOrderedRootGroupWithSystemBuilder([]OrderedRootPublishInput{{
		BaseRoot:      0,
		Iter:          mt.NewIterator(nil, nil),
		StoragePolicy: OrderedRootStorageValueLogLeaves,
	}}, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
		return mustFrozenRawMemtable(t,
			"collections/root/fused/primary", encodeMaintenanceRootID(rootIDs[0]),
		).NewIterator(nil, nil), nil
	})
	if err != nil {
		t.Fatalf("publish outer-leaf root: %v", err)
	}
	if len(rootIDs) != 1 || rootIDs[0] == 0 {
		t.Fatalf("unexpected rootIDs=%v", rootIDs)
	}

	snap := d.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	defer func() { _ = snap.Close() }()

	// 1. Fused parallel streamDirect path (leaf totals + value-log refs + live bytes).
	fused, err := d.maintenanceReachabilityScan(context.Background(), snap, maintenanceReachabilityScanOptions{
		Collectors: maintenanceReachabilityLeafGenerationTotals |
			maintenanceReachabilityValueLogRefCounts |
			maintenanceReachabilityValueLogLiveBytes,
	})
	if err != nil {
		t.Fatalf("fused maintenanceReachabilityScan: %v", err)
	}
	if fused.leafFrameProjections < 32 {
		t.Fatalf("expected >= 32 outer leaf projections to exercise parallel worker fan-out, got %d", fused.leafFrameProjections)
	}

	// 2. Parallel streamDirect leaf-totals-only path (!runValueLog, DisableLeafSubtreeCache=true).
	leafOnly, err := d.maintenanceReachabilityScan(context.Background(), snap, maintenanceReachabilityScanOptions{
		Collectors:              maintenanceReachabilityLeafGenerationTotals,
		DisableLeafSubtreeCache: true,
	})
	if err != nil {
		t.Fatalf("leaf-only maintenanceReachabilityScan: %v", err)
	}

	// 3. Non-streamDirect memo path (triggered via ProtectedRootIDs).
	memoRes, err := d.maintenanceReachabilityScan(context.Background(), snap, maintenanceReachabilityScanOptions{
		Collectors: maintenanceReachabilityLeafGenerationTotals |
			maintenanceReachabilityValueLogRefCounts |
			maintenanceReachabilityValueLogLiveBytes,
		ProtectedRootIDs:        []uint64{snap.state.RootPageID},
		DisableLeafSubtreeCache: true,
	})
	if err != nil {
		t.Fatalf("memo maintenanceReachabilityScan: %v", err)
	}

	if !reflect.DeepEqual(fused.leafGenerationLive.Generations, memoRes.leafGenerationLive.Generations) {
		t.Fatalf("fused leaf totals=%+v != memo=%+v", fused.leafGenerationLive.Generations, memoRes.leafGenerationLive.Generations)
	}
	if !reflect.DeepEqual(leafOnly.leafGenerationLive.Generations, memoRes.leafGenerationLive.Generations) {
		t.Fatalf("leaf-only totals=%+v != memo=%+v", leafOnly.leafGenerationLive.Generations, memoRes.leafGenerationLive.Generations)
	}
	if fused.leafFrameProjections != memoRes.leafFrameProjections || leafOnly.leafFrameProjections != memoRes.leafFrameProjections {
		t.Fatalf("leafFrameProjections fused=%d leafOnly=%d memo=%d", fused.leafFrameProjections, leafOnly.leafFrameProjections, memoRes.leafFrameProjections)
	}
	if !reflect.DeepEqual(fused.valueLogLiveBytesBySegment, memoRes.valueLogLiveBytesBySegment) {
		t.Fatalf("live bytes fused=%+v != memo=%+v", fused.valueLogLiveBytesBySegment, memoRes.valueLogLiveBytesBySegment)
	}
	if !reflect.DeepEqual(fused.valueLogRefCounts, memoRes.valueLogRefCounts) {
		t.Fatalf("ref counts fused=%+v != memo=%+v", fused.valueLogRefCounts, memoRes.valueLogRefCounts)
	}
	if !reflect.DeepEqual(fused.valueLogReferencedSegmentsByRoot, memoRes.valueLogReferencedSegmentsByRoot) {
		t.Fatalf("segmentsByRoot fused=%+v != memo=%+v", fused.valueLogReferencedSegmentsByRoot, memoRes.valueLogReferencedSegmentsByRoot)
	}
}

func TestReadAheadWindow_ContainsHelper(t *testing.T) {
	data := bytes.Repeat([]byte("abcdefgh"), 32<<10) // 256 KiB
	r := bytes.NewReader(data)
	var win valuelog.ReadAheadWindow
	if win.Contains(1, 0, 64) {
		t.Fatal("empty window reported Contains=true")
	}
	buf := make([]byte, 64)
	if _, err := win.Bind(1, r).ReadAt(buf, 1024); err != nil {
		t.Fatalf("ReadAt: %v", err)
	}
	readsBefore := win.Reads()
	if !win.Contains(1, 1024, 64) {
		t.Fatal("expected Contains=true for buffered offset")
	}
	if !win.Contains(1, 1024+4096, 256) {
		t.Fatal("expected Contains=true for offset inside 128 KiB slot")
	}
	if win.Contains(1, 1024+valuelog.ReadAheadWindowSlotBytes, 64) {
		t.Fatal("expected Contains=false beyond 128 KiB slot")
	}
	if win.Contains(2, 1024, 64) {
		t.Fatal("expected Contains=false for different fileID")
	}
	if win.Reads() != readsBefore {
		t.Fatalf("Contains issued I/O: reads %d -> %d", readsBefore, win.Reads())
	}
}
