package db

import (
	"bytes"
	"context"
	"fmt"
	"reflect"
	"testing"

	"treedb.dev/internal/iterator"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
)

func buildReachabilityOuterLeafBenchDB(tb testing.TB, numKeys int) (*DB, func()) {
	tb.Helper()
	dir := tb.TempDir()
	d, err := Open(Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
		LeafPrefixCompression:      true,
		IndexColumnarLeaves:        true,
		IndexPackedValuePtr:        true,
	})
	if err != nil {
		tb.Fatalf("Open: %v", err)
	}
	leafLog := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
	leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
	d.SetLeafPageLog(leafLog)

	// Populate 4 value-log segments with pointers so outer leaves contain many
	// ValuePtrs spanning multiple FileIDs.
	const numSegs = 4
	ptrsPerSeg := (numKeys + numSegs - 1) / numSegs
	valPayload := bytes.Repeat([]byte("reach-alloc-val-"), 8) // 128 B

	mt, err := memtable.NewWithCapacityMode(0, memtable.ModeHashSorted)
	if err != nil {
		_ = leafLog.Close()
		_ = d.Close()
		tb.Fatalf("new memtable: %v", err)
	}
	keyIdx := 0
	for seg := uint32(1); seg <= numSegs && keyIdx < numKeys; seg++ {
		count := ptrsPerSeg
		if remaining := numKeys - keyIdx; count > remaining {
			count = remaining
		}
		segVals := appendPointersInNewSegment(tb, dir, 0, seg, uint64(seg)*1_000_000, count, func(i int) []byte {
			return valPayload
		})
		for _, ptr := range segVals {
			key := []byte(fmt.Sprintf("k/%08d", keyIdx))
			mt.SetEntry(key, nil, ptr, node.FlagPointer)
			keyIdx++
		}
	}
	if err := d.RefreshValueLogSet(); err != nil {
		_ = leafLog.Close()
		_ = d.Close()
		tb.Fatalf("RefreshValueLogSet: %v", err)
	}
	mt.Freeze()

	_, rootIDs, err := d.PublishOrderedRootGroupWithSystemBuilder([]OrderedRootPublishInput{{
		BaseRoot:      0,
		Iter:          mt.NewIterator(nil, nil),
		StoragePolicy: OrderedRootStorageValueLogLeaves,
	}}, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
		sysMT, sysErr := memtable.NewWithCapacityMode(0, memtable.ModeHashSorted)
		if sysErr != nil {
			return nil, sysErr
		}
		sysMT.Set([]byte("collections/root/reach_alloc/primary"), encodeMaintenanceRootID(rootIDs[0]))
		sysMT.Freeze()
		return sysMT.NewIterator(nil, nil), nil
	})
	if err != nil {
		_ = leafLog.Close()
		_ = d.Close()
		tb.Fatalf("PublishOrderedRootGroupWithSystemBuilder: %v", err)
	}
	if len(rootIDs) != 1 || rootIDs[0] == 0 {
		_ = leafLog.Close()
		_ = d.Close()
		tb.Fatalf("unexpected rootIDs=%v", rootIDs)
	}
	cleanup := func() {
		_ = leafLog.Close()
		_ = d.Close()
	}
	return d, cleanup
}

func TestMaintenanceReachabilityScan_DirectRefCountsZeroPtrSliceAllocs(t *testing.T) {
	d, cleanup := buildReachabilityOuterLeafBenchDB(t, 4096)
	defer cleanup()

	snap := d.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	defer func() { _ = snap.Close() }()

	ctx := context.Background()
	directRes, err := d.maintenanceReachabilityScan(ctx, snap, maintenanceReachabilityScanOptions{
		Collectors: maintenanceReachabilityValueLogRefCounts,
	})
	if err != nil {
		t.Fatalf("direct scan: %v", err)
	}
	memoRes, err := d.maintenanceReachabilityScan(ctx, snap, maintenanceReachabilityScanOptions{
		Collectors:          maintenanceReachabilityValueLogRefCounts,
		disableStreamDirect: true,
	})
	if err != nil {
		t.Fatalf("memo scan: %v", err)
	}
	if directRes.nestedValuePointers != 4096 {
		t.Fatalf("direct nestedValuePointers=%d want 4096", directRes.nestedValuePointers)
	}
	if directRes.valuePointerRecords != memoRes.valuePointerRecords {
		t.Fatalf("valuePointerRecords direct=%d memo=%d", directRes.valuePointerRecords, memoRes.valuePointerRecords)
	}
	if directRes.nestedValuePointers != memoRes.nestedValuePointers {
		t.Fatalf("nestedValuePointers direct=%d memo=%d", directRes.nestedValuePointers, memoRes.nestedValuePointers)
	}
	if directRes.counters.PointerProjections != memoRes.counters.PointerProjections {
		t.Fatalf("PointerProjections direct=%d memo=%d", directRes.counters.PointerProjections, memoRes.counters.PointerProjections)
	}
	if !reflect.DeepEqual(directRes.valueLogRefCounts, memoRes.valueLogRefCounts) {
		t.Fatalf("valueLogRefCounts direct=%v memo=%v", directRes.valueLogRefCounts, memoRes.valueLogRefCounts)
	}
	if !reflect.DeepEqual(directRes.valueLogReferencedSegments, memoRes.valueLogReferencedSegments) {
		t.Fatalf("valueLogReferencedSegments direct=%v memo=%v", directRes.valueLogReferencedSegments, memoRes.valueLogReferencedSegments)
	}
	if !reflect.DeepEqual(directRes.valueLogReferencedSegmentsByRoot, memoRes.valueLogReferencedSegmentsByRoot) {
		t.Fatalf("valueLogReferencedSegmentsByRoot direct=%v memo=%v", directRes.valueLogReferencedSegmentsByRoot, memoRes.valueLogReferencedSegmentsByRoot)
	}

	// Verify Segments-only collector also matches memo.
	directSeg, err := d.maintenanceReachabilityScan(ctx, snap, maintenanceReachabilityScanOptions{
		Collectors: maintenanceReachabilityValueLogSegments,
	})
	if err != nil {
		t.Fatalf("direct segments scan: %v", err)
	}
	if !reflect.DeepEqual(directSeg.valueLogReferencedSegments, memoRes.valueLogReferencedSegments) {
		t.Fatalf("segments-only direct=%v memo=%v", directSeg.valueLogReferencedSegments, memoRes.valueLogReferencedSegments)
	}

	// Verify Collectors with LiveBytes matches memo (exercises non-direct-refcount workerPtrBufs path).
	directLive, err := d.maintenanceReachabilityScan(ctx, snap, maintenanceReachabilityScanOptions{
		Collectors: maintenanceReachabilityValueLogRefCounts | maintenanceReachabilityValueLogLiveBytes,
	})
	if err != nil {
		t.Fatalf("direct live scan: %v", err)
	}
	memoLive, err := d.maintenanceReachabilityScan(ctx, snap, maintenanceReachabilityScanOptions{
		Collectors:          maintenanceReachabilityValueLogRefCounts | maintenanceReachabilityValueLogLiveBytes,
		disableStreamDirect: true,
	})
	if err != nil {
		t.Fatalf("memo live scan: %v", err)
	}
	if !reflect.DeepEqual(directLive.valueLogRefCounts, memoLive.valueLogRefCounts) {
		t.Fatalf("live valueLogRefCounts direct=%v memo=%v", directLive.valueLogRefCounts, memoLive.valueLogRefCounts)
	}
	if !reflect.DeepEqual(directLive.valueLogLiveBytesBySegment, memoLive.valueLogLiveBytesBySegment) {
		t.Fatalf("valueLogLiveBytesBySegment direct=%v memo=%v", directLive.valueLogLiveBytesBySegment, memoLive.valueLogLiveBytesBySegment)
	}
}

func BenchmarkMaintenanceReachabilityScan_DirectRefs(b *testing.B) {
	// 16,384 pointer-backed keys -> hundreds of outer leaves across 4 value-log segments.
	d, cleanup := buildReachabilityOuterLeafBenchDB(b, 16384)
	defer cleanup()

	snap := d.AcquireSnapshot()
	if snap == nil {
		b.Fatal("AcquireSnapshot returned nil")
	}
	defer func() { _ = snap.Close() }()

	ctx := context.Background()
	opts := maintenanceReachabilityScanOptions{
		Collectors: maintenanceReachabilityValueLogRefCounts,
	}
	warm, err := d.maintenanceReachabilityScan(ctx, snap, opts)
	if err != nil {
		b.Fatalf("warmup scan: %v", err)
	}
	if warm.nestedValuePointers != 16384 {
		b.Fatalf("warmup nestedValuePointers=%d want 16384", warm.nestedValuePointers)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := d.maintenanceReachabilityScan(ctx, snap, opts)
		if err != nil {
			b.Fatalf("maintenanceReachabilityScan: %v", err)
		}
		if res.nestedValuePointers != 16384 {
			b.Fatalf("nestedValuePointers=%d want 16384", res.nestedValuePointers)
		}
	}
}
