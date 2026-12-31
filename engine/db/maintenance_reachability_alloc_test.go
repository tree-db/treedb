package db

import (
	"bytes"
	"context"
	"fmt"
	"reflect"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/iterator"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
	"treedb.dev/internal/valuelog"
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

func TestReachabilityOuterLeafWorkerScratch_ReuseClearAndCapEviction(t *testing.T) {
	// Release nil must be a safe no-op.
	releaseReachabilityOuterLeafWorkerScratch(nil)

	// 1. Within-bounds slices and frameSummary are retained across resetForPool,
	// with all slice lengths reset to 0 and elements up to cap cleared/nilled.
	t.Run("WithinBoundsReuseAndClear", func(t *testing.T) {
		s := &reachabilityOuterLeafWorkerScratch{}
		scratchBuf := s.ensureScratch()
		if cap(scratchBuf) != page.PageSize {
			t.Fatalf("ensureScratch cap=%d want %d", cap(scratchBuf), page.PageSize)
		}
		s.scratch = append(scratchBuf, make([]byte, 64)...)

		arena := make([]byte, 8*page.PageSize)
		s.missArena = arena
		s.missItems = make([]pendingOuterLeaf, 4, 8)
		s.missItems[0] = pendingOuterLeaf{pageID: 11, fileID: 22, offset: 33}
		s.missItems[3] = pendingOuterLeaf{pageID: 44, fileID: 55, offset: 66}
		s.missItems = s.missItems[:1] // shrink len < cap to verify clear covers [:cap]

		s.missVPtrs = make([]page.ValuePtr, 4, 8)
		s.missVPtrs[0] = page.ValuePtr{FileID: 7, Offset: 8, Length: 9}
		s.missVPtrs[3] = page.ValuePtr{FileID: 10, Offset: 11, Length: 12}
		s.missVPtrs = s.missVPtrs[:1]

		s.missDst = make([][]byte, 4, 8)
		for i := range s.missDst {
			s.missDst[i] = arena[i*page.PageSize : (i+1)*page.PageSize]
		}
		s.missDst = s.missDst[:1] // shrink len < cap; tail entries still point into arena

		s.frameSummary = valuelog.LeafFrameValuePtrSummary{
			K:               4,
			DistinctFileIDs: make([]uint32, 2, 16),
			Entries:         make([]valuelog.LeafFrameValuePtrEntry, 2, 8),
		}
		s.frameSummary.DistinctFileIDs[0] = 100
		s.frameSummary.Entries[0] = valuelog.LeafFrameValuePtrEntry{
			SubIndex: 0,
			Ptrs:     []page.ValuePtr{{FileID: 100, Offset: 64}},
		}
		s.frameSummary.Entries[1] = valuelog.LeafFrameValuePtrEntry{
			SubIndex: 2,
			Ptrs:     []page.ValuePtr{{FileID: 100, Offset: 128}, {FileID: 100, Offset: 192}},
		}
		s.observeFrameSummary()
		if s.maxSummaryPtrs != 3 {
			t.Fatalf("maxSummaryPtrs=%d want 3", s.maxSummaryPtrs)
		}

		s.resetForPool()

		if len(s.scratch) != 0 || cap(s.scratch) != page.PageSize {
			t.Fatalf("scratch len=%d cap=%d want len=0 cap=%d", len(s.scratch), cap(s.scratch), page.PageSize)
		}
		if len(s.missArena) != 0 || cap(s.missArena) != 8*page.PageSize {
			t.Fatalf("missArena len=%d cap=%d want len=0 cap=%d", len(s.missArena), cap(s.missArena), 8*page.PageSize)
		}
		if len(s.missItems) != 0 || cap(s.missItems) != 8 {
			t.Fatalf("missItems len=%d cap=%d want len=0 cap=8", len(s.missItems), cap(s.missItems))
		}
		for i, it := range s.missItems[:cap(s.missItems)] {
			if it != (pendingOuterLeaf{}) {
				t.Fatalf("missItems[%d]=%+v not cleared", i, it)
			}
		}
		if len(s.missVPtrs) != 0 || cap(s.missVPtrs) != 8 {
			t.Fatalf("missVPtrs len=%d cap=%d want len=0 cap=8", len(s.missVPtrs), cap(s.missVPtrs))
		}
		for i, vp := range s.missVPtrs[:cap(s.missVPtrs)] {
			if vp != (page.ValuePtr{}) {
				t.Fatalf("missVPtrs[%d]=%+v not cleared", i, vp)
			}
		}
		if len(s.missDst) != 0 || cap(s.missDst) != 8 {
			t.Fatalf("missDst len=%d cap=%d want len=0 cap=8", len(s.missDst), cap(s.missDst))
		}
		for i, dst := range s.missDst[:cap(s.missDst)] {
			if dst != nil {
				t.Fatalf("missDst[%d] not nilled after reset (len=%d)", i, len(dst))
			}
		}
		if s.frameSummary.K != 0 || len(s.frameSummary.DistinctFileIDs) != 0 || cap(s.frameSummary.DistinctFileIDs) != 16 {
			t.Fatalf("frameSummary.DistinctFileIDs K=%d len=%d cap=%d want K=0 len=0 cap=16",
				s.frameSummary.K, len(s.frameSummary.DistinctFileIDs), cap(s.frameSummary.DistinctFileIDs))
		}
		if len(s.frameSummary.Entries) != 0 || cap(s.frameSummary.Entries) != 8 {
			t.Fatalf("frameSummary.Entries len=%d cap=%d want len=0 cap=8",
				len(s.frameSummary.Entries), cap(s.frameSummary.Entries))
		}
		for i, e := range s.frameSummary.Entries[:cap(s.frameSummary.Entries)] {
			if e.SubIndex != 0 || e.Ptrs != nil {
				t.Fatalf("frameSummary.Entries[%d]=%+v not cleared", i, e)
			}
		}
		if s.maxSummaryPtrs != 0 {
			t.Fatalf("maxSummaryPtrs=%d want 0 after reset", s.maxSummaryPtrs)
		}

		// Verify sync.Pool acquire/release round-trip always yields a clean
		// scratch object without requiring pointer identity (sync.Pool may drop
		// entries on GC or randomly under -race).
		pooled := acquireReachabilityOuterLeafWorkerScratch()
		pooled.scratch = append(pooled.ensureScratch(), 1, 2, 3)
		pooled.missItems = append(pooled.missItems, pendingOuterLeaf{pageID: 99})
		pooled.missVPtrs = append(pooled.missVPtrs, page.ValuePtr{FileID: 7})
		pooled.missDst = append(pooled.missDst, make([]byte, 16))
		pooled.missArena = make([]byte, page.PageSize)
		pooled.frameSummary.K = 2
		pooled.frameSummary.DistinctFileIDs = append(pooled.frameSummary.DistinctFileIDs, 7)
		pooled.frameSummary.Entries = append(pooled.frameSummary.Entries, valuelog.LeafFrameValuePtrEntry{
			SubIndex: 0,
			Ptrs:     []page.ValuePtr{{FileID: 7, Offset: 16}},
		})
		pooled.observeFrameSummary()
		releaseReachabilityOuterLeafWorkerScratch(pooled)

		got := acquireReachabilityOuterLeafWorkerScratch()
		defer releaseReachabilityOuterLeafWorkerScratch(got)
		if got == nil {
			t.Fatal("acquireReachabilityOuterLeafWorkerScratch returned nil")
		}
		if len(got.scratch) != 0 || len(got.missItems) != 0 || len(got.missVPtrs) != 0 ||
			len(got.missDst) != 0 || len(got.missArena) != 0 ||
			got.frameSummary.K != 0 || len(got.frameSummary.DistinctFileIDs) != 0 ||
			len(got.frameSummary.Entries) != 0 || got.maxSummaryPtrs != 0 {
			t.Fatalf("acquired pooled scratch not clean: scratch=%d missItems=%d missVPtrs=%d missDst=%d missArena=%d K=%d distinct=%d entries=%d maxPtrs=%d",
				len(got.scratch), len(got.missItems), len(got.missVPtrs), len(got.missDst), len(got.missArena),
				got.frameSummary.K, len(got.frameSummary.DistinctFileIDs), len(got.frameSummary.Entries), got.maxSummaryPtrs)
		}
		for i, dst := range got.missDst[:cap(got.missDst)] {
			if dst != nil {
				t.Fatalf("acquired pooled missDst[%d] not nilled", i)
			}
		}
	})

	// 2. Oversized scratch and miss* slices are dropped to nil on reset.
	t.Run("OversizedSliceEviction", func(t *testing.T) {
		s := &reachabilityOuterLeafWorkerScratch{
			scratch:   make([]byte, 0, maxPooledReachabilityWorkerScratchBytes+1),
			missItems: make([]pendingOuterLeaf, 1, maxPooledReachabilityWorkerMissItems+1),
			missVPtrs: make([]page.ValuePtr, 1, maxPooledReachabilityWorkerMissItems+1),
			missDst:   make([][]byte, 1, maxPooledReachabilityWorkerMissItems+1),
			missArena: make([]byte, 0, maxPooledReachabilityWorkerMissArenaBytes+1),
		}
		s.resetForPool()
		if s.scratch != nil {
			t.Fatalf("oversized scratch retained (cap=%d)", cap(s.scratch))
		}
		if s.missItems != nil {
			t.Fatalf("oversized missItems retained (cap=%d)", cap(s.missItems))
		}
		if s.missVPtrs != nil {
			t.Fatalf("oversized missVPtrs retained (cap=%d)", cap(s.missVPtrs))
		}
		if s.missDst != nil {
			t.Fatalf("oversized missDst retained (cap=%d)", cap(s.missDst))
		}
		if s.missArena != nil {
			t.Fatalf("oversized missArena retained (cap=%d)", cap(s.missArena))
		}
	})

	// 3. Oversized frameSummary is zeroed when any of the 3 bounds is exceeded.
	t.Run("OversizedFrameSummaryDrop", func(t *testing.T) {
		cases := []struct {
			name  string
			setup func(s *reachabilityOuterLeafWorkerScratch)
		}{
			{
				name: "DistinctFileIDs",
				setup: func(s *reachabilityOuterLeafWorkerScratch) {
					s.frameSummary = valuelog.LeafFrameValuePtrSummary{
						K:               2,
						DistinctFileIDs: make([]uint32, 1, maxPooledReachabilitySummaryDistinctFileIDs+1),
						Entries:         make([]valuelog.LeafFrameValuePtrEntry, 1, 4),
					}
				},
			},
			{
				name: "Entries",
				setup: func(s *reachabilityOuterLeafWorkerScratch) {
					s.frameSummary = valuelog.LeafFrameValuePtrSummary{
						K:               2,
						DistinctFileIDs: make([]uint32, 1, 4),
						Entries:         make([]valuelog.LeafFrameValuePtrEntry, 1, maxPooledReachabilitySummaryEntries+1),
					}
				},
			},
			{
				name: "MaxSummaryPtrs",
				setup: func(s *reachabilityOuterLeafWorkerScratch) {
					s.frameSummary = valuelog.LeafFrameValuePtrSummary{
						K:               2,
						DistinctFileIDs: make([]uint32, 1, 4),
						Entries: []valuelog.LeafFrameValuePtrEntry{
							{SubIndex: 0, Ptrs: make([]page.ValuePtr, maxPooledReachabilitySummaryPtrs+1)},
						},
					}
					s.observeFrameSummary()
				},
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				s := &reachabilityOuterLeafWorkerScratch{}
				tc.setup(s)
				s.resetForPool()
				if s.frameSummary.K != 0 ||
					cap(s.frameSummary.DistinctFileIDs) != 0 ||
					cap(s.frameSummary.Entries) != 0 ||
					s.maxSummaryPtrs != 0 {
					t.Fatalf("oversized frameSummary not zeroed: K=%d capDistinct=%d capEntries=%d maxPtrs=%d",
						s.frameSummary.K, cap(s.frameSummary.DistinctFileIDs), cap(s.frameSummary.Entries), s.maxSummaryPtrs)
				}
			})
		}
	})
}
