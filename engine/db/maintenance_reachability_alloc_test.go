package db

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/iterator"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
	"treedb.dev/internal/retainedalloc"
	"treedb.dev/internal/rootpublication"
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

func appendGroupedFramePointersInNewSegment(tb testing.TB, dir string, lane, seq uint32, ridBase uint64, numFrames, k int, valueAt func(frame, sub int) []byte) []page.ValuePtr {
	tb.Helper()
	walDir := ValueLogDirPath(dir)
	if err := os.MkdirAll(walDir, 0o755); err != nil {
		tb.Fatalf("mkdir value_vlog: %v", err)
	}
	fileID, err := valuelog.EncodeFileID(lane, seq)
	if err != nil {
		tb.Fatalf("encode file id lane=%d seq=%d: %v", lane, seq, err)
	}
	path := filepath.Join(walDir, fmt.Sprintf("value-l%d-%06d.log", lane, seq))
	w, err := valuelog.NewWriter(path, fileID)
	if err != nil {
		tb.Fatalf("new writer: %v", err)
	}
	w.SetBlockCompression(valuelog.BlockCodecSnappy, true)
	ptrs := make([]page.ValuePtr, 0, numFrames*k)
	rid := ridBase
	for f := 0; f < numFrames; f++ {
		batch := make([]valuelog.Record, k)
		for sub := 0; sub < k; sub++ {
			batch[sub] = valuelog.Record{RID: rid, Value: valueAt(f, sub)}
			rid++
		}
		framePtrs, err := w.AppendFrame(0, nil, batch)
		if err != nil {
			_ = w.Close()
			tb.Fatalf("AppendFrame(%d): %v", f, err)
		}
		ptrs = append(ptrs, framePtrs...)
	}
	if err := w.Close(); err != nil {
		tb.Fatalf("close writer: %v", err)
	}
	registerTestValueLogProducer(tb, dir, path, fileID)
	return ptrs
}

// summaryFreeLeafPageLog forwards single-page leaf appends to a rewriteWriter
// without implementing LeafPageBatchLog/LeafPagePreparedLog so outer leaves are
// written as summary-free records (no FrameFlagHasValuePtrSummary trailer).
// Combined with LeafPageReadCacheEntries=-1, this forces
// maintenanceReachabilityScan workers onto the pooled SequentialReader path.
type summaryFreeLeafPageLog struct {
	w *rewriteWriter
}

func (l summaryFreeLeafPageLog) AppendLeafPage(leafPage []byte) (page.LeafLogPtr, error) {
	rid, err := l.w.nextRecordRID()
	if err != nil {
		return page.LeafLogPtr{}, err
	}
	if err := l.w.ensureLeafWriterCapture(nil); err != nil {
		return page.LeafLogPtr{}, err
	}
	ptr, err := l.w.leafW.Append(0, nil, rid, leafPage)
	if err != nil {
		return page.LeafLogPtr{}, err
	}
	l.w.records++
	l.w.lastLeafRecordLen = page.ValuePtrRecordLength(ptr)
	return page.LeafLogPtrFromValuePtr(ptr)
}

func (l summaryFreeLeafPageLog) AppendLeafPageWithStableResources(leafPage []byte) (page.LeafLogPtr, *rootpublication.StableResourceSet, error) {
	capture, err := newRewriteStableOuterLeafCapture(l.w)
	if err != nil {
		return page.LeafLogPtr{}, nil, err
	}
	rid, err := l.w.nextRecordRID()
	if err != nil {
		return page.LeafLogPtr{}, nil, errors.Join(err, capture.abandon())
	}
	if err := l.w.ensureLeafWriterCapture(capture); err != nil {
		return page.LeafLogPtr{}, nil, errors.Join(err, capture.abandon())
	}
	ptr, err := l.w.leafW.Append(0, nil, rid, leafPage)
	if err != nil {
		return page.LeafLogPtr{}, nil, errors.Join(err, capture.abandon())
	}
	l.w.records++
	l.w.lastLeafRecordLen = page.ValuePtrRecordLength(ptr)
	leafPtr, err := page.LeafLogPtrFromValuePtr(ptr)
	if err != nil {
		return page.LeafLogPtr{}, nil, errors.Join(err, capture.abandon())
	}
	if err := capture.captureCurrent(); err != nil {
		return page.LeafLogPtr{}, nil, errors.Join(err, capture.abandon())
	}
	resources, err := capture.freeze([]page.LeafLogPtr{leafPtr})
	if err != nil {
		return page.LeafLogPtr{}, nil, err
	}
	return leafPtr, resources, nil
}

func (l summaryFreeLeafPageLog) Flush() error {
	return l.w.Flush()
}

func (l summaryFreeLeafPageLog) Sync() error {
	return l.w.Sync()
}

func (l summaryFreeLeafPageLog) bindStableResourcePinRegistry(registry *rootpublication.IdentityPinRegistry) error {
	return l.w.bindStableResourcePinRegistry(registry)
}

func (l summaryFreeLeafPageLog) bindStableResourceMetadata(owner *retainedalloc.Owner) error {
	return l.w.bindStableResourceMetadata(owner)
}

func (l summaryFreeLeafPageLog) LastLeafPageRecordLength() uint32 {
	return l.w.LastLeafPageRecordLength()
}

func (l summaryFreeLeafPageLog) CurrentValueLogSegment() (string, uint32, bool) {
	return l.w.CurrentValueLogSegment()
}

func (l summaryFreeLeafPageLog) CurrentLeafPageLogSegmentsSnapshot() ([]LeafPageLogSegment, error) {
	return l.w.CurrentLeafPageLogSegmentsSnapshot()
}

func (l summaryFreeLeafPageLog) CreatedLeafPageLogSegmentsSnapshot() ([]LeafPageLogSegment, error) {
	return l.w.CreatedLeafPageLogSegmentsSnapshot()
}

func (l summaryFreeLeafPageLog) MarkLeafPageLogSegmentsRegistered(segments []LeafPageLogSegment) {
	l.w.MarkLeafPageLogSegmentsRegistered(segments)
}

func buildReachabilityGroupedFrameDB(tb testing.TB, outerLeaves, summaryFreeOuterLeaves bool, numSegs, framesPerSeg, k int) (*DB, func()) {
	tb.Helper()
	dir := tb.TempDir()
	d, err := Open(Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: outerLeaves,
		LeafPrefixCompression:      true,
		IndexColumnarLeaves:        true,
		IndexPackedValuePtr:        true,
		LeafPageReadCacheEntries:   -1,
	})
	if err != nil {
		tb.Fatalf("Open: %v", err)
	}
	var leafLog *rewriteWriter
	if outerLeaves {
		leafLog = newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
		leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
		if summaryFreeOuterLeaves {
			d.SetLeafPageLog(summaryFreeLeafPageLog{w: leafLog})
		} else {
			d.SetLeafPageLog(leafLog)
		}
	}
	closeAll := func() {
		if leafLog != nil {
			_ = leafLog.Close()
		}
		_ = d.Close()
	}

	// Interleave keys by subindex so scan order visits subindex 0 of every frame
	// before subindexes 1..k-1. Forcing overflow at maxDirectGroupedFrames=2
	// keeps frames 0..1 in place inside directGroupedFrames and revisits those
	// exact frames after overflow.
	segPtrs := make([][]page.ValuePtr, numSegs)
	valPrefix := bytes.Repeat([]byte("reach-grouped-val-"), 8)
	for s := 0; s < numSegs; s++ {
		segPtrs[s] = appendGroupedFramePointersInNewSegment(tb, dir, 0, uint32(s+1), uint64(s+1)*1_000_000, framesPerSeg, k, func(frame, sub int) []byte {
			return fmt.Appendf(nil, "%s-s%d-f%04d-i%d", valPrefix, s, frame, sub)
		})
	}
	if err := d.RefreshValueLogSet(); err != nil {
		closeAll()
		tb.Fatalf("RefreshValueLogSet: %v", err)
	}

	mt, err := memtable.NewWithCapacityMode(0, memtable.ModeHashSorted)
	if err != nil {
		closeAll()
		tb.Fatalf("new memtable: %v", err)
	}
	keyIdx := 0
	for sub := 0; sub < k; sub++ {
		for f := 0; f < framesPerSeg; f++ {
			for s := 0; s < numSegs; s++ {
				ptr := segPtrs[s][f*k+sub]
				if !page.ValuePtrIsGrouped(ptr) {
					closeAll()
					tb.Fatalf("expected grouped ValuePtr, got %+v", ptr)
				}
				key := []byte(fmt.Sprintf("k/%02d/%08d", sub, keyIdx))
				mt.SetEntry(key, nil, ptr, node.FlagPointer)
				keyIdx++
			}
		}
	}
	mt.Freeze()

	policy := OrderedRootStoragePagerLeaves
	if outerLeaves {
		policy = OrderedRootStorageValueLogLeaves
	}
	_, rootIDs, err := d.PublishOrderedRootGroupWithSystemBuilder([]OrderedRootPublishInput{{
		BaseRoot:      0,
		Iter:          mt.NewIterator(nil, nil),
		StoragePolicy: policy,
	}}, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
		sysMT, sysErr := memtable.NewWithCapacityMode(0, memtable.ModeHashSorted)
		if sysErr != nil {
			return nil, sysErr
		}
		sysMT.Set([]byte("collections/root/reach_grouped/primary"), encodeMaintenanceRootID(rootIDs[0]))
		sysMT.Freeze()
		return sysMT.NewIterator(nil, nil), nil
	})
	if err != nil || len(rootIDs) != 1 || rootIDs[0] == 0 {
		closeAll()
		tb.Fatalf("PublishOrderedRootGroupWithSystemBuilder rootIDs=%v err=%v", rootIDs, err)
	}
	return d, closeAll
}

func TestMaintenanceReachabilityScan_DirectGroupedFrameDedupeAndOverflowParity(t *testing.T) {
	const (
		numSegs      = 2
		framesPerSeg = 6
		k            = 4
		totalKeys    = numSegs * framesPerSeg * k
		totalFrames  = numSegs * framesPerSeg
	)
	for _, tc := range []struct {
		name        string
		outerLeaves bool
	}{
		{name: "PagerLeaves_ScanLeafValues", outerLeaves: false},
		{name: "OuterLeaves_WorkerMergeAndSeqReader", outerLeaves: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, cleanup := buildReachabilityGroupedFrameDB(t, tc.outerLeaves, tc.outerLeaves, numSegs, framesPerSeg, k)
			defer cleanup()

			snap := d.AcquireSnapshot()
			if snap == nil {
				t.Fatal("AcquireSnapshot returned nil")
			}
			defer func() { _ = snap.Close() }()

			ctx := context.Background()
			collectors := maintenanceReachabilityValueLogRefCounts | maintenanceReachabilityValueLogLiveBytes

			// (a) Normal CollectGroupedFrameCounts=true (single directGroupedFrames map).
			resGrouped, err := d.maintenanceReachabilityScan(ctx, snap, maintenanceReachabilityScanOptions{
				Collectors:                collectors,
				CollectGroupedFrameCounts: true,
			})
			if err != nil {
				t.Fatalf("CollectGroupedFrameCounts=true scan: %v", err)
			}
			if tc.outerLeaves {
				if vset, ok := snap.reader.vlogs.(*valuelog.Set); !ok || vset == nil {
					t.Fatal("expected non-nil *valuelog.Set for SequentialReader fallback")
				}
				minBytes := (resGrouped.counters.PagesVisited + uint64(resGrouped.outerLeafRecords)) * uint64(page.PageSize)
				if resGrouped.outerLeafRecords == 0 || resGrouped.counters.PhysicalBytesRead < minBytes {
					t.Fatalf("expected summary-free SequentialReader outer-leaf decode: outerLeafRecords=%d pagesVisited=%d physicalBytesRead=%d want >= %d",
						resGrouped.outerLeafRecords, resGrouped.counters.PagesVisited, resGrouped.counters.PhysicalBytesRead, minBytes)
				}
			}
			if !resGrouped.valueLogGroupedFramesComplete || len(resGrouped.valueLogGroupedFrames) != numSegs {
				t.Fatalf("grouped frames complete=%v segs=%d want true, %d",
					resGrouped.valueLogGroupedFramesComplete, len(resGrouped.valueLogGroupedFrames), numSegs)
			}
			trackedFrames := 0
			for fid, seg := range resGrouped.valueLogGroupedFrames {
				for off, fr := range seg {
					trackedFrames++
					if fr.liveRefs != k || fr.recordLen == 0 {
						t.Fatalf("fid=%d off=%d fr=%+v want liveRefs=%d recordLen>0", fid, off, fr, k)
					}
				}
			}
			if trackedFrames != totalFrames {
				t.Fatalf("trackedFrames=%d want %d", trackedFrames, totalFrames)
			}
			wantDedupeHits := uint64(totalKeys - totalFrames)
			if resGrouped.counters.GroupedRecordDedupeHits != wantDedupeHits {
				t.Fatalf("GroupedRecordDedupeHits=%d want %d", resGrouped.counters.GroupedRecordDedupeHits, wantDedupeHits)
			}

			// (b) CollectGroupedFrameCounts=false (directGroupedRecordStarts map).
			resNoGrouped, err := d.maintenanceReachabilityScan(ctx, snap, maintenanceReachabilityScanOptions{
				Collectors:                collectors,
				CollectGroupedFrameCounts: false,
			})
			if err != nil {
				t.Fatalf("CollectGroupedFrameCounts=false scan: %v", err)
			}
			if resNoGrouped.valueLogGroupedFramesComplete || resNoGrouped.valueLogGroupedFrames != nil {
				t.Fatalf("CollectGroupedFrameCounts=false unexpectedly populated grouped frames: complete=%v len=%d",
					resNoGrouped.valueLogGroupedFramesComplete, len(resNoGrouped.valueLogGroupedFrames))
			}

			// (c) Forced overflow mid-scan (maxDirectGroupedFrames=2): frames 0..1
			// stay in place inside directGroupedFrames without spilling, post-overflow
			// new frames are recorded in key-only directGroupedRecordStarts, and
			// both pre-overflow and post-overflow frames are revisited cleanly.
			resOverflow, err := d.maintenanceReachabilityScan(ctx, snap, maintenanceReachabilityScanOptions{
				Collectors:                collectors,
				CollectGroupedFrameCounts: true,
				maxDirectGroupedFrames:    2,
			})
			if err != nil {
				t.Fatalf("forced overflow scan: %v", err)
			}
			if resOverflow.valueLogGroupedFramesComplete || resOverflow.valueLogGroupedFrames != nil {
				t.Fatalf("forced overflow should clear grouped frames: complete=%v len=%d",
					resOverflow.valueLogGroupedFramesComplete, len(resOverflow.valueLogGroupedFrames))
			}

			// (c2) Forced liveRefs overflow mid-scan (maxDirectGroupedFrameLiveRefs=1):
			// revisiting frame 0 at subindex 1 trips the liveRefs overflow guard
			// in place inside directGroupedFrames without spilling.
			resLiveRefsOverflow, err := d.maintenanceReachabilityScan(ctx, snap, maintenanceReachabilityScanOptions{
				Collectors:                    collectors,
				CollectGroupedFrameCounts:     true,
				maxDirectGroupedFrameLiveRefs: 1,
			})
			if err != nil {
				t.Fatalf("forced liveRefs overflow scan: %v", err)
			}
			if resLiveRefsOverflow.valueLogGroupedFramesComplete || resLiveRefsOverflow.valueLogGroupedFrames != nil {
				t.Fatalf("forced liveRefs overflow should clear grouped frames: complete=%v len=%d",
					resLiveRefsOverflow.valueLogGroupedFramesComplete, len(resLiveRefsOverflow.valueLogGroupedFrames))
			}

			// (d) Memoized baseline parity.
			resMemo, err := d.maintenanceReachabilityScan(ctx, snap, maintenanceReachabilityScanOptions{
				Collectors:          collectors,
				disableStreamDirect: true,
			})
			if err != nil {
				t.Fatalf("memo scan: %v", err)
			}

			for _, cmp := range []struct {
				label string
				res   maintenanceReachabilityResult
			}{
				{label: "CollectGroupedFrameCounts=false", res: resNoGrouped},
				{label: "ForcedOverflow(max=2)", res: resOverflow},
				{label: "ForcedLiveRefsOverflow(maxLiveRefs=1)", res: resLiveRefsOverflow},
			} {
				if !reflect.DeepEqual(cmp.res.valueLogLiveBytesBySegment, resGrouped.valueLogLiveBytesBySegment) {
					t.Fatalf("%s liveBytes=%v want %v", cmp.label, cmp.res.valueLogLiveBytesBySegment, resGrouped.valueLogLiveBytesBySegment)
				}
				if !reflect.DeepEqual(cmp.res.valueLogLiveRecordsBySegment, resGrouped.valueLogLiveRecordsBySegment) {
					t.Fatalf("%s liveRecords=%v want %v", cmp.label, cmp.res.valueLogLiveRecordsBySegment, resGrouped.valueLogLiveRecordsBySegment)
				}
				if !reflect.DeepEqual(cmp.res.valueLogRefCounts, resGrouped.valueLogRefCounts) {
					t.Fatalf("%s refCounts=%v want %v", cmp.label, cmp.res.valueLogRefCounts, resGrouped.valueLogRefCounts)
				}
				if cmp.res.counters.GroupedRecordDedupeHits != resGrouped.counters.GroupedRecordDedupeHits {
					t.Fatalf("%s GroupedRecordDedupeHits=%d want %d", cmp.label, cmp.res.counters.GroupedRecordDedupeHits, resGrouped.counters.GroupedRecordDedupeHits)
				}
				if cmp.res.recordLengthLookups != resGrouped.recordLengthLookups {
					t.Fatalf("%s recordLengthLookups=%d want %d", cmp.label, cmp.res.recordLengthLookups, resGrouped.recordLengthLookups)
				}
			}
			if !reflect.DeepEqual(resGrouped.valueLogLiveBytesBySegment, resMemo.valueLogLiveBytesBySegment) {
				t.Fatalf("grouped liveBytes=%v memo=%v", resGrouped.valueLogLiveBytesBySegment, resMemo.valueLogLiveBytesBySegment)
			}
			if !reflect.DeepEqual(resGrouped.valueLogLiveRecordsBySegment, resMemo.valueLogLiveRecordsBySegment) {
				t.Fatalf("grouped liveRecords=%v memo=%v", resGrouped.valueLogLiveRecordsBySegment, resMemo.valueLogLiveRecordsBySegment)
			}
			if !reflect.DeepEqual(resGrouped.valueLogRefCounts, resMemo.valueLogRefCounts) {
				t.Fatalf("grouped refCounts=%v memo=%v", resGrouped.valueLogRefCounts, resMemo.valueLogRefCounts)
			}
		})
	}
}

func BenchmarkMaintenanceReachabilityScan_GroupedFrameCountsAndSeqReader(b *testing.B) {
	// 16,384 pointer-backed keys across 4,096 grouped value-log frames (4 segs x
	// 1,024 frames x k=4) stored in uncached outer leaves so every scan exercises
	// BOTH embedded SequentialReader.Reset reuse AND single-map directGroupedFrames
	// deduplication (eliminating directGroupedRecordStarts).
	const (
		numSegs      = 4
		framesPerSeg = 1024
		k            = 4
		totalKeys    = numSegs * framesPerSeg * k
		totalFrames  = numSegs * framesPerSeg
	)
	d, cleanup := buildReachabilityGroupedFrameDB(b, true, true, numSegs, framesPerSeg, k)
	defer cleanup()

	snap := d.AcquireSnapshot()
	if snap == nil {
		b.Fatal("AcquireSnapshot returned nil")
	}
	defer func() { _ = snap.Close() }()
	if vset, ok := snap.reader.vlogs.(*valuelog.Set); !ok || vset == nil {
		b.Fatal("expected non-nil *valuelog.Set so workers initialize pooled SequentialReader")
	}

	ctx := context.Background()
	opts := maintenanceReachabilityScanOptions{
		Collectors:                maintenanceReachabilityValueLogRefCounts | maintenanceReachabilityValueLogLiveBytes,
		CollectGroupedFrameCounts: true,
	}
	warm, err := d.maintenanceReachabilityScan(ctx, snap, opts)
	if err != nil {
		b.Fatalf("warmup scan: %v", err)
	}
	if warm.nestedValuePointers != totalKeys || !warm.valueLogGroupedFramesComplete {
		b.Fatalf("warmup nested=%d complete=%v want %d true", warm.nestedValuePointers, warm.valueLogGroupedFramesComplete, totalKeys)
	}
	if warm.counters.GroupedRecordDedupeHits != uint64(totalKeys-totalFrames) {
		b.Fatalf("warmup GroupedRecordDedupeHits=%d want %d", warm.counters.GroupedRecordDedupeHits, totalKeys-totalFrames)
	}
	minBytes := (warm.counters.PagesVisited + uint64(warm.outerLeafRecords)) * uint64(page.PageSize)
	if warm.outerLeafRecords == 0 || warm.counters.PhysicalBytesRead < minBytes {
		b.Fatalf("warmup did not exercise summary-free SequentialReader fallback: outerLeafRecords=%d pagesVisited=%d physicalBytesRead=%d want >= %d",
			warm.outerLeafRecords, warm.counters.PagesVisited, warm.counters.PhysicalBytesRead, minBytes)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := d.maintenanceReachabilityScan(ctx, snap, opts)
		if err != nil {
			b.Fatalf("maintenanceReachabilityScan: %v", err)
		}
		if res.nestedValuePointers != totalKeys || !res.valueLogGroupedFramesComplete {
			b.Fatalf("nested=%d complete=%v", res.nestedValuePointers, res.valueLogGroupedFramesComplete)
		}
	}
}

func TestMaintenanceReachabilityScan_DirectGroupedFrameMixedFileIDsAndPoolInvariants(t *testing.T) {
	t.Run("MixedOrdinaryAndNonOrdinaryFileIDsOverflowParity", func(t *testing.T) {
		reachabilityGroupedFrameMapPool.drain()
		reachabilityGroupedStartMapPool.drain()
		defer reachabilityGroupedFrameMapPool.drain()
		defer reachabilityGroupedStartMapPool.drain()

		const (
			framesPerSeg = 6
			k            = 4
		)
		dir := t.TempDir()
		d, err := Open(Options{
			Dir:                        dir,
			Durability:                 DurabilityWALOffRelaxed,
			DisableBackgroundPrune:     true,
			IndexOuterLeavesInValueLog: false,
			LeafPrefixCompression:      true,
			IndexColumnarLeaves:        true,
			IndexPackedValuePtr:        true,
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = d.Close() }()

		valPrefix := bytes.Repeat([]byte("reach-mixed-val-"), 8)
		// 2 ordinary segments (lane 0) + 1 non-ordinary segment (rewriteLeafLogLaneID).
		segSpecs := []struct {
			lane uint32
			seq  uint32
		}{
			{lane: 0, seq: 1},
			{lane: 0, seq: 2},
			{lane: rewriteLeafLogLaneID, seq: 100},
		}
		segPtrs := make([][]page.ValuePtr, len(segSpecs))
		for s, spec := range segSpecs {
			segPtrs[s] = appendGroupedFramePointersInNewSegment(t, dir, spec.lane, spec.seq, uint64(s+1)*1_000_000, framesPerSeg, k, func(frame, sub int) []byte {
				return fmt.Appendf(nil, "%s-s%d-f%04d-i%d", valPrefix, s, frame, sub)
			})
		}
		ordinaryFID0 := segPtrs[0][0].FileID
		ordinaryFID1 := segPtrs[1][0].FileID
		nonOrdinaryFID := segPtrs[2][0].FileID
		if !isOrdinaryValueLogFileID(ordinaryFID0) || !isOrdinaryValueLogFileID(ordinaryFID1) || isOrdinaryValueLogFileID(nonOrdinaryFID) {
			t.Fatalf("unexpected FileID classification: ord0=%d ord1=%d nonOrd=%d", ordinaryFID0, ordinaryFID1, nonOrdinaryFID)
		}
		if err := d.RefreshValueLogSet(); err != nil {
			t.Fatalf("RefreshValueLogSet: %v", err)
		}

		mt, err := memtable.NewWithCapacityMode(0, memtable.ModeHashSorted)
		if err != nil {
			t.Fatalf("new memtable: %v", err)
		}
		keyIdx := 0
		for sub := 0; sub < k; sub++ {
			for f := 0; f < framesPerSeg; f++ {
				for s := range segSpecs {
					ptr := segPtrs[s][f*k+sub]
					key := []byte(fmt.Sprintf("k/%02d/%08d", sub, keyIdx))
					mt.SetEntry(key, nil, ptr, node.FlagPointer)
					keyIdx++
				}
			}
		}
		mt.Freeze()

		_, rootIDs, err := d.PublishOrderedRootGroupWithSystemBuilder([]OrderedRootPublishInput{{
			BaseRoot:      0,
			Iter:          mt.NewIterator(nil, nil),
			StoragePolicy: OrderedRootStoragePagerLeaves,
		}}, func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
			sysMT, sysErr := memtable.NewWithCapacityMode(0, memtable.ModeHashSorted)
			if sysErr != nil {
				return nil, sysErr
			}
			sysMT.Set([]byte("collections/root/reach_mixed/primary"), encodeMaintenanceRootID(rootIDs[0]))
			sysMT.Freeze()
			return sysMT.NewIterator(nil, nil), nil
		})
		if err != nil || len(rootIDs) != 1 || rootIDs[0] == 0 {
			t.Fatalf("PublishOrderedRootGroupWithSystemBuilder rootIDs=%v err=%v", rootIDs, err)
		}

		snap := d.AcquireSnapshot()
		if snap == nil {
			t.Fatal("AcquireSnapshot returned nil")
		}
		defer func() { _ = snap.Close() }()

		ctx := context.Background()
		collectors := maintenanceReachabilityValueLogRefCounts | maintenanceReachabilityValueLogLiveBytes

		resGrouped, err := d.maintenanceReachabilityScan(ctx, snap, maintenanceReachabilityScanOptions{
			Collectors:                collectors,
			CollectGroupedFrameCounts: true,
		})
		if err != nil {
			t.Fatalf("grouped scan: %v", err)
		}
		if !resGrouped.valueLogGroupedFramesComplete {
			t.Fatal("expected valueLogGroupedFramesComplete=true")
		}
		if len(resGrouped.valueLogGroupedFrames) != 2 {
			t.Fatalf("valueLogGroupedFrames segs=%d want 2 ordinary segments", len(resGrouped.valueLogGroupedFrames))
		}
		if _, hasNonOrd := resGrouped.valueLogGroupedFrames[nonOrdinaryFID]; hasNonOrd {
			t.Fatalf("non-ordinary fileID %d should not appear in valueLogGroupedFrames", nonOrdinaryFID)
		}
		// Published ordinary maps must NOT enter the frame pool, while the
		// non-ordinary segment's start map MUST be recycled into the start pool.
		if fMaps, fEntries := reachabilityGroupedFrameMapPool.stats(); fMaps != 0 || fEntries != 0 {
			t.Fatalf("published scan recycled frame maps: maps=%d entries=%d want 0, 0", fMaps, fEntries)
		}
		if sMaps, sEntries := reachabilityGroupedStartMapPool.stats(); sMaps != 1 || sEntries != reachabilityGroupedMapInitCap {
			t.Fatalf("mixed scan start pool stats=(%d,%d) want (1,%d)", sMaps, sEntries, reachabilityGroupedMapInitCap)
		}

		// Snapshot published valueLogGroupedFrames and verify subsequent
		// overflowing/no-grouped scans never clear or mutate published maps.
		wantPublished := make(map[uint32]map[uint64]valueLogGroupedFrameLive, len(resGrouped.valueLogGroupedFrames))
		for fid, seg := range resGrouped.valueLogGroupedFrames {
			cp := make(map[uint64]valueLogGroupedFrameLive, len(seg))
			for off, fr := range seg {
				cp[off] = fr
			}
			wantPublished[fid] = cp
		}

		resMaxFrames, err := d.maintenanceReachabilityScan(ctx, snap, maintenanceReachabilityScanOptions{
			Collectors:                collectors,
			CollectGroupedFrameCounts: true,
			maxDirectGroupedFrames:    2,
		})
		if err != nil {
			t.Fatalf("maxDirectGroupedFrames overflow scan: %v", err)
		}
		if resMaxFrames.valueLogGroupedFramesComplete || resMaxFrames.valueLogGroupedFrames != nil {
			t.Fatalf("overflow scan leaked grouped frames: complete=%v len=%d",
				resMaxFrames.valueLogGroupedFramesComplete, len(resMaxFrames.valueLogGroupedFrames))
		}
		if fMaps, fEntries := reachabilityGroupedFrameMapPool.stats(); fMaps != 2 || fEntries != 2*reachabilityGroupedMapInitCap {
			t.Fatalf("overflow scan frame pool stats=(%d,%d) want (2,%d)", fMaps, fEntries, 2*reachabilityGroupedMapInitCap)
		}
		if sMaps, sEntries := reachabilityGroupedStartMapPool.stats(); sMaps != 3 || sEntries != 3*reachabilityGroupedMapInitCap {
			t.Fatalf("overflow scan start pool stats=(%d,%d) want (3,%d)", sMaps, sEntries, 3*reachabilityGroupedMapInitCap)
		}

		resLiveRefs, err := d.maintenanceReachabilityScan(ctx, snap, maintenanceReachabilityScanOptions{
			Collectors:                    collectors,
			CollectGroupedFrameCounts:     true,
			maxDirectGroupedFrameLiveRefs: 1,
		})
		if err != nil {
			t.Fatalf("maxDirectGroupedFrameLiveRefs overflow scan: %v", err)
		}
		if resLiveRefs.valueLogGroupedFramesComplete || resLiveRefs.valueLogGroupedFrames != nil {
			t.Fatalf("liveRefs overflow scan leaked grouped frames: complete=%v len=%d",
				resLiveRefs.valueLogGroupedFramesComplete, len(resLiveRefs.valueLogGroupedFrames))
		}

		resNoGrouped, err := d.maintenanceReachabilityScan(ctx, snap, maintenanceReachabilityScanOptions{
			Collectors:                collectors,
			CollectGroupedFrameCounts: false,
		})
		if err != nil {
			t.Fatalf("CollectGroupedFrameCounts=false scan: %v", err)
		}
		if sMaps, sEntries := reachabilityGroupedStartMapPool.stats(); sMaps != 3 || sEntries != 3*reachabilityGroupedMapInitCap {
			t.Fatalf("no-grouped scan start pool stats=(%d,%d) want (3,%d)", sMaps, sEntries, 3*reachabilityGroupedMapInitCap)
		}

		resMemo, err := d.maintenanceReachabilityScan(ctx, snap, maintenanceReachabilityScanOptions{
			Collectors:          collectors,
			disableStreamDirect: true,
		})
		if err != nil {
			t.Fatalf("memo scan: %v", err)
		}

		// Verify published map from resGrouped is still 100% intact.
		if !reflect.DeepEqual(resGrouped.valueLogGroupedFrames, wantPublished) {
			t.Fatalf("published valueLogGroupedFrames was mutated after subsequent scans: got=%v want=%v",
				resGrouped.valueLogGroupedFrames, wantPublished)
		}

		for _, cmp := range []struct {
			label string
			res   maintenanceReachabilityResult
		}{
			{label: "maxDirectGroupedFrames=2", res: resMaxFrames},
			{label: "maxDirectGroupedFrameLiveRefs=1", res: resLiveRefs},
			{label: "CollectGroupedFrameCounts=false", res: resNoGrouped},
		} {
			if !reflect.DeepEqual(cmp.res.valueLogLiveBytesBySegment, resGrouped.valueLogLiveBytesBySegment) {
				t.Fatalf("%s liveBytes=%v want %v", cmp.label, cmp.res.valueLogLiveBytesBySegment, resGrouped.valueLogLiveBytesBySegment)
			}
			if !reflect.DeepEqual(cmp.res.valueLogLiveRecordsBySegment, resGrouped.valueLogLiveRecordsBySegment) {
				t.Fatalf("%s liveRecords=%v want %v", cmp.label, cmp.res.valueLogLiveRecordsBySegment, resGrouped.valueLogLiveRecordsBySegment)
			}
			if !reflect.DeepEqual(cmp.res.valueLogRefCounts, resGrouped.valueLogRefCounts) {
				t.Fatalf("%s refCounts=%v want %v", cmp.label, cmp.res.valueLogRefCounts, resGrouped.valueLogRefCounts)
			}
			if cmp.res.counters.GroupedRecordDedupeHits != resGrouped.counters.GroupedRecordDedupeHits {
				t.Fatalf("%s GroupedRecordDedupeHits=%d want %d", cmp.label, cmp.res.counters.GroupedRecordDedupeHits, resGrouped.counters.GroupedRecordDedupeHits)
			}
			if cmp.res.recordLengthLookups != resGrouped.recordLengthLookups {
				t.Fatalf("%s recordLengthLookups=%d want %d", cmp.label, cmp.res.recordLengthLookups, resGrouped.recordLengthLookups)
			}
		}
		if !reflect.DeepEqual(resGrouped.valueLogLiveBytesBySegment, resMemo.valueLogLiveBytesBySegment) {
			t.Fatalf("grouped liveBytes=%v memo=%v", resGrouped.valueLogLiveBytesBySegment, resMemo.valueLogLiveBytesBySegment)
		}
		if !reflect.DeepEqual(resGrouped.valueLogLiveRecordsBySegment, resMemo.valueLogLiveRecordsBySegment) {
			t.Fatalf("grouped liveRecords=%v memo=%v", resGrouped.valueLogLiveRecordsBySegment, resMemo.valueLogLiveRecordsBySegment)
		}
		if !reflect.DeepEqual(resGrouped.valueLogRefCounts, resMemo.valueLogRefCounts) {
			t.Fatalf("grouped refCounts=%v memo=%v", resGrouped.valueLogRefCounts, resMemo.valueLogRefCounts)
		}
	})

	t.Run("PoolHighWaterBoundsAndOversizedDrop", func(t *testing.T) {
		reachabilityGroupedFrameMapPool.drain()
		reachabilityGroupedStartMapPool.drain()
		defer reachabilityGroupedFrameMapPool.drain()
		defer reachabilityGroupedStartMapPool.drain()

		// Verify highWater preservation across reuse (retained Go buckets after clear).
		e := reachabilityGroupedFrameMapPool.get()
		if e.highWater != reachabilityGroupedMapInitCap {
			t.Fatalf("fresh highWater=%d want %d", e.highWater, reachabilityGroupedMapInitCap)
		}
		for i := uint64(0); i < 128; i++ {
			e.m[i] = valueLogGroupedFrameLive{liveRefs: 1, recordLen: 64}
		}
		if !reachabilityGroupedFrameMapPool.put(e) {
			t.Fatal("expected 128-entry frame map to be pooled")
		}
		if maps, entries := reachabilityGroupedFrameMapPool.stats(); maps != 1 || entries != 128 {
			t.Fatalf("after 128-entry put: stats=(%d,%d) want (1,128)", maps, entries)
		}
		reused := reachabilityGroupedFrameMapPool.get()
		if len(reused.m) != 0 || reused.highWater != 128 {
			t.Fatalf("reused map len=%d highWater=%d want 0, 128", len(reused.m), reused.highWater)
		}
		reused.m[1] = valueLogGroupedFrameLive{liveRefs: 1, recordLen: 32}
		reused.m[2] = valueLogGroupedFrameLive{liveRefs: 1, recordLen: 32}
		if !reachabilityGroupedFrameMapPool.put(reused) {
			t.Fatal("expected reused map to re-enter pool")
		}
		if maps, entries := reachabilityGroupedFrameMapPool.stats(); maps != 1 || entries != 128 {
			t.Fatalf("acquiredHighWater lost across reuse: stats=(%d,%d) want (1,128)", maps, entries)
		}
		reachabilityGroupedFrameMapPool.drain()

		// Large pooled maps (>= 1024 high-water) reused at >= 25% utilization
		// are retained with high-water accounting, while heavily underused
		// (< 25%) large maps are dropped BEFORE calling clear(m).
		large := reachabilityGroupedFrameMapPool.get()
		for i := uint64(0); i < 2048; i++ {
			large.m[i] = valueLogGroupedFrameLive{liveRefs: 1, recordLen: 64}
		}
		if !reachabilityGroupedFrameMapPool.put(large) {
			t.Fatal("expected 2048-entry frame map to be pooled")
		}
		if maps, entries := reachabilityGroupedFrameMapPool.stats(); maps != 1 || entries != 2048 {
			t.Fatalf("after 2048-entry put: stats=(%d,%d) want (1,2048)", maps, entries)
		}
		largeReused := reachabilityGroupedFrameMapPool.get()
		if largeReused.highWater != 2048 || len(largeReused.m) != 0 {
			t.Fatalf("largeReused highWater=%d len=%d want 2048, 0", largeReused.highWater, len(largeReused.m))
		}
		for i := uint64(0); i < 512; i++ { // 512*4 == 2048 (25% utilization) -> retained
			largeReused.m[i] = valueLogGroupedFrameLive{liveRefs: 1, recordLen: 32}
		}
		if !reachabilityGroupedFrameMapPool.put(largeReused) {
			t.Fatal("expected 25%-utilized 2048-entry map to be retained")
		}
		if maps, entries := reachabilityGroupedFrameMapPool.stats(); maps != 1 || entries != 2048 {
			t.Fatalf("after 25%%-utilized put: stats=(%d,%d) want (1,2048)", maps, entries)
		}
		largeUnderused := reachabilityGroupedFrameMapPool.get()
		for i := uint64(0); i < 10; i++ { // 10*4 < 2048 (< 25% utilization) -> dropped before clear
			largeUnderused.m[i] = valueLogGroupedFrameLive{liveRefs: 1, recordLen: 32}
		}
		if reachabilityGroupedFrameMapPool.put(largeUnderused) {
			t.Fatal("expected heavily underused 2048-entry map (len=10) to be dropped")
		}
		if len(largeUnderused.m) != 10 {
			t.Fatalf("underused large map was cleared before rejection: len=%d want 10", len(largeUnderused.m))
		}
		if maps, entries := reachabilityGroupedFrameMapPool.stats(); maps != 0 || entries != 0 {
			t.Fatalf("after underused drop: stats=(%d,%d) want (0,0)", maps, entries)
		}

		// Zero/negative highWater on empty map is rejected.
		if reachabilityGroupedFrameMapPool.put(pooledGroupedFrameMap{m: make(map[uint64]valueLogGroupedFrameLive), highWater: 0}) {
			t.Fatal("expected zero-highWater empty map to be rejected")
		}

		// Oversized maps (> maxPerMap) must be rejected BEFORE calling clear(m).
		oversizedByHW := pooledGroupedFrameMap{
			m:         map[uint64]valueLogGroupedFrameLive{1: {liveRefs: 1, recordLen: 16}},
			highWater: maxPooledReachabilityGroupedMapPerMap + 1,
		}
		if reachabilityGroupedFrameMapPool.put(oversizedByHW) {
			t.Fatal("expected oversized highWater map to be dropped")
		}
		if len(oversizedByHW.m) != 1 {
			t.Fatalf("oversized map was cleared before rejection: len=%d want 1", len(oversizedByHW.m))
		}
		oversizedStart := make(map[uint64]struct{}, maxPooledReachabilityGroupedMapPerMap+1)
		for i := uint64(0); i < maxPooledReachabilityGroupedMapPerMap+1; i++ {
			oversizedStart[i] = struct{}{}
		}
		if reachabilityGroupedStartMapPool.put(pooledGroupedStartMap{m: oversizedStart, highWater: reachabilityGroupedMapInitCap}) {
			t.Fatal("expected oversized len(m) start map to be dropped")
		}
		if len(oversizedStart) != maxPooledReachabilityGroupedMapPerMap+1 {
			t.Fatalf("oversized start map was cleared before rejection: len=%d", len(oversizedStart))
		}

		// Enforce maxMaps cap (64).
		entries := make([]pooledGroupedStartMap, maxPooledReachabilityGroupedMapCount+8)
		for i := range entries {
			entries[i] = reachabilityGroupedStartMapPool.get()
		}
		for i, entry := range entries {
			accepted := reachabilityGroupedStartMapPool.put(entry)
			if i < maxPooledReachabilityGroupedMapCount && !accepted {
				t.Fatalf("put %d within maxMaps should be accepted", i)
			}
			if i >= maxPooledReachabilityGroupedMapCount && accepted {
				t.Fatalf("put %d above maxMaps should be rejected", i)
			}
		}
		if maps, entries := reachabilityGroupedStartMapPool.stats(); maps != maxPooledReachabilityGroupedMapCount || entries != maxPooledReachabilityGroupedMapCount*reachabilityGroupedMapInitCap {
			t.Fatalf("maxMaps bound stats=(%d,%d) want (%d,%d)",
				maps, entries, maxPooledReachabilityGroupedMapCount, maxPooledReachabilityGroupedMapCount*reachabilityGroupedMapInitCap)
		}
		reachabilityGroupedStartMapPool.drain()

		// Enforce maxTotalEntries cap (131072 = 2 * 65536). Populate 25% of
		// maxPerMap so entries pass the underused-large-map filter.
		const minUtilized = maxPooledReachabilityGroupedMapPerMap / 4
		for i := 0; i < 3; i++ {
			m := make(map[uint64]struct{}, minUtilized)
			for j := uint64(0); j < minUtilized; j++ {
				m[j] = struct{}{}
			}
			entry := pooledGroupedStartMap{
				m:         m,
				highWater: maxPooledReachabilityGroupedMapPerMap,
			}
			accepted := reachabilityGroupedStartMapPool.put(entry)
			if i < 2 && !accepted {
				t.Fatalf("put %d of maxPerMap should be accepted", i)
			}
			if i >= 2 && accepted {
				t.Fatalf("put %d of maxPerMap should exceed maxTotalEntries", i)
			}
		}
		if maps, entries := reachabilityGroupedStartMapPool.stats(); maps != 2 || entries != maxPooledReachabilityGroupedMapTotal {
			t.Fatalf("maxTotalEntries bound stats=(%d,%d) want (2,%d)", maps, entries, maxPooledReachabilityGroupedMapTotal)
		}
		reachabilityGroupedStartMapPool.drain()

		// Non-blocking TryLock under lock contention.
		reachabilityGroupedFrameMapPool.mu.Lock()
		done := make(chan struct{})
		go func() {
			got := reachabilityGroupedFrameMapPool.get()
			if got.m == nil || got.highWater != reachabilityGroupedMapInitCap {
				t.Errorf("contended get=%+v", got)
			}
			if reachabilityGroupedFrameMapPool.put(got) {
				t.Errorf("contended put unexpectedly succeeded")
			}
			close(done)
		}()
		<-done
		reachabilityGroupedFrameMapPool.mu.Unlock()
		if maps, entries := reachabilityGroupedFrameMapPool.stats(); maps != 0 || entries != 0 {
			t.Fatalf("contended pool stats=(%d,%d) want (0,0)", maps, entries)
		}
	})

	t.Run("ConcurrentScansRaceFreeAndBounded", func(t *testing.T) {
		reachabilityGroupedFrameMapPool.drain()
		reachabilityGroupedStartMapPool.drain()
		defer reachabilityGroupedFrameMapPool.drain()
		defer reachabilityGroupedStartMapPool.drain()

		const (
			numSegs      = 4
			framesPerSeg = 32
			k            = 4
		)
		d, cleanup := buildReachabilityGroupedFrameDB(t, false, false, numSegs, framesPerSeg, k)
		defer cleanup()

		snap := d.AcquireSnapshot()
		if snap == nil {
			t.Fatal("AcquireSnapshot returned nil")
		}
		defer func() { _ = snap.Close() }()

		ctx := context.Background()
		collectors := maintenanceReachabilityValueLogRefCounts | maintenanceReachabilityValueLogLiveBytes
		baseline, err := d.maintenanceReachabilityScan(ctx, snap, maintenanceReachabilityScanOptions{
			Collectors:                collectors,
			CollectGroupedFrameCounts: true,
		})
		if err != nil {
			t.Fatalf("baseline scan: %v", err)
		}

		const workers = 8
		const iters = 6
		var wg sync.WaitGroup
		errCh := make(chan error, workers)
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				for i := 0; i < iters; i++ {
					var opts maintenanceReachabilityScanOptions
					opts.Collectors = collectors
					expectPublished := false
					switch (id + i) % 4 {
					case 0:
						opts.CollectGroupedFrameCounts = true
						expectPublished = true
					case 1:
						opts.CollectGroupedFrameCounts = true
						opts.maxDirectGroupedFrames = 4
					case 2:
						opts.CollectGroupedFrameCounts = true
						opts.maxDirectGroupedFrameLiveRefs = 1
					case 3:
						opts.CollectGroupedFrameCounts = false
					}
					res, scanErr := d.maintenanceReachabilityScan(ctx, snap, opts)
					if scanErr != nil {
						errCh <- scanErr
						return
					}
					if !reflect.DeepEqual(res.valueLogLiveBytesBySegment, baseline.valueLogLiveBytesBySegment) {
						errCh <- fmt.Errorf("worker %d iter %d liveBytes mismatch", id, i)
						return
					}
					if res.counters.GroupedRecordDedupeHits != baseline.counters.GroupedRecordDedupeHits {
						errCh <- fmt.Errorf("worker %d iter %d dedupeHits=%d want %d",
							id, i, res.counters.GroupedRecordDedupeHits, baseline.counters.GroupedRecordDedupeHits)
						return
					}
					if expectPublished {
						if !res.valueLogGroupedFramesComplete || len(res.valueLogGroupedFrames) != numSegs {
							errCh <- fmt.Errorf("worker %d iter %d expected published frames", id, i)
							return
						}
						// Verify published map contents remain intact while other
						// goroutines acquire/release pooled maps concurrently.
						if !reflect.DeepEqual(res.valueLogGroupedFrames, baseline.valueLogGroupedFrames) {
							errCh <- fmt.Errorf("worker %d iter %d published frames mismatch", id, i)
							return
						}
					} else if res.valueLogGroupedFramesComplete || res.valueLogGroupedFrames != nil {
						errCh <- fmt.Errorf("worker %d iter %d unexpected published frames", id, i)
						return
					}
				}
			}(w)
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatal(err)
		}
		fMaps, fEntries := reachabilityGroupedFrameMapPool.stats()
		if fMaps < 0 || fMaps > maxPooledReachabilityGroupedMapCount || fEntries < 0 || fEntries > maxPooledReachabilityGroupedMapTotal {
			t.Fatalf("frame pool out of bounds: maps=%d entries=%d", fMaps, fEntries)
		}
		sMaps, sEntries := reachabilityGroupedStartMapPool.stats()
		if sMaps < 0 || sMaps > maxPooledReachabilityGroupedMapCount || sEntries < 0 || sEntries > maxPooledReachabilityGroupedMapTotal {
			t.Fatalf("start pool out of bounds: maps=%d entries=%d", sMaps, sEntries)
		}
	})
}

func BenchmarkMaintenanceReachabilityScan_DirectGroupedFrameOverflow(b *testing.B) {
	// 32,768 pointer-backed keys across 8,192 grouped value-log frames (4 segs x
	// 2,048 frames x k=4). Setting maxDirectGroupedFrames = totalFrames / 2
	// triggers overflow mid-scan across all 4 segments, exercising both in-place
	// overflow dedupe (no spillDirectGroupedFramesToStarts copy) and bounded
	// grouped-frame map pool recycling across scans.
	const (
		numSegs      = 4
		framesPerSeg = 2048
		k            = 4
		totalKeys    = numSegs * framesPerSeg * k
		totalFrames  = numSegs * framesPerSeg
	)
	d, cleanup := buildReachabilityGroupedFrameDB(b, false, false, numSegs, framesPerSeg, k)
	defer cleanup()

	snap := d.AcquireSnapshot()
	if snap == nil {
		b.Fatal("AcquireSnapshot returned nil")
	}
	defer func() { _ = snap.Close() }()

	ctx := context.Background()
	opts := maintenanceReachabilityScanOptions{
		Collectors:                maintenanceReachabilityValueLogRefCounts | maintenanceReachabilityValueLogLiveBytes,
		CollectGroupedFrameCounts: true,
		maxDirectGroupedFrames:    totalFrames / 2,
	}
	warm, err := d.maintenanceReachabilityScan(ctx, snap, opts)
	if err != nil {
		b.Fatalf("warmup scan: %v", err)
	}
	if warm.valuePointerRecords != totalKeys || warm.valueLogGroupedFramesComplete || warm.valueLogGroupedFrames != nil {
		b.Fatalf("warmup ptrs=%d complete=%v frames=%v want %d false nil",
			warm.valuePointerRecords, warm.valueLogGroupedFramesComplete, warm.valueLogGroupedFrames != nil, totalKeys)
	}
	if warm.counters.GroupedRecordDedupeHits != uint64(totalKeys-totalFrames) {
		b.Fatalf("warmup GroupedRecordDedupeHits=%d want %d", warm.counters.GroupedRecordDedupeHits, totalKeys-totalFrames)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := d.maintenanceReachabilityScan(ctx, snap, opts)
		if err != nil {
			b.Fatalf("maintenanceReachabilityScan: %v", err)
		}
		if res.valuePointerRecords != totalKeys || res.valueLogGroupedFramesComplete {
			b.Fatalf("ptrs=%d complete=%v", res.valuePointerRecords, res.valueLogGroupedFramesComplete)
		}
	}
}
