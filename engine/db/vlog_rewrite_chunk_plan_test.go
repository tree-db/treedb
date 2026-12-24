package db

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"treedb.dev/engine/page"
	"treedb.dev/internal/node"
	"treedb.dev/internal/tree"
	"treedb.dev/internal/valuelog"
)

func TestEstimateValueLogLiveBytesByChunk_SplitsPointerRecordsAcrossChunks(t *testing.T) {
	dir := t.TempDir()

	db, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer closeNoErr(t, db)

	ptrs := appendPointersInNewSegment(t, dir, 0, 1, 260_000, 2, func(i int) []byte {
		return bytes.Repeat([]byte{byte('a' + i)}, 1500)
	})

	b := db.NewBatch().(*Batch)
	if err := b.SetPointer([]byte("k1"), ptrs[0]); err != nil {
		t.Fatalf("set k1: %v", err)
	}
	if err := b.SetPointer([]byte("k2"), ptrs[1]); err != nil {
		t.Fatalf("set k2: %v", err)
	}
	if err := b.Write(); err != nil {
		t.Fatalf("seed write: %v", err)
	}
	closeNoErr(t, b)

	chunkBytes := int64(1024)
	liveByChunk, err := db.estimateValueLogLiveBytesByChunk(context.Background(), chunkBytes)
	if err != nil {
		t.Fatalf("estimateValueLogLiveBytesByChunk: %v", err)
	}
	if len(liveByChunk) != 2 {
		t.Fatalf("chunk entries=%d want 2 (got=%v)", len(liveByChunk), liveByChunk)
	}

	recordLen1, err := db.valueLogRecordLengthForRewrite(ptrs[0])
	if err != nil {
		t.Fatalf("record length 1: %v", err)
	}
	recordLen2, err := db.valueLogRecordLengthForRewrite(ptrs[1])
	if err != nil {
		t.Fatalf("record length 2: %v", err)
	}
	chunk1, err := valueLogChunkOffsetForPtr(ptrs[0], chunkBytes)
	if err != nil {
		t.Fatalf("chunk offset 1: %v", err)
	}
	chunk2, err := valueLogChunkOffsetForPtr(ptrs[1], chunkBytes)
	if err != nil {
		t.Fatalf("chunk offset 2: %v", err)
	}
	if chunk1 == chunk2 {
		t.Fatalf("expected separate chunk offsets, got %d and %d", chunk1, chunk2)
	}
	if got, want := liveByChunk[valueLogChunkKey{fileID: ptrs[0].FileID, chunkOffset: chunk1}], (int64(recordLen1) + 4); got != want {
		t.Fatalf("chunk1 live bytes=%d want %d", got, want)
	}
	if got, want := liveByChunk[valueLogChunkKey{fileID: ptrs[1].FileID, chunkOffset: chunk2}], (int64(recordLen2) + 4); got != want {
		t.Fatalf("chunk2 live bytes=%d want %d", got, want)
	}
}

func TestEstimateValueLogLiveBytesByChunk_DedupsGroupedPointers(t *testing.T) {
	dir := t.TempDir()

	db, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer closeNoErr(t, db)

	ptrs := appendPointersInNewSegment(t, dir, 0, 1, 260_100, 2, func(i int) []byte {
		return bytes.Repeat([]byte("x"), 256)
	})
	ptrs2 := appendPointersInNewSegment(t, dir, 0, 2, 260_101, 1, func(i int) []byte {
		return bytes.Repeat([]byte("y"), 256)
	})

	base := ptrs[0]
	recordLenHint := page.ValuePtrRecordLength(base)
	b := db.NewBatch().(*Batch)
	for i := 0; i < 3; i++ {
		ptr := base
		ptr.Length = page.ValuePtrMarkGrouped(recordLenHint, uint8(i))
		if err := b.SetPointer([]byte{byte('k'), byte('0' + i)}, ptr); err != nil {
			t.Fatalf("set grouped key %d: %v", i, err)
		}
	}
	if err := b.SetPointer([]byte("k_active"), ptrs2[0]); err != nil {
		t.Fatalf("set k_active: %v", err)
	}
	if err := b.Write(); err != nil {
		t.Fatalf("seed write: %v", err)
	}
	closeNoErr(t, b)

	chunkBytes := int64(1 << 20)
	liveByChunk, err := db.estimateValueLogLiveBytesByChunk(context.Background(), chunkBytes)
	if err != nil {
		t.Fatalf("estimateValueLogLiveBytesByChunk: %v", err)
	}
	recordLen, err := db.valueLogRecordLengthForRewrite(base)
	if err != nil {
		t.Fatalf("record length: %v", err)
	}
	chunkOffset, err := valueLogChunkOffsetForPtr(base, chunkBytes)
	if err != nil {
		t.Fatalf("chunk offset: %v", err)
	}
	if got, want := liveByChunk[valueLogChunkKey{fileID: base.FileID, chunkOffset: chunkOffset}], (int64(recordLen) + 4); got != want {
		t.Fatalf("grouped chunk live bytes=%d want %d", got, want)
	}
}

func TestValueLogRewriteChunkPlan_SelectsStaleChunk(t *testing.T) {
	dir := t.TempDir()

	db, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer closeNoErr(t, db)

	ptrs1 := appendPointersInNewSegment(t, dir, 0, 1, 260_200, 2, func(i int) []byte {
		return bytes.Repeat([]byte{byte('a' + i)}, 256)
	})
	ptrs2 := appendPointersInNewSegment(t, dir, 0, 2, 260_201, 1, func(i int) []byte {
		return bytes.Repeat([]byte("z"), 256)
	})

	b := db.NewBatch().(*Batch)
	if err := b.SetPointer([]byte("k1"), ptrs1[0]); err != nil {
		t.Fatalf("set k1: %v", err)
	}
	if err := b.SetPointer([]byte("k2"), ptrs2[0]); err != nil {
		t.Fatalf("set k2: %v", err)
	}
	if err := b.Write(); err != nil {
		t.Fatalf("seed write: %v", err)
	}
	closeNoErr(t, b)

	plan, err := db.ValueLogRewriteChunkPlan(context.Background(), ValueLogRewriteOnlineOptions{
		MaxSourceSegments:    1,
		MaxSourceBytes:       4 << 20,
		MinSegmentStaleRatio: 0.30,
		MinSegmentStaleBytes: 1,
	}, 1<<20)
	if err != nil {
		t.Fatalf("ValueLogRewriteChunkPlan: %v", err)
	}
	if len(plan.SourceChunks) != 1 {
		t.Fatalf("selected chunks=%d want 1 (%v)", len(plan.SourceChunks), plan.SourceChunks)
	}
	if got, want := plan.SourceChunks[0].FileID, ptrs1[0].FileID; got != want {
		t.Fatalf("selected chunk file=%d want %d", got, want)
	}
	if plan.SourceChunks[0].BytesStale <= 0 {
		t.Fatalf("selected chunk stale bytes=%d want >0", plan.SourceChunks[0].BytesStale)
	}
	if plan.SourceChunks[0].BytesLive <= 0 {
		t.Fatalf("selected chunk live bytes=%d want >0", plan.SourceChunks[0].BytesLive)
	}
}

func TestSelectRewriteSourceChunksWithStats_PrefersHighStaleChunk(t *testing.T) {
	dir := t.TempDir()
	path1 := filepath.Join(dir, "value-l0-000001.log")
	path2 := filepath.Join(dir, "value-l0-000002.log")
	if err := os.WriteFile(path1, bytes.Repeat([]byte("a"), 128), 0o600); err != nil {
		t.Fatalf("write path1: %v", err)
	}
	if err := os.WriteFile(path2, bytes.Repeat([]byte("b"), 128), 0o600); err != nil {
		t.Fatalf("write path2: %v", err)
	}

	files := map[uint32]*valuelog.File{
		1: {Path: path1},
		2: {Path: path2},
	}
	liveByChunk := map[valueLogChunkKey]int64{
		{fileID: 1, chunkOffset: 0}:  8,
		{fileID: 1, chunkOffset: 64}: 48,
		{fileID: 2, chunkOffset: 0}:  32,
		{fileID: 2, chunkOffset: 64}: 56,
	}

	selected, _ := selectRewriteSourceChunksWithStats(ValueLogRewriteOnlineOptions{
		MaxSourceSegments:    2,
		MaxSourceBytes:       80,
		MinSegmentStaleBytes: 1,
	}, files, map[uint32]struct{}{}, liveByChunk, 64)
	if len(selected) != 2 {
		t.Fatalf("selected chunks=%d want 2 (%v)", len(selected), selected)
	}
	if got, want := selected[0].FileID, uint32(1); got != want {
		t.Fatalf("first chunk file=%d want %d", got, want)
	}
	if got, want := selected[0].ChunkOffset, int64(0); got != want {
		t.Fatalf("first chunk offset=%d want %d", got, want)
	}
	if got, want := selected[1].FileID, uint32(2); got != want {
		t.Fatalf("second chunk file=%d want %d", got, want)
	}
	if got, want := selected[1].ChunkOffset, int64(0); got != want {
		t.Fatalf("second chunk offset=%d want %d", got, want)
	}
}

func TestSelectRewriteSourceChunksWithStats_HonorsStaleBytesCapRatio(t *testing.T) {
	const (
		chunkBytes = 16 << 20
		tailSize   = 4 << 20
		tailStale  = 2 << 20
		minStale   = 8 << 20
		capRatio   = 0.30
	)
	dir := t.TempDir()
	path := filepath.Join(dir, "value-000001.log")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Truncate(tailSize); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	files := map[uint32]*valuelog.File{1: {Path: path}}
	opts := ValueLogRewriteOnlineOptions{
		MinSegmentStaleRatio:         0.20,
		MinSegmentStaleBytes:         minStale,
		MinSegmentStaleBytesCapRatio: capRatio,
	}
	if !valueLogFilesCanMeetChunkThreshold(opts, files, []uint32{1}, map[uint32]struct{}{}, map[uint32]int64{1: tailSize - tailStale}, chunkBytes) {
		t.Fatal("expected chunk precheck to accept 4 MiB tail chunk with 2 MiB stale")
	}
	selected, _ := selectRewriteSourceChunksWithStats(opts, files, map[uint32]struct{}{}, map[valueLogChunkKey]int64{
		{fileID: 1, chunkOffset: 0}: tailSize - tailStale,
	}, chunkBytes)
	if len(selected) != 1 || selected[0].FileID != 1 || selected[0].ChunkOffset != 0 {
		t.Fatalf("selected=%v, want 1 capped tail chunk (file=1 offset=0)", selected)
	}
}

func TestValueLogRewriteOnline_SourceChunks_RestrictsPointerRewriteSet(t *testing.T) {
	dir := t.TempDir()

	db, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer closeNoErr(t, db)

	ptrs := appendPointersInNewSegment(t, dir, 0, 1, 260_300, 2, func(i int) []byte {
		return bytes.Repeat([]byte{byte('a' + i)}, 1500)
	})

	b := db.NewBatch().(*Batch)
	if err := b.SetPointer([]byte("k1"), ptrs[0]); err != nil {
		t.Fatalf("set k1: %v", err)
	}
	if err := b.SetPointer([]byte("k2"), ptrs[1]); err != nil {
		t.Fatalf("set k2: %v", err)
	}
	if err := b.Write(); err != nil {
		t.Fatalf("seed write: %v", err)
	}
	closeNoErr(t, b)

	chunkBytes := int64(1024)
	chunk1, err := valueLogChunkOffsetForPtr(ptrs[0], chunkBytes)
	if err != nil {
		t.Fatalf("chunk offset 1: %v", err)
	}
	chunk2, err := valueLogChunkOffsetForPtr(ptrs[1], chunkBytes)
	if err != nil {
		t.Fatalf("chunk offset 2: %v", err)
	}
	if chunk1 == chunk2 {
		t.Fatalf("expected separate chunk offsets, got %d and %d", chunk1, chunk2)
	}

	stats, err := db.ValueLogRewriteOnline(context.Background(), ValueLogRewriteOnlineOptions{
		SourceChunks: []ValueLogRewritePlanChunk{{
			FileID:      ptrs[0].FileID,
			ChunkOffset: chunk1,
			BytesTotal:  chunkBytes,
		}},
		SourceChunkBytes: chunkBytes,
		BatchSize:        8,
	})
	if err != nil {
		t.Fatalf("ValueLogRewriteOnline: %v", err)
	}
	if stats.SourceChunksRequested != 1 {
		t.Fatalf("source chunks requested=%d want 1", stats.SourceChunksRequested)
	}
	if stats.RecordsCopied != 1 {
		t.Fatalf("records copied=%d want 1", stats.RecordsCopied)
	}

	ptrK1, flagsK1 := readProjectedPointerByKey(t, db, []byte("k1"))
	ptrK2, flagsK2 := readProjectedPointerByKey(t, db, []byte("k2"))
	if flagsK1&node.FlagPointer == 0 || flagsK2&node.FlagPointer == 0 {
		t.Fatalf("expected pointer flags for rewritten keys: k1=%#x k2=%#x", flagsK1, flagsK2)
	}
	if ptrK1.FileID == ptrs[0].FileID {
		t.Fatalf("expected k1 pointer to move off source segment %d", ptrs[0].FileID)
	}
	if ptrK2.FileID != ptrs[1].FileID {
		t.Fatalf("expected k2 pointer to remain on non-selected chunk in source segment %d, got %d", ptrs[1].FileID, ptrK2.FileID)
	}
}

func openInlineHeavyChunkPlanFixture(tb testing.TB, inlineKeys, pointerKeys int) (*DB, []page.ValuePtr) {
	tb.Helper()
	dir := tb.TempDir()
	db, err := Open(Options{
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
	db.SetLeafPageLog(leafLog)
	tb.Cleanup(func() {
		if err := leafLog.Close(); err != nil {
			tb.Errorf("close leafLog: %v", err)
		}
	})
	tb.Cleanup(func() {
		if err := db.Close(); err != nil {
			tb.Errorf("close db: %v", err)
		}
	})

	ptrs := appendPointersInNewSegment(tb, dir, 0, 1, 261_000, 4, func(i int) []byte {
		return bytes.Repeat([]byte{byte('p' + i)}, 1024)
	})
	inlineVal := bytes.Repeat([]byte("inline-payload-"), 8) // 120 B inline value
	batch := db.NewBatch().(*Batch)
	for i := 0; i < inlineKeys; i++ {
		k := []byte(fmt.Sprintf("trace/%08d/span", i))
		if err := batch.Set(k, inlineVal); err != nil {
			tb.Fatalf("set inline %d: %v", i, err)
		}
		if (i+1)%4096 == 0 {
			if err := batch.Write(); err != nil {
				tb.Fatalf("write batch: %v", err)
			}
			if err := batch.Close(); err != nil {
				tb.Fatalf("close batch: %v", err)
			}
			if i+1 == inlineKeys/2 {
				if err := leafLog.rotateLeaf(); err != nil {
					tb.Fatalf("rotateLeaf: %v", err)
				}
			}
			batch = db.NewBatch().(*Batch)
		}
	}
	for i := 0; i < pointerKeys; i++ {
		k := []byte(fmt.Sprintf("ptr/%06d", i))
		ptr := ptrs[i%len(ptrs)]
		if i < 3 {
			ptr.Length = page.ValuePtrMarkGrouped(page.ValuePtrRecordLength(ptrs[0]), uint8(i))
			ptr.Offset = ptrs[0].Offset
			ptr.FileID = ptrs[0].FileID
		}
		if err := batch.SetPointer(k, ptr); err != nil {
			tb.Fatalf("set pointer %d: %v", i, err)
		}
	}
	if err := batch.Write(); err != nil {
		tb.Fatalf("write final batch: %v", err)
	}
	if err := batch.Close(); err != nil {
		tb.Fatalf("close final batch: %v", err)
	}
	if err := leafLog.Flush(); err != nil {
		tb.Fatalf("flush leafLog: %v", err)
	}
	if err := db.RefreshValueLogSet(); err != nil {
		tb.Fatalf("refresh value log set: %v", err)
	}
	return db, ptrs
}

func TestEstimateValueLogLiveAndCopyBytesByChunk_DirectWalkMatchesIterator(t *testing.T) {
	db, _ := openInlineHeavyChunkPlanFixture(t, 4096, 16)
	ctx := context.Background()
	chunkBytes := int64(1024)

	snap := db.AcquireSnapshot()
	if snap == nil || snap.state == nil || snap.idx == nil {
		t.Fatal("missing snapshot")
	}
	wantLive := make(map[valueLogChunkKey]int64)
	wantCopy := make(map[uint32]int64)
	var seen map[groupedRecordKey]struct{}
	roots, err := maintenanceRootsForSnapshotWithContext(ctx, snap)
	if err != nil {
		snap.Close()
		t.Fatalf("roots: %v", err)
	}
	for _, root := range dedupeMaintenanceRootsByRootID(roots) {
		it := tree.New(snap.idx.pager, &snap.reader, root.rootID).
			IteratorWithOptions(nil, nil, tree.IteratorOptions{Mode: tree.IteratorModePointerProjection})
		if err := db.collectValueLogLiveBytesByChunkWithCopy(ctx, it, wantLive, wantCopy, &seen, snap.state.ValueLogSet, chunkBytes); err != nil {
			_ = it.Close()
			snap.Close()
			t.Fatalf("iterator reference: %v", err)
		}
		_ = it.Close()
	}
	snap.Close()

	gotLive, gotCopy, err := db.estimateValueLogLiveAndCopyBytesByChunk(ctx, chunkBytes)
	if err != nil {
		t.Fatalf("estimateValueLogLiveAndCopyBytesByChunk: %v", err)
	}
	if !reflect.DeepEqual(gotLive, wantLive) {
		t.Fatalf("liveByChunk mismatch: got=%v want=%v", gotLive, wantLive)
	}
	if !reflect.DeepEqual(gotCopy, wantCopy) {
		t.Fatalf("copyByFile mismatch: got=%v want=%v", gotCopy, wantCopy)
	}
}

func TestEstimateValueLogLiveAndCopyBytesByChunk_SaturatedWorkerPoolNoDeadlock(t *testing.T) {
	db, _ := openInlineHeavyChunkPlanFixture(t, 2048, 8)
	ctx := context.Background()
	chunkBytes := int64(1024)

	wantLive, wantCopy, err := db.estimateValueLogLiveAndCopyBytesByChunk(ctx, chunkBytes)
	if err != nil {
		t.Fatalf("uncontended: %v", err)
	}

	held := acquireReachabilityExtraWorkers(cap(reachabilityExtraWorkerTokens))
	defer releaseReachabilityExtraWorkers(held)

	gotLive, gotCopy, err := db.estimateValueLogLiveAndCopyBytesByChunk(ctx, chunkBytes)
	if err != nil {
		t.Fatalf("saturated: %v", err)
	}
	if !reflect.DeepEqual(gotLive, wantLive) || !reflect.DeepEqual(gotCopy, wantCopy) {
		t.Fatalf("mismatch under saturation: got=(%v,%v) want=(%v,%v)", gotLive, gotCopy, wantLive, wantCopy)
	}
}

func TestValueLogRewriteChunkPlan_RespectsCanceledContext(t *testing.T) {
	db, _ := openInlineHeavyChunkPlanFixture(t, 256, 4)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := db.ValueLogRewriteChunkPlan(ctx, ValueLogRewriteOnlineOptions{
		MinSegmentStaleRatio: 0.1,
		MinSegmentStaleBytes: 1,
	}, 1<<20); err != context.Canceled {
		t.Fatalf("err=%v want context.Canceled", err)
	}
}

func TestValueLogRewriteChunkPlan_LedgerFastPathSkipsDirectWalk(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{
		Dir:                        dir,
		Durability:                 DurabilityWALOffRelaxed,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
		LeafPrefixCompression:      true,
		IndexColumnarLeaves:        true,
		IndexPackedValuePtr:        true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	leafLog := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
	leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
	db.SetLeafPageLog(leafLog)
	t.Cleanup(func() {
		if err := leafLog.Close(); err != nil {
			t.Errorf("close leafLog: %v", err)
		}
	})
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("close db: %v", err)
		}
	})

	ptrs1 := appendPointersInNewSegment(t, dir, 0, 1, 262_000, 1, func(i int) []byte {
		return bytes.Repeat([]byte("a"), 256)
	})
	ptrs2 := appendPointersInNewSegment(t, dir, 0, 2, 262_001, 1, func(i int) []byte {
		return bytes.Repeat([]byte("b"), 256)
	})
	seg1ID := ptrs1[0].FileID
	seg2ID := ptrs2[0].FileID

	b := db.NewBatch().(*Batch)
	if err := b.SetPointer([]byte("k1"), ptrs1[0]); err != nil {
		t.Fatalf("set k1: %v", err)
	}
	if err := b.SetPointer([]byte("k2"), ptrs2[0]); err != nil {
		t.Fatalf("set k2: %v", err)
	}
	if err := b.Write(); err != nil {
		t.Fatalf("write batch: %v", err)
	}
	closeNoErr(t, b)
	if err := leafLog.Flush(); err != nil {
		t.Fatalf("flush leafLog: %v", err)
	}
	if err := db.RefreshValueLogSet(); err != nil {
		t.Fatalf("refresh value log set: %v", err)
	}

	set := db.valueLogManager.CurrentSetNoRefresh()
	if set == nil {
		t.Fatal("missing value log set")
	}
	size1 := fileSize(set.Files[seg1ID])
	size2 := fileSize(set.Files[seg2ID])
	_ = db.valueLogManager.Release(set)
	if size1 <= 100 || size2 <= 0 {
		t.Fatalf("unexpected segment sizes: seg1=%d seg2=%d", size1, size2)
	}

	snap := db.AcquireSnapshot()
	basis, ok := captureValueLogSegmentLedgerBasis(snap)
	_ = snap.Close()
	if !ok {
		t.Fatal("captureValueLogSegmentLedgerBasis failed")
	}
	ledger := db.valueLogSegmentLedger()
	if ledger == nil {
		t.Fatal("expected non-nil valueLogSegmentLedger")
	}

	var directCalls atomic.Int64
	hook := func(got *DB) {
		if got == db {
			directCalls.Add(1)
		}
	}
	testCollectValueLogLiveBytesByChunkDirectHook.Store(&hook)
	t.Cleanup(func() { testCollectValueLogLiveBytesByChunkDirectHook.Store(nil) })

	opts := ValueLogRewriteOnlineOptions{
		MinSegmentStaleBytes: 64,
	}
	ctx := context.Background()
	chunkBytes := int64(1 << 20)

	// Refs-only ledger (liveBytesValid=false) must fall through to direct walk.
	ledger.seed(basis, map[uint32]valueLogSegmentTotals{
		seg1ID: {liveRefs: 1, liveBytes: size1 - 10, liveRecords: 1},
		seg2ID: {liveRefs: 1, liveBytes: size2, liveRecords: 1},
	}, false)
	directCalls.Store(0)
	if _, err := db.ValueLogRewriteChunkPlan(ctx, opts, chunkBytes); err != nil {
		t.Fatalf("refs-only ValueLogRewriteChunkPlan: %v", err)
	}
	if got := directCalls.Load(); got != 1 {
		t.Fatalf("refs-only ledger direct walk calls=%d want 1", got)
	}

	// Valid ledger where no non-active file can meet the chunk threshold skips
	// the direct outer-leaf walk and populates file-level totals directly.
	ledger.seed(basis, map[uint32]valueLogSegmentTotals{
		seg1ID: {liveRefs: 1, liveBytes: size1 - 10, liveRecords: 1},
		seg2ID: {liveRefs: 1, liveBytes: size2, liveRecords: 1},
	}, true)
	directCalls.Store(0)
	plan, err := db.ValueLogRewriteChunkPlan(ctx, opts, chunkBytes)
	if err != nil {
		t.Fatalf("ledger fast-path ValueLogRewriteChunkPlan: %v", err)
	}
	if got := directCalls.Load(); got != 0 {
		t.Fatalf("ledger fast-path direct walk calls=%d want 0", got)
	}
	if plan.ChunksSelected != 0 {
		t.Fatalf("ledger fast-path ChunksSelected=%d want 0", plan.ChunksSelected)
	}
	if plan.BytesTotal != size1+size2 || plan.BytesLive != (size1-10)+size2 || plan.BytesStale != 10 {
		t.Fatalf("ledger fast-path totals=(total=%d live=%d stale=%d) want (%d %d %d)",
			plan.BytesTotal, plan.BytesLive, plan.BytesStale, size1+size2, (size1-10)+size2, 10)
	}

	// Explicit SourceFileIDs must bypass the ledger fast path.
	directCalls.Store(0)
	explicitFileOpts := opts
	explicitFileOpts.SourceFileIDs = []uint32{seg1ID}
	if _, err := db.ValueLogRewriteChunkPlan(ctx, explicitFileOpts, chunkBytes); err != nil {
		t.Fatalf("explicit SourceFileIDs ValueLogRewriteChunkPlan: %v", err)
	}
	if got := directCalls.Load(); got != 1 {
		t.Fatalf("explicit SourceFileIDs direct walk calls=%d want 1", got)
	}

	// Explicit SourceChunks must bypass the ledger fast path.
	directCalls.Store(0)
	explicitChunkOpts := opts
	explicitChunkOpts.SourceChunks = []ValueLogRewritePlanChunk{{FileID: seg1ID, ChunkOffset: 0}}
	if _, err := db.ValueLogRewriteChunkPlan(ctx, explicitChunkOpts, chunkBytes); err != nil {
		t.Fatalf("explicit SourceChunks ValueLogRewriteChunkPlan: %v", err)
	}
	if got := directCalls.Load(); got != 1 {
		t.Fatalf("explicit SourceChunks direct walk calls=%d want 1", got)
	}

	// Valid ledger where an eligible single-chunk file (size <= chunkBytes) meets
	// the chunk threshold resolves the chunk directly from the ledger with zero
	// outer-leaf walks.
	ledger.seed(basis, map[uint32]valueLogSegmentTotals{
		seg1ID: {liveRefs: 1, liveBytes: size1 - 100, liveRecords: 1},
		seg2ID: {liveRefs: 1, liveBytes: size2, liveRecords: 1},
	}, true)
	directCalls.Store(0)
	singleChunkPlan, err := db.ValueLogRewriteChunkPlan(ctx, opts, chunkBytes)
	if err != nil {
		t.Fatalf("eligible single-chunk ValueLogRewriteChunkPlan: %v", err)
	}
	if got := directCalls.Load(); got != 0 {
		t.Fatalf("eligible single-chunk direct walk calls=%d want 0", got)
	}
	if singleChunkPlan.ChunksSelected != 1 || len(singleChunkPlan.SourceChunks) != 1 {
		t.Fatalf("eligible single-chunk selected=%d/%d want 1", singleChunkPlan.ChunksSelected, len(singleChunkPlan.SourceChunks))
	}
	if got := singleChunkPlan.SourceChunks[0]; got.FileID != seg1ID || got.ChunkOffset != 0 || got.BytesTotal != size1 || got.BytesLive != size1-100 || got.BytesStale != 100 {
		t.Fatalf("eligible single-chunk=%+v want file=%d off=0 total=%d live=%d stale=100", got, seg1ID, size1, size1-100)
	}

	// Age-blocked files (age < MinSegmentAge) are accounted directly from the
	// ledger without falling back to a direct outer-leaf walk.
	directCalls.Store(0)
	ageBlockedOpts := opts
	ageBlockedOpts.MinSegmentAge = time.Hour
	agePlan, err := db.ValueLogRewriteChunkPlan(ctx, ageBlockedOpts, chunkBytes)
	if err != nil {
		t.Fatalf("age-blocked ValueLogRewriteChunkPlan: %v", err)
	}
	if got := directCalls.Load(); got != 0 {
		t.Fatalf("age-blocked direct walk calls=%d want 0", got)
	}
	if agePlan.ChunksSelected != 0 || agePlan.AgeBlockedChunks != 1 || agePlan.AgeBlockedBytesTotal != size1 || agePlan.AgeBlockedBytesLive != size1-100 || agePlan.AgeBlockedBytesStale != 100 || agePlan.AgeBlockedMinRemainingAge <= 0 {
		t.Fatalf("unexpected age-blocked plan: %+v", agePlan)
	}

	// Valid ledger where a mature multi-chunk file (size > chunkBytes) could meet
	// the chunk threshold runs a targeted direct walk for that file.
	multiChunkBytes := size1 / 2
	if multiChunkBytes < 64 {
		multiChunkBytes = 64
	}
	if size1 <= multiChunkBytes {
		t.Fatalf("expected seg1 size %d > multiChunkBytes %d", size1, multiChunkBytes)
	}
	directCalls.Store(0)
	if _, err := db.ValueLogRewriteChunkPlan(ctx, opts, multiChunkBytes); err != nil {
		t.Fatalf("eligible multi-chunk ValueLogRewriteChunkPlan: %v", err)
	}
	if got := directCalls.Load(); got != 1 {
		t.Fatalf("eligible multi-chunk direct walk calls=%d want 1", got)
	}
}

func TestValueLogRewriteChunkPlan_LedgerTargetedMultiChunkMatchesFullScan(t *testing.T) {
	db, leafLog, dir := openLeafGenerationPackTestDB(t)

	// seg1: multi-chunk (> 8 KiB) with 24 records; only half will stay live.
	ptrs1 := appendPointersInNewSegment(t, dir, 0, 1, 263_000, 24, func(i int) []byte {
		return bytes.Repeat([]byte{byte('a' + (i % 26))}, 1024)
	})
	// seg2: single-chunk (<= 8 KiB) with 4 records; half will stay live.
	ptrs2 := appendPointersInNewSegment(t, dir, 0, 2, 263_100, 4, func(i int) []byte {
		return bytes.Repeat([]byte{byte('A' + (i % 26))}, 512)
	})
	// seg3: active (highest seq) segment.
	ptrs3 := appendPointersInNewSegment(t, dir, 0, 3, 263_200, 2, func(i int) []byte {
		return bytes.Repeat([]byte("z"), 512)
	})

	b := db.NewBatch().(*Batch)
	for i := 0; i < len(ptrs1); i += 2 {
		if err := b.SetPointer([]byte(fmt.Sprintf("m-%04d", i)), ptrs1[i]); err != nil {
			t.Fatalf("set m-%d: %v", i, err)
		}
	}
	for i := 0; i < len(ptrs2); i += 2 {
		if err := b.SetPointer([]byte(fmt.Sprintf("s-%04d", i)), ptrs2[i]); err != nil {
			t.Fatalf("set s-%d: %v", i, err)
		}
	}
	for i := 0; i < len(ptrs3); i++ {
		if err := b.SetPointer([]byte(fmt.Sprintf("a-%04d", i)), ptrs3[i]); err != nil {
			t.Fatalf("set a-%d: %v", i, err)
		}
	}
	if err := b.Write(); err != nil {
		t.Fatalf("write batch: %v", err)
	}
	closeNoErr(t, b)
	if err := leafLog.Flush(); err != nil {
		t.Fatalf("flush leafLog: %v", err)
	}
	if err := db.RefreshValueLogSet(); err != nil {
		t.Fatalf("refresh value log set: %v", err)
	}

	ctx := context.Background()
	opts := ValueLogRewriteOnlineOptions{
		MinSegmentStaleRatio: 0.10,
		MinSegmentStaleBytes: 64,
	}
	const chunkBytes = int64(8 << 10)

	// Cold ledger: full scan baseline.
	if ledger := db.valueLogSegmentLedger(); ledger != nil {
		ledger.invalidate()
	}
	coldPlan, err := db.ValueLogRewriteChunkPlan(ctx, opts, chunkBytes)
	if err != nil {
		t.Fatalf("cold ValueLogRewriteChunkPlan: %v", err)
	}
	if coldPlan.ChunksSelected < 2 {
		t.Fatalf("expected both multi-chunk and single-chunk selections, got %+v", coldPlan)
	}

	// Warm ledger via CompactStoragePlan, then re-run chunk plan and verify
	// exact chunk selection parity between ledger+targeted scan and cold full scan.
	if _, err := db.CompactStoragePlan(ctx, CompactStorageOptions{}); err != nil {
		t.Fatalf("CompactStoragePlan: %v", err)
	}
	warmPlan, err := db.ValueLogRewriteChunkPlan(ctx, opts, chunkBytes)
	if err != nil {
		t.Fatalf("warm ValueLogRewriteChunkPlan: %v", err)
	}
	if !reflect.DeepEqual(warmPlan.SourceChunks, coldPlan.SourceChunks) {
		t.Fatalf("warm SourceChunks=%+v != cold SourceChunks=%+v", warmPlan.SourceChunks, coldPlan.SourceChunks)
	}
	if warmPlan.ChunksSelected != coldPlan.ChunksSelected ||
		warmPlan.SelectedBytesTotal != coldPlan.SelectedBytesTotal ||
		warmPlan.SelectedBytesLive != coldPlan.SelectedBytesLive ||
		warmPlan.SelectedBytesStale != coldPlan.SelectedBytesStale ||
		warmPlan.BytesLive != coldPlan.BytesLive ||
		warmPlan.BytesStale != coldPlan.BytesStale {
		t.Fatalf("warm plan=%+v != cold=%+v", warmPlan, coldPlan)
	}

	// Verify exact parity for age-blocked multi-chunk + single-chunk totals too.
	ageOpts := opts
	ageOpts.MinSegmentAge = time.Hour
	warmAgePlan, err := db.ValueLogRewriteChunkPlan(ctx, ageOpts, chunkBytes)
	if err != nil {
		t.Fatalf("warm age-blocked ValueLogRewriteChunkPlan: %v", err)
	}
	if ledger := db.valueLogSegmentLedger(); ledger != nil {
		ledger.invalidate()
	}
	coldAgePlan, err := db.ValueLogRewriteChunkPlan(ctx, ageOpts, chunkBytes)
	if err != nil {
		t.Fatalf("cold age-blocked ValueLogRewriteChunkPlan: %v", err)
	}
	if warmAgePlan.AgeBlockedChunks != coldAgePlan.AgeBlockedChunks ||
		warmAgePlan.AgeBlockedBytesTotal != coldAgePlan.AgeBlockedBytesTotal ||
		warmAgePlan.AgeBlockedBytesLive != coldAgePlan.AgeBlockedBytesLive ||
		warmAgePlan.AgeBlockedBytesStale != coldAgePlan.AgeBlockedBytesStale ||
		warmAgePlan.BytesLive != coldAgePlan.BytesLive ||
		warmAgePlan.BytesStale != coldAgePlan.BytesStale {
		t.Fatalf("warm age plan=%+v != cold age plan=%+v", warmAgePlan, coldAgePlan)
	}
}

func TestValueLogChunkSizeCanMeetThreshold(t *testing.T) {
	tests := []struct {
		name      string
		chunkSize int64
		fileStale int64
		minRatio  float64
		minBytes  int64
		capRatio  float64
		want      bool
	}{
		{name: "below_min_bytes", chunkSize: 16 << 20, fileStale: (8 << 20) - 1, minRatio: 0.30, minBytes: 8 << 20, want: false},
		{name: "meets_min_bytes_and_ratio", chunkSize: 16 << 20, fileStale: 8 << 20, minRatio: 0.30, minBytes: 8 << 20, want: true},
		{name: "below_ratio", chunkSize: 16 << 20, fileStale: 4 << 20, minRatio: 0.30, minBytes: 1, want: false},
		{name: "cap_ratio_admits_tail_chunk", chunkSize: 4 << 20, fileStale: 2 << 20, minRatio: 0.30, minBytes: 8 << 20, capRatio: 0.30, want: true},
		{name: "tail_chunk_no_cap_rejects", chunkSize: 4 << 20, fileStale: 2 << 20, minRatio: 0.30, minBytes: 8 << 20, capRatio: 0, want: false},
		{name: "all_stale_caps_to_chunk_minus_one", chunkSize: 100, fileStale: 100, minRatio: 0, minBytes: 100, want: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := valueLogChunkSizeCanMeetThreshold(tc.chunkSize, tc.fileStale, tc.minRatio, tc.minBytes, tc.capRatio); got != tc.want {
				t.Fatalf("got=%v want=%v", got, tc.want)
			}
		})
	}
}

func BenchmarkValueLogRewriteChunkPlan_InlineHeavy(b *testing.B) {
	db, _ := openInlineHeavyChunkPlanFixture(b, 40000, 64)
	opts := ValueLogRewriteOnlineOptions{
		MinSegmentStaleRatio: 0.2,
		MinSegmentStaleBytes: 1,
	}
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := db.ValueLogRewriteChunkPlan(ctx, opts, 1<<20); err != nil {
			b.Fatal(err)
		}
	}
}

func TestValueLogRewriteChunkPlan_MultiChunkGroupedAndCachedZeroWalk(t *testing.T) {
	db, leafLog, dir := openLeafGenerationPackTestDB(t)

	// seg1: multi-chunk (> 4 KiB) ungrouped records; half stay live.
	ptrs1 := appendPointersInNewSegment(t, dir, 0, 1, 273_000, 16, func(i int) []byte {
		return bytes.Repeat([]byte{byte('a' + (i % 26))}, 1024)
	})
	// seg2: multi-chunk (> 4 KiB) grouped frames; half stay live.
	ptrs2 := appendGroupedPointersInNewSegment(t, dir, 0, 2, 273_100, 16, func(i int) []byte {
		return bytes.Repeat([]byte{byte('A' + (i % 26))}, 1024)
	})
	// seg3: active (highest seq) segment.
	ptrs3 := appendPointersInNewSegment(t, dir, 0, 3, 273_200, 4, func(i int) []byte {
		return bytes.Repeat([]byte("z"), 512)
	})

	b := db.NewBatch().(*Batch)
	for i := 0; i < len(ptrs1); i += 2 {
		if err := b.SetPointer([]byte(fmt.Sprintf("u-%04d", i)), ptrs1[i]); err != nil {
			t.Fatalf("set u-%d: %v", i, err)
		}
	}
	for i := 0; i < len(ptrs2); i += 4 {
		if err := b.SetPointer([]byte(fmt.Sprintf("g-%04d", i)), ptrs2[i]); err != nil {
			t.Fatalf("set g-%d: %v", i, err)
		}
		if i+1 < len(ptrs2) {
			if err := b.SetPointer([]byte(fmt.Sprintf("g-%04d", i+1)), ptrs2[i+1]); err != nil {
				t.Fatalf("set g-%d: %v", i+1, err)
			}
		}
	}
	if err := b.SetPointer([]byte("a-0000"), ptrs3[0]); err != nil {
		t.Fatalf("set a-0: %v", err)
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("WriteSync: %v", err)
	}
	closeNoErr(t, b)
	if err := leafLog.Flush(); err != nil {
		t.Fatalf("leafLog.Flush: %v", err)
	}
	if err := db.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	ctx := context.Background()
	opts := ValueLogRewriteOnlineOptions{
		MinSegmentStaleRatio: 0.10,
		MinSegmentStaleBytes: 64,
	}
	const chunkBytes = int64(4 << 10)

	// Cold baseline.
	if l := db.existingValueLogSegmentLedger(); l != nil {
		l.invalidate()
	}
	coldPlan, err := db.ValueLogRewriteChunkPlan(ctx, opts, chunkBytes)
	if err != nil {
		t.Fatalf("cold ValueLogRewriteChunkPlan: %v", err)
	}

	// Seed ledger (including groupedFramesValid=true) via CompactStoragePlan.
	if _, err := db.CompactStoragePlan(ctx, CompactStorageOptions{}); err != nil {
		t.Fatalf("CompactStoragePlan: %v", err)
	}

	var directCalls atomic.Int64
	hook := func(*DB) { directCalls.Add(1) }
	prev := testCollectValueLogLiveBytesByChunkDirectHook.Swap(&hook)
	t.Cleanup(func() { testCollectValueLogLiveBytesByChunkDirectHook.Store(prev) })

	// 1st warm call (Path 1: groupedFramesValid=true): BOTH seg1 and seg2 are
	// grouped segments (k=1 and k=2) and resolve directly in RAM with 0 direct
	// outer-leaf walks!
	directCalls.Store(0)
	warmPlan1, err := db.ValueLogRewriteChunkPlan(ctx, opts, chunkBytes)
	if err != nil {
		t.Fatalf("warm1 ValueLogRewriteChunkPlan: %v", err)
	}
	if got := directCalls.Load(); got != 0 {
		t.Fatalf("warm1 (groupedFrames path) direct calls=%d want 0", got)
	}
	if !reflect.DeepEqual(warmPlan1.SourceChunks, coldPlan.SourceChunks) ||
		warmPlan1.BytesLive != coldPlan.BytesLive ||
		warmPlan1.BytesStale != coldPlan.BytesStale {
		t.Fatalf("warm1 mismatch: got=%+v want=%+v", warmPlan1, coldPlan)
	}

	// Delete a grouped key in seg2 -> Path 1 STILL resolves with 0 walks!
	bDelGrouped := db.NewBatch().(*Batch)
	if err := bDelGrouped.Delete([]byte("g-0000")); err != nil {
		t.Fatalf("delete g-0000: %v", err)
	}
	if err := bDelGrouped.WriteSync(); err != nil {
		t.Fatalf("WriteSync delete g-0000: %v", err)
	}
	closeNoErr(t, bDelGrouped)
	if err := leafLog.Flush(); err != nil {
		t.Fatalf("leafLog.Flush delete g-0000: %v", err)
	}

	directCalls.Store(0)
	warmPlanAfterGroupedDel, err := db.ValueLogRewriteChunkPlan(ctx, opts, chunkBytes)
	if err != nil {
		t.Fatalf("warmAfterGroupedDel ValueLogRewriteChunkPlan: %v", err)
	}
	if got := directCalls.Load(); got != 0 {
		t.Fatalf("warmAfterGroupedDel direct calls=%d want 0", got)
	}

	// Now simulate post-reopen / ungrouped state (liveBytesValid=true,
	// groupedFramesValid=false) to exercise Path 2 (per-file chunkCache).
	l := db.existingValueLogSegmentLedger()
	l.mu.Lock()
	l.clearGroupedFramesLocked()
	l.clearChunkCacheLocked()
	l.mu.Unlock()

	// 1st Path 2 call scans multi-chunk targets once and populates chunkCache.
	directCalls.Store(0)
	cachedPlan1, err := db.ValueLogRewriteChunkPlan(ctx, opts, chunkBytes)
	if err != nil {
		t.Fatalf("cachedPlan1 ValueLogRewriteChunkPlan: %v", err)
	}
	if got := directCalls.Load(); got != 1 {
		t.Fatalf("cachedPlan1 direct calls=%d want 1", got)
	}
	if !reflect.DeepEqual(cachedPlan1.SourceChunks, warmPlanAfterGroupedDel.SourceChunks) {
		t.Fatalf("cachedPlan1 SourceChunks=%+v != groupedFrames=%+v", cachedPlan1.SourceChunks, warmPlanAfterGroupedDel.SourceChunks)
	}

	// Commit a write to active segment (seg3) — sealed seg1 & seg2 untouched!
	bActive := db.NewBatch().(*Batch)
	if err := bActive.SetPointer([]byte("a-0001"), ptrs3[1]); err != nil {
		t.Fatalf("set a-1: %v", err)
	}
	if err := bActive.WriteSync(); err != nil {
		t.Fatalf("WriteSync active: %v", err)
	}
	closeNoErr(t, bActive)
	if err := leafLog.Flush(); err != nil {
		t.Fatalf("leafLog.Flush active: %v", err)
	}

	// 2nd Path 2 call hits chunkCache for BOTH sealed segments despite active
	// seg3 advancing -> 0 direct outer-leaf walks!
	directCalls.Store(0)
	cachedPlan2, err := db.ValueLogRewriteChunkPlan(ctx, opts, chunkBytes)
	if err != nil {
		t.Fatalf("cachedPlan2 ValueLogRewriteChunkPlan: %v", err)
	}
	if got := directCalls.Load(); got != 0 {
		t.Fatalf("cachedPlan2 direct calls=%d want 0 (chunkCache hit across active commit)", got)
	}
	if !reflect.DeepEqual(cachedPlan2.SourceChunks, cachedPlan1.SourceChunks) {
		t.Fatalf("cachedPlan2 SourceChunks=%+v want=%+v", cachedPlan2.SourceChunks, cachedPlan1.SourceChunks)
	}

	// Mutate sealed seg1 (with groupedFramesValid=false, retiring grouped ptr
	// also invalidates liveBytesValid; re-seed liveBytesValid without groupedFrames
	// to verify chunkCache invalidates when changeCount increments).
	bDelSeg1 := db.NewBatch().(*Batch)
	if err := bDelSeg1.Delete([]byte("u-0000")); err != nil {
		t.Fatalf("delete u-0000: %v", err)
	}
	if err := bDelSeg1.WriteSync(); err != nil {
		t.Fatalf("WriteSync delete u-0000: %v", err)
	}
	closeNoErr(t, bDelSeg1)
	if err := leafLog.Flush(); err != nil {
		t.Fatalf("leafLog.Flush delete u-0000: %v", err)
	}

	directCalls.Store(0)
	warmPlan4, err := db.ValueLogRewriteChunkPlan(ctx, opts, chunkBytes)
	if err != nil {
		t.Fatalf("warm4 ValueLogRewriteChunkPlan: %v", err)
	}
	if got := directCalls.Load(); got != 1 {
		t.Fatalf("warm4 direct calls=%d want 1 after seg1 mutation", got)
	}

	l.invalidate()
	coldPlan4, err := db.ValueLogRewriteChunkPlan(ctx, opts, chunkBytes)
	if err != nil {
		t.Fatalf("cold4 ValueLogRewriteChunkPlan: %v", err)
	}
	if !reflect.DeepEqual(warmPlan4.SourceChunks, coldPlan4.SourceChunks) ||
		warmPlan4.BytesLive != coldPlan4.BytesLive ||
		warmPlan4.BytesStale != coldPlan4.BytesStale {
		t.Fatalf("warm4 mismatch vs cold4:\nwarm4=%+v\ncold4=%+v", warmPlan4, coldPlan4)
	}
}

func TestValueLogSegmentLedger_ChunkCacheByteBudgetAndVersionSafety(t *testing.T) {
	inc := testLeafGenIncarnation()
	fid1, err := valuelog.EncodeFileID(0, 1)
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}

	// 1) Byte-budget cap: tiny chunkWidth (1 byte) on a 1 MiB file must be
	// skipped without allocating a huge slice, and multi-file retention must
	// stay strictly <= valueLogSegmentLedgerMaxChunkCacheBytes.
	l := newValueLogSegmentLedger()
	basis := valueLogSegmentLedgerBasis{
		commitSeq:        1,
		userRootPageID:   10,
		systemRootPageID: 20,
		incarnation:      inc,
	}
	l.seed(basis, map[uint32]valueLogSegmentTotals{
		fid1: {liveRefs: 1, liveBytes: 128, liveRecords: 1},
	}, true)
	l.mu.RLock()
	epoch := l.seedEpoch
	ver1 := l.totals[fid1].segmentVersion
	l.mu.RUnlock()

	tmpPath := filepath.Join(t.TempDir(), "value-l0-000001.log")
	fObj, err := os.Create(tmpPath)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if err := fObj.Truncate(1 << 20); err != nil {
		_ = fObj.Close()
		t.Fatalf("Truncate 1MiB: %v", err)
	}
	t.Cleanup(func() { _ = fObj.Close() })
	vf := &valuelog.File{ID: fid1, Path: tmpPath, File: fObj}

	l.storeMultiChunkCacheEntries(
		epoch,
		map[uint32]struct{}{fid1: {}},
		map[uint32]uint64{fid1: ver1},
		map[uint32]*valuelog.File{fid1: vf},
		1, // 1-byte chunks -> 1,048,576 chunks > entry cap -> must be skipped!
		map[valueLogChunkKey]int64{{fileID: fid1, chunkOffset: 0}: 128},
	)
	l.mu.RLock()
	if len(l.chunkCache) != 0 || l.chunkCacheBytes != 0 {
		l.mu.RUnlock()
		t.Fatalf("expected oversized 1-byte chunk entry skipped, got len=%d bytes=%d", len(l.chunkCache), l.chunkCacheBytes)
	}
	l.mu.RUnlock()

	// Eviction keeps total retained chunkCacheBytes <= MaxChunkCacheBytes.
	// Use 20 files * 32,000 chunks * 8 bytes = 5.12 MiB (> 4 MiB budget).
	sparsePath := filepath.Join(t.TempDir(), "value-l0-sparse.log")
	sparseFile, err := os.Create(sparsePath)
	if err != nil {
		t.Fatalf("Create sparse: %v", err)
	}
	if err := sparseFile.Truncate(32_000 * 4096); err != nil {
		_ = sparseFile.Close()
		t.Fatalf("Truncate sparse: %v", err)
	}
	t.Cleanup(func() { _ = sparseFile.Close() })
	manyTotals := make(map[uint32]valueLogSegmentTotals, 20)
	manyFiles := make(map[uint32]*valuelog.File, 20)
	manyTargets := make(map[uint32]struct{}, 20)
	for seq := uint32(1); seq <= 20; seq++ {
		fid, err := valuelog.EncodeFileID(0, seq)
		if err != nil {
			t.Fatalf("EncodeFileID(%d): %v", seq, err)
		}
		manyTotals[fid] = valueLogSegmentTotals{liveRefs: 1, liveBytes: 1024, liveRecords: 1}
		f := &valuelog.File{ID: fid, Path: sparsePath, File: sparseFile}
		manyFiles[fid] = f
		manyTargets[fid] = struct{}{}
	}
	l.seed(basis, manyTotals, true)
	l.mu.RLock()
	epoch2 := l.seedEpoch
	vers2 := make(map[uint32]uint64, len(manyTotals))
	for fid, tot := range l.totals {
		vers2[fid] = tot.segmentVersion
	}
	l.mu.RUnlock()
	l.storeMultiChunkCacheEntries(epoch2, manyTargets, vers2, manyFiles, 4096, map[valueLogChunkKey]int64{})
	l.mu.RLock()
	gotBytes := l.chunkCacheBytes
	gotEntries := len(l.chunkCache)
	l.mu.RUnlock()
	if gotBytes <= 0 || gotBytes > valueLogSegmentLedgerMaxChunkCacheBytes {
		t.Fatalf("chunkCacheBytes=%d want (0, %d] (entries=%d)", gotBytes, valueLogSegmentLedgerMaxChunkCacheBytes, gotEntries)
	}
	if gotEntries >= 20 {
		t.Fatalf("expected eviction under 4 MiB byte budget, got all %d entries", gotEntries)
	}

	// 2) Zero-net within-segment pointer replacement (old and new ungrouped
	// pointers have identical size in different chunks of fid1) must evict the
	// cached chunk summary and advance segmentVersion.
	l2 := newValueLogSegmentLedger()
	l2.seed(basis, map[uint32]valueLogSegmentTotals{
		fid1: {liveRefs: 2, liveBytes: 256, liveRecords: 2},
	}, true)
	l2.mu.RLock()
	epZero := l2.seedEpoch
	verBeforeZero := l2.totals[fid1].segmentVersion
	l2.mu.RUnlock()
	l2.storeMultiChunkCacheEntries(
		epZero,
		map[uint32]struct{}{fid1: {}},
		map[uint32]uint64{fid1: verBeforeZero},
		map[uint32]*valuelog.File{fid1: vf},
		4096,
		map[valueLogChunkKey]int64{{fileID: fid1, chunkOffset: 0}: 256},
	)
	l2.mu.RLock()
	if _, cached := l2.chunkCache[fid1]; !cached {
		l2.mu.RUnlock()
		t.Fatal("expected fid1 cached before zero-net replacement")
	}
	l2.mu.RUnlock()

	zeroNet := newValueLogRefDelta()
	zeroNet.addPtr(page.ValuePtr{FileID: fid1, Offset: 16, Length: 124}, -1)
	zeroNet.addPtr(page.ValuePtr{FileID: fid1, Offset: 8192 + 16, Length: 124}, 1)
	l2.mu.Lock()
	l2.applyDeltaLocked(inc.indexID, 10, 20, 11, 20, 2, zeroNet)
	_, stillCached := l2.chunkCache[fid1]
	verAfterZero := l2.totals[fid1].segmentVersion
	l2.mu.Unlock()
	releaseValueLogRefDelta(zeroNet)
	if stillCached {
		t.Fatal("expected zero-net pointer move within fid1 to evict chunkCache")
	}
	if verAfterZero <= verBeforeZero {
		t.Fatalf("expected segmentVersion to advance on zero-net move: before=%d after=%d", verBeforeZero, verAfterZero)
	}

	// 3) Overlapping targeted scan across deleting last reference (liveRefs -> 0)
	// and re-publishing another pointer to the same sealed file: segmentVersion
	// must NOT repeat, so stale scan storeMultiChunkCacheEntries is rejected.
	delLast := newValueLogRefDelta()
	delLast.addPtr(page.ValuePtr{FileID: fid1, Offset: 16, Length: 124}, -1)
	delLast.addPtr(page.ValuePtr{FileID: fid1, Offset: 8192 + 16, Length: 124}, -1)
	l2.mu.Lock()
	l2.applyDeltaLocked(inc.indexID, 11, 20, 12, 20, 3, delLast)
	_, existsAtZero := l2.totals[fid1]
	l2.mu.Unlock()
	releaseValueLogRefDelta(delLast)
	if existsAtZero {
		t.Fatal("expected fid1 deleted from totals at liveRefs==0")
	}

	repub := newValueLogRefDelta()
	repub.addPtr(page.ValuePtr{FileID: fid1, Offset: 16384 + 16, Length: 124}, 1)
	l2.mu.Lock()
	l2.applyDeltaLocked(inc.indexID, 12, 20, 13, 20, 4, repub)
	verAfterRepub := l2.totals[fid1].segmentVersion
	l2.mu.Unlock()
	releaseValueLogRefDelta(repub)
	if verAfterRepub <= verAfterZero {
		t.Fatalf("expected non-repeating monotonic segmentVersion after delete+republish: prev=%d repub=%d", verAfterZero, verAfterRepub)
	}

	// Stale scan captured at verAfterZero (before delete+republish) finishes now.
	l2.storeMultiChunkCacheEntries(
		epZero,
		map[uint32]struct{}{fid1: {}},
		map[uint32]uint64{fid1: verAfterZero},
		map[uint32]*valuelog.File{fid1: vf},
		4096,
		map[valueLogChunkKey]int64{{fileID: fid1, chunkOffset: 0}: 256},
	)
	l2.mu.RLock()
	_, poisoned := l2.chunkCache[fid1]
	l2.mu.RUnlock()
	if poisoned {
		t.Fatal("expected stale overlapping scan from before delete+republish to be rejected")
	}
}
