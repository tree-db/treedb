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

	"treedb.dev/engine/page"
	"treedb.dev/internal/iterator"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
	"treedb.dev/internal/valuelog"
)

func appendW23GroupedPointersInNewSegment(tb testing.TB, dir string, lane, seq uint32, ridBase uint64, frames, recordsPerFrame int, payload []byte) []page.ValuePtr {
	tb.Helper()
	walDir := filepath.Join(dir, "value_vlog")
	if err := os.MkdirAll(walDir, 0o755); err != nil {
		tb.Fatalf("mkdir wal: %v", err)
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
	ptrs := make([]page.ValuePtr, 0, frames*recordsPerFrame)
	rid := ridBase
	recs := make([]valuelog.Record, recordsPerFrame)
	for f := 0; f < frames; f++ {
		for r := 0; r < recordsPerFrame; r++ {
			recs[r] = valuelog.Record{RID: rid, Value: payload}
			rid++
		}
		framePtrs, err := w.AppendFrame(0, nil, recs)
		if err != nil {
			_ = w.Close()
			tb.Fatalf("AppendFrame %d: %v", f, err)
		}
		ptrs = append(ptrs, framePtrs...)
	}
	if err := w.Close(); err != nil {
		tb.Fatalf("close writer: %v", err)
	}
	registerTestValueLogProducer(tb, dir, path, fileID)
	return ptrs
}

func buildW23ReachabilityOuterLeafDB(tb testing.TB, numKeys int, keyPadBytes int, withGroupedFrames bool) (*DB, func()) {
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

	valPayload := bytes.Repeat([]byte("w23-reach-val-"), 10) // 140 B
	var allPtrs []page.ValuePtr
	for seg := uint32(1); seg <= 2; seg++ {
		segPtrs := appendPointersInNewSegment(tb, dir, 0, seg, uint64(seg)*1_000_000, 64, func(i int) []byte {
			return valPayload
		})
		allPtrs = append(allPtrs, segPtrs...)
	}
	if withGroupedFrames {
		for seg := uint32(3); seg <= 4; seg++ {
			segPtrs := appendW23GroupedPointersInNewSegment(tb, dir, 0, seg, uint64(seg)*1_000_000, 8, 8, valPayload)
			allPtrs = append(allPtrs, segPtrs...)
		}
	}
	if err := d.RefreshValueLogSet(); err != nil {
		_ = leafLog.Close()
		_ = d.Close()
		tb.Fatalf("RefreshValueLogSet: %v", err)
	}

	mt, err := memtable.NewWithCapacityMode(0, memtable.ModeHashSorted)
	if err != nil {
		_ = leafLog.Close()
		_ = d.Close()
		tb.Fatalf("new memtable: %v", err)
	}
	var pad []byte
	if keyPadBytes > 0 {
		pad = bytes.Repeat([]byte("p"), keyPadBytes)
	}
	keyBuf := make([]byte, 0, 16+keyPadBytes)
	for i := 0; i < numKeys; i++ {
		keyBuf = keyBuf[:0]
		keyBuf = fmt.Appendf(keyBuf, "k/%08d", i)
		if len(pad) > 0 {
			keyBuf = append(keyBuf, '/')
			keyBuf = append(keyBuf, pad...)
			keyBuf = fmt.Appendf(keyBuf, "%04x", i&0xffff)
		}
		ptr := allPtrs[i%len(allPtrs)]
		mt.SetEntry(keyBuf, nil, ptr, node.FlagPointer)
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
		sysMT.Set([]byte("collections/root/w23_reach/primary"), encodeMaintenanceRootID(rootIDs[0]))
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

func TestW23Reach_MultiWaveParityWithMemo(t *testing.T) {
	// Pad keys so ~65K keys produce ~2,500+ outer leaves, spanning multiple
	// pointer-collecting waves under both 2-worker and 1-worker execution.
	const numKeys = 65_000
	d, cleanup := buildW23ReachabilityOuterLeafDB(t, numKeys, 96, true)
	defer cleanup()

	snap := d.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	defer func() { _ = snap.Close() }()

	ctx := context.Background()
	collectors := maintenanceReachabilityValueLogRefCounts |
		maintenanceReachabilityValueLogLiveBytes |
		maintenanceReachabilityLeafGenerationTotals |
		maintenanceReachabilityLeafFileIDs

	directRes, err := d.maintenanceReachabilityScan(ctx, snap, maintenanceReachabilityScanOptions{
		Collectors:                collectors,
		CollectGroupedFrameCounts: true,
	})
	if err != nil {
		t.Fatalf("streamDirect scan: %v", err)
	}
	if directRes.outerLeafRecords < 1500 {
		t.Fatalf("expected >= 1500 outer leaves to span multiple waves, got %d", directRes.outerLeafRecords)
	}
	if directRes.nestedValuePointers != numKeys {
		t.Fatalf("direct nestedValuePointers=%d want %d", directRes.nestedValuePointers, numKeys)
	}

	memoRes, err := d.maintenanceReachabilityScan(ctx, snap, maintenanceReachabilityScanOptions{
		Collectors:          collectors,
		disableStreamDirect: true,
	})
	if err != nil {
		t.Fatalf("memo scan: %v", err)
	}

	// Also verify contended (single-worker) streamDirect scan matches exactly.
	held := acquireReachabilityExtraWorkers(cap(reachabilityExtraWorkerTokens))
	contendedRes, err := d.maintenanceReachabilityScan(ctx, snap, maintenanceReachabilityScanOptions{
		Collectors:                collectors,
		CollectGroupedFrameCounts: true,
	})
	releaseReachabilityExtraWorkers(held)
	if err != nil {
		t.Fatalf("contended streamDirect scan: %v", err)
	}

	assertEqual := func(label string, got, want maintenanceReachabilityResult) {
		t.Helper()
		if got.nestedValuePointers != want.nestedValuePointers {
			t.Fatalf("%s nestedValuePointers=%d want %d", label, got.nestedValuePointers, want.nestedValuePointers)
		}
		if got.valuePointerRecords != want.valuePointerRecords {
			t.Fatalf("%s valuePointerRecords=%d want %d", label, got.valuePointerRecords, want.valuePointerRecords)
		}
		if !reflect.DeepEqual(got.valueLogRefCounts, want.valueLogRefCounts) {
			t.Fatalf("%s valueLogRefCounts=%v want %v", label, got.valueLogRefCounts, want.valueLogRefCounts)
		}
		if !reflect.DeepEqual(got.valueLogReferencedSegments, want.valueLogReferencedSegments) {
			t.Fatalf("%s valueLogReferencedSegments=%v want %v", label, got.valueLogReferencedSegments, want.valueLogReferencedSegments)
		}
		if !reflect.DeepEqual(got.valueLogReferencedSegmentsByRoot, want.valueLogReferencedSegmentsByRoot) {
			t.Fatalf("%s valueLogReferencedSegmentsByRoot=%v want %v", label, got.valueLogReferencedSegmentsByRoot, want.valueLogReferencedSegmentsByRoot)
		}
		if !reflect.DeepEqual(got.valueLogLiveBytesBySegment, want.valueLogLiveBytesBySegment) {
			t.Fatalf("%s valueLogLiveBytesBySegment=%v want %v", label, got.valueLogLiveBytesBySegment, want.valueLogLiveBytesBySegment)
		}
		if !reflect.DeepEqual(got.valueLogLiveCopyBytesBySegment, want.valueLogLiveCopyBytesBySegment) {
			t.Fatalf("%s valueLogLiveCopyBytesBySegment=%v want %v", label, got.valueLogLiveCopyBytesBySegment, want.valueLogLiveCopyBytesBySegment)
		}
		if !reflect.DeepEqual(got.valueLogLiveRecordsBySegment, want.valueLogLiveRecordsBySegment) {
			t.Fatalf("%s valueLogLiveRecordsBySegment=%v want %v", label, got.valueLogLiveRecordsBySegment, want.valueLogLiveRecordsBySegment)
		}
		if !reflect.DeepEqual(got.valueLogHasGroupedBySegment, want.valueLogHasGroupedBySegment) {
			t.Fatalf("%s valueLogHasGroupedBySegment=%v want %v", label, got.valueLogHasGroupedBySegment, want.valueLogHasGroupedBySegment)
		}
		if !reflect.DeepEqual(got.valueLogMaxGroupedOffsetBySegment, want.valueLogMaxGroupedOffsetBySegment) {
			t.Fatalf("%s valueLogMaxGroupedOffsetBySegment=%v want %v", label, got.valueLogMaxGroupedOffsetBySegment, want.valueLogMaxGroupedOffsetBySegment)
		}
		if !reflect.DeepEqual(got.leafGenerationLive.Generations, want.leafGenerationLive.Generations) {
			t.Fatalf("%s leafGenerationLive=%+v want %+v", label, got.leafGenerationLive.Generations, want.leafGenerationLive.Generations)
		}
		if !reflect.DeepEqual(got.leafFileIDs, want.leafFileIDs) {
			t.Fatalf("%s leafFileIDs=%v want %v", label, got.leafFileIDs, want.leafFileIDs)
		}
	}

	assertEqual("streamDirect vs memo", directRes, memoRes)
	assertEqual("contended streamDirect vs memo", contendedRes, memoRes)

	if !directRes.valueLogGroupedFramesComplete || len(directRes.valueLogGroupedFrames) == 0 {
		t.Fatalf("expected non-empty complete valueLogGroupedFrames, got complete=%v len=%d", directRes.valueLogGroupedFramesComplete, len(directRes.valueLogGroupedFrames))
	}
	if !reflect.DeepEqual(contendedRes.valueLogGroupedFrames, directRes.valueLogGroupedFrames) {
		t.Fatalf("valueLogGroupedFrames mismatch between 1-worker and 2-worker waves")
	}
	if contendedRes.valueLogGroupedFramesComplete != directRes.valueLogGroupedFramesComplete {
		t.Fatalf("valueLogGroupedFramesComplete mismatch: contended=%v direct=%v", contendedRes.valueLogGroupedFramesComplete, directRes.valueLogGroupedFramesComplete)
	}
}

func TestW23Reach_PoolRetentionAcrossLargePtrWaves(t *testing.T) {
	defer drainReachabilitySlicePools()
	drainReachabilitySlicePools()

	// 320,000 pointer-backed keys exceed maxPooledReachabilitySliceCap (262,144).
	// Before W23-E3, a single wave grew *wr.ptrs past 1<<18 and dropped it to GC
	// on every scan. With per-worker wave bounding, every released *[]scannedPtr
	// stays <= maxPooledReachabilitySliceCap and is retained in the 8 MiB pool.
	const numKeys = 320_000
	d, cleanup := buildW23ReachabilityOuterLeafDB(t, numKeys, 0, true)
	defer cleanup()

	snap := d.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	defer func() { _ = snap.Close() }()

	ctx := context.Background()
	opts := maintenanceReachabilityScanOptions{
		Collectors: maintenanceReachabilityValueLogRefCounts |
			maintenanceReachabilityValueLogLiveBytes |
			maintenanceReachabilityLeafGenerationTotals,
	}

	origHook := reachabilityScannedPtrReleaseHook
	defer func() { reachabilityScannedPtrReleaseHook = origHook }()

	var (
		releasedCount atomic.Int64
		oversizeDrops atomic.Int64
		maxSeenCap    atomic.Int64
	)
	reachabilityScannedPtrReleaseHook = func(bp *[]scannedPtr) {
		if bp == nil {
			return
		}
		releasedCount.Add(1)
		c := int64(cap(*bp))
		for {
			prev := maxSeenCap.Load()
			if c <= prev || maxSeenCap.CompareAndSwap(prev, c) {
				break
			}
		}
		if cap(*bp) > maxPooledReachabilitySliceCap {
			oversizeDrops.Add(1)
		}
	}

	// 1. Contended single-worker scan: all 320K pointers scanned by 1 worker
	// across multiple bounded waves.
	held := acquireReachabilityExtraWorkers(cap(reachabilityExtraWorkerTokens))
	res1, err := d.maintenanceReachabilityScan(ctx, snap, opts)
	releaseReachabilityExtraWorkers(held)
	if err != nil {
		t.Fatalf("contended scan: %v", err)
	}
	if res1.nestedValuePointers != numKeys {
		t.Fatalf("contended nestedValuePointers=%d want %d", res1.nestedValuePointers, numKeys)
	}
	if oversizeDrops.Load() != 0 {
		t.Fatalf("contended scan had %d oversize scannedPtr drops (maxCap=%d > %d)", oversizeDrops.Load(), maxSeenCap.Load(), maxPooledReachabilitySliceCap)
	}
	if releasedCount.Load() == 0 {
		t.Fatal("expected at least one scannedPtr buffer release")
	}
	ptrEntries, ptrBytes := reachabilityScannedPtrBufPool.stats()
	if ptrEntries < 1 || ptrBytes == 0 || ptrBytes > maxPooledScannedPtrTotalBytes {
		t.Fatalf("post-contended scannedPtr pool stats=(%d, %d) want entries>=1, 0<bytes<=%d", ptrEntries, ptrBytes, maxPooledScannedPtrTotalBytes)
	}
	leafEntries, leafBytes := reachabilityPendingOuterLeafPool.stats()
	if leafEntries < 1 || leafBytes == 0 || leafBytes > maxPooledPendingOuterLeafTotalBytes {
		t.Fatalf("post-contended pendingOuterLeaf pool stats=(%d, %d) want entries>=1, 0<bytes<=%d", leafEntries, leafBytes, maxPooledPendingOuterLeafTotalBytes)
	}

	// 2. Uncontended 2-worker scan: warm pool buffers, then verify a repeat scan
	// reuses both pools with 0 new pool misses and 0 oversize drops.
	res2, err := d.maintenanceReachabilityScan(ctx, snap, opts)
	if err != nil {
		t.Fatalf("uncontended warmup scan: %v", err)
	}
	if res2.nestedValuePointers != numKeys {
		t.Fatalf("uncontended warmup nestedValuePointers=%d want %d", res2.nestedValuePointers, numKeys)
	}
	if oversizeDrops.Load() != 0 {
		t.Fatalf("uncontended scan had %d oversize scannedPtr drops (maxCap=%d > %d)", oversizeDrops.Load(), maxSeenCap.Load(), maxPooledReachabilitySliceCap)
	}

	var ptrPoolMisses, leafPoolMisses atomic.Int64
	prevPtrNew := reachabilityScannedPtrBufPool.setNewHook(func() *[]scannedPtr {
		ptrPoolMisses.Add(1)
		buf := make([]scannedPtr, 0, 64)
		return &buf
	})
	defer reachabilityScannedPtrBufPool.setNewHook(prevPtrNew)
	prevLeafNew := reachabilityPendingOuterLeafPool.setNewHook(func() *[]pendingOuterLeaf {
		leafPoolMisses.Add(1)
		buf := make([]pendingOuterLeaf, 0, 64)
		return &buf
	})
	defer reachabilityPendingOuterLeafPool.setNewHook(prevLeafNew)

	res3, err := d.maintenanceReachabilityScan(ctx, snap, opts)
	if err != nil {
		t.Fatalf("uncontended repeat scan: %v", err)
	}
	if res3.nestedValuePointers != numKeys {
		t.Fatalf("uncontended repeat nestedValuePointers=%d want %d", res3.nestedValuePointers, numKeys)
	}
	if ptrPoolMisses.Load() != 0 {
		t.Fatalf("expected 0 scannedPtr pool misses on repeat scan, got %d", ptrPoolMisses.Load())
	}
	if leafPoolMisses.Load() != 0 {
		t.Fatalf("expected 0 pendingOuterLeaf pool misses on repeat scan, got %d", leafPoolMisses.Load())
	}
	if oversizeDrops.Load() != 0 {
		t.Fatalf("repeat scan had %d oversize scannedPtr drops (maxCap=%d > %d)", oversizeDrops.Load(), maxSeenCap.Load(), maxPooledReachabilitySliceCap)
	}
}

func TestW23Reach_PendingOuterLeafGrowthStaysWithinPoolCap(t *testing.T) {
	defer drainReachabilitySlicePools()
	drainReachabilitySlicePools()

	if maxReachabilityPendingOuterLeaves > maxPooledReachabilitySliceCap {
		t.Fatalf("maxReachabilityPendingOuterLeaves=%d exceeds maxPooledReachabilitySliceCap=%d", maxReachabilityPendingOuterLeaves, maxPooledReachabilitySliceCap)
	}

	bp := acquireReachabilityPendingOuterLeaves()
	s := (*bp)[:0]
	for i := 0; i < maxReachabilityPendingOuterLeaves; i++ {
		s = append(s, pendingOuterLeaf{pageID: uint64(i)})
	}
	if cap(s) > maxPooledReachabilitySliceCap {
		t.Fatalf("pendingOuterLeaves cap=%d after %d appends exceeds maxPooledReachabilitySliceCap=%d", cap(s), maxReachabilityPendingOuterLeaves, maxPooledReachabilitySliceCap)
	}
	*bp = s
	if retained := reachabilityPendingOuterLeafPool.put(bp); !retained {
		t.Fatalf("expected pendingOuterLeaves (cap=%d) to be retained by pool", cap(s))
	}
	entries, totalBytes := reachabilityPendingOuterLeafPool.stats()
	if entries != 1 || totalBytes <= 0 || totalBytes > maxPooledPendingOuterLeafTotalBytes {
		t.Fatalf("pendingOuterLeaf pool stats=(%d, %d) want (1, 0<bytes<=%d)", entries, totalBytes, maxPooledPendingOuterLeafTotalBytes)
	}
}

func BenchmarkMaintenanceReachabilityScan_LargeOuterLeafWaves(b *testing.B) {
	// 600,000 pointer-backed keys -> ~3,000 outer leaves across 4 value-log
	// segments. Before W23-E3, even with 2 workers each worker's scannedPtr
	// slice exceeded maxPooledReachabilitySliceCap (262,144) and was dropped to
	// GC on every scan.
	const numKeys = 600_000
	d, cleanup := buildW23ReachabilityOuterLeafDB(b, numKeys, 0, true)
	defer cleanup()

	snap := d.AcquireSnapshot()
	if snap == nil {
		b.Fatal("AcquireSnapshot returned nil")
	}
	defer func() { _ = snap.Close() }()

	ctx := context.Background()
	opts := maintenanceReachabilityScanOptions{
		Collectors: maintenanceReachabilityValueLogRefCounts |
			maintenanceReachabilityValueLogLiveBytes |
			maintenanceReachabilityLeafGenerationTotals,
	}
	warm, err := d.maintenanceReachabilityScan(ctx, snap, opts)
	if err != nil {
		b.Fatalf("warmup scan: %v", err)
	}
	if warm.nestedValuePointers != numKeys {
		b.Fatalf("warmup nestedValuePointers=%d want %d", warm.nestedValuePointers, numKeys)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := d.maintenanceReachabilityScan(ctx, snap, opts)
		if err != nil {
			b.Fatalf("maintenanceReachabilityScan: %v", err)
		}
		if res.nestedValuePointers != numKeys {
			b.Fatalf("nestedValuePointers=%d want %d", res.nestedValuePointers, numKeys)
		}
	}
}

func BenchmarkMaintenanceReachabilityScan_SummaryHitOuterLeafWaves(b *testing.B) {
	// Representative summary-hit multi-wave outer-leaf scan with
	// LeafPageReadCache disabled (-1) so every grouped outer-leaf frame must be
	// served via ReadLeafFrameValuePtrSummary rather than cache or payload I/O.
	// Realistic 96-byte padded keys (~25-40 pointer entries per 4 KiB leaf,
	// ~2,500+ outer leaves across multiple waves) keep per-frame summary
	// trailers within valuelog's pooled trailer and worker scratch bounds.
	const (
		numKeys     = 65_000
		keyPadBytes = 96
	)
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
	})
	if err != nil {
		b.Fatalf("Open: %v", err)
	}
	leafLog := newRewriteWriter(ValueLogDirPath(dir), 0, 0, 64<<20)
	leafLog.ConfigureLeafLog(LeafLogDirPath(dir), rewriteLeafLogLaneID, 0)
	d.SetLeafPageLog(leafLog)
	defer func() {
		_ = leafLog.Close()
		_ = d.Close()
	}()

	valPayload := bytes.Repeat([]byte("w23-summary-hit-val-"), 7) // 140 B
	var allPtrs []page.ValuePtr
	for seg := uint32(1); seg <= 4; seg++ {
		segPtrs := appendPointersInNewSegment(b, dir, 0, seg, uint64(seg)*1_000_000, 64, func(i int) []byte {
			return valPayload
		})
		allPtrs = append(allPtrs, segPtrs...)
	}
	if err := d.RefreshValueLogSet(); err != nil {
		b.Fatalf("RefreshValueLogSet: %v", err)
	}

	mt, err := memtable.NewWithCapacityMode(0, memtable.ModeHashSorted)
	if err != nil {
		b.Fatalf("new memtable: %v", err)
	}
	pad := bytes.Repeat([]byte("p"), keyPadBytes)
	keyBuf := make([]byte, 0, 24+keyPadBytes)
	for i := 0; i < numKeys; i++ {
		keyBuf = keyBuf[:0]
		keyBuf = fmt.Appendf(keyBuf, "k/%08d/", i)
		keyBuf = append(keyBuf, pad...)
		keyBuf = fmt.Appendf(keyBuf, "%04x", i&0xffff)
		mt.SetEntry(keyBuf, nil, allPtrs[i%len(allPtrs)], node.FlagPointer)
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
		sysMT.Set([]byte("collections/root/w23_summary_hit/primary"), encodeMaintenanceRootID(rootIDs[0]))
		sysMT.Freeze()
		return sysMT.NewIterator(nil, nil), nil
	})
	if err != nil {
		b.Fatalf("PublishOrderedRootGroupWithSystemBuilder: %v", err)
	}
	if len(rootIDs) != 1 || rootIDs[0] == 0 {
		b.Fatalf("unexpected rootIDs=%v", rootIDs)
	}

	snap := d.AcquireSnapshot()
	if snap == nil {
		b.Fatal("AcquireSnapshot returned nil")
	}
	defer func() { _ = snap.Close() }()

	ctx := context.Background()
	opts := maintenanceReachabilityScanOptions{
		Collectors: maintenanceReachabilityValueLogRefCounts,
	}
	checkSummaryHit := func(res maintenanceReachabilityResult) {
		if res.nestedValuePointers != numKeys {
			b.Fatalf("nestedValuePointers=%d want %d", res.nestedValuePointers, numKeys)
		}
		if res.outerLeafRecords == 0 {
			b.Fatalf("expected outerLeafRecords > 0")
		}
		// Index internal pages add PagesVisited*PageSize to PhysicalBytesRead;
		// summary-hit outer leaves never invoke scanLeafBytes, so outer-leaf
		// physical bytes read must be exactly 0.
		indexBytes := res.counters.PagesVisited * uint64(page.PageSize)
		if res.counters.PhysicalBytesRead != indexBytes {
			b.Fatalf("outer-leaf PhysicalBytesRead=%d (total=%d index=%d), want 0 on summary-hit path",
				res.counters.PhysicalBytesRead-indexBytes, res.counters.PhysicalBytesRead, indexBytes)
		}
	}

	warm, err := d.maintenanceReachabilityScan(ctx, snap, opts)
	if err != nil {
		b.Fatalf("warmup scan: %v", err)
	}
	checkSummaryHit(warm)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := d.maintenanceReachabilityScan(ctx, snap, opts)
		if err != nil {
			b.Fatalf("maintenanceReachabilityScan: %v", err)
		}
		checkSummaryHit(res)
	}
}
