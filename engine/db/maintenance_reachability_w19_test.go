package db

import (
	"context"
	"errors"
	"maps"
	"reflect"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

	"treedb.dev/engine/page"
	"treedb.dev/internal/valuelog"
)

type cancelAfterErrCallsCtx struct {
	context.Context
	failAt int64
	calls  atomic.Int64
}

func (c *cancelAfterErrCallsCtx) Err() error {
	if c.calls.Add(1) >= c.failAt {
		return context.Canceled
	}
	return nil
}

func TestW19Reach_RepeatedScanEquivalence(t *testing.T) {
	d, cleanup := buildReachabilityOuterLeafBenchDB(t, 4096)
	defer cleanup()

	snap := d.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	defer func() { _ = snap.Close() }()

	ctx := context.Background()
	memoRes, err := d.maintenanceReachabilityScan(ctx, snap, maintenanceReachabilityScanOptions{
		Collectors:          maintenanceReachabilityValueLogRefCounts | maintenanceReachabilityValueLogLiveBytes,
		disableStreamDirect: true,
	})
	if err != nil {
		t.Fatalf("memo scan: %v", err)
	}

	opts := maintenanceReachabilityScanOptions{
		Collectors: maintenanceReachabilityValueLogRefCounts | maintenanceReachabilityValueLogLiveBytes,
	}
	var prev maintenanceReachabilityResult
	for iter := 0; iter < 5; iter++ {
		got, err := d.maintenanceReachabilityScan(ctx, snap, opts)
		if err != nil {
			t.Fatalf("iter %d scan: %v", iter, err)
		}
		if got.nestedValuePointers != 4096 {
			t.Fatalf("iter %d nestedValuePointers=%d want 4096", iter, got.nestedValuePointers)
		}
		if got.valuePointerRecords != memoRes.valuePointerRecords {
			t.Fatalf("iter %d valuePointerRecords=%d want %d", iter, got.valuePointerRecords, memoRes.valuePointerRecords)
		}
		if !reflect.DeepEqual(got.valueLogRefCounts, memoRes.valueLogRefCounts) {
			t.Fatalf("iter %d valueLogRefCounts=%v want %v", iter, got.valueLogRefCounts, memoRes.valueLogRefCounts)
		}
		if !reflect.DeepEqual(got.valueLogReferencedSegments, memoRes.valueLogReferencedSegments) {
			t.Fatalf("iter %d valueLogReferencedSegments=%v want %v", iter, got.valueLogReferencedSegments, memoRes.valueLogReferencedSegments)
		}
		if !reflect.DeepEqual(got.valueLogReferencedSegmentsByRoot, memoRes.valueLogReferencedSegmentsByRoot) {
			t.Fatalf("iter %d valueLogReferencedSegmentsByRoot=%v want %v", iter, got.valueLogReferencedSegmentsByRoot, memoRes.valueLogReferencedSegmentsByRoot)
		}
		if !reflect.DeepEqual(got.valueLogLiveBytesBySegment, memoRes.valueLogLiveBytesBySegment) {
			t.Fatalf("iter %d valueLogLiveBytesBySegment=%v want %v", iter, got.valueLogLiveBytesBySegment, memoRes.valueLogLiveBytesBySegment)
		}
		if iter > 0 {
			if !reflect.DeepEqual(got.valueLogRefCounts, prev.valueLogRefCounts) ||
				!reflect.DeepEqual(got.valueLogLiveBytesBySegment, prev.valueLogLiveBytesBySegment) {
				t.Fatalf("iter %d diverged from previous pooled scan", iter)
			}
		}
		prev = got
	}

	// Verify !runValueLog leaf-totals-only scan matches memoized leaf totals.
	leafDB := seedOuterLeafTestDB(t, 300)
	leafSnap := leafDB.AcquireSnapshot()
	if leafSnap == nil {
		t.Fatal("AcquireSnapshot(leafDB) returned nil")
	}
	defer func() { _ = leafSnap.Close() }()

	leafOpts := maintenanceReachabilityScanOptions{
		Collectors:              maintenanceReachabilityLeafGenerationTotals,
		DisableLeafSubtreeCache: true,
	}
	leafMemo, err := leafDB.maintenanceReachabilityScan(ctx, leafSnap, maintenanceReachabilityScanOptions{
		Collectors:              maintenanceReachabilityLeafGenerationTotals,
		DisableLeafSubtreeCache: true,
		disableStreamDirect:     true,
	})
	if err != nil {
		t.Fatalf("leaf memo scan: %v", err)
	}
	for iter := 0; iter < 3; iter++ {
		leafGot, err := leafDB.maintenanceReachabilityScan(ctx, leafSnap, leafOpts)
		if err != nil {
			t.Fatalf("leaf iter %d scan: %v", iter, err)
		}
		if !reflect.DeepEqual(leafGot.leafGenerationLive.Generations, leafMemo.leafGenerationLive.Generations) {
			t.Fatalf("leaf iter %d totals=%+v want %+v", iter, leafGot.leafGenerationLive.Generations, leafMemo.leafGenerationLive.Generations)
		}
	}
}

func TestW19Reach_ErrorPathReturnsBuffersNoDoublePutOrLeak(t *testing.T) {
	// 16,384 keys produce >128 outer leaves so GOMAXPROCS(1) hits multiple
	// ctx.Err() checks (every 64 leaves) inside processRange after borrowing.
	d, cleanup := buildReachabilityOuterLeafBenchDB(t, 16384)
	defer cleanup()

	snap := d.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	defer func() { _ = snap.Close() }()

	opts := maintenanceReachabilityScanOptions{
		Collectors: maintenanceReachabilityValueLogRefCounts | maintenanceReachabilityValueLogLiveBytes,
	}
	baseline, err := d.maintenanceReachabilityScan(context.Background(), snap, opts)
	if err != nil {
		t.Fatalf("baseline scan: %v", err)
	}

	// 1. Merge-error path: keep snap.reader.vlogs intact so workers scan every
	// outer leaf and return non-nil ptr buffers, then remove an ordinary vlog
	// segment from snap.state.ValueLogSet with CountMetadata enabled so merge
	// fails deterministically in addCount with valuelog.ErrFileNotFound.
	brokenFiles := maps.Clone(snap.state.ValueLogSet.Files)
	var removedID uint32
	for id, f := range brokenFiles {
		if f != nil && !d.isLeafLogValueFile(id, f) && page.IsValueLogFileID(id) {
			removedID = id
			delete(brokenFiles, id)
			break
		}
	}
	if removedID == 0 {
		t.Fatal("expected at least one ordinary value-log segment to omit")
	}
	countOwner := d.valueLogIdentityPins.MetadataOwner()
	if countOwner == nil && d.valueLogRefTracker != nil {
		countOwner = d.valueLogRefTracker.metadata
	}
	if countOwner == nil {
		t.Fatal("expected non-nil count metadata owner for merge-error path")
	}
	brokenOpts := opts
	brokenOpts.CountMetadata = countOwner
	brokenState := *snap.state
	brokenState.ValueLogSet = &valuelog.Set{Files: brokenFiles}
	runWithBrokenState := func() error {
		origState := snap.state
		snap.state = &brokenState
		defer func() { snap.state = origState }()
		_, err := d.maintenanceReachabilityScan(context.Background(), snap, brokenOpts)
		return err
	}

	if err := runWithBrokenState(); err == nil {
		t.Fatalf("expected merge error when value-log segment %d is omitted", removedID)
	}

	// 2. Worker-error path: inject cancellation strictly AFTER a worker has
	// recorded at least one pointer (borrowing from reachabilityScannedPtrBufPool)
	// and verify every borrowed buffer is released exactly once before scan exit.
	prevProcs := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(prevProcs)
	origNew := reachabilityScannedPtrBufPool.setNewHook(nil)
	origHook := reachabilityScannedPtrReleaseHook
	defer func() {
		reachabilityScannedPtrBufPool.setNewHook(origNew)
		reachabilityScannedPtrReleaseHook = origHook
		drainReachabilitySlicePools()
	}()

	var (
		trackMu       sync.Mutex
		borrowedPtrs  []*[]scannedPtr
		releasedCount map[*[]scannedPtr]int
	)
	resetTracking := func() {
		trackMu.Lock()
		borrowedPtrs = nil
		releasedCount = make(map[*[]scannedPtr]int)
		trackMu.Unlock()
		drainReachabilitySlicePools()
	}
	reachabilityScannedPtrBufPool.setNewHook(func() *[]scannedPtr {
		buf := make([]scannedPtr, 0, 64)
		bp := &buf
		trackMu.Lock()
		borrowedPtrs = append(borrowedPtrs, bp)
		trackMu.Unlock()
		return bp
	})
	reachabilityScannedPtrReleaseHook = func(bp *[]scannedPtr) {
		trackMu.Lock()
		releasedCount[bp]++
		trackMu.Unlock()
	}

	triggeredMidWorker := false
	for failAt := int64(1); failAt <= 512; failAt++ {
		resetTracking()
		ctx := &cancelAfterErrCallsCtx{
			Context: context.Background(),
			failAt:  failAt,
		}
		_, err := d.maintenanceReachabilityScan(ctx, snap, opts)
		trackMu.Lock()
		borrowed := append([]*[]scannedPtr(nil), borrowedPtrs...)
		released := maps.Clone(releasedCount)
		trackMu.Unlock()
		if len(borrowed) == 0 {
			continue
		}
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("failAt=%d: expected context.Canceled after borrow, got err=%v", failAt, err)
		}
		for _, bp := range borrowed {
			if got := released[bp]; got != 1 {
				t.Fatalf("failAt=%d: worker-error borrowed buffer %p released %d times, want 1", failAt, bp, got)
			}
		}
		triggeredMidWorker = true
		break
	}
	if !triggeredMidWorker {
		t.Fatal("failed to trigger worker cancellation after borrowing scannedPtr buffer")
	}

	// Verify merge-error path also releases every borrowed buffer exactly once.
	resetTracking()
	if err := runWithBrokenState(); err == nil {
		t.Fatal("expected merge error on tracked run")
	}
	trackMu.Lock()
	mergeBorrowed := append([]*[]scannedPtr(nil), borrowedPtrs...)
	mergeReleased := maps.Clone(releasedCount)
	trackMu.Unlock()
	if len(mergeBorrowed) == 0 {
		t.Fatal("expected merge-error scan to borrow at least one scannedPtr buffer")
	}
	for _, bp := range mergeBorrowed {
		if got := mergeReleased[bp]; got != 1 {
			t.Fatalf("merge-error borrowed buffer %p released %d times, want 1", bp, got)
		}
	}

	// Restore pool hooks before cap-bound checks and post-error equivalence scan.
	reachabilityScannedPtrBufPool.setNewHook(origNew)
	reachabilityScannedPtrReleaseHook = origHook

	// 3. Subsequent healthy scan must succeed identically with no corruption.
	afterErr, err := d.maintenanceReachabilityScan(context.Background(), snap, opts)
	if err != nil {
		t.Fatalf("post-error scan: %v", err)
	}
	if !reflect.DeepEqual(afterErr.valueLogRefCounts, baseline.valueLogRefCounts) ||
		!reflect.DeepEqual(afterErr.valueLogLiveBytesBySegment, baseline.valueLogLiveBytesBySegment) {
		t.Fatalf("post-error scan diverged from baseline")
	}

	// 4. Deterministic cap-bound & reset checks on pool helpers directly.
	drainReachabilitySlicePools()
	origPtrCap := maxPooledReachabilitySliceCap
	smallPtr := make([]scannedPtr, 1, origPtrCap)
	smallPtrBP := &smallPtr
	releaseReachabilityScannedPtrBuf(smallPtrBP)
	if *smallPtrBP == nil || len(*smallPtrBP) != 0 || cap(*smallPtrBP) != origPtrCap {
		t.Fatalf("expected kept cap-limit scannedPtr buf reset to len=0 cap=%d, got nil=%v len=%d cap=%d",
			origPtrCap, *smallPtrBP == nil, len(*smallPtrBP), cap(*smallPtrBP))
	}

	oversizedPtr := make([]scannedPtr, 1, origPtrCap+1)
	oversizedPtrBP := &oversizedPtr
	releaseReachabilityScannedPtrBuf(oversizedPtrBP)
	if *oversizedPtrBP != nil {
		t.Fatal("expected oversized scannedPtr buffer backing slice to be dropped")
	}
	releaseReachabilityScannedPtrBuf(nil)

	zeroPtr := []scannedPtr{}
	zeroPtrBP := &zeroPtr
	releaseReachabilityScannedPtrBuf(zeroPtrBP)
	if *zeroPtrBP != nil {
		t.Fatal("expected zero-cap scannedPtr buffer to be dropped")
	}

	smallLeaf := make([]pendingOuterLeaf, 1, origPtrCap)
	smallLeafBP := &smallLeaf
	releaseReachabilityPendingOuterLeaves(smallLeafBP)
	if *smallLeafBP == nil || len(*smallLeafBP) != 0 || cap(*smallLeafBP) != origPtrCap {
		t.Fatalf("expected kept cap-limit pendingOuterLeaf buf reset to len=0 cap=%d, got nil=%v len=%d cap=%d",
			origPtrCap, *smallLeafBP == nil, len(*smallLeafBP), cap(*smallLeafBP))
	}

	oversizedLeaf := make([]pendingOuterLeaf, 1, origPtrCap+1)
	oversizedLeafBP := &oversizedLeaf
	releaseReachabilityPendingOuterLeaves(oversizedLeafBP)
	if *oversizedLeafBP != nil {
		t.Fatal("expected oversized pendingOuterLeaf buffer backing slice to be dropped")
	}
	releaseReachabilityPendingOuterLeaves(nil)
}

func TestW19Reach_DirectRefCountsSkipsPtrBufPool(t *testing.T) {
	d, cleanup := buildReachabilityOuterLeafBenchDB(t, 4096)
	defer cleanup()

	snap := d.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	defer func() { _ = snap.Close() }()

	// Drain the pool and instrument newHook: any get() during
	// directRefCountsOnly MUST invoke newHook (100% deterministic even under -race).
	var newCalls atomic.Int64
	origNew := reachabilityScannedPtrBufPool.setNewHook(func() *[]scannedPtr {
		newCalls.Add(1)
		buf := make([]scannedPtr, 0, 64)
		return &buf
	})
	defer func() {
		reachabilityScannedPtrBufPool.setNewHook(origNew)
		drainReachabilitySlicePools()
	}()
	drainReachabilitySlicePools()

	res, err := d.maintenanceReachabilityScan(context.Background(), snap, maintenanceReachabilityScanOptions{
		Collectors: maintenanceReachabilityValueLogRefCounts,
	})
	if err != nil {
		t.Fatalf("directRefCountsOnly scan: %v", err)
	}
	if res.nestedValuePointers != 4096 {
		t.Fatalf("nestedValuePointers=%d want 4096", res.nestedValuePointers)
	}
	if got := newCalls.Load(); got != 0 {
		t.Fatalf("directRefCountsOnly scan unexpectedly borrowed from scannedPtr pool: newCalls=%d", got)
	}

	// Sanity check: non-direct LiveBytes scan MUST borrow from scannedPtr pool.
	liveRes, err := d.maintenanceReachabilityScan(context.Background(), snap, maintenanceReachabilityScanOptions{
		Collectors: maintenanceReachabilityValueLogRefCounts | maintenanceReachabilityValueLogLiveBytes,
	})
	if err != nil {
		t.Fatalf("live scan: %v", err)
	}
	if liveRes.nestedValuePointers != 4096 {
		t.Fatalf("live nestedValuePointers=%d want 4096", liveRes.nestedValuePointers)
	}
	if got := newCalls.Load(); got == 0 {
		t.Fatal("expected non-direct LiveBytes scan to borrow from scannedPtr pool")
	}
}

func TestW19Reach_ConcurrentRace(t *testing.T) {
	d, cleanup := buildReachabilityOuterLeafBenchDB(t, 4096)
	defer cleanup()

	snap := d.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	defer func() { _ = snap.Close() }()

	ctx := context.Background()
	wantDirect, err := d.maintenanceReachabilityScan(ctx, snap, maintenanceReachabilityScanOptions{
		Collectors: maintenanceReachabilityValueLogRefCounts,
	})
	if err != nil {
		t.Fatalf("wantDirect: %v", err)
	}
	wantLive, err := d.maintenanceReachabilityScan(ctx, snap, maintenanceReachabilityScanOptions{
		Collectors: maintenanceReachabilityValueLogRefCounts | maintenanceReachabilityValueLogLiveBytes,
	})
	if err != nil {
		t.Fatalf("wantLive: %v", err)
	}

	const goroutines = 6
	const loops = 4
	errCh := make(chan error, goroutines)
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < loops; i++ {
				switch (id + i) % 3 {
				case 0:
					got, err := d.maintenanceReachabilityScan(ctx, snap, maintenanceReachabilityScanOptions{
						Collectors: maintenanceReachabilityValueLogRefCounts,
					})
					if err != nil {
						errCh <- err
						return
					}
					if !reflect.DeepEqual(got.valueLogRefCounts, wantDirect.valueLogRefCounts) {
						t.Errorf("g=%d i=%d direct refCounts mismatch", id, i)
						return
					}
				case 1:
					got, err := d.maintenanceReachabilityScan(ctx, snap, maintenanceReachabilityScanOptions{
						Collectors: maintenanceReachabilityValueLogRefCounts | maintenanceReachabilityValueLogLiveBytes,
					})
					if err != nil {
						errCh <- err
						return
					}
					if !reflect.DeepEqual(got.valueLogLiveBytesBySegment, wantLive.valueLogLiveBytesBySegment) {
						t.Errorf("g=%d i=%d liveBytes mismatch", id, i)
						return
					}
				case 2:
					if _, err := d.maintenanceReachabilityScan(ctx, snap, maintenanceReachabilityScanOptions{
						Collectors: maintenanceReachabilityLeafFileIDs,
					}); err != nil {
						errCh <- err
						return
					}
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent scan error: %v", err)
	}
}

func BenchmarkW19MaintenanceReachabilityScan(b *testing.B) {
	d, cleanup := buildReachabilityOuterLeafBenchDB(b, 16384)
	defer cleanup()

	snap := d.AcquireSnapshot()
	if snap == nil {
		b.Fatal("AcquireSnapshot returned nil")
	}
	defer func() { _ = snap.Close() }()

	ctx := context.Background()
	cases := []struct {
		name string
		opts maintenanceReachabilityScanOptions
	}{
		{
			name: "ValueLogLiveBytes",
			opts: maintenanceReachabilityScanOptions{
				Collectors: maintenanceReachabilityValueLogRefCounts | maintenanceReachabilityValueLogLiveBytes,
			},
		},
		{
			name: "DirectRefCounts",
			opts: maintenanceReachabilityScanOptions{
				Collectors: maintenanceReachabilityValueLogRefCounts,
			},
		},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			warm, err := d.maintenanceReachabilityScan(ctx, snap, tc.opts)
			if err != nil {
				b.Fatalf("warmup scan: %v", err)
			}
			if warm.nestedValuePointers != 16384 {
				b.Fatalf("warmup nestedValuePointers=%d want 16384", warm.nestedValuePointers)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				res, err := d.maintenanceReachabilityScan(ctx, snap, tc.opts)
				if err != nil {
					b.Fatalf("maintenanceReachabilityScan: %v", err)
				}
				if res.nestedValuePointers != 16384 {
					b.Fatalf("nestedValuePointers=%d want 16384", res.nestedValuePointers)
				}
			}
		})
	}
}
