package db

import (
	"bytes"
	"context"
	"fmt"
	"reflect"
	"runtime"
	"sync"
	"testing"

	"treedb.dev/internal/iterator"
	"treedb.dev/internal/memtable"
)

func seedOuterLeafTestDB(t *testing.T, keyCount int) *DB {
	t.Helper()
	d, _ := openLeafGenerationGCTestDB(t)
	dir := d.Dir()

	ptrs := appendPointersInNewSegment(t, dir, 0, 1, 50_000, 16, func(i int) []byte {
		return bytes.Repeat([]byte(fmt.Sprintf("worker-bound-val-%02d|", i)), 64)
	})
	if err := d.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}

	mt, err := memtable.NewWithCapacityMode(0, memtable.ModeHashSorted)
	if err != nil {
		t.Fatalf("new memtable: %v", err)
	}
	payload := bytes.Repeat([]byte("inline-leaf-padding-"), 40)
	for i := 0; i < keyCount; i++ {
		key := []byte(fmt.Sprintf("k/%05d", i))
		if i%20 == 0 && (i/20) < len(ptrs) {
			mt.SetEntry(key, nil, ptrs[i/20], 1)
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
			"collections/root/bound/primary", encodeMaintenanceRootID(rootIDs[0]),
		).NewIterator(nil, nil), nil
	})
	if err != nil {
		t.Fatalf("publish outer-leaf root: %v", err)
	}
	if len(rootIDs) != 1 || rootIDs[0] == 0 {
		t.Fatalf("unexpected rootIDs=%v", rootIDs)
	}
	return d
}

func TestMaintenanceReachability_ExtraWorkerPoolBoundAndNoDeadlock(t *testing.T) {
	if got := cap(reachabilityExtraWorkerTokens); got != 1 {
		t.Fatalf("cap(reachabilityExtraWorkerTokens)=%d want 1", got)
	}
	if got := acquireReachabilityExtraWorkers(8); got != 1 {
		t.Fatalf("first acquireReachabilityExtraWorkers(8)=%d want 1", got)
	}
	held := true
	defer func() {
		if held {
			releaseReachabilityExtraWorkers(1)
		}
	}()
	if got := acquireReachabilityExtraWorkers(8); got != 0 {
		releaseReachabilityExtraWorkers(got)
		t.Fatalf("second acquireReachabilityExtraWorkers(8)=%d want 0", got)
	}

	d := seedOuterLeafTestDB(t, 300)
	snap := d.AcquireSnapshot()
	if snap == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	defer func() { _ = snap.Close() }()

	opts := maintenanceReachabilityScanOptions{
		Collectors: maintenanceReachabilityLeafGenerationTotals |
			maintenanceReachabilityValueLogRefCounts |
			maintenanceReachabilityValueLogLiveBytes,
	}

	// Scan while all global extra-worker tokens are held: caller goroutine
	// must execute chunk 0 with zero deadlock.
	saturated, err := d.maintenanceReachabilityScan(context.Background(), snap, opts)
	if err != nil {
		t.Fatalf("saturated maintenanceReachabilityScan: %v", err)
	}
	if saturated.leafFrameProjections < 32 {
		t.Fatalf("expected >= 32 outer leaf projections, got %d", saturated.leafFrameProjections)
	}
	releaseReachabilityExtraWorkers(1)
	held = false

	// Uncontended scan must match saturated scan exactly and leak 0 tokens.
	uncontended, err := d.maintenanceReachabilityScan(context.Background(), snap, opts)
	if err != nil {
		t.Fatalf("uncontended maintenanceReachabilityScan: %v", err)
	}
	if len(reachabilityExtraWorkerTokens) != 0 {
		t.Fatalf("leaked %d extra worker tokens", len(reachabilityExtraWorkerTokens))
	}
	if !reflect.DeepEqual(saturated.leafGenerationLive.Generations, uncontended.leafGenerationLive.Generations) {
		t.Fatalf("leaf totals mismatch: saturated=%+v uncontended=%+v", saturated.leafGenerationLive.Generations, uncontended.leafGenerationLive.Generations)
	}
	if !reflect.DeepEqual(saturated.valueLogRefCounts, uncontended.valueLogRefCounts) {
		t.Fatalf("ref counts mismatch: saturated=%+v uncontended=%+v", saturated.valueLogRefCounts, uncontended.valueLogRefCounts)
	}
	if !reflect.DeepEqual(saturated.valueLogLiveBytesBySegment, uncontended.valueLogLiveBytesBySegment) {
		t.Fatalf("live bytes mismatch: saturated=%+v uncontended=%+v", saturated.valueLogLiveBytesBySegment, uncontended.valueLogLiveBytesBySegment)
	}

	// Concurrent scans share the global pool cleanly without deadlock or leaked tokens.
	const nScans = 4
	prev := runtime.GOMAXPROCS(4)
	defer runtime.GOMAXPROCS(prev)
	var wg sync.WaitGroup
	errs := make([]error, nScans)
	for i := 0; i < nScans; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_, errs[idx] = d.maintenanceReachabilityScan(context.Background(), snap, opts)
		}(i)
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("concurrent scan %d: %v", i, err)
		}
	}
	if len(reachabilityExtraWorkerTokens) != 0 {
		t.Fatalf("leaked %d extra worker tokens after concurrent scans", len(reachabilityExtraWorkerTokens))
	}
}
