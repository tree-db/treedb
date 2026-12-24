package db

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
)

// TestConvergeDurableRootFallback_NoDeadlockDuringVacuumCutover verifies that
// convergeDurableRootFallbackIfHighRetiredDebt does not invert
// writeMu -> durablePublishMu against online vacuum's final sync window
// (durablePublishMu held + vacuumCutoverInProgress=true -> writeMu.Lock).
func TestConvergeDurableRootFallback_NoDeadlockDuringVacuumCutover(t *testing.T) {
	dir := t.TempDir()
	enableCommandWALFormat(t, dir)
	d, err := Open(Options{Dir: dir, CommandWAL: true, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer d.Close()

	// Create enough retired index pages that convergeDurableRootFallbackIfHighRetiredDebt
	// would otherwise pass the retired-debt gate and acquire durablePublishMu.
	val := bytes.Repeat([]byte("v"), 256)
	for round := 0; round < 10; round++ {
		b := d.NewBatch()
		for i := 0; i < 512; i++ {
			k := fmt.Sprintf("k-%04d", i)
			if err := b.Set([]byte(k), val); err != nil {
				_ = b.Close()
				t.Fatalf("Set: %v", err)
			}
		}
		if err := b.WriteSync(); err != nil {
			_ = b.Close()
			t.Fatalf("WriteSync: %v", err)
		}
		_ = b.Close()
	}
	if err := d.rootPublication.coordinator.WaitThrough(context.Background(), d.State().CommitSeq); err != nil {
		t.Fatalf("WaitThrough: %v", err)
	}
	idx := d.idx.Load()
	if idx == nil || idx.allocator == nil {
		t.Fatal("missing allocator")
	}
	if rf := idx.allocator.ReuseFloorStats(); !rf.Valid || (rf.RetiredIDs < checkpointFallbackMinRetiredPages &&
		(rf.RetiredIDs < checkpointFallbackMinRatioRetiredPages || rf.HighWater == 0 || rf.RetiredIDs*10 < rf.HighWater)) {
		t.Fatalf("expected retired-page gate to be satisfied before test, got %+v", rf)
	}

	// Simulate online vacuum's final sync window: hold durablePublishMu while
	// releasing writeMu with vacuumCutoverInProgress raised.
	d.writeMu.Lock()
	d.durablePublishMu.Lock()
	d.beginVacuumCutoverGateLocked()
	d.writeMu.Unlock()

	convergeDone := make(chan error, 1)
	go func() {
		d.teardownMu.RLock()
		defer d.teardownMu.RUnlock()
		convergeDone <- d.convergeDurableRootFallbackIfHighRetiredDebt(false, false)
	}()

	select {
	case err := <-convergeDone:
		if err != nil {
			d.writeMu.Lock()
			d.endVacuumCutoverGateLocked()
			d.durablePublishMu.Unlock()
			d.writeMu.Unlock()
			t.Fatalf("convergeDurableRootFallbackIfHighRetiredDebt: %v", err)
		}
	case <-time.After(5 * time.Second):
		// Clean up locks on failure so test can fail instead of hanging forever.
		d.endVacuumCutoverGateLocked()
		d.durablePublishMu.Unlock()
		t.Fatal("deadlock: convergeDurableRootFallbackIfHighRetiredDebt blocked on durablePublishMu while holding writeMu during vacuum cutover")
	}

	// Vacuum's reacquisition of writeMu must succeed without blocking.
	reacquired := make(chan struct{})
	go func() {
		d.writeMu.Lock()
		d.endVacuumCutoverGateLocked()
		d.durablePublishMu.Unlock()
		d.writeMu.Unlock()
		close(reacquired)
	}()
	select {
	case <-reacquired:
	case <-time.After(5 * time.Second):
		t.Fatal("deadlock: vacuum writeMu reacquisition blocked")
	}
}

// TestRefreshCommandWALCheckpointFallback_NoDeadlockDuringVacuumCutover verifies
// that RefreshCommandWALCheckpointFallback yields writeMu.RLock across an active
// online-vacuum cutover gate instead of deadlocking on durablePublishMu while
// vacuum waits to reacquire writeMu.Lock.
func TestRefreshCommandWALCheckpointFallback_NoDeadlockDuringVacuumCutover(t *testing.T) {
	dir := t.TempDir()
	enableCommandWALFormat(t, dir)
	d, err := Open(Options{Dir: dir, CommandWAL: true, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer d.Close()

	state := d.State()
	if err := d.publishCommandWALRoots(state.RootPageID, state.SystemRootPageID, 1, []CommandWALLSNRange{{First: 1, Last: 1}}, true); err != nil {
		t.Fatalf("publishCommandWALRoots: %v", err)
	}
	if err := d.rootPublication.coordinator.WaitThrough(context.Background(), d.State().CommitSeq); err != nil {
		t.Fatalf("WaitThrough: %v", err)
	}

	parked := make(chan struct{})
	var parkedOnce sync.Once
	hook := func() {
		parkedOnce.Do(func() { close(parked) })
	}
	prevHook := testOnWaitForVacuumCutoverReadParked.Swap(&hook)
	t.Cleanup(func() {
		testOnWaitForVacuumCutoverReadParked.Store(prevHook)
	})

	d.writeMu.Lock()
	d.durablePublishMu.Lock()
	d.beginVacuumCutoverGateLocked()
	d.writeMu.Unlock()

	var releaseSimOnce sync.Once
	releaseSim := func(withWriteLock bool) {
		releaseSimOnce.Do(func() {
			if withWriteLock {
				d.writeMu.Lock()
			}
			d.endVacuumCutoverGateLocked()
			d.durablePublishMu.Unlock()
			if withWriteLock {
				d.writeMu.Unlock()
			}
		})
	}

	refreshDone := make(chan error, 1)
	go func() {
		refreshDone <- d.RefreshCommandWALCheckpointFallback()
	}()

	// Wait deterministically until RefreshCommandWALCheckpointFallback has
	// acquired writeMu.RLock, observed vacuumCutoverInProgress, and yielded
	// writeMu.RUnlock before parking on the cutover gate.
	select {
	case <-parked:
	case err := <-refreshDone:
		releaseSim(false)
		t.Fatalf("RefreshCommandWALCheckpointFallback returned before cutover gate closed: %v", err)
	case <-time.After(5 * time.Second):
		releaseSim(false)
		<-refreshDone
		t.Fatal("timed out waiting for RefreshCommandWALCheckpointFallback to park on vacuum cutover gate")
	}

	reacquired := make(chan struct{})
	go func() {
		releaseSim(true)
		close(reacquired)
	}()

	select {
	case <-reacquired:
	case <-time.After(5 * time.Second):
		releaseSim(false)
		<-refreshDone
		t.Fatal("deadlock: vacuum writeMu reacquisition blocked by RefreshCommandWALCheckpointFallback holding writeMu.RLock")
	}

	select {
	case err := <-refreshDone:
		if err != nil {
			t.Fatalf("RefreshCommandWALCheckpointFallback: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("RefreshCommandWALCheckpointFallback did not complete after vacuum cutover gate closed")
	}
}
