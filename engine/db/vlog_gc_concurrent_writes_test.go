package db

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"treedb.dev/internal/valuelog"
)

func TestValueLogGC_OuterLeafLedgerReclaimsUnderContinuousWritesWithoutStarvation(t *testing.T) {
	for _, coldLedger := range []bool{false, true} {
		name := "warm_ledger"
		if coldLedger {
			name = "cold_ledger_seed_then_fast_path"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			opts := leafGenerationPackPublicationTestOptions(dir)
			opts.CommandWAL = true
			opts.Durability = DurabilityDurable
			database, err := Open(opts)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer closeNoErr(t, database)

			// Create 4 dead unreferenced value_vlog segments plus 1 live and 1 active segment.
			var deadPaths []string
			for seq := uint32(1); seq <= 4; seq++ {
				appendPointersInNewSegment(t, database.dir, 0, seq, uint64(seq)*1000, 4, func(i int) []byte {
					return []byte(fmt.Sprintf("dead-seg-%d-rec-%d", seq, i))
				})
				deadPaths = append(deadPaths, filepath.Join(ValueLogDirPath(database.dir), fmt.Sprintf("value-l0-%06d.log", seq)))
			}
			livePtr := appendPointersInNewSegment(t, database.dir, 0, 5, 50_000, 1, func(int) []byte {
				return []byte("live-payload-retained")
			})[0]
			appendPointersInNewSegment(t, database.dir, 0, 6, 60_000, 1, func(int) []byte {
				return []byte("active-head-segment")
			})
			if err := database.RefreshValueLogSet(); err != nil {
				t.Fatalf("RefreshValueLogSet: %v", err)
			}
			setValueLogPointer(t, database, []byte("live-key"), livePtr)
			if err := database.Checkpoint(); err != nil {
				t.Fatalf("Checkpoint: %v", err)
			}

			// Seed the ledger via a dry-run GC if testing warm_ledger; invalidate it for cold_ledger.
			if coldLedger {
				if l := database.valueLogSegmentLedger(); l != nil {
					l.invalidate()
				}
			} else {
				if _, err := database.ValueLogGC(context.Background(), ValueLogGCOptions{DryRun: true}); err != nil {
					t.Fatalf("warm ValueLogGC(DryRun): %v", err)
				}
			}

			// Drive continuous concurrent commits so unlocked post-scan commitSeq
			// checks would race and starve without publishPrepareMu-locked ledger GC.
			stopWriters := make(chan struct{})
			writerDone := make(chan error, 1)
			var writes atomic.Int64
			go func() {
				var seq int64
				for {
					select {
					case <-stopWriters:
						writerDone <- nil
						return
					default:
					}
					seq++
					key := []byte(fmt.Sprintf("concurrent-write-%06d", seq%64))
					val := []byte(fmt.Sprintf("v-%d", seq))
					if err := database.Set(key, val); err != nil {
						writerDone <- err
						return
					}
					writes.Add(1)
				}
			}()

			// Wait for the writer goroutine to be actively committing.
			deadline := time.Now().Add(5 * time.Second)
			for writes.Load() < 5 && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}

			var fullScans atomic.Int64
			restore := registerScanValueLogRefCountsHook(func() {
				fullScans.Add(1)
			})
			stats, gcErr := database.ValueLogGC(context.Background(), ValueLogGCOptions{
				maxStaleRetries: compactStorageValueLogGCMaxStaleRetries,
			})
			restore()

			close(stopWriters)
			if wErr := <-writerDone; wErr != nil {
				t.Fatalf("concurrent writer error: %v", wErr)
			}
			if gcErr != nil {
				t.Fatalf("ValueLogGC: %v", gcErr)
			}
			if stats.AbortedStaleScan {
				t.Fatalf("ValueLogGC starved with AbortedStaleScan=true under %d concurrent writes: %+v", writes.Load(), stats)
			}
			if stats.SegmentsEligible != len(deadPaths) || stats.SegmentsDeleted+stats.SegmentsPending != len(deadPaths) {
				t.Fatalf("ValueLogGC eligible=%d deleted=%d pending=%d want eligible=%d and deleted+pending=%d (stats=%+v, writes=%d)", stats.SegmentsEligible, stats.SegmentsDeleted, stats.SegmentsPending, len(deadPaths), len(deadPaths), stats, writes.Load())
			}
			if coldLedger {
				if got := fullScans.Load(); got > 1 {
					t.Fatalf("cold_ledger ValueLogGC ran %d full reachability scans; want <= 1 (seed once then fast path)", got)
				}
			} else {
				if got := fullScans.Load(); got != 0 {
					t.Fatalf("warm_ledger ValueLogGC ran %d full reachability scans; want 0", got)
				}
			}
			// If the concurrent writer held a transient ValueLogSet borrow (refCount > 0)
			// when ValueLogGC checked os.Stat, deletion is deferred as SegmentsPending until
			// that borrow is released (or retried asynchronously via retryZombieDelete).
			unlinkDeadline := time.Now().Add(5 * time.Second)
			for {
				var remaining []string
				for _, p := range deadPaths {
					if _, err := os.Stat(p); err == nil {
						remaining = append(remaining, p)
					} else if !os.IsNotExist(err) {
						t.Fatalf("stat dead segment %s after ValueLogGC: err=%v", p, err)
					}
				}
				if len(remaining) == 0 {
					break
				}
				if time.Now().After(unlinkDeadline) {
					t.Fatalf("dead segments still exist after ValueLogGC and writer stop: remaining=%v (stats=%+v, writes=%d)", remaining, stats, writes.Load())
				}
				time.Sleep(10 * time.Millisecond)
			}
			got, err := database.Get([]byte("live-key"))
			if err != nil || string(got) != "live-payload-retained" {
				t.Fatalf("live-key=%q err=%v want live-payload-retained", string(got), err)
			}
		})
	}
}

func TestValueLogGC_ColdLedgerOverrunsCatchupBufferStillReclaims(t *testing.T) {
	dir := t.TempDir()
	opts := leafGenerationPackPublicationTestOptions(dir)
	opts.CommandWAL = true
	opts.Durability = DurabilityDurable
	database, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer closeNoErr(t, database)

	var deadPaths []string
	for seq := uint32(1); seq <= 3; seq++ {
		appendPointersInNewSegment(t, database.dir, 0, seq, uint64(seq)*1000, 4, func(i int) []byte {
			return []byte(fmt.Sprintf("cold-overrun-dead-%d-%d", seq, i))
		})
		deadPaths = append(deadPaths, filepath.Join(ValueLogDirPath(database.dir), fmt.Sprintf("value-l0-%06d.log", seq)))
	}
	livePtr := appendPointersInNewSegment(t, database.dir, 0, 4, 40_000, 1, func(int) []byte {
		return []byte("cold-overrun-live")
	})[0]
	appendPointersInNewSegment(t, database.dir, 0, 5, 50_000, 1, func(int) []byte {
		return []byte("cold-overrun-active")
	})
	if err := database.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}
	setValueLogPointer(t, database, []byte("live-key"), livePtr)
	if err := database.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	if l := database.valueLogSegmentLedger(); l != nil {
		l.invalidate()
	}

	// Force > valueLogSegmentLedgerMaxCatchupSteps (512) commits while the cold
	// ValueLogGC scan is in flight. Coalesced refs-only catch-up must keep the
	// chain contiguous from scannedSeq+1 so GC seeds the ledger and reclaims
	// dead segments without starving.
	const overrunCommits = valueLogSegmentLedgerMaxCatchupSteps + 120
	var refScans atomic.Int64
	var injectErr error
	restoreInject := registerScanValueLogRefCountsHook(func() {
		if refScans.Add(1) != 1 {
			return
		}
		for i := 0; i < overrunCommits; i++ {
			k := []byte(fmt.Sprintf("overrun-k-%03d", i%32))
			v := []byte(fmt.Sprintf("overrun-v-%d", i))
			if err := database.Set(k, v); err != nil {
				injectErr = err
				return
			}
		}
	})
	stats, gcErr := database.ValueLogGC(context.Background(), ValueLogGCOptions{
		maxStaleRetries: compactStorageValueLogGCMaxStaleRetries,
	})
	restoreInject()

	if injectErr != nil {
		t.Fatalf("injected concurrent commits failed: %v", injectErr)
	}
	if gcErr != nil {
		t.Fatalf("ValueLogGC: %v", gcErr)
	}
	if stats.AbortedStaleScan {
		t.Fatalf("cold ValueLogGC starved after %d concurrent commits during scan: %+v", overrunCommits, stats)
	}
	if stats.SegmentsDeleted != len(deadPaths) {
		t.Fatalf("ValueLogGC deleted=%d want %d (stats=%+v)", stats.SegmentsDeleted, len(deadPaths), stats)
	}
	if got := refScans.Load(); got != 1 {
		t.Fatalf("cold overrun ValueLogGC ran %d full ref scans; want 1", got)
	}
	for _, p := range deadPaths {
		if _, err := os.Stat(p); !os.IsNotExist(err) {
			t.Fatalf("dead segment %s still exists after ValueLogGC: err=%v", p, err)
		}
	}
	got, err := database.Get([]byte("live-key"))
	if err != nil || string(got) != "cold-overrun-live" {
		t.Fatalf("live-key=%q err=%v want cold-overrun-live", string(got), err)
	}
}

func TestCaptureRecoverableRootSetLockingPublishPrepare_NoDeadlockWhenDurablePublishHeld(t *testing.T) {
	dir := t.TempDir()
	database, err := Open(Options{
		Dir:                    dir,
		Durability:             DurabilityWALOffRelaxed,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer closeNoErr(t, database)

	reachedContendedLock := make(chan struct{})
	var reachedOnce sync.Once
	restoreHook := registerRecoverableRootSetTryLockDurablePublishHook(func() {
		reachedOnce.Do(func() {
			close(reachedContendedLock)
		})
	})
	defer restoreHook()

	// Simulate a private grouped producer holding durablePublishMu while needing
	// nested publishPrepareMu admission; captureRecoverableRootSetLockingPublishPrepare
	// must never block on durablePublishMu while holding publishPrepareMu.
	database.durablePublishMu.Lock()
	durableHeld := true
	releaseDurable := func() {
		if durableHeld {
			durableHeld = false
			database.durablePublishMu.Unlock()
		}
	}
	defer releaseDurable()

	captureDone := make(chan error, 1)
	go func() {
		database.maintenanceMu.Lock()
		defer database.maintenanceMu.Unlock()
		set, err := database.captureRecoverableRootSetLockingPublishPrepare(context.Background())
		if err != nil {
			captureDone <- err
			return
		}
		database.publishPrepareMu.Unlock()
		set.Release()
		captureDone <- nil
	}()

	select {
	case <-reachedContendedLock:
	case <-time.After(5 * time.Second):
		releaseDurable()
		<-captureDone
		t.Fatal("captureRecoverableRootSetLockingPublishPrepare did not reach contested durablePublishMu")
	}

	nestedDone := make(chan struct{})
	go func() {
		database.publishPrepareMu.RLockNested()
		database.publishPrepareMu.RUnlock()
		close(nestedDone)
	}()

	select {
	case <-nestedDone:
	case <-time.After(5 * time.Second):
		releaseDurable()
		<-nestedDone
		<-captureDone
		t.Fatal("nested publishPrepareMu admission deadlocked while durablePublishMu was held")
	}

	releaseDurable()

	select {
	case err := <-captureDone:
		if err != nil {
			t.Fatalf("captureRecoverableRootSetLockingPublishPrepare: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("captureRecoverableRootSetLockingPublishPrepare timed out after durablePublishMu release")
	}
}

func TestLockDurablePublishContext_CancelsPromptlyWhenContended(t *testing.T) {
	dir := t.TempDir()
	database, err := Open(Options{
		Dir:                    dir,
		Durability:             DurabilityWALOffRelaxed,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer closeNoErr(t, database)

	database.durablePublishMu.Lock()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	start := time.Now()
	if database.lockDurablePublishContext(ctx) {
		database.durablePublishMu.Unlock()
		t.Fatal("expected lockDurablePublishContext to fail when ctx cancels while lock is held")
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		database.durablePublishMu.Unlock()
		t.Fatalf("lockDurablePublishContext blocked %v after ctx cancellation", elapsed)
	}
	database.durablePublishMu.Unlock()

	// Ensure the abandoned waiter releases durablePublishMu cleanly so a
	// subsequent acquisition succeeds promptly.
	reacquireCtx, cancel2 := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel2()
	if !database.lockDurablePublishContext(reacquireCtx) {
		t.Fatal("expected lockDurablePublishContext to succeed after holder unlocked")
	}
	database.durablePublishMu.Unlock()
}

func TestCaptureRecoverableRootSetLockingPublishPrepare_WaitsForSlowPublisherWithoutStaleAbort(t *testing.T) {
	dir := t.TempDir()
	database, err := Open(Options{
		Dir:                    dir,
		Durability:             DurabilityWALOffRelaxed,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer closeNoErr(t, database)

	reachedContendedLock := make(chan struct{})
	var reachedOnce sync.Once
	restoreHook := registerRecoverableRootSetTryLockDurablePublishHook(func() {
		reachedOnce.Do(func() {
			close(reachedContendedLock)
		})
	})
	defer restoreHook()

	database.durablePublishMu.Lock()
	durableHeld := true
	releaseDurable := func() {
		if durableHeld {
			durableHeld = false
			database.durablePublishMu.Unlock()
		}
	}
	defer releaseDurable()

	captureDone := make(chan error, 1)
	go func() {
		database.maintenanceMu.Lock()
		defer database.maintenanceMu.Unlock()
		set, err := database.captureRecoverableRootSetLockingPublishPrepare(context.Background())
		if err != nil {
			captureDone <- err
			return
		}
		database.publishPrepareMu.Unlock()
		set.Release()
		captureDone <- nil
	}()

	select {
	case <-reachedContendedLock:
	case <-time.After(5 * time.Second):
		releaseDurable()
		<-captureDone
		t.Fatal("capture did not reach contested durablePublishMu")
	}

	// Hold durablePublishMu well past 8x1ms to prove mutex contention waits for
	// the publisher rather than burning the root-drift retry budget.
	time.Sleep(50 * time.Millisecond)
	releaseDurable()

	select {
	case err := <-captureDone:
		if err != nil {
			t.Fatalf("capture failed while waiting on slow publisher: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("capture timed out after slow publisher released durablePublishMu")
	}
}

func TestCaptureRecoverableRootSetLockingPublishPrepare_CancelsWhileReaderHoldsGate(t *testing.T) {
	dir := t.TempDir()
	database, err := Open(Options{
		Dir:                    dir,
		Durability:             DurabilityWALOffRelaxed,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer closeNoErr(t, database)

	// Hold a read slot on publishPrepareMu so exclusive gate acquisition blocks.
	database.publishPrepareMu.RLock()
	readerHeld := true
	releaseReader := func() {
		if readerHeld {
			readerHeld = false
			database.publishPrepareMu.RUnlock()
		}
	}
	defer releaseReader()

	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel()

	start := time.Now()
	database.maintenanceMu.Lock()
	set, capErr := database.captureRecoverableRootSetLockingPublishPrepare(ctx)
	database.maintenanceMu.Unlock()
	if set != nil {
		database.publishPrepareMu.Unlock()
		set.Release()
		t.Fatal("expected captureRecoverableRootSetLockingPublishPrepare to cancel while reader held gate")
	}
	if !errors.Is(capErr, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded, got %v", capErr)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("capture blocked %v after context deadline", elapsed)
	}

	// Verify writerWaiting was cleaned up so fresh readers are not blocked while
	// the existing reader still holds the gate.
	readerDone := make(chan struct{})
	go func() {
		database.publishPrepareMu.RLock()
		database.publishPrepareMu.RUnlock()
		close(readerDone)
	}()
	select {
	case <-readerDone:
	case <-time.After(2 * time.Second):
		releaseReader()
		<-readerDone
		t.Fatal("fresh reader blocked after cancelled LockContext waiter")
	}
	releaseReader()
}

func TestValueLogGC_PostScanCancellationReturnsContextError(t *testing.T) {
	dir := t.TempDir()
	opts := leafGenerationPackPublicationTestOptions(dir)
	opts.CommandWAL = true
	opts.Durability = DurabilityDurable
	database, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer closeNoErr(t, database)

	livePtr := appendPointersInNewSegment(t, database.dir, 0, 1, 10_000, 1, func(int) []byte {
		return []byte("cancel-live-payload")
	})[0]
	appendPointersInNewSegment(t, database.dir, 0, 2, 20_000, 1, func(int) []byte {
		return []byte("cancel-active-payload")
	})
	if err := database.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}
	setValueLogPointer(t, database, []byte("k1"), livePtr)
	if err := database.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	if l := database.valueLogSegmentLedger(); l != nil {
		l.invalidate()
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var hookFired atomic.Bool
	// Cancel during the cold ref scan so post-scan seed wait returns false and
	// ValueLogGC must immediately return context.Canceled instead of blocking on
	// publishPrepareMu or returning a nil-error AbortedStaleScan.
	restore := registerScanValueLogRefCountsHook(func() {
		hookFired.Store(true)
		cancel()
	})
	defer restore()

	_, gcErr := database.ValueLogGC(ctx, ValueLogGCOptions{})
	if !hookFired.Load() {
		t.Fatal("expected cold ref scan hook to fire")
	}
	if !errors.Is(gcErr, context.Canceled) {
		t.Fatalf("expected context.Canceled on post-scan cancellation, got %v", gcErr)
	}
}

func TestValueLogGC_FinalRevalidateContentionReclaimsWithoutRescan(t *testing.T) {
	dir := t.TempDir()
	opts := leafGenerationPackPublicationTestOptions(dir)
	opts.CommandWAL = true
	opts.Durability = DurabilityDurable
	database, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer closeNoErr(t, database)

	appendPointersInNewSegment(t, database.dir, 0, 1, 10_000, 2, func(i int) []byte {
		return []byte(fmt.Sprintf("final-contend-dead-%d", i))
	})
	deadPath := filepath.Join(ValueLogDirPath(database.dir), "value-l0-000001.log")
	livePtr := appendPointersInNewSegment(t, database.dir, 0, 2, 20_000, 1, func(int) []byte {
		return []byte("final-contend-live")
	})[0]
	appendPointersInNewSegment(t, database.dir, 0, 3, 30_000, 1, func(int) []byte {
		return []byte("final-contend-active")
	})
	if err := database.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}
	setValueLogPointer(t, database, []byte("live-key"), livePtr)
	if err := database.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	if l := database.valueLogSegmentLedger(); l != nil {
		l.invalidate()
	}

	var refScans atomic.Int64
	restoreScan := registerScanValueLogRefCountsHook(func() {
		refScans.Add(1)
	})
	defer restoreScan()

	// Hold durablePublishMu transiently right before final pre-MarkZombie
	// revalidation without advancing roots. ValueLogGC must wait on its FIFO
	// durable turn in-place and reclaim the dead segment without rescanning.
	var hookFired atomic.Bool
	durableReleased := make(chan struct{})
	database.testValueLogGCBeforeRevalidateHook = func() {
		if !hookFired.CompareAndSwap(false, true) {
			return
		}
		database.durablePublishMu.Lock()
		go func() {
			time.Sleep(25 * time.Millisecond)
			database.durablePublishMu.Unlock()
			close(durableReleased)
		}()
	}
	defer func() { database.testValueLogGCBeforeRevalidateHook = nil }()

	stats, gcErr := database.ValueLogGC(context.Background(), ValueLogGCOptions{})
	if hookFired.Load() {
		<-durableReleased
	}
	if gcErr != nil {
		t.Fatalf("ValueLogGC: %v", gcErr)
	}
	if !hookFired.Load() {
		t.Fatal("expected testValueLogGCBeforeRevalidateHook to fire")
	}
	if stats.SegmentsDeleted != 1 {
		t.Fatalf("SegmentsDeleted=%d want 1 (stats=%+v)", stats.SegmentsDeleted, stats)
	}
	if got := refScans.Load(); got != 1 {
		t.Fatalf("expected exactly 1 ref scan (in-place FIFO revalidation), got %d", got)
	}
	if _, err := os.Stat(deadPath); !os.IsNotExist(err) {
		t.Fatalf("dead segment %s still exists after ValueLogGC: err=%v", deadPath, err)
	}
}

func TestValueLogGC_FinalRevalidateContentionRechecksPendingAppendPin(t *testing.T) {
	dir := t.TempDir()
	opts := leafGenerationPackPublicationTestOptions(dir)
	opts.CommandWAL = true
	opts.Durability = DurabilityDurable
	database, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer closeNoErr(t, database)

	deadPtrs := appendPointersInNewSegment(t, database.dir, 0, 1, 10_000, 2, func(i int) []byte {
		return []byte(fmt.Sprintf("recheck-pin-dead-%d", i))
	})
	deadFileID := deadPtrs[0].FileID
	deadPath := filepath.Join(ValueLogDirPath(database.dir), "value-l0-000001.log")
	livePtr := appendPointersInNewSegment(t, database.dir, 0, 2, 20_000, 1, func(int) []byte {
		return []byte("recheck-pin-live")
	})[0]
	appendPointersInNewSegment(t, database.dir, 0, 3, 30_000, 1, func(int) []byte {
		return []byte("recheck-pin-active")
	})
	if err := database.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}
	setValueLogPointer(t, database, []byte("live-key"), livePtr)
	if err := database.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	if l := database.valueLogSegmentLedger(); l != nil {
		l.invalidate()
	}

	var refScans atomic.Int64
	restoreScan := registerScanValueLogRefCountsHook(func() {
		refScans.Add(1)
	})
	defer restoreScan()

	var inventoryRefreshes atomic.Int64
	origPostRefresh := valueLogGCPostRefreshCurrentSetNoRefresh
	valueLogGCPostRefreshCurrentSetNoRefresh = func(vm *valuelog.Manager) *valuelog.Set {
		inventoryRefreshes.Add(1)
		return origPostRefresh(vm)
	}
	defer func() { valueLogGCPostRefreshCurrentSetNoRefresh = origPostRefresh }()

	// Force final-revalidation contention so GC drops publishPrepareMu, then
	// pin deadFileID under shared prepare admission before releasing
	// durablePublishMu. GC must recheck candidate protection under the
	// reacquired gate without repeating vm.Refresh or a reachability scan,
	// and refrain from marking deadFileID zombie.
	var hookFired atomic.Bool
	pinInstalled := make(chan struct{})
	database.testValueLogGCBeforeRevalidateHook = func() {
		if !hookFired.CompareAndSwap(false, true) {
			return
		}
		database.durablePublishMu.Lock()
		go func() {
			defer close(pinInstalled)
			// Acquire nested prepare admission (matching a real publisher that
			// already holds durablePublishMu) once GC downgrades publishPrepareMu.
			database.publishPrepareMu.RLockNested()
			database.pendingValueLogAppendMu.Lock()
			if database.pendingValueLogAppendFileIDRefs == nil {
				database.pendingValueLogAppendFileIDRefs = make(map[uint32]int)
			}
			database.pendingValueLogAppendFileIDRefs[deadFileID]++
			database.pendingValueLogAppendMu.Unlock()
			database.publishPrepareMu.RUnlock()
			database.durablePublishMu.Unlock()
		}()
	}
	defer func() { database.testValueLogGCBeforeRevalidateHook = nil }()

	stats, gcErr := database.ValueLogGC(context.Background(), ValueLogGCOptions{})
	if hookFired.Load() {
		<-pinInstalled
	}
	if gcErr != nil {
		t.Fatalf("ValueLogGC with concurrent pending-append pin: %v", gcErr)
	}
	if !hookFired.Load() {
		t.Fatal("expected testValueLogGCBeforeRevalidateHook to fire")
	}
	if stats.SegmentsDeleted != 0 {
		t.Fatalf("SegmentsDeleted=%d want 0 while segment is pending-append pinned (stats=%+v)", stats.SegmentsDeleted, stats)
	}
	if got := refScans.Load(); got != 1 {
		t.Fatalf("expected 1 ref scan (recheck without rescan), got %d", got)
	}
	if got := inventoryRefreshes.Load(); got != 1 {
		t.Fatalf("expected 1 directory inventory refresh (recheck without extra vm.Refresh), got %d", got)
	}
	if _, err := os.Stat(deadPath); err != nil {
		t.Fatalf("pinned segment %s was deleted prematurely: %v", deadPath, err)
	}

	// Release the pending-append pin and verify a subsequent GC pass reclaims it.
	database.pendingValueLogAppendMu.Lock()
	delete(database.pendingValueLogAppendFileIDRefs, deadFileID)
	database.pendingValueLogAppendMu.Unlock()

	stats2, gcErr2 := database.ValueLogGC(context.Background(), ValueLogGCOptions{})
	if gcErr2 != nil {
		t.Fatalf("ValueLogGC after unpin: %v", gcErr2)
	}
	if stats2.SegmentsDeleted != 1 {
		t.Fatalf("SegmentsDeleted=%d want 1 after unpin (stats=%+v)", stats2.SegmentsDeleted, stats2)
	}
	if _, err := os.Stat(deadPath); !os.IsNotExist(err) {
		t.Fatalf("dead segment %s still exists after unpin + ValueLogGC: err=%v", deadPath, err)
	}
}

func TestDurablePublishGate_DeferOnPrivateBuildWakesQueuedGCWhenPrivateBuildTakesOwnership(t *testing.T) {
	var gate durablePublishGate

	// Ordinary publisher holds gate.
	gate.Lock()

	// Private build group queues ahead of GC while ordinary publisher holds gate.
	privAcquired := make(chan struct{})
	privRelease := make(chan struct{})
	privDone := make(chan struct{})
	go func() {
		defer close(privDone)
		gate.LockForPrivateBuild()
		close(privAcquired)
		<-privRelease
		gate.Unlock()
	}()

	// Wait until private build is queued in waiters.
	deadline := time.Now().Add(2 * time.Second)
	for {
		gate.mu.Lock()
		n := len(gate.waiters)
		gate.mu.Unlock()
		if n == 1 {
			break
		}
		if time.Now().After(deadline) {
			gate.Unlock()
			close(privRelease)
			<-privDone
			t.Fatal("private build did not queue on durablePublishGate")
		}
		time.Sleep(time.Millisecond)
	}

	// GC queues behind the private build with an unbounded background context.
	gcRes := make(chan bool, 1)
	go func() {
		gcRes <- gate.LockContextDeferOnPrivateBuild(context.Background())
	}()

	for {
		gate.mu.Lock()
		n := len(gate.waiters)
		gate.mu.Unlock()
		if n == 2 {
			break
		}
		if time.Now().After(deadline) {
			gate.Unlock()
			close(privRelease)
			<-privDone
			t.Fatal("GC did not queue behind private build on durablePublishGate")
		}
		time.Sleep(time.Millisecond)
	}

	// Ordinary publisher unlocks -> private build takes ownership and GC must
	// wake immediately returning false while the private build STILL holds gate.
	gate.Unlock()
	select {
	case <-privAcquired:
	case <-time.After(2 * time.Second):
		close(privRelease)
		<-privDone
		t.Fatal("private build did not acquire gate after ordinary unlock")
	}
	select {
	case got := <-gcRes:
		if got {
			gate.Unlock()
			close(privRelease)
			<-privDone
			t.Fatal("expected LockContextDeferOnPrivateBuild to return false when private build took ownership")
		}
	case <-time.After(2 * time.Second):
		close(privRelease)
		<-privDone
		t.Fatal("LockContextDeferOnPrivateBuild stalled behind private build")
	}

	// Direct attempt while private build holds gate must also return false immediately.
	if gate.LockContextDeferOnPrivateBuild(context.Background()) {
		gate.Unlock()
		close(privRelease)
		<-privDone
		t.Fatal("expected LockContextDeferOnPrivateBuild to return false while private build holds gate")
	}

	close(privRelease)
	<-privDone

	// Once private build releases, LockContextDeferOnPrivateBuild succeeds cleanly.
	if !gate.LockContextDeferOnPrivateBuild(context.Background()) {
		t.Fatal("expected LockContextDeferOnPrivateBuild to succeed after private build released")
	}
	gate.Unlock()
}

func TestValueLogGC_FinalRevalidateRootDriftRetriesAndReclaims(t *testing.T) {
	dir := t.TempDir()
	opts := leafGenerationPackPublicationTestOptions(dir)
	opts.CommandWAL = true
	opts.Durability = DurabilityDurable
	database, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer closeNoErr(t, database)

	appendPointersInNewSegment(t, database.dir, 0, 1, 10_000, 2, func(i int) []byte {
		return []byte(fmt.Sprintf("drift-retry-dead-%d", i))
	})
	deadPath := filepath.Join(ValueLogDirPath(database.dir), "value-l0-000001.log")
	livePtr := appendPointersInNewSegment(t, database.dir, 0, 2, 20_000, 1, func(int) []byte {
		return []byte("drift-retry-live")
	})[0]
	appendPointersInNewSegment(t, database.dir, 0, 3, 30_000, 1, func(int) []byte {
		return []byte("drift-retry-active")
	})
	if err := database.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}
	setValueLogPointer(t, database, []byte("live-key"), livePtr)
	if err := database.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	// Invalidate the ledger so GC uses the cold-scan path where durablePublishMu
	// is released across the reachability scan and re-checked at final validation.
	if l := database.valueLogSegmentLedger(); l != nil {
		l.invalidate()
	}

	// On the first final-revalidation attempt, launch a real serialized batch
	// (batch.go:733) while GC holds publishPrepareMu. The serialized batch
	// acquires durablePublishMu and blocks on RLockNested; when GC sees durable
	// contention and drops publishPrepareMu to wait on its FIFO turn, the
	// serialized batch completes its commit (advancing CommitSeq) before GC
	// revalidates. With maxStaleRetries > 0, GC must observe drift (hookCalls >= 2),
	// retry capture and classification, and reclaim deadPath instead of deferring.
	var hookCalls atomic.Int64
	writerDone := make(chan error, 1)
	database.testValueLogGCBeforeRevalidateHook = func() {
		if hookCalls.Add(1) != 1 {
			return
		}
		go func() {
			b := database.NewBatch().(*Batch)
			err := b.Set([]byte("concurrent-drift-key"), []byte("concurrent-drift-val"))
			if err == nil {
				var intent *commandWALBatchIntent
				intent, err = database.prepareRawKVCommandWALIntent(b, true)
				if err == nil {
					defer releaseUnassignedCommandWALIntent(intent)
					err = b.writeSerialized(true, intent, 0, nil)
				}
			}
			_ = b.Close()
			writerDone <- err
		}()
		// Wait until the serialized batch holds durablePublishMu before returning
		// so final revalidation deterministically hits durable contention.
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			database.durablePublishMu.mu.Lock()
			held := database.durablePublishMu.locked
			database.durablePublishMu.mu.Unlock()
			if held {
				return
			}
			time.Sleep(time.Millisecond)
		}
	}
	defer func() { database.testValueLogGCBeforeRevalidateHook = nil }()

	stats, gcErr := database.ValueLogGC(context.Background(), ValueLogGCOptions{
		maxStaleRetries: compactStorageValueLogGCMaxStaleRetries,
	})
	if hookCalls.Load() > 0 {
		if wErr := <-writerDone; wErr != nil {
			t.Fatalf("concurrent SetSync: %v", wErr)
		}
	}
	if gcErr != nil {
		t.Fatalf("ValueLogGC failed after single overlapping commit during final validation: %v (stats=%+v)", gcErr, stats)
	}
	if got := hookCalls.Load(); got < 2 {
		t.Fatalf("expected final-validation drift retry (hookCalls >= 2), got %d", got)
	}
	if stats.SegmentsDeleted != 1 {
		t.Fatalf("SegmentsDeleted=%d want 1 (stats=%+v)", stats.SegmentsDeleted, stats)
	}
	if _, err := os.Stat(deadPath); !os.IsNotExist(err) {
		t.Fatalf("dead segment %s still exists after ValueLogGC retry: err=%v", deadPath, err)
	}
}

func TestValueLogGC_WarmLedgerKeepsDurableTurnThroughFinalValidation(t *testing.T) {
	dir := t.TempDir()
	opts := leafGenerationPackPublicationTestOptions(dir)
	opts.CommandWAL = true
	opts.Durability = DurabilityDurable
	database, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer closeNoErr(t, database)

	appendPointersInNewSegment(t, database.dir, 0, 1, 10_000, 2, func(i int) []byte {
		return []byte(fmt.Sprintf("warm-turn-dead-%d", i))
	})
	deadPath := filepath.Join(ValueLogDirPath(database.dir), "value-l0-000001.log")
	livePtr := appendPointersInNewSegment(t, database.dir, 0, 2, 20_000, 1, func(int) []byte {
		return []byte("warm-turn-live")
	})[0]
	appendPointersInNewSegment(t, database.dir, 0, 3, 30_000, 1, func(int) []byte {
		return []byte("warm-turn-active")
	})
	if err := database.RefreshValueLogSet(); err != nil {
		t.Fatalf("RefreshValueLogSet: %v", err)
	}
	setValueLogPointer(t, database, []byte("live-key"), livePtr)
	if err := database.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	if _, err := database.ValueLogGC(context.Background(), ValueLogGCOptions{DryRun: true}); err != nil {
		t.Fatalf("warm ValueLogGC(DryRun): %v", err)
	}

	var refScans atomic.Int64
	restoreScan := registerScanValueLogRefCountsHook(func() {
		refScans.Add(1)
	})
	defer restoreScan()

	var statUnderDurable atomic.Int64
	var gcEnteredMarkZombie atomic.Bool
	database.testValueLogGCMarkZombieHook = func(uint32) error {
		gcEnteredMarkZombie.Store(true)
		return nil
	}
	defer func() { database.testValueLogGCMarkZombieHook = nil }()

	fileSizeHook.mu.Lock()
	origFileSizeHook := fileSizeHook.fn
	fileSizeHook.fn = func(uint32) {
		if gcEnteredMarkZombie.Load() {
			return
		}
		database.durablePublishMu.mu.Lock()
		held := database.durablePublishMu.locked
		database.durablePublishMu.mu.Unlock()
		if held {
			statUnderDurable.Add(1)
		}
	}
	fileSizeHook.mu.Unlock()
	defer func() {
		fileSizeHook.mu.Lock()
		fileSizeHook.fn = origFileSizeHook
		fileSizeHook.mu.Unlock()
	}()

	// Launch a serialized publisher while warm-ledger GC is classifying
	// candidates; because warm GC retains its durable turn through final
	// validation, the publisher must queue behind GC rather than taking
	// durablePublishMu and forcing a reclassification or stale deferral.
	var hookCalls atomic.Int64
	var observedWaiter atomic.Bool
	writerDone := make(chan error, 1)
	database.testValueLogGCBeforeRevalidateHook = func() {
		if hookCalls.Add(1) != 1 {
			return
		}
		go func() {
			b := database.NewBatch().(*Batch)
			err := b.Set([]byte("queued-behind-warm-gc"), []byte("val"))
			if err == nil {
				var intent *commandWALBatchIntent
				intent, err = database.prepareRawKVCommandWALIntent(b, true)
				if err == nil {
					defer releaseUnassignedCommandWALIntent(intent)
					err = b.writeSerialized(true, intent, 0, nil)
				}
			}
			_ = b.Close()
			writerDone <- err
		}()
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			database.durablePublishMu.mu.Lock()
			held := database.durablePublishMu.locked
			waiters := len(database.durablePublishMu.waiters)
			database.durablePublishMu.mu.Unlock()
			if held && waiters > 0 {
				observedWaiter.Store(true)
				return
			}
			time.Sleep(time.Millisecond)
		}
	}
	defer func() { database.testValueLogGCBeforeRevalidateHook = nil }()

	stats, gcErr := database.ValueLogGC(context.Background(), ValueLogGCOptions{})
	if hookCalls.Load() > 0 {
		if wErr := <-writerDone; wErr != nil {
			t.Fatalf("queued serialized writer: %v", wErr)
		}
	}
	if gcErr != nil {
		t.Fatalf("warm-ledger ValueLogGC failed with queued publisher: %v (stats=%+v)", gcErr, stats)
	}
	if !observedWaiter.Load() {
		t.Fatal("expected warm-ledger GC hook to observe a queued publisher waiting on durablePublishMu")
	}
	if got := hookCalls.Load(); got != 1 {
		t.Fatalf("expected single warm-ledger validation pass without reclassification/retry, got %d", got)
	}
	if got := refScans.Load(); got != 0 {
		t.Fatalf("expected 0 cold ref scans on warm-ledger GC, got %d", got)
	}
	if got := statUnderDurable.Load(); got != 0 {
		t.Fatalf("expected 0 fileSize/os.Stat calls while durablePublishMu was held, got %d", got)
	}
	if stats.SegmentsDeleted != 1 {
		t.Fatalf("SegmentsDeleted=%d want 1 (stats=%+v)", stats.SegmentsDeleted, stats)
	}
	if _, err := os.Stat(deadPath); !os.IsNotExist(err) {
		t.Fatalf("dead segment %s still exists after warm-ledger ValueLogGC: err=%v", deadPath, err)
	}
}
