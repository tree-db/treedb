package db

import (
	"context"
	"sync"
	"testing"
	"time"
)

// TestVacuumCoordinatorDrain_NoDeadlockWithWritersWaitingOnWriteMu verifies
// that callers waiting on writeMu do not hold a root-publication BuilderToken.
// Previously, writeSerializedAttempt, drainAllTwigDeltasLocked,
// acquireCommandWALPublicationBuilderV1, and beginRootPublicationBuildGroup
// acquired BuilderToken before writeMu.Lock(), inverting against online
// vacuum's fenced cutover (writeMu held -> Coordinator.Drain(ctx) waiting for
// activeBuilders == 0).
func TestVacuumCoordinatorDrain_NoDeadlockWithWritersWaitingOnWriteMu(t *testing.T) {
	t.Run("writeSerializedAttempt", func(t *testing.T) {
		runDrainNoDeadlockSubtest(t, func(t *testing.T, d *DB) func() error {
			b := d.NewBatch().(*Batch)
			t.Cleanup(func() { _ = b.Close() })
			if err := b.Set([]byte("blocked-key"), []byte("blocked-val")); err != nil {
				t.Fatalf("Set: %v", err)
			}
			return func() error {
				d.teardownMu.RLock()
				defer d.teardownMu.RUnlock()
				return b.writeSerializedAttempt(false, nil, 0, nil)
			}
		})
	})

	t.Run("acquireCommandWALPublicationBuilderV1", func(t *testing.T) {
		runDrainNoDeadlockSubtest(t, func(_ *testing.T, d *DB) func() error {
			return func() error {
				d.teardownMu.RLock()
				defer d.teardownMu.RUnlock()
				builder, err := d.acquireCommandWALPublicationBuilderV1()
				if err != nil {
					return err
				}
				d.writeMu.Unlock()
				if builder != nil {
					builder.Release()
				}
				return nil
			}
		})
	})

	t.Run("beginRootPublicationBuildGroup", func(t *testing.T) {
		runDrainNoDeadlockSubtest(t, func(_ *testing.T, d *DB) func() error {
			return func() error {
				group, err := d.BeginRootPublicationBuildGroup()
				if err != nil {
					return err
				}
				return group.Close()
			}
		})
	})

	t.Run("drainAllTwigDeltasLocked", func(t *testing.T) {
		_, _, d, leafLog, _ := openBloatedDirtyTwigDBWithDelay(t, false, 100*time.Millisecond)
		defer func() {
			if leafLog != nil {
				d.SetLeafPageLog(nil)
				_ = leafLog.Close()
			}
			_ = d.Close()
		}()
		assertDrainCompletesWhileCallerWaitsOnWriteMu(t, d, func() error {
			d.maintenanceMu.Lock()
			defer d.maintenanceMu.Unlock()
			return d.drainAllTwigDeltasLocked(context.Background())
		})
	})
}

func runDrainNoDeadlockSubtest(t *testing.T, setup func(t *testing.T, d *DB) func() error) {
	t.Helper()
	dir := t.TempDir()
	enableCommandWALFormat(t, dir)
	d, err := Open(Options{
		Dir:                       dir,
		CommandWAL:                true,
		DisableBackgroundPrune:    true,
		rootPublicationFixedDelay: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()
	run := setup(t, d)
	assertDrainCompletesWhileCallerWaitsOnWriteMu(t, d, run)
}

func assertDrainCompletesWhileCallerWaitsOnWriteMu(t *testing.T, d *DB, runBlocked func() error) {
	t.Helper()
	// Enqueue one non-sync commit so the coordinator has pending debt to drain.
	if err := d.Set([]byte("pending-key"), []byte("pending-val")); err != nil {
		t.Fatalf("seed pending Set: %v", err)
	}
	if d.rootPublication == nil || d.rootPublication.coordinator == nil {
		t.Fatal("missing root publication coordinator")
	}

	// Mirror vacuumIndexOnlineRebuildV1's fenced cutover: acquire writeMu then
	// durablePublishMu so pending debt stays pinned until right before Drain.
	d.writeMu.Lock()
	writeHeld := true
	defer func() {
		if writeHeld {
			d.writeMu.Unlock()
		}
	}()
	d.durablePublishMu.Lock()
	durableHeld := true
	defer func() {
		if durableHeld {
			d.durablePublishMu.Unlock()
		}
	}()

	if stats := d.rootPublication.coordinator.Stats(); stats.PendingCommits == 0 {
		t.Fatalf("expected pending publication debt before Drain, got %+v", stats)
	}

	// Synchronize deterministically right at the writeMu.Lock() boundary.
	atWriteMu := make(chan struct{})
	var once sync.Once
	d.testBeforeWriteMuLockHook = func() {
		once.Do(func() { close(atWriteMu) })
	}
	defer func() { d.testBeforeWriteMuLockHook = nil }()

	done := make(chan error, 1)
	go func() {
		done <- runBlocked()
	}()

	select {
	case <-atWriteMu:
	case <-time.After(2 * time.Second):
		t.Fatal("caller did not reach writeMu.Lock() boundary")
	}

	stats := d.rootPublication.coordinator.Stats()
	if stats.ActiveBuilders != 0 {
		t.Fatalf("caller at writeMu pinned ActiveBuilders=%d, want 0", stats.ActiveBuilders)
	}
	if stats.PendingCommits == 0 {
		t.Fatalf("expected pending publication debt when calling Drain, got %+v", stats)
	}

	// Release durablePublishMu only (matching vacuum_online.go:1799) and drain.
	durableHeld = false
	d.durablePublishMu.Unlock()

	drainCtx, drainCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer drainCancel()
	if err := d.rootPublication.coordinator.Drain(drainCtx); err != nil {
		t.Fatalf("Coordinator.Drain deadlocked while caller waited on writeMu: %v", err)
	}

	writeHeld = false
	d.writeMu.Unlock()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("blocked caller returned error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("blocked caller did not complete after writeMu release")
	}
}

// TestAcquireWriteMuAndBuilder_ReleasesWriteMuDuringCoordinatorWait verifies
// that acquireWriteMuAndRootPublicationBuilderV1 releases writeMu while
// waiting on coordinator builder admission (so Publish/Prepare cannot deadlock
// against a callback taking writeMu).
func TestAcquireWriteMuAndBuilder_ReleasesWriteMuDuringCoordinatorWait(t *testing.T) {
	dir := t.TempDir()
	enableCommandWALFormat(t, dir)
	d, err := Open(Options{
		Dir:                       dir,
		CommandWAL:                true,
		DisableBackgroundPrune:    true,
		rootPublicationFixedDelay: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	if err := d.Set([]byte("seed"), []byte("1")); err != nil {
		t.Fatalf("seed Set: %v", err)
	}
	targetSeq := d.State().CommitSeq

	// Hold durablePublishMu so Coordinator Prepare stays in c.preparing == true.
	d.durablePublishMu.Lock()
	durableHeld := true
	defer func() {
		if durableHeld {
			d.durablePublishMu.Unlock()
		}
	}()

	waitDone := make(chan error, 1)
	go func() {
		waitDone <- d.rootPublication.coordinator.WaitThrough(context.Background(), targetSeq)
	}()

	// Wait until TryAcquireBuilder confirms admission must wait (c.preparing).
	deadline := time.Now().Add(2 * time.Second)
	for {
		tok, waitCh, err := d.rootPublication.coordinator.TryAcquireBuilder()
		if err != nil {
			t.Fatalf("TryAcquireBuilder: %v", err)
		}
		if tok == nil && waitCh != nil {
			break
		}
		if tok != nil {
			tok.Release()
		}
		if time.Now().After(deadline) {
			t.Fatal("coordinator did not enter preparing wait state")
		}
		time.Sleep(1 * time.Millisecond)
	}

	atWriteMu := make(chan struct{})
	secondAttempt := make(chan struct{})
	var mu sync.Mutex
	attempts := 0
	d.testBeforeWriteMuLockHook = func() {
		mu.Lock()
		attempts++
		n := attempts
		mu.Unlock()
		if n == 1 {
			close(atWriteMu)
		} else if n == 2 {
			close(secondAttempt)
		}
	}
	defer func() { d.testBeforeWriteMuLockHook = nil }()

	acquireDone := make(chan error, 1)
	go func() {
		_, builder, err := d.acquireWriteMuAndRootPublicationBuilderV1(
			context.Background(), true, d.checkWriteAdmissionLocked, nil,
		)
		if err != nil {
			acquireDone <- err
			return
		}
		d.writeMu.Unlock()
		if builder != nil {
			builder.Release()
		}
		acquireDone <- nil
	}()

	select {
	case <-atWriteMu:
	case <-time.After(2 * time.Second):
		t.Fatal("acquireWriteMuAndRootPublicationBuilderV1 did not reach writeMu.Lock()")
	}

	// Prove writeMu is NOT held while waiting on coordinator admission.
	time.Sleep(10 * time.Millisecond)
	if !d.writeMu.TryLock() {
		t.Fatal("acquireWriteMuAndRootPublicationBuilderV1 held writeMu while waiting on coordinator")
	}
	d.writeMu.Unlock()

	select {
	case err := <-acquireDone:
		t.Fatalf("acquireWriteMuAndRootPublicationBuilderV1 returned early while preparing: %v", err)
	default:
	}

	durableHeld = false
	d.durablePublishMu.Unlock()

	select {
	case <-secondAttempt:
	case <-time.After(2 * time.Second):
		t.Fatal("acquireWriteMuAndRootPublicationBuilderV1 did not retry after waitCh closed")
	}

	select {
	case err := <-acquireDone:
		if err != nil {
			t.Fatalf("acquireWriteMuAndRootPublicationBuilderV1: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("acquireWriteMuAndRootPublicationBuilderV1 did not finish after Prepare unblocked")
	}

	if err := <-waitDone; err != nil {
		t.Fatalf("WaitThrough: %v", err)
	}
}
