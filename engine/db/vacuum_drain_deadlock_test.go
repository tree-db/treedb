package db

import (
	"context"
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
		_, _, d, leafLog, _ := openBloatedDirtyTwigDB(t, false)
		d.rootPublicationFixedDelay = 100 * time.Millisecond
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
	// Hold writeMu exclusively (simulating vacuumIndexOnlineRebuildV1's fenced
	// cutover after releasing durablePublishMu) while a concurrent caller
	// blocks on writeMu.Lock().
	d.writeMu.Lock()
	writeHeld := true
	defer func() {
		if writeHeld {
			d.writeMu.Unlock()
		}
	}()

	entered := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		close(entered)
		done <- runBlocked()
	}()
	<-entered
	// Give the goroutine time to enter the target path and block on writeMu.
	time.Sleep(30 * time.Millisecond)

	if got := d.rootPublication.coordinator.Stats().ActiveBuilders; got != 0 {
		t.Fatalf("caller blocked on writeMu pinned ActiveBuilders=%d, want 0", got)
	}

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
