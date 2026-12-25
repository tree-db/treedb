package db

import (
	"context"
	"sync/atomic"
	"testing"
)

func TestObservePublishedWriteBytes_SkipsObserverForMaintenanceCommits(t *testing.T) {
	var db DB
	var observed atomic.Int64
	db.SetWriteVolumeObserver(func(delta int64) {
		observed.Add(delta)
	})

	db.observePublishedWriteBytes(4096, false)
	if got := db.PublishedWriteBytes(); got != 4096 {
		t.Fatalf("PublishedWriteBytes after foreground = %d, want 4096", got)
	}
	if got := observed.Load(); got != 4096 {
		t.Fatalf("observer bytes after foreground = %d, want 4096", got)
	}

	// Maintenance rewrites (privateCOWRewrite) still advance PublishedWriteBytes
	// for clean-latch invalidation, but must not notify writeVolumeObserver.
	db.observePublishedWriteBytes(8192, true)
	if got := db.PublishedWriteBytes(); got != 12288 {
		t.Fatalf("PublishedWriteBytes after maintenance = %d, want 12288", got)
	}
	if got := observed.Load(); got != 4096 {
		t.Fatalf("observer bytes after maintenance = %d, want 4096 (unchanged)", got)
	}
}

func TestStorageMaintenanceHooks_WakeObserverOnRegistrationAndDirtyNotify(t *testing.T) {
	var db DB
	var wakes atomic.Int64
	db.SetStorageMaintenanceWakeObserver(func() {
		wakes.Add(1)
	})

	epoch0 := db.StorageMaintenanceCoordinatorEpoch()
	unregCoord := db.RegisterStorageMaintenanceCoordinatorHook("coord", StorageMaintenanceCoordinatorHook{
		HasDirtyState: func() bool { return true },
	})
	if wakes.Load() != 1 || db.StorageMaintenanceCoordinatorEpoch() <= epoch0 {
		t.Fatalf("expected wake=1 and epoch bump on coordinator hook registration, got wakes=%d epoch=%d",
			wakes.Load(), db.StorageMaintenanceCoordinatorEpoch())
	}

	epoch1 := db.StorageMaintenanceCoordinatorEpoch()
	db.NotifyStorageMaintenanceDirty()
	if wakes.Load() != 2 || db.StorageMaintenanceCoordinatorEpoch() <= epoch1 {
		t.Fatalf("expected wake=2 and epoch bump on NotifyStorageMaintenanceDirty, got wakes=%d epoch=%d",
			wakes.Load(), db.StorageMaintenanceCoordinatorEpoch())
	}

	epoch2 := db.StorageMaintenanceCoordinatorEpoch()
	unregLegacy := db.RegisterStorageMaintenanceHook("legacy", func(_ context.Context) (bool, error) {
		return false, nil
	})
	if wakes.Load() != 3 || db.StorageMaintenanceCoordinatorEpoch() <= epoch2 {
		t.Fatalf("expected wake=3 and epoch bump on legacy hook registration, got wakes=%d epoch=%d",
			wakes.Load(), db.StorageMaintenanceCoordinatorEpoch())
	}

	unregCoord()
	unregLegacy()
	db.SetStorageMaintenanceWakeObserver(nil)
	db.NotifyStorageMaintenanceDirty()
	if wakes.Load() != 3 {
		t.Fatalf("expected cleared observer not to fire, got wakes=%d", wakes.Load())
	}
}
