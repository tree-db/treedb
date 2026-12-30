package caching

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

type fakeContextCheckpointBackend struct {
	BackendDB
	gotCtx atomic.Pointer[context.Context]
	err    error
}

func (b *fakeContextCheckpointBackend) CheckpointContext(ctx context.Context) error {
	b.gotCtx.Store(&ctx)
	return b.err
}

type fakeLegacyCheckpointBackend struct {
	BackendDB
	called atomic.Bool
	err    error
}

func (b *fakeLegacyCheckpointBackend) Checkpoint() error {
	b.called.Store(true)
	return b.err
}

func TestBackendSyncBoundaryContextForwardsAndFallsBack(t *testing.T) {
	type key struct{}
	ctx := context.WithValue(context.Background(), key{}, "marker")
	fb := &fakeContextCheckpointBackend{err: context.DeadlineExceeded}
	if err := backendSyncBoundaryContext(ctx, fb); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded from context checkpointer, got %v", err)
	}
	got := fb.gotCtx.Load()
	if got == nil || (*got).Value(key{}) != "marker" {
		t.Fatalf("expected context forwarded to CheckpointContext, got %v", got)
	}

	// Legacy backend without CheckpointContext still works.
	lb := &fakeLegacyCheckpointBackend{}
	if err := backendSyncBoundaryContext(ctx, lb); err != nil {
		t.Fatalf("legacy backendSyncBoundaryContext: %v", err)
	}
	if !lb.called.Load() {
		t.Fatal("expected legacy Checkpoint() fallback to be called")
	}

	// Pre-canceled context returns immediately without calling legacy Checkpoint().
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	lb2 := &fakeLegacyCheckpointBackend{}
	if err := backendSyncBoundaryContext(canceled, lb2); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected Canceled for pre-canceled ctx, got %v", err)
	}
	if lb2.called.Load() {
		t.Fatal("expected legacy Checkpoint() not to be called when ctx is already canceled")
	}
}

func TestRunWithBackendMaintenanceOptionsCancelsWhileActive(t *testing.T) {
	db := &DB{}
	db.maintenanceActive.Store(true)
	defer db.maintenanceActive.Store(false)

	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- db.runWithBackendMaintenanceOptions(backendMaintenanceOptions{
			ctx:            ctx,
			skipCheckpoint: true,
		}, nil)
	}()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected DeadlineExceeded while maintenanceActive is true, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("runWithBackendMaintenanceOptions blocked after context deadline")
	}
}

func TestRefreshCOWNoWALCheckpointFallbackContextCancelsWhileMaintenanceActive(t *testing.T) {
	db := &DB{cow: &cowCache{}}
	db.maintenanceActive.Store(true)
	defer db.maintenanceActive.Store(false)

	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := db.RefreshCOWNoWALCheckpointFallbackContext(ctx)
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected DeadlineExceeded while maintenanceActive is true, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("RefreshCOWNoWALCheckpointFallbackContext blocked after context deadline")
	}
}
