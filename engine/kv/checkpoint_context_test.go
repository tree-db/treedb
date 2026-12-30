package kv

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestCheckpointContextCancelsWhileLifecycleLocked(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	// Hold lifecycleMu exclusively (simulating Close) and verify both
	// CheckpointContext and checkpointContextNoAutoVacuum honor deadlines.
	d.lifecycleMu.Lock()

	ctx1, cancel1 := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel1()
	done1 := make(chan error, 1)
	go func() { done1 <- d.CheckpointContext(ctx1) }()
	select {
	case err := <-done1:
		if !errors.Is(err, context.DeadlineExceeded) {
			d.lifecycleMu.Unlock()
			t.Fatalf("expected DeadlineExceeded from CheckpointContext while lifecycleMu held, got %v", err)
		}
	case <-time.After(2 * time.Second):
		d.lifecycleMu.Unlock()
		t.Fatal("CheckpointContext blocked on lifecycleMu after deadline")
	}

	ctx2, cancel2 := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel2()
	done2 := make(chan error, 1)
	go func() { done2 <- d.checkpointContextNoAutoVacuum(ctx2) }()
	select {
	case err := <-done2:
		if !errors.Is(err, context.DeadlineExceeded) {
			d.lifecycleMu.Unlock()
			t.Fatalf("expected DeadlineExceeded from checkpointContextNoAutoVacuum while lifecycleMu held, got %v", err)
		}
	case <-time.After(2 * time.Second):
		d.lifecycleMu.Unlock()
		t.Fatal("checkpointContextNoAutoVacuum blocked on lifecycleMu after deadline")
	}

	d.lifecycleMu.Unlock()
}

func TestMaybeReclaimPrivateCOWValueLogAtCheckpointContextHonorsCanceledCtx(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := d.maybeReclaimPrivateCOWValueLogAtCheckpointContext(canceled); err != nil {
		t.Fatalf("expected nil from canceled optional post-checkpoint reclamation, got %v", err)
	}
}
