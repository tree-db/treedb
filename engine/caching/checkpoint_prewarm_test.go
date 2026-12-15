package caching

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

type prewarmSpyBackend struct {
	*MockBackend
	called  chan struct{}
	entered chan struct{}
	unblock chan struct{}
	calls   atomic.Int32
	err     error
}

func (b *prewarmSpyBackend) PrepareFixedWALCheckpointReserve() error {
	if b.calls.Add(1) == 1 && b.called != nil {
		close(b.called)
	}
	if ch := b.entered; ch != nil {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
	if ch := b.unblock; ch != nil {
		<-ch
	}
	return b.err
}

func TestCheckpointContext_PrewarmsFixedWALCheckpointReserveBeforeFlushMu(t *testing.T) {
	spy := &prewarmSpyBackend{
		MockBackend: NewMockBackend(),
		called:      make(chan struct{}),
	}
	db, err := Open(t.TempDir(), spy, Options{
		AllowUnsafe:        true,
		ExternalCommandWAL: true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	closed := false
	defer func() {
		if !closed {
			_ = db.Close()
		}
	}()

	db.SetCommandWALCheckpointCutoverHook(func() {})
	if err := db.Set([]byte("k1"), []byte("v1")); err != nil {
		t.Fatalf("Set: %v", err)
	}

	// Hold flushMu before calling Checkpoint so we can prove that
	// PrepareFixedWALCheckpointReserve fires BEFORE Checkpoint blocks on flushMu.
	db.flushMu.Lock()
	done := make(chan error, 1)
	go func() {
		done <- db.Checkpoint()
	}()

	select {
	case <-spy.called:
	case <-time.After(3 * time.Second):
		db.flushMu.Unlock()
		t.Fatal("PrepareFixedWALCheckpointReserve was not called before waiting on flushMu")
	}

	db.flushMu.Unlock()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Checkpoint did not complete after releasing flushMu")
	}
	if got := spy.calls.Load(); got != 1 {
		t.Fatalf("PrepareFixedWALCheckpointReserve calls=%d, want 1", got)
	}

	// Verify prewarm error propagates cleanly.
	wantErr := errors.New("injected prewarm error")
	spy.err = wantErr
	if err := db.Checkpoint(); !errors.Is(err, wantErr) {
		t.Fatalf("Checkpoint err=%v, want %v", err, wantErr)
	}

	// Verify CheckpointContext honors its deadline if prewarm blocks on a
	// contended journal mutex, and that Close waits for the detached prewarm
	// worker to exit before returning (preventing races with backend teardown).
	spy.err = nil
	entered := make(chan struct{}, 1)
	unblock := make(chan struct{})
	spy.entered = entered
	spy.unblock = unblock
	ctx, cancel := context.WithCancel(context.Background())
	ckptDone := make(chan error, 1)
	go func() {
		ckptDone <- db.CheckpointContext(ctx)
	}()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		cancel()
		close(unblock)
		t.Fatal("detached prewarm worker did not enter spy")
	}
	cancel()
	select {
	case err := <-ckptDone:
		if !errors.Is(err, context.Canceled) {
			close(unblock)
			t.Fatalf("CheckpointContext err=%v, want %v", err, context.Canceled)
		}
	case <-time.After(3 * time.Second):
		close(unblock)
		t.Fatal("CheckpointContext did not return promptly after cancellation")
	}
	closeDone := make(chan error, 1)
	closed = true
	go func() {
		closeDone <- db.Close()
	}()
	select {
	case err := <-closeDone:
		close(unblock)
		t.Fatalf("Close returned before detached prewarm worker finished (err=%v)", err)
	case <-time.After(25 * time.Millisecond):
	}
	close(unblock)
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("Close after unblocking prewarm: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not complete after unblocking detached prewarm worker")
	}
}
