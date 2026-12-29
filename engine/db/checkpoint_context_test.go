package db

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestCheckpointContextCancelsWhileLockHeld(t *testing.T) {
	dir := t.TempDir()
	if err := SaveFormatConfig(dir, FormatConfig{
		RequiredFeatures: []string{RequiredFeatureCommandWALV1},
	}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	if err := d.Set([]byte("k"), []byte("v")); err != nil {
		t.Fatalf("Set: %v", err)
	}

	// Subcase 1: writeMu held.
	d.writeMu.Lock()
	ctx1, cancel1 := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel1()
	done1 := make(chan error, 1)
	go func() { done1 <- d.CheckpointContext(ctx1) }()
	select {
	case err := <-done1:
		if !errors.Is(err, context.DeadlineExceeded) {
			d.writeMu.Unlock()
			t.Fatalf("expected DeadlineExceeded with writeMu held, got %v", err)
		}
	case <-time.After(2 * time.Second):
		d.writeMu.Unlock()
		t.Fatal("CheckpointContext blocked on writeMu after context deadline")
	}
	d.writeMu.Unlock()

	// Subcase 2: commandWALRawPublishMu held.
	d.commandWALRawPublishMu.Lock()
	ctx2, cancel2 := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel2()
	done2 := make(chan error, 1)
	go func() { done2 <- d.CheckpointContext(ctx2) }()
	select {
	case err := <-done2:
		if !errors.Is(err, context.DeadlineExceeded) {
			d.commandWALRawPublishMu.Unlock()
			t.Fatalf("expected DeadlineExceeded with commandWALRawPublishMu held, got %v", err)
		}
	case <-time.After(2 * time.Second):
		d.commandWALRawPublishMu.Unlock()
		t.Fatal("CheckpointContext blocked on commandWALRawPublishMu after context deadline")
	}
	d.commandWALRawPublishMu.Unlock()

	// Subcase 3: commandWALRawAdmissionMu held.
	d.commandWALRawAdmissionMu.Lock()
	ctx3, cancel3 := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel3()
	done3 := make(chan error, 1)
	go func() { done3 <- d.CheckpointContext(ctx3) }()
	select {
	case err := <-done3:
		if !errors.Is(err, context.DeadlineExceeded) {
			d.commandWALRawAdmissionMu.Unlock()
			t.Fatalf("expected DeadlineExceeded with commandWALRawAdmissionMu held, got %v", err)
		}
	case <-time.After(2 * time.Second):
		d.commandWALRawAdmissionMu.Unlock()
		t.Fatal("CheckpointContext blocked on commandWALRawAdmissionMu after context deadline")
	}
	d.commandWALRawAdmissionMu.Unlock()
}

func TestRefreshCommandWALCheckpointFallbackContextCancelsWhileLocked(t *testing.T) {
	dir := t.TempDir()
	if err := SaveFormatConfig(dir, FormatConfig{
		RequiredFeatures: []string{RequiredFeatureCommandWALV1},
	}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	if err := d.Set([]byte("k"), []byte("v")); err != nil {
		t.Fatalf("Set: %v", err)
	}

	// Hold writeMu exclusively so fallback's rlockRWMutexContext(&db.writeMu) blocks.
	d.writeMu.Lock()
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- d.RefreshCommandWALCheckpointFallbackContext(ctx) }()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			d.writeMu.Unlock()
			t.Fatalf("expected DeadlineExceeded during fallback convergence lock wait, got %v", err)
		}
	case <-time.After(2 * time.Second):
		d.writeMu.Unlock()
		t.Fatal("RefreshCommandWALCheckpointFallbackContext blocked after context deadline")
	}
	d.writeMu.Unlock()
}
