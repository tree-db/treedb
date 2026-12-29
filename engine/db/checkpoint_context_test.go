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

func TestRefreshCommandWALCheckpointFallbackContextCancelsDuringVacuumCutover(t *testing.T) {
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

	gate := make(chan struct{})
	d.vacuumCutoverGateMu.Lock()
	d.vacuumCutoverDone = gate
	d.vacuumCutoverInProgress.Store(true)
	d.vacuumCutoverGateMu.Unlock()
	defer func() {
		d.vacuumCutoverGateMu.Lock()
		d.vacuumCutoverInProgress.Store(false)
		d.vacuumCutoverDone = nil
		d.vacuumCutoverGateMu.Unlock()
		close(gate)
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- d.RefreshCommandWALCheckpointFallbackContext(ctx) }()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected DeadlineExceeded during vacuum cutover wait, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("RefreshCommandWALCheckpointFallbackContext blocked on vacuum cutover gate after deadline")
	}

	// Verify writeMu read lock was not leaked on cancellation.
	if !d.writeMu.TryLock() {
		t.Fatal("writeMu remained locked after vacuum cutover cancellation")
	}
	d.writeMu.Unlock()
}

func TestCleanupCommandWALCoveredSegmentsWithPreScanContextCancelsAndAbandons(t *testing.T) {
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

	// Simulate an in-flight pre-scan whose background worker has not finished.
	inFlightPreScan := &CommandWALClosedSegmentPreScan{
		done: make(chan struct{}),
	}

	// Hold maintenanceMu so cleanup waits and hits deadline.
	d.maintenanceMu.Lock()
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- d.CleanupCommandWALCoveredSegmentsAtCheckpointWithPreScanContext(ctx, true, inFlightPreScan)
	}()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			d.maintenanceMu.Unlock()
			t.Fatalf("expected DeadlineExceeded waiting for maintenanceMu, got %v", err)
		}
	case <-time.After(2 * time.Second):
		d.maintenanceMu.Unlock()
		t.Fatal("CleanupCommandWALCoveredSegmentsAtCheckpointWithPreScanContext blocked after deadline")
	}
	d.maintenanceMu.Unlock()

	if !inFlightPreScan.isAbandoned() {
		t.Fatal("expected in-flight pre-scan to be abandoned rather than joined on cancellation")
	}
	// Worker finishing later must close cleanly without blocking or leaking.
	inFlightPreScan.finishWorker(nil, false)
	close(inFlightPreScan.done)
}

func TestStartCommandWALClosedSegmentPreScanOpportunisticOnContendedLocks(t *testing.T) {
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

	// Contended teardownMu must immediately return nil without blocking.
	d.teardownMu.Lock()
	done1 := make(chan *CommandWALClosedSegmentPreScan, 1)
	go func() { done1 <- d.StartCommandWALClosedSegmentPreScan() }()
	select {
	case pre := <-done1:
		if pre != nil {
			pre.Abandon()
			d.teardownMu.Unlock()
			t.Fatal("expected nil pre-scan when teardownMu is contended")
		}
	case <-time.After(2 * time.Second):
		d.teardownMu.Unlock()
		t.Fatal("StartCommandWALClosedSegmentPreScan blocked on contended teardownMu")
	}
	d.teardownMu.Unlock()

	// Contended durablePublishMu must immediately return nil without blocking.
	d.durablePublishMu.Lock()
	done2 := make(chan *CommandWALClosedSegmentPreScan, 1)
	go func() { done2 <- d.StartCommandWALClosedSegmentPreScan() }()
	select {
	case pre := <-done2:
		if pre != nil {
			pre.Abandon()
			d.durablePublishMu.Unlock()
			t.Fatal("expected nil pre-scan when durablePublishMu is contended")
		}
	case <-time.After(2 * time.Second):
		d.durablePublishMu.Unlock()
		t.Fatal("StartCommandWALClosedSegmentPreScan blocked on contended durablePublishMu")
	}
	d.durablePublishMu.Unlock()
}
