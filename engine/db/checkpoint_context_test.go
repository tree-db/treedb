package db

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"treedb.dev/internal/iterator"
	"treedb.dev/internal/rootpublication"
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

func TestFallbackPublishCancelsOnBuilderWriteMuAndDurablePublishMu(t *testing.T) {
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
	d.mu.RLock()
	wantLSN := d.meta.AppliedCommandLSN
	d.mu.RUnlock()

	// Subcase 1: fallback refresh pre-publication durablePublishMu wait cancels promptly.
	d.durablePublishMu.Lock()
	ctx1, cancel1 := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel1()
	done1 := make(chan error, 1)
	go func() { done1 <- d.RefreshCommandWALCheckpointFallbackContext(ctx1) }()
	select {
	case err := <-done1:
		if !errors.Is(err, context.DeadlineExceeded) {
			d.durablePublishMu.Unlock()
			t.Fatalf("expected DeadlineExceeded on pre-pub durablePublishMu, got %v", err)
		}
	case <-time.After(2 * time.Second):
		d.durablePublishMu.Unlock()
		t.Fatal("RefreshCommandWALCheckpointFallbackContext blocked on durablePublishMu after deadline")
	}
	d.durablePublishMu.Unlock()
	if !d.writeMu.TryLock() {
		t.Fatal("writeMu read lock leaked after pre-pub durablePublishMu cancellation")
	}
	d.writeMu.Unlock()

	// Subcase 2: inner publisher cancels while blocked on Coordinator.AcquireBuilder.
	pub := &blockingPreparePublisher{
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	stubCoord, cErr := rootpublication.New(rootpublication.Options{
		Publisher: pub,
	})
	if cErr != nil {
		t.Fatalf("rootpublication.New: %v", cErr)
	}
	seedBuilder, bErr := stubCoord.AcquireBuilder(context.Background())
	if bErr != nil {
		t.Fatalf("AcquireBuilder(seed): %v", bErr)
	}
	cand, candErr := rootpublication.NewPreparedRootCandidate(rootpublication.CandidateSpec{
		Frontier: rootpublication.NewFrontier(1, 1, 1, 1, 1),
	})
	if candErr != nil {
		seedBuilder.Release()
		t.Fatalf("NewPreparedRootCandidate: %v", candErr)
	}
	if _, eErr := stubCoord.EnqueueBuilt(cand, seedBuilder); eErr != nil {
		seedBuilder.Release()
		t.Fatalf("EnqueueBuilt: %v", eErr)
	}
	seedBuilder.Release()
	// Wait for the coordinator to enter Prepare (which blocks new AcquireBuilder calls).
	waitCtx, waitCancel := context.WithCancel(context.Background())
	go func() { _ = stubCoord.WaitThrough(waitCtx, 1) }()
	select {
	case <-pub.entered:
	case <-time.After(2 * time.Second):
		waitCancel()
		close(pub.release)
		_ = stubCoord.Stop(context.Background())
		t.Fatal("blockingPreparePublisher did not enter Prepare")
	}

	rt, origCoord := d.loadRootPublicationRuntimeV1()
	if rt != nil {
		rt.mu.Lock()
		rt.coordinator = stubCoord
		rt.mu.Unlock()
		ctx2, cancel2 := context.WithTimeout(context.Background(), 40*time.Millisecond)
		defer cancel2()
		done2 := make(chan error, 1)
		go func() {
			done2 <- d.publishCommandWALRootsWithConvergenceContext(ctx2, 0, 0, wantLSN, nil, true, true, true, false, true, nil, false)
		}()
		select {
		case err := <-done2:
			if !errors.Is(err, context.DeadlineExceeded) {
				rt.mu.Lock()
				rt.coordinator = origCoord
				rt.mu.Unlock()
				waitCancel()
				close(pub.release)
				_ = stubCoord.Stop(context.Background())
				t.Fatalf("expected DeadlineExceeded on AcquireBuilder, got %v", err)
			}
		case <-time.After(2 * time.Second):
			rt.mu.Lock()
			rt.coordinator = origCoord
			rt.mu.Unlock()
			waitCancel()
			close(pub.release)
			_ = stubCoord.Stop(context.Background())
			t.Fatal("publishCommandWALRootsWithConvergenceContext blocked on AcquireBuilder after deadline")
		}
		rt.mu.Lock()
		rt.coordinator = origCoord
		rt.mu.Unlock()
	}
	waitCancel()
	close(pub.release)
	_ = stubCoord.Stop(context.Background())
	coord := origCoord

	// Subcase 3: inner publisher cancels while blocked on writeMu.
	d.writeMu.Lock()
	ctx3, cancel3 := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel3()
	done3 := make(chan error, 1)
	go func() {
		done3 <- d.publishCommandWALRootsWithConvergenceContext(ctx3, 0, 0, wantLSN, nil, true, true, true, false, true, nil, false)
	}()
	select {
	case err := <-done3:
		if !errors.Is(err, context.DeadlineExceeded) {
			d.writeMu.Unlock()
			t.Fatalf("expected DeadlineExceeded on writeMu, got %v", err)
		}
	case <-time.After(2 * time.Second):
		d.writeMu.Unlock()
		t.Fatal("publishCommandWALRootsWithConvergenceContext blocked on writeMu after deadline")
	}
	d.writeMu.Unlock()

	// Subcase 4: inner publisher cancels while blocked on durablePublishMu and releases writeMu & builder.
	d.durablePublishMu.Lock()
	ctx4, cancel4 := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel4()
	done4 := make(chan error, 1)
	go func() {
		done4 <- d.publishCommandWALRootsWithConvergenceContext(ctx4, 0, 0, wantLSN, nil, true, true, true, false, true, nil, false)
	}()
	select {
	case err := <-done4:
		if !errors.Is(err, context.DeadlineExceeded) {
			d.durablePublishMu.Unlock()
			t.Fatalf("expected DeadlineExceeded on durablePublishMu, got %v", err)
		}
	case <-time.After(2 * time.Second):
		d.durablePublishMu.Unlock()
		t.Fatal("publishCommandWALRootsWithConvergenceContext blocked on durablePublishMu after deadline")
	}
	d.durablePublishMu.Unlock()

	// Verify writeMu and builder slot were cleanly released.
	if !d.writeMu.TryLock() {
		t.Fatal("writeMu leaked after inner publisher durablePublishMu cancellation")
	}
	d.writeMu.Unlock()
	if coord != nil {
		checkCtx, checkCancel := context.WithTimeout(context.Background(), time.Second)
		defer checkCancel()
		b, err := coord.AcquireBuilder(checkCtx)
		if err != nil {
			t.Fatalf("builder token leaked after inner publisher cancellation: %v", err)
		}
		b.Release()
	}
}

type blockingPreparePublisher struct {
	entered chan struct{}
	release chan struct{}
}

func (p *blockingPreparePublisher) Prepare(_ context.Context, _ *rootpublication.PreparedRootCandidate) error {
	close(p.entered)
	<-p.release
	return nil
}

func (p *blockingPreparePublisher) Publish(_ context.Context, _ *rootpublication.PreparedRootCandidate) rootpublication.PublishResult {
	return rootpublication.PublishResult{Outcome: rootpublication.PublishSucceeded}
}

func TestCheckpointContextCancelsDuringVacuumCutoverWriteAdmission(t *testing.T) {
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
	go func() { done <- d.CheckpointContext(ctx) }()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected DeadlineExceeded during CheckpointContext vacuum cutover wait, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("CheckpointContext blocked on vacuum cutover write admission after deadline")
	}

	if !d.writeMu.TryLock() {
		t.Fatal("writeMu remained locked after CheckpointContext vacuum cutover cancellation")
	}
	d.writeMu.Unlock()
}

func TestCheckpointContextCancelsDuringStagedSystemOpsFlushAndPreservesOps(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	key := []byte("test/staged/sysop/k")
	wantVal := []byte("staged-value-1")
	var durable atomic.Bool
	if err := d.StageSystemOps([]SystemKVOp{{Key: key, Value: wantVal}}, func() {
		durable.Store(true)
	}); err != nil {
		t.Fatalf("StageSystemOps: %v", err)
	}
	if d.stagedSystemOpsCount.Load() == 0 {
		t.Fatal("expected staged system op pending before CheckpointContext")
	}

	// Hold writeMu so staged system-op flush cancels cleanly before acceptance.
	d.writeMu.Lock()
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- d.CheckpointContext(ctx) }()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			d.writeMu.Unlock()
			t.Fatalf("expected DeadlineExceeded while writeMu held during staged system-op flush, got %v", err)
		}
	case <-time.After(2 * time.Second):
		d.writeMu.Unlock()
		t.Fatal("CheckpointContext blocked in flushStagedSystemOpsDirectContext after deadline")
	}
	d.writeMu.Unlock()

	// Staged op MUST have been requeued intact (never dropped).
	if d.stagedSystemOpsCount.Load() == 0 {
		t.Fatal("staged system op was dropped instead of requeued on cancellation")
	}
	if durable.Load() {
		t.Fatal("staged system op activation callback fired despite cancellation")
	}

	// Subsequent Checkpoint flushes the preserved staged op cleanly.
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint after writeMu release: %v", err)
	}
	if d.stagedSystemOpsCount.Load() != 0 {
		t.Fatalf("expected staged system ops drained after Checkpoint, got count=%d", d.stagedSystemOpsCount.Load())
	}
	if !durable.Load() {
		t.Fatal("expected staged system op activation callback after Checkpoint")
	}
}

func TestCheckpointContextSkipsOptionalFallbackConvergenceWhenWriteMuContended(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	if err := d.Set([]byte("k"), []byte("v")); err != nil {
		t.Fatalf("Set: %v", err)
	}

	// Hold writeMu exclusively and verify optional post-durability convergence
	// skips immediately without blocking when ctx carries a deadline.
	d.writeMu.Lock()
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- d.convergeDurableRootFallbackIfHighRetiredDebtContext(ctx, false, false)
	}()
	select {
	case err := <-done:
		if err != nil {
			d.writeMu.Unlock()
			t.Fatalf("expected nil from skipped optional fallback convergence, got %v", err)
		}
	case <-time.After(2 * time.Second):
		d.writeMu.Unlock()
		t.Fatal("convergeDurableRootFallbackIfHighRetiredDebtContext blocked on contended writeMu")
	}
	d.writeMu.Unlock()

	// Also verify already-expired context skips optional convergence immediately.
	canceledCtx, cancelNow := context.WithCancel(context.Background())
	cancelNow()
	if err := d.convergeDurableRootFallbackIfHighRetiredDebtContext(canceledCtx, false, false); err != nil {
		t.Fatalf("expected nil for already-canceled optional convergence, got %v", err)
	}
}

func TestCheckpointContextCancelsWhilePublishPrepareWriterWaitingAndPreservesStagedOps(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	key := []byte("test/staged/sysop/publish_prepare_wait")
	wantVal := []byte("staged-value-wait")
	var durable atomic.Bool
	if err := d.StageSystemOps([]SystemKVOp{{Key: key, Value: wantVal}}, func() {
		durable.Store(true)
	}); err != nil {
		t.Fatalf("StageSystemOps: %v", err)
	}
	if d.stagedSystemOpsCount.Load() == 0 {
		t.Fatal("expected staged system op pending before CheckpointContext")
	}

	// Hold a publish-prepare reader and queue an exclusive writer (simulating
	// value-log GC) so WaitWhileWriterWaitingContext would otherwise block.
	d.publishPrepareMu.RLock()
	writerAcquired := make(chan struct{})
	writerRelease := make(chan struct{})
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		d.publishPrepareMu.Lock()
		close(writerAcquired)
		<-writerRelease
		d.publishPrepareMu.Unlock()
	}()

	deadline := time.Now().Add(2 * time.Second)
	for {
		d.publishPrepareMu.mu.Lock()
		waiting := d.publishPrepareMu.writerWaiting > 0
		d.publishPrepareMu.mu.Unlock()
		if waiting {
			break
		}
		if time.Now().After(deadline) {
			d.publishPrepareMu.RUnlock()
			close(writerRelease)
			<-writerDone
			t.Fatal("timed out waiting for publishPrepareMu writerWaiting > 0")
		}
		time.Sleep(time.Millisecond)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- d.CheckpointContext(ctx) }()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			d.publishPrepareMu.RUnlock()
			close(writerRelease)
			<-writerDone
			t.Fatalf("expected DeadlineExceeded while publishPrepareMu writer queued, got %v", err)
		}
	case <-time.After(2 * time.Second):
		d.publishPrepareMu.RUnlock()
		close(writerRelease)
		<-writerDone
		t.Fatal("CheckpointContext blocked in publishPrepareMu.WaitWhileWriterWaitingContext after deadline")
	}

	// Staged system ops must be preserved (requeued) on cancellation.
	if d.stagedSystemOpsCount.Load() == 0 {
		d.publishPrepareMu.RUnlock()
		close(writerRelease)
		<-writerDone
		t.Fatal("staged system op was dropped instead of requeued on publishPrepareMu wait cancellation")
	}
	if durable.Load() {
		d.publishPrepareMu.RUnlock()
		close(writerRelease)
		<-writerDone
		t.Fatal("staged system op callback fired despite cancellation")
	}

	// Release reader so the queued exclusive writer acquires the gate, and also
	// verify RLockNestedContext cancels promptly while writerActive is true.
	d.publishPrepareMu.RUnlock()
	select {
	case <-writerAcquired:
	case <-time.After(2 * time.Second):
		close(writerRelease)
		<-writerDone
		t.Fatal("queued publishPrepareMu writer did not acquire gate after reader unlock")
	}

	ctxNested, cancelNested := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancelNested()
	if err := d.publishPrepareMu.RLockNestedContext(ctxNested); !errors.Is(err, context.DeadlineExceeded) {
		close(writerRelease)
		<-writerDone
		t.Fatalf("RLockNestedContext: expected DeadlineExceeded while writer active, got %v", err)
	}

	close(writerRelease)
	<-writerDone

	// Subsequent Checkpoint flushes the preserved staged system op cleanly.
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint after publishPrepareMu release: %v", err)
	}
	if d.stagedSystemOpsCount.Load() != 0 {
		t.Fatalf("expected staged system ops drained after Checkpoint, got count=%d", d.stagedSystemOpsCount.Load())
	}
	if !durable.Load() {
		t.Fatal("expected staged system op callback after Checkpoint")
	}
}

func TestPublishOrderedRootDeltaGroupContextCancelsOnWriteMuAndDurablePublishMu(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()

	// 1. Cancels promptly when writeMu is held.
	d.writeMu.Lock()
	ctx1, cancel1 := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel1()
	done1 := make(chan error, 1)
	go func() {
		_, _, err := d.PublishOrderedRootDeltaGroupWithPreflightAndSystemDeltaBuilderContext(
			ctx1,
			nil,
			func() error { return nil },
			func([]uint64) (iterator.UnsafeIterator, error) { return nil, nil },
		)
		done1 <- err
	}()
	select {
	case err := <-done1:
		if !errors.Is(err, context.DeadlineExceeded) {
			d.writeMu.Unlock()
			t.Fatalf("expected DeadlineExceeded on writeMu, got %v", err)
		}
	case <-time.After(2 * time.Second):
		d.writeMu.Unlock()
		t.Fatal("PublishOrderedRootDeltaGroupWithPreflightAndSystemDeltaBuilderContext blocked on writeMu")
	}
	d.writeMu.Unlock()

	// 2. Cancels promptly when durablePublishMu is held and releases writeMu.
	d.durablePublishMu.Lock()
	ctx2, cancel2 := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel2()
	done2 := make(chan error, 1)
	go func() {
		_, _, err := d.PublishOrderedRootDeltaGroupWithPreflightAndSystemDeltaBuilderContext(
			ctx2,
			nil,
			func() error { return nil },
			func([]uint64) (iterator.UnsafeIterator, error) { return nil, nil },
		)
		done2 <- err
	}()
	select {
	case err := <-done2:
		if !errors.Is(err, context.DeadlineExceeded) {
			d.durablePublishMu.Unlock()
			t.Fatalf("expected DeadlineExceeded on durablePublishMu, got %v", err)
		}
	case <-time.After(2 * time.Second):
		d.durablePublishMu.Unlock()
		t.Fatal("PublishOrderedRootDeltaGroupWithPreflightAndSystemDeltaBuilderContext blocked on durablePublishMu")
	}
	d.durablePublishMu.Unlock()
	if !d.writeMu.TryLock() {
		t.Fatal("writeMu leaked after durablePublishMu cancellation")
	}
	d.writeMu.Unlock()
}
