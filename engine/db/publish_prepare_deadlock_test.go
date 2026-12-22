package db

import (
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"treedb.dev/engine/page"
	"treedb.dev/internal/rootpublication"
	"treedb.dev/internal/valuelog"
)

func TestFinalizeCommitReleasesPublishPrepareBeforeCoordinatorWait(t *testing.T) {
	dir := t.TempDir()
	database, err := Open(Options{
		Dir:                    dir,
		Durability:             DurabilityWALOffRelaxed,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	var hookCalls int
	var hookErr error
	database.testBeforeAcceptedRootPublicationWaitHook = func(rootpublication.PhysicalSealReceipt) {
		hookCalls++
		if !database.publishPrepareMu.TryLock() {
			hookErr = errors.New("publishPrepareMu was still held entering Coordinator wait")
			return
		}
		database.publishPrepareMu.Unlock()
	}
	defer func() { database.testBeforeAcceptedRootPublicationWaitHook = nil }()

	// 1. FlushStagedSystemOps -> finalizeCommitReleasingRootSerialization (exact G199 host185 path).
	if err := database.StageSystemOps([]SystemKVOp{{Key: []byte("sys/dict/1"), Value: []byte("v1")}}, nil); err != nil {
		t.Fatalf("StageSystemOps: %v", err)
	}
	if err := database.FlushStagedSystemOps(true); err != nil {
		t.Fatalf("FlushStagedSystemOps: %v", err)
	}
	if hookCalls == 0 {
		t.Fatal("expected testBeforeAcceptedRootPublicationWaitHook to run for FlushStagedSystemOps")
	}
	if hookErr != nil {
		t.Fatal(hookErr)
	}

	// 2. Direct system-op commit (exact G4444 path).
	prev := hookCalls
	if _, _, _, _, _, err := database.applySystemOpsDirectWithCommitSeqGuard(
		[]SystemKVOp{{Key: []byte("sys/direct/1"), Value: []byte("v2")}},
		true, false, 0, 0, nil, nil, false,
	); err != nil {
		t.Fatalf("applySystemOpsDirectWithCommitSeqGuard: %v", err)
	}
	if hookCalls <= prev {
		t.Fatal("expected testBeforeAcceptedRootPublicationWaitHook to run for applySystemOpsDirectWithCommitSeqGuard")
	}
	if hookErr != nil {
		t.Fatal(hookErr)
	}

	// 3. Batch WriteSync (batch.go optimistic / serialized publishPrepareGuard paths).
	prev = hookCalls
	b := database.NewPhysicalBatch().(*Batch)
	if err := b.Set([]byte("k1"), []byte("v1")); err != nil {
		t.Fatalf("Batch.Set: %v", err)
	}
	if err := b.WriteSync(); err != nil {
		t.Fatalf("Batch.WriteSync: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("Batch.Close: %v", err)
	}
	if hookCalls <= prev {
		t.Fatal("expected testBeforeAcceptedRootPublicationWaitHook to run for Batch.WriteSync")
	}
	if hookErr != nil {
		t.Fatal(hookErr)
	}
}

// Reproduces the host185 4-goroutine interleaving (#957):
//   - G1: FlushStagedSystemOps paused at Coordinator wait (testBeforeAcceptedRootPublicationWaitHook)
//   - G2: MarkValueLogZombie -> valueLogGC taking publishPrepareMu.Lock
//   - G3: concurrent applySystemOpsDirectWithCommitSeqGuard (finalizeCommitReleasingRootSerialization)
//   - G4: Coordinator.run publishing the seal (needs durablePublishMu.Lock)
//
// Before the fix, G1 held publishPrepareMu.RLock across Coordinator wait,
// blocking G2 on publishPrepareMu.Lock, which blocked G3's RLock while G3 held
// durablePublishMu.Lock, which blocked Coordinator.run and deadlocked all four.
func TestFinalizeCommitAndMarkValueLogZombieNoDeadlock(t *testing.T) {
	dir := t.TempDir()
	database, err := Open(Options{
		Dir:                    dir,
		Durability:             DurabilityWALOffRelaxed,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	// Seed an unreferenced value-log segment so MarkValueLogZombie enters
	// valueLogGC and acquires publishPrepareMu.Lock.
	zombieID, err := valuelog.EncodeFileID(0, 1)
	if err != nil {
		t.Fatal(err)
	}
	zombiePath := filepath.Join(ValueLogDirPath(dir), fmt.Sprintf("value-l0-%06d.log", 1))
	w, err := valuelog.NewWriter(zombiePath, zombieID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Append(0, nil, 1, []byte("unreferenced zombie payload")); err != nil {
		_ = w.Close()
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	registerTestValueLogProducer(t, dir, zombiePath, zombieID)

	if err := database.StageSystemOps([]SystemKVOp{{Key: []byte("sys/dict/deadlock"), Value: []byte("v1")}}, nil); err != nil {
		t.Fatalf("StageSystemOps: %v", err)
	}

	g1Waiting := make(chan struct{})
	releaseG1 := make(chan struct{})
	var g1HookOnce sync.Once
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseG1) }) }
	defer release()

	database.testBeforeAcceptedRootPublicationWaitHook = func(rootpublication.PhysicalSealReceipt) {
		g1HookOnce.Do(func() {
			close(g1Waiting)
			<-releaseG1
		})
	}
	defer func() { database.testBeforeAcceptedRootPublicationWaitHook = nil }()

	g1Done := make(chan error, 1)
	go func() {
		g1Done <- database.FlushStagedSystemOps(true)
	}()

	select {
	case <-g1Waiting:
	case <-time.After(5 * time.Second):
		t.Fatal("FlushStagedSystemOps did not reach Coordinator wait hook")
	}

	gcLocked := make(chan struct{})
	var gcLockedOnce sync.Once
	database.testValueLogGCBeforeRevalidateHook = func() {
		gcLockedOnce.Do(func() { close(gcLocked) })
	}
	defer func() { database.testValueLogGCBeforeRevalidateHook = nil }()

	// While G1 is paused waiting on Coordinator, G2 (MarkValueLogZombie) must be
	// able to acquire publishPrepareMu.Lock and complete without waiting for G1.
	g2Done := make(chan error, 1)
	go func() {
		g2Done <- database.MarkValueLogZombie(zombieID)
	}()

	// Wait for MarkValueLogZombie to acquire publishPrepareMu.Lock before
	// starting G3 so G3 cannot invalidate GC's root set prior to gcLocked.
	select {
	case <-gcLocked:
	case <-time.After(5 * time.Second):
		release()
		t.Fatal("MarkValueLogZombie did not acquire publishPrepareMu.Lock while G1 waited on Coordinator")
	}

	// Now fire G3 concurrently (same path as G4444 in the host185 dump).
	g3Done := make(chan error, 1)
	go func() {
		_, _, _, _, _, err := database.applySystemOpsDirectWithCommitSeqGuard(
			[]SystemKVOp{{Key: []byte("sys/concurrent/1"), Value: []byte("v2")}},
			true, false, 0, 0, nil, nil, false,
		)
		g3Done <- err
	}()

	select {
	case err := <-g2Done:
		if err != nil && !errors.Is(err, ErrValueLogZombieDeferred) {
			t.Fatalf("MarkValueLogZombie failed while G1 waited on Coordinator: %v", err)
		}
	case <-time.After(5 * time.Second):
		release()
		t.Fatal("MarkValueLogZombie deadlocked/blocked while G1 waited on Coordinator")
	}

	release()

	select {
	case err := <-g1Done:
		if err != nil {
			t.Fatalf("FlushStagedSystemOps: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("FlushStagedSystemOps did not complete after release")
	}

	select {
	case err := <-g3Done:
		if err != nil {
			t.Fatalf("applySystemOpsDirectWithCommitSeqGuard: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("applySystemOpsDirectWithCommitSeqGuard did not complete after release")
	}
}

// Verifies that finalizeCommitReleasingRootSerialization acquires
// publishPrepareMu.RLock BEFORE durablePublishMu.Lock so a blocked writer
// waiting on writer-preferring valueLogGC never holds durablePublishMu.
func TestFinalizeCommitAcquiresPublishPrepareBeforeDurablePublish(t *testing.T) {
	dir := t.TempDir()
	database, err := Open(Options{
		Dir:                    dir,
		Durability:             DurabilityWALOffRelaxed,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	entered := make(chan struct{})
	var enteredOnce sync.Once
	database.testBeforeFinalizeCommitHook = func() {
		enteredOnce.Do(func() { close(entered) })
	}
	defer func() { database.testBeforeFinalizeCommitHook = nil }()

	// Hold publishPrepareMu exclusively (as valueLogGC does at vlog_gc.go:489).
	database.publishPrepareMu.Lock()
	publishHeld := true
	defer func() {
		if publishHeld {
			database.publishPrepareMu.Unlock()
		}
	}()

	done := make(chan error, 1)
	go func() {
		_, _, _, _, _, err := database.applySystemOpsDirectWithCommitSeqGuard(
			[]SystemKVOp{{Key: []byte("sys/order/1"), Value: []byte("v1")}},
			true, false, 0, 0, nil, nil, false,
		)
		done <- err
	}()

	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("applySystemOpsDirectWithCommitSeqGuard did not reach finalizeCommitReleasingRootSerialization")
	}

	// Wait deterministically until the goroutine is blocked inside
	// publishPrepareMu.RLockNested() (not merely past testBeforeFinalizeCommitHook).
	deadline := time.Now().Add(5 * time.Second)
	for {
		database.publishPrepareMu.mu.Lock()
		waiting := database.publishPrepareMu.nestedWaiters > 0
		database.publishPrepareMu.mu.Unlock()
		if waiting {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("applySystemOpsDirectWithCommitSeqGuard did not block on publishPrepareMu.RLockNested")
		}
		time.Sleep(time.Millisecond)
	}

	// Coordinator.run must still be able to acquire durablePublishMu.Lock while
	// the writer is blocked on publishPrepareMu.RLockNested.
	if !database.durablePublishMu.TryLock() {
		t.Fatal("finalizeCommitReleasingRootSerialization held durablePublishMu while waiting for publishPrepareMu.RLock")
	}
	database.durablePublishMu.Unlock()

	publishHeld = false
	database.publishPrepareMu.Unlock()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("applySystemOpsDirectWithCommitSeqGuard: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("applySystemOpsDirectWithCommitSeqGuard did not finish after releasing publishPrepareMu")
	}
}

func TestPublishPrepareGateBreaksNestedLockCycles(t *testing.T) {
	var gate publishPrepareGate

	// Simulate an optimistic reader holding RLock while waiting on writeMu or
	// durablePublishMu.
	gate.RLock()

	// Start a GC writer that queues behind the optimistic reader.
	writerDone := make(chan struct{})
	go func() {
		gate.Lock()
		defer gate.Unlock()
		close(writerDone)
	}()

	// Wait until the writer is registered as waiting.
	deadline := time.Now().Add(2 * time.Second)
	for {
		gate.mu.Lock()
		waiting := gate.writerWaiting > 0
		gate.mu.Unlock()
		if waiting {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("writer did not enter waiting state")
		}
		time.Sleep(time.Millisecond)
	}

	// A normal top-level RLock must remain writer-preferring (blocked behind
	// the waiting writer) so GC is not starved by unserialized callers.
	normalAcquired := make(chan struct{})
	go func() {
		gate.RLock()
		gate.RUnlock()
		close(normalAcquired)
	}()
	select {
	case <-normalAcquired:
		t.Fatal("normal RLock bypassed waiting writer")
	case <-time.After(25 * time.Millisecond):
	}

	// A nested RLock (caller already holds writeMu or durablePublishMu) must
	// proceed immediately while the writer is only waiting, breaking the 3-way
	// cycle with the optimistic reader waiting on writeMu/durablePublishMu.
	nestedDone := make(chan struct{})
	go func() {
		gate.RLockNested()
		gate.RUnlock()
		close(nestedDone)
	}()
	select {
	case <-nestedDone:
	case <-time.After(2 * time.Second):
		t.Fatal("RLockNested blocked behind waiting writer")
	}

	// Release the optimistic reader; writer and blocked normal reader finish.
	gate.RUnlock()
	select {
	case <-writerDone:
	case <-time.After(2 * time.Second):
		t.Fatal("writer did not acquire lock after readers drained")
	}
	select {
	case <-normalAcquired:
	case <-time.After(2 * time.Second):
		t.Fatal("normal RLock did not acquire lock after writer finished")
	}

	// An actively held Lock must still block RLockNested until Unlock.
	gate.Lock()
	nestedWhileActive := make(chan struct{})
	go func() {
		gate.RLockNested()
		gate.RUnlock()
		close(nestedWhileActive)
	}()
	select {
	case <-nestedWhileActive:
		t.Fatal("RLockNested bypassed active writer")
	case <-time.After(25 * time.Millisecond):
	}
	gate.Unlock()
	select {
	case <-nestedWhileActive:
	case <-time.After(2 * time.Second):
		t.Fatal("RLockNested did not wake after writer Unlock")
	}
}

func TestPublishCommandWALRootsReleasesWriteMuOnPrepareError(t *testing.T) {
	dir := t.TempDir()
	database, err := Open(Options{
		Dir:                    dir,
		CommandWAL:             true,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	skipClose := false
	defer func() {
		if !skipClose {
			_ = database.Close()
		}
	}()

	// Poison the handle strictly after acquireCommandWALPublicationBuilderV1
	// has locked writeMu so acquireFinalizeCommitPrepareGuardNested returns
	// ErrRecoveryRequired and exercises the error-path writeMu unlock.
	var poisonedOnce sync.Once
	database.testCommandWALBeforeDurablePublishLockHook = func() {
		poisonedOnce.Do(func() {
			database.commandWALFlushPoisoned.Store(true)
		})
	}
	defer func() { database.testCommandWALBeforeDurablePublishLockHook = nil }()

	err = database.publishCommandWALRootsWithMode(0, 0, 1, nil, false, true, false, false, false, nil)
	if !errors.Is(err, ErrRecoveryRequired) {
		t.Fatalf("publishCommandWALRootsWithMode err=%v, want ErrRecoveryRequired", err)
	}

	// writeMu must have been released on the error path. Avoid hanging in
	// database.Close() if a regression leaked writeMu.
	if !database.writeMu.TryLock() {
		skipClose = true
		t.Fatal("publishCommandWALRootsWithMode leaked writeMu on prepare admission error")
	}
	database.writeMu.Unlock()
}

func TestPublishPrepareGateQueuedWriterNotStarvedByFreshPublishers(t *testing.T) {
	database, err := Open(Options{
		Dir:                    t.TempDir(),
		Durability:             DurabilityWALOffRelaxed,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	// Active writer with no queued waiter must let WaitWhileWriterWaiting return
	// immediately so TryLock deferral tests keep their existing admission order.
	database.publishPrepareMu.Lock()
	database.publishPrepareMu.WaitWhileWriterWaiting()
	database.publishPrepareMu.Unlock()

	// Seed an initial overlapping reader so the queued writer enters waiting state.
	database.publishPrepareMu.RLockNested()
	writerAcquired := make(chan struct{})
	writerDone := make(chan struct{})
	go func() {
		database.publishPrepareMu.Lock()
		close(writerAcquired)
		database.publishPrepareMu.Unlock()
		close(writerDone)
	}()

	deadline := time.Now().Add(2 * time.Second)
	for {
		database.publishPrepareMu.mu.Lock()
		waiting := database.publishPrepareMu.writerWaiting > 0
		database.publishPrepareMu.mu.Unlock()
		if waiting {
			break
		}
		if time.Now().After(deadline) {
			database.publishPrepareMu.RUnlock()
			t.Fatal("writer did not enter waiting state")
		}
		time.Sleep(time.Millisecond)
	}

	// Start a real production publisher; it must block in
	// WaitWhileWriterWaiting BEFORE acquiring writeMu.
	pubDone := make(chan error, 1)
	go func() {
		_, _, _, _, _, pubErr := database.applySystemOpsDirectWithCommitSeqGuard(
			[]SystemKVOp{{Key: []byte("sys/yield/1"), Value: []byte("v1")}},
			true, false, 0, 0, nil, nil, false,
		)
		pubDone <- pubErr
	}()

	deadline = time.Now().Add(2 * time.Second)
	for {
		database.publishPrepareMu.mu.Lock()
		yielding := database.publishPrepareMu.yieldWaiters > 0
		database.publishPrepareMu.mu.Unlock()
		if yielding {
			break
		}
		if time.Now().After(deadline) {
			database.publishPrepareMu.RUnlock()
			t.Fatal("applySystemOpsDirectWithCommitSeqGuard did not wait in WaitWhileWriterWaiting")
		}
		time.Sleep(time.Millisecond)
	}

	// Confirm the publisher yielded before taking writeMu and has not finished.
	if !database.writeMu.TryLock() {
		database.publishPrepareMu.RUnlock()
		t.Fatal("publisher acquired writeMu while writer was queued")
	}
	database.writeMu.Unlock()

	// Release the initial reader; the queued writer must acquire Lock promptly
	// before the yielding publisher completes.
	database.publishPrepareMu.RUnlock()

	select {
	case <-writerAcquired:
	case <-time.After(2 * time.Second):
		t.Fatal("queued writer was starved by fresh publisher")
	}
	select {
	case <-writerDone:
	case <-time.After(2 * time.Second):
		t.Fatal("writer did not complete")
	}
	select {
	case err := <-pubDone:
		if err != nil {
			t.Fatalf("applySystemOpsDirectWithCommitSeqGuard: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("yielding publisher did not finish after queued writer completed")
	}
}

type stubValueLogAppender struct {
	nextRID uint64
}

func (s *stubValueLogAppender) AppendValues(values [][]byte) ([]page.ValuePtr, error) {
	out := make([]page.ValuePtr, len(values))
	for i := range values {
		s.nextRID++
		fileID, err := valuelog.EncodeFileID(0, 1)
		if err != nil {
			return nil, err
		}
		out[i] = page.ValuePtr{FileID: fileID, Offset: s.nextRID}
	}
	return out, nil
}
func (s *stubValueLogAppender) Flush() error { return nil }
func (s *stubValueLogAppender) Sync() error  { return nil }
func (s *stubValueLogAppender) CurrentValueLogSegment() (string, uint32, bool) {
	return "", 0, false
}

// Verifies that AppendValueLogValuesNested proceeds past a queued GC writer
// while holding writeMu and holding an optimistic reader on the prepare gate,
// whereas top-level AppendValueLogValues remains writer-preferring.
func TestAppendValueLogValuesNestedBreaksQueuedGCCycle(t *testing.T) {
	dir := t.TempDir()
	database, err := Open(Options{
		Dir:                    dir,
		Durability:             DurabilityWALOffRelaxed,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	database.SetValueLogAppender(&stubValueLogAppender{})

	// Simulate an optimistic reader holding RLock while waiting on writeMu.
	database.publishPrepareMu.RLock()
	writerDone := make(chan struct{})
	go func() {
		database.publishPrepareMu.Lock()
		database.publishPrepareMu.Unlock()
		close(writerDone)
	}()

	deadline := time.Now().Add(2 * time.Second)
	for {
		database.publishPrepareMu.mu.Lock()
		waiting := database.publishPrepareMu.writerWaiting > 0
		database.publishPrepareMu.mu.Unlock()
		if waiting {
			break
		}
		if time.Now().After(deadline) {
			database.publishPrepareMu.RUnlock()
			t.Fatal("GC writer did not enter waiting state")
		}
		time.Sleep(time.Millisecond)
	}

	// Simulate a serialized ordered-root builder holding writeMu and spilling a
	// value via AppendValueLogValuesNested.
	database.writeMu.Lock()
	nestedDone := make(chan error, 1)
	go func() {
		ptrs, appendErr := database.AppendValueLogValuesNested([][]byte{[]byte("spill")})
		if appendErr == nil && len(ptrs) > 0 {
			counts := make(map[page.ValuePtr]int64, len(ptrs))
			for _, ptr := range ptrs {
				counts[ptr]++
			}
			database.releasePendingValueLogAppendPtrCounts(counts)
		}
		nestedDone <- appendErr
	}()

	select {
	case err := <-nestedDone:
		if err != nil {
			database.writeMu.Unlock()
			database.publishPrepareMu.RUnlock()
			t.Fatalf("AppendValueLogValuesNested: %v", err)
		}
	case <-time.After(2 * time.Second):
		database.writeMu.Unlock()
		database.publishPrepareMu.RUnlock()
		t.Fatal("AppendValueLogValuesNested blocked behind queued GC writer while holding writeMu")
	}

	database.writeMu.Unlock()
	database.publishPrepareMu.RUnlock()

	select {
	case <-writerDone:
	case <-time.After(2 * time.Second):
		t.Fatal("GC writer did not acquire lock after readers drained")
	}
}

type failFlushAppender struct {
	stubValueLogAppender
	flushed bool
}

func (a *failFlushAppender) Flush() error {
	a.flushed = true
	return errors.New("unexpected dependency flush")
}

func TestFlushFinalizeCommitPrepareGuardRechecksPoison(t *testing.T) {
	database, err := Open(Options{
		Dir:                    t.TempDir(),
		CommandWAL:             true,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	appender := &failFlushAppender{}
	database.SetValueLogAppender(appender)

	guard, err := database.acquireFinalizeCommitPrepareGuardNested()
	if err != nil {
		t.Fatalf("acquireFinalizeCommitPrepareGuardNested: %v", err)
	}
	defer guard.Release()

	// Poison after guard acquisition (simulating a predecessor poisoning the
	// handle while this caller waited on durablePublishMu).
	database.commandWALFlushPoisoned.Store(true)
	err = database.flushFinalizeCommitPrepareGuard(guard, false)
	if !errors.Is(err, ErrRecoveryRequired) {
		t.Fatalf("flushFinalizeCommitPrepareGuard err=%v, want ErrRecoveryRequired", err)
	}
	if appender.flushed {
		t.Fatal("flushFinalizeCommitPrepareGuard flushed dependencies on poisoned handle")
	}
}

// Exercises nested prepare admission through the real serialized
// publishCommandWALRootsWithMode path: pauses after writeMu is acquired (before
// prepare admission), holds an optimistic RLock, queues an exclusive Lock writer,
// resumes the publisher, and asserts it completes before the optimistic RLock is
// released.
func TestPublishCommandWALRootsUsesNestedAdmissionUnderWriteMu(t *testing.T) {
	database, err := Open(Options{
		Dir:                    t.TempDir(),
		CommandWAL:             true,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()

	paused := make(chan struct{})
	resume := make(chan struct{})
	var pauseOnce sync.Once
	var resumeOnce sync.Once
	release := func() { resumeOnce.Do(func() { close(resume) }) }
	defer release()

	database.testCommandWALBeforeDurablePublishLockHook = func() {
		pauseOnce.Do(func() {
			close(paused)
			<-resume
		})
	}
	defer func() { database.testCommandWALBeforeDurablePublishLockHook = nil }()

	pubDone := make(chan error, 1)
	go func() {
		pubDone <- database.publishCommandWALRootsWithMode(0, 0, 1, []CommandWALLSNRange{{First: 1, Last: 1}}, false, true, false, false, false, nil)
	}()

	select {
	case <-paused:
	case <-time.After(5 * time.Second):
		t.Fatal("publishCommandWALRootsWithMode did not reach pre-prepare hook")
	}

	// Hold an optimistic prepare read lease and queue an exclusive GC writer.
	database.publishPrepareMu.RLock()
	optHeld := true
	defer func() {
		if optHeld {
			database.publishPrepareMu.RUnlock()
		}
	}()
	writerDone := make(chan struct{})
	go func() {
		database.publishPrepareMu.Lock()
		database.publishPrepareMu.Unlock()
		close(writerDone)
	}()

	deadline := time.Now().Add(2 * time.Second)
	for {
		database.publishPrepareMu.mu.Lock()
		waiting := database.publishPrepareMu.writerWaiting > 0
		database.publishPrepareMu.mu.Unlock()
		if waiting {
			break
		}
		if time.Now().After(deadline) {
			release()
			t.Fatal("exclusive writer did not enter waiting state")
		}
		time.Sleep(time.Millisecond)
	}

	// Resume publishCommandWALRootsWithMode while the optimistic RLock is still
	// held and the exclusive writer is queued. It must finish promptly via
	// RLockNested rather than blocking behind the waiting writer.
	release()
	select {
	case err := <-pubDone:
		if err != nil {
			t.Fatalf("publishCommandWALRootsWithMode: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("publishCommandWALRootsWithMode blocked behind waiting writer while holding writeMu")
	}

	optHeld = false
	database.publishPrepareMu.RUnlock()

	select {
	case <-writerDone:
	case <-time.After(5 * time.Second):
		t.Fatal("exclusive writer did not acquire lock after optimistic reader released")
	}
}

// Exercises nested prepare admission through real RootPublicationBuildGroup
// finalization (which holds durablePublishMu across prepareFlushApplyPublishNested).
func TestBuildGroupFinalizationUsesNestedAdmissionWithQueuedWriter(t *testing.T) {
	database, err := Open(Options{
		Dir:                    t.TempDir(),
		Durability:             DurabilityWALOffRelaxed,
		DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	skipClose := false
	defer func() {
		if !skipClose {
			_ = database.Close()
		}
	}()

	group, err := database.BeginRootPublicationBuildGroup()
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if !skipClose {
			_ = group.Close()
		}
	}()

	final := database.NewPhysicalBatch().(*Batch)
	defer func() {
		if !skipClose {
			_ = final.Close()
		}
	}()
	if err := final.Set([]byte("grouped-key"), []byte("grouped-val")); err != nil {
		t.Fatal(err)
	}
	if err := final.SetRootPublicationBuildGroup(group, true); err != nil {
		t.Fatal(err)
	}

	// Hold an optimistic prepare read lease and queue an exclusive prepare writer.
	database.publishPrepareMu.RLock()
	optHeld := true
	defer func() {
		if optHeld {
			database.publishPrepareMu.RUnlock()
		}
	}()
	writerDone := make(chan struct{})
	go func() {
		database.publishPrepareMu.Lock()
		database.publishPrepareMu.Unlock()
		close(writerDone)
	}()

	deadline := time.Now().Add(2 * time.Second)
	for {
		database.publishPrepareMu.mu.Lock()
		waiting := database.publishPrepareMu.writerWaiting > 0
		database.publishPrepareMu.mu.Unlock()
		if waiting {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("exclusive writer did not enter waiting state")
		}
		time.Sleep(time.Millisecond)
	}

	// Finalizing the group while holding durablePublishMu must proceed through
	// prepareFlushApplyPublishNested before the optimistic RLock is released.
	pubDone := make(chan error, 1)
	go func() {
		pubDone <- final.WriteSync()
	}()
	select {
	case err := <-pubDone:
		if err != nil {
			t.Fatalf("final.WriteSync: %v", err)
		}
	case <-time.After(5 * time.Second):
		optHeld = false
		database.publishPrepareMu.RUnlock()
		select {
		case <-pubDone:
		case <-time.After(2 * time.Second):
			skipClose = true
		}
		t.Fatal("grouped finalization blocked behind queued writer while holding durablePublishMu")
	}

	optHeld = false
	database.publishPrepareMu.RUnlock()

	select {
	case <-writerDone:
	case <-time.After(5 * time.Second):
		t.Fatal("exclusive writer did not acquire lock after optimistic reader released")
	}
}
