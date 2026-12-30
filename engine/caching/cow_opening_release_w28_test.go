package caching

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/durabilitycut"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/txnhistory"
)

type p5BlockingCompletionBridge struct {
	mu          sync.Mutex
	appendSync  bool
	assigned    uint64
	appendCalls int
	completions int
	entered     chan struct{}
	release     chan struct{}
	enterOnce   sync.Once
	blockOnErr  bool
	onEntered   func()
	completeErr error
}

func (*p5BlockingCompletionBridge) NativeCommandWALCompletionBytes() uint64 {
	return uint64(unsafe.Sizeof(p5BlockingCompletionReq{}))
}

func (b *p5BlockingCompletionBridge) PrepareNativeCommandWAL(_ int, durable bool) (backenddb.NativeCommandWALCompletion, error) {
	if !durable {
		return nil, errors.New("p5 test bridge requires durable=true")
	}
	return &p5BlockingCompletionReq{bridge: b}, nil
}

type p5BlockingCompletionReq struct {
	bridge *p5BlockingCompletionBridge
}

func (r *p5BlockingCompletionReq) RegisterNativeCommandWAL(appendFrame func(bool) (uint64, error)) error {
	b := r.bridge
	b.mu.Lock()
	b.appendCalls++
	appendSync := b.appendSync
	b.mu.Unlock()
	lsn, err := appendFrame(appendSync)
	b.mu.Lock()
	b.assigned = lsn
	b.mu.Unlock()
	return err
}

func (*p5BlockingCompletionReq) ReleaseNativeCommandWAL() {}

func (r *p5BlockingCompletionReq) CompleteNativeCommandWAL(err error) (backenddb.NativeCommandWALCompletionResult, error) {
	b := r.bridge
	r.bridge = nil
	b.mu.Lock()
	b.completions++
	blockOnErr := b.blockOnErr
	onEntered := b.onEntered
	completeErr := b.completeErr
	b.mu.Unlock()
	if err == nil || blockOnErr {
		if onEntered != nil {
			onEntered()
		}
		b.enterOnce.Do(func() {
			if b.entered != nil {
				close(b.entered)
			}
		})
		if b.release != nil {
			<-b.release
		}
	}
	if err != nil {
		return backenddb.NativeCommandWALCompletionResult{}, err
	}
	return backenddb.NativeCommandWALCompletionResult{}, completeErr
}

func TestStandaloneNativeOpeningReleasedBeforeDurableWALWait(t *testing.T) {
	registerNativeBridgeTestCommand()
	cache, backend := nativeBridgeFixture(t, true)

	// Seed an initial semantic state on cut C0 so retiring C0 produces a real
	// SemanticCleanup record whose refcount/release we can observe directly.
	{
		tx0, err := backend.BeginPreparedNativeConditionalTxn()
		if err != nil {
			t.Fatal(err)
		}
		pub0, _ := nativeTxnPublication(t, tx0, "p5-seed")
		pub0.Entries = nil
		if res, err := tx0.CommitNative(pub0, nativeTxnIntent(t, backend, true), false); err != nil || !res.LogicalInstalled {
			t.Fatalf("seed commit failed: res=%+v err=%v", res, err)
		}
		if err := tx0.Close(); err != nil {
			t.Fatal(err)
		}
		if err := cache.joinSemanticCleanupFrontier(); err != nil {
			t.Fatal(err)
		}
	}

	entered := make(chan struct{})
	release := make(chan struct{})
	bridge := &p5BlockingCompletionBridge{
		appendSync: true,
		entered:    entered,
		release:    release,
	}
	if err := backend.BindNativeCommandWALCompletion(cache.cow.txnOwner, bridge); err != nil {
		t.Fatal(err)
	}

	tx1, err := backend.BeginPreparedNativeConditionalTxn()
	if err != nil {
		t.Fatal(err)
	}
	seedState, ok := tx1.State().(*testSemanticState)
	if !ok || seedState == nil {
		t.Fatalf("expected *testSemanticState on seeded cut C0, got %T", tx1.State())
	}
	ntx1 := tx1.(*nativeConditionalTxn)
	openingCut := ntx1.snap.cowCut
	if openingCut == nil {
		t.Fatal("expected non-nil openingCut on prepared native txn")
	}
	pub1, _ := nativeTxnPublication(t, tx1, "p5-dur")
	pub1.Entries = nil
	var beforeDurableSawOpeningAlive atomic.Bool
	pub1.BeforeDurableWait = func() {
		if openingCut.refs.Load() > 0 && ntx1.snap != nil {
			beforeDurableSawOpeningAlive.Store(true)
		}
	}
	intent1 := nativeTxnIntent(t, backend, true)

	type commitOutcome struct {
		res backenddb.NativePublicationResult
		err error
	}
	done := make(chan commitOutcome, 1)
	go func() {
		res, err := tx1.CommitNative(pub1, intent1, true)
		done <- commitOutcome{res: res, err: err}
	}()

	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		close(release)
		t.Fatal("timed out waiting for CompleteNativeCommandWAL entry")
	}

	if !beforeDurableSawOpeningAlive.Load() {
		close(release)
		t.Fatal("BeforeDurableWait expected opening cut/snapshot to remain intact until callback returned")
	}
	if gotRefs := openingCut.refs.Load(); gotRefs != 0 {
		close(release)
		<-done
		_ = tx1.Close()
		t.Fatalf("opening cut C0 still pinned during CompleteNativeCommandWAL durable wait: refs=%d want 0", gotRefs)
	}
	if ntx1.snap != nil {
		close(release)
		<-done
		_ = tx1.Close()
		t.Fatal("tx.snap still attached during CompleteNativeCommandWAL durable wait")
	}
	if ntx1.batch != nil && ntx1.batch.cowState != nil && ntx1.batch.cowState.native != nil {
		close(release)
		<-done
		_ = tx1.Close()
		t.Fatal("tx.batch.cowState.native still attached during CompleteNativeCommandWAL durable wait")
	}

	// Wait for the retired C0 semantic record to drain while CompleteNativeCommandWAL is still blocked.
	if err := cache.joinSemanticCleanupFrontier(); err != nil {
		close(release)
		t.Fatalf("joinSemanticCleanupFrontier during durable wait: %v", err)
	}
	if seedState.calls != 1 {
		close(release)
		t.Fatalf("expected superseded C0 semantic state to finish before durable wait unblocks: calls=%d", seedState.calls)
	}

	close(release)
	outcome := <-done
	if outcome.err != nil || !outcome.res.LogicalInstalled || !outcome.res.WALCompleted || !outcome.res.WALStable {
		t.Fatalf("durable commit failed: res=%+v err=%v", outcome.res, outcome.err)
	}
	if err := tx1.Close(); err != nil {
		t.Fatal(err)
	}
	if err := cache.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if err := cache.Close(); err != nil {
		t.Fatal(err)
	}
	if stats := cache.COWMemoryStats(); stats.TotalBytes != 0 || stats.ReservedBytes != 0 || stats.ExternalLeases != 0 {
		t.Fatalf("non-zero COW stats after close: %+v", stats)
	}
}

func TestStandaloneNativeOpeningPreservedOnAssignedFailureAndIdempotentRelease(t *testing.T) {
	registerNativeBridgeTestCommand()
	cache, backend := nativeBridgeFixture(t, true)
	entered := make(chan struct{})
	release := make(chan struct{})
	bridge := &p5BlockingCompletionBridge{
		appendSync: true,
		entered:    entered,
		release:    release,
		blockOnErr: true,
	}
	if err := backend.BindNativeCommandWALCompletion(cache.cow.txnOwner, bridge); err != nil {
		t.Fatal(err)
	}

	tx, err := backend.BeginPreparedNativeConditionalTxn()
	if err != nil {
		t.Fatal(err)
	}
	ntx := tx.(*nativeConditionalTxn)
	openingCut := ntx.snap.cowCut
	pub, _ := nativeTxnPublication(t, tx, "p5-fail")
	pub.Entries = nil
	intent := nativeTxnIntent(t, backend, true)
	injectErr := errors.New("p5 injected assigned pre-install failure")
	restore := durabilitycut.Install(func(event durabilitycut.Event) error {
		if event.Resource == durabilitycut.ResourceCommandWAL && event.Point == durabilitycut.AfterDependencyAppend {
			return injectErr
		}
		return nil
	})
	defer restore()

	done := make(chan struct {
		res backenddb.NativePublicationResult
		err error
	}, 1)
	go func() {
		res, err := tx.CommitNative(pub, intent, true)
		done <- struct {
			res backenddb.NativePublicationResult
			err error
		}{res: res, err: err}
	}()

	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		close(release)
		t.Fatal("timed out waiting for failed CompleteNativeCommandWAL entry")
	}

	// On assigned failure (!LogicalInstalled), tx.snap MUST still pin openingCut.
	if openingCut.refs.Load() <= 0 || ntx.snap == nil {
		close(release)
		t.Fatalf("failed pre-install path released opening prematurely: refs=%d snapNil=%t", openingCut.refs.Load(), ntx.snap == nil)
	}
	close(release)
	out := <-done
	if !errors.Is(out.err, injectErr) || !out.res.Assigned || !out.res.Uncertain || out.res.LogicalInstalled {
		t.Fatalf("unexpected assigned failure result: res=%+v err=%v", out.res, out.err)
	}
	if err := tx.Close(); err != nil {
		t.Fatal(err)
	}

	// Verify releaseNativePublication is idempotent when opening == nil && custody == nil.
	b := cache.NewBatchWithSize(0)
	defer b.Close()
	ownerCharge := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(cowNativeOwner{})))
	lease, err := cache.cow.budget.AcquireExternalValue(ownerCharge)
	if err != nil {
		t.Fatal(err)
	}
	b.cowState.native = acquireCOWNativeOwner(cache.cow, nil, nil, nil, lease)
	if err := b.releaseNativePublication(); err != nil {
		t.Fatalf("first releaseNativePublication: %v", err)
	}
	if err := b.releaseNativePublication(); err != nil {
		t.Fatalf("second releaseNativePublication: %v", err)
	}
}

func TestSemanticCleanupBatchedDrainAndCapacityAssist(t *testing.T) {
	t.Run("batched_drain_with_middle_failure", func(t *testing.T) {
		db, c := cowCutFixture(t)
		guard := db.backend.(*backenddb.DB).OwnedCallbackCloseGuard()
		db.ownedCloseGuard = guard
		before := c.budget.Stats()
		const total = 96
		const failIdx = 37
		failErr := errors.New("p5 middle cleanup failure")
		states := make([]*testSemanticState, total)
		refunds := make([]*observingSemanticRefund, total)
		var failedLease *memtable.COWExternalLease
		var failedCharge uint64
		for i := range states {
			var beforeOne uint64
			if i == failIdx {
				beforeOne = c.budget.Stats().ExternalBytes
			}
			lease, err := c.budget.AcquireExternal(4096)
			if err != nil {
				t.Fatal(err)
			}
			if i == failIdx {
				failedCharge = c.budget.Stats().ExternalBytes - beforeOne
			}
			var fn func() error
			if i == failIdx {
				failedLease = lease
				fn = func() error { return failErr }
			} else {
				refunds[i] = &observingSemanticRefund{lease: lease, observe: func() {}}
			}
			states[i] = newTestSemanticState(fn)
			if i != failIdx {
				states[i].refund = refunds[i]
			}
			c.semanticMu.Lock()
			c.enqueueSemanticLocked(states[i].Release())
			c.semanticMu.Unlock()
		}
		defer failedLease.Close()

		db.drainSemanticCleanup()

		for i, s := range states {
			if s.calls != 1 {
				t.Fatalf("record %d calls=%d want 1", i, s.calls)
			}
			if i == failIdx {
				if !errors.Is(s.cleanup.Err, failErr) || s.cleanup.Work == nil {
					t.Fatalf("failed record %d lost custody: err=%v work=%v", i, s.cleanup.Err, s.cleanup.Work)
				}
				continue
			}
			if s.resource != nil || s.cleanup.Work != nil || refunds[i].calls != 1 {
				t.Fatalf("record %d did not complete/refund cleanly", i)
			}
		}
		if c.semanticHead != nil || c.semanticTail != nil || c.semanticRunning {
			t.Fatal("queue not empty or still running after batched drain")
		}
		if c.semanticFailed != &states[failIdx].cleanup {
			t.Fatal("failed record not parked on semanticFailed")
		}
		if c.semanticCompleted != total || c.semanticEnqueued != total {
			t.Fatalf("frontier mismatch: completed=%d enqueued=%d want %d", c.semanticCompleted, c.semanticEnqueued, total)
		}
		if after := c.budget.Stats(); after.ExternalBytes != before.ExternalBytes+failedCharge {
			t.Fatalf("expected only failed record retained: before=%d failedCharge=%d after=%d", before.ExternalBytes, failedCharge, after.ExternalBytes)
		}
		if err := guard.CheckClose(); err != nil {
			t.Fatalf("cleanup guard leaked: %v", err)
		}
	})

	t.Run("capacity_assist_reclaims_queued_leases_without_err_capacity", func(t *testing.T) {
		registerNativeBridgeTestCommand()
		cache, _ := nativeBridgeFixture(t, true)
		c := cache.cow
		// Pause background drain by detaching flushWake so queued retired
		// records sit in semanticHead until writer-assist drains them on
		// ErrCOWCapacity.
		c.semanticMu.Lock()
		origWake := c.flushWake
		c.flushWake = nil
		c.semanticMu.Unlock()
		defer func() {
			c.semanticMu.Lock()
			c.flushWake = origWake
			c.semanticMu.Unlock()
		}()

		capture, err := cache.CaptureNativeCut()
		if err != nil {
			t.Fatal(err)
		}
		defer capture.Close()
		b := cache.NewBatchWithSize(0)
		defer b.Close()

		ownerCharge := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(cowNativeOwner{})))
		const queuedCount = 16
		const perLease = 16 << 10
		states := make([]*testSemanticState, queuedCount)
		refunds := make([]*observingSemanticRefund, queuedCount)
		for i := 0; i < queuedCount; i++ {
			lease, err := c.budget.AcquireExternal(perLease)
			if err != nil {
				t.Fatal(err)
			}
			refunds[i] = &observingSemanticRefund{lease: lease, observe: func() {}}
			states[i] = newTestSemanticState(nil)
			states[i].refund = refunds[i]
			c.semanticMu.Lock()
			c.enqueueSemanticLocked(states[i].Release())
			c.semanticMu.Unlock()
		}

		// Consume remaining in-flight headroom down to just below ownerCharge
		// so SetNativeSemanticPublication MUST trigger writer-assist drain.
		stats := c.budget.Stats()
		limits := c.budget.Limits()
		if limits.MaxInFlightBytes <= stats.ReservedBytes {
			t.Fatalf("unexpectedly exhausted budget: stats=%+v limits=%+v", stats, limits)
		}
		fillerBytes := limits.MaxInFlightBytes - stats.ReservedBytes - ownerCharge/2
		filler, err := c.budget.AcquireExternalValue(fillerBytes)
		if err != nil {
			t.Fatal(err)
		}
		defer filler.Close()

		// Confirm raw AcquireExternalValue fails with ErrCOWCapacity right now.
		if _, rawErr := c.budget.AcquireExternalValue(ownerCharge); !errors.Is(rawErr, memtable.ErrCOWCapacity) {
			t.Fatalf("expected raw ErrCOWCapacity before assist, got %v", rawErr)
		}

		pubState := newTestSemanticState(nil)
		pub := backenddb.NativePreparedPublication{
			Basis:         capture.State(),
			State:         pubState,
			StartSequence: capture.LogicalSequence(),
		}
		if err := b.SetNativeSemanticPublication(c.txnOwner, &pub); err != nil {
			t.Fatalf("SetNativeSemanticPublication failed instead of assisting semantic drain: %v", err)
		}
		if err := b.releaseNativePublication(); err != nil {
			t.Fatal(err)
		}
		for i, r := range refunds {
			if r.calls != 1 {
				t.Fatalf("queued record %d was not drained by writer-assist: calls=%d", i, r.calls)
			}
		}
		// Drain the final pubState record via original worker and close caller
		// handles before checking zeroed COW stats after cache.Close().
		if err := b.Close(); err != nil {
			t.Fatal(err)
		}
		if err := capture.Close(); err != nil {
			t.Fatal(err)
		}
		filler.Close()
		c.semanticMu.Lock()
		c.flushWake = origWake
		c.semanticMu.Unlock()
		c.wakeSemanticCleanup()
		if err := cache.joinSemanticCleanupFrontier(); err != nil {
			t.Fatal(err)
		}
		if err := cache.Close(); err != nil {
			t.Fatal(err)
		}
		if after := cache.COWMemoryStats(); after.TotalBytes != 0 || after.ReservedBytes != 0 || after.ExternalLeases != 0 {
			t.Fatalf("non-zero COW stats after close: %+v", after)
		}
	})

	t.Run("capacity_assist_reentry_and_empty_running_guards", func(t *testing.T) {
		db, c := cowCutFixture(t)
		guard := db.backend.(*backenddb.DB).OwnedCallbackCloseGuard()
		db.ownedCloseGuard = guard

		// Non-reentrant inside cleanup callback.
		state := newTestSemanticState(nil)
		c.semanticMu.Lock()
		c.enqueueSemanticLocked(state.Release())
		c.semanticMu.Unlock()
		if err := guard.EnterCleanup(); err != nil {
			t.Fatal(err)
		}
		if db.assistSemanticCleanupOnCapacity() {
			guard.LeaveCleanup()
			t.Fatal("assistSemanticCleanupOnCapacity ran reentrantly inside cleanup callback")
		}
		guard.LeaveCleanup()
		db.drainSemanticCleanup()

		// Must return false promptly when semanticHead == nil even if semanticRunning == true.
		c.semanticMu.Lock()
		c.semanticRunning = true
		c.semanticMu.Unlock()
		if db.assistSemanticCleanupOnCapacity() {
			c.semanticMu.Lock()
			c.semanticRunning = false
			c.semanticMu.Unlock()
			t.Fatal("expected false with empty queue")
		}
		c.semanticMu.Lock()
		c.semanticRunning = false
		c.semanticMu.Unlock()
	})
}

func TestStandaloneNativeConcurrentStressAndPeakLeases(t *testing.T) {
	registerNativeBridgeTestCommand()
	cache, backend := nativeBridgeFixture(t, true)
	const (
		writers = 8
		commits = 20
	)
	var wg sync.WaitGroup
	errCh := make(chan error, writers)
	var peakLeases atomic.Uint64
	for w := 0; w < writers; w++ {
		w := w
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < commits; i++ {
				tx, err := backend.BeginPreparedNativeConditionalTxn()
				if err != nil {
					errCh <- fmt.Errorf("w%d/%d begin: %w", w, i, err)
					return
				}
				key := fmt.Sprintf("stress-%d-%d", w, i)
				pub, _ := nativeTxnPublication(t, tx, key)
				pub.Entries = nil
				pub.Effects = []txnhistory.Effect{{
					Namespace: txnhistory.Namespace{Kind: txnhistory.CollectionNamespace, Collection: uint64(w + 1), Domain: 1, Interpretation: 1},
					Kind:      txnhistory.PointEffect,
					Key:       []byte(key),
				}}
				res, err := tx.CommitNative(pub, nativeTxnIntent(t, backend, true), false)
				closeErr := tx.Close()
				if cur := uint64(cache.COWMemoryStats().ExternalLeases); cur > peakLeases.Load() {
					for {
						prev := peakLeases.Load()
						if cur <= prev || peakLeases.CompareAndSwap(prev, cur) {
							break
						}
					}
				}
				if err != nil && !errors.Is(err, backenddb.ErrConcurrentModification) {
					errCh <- fmt.Errorf("w%d/%d commit: %w", w, i, err)
					return
				}
				if closeErr != nil {
					errCh <- fmt.Errorf("w%d/%d close: %w", w, i, closeErr)
					return
				}
				if err == nil && !res.LogicalInstalled {
					errCh <- fmt.Errorf("w%d/%d not installed: %+v", w, i, res)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	t.Logf("peak ExternalLeases during concurrent standalone native stress: %d", peakLeases.Load())
	if err := cache.joinSemanticCleanupFrontier(); err != nil {
		t.Fatal(err)
	}
	if err := cache.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if err := cache.Close(); err != nil {
		t.Fatal(err)
	}
	if stats := cache.COWMemoryStats(); stats.TotalBytes != 0 || stats.ReservedBytes != 0 || stats.ExternalLeases != 0 {
		t.Fatalf("non-zero COW stats after close: %+v", stats)
	}
}

func TestSemanticCleanupAssistWorkerAndCloseNoOwnershipRace(t *testing.T) {
	const rounds = 20
	for round := 0; round < rounds; round++ {
		registerNativeBridgeTestCommand()
		cache, _ := nativeBridgeFixture(t, true)
		c := cache.cow
		var notifyErrs atomic.Int64
		cache.notifyError = func(error) {
			notifyErrs.Add(1)
		}

		// Enqueue retired records holding real leases while assist, direct
		// drain, semanticCleanupLoop, and Close race on semanticRunning and
		// ownedCloseGuard.cleanup.
		const totalRecords = 128
		stopHelpers := make(chan struct{})
		var helperWG sync.WaitGroup
		for a := 0; a < 4; a++ {
			helperWG.Add(1)
			go func() {
				defer helperWG.Done()
				for {
					select {
					case <-stopHelpers:
						return
					default:
						cache.assistSemanticCleanupOnCapacity()
					}
				}
			}()
		}
		for d := 0; d < 2; d++ {
			helperWG.Add(1)
			go func() {
				defer helperWG.Done()
				for {
					select {
					case <-stopHelpers:
						return
					default:
						cache.drainSemanticCleanup()
					}
				}
			}()
		}

		for i := 0; i < totalRecords; i++ {
			lease, err := c.budget.AcquireExternal(1024)
			if err != nil {
				close(stopHelpers)
				helperWG.Wait()
				_ = cache.Close()
				t.Fatalf("round %d record %d AcquireExternal: %v", round, i, err)
			}
			state := newTestSemanticState(nil)
			state.refund = &observingSemanticRefund{lease: lease, observe: func() {}}
			c.semanticMu.Lock()
			c.enqueueSemanticLocked(state.Release())
			c.semanticMu.Unlock()
			c.wakeSemanticCleanup()
		}

		// Close concurrently while assist and direct drain goroutines are still
		// active; pre-Close records MUST be completely drained before Close
		// returns, with zero ErrDurableRootOwnership or prefix poison.
		closeErr := cache.Close()
		close(stopHelpers)
		helperWG.Wait()

		if closeErr != nil {
			t.Fatalf("round %d cache.Close: %v", round, closeErr)
		}
		if bgErr := cache.backgroundError(); bgErr != nil {
			t.Fatalf("round %d unexpected background error: %v", round, bgErr)
		}
		if n := notifyErrs.Load(); n != 0 {
			t.Fatalf("round %d unexpected notifyError count: %d", round, n)
		}
		c.semanticMu.Lock()
		head, failed, running := c.semanticHead, c.semanticFailed, c.semanticRunning
		completed, enqueued := c.semanticCompleted, c.semanticEnqueued
		poisoned := c.prefix != nil && c.prefix.AcceptedCleanupFailed()
		c.semanticMu.Unlock()
		if head != nil || failed != nil || running || poisoned || completed != enqueued {
			t.Fatalf("round %d invalid post-close cleanup state: head=%v failed=%v running=%t poisoned=%t completed=%d enqueued=%d",
				round, head, failed, running, poisoned, completed, enqueued)
		}
		if stats := cache.COWMemoryStats(); stats.TotalBytes != 0 || stats.ReservedBytes != 0 || stats.ExternalLeases != 0 {
			t.Fatalf("round %d leaked COW budget after close: %+v", round, stats)
		}
	}
}

func TestSemanticCleanupPerRecordProgressAndLastDetachedBatchRetry(t *testing.T) {
	t.Run("per_record_progress_unblocks_while_later_record_blocked", func(t *testing.T) {
		db, c := cowCutFixture(t)
		db.ownedCloseGuard = db.backend.(*backenddb.DB).OwnedCallbackCloseGuard()

		r1Started := make(chan struct{})
		r1Release := make(chan struct{})
		s0 := newTestSemanticState(nil)
		s1 := newTestSemanticState(func() error {
			close(r1Started)
			<-r1Release
			return nil
		})
		c.semanticMu.Lock()
		c.enqueueSemanticLocked(s0.Release())
		c.enqueueSemanticLocked(s1.Release())
		c.semanticMu.Unlock()

		drainDone := make(chan struct{})
		go func() {
			defer close(drainDone)
			db.drainSemanticCleanup()
		}()

		select {
		case <-r1Started:
		case <-time.After(5 * time.Second):
			close(r1Release)
			t.Fatal("timed out waiting for second record to start")
		}

		c.semanticMu.Lock()
		completedWhileBlocked := c.semanticCompleted
		c.semanticMu.Unlock()
		if completedWhileBlocked != 1 {
			close(r1Release)
			<-drainDone
			t.Fatalf("expected record 0 progress published before record 1 finished: semanticCompleted=%d want 1", completedWhileBlocked)
		}

		close(r1Release)
		select {
		case <-drainDone:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for drain completion")
		}
		c.semanticMu.Lock()
		finalCompleted := c.semanticCompleted
		c.semanticMu.Unlock()
		if finalCompleted != 2 {
			t.Fatalf("final semanticCompleted=%d want 2", finalCompleted)
		}
	})

	t.Run("last_detached_batch_in_flight_waits_and_retries", func(t *testing.T) {
		registerNativeBridgeTestCommand()
		cache, _ := nativeBridgeFixture(t, true)
		c := cache.cow

		capture, err := cache.CaptureNativeCut()
		if err != nil {
			t.Fatal(err)
		}
		defer capture.Close()
		b := cache.NewBatchWithSize(0)
		defer b.Close()

		ownerCharge := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(cowNativeOwner{})))
		lease, err := c.budget.AcquireExternal(16 << 10)
		if err != nil {
			t.Fatal(err)
		}
		started := make(chan struct{})
		release := make(chan struct{})
		state := newTestSemanticState(func() error {
			close(started)
			<-release
			return nil
		})
		state.refund = &observingSemanticRefund{lease: lease, observe: func() {}}
		c.semanticMu.Lock()
		c.enqueueSemanticLocked(state.Release())
		c.semanticMu.Unlock()
		c.wakeSemanticCleanup()

		// Wait until semanticCleanupLoop has detached the sole record (so
		// semanticHead == nil && semanticRunning == true) before its refund.
		select {
		case <-started:
		case <-time.After(5 * time.Second):
			close(release)
			t.Fatal("timed out waiting for last detached batch to start")
		}

		c.semanticMu.Lock()
		headNow, runningNow := c.semanticHead, c.semanticRunning
		c.semanticMu.Unlock()
		if headNow != nil || !runningNow {
			close(release)
			t.Fatalf("expected detached in-flight batch (head=nil, running=true), got head=%v running=%t", headNow, runningNow)
		}

		// Saturate remaining in-flight budget below ownerCharge.
		stats := c.budget.Stats()
		limits := c.budget.Limits()
		filler, err := c.budget.AcquireExternalValue(limits.MaxInFlightBytes - stats.ReservedBytes - ownerCharge/2)
		if err != nil {
			close(release)
			t.Fatal(err)
		}
		defer filler.Close()

		pubState := newTestSemanticState(nil)
		pub := backenddb.NativePreparedPublication{
			Basis:         capture.State(),
			State:         pubState,
			StartSequence: capture.LogicalSequence(),
		}
		errCh := make(chan error, 1)
		go func() {
			errCh <- b.SetNativeSemanticPublication(c.txnOwner, &pub)
		}()

		// Give the writer goroutine a moment to hit ErrCOWCapacity and wait.
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			c.semanticMu.Lock()
			waiters := c.semanticWaiters
			c.semanticMu.Unlock()
			if waiters > 0 {
				break
			}
			time.Sleep(time.Millisecond)
		}
		close(release)

		select {
		case setErr := <-errCh:
			if setErr != nil {
				t.Fatalf("SetNativeSemanticPublication failed instead of waiting on last detached batch: %v", setErr)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for SetNativeSemanticPublication retry")
		}
		if err := b.releaseNativePublication(); err != nil {
			t.Fatal(err)
		}
		if err := b.Close(); err != nil {
			t.Fatal(err)
		}
		if err := capture.Close(); err != nil {
			t.Fatal(err)
		}
		filler.Close()
		if err := cache.joinSemanticCleanupFrontier(); err != nil {
			t.Fatal(err)
		}
		if err := cache.Close(); err != nil {
			t.Fatal(err)
		}
		if after := cache.COWMemoryStats(); after.TotalBytes != 0 || after.ReservedBytes != 0 || after.ExternalLeases != 0 {
			t.Fatalf("non-zero COW stats after close: %+v", after)
		}
	})
}

func TestStandaloneNativeNoWALSyncReleasesOpeningBeforeCheckpoint(t *testing.T) {
	cache, backend := nativeBridgeFixture(t, false)
	tx0, err := backend.BeginPreparedNativeConditionalTxn()
	if err != nil {
		t.Fatal(err)
	}
	pub0, _ := nativeTxnPublication(t, tx0, "p5-nowal-seed")
	pub0.Entries = nil
	if res, err := tx0.CommitNative(pub0, nil, false); err != nil || !res.LogicalInstalled {
		t.Fatalf("seed commit failed: res=%+v err=%v", res, err)
	}
	if err := tx0.Close(); err != nil {
		t.Fatal(err)
	}
	if err := cache.joinSemanticCleanupFrontier(); err != nil {
		t.Fatal(err)
	}

	tx1, err := backend.BeginPreparedNativeConditionalTxn()
	if err != nil {
		t.Fatal(err)
	}
	ntx1 := tx1.(*nativeConditionalTxn)
	openingCut := ntx1.snap.cowCut
	var checkpointSawReleased atomic.Bool
	var checkpointCalled atomic.Bool
	cache.testBeforeCheckpointFrontierCapture = func() {
		checkpointCalled.Store(true)
		if openingCut.refs.Load() == 0 && ntx1.snap == nil {
			checkpointSawReleased.Store(true)
		}
	}
	pub1, _ := nativeTxnPublication(t, tx1, "p5-nowal-sync")
	pub1.Entries = nil
	res, err := tx1.CommitNative(pub1, nil, true)
	cache.testBeforeCheckpointFrontierCapture = nil
	if err != nil || !res.LogicalInstalled || !res.Seal.Valid() {
		t.Fatalf("NoWAL sync CommitNative failed: res=%+v err=%v", res, err)
	}
	if !checkpointCalled.Load() {
		t.Fatal("expected Checkpoint to run for NoWAL sync CommitNative")
	}
	if !checkpointSawReleased.Load() {
		t.Fatal("opening cut/snapshot was still pinned when Checkpoint ran on NoWAL sync path")
	}
	if err := tx1.Close(); err != nil {
		t.Fatal(err)
	}
	if err := cache.Close(); err != nil {
		t.Fatal(err)
	}
	if stats := cache.COWMemoryStats(); stats.TotalBytes != 0 || stats.ReservedBytes != 0 || stats.ExternalLeases != 0 {
		t.Fatalf("non-zero COW stats after close: %+v", stats)
	}
}
