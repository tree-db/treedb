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

func TestSemanticCleanupBatchedDrain(t *testing.T) {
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
		if c.semanticCompleted.Load() != total || c.semanticEnqueued != total {
			t.Fatalf("frontier mismatch: completed=%d enqueued=%d want %d", c.semanticCompleted.Load(), c.semanticEnqueued, total)
		}
		if after := c.budget.Stats(); after.ExternalBytes != before.ExternalBytes+failedCharge {
			t.Fatalf("expected only failed record retained: before=%d failedCharge=%d after=%d", before.ExternalBytes, failedCharge, after.ExternalBytes)
		}
		if err := guard.CheckClose(); err != nil {
			t.Fatalf("cleanup guard leaked: %v", err)
		}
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

func TestSemanticCleanupConcurrentDrainAndCloseNoOwnershipRace(t *testing.T) {
	const rounds = 20
	for round := 0; round < rounds; round++ {
		registerNativeBridgeTestCommand()
		cache, _ := nativeBridgeFixture(t, true)
		c := cache.cow
		var notifyErrs atomic.Int64
		cache.notifyError = func(error) {
			notifyErrs.Add(1)
		}

		// Enqueue retired records holding real leases while concurrent direct
		// drains, semanticCleanupLoop, and Close serialize on semanticRunning
		// and ownedCloseGuard.cleanup.
		const totalRecords = 128
		stopHelpers := make(chan struct{})
		var helperWG sync.WaitGroup
		for d := 0; d < 4; d++ {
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

		// Close concurrently while direct drain goroutines are still active;
		// pre-Close records MUST be completely drained before Close returns,
		// with zero ErrDurableRootOwnership or prefix poison.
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
		completed, enqueued := c.semanticCompleted.Load(), c.semanticEnqueued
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

func TestSemanticCleanupPerRecordProgress(t *testing.T) {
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
	// Enqueue ONLY the first record and let a frontier join waiter capture
	// target = 1 and go to sleep on semanticCond BEFORE enqueueing s1 or
	// starting the drain.
	c.semanticMu.Lock()
	c.enqueueSemanticLocked(s0.Release())
	c.semanticMu.Unlock()

	joinErrCh := make(chan error, 1)
	go func() {
		joinErrCh <- db.joinSemanticCleanupFrontier()
	}()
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
	c.semanticMu.Lock()
	if c.semanticWaiters == 0 {
		c.semanticMu.Unlock()
		t.Fatal("frontier waiter did not register before s1 enqueue")
	}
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

	// The sleeping join waiter (target = 1) MUST wake and return nil while
	// s1 is still blocked inside the SAME popped batch.
	select {
	case jErr := <-joinErrCh:
		if jErr != nil {
			close(r1Release)
			<-drainDone
			t.Fatalf("sleeping frontier waiter returned error while s1 blocked: %v", jErr)
		}
	case <-time.After(5 * time.Second):
		close(r1Release)
		<-drainDone
		t.Fatal("sleeping frontier waiter did not wake between records in the same batch")
	}

	completedWhileBlocked := c.semanticCompleted.Load()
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
	finalCompleted := c.semanticCompleted.Load()
	if finalCompleted != 2 {
		t.Fatalf("final semanticCompleted=%d want 2", finalCompleted)
	}
}

func TestStandaloneNativeExactSealNoDeadlockWithNotifyError(t *testing.T) {
	for _, wal := range []bool{false, true} {
		name := "nowal"
		if wal {
			name = "wal"
		}
		t.Run(name, func(t *testing.T) {
			if wal {
				registerNativeBridgeTestCommand()
			}
			cache, backend := nativeBridgeFixture(t, wal)
			commitDone := make(chan struct{})
			notifyErr := errors.New("p5 exact seal destructor failure")
			notifySeen := make(chan struct{}, 1)
			cache.notifyError = func(err error) {
				if errors.Is(err, notifyErr) {
					select {
					case notifySeen <- struct{}{}:
					default:
					}
					// Wait for the exact-seal commit to return. If the exact-seal
					// commit released tx.snap before its Checkpoint/frontier join,
					// this deadlocks forever.
					select {
					case <-commitDone:
					case <-time.After(5 * time.Second):
						t.Error("exact-seal commit deadlocked waiting on NotifyError")
					}
				}
			}

			// Install a seed semantic cut whose destructor fails on retirement.
			tx0, err := backend.BeginPreparedNativeConditionalTxn()
			if err != nil {
				t.Fatal(err)
			}
			pub0, _ := nativeTxnPublication(t, tx0, "p5-exact-seal-seed")
			pub0.Entries = nil
			var intent0 *backenddb.CommandWALIntent
			if wal {
				intent0 = nativeTxnIntent(t, backend, true)
			}
			if res, err := tx0.CommitNative(pub0, intent0, false); err != nil || !res.LogicalInstalled {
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
			seedState, ok := tx1.State().(*testSemanticState)
			if !ok || seedState == nil {
				t.Fatalf("expected *testSemanticState on seeded cut, got %T", tx1.State())
			}
			seedState.finish = func() error { return notifyErr }

			pub1, _ := nativeTxnPublication(t, tx1, "p5-exact-seal-commit")
			pub1.Entries = nil
			var intent1 *backenddb.CommandWALIntent
			if wal {
				intent1 = nativeTxnIntent(t, backend, true)
				if err := intent1.PrepareSealedReceiptWithAdmission(tx1.NativeAllocator()); err != nil {
					t.Fatal(err)
				}
				defer intent1.ReleaseNativeSealedReceipt()
			}
			res, err := tx1.CommitNative(pub1, intent1, true)
			close(commitDone)
			if err != nil || !res.LogicalInstalled || !res.Seal.Valid() {
				t.Fatalf("exact-seal CommitNative failed: res=%+v err=%v", res, err)
			}
			if err := tx1.Close(); err != nil {
				t.Fatal(err)
			}
			select {
			case <-notifySeen:
			case <-time.After(5 * time.Second):
				t.Fatal("expected seeded destructor NotifyError after exact-seal release")
			}
			_ = cache.Close()
		})
	}
}

func TestSemanticCleanupPanicUnwindRestoresSuffixAndReleasesGuard(t *testing.T) {
	db, c := cowCutFixture(t)
	guard := db.backend.(*backenddb.DB).OwnedCallbackCloseGuard()
	db.ownedCloseGuard = guard

	s0 := newTestSemanticState(nil)
	s1 := newTestSemanticState(func() error {
		panic("p5 synthetic cleanup panic")
	})
	s2 := newTestSemanticState(nil)
	s3 := newTestSemanticState(nil)
	c.semanticMu.Lock()
	c.enqueueSemanticLocked(s0.Release())
	c.enqueueSemanticLocked(s1.Release())
	c.enqueueSemanticLocked(s2.Release())
	c.enqueueSemanticLocked(s3.Release())
	c.semanticMu.Unlock()

	var recovered any
	func() {
		defer func() { recovered = recover() }()
		db.drainSemanticCleanup()
	}()
	if recovered == nil {
		t.Fatal("expected panic from s1 to propagate")
	}
	if err := guard.CheckClose(); err != nil {
		t.Fatalf("cleanup guard leaked after panic unwind: %v", err)
	}
	c.semanticMu.Lock()
	runningAfterPanic := c.semanticRunning
	failedAfterPanic := c.semanticFailed
	c.semanticMu.Unlock()
	if runningAfterPanic {
		t.Fatal("semanticRunning stayed true after panic unwind")
	}
	if failedAfterPanic != &s1.cleanup {
		t.Fatalf("panicked record s1 not parked on semanticFailed: got %p want %p", failedAfterPanic, &s1.cleanup)
	}

	// Subsequent drain must process restored FIFO suffix (s2, s3) in order
	// without replaying s1.
	db.drainSemanticCleanup()
	if s0.calls != 1 || s1.calls != 1 || s2.calls != 1 || s3.calls != 1 {
		t.Fatalf("unexpected call counts after suffix drain: s0=%d s1=%d s2=%d s3=%d",
			s0.calls, s1.calls, s2.calls, s3.calls)
	}
	c.semanticMu.Lock()
	head, running, completed, enqueued := c.semanticHead, c.semanticRunning, c.semanticCompleted.Load(), c.semanticEnqueued
	c.semanticMu.Unlock()
	if head != nil || running || completed != 4 || enqueued != 4 {
		t.Fatalf("invalid post-drain state: head=%v running=%t completed=%d enqueued=%d",
			head, running, completed, enqueued)
	}
	if err := guard.CheckClose(); err != nil {
		t.Fatalf("cleanup guard leaked after suffix drain: %v", err)
	}
}

func TestSemanticCleanupFailureWakesWaiterBeforeNotifyErrorReturns(t *testing.T) {
	db, c := cowCutFixture(t)
	db.ownedCloseGuard = db.backend.(*backenddb.DB).OwnedCallbackCloseGuard()

	failErr := errors.New("p5 cleanup failure before notifyError")
	finishStarted := make(chan struct{})
	finishRelease := make(chan struct{})
	notifyStarted := make(chan struct{})
	notifyRelease := make(chan struct{})
	db.notifyError = func(error) {
		close(notifyStarted)
		<-notifyRelease
	}

	s := newTestSemanticState(func() error {
		close(finishStarted)
		<-finishRelease
		return failErr
	})
	c.semanticMu.Lock()
	c.enqueueSemanticLocked(s.Release())
	c.semanticMu.Unlock()

	drainDone := make(chan struct{})
	go func() {
		defer close(drainDone)
		db.drainSemanticCleanup()
	}()

	select {
	case <-finishStarted:
	case <-time.After(5 * time.Second):
		close(finishRelease)
		close(notifyRelease)
		t.Fatal("timed out waiting for cleanup record to start")
	}

	joinErrCh := make(chan error, 1)
	go func() {
		joinErrCh <- db.joinSemanticCleanupFrontier()
	}()

	// Wait until joinSemanticCleanupFrontier is registered as a waiter asleep
	// on semanticCond before allowing Finish to return failErr.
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
	close(finishRelease)

	select {
	case <-notifyStarted:
	case <-time.After(5 * time.Second):
		close(notifyRelease)
		t.Fatal("timed out waiting for notifyError entry")
	}

	// Waiter MUST wake and observe failErr while notifyError is still blocked.
	select {
	case jErr := <-joinErrCh:
		if !errors.Is(jErr, failErr) {
			close(notifyRelease)
			<-drainDone
			t.Fatalf("expected join err %v while notifyError blocked, got %v", failErr, jErr)
		}
	case <-time.After(5 * time.Second):
		close(notifyRelease)
		<-drainDone
		t.Fatal("frontier waiter stalled behind blocked notifyError")
	}

	close(notifyRelease)
	<-drainDone
}

type p5PanicRefund struct {
	calls atomic.Int64
}

func (r *p5PanicRefund) Close() {
	r.calls.Add(1)
	panic("p5 synthetic refund panic")
}

func TestSemanticCleanupRefundPanicMarksTerminalWithoutCompleting(t *testing.T) {
	db, c := cowCutFixture(t)
	guard := db.backend.(*backenddb.DB).OwnedCallbackCloseGuard()
	db.ownedCloseGuard = guard

	refund := &p5PanicRefund{}
	s0 := newTestSemanticState(nil)
	s0.refund = refund
	s1 := newTestSemanticState(nil)
	c.semanticMu.Lock()
	c.enqueueSemanticLocked(s0.Release())
	c.enqueueSemanticLocked(s1.Release())
	c.semanticMu.Unlock()

	var recovered any
	func() {
		defer func() { recovered = recover() }()
		db.drainSemanticCleanup()
	}()
	if recovered == nil {
		t.Fatal("expected refund panic to propagate")
	}
	if refund.calls.Load() != 1 {
		t.Fatalf("refund calls=%d want 1", refund.calls.Load())
	}
	if err := guard.CheckClose(); err != nil {
		t.Fatalf("cleanup guard leaked after refund panic: %v", err)
	}
	c.semanticMu.Lock()
	running := c.semanticRunning
	termErr := c.semanticTerminalErr
	completed := c.semanticCompleted.Load()
	c.semanticMu.Unlock()
	if running {
		t.Fatal("semanticRunning stayed true after refund panic")
	}
	if termErr == nil {
		t.Fatal("expected semanticTerminalErr recorded on interrupted refund")
	}
	if completed != 0 {
		t.Fatalf("interrupted refund was reported as completed: semanticCompleted=%d want 0", completed)
	}
	if !c.hasPendingSemanticCleanup() {
		t.Fatal("expected hasPendingSemanticCleanup() == true after interrupted refund")
	}
	if jErr := db.joinSemanticCleanupFrontier(); jErr == nil {
		t.Fatal("expected joinSemanticCleanupFrontier to return error after interrupted refund")
	}
	stats := make(map[string]string)
	db.cowStatsInto(stats)
	if stats["treedb.cache.cow.semantic_failed"] != "1" {
		t.Fatalf("expected semantic_failed=1 in cow stats, got %q", stats["treedb.cache.cow.semantic_failed"])
	}
	if stats["treedb.cache.cow.semantic_pending"] != "2" {
		t.Fatalf("expected semantic_pending=2 in cow stats, got %q", stats["treedb.cache.cow.semantic_pending"])
	}

	// Drain untouched suffix s1; interrupted refund must NOT replay and
	// terminal close check must refuse to refund c.lease.
	db.drainSemanticCleanup()
	if s1.calls != 1 || refund.calls.Load() != 1 {
		t.Fatalf("unexpected calls after suffix drain: s1=%d refund=%d", s1.calls, refund.calls.Load())
	}
	if c.semanticCompleted.Load() != 1 {
		t.Fatalf("expected only s1 completed: semanticCompleted=%d want 1", c.semanticCompleted.Load())
	}
	c.readClosed.Store(true)
	c.semanticMu.Lock()
	c.closeCleanupDone = true
	c.semanticMu.Unlock()
	c.activeCuts.Store(0)
	if term, ready := db.semanticCleanupTerminalState(); !term || !ready {
		t.Fatalf("expected terminal close state, got term=%t ready=%t", term, ready)
	}
	c.semanticMu.Lock()
	leaseStillHeld := c.lease != nil
	c.semanticMu.Unlock()
	if !leaseStillHeld {
		t.Fatal("semanticCleanupTerminalState refunded c.lease despite interrupted refund terminal error")
	}
}
