package collections

import (
	"fmt"
	"math"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"
)

func TestW21TransactionSizeGuard(t *testing.T) {
	if got := unsafe.Sizeof(Transaction{}); got > 296 {
		t.Fatalf("sizeof(Transaction) regressed to %d bytes (limit 296)", got)
	}
}

func TestW21ActiveTxnPinnedFastPathZeroRecomputes(t *testing.T) {
	mgr := &CollectionManager{}
	mgr.txnSeq.Store(10)

	pin := &Transaction{manager: mgr, startSeq: 10}
	mgr.activeTxnCount.Add(1)
	mgr.registerActiveTxn(pin, pin.startSeq)

	mgr.txnSeq.Store(20)
	newer := &Transaction{manager: mgr, startSeq: 20}
	mgr.activeTxnCount.Add(1)
	mgr.registerActiveTxn(newer, newer.startSeq)

	mgr.txnActiveRecomputes.Store(0)

	// Open, refresh, and close 500 newer txns across all 64 shards while pin holds seq=10.
	for i := 0; i < 500; i++ {
		seq := mgr.txnSeq.Add(1)
		tx := &Transaction{manager: mgr, startSeq: seq}
		mgr.activeTxnCount.Add(1)
		mgr.registerActiveTxn(tx, seq)
		if got := mgr.minActiveTxnSeq(nil); got != 10 {
			t.Fatalf("iter %d: minActiveTxnSeq(nil)=%d, want 10", i, got)
		}
		if got := mgr.minActiveTxnSeq(tx); got != 10 {
			t.Fatalf("iter %d: minActiveTxnSeq(tx)=%d, want 10", i, got)
		}
		nextSeq := mgr.txnSeq.Add(1)
		adv, newMin := mgr.updateActiveTxnSeq(tx, nextSeq)
		if adv || newMin != 10 {
			t.Fatalf("iter %d: updateActiveTxnSeq=(%v, %d), want (false, 10)", i, adv, newMin)
		}
		adv, newMin = mgr.unregisterActiveTxn(tx)
		mgr.activeTxnCount.Add(-1)
		if adv || newMin != 10 {
			t.Fatalf("iter %d: unregisterActiveTxn=(%v, %d), want (false, 10)", i, adv, newMin)
		}
	}

	if got := mgr.txnActiveRecomputes.Load(); got != 0 {
		t.Fatalf("expected 0 global recomputes while pinned, got %d", got)
	}

	// Closing the pinning txn must advance txnMinActiveSeq to 20 in exactly 1 recompute.
	adv, newMin := mgr.unregisterActiveTxn(pin)
	mgr.activeTxnCount.Add(-1)
	if !adv || newMin != 20 {
		t.Fatalf("unregister pin=(%v, %d), want (true, 20)", adv, newMin)
	}
	if got := mgr.txnActiveRecomputes.Load(); got != 1 {
		t.Fatalf("expected 1 recompute after closing pin, got %d", got)
	}
	if got := mgr.minActiveTxnSeq(nil); got != 20 {
		t.Fatalf("minActiveTxnSeq(nil)=%d, want 20", got)
	}

	// Closing newer drains all active txns and advances min to current txnSeq.
	curSeq := mgr.txnSeq.Load()
	adv, newMin = mgr.unregisterActiveTxn(newer)
	mgr.activeTxnCount.Add(-1)
	if !adv || newMin != curSeq {
		t.Fatalf("unregister newer=(%v, %d), want (true, %d)", adv, newMin, curSeq)
	}
	if got := mgr.minActiveTxnSeq(nil); got != curSeq {
		t.Fatalf("minActiveTxnSeq(nil) when idle=%d, want %d", got, curSeq)
	}
}

func TestW21ActiveTxnShardsLinearizableStress(t *testing.T) {
	mgr := &CollectionManager{}
	mgr.txnSeq.Store(1)

	workers := runtime.GOMAXPROCS(0)
	if workers < 4 {
		workers = 4
	}
	if workers > 16 {
		workers = 16
	}
	const itersPerWorker = 400

	var stopCommitter atomic.Bool
	var committerWG sync.WaitGroup
	committerWG.Add(1)
	go func() {
		defer committerWG.Done()
		for !stopCommitter.Load() {
			mgr.txnSeq.Add(1)
			runtime.Gosched()
		}
	}()

	var errCh = make(chan error, workers)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			tbl := getTxnActiveShards(mgr)
			for i := 0; i < itersPerWorker; i++ {
				tx := &Transaction{manager: mgr}
				shard := &tbl.shards[txnActiveShardIndex(tx)]
				shard.mu.Lock()
				prevActive := mgr.activeTxnCount.Add(1) - 1
				s0 := mgr.txnSeq.Load()
				shard.pendingSeq.Store(s0)
				startSeq := mgr.txnSeq.Load()
				tx.startSeq = startSeq
				if shard.seqs == nil {
					shard.seqs = make(map[*Transaction]uint64, 4)
				}
				shard.seqs[tx] = startSeq
				if startSeq < shard.minSeq.Load() {
					shard.minSeq.Store(startSeq)
				}
				shard.pendingSeq.Store(math.MaxUint64)
				shard.mu.Unlock()
				if startSeq < mgr.txnMinActiveSeq.Load() {
					mgr.lowerTxnMinActiveSeq(startSeq)
				} else if prevActive == 0 && mgr.txnMinActiveSeq.Load() < startSeq {
					mgr.recomputeGlobalMinActiveSeq(false)
				}

				// Safety invariant: minActiveTxnSeq(nil) must NEVER exceed tx's startSeq.
				if got := mgr.minActiveTxnSeq(nil); got > tx.startSeq {
					errCh <- fmt.Errorf("worker %d iter %d: minActiveTxnSeq(nil)=%d > startSeq=%d", id, i, got, tx.startSeq)
					mgr.unregisterActiveTxn(tx)
					mgr.activeTxnCount.Add(-1)
					return
				}

				// Exercise updateActiveTxnSeq (snapshot refresh) on every 3rd iteration.
				if i%3 == 0 {
					refreshed := mgr.txnSeq.Load()
					if refreshed > tx.startSeq {
						tx.startSeq = refreshed
						mgr.updateActiveTxnSeq(tx, refreshed)
						if got := mgr.minActiveTxnSeq(nil); got > tx.startSeq {
							errCh <- fmt.Errorf("worker %d iter %d after refresh: minActiveTxnSeq(nil)=%d > startSeq=%d", id, i, got, tx.startSeq)
							mgr.unregisterActiveTxn(tx)
							mgr.activeTxnCount.Add(-1)
							return
						}
					}
				}

				// Exercise exclude path.
				_ = mgr.minActiveTxnSeq(tx)

				mgr.unregisterActiveTxn(tx)
				mgr.activeTxnCount.Add(-1)
			}
		}(w)
	}

	wg.Wait()
	stopCommitter.Store(true)
	committerWG.Wait()
	close(errCh)

	for err := range errCh {
		t.Fatal(err)
	}

	// Liveness invariant: after all txns exit, every shard must be empty and
	// minActiveTxnSeq must not remain pinned below txnSeq.
	if got := mgr.activeTxnCount.Load(); got != 0 {
		t.Fatalf("activeTxnCount=%d, want 0", got)
	}
	tbl := mgr.txnActiveShards.Load()
	for i := range tbl.shards {
		s := &tbl.shards[i]
		s.mu.Lock()
		n := len(s.seqs)
		sMin := s.minSeq.Load()
		pSeq := s.pendingSeq.Load()
		s.mu.Unlock()
		if n != 0 || sMin != math.MaxUint64 || pSeq != math.MaxUint64 {
			t.Fatalf("shard %d not clean after drain: len=%d minSeq=%d pendingSeq=%d", i, n, sMin, pSeq)
		}
	}
	if got, want := mgr.minActiveTxnSeq(nil), mgr.txnSeq.Load(); got != want {
		t.Fatalf("idle minActiveTxnSeq(nil)=%d, want txnSeq=%d", got, want)
	}
}

func TestW21ActiveTxnDekkerWinnerShardNoPermanentPin(t *testing.T) {
	mgr := &CollectionManager{}
	mgr.txnSeq.Store(1)

	// Repeatedly race oldest + second-oldest unregistration across shards while
	// a survivor sits at a higher seq. Without the Dekker winnerShard re-check,
	// txnMinActiveSeq can stay permanently pinned at the exited second-oldest seq.
	for round := 0; round < 300; round++ {
		seq1 := mgr.txnSeq.Add(1)
		tx1 := &Transaction{manager: mgr, startSeq: seq1}
		mgr.activeTxnCount.Add(1)
		mgr.registerActiveTxn(tx1, seq1)

		seq2 := mgr.txnSeq.Add(1)
		tx2 := &Transaction{manager: mgr, startSeq: seq2}
		mgr.activeTxnCount.Add(1)
		mgr.registerActiveTxn(tx2, seq2)

		seq3 := mgr.txnSeq.Add(1)
		tx3 := &Transaction{manager: mgr, startSeq: seq3}
		mgr.activeTxnCount.Add(1)
		mgr.registerActiveTxn(tx3, seq3)

		var start sync.WaitGroup
		start.Add(1)
		var done sync.WaitGroup
		done.Add(2)
		go func() {
			defer done.Done()
			start.Wait()
			mgr.unregisterActiveTxn(tx1)
			mgr.activeTxnCount.Add(-1)
		}()
		go func() {
			defer done.Done()
			start.Wait()
			mgr.unregisterActiveTxn(tx2)
			mgr.activeTxnCount.Add(-1)
		}()
		start.Done()
		done.Wait()

		if got := mgr.txnMinActiveSeq.Load(); got != seq3 {
			t.Fatalf("round %d: txnMinActiveSeq=%d remained pinned below survivor seq3=%d", round, got, seq3)
		}

		mgr.unregisterActiveTxn(tx3)
		mgr.activeTxnCount.Add(-1)
	}
}

func TestW21PruneWaiterHolderSkipsWaitMuWhenUncontended(t *testing.T) {
	tbl := &txnRowLockTable{}
	kHot := txnKeyID{collection: "c", docID: "hot"}
	kCold := txnKeyID{collection: "c", docID: "cold"}

	holderHot := &Transaction{}
	waiterHot := &Transaction{}
	holderCold := &Transaction{}

	if ok, _ := tbl.tryAcquire(kHot, holderHot, RowLockModeUpdate); !ok {
		t.Fatalf("expected holderHot to acquire kHot")
	}
	ok, waitCh, deadlock := tbl.tryAcquireOrWait(kHot, waiterHot, RowLockModeUpdate)
	if ok || deadlock || waitCh == nil {
		t.Fatalf("expected waiterHot to queue on kHot, got ok=%v deadlock=%v waitCh=%v", ok, deadlock, waitCh)
	}
	if tbl.waiterCount.Load() == 0 {
		t.Fatalf("expected waiterCount > 0 while waiterHot is waiting on kHot")
	}

	if ok, _ := tbl.tryAcquire(kCold, holderCold, RowLockModeUpdate); !ok {
		t.Fatalf("expected holderCold to acquire kCold")
	}

	// Hold tbl.waitMu on the test goroutine. If restoreMode or releaseOne on
	// uncontended kCold touches tbl.waitMu, the goroutine will block and fail.
	tbl.waitMu.Lock()
	done := make(chan struct{})
	go func() {
		tbl.restoreMode(holderCold, kCold, RowLockModeShare)
		tbl.releaseOne(holderCold, kCold)
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		tbl.waitMu.Unlock()
		t.Fatalf("restoreMode/releaseOne on uncontended key blocked on global waitMu")
	}
	tbl.waitMu.Unlock()

	// Verify waiterHot is still intact on kHot and is properly pruned when holderHot releases.
	tbl.waitMu.Lock()
	w, exists := tbl.waiting[waiterHot]
	tbl.waitMu.Unlock()
	if !exists || len(w.holders) != 1 || w.holders[0] != holderHot {
		t.Fatalf("expected waiterHot still waiting on holderHot, got exists=%v waiter=%+v", exists, w)
	}

	tbl.releaseOne(holderHot, kHot)

	select {
	case <-waitCh:
	case <-time.After(2 * time.Second):
		t.Fatalf("expected waiterHot to be woken after holderHot released kHot")
	}
	tbl.waitMu.Lock()
	_, stillWaiting := tbl.waiting[waiterHot]
	tbl.waitMu.Unlock()
	if stillWaiting {
		t.Fatalf("expected waiterHot to be pruned from waiting map after holderHot released kHot")
	}
	tbl.clearWait(waiterHot)
}

func TestW21DetectDeadlockZeroAllocsAndNoPointerPinning(t *testing.T) {
	tbl := &txnRowLockTable{
		waiting: make(map[*Transaction]txnRowLockWaiter, 8),
	}
	k1 := txnKeyID{collection: "c", docID: "1"}
	k2 := txnKeyID{collection: "c", docID: "2"}
	k3 := txnKeyID{collection: "c", docID: "3"}

	txA := &Transaction{}
	txB := &Transaction{}
	txC := &Transaction{}
	txD := &Transaction{}
	txTarget := &Transaction{}

	// Chain: txB -> txC -> txD -> txA (cycle when self=txA), plus branch txC -> txTarget.
	tbl.waiting[txB] = txnRowLockWaiter{key: k1, mode: RowLockModeUpdate, holders: []*Transaction{txC}}
	tbl.waiting[txC] = txnRowLockWaiter{key: k2, mode: RowLockModeUpdate, holders: []*Transaction{txD}}
	tbl.waiting[txD] = txnRowLockWaiter{key: k3, mode: RowLockModeUpdate, holders: []*Transaction{txA}}

	startHolders := []*Transaction{txB}
	extraNode := &txnRowLockQueueNode{tx: txTarget}

	tbl.waitMu.Lock()
	if !tbl.detectDeadlockLocked(txA, startHolders) {
		tbl.waitMu.Unlock()
		t.Fatalf("expected detectDeadlockLocked to detect cycle A->B->C->D->A")
	}
	if tbl.detectDeadlockLocked(txTarget, startHolders) {
		tbl.waitMu.Unlock()
		t.Fatalf("expected detectDeadlockLocked to return false when no cycle")
	}
	if !tbl.detectDeadlockForTargetsLocked(txTarget, startHolders, &txnRowLockQueueNode{tx: txD}) {
		tbl.waitMu.Unlock()
		t.Fatalf("expected detectDeadlockForTargetsLocked to reach extra target txD")
	}
	if tbl.detectDeadlockForTargetsLocked(txTarget, startHolders, extraNode) {
		tbl.waitMu.Unlock()
		t.Fatalf("expected detectDeadlockForTargetsLocked to return false when unreachable")
	}

	// Verify no *Transaction pointers remain pinned in scratch after calls.
	if len(tbl.deadlockVisited) != 0 {
		tbl.waitMu.Unlock()
		t.Fatalf("expected deadlockVisited cleared, got len=%d", len(tbl.deadlockVisited))
	}
	fullStack := tbl.deadlockStack[:cap(tbl.deadlockStack)]
	for i, p := range fullStack {
		if p != nil {
			tbl.waitMu.Unlock()
			t.Fatalf("deadlockStack[%d] pinned non-nil *Transaction pointer", i)
		}
	}
	tbl.waitMu.Unlock()

	// Verify 0 allocs/op after warmup for both detectDeadlockLocked and detectDeadlockForTargetsLocked.
	allocsDirect := testing.AllocsPerRun(100, func() {
		tbl.waitMu.Lock()
		_ = tbl.detectDeadlockLocked(txA, startHolders)
		_ = tbl.detectDeadlockLocked(txTarget, startHolders)
		tbl.waitMu.Unlock()
	})
	if allocsDirect != 0 {
		t.Fatalf("detectDeadlockLocked allocs/op = %.2f, want 0", allocsDirect)
	}

	allocsTargets := testing.AllocsPerRun(100, func() {
		tbl.waitMu.Lock()
		_ = tbl.detectDeadlockForTargetsLocked(txTarget, startHolders, extraNode)
		tbl.waitMu.Unlock()
	})
	if allocsTargets != 0 {
		t.Fatalf("detectDeadlockForTargetsLocked allocs/op = %.2f, want 0", allocsTargets)
	}

	// Verify oversized scratch (> txnRowLockDeadlockScratchMaxCap) is dropped on release.
	tbl.waitMu.Lock()
	bigVisited := make(map[*Transaction]struct{}, txnRowLockDeadlockScratchMaxCap+16)
	bigStack := make([]*Transaction, 0, txnRowLockDeadlockScratchMaxCap+16)
	for i := 0; i < txnRowLockDeadlockScratchMaxCap+1; i++ {
		tx := &Transaction{}
		bigVisited[tx] = struct{}{}
		bigStack = append(bigStack, tx)
	}
	tbl.releaseDeadlockScratchLocked(bigVisited, bigStack)
	if tbl.deadlockVisited != nil || tbl.deadlockStack != nil {
		tbl.waitMu.Unlock()
		t.Fatalf("expected oversized deadlock scratch to be dropped on release")
	}
	tbl.waitMu.Unlock()

	// Re-warm and verify wakeAllAndClear clears scratch.
	tbl.waitMu.Lock()
	_ = tbl.detectDeadlockLocked(txA, startHolders)
	tbl.waitMu.Unlock()
	tbl.wakeAllAndClear()
	tbl.waitMu.Lock()
	if tbl.deadlockVisited != nil || tbl.deadlockStack != nil {
		tbl.waitMu.Unlock()
		t.Fatalf("expected wakeAllAndClear to clear deadlockVisited and deadlockStack")
	}
	tbl.waitMu.Unlock()
}

func TestW21RowLockConcurrentContentionAndDeadlockStress(t *testing.T) {
	tbl := &txnRowLockTable{}
	hotKeys := []txnKeyID{
		{collection: "c", docID: "hot-0"},
		{collection: "c", docID: "hot-1"},
		{collection: "c", docID: "hot-2"},
		{collection: "c", docID: "hot-3"},
	}

	workers := runtime.GOMAXPROCS(0)
	if workers < 4 {
		workers = 4
	}
	if workers > 12 {
		workers = 12
	}

	var wg sync.WaitGroup
	// Half the workers hammer hot contended keys with deadlock detection;
	// half hammer disjoint uncontended keys.
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			if id%2 == 0 {
				for iter := 0; iter < 150; iter++ {
					tx := &Transaction{}
					k1 := hotKeys[(id+iter)%len(hotKeys)]
					k2 := hotKeys[(id+iter+1)%len(hotKeys)]
					held := make([]txnKeyID, 0, 2)
					for _, k := range []txnKeyID{k1, k2} {
						acquired, waitCh, deadlock := tbl.tryAcquireOrWait(k, tx, RowLockModeUpdate)
						if deadlock {
							tbl.clearWait(tx)
							break
						}
						if !acquired {
							select {
							case <-waitCh:
							case <-time.After(2 * time.Millisecond):
							}
							tbl.clearWait(tx)
							break
						}
						held = append(held, k)
					}
					for _, k := range held {
						tbl.releaseOne(tx, k)
					}
				}
			} else {
				coldKey := txnKeyID{collection: "c", docID: fmt.Sprintf("cold-%d", id)}
				for iter := 0; iter < 1000; iter++ {
					tx := &Transaction{}
					if ok, _ := tbl.tryAcquire(coldKey, tx, RowLockModeUpdate); !ok {
						t.Errorf("worker %d iter %d: failed to acquire disjoint cold key", id, iter)
						return
					}
					if iter%4 == 0 {
						tbl.restoreMode(tx, coldKey, RowLockModeShare)
					}
					tbl.releaseOne(tx, coldKey)
				}
			}
		}(w)
	}
	wg.Wait()

	if got := tbl.totalLocks(); got != 0 {
		t.Fatalf("expected 0 retained locks after stress, got %d", got)
	}
	if got := tbl.waiterCount.Load(); got != 0 {
		t.Fatalf("expected waiterCount=0 after stress, got %d", got)
	}
	if got := tbl.queuedCount.Load(); got != 0 {
		t.Fatalf("expected queuedCount=0 after stress, got %d", got)
	}
}

func BenchmarkW21ActiveTxnBeginUnregisterParallel(b *testing.B) {
	mgr := &CollectionManager{}
	mgr.txnSeq.Store(1)

	pin := &Transaction{manager: mgr, startSeq: 1}
	mgr.activeTxnCount.Add(1)
	mgr.registerActiveTxn(pin, 1)
	mgr.txnSeq.Store(2)
	defer func() {
		mgr.unregisterActiveTxn(pin)
		mgr.activeTxnCount.Add(-1)
	}()

	tbl := getTxnActiveShards(mgr)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		tx := &Transaction{manager: mgr}
		shard := &tbl.shards[txnActiveShardIndex(tx)]
		for pb.Next() {
			shard.mu.Lock()
			mgr.activeTxnCount.Add(1)
			s0 := mgr.txnSeq.Load()
			shard.pendingSeq.Store(s0)
			startSeq := mgr.txnSeq.Load()
			tx.startSeq = startSeq
			if shard.seqs == nil {
				shard.seqs = make(map[*Transaction]uint64, 4)
			}
			shard.seqs[tx] = startSeq
			if startSeq < shard.minSeq.Load() {
				shard.minSeq.Store(startSeq)
			}
			shard.pendingSeq.Store(math.MaxUint64)
			shard.mu.Unlock()
			mgr.unregisterActiveTxn(tx)
			mgr.activeTxnCount.Add(-1)
		}
	})
}

func BenchmarkW21DetectDeadlockLocked(b *testing.B) {
	tbl := &txnRowLockTable{
		waiting: make(map[*Transaction]txnRowLockWaiter, 8),
	}
	k1 := txnKeyID{collection: "c", docID: "1"}
	k2 := txnKeyID{collection: "c", docID: "2"}
	k3 := txnKeyID{collection: "c", docID: "3"}
	txA := &Transaction{}
	txB := &Transaction{}
	txC := &Transaction{}
	txD := &Transaction{}
	tbl.waiting[txB] = txnRowLockWaiter{key: k1, mode: RowLockModeUpdate, holders: []*Transaction{txC}}
	tbl.waiting[txC] = txnRowLockWaiter{key: k2, mode: RowLockModeUpdate, holders: []*Transaction{txD}}
	tbl.waiting[txD] = txnRowLockWaiter{key: k3, mode: RowLockModeUpdate, holders: []*Transaction{txA}}
	startHolders := []*Transaction{txB}

	// Warm scratch once.
	tbl.waitMu.Lock()
	_ = tbl.detectDeadlockLocked(txA, startHolders)
	tbl.waitMu.Unlock()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tbl.waitMu.Lock()
		_ = tbl.detectDeadlockLocked(txA, startHolders)
		tbl.waitMu.Unlock()
	}
}

func BenchmarkW21UncontendedReleaseWithActiveWaiter(b *testing.B) {
	tbl := &txnRowLockTable{}
	kHot := txnKeyID{collection: "c", docID: "hot"}
	holderHot := &Transaction{}
	waiterHot := &Transaction{}
	_, _ = tbl.tryAcquire(kHot, holderHot, RowLockModeUpdate)
	_, _, _ = tbl.tryAcquireOrWait(kHot, waiterHot, RowLockModeUpdate)
	defer func() {
		tbl.clearWait(waiterHot)
		tbl.releaseOne(holderHot, kHot)
	}()

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		tx := &Transaction{}
		key := txnKeyID{collection: "c", docID: fmt.Sprintf("cold-%p", tx)}
		for pb.Next() {
			_, _ = tbl.tryAcquire(key, tx, RowLockModeUpdate)
			tbl.releaseOne(tx, key)
		}
	})
}

func TestW21ActiveTxnShardsPreallocatedNoColdShardMapAllocs(t *testing.T) {
	mgr := &CollectionManager{}
	mgr.txnSeq.Store(1)

	// Preallocate one distinct *Transaction pointer per shard so we deterministically
	// exercise the very first insert into every one of the 64 shards.
	var byShard [txnActiveShardCount]*Transaction
	filled := 0
	for filled < txnActiveShardCount {
		tx := &Transaction{manager: mgr, startSeq: uint64(filled + 2)}
		idx := txnActiveShardIndex(tx)
		if byShard[idx] == nil {
			byShard[idx] = tx
			filled++
		}
	}

	// Lazily initialize the 64-shard table once (without touching any shard).
	tbl := getTxnActiveShards(mgr)
	if tbl == nil {
		t.Fatal("expected txnActiveShards to be initialized")
	}
	for i := range tbl.shards {
		if tbl.shards[i].seqs == nil {
			t.Fatalf("shard %d seqs map not preallocated by newTxnActiveShardTable", i)
		}
		if len(tbl.shards[i].seqs) != 0 {
			t.Fatalf("shard %d seqs map not empty after init: len=%d", i, len(tbl.shards[i].seqs))
		}
	}

	// Measure total allocations (not truncated average) across the very first
	// registerActiveTxn+unregisterActiveTxn into all 64 previously untouched shards.
	prevProcs := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(prevProcs)
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for _, tx := range byShard {
		mgr.activeTxnCount.Add(1)
		mgr.registerActiveTxn(tx, tx.startSeq)
		mgr.unregisterActiveTxn(tx)
		mgr.activeTxnCount.Add(-1)
	}
	runtime.ReadMemStats(&after)
	if got := after.Mallocs - before.Mallocs; got != 0 {
		t.Fatalf("first insert+delete across all %d cold shards allocated %d times, want 0", txnActiveShardCount, got)
	}
}
