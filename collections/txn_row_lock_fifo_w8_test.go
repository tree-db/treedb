package collections

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestW8_TailStall_RowLockStrictFIFOOrderAndAntiBarging(t *testing.T) {
	tbl := &txnRowLockTable{}
	key := txnKeyID{collection: "fifo", docID: "hot-1"}

	tx0 := &Transaction{}
	tx1 := &Transaction{}
	tx2 := &Transaction{}
	tx3 := &Transaction{}
	tx4 := &Transaction{}
	txBargeNoWait := &Transaction{}
	txBargeBlock := &Transaction{}

	acq, waitCh, deadlock, closed := tbl.tryAcquireCore(key, tx0, RowLockModeUpdate, true)
	if !acq || waitCh != nil || deadlock || closed {
		t.Fatalf("tx0 acquire = (%v, %v, %v, %v), want (true, nil, false, false)", acq, waitCh, deadlock, closed)
	}

	waiters := []*Transaction{tx1, tx2, tx3, tx4}
	chs := make([]<-chan struct{}, len(waiters))
	for i, w := range waiters {
		acq, ch, dl, cl := tbl.tryAcquireCore(key, w, RowLockModeUpdate, true)
		if acq || ch == nil || dl || cl {
			t.Fatalf("waiter %d acquire = (%v, %v, %v, %v), want (false, non-nil, false, false)", i+1, acq, ch, dl, cl)
		}
		chs[i] = ch
	}

	// Releasing tx0 must wake ONLY tx1 (head) and must NOT wake tx2..tx4.
	tbl.releaseOne(tx0, key)
	select {
	case <-chs[0]:
	default:
		t.Fatalf("expected tx1 (waitHead) to be woken on tx0 release")
	}
	for i := 1; i < len(chs); i++ {
		select {
		case <-chs[i]:
			t.Fatalf("unexpected thundering-herd wakeup for waiter %d while tx1 is at head", i+1)
		default:
		}
	}

	// Anti-barging: NOWAIT arrival during unheld handoff must NOT steal lock from tx1.
	if acq, ch, dl, cl := tbl.tryAcquireCoreWithWait(key, txBargeNoWait, RowLockModeUpdate, false, false); acq || ch != nil || dl || cl {
		t.Fatalf("NOWAIT barger during handoff = (%v, %v, %v, %v), want (false, nil, false, false)", acq, ch, dl, cl)
	}
	// Anti-barging: blocking arrival during unheld handoff must queue at tail behind tx4.
	acq, bargeCh, dl, cl := tbl.tryAcquireCore(key, txBargeBlock, RowLockModeUpdate, true)
	if acq || bargeCh == nil || dl || cl {
		t.Fatalf("blocking barger during handoff = (%v, %v, %v, %v), want (false, non-nil, false, false)", acq, bargeCh, dl, cl)
	}
	// Anti-barging: tx2 (behind tx1) cannot jump ahead of tx1.
	if acq, ch2, dl, cl := tbl.tryAcquireCore(key, tx2, RowLockModeUpdate, true); acq || ch2 == nil || dl || cl {
		t.Fatalf("tx2 jumping ahead of tx1 = (%v, %v, %v, %v), want (false, non-nil, false, false)", acq, ch2, dl, cl)
	} else {
		chs[1] = ch2
	}

	// Drain in exact FIFO order: tx1 -> tx2 -> tx3 -> tx4 -> txBargeBlock.
	ordered := []*Transaction{tx1, tx2, tx3, tx4, txBargeBlock}
	orderedChs := []<-chan struct{}{chs[0], chs[1], chs[2], chs[3], bargeCh}
	for i, w := range ordered {
		select {
		case <-orderedChs[i]:
		default:
			t.Fatalf("expected waiter %d to be woken before acquiring", i+1)
		}
		// Retry WITHOUT clearWait: preserves head position and grants lock cleanly.
		acq, ch, dl, cl := tbl.tryAcquireCore(key, w, RowLockModeUpdate, true)
		if !acq || ch != nil || dl || cl {
			t.Fatalf("waiter %d acquire at head = (%v, %v, %v, %v), want (true, nil, false, false)", i+1, acq, ch, dl, cl)
		}
		// Verify later waiters are still asleep while waiter i holds the lock.
		for j := i + 1; j < len(orderedChs); j++ {
			select {
			case <-orderedChs[j]:
				t.Fatalf("waiter %d woken prematurely while waiter %d holds lock", j+1, i+1)
			default:
			}
		}
		tbl.releaseOne(w, key)
	}

	if got := tbl.totalLocks(); got != 0 {
		t.Fatalf("totalLocks after full FIFO drain = %d, want 0", got)
	}
	if got := tbl.waiterCount.Load(); got != 0 {
		t.Fatalf("waiterCount after full FIFO drain = %d, want 0", got)
	}
}

func TestW8_TailStall_RowLockFIFOFairness(t *testing.T) {
	t.Run("hot_key_zero_consecutive_self_reacquire_starvation", func(t *testing.T) {
		tbl := &txnRowLockTable{}
		key := txnKeyID{collection: "fair", docID: "hot"}

		const (
			workers        = 6
			itersPerWorker = 40
		)
		var (
			wg        sync.WaitGroup
			startGate = make(chan struct{})
			seq       atomic.Int64
			mu        sync.Mutex
			grants    = make([]int, 0, workers*itersPerWorker)
			maxWaitNs atomic.Int64
		)
		// Hold initial lock so all workers enqueue before the gate opens.
		initTx := &Transaction{}
		if acq, _ := tbl.tryAcquire(key, initTx, RowLockModeUpdate); !acq {
			t.Fatalf("initTx acquire failed")
		}

		var ready atomic.Int32
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		for id := 0; id < workers; id++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				tx := &Transaction{}
				for it := 0; it < itersPerWorker; it++ {
					waitStart := time.Now()
					for {
						acq, waitCh, dl, cl := tbl.tryAcquireCore(key, tx, RowLockModeUpdate, true)
						if cl || dl {
							t.Errorf("worker %d iter %d unexpected closed=%v deadlock=%v", id, it, cl, dl)
							return
						}
						if acq {
							break
						}
						if it == 0 && ready.Add(1) == workers {
							close(startGate)
						}
						select {
						case <-waitCh:
						case <-ctx.Done():
							tbl.clearWait(tx)
							t.Errorf("worker %d iter %d timed out waiting for lock", id, it)
							return
						}
					}
					if d := time.Since(waitStart).Nanoseconds(); d > maxWaitNs.Load() {
						for {
							cur := maxWaitNs.Load()
							if d <= cur || maxWaitNs.CompareAndSwap(cur, d) {
								break
							}
						}
					}
					seq.Add(1)
					mu.Lock()
					grants = append(grants, id)
					mu.Unlock()
					// Brief critical section while other workers are queued.
					time.Sleep(150 * time.Microsecond)
					tbl.releaseOne(tx, key)
				}
			}(id)
		}

		// Wait until all workers are queued behind initTx, then release.
		select {
		case <-startGate:
		case <-ctx.Done():
			tbl.releaseOne(initTx, key)
			t.Fatalf("timed out waiting for workers to enqueue")
		}
		tbl.releaseOne(initTx, key)
		wg.Wait()

		if got := len(grants); got != workers*itersPerWorker {
			t.Fatalf("total grants = %d, want %d", got, workers*itersPerWorker)
		}
		if got := tbl.totalLocks(); got != 0 {
			t.Fatalf("totalLocks after fairness run = %d, want 0", got)
		}

		// Analyze turn fairness in the steady-state middle window where all workers are active.
		// Under strict FIFO anti-barging, no worker can barge ahead of queued peers repeatedly.
		windowStart := workers
		windowEnd := len(grants) - workers*2
		maxSelfStreak := 0
		curStreak := 1
		for i := windowStart + 1; i < windowEnd; i++ {
			if grants[i] == grants[i-1] {
				curStreak++
				if curStreak > maxSelfStreak {
					maxSelfStreak = curStreak
				}
			} else {
				curStreak = 1
			}
		}
		// Count grants per worker in the first half of steady-state to detect starvation skew.
		halfEnd := len(grants) / 2
		counts := make([]int, workers)
		for i := 0; i < halfEnd; i++ {
			counts[grants[i]]++
		}
		minC, maxC := counts[0], counts[0]
		for _, c := range counts[1:] {
			if c < minC {
				minC = c
			}
			if c > maxC {
				maxC = c
			}
		}
		if maxSelfStreak > 2 {
			t.Fatalf("hot-key barging detected: max consecutive self-reacquire streak = %d (want <= 2), half-window counts=%v maxWait=%v",
				maxSelfStreak, counts, time.Duration(maxWaitNs.Load()))
		}
		if minC == 0 || maxC > minC*2+2 {
			t.Fatalf("starvation skew detected in first half: counts=%v (min=%d max=%d), maxSelfStreak=%d maxWait=%v",
				counts, minC, maxC, maxSelfStreak, time.Duration(maxWaitNs.Load()))
		}
	})

	t.Run("mvcc_read_committed_hot_row_bounded_fairness", func(t *testing.T) {
		_, mgr := w6c4OpenFastNativeDB(t, "accounts")
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()

		seed, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("seed begin: %v", err)
		}
		if _, err := seed.Insert("accounts", []byte("hot"), []byte(`{"_id":"hot","v":0}`)); err != nil {
			_ = seed.Abort()
			t.Fatalf("seed insert: %v", err)
		}
		if err := seed.Commit(ctx); err != nil {
			t.Fatalf("seed commit: %v", err)
		}

		// Hold hot key initially so all 4 workers queue simultaneously.
		gateTx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("gate begin: %v", err)
		}
		if ok, err := gateTx.LockKey(ctx, "accounts", []byte("hot"), RowLockModeUpdate, false, false); err != nil || !ok {
			_ = gateTx.Abort()
			t.Fatalf("gate lock: ok=%v err=%v", ok, err)
		}

		const (
			workers = 4
			iters   = 20
		)
		var (
			wg        sync.WaitGroup
			mu        sync.Mutex
			grants    = make([]int, 0, workers*iters)
			maxWaitNs atomic.Int64
		)
		for id := 0; id < workers; id++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				for it := 0; it < iters; it++ {
					tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
					if err != nil {
						t.Errorf("worker %d iter %d begin: %v", id, it, err)
						return
					}
					t0 := time.Now()
					if it%2 == 0 {
						acq, _, _, _, lockErr := tx.LockKeyForReadCommittedRefresh(ctx, "accounts", []byte("hot"), RowLockModeUpdate, false, false)
						if lockErr != nil || !acq {
							_ = tx.Abort()
							t.Errorf("worker %d iter %d LockKeyForReadCommittedRefresh: acq=%v err=%v", id, it, acq, lockErr)
							return
						}
					} else {
						entries, _, lockErr := tx.LockKeysForReadCommittedRefreshBatch(ctx, "accounts", [][]byte{[]byte("hot")}, RowLockModeUpdate, false, false, nil)
						if lockErr != nil || len(entries) != 1 || !entries[0].Acquired {
							_ = tx.Abort()
							t.Errorf("worker %d iter %d LockKeysForReadCommittedRefreshBatch: entries=%+v err=%v", id, it, entries, lockErr)
							return
						}
					}
					if d := time.Since(t0).Nanoseconds(); d > maxWaitNs.Load() {
						for {
							cur := maxWaitNs.Load()
							if d <= cur || maxWaitNs.CompareAndSwap(cur, d) {
								break
							}
						}
					}
					mu.Lock()
					grants = append(grants, id)
					mu.Unlock()
					if _, err := tx.Replace("accounts", []byte("hot"), []byte(fmt.Sprintf(`{"_id":"hot","v":%d}`, id*1000+it))); err != nil {
						_ = tx.Abort()
						t.Errorf("worker %d iter %d replace: %v", id, it, err)
						return
					}
					time.Sleep(150 * time.Microsecond)
					if err := tx.Commit(ctx); err != nil {
						t.Errorf("worker %d iter %d commit: %v", id, it, err)
						return
					}
				}
			}(id)
		}

		// Wait until all 4 workers are blocked behind gateTx.
		tbl := getRowLockTable(mgr)
		waitDeadline := time.Now().Add(3 * time.Second)
		for tbl.waiterCount.Load() < workers {
			if time.Now().After(waitDeadline) {
				_ = gateTx.Abort()
				t.Fatalf("timed out waiting for %d MVCC workers to queue (got %d)", workers, tbl.waiterCount.Load())
			}
			time.Sleep(time.Millisecond)
		}
		if err := gateTx.Abort(); err != nil {
			t.Fatalf("gate abort: %v", err)
		}
		wg.Wait()

		if got := len(grants); got != workers*iters {
			t.Fatalf("MVCC grants = %d, want %d", got, workers*iters)
		}
		halfEnd := len(grants) / 2
		counts := make([]int, workers)
		for i := 0; i < halfEnd; i++ {
			counts[grants[i]]++
		}
		minC, maxC := counts[0], counts[0]
		for _, c := range counts[1:] {
			if c < minC {
				minC = c
			}
			if c > maxC {
				maxC = c
			}
		}
		if minC == 0 || maxC > minC*2+2 {
			t.Fatalf("MVCC hot-row starvation detected in first half: counts=%v (min=%d max=%d) maxWait=%v",
				counts, minC, maxC, time.Duration(maxWaitNs.Load()))
		}
		if got := tbl.totalLocks(); got != 0 {
			t.Fatalf("MVCC totalLocks after fairness run = %d, want 0", got)
		}
	})
}

func TestW8_TailStall_RowLockSharedExclusiveAndUpgradeOrder(t *testing.T) {
	t.Run("share_does_not_barge_ahead_of_queued_update_and_batch_wakes_shares", func(t *testing.T) {
		tbl := &txnRowLockTable{}
		key := txnKeyID{collection: "se", docID: "k1"}

		tx1 := &Transaction{}
		tx2 := &Transaction{}
		tx3 := &Transaction{}
		tx4 := &Transaction{}
		txNoWait := &Transaction{}

		if acq, _, _, _ := tbl.tryAcquireCore(key, tx1, RowLockModeShare, true); !acq {
			t.Fatalf("tx1 Share acquire failed")
		}
		// tx2 queues for Update behind tx1(Share).
		acq, ch2, dl, cl := tbl.tryAcquireCore(key, tx2, RowLockModeUpdate, true)
		if acq || ch2 == nil || dl || cl {
			t.Fatalf("tx2 Update = (%v, %v, %v, %v), want blocked", acq, ch2, dl, cl)
		}
		// NOWAIT Share must NOT barge ahead of queued exclusive waiter tx2.
		if acq, ch, dl, cl := tbl.tryAcquireCoreWithWait(key, txNoWait, RowLockModeShare, false, false); acq || ch != nil || dl || cl {
			t.Fatalf("NOWAIT Share barged ahead of queued Update: (%v, %v, %v, %v)", acq, ch, dl, cl)
		}
		// Blocking Share waiters tx3 and tx4 must queue behind tx2(Update).
		acq, ch3, dl, cl := tbl.tryAcquireCore(key, tx3, RowLockModeShare, true)
		if acq || ch3 == nil || dl || cl {
			t.Fatalf("tx3 Share = (%v, %v, %v, %v), want blocked behind tx2", acq, ch3, dl, cl)
		}
		acq, ch4, dl, cl := tbl.tryAcquireCore(key, tx4, RowLockModeShare, true)
		if acq || ch4 == nil || dl || cl {
			t.Fatalf("tx4 Share = (%v, %v, %v, %v), want blocked behind tx2", acq, ch4, dl, cl)
		}

		// tx1 releases -> ONLY tx2 wakes (tx3 and tx4 stay asleep).
		tbl.releaseOne(tx1, key)
		select {
		case <-ch2:
		default:
			t.Fatalf("expected tx2 to wake when tx1 released")
		}
		select {
		case <-ch3:
			t.Fatalf("tx3 woke prematurely while tx2(Update) is ahead")
		default:
		}
		select {
		case <-ch4:
			t.Fatalf("tx4 woke prematurely while tx2(Update) is ahead")
		default:
		}

		// tx2 acquires Update, then releases -> BOTH tx3 and tx4 wake together!
		if acq, _, _, _ := tbl.tryAcquireCore(key, tx2, RowLockModeUpdate, true); !acq {
			t.Fatalf("tx2 Update at head failed")
		}
		tbl.releaseOne(tx2, key)
		select {
		case <-ch3:
		default:
			t.Fatalf("expected tx3(Share) to wake on tx2 release")
		}
		select {
		case <-ch4:
		default:
			t.Fatalf("expected tx4(Share) to batch-wake alongside tx3(Share) on tx2 release")
		}

		// Even if tx4 runs before tx3, both are leading Share waiters and both acquire.
		if acq, _, _, _ := tbl.tryAcquireCore(key, tx4, RowLockModeShare, true); !acq {
			t.Fatalf("tx4 Share acquire failed")
		}
		if acq, _, _, _ := tbl.tryAcquireCore(key, tx3, RowLockModeShare, true); !acq {
			t.Fatalf("tx3 Share acquire failed")
		}
		tbl.releaseOne(tx3, key)
		tbl.releaseOne(tx4, key)
		if got := tbl.totalLocks(); got != 0 {
			t.Fatalf("totalLocks = %d, want 0", got)
		}
	})

	t.Run("upgrade_holder_prioritized_ahead_of_non_holder_waiter", func(t *testing.T) {
		tbl := &txnRowLockTable{}
		key := txnKeyID{collection: "upg", docID: "k1"}

		tx1 := &Transaction{}
		tx2 := &Transaction{}
		tx3 := &Transaction{}

		if acq, _, _, _ := tbl.tryAcquireCore(key, tx1, RowLockModeShare, true); !acq {
			t.Fatalf("tx1 Share failed")
		}
		if acq, _, _, _ := tbl.tryAcquireCore(key, tx2, RowLockModeShare, true); !acq {
			t.Fatalf("tx2 Share failed")
		}
		// Non-holder tx3 queues for Update first.
		acq, ch3, dl, cl := tbl.tryAcquireCore(key, tx3, RowLockModeUpdate, true)
		if acq || ch3 == nil || dl || cl {
			t.Fatalf("tx3 Update = (%v, %v, %v, %v), want blocked", acq, ch3, dl, cl)
		}
		// Existing Share holder tx1 requests Update (upgrade): must insert ahead of tx3.
		acq, ch1, dl, cl := tbl.tryAcquireCore(key, tx1, RowLockModeUpdate, true)
		if acq || ch1 == nil || dl || cl {
			t.Fatalf("tx1 upgrade = (%v, %v, %v, %v), want blocked on tx2", acq, ch1, dl, cl)
		}

		// tx2 releases -> tx1 wakes (NOT tx3) and upgrades cleanly.
		tbl.releaseOne(tx2, key)
		select {
		case <-ch1:
		default:
			t.Fatalf("expected upgrading tx1 to wake on tx2 release")
		}
		select {
		case <-ch3:
			t.Fatalf("non-holder tx3 woke ahead of upgrading holder tx1")
		default:
		}
		if acq, _, _, _ := tbl.tryAcquireCore(key, tx1, RowLockModeUpdate, true); !acq {
			t.Fatalf("tx1 upgrade retry failed after tx2 released")
		}

		// tx1 releases -> tx3 now wakes and acquires.
		tbl.releaseOne(tx1, key)
		select {
		case <-ch3:
		default:
			t.Fatalf("expected tx3 to wake after tx1 released")
		}
		if acq, _, _, _ := tbl.tryAcquireCore(key, tx3, RowLockModeUpdate, true); !acq {
			t.Fatalf("tx3 acquire after tx1 release failed")
		}
		tbl.releaseOne(tx3, key)
		if got := tbl.totalLocks(); got != 0 {
			t.Fatalf("totalLocks = %d, want 0", got)
		}
	})

	t.Run("partial_shared_release_preserves_head_position", func(t *testing.T) {
		tbl := &txnRowLockTable{}
		key := txnKeyID{collection: "partial", docID: "k1"}

		tx1 := &Transaction{}
		tx2 := &Transaction{}
		tx3 := &Transaction{}
		tx4 := &Transaction{}
		tx5 := &Transaction{}

		for _, h := range []*Transaction{tx1, tx2, tx3} {
			if acq, _, _, _ := tbl.tryAcquireCore(key, h, RowLockModeShare, true); !acq {
				t.Fatalf("shared holder acquire failed")
			}
		}
		acq, ch4, _, _ := tbl.tryAcquireCore(key, tx4, RowLockModeUpdate, true)
		if acq || ch4 == nil {
			t.Fatalf("tx4 expected blocked")
		}
		acq, ch5, _, _ := tbl.tryAcquireCore(key, tx5, RowLockModeUpdate, true)
		if acq || ch5 == nil {
			t.Fatalf("tx5 expected blocked")
		}

		// tx1 releases -> tx4 wakes on partial shared release, retries WITHOUT clearWait,
		// gets fresh channel, and stays strictly ahead of tx5!
		tbl.releaseOne(tx1, key)
		select {
		case <-ch4:
		default:
			t.Fatalf("expected tx4 to wake on tx1 release")
		}
		acq, ch4Next, dl, cl := tbl.tryAcquireCore(key, tx4, RowLockModeUpdate, true)
		if acq || ch4Next == nil || dl || cl {
			t.Fatalf("tx4 retry while tx2/tx3 hold = (%v, %v, %v, %v)", acq, ch4Next, dl, cl)
		}

		tbl.releaseOne(tx2, key)
		select {
		case <-ch4Next:
		default:
			t.Fatalf("expected tx4 to wake on tx2 release")
		}
		acq, ch4Final, dl, cl := tbl.tryAcquireCore(key, tx4, RowLockModeUpdate, true)
		if acq || ch4Final == nil || dl || cl {
			t.Fatalf("tx4 retry while tx3 holds = (%v, %v, %v, %v)", acq, ch4Final, dl, cl)
		}

		// tx3 releases -> tx4 (still at head!) wakes; tx5 is STILL asleep.
		tbl.releaseOne(tx3, key)
		select {
		case <-ch4Final:
		default:
			t.Fatalf("expected tx4 to wake on tx3 release")
		}
		select {
		case <-ch5:
			t.Fatalf("tx5 woke ahead of tx4 after partial shared release retries")
		default:
		}
		if acq, _, _, _ := tbl.tryAcquireCore(key, tx4, RowLockModeUpdate, true); !acq {
			t.Fatalf("tx4 acquire failed")
		}
		tbl.releaseOne(tx4, key)
		select {
		case <-ch5:
		default:
			t.Fatalf("expected tx5 to wake after tx4 released")
		}
		if acq, _, _, _ := tbl.tryAcquireCore(key, tx5, RowLockModeUpdate, true); !acq {
			t.Fatalf("tx5 acquire failed")
		}
		tbl.releaseOne(tx5, key)
		if got := tbl.totalLocks(); got != 0 {
			t.Fatalf("totalLocks = %d, want 0", got)
		}
	})
}

func TestW8_TailStall_RowLockCancelAtHeadHandoff(t *testing.T) {
	t.Run("cancel_at_head_on_unheld_entry_wakes_next_waiter", func(t *testing.T) {
		tbl := &txnRowLockTable{}
		key := txnKeyID{collection: "cancel", docID: "k1"}

		tx0 := &Transaction{}
		tx1 := &Transaction{}
		tx2 := &Transaction{}

		if acq, _, _, _ := tbl.tryAcquireCore(key, tx0, RowLockModeUpdate, true); !acq {
			t.Fatalf("tx0 acquire failed")
		}
		_, ch1, _, _ := tbl.tryAcquireCore(key, tx1, RowLockModeUpdate, true)
		_, ch2, _, _ := tbl.tryAcquireCore(key, tx2, RowLockModeUpdate, true)

		tbl.releaseOne(tx0, key)
		select {
		case <-ch1:
		default:
			t.Fatalf("expected tx1 woken")
		}
		select {
		case <-ch2:
			t.Fatalf("tx2 should not be woken before tx1 cancels")
		default:
		}

		// tx1 cancels instead of claiming -> tx2 MUST wake immediately and acquire!
		tbl.clearWait(tx1)
		select {
		case <-ch2:
		default:
			t.Fatalf("expected tx2 woken immediately when head tx1 cancelled")
		}
		if acq, _, _, _ := tbl.tryAcquireCore(key, tx2, RowLockModeUpdate, true); !acq {
			t.Fatalf("tx2 acquire after tx1 cancel failed")
		}
		tbl.releaseOne(tx2, key)
		if got := tbl.totalLocks(); got != 0 {
			t.Fatalf("totalLocks = %d, want 0", got)
		}
	})

	t.Run("cancel_exclusive_waiter_unblocks_queued_share_waiters", func(t *testing.T) {
		tbl := &txnRowLockTable{}
		key := txnKeyID{collection: "cancel", docID: "k2"}

		tx0 := &Transaction{}
		tx1 := &Transaction{}
		tx2 := &Transaction{}
		tx3 := &Transaction{}

		if acq, _, _, _ := tbl.tryAcquireCore(key, tx0, RowLockModeShare, true); !acq {
			t.Fatalf("tx0 Share failed")
		}
		_, _, _, _ = tbl.tryAcquireCore(key, tx1, RowLockModeUpdate, true)
		_, ch2, _, _ := tbl.tryAcquireCore(key, tx2, RowLockModeShare, true)
		_, ch3, _, _ := tbl.tryAcquireCore(key, tx3, RowLockModeShare, true)

		tbl.clearWait(tx1)
		select {
		case <-ch2:
		default:
			t.Fatalf("expected tx2(Share) woken when blocking tx1(Update) cancelled")
		}
		select {
		case <-ch3:
		default:
			t.Fatalf("expected tx3(Share) woken when blocking tx1(Update) cancelled")
		}
		if acq, _, _, _ := tbl.tryAcquireCore(key, tx2, RowLockModeShare, true); !acq {
			t.Fatalf("tx2 Share acquire failed")
		}
		if acq, _, _, _ := tbl.tryAcquireCore(key, tx3, RowLockModeShare, true); !acq {
			t.Fatalf("tx3 Share acquire failed")
		}
		tbl.releaseOne(tx0, key)
		tbl.releaseOne(tx2, key)
		tbl.releaseOne(tx3, key)
		if got := tbl.totalLocks(); got != 0 {
			t.Fatalf("totalLocks = %d, want 0", got)
		}
	})

	t.Run("cancel_checkDeadlock_false_waiter_cleans_unheld_entry", func(t *testing.T) {
		tbl := &txnRowLockTable{}
		key := txnKeyID{collection: "cancel", docID: "k3"}

		tx0 := &Transaction{}
		tx1 := &Transaction{}

		if acq, _ := tbl.tryAcquire(key, tx0, RowLockModeUpdate); !acq {
			t.Fatalf("tx0 acquire failed")
		}
		acq, ch1 := tbl.tryAcquire(key, tx1, RowLockModeUpdate)
		if acq || ch1 == nil {
			t.Fatalf("tx1 expected blocked")
		}
		tbl.releaseOne(tx0, key)
		select {
		case <-ch1:
		default:
			t.Fatalf("expected tx1 woken")
		}
		tbl.clearWait(tx1)
		if got := tbl.totalLocks(); got != 0 {
			t.Fatalf("totalLocks after checkDeadlock=false cancel = %d, want 0", got)
		}
	})

	t.Run("lockkey_ctx_cancel_at_head_hands_off_to_second_waiter", func(t *testing.T) {
		_, mgr := w6c4OpenFastNativeDB(t, "items")
		ctx := context.Background()

		seed, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := seed.Insert("items", []byte("r1"), []byte(`{"_id":"r1","v":1}`)); err != nil {
			_ = seed.Abort()
			t.Fatal(err)
		}
		if err := seed.Commit(ctx); err != nil {
			t.Fatal(err)
		}

		tx0, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		if ok, err := tx0.LockKey(ctx, "items", []byte("r1"), RowLockModeUpdate, false, false); err != nil || !ok {
			_ = tx0.Abort()
			t.Fatalf("tx0 LockKey: ok=%v err=%v", ok, err)
		}

		tx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			_ = tx0.Abort()
			t.Fatal(err)
		}
		tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			_ = tx0.Abort()
			_ = tx1.Abort()
			t.Fatal(err)
		}

		ctx1, cancel1 := context.WithCancel(ctx)
		err1Ch := make(chan error, 1)
		go func() {
			_, lerr := tx1.LockKey(ctx1, "items", []byte("r1"), RowLockModeUpdate, false, false)
			err1Ch <- lerr
		}()
		tbl := getRowLockTable(mgr)
		deadline := time.Now().Add(2 * time.Second)
		for tbl.waiterCount.Load() < 1 {
			if time.Now().After(deadline) {
				cancel1()
				_ = tx0.Abort()
				_ = tx1.Abort()
				_ = tx2.Abort()
				t.Fatalf("timed out waiting for tx1 to enqueue")
			}
			time.Sleep(time.Millisecond)
		}

		err2Ch := make(chan error, 1)
		go func() {
			ok, lerr := tx2.LockKey(ctx, "items", []byte("r1"), RowLockModeUpdate, false, false)
			if lerr == nil && !ok {
				lerr = errors.New("expected acquired=true")
			}
			err2Ch <- lerr
		}()
		for tbl.waiterCount.Load() < 2 {
			if time.Now().After(deadline) {
				cancel1()
				_ = tx0.Abort()
				_ = tx1.Abort()
				_ = tx2.Abort()
				t.Fatalf("timed out waiting for tx2 to enqueue")
			}
			time.Sleep(time.Millisecond)
		}

		// Cancel tx1 while tx0 still holds, then release tx0 -> tx2 must acquire.
		cancel1()
		select {
		case err1 := <-err1Ch:
			if !errors.Is(err1, context.Canceled) {
				t.Fatalf("tx1 err = %v, want context.Canceled", err1)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("tx1 did not exit on cancel")
		}
		if err := tx0.Abort(); err != nil {
			t.Fatal(err)
		}
		select {
		case err2 := <-err2Ch:
			if err2 != nil {
				t.Fatalf("tx2 LockKey err = %v, want nil", err2)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("tx2 stayed stuck after tx1 cancel + tx0 release")
		}
		_ = tx1.Abort()
		_ = tx2.Abort()
		if got := tbl.totalLocks(); got != 0 {
			t.Fatalf("totalLocks = %d, want 0", got)
		}
	})
}

func TestW8_TailStall_RowLockDeadlockThroughQueuedWaiters(t *testing.T) {
	t.Run("three_way_deadlock_via_queued_exclusive_waiter", func(t *testing.T) {
		tbl := &txnRowLockTable{}
		k1 := txnKeyID{collection: "dl", docID: "k1"}
		k2 := txnKeyID{collection: "dl", docID: "k2"}

		tx1 := &Transaction{}
		tx2 := &Transaction{}
		tx3 := &Transaction{}

		// tx1 holds k1(Share), tx3 holds k2(Update).
		if acq, _, _, _ := tbl.tryAcquireCore(k1, tx1, RowLockModeShare, true); !acq {
			t.Fatalf("tx1 k1 Share failed")
		}
		if acq, _, _, _ := tbl.tryAcquireCore(k2, tx3, RowLockModeUpdate, true); !acq {
			t.Fatalf("tx3 k2 Update failed")
		}
		// tx1 blocks on k2(Update) held by tx3.
		if acq, _, dl, _ := tbl.tryAcquireCore(k2, tx1, RowLockModeUpdate, true); acq || dl {
			t.Fatalf("tx1 k2 Update = (acq=%v, dl=%v), want (false, false)", acq, dl)
		}
		// tx2 blocks on k1(Update) held by tx1.
		if acq, _, dl, _ := tbl.tryAcquireCore(k1, tx2, RowLockModeUpdate, true); acq || dl {
			t.Fatalf("tx2 k1 Update = (acq=%v, dl=%v), want (false, false)", acq, dl)
		}
		// tx3 requests k1(Share): blocked behind queued tx2(Update) -> cycle tx3 -> tx2 -> tx1 -> tx3!
		acq, _, dl, _ := tbl.tryAcquireCore(k1, tx3, RowLockModeShare, true)
		if acq || !dl {
			t.Fatalf("tx3 k1 Share = (acq=%v, dl=%v), want (false, true) deadlock", acq, dl)
		}

		tbl.clearWait(tx1)
		tbl.clearWait(tx2)
		tbl.clearWait(tx3)
		tbl.releaseOne(tx1, k1)
		tbl.releaseOne(tx3, k2)
		if got := tbl.totalLocks(); got != 0 {
			t.Fatalf("totalLocks = %d, want 0", got)
		}
	})

	t.Run("deadlock_preserved_after_middle_queued_waiter_cancels", func(t *testing.T) {
		tbl := &txnRowLockTable{}
		k1 := txnKeyID{collection: "dl", docID: "m1"}
		k2 := txnKeyID{collection: "dl", docID: "m2"}

		tx1 := &Transaction{}
		tx3 := &Transaction{}
		tx4 := &Transaction{}

		// tx1 holds k1(Update), tx4 holds k2(Update).
		if acq, _, _, _ := tbl.tryAcquireCore(k1, tx1, RowLockModeUpdate, true); !acq {
			t.Fatalf("tx1 k1 failed")
		}
		if acq, _, _, _ := tbl.tryAcquireCore(k2, tx4, RowLockModeUpdate, true); !acq {
			t.Fatalf("tx4 k2 failed")
		}
		// Queue [tx3(Update), tx4(Share)] on k1.
		if acq, _, dl, _ := tbl.tryAcquireCore(k1, tx3, RowLockModeUpdate, true); acq || dl {
			t.Fatalf("tx3 k1 = (%v, %v)", acq, dl)
		}
		if acq, _, dl, _ := tbl.tryAcquireCore(k1, tx4, RowLockModeShare, true); acq || dl {
			t.Fatalf("tx4 k1 = (%v, %v)", acq, dl)
		}
		// Cancel middle waiter tx3 -> tx4 is still blocked on tx1(Update)!
		tbl.clearWait(tx3)

		// Now tx1 requests k2(Update) held by tx4 -> cycle tx1 -> tx4 -> tx1 MUST be detected!
		acq, _, dl, _ := tbl.tryAcquireCore(k2, tx1, RowLockModeUpdate, true)
		if acq || !dl {
			t.Fatalf("tx1 k2 after middle cancel = (acq=%v, dl=%v), want (false, true)", acq, dl)
		}

		tbl.clearWait(tx4)
		tbl.releaseOne(tx1, k1)
		tbl.releaseOne(tx4, k2)
		if got := tbl.totalLocks(); got != 0 {
			t.Fatalf("totalLocks = %d, want 0", got)
		}
	})

	t.Run("upgrade_deadlock_between_two_share_holders", func(t *testing.T) {
		tbl := &txnRowLockTable{}
		key := txnKeyID{collection: "dl", docID: "u1"}

		tx1 := &Transaction{}
		tx2 := &Transaction{}

		if acq, _, _, _ := tbl.tryAcquireCore(key, tx1, RowLockModeShare, true); !acq {
			t.Fatalf("tx1 Share failed")
		}
		if acq, _, _, _ := tbl.tryAcquireCore(key, tx2, RowLockModeShare, true); !acq {
			t.Fatalf("tx2 Share failed")
		}
		if acq, _, dl, _ := tbl.tryAcquireCore(key, tx1, RowLockModeUpdate, true); acq || dl {
			t.Fatalf("tx1 upgrade = (acq=%v, dl=%v), want (false, false)", acq, dl)
		}
		if acq, _, dl, _ := tbl.tryAcquireCore(key, tx2, RowLockModeUpdate, true); acq || !dl {
			t.Fatalf("tx2 upgrade = (acq=%v, dl=%v), want (false, true) deadlock", acq, dl)
		}

		// tx2 aborts and releases -> tx1 wakes and completes upgrade.
		tbl.releaseOne(tx2, key)
		if acq, _, _, _ := tbl.tryAcquireCore(key, tx1, RowLockModeUpdate, true); !acq {
			t.Fatalf("tx1 upgrade after tx2 abort failed")
		}
		tbl.releaseOne(tx1, key)
		if got := tbl.totalLocks(); got != 0 {
			t.Fatalf("totalLocks = %d, want 0", got)
		}
	})

	t.Run("unheld_handoff_window_deadlock", func(t *testing.T) {
		tbl := &txnRowLockTable{}
		k1 := txnKeyID{collection: "dl", docID: "h1"}
		k2 := txnKeyID{collection: "dl", docID: "h2"}

		tx1 := &Transaction{}
		tx2 := &Transaction{}
		tx3 := &Transaction{}

		if acq, _, _, _ := tbl.tryAcquireCore(k1, tx1, RowLockModeUpdate, true); !acq {
			t.Fatalf("tx1 k1 failed")
		}
		if acq, _, _, _ := tbl.tryAcquireCore(k2, tx3, RowLockModeUpdate, true); !acq {
			t.Fatalf("tx3 k2 failed")
		}
		// tx2 queues on k1, then tx1 releases k1 -> unheld handoff window with waitHead=tx2.
		if acq, _, dl, _ := tbl.tryAcquireCore(k1, tx2, RowLockModeUpdate, true); acq || dl {
			t.Fatalf("tx2 k1 failed to queue")
		}
		tbl.releaseOne(tx1, k1)
		// tx3 queues behind tx2 on unheld k1.
		if acq, _, dl, _ := tbl.tryAcquireCore(k1, tx3, RowLockModeUpdate, true); acq || dl {
			t.Fatalf("tx3 k1 during handoff = (acq=%v, dl=%v), want (false, false)", acq, dl)
		}
		// Now tx2 tries to acquire k2 held by tx3 -> cycle tx2 -> tx3 -> tx2!
		if acq, _, dl, _ := tbl.tryAcquireCore(k2, tx2, RowLockModeUpdate, true); acq || !dl {
			t.Fatalf("tx2 k2 during unheld handoff = (acq=%v, dl=%v), want (false, true)", acq, dl)
		}
		tbl.clearWait(tx2)
		tbl.clearWait(tx3)
		tbl.releaseOne(tx3, k2)
		if got := tbl.totalLocks(); got != 0 {
			t.Fatalf("totalLocks = %d, want 0", got)
		}
	})

	t.Run("exclusive_barrier_deadlock_preserved_after_cancel_and_handoff", func(t *testing.T) {
		tbl := &txnRowLockTable{}
		k1 := txnKeyID{collection: "dl", docID: "b1"}
		k2 := txnKeyID{collection: "dl", docID: "b2"}

		tx0 := &Transaction{}
		tx1 := &Transaction{}
		tx2 := &Transaction{}
		tx3 := &Transaction{}

		if acq, _, _, _ := tbl.tryAcquireCore(k1, tx0, RowLockModeUpdate, true); !acq {
			t.Fatalf("tx0 k1 failed")
		}
		if acq, _, _, _ := tbl.tryAcquireCore(k2, tx3, RowLockModeUpdate, true); !acq {
			t.Fatalf("tx3 k2 failed")
		}
		// Queue [tx1(U), tx2(U), tx3(U)] on k1.
		for _, w := range []*Transaction{tx1, tx2, tx3} {
			if acq, _, dl, _ := tbl.tryAcquireCore(k1, w, RowLockModeUpdate, true); acq || dl {
				t.Fatalf("waiter queue failed: acq=%v dl=%v", acq, dl)
			}
		}
		// Cancel middle barrier tx2, then release tx0 and let tx1 claim k1.
		tbl.clearWait(tx2)
		tbl.releaseOne(tx0, k1)
		if acq, _, _, _ := tbl.tryAcquireCore(k1, tx1, RowLockModeUpdate, true); !acq {
			t.Fatalf("tx1 k1 claim failed")
		}
		// tx1 now holds k1 and requests k2 held by tx3 (which is queued behind tx1 on k1).
		if acq, _, dl, _ := tbl.tryAcquireCore(k2, tx1, RowLockModeUpdate, true); acq || !dl {
			t.Fatalf("tx1 k2 after barrier cancel + handoff = (acq=%v, dl=%v), want (false, true)", acq, dl)
		}
		tbl.clearWait(tx3)
		tbl.releaseOne(tx1, k1)
		tbl.releaseOne(tx3, k2)
		if got := tbl.totalLocks(); got != 0 {
			t.Fatalf("totalLocks = %d, want 0", got)
		}
	})

	t.Run("upgrade_jumping_ahead_of_reachable_queued_waiter_deadlock", func(t *testing.T) {
		tbl := &txnRowLockTable{}
		k1 := txnKeyID{collection: "dl", docID: "ug1"}
		k2 := txnKeyID{collection: "dl", docID: "ug2"}

		txUpgrade := &Transaction{}
		txHolder := &Transaction{}
		txOwnerK2 := &Transaction{}
		txExclWaiter := &Transaction{}

		// txUpgrade and txHolder both hold k1(Share); txOwnerK2 holds k2(Update).
		if acq, _, _, _ := tbl.tryAcquireCore(k1, txUpgrade, RowLockModeShare, true); !acq {
			t.Fatalf("txUpgrade k1 Share failed")
		}
		if acq, _, _, _ := tbl.tryAcquireCore(k1, txHolder, RowLockModeShare, true); !acq {
			t.Fatalf("txHolder k1 Share failed")
		}
		if acq, _, _, _ := tbl.tryAcquireCore(k2, txOwnerK2, RowLockModeUpdate, true); !acq {
			t.Fatalf("txOwnerK2 k2 Update failed")
		}
		// txExclWaiter queues on k1(Update), and txOwnerK2 queues behind it on k1(Share).
		if acq, _, dl, _ := tbl.tryAcquireCore(k1, txExclWaiter, RowLockModeUpdate, false); acq || dl {
			t.Fatalf("txExclWaiter k1 Update failed to queue")
		}
		if acq, _, dl, _ := tbl.tryAcquireCore(k1, txOwnerK2, RowLockModeShare, true); acq || dl {
			t.Fatalf("txOwnerK2 k1 Share failed to queue")
		}
		// txHolder waits on k2(Update) held by txOwnerK2.
		if acq, _, dl, _ := tbl.tryAcquireCore(k2, txHolder, RowLockModeUpdate, true); acq || dl {
			t.Fatalf("txHolder k2 Update failed to queue")
		}
		// txUpgrade requests k1(Update) upgrade: jumping ahead of txOwnerK2 creates
		// cycle txUpgrade -> txHolder -> txOwnerK2 -> txUpgrade and must be detected!
		if acq, _, dl, _ := tbl.tryAcquireCore(k1, txUpgrade, RowLockModeUpdate, true); acq || !dl {
			t.Fatalf("txUpgrade k1 upgrade = (acq=%v, dl=%v), want (false, true) deadlock", acq, dl)
		}

		tbl.clearWait(txExclWaiter)
		tbl.clearWait(txOwnerK2)
		tbl.clearWait(txHolder)
		tbl.releaseOne(txUpgrade, k1)
		tbl.releaseOne(txHolder, k1)
		tbl.releaseOne(txOwnerK2, k2)
		if got := tbl.totalLocks(); got != 0 {
			t.Fatalf("totalLocks = %d, want 0", got)
		}
	})

	t.Run("exclusive_barrier_cancel_restores_holder_edge_behind_share_waiter", func(t *testing.T) {
		tbl := &txnRowLockTable{}
		k1 := txnKeyID{collection: "dl", docID: "eb1"}
		k2 := txnKeyID{collection: "dl", docID: "eb2"}

		tx0 := &Transaction{}
		tx1 := &Transaction{}
		tx2 := &Transaction{}
		tx3 := &Transaction{}

		// tx0 holds k1(Share); tx3 holds k2(Update).
		if acq, _, _, _ := tbl.tryAcquireCore(k1, tx0, RowLockModeShare, true); !acq {
			t.Fatalf("tx0 k1 Share failed")
		}
		if acq, _, _, _ := tbl.tryAcquireCore(k2, tx3, RowLockModeUpdate, true); !acq {
			t.Fatalf("tx3 k2 Update failed")
		}
		// Queue on k1: [tx1(U), tx2(S), tx3(U)].
		// Because tx1(U) is an exclusive barrier, tx3 initially records [tx2, tx1] (omitting tx0).
		if acq, _, dl, _ := tbl.tryAcquireCore(k1, tx1, RowLockModeUpdate, true); acq || dl {
			t.Fatalf("tx1 k1 Update = (%v, %v), want blocked", acq, dl)
		}
		if acq, _, dl, _ := tbl.tryAcquireCore(k1, tx2, RowLockModeShare, true); acq || dl {
			t.Fatalf("tx2 k1 Share = (%v, %v), want blocked", acq, dl)
		}
		if acq, _, dl, _ := tbl.tryAcquireCore(k1, tx3, RowLockModeUpdate, true); acq || dl {
			t.Fatalf("tx3 k1 Update = (%v, %v), want blocked", acq, dl)
		}

		// Cancel barrier tx1: tx2 wakes (compatible with tx0), and tx3 MUST have
		// its wait-for edges recomputed to include holder tx0 (not just [tx2]).
		tbl.clearWait(tx1)

		// Now tx0 requests k2(Update) held by tx3 -> MUST immediately detect tx0 -> tx3 -> tx0!
		if acq, _, dl, _ := tbl.tryAcquireCore(k2, tx0, RowLockModeUpdate, true); acq || !dl {
			t.Fatalf("tx0 k2 after barrier tx1 cancel = (acq=%v, dl=%v), want (false, true) deadlock", acq, dl)
		}

		tbl.clearWait(tx2)
		tbl.clearWait(tx3)
		tbl.releaseOne(tx0, k1)
		tbl.releaseOne(tx3, k2)
		if got := tbl.totalLocks(); got != 0 {
			t.Fatalf("totalLocks = %d, want 0", got)
		}
	})

	t.Run("front_upgrade_rewires_woken_share_waiter_edge_immediately", func(t *testing.T) {
		tbl := &txnRowLockTable{}
		k1 := txnKeyID{collection: "dl", docID: "fw1"}
		k2 := txnKeyID{collection: "dl", docID: "fw2"}

		txUpgrade := &Transaction{}
		txHolder := &Transaction{}
		txShareWaiter := &Transaction{}
		txPrevExcl := &Transaction{}

		// txUpgrade and txHolder hold k1(Share); txShareWaiter holds k2(Update).
		if acq, _, _, _ := tbl.tryAcquireCore(k1, txUpgrade, RowLockModeShare, true); !acq {
			t.Fatalf("txUpgrade k1 Share failed")
		}
		if acq, _, _, _ := tbl.tryAcquireCore(k1, txHolder, RowLockModeShare, true); !acq {
			t.Fatalf("txHolder k1 Share failed")
		}
		if acq, _, _, _ := tbl.tryAcquireCore(k2, txShareWaiter, RowLockModeUpdate, true); !acq {
			t.Fatalf("txShareWaiter k2 Update failed")
		}
		// Enqueue [txPrevExcl(U), txShareWaiter(S)], then cancel txPrevExcl so txShareWaiter
		// is woken with an empty t.waiting entry while still in entry's queue.
		if acq, _, dl, _ := tbl.tryAcquireCore(k1, txPrevExcl, RowLockModeUpdate, true); acq || dl {
			t.Fatalf("txPrevExcl k1 Update failed to queue")
		}
		if acq, _, dl, _ := tbl.tryAcquireCore(k1, txShareWaiter, RowLockModeShare, true); acq || dl {
			t.Fatalf("txShareWaiter k1 Share failed to queue")
		}
		tbl.clearWait(txPrevExcl)

		// txUpgrade jumps in front of woken txShareWaiter -> must immediately rewire
		// t.waiting[txShareWaiter] = [txUpgrade].
		if acq, _, dl, _ := tbl.tryAcquireCore(k1, txUpgrade, RowLockModeUpdate, true); acq || dl {
			t.Fatalf("txUpgrade k1 upgrade = (%v, %v), want blocked on txHolder", acq, dl)
		}
		// Before txShareWaiter even retries, txHolder requests k2(Update) held by txShareWaiter:
		// cycle txHolder -> txShareWaiter -> txUpgrade -> txHolder MUST be detected immediately!
		if acq, _, dl, _ := tbl.tryAcquireCore(k2, txHolder, RowLockModeUpdate, true); acq || !dl {
			t.Fatalf("txHolder k2 after front upgrade rewire = (acq=%v, dl=%v), want (false, true) deadlock", acq, dl)
		}

		tbl.clearWait(txUpgrade)
		tbl.clearWait(txShareWaiter)
		tbl.releaseOne(txUpgrade, k1)
		tbl.releaseOne(txHolder, k1)
		tbl.releaseOne(txShareWaiter, k2)
		if got := tbl.totalLocks(); got != 0 {
			t.Fatalf("totalLocks = %d, want 0", got)
		}
	})
}

func TestW8_TailStall_RowLockNowaitAndSkipLocked(t *testing.T) {
	_, mgr := w6c4OpenFastNativeDB(t, "items")
	ctx := context.Background()

	seed, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := seed.Insert("items", []byte("r1"), []byte(`{"_id":"r1","v":1}`)); err != nil {
		_ = seed.Abort()
		t.Fatal(err)
	}
	if err := seed.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	txShare, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = txShare.Abort() }()
	if ok, err := txShare.LockKey(ctx, "items", []byte("r1"), RowLockModeShare, false, false); err != nil || !ok {
		t.Fatalf("txShare LockKey: ok=%v err=%v", ok, err)
	}

	// No exclusive waiter queued: Share NOWAIT succeeds alongside txShare.
	txShare2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := txShare2.LockKey(ctx, "items", []byte("r1"), RowLockModeShare, true, false); err != nil || !ok {
		_ = txShare2.Abort()
		t.Fatalf("txShare2 NOWAIT Share with no exclusive waiter = (%v, %v), want (true, nil)", ok, err)
	}
	_ = txShare2.Abort()

	// Enqueue an exclusive waiter behind txShare.
	txUpd, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatal(err)
	}
	updDone := make(chan error, 1)
	go func() {
		_, lerr := txUpd.LockKey(ctx, "items", []byte("r1"), RowLockModeUpdate, false, false)
		updDone <- lerr
	}()
	tbl := getRowLockTable(mgr)
	deadline := time.Now().Add(2 * time.Second)
	for tbl.waiterCount.Load() < 1 {
		if time.Now().After(deadline) {
			_ = txUpd.Abort()
			t.Fatalf("timed out waiting for txUpd to enqueue")
		}
		time.Sleep(time.Millisecond)
	}

	// With exclusive waiter queued, Share NOWAIT returns ErrLockNotAvailable and SKIP LOCKED returns (false, nil).
	txNW, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := txNW.LockKey(ctx, "items", []byte("r1"), RowLockModeShare, true, false); ok || !errors.Is(err, ErrLockNotAvailable) {
		_ = txNW.Abort()
		t.Fatalf("Share NOWAIT behind queued Update = (%v, %v), want (false, ErrLockNotAvailable)", ok, err)
	}
	if ok, err := txNW.LockKey(ctx, "items", []byte("r1"), RowLockModeShare, false, true); ok || err != nil {
		_ = txNW.Abort()
		t.Fatalf("Share SKIP LOCKED behind queued Update = (%v, %v), want (false, nil)", ok, err)
	}
	_ = txNW.Abort()

	if err := txShare.Abort(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-updDone:
		if err != nil {
			t.Fatalf("txUpd LockKey err = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("txUpd did not wake after txShare abort")
	}
	if err := txUpd.Abort(); err != nil {
		t.Fatal(err)
	}
	if got := tbl.totalLocks(); got != 0 {
		t.Fatalf("totalLocks = %d, want 0", got)
	}
}

func TestW8_TailStall_RowLockRaceStress(t *testing.T) {
	const (
		workers = 16
		iters   = 80
		numKeys = 4
	)
	tbl := &txnRowLockTable{}
	keys := make([]txnKeyID, numKeys)
	for i := range keys {
		keys[i] = txnKeyID{collection: "race_fifo", docID: fmt.Sprintf("hot-%d", i)}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	var (
		wg       sync.WaitGroup
		acquires atomic.Int64
	)
	for g := 0; g < workers; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			tx := &Transaction{}
			for it := 0; it < iters; it++ {
				k1 := keys[(id+it)%numKeys]
				k2 := keys[(id*3+it+1)%numKeys]
				if k1 == k2 {
					k2 = keys[(id+it+2)%numKeys]
				}
				held := make([]txnKeyID, 0, 2)
				releaseHeld := func() {
					for i := len(held) - 1; i >= 0; i-- {
						tbl.releaseOne(tx, held[i])
					}
					tbl.clearWait(tx)
					held = held[:0]
				}
				acquire := func(k txnKeyID, mode RowLockMode, shortCancel bool) bool {
					waitCtx := ctx
					var waitCancel context.CancelFunc
					if shortCancel {
						waitCtx, waitCancel = context.WithTimeout(ctx, 200*time.Microsecond)
						defer waitCancel()
					}
					for {
						acq, waitCh, deadlock, closed := tbl.tryAcquireCore(k, tx, mode, true)
						if closed || deadlock {
							return false
						}
						if acq {
							acquires.Add(1)
							return true
						}
						select {
						case <-waitCh:
							// Preserve FIFO queue position across wakeup!
						case <-waitCtx.Done():
							tbl.clearWait(tx)
							return false
						}
					}
				}

				if (id+it)%11 == 0 {
					// NOWAIT probe
					if acq, _, _, _ := tbl.tryAcquireCoreWithWait(k1, tx, RowLockModeUpdate, false, false); acq {
						tbl.releaseOne(tx, k1)
					}
					continue
				}

				mode1 := RowLockModeShare
				if (id+it)%2 == 0 {
					mode1 = RowLockModeUpdate
				}
				if !acquire(k1, mode1, (id+it)%7 == 0) {
					releaseHeld()
					continue
				}
				held = append(held, k1)

				if mode1 == RowLockModeShare && (id+it)%3 == 0 {
					if acquire(k1, RowLockModeUpdate, (id+it)%5 == 0) {
						tbl.restoreMode(tx, k1, RowLockModeShare)
					} else {
						releaseHeld()
						continue
					}
				}

				mode2 := RowLockModeUpdate
				if (id+it)%4 == 0 {
					mode2 = RowLockModeShare
				}
				if acquire(k2, mode2, (id+it)%9 == 0) {
					held = append(held, k2)
				}
				releaseHeld()
			}
		}(g)
	}
	wg.Wait()

	if ctx.Err() != nil {
		t.Fatalf("FIFO race stress timed out: %v", ctx.Err())
	}
	if acquires.Load() == 0 {
		t.Fatalf("expected non-zero acquisitions")
	}
	if got := tbl.totalLocks(); got != 0 {
		t.Fatalf("leaked locks after FIFO race stress: %d", got)
	}
	if got := tbl.waiterCount.Load(); got != 0 {
		t.Fatalf("leaked waiterCount after FIFO race stress: %d", got)
	}
}

func BenchmarkW8_RowLockUncontendedFastPath(b *testing.B) {
	tbl := &txnRowLockTable{}
	tx := &Transaction{}
	key := txnKeyID{collection: "w8", docID: "uncontended"}
	if acq, _ := tbl.tryAcquire(key, tx, RowLockModeUpdate); !acq {
		b.Fatal("warmup failed")
	}
	tbl.releaseOne(tx, key)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if acq, _ := tbl.tryAcquire(key, tx, RowLockModeUpdate); !acq {
			b.Fatal("acquire failed")
		}
		tbl.releaseOne(tx, key)
	}
}

func BenchmarkW8_RowLockContendedFIFO(b *testing.B) {
	tbl := &txnRowLockTable{}
	key := txnKeyID{collection: "w8", docID: "hot"}

	b.ReportAllocs()
	b.SetParallelism(1)
	b.RunParallel(func(pb *testing.PB) {
		tx := &Transaction{}
		for pb.Next() {
			for {
				acq, waitCh, _, _ := tbl.tryAcquireCore(key, tx, RowLockModeUpdate, true)
				if acq {
					break
				}
				<-waitCh
			}
			tbl.releaseOne(tx, key)
		}
	})
}
