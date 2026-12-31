package collections

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	backenddb "treedb.dev/engine/db"
)

func TestW34_P1_FastRebaseCommitEpochAndForUpdateMutualExclusion(t *testing.T) {
	ctx := context.Background()
	mgr, col := w22_3_openNativeManager(t, "accounts")
	const numAccounts = 16
	const initBal int64 = 10000
	for i := 0; i < numAccounts; i++ {
		id := []byte(fmt.Sprintf("%08d", i))
		doc := []byte(fmt.Sprintf(`{"balance":%d,"id":%d}`, initBal, i))
		if _, err := col.Insert(id, doc); err != nil {
			t.Fatalf("seed %d: %v", i, err)
		}
	}

	// Force row-lock table initialization via a probe tx so we can inspect counters after.
	probeTx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("probe begin: %v", err)
	}
	tbl := probeTx.getRowLockTable()
	_ = probeTx.Abort()
	if tbl == nil {
		t.Fatal("expected non-nil row lock table")
	}

	// 1. Concurrent pure RC rebase commits with zero FOR UPDATE locks MUST stay
	// on the fast epoch path (zero per-key row locks inserted into shards) and
	// conserve total balances exactly.
	var (
		wg          sync.WaitGroup
		errCount    atomic.Int64
		forUpdCount atomic.Int64
	)
	const workers = 8
	const iters = 30
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for iter := 0; iter < iters; iter++ {
				from := (workerID + iter) % numAccounts
				to := (from + 1) % numAccounts
				tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
				if err != nil {
					errCount.Add(1)
					return
				}
				ids := [][]byte{
					[]byte(fmt.Sprintf("%08d", from)),
					[]byte(fmt.Sprintf("%08d", to)),
				}
				deltas := []int64{-1, 1}
				apply := func(i int, cur []byte) ([]byte, bool, error) {
					var m map[string]int64
					if err := json.Unmarshal(cur, &m); err != nil {
						return nil, false, err
					}
					m["balance"] += deltas[i]
					out, err := json.Marshal(m)
					return out, true, err
				}
				if _, err := tx.StageReadCommittedRebaseBatchIndexed("accounts", ids, apply, apply, nil); err != nil {
					_ = tx.Abort()
					errCount.Add(1)
					return
				}
				if err := tx.Commit(ctx); err != nil {
					t.Errorf("rebase worker %d iter %d commit: %v", workerID, iter, err)
					errCount.Add(1)
					return
				}
			}
		}(w)
	}

	// 2. Concurrently interleave FOR UPDATE LockKey transactions to exercise
	// ensureNonRebaseRowLockFenceLocked drain and strict mutual exclusion.
	for u := 0; u < 2; u++ {
		wg.Add(1)
		go func(uid int) {
			defer wg.Done()
			for iter := 0; iter < 15; iter++ {
				tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
				if err != nil {
					errCount.Add(1)
					return
				}
				id := []byte(fmt.Sprintf("%08d", (uid+iter)%numAccounts))
				lctx, cancel := context.WithTimeout(ctx, 5*time.Second)
				acq, _, _, _, err := tx.LockKeyForReadCommittedRefresh(lctx, "accounts", id, RowLockModeUpdate, false, false)
				cancel()
				if err != nil || !acq {
					t.Errorf("for-update worker %d iter %d lock: acq=%v err=%v", uid, iter, acq, err)
					_ = tx.Abort()
					errCount.Add(1)
					return
				}
				forUpdCount.Add(1)
				if err := tx.Commit(ctx); err != nil {
					t.Errorf("for-update worker %d iter %d commit: %v", uid, iter, err)
					errCount.Add(1)
					return
				}
			}
		}(u)
	}
	wg.Wait()

	if errCount.Load() != 0 {
		t.Fatalf("observed %d transaction errors", errCount.Load())
	}
	if forUpdCount.Load() != 30 {
		t.Fatalf("forUpdCount=%d want 30", forUpdCount.Load())
	}
	if tbl.anyFastRebaseCommitActive() {
		t.Fatal("leaked fast rebase commit stripe count after all txns finished")
	}
	if got := tbl.nonRebaseHolders.Load(); got != 0 {
		t.Fatalf("leaked nonRebaseHolders=%d want 0", got)
	}
	if got := tbl.rebaseDrainWaiters.Load(); got != 0 {
		t.Fatalf("leaked rebaseDrainWaiters=%d want 0", got)
	}

	var total int64
	for i := 0; i < numAccounts; i++ {
		id := []byte(fmt.Sprintf("%08d", i))
		raw, err := col.Get(id)
		if err != nil {
			t.Fatalf("get %d: %v", i, err)
		}
		var m map[string]int64
		if err := json.Unmarshal(raw, &m); err != nil {
			t.Fatalf("unmarshal %d: %v", i, err)
		}
		total += m["balance"]
	}
	if want := int64(numAccounts) * initBal; total != want {
		t.Fatalf("total balance=%d want %d", total, want)
	}
}

func TestW34_P1_FastRebaseCommitEpochVsBatchForUpdateRefresh(t *testing.T) {
	ctx := context.Background()
	mgr, col := w22_3_openNativeManager(t, "accounts")
	const numAccounts = 8
	const initBal int64 = 10000
	for i := 0; i < numAccounts; i++ {
		id := []byte(fmt.Sprintf("%08d", i))
		doc := []byte(fmt.Sprintf(`{"balance":%d,"id":%d}`, initBal, i))
		if _, err := col.Insert(id, doc); err != nil {
			t.Fatalf("seed %d: %v", i, err)
		}
	}

	probeTx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("probe begin: %v", err)
	}
	tbl := probeTx.getRowLockTable()
	_ = probeTx.Abort()

	var (
		wg          sync.WaitGroup
		errCount    atomic.Int64
		batchLocked atomic.Int64
	)

	// Fast-epoch RC rebase writers hammering all 8 accounts continuously.
	for w := 0; w < 6; w++ {
		wg.Add(1)
		go func(wid int) {
			defer wg.Done()
			for iter := 0; iter < 40; iter++ {
				from := (wid + iter) % numAccounts
				to := (from + 1) % numAccounts
				tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
				if err != nil {
					errCount.Add(1)
					return
				}
				ids := [][]byte{
					[]byte(fmt.Sprintf("%08d", from)),
					[]byte(fmt.Sprintf("%08d", to)),
				}
				deltas := []int64{-1, 1}
				apply := func(i int, cur []byte) ([]byte, bool, error) {
					var m map[string]int64
					if err := json.Unmarshal(cur, &m); err != nil {
						return nil, false, err
					}
					m["balance"] += deltas[i]
					out, err := json.Marshal(m)
					return out, true, err
				}
				if _, err := tx.StageReadCommittedRebaseBatchIndexed("accounts", ids, apply, apply, nil); err != nil {
					_ = tx.Abort()
					errCount.Add(1)
					return
				}
				if err := tx.Commit(ctx); err != nil {
					t.Errorf("rebase worker %d iter %d commit: %v", wid, iter, err)
					errCount.Add(1)
					return
				}
			}
		}(w)
	}

	// Concurrent SELECT ... FOR UPDATE batch lockers via LockKeysForReadCommittedRefreshBatch
	// updating the locked keys directly (exact pattern of 1M overdraft fallback path).
	// Without ensureNonRebaseRowLockFenceLocked before the batch loop, fast-epoch rebase
	// commits race with the locked update and trigger spurious ErrTxnConflict (40001).
	for u := 0; u < 2; u++ {
		wg.Add(1)
		go func(uid int) {
			defer wg.Done()
			var entries []RowLockBatchEntry
			for iter := 0; iter < 25; iter++ {
				a := (uid + iter) % numAccounts
				b := (a + 1) % numAccounts
				if a > b {
					a, b = b, a
				}
				ids := [][]byte{
					[]byte(fmt.Sprintf("%08d", a)),
					[]byte(fmt.Sprintf("%08d", b)),
				}
				tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
				if err != nil {
					errCount.Add(1)
					return
				}
				lctx, cancel := context.WithTimeout(ctx, 5*time.Second)
				entries, _, err = tx.LockKeysForReadCommittedRefreshBatch(lctx, "accounts", ids, RowLockModeUpdate, false, false, entries[:0])
				cancel()
				if err != nil || len(entries) != 2 {
					t.Errorf("batch for-update worker %d iter %d lock: n=%d err=%v", uid, iter, len(entries), err)
					_ = tx.Abort()
					errCount.Add(1)
					return
				}
				for idx, e := range entries {
					delta := int64(1)
					if idx == 0 {
						delta = -1
					}
					if _, _, err := tx.Update("accounts", e.ID, func(cur []byte) ([]byte, bool, error) {
						var m map[string]int64
						if err := json.Unmarshal(cur, &m); err != nil {
							return nil, false, err
						}
						m["balance"] += delta
						out, err := json.Marshal(m)
						return out, true, err
					}); err != nil {
						t.Errorf("batch for-update worker %d iter %d update: %v", uid, iter, err)
						_ = tx.Abort()
						errCount.Add(1)
						return
					}
				}
				if err := tx.Commit(ctx); err != nil {
					t.Errorf("batch for-update worker %d iter %d commit (MUST NOT 40001): %v", uid, iter, err)
					errCount.Add(1)
					return
				}
				batchLocked.Add(1)
			}
		}(u)
	}
	wg.Wait()

	if errCount.Load() != 0 {
		t.Fatalf("observed %d transaction errors", errCount.Load())
	}
	if batchLocked.Load() != 50 {
		t.Fatalf("batchLocked=%d want 50", batchLocked.Load())
	}
	if tbl.anyFastRebaseCommitActive() {
		t.Fatal("leaked fast rebase commit stripe count after all txns finished")
	}
	if got := tbl.nonRebaseHolders.Load(); got != 0 {
		t.Fatalf("leaked nonRebaseHolders=%d want 0", got)
	}
	if got := tbl.rebaseDrainWaiters.Load(); got != 0 {
		t.Fatalf("leaked rebaseDrainWaiters=%d want 0", got)
	}

	var total int64
	for i := 0; i < numAccounts; i++ {
		id := []byte(fmt.Sprintf("%08d", i))
		raw, err := col.Get(id)
		if err != nil {
			t.Fatalf("get %d: %v", i, err)
		}
		var m map[string]int64
		if err := json.Unmarshal(raw, &m); err != nil {
			t.Fatalf("unmarshal %d: %v", i, err)
		}
		total += m["balance"]
	}
	if want := int64(numAccounts) * initBal; total != want {
		t.Fatalf("total balance=%d want %d", total, want)
	}
}

func TestW34_P1_FastRebaseDrainCancelAbortAndCloseNoLeaks(t *testing.T) {
	// 1. prepareRebaseDrainWait must decrement rebaseDrainWaiters when returning (nil, false).
	t.Run("PrepareDrainInactiveNoLeak", func(t *testing.T) {
		tbl := &txnRowLockTable{}
		ch, active := tbl.prepareRebaseDrainWait()
		if active || ch != nil {
			t.Fatalf("expected inactive drain when idle, got active=%v ch=%v", active, ch)
		}
		if got := tbl.rebaseDrainWaiters.Load(); got != 0 {
			t.Fatalf("leaked rebaseDrainWaiters=%d want 0", got)
		}
		tbl.closedFlag.Store(true)
		tbl.rebaseCommitStripes[0].count.Add(1)
		ch, active = tbl.prepareRebaseDrainWait()
		tbl.rebaseCommitStripes[0].count.Add(-1)
		if active || ch != nil {
			t.Fatalf("expected inactive drain when closed, got active=%v ch=%v", active, ch)
		}
		if got := tbl.rebaseDrainWaiters.Load(); got != 0 {
			t.Fatalf("leaked rebaseDrainWaiters after closed=%d want 0", got)
		}
	})

	// 2. Context cancellation during drain releases nonRebaseHolders and rebaseDrainWaiters.
	t.Run("ContextCancelDuringDrain", func(t *testing.T) {
		mgr, _ := w22_3_openNativeManager(t, "accounts")
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin: %v", err)
		}
		defer tx.Abort()

		tbl := tx.getRowLockTable()
		const stripe uint8 = 3
		if !tbl.tryEnterFastRebaseCommit(stripe) {
			t.Fatal("expected fast rebase commit entry to succeed")
		}
		defer tbl.leaveFastRebaseCommit(stripe)

		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()

		tx.mu.Lock()
		err = tx.ensureNonRebaseRowLockFenceLocked(ctx, tbl)
		tx.mu.Unlock()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("err=%v want context.DeadlineExceeded", err)
		}
		if got := tbl.nonRebaseHolders.Load(); got != 0 {
			t.Fatalf("leaked nonRebaseHolders=%d want 0", got)
		}
		if got := tbl.rebaseDrainWaiters.Load(); got != 0 {
			t.Fatalf("leaked rebaseDrainWaiters=%d want 0", got)
		}
		if tx.holdsNonRebaseFence {
			t.Fatal("expected holdsNonRebaseFence=false after cancel")
		}
	})

	// 3. Concurrent tx.Abort() during drain returns ErrTxnClosed with zero counter leaks.
	t.Run("AbortDuringDrain", func(t *testing.T) {
		mgr, _ := w22_3_openNativeManager(t, "accounts")
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin: %v", err)
		}

		tbl := tx.getRowLockTable()
		const stripe uint8 = 5
		if !tbl.tryEnterFastRebaseCommit(stripe) {
			t.Fatal("expected fast rebase commit entry to succeed")
		}
		defer tbl.leaveFastRebaseCommit(stripe)

		errCh := make(chan error, 1)
		go func() {
			tx.mu.Lock()
			e := tx.ensureNonRebaseRowLockFenceLocked(context.Background(), tbl)
			tx.mu.Unlock()
			errCh <- e
		}()

		deadline := time.Now().Add(2 * time.Second)
		for tbl.rebaseDrainWaiters.Load() == 0 {
			if time.Now().After(deadline) {
				t.Fatal("timed out waiting for drain waiter to block")
			}
			time.Sleep(time.Millisecond)
		}
		if err := tx.Abort(); err != nil {
			t.Fatalf("abort: %v", err)
		}
		if got := <-errCh; !errors.Is(got, ErrTxnClosed) {
			t.Fatalf("err=%v want ErrTxnClosed", got)
		}
		if got := tbl.nonRebaseHolders.Load(); got != 0 {
			t.Fatalf("leaked nonRebaseHolders=%d want 0", got)
		}
		if got := tbl.rebaseDrainWaiters.Load(); got != 0 {
			t.Fatalf("leaked rebaseDrainWaiters=%d want 0", got)
		}
	})

	// 4. Manager.Close() / wakeAllAndClear() during drain wakes waiters with backenddb.ErrClosed and zero leaks.
	t.Run("CloseDuringDrain", func(t *testing.T) {
		mgr, _ := w22_3_openNativeManager(t, "accounts")
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin: %v", err)
		}
		defer tx.Abort()

		tbl := tx.getRowLockTable()
		const stripe uint8 = 7
		if !tbl.tryEnterFastRebaseCommit(stripe) {
			t.Fatal("expected fast rebase commit entry to succeed")
		}
		defer tbl.leaveFastRebaseCommit(stripe)

		errCh := make(chan error, 1)
		go func() {
			tx.mu.Lock()
			e := tx.ensureNonRebaseRowLockFenceLocked(context.Background(), tbl)
			tx.mu.Unlock()
			errCh <- e
		}()

		deadline := time.Now().Add(2 * time.Second)
		for tbl.rebaseDrainWaiters.Load() == 0 {
			if time.Now().After(deadline) {
				t.Fatal("timed out waiting for drain waiter to block")
			}
			time.Sleep(time.Millisecond)
		}
		tbl.wakeAllAndClear()
		if !tbl.closedFlag.Load() {
			t.Fatal("expected closedFlag=true after wakeAllAndClear")
		}
		if got := <-errCh; !errors.Is(got, backenddb.ErrClosed) {
			t.Fatalf("err=%v want backenddb.ErrClosed", got)
		}
		if got := tbl.nonRebaseHolders.Load(); got != 0 {
			t.Fatalf("leaked nonRebaseHolders=%d want 0", got)
		}
		if got := tbl.rebaseDrainWaiters.Load(); got != 0 {
			t.Fatalf("leaked rebaseDrainWaiters=%d want 0", got)
		}
	})
}
