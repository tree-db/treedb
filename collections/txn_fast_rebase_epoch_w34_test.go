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
	"unsafe"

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

	probeTx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("probe begin: %v", err)
	}
	tbl := probeTx.getRowLockTable()
	_ = probeTx.Abort()
	if tbl == nil {
		t.Fatal("expected non-nil row lock table")
	}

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

	t.Run("ContextCancelDuringDrain", func(t *testing.T) {
		mgr, _ := w22_3_openNativeManager(t, "accounts")
		holder, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("holder begin: %v", err)
		}
		defer holder.Abort()
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin: %v", err)
		}
		defer tx.Abort()

		tbl := tx.getRowLockTable()
		const stripe uint8 = 3
		if !tbl.tryEnterFastRebaseCommit(stripe, holder, []txnKeyID{{collection: "accounts", docID: "k1"}}) {
			t.Fatal("expected fast rebase commit entry to succeed")
		}
		defer tbl.leaveFastRebaseCommit(stripe, holder)

		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()

		tx.mu.Lock()
		err = tx.ensureNonRebaseRowLockFenceLocked(ctx, tbl, false)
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
		if tx.holdsNonRebaseFence || tx.nonRebaseFenceDrained || tx.nonRebaseFenceWaiters != 0 {
			t.Fatalf("leaked fence state: holds=%v drained=%v waiters=%d", tx.holdsNonRebaseFence, tx.nonRebaseFenceDrained, tx.nonRebaseFenceWaiters)
		}
	})

	t.Run("AbortDuringDrain", func(t *testing.T) {
		mgr, _ := w22_3_openNativeManager(t, "accounts")
		holder, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("holder begin: %v", err)
		}
		defer holder.Abort()
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin: %v", err)
		}

		tbl := tx.getRowLockTable()
		const stripe uint8 = 5
		if !tbl.tryEnterFastRebaseCommit(stripe, holder, []txnKeyID{{collection: "accounts", docID: "k1"}}) {
			t.Fatal("expected fast rebase commit entry to succeed")
		}
		defer tbl.leaveFastRebaseCommit(stripe, holder)

		errCh := make(chan error, 1)
		go func() {
			tx.mu.Lock()
			e := tx.ensureNonRebaseRowLockFenceLocked(context.Background(), tbl, false)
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

	t.Run("CloseDuringDrain", func(t *testing.T) {
		mgr, _ := w22_3_openNativeManager(t, "accounts")
		holder, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("holder begin: %v", err)
		}
		defer holder.Abort()
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin: %v", err)
		}
		defer tx.Abort()

		tbl := tx.getRowLockTable()
		const stripe uint8 = 7
		if !tbl.tryEnterFastRebaseCommit(stripe, holder, []txnKeyID{{collection: "accounts", docID: "k1"}}) {
			t.Fatal("expected fast rebase commit entry to succeed")
		}
		defer tbl.leaveFastRebaseCommit(stripe, holder)

		errCh := make(chan error, 1)
		go func() {
			tx.mu.Lock()
			e := tx.ensureNonRebaseRowLockFenceLocked(context.Background(), tbl, false)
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

func TestW34_P1_FastRebaseEpochNoWaitAndSkipLockedKeyAware(t *testing.T) {
	if sz := unsafe.Sizeof(txnFastRebaseStripe{}); sz != 64 {
		t.Fatalf("unsafe.Sizeof(txnFastRebaseStripe{}) = %d, want 64", sz)
	}
	mgr, col := w22_3_openNativeManager(t, "accounts")
	for _, id := range []string{"0001", "0002", "0003", "0004", "0005", "0006", "0007"} {
		if _, err := col.Insert([]byte(id), []byte(`{"balance":100}`)); err != nil {
			t.Fatalf("insert %s: %v", id, err)
		}
	}

	holder1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("holder1 begin: %v", err)
	}
	defer holder1.Abort()
	holder2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("holder2 begin: %v", err)
	}
	defer holder2.Abort()

	tbl := holder1.getRowLockTable()
	// Use >4 keys on holder1 to exercise extra slice path, and collide holder2 on the same stripe.
	const stripe uint8 = 11
	keys1 := []txnKeyID{
		{collection: "accounts", docID: "0001"},
		{collection: "accounts", docID: "0002"},
		{collection: "accounts", docID: "0003"},
		{collection: "accounts", docID: "0004"},
		{collection: "accounts", docID: "0005"},
	}
	if !tbl.tryEnterFastRebaseCommit(stripe, holder1, keys1) {
		t.Fatal("holder1 enter failed")
	}
	if !tbl.tryEnterFastRebaseCommit(stripe, holder2, []txnKeyID{{collection: "accounts", docID: "0006"}}) {
		t.Fatal("holder2 enter failed")
	}

	// 1. Unrelated key "0007" succeeds immediately under NOWAIT and SKIP LOCKED
	// for all three APIs without blocking on the active fast-epoch commits.
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	t.Run("UnrelatedKeySucceedsNonBlocking", func(t *testing.T) {
		tx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin: %v", err)
		}
		acq, err := tx1.LockKey(ctx, "accounts", []byte("0007"), RowLockModeUpdate, true, false)
		if err != nil || !acq {
			t.Fatalf("LockKey NOWAIT unrelated: acq=%v err=%v", acq, err)
		}
		_ = tx1.Abort()

		tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin: %v", err)
		}
		acq, _, _, _, err = tx2.LockKeyForReadCommittedRefresh(ctx, "accounts", []byte("0007"), RowLockModeUpdate, false, true)
		if err != nil || !acq {
			t.Fatalf("Refresh SKIP LOCKED unrelated: acq=%v err=%v", acq, err)
		}
		_ = tx2.Abort()
	})

	// 2. Conflicting keys (both inline "0001", overflow "0005", and collided-stripe "0006")
	// return ErrLockNotAvailable under NOWAIT and release the fence cleanly.
	t.Run("ConflictingKeyNoWaitReturnsErrLockNotAvailable", func(t *testing.T) {
		for _, conflictID := range []string{"0001", "0005", "0006"} {
			tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
			if err != nil {
				t.Fatalf("begin: %v", err)
			}
			acq, err := tx.LockKey(ctx, "accounts", []byte(conflictID), RowLockModeUpdate, true, false)
			if acq || !errors.Is(err, ErrLockNotAvailable) {
				t.Fatalf("LockKey NOWAIT %s: acq=%v err=%v want ErrLockNotAvailable", conflictID, acq, err)
			}
			if got := tbl.nonRebaseHolders.Load(); got != 0 {
				t.Fatalf("leaked nonRebaseHolders after NOWAIT %s: %d", conflictID, got)
			}
			_ = tx.Abort()

			tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
			if err != nil {
				t.Fatalf("begin: %v", err)
			}
			acq, _, _, _, err = tx2.LockKeyForReadCommittedRefresh(ctx, "accounts", []byte(conflictID), RowLockModeUpdate, true, false)
			if acq || !errors.Is(err, ErrLockNotAvailable) {
				t.Fatalf("Refresh NOWAIT %s: acq=%v err=%v want ErrLockNotAvailable", conflictID, acq, err)
			}
			if got := tbl.nonRebaseHolders.Load(); got != 0 {
				t.Fatalf("leaked nonRebaseHolders after Refresh NOWAIT %s: %d", conflictID, got)
			}
			_ = tx2.Abort()
		}
	})

	// 3. Batch SKIP LOCKED returns exactly 1 entry per input row, skipping ONLY conflicting keys.
	t.Run("BatchSkipLockedAndNoWait", func(t *testing.T) {
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin: %v", err)
		}
		ids := [][]byte{[]byte("0001"), []byte("0005"), []byte("0006"), []byte("0007")}
		entries, _, err := tx.LockKeysForReadCommittedRefreshBatch(ctx, "accounts", ids, RowLockModeUpdate, false, true, nil)
		if err != nil {
			t.Fatalf("batch skipLocked err=%v", err)
		}
		if len(entries) != 4 {
			t.Fatalf("len(entries)=%d want 4", len(entries))
		}
		wantAcq := []bool{false, false, false, true}
		for i, w := range wantAcq {
			if entries[i].Acquired != w {
				t.Fatalf("entry[%d] (%s) Acquired=%v want %v", i, entries[i].ID, entries[i].Acquired, w)
			}
		}
		// Restoring the single acquired lock must release the fence.
		tx.RestoreRowLockBatch("accounts", entries)
		if got := tbl.nonRebaseHolders.Load(); got != 0 {
			t.Fatalf("leaked nonRebaseHolders after RestoreRowLockBatch=%d want 0", got)
		}
		_ = tx.Abort()

		// Batch NOWAIT must fail with ErrLockNotAvailable and release fence.
		tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin: %v", err)
		}
		_, _, err = tx2.LockKeysForReadCommittedRefreshBatch(ctx, "accounts", ids, RowLockModeUpdate, true, false, nil)
		if !errors.Is(err, ErrLockNotAvailable) {
			t.Fatalf("batch NOWAIT err=%v want ErrLockNotAvailable", err)
		}
		if got := tbl.nonRebaseHolders.Load(); got != 0 {
			t.Fatalf("leaked nonRebaseHolders after batch NOWAIT=%d want 0", got)
		}
		_ = tx2.Abort()

		// Batch SKIP LOCKED when ALL rows conflict must still return 1 entry per row and release fence.
		tx3, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin: %v", err)
		}
		onlyConflict := [][]byte{[]byte("0001"), []byte("0006")}
		entries, _, err = tx3.LockKeysForReadCommittedRefreshBatch(ctx, "accounts", onlyConflict, RowLockModeUpdate, false, true, nil)
		if err != nil {
			t.Fatalf("batch all-skip err=%v", err)
		}
		if len(entries) != 2 || entries[0].Acquired || entries[1].Acquired {
			t.Fatalf("unexpected all-skip entries: %+v", entries)
		}
		if got := tbl.nonRebaseHolders.Load(); got != 0 {
			t.Fatalf("leaked nonRebaseHolders after all-skip batch=%d want 0", got)
		}
		_ = tx3.Abort()
	})

	// Leave holder1 first while holder2 stays active on the same stripe.
	tbl.leaveFastRebaseCommit(stripe, holder1)
	if tbl.hasFastRebaseKeyConflict(txnKeyID{collection: "accounts", docID: "0001"}) {
		t.Fatal("expected 0001 conflict cleared after holder1 left")
	}
	if !tbl.hasFastRebaseKeyConflict(txnKeyID{collection: "accounts", docID: "0006"}) {
		t.Fatal("expected 0006 conflict still active for holder2")
	}
	tbl.leaveFastRebaseCommit(stripe, holder2)
	if tbl.anyFastRebaseCommitActive() {
		t.Fatal("expected no active fast rebase commits")
	}
	if got := tbl.nonRebaseHolders.Load(); got != 0 {
		t.Fatalf("leaked nonRebaseHolders=%d want 0", got)
	}
	if got := tbl.rebaseDrainWaiters.Load(); got != 0 {
		t.Fatalf("leaked rebaseDrainWaiters=%d want 0", got)
	}
}

func TestW34_P1_ConcurrentSameTxnWaitsForDrainCompletion(t *testing.T) {
	mgr, col := w22_3_openNativeManager(t, "accounts")
	if _, err := col.Insert([]byte("0001"), []byte(`{"balance":100}`)); err != nil {
		t.Fatalf("insert 0001: %v", err)
	}
	if _, err := col.Insert([]byte("0002"), []byte(`{"balance":100}`)); err != nil {
		t.Fatalf("insert 0002: %v", err)
	}
	holder, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("holder begin: %v", err)
	}
	defer holder.Abort()
	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("tx begin: %v", err)
	}
	defer tx.Abort()

	tbl := tx.getRowLockTable()
	const stripe uint8 = 2
	if !tbl.tryEnterFastRebaseCommit(stripe, holder, []txnKeyID{{collection: "accounts", docID: "0001"}}) {
		t.Fatal("holder enter failed")
	}

	g1Done := make(chan error, 1)
	go func() {
		_, e := tx.LockKey(context.Background(), "accounts", []byte("0001"), RowLockModeUpdate, false, false)
		g1Done <- e
	}()

	deadline := time.Now().Add(2 * time.Second)
	for tbl.rebaseDrainWaiters.Load() < 1 {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for g1 to enter drain wait")
		}
		time.Sleep(time.Millisecond)
	}

	// Second concurrent lock call on the SAME tx must ALSO wait until drain completes.
	ctx2, cancel2 := context.WithCancel(context.Background())
	g2Done := make(chan error, 1)
	go func() {
		_, e := tx.LockKey(ctx2, "accounts", []byte("0002"), RowLockModeUpdate, false, false)
		g2Done <- e
	}()

	for tbl.rebaseDrainWaiters.Load() < 2 {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for g2 to join drain wait (must not bypass undrained fence)")
		}
		time.Sleep(time.Millisecond)
	}

	// Canceling g2 while g1 is still waiting MUST NOT unregister the fence.
	cancel2()
	if err := <-g2Done; !errors.Is(err, context.Canceled) {
		t.Fatalf("g2 err=%v want context.Canceled", err)
	}
	if got := tbl.nonRebaseHolders.Load(); got != 1 {
		t.Fatalf("nonRebaseHolders=%d after g2 cancel, want 1 (g1 still waiting)", got)
	}
	select {
	case err := <-g1Done:
		t.Fatalf("g1 returned prematurely while epoch active: %v", err)
	default:
	}

	// Releasing holder wakes g1 and completes drain.
	tbl.leaveFastRebaseCommit(stripe, holder)
	if err := <-g1Done; err != nil {
		t.Fatalf("g1 err=%v want nil", err)
	}
	tx.mu.Lock()
	drained := tx.nonRebaseFenceDrained
	waiters := tx.nonRebaseFenceWaiters
	tx.mu.Unlock()
	if !drained || waiters != 0 {
		t.Fatalf("expected drained=true waiters=0, got drained=%v waiters=%d", drained, waiters)
	}

	// Restoring the last row lock releases the fence cleanly.
	tx.RestoreRowLock("accounts", []byte("0001"), RowLockModeNone, false)
	if got := tbl.nonRebaseHolders.Load(); got != 0 {
		t.Fatalf("leaked nonRebaseHolders after RestoreRowLock=%d want 0", got)
	}
	if got := tbl.rebaseDrainWaiters.Load(); got != 0 {
		t.Fatalf("leaked rebaseDrainWaiters=%d want 0", got)
	}
}

func TestW34_P1_NotifyBeforeLockWaitOnEpochDrain(t *testing.T) {
	mgr, _ := w22_3_openNativeManager(t, "accounts")
	holder, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("holder begin: %v", err)
	}
	defer holder.Abort()
	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("tx begin: %v", err)
	}
	defer tx.Abort()

	tbl := tx.getRowLockTable()
	const stripe uint8 = 9
	if !tbl.tryEnterFastRebaseCommit(stripe, holder, []txnKeyID{{collection: "accounts", docID: "k1"}}) {
		t.Fatal("holder enter failed")
	}
	defer tbl.leaveFastRebaseCommit(stripe, holder)

	sentinel := errors.New("flush failed before drain wait")
	var called atomic.Int64
	ctx := WithBeforeLockWait(context.Background(), func() error {
		called.Add(1)
		return sentinel
	})

	tx.mu.Lock()
	err = tx.ensureNonRebaseRowLockFenceLocked(ctx, tbl, false)
	tx.mu.Unlock()
	if !errors.Is(err, sentinel) {
		t.Fatalf("err=%v want sentinel", err)
	}
	if called.Load() != 1 {
		t.Fatalf("beforeLockWait called=%d want 1", called.Load())
	}
	if got := tbl.nonRebaseHolders.Load(); got != 0 {
		t.Fatalf("leaked nonRebaseHolders=%d want 0", got)
	}
	if got := tbl.rebaseDrainWaiters.Load(); got != 0 {
		t.Fatalf("leaked rebaseDrainWaiters=%d want 0", got)
	}
}

func TestW34_P1_CtxCancelAfterDrainWakeRechecked(t *testing.T) {
	mgr, _ := w22_3_openNativeManager(t, "accounts")
	holder, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("holder begin: %v", err)
	}
	defer holder.Abort()
	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("tx begin: %v", err)
	}
	defer tx.Abort()

	tbl := tx.getRowLockTable()
	const stripe uint8 = 13
	if !tbl.tryEnterFastRebaseCommit(stripe, holder, []txnKeyID{{collection: "accounts", docID: "k1"}}) {
		t.Fatal("holder enter failed")
	}

	ctx, cancel := context.WithCancel(context.Background())
	// Release holder and cancel inside NotifyBeforeLockWait? No: release holder and
	// cancel before select so either branch winning MUST return context.Canceled.
	ctx = WithBeforeLockWait(ctx, func() error {
		tbl.leaveFastRebaseCommit(stripe, holder)
		cancel()
		return nil
	})

	tx.mu.Lock()
	err = tx.ensureNonRebaseRowLockFenceLocked(ctx, tbl, false)
	tx.mu.Unlock()
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err=%v want context.Canceled", err)
	}
	if got := tbl.nonRebaseHolders.Load(); got != 0 {
		t.Fatalf("leaked nonRebaseHolders=%d want 0", got)
	}
	if got := tbl.rebaseDrainWaiters.Load(); got != 0 {
		t.Fatalf("leaked rebaseDrainWaiters=%d want 0", got)
	}
}
