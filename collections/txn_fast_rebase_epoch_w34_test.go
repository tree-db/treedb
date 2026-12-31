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
	k1 := txnKeyID{collection: "accounts", docID: "k1"}

	t.Run("PrepareDrainInactiveNoLeak", func(t *testing.T) {
		tbl := &txnRowLockTable{}
		ch, active := tbl.prepareRebaseDrainWaitForKey(k1)
		if active || ch != nil {
			t.Fatalf("expected inactive drain when idle, got active=%v ch=%v", active, ch)
		}
		if got := tbl.rebaseDrainWaiters.Load(); got != 0 {
			t.Fatalf("leaked rebaseDrainWaiters=%d want 0", got)
		}
		tbl.closedFlag.Store(true)
		tbl.rebaseCommitStripes[0].count.Add(1)
		ch, active = tbl.prepareRebaseDrainWaitForKey(k1)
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
		if !tbl.tryEnterFastRebaseCommit(stripe, holder, []txnKeyID{k1}) {
			t.Fatal("expected fast rebase commit entry to succeed")
		}
		defer tbl.leaveFastRebaseCommit(stripe, holder)

		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()

		tx.mu.Lock()
		unlocked, err := tx.ensureNonRebaseRowLockFenceLocked(ctx, tbl, k1, false)
		tx.mu.Unlock()
		if !unlocked {
			t.Fatal("expected drain wait to unlock tx.mu")
		}
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("err=%v want context.DeadlineExceeded", err)
		}
		if got := tbl.nonRebaseHolders.Load(); got != 0 {
			t.Fatalf("leaked nonRebaseHolders=%d want 0", got)
		}
		if got := tbl.rebaseDrainWaiters.Load(); got != 0 {
			t.Fatalf("leaked rebaseDrainWaiters=%d want 0", got)
		}
		if tx.cold != nil && (tx.cold.holdsNonRebaseFence || tx.cold.nonRebaseFenceDrained || tx.cold.nonRebaseFenceWaiters != 0) {
			t.Fatalf("leaked fence state: holds=%v drained=%v waiters=%d", tx.cold.holdsNonRebaseFence, tx.cold.nonRebaseFenceDrained, tx.cold.nonRebaseFenceWaiters)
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
		if !tbl.tryEnterFastRebaseCommit(stripe, holder, []txnKeyID{k1}) {
			t.Fatal("expected fast rebase commit entry to succeed")
		}
		defer tbl.leaveFastRebaseCommit(stripe, holder)

		errCh := make(chan error, 1)
		go func() {
			tx.mu.Lock()
			_, e := tx.ensureNonRebaseRowLockFenceLocked(context.Background(), tbl, k1, false)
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
		if !tbl.tryEnterFastRebaseCommit(stripe, holder, []txnKeyID{k1}) {
			t.Fatal("expected fast rebase commit entry to succeed")
		}
		defer tbl.leaveFastRebaseCommit(stripe, holder)

		errCh := make(chan error, 1)
		go func() {
			tx.mu.Lock()
			_, e := tx.ensureNonRebaseRowLockFenceLocked(context.Background(), tbl, k1, false)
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
		tx.RestoreRowLockBatch("accounts", entries)
		if got := tbl.nonRebaseHolders.Load(); got != 0 {
			t.Fatalf("leaked nonRebaseHolders after RestoreRowLockBatch=%d want 0", got)
		}
		_ = tx.Abort()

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

func TestW34_P1_BlockingDisjointKeyDoesNotWaitOnUnrelatedEpoch(t *testing.T) {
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
	tbl := holder.getRowLockTable()
	const stripe uint8 = 4
	if !tbl.tryEnterFastRebaseCommit(stripe, holder, []txnKeyID{{collection: "accounts", docID: "0001"}}) {
		t.Fatal("holder enter failed")
	}

	// Blocking LockKey on disjoint key 0002 MUST succeed immediately (even when
	// another fast-epoch commit occupies the exact same stripe!).
	holderSameStripe, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("holderSameStripe begin: %v", err)
	}
	defer holderSameStripe.Abort()
	if !tbl.tryEnterFastRebaseCommit(stripe, holderSameStripe, []txnKeyID{{collection: "accounts", docID: "0003"}}) {
		t.Fatal("holderSameStripe enter failed")
	}
	defer tbl.leaveFastRebaseCommit(stripe, holderSameStripe)

	txDisjoint, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("begin disjoint: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	acq, err := txDisjoint.LockKey(ctx, "accounts", []byte("0002"), RowLockModeUpdate, false, false)
	cancel()
	if err != nil || !acq {
		t.Fatalf("blocking LockKey on disjoint key failed: acq=%v err=%v", acq, err)
	}
	_ = txDisjoint.Abort()

	// Blocking LockKeyForReadCommittedRefresh on disjoint key 0002 MUST succeed immediately.
	txRefresh, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("begin refresh: %v", err)
	}
	ctxR, cancelR := context.WithTimeout(context.Background(), 200*time.Millisecond)
	acqR, _, _, _, err := txRefresh.LockKeyForReadCommittedRefresh(ctxR, "accounts", []byte("0002"), RowLockModeUpdate, false, false)
	cancelR()
	if err != nil || !acqR {
		t.Fatalf("blocking Refresh on disjoint key failed: acq=%v err=%v", acqR, err)
	}
	_ = txRefresh.Abort()

	// Blocking batch LockKeysForReadCommittedRefreshBatch on disjoint key 0002 MUST also succeed immediately.
	txBatch, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("begin batch: %v", err)
	}
	ctxB, cancelB := context.WithTimeout(context.Background(), 200*time.Millisecond)
	entries, _, err := txBatch.LockKeysForReadCommittedRefreshBatch(ctxB, "accounts", [][]byte{[]byte("0002")}, RowLockModeUpdate, false, false, nil)
	cancelB()
	if err != nil || len(entries) != 1 || !entries[0].Acquired {
		t.Fatalf("blocking batch on disjoint key failed: entries=%+v err=%v", entries, err)
	}
	_ = txBatch.Abort()

	// Blocking LockKey on SAME key 0001 MUST wait until holder leaves.
	txSame, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("begin same: %v", err)
	}
	defer txSame.Abort()
	done := make(chan error, 1)
	go func() {
		_, e := txSame.LockKey(context.Background(), "accounts", []byte("0001"), RowLockModeUpdate, false, false)
		done <- e
	}()
	deadline := time.Now().Add(2 * time.Second)
	for tbl.rebaseDrainWaiters.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for same-key waiter to block")
		}
		time.Sleep(time.Millisecond)
	}
	select {
	case err := <-done:
		t.Fatalf("same-key blocking LockKey returned early: %v", err)
	default:
	}
	tbl.leaveFastRebaseCommit(stripe, holder)
	if err := <-done; err != nil {
		t.Fatalf("same-key blocking LockKey err=%v", err)
	}
	txSame.RestoreRowLock("accounts", []byte("0001"), RowLockModeNone, false)
	if got := tbl.nonRebaseHolders.Load(); got != 0 {
		t.Fatalf("leaked nonRebaseHolders=%d want 0", got)
	}
}

func TestW34_P1_ConcurrentSameTxnWaitsForDrainCompletion(t *testing.T) {
	mgr, col := w22_3_openNativeManager(t, "accounts")
	if _, err := col.Insert([]byte("0001"), []byte(`{"balance":100}`)); err != nil {
		t.Fatalf("insert 0001: %v", err)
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

	// Second concurrent lock call on the SAME tx and conflicting key MUST ALSO join drain wait.
	ctx2, cancel2 := context.WithCancel(context.Background())
	g2Done := make(chan error, 1)
	go func() {
		_, e := tx.LockKey(ctx2, "accounts", []byte("0001"), RowLockModeUpdate, false, false)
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

	tbl.leaveFastRebaseCommit(stripe, holder)
	if err := <-g1Done; err != nil {
		t.Fatalf("g1 err=%v want nil", err)
	}
	tx.mu.Lock()
	drained := tx.cold != nil && tx.cold.nonRebaseFenceDrained
	var waiters uint32
	if tx.cold != nil {
		waiters = tx.cold.nonRebaseFenceWaiters
	}
	tx.mu.Unlock()
	if !drained || waiters != 0 {
		t.Fatalf("expected drained=true waiters=0, got drained=%v waiters=%d", drained, waiters)
	}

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
	k1 := txnKeyID{collection: "accounts", docID: "k1"}
	const stripe uint8 = 9
	if !tbl.tryEnterFastRebaseCommit(stripe, holder, []txnKeyID{k1}) {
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
	unlocked, err := tx.ensureNonRebaseRowLockFenceLocked(ctx, tbl, k1, false)
	tx.mu.Unlock()
	if !unlocked {
		t.Fatal("expected unlocked=true when NotifyBeforeLockWait ran")
	}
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
	k1 := txnKeyID{collection: "accounts", docID: "k1"}
	const stripe uint8 = 13
	if !tbl.tryEnterFastRebaseCommit(stripe, holder, []txnKeyID{k1}) {
		t.Fatal("holder enter failed")
	}

	ctx, cancel := context.WithCancel(context.Background())
	ctx = WithBeforeLockWait(ctx, func() error {
		tbl.leaveFastRebaseCommit(stripe, holder)
		cancel()
		return nil
	})

	tx.mu.Lock()
	unlocked, err := tx.ensureNonRebaseRowLockFenceLocked(ctx, tbl, k1, false)
	tx.mu.Unlock()
	if !unlocked {
		t.Fatal("expected unlocked=true")
	}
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

func TestW34_P1_DrainRevalidatesCollectionAfterSavepointRollback(t *testing.T) {
	runCase := func(t *testing.T, name string, invoke func(tx *Transaction, ctx context.Context) error) {
		t.Run(name, func(t *testing.T) {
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

			if err := tx.Savepoint("sp0"); err != nil {
				t.Fatalf("savepoint: %v", err)
			}
			if err := tx.StageCreateCollection(CollectionMeta{Name: "tmp_drain_col"}); err != nil {
				t.Fatalf("stage create: %v", err)
			}
			tbl := tx.getRowLockTable()
			const stripe uint8 = 15
			if !tbl.tryEnterFastRebaseCommit(stripe, holder, []txnKeyID{{collection: "tmp_drain_col", docID: "k1"}}) {
				t.Fatal("holder enter failed")
			}

			// Roll back savepoint (removing tmp_drain_col and pooling its state) while tx.mu is released during drain.
			ctx := WithBeforeLockWait(context.Background(), func() error {
				if rbErr := tx.RollbackToSavepoint("sp0"); rbErr != nil {
					return rbErr
				}
				tbl.leaveFastRebaseCommit(stripe, holder)
				return nil
			})

			err = invoke(tx, ctx)
			if !errors.Is(err, ErrCollectionNotFound) {
				t.Fatalf("err=%v want ErrCollectionNotFound", err)
			}
			if got := tbl.nonRebaseHolders.Load(); got != 0 {
				t.Fatalf("leaked nonRebaseHolders=%d want 0", got)
			}
			if got := tbl.rebaseDrainWaiters.Load(); got != 0 {
				t.Fatalf("leaked rebaseDrainWaiters=%d want 0", got)
			}
		})
	}

	runCase(t, "LockKey", func(tx *Transaction, ctx context.Context) error {
		_, err := tx.LockKey(ctx, "tmp_drain_col", []byte("k1"), RowLockModeUpdate, false, false)
		return err
	})
	runCase(t, "LockKeyForReadCommittedRefresh", func(tx *Transaction, ctx context.Context) error {
		_, _, _, _, err := tx.LockKeyForReadCommittedRefresh(ctx, "tmp_drain_col", []byte("k1"), RowLockModeUpdate, false, false)
		return err
	})
	runCase(t, "LockKeysForReadCommittedRefreshBatch", func(tx *Transaction, ctx context.Context) error {
		_, _, err := tx.LockKeysForReadCommittedRefreshBatch(ctx, "tmp_drain_col", [][]byte{[]byte("k1")}, RowLockModeUpdate, false, false, nil)
		return err
	})
}

func TestW34_P1_RejectedEpochEntrantDoesNotProlongDrain(t *testing.T) {
	tbl := &txnRowLockTable{}
	tbl.nonRebaseHolders.Store(1)
	const stripe uint8 = 6
	tx := &Transaction{}
	if tbl.tryEnterFastRebaseCommit(stripe, tx, []txnKeyID{{collection: "accounts", docID: "k1"}}) {
		t.Fatal("expected fast rebase commit rejected when nonRebaseHolders > 0")
	}
	if got := tbl.rebaseCommitStripes[stripe].count.Load(); got != 0 {
		t.Fatalf("rejected entrant mutated stripe count: %d", got)
	}
	if tbl.rebaseCommitStripes[stripe].active != 0 {
		t.Fatalf("rejected entrant added active entry: %d", tbl.rebaseCommitStripes[stripe].active)
	}
	if tbl.hasFastRebaseKeyConflict(txnKeyID{collection: "accounts", docID: "k1"}) {
		t.Fatal("rejected entrant caused key conflict")
	}
}

func TestW34_P1_ExclusiveRebaseWaitPinsFenceAcrossRestoreRowLock(t *testing.T) {
	mgr, col := w22_3_openNativeManager(t, "accounts")
	if _, err := col.Insert([]byte("k1"), []byte(`{"balance":100}`)); err != nil {
		t.Fatalf("insert k1: %v", err)
	}
	if _, err := col.Insert([]byte("k2"), []byte(`{"balance":100}`)); err != nil {
		t.Fatalf("insert k2: %v", err)
	}

	// Lock k1 exclusively in blocker so tx must wait on k1 during acquireRebaseLocksForCommitLockedMode.
	blocker, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("blocker begin: %v", err)
	}
	defer blocker.Abort()
	if _, err := blocker.LockKey(context.Background(), "accounts", []byte("k1"), RowLockModeUpdate, false, false); err != nil {
		t.Fatalf("blocker lock k1: %v", err)
	}

	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("tx begin: %v", err)
	}
	defer tx.Abort()
	if _, err := tx.LockKey(context.Background(), "accounts", []byte("k2"), RowLockModeUpdate, false, false); err != nil {
		t.Fatalf("tx lock k2: %v", err)
	}
	// Stage a rebase on k1 so acquireRebaseLocksForCommitLockedMode(ctx, true) acquires exclusive lock on k1.
	if _, _, err := tx.StageReadCommittedRebase("accounts", []byte("k1"), func(cur []byte) ([]byte, bool, error) {
		return cur, false, nil
	}); err != nil {
		t.Fatalf("stage rebase k1: %v", err)
	}

	tbl := tx.getRowLockTable()
	acqDone := make(chan error, 1)
	go func() {
		tx.mu.Lock()
		e := tx.acquireRebaseLocksForCommitLockedMode(context.Background(), true)
		tx.mu.Unlock()
		acqDone <- e
	}()

	// Wait until tx is queued waiting on k1.
	deadline := time.Now().Add(2 * time.Second)
	for tbl.waiterCount.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for tx to block on k1")
		}
		time.Sleep(time.Millisecond)
	}

	// Concurrently drop tx's only held lock (k2); fence MUST stay pinned because exclusive rebase wait is active!
	// Both blocker (holding k1) and tx (pinned across its exclusive rebase wait) contribute to nonRebaseHolders.
	tx.RestoreRowLock("accounts", []byte("k2"), RowLockModeNone, false)
	if got := tbl.nonRebaseHolders.Load(); got != 2 {
		t.Fatalf("nonRebaseHolders=%d after RestoreRowLock(k2) while exclusive rebase wait active, want 2", got)
	}
	tx.mu.Lock()
	stillFenced := tx.holdsNonRebaseFenceLocked()
	tx.mu.Unlock()
	if !stillFenced {
		t.Fatal("expected tx.holdsNonRebaseFenceLocked()=true while exclusive rebase wait is active")
	}

	// Release blocker so tx acquires k1.
	_ = blocker.Abort()
	if err := <-acqDone; err != nil {
		t.Fatalf("acquireRebaseLocksForCommitLockedMode err=%v", err)
	}
	if got := tbl.nonRebaseHolders.Load(); got != 1 {
		t.Fatalf("expected nonRebaseHolders=1 while tx holds exclusive k1 lock, got %d", got)
	}
	_ = tx.Abort()
	if got := tbl.nonRebaseHolders.Load(); got != 0 {
		t.Fatalf("leaked nonRebaseHolders after abort=%d want 0", got)
	}
}

func TestW34_P1_ReleaseFastRebaseEpochInvalidatesRebaseSetSeq(t *testing.T) {
	mgr, col := w22_3_openNativeManager(t, "accounts")
	if _, err := col.Insert([]byte("k1"), []byte(`{"balance":100}`)); err != nil {
		t.Fatalf("insert k1: %v", err)
	}
	if _, err := col.Insert([]byte("k2"), []byte(`{"balance":100}`)); err != nil {
		t.Fatalf("insert k2: %v", err)
	}
	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("tx begin: %v", err)
	}
	defer tx.Abort()
	if _, _, err := tx.StageReadCommittedRebase("accounts", []byte("k1"), func(cur []byte) ([]byte, bool, error) {
		return cur, false, nil
	}); err != nil {
		t.Fatalf("stage rebase k1: %v", err)
	}

	tx.mu.Lock()
	if err := tx.acquireRebaseLocksForCommitLockedWithMode(context.Background(), false, true); err != nil {
		tx.mu.Unlock()
		t.Fatalf("acquire fast epoch: %v", err)
	}
	if !tx.fastRebaseCommitLock {
		tx.mu.Unlock()
		t.Fatal("expected fastRebaseCommitLock=true")
	}
	preSeq := tx.rebaseSetSeq
	tx.mu.Unlock()

	// Concurrent same-tx LockKey on unrelated key drops the fast epoch and MUST bump rebaseSetSeq.
	if _, err := tx.LockKey(context.Background(), "accounts", []byte("k2"), RowLockModeUpdate, false, false); err != nil {
		t.Fatalf("lock k2: %v", err)
	}
	tx.mu.Lock()
	dropped := !tx.fastRebaseCommitLock
	postSeq := tx.rebaseSetSeq
	tx.mu.Unlock()
	if !dropped {
		t.Fatal("expected fastRebaseCommitLock dropped after LockKey")
	}
	if postSeq == preSeq {
		t.Fatalf("expected rebaseSetSeq incremented after dropping fastRebaseCommitLock, stayed %d", postSeq)
	}

	// reconcileAfterTxUnlock MUST detect the invalidation and reacquire per-key protection for k1.
	tx.mu.Lock()
	guards := txnCommitGuards{
		tx:               tx,
		manager:          mgr,
		txMuLocked:       true,
		prepRebaseSetSeq: preSeq,
	}
	_, recErr := guards.reconcileAfterTxUnlock(context.Background(), nil)
	if recErr != nil {
		tx.mu.Unlock()
		t.Fatalf("reconcileAfterTxUnlock err=%v", recErr)
	}
	if _, ok := tx.rowLocks[txnKeyID{collection: "accounts", docID: "k1"}]; !ok {
		tx.mu.Unlock()
		t.Fatal("expected per-key rebase lock reacquired for k1 after reconcileAfterTxUnlock")
	}
	tx.mu.Unlock()
}

func TestW34_P1_ArenaBackedFastRebaseKeysNoRaceWithSavepointRollback(t *testing.T) {
	mgr, col := w22_3_openNativeManager(t, "accounts")
	id := []byte("arena-key-0001")
	if _, err := col.Insert(id, []byte(`{"balance":100}`)); err != nil {
		t.Fatalf("insert: %v", err)
	}
	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx.Abort()
	if err := tx.Savepoint("sp0"); err != nil {
		t.Fatalf("savepoint: %v", err)
	}
	apply := func(i int, cur []byte) ([]byte, bool, error) {
		return cur, false, nil
	}
	if _, err := tx.StageReadCommittedRebaseBatchIndexed("accounts", [][]byte{id}, apply, apply, nil); err != nil {
		t.Fatalf("stage batch: %v", err)
	}

	tx.mu.Lock()
	if err := tx.acquireRebaseLocksForCommitLockedWithMode(context.Background(), false, true); err != nil {
		tx.mu.Unlock()
		t.Fatalf("acquire fast epoch: %v", err)
	}
	tbl := tx.getRowLockTable()
	stripe := tx.fastRebaseCommitStripe
	tx.mu.Unlock()

	// Concurrently scan fast-epoch stripe entries while RollbackToSavepoint mutates staged arena.
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		probe := txnKeyID{collection: "accounts", docID: string(id)}
		for {
			select {
			case <-stop:
				return
			default:
				_ = tbl.hasFastRebaseKeyConflict(probe)
			}
		}
	}()
	time.Sleep(5 * time.Millisecond)
	if err := tx.RollbackToSavepoint("sp0"); err != nil {
		close(stop)
		wg.Wait()
		t.Fatalf("rollback: %v", err)
	}
	close(stop)
	wg.Wait()

	tx.mu.Lock()
	guards := txnCommitGuards{
		tx:               tx,
		manager:          mgr,
		txMuLocked:       true,
		prepRebaseSetSeq: tx.rebaseSetSeq - 1, // force reconcile with !hasRebasesLocked()
	}
	if _, err := guards.reconcileAfterTxUnlock(context.Background(), nil); err != nil {
		tx.mu.Unlock()
		t.Fatalf("reconcile err=%v", err)
	}
	stillHeld := tx.fastRebaseCommitLock
	tx.mu.Unlock()
	if stillHeld {
		t.Fatalf("expected stale fastRebaseCommitLock released on reconcile with no rebases (stripe %d)", stripe)
	}
	if tbl.anyFastRebaseCommitActive() {
		t.Fatal("leaked active fast rebase stripe")
	}
}

func TestW34_P1_UpgradeFromRebaseCommitLockChecksFastEpochConflict(t *testing.T) {
	mgr, col := w22_3_openNativeManager(t, "accounts")
	if _, err := col.Insert([]byte("k1"), []byte(`{"balance":100}`)); err != nil {
		t.Fatalf("insert k1: %v", err)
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
	k1 := txnKeyID{collection: "accounts", docID: "k1"}
	// Seed tx holding RowLockModeRebaseCommit on k1 directly via shard lock + rowLocks map
	// while holder holds an active fast-epoch commit on k1.
	tx.mu.Lock()
	got, _, _, closed := tbl.tryAcquireCoreWithWait(k1, tx, RowLockModeRebaseCommit, false, false)
	if closed || !got {
		tx.mu.Unlock()
		t.Fatalf("seed rebase commit lock failed: got=%v closed=%v", got, closed)
	}
	tx.ensureRowLocksMapLocked(4)
	tx.incRowLockCountLocked("accounts")
	tx.setRowLockLocked(k1, RowLockModeRebaseCommit)
	tx.hasRowLocks = true
	tx.mu.Unlock()

	const stripe uint8 = 10
	if !tbl.tryEnterFastRebaseCommit(stripe, holder, []txnKeyID{k1}) {
		t.Fatal("holder fast epoch enter failed")
	}
	defer tbl.leaveFastRebaseCommit(stripe, holder)

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	if _, err := tx.LockKey(ctx, "accounts", []byte("k1"), RowLockModeUpdate, true, false); !errors.Is(err, ErrLockNotAvailable) {
		t.Fatalf("LockKey NOWAIT upgrade from RebaseCommit: err=%v want ErrLockNotAvailable", err)
	}
	if _, _, _, _, err := tx.LockKeyForReadCommittedRefresh(ctx, "accounts", []byte("k1"), RowLockModeUpdate, true, false); !errors.Is(err, ErrLockNotAvailable) {
		t.Fatalf("Refresh NOWAIT upgrade from RebaseCommit: err=%v want ErrLockNotAvailable", err)
	}
	if _, _, err := tx.LockKeysForReadCommittedRefreshBatch(ctx, "accounts", [][]byte{[]byte("k1")}, RowLockModeUpdate, true, false, nil); !errors.Is(err, ErrLockNotAvailable) {
		t.Fatalf("Batch NOWAIT upgrade from RebaseCommit: err=%v want ErrLockNotAvailable", err)
	}
}

func TestW34_P1_RetryEnsureCollectionFailureReleasesFence(t *testing.T) {
	runCase := func(t *testing.T, name string, invoke func(tx *Transaction, ctx context.Context) error) {
		t.Run(name, func(t *testing.T) {
			mgr, _ := w22_3_openNativeManager(t, "accounts")
			blocker, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
			if err != nil {
				t.Fatalf("blocker begin: %v", err)
			}
			defer blocker.Abort()
			tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
			if err != nil {
				t.Fatalf("tx begin: %v", err)
			}
			defer tx.Abort()

			if err := tx.Savepoint("sp0"); err != nil {
				t.Fatalf("savepoint: %v", err)
			}
			if err := tx.StageCreateCollection(CollectionMeta{Name: "tmp_retry_col"}); err != nil {
				t.Fatalf("stage create: %v", err)
			}
			tbl := tx.getRowLockTable()
			k := txnKeyID{collection: "tmp_retry_col", docID: "k1"}
			// Seed blocker's lock directly because tmp_retry_col only exists in tx's staged state.
			blocker.mu.Lock()
			got, _, _, closed := tbl.tryAcquireCoreWithWait(k, blocker, RowLockModeUpdate, false, false)
			if closed || !got {
				blocker.mu.Unlock()
				t.Fatalf("seed blocker lock failed: got=%v closed=%v", got, closed)
			}
			blocker.ensureRowLocksMapLocked(4)
			blocker.incRowLockCountLocked("tmp_retry_col")
			blocker.setRowLockLocked(k, RowLockModeUpdate)
			blocker.hasRowLocks = true
			blocker.mu.Unlock()

			// When tx blocks on blocker's row lock, roll back sp0 (removing tmp_retry_col)
			// and abort blocker so tx wakes into retry-iteration ensureCollectionLocked.
			ctx := WithBeforeLockWait(context.Background(), func() error {
				if rbErr := tx.RollbackToSavepoint("sp0"); rbErr != nil {
					return rbErr
				}
				return blocker.Abort()
			})

			err = invoke(tx, ctx)
			if !errors.Is(err, ErrCollectionNotFound) {
				t.Fatalf("err=%v want ErrCollectionNotFound", err)
			}
			if got := tbl.nonRebaseHolders.Load(); got != 0 {
				t.Fatalf("leaked nonRebaseHolders=%d want 0", got)
			}
		})
	}

	runCase(t, "LockKey", func(tx *Transaction, ctx context.Context) error {
		_, err := tx.LockKey(ctx, "tmp_retry_col", []byte("k1"), RowLockModeUpdate, false, false)
		return err
	})
	runCase(t, "LockKeyForReadCommittedRefresh", func(tx *Transaction, ctx context.Context) error {
		_, _, _, _, err := tx.LockKeyForReadCommittedRefresh(ctx, "tmp_retry_col", []byte("k1"), RowLockModeUpdate, false, false)
		return err
	})
}
