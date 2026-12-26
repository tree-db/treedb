package collections

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/durabilitycut"
)

type elrAccount struct {
	Balance int64 `json:"balance"`
}

func openTxnELRTestDBAt(t testing.TB, dir, colName string, create bool) (*treedb.DB, *CollectionManager, *Collection) {
	t.Helper()
	pubDB, err := treedb.Open(treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, dir))
	if err != nil {
		t.Fatalf("open semantic db: %v", err)
	}
	closeDB := collectionMaintenanceCloseOnce(pubDB.Close)
	t.Cleanup(func() {
		if err := closeDB(); err != nil && !errors.Is(err, backenddb.ErrRecoveryRequired) {
			t.Errorf("close db: %v", err)
		}
	})
	d, err := pubDB.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("native semantic backend: %v", err)
	}
	mgr := NewCollectionManager(d)
	t.Cleanup(func() {
		if err := mgr.Close(); err != nil {
			t.Errorf("close manager: %v", err)
		}
	})
	if create {
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: colName}); err != nil {
			t.Fatalf("create collection %q: %v", colName, err)
		}
	}
	col, err := mgr.OpenCollection(colName)
	if err != nil {
		t.Fatalf("open collection %q: %v", colName, err)
	}
	return pubDB, mgr, col
}

func elrMustSeedBalance(t testing.TB, mgr *CollectionManager, colName, id string, bal int64) {
	t.Helper()
	tx, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("seed begin: %v", err)
	}
	doc := fmt.Sprintf(`{"balance":%d}`, bal)
	if _, err := tx.Insert(colName, []byte(id), []byte(doc)); err != nil {
		_ = tx.Abort()
		t.Fatalf("seed insert %s: %v", id, err)
	}
	if err := tx.Commit(context.Background()); err != nil {
		t.Fatalf("seed commit %s: %v", id, err)
	}
}

func elrDecodeBalance(t testing.TB, raw []byte) int64 {
	t.Helper()
	var a elrAccount
	if err := json.Unmarshal(raw, &a); err != nil {
		t.Fatalf("unmarshal account %q: %v", string(raw), err)
	}
	return a.Balance
}

// TestTxnELR_WriteToWriteOverlapsAndWaitsForParentSync verifies that once tx1's
// WAL frame is appended and logically installed, ELR releases tx1's row lock
// before fdatasync completes so tx2 contending on the same key immediately
// acquires the lock, reads tx1's value, appends ticket2 > ticket1, and does NOT
// return ACK until tx1's fdatasync completes.
func TestTxnELR_WriteToWriteOverlapsAndWaitsForParentSync(t *testing.T) {
	const colName = "elr_accounts"
	pubDB, mgr, _ := openTxnELRTestDBAt(t, t.TempDir(), colName, true)
	elrMustSeedBalance(t, mgr, colName, "acct-1", 100)

	ctx := context.Background()
	syncEntered := make(chan struct{})
	releaseSync := make(chan struct{})
	var pauseOnce sync.Once
	undo := durabilitycut.Install(func(e durabilitycut.Event) error {
		if e.Resource == durabilitycut.ResourceCommandWAL && e.Point == durabilitycut.BeforeDependencyFileSync {
			pauseOnce.Do(func() {
				close(syncEntered)
				<-releaseSync
			})
		}
		return nil
	})
	defer undo()

	tx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("tx1 begin: %v", err)
	}
	if ok, _, _, _, err := tx1.LockKeyForReadCommittedRefresh(ctx, colName, []byte("acct-1"), RowLockModeUpdate, false, false); err != nil || !ok {
		_ = tx1.Abort()
		t.Fatalf("tx1 lock: ok=%t err=%v", ok, err)
	}
	if _, err := tx1.Replace(colName, []byte("acct-1"), []byte(`{"balance":90}`)); err != nil {
		_ = tx1.Abort()
		t.Fatalf("tx1 put: %v", err)
	}

	tx1Done := make(chan error, 1)
	go func() {
		tx1Done <- tx1.Commit(ctx)
	}()

	select {
	case <-syncEntered:
	case err := <-tx1Done:
		close(releaseSync)
		t.Fatalf("tx1 returned before fdatasync pause: %v", err)
	case <-time.After(5 * time.Second):
		close(releaseSync)
		t.Fatalf("timed out waiting for tx1 fdatasync pause")
	}

	backend, err := pubDB.NativeSemanticBackend()
	if err != nil {
		close(releaseSync)
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	ticket1 := backend.CurrentCommandWALTicket()
	if ticket1 == 0 {
		close(releaseSync)
		t.Fatalf("expected non-zero ticket1 while tx1 is paused in fdatasync")
	}

	// tx2 contends on the SAME key while tx1 is still paused inside fdatasync.
	tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		close(releaseSync)
		t.Fatalf("tx2 begin: %v", err)
	}
	lockDone := make(chan error, 1)
	var tx2Saw int64
	go func() {
		ok, refreshedDoc, _, refreshed, err := tx2.LockKeyForReadCommittedRefresh(ctx, colName, []byte("acct-1"), RowLockModeUpdate, false, false)
		if err != nil {
			lockDone <- err
			return
		}
		if !ok {
			lockDone <- errors.New("tx2 did not acquire row lock")
			return
		}
		var doc []byte
		if refreshed {
			doc = refreshedDoc
		} else {
			doc, err = tx2.Get(colName, []byte("acct-1"))
			if err != nil {
				lockDone <- err
				return
			}
		}
		tx2Saw = elrDecodeBalance(t, doc)
		lockDone <- nil
	}()

	select {
	case err := <-lockDone:
		if err != nil {
			close(releaseSync)
			_ = tx2.Abort()
			t.Fatalf("tx2 lock failed while tx1 paused in fdatasync: %v", err)
		}
	case <-time.After(2 * time.Second):
		close(releaseSync)
		t.Fatalf("tx2 blocked on row lock while tx1 paused in fdatasync (ELR did not release row lock)")
	}
	if tx2Saw != 90 {
		close(releaseSync)
		_ = tx2.Abort()
		t.Fatalf("tx2 saw balance %d, want 90 (tx1's logically installed state)", tx2Saw)
	}

	if _, err := tx2.Replace(colName, []byte("acct-1"), []byte(`{"balance":80}`)); err != nil {
		close(releaseSync)
		_ = tx2.Abort()
		t.Fatalf("tx2 put: %v", err)
	}
	tx2Done := make(chan error, 1)
	go func() {
		tx2Done <- tx2.Commit(ctx)
	}()

	// Wait until tx2 appends its WAL frame (ticket2 > ticket1).
	deadline := time.Now().Add(2 * time.Second)
	var ticket2 uint64
	for time.Now().Before(deadline) {
		ticket2 = backend.CurrentCommandWALTicket()
		if ticket2 > ticket1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if ticket2 <= ticket1 {
		close(releaseSync)
		t.Fatalf("expected tx2 to append WAL frame ticket2 > ticket1 (%d), got %d", ticket1, ticket2)
	}

	// tx2 MUST NOT ACK while tx1's fdatasync is still paused!
	select {
	case err := <-tx2Done:
		close(releaseSync)
		t.Fatalf("DIRTY ACK: tx2 returned %v while tx1's fdatasync was still paused", err)
	case <-time.After(75 * time.Millisecond):
	}

	close(releaseSync)

	if err := <-tx1Done; err != nil {
		t.Fatalf("tx1 commit failed: %v", err)
	}
	if err := <-tx2Done; err != nil {
		t.Fatalf("tx2 commit failed: %v", err)
	}

	verifyTx, err := mgr.BeginTransaction(TransactionOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("verify begin: %v", err)
	}
	raw, err := verifyTx.Get(colName, []byte("acct-1"))
	if err != nil {
		_ = verifyTx.Abort()
		t.Fatalf("verify get: %v", err)
	}
	if err := verifyTx.Commit(ctx); err != nil {
		t.Fatalf("verify commit: %v", err)
	}
	if got := elrDecodeBalance(t, raw); got != 80 {
		t.Fatalf("final balance = %d, want 80", got)
	}
}

// TestTxnELR_ReadOnlyAndRejectedReadersBlockUntilSync verifies that read-only
// commits and rejected/aborted transactions that observe an ELR-installed write
// block outside all locks until the parent WAL ticket completes fdatasync.
func TestTxnELR_ReadOnlyAndRejectedReadersBlockUntilSync(t *testing.T) {
	cases := []struct {
		name  string
		abort bool
	}{
		{name: "read_only_commit", abort: false},
		{name: "rejected_abort", abort: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			const colName = "elr_ro"
			_, mgr, _ := openTxnELRTestDBAt(t, t.TempDir(), colName, true)
			elrMustSeedBalance(t, mgr, colName, "acct-1", 100)

			ctx := context.Background()
			syncEntered := make(chan struct{})
			releaseSync := make(chan struct{})
			var pauseOnce sync.Once
			undo := durabilitycut.Install(func(e durabilitycut.Event) error {
				if e.Resource == durabilitycut.ResourceCommandWAL && e.Point == durabilitycut.BeforeDependencyFileSync {
					pauseOnce.Do(func() {
						close(syncEntered)
						<-releaseSync
					})
				}
				return nil
			})
			defer undo()

			tx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
			if err != nil {
				t.Fatalf("tx1 begin: %v", err)
			}
			if ok, _, _, _, err := tx1.LockKeyForReadCommittedRefresh(ctx, colName, []byte("acct-1"), RowLockModeUpdate, false, false); err != nil || !ok {
				_ = tx1.Abort()
				t.Fatalf("tx1 lock: ok=%t err=%v", ok, err)
			}
			if _, err := tx1.Replace(colName, []byte("acct-1"), []byte(`{"balance":90}`)); err != nil {
				_ = tx1.Abort()
				t.Fatalf("tx1 put: %v", err)
			}
			tx1Done := make(chan error, 1)
			go func() {
				tx1Done <- tx1.Commit(ctx)
			}()

			select {
			case <-syncEntered:
			case err := <-tx1Done:
				close(releaseSync)
				t.Fatalf("tx1 returned before fdatasync pause: %v", err)
			case <-time.After(5 * time.Second):
				close(releaseSync)
				t.Fatalf("timed out waiting for tx1 fdatasync pause")
			}

			var opts TransactionOptions
			if !tc.abort {
				opts = TransactionOptions{ReadOnly: true}
			} else {
				opts = TransactionOptions{Isolation: IsolationReadCommitted}
			}
			txR, err := mgr.BeginTransaction(opts)
			if err != nil {
				close(releaseSync)
				t.Fatalf("txR begin: %v", err)
			}
			raw, err := txR.Get(colName, []byte("acct-1"))
			if err != nil {
				close(releaseSync)
				_ = txR.Abort()
				t.Fatalf("txR get: %v", err)
			}
			if got := elrDecodeBalance(t, raw); got != 90 {
				close(releaseSync)
				_ = txR.Abort()
				t.Fatalf("txR saw %d, want 90", got)
			}

			txRDone := make(chan error, 1)
			go func() {
				if tc.abort {
					txRDone <- txR.Abort()
				} else {
					txRDone <- txR.Commit(ctx)
				}
			}()

			select {
			case err := <-txRDone:
				close(releaseSync)
				t.Fatalf("DIRTY EXTERNAL READ: txR returned %v while tx1's fdatasync was still paused", err)
			case <-time.After(75 * time.Millisecond):
			}

			close(releaseSync)

			if err := <-tx1Done; err != nil {
				t.Fatalf("tx1 commit failed: %v", err)
			}
			if err := <-txRDone; err != nil {
				t.Fatalf("txR finish failed: %v", err)
			}
		})
	}
}

// TestTxnELR_SyncFailurePropagatesToDependentWriterAndReaders injects a
// non-retryable fdatasync failure on tx1 and verifies tx1, dependent writer tx2,
// read-only reader txR, and rejected reader txA all fail with the terminal sync
// error (zero false ACK).
func TestTxnELR_SyncFailurePropagatesToDependentWriterAndReaders(t *testing.T) {
	const colName = "elr_fail"
	_, mgr, _ := openTxnELRTestDBAt(t, t.TempDir(), colName, true)
	elrMustSeedBalance(t, mgr, colName, "acct-1", 100)

	ctx := context.Background()
	injected := errors.New("injected non-retryable fdatasync failure")
	syncEntered := make(chan struct{})
	releaseSync := make(chan struct{})
	var pauseOnce sync.Once
	undo := durabilitycut.Install(func(e durabilitycut.Event) error {
		if e.Resource == durabilitycut.ResourceCommandWAL && e.Point == durabilitycut.BeforeDependencyFileSync {
			pauseOnce.Do(func() {
				close(syncEntered)
				<-releaseSync
			})
			return injected
		}
		return nil
	})
	defer undo()

	tx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("tx1 begin: %v", err)
	}
	if ok, _, _, _, err := tx1.LockKeyForReadCommittedRefresh(ctx, colName, []byte("acct-1"), RowLockModeUpdate, false, false); err != nil || !ok {
		_ = tx1.Abort()
		t.Fatalf("tx1 lock: ok=%t err=%v", ok, err)
	}
	if _, err := tx1.Replace(colName, []byte("acct-1"), []byte(`{"balance":90}`)); err != nil {
		_ = tx1.Abort()
		t.Fatalf("tx1 put: %v", err)
	}
	tx1Done := make(chan error, 1)
	go func() { tx1Done <- tx1.Commit(ctx) }()

	select {
	case <-syncEntered:
	case err := <-tx1Done:
		close(releaseSync)
		t.Fatalf("tx1 exited before fdatasync pause: %v", err)
	case <-time.After(5 * time.Second):
		close(releaseSync)
		t.Fatalf("timed out waiting for tx1 fdatasync pause")
	}

	// Dependent writer tx2 acquires released row lock, writes 80, commits.
	tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		close(releaseSync)
		t.Fatalf("tx2 begin: %v", err)
	}
	if ok, _, _, _, err := tx2.LockKeyForReadCommittedRefresh(ctx, colName, []byte("acct-1"), RowLockModeUpdate, false, false); err != nil || !ok {
		close(releaseSync)
		_ = tx2.Abort()
		t.Fatalf("tx2 lock: ok=%t err=%v", ok, err)
	}
	if _, err := tx2.Replace(colName, []byte("acct-1"), []byte(`{"balance":80}`)); err != nil {
		close(releaseSync)
		_ = tx2.Abort()
		t.Fatalf("tx2 put: %v", err)
	}
	tx2Done := make(chan error, 1)
	go func() { tx2Done <- tx2.Commit(ctx) }()

	// Read-only reader txR observes tx1's state and commits.
	txR, err := mgr.BeginTransaction(TransactionOptions{ReadOnly: true})
	if err != nil {
		close(releaseSync)
		t.Fatalf("txR begin: %v", err)
	}
	if _, err := txR.Get(colName, []byte("acct-1")); err != nil {
		close(releaseSync)
		_ = txR.Abort()
		t.Fatalf("txR get: %v", err)
	}
	txRDone := make(chan error, 1)
	go func() { txRDone <- txR.Commit(ctx) }()

	// Rejected reader txA observes tx1's state and aborts.
	txA, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		close(releaseSync)
		t.Fatalf("txA begin: %v", err)
	}
	if _, err := txA.Get(colName, []byte("acct-1")); err != nil {
		close(releaseSync)
		_ = txA.Abort()
		t.Fatalf("txA get: %v", err)
	}
	txADone := make(chan error, 1)
	go func() { txADone <- txA.Abort() }()

	// Give tx2/txR/txA a moment to enter their wait barriers.
	time.Sleep(30 * time.Millisecond)

	close(releaseSync)

	for name, ch := range map[string]chan error{
		"tx1": tx1Done,
		"tx2": tx2Done,
		"txR": txRDone,
		"txA": txADone,
	} {
		err := <-ch
		if err == nil {
			t.Fatalf("%s falsely ACKed after non-retryable fdatasync failure", name)
		}
		if !errors.Is(err, injected) {
			t.Fatalf("%s err = %v, want errors.Is(_, %v)", name, err, injected)
		}
	}
}

// TestTxnELR_CrashReopenRecoveryConsistent runs contended multi-row transfers
// under ProfileCommandWALDurable, reopens from disk, and verifies exact balance
// conservation across all rows.
func TestTxnELR_CrashReopenRecoveryConsistent(t *testing.T) {
	const (
		colName    = "elr_ledger"
		numRows    = 8
		initBal    = int64(1000)
		goroutines = 8
		iters      = 20
	)
	dir := t.TempDir()
	pubDB, mgr, _ := openTxnELRTestDBAt(t, dir, colName, true)
	for i := 0; i < numRows; i++ {
		elrMustSeedBalance(t, mgr, colName, fmt.Sprintf("acct-%d", i), initBal)
	}

	ctx := context.Background()
	var wg sync.WaitGroup
	var errCount atomic.Int64
	wg.Add(goroutines)
	for g := 0; g < goroutines; g++ {
		g := g
		go func() {
			defer wg.Done()
			for it := 0; it < iters; it++ {
				a := (g + it) % numRows
				b := (a + 1) % numRows
				if a > b {
					a, b = b, a
				}
				idA := []byte(fmt.Sprintf("acct-%d", a))
				idB := []byte(fmt.Sprintf("acct-%d", b))
				tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
				if err != nil {
					errCount.Add(1)
					t.Errorf("begin: %v", err)
					return
				}
				okA, refDocA, _, refA, err := tx.LockKeyForReadCommittedRefresh(ctx, colName, idA, RowLockModeUpdate, false, false)
				if err != nil || !okA {
					_ = tx.Abort()
					errCount.Add(1)
					t.Errorf("lock A: ok=%t err=%v", okA, err)
					return
				}
				okB, refDocB, _, refB, err := tx.LockKeyForReadCommittedRefresh(ctx, colName, idB, RowLockModeUpdate, false, false)
				if err != nil || !okB {
					_ = tx.Abort()
					errCount.Add(1)
					t.Errorf("lock B: ok=%t err=%v", okB, err)
					return
				}
				var rawA, rawB []byte
				if refA {
					rawA = refDocA
				} else {
					rawA, err = tx.Get(colName, idA)
					if err != nil {
						_ = tx.Abort()
						errCount.Add(1)
						t.Errorf("get A: %v", err)
						return
					}
				}
				if refB {
					rawB = refDocB
				} else {
					rawB, err = tx.Get(colName, idB)
					if err != nil {
						_ = tx.Abort()
						errCount.Add(1)
						t.Errorf("get B: %v", err)
						return
					}
				}
				balA := elrDecodeBalance(t, rawA)
				balB := elrDecodeBalance(t, rawB)
				if _, err := tx.Replace(colName, idA, []byte(fmt.Sprintf(`{"balance":%d}`, balA-1))); err != nil {
					_ = tx.Abort()
					errCount.Add(1)
					t.Errorf("put A: %v", err)
					return
				}
				if _, err := tx.Replace(colName, idB, []byte(fmt.Sprintf(`{"balance":%d}`, balB+1))); err != nil {
					_ = tx.Abort()
					errCount.Add(1)
					t.Errorf("put B: %v", err)
					return
				}
				if err := tx.Commit(ctx); err != nil {
					errCount.Add(1)
					t.Errorf("commit: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()
	if errCount.Load() != 0 {
		t.Fatalf("unexpected transfer errors: %d", errCount.Load())
	}

	if err := mgr.Close(); err != nil {
		t.Fatalf("close mgr before reopen: %v", err)
	}
	if err := pubDB.Close(); err != nil {
		t.Fatalf("close db before reopen: %v", err)
	}

	_, reopenedMgr, _ := openTxnELRTestDBAt(t, dir, colName, false)
	tx, err := reopenedMgr.BeginTransaction(TransactionOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("reopened begin: %v", err)
	}
	var sum int64
	for i := 0; i < numRows; i++ {
		raw, err := tx.Get(colName, []byte(fmt.Sprintf("acct-%d", i)))
		if err != nil {
			_ = tx.Abort()
			t.Fatalf("reopened get acct-%d: %v", i, err)
		}
		sum += elrDecodeBalance(t, raw)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("reopened commit: %v", err)
	}
	wantSum := int64(numRows) * initBal
	if sum != wantSum {
		t.Fatalf("conservation violated after reopen: sum=%d, want=%d", sum, wantSum)
	}
}

// TestTxnELR_NonScanningSerializableReadWriteConflict verifies that
// non-scanning IsolationSerializable transactions still reject write-skew
// (G2-item) conflicts under ELR while allowing disjoint concurrent commits.
func TestTxnELR_NonScanningSerializableReadWriteConflict(t *testing.T) {
	const colName = "elr_ssi"
	_, mgr, _ := openTxnELRTestDBAt(t, t.TempDir(), colName, true)
	elrMustSeedBalance(t, mgr, colName, "x", 1)
	elrMustSeedBalance(t, mgr, colName, "y", 1)
	elrMustSeedBalance(t, mgr, colName, "d1", 10)
	elrMustSeedBalance(t, mgr, colName, "d2", 20)

	ctx := context.Background()

	// 1. Disjoint non-scanning serializable transactions must both commit.
	dtx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationSerializable})
	if err != nil {
		t.Fatalf("dtx1 begin: %v", err)
	}
	dtx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationSerializable})
	if err != nil {
		_ = dtx1.Abort()
		t.Fatalf("dtx2 begin: %v", err)
	}
	if _, err := dtx1.Get(colName, []byte("d1")); err != nil {
		t.Fatalf("dtx1 get: %v", err)
	}
	if _, err := dtx2.Get(colName, []byte("d2")); err != nil {
		t.Fatalf("dtx2 get: %v", err)
	}
	if _, err := dtx1.Replace(colName, []byte("d1"), []byte(`{"balance":11}`)); err != nil {
		t.Fatalf("dtx1 put: %v", err)
	}
	if _, err := dtx2.Replace(colName, []byte("d2"), []byte(`{"balance":21}`)); err != nil {
		t.Fatalf("dtx2 put: %v", err)
	}
	if err := dtx1.Commit(ctx); err != nil {
		t.Fatalf("dtx1 commit: %v", err)
	}
	if err := dtx2.Commit(ctx); err != nil {
		t.Fatalf("dtx2 commit: %v", err)
	}

	// 2. Write-skew pair (T1 reads y, writes x; T2 reads x, writes y): at least
	// one must fail with ErrTxnConflict.
	t1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationSerializable})
	if err != nil {
		t.Fatalf("t1 begin: %v", err)
	}
	t2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationSerializable})
	if err != nil {
		_ = t1.Abort()
		t.Fatalf("t2 begin: %v", err)
	}
	if _, err := t1.Get(colName, []byte("y")); err != nil {
		t.Fatalf("t1 get y: %v", err)
	}
	if _, err := t2.Get(colName, []byte("x")); err != nil {
		t.Fatalf("t2 get x: %v", err)
	}
	if _, err := t1.Replace(colName, []byte("x"), []byte(`{"balance":0}`)); err != nil {
		t.Fatalf("t1 put x: %v", err)
	}
	if _, err := t2.Replace(colName, []byte("y"), []byte(`{"balance":0}`)); err != nil {
		t.Fatalf("t2 put y: %v", err)
	}
	err1 := t1.Commit(ctx)
	err2 := t2.Commit(ctx)
	if err1 == nil && err2 == nil {
		t.Fatalf("expected non-scanning IsolationSerializable write-skew conflict, but both committed")
	}
	if err1 != nil && !errors.Is(err1, ErrTxnConflict) {
		t.Fatalf("t1 err = %v, want ErrTxnConflict", err1)
	}
	if err2 != nil && !errors.Is(err2, ErrTxnConflict) {
		t.Fatalf("t2 err = %v, want ErrTxnConflict", err2)
	}
}

// TestTxnELR_NetZeroWriteAfterELRReadWaitsForSync verifies Finding 1: when a
// transaction reads an ELR-installed write and then inserts+deletes a different
// previously absent key (producing a staged tombstone with no WAL frame), Commit
// still waits outside all locks for elrDepTicket before acknowledging.
func TestTxnELR_NetZeroWriteAfterELRReadWaitsForSync(t *testing.T) {
	const colName = "elr_netzero_wait"
	_, mgr, _ := openTxnELRTestDBAt(t, t.TempDir(), colName, true)
	elrMustSeedBalance(t, mgr, colName, "acct-1", 100)

	ctx := context.Background()
	syncEntered := make(chan struct{})
	releaseSync := make(chan struct{})
	var pauseOnce sync.Once
	undo := durabilitycut.Install(func(e durabilitycut.Event) error {
		if e.Resource == durabilitycut.ResourceCommandWAL && e.Point == durabilitycut.BeforeDependencyFileSync {
			pauseOnce.Do(func() {
				close(syncEntered)
				<-releaseSync
			})
		}
		return nil
	})
	defer undo()

	tx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("tx1 begin: %v", err)
	}
	if ok, _, _, _, err := tx1.LockKeyForReadCommittedRefresh(ctx, colName, []byte("acct-1"), RowLockModeUpdate, false, false); err != nil || !ok {
		_ = tx1.Abort()
		t.Fatalf("tx1 lock: ok=%t err=%v", ok, err)
	}
	if _, err := tx1.Replace(colName, []byte("acct-1"), []byte(`{"balance":90}`)); err != nil {
		_ = tx1.Abort()
		t.Fatalf("tx1 put: %v", err)
	}
	tx1Done := make(chan error, 1)
	go func() {
		tx1Done <- tx1.Commit(ctx)
	}()

	select {
	case <-syncEntered:
	case err := <-tx1Done:
		close(releaseSync)
		t.Fatalf("tx1 returned before fdatasync pause: %v", err)
	case <-time.After(5 * time.Second):
		close(releaseSync)
		t.Fatalf("timed out waiting for tx1 fdatasync pause")
	}

	tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		close(releaseSync)
		t.Fatalf("tx2 begin: %v", err)
	}
	raw, err := tx2.Get(colName, []byte("acct-1"))
	if err != nil {
		close(releaseSync)
		_ = tx2.Abort()
		t.Fatalf("tx2 get acct-1: %v", err)
	}
	if got := elrDecodeBalance(t, raw); got != 90 {
		close(releaseSync)
		_ = tx2.Abort()
		t.Fatalf("tx2 saw %d, want 90", got)
	}
	// Insert and delete a previously absent key: staged tombstone keeps tx2 on
	// the write path, but prepareNativeCommitLocked drops it (no WAL frame).
	if _, err := tx2.Insert(colName, []byte("temp-absent"), []byte(`{"balance":1}`)); err != nil {
		close(releaseSync)
		_ = tx2.Abort()
		t.Fatalf("tx2 insert temp-absent: %v", err)
	}
	deleted, err := tx2.Delete(colName, []byte("temp-absent"))
	if err != nil || !deleted {
		close(releaseSync)
		_ = tx2.Abort()
		t.Fatalf("tx2 delete temp-absent: deleted=%t err=%v", deleted, err)
	}

	tx2Done := make(chan error, 1)
	go func() {
		tx2Done <- tx2.Commit(ctx)
	}()

	select {
	case err := <-tx2Done:
		close(releaseSync)
		t.Fatalf("DIRTY ACK: net-zero tx2 returned %v while tx1's fdatasync was still paused", err)
	case <-time.After(75 * time.Millisecond):
	}

	// Verify tx2 released txnCommitMu before waiting on the dependency ticket.
	if !mgr.txnCommitMu.TryLock() {
		close(releaseSync)
		t.Fatalf("tx2 held txnCommitMu while waiting on ELR dependency ticket")
	}
	mgr.txnCommitMu.Unlock()

	close(releaseSync)

	if err := <-tx1Done; err != nil {
		t.Fatalf("tx1 commit failed: %v", err)
	}
	if err := <-tx2Done; err != nil {
		t.Fatalf("tx2 commit failed: %v", err)
	}
}

// TestTxnELR_ReadOnlyValidationConflictWaitsForNewerTicket verifies Finding 2:
// when read-only commit validation returns ErrTxnConflict due to an ELR write
// installed after the reader's snapshot, Commit waits outside all locks for the
// newer WAL ticket before returning the conflict.
func TestTxnELR_ReadOnlyValidationConflictWaitsForNewerTicket(t *testing.T) {
	const colName = "elr_ro_conflict"
	pubDB, mgr, _ := openTxnELRTestDBAt(t, t.TempDir(), colName, true)
	elrMustSeedBalance(t, mgr, colName, "acct-1", 100)

	ctx := context.Background()
	txR, err := mgr.BeginTransaction(TransactionOptions{TrackReadSet: true})
	if err != nil {
		t.Fatalf("txR begin: %v", err)
	}
	raw, err := txR.Get(colName, []byte("acct-1"))
	if err != nil {
		_ = txR.Abort()
		t.Fatalf("txR get: %v", err)
	}
	if got := elrDecodeBalance(t, raw); got != 100 {
		_ = txR.Abort()
		t.Fatalf("txR saw %d, want 100", got)
	}
	roInitialTicket := txR.elrDepTicket

	syncEntered := make(chan struct{})
	releaseSync := make(chan struct{})
	var pauseOnce sync.Once
	undo := durabilitycut.Install(func(e durabilitycut.Event) error {
		if e.Resource == durabilitycut.ResourceCommandWAL && e.Point == durabilitycut.BeforeDependencyFileSync {
			pauseOnce.Do(func() {
				close(syncEntered)
				<-releaseSync
			})
		}
		return nil
	})
	defer undo()

	tx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		_ = txR.Abort()
		t.Fatalf("tx1 begin: %v", err)
	}
	if ok, _, _, _, err := tx1.LockKeyForReadCommittedRefresh(ctx, colName, []byte("acct-1"), RowLockModeUpdate, false, false); err != nil || !ok {
		_ = tx1.Abort()
		_ = txR.Abort()
		t.Fatalf("tx1 lock: ok=%t err=%v", ok, err)
	}
	if _, err := tx1.Replace(colName, []byte("acct-1"), []byte(`{"balance":90}`)); err != nil {
		_ = tx1.Abort()
		_ = txR.Abort()
		t.Fatalf("tx1 put: %v", err)
	}
	tx1Done := make(chan error, 1)
	go func() {
		tx1Done <- tx1.Commit(ctx)
	}()

	select {
	case <-syncEntered:
	case err := <-tx1Done:
		close(releaseSync)
		_ = txR.Abort()
		t.Fatalf("tx1 returned before fdatasync pause: %v", err)
	case <-time.After(5 * time.Second):
		close(releaseSync)
		_ = txR.Abort()
		t.Fatalf("timed out waiting for tx1 fdatasync pause")
	}

	backend, err := pubDB.NativeSemanticBackend()
	if err != nil {
		close(releaseSync)
		_ = txR.Abort()
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	if cur := backend.CurrentCommandWALTicket(); cur <= roInitialTicket {
		close(releaseSync)
		_ = txR.Abort()
		t.Fatalf("expected newer WAL ticket > %d, got %d", roInitialTicket, cur)
	}

	txRDone := make(chan error, 1)
	go func() {
		txRDone <- txR.Commit(ctx)
	}()

	select {
	case err := <-txRDone:
		close(releaseSync)
		t.Fatalf("DIRTY CONFLICT: read-only txR returned %v while conflicting tx1's fdatasync was still paused", err)
	case <-time.After(75 * time.Millisecond):
	}

	close(releaseSync)

	if err := <-tx1Done; err != nil {
		t.Fatalf("tx1 commit failed: %v", err)
	}
	err = <-txRDone
	if !errors.Is(err, ErrTxnConflict) {
		t.Fatalf("txR err = %v, want ErrTxnConflict", err)
	}
}

// TestTxnELR_CommitHonorsContextCancellation verifies Finding 3: pre-canceled
// Commit and Commit canceled while waiting on an ELR WAL dependency return
// ctx.Err() promptly instead of blocking until fdatasync finishes or returning
// a validation outcome that depends on an unsynced write.
func TestTxnELR_CommitHonorsContextCancellation(t *testing.T) {
	cases := []string{
		"pre_canceled",
		"cancel_while_waiting_no_write",
		"cancel_while_waiting_ro_conflict",
		"cancel_while_waiting_write_conflict",
	}
	for _, tc := range cases {
		t.Run(tc, func(t *testing.T) {
			const colName = "elr_ctx_cancel"
			_, mgr, _ := openTxnELRTestDBAt(t, t.TempDir(), colName, true)
			elrMustSeedBalance(t, mgr, colName, "acct-1", 100)

			ctx := context.Background()
			var txPre *Transaction
			if tc == "cancel_while_waiting_ro_conflict" || tc == "cancel_while_waiting_write_conflict" {
				var err error
				txPre, err = mgr.BeginTransaction(TransactionOptions{TrackReadSet: true})
				if err != nil {
					t.Fatalf("txPre begin: %v", err)
				}
				if _, err := txPre.Get(colName, []byte("acct-1")); err != nil {
					_ = txPre.Abort()
					t.Fatalf("txPre get: %v", err)
				}
			}

			syncEntered := make(chan struct{})
			releaseSync := make(chan struct{})
			var pauseOnce sync.Once
			undo := durabilitycut.Install(func(e durabilitycut.Event) error {
				if e.Resource == durabilitycut.ResourceCommandWAL && e.Point == durabilitycut.BeforeDependencyFileSync {
					pauseOnce.Do(func() {
						close(syncEntered)
						<-releaseSync
					})
				}
				return nil
			})
			defer undo()

			tx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
			if err != nil {
				if txPre != nil {
					_ = txPre.Abort()
				}
				t.Fatalf("tx1 begin: %v", err)
			}
			if ok, _, _, _, err := tx1.LockKeyForReadCommittedRefresh(ctx, colName, []byte("acct-1"), RowLockModeUpdate, false, false); err != nil || !ok {
				_ = tx1.Abort()
				if txPre != nil {
					_ = txPre.Abort()
				}
				t.Fatalf("tx1 lock: ok=%t err=%v", ok, err)
			}
			if _, err := tx1.Replace(colName, []byte("acct-1"), []byte(`{"balance":90}`)); err != nil {
				_ = tx1.Abort()
				if txPre != nil {
					_ = txPre.Abort()
				}
				t.Fatalf("tx1 put: %v", err)
			}
			tx1Done := make(chan error, 1)
			go func() {
				tx1Done <- tx1.Commit(ctx)
			}()

			select {
			case <-syncEntered:
			case err := <-tx1Done:
				close(releaseSync)
				if txPre != nil {
					_ = txPre.Abort()
				}
				t.Fatalf("tx1 returned before fdatasync pause: %v", err)
			case <-time.After(5 * time.Second):
				close(releaseSync)
				if txPre != nil {
					_ = txPre.Abort()
				}
				t.Fatalf("timed out waiting for tx1 fdatasync pause")
			}

			var targetTx *Transaction
			if txPre != nil {
				targetTx = txPre
				if tc == "cancel_while_waiting_write_conflict" {
					if _, err := targetTx.Replace(colName, []byte("acct-1"), []byte(`{"balance":50}`)); err != nil {
						close(releaseSync)
						_ = targetTx.Abort()
						t.Fatalf("targetTx replace: %v", err)
					}
				}
			} else {
				targetTx, err = mgr.BeginTransaction(TransactionOptions{ReadOnly: true})
				if err != nil {
					close(releaseSync)
					t.Fatalf("targetTx begin: %v", err)
				}
				if _, err := targetTx.Get(colName, []byte("acct-1")); err != nil {
					close(releaseSync)
					_ = targetTx.Abort()
					t.Fatalf("targetTx get: %v", err)
				}
			}

			cctx, cancel := context.WithCancel(ctx)
			defer cancel()
			if tc == "pre_canceled" {
				cancel()
			}

			done := make(chan error, 1)
			go func() {
				done <- targetTx.Commit(cctx)
			}()

			if tc != "pre_canceled" {
				select {
				case err := <-done:
					close(releaseSync)
					t.Fatalf("targetTx returned early before cancel: %v", err)
				case <-time.After(50 * time.Millisecond):
				}
				cancel()
			}

			select {
			case err := <-done:
				if !errors.Is(err, context.Canceled) {
					close(releaseSync)
					t.Fatalf("targetTx err = %v, want context.Canceled", err)
				}
				if errors.Is(err, ErrTxnConflict) {
					close(releaseSync)
					t.Fatalf("targetTx err = %v, must not leak ErrTxnConflict when canceled", err)
				}
			case <-time.After(2 * time.Second):
				close(releaseSync)
				t.Fatalf("targetTx.Commit ignored context cancellation while waiting on ELR ticket")
			}

			close(releaseSync)
			if err := <-tx1Done; err != nil {
				t.Fatalf("tx1 commit failed: %v", err)
			}
		})
	}
}

// TestTxnELR_NetZeroNativeWriteDoesNotBumpMVCCVersions verifies Finding 4:
// inserting and then deleting a previously absent key produces no published
// mutation and must not advance txnSeq, txnKeyVer, or txnCollectionVer so a
// concurrent transaction that began before the no-op can still insert the key.
func TestTxnELR_NetZeroNativeWriteDoesNotBumpMVCCVersions(t *testing.T) {
	const colName = "elr_netzero_ver"
	_, mgr, _ := openTxnELRTestDBAt(t, t.TempDir(), colName, true)
	elrMustSeedBalance(t, mgr, colName, "existing", 100)

	ctx := context.Background()
	txBefore, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("txBefore begin: %v", err)
	}
	txNoop, err := mgr.BeginTransaction()
	if err != nil {
		_ = txBefore.Abort()
		t.Fatalf("txNoop begin: %v", err)
	}

	seqBefore := mgr.txnSeq.Load()
	if _, err := txNoop.Insert(colName, []byte("absent-temp"), []byte(`{"balance":1}`)); err != nil {
		_ = txNoop.Abort()
		_ = txBefore.Abort()
		t.Fatalf("txNoop insert: %v", err)
	}
	deleted, err := txNoop.Delete(colName, []byte("absent-temp"))
	if err != nil || !deleted {
		_ = txNoop.Abort()
		_ = txBefore.Abort()
		t.Fatalf("txNoop delete: deleted=%t err=%v", deleted, err)
	}
	if err := txNoop.Commit(ctx); err != nil {
		_ = txBefore.Abort()
		t.Fatalf("txNoop commit: %v", err)
	}

	if got := mgr.txnSeq.Load(); got != seqBefore {
		_ = txBefore.Abort()
		t.Fatalf("net-zero native commit bumped txnSeq from %d to %d", seqBefore, got)
	}
	mgr.txnCommitMu.Lock()
	hasKeyVer := w6c4TxnKeyVerHas(mgr, txnKeyID{collection: colName, docID: "absent-temp"})
	colVer := w6c4TxnCollectionVer(mgr, colName)
	mgr.txnCommitMu.Unlock()
	if hasKeyVer {
		_ = txBefore.Abort()
		t.Fatalf("net-zero native commit recorded txnKeyVer entry for absent-temp")
	}
	if colVer != 0 {
		_ = txBefore.Abort()
		t.Fatalf("net-zero native commit recorded txnCollectionVer[%q] = %d, want 0", colName, colVer)
	}

	if _, err := txBefore.Insert(colName, []byte("absent-temp"), []byte(`{"balance":2}`)); err != nil {
		_ = txBefore.Abort()
		t.Fatalf("txBefore insert absent-temp: %v", err)
	}
	if err := txBefore.Commit(ctx); err != nil {
		t.Fatalf("txBefore commit failed after net-zero no-op: %v", err)
	}

	verifyTx, err := mgr.BeginTransaction(TransactionOptions{ReadOnly: true})
	if err != nil {
		t.Fatalf("verify begin: %v", err)
	}
	raw, err := verifyTx.Get(colName, []byte("absent-temp"))
	if err != nil {
		_ = verifyTx.Abort()
		t.Fatalf("verify get: %v", err)
	}
	if err := verifyTx.Commit(ctx); err != nil {
		t.Fatalf("verify commit: %v", err)
	}
	if got := elrDecodeBalance(t, raw); got != 2 {
		t.Fatalf("absent-temp balance = %d, want 2", got)
	}
}

// TestTxnELR_PreservesAmbiguousAndAcceptedCommitErrorsOnCancel verifies that
// when a mutating Transaction.Commit has a nonzero ELR dependency ticket and
// the wait context is canceled while the ticket is still stalled,
// ErrCommitAmbiguous and CommitPublicationAccepted errors are preserved instead
// of masked by context.Canceled, and repeated canceled waits do not leak
// goroutines.
func TestTxnELR_PreservesAmbiguousAndAcceptedCommitErrorsOnCancel(t *testing.T) {
	const colName = "elr_ambiguous_cancel"
	pubDB, mgr, _ := openTxnELRTestDBAt(t, t.TempDir(), colName, true)
	elrMustSeedBalance(t, mgr, colName, "acct-1", 100)
	elrMustSeedBalance(t, mgr, colName, "acct-2", 200)

	ctx := context.Background()
	syncEntered := make(chan struct{})
	releaseSync := make(chan struct{})
	var pauseOnce sync.Once
	undo := durabilitycut.Install(func(e durabilitycut.Event) error {
		if e.Resource == durabilitycut.ResourceCommandWAL && e.Point == durabilitycut.BeforeDependencyFileSync {
			pauseOnce.Do(func() {
				close(syncEntered)
				<-releaseSync
			})
		}
		return nil
	})
	defer undo()

	tx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("tx1 begin: %v", err)
	}
	if ok, _, _, _, err := tx1.LockKeyForReadCommittedRefresh(ctx, colName, []byte("acct-1"), RowLockModeUpdate, false, false); err != nil || !ok {
		_ = tx1.Abort()
		t.Fatalf("tx1 lock: ok=%t err=%v", ok, err)
	}
	if _, err := tx1.Replace(colName, []byte("acct-1"), []byte(`{"balance":90}`)); err != nil {
		_ = tx1.Abort()
		t.Fatalf("tx1 put: %v", err)
	}
	tx1Done := make(chan error, 1)
	go func() {
		tx1Done <- tx1.Commit(ctx)
	}()

	select {
	case <-syncEntered:
	case err := <-tx1Done:
		close(releaseSync)
		t.Fatalf("tx1 exited before fdatasync pause: %v", err)
	case <-time.After(5 * time.Second):
		close(releaseSync)
		t.Fatalf("timed out waiting for tx1 fdatasync pause")
	}

	backend, err := pubDB.NativeSemanticBackend()
	if err != nil {
		close(releaseSync)
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	depTicket := backend.CurrentCommandWALTicket()
	if depTicket == 0 {
		close(releaseSync)
		t.Fatalf("expected nonzero depTicket while tx1 is paused in fdatasync")
	}

	cause := errors.New("post-publication failure")
	ambiguousErr := fmt.Errorf("wal publish: %w: %w", ErrCommitAmbiguous, cause)
	acceptedErr := &txnCommittedCleanupError{err: cause}
	cases := []struct {
		name         string
		commitErr    error
		wantOrig     bool
		wantAmbig    bool
		wantAccepted bool
	}{
		{name: "err_commit_ambiguous", commitErr: ambiguousErr, wantOrig: true, wantAmbig: true},
		{name: "commit_publication_accepted", commitErr: acceptedErr, wantOrig: true, wantAccepted: true},
		{name: "err_txn_conflict", commitErr: ErrTxnConflict, wantOrig: false},
	}

	baseGoroutines := runtime.NumGoroutine()
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseSync) }) }
	t.Cleanup(release)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
			if err != nil {
				t.Fatalf("tx2 begin: %v", err)
			}
			if tx2.elrDepTicket < depTicket {
				_ = tx2.closeWithoutELRWait()
				t.Fatalf("tx2.elrDepTicket = %d, want >= %d", tx2.elrDepTicket, depTicket)
			}
			if _, err := tx2.Replace(colName, []byte("acct-2"), []byte(`{"balance":210}`)); err != nil {
				_ = tx2.closeWithoutELRWait()
				t.Fatalf("tx2 replace: %v", err)
			}
			tx2.setTestCommitWriteErr(tc.commitErr)
			waitEntered := make(chan struct{})
			tx2.setTestBeforeELRWait(func() {
				close(waitEntered)
			})

			cctx, cancel := context.WithCancel(ctx)
			defer cancel()

			commitDone := make(chan error, 1)
			go func() {
				commitDone <- tx2.Commit(cctx)
			}()

			select {
			case <-waitEntered:
			case got := <-commitDone:
				t.Fatalf("tx2.Commit returned before entering ELR dependency wait: %v", got)
			case <-time.After(2 * time.Second):
				t.Fatalf("timed out waiting for tx2.Commit to enter ELR dependency wait")
			}
			select {
			case got := <-commitDone:
				t.Fatalf("tx2.Commit returned before cancel: %v", got)
			case <-time.After(2 * time.Millisecond):
			}
			cancel()

			var got error
			select {
			case got = <-commitDone:
			case <-time.After(2 * time.Second):
				t.Fatalf("tx2.Commit did not unblock on cancel")
			}

			if tc.wantOrig {
				if !errors.Is(got, cause) {
					t.Fatalf("tx2.Commit = %v, want errors.Is(_, %v)", got, cause)
				}
				if tc.wantAmbig && !errors.Is(got, ErrCommitAmbiguous) {
					t.Fatalf("tx2.Commit = %v, want ErrCommitAmbiguous", got)
				}
				if tc.wantAccepted && !backenddb.CommitPublicationAccepted(got) {
					t.Fatalf("tx2.Commit = %v, want CommitPublicationAccepted == true", got)
				}
				if errors.Is(got, context.Canceled) {
					t.Fatalf("tx2.Commit = %v, must preserve original commit error instead of context.Canceled", got)
				}
			} else {
				if !errors.Is(got, context.Canceled) || errors.Is(got, tc.commitErr) {
					t.Fatalf("tx2.Commit = %v, want context.Canceled without %v", got, tc.commitErr)
				}
			}
		})
	}

	deadline := time.Now().Add(time.Second)
	for runtime.NumGoroutine() > baseGoroutines+4 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := runtime.NumGoroutine(); got > baseGoroutines+4 {
		release()
		t.Fatalf("goroutine leak after canceled ELR waits: before=%d after=%d", baseGoroutines, got)
	}

	release()
	if err := <-tx1Done; err != nil {
		t.Fatalf("tx1 commit failed: %v", err)
	}
}

func BenchmarkTxnELR_ContendedHotKeyDurable(b *testing.B) {
	const colName = "elr_bench"
	_, mgr, _ := openTxnELRTestDBAt(b, b.TempDir(), colName, true)
	elrMustSeedBalance(b, mgr, colName, "hot", 0)

	ctx := context.Background()
	var conflicts, errs atomic.Int64
	b.SetParallelism(8)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
			if err != nil {
				errs.Add(1)
				continue
			}
			ok, refDoc, _, ref, err := tx.LockKeyForReadCommittedRefresh(ctx, colName, []byte("hot"), RowLockModeUpdate, false, false)
			if err != nil || !ok {
				_ = tx.Abort()
				if errors.Is(err, ErrTxnConflict) {
					conflicts.Add(1)
				} else {
					errs.Add(1)
				}
				continue
			}
			var raw []byte
			if ref {
				raw = refDoc
			} else {
				raw, err = tx.Get(colName, []byte("hot"))
				if err != nil {
					_ = tx.Abort()
					errs.Add(1)
					continue
				}
			}
			bal := elrDecodeBalance(b, raw)
			if _, err := tx.Replace(colName, []byte("hot"), []byte(fmt.Sprintf(`{"balance":%d}`, bal+1))); err != nil {
				_ = tx.Abort()
				errs.Add(1)
				continue
			}
			if err := tx.Commit(ctx); err != nil {
				if errors.Is(err, ErrTxnConflict) {
					conflicts.Add(1)
				} else {
					errs.Add(1)
				}
			}
		}
	})
	b.StopTimer()
	secs := b.Elapsed().Seconds()
	if secs > 0 {
		b.ReportMetric(float64(b.N)/secs, "tps")
	}
	b.ReportMetric(float64(conflicts.Load()), "conflicts")
	b.ReportMetric(float64(errs.Load()), "errors")
}
