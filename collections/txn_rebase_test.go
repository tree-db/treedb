package collections

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "treedb.dev"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/durabilitycut"
)

type rebaseAccountDoc struct {
	Balance int64 `json:"balance"`
}

func rebaseAddDelta(delta int64, minBalance int64, errConstraint error) TxnReadCommittedRebaseFunc {
	return func(liveDoc []byte) ([]byte, bool, error) {
		var acct rebaseAccountDoc
		if err := json.Unmarshal(liveDoc, &acct); err != nil {
			return nil, false, err
		}
		next := acct.Balance + delta
		if next < minBalance {
			return nil, false, errConstraint
		}
		if next == acct.Balance {
			return nil, false, nil
		}
		acct.Balance = next
		encoded, err := json.Marshal(acct)
		if err != nil {
			return nil, false, err
		}
		return encoded, true, nil
	}
}

func decodeRebaseBalance(t testing.TB, raw []byte) int64 {
	t.Helper()
	var acct rebaseAccountDoc
	if err := json.Unmarshal(raw, &acct); err != nil {
		t.Fatalf("unmarshal account %q: %v", string(raw), err)
	}
	return acct.Balance
}

func mustGetRebaseBalance(t testing.TB, col *Collection, id string) int64 {
	t.Helper()
	raw, err := col.Get([]byte(id))
	if err != nil {
		t.Fatalf("get %q: %v", id, err)
	}
	return decodeRebaseBalance(t, raw)
}

func openLegacyRebaseTestManager(t testing.TB, colName string) (*CollectionManager, *Collection) {
	t.Helper()
	db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open legacy db: %v", err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("close legacy db: %v", err)
		}
	})
	mgr := NewCollectionManager(db)
	t.Cleanup(func() {
		if err := mgr.Close(); err != nil {
			t.Errorf("close legacy manager: %v", err)
		}
	})
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: colName}); err != nil {
		t.Fatalf("create collection %q: %v", colName, err)
	}
	col, err := mgr.OpenCollection(colName)
	if err != nil {
		t.Fatalf("open collection %q: %v", colName, err)
	}
	return mgr, col
}

func TestTxnStageReadCommittedRebaseConcurrentHotKey(t *testing.T) {
	const (
		goroutines    = 32
		itersPerG     = 2
		transfersPerT = 128
		delta         = int64(10)
		initialBal    = int64(1000)
	)
	for _, tc := range []struct {
		name         string
		trackReadSet bool
	}{
		{name: "track_read_set_false", trackReadSet: false},
		{name: "track_read_set_true", trackReadSet: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			_, mgr, accountsCol := openTxnELRTestDBAt(t, t.TempDir(), "accounts", true)
			if _, err := mgr.CreateCollection(&CollectionMeta{Name: "transfers"}); err != nil {
				t.Fatalf("create transfers: %v", err)
			}
			transfersCol, err := mgr.OpenCollection("transfers")
			if err != nil {
				t.Fatalf("open transfers: %v", err)
			}
			elrMustSeedBalance(t, mgr, "accounts", "1", initialBal)

			errConstraint := errors.New("balance below minimum")
			var startBarrier sync.WaitGroup
			startBarrier.Add(goroutines)
			releaseStart := make(chan struct{})
			var conflictCount atomic.Int64
			var otherErrCount atomic.Int64
			errCh := make(chan error, goroutines*itersPerG)

			var wg sync.WaitGroup
			wg.Add(goroutines)
			for g := 0; g < goroutines; g++ {
				go func(gid int) {
					defer wg.Done()
					startBarrier.Done()
					<-releaseStart
					for iter := 0; iter < itersPerG; iter++ {
						tx, err := mgr.BeginTransaction(TransactionOptions{
							Isolation:    IsolationReadCommitted,
							TrackReadSet: tc.trackReadSet,
						})
						if err != nil {
							otherErrCount.Add(1)
							errCh <- fmt.Errorf("g%d iter%d begin: %w", gid, iter, err)
							return
						}
						if tc.trackReadSet {
							if _, err := tx.Get("accounts", []byte("1")); err != nil {
								_ = tx.Abort()
								otherErrCount.Add(1)
								errCh <- fmt.Errorf("g%d iter%d get: %w", gid, iter, err)
								return
							}
						}
						matched, changed, err := tx.StageReadCommittedRebase("accounts", []byte("1"), rebaseAddDelta(delta, 0, errConstraint))
						if err != nil || !matched || !changed {
							_ = tx.Abort()
							otherErrCount.Add(1)
							errCh <- fmt.Errorf("g%d iter%d stage: matched=%v changed=%v err=%v", gid, iter, matched, changed, err)
							return
						}
						for k := 0; k < transfersPerT; k++ {
							tid := fmt.Sprintf("t-%02d-%02d-%04d", gid, iter, k)
							if _, err := tx.Insert("transfers", []byte(tid), []byte(`{"amount":10}`)); err != nil {
								_ = tx.Abort()
								otherErrCount.Add(1)
								errCh <- fmt.Errorf("g%d iter%d insert %s: %w", gid, iter, tid, err)
								return
							}
						}
						if err := tx.Commit(ctx); err != nil {
							if errors.Is(err, ErrTxnConflict) {
								conflictCount.Add(1)
							} else {
								otherErrCount.Add(1)
							}
							errCh <- fmt.Errorf("g%d iter%d commit: %w", gid, iter, err)
							return
						}
					}
				}(g)
			}
			startBarrier.Wait()
			close(releaseStart)
			wg.Wait()
			close(errCh)

			for err := range errCh {
				t.Errorf("worker error: %v", err)
			}
			if got := conflictCount.Load(); got != 0 {
				t.Fatalf("expected 0 ErrTxnConflict, got %d", got)
			}
			if got := otherErrCount.Load(); got != 0 {
				t.Fatalf("expected 0 other errors, got %d", got)
			}

			wantBal := initialBal + int64(goroutines*itersPerG)*delta
			if gotBal := mustGetRebaseBalance(t, accountsCol, "1"); gotBal != wantBal {
				t.Fatalf("final balance = %d, want %d", gotBal, wantBal)
			}

			var transferCount int
			if _, err := transfersCol.ScanDocumentsFunc(goroutines*itersPerG*transfersPerT+16, func(DocumentRecord) (bool, error) {
				transferCount++
				return true, nil
			}); err != nil {
				t.Fatalf("scan transfers: %v", err)
			}
			wantTransfers := goroutines * itersPerG * transfersPerT
			if transferCount != wantTransfers {
				t.Fatalf("persisted transfers = %d, want %d", transferCount, wantTransfers)
			}

			stats := mgr.ReadCommittedRebaseStats()
			if stats.Staged != uint64(goroutines*itersPerG) {
				t.Fatalf("stats.Staged = %d, want %d", stats.Staged, goroutines*itersPerG)
			}
			if stats.RebasedAtCommit == 0 {
				t.Fatalf("expected RebasedAtCommit > 0, got %+v", stats)
			}
			if stats.RebaseRejected != 0 {
				t.Fatalf("expected RebaseRejected == 0, got %+v", stats)
			}
		})
	}
}

func TestTxnStageReadCommittedRebaseSavepointAndDelete(t *testing.T) {
	errInsufficient := errors.New("insufficient funds")
	errCheck := errors.New("check constraint violated")

	t.Run("unsupported_isolation_and_guards", func(t *testing.T) {
		_, mgr, _ := openTxnELRTestDBAt(t, t.TempDir(), "accounts", true)
		elrMustSeedBalance(t, mgr, "accounts", "1", 100)

		var nilTx *Transaction
		if _, _, err := nilTx.StageReadCommittedRebase("accounts", []byte("1"), rebaseAddDelta(1, 0, errCheck)); !errors.Is(err, ErrTxnClosed) {
			t.Fatalf("nil tx err = %v, want ErrTxnClosed", err)
		}

		for _, iso := range []IsolationLevel{IsolationRepeatableRead, IsolationSerializable} {
			tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: iso})
			if err != nil {
				t.Fatalf("begin iso=%v: %v", iso, err)
			}
			matched, changed, err := tx.StageReadCommittedRebase("accounts", []byte("1"), rebaseAddDelta(10, 0, errCheck))
			if !errors.Is(err, ErrTxnRebaseUnsupported) || matched || changed {
				_ = tx.Abort()
				t.Fatalf("iso=%v: matched=%v changed=%v err=%v, want (false,false,ErrTxnRebaseUnsupported)", iso, matched, changed, err)
			}
			_ = tx.Abort()
		}

		roTx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted, ReadOnly: true})
		if err != nil {
			t.Fatalf("begin ro: %v", err)
		}
		if _, _, err := roTx.StageReadCommittedRebase("accounts", []byte("1"), rebaseAddDelta(1, 0, errCheck)); !errors.Is(err, ErrTxnReadOnly) {
			_ = roTx.Abort()
			t.Fatalf("read-only err = %v, want ErrTxnReadOnly", err)
		}
		_ = roTx.Abort()

		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin rc: %v", err)
		}
		if _, _, err := tx.StageReadCommittedRebase("accounts", nil, rebaseAddDelta(1, 0, errCheck)); err == nil {
			_ = tx.Abort()
			t.Fatalf("expected error for empty id")
		}
		if _, _, err := tx.StageReadCommittedRebase("accounts", []byte("1"), nil); err == nil {
			_ = tx.Abort()
			t.Fatalf("expected error for nil rebase callback")
		}
		matched, changed, err := tx.StageReadCommittedRebase("accounts", []byte("missing"), rebaseAddDelta(1, 0, errCheck))
		if err != nil || matched || changed {
			_ = tx.Abort()
			t.Fatalf("missing row: matched=%v changed=%v err=%v, want (false,false,nil)", matched, changed, err)
		}
		// Statement-time validation error must leave zero state mutation.
		matched, changed, err = tx.StageReadCommittedRebase("accounts", []byte("1"), rebaseAddDelta(-200, 0, errInsufficient))
		if !errors.Is(err, errInsufficient) || !matched || changed {
			_ = tx.Abort()
			t.Fatalf("stmt err: matched=%v changed=%v err=%v, want (true,false,errInsufficient)", matched, changed, err)
		}
		if err := tx.Commit(context.Background()); err != nil {
			t.Fatalf("commit after stmt err: %v", err)
		}
		if _, _, err := tx.StageReadCommittedRebase("accounts", []byte("1"), rebaseAddDelta(1, 0, errCheck)); !errors.Is(err, ErrTxnClosed) {
			t.Fatalf("closed tx err = %v, want ErrTxnClosed", err)
		}
	})

	t.Run("noop_rebase_revalidates_constraint_at_commit", func(t *testing.T) {
		ctx := context.Background()
		_, mgr, col := openTxnELRTestDBAt(t, t.TempDir(), "accounts", true)
		elrMustSeedBalance(t, mgr, "accounts", "1", 50)

		tx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		matched, changed, err := tx1.StageReadCommittedRebase("accounts", []byte("1"), rebaseAddDelta(0, 20, errCheck))
		if err != nil || !matched || changed {
			_ = tx1.Abort()
			t.Fatalf("stage noop: matched=%v changed=%v err=%v", matched, changed, err)
		}

		// Intervening tx drops balance below 20.
		tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			_ = tx1.Abort()
			t.Fatal(err)
		}
		if _, err := tx2.Replace("accounts", []byte("1"), []byte(`{"balance":10}`)); err != nil {
			_ = tx1.Abort()
			_ = tx2.Abort()
			t.Fatal(err)
		}
		if err := tx2.Commit(ctx); err != nil {
			_ = tx1.Abort()
			t.Fatal(err)
		}

		if err := tx1.Commit(ctx); !errors.Is(err, errCheck) {
			t.Fatalf("expected errCheck on noop rebase revalidation, got %v", err)
		}
		if got := mustGetRebaseBalance(t, col, "1"); got != 10 {
			t.Fatalf("balance = %d, want 10", got)
		}
	})

	t.Run("chained_composition_and_non_rebase_overwrite", func(t *testing.T) {
		ctx := context.Background()
		_, mgr, col := openTxnELRTestDBAt(t, t.TempDir(), "accounts", true)
		elrMustSeedBalance(t, mgr, "accounts", "1", 100)
		elrMustSeedBalance(t, mgr, "accounts", "2", 100)

		// Chained +10 then +25 onto concurrent +50 => 185.
		tx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := tx1.StageReadCommittedRebase("accounts", []byte("1"), rebaseAddDelta(10, 0, errCheck)); err != nil {
			t.Fatal(err)
		}
		raw, err := tx1.Get("accounts", []byte("1"))
		if err != nil {
			t.Fatal(err)
		}
		if got := decodeRebaseBalance(t, raw); got != 110 {
			t.Fatalf("RYOW after first rebase = %d, want 110", got)
		}
		if _, _, err := tx1.StageReadCommittedRebase("accounts", []byte("1"), rebaseAddDelta(25, 0, errCheck)); err != nil {
			t.Fatal(err)
		}
		raw, err = tx1.Get("accounts", []byte("1"))
		if err != nil {
			t.Fatal(err)
		}
		if got := decodeRebaseBalance(t, raw); got != 135 {
			t.Fatalf("RYOW after second rebase = %d, want 135", got)
		}

		// Non-rebase Replace on key "2" after StageReadCommittedRebase must clear st.rebases["2"].
		if _, _, err := tx1.StageReadCommittedRebase("accounts", []byte("2"), rebaseAddDelta(10, 0, errCheck)); err != nil {
			t.Fatal(err)
		}
		if ok, err := tx1.Replace("accounts", []byte("2"), []byte(`{"balance":999}`)); err != nil || !ok {
			t.Fatalf("replace key 2: ok=%v err=%v", ok, err)
		}

		// Intervening commit modifies "1" (+50) and "2" (+1).
		tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx2.Replace("accounts", []byte("1"), []byte(`{"balance":150}`)); err != nil {
			t.Fatal(err)
		}
		if _, err := tx2.Replace("accounts", []byte("2"), []byte(`{"balance":101}`)); err != nil {
			t.Fatal(err)
		}
		if err := tx2.Commit(ctx); err != nil {
			t.Fatal(err)
		}

		// tx1 must fail with ErrTxnConflict because key "2" reverted to non-rebase.
		if err := tx1.Commit(ctx); !errors.Is(err, ErrTxnConflict) {
			t.Fatalf("expected ErrTxnConflict after non-rebase Replace cleared rebase, got %v", err)
		}

		// Retry with only chained rebase on "1": +10 then +25 onto 150 => 185.
		tx3, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := tx3.StageReadCommittedRebase("accounts", []byte("1"), rebaseAddDelta(10, 0, errCheck)); err != nil {
			t.Fatal(err)
		}
		if _, _, err := tx3.StageReadCommittedRebase("accounts", []byte("1"), rebaseAddDelta(25, 0, errCheck)); err != nil {
			t.Fatal(err)
		}
		tx4, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx4.Replace("accounts", []byte("1"), []byte(`{"balance":200}`)); err != nil {
			t.Fatal(err)
		}
		if err := tx4.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		if err := tx3.Commit(ctx); err != nil {
			t.Fatalf("chained rebase commit failed: %v", err)
		}
		if got := mustGetRebaseBalance(t, col, "1"); got != 235 {
			t.Fatalf("final balance = %d, want 235", got)
		}
	})

	t.Run("savepoint_rollback_restores_rebases", func(t *testing.T) {
		ctx := context.Background()
		_, mgr, col := openTxnELRTestDBAt(t, t.TempDir(), "accounts", true)
		elrMustSeedBalance(t, mgr, "accounts", "1", 100)

		tx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		// Savepoint sp0 before any write/rebase on accounts.
		if err := tx1.Savepoint("sp0"); err != nil {
			t.Fatal(err)
		}
		if _, _, err := tx1.StageReadCommittedRebase("accounts", []byte("1"), rebaseAddDelta(500, 0, errCheck)); err != nil {
			t.Fatal(err)
		}
		if err := tx1.RollbackToSavepoint("sp0"); err != nil {
			t.Fatal(err)
		}
		// After rolling back to sp0, rebase on "1" should be completely gone.
		if _, _, err := tx1.StageReadCommittedRebase("accounts", []byte("1"), rebaseAddDelta(10, 0, errCheck)); err != nil {
			t.Fatal(err)
		}
		if err := tx1.Savepoint("sp1"); err != nil {
			t.Fatal(err)
		}
		// Second rebase after sp1, then rollback to sp1.
		if _, _, err := tx1.StageReadCommittedRebase("accounts", []byte("1"), rebaseAddDelta(777, 0, errCheck)); err != nil {
			t.Fatal(err)
		}
		if err := tx1.RollbackToSavepoint("sp1"); err != nil {
			t.Fatal(err)
		}
		// Also test non-rebase overwrite after sp1 rolled back.
		if _, err := tx1.Replace("accounts", []byte("1"), []byte(`{"balance":9999}`)); err != nil {
			t.Fatal(err)
		}
		if err := tx1.RollbackToSavepoint("sp1"); err != nil {
			t.Fatal(err)
		}

		// Intervening write +40 => 140.
		tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx2.Replace("accounts", []byte("1"), []byte(`{"balance":140}`)); err != nil {
			t.Fatal(err)
		}
		if err := tx2.Commit(ctx); err != nil {
			t.Fatal(err)
		}

		// tx1 must still rebase (+10 only!) onto 140 => 150.
		if err := tx1.Commit(ctx); err != nil {
			t.Fatalf("commit after savepoint rollback failed: %v", err)
		}
		if got := mustGetRebaseBalance(t, col, "1"); got != 150 {
			t.Fatalf("balance = %d, want 150", got)
		}
	})

	t.Run("concurrent_delete_returns_conflict", func(t *testing.T) {
		ctx := context.Background()
		_, mgr, _ := openTxnELRTestDBAt(t, t.TempDir(), "accounts", true)
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: "transfers"}); err != nil {
			t.Fatal(err)
		}
		transfersCol, err := mgr.OpenCollection("transfers")
		if err != nil {
			t.Fatal(err)
		}
		elrMustSeedBalance(t, mgr, "accounts", "1", 100)

		tx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := tx1.StageReadCommittedRebase("accounts", []byte("1"), rebaseAddDelta(10, 0, errCheck)); err != nil {
			t.Fatal(err)
		}
		if _, err := tx1.Insert("transfers", []byte("t1"), []byte(`{"amount":10}`)); err != nil {
			t.Fatal(err)
		}

		tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		if ok, err := tx2.Delete("accounts", []byte("1")); err != nil || !ok {
			t.Fatalf("delete: ok=%v err=%v", ok, err)
		}
		if err := tx2.Commit(ctx); err != nil {
			t.Fatal(err)
		}

		if err := tx1.Commit(ctx); !errors.Is(err, ErrTxnConflict) {
			t.Fatalf("expected ErrTxnConflict on concurrent DELETE, got %v", err)
		}
		if doc, err := transfersCol.Get([]byte("t1")); err != nil || doc != nil {
			t.Fatalf("expected zero partial transfer t1, got doc=%q err=%v", doc, err)
		}
		if stats := mgr.ReadCommittedRebaseStats(); stats.RebaseRejected != 1 {
			t.Fatalf("RebaseRejected = %d, want 1", stats.RebaseRejected)
		}
	})

	t.Run("constraint_error_aborts_and_awaits_elr_ticket", func(t *testing.T) {
		ctx := context.Background()
		_, mgr, col := openTxnELRTestDBAt(t, t.TempDir(), "accounts", true)
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: "transfers"}); err != nil {
			t.Fatal(err)
		}
		transfersCol, err := mgr.OpenCollection("transfers")
		if err != nil {
			t.Fatal(err)
		}
		elrMustSeedBalance(t, mgr, "accounts", "1", 100)

		tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := tx2.StageReadCommittedRebase("accounts", []byte("1"), rebaseAddDelta(-80, 0, errInsufficient)); err != nil {
			_ = tx2.Abort()
			t.Fatal(err)
		}
		if _, err := tx2.Insert("transfers", []byte("t-abort"), []byte(`{"amount":80}`)); err != nil {
			_ = tx2.Abort()
			t.Fatal(err)
		}

		// Pause tx1's fdatasync via durabilitycut hook so tx1 installs logically
		// via ELR and holds an un-synced WAL ticket.
		syncEntered := make(chan struct{})
		releaseSync := make(chan struct{})
		var enteredOnce sync.Once
		undo := durabilitycut.Install(func(e durabilitycut.Event) error {
			if e.Resource == durabilitycut.ResourceCommandWAL && e.Point == durabilitycut.BeforeDependencyFileSync {
				enteredOnce.Do(func() {
					close(syncEntered)
					<-releaseSync
				})
			}
			return nil
		})
		t.Cleanup(undo)

		var releaseOnce sync.Once
		release := func() { releaseOnce.Do(func() { close(releaseSync) }) }
		t.Cleanup(release)

		tx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			_ = tx2.Abort()
			t.Fatal(err)
		}
		if _, err := tx1.Replace("accounts", []byte("1"), []byte(`{"balance":50}`)); err != nil {
			_ = tx1.Abort()
			_ = tx2.Abort()
			t.Fatal(err)
		}
		tx1Done := make(chan error, 1)
		go func() { tx1Done <- tx1.Commit(ctx) }()

		select {
		case <-syncEntered:
		case err := <-tx1Done:
			release()
			_ = tx2.Abort()
			t.Fatalf("tx1 exited before fdatasync pause: %v", err)
		case <-time.After(5 * time.Second):
			release()
			_ = tx2.Abort()
			t.Fatalf("timed out waiting for tx1 fdatasync pause")
		}

		elrWaitEntered := make(chan struct{})
		tx2.testBeforeELRWait = func() { close(elrWaitEntered) }

		tx2Done := make(chan error, 1)
		go func() { tx2Done <- tx2.Commit(ctx) }()

		select {
		case <-elrWaitEntered:
		case got := <-tx2Done:
			release()
			t.Fatalf("tx2 returned before waiting on predecessor elrDepTicket: %v", got)
		case <-time.After(5 * time.Second):
			release()
			t.Fatalf("timed out waiting for tx2 to enter elrDepTicket wait")
		}

		// tx2 MUST remain blocked until tx1's fdatasync completes.
		select {
		case got := <-tx2Done:
			release()
			t.Fatalf("tx2 returned rejection before tx1 fdatasync finished: %v", got)
		case <-time.After(20 * time.Millisecond):
		}

		release()
		if err := <-tx1Done; err != nil {
			t.Fatalf("tx1 commit failed: %v", err)
		}
		select {
		case got := <-tx2Done:
			if !errors.Is(got, errInsufficient) {
				t.Fatalf("tx2 commit = %v, want errInsufficient", got)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("tx2 did not unblock after tx1 fdatasync finished")
		}

		if got := mustGetRebaseBalance(t, col, "1"); got != 50 {
			t.Fatalf("balance = %d, want 50", got)
		}
		if doc, err := transfersCol.Get([]byte("t-abort")); err != nil || doc != nil {
			t.Fatalf("expected zero partial transfer t-abort, got doc=%q err=%v", doc, err)
		}
		if stats := mgr.ReadCommittedRebaseStats(); stats.RebaseRejected != 1 {
			t.Fatalf("RebaseRejected = %d, want 1", stats.RebaseRejected)
		}
	})

	t.Run("mutual_exclusion_with_row_lock_and_ctx_cancel", func(t *testing.T) {
		ctx := context.Background()
		_, mgr, col := openTxnELRTestDBAt(t, t.TempDir(), "accounts", true)
		elrMustSeedBalance(t, mgr, "accounts", "1", 100)
		elrMustSeedBalance(t, mgr, "accounts", "2", 100)

		holder, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		ok, err := holder.LockKey(ctx, "accounts", []byte("2"), RowLockModeUpdate, false, false)
		if err != nil || !ok {
			_ = holder.Abort()
			t.Fatalf("holder lock: ok=%v err=%v", ok, err)
		}

		// Cancel while waiting on "2" after already acquiring "1"; lock on "1" must be rolled back.
		txCancel, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			_ = holder.Abort()
			t.Fatal(err)
		}
		if _, _, err := txCancel.StageReadCommittedRebase("accounts", []byte("1"), rebaseAddDelta(5, 0, errCheck)); err != nil {
			_ = holder.Abort()
			_ = txCancel.Abort()
			t.Fatal(err)
		}
		if _, _, err := txCancel.StageReadCommittedRebase("accounts", []byte("2"), rebaseAddDelta(5, 0, errCheck)); err != nil {
			_ = holder.Abort()
			_ = txCancel.Abort()
			t.Fatal(err)
		}
		cctx, cancel := context.WithTimeout(ctx, 40*time.Millisecond)
		defer cancel()
		if err := txCancel.Commit(cctx); !errors.Is(err, context.DeadlineExceeded) {
			_ = holder.Abort()
			t.Fatalf("expected DeadlineExceeded waiting on FOR UPDATE holder, got %v", err)
		}

		// Key "1" must now be unlocked immediately.
		probe, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			_ = holder.Abort()
			t.Fatal(err)
		}
		if ok, err := probe.LockKey(ctx, "accounts", []byte("1"), RowLockModeUpdate, true, false); err != nil || !ok {
			_ = probe.Abort()
			_ = holder.Abort()
			t.Fatalf("key 1 leaked lock after partial acquire rollback: ok=%v err=%v", ok, err)
		}
		_ = probe.Abort()

		// Now verify a rebase commit waits for holder to commit, then rebases onto holder's update.
		txWait, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			_ = holder.Abort()
			t.Fatal(err)
		}
		if _, _, err := txWait.StageReadCommittedRebase("accounts", []byte("2"), rebaseAddDelta(15, 0, errCheck)); err != nil {
			_ = holder.Abort()
			_ = txWait.Abort()
			t.Fatal(err)
		}
		waitDone := make(chan error, 1)
		go func() { waitDone <- txWait.Commit(ctx) }()

		select {
		case got := <-waitDone:
			_ = holder.Abort()
			t.Fatalf("rebase commit bypassed active RowLockModeUpdate holder: %v", got)
		case <-time.After(30 * time.Millisecond):
		}

		if _, err := holder.Replace("accounts", []byte("2"), []byte(`{"balance":200}`)); err != nil {
			_ = holder.Abort()
			t.Fatal(err)
		}
		if err := holder.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		select {
		case got := <-waitDone:
			if got != nil {
				t.Fatalf("waiting rebase commit failed: %v", got)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("waiting rebase commit did not unblock")
		}
		if got := mustGetRebaseBalance(t, col, "2"); got != 215 {
			t.Fatalf("balance = %d, want 215", got)
		}
	})

	t.Run("lazy_slot_ch_wait_on_in_flight_key", func(t *testing.T) {
		ctx := context.Background()
		_, mgr, col := openTxnELRTestDBAt(t, t.TempDir(), "accounts", true)
		elrMustSeedBalance(t, mgr, "accounts", "1", 100)

		tx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := tx1.StageReadCommittedRebase("accounts", []byte("1"), rebaseAddDelta(10, 0, errCheck)); err != nil {
			_ = tx1.Abort()
			t.Fatal(err)
		}

		// Simulate an in-flight writer with an unallocated slot.ch.
		key := txnKeyID{collection: "accounts", docID: "1"}
		slot := &txnInFlightSlot{}
		mgr.txnCommitMu.Lock()
		if mgr.txnInFlightKeys == nil {
			mgr.txnInFlightKeys = make(map[txnKeyID]*txnInFlightSlot)
		}
		mgr.txnInFlightKeys[key] = slot
		mgr.txnInFlightCount++
		mgr.txnCommitInFlight.Store(true)
		mgr.txnCommitMu.Unlock()

		done := make(chan error, 1)
		go func() { done <- tx1.Commit(ctx) }()

		deadline := time.Now().Add(2 * time.Second)
		for {
			mgr.txnCommitMu.Lock()
			allocated := slot.ch != nil
			mgr.txnCommitMu.Unlock()
			if allocated {
				break
			}
			if time.Now().After(deadline) {
				mgr.txnCommitMu.Lock()
				delete(mgr.txnInFlightKeys, key)
				if slot.ch != nil {
					close(slot.ch)
					slot.ch = nil
				}
				mgr.txnInFlightCount--
				mgr.txnCommitInFlight.Store(false)
				mgr.txnCommitMu.Unlock()
				t.Fatalf("timed out waiting for lazy slot.ch allocation")
			}
			time.Sleep(time.Millisecond)
		}

		select {
		case got := <-done:
			t.Fatalf("rebase commit returned while in-flight slot was active: %v", got)
		case <-time.After(15 * time.Millisecond):
		}

		mgr.txnCommitMu.Lock()
		delete(mgr.txnInFlightKeys, key)
		ch := slot.ch
		slot.ch = nil
		mgr.txnInFlightCount--
		mgr.txnCommitInFlight.Store(false)
		mgr.txnCommitMu.Unlock()
		close(ch)

		select {
		case got := <-done:
			if got != nil {
				t.Fatalf("rebase commit failed after slot closed: %v", got)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("rebase commit did not unblock after slot.ch closed")
		}
		if got := mustGetRebaseBalance(t, col, "1"); got != 110 {
			t.Fatalf("balance = %d, want 110", got)
		}
	})

	t.Run("projected_refusal_retry_nondestructive", func(t *testing.T) {
		ctx := context.Background()
		opts := treedb.OptionsForBenchmark(treedb.ProfileCommandWALRelaxed, t.TempDir())
		opts.MemtableMode = "cow_btree"
		opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
		opts.COWMemtableLimits.MaxGenerationBytes = 1536 << 10 // 1.5 MiB
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		opts.MaxWALBytes = -1
		opts.BackgroundIndexVacuumInterval = -1
		owner, err := treedb.Open(opts)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = owner.Close() })
		backend, err := owner.NativeSemanticBackend()
		if err != nil {
			t.Fatal(err)
		}
		mgr := NewCollectionManager(backend)
		t.Cleanup(func() { _ = mgr.Close() })
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: "accounts"}); err != nil {
			t.Fatal(err)
		}
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: "transfers"}); err != nil {
			t.Fatal(err)
		}
		accountsCol, err := mgr.OpenCollection("accounts")
		if err != nil {
			t.Fatal(err)
		}
		transfersCol, err := mgr.OpenCollection("transfers")
		if err != nil {
			t.Fatal(err)
		}
		elrMustSeedBalance(t, mgr, "accounts", "1", 100)

		// Seed transfers below the advisory watermark (~1.125 MiB) so the next
		// ~1000-row tx (~460 KiB composite WAL command, below the 768 KiB cap)
		// projects past MaxGenerationBytes (1.5 MiB) and triggers projectedRefusal.
		padDoc := fmt.Sprintf(`{"pad":"%s"}`, bytes.Repeat([]byte("a"), 440))
		const seedRows = 1800
		seedIDs := make([][]byte, seedRows)
		seedDocs := make([][]byte, seedRows)
		for i := range seedIDs {
			seedIDs[i] = []byte(fmt.Sprintf("s-%09d", i))
			seedDocs[i] = []byte(padDoc)
		}
		if _, err := transfersCol.InsertBatch(seedIDs, seedDocs); err != nil {
			t.Fatalf("seed batch: %v", err)
		}
		beforeStats := owner.Stats()

		const txRows = 1000
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := tx.StageReadCommittedRebase("accounts", []byte("1"), rebaseAddDelta(10, 0, errCheck)); err != nil {
			_ = tx.Abort()
			t.Fatal(err)
		}
		for i := 0; i < txRows; i++ {
			id := []byte(fmt.Sprintf("n-%09d", i))
			if _, err := tx.Insert("transfers", id, []byte(padDoc)); err != nil {
				_ = tx.Abort()
				t.Fatal(err)
			}
		}

		// Intervening commit bumps account "1" from 100 -> 150.
		other, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			_ = tx.Abort()
			t.Fatal(err)
		}
		if _, err := other.Replace("accounts", []byte("1"), []byte(`{"balance":150}`)); err != nil {
			_ = other.Abort()
			_ = tx.Abort()
			t.Fatal(err)
		}
		if err := other.Commit(ctx); err != nil {
			_ = tx.Abort()
			t.Fatal(err)
		}

		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("commit across projectedRefusal retry failed: %v", err)
		}
		afterStats := owner.Stats()
		t.Logf("projected_refusal stats: rollovers %s -> %s, refusals %s -> %s",
			beforeStats["treedb.cache.cow.rollovers_total"], afterStats["treedb.cache.cow.rollovers_total"],
			beforeStats["treedb.cache.cow.native_projected_refusals_total"], afterStats["treedb.cache.cow.native_projected_refusals_total"])
		if afterStats["treedb.cache.cow.native_projected_refusals_total"] == beforeStats["treedb.cache.cow.native_projected_refusals_total"] {
			t.Fatalf("expected projected refusal counter to advance, stayed at %s", afterStats["treedb.cache.cow.native_projected_refusals_total"])
		}
		if got := mustGetRebaseBalance(t, accountsCol, "1"); got != 160 {
			t.Fatalf("balance after retry = %d, want 160", got)
		}
		if got, err := transfersCol.Get([]byte(fmt.Sprintf("n-%09d", txRows-1))); err != nil || len(got) == 0 {
			t.Fatalf("missing last inserted transfer after retry: err=%v", err)
		}
		if stats := mgr.ReadCommittedRebaseStats(); stats.RebasedAtCommit == 0 {
			t.Fatalf("expected RebasedAtCommit > 0, got %+v", stats)
		}
	})

	t.Run("legacy_manager_parity", func(t *testing.T) {
		ctx := context.Background()
		mgr, col := openLegacyRebaseTestManager(t, "accounts")
		if _, err := col.Insert([]byte("1"), []byte(`{"balance":100}`)); err != nil {
			t.Fatal(err)
		}

		tx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := tx1.StageReadCommittedRebase("accounts", []byte("1"), rebaseAddDelta(10, 0, errCheck)); err != nil {
			_ = tx1.Abort()
			t.Fatal(err)
		}
		tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			_ = tx1.Abort()
			t.Fatal(err)
		}
		if _, err := tx2.Replace("accounts", []byte("1"), []byte(`{"balance":140}`)); err != nil {
			_ = tx1.Abort()
			_ = tx2.Abort()
			t.Fatal(err)
		}
		if err := tx2.Commit(ctx); err != nil {
			_ = tx1.Abort()
			t.Fatal(err)
		}
		if err := tx1.Commit(ctx); err != nil {
			t.Fatalf("legacy rebase commit failed: %v", err)
		}
		if got := mustGetRebaseBalance(t, col, "1"); got != 150 {
			t.Fatalf("legacy balance = %d, want 150", got)
		}

		// Legacy noop rebase CHECK revalidation failure.
		txNoop, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := txNoop.StageReadCommittedRebase("accounts", []byte("1"), rebaseAddDelta(0, 120, errCheck)); err != nil {
			_ = txNoop.Abort()
			t.Fatal(err)
		}
		if _, err := col.Replace([]byte("1"), []byte(`{"balance":50}`)); err != nil {
			_ = txNoop.Abort()
			t.Fatal(err)
		}
		if err := txNoop.Commit(ctx); !errors.Is(err, errCheck) {
			t.Fatalf("legacy noop check err = %v, want errCheck", err)
		}

		// Legacy concurrent DELETE -> ErrTxnConflict.
		txDel, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := txDel.StageReadCommittedRebase("accounts", []byte("1"), rebaseAddDelta(5, 0, errCheck)); err != nil {
			_ = txDel.Abort()
			t.Fatal(err)
		}
		if err := col.Delete([]byte("1")); err != nil {
			_ = txDel.Abort()
			t.Fatalf("legacy delete: %v", err)
		}
		if err := txDel.Commit(ctx); !errors.Is(err, ErrTxnConflict) {
			t.Fatalf("legacy concurrent delete err = %v, want ErrTxnConflict", err)
		}
	})

	t.Run("chained_mutate_then_noop_preserves_document", func(t *testing.T) {
		ctx := context.Background()
		_, mgr, col := openTxnELRTestDBAt(t, t.TempDir(), "accounts", true)
		elrMustSeedBalance(t, mgr, "accounts", "1", 100)

		tx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := tx1.StageReadCommittedRebase("accounts", []byte("1"), rebaseAddDelta(10, 0, errCheck)); err != nil {
			_ = tx1.Abort()
			t.Fatal(err)
		}
		// Second rebase is a pure CHECK assertion returning (nil, false, nil).
		if matched, chg, err := tx1.StageReadCommittedRebase("accounts", []byte("1"), func(live []byte) ([]byte, bool, error) {
			if decodeRebaseBalance(t, live) < 0 {
				return nil, false, errCheck
			}
			return nil, false, nil
		}); err != nil || !matched || chg {
			_ = tx1.Abort()
			t.Fatalf("stage noop check: matched=%v chg=%v err=%v", matched, chg, err)
		}

		// Concurrent update bumps balance 100 -> 150 so commit runs composed(live).
		tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			_ = tx1.Abort()
			t.Fatal(err)
		}
		if _, err := tx2.Replace("accounts", []byte("1"), []byte(`{"balance":150}`)); err != nil {
			_ = tx1.Abort()
			_ = tx2.Abort()
			t.Fatal(err)
		}
		if err := tx2.Commit(ctx); err != nil {
			_ = tx1.Abort()
			t.Fatal(err)
		}

		if err := tx1.Commit(ctx); err != nil {
			t.Fatalf("chained mutate+noop commit failed: %v", err)
		}
		raw, err := col.Get([]byte("1"))
		if err != nil {
			t.Fatal(err)
		}
		if len(raw) == 0 || decodeRebaseBalance(t, raw) != 160 {
			t.Fatalf("final doc = %q, want {\"balance\":160}", string(raw))
		}
	})

	t.Run("close_deletes_rebase_counters_map_entry", func(t *testing.T) {
		ctx := context.Background()
		mgr, col := openLegacyRebaseTestManager(t, "accounts")
		if _, err := col.Insert([]byte("1"), []byte(`{"balance":100}`)); err != nil {
			t.Fatal(err)
		}
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := tx.StageReadCommittedRebase("accounts", []byte("1"), rebaseAddDelta(5, 0, errCheck)); err != nil {
			_ = tx.Abort()
			t.Fatal(err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		if _, ok := txnManagerRebaseCounters.Load(mgr); !ok {
			t.Fatalf("expected rebase counters entry to persist while manager is open")
		}
		if err := mgr.Close(); err != nil {
			t.Fatalf("close mgr: %v", err)
		}
		if _, ok := txnManagerRebaseCounters.Load(mgr); ok {
			t.Fatalf("expected txnManagerRebaseCounters entry to be deleted on Close()")
		}
	})

	t.Run("change_stream_emits_resolved_rebase_outcomes", func(t *testing.T) {
		for _, mode := range []string{"native", "legacy"} {
			t.Run(mode, func(t *testing.T) {
				ctx := context.Background()
				var mgr *CollectionManager
				if mode == "native" {
					_, mgr, _ = openTxnELRTestDBAt(t, t.TempDir(), "accounts", true)
				} else {
					mgr, _ = openLegacyRebaseTestManager(t, "accounts")
				}
				elrMustSeedBalance(t, mgr, "accounts", "a", 100)
				elrMustSeedBalance(t, mgr, "accounts", "b", 100)
				elrMustSeedBalance(t, mgr, "accounts", "c", 100)

				cs, err := mgr.Watch(ctx, WatchOptions{Collection: "accounts", FullDocument: "updateLookup"})
				if err != nil {
					t.Fatalf("Watch: %v", err)
				}
				defer func() { _ = cs.Close() }()

				tx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
				if err != nil {
					t.Fatal(err)
				}
				// Case A: stmt 100->110, live 150 -> commit 160 (prior=150).
				if _, _, err := tx1.StageReadCommittedRebase("accounts", []byte("a"), rebaseAddDelta(10, 0, errCheck)); err != nil {
					_ = tx1.Abort()
					t.Fatal(err)
				}
				// Case B: stmt-noop on 100 -> live 40 -> commit raises to 100 (prior=40).
				if matched, chg, err := tx1.StageReadCommittedRebase("accounts", []byte("b"), func(live []byte) ([]byte, bool, error) {
					if decodeRebaseBalance(t, live) >= 100 {
						return nil, false, nil
					}
					return []byte(`{"balance":100}`), true, nil
				}); err != nil || !matched || chg {
					_ = tx1.Abort()
					t.Fatalf("stage b: matched=%v chg=%v err=%v", matched, chg, err)
				}
				// Case C: stmt-mutated 100->200 -> live already 200 -> commit-noop (NO event).
				if matched, chg, err := tx1.StageReadCommittedRebase("accounts", []byte("c"), func(live []byte) ([]byte, bool, error) {
					if decodeRebaseBalance(t, live) == 200 {
						return nil, false, nil
					}
					return []byte(`{"balance":200}`), true, nil
				}); err != nil || !matched || !chg {
					_ = tx1.Abort()
					t.Fatalf("stage c: matched=%v chg=%v err=%v", matched, chg, err)
				}

				tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
				if err != nil {
					_ = tx1.Abort()
					t.Fatal(err)
				}
				if _, err := tx2.Replace("accounts", []byte("a"), []byte(`{"balance":150}`)); err != nil {
					_ = tx1.Abort()
					_ = tx2.Abort()
					t.Fatal(err)
				}
				if _, err := tx2.Replace("accounts", []byte("b"), []byte(`{"balance":40}`)); err != nil {
					_ = tx1.Abort()
					_ = tx2.Abort()
					t.Fatal(err)
				}
				if _, err := tx2.Replace("accounts", []byte("c"), []byte(`{"balance":200}`)); err != nil {
					_ = tx1.Abort()
					_ = tx2.Abort()
					t.Fatal(err)
				}
				if err := tx2.Commit(ctx); err != nil {
					_ = tx1.Abort()
					t.Fatal(err)
				}
				// Drain the 3 intervening replace events from tx2.
				for i := 0; i < 3; i++ {
					_ = nextChangeEventWithTimeout(t, cs, 2*time.Second)
				}

				if err := tx1.Commit(ctx); err != nil {
					t.Fatalf("tx1 commit: %v", err)
				}
				// Expect exactly 2 events ("a" and "b"), never phantom "c".
				evA := nextChangeEventWithTimeout(t, cs, 2*time.Second)
				evB := nextChangeEventWithTimeout(t, cs, 2*time.Second)
				if string(evA.DocumentID) != "a" || decodeRebaseBalance(t, evA.FullDocument) != 160 || decodeRebaseBalance(t, evA.PriorDocument) != 150 {
					t.Fatalf("event a: id=%q full=%q prior=%q, want a/160/150", evA.DocumentID, evA.FullDocument, evA.PriorDocument)
				}
				if string(evB.DocumentID) != "b" || decodeRebaseBalance(t, evB.FullDocument) != 100 || decodeRebaseBalance(t, evB.PriorDocument) != 40 {
					t.Fatalf("event b: id=%q full=%q prior=%q, want b/100/40", evB.DocumentID, evB.FullDocument, evB.PriorDocument)
				}
				waitCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
				defer cancel()
				if extra, err := cs.Next(waitCtx); err == nil {
					t.Fatalf("unexpected phantom change event for key %q: full=%q", extra.DocumentID, extra.FullDocument)
				}
			})
		}
	})

	t.Run("validate_does_not_increment_rebase_rejected", func(t *testing.T) {
		ctx := context.Background()
		_, mgr, _ := openTxnELRTestDBAt(t, t.TempDir(), "accounts", true)
		elrMustSeedBalance(t, mgr, "accounts", "1", 100)

		tx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := tx1.StageReadCommittedRebase("accounts", []byte("1"), rebaseAddDelta(-80, 0, errInsufficient)); err != nil {
			_ = tx1.Abort()
			t.Fatal(err)
		}
		tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			_ = tx1.Abort()
			t.Fatal(err)
		}
		if _, err := tx2.Replace("accounts", []byte("1"), []byte(`{"balance":50}`)); err != nil {
			_ = tx1.Abort()
			_ = tx2.Abort()
			t.Fatal(err)
		}
		if err := tx2.Commit(ctx); err != nil {
			_ = tx1.Abort()
			t.Fatal(err)
		}
		if err := tx1.Validate(ctx); !errors.Is(err, errInsufficient) {
			_ = tx1.Abort()
			t.Fatalf("Validate err = %v, want errInsufficient", err)
		}
		if got := mgr.ReadCommittedRebaseStats().RebaseRejected; got != 0 {
			_ = tx1.Abort()
			t.Fatalf("RebaseRejected after Validate = %d, want 0", got)
		}
		_ = tx1.Abort()
	})

	t.Run("commit_rebase_upgrade_deadlock_detected", func(t *testing.T) {
		ctx := context.Background()
		_, mgr, col := openTxnELRTestDBAt(t, t.TempDir(), "accounts", true)
		elrMustSeedBalance(t, mgr, "accounts", "1", 100)

		tx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			_ = tx1.Abort()
			t.Fatal(err)
		}
		if ok, err := tx1.LockKey(ctx, "accounts", []byte("1"), RowLockModeShare, false, false); err != nil || !ok {
			_ = tx1.Abort()
			_ = tx2.Abort()
			t.Fatalf("tx1 share lock: ok=%v err=%v", ok, err)
		}
		if ok, err := tx2.LockKey(ctx, "accounts", []byte("1"), RowLockModeShare, false, false); err != nil || !ok {
			_ = tx1.Abort()
			_ = tx2.Abort()
			t.Fatalf("tx2 share lock: ok=%v err=%v", ok, err)
		}
		if _, _, err := tx1.StageReadCommittedRebase("accounts", []byte("1"), rebaseAddDelta(10, 0, errCheck)); err != nil {
			_ = tx1.Abort()
			_ = tx2.Abort()
			t.Fatal(err)
		}
		if _, _, err := tx2.StageReadCommittedRebase("accounts", []byte("1"), rebaseAddDelta(10, 0, errCheck)); err != nil {
			_ = tx1.Abort()
			_ = tx2.Abort()
			t.Fatal(err)
		}

		resCh := make(chan error, 2)
		go func() { resCh <- tx1.Commit(context.Background()) }()
		go func() { resCh <- tx2.Commit(context.Background()) }()

		var okCount, conflictCount int
		for i := 0; i < 2; i++ {
			select {
			case err := <-resCh:
				if err == nil {
					okCount++
				} else if errors.Is(err, ErrTxnConflict) {
					conflictCount++
				} else {
					t.Fatalf("unexpected commit err: %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("deadlock in concurrent shared->update rebase upgrade")
			}
		}
		if okCount != 1 || conflictCount != 1 {
			t.Fatalf("got ok=%d conflict=%d, want 1/1", okCount, conflictCount)
		}
		if got := mustGetRebaseBalance(t, col, "1"); got != 110 {
			t.Fatalf("balance = %d, want 110", got)
		}
	})

	t.Run("commit_rebase_cross_key_deadlock_detected", func(t *testing.T) {
		ctx := context.Background()
		_, mgr, _ := openTxnELRTestDBAt(t, t.TempDir(), "accounts", true)
		elrMustSeedBalance(t, mgr, "accounts", "1", 100)
		elrMustSeedBalance(t, mgr, "accounts", "2", 100)

		tx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			_ = tx1.Abort()
			t.Fatal(err)
		}
		if ok, err := tx1.LockKey(ctx, "accounts", []byte("1"), RowLockModeUpdate, false, false); err != nil || !ok {
			_ = tx1.Abort()
			_ = tx2.Abort()
			t.Fatalf("tx1 lock 1: ok=%v err=%v", ok, err)
		}
		if ok, err := tx2.LockKey(ctx, "accounts", []byte("2"), RowLockModeUpdate, false, false); err != nil || !ok {
			_ = tx1.Abort()
			_ = tx2.Abort()
			t.Fatalf("tx2 lock 2: ok=%v err=%v", ok, err)
		}
		if _, _, err := tx1.StageReadCommittedRebase("accounts", []byte("2"), rebaseAddDelta(5, 0, errCheck)); err != nil {
			_ = tx1.Abort()
			_ = tx2.Abort()
			t.Fatal(err)
		}
		if _, _, err := tx2.StageReadCommittedRebase("accounts", []byte("1"), rebaseAddDelta(5, 0, errCheck)); err != nil {
			_ = tx1.Abort()
			_ = tx2.Abort()
			t.Fatal(err)
		}

		resCh := make(chan error, 2)
		go func() { resCh <- tx1.Commit(context.Background()) }()
		go func() { resCh <- tx2.Commit(context.Background()) }()

		var okCount, conflictCount int
		for i := 0; i < 2; i++ {
			select {
			case err := <-resCh:
				if err == nil {
					okCount++
				} else if errors.Is(err, ErrTxnConflict) {
					conflictCount++
				} else {
					t.Fatalf("unexpected commit err: %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("deadlock in cross-key rebase commit")
			}
		}
		if okCount != 1 || conflictCount != 1 {
			t.Fatalf("got ok=%d conflict=%d, want 1/1", okCount, conflictCount)
		}
	})

	t.Run("commit_rebase_abort_wakes_waiter_immediately", func(t *testing.T) {
		ctx := context.Background()
		_, mgr, _ := openTxnELRTestDBAt(t, t.TempDir(), "accounts", true)
		elrMustSeedBalance(t, mgr, "accounts", "1", 100)

		holder, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = holder.Abort() }()
		if ok, err := holder.LockKey(ctx, "accounts", []byte("1"), RowLockModeUpdate, false, false); err != nil || !ok {
			t.Fatalf("holder lock: ok=%v err=%v", ok, err)
		}

		txWait, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := txWait.StageReadCommittedRebase("accounts", []byte("1"), rebaseAddDelta(10, 0, errCheck)); err != nil {
			_ = txWait.Abort()
			t.Fatal(err)
		}

		done := make(chan error, 1)
		go func() { done <- txWait.Commit(context.Background()) }()

		// Wait until txWait has entered the row-lock wait loop.
		tbl := getRowLockTable(mgr)
		deadline := time.Now().Add(2 * time.Second)
		for {
			tbl.waitMu.Lock()
			_, waiting := tbl.waiting[txWait]
			tbl.waitMu.Unlock()
			if waiting {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for txWait to register in wait table")
			}
			time.Sleep(time.Millisecond)
		}

		if err := txWait.Abort(); err != nil {
			t.Fatalf("txWait.Abort: %v", err)
		}
		select {
		case err := <-done:
			if !errors.Is(err, ErrTxnClosed) {
				t.Fatalf("txWait.Commit = %v, want ErrTxnClosed", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("txWait.Commit stayed blocked after Abort()")
		}
	})

	t.Run("get_txn_rebase_counters_skips_closing_manager", func(t *testing.T) {
		mgr, _ := openLegacyRebaseTestManager(t, "accounts")
		if err := mgr.Close(); err != nil {
			t.Fatalf("close mgr: %v", err)
		}
		if got := getTxnRebaseCounters(mgr); got != nil {
			t.Fatalf("expected nil counters after Close(), got %+v", got)
		}
		if _, ok := txnManagerRebaseCounters.Load(mgr); ok {
			t.Fatalf("getTxnRebaseCounters re-inserted closed manager into sync.Map")
		}
	})

	t.Run("refresh_snapshot_aba_uses_rebase_input", func(t *testing.T) {
		ctx := context.Background()
		_, mgr, col := openTxnELRTestDBAt(t, t.TempDir(), "accounts", true)
		elrMustSeedBalance(t, mgr, "accounts", "1", 1)

		tx1, err := mgr.BeginTransaction(TransactionOptions{
			Isolation:    IsolationReadCommitted,
			TrackReadSet: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		// Capture snapDocCache["1"] = 1.
		if _, err := tx1.Get("accounts", []byte("1")); err != nil {
			_ = tx1.Abort()
			t.Fatal(err)
		}

		// Intervening tx2 updates 1 -> 2.
		tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			_ = tx1.Abort()
			t.Fatal(err)
		}
		if _, err := tx2.Replace("accounts", []byte("1"), []byte(`{"balance":2}`)); err != nil {
			_ = tx1.Abort()
			_ = tx2.Abort()
			t.Fatal(err)
		}
		if err := tx2.Commit(ctx); err != nil {
			_ = tx1.Abort()
			t.Fatal(err)
		}

		// RefreshSnapshot advances the view to 2 while TrackReadSet retains snapDocCache=1.
		if err := tx1.RefreshSnapshot(); err != nil {
			_ = tx1.Abort()
			t.Fatal(err)
		}
		// Rebase input is 2, optimistic output is 3.
		if _, _, err := tx1.StageReadCommittedRebase("accounts", []byte("1"), rebaseAddDelta(1, 0, errCheck)); err != nil {
			_ = tx1.Abort()
			t.Fatal(err)
		}

		// Intervening tx3 returns row 2 -> 1 (matching stale snapDocCache, NOT rebaseInput!).
		tx3, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			_ = tx1.Abort()
			t.Fatal(err)
		}
		if _, err := tx3.Replace("accounts", []byte("1"), []byte(`{"balance":1}`)); err != nil {
			_ = tx1.Abort()
			_ = tx3.Abort()
			t.Fatal(err)
		}
		if err := tx3.Commit(ctx); err != nil {
			_ = tx1.Abort()
			t.Fatal(err)
		}

		if err := tx1.Commit(ctx); err != nil {
			t.Fatalf("tx1 commit failed: %v", err)
		}
		if got := mustGetRebaseBalance(t, col, "1"); got != 2 {
			t.Fatalf("balance = %d, want 2 (rebased onto live 1, not fast-pathed 3)", got)
		}
		if stats := mgr.ReadCommittedRebaseStats(); stats.RebasedAtCommit != 1 || stats.FastPathUnchanged != 0 {
			t.Fatalf("unexpected stats: %+v, want RebasedAtCommit=1 FastPathUnchanged=0", stats)
		}
	})

	t.Run("cancelling_chain_fast_path_is_noop", func(t *testing.T) {
		ctx := context.Background()
		_, mgr, col := openTxnELRTestDBAt(t, t.TempDir(), "accounts", true)
		elrMustSeedBalance(t, mgr, "accounts", "1", 100)

		cs, err := mgr.Watch(ctx, WatchOptions{Collection: "accounts", FullDocument: "updateLookup"})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = cs.Close() }()

		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := tx.StageReadCommittedRebase("accounts", []byte("1"), rebaseAddDelta(10, 0, errCheck)); err != nil {
			_ = tx.Abort()
			t.Fatal(err)
		}
		if _, _, err := tx.StageReadCommittedRebase("accounts", []byte("1"), rebaseAddDelta(-10, 0, errCheck)); err != nil {
			_ = tx.Abort()
			t.Fatal(err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("cancelling chain commit failed: %v", err)
		}
		if got := mustGetRebaseBalance(t, col, "1"); got != 100 {
			t.Fatalf("balance = %d, want 100", got)
		}
		if stats := mgr.ReadCommittedRebaseStats(); stats.FastPathUnchanged != 1 || stats.RebasedAtCommit != 0 {
			t.Fatalf("unexpected stats: %+v, want FastPathUnchanged=1 RebasedAtCommit=0", stats)
		}
		waitCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
		defer cancel()
		if extra, err := cs.Next(waitCtx); err == nil {
			t.Fatalf("expected no change event for cancelling +10/-10 fast-path noop, got %+v", extra)
		}
	})

	t.Run("change_stream_rebase_after_track_read_set_missing_emits_update", func(t *testing.T) {
		ctx := context.Background()
		_, mgr, _ := openTxnELRTestDBAt(t, t.TempDir(), "accounts", true)

		cs, err := mgr.Watch(ctx, WatchOptions{Collection: "accounts", FullDocument: "updateLookup"})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = cs.Close() }()

		tx1, err := mgr.BeginTransaction(TransactionOptions{
			Isolation:    IsolationReadCommitted,
			TrackReadSet: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		// Record "x" as missing (snapExisted["x"] = false).
		if raw, err := tx1.Get("accounts", []byte("x")); err != nil || raw != nil {
			_ = tx1.Abort()
			t.Fatalf("expected missing key x, got raw=%q err=%v", raw, err)
		}

		// Intervening insert creates "x" at 100.
		elrMustSeedBalance(t, mgr, "accounts", "x", 100)
		insEv := nextChangeEventWithTimeout(t, cs, 2*time.Second)
		if insEv.OperationType != ChangeOpInsert || string(insEv.DocumentID) != "x" {
			t.Fatalf("expected insert event for x, got %+v", insEv)
		}

		if err := tx1.RefreshSnapshot(); err != nil {
			_ = tx1.Abort()
			t.Fatal(err)
		}
		if matched, chg, err := tx1.StageReadCommittedRebase("accounts", []byte("x"), rebaseAddDelta(25, 0, errCheck)); err != nil || !matched || !chg {
			_ = tx1.Abort()
			t.Fatalf("stage rebase x: matched=%v chg=%v err=%v", matched, chg, err)
		}
		if err := tx1.Commit(ctx); err != nil {
			t.Fatalf("tx1 commit failed: %v", err)
		}

		ev := nextChangeEventWithTimeout(t, cs, 2*time.Second)
		if ev.OperationType != ChangeOpUpdate {
			t.Fatalf("event op = %v, want ChangeOpUpdate (not ChangeOpInsert)", ev.OperationType)
		}
		if string(ev.DocumentID) != "x" || decodeRebaseBalance(t, ev.FullDocument) != 125 || decodeRebaseBalance(t, ev.PriorDocument) != 100 {
			t.Fatalf("unexpected event: id=%q full=%q prior=%q, want x/125/100", ev.DocumentID, ev.FullDocument, ev.PriorDocument)
		}
	})

	t.Run("lock_key_refresh_vs_commit_rebase_deadlock", func(t *testing.T) {
		ctx := context.Background()
		_, mgr, col := openTxnELRTestDBAt(t, t.TempDir(), "accounts", true)
		elrMustSeedBalance(t, mgr, "accounts", "1", 100)

		txLock, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		txRebase, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			_ = txLock.Abort()
			t.Fatal(err)
		}
		if ok, err := txLock.LockKey(ctx, "accounts", []byte("1"), RowLockModeShare, false, false); err != nil || !ok {
			_ = txLock.Abort()
			_ = txRebase.Abort()
			t.Fatalf("txLock share: ok=%v err=%v", ok, err)
		}
		if ok, err := txRebase.LockKey(ctx, "accounts", []byte("1"), RowLockModeShare, false, false); err != nil || !ok {
			_ = txLock.Abort()
			_ = txRebase.Abort()
			t.Fatalf("txRebase share: ok=%v err=%v", ok, err)
		}
		if _, _, err := txRebase.StageReadCommittedRebase("accounts", []byte("1"), rebaseAddDelta(10, 0, errCheck)); err != nil {
			_ = txLock.Abort()
			_ = txRebase.Abort()
			t.Fatal(err)
		}

		lockDone := make(chan error, 1)
		rebaseDone := make(chan error, 1)
		go func() {
			acq, _, _, _, err := txLock.LockKeyForReadCommittedRefresh(context.Background(), "accounts", []byte("1"), RowLockModeUpdate, false, false)
			if err != nil {
				_ = txLock.Abort()
				lockDone <- err
				return
			}
			if !acq {
				_ = txLock.Abort()
				lockDone <- errors.New("expected LockKeyForReadCommittedRefresh to acquire")
				return
			}
			if _, _, err := txLock.Update("accounts", []byte("1"), rebaseAddDelta(20, 0, errCheck)); err != nil {
				_ = txLock.Abort()
				lockDone <- err
				return
			}
			lockDone <- txLock.Commit(context.Background())
		}()
		go func() {
			rebaseDone <- txRebase.Commit(context.Background())
		}()

		var okCount, conflictCount int
		for i := 0; i < 2; i++ {
			var err error
			select {
			case err = <-lockDone:
			case err = <-rebaseDone:
			case <-time.After(5 * time.Second):
				t.Fatalf("deadlock between LockKeyForReadCommittedRefresh and commit-time rebase")
			}
			if err == nil {
				okCount++
			} else if errors.Is(err, ErrTxnConflict) {
				conflictCount++
			} else {
				t.Fatalf("unexpected error: %v", err)
			}
		}
		if okCount != 1 || conflictCount != 1 {
			t.Fatalf("got ok=%d conflict=%d, want 1/1", okCount, conflictCount)
		}
		if got := mustGetRebaseBalance(t, col, "1"); got != 110 && got != 120 {
			t.Fatalf("unexpected final balance = %d, want 110 or 120", got)
		}
	})

	t.Run("lock_key_refresh_opposite_order_deadlock", func(t *testing.T) {
		ctx := context.Background()
		_, mgr, _ := openTxnELRTestDBAt(t, t.TempDir(), "accounts", true)
		elrMustSeedBalance(t, mgr, "accounts", "1", 100)
		elrMustSeedBalance(t, mgr, "accounts", "2", 100)

		tx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			_ = tx1.Abort()
			t.Fatal(err)
		}
		if acq, _, _, _, err := tx1.LockKeyForReadCommittedRefresh(ctx, "accounts", []byte("1"), RowLockModeUpdate, false, false); err != nil || !acq {
			_ = tx1.Abort()
			_ = tx2.Abort()
			t.Fatalf("tx1 lock 1: acq=%v err=%v", acq, err)
		}
		if acq, _, _, _, err := tx2.LockKeyForReadCommittedRefresh(ctx, "accounts", []byte("2"), RowLockModeUpdate, false, false); err != nil || !acq {
			_ = tx1.Abort()
			_ = tx2.Abort()
			t.Fatalf("tx2 lock 2: acq=%v err=%v", acq, err)
		}

		resCh := make(chan error, 2)
		go func() {
			_, _, _, _, err := tx1.LockKeyForReadCommittedRefresh(context.Background(), "accounts", []byte("2"), RowLockModeUpdate, false, false)
			if err != nil {
				_ = tx1.Abort()
				resCh <- err
				return
			}
			resCh <- tx1.Commit(context.Background())
		}()
		go func() {
			_, _, _, _, err := tx2.LockKeyForReadCommittedRefresh(context.Background(), "accounts", []byte("1"), RowLockModeUpdate, false, false)
			if err != nil {
				_ = tx2.Abort()
				resCh <- err
				return
			}
			resCh <- tx2.Commit(context.Background())
		}()

		var okCount, conflictCount int
		for i := 0; i < 2; i++ {
			select {
			case err := <-resCh:
				if err == nil {
					okCount++
				} else if errors.Is(err, ErrTxnConflict) {
					conflictCount++
				} else {
					t.Fatalf("unexpected error: %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("deadlock in opposite-order LockKeyForReadCommittedRefresh")
			}
		}
		if okCount != 1 || conflictCount != 1 {
			t.Fatalf("got ok=%d conflict=%d, want 1/1", okCount, conflictCount)
		}
		if tbl := getRowLockTable(mgr); tbl.waiterCount.Load() != 0 {
			t.Fatalf("leaked waiter entries: waiterCount=%d", tbl.waiterCount.Load())
		}
	})

	t.Run("abort_wakes_rebase_wait_ch_in_flight_slot", func(t *testing.T) {
		_, mgr, _ := openTxnELRTestDBAt(t, t.TempDir(), "accounts", true)
		elrMustSeedBalance(t, mgr, "accounts", "1", 100)

		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := tx.StageReadCommittedRebase("accounts", []byte("1"), rebaseAddDelta(10, 0, errCheck)); err != nil {
			_ = tx.Abort()
			t.Fatal(err)
		}

		key := txnKeyID{collection: "accounts", docID: "1"}
		slot := &txnInFlightSlot{}
		mgr.txnCommitMu.Lock()
		if mgr.txnInFlightKeys == nil {
			mgr.txnInFlightKeys = make(map[txnKeyID]*txnInFlightSlot)
		}
		mgr.txnInFlightKeys[key] = slot
		mgr.txnInFlightCount++
		mgr.txnCommitInFlight.Store(true)
		mgr.txnCommitMu.Unlock()
		defer func() {
			mgr.txnCommitMu.Lock()
			delete(mgr.txnInFlightKeys, key)
			if slot.ch != nil {
				close(slot.ch)
				slot.ch = nil
			}
			mgr.txnInFlightCount--
			mgr.txnCommitInFlight.Store(false)
			mgr.txnCommitMu.Unlock()
		}()

		done := make(chan error, 1)
		go func() { done <- tx.Commit(context.Background()) }()

		deadline := time.Now().Add(2 * time.Second)
		for {
			mgr.txnCommitMu.Lock()
			allocated := slot.ch != nil
			mgr.txnCommitMu.Unlock()
			if allocated {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for lazy slot.ch allocation")
			}
			time.Sleep(time.Millisecond)
		}

		if err := tx.Abort(); err != nil {
			t.Fatalf("tx.Abort: %v", err)
		}
		select {
		case err := <-done:
			if !errors.Is(err, ErrTxnClosed) {
				t.Fatalf("tx.Commit = %v, want ErrTxnClosed", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("tx.Commit stayed blocked on rebaseWaitCh after Abort()")
		}
	})

	t.Run("prune_waiter_edge_on_release_and_restore", func(t *testing.T) {
		ctx := context.Background()
		_, mgr, _ := openTxnELRTestDBAt(t, t.TempDir(), "accounts", true)
		elrMustSeedBalance(t, mgr, "accounts", "1", 100)

		holder, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		waiter, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			_ = holder.Abort()
			t.Fatal(err)
		}
		key := txnKeyID{collection: "accounts", docID: "1"}
		tbl := getRowLockTable(mgr)
		if acq, err := holder.LockKey(ctx, "accounts", []byte("1"), RowLockModeUpdate, false, false); err != nil || !acq {
			_ = holder.Abort()
			_ = waiter.Abort()
			t.Fatalf("holder lock: acq=%v err=%v", acq, err)
		}
		if acq, _, deadlock := tbl.tryAcquireOrWait(key, waiter, RowLockModeUpdate); acq || deadlock {
			_ = holder.Abort()
			_ = waiter.Abort()
			t.Fatalf("expected waiter to block: acq=%v deadlock=%v", acq, deadlock)
		}
		if tbl.waiterCount.Load() != 1 {
			_ = holder.Abort()
			_ = waiter.Abort()
			t.Fatalf("waiterCount = %d, want 1", tbl.waiterCount.Load())
		}
		// Release holder directly; waiter edge referencing holder must be pruned immediately.
		tbl.releaseOne(holder, key)
		if tbl.waiterCount.Load() != 0 {
			_ = holder.Abort()
			_ = waiter.Abort()
			t.Fatalf("expected waiter edge pruned on releaseOne, waiterCount=%d", tbl.waiterCount.Load())
		}
		// Test restoreMode to non-conflicting mode (Share) when waiter wants Share.
		if acq, _ := tbl.tryAcquire(key, holder, RowLockModeUpdate); !acq {
			_ = holder.Abort()
			_ = waiter.Abort()
			t.Fatalf("holder re-acquire failed")
		}
		if acq, _, deadlock := tbl.tryAcquireOrWait(key, waiter, RowLockModeShare); acq || deadlock {
			_ = holder.Abort()
			_ = waiter.Abort()
			t.Fatalf("expected share waiter to block: acq=%v deadlock=%v", acq, deadlock)
		}
		tbl.restoreMode(holder, key, RowLockModeShare)
		if tbl.waiterCount.Load() != 0 {
			_ = holder.Abort()
			_ = waiter.Abort()
			t.Fatalf("expected waiter edge pruned on restoreMode to non-conflicting Share, waiterCount=%d", tbl.waiterCount.Load())
		}
		_ = holder.Abort()
		_ = waiter.Abort()
	})

	t.Run("noop_rebase_does_not_stamp_mvcc_version", func(t *testing.T) {
		for _, mode := range []string{"native", "legacy"} {
			t.Run(mode, func(t *testing.T) {
				ctx := context.Background()
				var mgr *CollectionManager
				if mode == "native" {
					_, mgr, _ = openTxnELRTestDBAt(t, t.TempDir(), "accounts", true)
				} else {
					mgr, _ = openLegacyRebaseTestManager(t, "accounts")
				}
				elrMustSeedBalance(t, mgr, "accounts", "noop", 100)
				elrMustSeedBalance(t, mgr, "accounts", "other", 100)

				// Concurrent reader tracks "noop" while txWriter performs a noop rebase on "noop"
				// alongside a real write to "other".
				reader, err := mgr.BeginTransaction(TransactionOptions{
					Isolation:    IsolationReadCommitted,
					TrackReadSet: true,
				})
				if err != nil {
					t.Fatal(err)
				}
				if _, err := reader.Get("accounts", []byte("noop")); err != nil {
					_ = reader.Abort()
					t.Fatal(err)
				}

				writer, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
				if err != nil {
					_ = reader.Abort()
					t.Fatal(err)
				}
				if _, _, err := writer.StageReadCommittedRebase("accounts", []byte("noop"), rebaseAddDelta(0, 0, errCheck)); err != nil {
					_ = reader.Abort()
					_ = writer.Abort()
					t.Fatal(err)
				}
				if _, err := writer.Replace("accounts", []byte("other"), []byte(`{"balance":200}`)); err != nil {
					_ = reader.Abort()
					_ = writer.Abort()
					t.Fatal(err)
				}
				if err := writer.Commit(ctx); err != nil {
					_ = reader.Abort()
					t.Fatalf("writer commit failed: %v", err)
				}

				// Because "noop" was not physically modified, reader must commit without ErrTxnConflict!
				if err := reader.Commit(ctx); err != nil {
					t.Fatalf("reader got spurious conflict after noop rebase on sibling tx: %v", err)
				}
			})
		}
	})

	t.Run("manager_close_wakes_blocked_rebase_commit", func(t *testing.T) {
		ctx := context.Background()
		_, mgr, _ := openTxnELRTestDBAt(t, t.TempDir(), "accounts", true)
		elrMustSeedBalance(t, mgr, "accounts", "1", 100)

		holder, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		if ok, err := holder.LockKey(ctx, "accounts", []byte("1"), RowLockModeUpdate, false, false); err != nil || !ok {
			_ = holder.Abort()
			t.Fatalf("holder lock: ok=%v err=%v", ok, err)
		}

		txWait, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			_ = holder.Abort()
			t.Fatal(err)
		}
		if _, _, err := txWait.StageReadCommittedRebase("accounts", []byte("1"), rebaseAddDelta(10, 0, errCheck)); err != nil {
			_ = holder.Abort()
			_ = txWait.Abort()
			t.Fatal(err)
		}

		done := make(chan error, 1)
		go func() { done <- txWait.Commit(context.Background()) }()

		tbl := getRowLockTable(mgr)
		deadline := time.Now().Add(2 * time.Second)
		for {
			tbl.waitMu.Lock()
			_, waiting := tbl.waiting[txWait]
			tbl.waitMu.Unlock()
			if waiting {
				break
			}
			if time.Now().After(deadline) {
				_ = holder.Abort()
				t.Fatalf("timed out waiting for txWait to block")
			}
			time.Sleep(time.Millisecond)
		}

		if err := mgr.Close(); err != nil {
			_ = holder.Abort()
			t.Fatalf("mgr.Close: %v", err)
		}
		select {
		case err := <-done:
			if !errors.Is(err, backenddb.ErrClosed) && !errors.Is(err, ErrTxnClosed) {
				_ = holder.Abort()
				t.Fatalf("txWait.Commit = %v, want ErrClosed or ErrTxnClosed", err)
			}
		case <-time.After(2 * time.Second):
			_ = holder.Abort()
			t.Fatalf("txWait.Commit stayed blocked after CollectionManager.Close()")
		}
		_ = holder.Abort()
	})

	t.Run("rollback_to_savepoint_during_rebase_wait_drops_insert", func(t *testing.T) {
		ctx := context.Background()
		_, mgr, accountsCol := openTxnELRTestDBAt(t, t.TempDir(), "accounts", true)
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: "transfers"}); err != nil {
			t.Fatalf("create transfers: %v", err)
		}
		transfersCol, err := mgr.OpenCollection("transfers")
		if err != nil {
			t.Fatalf("open transfers: %v", err)
		}
		elrMustSeedBalance(t, mgr, "accounts", "1", 100)

		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := tx.StageReadCommittedRebase("accounts", []byte("1"), rebaseAddDelta(10, 0, errCheck)); err != nil {
			_ = tx.Abort()
			t.Fatal(err)
		}
		if err := tx.Savepoint("sp1"); err != nil {
			_ = tx.Abort()
			t.Fatal(err)
		}
		if _, err := tx.Insert("transfers", []byte("rolled_back"), []byte(`{"amount":10}`)); err != nil {
			_ = tx.Abort()
			t.Fatal(err)
		}

		key := txnKeyID{collection: "accounts", docID: "1"}
		slot := &txnInFlightSlot{}
		mgr.txnCommitMu.Lock()
		if mgr.txnInFlightKeys == nil {
			mgr.txnInFlightKeys = make(map[txnKeyID]*txnInFlightSlot)
		}
		mgr.txnInFlightKeys[key] = slot
		mgr.txnInFlightCount++
		mgr.txnCommitInFlight.Store(true)
		mgr.txnCommitMu.Unlock()

		releaseSlot := func() {
			mgr.txnCommitMu.Lock()
			if cur, ok := mgr.txnInFlightKeys[key]; ok && cur == slot {
				delete(mgr.txnInFlightKeys, key)
				if slot.ch != nil {
					close(slot.ch)
					slot.ch = nil
				}
				mgr.txnInFlightCount--
				mgr.txnCommitInFlight.Store(mgr.txnInFlightCount > 0)
			}
			mgr.txnCommitMu.Unlock()
		}
		defer releaseSlot()

		done := make(chan error, 1)
		go func() { done <- tx.Commit(ctx) }()

		deadline := time.Now().Add(2 * time.Second)
		for {
			mgr.txnCommitMu.Lock()
			allocated := slot.ch != nil
			mgr.txnCommitMu.Unlock()
			if allocated {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for rebaseWaitCh slot.ch allocation")
			}
			time.Sleep(time.Millisecond)
		}

		// Concurrent RollbackToSavepoint acquires tx.mu once Commit releases it
		// to block on rebaseWaitCh, removing the staged insert before retry.
		if err := tx.RollbackToSavepoint("sp1"); err != nil {
			t.Fatalf("RollbackToSavepoint: %v", err)
		}
		releaseSlot()

		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("tx.Commit: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("tx.Commit timed out after releasing rebaseWaitCh")
		}

		if got := mustGetRebaseBalance(t, accountsCol, "1"); got != 110 {
			t.Fatalf("accounts/1 balance = %d, want 110", got)
		}
		if doc, err := transfersCol.Get([]byte("rolled_back")); err != nil || doc != nil {
			t.Fatalf("transfers/rolled_back Get = (%q, %v), want (nil, nil)", string(doc), err)
		}
	})

	t.Run("rollback_all_rebases_during_rebase_wait_does_not_panic", func(t *testing.T) {
		ctx := context.Background()
		_, mgr, accountsCol := openTxnELRTestDBAt(t, t.TempDir(), "accounts", true)
		elrMustSeedBalance(t, mgr, "accounts", "1", 100)

		tx, err := mgr.BeginTransaction(TransactionOptions{
			Isolation:    IsolationReadCommitted,
			TrackReadSet: false,
		})
		if err != nil {
			t.Fatal(err)
		}
		// Savepoint taken BEFORE staging the rebase so rolling back empties
		// boundColNames completely (no writes, no rebases, no tracked reads).
		if err := tx.Savepoint("sp0"); err != nil {
			_ = tx.Abort()
			t.Fatal(err)
		}
		if _, _, err := tx.StageReadCommittedRebase("accounts", []byte("1"), rebaseAddDelta(10, 0, errCheck)); err != nil {
			_ = tx.Abort()
			t.Fatal(err)
		}

		key := txnKeyID{collection: "accounts", docID: "1"}
		slot := &txnInFlightSlot{}
		mgr.txnCommitMu.Lock()
		if mgr.txnInFlightKeys == nil {
			mgr.txnInFlightKeys = make(map[txnKeyID]*txnInFlightSlot)
		}
		mgr.txnInFlightKeys[key] = slot
		mgr.txnInFlightCount++
		mgr.txnCommitInFlight.Store(true)
		mgr.txnCommitMu.Unlock()

		releaseSlot := func() {
			mgr.txnCommitMu.Lock()
			if cur, ok := mgr.txnInFlightKeys[key]; ok && cur == slot {
				delete(mgr.txnInFlightKeys, key)
				if slot.ch != nil {
					close(slot.ch)
					slot.ch = nil
				}
				mgr.txnInFlightCount--
				mgr.txnCommitInFlight.Store(mgr.txnInFlightCount > 0)
			}
			mgr.txnCommitMu.Unlock()
		}
		defer releaseSlot()

		done := make(chan error, 1)
		go func() { done <- tx.Commit(ctx) }()

		deadline := time.Now().Add(2 * time.Second)
		for {
			mgr.txnCommitMu.Lock()
			allocated := slot.ch != nil
			mgr.txnCommitMu.Unlock()
			if allocated {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for rebaseWaitCh slot.ch allocation")
			}
			time.Sleep(time.Millisecond)
		}

		if err := tx.RollbackToSavepoint("sp0"); err != nil {
			t.Fatalf("RollbackToSavepoint: %v", err)
		}
		releaseSlot()

		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("tx.Commit: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("tx.Commit timed out after releasing rebaseWaitCh")
		}

		if got := mustGetRebaseBalance(t, accountsCol, "1"); got != 100 {
			t.Fatalf("accounts/1 balance = %d, want 100", got)
		}
	})

	t.Run("try_acquire_on_retired_row_lock_table_returns_closed", func(t *testing.T) {
		ctx := context.Background()
		_, mgr, _ := openTxnELRTestDBAt(t, t.TempDir(), "accounts", true)
		elrMustSeedBalance(t, mgr, "accounts", "1", 100)

		holder, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		waiter, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			_ = holder.Abort()
			t.Fatal(err)
		}
		key := txnKeyID{collection: "accounts", docID: "1"}
		tbl := getRowLockTable(mgr)
		if ok, err := holder.LockKey(ctx, "accounts", []byte("1"), RowLockModeUpdate, false, false); err != nil || !ok {
			_ = holder.Abort()
			_ = waiter.Abort()
			t.Fatalf("holder lock: ok=%v err=%v", ok, err)
		}

		if err := mgr.Close(); err != nil {
			_ = holder.Abort()
			_ = waiter.Abort()
			t.Fatalf("mgr.Close: %v", err)
		}

		// Detached table must be retired and reject lock acquisition without
		// inserting into entry.holders or t.waiting.
		acq, waitCh, deadlock, closed := tbl.tryAcquireCore(key, waiter, RowLockModeUpdate, true)
		if !closed || acq || waitCh != nil || deadlock {
			_ = holder.Abort()
			_ = waiter.Abort()
			t.Fatalf("detached tryAcquireCore = (acq=%v, waitCh=%v, deadlock=%v, closed=%v), want (false, nil, false, true)", acq, waitCh, deadlock, closed)
		}
		s := &tbl.shards[txnRowLockShardIndex(key)]
		s.mu.Lock()
		nLocks := len(s.locks)
		retired := s.retired
		s.mu.Unlock()
		if !retired || nLocks != 0 || tbl.waiterCount.Load() != 0 {
			_ = holder.Abort()
			_ = waiter.Abort()
			t.Fatalf("detached shard state: retired=%v locks=%d waiters=%d, want (true, 0, 0)", retired, nLocks, tbl.waiterCount.Load())
		}

		// Calling getRowLockTable after Close must return a retired table and
		// must not leave an entry in txnManagerRowLocks.
		afterTbl := getRowLockTable(mgr)
		if _, _, _, closed := afterTbl.tryAcquireCore(key, waiter, RowLockModeUpdate, true); !closed {
			_ = holder.Abort()
			_ = waiter.Abort()
			t.Fatalf("post-close getRowLockTable returned non-retired table")
		}
		if _, present := txnManagerRowLocks.Load(mgr); present {
			_ = holder.Abort()
			_ = waiter.Abort()
			t.Fatalf("post-close getRowLockTable leaked entry in txnManagerRowLocks")
		}

		_ = holder.Abort()
		_ = waiter.Abort()
	})

	t.Run("concurrent_rebase_staged_during_commit_lock_wait_is_locked", func(t *testing.T) {
		ctx := context.Background()
		_, mgr, accountsCol := openTxnELRTestDBAt(t, t.TempDir(), "accounts", true)
		elrMustSeedBalance(t, mgr, "accounts", "1", 100)
		elrMustSeedBalance(t, mgr, "accounts", "2", 200)

		holder1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		if ok, err := holder1.LockKey(ctx, "accounts", []byte("1"), RowLockModeUpdate, false, false); err != nil || !ok {
			_ = holder1.Abort()
			t.Fatalf("holder1 lock: ok=%v err=%v", ok, err)
		}
		holder2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			_ = holder1.Abort()
			t.Fatal(err)
		}
		if ok, err := holder2.LockKey(ctx, "accounts", []byte("2"), RowLockModeUpdate, false, false); err != nil || !ok {
			_ = holder1.Abort()
			_ = holder2.Abort()
			t.Fatalf("holder2 lock: ok=%v err=%v", ok, err)
		}

		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			_ = holder1.Abort()
			_ = holder2.Abort()
			t.Fatal(err)
		}
		if _, _, err := tx.StageReadCommittedRebase("accounts", []byte("1"), rebaseAddDelta(10, 0, errCheck)); err != nil {
			_ = holder1.Abort()
			_ = holder2.Abort()
			_ = tx.Abort()
			t.Fatal(err)
		}

		done := make(chan error, 1)
		go func() { done <- tx.Commit(ctx) }()

		key1 := txnKeyID{collection: "accounts", docID: "1"}
		key2 := txnKeyID{collection: "accounts", docID: "2"}
		tbl := getRowLockTable(mgr)
		waitForTxKey := func(want txnKeyID) {
			deadline := time.Now().Add(2 * time.Second)
			for {
				tbl.waitMu.Lock()
				w, waiting := tbl.waiting[tx]
				tbl.waitMu.Unlock()
				if waiting && w.key == want {
					return
				}
				if time.Now().After(deadline) {
					_ = holder1.Abort()
					_ = holder2.Abort()
					t.Fatalf("timed out waiting for tx to block on %+v (last waiting=%v key=%+v)", want, waiting, w.key)
				}
				time.Sleep(time.Millisecond)
			}
		}

		// Wait until tx is blocked on accounts/1 inside acquireRebaseLocksForCommitLocked.
		waitForTxKey(key1)

		// Concurrently stage a rebase on accounts/2 while tx.mu is released.
		if _, _, err := tx.StageReadCommittedRebase("accounts", []byte("2"), rebaseAddDelta(20, 0, errCheck)); err != nil {
			_ = holder1.Abort()
			_ = holder2.Abort()
			t.Fatalf("concurrent StageReadCommittedRebase(2): %v", err)
		}

		// Release accounts/1; tx must notice rebaseSetSeq changed, rebuild the
		// lock set, and block waiting for holder2's lock on accounts/2 instead
		// of committing without locking accounts/2.
		if err := holder1.Abort(); err != nil {
			_ = holder2.Abort()
			t.Fatalf("holder1 abort: %v", err)
		}
		waitForTxKey(key2)

		select {
		case err := <-done:
			_ = holder2.Abort()
			t.Fatalf("tx.Commit completed before accounts/2 lock was released: %v", err)
		default:
		}

		if err := holder2.Abort(); err != nil {
			t.Fatalf("holder2 abort: %v", err)
		}
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("tx.Commit: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("tx.Commit timed out after releasing accounts/2 lock")
		}

		if got := mustGetRebaseBalance(t, accountsCol, "1"); got != 110 {
			t.Fatalf("accounts/1 balance = %d, want 110", got)
		}
		if got := mustGetRebaseBalance(t, accountsCol, "2"); got != 220 {
			t.Fatalf("accounts/2 balance = %d, want 220", got)
		}
	})
}

func BenchmarkTxnReadCommittedHotKeyRebaseVsPessimisticLock(b *testing.B) {
	const (
		goroutines    = 16
		transfersPerT = 256
		delta         = int64(10)
	)
	errCheck := errors.New("balance below minimum")

	runMode := func(b *testing.B, useRebase bool) {
		ctx := context.Background()
		_, mgr, _ := openTxnELRTestDBAt(b, b.TempDir(), "accounts", true)
		if _, err := mgr.CreateCollection(&CollectionMeta{Name: "transfers"}); err != nil {
			b.Fatal(err)
		}
		elrMustSeedBalance(b, mgr, "accounts", "1", 1000)

		var nextSeq atomic.Int64
		var failed atomic.Bool
		transferDoc := []byte(`{"from":1,"to":2,"amount":10}`)

		b.ReportAllocs()
		b.ResetTimer()
		start := time.Now()
		var wg sync.WaitGroup
		wg.Add(goroutines)
		for g := 0; g < goroutines; g++ {
			go func() {
				defer wg.Done()
				for {
					seq := nextSeq.Add(1)
					if seq > int64(b.N) || failed.Load() {
						return
					}
					tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
					if err != nil {
						failed.Store(true)
						b.Errorf("begin: %v", err)
						return
					}
					if useRebase {
						if _, _, err := tx.StageReadCommittedRebase("accounts", []byte("1"), rebaseAddDelta(delta, 0, errCheck)); err != nil {
							_ = tx.Abort()
							failed.Store(true)
							b.Errorf("stage rebase: %v", err)
							return
						}
					} else {
						ok, _, _, _, err := tx.LockKeyForReadCommittedRefresh(ctx, "accounts", []byte("1"), RowLockModeUpdate, false, false)
						if err != nil || !ok {
							_ = tx.Abort()
							failed.Store(true)
							b.Errorf("lock: ok=%v err=%v", ok, err)
							return
						}
						if _, _, err := tx.Update("accounts", []byte("1"), rebaseAddDelta(delta, 0, errCheck)); err != nil {
							_ = tx.Abort()
							failed.Store(true)
							b.Errorf("update: %v", err)
							return
						}
					}
					for i := 0; i < transfersPerT; i++ {
						tid := fmt.Sprintf("tr-%012d-%04d", seq, i)
						if _, err := tx.Insert("transfers", []byte(tid), transferDoc); err != nil {
							_ = tx.Abort()
							failed.Store(true)
							b.Errorf("insert: %v", err)
							return
						}
					}
					if err := tx.Commit(ctx); err != nil {
						failed.Store(true)
						b.Errorf("commit: %v", err)
						return
					}
				}
			}()
		}
		wg.Wait()
		elapsed := time.Since(start)
		b.StopTimer()
		if elapsed > 0 {
			b.ReportMetric(float64(b.N)/elapsed.Seconds(), "tx/s")
		}
		if useRebase {
			stats := mgr.ReadCommittedRebaseStats()
			b.ReportMetric(float64(stats.RebasedAtCommit), "rebased")
			b.ReportMetric(float64(stats.FastPathUnchanged), "fastpath")
		}
	}

	b.Run("pessimistic_lock_stmt1", func(b *testing.B) {
		runMode(b, false)
	})
	b.Run("commit_time_rebase", func(b *testing.B) {
		runMode(b, true)
	})
}
