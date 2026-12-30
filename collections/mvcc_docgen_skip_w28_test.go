package collections

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func resetCommitLiveReadCounters() {
	txnCommitLiveReadsSkipped.Store(0)
	txnCommitLiveReadsPerformed.Store(0)
}

func TestCommitNativeLocked_DocGenSkipAndRebaseCounters(t *testing.T) {
	ctx := context.Background()
	_, mgr, col := openTxnELRTestDBAt(t, t.TempDir(), "items", true)
	if _, err := col.Insert([]byte("k-upd"), []byte(`{"balance":100}`)); err != nil {
		t.Fatalf("seed k-upd: %v", err)
	}
	if _, err := col.Insert([]byte("k-reb"), []byte(`{"balance":50}`)); err != nil {
		t.Fatalf("seed k-reb: %v", err)
	}

	// (a) Uncontended Transaction (Insert + Replace + StageReadCommittedRebase + Commit):
	// documentGeneration matches st.snapNonTxnDocGen and non-txn seqlock is clean ->
	// 0 commitNativeLocked live reads performed.
	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	if _, err := tx.Insert("items", []byte("k-ins"), []byte(`{"balance":1}`)); err != nil {
		_ = tx.Abort()
		t.Fatalf("Insert: %v", err)
	}
	if ok, err := tx.Replace("items", []byte("k-upd"), []byte(`{"balance":101}`)); err != nil || !ok {
		_ = tx.Abort()
		t.Fatalf("Replace: ok=%v err=%v", ok, err)
	}
	if m, chg, err := tx.StageReadCommittedRebase("items", []byte("k-reb"), rebaseAddDelta(5, 0, nil)); err != nil || !m || !chg {
		_ = tx.Abort()
		t.Fatalf("StageReadCommittedRebase: m=%v chg=%v err=%v", m, chg, err)
	}
	resetCommitLiveReadCounters()
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if got := txnCommitLiveReadsPerformed.Load(); got != 0 {
		t.Fatalf("uncontended commit live reads performed=%d, want 0 (skipped=%d)", got, txnCommitLiveReadsSkipped.Load())
	}
	if got := txnCommitLiveReadsSkipped.Load(); got < 3 {
		t.Fatalf("uncontended commit live reads skipped=%d, want >= 3", got)
	}
	if got := mustGetRebaseBalance(t, col, "k-reb"); got != 55 {
		t.Fatalf("k-reb balance=%d, want 55", got)
	}
	if got := mustGetRebaseBalance(t, col, "k-upd"); got != 101 {
		t.Fatalf("k-upd balance=%d, want 101", got)
	}
	if got := mustGetRebaseBalance(t, col, "k-ins"); got != 1 {
		t.Fatalf("k-ins balance=%d, want 1", got)
	}
}

func TestCommitNativeLocked_KeyVerSkipDisjointAndDirtyRebaseLiveFetch(t *testing.T) {
	ctx := context.Background()
	_, mgr, col := openTxnELRTestDBAt(t, t.TempDir(), "acct", true)
	if _, err := col.Insert([]byte("A"), []byte(`{"balance":10}`)); err != nil {
		t.Fatalf("seed A: %v", err)
	}
	if _, err := col.Insert([]byte("B"), []byte(`{"balance":20}`)); err != nil {
		t.Fatalf("seed B: %v", err)
	}

	// Open tx2 (disjoint key B) and tx3 (rebase key A) before tx1 mutates A.
	tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("begin tx2: %v", err)
	}
	if ok, err := tx2.Replace("acct", []byte("B"), []byte(`{"balance":25}`)); err != nil || !ok {
		_ = tx2.Abort()
		t.Fatalf("tx2 Replace B: ok=%v err=%v", ok, err)
	}

	tx3, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		_ = tx2.Abort()
		t.Fatalf("begin tx3: %v", err)
	}
	if m, chg, err := tx3.StageReadCommittedRebase("acct", []byte("A"), rebaseAddDelta(7, 0, nil)); err != nil || !m || !chg {
		_ = tx2.Abort()
		_ = tx3.Abort()
		t.Fatalf("tx3 StageReadCommittedRebase A: m=%v chg=%v err=%v", m, chg, err)
	}

	// tx1 commits a transactional write to A, advancing documentGeneration.
	tx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		_ = tx2.Abort()
		_ = tx3.Abort()
		t.Fatalf("begin tx1: %v", err)
	}
	if ok, err := tx1.Replace("acct", []byte("A"), []byte(`{"balance":100}`)); err != nil || !ok {
		_ = tx1.Abort()
		_ = tx2.Abort()
		_ = tx3.Abort()
		t.Fatalf("tx1 Replace A: ok=%v err=%v", ok, err)
	}
	if err := tx1.Commit(ctx); err != nil {
		_ = tx2.Abort()
		_ = tx3.Abort()
		t.Fatalf("tx1 Commit: %v", err)
	}

	// (b1) tx2 touches disjoint key B -> per-key txnKeyVerShard proves ver(B) <= baseSeq -> 0 live reads.
	resetCommitLiveReadCounters()
	if err := tx2.Commit(ctx); err != nil {
		_ = tx3.Abort()
		t.Fatalf("tx2 Commit: %v", err)
	}
	if got := txnCommitLiveReadsPerformed.Load(); got != 0 {
		t.Fatalf("tx2 disjoint commit live reads performed=%d, want 0 (skipped=%d)", got, txnCommitLiveReadsSkipped.Load())
	}
	if got := mustGetRebaseBalance(t, col, "B"); got != 25 {
		t.Fatalf("B balance=%d, want 25", got)
	}

	// (b2) tx3 rebases dirty key A -> 1 live read to fetch A's updated doc (100 -> 107).
	resetCommitLiveReadCounters()
	if err := tx3.Commit(ctx); err != nil {
		t.Fatalf("tx3 Commit: %v", err)
	}
	if got := txnCommitLiveReadsPerformed.Load(); got != 1 {
		t.Fatalf("tx3 dirty rebase live reads performed=%d, want 1 (skipped=%d)", got, txnCommitLiveReadsSkipped.Load())
	}
	if got := mustGetRebaseBalance(t, col, "A"); got != 107 {
		t.Fatalf("A balance=%d, want 107", got)
	}
}

func TestNonTxnWriteDuringOpenTxn_DetectsConflictAndRebaseLiveFetch(t *testing.T) {
	ctx := context.Background()
	_, mgr, col := openTxnELRTestDBAt(t, t.TempDir(), "nontxn", true)
	if _, err := col.Insert([]byte("B"), []byte(`{"balance":10}`)); err != nil {
		t.Fatalf("seed B: %v", err)
	}

	// Case 1: Non-rebase write under SI vs concurrent non-txn Replace -> ErrTxnConflict.
	t.Run("replace_conflict_si", func(t *testing.T) {
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationRepeatableRead, TrackReadSet: true})
		if err != nil {
			t.Fatalf("begin: %v", err)
		}
		if _, found, err := tx.GetInto("nontxn", []byte("B"), nil); err != nil || !found {
			_ = tx.Abort()
			t.Fatalf("tx.GetInto B: found=%v err=%v", found, err)
		}
		if ok, err := tx.Replace("nontxn", []byte("B"), []byte(`{"balance":11}`)); err != nil || !ok {
			_ = tx.Abort()
			t.Fatalf("tx.Replace B: ok=%v err=%v", ok, err)
		}
		if ok, err := col.Replace([]byte("B"), []byte(`{"balance":50}`)); err != nil || !ok {
			_ = tx.Abort()
			t.Fatalf("col.Replace B: ok=%v err=%v", ok, err)
		}
		resetCommitLiveReadCounters()
		err = tx.Commit(ctx)
		if !errors.Is(err, ErrTxnConflict) {
			t.Fatalf("Commit err=%v, want ErrTxnConflict", err)
		}
		if got := txnCommitLiveReadsPerformed.Load(); got == 0 {
			t.Fatalf("expected non-txn seqlock fallback live read, got 0")
		}
	})

	// Case 2: Non-txn UpdateBatch vs concurrent READ COMMITTED rebase -> live-fetched rebase (80 + 5 = 85).
	t.Run("update_batch_rebase_live_fetch", func(t *testing.T) {
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin: %v", err)
		}
		if m, chg, err := tx.StageReadCommittedRebase("nontxn", []byte("B"), rebaseAddDelta(5, 0, nil)); err != nil || !m || !chg {
			_ = tx.Abort()
			t.Fatalf("stage rebase: m=%v chg=%v err=%v", m, chg, err)
		}
		res, err := col.UpdateBatch([]UpdateBatchItem{{
			DocumentID: []byte("B"),
			Update: func(cur []byte) ([]byte, bool, error) {
				return []byte(`{"balance":80}`), true, nil
			},
		}})
		if err != nil || len(res) != 1 || !res[0].Modified {
			_ = tx.Abort()
			t.Fatalf("col.UpdateBatch B: res=%+v err=%v", res, err)
		}
		resetCommitLiveReadCounters()
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("Commit rebase: %v", err)
		}
		if got := txnCommitLiveReadsPerformed.Load(); got != 1 {
			t.Fatalf("expected 1 live read for rebase after non-txn UpdateBatch, got %d", got)
		}
		if got := mustGetRebaseBalance(t, col, "B"); got != 85 {
			t.Fatalf("B balance=%d, want 85", got)
		}
	})

	// Case 3: Non-txn InsertBatch (bulk) on new key X vs open tx reading missing X under SI -> ErrTxnConflict.
	t.Run("bulk_insert_conflict_si", func(t *testing.T) {
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationRepeatableRead, TrackReadSet: true})
		if err != nil {
			t.Fatalf("begin: %v", err)
		}
		if _, found, err := tx.GetInto("nontxn", []byte("X"), nil); err != nil || found {
			_ = tx.Abort()
			t.Fatalf("tx.GetInto X: found=%v err=%v", found, err)
		}
		if _, err := tx.Insert("nontxn", []byte("W"), []byte(`{"balance":1}`)); err != nil {
			_ = tx.Abort()
			t.Fatalf("tx.Insert W: %v", err)
		}
		if _, err := col.InsertBatch([][]byte{[]byte("X"), []byte("Y")}, [][]byte{[]byte(`{"balance":9}`), []byte(`{"balance":10}`)}); err != nil {
			_ = tx.Abort()
			t.Fatalf("col.InsertBatch: %v", err)
		}
		err = tx.Commit(ctx)
		if !errors.Is(err, ErrTxnConflict) {
			t.Fatalf("Commit err=%v, want ErrTxnConflict", err)
		}
	})

	// Case 4: RefreshSnapshot epoch anchoring — non-txn write after tx read/write at E0
	// must NOT be masked after RefreshSnapshot() advances tx.nativeCapture to E1.
	t.Run("refresh_snapshot_epoch_anchor", func(t *testing.T) {
		if _, err := col.Insert([]byte("E"), []byte(`{"balance":10}`)); err != nil {
			t.Fatalf("seed E: %v", err)
		}
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted, TrackReadSet: true})
		if err != nil {
			t.Fatalf("begin: %v", err)
		}
		if _, found, err := tx.GetInto("nontxn", []byte("E"), nil); err != nil || !found {
			_ = tx.Abort()
			t.Fatalf("tx.GetInto E: found=%v err=%v", found, err)
		}
		if ok, err := col.Replace([]byte("E"), []byte(`{"balance":77}`)); err != nil || !ok {
			_ = tx.Abort()
			t.Fatalf("col.Replace E: ok=%v err=%v", ok, err)
		}
		if err := tx.RefreshSnapshot(); err != nil {
			_ = tx.Abort()
			t.Fatalf("RefreshSnapshot: %v", err)
		}
		if _, err := tx.Insert("nontxn", []byte("F"), []byte(`{"balance":1}`)); err != nil {
			_ = tx.Abort()
			t.Fatalf("tx.Insert F: %v", err)
		}
		if ok, err := tx.Replace("nontxn", []byte("E"), []byte(`{"balance":11}`)); err != nil || !ok {
			_ = tx.Abort()
			t.Fatalf("tx.Replace E: ok=%v err=%v", ok, err)
		}
		resetCommitLiveReadCounters()
		err = tx.Commit(ctx)
		if !errors.Is(err, ErrTxnConflict) {
			t.Fatalf("Commit after RefreshSnapshot err=%v, want ErrTxnConflict", err)
		}
		if got := txnCommitLiveReadsPerformed.Load(); got == 0 {
			t.Fatalf("expected non-txn seqlock fallback live read after RefreshSnapshot, got 0")
		}
	})
}

func TestCommitNativeLocked_SIWriteSkewInNtxCommitWindowCaughtWithoutLiveRead(t *testing.T) {
	ctx := context.Background()
	_, mgr, col := openTxnELRTestDBAt(t, t.TempDir(), "skew", true)
	if _, err := col.Insert([]byte("R"), []byte(`{"balance":100}`)); err != nil {
		t.Fatalf("seed R: %v", err)
	}
	if _, err := col.Insert([]byte("W"), []byte(`{"balance":100}`)); err != nil {
		t.Fatalf("seed W: %v", err)
	}

	tx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationRepeatableRead, TrackReadSet: true})
	if err != nil {
		t.Fatalf("begin tx1: %v", err)
	}
	// tx1 reads R (read-only tracked key in st.reads) and writes W.
	if _, found, err := tx1.GetInto("skew", []byte("R"), nil); err != nil || !found {
		_ = tx1.Abort()
		t.Fatalf("tx1.GetInto R: found=%v err=%v", found, err)
	}
	if ok, err := tx1.Replace("skew", []byte("W"), []byte(`{"balance":101}`)); err != nil || !ok {
		_ = tx1.Abort()
		t.Fatalf("tx1.Replace W: ok=%v err=%v", ok, err)
	}

	// Inject a concurrent transaction committing a write to read-only tracked key R
	// after tx1's ntx opened (and Step 3 skipped R's GetFromInto via TrackReadKeyDependency)
	// and before tx1's ntx.Commit() installs logically.
	var hookFired atomic.Bool
	var writerErr error
	tx1.ensureColdLocked().beforeNativeCommit = func() {
		hookFired.Store(true)
		tx2, berr := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationRepeatableRead})
		if berr != nil {
			writerErr = berr
			return
		}
		if ok, uerr := tx2.Replace("skew", []byte("R"), []byte(`{"balance":200}`)); uerr != nil || !ok {
			_ = tx2.Abort()
			writerErr = fmt.Errorf("tx2.Replace R: ok=%v err=%v", ok, uerr)
			return
		}
		writerErr = tx2.Commit(ctx)
	}

	resetCommitLiveReadCounters()
	err = tx1.Commit(ctx)
	if !hookFired.Load() {
		t.Fatalf("beforeNativeCommit hook did not fire")
	}
	if writerErr != nil {
		t.Fatalf("concurrent writer tx2 failed: %v", writerErr)
	}
	if !errors.Is(err, ErrTxnConflict) {
		t.Fatalf("tx1 Commit err=%v, want ErrTxnConflict (write skew caught via TrackReadKeyDependency)", err)
	}
	if got := txnCommitLiveReadsPerformed.Load(); got != 0 {
		t.Fatalf("expected 0 live reads on tx1 (R skipped via TrackReadKeyDependency), got %d", got)
	}
	if got := mustGetRebaseBalance(t, col, "R"); got != 200 {
		t.Fatalf("R balance=%d, want 200", got)
	}
	if got := mustGetRebaseBalance(t, col, "W"); got != 100 {
		t.Fatalf("W balance=%d, want 100 (tx1 aborted)", got)
	}
}

func TestCommitNativeLocked_ChangeStreamOldDocPreservedOnFastPathRebase(t *testing.T) {
	ctx := context.Background()
	_, mgr, col := openTxnELRTestDBAt(t, t.TempDir(), "cs_rebase", true)
	origDoc := []byte(`{"balance":40}`)
	if _, err := col.Insert([]byte("k1"), origDoc); err != nil {
		t.Fatalf("seed k1: %v", err)
	}

	cs, err := mgr.Watch(ctx, WatchOptions{Collection: "cs_rebase"})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer func() { _ = cs.Close() }()

	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	if m, chg, err := tx.StageReadCommittedRebase("cs_rebase", []byte("k1"), rebaseAddDelta(2, 0, nil)); err != nil || !m || !chg {
		_ = tx.Abort()
		t.Fatalf("StageReadCommittedRebase: m=%v chg=%v err=%v", m, chg, err)
	}

	resetCommitLiveReadCounters()
	tx.mu.Lock()
	st := tx.lookupColLocked("cs_rebase")
	w, _ := st.staged.getWriteString("k1")
	if !bytes.Equal(w.rebaseInput, origDoc) {
		tx.mu.Unlock()
		_ = tx.Abort()
		t.Fatalf("w.rebaseInput=%q, want %q", w.rebaseInput, origDoc)
	}
	tx.mu.Unlock()

	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if got := txnCommitLiveReadsPerformed.Load(); got != 0 {
		t.Fatalf("fast-path rebase with ChangeStream performed %d live reads, want 0", got)
	}
	ev := nextChangeEventWithTimeout(t, cs, 2*time.Second)
	if ev.OperationType != ChangeOpUpdate || string(ev.DocumentID) != "k1" {
		t.Fatalf("unexpected change event: %+v", ev)
	}
	if got := mustGetRebaseBalance(t, col, "k1"); got != 42 {
		t.Fatalf("k1 balance=%d, want 42", got)
	}
}

func TestNonTxnWriteDuringOpenTxn_RaftSourceAndMultiManager(t *testing.T) {
	ctx := context.Background()
	pubDB, mgr1, col1 := openTxnELRTestDBAt(t, t.TempDir(), "multi_mgr", true)
	backend, err := pubDB.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	if _, err := col1.Insert([]byte("B"), []byte(`{"balance":10}`)); err != nil {
		t.Fatalf("seed B: %v", err)
	}

	// (a) Calling OpenCollectionForRaftSourceV1 must NOT overwrite/blind mgr1's
	// non-txn primary write seqlock registration.
	t.Run("raft_source_does_not_blind_primary_manager", func(t *testing.T) {
		raftCol, err := OpenCollectionForRaftSourceV1(backend, "multi_mgr")
		if err != nil {
			t.Fatalf("OpenCollectionForRaftSourceV1: %v", err)
		}
		if raftCol == nil {
			t.Fatalf("OpenCollectionForRaftSourceV1 returned nil collection")
		}
		tx, err := mgr1.BeginTransaction(TransactionOptions{Isolation: IsolationRepeatableRead, TrackReadSet: true})
		if err != nil {
			t.Fatalf("mgr1 BeginTransaction: %v", err)
		}
		if _, found, err := tx.GetInto("multi_mgr", []byte("B"), nil); err != nil || !found {
			_ = tx.Abort()
			t.Fatalf("tx.GetInto B: found=%v err=%v", found, err)
		}
		if ok, err := tx.Replace("multi_mgr", []byte("B"), []byte(`{"balance":11}`)); err != nil || !ok {
			_ = tx.Abort()
			t.Fatalf("tx.Replace B: ok=%v err=%v", ok, err)
		}
		if ok, err := col1.Replace([]byte("B"), []byte(`{"balance":55}`)); err != nil || !ok {
			_ = tx.Abort()
			t.Fatalf("col1.Replace B: ok=%v err=%v", ok, err)
		}
		resetCommitLiveReadCounters()
		err = tx.Commit(ctx)
		if !errors.Is(err, ErrTxnConflict) {
			t.Fatalf("Commit err=%v, want ErrTxnConflict", err)
		}
		if got := txnCommitLiveReadsPerformed.Load(); got == 0 {
			t.Fatalf("expected non-txn seqlock fallback live read after OpenCollectionForRaftSourceV1, got 0")
		}
	})

	// (b) A 2nd CollectionManager on the same DB committing an MVCC Transaction
	// only updates its own txnCommitShards, so it must bump mgr1's non-txn seqlock.
	t.Run("second_manager_mvcc_commit_caught_by_mgr1", func(t *testing.T) {
		mgr2 := NewCollectionManager(backend)
		t.Cleanup(func() {
			if cerr := mgr2.Close(); cerr != nil {
				t.Errorf("close mgr2: %v", cerr)
			}
		})
		tx1, err := mgr1.BeginTransaction(TransactionOptions{Isolation: IsolationRepeatableRead, TrackReadSet: true})
		if err != nil {
			t.Fatalf("mgr1 BeginTransaction: %v", err)
		}
		if _, found, err := tx1.GetInto("multi_mgr", []byte("B"), nil); err != nil || !found {
			_ = tx1.Abort()
			t.Fatalf("tx1.GetInto B: found=%v err=%v", found, err)
		}
		if ok, err := tx1.Replace("multi_mgr", []byte("B"), []byte(`{"balance":56}`)); err != nil || !ok {
			_ = tx1.Abort()
			t.Fatalf("tx1.Replace B: ok=%v err=%v", ok, err)
		}

		tx2, err := mgr2.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			_ = tx1.Abort()
			t.Fatalf("mgr2 BeginTransaction: %v", err)
		}
		if ok, err := tx2.Replace("multi_mgr", []byte("B"), []byte(`{"balance":99}`)); err != nil || !ok {
			_ = tx1.Abort()
			_ = tx2.Abort()
			t.Fatalf("tx2.Replace B: ok=%v err=%v", ok, err)
		}
		if err := tx2.Commit(ctx); err != nil {
			_ = tx1.Abort()
			t.Fatalf("tx2.Commit: %v", err)
		}

		resetCommitLiveReadCounters()
		err = tx1.Commit(ctx)
		if !errors.Is(err, ErrTxnConflict) {
			t.Fatalf("tx1 Commit err=%v, want ErrTxnConflict after mgr2 MVCC commit", err)
		}
		if got := txnCommitLiveReadsPerformed.Load(); got == 0 {
			t.Fatalf("expected non-txn seqlock fallback live read after mgr2 MVCC commit, got 0")
		}
		if got := mustGetRebaseBalance(t, col1, "B"); got != 99 {
			t.Fatalf("B balance=%d, want 99", got)
		}
	})
}

func TestRollbackToSavepoint_RestoresSnapNonTxnWhenNotExistedInSnap(t *testing.T) {
	for _, tc := range []struct {
		name          string
		existedInSnap bool
		stagedCreated bool
		hasWrites     bool
	}{
		{name: "not_existed_in_snap", existedInSnap: false, stagedCreated: true},
		{name: "zero_snap_native_incarnation", existedInSnap: true, hasWrites: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, mgr, _ := openTxnELRTestDBAt(t, t.TempDir(), "sp_anchor", true)
			tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
			if err != nil {
				t.Fatalf("BeginTransaction: %v", err)
			}
			defer func() { _ = tx.Abort() }()

			tx.mu.Lock()
			st := getTxnCollectionState()
			st.name = "phantom_col"
			st.existedInSnap = tc.existedInSnap
			st.stagedCreated = tc.stagedCreated
			st.hasWrites = tc.hasWrites
			st.nativeIncarnation = 0
			wantToken := encodeSnapNonTxnCleanToken(11, 11, true)
			st.snapNonTxnCleanToken = wantToken
			st.snapNonTxnDocGen = 7
			st.snapNonTxnDocGenSet = true
			tx.setColLocked("phantom_col", st)
			tx.mu.Unlock()

			if err := tx.Savepoint("sp1"); err != nil {
				t.Fatalf("Savepoint: %v", err)
			}

			tx.mu.Lock()
			st.snapNonTxnCleanToken = encodeSnapNonTxnCleanToken(29, 30, false)
			st.snapNonTxnDocGen = 42
			st.snapNonTxnDocGenSet = false
			tx.mu.Unlock()

			if err := tx.RollbackToSavepoint("sp1"); err != nil {
				t.Fatalf("RollbackToSavepoint: %v", err)
			}

			tx.mu.Lock()
			got := tx.lookupColLocked("phantom_col")
			tx.mu.Unlock()
			if got == nil {
				t.Fatalf("expected phantom_col state after rollback")
			}
			if got.snapNonTxnCleanToken != wantToken || got.snapNonTxnDocGen != 7 || !got.snapNonTxnDocGenSet {
				t.Fatalf("snapNonTxn not restored for %s: token=%d (want %d) docGen=%d docGenSet=%v",
					tc.name, got.snapNonTxnCleanToken, wantToken, got.snapNonTxnDocGen, got.snapNonTxnDocGenSet)
			}
		})
	}
}

func BenchmarkTxnCommitNative_Uncontended256(b *testing.B) {
	benchmarkTxnCommitNativeUncontended(b, 256)
}

func BenchmarkTxnCommitNative_Uncontended4096(b *testing.B) {
	benchmarkTxnCommitNativeUncontended(b, 4096)
}

func benchmarkTxnCommitNativeUncontended(b *testing.B, batchSize int) {
	ctx := context.Background()
	_, mgr, col := openTxnELRTestDBAt(b, b.TempDir(), "bench_u", true)
	ids := make([][]byte, batchSize)
	initDocs := make([][]byte, batchSize)
	updDocs := make([][]byte, batchSize)
	for i := 0; i < batchSize; i++ {
		ids[i] = []byte(fmt.Sprintf("k%06d", i))
		initDocs[i] = []byte(`{"balance":100}`)
		updDocs[i] = []byte(`{"balance":101}`)
	}
	if _, err := col.InsertBatch(ids, initDocs); err != nil {
		b.Fatalf("seed: %v", err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			b.Fatalf("begin: %v", err)
		}
		for i := 0; i < batchSize; i++ {
			if ok, err := tx.Replace("bench_u", ids[i], updDocs[i]); err != nil || !ok {
				_ = tx.Abort()
				b.Fatalf("replace %d: ok=%v err=%v", i, ok, err)
			}
		}
		if err := tx.Commit(ctx); err != nil {
			b.Fatalf("commit: %v", err)
		}
		initDocs, updDocs = updDocs, initDocs
	}
}

func BenchmarkTxnCommitNative_DisjointC16(b *testing.B) {
	const workers = 16
	const opsPerTx = 16
	ctx := context.Background()
	_, mgr, col := openTxnELRTestDBAt(b, b.TempDir(), "bench_c16", true)
	workerIDs := make([][][]byte, workers)
	for w := 0; w < workers; w++ {
		workerIDs[w] = make([][]byte, opsPerTx)
		docs := make([][]byte, opsPerTx)
		for i := 0; i < opsPerTx; i++ {
			workerIDs[w][i] = []byte(fmt.Sprintf("w%02d_k%04d", w, i))
			docs[i] = []byte(`{"balance":1}`)
		}
		if _, err := col.InsertBatch(workerIDs[w], docs); err != nil {
			b.Fatalf("seed w=%d: %v", w, err)
		}
	}
	docA := []byte(`{"balance":2}`)
	docB := []byte(`{"balance":3}`)
	var idx atomic.Int64
	b.ReportAllocs()
	b.ResetTimer()
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		w := w
		go func() {
			defer wg.Done()
			ids := workerIDs[w]
			flip := false
			for {
				if idx.Add(1) > int64(b.N) {
					return
				}
				doc := docA
				if flip {
					doc = docB
				}
				flip = !flip
				tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
				if err != nil {
					b.Errorf("begin: %v", err)
					return
				}
				for i := 0; i < opsPerTx; i++ {
					if ok, err := tx.Replace("bench_c16", ids[i], doc); err != nil || !ok {
						_ = tx.Abort()
						b.Errorf("replace: ok=%v err=%v", ok, err)
						return
					}
				}
				if err := tx.Commit(ctx); err != nil {
					b.Errorf("commit: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()
}
