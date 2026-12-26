package collections

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
)

func TestTxnReadCommittedRefreshFastPath_SkipsRedundantCapture(t *testing.T) {
	_, mgr, _ := openTxnELRTestDBAt(t, t.TempDir(), "rc_fastpath", true)
	elrMustSeedBalance(t, mgr, "rc_fastpath", "k1", 10)

	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("begin rc txn: %v", err)
	}
	defer func() { _ = tx.Abort() }()

	// Brand-new RC transaction with no concurrent commits skips redundant capture.
	origCap := tx.nativeCapture
	if origCap == nil {
		t.Fatalf("expected non-nil nativeCapture on native RC transaction")
	}
	if err := tx.RefreshSnapshot(); err != nil {
		t.Fatalf("initial RefreshSnapshot: %v", err)
	}
	if tx.nativeCapture != origCap {
		t.Fatalf("expected RefreshSnapshot fast-path to keep original nativeCapture when unchanged")
	}

	// After reading a document with still no concurrent commits, still skips.
	raw, err := tx.Get("rc_fastpath", []byte("k1"))
	if err != nil {
		t.Fatalf("get k1: %v", err)
	}
	var got elrAccount
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if got.Balance != 10 {
		t.Fatalf("got balance %d, want 10", got.Balance)
	}
	if err := tx.RefreshSnapshot(); err != nil {
		t.Fatalf("second RefreshSnapshot: %v", err)
	}
	if tx.nativeCapture != origCap {
		t.Fatalf("expected RefreshSnapshot fast-path to skip capture after read with no commits")
	}
}

func TestTxnReadCommittedRefreshFastPath_ObservesConcurrentCommit(t *testing.T) {
	_, mgr, _ := openTxnELRTestDBAt(t, t.TempDir(), "rc_commit", true)
	elrMustSeedBalance(t, mgr, "rc_commit", "k1", 100)

	rc, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("begin rc txn: %v", err)
	}
	defer func() { _ = rc.Abort() }()

	origCap := rc.nativeCapture
	origState := origCap.State()
	origLogicalSeq := origCap.LogicalSequence()
	raw, err := rc.Get("rc_commit", []byte("k1"))
	if err != nil {
		t.Fatalf("initial get: %v", err)
	}
	var acc elrAccount
	if err := json.Unmarshal(raw, &acc); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if acc.Balance != 100 {
		t.Fatalf("initial balance=%d want 100", acc.Balance)
	}

	// Commit a concurrent transaction modifying k1.
	w, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("begin writer: %v", err)
	}
	if _, err := w.Replace("rc_commit", []byte("k1"), []byte(`{"balance":250}`)); err != nil {
		_ = w.Abort()
		t.Fatalf("writer replace: %v", err)
	}
	if err := w.Commit(context.Background()); err != nil {
		t.Fatalf("writer commit: %v", err)
	}

	// RefreshSnapshot must NOT take the fast-path skip and must observe 250.
	// With in-place cut refresh (#1544/#1545), rc.nativeCapture may be refreshed
	// in place, so verify the underlying captured state/logical sequence advanced.
	if err := rc.RefreshSnapshot(); err != nil {
		t.Fatalf("RefreshSnapshot after commit: %v", err)
	}
	if rc.nativeCapture.State() == origState && rc.nativeCapture.LogicalSequence() == origLogicalSeq {
		t.Fatalf("expected RefreshSnapshot to advance nativeCapture cut after concurrent commit")
	}
	raw, err = rc.Get("rc_commit", []byte("k1"))
	if err != nil {
		t.Fatalf("post-refresh get: %v", err)
	}
	if err := json.Unmarshal(raw, &acc); err != nil {
		t.Fatalf("unmarshal post-refresh: %v", err)
	}
	if acc.Balance != 250 {
		t.Fatalf("post-refresh balance=%d want 250", acc.Balance)
	}

	// Subsequent refresh with no further commits takes the fast-path again.
	afterCap := rc.nativeCapture
	afterState := afterCap.State()
	afterLogicalSeq := afterCap.LogicalSequence()
	if err := rc.RefreshSnapshot(); err != nil {
		t.Fatalf("third RefreshSnapshot: %v", err)
	}
	if rc.nativeCapture != afterCap || rc.nativeCapture.State() != afterState || rc.nativeCapture.LogicalSequence() != afterLogicalSeq {
		t.Fatalf("expected RefreshSnapshot fast-path after settling")
	}
}

func TestTxnReadCommittedRefreshFastPath_ObservesDirectWrite(t *testing.T) {
	_, mgr, col := openTxnELRTestDBAt(t, t.TempDir(), "rc_direct", true)
	elrMustSeedBalance(t, mgr, "rc_direct", "k1", 42)

	rc, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("begin rc txn: %v", err)
	}
	defer func() { _ = rc.Abort() }()

	origCap := rc.nativeCapture
	origState := origCap.State()
	origLogicalSeq := origCap.LogicalSequence()
	seqBefore := mgr.txnSeq.Load()
	if _, err := rc.Get("rc_direct", []byte("k1")); err != nil {
		t.Fatalf("initial get: %v", err)
	}

	// Perform a direct non-transactional write (does not increment mgr.txnSeq).
	if _, _, err := col.Update([]byte("k1"), func([]byte) ([]byte, bool, error) {
		return []byte(`{"balance":99}`), true, nil
	}); err != nil {
		t.Fatalf("direct update: %v", err)
	}
	if mgr.txnSeq.Load() != seqBefore {
		t.Fatalf("expected direct Update not to bump txnSeq (got %d vs %d)", mgr.txnSeq.Load(), seqBefore)
	}

	// RefreshSnapshot must detect the new semantic root set pointer and refresh
	// (either in-place via BeginRefreshNativeCut or via a fresh capture).
	if err := rc.RefreshSnapshot(); err != nil {
		t.Fatalf("RefreshSnapshot after direct write: %v", err)
	}
	if rc.nativeCapture.State() == origState && rc.nativeCapture.LogicalSequence() == origLogicalSeq {
		t.Fatalf("expected RefreshSnapshot to advance nativeCapture cut after direct non-tx write")
	}
	raw, err := rc.Get("rc_direct", []byte("k1"))
	if err != nil {
		t.Fatalf("post-refresh get: %v", err)
	}
	var acc elrAccount
	if err := json.Unmarshal(raw, &acc); err != nil {
		t.Fatalf("unmarshal post-refresh: %v", err)
	}
	if acc.Balance != 99 {
		t.Fatalf("post-refresh balance=%d want 99", acc.Balance)
	}
}

func TestTxnReadCommittedRefreshFastPath_SavepointRollbackPrunesStaleBaseline(t *testing.T) {
	_, mgr, _ := openTxnELRTestDBAt(t, t.TempDir(), "rc_sp_prune", true)
	elrMustSeedBalance(t, mgr, "rc_sp_prune", "k1", 10)

	rc, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("begin rc txn: %v", err)
	}
	defer func() { _ = rc.Abort() }()

	if err := rc.Savepoint("sp1"); err != nil {
		t.Fatalf("savepoint: %v", err)
	}
	if _, err := rc.Replace("rc_sp_prune", []byte("k1"), []byte(`{"balance":20}`)); err != nil {
		t.Fatalf("staged replace: %v", err)
	}

	// Concurrent writer commits k1=30 while rc has a staged write to k1.
	w, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("begin writer: %v", err)
	}
	if _, err := w.Replace("rc_sp_prune", []byte("k1"), []byte(`{"balance":30}`)); err != nil {
		_ = w.Abort()
		t.Fatalf("writer replace: %v", err)
	}
	if err := w.Commit(context.Background()); err != nil {
		t.Fatalf("writer commit: %v", err)
	}

	// Refresh retains the old baseline for k1 because the write is still staged.
	if err := rc.RefreshSnapshot(); err != nil {
		t.Fatalf("refresh with staged write: %v", err)
	}

	// Rolling back removes the staged write, leaving the stale baseline until next refresh.
	if err := rc.RollbackToSavepoint("sp1"); err != nil {
		t.Fatalf("rollback to savepoint: %v", err)
	}

	// No intervening commits: RefreshSnapshot must still run full refresh to prune
	// the stale baseline so a subsequent Replace succeeds cleanly on commit.
	if err := rc.RefreshSnapshot(); err != nil {
		t.Fatalf("refresh after rollback: %v", err)
	}
	if _, err := rc.Replace("rc_sp_prune", []byte("k1"), []byte(`{"balance":40}`)); err != nil {
		t.Fatalf("replace after rollback+refresh: %v", err)
	}
	if err := rc.Commit(context.Background()); err != nil {
		t.Fatalf("expected commit to succeed with refreshed baseline, got: %v", err)
	}
}

func TestTxnReadCommittedRefreshFastPath_SavepointRollbackRestoresCurrentMeta(t *testing.T) {
	_, mgr, col := openTxnELRTestDBAt(t, t.TempDir(), "rc_sp_meta", true)
	elrMustSeedBalance(t, mgr, "rc_sp_meta", "k1", 10)

	rc, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("begin rc txn: %v", err)
	}
	defer func() { _ = rc.Abort() }()

	if _, err := rc.Meta("rc_sp_meta"); err != nil {
		t.Fatalf("initial meta: %v", err)
	}
	if err := rc.Savepoint("sp1"); err != nil {
		t.Fatalf("savepoint: %v", err)
	}

	// Concurrently add an index outside the RC transaction.
	if _, err := col.CreateIndex(IndexDefinition{
		Name:  "idx_balance",
		Field: "balance",
	}); err != nil {
		t.Fatalf("create index: %v", err)
	}

	// First refresh picks up the new index in st.meta and nativeCapture.
	if err := rc.RefreshSnapshot(); err != nil {
		t.Fatalf("refresh after CreateIndex: %v", err)
	}
	meta, err := rc.Meta("rc_sp_meta")
	if err != nil {
		t.Fatalf("meta after refresh: %v", err)
	}
	if len(meta.Indexes) != 1 || meta.Indexes[0].Name != "idx_balance" {
		t.Fatalf("expected idx_balance after refresh, got %+v", meta.Indexes)
	}

	// Rollback restores st.meta from the older origMeta without changing nativeCapture.
	if err := rc.RollbackToSavepoint("sp1"); err != nil {
		t.Fatalf("rollback to savepoint: %v", err)
	}

	// Next RefreshSnapshot must bypass the fast path and restore the committed index.
	if err := rc.RefreshSnapshot(); err != nil {
		t.Fatalf("refresh after rollback: %v", err)
	}
	meta, err = rc.Meta("rc_sp_meta")
	if err != nil {
		t.Fatalf("meta after rollback+refresh: %v", err)
	}
	if len(meta.Indexes) != 1 || meta.Indexes[0].Name != "idx_balance" {
		t.Fatalf("expected idx_balance restored after rollback+refresh, got %+v", meta.Indexes)
	}
}

func TestTxnReadCommittedRefreshFastPath_RestoreLastRowLockForcesFullRefresh(t *testing.T) {
	_, mgr, _ := openTxnELRTestDBAt(t, t.TempDir(), "rc_rowlock_restore", true)
	elrMustSeedBalance(t, mgr, "rc_rowlock_restore", "k1", 10)
	elrMustSeedBalance(t, mgr, "rc_rowlock_restore", "k2", 20)

	rc, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("begin rc txn: %v", err)
	}
	defer func() { _ = rc.Abort() }()

	if _, err := rc.LockKey(context.Background(), "rc_rowlock_restore", []byte("k1"), RowLockModeUpdate, false, false); err != nil {
		t.Fatalf("lock k1: %v", err)
	}
	if _, err := rc.LockKey(context.Background(), "rc_rowlock_restore", []byte("k2"), RowLockModeUpdate, false, false); err != nil {
		t.Fatalf("lock k2: %v", err)
	}

	// Releasing one lock while another remains on the same collection does not force full refresh.
	rc.RestoreRowLock("rc_rowlock_restore", []byte("k1"), RowLockModeNone, false)
	if rc.forceFullRefresh {
		t.Fatalf("expected forceFullRefresh=false while k2 lock is still held")
	}

	// Releasing the last lock on the collection forces full refresh on next RefreshSnapshot.
	rc.RestoreRowLock("rc_rowlock_restore", []byte("k2"), RowLockModeNone, false)
	if !rc.forceFullRefresh {
		t.Fatalf("expected forceFullRefresh=true after releasing last lock on collection")
	}
	if err := rc.RefreshSnapshot(); err != nil {
		t.Fatalf("refresh after releasing last lock: %v", err)
	}
	if rc.forceFullRefresh {
		t.Fatalf("expected forceFullRefresh cleared after full refresh")
	}
}

func TestTxnReadCommittedRefreshFastPath_StageReplaceAllDocumentsForcesFullRefresh(t *testing.T) {
	_, mgr, _ := openTxnELRTestDBAt(t, t.TempDir(), "rc_replace_all", true)
	elrMustSeedBalance(t, mgr, "rc_replace_all", "k1", 10)

	rc, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("begin rc txn: %v", err)
	}
	defer func() { _ = rc.Abort() }()

	if err := rc.StageReplaceAllDocuments("rc_replace_all", []DocumentRecord{
		{ID: []byte("k2"), Document: []byte(`{"balance":99}`)},
	}); err != nil {
		t.Fatalf("StageReplaceAllDocuments: %v", err)
	}
	if !rc.forceFullRefresh {
		t.Fatalf("expected forceFullRefresh=true after StageReplaceAllDocuments")
	}
	if err := rc.RefreshSnapshot(); err != nil {
		t.Fatalf("refresh after StageReplaceAllDocuments: %v", err)
	}
	if rc.forceFullRefresh {
		t.Fatalf("expected forceFullRefresh cleared after full refresh")
	}
}

func TestTxnReadCommittedRefreshFastPath_RestoreRowLockAdvancesWatermark(t *testing.T) {
	_, mgr, _ := openTxnELRTestDBAt(t, t.TempDir(), "rc_rowlock_wm", true)
	elrMustSeedBalance(t, mgr, "rc_rowlock_wm", "k1", 10)
	elrMustSeedBalance(t, mgr, "rc_rowlock_wm", "k2", 20)

	rc, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("begin rc txn: %v", err)
	}
	defer func() { _ = rc.Abort() }()

	seq0 := rc.startSeq
	if _, err := rc.LockKey(context.Background(), "rc_rowlock_wm", []byte("k1"), RowLockModeUpdate, false, false); err != nil {
		t.Fatalf("lock k1: %v", err)
	}

	// Concurrent commit on k2 advances txnSeq past seq0.
	w, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("begin writer: %v", err)
	}
	if _, err := w.Replace("rc_rowlock_wm", []byte("k2"), []byte(`{"balance":25}`)); err != nil {
		_ = w.Abort()
		t.Fatalf("writer replace: %v", err)
	}
	if err := w.Commit(context.Background()); err != nil {
		t.Fatalf("writer commit: %v", err)
	}

	if err := rc.RefreshSnapshot(); err != nil {
		t.Fatalf("refresh rc: %v", err)
	}
	if rc.startSeq <= seq0 {
		t.Fatalf("expected startSeq to advance past %d, got %d", seq0, rc.startSeq)
	}
	if got := mgr.minActiveTxnSeq(nil); got != seq0 {
		t.Fatalf("expected minActiveTxnSeq pinned at %d while k1 lock held, got %d", seq0, got)
	}

	// Releasing k1 deletes its old lock-only baseline and must immediately advance the watermark.
	rc.RestoreRowLock("rc_rowlock_wm", []byte("k1"), RowLockModeNone, false)
	if got := mgr.minActiveTxnSeq(nil); got != rc.startSeq {
		t.Fatalf("expected minActiveTxnSeq to advance to %d after releasing k1 lock, got %d", rc.startSeq, got)
	}
	if !rc.forceFullRefresh {
		t.Fatalf("expected forceFullRefresh=true after releasing last lock / old baseline")
	}
}

func TestTxnReadCommittedRefreshFastPath_StagedCreateRollbackPreservesRowLockCount(t *testing.T) {
	_, mgr, _ := openTxnELRTestDBAt(t, t.TempDir(), "rc_sp_lockcnt", true)

	rc, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("begin rc txn: %v", err)
	}
	defer func() { _ = rc.Abort() }()

	if err := rc.Savepoint("sp0"); err != nil {
		t.Fatalf("savepoint: %v", err)
	}
	if err := rc.StageCreateCollection(CollectionMeta{Name: "tmp_col"}); err != nil {
		t.Fatalf("stage create: %v", err)
	}
	if _, err := rc.LockKey(context.Background(), "tmp_col", []byte("k1"), RowLockModeUpdate, false, false); err != nil {
		t.Fatalf("lock tmp_col/k1: %v", err)
	}
	if !rc.hasRowLockOnCollectionLocked("tmp_col") {
		t.Fatalf("expected row lock count > 0 for tmp_col")
	}

	// Roll back staged create, deleting txnCollectionState for tmp_col while the lock remains held.
	if err := rc.RollbackToSavepoint("sp0"); err != nil {
		t.Fatalf("rollback to savepoint: %v", err)
	}
	if _, exists := rc.collections["tmp_col"]; exists {
		t.Fatalf("expected txnCollectionState for tmp_col removed by rollback")
	}
	if !rc.hasRowLockOnCollectionLocked("tmp_col") {
		t.Fatalf("expected row lock count preserved after rollback removed txnCollectionState")
	}

	// Releasing the lock must drop the count to 0 cleanly and force a full refresh.
	if err := rc.RefreshSnapshot(); err != nil {
		t.Fatalf("refresh: %v", err)
	}
	rc.RestoreRowLock("tmp_col", []byte("k1"), RowLockModeNone, false)
	if rc.hasRowLockOnCollectionLocked("tmp_col") {
		t.Fatalf("expected row lock count == 0 after releasing tmp_col/k1")
	}
	if !rc.forceFullRefresh {
		t.Fatalf("expected forceFullRefresh=true after releasing last lock on tmp_col")
	}
}

func TestTxnReadCommittedRefreshFastPath_SavepointDropPreservesBaseline(t *testing.T) {
	_, mgr, _ := openTxnELRTestDBAt(t, t.TempDir(), "rc_sp_drop", true)
	elrMustSeedBalance(t, mgr, "rc_sp_drop", "k1", 10)
	elrMustSeedBalance(t, mgr, "rc_sp_drop", "k2", 20)

	rc, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("begin rc txn: %v", err)
	}
	defer func() { _ = rc.Abort() }()

	if _, err := rc.Replace("rc_sp_drop", []byte("k1"), []byte(`{"balance":15}`)); err != nil {
		t.Fatalf("replace k1: %v", err)
	}
	if err := rc.Savepoint("sp1"); err != nil {
		t.Fatalf("savepoint: %v", err)
	}
	if err := rc.StageDropCollection("rc_sp_drop"); err != nil {
		t.Fatalf("stage drop: %v", err)
	}

	// Unrelated commit forces a full refresh while k1's write lives only in sp1.
	w, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("begin writer: %v", err)
	}
	if _, err := w.Replace("rc_sp_drop", []byte("k2"), []byte(`{"balance":25}`)); err != nil {
		_ = w.Abort()
		t.Fatalf("writer replace: %v", err)
	}
	if err := w.Commit(context.Background()); err != nil {
		t.Fatalf("writer commit: %v", err)
	}

	if err := rc.RefreshSnapshot(); err != nil {
		t.Fatalf("refresh after drop+commit: %v", err)
	}
	if err := rc.RollbackToSavepoint("sp1"); err != nil {
		t.Fatalf("rollback to savepoint: %v", err)
	}
	if err := rc.Commit(context.Background()); err != nil {
		t.Fatalf("expected commit to succeed with preserved savepoint baseline, got: %v", err)
	}
}

func TestTxnReadCommittedRefreshFastPath_ReleaseSavepointAdvancesWatermark(t *testing.T) {
	_, mgr, _ := openTxnELRTestDBAt(t, t.TempDir(), "rc_sp_rel_wm", true)
	elrMustSeedBalance(t, mgr, "rc_sp_rel_wm", "k1", 10)
	elrMustSeedBalance(t, mgr, "rc_sp_rel_wm", "k2", 20)

	rc, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("begin rc txn: %v", err)
	}
	defer func() { _ = rc.Abort() }()

	seq0 := rc.startSeq
	if _, err := rc.Replace("rc_sp_rel_wm", []byte("k1"), []byte(`{"balance":15}`)); err != nil {
		t.Fatalf("replace k1: %v", err)
	}
	if err := rc.Savepoint("sp1"); err != nil {
		t.Fatalf("savepoint: %v", err)
	}
	if err := rc.StageDropCollection("rc_sp_rel_wm"); err != nil {
		t.Fatalf("stage drop: %v", err)
	}

	// Unrelated commit advances txnSeq past seq0.
	w, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("begin writer: %v", err)
	}
	if _, err := w.Replace("rc_sp_rel_wm", []byte("k2"), []byte(`{"balance":25}`)); err != nil {
		_ = w.Abort()
		t.Fatalf("writer replace: %v", err)
	}
	if err := w.Commit(context.Background()); err != nil {
		t.Fatalf("writer commit: %v", err)
	}

	// Refresh prunes k1 from active state, while sp1 still pins seq0.
	if err := rc.RefreshSnapshot(); err != nil {
		t.Fatalf("refresh rc: %v", err)
	}
	if rc.startSeq <= seq0 {
		t.Fatalf("expected startSeq to advance past %d, got %d", seq0, rc.startSeq)
	}
	if got := mgr.minActiveTxnSeq(nil); got != seq0 {
		t.Fatalf("expected minActiveTxnSeq pinned at %d by sp1, got %d", seq0, got)
	}

	// Releasing sp1 immediately advances the pruning watermark without another refresh/commit.
	if err := rc.ReleaseSavepoint("sp1"); err != nil {
		t.Fatalf("release savepoint: %v", err)
	}
	if got := mgr.minActiveTxnSeq(nil); got != rc.startSeq {
		t.Fatalf("expected minActiveTxnSeq to advance to %d after ReleaseSavepoint, got %d", rc.startSeq, got)
	}
}

func TestTxnReadCommittedRefreshFastPath_SavepointRestoresNativeIdentityOnRecreate(t *testing.T) {
	_, mgr, _ := openTxnELRTestDBAt(t, t.TempDir(), "rc_sp_recreate", true)

	rc, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("begin rc txn: %v", err)
	}
	defer func() { _ = rc.Abort() }()

	if _, err := rc.Insert("rc_sp_recreate", []byte("k1"), []byte(`{"balance":10}`)); err != nil {
		t.Fatalf("insert k1: %v", err)
	}
	if err := rc.Savepoint("sp1"); err != nil {
		t.Fatalf("savepoint: %v", err)
	}
	if err := rc.StageReplaceAllDocuments("rc_sp_recreate", nil); err != nil {
		t.Fatalf("stage replace all empty: %v", err)
	}

	// Concurrently drop and recreate the collection.
	if _, err := mgr.DropCollection("rc_sp_recreate"); err != nil {
		t.Fatalf("drop collection: %v", err)
	}
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "rc_sp_recreate"}); err != nil {
		t.Fatalf("recreate collection: %v", err)
	}

	if err := rc.RefreshSnapshot(); err != nil {
		t.Fatalf("refresh after recreate: %v", err)
	}
	if err := rc.RollbackToSavepoint("sp1"); err != nil {
		t.Fatalf("rollback to savepoint: %v", err)
	}
	if err := rc.Commit(context.Background()); !errors.Is(err, ErrTxnConflict) {
		t.Fatalf("expected ErrTxnConflict after concurrent drop+recreate, got: %v", err)
	}

	// Verify the recreated collection remains empty.
	col, err := mgr.OpenCollection("rc_sp_recreate")
	if err != nil {
		t.Fatalf("open recreated collection: %v", err)
	}
	doc, err := col.Get([]byte("k1"))
	if err == nil && doc != nil {
		t.Fatalf("expected recreated collection to remain empty, got %q", string(doc))
	}
}

func TestTxnReadCommittedRefreshFastPath_RollbackOuterDiscardsInnerSavepointWatermark(t *testing.T) {
	_, mgr, _ := openTxnELRTestDBAt(t, t.TempDir(), "rc_sp_outer_wm", true)
	elrMustSeedBalance(t, mgr, "rc_sp_outer_wm", "k1", 10)
	elrMustSeedBalance(t, mgr, "rc_sp_outer_wm", "k2", 20)

	rc, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("begin rc txn: %v", err)
	}
	defer func() { _ = rc.Abort() }()

	if err := rc.Savepoint("outer"); err != nil {
		t.Fatalf("outer savepoint: %v", err)
	}

	seq0 := rc.startSeq
	if _, err := rc.Replace("rc_sp_outer_wm", []byte("k1"), []byte(`{"balance":15}`)); err != nil {
		t.Fatalf("replace k1: %v", err)
	}
	if err := rc.Savepoint("inner"); err != nil {
		t.Fatalf("inner savepoint: %v", err)
	}
	if err := rc.StageDropCollection("rc_sp_outer_wm"); err != nil {
		t.Fatalf("stage drop: %v", err)
	}

	// Unrelated commit advances txnSeq past seq0.
	w, err := mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("begin writer: %v", err)
	}
	if _, err := w.Replace("rc_sp_outer_wm", []byte("k2"), []byte(`{"balance":25}`)); err != nil {
		_ = w.Abort()
		t.Fatalf("writer replace: %v", err)
	}
	if err := w.Commit(context.Background()); err != nil {
		t.Fatalf("writer commit: %v", err)
	}

	if err := rc.RefreshSnapshot(); err != nil {
		t.Fatalf("refresh rc: %v", err)
	}
	if rc.startSeq <= seq0 {
		t.Fatalf("expected startSeq to advance past %d, got %d", seq0, rc.startSeq)
	}
	if got := mgr.minActiveTxnSeq(nil); got != seq0 {
		t.Fatalf("expected minActiveTxnSeq pinned at %d by inner savepoint, got %d", seq0, got)
	}

	// Rolling back to outer discards inner (the sole holder of seq0) and must
	// immediately advance the pruning watermark without waiting for RefreshSnapshot.
	if err := rc.RollbackToSavepoint("outer"); err != nil {
		t.Fatalf("rollback to outer: %v", err)
	}
	if got := mgr.minActiveTxnSeq(nil); got != rc.startSeq {
		t.Fatalf("expected minActiveTxnSeq to advance to %d after rolling back to outer, got %d", rc.startSeq, got)
	}
	if !rc.forceFullRefresh {
		t.Fatalf("expected forceFullRefresh=true after RollbackToSavepoint")
	}
}
