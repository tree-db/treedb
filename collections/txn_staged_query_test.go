package collections

import (
	"context"
	"testing"
)

func TestTransactionHasStagedWrite(t *testing.T) {
	var nilTx *Transaction
	if nilTx.HasStagedWrite("docs", []byte("1")) {
		t.Fatal("nil tx reported staged write")
	}

	mgr, col := openLegacyRebaseTestManager(t, "docs")
	if _, err := col.Insert([]byte("k1"), []byte(`{"v":1}`)); err != nil {
		t.Fatalf("Insert: %v", err)
	}

	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	if tx.HasStagedWrite("docs", nil) {
		t.Fatal("empty id reported staged write")
	}
	if tx.HasStagedWrite("docs", []byte("k1")) {
		t.Fatal("unmodified key reported staged write")
	}
	if _, err := tx.Replace("docs", []byte("k1"), []byte(`{"v":2}`)); err != nil {
		_ = tx.Abort()
		t.Fatalf("Replace: %v", err)
	}
	if !tx.HasStagedWrite("docs", []byte("k1")) {
		_ = tx.Abort()
		t.Fatal("replaced key did not report staged write")
	}
	if tx.HasStagedWrite("docs", []byte("k2")) {
		_ = tx.Abort()
		t.Fatal("unrelated key reported staged write")
	}
	if err := tx.Commit(context.Background()); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if tx.HasStagedWrite("docs", []byte("k1")) {
		t.Fatal("closed tx reported staged write")
	}
}

func TestChainedUpdateSetsBatchNeedsRelease(t *testing.T) {
	mgr, col := openLegacyRebaseTestManager(t, "docs")
	id := []byte("k1")
	if _, err := col.Insert(id, []byte(`{"v":10}`)); err != nil {
		t.Fatalf("Insert: %v", err)
	}

	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	var order []string
	var resolvedCalls, cleanupCalls int
	matched, err := tx.StageReadCommittedRebaseBatchIndexedWithAttemptRelease(
		"docs",
		[][]byte{id},
		func(_ int, current []byte) ([]byte, bool, error) {
			return []byte(`{"v":11}`), true, nil
		},
		func(_ int, current []byte) ([]byte, bool, error) {
			return []byte(`{"v":21}`), true, nil
		},
		func() {
			resolvedCalls++
			order = append(order, "resolve")
		},
		func() {
			cleanupCalls++
			order = append(order, "cleanup")
		},
	)
	if err != nil || matched != 1 {
		_ = tx.Abort()
		t.Fatalf("StageReadCommittedRebaseBatchIndexedWithAttemptRelease: matched=%d err=%v", matched, err)
	}

	// Chain a point rebase update on the same row so commit invokes prevBatch.commitFn
	// through the chained closure.
	if _, _, err := tx.StageReadCommittedRebase("docs", id, func(current []byte) ([]byte, bool, error) {
		return []byte(`{"v":12}`), true, nil
	}); err != nil {
		_ = tx.Abort()
		t.Fatalf("StageReadCommittedRebase: %v", err)
	}

	// Force commit-time rebase by committing a concurrent update on id.
	txOther, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		_ = tx.Abort()
		t.Fatalf("BeginTransaction txOther: %v", err)
	}
	if _, err := txOther.Replace("docs", id, []byte(`{"v":20}`)); err != nil {
		_ = txOther.Abort()
		_ = tx.Abort()
		t.Fatalf("txOther Replace: %v", err)
	}
	if err := txOther.Commit(context.Background()); err != nil {
		_ = tx.Abort()
		t.Fatalf("txOther Commit: %v", err)
	}

	if err := tx.Commit(context.Background()); err != nil {
		t.Fatalf("tx Commit: %v", err)
	}
	if resolvedCalls != 1 {
		t.Fatalf("onRebaseResolved calls = %d, want 1", resolvedCalls)
	}
	if cleanupCalls != 1 {
		t.Fatalf("onCommitCleanup calls = %d, want 1", cleanupCalls)
	}
	if len(order) != 2 || order[0] != "resolve" || order[1] != "cleanup" {
		t.Fatalf("callback order = %v, want [resolve cleanup]", order)
	}
}
