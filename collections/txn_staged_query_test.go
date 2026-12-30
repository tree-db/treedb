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
