package sql

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"

	"treedb.dev/collections"
)

func w9_1436_buildUpdateFromValuesSQL(ids []int, deltas []int64) string {
	var b strings.Builder
	b.Grow(64 + len(ids)*16)
	b.WriteString(`UPDATE accounts SET balance = balance + v.delta FROM (VALUES `)
	for i := range ids {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, "(%d,%d)", ids[i], deltas[i])
	}
	b.WriteString(`) AS v(id, delta) WHERE accounts.id = v.id`)
	return b.String()
}

func TestW9_1436_SQLUpdateFromValuesBatchRebaseParity(t *testing.T) {
	_, _, db := w9_1434_openNativeCOWDB(t)
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, `CREATE TABLE accounts (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL CHECK (balance >= 0), note TEXT, meta JSONB)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	const numAccounts = 32
	for i := 1; i <= numAccounts; i++ {
		if _, err := db.ExecContext(ctx, fmt.Sprintf(`INSERT INTO accounts (id, balance) VALUES (%d, 1000)`, i)); err != nil {
			t.Fatalf("INSERT %d: %v", i, err)
		}
	}

	t.Run("SingleRowStaysOnSinglePath", func(t *testing.T) {
		tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		beforeHits := sqlReadCommittedDeltaRebaseHits.Load()
		beforeBatch := sqlReadCommittedDeltaRebaseBatchHits.Load()
		res, err := tx.ExecContext(ctx, `UPDATE accounts SET balance = balance + 7 WHERE id = 1`)
		if err != nil {
			_ = tx.Rollback()
			t.Fatal(err)
		}
		aff, _ := res.RowsAffected()
		if aff != 1 {
			_ = tx.Rollback()
			t.Fatalf("single-row affected=%d want 1", aff)
		}
		if got := sqlReadCommittedDeltaRebaseHits.Load() - beforeHits; got != 1 {
			_ = tx.Rollback()
			t.Fatalf("single-row deltaRebaseHits delta=%d want 1", got)
		}
		if got := sqlReadCommittedDeltaRebaseBatchHits.Load() - beforeBatch; got != 0 {
			_ = tx.Rollback()
			t.Fatalf("single-row deltaRebaseBatchHits delta=%d want 0", got)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		var bal int64
		if err := db.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 1`).Scan(&bal); err != nil {
			t.Fatal(err)
		}
		if bal != 1007 {
			t.Fatalf("id=1 balance=%d want 1007", bal)
		}
	})

	t.Run("MultiRowActivatesBatchPathAndDuplicateMissingIDs", func(t *testing.T) {
		// Includes duplicate target ID (2 appears twice; PG UPDATE...FROM applies first match),
		// zero-delta no-op row (3 with delta=0), missing IDs (999, 1000), and normal rows.
		ids := []int{2, 3, 4, 2, 999, 5, 1000}
		deltas := []int64{15, 0, 20, 999, 50, 25, 60}
		q := w9_1436_buildUpdateFromValuesSQL(ids, deltas)

		tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		beforeHits := sqlReadCommittedDeltaRebaseHits.Load()
		beforeBatch := sqlReadCommittedDeltaRebaseBatchHits.Load()
		res, err := tx.ExecContext(ctx, q)
		if err != nil {
			_ = tx.Rollback()
			t.Fatal(err)
		}
		aff, _ := res.RowsAffected()
		if aff != 4 {
			_ = tx.Rollback()
			t.Fatalf("affected=%d want 4 (ids 2,3,4,5)", aff)
		}
		if got := sqlReadCommittedDeltaRebaseHits.Load() - beforeHits; got != 1 {
			_ = tx.Rollback()
			t.Fatalf("deltaRebaseHits delta=%d want 1", got)
		}
		if got := sqlReadCommittedDeltaRebaseBatchHits.Load() - beforeBatch; got != 1 {
			_ = tx.Rollback()
			t.Fatalf("deltaRebaseBatchHits delta=%d want 1", got)
		}
		// Chain a second multi-row batch in the same transaction touching overlapping IDs (2, 4, 6).
		q2 := w9_1436_buildUpdateFromValuesSQL([]int{2, 4, 6}, []int64{5, 10, 30})
		res2, err := tx.ExecContext(ctx, q2)
		if err != nil {
			_ = tx.Rollback()
			t.Fatal(err)
		}
		if aff2, _ := res2.RowsAffected(); aff2 != 3 {
			_ = tx.Rollback()
			t.Fatalf("chained affected=%d want 3", aff2)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}

		wantBals := map[int]int64{
			2: 1020, // 1000 + 15 (first match) + 5 (chained)
			3: 1000, // 1000 + 0
			4: 1030, // 1000 + 20 + 10
			5: 1025, // 1000 + 25
			6: 1030, // 1000 + 30
		}
		for id, want := range wantBals {
			var got int64
			if err := db.QueryRowContext(ctx, fmt.Sprintf(`SELECT balance FROM accounts WHERE id = %d`, id)).Scan(&got); err != nil {
				t.Fatalf("SELECT id=%d: %v", id, err)
			}
			if got != want {
				t.Fatalf("id=%d balance=%d want %d", id, got, want)
			}
		}
	})

	t.Run("Overflow22003SavepointRollback", func(t *testing.T) {
		// Seed account 10 near MaxInt64 so delta +10 triggers SQLSTATE 22003 mid-batch.
		if _, err := db.ExecContext(ctx, `UPDATE accounts SET balance = 9223372036854775805 WHERE id = 10`); err != nil {
			t.Fatal(err)
		}
		tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback() }()
		// Establish prior committed/staged change inside tx before failing batch.
		if _, err := tx.ExecContext(ctx, `UPDATE accounts SET balance = balance + 1 WHERE id = 7`); err != nil {
			t.Fatal(err)
		}
		q := w9_1436_buildUpdateFromValuesSQL([]int{8, 9, 10, 11}, []int64{50, 60, 10, 70})
		_, err = tx.ExecContext(ctx, q)
		if err == nil {
			t.Fatal("expected overflow error 22003, got nil")
		}
		var se *SQLStateError
		if !errors.As(err, &se) || se.Code != "22003" {
			t.Fatalf("expected SQLSTATE 22003, got %T (%v)", err, err)
		}
		// Commit tx: prior statement (id=7) must persist, while failed batch rows (8,9,10,11) must be rolled back by savepoint.
		if err := tx.Commit(); err != nil {
			t.Fatalf("Commit after savepoint rollback failed: %v", err)
		}
		for _, tc := range []struct {
			id   int
			want int64
		}{
			{7, 1001},
			{8, 1000},
			{9, 1000},
			{10, 9223372036854775805},
			{11, 1000},
		} {
			var got int64
			if err := db.QueryRowContext(ctx, fmt.Sprintf(`SELECT balance FROM accounts WHERE id = %d`, tc.id)).Scan(&got); err != nil {
				t.Fatal(err)
			}
			if got != tc.want {
				t.Fatalf("post-rollback id=%d balance=%d want %d", tc.id, got, tc.want)
			}
		}
		// Restore account 10.
		if _, err := db.ExecContext(ctx, `UPDATE accounts SET balance = 1000 WHERE id = 10`); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("CheckViolation23514Rollback", func(t *testing.T) {
		tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		q := w9_1436_buildUpdateFromValuesSQL([]int{12, 13, 14}, []int64{50, -5000, 60})
		_, err = tx.ExecContext(ctx, q)
		if err == nil {
			_ = tx.Rollback()
			t.Fatal("expected CHECK violation 23514, got nil")
		}
		var se *SQLStateError
		if !errors.Is(err, ErrCheckViolation) && (!errors.As(err, &se) || se.Code != "23514") {
			_ = tx.Rollback()
			t.Fatalf("expected ErrCheckViolation / SQLSTATE 23514, got %T (%v)", err, err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		for _, id := range []int{12, 13, 14} {
			var got int64
			if err := db.QueryRowContext(ctx, fmt.Sprintf(`SELECT balance FROM accounts WHERE id = %d`, id)).Scan(&got); err != nil {
				t.Fatal(err)
			}
			if got != 1000 {
				t.Fatalf("post-check-fail id=%d balance=%d want 1000", id, got)
			}
		}
	})

	t.Run("ConcurrentCommitTimeConflictAndNewTemplateShape", func(t *testing.T) {
		ids := make([]int, 16)
		d1 := make([]int64, 16)
		d2 := make([]int64, 16)
		for i := 0; i < 16; i++ {
			ids[i] = 17 + i
			d1[i] = 11
			d2[i] = 29
		}
		q1 := w9_1436_buildUpdateFromValuesSQL(ids, d1)
		q2 := w9_1436_buildUpdateFromValuesSQL(ids, d2)

		tx1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatal(err)
		}
		tx2, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			_ = tx1.Rollback()
			t.Fatal(err)
		}
		beforeBatch := sqlReadCommittedDeltaRebaseBatchHits.Load()
		if _, err := tx1.ExecContext(ctx, q1); err != nil {
			_ = tx1.Rollback()
			_ = tx2.Rollback()
			t.Fatalf("tx1 UPDATE: %v", err)
		}
		if _, err := tx2.ExecContext(ctx, q2); err != nil {
			_ = tx1.Rollback()
			_ = tx2.Rollback()
			t.Fatalf("tx2 UPDATE: %v", err)
		}
		if got := sqlReadCommittedDeltaRebaseBatchHits.Load() - beforeBatch; got != 2 {
			_ = tx1.Rollback()
			_ = tx2.Rollback()
			t.Fatalf("deltaRebaseBatchHits delta=%d want 2", got)
		}
		if _, err := tx1.ExecContext(ctx, `UPDATE accounts SET note = 'w9_6_tpl', meta = '{"w9_6_new_shape":{"k":1,"v":[2,3]}}' WHERE id = 17`); err != nil {
			_ = tx1.Rollback()
			_ = tx2.Rollback()
			t.Fatalf("tx1 UPDATE shape: %v", err)
		}
		if err := tx1.Commit(); err != nil {
			_ = tx2.Rollback()
			t.Fatalf("tx1 Commit: %v", err)
		}

		reusesBefore := txMaterializerReuseHits.Load()
		replacesBefore := txMatReplaceCount.Load()
		if err := tx2.Commit(); err != nil {
			t.Fatalf("tx2 Commit: %v", err)
		}
		if got := txMaterializerReuseHits.Load() - reusesBefore; got < 16 {
			t.Fatalf("commit-time rebase txMaterializerReuseHits delta=%d want >= 16", got)
		}
		if got := txMatReplaceCount.Load() - replacesBefore; got < 1 {
			t.Fatalf("commit-time rebase txMatReplaceCount delta=%d want >= 1", got)
		}
		if regLen := txMatRegistryLen(); regLen != 0 {
			t.Fatalf("post-commit txMatRegistryLen=%d want 0", regLen)
		}
		for _, id := range ids {
			var bal int64
			if err := db.QueryRowContext(ctx, fmt.Sprintf(`SELECT balance FROM accounts WHERE id = %d`, id)).Scan(&bal); err != nil {
				t.Fatalf("SELECT id=%d: %v", id, err)
			}
			if bal != 1040 {
				t.Fatalf("id=%d balance=%d want 1040", id, bal)
			}
		}
		var note string
		if err := db.QueryRowContext(ctx, `SELECT note FROM accounts WHERE id = 17`).Scan(&note); err != nil {
			t.Fatal(err)
		}
		if note != "w9_6_tpl" {
			t.Fatalf("id=17 note=%q want %q", note, "w9_6_tpl")
		}
	})
}

func TestW9_1436_StageReadCommittedRebaseBatchReadOnly_DuplicateDirect(t *testing.T) {
	// Verify StageReadCommittedRebaseBatchReadOnly parity when the same key is
	// staged twice inside one batch with a read-only SQL patch callback.
	_, conn, db := w9_1434_openNativeCOWDB(t)
	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `CREATE TABLE dup_acct (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO dup_acct (id, balance) VALUES (1, 100), (2, 200)`); err != nil {
		t.Fatal(err)
	}
	tx, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
	if err != nil {
		t.Fatal(err)
	}
	col, err := conn.mgr.OpenCollection("dup_acct")
	if err != nil {
		_ = tx.Abort()
		t.Fatal(err)
	}
	meta, err := tx.MetaView("dup_acct")
	if err != nil {
		_ = tx.Abort()
		t.Fatal(err)
	}
	id1 := encodeInt64PKID(1)
	id2 := encodeInt64PKID(2)
	ids := [][]byte{id1, id2, id1}
	var balCol *collections.RowColumnDef
	for i := range meta.Options.RowSchema.Columns {
		if meta.Options.RowSchema.Columns[i].Name == "balance" {
			balCol = &meta.Options.RowSchema.Columns[i]
			break
		}
	}
	if balCol == nil {
		_ = tx.Abort()
		t.Fatal("missing balance column")
	}
	perRow := [][]compiledUpdateOp{
		{{Path: "balance", Kind: updateOpInc, DeltaI64: 10, RowCol: balCol}},
		{{Path: "balance", Kind: updateOpInc, DeltaI64: 20, RowCol: balCol}},
		{{Path: "balance", Kind: updateOpInc, DeltaI64: 5, RowCol: balCol}},
	}
	st := &sqlRCRebaseBatchState{
		rebaseCtx: ctx,
		mgr:       conn.mgr,
		col:       col,
		schema:    meta.Options.RowSchema,
		tx:        tx,
		tableName: "dup_acct",
		targetIDs: ids,
		perRow:    perRow,
		format:    docFormatForTx(col, meta),
	}
	matched, err := tx.StageReadCommittedRebaseBatchReadOnly(
		"dup_acct",
		ids,
		func(i int, current []byte) ([]byte, bool, error) {
			return st.apply(ids[i], perRow[i], false, current, nil, nil, nil)
		},
		func(i int) collections.TxnReadCommittedRebaseFunc {
			idx := i
			return func(current []byte) ([]byte, bool, error) {
				return st.applyCommitRebase(idx, current)
			}
		},
	)
	if err != nil {
		_ = tx.Abort()
		t.Fatalf("StageReadCommittedRebaseBatchReadOnly: %v", err)
	}
	if matched != 3 {
		_ = tx.Abort()
		t.Fatalf("matched=%d want 3", matched)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	var b1, b2 int64
	if err := db.QueryRowContext(ctx, `SELECT balance FROM dup_acct WHERE id = 1`).Scan(&b1); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRowContext(ctx, `SELECT balance FROM dup_acct WHERE id = 2`).Scan(&b2); err != nil {
		t.Fatal(err)
	}
	if b1 != 115 || b2 != 220 {
		t.Fatalf("balances = (%d, %d), want (115, 220)", b1, b2)
	}
}

func BenchmarkW9_6_SQLUpdateFromValuesBatchRebase(b *testing.B) {
	for _, n := range []int{256, 1024} {
		b.Run(fmt.Sprintf("N=%d", n), func(b *testing.B) {
			_, _, db := w9_1434_openNativeCOWDB(b)
			ctx := context.Background()
			if _, err := db.ExecContext(ctx, `CREATE TABLE accounts (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL)`); err != nil {
				b.Fatalf("CREATE TABLE: %v", err)
			}
			var ins strings.Builder
			ins.WriteString(`INSERT INTO accounts (id, balance) VALUES `)
			ids := make([]int, n)
			deltasPlus := make([]int64, n)
			deltasMinus := make([]int64, n)
			for i := 0; i < n; i++ {
				if i > 0 {
					ins.WriteByte(',')
				}
				id := i + 1
				fmt.Fprintf(&ins, "(%d,1000000)", id)
				ids[i] = id
				deltasPlus[i] = 1
				deltasMinus[i] = -1
			}
			if _, err := db.ExecContext(ctx, ins.String()); err != nil {
				b.Fatalf("INSERT: %v", err)
			}
			qPlus := w9_1436_buildUpdateFromValuesSQL(ids, deltasPlus)
			qMinus := w9_1436_buildUpdateFromValuesSQL(ids, deltasMinus)

			// Warmup one iteration and verify delta-rebase path activates.
			txWarm, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
			if err != nil {
				b.Fatal(err)
			}
			beforeHits := sqlReadCommittedDeltaRebaseHits.Load()
			if _, err := txWarm.ExecContext(ctx, qPlus); err != nil {
				_ = txWarm.Rollback()
				b.Fatal(err)
			}
			if sqlReadCommittedDeltaRebaseHits.Load() == beforeHits {
				_ = txWarm.Rollback()
				b.Fatal("expected SQL delta-rebase path to activate")
			}
			if err := txWarm.Rollback(); err != nil {
				b.Fatal(err)
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				q := qPlus
				if i&1 == 1 {
					q = qMinus
				}
				tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
				if err != nil {
					b.Fatal(err)
				}
				if _, err := tx.ExecContext(ctx, q); err != nil {
					_ = tx.Rollback()
					b.Fatal(err)
				}
				if err := tx.Commit(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
