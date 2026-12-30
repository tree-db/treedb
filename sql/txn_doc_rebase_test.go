package sql

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"treedb.dev/collections"
	"treedb.dev/query"
)

func openDocRebaseTestDB(t *testing.T) (*stdsql.DB, *Connector, func()) {
	t.Helper()
	drvConnector, err := (&treedbDriver{}).OpenConnector(t.TempDir())
	if err != nil {
		t.Fatalf("OpenConnector: %v", err)
	}
	conn := drvConnector.(*Connector)
	db := stdsql.OpenDB(conn)
	db.SetMaxOpenConns(64)
	db.SetMaxIdleConns(64)
	cleanup := func() {
		_ = db.Close()
		_ = conn.Close()
	}
	return db, conn, cleanup
}

func isDocRebaseTxnConflictErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, collections.ErrTxnConflict) {
		return true
	}
	return hasSQLState(err, "40001")
}

func TestDocEngineDeltaRebase_ConcurrentHotRowAllFormats(t *testing.T) {
	formats := []struct {
		name   string
		format collections.DocumentFormat
	}{
		{"template-v1", collections.DocumentFormatTemplateV1},
		{"json", collections.DocumentFormatJSON},
		{"bson", collections.DocumentFormatBSON},
	}

	for _, fc := range formats {
		t.Run(fc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()

			db, conn, cleanup := openDocRebaseTestDB(t)
			defer cleanup()

			meta := collections.CollectionMeta{
				Name: "accounts",
				Options: collections.CollectionOptions{
					Engine:         collections.EngineDocument,
					DocumentFormat: fc.format,
					DocumentConstraints: &collections.DocumentConstraints{
						OrderedPrimaryKeyIDs: true,
						Columns: []collections.DocumentColumnConstraint{
							{Name: "id", Type: collections.RowColInt64, DeclaredType: "INTEGER", PrimaryKey: true, NotNull: true},
							{Name: "balance", Type: collections.RowColInt64, DeclaredType: "BIGINT", NotNull: true},
						},
					},
				},
			}
			if _, _, err := conn.mgr.CreateCollectionWithStatus(meta); err != nil {
				t.Fatalf("CreateCollectionWithStatus(%s): %v", fc.name, err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id, balance) VALUES (1, 0), (2, 0)`); err != nil {
				t.Fatalf("INSERT: %v", err)
			}

			// Verify single-row and UPDATE ... FROM (VALUES ...) increment rebase counters.
			beforeHits := sqlReadCommittedDeltaRebaseHits.Load()
			beforeBatchHits := sqlReadCommittedDeltaRebaseBatchHits.Load()

			tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
			if err != nil {
				t.Fatalf("BeginTx point: %v", err)
			}
			res, err := tx.ExecContext(ctx, `UPDATE accounts SET balance = balance + 5 WHERE id = 1`)
			if err != nil {
				_ = tx.Rollback()
				t.Fatalf("Exec point: %v", err)
			}
			if n, _ := res.RowsAffected(); n != 1 {
				_ = tx.Rollback()
				t.Fatalf("point RowsAffected = %d, want 1", n)
			}
			if err := tx.Commit(); err != nil {
				t.Fatalf("Commit point: %v", err)
			}
			if got := sqlReadCommittedDeltaRebaseHits.Load() - beforeHits; got != 1 {
				t.Fatalf("%s point: sqlReadCommittedDeltaRebaseHits delta = %d, want 1", fc.name, got)
			}

			tx2, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
			if err != nil {
				t.Fatalf("BeginTx values: %v", err)
			}
			res2, err := tx2.ExecContext(ctx, `UPDATE accounts SET balance = balance + v.delta FROM (VALUES (1, 7), (2, 11)) AS v(id, delta) WHERE accounts.id = v.id`)
			if err != nil {
				_ = tx2.Rollback()
				t.Fatalf("Exec values: %v", err)
			}
			if n, _ := res2.RowsAffected(); n != 2 {
				_ = tx2.Rollback()
				t.Fatalf("values RowsAffected = %d, want 2", n)
			}
			if err := tx2.Commit(); err != nil {
				t.Fatalf("Commit values: %v", err)
			}
			if got := sqlReadCommittedDeltaRebaseBatchHits.Load() - beforeBatchHits; got != 1 {
				t.Fatalf("%s values: sqlReadCommittedDeltaRebaseBatchHits delta = %d, want 1", fc.name, got)
			}

			// 32 concurrent goroutines updating hot document row id = 1:
			// 0 lost updates, 0 40001 aborts.
			const workers = 32
			const iters = 3
			beforeHits = sqlReadCommittedDeltaRebaseHits.Load()
			start := make(chan struct{})
			var wg sync.WaitGroup
			var aborts atomic.Int64
			errCh := make(chan error, workers)

			for w := 0; w < workers; w++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					<-start
					for i := 0; i < iters; i++ {
						wtx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
						if err != nil {
							errCh <- err
							return
						}
						if _, err := wtx.ExecContext(ctx, `UPDATE accounts SET balance = balance + 1 WHERE id = 1`); err != nil {
							_ = wtx.Rollback()
							if isDocRebaseTxnConflictErr(err) {
								aborts.Add(1)
								continue
							}
							errCh <- err
							return
						}
						if err := wtx.Commit(); err != nil {
							if isDocRebaseTxnConflictErr(err) {
								aborts.Add(1)
								continue
							}
							errCh <- err
							return
						}
					}
				}()
			}
			close(start)
			wg.Wait()
			close(errCh)
			for err := range errCh {
				t.Fatalf("%s concurrent worker error: %v", fc.name, err)
			}
			if aborts.Load() != 0 {
				t.Fatalf("%s unconstrained hot-row aborts = %d, want 0", fc.name, aborts.Load())
			}
			if got := sqlReadCommittedDeltaRebaseHits.Load() - beforeHits; got != workers*iters {
				t.Fatalf("%s concurrent rebase hits = %d, want %d", fc.name, got, workers*iters)
			}

			var bal1, bal2 int64
			if err := db.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 1`).Scan(&bal1); err != nil {
				t.Fatalf("SELECT bal1: %v", err)
			}
			if err := db.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 2`).Scan(&bal2); err != nil {
				t.Fatalf("SELECT bal2: %v", err)
			}
			want1 := int64(5 + 7 + workers*iters)
			if bal1 != want1 || bal2 != 11 {
				t.Fatalf("%s final balances = (%d, %d), want (%d, 11)", fc.name, bal1, bal2, want1)
			}
		})
	}
}

func TestDocEngineDeltaRebase_OverflowAndExclusions(t *testing.T) {
	formats := []struct {
		name   string
		format collections.DocumentFormat
	}{
		{"template-v1", collections.DocumentFormatTemplateV1},
		{"json", collections.DocumentFormatJSON},
		{"bson", collections.DocumentFormatBSON},
	}

	for _, fc := range formats {
		t.Run(fc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()

			db, conn, cleanup := openDocRebaseTestDB(t)
			defer cleanup()

			meta := collections.CollectionMeta{
				Name: "narrow_doc",
				Options: collections.CollectionOptions{
					Engine:         collections.EngineDocument,
					DocumentFormat: fc.format,
					DocumentConstraints: &collections.DocumentConstraints{
						OrderedPrimaryKeyIDs: true,
						Columns: []collections.DocumentColumnConstraint{
							{Name: "id", Type: collections.RowColInt64, DeclaredType: "INTEGER", PrimaryKey: true, NotNull: true},
							{Name: "bal_i2", Type: collections.RowColInt64, DeclaredType: "SMALLINT", NotNull: true},
							{Name: "bal_i4", Type: collections.RowColInt64, DeclaredType: "INTEGER", NotNull: true},
							{Name: "bal_i8", Type: collections.RowColInt64, DeclaredType: "BIGINT", NotNull: true},
							{Name: "uniq_bal", Type: collections.RowColInt64, DeclaredType: "BIGINT", NotNull: true},
							{Name: "idx_bal", Type: collections.RowColInt64, DeclaredType: "BIGINT", NotNull: true},
						},
					},
				},
			}
			if _, _, err := conn.mgr.CreateCollectionWithStatus(meta); err != nil {
				t.Fatalf("CreateCollectionWithStatus: %v", err)
			}
			if _, err := db.ExecContext(ctx, `CREATE UNIQUE INDEX narrow_doc_uniq ON narrow_doc (uniq_bal)`); err != nil {
				t.Fatalf("CREATE UNIQUE INDEX: %v", err)
			}
			if _, err := db.ExecContext(ctx, `CREATE INDEX narrow_doc_idx ON narrow_doc (idx_bal)`); err != nil {
				t.Fatalf("CREATE INDEX: %v", err)
			}
			ins := fmt.Sprintf(
				`INSERT INTO narrow_doc (id, bal_i2, bal_i4, bal_i8, uniq_bal, idx_bal) VALUES (1, %d, %d, %d, 10, 20)`,
				math.MaxInt16, math.MaxInt32, math.MaxInt64,
			)
			if _, err := db.ExecContext(ctx, ins); err != nil {
				t.Fatalf("INSERT: %v", err)
			}

			overflowCases := []struct {
				name string
				sql  string
			}{
				{"int2", `UPDATE narrow_doc SET bal_i2 = bal_i2 + 1 WHERE id = 1`},
				{"int4", `UPDATE narrow_doc SET bal_i4 = bal_i4 + 1 WHERE id = 1`},
				{"int8", `UPDATE narrow_doc SET bal_i8 = bal_i8 + 1 WHERE id = 1`},
				{"int2_from", `UPDATE narrow_doc SET bal_i2 = bal_i2 + v.d FROM (VALUES (1, 1)) AS v(id, d) WHERE narrow_doc.id = v.id`},
				{"int4_from", `UPDATE narrow_doc SET bal_i4 = bal_i4 + v.d FROM (VALUES (1, 1)) AS v(id, d) WHERE narrow_doc.id = v.id`},
				{"int8_from", `UPDATE narrow_doc SET bal_i8 = bal_i8 + v.d FROM (VALUES (1, 1)) AS v(id, d) WHERE narrow_doc.id = v.id`},
			}
			for _, tc := range overflowCases {
				t.Run("overflow/"+tc.name, func(t *testing.T) {
					tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
					if err != nil {
						t.Fatalf("BeginTx: %v", err)
					}
					_, err = tx.ExecContext(ctx, tc.sql)
					if err == nil {
						err = tx.Commit()
					} else {
						_ = tx.Rollback()
					}
					if !isNumericRangeErr(err) {
						t.Fatalf("%s %s: got err=%v, want SQLSTATE 22003", fc.name, tc.name, err)
					}
				})
			}

			failClosedCases := []struct {
				name string
				sql  string
			}{
				{"unique_indexed_col", `UPDATE narrow_doc SET uniq_bal = uniq_bal + 1 WHERE id = 1`},
				{"secondary_indexed_col", `UPDATE narrow_doc SET idx_bal = idx_bal + 1 WHERE id = 1`},
				{"unique_indexed_from", `UPDATE narrow_doc SET uniq_bal = uniq_bal + v.d FROM (VALUES (1, 1)) AS v(id, d) WHERE narrow_doc.id = v.id`},
				{"secondary_indexed_from", `UPDATE narrow_doc SET idx_bal = idx_bal + v.d FROM (VALUES (1, 1)) AS v(id, d) WHERE narrow_doc.id = v.id`},
				{"returning_point", `UPDATE narrow_doc SET bal_i8 = bal_i8 - 1 WHERE id = 1 RETURNING id, bal_i8`},
				{"subquery_where_from", `UPDATE narrow_doc SET bal_i8 = bal_i8 - 1 FROM (VALUES (1, 1)) AS v(id, d) WHERE narrow_doc.id = v.id AND EXISTS (SELECT 1 FROM narrow_doc WHERE id = 1)`},
				{"volatile_where", `UPDATE narrow_doc SET bal_i8 = bal_i8 - 1 WHERE id = 1 AND random() >= 0`},
			}
			for _, tc := range failClosedCases {
				t.Run("fail_closed/"+tc.name, func(t *testing.T) {
					before := sqlReadCommittedDeltaRebaseHits.Load()
					tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
					if err != nil {
						t.Fatalf("BeginTx: %v", err)
					}
					if _, err := tx.ExecContext(ctx, tc.sql); err != nil {
						_ = tx.Rollback()
						t.Fatalf("Exec %q: %v", tc.sql, err)
					}
					if err := tx.Commit(); err != nil {
						t.Fatalf("Commit %q: %v", tc.sql, err)
					}
					if delta := sqlReadCommittedDeltaRebaseHits.Load() - before; delta != 0 {
						t.Fatalf("%s %s: sqlReadCommittedDeltaRebaseHits delta = %d, want 0", fc.name, tc.name, delta)
					}
				})
			}
		})
	}
}

func TestDeltaRebase_WhereBalanceGuardConcurrentNoOverdraft(t *testing.T) {
	modes := []struct {
		name string
		sql  string
	}{
		{
			name: "point",
			sql:  `UPDATE accounts SET balance = balance - 10 WHERE id = 1 AND balance >= 10`,
		},
		{
			name: "from_values_const_guard",
			sql:  `UPDATE accounts SET balance = balance - v.amt FROM (VALUES (1, 10)) AS v(id, amt) WHERE accounts.id = v.id AND accounts.balance >= 10`,
		},
		{
			name: "from_values_row_guard",
			sql:  `UPDATE accounts SET balance = balance - v.amt FROM (VALUES (1, 10)) AS v(id, amt) WHERE accounts.id = v.id AND accounts.balance >= v.amt`,
		},
		{
			name: "from_values_expr_guard",
			sql:  `UPDATE accounts SET balance = balance - v.amt FROM (VALUES (1, 10)) AS v(id, amt) WHERE accounts.id = v.id AND accounts.balance - v.amt >= 0`,
		},
	}

	for _, mc := range modes {
		t.Run(mc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()

			db, _, cleanup := openDocRebaseTestDB(t)
			defer cleanup()

			if _, err := db.ExecContext(ctx, `CREATE TABLE accounts (id INT PRIMARY KEY, balance BIGINT) ENGINE = row`); err != nil {
				t.Fatalf("CREATE TABLE: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id, balance) VALUES (1, 150)`); err != nil {
				t.Fatalf("INSERT: %v", err)
			}

			const workers = 32
			beforeHits := sqlReadCommittedDeltaRebaseHits.Load()
			start := make(chan struct{})
			var wg sync.WaitGroup
			var committed atomic.Int64
			var zeroRow atomic.Int64
			var conflicts atomic.Int64
			errCh := make(chan error, workers)

			for w := 0; w < workers; w++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					<-start
					tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
					if err != nil {
						errCh <- err
						return
					}
					res, err := tx.ExecContext(ctx, mc.sql)
					if err != nil {
						_ = tx.Rollback()
						if isDocRebaseTxnConflictErr(err) {
							conflicts.Add(1)
							return
						}
						errCh <- err
						return
					}
					n, err := res.RowsAffected()
					if err != nil {
						_ = tx.Rollback()
						errCh <- err
						return
					}
					if n == 0 {
						if err := tx.Commit(); err != nil {
							if isDocRebaseTxnConflictErr(err) {
								conflicts.Add(1)
								return
							}
							errCh <- err
							return
						}
						zeroRow.Add(1)
						return
					}
					if n != 1 {
						_ = tx.Rollback()
						errCh <- fmt.Errorf("unexpected RowsAffected=%d", n)
						return
					}
					if err := tx.Commit(); err != nil {
						if isDocRebaseTxnConflictErr(err) {
							conflicts.Add(1)
							return
						}
						errCh <- err
						return
					}
					committed.Add(1)
				}()
			}
			close(start)
			wg.Wait()
			close(errCh)
			for err := range errCh {
				t.Fatalf("%s worker error: %v", mc.name, err)
			}

			var finalBal int64
			if err := db.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 1`).Scan(&finalBal); err != nil {
				t.Fatalf("SELECT final balance: %v", err)
			}
			if finalBal < 0 {
				t.Fatalf("%s OVERDRAFT: final balance = %d", mc.name, finalBal)
			}
			if committed.Load() > 15 {
				t.Fatalf("%s committed = %d, want <= 15", mc.name, committed.Load())
			}
			wantBal := int64(150) - 10*committed.Load()
			if finalBal != wantBal {
				t.Fatalf("%s balance mismatch: final=%d, want=%d (committed=%d, zero=%d, conflicts=%d)",
					mc.name, finalBal, wantBal, committed.Load(), zeroRow.Load(), conflicts.Load())
			}
			if committed.Load()+zeroRow.Load()+conflicts.Load() != workers {
				t.Fatalf("%s total outcomes = %d, want %d",
					mc.name, committed.Load()+zeroRow.Load()+conflicts.Load(), workers)
			}
			if hits := sqlReadCommittedDeltaRebaseHits.Load() - beforeHits; hits == 0 {
				t.Fatalf("%s expected sqlReadCommittedDeltaRebaseHits > 0, got 0", mc.name)
			}
		})
	}
}

func TestDeltaRebase_WhereGuardCommitInvalidationReturns40001(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, _, cleanup := openDocRebaseTestDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE accounts (id INT PRIMARY KEY, balance BIGINT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id, balance) VALUES (1, 15)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	tx1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx tx1: %v", err)
	}
	tx2, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		_ = tx1.Rollback()
		t.Fatalf("BeginTx tx2: %v", err)
	}

	beforeHits := sqlReadCommittedDeltaRebaseHits.Load()
	res1, err := tx1.ExecContext(ctx, `UPDATE accounts SET balance = balance - 10 WHERE id = 1 AND balance >= 10`)
	if err != nil {
		_ = tx1.Rollback()
		_ = tx2.Rollback()
		t.Fatalf("tx1 Exec: %v", err)
	}
	if n, _ := res1.RowsAffected(); n != 1 {
		_ = tx1.Rollback()
		_ = tx2.Rollback()
		t.Fatalf("tx1 RowsAffected = %d, want 1", n)
	}

	res2, err := tx2.ExecContext(ctx, `UPDATE accounts SET balance = balance - 10 WHERE id = 1 AND balance >= 10`)
	if err != nil {
		_ = tx1.Rollback()
		_ = tx2.Rollback()
		t.Fatalf("tx2 Exec: %v", err)
	}
	if n, _ := res2.RowsAffected(); n != 1 {
		_ = tx1.Rollback()
		_ = tx2.Rollback()
		t.Fatalf("tx2 RowsAffected = %d, want 1", n)
	}
	if got := sqlReadCommittedDeltaRebaseHits.Load() - beforeHits; got != 2 {
		_ = tx1.Rollback()
		_ = tx2.Rollback()
		t.Fatalf("delta rebase hits = %d, want 2", got)
	}

	if err := tx1.Commit(); err != nil {
		_ = tx2.Rollback()
		t.Fatalf("tx1 Commit: %v", err)
	}
	err = tx2.Commit()
	if !isDocRebaseTxnConflictErr(err) {
		t.Fatalf("tx2 Commit: got err=%v, want SQLSTATE 40001 / ErrTxnConflict", err)
	}

	var bal int64
	if err := db.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 1`).Scan(&bal); err != nil {
		t.Fatalf("SELECT balance: %v", err)
	}
	if bal != 5 {
		t.Fatalf("final balance = %d, want 5", bal)
	}
}

func TestDeltaRebase_DocEngineWhereGuardWaitForFundingCommit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, conn, cleanup := openDocRebaseTestDB(t)
	defer cleanup()

	meta := collections.CollectionMeta{
		Name: "accounts",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineDocument,
			DocumentFormat: collections.DocumentFormatJSON,
			DocumentConstraints: &collections.DocumentConstraints{
				OrderedPrimaryKeyIDs: true,
				Columns: []collections.DocumentColumnConstraint{
					{Name: "id", Type: collections.RowColInt64, DeclaredType: "INTEGER", PrimaryKey: true, NotNull: true},
					{Name: "balance", Type: collections.RowColInt64, DeclaredType: "BIGINT", NotNull: true},
				},
			},
		},
	}
	if _, _, err := conn.mgr.CreateCollectionWithStatus(meta); err != nil {
		t.Fatalf("CreateCollectionWithStatus: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id, balance) VALUES (1, 0)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	// Verify a guarded point UPDATE stays within the initial qualifying set
	// (matching ordinary UPDATE ... RETURNING semantics): while txFund holds
	// uncommitted balance=50, txDebit sees balance=0 and affects 0 rows
	// without waiting or holding a lock (with or without RETURNING).
	txFund, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx fund: %v", err)
	}
	if _, err := txFund.ExecContext(ctx, `UPDATE accounts SET balance = 50 WHERE id = 1`); err != nil {
		_ = txFund.Rollback()
		t.Fatalf("txFund UPDATE: %v", err)
	}

	txDebit, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		_ = txFund.Rollback()
		t.Fatalf("BeginTx debit: %v", err)
	}
	res, err := txDebit.ExecContext(ctx, `UPDATE accounts SET balance = balance - 10 WHERE id = 1 AND balance >= 10`)
	if err != nil {
		_ = txFund.Rollback()
		_ = txDebit.Rollback()
		t.Fatalf("txDebit Exec: %v", err)
	}
	if n, err := res.RowsAffected(); err != nil || n != 0 {
		_ = txFund.Rollback()
		_ = txDebit.Rollback()
		t.Fatalf("txDebit RowsAffected = %d err=%v, want 0, nil", n, err)
	}
	// Confirm RETURNING agrees (0 rows).
	rows, err := txDebit.QueryContext(ctx, `UPDATE accounts SET balance = balance - 10 WHERE id = 1 AND balance >= 10 RETURNING id`)
	if err != nil {
		_ = txFund.Rollback()
		_ = txDebit.Rollback()
		t.Fatalf("txDebit RETURNING: %v", err)
	}
	retCount := 0
	for rows.Next() {
		retCount++
	}
	_ = rows.Close()
	if retCount != 0 {
		_ = txFund.Rollback()
		_ = txDebit.Rollback()
		t.Fatalf("txDebit RETURNING count = %d, want 0", retCount)
	}

	if err := txFund.Commit(); err != nil {
		_ = txDebit.Rollback()
		t.Fatalf("txFund Commit: %v", err)
	}
	if err := txDebit.Commit(); err != nil {
		t.Fatalf("txDebit Commit: %v", err)
	}
	var finalBal int64
	if err := db.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 1`).Scan(&finalBal); err != nil {
		t.Fatalf("SELECT final balance: %v", err)
	}
	if finalBal != 50 {
		t.Fatalf("final balance = %d, want 50", finalBal)
	}
}

func TestDocEngineDeltaRebase_NotNullMissingFieldRejected(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, conn, cleanup := openDocRebaseTestDB(t)
	defer cleanup()

	meta := collections.CollectionMeta{
		Name: "nn_doc",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineDocument,
			DocumentFormat: collections.DocumentFormatJSON,
			DocumentConstraints: &collections.DocumentConstraints{
				OrderedPrimaryKeyIDs: true,
				Columns: []collections.DocumentColumnConstraint{
					{Name: "id", Type: collections.RowColInt64, DeclaredType: "INTEGER", PrimaryKey: true, NotNull: true},
					{Name: "balance", Type: collections.RowColInt64, DeclaredType: "BIGINT", NotNull: true},
				},
			},
		},
	}
	if _, _, err := conn.mgr.CreateCollectionWithStatus(meta); err != nil {
		t.Fatalf("CreateCollectionWithStatus: %v", err)
	}
	col, err := conn.mgr.OpenCollection("nn_doc")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	pkID, err := collections.EncodeRowPrimaryKeyID(meta.Options.DocumentConstraints.Columns[0].ToRowColumnDef(), collections.RowValue{Int64: 1})
	if err != nil {
		t.Fatalf("EncodeRowPrimaryKeyID: %v", err)
	}
	// Bypass SQL to seed a row missing NOT NULL balance.
	if _, err := col.Insert(pkID, []byte(`{"id":1}`)); err != nil {
		t.Fatalf("col.Insert: %v", err)
	}

	tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	_, err = tx.ExecContext(ctx, `UPDATE nn_doc SET balance = balance + 1 WHERE id = 1`)
	if err == nil {
		err = tx.Commit()
	} else {
		_ = tx.Rollback()
	}
	if !hasSQLState(err, "23502") {
		t.Fatalf("missing NOT NULL column: got err=%v, want SQLSTATE 23502", err)
	}
}

func TestDocEngineDeltaRebase_NotNullMissingFieldWithSiblingChangeRejected(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, conn, cleanup := openDocRebaseTestDB(t)
	defer cleanup()

	meta := collections.CollectionMeta{
		Name: "nn_sib_doc",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineDocument,
			DocumentFormat: collections.DocumentFormatJSON,
			DocumentConstraints: &collections.DocumentConstraints{
				OrderedPrimaryKeyIDs: true,
				Columns: []collections.DocumentColumnConstraint{
					{Name: "id", Type: collections.RowColInt64, DeclaredType: "INTEGER", PrimaryKey: true, NotNull: true},
					{Name: "a", Type: collections.RowColInt64, DeclaredType: "BIGINT", NotNull: true},
					{Name: "b", Type: collections.RowColInt64, DeclaredType: "BIGINT", NotNull: true},
				},
			},
		},
	}
	if _, _, err := conn.mgr.CreateCollectionWithStatus(meta); err != nil {
		t.Fatalf("CreateCollectionWithStatus: %v", err)
	}
	col, err := conn.mgr.OpenCollection("nn_sib_doc")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	pkCol := meta.Options.DocumentConstraints.Columns[0].ToRowColumnDef()
	id1, err := collections.EncodeRowPrimaryKeyID(pkCol, collections.RowValue{Int64: 1})
	if err != nil {
		t.Fatalf("EncodeRowPrimaryKeyID(1): %v", err)
	}
	id2, err := collections.EncodeRowPrimaryKeyID(pkCol, collections.RowValue{Int64: 2})
	if err != nil {
		t.Fatalf("EncodeRowPrimaryKeyID(2): %v", err)
	}
	// Bypass SQL to seed row 1 with missing NOT NULL `a` (plus whitespace) and
	// row 2 with explicit NULL `a`, while `b` is populated on both.
	if _, err := col.Insert(id1, []byte(`{"id": 1, "b": 10}`)); err != nil {
		t.Fatalf("col.Insert(1): %v", err)
	}
	if _, err := col.Insert(id2, []byte(`{"id": 2, "a": null, "b": 20}`)); err != nil {
		t.Fatalf("col.Insert(2): %v", err)
	}

	cases := []struct {
		name string
		sql  string
	}{
		{"point_missing_a_and_inc_b", `UPDATE nn_sib_doc SET a = a + 1, b = b + 1 WHERE id = 1`},
		{"point_null_a_and_inc_b", `UPDATE nn_sib_doc SET a = a + 1, b = b + 1 WHERE id = 2`},
		{"point_missing_a_only_whitespace", `UPDATE nn_sib_doc SET a = a + 1 WHERE id = 1`},
		{"from_values_missing_a_and_inc_b", `UPDATE nn_sib_doc SET a = a + v.d, b = b + v.d FROM (VALUES (1, 1), (2, 1)) AS v(id, d) WHERE nn_sib_doc.id = v.id`},
		{"from_values_single_missing_a", `UPDATE nn_sib_doc SET a = a + v.d, b = b + v.d FROM (VALUES (1, 1)) AS v(id, d) WHERE nn_sib_doc.id = v.id`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
			if err != nil {
				t.Fatalf("BeginTx: %v", err)
			}
			_, err = tx.ExecContext(ctx, tc.sql)
			if err == nil {
				err = tx.Commit()
			} else {
				_ = tx.Rollback()
			}
			if !hasSQLState(err, "23502") {
				t.Fatalf("%s: got err=%v, want SQLSTATE 23502", tc.name, err)
			}
		})
	}
	// Verify failed statements rolled back cleanly and left b unchanged.
	var b1, b2 int64
	if err := db.QueryRowContext(ctx, `SELECT b FROM nn_sib_doc WHERE id = 1`).Scan(&b1); err != nil {
		t.Fatalf("SELECT b1: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT b FROM nn_sib_doc WHERE id = 2`).Scan(&b2); err != nil {
		t.Fatalf("SELECT b2: %v", err)
	}
	if b1 != 10 || b2 != 20 {
		t.Fatalf("final b = (%d, %d), want (10, 20)", b1, b2)
	}
}

func TestDeltaRebase_WhereGuardReleasesTempRefreshLock(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, conn, cleanup := openDocRebaseTestDB(t)
	defer cleanup()

	meta := collections.CollectionMeta{
		Name: "accounts",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineDocument,
			DocumentFormat: collections.DocumentFormatJSON,
			DocumentConstraints: &collections.DocumentConstraints{
				OrderedPrimaryKeyIDs: true,
				Columns: []collections.DocumentColumnConstraint{
					{Name: "id", Type: collections.RowColInt64, DeclaredType: "INTEGER", PrimaryKey: true, NotNull: true},
					{Name: "balance", Type: collections.RowColInt64, DeclaredType: "BIGINT", NotNull: true},
				},
			},
		},
	}
	if _, _, err := conn.mgr.CreateCollectionWithStatus(meta); err != nil {
		t.Fatalf("CreateCollectionWithStatus: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id, balance) VALUES (1, 0)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	txFund, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx fund: %v", err)
	}
	if _, err := txFund.ExecContext(ctx, `UPDATE accounts SET balance = 50 WHERE id = 1`); err != nil {
		_ = txFund.Rollback()
		t.Fatalf("txFund UPDATE: %v", err)
	}

	txDebit, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		_ = txFund.Rollback()
		t.Fatalf("BeginTx debit: %v", err)
	}
	defer func() { _ = txDebit.Rollback() }()
	// Run synchronously while txFund holds uncommitted writes: txDebit sees
	// balance=0, rejects the row within its initial qualifying set (0 rows
	// affected), and retains no lock on id=1.
	res, err := txDebit.ExecContext(ctx, `UPDATE accounts SET balance = balance - 10 WHERE id = 1 AND balance >= 10`)
	if err != nil {
		_ = txFund.Rollback()
		t.Fatalf("txDebit Exec: %v", err)
	}
	if n, err := res.RowsAffected(); err != nil || n != 0 {
		_ = txFund.Rollback()
		t.Fatalf("txDebit RowsAffected = %d err=%v, want 0, nil", n, err)
	}

	if err := txFund.Commit(); err != nil {
		t.Fatalf("txFund Commit: %v", err)
	}

	// While txDebit is STILL open, verify txDebit did NOT retain any row lock
	// on id=1.
	txProbe, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx probe: %v", err)
	}
	defer func() { _ = txProbe.Rollback() }()
	var probeID int64
	if err := txProbe.QueryRowContext(ctx, `SELECT id FROM accounts WHERE id = 1 FOR UPDATE NOWAIT`).Scan(&probeID); err != nil {
		t.Fatalf("FOR UPDATE NOWAIT failed (txDebit retained row lock!): %v", err)
	}
	_ = txProbe.Rollback()

	if err := txDebit.Commit(); err != nil {
		t.Fatalf("txDebit Commit: %v", err)
	}
	var finalBal int64
	if err := db.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 1`).Scan(&finalBal); err != nil {
		t.Fatalf("SELECT final balance: %v", err)
	}
	if finalBal != 50 {
		t.Fatalf("final balance = %d, want 50", finalBal)
	}
}

func TestDeltaRebase_AmbiguousUnqualifiedWhereColumnRejected(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, _, cleanup := openDocRebaseTestDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE accounts (id INT PRIMARY KEY, balance BIGINT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id, balance) VALUES (1, 100)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	before := sqlReadCommittedDeltaRebaseHits.Load()
	tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	_, err = tx.ExecContext(ctx, `UPDATE accounts SET balance = balance - v.d FROM (VALUES (1, 10, 0)) AS v(id, d, balance) WHERE accounts.id = v.id AND balance >= 0`)
	_ = tx.Rollback()
	if delta := sqlReadCommittedDeltaRebaseHits.Load() - before; delta != 0 {
		t.Fatalf("sqlReadCommittedDeltaRebaseHits delta = %d, want 0 on ambiguous column", delta)
	}
	// Note: pre-existing evalMultiDMLJoin (sql/dml.go, outside #2046 scope) may
	// resolve the ambiguous unqualified column without erroring; verify our
	// guard splitter strictly fails closed.
	where := &BinaryExpr{
		Op: query.OpAnd,
		Left: &BinaryExpr{
			Op:    query.OpEq,
			Left:  &IdentExpr{Parts: []string{"accounts", "id"}},
			Right: &IdentExpr{Parts: []string{"v", "id"}},
		},
		Right: &BinaryExpr{
			Op:    query.OpGte,
			Left:  &IdentExpr{Parts: []string{"balance"}},
			Right: &LiteralExpr{Val: query.Int64Value(0)},
		},
	}
	fromCols := map[string]struct{}{
		"id": {}, "d": {}, "balance": {},
		"v.id": {}, "v.d": {}, "v.balance": {},
	}
	if _, _, ok := splitPureTargetPKJoinAndGuard(where, "accounts", "", "id", []string{"id", "balance"}, fromCols); ok {
		t.Fatalf("splitPureTargetPKJoinAndGuard accepted ambiguous unqualified column balance")
	}
	_ = err
}

func TestDeltaRebase_RLSEnabledExcluded(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, conn, cleanup := openDocRebaseTestDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE rls_accounts (id INT PRIMARY KEY, tenant_id TEXT, balance BIGINT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO rls_accounts (id, tenant_id, balance) VALUES (1, 't1', 100)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}
	policy := collections.RLSPolicy{Enabled: true, TenantField: "tenant_id"}
	conn.mgr.SetCollectionRLSPolicy("rls_accounts", policy)
	rlsCol, err := conn.mgr.OpenCollection("rls_accounts")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	rlsCol.SetRLSPolicy(policy)

	rlsCtx := collections.WithPrincipal(ctx, collections.Principal{SubjectID: "admin", AllowBypass: true})
	before := sqlReadCommittedDeltaRebaseHits.Load()
	tx, err := db.BeginTx(rlsCtx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	_, uErr := tx.ExecContext(rlsCtx, `UPDATE rls_accounts SET balance = balance + 1 WHERE id = 1`)
	if uErr != nil {
		_ = tx.Rollback()
		if !errors.Is(uErr, collections.ErrRLSMissingPrincipal) {
			t.Fatalf("UPDATE rls_accounts unexpected err: %v", uErr)
		}
	} else if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if delta := sqlReadCommittedDeltaRebaseHits.Load() - before; delta != 0 {
		t.Fatalf("RLS-enabled table delta rebase hits = %d, want 0", delta)
	}
}

func TestDeltaRebase_GuardedValuesDuplicatePKFallsBack(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, _, cleanup := openDocRebaseTestDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE accounts (id INT PRIMARY KEY, balance BIGINT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id, balance) VALUES (1, 50)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	before := sqlReadCommittedDeltaRebaseHits.Load()
	tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	res, err := tx.ExecContext(ctx, `UPDATE accounts SET balance = balance - v.amt FROM (VALUES (1, 100), (1, 10)) AS v(id, amt) WHERE accounts.id = v.id AND accounts.balance >= v.amt`)
	if err != nil {
		_ = tx.Rollback()
		t.Fatalf("UPDATE: %v", err)
	}
	n, _ := res.RowsAffected()
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if delta := sqlReadCommittedDeltaRebaseHits.Load() - before; delta != 0 {
		t.Fatalf("duplicate VALUES PK delta rebase hits = %d, want 0", delta)
	}
	if n != 1 {
		t.Fatalf("RowsAffected = %d, want 1", n)
	}
	var bal int64
	if err := db.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 1`).Scan(&bal); err != nil {
		t.Fatalf("SELECT balance: %v", err)
	}
	if bal != 40 {
		t.Fatalf("balance = %d, want 40", bal)
	}
}

func TestDeltaRebase_MatchRankedSearchRejected(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, _, cleanup := openDocRebaseTestDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE docs (id INT PRIMARY KEY, body TEXT, hits BIGINT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TEXT INDEX docs_body_tidx ON docs (body)`); err != nil {
		t.Fatalf("CREATE TEXT INDEX: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO docs (id, body, hits) VALUES (1, 'hello world', 0)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	before := sqlReadCommittedDeltaRebaseHits.Load()
	tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	res, err := tx.ExecContext(ctx, `UPDATE docs SET hits = hits + 1 WHERE id = 1 AND MATCH(body, 'missing term')`)
	if err != nil {
		_ = tx.Rollback()
		// Ranked search in UPDATE WHERE may either fail closed as unsupported or return 0 rows.
		if delta := sqlReadCommittedDeltaRebaseHits.Load() - before; delta != 0 {
			t.Fatalf("MATCH guard delta rebase hits = %d, want 0", delta)
		}
		var hits int64
		if qErr := db.QueryRowContext(ctx, `SELECT hits FROM docs WHERE id = 1`).Scan(&hits); qErr != nil {
			t.Fatalf("SELECT hits: %v", qErr)
		}
		if hits != 0 {
			t.Fatalf("hits = %d, want 0", hits)
		}
		return
	}
	n, _ := res.RowsAffected()
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if delta := sqlReadCommittedDeltaRebaseHits.Load() - before; delta != 0 {
		t.Fatalf("MATCH guard delta rebase hits = %d, want 0", delta)
	}
	if n != 0 {
		t.Fatalf("MATCH missing term RowsAffected = %d, want 0", n)
	}
	var hits int64
	if err := db.QueryRowContext(ctx, `SELECT hits FROM docs WHERE id = 1`).Scan(&hits); err != nil {
		t.Fatalf("SELECT hits: %v", err)
	}
	if hits != 0 {
		t.Fatalf("hits = %d, want 0", hits)
	}
}

func TestDeltaRebase_UUIDFromGuardPreservesNonMatch(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, _, cleanup := openDocRebaseTestDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE uuid_acc (id INT PRIMARY KEY, token UUID, balance BIGINT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO uuid_acc (id, token, balance) VALUES (1, '11111111-1111-1111-1111-111111111111', 100)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	before := sqlReadCommittedDeltaRebaseHits.Load()
	tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	res, err := tx.ExecContext(ctx, `UPDATE uuid_acc SET balance = balance + v.d FROM (VALUES (1, 10, 'not-a-uuid')) AS v(id, d, tok) WHERE uuid_acc.id = v.id AND uuid_acc.token = v.tok`)
	if err != nil {
		_ = tx.Rollback()
		t.Fatalf("UPDATE uuid_acc non-match should not error: %v", err)
	}
	n, _ := res.RowsAffected()
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if delta := sqlReadCommittedDeltaRebaseHits.Load() - before; delta != 0 {
		t.Fatalf("UUID FROM guard delta rebase hits = %d, want 0", delta)
	}
	if n != 0 {
		t.Fatalf("RowsAffected = %d, want 0", n)
	}
	var bal int64
	if err := db.QueryRowContext(ctx, `SELECT balance FROM uuid_acc WHERE id = 1`).Scan(&bal); err != nil {
		t.Fatalf("SELECT balance: %v", err)
	}
	if bal != 100 {
		t.Fatalf("balance = %d, want 100", bal)
	}
}

func TestDeltaRebase_WhereGuardMultiRowRefreshBothUpdated(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, conn, cleanup := openDocRebaseTestDB(t)
	defer cleanup()

	meta := collections.CollectionMeta{
		Name: "accounts",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineDocument,
			DocumentFormat: collections.DocumentFormatJSON,
			DocumentConstraints: &collections.DocumentConstraints{
				OrderedPrimaryKeyIDs: true,
				Columns: []collections.DocumentColumnConstraint{
					{Name: "id", Type: collections.RowColInt64, DeclaredType: "INTEGER", PrimaryKey: true, NotNull: true},
					{Name: "balance", Type: collections.RowColInt64, DeclaredType: "BIGINT", NotNull: true},
				},
			},
		},
	}
	if _, _, err := conn.mgr.CreateCollectionWithStatus(meta); err != nil {
		t.Fatalf("CreateCollectionWithStatus: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id, balance) VALUES (1, 0), (2, 0)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	txFund, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx fund: %v", err)
	}
	if _, err := txFund.ExecContext(ctx, `UPDATE accounts SET balance = 50 WHERE id = 1`); err != nil {
		_ = txFund.Rollback()
		t.Fatalf("txFund row 1: %v", err)
	}
	if _, err := txFund.ExecContext(ctx, `UPDATE accounts SET balance = 50 WHERE id = 2`); err != nil {
		_ = txFund.Rollback()
		t.Fatalf("txFund row 2: %v", err)
	}

	txDebit, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		_ = txFund.Rollback()
		t.Fatalf("BeginTx debit: %v", err)
	}
	defer func() { _ = txDebit.Rollback() }()
	// Establish txDebit snapshot seeing balance=0 for both rows.
	var b1, b2 int64
	if err := txDebit.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 1`).Scan(&b1); err != nil {
		_ = txFund.Rollback()
		t.Fatalf("txDebit SELECT 1: %v", err)
	}
	if err := txDebit.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 2`).Scan(&b2); err != nil {
		_ = txFund.Rollback()
		t.Fatalf("txDebit SELECT 2: %v", err)
	}
	if b1 != 0 || b2 != 0 {
		_ = txFund.Rollback()
		t.Fatalf("txDebit initial balances = (%d, %d), want (0, 0)", b1, b2)
	}

	// Run txDebit's UPDATE ... FROM synchronously while txFund still holds its
	// uncommitted writes so txDebit's statement snapshot deterministically sees
	// balance = 0 for both rows. UPDATE ... FROM (VALUES ...) restricts rebasing
	// strictly to the initial qualifying set (matching normal RC UPDATE ... FROM
	// semantics), so neither row is locked or admitted.
	res, err := txDebit.ExecContext(ctx, `UPDATE accounts SET balance = balance - v.amt FROM (VALUES (2, 10), (1, 10)) AS v(id, amt) WHERE accounts.id = v.id AND accounts.balance >= v.amt`)
	if err != nil {
		_ = txFund.Rollback()
		t.Fatalf("txDebit Exec: %v", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		_ = txFund.Rollback()
		t.Fatalf("txDebit RowsAffected err: %v", err)
	}
	if n != 0 {
		_ = txFund.Rollback()
		t.Fatalf("txDebit RowsAffected = %d, want 0 (initial qualifying set)", n)
	}

	if err := txFund.Commit(); err != nil {
		t.Fatalf("txFund Commit: %v", err)
	}

	// Both rows must remain unlocked while txDebit is still open.
	txProbe, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx probe: %v", err)
	}
	defer func() { _ = txProbe.Rollback() }()
	for _, id := range []int{1, 2} {
		var probeID int64
		if err := txProbe.QueryRowContext(ctx, fmt.Sprintf(`SELECT id FROM accounts WHERE id = %d FOR UPDATE NOWAIT`, id)).Scan(&probeID); err != nil {
			t.Fatalf("FOR UPDATE NOWAIT row %d failed (txDebit held lock!): %v", id, err)
		}
	}
	_ = txProbe.Rollback()

	if err := txDebit.Commit(); err != nil {
		t.Fatalf("txDebit Commit: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 1`).Scan(&b1); err != nil {
		t.Fatalf("SELECT final 1: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 2`).Scan(&b2); err != nil {
		t.Fatalf("SELECT final 2: %v", err)
	}
	if b1 != 50 || b2 != 50 {
		t.Fatalf("final balances = (%d, %d), want (50, 50)", b1, b2)
	}
}

func TestDeltaRebase_GuardedValuesJoinMemLimitFallback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Verify predicate helper fails open only for ErrMemoryLimitExceeded on guarded joins.
	if !isSpeculativeValuesJoinMemFallback([]Expr{&LiteralExpr{Val: query.BoolValue(true)}}, fmt.Errorf("wrap: %w", query.ErrMemoryLimitExceeded)) {
		t.Fatal("expected fallback on guarded ErrMemoryLimitExceeded")
	}
	if isSpeculativeValuesJoinMemFallback(nil, query.ErrMemoryLimitExceeded) {
		t.Fatal("unexpected fallback without guard conjuncts")
	}
	if isSpeculativeValuesJoinMemFallback([]Expr{&LiteralExpr{Val: query.BoolValue(true)}}, errors.New("other")) {
		t.Fatal("unexpected fallback on non-memory error")
	}

	db, conn, cleanup := openDocRebaseTestDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE mem_acc (id INT PRIMARY KEY, tag TEXT, balance BIGINT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	const nRows = 256
	var vals []string
	var fromVals []string
	skipTag := "skip_" + strings.Repeat("x", 128)
	for i := 1; i <= nRows; i++ {
		tag := skipTag
		if i == 1 {
			tag = "keep"
		}
		vals = append(vals, fmt.Sprintf("(%d, '%s', 100)", i, tag))
		fromVals = append(fromVals, fmt.Sprintf("(%d, 10)", i))
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO mem_acc (id, tag, balance) VALUES `+strings.Join(vals, ", ")); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	qStr := `UPDATE mem_acc SET balance = balance - v.amt FROM (VALUES ` + strings.Join(fromVals, ", ") + `) AS v(id, amt) WHERE mem_acc.id = v.id AND mem_acc.tag = 'keep'`
	parsed, err := Parse(qStr)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	uStmt := parsed.(*UpdateStmt)

	// Measure the guard-free join budget vs the full-WHERE join budget so we
	// pick a tight MaxMemoryBytes strictly between them.
	rawTx, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = rawTx.Abort() }()
	sc := &sqlConn{connector: conn, activeTx: rawTx}
	var staged map[string]map[string][]byte

	// Find a MaxMemoryBytes limit where the guard-free speculative join exceeds
	// memory but the selective full-WHERE join fits and succeeds.
	var pickedLimit int64
	var lastSpecErr, lastFullErr error
	for _, limit := range []int64{4096, 8192, 12288, 16384, 24576, 32768, 49152, 65536, 98304, 131072, 262144} {
		opts := query.QueryOptions{MaxMemoryBytes: limit}
		pkOnlyWhere := &BinaryExpr{
			Op:    query.OpEq,
			Left:  &IdentExpr{Parts: []string{"mem_acc", "id"}},
			Right: &IdentExpr{Parts: []string{"v", "id"}},
		}
		specRes, _, _, specErr := evalValuesJoinNoLockInTx(withMultiDMLOmitDoc(ctx), conn.mgr, rawTx, staged, uStmt.Table, uStmt.Alias, uStmt.From, uStmt.FromJoins, pkOnlyWhere, nil, opts)
		lastSpecErr = specErr
		if specErr == nil {
			specRes.releaseJoinedSlab()
			specRes.releaseMatchedIDs()
			specRes.releaseIDChunks()
			continue
		}
		if !errors.Is(specErr, query.ErrMemoryLimitExceeded) {
			continue
		}
		fullRes, _, _, fullErr := evalValuesJoinNoLockInTx(withMultiDMLOmitDoc(ctx), conn.mgr, rawTx, staged, uStmt.Table, uStmt.Alias, uStmt.From, uStmt.FromJoins, uStmt.Where, nil, opts)
		lastFullErr = fullErr
		if fullErr == nil {
			fullRes.releaseJoinedSlab()
			fullRes.releaseMatchedIDs()
			fullRes.releaseIDChunks()
			pickedLimit = limit
			break
		}
	}
	if pickedLimit == 0 {
		t.Fatalf("failed to find a memory limit strictly between guard-free and full-WHERE join (lastSpecErr=%v lastFullErr=%v)", lastSpecErr, lastFullErr)
	}

	before := sqlReadCommittedDeltaRebaseHits.Load()
	affected, err := execUpdateInTx(ctx, sc, conn.mgr, rawTx, &staged, uStmt, nil, query.QueryOptions{MaxMemoryBytes: pickedLimit})
	if err != nil {
		t.Fatalf("execUpdateInTx with tight limit %d should fall back cleanly, got: %v", pickedLimit, err)
	}
	if err := rawTx.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if affected != 1 {
		t.Fatalf("affected = %d, want 1", affected)
	}
	if delta := sqlReadCommittedDeltaRebaseHits.Load() - before; delta != 0 {
		t.Fatalf("sqlReadCommittedDeltaRebaseHits delta = %d, want 0 after fallback", delta)
	}
	var b1, b2 int64
	if err := db.QueryRowContext(ctx, `SELECT balance FROM mem_acc WHERE id = 1`).Scan(&b1); err != nil {
		t.Fatalf("SELECT 1: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT balance FROM mem_acc WHERE id = 2`).Scan(&b2); err != nil {
		t.Fatalf("SELECT 2: %v", err)
	}
	if b1 != 90 || b2 != 100 {
		t.Fatalf("balances = (%d, %d), want (90, 100)", b1, b2)
	}
}

func TestDeltaRebase_StagedWriteSkipsTempRefreshLock(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, conn, cleanup := openDocRebaseTestDB(t)
	defer cleanup()

	meta := collections.CollectionMeta{
		Name: "accounts",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineDocument,
			DocumentFormat: collections.DocumentFormatJSON,
			DocumentConstraints: &collections.DocumentConstraints{
				OrderedPrimaryKeyIDs: true,
				Columns: []collections.DocumentColumnConstraint{
					{Name: "id", Type: collections.RowColInt64, DeclaredType: "INTEGER", PrimaryKey: true, NotNull: true},
					{Name: "balance", Type: collections.RowColInt64, DeclaredType: "BIGINT", NotNull: true},
				},
			},
		},
	}
	if _, _, err := conn.mgr.CreateCollectionWithStatus(meta); err != nil {
		t.Fatalf("CreateCollectionWithStatus: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id, balance) VALUES (1, 100)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	tx1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx tx1: %v", err)
	}
	defer func() { _ = tx1.Rollback() }()
	// Stage a delta rebase in tx1 draining balance from 100 -> 0 (no row lock held).
	if _, err := tx1.ExecContext(ctx, `UPDATE accounts SET balance = balance - 100 WHERE id = 1`); err != nil {
		t.Fatalf("tx1 stage drain: %v", err)
	}

	// Concurrently commit an unrelated update on id=1 so a refresh lock call
	// on tx1's already-staged key would observe a conflict.
	if _, err := db.ExecContext(ctx, `UPDATE accounts SET balance = balance + 20 WHERE id = 1`); err != nil {
		t.Fatalf("concurrent update: %v", err)
	}

	// Guard sees RYOW balance=0 (fails balance >= 10); because filterGuardedCandidates
	// restricts guarded updates to the initial qualifying set without waiting on locks,
	// it cleanly reports RowsAffected=0 with no ErrTxnConflict.
	res, err := tx1.ExecContext(ctx, `UPDATE accounts SET balance = balance - 10 WHERE id = 1 AND balance >= 10`)
	if err != nil {
		t.Fatalf("tx1 guarded update with staged write failed: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 0 {
		t.Fatalf("tx1 guarded RowsAffected = %d, want 0", n)
	}
	if err := tx1.Commit(); err != nil {
		t.Fatalf("tx1 Commit: %v", err)
	}
	var finalBal int64
	if err := db.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 1`).Scan(&finalBal); err != nil {
		t.Fatalf("SELECT final: %v", err)
	}
	if finalBal != 20 {
		t.Fatalf("final balance = %d, want 20", finalBal)
	}
}

func TestDeltaRebase_GuardedValuesExtraFromPredFallsBack(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, _, cleanup := openDocRebaseTestDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE accounts (id INT PRIMARY KEY, balance BIGINT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id, balance) VALUES (1, 100)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	before := sqlReadCommittedDeltaRebaseHits.Load()
	tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	res, err := tx.ExecContext(ctx, `UPDATE accounts SET balance = balance - v.amt FROM (VALUES (1, 10)) AS v(id, amt) WHERE accounts.id = v.id AND accounts.balance >= 50 AND v.amt > 0`)
	if err != nil {
		_ = tx.Rollback()
		t.Fatalf("UPDATE: %v", err)
	}
	n, _ := res.RowsAffected()
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if delta := sqlReadCommittedDeltaRebaseHits.Load() - before; delta != 0 {
		t.Fatalf("extra FROM pred + target guard delta rebase hits = %d, want 0", delta)
	}
	if n != 1 {
		t.Fatalf("RowsAffected = %d, want 1", n)
	}
}

func TestDeltaRebase_GuardedValuesZeroMatchFallsBackForErrors(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, _, cleanup := openDocRebaseTestDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE uuid_zero (id INT PRIMARY KEY, token UUID, balance BIGINT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO uuid_zero (id, token, balance) VALUES (1, '11111111-1111-1111-1111-111111111111', 100)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	before := sqlReadCommittedDeltaRebaseHits.Load()
	tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	// PK 999 does not exist (matchedIDs == 0), so the speculative fast path must
	// fall through to evalMultiDMLJoinWithRCLock to surface the invalid UUID literal error.
	_, err = tx.ExecContext(ctx, `UPDATE uuid_zero SET balance = balance + v.d FROM (VALUES (999, 10)) AS v(id, d) WHERE uuid_zero.id = v.id AND uuid_zero.token = 'not-a-uuid'`)
	_ = tx.Rollback()
	if delta := sqlReadCommittedDeltaRebaseHits.Load() - before; delta != 0 {
		t.Fatalf("zero-match guarded VALUES delta rebase hits = %d, want 0", delta)
	}
	if err == nil {
		t.Fatal("expected error for invalid UUID literal on zero-match guarded VALUES update, got nil")
	}
}

func TestDeltaRebase_OwnedGuardSurvivesArenaMutationAtCommit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, conn, cleanup := openDocRebaseTestDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE accounts (id INT PRIMARY KEY, status TEXT, balance BIGINT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id, status, balance) VALUES (1, 'open', 15)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	parsed, err := Parse(`UPDATE accounts SET balance = balance - 10 WHERE id = 1 AND status = 'open'`)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	uStmt := parsed.(*UpdateStmt)

	rawTx, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = rawTx.Abort() }()
	sc := &sqlConn{connector: conn, activeTx: rawTx}
	var staged map[string]map[string][]byte

	affected, err := execUpdateInTx(ctx, sc, conn.mgr, rawTx, &staged, uStmt, nil, query.QueryOptions{})
	if err != nil || affected != 1 {
		t.Fatalf("execUpdateInTx: affected=%d err=%v, want 1, nil", affected, err)
	}

	// Simulate parser-arena clear/reuse by mutating the original AST's
	// identifier slice and string literal bytes in place after staging.
	// (Use a string literal rather than a small int64 that may be interned.)
	whereAnd := uStmt.Where.(*BinaryExpr)
	guardBin := whereAnd.Right.(*BinaryExpr)
	guardBin.Left.(*IdentExpr).Parts[0] = "corrupted_col"
	lit := guardBin.Right.(*LiteralExpr)
	if len(lit.Val.Bytes) > 0 {
		lit.Val.Bytes[0] = 'X'
	}

	// Commit a competing update flipping status -> 'closed' so rawTx's
	// commit-time rebase MUST re-evaluate the ORIGINAL owned guard
	// (status = 'open') -> ErrTxnConflict / 40001.
	if _, err := db.ExecContext(ctx, `UPDATE accounts SET status = 'closed' WHERE id = 1`); err != nil {
		t.Fatalf("competing update: %v", err)
	}
	if err := rawTx.Commit(ctx); !isDocRebaseTxnConflictErr(err) {
		t.Fatalf("rawTx.Commit after arena mutation: got err=%v, want ErrTxnConflict / 40001", err)
	}
	var bal int64
	if err := db.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 1`).Scan(&bal); err != nil {
		t.Fatalf("SELECT balance: %v", err)
	}
	if bal != 15 {
		t.Fatalf("balance = %d, want 15", bal)
	}
}

func TestDeltaRebase_PointGuardValidatedWhenRowMissing(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, _, cleanup := openDocRebaseTestDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE uuid_miss (id INT PRIMARY KEY, token UUID, balance BIGINT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}

	tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	_, err = tx.ExecContext(ctx, `UPDATE uuid_miss SET balance = balance + 1 WHERE id = 999 AND token = 'not-a-uuid'`)
	_ = tx.Rollback()
	if err == nil {
		t.Fatal("expected invalid UUID compile error even when target PK is missing, got nil")
	}
}

func TestDeltaRebase_GuardedValuesUnsafeOrCastFallsBack(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, _, cleanup := openDocRebaseTestDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE sc_acc (id INT PRIMARY KEY, active INT, balance BIGINT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO sc_acc (id, active, balance) VALUES (1, 1, 100)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	before := sqlReadCommittedDeltaRebaseHits.Load()
	tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	res, err := tx.ExecContext(ctx, `UPDATE sc_acc SET balance = balance - v.amt FROM (VALUES (1, 10, 'not-a-num')) AS v(id, amt, label) WHERE sc_acc.id = v.id AND (sc_acc.active = 1 OR sc_acc.balance > CAST(v.label AS BIGINT))`)
	if err != nil {
		_ = tx.Rollback()
		t.Fatalf("short-circuit OR+CAST guard should succeed via fallback, got: %v", err)
	}
	n, _ := res.RowsAffected()
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if delta := sqlReadCommittedDeltaRebaseHits.Load() - before; delta != 0 {
		t.Fatalf("unsafe OR+CAST FROM guard delta rebase hits = %d, want 0", delta)
	}
	if n != 1 {
		t.Fatalf("RowsAffected = %d, want 1", n)
	}
	var bal int64
	if err := db.QueryRowContext(ctx, `SELECT balance FROM sc_acc WHERE id = 1`).Scan(&bal); err != nil {
		t.Fatalf("SELECT balance: %v", err)
	}
	if bal != 90 {
		t.Fatalf("balance = %d, want 90", bal)
	}
}

func TestDeltaRebase_GuardedValuesLargeInListBudgetFallback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, conn, cleanup := openDocRebaseTestDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE in_acc (id INT PRIMARY KEY, balance BIGINT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	const nRows = 16
	var insVals, fromVals []string
	for i := 1; i <= nRows; i++ {
		insVals = append(insVals, fmt.Sprintf("(%d, 50)", i))
		fromVals = append(fromVals, fmt.Sprintf("(%d, 10)", i))
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO in_acc (id, balance) VALUES `+strings.Join(insVals, ", ")); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	var inItems []string
	for i := 0; i < 64; i++ {
		inItems = append(inItems, fmt.Sprintf("%d", i+1))
	}
	// Guard references v.amt inside an IN list of 64 items across 16 rows:
	// nodeCount > 64 => estBytes > 16 * 64 * 128 = 131072 > 65536 budget.
	qStr := `UPDATE in_acc SET balance = balance - v.amt FROM (VALUES ` + strings.Join(fromVals, ", ") +
		`) AS v(id, amt) WHERE in_acc.id = v.id AND (in_acc.balance - v.amt) IN (` + strings.Join(inItems, ", ") + `)`
	parsed, err := Parse(qStr)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	uStmt := parsed.(*UpdateStmt)

	rawTx, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = rawTx.Abort() }()
	sc := &sqlConn{connector: conn, activeTx: rawTx}
	var staged map[string]map[string][]byte

	before := sqlReadCommittedDeltaRebaseHits.Load()
	affected, err := execUpdateInTx(ctx, sc, conn.mgr, rawTx, &staged, uStmt, nil, query.QueryOptions{MaxMemoryBytes: 65536})
	if err != nil {
		t.Fatalf("execUpdateInTx budget fallback failed: %v", err)
	}
	if err := rawTx.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if delta := sqlReadCommittedDeltaRebaseHits.Load() - before; delta != 0 {
		t.Fatalf("over-budget per-row guard expansion delta rebase hits = %d, want 0", delta)
	}
	if affected != nRows {
		t.Fatalf("affected = %d, want %d", affected, nRows)
	}
}

func TestDeltaRebase_EmptyPointIDValidatesGuard(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, _, cleanup := openDocRebaseTestDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE uuid_empty (_id TEXT PRIMARY KEY, token UUID, balance BIGINT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	_, err = tx.ExecContext(ctx, `UPDATE uuid_empty SET balance = balance + 1 WHERE _id = '' AND token = 'not-a-uuid'`)
	_ = tx.Rollback()
	if err == nil {
		t.Fatal("expected invalid UUID compile error for empty _id with guard, got nil")
	}
}

func TestDeltaRebase_GuardedValuesInAndLikeFromFallback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, _, cleanup := openDocRebaseTestDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE str_acc (id INT PRIMARY KEY, status TEXT, balance BIGINT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO str_acc (id, status, balance) VALUES (1, 'open', 100)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	cases := []struct {
		name string
		sql  string
	}{
		{"in_list_from_col", `UPDATE str_acc SET balance = balance - v.amt FROM (VALUES (1, 10, 'open')) AS v(id, amt, st) WHERE str_acc.id = v.id AND str_acc.status IN (v.st)`},
		{"like_pattern_from_col", `UPDATE str_acc SET balance = balance - v.amt FROM (VALUES (1, 10, 'op%')) AS v(id, amt, pat) WHERE str_acc.id = v.id AND str_acc.status LIKE v.pat`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			before := sqlReadCommittedDeltaRebaseHits.Load()
			tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
			if err != nil {
				t.Fatalf("BeginTx: %v", err)
			}
			res, err := tx.ExecContext(ctx, tc.sql)
			if !errors.Is(err, ErrUnsupportedSQL) {
				_ = tx.Rollback()
				t.Fatalf("%s: got res=%v err=%v, want ErrUnsupportedSQL via fallback", tc.name, res, err)
			}
			_ = tx.Rollback()
			if delta := sqlReadCommittedDeltaRebaseHits.Load() - before; delta != 0 {
				t.Fatalf("%s delta rebase hits = %d, want 0", tc.name, delta)
			}
		})
	}
}

func TestDeltaRebase_GuardedValuesJSONPathAliasConflictFallback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, _, cleanup := openDocRebaseTestDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE jp_acc (id INT PRIMARY KEY, v JSON, balance BIGINT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO jp_acc (id, v, balance) VALUES (1, '{"gate":"open"}', 100)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	// Target has a JSON column named `v` with gate='open', while the VALUES
	// source is also aliased as `v` with column `gate='closed'`. The normal
	// join resolves v->>'gate' through the source alias (no match, 0 rows);
	// our guard path MUST fail closed so it does not misclassify `v` as the
	// target JSON column and take the singleGuard branch.
	before := sqlReadCommittedDeltaRebaseHits.Load()
	tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	res, err := tx.ExecContext(ctx, `UPDATE jp_acc SET balance = balance - v.amt FROM (VALUES (1, 10, 'closed')) AS v(id, amt, gate) WHERE jp_acc.id = v.id AND v->>'gate' = 'open'`)
	if err != nil {
		_ = tx.Rollback()
		t.Fatalf("Exec: %v", err)
	}
	n, _ := res.RowsAffected()
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if delta := sqlReadCommittedDeltaRebaseHits.Load() - before; delta != 0 {
		t.Fatalf("JSON-path alias-conflict guard delta rebase hits = %d, want 0", delta)
	}
	if n != 0 {
		t.Fatalf("RowsAffected = %d, want 0 (source alias v must win over target JSON column v)", n)
	}
	var bal int64
	if err := db.QueryRowContext(ctx, `SELECT balance FROM jp_acc WHERE id = 1`).Scan(&bal); err != nil {
		t.Fatalf("SELECT balance: %v", err)
	}
	if bal != 100 {
		t.Fatalf("balance = %d, want 100", bal)
	}
}

func TestDocEngineDeltaRebase_NullableDocFieldFallsBackPreservingNull(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, conn, cleanup := openDocRebaseTestDB(t)
	defer cleanup()

	meta := collections.CollectionMeta{
		Name: "null_doc",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineDocument,
			DocumentFormat: collections.DocumentFormatTemplateV1,
			DocumentConstraints: &collections.DocumentConstraints{
				OrderedPrimaryKeyIDs: true,
				Columns: []collections.DocumentColumnConstraint{
					{Name: "id", Type: collections.RowColInt64, DeclaredType: "INTEGER", PrimaryKey: true, NotNull: true},
					{Name: "n", Type: collections.RowColInt64, DeclaredType: "BIGINT", NotNull: false},
				},
			},
		},
	}
	if _, _, err := conn.mgr.CreateCollectionWithStatus(meta); err != nil {
		t.Fatalf("CreateCollectionWithStatus: %v", err)
	}
	col, err := conn.mgr.OpenCollection("null_doc")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	pkID, err := collections.EncodeRowPrimaryKeyID(meta.Options.DocumentConstraints.Columns[0].ToRowColumnDef(), collections.RowValue{Int64: 1})
	if err != nil {
		t.Fatalf("EncodeRowPrimaryKeyID: %v", err)
	}
	var enc collections.TemplateV1Encoder
	rawDoc, err := enc.EncodeDocumentJSON([]byte(`{"id":1}`))
	if err != nil {
		t.Fatalf("EncodeDocumentJSON: %v", err)
	}
	if _, err := col.Insert(pkID, rawDoc); err != nil {
		t.Fatalf("col.Insert: %v", err)
	}

	before := sqlReadCommittedDeltaRebaseHits.Load()
	tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	res, err := tx.ExecContext(ctx, `UPDATE null_doc SET n = n + v.delta FROM (VALUES (1, 5)) AS v(id, delta) WHERE null_doc.id = v.id`)
	if err != nil {
		_ = tx.Rollback()
		t.Fatalf("UPDATE: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		_ = tx.Rollback()
		t.Fatalf("RowsAffected = %d, want 1", n)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if delta := sqlReadCommittedDeltaRebaseHits.Load() - before; delta != 0 {
		t.Fatalf("nullable DocumentConstraints delta rebase hits = %d, want 0", delta)
	}

	// Verify explicit null was preserved (matching ordinary UPDATE ... FROM).
	got, err := col.Get(pkID)
	if err != nil {
		t.Fatalf("col.Get: %v", err)
	}
	mat, err := col.NewStoredDocumentJSONMaterializer()
	if err != nil {
		t.Fatalf("NewStoredDocumentJSONMaterializer: %v", err)
	}
	defer func() { _ = mat.Close() }()
	js, err := mat.StoredDocumentJSON(got)
	if err != nil {
		t.Fatalf("StoredDocumentJSON: %v", err)
	}
	if !strings.Contains(string(js), `"n":null`) {
		t.Fatalf("expected explicit \"n\":null after nullable fallback update, got %s", string(js))
	}
}

func TestDeltaRebase_CastTargetUUIDFromGuardFallback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, _, cleanup := openDocRebaseTestDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE cu_acc (id INT PRIMARY KEY, txt TEXT, balance BIGINT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO cu_acc (id, txt, balance) VALUES (1, '11111111-1111-1111-1111-111111111111', 100)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	before := sqlReadCommittedDeltaRebaseHits.Load()
	tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	res, err := tx.ExecContext(ctx, `UPDATE cu_acc SET balance = balance + v.d FROM (VALUES (1, 10, 'not-a-uuid')) AS v(id, d, txt) WHERE cu_acc.id = v.id AND CAST(cu_acc.txt AS UUID) = v.txt`)
	if err != nil {
		_ = tx.Rollback()
		t.Fatalf("CAST(target AS UUID) = v.txt with non-UUID should not error: %v", err)
	}
	n, _ := res.RowsAffected()
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if delta := sqlReadCommittedDeltaRebaseHits.Load() - before; delta != 0 {
		t.Fatalf("CAST(target AS UUID) FROM guard delta rebase hits = %d, want 0", delta)
	}
	if n != 0 {
		t.Fatalf("RowsAffected = %d, want 0", n)
	}
}

func TestDeltaRebase_NestedCastInFromGuardFallback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, _, cleanup := openDocRebaseTestDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE ncu_acc (id INT PRIMARY KEY, txt TEXT, balance BIGINT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO ncu_acc (id, txt, balance) VALUES (1, '11111111-1111-1111-1111-111111111111', 100)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	targetQuals := map[string]struct{}{"ncu_acc": {}}
	targetCols := map[string]struct{}{"id": {}, "txt": {}, "balance": {}}
	fallbackUUID := &CastExpr{
		Expr:       &LiteralExpr{Val: query.StringValue("11111111-1111-1111-1111-111111111111")},
		TargetType: "UUID",
	}
	targetUUID := &CastExpr{
		Expr:       &IdentExpr{Parts: []string{"ncu_acc", "txt"}},
		TargetType: "UUID",
	}
	nestedCases := []struct {
		name string
		expr Expr
	}{
		{
			name: "func_arg_cast",
			expr: &BinaryExpr{
				Op:    query.OpEq,
				Left:  &FuncExpr{Name: "COALESCE", Args: []Expr{targetUUID, fallbackUUID}},
				Right: &IdentExpr{Parts: []string{"v", "txt"}},
			},
		},
		{
			name: "in_list_cast",
			expr: &InExpr{
				Child: &IdentExpr{Parts: []string{"v", "txt"}},
				List:  []Expr{targetUUID},
			},
		},
		{
			name: "like_pattern_cast",
			expr: &LikeExpr{
				Child:   &IdentExpr{Parts: []string{"v", "txt"}},
				Pattern: targetUUID,
			},
		},
	}
	for _, tc := range nestedCases {
		if !fromGuardHasUnsafeBindExpr(tc.expr, targetQuals, targetCols) {
			t.Fatalf("%s: expected fromGuardHasUnsafeBindExpr=true", tc.name)
		}
	}

	// End-to-end SQL check for COALESCE(CAST(t.txt AS UUID), ...) = v.txt with non-UUID text.
	before := sqlReadCommittedDeltaRebaseHits.Load()
	tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	res, err := tx.ExecContext(ctx, `UPDATE ncu_acc SET balance = balance + v.d FROM (VALUES (1, 10, 'not-a-uuid')) AS v(id, d, txt) WHERE ncu_acc.id = v.id AND COALESCE(CAST(ncu_acc.txt AS UUID), CAST('11111111-1111-1111-1111-111111111111' AS UUID)) = v.txt`)
	if err != nil {
		_ = tx.Rollback()
		t.Fatalf("COALESCE(CAST(target AS UUID), ...) = v.txt with non-UUID should not error: %v", err)
	}
	n, _ := res.RowsAffected()
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if delta := sqlReadCommittedDeltaRebaseHits.Load() - before; delta != 0 {
		t.Fatalf("nested CAST FROM guard delta rebase hits = %d, want 0", delta)
	}
	if n != 0 {
		t.Fatalf("RowsAffected = %d, want 0", n)
	}
}

func TestDeltaRebase_ValuesDupPreflightBoundedByMemLimit(t *testing.T) {
	from := &TableRef{
		Alias:         "v",
		ColumnAliases: []string{"id", "d"},
		Subquery: &SelectStmt{
			Values: [][]Expr{
				{&LiteralExpr{Val: query.Int64Value(1)}, &LiteralExpr{Val: query.Int64Value(1)}},
				{&LiteralExpr{Val: query.Int64Value(2)}, &LiteralExpr{Val: query.Int64Value(1)}},
				{&LiteralExpr{Val: query.Int64Value(3)}, &LiteralExpr{Val: query.Int64Value(1)}},
			},
		},
	}
	pkJoin := &BinaryExpr{
		Op:    query.OpEq,
		Left:  &IdentExpr{Parts: []string{"t", "id"}},
		Right: &IdentExpr{Parts: []string{"v", "id"}},
	}
	pkCol := collections.RowColumnDef{Name: "id", Type: collections.RowColInt64, PrimaryKey: true}
	if _, ok := valuesHasDuplicateJoinKeys(from, pkJoin, "t", "", pkCol, []string{"id", "bal"}, nil, 64); ok {
		t.Fatal("expected duplicate-key preflight to fail closed under tight 64-byte budget")
	}
	hasDup, ok := valuesHasDuplicateJoinKeys(from, pkJoin, "t", "", pkCol, []string{"id", "bal"}, nil, 4096)
	if !ok || hasDup {
		t.Fatalf("expected ok=true hasDup=false under 4096-byte budget, got ok=%v hasDup=%v", ok, hasDup)
	}
}

func TestDeltaRebase_SpeculativeSmallintOverflowRetriesUnderLock(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, _, cleanup := openDocRebaseTestDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE sm_acc (id INT PRIMARY KEY, balance SMALLINT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO sm_acc (id, balance) VALUES (1, 32767)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	tx1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx tx1: %v", err)
	}
	if _, err := tx1.ExecContext(ctx, `UPDATE sm_acc SET balance = 32766 WHERE id = 1`); err != nil {
		_ = tx1.Rollback()
		t.Fatalf("tx1 decrement: %v", err)
	}

	tx2, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		_ = tx1.Rollback()
		t.Fatalf("BeginTx tx2: %v", err)
	}
	done := make(chan error, 1)
	go func() {
		// tx2's snapshot sees 32767 -> speculative increment overflows SMALLINT (22003),
		// so it retries under lock, waits for tx1 to commit 32766, and succeeds with 32767.
		if _, err := tx2.ExecContext(ctx, `UPDATE sm_acc SET balance = balance + 1 WHERE id = 1 AND balance >= 0`); err != nil {
			_ = tx2.Rollback()
			done <- err
			return
		}
		done <- tx2.Commit()
	}()

	time.Sleep(50 * time.Millisecond)
	if err := tx1.Commit(); err != nil {
		t.Fatalf("tx1 Commit: %v", err)
	}
	if err := <-done; err != nil {
		t.Fatalf("tx2 guarded SMALLINT increment should retry under lock and succeed, got: %v", err)
	}
	var bal int64
	if err := db.QueryRowContext(ctx, `SELECT balance FROM sm_acc WHERE id = 1`).Scan(&bal); err != nil {
		t.Fatalf("SELECT balance: %v", err)
	}
	if bal != 32767 {
		t.Fatalf("balance = %d, want 32767", bal)
	}
}

func TestDeltaRebase_ByteaGuardColumnFailsClosed(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, _, cleanup := openDocRebaseTestDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE bytea_acc (id INT PRIMARY KEY, tag BYTEA, balance BIGINT NOT NULL) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO bytea_acc (id, tag, balance) VALUES (1, '\xdeadbeef', 100)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	before := sqlReadCommittedDeltaRebaseHits.Load()
	tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	res, err := tx.ExecContext(ctx, `UPDATE bytea_acc SET balance = balance + v.d FROM (VALUES (1, 10)) AS v(id, d) WHERE bytea_acc.id = v.id AND bytea_acc.tag = $1`, []byte{0xde, 0xad, 0xbe, 0xef})
	if err != nil {
		_ = tx.Rollback()
		t.Fatalf("UPDATE with BYTEA guard failed: %v", err)
	}
	n, _ := res.RowsAffected()
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if delta := sqlReadCommittedDeltaRebaseHits.Load() - before; delta != 0 {
		t.Fatalf("BYTEA guard delta rebase hits = %d, want 0", delta)
	}
	if n != 1 {
		t.Fatalf("RowsAffected = %d, want 1", n)
	}
	var bal int64
	if err := db.QueryRowContext(ctx, `SELECT balance FROM bytea_acc WHERE id = 1`).Scan(&bal); err != nil {
		t.Fatalf("SELECT balance: %v", err)
	}
	if bal != 110 {
		t.Fatalf("balance = %d, want 110", bal)
	}
}

func TestDeltaRebase_UnguardedSmallintOverflowRetriesUnderLock(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, conn, cleanup := openDocRebaseTestDB(t)
	defer cleanup()

	meta := collections.CollectionMeta{
		Name: "sm_doc_acc",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineDocument,
			DocumentFormat: collections.DocumentFormatTemplateV1,
			DocumentConstraints: &collections.DocumentConstraints{
				OrderedPrimaryKeyIDs: true,
				Columns: []collections.DocumentColumnConstraint{
					{Name: "id", Type: collections.RowColInt64, DeclaredType: "INTEGER", PrimaryKey: true, NotNull: true},
					{Name: "balance", Type: collections.RowColInt64, DeclaredType: "SMALLINT", NotNull: true},
				},
			},
		},
	}
	if _, _, err := conn.mgr.CreateCollectionWithStatus(meta); err != nil {
		t.Fatalf("CreateCollectionWithStatus: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO sm_doc_acc (id, balance) VALUES (1, 32767)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	tx1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx tx1: %v", err)
	}
	if _, err := tx1.ExecContext(ctx, `UPDATE sm_doc_acc SET balance = 32766 WHERE id = 1`); err != nil {
		_ = tx1.Rollback()
		t.Fatalf("tx1 decrement: %v", err)
	}

	tx2, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		_ = tx1.Rollback()
		t.Fatalf("BeginTx tx2: %v", err)
	}
	done := make(chan error, 1)
	go func() {
		// Unguarded SMALLINT document increment sees 32767 -> speculative 22003 overflow
		// retries under lock, waits for tx1 to commit 32766, and succeeds with 32767.
		if _, err := tx2.ExecContext(ctx, `UPDATE sm_doc_acc SET balance = balance + 1 WHERE id = 1`); err != nil {
			_ = tx2.Rollback()
			done <- err
			return
		}
		done <- tx2.Commit()
	}()

	time.Sleep(50 * time.Millisecond)
	if err := tx1.Commit(); err != nil {
		t.Fatalf("tx1 Commit: %v", err)
	}
	if err := <-done; err != nil {
		t.Fatalf("tx2 unguarded doc SMALLINT increment should retry under lock and succeed, got: %v", err)
	}
	var bal int64
	if err := db.QueryRowContext(ctx, `SELECT balance FROM sm_doc_acc WHERE id = 1`).Scan(&bal); err != nil {
		t.Fatalf("SELECT balance: %v", err)
	}
	if bal != 32767 {
		t.Fatalf("balance = %d, want 32767", bal)
	}
}

func TestDeltaRebase_JSONBContainsInFromGuardFallback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, _, cleanup := openDocRebaseTestDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE jb_acc (id INT PRIMARY KEY, balance BIGINT NOT NULL) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO jb_acc (id, balance) VALUES (1, 100)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	targetQuals := map[string]struct{}{"jb_acc": {}}
	targetCols := map[string]struct{}{"id": {}, "balance": {}}
	jbExpr := &BinaryExpr{
		Op: query.OpEq,
		Left: &BinaryExpr{
			Op:    query.OpGt,
			Left:  &IdentExpr{Parts: []string{"jb_acc", "balance"}},
			Right: &LiteralExpr{Val: query.Int64Value(0)},
		},
		Right: &BinaryExpr{
			Op:    query.OpJSONBContains,
			Left:  &IdentExpr{Parts: []string{"v", "j"}},
			Right: &IdentExpr{Parts: []string{"v", "k"}},
		},
	}
	if !fromGuardHasUnsafeBindExpr(jbExpr, targetQuals, targetCols) {
		t.Fatal("expected OpJSONBContains in FROM guard to fail closed")
	}

	before := sqlReadCommittedDeltaRebaseHits.Load()
	tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	res, err := tx.ExecContext(ctx, `UPDATE jb_acc SET balance = balance + v.d FROM (VALUES (1, 10, jsonb_build_object('a', 1), jsonb_build_object('a', 1))) AS v(id, d, j, k) WHERE jb_acc.id = v.id AND (jb_acc.balance > 0) = (v.j @> v.k)`)
	if err != nil {
		_ = tx.Rollback()
		t.Fatalf("UPDATE with JSONB @> in FROM guard failed: %v", err)
	}
	n, _ := res.RowsAffected()
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if delta := sqlReadCommittedDeltaRebaseHits.Load() - before; delta != 0 {
		t.Fatalf("JSONB @> FROM guard delta rebase hits = %d, want 0", delta)
	}
	if n != 1 {
		t.Fatalf("RowsAffected = %d, want 1", n)
	}
}

func TestDeltaRebase_CloneGuardParamsDeepCopiesNestedArrayElems(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, conn, cleanup := openDocRebaseTestDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE arr_param_acc (id INT PRIMARY KEY, status TEXT NOT NULL, balance BIGINT NOT NULL) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO arr_param_acc (id, status, balance) VALUES (1, 'open', 15)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	elemBytes := []byte("open")
	origElems := []query.Value{{Kind: query.KindString, Bytes: elemBytes}}
	params := []ParamValue{{Val: query.Value{Kind: query.KindArray, Elems: origElems}}}
	cloned := cloneGuardParams(params)
	// Mutate caller's element bytes and slice after cloning.
	copy(elemBytes, "xxxx")
	origElems[0] = query.StringValue("closed")
	if string(cloned[0].Val.Elems[0].Bytes) != "open" {
		t.Fatalf("cloneGuardParams did not deep-copy nested array element: got %q, want \"open\"", string(cloned[0].Val.Elems[0].Bytes))
	}

	// End-to-end check: mutate caller's nested array element between UPDATE and COMMIT.
	stmt, err := Parse(`UPDATE arr_param_acc SET balance = balance + 10 WHERE id = 1 AND status = ANY($1)`)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	uStmt := stmt.(*UpdateStmt)
	rawTx, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = rawTx.Abort() }()
	sc := &sqlConn{connector: conn, activeTx: rawTx}
	var staged map[string]map[string][]byte

	callBytes := []byte("open")
	callElems := []query.Value{{Kind: query.KindString, Bytes: callBytes}}
	callParams := []ParamValue{{Val: query.Value{Kind: query.KindArray, Elems: callElems}}}

	affected, err := execUpdateInTx(ctx, sc, conn.mgr, rawTx, &staged, uStmt, callParams, query.QueryOptions{})
	if err != nil || affected != 1 {
		t.Fatalf("execUpdateInTx: affected=%d err=%v, want 1, nil", affected, err)
	}

	// Mutate caller's nested array element from "open" to "closed" before commit.
	callElems[0] = query.StringValue("closed")
	if _, err := db.ExecContext(ctx, `UPDATE arr_param_acc SET status = 'closed' WHERE id = 1`); err != nil {
		t.Fatalf("competing update: %v", err)
	}
	if err := rawTx.Commit(ctx); !isDocRebaseTxnConflictErr(err) {
		t.Fatalf("rawTx.Commit after nested param mutation: got err=%v, want ErrTxnConflict / 40001", err)
	}
	var bal int64
	if err := db.QueryRowContext(ctx, `SELECT balance FROM arr_param_acc WHERE id = 1`).Scan(&bal); err != nil {
		t.Fatalf("SELECT balance: %v", err)
	}
	if bal != 15 {
		t.Fatalf("balance = %d, want 15", bal)
	}
}

func TestDocEngineDeltaRebase_PartialIndexFilterColFailsClosed(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, conn, cleanup := openDocRebaseTestDB(t)
	defer cleanup()

	meta := collections.CollectionMeta{
		Name: "pidx_doc",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineDocument,
			DocumentFormat: collections.DocumentFormatTemplateV1,
			DocumentConstraints: &collections.DocumentConstraints{
				OrderedPrimaryKeyIDs: true,
				Columns: []collections.DocumentColumnConstraint{
					{Name: "id", Type: collections.RowColInt64, DeclaredType: "INTEGER", PrimaryKey: true, NotNull: true},
					{Name: "email", Type: collections.RowColString, DeclaredType: "TEXT", NotNull: true},
					{Name: "balance", Type: collections.RowColInt64, DeclaredType: "BIGINT", NotNull: true},
				},
			},
		},
		Indexes: []collections.IndexDefinition{
			{
				Name:   "pidx_email_pos_bal",
				Field:  "email",
				Unique: true,
				PartialFilter: &collections.IndexPartialFilter{
					Conditions: []collections.IndexPartialCondition{
						{
							Field: "balance",
							Op:    collections.IndexPartialOpGt,
							Value: int64(0),
						},
					},
				},
			},
		},
	}
	if !isDocColCoveredByAnySecondaryIndex(meta, "balance") {
		t.Fatal("expected isDocColCoveredByAnySecondaryIndex to return true for partial-index filter column")
	}
	if _, _, err := conn.mgr.CreateCollectionWithStatus(meta); err != nil {
		t.Fatalf("CreateCollectionWithStatus: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO pidx_doc (id, email, balance) VALUES (1, 'a@example.com', 0)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	before := sqlReadCommittedDeltaRebaseHits.Load()
	tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	res, err := tx.ExecContext(ctx, `UPDATE pidx_doc SET balance = balance + 10 WHERE id = 1`)
	if err != nil {
		_ = tx.Rollback()
		t.Fatalf("UPDATE: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		_ = tx.Rollback()
		t.Fatalf("RowsAffected = %d, want 1", n)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if delta := sqlReadCommittedDeltaRebaseHits.Load() - before; delta != 0 {
		t.Fatalf("partial-index filter column delta rebase hits = %d, want 0", delta)
	}
}

func BenchmarkDeltaRebaseHotRow(b *testing.B) {
	cases := []struct {
		name   string
		engine collections.CollectionEngine
		format collections.DocumentFormat
		query  string
		init   int64
	}{
		{
			name:   "row_template_v1_unguarded",
			engine: collections.EngineRow,
			format: collections.DocumentFormatTemplateV1,
			query:  `UPDATE accounts SET balance = balance + 1 WHERE id = 1`,
			init:   0,
		},
		{
			name:   "doc_template_v1_unguarded",
			engine: collections.EngineDocument,
			format: collections.DocumentFormatTemplateV1,
			query:  `UPDATE accounts SET balance = balance + 1 WHERE id = 1`,
			init:   0,
		},
		{
			name:   "doc_json_unguarded",
			engine: collections.EngineDocument,
			format: collections.DocumentFormatJSON,
			query:  `UPDATE accounts SET balance = balance + 1 WHERE id = 1`,
			init:   0,
		},
		{
			name:   "doc_bson_unguarded",
			engine: collections.EngineDocument,
			format: collections.DocumentFormatBSON,
			query:  `UPDATE accounts SET balance = balance + 1 WHERE id = 1`,
			init:   0,
		},
		{
			name:   "row_template_v1_guarded",
			engine: collections.EngineRow,
			format: collections.DocumentFormatTemplateV1,
			query:  `UPDATE accounts SET balance = balance + 1 WHERE id = 1 AND balance >= 0`,
			init:   1_000_000,
		},
	}

	for _, bc := range cases {
		b.Run(bc.name, func(b *testing.B) {
			ctx := context.Background()
			drvConnector, err := (&treedbDriver{}).OpenConnector(b.TempDir())
			if err != nil {
				b.Fatalf("OpenConnector: %v", err)
			}
			conn := drvConnector.(*Connector)
			db := stdsql.OpenDB(conn)
			db.SetMaxOpenConns(64)
			db.SetMaxIdleConns(64)
			defer func() {
				_ = db.Close()
				_ = conn.Close()
			}()

			opts := collections.CollectionOptions{
				Engine:         bc.engine,
				DocumentFormat: bc.format,
			}
			if bc.engine == collections.EngineRow {
				opts.RowSchema = &collections.RowSchema{
					OrderedPrimaryKeyIDs: true,
					Columns: []collections.RowColumnDef{
						{Name: "id", Type: collections.RowColInt64, DeclaredType: "INTEGER", PrimaryKey: true, Nullable: false},
						{Name: "balance", Type: collections.RowColInt64, DeclaredType: "BIGINT", Nullable: false},
					},
				}
			} else {
				opts.DocumentConstraints = &collections.DocumentConstraints{
					OrderedPrimaryKeyIDs: true,
					Columns: []collections.DocumentColumnConstraint{
						{Name: "id", Type: collections.RowColInt64, DeclaredType: "INTEGER", PrimaryKey: true, NotNull: true},
						{Name: "balance", Type: collections.RowColInt64, DeclaredType: "BIGINT", NotNull: true},
					},
				}
			}
			if _, _, err := conn.mgr.CreateCollectionWithStatus(collections.CollectionMeta{Name: "accounts", Options: opts}); err != nil {
				b.Fatalf("CreateCollectionWithStatus: %v", err)
			}
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`INSERT INTO accounts (id, balance) VALUES (1, %d)`, bc.init)); err != nil {
				b.Fatalf("INSERT: %v", err)
			}

			b.ResetTimer()
			b.SetParallelism(32)
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
					if err != nil {
						b.Errorf("BeginTx: %v", err)
						return
					}
					if _, err := tx.ExecContext(ctx, bc.query); err != nil {
						_ = tx.Rollback()
						b.Errorf("Exec: %v", err)
						return
					}
					if err := tx.Commit(); err != nil {
						b.Errorf("Commit: %v", err)
						return
					}
				}
			})
		})
	}
}
