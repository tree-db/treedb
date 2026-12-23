package sql

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"treedb.dev/collections"
)

func hasSQLState(err error, code string) bool {
	if err == nil {
		return false
	}
	var se *SQLStateError
	if errors.As(err, &se) && se.Code == code {
		return true
	}
	return false
}

func isCheckViolationErr(err error) bool {
	return errors.Is(err, ErrCheckViolation) || hasSQLState(err, "23514")
}

func isNumericRangeErr(err error) bool {
	if err == nil {
		return false
	}
	return hasSQLState(err, "22003")
}

func TestSQLReadCommittedDeltaRebaseEligibilityMatrix(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	drvConnector, err := (&treedbDriver{}).OpenConnector(t.TempDir())
	if err != nil {
		t.Fatalf("OpenConnector: %v", err)
	}
	conn := drvConnector.(*Connector)
	db := stdsql.OpenDB(conn)
	defer func() {
		_ = db.Close()
		_ = conn.Close()
	}()
	db.SetMaxOpenConns(64)
	db.SetMaxIdleConns(64)
	mgr := conn.mgr

	stmts := []string{
		`CREATE TABLE acc (id INT PRIMARY KEY, balance BIGINT, email TEXT) ENGINE = row`,
		`CREATE UNIQUE INDEX acc_email_uidx ON acc (email)`,
		`INSERT INTO acc (id, balance, email) VALUES (1, 1000, 'a@example.com'), (2, 1000, 'b@example.com')`,

		`CREATE TABLE acc_deltas (id INT PRIMARY KEY, delta BIGINT) ENGINE = row`,
		`INSERT INTO acc_deltas (id, delta) VALUES (1, 10), (2, 20)`,

		`CREATE TABLE acc_chk (id INT PRIMARY KEY, balance BIGINT CHECK (balance >= 0)) ENGINE = row`,
		`INSERT INTO acc_chk (id, balance) VALUES (1, 1000), (2, 1000)`,

		`CREATE TABLE acc_uidx (id INT PRIMARY KEY, balance BIGINT UNIQUE) ENGINE = row`,
		`INSERT INTO acc_uidx (id, balance) VALUES (1, 100), (2, 200)`,

		`CREATE TABLE acc_types (id INT PRIMARY KEY, bal_i2 SMALLINT, bal_i4 INT, bal_i8 BIGINT, bal_f4 REAL, bal_f8 DOUBLE PRECISION) ENGINE = row`,
		`INSERT INTO acc_types (id, bal_i2, bal_i4, bal_i8, bal_f4, bal_f8) VALUES (1, 10, 100, 1000, 1.5, 2.5)`,

		`CREATE TABLE fk_parent (id INT PRIMARY KEY, balance BIGINT) ENGINE = row`,
		`CREATE TABLE fk_child (id INT PRIMARY KEY, parent_id INT REFERENCES fk_parent(id), balance BIGINT) ENGINE = row`,
		`INSERT INTO fk_parent (id, balance) VALUES (1, 1000)`,
		`INSERT INTO fk_child (id, parent_id, balance) VALUES (1, 1, 500)`,

		`CREATE TABLE trg_tbl (id INT PRIMARY KEY, balance BIGINT) ENGINE = row`,
		`CREATE TABLE trg_audit (id INT PRIMARY KEY, hits INT) ENGINE = row`,
		`INSERT INTO trg_tbl (id, balance) VALUES (1, 1000)`,
		`INSERT INTO trg_audit (id, hits) VALUES (1, 0)`,
		// Use non-delta SET in trigger body so trg_audit itself doesn't increment sqlReadCommittedDeltaRebaseHits.
		`CREATE FUNCTION trg_tbl_fn() RETURNS TRIGGER AS $$ UPDATE trg_audit SET hits = 99 WHERE id = 1; $$ LANGUAGE SQL`,
		`CREATE TRIGGER trg_tbl_after AFTER UPDATE ON trg_tbl FOR EACH ROW EXECUTE FUNCTION trg_tbl_fn()`,
	}
	for _, s := range stmts {
		if _, err := db.ExecContext(ctx, s); err != nil {
			t.Fatalf("setup %q: %v", s, err)
		}
	}
	// Create acc_oid with explicit DeclaredType="OID" to verify SQLTypeOID exclusion
	// end-to-end (sql/ddl.go declaredRowColumnType currently omits "OID").
	oidMeta := collections.CollectionMeta{
		Name: "acc_oid",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineRow,
			DocumentFormat: collections.DocumentFormatTemplateV1,
			RowSchema: &collections.RowSchema{
				OrderedPrimaryKeyIDs: true,
				Columns: []collections.RowColumnDef{
					{Name: "id", Type: collections.RowColInt64, DeclaredType: "INTEGER", PrimaryKey: true},
					{Name: "bal_oid", Type: collections.RowColInt64, DeclaredType: "OID"},
				},
			},
		},
	}
	if _, _, err := mgr.CreateCollectionWithStatus(oidMeta); err != nil {
		t.Fatalf("CreateCollectionWithStatus(acc_oid): %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO acc_oid (id, bal_oid) VALUES (1, 10)`); err != nil {
		t.Fatalf("INSERT acc_oid: %v", err)
	}

	runTx := func(t *testing.T, iso stdsql.IsolationLevel, query string) int64 {
		t.Helper()
		before := sqlReadCommittedDeltaRebaseHits.Load()
		tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: iso})
		if err != nil {
			t.Fatalf("BeginTx: %v", err)
		}
		if _, err := tx.ExecContext(ctx, query); err != nil {
			_ = tx.Rollback()
			t.Fatalf("Exec %q: %v", query, err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("Commit %q: %v", query, err)
		}
		return sqlReadCommittedDeltaRebaseHits.Load() - before
	}

	eligible := []struct {
		name string
		sql  string
	}{
		{"point_pk_add", `UPDATE acc SET balance = balance + 10 WHERE id = 1`},
		{"point_pk_sub", `UPDATE acc SET balance = balance - 5 WHERE id = 1`},
		{"update_from_values", `UPDATE acc SET balance = balance + v.delta FROM (VALUES (1, 10), (2, -5)) AS v(id, delta) WHERE acc.id = v.id`},
		{"update_from_values_sub", `UPDATE acc SET balance = balance - v.delta FROM (VALUES (1, 3), (2, 4)) AS v(id, delta) WHERE acc.id = v.id`},
		{"update_from_aliased", `UPDATE acc AS a SET balance = a.balance + v.delta FROM (VALUES (1, 1), (2, 2)) AS v(id, delta) WHERE a.id = v.id`},
		{"check_only_point", `UPDATE acc_chk SET balance = balance + 10 WHERE id = 1`},
		{"check_only_from_values", `UPDATE acc_chk SET balance = balance + v.delta FROM (VALUES (1, 10), (2, -10)) AS v(id, delta) WHERE acc_chk.id = v.id`},
		{"int2_point", `UPDATE acc_types SET bal_i2 = bal_i2 + 1 WHERE id = 1`},
		{"int4_point", `UPDATE acc_types SET bal_i4 = bal_i4 + 2 WHERE id = 1`},
		{"int8_point", `UPDATE acc_types SET bal_i8 = bal_i8 + 3 WHERE id = 1`},
	}
	for _, tc := range eligible {
		t.Run("eligible/"+tc.name, func(t *testing.T) {
			if delta := runTx(t, stdsql.LevelReadCommitted, tc.sql); delta != 1 {
				t.Fatalf("query %q: sqlReadCommittedDeltaRebaseHits delta = %d, want 1", tc.sql, delta)
			}
		})
	}

	ineligible := []struct {
		name     string
		iso      stdsql.IsolationLevel
		sql      string
		allowErr bool
	}{
		{"where_non_pk_point", stdsql.LevelReadCommitted, `UPDATE acc SET balance = balance + 1 WHERE id = 1 AND balance >= 100`, false},
		{"where_non_pk_from", stdsql.LevelReadCommitted, `UPDATE acc SET balance = balance + v.delta FROM (VALUES (1, 1)) AS v(id, delta) WHERE acc.id = v.id AND acc.balance >= 100`, false},
		{"where_top_level_or", stdsql.LevelReadCommitted, `UPDATE acc SET balance = balance + v.delta FROM (VALUES (1, 1)) AS v(id, delta) WHERE acc.id = v.id OR v.delta = 999`, false},
		{"where_subquery", stdsql.LevelReadCommitted, `UPDATE acc SET balance = balance + v.delta FROM (VALUES (1, 1)) AS v(id, delta) WHERE acc.id = v.id AND EXISTS (SELECT 1 FROM acc_chk WHERE id = 1)`, false},
		{"returning_point", stdsql.LevelReadCommitted, `UPDATE acc SET balance = balance + 1 WHERE id = 1 RETURNING id, balance`, false},
		{"returning_from", stdsql.LevelReadCommitted, `UPDATE acc SET balance = balance + v.delta FROM (VALUES (1, 1)) AS v(id, delta) WHERE acc.id = v.id RETURNING acc.id`, false},
		{"trigger_point", stdsql.LevelReadCommitted, `UPDATE trg_tbl SET balance = balance + 1 WHERE id = 1`, false},
		{"trigger_from", stdsql.LevelReadCommitted, `UPDATE trg_tbl SET balance = balance + v.delta FROM (VALUES (1, 1)) AS v(id, delta) WHERE trg_tbl.id = v.id`, false},
		{"fk_parent_point", stdsql.LevelReadCommitted, `UPDATE fk_parent SET balance = balance + 1 WHERE id = 1`, false},
		{"fk_child_point", stdsql.LevelReadCommitted, `UPDATE fk_child SET balance = balance + 1 WHERE id = 1`, false},
		{"fk_child_from", stdsql.LevelReadCommitted, `UPDATE fk_child SET balance = balance + v.delta FROM (VALUES (1, 1)) AS v(id, delta) WHERE fk_child.id = v.id`, false},
		{"unique_indexed_col", stdsql.LevelReadCommitted, `UPDATE acc_uidx SET balance = balance + 1 WHERE id = 1`, false},
		{"unique_indexed_col_from", stdsql.LevelReadCommitted, `UPDATE acc_uidx SET balance = balance + v.delta FROM (VALUES (1, 1)) AS v(id, delta) WHERE acc_uidx.id = v.id`, false},
		{"oid_col_point", stdsql.LevelReadCommitted, `UPDATE acc_oid SET bal_oid = bal_oid + 1 WHERE id = 1`, false},
		{"oid_col_from", stdsql.LevelReadCommitted, `UPDATE acc_oid SET bal_oid = bal_oid + v.delta FROM (VALUES (1, 1)) AS v(id, delta) WHERE acc_oid.id = v.id`, false},
		{"float4_col_point", stdsql.LevelReadCommitted, `UPDATE acc_types SET bal_f4 = bal_f4 + 1.0 WHERE id = 1`, false},
		{"float8_col_point", stdsql.LevelReadCommitted, `UPDATE acc_types SET bal_f8 = bal_f8 + 1.0 WHERE id = 1`, false},
		{"float8_col_from", stdsql.LevelReadCommitted, `UPDATE acc_types SET bal_f8 = bal_f8 + v.delta FROM (VALUES (1, 1.0)) AS v(id, delta) WHERE acc_types.id = v.id`, false},
		{"duplicate_assignment_col", stdsql.LevelReadCommitted, `UPDATE acc SET balance = balance + 1, balance = balance + 2 WHERE id = 1`, true},
		{"duplicate_assignment_from", stdsql.LevelReadCommitted, `UPDATE acc SET balance = balance + v.delta, balance = balance + 1 FROM (VALUES (1, 1)) AS v(id, delta) WHERE acc.id = v.id`, true},
		{"non_delta_set_point", stdsql.LevelReadCommitted, `UPDATE acc SET balance = 500 WHERE id = 1`, false},
		{"non_delta_set_from", stdsql.LevelReadCommitted, `UPDATE acc SET balance = v.delta FROM (VALUES (1, 500)) AS v(id, delta) WHERE acc.id = v.id`, false},
		{"from_volatile_expr", stdsql.LevelReadCommitted, `UPDATE acc SET balance = balance + (v.delta + CASE WHEN random() >= 0 THEN 1 ELSE 0 END) FROM (VALUES (1, 1)) AS v(id, delta) WHERE acc.id = v.id`, false},
		{"from_pg_catalog_volatile_expr", stdsql.LevelReadCommitted, `UPDATE acc SET balance = balance + (v.delta + CASE WHEN pg_catalog.random() >= 0 THEN 1 ELSE 0 END) FROM (VALUES (1, 1)) AS v(id, delta) WHERE acc.id = v.id`, false},
		{"from_target_rhs_ref", stdsql.LevelReadCommitted, `UPDATE acc SET balance = balance + (acc.balance - acc.balance + v.delta) FROM (VALUES (1, 1)) AS v(id, delta) WHERE acc.id = v.id`, false},
		{"update_from_self_join", stdsql.LevelReadCommitted, `UPDATE acc AS a SET balance = a.balance + b.balance FROM acc AS b WHERE a.id = b.id`, false},
		{"update_from_table_join", stdsql.LevelReadCommitted, `UPDATE acc SET balance = balance + d.delta FROM acc_deltas AS d WHERE acc.id = d.id`, false},
		{"update_from_subquery", stdsql.LevelReadCommitted, `UPDATE acc SET balance = balance + v.delta FROM (SELECT id, delta FROM acc_deltas) AS v WHERE acc.id = v.id`, false},
		{"update_from_values_volatile", stdsql.LevelReadCommitted, `UPDATE acc SET balance = balance + v.delta FROM (VALUES (1, CASE WHEN random() >= 0 THEN 1 ELSE 0 END)) AS v(id, delta) WHERE acc.id = v.id`, false},
		{"update_from_values_subquery", stdsql.LevelReadCommitted, `UPDATE acc SET balance = balance + v.delta FROM (VALUES (1, (SELECT delta FROM acc_deltas WHERE id = 1))) AS v(id, delta) WHERE acc.id = v.id`, false},
		{"repeatable_read_point", stdsql.LevelRepeatableRead, `UPDATE acc SET balance = balance + 1 WHERE id = 1`, false},
		{"repeatable_read_from", stdsql.LevelRepeatableRead, `UPDATE acc SET balance = balance + v.delta FROM (VALUES (1, 1)) AS v(id, delta) WHERE acc.id = v.id`, false},
		{"serializable_point", stdsql.LevelSerializable, `UPDATE acc SET balance = balance + 1 WHERE id = 1`, false},
		{"serializable_from", stdsql.LevelSerializable, `UPDATE acc SET balance = balance + v.delta FROM (VALUES (1, 1)) AS v(id, delta) WHERE acc.id = v.id`, false},
	}
	for _, tc := range ineligible {
		t.Run("ineligible/"+tc.name, func(t *testing.T) {
			if tc.allowErr {
				before := sqlReadCommittedDeltaRebaseHits.Load()
				tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: tc.iso})
				if err != nil {
					t.Fatalf("BeginTx: %v", err)
				}
				_, err = tx.ExecContext(ctx, tc.sql)
				if err != nil {
					_ = tx.Rollback()
				} else if err = tx.Commit(); err != nil {
					t.Fatalf("Commit %q: %v", tc.sql, err)
				}
				if delta := sqlReadCommittedDeltaRebaseHits.Load() - before; delta != 0 {
					t.Fatalf("query %q: sqlReadCommittedDeltaRebaseHits delta = %d, want 0", tc.sql, delta)
				}
				return
			}
			if delta := runTx(t, tc.iso, tc.sql); delta != 0 {
				t.Fatalf("query %q: sqlReadCommittedDeltaRebaseHits delta = %d, want 0", tc.sql, delta)
			}
		})
	}
}

func TestSQLReadCommittedDeltaRebaseMultiStmtContended(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	db, cleanup := openRCLockingTestDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE accounts (id INT PRIMARY KEY, balance BIGINT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE accounts: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE transfers (id BIGINT PRIMARY KEY, src INT, dst INT, amount BIGINT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE transfers: %v", err)
	}
	const numAccounts = 64
	var initVals []string
	const initBal = int64(1_000_000)
	for i := 1; i <= numAccounts; i++ {
		initVals = append(initVals, fmt.Sprintf("(%d, %d)", i, initBal))
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id, balance) VALUES `+strings.Join(initVals, ", ")); err != nil {
		t.Fatalf("INSERT accounts: %v", err)
	}

	const workers = 32
	const iters = 4
	const xfersPerTx = 256
	beforeHits := sqlReadCommittedDeltaRebaseHits.Load()

	var transferID atomic.Int64
	var conflicts atomic.Int64
	errCh := make(chan error, workers)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(wid int) {
			defer wg.Done()
			for it := 0; it < iters; it++ {
				dst := 2 + ((wid + it) % (numAccounts - 1))
				tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
				if err != nil {
					errCh <- fmt.Errorf("w%d it%d BeginTx: %w", wid, it, err)
					return
				}
				updSQL := fmt.Sprintf(
					`UPDATE accounts SET balance = balance + v.delta FROM (VALUES (1, -%d), (%d, %d)) AS v(id, delta) WHERE accounts.id = v.id`,
					xfersPerTx, dst, xfersPerTx,
				)
				if _, err := tx.ExecContext(ctx, updSQL); err != nil {
					_ = tx.Rollback()
					if isTxnConflictErr(err) {
						conflicts.Add(1)
						continue
					}
					errCh <- fmt.Errorf("w%d it%d UPDATE: %w", wid, it, err)
					return
				}
				base := transferID.Add(xfersPerTx) - xfersPerTx
				var b strings.Builder
				b.WriteString(`INSERT INTO transfers (id, src, dst, amount) VALUES `)
				for j := 0; j < xfersPerTx; j++ {
					if j > 0 {
						b.WriteByte(',')
					}
					fmt.Fprintf(&b, "(%d,1,%d,1)", base+int64(j)+1, dst)
				}
				if _, err := tx.ExecContext(ctx, b.String()); err != nil {
					_ = tx.Rollback()
					errCh <- fmt.Errorf("w%d it%d INSERT transfers: %w", wid, it, err)
					return
				}
				if err := tx.Commit(); err != nil {
					if isTxnConflictErr(err) {
						conflicts.Add(1)
						continue
					}
					errCh <- fmt.Errorf("w%d it%d Commit: %w", wid, it, err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("worker error: %v", err)
	}

	if c := conflicts.Load(); c != 0 {
		t.Fatalf("expected 0 40001 conflicts, got %d", c)
	}
	if hits := sqlReadCommittedDeltaRebaseHits.Load() - beforeHits; hits < workers*iters {
		t.Fatalf("sqlReadCommittedDeltaRebaseHits delta = %d, want >= %d", hits, workers*iters)
	}

	var sumBal int64
	if err := db.QueryRowContext(ctx, `SELECT SUM(balance) FROM accounts`).Scan(&sumBal); err != nil {
		t.Fatalf("SUM(balance): %v", err)
	}
	wantSum := int64(numAccounts) * initBal
	if sumBal != wantSum {
		t.Fatalf("SUM(balance) = %d, want %d", sumBal, wantSum)
	}
	var hotBal int64
	if err := db.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 1`).Scan(&hotBal); err != nil {
		t.Fatalf("hot balance: %v", err)
	}
	wantHot := initBal - int64(workers*iters*xfersPerTx)
	if hotBal != wantHot {
		t.Fatalf("hot account #1 balance = %d, want %d", hotBal, wantHot)
	}
	var xferCount int64
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM transfers`).Scan(&xferCount); err != nil {
		t.Fatalf("COUNT(transfers): %v", err)
	}
	if xferCount != int64(workers*iters*xfersPerTx) {
		t.Fatalf("COUNT(transfers) = %d, want %d", xferCount, workers*iters*xfersPerTx)
	}
}

func TestSQLReadCommittedDeltaRebaseNoLockAcrossStmt(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	db, cleanup := openRCLockingTestDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE accounts (id INT PRIMARY KEY, balance BIGINT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE accounts: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id, balance) VALUES (1, 100), (2, 100)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	tx1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("tx1 Begin: %v", err)
	}
	before := sqlReadCommittedDeltaRebaseHits.Load()
	if _, err := tx1.ExecContext(ctx, `UPDATE accounts SET balance = balance + v.delta FROM (VALUES (1, 10), (2, 20)) AS v(id, delta) WHERE accounts.id = v.id`); err != nil {
		_ = tx1.Rollback()
		t.Fatalf("tx1 UPDATE: %v", err)
	}
	if delta := sqlReadCommittedDeltaRebaseHits.Load() - before; delta != 1 {
		_ = tx1.Rollback()
		t.Fatalf("tx1 delta rebase hits = %d, want 1", delta)
	}

	// tx2 must complete and commit WITHOUT blocking on tx1's open transaction.
	done := make(chan error, 1)
	go func() {
		tx2, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			done <- err
			return
		}
		if _, err := tx2.ExecContext(ctx, `UPDATE accounts SET balance = balance + 5 WHERE id = 1`); err != nil {
			_ = tx2.Rollback()
			done <- err
			return
		}
		done <- tx2.Commit()
	}()
	select {
	case err := <-done:
		if err != nil {
			_ = tx1.Rollback()
			t.Fatalf("tx2 failed: %v", err)
		}
	case <-time.After(3 * time.Second):
		_ = tx1.Rollback()
		t.Fatalf("tx2 blocked on tx1's eligible delta-rebase UPDATE (row #1 was locked across statements!)")
	}

	// Also chain a second delta update inside tx1 before committing.
	if _, err := tx1.ExecContext(ctx, `UPDATE accounts SET balance = balance - 3 WHERE id = 1`); err != nil {
		_ = tx1.Rollback()
		t.Fatalf("tx1 second UPDATE: %v", err)
	}
	if err := tx1.Commit(); err != nil {
		t.Fatalf("tx1 Commit: %v", err)
	}

	var b1, b2 int64
	if err := db.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 1`).Scan(&b1); err != nil {
		t.Fatalf("select id=1: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 2`).Scan(&b2); err != nil {
		t.Fatalf("select id=2: %v", err)
	}
	// id=1: 100 + 5 (tx2) + 10 (tx1.1) - 3 (tx1.2) = 112
	if b1 != 112 || b2 != 120 {
		t.Fatalf("balances = (%d, %d), want (112, 120)", b1, b2)
	}
}

func TestSQLReadCommittedDeltaRebaseCheckAndOverflow(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	t.Run("concurrent_check_overdraft_protection", func(t *testing.T) {
		db, cleanup := openRCLockingTestDB(t)
		defer cleanup()

		if _, err := db.ExecContext(ctx, `CREATE TABLE accounts (id INT PRIMARY KEY, balance BIGINT CHECK (balance >= 0)) ENGINE = row`); err != nil {
			t.Fatalf("CREATE accounts: %v", err)
		}
		if _, err := db.ExecContext(ctx, `CREATE TABLE transfers (id INT PRIMARY KEY, amt BIGINT) ENGINE = row`); err != nil {
			t.Fatalf("CREATE transfers: %v", err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id, balance) VALUES (1, 500)`); err != nil {
			t.Fatalf("INSERT accounts: %v", err)
		}

		const workers = 16
		var committed, checkFailed atomic.Int64
		var startBarrier = make(chan struct{})
		var readyWG, doneWG sync.WaitGroup
		errCh := make(chan error, workers)

		for w := 0; w < workers; w++ {
			readyWG.Add(1)
			doneWG.Add(1)
			go func(wid int) {
				defer doneWG.Done()
				tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
				if err != nil {
					readyWG.Done()
					errCh <- err
					return
				}
				if _, err := tx.ExecContext(ctx, `UPDATE accounts SET balance = balance - 100 WHERE id = 1`); err != nil {
					_ = tx.Rollback()
					readyWG.Done()
					if isCheckViolationErr(err) {
						checkFailed.Add(1)
						return
					}
					errCh <- fmt.Errorf("w%d UPDATE: %w", wid, err)
					return
				}
				if _, err := tx.ExecContext(ctx, fmt.Sprintf(`INSERT INTO transfers (id, amt) VALUES (%d, 100)`, wid+1)); err != nil {
					_ = tx.Rollback()
					readyWG.Done()
					errCh <- fmt.Errorf("w%d INSERT transfer: %w", wid, err)
					return
				}
				readyWG.Done()
				<-startBarrier
				if err := tx.Commit(); err != nil {
					if isCheckViolationErr(err) {
						checkFailed.Add(1)
						return
					}
					errCh <- fmt.Errorf("w%d Commit: %w", wid, err)
					return
				}
				committed.Add(1)
			}(w)
		}
		readyWG.Wait()
		close(startBarrier)
		doneWG.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatalf("worker error: %v", err)
		}

		if gotC, gotF := committed.Load(), checkFailed.Load(); gotC != 5 || gotF != 11 {
			t.Fatalf("committed=%d checkFailed=%d, want committed=5 checkFailed=11", gotC, gotF)
		}
		var bal, xfers int64
		if err := db.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 1`).Scan(&bal); err != nil {
			t.Fatalf("select balance: %v", err)
		}
		if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM transfers`).Scan(&xfers); err != nil {
			t.Fatalf("count transfers: %v", err)
		}
		if bal != 0 || xfers != 5 {
			t.Fatalf("final balance=%d transfers=%d, want balance=0 transfers=5", bal, xfers)
		}
	})

	t.Run("int2_int4_int8_overflow_at_commit_and_stmt", func(t *testing.T) {
		db, cleanup := openRCLockingTestDB(t)
		defer cleanup()

		if _, err := db.ExecContext(ctx, `CREATE TABLE nums (id INT PRIMARY KEY, s2 SMALLINT, s4 INT, s8 BIGINT) ENGINE = row`); err != nil {
			t.Fatalf("CREATE nums: %v", err)
		}
		if _, err := db.ExecContext(ctx, fmt.Sprintf(`INSERT INTO nums (id, s2, s4, s8) VALUES (1, 32700, 2147483600, %d)`, int64(math.MaxInt64-60))); err != nil {
			t.Fatalf("INSERT nums: %v", err)
		}

		// Statement-time INT2 overflow: 32700 + 100 > 32767.
		txStmt, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("Begin: %v", err)
		}
		_, err = txStmt.ExecContext(ctx, `UPDATE nums SET s2 = s2 + 100 WHERE id = 1`)
		_ = txStmt.Rollback()
		if !isNumericRangeErr(err) {
			t.Fatalf("expected 22003 for stmt-time INT2 overflow, got: %v", err)
		}

		// Commit-time INT2 overflow: two concurrent +50 updates on 32700 (one commits 32750, other hits 32800 -> 22003).
		tx1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("tx1 Begin: %v", err)
		}
		tx2, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("tx2 Begin: %v", err)
		}
		if _, err := tx1.ExecContext(ctx, `UPDATE nums SET s2 = s2 + 50 WHERE id = 1`); err != nil {
			_ = tx1.Rollback()
			_ = tx2.Rollback()
			t.Fatalf("tx1 s2 + 50: %v", err)
		}
		if _, err := tx2.ExecContext(ctx, `UPDATE nums SET s2 = s2 + 50 WHERE id = 1`); err != nil {
			_ = tx1.Rollback()
			_ = tx2.Rollback()
			t.Fatalf("tx2 s2 + 50: %v", err)
		}
		if err := tx1.Commit(); err != nil {
			_ = tx2.Rollback()
			t.Fatalf("tx1 Commit: %v", err)
		}
		if err := tx2.Commit(); !isNumericRangeErr(err) {
			t.Fatalf("expected 22003 for commit-time INT2 overflow, got: %v", err)
		}

		// Commit-time INT4 overflow: 2147483600 + 40 + 40 -> 22003.
		tx1, _ = db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		tx2, _ = db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if _, err := tx1.ExecContext(ctx, `UPDATE nums SET s4 = s4 + 40 WHERE id = 1`); err != nil {
			t.Fatalf("tx1 s4 + 40: %v", err)
		}
		if _, err := tx2.ExecContext(ctx, `UPDATE nums SET s4 = s4 + 40 WHERE id = 1`); err != nil {
			t.Fatalf("tx2 s4 + 40: %v", err)
		}
		if err := tx1.Commit(); err != nil {
			t.Fatalf("tx1 Commit s4: %v", err)
		}
		if err := tx2.Commit(); !isNumericRangeErr(err) {
			t.Fatalf("expected 22003 for commit-time INT4 overflow, got: %v", err)
		}

		// Statement-time INT8 overflow: (MaxInt64-60) + 100 -> 22003.
		txStmt8, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("Begin INT8 stmt: %v", err)
		}
		_, err = txStmt8.ExecContext(ctx, `UPDATE nums SET s8 = s8 + 100 WHERE id = 1`)
		_ = txStmt8.Rollback()
		if !isNumericRangeErr(err) {
			t.Fatalf("expected 22003 for stmt-time INT8 overflow, got: %v", err)
		}

		// Commit-time INT8 overflow: (MaxInt64-60) + 40 + 40 -> 22003.
		tx1, _ = db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		tx2, _ = db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if _, err := tx1.ExecContext(ctx, `UPDATE nums SET s8 = s8 + 40 WHERE id = 1`); err != nil {
			t.Fatalf("tx1 s8 + 40: %v", err)
		}
		if _, err := tx2.ExecContext(ctx, `UPDATE nums SET s8 = s8 + 40 WHERE id = 1`); err != nil {
			t.Fatalf("tx2 s8 + 40: %v", err)
		}
		if err := tx1.Commit(); err != nil {
			t.Fatalf("tx1 Commit s8: %v", err)
		}
		if err := tx2.Commit(); !isNumericRangeErr(err) || !strings.Contains(strings.ToLower(err.Error()), "overflow") {
			t.Fatalf("expected SQLSTATE 22003 INT8 overflow error at commit, got: %v", err)
		}

		// MinInt64 subtraction in UPDATE ... FROM falls back to exact evaluation:
		// 0 - (-9223372036854775808) overflows; -1 - (-9223372036854775808) == MaxInt64.
		if _, err := db.ExecContext(ctx, `INSERT INTO nums (id, s2, s4, s8) VALUES (2, 0, 0, 0), (3, 0, 0, -1)`); err != nil {
			t.Fatalf("INSERT minint rows: %v", err)
		}
		beforeMinIntHits := sqlReadCommittedDeltaRebaseHits.Load()
		txNegOvf, _ := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		_, err = txNegOvf.ExecContext(ctx, `UPDATE nums SET s8 = s8 - v.d FROM (VALUES (2, -9223372036854775808)) AS v(id, d) WHERE nums.id = v.id`)
		_ = txNegOvf.Rollback()
		if !isNumericRangeErr(err) || !strings.Contains(strings.ToLower(err.Error()), "overflow") {
			t.Fatalf("expected SQLSTATE 22003 overflow error for 0 - MinInt64, got: %v", err)
		}
		txNegOK, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("Begin -1 - MinInt64: %v", err)
		}
		if _, err := txNegOK.ExecContext(ctx, `UPDATE nums SET s8 = s8 - v.d FROM (VALUES (3, -9223372036854775808)) AS v(id, d) WHERE nums.id = v.id`); err != nil {
			_ = txNegOK.Rollback()
			t.Fatalf("expected -1 - MinInt64 to succeed with MaxInt64, got: %v", err)
		}
		if err := txNegOK.Commit(); err != nil {
			t.Fatalf("Commit -1 - MinInt64: %v", err)
		}
		if d := sqlReadCommittedDeltaRebaseHits.Load() - beforeMinIntHits; d != 0 {
			t.Fatalf("MinInt64 subtraction should fall back (hits delta=%d, want 0)", d)
		}
		var s8Zero, s8Max int64
		if err := db.QueryRowContext(ctx, `SELECT s8 FROM nums WHERE id = 2`).Scan(&s8Zero); err != nil {
			t.Fatalf("select id=2: %v", err)
		}
		if err := db.QueryRowContext(ctx, `SELECT s8 FROM nums WHERE id = 3`).Scan(&s8Max); err != nil {
			t.Fatalf("select id=3: %v", err)
		}
		if s8Zero != 0 || s8Max != math.MaxInt64 {
			t.Fatalf("minint rows = (%d, %d), want (0, %d)", s8Zero, s8Max, int64(math.MaxInt64))
		}

		var s2, s4, s8 int64
		if err := db.QueryRowContext(ctx, `SELECT s2, s4, s8 FROM nums WHERE id = 1`).Scan(&s2, &s4, &s8); err != nil {
			t.Fatalf("select nums: %v", err)
		}
		if s2 != 32750 || s4 != 2147483640 || s8 != math.MaxInt64-20 {
			t.Fatalf("nums = (%d, %d, %d), want (32750, 2147483640, %d)", s2, s4, s8, int64(math.MaxInt64-20))
		}
	})
}

func TestSQLReadCommittedDeltaRebaseFallbackAndSavepoint(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	t.Run("non_pk_where_falls_back_to_lock", func(t *testing.T) {
		db, cleanup := openRCLockingTestDB(t)
		defer cleanup()

		if _, err := db.ExecContext(ctx, `CREATE TABLE accounts (id INT PRIMARY KEY, balance BIGINT) ENGINE = row`); err != nil {
			t.Fatalf("CREATE: %v", err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id, balance) VALUES (1, 500)`); err != nil {
			t.Fatalf("INSERT: %v", err)
		}

		tx1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("tx1 Begin: %v", err)
		}
		before := sqlReadCommittedDeltaRebaseHits.Load()
		if _, err := tx1.ExecContext(ctx, `UPDATE accounts SET balance = balance - 100 WHERE id = 1 AND balance >= 100`); err != nil {
			_ = tx1.Rollback()
			t.Fatalf("tx1 UPDATE: %v", err)
		}
		if delta := sqlReadCommittedDeltaRebaseHits.Load() - before; delta != 0 {
			_ = tx1.Rollback()
			t.Fatalf("expected delta rebase hits = 0 for non-PK WHERE, got %d", delta)
		}

		tx2Done := make(chan error, 1)
		tx2Started := make(chan struct{})
		go func() {
			tx2, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
			if err != nil {
				tx2Done <- err
				return
			}
			close(tx2Started)
			if _, err := tx2.ExecContext(ctx, `UPDATE accounts SET balance = balance - 50 WHERE id = 1 AND balance >= 100`); err != nil {
				_ = tx2.Rollback()
				tx2Done <- err
				return
			}
			tx2Done <- tx2.Commit()
		}()
		<-tx2Started
		select {
		case err := <-tx2Done:
			_ = tx1.Rollback()
			t.Fatalf("expected tx2 to block on #1150 row lock, but finished early: %v", err)
		case <-time.After(150 * time.Millisecond):
		}
		if err := tx1.Commit(); err != nil {
			t.Fatalf("tx1 Commit: %v", err)
		}
		if err := <-tx2Done; err != nil {
			t.Fatalf("tx2 after tx1 commit: %v", err)
		}
		var bal int64
		if err := db.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 1`).Scan(&bal); err != nil {
			t.Fatalf("select balance: %v", err)
		}
		if bal != 350 {
			t.Fatalf("balance = %d, want 350", bal)
		}
	})

	t.Run("multi_row_savepoint_rollback_check_and_overflow", func(t *testing.T) {
		db, cleanup := openRCLockingTestDB(t)
		defer cleanup()

		if _, err := db.ExecContext(ctx, `CREATE TABLE accounts (id INT PRIMARY KEY, balance BIGINT CHECK (balance >= 0), s2 SMALLINT) ENGINE = row`); err != nil {
			t.Fatalf("CREATE: %v", err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id, balance, s2) VALUES (1, 100, 32700), (2, 100, 10), (3, 100, 10)`); err != nil {
			t.Fatalf("INSERT: %v", err)
		}

		tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("Begin: %v", err)
		}
		// Earlier statement in the same tx must survive savepoint rollback of later failing statement.
		if _, err := tx.ExecContext(ctx, `UPDATE accounts SET balance = balance + 7 WHERE id = 3`); err != nil {
			_ = tx.Rollback()
			t.Fatalf("stmt1: %v", err)
		}
		// Row 1 succeeds (+10 -> 110), row 2 violates CHECK (-500 -> -400).
		if _, err := tx.ExecContext(ctx, `UPDATE accounts SET balance = balance + v.delta FROM (VALUES (1, 10), (2, -500)) AS v(id, delta) WHERE accounts.id = v.id`); !isCheckViolationErr(err) {
			_ = tx.Rollback()
			t.Fatalf("expected CHECK violation on row 2, got: %v", err)
		}
		// Row 2 succeeds (+10 -> 20), row 1 overflows SMALLINT (32700 + 100 -> 22003).
		if _, err := tx.ExecContext(ctx, `UPDATE accounts SET s2 = s2 + v.delta FROM (VALUES (2, 10), (1, 100)) AS v(id, delta) WHERE accounts.id = v.id`); !isNumericRangeErr(err) {
			_ = tx.Rollback()
			t.Fatalf("expected 22003 overflow on row 1, got: %v", err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("Commit: %v", err)
		}

		var b1, b2, b3, s1, s2 int64
		if err := db.QueryRowContext(ctx, `SELECT balance, s2 FROM accounts WHERE id = 1`).Scan(&b1, &s1); err != nil {
			t.Fatalf("select id=1: %v", err)
		}
		if err := db.QueryRowContext(ctx, `SELECT balance, s2 FROM accounts WHERE id = 2`).Scan(&b2, &s2); err != nil {
			t.Fatalf("select id=2: %v", err)
		}
		if err := db.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 3`).Scan(&b3); err != nil {
			t.Fatalf("select id=3: %v", err)
		}
		if b1 != 100 || b2 != 100 || b3 != 107 || s1 != 32700 || s2 != 10 {
			t.Fatalf("unexpected final state: b=(%d,%d,%d) s2=(%d,%d), want b=(100,100,107) s2=(32700,10)", b1, b2, b3, s1, s2)
		}
	})

	t.Run("null_balance_plus_delta_concurrent_with_non_null_commit", func(t *testing.T) {
		db, cleanup := openRCLockingTestDB(t)
		defer cleanup()

		if _, err := db.ExecContext(ctx, `CREATE TABLE accounts (id INT PRIMARY KEY, balance BIGINT, note TEXT) ENGINE = row`); err != nil {
			t.Fatalf("CREATE: %v", err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id, balance, note) VALUES (1, NULL, 'a'), (2, NULL, 'b')`); err != nil {
			t.Fatalf("INSERT: %v", err)
		}

		// Case 1: tx1 adds +10 while balance is NULL; tx2 concurrently sets id=1 to 50 and commits.
		// At commit rebase, tx1 must apply +10 to live balance 50 -> 60.
		// On id=2, tx2 only touches note (balance stays NULL), so tx1 must keep balance NULL.
		tx1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("tx1 Begin: %v", err)
		}
		before := sqlReadCommittedDeltaRebaseHits.Load()
		if _, err := tx1.ExecContext(ctx, `UPDATE accounts SET balance = balance + v.delta FROM (VALUES (1, 10), (2, 10)) AS v(id, delta) WHERE accounts.id = v.id`); err != nil {
			_ = tx1.Rollback()
			t.Fatalf("tx1 UPDATE: %v", err)
		}
		if delta := sqlReadCommittedDeltaRebaseHits.Load() - before; delta != 1 {
			_ = tx1.Rollback()
			t.Fatalf("tx1 delta rebase hits = %d, want 1", delta)
		}

		tx2, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			_ = tx1.Rollback()
			t.Fatalf("tx2 Begin: %v", err)
		}
		if _, err := tx2.ExecContext(ctx, `UPDATE accounts SET balance = 50 WHERE id = 1`); err != nil {
			_ = tx1.Rollback()
			_ = tx2.Rollback()
			t.Fatalf("tx2 UPDATE id=1: %v", err)
		}
		if _, err := tx2.ExecContext(ctx, `UPDATE accounts SET note = 'updated' WHERE id = 2`); err != nil {
			_ = tx1.Rollback()
			_ = tx2.Rollback()
			t.Fatalf("tx2 UPDATE id=2: %v", err)
		}
		if err := tx2.Commit(); err != nil {
			_ = tx1.Rollback()
			t.Fatalf("tx2 Commit: %v", err)
		}
		if err := tx1.Commit(); err != nil {
			t.Fatalf("tx1 Commit: %v", err)
		}

		var b1, b2 stdsql.NullInt64
		var note2 string
		if err := db.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 1`).Scan(&b1); err != nil {
			t.Fatalf("select id=1: %v", err)
		}
		if err := db.QueryRowContext(ctx, `SELECT balance, note FROM accounts WHERE id = 2`).Scan(&b2, &note2); err != nil {
			t.Fatalf("select id=2: %v", err)
		}
		if !b1.Valid || b1.Int64 != 60 {
			t.Fatalf("id=1 balance = %+v, want 60", b1)
		}
		if b2.Valid || note2 != "updated" {
			t.Fatalf("id=2 = (balance=%+v, note=%q), want (NULL, %q)", b2, note2, "updated")
		}
	})

	t.Run("self_join_and_table_join_exact_and_no_rebase", func(t *testing.T) {
		db, cleanup := openRCLockingTestDB(t)
		defer cleanup()

		stmts := []string{
			`CREATE TABLE t (id INT PRIMARY KEY, n BIGINT) ENGINE = row`,
			`INSERT INTO t (id, n) VALUES (1, 10), (2, 25)`,
			`CREATE TABLE accounts (id INT PRIMARY KEY, balance BIGINT) ENGINE = row`,
			`INSERT INTO accounts (id, balance) VALUES (1, 100), (2, 200)`,
			`CREATE TABLE deltas (id INT PRIMARY KEY, delta BIGINT) ENGINE = row`,
			`INSERT INTO deltas (id, delta) VALUES (1, 15), (2, -30)`,
		}
		for _, s := range stmts {
			if _, err := db.ExecContext(ctx, s); err != nil {
				t.Fatalf("setup %q: %v", s, err)
			}
		}

		before := sqlReadCommittedDeltaRebaseHits.Load()
		tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("Begin self-join: %v", err)
		}
		if _, err := tx.ExecContext(ctx, `UPDATE t AS a SET n = a.n + b.n FROM t AS b WHERE a.id = b.id`); err != nil {
			_ = tx.Rollback()
			t.Fatalf("self-join UPDATE: %v", err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("Commit self-join: %v", err)
		}
		if _, err := db.ExecContext(ctx, `UPDATE accounts SET balance = balance + d.delta FROM deltas AS d WHERE accounts.id = d.id`); err != nil {
			t.Fatalf("table-join UPDATE: %v", err)
		}
		if delta := sqlReadCommittedDeltaRebaseHits.Load() - before; delta != 0 {
			t.Fatalf("expected delta rebase hits = 0 for self-join and table-join, got %d", delta)
		}

		var n1, n2, b1, b2 int64
		if err := db.QueryRowContext(ctx, `SELECT n FROM t WHERE id = 1`).Scan(&n1); err != nil {
			t.Fatalf("select t id=1: %v", err)
		}
		if err := db.QueryRowContext(ctx, `SELECT n FROM t WHERE id = 2`).Scan(&n2); err != nil {
			t.Fatalf("select t id=2: %v", err)
		}
		if err := db.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 1`).Scan(&b1); err != nil {
			t.Fatalf("select accounts id=1: %v", err)
		}
		if err := db.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 2`).Scan(&b2); err != nil {
			t.Fatalf("select accounts id=2: %v", err)
		}
		if n1 != 20 || n2 != 50 || b1 != 115 || b2 != 170 {
			t.Fatalf("got t=(%d,%d) accounts=(%d,%d), want t=(20,50) accounts=(115,170)", n1, n2, b1, b2)
		}
	})

	t.Run("speculative_check_retries_under_row_lock", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			sql  string
		}{
			{"point_pk", `UPDATE accounts SET balance = balance - 1 WHERE id = 1`},
			{"from_values", `UPDATE accounts SET balance = balance - v.d FROM (VALUES (1, 1)) AS v(id, d) WHERE accounts.id = v.id`},
		} {
			t.Run(tc.name, func(t *testing.T) {
				db, cleanup := openRCLockingTestDB(t)
				defer cleanup()

				if _, err := db.ExecContext(ctx, `CREATE TABLE accounts (id INT PRIMARY KEY, balance BIGINT CHECK (balance >= 0)) ENGINE = row`); err != nil {
					t.Fatalf("CREATE: %v", err)
				}
				if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id, balance) VALUES (1, 0)`); err != nil {
					t.Fatalf("INSERT: %v", err)
				}

				tx1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
				if err != nil {
					t.Fatalf("tx1 Begin: %v", err)
				}
				// Non-delta SET holds the #1150 row lock on id=1 with uncommitted 0 -> 1.
				if _, err := tx1.ExecContext(ctx, `UPDATE accounts SET balance = 1 WHERE id = 1`); err != nil {
					_ = tx1.Rollback()
					t.Fatalf("tx1 UPDATE: %v", err)
				}

				tx2Started := make(chan struct{})
				tx2Done := make(chan error, 1)
				go func() {
					tx2, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
					if err != nil {
						tx2Done <- err
						return
					}
					close(tx2Started)
					if _, err := tx2.ExecContext(ctx, tc.sql); err != nil {
						_ = tx2.Rollback()
						tx2Done <- err
						return
					}
					tx2Done <- tx2.Commit()
				}()
				<-tx2Started
				select {
				case err := <-tx2Done:
					_ = tx1.Rollback()
					t.Fatalf("expected tx2 to block on tx1 after speculative CHECK failure, finished early: %v", err)
				case <-time.After(150 * time.Millisecond):
				}
				if err := tx1.Commit(); err != nil {
					t.Fatalf("tx1 Commit: %v", err)
				}
				if err := <-tx2Done; err != nil {
					t.Fatalf("tx2 after tx1 commit: %v", err)
				}
				var bal int64
				if err := db.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 1`).Scan(&bal); err != nil {
					t.Fatalf("select balance: %v", err)
				}
				if bal != 0 {
					t.Fatalf("balance = %d, want 0", bal)
				}
			})
		}
	})
}

// zipfExactSampler draws 0-based indices in [0, n) with exact P(k) ~ 1/(k+1)^s (s=1.0 allowed).
type zipfExactSampler struct {
	cdf []float64
}

func newZipfExactSampler(n int, s float64) *zipfExactSampler {
	cdf := make([]float64, n)
	var sum float64
	for i := 0; i < n; i++ {
		sum += 1.0 / math.Pow(float64(i+1), s)
		cdf[i] = sum
	}
	for i := range cdf {
		cdf[i] /= sum
	}
	return &zipfExactSampler{cdf: cdf}
}

func (z *zipfExactSampler) sample(rng *rand.Rand) int {
	u := rng.Float64()
	lo, hi := 0, len(z.cdf)-1
	for lo < hi {
		mid := (lo + hi) / 2
		if z.cdf[mid] < u {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

func BenchmarkSQLReadCommittedMultiStmtBatchContended(b *testing.B) {
	const numAccounts = 1024
	const initBal = int64(1_000_000_000)
	zipf := newZipfExactSampler(numAccounts, 1.0)

	cases := []struct {
		name      string
		clients   int
		batchSize int
		mode      string // "rebase-1153" or "pessimistic-1150"
	}{
		{"c=16/batch=64/pessimistic-1150", 16, 64, "pessimistic-1150"},
		{"c=16/batch=64/rebase-1153", 16, 64, "rebase-1153"},
		{"c=32/batch=64/pessimistic-1150", 32, 64, "pessimistic-1150"},
		{"c=32/batch=64/rebase-1153", 32, 64, "rebase-1153"},
		{"c=16/batch=256/pessimistic-1150", 16, 256, "pessimistic-1150"},
		{"c=16/batch=256/rebase-1153", 16, 256, "rebase-1153"},
		{"c=32/batch=256/pessimistic-1150", 32, 256, "pessimistic-1150"},
		{"c=32/batch=256/rebase-1153", 32, 256, "rebase-1153"},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			ctx := context.Background()
			db, cleanup := openRCLockingTestDB(b)
			defer cleanup()

			if _, err := db.ExecContext(ctx, `CREATE TABLE accounts (id INT PRIMARY KEY, balance BIGINT) ENGINE = row`); err != nil {
				b.Fatalf("CREATE accounts: %v", err)
			}
			if _, err := db.ExecContext(ctx, `CREATE TABLE transfers (id BIGINT PRIMARY KEY, src INT, dst INT, amount BIGINT) ENGINE = row`); err != nil {
				b.Fatalf("CREATE transfers: %v", err)
			}
			var initVals []string
			for i := 1; i <= numAccounts; i++ {
				initVals = append(initVals, fmt.Sprintf("(%d, %d)", i, initBal))
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id, balance) VALUES `+strings.Join(initVals, ", ")); err != nil {
				b.Fatalf("INSERT accounts: %v", err)
			}

			var whereSuffix string
			if tc.mode == "pessimistic-1150" {
				// Forces #1150 fallback cleanly by inspecting a non-PK column in WHERE.
				whereSuffix = ` AND accounts.balance >= -999999999999`
			}

			b.ReportAllocs()
			var conflicts, committed, workerSeq, xferSeq atomic.Int64
			beforeHits := sqlReadCommittedDeltaRebaseHits.Load()

			b.SetParallelism(tc.clients)
			b.ResetTimer()
			start := time.Now()
			b.RunParallel(func(pb *testing.PB) {
				wid := workerSeq.Add(1)
				rng := rand.New(rand.NewSource(wid*7919 + 17))
				deltas := make(map[int]int64, tc.batchSize)
				var ub, ib strings.Builder
				for pb.Next() {
					clear(deltas)
					baseID := xferSeq.Add(int64(tc.batchSize)) - int64(tc.batchSize)
					ib.Reset()
					ib.WriteString(`INSERT INTO transfers (id, src, dst, amount) VALUES `)
					for j := 0; j < tc.batchSize; j++ {
						src := 1 + zipf.sample(rng)
						dst := 1 + zipf.sample(rng)
						if dst == src {
							dst = (dst % numAccounts) + 1
						}
						deltas[src] -= 1
						deltas[dst] += 1
						if j > 0 {
							ib.WriteByte(',')
						}
						fmt.Fprintf(&ib, "(%d,%d,%d,1)", baseID+int64(j)+1, src, dst)
					}
					ub.Reset()
					ub.WriteString(`UPDATE accounts SET balance = balance + v.delta FROM (VALUES `)
					first := true
					for id, d := range deltas {
						if !first {
							ub.WriteByte(',')
						}
						first = false
						fmt.Fprintf(&ub, "(%d,%d)", id, d)
					}
					ub.WriteString(`) AS v(id, delta) WHERE accounts.id = v.id`)
					ub.WriteString(whereSuffix)

					tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
					if err != nil {
						b.Errorf("BeginTx: %v", err)
						return
					}
					if _, err := tx.ExecContext(ctx, ub.String()); err != nil {
						_ = tx.Rollback()
						if isTxnConflictErr(err) {
							conflicts.Add(1)
							continue
						}
						b.Errorf("UPDATE: %v", err)
						return
					}
					if _, err := tx.ExecContext(ctx, ib.String()); err != nil {
						_ = tx.Rollback()
						b.Errorf("INSERT: %v", err)
						return
					}
					if err := tx.Commit(); err != nil {
						if isTxnConflictErr(err) {
							conflicts.Add(1)
							continue
						}
						b.Errorf("Commit: %v", err)
						return
					}
					committed.Add(1)
				}
			})
			elapsed := time.Since(start).Seconds()
			b.ReportMetric(float64(conflicts.Load()), "40001")
			b.ReportMetric(float64(sqlReadCommittedDeltaRebaseHits.Load()-beforeHits), "rebase_hits")
			if elapsed > 0 {
				b.ReportMetric(float64(committed.Load())/elapsed, "tx/s")
			}
		})
	}
}
