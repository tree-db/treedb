package sql

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"encoding/json"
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

func openW5TxnTestDB(t testing.TB) (*stdsql.DB, *Connector, func()) {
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

func TestW5Txn_StageDeltaRebaseCommitTimeConflict_Race(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	db, _, cleanup := openW5TxnTestDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE accounts (id INT PRIMARY KEY, balance BIGINT, name TEXT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	const numRows = 64
	const initBal = int64(10_000)
	var initVals strings.Builder
	initVals.WriteString(`INSERT INTO accounts (id, balance, name) VALUES `)
	for i := 1; i <= numRows; i++ {
		if i > 1 {
			initVals.WriteByte(',')
		}
		fmt.Fprintf(&initVals, "(%d, %d, 'acct-%03d')", i, initBal, i)
	}
	if _, err := db.ExecContext(ctx, initVals.String()); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	// Deterministic commit-time conflict rebase AFTER stageDeltaRebases has
	// returned and closed stmtMat/stmtProj (both single-statement and chained
	// two-statement delta rebases on the exact same keys).
	t.Run("deterministic_post_close_commit_rebase", func(t *testing.T) {
		beforeHits := sqlReadCommittedDeltaRebaseHits.Load()

		tx1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("tx1 BeginTx: %v", err)
		}
		defer func() { _ = tx1.Rollback() }()

		// Statement 1 in tx1: stageDeltaRebases runs, uses stmtMat/stmtProj,
		// flips stagingActive=false, and closes stmtMat/stmtProj on return.
		if _, err := tx1.ExecContext(ctx, `
			UPDATE accounts
			SET balance = balance + v.delta
			FROM (VALUES (1, 100), (2, -50), (3, 25), (4, 10)) AS v(id, delta)
			WHERE accounts.id = v.id
		`); err != nil {
			t.Fatalf("tx1 UPDATE 1: %v", err)
		}
		// Statement 2 in tx1 chains a second rebase closure onto the same keys.
		if _, err := tx1.ExecContext(ctx, `
			UPDATE accounts
			SET balance = balance + v.delta
			FROM (VALUES (1, 20), (2, 15), (3, -5)) AS v(id, delta)
			WHERE accounts.id = v.id
		`); err != nil {
			t.Fatalf("tx1 UPDATE 2: %v", err)
		}

		// Commit a conflicting concurrent transaction tx2 touching the exact
		// same rows BEFORE tx1 commits so tx1.Commit() MUST invoke both chained
		// rebaseFn closures with stagingActive==false (after handles closed).
		tx2, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("tx2 BeginTx: %v", err)
		}
		if _, err := tx2.ExecContext(ctx, `
			UPDATE accounts
			SET balance = balance + v.delta
			FROM (VALUES (1, 500), (2, 200), (3, -100), (4, 40)) AS v(id, delta)
			WHERE accounts.id = v.id
		`); err != nil {
			_ = tx2.Rollback()
			t.Fatalf("tx2 UPDATE: %v", err)
		}
		if err := tx2.Commit(); err != nil {
			t.Fatalf("tx2 Commit: %v", err)
		}

		if err := tx1.Commit(); err != nil {
			t.Fatalf("tx1 Commit (post-close conflict rebase): %v", err)
		}

		if delta := sqlReadCommittedDeltaRebaseHits.Load() - beforeHits; delta < 3 {
			t.Fatalf("sqlReadCommittedDeltaRebaseHits delta = %d, want >= 3", delta)
		}

		want := map[int]int64{
			1: initBal + 100 + 20 + 500,
			2: initBal - 50 + 15 + 200,
			3: initBal + 25 - 5 - 100,
			4: initBal + 10 + 40,
		}
		for id, wantBal := range want {
			var gotBal int64
			var gotName string
			if err := db.QueryRowContext(ctx, fmt.Sprintf(`SELECT balance, name FROM accounts WHERE id = %d`, id)).Scan(&gotBal, &gotName); err != nil {
				t.Fatalf("SELECT id=%d: %v", id, err)
			}
			if gotBal != wantBal {
				t.Fatalf("id=%d balance = %d, want %d", id, gotBal, wantBal)
			}
			wantName := fmt.Sprintf("acct-%03d", id)
			if gotName != wantName {
				t.Fatalf("id=%d name = %q, want %q", id, gotName, wantName)
			}
		}
	})

	// High-contention concurrent multi-row delta rebase stress under -race.
	t.Run("concurrent_conflict_rebase_stress", func(t *testing.T) {
		const workers = 16
		const iters = 8
		beforeHits := sqlReadCommittedDeltaRebaseHits.Load()

		var wg sync.WaitGroup
		errCh := make(chan error, workers)
		var totalApplied atomic.Int64

		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func(wid int) {
				defer wg.Done()
				for it := 0; it < iters; it++ {
					tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
					if err != nil {
						errCh <- fmt.Errorf("w%d it%d BeginTx: %w", wid, it, err)
						return
					}
					dst1 := 5 + ((wid + it) % 10)
					dst2 := 15 + ((wid*3 + it) % 10)
					updSQL := fmt.Sprintf(
						`UPDATE accounts SET balance = balance + v.delta FROM (VALUES (5, -2), (%d, 1), (%d, 1)) AS v(id, delta) WHERE accounts.id = v.id`,
						dst1, dst2,
					)
					if dst1 == 5 {
						updSQL = fmt.Sprintf(
							`UPDATE accounts SET balance = balance + v.delta FROM (VALUES (5, -1), (%d, 1)) AS v(id, delta) WHERE accounts.id = v.id`,
							dst2,
						)
					}
					if _, err := tx.ExecContext(ctx, updSQL); err != nil {
						_ = tx.Rollback()
						errCh <- fmt.Errorf("w%d it%d UPDATE: %w", wid, it, err)
						return
					}
					if err := tx.Commit(); err != nil {
						errCh <- fmt.Errorf("w%d it%d Commit: %w", wid, it, err)
						return
					}
					totalApplied.Add(1)
				}
			}(w)
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatal(err)
		}

		if got := totalApplied.Load(); got != workers*iters {
			t.Fatalf("applied = %d, want %d", got, workers*iters)
		}
		if hits := sqlReadCommittedDeltaRebaseHits.Load() - beforeHits; hits < workers*iters {
			t.Fatalf("sqlReadCommittedDeltaRebaseHits delta = %d, want >= %d", hits, workers*iters)
		}
		// Net delta across accounts 5..24 is zero on every transaction.
		var sumBal int64
		if err := db.QueryRowContext(ctx, `SELECT SUM(balance) FROM accounts WHERE id >= 5 AND id <= 24`).Scan(&sumBal); err != nil {
			t.Fatalf("SUM: %v", err)
		}
		if wantSum := int64(20) * initBal; sumBal != wantSum {
			t.Fatalf("SUM(accounts 5..24) = %d, want %d", sumBal, wantSum)
		}
	})
}

func TestW5Txn_DeltaRebaseNullAndAlterTableAddColumn(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, _, cleanup := openW5TxnTestDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE acct_null (id INT PRIMARY KEY, balance BIGINT, label TEXT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `
		INSERT INTO acct_null (id, balance, label) VALUES
			(1, 100, 'nonnull'),
			(2, NULL, 'null_bal'),
			(3, 250, 'nonnull_2')
	`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	// 1. NULL + 10 must remain NULL while non-NULL rows increment via stageDeltaRebases.
	beforeHits := sqlReadCommittedDeltaRebaseHits.Load()
	tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE acct_null
		SET balance = balance + v.delta
		FROM (VALUES (1, 10), (2, 10), (3, -50)) AS v(id, delta)
		WHERE acct_null.id = v.id
	`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("UPDATE NULL test: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit NULL test: %v", err)
	}
	if delta := sqlReadCommittedDeltaRebaseHits.Load() - beforeHits; delta != 1 {
		t.Fatalf("sqlReadCommittedDeltaRebaseHits delta = %d, want 1", delta)
	}

	checkRow := func(id int, wantBalValid bool, wantBal int64, wantBonusValid bool, wantBonus int64, checkBonus bool) {
		t.Helper()
		var bal stdsql.NullInt64
		var bonus stdsql.NullInt64
		if checkBonus {
			if err := db.QueryRowContext(ctx, fmt.Sprintf(`SELECT balance, bonus FROM acct_null WHERE id = %d`, id)).Scan(&bal, &bonus); err != nil {
				t.Fatalf("SELECT id=%d: %v", id, err)
			}
		} else {
			if err := db.QueryRowContext(ctx, fmt.Sprintf(`SELECT balance FROM acct_null WHERE id = %d`, id)).Scan(&bal); err != nil {
				t.Fatalf("SELECT id=%d: %v", id, err)
			}
		}
		if bal.Valid != wantBalValid || (wantBalValid && bal.Int64 != wantBal) {
			t.Fatalf("id=%d balance = %+v, want valid=%v val=%d", id, bal, wantBalValid, wantBal)
		}
		if checkBonus && (bonus.Valid != wantBonusValid || (wantBonusValid && bonus.Int64 != wantBonus)) {
			t.Fatalf("id=%d bonus = %+v, want valid=%v val=%d", id, bonus, wantBonusValid, wantBonus)
		}
	}
	checkRow(1, true, 110, false, 0, false)
	checkRow(2, false, 0, false, 0, false)
	checkRow(3, true, 200, false, 0, false)

	// 2. ALTER TABLE ADD COLUMN: old rows lack 'bonus' in their stored template,
	// while newly inserted rows have either NULL or integer 'bonus'.
	if _, err := db.ExecContext(ctx, `ALTER TABLE acct_null ADD COLUMN bonus BIGINT`); err != nil {
		t.Fatalf("ALTER TABLE ADD COLUMN: %v", err)
	}
	if _, err := db.ExecContext(ctx, `
		INSERT INTO acct_null (id, balance, label, bonus) VALUES
			(4, 300, 'post_alter_val', 50),
			(5, NULL, 'post_alter_null_bal', 75),
			(6, 400, 'post_alter_null_bonus', NULL)
	`); err != nil {
		t.Fatalf("INSERT post-ALTER: %v", err)
	}

	// Stage multi-column delta rebase across pre-ALTER (1..3) and post-ALTER (4..6)
	// rows, plus trigger a commit-time conflict rebase on rows 1 and 4 so BOTH
	// shared stmtProj and post-close fallback projector paths are exercised!
	tx1, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("tx1 BeginTx post-ALTER: %v", err)
	}
	defer func() { _ = tx1.Rollback() }()
	if _, err := tx1.ExecContext(ctx, `
		UPDATE acct_null
		SET balance = balance + v.d1, bonus = bonus + v.d2
		FROM (VALUES
			(1, 5, 10),
			(2, 5, 10),
			(3, 5, 10),
			(4, 5, 10),
			(5, 5, 10),
			(6, 5, 10)
		) AS v(id, d1, d2)
		WHERE acct_null.id = v.id
	`); err != nil {
		t.Fatalf("tx1 post-ALTER UPDATE: %v", err)
	}

	tx2, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("tx2 BeginTx post-ALTER: %v", err)
	}
	if _, err := tx2.ExecContext(ctx, `
		UPDATE acct_null
		SET balance = balance + v.d1, bonus = bonus + v.d2
		FROM (VALUES (1, 100, 100), (4, 20, 30)) AS v(id, d1, d2)
		WHERE acct_null.id = v.id
	`); err != nil {
		_ = tx2.Rollback()
		t.Fatalf("tx2 post-ALTER UPDATE: %v", err)
	}
	if err := tx2.Commit(); err != nil {
		t.Fatalf("tx2 Commit post-ALTER: %v", err)
	}
	if err := tx1.Commit(); err != nil {
		t.Fatalf("tx1 Commit post-ALTER: %v", err)
	}

	checkRow(1, true, 110+5+100, false, 0, true) // pre-ALTER bonus is missing/NULL -> stays NULL
	checkRow(2, false, 0, false, 0, true)        // balance NULL, bonus missing -> both NULL
	checkRow(3, true, 200+5, false, 0, true)     // pre-ALTER bonus missing -> stays NULL
	checkRow(4, true, 300+5+20, true, 50+10+30, true)
	checkRow(5, false, 0, true, 75+10, true) // balance NULL stays NULL, bonus increments
	checkRow(6, true, 400+5, false, 0, true) // balance increments, bonus NULL stays NULL
}

func TestW5Txn_UpdateFromIncludeDocAndBatchedEnumParity(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, conn, cleanup := openW5TxnTestDB(t)
	defer cleanup()

	// 1. Table where _doc is NOT needed vs where _doc IS needed (undeclared field
	// on aliased target via stagedTemplateJSON, quoted _doc reference, and
	// generated column).
	if _, err := db.ExecContext(ctx, `CREATE TABLE doc_test (id INT PRIMARY KEY, balance BIGINT, note TEXT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE doc_test: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO doc_test (id, balance, note) VALUES (1, 100, 'a'), (2, 200, 'b')`); err != nil {
		t.Fatalf("INSERT doc_test: %v", err)
	}

	// 1a. PK + declared column update (includeDoc=false path) with table alias.
	tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx declared: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE doc_test AS d
		SET balance = d.balance + v.delta
		FROM (VALUES (1, 15), (2, 25)) AS v(id, delta)
		WHERE d.id = v.id
	`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("UPDATE declared alias: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit declared alias: %v", err)
	}

	// 1b. Update referencing undeclared field d.extra on aliased target inside
	// execUpdateInTx with stagedTemplateJSON carrying the undeclared JSON field
	// (must retain includeDoc=true so _doc fallback resolves d.extra).
	{
		rawTx, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
		if err != nil {
			t.Fatalf("BeginTransaction undeclared: %v", err)
		}
		staged := map[string]map[string][]byte{
			"doc_test": {
				string(encodeInt64PKID(1)): []byte(`{"id":1,"balance":115,"note":"a","extra":"tag-1"}`),
				string(encodeInt64PKID(2)): []byte(`{"id":2,"balance":225,"note":"b","extra":"tag-2"}`),
			},
		}
		parsed, err := ParseUncached(`
			UPDATE doc_test AS d
			SET note = v.tag
			FROM (VALUES (1, 'tag-1'), (2, 'tag-2')) AS v(id, tag)
			WHERE d.id = v.id AND d.extra = 'tag-1'
		`)
		if err != nil {
			_ = rawTx.Abort()
			t.Fatalf("Parse undeclared: %v", err)
		}
		affected, err := execUpdateInTx(ctx, nil, conn.mgr, rawTx, &staged, parsed.(*UpdateStmt), nil, query.QueryOptions{})
		if err != nil {
			_ = rawTx.Abort()
			t.Fatalf("execUpdateInTx undeclared d.extra: %v", err)
		}
		if affected != 1 {
			_ = rawTx.Abort()
			t.Fatalf("execUpdateInTx undeclared affected = %d, want 1", affected)
		}
		if err := rawTx.Commit(ctx); err != nil {
			t.Fatalf("Commit undeclared d.extra: %v", err)
		}
	}

	var b1, b2 int64
	var n1, n2 string
	if err := db.QueryRowContext(ctx, `SELECT balance, note FROM doc_test WHERE id = 1`).Scan(&b1, &n1); err != nil {
		t.Fatalf("SELECT 1: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT balance, note FROM doc_test WHERE id = 2`).Scan(&b2, &n2); err != nil {
		t.Fatalf("SELECT 2: %v", err)
	}
	if b1 != 115 || n1 != "tag-1" || b2 != 225 || n2 != "b" {
		t.Fatalf("got (1:%d,%q 2:%d,%q), want (1:115,tag-1 2:225,b)", b1, n1, b2, n2)
	}

	// 1c. Update referencing quoted "_doc" directly inside tx.
	tx, err = db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx _doc: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE doc_test
		SET balance = balance + 1
		FROM (VALUES (1, 1)) AS v(id, dummy)
		WHERE doc_test.id = v.id AND "doc_test._doc" IS NOT NULL
	`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("UPDATE _doc: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit _doc: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT balance FROM doc_test WHERE id = 1`).Scan(&b1); err != nil {
		t.Fatalf("SELECT 1 after _doc: %v", err)
	}
	if b1 != 116 {
		t.Fatalf("id=1 balance after _doc update = %d, want 116", b1)
	}

	// 1d. Generated column table updated via UPDATE ... FROM (VALUES ...) in tx.
	if _, err := db.ExecContext(ctx, `CREATE TABLE gen_doc_test (id INT PRIMARY KEY, balance BIGINT, doubled BIGINT GENERATED ALWAYS AS (balance * 2) STORED) ENGINE = row`); err != nil {
		t.Fatalf("CREATE gen_doc_test: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO gen_doc_test (id, balance) VALUES (1, 10), (2, 20)`); err != nil {
		t.Fatalf("INSERT gen_doc_test: %v", err)
	}
	tx, err = db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx gen: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE gen_doc_test
		SET balance = balance + v.d
		FROM (VALUES (1, 5), (2, -3)) AS v(id, d)
		WHERE gen_doc_test.id = v.id
	`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("UPDATE gen_doc_test: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit gen_doc_test: %v", err)
	}
	var gb1, gd1, gb2, gd2 int64
	if err := db.QueryRowContext(ctx, `SELECT balance, doubled FROM gen_doc_test WHERE id = 1`).Scan(&gb1, &gd1); err != nil {
		t.Fatalf("SELECT gen 1: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT balance, doubled FROM gen_doc_test WHERE id = 2`).Scan(&gb2, &gd2); err != nil {
		t.Fatalf("SELECT gen 2: %v", err)
	}
	if gb1 != 15 || gd1 != 30 || gb2 != 17 || gd2 != 34 {
		t.Fatalf("gen_doc_test got (1:%d,%d 2:%d,%d), want (1:15,30 2:17,34)", gb1, gd1, gb2, gd2)
	}

	// 2. Batched enum validation in execUpdateInTx: valid batch passes, invalid
	// enum in a later row fails with SQLSTATE 22P02 and mutates 0 rows.
	if _, err := db.ExecContext(ctx, `CREATE TYPE w5_status AS ENUM ('open', 'closed')`); err != nil {
		t.Fatalf("CREATE TYPE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE enum_orders (id INT PRIMARY KEY, status w5_status) ENGINE = row`); err != nil {
		t.Fatalf("CREATE enum_orders: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO enum_orders (id, status) VALUES (1, 'open'), (2, 'open'), (3, 'open')`); err != nil {
		t.Fatalf("INSERT enum_orders: %v", err)
	}

	tx, err = db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx enum valid: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE enum_orders
		SET status = v.st
		FROM (VALUES (1, 'closed'), (2, 'closed')) AS v(id, st)
		WHERE enum_orders.id = v.id
	`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("UPDATE enum valid: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit enum valid: %v", err)
	}

	tx, err = db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx enum invalid: %v", err)
	}
	defer func() { _ = tx.Rollback() }()
	_, err = tx.ExecContext(ctx, `
		UPDATE enum_orders
		SET status = v.st
		FROM (VALUES (1, 'open'), (2, 'bogus_status'), (3, 'closed')) AS v(id, st)
		WHERE enum_orders.id = v.id
	`)
	if !hasSQLState(err, "22P02") {
		t.Fatalf("invalid enum update err = %v, want SQLSTATE 22P02", err)
	}
	// Verify statement atomicity BEFORE rolling back tx so partial mutations
	// on row 1 cannot be masked by Rollback.
	var inTx1, inTx2, inTx3 string
	if err := tx.QueryRowContext(ctx, `SELECT status FROM enum_orders WHERE id = 1`).Scan(&inTx1); err != nil {
		t.Fatalf("in-tx SELECT enum 1: %v", err)
	}
	if err := tx.QueryRowContext(ctx, `SELECT status FROM enum_orders WHERE id = 2`).Scan(&inTx2); err != nil {
		t.Fatalf("in-tx SELECT enum 2: %v", err)
	}
	if err := tx.QueryRowContext(ctx, `SELECT status FROM enum_orders WHERE id = 3`).Scan(&inTx3); err != nil {
		t.Fatalf("in-tx SELECT enum 3: %v", err)
	}
	if inTx1 != "closed" || inTx2 != "closed" || inTx3 != "open" {
		t.Fatalf("in-tx enum_orders after rejected batch = (%q, %q, %q), want (closed, closed, open)", inTx1, inTx2, inTx3)
	}
	_ = tx.Rollback()
	var s1, s2, s3 string
	if err := db.QueryRowContext(ctx, `SELECT status FROM enum_orders WHERE id = 1`).Scan(&s1); err != nil {
		t.Fatalf("SELECT enum 1: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT status FROM enum_orders WHERE id = 2`).Scan(&s2); err != nil {
		t.Fatalf("SELECT enum 2: %v", err)
	}
	if err := db.QueryRowContext(ctx, `SELECT status FROM enum_orders WHERE id = 3`).Scan(&s3); err != nil {
		t.Fatalf("SELECT enum 3: %v", err)
	}
	if s1 != "closed" || s2 != "closed" || s3 != "open" {
		t.Fatalf("enum_orders after rejected batch = (%q, %q, %q), want (closed, closed, open)", s1, s2, s3)
	}
}

func TestW5Txn_ExecuteSelectInTx_PKInForUpdateAndArenaIsolation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	db, conn, cleanup := openW5TxnTestDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `
		CREATE TABLE select_slab_t (
			id INT PRIMARY KEY,
			balance BIGINT,
			active BOOLEAN,
			score DOUBLE PRECISION,
			name TEXT,
			payload BYTEA,
			extra JSONB
		) ENGINE = row
	`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}

	const totalRows = 1024
	const batchSize = 128
	for start := 1; start <= totalRows; start += batchSize {
		var sb strings.Builder
		sb.WriteString(`INSERT INTO select_slab_t (id, balance, active, score, name, payload, extra) VALUES `)
		end := start + batchSize - 1
		if end > totalRows {
			end = totalRows
		}
		for i := start; i <= end; i++ {
			if i > start {
				sb.WriteByte(',')
			}
			balExpr := fmt.Sprintf("%d", int64(i)*100)
			if i%17 == 0 {
				balExpr = "NULL"
			}
			activeExpr := "true"
			if i%2 == 0 {
				activeExpr = "false"
			}
			scoreVal := float64(i) + 0.25
			nameVal := fmt.Sprintf("user-name-%04d-padding-to-exercise-arena-reset", i)
			payloadHex := fmt.Sprintf("\\x%08x%08x", i, i*31)
			extraJSON := fmt.Sprintf(`{"k":%d,"tag":"tag-%04d","arr":[%d,%d]}`, i, i, i, i+1)
			fmt.Fprintf(&sb, "(%d, %s, %s, %.2f, '%s', '%s', '%s')",
				i, balExpr, activeExpr, scoreVal, nameVal, payloadHex, extraJSON)
		}
		if _, err := db.ExecContext(ctx, sb.String()); err != nil {
			t.Fatalf("INSERT %d..%d: %v", start, end, err)
		}
	}

	verifyRow := func(t *testing.T, id int, bal stdsql.NullInt64, active bool, score float64, name string, payload []byte, extraRaw string) {
		t.Helper()
		if id%17 == 0 {
			if bal.Valid {
				t.Fatalf("id=%d balance = %d, want NULL", id, bal.Int64)
			}
		} else if !bal.Valid || bal.Int64 != int64(id)*100 {
			t.Fatalf("id=%d balance = %+v, want %d", id, bal, int64(id)*100)
		}
		wantActive := id%2 != 0
		if active != wantActive {
			t.Fatalf("id=%d active = %v, want %v", id, active, wantActive)
		}
		wantScore := float64(id) + 0.25
		if math.Abs(score-wantScore) > 1e-9 {
			t.Fatalf("id=%d score = %v, want %v", id, score, wantScore)
		}
		wantName := fmt.Sprintf("user-name-%04d-padding-to-exercise-arena-reset", id)
		if name != wantName {
			t.Fatalf("id=%d name = %q, want %q", id, name, wantName)
		}
		wantPayload := []byte{
			byte(id >> 24), byte(id >> 16), byte(id >> 8), byte(id),
			byte((id * 31) >> 24), byte((id * 31) >> 16), byte((id * 31) >> 8), byte(id * 31),
		}
		if !bytes.Equal(payload, wantPayload) {
			t.Fatalf("id=%d payload = %x, want %x", id, payload, wantPayload)
		}
		var parsed map[string]any
		if err := json.Unmarshal([]byte(extraRaw), &parsed); err != nil {
			t.Fatalf("id=%d extra JSON %q unmarshal: %v", id, extraRaw, err)
		}
		if gotTag, _ := parsed["tag"].(string); gotTag != fmt.Sprintf("tag-%04d", id) {
			t.Fatalf("id=%d extra.tag = %q, want tag-%04d", id, gotTag, id)
		}
	}

	t.Run("zero_one_and_1024_matches_for_update_arena_isolation", func(t *testing.T) {
		tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("BeginTx: %v", err)
		}
		defer func() { _ = tx.Rollback() }()

		// 0 matches
		rows, err := tx.QueryContext(ctx, `SELECT id, balance, active, score, name, payload, extra FROM select_slab_t WHERE id IN (999998, 999999) ORDER BY id FOR UPDATE`)
		if err != nil {
			t.Fatalf("0-match query: %v", err)
		}
		if rows.Next() {
			_ = rows.Close()
			t.Fatalf("0-match query unexpectedly returned a row")
		}
		if err := rows.Close(); err != nil {
			t.Fatalf("0-match Close: %v", err)
		}

		// 1 match (single PK lookup)
		var (
			id      int
			bal     stdsql.NullInt64
			active  bool
			score   float64
			name    string
			payload []byte
			extra   string
		)
		if err := tx.QueryRowContext(ctx, `SELECT id, balance, active, score, name, payload, extra FROM select_slab_t WHERE id = 1 FOR UPDATE`).Scan(&id, &bal, &active, &score, &name, &payload, &extra); err != nil {
			t.Fatalf("1-match query: %v", err)
		}
		verifyRow(t, id, bal, active, score, name, payload, extra)

		// 1 match inside IN list (with missing IDs)
		rows, err = tx.QueryContext(ctx, `SELECT id, balance, active, score, name, payload, extra FROM select_slab_t WHERE id IN (42, 999991, 999992) ORDER BY id FOR UPDATE`)
		if err != nil {
			t.Fatalf("1-match IN query: %v", err)
		}
		cnt := 0
		for rows.Next() {
			if err := rows.Scan(&id, &bal, &active, &score, &name, &payload, &extra); err != nil {
				_ = rows.Close()
				t.Fatalf("1-match IN scan: %v", err)
			}
			verifyRow(t, id, bal, active, score, name, payload, extra)
			cnt++
		}
		_ = rows.Close()
		if cnt != 1 || id != 42 {
			t.Fatalf("1-match IN got count=%d id=%d, want 1, 42", cnt, id)
		}

		// All 1,024 rows via PK IN (...) ORDER BY id FOR UPDATE: collect ALL rows
		// into memory first and verify after scanning completes to prove no
		// aliasing across arena.Reset() or slab chunks.
		var inList strings.Builder
		for i := totalRows; i >= 1; i-- {
			if i < totalRows {
				inList.WriteByte(',')
			}
			fmt.Fprintf(&inList, "%d", i)
		}
		q1024 := fmt.Sprintf(`SELECT id, balance, active, score, name, payload, extra FROM select_slab_t WHERE id IN (%s) ORDER BY id FOR UPDATE`, inList.String())
		rows, err = tx.QueryContext(ctx, q1024)
		if err != nil {
			t.Fatalf("1024-match query: %v", err)
		}
		type capturedRow struct {
			id      int
			bal     stdsql.NullInt64
			active  bool
			score   float64
			name    string
			payload []byte
			extra   string
		}
		captured := make([]capturedRow, 0, totalRows)
		for rows.Next() {
			var r capturedRow
			if err := rows.Scan(&r.id, &r.bal, &r.active, &r.score, &r.name, &r.payload, &r.extra); err != nil {
				_ = rows.Close()
				t.Fatalf("1024-match scan: %v", err)
			}
			captured = append(captured, r)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			t.Fatalf("1024-match rows.Err: %v", err)
		}
		_ = rows.Close()
		if len(captured) != totalRows {
			t.Fatalf("1024-match len = %d, want %d", len(captured), totalRows)
		}
		for i, r := range captured {
			wantID := i + 1
			if r.id != wantID {
				t.Fatalf("row %d id = %d, want %d", i, r.id, wantID)
			}
			verifyRow(t, r.id, r.bal, r.active, r.score, r.name, r.payload, r.extra)
		}

		// LIMIT + OFFSET (stopAfter > 0) with ORDER BY name DESC
		rows, err = tx.QueryContext(ctx, `SELECT id, balance, active, score, name, payload, extra FROM select_slab_t WHERE id IN (1,2,3,4,5,6,7,8,9,10) ORDER BY name DESC LIMIT 3 OFFSET 2`)
		if err != nil {
			t.Fatalf("LIMIT/OFFSET query: %v", err)
		}
		var limIDs []int
		for rows.Next() {
			if err := rows.Scan(&id, &bal, &active, &score, &name, &payload, &extra); err != nil {
				_ = rows.Close()
				t.Fatalf("LIMIT/OFFSET scan: %v", err)
			}
			verifyRow(t, id, bal, active, score, name, payload, extra)
			limIDs = append(limIDs, id)
		}
		_ = rows.Close()
		wantLim := []int{8, 7, 6}
		if len(limIDs) != len(wantLim) || limIDs[0] != 8 || limIDs[1] != 7 || limIDs[2] != 6 {
			t.Fatalf("LIMIT/OFFSET ids = %v, want %v", limIDs, wantLim)
		}

		if err := tx.Commit(); err != nil {
			t.Fatalf("Commit: %v", err)
		}
	})

	t.Run("tight_max_memory_bytes_fallback_and_limit", func(t *testing.T) {
		col, err := conn.mgr.OpenCollection("select_slab_t")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		tx, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
		if err != nil {
			t.Fatalf("BeginTransaction: %v", err)
		}
		defer func() { _ = tx.Abort() }()

		stmt, err := Parse(`SELECT id, balance, name FROM select_slab_t WHERE id IN (1,2,3,4,5,6,7,8,9,10) ORDER BY id FOR UPDATE`)
		if err != nil {
			t.Fatalf("Parse: %v", err)
		}
		sel := stmt.(*SelectStmt)

		// Tight MaxMemoryBytes: small enough that (avail/4) cannot fit a 16-row
		// chunk (~3840 bytes -> needs ~15 KiB headroom), forcing exact 1-row
		// standalone fallback, yet large enough for 10 rows (~5 KiB total).
		_, res, err := executeSelectInTx(ctx, col, conn.mgr, tx, nil, sel, nil, query.QueryOptions{MaxMemoryBytes: 8192})
		if err != nil {
			t.Fatalf("executeSelectInTx tight MaxMemoryBytes=8192: %v", err)
		}
		if len(res.Rows) != 10 {
			t.Fatalf("tight MaxMemoryBytes=8192 rows = %d, want 10", len(res.Rows))
		}
		for i, r := range res.Rows {
			if got := r.Values[0].I64; got != int64(i+1) {
				t.Fatalf("row %d id = %d, want %d", i, got, i+1)
			}
			wantName := fmt.Sprintf("user-name-%04d-padding-to-exercise-arena-reset", i+1)
			if got := r.Values[2].AsString(); got != wantName {
				t.Fatalf("row %d name = %q, want %q", i, got, wantName)
			}
		}

		// Exceedingly tight MaxMemoryBytes must still return ErrMemoryLimitExceeded.
		_, _, err = executeSelectInTx(ctx, col, conn.mgr, tx, nil, sel, nil, query.QueryOptions{MaxMemoryBytes: 512})
		if !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("executeSelectInTx MaxMemoryBytes=512 err = %v, want ErrMemoryLimitExceeded", err)
		}

		// Single-ID point lookup with ORDER BY validates ORDER BY without
		// retaining/charging unused orderVals.
		ptStmt, err := Parse(`SELECT id, balance FROM select_slab_t WHERE id = 1 ORDER BY name FOR UPDATE`)
		if err != nil {
			t.Fatalf("Parse single-ID ORDER BY: %v", err)
		}
		_, ptRes, err := executeSelectInTx(ctx, col, conn.mgr, tx, nil, ptStmt.(*SelectStmt), nil, query.QueryOptions{MaxMemoryBytes: 512})
		if err != nil {
			t.Fatalf("single-ID ORDER BY MaxMemoryBytes=512: %v", err)
		}
		if len(ptRes.Rows) != 1 || ptRes.Rows[0].Values[0].I64 != 1 {
			t.Fatalf("single-ID ORDER BY rows = %+v, want [id=1]", ptRes.Rows)
		}

		// Release tx's FOR UPDATE row locks before starting rrTx on the same keys.
		_ = tx.Abort()

		// Non-RC locking SELECT with ORDER BY ... LIMIT 1 bounds outRows capacity.
		rrTx, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationRepeatableRead})
		if err != nil {
			t.Fatalf("BeginTransaction RR: %v", err)
		}
		defer func() { _ = rrTx.Abort() }()
		limStmt, err := Parse(`SELECT id, balance, name FROM select_slab_t WHERE id IN (1,2,3,4,5,6,7,8,9,10) ORDER BY id LIMIT 1 FOR UPDATE`)
		if err != nil {
			t.Fatalf("Parse RR LIMIT 1: %v", err)
		}
		_, limRes, err := executeSelectInTx(ctx, col, conn.mgr, rrTx, nil, limStmt.(*SelectStmt), nil, query.QueryOptions{})
		if err != nil {
			t.Fatalf("executeSelectInTx RR LIMIT 1: %v", err)
		}
		if len(limRes.Rows) != 1 || cap(limRes.Rows) != 1 || limRes.Rows[0].Values[0].I64 != 1 {
			t.Fatalf("RR LIMIT 1 len/cap=%d/%d id=%v, want 1/1 id=1", len(limRes.Rows), cap(limRes.Rows), limRes.Rows)
		}

		// Non-RC unbounded locking SELECT with OFFSET preallocates exact maxOut.
		offStmt, err := Parse(`SELECT id, balance FROM select_slab_t WHERE id IN (1,2,3,4,5,6,7,8,9,10) ORDER BY id OFFSET 3 FOR UPDATE`)
		if err != nil {
			t.Fatalf("Parse RR OFFSET 3: %v", err)
		}
		_, offRes, err := executeSelectInTx(ctx, col, conn.mgr, rrTx, nil, offStmt.(*SelectStmt), nil, query.QueryOptions{})
		if err != nil {
			t.Fatalf("executeSelectInTx RR OFFSET 3: %v", err)
		}
		if len(offRes.Rows) != 7 || cap(offRes.Rows) != 7 || offRes.Rows[0].Values[0].I64 != 4 {
			t.Fatalf("RR OFFSET 3 len/cap=%d/%d first=%v, want 7/7 first=4", len(offRes.Rows), cap(offRes.Rows), offRes.Rows)
		}
		_ = rrTx.Abort()

		// Point-lookup locking SELECT consumed by OFFSET must still acquire and
		// hold the row lock without evaluating fallible projections (1 / 0) so
		// it succeeds with 0 rows while a concurrent FOR UPDATE NOWAIT fails.
		txLock, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("BeginTx txLock: %v", err)
		}
		defer func() { _ = txLock.Rollback() }()
		rows, err := txLock.QueryContext(ctx, `SELECT 1 / 0 FROM select_slab_t WHERE id = 1 OFFSET 1 FOR UPDATE`)
		if err != nil {
			t.Fatalf("txLock point OFFSET 1 FOR UPDATE (fallible projection): %v", err)
		}
		if rows.Next() {
			_ = rows.Close()
			t.Fatalf("expected 0 rows for point lookup with OFFSET 1")
		}
		_ = rows.Close()

		txNowait, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("BeginTx txNowait: %v", err)
		}
		defer func() { _ = txNowait.Rollback() }()
		_, nowaitErr := txNowait.QueryContext(ctx, `SELECT id FROM select_slab_t WHERE id = 1 FOR UPDATE NOWAIT`)
		if !errors.Is(nowaitErr, collections.ErrLockNotAvailable) && !hasSQLState(nowaitErr, "55P03") {
			t.Fatalf("concurrent FOR UPDATE NOWAIT err = %v, want ErrLockNotAvailable / SQLSTATE 55P03 (row must stay locked after OFFSET 1)", nowaitErr)
		}
		_ = txNowait.Rollback()
		_ = txLock.Rollback()
	})
}

func TestW5Txn_ExecuteSelectInTx_MaxIntLimitWithOffsetNoOverflow(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, _, cleanup := openW5TxnTestDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE maxlim_t (id INT PRIMARY KEY, val BIGINT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO maxlim_t (id, val) VALUES (1, 10), (2, 20), (3, 30), (4, 40)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	queries := []struct {
		name string
		sql  string
		want []int64
	}{
		{
			name: "pk_in_unlocked_order_by_maxint_limit_offset_1",
			sql:  fmt.Sprintf(`SELECT id FROM maxlim_t WHERE id IN (1, 2, 3, 4) ORDER BY id LIMIT %d OFFSET 1`, math.MaxInt),
			want: []int64{2, 3, 4},
		},
		{
			name: "pk_in_rc_for_update_order_by_maxint_limit_offset_1",
			sql:  fmt.Sprintf(`SELECT id FROM maxlim_t WHERE id IN (1, 2, 3, 4) ORDER BY id LIMIT %d OFFSET 1 FOR UPDATE`, math.MaxInt),
			want: []int64{2, 3, 4},
		},
		{
			name: "scan_unlocked_maxint_limit_offset_1",
			sql:  fmt.Sprintf(`SELECT id FROM maxlim_t WHERE id > 0 LIMIT %d OFFSET 1`, math.MaxInt),
			want: []int64{2, 3, 4},
		},
		{
			name: "scan_rc_for_update_maxint_limit_offset_2",
			sql:  fmt.Sprintf(`SELECT id FROM maxlim_t WHERE id > 0 ORDER BY id LIMIT %d OFFSET 2 FOR UPDATE`, math.MaxInt),
			want: []int64{3, 4},
		},
	}

	for _, tc := range queries {
		t.Run(tc.name, func(t *testing.T) {
			tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
			if err != nil {
				t.Fatalf("BeginTx: %v", err)
			}
			defer func() { _ = tx.Rollback() }()

			rows, err := tx.QueryContext(ctx, tc.sql)
			if err != nil {
				t.Fatalf("QueryContext %q: %v", tc.sql, err)
			}
			var got []int64
			for rows.Next() {
				var id int64
				if err := rows.Scan(&id); err != nil {
					_ = rows.Close()
					t.Fatalf("Scan: %v", err)
				}
				got = append(got, id)
			}
			if err := rows.Err(); err != nil {
				_ = rows.Close()
				t.Fatalf("rows.Err: %v", err)
			}
			_ = rows.Close()
			if len(got) != len(tc.want) {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
			for i := range tc.want {
				if got[i] != tc.want[i] {
					t.Fatalf("got %v, want %v", got, tc.want)
				}
			}
			if err := tx.Commit(); err != nil {
				t.Fatalf("Commit: %v", err)
			}
		})
	}
}

func BenchmarkUpdateFromValuesDeltaRebase_1024(b *testing.B) {
	ctx := context.Background()
	db, _, cleanup := openW5TxnTestDB(b)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE accounts (id INT PRIMARY KEY, balance BIGINT, name TEXT) ENGINE = row`); err != nil {
		b.Fatalf("CREATE TABLE: %v", err)
	}
	const numRows = 2048
	const batchRows = 1024
	for start := 1; start <= numRows; start += 256 {
		var sb strings.Builder
		sb.WriteString(`INSERT INTO accounts (id, balance, name) VALUES `)
		end := start + 255
		if end > numRows {
			end = numRows
		}
		for i := start; i <= end; i++ {
			if i > start {
				sb.WriteByte(',')
			}
			fmt.Fprintf(&sb, "(%d, 1000000, 'acct-%04d')", i, i)
		}
		if _, err := db.ExecContext(ctx, sb.String()); err != nil {
			b.Fatalf("INSERT: %v", err)
		}
	}

	var updSQL strings.Builder
	updSQL.WriteString(`UPDATE accounts SET balance = balance + v.delta FROM (VALUES `)
	for i := 1; i <= batchRows; i++ {
		if i > 1 {
			updSQL.WriteByte(',')
		}
		delta := 1
		if i%2 == 0 {
			delta = -1
		}
		fmt.Fprintf(&updSQL, "(%d, %d)", i, delta)
	}
	updSQL.WriteString(`) AS v(id, delta) WHERE accounts.id = v.id`)
	stmtSQL := updSQL.String()

	// Warm caches and row template ID.
	warmTx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		b.Fatalf("warm BeginTx: %v", err)
	}
	if _, err := warmTx.ExecContext(ctx, stmtSQL); err != nil {
		_ = warmTx.Rollback()
		b.Fatalf("warm UPDATE: %v", err)
	}
	if err := warmTx.Commit(); err != nil {
		b.Fatalf("warm Commit: %v", err)
	}

	beforeHits := sqlReadCommittedDeltaRebaseHits.Load()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			b.Fatalf("BeginTx: %v", err)
		}
		if _, err := tx.ExecContext(ctx, stmtSQL); err != nil {
			_ = tx.Rollback()
			b.Fatalf("UPDATE: %v", err)
		}
		if err := tx.Commit(); err != nil {
			b.Fatalf("Commit: %v", err)
		}
	}
	b.StopTimer()
	hits := sqlReadCommittedDeltaRebaseHits.Load() - beforeHits
	if hits < int64(b.N) {
		b.Fatalf("expected delta rebase fast path on every iter: hits=%d N=%d", hits, b.N)
	}
	b.ReportMetric(float64(hits)/float64(b.N), "rebase_hits/op")
}

func BenchmarkSelectInTxPKIn1024OrderByForUpdate(b *testing.B) {
	ctx := context.Background()
	db, _, cleanup := openW5TxnTestDB(b)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE accounts (id INT PRIMARY KEY, balance BIGINT, name TEXT) ENGINE = row`); err != nil {
		b.Fatalf("CREATE TABLE: %v", err)
	}
	const numRows = 2048
	const selectRows = 1024
	for start := 1; start <= numRows; start += 256 {
		var sb strings.Builder
		sb.WriteString(`INSERT INTO accounts (id, balance, name) VALUES `)
		end := start + 255
		if end > numRows {
			end = numRows
		}
		for i := start; i <= end; i++ {
			if i > start {
				sb.WriteByte(',')
			}
			fmt.Fprintf(&sb, "(%d, %d, 'acct-%04d')", i, int64(i)*100, i)
		}
		if _, err := db.ExecContext(ctx, sb.String()); err != nil {
			b.Fatalf("INSERT: %v", err)
		}
	}

	var selSQL strings.Builder
	selSQL.WriteString(`SELECT id, balance, name FROM accounts WHERE id IN (`)
	for i := 1; i <= selectRows; i++ {
		if i > 1 {
			selSQL.WriteByte(',')
		}
		fmt.Fprintf(&selSQL, "%d", i)
	}
	selSQL.WriteString(`) ORDER BY id FOR UPDATE`)
	querySQL := selSQL.String()

	// Warm caches and row template ID.
	warmTx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		b.Fatalf("warm BeginTx: %v", err)
	}
	rows, err := warmTx.QueryContext(ctx, querySQL)
	if err != nil {
		_ = warmTx.Rollback()
		b.Fatalf("warm Query: %v", err)
	}
	var warmCnt int
	for rows.Next() {
		var id int64
		var bal int64
		var name string
		if err := rows.Scan(&id, &bal, &name); err != nil {
			_ = rows.Close()
			_ = warmTx.Rollback()
			b.Fatalf("warm Scan: %v", err)
		}
		warmCnt++
	}
	_ = rows.Close()
	if err := warmTx.Commit(); err != nil {
		b.Fatalf("warm Commit: %v", err)
	}
	if warmCnt != selectRows {
		b.Fatalf("warm count = %d, want %d", warmCnt, selectRows)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			b.Fatalf("BeginTx: %v", err)
		}
		rows, err := tx.QueryContext(ctx, querySQL)
		if err != nil {
			_ = tx.Rollback()
			b.Fatalf("Query: %v", err)
		}
		cnt := 0
		for rows.Next() {
			var id int64
			var bal int64
			var name string
			if err := rows.Scan(&id, &bal, &name); err != nil {
				_ = rows.Close()
				_ = tx.Rollback()
				b.Fatalf("Scan: %v", err)
			}
			cnt++
		}
		_ = rows.Close()
		if cnt != selectRows {
			_ = tx.Rollback()
			b.Fatalf("count = %d, want %d", cnt, selectRows)
		}
		if err := tx.Commit(); err != nil {
			b.Fatalf("Commit: %v", err)
		}
	}
}
