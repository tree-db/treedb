package sql

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"
	"weak"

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

func TestW5Txn_ExecuteSelectInTx_SlabsAndArenaIsolation(t *testing.T) {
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
	})
}

func TestW5Txn_SelectSlabUnits(t *testing.T) {
	t.Run("value_row_slab_bounds_and_isolation", func(t *testing.T) {
		slab := txValueRowSlab{width: 3, nextChunkRows: txSelectMinValueChunkRows}
		var unused int64
		slack := int64(64 << 20)
		// 1st row: standalone exact slice.
		r0 := slab.allocRow(1024, &slack, &unused)
		if len(r0) != 3 || cap(r0) != 3 {
			t.Fatalf("row 0 len/cap = %d/%d, want 3/3", len(r0), cap(r0))
		}
		if slab.buf != nil || unused != 0 {
			t.Fatalf("row 0 unexpectedly allocated chunk buf (unused=%d)", unused)
		}
		// Rows 2..1024: bounded chunked slices with 3-index cap == width.
		rows := make([][]query.Value, 1024)
		rows[0] = r0
		rows[0][0] = query.Int64Value(0)
		for i := 1; i < 1024; i++ {
			r := slab.allocRow(1024-i, &slack, &unused)
			if len(r) != 3 || cap(r) != 3 {
				t.Fatalf("row %d len/cap = %d/%d, want 3/3", i, len(r), cap(r))
			}
			r[0] = query.Int64Value(int64(i))
			r[1] = query.Int64Value(int64(i * 10))
			r[2] = query.BoolValue(i%2 == 0)
			rows[i] = r
		}
		if unused != 0 {
			t.Fatalf("expected 0 unused bytes after filling exact 1024 rows, got %d", unused)
		}
		// Appending to row i must NOT clobber row i+1 (enforced by 3-index cap).
		_ = append(rows[1], query.Int64Value(999999))
		if rows[2][0].I64 != 2 {
			t.Fatalf("append on row 1 clobbered row 2: got %d, want 2", rows[2][0].I64)
		}
		for i := 0; i < 1024; i++ {
			if rows[i][0].I64 != int64(i) {
				t.Fatalf("row %d corrupted: got %d", i, rows[i][0].I64)
			}
		}
	})

	t.Run("id_byte_slab_bounds_and_isolation", func(t *testing.T) {
		slab := txIDByteSlab{nextChunkCap: txSelectMinIDChunkBytes}
		var unused int64
		slack := int64(64 << 20)
		id0 := slab.copyOwned([]byte("id-0000"), 1024, &slack, &unused)
		if string(id0) != "id-0000" || slab.buf != nil || unused != 0 {
			t.Fatalf("first ID should use standalone copy, got %q buf=%v unused=%d", id0, slab.buf != nil, unused)
		}
		ids := make([][]byte, 1024)
		ids[0] = id0
		for i := 1; i < 1024; i++ {
			src := []byte(fmt.Sprintf("id-%04d", i))
			copied := slab.copyOwned(src, 1024-i, &slack, &unused)
			if len(copied) != len(src) || cap(copied) != len(src) {
				t.Fatalf("id %d len/cap = %d/%d, want %d/%d", i, len(copied), cap(copied), len(src), len(src))
			}
			src[0] = 'X' // mutate caller buffer
			ids[i] = copied
		}
		_ = append(ids[1], 'Z')
		if string(ids[2]) != "id-0002" {
			t.Fatalf("append on id 1 clobbered id 2: got %q", ids[2])
		}
		for i := 0; i < 1024; i++ {
			want := fmt.Sprintf("id-%04d", i)
			if string(ids[i]) != want {
				t.Fatalf("id %d = %q, want %q", i, ids[i], want)
			}
		}
	})

	t.Run("cleared_neighbor_slab_slots_allow_gc", func(t *testing.T) {
		slab := txValueRowSlab{width: 2, nextChunkRows: txSelectMinValueChunkRows}
		const n = 48
		rows := make([][]query.Value, n)
		weaks := make([]weak.Pointer[byte], n)
		for i := 0; i < n; i++ {
			r := slab.allocRow(n-i, nil, nil)
			buf := make([]byte, 8192)
			buf[0] = byte(i + 1)
			r[0] = query.Int64Value(int64(i))
			r[1] = query.BytesValue(buf)
			weaks[i] = weak.Make(&buf[0])
			rows[i] = r
		}
		// Keep only the last row (which lives inside a shared slab chunk with
		// earlier rows) and clear every discarded row's projection slots.
		surviving := rows[n-1]
		for i := 0; i < n-1; i++ {
			clear(rows[i])
			rows[i] = nil
		}
		rows = nil
		slab = txValueRowSlab{}

		// Run GC cycles to collect cleared neighbor payloads while keeping the
		// surviving row (and its backing slab array) strongly reachable.
		for attempt := 0; attempt < 5; attempt++ {
			runtime.GC()
		}
		collected := 0
		for i := 0; i < n-1; i++ {
			if weaks[i].Value() == nil {
				collected++
			}
		}
		if collected != n-1 {
			t.Fatalf("expected all %d cleared neighbor payloads to be GC-reclaimed, got %d", n-1, collected)
		}
		if surviving[0].I64 != int64(n-1) || len(surviving[1].Bytes) != 8192 || surviving[1].Bytes[0] != byte(n) {
			t.Fatalf("surviving row corrupted: id=%d len=%d b0=%d", surviving[0].I64, len(surviving[1].Bytes), surviving[1].Bytes[0])
		}
		runtime.KeepAlive(surviving)
	})

	t.Run("sparse_compaction_respects_memory_budget", func(t *testing.T) {
		projSlab := txValueRowSlab{width: 2, nextChunkRows: txSelectMinValueChunkRows}
		idSlab := txIDByteSlab{nextChunkCap: txSelectMinIDChunkBytes}
		var unused int64
		slack := int64(64 << 20)
		var rows [32]query.Row
		for i := 0; i < len(rows); i++ {
			vals := projSlab.allocRow(len(rows)-i, &slack, &unused)
			vals[0] = query.Int64Value(int64(i))
			vals[1] = query.StringValue(fmt.Sprintf("v-%02d", i))
			id := idSlab.copyOwned([]byte(fmt.Sprintf("k-%02d", i)), len(rows)-i, &slack, &unused)
			rows[i] = query.Row{ID: id, Values: vals}
		}
		// Keep 2 sparse rows from different allocations (standalone row 0 + chunk row 31).
		tightOut := []query.Row{rows[0], rows[31]}
		origVal0 := &tightOut[0].Values[0]
		origID0 := &tightOut[0].ID[0]
		// Remaining headroom is 1 byte (smaller than both replacement buffers): must skip compaction cleanly.
		compactSparseTxSelectRows(tightOut, &projSlab, &idSlab, 1000, 999)
		if &tightOut[0].Values[0] != origVal0 || &tightOut[0].ID[0] != origID0 {
			t.Fatalf("expected sparse compaction to be skipped when remaining memory budget is too small")
		}
		if tightOut[0].Values[0].I64 != 0 || tightOut[1].Values[0].I64 != 31 {
			t.Fatalf("skipped compaction corrupted values: got (%d, %d)", tightOut[0].Values[0].I64, tightOut[1].Values[0].I64)
		}

		// With sufficient remaining memory budget, both Values and IDs compact cleanly.
		compactSparseTxSelectRows(tightOut, &projSlab, &idSlab, 64<<20, 0)
		valStep := uintptr(len(tightOut[0].Values)) * unsafe.Sizeof(query.Value{})
		if uintptr(unsafe.Pointer(&tightOut[1].Values[0]))-uintptr(unsafe.Pointer(&tightOut[0].Values[0])) != valStep {
			t.Fatalf("expected Values to compact contiguously when budget allows")
		}
		idStep := uintptr(len(tightOut[0].ID))
		if uintptr(unsafe.Pointer(&tightOut[1].ID[0]))-uintptr(unsafe.Pointer(&tightOut[0].ID[0])) != idStep {
			t.Fatalf("expected IDs to compact contiguously when budget allows")
		}
		if tightOut[0].Values[0].I64 != 0 || tightOut[0].Values[1].AsString() != "v-00" || string(tightOut[0].ID) != "k-00" ||
			tightOut[1].Values[0].I64 != 31 || tightOut[1].Values[1].AsString() != "v-31" || string(tightOut[1].ID) != "k-31" {
			t.Fatalf("compacted rows mismatch: %+v", tightOut)
		}
	})

	t.Run("shared_unused_budget_zero_double_counting", func(t *testing.T) {
		valSize := int64(unsafe.Sizeof(query.Value{}))
		projSlab := txValueRowSlab{width: 3, nextChunkRows: txSelectMinValueChunkRows}
		orderSlab := txValueRowSlab{width: 1, nextChunkRows: txSelectMinValueChunkRows}
		idSlab := txIDByteSlab{nextChunkCap: txSelectMinIDChunkBytes}
		const maxMem = int64(64 << 20)
		var memUsed, unused int64
		var standaloneBytes int64

		for i := 0; i < 64; i++ {
			id := []byte(fmt.Sprintf("key-%04d", i))
			rowSlotBytes := int64(3+1)*valSize + int64(len(id))
			alreadyReserved := projSlab.reservedForNextRow() + orderSlab.reservedForNextRow() + idSlab.reservedForNextID(len(id))
			slack := maxMem - (memUsed + unused + rowSlotBytes - alreadyReserved)
			vals := projSlab.allocRow(0, &slack, &unused)
			ord := orderSlab.allocRow(0, &slack, &unused)
			ownID := idSlab.copyOwned(id, 0, &slack, &unused)
			if i == 0 {
				standaloneBytes += int64(len(vals)+len(ord))*valSize + int64(len(ownID))
			}
			// Simulate row admission charging exactly the populated row slots + ID bytes.
			memUsed += int64(len(vals)+len(ord))*valSize + int64(len(ownID))

			wantTotal := standaloneBytes + (projSlab.allocatedVals+orderSlab.allocatedVals)*valSize + idSlab.allocatedBytes
			if gotTotal := memUsed + unused; gotTotal != wantTotal {
				t.Fatalf("row %d: memUsed(%d)+unused(%d)=%d, want exact backing total %d", i, memUsed, unused, gotTotal, wantTotal)
			}
			if slack < 0 {
				t.Fatalf("row %d: slack went negative (%d)", i, slack)
			}
		}
	})
}

func TestW5Txn_ExecuteSelectInTx_ThreeSlabsTightBudgetAccounting(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, conn, cleanup := openW5TxnTestDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE tight_slab_t (id INT PRIMARY KEY, sort_key INT, payload TEXT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	bigPayload := strings.Repeat("x", 5000)
	if _, err := db.ExecContext(ctx, fmt.Sprintf(`INSERT INTO tight_slab_t (id, sort_key, payload) VALUES (1, 2, 'a'), (2, 1, '%s')`, bigPayload)); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	col, err := conn.mgr.OpenCollection("tight_slab_t")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	// General scan (remainingHint=0) with ORDER BY would grow projSlab (width=3),
	// orderSlab (width=1), and idSlab on the 2nd matched row while the 2nd
	// row's 5000-byte payload nearly exhausts MaxMemoryBytes=6000.
	stmt, err := ParseUncached(`SELECT id, sort_key, payload FROM tight_slab_t WHERE id > 0 ORDER BY sort_key`)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	sel := stmt.(*SelectStmt)

	tx, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()

	// Logical 2-row footprint is ~5785 bytes. At MaxMemoryBytes=6000, slabs
	// size from post-row headroom (~215 bytes), falling back to exact
	// standalone allocations instead of spuriously failing the query.
	_, res, err := executeSelectInTx(ctx, col, conn.mgr, tx, nil, sel, nil, query.QueryOptions{MaxMemoryBytes: 6000})
	if err != nil {
		t.Fatalf("MaxMemoryBytes=6000 err = %v, want nil (slabs must fall back to exact allocation when slack does not fit)", err)
	}
	if len(res.Rows) != 2 || res.Rows[0].Values[0].I64 != 2 || res.Rows[1].Values[0].I64 != 1 {
		t.Fatalf("unexpected rows: len=%d", len(res.Rows))
	}
	if got := res.Rows[0].Values[2].AsString(); got != bigPayload {
		t.Fatalf("row 2 payload len = %d, want %d", len(got), len(bigPayload))
	}

	// Below the 2-row footprint (~5785 bytes), the query must still be rejected.
	_, _, err = executeSelectInTx(ctx, col, conn.mgr, tx, nil, sel, nil, query.QueryOptions{MaxMemoryBytes: 5700})
	if !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("MaxMemoryBytes=5700 err = %v, want ErrMemoryLimitExceeded", err)
	}

	// Session-evaluated RC locking LIMIT scan with refill: releasing the
	// initial copied-record batch charge before refill lets the refill succeed
	// within a budget that fits (staged rows + live refill batch) but would
	// exceed MaxMemoryBytes if the unreachable initial batch stayed charged.
	t.Run("session_eval_releases_batch_mem_before_refill", func(t *testing.T) {
		if _, err := db.ExecContext(ctx, `CREATE TABLE sess_refill_t (id INT PRIMARY KEY, payload TEXT) ENGINE = row`); err != nil {
			t.Fatalf("CREATE sess_refill_t: %v", err)
		}
		p5k := strings.Repeat("y", 5000)
		if _, err := db.ExecContext(ctx, fmt.Sprintf(`INSERT INTO sess_refill_t (id, payload) VALUES (1, '%s'), (2, '%s')`, p5k, p5k)); err != nil {
			t.Fatalf("INSERT sess_refill_t: %v", err)
		}
		refCol, err := conn.mgr.OpenCollection("sess_refill_t")
		if err != nil {
			t.Fatalf("OpenCollection sess_refill_t: %v", err)
		}

		// Begin tx1 and force snapshot initialization so tx1 still sees row 1
		// during its initial scan even after tx2 deletes row 1.
		tx1, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
		if err != nil {
			t.Fatalf("BeginTransaction tx1: %v", err)
		}
		defer func() { _ = tx1.Abort() }()
		if _, _, err := tx1.GetInto("sess_refill_t", encodeInt64PKID(1), nil); err != nil {
			t.Fatalf("tx1 warm snapshot GetInto: %v", err)
		}

		// Delete row 1 via a committed transaction so MVCC records the new
		// version and tx1's RC FOR UPDATE LIMIT 1 refreshes, drops row 1, and
		// refills row 2 via the sessionEval refill path.
		tx2, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("BeginTx tx2: %v", err)
		}
		if _, err := tx2.ExecContext(ctx, `DELETE FROM sess_refill_t WHERE id = 1`); err != nil {
			_ = tx2.Rollback()
			t.Fatalf("tx2 DELETE row 1: %v", err)
		}
		if err := tx2.Commit(); err != nil {
			t.Fatalf("tx2 Commit: %v", err)
		}

		refStmt, err := ParseUncached(`SELECT id, to_regnamespace('public'), payload FROM sess_refill_t WHERE id > 0 LIMIT 1 FOR UPDATE`)
		if err != nil {
			t.Fatalf("Parse session refill: %v", err)
		}
		refSel := refStmt.(*SelectStmt)
		if !selectNeedsSession(refSel) {
			t.Fatalf("expected selectNeedsSession=true for to_regnamespace() query")
		}

		// Initial batch copies rows 1+2 (~10.3 KiB), stages row 1 (~5.4 KiB) -> peak ~15.7 KiB.
		// After releasing initial batch, refill copies row 2 (~5.2 KiB) and stages row 2 (~5.4 KiB) -> peak ~16.0 KiB.
		// Without releasing the initial batch, refill peak would be ~26.3 KiB (> 18 KiB).
		_, refRes, err := executeSelectInTx(ctx, refCol, conn.mgr, tx1, nil, refSel, nil, query.QueryOptions{MaxMemoryBytes: 18 << 10})
		if err != nil {
			t.Fatalf("sessionEval refill under MaxMemoryBytes=18KiB failed: %v", err)
		}
		if len(refRes.Rows) != 1 || refRes.Rows[0].Values[0].I64 != 2 {
			t.Fatalf("sessionEval refill rows = %+v, want [id=2]", refRes.Rows)
		}
		if got := refRes.Rows[0].Values[2].AsString(); got != p5k {
			t.Fatalf("sessionEval refill payload len = %d, want %d", len(got), len(p5k))
		}
	})
}

func TestW5Txn_ExecuteSelectInTx_DiscardedSlabPayloadsReleased(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	db, conn, cleanup := openW5TxnTestDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `
		CREATE TABLE big_slab_t (
			id INT PRIMARY KEY,
			sort_key INT,
			grp INT,
			big_text TEXT,
			big_bytes BYTEA
		) ENGINE = row
	`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}

	// PK-IN evaluates keys in ascending encoded PK order:
	//   id=1      -> standalone 1st row
	//   id=2..17  -> 16-row slab chunk #1
	//   id=18..80 -> 63-row slab chunk #2 (~7.75 MiB of 128 KiB neighbor payloads)
	// Placing the tiny surviving row at id=48 (with sort_key=0) guarantees it
	// shares slab chunk #2 with 62 large discarded neighbor rows.
	const totalRows = 80
	const tinyID = 48
	const largeSize = 64 << 10 // 64 KiB string + 64 KiB bytes = 128 KiB per discarded row
	bigStrPrefix := strings.Repeat("A", largeSize-16)
	bigBytesHex := "\\x" + strings.Repeat("ab", largeSize)

	for i := 1; i <= totalRows; i++ {
		var txt, bhex string
		sortKey := i
		if i == tinyID {
			txt = "tiny-row-48"
			bhex = "\\x01020304"
			sortKey = 0
		} else {
			txt = fmt.Sprintf("%s-%04d", bigStrPrefix, i)
			bhex = bigBytesHex
		}
		grp := (i - 1) % 4
		if _, err := db.ExecContext(ctx, fmt.Sprintf(
			`INSERT INTO big_slab_t (id, sort_key, grp, big_text, big_bytes) VALUES (%d, %d, %d, '%s', '%s')`,
			i, sortKey, grp, txt, bhex,
		)); err != nil {
			t.Fatalf("INSERT %d: %v", i, err)
		}
	}

	col, err := conn.mgr.OpenCollection("big_slab_t")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	var inList strings.Builder
	for i := 1; i <= totalRows; i++ {
		if i > 1 {
			inList.WriteByte(',')
		}
		fmt.Fprintf(&inList, "%d", i)
	}

	measureRetained := func(t *testing.T, querySQL string, wantIDs []int64) {
		t.Helper()
		stmt, err := ParseUncached(querySQL)
		if err != nil {
			t.Fatalf("Parse %q: %v", querySQL, err)
		}
		sel := stmt.(*SelectStmt)

		runtime.GC()
		runtime.GC()
		var before runtime.MemStats
		runtime.ReadMemStats(&before)

		tx, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
		if err != nil {
			t.Fatalf("BeginTransaction: %v", err)
		}
		defer func() { _ = tx.Abort() }()

		_, res, err := executeSelectInTx(ctx, col, conn.mgr, tx, nil, sel, nil, query.QueryOptions{})
		if err != nil {
			t.Fatalf("executeSelectInTx %q: %v", querySQL, err)
		}
		if len(res.Rows) != len(wantIDs) {
			t.Fatalf("rows = %d, want %d", len(res.Rows), len(wantIDs))
		}
		for i, wantID := range wantIDs {
			if gotID := res.Rows[i].Values[0].I64; gotID != wantID {
				t.Fatalf("row %d id = %d, want %d", i, gotID, wantID)
			}
			if wantID == tinyID {
				if got := res.Rows[i].Values[1].AsString(); got != "tiny-row-48" {
					t.Fatalf("row %d big_text = %q, want tiny-row-48", tinyID, got)
				}
				if !bytes.Equal(res.Rows[i].Values[2].Bytes, []byte{1, 2, 3, 4}) {
					t.Fatalf("row %d big_bytes = %x, want 01020304", tinyID, res.Rows[i].Values[2].Bytes)
				}
			} else {
				wantSuffix := fmt.Sprintf("-%04d", wantID)
				if got := res.Rows[i].Values[1].AsString(); !strings.HasSuffix(got, wantSuffix) || len(got) != largeSize-16+len(wantSuffix) {
					t.Fatalf("row %d big_text len=%d suffix mismatch", wantID, len(got))
				}
				if len(res.Rows[i].Values[2].Bytes) != largeSize {
					t.Fatalf("row %d big_bytes len = %d, want %d", wantID, len(res.Rows[i].Values[2].Bytes), largeSize)
				}
			}
		}

		// Close tx before measuring so only res (and any pinned slab neighbors)
		// remains live across GC.
		_ = tx.Abort()
		runtime.GC()
		runtime.GC()
		var after runtime.MemStats
		runtime.ReadMemStats(&after)
		runtime.KeepAlive(res)

		// The 62 discarded neighbors sharing chunk #2 with tinyID total ~7.75 MiB;
		// with cleared slab slots, keeping tinyID alive must retain far less than
		// 3 MiB above baseline.
		if len(wantIDs) == 1 && wantIDs[0] == tinyID && after.HeapAlloc > before.HeapAlloc+(3<<20) {
			t.Fatalf("query %q pinned excessive heap while holding 1 shared-slab small row: before=%d after=%d delta=%d",
				querySQL, before.HeapAlloc, after.HeapAlloc, after.HeapAlloc-before.HeapAlloc)
		}
	}

	t.Run("order_by_limit_1_unlocked", func(t *testing.T) {
		q := fmt.Sprintf(`SELECT id, big_text, big_bytes FROM big_slab_t WHERE id IN (%s) ORDER BY sort_key LIMIT 1`, inList.String())
		measureRetained(t, q, []int64{tinyID})
	})

	t.Run("order_by_offset_limit_unlocked", func(t *testing.T) {
		q := fmt.Sprintf(`SELECT id, big_text, big_bytes FROM big_slab_t WHERE id IN (%s) ORDER BY sort_key LIMIT 2 OFFSET 3`, inList.String())
		measureRetained(t, q, []int64{3, 4})
	})

	t.Run("order_by_limit_1_for_update_rc", func(t *testing.T) {
		q := fmt.Sprintf(`SELECT id, big_text, big_bytes FROM big_slab_t WHERE id IN (%s) ORDER BY sort_key LIMIT 1 FOR UPDATE`, inList.String())
		measureRetained(t, q, []int64{tinyID})
	})

	t.Run("order_by_offset_limit_for_update_rc", func(t *testing.T) {
		q := fmt.Sprintf(`SELECT id, big_text, big_bytes FROM big_slab_t WHERE id IN (%s) ORDER BY sort_key LIMIT 2 OFFSET 3 FOR UPDATE`, inList.String())
		measureRetained(t, q, []int64{3, 4})
	})

	t.Run("distinct_discards_duplicate_large_payloads", func(t *testing.T) {
		tx, err := db.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("BeginTx: %v", err)
		}
		defer func() { _ = tx.Rollback() }()
		rows, err := tx.QueryContext(ctx, fmt.Sprintf(`SELECT DISTINCT grp, big_bytes FROM big_slab_t WHERE id IN (%s) ORDER BY grp`, inList.String()))
		if err != nil {
			t.Fatalf("DISTINCT query: %v", err)
		}
		cnt := 0
		for rows.Next() {
			var grp int
			var b []byte
			if err := rows.Scan(&grp, &b); err != nil {
				_ = rows.Close()
				t.Fatalf("Scan: %v", err)
			}
			cnt++
		}
		_ = rows.Close()
		// tinyID=48 has grp=3 with tiny big_bytes + other grp=3 rows have large big_bytes; grp=0,1,2 have 1 each => 5 distinct rows.
		if cnt != 5 {
			t.Fatalf("DISTINCT count = %d, want 5", cnt)
		}
	})

	t.Run("sparse_multi_chunk_result_compacts_slabs", func(t *testing.T) {
		// ORDER BY sort_key LIMIT 2 selects id=48 (chunk #2, sort_key=0) and
		// id=1 (standalone, sort_key=1) out of 80 staged rows across 2 chunks.
		// Sparse compaction must pack both rows' Values and IDs into single
		// contiguous result-owned slices, releasing the multi-row slabs.
		q := fmt.Sprintf(`SELECT id, big_text, big_bytes FROM big_slab_t WHERE id IN (%s) ORDER BY sort_key LIMIT 2`, inList.String())
		stmt, err := ParseUncached(q)
		if err != nil {
			t.Fatalf("Parse: %v", err)
		}
		tx, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
		if err != nil {
			t.Fatalf("BeginTransaction: %v", err)
		}
		defer func() { _ = tx.Abort() }()

		_, res, err := executeSelectInTx(ctx, col, conn.mgr, tx, nil, stmt.(*SelectStmt), nil, query.QueryOptions{})
		if err != nil {
			t.Fatalf("executeSelectInTx: %v", err)
		}
		if len(res.Rows) != 2 {
			t.Fatalf("rows = %d, want 2", len(res.Rows))
		}
		if res.Rows[0].Values[0].I64 != tinyID || res.Rows[1].Values[0].I64 != 1 {
			t.Fatalf("got ids (%d, %d), want (%d, 1)", res.Rows[0].Values[0].I64, res.Rows[1].Values[0].I64, tinyID)
		}
		// Rows originally came from different allocations (chunk #2 vs standalone);
		// after sparse compaction they must sit contiguously in one compact slab.
		valStep := uintptr(len(res.Rows[0].Values)) * unsafe.Sizeof(query.Value{})
		p0 := uintptr(unsafe.Pointer(&res.Rows[0].Values[0]))
		p1 := uintptr(unsafe.Pointer(&res.Rows[1].Values[0]))
		if p1-p0 != valStep {
			t.Fatalf("expected compacted Values slices to be contiguous (diff=%d, want %d)", p1-p0, valStep)
		}
		idStep := uintptr(len(res.Rows[0].ID))
		id0 := uintptr(unsafe.Pointer(&res.Rows[0].ID[0]))
		id1 := uintptr(unsafe.Pointer(&res.Rows[1].ID[0]))
		if id1-id0 != idStep {
			t.Fatalf("expected compacted ID slices to be contiguous (diff=%d, want %d)", id1-id0, idStep)
		}
	})

	t.Run("non_rc_locking_bounds_out_rows_cap", func(t *testing.T) {
		q := fmt.Sprintf(`SELECT id, big_text, big_bytes FROM big_slab_t WHERE id IN (%s) ORDER BY sort_key LIMIT 1 FOR UPDATE`, inList.String())
		stmt, err := ParseUncached(q)
		if err != nil {
			t.Fatalf("Parse: %v", err)
		}
		tx, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationRepeatableRead})
		if err != nil {
			t.Fatalf("BeginTransaction: %v", err)
		}
		defer func() { _ = tx.Abort() }()

		_, res, err := executeSelectInTx(ctx, col, conn.mgr, tx, nil, stmt.(*SelectStmt), nil, query.QueryOptions{})
		if err != nil {
			t.Fatalf("executeSelectInTx RR FOR UPDATE: %v", err)
		}
		if len(res.Rows) != 1 || cap(res.Rows) != 1 {
			t.Fatalf("RR FOR UPDATE LIMIT 1 len/cap = %d/%d, want 1/1", len(res.Rows), cap(res.Rows))
		}
		if res.Rows[0].Values[0].I64 != tinyID || res.Rows[0].Values[1].AsString() != "tiny-row-48" {
			t.Fatalf("unexpected row: id=%d text=%q", res.Rows[0].Values[0].I64, res.Rows[0].Values[1].AsString())
		}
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
