package sql_test

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"

	"treedb.dev/query"
	tdbsql "treedb.dev/sql"
)

func TestUpdateReturningMemBudgetFromVolatileAndTx(t *testing.T) {
	ctx := context.Background()
	mgr, cleanup := openNativeSQLTestManager(t)
	defer cleanup()

	setupDB := tdbsql.OpenDB(mgr)
	defer setupDB.Close()

	if _, err := setupDB.ExecContext(ctx, `
		CREATE TABLE ub_target (
			id INT PRIMARY KEY,
			tag TEXT NOT NULL,
			seq_v INT NOT NULL DEFAULT nextval('ub_ret_seq'),
			payload TEXT NOT NULL
		)
	`); err != nil {
		t.Fatalf("CREATE TABLE ub_target: %v", err)
	}
	if _, err := setupDB.ExecContext(ctx, `
		CREATE TABLE ub_src (
			id INT PRIMARY KEY,
			new_tag TEXT NOT NULL
		)
	`); err != nil {
		t.Fatalf("CREATE TABLE ub_src: %v", err)
	}

	bigPayload := strings.Repeat("p", 8192)
	for i := 1; i <= 8; i++ {
		if _, err := setupDB.ExecContext(ctx,
			`INSERT INTO ub_target (id, tag, seq_v, payload) VALUES ($1, $2, $3, $4)`,
			i, "orig", i, bigPayload,
		); err != nil {
			t.Fatalf("INSERT ub_target %d: %v", i, err)
		}
		if _, err := setupDB.ExecContext(ctx,
			`INSERT INTO ub_src (id, new_tag) VALUES ($1, $2)`,
			i, fmt.Sprintf("new_%d", i),
		); err != nil {
			t.Fatalf("INSERT ub_src %d: %v", i, err)
		}
	}

	// 8 rows * 8 KiB = 64 KiB of retained postDocs; a 24 KiB budget must fail
	// before applying mutations in all three UPDATE ... RETURNING paths.
	const tightLimit = int64(24 * 1024)
	tightDB := tdbsql.OpenDB(mgr, tdbsql.WithMaxMemoryBytes(tightLimit))
	defer tightDB.Close()

	assertRowsUnchanged := func(label string) {
		t.Helper()
		var cnt int64
		if err := setupDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM ub_target WHERE tag = 'orig'`).Scan(&cnt); err != nil {
			t.Fatalf("%s verify query: %v", label, err)
		}
		if cnt != 8 {
			t.Fatalf("%s mutated rows despite memory limit error: orig count=%d, want 8", label, cnt)
		}
	}

	t.Run("UpdateFromReturning", func(t *testing.T) {
		rows, err := tightDB.QueryContext(ctx, `
			UPDATE ub_target SET tag = ub_src.new_tag
			FROM ub_src
			WHERE ub_target.id = ub_src.id
			RETURNING ub_target.id
		`)
		if err == nil {
			_ = rows.Close()
			t.Fatal("expected query.ErrMemoryLimitExceeded for UPDATE ... FROM ... RETURNING")
		}
		if !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("UPDATE ... FROM ... RETURNING err = %v, want query.ErrMemoryLimitExceeded", err)
		}
		assertRowsUnchanged("UpdateFromReturning")
	})

	t.Run("VolatileDefaultReturning", func(t *testing.T) {
		var sv int64
		if err := setupDB.QueryRowContext(ctx, `SELECT setval('ub_ret_seq', 0)`).Scan(&sv); err != nil {
			t.Fatalf("setval ub_ret_seq: %v", err)
		}
		rows, err := tightDB.QueryContext(ctx, `
			UPDATE ub_target SET tag = 'vol', seq_v = DEFAULT
			RETURNING id
		`)
		if err == nil {
			_ = rows.Close()
			t.Fatal("expected query.ErrMemoryLimitExceeded for volatile DEFAULT UPDATE ... RETURNING")
		}
		if !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("volatile UPDATE ... RETURNING err = %v, want query.ErrMemoryLimitExceeded", err)
		}
		var nextSeq int64
		if err := setupDB.QueryRowContext(ctx, `SELECT nextval('ub_ret_seq')`).Scan(&nextSeq); err != nil {
			t.Fatalf("nextval ub_ret_seq: %v", err)
		}
		if nextSeq > 5 {
			t.Fatalf("budget did not stop loop incrementally: ub_ret_seq advanced to %d before aborting (want <= 5 of 8 rows)", nextSeq-1)
		}
		assertRowsUnchanged("VolatileDefaultReturning")
	})

	t.Run("TransactionalUpdateReturning", func(t *testing.T) {
		tx, err := tightDB.BeginTx(ctx, &stdsql.TxOptions{})
		if err != nil {
			t.Fatalf("BeginTx: %v", err)
		}
		defer func() { _ = tx.Rollback() }()

		rows, err := tx.QueryContext(ctx, `
			UPDATE ub_target SET tag = 'txv'
			RETURNING id
		`)
		if err == nil {
			_ = rows.Close()
			t.Fatal("expected query.ErrMemoryLimitExceeded for transactional UPDATE ... RETURNING")
		}
		if !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("transactional UPDATE ... RETURNING err = %v, want query.ErrMemoryLimitExceeded", err)
		}
		if err := tx.Rollback(); err != nil {
			t.Fatalf("Rollback: %v", err)
		}
		assertRowsUnchanged("TransactionalUpdateReturning")
	})
}

func TestPartitionReturningIncrementalMemBudgetEndToEnd(t *testing.T) {
	ctx := context.Background()
	mgr, cleanup := openNativeSQLTestManager(t)
	defer cleanup()

	setupDB := tdbsql.OpenDB(mgr)
	defer setupDB.Close()

	if _, err := setupDB.ExecContext(ctx, `CREATE TABLE prb (id INT NOT NULL, v INT NOT NULL, payload TEXT NOT NULL) PARTITION BY RANGE (id)`); err != nil {
		t.Fatalf("CREATE TABLE prb: %v", err)
	}
	if _, err := setupDB.ExecContext(ctx, `CREATE TABLE prb_1 PARTITION OF prb FOR VALUES FROM (1) TO (10)`); err != nil {
		t.Fatalf("CREATE TABLE prb_1: %v", err)
	}
	if _, err := setupDB.ExecContext(ctx, `CREATE TABLE prb_2 PARTITION OF prb FOR VALUES FROM (10) TO (20)`); err != nil {
		t.Fatalf("CREATE TABLE prb_2: %v", err)
	}
	if _, err := setupDB.ExecContext(ctx, `CREATE TABLE prb_3 PARTITION OF prb FOR VALUES FROM (20) TO (30)`); err != nil {
		t.Fatalf("CREATE TABLE prb_3: %v", err)
	}

	payload := strings.Repeat("z", 4096)
	for _, id := range []int{1, 11, 21} {
		if _, err := setupDB.ExecContext(ctx, `INSERT INTO prb (id, v, payload) VALUES ($1, $2, $3)`, id, 1, payload); err != nil {
			t.Fatalf("INSERT %d: %v", id, err)
		}
	}

	tightDB := tdbsql.OpenDB(mgr, tdbsql.WithMaxResultBytes(6144))
	defer tightDB.Close()

	rows, err := tightDB.QueryContext(ctx, `UPDATE prb SET v = 2 RETURNING id, payload`)
	if err == nil {
		_ = rows.Close()
		t.Fatal("expected query.ErrMemoryLimitExceeded on partitioned UPDATE ... RETURNING")
	}
	if !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("partitioned UPDATE ... RETURNING err = %v, want query.ErrMemoryLimitExceeded", err)
	}

	var unchanged int64
	if err := setupDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM prb WHERE v = 1`).Scan(&unchanged); err != nil {
		t.Fatalf("verify prb: %v", err)
	}
	if unchanged != 3 {
		t.Fatalf("partitioned UPDATE ... RETURNING leaked partial writes: unchanged=%d, want 3", unchanged)
	}

	rows, err = tightDB.QueryContext(ctx, `DELETE FROM prb RETURNING id, payload`)
	if err == nil {
		_ = rows.Close()
		t.Fatal("expected query.ErrMemoryLimitExceeded on partitioned DELETE ... RETURNING")
	}
	if !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("partitioned DELETE ... RETURNING err = %v, want query.ErrMemoryLimitExceeded", err)
	}
}
