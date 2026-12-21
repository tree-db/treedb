package sql_test

import (
	stdsql "database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"treedb.dev/collections"
	tdbsql "treedb.dev/sql"
)

func dupTblOpenDB(t *testing.T) (*stdsql.DB, func()) {
	t.Helper()
	mgr, cleanup := openNativeSQLTestManager(t)
	db := tdbsql.OpenDB(mgr)
	return db, func() {
		_ = db.Close()
		cleanup()
	}
}

func dupTblMustExec(t *testing.T, db *stdsql.DB, q string) {
	t.Helper()
	if _, err := db.Exec(q); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
}

func dupTblWant42P07(t *testing.T, err error, tableName string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected SQLSTATE 42P07 for relation %q, got nil", tableName)
	}
	var se *tdbsql.SQLStateError
	if !errors.As(err, &se) {
		t.Fatalf("expected *SQLStateError (42P07) for relation %q, got %T: %v", tableName, err, err)
	}
	if se.SQLState() != "42P07" {
		t.Fatalf("SQLSTATE = %q, want 42P07 (msg=%q)", se.SQLState(), se.Error())
	}
	wantMsg := fmt.Sprintf("relation %q already exists", tableName)
	if !strings.Contains(se.Error(), wantMsg) {
		t.Fatalf("error message = %q, want substring %q", se.Error(), wantMsg)
	}
}

func TestDuplicateCreateTable(t *testing.T) {
	t.Run("identical_and_incompatible", func(t *testing.T) {
		db, cleanup := dupTblOpenDB(t)
		defer cleanup()

		dupTblMustExec(t, db, `CREATE TABLE notes (id BIGINT PRIMARY KEY, title TEXT)`)

		// Identical schema duplicate -> 42P07.
		_, err := db.Exec(`CREATE TABLE notes (id BIGINT PRIMARY KEY, title TEXT)`)
		dupTblWant42P07(t, err, "notes")

		// Incompatible schema duplicate -> 42P07 (must not surface XX000 schema incompatibility).
		_, err = db.Exec(`CREATE TABLE notes (id BIGINT PRIMARY KEY, body TEXT, extra INT)`)
		dupTblWant42P07(t, err, "notes")

		// IF NOT EXISTS is a no-op for both identical and incompatible definitions.
		dupTblMustExec(t, db, `CREATE TABLE IF NOT EXISTS notes (id BIGINT PRIMARY KEY, title TEXT)`)
		dupTblMustExec(t, db, `CREATE TABLE IF NOT EXISTS notes (id BIGINT PRIMARY KEY, body TEXT, extra INT)`)

		// Malformed DDL still runs buildCreateTableMeta first and does not mask validation errors with 42P07.
		_, err = db.Exec(`CREATE TABLE notes (id UNKNOWN_BOGUS_TYPE PRIMARY KEY)`)
		if err == nil {
			t.Fatalf("expected error for malformed CREATE TABLE on existing table, got nil")
		}
		var se *tdbsql.SQLStateError
		if errors.As(err, &se) && se.SQLState() == "42P07" {
			t.Fatalf("malformed CREATE TABLE returned 42P07 instead of validation error: %v", err)
		}
	})

	t.Run("transactional_duplicate", func(t *testing.T) {
		db, cleanup := dupTblOpenDB(t)
		defer cleanup()

		dupTblMustExec(t, db, `CREATE TABLE existing_tx (id BIGINT PRIMARY KEY, v TEXT)`)

		// Duplicate of pre-existing table inside a transaction -> 42P07.
		tx, err := db.Begin()
		if err != nil {
			t.Fatalf("Begin 1: %v", err)
		}
		_, err = tx.Exec(`CREATE TABLE existing_tx (id BIGINT PRIMARY KEY, other INT)`)
		dupTblWant42P07(t, err, "existing_tx")
		if _, err := tx.Exec(`CREATE TABLE IF NOT EXISTS existing_tx (id BIGINT PRIMARY KEY, other INT)`); err != nil {
			_ = tx.Rollback()
			t.Fatalf("IF NOT EXISTS existing_tx in tx: %v", err)
		}
		if err := tx.Rollback(); err != nil {
			t.Fatalf("Rollback 1: %v", err)
		}

		// Duplicate of table staged earlier in the same transaction -> 42P07.
		tx2, err := db.Begin()
		if err != nil {
			t.Fatalf("Begin 2: %v", err)
		}
		if _, err := tx2.Exec(`CREATE TABLE staged_dup (id BIGINT PRIMARY KEY, a TEXT)`); err != nil {
			_ = tx2.Rollback()
			t.Fatalf("CREATE TABLE staged_dup: %v", err)
		}
		_, err = tx2.Exec(`CREATE TABLE staged_dup (id BIGINT PRIMARY KEY, b INT)`)
		dupTblWant42P07(t, err, "staged_dup")
		if _, err := tx2.Exec(`CREATE TABLE IF NOT EXISTS staged_dup (id BIGINT PRIMARY KEY, b INT)`); err != nil {
			_ = tx2.Rollback()
			t.Fatalf("IF NOT EXISTS staged_dup in tx: %v", err)
		}
		if err := tx2.Rollback(); err != nil {
			t.Fatalf("Rollback 2: %v", err)
		}
	})

	t.Run("ctas_duplicate", func(t *testing.T) {
		db, cleanup := dupTblOpenDB(t)
		defer cleanup()

		dupTblMustExec(t, db, `CREATE TABLE ctas_src (id BIGINT PRIMARY KEY, label TEXT)`)
		dupTblMustExec(t, db, `INSERT INTO ctas_src (id, label) VALUES (1, 'a')`)
		dupTblMustExec(t, db, `CREATE TABLE ctas_dst (id BIGINT PRIMARY KEY, other TEXT)`)

		// Non-transactional CTAS duplicate (incompatible schema) -> 42P07.
		_, err := db.Exec(`CREATE TABLE ctas_dst AS SELECT id, label FROM ctas_src`)
		dupTblWant42P07(t, err, "ctas_dst")
		dupTblMustExec(t, db, `CREATE TABLE IF NOT EXISTS ctas_dst AS SELECT id, label FROM ctas_src`)

		// Transactional CTAS duplicate of pre-existing table -> 42P07.
		tx, err := db.Begin()
		if err != nil {
			t.Fatalf("Begin: %v", err)
		}
		_, err = tx.Exec(`CREATE TABLE ctas_dst AS SELECT id, label FROM ctas_src`)
		dupTblWant42P07(t, err, "ctas_dst")
		if _, err := tx.Exec(`CREATE TABLE IF NOT EXISTS ctas_dst AS SELECT id, label FROM ctas_src`); err != nil {
			_ = tx.Rollback()
			t.Fatalf("IF NOT EXISTS CTAS existing in tx: %v", err)
		}

		// Transactional CTAS duplicate of staged table -> 42P07.
		if _, err := tx.Exec(`CREATE TABLE ctas_staged AS SELECT id, label FROM ctas_src`); err != nil {
			_ = tx.Rollback()
			t.Fatalf("first CTAS staged: %v", err)
		}
		_, err = tx.Exec(`CREATE TABLE ctas_staged AS SELECT id, label FROM ctas_src`)
		dupTblWant42P07(t, err, "ctas_staged")
		if _, err := tx.Exec(`CREATE TABLE IF NOT EXISTS ctas_staged AS SELECT id, label FROM ctas_src`); err != nil {
			_ = tx.Rollback()
			t.Fatalf("IF NOT EXISTS CTAS staged in tx: %v", err)
		}
		if err := tx.Rollback(); err != nil {
			t.Fatalf("Rollback: %v", err)
		}
	})

	t.Run("commit_race_and_concurrent_create", func(t *testing.T) {
		db, cleanup := dupTblOpenDB(t)
		defer cleanup()

		// Two transactions both stage CREATE TABLE before either commits;
		// the second commit must hit commitActiveTxWithDDL pre-flight and return 42P07.
		tx1, err := db.Begin()
		if err != nil {
			t.Fatalf("tx1 Begin: %v", err)
		}
		tx2, err := db.Begin()
		if err != nil {
			_ = tx1.Rollback()
			t.Fatalf("tx2 Begin: %v", err)
		}
		if _, err := tx1.Exec(`CREATE TABLE commit_race (id BIGINT PRIMARY KEY, v TEXT)`); err != nil {
			_ = tx1.Rollback()
			_ = tx2.Rollback()
			t.Fatalf("tx1 CREATE TABLE: %v", err)
		}
		if _, err := tx2.Exec(`CREATE TABLE commit_race (id BIGINT PRIMARY KEY, x INT)`); err != nil {
			_ = tx1.Rollback()
			_ = tx2.Rollback()
			t.Fatalf("tx2 CREATE TABLE: %v", err)
		}
		if err := tx1.Commit(); err != nil {
			_ = tx2.Rollback()
			t.Fatalf("tx1 Commit: %v", err)
		}
		err = tx2.Commit()
		dupTblWant42P07(t, err, "commit_race")

		// Concurrent auto-commit CREATE TABLE: exactly 1 succeeds, all others return 42P07.
		const workers = 8
		start := make(chan struct{})
		errs := make(chan error, workers)
		var wg sync.WaitGroup
		for i := range workers {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				<-start
				q := fmt.Sprintf(`CREATE TABLE conc_dup (id BIGINT PRIMARY KEY, c%d TEXT)`, idx)
				_, err := db.Exec(q)
				errs <- err
			}(i)
		}
		close(start)
		wg.Wait()
		close(errs)

		successes := 0
		for err := range errs {
			if err == nil {
				successes++
				continue
			}
			dupTblWant42P07(t, err, "conc_dup")
		}
		if successes != 1 {
			t.Fatalf("concurrent CREATE TABLE successes = %d, want 1", successes)
		}
	})

	t.Run("losing_race_preserves_committed_serial_sequence", func(t *testing.T) {
		db, cleanup := dupTblOpenDB(t)
		defer cleanup()

		seedHighWater := func(tbl string) {
			t.Helper()
			for i := 1; i <= 3; i++ {
				var id int64
				if err := db.QueryRow(fmt.Sprintf(`INSERT INTO %s (name) VALUES ('r%d') RETURNING id`, tbl, i)).Scan(&id); err != nil {
					t.Fatalf("%s insert %d: %v", tbl, i, err)
				}
				if id != int64(i) {
					t.Fatalf("%s insert %d got id=%d, want %d", tbl, i, id, i)
				}
			}
			dupTblMustExec(t, db, fmt.Sprintf(`DELETE FROM %s WHERE id = 3`, tbl))
		}

		// Multi-table preflight race: tx2 stages both seq_multi_a and seq_multi_b
		// (plus an uncommitted seq_only_loser) before tx1 commits seq_multi_a/b.
		tx1, err := db.Begin()
		if err != nil {
			t.Fatalf("tx1 Begin: %v", err)
		}
		tx2, err := db.Begin()
		if err != nil {
			_ = tx1.Rollback()
			t.Fatalf("tx2 Begin: %v", err)
		}
		if _, err := tx1.Exec(`CREATE TABLE seq_multi_a (id SERIAL PRIMARY KEY, name TEXT)`); err != nil {
			_ = tx1.Rollback()
			_ = tx2.Rollback()
			t.Fatalf("tx1 CREATE seq_multi_a: %v", err)
		}
		if _, err := tx1.Exec(`CREATE TABLE seq_multi_b (id SERIAL PRIMARY KEY, name TEXT)`); err != nil {
			_ = tx1.Rollback()
			_ = tx2.Rollback()
			t.Fatalf("tx1 CREATE seq_multi_b: %v", err)
		}
		if _, err := tx2.Exec(`CREATE TABLE seq_multi_a (id SERIAL PRIMARY KEY, other TEXT)`); err != nil {
			_ = tx1.Rollback()
			_ = tx2.Rollback()
			t.Fatalf("tx2 CREATE seq_multi_a: %v", err)
		}
		if _, err := tx2.Exec(`CREATE TABLE seq_multi_b (id SERIAL PRIMARY KEY, other TEXT)`); err != nil {
			_ = tx1.Rollback()
			_ = tx2.Rollback()
			t.Fatalf("tx2 CREATE seq_multi_b: %v", err)
		}
		if _, err := tx2.Exec(`CREATE TABLE seq_only_loser (id SERIAL PRIMARY KEY, other TEXT)`); err != nil {
			_ = tx1.Rollback()
			_ = tx2.Rollback()
			t.Fatalf("tx2 CREATE seq_only_loser: %v", err)
		}
		if err := tx1.Commit(); err != nil {
			_ = tx2.Rollback()
			t.Fatalf("tx1 Commit: %v", err)
		}

		seedHighWater("seq_multi_a")
		seedHighWater("seq_multi_b")

		err = tx2.Commit()
		var se *tdbsql.SQLStateError
		if !errors.As(err, &se) || se.SQLState() != "42P07" {
			t.Fatalf("tx2 Commit err = %v, want SQLSTATE 42P07", err)
		}

		for _, tbl := range []string{"seq_multi_a", "seq_multi_b"} {
			var nextID int64
			if err := db.QueryRow(fmt.Sprintf(`INSERT INTO %s (name) VALUES ('after_race') RETURNING id`, tbl)).Scan(&nextID); err != nil {
				t.Fatalf("%s insert after losing race: %v", tbl, err)
			}
			if nextID != 4 {
				t.Fatalf("%s next id after losing race = %d, want 4 (sequence was reset!)", tbl, nextID)
			}
		}

		// Rollback path: tx3 stages CREATE TABLE seq_rb before seq_rb is committed by another writer.
		tx3, err := db.Begin()
		if err != nil {
			t.Fatalf("tx3 Begin: %v", err)
		}
		if _, err := tx3.Exec(`CREATE TABLE seq_rb (id SERIAL PRIMARY KEY, other TEXT)`); err != nil {
			_ = tx3.Rollback()
			t.Fatalf("tx3 CREATE seq_rb: %v", err)
		}
		dupTblMustExec(t, db, `CREATE TABLE seq_rb (id SERIAL PRIMARY KEY, name TEXT)`)
		seedHighWater("seq_rb")
		if err := tx3.Rollback(); err != nil {
			t.Fatalf("tx3 Rollback: %v", err)
		}
		var rbNextID int64
		if err := db.QueryRow(`INSERT INTO seq_rb (name) VALUES ('after_rollback') RETURNING id`).Scan(&rbNextID); err != nil {
			t.Fatalf("seq_rb insert after rollback: %v", err)
		}
		if rbNextID != 4 {
			t.Fatalf("seq_rb next id after losing rollback = %d, want 4 (sequence was reset!)", rbNextID)
		}
	})
}

func TestDuplicateCreateIndex(t *testing.T) {
	db, cleanup := dupTblOpenDB(t)
	defer cleanup()

	dupTblMustExec(t, db, `CREATE TABLE accounts (id BIGINT PRIMARY KEY, email TEXT)`)
	dupTblMustExec(t, db, `CREATE TABLE notes (id BIGINT PRIMARY KEY, owner_id BIGINT, body TEXT)`)

	// Autocommit duplicate CREATE UNIQUE INDEX -> 42P07.
	dupTblMustExec(t, db, `CREATE UNIQUE INDEX "accounts_email_key" ON "accounts" ("email")`)
	_, err := db.Exec(`CREATE UNIQUE INDEX "accounts_email_key" ON "accounts" ("email")`)
	dupTblWant42P07(t, err, "accounts_email_key")
	dupTblMustExec(t, db, `CREATE UNIQUE INDEX IF NOT EXISTS "accounts_email_key" ON "accounts" ("email")`)

	// Autocommit duplicate CREATE INDEX -> 42P07.
	dupTblMustExec(t, db, `CREATE INDEX "idx_notes_owner_id" ON "notes" ("owner_id")`)
	_, err = db.Exec(`CREATE INDEX "idx_notes_owner_id" ON "notes" ("owner_id")`)
	dupTblWant42P07(t, err, "idx_notes_owner_id")
	dupTblMustExec(t, db, `CREATE INDEX IF NOT EXISTS "idx_notes_owner_id" ON "notes" ("owner_id")`)

	// Duplicate row insert violating unique index must still surface ErrUniqueIndexConflict (not 42P07).
	dupTblMustExec(t, db, `INSERT INTO accounts (id, email) VALUES (1, 'a@example.com')`)
	_, err = db.Exec(`INSERT INTO accounts (id, email) VALUES (2, 'a@example.com')`)
	if !errors.Is(err, collections.ErrUniqueIndexConflict) {
		t.Fatalf("duplicate row insert err = %v, want ErrUniqueIndexConflict", err)
	}
	var se *tdbsql.SQLStateError
	if errors.As(err, &se) && se.SQLState() == "42P07" {
		t.Fatalf("duplicate row insert returned 42P07 instead of unique conflict: %v", err)
	}

	// Transactional duplicate of pre-existing and same-tx staged indexes -> 42P07.
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	_, err = tx.Exec(`CREATE UNIQUE INDEX "accounts_email_key" ON "accounts" ("email")`)
	dupTblWant42P07(t, err, "accounts_email_key")
	_, err = tx.Exec(`CREATE INDEX "idx_notes_owner_id" ON "notes" ("owner_id")`)
	dupTblWant42P07(t, err, "idx_notes_owner_id")
	if _, err := tx.Exec(`CREATE INDEX "idx_notes_tx_dup" ON "notes" ("owner_id")`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("stage idx_notes_tx_dup: %v", err)
	}
	_, err = tx.Exec(`CREATE INDEX "idx_notes_tx_dup" ON "notes" ("owner_id")`)
	dupTblWant42P07(t, err, "idx_notes_tx_dup")

	// Cross-kind index-name collision in a transaction (text index then B-tree index).
	if _, err := tx.Exec(`CREATE TEXT INDEX "idx_cross_tx" ON "notes" ("body")`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("stage text idx_cross_tx: %v", err)
	}
	if _, err := tx.Exec(`CREATE INDEX IF NOT EXISTS "idx_cross_tx" ON "notes" ("owner_id")`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("cross-kind IF NOT EXISTS idx_cross_tx in tx: %v", err)
	}
	_, err = tx.Exec(`CREATE INDEX "idx_cross_tx" ON "notes" ("owner_id")`)
	dupTblWant42P07(t, err, "idx_cross_tx")
	if err := tx.Rollback(); err != nil {
		t.Fatalf("Rollback: %v", err)
	}

	// Cross-kind index-name collision in autocommit (text index then B-tree index).
	dupTblMustExec(t, db, `CREATE TEXT INDEX "idx_cross_auto" ON "notes" ("body")`)
	dupTblMustExec(t, db, `CREATE INDEX IF NOT EXISTS "idx_cross_auto" ON "notes" ("owner_id")`)
	_, err = db.Exec(`CREATE INDEX "idx_cross_auto" ON "notes" ("owner_id")`)
	dupTblWant42P07(t, err, "idx_cross_auto")
}
