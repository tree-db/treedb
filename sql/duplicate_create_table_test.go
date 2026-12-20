package sql_test

import (
	stdsql "database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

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
}
