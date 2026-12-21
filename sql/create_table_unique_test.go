package sql_test

import (
	"errors"
	"testing"

	"treedb.dev/collections"
	tdbsql "treedb.dev/sql"
)

func TestCreateTableUniqueConstraints(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	// 1. Inline column-level UNIQUE (unnamed default: _migrations_name_key).
	alterMustExec(t, db, `CREATE TABLE IF NOT EXISTS public._migrations (
		id SERIAL PRIMARY KEY,
		name TEXT NOT NULL UNIQUE,
		checksum TEXT,
		applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
	)`)
	migMeta := createTableLikeMeta(t, mgr, "_migrations")
	if len(migMeta.Indexes) != 1 || !migMeta.Indexes[0].Unique || migMeta.Indexes[0].Name != "_migrations_name_key" || migMeta.Indexes[0].Field != "name" {
		t.Fatalf("unexpected _migrations indexes: %+v", migMeta.Indexes)
	}
	alterMustExec(t, db, `INSERT INTO public._migrations (name, checksum) VALUES ('001_init', 'abc')`)
	if _, err := db.Exec(`INSERT INTO public._migrations (name, checksum) VALUES ('001_init', 'def')`); !errors.Is(err, collections.ErrUniqueIndexConflict) {
		t.Fatalf("duplicate _migrations.name: got %v, want ErrUniqueIndexConflict", err)
	}

	// 2. Named inline UNIQUE constraint.
	alterMustExec(t, db, `CREATE TABLE inline_named (
		id SERIAL PRIMARY KEY,
		code TEXT NOT NULL CONSTRAINT inline_named_code_uniq UNIQUE
	)`)
	inMeta := createTableLikeMeta(t, mgr, "inline_named")
	if len(inMeta.Indexes) != 1 || !inMeta.Indexes[0].Unique || inMeta.Indexes[0].Name != "inline_named_code_uniq" {
		t.Fatalf("unexpected inline_named indexes: %+v", inMeta.Indexes)
	}
	alterMustExec(t, db, `INSERT INTO inline_named (code) VALUES ('A')`)
	if _, err := db.Exec(`INSERT INTO inline_named (code) VALUES ('A')`); !errors.Is(err, collections.ErrUniqueIndexConflict) {
		t.Fatalf("duplicate inline_named.code: got %v, want ErrUniqueIndexConflict", err)
	}

	// 3. Table-level named UNIQUE constraint.
	alterMustExec(t, db, `CREATE TABLE "t" (
		id SERIAL PRIMARY KEY,
		email TEXT NOT NULL,
		CONSTRAINT "t_email_key" UNIQUE ("email")
	)`)
	tMeta := createTableLikeMeta(t, mgr, "t")
	if len(tMeta.Indexes) != 1 || !tMeta.Indexes[0].Unique || tMeta.Indexes[0].Name != "t_email_key" || tMeta.Indexes[0].Field != "email" {
		t.Fatalf("unexpected t indexes: %+v", tMeta.Indexes)
	}
	alterMustExec(t, db, `INSERT INTO "t" (email) VALUES ('a@example.com')`)
	if _, err := db.Exec(`INSERT INTO "t" (email) VALUES ('a@example.com')`); !errors.Is(err, collections.ErrUniqueIndexConflict) {
		t.Fatalf("duplicate t.email: got %v, want ErrUniqueIndexConflict", err)
	}

	// 4. Multi-column unnamed UNIQUE constraint (default: multi_u_a_b_key).
	alterMustExec(t, db, `CREATE TABLE multi_u (
		id SERIAL PRIMARY KEY,
		a TEXT NOT NULL,
		b INT NOT NULL,
		UNIQUE (a, b)
	)`)
	mMeta := createTableLikeMeta(t, mgr, "multi_u")
	if len(mMeta.Indexes) != 1 || !mMeta.Indexes[0].Unique || mMeta.Indexes[0].Name != "multi_u_a_b_key" || len(mMeta.Indexes[0].Components) != 2 {
		t.Fatalf("unexpected multi_u indexes: %+v", mMeta.Indexes)
	}
	alterMustExec(t, db, `INSERT INTO multi_u (a, b) VALUES ('x', 1)`)
	alterMustExec(t, db, `INSERT INTO multi_u (a, b) VALUES ('x', 2)`)
	alterMustExec(t, db, `INSERT INTO multi_u (a, b) VALUES ('y', 1)`)
	if _, err := db.Exec(`INSERT INTO multi_u (a, b) VALUES ('x', 1)`); !errors.Is(err, collections.ErrUniqueIndexConflict) {
		t.Fatalf("duplicate multi_u(a,b): got %v, want ErrUniqueIndexConflict", err)
	}

	// 5. Unnamed duplicate constraint naming collision avoidance.
	alterMustExec(t, db, `CREATE TABLE dup_u_names (
		id SERIAL PRIMARY KEY,
		k TEXT UNIQUE,
		UNIQUE (k)
	)`)
	dMeta := createTableLikeMeta(t, mgr, "dup_u_names")
	if len(dMeta.Indexes) != 2 || dMeta.Indexes[0].Name != "dup_u_names_k_key" || dMeta.Indexes[1].Name != "dup_u_names_k_key1" {
		t.Fatalf("unexpected dup_u_names indexes: %+v", dMeta.Indexes)
	}

	// 6. Missing column in table-level UNIQUE returns SQLSTATE 42703.
	if _, err := db.Exec(`CREATE TABLE bad_u (id INT, UNIQUE (no_such_col))`); err == nil {
		t.Fatalf("expected error for missing column in UNIQUE")
	} else {
		var se *tdbsql.SQLStateError
		if !errors.As(err, &se) || se.Code != "42703" {
			t.Fatalf("missing column error = %v, want SQLSTATE 42703", err)
		}
	}

	// 7. ALTER TABLE ADD COLUMN ... UNIQUE fails closed (ErrUnsupportedSQL).
	alterMustExec(t, db, `CREATE TABLE alt_u (id INT PRIMARY KEY)`)
	if _, err := db.Exec(`ALTER TABLE alt_u ADD COLUMN email TEXT UNIQUE`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
		t.Fatalf("ALTER TABLE ADD COLUMN UNIQUE: got %v, want ErrUnsupportedSQL", err)
	}

	// 8. UNIQUE constraints on partitioned parent tables fail closed (SQLSTATE 0A000).
	if _, err := db.Exec(`CREATE TABLE part_u (id INT, email TEXT UNIQUE) PARTITION BY RANGE (id)`); err == nil {
		t.Fatalf("expected error for UNIQUE on partitioned parent table")
	} else {
		var se *tdbsql.SQLStateError
		if !errors.As(err, &se) || se.Code != "0A000" {
			t.Fatalf("partitioned UNIQUE error = %v, want SQLSTATE 0A000", err)
		}
	}

	// 9. PostgreSQL NULLS DISTINCT default: multiple NULLs allowed for single
	// and composite UNIQUE constraints; duplicate non-NULLs still rejected.
	alterMustExec(t, db, `CREATE TABLE null_u (
		id SERIAL PRIMARY KEY,
		email TEXT UNIQUE
	)`)
	nuMeta := createTableLikeMeta(t, mgr, "null_u")
	if len(nuMeta.Indexes) != 1 || !nuMeta.Indexes[0].Sparse || !nuMeta.Indexes[0].Unique {
		t.Fatalf("expected sparse unique index on null_u, got %+v", nuMeta.Indexes)
	}
	alterMustExec(t, db, `INSERT INTO null_u (email) VALUES (NULL)`)
	alterMustExec(t, db, `INSERT INTO null_u (email) VALUES (NULL)`)
	alterMustExec(t, db, `INSERT INTO null_u (email) VALUES ('a@example.com')`)
	if _, err := db.Exec(`INSERT INTO null_u (email) VALUES ('a@example.com')`); !errors.Is(err, collections.ErrUniqueIndexConflict) {
		t.Fatalf("duplicate non-NULL null_u.email: got %v, want ErrUniqueIndexConflict", err)
	}

	alterMustExec(t, db, `CREATE TABLE null_multi_u (
		id SERIAL PRIMARY KEY,
		a INT,
		b INT,
		UNIQUE (a, b)
	)`)
	nmMeta := createTableLikeMeta(t, mgr, "null_multi_u")
	if len(nmMeta.Indexes) != 1 || !nmMeta.Indexes[0].Sparse || !nmMeta.Indexes[0].Unique {
		t.Fatalf("expected sparse unique index on null_multi_u, got %+v", nmMeta.Indexes)
	}
	alterMustExec(t, db, `INSERT INTO null_multi_u (a, b) VALUES (1, NULL)`)
	alterMustExec(t, db, `INSERT INTO null_multi_u (a, b) VALUES (1, NULL)`)
	alterMustExec(t, db, `INSERT INTO null_multi_u (a, b) VALUES (NULL, NULL)`)
	alterMustExec(t, db, `INSERT INTO null_multi_u (a, b) VALUES (NULL, NULL)`)
	alterMustExec(t, db, `INSERT INTO null_multi_u (a, b) VALUES (1, 2)`)
	if _, err := db.Exec(`INSERT INTO null_multi_u (a, b) VALUES (1, 2)`); !errors.Is(err, collections.ErrUniqueIndexConflict) {
		t.Fatalf("duplicate non-NULL null_multi_u(1,2): got %v, want ErrUniqueIndexConflict", err)
	}
}

func TestCreateTableUniqueConstraintsInTx(t *testing.T) {
	mgr, cleanup := openNativeSQLTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("BEGIN: %v", err)
	}
	if _, err := tx.Exec(`CREATE TABLE tx_uniq (
		id SERIAL PRIMARY KEY,
		email TEXT NOT NULL UNIQUE,
		tag TEXT NOT NULL,
		CONSTRAINT tx_uniq_pair_key UNIQUE (email, tag)
	)`); err != nil {
		t.Fatalf("CREATE TABLE in tx: %v", err)
	}
	if _, err := tx.Exec(`INSERT INTO tx_uniq (email, tag) VALUES ('u@example.com', 'one')`); err != nil {
		t.Fatalf("first INSERT in tx: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("COMMIT: %v", err)
	}

	meta := createTableLikeMeta(t, mgr, "tx_uniq")
	if len(meta.Indexes) != 2 {
		t.Fatalf("tx_uniq indexes = %+v, want 2", meta.Indexes)
	}
	if !meta.Indexes[0].Unique || meta.Indexes[0].Name != "tx_uniq_email_key" {
		t.Fatalf("tx_uniq.Indexes[0] = %+v, want unique tx_uniq_email_key", meta.Indexes[0])
	}
	if !meta.Indexes[1].Unique || meta.Indexes[1].Name != "tx_uniq_pair_key" || len(meta.Indexes[1].Components) != 2 {
		t.Fatalf("tx_uniq.Indexes[1] = %+v, want unique tx_uniq_pair_key(email,tag)", meta.Indexes[1])
	}
	if _, err := db.Exec(`INSERT INTO tx_uniq (email, tag) VALUES ('u@example.com', 'two')`); !errors.Is(err, collections.ErrUniqueIndexConflict) {
		t.Fatalf("duplicate tx_uniq.email after commit: got %v, want ErrUniqueIndexConflict", err)
	}
}
