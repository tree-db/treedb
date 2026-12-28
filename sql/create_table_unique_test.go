package sql_test

import (
	"context"
	stdsql "database/sql"
	"errors"
	"strings"
	"sync"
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
	if len(migMeta.Indexes) != 1 || !migMeta.Indexes[0].Unique || migMeta.Indexes[0].Sparse || migMeta.Indexes[0].Name != "_migrations_name_key" || migMeta.Indexes[0].Field != "name" {
		t.Fatalf("unexpected _migrations indexes (want non-sparse unique): %+v", migMeta.Indexes)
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

	// 10. Direct DROP INDEX on a UNIQUE constraint backing index fails with 2BP01;
	// ALTER TABLE DROP CONSTRAINT removes the constraint and backing index.
	if _, err := db.Exec(`DROP INDEX _migrations_name_key ON public._migrations`); err == nil {
		t.Fatalf("expected SQLSTATE 2BP01 on DROP INDEX of UNIQUE constraint")
	} else {
		var se *tdbsql.SQLStateError
		if !errors.As(err, &se) || se.Code != "2BP01" {
			t.Fatalf("DROP INDEX constraint error = %v, want SQLSTATE 2BP01", err)
		}
	}
	if _, err := db.Exec(`INSERT INTO public._migrations (name, checksum) VALUES ('001_init', 'still_dup')`); !errors.Is(err, collections.ErrUniqueIndexConflict) {
		t.Fatalf("duplicate after rejected DROP INDEX: got %v, want ErrUniqueIndexConflict", err)
	}
	alterMustExec(t, db, `ALTER TABLE public._migrations DROP CONSTRAINT _migrations_name_key`)
	if after := createTableLikeMeta(t, mgr, "_migrations"); len(after.Indexes) != 0 {
		t.Fatalf("expected backing index dropped after DROP CONSTRAINT, got %+v", after.Indexes)
	}
	alterMustExec(t, db, `INSERT INTO public._migrations (name, checksum) VALUES ('001_init', 'now_allowed')`)

	// 11. Explicit UNIQUE constraint name colliding with <table>_pkey fails with 42P07.
	if _, err := db.Exec(`CREATE TABLE pk_collide (id SERIAL PRIMARY KEY, email TEXT, CONSTRAINT pk_collide_pkey UNIQUE (email))`); err == nil {
		t.Fatalf("expected SQLSTATE 42P07 for UNIQUE name colliding with pkey")
	} else {
		var se *tdbsql.SQLStateError
		if !errors.As(err, &se) || se.Code != "42P07" {
			t.Fatalf("pkey collision error = %v, want SQLSTATE 42P07", err)
		}
	}

	// 12. Unquoted table-level UNIQUE column names fold to match declared unquoted columns;
	// quoted column references stay case-sensitive.
	alterMustExec(t, db, `CREATE TABLE mixed (id SERIAL PRIMARY KEY, Email TEXT, UNIQUE(email))`)
	mxMeta := createTableLikeMeta(t, mgr, "mixed")
	if len(mxMeta.Indexes) != 1 || mxMeta.Indexes[0].Field != "Email" || !mxMeta.Indexes[0].Unique || !mxMeta.Indexes[0].Constraint {
		t.Fatalf("unexpected mixed indexes: %+v", mxMeta.Indexes)
	}
	alterMustExec(t, db, `INSERT INTO mixed (Email) VALUES ('m@example.com')`)
	if _, err := db.Exec(`INSERT INTO mixed (Email) VALUES ('m@example.com')`); !errors.Is(err, collections.ErrUniqueIndexConflict) {
		t.Fatalf("duplicate mixed.Email: got %v, want ErrUniqueIndexConflict", err)
	}
	if _, err := db.Exec(`CREATE TABLE mixed_q (id SERIAL PRIMARY KEY, Email TEXT, UNIQUE("email"))`); err == nil {
		t.Fatalf("expected SQLSTATE 42703 for quoted case-mismatch UNIQUE(\"email\")")
	} else {
		var se *tdbsql.SQLStateError
		if !errors.As(err, &se) || se.Code != "42703" {
			t.Fatalf("quoted case-mismatch error = %v, want SQLSTATE 42703", err)
		}
	}

	// 13. UNIQUE constraint name colliding with CHECK constraint name fails with 42710.
	if _, err := db.Exec(`CREATE TABLE chk_collide (id SERIAL PRIMARY KEY, a INT, CONSTRAINT c_dup UNIQUE (a), CONSTRAINT c_dup CHECK (a > 0))`); err == nil {
		t.Fatalf("expected SQLSTATE 42710 for UNIQUE/CHECK name collision")
	} else {
		var se *tdbsql.SQLStateError
		if !errors.As(err, &se) || se.Code != "42710" {
			t.Fatalf("UNIQUE/CHECK collision error = %v, want SQLSTATE 42710", err)
		}
	}
	// ALTER TABLE ADD CONSTRAINT colliding with an existing UNIQUE constraint name fails.
	if _, err := db.Exec(`ALTER TABLE inline_named ADD CONSTRAINT inline_named_code_uniq CHECK (code <> '')`); err == nil {
		t.Fatalf("expected duplicate constraint error on ALTER TABLE ADD CONSTRAINT")
	}

	// 14. Partitioned table copying a UNIQUE constraint via LIKE ... INCLUDING INDEXES fails with 0A000.
	if _, err := db.Exec(`CREATE TABLE part_like_u (LIKE inline_named INCLUDING INDEXES) PARTITION BY RANGE (id)`); err == nil {
		t.Fatalf("expected SQLSTATE 0A000 for LIKE INCLUDING INDEXES with UNIQUE constraint on partitioned table")
	} else {
		var se *tdbsql.SQLStateError
		if !errors.As(err, &se) || se.Code != "0A000" {
			t.Fatalf("partitioned LIKE UNIQUE error = %v, want SQLSTATE 0A000", err)
		}
	}

	// 15. UNIQUE constraints on ENGINE = document succeed across template-v1,
	// json, and bson (explicit UNIQUE, NULLS DISTINCT, DROP INDEX -> 2BP01,
	// DROP CONSTRAINT, mixed DROP CONSTRAINT + DROP COLUMN fail-closed,
	// row-source LIKE ... INCLUDING INDEXES -> doc target, transactional
	// DROP CONSTRAINT, and reopen persistence).
	for _, tc := range []struct {
		name    string
		withOpt string
	}{
		{name: "template_v1", withOpt: ""},
		{name: "json", withOpt: " WITH (document_format = 'json')"},
		{name: "bson", withOpt: " WITH (document_format = 'bson')"},
	} {
		t.Run("doc_unique_"+tc.name, func(t *testing.T) {
			dir := t.TempDir()
			docMgr, docCleanup := openNonWALBackendTestManager(t, dir)
			docDB := tdbsql.OpenDB(docMgr)

			alterMustExec(t, docDB, `CREATE TABLE doc_u (email TEXT UNIQUE) ENGINE = document`+tc.withOpt)
			duMeta := createTableLikeMeta(t, docMgr, "doc_u")
			if collections.InferCollectionEngine(duMeta) != collections.EngineDocument {
				_ = docDB.Close()
				docCleanup()
				t.Fatalf("expected ENGINE = document, got %q", collections.InferCollectionEngine(duMeta))
			}
			if len(duMeta.Indexes) != 1 || !duMeta.Indexes[0].Unique || !duMeta.Indexes[0].Constraint || !duMeta.Indexes[0].Sparse || duMeta.Indexes[0].Name != "doc_u_email_key" {
				_ = docDB.Close()
				docCleanup()
				t.Fatalf("unexpected doc_u indexes: %+v", duMeta.Indexes)
			}

			alterMustExec(t, docDB, `INSERT INTO doc_u (email) VALUES (NULL)`)
			alterMustExec(t, docDB, `INSERT INTO doc_u (email) VALUES (NULL)`)
			alterMustExec(t, docDB, `INSERT INTO doc_u (email) VALUES ('a@example.com')`)
			if _, err := docDB.Exec(`INSERT INTO doc_u (email) VALUES ('a@example.com')`); !errors.Is(err, collections.ErrUniqueIndexConflict) {
				_ = docDB.Close()
				docCleanup()
				t.Fatalf("duplicate doc_u.email: got %v, want ErrUniqueIndexConflict", err)
			}

			// Reopen persistence: constraint metadata and duplicate rejection survive reopen.
			if err := docDB.Close(); err != nil {
				docCleanup()
				t.Fatalf("docDB.Close: %v", err)
			}
			docCleanup()

			docMgr2, docCleanup2 := openNonWALBackendTestManager(t, dir)
			defer docCleanup2()
			docDB2 := tdbsql.OpenDB(docMgr2)
			defer func() { _ = docDB2.Close() }()

			duMeta2 := createTableLikeMeta(t, docMgr2, "doc_u")
			if len(duMeta2.Indexes) != 1 || !duMeta2.Indexes[0].Unique || !duMeta2.Indexes[0].Constraint || !duMeta2.Indexes[0].Sparse || duMeta2.Indexes[0].Name != "doc_u_email_key" {
				t.Fatalf("unexpected doc_u indexes after reopen: %+v", duMeta2.Indexes)
			}
			if _, err := docDB2.Exec(`INSERT INTO doc_u (email) VALUES ('a@example.com')`); !errors.Is(err, collections.ErrUniqueIndexConflict) {
				t.Fatalf("duplicate doc_u.email after reopen: got %v, want ErrUniqueIndexConflict", err)
			}

			// Verify pg_catalog.pg_constraint exposes document UNIQUE constraint with backing index OID.
			var conType string
			var conIndID, idxOID int64
			if err := docDB2.QueryRow(`SELECT c.contype, c.conindid, i.oid FROM pg_catalog.pg_constraint c JOIN pg_catalog.pg_class t ON t.oid = c.conrelid JOIN pg_catalog.pg_class i ON i.oid = c.conindid WHERE t.relname = 'doc_u' AND c.conname = 'doc_u_email_key'`).Scan(&conType, &conIndID, &idxOID); err != nil {
				t.Fatalf("pg_constraint lookup for doc_u_email_key: %v", err)
			}
			if conType != "u" || conIndID == 0 || conIndID != idxOID {
				t.Fatalf("unexpected pg_constraint row: contype=%q conindid=%d idx_oid=%d", conType, conIndID, idxOID)
			}

			// Non-constraint index cannot be dropped via DROP CONSTRAINT.
			alterMustExec(t, docDB2, `CREATE INDEX doc_u_plain_idx ON doc_u (email)`)
			if _, err := docDB2.Exec(`ALTER TABLE doc_u DROP CONSTRAINT doc_u_plain_idx`); err == nil || !strings.Contains(err.Error(), "does not exist") {
				t.Fatalf("DROP CONSTRAINT on non-constraint index: got %v, want does not exist", err)
			}

			// Direct DROP INDEX on constraint-backed index fails with 2BP01.
			if _, err := docDB2.Exec(`DROP INDEX doc_u_email_key ON doc_u`); err == nil {
				t.Fatalf("expected SQLSTATE 2BP01 on DROP INDEX of doc UNIQUE constraint")
			} else {
				var se *tdbsql.SQLStateError
				if !errors.As(err, &se) || se.Code != "2BP01" {
					t.Fatalf("DROP INDEX doc constraint error = %v, want SQLSTATE 2BP01", err)
				}
			}

			// Mixed DROP CONSTRAINT + DROP COLUMN fails closed and leaves constraint intact.
			if _, err := docDB2.Exec(`ALTER TABLE doc_u DROP CONSTRAINT doc_u_email_key, DROP COLUMN email`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
				t.Fatalf("mixed DROP CONSTRAINT + DROP COLUMN: got %v, want ErrUnsupportedSQL", err)
			}
			if _, err := docDB2.Exec(`INSERT INTO doc_u (email) VALUES ('a@example.com')`); !errors.Is(err, collections.ErrUniqueIndexConflict) {
				t.Fatalf("duplicate after rejected mixed ALTER: got %v, want ErrUniqueIndexConflict", err)
			}

			// Atomic missing-constraint check: DROP CONSTRAINT existing, missing leaves existing intact.
			if _, err := docDB2.Exec(`ALTER TABLE doc_u DROP CONSTRAINT doc_u_email_key, DROP CONSTRAINT no_such_c`); err == nil || !strings.Contains(err.Error(), "does not exist") {
				t.Fatalf("DROP CONSTRAINT existing + missing: got %v, want does not exist", err)
			}
			if _, err := docDB2.Exec(`INSERT INTO doc_u (email) VALUES ('a@example.com')`); !errors.Is(err, collections.ErrUniqueIndexConflict) {
				t.Fatalf("duplicate after failed multi DROP CONSTRAINT: got %v, want ErrUniqueIndexConflict", err)
			}
			alterMustExec(t, docDB2, `ALTER TABLE doc_u DROP CONSTRAINT IF EXISTS no_such_c`)

			// ALTER TABLE DROP CONSTRAINT removes the constraint (keeping plain index) and allows duplicates.
			alterMustExec(t, docDB2, `ALTER TABLE doc_u DROP CONSTRAINT doc_u_email_key`)
			var remainingCon int64
			if err := docDB2.QueryRow(`SELECT COUNT(*) FROM pg_catalog.pg_constraint c JOIN pg_catalog.pg_class t ON t.oid = c.conrelid WHERE t.relname = 'doc_u' AND c.conname = 'doc_u_email_key'`).Scan(&remainingCon); err != nil {
				t.Fatalf("pg_constraint count after DROP CONSTRAINT: %v", err)
			}
			if remainingCon != 0 {
				t.Fatalf("expected 0 pg_constraint rows after DROP CONSTRAINT, got %d", remainingCon)
			}
			after := createTableLikeMeta(t, docMgr2, "doc_u")
			if len(after.Indexes) != 1 || after.Indexes[0].Name != "doc_u_plain_idx" || after.Indexes[0].Constraint {
				t.Fatalf("expected only doc_u_plain_idx preserved after DROP CONSTRAINT, got %+v", after.Indexes)
			}
			alterMustExec(t, docDB2, `INSERT INTO doc_u (email) VALUES ('a@example.com')`)

			// Atomic multi-constraint DROP CONSTRAINT removes both backing indexes in one call.
			alterMustExec(t, docDB2, `CREATE TABLE doc_multi_u (a TEXT UNIQUE, b TEXT UNIQUE) ENGINE = document`+tc.withOpt)
			alterMustExec(t, docDB2, `INSERT INTO doc_multi_u (a, b) VALUES ('a1', 'b1')`)
			if _, err := docDB2.Exec(`INSERT INTO doc_multi_u (a, b) VALUES ('a1', 'b2')`); !errors.Is(err, collections.ErrUniqueIndexConflict) {
				t.Fatalf("duplicate doc_multi_u.a: got %v, want ErrUniqueIndexConflict", err)
			}
			alterMustExec(t, docDB2, `ALTER TABLE doc_multi_u DROP CONSTRAINT doc_multi_u_a_key, DROP CONSTRAINT doc_multi_u_b_key`)
			if mAfter := createTableLikeMeta(t, docMgr2, "doc_multi_u"); len(mAfter.Indexes) != 0 {
				t.Fatalf("expected doc_multi_u indexes dropped, got %+v", mAfter.Indexes)
			}
			alterMustExec(t, docDB2, `INSERT INTO doc_multi_u (a, b) VALUES ('a1', 'b1')`)

			// Row-source LIKE ... INCLUDING INDEXES -> ENGINE = document target works.
			alterMustExec(t, docDB2, `CREATE TABLE doc_src_u (code TEXT UNIQUE)`)
			alterMustExec(t, docDB2, `CREATE TABLE doc_like_u (LIKE doc_src_u INCLUDING INDEXES) ENGINE = document`+tc.withOpt)
			dlMeta := createTableLikeMeta(t, docMgr2, "doc_like_u")
			if collections.InferCollectionEngine(dlMeta) != collections.EngineDocument {
				t.Fatalf("expected doc_like_u ENGINE = document, got %q", collections.InferCollectionEngine(dlMeta))
			}
			if len(dlMeta.Indexes) != 1 || !dlMeta.Indexes[0].Unique || !dlMeta.Indexes[0].Constraint {
				t.Fatalf("unexpected doc_like_u indexes: %+v", dlMeta.Indexes)
			}
			likeIdxName := dlMeta.Indexes[0].Name
			alterMustExec(t, docDB2, `INSERT INTO doc_like_u (code) VALUES ('k1')`)
			if _, err := docDB2.Exec(`INSERT INTO doc_like_u (code) VALUES ('k1')`); !errors.Is(err, collections.ErrUniqueIndexConflict) {
				t.Fatalf("duplicate doc_like_u.code: got %v, want ErrUniqueIndexConflict", err)
			}
			if _, err := docDB2.Exec(`DROP INDEX "` + likeIdxName + `" ON doc_like_u`); err == nil {
				t.Fatalf("expected SQLSTATE 2BP01 on DROP INDEX of doc_like_u UNIQUE constraint")
			} else {
				var se *tdbsql.SQLStateError
				if !errors.As(err, &se) || se.Code != "2BP01" {
					t.Fatalf("DROP INDEX doc_like_u error = %v, want SQLSTATE 2BP01", err)
				}
			}

			// Transactional DROP CONSTRAINT: rollback preserves constraint, mixed fails closed, commit drops it.
			// On legacy non-WAL template-v1, metadata-only DROP CONSTRAINT commits atomically
			// while row writes remain unsupported (ErrTxnUnsupportedSchema).
			if tc.name == "template_v1" {
				// Savepoint rollback of metadata-only template-v1 DROP CONSTRAINT must
				// remove the viewless state so subsequent SELECT returns ErrTxnUnsupportedSchema
				// and the constraint remains intact.
				txTplSP, err := docDB2.Begin()
				if err != nil {
					t.Fatalf("BEGIN txTplSP: %v", err)
				}
				if _, err := txTplSP.Exec(`SAVEPOINT sp_tpl`); err != nil {
					_ = txTplSP.Rollback()
					t.Fatalf("SAVEPOINT sp_tpl: %v", err)
				}
				if _, err := txTplSP.Exec(`ALTER TABLE doc_like_u DROP CONSTRAINT "` + likeIdxName + `"`); err != nil {
					_ = txTplSP.Rollback()
					t.Fatalf("txTplSP DROP CONSTRAINT: %v", err)
				}
				if _, err := txTplSP.Exec(`ROLLBACK TO SAVEPOINT sp_tpl`); err != nil {
					_ = txTplSP.Rollback()
					t.Fatalf("ROLLBACK TO SAVEPOINT sp_tpl: %v", err)
				}
				var spCnt int64
				if err := txTplSP.QueryRow(`SELECT COUNT(*) FROM doc_like_u`).Scan(&spCnt); !errors.Is(err, collections.ErrTxnUnsupportedSchema) {
					_ = txTplSP.Rollback()
					t.Fatalf("txTplSP SELECT after ROLLBACK TO SAVEPOINT: got %v, want ErrTxnUnsupportedSchema", err)
				}
				_ = txTplSP.Rollback()
				if _, err := docDB2.Exec(`INSERT INTO doc_like_u (code) VALUES ('k1')`); !errors.Is(err, collections.ErrUniqueIndexConflict) {
					t.Fatalf("expected constraint intact after savepoint rollback, got %v", err)
				}

				txTpl, err := docDB2.Begin()
				if err != nil {
					t.Fatalf("BEGIN txTpl: %v", err)
				}
				if _, err := txTpl.Exec(`ALTER TABLE doc_like_u DROP CONSTRAINT "` + likeIdxName + `"`); err != nil {
					_ = txTpl.Rollback()
					t.Fatalf("txTpl DROP CONSTRAINT: %v", err)
				}
				// Row reads on the metadata-only template-v1 state must fail closed
				// with ErrTxnUnsupportedSchema rather than returning empty results.
				var dummyCnt int64
				if err := txTpl.QueryRow(`SELECT COUNT(*) FROM doc_like_u`).Scan(&dummyCnt); !errors.Is(err, collections.ErrTxnUnsupportedSchema) {
					_ = txTpl.Rollback()
					t.Fatalf("txTpl SELECT after DROP CONSTRAINT: got %v, want ErrTxnUnsupportedSchema", err)
				}
				if err := txTpl.Commit(); err != nil {
					t.Fatalf("txTpl Commit: %v", err)
				}
				if afterLike := createTableLikeMeta(t, docMgr2, "doc_like_u"); len(afterLike.Indexes) != 0 {
					t.Fatalf("expected doc_like_u constraint dropped on template-v1 tx commit, got %+v", afterLike.Indexes)
				}
				alterMustExec(t, docDB2, `INSERT INTO doc_like_u (code) VALUES ('k1')`)

				// Verify template-v1 metadata-only tx DROP CONSTRAINT persists across reopen.
				tplDir := t.TempDir()
				tplMgr, tplCleanup := openNonWALBackendTestManager(t, tplDir)
				tplDB := tdbsql.OpenDB(tplMgr)
				alterMustExec(t, tplDB, `CREATE TABLE doc_tpl_tx (code TEXT UNIQUE) ENGINE = document`)
				alterMustExec(t, tplDB, `INSERT INTO doc_tpl_tx (code) VALUES ('t1')`)
				txTplRe, err := tplDB.Begin()
				if err != nil {
					_ = tplDB.Close()
					tplCleanup()
					t.Fatalf("BEGIN txTplRe: %v", err)
				}
				if _, err := txTplRe.Exec(`ALTER TABLE doc_tpl_tx DROP CONSTRAINT doc_tpl_tx_code_key`); err != nil {
					_ = txTplRe.Rollback()
					_ = tplDB.Close()
					tplCleanup()
					t.Fatalf("txTplRe DROP CONSTRAINT: %v", err)
				}
				if err := txTplRe.Commit(); err != nil {
					_ = tplDB.Close()
					tplCleanup()
					t.Fatalf("txTplRe Commit: %v", err)
				}
				if err := tplDB.Close(); err != nil {
					tplCleanup()
					t.Fatalf("tplDB.Close: %v", err)
				}
				tplCleanup()
				tplMgr2, tplCleanup2 := openNonWALBackendTestManager(t, tplDir)
				defer tplCleanup2()
				tplDB2 := tdbsql.OpenDB(tplMgr2)
				defer func() { _ = tplDB2.Close() }()
				if afterTpl := createTableLikeMeta(t, tplMgr2, "doc_tpl_tx"); len(afterTpl.Indexes) != 0 {
					t.Fatalf("expected doc_tpl_tx constraint absent after reopen, got %+v", afterTpl.Indexes)
				}
				alterMustExec(t, tplDB2, `INSERT INTO doc_tpl_tx (code) VALUES ('t1')`)

				// Sequential metadata-only DROP CONSTRAINT statements in one REPEATABLE READ
				// tx on legacy template-v1 must reuse staged metadata (not reload col.Meta()).
				tplTwoDir := t.TempDir()
				tplTwoMgr, tplTwoCleanup := openNonWALBackendTestManager(t, tplTwoDir)
				tplTwoDB := tdbsql.OpenDB(tplTwoMgr)
				alterMustExec(t, tplTwoDB, `CREATE TABLE doc_tpl_two (a TEXT UNIQUE, b TEXT UNIQUE) ENGINE = document`)
				alterMustExec(t, tplTwoDB, `INSERT INTO doc_tpl_two (a, b) VALUES ('a1', 'b1')`)
				ctx := context.Background()
				txTplTwo, err := tplTwoDB.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelRepeatableRead})
				if err != nil {
					_ = tplTwoDB.Close()
					tplTwoCleanup()
					t.Fatalf("BEGIN txTplTwo: %v", err)
				}
				if _, err := txTplTwo.ExecContext(ctx, `ALTER TABLE doc_tpl_two DROP CONSTRAINT doc_tpl_two_a_key`); err != nil {
					_ = txTplTwo.Rollback()
					_ = tplTwoDB.Close()
					tplTwoCleanup()
					t.Fatalf("txTplTwo DROP CONSTRAINT a: %v", err)
				}
				// Dropping the already-dropped first constraint must fail closed against staged metadata.
				if _, err := txTplTwo.ExecContext(ctx, `ALTER TABLE doc_tpl_two DROP CONSTRAINT doc_tpl_two_a_key`); err == nil || !strings.Contains(err.Error(), "does not exist") {
					_ = txTplTwo.Rollback()
					_ = tplTwoDB.Close()
					tplTwoCleanup()
					t.Fatalf("txTplTwo duplicate DROP CONSTRAINT a: got %v, want does not exist", err)
				}
				if _, err := txTplTwo.ExecContext(ctx, `ALTER TABLE doc_tpl_two DROP CONSTRAINT doc_tpl_two_b_key`); err != nil {
					_ = txTplTwo.Rollback()
					_ = tplTwoDB.Close()
					tplTwoCleanup()
					t.Fatalf("txTplTwo DROP CONSTRAINT b: %v", err)
				}
				// Reusing the first dropped constraint's name in the same transaction
				// proves the second ALTER preserved the first removal in staged metadata.
				if _, err := txTplTwo.ExecContext(ctx, `CREATE TABLE doc_tpl_reuse (x TEXT CONSTRAINT doc_tpl_two_a_key UNIQUE) ENGINE = document WITH (document_format = 'json')`); err != nil {
					_ = txTplTwo.Rollback()
					_ = tplTwoDB.Close()
					tplTwoCleanup()
					t.Fatalf("txTplTwo CREATE TABLE doc_tpl_reuse: %v", err)
				}
				if err := txTplTwo.Commit(); err != nil {
					_ = tplTwoDB.Close()
					tplTwoCleanup()
					t.Fatalf("txTplTwo Commit: %v", err)
				}
				if twoMeta := createTableLikeMeta(t, tplTwoMgr, "doc_tpl_two"); len(twoMeta.Indexes) != 0 {
					_ = tplTwoDB.Close()
					tplTwoCleanup()
					t.Fatalf("expected both doc_tpl_two constraints dropped, got %+v", twoMeta.Indexes)
				}
				if err := tplTwoDB.Close(); err != nil {
					tplTwoCleanup()
					t.Fatalf("tplTwoDB.Close: %v", err)
				}
				tplTwoCleanup()
				tplTwoMgr2, tplTwoCleanup2 := openNonWALBackendTestManager(t, tplTwoDir)
				defer tplTwoCleanup2()
				tplTwoDB2 := tdbsql.OpenDB(tplTwoMgr2)
				defer func() { _ = tplTwoDB2.Close() }()
				if twoMeta2 := createTableLikeMeta(t, tplTwoMgr2, "doc_tpl_two"); len(twoMeta2.Indexes) != 0 {
					t.Fatalf("expected both doc_tpl_two constraints absent after reopen, got %+v", twoMeta2.Indexes)
				}
				alterMustExec(t, tplTwoDB2, `INSERT INTO doc_tpl_two (a, b) VALUES ('a1', 'b1')`)
				return
			}
			txMix, err := docDB2.Begin()
			if err != nil {
				t.Fatalf("BEGIN txMix: %v", err)
			}
			if _, err := txMix.Exec(`ALTER TABLE doc_like_u DROP CONSTRAINT "` + likeIdxName + `", DROP COLUMN code`); !errors.Is(err, tdbsql.ErrUnsupportedSQL) {
				_ = txMix.Rollback()
				t.Fatalf("tx mixed DROP CONSTRAINT + DROP COLUMN: got %v, want ErrUnsupportedSQL", err)
			}
			_ = txMix.Rollback()

			txRB, err := docDB2.Begin()
			if err != nil {
				t.Fatalf("BEGIN txRB: %v", err)
			}
			if _, err := txRB.Exec(`ALTER TABLE doc_like_u DROP CONSTRAINT "` + likeIdxName + `"`); err != nil {
				_ = txRB.Rollback()
				t.Fatalf("txRB DROP CONSTRAINT: %v", err)
			}
			if _, err := txRB.Exec(`INSERT INTO doc_like_u (code) VALUES ('k1')`); err != nil {
				_ = txRB.Rollback()
				t.Fatalf("txRB duplicate INSERT after DROP CONSTRAINT: %v", err)
			}
			if err := txRB.Rollback(); err != nil {
				t.Fatalf("txRB Rollback: %v", err)
			}
			if _, err := docDB2.Exec(`INSERT INTO doc_like_u (code) VALUES ('k1')`); !errors.Is(err, collections.ErrUniqueIndexConflict) {
				t.Fatalf("duplicate after rolled-back DROP CONSTRAINT: got %v, want ErrUniqueIndexConflict", err)
			}

			// Two-connection regression test: a concurrent insert committed after the
			// DDL transaction's REPEATABLE READ snapshot must survive DROP CONSTRAINT.
			ctx := context.Background()
			conn1, err := docDB2.Conn(ctx)
			if err != nil {
				t.Fatalf("docDB2.Conn(1): %v", err)
			}
			defer func() { _ = conn1.Close() }()
			conn2, err := docDB2.Conn(ctx)
			if err != nil {
				t.Fatalf("docDB2.Conn(2): %v", err)
			}
			defer func() { _ = conn2.Close() }()

			txConc, err := conn1.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelRepeatableRead})
			if err != nil {
				t.Fatalf("BEGIN txConc: %v", err)
			}
			var beforeCnt int64
			if err := txConc.QueryRowContext(ctx, `SELECT COUNT(*) FROM doc_like_u`).Scan(&beforeCnt); err != nil {
				_ = txConc.Rollback()
				t.Fatalf("txConc snapshot SELECT COUNT: %v", err)
			}
			if _, err := conn2.ExecContext(ctx, `INSERT INTO doc_like_u (code) VALUES ('concurrent_after_snap')`); err != nil {
				_ = txConc.Rollback()
				t.Fatalf("conn2 concurrent INSERT: %v", err)
			}
			if _, err := txConc.ExecContext(ctx, `ALTER TABLE doc_like_u DROP CONSTRAINT IF EXISTS no_such_c`); err != nil {
				_ = txConc.Rollback()
				t.Fatalf("txConc DROP CONSTRAINT IF EXISTS: %v", err)
			}
			if _, err := txConc.ExecContext(ctx, `ALTER TABLE doc_like_u DROP CONSTRAINT "`+likeIdxName+`"`); err != nil {
				_ = txConc.Rollback()
				t.Fatalf("txConc DROP CONSTRAINT: %v", err)
			}
			// Same-transaction duplicate insert after DROP CONSTRAINT must commit cleanly
			// while still preserving the concurrent insert from conn2.
			if _, err := txConc.ExecContext(ctx, `INSERT INTO doc_like_u (code) VALUES ('k1')`); err != nil {
				_ = txConc.Rollback()
				t.Fatalf("txConc same-tx duplicate INSERT after DROP CONSTRAINT: %v", err)
			}
			if err := txConc.Commit(); err != nil {
				t.Fatalf("txConc Commit: %v", err)
			}
			if afterLike := createTableLikeMeta(t, docMgr2, "doc_like_u"); len(afterLike.Indexes) != 0 {
				t.Fatalf("expected doc_like_u constraint dropped after tx commit, got %+v", afterLike.Indexes)
			}
			var afterCnt, concRowCnt, dupRowCnt int64
			if err := docDB2.QueryRow(`SELECT COUNT(*) FROM doc_like_u`).Scan(&afterCnt); err != nil {
				t.Fatalf("SELECT COUNT after txConc: %v", err)
			}
			if err := docDB2.QueryRow(`SELECT COUNT(*) FROM doc_like_u WHERE code = 'concurrent_after_snap'`).Scan(&concRowCnt); err != nil {
				t.Fatalf("SELECT concurrent row after txConc: %v", err)
			}
			if err := docDB2.QueryRow(`SELECT COUNT(*) FROM doc_like_u WHERE code = 'k1'`).Scan(&dupRowCnt); err != nil {
				t.Fatalf("SELECT duplicate k1 rows after txConc: %v", err)
			}
			if afterCnt != beforeCnt+2 || concRowCnt != 1 || dupRowCnt != 2 {
				t.Fatalf("unexpected row counts after DROP CONSTRAINT + same-tx dup insert: before=%d after=%d concRowCnt=%d dupRowCnt=%d", beforeCnt, afterCnt, concRowCnt, dupRowCnt)
			}

			// Constraint-only transaction (zero DML writes): DROP CONSTRAINT must
			// genuinely persist on commit and survive reopen.
			conDir := t.TempDir()
			coMgr, coCleanup := openNonWALBackendTestManager(t, conDir)
			coDB := tdbsql.OpenDB(coMgr)
			alterMustExec(t, coDB, `CREATE TABLE doc_con_only (code TEXT UNIQUE) ENGINE = document`+tc.withOpt)
			alterMustExec(t, coDB, `INSERT INTO doc_con_only (code) VALUES ('c1')`)
			if _, err := coDB.Exec(`INSERT INTO doc_con_only (code) VALUES ('c1')`); !errors.Is(err, collections.ErrUniqueIndexConflict) {
				_ = coDB.Close()
				coCleanup()
				t.Fatalf("duplicate doc_con_only.code before tx drop: got %v, want ErrUniqueIndexConflict", err)
			}
			txOnly, err := coDB.Begin()
			if err != nil {
				_ = coDB.Close()
				coCleanup()
				t.Fatalf("BEGIN txOnly: %v", err)
			}
			if _, err := txOnly.Exec(`ALTER TABLE doc_con_only DROP CONSTRAINT doc_con_only_code_key`); err != nil {
				_ = txOnly.Rollback()
				_ = coDB.Close()
				coCleanup()
				t.Fatalf("txOnly DROP CONSTRAINT: %v", err)
			}
			if err := txOnly.Commit(); err != nil {
				_ = coDB.Close()
				coCleanup()
				t.Fatalf("txOnly Commit: %v", err)
			}
			if coMeta := createTableLikeMeta(t, coMgr, "doc_con_only"); len(coMeta.Indexes) != 0 {
				_ = coDB.Close()
				coCleanup()
				t.Fatalf("expected doc_con_only constraint dropped after constraint-only tx commit, got %+v", coMeta.Indexes)
			}
			alterMustExec(t, coDB, `INSERT INTO doc_con_only (code) VALUES ('c1')`)
			if err := coDB.Close(); err != nil {
				coCleanup()
				t.Fatalf("coDB.Close: %v", err)
			}
			coCleanup()

			coMgr2, coCleanup2 := openNonWALBackendTestManager(t, conDir)
			defer coCleanup2()
			coDB2 := tdbsql.OpenDB(coMgr2)
			defer func() { _ = coDB2.Close() }()
			if coMeta2 := createTableLikeMeta(t, coMgr2, "doc_con_only"); len(coMeta2.Indexes) != 0 {
				t.Fatalf("expected doc_con_only constraint absent after reopen, got %+v", coMeta2.Indexes)
			}
			alterMustExec(t, coDB2, `INSERT INTO doc_con_only (code) VALUES ('c1')`)

			// Concurrent ordinary index added after tx snapshot remains visible to
			// commit-time constraint/index name collision validation (42P07).
			ovlDir := t.TempDir()
			ovlMgr, ovlCleanup := openNonWALBackendTestManager(t, ovlDir)
			defer ovlCleanup()
			ovlDB := tdbsql.OpenDB(ovlMgr)
			defer func() { _ = ovlDB.Close() }()
			alterMustExec(t, ovlDB, `CREATE TABLE doc_ovl_u (email TEXT UNIQUE) ENGINE = document`+tc.withOpt)
			ovlC1, err := ovlDB.Conn(ctx)
			if err != nil {
				t.Fatalf("ovlDB.Conn(1): %v", err)
			}
			defer func() { _ = ovlC1.Close() }()
			ovlC2, err := ovlDB.Conn(ctx)
			if err != nil {
				t.Fatalf("ovlDB.Conn(2): %v", err)
			}
			defer func() { _ = ovlC2.Close() }()
			txOvl, err := ovlC1.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelRepeatableRead})
			if err != nil {
				t.Fatalf("BEGIN txOvl: %v", err)
			}
			var ovlCnt int64
			if err := txOvl.QueryRowContext(ctx, `SELECT COUNT(*) FROM doc_ovl_u`).Scan(&ovlCnt); err != nil {
				_ = txOvl.Rollback()
				t.Fatalf("txOvl snapshot SELECT: %v", err)
			}
			if _, err := ovlC2.ExecContext(ctx, `CREATE INDEX doc_ovl_conc_idx ON doc_ovl_u (email)`); err != nil {
				_ = txOvl.Rollback()
				t.Fatalf("ovlC2 concurrent CREATE INDEX: %v", err)
			}
			if _, err := txOvl.ExecContext(ctx, `ALTER TABLE doc_ovl_u DROP CONSTRAINT doc_ovl_u_email_key`); err != nil {
				_ = txOvl.Rollback()
				t.Fatalf("txOvl DROP CONSTRAINT: %v", err)
			}
			if _, err := txOvl.ExecContext(ctx, `CREATE TABLE doc_ovl_new (code TEXT CONSTRAINT doc_ovl_conc_idx UNIQUE) ENGINE = document`+tc.withOpt); err != nil {
				_ = txOvl.Rollback()
				t.Fatalf("txOvl CREATE TABLE doc_ovl_new: %v", err)
			}
			if err := txOvl.Commit(); err == nil {
				t.Fatalf("expected SQLSTATE 42P07 on txOvl Commit colliding with concurrent index doc_ovl_conc_idx")
			} else {
				var se *tdbsql.SQLStateError
				if !errors.As(err, &se) || se.Code != "42P07" {
					t.Fatalf("txOvl Commit error = %v, want SQLSTATE 42P07", err)
				}
			}

			// Concurrent replacement of a UNIQUE constraint by an ordinary index of
			// the same name must fail closed with ErrTxnConflict in both
			// DropConstraintIndexes and transactional commit.
			alterMustExec(t, ovlDB, `CREATE TABLE doc_rep_u (email TEXT UNIQUE) ENGINE = document`+tc.withOpt)
			repCol, err := ovlMgr.OpenCollection("doc_rep_u")
			if err != nil {
				t.Fatalf("OpenCollection(doc_rep_u): %v", err)
			}
			repTx, err := ovlMgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationRepeatableRead})
			if err != nil {
				t.Fatalf("BeginTransaction(repTx): %v", err)
			}
			repMeta := repCol.Meta()
			repNewMeta := repMeta
			repNewMeta.Indexes = nil
			if handled, err := repTx.StageDropConstraintIndexes("doc_rep_u", repNewMeta, []string{"doc_rep_u_email_key"}); err != nil || !handled {
				_ = repTx.Abort()
				t.Fatalf("StageDropConstraintIndexes: handled=%v err=%v", handled, err)
			}
			if _, err := repCol.DropIndex("doc_rep_u_email_key"); err != nil {
				_ = repTx.Abort()
				t.Fatalf("repCol.DropIndex: %v", err)
			}
			if _, err := repCol.CreateIndex(collections.IndexDefinition{
				Name:       "doc_rep_u_email_key",
				Field:      "email",
				ValueType:  collections.IndexValueBSONOrderedV2,
				Components: []collections.IndexComponent{{Field: "email", Direction: collections.IndexDirectionAscending}},
			}); err != nil {
				_ = repTx.Abort()
				t.Fatalf("repCol.CreateIndex ordinary replacement: %v", err)
			}
			if _, err := repCol.DropConstraintIndexes([]string{"doc_rep_u_email_key"}); !errors.Is(err, collections.ErrTxnConflict) {
				_ = repTx.Abort()
				t.Fatalf("DropConstraintIndexes on replaced ordinary index: got %v, want ErrTxnConflict", err)
			}
			if err := repTx.Commit(ctx); !errors.Is(err, collections.ErrTxnConflict) {
				_ = repTx.Abort()
				t.Fatalf("repTx.Commit on replaced ordinary index: got %v, want ErrTxnConflict", err)
			}
			if rMeta := createTableLikeMeta(t, ovlMgr, "doc_rep_u"); len(rMeta.Indexes) != 1 || rMeta.Indexes[0].Name != "doc_rep_u_email_key" || rMeta.Indexes[0].Constraint {
				t.Fatalf("expected replaced ordinary index preserved, got %+v", rMeta.Indexes)
			}
		})
	}

	// Command-WAL backend rejects transactional DROP CONSTRAINT on ENGINE = document with 0A000.
	t.Run("doc_unique_command_wal_tx_reject", func(t *testing.T) {
		walDir := t.TempDir()
		walMgr, walCleanup := openCommandWALTestManager(t, walDir)
		defer walCleanup()
		walDB := tdbsql.OpenDB(walMgr)
		defer func() { _ = walDB.Close() }()
		alterMustExec(t, walDB, `CREATE TABLE doc_wal_u (email TEXT UNIQUE) ENGINE = document WITH (document_format = 'json')`)
		txWal, err := walDB.Begin()
		if err != nil {
			t.Fatalf("BEGIN txWal: %v", err)
		}
		if _, err := txWal.Exec(`ALTER TABLE doc_wal_u DROP CONSTRAINT doc_wal_u_email_key`); err == nil {
			_ = txWal.Rollback()
			t.Fatalf("expected SQLSTATE 0A000 for transactional DROP CONSTRAINT on Command-WAL ENGINE = document")
		} else {
			_ = txWal.Rollback()
			var se *tdbsql.SQLStateError
			if !errors.As(err, &se) || se.Code != "0A000" {
				t.Fatalf("Command-WAL tx DROP CONSTRAINT error = %v, want SQLSTATE 0A000", err)
			}
		}
		if wMeta := createTableLikeMeta(t, walMgr, "doc_wal_u"); len(wMeta.Indexes) != 1 || !wMeta.Indexes[0].Constraint {
			t.Fatalf("expected constraint intact after rejected Command-WAL tx drop, got %+v", wMeta.Indexes)
		}
	})

	// 16. Unquoted UNIQUE(A) targets unquoted `a`, not quoted `"A"`.
	alterMustExec(t, db, `CREATE TABLE fold_pref (id INT PRIMARY KEY, "A" INT, a INT, UNIQUE(A))`)
	fpMeta := createTableLikeMeta(t, mgr, "fold_pref")
	if len(fpMeta.Indexes) != 1 || fpMeta.Indexes[0].Field != "a" || !fpMeta.Indexes[0].Unique || !fpMeta.Indexes[0].Constraint {
		t.Fatalf("unexpected fold_pref indexes (want field 'a'): %+v", fpMeta.Indexes)
	}

	// 17. Explicit UNIQUE names are reserved before allocating default names.
	alterMustExec(t, db, `CREATE TABLE exp_first (id INT PRIMARY KEY, c INT UNIQUE, d INT CONSTRAINT exp_first_c_key UNIQUE)`)
	efMeta := createTableLikeMeta(t, mgr, "exp_first")
	if len(efMeta.Indexes) != 2 ||
		efMeta.Indexes[0].Name != "exp_first_c_key" || efMeta.Indexes[0].Field != "d" ||
		efMeta.Indexes[1].Name != "exp_first_c_key1" || efMeta.Indexes[1].Field != "c" {
		t.Fatalf("unexpected exp_first indexes: %+v", efMeta.Indexes)
	}

	// 18. ALTER TABLE DROP CONSTRAINT followed by DROP COLUMN succeeds in one statement,
	// and dropping the same constraint twice fails.
	alterMustExec(t, db, `CREATE TABLE drop_cc (id INT PRIMARY KEY, c INT UNIQUE)`)
	if _, err := db.Exec(`ALTER TABLE drop_cc DROP CONSTRAINT drop_cc_c_key, DROP CONSTRAINT drop_cc_c_key`); err == nil {
		t.Fatalf("expected error dropping same UNIQUE constraint twice")
	}
	alterMustExec(t, db, `ALTER TABLE drop_cc DROP CONSTRAINT drop_cc_c_key, DROP COLUMN c`)
	if dcMeta := createTableLikeMeta(t, mgr, "drop_cc"); len(dcMeta.Indexes) != 0 {
		t.Fatalf("expected no indexes left on drop_cc, got %+v", dcMeta.Indexes)
	}

	// 19. CREATE TABLE IF NOT EXISTS with named UNIQUE constraint is idempotent.
	alterMustExec(t, db, `CREATE TABLE IF NOT EXISTS ine_named_u (id INT PRIMARY KEY, email TEXT CONSTRAINT email_u UNIQUE)`)
	alterMustExec(t, db, `CREATE TABLE IF NOT EXISTS ine_named_u (id INT PRIMARY KEY, email TEXT CONSTRAINT email_u UNIQUE)`)

	// 20. Copied constraint-backed index via LIKE ... INCLUDING INDEXES does not
	// collide with destination CHECK constraint names.
	alterMustExec(t, db, `CREATE TABLE like_src_u (id INT PRIMARY KEY, a INT UNIQUE)`)
	alterMustExec(t, db, `CREATE TABLE like_dst_chk (LIKE like_src_u INCLUDING INDEXES, CONSTRAINT like_dst_chk_a_idx CHECK (a > 0))`)
	ldMeta := createTableLikeMeta(t, mgr, "like_dst_chk")
	if len(ldMeta.Indexes) != 1 || ldMeta.Indexes[0].Name == "like_dst_chk_a_idx" || !ldMeta.Indexes[0].Constraint {
		t.Fatalf("expected copied UNIQUE index name distinct from CHECK name, got %+v", ldMeta.Indexes)
	}
	alterMustExec(t, db, `ALTER TABLE like_dst_chk DROP CONSTRAINT like_dst_chk_a_idx`)
	if after := createTableLikeMeta(t, mgr, "like_dst_chk"); len(after.Indexes) != 1 {
		t.Fatalf("dropping CHECK must keep copied UNIQUE constraint index, got %+v", after.Indexes)
	}

	// 21. Inherited CHECK constraint names from LIKE ... INCLUDING ALL are reserved
	// so copied constraint-backed UNIQUE index names never collide with them.
	alterMustExec(t, db, `CREATE TABLE like_inh_src (id INT PRIMARY KEY, a INT UNIQUE, CONSTRAINT like_inh_dst_a_idx CHECK (a > 0))`)
	alterMustExec(t, db, `CREATE TABLE like_inh_dst (LIKE like_inh_src INCLUDING ALL)`)
	liMeta := createTableLikeMeta(t, mgr, "like_inh_dst")
	if len(liMeta.Indexes) != 1 || liMeta.Indexes[0].Name == "like_inh_dst_a_idx" || !liMeta.Indexes[0].Constraint {
		t.Fatalf("expected copied UNIQUE index name distinct from inherited CHECK name, got %+v", liMeta.Indexes)
	}

	// 22. UNIQUE constraint names are scoped per schema.
	alterMustExec(t, db, `CREATE SCHEMA tenant_a`)
	alterMustExec(t, db, `CREATE SCHEMA tenant_b`)
	alterMustExec(t, db, `CREATE TABLE tenant_a.users (id INT PRIMARY KEY, email TEXT CONSTRAINT email_key UNIQUE)`)
	alterMustExec(t, db, `CREATE TABLE tenant_b.users (id INT PRIMARY KEY, email TEXT CONSTRAINT email_key UNIQUE)`)

	// 23. Existing table's synthesized <table>_pkey name is reserved against
	// explicit UNIQUE constraint names on other tables in the same schema.
	alterMustExec(t, db, `CREATE TABLE pk_owner (id INT PRIMARY KEY)`)
	if _, err := db.Exec(`CREATE TABLE pk_thief (id INT, email TEXT CONSTRAINT pk_owner_pkey UNIQUE)`); err == nil {
		t.Fatalf("expected collision with existing table pk_owner_pkey")
	} else {
		var se *tdbsql.SQLStateError
		if !errors.As(err, &se) || se.Code != "42P07" {
			t.Fatalf("pk_owner_pkey collision error = %v, want SQLSTATE 42P07", err)
		}
	}

	// 24. Unquoted CONSTRAINT names fold to lowercase consistently across
	// CREATE TABLE and ALTER TABLE DROP CONSTRAINT.
	alterMustExec(t, db, `CREATE TABLE fold_cname (id INT PRIMARY KEY, email TEXT CONSTRAINT MixName UNIQUE)`)
	fcMeta := createTableLikeMeta(t, mgr, "fold_cname")
	if len(fcMeta.Indexes) != 1 || fcMeta.Indexes[0].Name != "mixname" {
		t.Fatalf("expected folded constraint name 'mixname', got %+v", fcMeta.Indexes)
	}
	alterMustExec(t, db, `ALTER TABLE fold_cname DROP CONSTRAINT mixname`)
	if after := createTableLikeMeta(t, mgr, "fold_cname"); len(after.Indexes) != 0 {
		t.Fatalf("expected mixname dropped, got %+v", after.Indexes)
	}

	// 25. ALTER TABLE ADD CONSTRAINT folds unquoted names to match DROP CONSTRAINT.
	alterMustExec(t, db, `ALTER TABLE fold_cname ADD CONSTRAINT Positive CHECK (id > 0)`)
	alterMustExec(t, db, `ALTER TABLE fold_cname DROP CONSTRAINT Positive`)

	// 26. Default UNIQUE constraint name uses folded column spelling while
	// keeping physical column name in IndexDefinition.Field.
	alterMustExec(t, db, `CREATE TABLE mixed_def (id INT PRIMARY KEY, Email TEXT UNIQUE)`)
	mdMeta := createTableLikeMeta(t, mgr, "mixed_def")
	if len(mdMeta.Indexes) != 1 || mdMeta.Indexes[0].Name != "mixed_def_email_key" || mdMeta.Indexes[0].Field != "Email" {
		t.Fatalf("unexpected mixed_def indexes: %+v", mdMeta.Indexes)
	}
	alterMustExec(t, db, `ALTER TABLE mixed_def DROP CONSTRAINT mixed_def_Email_key`)
	if after := createTableLikeMeta(t, mgr, "mixed_def"); len(after.Indexes) != 0 {
		t.Fatalf("expected mixed_def_email_key dropped, got %+v", after.Indexes)
	}

	// 27. Reverse-order collision: CREATE TABLE whose own name matches an
	// existing constraint-backed UNIQUE index name fails with SQLSTATE 42P07.
	alterMustExec(t, db, `CREATE TABLE occ_holder (id INT PRIMARY KEY, email TEXT CONSTRAINT occupied UNIQUE)`)
	if _, err := db.Exec(`CREATE TABLE occupied (id INT PRIMARY KEY)`); err == nil {
		t.Fatalf("expected SQLSTATE 42P07 for CREATE TABLE occupied colliding with UNIQUE constraint")
	} else {
		var se *tdbsql.SQLStateError
		if !errors.As(err, &se) || se.Code != "42P07" {
			t.Fatalf("occupied table collision error = %v, want SQLSTATE 42P07", err)
		}
	}

	// 28. Unquoted DROP CONSTRAINT matches mixed-case generated/legacy names case-insensitively.
	alterMustExec(t, db, `CREATE TABLE mix_chk (id INT PRIMARY KEY, Email INT CHECK (Email > 0))`)
	alterMustExec(t, db, `ALTER TABLE mix_chk DROP CONSTRAINT mix_chk_Email_check`)

	// 29. Concurrent autocommit CREATE TABLE claiming the same UNIQUE constraint name:
	// exactly one succeeds and one fails with SQLSTATE 42P07.
	var (
		wg      sync.WaitGroup
		startCh = make(chan struct{})
		errs    = make([]error, 2)
		stmts   = []string{
			`CREATE TABLE conc_auto_1 (id INT PRIMARY KEY, email TEXT CONSTRAINT shared_auto_u UNIQUE)`,
			`CREATE TABLE conc_auto_2 (id INT PRIMARY KEY, email TEXT CONSTRAINT shared_auto_u UNIQUE)`,
		}
	)
	for i := range stmts {
		wg.Add(1)
		go func(idx int, q string) {
			defer wg.Done()
			<-startCh
			_, errs[idx] = db.Exec(q)
		}(i, stmts[i])
	}
	close(startCh)
	wg.Wait()
	var okCount, dupCount int
	for _, err := range errs {
		if err == nil {
			okCount++
			continue
		}
		var se *tdbsql.SQLStateError
		if errors.As(err, &se) && se.Code == "42P07" {
			dupCount++
		} else {
			t.Fatalf("unexpected concurrent CREATE TABLE error: %v", err)
		}
	}
	if okCount != 1 || dupCount != 1 {
		t.Fatalf("concurrent autocommit UNIQUE collision: ok=%d dup=%d errs=%v, want ok=1 dup=1", okCount, dupCount, errs)
	}

	// 30. DROP CONSTRAINT exact-match pass runs across all constraint kinds before
	// case-insensitive fallback.
	alterMustExec(t, db, `CREATE TABLE exact_drop (id INT PRIMARY KEY, a INT, CONSTRAINT "C" CHECK (a > 0), CONSTRAINT c UNIQUE (a))`)
	alterMustExec(t, db, `ALTER TABLE exact_drop DROP CONSTRAINT c`)
	edMeta := createTableLikeMeta(t, mgr, "exact_drop")
	if len(edMeta.Indexes) != 0 {
		t.Fatalf("expected UNIQUE constraint c dropped, got indexes=%+v", edMeta.Indexes)
	}
	if edMeta.Options.RowSchema == nil || len(edMeta.Options.RowSchema.CheckConstraints) != 1 || edMeta.Options.RowSchema.CheckConstraints[0].Name != "C" {
		t.Fatalf("expected CHECK constraint \"C\" preserved, got %+v", edMeta.Options.RowSchema)
	}
	alterMustExec(t, db, `CREATE TABLE exact_drop_u (id INT PRIMARY KEY, a INT, b INT, CONSTRAINT "Foo" UNIQUE (a), CONSTRAINT foo UNIQUE (b))`)
	alterMustExec(t, db, `ALTER TABLE exact_drop_u DROP CONSTRAINT foo`)
	eduMeta := createTableLikeMeta(t, mgr, "exact_drop_u")
	if len(eduMeta.Indexes) != 1 || eduMeta.Indexes[0].Name != "Foo" {
		t.Fatalf("expected UNIQUE constraint \"Foo\" preserved and foo dropped, got %+v", eduMeta.Indexes)
	}

	// 31. Future table's synthesized <table>_pkey collides with existing
	// constraint-backed UNIQUE index name -> SQLSTATE 42P07.
	alterMustExec(t, db, `CREATE TABLE pkey_holder (id INT PRIMARY KEY, v INT CONSTRAINT future_pkey UNIQUE)`)
	if _, err := db.Exec(`CREATE TABLE future (id INT PRIMARY KEY)`); err == nil {
		t.Fatalf("expected SQLSTATE 42P07 for future_pkey collision")
	} else {
		var se *tdbsql.SQLStateError
		if !errors.As(err, &se) || se.Code != "42P07" {
			t.Fatalf("future_pkey collision error = %v, want SQLSTATE 42P07", err)
		}
	}

	// 33. Concurrent autocommit CREATE TABLE holder(CONSTRAINT occupied_race UNIQUE)
	// vs CREATE TABLE occupied_race(id INT PRIMARY KEY): exactly one succeeds.
	var (
		wg2      sync.WaitGroup
		startCh2 = make(chan struct{})
		errs2    = make([]error, 2)
		stmts2   = []string{
			`CREATE TABLE occ_race_holder (id INT PRIMARY KEY, a INT CONSTRAINT occupied_race UNIQUE)`,
			`CREATE TABLE occupied_race (id INT PRIMARY KEY)`,
		}
	)
	for i := range stmts2 {
		wg2.Add(1)
		go func(idx int, q string) {
			defer wg2.Done()
			<-startCh2
			_, errs2[idx] = db.Exec(q)
		}(i, stmts2[i])
	}
	close(startCh2)
	wg2.Wait()
	okCount, dupCount = 0, 0
	for _, err := range errs2 {
		if err == nil {
			okCount++
			continue
		}
		var se *tdbsql.SQLStateError
		if errors.As(err, &se) && se.Code == "42P07" {
			dupCount++
		} else {
			t.Fatalf("unexpected concurrent holder/table error: %v", err)
		}
	}
	if okCount != 1 || dupCount != 1 {
		t.Fatalf("concurrent holder/table collision: ok=%d dup=%d errs=%v, want ok=1 dup=1", okCount, dupCount, errs2)
	}

	// 34. Unquoted DROP CONSTRAINT IF EXISTS emailkey preserves quoted "EmailKey".
	alterMustExec(t, db, `CREATE TABLE q_email (id INT PRIMARY KEY, email TEXT CONSTRAINT "EmailKey" UNIQUE)`)
	alterMustExec(t, db, `ALTER TABLE q_email DROP CONSTRAINT IF EXISTS emailkey`)
	if qeMeta := createTableLikeMeta(t, mgr, "q_email"); len(qeMeta.Indexes) != 1 || qeMeta.Indexes[0].Name != "EmailKey" {
		t.Fatalf("expected quoted \"EmailKey\" preserved, got %+v", qeMeta.Indexes)
	}

	// 35. Concurrent CTAS vs CREATE TABLE claiming the same name as a UNIQUE
	// constraint: serialized under txDDLBarrierLockKey so exactly one succeeds.
	var (
		wg3      sync.WaitGroup
		startCh3 = make(chan struct{})
		errs3    = make([]error, 2)
		stmts3   = []string{
			`CREATE TABLE ctas_u_holder (id INT PRIMARY KEY, a INT CONSTRAINT ctas_occupied UNIQUE)`,
			`CREATE TABLE ctas_occupied AS SELECT 1 AS id`,
		}
	)
	for i := range stmts3 {
		wg3.Add(1)
		go func(idx int, q string) {
			defer wg3.Done()
			<-startCh3
			_, errs3[idx] = db.Exec(q)
		}(i, stmts3[i])
	}
	close(startCh3)
	wg3.Wait()
	okCount, dupCount = 0, 0
	for _, err := range errs3 {
		if err == nil {
			okCount++
			continue
		}
		var se *tdbsql.SQLStateError
		if errors.As(err, &se) && se.Code == "42P07" {
			dupCount++
		} else {
			t.Fatalf("unexpected concurrent CTAS/UNIQUE error: %v", err)
		}
	}
	if okCount != 1 || dupCount != 1 {
		t.Fatalf("concurrent CTAS/UNIQUE collision: ok=%d dup=%d errs=%v, want ok=1 dup=1", okCount, dupCount, errs3)
	}

	// 36. SHOW CREATE TABLE preserves quoted case-sensitive UNIQUE constraint and column names.
	alterMustExec(t, db, `CREATE TABLE show_q (id INT PRIMARY KEY, "A" INT, CONSTRAINT "ShowFoo" UNIQUE ("A"))`)
	sqShow := tdbsql.FormatShowCreateTable(createTableLikeMeta(t, mgr, "show_q"))
	if !strings.Contains(sqShow, `CONSTRAINT "ShowFoo" UNIQUE ("A")`) {
		t.Fatalf("SHOW CREATE TABLE missing quoted UNIQUE identifiers: %s", sqShow)
	}
	// Preserve quoted uppercase CHECK and FK constraint names in SHOW CREATE TABLE.
	alterMustExec(t, db, `CREATE TABLE show_cf_parent (id INT PRIMARY KEY)`)
	alterMustExec(t, db, `CREATE TABLE show_cf_child (id INT PRIMARY KEY, pid INT, CONSTRAINT "ChkUp" CHECK (id > 0), CONSTRAINT "FkUp" FOREIGN KEY (pid) REFERENCES show_cf_parent(id))`)
	cfShow := tdbsql.FormatShowCreateTable(createTableLikeMeta(t, mgr, "show_cf_child"))
	if !strings.Contains(cfShow, `CONSTRAINT "ChkUp" CHECK`) || !strings.Contains(cfShow, `CONSTRAINT "FkUp" FOREIGN KEY`) {
		t.Fatalf("SHOW CREATE TABLE missing quoted CHECK/FK constraint names: %s", cfShow)
	}

	// 37. UNIQUE constraints on non-row-schema engines (e.g. ENGINE = column) fail with 0A000.
	if _, err := db.Exec(`CREATE TABLE col_u (email TEXT UNIQUE) ENGINE = column`); err == nil {
		t.Fatalf("expected SQLSTATE 0A000 for UNIQUE on ENGINE = column without row schema")
	} else {
		var se *tdbsql.SQLStateError
		if !errors.As(err, &se) || se.Code != "0A000" {
			t.Fatalf("ENGINE = column UNIQUE error = %v, want SQLSTATE 0A000", err)
		}
	}

	// 38. Generated FK constraint names fold unquoted column names so unquoted DROP CONSTRAINT matches.
	alterMustExec(t, db, `CREATE TABLE fk_f_parent (id INT PRIMARY KEY)`)
	alterMustExec(t, db, `CREATE TABLE fk_f_child (id INT PRIMARY KEY, Pid INT REFERENCES fk_f_parent(id))`)
	alterMustExec(t, db, `ALTER TABLE fk_f_child DROP CONSTRAINT fk_f_child_Pid_fkey`)

	// 39. ALTER TABLE ALTER COLUMN DROP NOT NULL on a non-sparse UNIQUE constraint
	// flips Sparse=true so PostgreSQL NULLS DISTINCT semantics are preserved.
	alterMustExec(t, db, `CREATE TABLE nn_drop_u (id SERIAL PRIMARY KEY, a INT NOT NULL, b INT NOT NULL, UNIQUE (a, b))`)
	if before := createTableLikeMeta(t, mgr, "nn_drop_u"); len(before.Indexes) != 1 || before.Indexes[0].Sparse {
		t.Fatalf("expected non-sparse UNIQUE before DROP NOT NULL, got %+v", before.Indexes)
	}
	alterMustExec(t, db, `ALTER TABLE nn_drop_u ALTER COLUMN b DROP NOT NULL`)
	if after := createTableLikeMeta(t, mgr, "nn_drop_u"); len(after.Indexes) != 1 || !after.Indexes[0].Sparse {
		t.Fatalf("expected sparse UNIQUE after DROP NOT NULL, got %+v", after.Indexes)
	}
	alterMustExec(t, db, `INSERT INTO nn_drop_u (a, b) VALUES (1, NULL)`)
	alterMustExec(t, db, `INSERT INTO nn_drop_u (a, b) VALUES (1, NULL)`)
	alterMustExec(t, db, `INSERT INTO nn_drop_u (a, b) VALUES (1, 2)`)
	if _, err := db.Exec(`INSERT INTO nn_drop_u (a, b) VALUES (1, 2)`); !errors.Is(err, collections.ErrUniqueIndexConflict) {
		t.Fatalf("duplicate non-NULL after DROP NOT NULL: got %v, want ErrUniqueIndexConflict", err)
	}

	// 40. ALTER TABLE DROP CONSTRAINT followed by ALTER COLUMN TYPE succeeds in one statement.
	alterMustExec(t, db, `CREATE TABLE drop_retype_u (id INT PRIMARY KEY, a INT UNIQUE)`)
	alterMustExec(t, db, `ALTER TABLE drop_retype_u DROP CONSTRAINT drop_retype_u_a_key, ALTER COLUMN a TYPE TEXT`)
	if drMeta := createTableLikeMeta(t, mgr, "drop_retype_u"); len(drMeta.Indexes) != 0 {
		t.Fatalf("expected drop_retype_u_a_key dropped, got %+v", drMeta.Indexes)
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

	// Transactional DROP INDEX on constraint index fails with 2BP01;
	// transactional ALTER TABLE DROP CONSTRAINT removes the backing index.
	tx2, err := db.Begin()
	if err != nil {
		t.Fatalf("BEGIN tx2: %v", err)
	}
	if _, err := tx2.Exec(`DROP INDEX tx_uniq_email_key ON tx_uniq`); err == nil {
		t.Fatalf("expected SQLSTATE 2BP01 on tx DROP INDEX of UNIQUE constraint")
	} else {
		var se *tdbsql.SQLStateError
		if !errors.As(err, &se) || se.Code != "2BP01" {
			t.Fatalf("tx DROP INDEX constraint error = %v, want SQLSTATE 2BP01", err)
		}
	}
	_ = tx2.Rollback()

	tx3, err := db.Begin()
	if err != nil {
		t.Fatalf("BEGIN tx3: %v", err)
	}
	if _, err := tx3.Exec(`ALTER TABLE tx_uniq DROP CONSTRAINT tx_uniq_email_key`); err != nil {
		t.Fatalf("tx ALTER TABLE DROP CONSTRAINT: %v", err)
	}
	if err := tx3.Commit(); err != nil {
		t.Fatalf("COMMIT tx3: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO tx_uniq (email, tag) VALUES ('u@example.com', 'two')`); err != nil {
		t.Fatalf("duplicate tx_uniq.email after DROP CONSTRAINT: %v", err)
	}

	// Multi-index DROP INDEX preflights constraint ownership so ordinary_idx stays intact.
	alterMustExec(t, db, `CREATE INDEX ordinary_idx ON tx_uniq (id)`)
	if _, err := db.Exec(`DROP INDEX ordinary_idx, tx_uniq_pair_key`); err == nil {
		t.Fatalf("expected SQLSTATE 2BP01 on multi-index DROP INDEX containing UNIQUE constraint")
	} else {
		var se *tdbsql.SQLStateError
		if !errors.As(err, &se) || se.Code != "2BP01" {
			t.Fatalf("multi-index DROP INDEX error = %v, want SQLSTATE 2BP01", err)
		}
	}
	afterDropFail := createTableLikeMeta(t, mgr, "tx_uniq")
	foundOrdinary := false
	for _, ix := range afterDropFail.Indexes {
		if ix.Name == "ordinary_idx" {
			foundOrdinary = true
			break
		}
	}
	if !foundOrdinary {
		t.Fatalf("ordinary_idx must remain intact after failed multi-index DROP INDEX; indexes=%+v", afterDropFail.Indexes)
	}

	// Transactional DROP CONSTRAINT + DROP COLUMN in one statement succeeds,
	// and dropping the same constraint twice fails.
	tx4, err := db.Begin()
	if err != nil {
		t.Fatalf("BEGIN tx4: %v", err)
	}
	if _, err := tx4.Exec(`CREATE TABLE tx_drop_cc (id INT PRIMARY KEY, c INT UNIQUE)`); err != nil {
		t.Fatalf("CREATE TABLE tx_drop_cc: %v", err)
	}
	if _, err := tx4.Exec(`ALTER TABLE tx_drop_cc DROP CONSTRAINT tx_drop_cc_c_key, DROP CONSTRAINT tx_drop_cc_c_key`); err == nil {
		t.Fatalf("expected error dropping same tx UNIQUE constraint twice")
	}
	_ = tx4.Rollback()

	tx5, err := db.Begin()
	if err != nil {
		t.Fatalf("BEGIN tx5: %v", err)
	}
	if _, err := tx5.Exec(`CREATE TABLE tx_drop_cc2 (id INT PRIMARY KEY, c INT UNIQUE)`); err != nil {
		t.Fatalf("CREATE TABLE tx_drop_cc2: %v", err)
	}
	if _, err := tx5.Exec(`ALTER TABLE tx_drop_cc2 DROP CONSTRAINT tx_drop_cc2_c_key, DROP COLUMN c`); err != nil {
		t.Fatalf("tx DROP CONSTRAINT + DROP COLUMN: %v", err)
	}
	if err := tx5.Commit(); err != nil {
		t.Fatalf("COMMIT tx5: %v", err)
	}
	if dc2Meta := createTableLikeMeta(t, mgr, "tx_drop_cc2"); len(dc2Meta.Indexes) != 0 {
		t.Fatalf("expected no indexes left on tx_drop_cc2, got %+v", dc2Meta.Indexes)
	}

	// Transactional CREATE TABLE IF NOT EXISTS with named UNIQUE constraint is idempotent.
	tx6, err := db.Begin()
	if err != nil {
		t.Fatalf("BEGIN tx6: %v", err)
	}
	if _, err := tx6.Exec(`CREATE TABLE IF NOT EXISTS tx_ine_named_u (id INT PRIMARY KEY, email TEXT CONSTRAINT tx_email_u UNIQUE)`); err != nil {
		t.Fatalf("first tx CREATE TABLE IF NOT EXISTS: %v", err)
	}
	if _, err := tx6.Exec(`CREATE TABLE IF NOT EXISTS tx_ine_named_u (id INT PRIMARY KEY, email TEXT CONSTRAINT tx_email_u UNIQUE)`); err != nil {
		t.Fatalf("second tx CREATE TABLE IF NOT EXISTS: %v", err)
	}
	if err := tx6.Commit(); err != nil {
		t.Fatalf("COMMIT tx6: %v", err)
	}

	// Two concurrent transactions creating tables with the same explicit UNIQUE
	// constraint name: first commits, second fails with SQLSTATE 42P07 at COMMIT.
	c1, err := db.Begin()
	if err != nil {
		t.Fatalf("BEGIN c1: %v", err)
	}
	c2, err := db.Begin()
	if err != nil {
		t.Fatalf("BEGIN c2: %v", err)
	}
	if _, err := c1.Exec(`CREATE TABLE race_u1 (id INT PRIMARY KEY, email TEXT CONSTRAINT shared_u_name UNIQUE)`); err != nil {
		t.Fatalf("c1 CREATE TABLE: %v", err)
	}
	if _, err := c2.Exec(`CREATE TABLE race_u2 (id INT PRIMARY KEY, email TEXT CONSTRAINT shared_u_name UNIQUE)`); err != nil {
		t.Fatalf("c2 CREATE TABLE: %v", err)
	}
	if err := c1.Commit(); err != nil {
		t.Fatalf("c1 COMMIT: %v", err)
	}
	if err := c2.Commit(); err == nil {
		t.Fatalf("expected SQLSTATE 42P07 on c2 COMMIT for colliding UNIQUE constraint name")
	} else {
		var se *tdbsql.SQLStateError
		if !errors.As(err, &se) || se.Code != "42P07" {
			t.Fatalf("c2 COMMIT error = %v, want SQLSTATE 42P07", err)
		}
	}

	// Dropping a constraint in a tx and reusing its name in a new table in the
	// same tx succeeds.
	txReuse, err := db.Begin()
	if err != nil {
		t.Fatalf("BEGIN txReuse: %v", err)
	}
	if _, err := txReuse.Exec(`ALTER TABLE race_u1 DROP CONSTRAINT shared_u_name`); err != nil {
		t.Fatalf("DROP CONSTRAINT in txReuse: %v", err)
	}
	if _, err := txReuse.Exec(`CREATE TABLE race_u_reused (id INT PRIMARY KEY, email TEXT CONSTRAINT shared_u_name UNIQUE)`); err != nil {
		t.Fatalf("CREATE TABLE reusing constraint name in txReuse: %v", err)
	}
	if err := txReuse.Commit(); err != nil {
		t.Fatalf("COMMIT txReuse: %v", err)
	}

	// Drop-and-recreate table with explicit UNIQUE constraint name checks commit-time
	// collisions against live catalog (excluding its own dropped catalog entry).
	txRecreate, err := db.Begin()
	if err != nil {
		t.Fatalf("BEGIN txRecreate: %v", err)
	}
	if _, err := txRecreate.Exec(`DROP TABLE race_u_reused`); err != nil {
		t.Fatalf("DROP TABLE in txRecreate: %v", err)
	}
	if _, err := txRecreate.Exec(`CREATE TABLE race_u_reused (id INT PRIMARY KEY, email TEXT CONSTRAINT shared_u_name UNIQUE)`); err != nil {
		t.Fatalf("recreate table in txRecreate: %v", err)
	}
	if err := txRecreate.Commit(); err != nil {
		t.Fatalf("COMMIT txRecreate: %v", err)
	}

	// Staged-created table name colliding with a staged UNIQUE constraint name
	// in the same transaction fails with SQLSTATE 42P07 at COMMIT.
	txSameName, err := db.Begin()
	if err != nil {
		t.Fatalf("BEGIN txSameName: %v", err)
	}
	if _, err := txSameName.Exec(`CREATE TABLE tx_u_holder (id INT PRIMARY KEY, a INT CONSTRAINT txnname UNIQUE)`); err != nil {
		t.Fatalf("txSameName CREATE TABLE tx_u_holder: %v", err)
	}
	if _, err := txSameName.Exec(`CREATE TABLE txnname (id INT PRIMARY KEY)`); err == nil {
		t.Fatalf("expected SQLSTATE 42P07 on txSameName CREATE TABLE txnname")
	} else {
		var se *tdbsql.SQLStateError
		if !errors.As(err, &se) || se.Code != "42P07" {
			t.Fatalf("txSameName CREATE TABLE error = %v, want SQLSTATE 42P07", err)
		}
	}
	_ = txSameName.Rollback()

	// Duplicate INSERT into a table with a UNIQUE constraint inside a transaction
	// is rejected at COMMIT time (consistent with CREATE UNIQUE INDEX), while
	// repeated NULLs commit cleanly (NULLS DISTINCT).
	txNull, err := db.Begin()
	if err != nil {
		t.Fatalf("BEGIN txNull: %v", err)
	}
	if _, err := txNull.Exec(`CREATE TABLE tx_null_u (id SERIAL PRIMARY KEY, email TEXT UNIQUE)`); err != nil {
		t.Fatalf("txNull CREATE TABLE: %v", err)
	}
	if _, err := txNull.Exec(`INSERT INTO tx_null_u (email) VALUES (NULL)`); err != nil {
		t.Fatalf("txNull first NULL INSERT: %v", err)
	}
	if _, err := txNull.Exec(`INSERT INTO tx_null_u (email) VALUES (NULL)`); err != nil {
		t.Fatalf("txNull second NULL INSERT: %v", err)
	}
	if err := txNull.Commit(); err != nil {
		t.Fatalf("txNull COMMIT: %v", err)
	}

	txDup, err := db.Begin()
	if err != nil {
		t.Fatalf("BEGIN txDup: %v", err)
	}
	if _, err := txDup.Exec(`INSERT INTO tx_null_u (email) VALUES ('dup@example.com')`); err != nil {
		t.Fatalf("txDup first INSERT: %v", err)
	}
	if _, err := txDup.Exec(`INSERT INTO tx_null_u (email) VALUES ('dup@example.com')`); err != nil {
		t.Fatalf("txDup second INSERT: %v", err)
	}
	if err := txDup.Commit(); !errors.Is(err, collections.ErrUniqueIndexConflict) {
		t.Fatalf("txDup COMMIT: got %v, want ErrUniqueIndexConflict", err)
	}

	// ON CONFLICT ON CONSTRAINT matches exact named UNIQUE index before
	// case-insensitive comparison with synthesized <table>_pkey.
	alterMustExec(t, db, `CREATE TABLE oc_t (id INT PRIMARY KEY, code TEXT, CONSTRAINT "oc_t_PKEY" UNIQUE (code))`)
	alterMustExec(t, db, `INSERT INTO oc_t (id, code) VALUES (1, 'x')`)
	alterMustExec(t, db, `INSERT INTO oc_t (id, code) VALUES (2, 'x') ON CONFLICT ON CONSTRAINT "oc_t_PKEY" DO NOTHING`)
	if _, err := db.Exec(`INSERT INTO oc_t (id, code) VALUES (1, 'y') ON CONFLICT ON CONSTRAINT "oc_t_PKEY" DO NOTHING`); err == nil {
		t.Fatalf("expected PK conflict when targeting named UNIQUE constraint \"oc_t_PKEY\"")
	}
	// Unquoted ON CONFLICT ON CONSTRAINT oc_t_PKEY folds to oc_t_pkey (PK), not "oc_t_PKEY".
	alterMustExec(t, db, `INSERT INTO oc_t (id, code) VALUES (1, 'y') ON CONFLICT ON CONSTRAINT oc_t_PKEY DO NOTHING`)

	// Transactional unquoted DROP CONSTRAINT IF EXISTS preserves quoted "EmailKey".
	txQ, err := db.Begin()
	if err != nil {
		t.Fatalf("BEGIN txQ: %v", err)
	}
	if _, err := txQ.Exec(`CREATE TABLE tx_q_email (id INT PRIMARY KEY, email TEXT CONSTRAINT "EmailKey" UNIQUE)`); err != nil {
		t.Fatalf("CREATE TABLE tx_q_email: %v", err)
	}
	if _, err := txQ.Exec(`ALTER TABLE tx_q_email DROP CONSTRAINT IF EXISTS emailkey`); err != nil {
		t.Fatalf("tx DROP CONSTRAINT IF EXISTS emailkey: %v", err)
	}
	if err := txQ.Commit(); err != nil {
		t.Fatalf("COMMIT txQ: %v", err)
	}
	if tqeMeta := createTableLikeMeta(t, mgr, "tx_q_email"); len(tqeMeta.Indexes) != 1 || tqeMeta.Indexes[0].Name != "EmailKey" {
		t.Fatalf("expected tx quoted \"EmailKey\" preserved, got %+v", tqeMeta.Indexes)
	}

	// ON CONFLICT ON CONSTRAINT requires exact match for constraint-backed UNIQUE
	// indexes (unquoted ocemailkey must NOT match quoted "OcEmailKey").
	alterMustExec(t, db, `CREATE TABLE oc_q (id INT PRIMARY KEY, email TEXT CONSTRAINT "OcEmailKey" UNIQUE)`)
	if _, err := db.Exec(`INSERT INTO oc_q (id, email) VALUES (1, 'a@b.com') ON CONFLICT ON CONSTRAINT ocemailkey DO NOTHING`); err == nil {
		t.Fatalf("expected invalid ON CONFLICT target error for folded ocemailkey vs quoted \"OcEmailKey\"")
	}
	alterMustExec(t, db, `INSERT INTO oc_q (id, email) VALUES (1, 'a@b.com') ON CONFLICT ON CONSTRAINT "OcEmailKey" DO NOTHING`)

	// SHOW CREATE TABLE preserves named single-column and composite UNIQUE constraints
	// and round-trips cleanly.
	srcShowMeta := createTableLikeMeta(t, mgr, "tx_uniq")
	showDDL := tdbsql.FormatShowCreateTable(srcShowMeta)
	if !strings.Contains(showDDL, `CONSTRAINT tx_uniq_pair_key UNIQUE (email, tag)`) {
		t.Fatalf("SHOW CREATE TABLE missing composite UNIQUE constraint: %s", showDDL)
	}
	rtDDL := strings.Replace(showDDL, `tx_uniq`, `tx_uniq_rt`, 1)
	rtDDL = strings.Replace(rtDDL, `tx_uniq_pair_key`, `tx_uniq_rt_pair_key`, 1)
	alterMustExec(t, db, rtDDL)
	alterMustExec(t, db, `INSERT INTO tx_uniq_rt (email, tag) VALUES ('rt@example.com', 'a')`)
	if _, err := db.Exec(`INSERT INTO tx_uniq_rt (email, tag) VALUES ('rt@example.com', 'a')`); !errors.Is(err, collections.ErrUniqueIndexConflict) {
		t.Fatalf("SHOW CREATE TABLE round-trip duplicate: got %v, want ErrUniqueIndexConflict", err)
	}

	// SET CONSTRAINTS folds unquoted constraint names consistently.
	alterMustExec(t, db, `CREATE TABLE sc_parent (id INT PRIMARY KEY)`)
	alterMustExec(t, db, `CREATE TABLE sc_child (id INT PRIMARY KEY, pid INT, CONSTRAINT MyFkName FOREIGN KEY (pid) REFERENCES sc_parent (id) DEFERRABLE INITIALLY IMMEDIATE)`)
	txSC, err := db.Begin()
	if err != nil {
		t.Fatalf("BEGIN txSC: %v", err)
	}
	if _, err := txSC.Exec(`SET CONSTRAINTS MyFkName DEFERRED`); err != nil {
		t.Fatalf("SET CONSTRAINTS MyFkName DEFERRED: %v", err)
	}
	_ = txSC.Rollback()

	// Explicit CREATE INDEX cannot claim an existing UNIQUE constraint name
	// (autocommit, in-tx, and concurrent commit-time).
	alterMustExec(t, db, `CREATE TABLE idx_u_owner (id INT PRIMARY KEY, a INT CONSTRAINT u_reserved_name UNIQUE)`)
	alterMustExec(t, db, `CREATE TABLE idx_u_other (id INT PRIMARY KEY, b INT)`)
	if _, err := db.Exec(`CREATE INDEX u_reserved_name ON idx_u_other (b)`); err == nil {
		t.Fatalf("expected SQLSTATE 42P07 for autocommit CREATE INDEX claiming UNIQUE constraint name")
	} else {
		var se *tdbsql.SQLStateError
		if !errors.As(err, &se) || se.Code != "42P07" {
			t.Fatalf("autocommit CREATE INDEX collision error = %v, want SQLSTATE 42P07", err)
		}
	}
	txIdx, err := db.Begin()
	if err != nil {
		t.Fatalf("BEGIN txIdx: %v", err)
	}
	if _, err := txIdx.Exec(`CREATE INDEX u_reserved_name ON idx_u_other (b)`); err == nil {
		t.Fatalf("expected SQLSTATE 42P07 for tx CREATE INDEX claiming UNIQUE constraint name")
	} else {
		var se *tdbsql.SQLStateError
		if !errors.As(err, &se) || se.Code != "42P07" {
			t.Fatalf("tx CREATE INDEX collision error = %v, want SQLSTATE 42P07", err)
		}
	}
	_ = txIdx.Rollback()

	// Concurrent commit-time collision: tx1 adds UNIQUE constraint, tx2 adds index with same name.
	txC1, err := db.Begin()
	if err != nil {
		t.Fatalf("BEGIN txC1: %v", err)
	}
	txC2, err := db.Begin()
	if err != nil {
		t.Fatalf("BEGIN txC2: %v", err)
	}
	if _, err := txC1.Exec(`CREATE TABLE idx_u_conc (id INT PRIMARY KEY, a INT CONSTRAINT u_conc_name UNIQUE)`); err != nil {
		t.Fatalf("txC1 CREATE TABLE: %v", err)
	}
	if _, err := txC2.Exec(`CREATE INDEX u_conc_name ON idx_u_other (b)`); err != nil {
		t.Fatalf("txC2 CREATE INDEX: %v", err)
	}
	if err := txC1.Commit(); err != nil {
		t.Fatalf("txC1 COMMIT: %v", err)
	}
	if err := txC2.Commit(); err == nil {
		t.Fatalf("expected SQLSTATE 42P07 on txC2 COMMIT for CREATE INDEX claiming UNIQUE constraint name")
	} else {
		var se *tdbsql.SQLStateError
		if !errors.As(err, &se) || se.Code != "42P07" {
			t.Fatalf("txC2 COMMIT error = %v, want SQLSTATE 42P07", err)
		}
	}

	// Creating an ordinary index, dropping it, and reusing its name for a UNIQUE
	// constraint in the same transaction succeeds.
	txIdxReuse, err := db.Begin()
	if err != nil {
		t.Fatalf("BEGIN txIdxReuse: %v", err)
	}
	if _, err := txIdxReuse.Exec(`CREATE INDEX reused_i_u ON idx_u_other (b)`); err != nil {
		t.Fatalf("txIdxReuse CREATE INDEX: %v", err)
	}
	if _, err := txIdxReuse.Exec(`DROP INDEX reused_i_u ON idx_u_other`); err != nil {
		t.Fatalf("txIdxReuse DROP INDEX: %v", err)
	}
	if _, err := txIdxReuse.Exec(`CREATE TABLE idx_reuse_tbl (id INT PRIMARY KEY, a INT CONSTRAINT reused_i_u UNIQUE)`); err != nil {
		t.Fatalf("txIdxReuse CREATE TABLE: %v", err)
	}
	if err := txIdxReuse.Commit(); err != nil {
		t.Fatalf("txIdxReuse COMMIT: %v", err)
	}

	// Dropping a table with a UNIQUE constraint and creating an ordinary index with
	// that name on another table in the same transaction (with DML) commits cleanly.
	txDropReuse, err := db.Begin()
	if err != nil {
		t.Fatalf("BEGIN txDropReuse: %v", err)
	}
	if _, err := txDropReuse.Exec(`DROP TABLE idx_reuse_tbl`); err != nil {
		t.Fatalf("txDropReuse DROP TABLE: %v", err)
	}
	if _, err := txDropReuse.Exec(`INSERT INTO idx_u_other (id, b) VALUES (10, 20)`); err != nil {
		t.Fatalf("txDropReuse INSERT: %v", err)
	}
	if _, err := txDropReuse.Exec(`CREATE INDEX reused_i_u ON idx_u_other (b)`); err != nil {
		t.Fatalf("txDropReuse CREATE INDEX: %v", err)
	}
	if err := txDropReuse.Commit(); err != nil {
		t.Fatalf("txDropReuse COMMIT: %v", err)
	}

	// Transactional ALTER TABLE DROP NOT NULL on a non-sparse UNIQUE constraint
	// flips Sparse=true so repeated (1, NULL) rows commit cleanly.
	txNN, err := db.Begin()
	if err != nil {
		t.Fatalf("BEGIN txNN: %v", err)
	}
	if _, err := txNN.Exec(`CREATE TABLE tx_nn_drop_u (id SERIAL PRIMARY KEY, a INT NOT NULL, b INT NOT NULL, UNIQUE (a, b))`); err != nil {
		t.Fatalf("txNN CREATE TABLE: %v", err)
	}
	if _, err := txNN.Exec(`ALTER TABLE tx_nn_drop_u ALTER COLUMN b DROP NOT NULL`); err != nil {
		t.Fatalf("txNN DROP NOT NULL: %v", err)
	}
	if _, err := txNN.Exec(`INSERT INTO tx_nn_drop_u (a, b) VALUES (1, NULL)`); err != nil {
		t.Fatalf("txNN first (1, NULL): %v", err)
	}
	if _, err := txNN.Exec(`INSERT INTO tx_nn_drop_u (a, b) VALUES (1, NULL)`); err != nil {
		t.Fatalf("txNN second (1, NULL): %v", err)
	}
	if err := txNN.Commit(); err != nil {
		t.Fatalf("txNN COMMIT: %v", err)
	}
	if after := createTableLikeMeta(t, mgr, "tx_nn_drop_u"); len(after.Indexes) != 1 || !after.Indexes[0].Sparse {
		t.Fatalf("expected sparse UNIQUE after tx DROP NOT NULL, got %+v", after.Indexes)
	}

	// Transactional ALTER TABLE DROP CONSTRAINT + ALTER COLUMN TYPE succeeds in one statement.
	txDR, err := db.Begin()
	if err != nil {
		t.Fatalf("BEGIN txDR: %v", err)
	}
	if _, err := txDR.Exec(`CREATE TABLE tx_drop_retype_u (id INT PRIMARY KEY, a INT UNIQUE)`); err != nil {
		t.Fatalf("txDR CREATE TABLE: %v", err)
	}
	if _, err := txDR.Exec(`ALTER TABLE tx_drop_retype_u DROP CONSTRAINT tx_drop_retype_u_a_key, ALTER COLUMN a TYPE TEXT`); err != nil {
		t.Fatalf("txDR DROP CONSTRAINT + ALTER TYPE: %v", err)
	}
	if err := txDR.Commit(); err != nil {
		t.Fatalf("txDR COMMIT: %v", err)
	}
	if tdrMeta := createTableLikeMeta(t, mgr, "tx_drop_retype_u"); len(tdrMeta.Indexes) != 0 {
		t.Fatalf("expected tx_drop_retype_u_a_key dropped, got %+v", tdrMeta.Indexes)
	}
}
