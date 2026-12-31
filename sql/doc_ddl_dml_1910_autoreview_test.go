package sql_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"treedb.dev/collections"
	tdbsql "treedb.dev/sql"
)

func TestAutoreview1910_PkeySchemaNamespaceCollisions(t *testing.T) {
	mgr, db, cleanup := openDocAlterTestDB(t, false)
	defer cleanup()

	assertSQLState42P07 := func(t *testing.T, label string, err error) {
		t.Helper()
		if err == nil {
			t.Fatalf("%s: expected 42P07 error, got nil", label)
		}
		var stateErr *tdbsql.SQLStateError
		if !errors.As(err, &stateErr) || stateErr.Code != "42P07" {
			t.Fatalf("%s: err = %v, want SQLSTATE 42P07", label, err)
		}
	}

	// Order 1: table `doc1_pkey` exists first, then `doc1 (id INT PRIMARY KEY)` must be rejected.
	if _, err := db.Exec(`CREATE TABLE doc1_pkey (x INT) ENGINE = document`); err != nil {
		t.Fatalf("CREATE TABLE doc1_pkey: %v", err)
	}
	_, err := db.Exec(`CREATE TABLE doc1 (id INT PRIMARY KEY, v TEXT) ENGINE = document`)
	assertSQLState42P07(t, "create doc1 after doc1_pkey", err)

	// Order 2: `doc2 (id INT PRIMARY KEY)` exists first, then `doc2_pkey` table and index must be rejected.
	if _, err := db.Exec(`CREATE TABLE doc2 (id INT PRIMARY KEY, v TEXT) ENGINE = document`); err != nil {
		t.Fatalf("CREATE TABLE doc2: %v", err)
	}
	_, err = db.Exec(`CREATE TABLE doc2_pkey (x INT) ENGINE = document`)
	assertSQLState42P07(t, "create doc2_pkey after doc2", err)

	if _, err := db.Exec(`CREATE TABLE other_tbl (x INT) ENGINE = document`); err != nil {
		t.Fatalf("CREATE TABLE other_tbl: %v", err)
	}
	_, err = db.Exec(`CREATE INDEX doc2_pkey ON other_tbl (x)`)
	assertSQLState42P07(t, "create index doc2_pkey after doc2", err)

	// CREATE TABLE IF NOT EXISTS on an existing PK table must NOT falsely self-collide.
	if _, err := db.Exec(`CREATE TABLE IF NOT EXISTS doc2 (id INT PRIMARY KEY, v TEXT) ENGINE = document`); err != nil {
		t.Fatalf("CREATE TABLE IF NOT EXISTS doc2: %v", err)
	}

	// Transactional DDL: staged table colliding with live _pkey (and live table colliding with staged _pkey).
	tx1, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin tx1: %v", err)
	}
	_, err1 := tx1.Exec(`CREATE TABLE doc2_pkey (x INT) ENGINE = document`)
	if err1 == nil {
		err1 = tx1.Commit()
	} else {
		_ = tx1.Rollback()
	}
	assertSQLState42P07(t, "tx create doc2_pkey against live doc2", err1)

	tx2, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin tx2: %v", err)
	}
	_, err2 := tx2.Exec(`CREATE TABLE doc1 (id INT PRIMARY KEY) ENGINE = document`)
	if err2 == nil {
		err2 = tx2.Commit()
	} else {
		_ = tx2.Rollback()
	}
	assertSQLState42P07(t, "tx create doc1 against live doc1_pkey", err2)

	// Transactional DDL: concurrent/same-tx creation of both `txdoc` (with PK) and `txdoc_pkey` in either order.
	tx3, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin tx3: %v", err)
	}
	if _, err := tx3.Exec(`CREATE TABLE txdoc (id INT PRIMARY KEY) ENGINE = document`); err != nil {
		_ = tx3.Rollback()
		t.Fatalf("tx3 CREATE TABLE txdoc: %v", err)
	}
	_, err3 := tx3.Exec(`CREATE TABLE txdoc_pkey (x INT) ENGINE = document`)
	if err3 == nil {
		err3 = tx3.Commit()
	} else {
		_ = tx3.Rollback()
	}
	assertSQLState42P07(t, "same-tx txdoc then txdoc_pkey", err3)

	tx4, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin tx4: %v", err)
	}
	if _, err := tx4.Exec(`CREATE TABLE txdoc2_pkey (x INT) ENGINE = document`); err != nil {
		_ = tx4.Rollback()
		t.Fatalf("tx4 CREATE TABLE txdoc2_pkey: %v", err)
	}
	_, err4 := tx4.Exec(`CREATE TABLE txdoc2 (id INT PRIMARY KEY) ENGINE = document`)
	if err4 == nil {
		err4 = tx4.Commit()
	} else {
		_ = tx4.Rollback()
	}
	assertSQLState42P07(t, "same-tx txdoc2_pkey then txdoc2", err4)

	// Concurrent/live commit recheck: stage `conc_pkey` in txA before autocommit creates `conc (id PK)`.
	txA, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin txA: %v", err)
	}
	if _, err := txA.Exec(`CREATE TABLE conc_pkey (x INT) ENGINE = document`); err != nil {
		_ = txA.Rollback()
		t.Fatalf("txA CREATE TABLE conc_pkey: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE conc (id INT PRIMARY KEY) ENGINE = document`); err != nil {
		_ = txA.Rollback()
		t.Fatalf("autocommit CREATE TABLE conc: %v", err)
	}
	assertSQLState42P07(t, "txA commit conc_pkey against concurrent conc", txA.Commit())

	// Reverse live commit recheck: stage `conc2 (id PK)` in txB before autocommit creates `conc2_pkey`.
	txB, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin txB: %v", err)
	}
	if _, err := txB.Exec(`CREATE TABLE conc2 (id INT PRIMARY KEY) ENGINE = document`); err != nil {
		_ = txB.Rollback()
		t.Fatalf("txB CREATE TABLE conc2: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE conc2_pkey (x INT) ENGINE = document`); err != nil {
		_ = txB.Rollback()
		t.Fatalf("autocommit CREATE TABLE conc2_pkey: %v", err)
	}
	assertSQLState42P07(t, "txB commit conc2 against concurrent conc2_pkey", txB.Commit())

	// CREATE UNIQUE INDEX IF NOT EXISTS doc2_pkey ON doc2 (id) must be an idempotent no-op
	// in both autocommit and transactional execution (without creating a duplicate physical index).
	if _, err := db.Exec(`CREATE UNIQUE INDEX IF NOT EXISTS doc2_pkey ON doc2 (id)`); err != nil {
		t.Fatalf("autocommit CREATE UNIQUE INDEX IF NOT EXISTS doc2_pkey ON doc2: %v", err)
	}
	txINE, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin txINE: %v", err)
	}
	if _, err := txINE.Exec(`CREATE UNIQUE INDEX IF NOT EXISTS doc2_pkey ON doc2 (id)`); err != nil {
		_ = txINE.Rollback()
		t.Fatalf("tx CREATE UNIQUE INDEX IF NOT EXISTS doc2_pkey ON doc2: %v", err)
	}
	if err := txINE.Commit(); err != nil {
		t.Fatalf("txINE Commit: %v", err)
	}
	doc2Col, err := mgr.OpenCollection("doc2")
	if err != nil {
		t.Fatalf("OpenCollection(doc2): %v", err)
	}
	if len(doc2Col.Meta().Indexes) != 0 {
		t.Fatalf("doc2 should not have physical index created for IF NOT EXISTS doc2_pkey, got %+v", doc2Col.Meta().Indexes)
	}
	// IF NOT EXISTS on a DIFFERENT table still collides with doc2_pkey!
	_, err = db.Exec(`CREATE INDEX IF NOT EXISTS doc2_pkey ON other_tbl (x)`)
	assertSQLState42P07(t, "create index IF NOT EXISTS doc2_pkey on other_tbl", err)

	// Views share the schema-wide relation namespace with synthesized _pkey indexes (both orders + tx).
	if _, err := db.Exec(`CREATE VIEW vcol_pkey AS SELECT 1 AS n`); err != nil {
		t.Fatalf("CREATE VIEW vcol_pkey: %v", err)
	}
	_, err = db.Exec(`CREATE TABLE vcol (id INT PRIMARY KEY) ENGINE = document`)
	assertSQLState42P07(t, "create table vcol after view vcol_pkey", err)

	_, err = db.Exec(`CREATE VIEW doc2_pkey AS SELECT 1 AS n`)
	assertSQLState42P07(t, "create view doc2_pkey after table doc2", err)

	txV, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin txV: %v", err)
	}
	if _, err := txV.Exec(`CREATE VIEW txv_pkey AS SELECT 1 AS n`); err != nil {
		_ = txV.Rollback()
		t.Fatalf("txV CREATE VIEW txv_pkey: %v", err)
	}
	_, errV := txV.Exec(`CREATE TABLE txv (id INT PRIMARY KEY) ENGINE = document`)
	if errV == nil {
		errV = txV.Commit()
	} else {
		_ = txV.Rollback()
	}
	assertSQLState42P07(t, "same-tx view txv_pkey + table txv", errV)

	// Verify pg_catalog.pg_class has no duplicate relname entries for any *_pkey name.
	rows, err := db.Query(`SELECT relname, COUNT(*) FROM pg_catalog.pg_class WHERE relname LIKE '%_pkey' GROUP BY relname`)
	if err != nil {
		t.Fatalf("SELECT pg_class: %v", err)
	}
	defer rows.Close()
	for rows.Next() {
		var name string
		var cnt int64
		if err := rows.Scan(&name, &cnt); err != nil {
			t.Fatalf("Scan pg_class: %v", err)
		}
		if cnt != 1 {
			t.Fatalf("pg_class duplicate relname %q count = %d, want 1", name, cnt)
		}
	}
	_ = mgr
}

func TestAutoreview1910_UnquotedDocumentColumnSpellingEnforcesUnique(t *testing.T) {
	_, db, cleanup := openDocAlterTestDB(t, false)
	defer cleanup()

	// Case 1: Document table with NO DocumentConstraints (all nullable + Email TEXT UNIQUE).
	if _, err := db.Exec(`CREATE TABLE doc_uniq_unconstrained (Email TEXT UNIQUE, note TEXT) ENGINE = document`); err != nil {
		t.Fatalf("CREATE TABLE doc_uniq_unconstrained: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO doc_uniq_unconstrained (Email, note) VALUES ('a@example.com', 'first')`); err != nil {
		t.Fatalf("INSERT Email: %v", err)
	}
	// Unquoted lowercase `email` MUST resolve to declared `Email` and hit UNIQUE violation!
	if _, err := db.Exec(`INSERT INTO doc_uniq_unconstrained (email, note) VALUES ('a@example.com', 'dup')`); err == nil {
		t.Fatalf("expected UNIQUE violation for unquoted INSERT (email) against Email TEXT UNIQUE")
	}
	// Transactional unquoted INSERT (email) must also hit UNIQUE violation.
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	_, txErr := tx.Exec(`INSERT INTO doc_uniq_unconstrained (email, note) VALUES ('a@example.com', 'tx_dup')`)
	if txErr == nil {
		txErr = tx.Commit()
	} else {
		_ = tx.Rollback()
	}
	if txErr == nil {
		t.Fatalf("expected UNIQUE violation for transactional unquoted INSERT (email)")
	}
	// INSERT ... RETURNING with unquoted (email) must also hit UNIQUE violation.
	var retNote string
	if err := db.QueryRow(`INSERT INTO doc_uniq_unconstrained (email, note) VALUES ('a@example.com', 'ret_dup') RETURNING note`).Scan(&retNote); err == nil {
		t.Fatalf("expected UNIQUE violation for INSERT RETURNING (email)")
	}
	// Quoted `"email"` MUST preserve exact lowercase field name (distinct from `Email`) and succeed!
	if _, err := db.Exec(`INSERT INTO doc_uniq_unconstrained ("email", note) VALUES ('a@example.com', 'quoted_distinct')`); err != nil {
		t.Fatalf("quoted INSERT (\"email\") should preserve exact spelling: %v", err)
	}
	// Distinct row inserted via unquoted `email`, then UPDATE via unquoted `email` to collide.
	if _, err := db.Exec(`INSERT INTO doc_uniq_unconstrained (email, note) VALUES ('b@example.com', 'second')`); err != nil {
		t.Fatalf("INSERT second via unquoted email: %v", err)
	}
	if _, err := db.Exec(`UPDATE doc_uniq_unconstrained SET email = 'a@example.com' WHERE note = 'second'`); err == nil {
		t.Fatalf("expected UNIQUE violation for unquoted UPDATE SET email")
	}
	// Transactional UPDATE with unquoted `email` must also hit UNIQUE violation.
	txU, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin txU: %v", err)
	}
	_, uErr := txU.Exec(`UPDATE doc_uniq_unconstrained SET email = 'a@example.com' WHERE note = 'second'`)
	if uErr == nil {
		uErr = txU.Commit()
	} else {
		_ = txU.Rollback()
	}
	if uErr == nil {
		t.Fatalf("expected UNIQUE violation for transactional unquoted UPDATE SET email")
	}
	// ON CONFLICT (email) DO UPDATE SET note = ... must match `Email` UNIQUE index!
	if _, err := db.Exec(`INSERT INTO doc_uniq_unconstrained (email, note) VALUES ('a@example.com', 'updated') ON CONFLICT (email) DO UPDATE SET note = EXCLUDED.note`); err != nil {
		t.Fatalf("ON CONFLICT (email) DO UPDATE: %v", err)
	}
	var gotNote string
	if err := db.QueryRow(`SELECT note FROM doc_uniq_unconstrained WHERE "Email" = 'a@example.com'`).Scan(&gotNote); err != nil {
		t.Fatalf("SELECT updated note: %v", err)
	}
	if gotNote != "updated" {
		t.Fatalf("updated note = %q, want %q", gotNote, "updated")
	}

	// Case 2: Partial DocumentConstraints (`id` constrained, `Email TEXT UNIQUE` unconstrained).
	if _, err := db.Exec(`CREATE TABLE doc_uniq_partial (id INT PRIMARY KEY, Email TEXT UNIQUE, note TEXT) ENGINE = document WITH (document_constraints = (id))`); err != nil {
		t.Fatalf("CREATE TABLE doc_uniq_partial: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO doc_uniq_partial (id, Email, note) VALUES (1, 'x@example.com', 'first')`); err != nil {
		t.Fatalf("INSERT partial 1: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO doc_uniq_partial (id, email, note) VALUES (2, 'x@example.com', 'dup')`); err == nil {
		t.Fatalf("expected UNIQUE violation for unquoted INSERT (email) on partial document_constraints table")
	}
	if _, err := db.Exec(`INSERT INTO doc_uniq_partial (id, "email", note) VALUES (2, 'x@example.com', 'quoted_ok')`); err != nil {
		t.Fatalf("quoted INSERT (\"email\") on partial document_constraints table failed: %v", err)
	}
	if _, err := db.Exec(`UPDATE doc_uniq_partial SET email = 'x@example.com' WHERE id = 2`); err == nil {
		t.Fatalf("expected UNIQUE violation for unquoted UPDATE SET email on partial document_constraints table")
	}

	// Case 3: Quoted-only mixed-case declaration `"Email" TEXT UNIQUE` WITHOUT DocumentConstraints
	// MUST NOT fold unquoted `email` onto `"Email"` (unquoted `email` writes separate lowercase field).
	if _, err := db.Exec(`CREATE TABLE doc_uniq_quoted_only ("Email" TEXT UNIQUE, note TEXT) ENGINE = document`); err != nil {
		t.Fatalf("CREATE TABLE doc_uniq_quoted_only: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO doc_uniq_quoted_only ("Email", note) VALUES ('q@example.com', 'orig')`); err != nil {
		t.Fatalf("INSERT quoted Email: %v", err)
	}
	// Unquoted `email` must write separate lowercase `email` field, NOT trigger `"Email"` UNIQUE or overwrite `"Email"`.
	if _, err := db.Exec(`INSERT INTO doc_uniq_quoted_only (email, note) VALUES ('q@example.com', 'lower_ok')`); err != nil {
		t.Fatalf("unquoted INSERT (email) against quoted-only \"Email\" should NOT fold: %v", err)
	}
	if _, err := db.Exec(`UPDATE doc_uniq_quoted_only SET email = 'other@example.com' WHERE note = 'orig'`); err != nil {
		t.Fatalf("unquoted UPDATE SET email on quoted-only \"Email\" table: %v", err)
	}
	var gotQuotedEmail string
	if err := db.QueryRow(`SELECT "Email" FROM doc_uniq_quoted_only WHERE note = 'orig'`).Scan(&gotQuotedEmail); err != nil || gotQuotedEmail != "q@example.com" {
		t.Fatalf(`quoted "Email" after unquoted UPDATE SET email = (%q, %v), want ("q@example.com", nil)`, gotQuotedEmail, err)
	}
}

func TestAutoreview1910_CreateTableLikeRebuildsUniqueCodecs(t *testing.T) {
	mgr, db, cleanup := openDocAlterTestDB(t, false)
	defer cleanup()

	// Row source with BIGINT UNIQUE (row engine selects IndexValueInt64) -> Document destination.
	if _, err := db.Exec(`CREATE TABLE like_row_src (id BIGINT PRIMARY KEY, big BIGINT UNIQUE, tag TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE like_row_src: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE like_doc_dst (LIKE like_row_src INCLUDING INDEXES) ENGINE = document`); err != nil {
		t.Fatalf("CREATE TABLE like_doc_dst: %v", err)
	}
	dstCol, err := mgr.OpenCollection("like_doc_dst")
	if err != nil {
		t.Fatalf("OpenCollection(like_doc_dst): %v", err)
	}
	dstMeta := dstCol.Meta()
	if len(dstMeta.Indexes) != 1 {
		t.Fatalf("like_doc_dst index count = %d, want 1", len(dstMeta.Indexes))
	}
	idx := dstMeta.Indexes[0]
	if !idx.Unique || !idx.Constraint || !idx.Sparse {
		t.Fatalf("like_doc_dst index flags = (unique=%v, constraint=%v, sparse=%v), want all true", idx.Unique, idx.Constraint, idx.Sparse)
	}
	if idx.ValueType != collections.IndexValueBSONOrderedV2 {
		t.Fatalf("like_doc_dst copied BIGINT UNIQUE ValueType = %q, want %q", idx.ValueType, collections.IndexValueBSONOrderedV2)
	}
	// Verify uniqueness works for large BIGINT values and NULLS DISTINCT allows multiple NULLs.
	if _, err := db.Exec(`INSERT INTO like_doc_dst (id, big, tag) VALUES (1, 9007199254740993, 'a')`); err != nil {
		t.Fatalf("INSERT big 1: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO like_doc_dst (id, big, tag) VALUES (2, 9007199254740993, 'dup')`); err == nil {
		t.Fatalf("expected UNIQUE violation on like_doc_dst for duplicate BIGINT")
	}
	if _, err := db.Exec(`INSERT INTO like_doc_dst (id, big, tag) VALUES (3, NULL, 'n1'), (4, NULL, 'n2')`); err != nil {
		t.Fatalf("INSERT multiple NULLs on like_doc_dst (NULLS DISTINCT): %v", err)
	}

	// Document source with BIGINT UNIQUE (IndexValueBSONOrderedV2) -> Row destination (IndexValueInt64).
	if _, err := db.Exec(`CREATE TABLE like_doc_src (id BIGINT PRIMARY KEY, big BIGINT UNIQUE) ENGINE = document`); err != nil {
		t.Fatalf("CREATE TABLE like_doc_src: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE like_row_dst (LIKE like_doc_src INCLUDING INDEXES) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE like_row_dst: %v", err)
	}
	rowDstCol, err := mgr.OpenCollection("like_row_dst")
	if err != nil {
		t.Fatalf("OpenCollection(like_row_dst): %v", err)
	}
	rowDstMeta := rowDstCol.Meta()
	if len(rowDstMeta.Indexes) != 1 {
		t.Fatalf("like_row_dst index count = %d, want 1", len(rowDstMeta.Indexes))
	}
	if rowDstMeta.Indexes[0].ValueType != collections.IndexValueInt64 {
		t.Fatalf("like_row_dst copied BIGINT UNIQUE ValueType = %q, want %q", rowDstMeta.Indexes[0].ValueType, collections.IndexValueInt64)
	}
	if _, err := db.Exec(`INSERT INTO like_row_dst (id, big) VALUES (1, 42)`); err != nil {
		t.Fatalf("INSERT like_row_dst 1: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO like_row_dst (id, big) VALUES (2, 42)`); err == nil {
		t.Fatalf("expected UNIQUE violation on like_row_dst")
	}

	// Row source with EXPLICIT value_type = 'bson-ordered-v2' on ascending BIGINT -> Row destination
	// MUST preserve the explicit codec instead of downgrading to int64.
	if _, err := db.Exec(`CREATE TABLE like_explicit_src (id BIGINT PRIMARY KEY, big BIGINT)`); err != nil {
		t.Fatalf("CREATE TABLE like_explicit_src: %v", err)
	}
	if _, err := db.Exec(`CREATE UNIQUE INDEX idx_explicit_bv2 ON like_explicit_src (big) WITH (value_type = 'bson-ordered-v2')`); err != nil {
		t.Fatalf("CREATE UNIQUE INDEX explicit bson-ordered-v2: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE like_explicit_dst (LIKE like_explicit_src INCLUDING INDEXES) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE like_explicit_dst: %v", err)
	}
	expDstCol, err := mgr.OpenCollection("like_explicit_dst")
	if err != nil {
		t.Fatalf("OpenCollection(like_explicit_dst): %v", err)
	}
	if len(expDstCol.Meta().Indexes) != 1 || expDstCol.Meta().Indexes[0].ValueType != collections.IndexValueBSONOrderedV2 {
		t.Fatalf("like_explicit_dst indexes = %+v, want single IndexValueBSONOrderedV2", expDstCol.Meta().Indexes)
	}
}

func TestAutoreview1910_OnConflictTargetQuoting(t *testing.T) {
	_, db, cleanup := openDocAlterTestDB(t, false)
	defer cleanup()

	for _, tc := range []struct {
		name   string
		engine string
	}{
		{name: "document", engine: "ENGINE = document"},
		{name: "row", engine: "ENGINE = row"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tbl := "oc_quote_" + tc.name
			if _, err := db.Exec(`CREATE TABLE ` + tbl + ` (a TEXT UNIQUE, "A" TEXT) ` + tc.engine); err != nil {
				t.Fatalf("CREATE TABLE %s: %v", tbl, err)
			}
			// Quoted `"A"` does NOT have a unique index (only lowercase `a` does) -> MUST reject!
			_, err := db.Exec(`INSERT INTO ` + tbl + ` (a, "A") VALUES ('v1', 'u1') ON CONFLICT ("A") DO NOTHING`)
			if err == nil || !errors.Is(err, tdbsql.ErrInvalidOnConflictTarget) {
				t.Fatalf(`ON CONFLICT ("A") err = %v, want ErrInvalidOnConflictTarget`, err)
			}
			// Unquoted `a` (and `A` folding to `a`) MUST succeed.
			if _, err := db.Exec(`INSERT INTO ` + tbl + ` (a, "A") VALUES ('v1', 'u1') ON CONFLICT (a) DO NOTHING`); err != nil {
				t.Fatalf("ON CONFLICT (a) first insert: %v", err)
			}
			if _, err := db.Exec(`INSERT INTO ` + tbl + ` (a, "A") VALUES ('v1', 'u2') ON CONFLICT (A) DO NOTHING`); err != nil {
				t.Fatalf("ON CONFLICT (A) conflict do nothing: %v", err)
			}
		})
	}

	// Nested document unique index path with mixed-case leaf (`payload.UserID`) must still
	// match unquoted `ON CONFLICT (payload.userid)` while rejecting quoted mismatched case.
	if _, err := db.Exec(`CREATE TABLE oc_nested_doc (note TEXT) ENGINE = document`); err != nil {
		t.Fatalf("CREATE TABLE oc_nested_doc: %v", err)
	}
	if _, err := db.Exec(`CREATE UNIQUE INDEX idx_nested_uid ON oc_nested_doc (payload.UserID)`); err != nil {
		t.Fatalf("CREATE UNIQUE INDEX payload.UserID: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO oc_nested_doc (doc) VALUES ('{"payload":{"UserID":"u1"},"note":"first"}')`); err != nil {
		t.Fatalf("INSERT nested 1: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO oc_nested_doc (doc) VALUES ('{"payload":{"UserID":"u1"},"note":"dup"}') ON CONFLICT (payload.userid) DO NOTHING`); err != nil {
		t.Fatalf("ON CONFLICT (payload.userid) on nested payload.UserID unique index failed: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO oc_nested_doc (doc) VALUES ('{"payload":{"UserID":"u1"},"note":"dup"}') ON CONFLICT ("payload"."userid") DO NOTHING`); err == nil || !errors.Is(err, tdbsql.ErrInvalidOnConflictTarget) {
		t.Fatalf(`ON CONFLICT ("payload"."userid") err = %v, want ErrInvalidOnConflictTarget`, err)
	}
}

func TestAutoreview1910_AutocommitDocAddColumnRLSBypassAndBSONDomainBackfill(t *testing.T) {
	mgr, db, cleanup := openDocAlterTestDB(t, false)
	defer cleanup()

	// 1. Autocommit document ADD COLUMN with RLS AllowBypass on template-v1 table.
	if _, err := db.Exec(`CREATE TABLE doc_rls_tpl (id INT PRIMARY KEY, tenant_id TEXT NOT NULL, v TEXT) ENGINE = document WITH (document_format = 'template_v1')`); err != nil {
		t.Fatalf("CREATE TABLE doc_rls_tpl: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO doc_rls_tpl (id, tenant_id, v) VALUES (1, 't1', 'hello')`); err != nil {
		t.Fatalf("INSERT doc_rls_tpl: %v", err)
	}
	mgr.SetCollectionRLSPolicy("doc_rls_tpl", collections.RLSPolicy{
		Enabled:     true,
		TenantField: "tenant_id",
	})
	bypassCtx := collections.WithPrincipal(context.Background(), collections.Principal{AllowBypass: true})
	tenantCtx := collections.WithPrincipal(context.Background(), collections.Principal{TenantID: "t1"})
	// Without AllowBypass, ALTER TABLE ADD COLUMN must fail closed.
	if _, err := db.ExecContext(tenantCtx, `ALTER TABLE doc_rls_tpl ADD COLUMN extra TEXT`); err == nil || !errors.Is(err, collections.ErrRLSDenied) {
		t.Fatalf("ALTER without AllowBypass err = %v, want ErrRLSDenied", err)
	}
	// With AllowBypass, autocommit document ADD COLUMN must succeed on populated template-v1 table!
	if _, err := db.ExecContext(bypassCtx, `ALTER TABLE doc_rls_tpl ADD COLUMN extra TEXT`); err != nil {
		t.Fatalf("ALTER with AllowBypass err = %v", err)
	}
	var gotV string
	if err := db.QueryRowContext(tenantCtx, `SELECT v FROM doc_rls_tpl WHERE id = 1`).Scan(&gotV); err != nil || gotV != "hello" {
		t.Fatalf("SELECT after ALTER = (%q, %v), want (hello, nil)", gotV, err)
	}

	// 2. Autocommit document ADD COLUMN domain default backfill on populated BSON table preserving native BSON types.
	if _, err := db.Exec(`CREATE DOMAIN non_empty_tag AS TEXT DEFAULT 'def_tag' NOT NULL`); err != nil {
		t.Fatalf("CREATE DOMAIN non_empty_tag: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE doc_bson_dom (id INT PRIMARY KEY) ENGINE = document WITH (document_format = 'bson')`); err != nil {
		t.Fatalf("CREATE TABLE doc_bson_dom: %v", err)
	}
	oid := bson.NewObjectID()
	col, err := mgr.OpenCollection("doc_bson_dom")
	if err != nil {
		t.Fatalf("OpenCollection(doc_bson_dom): %v", err)
	}
	rawDoc, err := bson.Marshal(bson.D{
		{Key: "id", Value: int64(1)},
		{Key: "native_oid", Value: oid},
		{Key: "native_i32", Value: int32(7)},
	})
	if err != nil {
		t.Fatalf("bson.Marshal: %v", err)
	}
	if _, err := col.Insert([]byte("1"), rawDoc); err != nil {
		t.Fatalf("col.Insert BSON: %v", err)
	}
	if _, err := db.Exec(`ALTER TABLE doc_bson_dom ADD COLUMN tag non_empty_tag`); err != nil {
		t.Fatalf("ALTER TABLE doc_bson_dom ADD COLUMN tag non_empty_tag: %v", err)
	}
	colAfter, err := mgr.OpenCollection("doc_bson_dom")
	if err != nil {
		t.Fatalf("OpenCollection after alter: %v", err)
	}
	stored, err := colAfter.Get([]byte("1"))
	if err != nil {
		t.Fatalf("Get(1) after alter: %v", err)
	}
	rawAfter := bson.Raw(stored)
	if gotTag, ok := rawAfter.Lookup("tag").StringValueOK(); !ok || gotTag != "def_tag" {
		t.Fatalf("backfilled BSON tag = (%q, %v), want (def_tag, true)", gotTag, ok)
	}
	if gotOID, ok := rawAfter.Lookup("native_oid").ObjectIDOK(); !ok || gotOID != oid {
		t.Fatalf("native_oid lost BSON ObjectID type: (%v, %v), want %v", gotOID, ok, oid)
	}
	if gotI32, ok := rawAfter.Lookup("native_i32").Int32OK(); !ok || gotI32 != 7 {
		t.Fatalf("native_i32 lost BSON Int32 type: (%v, %v), want 7", gotI32, ok)
	}
	_ = strings.TrimSpace
}
