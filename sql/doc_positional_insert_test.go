package sql_test

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"errors"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"treedb.dev/collections"
	"treedb.dev/query"
	tdbsql "treedb.dev/sql"
)

func TestSQLDocumentEngineDeclaredColumnsPositionalInsertAlterAndReopen(t *testing.T) {
	formats := []struct {
		name    string
		withOpt string
	}{
		{name: "default_template_v1", withOpt: ""},
		{name: "json", withOpt: " WITH (document_format = 'json')"},
		{name: "bson", withOpt: " WITH (document_format = 'bson')"},
	}

	for _, tc := range formats {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			mgr, cleanup := openNonWALBackendTestManager(t, dir)
			db := tdbsql.OpenDB(mgr)

			createSQL := `CREATE TABLE items (a INT, b TEXT) ENGINE = document` + tc.withOpt
			if _, err := db.Exec(createSQL); err != nil {
				_ = db.Close()
				cleanup()
				t.Fatalf("CREATE TABLE items: %v", err)
			}

			col, err := mgr.OpenCollection("items")
			if err != nil {
				_ = db.Close()
				cleanup()
				t.Fatalf("OpenCollection(items): %v", err)
			}
			if got := collections.InferCollectionEngine(col.Meta()); got != collections.EngineDocument {
				_ = db.Close()
				cleanup()
				t.Fatalf("engine = %q, want %q", got, collections.EngineDocument)
			}
			if got := tdbsql.DeclaredSchemaColumns(col.Meta()); len(got) != 2 || got[0] != "a" || got[1] != "b" {
				_ = db.Close()
				cleanup()
				t.Fatalf("DeclaredSchemaColumns = %v, want [a b]", got)
			}

			// Multi-row positional INSERT.
			if _, err := db.Exec(`INSERT INTO items VALUES (1, 'hi'), (2, 'bye')`); err != nil {
				_ = db.Close()
				cleanup()
				t.Fatalf("positional INSERT: %v", err)
			}
			// Partial positional INSERT leaves trailing declared columns NULL.
			if _, err := db.Exec(`INSERT INTO items VALUES (4)`); err != nil {
				_ = db.Close()
				cleanup()
				t.Fatalf("partial positional INSERT: %v", err)
			}
			// Too many expressions must fail closed.
			if _, err := db.Exec(`INSERT INTO items VALUES (9, 'too', 'many')`); err == nil || !strings.Contains(err.Error(), "more expressions") {
				_ = db.Close()
				cleanup()
				t.Fatalf("expected more expressions error, got %v", err)
			}

			// ALTER TABLE ADD COLUMN persists updated DeclaredColumns and preserves existing rows.
			if _, err := db.Exec(`ALTER TABLE items ADD COLUMN c BOOL`); err != nil {
				_ = db.Close()
				cleanup()
				t.Fatalf("ALTER TABLE items ADD COLUMN c: %v", err)
			}
			if _, err := db.Exec(`ALTER TABLE items ADD COLUMN c BOOL`); err == nil || !strings.Contains(err.Error(), "duplicate column") {
				_ = db.Close()
				cleanup()
				t.Fatalf("expected duplicate column error on second ALTER, got %v", err)
			}
			if _, err := db.Exec(`INSERT INTO items VALUES (3, 'x', true)`); err != nil {
				_ = db.Close()
				cleanup()
				t.Fatalf("positional INSERT after ALTER: %v", err)
			}

			// Close and reopen to verify DeclaredColumns and rows persist durably.
			if err := db.Close(); err != nil {
				cleanup()
				t.Fatalf("db.Close: %v", err)
			}
			cleanup()

			mgr2, cleanup2 := openNonWALBackendTestManager(t, dir)
			defer cleanup2()
			db2 := tdbsql.OpenDB(mgr2)
			defer func() { _ = db2.Close() }()

			col2, err := mgr2.OpenCollection("items")
			if err != nil {
				t.Fatalf("OpenCollection after reopen: %v", err)
			}
			if got := tdbsql.DeclaredSchemaColumns(col2.Meta()); len(got) != 3 || got[0] != "a" || got[1] != "b" || got[2] != "c" {
				t.Fatalf("DeclaredSchemaColumns after reopen = %v, want [a b c]", got)
			}

			if _, err := db2.Exec(`INSERT INTO items VALUES (5, 'reopen', false)`); err != nil {
				t.Fatalf("positional INSERT after reopen: %v", err)
			}

			rows, err := db2.Query(`SELECT _id, a, b, c FROM items ORDER BY a`)
			if err != nil {
				t.Fatalf("SELECT items: %v", err)
			}
			defer func() { _ = rows.Close() }()

			type row struct {
				a int64
				b stdsql.NullString
				c stdsql.NullBool
			}
			var got []row
			seenIDs := make(map[string]struct{})
			for rows.Next() {
				var id string
				var r row
				if err := rows.Scan(&id, &r.a, &r.b, &r.c); err != nil {
					t.Fatalf("Scan: %v", err)
				}
				if id == "" {
					t.Fatalf("expected non-empty auto-generated _id")
				}
				if _, dup := seenIDs[id]; dup {
					t.Fatalf("duplicate auto-generated _id %q", id)
				}
				seenIDs[id] = struct{}{}
				got = append(got, r)
			}
			if err := rows.Err(); err != nil {
				t.Fatalf("rows.Err: %v", err)
			}
			want := []row{
				{a: 1, b: stdsql.NullString{String: "hi", Valid: true}},
				{a: 2, b: stdsql.NullString{String: "bye", Valid: true}},
				{a: 3, b: stdsql.NullString{String: "x", Valid: true}, c: stdsql.NullBool{Bool: true, Valid: true}},
				{a: 4},
				{a: 5, b: stdsql.NullString{String: "reopen", Valid: true}, c: stdsql.NullBool{Bool: false, Valid: true}},
			}
			if len(got) != len(want) {
				t.Fatalf("got %d rows (%+v), want %d", len(got), got, len(want))
			}
			for i := range want {
				if got[i] != want[i] {
					t.Fatalf("row[%d] = %+v, want %+v", i, got[i], want[i])
				}
			}
		})
	}
}

func TestSQLSchemalessDocumentTableAlterAddColumnEnablesPositionalInsert(t *testing.T) {
	dir := t.TempDir()
	mgr, cleanup := openNonWALBackendTestManager(t, dir)
	db := tdbsql.OpenDB(mgr)

	if _, err := db.Exec(`CREATE TABLE s ENGINE = document`); err != nil {
		_ = db.Close()
		cleanup()
		t.Fatalf("CREATE TABLE s: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO s VALUES (1)`); err == nil || !strings.Contains(err.Error(), "declared schema columns") {
		_ = db.Close()
		cleanup()
		t.Fatalf("expected declared schema columns error before ALTER, got %v", err)
	}
	if _, err := db.Exec(`INSERT INTO s (a) VALUES (10)`); err != nil {
		_ = db.Close()
		cleanup()
		t.Fatalf("explicit INSERT into s: %v", err)
	}
	if _, err := db.Exec(`ALTER TABLE s ADD COLUMN a INT`); err != nil {
		_ = db.Close()
		cleanup()
		t.Fatalf("ALTER TABLE s ADD COLUMN a: %v", err)
	}
	if _, err := db.Exec(`ALTER TABLE s ADD COLUMN b TEXT`); err != nil {
		_ = db.Close()
		cleanup()
		t.Fatalf("ALTER TABLE s ADD COLUMN b: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO s VALUES (20, 'second')`); err != nil {
		_ = db.Close()
		cleanup()
		t.Fatalf("positional INSERT after ALTER on schemaless document table: %v", err)
	}

	if err := db.Close(); err != nil {
		cleanup()
		t.Fatalf("db.Close: %v", err)
	}
	cleanup()

	mgr2, cleanup2 := openNonWALBackendTestManager(t, dir)
	defer cleanup2()
	db2 := tdbsql.OpenDB(mgr2)
	defer func() { _ = db2.Close() }()

	rows, err := db2.Query(`SELECT a, b FROM s ORDER BY a`)
	if err != nil {
		t.Fatalf("SELECT s after reopen: %v", err)
	}
	defer func() { _ = rows.Close() }()

	type row struct {
		a int64
		b stdsql.NullString
	}
	var got []row
	for rows.Next() {
		var r row
		if err := rows.Scan(&r.a, &r.b); err != nil {
			t.Fatalf("Scan: %v", err)
		}
		got = append(got, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err: %v", err)
	}
	want := []row{
		{a: 10},
		{a: 20, b: stdsql.NullString{String: "second", Valid: true}},
	}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

func TestSQLDocumentTableWithDeclaredDocColumnName(t *testing.T) {
	mgr, cleanup := openNonWALBackendTestManager(t, t.TempDir())
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE notes (doc TEXT, n INT) ENGINE = document`); err != nil {
		t.Fatalf("CREATE TABLE notes: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO notes VALUES ('plain text', 7)`); err != nil {
		t.Fatalf("positional INSERT into notes with declared doc column: %v", err)
	}
	var doc string
	var n int64
	if err := db.QueryRow(`SELECT doc, n FROM notes`).Scan(&doc, &n); err != nil {
		t.Fatalf("SELECT notes: %v", err)
	}
	if doc != "plain text" || n != 7 {
		t.Fatalf("got (%q, %d), want (%q, %d)", doc, n, "plain text", 7)
	}
}

func TestSQLDocumentTableRejectsPrimaryKey(t *testing.T) {
	formats := []struct {
		name    string
		withOpt string
	}{
		{name: "template_v1", withOpt: ""},
		{name: "json", withOpt: " WITH (document_format = 'json')"},
		{name: "bson", withOpt: " WITH (document_format = 'bson')"},
	}
	for _, tc := range formats {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			mgr, cleanup := openNonWALBackendTestManager(t, dir)
			db := tdbsql.OpenDB(mgr)

			if _, err := db.Exec(`CREATE TABLE doc_pk (id INT PRIMARY KEY, name TEXT) ENGINE = document` + tc.withOpt); err != nil {
				_ = db.Close()
				cleanup()
				t.Fatalf("CREATE TABLE doc_pk: %v", err)
			}
			// Invalid combinations must still fail closed.
			invalidDDLs := []string{
				`CREATE TABLE bad_multi_pk (a INT PRIMARY KEY, b INT PRIMARY KEY) ENGINE = document` + tc.withOpt,
				`CREATE TABLE bad_id_pk (_id TEXT, a INT PRIMARY KEY) ENGINE = document` + tc.withOpt,
				`CREATE TABLE bad_json_pk (j JSONB PRIMARY KEY) ENGINE = document` + tc.withOpt,
				`CREATE TABLE bad_vec_pk (v VECTOR(4) PRIMARY KEY) ENGINE = document` + tc.withOpt,
				`CREATE TABLE bad_uuid_pk (u UUID PRIMARY KEY) ENGINE = document` + tc.withOpt,
				`CREATE TABLE bad_gen (a INT, b INT GENERATED ALWAYS AS (a + 1) STORED) ENGINE = document` + tc.withOpt,
				`CREATE TABLE bad_cols (a INT) ENGINE = document WITH (columns = (a))`,
				`CREATE TABLE bad_ord (a INT PRIMARY KEY, b INT) ENGINE = document ORDER BY (a)` + tc.withOpt,
			}
			for _, ddl := range invalidDDLs {
				if _, err := db.Exec(ddl); err == nil {
					_ = db.Close()
					cleanup()
					t.Fatalf("expected error for %q, got nil", ddl)
				}
			}
			// ALTER TABLE ADD COLUMN ... PRIMARY KEY must fail closed.
			if _, err := db.Exec(`ALTER TABLE doc_pk ADD COLUMN alt_pk INT PRIMARY KEY`); err == nil || !strings.Contains(err.Error(), "PRIMARY KEY") {
				_ = db.Close()
				cleanup()
				t.Fatalf("expected PRIMARY KEY rejection on ALTER TABLE ENGINE = document, got %v", err)
			}
			// Array columns cannot be represented faithfully in DocumentConstraints yet and must fail closed with 0A000.
			if _, err := db.Exec(`CREATE TABLE bad_arr_doc (id INT PRIMARY KEY, tags INT[]) ENGINE = document` + tc.withOpt); err == nil {
				_ = db.Close()
				cleanup()
				t.Fatalf("expected 0A000 error for array column on constrained ENGINE = document CREATE TABLE")
			} else {
				var se *tdbsql.SQLStateError
				if !errors.As(err, &se) || se.Code != "0A000" {
					_ = db.Close()
					cleanup()
					t.Fatalf("expected SQLSTATE 0A000 for array column on CREATE TABLE, got %v", err)
				}
			}
			if _, err := db.Exec(`ALTER TABLE doc_pk ADD COLUMN tags INT[]`); err == nil {
				_ = db.Close()
				cleanup()
				t.Fatalf("expected 0A000 error for array column on constrained ENGINE = document ALTER TABLE")
			} else {
				var se *tdbsql.SQLStateError
				if !errors.As(err, &se) || se.Code != "0A000" {
					_ = db.Close()
					cleanup()
					t.Fatalf("expected SQLSTATE 0A000 for array column on ALTER TABLE, got %v", err)
				}
			}
			if tc.name != "template_v1" {
				txArr, err := db.Begin()
				if err != nil {
					_ = db.Close()
					cleanup()
					t.Fatalf("Begin txArr: %v", err)
				}
				if _, err := txArr.Exec(`ALTER TABLE doc_pk ADD COLUMN tags INT[]`); err == nil {
					_ = txArr.Rollback()
					_ = db.Close()
					cleanup()
					t.Fatalf("expected 0A000 error for array column on constrained ENGINE = document tx ALTER TABLE")
				} else {
					var se *tdbsql.SQLStateError
					_ = txArr.Rollback()
					if !errors.As(err, &se) || se.Code != "0A000" {
						_ = db.Close()
						cleanup()
						t.Fatalf("expected SQLSTATE 0A000 for array column on tx ALTER TABLE, got %v", err)
					}
				}
			}

			if err := db.Close(); err != nil {
				cleanup()
				t.Fatalf("db.Close: %v", err)
			}
			cleanup()

			mgr2, cleanup2 := openNonWALBackendTestManager(t, dir)
			defer cleanup2()
			col, err := mgr2.OpenCollection("doc_pk")
			if err != nil {
				t.Fatalf("OpenCollection after reopen: %v", err)
			}
			dc := col.Meta().Options.DocumentConstraints
			if dc == nil {
				t.Fatalf("expected persisted DocumentConstraints after reopen")
			}
			if !dc.OrderedPrimaryKeyIDs {
				t.Fatalf("expected OrderedPrimaryKeyIDs=true after reopen")
			}
			if len(dc.Columns) != 2 {
				t.Fatalf("got %d columns, want 2: %+v", len(dc.Columns), dc.Columns)
			}
			if dc.Columns[0].Name != "id" || !dc.Columns[0].PrimaryKey || !dc.Columns[0].NotNull || dc.Columns[0].Type != collections.RowColInt64 {
				t.Fatalf("unexpected pk column constraint: %+v", dc.Columns[0])
			}
			if dc.Columns[1].Name != "name" || dc.Columns[1].PrimaryKey || dc.Columns[1].NotNull || dc.Columns[1].Type != collections.RowColString {
				t.Fatalf("unexpected name column constraint: %+v", dc.Columns[1])
			}
		})
	}
}

func TestSQLDocumentTableAlterPreservesNativeBSONTypes(t *testing.T) {
	mgr, cleanup := openNonWALBackendTestManager(t, t.TempDir())
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE bson_native (title TEXT) ENGINE = document WITH (document_format = 'bson')`); err != nil {
		t.Fatalf("CREATE TABLE bson_native: %v", err)
	}
	col, err := mgr.OpenCollection("bson_native")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	oid := bson.NewObjectID()
	ts := bson.DateTime(1735689600000)
	bin := bson.Binary{Subtype: 0x00, Data: []byte{0xde, 0xad, 0xbe, 0xef}}
	rawBSON, err := bson.Marshal(bson.D{
		{Key: "_id", Value: "b1"},
		{Key: "title", Value: "native"},
		{Key: "oid", Value: oid},
		{Key: "ts", Value: ts},
		{Key: "bin", Value: bin},
	})
	if err != nil {
		t.Fatalf("bson.Marshal: %v", err)
	}
	if _, err := col.Insert([]byte("b1"), rawBSON); err != nil {
		t.Fatalf("col.Insert: %v", err)
	}

	if _, err := db.Exec(`ALTER TABLE bson_native ADD COLUMN extra INT`); err != nil {
		t.Fatalf("ALTER TABLE bson_native ADD COLUMN extra: %v", err)
	}

	colAfter, err := mgr.OpenCollection("bson_native")
	if err != nil {
		t.Fatalf("OpenCollection after ALTER: %v", err)
	}
	gotRaw, err := colAfter.Get([]byte("b1"))
	if err != nil {
		t.Fatalf("colAfter.Get: %v", err)
	}
	if !bytes.Equal(gotRaw, rawBSON) {
		t.Fatalf("native BSON bytes altered across ALTER TABLE:\ngot:  %x\nwant: %x", gotRaw, rawBSON)
	}

	// Verify positional INSERT also works after ALTER.
	if _, err := db.Exec(`INSERT INTO bson_native VALUES ('second', 42)`); err != nil {
		t.Fatalf("positional INSERT after ALTER: %v", err)
	}
	var cnt int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM bson_native`).Scan(&cnt); err != nil || cnt != 2 {
		t.Fatalf("COUNT(*) got %d err=%v, want 2", cnt, err)
	}
}

func TestSQLDocumentTableAlterWithRLSEnabledNonEmpty(t *testing.T) {
	for _, tc := range []struct {
		name    string
		withOpt string
		docFmt  collections.DocumentFormat
	}{
		{name: "template_v1", withOpt: "", docFmt: collections.DocumentFormatTemplateV1},
		{name: "bson", withOpt: " WITH (document_format = 'bson')", docFmt: collections.DocumentFormatBSON},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mgr, cleanup := openNonWALBackendTestManager(t, t.TempDir())
			defer cleanup()
			db := tdbsql.OpenDB(mgr)
			defer func() { _ = db.Close() }()

			if _, err := db.Exec(`CREATE TABLE rls_doc (tenant TEXT, val INT) ENGINE = document` + tc.withOpt); err != nil {
				t.Fatalf("CREATE TABLE rls_doc: %v", err)
			}
			if _, err := db.Exec(`INSERT INTO rls_doc VALUES ('t1', 10), ('t2', 20)`); err != nil {
				t.Fatalf("INSERT rls_doc: %v", err)
			}

			col, err := mgr.OpenCollection("rls_doc")
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}
			policy := collections.RLSPolicy{
				Enabled: true,
				ReadPredicate: func(_ context.Context, p collections.Principal, _ []byte) (bool, error) {
					return p.AllowBypass, nil
				},
			}
			col.SetRLSPolicy(policy)

			// Without AllowBypass principal, ALTER TABLE must fail closed (autocommit and tx).
			if _, err := db.Exec(`ALTER TABLE rls_doc ADD COLUMN note TEXT`); err == nil {
				t.Fatalf("expected RLS error without AllowBypass principal")
			}
			if tc.docFmt != collections.DocumentFormatTemplateV1 {
				txNoBypass, err := db.Begin()
				if err != nil {
					t.Fatalf("Begin txNoBypass: %v", err)
				}
				if _, err := txNoBypass.Exec(`ALTER TABLE rls_doc ADD COLUMN note TEXT`); !errors.Is(err, collections.ErrRLSMissingPrincipal) {
					_ = txNoBypass.Rollback()
					t.Fatalf("expected ErrRLSMissingPrincipal on tx ALTER TABLE without principal, got %v", err)
				}
				_ = txNoBypass.Rollback()

				nonBypassCtx := collections.WithPrincipal(context.Background(), collections.Principal{TenantID: "t1"})
				txNonBypass, err := db.BeginTx(nonBypassCtx, nil)
				if err != nil {
					t.Fatalf("BeginTx txNonBypass: %v", err)
				}
				if _, err := txNonBypass.ExecContext(nonBypassCtx, `ALTER TABLE rls_doc ADD COLUMN note TEXT`); !errors.Is(err, collections.ErrRLSDenied) {
					_ = txNonBypass.Rollback()
					t.Fatalf("expected ErrRLSDenied on tx ALTER TABLE with non-bypass principal, got %v", err)
				}
				_ = txNonBypass.Rollback()
			}

			// With AllowBypass principal, autocommit ALTER TABLE succeeds on non-empty table and preserves rows + RLS policy.
			bypassCtx := collections.WithPrincipal(context.Background(), collections.Principal{AllowBypass: true})
			if _, err := db.ExecContext(bypassCtx, `ALTER TABLE rls_doc ADD COLUMN note TEXT`); err != nil {
				t.Fatalf("ALTER TABLE rls_doc with AllowBypass: %v", err)
			}
			if tc.docFmt != collections.DocumentFormatTemplateV1 {
				colBypass, oErr := mgr.OpenCollection("rls_doc")
				if oErr != nil {
					t.Fatalf("OpenCollection rls_doc: %v", oErr)
				}
				colBypass.SetRLSPolicy(policy)
				// Explicit SQL transaction with AllowBypass principal authorizes
				// DDL on the RLS-enabled table, while an ordinary direct
				// collections.Transaction without DDL bypass authorization still
				// rejects with ErrRLSMissingPrincipal.
				rawTx, rErr := mgr.BeginTransaction()
				if rErr != nil {
					t.Fatalf("BeginTransaction rawTx: %v", rErr)
				}
				if _, gErr := rawTx.Get("rls_doc", []byte("r1")); !errors.Is(gErr, collections.ErrRLSMissingPrincipal) {
					_ = rawTx.Abort()
					t.Fatalf("expected ErrRLSMissingPrincipal from ordinary Transaction on RLS-enabled table, got %v", gErr)
				}
				_ = rawTx.Abort()

				txBypass, err := db.BeginTx(bypassCtx, nil)
				if err != nil {
					t.Fatalf("BeginTx txBypass: %v", err)
				}
				if _, err := txBypass.ExecContext(bypassCtx, `ALTER TABLE rls_doc ADD COLUMN tx_note TEXT`); err != nil {
					_ = txBypass.Rollback()
					t.Fatalf("expected tx ALTER TABLE with AllowBypass to succeed, got %v", err)
				}
				if err := txBypass.Rollback(); err != nil {
					t.Fatalf("Rollback txBypass: %v", err)
				}
			}

			colAfter, err := mgr.OpenCollection("rls_doc")
			if err != nil {
				t.Fatalf("OpenCollection after ALTER: %v", err)
			}
			if !colAfter.RLSEnabled() {
				t.Fatalf("expected RLS policy to remain enabled after ALTER TABLE")
			}
			if got := tdbsql.DeclaredSchemaColumns(colAfter.Meta()); len(got) != 3 || got[0] != "tenant" || got[1] != "val" || got[2] != "note" {
				t.Fatalf("DeclaredSchemaColumns = %v, want [tenant val note]", got)
			}

			var cnt int64
			if err := db.QueryRowContext(bypassCtx, `SELECT COUNT(*) FROM rls_doc`).Scan(&cnt); err != nil || cnt != 2 {
				t.Fatalf("COUNT(*) with AllowBypass got %d err=%v, want 2", cnt, err)
			}
		})
	}
}

func TestSQLDocumentTableRejectsNotNullConstraint(t *testing.T) {
	formats := []struct {
		name    string
		withOpt string
		docFmt  collections.DocumentFormat
	}{
		{name: "template_v1", withOpt: "", docFmt: collections.DocumentFormatTemplateV1},
		{name: "json", withOpt: " WITH (document_format = 'json')", docFmt: collections.DocumentFormatJSON},
		{name: "bson", withOpt: " WITH (document_format = 'bson')", docFmt: collections.DocumentFormatBSON},
	}
	for _, tc := range formats {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			mgr, cleanup := openNonWALBackendTestManager(t, dir)
			db := tdbsql.OpenDB(mgr)

			if _, err := db.Exec(`CREATE TABLE doc_nn (a INT NOT NULL, b TEXT) ENGINE = document` + tc.withOpt); err != nil {
				_ = db.Close()
				cleanup()
				t.Fatalf("CREATE TABLE doc_nn: %v", err)
			}
			// ALTER TABLE ADD COLUMN ... NOT NULL succeeds on empty table (autocommit).
			if _, err := db.Exec(`ALTER TABLE doc_nn ADD COLUMN req TEXT NOT NULL`); err != nil {
				_ = db.Close()
				cleanup()
				t.Fatalf("ALTER TABLE doc_nn ADD COLUMN req NOT NULL (empty): %v", err)
			}
			wantCols := []string{"a", "b", "req"}
			wantNotNull := []bool{true, false, true}
			// Transactional ALTER TABLE ADD COLUMN ... NOT NULL succeeds on empty json/bson tables.
			if tc.docFmt != collections.DocumentFormatTemplateV1 {
				tx, err := db.Begin()
				if err != nil {
					_ = db.Close()
					cleanup()
					t.Fatalf("Begin: %v", err)
				}
				if _, err := tx.Exec(`ALTER TABLE doc_nn ADD COLUMN tx_req INT NOT NULL`); err != nil {
					_ = tx.Rollback()
					_ = db.Close()
					cleanup()
					t.Fatalf("tx ALTER TABLE doc_nn ADD COLUMN tx_req NOT NULL (empty): %v", err)
				}
				if err := tx.Commit(); err != nil {
					_ = db.Close()
					cleanup()
					t.Fatalf("tx.Commit: %v", err)
				}
				wantCols = append(wantCols, "tx_req")
				wantNotNull = append(wantNotNull, true)
			}
			// ALTER TABLE ADD COLUMN ... DEFAULT remains rejected.
			if _, err := db.Exec(`ALTER TABLE doc_nn ADD COLUMN d INT DEFAULT 1`); err == nil || !strings.Contains(err.Error(), "DEFAULT") {
				_ = db.Close()
				cleanup()
				t.Fatalf("expected DEFAULT rejection on ALTER TABLE, got %v", err)
			}

			// Reopen and confirm DocumentConstraints and DeclaredColumns stay in sync.
			if err := db.Close(); err != nil {
				cleanup()
				t.Fatalf("db.Close: %v", err)
			}
			cleanup()

			mgr2, cleanup2 := openNonWALBackendTestManager(t, dir)
			defer cleanup2()
			db2 := tdbsql.OpenDB(mgr2)
			defer func() { _ = db2.Close() }()

			col, err := mgr2.OpenCollection("doc_nn")
			if err != nil {
				t.Fatalf("OpenCollection doc_nn after reopen: %v", err)
			}
			dc := col.Meta().Options.DocumentConstraints
			if dc == nil || len(dc.Columns) != len(wantCols) {
				t.Fatalf("expected %d DocumentConstraints columns after reopen, got %+v", len(wantCols), dc)
			}
			gotDeclared := tdbsql.DeclaredSchemaColumns(col.Meta())
			if len(gotDeclared) != len(wantCols) {
				t.Fatalf("DeclaredSchemaColumns mismatch: got %v, want %v", gotDeclared, wantCols)
			}
			for i, want := range wantCols {
				if gotDeclared[i] != want {
					t.Fatalf("DeclaredSchemaColumns[%d] = %q, want %q", i, gotDeclared[i], want)
				}
				if dc.Columns[i].NotNull != wantNotNull[i] {
					t.Fatalf("DocumentConstraints[%d].NotNull = %v, want %v", i, dc.Columns[i].NotNull, wantNotNull[i])
				}
			}

			// Non-empty table must reject ALTER TABLE ADD COLUMN ... NOT NULL (autocommit and tx).
			// Seed via raw col.Insert because D1's temporary 0A000 SQL write guard remains active until D4.
			var seedRaw []byte
			switch tc.docFmt {
			case collections.DocumentFormatTemplateV1:
				fields := []string{"a", "b", "req"}
				vals := []any{int64(1), "ok", "r"}
				seedRaw, err = collections.EncodeTemplateV1Document(fields, vals)
			case collections.DocumentFormatJSON:
				seedRaw = []byte(`{"a":1,"b":"ok","req":"r"}`)
			case collections.DocumentFormatBSON:
				seedRaw, err = bson.Marshal(bson.D{
					{Key: "_id", Value: "seed1"},
					{Key: "a", Value: int64(1)},
					{Key: "b", Value: "ok"},
					{Key: "req", Value: "r"},
				})
			}
			if err != nil {
				t.Fatalf("encode seed doc (%s): %v", tc.docFmt, err)
			}
			if _, err := col.Insert([]byte("seed1"), seedRaw); err != nil {
				t.Fatalf("col.Insert seed doc (%s): %v", tc.docFmt, err)
			}
			if _, err := db2.Exec(`ALTER TABLE doc_nn ADD COLUMN late_nn INT NOT NULL`); err == nil || !strings.Contains(err.Error(), "non-empty") {
				t.Fatalf("expected non-empty NOT NULL rejection (autocommit), got %v", err)
			}
			if tc.docFmt != collections.DocumentFormatTemplateV1 {
				tx2, err := db2.Begin()
				if err != nil {
					t.Fatalf("Begin tx2: %v", err)
				}
				if _, err := tx2.Exec(`ALTER TABLE doc_nn ADD COLUMN late_nn INT NOT NULL`); err == nil || !strings.Contains(err.Error(), "non-empty") {
					_ = tx2.Rollback()
					t.Fatalf("expected non-empty NOT NULL rejection (tx), got %v", err)
				}
				_ = tx2.Rollback()
			}
			if _, err := db2.Exec(`ALTER TABLE doc_nn ADD COLUMN late_ser SERIAL`); err == nil || !strings.Contains(err.Error(), "non-empty") {
				t.Fatalf("expected non-empty SERIAL rejection, got %v", err)
			}

			// Pre-D3 document table with DeclaredColumns and DocumentConstraints == nil
			// must still handle ALTER TABLE ADD COLUMN safely without crashing.
			legacyDeclared := []string{"old_a"}
			legacyOpts, err := collections.CollectionOptionsForEngine(collections.EngineDocument, collections.EnginePresetConfig{
				DocumentFormat: tc.docFmt,
			})
			if err != nil {
				t.Fatalf("CollectionOptionsForEngine: %v", err)
			}
			legacyOpts.DeclaredColumns = &legacyDeclared
			if _, err := mgr2.CreateCollection(&collections.CollectionMeta{
				Name:    "legacy_doc",
				Options: legacyOpts,
			}); err != nil {
				t.Fatalf("CreateCollection legacy_doc: %v", err)
			}
			if _, err := db2.Exec(`ALTER TABLE legacy_doc ADD COLUMN old_b TEXT`); err != nil {
				t.Fatalf("ALTER TABLE legacy_doc ADD COLUMN old_b: %v", err)
			}
			if _, err := db2.Exec(`ALTER TABLE legacy_doc ADD COLUMN old_c INT NOT NULL`); err == nil || !strings.Contains(err.Error(), "document_constraints") {
				t.Fatalf("expected document_constraints rejection adding NOT NULL to legacy_doc, got %v", err)
			}
			if _, err := db2.Exec(`ALTER TABLE legacy_doc ADD COLUMN old_s SERIAL`); err == nil || !strings.Contains(err.Error(), "document_constraints") {
				t.Fatalf("expected document_constraints rejection adding SERIAL to legacy_doc, got %v", err)
			}
			if _, err := db2.Exec(`INSERT INTO legacy_doc (old_a, old_b) VALUES ('hello', 'world')`); err != nil {
				t.Fatalf("INSERT plain strings into legacy_doc: %v", err)
			}
			legacyCol, err := mgr2.OpenCollection("legacy_doc")
			if err != nil {
				t.Fatalf("OpenCollection legacy_doc: %v", err)
			}
			if got := tdbsql.DeclaredSchemaColumns(legacyCol.Meta()); len(got) != 2 || got[0] != "old_a" || got[1] != "old_b" {
				t.Fatalf("legacy_doc DeclaredSchemaColumns = %v, want [old_a old_b]", got)
			}
			if ldc := legacyCol.Meta().Options.DocumentConstraints; ldc != nil {
				t.Fatalf("expected legacy_doc DocumentConstraints to stay nil after nullable ALTER, got %+v", ldc)
			}
		})
	}
}

func TestSQLDocumentTableAlterPreservesNativeTemplateV1Bytes(t *testing.T) {
	mgr, cleanup := openNonWALBackendTestManager(t, t.TempDir())
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE tpl_bin (title TEXT) ENGINE = document`); err != nil {
		t.Fatalf("CREATE TABLE tpl_bin: %v", err)
	}
	col, err := mgr.OpenCollection("tpl_bin")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	wantBin := []byte{0xde, 0xad}
	rawDoc, err := collections.EncodeTemplateV1Document([]string{"title", "bin"}, []any{"native", wantBin})
	if err != nil {
		t.Fatalf("EncodeTemplateV1Document: %v", err)
	}
	if _, err := col.Insert([]byte("t1"), rawDoc); err != nil {
		t.Fatalf("col.Insert: %v", err)
	}

	if _, err := db.Exec(`ALTER TABLE tpl_bin ADD COLUMN extra TEXT`); err != nil {
		t.Fatalf("ALTER TABLE tpl_bin ADD COLUMN extra: %v", err)
	}

	colAfter, err := mgr.OpenCollection("tpl_bin")
	if err != nil {
		t.Fatalf("OpenCollection after ALTER: %v", err)
	}
	cp, err := query.Compile(colAfter, mgr, query.QueryPlan{
		CollectionName: "tpl_bin",
		PostProject: []query.NamedExpr{
			{Name: "bin", Expr: query.Field("bin")},
		},
	}, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
	if err != nil {
		t.Fatalf("query.Compile: %v", err)
	}
	res, err := cp.Execute(context.Background())
	if err != nil {
		t.Fatalf("cp.Execute: %v", err)
	}
	if len(res.Rows) != 1 {
		t.Fatalf("got %d rows, want 1", len(res.Rows))
	}
	v := res.Rows[0].Values[0]
	if v.Kind != query.KindBytes || !bytes.Equal(v.Bytes, wantBin) {
		t.Fatalf("bin value after ALTER = (kind=%v, bytes=%x), want (KindBytes, %x)", v.Kind, v.Bytes, wantBin)
	}

	// Verify positional INSERT works after ALTER as well.
	if _, err := db.Exec(`INSERT INTO tpl_bin VALUES ('second', 'ok')`); err != nil {
		t.Fatalf("positional INSERT after ALTER: %v", err)
	}
	var cnt int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM tpl_bin`).Scan(&cnt); err != nil || cnt != 2 {
		t.Fatalf("COUNT(*) got %d err=%v, want 2", cnt, err)
	}
}
