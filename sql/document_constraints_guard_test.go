package sql_test

import (
	"context"
	"errors"
	"testing"

	"treedb.dev/collections"
	"treedb.dev/query"
	tdbsql "treedb.dev/sql"
)

func assertSQLState0A000(t *testing.T, label string, err error) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s succeeded, want SQLSTATE 0A000", label)
	}
	var se *tdbsql.SQLStateError
	if !errors.As(err, &se) || se.Code != "0A000" {
		t.Fatalf("%s error = %v (%T), want SQLSTATE 0A000", label, err, err)
	}
}

func TestDocumentConstraintsSQLWriteGuard(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	_, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "doc_guarded",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineDocument,
			DocumentFormat: collections.DocumentFormatJSON,
			DocumentConstraints: &collections.DocumentConstraints{
				Columns: []collections.DocumentColumnConstraint{
					{Name: "id", Type: collections.RowColInt64, NotNull: true, PrimaryKey: true},
					{Name: "name", Type: collections.RowColString, NotNull: true},
				},
				OrderedPrimaryKeyIDs: true,
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateCollection(doc_guarded): %v", err)
	}

	// Unconstrained JSON document collection continues to accept SQL inserts.
	_, err = mgr.CreateCollection(&collections.CollectionMeta{
		Name: "doc_plain",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineDocument,
			DocumentFormat: collections.DocumentFormatJSON,
		},
	})
	if err != nil {
		t.Fatalf("CreateCollection(doc_plain): %v", err)
	}
	if _, err := db.Exec(`INSERT INTO doc_plain (name) VALUES ('ok')`); err != nil {
		t.Fatalf("INSERT into unconstrained doc_plain failed: %v", err)
	}

	// 1. Autocommit INSERT
	_, err = db.Exec(`INSERT INTO doc_guarded (id) VALUES (1)`)
	assertSQLState0A000(t, "autocommit INSERT", err)

	// 2. Autocommit INSERT ... RETURNING
	rows, err := db.Query(`INSERT INTO doc_guarded (id) VALUES (1) RETURNING id`)
	if rows != nil {
		_ = rows.Close()
	}
	assertSQLState0A000(t, "autocommit INSERT RETURNING", err)

	// 3. Explicit transaction INSERT
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	_, err = tx.Exec(`INSERT INTO doc_guarded (id) VALUES (1)`)
	assertSQLState0A000(t, "tx INSERT", err)
	_ = tx.Rollback()

	// 4. Explicit transaction INSERT ... RETURNING
	tx2, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin2: %v", err)
	}
	rows, err = tx2.Query(`INSERT INTO doc_guarded (id) VALUES (1) RETURNING id`)
	if rows != nil {
		_ = rows.Close()
	}
	assertSQLState0A000(t, "tx INSERT RETURNING", err)
	_ = tx2.Rollback()

	// 5. Autocommit INSERT ... ON CONFLICT
	_, err = db.Exec(`INSERT INTO doc_guarded (id) VALUES (1) ON CONFLICT (id) DO NOTHING`)
	assertSQLState0A000(t, "autocommit INSERT ON CONFLICT", err)

	// 6. Explicit transaction INSERT ... ON CONFLICT
	tx3, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin3: %v", err)
	}
	_, err = tx3.Exec(`INSERT INTO doc_guarded (id) VALUES (1) ON CONFLICT (id) DO NOTHING`)
	assertSQLState0A000(t, "tx INSERT ON CONFLICT", err)
	_ = tx3.Rollback()

	// Unconstrained JSON document collection continues to accept SQL UPDATE.
	if _, err := db.Exec(`UPDATE doc_plain SET name = 'updated'`); err != nil {
		t.Fatalf("UPDATE unconstrained doc_plain failed: %v", err)
	}

	// 7. Autocommit UPDATE
	_, err = db.Exec(`UPDATE doc_guarded SET name = NULL`)
	assertSQLState0A000(t, "autocommit UPDATE", err)

	// 8. Autocommit UPDATE ... RETURNING
	rows, err = db.Query(`UPDATE doc_guarded SET name = NULL RETURNING id`)
	if rows != nil {
		_ = rows.Close()
	}
	assertSQLState0A000(t, "autocommit UPDATE RETURNING", err)

	// 9. Explicit transaction UPDATE
	tx4, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin4: %v", err)
	}
	_, err = tx4.Exec(`UPDATE doc_guarded SET name = NULL`)
	assertSQLState0A000(t, "tx UPDATE", err)
	_ = tx4.Rollback()

	// 10. Explicit transaction UPDATE ... RETURNING
	tx5, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin5: %v", err)
	}
	rows, err = tx5.Query(`UPDATE doc_guarded SET name = NULL RETURNING id`)
	if rows != nil {
		_ = rows.Close()
	}
	assertSQLState0A000(t, "tx UPDATE RETURNING", err)
	_ = tx5.Rollback()

	// 11. Direct exported ExecInsert / ExecUpdate must reject constrained targets
	//     BEFORE running BEFORE triggers so audit tables stay empty.
	if _, err := db.Exec(`CREATE TABLE doc_guard_audit (msg TEXT NOT NULL)`); err != nil {
		t.Fatalf("CREATE TABLE doc_guard_audit: %v", err)
	}
	if _, err := db.Exec(`CREATE FUNCTION doc_guard_audit_fn() RETURNS TRIGGER AS $$ INSERT INTO doc_guard_audit (msg) VALUES ('fired'); $$ LANGUAGE SQL`); err != nil {
		t.Fatalf("CREATE FUNCTION doc_guard_audit_fn: %v", err)
	}
	if _, err := db.Exec(`CREATE TRIGGER doc_guard_bi BEFORE INSERT ON doc_guarded FOR EACH ROW EXECUTE FUNCTION doc_guard_audit_fn()`); err != nil {
		t.Fatalf("CREATE TRIGGER doc_guard_bi: %v", err)
	}
	if _, err := db.Exec(`CREATE TRIGGER doc_guard_bu BEFORE UPDATE ON doc_guarded FOR EACH ROW EXECUTE FUNCTION doc_guard_audit_fn()`); err != nil {
		t.Fatalf("CREATE TRIGGER doc_guard_bu: %v", err)
	}

	insParsed, err := tdbsql.Parse(`INSERT INTO doc_guarded (id) VALUES (1)`)
	if err != nil {
		t.Fatalf("Parse(INSERT): %v", err)
	}
	_, err = tdbsql.ExecInsert(context.Background(), mgr, insParsed.(*tdbsql.InsertStmt), nil, collections.DocumentFormatJSON)
	assertSQLState0A000(t, "direct ExecInsert with BEFORE trigger", err)

	updParsed, err := tdbsql.Parse(`UPDATE doc_guarded SET name = NULL`)
	if err != nil {
		t.Fatalf("Parse(UPDATE): %v", err)
	}
	_, _, err = tdbsql.ExecUpdate(context.Background(), mgr, updParsed.(*tdbsql.UpdateStmt), nil, query.QueryOptions{}, 0)
	assertSQLState0A000(t, "direct ExecUpdate with BEFORE trigger", err)

	var auditCount int
	if err := db.QueryRow(`SELECT COUNT(*) FROM doc_guard_audit`).Scan(&auditCount); err != nil {
		t.Fatalf("SELECT COUNT(*) FROM doc_guard_audit: %v", err)
	}
	if auditCount != 0 {
		t.Fatalf("doc_guard_audit count = %d, want 0 (BEFORE trigger must not fire)", auditCount)
	}
}
