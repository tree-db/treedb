package sql_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	treedb "treedb.dev"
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

	// 12. ADD COLUMN must treat DocumentConstraints.Columns as existing columns
	//     in both autocommit and explicit transactions.
	if _, err := db.Exec(`ALTER TABLE doc_guarded ADD COLUMN name TEXT`); err == nil || !strings.Contains(err.Error(), "duplicate column") {
		t.Fatalf("autocommit ADD COLUMN duplicate constrained field = %v, want duplicate column error", err)
	}
	if _, err := db.Exec(`ALTER TABLE doc_guarded ADD COLUMN IF NOT EXISTS name TEXT`); err != nil {
		t.Fatalf("autocommit ADD COLUMN IF NOT EXISTS constrained field failed: %v", err)
	}
	txAdd, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin(txAdd): %v", err)
	}
	if _, err := txAdd.Exec(`ALTER TABLE doc_guarded ADD COLUMN name TEXT`); err == nil || !strings.Contains(err.Error(), "duplicate column") {
		_ = txAdd.Rollback()
		t.Fatalf("tx ADD COLUMN duplicate constrained field = %v, want duplicate column error", err)
	}
	if _, err := txAdd.Exec(`ALTER TABLE doc_guarded ADD COLUMN IF NOT EXISTS name TEXT`); err != nil {
		_ = txAdd.Rollback()
		t.Fatalf("tx ADD COLUMN IF NOT EXISTS constrained field failed: %v", err)
	}
	_ = txAdd.Rollback()

	// 13. INSERT ... SELECT nextval(...) must fail with 0A000 BEFORE evaluating
	//     the SELECT source (so the sequence does not advance) across autocommit,
	//     RETURNING, and transactional exec/RETURNING paths.
	var seqBefore int64
	if err := db.QueryRow(`SELECT nextval('doc_guard_seq')`).Scan(&seqBefore); err != nil {
		t.Fatalf("seed nextval: %v", err)
	}
	// Autocommit INSERT ... SELECT
	_, err = db.Exec(`INSERT INTO doc_guarded (id) SELECT nextval('doc_guard_seq')`)
	assertSQLState0A000(t, "autocommit INSERT SELECT nextval", err)
	// Autocommit INSERT ... SELECT RETURNING
	rows, err = db.Query(`INSERT INTO doc_guarded (id) SELECT nextval('doc_guard_seq') RETURNING id`)
	if rows != nil {
		_ = rows.Close()
	}
	assertSQLState0A000(t, "autocommit INSERT SELECT RETURNING nextval", err)
	// Transactional INSERT ... SELECT
	txSeq, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin(txSeq): %v", err)
	}
	_, err = txSeq.Exec(`INSERT INTO doc_guarded (id) SELECT nextval('doc_guard_seq')`)
	assertSQLState0A000(t, "tx INSERT SELECT nextval", err)
	_ = txSeq.Rollback()
	// Transactional INSERT ... SELECT RETURNING (Exec + Query)
	txSeq2, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin(txSeq2): %v", err)
	}
	_, err = txSeq2.Exec(`INSERT INTO doc_guarded (id) SELECT nextval('doc_guard_seq') RETURNING id`)
	assertSQLState0A000(t, "tx Exec INSERT SELECT RETURNING nextval", err)
	_ = txSeq2.Rollback()
	txSeq3, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin(txSeq3): %v", err)
	}
	rows, err = txSeq3.Query(`INSERT INTO doc_guarded (id) SELECT nextval('doc_guard_seq') RETURNING id`)
	if rows != nil {
		_ = rows.Close()
	}
	assertSQLState0A000(t, "tx Query INSERT SELECT RETURNING nextval", err)
	_ = txSeq3.Rollback()
	// Transactional UPDATE (Exec + Query RETURNING) must also reject BEFORE firing triggers.
	txUpdTrig, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin(txUpdTrig): %v", err)
	}
	_, err = txUpdTrig.Exec(`UPDATE doc_guarded SET name = NULL`)
	assertSQLState0A000(t, "tx Exec UPDATE with BEFORE trigger", err)
	_ = txUpdTrig.Rollback()
	txUpdTrig2, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin(txUpdTrig2): %v", err)
	}
	rows, err = txUpdTrig2.Query(`UPDATE doc_guarded SET name = NULL RETURNING id`)
	if rows != nil {
		_ = rows.Close()
	}
	assertSQLState0A000(t, "tx Query UPDATE RETURNING with BEFORE trigger", err)
	_ = txUpdTrig2.Rollback()

	var seqAfter int64
	if err := db.QueryRow(`SELECT nextval('doc_guard_seq')`).Scan(&seqAfter); err != nil {
		t.Fatalf("final nextval: %v", err)
	}
	if seqAfter != seqBefore+1 {
		t.Fatalf("doc_guard_seq advanced during rejected INSERT ... SELECT: before=%d after=%d want %d", seqBefore, seqAfter, seqBefore+1)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM doc_guard_audit`).Scan(&auditCount); err != nil {
		t.Fatalf("SELECT COUNT(*) FROM doc_guard_audit (final): %v", err)
	}
	if auditCount != 0 {
		t.Fatalf("final doc_guard_audit count = %d, want 0", auditCount)
	}

	// 14. Catalog visibility: pg_attribute and information_schema.columns must
	//     expose DocumentConstraints columns (even when DeclaredColumns is nil)
	//     before ADD COLUMN, after autocommit ADD COLUMN, and after tx ADD COLUMN.
	queryCols := func(querySQL string) []string {
		t.Helper()
		qRows, err := db.Query(querySQL)
		if err != nil {
			t.Fatalf("query %s: %v", querySQL, err)
		}
		defer func() { _ = qRows.Close() }()
		var cols []string
		for qRows.Next() {
			var name string
			if err := qRows.Scan(&name); err != nil {
				t.Fatalf("scan %s: %v", querySQL, err)
			}
			cols = append(cols, name)
		}
		if err := qRows.Err(); err != nil {
			t.Fatalf("rows %s: %v", querySQL, err)
		}
		return cols
	}
	assertCatalogCols := func(label string, want []string) {
		t.Helper()
		wantStr := strings.Join(want, ",")
		pgCols := queryCols(`SELECT a.attname FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid WHERE c.relname = 'doc_guarded' AND a.attnum > 0 ORDER BY a.attnum`)
		if got := strings.Join(pgCols, ","); got != wantStr {
			t.Fatalf("%s pg_attribute columns = [%s], want [%s]", label, got, wantStr)
		}
		infoCols := queryCols(`SELECT column_name FROM information_schema.columns WHERE table_name = 'doc_guarded' ORDER BY ordinal_position`)
		if got := strings.Join(infoCols, ","); got != wantStr {
			t.Fatalf("%s information_schema.columns = [%s], want [%s]", label, got, wantStr)
		}
		starRows, err := db.Query(`SELECT * FROM doc_guarded`)
		if err != nil {
			t.Fatalf("%s SELECT * FROM doc_guarded: %v", label, err)
		}
		starCols, err := starRows.Columns()
		_ = starRows.Close()
		if err != nil {
			t.Fatalf("%s SELECT * Columns(): %v", label, err)
		}
		if got := strings.Join(starCols, ","); got != wantStr {
			t.Fatalf("%s SELECT * columns = [%s], want [%s]", label, got, wantStr)
		}
	}

	assertViewStarCols := func(label, viewName string, want []string) {
		t.Helper()
		if _, err := db.Exec(`CREATE VIEW ` + viewName + ` AS SELECT * FROM doc_guarded`); err != nil {
			t.Fatalf("%s CREATE VIEW %s: %v", label, viewName, err)
		}
		vRows, err := db.Query(`SELECT * FROM ` + viewName)
		if err != nil {
			t.Fatalf("%s SELECT * FROM %s: %v", label, viewName, err)
		}
		vCols, err := vRows.Columns()
		_ = vRows.Close()
		if err != nil {
			t.Fatalf("%s view Columns(): %v", label, err)
		}
		// View execution in sql/ddl.go prepends implicit "_id" when StarColumns omits it.
		wantExec := append([]string{"_id"}, want...)
		wantExecStr := strings.Join(wantExec, ",")
		if got := strings.Join(vCols, ","); got != wantExecStr {
			t.Fatalf("%s view %s columns = [%s], want [%s]", label, viewName, got, wantExecStr)
		}
		var viewDef string
		if err := db.QueryRow(`SELECT pg_get_viewdef('` + viewName + `')`).Scan(&viewDef); err != nil {
			t.Fatalf("%s pg_get_viewdef(%s): %v", label, viewName, err)
		}
		for _, col := range want {
			if !strings.Contains(viewDef, col) {
				t.Fatalf("%s pg_get_viewdef(%s) = %q missing column %q", label, viewName, viewDef, col)
			}
		}
		if strings.Contains(viewDef, "_doc") {
			t.Fatalf("%s pg_get_viewdef(%s) = %q unexpectedly contains _doc", label, viewName, viewDef)
		}
	}

	assertCatalogCols("before ADD COLUMN", []string{"id", "name"})
	assertViewStarCols("before ADD COLUMN", "doc_guarded_v_before", []string{"id", "name"})
	if _, err := db.Exec(`ALTER TABLE doc_guarded ADD COLUMN note TEXT`); err != nil {
		t.Fatalf("autocommit ADD COLUMN note: %v", err)
	}
	assertCatalogCols("after autocommit ADD COLUMN", []string{"id", "name", "note"})
	assertViewStarCols("after autocommit ADD COLUMN", "doc_guarded_v_after_auto", []string{"id", "name", "note"})

	txCat, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin(txCat): %v", err)
	}
	if _, err := txCat.Exec(`ALTER TABLE doc_guarded ADD COLUMN extra TEXT`); err != nil {
		_ = txCat.Rollback()
		t.Fatalf("tx ADD COLUMN extra: %v", err)
	}
	if err := txCat.Commit(); err != nil {
		t.Fatalf("Commit(txCat): %v", err)
	}
	assertCatalogCols("after tx ADD COLUMN", []string{"id", "name", "note", "extra"})
	assertViewStarCols("after tx ADD COLUMN", "doc_guarded_v_after_tx", []string{"id", "name", "note", "extra"})

	// 15. Extended SELECT execution (window function forces loadCollectionToMemTable)
	//     must preserve constrained columns on empty collections and after ADD COLUMN.
	_, err = mgr.CreateCollection(&collections.CollectionMeta{
		Name: "doc_typed_win",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineDocument,
			DocumentFormat: collections.DocumentFormatJSON,
			DocumentConstraints: &collections.DocumentConstraints{
				Columns: []collections.DocumentColumnConstraint{
					{Name: "id", Type: collections.RowColInt64, DeclaredType: "BIGINT", NotNull: true, PrimaryKey: true},
					{Name: "age", Type: collections.RowColInt64, DeclaredType: "INTEGER", NotNull: true},
					{Name: "label", Type: collections.RowColString, DeclaredType: "TEXT"},
				},
				OrderedPrimaryKeyIDs: true,
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateCollection(doc_typed_win): %v", err)
	}
	assertWindowCols := func(label string, want []string) {
		t.Helper()
		wRows, err := db.Query(`SELECT *, row_number() OVER () AS rn FROM doc_typed_win`)
		if err != nil {
			t.Fatalf("%s extended window query: %v", label, err)
		}
		wCols, err := wRows.Columns()
		_ = wRows.Close()
		if err != nil {
			t.Fatalf("%s window Columns(): %v", label, err)
		}
		wantStr := strings.Join(want, ",")
		if got := strings.Join(wCols, ","); got != wantStr {
			t.Fatalf("%s window columns = [%s], want [%s]", label, got, wantStr)
		}
	}
	assertWindowCols("empty before ADD COLUMN", []string{"id", "age", "label", "rn"})
	if _, err := db.Exec(`ALTER TABLE doc_typed_win ADD COLUMN extra_col TEXT`); err != nil {
		t.Fatalf("ADD COLUMN extra_col: %v", err)
	}
	assertWindowCols("after ADD COLUMN", []string{"id", "age", "label", "extra_col", "rn"})

	// 16. LIMIT 0 ColumnTypes().DatabaseTypeName() must report exact declared SQL
	//     types (BIGINT vs INTEGER vs TEXT) from DocumentConstraints.
	limRows, err := db.Query(`SELECT id, age, label FROM doc_typed_win LIMIT 0`)
	if err != nil {
		t.Fatalf("LIMIT 0 query: %v", err)
	}
	colTypes, err := limRows.ColumnTypes()
	_ = limRows.Close()
	if err != nil {
		t.Fatalf("ColumnTypes(): %v", err)
	}
	wantTypes := []string{"BIGINT", "INTEGER", "TEXT"}
	if len(colTypes) != len(wantTypes) {
		t.Fatalf("len(ColumnTypes) = %d, want %d", len(colTypes), len(wantTypes))
	}
	for i, wantType := range wantTypes {
		if got := colTypes[i].DatabaseTypeName(); got != wantType {
			t.Fatalf("col[%d] DatabaseTypeName() = %q, want %q", i, got, wantType)
		}
	}
	starLimRows, err := db.Query(`SELECT * FROM doc_typed_win LIMIT 0`)
	if err != nil {
		t.Fatalf("SELECT * LIMIT 0 query: %v", err)
	}
	starColTypes, err := starLimRows.ColumnTypes()
	_ = starLimRows.Close()
	if err != nil {
		t.Fatalf("SELECT * ColumnTypes(): %v", err)
	}
	if len(starColTypes) < 3 || starColTypes[0].DatabaseTypeName() != "BIGINT" || starColTypes[1].DatabaseTypeName() != "INTEGER" || starColTypes[2].DatabaseTypeName() != "TEXT" {
		got := make([]string, len(starColTypes))
		for i, ct := range starColTypes {
			got[i] = ct.DatabaseTypeName()
		}
		t.Fatalf("SELECT * LIMIT 0 types = %v, want prefix [BIGINT INTEGER TEXT]", got)
	}

	// 17. DocumentConstraints must take precedence over ColumnStore sidecars so
	//     an INTEGER constrained column physically stored as int64 still reports INTEGER.
	_, err = mgr.CreateCollection(&collections.CollectionMeta{
		Name: "doc_sidecar_prec",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineDocument,
			DocumentFormat: collections.DocumentFormatJSON,
			ColumnStore: &collections.ColumnStoreConfig{
				Enabled:         true,
				RetainedPayload: collections.ColumnRetainedPayloadFull,
				Columns: []collections.ColumnStoreColumn{
					{Name: "age", Path: "age", ValueType: collections.ColumnStoreValueInt64},
				},
			},
			DocumentConstraints: &collections.DocumentConstraints{
				Columns: []collections.DocumentColumnConstraint{
					{Name: "age", Type: collections.RowColInt64, DeclaredType: "INTEGER", NotNull: true},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateCollection(doc_sidecar_prec): %v", err)
	}
	scRows, err := db.Query(`SELECT age FROM doc_sidecar_prec LIMIT 0`)
	if err != nil {
		t.Fatalf("SELECT age FROM doc_sidecar_prec LIMIT 0: %v", err)
	}
	scTypes, err := scRows.ColumnTypes()
	_ = scRows.Close()
	if err != nil {
		t.Fatalf("doc_sidecar_prec ColumnTypes(): %v", err)
	}
	if len(scTypes) != 1 || scTypes[0].DatabaseTypeName() != "INTEGER" {
		got := ""
		if len(scTypes) > 0 {
			got = scTypes[0].DatabaseTypeName()
		}
		t.Fatalf("doc_sidecar_prec age DatabaseTypeName() = %q, want INTEGER", got)
	}

	// 18. Extended query materialization (loadCollectionToMemTable) must preserve
	//     declared SQL types (INTEGER vs BIGINT) for both LIMIT 0 and populated rows.
	extEmptyRows, err := db.Query(`SELECT age, row_number() OVER () AS rn FROM doc_typed_win LIMIT 0`)
	if err != nil {
		t.Fatalf("extended LIMIT 0 query: %v", err)
	}
	extEmptyTypes, err := extEmptyRows.ColumnTypes()
	_ = extEmptyRows.Close()
	if err != nil {
		t.Fatalf("extended LIMIT 0 ColumnTypes(): %v", err)
	}
	if len(extEmptyTypes) != 2 || extEmptyTypes[0].DatabaseTypeName() != "INTEGER" {
		got := make([]string, len(extEmptyTypes))
		for i, ct := range extEmptyTypes {
			got[i] = ct.DatabaseTypeName()
		}
		t.Fatalf("extended LIMIT 0 types = %v, want [INTEGER ...]", got)
	}

	winCol, err := mgr.OpenCollection("doc_typed_win")
	if err != nil {
		t.Fatalf("OpenCollection(doc_typed_win): %v", err)
	}
	if _, err := winCol.Insert([]byte("r1"), []byte(`{"id":1,"age":42,"label":"hi"}`)); err != nil {
		t.Fatalf("winCol.Insert: %v", err)
	}
	extPopRows, err := db.Query(`SELECT age, row_number() OVER () AS rn FROM doc_typed_win`)
	if err != nil {
		t.Fatalf("extended populated query: %v", err)
	}
	extPopTypes, err := extPopRows.ColumnTypes()
	if err != nil {
		_ = extPopRows.Close()
		t.Fatalf("extended populated ColumnTypes(): %v", err)
	}
	if !extPopRows.Next() {
		_ = extPopRows.Close()
		t.Fatal("extended populated query returned 0 rows, want 1")
	}
	var gotAge int64
	var gotRN int64
	if err := extPopRows.Scan(&gotAge, &gotRN); err != nil {
		_ = extPopRows.Close()
		t.Fatalf("extended populated Scan: %v", err)
	}
	_ = extPopRows.Close()
	if gotAge != 42 || gotRN != 1 {
		t.Fatalf("extended populated row = (%d, %d), want (42, 1)", gotAge, gotRN)
	}
	if len(extPopTypes) != 2 || extPopTypes[0].DatabaseTypeName() != "INTEGER" {
		got := make([]string, len(extPopTypes))
		for i, ct := range extPopTypes {
			got[i] = ct.DatabaseTypeName()
		}
		t.Fatalf("extended populated types = %v, want [INTEGER ...]", got)
	}

	// Also verify the transactional loader (loadCollectionToMemTableInTx) preserves
	// declared SQL types for both LIMIT 0 and populated rows.
	txExt, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin(txExt): %v", err)
	}
	txEmptyRows, err := txExt.Query(`SELECT age, row_number() OVER () AS rn FROM doc_typed_win LIMIT 0`)
	if err != nil {
		_ = txExt.Rollback()
		t.Fatalf("tx extended LIMIT 0 query: %v", err)
	}
	txEmptyTypes, err := txEmptyRows.ColumnTypes()
	_ = txEmptyRows.Close()
	if err != nil {
		_ = txExt.Rollback()
		t.Fatalf("tx extended LIMIT 0 ColumnTypes(): %v", err)
	}
	if len(txEmptyTypes) != 2 || txEmptyTypes[0].DatabaseTypeName() != "INTEGER" {
		_ = txExt.Rollback()
		got := make([]string, len(txEmptyTypes))
		for i, ct := range txEmptyTypes {
			got[i] = ct.DatabaseTypeName()
		}
		t.Fatalf("tx extended LIMIT 0 types = %v, want [INTEGER ...]", got)
	}
	txPopRows, err := txExt.Query(`SELECT age, row_number() OVER () AS rn FROM doc_typed_win`)
	if err != nil {
		_ = txExt.Rollback()
		t.Fatalf("tx extended populated query: %v", err)
	}
	txPopTypes, err := txPopRows.ColumnTypes()
	if err != nil {
		_ = txPopRows.Close()
		_ = txExt.Rollback()
		t.Fatalf("tx extended populated ColumnTypes(): %v", err)
	}
	if !txPopRows.Next() {
		_ = txPopRows.Close()
		_ = txExt.Rollback()
		t.Fatal("tx extended populated query returned 0 rows, want 1")
	}
	var txAge, txRN int64
	if err := txPopRows.Scan(&txAge, &txRN); err != nil {
		_ = txPopRows.Close()
		_ = txExt.Rollback()
		t.Fatalf("tx extended populated Scan: %v", err)
	}
	_ = txPopRows.Close()
	_ = txExt.Rollback()
	if txAge != 42 || txRN != 1 {
		t.Fatalf("tx extended populated row = (%d, %d), want (42, 1)", txAge, txRN)
	}
	if len(txPopTypes) != 2 || txPopTypes[0].DatabaseTypeName() != "INTEGER" {
		got := make([]string, len(txPopTypes))
		for i, ct := range txPopTypes {
			got[i] = ct.DatabaseTypeName()
		}
		t.Fatalf("tx extended populated types = %v, want [INTEGER ...]", got)
	}

	// 19. View over a constrained document collection with nil DeclaredColumns
	//     must inherit declared SQL type (integer / int4) and NOT NULL in both
	//     pg_attribute and information_schema.columns.
	_, err = mgr.CreateCollection(&collections.CollectionMeta{
		Name: "doc_view_typed",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineDocument,
			DocumentFormat: collections.DocumentFormatJSON,
			DocumentConstraints: &collections.DocumentConstraints{
				Columns: []collections.DocumentColumnConstraint{
					{Name: "id", Type: collections.RowColInt64, DeclaredType: "BIGINT", NotNull: true, PrimaryKey: true},
					{Name: "age", Type: collections.RowColInt64, DeclaredType: "INTEGER", NotNull: true},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateCollection(doc_view_typed): %v", err)
	}
	if _, err := db.Exec(`CREATE VIEW doc_view_typed_v AS SELECT age FROM doc_view_typed`); err != nil {
		t.Fatalf("CREATE VIEW doc_view_typed_v: %v", err)
	}
	var attTypID int64
	var attNotNull bool
	if err := db.QueryRow(`SELECT a.atttypid, a.attnotnull FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid WHERE c.relname = 'doc_view_typed_v' AND a.attname = 'age'`).Scan(&attTypID, &attNotNull); err != nil {
		t.Fatalf("pg_attribute query for doc_view_typed_v.age: %v", err)
	}
	if attTypID != 23 || !attNotNull {
		t.Fatalf("pg_attribute doc_view_typed_v.age = (atttypid=%d, attnotnull=%v), want (23, true)", attTypID, attNotNull)
	}
	var infoDataType, infoUDTName, infoIsNullable string
	if err := db.QueryRow(`SELECT data_type, udt_name, is_nullable FROM information_schema.columns WHERE table_name = 'doc_view_typed_v' AND column_name = 'age'`).Scan(&infoDataType, &infoUDTName, &infoIsNullable); err != nil {
		t.Fatalf("information_schema.columns query for doc_view_typed_v.age: %v", err)
	}
	if infoDataType != "integer" || infoUDTName != "int4" || infoIsNullable != "NO" {
		t.Fatalf("information_schema.columns doc_view_typed_v.age = (%q, %q, %q), want (integer, int4, NO)", infoDataType, infoUDTName, infoIsNullable)
	}

	// 20. Qualified wildcard (SELECT t.*) matches unqualified (SELECT *) with no synthetic _id,
	//     while explicit SELECT _id FROM t remains accessible (both autocommit and tx).
	for _, q := range []struct {
		label string
		sql   string
		want  string
	}{
		{"auto_star", `SELECT * FROM doc_typed_win`, "id,age,label,extra_col"},
		{"auto_qual_star", `SELECT doc_typed_win.* FROM doc_typed_win`, "id,age,label,extra_col"},
		{"auto_explicit_id", `SELECT _id FROM doc_typed_win`, "_id"},
	} {
		qRows, err := db.Query(q.sql)
		if err != nil {
			t.Fatalf("%s query: %v", q.label, err)
		}
		qCols, err := qRows.Columns()
		_ = qRows.Close()
		if err != nil {
			t.Fatalf("%s Columns(): %v", q.label, err)
		}
		if got := strings.Join(qCols, ","); got != q.want {
			t.Fatalf("%s columns = [%s], want [%s]", q.label, got, q.want)
		}
	}
	txQ, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin(txQ): %v", err)
	}
	txQRows, err := txQ.Query(`SELECT doc_typed_win.* FROM doc_typed_win`)
	if err != nil {
		_ = txQ.Rollback()
		t.Fatalf("tx qualified star: %v", err)
	}
	txQCols, err := txQRows.Columns()
	_ = txQRows.Close()
	if err != nil {
		_ = txQ.Rollback()
		t.Fatalf("tx qualified star Columns(): %v", err)
	}
	if got := strings.Join(txQCols, ","); got != "id,age,label,extra_col" {
		_ = txQ.Rollback()
		t.Fatalf("tx qualified star columns = [%s], want [id,age,label,extra_col]", got)
	}
	var gotID string
	if err := txQ.QueryRow(`SELECT _id FROM doc_typed_win`).Scan(&gotID); err != nil {
		_ = txQ.Rollback()
		t.Fatalf("tx explicit _id: %v", err)
	}
	_ = txQ.Rollback()
	if gotID != "r1" {
		t.Fatalf("tx explicit _id = %q, want r1", gotID)
	}

	// 21. Non-nil empty DeclaredColumns ([]string{}) with non-empty DocumentConstraints
	//     must NOT be treated as an explicit zero-column table.
	emptyDecl := []string{}
	_, err = mgr.CreateCollection(&collections.CollectionMeta{
		Name: "doc_empty_decl",
		Options: collections.CollectionOptions{
			Engine:          collections.EngineDocument,
			DocumentFormat:  collections.DocumentFormatJSON,
			DeclaredColumns: &emptyDecl,
			DocumentConstraints: &collections.DocumentConstraints{
				Columns: []collections.DocumentColumnConstraint{
					{Name: "id", Type: collections.RowColInt64, DeclaredType: "BIGINT", NotNull: true, PrimaryKey: true},
					{Name: "age", Type: collections.RowColInt64, DeclaredType: "INTEGER", NotNull: true},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateCollection(doc_empty_decl): %v", err)
	}
	edRows, err := db.Query(`SELECT * FROM doc_empty_decl LIMIT 0`)
	if err != nil {
		t.Fatalf("SELECT * FROM doc_empty_decl LIMIT 0: %v", err)
	}
	edCols, _ := edRows.Columns()
	edTypes, _ := edRows.ColumnTypes()
	_ = edRows.Close()
	if strings.Join(edCols, ",") != "id,age" {
		t.Fatalf("doc_empty_decl SELECT * cols = %v, want [id age]", edCols)
	}
	if len(edTypes) != 2 || edTypes[0].DatabaseTypeName() != "BIGINT" || edTypes[1].DatabaseTypeName() != "INTEGER" {
		t.Fatalf("doc_empty_decl SELECT * types mismatch: len=%d", len(edTypes))
	}

	// 22. Case-distinct constrained columns ("Foo" INTEGER NOT NULL, "foo" TEXT NULL)
	//     must not collide in output type inference or view catalogs.
	_, err = mgr.CreateCollection(&collections.CollectionMeta{
		Name: "doc_case",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineDocument,
			DocumentFormat: collections.DocumentFormatJSON,
			DocumentConstraints: &collections.DocumentConstraints{
				Columns: []collections.DocumentColumnConstraint{
					{Name: "Foo", Type: collections.RowColInt64, DeclaredType: "INTEGER", NotNull: true},
					{Name: "foo", Type: collections.RowColString, DeclaredType: "TEXT", NotNull: false},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateCollection(doc_case): %v", err)
	}
	for _, q := range []string{
		`SELECT * FROM doc_case LIMIT 0`,
		`SELECT "Foo", "foo" FROM doc_case LIMIT 0`,
	} {
		cRows, err := db.Query(q)
		if err != nil {
			t.Fatalf("case query %s: %v", q, err)
		}
		cTypes, err := cRows.ColumnTypes()
		_ = cRows.Close()
		if err != nil {
			t.Fatalf("case ColumnTypes %s: %v", q, err)
		}
		if len(cTypes) != 2 || cTypes[0].DatabaseTypeName() != "INTEGER" || cTypes[1].DatabaseTypeName() != "TEXT" {
			got := make([]string, len(cTypes))
			for i, ct := range cTypes {
				got[i] = ct.DatabaseTypeName()
			}
			t.Fatalf("case query %s types = %v, want [INTEGER TEXT]", q, got)
		}
	}
	if _, err := db.Exec(`CREATE VIEW doc_case_v AS SELECT "Foo", "foo" FROM doc_case`); err != nil {
		t.Fatalf("CREATE VIEW doc_case_v: %v", err)
	}
	for _, want := range []struct {
		col     string
		typID   int64
		notNull bool
	}{
		{"Foo", 23, true},
		{"foo", 25, false},
	} {
		var gotTypID int64
		var gotNN bool
		if err := db.QueryRow(`SELECT a.atttypid, a.attnotnull FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid WHERE c.relname = 'doc_case_v' AND a.attname = $1`, want.col).Scan(&gotTypID, &gotNN); err != nil {
			t.Fatalf("pg_attribute doc_case_v.%s: %v", want.col, err)
		}
		if gotTypID != want.typID || gotNN != want.notNull {
			t.Fatalf("pg_attribute doc_case_v.%s = (%d, %v), want (%d, %v)", want.col, gotTypID, gotNN, want.typID, want.notNull)
		}
	}

	// 23. CTAS WITH NO DATA (autocommit and tx) preserves constrained columns and INTEGER type.
	ctasChecks := []struct {
		name string
		sql  string
		cols string
		typ  string
		col  string
	}{
		{"ctas_star_auto", `CREATE TABLE ctas_star_auto AS SELECT * FROM doc_view_typed WITH NO DATA`, "id,age", "INTEGER", "age"},
		{"ctas_proj_auto", `CREATE TABLE ctas_proj_auto AS SELECT age FROM doc_view_typed WITH NO DATA`, "age", "INTEGER", "age"},
	}
	for _, tc := range ctasChecks {
		if _, err := db.Exec(tc.sql); err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		gotCols := queryCols(`SELECT a.attname FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid WHERE c.relname = '` + tc.name + `' AND a.attnum > 0 ORDER BY a.attnum`)
		if got := strings.Join(gotCols, ","); got != tc.cols {
			t.Fatalf("%s cols = [%s], want [%s]", tc.name, got, tc.cols)
		}
		var gotTyp string
		if err := db.QueryRow(`SELECT upper(data_type) FROM information_schema.columns WHERE table_name = '` + tc.name + `' AND column_name = '` + tc.col + `'`).Scan(&gotTyp); err != nil {
			t.Fatalf("%s type query: %v", tc.name, err)
		}
		if gotTyp != tc.typ {
			t.Fatalf("%s.%s type = %q, want %q", tc.name, tc.col, gotTyp, tc.typ)
		}
	}
	// REAL column stored as RowColFloat64 must stay REAL in CTAS WITH NO DATA.
	_, err = mgr.CreateCollection(&collections.CollectionMeta{
		Name: "doc_ctas_real",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineDocument,
			DocumentFormat: collections.DocumentFormatJSON,
			DocumentConstraints: &collections.DocumentConstraints{
				Columns: []collections.DocumentColumnConstraint{
					{Name: "id", Type: collections.RowColInt64, DeclaredType: "BIGINT", NotNull: true, PrimaryKey: true},
					{Name: "score", Type: collections.RowColFloat64, DeclaredType: "REAL", NotNull: true},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateCollection(doc_ctas_real): %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE ctas_real_auto AS SELECT * FROM doc_ctas_real WITH NO DATA`); err != nil {
		t.Fatalf("ctas_real_auto: %v", err)
	}
	var gotRealTyp string
	if err := db.QueryRow(`SELECT upper(data_type) FROM information_schema.columns WHERE table_name = 'ctas_real_auto' AND column_name = 'score'`).Scan(&gotRealTyp); err != nil {
		t.Fatalf("ctas_real_auto type query: %v", err)
	}
	if gotRealTyp != "REAL" {
		t.Fatalf("ctas_real_auto.score type = %q, want REAL", gotRealTyp)
	}
	// 24. Backslash in constrained document field name must be escaped when passed
	//     to NewRowFieldProjector across both autocommit and tx SELECT paths.
	_, err = mgr.CreateCollection(&collections.CollectionMeta{
		Name: "doc_bslash",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineDocument,
			DocumentFormat: collections.DocumentFormatJSON,
			DocumentConstraints: &collections.DocumentConstraints{
				Columns: []collections.DocumentColumnConstraint{
					{Name: `a\b`, Type: collections.RowColString, DeclaredType: "TEXT", NotNull: true},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateCollection(doc_bslash): %v", err)
	}
	bsCol, err := mgr.OpenCollection("doc_bslash")
	if err != nil {
		t.Fatalf("OpenCollection(doc_bslash): %v", err)
	}
	if _, err := bsCol.Insert([]byte("b1"), []byte(`{"a\\b":"escaped_ok"}`)); err != nil {
		t.Fatalf("bsCol.Insert: %v", err)
	}
	// Autocommit SELECT *, explicit SELECT "a\b", and window query.
	var autoStarVal string
	autoStarRows, err := db.Query(`SELECT * FROM doc_bslash`)
	if err != nil {
		t.Fatalf("autocommit SELECT * backslash: %v", err)
	}
	autoStarCols, err := autoStarRows.Columns()
	if err != nil || len(autoStarCols) != 1 || autoStarCols[0] != `a\b` {
		_ = autoStarRows.Close()
		t.Fatalf("autocommit SELECT * backslash cols = %v err=%v, want [a\\b]", autoStarCols, err)
	}
	if !autoStarRows.Next() || autoStarRows.Scan(&autoStarVal) != nil || autoStarVal != "escaped_ok" {
		_ = autoStarRows.Close()
		t.Fatalf("autocommit SELECT * backslash val = %q, want escaped_ok", autoStarVal)
	}
	_ = autoStarRows.Close()
	var autoVal string
	if err := db.QueryRow(`SELECT "a\b" FROM doc_bslash`).Scan(&autoVal); err != nil || autoVal != "escaped_ok" {
		t.Fatalf("autocommit SELECT backslash = (%q, %v), want (escaped_ok, nil)", autoVal, err)
	}
	var autoWinVal string
	var autoRN int64
	if err := db.QueryRow(`SELECT "a\b", row_number() OVER () FROM doc_bslash`).Scan(&autoWinVal, &autoRN); err != nil || autoWinVal != "escaped_ok" || autoRN != 1 {
		t.Fatalf("autocommit window SELECT backslash = (%q, %d, %v), want (escaped_ok, 1, nil)", autoWinVal, autoRN, err)
	}
	txBS, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin(txBS): %v", err)
	}
	var bsVal string
	if err := txBS.QueryRow(`SELECT "a\b" FROM doc_bslash`).Scan(&bsVal); err != nil {
		_ = txBS.Rollback()
		t.Fatalf("tx SELECT backslash field: %v", err)
	}
	if bsVal != "escaped_ok" {
		_ = txBS.Rollback()
		t.Fatalf("tx backslash field = %q, want escaped_ok", bsVal)
	}
	var bsWinVal string
	var bsRN int64
	if err := txBS.QueryRow(`SELECT "a\b", row_number() OVER () FROM doc_bslash`).Scan(&bsWinVal, &bsRN); err != nil {
		_ = txBS.Rollback()
		t.Fatalf("tx window SELECT backslash field: %v", err)
	}
	_ = txBS.Rollback()
	if bsWinVal != "escaped_ok" || bsRN != 1 {
		t.Fatalf("tx window backslash row = (%q, %d), want (escaped_ok, 1)", bsWinVal, bsRN)
	}

	// 25. Nested JSON traversal paths (payload.city) must NOT be escaped inside
	//     transactional projections on constrained document collections.
	_, err = mgr.CreateCollection(&collections.CollectionMeta{
		Name: "doc_nested_json",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineDocument,
			DocumentFormat: collections.DocumentFormatJSON,
			DocumentConstraints: &collections.DocumentConstraints{
				Columns: []collections.DocumentColumnConstraint{
					{Name: "id", Type: collections.RowColInt64, DeclaredType: "BIGINT", NotNull: true, PrimaryKey: true},
					{Name: "payload", Type: collections.RowColJSON, NotNull: true},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateCollection(doc_nested_json): %v", err)
	}
	njCol, err := mgr.OpenCollection("doc_nested_json")
	if err != nil {
		t.Fatalf("OpenCollection(doc_nested_json): %v", err)
	}
	if _, err := njCol.Insert([]byte("n1"), []byte(`{"id":1,"payload":{"city":"Paris"}}`)); err != nil {
		t.Fatalf("njCol.Insert(n1): %v", err)
	}
	if _, err := njCol.Insert([]byte("n2"), []byte(`{"id":2,"payload":{"city":"Berlin"}}`)); err != nil {
		t.Fatalf("njCol.Insert(n2): %v", err)
	}
	txNJ, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin(txNJ): %v", err)
	}
	var gotCity string
	if err := txNJ.QueryRow(`SELECT payload.city FROM doc_nested_json WHERE payload.city = 'Paris'`).Scan(&gotCity); err != nil {
		_ = txNJ.Rollback()
		t.Fatalf("tx SELECT payload.city WHERE payload.city = 'Paris': %v", err)
	}
	_ = txNJ.Rollback()
	if gotCity != "Paris" {
		t.Fatalf("tx nested payload.city = %q, want Paris", gotCity)
	}
}

func TestDocumentConstraintsTxCTAS(t *testing.T) {
	opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, t.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.BackgroundIndexVacuumInterval = -1
	opts.BackgroundStorageCompactionInterval = -1
	opts.DisableBackgroundPrune = true
	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	defer func() { _ = owner.Close() }()
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := collections.NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	_, err = mgr.CreateCollection(&collections.CollectionMeta{
		Name: "doc_view_typed",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineDocument,
			DocumentFormat: collections.DocumentFormatJSON,
			DocumentConstraints: &collections.DocumentConstraints{
				Columns: []collections.DocumentColumnConstraint{
					{Name: "id", Type: collections.RowColInt64, DeclaredType: "BIGINT", NotNull: true, PrimaryKey: true},
					{Name: "age", Type: collections.RowColInt64, DeclaredType: "INTEGER", NotNull: true},
					{Name: "score", Type: collections.RowColFloat64, DeclaredType: "REAL", NotNull: true},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateCollection(doc_view_typed): %v", err)
	}

	txCTAS, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin(txCTAS): %v", err)
	}
	if _, err := txCTAS.Exec(`CREATE TABLE ctas_star_tx AS SELECT * FROM doc_view_typed WITH NO DATA`); err != nil {
		_ = txCTAS.Rollback()
		t.Fatalf("ctas_star_tx: %v", err)
	}
	if _, err := txCTAS.Exec(`CREATE TABLE ctas_proj_tx AS SELECT age FROM doc_view_typed WITH NO DATA`); err != nil {
		_ = txCTAS.Rollback()
		t.Fatalf("ctas_proj_tx: %v", err)
	}
	if err := txCTAS.Commit(); err != nil {
		t.Fatalf("Commit(txCTAS): %v", err)
	}
	queryCols := func(querySQL string) []string {
		t.Helper()
		qRows, err := db.Query(querySQL)
		if err != nil {
			t.Fatalf("query %s: %v", querySQL, err)
		}
		defer func() { _ = qRows.Close() }()
		var cols []string
		for qRows.Next() {
			var name string
			if err := qRows.Scan(&name); err != nil {
				t.Fatalf("scan %s: %v", querySQL, err)
			}
			cols = append(cols, name)
		}
		if err := qRows.Err(); err != nil {
			t.Fatalf("rows %s: %v", querySQL, err)
		}
		return cols
	}
	for _, tc := range []struct {
		name string
		cols string
	}{
		{"ctas_star_tx", "id,age,score"},
		{"ctas_proj_tx", "age"},
	} {
		gotCols := queryCols(`SELECT a.attname FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid WHERE c.relname = '` + tc.name + `' AND a.attnum > 0 ORDER BY a.attnum`)
		if got := strings.Join(gotCols, ","); got != tc.cols {
			t.Fatalf("%s cols = [%s], want [%s]", tc.name, got, tc.cols)
		}
		var gotTyp string
		if err := db.QueryRow(`SELECT upper(data_type) FROM information_schema.columns WHERE table_name = '` + tc.name + `' AND column_name = 'age'`).Scan(&gotTyp); err != nil {
			t.Fatalf("%s type query: %v", tc.name, err)
		}
		if gotTyp != "INTEGER" {
			t.Fatalf("%s.age type = %q, want INTEGER", tc.name, gotTyp)
		}
	}
	var gotTxRealTyp string
	if err := db.QueryRow(`SELECT upper(data_type) FROM information_schema.columns WHERE table_name = 'ctas_star_tx' AND column_name = 'score'`).Scan(&gotTxRealTyp); err != nil {
		t.Fatalf("ctas_star_tx.score type query: %v", err)
	}
	if gotTxRealTyp != "REAL" {
		t.Fatalf("ctas_star_tx.score type = %q, want REAL", gotTxRealTyp)
	}
}
