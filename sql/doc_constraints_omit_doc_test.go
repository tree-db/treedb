package sql

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/query"
)

func TestDocConstraintsOmitDoc_NeedsDocMatrix(t *testing.T) {
	meta := collections.CollectionMeta{
		Name: "accounts",
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatBSON,
			DocumentConstraints: &collections.DocumentConstraints{
				OrderedPrimaryKeyIDs: true,
				Columns: []collections.DocumentColumnConstraint{
					{Name: "id", Type: collections.RowColInt64, PrimaryKey: true, NotNull: true},
					{Name: "balance", Type: collections.RowColInt64, NotNull: true},
				},
			},
		},
	}
	schemalessMeta := collections.CollectionMeta{
		Name: "docs",
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatJSON,
		},
	}

	parseUpdate := func(q string) *UpdateStmt {
		t.Helper()
		stmt, err := Parse(q)
		if err != nil {
			t.Fatalf("Parse(%q): %v", q, err)
		}
		u, ok := stmt.(*UpdateStmt)
		if !ok {
			t.Fatalf("expected *UpdateStmt for %q, got %T", q, stmt)
		}
		return u
	}

	// Eligible declared-column UPDATE ... FROM (VALUES ...) omits _doc.
	eligible := []string{
		`UPDATE accounts SET balance = balance + v.delta FROM (VALUES (1, 10)) AS v(id, delta) WHERE accounts.id = v.id`,
		`UPDATE accounts AS a SET balance = a.balance + v.delta FROM (VALUES (1, 10)) AS v(id, delta) WHERE a.id = v.id`,
		`UPDATE accounts SET balance = balance + v.delta FROM (VALUES (1, 10)) AS v(id, delta) WHERE accounts.id = v.id RETURNING accounts.id, accounts.balance`,
	}
	for _, q := range eligible {
		u := parseUpdate(q)
		if dmlStatementNeedsDocWithFrom(meta, u.Alias, u.From, u.FromJoins, u.Assignments, u.Where, u.Returning, false) {
			t.Fatalf("expected omitDoc (false) for eligible DocumentConstraints query: %s", q)
		}
	}

	// Schemaless document tables MUST stay conservative (need _doc).
	uBase := parseUpdate(eligible[0])
	if !dmlStatementNeedsDocWithFrom(schemalessMeta, uBase.Alias, uBase.From, uBase.FromJoins, uBase.Assignments, uBase.Where, uBase.Returning, false) {
		t.Fatal("expected needDoc=true for schemaless document table")
	}

	// Triggers, FROM joins, undeclared fields (qualified, unqualified, unknown qualifier),
	// RETURNING *, _doc, doc, and dotted assignments MUST retain _doc.
	if !dmlStatementNeedsDocWithFrom(meta, uBase.Alias, uBase.From, uBase.FromJoins, uBase.Assignments, uBase.Where, uBase.Returning, true) {
		t.Fatal("expected needDoc=true when hasTriggers=true")
	}
	uJoin := parseUpdate(`UPDATE accounts SET balance = balance + v.delta FROM (VALUES (1, 10)) AS v(id, delta) JOIN (VALUES (1)) AS w(id) ON v.id = w.id WHERE accounts.id = v.id`)
	if !dmlStatementNeedsDocWithFrom(meta, uJoin.Alias, uJoin.From, uJoin.FromJoins, uJoin.Assignments, uJoin.Where, uJoin.Returning, false) {
		t.Fatal("expected needDoc=true when len(fromJoins) > 0")
	}

	mustNeedDoc := []struct {
		name string
		sql  string
	}{
		{"qualified_undeclared_target", `UPDATE accounts AS a SET balance = 0 FROM (VALUES (1)) AS v(id) WHERE a.id = v.id AND a.extra = 1`},
		{"unqualified_undeclared", `UPDATE accounts SET balance = 0 FROM (VALUES (1)) AS v(id) WHERE accounts.id = v.id AND extra = 1`},
		{"unknown_qualifier", `UPDATE accounts SET balance = 0 FROM (VALUES (1)) AS v(id) WHERE accounts.id = v.id AND nested.flag = 1`},
		{"returning_star", `UPDATE accounts SET balance = balance + v.delta FROM (VALUES (1, 10)) AS v(id, delta) WHERE accounts.id = v.id RETURNING *`},
		{"returning_doc", `UPDATE accounts SET balance = balance + v.delta FROM (VALUES (1, 10)) AS v(id, delta) WHERE accounts.id = v.id RETURNING _doc`},
		{"returning_undeclared", `UPDATE accounts SET balance = balance + v.delta FROM (VALUES (1, 10)) AS v(id, delta) WHERE accounts.id = v.id RETURNING extra`},
		{"doc_ident", `UPDATE accounts SET balance = 0 FROM (VALUES (1)) AS v(id) WHERE accounts.id = v.id AND doc IS NOT NULL`},
		{"dotted_assignment", `UPDATE accounts SET meta.k = v.delta FROM (VALUES (1, 10)) AS v(id, delta) WHERE accounts.id = v.id`},
		{"unqualified_from_col_conservative", `UPDATE accounts SET balance = balance + delta FROM (VALUES (1, 10)) AS v(id, delta) WHERE accounts.id = v.id`},
	}
	for _, tc := range mustNeedDoc {
		u := parseUpdate(tc.sql)
		if !dmlStatementNeedsDocWithFrom(meta, u.Alias, u.From, u.FromJoins, u.Assignments, u.Where, u.Returning, false) {
			t.Fatalf("%s: expected needDoc=true for %q", tc.name, tc.sql)
		}
	}
}

func TestDocConstraintsOmitDoc_EndToEndFormatsAndUndeclaredExtra(t *testing.T) {
	ctx := context.Background()
	formats := []string{"bson", "json", "template-v1"}
	for _, fmtName := range formats {
		t.Run(fmtName, func(t *testing.T) {
			db, conn, cleanup := openDocPKTestDB(t)
			defer cleanup()
			tbl := "acc_" + fmtName
			if fmtName == "template-v1" {
				tbl = "acc_tv1"
			}
			createSQL := fmt.Sprintf(`CREATE TABLE %s (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL) ENGINE = document WITH (document_format = '%s')`, tbl, fmtName)
			if _, err := db.ExecContext(ctx, createSQL); err != nil {
				t.Fatalf("CREATE TABLE: %v", err)
			}
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`INSERT INTO %s (id, balance) VALUES (1, 100), (2, 200)`, tbl)); err != nil {
				t.Fatalf("INSERT: %v", err)
			}

			// Declared-only UPDATE ... FROM (VALUES ...) omits _doc and updates both rows.
			res, err := db.ExecContext(ctx, fmt.Sprintf(`UPDATE %s SET balance = balance + v.delta FROM (VALUES (1, -25), (2, 25)) AS v(id, delta) WHERE %s.id = v.id`, tbl, tbl))
			if err != nil {
				t.Fatalf("UPDATE FROM: %v", err)
			}
			if n, err := res.RowsAffected(); err != nil || n != 2 {
				t.Fatalf("rows affected = %d (err=%v), want 2", n, err)
			}

			// Verify loadCollectionRowsByIDsWithOptions actually omits _doc (sets NullValue) when omitDoc is set.
			col, err := conn.mgr.OpenCollection(tbl)
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}
			id1 := encodeInt64PKID(1)
			loaded, err := loadCollectionRowsByIDsWithOptions(withMultiDMLOmitDoc(ctx), col, nil, nil, tbl, tbl, [][]byte{id1}, newMemBudget(query.QueryOptions{}), false)
			if err != nil {
				t.Fatalf("loadCollectionRowsByIDsWithOptions: %v", err)
			}
			defer loaded.releaseOwnedIDChunks()
			if len(loaded.rows) != 1 {
				t.Fatalf("loaded rows = %d, want 1", len(loaded.rows))
			}
			docIdx := -1
			for i, cn := range loaded.columns {
				if cn == "_doc" {
					docIdx = i
					break
				}
			}
			if docIdx >= 0 && loaded.rows[0][docIdx].Kind != query.KindNull {
				t.Fatalf("expected omitted _doc KindNull, got %v", loaded.rows[0][docIdx].Kind)
			}

			// Verify undeclared extra field stored via collection API (or SQL for template-v1) is STILL matched via _doc.
			id3 := encodeInt64PKID(3)
			if fmtName == "template-v1" {
				if _, err := db.ExecContext(ctx, fmt.Sprintf(`INSERT INTO %s (id, balance, extra) VALUES (3, 300, 1)`, tbl)); err != nil {
					t.Fatalf("INSERT extraDoc (template-v1): %v", err)
				}
			} else {
				var extraDoc []byte
				if fmtName == "bson" {
					extraDoc, err = bson.Marshal(bson.M{"_id": string(id3), "id": int64(3), "balance": int64(300), "extra": int64(1)})
				} else {
					extraDoc = []byte(`{"id":3,"balance":300,"extra":1}`)
				}
				if err != nil {
					t.Fatalf("encode extraDoc: %v", err)
				}
				if _, err := col.Insert(id3, extraDoc); err != nil {
					t.Fatalf("Insert extraDoc: %v", err)
				}
			}
			resExtra, err := db.ExecContext(ctx, fmt.Sprintf(`UPDATE %s AS a SET balance = 999 FROM (VALUES (1), (2), (3)) AS v(id) WHERE a.id = v.id AND a.extra = 1`, tbl))
			if err != nil {
				t.Fatalf("UPDATE extra qualified: %v", err)
			}
			if n, err := resExtra.RowsAffected(); err != nil || n != 1 {
				t.Fatalf("qualified extra rows affected = %d (err=%v), want 1", n, err)
			}
			// Verify balance actually updated to 999 while leaving rows 1 & 2 untouched.
			var bal3 int64
			if err := db.QueryRowContext(ctx, fmt.Sprintf(`SELECT balance FROM %s WHERE id = 3`, tbl)).Scan(&bal3); err != nil || bal3 != 999 {
				t.Fatalf("row 3 balance = %d (err=%v), want 999", bal3, err)
			}
			// Unqualified undeclared field stays conservative (needDoc=true); memTable.resolvePath does not resolve unqualified extra.
			resUnqual, err := db.ExecContext(ctx, fmt.Sprintf(`UPDATE %s SET balance = 777 FROM (VALUES (1), (2), (3)) AS v(id) WHERE %s.id = v.id AND extra = 1`, tbl, tbl))
			if err != nil {
				t.Fatalf("UPDATE extra unqualified: %v", err)
			}
			if n, err := resUnqual.RowsAffected(); err != nil || n != 0 {
				t.Fatalf("unqualified extra rows affected = %d (err=%v), want 0", n, err)
			}

			// Transactional DELETE ... USING omits _doc on declared columns and keeps _doc for undeclared a.extra.
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("BeginTx: %v", err)
			}
			resDelDecl, err := tx.ExecContext(ctx, fmt.Sprintf(`DELETE FROM %s USING (VALUES (1)) AS v(id) WHERE %s.id = v.id`, tbl, tbl))
			if err != nil {
				_ = tx.Rollback()
				t.Fatalf("tx DELETE USING declared: %v", err)
			}
			if n, err := resDelDecl.RowsAffected(); err != nil || n != 1 {
				_ = tx.Rollback()
				t.Fatalf("tx DELETE USING declared rows = %d (err=%v), want 1", n, err)
			}
			resDelExtra, err := tx.ExecContext(ctx, fmt.Sprintf(`DELETE FROM %s AS a USING (VALUES (2), (3)) AS v(id) WHERE a.id = v.id AND a.extra = 1`, tbl))
			if err != nil {
				_ = tx.Rollback()
				t.Fatalf("tx DELETE USING extra: %v", err)
			}
			if n, err := resDelExtra.RowsAffected(); err != nil || n != 1 {
				_ = tx.Rollback()
				t.Fatalf("tx DELETE USING extra rows = %d (err=%v), want 1", n, err)
			}
			if err := tx.Commit(); err != nil {
				t.Fatalf("tx Commit: %v", err)
			}
		})
	}
}

func TestDocConstraintsOmitDoc_NonPKScanFallbackAndTxDeleteBudget(t *testing.T) {
	ctx := context.Background()
	db, conn, cleanup := openDocPKTestDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE big_doc (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL, note TEXT NOT NULL) ENGINE = document WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE TABLE big_doc: %v", err)
	}
	bigNote := make([]byte, 8192)
	for i := range bigNote {
		bigNote[i] = 'x'
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO big_doc (id, balance, note) VALUES (1, 100, $1), (2, 200, $2)`, string(bigNote), string(bigNote)); err != nil {
		t.Fatalf("INSERT big_doc: %v", err)
	}
	col, err := conn.mgr.OpenCollection("big_doc")
	if err != nil {
		t.Fatalf("OpenCollection big_doc: %v", err)
	}

	// Non-PK join fallback (WHERE big_doc.balance = v.bal) in autocommit:
	// with a 32 KiB memory budget, omitting _doc fits (~26 KiB) while the
	// control referencing _doc retains the full JSON document (>42 KiB) and fails.
	budgetDB := OpenDB(conn.mgr, WithMaxMemoryBytes(32<<10))
	defer func() { _ = budgetDB.Close() }()
	if _, err := budgetDB.ExecContext(ctx, `UPDATE big_doc SET balance = 150 FROM (VALUES (100)) AS v(bal) WHERE big_doc.balance = v.bal AND big_doc._doc IS NOT NULL`); !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("expected autocommit control non-PK UPDATE referencing _doc to return ErrMemoryLimitExceeded, got: %v", err)
	}
	res, err := budgetDB.ExecContext(ctx, `UPDATE big_doc SET balance = 150 FROM (VALUES (100)) AS v(bal) WHERE big_doc.balance = v.bal`)
	if err != nil {
		t.Fatalf("autocommit non-PK UPDATE FROM under 32 KiB budget: %v", err)
	}
	if n, err := res.RowsAffected(); err != nil || n != 1 {
		t.Fatalf("autocommit non-PK rows = %d (err=%v), want 1", n, err)
	}

	// Direct scan loader verification inside explicit transaction.
	tx, err := conn.mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	tblWithDoc, err := loadCollectionToMemTableInTx(ctx, col, tx, nil, "big_doc", "big_doc", query.QueryOptions{}, newMemBudget(query.QueryOptions{}))
	if err != nil {
		_ = tx.Abort()
		t.Fatalf("loadCollectionToMemTableInTx withDoc: %v", err)
	}
	tblNoDoc, err := loadCollectionToMemTableInTx(withMultiDMLScanOmitDoc(ctx), col, tx, nil, "big_doc", "big_doc", query.QueryOptions{}, newMemBudget(query.QueryOptions{}))
	_ = tx.Abort()
	if err != nil {
		t.Fatalf("loadCollectionToMemTableInTx omitDoc: %v", err)
	}
	docIdx := -1
	for i, cn := range tblNoDoc.columns {
		if cn == "_doc" {
			docIdx = i
			break
		}
	}
	if docIdx < 0 || len(tblNoDoc.rows) != 2 || len(tblWithDoc.rows) != 2 {
		t.Fatalf("unexpected layout: docIdx=%d noDocRows=%d withDocRows=%d", docIdx, len(tblNoDoc.rows), len(tblWithDoc.rows))
	}
	if tblWithDoc.rows[0][docIdx].Kind == query.KindNull {
		t.Fatal("expected withDoc scan to materialize _doc")
	}
	if tblNoDoc.rows[0][docIdx].Kind != query.KindNull {
		t.Fatalf("expected omitDoc scan _doc KindNull, got %v", tblNoDoc.rows[0][docIdx].Kind)
	}
	// Verify transactional non-PK DELETE ... USING works cleanly too.
	sqlTx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("sql BeginTx: %v", err)
	}
	defer func() { _ = sqlTx.Rollback() }()
	delRes, err := sqlTx.ExecContext(ctx, `DELETE FROM big_doc USING (VALUES (150)) AS v(bal) WHERE big_doc.balance = v.bal`)
	if err != nil {
		t.Fatalf("tx non-PK DELETE USING: %v", err)
	}
	if n, err := delRes.RowsAffected(); err != nil || n != 1 {
		t.Fatalf("tx non-PK DELETE rows = %d (err=%v), want 1", n, err)
	}
}

func TestDocConstraintsOmitDoc_TxCreatedTargetNonPKJoinTightBudget(t *testing.T) {
	ctx := context.Background()
	_, conn, cleanup := openDocPKTestDB(t)
	defer cleanup()

	rawConn, err := conn.Connect(ctx)
	if err != nil {
		t.Fatalf("conn.Connect: %v", err)
	}
	defer func() { _ = rawConn.Close() }()
	sc := rawConn.(*sqlConn)

	// Create and populate the target table inside the same explicit transaction
	// so mgr.OpenCollection returns ErrCollectionNotFound and loadTargetTableOmitDoc
	// takes the nil-collection txLoader path.
	tx, err := conn.mgr.BeginTransaction()
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()
	sc.activeTx = tx
	sc.stagedTemplateJSON = make(map[string]map[string][]byte)

	createStmt, err := Parse(`CREATE TABLE tx_big_doc (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL, note TEXT NOT NULL) ENGINE = document WITH (document_format = 'json')`)
	if err != nil {
		t.Fatalf("Parse CREATE: %v", err)
	}
	if _, err := sc.execCreateTableInTx(ctx, createStmt.(*CreateTableStmt), nil); err != nil {
		t.Fatalf("execCreateTableInTx: %v", err)
	}
	bigNote := string(make([]byte, 8192))
	insStmt, err := Parse(`INSERT INTO tx_big_doc (id, balance, note) VALUES (1, 100, $1), (2, 200, $2)`)
	if err != nil {
		t.Fatalf("Parse INSERT: %v", err)
	}
	if _, err := execInsertInTx(ctx, sc, conn.mgr, tx, &sc.stagedTemplateJSON, insStmt.(*InsertStmt), []ParamValue{
		{Val: query.StringValue(bigNote)},
		{Val: query.StringValue(bigNote)},
	}, -1); err != nil {
		t.Fatalf("execInsertInTx: %v", err)
	}

	// Each declared row holds an 8 KiB note (~26 KiB total including the matched
	// join output); materializing _doc adds ~16 KiB (>42 KiB total).
	tightOpts := query.QueryOptions{MaxMemoryBytes: 32 << 10}
	updStmt, err := Parse(`UPDATE tx_big_doc SET balance = 150 FROM (VALUES (100)) AS v(bal) WHERE tx_big_doc.balance = v.bal`)
	if err != nil {
		t.Fatalf("Parse UPDATE: %v", err)
	}
	u := updStmt.(*UpdateStmt)
	joinRes, _, _, err := evalMultiDMLJoinWithRCLock(withMultiDMLOmitDoc(ctx), conn.mgr, tx, sc.stagedTemplateJSON, u.Table, u.Alias, u.From, u.FromJoins, u.Where, nil, tightOpts, false, nil, false)
	if err != nil {
		t.Fatalf("expected tx-created target non-PK join with omitDoc to fit in 32 KiB budget, got: %v", err)
	}
	matched := len(joinRes.matchedIDs)
	joinRes.releaseJoinedSlab()
	joinRes.releaseMatchedIDs()
	joinRes.releaseIDChunks()
	if matched != 1 {
		t.Fatalf("tx-created target non-PK join matched = %d, want 1", matched)
	}

	// Control: without omitDoc, materializing _doc pushes memory past 32 KiB.
	if _, _, _, err := evalMultiDMLJoinWithRCLock(ctx, conn.mgr, tx, sc.stagedTemplateJSON, u.Table, u.Alias, u.From, u.FromJoins, u.Where, nil, tightOpts, false, nil, false); err == nil {
		t.Fatal("expected control tx-created target non-PK join WITH _doc to exceed 32 KiB budget")
	}

	// SQL-level verification: exercise the same 32 KiB budget end-to-end through
	// OpenDB(WithMaxMemoryBytes) and Tx.ExecContext on a tx-created target table.
	budgetDB := OpenDB(conn.mgr, WithMaxMemoryBytes(32<<10))
	defer func() { _ = budgetDB.Close() }()
	sqlTx, err := budgetDB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("budgetDB.BeginTx: %v", err)
	}
	defer func() { _ = sqlTx.Rollback() }()
	if _, err := sqlTx.ExecContext(ctx, `CREATE TABLE tx_big_doc_sql (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL, note TEXT NOT NULL) ENGINE = document WITH (document_format = 'json')`); err != nil {
		t.Fatalf("sql CREATE TABLE tx_big_doc_sql: %v", err)
	}
	if _, err := sqlTx.ExecContext(ctx, `INSERT INTO tx_big_doc_sql (id, balance, note) VALUES (1, 100, $1), (2, 200, $2)`, bigNote, bigNote); err != nil {
		t.Fatalf("sql INSERT tx_big_doc_sql: %v", err)
	}
	updRes, err := sqlTx.ExecContext(ctx, `UPDATE tx_big_doc_sql SET balance = 150 FROM (VALUES (100)) AS v(bal) WHERE tx_big_doc_sql.balance = v.bal`)
	if err != nil {
		t.Fatalf("sql UPDATE FROM under 32 KiB budget: %v", err)
	}
	if n, err := updRes.RowsAffected(); err != nil || n != 1 {
		t.Fatalf("sql UPDATE FROM rows affected = %d (err=%v), want 1", n, err)
	}
	var gotBal int64
	if err := sqlTx.QueryRowContext(ctx, `SELECT balance FROM tx_big_doc_sql WHERE id = 1`).Scan(&gotBal); err != nil {
		t.Fatalf("sql SELECT updated balance: %v", err)
	}
	if gotBal != 150 {
		t.Fatalf("sql SELECT updated balance = %d, want 150", gotBal)
	}
}

func TestDocConstraintsOmitDoc_MultiDMLReturningTightBudget(t *testing.T) {
	ctx := context.Background()
	db, conn, cleanup := openDocPKTestDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE ret_doc (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL, note TEXT NOT NULL) ENGINE = document WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE TABLE ret_doc: %v", err)
	}
	bigNote := make([]byte, 8192)
	for i := range bigNote {
		bigNote[i] = 'r'
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO ret_doc (id, balance, note) VALUES (1, 100, $1), (2, 200, $2)`, string(bigNote), string(bigNote)); err != nil {
		t.Fatalf("INSERT ret_doc: %v", err)
	}

	// RETURNING shares the statement budget across the join, postDoc, and
	// buildReturningMemTableFromStoredDocs (~68.5 KiB total without _doc in the
	// join vs ~76.3 KiB with _doc); 70,000 B separates the two cleanly.
	budgetDB := OpenDB(conn.mgr, WithMaxMemoryBytes(70000))
	defer func() { _ = budgetDB.Close() }()

	// 1. Autocommit UPDATE ... FROM ... RETURNING (declared cols only) fits in 70,000 B.
	var id, bal int64
	if err := budgetDB.QueryRowContext(ctx, `UPDATE ret_doc SET balance = 150 FROM (VALUES (100)) AS v(bal) WHERE ret_doc.balance = v.bal RETURNING ret_doc.id, ret_doc.balance`).Scan(&id, &bal); err != nil {
		t.Fatalf("autocommit UPDATE FROM RETURNING under 70000 B: %v", err)
	}
	if id != 1 || bal != 150 {
		t.Fatalf("autocommit UPDATE RETURNING got (%d, %d), want (1, 150)", id, bal)
	}
	// Control referencing _doc exceeds 70,000 B.
	var tmpDoc any
	if err := budgetDB.QueryRowContext(ctx, `UPDATE ret_doc SET balance = 160 FROM (VALUES (150)) AS v(bal) WHERE ret_doc.balance = v.bal AND ret_doc._doc IS NOT NULL RETURNING ret_doc.id`).Scan(&tmpDoc); !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("autocommit UPDATE RETURNING _doc control got err=%v, want ErrMemoryLimitExceeded", err)
	}

	// 2. Transactional UPDATE ... FROM ... RETURNING and DELETE ... USING ... RETURNING
	// (~76.6 KiB without _doc vs ~101.3 KiB with _doc); 80,000 B separates the two cleanly.
	txBudgetDB := OpenDB(conn.mgr, WithMaxMemoryBytes(80000))
	defer func() { _ = txBudgetDB.Close() }()
	tx, err := txBudgetDB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	defer func() { _ = tx.Rollback() }()
	if err := tx.QueryRowContext(ctx, `UPDATE ret_doc SET balance = 250 FROM (VALUES (200)) AS v(bal) WHERE ret_doc.balance = v.bal RETURNING ret_doc.id, ret_doc.balance`).Scan(&id, &bal); err != nil {
		t.Fatalf("tx UPDATE FROM RETURNING under 80000 B: %v", err)
	}
	if id != 2 || bal != 250 {
		t.Fatalf("tx UPDATE RETURNING got (%d, %d), want (2, 250)", id, bal)
	}
	if err := tx.QueryRowContext(ctx, `UPDATE ret_doc SET balance = 260 FROM (VALUES (250)) AS v(bal) WHERE ret_doc.balance = v.bal AND ret_doc._doc IS NOT NULL RETURNING ret_doc.id`).Scan(&tmpDoc); !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("tx UPDATE RETURNING _doc control got err=%v, want ErrMemoryLimitExceeded", err)
	}
	if err := tx.QueryRowContext(ctx, `DELETE FROM ret_doc USING (VALUES (250)) AS v(bal) WHERE ret_doc.balance = v.bal RETURNING ret_doc.id, ret_doc.balance`).Scan(&id, &bal); err != nil {
		t.Fatalf("tx DELETE USING RETURNING under 80000 B: %v", err)
	}
	if id != 2 || bal != 250 {
		t.Fatalf("tx DELETE RETURNING got (%d, %d), want (2, 250)", id, bal)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("tx Commit: %v", err)
	}

	// 3. Autocommit DELETE ... USING ... RETURNING fits in 70,000 B.
	if err := budgetDB.QueryRowContext(ctx, `DELETE FROM ret_doc USING (VALUES (150)) AS v(bal) WHERE ret_doc.balance = v.bal RETURNING ret_doc.id, ret_doc.balance`).Scan(&id, &bal); err != nil {
		t.Fatalf("autocommit DELETE USING RETURNING under 70000 B: %v", err)
	}
	if id != 1 || bal != 150 {
		t.Fatalf("autocommit DELETE RETURNING got (%d, %d), want (1, 150)", id, bal)
	}
}

func TestDocConstraintsOmitDoc_TxReturningPreservesSourceUndeclaredDoc(t *testing.T) {
	ctx := context.Background()
	db, conn, cleanup := openDocPKTestDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `CREATE TABLE ret_tgt (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL) ENGINE = document WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE TABLE ret_tgt: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE ret_src (id BIGINT PRIMARY KEY, delta BIGINT NOT NULL) ENGINE = document WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE TABLE ret_src: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO ret_tgt (id, balance) VALUES (1, 100), (2, 200)`); err != nil {
		t.Fatalf("INSERT ret_tgt: %v", err)
	}
	// Seed ret_src directly with an undeclared non-null "extra" field on id=1.
	srcCol, err := conn.mgr.OpenCollection("ret_src")
	if err != nil {
		t.Fatalf("OpenCollection ret_src: %v", err)
	}
	pk1, err := collections.EncodeRowPrimaryKeyID(collections.RowColumnDef{Name: "id", Type: collections.RowColInt64, PrimaryKey: true}, collections.RowInt64(1))
	if err != nil {
		t.Fatalf("EncodeRowPrimaryKeyID 1: %v", err)
	}
	if _, err := srcCol.Insert(pk1, []byte(`{"id":1,"delta":10,"extra":99}`)); err != nil {
		t.Fatalf("Insert ret_src 1: %v", err)
	}
	pk2, err := collections.EncodeRowPrimaryKeyID(collections.RowColumnDef{Name: "id", Type: collections.RowColInt64, PrimaryKey: true}, collections.RowInt64(2))
	if err != nil {
		t.Fatalf("EncodeRowPrimaryKeyID 2: %v", err)
	}
	if _, err := srcCol.Insert(pk2, []byte(`{"id":2,"delta":20}`)); err != nil {
		t.Fatalf("Insert ret_src 2: %v", err)
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	defer func() { _ = tx.Rollback() }()

	// s.extra IS NULL must NOT match id=1 (undeclared non-null extra=99), only id=2.
	rows, err := tx.QueryContext(ctx, `UPDATE ret_tgt AS a SET balance = a.balance + s.delta FROM ret_src AS s WHERE a.id = s.id AND s.extra IS NULL RETURNING a.id, a.balance`)
	if err != nil {
		t.Fatalf("tx UPDATE FROM RETURNING source extra: %v", err)
	}
	var updated []int64
	for rows.Next() {
		var id, bal int64
		if err := rows.Scan(&id, &bal); err != nil {
			_ = rows.Close()
			t.Fatalf("Scan UPDATE RETURNING: %v", err)
		}
		updated = append(updated, id)
	}
	_ = rows.Close()
	if len(updated) != 1 || updated[0] != 2 {
		t.Fatalf("tx UPDATE RETURNING matched IDs = %v, want [2] (id=1 has non-null source extra)", updated)
	}

	drows, err := tx.QueryContext(ctx, `DELETE FROM ret_tgt AS a USING ret_src AS s WHERE a.id = s.id AND s.extra IS NULL RETURNING a.id`)
	if err != nil {
		t.Fatalf("tx DELETE USING RETURNING source extra: %v", err)
	}
	var deleted []int64
	for drows.Next() {
		var id int64
		if err := drows.Scan(&id); err != nil {
			_ = drows.Close()
			t.Fatalf("Scan DELETE RETURNING: %v", err)
		}
		deleted = append(deleted, id)
	}
	_ = drows.Close()
	if len(deleted) != 1 || deleted[0] != 2 {
		t.Fatalf("tx DELETE RETURNING matched IDs = %v, want [2] (id=1 has non-null source extra)", deleted)
	}
	var bal1 int64
	if err := tx.QueryRowContext(ctx, `SELECT balance FROM ret_tgt WHERE id = 1`).Scan(&bal1); err != nil || bal1 != 100 {
		t.Fatalf("ret_tgt id=1 after tx RETURNING = (%d, err=%v), want (100, nil)", bal1, err)
	}
}

func BenchmarkDocConstraintsOmitDoc_BSONLoadRows(b *testing.B) {
	ctx := context.Background()
	opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, b.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	owner, err := treedb.Open(opts)
	if err != nil {
		b.Fatalf("treedb.Open: %v", err)
	}
	defer func() { _ = owner.Close() }()
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		b.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := collections.NewCollectionManager(backend)
	conn := NewConnector(mgr)
	db := stdsql.OpenDB(conn)
	defer func() { _ = db.Close() }()

	if _, err := db.ExecContext(ctx, `CREATE TABLE b_acc (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL) ENGINE = document WITH (document_format = 'bson')`); err != nil {
		b.Fatalf("CREATE TABLE: %v", err)
	}
	const nRows = 256
	ids := make([][]byte, 0, nRows)
	for i := 1; i <= nRows; i++ {
		if _, err := db.ExecContext(ctx, fmt.Sprintf(`INSERT INTO b_acc (id, balance) VALUES (%d, %d)`, i, 1000000)); err != nil {
			b.Fatalf("INSERT %d: %v", i, err)
		}
		ids = append(ids, encodeInt64PKID(int64(i)))
	}
	col, err := mgr.OpenCollection("b_acc")
	if err != nil {
		b.Fatalf("OpenCollection: %v", err)
	}
	b.Run("include_doc", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			tbl, err := loadCollectionRowsByIDsWithOptions(ctx, col, nil, nil, "b_acc", "b_acc", ids, newMemBudget(query.QueryOptions{}), true)
			if err != nil {
				b.Fatal(err)
			}
			tbl.releaseOwnedSlab()
			tbl.releaseOwnedIDChunks()
		}
	})
	b.Run("omit_doc", func(b *testing.B) {
		omitCtx := withMultiDMLOmitDoc(ctx)
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			tbl, err := loadCollectionRowsByIDsWithOptions(omitCtx, col, nil, nil, "b_acc", "b_acc", ids, newMemBudget(query.QueryOptions{}), false)
			if err != nil {
				b.Fatal(err)
			}
			tbl.releaseOwnedSlab()
			tbl.releaseOwnedIDChunks()
		}
	})
}
