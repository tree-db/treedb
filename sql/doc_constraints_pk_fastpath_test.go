package sql

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/query"
)

func openDocPKTestDB(t *testing.T) (*stdsql.DB, *Connector, func()) {
	t.Helper()
	opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, t.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		_ = owner.Close()
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := collections.NewCollectionManager(backend)
	conn := NewConnector(mgr)
	db := stdsql.OpenDB(conn)
	return db, conn, func() {
		_ = db.Close()
		_ = mgr.Close()
		_ = owner.Close()
	}
}

type docPKTestFormat struct {
	name    string
	withOpt string
	docFmt  collections.DocumentFormat
}

var docPKTestFormats = []docPKTestFormat{
	{name: "template_v1", withOpt: "", docFmt: collections.DocumentFormatTemplateV1},
	{name: "json", withOpt: " WITH (document_format = 'json')", docFmt: collections.DocumentFormatJSON},
	{name: "bson", withOpt: " WITH (document_format = 'bson')", docFmt: collections.DocumentFormatBSON},
}

func assertDocSQLState(t *testing.T, err error, want string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected SQLSTATE %s error, got nil", want)
	}
	var se *SQLStateError
	if !errors.As(err, &se) {
		t.Fatalf("expected SQLStateError(%s), got %T: %v", want, err, err)
	}
	if se.Code != want {
		t.Fatalf("SQLSTATE = %s, want %s (err=%v)", se.Code, want, err)
	}
}

func TestDocConstraintsOrderedPKFastPaths(t *testing.T) {
	for _, fm := range docPKTestFormats {
		t.Run(fm.name, func(t *testing.T) {
			db, conn, cleanup := openDocPKTestDB(t)
			defer cleanup()
			ctx := context.Background()

			ddl := fmt.Sprintf(`CREATE TABLE accounts (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL, code TEXT UNIQUE) ENGINE = document%s`, fm.withOpt)
			if _, err := db.ExecContext(ctx, ddl); err != nil {
				t.Fatalf("CREATE TABLE accounts: %v", err)
			}
			col, err := conn.mgr.OpenCollection("accounts")
			if err != nil {
				t.Fatalf("OpenCollection accounts: %v", err)
			}
			meta := col.Meta()
			if meta.Options.DocumentConstraints == nil || !meta.Options.DocumentConstraints.OrderedPrimaryKeyIDs {
				t.Fatalf("expected DocumentConstraints.OrderedPrimaryKeyIDs=true, got %+v", meta.Options.DocumentConstraints)
			}
			if got := col.StorageLayoutSummary().DocumentFormat; got != fm.docFmt {
				t.Fatalf("document_format = %q, want %q", got, fm.docFmt)
			}
			if pkCol, ok := orderedPrimaryKeyColumn(meta); !ok || pkCol.Name != "id" {
				t.Fatalf("orderedPrimaryKeyColumn = (%+v, %v), want id", pkCol, ok)
			}

			var insVals []string
			for i := 1; i <= 50; i++ {
				insVals = append(insVals, fmt.Sprintf("(%d, %d, 'c-%03d')", i, int64(i)*100, i))
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO accounts (id, balance, code) VALUES `+strings.Join(insVals, ", ")); err != nil {
				t.Fatalf("INSERT accounts: %v", err)
			}

			// 1. Transactional SELECT ... WHERE id = $1 and WHERE id IN ($1, $2) elide filter.
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("BeginTx: %v", err)
			}
			beforeElide := txPKFilterElidedHits.Load()
			var bal int64
			if err := tx.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = $1`, int64(7)).Scan(&bal); err != nil {
				_ = tx.Rollback()
				t.Fatalf("tx SELECT point id=7: %v", err)
			}
			if bal != 700 {
				_ = tx.Rollback()
				t.Fatalf("tx SELECT point id=7 balance=%d, want 700", bal)
			}
			if got := txPKFilterElidedHits.Load() - beforeElide; got != 1 {
				_ = tx.Rollback()
				t.Fatalf("txPKFilterElidedHits delta on point SELECT = %d, want 1", got)
			}

			// Non-matching point SELECT also elides filter and returns ErrNoRows.
			beforeElide = txPKFilterElidedHits.Load()
			if err := tx.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = $1`, int64(999)).Scan(&bal); !errors.Is(err, stdsql.ErrNoRows) {
				_ = tx.Rollback()
				t.Fatalf("tx SELECT missing id=999 err=%v, want ErrNoRows", err)
			}
			if got := txPKFilterElidedHits.Load() - beforeElide; got != 1 {
				_ = tx.Rollback()
				t.Fatalf("txPKFilterElidedHits delta on missing point SELECT = %d, want 1", got)
			}

			// IN with ORDER BY, duplicates, NULL, and non-matching ID.
			beforeElide = txPKFilterElidedHits.Load()
			beforeIn := txPKInPointFastPathHits.Load()
			rows, err := tx.QueryContext(ctx, `SELECT id, balance FROM accounts WHERE id IN (30, 5, 30, 999, NULL, 12) ORDER BY id`)
			if err != nil {
				_ = tx.Rollback()
				t.Fatalf("tx SELECT IN: %v", err)
			}
			var gotIDs, gotBals []int64
			for rows.Next() {
				var id, b int64
				if err := rows.Scan(&id, &b); err != nil {
					_ = rows.Close()
					_ = tx.Rollback()
					t.Fatalf("scan IN row: %v", err)
				}
				gotIDs = append(gotIDs, id)
				gotBals = append(gotBals, b)
			}
			if err := rows.Close(); err != nil {
				_ = tx.Rollback()
				t.Fatalf("rows.Close: %v", err)
			}
			if got := txPKFilterElidedHits.Load() - beforeElide; got != 1 {
				_ = tx.Rollback()
				t.Fatalf("txPKFilterElidedHits delta on IN SELECT = %d, want 1", got)
			}
			if got := txPKInPointFastPathHits.Load() - beforeIn; got != 1 {
				_ = tx.Rollback()
				t.Fatalf("txPKInPointFastPathHits delta on IN SELECT = %d, want 1", got)
			}
			wantIDs := []int64{5, 12, 30}
			wantBals := []int64{500, 1200, 3000}
			if fmt.Sprint(gotIDs) != fmt.Sprint(wantIDs) || fmt.Sprint(gotBals) != fmt.Sprint(wantBals) {
				_ = tx.Rollback()
				t.Fatalf("IN rows = (%v, %v), want (%v, %v)", gotIDs, gotBals, wantIDs, wantBals)
			}

			// 2. Transactional UPDATE ... WHERE id = $1 and DELETE ... WHERE id = $1.
			if res, err := tx.ExecContext(ctx, `UPDATE accounts SET balance = balance + 50 WHERE id = $1`, int64(7)); err != nil {
				_ = tx.Rollback()
				t.Fatalf("tx UPDATE id=7: %v", err)
			} else if n, _ := res.RowsAffected(); n != 1 {
				_ = tx.Rollback()
				t.Fatalf("tx UPDATE id=7 rows=%d, want 1", n)
			}
			if err := tx.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = $1`, int64(7)).Scan(&bal); err != nil || bal != 750 {
				_ = tx.Rollback()
				t.Fatalf("tx SELECT after UPDATE id=7: bal=%d err=%v, want 750", bal, err)
			}
			if res, err := tx.ExecContext(ctx, `DELETE FROM accounts WHERE id = $1`, int64(50)); err != nil {
				_ = tx.Rollback()
				t.Fatalf("tx DELETE id=50: %v", err)
			} else if n, _ := res.RowsAffected(); n != 1 {
				_ = tx.Rollback()
				t.Fatalf("tx DELETE id=50 rows=%d, want 1", n)
			}
			if err := tx.Commit(); err != nil {
				t.Fatalf("tx.Commit: %v", err)
			}

			// Verify helper extraction directly for DocumentConstraints.
			parsedStmt, err := Parse(`UPDATE accounts SET balance = 1 WHERE id = $1`)
			if err != nil {
				t.Fatalf("Parse: %v", err)
			}
			updStmt := parsedStmt.(*UpdateStmt)
			var pkBuf [16]byte
			pid, ok, err := extractPointIDPredicateForMetaInto(updStmt.Where, []ParamValue{{Val: query.Int64Value(7)}}, meta, "accounts", "", &pkBuf)
			if err != nil || !ok || !bytes.Equal(pid, encodeInt64PKID(7)) {
				t.Fatalf("extractPointIDPredicateForMetaInto = (%x, %v, %v), want %x", pid, ok, err, encodeInt64PKID(7))
			}

			// 3. Autocommit UPDATE / DELETE / RETURNING point paths.
			var retBal int64
			if err := db.QueryRowContext(ctx, `UPDATE accounts SET balance = balance + 25 WHERE id = $1 RETURNING balance`, int64(7)).Scan(&retBal); err != nil || retBal != 775 {
				t.Fatalf("UPDATE RETURNING id=7: got %d err=%v, want 775", retBal, err)
			}
			if err := db.QueryRowContext(ctx, `DELETE FROM accounts WHERE id = $1 RETURNING balance`, int64(49)).Scan(&retBal); err != nil || retBal != 4900 {
				t.Fatalf("DELETE RETURNING id=49: got %d err=%v, want 4900", retBal, err)
			}
			if res, err := db.ExecContext(ctx, `DELETE FROM accounts WHERE id = $1`, int64(48)); err != nil {
				t.Fatalf("autocommit DELETE id=48: %v", err)
			} else if n, _ := res.RowsAffected(); n != 1 {
				t.Fatalf("autocommit DELETE id=48 rows=%d, want 1", n)
			}

			// 4. UPDATE ... FROM (VALUES ...) AS v(id, delta) fast path (autocommit + tx).
			beforeMulti := multiDMLPointFastPathHits.Load()
			res, err := db.ExecContext(ctx, `
				UPDATE accounts
				SET balance = balance + v.delta
				FROM (VALUES (1, -50), (2, 50), (999, 100), (NULL, 77)) AS v(id, delta)
				WHERE accounts.id = v.id`)
			if err != nil {
				t.Fatalf("autocommit UPDATE FROM: %v", err)
			}
			if n, _ := res.RowsAffected(); n != 2 {
				t.Fatalf("autocommit UPDATE FROM rows=%d, want 2", n)
			}
			if got := multiDMLPointFastPathHits.Load() - beforeMulti; got != 1 {
				t.Fatalf("multiDMLPointFastPathHits delta (autocommit) = %d, want 1", got)
			}
			var b1, b2 int64
			if err := db.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 1`).Scan(&b1); err != nil || b1 != 50 {
				t.Fatalf("after autocommit UPDATE FROM id=1: %d err=%v, want 50", b1, err)
			}
			if err := db.QueryRowContext(ctx, `SELECT balance FROM accounts WHERE id = 2`).Scan(&b2); err != nil || b2 != 250 {
				t.Fatalf("after autocommit UPDATE FROM id=2: %d err=%v, want 250", b2, err)
			}

			// Duplicate key in VALUES: ensure parity with full scan (no silent error).
			beforeMulti = multiDMLPointFastPathHits.Load()
			if _, err := db.ExecContext(ctx, `
				UPDATE accounts
				SET balance = balance + v.delta
				FROM (VALUES (3, 10), (3, 20), (4, 5)) AS v(id, delta)
				WHERE accounts.id = v.id`); err != nil {
				t.Fatalf("duplicate-key UPDATE FROM: %v", err)
			}
			if got := multiDMLPointFastPathHits.Load() - beforeMulti; got != 1 {
				t.Fatalf("multiDMLPointFastPathHits delta (dup VALUES) = %d, want 1", got)
			}

			// Explicit transaction UPDATE ... FROM.
			tx2, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("BeginTx tx2: %v", err)
			}
			beforeMulti = multiDMLPointFastPathHits.Load()
			if res, err := tx2.ExecContext(ctx, `
				UPDATE accounts
				SET balance = balance + v.delta
				FROM (VALUES (10, -25), (11, 25), (9999, 1)) AS v(id, delta)
				WHERE accounts.id = v.id`); err != nil {
				_ = tx2.Rollback()
				t.Fatalf("tx2 UPDATE FROM: %v", err)
			} else if n, _ := res.RowsAffected(); n != 2 {
				_ = tx2.Rollback()
				t.Fatalf("tx2 UPDATE FROM rows=%d, want 2", n)
			}
			if got := multiDMLPointFastPathHits.Load() - beforeMulti; got != 1 {
				_ = tx2.Rollback()
				t.Fatalf("multiDMLPointFastPathHits delta (tx) = %d, want 1", got)
			}
			if err := tx2.Commit(); err != nil {
				t.Fatalf("tx2.Commit: %v", err)
			}

			// 5. NOT NULL (23502) and UNIQUE (ErrUniqueIndexConflict) remain enforced.
			_, err = db.ExecContext(ctx, `UPDATE accounts SET balance = NULL WHERE id = 1`)
			assertDocSQLState(t, err, "23502")
			_, err = db.ExecContext(ctx, `UPDATE accounts SET balance = NULL FROM (VALUES (1)) AS v(id) WHERE accounts.id = v.id`)
			assertDocSQLState(t, err, "23502")
			_, err = db.ExecContext(ctx, `UPDATE accounts SET code = 'c-002' WHERE id = 1`)
			if !errors.Is(err, collections.ErrUniqueIndexConflict) {
				t.Fatalf("UPDATE duplicate unique key err = %v, want ErrUniqueIndexConflict", err)
			}
			_, err = db.ExecContext(ctx, `UPDATE accounts SET code = 'c-002' FROM (VALUES (1)) AS v(id) WHERE accounts.id = v.id`)
			if !errors.Is(err, collections.ErrUniqueIndexConflict) {
				t.Fatalf("UPDATE FROM duplicate unique key err = %v, want ErrUniqueIndexConflict", err)
			}
		})
	}
}

func TestDocConstraintsOrderedPKTypesAndGuards(t *testing.T) {
	for _, fm := range docPKTestFormats {
		t.Run(fm.name, func(t *testing.T) {
			db, conn, cleanup := openDocPKTestDB(t)
			defer cleanup()
			ctx := context.Background()

			// INT64 and UINT64 boundary / overflow checks.
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE t_i64 (id BIGINT PRIMARY KEY, v BIGINT NOT NULL) ENGINE = document%s`, fm.withOpt)); err != nil {
				t.Fatalf("CREATE t_i64: %v", err)
			}
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`INSERT INTO t_i64 (id, v) VALUES (%d, 1), (%d, 2)`, int64(math.MinInt64), int64(math.MaxInt64))); err != nil {
				t.Fatalf("INSERT t_i64: %v", err)
			}
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("BeginTx: %v", err)
			}
			var v int64
			before := txPKFilterElidedHits.Load()
			if err := tx.QueryRowContext(ctx, `SELECT v FROM t_i64 WHERE id = $1`, int64(math.MinInt64)).Scan(&v); err != nil || v != 1 {
				_ = tx.Rollback()
				t.Fatalf("t_i64 min: v=%d err=%v, want 1", v, err)
			}
			if err := tx.QueryRowContext(ctx, fmt.Sprintf(`SELECT v FROM t_i64 WHERE id = %d`, uint64(math.MaxInt64)+1)).Scan(&v); !errors.Is(err, stdsql.ErrNoRows) {
				_ = tx.Rollback()
				t.Fatalf("t_i64 overflow lookup err=%v, want ErrNoRows", err)
			}
			if got := txPKFilterElidedHits.Load() - before; got < 1 {
				_ = tx.Rollback()
				t.Fatalf("expected txPKFilterElidedHits >= 1 for t_i64, got %d", got)
			}
			_ = tx.Rollback()

			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE t_u64 (id UBIGINT PRIMARY KEY, v BIGINT NOT NULL) ENGINE = document%s`, fm.withOpt)); err != nil {
				t.Fatalf("CREATE t_u64: %v", err)
			}
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`INSERT INTO t_u64 (id, v) VALUES (0, 10), (%d, 20)`, uint64(math.MaxUint64))); err != nil {
				t.Fatalf("INSERT t_u64: %v", err)
			}
			tx, err = db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("BeginTx u64: %v", err)
			}
			if err := tx.QueryRowContext(ctx, fmt.Sprintf(`SELECT v FROM t_u64 WHERE id = %d`, uint64(math.MaxUint64))).Scan(&v); err != nil || v != 20 {
				_ = tx.Rollback()
				t.Fatalf("t_u64 max: v=%d err=%v, want 20", v, err)
			}
			if err := tx.QueryRowContext(ctx, `SELECT v FROM t_u64 WHERE id = $1`, int64(-1)).Scan(&v); !errors.Is(err, stdsql.ErrNoRows) {
				_ = tx.Rollback()
				t.Fatalf("t_u64 negative lookup err=%v, want ErrNoRows", err)
			}
			_ = tx.Rollback()

			// BIGSERIAL PK.
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE t_ser (id BIGSERIAL PRIMARY KEY, label TEXT NOT NULL) ENGINE = document%s`, fm.withOpt)); err != nil {
				t.Fatalf("CREATE t_ser: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO t_ser (label) VALUES ('a'), ('b')`); err != nil {
				t.Fatalf("INSERT t_ser: %v", err)
			}
			tx, err = db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("BeginTx ser: %v", err)
			}
			before = txPKFilterElidedHits.Load()
			var lbl string
			if err := tx.QueryRowContext(ctx, `SELECT label FROM t_ser WHERE id = $1`, int64(2)).Scan(&lbl); err != nil || lbl != "b" {
				_ = tx.Rollback()
				t.Fatalf("t_ser id=2: lbl=%q err=%v, want b", lbl, err)
			}
			if got := txPKFilterElidedHits.Load() - before; got != 1 {
				_ = tx.Rollback()
				t.Fatalf("t_ser txPKFilterElidedHits delta = %d, want 1", got)
			}
			_ = tx.Rollback()

			// FLOAT64 PK must FAIL CLOSED for filter elision.
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE t_f64 (id DOUBLE PRECISION PRIMARY KEY, v INT NOT NULL) ENGINE = document%s`, fm.withOpt)); err != nil {
				t.Fatalf("CREATE t_f64: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO t_f64 (id, v) VALUES (1.5, 11), (9223372036854775808.0, 22)`); err != nil {
				t.Fatalf("INSERT t_f64: %v", err)
			}
			f64Col, err := conn.mgr.OpenCollection("t_f64")
			if err != nil {
				t.Fatalf("OpenCollection t_f64: %v", err)
			}
			f64Sel := &SelectStmt{
				From:  TableRef{Name: "t_f64"},
				Where: &BinaryExpr{Op: query.OpEq, Left: &IdentExpr{Parts: []string{"id"}}, Right: &LiteralExpr{Val: query.Float64Value(1.5)}},
			}
			f64Plan := query.QueryPlan{
				Filter: query.Eq(query.Field("id"), query.Lit(query.Float64Value(1.5))),
			}
			if canElideExactPKFilterForMeta(f64Sel, f64Plan, f64Col, conn.mgr, f64Col.Meta(), true, false) {
				t.Fatalf("FLOAT64 DocumentConstraints PK MUST fail closed in canElideExactPKFilterForMeta")
			}
			tx, err = db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("BeginTx f64: %v", err)
			}
			before = txPKFilterElidedHits.Load()
			if err := tx.QueryRowContext(ctx, `SELECT v FROM t_f64 WHERE id = $1`, int64(math.MaxInt64)).Scan(&v); !errors.Is(err, stdsql.ErrNoRows) {
				_ = tx.Rollback()
				t.Fatalf("t_f64 MaxInt64 vs 2^63 err=%v, want ErrNoRows", err)
			}
			if got := txPKFilterElidedHits.Load() - before; got != 0 {
				_ = tx.Rollback()
				t.Fatalf("FLOAT64 PK MUST NOT increment txPKFilterElidedHits, got delta=%d", got)
			}
			_ = tx.Rollback()

			// TEXT and BYTEA PKs.
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE t_txt (id TEXT PRIMARY KEY, bal BIGINT NOT NULL) ENGINE = document%s`, fm.withOpt)); err != nil {
				t.Fatalf("CREATE t_txt: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO t_txt (id, bal) VALUES ('alpha', 100), ('beta', 200)`); err != nil {
				t.Fatalf("INSERT t_txt: %v", err)
			}
			beforeMulti := multiDMLPointFastPathHits.Load()
			if _, err := db.ExecContext(ctx, `UPDATE t_txt SET bal = bal + v.d FROM (VALUES ('alpha', 10), ('missing', 99)) AS v(id, d) WHERE t_txt.id = v.id`); err != nil {
				t.Fatalf("UPDATE FROM t_txt: %v", err)
			}
			if got := multiDMLPointFastPathHits.Load() - beforeMulti; got != 1 {
				t.Fatalf("t_txt multiDMLPointFastPathHits delta = %d, want 1", got)
			}
			if err := db.QueryRowContext(ctx, `SELECT bal FROM t_txt WHERE id = 'alpha'`).Scan(&v); err != nil || v != 110 {
				t.Fatalf("t_txt alpha=%d err=%v, want 110", v, err)
			}

			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE t_bin (id BYTEA PRIMARY KEY, bal BIGINT NOT NULL) ENGINE = document%s`, fm.withOpt)); err != nil {
				t.Fatalf("CREATE t_bin: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO t_bin (id, bal) VALUES ($1, 300), ($2, 400)`, []byte{0x01, 0x02}, []byte{0x03, 0x04}); err != nil {
				t.Fatalf("INSERT t_bin: %v", err)
			}
			tx, err = db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("BeginTx bin: %v", err)
			}
			before = txPKFilterElidedHits.Load()
			if err := tx.QueryRowContext(ctx, `SELECT bal FROM t_bin WHERE id = $1`, []byte{0x01, 0x02}).Scan(&v); err != nil || v != 300 {
				_ = tx.Rollback()
				t.Fatalf("t_bin lookup: %d err=%v, want 300", v, err)
			}
			if got := txPKFilterElidedHits.Load() - before; got != 1 {
				_ = tx.Rollback()
				t.Fatalf("t_bin txPKFilterElidedHits delta = %d, want 1", got)
			}
			_ = tx.Rollback()

			// JSONB column inside DocumentConstraints: "123" vs 123 preserved & memTable metadata parity.
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE t_jsonb (id BIGINT PRIMARY KEY, payload JSONB NOT NULL, balance BIGINT NOT NULL) ENGINE = document%s`, fm.withOpt)); err != nil {
				t.Fatalf("CREATE t_jsonb: %v", err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO t_jsonb (id, payload, balance) VALUES (1, '"123"'::jsonb, 10), (2, '123'::jsonb, 20)`); err != nil {
				t.Fatalf("INSERT t_jsonb: %v", err)
			}
			jCol, err := conn.mgr.OpenCollection("t_jsonb")
			if err != nil {
				t.Fatalf("OpenCollection t_jsonb: %v", err)
			}
			jTbl, err := loadCollectionRowsByIDsWithOptions(ctx, jCol, nil, nil, "t_jsonb", "t", [][]byte{encodeInt64PKID(1), encodeInt64PKID(2)}, newMemBudget(query.QueryOptions{}), false)
			if err != nil {
				t.Fatalf("loadCollectionRowsByIDsWithOptions t_jsonb: %v", err)
			}
			pSlot := jTbl.colIndex["payload"]
			if !jTbl.isJSONB(pSlot) || !jTbl.isDecodedJSON(pSlot) {
				t.Fatalf("expected payload slot=%d to have isJSONB=true and isDecodedJSON=true (dbTypes=%v, asJSONBCols=%v)", pSlot, jTbl.dbTypes, jTbl.asJSONBCols)
			}
			if len(jTbl.rows) != 2 {
				t.Fatalf("t_jsonb loaded rows=%d, want 2", len(jTbl.rows))
			}
			if jTbl.rows[0][pSlot].Kind != query.KindString || jTbl.rows[0][pSlot].AsString() != "123" {
				t.Fatalf("t_jsonb row 1 payload = %+v, want string \"123\"", jTbl.rows[0][pSlot])
			}
			if jTbl.rows[1][pSlot].Kind != query.KindInt64 || jTbl.rows[1][pSlot].I64 != 123 {
				t.Fatalf("t_jsonb row 2 payload = %+v, want int64 123", jTbl.rows[1][pSlot])
			}

			// RLS-enabled collection MUST fail closed in canElideExactPKFilterForMeta.
			rlsColName := "t_rls_doc"
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE %s (id BIGINT PRIMARY KEY, grp TEXT NOT NULL, val INT NOT NULL) ENGINE = document%s`, rlsColName, fm.withOpt)); err != nil {
				t.Fatalf("CREATE %s: %v", rlsColName, err)
			}
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`INSERT INTO %s (id, grp, val) VALUES (1, 'a', 10), (2, 'b', 20)`, rlsColName)); err != nil {
				t.Fatalf("INSERT %s: %v", rlsColName, err)
			}
			rlsCol, err := conn.mgr.OpenCollection(rlsColName)
			if err != nil {
				t.Fatalf("OpenCollection %s: %v", rlsColName, err)
			}
			rlsCol.SetRLSPolicy(collections.RLSPolicy{Enabled: true, TenantField: "grp"})
			rlsSel := &SelectStmt{
				From:  TableRef{Name: rlsColName},
				Where: &BinaryExpr{Op: query.OpEq, Left: &IdentExpr{Parts: []string{"id"}}, Right: &LiteralExpr{Val: query.Int64Value(1)}},
			}
			rlsPlan := query.QueryPlan{
				Filter: query.Eq(query.Field("id"), query.Lit(query.Int64Value(1))),
			}
			if canElideExactPKFilterForMeta(rlsSel, rlsPlan, rlsCol, conn.mgr, rlsCol.Meta(), true, false) {
				t.Fatalf("RLS-enabled DocumentConstraints table MUST NOT elide exact PK filter")
			}
			if canElideExactPKFilterForMeta(rlsSel, rlsPlan, nil, conn.mgr, rlsCol.Meta(), true, false) {
				t.Fatalf("RLS-enabled DocumentConstraints table (nil col) MUST NOT elide via mgr fallback")
			}
		})
	}
}

func TestDocConstraints5KTransferConservation(t *testing.T) {
	for _, fm := range docPKTestFormats {
		t.Run(fm.name, func(t *testing.T) {
			db, _, cleanup := openDocPKTestDB(t)
			defer cleanup()
			ctx := context.Background()

			const (
				numAccounts  = 5000
				initBalance  = 1000
				numTransfers = 200
			)
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE accounts (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL) ENGINE = document%s`, fm.withOpt)); err != nil {
				t.Fatalf("CREATE accounts: %v", err)
			}
			for start := 1; start <= numAccounts; start += 500 {
				var sb strings.Builder
				sb.WriteString(`INSERT INTO accounts (id, balance) VALUES `)
				end := start + 500
				if end > numAccounts+1 {
					end = numAccounts + 1
				}
				for i := start; i < end; i++ {
					if i > start {
						sb.WriteByte(',')
					}
					fmt.Fprintf(&sb, "(%d,%d)", i, initBalance)
				}
				if _, err := db.ExecContext(ctx, sb.String()); err != nil {
					t.Fatalf("INSERT accounts [%d..%d): %v", start, end, err)
				}
			}

			// Disjoint 200 transfers (400 distinct accounts) preserve exact SUM(balance).
			var sb strings.Builder
			sb.WriteString(`UPDATE accounts SET balance = balance + v.delta FROM (VALUES `)
			for i := 0; i < numTransfers; i++ {
				if i > 0 {
					sb.WriteByte(',')
				}
				fromID := i + 1
				toID := numTransfers + i + 1
				amt := int64(i%17 + 1)
				fmt.Fprintf(&sb, "(%d,%d),(%d,%d)", fromID, -amt, toID, amt)
			}
			sb.WriteString(`) AS v(id, delta) WHERE accounts.id = v.id`)

			beforeMulti := multiDMLPointFastPathHits.Load()
			beforeRebase := sqlReadCommittedDeltaRebaseBatchHits.Load()
			if _, err := db.ExecContext(ctx, sb.String()); err != nil {
				t.Fatalf("batch UPDATE FROM: %v", err)
			}
			// After #2437 + #2431, autocommit UPDATE ... FROM on native backends
			// runs inside an MVCC READ COMMITTED transaction and dispatches
			// disjoint pure-PK JSON/TemplateV1 VALUES updates through the W40-1
			// direct-values rebase batch fast path (while bson falls through to
			// multiDMLPointFastPathHits).
			if fm.name == "bson" {
				if got := multiDMLPointFastPathHits.Load() - beforeMulti; got != 1 {
					t.Fatalf("multiDMLPointFastPathHits delta = %d, want 1", got)
				}
			} else {
				if got := multiDMLPointFastPathHits.Load() - beforeMulti; got != 0 {
					t.Fatalf("multiDMLPointFastPathHits delta = %d, want 0", got)
				}
				if got := sqlReadCommittedDeltaRebaseBatchHits.Load() - beforeRebase; got != 1 {
					t.Fatalf("sqlReadCommittedDeltaRebaseBatchHits delta = %d, want 1", got)
				}
			}

			var totalBal int64
			if err := db.QueryRowContext(ctx, `SELECT SUM(balance) FROM accounts`).Scan(&totalBal); err != nil {
				t.Fatalf("SELECT SUM(balance): %v", err)
			}
			const wantSum = int64(numAccounts * initBalance)
			if totalBal != wantSum {
				t.Fatalf("SUM(balance) = %d, want %d (conservation violated)", totalBal, wantSum)
			}

			// Overlapping duplicate-key VALUES batch matches ENGINE = row parity.
			if _, err := db.ExecContext(ctx, `CREATE TABLE accounts_ref (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL) ENGINE = row`); err != nil {
				t.Fatalf("CREATE accounts_ref: %v", err)
			}
			for start := 1; start <= numAccounts; start += 500 {
				var rsb strings.Builder
				rsb.WriteString(`INSERT INTO accounts_ref (id, balance) VALUES `)
				end := start + 500
				if end > numAccounts+1 {
					end = numAccounts + 1
				}
				for i := start; i < end; i++ {
					if i > start {
						rsb.WriteByte(',')
					}
					fmt.Fprintf(&rsb, "(%d,%d)", i, initBalance)
				}
				if _, err := db.ExecContext(ctx, rsb.String()); err != nil {
					t.Fatalf("INSERT accounts_ref [%d..%d): %v", start, end, err)
				}
			}
			buildOverlap := func(tbl string) string {
				var osb strings.Builder
				fmt.Fprintf(&osb, `UPDATE %s SET balance = balance + v.delta FROM (VALUES `, tbl)
				for i := 0; i < numTransfers; i++ {
					if i > 0 {
						osb.WriteByte(',')
					}
					fromID := (i*7)%numAccounts + 1
					toID := (i*13+1)%numAccounts + 1
					if fromID == toID {
						toID = toID%numAccounts + 1
					}
					amt := int64(i%17 + 1)
					fmt.Fprintf(&osb, "(%d,%d),(%d,%d)", fromID, -amt, toID, amt)
				}
				fmt.Fprintf(&osb, `) AS v(id, delta) WHERE %s.id = v.id`, tbl)
				return osb.String()
			}
			if _, err := db.ExecContext(ctx, buildOverlap("accounts")); err != nil {
				t.Fatalf("overlap UPDATE FROM accounts: %v", err)
			}
			if _, err := db.ExecContext(ctx, buildOverlap("accounts_ref")); err != nil {
				t.Fatalf("overlap UPDATE FROM accounts_ref: %v", err)
			}
			var docSum, refSum int64
			if err := db.QueryRowContext(ctx, `SELECT SUM(balance) FROM accounts`).Scan(&docSum); err != nil {
				t.Fatalf("SELECT SUM(balance) doc overlap: %v", err)
			}
			if err := db.QueryRowContext(ctx, `SELECT SUM(balance) FROM accounts_ref`).Scan(&refSum); err != nil {
				t.Fatalf("SELECT SUM(balance) ref overlap: %v", err)
			}
			if docSum != refSum {
				t.Fatalf("overlap SUM(balance) doc=%d != ref=%d", docSum, refSum)
			}
		})
	}
}
