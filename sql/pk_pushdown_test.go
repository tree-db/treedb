package sql_test

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"strings"
	"testing"
	"unicode/utf8"

	"treedb.dev/collections"
	"treedb.dev/query"
	tdbsql "treedb.dev/sql"
)

func TestEncodeRowPrimaryKeyID_OrderPreservingAndUTF8(t *testing.T) {
	t.Run("int64", func(t *testing.T) {
		col := collections.RowColumnDef{Name: "id", Type: collections.RowColInt64, PrimaryKey: true}
		vals := []int64{math.MinInt64, -100000, -100, -10, -2, -1, 0, 1, 2, 10, 100, 100000, math.MaxInt64}
		var prev []byte
		for i, v := range vals {
			enc, err := tdbsql.EncodeRowPrimaryKeyID(col, collections.RowInt64(v))
			if err != nil {
				t.Fatalf("EncodeRowPrimaryKeyID(%d): %v", v, err)
			}
			if !utf8.Valid(enc) {
				t.Fatalf("encoded int64 %d is not valid UTF-8: %x", v, enc)
			}
			if i > 0 && bytes.Compare(prev, enc) >= 0 {
				t.Fatalf("order violated between %d (%q) and %d (%q)", vals[i-1], string(prev), v, string(enc))
			}
			prev = enc
		}
	})

	t.Run("uint64", func(t *testing.T) {
		col := collections.RowColumnDef{Name: "id", Type: collections.RowColUint64, PrimaryKey: true}
		vals := []uint64{0, 1, 2, 10, 100, math.MaxInt64, math.MaxInt64 + 1, math.MaxUint64}
		var prev []byte
		for i, v := range vals {
			enc, err := tdbsql.EncodeRowPrimaryKeyID(col, collections.RowUint64(v))
			if err != nil {
				t.Fatalf("EncodeRowPrimaryKeyID(%d): %v", v, err)
			}
			if !utf8.Valid(enc) {
				t.Fatalf("encoded uint64 %d is not valid UTF-8: %x", v, enc)
			}
			if i > 0 && bytes.Compare(prev, enc) >= 0 {
				t.Fatalf("order violated between %d (%q) and %d (%q)", vals[i-1], string(prev), v, string(enc))
			}
			prev = enc
		}
	})

	t.Run("float64", func(t *testing.T) {
		col := collections.RowColumnDef{Name: "id", Type: collections.RowColFloat64, PrimaryKey: true}
		negZero, err := tdbsql.EncodeRowPrimaryKeyID(col, collections.RowFloat64(math.Copysign(0, -1)))
		if err != nil {
			t.Fatalf("EncodeRowPrimaryKeyID(-0.0): %v", err)
		}
		posZero, err := tdbsql.EncodeRowPrimaryKeyID(col, collections.RowFloat64(0.0))
		if err != nil {
			t.Fatalf("EncodeRowPrimaryKeyID(+0.0): %v", err)
		}
		if !bytes.Equal(negZero, posZero) {
			t.Fatalf("-0.0 (%q) != +0.0 (%q)", string(negZero), string(posZero))
		}
		vals := []float64{-1e100, -10.5, -2.0, -1.0, -1e-100, 0.0, 1e-100, 1.0, 2.0, 10.5, 1e100}
		var prev []byte
		for i, v := range vals {
			enc, err := tdbsql.EncodeRowPrimaryKeyID(col, collections.RowFloat64(v))
			if err != nil {
				t.Fatalf("EncodeRowPrimaryKeyID(%g): %v", v, err)
			}
			if !utf8.Valid(enc) {
				t.Fatalf("encoded float64 %g is not valid UTF-8: %x", v, enc)
			}
			if i > 0 && bytes.Compare(prev, enc) >= 0 {
				t.Fatalf("order violated between %g (%q) and %g (%q)", vals[i-1], string(prev), v, string(enc))
			}
			prev = enc
		}
	})
}

func TestSQLPrimaryKeyPushdown_SelectRoutesAndSecondaryIndexPreservation(t *testing.T) {
	mgr, cleanup := openNonWALBackendTestManager(t, t.TempDir())
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE items (id BIGINT NOT NULL PRIMARY KEY, bucket BIGINT NOT NULL, payload TEXT NOT NULL) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE items: %v", err)
	}
	if _, err := db.Exec(`CREATE INDEX idx_bucket ON items (bucket, id)`); err != nil {
		t.Fatalf("CREATE INDEX idx_bucket: %v", err)
	}

	const nRows = 512
	for i := -16; i < nRows-16; i++ {
		b := int64(((i % 16) + 16) % 16)
		if _, err := db.Exec(`INSERT INTO items (id, bucket, payload) VALUES ($1, $2, $3)`, int64(i), b, fmt.Sprintf("p_%d", i)); err != nil {
			t.Fatalf("INSERT %d: %v", i, err)
		}
	}

	col, err := mgr.OpenCollection("items")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	ctx := context.Background()

	compileAndExec := func(sqlText string, params ...tdbsql.ParamValue) (*query.QueryResult, query.ExplainPlan) {
		t.Helper()
		stmt, err := tdbsql.Parse(sqlText)
		if err != nil {
			t.Fatalf("Parse(%q): %v", sqlText, err)
		}
		sel, ok := stmt.(*tdbsql.SelectStmt)
		if !ok {
			t.Fatalf("expected SelectStmt for %q", sqlText)
		}
		cs, err := tdbsql.CompileSelect(col, mgr, sel, params, query.QueryOptions{})
		if err != nil {
			t.Fatalf("CompileSelect(%q): %v", sqlText, err)
		}
		exp := cs.Plan.Explain()
		res, err := cs.Plan.Execute(ctx)
		if err != nil {
			t.Fatalf("Execute(%q): %v", sqlText, err)
		}
		return res, exp
	}

	// 1. Point lookup: WHERE id = $1 -> RoutePrimaryKeyRange, PrimaryDocsRead == 1.
	t.Run("point_eq", func(t *testing.T) {
		for _, q := range []string{
			`SELECT id, bucket, payload FROM items WHERE id = $1`,
			`SELECT id, bucket, payload FROM items WHERE $1 = id`,
			`SELECT x.id, x.bucket, x.payload FROM items AS x WHERE x.id = $1`,
			`SELECT id, bucket, payload FROM items WHERE id IN ($1)`,
		} {
			res, exp := compileAndExec(q, tdbsql.ParamValue{Val: query.Int64Value(42)})
			if exp.Route != query.RoutePrimaryKeyRange {
				t.Fatalf("%q: route=%s want %s", q, exp.Route, query.RoutePrimaryKeyRange)
			}
			if res.Stats.PrimaryDocsRead != 1 {
				t.Fatalf("%q: PrimaryDocsRead=%d want 1", q, res.Stats.PrimaryDocsRead)
			}
			if len(res.Rows) != 1 || res.Rows[0].Values[0].I64 != 42 || res.Rows[0].Values[2].AsString() != "p_42" {
				t.Fatalf("%q: unexpected rows %+v", q, res.Rows)
			}
		}
	})

	// 2. Missing key point lookup -> RoutePrimaryKeyRange, PrimaryDocsRead == 0.
	t.Run("point_missing", func(t *testing.T) {
		res, exp := compileAndExec(`SELECT id, bucket, payload FROM items WHERE id = $1`, tdbsql.ParamValue{Val: query.Int64Value(999999)})
		if exp.Route != query.RoutePrimaryKeyRange {
			t.Fatalf("route=%s want %s", exp.Route, query.RoutePrimaryKeyRange)
		}
		if res.Stats.PrimaryDocsRead != 0 || len(res.Rows) != 0 {
			t.Fatalf("got read=%d rows=%d, want 0/0", res.Stats.PrimaryDocsRead, len(res.Rows))
		}
	})

	// 3. Range scan spanning negative -> positive integers with ORDER BY id ASC & DESC.
	t.Run("range_asc_desc_negative_to_positive", func(t *testing.T) {
		resAsc, expAsc := compileAndExec(
			`SELECT id, payload FROM items WHERE id >= $1 AND id < $2 ORDER BY id`,
			tdbsql.ParamValue{Val: query.Int64Value(-3)},
			tdbsql.ParamValue{Val: query.Int64Value(5)},
		)
		if expAsc.Route != query.RoutePrimaryKeyRange {
			t.Fatalf("asc route=%s want %s", expAsc.Route, query.RoutePrimaryKeyRange)
		}
		if resAsc.Stats.PrimaryDocsRead != 8 || len(resAsc.Rows) != 8 {
			t.Fatalf("asc read=%d rows=%d want 8/8", resAsc.Stats.PrimaryDocsRead, len(resAsc.Rows))
		}
		for i := 0; i < 8; i++ {
			want := int64(-3 + i)
			if resAsc.Rows[i].Values[0].I64 != want {
				t.Fatalf("asc row[%d] id=%d want %d", i, resAsc.Rows[i].Values[0].I64, want)
			}
		}

		resDesc, expDesc := compileAndExec(
			`SELECT id, payload FROM items WHERE id BETWEEN $1 AND $2 ORDER BY id DESC`,
			tdbsql.ParamValue{Val: query.Int64Value(-2)},
			tdbsql.ParamValue{Val: query.Int64Value(3)},
		)
		if expDesc.Route != query.RoutePrimaryKeyRange {
			t.Fatalf("desc route=%s want %s", expDesc.Route, query.RoutePrimaryKeyRange)
		}
		if resDesc.Stats.PrimaryDocsRead != 6 || len(resDesc.Rows) != 6 {
			t.Fatalf("desc read=%d rows=%d want 6/6", resDesc.Stats.PrimaryDocsRead, len(resDesc.Rows))
		}
		for i := 0; i < 6; i++ {
			want := int64(3 - i)
			if resDesc.Rows[i].Values[0].I64 != want {
				t.Fatalf("desc row[%d] id=%d want %d", i, resDesc.Rows[i].Values[0].I64, want)
			}
		}
	})

	// 4. Secondary index queries MUST NOT be hijacked by PK range pushdown.
	t.Run("secondary_index_preserved", func(t *testing.T) {
		resKeyOnly, expKeyOnly := compileAndExec(
			`SELECT id, bucket FROM items WHERE bucket = $1 AND id >= $2 AND id < $3 ORDER BY id`,
			tdbsql.ParamValue{Val: query.Int64Value(3)},
			tdbsql.ParamValue{Val: query.Int64Value(0)},
			tdbsql.ParamValue{Val: query.Int64Value(64)},
		)
		if expKeyOnly.Route != query.RouteIndexedRowScan {
			t.Fatalf("secondary_keyonly route=%s want %s", expKeyOnly.Route, query.RouteIndexedRowScan)
		}
		if len(resKeyOnly.Rows) != 4 {
			t.Fatalf("secondary_keyonly rows=%d want 4", len(resKeyOnly.Rows))
		}

		resIdx, expIdx := compileAndExec(
			`SELECT id, bucket, payload FROM items WHERE bucket = $1 AND id >= $2 AND id < $3 ORDER BY id`,
			tdbsql.ParamValue{Val: query.Int64Value(3)},
			tdbsql.ParamValue{Val: query.Int64Value(0)},
			tdbsql.ParamValue{Val: query.Int64Value(64)},
		)
		if expIdx.Route != query.RouteIndexedRowScan {
			t.Fatalf("secondary route=%s want %s", expIdx.Route, query.RouteIndexedRowScan)
		}
		if len(resIdx.Rows) != 4 {
			t.Fatalf("secondary rows=%d want 4", len(resIdx.Rows))
		}

		// Point PK equality + secondary predicate STILL uses RoutePrimaryKeyRange (reads 1 doc!).
		resEqSec, expEqSec := compileAndExec(
			`SELECT id, bucket, payload FROM items WHERE id = $1 AND bucket = $2`,
			tdbsql.ParamValue{Val: query.Int64Value(19)},
			tdbsql.ParamValue{Val: query.Int64Value(3)},
		)
		if expEqSec.Route != query.RoutePrimaryKeyRange {
			t.Fatalf("point+sec route=%s want %s", expEqSec.Route, query.RoutePrimaryKeyRange)
		}
		if resEqSec.Stats.PrimaryDocsRead != 1 || len(resEqSec.Rows) != 1 {
			t.Fatalf("point+sec read=%d rows=%d want 1/1", resEqSec.Stats.PrimaryDocsRead, len(resEqSec.Rows))
		}
	})

	// 5. Edge cases: NULL, non-integer float, string mismatch, empty inverted range.
	t.Run("edge_cases_sql_semantics", func(t *testing.T) {
		var cnt int64
		if err := db.QueryRow(`SELECT COUNT(*) FROM items WHERE id = NULL`).Scan(&cnt); err != nil || cnt != 0 {
			t.Fatalf("WHERE id = NULL: cnt=%d err=%v, want 0/nil", cnt, err)
		}
		if err := db.QueryRow(`SELECT COUNT(*) FROM items WHERE id = 1.5`).Scan(&cnt); err != nil || cnt != 0 {
			t.Fatalf("WHERE id = 1.5: cnt=%d err=%v, want 0/nil", cnt, err)
		}
		if err := db.QueryRow(`SELECT COUNT(*) FROM items WHERE id = 'not-an-int'`).Scan(&cnt); err != nil || cnt != 0 {
			t.Fatalf("WHERE id = 'not-an-int': cnt=%d err=%v, want 0/nil", cnt, err)
		}
		resEmpty, expEmpty := compileAndExec(
			`SELECT id FROM items WHERE id >= $1 AND id < $2`,
			tdbsql.ParamValue{Val: query.Int64Value(50)},
			tdbsql.ParamValue{Val: query.Int64Value(10)},
		)
		if expEmpty.Route != query.RoutePrimaryKeyRange || resEmpty.Stats.PrimaryDocsRead != 0 || len(resEmpty.Rows) != 0 {
			t.Fatalf("empty range: route=%s read=%d rows=%d", expEmpty.Route, resEmpty.Stats.PrimaryDocsRead, len(resEmpty.Rows))
		}
	})
}

func TestSQLPrimaryKeyPushdown_PointUpdateDeleteAndTxn(t *testing.T) {
	mgr, cleanup := openCommandWALTestManager(t, t.TempDir())
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE kv (id BIGINT NOT NULL PRIMARY KEY, bucket BIGINT NOT NULL, val TEXT NOT NULL) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE kv: %v", err)
	}
	for i := int64(-5); i < 20; i++ {
		if _, err := db.Exec(`INSERT INTO kv (id, bucket, val) VALUES ($1, $2, $3)`, i, i%3, fmt.Sprintf("v%d", i)); err != nil {
			t.Fatalf("INSERT %d: %v", i, err)
		}
	}

	// Non-tx point UPDATE by PK.
	res, err := db.Exec(`UPDATE kv SET val = $2 WHERE id = $1`, int64(-2), "updated_neg2")
	if err != nil {
		t.Fatalf("UPDATE id=-2: %v", err)
	}
	if aff, _ := res.RowsAffected(); aff != 1 {
		t.Fatalf("UPDATE id=-2 affected=%d want 1", aff)
	}
	var got string
	if err := db.QueryRow(`SELECT val FROM kv WHERE id = $1`, int64(-2)).Scan(&got); err != nil || got != "updated_neg2" {
		t.Fatalf("SELECT id=-2 got=%q err=%v want updated_neg2", got, err)
	}

	// Residual predicate on UPDATE must still be honored (not skipped by point fast path).
	res, err = db.Exec(`UPDATE kv SET val = 'wrong' WHERE id = $1 AND bucket = 999`, int64(3))
	if err != nil {
		t.Fatalf("UPDATE residual: %v", err)
	}
	if aff, _ := res.RowsAffected(); aff != 0 {
		t.Fatalf("UPDATE residual affected=%d want 0", aff)
	}

	// Non-tx point DELETE by PK (existing and missing).
	res, err = db.Exec(`DELETE FROM kv WHERE id = $1`, int64(-2))
	if err != nil {
		t.Fatalf("DELETE id=-2: %v", err)
	}
	if aff, _ := res.RowsAffected(); aff != 1 {
		t.Fatalf("DELETE id=-2 affected=%d want 1", aff)
	}
	res, err = db.Exec(`DELETE FROM kv WHERE id = $1`, int64(99999))
	if err != nil {
		t.Fatalf("DELETE missing: %v", err)
	}
	if aff, _ := res.RowsAffected(); aff != 0 {
		t.Fatalf("DELETE missing affected=%d want 0", aff)
	}

	// Transactional point SELECT / UPDATE / DELETE with RYOW on _id.
	if _, err := db.Exec(`CREATE TABLE kv_tx WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE TABLE kv_tx: %v", err)
	}
	for i := int64(1); i <= 10; i++ {
		if _, err := db.Exec(`INSERT INTO kv_tx (_id, val) VALUES ($1, $2)`, fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i)); err != nil {
			t.Fatalf("INSERT kv_tx %d: %v", i, err)
		}
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	if err := tx.QueryRow(`SELECT val FROM kv_tx WHERE _id = $1`, "k5").Scan(&got); err != nil || got != "v5" {
		t.Fatalf("tx SELECT _id=k5 got=%q err=%v want v5", got, err)
	}
	if _, err := tx.Exec(`UPDATE kv_tx SET val = $2 WHERE _id = $1`, "k5", "tx_v5"); err != nil {
		t.Fatalf("tx UPDATE _id=k5: %v", err)
	}
	if err := tx.QueryRow(`SELECT val FROM kv_tx WHERE _id = $1`, "k5").Scan(&got); err != nil || got != "tx_v5" {
		t.Fatalf("tx RYOW SELECT _id=k5 got=%q err=%v want tx_v5", got, err)
	}
	if res, err := tx.Exec(`DELETE FROM kv_tx WHERE _id = $1`, "k6"); err != nil {
		t.Fatalf("tx DELETE _id=k6: %v", err)
	} else if aff, _ := res.RowsAffected(); aff != 1 {
		t.Fatalf("tx DELETE _id=k6 affected=%d want 1", aff)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	if err := db.QueryRow(`SELECT val FROM kv_tx WHERE _id = $1`, "k5").Scan(&got); err != nil || got != "tx_v5" {
		t.Fatalf("post-commit SELECT _id=k5 got=%q err=%v want tx_v5", got, err)
	}
	var cnt int64
	if err := db.QueryRow(`SELECT COUNT(*) FROM kv_tx WHERE _id = $1`, "k6").Scan(&cnt); err != nil || cnt != 0 {
		t.Fatalf("post-commit SELECT _id=k6 cnt=%d err=%v want 0", cnt, err)
	}
}

func TestSQLPrimaryKeyPushdown_ReopenPersistenceAndNativeContract(t *testing.T) {
	// 1. Close + reopen persistence for encoded numeric PKs and pushdown routes.
	t.Run("reopen_persistence", func(t *testing.T) {
		dir := t.TempDir()
		mgr1, cleanup1 := openNonWALBackendTestManager(t, dir)
		db1 := tdbsql.OpenDB(mgr1)
		if _, err := db1.Exec(`CREATE TABLE persist_pk (id BIGINT NOT NULL PRIMARY KEY, val TEXT NOT NULL) ENGINE = row`); err != nil {
			t.Fatalf("CREATE TABLE persist_pk: %v", err)
		}
		for _, id := range []int64{math.MinInt64, -100, -2, -1, 0, 1, 2, 10, 100, math.MaxInt64} {
			if _, err := db1.Exec(`INSERT INTO persist_pk (id, val) VALUES ($1, $2)`, id, fmt.Sprintf("v_%d", id)); err != nil {
				t.Fatalf("INSERT %d: %v", id, err)
			}
		}
		if err := mgr1.FlushAll(); err != nil {
			t.Fatalf("FlushAll: %v", err)
		}
		if err := db1.Close(); err != nil {
			t.Fatalf("db1.Close: %v", err)
		}
		cleanup1()

		mgr2, cleanup2 := openNonWALBackendTestManager(t, dir)
		defer cleanup2()
		db2 := tdbsql.OpenDB(mgr2)
		defer func() { _ = db2.Close() }()

		col, err := mgr2.OpenCollection("persist_pk")
		if err != nil {
			t.Fatalf("OpenCollection after reopen: %v", err)
		}
		if col.Meta().Options.RowSchema == nil || !col.Meta().Options.RowSchema.OrderedPrimaryKeyIDs {
			t.Fatalf("expected OrderedPrimaryKeyIDs=true to persist across reopen")
		}

		// Point lookup after reopen hits RoutePrimaryKeyRange with PrimaryDocsRead == 1.
		stmt, err := tdbsql.Parse(`SELECT id, val FROM persist_pk WHERE id = $1`)
		if err != nil {
			t.Fatalf("Parse: %v", err)
		}
		cs, err := tdbsql.CompileSelect(col, mgr2, stmt.(*tdbsql.SelectStmt), []tdbsql.ParamValue{{Val: query.Int64Value(-2)}}, query.QueryOptions{})
		if err != nil {
			t.Fatalf("CompileSelect: %v", err)
		}
		res, err := cs.Plan.Execute(context.Background())
		if err != nil {
			t.Fatalf("Execute: %v", err)
		}
		if cs.Plan.Explain().Route != query.RoutePrimaryKeyRange || res.Stats.PrimaryDocsRead != 1 {
			t.Fatalf("reopen point seek route=%s read=%d want primary_key_range/1", cs.Plan.Explain().Route, res.Stats.PrimaryDocsRead)
		}
		if len(res.Rows) != 1 || res.Rows[0].Values[0].I64 != -2 || res.Rows[0].Values[1].AsString() != "v_-2" {
			t.Fatalf("reopen point seek rows=%+v", res.Rows)
		}

		// Range scan spanning negative -> positive after reopen preserves numeric order.
		rows, err := db2.Query(`SELECT id FROM persist_pk WHERE id >= -2 AND id <= 10 ORDER BY id`)
		if err != nil {
			t.Fatalf("reopen range query: %v", err)
		}
		var gotIDs []int64
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				t.Fatalf("Scan: %v", err)
			}
			gotIDs = append(gotIDs, id)
		}
		_ = rows.Close()
		wantIDs := []int64{-2, -1, 0, 1, 2, 10}
		if len(gotIDs) != len(wantIDs) {
			t.Fatalf("reopen range ids=%v want %v", gotIDs, wantIDs)
		}
		for i := range wantIDs {
			if gotIDs[i] != wantIDs[i] {
				t.Fatalf("reopen range ids[%d]=%d want %d", i, gotIDs[i], wantIDs[i])
			}
		}

		// Point UPDATE and DELETE after reopen work cleanly.
		if _, err := db2.Exec(`UPDATE persist_pk SET val = 'after_reopen' WHERE id = $1`, int64(10)); err != nil {
			t.Fatalf("reopen UPDATE: %v", err)
		}
		var gotVal string
		if err := db2.QueryRow(`SELECT val FROM persist_pk WHERE id = 10`).Scan(&gotVal); err != nil || gotVal != "after_reopen" {
			t.Fatalf("reopen SELECT updated val=%q err=%v", gotVal, err)
		}
		if _, err := db2.Exec(`DELETE FROM persist_pk WHERE id = $1`, int64(math.MinInt64)); err != nil {
			t.Fatalf("reopen DELETE: %v", err)
		}
		var cnt int64
		if err := db2.QueryRow(`SELECT COUNT(*) FROM persist_pk WHERE id = $1`, int64(math.MinInt64)).Scan(&cnt); err != nil || cnt != 0 {
			t.Fatalf("reopen post-delete cnt=%d err=%v want 0", cnt, err)
		}
	})

	// 2. Native RowSchema collection WITHOUT OrderedPrimaryKeyIDs: arbitrary _id
	// must NOT be missed by SQL WHERE id = 42 or point UPDATE/DELETE.
	t.Run("native_unverified_pk_id_does_not_pushdown", func(t *testing.T) {
		mgr, cleanup := openNonWALBackendTestManager(t, t.TempDir())
		defer cleanup()
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name: "native_custom_id",
			Options: collections.CollectionOptions{
				Engine:         collections.EngineRow,
				DocumentFormat: collections.DocumentFormatTemplateV1,
				RowSchema: &collections.RowSchema{
					Columns: []collections.RowColumnDef{
						{Name: "id", Type: collections.RowColInt64, PrimaryKey: true},
						{Name: "val", Type: collections.RowColString},
					},
					OrderedPrimaryKeyIDs: false,
				},
			},
		}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("native_custom_id")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		if _, err := col.InsertRowBatch(
			[][]byte{[]byte("native-id")},
			[][]collections.RowValue{{collections.RowInt64(42), collections.RowString("hello")}},
		); err != nil {
			t.Fatalf("InsertRowBatch: %v", err)
		}

		var got string
		if err := db.QueryRow(`SELECT val FROM native_custom_id WHERE id = 42`).Scan(&got); err != nil || got != "hello" {
			t.Fatalf("SELECT WHERE id = 42 on unverified native ID got=%q err=%v want hello", got, err)
		}
		if res, err := db.Exec(`UPDATE native_custom_id SET val = 'updated' WHERE id = 42`); err != nil {
			t.Fatalf("UPDATE WHERE id = 42: %v", err)
		} else if aff, _ := res.RowsAffected(); aff != 1 {
			t.Fatalf("UPDATE WHERE id = 42 affected=%d want 1", aff)
		}
		if res, err := db.Exec(`DELETE FROM native_custom_id WHERE id = 42`); err != nil {
			t.Fatalf("DELETE WHERE id = 42: %v", err)
		} else if aff, _ := res.RowsAffected(); aff != 1 {
			t.Fatalf("DELETE WHERE id = 42 affected=%d want 1", aff)
		}
	})

	// 3. Collection WITH OrderedPrimaryKeyIDs=true enforces the contract on native
	// InsertRowBatch and PatchRow fail-closed.
	t.Run("ordered_pk_contract_enforced_on_native_writes", func(t *testing.T) {
		mgr, cleanup := openNonWALBackendTestManager(t, t.TempDir())
		defer cleanup()
		db := tdbsql.OpenDB(mgr)
		defer func() { _ = db.Close() }()

		if _, err := db.Exec(`CREATE TABLE strict_pk (id BIGINT NOT NULL PRIMARY KEY, val TEXT NOT NULL) ENGINE = row`); err != nil {
			t.Fatalf("CREATE TABLE strict_pk: %v", err)
		}
		col, err := mgr.OpenCollection("strict_pk")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		if _, err := col.InsertRowBatch(
			[][]byte{[]byte("native-id")},
			[][]collections.RowValue{{collections.RowInt64(42), collections.RowString("bad")}},
		); err == nil {
			t.Fatalf("expected InsertRowBatch to reject mismatched ID when OrderedPrimaryKeyIDs=true")
		}
		goodID, err := collections.EncodeRowPrimaryKeyID(
			collections.RowColumnDef{Name: "id", Type: collections.RowColInt64, PrimaryKey: true},
			collections.RowInt64(42),
		)
		if err != nil {
			t.Fatalf("EncodeRowPrimaryKeyID: %v", err)
		}
		if _, err := col.InsertRowBatch(
			[][]byte{goodID},
			[][]collections.RowValue{{collections.RowInt64(42), collections.RowString("good")}},
		); err != nil {
			t.Fatalf("InsertRowBatch with canonical encoded ID failed: %v", err)
		}
		if _, _, err := col.PatchRow(goodID, []collections.RowFieldPatch{{Column: "id", Value: collections.RowInt64(99)}}); err == nil {
			t.Fatalf("expected PatchRow to reject primary_key mutation when OrderedPrimaryKeyIDs=true")
		}

		// ALTER TABLE ADD COLUMN must preserve OrderedPrimaryKeyIDs and PK pushdown.
		if _, err := db.Exec(`ALTER TABLE strict_pk ADD COLUMN more TEXT`); err != nil {
			t.Fatalf("ALTER TABLE strict_pk ADD COLUMN: %v", err)
		}
		colAfter, err := mgr.OpenCollection("strict_pk")
		if err != nil {
			t.Fatalf("OpenCollection after ALTER TABLE: %v", err)
		}
		if colAfter.Meta().Options.RowSchema == nil || !colAfter.Meta().Options.RowSchema.OrderedPrimaryKeyIDs {
			t.Fatalf("expected OrderedPrimaryKeyIDs=true to survive ALTER TABLE ADD COLUMN")
		}
		stmt, err := tdbsql.Parse(`SELECT id, val, more FROM strict_pk WHERE id = $1`)
		if err != nil {
			t.Fatalf("Parse after ALTER: %v", err)
		}
		cs, err := tdbsql.CompileSelect(colAfter, mgr, stmt.(*tdbsql.SelectStmt), []tdbsql.ParamValue{{Val: query.Int64Value(42)}}, query.QueryOptions{})
		if err != nil {
			t.Fatalf("CompileSelect after ALTER: %v", err)
		}
		res, err := cs.Plan.Execute(context.Background())
		if err != nil {
			t.Fatalf("Execute after ALTER: %v", err)
		}
		if cs.Plan.Explain().Route != query.RoutePrimaryKeyRange || res.Stats.PrimaryDocsRead != 1 || len(res.Rows) != 1 {
			t.Fatalf("post-ALTER PK seek route=%s read=%d rows=%d want primary_key_range/1/1", cs.Plan.Explain().Route, res.Stats.PrimaryDocsRead, len(res.Rows))
		}
	})
}

func TestSQLAutocommitPKInPushdownAndMaxScanDocs(t *testing.T) {
	ctx := context.Background()
	for _, ddl := range []struct {
		name string
		sql  string
	}{
		{"doc_json", `CREATE TABLE accounts (id BIGINT NOT NULL PRIMARY KEY, balance BIGINT NOT NULL) ENGINE = document WITH (document_format = 'json')`},
		{"row", `CREATE TABLE accounts (id BIGINT NOT NULL PRIMARY KEY, balance BIGINT NOT NULL) ENGINE = row`},
	} {
		t.Run(ddl.name, func(t *testing.T) {
			dir := t.TempDir()
			mgr, cleanup := openNonWALBackendTestManager(t, dir)
			defer cleanup()
			db := tdbsql.OpenDB(mgr)
			defer func() { _ = db.Close() }()

			if _, err := db.Exec(ddl.sql); err != nil {
				t.Fatalf("CREATE TABLE: %v", err)
			}
			for i := 1; i <= 1000; i++ {
				if _, err := db.Exec(`INSERT INTO accounts (id, balance) VALUES ($1, $2)`, int64(i), int64(i*10)); err != nil {
					t.Fatalf("INSERT(%d): %v", i, err)
				}
			}
			col, err := mgr.OpenCollection("accounts")
			if err != nil {
				t.Fatalf("OpenCollection: %v", err)
			}

			// 1. Literal IN with dup + missing key + MaxScanDocs=20 (< 1000 rows).
			stmt, err := tdbsql.Parse(`SELECT id, balance FROM accounts WHERE id IN (5, 2, 900, 2, 999999) ORDER BY id`)
			if err != nil {
				t.Fatalf("Parse: %v", err)
			}
			cs, err := tdbsql.CompileSelect(col, mgr, stmt.(*tdbsql.SelectStmt), nil, query.QueryOptions{MaxScanDocs: 20})
			if err != nil {
				t.Fatalf("CompileSelect: %v", err)
			}
			if cs.Plan.Explain().Route != query.RoutePrimaryKeyIn {
				t.Fatalf("route=%s, want %s", cs.Plan.Explain().Route, query.RoutePrimaryKeyIn)
			}
			res, err := cs.Plan.Execute(ctx)
			if err != nil {
				t.Fatalf("Execute: %v", err)
			}
			if res.Stats.PrimaryDocsRead != 3 || res.Stats.RowsExamined != 3 {
				t.Fatalf("stats=%+v, want PrimaryDocsRead=3 RowsExamined=3", res.Stats)
			}
			if len(res.Rows) != 3 || res.Rows[0].Values[0].I64 != 2 || res.Rows[1].Values[0].I64 != 5 || res.Rows[2].Values[0].I64 != 900 {
				t.Fatalf("unexpected rows: %+v", res.Rows)
			}

			// 2. DESC + LIMIT 2.
			stmtDesc, err := tdbsql.Parse(`SELECT id, balance FROM accounts WHERE id IN (5, 2, 900, 50) ORDER BY id DESC LIMIT 2`)
			if err != nil {
				t.Fatalf("Parse desc: %v", err)
			}
			csDesc, err := tdbsql.CompileSelect(col, mgr, stmtDesc.(*tdbsql.SelectStmt), nil, query.QueryOptions{MaxScanDocs: 20})
			if err != nil {
				t.Fatalf("CompileSelect desc: %v", err)
			}
			resDesc, err := csDesc.Plan.Execute(ctx)
			if err != nil {
				t.Fatalf("Execute desc: %v", err)
			}
			if len(resDesc.Rows) != 2 || resDesc.Rows[0].Values[0].I64 != 900 || resDesc.Rows[1].Values[0].I64 != 50 {
				t.Fatalf("unexpected desc rows: %+v", resDesc.Rows)
			}

			// 3. Empty intersection scalar COUNT(*).
			stmtEmpty, err := tdbsql.Parse(`SELECT COUNT(*) FROM accounts WHERE id IN (1, 2) AND id IN (3, 4)`)
			if err != nil {
				t.Fatalf("Parse empty: %v", err)
			}
			csEmpty, err := tdbsql.CompileSelect(col, mgr, stmtEmpty.(*tdbsql.SelectStmt), nil, query.QueryOptions{MaxScanDocs: 1})
			if err != nil {
				t.Fatalf("CompileSelect empty: %v", err)
			}
			resEmpty, err := csEmpty.Plan.Execute(ctx)
			if err != nil {
				t.Fatalf("Execute empty: %v", err)
			}
			if len(resEmpty.Rows) != 1 || resEmpty.Rows[0].Values[0].I64 != 0 || resEmpty.Stats.PrimaryDocsRead != 0 {
				t.Fatalf("unexpected empty count rows=%+v stats=%+v", resEmpty.Rows, resEmpty.Stats)
			}

			// 4. Parameterized $1..$3.
			stmtParam, err := tdbsql.Parse(`SELECT id FROM accounts WHERE id IN ($1, $2, $3) ORDER BY id`)
			if err != nil {
				t.Fatalf("Parse param: %v", err)
			}
			params := []tdbsql.ParamValue{
				{Val: query.Int64Value(777)},
				{Val: query.Int64Value(3)},
				{Val: query.Int64Value(42)},
			}
			csParam, err := tdbsql.CompileSelect(col, mgr, stmtParam.(*tdbsql.SelectStmt), params, query.QueryOptions{MaxScanDocs: 5})
			if err != nil {
				t.Fatalf("CompileSelect param: %v", err)
			}
			if csParam.Plan.Explain().Route != query.RoutePrimaryKeyIn {
				t.Fatalf("param route=%s, want %s", csParam.Plan.Explain().Route, query.RoutePrimaryKeyIn)
			}
			resParam, err := csParam.Plan.Execute(ctx)
			if err != nil {
				t.Fatalf("Execute param: %v", err)
			}
			if len(resParam.Rows) != 3 || resParam.Rows[0].Values[0].I64 != 3 || resParam.Rows[1].Values[0].I64 != 42 || resParam.Rows[2].Values[0].I64 != 777 {
				t.Fatalf("unexpected param rows: %+v", resParam.Rows)
			}

			// 5. Residual predicate.
			stmtRes, err := tdbsql.Parse(`SELECT id FROM accounts WHERE id IN (1, 5, 10, 20) AND balance > 50 ORDER BY id`)
			if err != nil {
				t.Fatalf("Parse residual: %v", err)
			}
			csRes, err := tdbsql.CompileSelect(col, mgr, stmtRes.(*tdbsql.SelectStmt), nil, query.QueryOptions{MaxScanDocs: 10})
			if err != nil {
				t.Fatalf("CompileSelect residual: %v", err)
			}
			resRes, err := csRes.Plan.Execute(ctx)
			if err != nil {
				t.Fatalf("Execute residual: %v", err)
			}
			if len(resRes.Rows) != 2 || resRes.Rows[0].Values[0].I64 != 10 || resRes.Rows[1].Values[0].I64 != 20 {
				t.Fatalf("unexpected residual rows: %+v", resRes.Rows)
			}

			// 6. NULL in IN list fails closed cleanly (SQL 3-valued semantics preserved).
			stmtNull, err := tdbsql.Parse(`SELECT id FROM accounts WHERE id IN (1, NULL, 3) ORDER BY id`)
			if err != nil {
				t.Fatalf("Parse null: %v", err)
			}
			csNull, err := tdbsql.CompileSelect(col, mgr, stmtNull.(*tdbsql.SelectStmt), nil, query.QueryOptions{})
			if err != nil {
				t.Fatalf("CompileSelect null: %v", err)
			}
			if csNull.Plan.Explain().Route == query.RoutePrimaryKeyIn {
				t.Fatalf("IN list with NULL must fail closed off RoutePrimaryKeyIn")
			}
			resNull, err := csNull.Plan.Execute(ctx)
			if err != nil {
				t.Fatalf("Execute null: %v", err)
			}
			if len(resNull.Rows) != 2 || resNull.Rows[0].Values[0].I64 != 1 || resNull.Rows[1].Values[0].I64 != 3 {
				t.Fatalf("unexpected null-IN rows: %+v", resNull.Rows)
			}

			// 7. NOT IN fails closed.
			stmtNot, err := tdbsql.Parse(`SELECT COUNT(*) FROM accounts WHERE id NOT IN (1, 2)`)
			if err != nil {
				t.Fatalf("Parse not in: %v", err)
			}
			csNot, err := tdbsql.CompileSelect(col, mgr, stmtNot.(*tdbsql.SelectStmt), nil, query.QueryOptions{})
			if err != nil {
				t.Fatalf("CompileSelect not in: %v", err)
			}
			if csNot.Plan.Explain().Route == query.RoutePrimaryKeyIn {
				t.Fatalf("NOT IN must fail closed off RoutePrimaryKeyIn")
			}
		})
	}
}

func BenchmarkAutocommitSelectPKIn_100K(b *testing.B) {
	ctx := context.Background()
	dir := b.TempDir()
	mgr, cleanup := openNonWALBackendTestManager(b, dir)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.Exec(`CREATE TABLE bench_accts (id BIGINT NOT NULL PRIMARY KEY, balance BIGINT NOT NULL) ENGINE = document WITH (document_format = 'json')`); err != nil {
		b.Fatalf("CREATE TABLE: %v", err)
	}
	tx, err := db.Begin()
	if err != nil {
		b.Fatalf("Begin: %v", err)
	}
	for i := 1; i <= 100000; i++ {
		if _, err := tx.Exec(`INSERT INTO bench_accts (id, balance) VALUES ($1, $2)`, int64(i), int64(1000000)); err != nil {
			_ = tx.Rollback()
			b.Fatalf("INSERT: %v", err)
		}
	}
	if err := tx.Commit(); err != nil {
		b.Fatalf("Commit: %v", err)
	}
	col, err := mgr.OpenCollection("bench_accts")
	if err != nil {
		b.Fatalf("OpenCollection: %v", err)
	}
	var sb strings.Builder
	sb.WriteString(`SELECT id, balance FROM bench_accts WHERE id IN (`)
	for i := 0; i < 256; i++ {
		if i > 0 {
			sb.WriteByte(',')
		}
		fmt.Fprintf(&sb, "%d", (i*389)%100000+1)
	}
	sb.WriteString(`) ORDER BY id`)
	parsed, err := tdbsql.Parse(sb.String())
	if err != nil {
		b.Fatalf("Parse: %v", err)
	}
	sel := parsed.(*tdbsql.SelectStmt)
	cs, err := tdbsql.CompileSelect(col, mgr, sel, nil, query.QueryOptions{})
	if err != nil {
		b.Fatalf("CompileSelect: %v", err)
	}
	route := cs.Plan.Explain().Route
	var lastRead int64
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := cs.Plan.Execute(ctx)
		if err != nil {
			b.Fatal(err)
		}
		if len(res.Rows) != 256 {
			b.Fatalf("got %d rows, want 256", len(res.Rows))
		}
		lastRead = res.Stats.PrimaryDocsRead
	}
	b.StopTimer()
	b.Logf("route=%s primary_docs_read=%d", route, lastRead)
}
