package sql

import (
	"context"
	stdsql "database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

func openTestSQLDB(t *testing.T) (*stdsql.DB, *collections.CollectionManager, func()) {
	t.Helper()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	db := OpenDB(mgr)
	return db, mgr, func() {
		_ = db.Close()
		_ = d.Close()
		cleanup()
	}
}

func TestRowsColumnTypeDatabaseTypeName(t *testing.T) {
	ctx := context.Background()
	db, _, cleanup := openTestSQLDB(t)
	defer cleanup()

	if _, err := db.ExecContext(ctx, `
		CREATE TABLE typed_dx (
			id BIGINT PRIMARY KEY,
			uval UBIGINT,
			fval DOUBLE PRECISION,
			bval BOOLEAN,
			sval TEXT,
			binval BYTEA,
			jval JSONB
		)
	`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO typed_dx (id, uval, fval, bval, sval, binval, jval) VALUES (1, 42, 3.5, true, 'hello', $1, '{"k":1}')`, []byte{1, 2, 3}); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	assertColTypes := func(query string, want []string) {
		t.Helper()
		rows, err := db.QueryContext(ctx, query)
		if err != nil {
			t.Fatalf("Query(%q): %v", query, err)
		}
		defer rows.Close()
		cts, err := rows.ColumnTypes()
		if err != nil {
			t.Fatalf("ColumnTypes(%q): %v", query, err)
		}
		if len(cts) != len(want) {
			t.Fatalf("Query(%q): len(ColumnTypes)=%d want %d", query, len(cts), len(want))
		}
		for i, w := range want {
			got := cts[i].DatabaseTypeName()
			if got != w {
				t.Fatalf("Query(%q): col[%d] (%s) DatabaseTypeName=%q want %q", query, i, cts[i].Name(), got, w)
			}
		}
	}

	// Table SELECT (streamedRows / queryRows).
	assertColTypes(`SELECT id, uval, fval, bval, sval, binval, jval FROM typed_dx`,
		[]string{"BIGINT", "UBIGINT", "DOUBLE PRECISION", "BOOLEAN", "TEXT", "BYTEA", "JSONB"})

	// Metadata driver.Rows implementations.
	assertColTypes(`EXPLAIN SELECT id FROM typed_dx`,
		[]string{"TEXT", "TEXT", "TEXT", "TEXT", "TEXT"})
	assertColTypes(`SHOW TABLES`,
		[]string{"TEXT", "TEXT", "TEXT", "TEXT", "BOOLEAN", "BIGINT"})
	assertColTypes(`SHOW CREATE TABLE typed_dx`,
		[]string{"TEXT", "TEXT"})
	assertColTypes(`EXPLAIN DELETE FROM typed_dx WHERE id = 1`,
		[]string{"TEXT"})
	assertColTypes(`SHOW search_path`,
		[]string{"TEXT"})
	assertColTypes(`SHOW max_memory_bytes`,
		[]string{"TEXT"})
	// memTableRows via literal SELECT.
	assertColTypes(`SELECT 1 AS n, 'abc' AS s, true AS flag`,
		[]string{"BIGINT", "TEXT", "BOOLEAN"})
	// Alias must never hijack source column type on empty result (LIMIT 0).
	assertColTypes(`SELECT id AS sval FROM typed_dx LIMIT 0`,
		[]string{"BIGINT"})
	assertColTypes(`SELECT 'x' AS id FROM typed_dx LIMIT 0`,
		[]string{""})

	// Qualified join projection must not reuse primary table's column type for another table.
	if _, err := db.ExecContext(ctx, `CREATE TABLE join_a (id BIGINT PRIMARY KEY, payload BIGINT)`); err != nil {
		t.Fatalf("CREATE TABLE join_a: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE join_b (id BIGINT PRIMARY KEY, payload TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE join_b: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO join_a (id, payload) VALUES (1, 123)`); err != nil {
		t.Fatalf("INSERT join_a: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO join_b (id, payload) VALUES (1, 'hello')`); err != nil {
		t.Fatalf("INSERT join_b: %v", err)
	}
	assertColTypes(`SELECT join_b.payload FROM join_a JOIN join_b ON join_a.id = join_b.id`,
		[]string{"TEXT"})
	assertColTypes(`SELECT a.payload, b.payload FROM join_a a JOIN join_b b ON a.id = b.id`,
		[]string{"BIGINT", "TEXT"})

	// Extended-query CTE must preserve declared array types (not fall back to JSONB).
	assertColTypes(`WITH c AS (SELECT ARRAY[1, 2, 3]::INTEGER[] AS nums) SELECT nums FROM c`,
		[]string{"INTEGER[]"})
	// Extended-query CTE must not mislabel UBIGINT as BIGINT via lossy scalarTypes="INT64".
	assertColTypes(`WITH c AS (SELECT uval FROM typed_dx) SELECT uval FROM c`,
		[]string{"UBIGINT"})
	// Extended-query LIMIT 0 CTE must preserve exact signed BIGINT via dbTypes.
	assertColTypes(`WITH c AS (SELECT id FROM typed_dx LIMIT 0) SELECT id FROM c`,
		[]string{"BIGINT"})

	// Transaction LIMIT 0 query path (sql/txn.go:3319) must not confuse output
	// alias with source column name.
	if _, err := db.ExecContext(ctx, `CREATE TABLE tx_alias_t WITH (document_format = 'json')`); err != nil {
		t.Fatalf("CREATE TABLE tx_alias_t: %v", err)
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	txRows, err := tx.QueryContext(ctx, `SELECT id AS sval FROM tx_alias_t LIMIT 0`)
	if err != nil {
		_ = tx.Rollback()
		t.Fatalf("tx QueryContext: %v", err)
	}
	txCTs, err := txRows.ColumnTypes()
	_ = txRows.Close()
	_ = tx.Rollback()
	if err != nil {
		t.Fatalf("tx ColumnTypes: %v", err)
	}
	if len(txCTs) != 1 || txCTs[0].DatabaseTypeName() != "" {
		got := ""
		if len(txCTs) == 1 {
			got = txCTs[0].DatabaseTypeName()
		}
		t.Fatalf("tx alias LIMIT 0 DatabaseTypeName=%q want %q", got, "")
	}
}

func isArrowBitSet(bitmap []byte, idx int) bool {
	return (bitmap[idx>>3] & (1 << (uint(idx) & 7))) != 0
}

func TestQueryColumnBatches_ParityAndLimits(t *testing.T) {
	ctx := context.Background()
	db, mgr, cleanup := openTestSQLDB(t)
	defer cleanup()

	// Create a columnar table (typed_column_part) covering int64, uint64 (> MaxInt64),
	// float64, bool, utf8, and NULLs.
	const numRows = 32
	cfgJSON := `{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "id", "path": "id", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "uval", "path": "uval", "value_type": "uint64", "owner": "typed_column_part"},
				{"name": "fval", "path": "fval", "value_type": "double", "nullable": true, "owner": "typed_column_part"},
				{"name": "bval", "path": "bval", "value_type": "bool", "nullable": true, "owner": "typed_column_part"},
				{"name": "sval", "path": "sval", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"}
			]
		}
	}`
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(cfgJSON), &colOpts); err != nil {
		t.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "col_stream_t", Options: colOpts}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("col_stream_t")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Also create a row-only table for non-columnar rejection check.
	if _, err := db.ExecContext(ctx, `CREATE TABLE row_only_t (id BIGINT PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE row_only_t: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO row_only_t (id, name) VALUES (1, 'a')`); err != nil {
		t.Fatalf("INSERT row_only_t: %v", err)
	}

	// Verify empty columnar table emits 0 batches and returns nil.
	emptyEmits := 0
	if err := QueryColumnBatches(ctx, db, `SELECT id, uval, fval, bval, sval FROM col_stream_t`, nil, func(*ColumnBatch) error {
		emptyEmits++
		return nil
	}); err != nil && !errors.Is(err, ErrColumnStreamUnsupported) {
		t.Fatalf("empty table unexpected err: %v", err)
	} else if emptyEmits != 0 {
		t.Fatalf("empty table emits=%d want 0", emptyEmits)
	}

	// Populate rows including uint64 values > math.MaxInt64 and NULLs.
	ids := make([][]byte, numRows)
	docs := make([][]byte, numRows)
	type expectedRow struct {
		id    int64
		uval  uint64
		uNull bool
		fval  float64
		fNull bool
		bval  bool
		bNull bool
		sval  string
		sNull bool
	}
	wantByID := make(map[int64]expectedRow, numRows)
	for i := 0; i < numRows; i++ {
		id := int64(i)
		ids[i] = []byte(fmt.Sprintf("r-%04d", i))
		u := uint64(1000000) + uint64(i)
		f := float64(i) * 1.25
		b := i%2 == 0
		s := fmt.Sprintf("val-%d-héllo", i)
		if i == 0 {
			s = ""
		}
		rec := expectedRow{id: id, uval: u, fval: f, bval: b, sval: s}
		obj := map[string]any{"id": id, "uval": u}
		if i%6 == 0 {
			rec.fNull = true
			rec.fval = 0
			obj["fval"] = nil
		} else {
			obj["fval"] = f
		}
		if i%7 == 0 {
			rec.bNull = true
			rec.bval = false
			obj["bval"] = nil
		} else {
			obj["bval"] = b
		}
		if i%4 == 0 {
			rec.sNull = true
			rec.sval = ""
			obj["sval"] = nil
		} else {
			obj["sval"] = s
		}
		wantByID[id] = rec
		raw, err := json.Marshal(obj)
		if err != nil {
			t.Fatalf("marshal row %d: %v", i, err)
		}
		docs[i] = raw
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	// Verify DatabaseTypeName matches ColumnVector.SQLType.
	sqlRows, err := db.QueryContext(ctx, `SELECT id, uval, fval, bval, sval FROM col_stream_t`)
	if err != nil {
		t.Fatalf("QueryContext: %v", err)
	}
	cts, err := sqlRows.ColumnTypes()
	if err != nil {
		sqlRows.Close()
		t.Fatalf("ColumnTypes: %v", err)
	}
	dbTypeNames := make([]string, len(cts))
	for i, ct := range cts {
		dbTypeNames[i] = ct.DatabaseTypeName()
	}
	sqlCount := 0
	for sqlRows.Next() {
		var (
			id int64
			u  stdsql.NullString
			f  stdsql.NullFloat64
			b  stdsql.NullBool
			s  stdsql.NullString
		)
		if err := sqlRows.Scan(&id, &u, &f, &b, &s); err != nil {
			sqlRows.Close()
			t.Fatalf("Scan: %v", err)
		}
		w := wantByID[id]
		if u.Valid != !w.uNull || (u.Valid && u.String != strconv.FormatUint(w.uval, 10)) {
			sqlRows.Close()
			t.Fatalf("sql row %d uval=%+v want null=%v val=%d", id, u, w.uNull, w.uval)
		}
		sqlCount++
	}
	sqlRows.Close()
	if sqlCount != numRows {
		t.Fatalf("sqlCount=%d want %d", sqlCount, numRows)
	}

	// Stream all rows via QueryColumnBatches and verify exact parity + Arrow layout.
	gotByID := make(map[int64]expectedRow, numRows)
	batchCount := 0
	err = QueryColumnBatches(ctx, db, `SELECT id, uval, fval, bval, sval FROM col_stream_t`, nil, func(batch *ColumnBatch) error {
		batchCount++
		if batch.Rows > MaxColumnStreamBatchRows {
			return fmt.Errorf("batch.Rows=%d exceeds cap %d", batch.Rows, MaxColumnStreamBatchRows)
		}
		if len(batch.Columns) != 5 {
			return fmt.Errorf("len(Columns)=%d want 5", len(batch.Columns))
		}
		for i, cv := range batch.Columns {
			if cv.SQLType != dbTypeNames[i] {
				return fmt.Errorf("col[%d] SQLType=%q want DatabaseTypeName=%q", i, cv.SQLType, dbTypeNames[i])
			}
			if !cv.HasNulls && cv.Validity != nil {
				return fmt.Errorf("col[%d] HasNulls=false but Validity!=nil", i)
			}
		}
		if batch.Columns[0].Kind != ColumnBatchInt64 ||
			batch.Columns[1].Kind != ColumnBatchUint64 ||
			batch.Columns[2].Kind != ColumnBatchFloat64 ||
			batch.Columns[3].Kind != ColumnBatchBool ||
			batch.Columns[4].Kind != ColumnBatchUTF8 {
			return fmt.Errorf("unexpected column kinds: %d,%d,%d,%d,%d",
				batch.Columns[0].Kind, batch.Columns[1].Kind, batch.Columns[2].Kind, batch.Columns[3].Kind, batch.Columns[4].Kind)
		}
		for r := 0; r < batch.Rows; r++ {
			id := batch.Columns[0].Int64s[r]
			var rec expectedRow
			rec.id = id

			c1 := &batch.Columns[1]
			if c1.HasNulls && !isArrowBitSet(c1.Validity, r) {
				rec.uNull = true
			} else {
				rec.uval = c1.Uint64s[r]
			}

			c2 := &batch.Columns[2]
			if c2.HasNulls && !isArrowBitSet(c2.Validity, r) {
				rec.fNull = true
			} else {
				rec.fval = c2.Float64s[r]
			}

			c3 := &batch.Columns[3]
			if c3.HasNulls && !isArrowBitSet(c3.Validity, r) {
				rec.bNull = true
			} else {
				rec.bval = isArrowBitSet(c3.Bools, r)
			}

			c4 := &batch.Columns[4]
			if c4.HasNulls && !isArrowBitSet(c4.Validity, r) {
				rec.sNull = true
			} else {
				lo := c4.Offsets[r]
				hi := c4.Offsets[r+1]
				rec.sval = string(c4.Data[lo:hi])
			}
			gotByID[id] = rec
		}
		return nil
	})
	if err != nil {
		t.Fatalf("QueryColumnBatches: %v", err)
	}
	if batchCount == 0 {
		t.Fatalf("expected at least 1 batch")
	}
	if len(gotByID) != len(wantByID) {
		t.Fatalf("got %d rows want %d", len(gotByID), len(wantByID))
	}
	for id, w := range wantByID {
		g, ok := gotByID[id]
		if !ok {
			t.Fatalf("missing row id=%d", id)
		}
		if g != w {
			t.Fatalf("row id=%d got=%+v want=%+v", id, g, w)
		}
	}

	// Verify LIMIT 0 -> 0 emits, nil err.
	limit0Emits := 0
	if err := QueryColumnBatches(ctx, db, `SELECT id FROM col_stream_t LIMIT 0`, nil, func(*ColumnBatch) error {
		limit0Emits++
		return nil
	}); err != nil {
		t.Fatalf("LIMIT 0 err=%v", err)
	}
	if limit0Emits != 0 {
		t.Fatalf("LIMIT 0 emits=%d want 0", limit0Emits)
	}

	// Verify LIMIT 5 -> exact 5 rows.
	limit5Rows := 0
	if err := QueryColumnBatches(ctx, db, `SELECT id FROM col_stream_t LIMIT 5`, nil, func(b *ColumnBatch) error {
		limit5Rows += b.Rows
		return nil
	}); err != nil {
		t.Fatalf("LIMIT 5 err=%v", err)
	}
	if limit5Rows != 5 {
		t.Fatalf("LIMIT 5 rows=%d want 5", limit5Rows)
	}

	// Verify zero-emit ErrColumnStreamUnsupported on ineligible queries.
	unsupportedQueries := []struct {
		name string
		sql  string
		args []any
	}{
		{"non_select_insert", `INSERT INTO row_only_t (id, name) VALUES (2, 'b')`, nil},
		{"join", `SELECT a.id FROM col_stream_t a JOIN row_only_t b ON a.id = b.id`, nil},
		{"expression", `SELECT id + 1 FROM col_stream_t`, nil},
		{"where", `SELECT id FROM col_stream_t WHERE id > 1`, nil},
		{"order_by", `SELECT id FROM col_stream_t ORDER BY id`, nil},
		{"distinct", `SELECT DISTINCT id FROM col_stream_t`, nil},
		{"non_columnar", `SELECT id, name FROM row_only_t`, nil},
		{"star_non_columnar", `SELECT * FROM row_only_t`, nil},
		{"limit_uint64_overflow_literal", `SELECT id FROM col_stream_t LIMIT 9223372036854775808`, nil},
		{"limit_uint64_overflow_param", `SELECT id FROM col_stream_t LIMIT $1`, []any{uint64(math.MaxInt64) + 1}},
		{"limit_string_param", `SELECT id FROM col_stream_t LIMIT $1`, []any{"5"}},
	}
	for _, tc := range unsupportedQueries {
		emits := 0
		err := QueryColumnBatches(ctx, db, tc.sql, tc.args, func(*ColumnBatch) error {
			emits++
			return nil
		})
		if !errors.Is(err, ErrColumnStreamUnsupported) {
			t.Fatalf("%s: err=%v want ErrColumnStreamUnsupported", tc.name, err)
		}
		if emits != 0 {
			t.Fatalf("%s: emits=%d want 0 (no partial emits)", tc.name, emits)
		}
	}

	// Verify LIMIT $1 accepts int16 and qualified projection preserves output name.
	var qualName string
	qualRows := 0
	if err := QueryColumnBatches(ctx, db, `SELECT t.id FROM col_stream_t t LIMIT $1`, []any{int16(2)}, func(b *ColumnBatch) error {
		qualRows += b.Rows
		if len(b.Columns) > 0 {
			qualName = b.Columns[0].Name
		}
		return nil
	}); err != nil {
		t.Fatalf("qualified int16 LIMIT QueryColumnBatches: %v", err)
	}
	if qualRows != 2 || qualName != "t.id" {
		t.Fatalf("qualified LIMIT got rows=%d name=%q want rows=2 name=%q", qualRows, qualName, "t.id")
	}

	// Verify session search_path resolution before lookup / eligibility checks.
	if _, err := db.ExecContext(ctx, `CREATE SCHEMA sp_col_test`); err != nil {
		t.Fatalf("CREATE SCHEMA: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "sp_col_test.items", Options: colOpts}); err != nil {
		t.Fatalf("CreateCollection(sp_col_test.items): %v", err)
	}
	spCol, err := mgr.OpenCollection("sp_col_test.items")
	if err != nil {
		t.Fatalf("OpenCollection(sp_col_test.items): %v", err)
	}
	if _, err := spCol.InsertBatch([][]byte{[]byte("sp-1")}, [][]byte{[]byte(`{"id":99,"uval":7,"fval":1.5,"bval":true,"sval":"sp"}`)}); err != nil {
		t.Fatalf("InsertBatch(sp_col_test.items): %v", err)
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("db.Conn: %v", err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, `SET search_path TO sp_col_test`); err != nil {
		t.Fatalf("SET search_path: %v", err)
	}
	spStmt, err := Parse(`SELECT id FROM items`)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	spSel := spStmt.(*SelectStmt)
	spRows := 0
	var spID int64
	if err := conn.Raw(func(dc any) error {
		return queryColumnBatchesOnConn(ctx, dc.(*sqlConn), spSel, nil, -1, ColumnStreamOptions{}, func(b *ColumnBatch) error {
			spRows += b.Rows
			if b.Rows > 0 {
				spID = b.Columns[0].Int64s[0]
			}
			return nil
		})
	}); err != nil {
		t.Fatalf("search_path queryColumnBatchesOnConn: %v", err)
	}
	if spRows != 1 || spID != 99 {
		t.Fatalf("search_path got rows=%d id=%d want rows=1 id=99", spRows, spID)
	}

	// Verify configured max_memory_bytes fails closed with ErrColumnStreamUnsupported and zero emits.
	if _, err := conn.ExecContext(ctx, `SET max_memory_bytes = 1024`); err != nil {
		t.Fatalf("SET max_memory_bytes: %v", err)
	}
	memEmits := 0
	err = conn.Raw(func(dc any) error {
		return queryColumnBatchesOnConn(ctx, dc.(*sqlConn), spSel, nil, -1, ColumnStreamOptions{}, func(*ColumnBatch) error {
			memEmits++
			return nil
		})
	})
	if !errors.Is(err, ErrColumnStreamUnsupported) {
		t.Fatalf("max_memory_bytes err=%v want ErrColumnStreamUnsupported", err)
	}
	if memEmits != 0 {
		t.Fatalf("max_memory_bytes emits=%d want 0", memEmits)
	}

	// Verify 2-part collection (in-range part followed by overflowing uint64 part)
	// fails closed with ErrColumnStreamUnsupported and ZERO emits.
	twoPartName := "col_stream_u64_two_part"
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: twoPartName, Options: colOpts}); err != nil {
		t.Fatalf("CreateCollection(%s): %v", twoPartName, err)
	}
	twoPartCol, err := mgr.OpenCollection(twoPartName)
	if err != nil {
		t.Fatalf("OpenCollection(%s): %v", twoPartName, err)
	}
	if _, err := twoPartCol.InsertBatch([][]byte{[]byte("tp-1")}, [][]byte{[]byte(`{"id":1,"uval":42,"fval":1.0,"bval":true,"sval":"ok"}`)}); err != nil {
		t.Fatalf("InsertBatch part 1: %v", err)
	}
	overPartDoc := []byte(fmt.Sprintf(`{"id":2,"uval":%d,"fval":1.0,"bval":true,"sval":"over"}`, uint64(math.MaxInt64)+1))
	if _, err := twoPartCol.InsertBatch([][]byte{[]byte("tp-2")}, [][]byte{overPartDoc}); err != nil {
		t.Fatalf("InsertBatch part 2: %v", err)
	}
	twoPartEmits := 0
	err = QueryColumnBatches(ctx, db, `SELECT id, uval FROM col_stream_u64_two_part`, nil, func(*ColumnBatch) error {
		twoPartEmits++
		return nil
	})
	if !errors.Is(err, ErrColumnStreamUnsupported) {
		t.Fatalf("two-part uint64 overflow err=%v want ErrColumnStreamUnsupported", err)
	}
	if twoPartEmits != 0 {
		t.Fatalf("two-part uint64 overflow emits=%d want 0", twoPartEmits)
	}

	// Verify uint64 > math.MaxInt64 fails closed cleanly with zero partial emits
	// rather than silently overflowing int64.
	overOpts := colOpts
	overColName := "col_stream_u64_over"
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: overColName, Options: overOpts}); err != nil {
		t.Fatalf("CreateCollection(%s): %v", overColName, err)
	}
	overCol, err := mgr.OpenCollection(overColName)
	if err != nil {
		t.Fatalf("OpenCollection(%s): %v", overColName, err)
	}
	overDoc := []byte(fmt.Sprintf(`{"id":1,"uval":%d,"fval":1.0,"bval":true,"sval":"x"}`, uint64(math.MaxInt64)+1))
	if _, err := overCol.InsertBatch([][]byte{[]byte("over-1")}, [][]byte{overDoc}); err != nil {
		t.Fatalf("InsertBatch(%s): %v", overColName, err)
	}
	overEmits := 0
	err = QueryColumnBatches(ctx, db, `SELECT id, uval FROM col_stream_u64_over`, nil, func(*ColumnBatch) error {
		overEmits++
		return nil
	})
	if !errors.Is(err, ErrColumnStreamUnsupported) {
		t.Fatalf("uint64 overflow err=%v want ErrColumnStreamUnsupported", err)
	}
	if overEmits != 0 {
		t.Fatalf("uint64 overflow emits=%d want 0", overEmits)
	}

	// Verify RLS rejection with zero emits (missing principal fails closed;
	// non-bypass principal returns ErrColumnStreamUnsupported).
	col.SetRLSPolicy(collections.RLSPolicy{
		Enabled: true,
	})
	rlsMissingEmits := 0
	if err := QueryColumnBatches(ctx, db, `SELECT id FROM col_stream_t`, nil, func(*ColumnBatch) error {
		rlsMissingEmits++
		return nil
	}); err == nil {
		t.Fatalf("RLS missing principal expected error, got nil")
	} else if rlsMissingEmits != 0 {
		t.Fatalf("RLS missing principal emits=%d want 0", rlsMissingEmits)
	}
	nonBypassCtx := collections.WithPrincipal(ctx, collections.Principal{TenantID: "t1", SubjectID: "user-1"})
	rlsEmits := 0
	err = QueryColumnBatches(nonBypassCtx, db, `SELECT id FROM col_stream_t`, nil, func(*ColumnBatch) error {
		rlsEmits++
		return nil
	})
	if !errors.Is(err, ErrColumnStreamUnsupported) {
		t.Fatalf("RLS non-bypass err=%v want ErrColumnStreamUnsupported", err)
	}
	if rlsEmits != 0 {
		t.Fatalf("RLS emits=%d want 0", rlsEmits)
	}
}

func TestQueryColumnBatchesWithOptions_ConcurrentEmitAndParallelLimit(t *testing.T) {
	ctx := context.Background()
	db, mgr, cleanup := openTestSQLDB(t)
	defer cleanup()

	cfgJSON := `{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "id", "path": "id", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "url", "path": "url", "value_type": "string", "dictionary": true, "owner": "typed_column_part"}
			]
		}
	}`
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(cfgJSON), &colOpts); err != nil {
		t.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "col_stream_par", Options: colOpts}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("col_stream_par")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Insert 4 parts of 25,000 rows each = 100,000 rows (> MaxColumnStreamBatchRows)
	// with non-null dictionary-encoded strings to exercise both parallel LIMIT
	// claiming and the non-null DictCodesU32 arena fast path in encodeStringChunk.
	const numParts = 4
	const rowsPerPart = 25000
	for p := 0; p < numParts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			id := int64(p*rowsPerPart + i)
			ids[i] = []byte(fmt.Sprintf("p%d-%05d", p, i))
			docs[i] = []byte(fmt.Sprintf(`{"id":%d,"url":"https://example.com/item/%d"}`, id, id%500))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}

	// 1. Parallel LIMIT >= MaxColumnStreamBatchRows with ConcurrentEmit: true.
	// Verify that emit callbacks genuinely overlap concurrently using a bounded
	// rendezvous (a regression to serialized emitMu times out and fails cleanly).
	const limitLarge = 75000
	var (
		gotRows      int64
		badMatch     int64
		seenMu       = make(chan struct{}, 1)
		seenIDs      = make(map[int64]struct{}, limitLarge)
		enteredCount atomic.Int32
		overlapSeen  atomic.Bool
		secondReady  = make(chan struct{})
	)
	err = QueryColumnBatchesWithOptions(
		ctx,
		db,
		fmt.Sprintf(`SELECT id, url FROM col_stream_par LIMIT %d`, limitLarge),
		nil,
		ColumnStreamOptions{ConcurrentEmit: true, Workers: 4},
		func(b *ColumnBatch) error {
			n := enteredCount.Add(1)
			if n == 1 {
				select {
				case <-secondReady:
					overlapSeen.Store(true)
				case <-time.After(2 * time.Second):
				}
			} else if n == 2 {
				close(secondReady)
			}
			localIDs := make([]int64, b.Rows)
			var localBad int64
			for i := 0; i < b.Rows; i++ {
				id := b.Columns[0].Int64s[i]
				lo := b.Columns[1].Offsets[i]
				hi := b.Columns[1].Offsets[i+1]
				gotURL := string(b.Columns[1].Data[lo:hi])
				wantURL := fmt.Sprintf("https://example.com/item/%d", id%500)
				if gotURL != wantURL {
					localBad++
				}
				localIDs[i] = id
			}
			seenMu <- struct{}{}
			gotRows += int64(b.Rows)
			badMatch += localBad
			for _, id := range localIDs {
				seenIDs[id] = struct{}{}
			}
			<-seenMu
			return nil
		},
	)
	if err != nil {
		t.Fatalf("QueryColumnBatchesWithOptions(LIMIT %d): %v", limitLarge, err)
	}
	if !overlapSeen.Load() {
		t.Fatalf("expected ConcurrentEmit callbacks to overlap concurrently across workers")
	}
	if badMatch != 0 {
		t.Fatalf("string fast-path value mismatches = %d, want 0", badMatch)
	}
	if gotRows != limitLarge || len(seenIDs) != limitLarge {
		t.Fatalf("parallel LIMIT %d: gotRows=%d uniqueIDs=%d", limitLarge, gotRows, len(seenIDs))
	}

	// 2. Small LIMIT (< MaxColumnStreamBatchRows) with default workers.
	var smallRows int64
	if err := QueryColumnBatchesWithOptions(
		ctx,
		db,
		`SELECT id, url FROM col_stream_par LIMIT 123`,
		nil,
		ColumnStreamOptions{ConcurrentEmit: true},
		func(b *ColumnBatch) error {
			smallRows += int64(b.Rows)
			return nil
		},
	); err != nil {
		t.Fatalf("QueryColumnBatchesWithOptions(LIMIT 123): %v", err)
	}
	if smallRows != 123 {
		t.Fatalf("small LIMIT: gotRows=%d want 123", smallRows)
	}

	// 3. Emit error under ConcurrentEmit propagates cleanly.
	boom := errors.New("concurrent emit abort")
	if err := QueryColumnBatchesWithOptions(
		ctx,
		db,
		`SELECT id, url FROM col_stream_par LIMIT 80000`,
		nil,
		ColumnStreamOptions{ConcurrentEmit: true, Workers: 4},
		func(*ColumnBatch) error {
			return boom
		},
	); !errors.Is(err, boom) {
		t.Fatalf("concurrent emit error = %v, want %v", err, boom)
	}
}
