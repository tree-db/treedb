package sql

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"math"
	"strings"
	"sync"
	"testing"

	"treedb.dev/collections"
	"treedb.dev/query"
)

func w13_2OpenConnectorAndDB(tb testing.TB) (*Connector, *sql.DB) {
	tb.Helper()
	dc, err := (&treedbDriver{}).OpenConnector(tb.TempDir())
	if err != nil {
		tb.Fatalf("open connector: %v", err)
	}
	conn := dc.(*Connector)
	db := sql.OpenDB(conn)
	tb.Cleanup(func() {
		_ = db.Close()
		_ = conn.Close()
	})
	return conn, db
}

func w13_2MakeWideTableDDL(table string, numCols int) string {
	var b strings.Builder
	fmt.Fprintf(&b, "CREATE TABLE %s (id BIGINT PRIMARY KEY", table)
	for i := 1; i < numCols; i++ {
		switch i % 3 {
		case 1:
			fmt.Fprintf(&b, ", c%d BIGINT NOT NULL", i)
		case 2:
			fmt.Fprintf(&b, ", c%d TEXT NOT NULL", i)
		default:
			fmt.Fprintf(&b, ", c%d BOOLEAN NOT NULL", i)
		}
	}
	b.WriteString(") ENGINE = row")
	return b.String()
}

func w13_2MakeWideInsertSQL(table string, numCols int, positional bool, idVal int64) string {
	var b strings.Builder
	fmt.Fprintf(&b, "INSERT INTO %s ", table)
	if !positional {
		b.WriteString("(id")
		for i := 1; i < numCols; i++ {
			fmt.Fprintf(&b, ", c%d", i)
		}
		b.WriteString(") ")
	}
	fmt.Fprintf(&b, "VALUES (%d", idVal)
	for i := 1; i < numCols; i++ {
		switch i % 3 {
		case 1:
			fmt.Fprintf(&b, ", %d", idVal*10+int64(i))
		case 2:
			fmt.Fprintf(&b, ", 'v_%d_%d'", idVal, i)
		default:
			fmt.Fprintf(&b, ", %t", (int(idVal)+i)%2 == 0)
		}
	}
	b.WriteByte(')')
	return b.String()
}

func TestW13_2_CompileUpdateOpsWithMgr_DirectSchemaPtrAndInto(t *testing.T) {
	conn, db := w13_2OpenConnectorAndDB(t)
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, `CREATE TABLE w13_2_upd (
		id BIGINT PRIMARY KEY,
		balance BIGINT NOT NULL,
		score DOUBLE PRECISION,
		tag TEXT,
		meta JSON,
		gen_double BIGINT GENERATED ALWAYS AS (balance * 2) STORED
	) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	col, err := conn.mgr.OpenCollection("w13_2_upd")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	schema := col.Meta().Options.RowSchema
	schemaBefore := append([]collections.RowColumnDef(nil), schema.Columns...)

	parsed, err := Parse(`UPDATE w13_2_upd SET balance = balance + $1, score = score - $2, tag = $3 WHERE id = $4`)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	stmt := parsed.(*UpdateStmt)
	params := []ParamValue{
		{Val: query.Int64Value(25)},
		{Val: query.Float64Value(1.5)},
		{Val: query.StringValue("active")},
		{Val: query.Int64Value(1)},
	}

	// 1. Legacy wrapper points directly at &schema.Columns[idx] (no scCopy heap escape).
	opsLegacy, err := compileUpdateOpsWithMgr(ctx, stmt.Assignments, params, schema, conn.mgr, stmt.Table)
	if err != nil {
		t.Fatalf("compileUpdateOpsWithMgr: %v", err)
	}
	if len(opsLegacy) != 3 {
		t.Fatalf("len(opsLegacy) = %d, want 3", len(opsLegacy))
	}
	balIdx := rowSchemaColumnIndexByName(schema, "balance")
	scoreIdx := rowSchemaColumnIndexByName(schema, "score")
	tagIdx := rowSchemaColumnIndexByName(schema, "tag")
	if opsLegacy[0].RowCol != &schema.Columns[balIdx] {
		t.Fatalf("opsLegacy[0].RowCol does not point directly into schema.Columns[%d]", balIdx)
	}
	if opsLegacy[1].RowCol != &schema.Columns[scoreIdx] {
		t.Fatalf("opsLegacy[1].RowCol does not point directly into schema.Columns[%d]", scoreIdx)
	}
	if opsLegacy[2].RowCol != &schema.Columns[tagIdx] {
		t.Fatalf("opsLegacy[2].RowCol does not point directly into schema.Columns[%d]", tagIdx)
	}

	// 2. compileUpdateOpsWithMgrInto reuses caller stack backing array for <=4 assignments.
	var stackBuf [4]compiledUpdateOp
	opsInto, err := compileUpdateOpsWithMgrInto(stackBuf[:0], ctx, stmt.Assignments, params, schema, conn.mgr, stmt.Table)
	if err != nil {
		t.Fatalf("compileUpdateOpsWithMgrInto: %v", err)
	}
	if len(opsInto) != len(opsLegacy) {
		t.Fatalf("len(opsInto)=%d != len(opsLegacy)=%d", len(opsInto), len(opsLegacy))
	}
	if &opsInto[0] != &stackBuf[0] {
		t.Fatalf("compileUpdateOpsWithMgrInto did not reuse caller stack buffer")
	}
	for i := range opsLegacy {
		if opsInto[i].Path != opsLegacy[i].Path ||
			opsInto[i].Kind != opsLegacy[i].Kind ||
			opsInto[i].DeltaI64 != opsLegacy[i].DeltaI64 ||
			opsInto[i].DeltaF64 != opsLegacy[i].DeltaF64 ||
			opsInto[i].RowCol != opsLegacy[i].RowCol {
			t.Fatalf("op[%d] mismatch: into=%+v legacy=%+v", i, opsInto[i], opsLegacy[i])
		}
	}

	// 3. Overflowing dst capacity (>cap) allocates cleanly without panicking or corrupting dst.
	var tinyBuf [1]compiledUpdateOp
	opsGrown, err := compileUpdateOpsWithMgrInto(tinyBuf[:0], ctx, stmt.Assignments, params, schema, conn.mgr, stmt.Table)
	if err != nil {
		t.Fatalf("compileUpdateOpsWithMgrInto tinyBuf: %v", err)
	}
	if len(opsGrown) != 3 || &opsGrown[0] == &tinyBuf[0] {
		t.Fatalf("expected fresh slice allocation when len(assignments) > cap(dst)")
	}

	// 4. Schema must remain completely unmodified (read-only guarantee on *op.RowCol).
	for i := range schemaBefore {
		if schema.Columns[i] != schemaBefore[i] {
			t.Fatalf("schema.Columns[%d] mutated: before=%+v after=%+v", i, schemaBefore[i], schema.Columns[i])
		}
	}

	// 5. Parity for error cases (exact case match, nested JSON vs non-JSON, _id, generated, overflow, type mismatch).
	errCases := []struct {
		name   string
		sql    string
		params []ParamValue
	}{
		{"unknown_col", `UPDATE w13_2_upd SET Balance = 1 WHERE id = 1`, nil}, // exact c.Name == name
		{"update_id", `UPDATE w13_2_upd SET _id = 'x' WHERE id = 1`, nil},
		{"nested_non_json", `UPDATE w13_2_upd SET balance.a = 1 WHERE id = 1`, nil},
		{"nested_pk", `UPDATE w13_2_upd SET id.a = 1 WHERE id = 1`, nil},
		{"generated_write", `UPDATE w13_2_upd SET gen_double = 5 WHERE id = 1`, nil},
		{"min_int64_sub_overflow", `UPDATE w13_2_upd SET balance = balance - $1 WHERE id = 1`, []ParamValue{{Val: query.Int64Value(math.MinInt64)}}},
		{"float_inc_on_int64", `UPDATE w13_2_upd SET balance = balance + $1 WHERE id = 1`, []ParamValue{{Val: query.Float64Value(1.25)}}},
		{"int_inc_on_text", `UPDATE w13_2_upd SET tag = tag + $1 WHERE id = 1`, []ParamValue{{Val: query.Int64Value(1)}}},
		{"nan_inc", `UPDATE w13_2_upd SET score = score + $1 WHERE id = 1`, []ParamValue{{Val: query.Float64Value(math.NaN())}}},
	}
	for _, tc := range errCases {
		p, err := Parse(tc.sql)
		if err != nil {
			t.Fatalf("%s parse: %v", tc.name, err)
		}
		u := p.(*UpdateStmt)
		var buf [4]compiledUpdateOp
		if _, err := compileUpdateOpsWithMgrInto(buf[:0], ctx, u.Assignments, tc.params, schema, conn.mgr, u.Table); err == nil {
			t.Fatalf("%s: expected error, got nil", tc.name)
		}
	}

	// Nested JSON path and generated column DEFAULT skip remain valid.
	pOK, err := Parse(`UPDATE w13_2_upd SET meta.k = 'v', gen_double = DEFAULT WHERE id = 1`)
	if err != nil {
		t.Fatalf("parse ok: %v", err)
	}
	var okBuf [4]compiledUpdateOp
	opsOK, err := compileUpdateOpsWithMgrInto(okBuf[:0], ctx, pOK.(*UpdateStmt).Assignments, nil, schema, conn.mgr, "w13_2_upd")
	if err != nil || len(opsOK) != 1 || opsOK[0].Path != "meta.k" || opsOK[0].RowCol != nil {
		t.Fatalf("nested JSON + generated DEFAULT unexpected: ops=%+v err=%v", opsOK, err)
	}

	// 6. Allocation assertion: 0 allocs/op on warm parameterized compileUpdateOpsWithMgrInto.
	// Warm types cache once first.
	_, _ = compileUpdateOpsWithMgrInto(stackBuf[:0], ctx, stmt.Assignments, params, schema, conn.mgr, stmt.Table)
	allocs := testing.AllocsPerRun(200, func() {
		var localBuf [4]compiledUpdateOp
		ops, err := compileUpdateOpsWithMgrInto(localBuf[:0], ctx, stmt.Assignments, params, schema, conn.mgr, stmt.Table)
		if err != nil || len(ops) != 3 {
			t.Fatalf("compileUpdateOpsWithMgrInto failed: len=%d err=%v", len(ops), err)
		}
	})
	if allocs != 0 {
		t.Fatalf("compileUpdateOpsWithMgrInto allocs = %v, want 0", allocs)
	}
}

func TestW13_2_FilterTemplateV1IncOpsForRawDocWithProj_FastProjParityAndZeroAlloc(t *testing.T) {
	conn, db := w13_2OpenConnectorAndDB(t)
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, `CREATE TABLE w13_2_inc (
		id BIGINT PRIMARY KEY,
		balance BIGINT,
		bonus BIGINT,
		score DOUBLE PRECISION,
		extra JSON
	) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO w13_2_inc (id, balance, bonus, score, extra) VALUES
		(1, 100, 20, 1.5, '{"cnt": 5}'),
		(2, NULL, 5, NULL, '{"cnt": 1}')`); err != nil {
		t.Fatalf("INSERT initial: %v", err)
	}
	if _, err := db.ExecContext(ctx, `ALTER TABLE w13_2_inc ADD COLUMN later_col BIGINT`); err != nil {
		t.Fatalf("ALTER TABLE: %v", err)
	}
	// Row 3 written AFTER ALTER TABLE uses the new canonical rowTemplateID (fast-projection hit).
	if _, err := db.ExecContext(ctx, `INSERT INTO w13_2_inc (id, balance, bonus, score, extra, later_col) VALUES
		(3, 50, 10, 2.5, '{"cnt": 9}', 7),
		(4, NULL, NULL, 3.0, '{"cnt": 2}', NULL)`); err != nil {
		t.Fatalf("INSERT post-alter: %v", err)
	}

	col, err := conn.mgr.OpenCollection("w13_2_inc")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	schema := col.MetaView().Options.RowSchema
	balCol := &schema.Columns[rowSchemaColumnIndexByName(schema, "balance")]
	bonusCol := &schema.Columns[rowSchemaColumnIndexByName(schema, "bonus")]
	laterCol := &schema.Columns[rowSchemaColumnIndexByName(schema, "later_col")]

	loadRaw := func(id int64) []byte {
		t.Helper()
		raw, found, err := col.GetInto(encodeInt64PKID(id), nil)
		if err != nil || !found {
			t.Fatalf("GetInto(%d): found=%v err=%v", id, found, err)
		}
		return raw
	}
	raw1 := loadRaw(1) // older templateID (pre-ALTER) -> fallback path
	raw2 := loadRaw(2) // older templateID + NULL balance -> fallback path
	raw3 := loadRaw(3) // canonical rowTemplateID -> fast-projection path
	raw4 := loadRaw(4) // canonical rowTemplateID + NULLs -> fast-projection path

	// Shared projector covers all paths for ground-truth reference comparison.
	projPaths := []string{"balance", "bonus", "later_col", "extra.cnt"}
	sharedProj, err := col.NewRowFieldProjector(projPaths, collections.RowFieldProjectorOptions{})
	if err != nil {
		t.Fatalf("NewRowFieldProjector: %v", err)
	}
	defer func() { _ = sharedProj.Close() }()

	checkParity := func(label string, raw []byte, ops []compiledUpdateOp, wantLen int, wantErr bool) {
		t.Helper()
		want, errWant := filterTemplateV1IncOpsForRawDocWithProj(col, raw, ops, sharedProj, projPaths)
		gotNil, errNil := filterTemplateV1IncOpsForRawDocWithProj(col, raw, ops, nil, nil)
		if (errWant != nil) != wantErr || (errNil != nil) != wantErr {
			t.Fatalf("%s error mismatch: wantErr=%v shared=%v nil=%v", label, wantErr, errWant, errNil)
		}
		if wantErr {
			return
		}
		if len(want) != wantLen || len(gotNil) != wantLen {
			t.Fatalf("%s len mismatch: shared=%d nil=%d want=%d", label, len(want), len(gotNil), wantLen)
		}
		for i := range want {
			if want[i].Path != gotNil[i].Path ||
				want[i].Kind != gotNil[i].Kind ||
				want[i].DeltaI64 != gotNil[i].DeltaI64 ||
				want[i].Val.Kind != gotNil[i].Val.Kind ||
				want[i].Val.I64 != gotNil[i].Val.I64 ||
				want[i].Val.U64 != gotNil[i].Val.U64 ||
				want[i].Val.F64 != gotNil[i].Val.F64 {
				t.Fatalf("%s op[%d] mismatch: shared=%+v nil=%+v", label, i, want[i], gotNil[i])
			}
		}
	}

	opsTwo := []compiledUpdateOp{
		{Path: "balance", Kind: updateOpInc, DeltaI64: 10, RowCol: balCol},
		{Path: "later_col", Kind: updateOpInc, DeltaI64: 3, RowCol: laterCol},
	}
	// Pre-ALTER row 1: balance=100 (kept), later_col missing (skipped) -> 1 op.
	checkParity("pre_alter_row1", raw1, opsTwo, 1, false)
	// Pre-ALTER row 2: balance=NULL (skipped), later_col missing (skipped) -> 0 ops.
	checkParity("pre_alter_row2_null", raw2, opsTwo, 0, false)
	// Post-ALTER canonical row 3: balance=50 (kept), later_col=7 (kept) -> 2 ops.
	checkParity("canonical_row3", raw3, opsTwo, 2, false)
	// Post-ALTER canonical row 4: both NULL -> 0 ops.
	checkParity("canonical_row4_null", raw4, opsTwo, 0, false)

	// Nested JSON path must fall back cleanly to NewRowFieldProjector.
	opsJSON := []compiledUpdateOp{
		{Path: "extra.cnt", Kind: updateOpInc, DeltaI64: 2},
		{Path: "balance", Kind: updateOpInc, DeltaI64: 1, RowCol: balCol},
	}
	checkParity("json_fallback_row3", raw3, opsJSON, 2, false)

	// Uint64 increment rewrite parity on fast path.
	opsUint := []compiledUpdateOp{
		{Path: "balance", Kind: updateOpInc, DeltaU64: 15, IsUint: true, RowCol: balCol},
	}
	checkParity("uint_rewrite_row3", raw3, opsUint, 1, false)

	// >8 inc ops must fall back cleanly past stack [8] limit.
	opsNine := make([]compiledUpdateOp, 9)
	for i := range opsNine {
		opsNine[i] = compiledUpdateOp{Path: "balance", Kind: updateOpInc, DeltaI64: 1, RowCol: balCol}
	}
	checkParity("nine_ops_fallback", raw3, opsNine, 9, false)

	// Overflow error parity on canonical fast path.
	opsOverflow := []compiledUpdateOp{
		{Path: "balance", Kind: updateOpInc, DeltaI64: math.MaxInt64, RowCol: balCol},
	}
	checkParity("overflow_row3", raw3, opsOverflow, 0, true)

	// Malformed raw bytes must return error cleanly.
	if _, err := filterTemplateV1IncOpsForRawDocWithProj(col, []byte("not-a-valid-td1"), opsTwo[:1], nil, nil); err == nil {
		t.Fatalf("expected error on malformed raw document")
	}

	// Verify 0 allocs/op on warm canonical slotted row when proj == nil!
	opsSingle := []compiledUpdateOp{
		{Path: "balance", Kind: updateOpInc, DeltaI64: 10, RowCol: balCol},
		{Path: "bonus", Kind: updateOpInc, DeltaI64: 5, RowCol: bonusCol},
	}
	allocs := testing.AllocsPerRun(200, func() {
		got, err := filterTemplateV1IncOpsForRawDocWithProj(col, raw3, opsSingle, nil, nil)
		if err != nil || len(got) != 2 {
			t.Fatalf("filterTemplateV1IncOpsForRawDocWithProj failed: len=%d err=%v", len(got), err)
		}
	})
	if allocs != 0 {
		t.Fatalf("filterTemplateV1IncOpsForRawDocWithProj (nil proj, canonical row) allocs = %v, want 0", allocs)
	}

	// End-to-end SQL UPDATE parity on both pre-ALTER and post-ALTER rows.
	if _, err := db.ExecContext(ctx, `UPDATE w13_2_inc SET balance = balance + 10, later_col = later_col + 5 WHERE id = 3`); err != nil {
		t.Fatalf("UPDATE row 3: %v", err)
	}
	var gotBal, gotLater int64
	if err := db.QueryRowContext(ctx, `SELECT balance, later_col FROM w13_2_inc WHERE id = 3`).Scan(&gotBal, &gotLater); err != nil {
		t.Fatalf("SELECT row 3: %v", err)
	}
	if gotBal != 60 || gotLater != 12 {
		t.Fatalf("row 3 after UPDATE: balance=%d later_col=%d, want 60, 12", gotBal, gotLater)
	}

	// Regression: same-tx RYOW (staged TD1I/TD1H insert followed by UPDATE col = col + delta
	// in the same transaction) and direct non-TD1D (TD1I/raw JSON) inputs must fall back
	// cleanly to RowFieldProjector without returning malformed template-v1 stored document.
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx RYOW: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO w13_2_inc (id, balance, bonus, score, extra, later_col) VALUES (50, 200, 10, 1.0, '{"cnt": 1}', 4), (51, NULL, 10, 1.0, '{"cnt": 1}', NULL)`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("RYOW INSERT: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE w13_2_inc SET balance = balance + 25, later_col = later_col + 6 WHERE id = 50`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("RYOW UPDATE row 50: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE w13_2_inc SET balance = balance + 25 WHERE id = 51`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("RYOW UPDATE row 51 NULL: %v", err)
	}
	var ryowBal, ryowLater int64
	if err := tx.QueryRowContext(ctx, `SELECT balance, later_col FROM w13_2_inc WHERE id = 50`).Scan(&ryowBal, &ryowLater); err != nil {
		_ = tx.Rollback()
		t.Fatalf("RYOW SELECT row 50: %v", err)
	}
	if ryowBal != 225 || ryowLater != 10 {
		_ = tx.Rollback()
		t.Fatalf("RYOW row 50 = (%d, %d), want (225, 10)", ryowBal, ryowLater)
	}
	var ryowNull sql.NullInt64
	if err := tx.QueryRowContext(ctx, `SELECT balance FROM w13_2_inc WHERE id = 51`).Scan(&ryowNull); err != nil {
		_ = tx.Rollback()
		t.Fatalf("RYOW SELECT row 51: %v", err)
	}
	if ryowNull.Valid {
		_ = tx.Rollback()
		t.Fatalf("RYOW row 51 NULL balance unexpectedly became %d", ryowNull.Int64)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("RYOW Commit: %v", err)
	}

	// Direct TD1I staged bytes (non-TD1D) on warm row collection must match sharedProj.
	td1iDocs, _, err := encodeRowSchemaValuesForTx(schema, [][]collections.RowValue{{
		collections.RowInt64(60),
		collections.RowInt64(77),
		collections.RowInt64(3),
		collections.RowFloat64(1.0),
		collections.RowJSON([]byte(`{"cnt":1}`)),
		collections.RowNull(),
	}}, collections.DocumentFormatTemplateV1)
	if err != nil || len(td1iDocs) != 1 {
		t.Fatalf("encodeRowSchemaValuesForTx TD1I: len=%d err=%v", len(td1iDocs), err)
	}
	checkParity("staged_td1i_non_td1d", td1iDocs[0], opsTwo, 1, false)

	// Direct raw JSON bytes on JSON-format collection must fall back cleanly to RowFieldProjector.
	if _, err := conn.mgr.CreateCollection(&collections.CollectionMeta{
		Name: "w13_2_inc_json",
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatJSON,
		},
	}); err != nil {
		t.Fatalf("CreateCollection w13_2_inc_json: %v", err)
	}
	colJSON, err := conn.mgr.OpenCollection("w13_2_inc_json")
	if err != nil {
		t.Fatalf("OpenCollection w13_2_inc_json: %v", err)
	}
	rawJSON := []byte(`{"id":1,"balance":100}`)
	gotJSONOps, err := filterTemplateV1IncOpsForRawDocWithProj(colJSON, rawJSON, opsTwo[:1], nil, nil)
	if err != nil || len(gotJSONOps) != 1 {
		t.Fatalf("filterTemplateV1IncOpsForRawDocWithProj raw JSON: len=%d err=%v", len(gotJSONOps), err)
	}
	rawJSONNull := []byte(`{"id":1,"balance":null}`)
	gotJSONNullOps, err := filterTemplateV1IncOpsForRawDocWithProj(colJSON, rawJSONNull, opsTwo[:1], nil, nil)
	if err != nil || len(gotJSONNullOps) != 0 {
		t.Fatalf("filterTemplateV1IncOpsForRawDocWithProj raw JSON null: len=%d err=%v", len(gotJSONNullOps), err)
	}

	// Regression (PR #1543 review): paths containing backslashes must bypass fast
	// projection so backslash escape decoding matches RowFieldProjector/TemplateV1.
	// Collection has BOTH single-backslash (`a\b`) and double-backslash (`a\\b`) columns
	// with opposite NULL/non-NULL values across rows.
	bsSchema := &collections.RowSchema{
		OrderedPrimaryKeyIDs: true,
		Columns: []collections.RowColumnDef{
			{Name: "id", Type: collections.RowColInt64, PrimaryKey: true},
			{Name: `a\b`, Type: collections.RowColInt64, Nullable: true},
			{Name: `a\\b`, Type: collections.RowColInt64, Nullable: true},
		},
	}
	if _, err := conn.mgr.CreateCollection(&collections.CollectionMeta{
		Name: "w13_2_inc_bs",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineRow,
			DocumentFormat: collections.DocumentFormatTemplateV1,
			RowSchema:      bsSchema,
		},
	}); err != nil {
		t.Fatalf("CreateCollection w13_2_inc_bs: %v", err)
	}
	colBS, err := conn.mgr.OpenCollection("w13_2_inc_bs")
	if err != nil {
		t.Fatalf("OpenCollection w13_2_inc_bs: %v", err)
	}
	if _, err := colBS.InsertRowBatch(
		[][]byte{encodeInt64PKID(1), encodeInt64PKID(2)},
		[][]collections.RowValue{
			{collections.RowInt64(1), collections.RowNull(), collections.RowInt64(100)},
			{collections.RowInt64(2), collections.RowInt64(50), collections.RowNull()},
		},
	); err != nil {
		t.Fatalf("InsertRowBatch w13_2_inc_bs: %v", err)
	}
	schemaBS := colBS.MetaView().Options.RowSchema
	colBS2 := &schemaBS.Columns[rowSchemaColumnIndexByName(schemaBS, `a\\b`)]
	rawBS1, found, err := colBS.GetInto(encodeInt64PKID(1), nil)
	if err != nil || !found {
		t.Fatalf("GetInto bs row 1: found=%v err=%v", found, err)
	}
	rawBS2, found, err := colBS.GetInto(encodeInt64PKID(2), nil)
	if err != nil || !found {
		t.Fatalf("GetInto bs row 2: found=%v err=%v", found, err)
	}
	// Path `a\\b` decodes via RowFieldProjector backslash escaping to column `a\b`.
	bsPaths := []string{`a\\b`}
	bsProj, err := colBS.NewRowFieldProjector(bsPaths, collections.RowFieldProjectorOptions{})
	if err != nil {
		t.Fatalf("NewRowFieldProjector bs: %v", err)
	}
	defer func() { _ = bsProj.Close() }()
	opsBS := []compiledUpdateOp{
		{Path: `a\\b`, Kind: updateOpInc, DeltaI64: 10, RowCol: colBS2},
	}
	for _, tc := range []struct {
		name    string
		raw     []byte
		wantLen int
	}{
		{"bs_row1_single_null_double_100", rawBS1, 0},
		{"bs_row2_single_50_double_null", rawBS2, 1},
	} {
		want, errWant := filterTemplateV1IncOpsForRawDocWithProj(colBS, tc.raw, opsBS, bsProj, bsPaths)
		got, errGot := filterTemplateV1IncOpsForRawDocWithProj(colBS, tc.raw, opsBS, nil, nil)
		if (errWant != nil) != (errGot != nil) {
			t.Fatalf("%s error mismatch: want=%v got=%v", tc.name, errWant, errGot)
		}
		if errWant != nil {
			t.Fatalf("%s unexpected error: %v", tc.name, errWant)
		}
		if len(want) != tc.wantLen || len(got) != tc.wantLen {
			t.Fatalf("%s len mismatch: want=%d got=%d expected=%d", tc.name, len(want), len(got), tc.wantLen)
		}
	}
}

func TestW13_2_PrepareInsertRowSchemaCore_Pooled1RowAndBoundaries(t *testing.T) {
	conn, db := w13_2OpenConnectorAndDB(t)
	ctx := context.Background()

	// Exercise <=16 cols (4 and exact boundary 16) and >16 cols (17),
	// both explicit column list and positional INSERT.
	for _, numCols := range []int{4, 16, 17} {
		tbl := fmt.Sprintf("w13_2_ins_%d", numCols)
		if _, err := db.ExecContext(ctx, w13_2MakeWideTableDDL(tbl, numCols)); err != nil {
			t.Fatalf("CREATE TABLE %s: %v", tbl, err)
		}
		col, err := conn.mgr.OpenCollection(tbl)
		if err != nil {
			t.Fatalf("OpenCollection %s: %v", tbl, err)
		}
		schema := col.Meta().Options.RowSchema

		for _, positional := range []bool{false, true} {
			idVal := int64(100)
			if positional {
				idVal = 200
			}
			parsed, err := Parse(w13_2MakeWideInsertSQL(tbl, numCols, positional, idVal))
			if err != nil {
				t.Fatalf("Parse %s pos=%v: %v", tbl, positional, err)
			}
			stmt := parsed.(*InsertStmt)

			// Pooled 1-row insert + commit + release + verify clearing.
			ids, rows, lease, err := prepareInsertRowSchemaCore(ctx, conn.mgr, col, schema, stmt, nil, -1, true)
			if err != nil {
				t.Fatalf("prepareInsertRowSchemaCore pooled %s pos=%v: %v", tbl, positional, err)
			}
			if lease.single == nil {
				t.Fatalf("%s pos=%v: expected pooled single-row lease", tbl, positional)
			}
			singlePtr := lease.single
			if len(ids) != 1 || len(rows) != 1 || len(rows[0]) != numCols {
				t.Fatalf("%s pos=%v: unexpected shape ids=%d rows=%d cols=%d", tbl, positional, len(ids), len(rows), len(rows[0]))
			}
			idCopy := append([]byte(nil), ids[0]...)
			if _, err := col.InsertRowBatch(ids, rows); err != nil {
				lease.release()
				t.Fatalf("InsertRowBatch %s pos=%v: %v", tbl, positional, err)
			}
			lease.release()

			// Double-release must be an idempotent no-op, and pooled struct must be zeroed.
			if lease.single != nil {
				t.Fatalf("lease.single not cleared on release")
			}
			if singlePtr.ids[0] != nil || singlePtr.rowValues[0] != nil || singlePtr.idBytes != ([16]byte{}) {
				t.Fatalf("single lease not cleared on release: %+v", singlePtr)
			}
			for ci, rv := range singlePtr.cells {
				if rv.String != "" || rv.Bytes != nil || rv.Float32Vector != nil || rv.IsNull || rv.Int64 != 0 {
					t.Fatalf("single.cells[%d] not cleared: %+v", ci, rv)
				}
			}
			lease.release() // idempotent

			// Second insert immediately reuses pool; verify first committed row is uncorrupted.
			parsed2, err := Parse(w13_2MakeWideInsertSQL(tbl, numCols, positional, idVal+1))
			if err != nil {
				t.Fatalf("Parse2: %v", err)
			}
			ids2, rows2, lease2, err := prepareInsertRowSchemaCore(ctx, conn.mgr, col, schema, parsed2.(*InsertStmt), nil, -1, true)
			if err != nil {
				t.Fatalf("prepare2: %v", err)
			}
			if _, err := col.InsertRowBatch(ids2, rows2); err != nil {
				lease2.release()
				t.Fatalf("InsertRowBatch2: %v", err)
			}
			lease2.release()

			// Verify row 1 and row 2 in DB both hold their exact original values.
			var gotC1 int64
			var gotC2 string
			if err := db.QueryRowContext(ctx, fmt.Sprintf("SELECT c1, c2 FROM %s WHERE id = %d", tbl, idVal)).Scan(&gotC1, &gotC2); err != nil {
				t.Fatalf("SELECT row1 %s: %v", tbl, err)
			}
			if gotC1 != idVal*10+1 || gotC2 != fmt.Sprintf("v_%d_2", idVal) {
				t.Fatalf("row1 corrupted: c1=%d c2=%q", gotC1, gotC2)
			}
			if bytes.Equal(idCopy, encodeInt64PKID(idVal+1)) {
				t.Fatalf("idCopy unexpectedly matched row 2 id")
			}
		}

		// Unpooled (usePool=false) must produce independent allocations across back-to-back calls.
		pA, _ := Parse(w13_2MakeWideInsertSQL(tbl, numCols, false, 301))
		pB, _ := Parse(w13_2MakeWideInsertSQL(tbl, numCols, false, 302))
		idsA, rowsA, err := prepareInsertRowSchema(ctx, conn.mgr, col, schema, pA.(*InsertStmt), nil, -1)
		if err != nil {
			t.Fatalf("unpooled A: %v", err)
		}
		idsB, rowsB, err := prepareInsertRowSchema(ctx, conn.mgr, col, schema, pB.(*InsertStmt), nil, -1)
		if err != nil {
			t.Fatalf("unpooled B: %v", err)
		}
		if bytes.Equal(idsA[0], idsB[0]) || rowsA[0][0].Int64 != 301 || rowsB[0][0].Int64 != 302 {
			t.Fatalf("unpooled isolation failed: A=%d B=%d", rowsA[0][0].Int64, rowsB[0][0].Int64)
		}
	}

	// Error cleanup: error after borrowing single lease must release it cleanly.
	col4, err := conn.mgr.OpenCollection("w13_2_ins_4")
	if err != nil {
		t.Fatalf("OpenCollection w13_2_ins_4: %v", err)
	}
	schema4 := col4.Meta().Options.RowSchema
	pErr, err := Parse(`INSERT INTO w13_2_ins_4 (id, c1, c2, c3) VALUES (999, NULL, 'x', true)`)
	if err != nil {
		t.Fatalf("Parse error stmt: %v", err)
	}
	_, _, errLease, err := prepareInsertRowSchemaCore(ctx, conn.mgr, col4, schema4, pErr.(*InsertStmt), nil, -1, true)
	if err == nil {
		t.Fatalf("expected NOT NULL error")
	}
	if errLease.single != nil {
		t.Fatalf("expected lease.single released on error")
	}

	// Multi-row pooled insert still uses slab pool (single == nil).
	pMulti, err := Parse(`INSERT INTO w13_2_ins_4 (id, c1, c2, c3) VALUES (501, 1, 'a', true), (502, 2, 'b', false)`)
	if err != nil {
		t.Fatalf("Parse multi: %v", err)
	}
	idsM, rowsM, leaseM, err := prepareInsertRowSchemaCore(ctx, conn.mgr, col4, schema4, pMulti.(*InsertStmt), nil, -1, true)
	if err != nil {
		t.Fatalf("prepare multi: %v", err)
	}
	if leaseM.single != nil || len(idsM) != 2 || len(rowsM) != 2 {
		t.Fatalf("unexpected multi-row pooled state: single=%v ids=%d rows=%d", leaseM.single, len(idsM), len(rowsM))
	}
	leaseM.release()

	// Implicit _id + separate numeric PRIMARY KEY must verify explicit _id vs pkID cleanly!
	pDualConflict, err := Parse(`INSERT INTO w13_2_ins_4 (_id, id, c1, c2, c3) VALUES ('wrong-id', 2, 10, 'a', true)`)
	if err != nil {
		t.Fatalf("Parse dual conflict: %v", err)
	}
	if _, _, _, err := prepareInsertRowSchemaCore(ctx, conn.mgr, col4, schema4, pDualConflict.(*InsertStmt), nil, 0, true); err == nil {
		t.Fatalf("expected _id/pk conflict error when _id='wrong-id' and id=2")
	}
	pDualMatch, err := Parse(fmt.Sprintf(`INSERT INTO w13_2_ins_4 (_id, id, c1, c2, c3) VALUES ('%s', 7, 10, 'a', true)`, string(encodeInt64PKID(7))))
	if err != nil {
		t.Fatalf("Parse dual match: %v", err)
	}
	idsD, rowsD, leaseD, err := prepareInsertRowSchemaCore(ctx, conn.mgr, col4, schema4, pDualMatch.(*InsertStmt), nil, 0, true)
	if err != nil {
		t.Fatalf("dual match failed: %v", err)
	}
	if !bytes.Equal(idsD[0], encodeInt64PKID(7)) || len(rowsD) != 1 {
		leaseD.release()
		t.Fatalf("dual match unexpected id=%q", string(idsD[0]))
	}
	leaseD.release()

	// Zero-alloc check on warm 1-row parameterized pooled insert (4 numeric/bool cols).
	if _, err := db.ExecContext(ctx, `CREATE TABLE w13_2_ins_num (id BIGINT PRIMARY KEY, src BIGINT NOT NULL, dst BIGINT NOT NULL, active BOOLEAN NOT NULL) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE w13_2_ins_num: %v", err)
	}
	colNum, err := conn.mgr.OpenCollection("w13_2_ins_num")
	if err != nil {
		t.Fatalf("OpenCollection w13_2_ins_num: %v", err)
	}
	schemaNum := colNum.Meta().Options.RowSchema
	pParamNum, err := Parse(`INSERT INTO w13_2_ins_num (id, src, dst, active) VALUES ($1, $2, $3, $4)`)
	if err != nil {
		t.Fatalf("Parse param num: %v", err)
	}
	stmtParamNum := pParamNum.(*InsertStmt)
	paramsNum := []ParamValue{
		{Val: query.Int64Value(777)},
		{Val: query.Int64Value(12)},
		{Val: query.Int64Value(34)},
		{Val: query.BoolValue(true)},
	}
	// Warm pool and enum cache.
	_, _, warmLease, err := prepareInsertRowSchemaCore(ctx, conn.mgr, colNum, schemaNum, stmtParamNum, paramsNum, -1, true)
	if err != nil {
		t.Fatalf("warm prepare: %v", err)
	}
	warmLease.release()

	allocs := testing.AllocsPerRun(200, func() {
		ids, rows, l, err := prepareInsertRowSchemaCore(ctx, conn.mgr, colNum, schemaNum, stmtParamNum, paramsNum, -1, true)
		if err != nil || len(ids) != 1 || len(rows) != 1 {
			t.Fatalf("prepareInsertRowSchemaCore: ids=%d rows=%d err=%v", len(ids), len(rows), err)
		}
		l.release()
	})
	if allocs != 0 {
		t.Fatalf("prepareInsertRowSchemaCore (1-row pooled, 4 numeric/bool cols) allocs = %v, want 0", allocs)
	}

	pParam, err := Parse(`INSERT INTO w13_2_ins_4 (id, c1, c2, c3) VALUES ($1, $2, $3, $4)`)
	if err != nil {
		t.Fatalf("Parse param: %v", err)
	}
	stmtParam := pParam.(*InsertStmt)

	// Concurrent -race check across 8 goroutines sharing insertSingleRowLeasePool.
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for g := 0; g < 8; g++ {
		g := g
		wg.Add(1)
		go func() {
			defer wg.Done()
			localParams := []ParamValue{
				{Val: query.Int64Value(int64(10000 + g*100))},
				{Val: query.Int64Value(int64(g))},
				{Val: query.StringValue(fmt.Sprintf("g%d", g))},
				{Val: query.BoolValue(g%2 == 0)},
			}
			for iter := 0; iter < 100; iter++ {
				id := int64(10000 + g*100 + iter)
				localParams[0].Val = query.Int64Value(id)
				ids, rows, l, err := prepareInsertRowSchemaCore(ctx, conn.mgr, col4, schema4, stmtParam, localParams, -1, true)
				if err != nil {
					errCh <- err
					return
				}
				if !bytes.Equal(ids[0], encodeInt64PKID(id)) || rows[0][0].Int64 != id {
					l.release()
					errCh <- fmt.Errorf("race mismatch g=%d iter=%d got=%d", g, iter, rows[0][0].Int64)
					return
				}
				l.release()
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent pooled 1-row insert error: %v", err)
	}
}

func BenchmarkW13_2_CompileUpdateOpsWithMgr(b *testing.B) {
	conn, db := w13_2OpenConnectorAndDB(b)
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, `CREATE TABLE bench_w13_2_upd (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL, tag TEXT NOT NULL) ENGINE = row`); err != nil {
		b.Fatalf("CREATE TABLE: %v", err)
	}
	col, err := conn.mgr.OpenCollection("bench_w13_2_upd")
	if err != nil {
		b.Fatalf("OpenCollection: %v", err)
	}
	schema := col.Meta().Options.RowSchema
	parsed, err := Parse(`UPDATE bench_w13_2_upd SET balance = balance - $1, tag = $2 WHERE id = $3`)
	if err != nil {
		b.Fatalf("Parse: %v", err)
	}
	stmt := parsed.(*UpdateStmt)
	params := []ParamValue{
		{Val: query.Int64Value(10)},
		{Val: query.StringValue("ok")},
		{Val: query.Int64Value(42)},
	}
	// Warm enum cache.
	if _, err := compileUpdateOpsWithMgr(ctx, stmt.Assignments, params, schema, conn.mgr, stmt.Table); err != nil {
		b.Fatalf("warm: %v", err)
	}

	b.Run("Wrapper", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			ops, err := compileUpdateOpsWithMgr(ctx, stmt.Assignments, params, schema, conn.mgr, stmt.Table)
			if err != nil || len(ops) != 2 {
				b.Fatalf("compileUpdateOpsWithMgr: len=%d err=%v", len(ops), err)
			}
		}
	})

	b.Run("IntoStack4", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var buf [4]compiledUpdateOp
			ops, err := compileUpdateOpsWithMgrInto(buf[:0], ctx, stmt.Assignments, params, schema, conn.mgr, stmt.Table)
			if err != nil || len(ops) != 2 {
				b.Fatalf("compileUpdateOpsWithMgrInto: len=%d err=%v", len(ops), err)
			}
		}
	})
}

func BenchmarkW13_2_FilterTemplateV1IncOpsForRawDoc(b *testing.B) {
	conn, db := w13_2OpenConnectorAndDB(b)
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, `CREATE TABLE bench_w13_2_inc (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL, bonus BIGINT NOT NULL) ENGINE = row`); err != nil {
		b.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO bench_w13_2_inc (id, balance, bonus) VALUES (1, 1000, 50)`); err != nil {
		b.Fatalf("INSERT: %v", err)
	}
	col, err := conn.mgr.OpenCollection("bench_w13_2_inc")
	if err != nil {
		b.Fatalf("OpenCollection: %v", err)
	}
	schema := col.MetaView().Options.RowSchema
	balCol := &schema.Columns[rowSchemaColumnIndexByName(schema, "balance")]
	raw, found, err := col.GetInto(encodeInt64PKID(1), nil)
	if err != nil || !found {
		b.Fatalf("GetInto: found=%v err=%v", found, err)
	}
	ops := []compiledUpdateOp{
		{Path: "balance", Kind: updateOpInc, DeltaI64: -10, RowCol: balCol},
	}

	b.Run("NilProj", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			got, err := filterTemplateV1IncOpsForRawDocWithProj(col, raw, ops, nil, nil)
			if err != nil || len(got) != 1 {
				b.Fatalf("filterTemplateV1IncOpsForRawDocWithProj: len=%d err=%v", len(got), err)
			}
		}
	})
}

func BenchmarkW13_2_PrepareInsertRowSchemaCore_1Row(b *testing.B) {
	conn, db := w13_2OpenConnectorAndDB(b)
	ctx := context.Background()

	// Numeric/bool 4-col table (matches P4 transfers/accounts hot insert shape: 0 allocs/op).
	if _, err := db.ExecContext(ctx, `CREATE TABLE bench_w13_2_ins_num (id BIGINT PRIMARY KEY, src BIGINT NOT NULL, dst BIGINT NOT NULL, amount BIGINT NOT NULL) ENGINE = row`); err != nil {
		b.Fatalf("CREATE TABLE num: %v", err)
	}
	colNum, err := conn.mgr.OpenCollection("bench_w13_2_ins_num")
	if err != nil {
		b.Fatalf("OpenCollection num: %v", err)
	}
	schemaNum := colNum.Meta().Options.RowSchema
	pNum, err := Parse(`INSERT INTO bench_w13_2_ins_num (id, src, dst, amount) VALUES ($1, $2, $3, $4)`)
	if err != nil {
		b.Fatalf("Parse num: %v", err)
	}
	stmtNum := pNum.(*InsertStmt)
	paramsNum := []ParamValue{
		{Val: query.Int64Value(42)},
		{Val: query.Int64Value(1)},
		{Val: query.Int64Value(2)},
		{Val: query.Int64Value(500)},
	}
	if _, _, l, err := prepareInsertRowSchemaCore(ctx, conn.mgr, colNum, schemaNum, stmtNum, paramsNum, -1, true); err != nil {
		b.Fatalf("warm num: %v", err)
	} else {
		l.release()
	}
	b.Run("Pooled_4ColsNumeric", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			ids, rows, lease, err := prepareInsertRowSchemaCore(ctx, conn.mgr, colNum, schemaNum, stmtNum, paramsNum, -1, true)
			if err != nil || len(ids) != 1 || len(rows) != 1 {
				b.Fatalf("prepareInsertRowSchemaCore: ids=%d rows=%d err=%v", len(ids), len(rows), err)
			}
			lease.release()
		}
	})
	b.Run("Unpooled_4ColsNumeric", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			ids, rows, err := prepareInsertRowSchema(ctx, conn.mgr, colNum, schemaNum, stmtNum, paramsNum, -1)
			if err != nil || len(ids) != 1 || len(rows) != 1 {
				b.Fatalf("prepareInsertRowSchema: ids=%d rows=%d err=%v", len(ids), len(rows), err)
			}
		}
	})

	for _, numCols := range []int{4, 16, 17} {
		tbl := fmt.Sprintf("bench_w13_2_ins_%d", numCols)
		if _, err := db.ExecContext(ctx, w13_2MakeWideTableDDL(tbl, numCols)); err != nil {
			b.Fatalf("CREATE TABLE %s: %v", tbl, err)
		}
		col, err := conn.mgr.OpenCollection(tbl)
		if err != nil {
			b.Fatalf("OpenCollection %s: %v", tbl, err)
		}
		schema := col.Meta().Options.RowSchema

		var sb strings.Builder
		fmt.Fprintf(&sb, "INSERT INTO %s (id", tbl)
		for i := 1; i < numCols; i++ {
			fmt.Fprintf(&sb, ", c%d", i)
		}
		sb.WriteString(") VALUES ($1")
		for i := 1; i < numCols; i++ {
			fmt.Fprintf(&sb, ", $%d", i+1)
		}
		sb.WriteByte(')')
		parsed, err := Parse(sb.String())
		if err != nil {
			b.Fatalf("Parse %s: %v", tbl, err)
		}
		stmt := parsed.(*InsertStmt)
		params := make([]ParamValue, numCols)
		params[0] = ParamValue{Val: query.Int64Value(42)}
		for i := 1; i < numCols; i++ {
			switch i % 3 {
			case 1:
				params[i] = ParamValue{Val: query.Int64Value(int64(i * 100))}
			case 2:
				params[i] = ParamValue{Val: query.StringValue("payload")}
			default:
				params[i] = ParamValue{Val: query.BoolValue(i%2 == 0)}
			}
		}

		// Warm caches.
		if _, _, l, err := prepareInsertRowSchemaCore(ctx, conn.mgr, col, schema, stmt, params, -1, true); err != nil {
			b.Fatalf("warm %s: %v", tbl, err)
		} else {
			l.release()
		}

		b.Run(fmt.Sprintf("Pooled_%dCols", numCols), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				ids, rows, lease, err := prepareInsertRowSchemaCore(ctx, conn.mgr, col, schema, stmt, params, -1, true)
				if err != nil || len(ids) != 1 || len(rows) != 1 {
					b.Fatalf("prepareInsertRowSchemaCore: ids=%d rows=%d err=%v", len(ids), len(rows), err)
				}
				lease.release()
			}
		})

		if numCols == 4 {
			b.Run("Unpooled_4Cols", func(b *testing.B) {
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					ids, rows, err := prepareInsertRowSchema(ctx, conn.mgr, col, schema, stmt, params, -1)
					if err != nil || len(ids) != 1 || len(rows) != 1 {
						b.Fatalf("prepareInsertRowSchema: ids=%d rows=%d err=%v", len(ids), len(rows), err)
					}
				}
			})
		}
	}
}
