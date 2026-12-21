package sql

import (
	"context"
	"errors"
	"testing"

	"treedb.dev/collections"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/query"
)

func TestLowerQuantifiedArrayParamExpr_PreservesNativeArray(t *testing.T) {
	lhs := &IdentExpr{Parts: []string{"id"}}
	arrArg := &ParamExpr{Index: 0}
	nativeArr := query.Lit(query.ArrayValue([]query.Value{query.Float64Value(1.4)}))
	lookup := func(id *IdentExpr) (collections.RowColumnType, bool, bool) {
		if len(id.Parts) == 1 && id.Parts[0] == "id" {
			return collections.RowColInt64, false, true
		}
		return collections.RowColString, false, false
	}

	got, err := lowerQuantifiedArrayParamExpr(context.Background(), lhs, arrArg, nativeArr, lookup, nil)
	if err != nil {
		t.Fatalf("lowerQuantifiedArrayParamExpr: %v", err)
	}
	if got != nativeArr {
		t.Fatalf("expected native KindArray literal to be returned unchanged (no INT8[] rounding)")
	}
	if got.Lit.Elems[0].Kind != query.KindFloat64 || got.Lit.Elems[0].F64 != 1.4 {
		t.Fatalf("element mutated = %+v, want float64(1.4)", got.Lit.Elems[0])
	}
}

func TestLowerQuantifiedArrayParamExpr_PreservesRuntimeParamRefArray(t *testing.T) {
	lhs := &IdentExpr{Parts: []string{"id"}}
	arrArg := &ParamExpr{Index: 0}
	paramRef := query.Param(0)
	lookup := func(id *IdentExpr) (collections.RowColumnType, bool, bool) {
		if len(id.Parts) == 1 && id.Parts[0] == "id" {
			return collections.RowColInt64, false, true
		}
		return collections.RowColString, false, false
	}

	got, err := lowerQuantifiedArrayParamExpr(context.Background(), lhs, arrArg, paramRef, lookup, nil)
	if err != nil {
		t.Fatalf("lowerQuantifiedArrayParamExpr(paramRef): %v", err)
	}
	if got.Kind != query.ExprFunc || got.FuncName != "QUANT_ARR_PARAM" {
		t.Fatalf("expected QUANT_ARR_PARAM wrapper for ExprParamRef, got %+v", got)
	}
	// Verify lazy callback does not overflow/cast native KindArray containing 1e100.
	nativeWithHuge := query.ArrayValue([]query.Value{query.Float64Value(1), query.Float64Value(1e100)})
	val, err := got.CustomFunc([]query.Value{nativeWithHuge})
	if err != nil {
		t.Fatalf("QUANT_ARR_PARAM native array with 1e100 returned unexpected error: %v", err)
	}
	if val.Kind != query.KindArray || len(val.Elems) != 2 || val.Elems[1].F64 != 1e100 {
		t.Fatalf("QUANT_ARR_PARAM mutated native array: %+v", val)
	}
	cmpExpr, err := lowerQuantifiedArrayCompare(query.OpEq, "ANY", query.Lit(query.Int64Value(1)), got)
	if err != nil {
		t.Fatalf("lowerQuantifiedArrayCompare: %v", err)
	}
	matched, err := cmpExpr.CustomFunc([]query.Value{query.Int64Value(1), val})
	if err != nil {
		t.Fatalf("QUANT_ANY eval: %v", err)
	}
	if matched.Kind != query.KindBool || !matched.Bool {
		t.Fatalf("1 = ANY([1, 1e100]) = %+v, want true", matched)
	}

	// Verify UUID cast target normalizes before capture in QUANT_ARR_PARAM (PR #836 codex P2).
	uuidLHS := &CastExpr{Expr: &LiteralExpr{Val: query.StringValue("01234567-89ab-cdef-0123-456789abcdef")}, TargetType: "UUID"}
	uuidExpr, err := lowerQuantifiedArrayParamExpr(context.Background(), uuidLHS, arrArg, paramRef, nil, nil)
	if err != nil {
		t.Fatalf("lowerQuantifiedArrayParamExpr(UUID): %v", err)
	}
	uuidVal, err := uuidExpr.CustomFunc([]query.Value{query.StringValue("{01234567-89ab-cdef-0123-456789abcdef}")})
	if err != nil {
		t.Fatalf("QUANT_ARR_PARAM UUID text cast failed: %v", err)
	}
	if uuidVal.Kind != query.KindArray || len(uuidVal.Elems) != 1 || uuidVal.Elems[0].AsString() != "01234567-89ab-cdef-0123-456789abcdef" {
		t.Fatalf("QUANT_ARR_PARAM UUID result = %+v, want [01234567-89ab-cdef-0123-456789abcdef]", uuidVal)
	}
}

func TestCollectSelectQuantifiedParamTargets_SQLTypeReconcile(t *testing.T) {
	scope := ExprTypeScope{
		LookupIdent: func(id *IdentExpr) (SQLType, bool) {
			switch id.Path() {
			case "id":
				return SQLType{Kind: SQLTypeInt8}, true
			case "name":
				return SQLType{Kind: SQLTypeText}, true
			case "u":
				return SQLType{Kind: SQLTypeUUID}, true
			default:
				return SQLType{}, false
			}
		},
	}
	mustParse := func(q string) *SelectStmt {
		t.Helper()
		stmt, err := Parse(q)
		if err != nil {
			t.Fatalf("Parse(%q): %v", q, err)
		}
		sel, ok := stmt.(*SelectStmt)
		if !ok {
			t.Fatalf("expected *SelectStmt for %q, got %T", q, stmt)
		}
		return sel
	}

	cases := []struct {
		q    string
		want string
	}{
		{`SELECT COALESCE(1 + 0, 0) = ANY($1)`, "INT8[]"},
		{`SELECT MOD(1.5, 1) = ANY($1)`, "FLOAT8[]"},
		{`SELECT LPAD('a', 3, 'x') = ANY($1)`, "TEXT[]"},
		{`SELECT RPAD('a', 3, 'x') = ANY($1)`, "TEXT[]"},
		{`SELECT WIDTH_BUCKET(5, 0, 10, 5) = ANY($1)`, "INT8[]"},
		{`SELECT ASCII('A') = ANY($1)`, "INT8[]"},
		{`SELECT CAST(1 AS DOUBLE PRECISION) = ANY($1)`, "FLOAT8[]"},
		{`SELECT id FROM n WHERE id = ANY($1) OR 1.5 = ANY($1)`, "FLOAT8[]"},
		{`SELECT id FROM n WHERE u = ANY($1) OR '01234567-89ab-cdef-0123-456789abcdef' = ANY($1)`, "UUID[]"},
	}
	for _, tc := range cases {
		qt, err := collectSelectQuantifiedParamTargets(mustParse(tc.q), scope)
		if err != nil {
			t.Fatalf("%s: unexpected err: %v", tc.q, err)
		}
		if qt[0] != tc.want {
			t.Fatalf("%s: target = %q, want %q", tc.q, qt[0], tc.want)
		}
	}

	for _, bad := range []string{
		`SELECT id FROM n WHERE id = ANY($1) OR name = ANY($1)`,
		`SELECT id FROM n WHERE u = ANY($1) OR name = ANY($1)`,
		`SELECT id FROM n WHERE id = ANY($1) OR (id = 1) = ANY($1)`,
	} {
		_, err := collectSelectQuantifiedParamTargets(mustParse(bad), scope)
		var sqlErr *SQLStateError
		if !errors.As(err, &sqlErr) || sqlErr.Code != "42804" {
			t.Fatalf("%s: expected SQLSTATE 42804, got %v", bad, err)
		}
	}
}

func TestRowColDefToCatalogMeta_MatchesSQLType(t *testing.T) {
	cols := []collections.RowColumnDef{
		{Name: "d", Type: collections.RowColString, DeclaredType: "DATE"},
		{Name: "ts", Type: collections.RowColString, DeclaredType: "TIMESTAMP"},
		{Name: "tstz", Type: collections.RowColString, DeclaredType: "TIMESTAMPTZ"},
		{Name: "u", Type: collections.RowColString, DeclaredType: "UUID"},
		{Name: "v", Type: collections.RowColString, DeclaredType: "VARCHAR(32)"},
		{Name: "c", Type: collections.RowColString, DeclaredType: "CHAR(4)"},
		{Name: "n", Type: collections.RowColString, DeclaredType: "NAME"},
		{Name: "j", Type: collections.RowColJSON, DeclaredType: "JSON"},
		{Name: "jb", Type: collections.RowColJSON, DeclaredType: "JSONB"},
		{Name: "i2", Type: collections.RowColInt64, DeclaredType: "SMALLINT"},
		{Name: "i4", Type: collections.RowColInt64, DeclaredType: "INTEGER"},
		{Name: "i8", Type: collections.RowColInt64, DeclaredType: "BIGINT"},
		{Name: "o", Type: collections.RowColInt64, DeclaredType: "OID"},
		{Name: "f4", Type: collections.RowColFloat64, DeclaredType: "REAL"},
		{Name: "f8", Type: collections.RowColFloat64, DeclaredType: "DOUBLE PRECISION"},
		{Name: "num", Type: collections.RowColFloat64, DeclaredType: "NUMERIC(10,2)"},
		{Name: "va", Type: collections.RowColJSON, DeclaredType: "VARCHAR(10)[]", ArrayElementType: "TEXT"},
		{Name: "jba", Type: collections.RowColJSON, DeclaredType: "JSONB[]", ArrayElementType: "JSON"},
	}
	for _, col := range cols {
		gotOID, gotLen, gotDT, gotUDT := rowColDefToCatalogMeta(col)
		wantOID, wantLen, wantDT, wantUDT := TypeFromRowColumn(col).ToCatalogMeta()
		if gotOID != wantOID || gotLen != wantLen || gotDT != wantDT || gotUDT != wantUDT {
			t.Fatalf("%s: got (%d,%d,%q,%q), want (%d,%d,%q,%q)", col.Name, gotOID, gotLen, gotDT, gotUDT, wantOID, wantLen, wantDT, wantUDT)
		}
	}
}

func TestClassifyJSONBBuildValShape_HeterogeneousArray(t *testing.T) {
	mustExpr := func(exprSQL string) Expr {
		t.Helper()
		stmt, err := Parse("SELECT " + exprSQL)
		if err != nil {
			t.Fatalf("Parse(%q): %v", exprSQL, err)
		}
		return stmt.(*SelectStmt).Select[0].Expr
	}

	hetero := classifyJSONBBuildValShape(mustExpr(`ARRAY['123', '{}'::jsonb]`), ExprTypeScope{}, nil)
	if hetero.typ.IsJSONArray() || len(hetero.elems) != 2 {
		t.Fatalf("heterogeneous ARRAY['123', '{}'::jsonb] shape = %+v, want per-element slice", hetero)
	}
	if hetero.elems[0].typ.IsJSONScalar() || !hetero.elems[1].typ.IsJSONScalar() {
		t.Fatalf("heterogeneous elems = %+v, want [non-json, json]", hetero.elems)
	}

	sub0 := classifyJSONBBuildValShape(mustExpr(`(ARRAY['123', '{}'::jsonb])[1]`), ExprTypeScope{}, nil)
	if sub0.typ.IsJSONScalar() {
		t.Fatalf("subscript [1] should not be JSON scalar, got %+v", sub0)
	}
	sub1 := classifyJSONBBuildValShape(mustExpr(`(ARRAY['123', '{}'::jsonb])[2]`), ExprTypeScope{}, nil)
	if !sub1.typ.IsJSONScalar() {
		t.Fatalf("subscript [2] should be JSON scalar, got %+v", sub1)
	}

	allJSON := classifyJSONBBuildValShape(mustExpr(`ARRAY['{}'::jsonb, NULL]`), ExprTypeScope{}, nil)
	if !allJSON.typ.IsJSONArray() || len(allJSON.elems) != 0 {
		t.Fatalf("ARRAY['{}'::jsonb, NULL] shape = %+v, want IsJSONArray with no elems", allJSON)
	}
}

func TestMemTableScalarTypesPropagation_CTEDerivedJoin(t *testing.T) {
	dir := t.TempDir()
	d, err := backenddb.Open(backenddb.Options{Dir: dir, Durability: backenddb.DurabilityDurable})
	if err != nil {
		t.Fatalf("backenddb.Open: %v", err)
	}
	t.Cleanup(func() { _ = d.Close() })
	mgr := collections.NewCollectionManager(d)
	t.Cleanup(func() { _ = mgr.Close() })

	db := OpenDB(mgr)
	t.Cleanup(func() { _ = db.Close() })

	for _, q := range []string{
		`CREATE TABLE typed_a (
			id BIGINT PRIMARY KEY,
			d DATE,
			ts TIMESTAMP,
			tstz TIMESTAMPTZ,
			j JSON,
			jb JSONB,
			u UUID,
			va VARCHAR(16)[]
		)`,
		`CREATE TABLE typed_b (id BIGINT PRIMARY KEY, note TEXT)`,
		`INSERT INTO typed_a (id, d, ts, tstz, j, jb, u, va) VALUES (
			1, '2026-12-07', '2026-12-07 01:02:03', '2026-12-07T01:02:03Z',
			'{"k":1}', '{"m":2}', '01234567-89ab-cdef-0123-456789abcdef', ARRAY['x','y']
		)`,
		`INSERT INTO typed_b (id, note) VALUES (1, 'ok')`,
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}

	stmt, err := Parse(`
		WITH c AS (SELECT id, d, ts, tstz, j, jb, u, va FROM typed_a)
		SELECT dt.d, dt.ts, dt.tstz, dt.j, dt.jb, dt.u, dt.va
		FROM (SELECT id, d, ts, tstz, j, jb, u, va FROM c) AS dt
		JOIN typed_b b ON b.id = dt.id
	`)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	ec := &extendedExecCtx{
		ctx:  context.Background(),
		mgr:  mgr,
		ctes: make(map[string]*memTable),
	}
	tbl, err := ec.evalSelect(stmt.(*SelectStmt), nil)
	if err != nil {
		t.Fatalf("evalSelect: %v", err)
	}
	want := []string{"DATE", "TIMESTAMP", "TIMESTAMPTZ", "JSON", "JSONB", "UUID", "VARCHAR[]"}
	if len(tbl.scalarTypes) != len(want) {
		t.Fatalf("scalarTypes len = %d (%v), want %v", len(tbl.scalarTypes), tbl.scalarTypes, want)
	}
	for i, w := range want {
		if tbl.scalarTypes[i] != w {
			t.Fatalf("scalarTypes[%d] (%s) = %q, want %q", i, tbl.columns[i], tbl.scalarTypes[i], w)
		}
	}
}

func TestArrayToStringElementType_SQLTypeParity(t *testing.T) {
	lookup := func(id *IdentExpr) (string, bool) {
		switch id.Path() {
		case "i2":
			return "INT2", false
		case "arr":
			return "", true
		case "v":
			return "TEXT", false
		default:
			return "", false
		}
	}
	mustExpr := func(exprSQL string) Expr {
		t.Helper()
		stmt, err := Parse("SELECT " + exprSQL)
		if err != nil {
			t.Fatalf("Parse(%q): %v", exprSQL, err)
		}
		return stmt.(*SelectStmt).Select[0].Expr
	}

	cases := []struct {
		expr string
		want string
	}{
		{`42`, "INT4"},
		{`9223372036854775807`, "INT64"},
		{`1.5`, "FLOAT64"},
		{`true`, "BOOL"},
		{`'untyped'`, ""},
		{`CAST('a' AS VARCHAR(5))`, "TEXT"},
		{`CAST(1 AS FLOAT4)`, "FLOAT4"},
		{`CAST(1 AS NUMERIC(10,2))`, "NUMERIC(10,2)"},
		{`CAST('01234567-89ab-cdef-0123-456789abcdef' AS UUID)`, "UUID"},
		{`CAST('2026-12-07' AS DATE)`, "DATE"},
		{`i2`, "INT2"},
		{`arr`, ""},
		{`v`, "TEXT"},
	}
	for _, tc := range cases {
		if got := arrayToStringElementType(mustExpr(tc.expr), lookup); got != tc.want {
			t.Fatalf("arrayToStringElementType(%s) = %q, want %q", tc.expr, got, tc.want)
		}
	}

	if got := arrayToStringColumnScalarType(collections.RowColumnDef{Type: collections.RowColString, DeclaredType: "VARCHAR(12)"}); got != "TEXT" {
		t.Fatalf("VARCHAR column scalar type = %q, want TEXT", got)
	}
	if got := arrayToStringColumnScalarType(collections.RowColumnDef{Type: collections.RowColString, DeclaredType: "UUID"}); got != "UUID" {
		t.Fatalf("UUID column scalar type = %q, want UUID", got)
	}
	if got := arrayToStringColumnScalarType(collections.RowColumnDef{Type: collections.RowColJSON, DeclaredType: "JSONB[]", ArrayElementType: "JSON"}); got != "" {
		t.Fatalf("array column scalar type = %q, want empty", got)
	}
}
