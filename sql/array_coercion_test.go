package sql

import (
	"context"
	stdsql "database/sql"
	"errors"
	"testing"

	"treedb.dev/query"
)

func openArrayCoercionTestDB(t *testing.T) *stdsql.DB {
	t.Helper()
	db, err := stdsql.Open("treedb", t.TempDir())
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func assertArrayCoercionSQLState(t *testing.T, queryText string, err error, wantState string) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s: expected SQLSTATE %s error, got nil", queryText, wantState)
	}
	var stater interface{ SQLState() string }
	if !errors.As(err, &stater) {
		t.Fatalf("%s: expected SQLState error %s, got %T: %v", queryText, wantState, err, err)
	}
	if got := stater.SQLState(); got != wantState {
		t.Fatalf("%s: SQLSTATE = %q, want %q (err: %v)", queryText, got, wantState, err)
	}
}

func TestArrayCoercion_ValidTextAndArrayBranches(t *testing.T) {
	db := openArrayCoercionTestDB(t)

	cases := []struct {
		query string
		args  []any
		want  string
	}{
		{`SELECT COALESCE(parse_ident('a.b'), '{}')`, nil, `{a,b}`},
		{`SELECT COALESCE(NULL, parse_ident('a.b'), '{x}')`, nil, `{a,b}`},
		{`SELECT COALESCE(parse_ident(NULL), '{x,y}')`, nil, `{x,y}`},
		{`SELECT (COALESCE(parse_ident(NULL), '{x,y}'))[2]`, nil, `y`},
		{`SELECT COALESCE(parse_ident(NULL), $1)`, []any{`{p,q}`}, `{p,q}`},
		{`SELECT CASE WHEN true THEN ARRAY['a'] ELSE '{}' END::text`, nil, `{a}`},
		{`SELECT CASE WHEN false THEN ARRAY['a'] ELSE '{b,c}' END::text`, nil, `{b,c}`},
		{`SELECT (CASE WHEN false THEN ARRAY['a'] ELSE '{b,c}' END)[2]`, nil, `c`},
		{`SELECT CASE WHEN false THEN ARRAY['a'] ELSE $1 END::text`, []any{`{u,v}`}, `{u,v}`},
		{`SELECT NULLIF(ARRAY['a'], '{}')::text`, nil, `{a}`},
		{`SELECT NULLIF(ARRAY['a'], '{b}')::text`, nil, `{a}`},
		{`SELECT CASE WHEN true THEN NULLIF(ARRAY['a'], '{}') ELSE '{b}' END::text`, nil, `{a}`},
		{`SELECT COALESCE(CASE WHEN false THEN ARRAY['a'] ELSE '{}' END, '{b}')::text`, nil, `{}`},
		{`SELECT COALESCE(ARRAY[1, 2], '{3,4}')::text`, nil, `{1,2}`},
		{`SELECT CASE WHEN false THEN ARRAY[1, 2] ELSE '{3,4}' END::text`, nil, `{3,4}`},
		{`SELECT COALESCE(ARRAY['a']::varchar[], '{}')::text`, nil, `{a}`},
		{`SELECT COALESCE(ARRAY['{}'::jsonb], '{}')::text`, nil, `{"{}"}`},
		{`SELECT COALESCE(ARRAY[1, 2]::int4[], ARRAY[3, 4]::int8[])::text`, nil, `{1,2}`},
		{`SELECT ARRAY[parse_ident('a.b'), '{c,d}']::text`, nil, `{{a,b},{c,d}}`},
		// Valid 6D standalone array (exact maximum dimension).
		{`SELECT ARRAY[[[[[[1]]]]]]::text`, nil, `{{{{{{1}}}}}}`},
		// Nested NULLs remain valid.
		{`SELECT COALESCE(ARRAY['a'], NULL)::text`, nil, `{a}`},
		{`SELECT CASE WHEN true THEN ARRAY['a'] ELSE NULL END::text`, nil, `{a}`},
		{`SELECT NULLIF(ARRAY['a'], NULL)::text`, nil, `{a}`},
	}
	for _, tc := range cases {
		var got string
		if err := db.QueryRow(tc.query, tc.args...).Scan(&got); err != nil {
			t.Fatalf("%s: unexpected error: %v", tc.query, err)
		}
		if got != tc.want {
			t.Fatalf("%s: got %q, want %q", tc.query, got, tc.want)
		}
	}

	// Matching array literal coerced via NULLIF evaluates equal and returns NULL.
	for _, q := range []string{
		`SELECT NULLIF(ARRAY['a'], '{a}')`,
		`SELECT NULLIF(ARRAY[]::text[], '{}')`,
	} {
		var ns stdsql.NullString
		if err := db.QueryRow(q).Scan(&ns); err != nil {
			t.Fatalf("%s: unexpected error: %v", q, err)
		}
		if ns.Valid {
			t.Fatalf("%s: got %q, want NULL", q, ns.String)
		}
	}
}

func TestArrayCoercion_MalformedUntypedLiteral22P02(t *testing.T) {
	db := openArrayCoercionTestDB(t)

	bad := []struct {
		query string
		args  []any
	}{
		{`SELECT CASE WHEN true THEN ARRAY['a'] ELSE 'not-an-array' END`, nil},
		{`SELECT COALESCE(parse_ident('a.b'), 'not-an-array')`, nil},
		{`SELECT COALESCE(NULL, parse_ident('a.b'), '{unterminated')`, nil},
		{`SELECT NULLIF(ARRAY['a'], 'not-an-array')`, nil},
		{`SELECT ARRAY[parse_ident('a.b'), 'not-an-array']`, nil},
		{`SELECT CASE WHEN true THEN ARRAY['a'] ELSE $1 END`, []any{`not-an-array`}},
		{`SELECT COALESCE(ARRAY[1, 2], '{bad}')`, nil},
		{`SELECT COALESCE(ARRAY['{}'::jsonb], '{not-json}')`, nil},
	}
	for _, tc := range bad {
		var ns stdsql.NullString
		err := db.QueryRow(tc.query, tc.args...).Scan(&ns)
		assertArrayCoercionSQLState(t, tc.query, err, "22P02")
	}
}

func TestArrayCoercion_TypedIncompatibleBranches42804(t *testing.T) {
	db := openArrayCoercionTestDB(t)

	bad := []struct {
		query string
		args  []any
	}{
		{`SELECT COALESCE(ARRAY['a'], 1)`, nil},
		{`SELECT COALESCE(ARRAY[1], ARRAY['a'])`, nil},
		{`SELECT COALESCE(ARRAY['{}'::jsonb], '{}'::jsonb)`, nil},
		{`SELECT COALESCE(ARRAY['a'], '{}'::text)`, nil},
		{`SELECT COALESCE(ARRAY['a'], '{}'::varchar)`, nil},
		{`SELECT CASE WHEN true THEN ARRAY['a'] ELSE 1 END`, nil},
		{`SELECT CASE WHEN true THEN ARRAY[1, 2] ELSE ARRAY[ARRAY[3, 4]] END`, nil},
		{`SELECT NULLIF(ARRAY['a'], 1)`, nil},
		{`SELECT ARRAY[ARRAY['a'], ARRAY[1]]`, nil},
		{`SELECT ARRAY[ARRAY[1, 2], 3]`, nil},
		{`SELECT COALESCE(ARRAY['a'], $1)`, []any{int64(1)}},
		{`SELECT CASE WHEN true THEN ARRAY['a'] ELSE $1 END`, []any{int64(42)}},
		{`SELECT COALESCE(COALESCE(NULL, '{}'), ARRAY['a'])`, nil},
	}
	for _, tc := range bad {
		var ns stdsql.NullString
		err := db.QueryRow(tc.query, tc.args...).Scan(&ns)
		assertArrayCoercionSQLState(t, tc.query, err, "42804")
	}
}

func TestArrayCoercion_StandaloneShapeAndMaxDims(t *testing.T) {
	db := openArrayCoercionTestDB(t)

	ragged := []string{
		`SELECT ARRAY[ARRAY[1, 2], ARRAY[3]]`,
		`SELECT ARRAY[ARRAY[1, 2], ARRAY[3]][1]`,
		`SELECT ARRAY[parse_ident('a.b'), parse_ident('c')]`,
		`SELECT ARRAY[parse_ident('a.b'), '{}']`,
	}
	for _, q := range ragged {
		var ns stdsql.NullString
		err := db.QueryRow(q).Scan(&ns)
		assertArrayCoercionSQLState(t, q, err, "2202E")
	}

	// Dynamic untyped array mixed with scalar hits validateSQLPGArrayShape -> 2202E.
	if _, err := db.Exec(`CREATE TABLE arr_shape_t (a JSON, b JSON)`); err != nil {
		t.Fatalf("CREATE TABLE arr_shape_t: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO arr_shape_t (a, b) VALUES (ARRAY[1, 2], '3'::json)`); err != nil {
		t.Fatalf("INSERT arr_shape_t: %v", err)
	}
	var shapeNS stdsql.NullString
	err := db.QueryRow(`SELECT ARRAY[a, b] FROM arr_shape_t`).Scan(&shapeNS)
	assertArrayCoercionSQLState(t, "dynamic array + scalar", err, "2202E")

	tooDeep := []string{
		`SELECT ARRAY[[[[[[[1]]]]]]]`,
		`SELECT ARRAY[[[[[[[1]]]]]]][1]`,
		`SELECT COALESCE(ARRAY['a'], '{{{{{{{1}}}}}}}')`,
	}
	for _, q := range tooDeep {
		var ns stdsql.NullString
		err := db.QueryRow(q).Scan(&ns)
		assertArrayCoercionSQLState(t, q, err, "54000")
	}
}

func TestArrayCoercion_TableBackedAndSubquery(t *testing.T) {
	db := openArrayCoercionTestDB(t)

	if _, err := db.Exec(`CREATE TABLE arr_coerce_t (id INT, tags TEXT[], flag BOOL, n INT)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO arr_coerce_t (id, tags, flag, n) VALUES (1, ARRAY['go', 'db'], true, 10), (2, NULL, false, 20)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	// Table-backed compiler path (sql/compiler.go).
	rows, err := db.Query(`SELECT id, COALESCE(tags, '{fallback}'), CASE WHEN flag THEN tags ELSE '{}' END, NULLIF(tags, '{go,db}') FROM arr_coerce_t ORDER BY id`)
	if err != nil {
		t.Fatalf("SELECT table-backed: %v", err)
	}
	defer rows.Close()

	type row struct {
		id  int64
		c   string
		cs  stdsql.NullString
		nif stdsql.NullString
	}
	var got []row
	for rows.Next() {
		var r row
		if err := rows.Scan(&r.id, &r.c, &r.cs, &r.nif); err != nil {
			t.Fatalf("Scan: %v", err)
		}
		got = append(got, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows.Err: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("got %d rows, want 2", len(got))
	}
	if got[0].c != "{go,db}" || !got[0].cs.Valid || got[0].cs.String != "{go,db}" || got[0].nif.Valid {
		t.Fatalf("row 0 = %+v, want {1 {go,db} {go,db} NULL}", got[0])
	}
	if got[1].c != "{fallback}" || !got[1].cs.Valid || got[1].cs.String != "{}" || got[1].nif.Valid {
		t.Fatalf("row 1 = %+v, want {2 {fallback} {} NULL}", got[1])
	}

	// Dynamic ARRAY[...] shape validation on table rows (both ragged and 7D).
	var ns stdsql.NullString
	err = db.QueryRow(`SELECT ARRAY[ARRAY[n, n + 1], ARRAY[n]] FROM arr_coerce_t ORDER BY id LIMIT 1`).Scan(&ns)
	assertArrayCoercionSQLState(t, "dynamic ragged ARRAY", err, "2202E")

	err = db.QueryRow(`SELECT ARRAY[[[[[[[n]]]]]]] FROM arr_coerce_t ORDER BY id LIMIT 1`).Scan(&ns)
	assertArrayCoercionSQLState(t, "dynamic 7D ARRAY", err, "54000")

	// Table-backed malformed untyped literal and typed mismatch.
	err = db.QueryRow(`SELECT COALESCE(tags, 'not-an-array') FROM arr_coerce_t LIMIT 1`).Scan(&ns)
	assertArrayCoercionSQLState(t, "table COALESCE malformed literal", err, "22P02")

	err = db.QueryRow(`SELECT COALESCE(tags, n) FROM arr_coerce_t LIMIT 1`).Scan(&ns)
	assertArrayCoercionSQLState(t, "table COALESCE typed mismatch", err, "42804")

	// Subquery / CTE in-memory lowering path (sql/subquery.go).
	var subGot string
	if err := db.QueryRow(`WITH c AS (SELECT id, tags FROM arr_coerce_t WHERE id = 2) SELECT COALESCE(tags, '{from_cte}') FROM c`).Scan(&subGot); err != nil {
		t.Fatalf("CTE COALESCE: %v", err)
	}
	if subGot != "{from_cte}" {
		t.Fatalf("CTE COALESCE = %q, want {from_cte}", subGot)
	}
	err = db.QueryRow(`WITH c AS (SELECT id, tags FROM arr_coerce_t WHERE id = 1) SELECT CASE WHEN true THEN tags ELSE 'bad' END FROM c`).Scan(&ns)
	assertArrayCoercionSQLState(t, "CTE CASE malformed literal", err, "22P02")

	// Non-array COALESCE/CASE/NULLIF behavior must remain unchanged.
	var textGot string
	if err := db.QueryRow(`SELECT COALESCE(NULL, 'hello')`).Scan(&textGot); err != nil || textGot != "hello" {
		t.Fatalf("non-array COALESCE = (%q, %v), want (hello, nil)", textGot, err)
	}
	var intGot int64
	if err := db.QueryRow(`SELECT CASE WHEN true THEN 1 ELSE 2 END`).Scan(&intGot); err != nil || intGot != 1 {
		t.Fatalf("non-array CASE = (%d, %v), want (1, nil)", intGot, err)
	}
	if err := db.QueryRow(`SELECT NULLIF('a', 'b')`).Scan(&textGot); err != nil || textGot != "a" {
		t.Fatalf("non-array NULLIF = (%q, %v), want (a, nil)", textGot, err)
	}
}

func TestArrayCoercion_TypedParamNotReinterpreted(t *testing.T) {
	// A parameter whose declared type is SQLTypeText (not untyped) must fail
	// with SQLSTATE 42804 rather than being silently parsed as text[].
	scope := ExprTypeScope{
		LookupParam: func(idx int) (SQLType, bool) {
			if idx == 0 {
				return SQLType{Kind: SQLTypeText}, true
			}
			return SQLType{}, false
		},
	}
	astArgs := []Expr{
		&ArrayExpr{Elements: []Expr{&LiteralExpr{Val: query.StringValue("a")}}},
		&ParamExpr{Index: 0},
	}
	args := []*query.Expr{
		query.Lit(query.ArrayValue([]query.Value{query.StringValue("a")})),
		query.Param(0),
	}
	params := []ParamValue{{Val: query.StringValue("{b,c}")}}
	err := coerceArrayBranchArgs(scope, params, astArgs, args)
	assertArrayCoercionSQLState(t, "typed text param with text[]", err, "42804")
}

func TestArrayCoercion_StaticINListCoercionAndSQLState(t *testing.T) {
	db := openArrayCoercionTestDB(t)

	// Matching projection and IN-list expressions must both coerce '{2}' into int8[].
	var proj int64
	if err := db.QueryRow(`SELECT ARRAY[ARRAY[1], '{2}'][1][1]`).Scan(&proj); err != nil {
		t.Fatalf("projection ARRAY[ARRAY[1], '{2}'][1][1]: %v", err)
	}
	if proj != 1 {
		t.Fatalf("projection = %d, want 1", proj)
	}
	var proj2 int64
	if err := db.QueryRow(`SELECT ARRAY[ARRAY[1], '{2}'][2][1]`).Scan(&proj2); err != nil {
		t.Fatalf("projection ARRAY[ARRAY[1], '{2}'][2][1]: %v", err)
	}
	if proj2 != 2 {
		t.Fatalf("projection [2][1] = %d, want 2", proj2)
	}

	var inOK bool
	if err := db.QueryRow(`SELECT 1 IN (ARRAY[ARRAY[1], '{2}'][1][1])`).Scan(&inOK); err != nil {
		t.Fatalf("FROM-less IN list: %v", err)
	}
	if !inOK {
		t.Fatalf("FROM-less IN list = false, want true")
	}
	if err := db.QueryRow(`SELECT 2 IN (ARRAY[ARRAY[1], '{2}'][2][1])`).Scan(&inOK); err != nil {
		t.Fatalf("FROM-less IN list [2][1]: %v", err)
	}
	if !inOK {
		t.Fatalf("FROM-less IN list [2][1] = false, want true")
	}

	// Table-backed IN-list path (sql/compiler.go).
	if _, err := db.Exec(`CREATE TABLE in_arr_t (id INT)`); err != nil {
		t.Fatalf("CREATE TABLE in_arr_t: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO in_arr_t (id) VALUES (1), (2)`); err != nil {
		t.Fatalf("INSERT in_arr_t: %v", err)
	}
	var matchID int64
	if err := db.QueryRow(`SELECT id FROM in_arr_t WHERE id IN (ARRAY[ARRAY[1], '{2}'][1][1])`).Scan(&matchID); err != nil {
		t.Fatalf("table-backed IN list: %v", err)
	}
	if matchID != 1 {
		t.Fatalf("table-backed IN list id = %d, want 1", matchID)
	}

	// SQLSTATE must be preserved through both FROM-less and table-backed IN-list wrappers.
	var ns stdsql.NullString
	err := db.QueryRow(`SELECT 1 IN (ARRAY[ARRAY[1], '{bad}'][1][1])`).Scan(&ns)
	assertArrayCoercionSQLState(t, "FROM-less IN malformed array literal", err, "22P02")

	err = db.QueryRow(`SELECT id FROM in_arr_t WHERE id IN (ARRAY[ARRAY[1], '{bad}'][1][1])`).Scan(&ns)
	assertArrayCoercionSQLState(t, "table-backed IN malformed array literal", err, "22P02")

	err = db.QueryRow(`SELECT id FROM in_arr_t WHERE id IN (ARRAY[ARRAY[1], ARRAY[2, 3]][1][1])`).Scan(&ns)
	assertArrayCoercionSQLState(t, "table-backed IN ragged array", err, "2202E")

	err = db.QueryRow(`SELECT id FROM in_arr_t WHERE id IN (ARRAY[[[[[[[1]]]]]]][1][1][1][1][1][1][1])`).Scan(&ns)
	assertArrayCoercionSQLState(t, "table-backed IN 7D array", err, "54000")
}

func TestArrayCoercion_MixedNumericElementWidening(t *testing.T) {
	db := openArrayCoercionTestDB(t)

	// 9007199254740993 (2^53 + 1) rounds to 9007199254740992.0 in float8, so
	// subtracting 9007199254740992 must produce float64(0), not int64(1).
	queries := []string{
		`SELECT (COALESCE(ARRAY[9007199254740993]::int8[], ARRAY[0]::float8[]))[1] - 9007199254740992`,
		`SELECT (CASE WHEN true THEN ARRAY[9007199254740993]::int8[] ELSE ARRAY[0]::float8[] END)[1] - 9007199254740992`,
		`SELECT (ARRAY[ARRAY[9007199254740993]::int8[], ARRAY[0]::float8[]])[1][1] - 9007199254740992`,
	}
	for _, q := range queries {
		var got any
		if err := db.QueryRow(q).Scan(&got); err != nil {
			t.Fatalf("%s: unexpected error: %v", q, err)
		}
		f, ok := got.(float64)
		if !ok || f != 0 {
			t.Fatalf("%s: got %#v (%T), want float64(0)", q, got, got)
		}
	}

	// Dynamic table-backed branches (COALESCE, CASE, nested ARRAY).
	if _, err := db.Exec(`CREATE TABLE mix_arr_t (id INT, ia INT8[], fa FLOAT8[], flag BOOL)`); err != nil {
		t.Fatalf("CREATE TABLE mix_arr_t: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO mix_arr_t (id, ia, fa, flag) VALUES (1, ARRAY[9007199254740993], ARRAY[0.0], true)`); err != nil {
		t.Fatalf("INSERT mix_arr_t: %v", err)
	}
	dynQueries := []string{
		`SELECT (COALESCE(ia, fa))[1] - 9007199254740992 FROM mix_arr_t`,
		`SELECT (CASE WHEN flag THEN ia ELSE fa END)[1] - 9007199254740992 FROM mix_arr_t`,
		`SELECT (ARRAY[ia, fa])[1][1] - 9007199254740992 FROM mix_arr_t`,
	}
	for _, q := range dynQueries {
		var got any
		if err := db.QueryRow(q).Scan(&got); err != nil {
			t.Fatalf("%s: unexpected error: %v", q, err)
		}
		f, ok := got.(float64)
		if !ok || f != 0 {
			t.Fatalf("%s: got %#v (%T), want float64(0)", q, got, got)
		}
	}

	// Also verify the CTE/in-memory dynamic path (sql/subquery.go).
	var cteGot any
	if err := db.QueryRow(`WITH c AS (SELECT ia, fa, flag FROM mix_arr_t) SELECT (COALESCE(ia, fa))[1] - 9007199254740992 FROM c`).Scan(&cteGot); err != nil {
		t.Fatalf("CTE COALESCE mixed numeric arrays: %v", err)
	}
	if f, ok := cteGot.(float64); !ok || f != 0 {
		t.Fatalf("CTE COALESCE mixed numeric arrays: got %#v (%T), want float64(0)", cteGot, cteGot)
	}

	// Implicitly mixed numeric constructor (PRRT_kwDOWSOVKs7HLKEi):
	// ARRAY[9007199254740993, 0.5] must normalize element 0 to float8 so
	// subtracting 9007199254740992 returns float64(0), not int64(1).
	implicitQueries := []string{
		`SELECT (COALESCE(ARRAY[9007199254740993, 0.5], ARRAY[0]::float8[]))[1] - 9007199254740992`,
		`SELECT (ARRAY[9007199254740993, 0.5])[1] - 9007199254740992`,
		`SELECT (CASE WHEN true THEN ARRAY[9007199254740993, 0.5] ELSE ARRAY[0]::float8[] END)[1] - 9007199254740992`,
	}
	for _, q := range implicitQueries {
		var got any
		if err := db.QueryRow(q).Scan(&got); err != nil {
			t.Fatalf("%s: unexpected error: %v", q, err)
		}
		f, ok := got.(float64)
		if !ok || f != 0 {
			t.Fatalf("%s: got %#v (%T), want float64(0)", q, got, got)
		}
	}

	// Bound numeric parameters in both positions + static IN-list evaluation (PRRT_kwDOWSOVKs7HLSsZ).
	paramMixed := []struct {
		query string
		args  []any
	}{
		{`SELECT (ARRAY[$1, 0.5])[1] - 9007199254740992`, []any{int64(9007199254740993)}},
		{`SELECT (ARRAY[9007199254740993, $1])[1] - 9007199254740992`, []any{float64(0.5)}},
		{`SELECT (ARRAY[$1, $2])[1] - 9007199254740992`, []any{int64(9007199254740993), float64(0.5)}},
	}
	for _, tc := range paramMixed {
		var got any
		if err := db.QueryRow(tc.query, tc.args...).Scan(&got); err != nil {
			t.Fatalf("%s: unexpected error: %v", tc.query, err)
		}
		f, ok := got.(float64)
		if !ok || f != 0 {
			t.Fatalf("%s: got %#v (%T), want float64(0)", tc.query, got, got)
		}
	}
	// Static IN-list must also widen bound int param when paired with float8 sibling:
	// 9007199254740993 rounds to float64(9007199254740992), matching the RHS.
	var inWidened bool
	if err := db.QueryRow(`SELECT (ARRAY[$1, 0.5])[1] IN (ARRAY[$1, 0.5][1])`, int64(9007199254740993)).Scan(&inWidened); err != nil || !inWidened {
		t.Fatalf("static IN widened param match = (%v, %v), want (true, nil)", inWidened, err)
	}
	var inExact bool
	if err := db.QueryRow(`SELECT 9007199254740992 IN (ARRAY[$1, 0.5][1])`, int64(9007199254740993)).Scan(&inExact); err != nil || !inExact {
		t.Fatalf("static IN widened float equality = (%v, %v), want (true, nil)", inExact, err)
	}
}

func TestArrayCoercion_UntypedParamConstructorAndTemporalLiterals(t *testing.T) {
	db := openArrayCoercionTestDB(t)

	// ARRAY[$1] preserves array identity for sibling coercion (PRRT_kwDOWSOVKs7HLKEY).
	var s string
	if err := db.QueryRow(`SELECT (CASE WHEN false THEN ARRAY[$1] ELSE '{a,b}' END)[2]`, "x").Scan(&s); err != nil {
		t.Fatalf("ARRAY[$1] text CASE fallback: %v", err)
	}
	if s != "b" {
		t.Fatalf("ARRAY[$1] text CASE fallback = %q, want b", s)
	}
	if err := db.QueryRow(`SELECT (CASE WHEN false THEN ARRAY[$1] ELSE '{a,b}' END)[2]`, nil).Scan(&s); err != nil {
		t.Fatalf("ARRAY[NULL $1] text CASE fallback: %v", err)
	}
	if s != "b" {
		t.Fatalf("ARRAY[NULL $1] text CASE fallback = %q, want b", s)
	}
	var n int64
	if err := db.QueryRow(`SELECT (CASE WHEN false THEN ARRAY[$1] ELSE '{10,20}' END)[2]`, int64(5)).Scan(&n); err != nil {
		t.Fatalf("ARRAY[$1 int] CASE fallback: %v", err)
	}
	if n != 20 {
		t.Fatalf("ARRAY[$1 int] CASE fallback = %d, want 20", n)
	}

	var ns stdsql.NullString
	err := db.QueryRow(`SELECT COALESCE(ARRAY[$1], 'bad')`, "x").Scan(&ns)
	assertArrayCoercionSQLState(t, "COALESCE(ARRAY[$1], 'bad')", err, "22P02")

	err = db.QueryRow(`SELECT COALESCE(ARRAY[$1], 1)`, "x").Scan(&ns)
	assertArrayCoercionSQLState(t, "COALESCE(ARRAY[$1], 1)", err, "42804")

	// Nested branch propagation through CASE/COALESCE/NULLIF (PRRT_kwDOWSOVKs7HLSsQ).
	nestedBad := []struct {
		query string
		args  []any
		state string
	}{
		{`SELECT COALESCE(CASE WHEN true THEN ARRAY[$1] ELSE NULL END, 'bad')`, []any{"x"}, "22P02"},
		{`SELECT COALESCE(CASE WHEN true THEN ARRAY[$1] ELSE NULL END, 1)`, []any{"x"}, "42804"},
		{`SELECT COALESCE(COALESCE(NULL, ARRAY[$1]), 'bad')`, []any{"x"}, "22P02"},
		{`SELECT COALESCE(NULLIF(ARRAY[$1], '{x}'), 'bad')`, []any{"x"}, "22P02"},
	}
	for _, tc := range nestedBad {
		err = db.QueryRow(tc.query, tc.args...).Scan(&ns)
		assertArrayCoercionSQLState(t, tc.query, err, tc.state)
	}
	nestedFallback := []struct {
		query string
		args  []any
		want  string
	}{
		{`SELECT (COALESCE(CASE WHEN false THEN ARRAY[$1] ELSE NULL END, '{a,b}'))[2]`, []any{"x"}, "b"},
		{`SELECT (COALESCE(NULLIF(ARRAY[$1], '{x}'), '{a,b}'))[2]`, []any{"x"}, "b"},
		{`SELECT (CASE WHEN false THEN COALESCE(NULL, ARRAY[$1]) ELSE '{a,b}' END)[2]`, []any{"x"}, "b"},
	}
	for _, tc := range nestedFallback {
		var got string
		if err := db.QueryRow(tc.query, tc.args...).Scan(&got); err != nil {
			t.Fatalf("%s: unexpected error: %v", tc.query, err)
		}
		if got != tc.want {
			t.Fatalf("%s: got %q, want %q", tc.query, got, tc.want)
		}
	}

	// Mixed numeric parameter constructor with fractional array fallback (PRRT_kwDOWSOVKs7HLaKN).
	var frac float64
	if err := db.QueryRow(`SELECT (CASE WHEN false THEN ARRAY[1, $1] ELSE '{1.5}' END)[1]`, float64(0.5)).Scan(&frac); err != nil {
		t.Fatalf("ARRAY[1, $1 float] fractional fallback: %v", err)
	}
	if frac != 1.5 {
		t.Fatalf("ARRAY[1, $1 float] fractional fallback = %v, want 1.5", frac)
	}
	if err := db.QueryRow(`SELECT (COALESCE(CASE WHEN false THEN ARRAY[1, $1] ELSE NULL END, '{1.5}'))[1]`, float64(0.5)).Scan(&frac); err != nil {
		t.Fatalf("nested CASE ARRAY[1, $1 float] fractional fallback: %v", err)
	}
	if frac != 1.5 {
		t.Fatalf("nested CASE ARRAY[1, $1 float] fractional fallback = %v, want 1.5", frac)
	}

	// Subscripted parameterized array identity (PRRT_kwDOWSOVKs7HLaKP).
	var subS string
	if err := db.QueryRow(`SELECT (CASE WHEN false THEN ARRAY[ARRAY[$1]][1] ELSE '{a,b}' END)[2]`, "x").Scan(&subS); err != nil {
		t.Fatalf("ARRAY[ARRAY[$1]][1] valid fallback: %v", err)
	}
	if subS != "b" {
		t.Fatalf("ARRAY[ARRAY[$1]][1] valid fallback = %q, want b", subS)
	}
	err = db.QueryRow(`SELECT (CASE WHEN false THEN ARRAY[ARRAY[$1]][1] ELSE 'bad' END)[2]`, "x").Scan(&ns)
	assertArrayCoercionSQLState(t, "ARRAY[ARRAY[$1]][1] malformed fallback", err, "22P02")

	// Incompatible scalar constructor inside COALESCE must fail with 42804 (PRRT_kwDOWSOVKs7HLmWJ).
	err = db.QueryRow(`SELECT COALESCE(ARRAY[1, true], 'bad')`).Scan(&ns)
	assertArrayCoercionSQLState(t, "COALESCE(ARRAY[1, true], 'bad')", err, "42804")
	err = db.QueryRow(`SELECT 1 IN (ARRAY[1, true][1])`).Scan(&ns)
	assertArrayCoercionSQLState(t, "static IN ARRAY[1, true][1]", err, "42804")

	// Untyped literals/params in numeric constructors coerce to the common numeric type (PRRT_kwDOWSOVKs7HLmWN).
	for _, tc := range []struct {
		query string
		args  []any
	}{
		{`SELECT NULLIF(ARRAY[1, '2'], '{1,2}')`, nil},
		{`SELECT NULLIF(ARRAY[1, $1], '{1,2}')`, []any{"2"}},
	} {
		if err := db.QueryRow(tc.query, tc.args...).Scan(&ns); err != nil {
			t.Fatalf("%s: unexpected error: %v", tc.query, err)
		}
		if ns.Valid {
			t.Fatalf("%s: got %q, want NULL", tc.query, ns.String)
		}
	}
	err = db.QueryRow(`SELECT ARRAY[1, 'bad']`).Scan(&ns)
	assertArrayCoercionSQLState(t, "ARRAY[1, 'bad']", err, "22P02")
	err = db.QueryRow(`SELECT ARRAY[1, $1]`, "bad").Scan(&ns)
	assertArrayCoercionSQLState(t, "ARRAY[1, $1='bad']", err, "22P02")
	err = db.QueryRow(`SELECT 1 IN (ARRAY[1, 'bad'][1])`).Scan(&ns)
	assertArrayCoercionSQLState(t, "static IN ARRAY[1, 'bad'][1]", err, "22P02")

	// Explicit array cast targets must win before scalar element inference (PRRT_kwDOWSOVKs7HLzQe).
	var castText string
	if err := db.QueryRow(`SELECT ARRAY[1, 'abc']::text[]::text`).Scan(&castText); err != nil {
		t.Fatalf("ARRAY[1, 'abc']::text[]: %v", err)
	}
	if castText != `{1,abc}` {
		t.Fatalf("ARRAY[1, 'abc']::text[] = %q, want {1,abc}", castText)
	}
	var castNested string
	if err := db.QueryRow(`SELECT ARRAY[ARRAY[1, 'abc']]::text[]::text`).Scan(&castNested); err != nil {
		t.Fatalf("ARRAY[ARRAY[1, 'abc']]::text[]: %v", err)
	}
	if castNested != `{{1,abc}}` {
		t.Fatalf("ARRAY[ARRAY[1, 'abc']]::text[] = %q, want {{1,abc}}", castNested)
	}
	var castIn bool
	if err := db.QueryRow(`SELECT 'abc' IN ((ARRAY[1, 'abc']::text[])[2])`).Scan(&castIn); err != nil || !castIn {
		t.Fatalf("static IN (ARRAY[1, 'abc']::text[])[2] = (%v, %v), want (true, nil)", castIn, err)
	}

	// Non-numeric scalar constructor coercion: bool[], date[], uuid[] (PRRT_kwDOWSOVKs7HLzQh).
	for _, tc := range []struct {
		query string
		args  []any
	}{
		{`SELECT NULLIF(ARRAY[true, 'false'], '{true,false}')`, nil},
		{`SELECT NULLIF(ARRAY[true, $1], '{true,false}')`, []any{"false"}},
	} {
		if err := db.QueryRow(tc.query, tc.args...).Scan(&ns); err != nil {
			t.Fatalf("%s: unexpected error: %v", tc.query, err)
		}
		if ns.Valid {
			t.Fatalf("%s: got %q, want NULL", tc.query, ns.String)
		}
	}
	var boolIn bool
	if err := db.QueryRow(`SELECT false IN (ARRAY[true, 'false'][2])`).Scan(&boolIn); err != nil || !boolIn {
		t.Fatalf("static IN ARRAY[true, 'false'][2] = (%v, %v), want (true, nil)", boolIn, err)
	}
	for _, tc := range []struct {
		query string
		args  []any
		state string
	}{
		{`SELECT ARRAY[true, 'invalid']`, nil, "22P02"},
		{`SELECT ARRAY[true, $1]`, []any{"invalid"}, "22P02"},
		{`SELECT true IN (ARRAY[true, 'invalid'][1])`, nil, "22P02"},
		{`SELECT ARRAY['2024-01-01'::date, 'bad']`, nil, "22007"},
		{`SELECT ARRAY['01234567-89ab-cdef-0123-456789abcdef'::uuid, 'bad']`, nil, "22P02"},
	} {
		err = db.QueryRow(tc.query, tc.args...).Scan(&ns)
		assertArrayCoercionSQLState(t, tc.query, err, tc.state)
	}

	// Nested array sibling coercion under explicit array casts (PRRT_kwDOWSOVKs7HMH-G).
	var castSib string
	if err := db.QueryRow(`SELECT ARRAY[ARRAY[1], '{2}']::int8[]::text`).Scan(&castSib); err != nil {
		t.Fatalf("ARRAY[ARRAY[1], '{2}']::int8[]: %v", err)
	}
	if castSib != `{{1},{2}}` {
		t.Fatalf("ARRAY[ARRAY[1], '{2}']::int8[] = %q, want {{1},{2}}", castSib)
	}
	if err := db.QueryRow(`SELECT ARRAY[parse_ident('a.b'), '{c,d}']::text[]::text`).Scan(&castSib); err != nil {
		t.Fatalf("ARRAY[parse_ident('a.b'), '{c,d}']::text[]: %v", err)
	}
	if castSib != `{{a,b},{c,d}}` {
		t.Fatalf("ARRAY[parse_ident('a.b'), '{c,d}']::text[] = %q, want {{a,b},{c,d}}", castSib)
	}
	var castSibIn bool
	if err := db.QueryRow(`SELECT 2 IN ((ARRAY[ARRAY[1], '{2}']::int8[])[2][1])`).Scan(&castSibIn); err != nil || !castSibIn {
		t.Fatalf("static IN (ARRAY[ARRAY[1], '{2}']::int8[])[2][1] = (%v, %v), want (true, nil)", castSibIn, err)
	}

	// Non-literal untyped NULLIF mixed with array rejects with 42804 (PRRT_kwDOWSOVKs7HMH-O).
	err = db.QueryRow(`SELECT COALESCE(NULLIF('abc', 'def'), ARRAY[1])`).Scan(&ns)
	assertArrayCoercionSQLState(t, "COALESCE(NULLIF('abc', 'def'), ARRAY[1])", err, "42804")
	err = db.QueryRow(`SELECT COALESCE(NULLIF('abc', 'def'), ARRAY['a'])`).Scan(&ns)
	assertArrayCoercionSQLState(t, "COALESCE(NULLIF('abc', 'def'), ARRAY['a'])", err, "42804")

	// Untyped elements in JSON/JSONB constructors validate JSON syntax (PRRT_kwDOWSOVKs7HMH-W).
	for _, tc := range []struct {
		query string
		args  []any
	}{
		{`SELECT ARRAY['{}'::jsonb, 'bad'][2]`, nil},
		{`SELECT COALESCE(ARRAY['{}'::jsonb, 'bad'], '{}')[2]`, nil},
		{`SELECT ARRAY['{}'::jsonb, $1][2]`, []any{"bad"}},
		{`SELECT 'bad' IN (ARRAY['{}'::jsonb, 'bad'][2])`, nil},
	} {
		err = db.QueryRow(tc.query, tc.args...).Scan(&ns)
		assertArrayCoercionSQLState(t, tc.query, err, "22P02")
	}
	var validJSON string
	if err := db.QueryRow(`SELECT ARRAY['{}'::jsonb, '{"a":1}'][2]`).Scan(&validJSON); err != nil || validJSON != `{"a":1}` {
		t.Fatalf("valid jsonb[] sibling = (%q, %v), want ({a:1}, nil)", validJSON, err)
	}

	// NULLIF must NOT round its first array argument to float8 before comparing (PRRT_kwDOWSOVKs7HMH-b).
	var nifPreserved string
	if err := db.QueryRow(`SELECT NULLIF(ARRAY[9007199254740993]::int8[], ARRAY[9007199254740992]::float8[])::text`).Scan(&nifPreserved); err != nil {
		t.Fatalf("NULLIF int8[] vs float8[] precision boundary: %v", err)
	}
	if nifPreserved != `{9007199254740993}` {
		t.Fatalf("NULLIF int8[] vs float8[] = %q, want {9007199254740993}", nifPreserved)
	}
	var nifDiff any
	if err := db.QueryRow(`SELECT (NULLIF(ARRAY[9007199254740993]::int8[], ARRAY[0]::float8[]))[1] - 9007199254740992`).Scan(&nifDiff); err != nil {
		t.Fatalf("NULLIF int8[] arithmetic: %v", err)
	}
	if i, ok := nifDiff.(int64); !ok || i != 1 {
		t.Fatalf("NULLIF int8[] arithmetic = %#v (%T), want int64(1)", nifDiff, nifDiff)
	}

	// Nested NULLIF inside COALESCE must infer NULLIF's un-widened first argument (PRRT_kwDOWSOVKs7HMdwI).
	for _, q := range []string{
		`SELECT COALESCE(NULLIF(ARRAY[9007199254740993]::int8[], ARRAY[0]::float8[]), ARRAY[0]::float8[])[1] - 9007199254740992`,
		`SELECT COALESCE(CASE WHEN true THEN NULLIF(ARRAY[9007199254740993]::int8[], ARRAY[0]::float8[]) ELSE NULL END, ARRAY[0]::float8[])[1] - 9007199254740992`,
	} {
		var got any
		if err := db.QueryRow(q).Scan(&got); err != nil {
			t.Fatalf("%s: unexpected error: %v", q, err)
		}
		if f, ok := got.(float64); !ok || f != 0 {
			t.Fatalf("%s: got %#v (%T), want float64(0)", q, got, got)
		}
	}

	// ARRAY_FILL recognized as array-producing branch (PRRT_kwDOWSOVKs7HMdwS).
	var af int64
	if err := db.QueryRow(`SELECT (CASE WHEN false THEN array_fill(1, ARRAY[2]) ELSE '{3,4}' END)[2]`).Scan(&af); err != nil {
		t.Fatalf("CASE array_fill valid fallback: %v", err)
	}
	if af != 4 {
		t.Fatalf("CASE array_fill valid fallback = %d, want 4", af)
	}
	err = db.QueryRow(`SELECT COALESCE(array_fill(1, ARRAY[2]), 'bad')`).Scan(&ns)
	assertArrayCoercionSQLState(t, "COALESCE(array_fill(1, ARRAY[2]), 'bad')", err, "22P02")
	err = db.QueryRow(`SELECT COALESCE(array_fill(1, ARRAY[2]), 99)`).Scan(&ns)
	assertArrayCoercionSQLState(t, "COALESCE(array_fill(1, ARRAY[2]), 99)", err, "42804")

	// Non-literal text expression inside validated scalar constructor rejects with 42804 (PRRT_kwDOWSOVKs7HMdwX).
	err = db.QueryRow(`SELECT ARRAY['{}'::jsonb, NULLIF('bad', 'x')]`).Scan(&ns)
	assertArrayCoercionSQLState(t, "ARRAY['{}'::jsonb, NULLIF('bad', 'x')]", err, "42804")
	err = db.QueryRow(`SELECT ARRAY['2024-01-01'::date, NULLIF('bad', 'x')]`).Scan(&ns)
	assertArrayCoercionSQLState(t, "ARRAY['2024-01-01'::date, NULLIF('bad', 'x')]", err, "42804")

	// Declared PREPARE parameter types propagate into lowering scopes (PRRT_kwDOWSOVKs7HMdwB).
	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatalf("db.Conn: %v", err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(context.Background(), `PREPARE p_txt AS SELECT COALESCE(parse_ident(NULL), $1)[2]`); err == nil {
		// Unannotated prepare without explicit type is allowed; drop it for the typed check below.
		_, _ = conn.ExecContext(context.Background(), `DEALLOCATE p_txt`)
	}
	if _, err := conn.ExecContext(context.Background(), `PREPARE p_typed_txt(text) AS SELECT COALESCE(parse_ident(NULL), $1)[2]`); err != nil {
		t.Fatalf("PREPARE p_typed_txt(text): %v", err)
	}
	err = conn.QueryRowContext(context.Background(), `EXECUTE p_typed_txt('{a,b}')`).Scan(&ns)
	assertArrayCoercionSQLState(t, "EXECUTE p_typed_txt('{a,b}')", err, "42804")
	if _, err := conn.ExecContext(context.Background(), `PREPARE p_typed_arr(text[]) AS SELECT COALESCE(parse_ident(NULL), $1)[2]`); err != nil {
		t.Fatalf("PREPARE p_typed_arr(text[]): %v", err)
	}
	var pArr string
	if err := conn.QueryRowContext(context.Background(), `EXECUTE p_typed_arr('{a,b}')`).Scan(&pArr); err != nil || pArr != "b" {
		t.Fatalf("EXECUTE p_typed_arr('{a,b}') = (%q, %v), want (b, nil)", pArr, err)
	}
	// Table-backed PREPARE/EXECUTE path (sql/compiler.go).
	if _, err := conn.ExecContext(context.Background(), `CREATE TABLE prep_arr_t (id INT, tags TEXT[])`); err != nil {
		t.Fatalf("CREATE TABLE prep_arr_t: %v", err)
	}
	if _, err := conn.ExecContext(context.Background(), `INSERT INTO prep_arr_t (id, tags) VALUES (1, NULL)`); err != nil {
		t.Fatalf("INSERT prep_arr_t: %v", err)
	}
	if _, err := conn.ExecContext(context.Background(), `PREPARE p_tbl_txt(text) AS SELECT COALESCE(tags, $1) FROM prep_arr_t`); err != nil {
		t.Fatalf("PREPARE p_tbl_txt(text): %v", err)
	}
	err = conn.QueryRowContext(context.Background(), `EXECUTE p_tbl_txt('{a,b}')`).Scan(&ns)
	assertArrayCoercionSQLState(t, "table-backed EXECUTE p_tbl_txt('{a,b}')", err, "42804")

	// Temporal fallback literals validate against DATE/TIMESTAMP/TIMESTAMPTZ (PRRT_kwDOWSOVKs7HLKEe).
	var d string
	if err := db.QueryRow(`SELECT (CASE WHEN false THEN ARRAY['2024-01-01'::date] ELSE '{2024-01-02}' END)[1]`).Scan(&d); err != nil {
		t.Fatalf("valid DATE[] fallback: %v", err)
	}
	if d != "2024-01-02" {
		t.Fatalf("valid DATE[] fallback = %q, want 2024-01-02", d)
	}
	for _, tc := range []struct {
		query string
		state string
	}{
		{`SELECT (CASE WHEN false THEN ARRAY['2024-01-01'::date] ELSE '{bad}' END)[1]`, "22007"},
		{`SELECT (CASE WHEN false THEN ARRAY['2024-01-01'::timestamp] ELSE '{bad}' END)[1]`, "22007"},
		{`SELECT (CASE WHEN false THEN ARRAY['2024-01-01T00:00:00Z'::timestamptz] ELSE '{bad}' END)[1]`, "22007"},
		{`SELECT (CASE WHEN false THEN ARRAY['2024-01-01'::date] ELSE 'not-an-array' END)[1]`, "22P02"},
	} {
		err = db.QueryRow(tc.query).Scan(&ns)
		assertArrayCoercionSQLState(t, tc.query, err, tc.state)
	}
}
