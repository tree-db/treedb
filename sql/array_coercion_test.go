package sql

import (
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
	if _, err := db.Exec(`CREATE TABLE arr_shape_t (a JSON, b INT)`); err != nil {
		t.Fatalf("CREATE TABLE arr_shape_t: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO arr_shape_t (a, b) VALUES (ARRAY[1, 2], 3)`); err != nil {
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
