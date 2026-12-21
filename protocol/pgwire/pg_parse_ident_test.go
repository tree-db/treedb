package pgwire

import (
	"encoding/binary"
	"slices"
	"testing"

	"treedb.dev/query"
)

func TestPGWire_ParseIdentTextArray(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	cases := []struct {
		query   string
		wantOID uint32
		want    string
	}{
		{`SELECT parse_ident('public.Notes')`, OIDTextArray, `{public,notes}`},
		{`SELECT pg_catalog.parse_ident('public.Notes')`, OIDTextArray, `{public,notes}`},
		{`SELECT parse_ident('public."My""Table"')`, OIDTextArray, `{public,"My\"Table"}`},
		{"SELECT parse_ident('public.\"a\fb\"')", OIDTextArray, "{public,\"a\fb\"}"},
		{"SELECT parse_ident('public.\"a\vb\"')", OIDTextArray, "{public,\"a\vb\"}"},
		{`SELECT COALESCE(parse_ident('public.Notes'), parse_ident('fallback'))`, OIDTextArray, `{public,notes}`},
		{`SELECT COALESCE(parse_ident(NULL), '{}'::text[])`, OIDTextArray, `{}`},
		{`SELECT COALESCE(parse_ident('public.Notes'), '{}'::text[])`, OIDTextArray, `{public,notes}`},
		{`SELECT COALESCE(parse_ident('public.Notes'), '{}')`, OIDTextArray, `{public,notes}`},
		{`SELECT COALESCE(parse_ident(NULL), '{}')`, OIDTextArray, `{}`},
		{`SELECT COALESCE(parse_ident('public.notes'), '{fallback}')`, OIDTextArray, `{public,notes}`},
		{`SELECT COALESCE(parse_ident(NULL), '{fallback}')`, OIDTextArray, `{fallback}`},
		{`SELECT (COALESCE(parse_ident(NULL), '{fallback}'))[1]`, OIDText, `fallback`},
		{`SELECT (COALESCE(COALESCE(parse_ident(NULL), NULL), '{fallback}'))[1]`, OIDText, `fallback`},
		{`SELECT (COALESCE(CASE WHEN false THEN parse_ident('a') END, '{fallback}'))[1]`, OIDText, `fallback`},
		{`SELECT (COALESCE(CASE WHEN false THEN parse_ident('a') ELSE '{fallback}' END, '{other}'))[1]`, OIDText, `fallback`},
		{`SELECT CASE WHEN true THEN parse_ident('a') ELSE '{fallback}' END`, OIDTextArray, `{a}`},
		{`SELECT CASE WHEN false THEN parse_ident('a') ELSE '{fallback}' END`, OIDTextArray, `{fallback}`},
		{`SELECT CASE WHEN true THEN parse_ident('a.b') ELSE ARRAY['fallback'] END`, OIDTextArray, `{a,b}`},
		{`SELECT CASE WHEN false THEN parse_ident('a.b') ELSE ARRAY['fallback'] END`, OIDTextArray, `{fallback}`},
		{`SELECT (COALESCE(NULLIF(parse_ident('a'), parse_ident('a')), '{fallback}'))[1]`, OIDText, `fallback`},
		{`SELECT (COALESCE(NULLIF('{a}', parse_ident('a')), '{fallback}'))[1]`, OIDText, `fallback`},
		{`SELECT COALESCE(parse_ident('a.b'), '{}'::varchar[])`, OIDTextArray, `{a,b}`},
		{`SELECT COALESCE('{}'::varchar[], '{}'::varchar[])`, OIDVarcharArray, `{}`},
		{`SELECT CASE WHEN true THEN '{}'::varchar[] ELSE '{}'::varchar[] END`, OIDVarcharArray, `{}`},
		{`SELECT COALESCE((SELECT ARRAY['a']::text[]), '{}'::text[])`, OIDText, `["a"]`},
		{`SELECT NULLIF(parse_ident('a'), parse_ident('b'))`, OIDTextArray, `{a}`},
		{`SELECT NULLIF(ARRAY['a'], parse_ident('b'))`, OIDTextArray, `{a}`},
		{`SELECT NULLIF('{a}', parse_ident('b'))`, OIDTextArray, `{a}`},
		{`SELECT NULLIF(parse_ident('a'), '{b}')`, OIDTextArray, `{a}`},
		{`SELECT COALESCE(NULLIF(parse_ident('a'), parse_ident('a')), '{fallback}')`, OIDTextArray, `{fallback}`},
		{`SELECT ARRAY['{}'::text[], '{}'::text[]]::text[]`, OIDTextArray, `{}`},
		{`SELECT COALESCE(parse_ident(NULL), ARRAY['{}'::text[], '{}'::text[]])`, OIDTextArray, `{}`},
		{`SELECT (COALESCE('{fallback}', ARRAY[LOWER('x')]))[1]`, OIDText, `fallback`},
		{`SELECT (COALESCE('{a}', ARRAY[(parse_ident('x'))[1]]))[1]`, OIDText, `a`},
		{`SELECT COALESCE(parse_ident(NULL), ARRAY[CASE WHEN true THEN 'a' ELSE 'b' END])`, OIDTextArray, `{a}`},
		{`SELECT COALESCE(parse_ident(NULL), ARRAY[concat('a', 'b')])`, OIDTextArray, `{ab}`},
		{`SELECT CASE WHEN false THEN ARRAY[concat('a', 'b')] ELSE '{fallback}' END`, OIDTextArray, `{fallback}`},
		{`SELECT COALESCE(parse_ident(NULL), ARRAY[NULLIF('x', 'y')])`, OIDTextArray, `{x}`},
		{`SELECT COALESCE(parse_ident(NULL), ARRAY[parse_ident('x'), ARRAY['y']])`, OIDTextArray, `{{x},{y}}`},
		{`SELECT COALESCE(parse_ident(NULL), '{a}'::_text)`, OIDTextArray, `{a}`},
		{`SELECT ARRAY[parse_ident('a.b'), parse_ident('c.d')]`, OIDTextArray, `{{a,b},{c,d}}`},
		{`WITH t AS (SELECT parse_ident(NULL) AS a) SELECT (COALESCE(a, '{fallback}'))[1] FROM t`, OIDText, `fallback`},
		{`SELECT COALESCE(parse_ident(NULL), ARRAY[parse_ident('a.b')])`, OIDTextArray, `{{a,b}}`},
		{`SELECT COALESCE(parse_ident('public.notes'), ARRAY['fallback'])`, OIDTextArray, `{public,notes}`},
		{`SELECT COALESCE(parse_ident(NULL), ARRAY['fallback'])`, OIDTextArray, `{fallback}`},
		{`SELECT COALESCE(parse_ident(NULL), ARRAY[LOWER('Fallback')])`, OIDTextArray, `{fallback}`},
		{`SELECT COALESCE(parse_ident(NULL), ARRAY[NULL])`, OIDTextArray, `{NULL}`},
		{`SELECT ARRAY['abc']::varchar[]`, OIDVarcharArray, `{abc}`},
		{`SELECT ARRAY['abc']::varchar(10)[]`, OIDVarcharArray, `{abc}`},
		{`SELECT ARRAY[ARRAY[1, 2], ARRAY[3, 4]]::text[]`, OIDTextArray, `{{1,2},{3,4}}`},
		{`SELECT ARRAY[ARRAY[1, 2], ARRAY[3, 4]]::text[][]`, OIDTextArray, `{{1,2},{3,4}}`},
		{`SELECT ARRAY[ARRAY[ARRAY[1, 2]], ARRAY[ARRAY[3, 4]]]::text[]`, OIDTextArray, `{{{1,2}},{{3,4}}}`},
		{`SELECT (pg_catalog.parse_ident('public."Notes"'))[1]::pg_catalog.name`, OIDText, `public`},
	}
	for _, tc := range cases {
		res := c.simpleQuery(tc.query)
		if res.err != nil {
			t.Fatalf("%s: unexpected err: %v", tc.query, res.err)
		}
		if len(res.cols) != 1 || res.cols[0].OID != tc.wantOID {
			t.Fatalf("%s: cols = %+v, want single col with OID %d", tc.query, res.cols, tc.wantOID)
		}
		if len(res.rows) != 1 || len(res.rows[0]) != 1 || string(res.rows[0][0]) != tc.want {
			t.Fatalf("%s: rows = %q, want %q", tc.query, res.rows, tc.want)
		}
	}

	res := c.simpleQuery(`SELECT parse_ident('a', 'invalid_bool')`)
	if res.err == nil || res.err.Code != "22P02" {
		t.Fatalf("invalid_bool: got %v, want SQLSTATE 22P02", res.err)
	}
}

func TestPGWire_ParseIdentParamOIDsAndBinaryBind(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	c.writeParse("pi", `SELECT parse_ident($1, $2)`, nil)
	c.writeDescribe('S', "pi")
	c.writeSync()
	expectMsg(t, c, respParseComplete)
	typ, payload, err := c.readMsg()
	wantOIDs := []uint32{OIDText, OIDBool}
	if err != nil || typ != respParamDescription || len(payload) != 2+4*len(wantOIDs) || int(binary.BigEndian.Uint16(payload)) != len(wantOIDs) {
		t.Fatalf("parameter description = %q %v %v", typ, payload, err)
	}
	var gotOIDs []uint32
	for i := range wantOIDs {
		gotOIDs = append(gotOIDs, binary.BigEndian.Uint32(payload[2+4*i:]))
	}
	if !slices.Equal(gotOIDs, wantOIDs) {
		t.Fatalf("parameter OIDs = %v, want %v", gotOIDs, wantOIDs)
	}
	expectMsg(t, c, respRowDescription)
	expectMsg(t, c, respReadyForQuery)

	c.writeBind("", "pi", []int16{1, 1}, [][]byte{[]byte("public.Notes"), {1}}, []int16{0})
	c.writeExecute("", 0)
	c.writeSync()
	expectMsg(t, c, respBindComplete)
	typ, payload, err = c.readMsg()
	if err != nil || typ != respDataRow {
		t.Fatalf("binary bind result = %q %v %v", typ, payload, err)
	}
	row := parseDataRow(payload)
	if len(row) != 1 || string(row[0]) != `{public,notes}` {
		t.Fatalf("binary bind returned %q, want %q", row, `{public,notes}`)
	}
	expectMsg(t, c, respCommandComplete)
	expectMsg(t, c, respReadyForQuery)

	c.writeParse("pi_sub", `SELECT (pg_catalog.parse_ident($1))[1]::pg_catalog.name`, nil)
	c.writeDescribe('S', "pi_sub")
	c.writeSync()
	expectMsg(t, c, respParseComplete)
	typ, payload, err = c.readMsg()
	wantSubOIDs := []uint32{OIDText}
	if err != nil || typ != respParamDescription || len(payload) != 2+4*len(wantSubOIDs) || int(binary.BigEndian.Uint16(payload)) != len(wantSubOIDs) {
		t.Fatalf("subscript parameter description = %q %v %v", typ, payload, err)
	}
	if gotOID := binary.BigEndian.Uint32(payload[2:]); gotOID != OIDText {
		t.Fatalf("subscript parameter OID = %d, want %d", gotOID, OIDText)
	}
	expectMsg(t, c, respRowDescription)
	expectMsg(t, c, respReadyForQuery)

	c.writeBind("", "pi_sub", []int16{1}, [][]byte{[]byte("public.Notes")}, []int16{0})
	c.writeExecute("", 0)
	c.writeSync()
	expectMsg(t, c, respBindComplete)
	typ, payload, err = c.readMsg()
	if err != nil || typ != respDataRow {
		t.Fatalf("subscript binary bind result = %q %v %v", typ, payload, err)
	}
	row = parseDataRow(payload)
	if len(row) != 1 || string(row[0]) != "public" {
		t.Fatalf("subscript binary bind returned %q, want %q", row, "public")
	}
	expectMsg(t, c, respCommandComplete)
	expectMsg(t, c, respReadyForQuery)

	c.writeParse("pi_sub_param", `SELECT (parse_ident($1))[$2]`, nil)
	c.writeDescribe('S', "pi_sub_param")
	c.writeSync()
	expectMsg(t, c, respParseComplete)
	typ, payload, err = c.readMsg()
	wantSubParamOIDs := []uint32{OIDText, OIDInt4}
	if err != nil || typ != respParamDescription || len(payload) != 2+4*len(wantSubParamOIDs) || int(binary.BigEndian.Uint16(payload)) != len(wantSubParamOIDs) {
		t.Fatalf("subscript param index description = %q %v %v", typ, payload, err)
	}
	var gotSubParamOIDs []uint32
	for i := range wantSubParamOIDs {
		gotSubParamOIDs = append(gotSubParamOIDs, binary.BigEndian.Uint32(payload[2+4*i:]))
	}
	if !slices.Equal(gotSubParamOIDs, wantSubParamOIDs) {
		t.Fatalf("subscript param index OIDs = %v, want %v", gotSubParamOIDs, wantSubParamOIDs)
	}
	expectMsg(t, c, respRowDescription)
	expectMsg(t, c, respReadyForQuery)

	c.writeBind("", "pi_sub_param", []int16{0, 0}, [][]byte{[]byte("public.Notes"), []byte("1")}, []int16{0})
	c.writeExecute("", 0)
	c.writeSync()
	expectMsg(t, c, respBindComplete)
	typ, payload, err = c.readMsg()
	if err != nil || typ != respDataRow {
		t.Fatalf("subscript param index bind result = %q %v %v", typ, payload, err)
	}
	row = parseDataRow(payload)
	if len(row) != 1 || string(row[0]) != "public" {
		t.Fatalf("subscript param index bind returned %q, want %q", row, "public")
	}
	expectMsg(t, c, respCommandComplete)
	expectMsg(t, c, respReadyForQuery)
	res := c.simpleQuery(`SELECT ARRAY[ARRAY[1, 2], ARRAY[3]]::text[]`)
	if res.err == nil || res.err.Code != "2202E" {
		t.Fatalf("ragged text[]: got %v, want SQLSTATE 2202E", res.err)
	}
	res = c.simpleQuery(`SELECT ARRAY[ARRAY[ARRAY[1, 2]], ARRAY[ARRAY[3]]]::text[]`)
	if res.err == nil || res.err.Code != "2202E" {
		t.Fatalf("ragged 3D text[]: got %v, want SQLSTATE 2202E", res.err)
	}
	res = c.simpleQuery(`SELECT COALESCE(parse_ident(NULL), ARRAY[ARRAY['a'], ARRAY['b', 'c']])`)
	if res.err == nil || res.err.Code != "2202E" {
		t.Fatalf("COALESCE ragged fallback: got %v, want SQLSTATE 2202E", res.err)
	}
	res = c.simpleQuery(`SELECT COALESCE(parse_ident(NULL), '{{{{{{{1}}}}}}}')`)
	if res.err == nil || res.err.Code != "54000" {
		t.Fatalf("COALESCE 7D fallback: got %v, want SQLSTATE 54000", res.err)
	}
	res = c.simpleQuery(`SELECT COALESCE(parse_ident(NULL), 'fallback')`)
	if res.err == nil || res.err.Code != "22P02" {
		t.Fatalf("COALESCE malformed scalar fallback: got %v, want SQLSTATE 22P02", res.err)
	}
	res = c.simpleQuery(`SELECT COALESCE(parse_ident(NULL), '{a,}')`)
	if res.err == nil || res.err.Code != "22P02" {
		t.Fatalf("COALESCE malformed array literal fallback: got %v, want SQLSTATE 22P02", res.err)
	}
	res = c.simpleQuery(`SELECT COALESCE('{a,}', ARRAY[LOWER('x')])`)
	if res.err == nil || res.err.Code != "22P02" {
		t.Fatalf("COALESCE malformed literal with ARRAY[LOWER('x')]: got %v, want SQLSTATE 22P02", res.err)
	}
	res = c.simpleQuery(`SELECT COALESCE(parse_ident(NULL), 123)`)
	if res.err == nil || res.err.Code != "42804" {
		t.Fatalf("COALESCE incompatible int literal: got %v, want SQLSTATE 42804", res.err)
	}
	res = c.simpleQuery(`SELECT COALESCE(parse_ident(NULL), ARRAY[1, 2])`)
	if res.err == nil || res.err.Code != "42804" {
		t.Fatalf("COALESCE incompatible int array: got %v, want SQLSTATE 42804", res.err)
	}
	res = c.simpleQuery(`SELECT COALESCE(parse_ident(NULL), 123::int)`)
	if res.err == nil || res.err.Code != "42804" {
		t.Fatalf("COALESCE incompatible int cast: got %v, want SQLSTATE 42804", res.err)
	}
	res = c.simpleQuery(`SELECT COALESCE(parse_ident(NULL), 'abc'::text)`)
	if res.err == nil || res.err.Code != "42804" {
		t.Fatalf("COALESCE incompatible text cast: got %v, want SQLSTATE 42804", res.err)
	}
	res = c.simpleQuery(`SELECT COALESCE(parse_ident(NULL), ARRAY[1]::int[])`)
	if res.err == nil || res.err.Code != "42804" {
		t.Fatalf("COALESCE incompatible int[] cast: got %v, want SQLSTATE 42804", res.err)
	}
	res = c.simpleQuery(`SELECT COALESCE(parse_ident(NULL), LOWER('abc'))`)
	if res.err == nil || res.err.Code != "42804" {
		t.Fatalf("COALESCE incompatible LOWER(): got %v, want SQLSTATE 42804", res.err)
	}
	res = c.simpleQuery(`SELECT COALESCE(parse_ident(NULL), LENGTH('abc'))`)
	if res.err == nil || res.err.Code != "42804" {
		t.Fatalf("COALESCE incompatible LENGTH(): got %v, want SQLSTATE 42804", res.err)
	}
	res = c.simpleQuery(`SELECT CASE WHEN false THEN parse_ident('a') ELSE LENGTH('abc') END`)
	if res.err == nil || res.err.Code != "42804" {
		t.Fatalf("CASE incompatible LENGTH(): got %v, want SQLSTATE 42804", res.err)
	}
	res = c.simpleQuery(`SELECT COALESCE(parse_ident(NULL), ARRAY[LENGTH('abc')])`)
	if res.err == nil || res.err.Code != "42804" {
		t.Fatalf("COALESCE incompatible ARRAY[LENGTH()]: got %v, want SQLSTATE 42804", res.err)
	}
	res = c.simpleQuery(`SELECT COALESCE(parse_ident(NULL), ARRAY[1 + 2])`)
	if res.err == nil || res.err.Code != "42804" {
		t.Fatalf("COALESCE incompatible ARRAY[1 + 2]: got %v, want SQLSTATE 42804", res.err)
	}
	res = c.simpleQuery(`SELECT CASE WHEN false THEN parse_ident('a') ELSE ARRAY[LENGTH('abc')] END`)
	if res.err == nil || res.err.Code != "42804" {
		t.Fatalf("CASE incompatible ARRAY[LENGTH()]: got %v, want SQLSTATE 42804", res.err)
	}
	res = c.simpleQuery(`SELECT COALESCE(ARRAY[jsonb_path_query_first('{"a":1}'::jsonb, '$.a')], ARRAY['2'::jsonb])`)
	if res.err != nil {
		t.Fatalf("COALESCE jsonb_path_query_first array: unexpected err: %v", res.err)
	}
	if len(res.rows) != 1 || len(res.rows[0]) != 1 || string(res.rows[0][0]) != `["1"]` {
		t.Fatalf("COALESCE jsonb_path_query_first array = %q, want [\"1\"]", res.rows)
	}
	if res := c.simpleQuery(`CREATE TABLE t_date_arr (id INT PRIMARY KEY, a DATE[])`); res.err != nil {
		t.Fatalf("CREATE TABLE t_date_arr: %v", res.err)
	}
	if res := c.simpleQuery(`INSERT INTO t_date_arr VALUES (1, '{2026-01-01}')`); res.err != nil {
		t.Fatalf("INSERT t_date_arr: %v", res.err)
	}
	if res := c.simpleQuery(`SELECT COALESCE(a, '{}'::date[]) FROM t_date_arr`); res.err != nil {
		t.Fatalf("COALESCE DATE[] column: unexpected err: %v", res.err)
	} else if len(res.rows) != 1 || len(res.rows[0]) != 1 || string(res.rows[0][0]) != `{2026-01-01}` {
		t.Fatalf("COALESCE DATE[] column = %q, want {2026-01-01}", res.rows)
	}
	if res := c.simpleQuery(`CREATE TABLE t_date_scalar (id INT PRIMARY KEY, d DATE)`); res.err != nil {
		t.Fatalf("CREATE TABLE t_date_scalar: %v", res.err)
	}
	if res := c.simpleQuery(`INSERT INTO t_date_scalar VALUES (1, '2026-01-01')`); res.err != nil {
		t.Fatalf("INSERT t_date_scalar: %v", res.err)
	}
	if res := c.simpleQuery(`SELECT COALESCE(ARRAY[d], '{}'::date[]) FROM t_date_scalar`); res.err != nil {
		t.Fatalf("COALESCE ARRAY[DATE]: unexpected err: %v", res.err)
	}
	if res := c.simpleQuery(`WITH t AS (SELECT d FROM t_date_scalar) SELECT COALESCE(ARRAY[d], '{}'::date[]) FROM t`); res.err != nil {
		t.Fatalf("COALESCE ARRAY[DATE] via CTE: unexpected err: %v", res.err)
	}
	if res := c.simpleQuery(`WITH t AS (SELECT ARRAY['2026-01-01']::date[] AS a) SELECT COALESCE(a, '{}'::date[]) FROM t`); res.err != nil {
		t.Fatalf("COALESCE date[] cast via CTE: unexpected err: %v", res.err)
	} else if len(res.rows) != 1 || len(res.rows[0]) != 1 || string(res.rows[0][0]) != `["2026-01-01"]` {
		t.Fatalf("COALESCE date[] cast via CTE = %q, want [\"2026-01-01\"]", res.rows)
	}
	if res := c.simpleQuery(`SELECT CASE WHEN false THEN ARRAY[d] ELSE 'fallback' END FROM t_date_scalar`); res.err != nil {
		t.Fatalf("CASE ARRAY[DATE] fallback: unexpected err: %v", res.err)
	} else if len(res.cols) != 1 || res.cols[0].OID != OIDText || len(res.rows) != 1 || len(res.rows[0]) != 1 || string(res.rows[0][0]) != `fallback` {
		t.Fatalf("CASE ARRAY[DATE] fallback = (cols=%+v rows=%q), want (OIDText, fallback)", res.cols, res.rows)
	}
	res = c.simpleQuery(`SELECT COALESCE(ARRAY[abs(1)], ARRAY[abs(2)])`)
	if res.err != nil {
		t.Fatalf("COALESCE ARRAY[abs()]: unexpected err: %v", res.err)
	}
	if len(res.cols) == 1 && res.cols[0].OID == OIDTextArray {
		t.Fatalf("COALESCE ARRAY[abs()]: got OIDTextArray (1009), want non-text[] OID")
	}
	res = c.simpleQuery(`SELECT COALESCE(parse_ident(NULL), CASE WHEN true THEN 123 ELSE 0 END)`)
	if res.err == nil || res.err.Code != "42804" {
		t.Fatalf("COALESCE incompatible CASE int: got %v, want SQLSTATE 42804", res.err)
	}
	res = c.simpleQuery(`SELECT COALESCE(parse_ident(NULL), (parse_ident('x'))[1])`)
	if res.err == nil || res.err.Code != "42804" {
		t.Fatalf("COALESCE incompatible subscript scalar: got %v, want SQLSTATE 42804", res.err)
	}
	res = c.simpleQuery(`SELECT (COALESCE(parse_ident(NULL), '{{a},{b,c}}'))[1]`)
	if res.err == nil || res.err.Code != "2202E" {
		t.Fatalf("COALESCE ragged literal fallback subscript: got %v, want SQLSTATE 2202E", res.err)
	}
	res = c.simpleQuery(`SELECT (COALESCE(parse_ident(NULL), ARRAY[ARRAY['a'], ARRAY['b', 'c']]))[1][1]`)
	if res.err == nil || res.err.Code != "2202E" {
		t.Fatalf("COALESCE ragged ArrayExpr fallback subscript: got %v, want SQLSTATE 2202E", res.err)
	}
	res = c.simpleQuery(`SELECT (COALESCE(parse_ident(NULL), ARRAY[parse_ident('x'), parse_ident('y.z')]))[1][1]`)
	if res.err == nil || res.err.Code != "2202E" {
		t.Fatalf("COALESCE ragged dynamic ArrayExpr fallback subscript: got %v, want SQLSTATE 2202E", res.err)
	}
	res = c.simpleQuery(`SELECT CASE WHEN false THEN parse_ident('x') ELSE NOT true END`)
	if res.err == nil || res.err.Code != "42804" {
		t.Fatalf("CASE incompatible unary NOT true: got %v, want SQLSTATE 42804", res.err)
	}
	res = c.simpleQuery(`SELECT CASE WHEN false THEN ARRAY[concat('a', 'b')] ELSE 'fallback' END`)
	if res.err == nil || res.err.Code != "22P02" {
		t.Fatalf("CASE ARRAY[concat()] malformed scalar fallback: got %v, want SQLSTATE 22P02", res.err)
	}
	res = c.simpleQuery(`SELECT CASE WHEN false THEN ARRAY['a'::char] ELSE 'fallback' END`)
	if res.err == nil || res.err.Code != "22P02" {
		t.Fatalf("CASE ARRAY['a'::char] malformed scalar fallback: got %v, want SQLSTATE 22P02", res.err)
	}
	res = c.simpleQuery(`SELECT (COALESCE(parse_ident(NULL), '{{a},{b,c}}'::text[]))[1][1]`)
	if res.err == nil || res.err.Code != "2202E" {
		t.Fatalf("COALESCE ragged text[] cast fallback subscript: got %v, want SQLSTATE 2202E", res.err)
	}
	res = c.simpleQuery(`SELECT COALESCE(parse_ident(NULL), 1 IN (1))`)
	if res.err == nil || res.err.Code != "42804" {
		t.Fatalf("COALESCE incompatible IN bool expr: got %v, want SQLSTATE 42804", res.err)
	}
	res = c.simpleQuery(`SELECT COALESCE(parse_ident(NULL), ARRAY[CASE WHEN true THEN 1 ELSE 2 END])`)
	if res.err == nil || res.err.Code != "42804" {
		t.Fatalf("COALESCE incompatible ARRAY[CASE int]: got %v, want SQLSTATE 42804", res.err)
	}
	res = c.simpleQuery(`SELECT COALESCE(parse_ident(NULL), NULLIF(1, 2))`)
	if res.err == nil || res.err.Code != "42804" {
		t.Fatalf("COALESCE incompatible NULLIF(1,2): got %v, want SQLSTATE 42804", res.err)
	}
	res = c.simpleQuery(`SELECT COALESCE(parse_ident(NULL), CASE WHEN true THEN 'oops' END)`)
	if res.err == nil || res.err.Code != "42804" {
		t.Fatalf("COALESCE incompatible CASE text: got %v, want SQLSTATE 42804", res.err)
	}
	if res := c.simpleQuery(`CREATE TABLE t_date_arr2 (id INT PRIMARY KEY, a DATE[])`); res.err != nil {
		t.Fatalf("CREATE TABLE t_date_arr2: %v", res.err)
	}
	if res := c.simpleQuery(`INSERT INTO t_date_arr2 VALUES (1, '{2026-01-01}')`); res.err != nil {
		t.Fatalf("INSERT t_date_arr2: %v", res.err)
	}
	if res := c.simpleQuery(`SELECT COALESCE((SELECT a FROM t_date_arr2), '{}'::date[])`); res.err != nil {
		t.Fatalf("COALESCE DATE[] scalar subquery: unexpected err: %v", res.err)
	} else if len(res.rows) != 1 || len(res.rows[0]) != 1 || string(res.rows[0][0]) != `{2026-01-01}` {
		t.Fatalf("COALESCE DATE[] scalar subquery = %q, want {2026-01-01}", res.rows)
	}
	if res := c.simpleQuery(`SELECT CASE WHEN false THEN a ELSE 'fallback' END FROM t_date_arr2`); res.err != nil {
		t.Fatalf("CASE DATE[] fallback: unexpected err: %v", res.err)
	} else if len(res.cols) != 1 || res.cols[0].OID == OIDTextArray || len(res.rows) != 1 || len(res.rows[0]) != 1 || string(res.rows[0][0]) != `fallback` {
		t.Fatalf("CASE DATE[] fallback = (cols=%+v rows=%q), want non-OIDTextArray and fallback", res.cols, res.rows)
	}
	if res := c.simpleQuery(`SELECT CASE WHEN false THEN ARRAY[a] ELSE 'fallback' END FROM t_date_arr2`); res.err != nil {
		t.Fatalf("CASE ARRAY[DATE[]] fallback: unexpected err: %v", res.err)
	} else if len(res.cols) != 1 || res.cols[0].OID == OIDTextArray || len(res.rows) != 1 || len(res.rows[0]) != 1 || string(res.rows[0][0]) != `fallback` {
		t.Fatalf("CASE ARRAY[DATE[]] fallback = (cols=%+v rows=%q), want non-OIDTextArray and fallback", res.cols, res.rows)
	}
	if res := c.simpleQuery(`SELECT CASE WHEN false THEN NULLIF(a, NULL) ELSE 'fallback' END FROM t_date_arr2`); res.err != nil {
		t.Fatalf("CASE NULLIF(DATE[], NULL) fallback: unexpected err: %v", res.err)
	} else if len(res.cols) != 1 || res.cols[0].OID == OIDTextArray || len(res.rows) != 1 || len(res.rows[0]) != 1 || string(res.rows[0][0]) != `fallback` {
		t.Fatalf("CASE NULLIF(DATE[], NULL) fallback = (cols=%+v rows=%q), want non-OIDTextArray and fallback", res.cols, res.rows)
	}
	if res := c.simpleQuery(`SELECT CASE WHEN false THEN ARRAY[a[1]] ELSE 'fallback' END FROM t_date_arr2`); res.err != nil {
		t.Fatalf("CASE ARRAY[DATE[][1]] fallback: unexpected err: %v", res.err)
	} else if len(res.cols) != 1 || res.cols[0].OID == OIDTextArray || len(res.rows) != 1 || len(res.rows[0]) != 1 || string(res.rows[0][0]) != `fallback` {
		t.Fatalf("CASE ARRAY[DATE[][1]] fallback = (cols=%+v rows=%q), want non-OIDTextArray and fallback", res.cols, res.rows)
	}
	if res := c.simpleQuery(`SELECT COALESCE(parse_ident(NULL), (SELECT ARRAY[1, 2]::int[]))`); res.err == nil || res.err.Code != "42804" {
		t.Fatalf("COALESCE int[] subquery: got %v, want SQLSTATE 42804", res.err)
	}
	if res := c.simpleQuery(`SELECT COALESCE(parse_ident(NULL), 1 IS DISTINCT FROM 2)`); res.err == nil || res.err.Code != "42804" {
		t.Fatalf("COALESCE IS DISTINCT FROM: got %v, want SQLSTATE 42804", res.err)
	}
	if res := c.simpleQuery(`SELECT COALESCE(parse_ident(NULL), ARRAY[1 IS DISTINCT FROM 2])`); res.err == nil || res.err.Code != "42804" {
		t.Fatalf("COALESCE ARRAY[IS DISTINCT FROM]: got %v, want SQLSTATE 42804", res.err)
	}
	if res := c.simpleQuery(`SELECT COALESCE(parse_ident(NULL), pg_table_is_visible(1))`); res.err == nil || res.err.Code != "42804" {
		t.Fatalf("COALESCE pg_table_is_visible: got %v, want SQLSTATE 42804", res.err)
	}
	if res := c.simpleQuery(`SELECT ARRAY[parse_ident('a.b'), parse_ident('c')]`); res.err == nil || res.err.Code != "2202E" {
		t.Fatalf("standalone ragged ARRAY[parse_ident]: got %v, want SQLSTATE 2202E", res.err)
	}
	if res := c.simpleQuery(`SELECT COALESCE(ARRAY['{"a":1}'::jsonb || '{"b":2}'::jsonb], ARRAY['{}'::jsonb])`); res.err != nil {
		t.Fatalf("COALESCE ARRAY[jsonb || jsonb]: unexpected err: %v", res.err)
	}
	if res := c.simpleQuery(`SELECT CASE WHEN false THEN ARRAY['{}'::jsonb || '{}'::jsonb] ELSE 'fallback' END`); res.err != nil {
		t.Fatalf("CASE ARRAY[jsonb || jsonb] fallback: unexpected err: %v", res.err)
	} else if len(res.cols) != 1 || res.cols[0].OID == OIDTextArray || len(res.rows) != 1 || len(res.rows[0]) != 1 || string(res.rows[0][0]) != `fallback` {
		t.Fatalf("CASE ARRAY[jsonb || jsonb] fallback = (cols=%+v rows=%q), want non-OIDTextArray and fallback", res.cols, res.rows)
	}
	if res := c.simpleQuery(`WITH t AS (SELECT d FROM t_date_scalar) SELECT CASE WHEN false THEN ARRAY[d] ELSE 'fallback' END FROM t`); res.err != nil {
		t.Fatalf("CASE ARRAY[DATE] via CTE fallback: unexpected err: %v", res.err)
	} else if len(res.cols) != 1 || res.cols[0].OID == OIDTextArray || len(res.rows) != 1 || len(res.rows[0]) != 1 || string(res.rows[0][0]) != `fallback` {
		t.Fatalf("CASE ARRAY[DATE] via CTE fallback = (cols=%+v rows=%q), want non-OIDTextArray and fallback", res.cols, res.rows)
	}
	if res := c.simpleQuery(`SELECT CASE WHEN false THEN ARRAY[d] ELSE 'fallback' END FROM (SELECT d FROM t_date_scalar) t`); res.err != nil {
		t.Fatalf("CASE ARRAY[DATE] via subquery fallback: unexpected err: %v", res.err)
	} else if len(res.cols) != 1 || res.cols[0].OID == OIDTextArray || len(res.rows) != 1 || len(res.rows[0]) != 1 || string(res.rows[0][0]) != `fallback` {
		t.Fatalf("CASE ARRAY[DATE] via subquery fallback = (cols=%+v rows=%q), want non-OIDTextArray and fallback", res.cols, res.rows)
	}
	if res := c.simpleQuery(`CREATE TABLE t_jsonb_pi (id INT PRIMARY KEY, j JSONB)`); res.err != nil {
		t.Fatalf("CREATE TABLE t_jsonb_pi: %v", res.err)
	}
	if res := c.simpleQuery(`INSERT INTO t_jsonb_pi VALUES (1, '{"a":1}')`); res.err != nil {
		t.Fatalf("INSERT t_jsonb_pi: %v", res.err)
	}
	if res := c.simpleQuery(`SELECT COALESCE(ARRAY[j || j], ARRAY['{}'::jsonb]) FROM t_jsonb_pi`); res.err != nil {
		t.Fatalf("COALESCE ARRAY[jsonb_col || jsonb_col]: unexpected err: %v", res.err)
	}
	if res := c.simpleQuery(`SELECT COALESCE(ARRAY[jsonb_set('{}'::jsonb, '{a}', '1'::jsonb) || '{}'], ARRAY['{}'::jsonb])`); res.err != nil {
		t.Fatalf("COALESCE ARRAY[jsonb_set || '{}']: unexpected err: %v", res.err)
	}
	if res := c.simpleQuery(`WITH t AS (SELECT COALESCE(parse_ident(NULL), NULL) AS a) SELECT (COALESCE(a, '{fallback}'))[1] FROM t`); res.err != nil {
		t.Fatalf("COALESCE(parse_ident(NULL), NULL) via CTE: unexpected err: %v", res.err)
	} else if len(res.rows) != 1 || len(res.rows[0]) != 1 || string(res.rows[0][0]) != `fallback` {
		t.Fatalf("COALESCE(parse_ident(NULL), NULL) via CTE = %q, want fallback", res.rows)
	}
	if res := c.simpleQuery(`WITH t AS (SELECT '{a}'::_text AS a) SELECT COALESCE(parse_ident(NULL), a) FROM t`); res.err != nil {
		t.Fatalf("COALESCE parse_ident with _text CTE: unexpected err: %v", res.err)
	}
	if res := c.simpleQuery(`SELECT array_to_string(ARRAY[d, '2026-01-02'::date], ',') FROM t_date_scalar`); res.err != nil {
		t.Fatalf("array_to_string DATE col + DATE cast: unexpected err: %v", res.err)
	} else if len(res.rows) != 1 || len(res.rows[0]) != 1 || string(res.rows[0][0]) != `2026-01-01,2026-01-02` {
		t.Fatalf("array_to_string DATE col + DATE cast = %q, want 2026-01-01,2026-01-02", res.rows)
	}
	if res := c.simpleQuery(`WITH t AS (SELECT '{{a},{b,c}}'::text AS v) SELECT COALESCE(parse_ident(NULL), v::text[]) FROM t`); res.err == nil || res.err.Code != "2202E" {
		t.Fatalf("COALESCE runtime ragged text[] cast: got %v, want SQLSTATE 2202E", res.err)
	}
	res = c.simpleQuery(`SELECT COALESCE((SELECT '{"x":["a"]}'::jsonb -> 'x'), '[]'::jsonb)`)
	if res.err != nil {
		t.Fatalf("COALESCE JSONB array scalar subquery: unexpected err: %v", res.err)
	}
	if len(res.rows) != 1 || len(res.rows[0]) != 1 || string(res.rows[0][0]) != `["a"]` {
		t.Fatalf("COALESCE JSONB array scalar subquery = %q, want [\"a\"]", res.rows)
	}
	res = c.simpleQuery(`SELECT COALESCE(parse_ident(NULL), 1 + 2)`)
	if res.err == nil || res.err.Code != "42804" {
		t.Fatalf("COALESCE incompatible int binary expr: got %v, want SQLSTATE 42804", res.err)
	}
	res = c.simpleQuery(`SELECT NULLIF(parse_ident('a'), '{a}')`)
	if res.err != nil || len(res.rows) != 1 || len(res.rows[0]) != 1 || res.rows[0][0] != nil {
		t.Fatalf("NULLIF(parse_ident('a'), '{a}') = (%q, %v), want (NULL, nil)", res.rows, res.err)
	}

	if res := c.simpleQuery(`CREATE TABLE arrtest_pi (id INT PRIMARY KEY, vals INT[])`); res.err != nil {
		t.Fatalf("CREATE TABLE arrtest_pi: %v", res.err)
	}
	if res := c.simpleQuery(`INSERT INTO arrtest_pi VALUES (1, '{1,2}')`); res.err != nil {
		t.Fatalf("INSERT arrtest_pi: %v", res.err)
	}
	if res := c.simpleQuery(`SELECT COALESCE((SELECT vals FROM arrtest_pi), ARRAY[3,4]::int[])`); res.err != nil {
		t.Fatalf("COALESCE INT[] scalar subquery: unexpected err: %v", res.err)
	} else if len(res.rows) != 1 || len(res.rows[0]) != 1 || string(res.rows[0][0]) != "{1,2}" {
		t.Fatalf("COALESCE INT[] scalar subquery = %q, want {1,2}", res.rows)
	}

	if res := c.simpleQuery(`CREATE TABLE tr_pi (id INT PRIMARY KEY, name TEXT)`); res.err != nil {
		t.Fatalf("CREATE TABLE tr_pi: %v", res.err)
	}
	if res := c.simpleQuery(`INSERT INTO tr_pi VALUES (1, 'hello')`); res.err != nil {
		t.Fatalf("INSERT tr_pi: %v", res.err)
	}
	for _, q := range []string{
		`SELECT COALESCE(parse_ident(NULL), ARRAY[name]) FROM tr_pi`,
		`SELECT COALESCE(ARRAY['x'], ARRAY[name]) FROM tr_pi`,
	} {
		res := c.simpleQuery(q)
		if res.err != nil {
			t.Fatalf("%s: unexpected err: %v", q, res.err)
		}
		if len(res.rows) != 1 || len(res.rows[0]) != 1 {
			t.Fatalf("%s: unexpected rows %q", q, res.rows)
		}
	}
	if res := c.simpleQuery(`SELECT (COALESCE('{fallback}', ARRAY[name]))[1] FROM tr_pi`); res.err != nil {
		t.Fatalf("COALESCE literal with ARRAY[text_col]: unexpected err: %v", res.err)
	} else if len(res.rows) != 1 || len(res.rows[0]) != 1 || string(res.rows[0][0]) != "fallback" {
		t.Fatalf("COALESCE literal with ARRAY[text_col] = %q, want fallback", res.rows)
	}

	if res := c.simpleQuery(`CREATE TABLE tr_pi_bad (id INT PRIMARY KEY, n INT, flag BOOL)`); res.err != nil {
		t.Fatalf("CREATE TABLE tr_pi_bad: %v", res.err)
	}
	if res := c.simpleQuery(`INSERT INTO tr_pi_bad VALUES (1, 42, true)`); res.err != nil {
		t.Fatalf("INSERT tr_pi_bad: %v", res.err)
	}
	for _, q := range []string{
		`SELECT COALESCE(parse_ident(NULL), n) FROM tr_pi_bad`,
		`SELECT COALESCE(parse_ident(NULL), flag) FROM tr_pi_bad`,
		`SELECT COALESCE(parse_ident(NULL), ARRAY[n]) FROM tr_pi_bad`,
		`SELECT COALESCE(parse_ident(NULL), ARRAY[flag]) FROM tr_pi_bad`,
		`SELECT CASE WHEN false THEN parse_ident('a') ELSE n END FROM tr_pi_bad`,
		`SELECT CASE WHEN false THEN parse_ident('a') ELSE flag END FROM tr_pi_bad`,
	} {
		res := c.simpleQuery(q)
		if res.err == nil || res.err.Code != "42804" {
			t.Fatalf("%s: got %v, want SQLSTATE 42804", q, res.err)
		}
	}

	c.writeParse("pi_coalesce_param", `SELECT (COALESCE(parse_ident(NULL), $1))[1]`, nil)
	c.writeDescribe('S', "pi_coalesce_param")
	c.writeSync()
	expectMsg(t, c, respParseComplete)
	typ, payload, err = c.readMsg()
	if err != nil || typ != respParamDescription || len(payload) != 6 || int(binary.BigEndian.Uint16(payload)) != 1 {
		t.Fatalf("COALESCE param description = %q %v %v", typ, payload, err)
	}
	if gotOID := binary.BigEndian.Uint32(payload[2:]); gotOID != OIDTextArray {
		t.Fatalf("COALESCE param OID = %d, want %d", gotOID, OIDTextArray)
	}
	expectMsg(t, c, respRowDescription)
	expectMsg(t, c, respReadyForQuery)

	c.writeBind("", "pi_coalesce_param", []int16{0}, [][]byte{[]byte("{fallback}")}, []int16{0})
	c.writeExecute("", 0)
	c.writeSync()
	expectMsg(t, c, respBindComplete)
	typ, payload, err = c.readMsg()
	if err != nil || typ != respDataRow {
		t.Fatalf("COALESCE param bind result = %q %v %v", typ, payload, err)
	}
	row = parseDataRow(payload)
	if len(row) != 1 || string(row[0]) != "fallback" {
		t.Fatalf("COALESCE param bind returned %q, want %q", row, "fallback")
	}
	expectMsg(t, c, respCommandComplete)
	expectMsg(t, c, respReadyForQuery)

	c.writeParse("pi_nullif_param", `SELECT NULLIF(parse_ident('a'), $1)`, nil)
	c.writeDescribe('S', "pi_nullif_param")
	c.writeSync()
	expectMsg(t, c, respParseComplete)
	typ, payload, err = c.readMsg()
	if err != nil || typ != respParamDescription || len(payload) != 6 || int(binary.BigEndian.Uint16(payload)) != 1 {
		t.Fatalf("NULLIF param description = %q %v %v", typ, payload, err)
	}
	if gotOID := binary.BigEndian.Uint32(payload[2:]); gotOID != OIDTextArray {
		t.Fatalf("NULLIF param OID = %d, want %d", gotOID, OIDTextArray)
	}
	expectMsg(t, c, respRowDescription)
	expectMsg(t, c, respReadyForQuery)

	c.writeBind("", "pi_nullif_param", []int16{0}, [][]byte{[]byte("{a}")}, []int16{0})
	c.writeExecute("", 0)
	c.writeSync()
	expectMsg(t, c, respBindComplete)
	typ, payload, err = c.readMsg()
	if err != nil || typ != respDataRow {
		t.Fatalf("NULLIF param bind result = %q %v %v", typ, payload, err)
	}
	row = parseDataRow(payload)
	if len(row) != 1 || row[0] != nil {
		t.Fatalf("NULLIF param bind returned %q, want NULL", row)
	}
	expectMsg(t, c, respCommandComplete)
	expectMsg(t, c, respReadyForQuery)

	c.writeParse("pi_case_param", `SELECT CASE WHEN false THEN parse_ident('a') ELSE $1 END`, nil)
	c.writeDescribe('S', "pi_case_param")
	c.writeSync()
	expectMsg(t, c, respParseComplete)
	typ, payload, err = c.readMsg()
	if err != nil || typ != respParamDescription || len(payload) != 6 || int(binary.BigEndian.Uint16(payload)) != 1 {
		t.Fatalf("CASE param description = %q %v %v", typ, payload, err)
	}
	if gotOID := binary.BigEndian.Uint32(payload[2:]); gotOID != OIDTextArray {
		t.Fatalf("CASE param OID = %d, want %d", gotOID, OIDTextArray)
	}
	expectMsg(t, c, respRowDescription)
	expectMsg(t, c, respReadyForQuery)

	c.writeBind("", "pi_case_param", []int16{0}, [][]byte{[]byte("{fallback}")}, []int16{0})
	c.writeExecute("", 0)
	c.writeSync()
	expectMsg(t, c, respBindComplete)
	typ, payload, err = c.readMsg()
	if err != nil || typ != respDataRow {
		t.Fatalf("CASE param bind result = %q %v %v", typ, payload, err)
	}
	row = parseDataRow(payload)
	if len(row) != 1 || string(row[0]) != `{fallback}` {
		t.Fatalf("CASE param bind returned %q, want {fallback}", row)
	}
	expectMsg(t, c, respCommandComplete)
	expectMsg(t, c, respReadyForQuery)

	for _, tc := range []struct {
		name string
		oid  uint32
	}{
		{"case_explicit_text_arr", OIDTextArray},
		{"case_explicit_varchar_arr", OIDVarcharArray},
	} {
		c.writeParse(tc.name, `SELECT CASE WHEN true THEN $1 ELSE $2 END`, []uint32{tc.oid, tc.oid})
		c.writeDescribe('S', tc.name)
		c.writeSync()
		expectMsg(t, c, respParseComplete)
		expectMsg(t, c, respParamDescription)
		typ, payload, err = c.readMsg()
		if err != nil || typ != respRowDescription {
			t.Fatalf("%s RowDescription = %q %v %v", tc.name, typ, payload, err)
		}
		if len(payload) < 2 || binary.BigEndian.Uint16(payload) != 1 {
			t.Fatalf("%s RowDescription field count invalid: %v", tc.name, payload)
		}
		pos := 2
		for pos < len(payload) && payload[pos] != 0 {
			pos++
		}
		pos++ // null terminator
		pos += 6
		if pos+4 > len(payload) {
			t.Fatalf("%s RowDescription truncated: %v", tc.name, payload)
		}
		if gotOID := binary.BigEndian.Uint32(payload[pos : pos+4]); gotOID != tc.oid {
			t.Fatalf("%s RowDescription OID = %d, want %d", tc.name, gotOID, tc.oid)
		}
		expectMsg(t, c, respReadyForQuery)
	}
}

func TestPGWire_TextArrayNullElements(t *testing.T) {
	qv := query.ArrayValue([]query.Value{
		query.NullValue(),
		query.StringValue(""),
		query.StringValue("NULL"),
		query.StringValue("a"),
		query.StringValue("x\fy"),
		query.StringValue("x\vy"),
	})
	gotQV, err := appendEncodedQueryValueText(nil, qv, OIDTextArray)
	if err != nil {
		t.Fatalf("appendEncodedQueryValueText: %v", err)
	}
	const want = "{NULL,\"\",\"NULL\",a,\"x\fy\",\"x\vy\"}"
	if string(gotQV) != want {
		t.Fatalf("appendEncodedQueryValueText = %q, want %q", string(gotQV), want)
	}

	gotJSON, err := appendEncodedText(nil, []byte(`[null,"","NULL","a","x\u000cy","x\u000by"]`), OIDTextArray)
	if err != nil {
		t.Fatalf("appendEncodedText: %v", err)
	}
	if string(gotJSON) != want {
		t.Fatalf("appendEncodedText = %q, want %q", string(gotJSON), want)
	}

	nestedQV := query.ArrayValue([]query.Value{
		query.ArrayValue([]query.Value{query.Int64Value(1), query.Int64Value(2), query.Int64Value(3), query.Int64Value(4)}),
		query.ArrayValue([]query.Value{query.NullValue(), query.StringValue(""), query.StringValue("NULL"), query.StringValue("x\fy")}),
	})
	const wantNested = "{{1,2,3,4},{NULL,\"\",\"NULL\",\"x\fy\"}}"
	gotNestedQV, err := appendEncodedQueryValueText(nil, nestedQV, OIDTextArray)
	if err != nil {
		t.Fatalf("nested appendEncodedQueryValueText: %v", err)
	}
	if string(gotNestedQV) != wantNested {
		t.Fatalf("nested appendEncodedQueryValueText = %q, want %q", string(gotNestedQV), wantNested)
	}
	gotNestedJSON, err := appendEncodedText(nil, []byte(`[[1,2,3,4],[null,"","NULL","x\u000cy"]]`), OIDTextArray)
	if err != nil {
		t.Fatalf("nested appendEncodedText: %v", err)
	}
	if string(gotNestedJSON) != wantNested {
		t.Fatalf("nested appendEncodedText = %q, want %q", string(gotNestedJSON), wantNested)
	}

	raggedQV := query.ArrayValue([]query.Value{
		query.ArrayValue([]query.Value{query.Int64Value(1), query.Int64Value(2)}),
		query.ArrayValue([]query.Value{query.Int64Value(3)}),
	})
	if _, err := appendEncodedQueryValueText(nil, raggedQV, OIDTextArray); err == nil {
		t.Fatalf("expected error for ragged query.Value array")
	}
	if _, err := appendEncodedText(nil, []byte(`[[1,2],[3]]`), OIDTextArray); err == nil {
		t.Fatalf("expected error for ragged JSON array")
	}
	if _, err := appendEncodedText(nil, []byte(`[[1,2],"scalar"]`), OIDTextArray); err == nil {
		t.Fatalf("expected error for mixed sub-array and scalar JSON array")
	}
	if _, err := appendEncodedText(nil, []byte(`[[[1,2]],[[3]]]`), OIDTextArray); err == nil {
		t.Fatalf("expected error for ragged 3D JSON array")
	}

	// 6-dimensional arrays must succeed; 7-dimensional arrays must return SQLSTATE 54000.
	wrapQV := func(v query.Value, depth int) query.Value {
		for i := 1; i < depth; i++ {
			v = query.ArrayValue([]query.Value{v})
		}
		return v
	}
	wrapJSON := func(depth int) []byte {
		s := "1"
		for i := 0; i < depth; i++ {
			s = "[" + s + "]"
		}
		return []byte(s)
	}
	if got, err := appendEncodedQueryValueText(nil, wrapQV(query.ArrayValue([]query.Value{query.Int64Value(1)}), 6), OIDTextArray); err != nil || string(got) != "{{{{{{1}}}}}}" {
		t.Fatalf("6D query.Value array = (%q, %v), want ({{{{{{1}}}}}}, nil)", got, err)
	}
	if got, err := appendEncodedText(nil, wrapJSON(6), OIDTextArray); err != nil || string(got) != "{{{{{{1}}}}}}" {
		t.Fatalf("6D JSON array = (%q, %v), want ({{{{{{1}}}}}}, nil)", got, err)
	}
	if _, err := appendEncodedQueryValueText(nil, wrapQV(query.ArrayValue([]query.Value{query.Int64Value(1)}), 7), OIDTextArray); err == nil {
		t.Fatalf("expected SQLSTATE 54000 for 7D query.Value array")
	} else if pgErr, ok := err.(*PGError); !ok || pgErr.Code != "54000" {
		t.Fatalf("7D query.Value array err = %v, want PGError 54000", err)
	}
	if _, err := appendEncodedText(nil, wrapJSON(7), OIDTextArray); err == nil {
		t.Fatalf("expected SQLSTATE 54000 for 7D JSON array")
	} else if pgErr, ok := err.(*PGError); !ok || pgErr.Code != "54000" {
		t.Fatalf("7D JSON array err = %v, want PGError 54000", err)
	}
}
