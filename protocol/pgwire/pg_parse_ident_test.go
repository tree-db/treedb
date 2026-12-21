package pgwire

import (
	"encoding/binary"
	"errors"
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
		{`SELECT parse_ident('public.Notes junk', false)`, OIDTextArray, `{public,notes}`},
		{"SELECT parse_ident('public.\"a\fb\"')", OIDTextArray, "{public,\"a\fb\"}"},
		{"SELECT parse_ident('public.\"a\vb\"')", OIDTextArray, "{public,\"a\vb\"}"},
		{`SELECT (pg_catalog.parse_ident('public."Notes"'))[1]::pg_catalog.name`, OIDText, `public`},
		{`SELECT COALESCE(parse_ident('public.Notes'), parse_ident('fallback'))`, OIDTextArray, `{public,notes}`},
		{`SELECT COALESCE(parse_ident(NULL), parse_ident('fallback'))`, OIDTextArray, `{fallback}`},
		{`SELECT COALESCE(parse_ident(NULL), ARRAY[]::text[])`, OIDTextArray, `{}`},
		{`SELECT ARRAY[['a','b'],['c','d']]::text[][]`, OIDTextArray, `{{a,b},{c,d}}`},
		{`SELECT ARRAY[parse_ident('a.b'), parse_ident('c.d')]`, OIDTextArray, `{{a,b},{c,d}}`},
		{`SELECT NULLIF(parse_ident('a'), parse_ident('b'))`, OIDTextArray, `{a}`},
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

	for _, q := range []string{
		`SELECT parse_ident(NULL)`,
		`SELECT parse_ident('public.Notes', NULL)`,
	} {
		res := c.simpleQuery(q)
		if res.err != nil || len(res.rows) != 1 || len(res.rows[0]) != 1 || res.rows[0][0] != nil {
			t.Fatalf("%s: got (%q, %v), want (NULL, nil)", q, res.rows, res.err)
		}
	}

	res := c.simpleQuery(`SELECT parse_ident('a', 'invalid_bool')`)
	if res.err == nil || res.err.Code != "22P02" {
		t.Fatalf("invalid_bool: got %v, want SQLSTATE 22P02", res.err)
	}
	res = c.simpleQuery(`SELECT parse_ident('public.Notes junk', true)`)
	if res.err == nil || res.err.Code != "22023" {
		t.Fatalf("strict_mode trailing junk: got %v, want SQLSTATE 22023", res.err)
	}
	res = c.simpleQuery(`SELECT ARRAY[parse_ident('a.b'), parse_ident('c')]`)
	if res.err == nil || res.err.Code != "2202E" {
		t.Fatalf("ragged ARRAY[parse_ident]: got %v, want SQLSTATE 2202E", res.err)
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
	if err != nil || typ != respParamDescription || len(payload) != 6 || int(binary.BigEndian.Uint16(payload)) != 1 {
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

	c.writeParse("pi_arr_param", `SELECT ARRAY[parse_ident($1, $2)]`, nil)
	c.writeDescribe('S', "pi_arr_param")
	c.writeSync()
	expectMsg(t, c, respParseComplete)
	typ, payload, err = c.readMsg()
	if err != nil || typ != respParamDescription || len(payload) != 2+4*len(wantOIDs) || int(binary.BigEndian.Uint16(payload)) != len(wantOIDs) {
		t.Fatalf("array param description = %q %v %v", typ, payload, err)
	}
	gotOIDs = gotOIDs[:0]
	for i := range wantOIDs {
		gotOIDs = append(gotOIDs, binary.BigEndian.Uint32(payload[2+4*i:]))
	}
	if !slices.Equal(gotOIDs, wantOIDs) {
		t.Fatalf("array parameter OIDs = %v, want %v", gotOIDs, wantOIDs)
	}
	expectMsg(t, c, respRowDescription)
	expectMsg(t, c, respReadyForQuery)

	c.writeBind("", "pi_arr_param", []int16{1, 1}, [][]byte{[]byte("public.Notes"), {1}}, []int16{0})
	c.writeExecute("", 0)
	c.writeSync()
	expectMsg(t, c, respBindComplete)
	typ, payload, err = c.readMsg()
	if err != nil || typ != respDataRow {
		t.Fatalf("array binary bind result = %q %v %v", typ, payload, err)
	}
	row = parseDataRow(payload)
	if len(row) != 1 || string(row[0]) != `{{public,notes}}` {
		t.Fatalf("array binary bind returned %q, want %q", row, `{{public,notes}}`)
	}
	expectMsg(t, c, respCommandComplete)
	expectMsg(t, c, respReadyForQuery)
}

func TestPGWire_TextArrayNullElements(t *testing.T) {
	qv := query.ArrayValue([]query.Value{
		query.NullValue(),
		query.StringValue(""),
		query.StringValue("NULL"),
		query.StringValue("a\fb"),
		query.StringValue("c\vd"),
	})
	got, err := appendEncodedQueryValueText(nil, qv, OIDTextArray)
	if err != nil {
		t.Fatalf("appendEncodedQueryValueText: %v", err)
	}
	const want = "{NULL,\"\",\"NULL\",\"a\fb\",\"c\vd\"}"
	if string(got) != want {
		t.Fatalf("appendEncodedQueryValueText = %q, want %q", got, want)
	}

	gotAny, err := appendEncodedText(nil, "[null,\"\",\"NULL\",\"a\\fb\",\"c\\u000bd\"]", OIDTextArray)
	if err != nil {
		t.Fatalf("appendEncodedText: %v", err)
	}
	if string(gotAny) != want {
		t.Fatalf("appendEncodedText = %q, want %q", gotAny, want)
	}

	nested := query.ArrayValue([]query.Value{
		query.ArrayValue([]query.Value{query.NullValue(), query.StringValue("")}),
		query.ArrayValue([]query.Value{query.StringValue("NULL"), query.StringValue("ok")}),
	})
	gotNested, err := appendEncodedQueryValueText(nil, nested, OIDTextArray)
	if err != nil {
		t.Fatalf("nested appendEncodedQueryValueText: %v", err)
	}
	const wantNested = `{{NULL,""},{"NULL",ok}}`
	if string(gotNested) != wantNested {
		t.Fatalf("nested appendEncodedQueryValueText = %q, want %q", gotNested, wantNested)
	}

	gotNestedAny, err := appendEncodedText(nil, `[[null,""],["NULL","ok"]]`, OIDTextArray)
	if err != nil {
		t.Fatalf("nested appendEncodedText: %v", err)
	}
	if string(gotNestedAny) != wantNested {
		t.Fatalf("nested appendEncodedText = %q, want %q", gotNestedAny, wantNested)
	}

	emptyMD := query.ArrayValue([]query.Value{
		query.ArrayValue(nil),
		query.ArrayValue(nil),
	})
	gotEmptyMD, err := appendEncodedQueryValueText(nil, emptyMD, OIDTextArray)
	if err != nil {
		t.Fatalf("emptyMD appendEncodedQueryValueText: %v", err)
	}
	if string(gotEmptyMD) != "{}" {
		t.Fatalf("emptyMD appendEncodedQueryValueText = %q, want {}", gotEmptyMD)
	}
	gotEmptyMDAny, err := appendEncodedText(nil, `[[],[]]`, OIDTextArray)
	if err != nil {
		t.Fatalf("emptyMD appendEncodedText: %v", err)
	}
	if string(gotEmptyMDAny) != "{}" {
		t.Fatalf("emptyMD appendEncodedText = %q, want {}", gotEmptyMDAny)
	}

	ragged := query.ArrayValue([]query.Value{
		query.ArrayValue([]query.Value{query.StringValue("a"), query.StringValue("b")}),
		query.ArrayValue([]query.Value{query.StringValue("c")}),
	})
	if _, err := appendEncodedQueryValueText(nil, ragged, OIDTextArray); err == nil {
		t.Fatal("ragged QueryValue: expected error, got nil")
	} else {
		var pgErr *PGError
		if !errors.As(err, &pgErr) || pgErr.Code != "2202E" {
			t.Fatalf("ragged QueryValue: got %v, want SQLSTATE 2202E", err)
		}
	}
	if _, err := appendEncodedText(nil, `[[[1,2]],[[3]]]`, OIDTextArray); err == nil {
		t.Fatal("ragged 3D JSON: expected error, got nil")
	} else {
		var pgErr *PGError
		if !errors.As(err, &pgErr) || pgErr.Code != "2202E" {
			t.Fatalf("ragged 3D JSON: got %v, want SQLSTATE 2202E", err)
		}
	}

	sixD := query.StringValue("1")
	for range 6 {
		sixD = query.ArrayValue([]query.Value{sixD})
	}
	if got6, err := appendEncodedQueryValueText(nil, sixD, OIDTextArray); err != nil || string(got6) != "{{{{{{1}}}}}}" {
		t.Fatalf("6D QueryValue: got (%q, %v), want ({{{{{{1}}}}}}, nil)", got6, err)
	}
	sevenD := query.ArrayValue([]query.Value{sixD})
	if _, err := appendEncodedQueryValueText(nil, sevenD, OIDTextArray); err == nil {
		t.Fatal("7D QueryValue: expected error, got nil")
	} else {
		var pgErr *PGError
		if !errors.As(err, &pgErr) || pgErr.Code != "54000" {
			t.Fatalf("7D QueryValue: got %v, want SQLSTATE 54000", err)
		}
	}
	if _, err := appendEncodedText(nil, `[[[[[[[1]]]]]]]`, OIDTextArray); err == nil {
		t.Fatal("7D JSON: expected error, got nil")
	} else {
		var pgErr *PGError
		if !errors.As(err, &pgErr) || pgErr.Code != "54000" {
			t.Fatalf("7D JSON: got %v, want SQLSTATE 54000", err)
		}
	}
}
