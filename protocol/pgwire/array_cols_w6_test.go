package pgwire

import (
	"encoding/binary"
	"slices"
	"testing"
)

func TestPGWire_ArrayToString(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()
	for _, q := range []string{
		`CREATE TABLE arr_join (id INT PRIMARY KEY, vals INT[])`,
		`INSERT INTO arr_join VALUES (1, '{{3,NULL},{-1,2}}')`,
	} {
		if res := c.simpleQuery(q); res.err != nil {
			t.Fatalf("%s: %v", q, res.err)
		}
	}
	res := c.simpleQuery(`SELECT array_to_string(vals, ',', 'x') FROM arr_join WHERE id = 1`)
	if res.err != nil || len(res.cols) != 1 || res.cols[0].OID != OIDText || len(res.rows) != 1 ||
		len(res.rows[0]) != 1 || string(res.rows[0][0]) != "3,x,-1,2" {
		t.Fatalf("stored array result = %+v", res)
	}
	res = c.simpleQuery(`SELECT array_to_string('{bad}'::int[], ',')`)
	if res.err == nil || res.err.Code != "22P02" {
		t.Fatalf("invalid literal SQLSTATE: %v", res.err)
	}
	for _, tc := range []struct {
		query string
		state string
	}{
		{`SELECT array_to_string(ARRAY[2147483647 + 1]::bigint[], ',')`, "22003"},
		{`SELECT array_to_string(ARRAY[[1,2],['003','004']], ',')`, "42846"},
		{`SELECT array_to_string(NULL::integer, ',')`, "42883"},
		{`SELECT array_to_string(ARRAY[COALESCE(1,2),'bad'], ',')`, "22P02"},
		{`SELECT array_to_string(vals::int[], NULL, 'x') FROM (SELECT '{bad}'::text AS vals) AS src`, "22P02"},
	} {
		res = c.simpleQuery(tc.query)
		if res.err == nil || res.err.Code != tc.state {
			t.Fatalf("%s: got %v, want SQLSTATE %s", tc.query, res.err, tc.state)
		}
	}

	c.writeParse("arr", `SELECT array_to_string($1::_int4, $2, $3)`, nil)
	c.writeDescribe('S', "arr")
	c.writeSync()
	expectMsg(t, c, respParseComplete)
	typ, payload, err := c.readMsg()
	wantOIDs := []uint32{OIDInt4Array, OIDText, OIDText}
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

	c.writeBind("", "arr", nil, [][]byte{[]byte("{{3,NULL},{-1,2}}"), []byte("--"), []byte("x")}, nil)
	c.writeExecute("", 0)
	c.writeSync()
	expectMsg(t, c, respBindComplete)
	typ, payload, err = c.readMsg()
	if err != nil || typ != respDataRow {
		t.Fatalf("text-array bind result = %q %v %v", typ, payload, err)
	}
	row := parseDataRow(payload)
	if len(row) != 1 || string(row[0]) != "3--x---1--2" {
		t.Fatalf("text-array bind returned %q", row)
	}
	expectMsg(t, c, respCommandComplete)
	expectMsg(t, c, respReadyForQuery)

	c.writeBind("", "arr", nil, [][]byte{[]byte("{2147483648}"), []byte(","), nil}, nil)
	c.writeExecute("", 0)
	c.writeSync()
	expectMsg(t, c, respBindComplete)
	typ, payload, err = c.readMsg()
	if err != nil || typ != respError || parseErrorPayload(payload).Code != "22003" {
		t.Fatalf("overflowing text-array bind result = %q %v %v", typ, payload, err)
	}
	expectMsg(t, c, respReadyForQuery)

	c.writeParse("arr_bool", `SELECT array_to_string($1::bool[], ',')`, nil)
	c.writeBind("", "arr_bool", nil, [][]byte{[]byte("{bad}")}, nil)
	c.writeExecute("", 0)
	c.writeSync()
	expectMsg(t, c, respParseComplete)
	expectMsg(t, c, respBindComplete)
	typ, payload, err = c.readMsg()
	if err != nil || typ != respError || parseErrorPayload(payload).Code != "22P02" {
		t.Fatalf("invalid boolean text-array bind = %q %v %v", typ, payload, err)
	}
	expectMsg(t, c, respReadyForQuery)

	// Binary-encoded empty int4 array decodes to "{}" and yields "" from array_to_string.
	binaryArray := make([]byte, 12)
	binary.BigEndian.PutUint32(binaryArray[8:], OIDInt4)
	c.writeBind("", "arr", []int16{FormatBinary, FormatText, FormatText}, [][]byte{binaryArray, []byte(","), nil}, nil)
	c.writeExecute("", 0)
	c.writeSync()
	expectMsg(t, c, respBindComplete)
	typ, payload, err = c.readMsg()
	if err != nil || typ != respDataRow {
		t.Fatalf("binary empty int4 array bind result = %q %v %v", typ, payload, err)
	}
	row = parseDataRow(payload)
	if len(row) != 1 || len(row[0]) != 0 {
		t.Fatalf("binary empty int4 array bind returned %q, want empty string", row)
	}
	expectMsg(t, c, respCommandComplete)
	expectMsg(t, c, respReadyForQuery)
}

func TestPGWire_ArrayColumnsOIDsAndCopyFailClosedW6(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	for _, q := range []string{
		`CREATE TABLE arr_wire (id INT PRIMARY KEY, i4 INT[], txt TEXT[], bin BYTEA[], f8 FLOAT8[], b BOOL[])`,
		`INSERT INTO arr_wire (id, i4, txt, bin, f8, b) VALUES (1, '{1,2}', '{"a","b c"}', ARRAY['\xdeadbeef'::bytea], '{1.5,2.5}', '{t,f}')`,
	} {
		res := c.simpleQuery(q)
		if res.err != nil {
			t.Fatalf("%s: %+v", q, res.err)
		}
	}

	res := c.simpleQuery(`SELECT i4, txt, bin, f8, b FROM arr_wire WHERE id = 1`)
	if res.err != nil {
		t.Fatalf("SELECT arr_wire: %+v", res.err)
	}
	wantOIDs := []uint32{OIDInt4Array, OIDTextArray, OIDByteaArray, OIDFloat8Array, OIDBoolArray}
	if len(res.cols) != len(wantOIDs) {
		t.Fatalf("cols len = %d, want %d", len(res.cols), len(wantOIDs))
	}
	for i, want := range wantOIDs {
		if res.cols[i].OID != want {
			t.Fatalf("col[%d] (%s) OID = %d, want %d", i, res.cols[i].Name, res.cols[i].OID, want)
		}
	}
	if len(res.rows) != 1 || len(res.rows[0]) != 5 {
		t.Fatalf("unexpected rows: %+v", res.rows)
	}
	wantVals := []string{`{1,2}`, `{a,"b c"}`, `{"\\xdeadbeef"}`, `{1.5,2.5}`, `{true,false}`}
	for i, want := range wantVals {
		if got := string(res.rows[0][i]); got != want {
			t.Fatalf("row[0][%d] = %q, want %q", i, got, want)
		}
	}

	// COPY TEXT targeting an array column must fail closed (never accept raw JSON ["bad"] into INT[]).
	_, pgErr, _ := runCopyInFrames(t, c, `COPY arr_wire (id, i4) FROM STDIN`, [][]byte{
		[]byte("2\t[\"bad\"]\n"),
	})
	if pgErr == nil {
		t.Fatalf("expected COPY TEXT error on array column i4, got nil")
	}
	if pgErr.Code != SQLStateFeatureNotSupported {
		t.Fatalf("COPY TEXT array error SQLSTATE = %q (msg=%q), want %q", pgErr.Code, pgErr.Message, SQLStateFeatureNotSupported)
	}

	// Binary result format for array OIDs must fail closed (0A000) rather than
	// emitting ASCII PG array text tagged as binary.
	for _, tc := range []struct {
		oid  uint32
		in   string
		want string
	}{
		{OIDInt4Array, `{1,2}`, `{1,2}`},
		{OIDTextArray, `{1,2}`, `{1,2}`},
		// PG bytea_output=hex canonicalizes escape-format bytea elements "1"/"2" to \x31/\x32.
		{OIDByteaArray, `{1,2}`, `{"\\x31","\\x32"}`},
		{OIDFloat8Array, `{1,2}`, `{1,2}`},
		{OIDBoolArray, `{true,false}`, `{true,false}`},
		{OIDJSONArray, `{1,2}`, `{1,2}`},
	} {
		if _, err := appendEncodedValue(nil, tc.in, tc.oid, FormatBinary); err == nil {
			t.Fatalf("expected binary format error for array OID %d, got nil", tc.oid)
		} else if pe, ok := err.(*PGError); !ok || pe.Code != SQLStateFeatureNotSupported {
			t.Fatalf("binary format error for array OID %d = %v, want PGError %s", tc.oid, err, SQLStateFeatureNotSupported)
		}
		got, err := appendEncodedValue(nil, tc.in, tc.oid, FormatText)
		if err != nil || string(got) != tc.want {
			t.Fatalf("text format for array OID %d = (%q, %v), want (%q, nil)", tc.oid, string(got), err, tc.want)
		}
	}
}
