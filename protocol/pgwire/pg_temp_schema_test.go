package pgwire

import (
	"bytes"
	"encoding/binary"
	"testing"

	tdbsql "treedb.dev/sql"
)

func TestPGTempSchemaOIDInferenceAndEncoding(t *testing.T) {
	if OIDOID != 26 {
		t.Fatalf("OIDOID = %d, want 26", OIDOID)
	}
	if got := oidTypeSize(OIDOID); got != 4 {
		t.Fatalf("oidTypeSize(OIDOID) = %d, want 4", got)
	}

	cases := []struct {
		name string
		expr *tdbsql.FuncExpr
		want uint32
	}{
		{name: "unqualified pg_my_temp_schema", expr: &tdbsql.FuncExpr{Name: "pg_my_temp_schema"}, want: OIDOID},
		{name: "qualified pg_my_temp_schema", expr: &tdbsql.FuncExpr{Name: "pg_catalog.pg_my_temp_schema"}, want: OIDOID},
		{name: "upper qualified PG_MY_TEMP_SCHEMA", expr: &tdbsql.FuncExpr{Name: "PG_CATALOG.PG_MY_TEMP_SCHEMA"}, want: OIDOID},
		{name: "unqualified pg_is_other_temp_schema", expr: &tdbsql.FuncExpr{Name: "pg_is_other_temp_schema"}, want: OIDBool},
		{name: "qualified pg_is_other_temp_schema", expr: &tdbsql.FuncExpr{Name: "pg_catalog.pg_is_other_temp_schema"}, want: OIDBool},
		{name: "upper qualified PG_IS_OTHER_TEMP_SCHEMA", expr: &tdbsql.FuncExpr{Name: "PG_CATALOG.PG_IS_OTHER_TEMP_SCHEMA"}, want: OIDBool},
	}
	for _, tc := range cases {
		if got := inferExprOID(tc.expr, nil); got != tc.want {
			t.Fatalf("%s: inferExprOID = %d, want %d", tc.name, got, tc.want)
		}
	}

	// Binary OID encoding must be exactly 4 bytes (big-endian uint32).
	for _, v := range []int64{0, 16384, 4294967295} {
		gotBin, err := appendEncodedBinary(nil, v, OIDOID)
		if err != nil {
			t.Fatalf("appendEncodedBinary(%d, OIDOID) err: %v", v, err)
		}
		wantBin := binary.BigEndian.AppendUint32(nil, uint32(v))
		if len(gotBin) != 4 || !bytes.Equal(gotBin, wantBin) {
			t.Fatalf("appendEncodedBinary(%d, OIDOID) = %x (len %d), want %x (len 4)", v, gotBin, len(gotBin), wantBin)
		}
	}

	gotText, err := appendEncodedText(nil, int64(0), OIDOID)
	if err != nil {
		t.Fatalf("appendEncodedText(0, OIDOID) err: %v", err)
	}
	if string(gotText) != "0" {
		t.Fatalf("appendEncodedText(0, OIDOID) = %q, want %q", gotText, "0")
	}

	// Binary OID decoding must accept unsigned 32-bit values (including > math.MaxInt32)
	// in both decodeParamBinary and decodeParamValueBinary, and reject non-4-byte payloads.
	const highOID uint32 = 3000000000
	var highOIDBuf [4]byte
	binary.BigEndian.PutUint32(highOIDBuf[:], highOID)

	if got, err := decodeParamBinary(highOIDBuf[:], OIDOID); err != nil || got != int64(highOID) {
		t.Fatalf("decodeParamBinary(3000000000, OIDOID) = (%v, %v), want (%d, nil)", got, err, highOID)
	}
	if _, err := decodeParamBinary([]byte{0, 1}, OIDOID); err == nil {
		t.Fatalf("decodeParamBinary(short, OIDOID): expected error")
	}
	if pv, _, err := decodeParamValueBinary(highOIDBuf[:], OIDOID, nil); err != nil || pv.Val.I64 != int64(highOID) {
		t.Fatalf("decodeParamValueBinary(3000000000, OIDOID) = (%+v, %v), want (%d, nil)", pv.Val, err, highOID)
	}
	if _, _, err := decodeParamValueBinary([]byte{0, 1}, OIDOID, nil); err == nil {
		t.Fatalf("decodeParamValueBinary(short, OIDOID): expected error")
	}
}

func TestPGTempSchemaBinaryOIDBind(t *testing.T) {
	env := startTestServer(t, Config{})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	c.parseStmt(t, "s_other_temp", `SELECT pg_is_other_temp_schema($1)`, []uint32{OIDOID})
	for _, oid := range []uint32{0, 16384, 3000000000, 4294967295} {
		var buf [4]byte
		binary.BigEndian.PutUint32(buf[:], oid)
		r := c.execExtended(t, "s_other_temp", []int16{FormatBinary}, [][]byte{buf[:]}, []int16{FormatBinary}, 0)
		if r.err != nil {
			t.Fatalf("pg_is_other_temp_schema(bin oid=%d) err: %v", oid, r.err)
		}
		if len(r.rows) != 1 || len(r.rows[0]) != 1 || !bytes.Equal(r.rows[0][0], []byte{0}) {
			t.Fatalf("pg_is_other_temp_schema(bin oid=%d) rows=%v, want [[0]]", oid, r.rows)
		}
	}
}

func TestPGTempSchemaTextOIDInputBinaryOutput(t *testing.T) {
	// Text OID decoding must parse unsigned 32-bit values (including > math.MaxInt32)
	// in both decodeParamText and decodeParamValueText, and reject out-of-range / invalid text.
	if got, err := decodeParamText([]byte("3000000000"), OIDOID); err != nil || got != int64(3000000000) {
		t.Fatalf("decodeParamText(3000000000, OIDOID) = (%v, %v), want (3000000000, nil)", got, err)
	}
	if _, err := decodeParamText([]byte("4294967296"), OIDOID); err == nil {
		t.Fatalf("decodeParamText(4294967296, OIDOID): expected range error")
	}
	if _, err := decodeParamText([]byte("-1"), OIDOID); err == nil {
		t.Fatalf("decodeParamText(-1, OIDOID): expected invalid syntax error")
	}
	if pv, _, err := decodeParamValueText([]byte("3000000000"), OIDOID, nil); err != nil || pv.Val.I64 != int64(3000000000) {
		t.Fatalf("decodeParamValueText(3000000000, OIDOID) = (%+v, %v), want (3000000000, nil)", pv.Val, err)
	}
	if _, _, err := decodeParamValueText([]byte("4294967296"), OIDOID, nil); err == nil {
		t.Fatalf("decodeParamValueText(4294967296, OIDOID): expected range error")
	}

	env := startTestServer(t, Config{})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	c.parseStmt(t, "s_oid_echo", `SELECT $1`, []uint32{OIDOID})
	for _, tc := range []struct {
		text string
		want uint32
	}{
		{text: "16384", want: 16384},
		{text: "3000000000", want: 3000000000},
		{text: "4294967295", want: 4294967295},
	} {
		r := c.execExtended(t, "s_oid_echo", []int16{FormatText}, [][]byte{[]byte(tc.text)}, []int16{FormatBinary}, 0)
		if r.err != nil {
			t.Fatalf("SELECT $1 (text oid=%s, binary out) err: %v", tc.text, r.err)
		}
		wantBin := binary.BigEndian.AppendUint32(nil, tc.want)
		if len(r.rows) != 1 || len(r.rows[0]) != 1 || len(r.rows[0][0]) != 4 || !bytes.Equal(r.rows[0][0], wantBin) {
			t.Fatalf("SELECT $1 (text oid=%s, binary out) rows=%x, want %x (len 4)", tc.text, r.rows, wantBin)
		}
	}
}
