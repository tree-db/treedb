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
}
