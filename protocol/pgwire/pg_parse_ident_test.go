package pgwire

import "testing"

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
