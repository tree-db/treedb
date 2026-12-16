package pgwire

import (
	"reflect"
	"testing"
)

func TestPGWirePopulateRecordLift(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	client := dialPG(t, "tcp", env.addr, false)
	defer client.close()
	for _, q := range []string{
		`CREATE TABLE named (x INTEGER, b INTEGER, xs INTEGER[], k JSONB)`,
	} {
		if got := client.simpleQuery(q); got.err != nil {
			t.Fatalf("%s: %v", q, got.err)
		}
	}
	for _, tc := range []struct {
		q, state string
		want     [][][]byte
	}{
		{`SELECT COALESCE(a.b, CASE WHEN EXISTS(SELECT 1) THEN 0 ELSE 0 END) FROM jsonb_populate_record(NULL::named, '{"x":11,"b":22}') AS a("a.b", b)`, "", [][][]byte{{[]byte("22")}}},
		{`SELECT COALESCE("a.b", CASE WHEN EXISTS(SELECT 1) THEN 0 ELSE 0 END) FROM jsonb_populate_record(NULL::named, '{"x":11,"b":22}') AS a("a.b", b)`, "", [][][]byte{{[]byte("11")}}},
		{`SELECT COALESCE(a.b, CASE WHEN 1 IN (SELECT 1) THEN 0 ELSE 0 END) FROM jsonb_populate_record(NULL::named, '{"x":11,"b":22}') AS a("a.b", b)`, "", [][][]byte{{[]byte("22")}}},
		{`SELECT CASE WHEN EXISTS(SELECT 1) THEN k || k ELSE NULL END FROM jsonb_populate_record(NULL::named, '{"k":{"a":1}}') AS a("a.b", b)`, "", [][][]byte{{[]byte("{\"a\":1}")}}},
		{`SELECT a.b, "a.b", e FROM jsonb_populate_record(NULL::named, '{"x":11,"b":22,"xs":[8,9]}') AS a("a.b", b) CROSS JOIN UNNEST(a.xs) AS e`, "", [][][]byte{{[]byte("22"), []byte("11"), []byte("8")}, {[]byte("22"), []byte("11"), []byte("9")}}},
		{`SELECT a.b, "a.b" FROM jsonb_populate_record(NULL::named, '{"x":11,"b":22}') AS a("a.b", b)`, "", [][][]byte{{[]byte("22"), []byte("11")}}},
	} {
		got := client.simpleQuery(tc.q)
		if tc.state != "" {
			if got.err == nil || got.err.Code != tc.state || len(got.rows) != 0 {
				t.Errorf("record lift %s: got %q, %v, want %s", tc.q, got.rows, got.err, tc.state)
			}
		} else if got.err != nil || len(got.rows) != len(tc.want) || (len(tc.want) > 0 && !reflect.DeepEqual(got.rows, tc.want)) {
			t.Errorf("record lift %s: got %q, %v, want %q", tc.q, got.rows, got.err, tc.want)
		}
	}
}
