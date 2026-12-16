package pgwire

import (
	"reflect"
	"testing"
)

func TestPGWirePopulateRecordBinding(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	client := dialPG(t, "tcp", env.addr, false)
	defer client.close()
	for _, q := range []string{
		`CREATE TABLE shape (amount INTEGER)`,
		`CREATE TABLE src (id INTEGER PRIMARY KEY)`,
		`CREATE TABLE pair (x INTEGER, y INTEGER)`,
		`CREATE TABLE payload (k JSONB)`,
	} {
		if got := client.simpleQuery(q); got.err != nil {
			t.Fatalf("%s: %v", q, got.err)
		}
	}
	for _, tc := range []struct {
		q, state string
		want     [][][]byte
	}{
		{`SELECT q.* FROM jsonb_populate_record(NULL::shape, '{"amount":2}') p CROSS JOIN LATERAL (SELECT AMOUNT FROM jsonb_populate_record(NULL::shape,'{"amount":5}') i WHERE p.amount = 2) q`, "", [][][]byte{{[]byte("5")}}},
		{`SELECT q.* FROM jsonb_populate_record(NULL::shape, '{"amount":2}') p CROSS JOIN LATERAL (SELECT "Amount" FROM jsonb_populate_record(NULL::shape,'{"amount":5}') i("Amount") WHERE p.amount = 2) q`, "", [][][]byte{{[]byte("5")}}},
		{`SELECT r.amount FROM src s CROSS JOIN LATERAL jsonb_populate_record(NULL::shape, CASE WHEN s.id = 1 THEN (SELECT q.missing FROM (SELECT '{}'::jsonb AS x) q) ELSE '{}' END) r`, "42703", nil},
		{`SELECT r.amount FROM src s CROSS JOIN LATERAL jsonb_populate_record(NULL::shape, CASE WHEN s.id = 1 THEN (SELECT q.missing FROM (SELECT '{}'::jsonb AS x) q CROSS JOIN (SELECT '{}'::jsonb AS missing) other) ELSE '{}' END) r`, "42703", nil},
		{`SELECT r.amount FROM src s CROSS JOIN LATERAL jsonb_populate_record(NULL::shape, CASE WHEN s.id = 1 THEN (SELECT q.x FROM (SELECT '{}'::jsonb AS x) q) ELSE '{}' END) r`, "", nil},
		{`SELECT amount FROM jsonb_populate_record(NULL::shape, (SELECT missing_col))`, "42703", nil},
		{`SELECT amount FROM jsonb_populate_record(NULL::shape, (SELECT q.missing FROM (SELECT '{}'::jsonb AS x) q))`, "42703", nil},
		{`SELECT amount FROM jsonb_populate_record(NULL::shape, (SELECT NULL::jsonb))`, "", [][][]byte{{nil}}},
		{`SELECT amount FROM jsonb_populate_record(NULL::shape, (SELECT q.x FROM (SELECT '{"amount":7}'::jsonb AS x) q))`, "", [][][]byte{{[]byte("7")}}},
		{`SELECT a.b, "a.b" FROM jsonb_populate_record(NULL::pair, '{"x":2,"y":5}') AS a("a.b", b)`, "", [][][]byte{{[]byte("5"), []byte("2")}}},
		{`SELECT a.b, "a.b" FROM jsonb_populate_record(NULL::pair, '{"x":2,"y":5}') AS a(b, "a.b")`, "", [][][]byte{{[]byte("2"), []byte("5")}}},
		{`SELECT "A".b, "A"."A.b" FROM jsonb_populate_record(NULL::pair, '{"x":2,"y":5}') AS "A"("A.b", b)`, "", [][][]byte{{[]byte("5"), []byte("2")}}},
		{`SELECT k || k FROM jsonb_populate_record(NULL::payload, '{"k":{"a":1}}') GROUP BY k`, "", [][][]byte{{[]byte("{\"a\":1}")}}},
		{`WITH s(Amount) AS (SELECT * FROM jsonb_populate_record(NULL::shape,'{"amount":7}')) SELECT Amount FROM s UNION ALL SELECT 8`, "", [][][]byte{{[]byte("7")}, {[]byte("8")}}},
		{`WITH s("Amount") AS (SELECT * FROM jsonb_populate_record(NULL::shape,'{"amount":7}')) SELECT "Amount" FROM s UNION ALL SELECT 8`, "", [][][]byte{{[]byte("7")}, {[]byte("8")}}},
		{`SELECT R.amount FROM (SELECT * FROM jsonb_populate_record(NULL::shape,'{"amount":7}') UNION ALL SELECT 8) AS R`, "", [][][]byte{{[]byte("7")}, {[]byte("8")}}},
		{`SELECT "R".amount FROM (SELECT * FROM jsonb_populate_record(NULL::shape,'{"amount":7}') UNION ALL SELECT 8) AS "R"`, "", [][][]byte{{[]byte("7")}, {[]byte("8")}}},
		{`SELECT r.NewCol FROM (SELECT * FROM jsonb_populate_record(NULL::shape,'{"amount":7}') UNION ALL SELECT 8) R(NewCol)`, "", [][][]byte{{[]byte("7")}, {[]byte("8")}}},
		{`SELECT amount FROM jsonb_populate_record(NULL::shape, (SELECT '{}'::jsonb UNION ALL SELECT missing_col WHERE FALSE))`, "42703", nil},
		{`SELECT amount FROM jsonb_populate_record(NULL::shape, (SELECT '{"amount":7}'::jsonb UNION ALL SELECT q.x FROM (SELECT '{}'::jsonb AS x) q WHERE FALSE))`, "", [][][]byte{{[]byte("7")}}},
		{`SELECT k || k FROM (SELECT k FROM jsonb_populate_record(NULL::payload, '{"k":{"a":1}}') GROUP BY k UNION ALL SELECT k FROM jsonb_populate_record(NULL::payload, '{"k":{"b":2}}')) R`, "", [][][]byte{{[]byte("{\"a\":1}")}, {[]byte("{\"b\":2}")}}},
	} {
		got := client.simpleQuery(tc.q)
		if tc.state != "" {
			if got.err == nil || got.err.Code != tc.state || len(got.rows) != 0 {
				t.Errorf("record binding %s: got %q, %v, want %s", tc.q, got.rows, got.err, tc.state)
			}
		} else if got.err != nil || len(got.rows) != len(tc.want) || (len(tc.want) > 0 && !reflect.DeepEqual(got.rows, tc.want)) {
			t.Errorf("record binding %s: got %q, %v, want %q", tc.q, got.rows, got.err, tc.want)
		}
	}
}
