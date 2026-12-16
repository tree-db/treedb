package pgwire

import (
	"encoding/binary"
	"reflect"
	"strings"
	"testing"

	tdbsql "treedb.dev/sql"
)

func TestPGWirePopulateRecord(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	client := dialPG(t, "tcp", env.addr, false)
	defer client.close()
	for _, q := range []string{
		`CREATE TABLE to_fill (id BIGINT PRIMARY KEY, n INT, value TEXT)`,
		`CREATE TABLE populate_sources (id BIGINT PRIMARY KEY, doc JSONB)`,
		`INSERT INTO populate_sources VALUES (1, '[{"n":4},{"n":3}]'), (2, NULL)`,
	} {
		if res := client.simpleQuery(q); res.err != nil {
			t.Fatalf("%s: %v", q, res.err)
		}
	}

	res := client.simpleQuery(`SELECT s.id, r.n FROM populate_sources s LEFT JOIN LATERAL jsonb_populate_recordset(NULL::to_fill, s.doc) r ON TRUE ORDER BY s.id,r.n`)
	if res.err != nil {
		t.Fatal(res.err)
	}
	wantRows := [][][]byte{{[]byte("1"), []byte("3")}, {[]byte("1"), []byte("4")}, {[]byte("2"), nil}}
	if !reflect.DeepEqual(res.rows, wantRows) || len(res.cols) != 2 || res.cols[1].OID != OIDInt4 {
		t.Fatalf("unexpected result columns %+v, rows %q", res.cols, res.rows)
	}

	client.writeParse("populate", `SELECT r.* FROM jsonb_populate_recordset(NULL::to_fill, $1) WITH ORDINALITY AS r(k, n, value, ord)`, nil)
	client.writeDescribe('S', "populate")
	param := append([]byte{1}, `[{"n":7,"value":"first"},{"n":8}]`...)
	client.writeBind("records", "populate", []int16{FormatBinary}, [][]byte{param}, []int16{FormatBinary})
	client.writeDescribe('P', "records")
	client.writeExecute("records", 0)
	client.writeSync()
	ext := client.readUntilReady(t)
	if ext.err != nil || !ext.parsed || !ext.bound {
		t.Fatalf("populate bind failed: %+v", ext)
	}
	if !reflect.DeepEqual(ext.paramOIDs, []uint32{OIDJSONB}) {
		t.Fatalf("param OIDs = %v, want jsonb", ext.paramOIDs)
	}
	names := []string{"k", "n", "value", "ord"}
	oids := []uint32{OIDInt8, OIDInt4, OIDText, OIDInt8}
	if len(ext.cols) != len(oids) {
		t.Fatalf("column count = %d, want %d", len(ext.cols), len(oids))
	}
	for i, col := range ext.cols {
		if col.Name != names[i] || col.OID != oids[i] {
			t.Fatalf("column %d = %+v, want name %s and OID %d", i, col, names[i], oids[i])
		}
	}
	wantRows = [][][]byte{
		{nil, binary.BigEndian.AppendUint32(nil, 7), []byte("first"), binary.BigEndian.AppendUint64(nil, 1)},
		{nil, binary.BigEndian.AppendUint32(nil, 8), nil, binary.BigEndian.AppendUint64(nil, 2)},
	}
	if !reflect.DeepEqual(ext.rows, wantRows) {
		t.Fatalf("binary rows = %v, want %v", ext.rows, wantRows)
	}
	for _, tc := range []struct{ q, state string }{
		{`SELECT * FROM jsonb_populate_record(NULL::to_fill, 'null')`, "22023"},
		{`SELECT * FROM json_populate_recordset(NULL::to_fill, '[{},false]')`, "22023"},
		{`SELECT * FROM jsonb_populate_record(NULL::to_fill, '{"n":"bad"}')`, "22P02"},
		{`SELECT * FROM jsonb_populate_record(NULL::missing_type, '{}')`, "42704"},
	} {
		res := client.simpleQuery(tc.q)
		if res.err == nil || res.err.Code != tc.state || len(res.rows) != 0 {
			t.Fatalf("%s: error = %v, want SQLSTATE %s before rows", tc.q, res.err, tc.state)
		}
	}
}

func TestPGWirePopulateRecordDeclaredFields(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	client := dialPG(t, "tcp", env.addr, false)
	defer client.close()
	for _, stmt := range []string{
		`CREATE SCHEMA row_type_test`,
		`CREATE TABLE row_type_test.UpperShape (Amount INTEGER, "Exact" VARCHAR(2), d DATE)`,
		`SET search_path TO row_type_test`,
	} {
		if res := client.simpleQuery(stmt); res.err != nil {
			t.Fatalf("%s: %v", stmt, res.err)
		}
	}

	client.writeParse("fields", `SELECT * FROM jsonb_populate_record(NULL::UpperShape, $1)`, nil)
	client.writeDescribe('S', "fields")
	doc := `{"amount":42,"Amount":9,"Exact":"ok","exact":"x","d":"2026-12-15"}`
	client.writeBind("result", "fields", []int16{FormatText}, [][]byte{[]byte(doc)}, []int16{FormatText})
	client.writeExecute("result", 0)
	client.writeSync()
	got := client.readUntilReady(t)
	if got.err != nil || len(got.cols) != 3 {
		t.Fatalf("result columns %+v, error %v", got.cols, got.err)
	}
	names := []string{"amount", "Exact", "d"}
	oids := []uint32{OIDInt4, OIDVarchar, OIDText}
	for i, col := range got.cols {
		if col.Name != names[i] || col.OID != oids[i] {
			t.Fatalf("column %d = %+v, want %s (OID %d)", i, col, names[i], oids[i])
		}
	}
	if want := [][][]byte{{[]byte("42"), []byte("ok"), []byte("2026-12-15")}}; !reflect.DeepEqual(got.rows, want) {
		t.Fatalf("rows = %q, want %q", got.rows, want)
	}
}

func TestPGWirePopulateRecordBudget(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row", SQLOptions: []tdbsql.Option{tdbsql.WithMaxMemoryBytes(512)}})
	client := dialPG(t, "tcp", env.addr, false)
	defer client.close()
	if res := client.simpleQuery(`CREATE TABLE budget_shape (n INTEGER, value TEXT)`); res.err != nil {
		t.Fatal(res.err)
	}
	doc := "[" + strings.Repeat(`{"n":7},`, 100) + "{}]"
	res := client.simpleQuery(`SELECT * FROM jsonb_populate_recordset(NULL::budget_shape, '` + doc + `')`)
	if res.err == nil || !strings.Contains(res.err.Message, "memory limit exceeded") || len(res.rows) != 0 {
		t.Fatalf("recordset should fail before sending rows: %+v", res)
	}
}

func TestPGWirePopulateRecordSearchPath(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	client := dialPG(t, "tcp", env.addr, false)
	defer client.close()
	for _, stmt := range []string{
		`CREATE SCHEMA tenant`,
		`CREATE TABLE scoped_shape (public_field TEXT)`,
		`CREATE TABLE public_only_shape (n INTEGER)`,
		`CREATE TABLE tenant.scoped_shape (label TEXT)`,
		`CREATE TABLE tenant.sources (id BIGINT PRIMARY KEY, doc JSONB)`,
		`INSERT INTO tenant.sources VALUES (1, '[{"tenant_field":9}]')`,
		`BEGIN`,
		`ALTER TABLE tenant.scoped_shape ADD COLUMN tenant_field INTEGER`,
		`COMMIT`,
		`BEGIN`,
		`SET LOCAL search_path TO tenant`,
	} {
		if res := client.simpleQuery(stmt); res.err != nil {
			t.Fatalf("%s: %v", stmt, res.err)
		}
	}
	q := `SELECT r.tenant_field FROM sources s CROSS JOIN LATERAL jsonb_populate_recordset(NULL::scoped_shape, s.doc) AS r`
	client.writeParse("scoped", q, nil)
	client.writeDescribe('S', "scoped")
	client.writeBind("records", "scoped", nil, nil, []int16{FormatBinary})
	client.writeDescribe('P', "records")
	client.writeExecute("records", 0)
	client.writeSync()
	res := client.readUntilReady(t)
	want := [][][]byte{{binary.BigEndian.AppendUint32(nil, 9)}}
	if res.err != nil || len(res.cols) != 1 || res.cols[0].Name != "tenant_field" || res.cols[0].OID != OIDInt4 || !reflect.DeepEqual(res.rows, want) {
		t.Fatalf("scoped description and execution disagree: error %v, columns %+v, rows %v", res.err, res.cols, res.rows)
	}
	simple := client.simpleQuery(`SELECT * FROM json_populate_record(NULL::public.scoped_shape, '{"public_field":"explicit"}')`)
	if simple.err != nil || len(simple.cols) != 1 || simple.cols[0].Name != "public_field" || simple.cols[0].OID != OIDText || !reflect.DeepEqual(simple.rows, [][][]byte{{[]byte("explicit")}}) {
		t.Fatalf("explicit public type failed: %+v", simple)
	}
	if res := client.simpleQuery(`SELECT * FROM json_populate_record(NULL::public_only_shape, '{}')`); res.err == nil || res.err.Code != "42704" {
		t.Fatalf("excluded public type should be absent: %+v", res)
	}
	if res := client.simpleQuery(`ROLLBACK`); res.err != nil {
		t.Fatal(res.err)
	}
	simple = client.simpleQuery(`SELECT * FROM json_populate_record(NULL::scoped_shape, '{"public_field":"restored"}')`)
	if simple.err != nil || len(simple.cols) != 1 || simple.cols[0].Name != "public_field" || !reflect.DeepEqual(simple.rows, [][][]byte{{[]byte("restored")}}) {
		t.Fatalf("restored search path failed: %+v", simple)
	}
}

func TestPGWirePopulateRecordSearchPathArgumentSubqueries(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	client := dialPG(t, "tcp", env.addr, false)
	defer client.close()
	for _, stmt := range []string{
		`CREATE SCHEMA tenant`,
		`CREATE SCHEMA fixtures`,
		`CREATE TABLE tenant.shape (n INTEGER)`,
		`CREATE TABLE fixtures.sources (id BIGINT PRIMARY KEY, doc JSONB, n INTEGER)`,
		`CREATE TABLE tenant.sources (id BIGINT PRIMARY KEY, doc JSONB, n INTEGER)`,
		`INSERT INTO fixtures.sources VALUES (1, '{"n":11}', 111)`,
		`INSERT INTO tenant.sources VALUES (1, '{"n":22}', 222)`,
		`SET search_path TO tenant`,
	} {
		if res := client.simpleQuery(stmt); res.err != nil {
			t.Fatalf("%s: %v", stmt, res.err)
		}
	}
	const doc = `SELECT n FROM jsonb_populate_record(NULL::shape, (SELECT doc FROM sources WHERE id=1))`
	const base = `SELECT n FROM jsonb_populate_record(ROW((SELECT n FROM sources WHERE id=1))::shape, '{}')`
	for _, tc := range []struct{ sql, want string }{
		{doc, "22"},
		{base, "222"},
		{`WITH populated AS (` + doc + `) SELECT n FROM populated`, "22"},
		{`WITH populated AS (` + base + `) SELECT n FROM populated`, "222"},
		{`WITH sources AS (SELECT * FROM tenant.sources) ` + doc, "22"},
		{`WITH sources AS (SELECT * FROM tenant.sources) ` + base, "222"},
		{`WITH sources AS (SELECT * FROM fixtures.sources) ` + doc, "11"},
		{`WITH sources AS (SELECT * FROM fixtures.sources) ` + base, "111"},
		{`SELECT n FROM jsonb_populate_record(NULL::shape, (SELECT doc FROM fixtures.sources WHERE id=1))`, "11"},
	} {
		res := client.simpleQuery(tc.sql)
		if res.err != nil || !reflect.DeepEqual(res.rows, [][][]byte{{[]byte(tc.want)}}) {
			t.Errorf("%s: got error %v, rows %q; want %s", tc.sql, res.err, res.rows, tc.want)
		}
	}
}

func TestPGWirePopulateRecordPreparedNames(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	client := dialPG(t, "tcp", env.addr, false)
	defer client.close()
	if res := client.simpleQuery(`CREATE TABLE rename_shape (old_name INTEGER)`); res.err != nil {
		t.Fatal(res.err)
	}
	client.writeParse("populate", `SELECT r.* FROM jsonb_populate_record(NULL::rename_shape, '{"old_name":1,"new_name":2}') r`, nil)
	client.writeDescribe('S', "populate")
	client.writeSync()
	before := client.readUntilReady(t)
	if before.err != nil || len(before.cols) != 1 || before.cols[0].Name != "old_name" || before.cols[0].OID != OIDInt4 {
		t.Fatalf("unexpected prepared description: %+v", before)
	}

	for _, q := range []string{
		`DROP TABLE rename_shape`,
		`CREATE TABLE rename_shape (new_name INTEGER)`,
	} {
		if res := client.simpleQuery(q); res.err != nil {
			t.Fatalf("%s: %v", q, res.err)
		}
	}
	client.writeBind("replaced", "populate", nil, nil, nil)
	client.writeDescribe('P', "replaced")
	client.writeExecute("replaced", 0)
	client.writeSync()
	after := client.readUntilReady(t)
	if after.err == nil || after.err.Code != SQLStateFeatureNotSupported || len(after.rows) != 0 {
		t.Fatalf("cached layout change should fail before sending rows: %+v", after)
	}
}

func TestPGWirePopulateRecordPreparedViewNames(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "row"})
	client := dialPG(t, "tcp", env.addr, false)
	defer client.close()
	for _, q := range []string{
		`CREATE TABLE view_shape (old_name INTEGER)`,
		`CREATE VIEW populate_view AS SELECT r.* FROM jsonb_populate_record(NULL::view_shape, '{"old_name":1,"new_name":2}') r`,
		`CREATE VIEW nested_populate_view AS SELECT v.* FROM populate_view v`,
	} {
		if res := client.simpleQuery(q); res.err != nil {
			t.Fatalf("%s: %v", q, res.err)
		}
	}

	for _, tc := range []struct{ name, query, column string }{
		{"direct", `SELECT * FROM populate_view`, "old_name"},
		{"nested", `SELECT * FROM nested_populate_view`, "old_name"},
		{"cte", `WITH r AS (SELECT * FROM populate_view) SELECT * FROM r`, "old_name"},
		{"alias", `WITH r(stable) AS (SELECT * FROM populate_view) SELECT * FROM r`, "stable"},
	} {
		client.writeParse(tc.name, tc.query, nil)
		client.writeDescribe('S', tc.name)
		client.writeSync()
		desc := client.readUntilReady(t)
		if desc.err != nil || len(desc.cols) != 1 || desc.cols[0].Name != tc.column || desc.cols[0].OID != OIDInt4 {
			t.Errorf("%s description: %+v", tc.name, desc)
		}
		client.writeBind(tc.name+"_initial", tc.name, nil, nil, nil)
		client.writeExecute(tc.name+"_initial", 1)
		client.writeSync()
		before := client.readUntilReady(t)
		if before.err != nil || !reflect.DeepEqual(before.rows, [][][]byte{{[]byte("1")}}) {
			t.Errorf("%s before replacement: %+v", tc.name, before)
		}
	}

	for _, q := range []string{
		`DROP TABLE view_shape`,
		`CREATE TABLE view_shape (new_name INTEGER)`,
	} {
		if res := client.simpleQuery(q); res.err != nil {
			t.Fatalf("%s: %v", q, res.err)
		}
	}
	for _, name := range []string{"direct", "nested", "cte"} {
		client.writeBind(name+"_replaced", name, nil, nil, nil)
		client.writeExecute(name+"_replaced", 1)
		client.writeSync()
		after := client.readUntilReady(t)
		if after.err == nil || after.err.Code != SQLStateFeatureNotSupported || len(after.rows) != 0 {
			t.Errorf("%s cached name change should fail before sending rows: %+v", name, after)
		}
	}
	client.writeBind("stable_replaced", "alias", nil, nil, nil)
	client.writeExecute("stable_replaced", 1)
	client.writeSync()
	stable := client.readUntilReady(t)
	if stable.err != nil || !reflect.DeepEqual(stable.rows, [][][]byte{{[]byte("2")}}) {
		t.Errorf("renamed source with stable output alias: %+v", stable)
	}

	client.writeParse("fresh", `SELECT * FROM nested_populate_view`, nil)
	client.writeDescribe('S', "fresh")
	client.writeBind("fresh", "fresh", nil, nil, nil)
	client.writeExecute("fresh", 1)
	client.writeSync()
	fresh := client.readUntilReady(t)
	if fresh.err != nil || len(fresh.cols) != 1 || fresh.cols[0].Name != "new_name" || fresh.cols[0].OID != OIDInt4 ||
		!reflect.DeepEqual(fresh.rows, [][][]byte{{[]byte("2")}}) {
		t.Fatalf("fresh statement did not see the replacement: %+v", fresh)
	}
}

func TestPGWirePopulateRecordReviewDescribe(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	client := dialPG(t, "tcp", env.addr, false)
	defer client.close()
	for _, ddl := range []string{
		`CREATE SCHEMA tenant`,
		`CREATE TABLE shape (fallback TEXT)`,
		`CREATE TABLE base_shape (n INTEGER)`,
		`BEGIN`,
		`SET LOCAL search_path TO tenant, public`,
		`CREATE TABLE tenant.shape (Amount INTEGER, "AMOUNT" TEXT, dates DATE[])`,
		`ALTER TABLE public.base_shape ADD COLUMN more VARCHAR(2) ARRAY`,
	} {
		if res := client.simpleQuery(ddl); res.err != nil {
			t.Fatalf("%s: %v", ddl, res.err)
		}
	}
	for i, tc := range []struct {
		sql  string
		cols []string
		oids []uint32
		row  [][]byte
	}{
		{
			`SELECT Amount, "AMOUNT" FROM (SELECT * FROM jsonb_populate_record(NULL::shape, '{"amount":7,"AMOUNT":"exact"}')) s`,
			[]string{"amount", "AMOUNT"}, []uint32{OIDInt4, OIDText}, [][]byte{[]byte("7"), []byte("exact")},
		},
		{
			`WITH s AS (SELECT Amount, "AMOUNT" FROM jsonb_populate_record(NULL::shape, '{"amount":7,"AMOUNT":"exact"}')) SELECT s.Amount, s."AMOUNT" FROM s`,
			[]string{"amount", "AMOUNT"}, []uint32{OIDInt4, OIDText}, [][]byte{[]byte("7"), []byte("exact")},
		},
		{
			`SELECT s.Amount, s."AMOUNT" FROM (SELECT 1 AS id) t CROSS JOIN (SELECT * FROM jsonb_populate_record(NULL::shape, '{"amount":7,"AMOUNT":"exact"}')) s`,
			[]string{"amount", "AMOUNT"}, []uint32{OIDInt4, OIDText}, [][]byte{[]byte("7"), []byte("exact")},
		},
		{
			`SELECT s.Amount, s."AMOUNT" FROM (SELECT * FROM (SELECT Amount, "AMOUNT" FROM jsonb_populate_record(NULL::shape, '{"amount":7,"AMOUNT":"exact"}')) a) s`,
			[]string{"amount", "AMOUNT"}, []uint32{OIDInt4, OIDText}, [][]byte{[]byte("7"), []byte("exact")},
		},
		{
			`SELECT R.Amount, R."AMOUNT", R.dates FROM jsonb_populate_record(NULL::shape, '{"amount":7,"AMOUNT":"exact","dates":["2026-12-15"]}') AS R`,
			[]string{"amount", "AMOUNT", "dates"}, []uint32{OIDInt4, OIDText, OIDDateArray}, [][]byte{[]byte("7"), []byte("exact"), []byte("{2026-12-15}")},
		},
		{
			`SELECT "R".* FROM jsonb_populate_record(NULL::shape, '{"amount":7,"AMOUNT":"exact","dates":["2026-12-15"]}') AS "R"`,
			[]string{"amount", "AMOUNT", "dates"}, []uint32{OIDInt4, OIDText, OIDDateArray}, [][]byte{[]byte("7"), []byte("exact"), []byte("{2026-12-15}")},
		},
		{
			`SELECT * FROM jsonb_populate_record(NULL::public.base_shape, '{"n":3,"more":["ok"]}')`,
			[]string{"n", "more"}, []uint32{OIDInt4, OIDVarcharArray}, [][]byte{[]byte("3"), []byte("{ok}")},
		},
	} {
		stmt := "populate_review_" + string(rune('a'+i))
		client.writeParse(stmt, tc.sql, nil)
		client.writeDescribe('S', stmt)
		client.writeSync()
		got := client.readUntilReady(t)
		if got.err != nil || len(got.cols) != len(tc.cols) {
			t.Errorf("Describe %s: got columns %+v, error %v", tc.sql, got.cols, got.err)
			continue
		}
		for j, col := range got.cols {
			if col.Name != tc.cols[j] || col.OID != tc.oids[j] {
				t.Errorf("Describe column %d: got %+v, want %s (%d)", j, col, tc.cols[j], tc.oids[j])
			}
		}
		client.writeBind(stmt, stmt, nil, nil, []int16{FormatText})
		client.writeExecute(stmt, 0)
		client.writeSync()
		got = client.readUntilReady(t)
		if got.err != nil || !reflect.DeepEqual(got.rows, [][][]byte{tc.row}) {
			t.Errorf("Execute %s: got rows %q, error %v, want %q", tc.sql, got.rows, got.err, tc.row)
		}
	}
}

func TestPGWirePopulateRecordReviewBinding(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	client := dialPG(t, "tcp", env.addr, false)
	defer client.close()
	for _, ddl := range []string{
		`CREATE TABLE orders (id INTEGER)`,
		`INSERT INTO orders VALUES (1),(2)`,
		`CREATE TABLE pair (Amount INTEGER, "AMOUNT" INTEGER)`,
		`CREATE TABLE shape (n INTEGER)`,
		`CREATE VIEW bound_shape AS SELECT * FROM jsonb_populate_record(NULL::shape, '{"n":42}')`,
		`CREATE SCHEMA tenant`,
		`CREATE TABLE tenant.shape (bad TEXT)`,
		`SET search_path TO tenant, public`,
	} {
		if res := client.simpleQuery(ddl); res.err != nil {
			t.Fatalf("%s: %v", ddl, res.err)
		}
	}
	for _, tc := range []struct{ on, want string }{
		{`o.id=r."AMOUNT"`, "2"},
		{`r."AMOUNT"=o.id`, "2"},
		{`o.id=r.AMOUNT`, "1"},
		{`o.id=r."AMOUNT" AND o.id>0`, "2"},
	} {
		res := client.simpleQuery(`SELECT o.id FROM orders o JOIN json_populate_record(NULL::pair, '{"amount":1,"AMOUNT":2}') r ON ` + tc.on)
		if res.err != nil || !reflect.DeepEqual(res.rows, [][][]byte{{[]byte(tc.want)}}) {
			t.Errorf("join key %s: got %q, %v, want %s", tc.on, res.rows, res.err, tc.want)
		}
	}
	client.writeParse("bound", "SELECT * FROM bound_shape", nil)
	client.writeDescribe('S', "bound")
	client.writeSync()
	got := client.readUntilReady(t)
	if got.err != nil || len(got.cols) != 1 || got.cols[0].Name != "n" || got.cols[0].OID != OIDInt4 {
		t.Errorf("bound view Describe: got %+v, %v, want n INTEGER", got.cols, got.err)
	}
	client.writeBind("bound", "bound", nil, nil, []int16{FormatText})
	client.writeExecute("bound", 0)
	client.writeSync()
	got = client.readUntilReady(t)
	if got.err != nil || !reflect.DeepEqual(got.rows, [][][]byte{{[]byte("42")}}) {
		t.Errorf("bound view Execute: got %q, %v, want 42", got.rows, got.err)
	}
}

func TestPGWirePopulateRecordSetOperations(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	client := dialPG(t, "tcp", env.addr, false)
	defer client.close()
	if res := client.simpleQuery(`CREATE TABLE shape (amount INTEGER)`); res.err != nil {
		t.Fatal(res.err)
	}
	const first = `SELECT * FROM jsonb_populate_record(NULL::shape, '{"amount":7}')`
	const second = `SELECT * FROM jsonb_populate_record(NULL::shape, '{"amount":8}')`
	for i, q := range []string{
		`SELECT Amount FROM (` + first + ` UNION ALL ` + second + `) s ORDER BY 1`,
		`SELECT s.Amount FROM (` + first + ` UNION ` + second + ` UNION ` + second + `) s ORDER BY 1`,
		`WITH s AS (` + first + ` UNION ALL SELECT 8 AS other) SELECT Amount FROM s ORDER BY 1`,
		`WITH s(amount) AS (` + first + `) SELECT Amount FROM s UNION ALL SELECT 8`,
		`WITH RECURSIVE s AS (` + first + ` UNION ALL SELECT Amount + 1 FROM s WHERE Amount < 8) SELECT Amount FROM s ORDER BY 1`,
	} {
		stmt := "populate_set_" + string(rune('a'+i))
		client.writeParse(stmt, q, nil)
		client.writeDescribe('S', stmt)
		client.writeSync()
		desc := client.readUntilReady(t)
		if desc.err != nil || len(desc.cols) != 1 || desc.cols[0].Name != "amount" || desc.cols[0].OID != OIDInt4 {
			t.Errorf("set operation Describe %s: got %+v, %v", q, desc.cols, desc.err)
		}
		client.writeBind(stmt, stmt, nil, nil, []int16{FormatText})
		client.writeExecute(stmt, 0)
		client.writeSync()
		got := client.readUntilReady(t)
		if got.err != nil || !reflect.DeepEqual(got.rows, [][][]byte{{[]byte("7")}, {[]byte("8")}}) {
			t.Errorf("set operation Execute %s: got %q, %v", q, got.rows, got.err)
		}
	}
}

func TestPGWirePopulateRecordGroupedAndBound(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	client := dialPG(t, "tcp", env.addr, false)
	defer client.close()
	for _, stmt := range []string{
		`CREATE TABLE shape (amount INTEGER, "AMOUNT" INTEGER)`,
		`CREATE SCHEMA tenant`,
		`CREATE TABLE tenant.bound (amount INTEGER)`,
		`SET search_path TO tenant, public`,
		`CREATE VIEW public.bound_union AS SELECT * FROM jsonb_populate_record(NULL::bound, '{"amount":7}') UNION ALL SELECT * FROM json_populate_record(NULL::bound, '{"amount":8}') UNION ALL SELECT * FROM jsonb_populate_record(NULL::bound, '{"amount":9}')`,
		`CREATE VIEW tenant.bound_rhs AS SELECT 5 AS amount UNION ALL SELECT * FROM json_populate_record(NULL::bound, '{"amount":6}')`,
		`CREATE VIEW tenant.bound_rec AS WITH RECURSIVE vals AS (SELECT 3 AS amount UNION ALL SELECT * FROM jsonb_populate_record(NULL::bound, '{"amount":4}')) SELECT * FROM vals`,
		`SET search_path TO public`,
	} {
		if res := client.simpleQuery(stmt); res.err != nil {
			t.Fatalf("%s: %v", stmt, res.err)
		}
	}
	const source = `jsonb_populate_record(NULL::shape, '{"amount":7,"AMOUNT":9}')`
	for _, tc := range []struct {
		q    string
		want [][][]byte
	}{
		{`SELECT amount FROM ` + source + ` GROUP BY Amount`, [][][]byte{{[]byte("7")}}},
		{`SELECT Amount FROM (SELECT amount FROM ` + source + ` GROUP BY amount) s`, [][][]byte{{[]byte("7")}}},
		{`SELECT s.Amount FROM (SELECT Amount FROM ` + source + ` r GROUP BY r.amount) s`, [][][]byte{{[]byte("7")}}},
		{`WITH s AS (SELECT Amount FROM ` + source + ` GROUP BY 1) SELECT Amount FROM s`, [][][]byte{{[]byte("7")}}},
		{`SELECT AMOUNT, "AMOUNT" FROM ` + source + ` GROUP BY AMOUNT, "AMOUNT"`, [][][]byte{{[]byte("7"), []byte("9")}}},
		{`SELECT "AMOUNT", AMOUNT FROM ` + source + ` GROUP BY "AMOUNT", AMOUNT`, [][][]byte{{[]byte("9"), []byte("7")}}},
		{`SELECT Amount + 1 FROM ` + source + ` GROUP BY amount + 1`, [][][]byte{{[]byte("8")}}},
		{`SELECT amount FROM ` + source + ` GROUP BY Amount HAVING aMount=7`, [][][]byte{{[]byte("7")}}},
		{`SELECT * FROM tenant.bound_rhs ORDER BY 1`, [][][]byte{{[]byte("5")}, {[]byte("6")}}},
		{`SELECT * FROM tenant.bound_rec ORDER BY 1`, [][][]byte{{[]byte("3")}, {[]byte("4")}}},
		{`SELECT * FROM public.bound_union ORDER BY 1`, [][][]byte{{[]byte("7")}, {[]byte("8")}, {[]byte("9")}}},
	} {
		got := client.simpleQuery(tc.q)
		if got.err != nil || !reflect.DeepEqual(got.rows, tc.want) {
			t.Errorf("grouping or binding %s: got %q, %v; want %q", tc.q, got.rows, got.err, tc.want)
		}
	}
}

func TestPGWirePopulateRecordArrayWidths(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	client := dialPG(t, "tcp", env.addr, false)
	defer client.close()
	for _, q := range []string{
		`CREATE TABLE widths (n INTEGER, big BIGINT, small SMALLINT, flag BOOLEAN, words TEXT, a INTEGER[])`,
		`CREATE TABLE input_docs (id INTEGER PRIMARY KEY, doc JSONB)`,
		`INSERT INTO input_docs VALUES (1, '[{"n":2147483647}]')`,
	} {
		if res := client.simpleQuery(q); res.err != nil {
			t.Fatalf("%s: %v", q, res.err)
		}
	}
	for _, tc := range []struct{ q, state, want string }{
		{`SELECT array_to_string(ARRAY[n + 1], ',') FROM jsonb_populate_record(NULL::widths, '{"n":2147483647,"big":2147483647,"small":3,"flag":true,"words":"ok","a":[1,2]}')`, "22003", ""},
		{`SELECT array_to_string(ARRAY[N + 1], ',') FROM json_populate_recordset(NULL::widths, '[{"n":2147483647}]')`, "22003", ""},
		{`SELECT array_to_string(ARRAY[k + 1], ',') FROM jsonb_populate_record(NULL::widths, '{"n":2147483647,"big":2147483647,"small":3,"flag":true,"words":"ok","a":[1,2]}') AS x(k)`, "22003", ""},
		{`SELECT array_to_string(ARRAY[s.n + 1], ',') FROM (SELECT n FROM jsonb_populate_record(NULL::widths, '{"n":2147483647,"big":2147483647,"small":3,"flag":true,"words":"ok","a":[1,2]}')) s`, "22003", ""},
		{`WITH s(k) AS (SELECT n FROM jsonb_populate_record(NULL::widths, '{"n":2147483647,"big":2147483647,"small":3,"flag":true,"words":"ok","a":[1,2]}')) SELECT array_to_string(ARRAY[k + 1], ',') FROM s`, "22003", ""},
		{`SELECT array_to_string(ARRAY[n + 1], ',') FROM (SELECT n FROM jsonb_populate_record(NULL::widths, '{"n":2147483647,"big":2147483647,"small":3,"flag":true,"words":"ok","a":[1,2]}') GROUP BY n) g`, "22003", ""},
		{`SELECT array_to_string(ARRAY[n + 1], ',') FROM (SELECT n FROM jsonb_populate_record(NULL::widths, '{"n":2147483647,"big":2147483647,"small":3,"flag":true,"words":"ok","a":[1,2]}') UNION ALL SELECT n FROM json_populate_recordset(NULL::widths, '[{"n":2147483647}]')) s`, "22003", ""},
		{`WITH RECURSIVE s AS (SELECT n FROM jsonb_populate_record(NULL::widths, '{"n":2147483647,"big":2147483647,"small":3,"flag":true,"words":"ok","a":[1,2]}') UNION ALL SELECT n FROM s WHERE n < 0) SELECT array_to_string(ARRAY[n + 1], ',') FROM s`, "22003", ""},
		{`SELECT array_to_string(ARRAY[r.n + 1], ',') FROM input_docs i CROSS JOIN LATERAL jsonb_populate_recordset(NULL::widths, i.doc) r`, "22003", ""},
		{`SELECT array_to_string(ARRAY[r.n + 1], ',') FROM input_docs i JOIN jsonb_populate_record(NULL::widths, '{"n":2147483647,"big":2147483647,"small":3,"flag":true,"words":"ok","a":[1,2]}') r ON TRUE`, "22003", ""},
		{`SELECT array_to_string(ARRAY[big + 1], ',') FROM jsonb_populate_record(NULL::widths, '{"n":2147483647,"big":2147483647,"small":3,"flag":true,"words":"ok","a":[1,2]}')`, "", "2147483648"},
		{`SELECT array_to_string(ARRAY[n - 1], ',') FROM jsonb_populate_record(NULL::widths, '{"n":2147483647,"big":2147483647,"small":3,"flag":true,"words":"ok","a":[1,2]}')`, "", "2147483646"},
		{`SELECT array_to_string(a, ',') FROM jsonb_populate_record(NULL::widths, '{"n":2147483647,"big":2147483647,"small":3,"flag":true,"words":"ok","a":[1,2]}')`, "", "1,2"},
		{`SELECT array_to_string(ARRAY[words], ',') FROM jsonb_populate_record(NULL::widths, '{"n":2147483647,"big":2147483647,"small":3,"flag":true,"words":"ok","a":[1,2]}')`, "", "ok"},
		{`SELECT array_to_string(ARRAY[flag], ',') FROM jsonb_populate_record(NULL::widths, '{"n":2147483647,"big":2147483647,"small":3,"flag":true,"words":"ok","a":[1,2]}')`, "", "t"},
		{`SELECT array_to_string(ARRAY[small]::bool[], ',') FROM jsonb_populate_record(NULL::widths, '{"n":2147483647,"big":2147483647,"small":3,"flag":true,"words":"ok","a":[1,2]}')`, "42846", ""},
		{`SELECT array_to_string(ARRAY[big]::bool[], ',') FROM jsonb_populate_record(NULL::widths, '{"n":2147483647,"big":2147483647,"small":3,"flag":true,"words":"ok","a":[1,2]}')`, "42846", ""},
		{`SELECT array_to_string(ARRAY[n]::bool[], ',') FROM jsonb_populate_record(NULL::widths, '{"n":2147483647,"big":2147483647,"small":3,"flag":true,"words":"ok","a":[1,2]}')`, "", "t"},
		{`SELECT array_to_string(ARRAY[ordinality]::bool[], ',') FROM json_populate_recordset(NULL::widths, '[{"n":2147483647}]') WITH ORDINALITY`, "42846", ""},
	} {
		got := client.simpleQuery(tc.q)
		if tc.state != "" {
			if got.err == nil || got.err.Code != tc.state || len(got.rows) != 0 {
				t.Errorf("record width %s: got %q, %v, want %s", tc.q, got.rows, got.err, tc.state)
			}
		} else if got.err != nil || !reflect.DeepEqual(got.rows, [][][]byte{{[]byte(tc.want)}}) {
			t.Errorf("record width %s: got %q, %v, want %q", tc.q, got.rows, got.err, tc.want)
		}
	}
}
