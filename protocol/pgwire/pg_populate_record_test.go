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
