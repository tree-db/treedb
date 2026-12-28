package pgwire

import (
	"testing"

	"treedb.dev/collections"
)

func TestPGWireDocumentConstraintsPreparedDescribe(t *testing.T) {
	env := startTestServer(t, Config{DefaultEngine: "document"})
	_, err := env.mgr.CreateCollection(&collections.CollectionMeta{
		Name: "doc_pw",
		Options: collections.CollectionOptions{
			Engine:         collections.EngineDocument,
			DocumentFormat: collections.DocumentFormatJSON,
			DocumentConstraints: &collections.DocumentConstraints{
				Columns: []collections.DocumentColumnConstraint{
					{Name: "id", Type: collections.RowColInt64, DeclaredType: "BIGINT", NotNull: true, PrimaryKey: true},
					{Name: "age", Type: collections.RowColInt64, DeclaredType: "INTEGER", NotNull: true},
					{Name: "name", Type: collections.RowColString, DeclaredType: "TEXT"},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateCollection(doc_pw): %v", err)
	}
	col, err := env.mgr.OpenCollection("doc_pw")
	if err != nil {
		t.Fatalf("OpenCollection(doc_pw): %v", err)
	}
	if _, err := col.Insert([]byte("p1"), []byte(`{"id":1,"age":33,"name":"ada"}`)); err != nil {
		t.Fatalf("col.Insert: %v", err)
	}

	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	c.writeParse("doc_pw_star", "SELECT * FROM doc_pw", nil)
	c.writeDescribe('S', "doc_pw_star")
	c.writeSync()

	expectMsg(t, c, respParseComplete)
	typ, _, err := c.readMsg()
	if err != nil || typ != respParamDescription {
		t.Fatalf("expected ParameterDescription, got %q err=%v", typ, err)
	}
	typ, payload, err := c.readMsg()
	if err != nil || typ != respRowDescription {
		t.Fatalf("expected RowDescription, got %q err=%v", typ, err)
	}
	cols := parseRowDescription(payload)
	want := []colDesc{
		{Name: "id", OID: OIDInt8},
		{Name: "age", OID: OIDInt4},
		{Name: "name", OID: OIDText},
	}
	if len(cols) != len(want) {
		t.Fatalf("Describe('S') cols = %+v, want %+v", cols, want)
	}
	for i := range want {
		if cols[i].Name != want[i].Name || cols[i].OID != want[i].OID {
			t.Fatalf("Describe('S') col[%d] = %+v, want %+v", i, cols[i], want[i])
		}
	}
	expectReady(t, c, 'I')

	// Bind + Execute must return the same 3 columns.
	c.writeBind("", "doc_pw_star", nil, nil, nil)
	c.writeExecute("", 0)
	c.writeSync()

	expectMsg(t, c, respBindComplete)
	typ, rowPayload, err := c.readMsg()
	if err != nil || typ != respDataRow {
		t.Fatalf("expected DataRow, got %q err=%v", typ, err)
	}
	vals := parseDataRow(rowPayload)
	if len(vals) != 3 || string(vals[0]) != "1" || string(vals[1]) != "33" || string(vals[2]) != "ada" {
		t.Fatalf("DataRow vals = %q, want [1 33 ada]", vals)
	}
	expectMsg(t, c, respCommandComplete)
	expectReady(t, c, 'I')
}
