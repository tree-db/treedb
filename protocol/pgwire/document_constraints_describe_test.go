package pgwire

import (
	"encoding/binary"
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
					{Name: "score", Type: collections.RowColFloat64, DeclaredType: "REAL"},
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
	if _, err := col.Insert([]byte("p1"), []byte(`{"id":1,"age":33,"name":"ada","score":1.5}`)); err != nil {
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
		{Name: "score", OID: OIDFloat4},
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

	// Bind + Execute must return the same 4 columns.
	c.writeBind("", "doc_pw_star", nil, nil, nil)
	c.writeExecute("", 0)
	c.writeSync()

	expectMsg(t, c, respBindComplete)
	typ, rowPayload, err := c.readMsg()
	if err != nil || typ != respDataRow {
		t.Fatalf("expected DataRow, got %q err=%v", typ, err)
	}
	vals := parseDataRow(rowPayload)
	if len(vals) != 4 || string(vals[0]) != "1" || string(vals[1]) != "33" || string(vals[2]) != "ada" || string(vals[3]) != "1.5" {
		t.Fatalf("DataRow vals = %q, want [1 33 ada 1.5]", vals)
	}
	expectMsg(t, c, respCommandComplete)
	expectReady(t, c, 'I')

	// Explicit projection: SELECT age, name FROM doc_pw
	c.writeParse("doc_pw_proj", "SELECT age, name FROM doc_pw", nil)
	c.writeDescribe('S', "doc_pw_proj")
	c.writeSync()

	expectMsg(t, c, respParseComplete)
	typ, _, err = c.readMsg()
	if err != nil || typ != respParamDescription {
		t.Fatalf("expected ParameterDescription for proj, got %q err=%v", typ, err)
	}
	typ, payload, err = c.readMsg()
	if err != nil || typ != respRowDescription {
		t.Fatalf("expected RowDescription for proj, got %q err=%v", typ, err)
	}
	projCols := parseRowDescription(payload)
	wantProj := []colDesc{
		{Name: "age", OID: OIDInt4},
		{Name: "name", OID: OIDText},
	}
	if len(projCols) != len(wantProj) || projCols[0].Name != wantProj[0].Name || projCols[0].OID != wantProj[0].OID || projCols[1].Name != wantProj[1].Name || projCols[1].OID != wantProj[1].OID {
		t.Fatalf("Describe('S') proj cols = %+v, want %+v", projCols, wantProj)
	}
	expectReady(t, c, 'I')

	c.writeBind("", "doc_pw_proj", nil, nil, nil)
	c.writeExecute("", 0)
	c.writeSync()
	expectMsg(t, c, respBindComplete)
	typ, rowPayload, err = c.readMsg()
	if err != nil || typ != respDataRow {
		t.Fatalf("expected DataRow for proj, got %q err=%v", typ, err)
	}
	vals = parseDataRow(rowPayload)
	if len(vals) != 2 || string(vals[0]) != "33" || string(vals[1]) != "ada" {
		t.Fatalf("proj DataRow vals = %q, want [33 ada]", vals)
	}
	expectMsg(t, c, respCommandComplete)
	expectReady(t, c, 'I')

	// Explicit projection with expressions: SELECT id, NULLIF(age, 0), age % 10 FROM doc_pw
	// (Note: OpAdd sets MayOverflowInt64 so wire Describe intentionally reports OIDText;
	// NULLIF and OpMod preserve concrete int OIDs and prove scope propagation.)
	c.writeParse("doc_pw_expr", "SELECT id, NULLIF(age, 0), age % 10 FROM doc_pw", nil)
	c.writeDescribe('S', "doc_pw_expr")
	c.writeSync()

	expectMsg(t, c, respParseComplete)
	typ, _, err = c.readMsg()
	if err != nil || typ != respParamDescription {
		t.Fatalf("expected ParameterDescription for expr, got %q err=%v", typ, err)
	}
	typ, payload, err = c.readMsg()
	if err != nil || typ != respRowDescription {
		t.Fatalf("expected RowDescription for expr, got %q err=%v", typ, err)
	}
	exprCols := parseRowDescription(payload)
	if len(exprCols) != 3 || exprCols[0].Name != "id" || exprCols[0].OID != OIDInt8 || exprCols[1].OID != OIDInt4 || exprCols[2].OID != OIDInt8 {
		t.Fatalf("Describe('S') expr cols = %+v, want [id(OIDInt8), NULLIF(OIDInt4), mod(OIDInt8)]", exprCols)
	}
	expectReady(t, c, 'I')

	c.writeBind("", "doc_pw_expr", nil, nil, nil)
	c.writeExecute("", 0)
	c.writeSync()
	expectMsg(t, c, respBindComplete)
	typ, rowPayload, err = c.readMsg()
	if err != nil || typ != respDataRow {
		t.Fatalf("expected DataRow for expr, got %q err=%v", typ, err)
	}
	vals = parseDataRow(rowPayload)
	if len(vals) != 3 || string(vals[0]) != "1" || string(vals[1]) != "33" || string(vals[2]) != "3" {
		t.Fatalf("expr DataRow vals = %q, want [1 33 3]", vals)
	}
	expectMsg(t, c, respCommandComplete)
	expectReady(t, c, 'I')

	// Parameter inference for REAL column: WHERE score = $1 must infer OIDFloat4 (700).
	c.writeParse("doc_pw_real_param", "SELECT id, score FROM doc_pw WHERE score = $1", nil)
	c.writeDescribe('S', "doc_pw_real_param")
	c.writeSync()

	expectMsg(t, c, respParseComplete)
	typ, paramPayload, err := c.readMsg()
	if err != nil || typ != respParamDescription {
		t.Fatalf("expected ParameterDescription for real param, got %q err=%v", typ, err)
	}
	if len(paramPayload) != 6 || binary.BigEndian.Uint16(paramPayload) != 1 || binary.BigEndian.Uint32(paramPayload[2:6]) != OIDFloat4 {
		t.Fatalf("real param ParameterDescription = %x, want 1 param of OIDFloat4 (%d)", paramPayload, OIDFloat4)
	}
	typ, payload, err = c.readMsg()
	if err != nil || typ != respRowDescription {
		t.Fatalf("expected RowDescription for real param, got %q err=%v", typ, err)
	}
	realCols := parseRowDescription(payload)
	if len(realCols) != 2 || realCols[0].Name != "id" || realCols[0].OID != OIDInt8 || realCols[1].Name != "score" || realCols[1].OID != OIDFloat4 {
		t.Fatalf("Describe('S') real cols = %+v, want [id(OIDInt8), score(OIDFloat4)]", realCols)
	}
	expectReady(t, c, 'I')
}
