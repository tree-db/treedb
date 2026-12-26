package pgwire

import (
	"bufio"
	"bytes"
	"fmt"
	"strings"
	"testing"
)

func TestW12_2_PGWireSimpleQueryAutoParamParity(t *testing.T) {
	env := w11_2_startNativeRelaxedServer(t)
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if r := c.simpleQuery(`CREATE TABLE w12_pg_items (id BIGINT PRIMARY KEY, val BIGINT NOT NULL, tag TEXT NOT NULL)`); r.err != nil {
		t.Fatalf("CREATE TABLE: %v", r.err)
	}

	// Seed rows with varying literals including strings with '::', '', and escaped quotes.
	for _, q := range []string{
		`INSERT INTO w12_pg_items (id, val, tag) VALUES (1, 100, 'alpha')`,
		`INSERT INTO w12_pg_items (id, val, tag) VALUES (2, 200, 'foo::bar')`,
		`INSERT INTO w12_pg_items (id, val, tag) VALUES (3, 300, 'O''Brien')`,
		`INSERT INTO w12_pg_items (id, val, tag) VALUES (4, 400, '')`,
	} {
		if r := c.simpleQuery(q); r.err != nil {
			t.Fatalf("%s: %v", q, r.err)
		}
	}

	// Explicit transaction exercising SELECT ... FOR UPDATE, UPDATE (binary & unary minus), DELETE, RETURNING bailout.
	if r := c.simpleQuery(`BEGIN`); r.err != nil || r.state != 'T' {
		t.Fatalf("BEGIN: err=%v state=%q", r.err, r.state)
	}
	if r := c.simpleQuery(`SELECT val FROM w12_pg_items WHERE id = 1 FOR UPDATE`); r.err != nil || len(r.rows) != 1 || string(r.rows[0][0]) != "100" {
		t.Fatalf("SELECT FOR UPDATE: err=%v rows=%v", r.err, r.rows)
	}
	if r := c.simpleQuery(`UPDATE w12_pg_items SET val = val - 17 WHERE id = 1`); r.err != nil || r.tag != "UPDATE 1" {
		t.Fatalf("UPDATE binary minus: err=%v tag=%q", r.err, r.tag)
	}
	if r := c.simpleQuery(`UPDATE w12_pg_items SET val = -5 WHERE id = 2`); r.err != nil || r.tag != "UPDATE 1" {
		t.Fatalf("UPDATE unary minus: err=%v tag=%q", r.err, r.tag)
	}
	if r := c.simpleQuery(`DELETE FROM w12_pg_items WHERE id = 4`); r.err != nil || r.tag != "DELETE 1" {
		t.Fatalf("DELETE: err=%v tag=%q", r.err, r.tag)
	}
	if r := c.simpleQuery(`UPDATE w12_pg_items SET val = val + 1 WHERE id = 1 RETURNING id, val`); r.err != nil || len(r.rows) != 1 || string(r.rows[0][1]) != "84" {
		t.Fatalf("UPDATE RETURNING: err=%v rows=%v", r.err, r.rows)
	}
	if r := c.simpleQuery(`COMMIT`); r.err != nil || r.state != 'I' {
		t.Fatalf("COMMIT: err=%v state=%q", r.err, r.state)
	}

	// Verify SELECT 1 column name and quote-aware / bailout queries.
	if r := c.simpleQuery(`SELECT 1`); r.err != nil || len(r.rows) != 1 || string(r.rows[0][0]) != "1" {
		t.Fatalf("SELECT 1: err=%v rows=%v", r.err, r.rows)
	}
	if r := c.simpleQuery(`SELECT val FROM w12_pg_items WHERE tag = 'foo::bar'`); r.err != nil || len(r.rows) != 1 || string(r.rows[0][0]) != "-5" {
		t.Fatalf("SELECT quote-aware foo::bar: err=%v rows=%v", r.err, r.rows)
	}
	if r := c.simpleQuery(`SELECT val FROM w12_pg_items WHERE tag = 'O''Brien'`); r.err != nil || len(r.rows) != 1 || string(r.rows[0][0]) != "300" {
		t.Fatalf("SELECT escaped quote: err=%v rows=%v", r.err, r.rows)
	}
	if r := c.simpleQuery(`SELECT id FROM w12_pg_items WHERE id > 0 ORDER BY 1 LIMIT 2`); r.err != nil || len(r.rows) != 2 || string(r.rows[0][0]) != "1" || string(r.rows[1][0]) != "2" {
		t.Fatalf("SELECT ORDER BY LIMIT: err=%v rows=%v", r.err, r.rows)
	}
	// Verify syntax error returns proper PG error without poisoning cache.
	if r := c.simpleQuery(`SELECT FROM WHERE id = 42`); r.err == nil || !strings.Contains(r.err.Error(), "syntax") {
		t.Fatalf("expected syntax error, got: %v", r.err)
	}

	// Verify overloaded SQL functions work identically over PGWire Simple Query.
	if r := c.simpleQuery(`CREATE FUNCTION w12_pg_ov(x INT) RETURNS INT LANGUAGE SQL AS 'SELECT x + 1'`); r.err != nil {
		t.Fatalf("CREATE FUNCTION w12_pg_ov(INT): %v", r.err)
	}
	if r := c.simpleQuery(`CREATE FUNCTION w12_pg_ov(x TEXT) RETURNS INT LANGUAGE SQL AS 'SELECT 2'`); r.err != nil {
		t.Fatalf("CREATE FUNCTION w12_pg_ov(TEXT): %v", r.err)
	}
	if r := c.simpleQuery(`SELECT id FROM w12_pg_items WHERE w12_pg_ov(1) = 2 AND id = 1`); r.err != nil || len(r.rows) != 1 || string(r.rows[0][0]) != "1" {
		t.Fatalf("PGWire overload INT in WHERE: err=%v rows=%v", r.err, r.rows)
	}
	if r := c.simpleQuery(`SELECT id FROM w12_pg_items WHERE w12_pg_ov('a') = 2 AND id = 2`); r.err != nil || len(r.rows) != 1 || string(r.rows[0][0]) != "2" {
		t.Fatalf("PGWire overload TEXT in WHERE: err=%v rows=%v", r.err, r.rows)
	}
	if r := c.simpleQuery(`SELECT w12_pg_ov(1) FROM w12_pg_items WHERE id = 2`); r.err != nil || len(r.rows) != 1 || string(r.rows[0][0]) != "2" {
		t.Fatalf("PGWire overload INT in SELECT list + WHERE literal: err=%v rows=%v", r.err, r.rows)
	}
}

func BenchmarkW12_2_PGWireSimpleTxVaryingLiterals(b *testing.B) {
	env := w11_2_startNativeRelaxedServer(b)
	c := dialPG(b, "tcp", env.addr, false)
	if r := c.simpleQuery(`CREATE TABLE w12_pg_bench (id BIGINT PRIMARY KEY, val BIGINT NOT NULL)`); r.err != nil {
		c.close()
		b.Fatalf("CREATE TABLE: %v", r.err)
	}
	const numRows = 512
	if r := c.simpleQuery(`BEGIN`); r.err != nil {
		c.close()
		b.Fatalf("seed BEGIN: %v", r.err)
	}
	for i := 1; i <= numRows; i++ {
		if r := c.simpleQuery(fmt.Sprintf(`INSERT INTO w12_pg_bench (id, val) VALUES (%d, 1000000)`, i)); r.err != nil {
			c.close()
			b.Fatalf("seed INSERT %d: %v", i, r.err)
		}
	}
	if r := c.simpleQuery(`COMMIT`); r.err != nil {
		c.close()
		b.Fatalf("seed COMMIT: %v", r.err)
	}
	c.close()

	var out bytes.Buffer
	ds, err := env.srv.connector.OpenDirectSession()
	if err != nil {
		b.Fatalf("OpenDirectSession: %v", err)
	}
	h := &connHandler{
		srv:        env.srv,
		wc:         &wireConn{w: bufio.NewWriterSize(&out, 4096)},
		directSess: ds,
		txState:    'I',
		params:     map[string]string{"database": "treedb"},
		session:    map[string]string{},
		stmts:      make(map[string]*preparedStmt),
		portals:    make(map[string]*portal),
	}
	defer h.cleanup()

	const ringSize = 1024
	pBegin := append([]byte(`BEGIN`), 0)
	pCommit := append([]byte(`COMMIT`), 0)
	pSel := make([][]byte, ringSize)
	pUpdSrc := make([][]byte, ringSize)
	pUpdDst := make([][]byte, ringSize)
	for i := 0; i < ringSize; i++ {
		src := (i % numRows) + 1
		dst := ((i + 1) % numRows) + 1
		amt := (i % 10) + 1
		pSel[i] = append([]byte(fmt.Sprintf(`SELECT val FROM w12_pg_bench WHERE id = %d FOR UPDATE`, src)), 0)
		pUpdSrc[i] = append([]byte(fmt.Sprintf(`UPDATE w12_pg_bench SET val = val - %d WHERE id = %d`, amt, src)), 0)
		pUpdDst[i] = append([]byte(fmt.Sprintf(`UPDATE w12_pg_bench SET val = val + %d WHERE id = %d`, amt, dst)), 0)
	}

	// Warmup one full tx.
	for _, p := range [][]byte{pBegin, pSel[0], pUpdSrc[0], pUpdDst[0], pCommit} {
		if err := h.handleSimpleQuery(p); err != nil {
			b.Fatalf("warmup: %v", err)
		}
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		idx := i & (ringSize - 1)
		out.Reset()
		if err := h.handleSimpleQuery(pBegin); err != nil {
			b.Fatalf("BEGIN: %v", err)
		}
		if err := h.handleSimpleQuery(pSel[idx]); err != nil {
			b.Fatalf("SELECT: %v", err)
		}
		if err := h.handleSimpleQuery(pUpdSrc[idx]); err != nil {
			b.Fatalf("UPDATE src: %v", err)
		}
		if err := h.handleSimpleQuery(pUpdDst[idx]); err != nil {
			b.Fatalf("UPDATE dst: %v", err)
		}
		if err := h.handleSimpleQuery(pCommit); err != nil {
			b.Fatalf("COMMIT: %v", err)
		}
	}
}
