package pgwire

import (
	"testing"
)

func TestClassifyNonReturningDML(t *testing.T) {
	tests := []struct {
		name    string
		sql     string
		wantTag string
		wantOK  bool
	}{
		{name: "insert upper", sql: "INSERT INTO t VALUES (1)", wantTag: "INSERT 0 ", wantOK: true},
		{name: "insert lower", sql: "insert into t (id) values (1)", wantTag: "INSERT 0 ", wantOK: true},
		{name: "update mixed", sql: "UpDaTe t SET v = 2 WHERE id = 1", wantTag: "UPDATE ", wantOK: true},
		{name: "delete", sql: "DELETE FROM t WHERE id = 1", wantTag: "DELETE ", wantOK: true},
		{name: "leading whitespace", sql: " \t\n\r INSERT INTO t VALUES (1)", wantTag: "INSERT 0 ", wantOK: true},
		{name: "leading line comment", sql: "-- note\nUPDATE t SET v = 3", wantTag: "UPDATE ", wantOK: true},
		{name: "leading block comment", sql: "/* a * b */ DELETE FROM t", wantTag: "DELETE ", wantOK: true},
		{name: "unclosed block comment", sql: "/* unclosed UPDATE t SET v = 1", wantOK: false},
		{name: "insert returning", sql: "INSERT INTO t VALUES (1) RETURNING id", wantOK: false},
		{name: "update returning mixed case", sql: "UPDATE t SET v = 2 ReTuRnInG id", wantOK: false},
		{name: "delete returning", sql: "DELETE FROM t WHERE id = 1 returning *", wantOK: false},
		{name: "returning inside literal falls back", sql: "INSERT INTO t VALUES ('returning')", wantOK: false},
		{name: "select", sql: "SELECT 1", wantOK: false},
		{name: "with cte", sql: "WITH c AS (SELECT 1) INSERT INTO t SELECT * FROM c", wantOK: false},
		{name: "explain", sql: "EXPLAIN UPDATE t SET v = 1", wantOK: false},
		{name: "create", sql: "CREATE TABLE t (id bigint)", wantOK: false},
		{name: "execute", sql: "EXECUTE stmt1", wantOK: false},
		{name: "prefix word not insert", sql: "INSERTED INTO t VALUES (1)", wantOK: false},
		{name: "prefix word not update", sql: "UPDATED t SET v = 1", wantOK: false},
		{name: "empty", sql: "", wantOK: false},
		{name: "comments only", sql: "-- hi\n/* bye */", wantOK: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tag, ok := classifyNonReturningDML(tc.sql)
			if ok != tc.wantOK || tag != tc.wantTag {
				t.Fatalf("classifyNonReturningDML(%q) = (%q, %v), want (%q, %v)",
					tc.sql, tag, ok, tc.wantTag, tc.wantOK)
			}
		})
	}
}

func TestSimpleDMLFastPathAndReturningFallback(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	mustExecOK(t, c, "CREATE TABLE fast_dml (id bigint PRIMARY KEY, val text)", 'I')

	// Non-RETURNING INSERT / UPDATE / DELETE via simple query fast path.
	res := c.simpleQuery("INSERT INTO fast_dml (id, val) VALUES (1, 'a'), (2, 'b')")
	if res.err != nil || res.state != 'I' || res.tag != "INSERT 0 2" {
		t.Fatalf("insert got err=%v tag=%q state=%c, want INSERT 0 2 / I", res.err, res.tag, res.state)
	}
	res = c.simpleQuery("/* comment */ update fast_dml set val = 'z' where id = 1")
	if res.err != nil || res.state != 'I' || res.tag != "UPDATE 1" {
		t.Fatalf("update got err=%v tag=%q state=%c, want UPDATE 1 / I", res.err, res.tag, res.state)
	}
	res = c.simpleQuery("DELETE FROM fast_dml WHERE id = 2")
	if res.err != nil || res.state != 'I' || res.tag != "DELETE 1" {
		t.Fatalf("delete got err=%v tag=%q state=%c, want DELETE 1 / I", res.err, res.tag, res.state)
	}

	// RETURNING must fall back to tdbsql.Parse and return rows with accurate OIDs and tag.
	res = c.simpleQuery("INSERT INTO fast_dml (id, val) VALUES (3, 'ret') RETURNING id, val")
	if res.err != nil || res.state != 'I' || res.tag != "INSERT 0 1" {
		t.Fatalf("insert returning got err=%v tag=%q state=%c, want INSERT 0 1 / I", res.err, res.tag, res.state)
	}
	if len(res.cols) != 2 || res.cols[0].OID != OIDInt8 || res.cols[1].OID != OIDText {
		t.Fatalf("insert returning cols=%+v, want [int8, text]", res.cols)
	}
	if len(res.rows) != 1 || string(res.rows[0][0]) != "3" || string(res.rows[0][1]) != "ret" {
		t.Fatalf("insert returning rows=%q, want [[3 ret]]", res.rows)
	}

	// Malformed INSERT must still return a syntax error via execDB.
	res = c.simpleQuery("INSERT GARBAGE")
	if res.err == nil || res.state != 'I' {
		t.Fatalf("malformed insert got err=%v state=%c, want syntax error and state=I", res.err, res.state)
	}

	// Inside a transaction, a malformed DML still transitions txState to 'E'.
	mustExecOK(t, c, "BEGIN", 'T')
	res = c.simpleQuery("UPDATE GARBAGE")
	if res.err == nil || res.state != 'E' {
		t.Fatalf("malformed update in tx got err=%v state=%c, want error and state=E", res.err, res.state)
	}
	mustExecOK(t, c, "ROLLBACK", 'I')
}

func readExtendedUntilReady(t *testing.T, c *pgClient) (tag string, rows [][][]byte, pgErr *PGError, state byte) {
	t.Helper()
	for {
		msgType, payload, err := c.readMsg()
		if err != nil {
			t.Fatalf("readMsg failed: %v", err)
		}
		switch msgType {
		case respDataRow:
			rows = append(rows, parseDataRow(payload))
		case respCommandComplete:
			tag, _, _ = readCString(payload, 0)
		case respError:
			pgErr = parseErrorPayload(payload)
		case respReadyForQuery:
			state = payload[0]
			c.state = state
			return tag, rows, pgErr, state
		}
	}
}

func execPreparedText(t *testing.T, c *pgClient, stmtName string, params []string, wantState byte) (string, [][][]byte) {
	t.Helper()
	raw := make([][]byte, len(params))
	for i, p := range params {
		raw[i] = []byte(p)
	}
	c.writeBind("", stmtName, nil, raw, nil)
	c.writeExecute("", 0)
	c.writeSync()
	tag, rows, pgErr, state := readExtendedUntilReady(t, c)
	if pgErr != nil {
		t.Fatalf("execPreparedText(%s) unexpected error: %+v", stmtName, pgErr)
	}
	if state != wantState {
		t.Fatalf("execPreparedText(%s) state=%c, want %c", stmtName, state, wantState)
	}
	return tag, rows
}

func TestPreparedInTxUsesPreparsedStmt(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	mustExecOK(t, c, "CREATE TABLE prep_tx (id bigint PRIMARY KEY, val int)", 'I')

	// Parse statements once before opening the transaction.
	c.writeParse("ins", "INSERT INTO prep_tx (id, val) VALUES ($1, $2)", nil)
	c.writeParse("upd", "UPDATE prep_tx SET val = val + $1 WHERE id = $2", nil)
	c.writeParse("sel", "SELECT val FROM prep_tx WHERE id = $1", nil)
	c.writeParse("del", "DELETE FROM prep_tx WHERE id = $1", nil)
	c.writeSync()
	if _, _, pgErr, state := readExtendedUntilReady(t, c); pgErr != nil || state != 'I' {
		t.Fatalf("parse failed: err=%+v state=%c", pgErr, state)
	}

	// Run inside an explicit transaction: exercises queryPrepared/execPrepared
	// ps.stmt fast path while c.activeTx() != nil.
	mustExecOK(t, c, "BEGIN", 'T')
	if tag, _ := execPreparedText(t, c, "ins", []string{"1", "10"}, 'T'); tag != "INSERT 0 1" {
		t.Fatalf("ins tag=%q, want INSERT 0 1", tag)
	}
	if tag, _ := execPreparedText(t, c, "upd", []string{"5", "1"}, 'T'); tag != "UPDATE 1" {
		t.Fatalf("upd tag=%q, want UPDATE 1", tag)
	}
	if _, rows := execPreparedText(t, c, "sel", []string{"1"}, 'T'); len(rows) != 1 || string(rows[0][0]) != "15" {
		t.Fatalf("sel rows=%q, want [[15]]", rows)
	}
	mustExecOK(t, c, "COMMIT", 'I')

	// Verify committed state and rollback atomicity using prepared statements in tx.
	mustExecOK(t, c, "BEGIN", 'T')
	if tag, _ := execPreparedText(t, c, "del", []string{"1"}, 'T'); tag != "DELETE 1" {
		t.Fatalf("del tag=%q, want DELETE 1", tag)
	}
	if _, rows := execPreparedText(t, c, "sel", []string{"1"}, 'T'); len(rows) != 0 {
		t.Fatalf("sel after delete in tx rows=%q, want empty", rows)
	}
	mustExecOK(t, c, "ROLLBACK", 'I')

	// Row must still exist with value 15 after rollback.
	if _, rows := execPreparedText(t, c, "sel", []string{"1"}, 'I'); len(rows) != 1 || string(rows[0][0]) != "15" {
		t.Fatalf("sel after rollback rows=%q, want [[15]]", rows)
	}
}
