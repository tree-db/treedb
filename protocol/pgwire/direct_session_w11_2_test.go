package pgwire

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"fmt"
	"strings"
	"testing"

	"treedb.dev"
	"treedb.dev/collections"
	tdbsql "treedb.dev/sql"
)

func w11_2_startNativeRelaxedServer(tb testing.TB) *testEnv {
	tb.Helper()
	opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, tb.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.BackgroundIndexVacuumInterval = -1
	opts.BackgroundStorageCompactionInterval = -1
	opts.DisableBackgroundPrune = true
	owner, err := treedb.Open(opts)
	if err != nil {
		tb.Fatalf("open native owner: %v", err)
	}
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		_ = owner.Close()
		tb.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := collections.NewCollectionManager(backend)
	srv := New(mgr, Config{})
	ln, err := srv.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = srv.Close()
		_ = mgr.Close()
		_ = owner.Close()
		tb.Fatalf("listen: %v", err)
	}
	done := make(chan error, 1)
	go func() {
		done <- srv.Serve(ln)
	}()
	tb.Cleanup(func() {
		_ = srv.Close()
		<-done
		_ = mgr.Close()
		_ = owner.Close()
	})
	return &testEnv{
		srv:     srv,
		mgr:     mgr,
		cleanup: owner.Close,
		addr:    ln.Addr().String(),
	}
}

func TestW11_2_PGWireMixedSimpleAndExtendedTxParity(t *testing.T) {
	env := startNativeTestServer(t, Config{})
	c1 := dialPG(t, "tcp", env.addr, false)
	defer c1.close()
	c2 := dialPG(t, "tcp", env.addr, false)
	defer c2.close()

	if r := c1.simpleQuery(`CREATE TABLE w11_2_mix (id BIGINT PRIMARY KEY, val BIGINT, note TEXT) ENGINE=row`); r.err != nil {
		t.Fatalf("CREATE TABLE: %v", r.err)
	}
	if r := c1.simpleQuery(`INSERT INTO w11_2_mix (id, val, note) VALUES (1, 10, 'one'), (2, 20, 'two'), (3, 30, 'three'), (4, 40, 'four')`); r.err != nil {
		t.Fatalf("INSERT: %v", r.err)
	}

	// Prepare statements for Extended Query inside the same connection.
	c1.parseStmt(t, "sel_all", `SELECT id, val, note FROM w11_2_mix ORDER BY id`, nil)
	c1.parseStmt(t, "upd_p", `UPDATE w11_2_mix SET val = $1 WHERE id = $2 RETURNING id, val`, []uint32{OIDInt8, OIDInt8})

	// 1. BEGIN via Simple Query.
	if r := c1.simpleQuery(`BEGIN`); r.err != nil || r.state != 'T' {
		t.Fatalf("BEGIN: err=%v state=%q", r.err, r.state)
	}

	// 2. Extended Query UPDATE ... RETURNING inside the Simple Query transaction.
	r := c1.execExtended(t, "upd_p", nil, [][]byte{[]byte("110"), []byte("1")}, nil, 0)
	if r.err != nil || r.state != 'T' || len(r.rows) != 1 || string(r.rows[0][0]) != "1" || string(r.rows[0][1]) != "110" {
		t.Fatalf("extended UPDATE RETURNING in tx: err=%v state=%q rows=%v", r.err, r.state, r.rows)
	}

	// 3. Extended Query Bind + Execute with maxRows = 2 (portal suspension -> resume -> complete).
	if err := c1.writeMsg(msgBind, buildBindPayload("p_cur", "sel_all", nil, nil, nil)); err != nil {
		t.Fatalf("Bind p_cur: %v", err)
	}
	if err := c1.writeMsg(msgExecute, buildExecutePayload("p_cur", 2)); err != nil {
		t.Fatalf("Execute p_cur(2): %v", err)
	}
	if err := c1.writeMsg(msgFlush, nil); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if err := c1.w.Flush(); err != nil {
		t.Fatalf("w.Flush: %v", err)
	}

	var batch1 [][][]byte
	gotSuspended := false
	for !gotSuspended {
		msgType, payload, err := c1.readMsg()
		if err != nil {
			t.Fatalf("readMsg batch1: %v", err)
		}
		switch msgType {
		case respBindComplete:
		case respDataRow:
			batch1 = append(batch1, parseDataRow(payload))
		case respPortalSuspended:
			gotSuspended = true
		case respError:
			t.Fatalf("unexpected error in batch1: %v", parseErrorPayload(payload))
		}
	}
	if len(batch1) != 2 || string(batch1[0][0]) != "1" || string(batch1[0][1]) != "110" || string(batch1[1][0]) != "2" {
		t.Fatalf("portal batch1 = %v, want ids 1(110), 2(20)", batch1)
	}

	// Resume suspended portal p_cur for remaining rows + Close + Sync.
	if err := c1.writeMsg(msgExecute, buildExecutePayload("p_cur", 0)); err != nil {
		t.Fatalf("Execute p_cur(0): %v", err)
	}
	closePayload := append([]byte{'P'}, append([]byte("p_cur"), 0)...)
	if err := c1.writeMsg(msgClose, closePayload); err != nil {
		t.Fatalf("Close p_cur: %v", err)
	}
	if err := c1.writeMsg(msgSync, nil); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if err := c1.w.Flush(); err != nil {
		t.Fatalf("w.Flush resume: %v", err)
	}

	var batch2 [][][]byte
	gotComplete := false
	for {
		msgType, payload, err := c1.readMsg()
		if err != nil {
			t.Fatalf("readMsg batch2: %v", err)
		}
		switch msgType {
		case respDataRow:
			batch2 = append(batch2, parseDataRow(payload))
		case respCommandComplete:
			gotComplete = true
		case respCloseComplete:
		case respError:
			t.Fatalf("unexpected error in batch2: %v", parseErrorPayload(payload))
		case respReadyForQuery:
			if payload[0] != 'T' {
				t.Fatalf("expected txState 'T' after resume, got %q", payload[0])
			}
			goto resumeDone
		}
	}
resumeDone:
	if !gotComplete || len(batch2) != 2 || string(batch2[0][0]) != "3" || string(batch2[1][0]) != "4" {
		t.Fatalf("portal batch2 = %v (complete=%v), want ids 3, 4", batch2, gotComplete)
	}

	// 4. Simple Query UPDATE ... RETURNING inside the SAME transaction.
	if r := c1.simpleQuery(`UPDATE w11_2_mix SET val = val + 5 WHERE id = 2 RETURNING id, val`); r.err != nil || r.state != 'T' {
		t.Fatalf("simple UPDATE RETURNING in tx: err=%v state=%q", r.err, r.state)
	} else if len(r.rows) != 1 || string(r.rows[0][0]) != "2" || string(r.rows[0][1]) != "25" {
		t.Fatalf("simple UPDATE RETURNING rows = %v, want (2, 25)", r.rows)
	}

	// 5. SAVEPOINT -> update -> fail -> ROLLBACK TO SAVEPOINT -> verify recovery to 'T'.
	if r := c1.simpleQuery(`SAVEPOINT sp_mix`); r.err != nil || r.state != 'T' {
		t.Fatalf("SAVEPOINT: err=%v state=%q", r.err, r.state)
	}
	if r := c1.simpleQuery(`UPDATE w11_2_mix SET val = 999 WHERE id = 3`); r.err != nil || r.state != 'T' {
		t.Fatalf("UPDATE after savepoint: err=%v state=%q", r.err, r.state)
	}
	// Trigger a transaction error -> 'E'.
	if r := c1.simpleQuery(`INSERT INTO w11_2_mix (id, val, note) VALUES (1, 0, 'dup')`); r.err == nil || r.state != 'E' {
		t.Fatalf("expected duplicate PK error and state 'E', got err=%v state=%q", r.err, r.state)
	}
	// Recover via ROLLBACK TO SAVEPOINT -> 'T'.
	if r := c1.simpleQuery(`ROLLBACK TO SAVEPOINT sp_mix`); r.err != nil || r.state != 'T' {
		t.Fatalf("ROLLBACK TO SAVEPOINT: err=%v state=%q", r.err, r.state)
	}

	// Isolation check: c2 must still see original committed values.
	if r := c2.simpleQuery(`SELECT val FROM w11_2_mix WHERE id = 1`); r.err != nil || len(r.rows) != 1 || string(r.rows[0][0]) != "10" {
		t.Fatalf("c2 isolation check before COMMIT: err=%v rows=%v, want 10", r.err, r.rows)
	}

	// 6. COMMIT via Simple Query.
	if r := c1.simpleQuery(`COMMIT`); r.err != nil || r.state != 'I' {
		t.Fatalf("COMMIT: err=%v state=%q", r.err, r.state)
	}

	// Verify final committed state on c2: id=1 -> 110, id=2 -> 25, id=3 -> 30 (rolled back to sp_mix), id=4 -> 40.
	final := c2.simpleQuery(`SELECT id, val FROM w11_2_mix ORDER BY id`)
	if final.err != nil || len(final.rows) != 4 {
		t.Fatalf("final SELECT: err=%v rows=%v", final.err, final.rows)
	}
	wantVals := []string{"110", "25", "30", "40"}
	for i, w := range wantVals {
		if string(final.rows[i][1]) != w {
			t.Fatalf("row %d val = %q, want %q", i+1, string(final.rows[i][1]), w)
		}
	}
}

func TestW11_2_PGWireSimpleQueryNoBufferAliasing(t *testing.T) {
	env := startTestServer(t, Config{})
	directSess, err := env.srv.connector.OpenDirectSession()
	if err != nil {
		t.Fatalf("OpenDirectSession: %v", err)
	}

	var out bytes.Buffer
	h := &connHandler{
		srv:        env.srv,
		wc:         &wireConn{w: bufio.NewWriterSize(&out, 4096)},
		directSess: directSess,
		txState:    'I',
		params:     map[string]string{"database": "treedb"},
		session: map[string]string{
			"application_name": "init_app",
		},
		stmts:   make(map[string]*preparedStmt),
		portals: make(map[string]*portal),
	}
	defer h.cleanup()

	execAndClobber := func(sqlStr string) {
		t.Helper()
		out.Reset()
		payload := append([]byte(sqlStr), 0)
		if err := h.handleSimpleQuery(payload); err != nil {
			t.Fatalf("handleSimpleQuery(%q): %v", sqlStr, err)
		}
		// Immediately clobber the entire payload buffer with 'X' to catch any
		// retained alias into ParseCache, session maps, savepoints, views, or rows.
		for i := range payload {
			payload[i] = 'X'
		}
	}

	execAndClobber(`CREATE TABLE alias_tbl (id BIGINT PRIMARY KEY, label TEXT) ENGINE=row`)
	execAndClobber(`INSERT INTO alias_tbl (id, label) VALUES (1, 'safe_value_one'), (2, 'safe_value_two')`)
	execAndClobber(`UPDATE alias_tbl SET label = 'updated_safe' WHERE id = 1 RETURNING id, label`)
	execAndClobber(`CREATE VIEW alias_view AS SELECT id, label FROM alias_tbl WHERE label = 'updated_safe'`)
	execAndClobber(`SET application_name = 'retained_app_name'`)
	execAndClobber(`SET search_path = public`)
	execAndClobber(`BEGIN`)
	execAndClobber(`SAVEPOINT sp_keep_name`)
	execAndClobber(`ROLLBACK TO SAVEPOINT sp_keep_name`)
	execAndClobber(`COMMIT`)
	execAndClobber(`SELECT * FROM nonexistent_table_alias_check`)

	// Verify session map values were NOT corrupted by clobbering payload.
	if got := h.session["application_name"]; got != "retained_app_name" {
		t.Fatalf("application_name corrupted: got %q, want %q", got, "retained_app_name")
	}

	// Verify ParseCache contains uncorrupted AST for the INSERT/SELECT/UPDATE queries.
	selSQL := `SELECT id, label FROM alias_tbl WHERE label = 'updated_safe'`
	execAndClobber(selSQL)
	stmt, err := tdbsql.Parse(selSQL)
	if err != nil {
		t.Fatalf("tdbsql.Parse(%q): %v", selSQL, err)
	}
	sel, ok := stmt.(*tdbsql.SelectStmt)
	if !ok || sel.From.Name != "alias_tbl" {
		t.Fatalf("cached SelectStmt corrupted: %+v", stmt)
	}

	// Verify stored rows and view definition through a fresh client connection.
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()
	res := c.simpleQuery(`SELECT id, label FROM alias_view ORDER BY id`)
	if res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "1" || string(res.rows[0][1]) != "updated_safe" {
		t.Fatalf("alias_view corrupted: err=%v rows=%v", res.err, res.rows)
	}
	res2 := c.simpleQuery(`SELECT label FROM alias_tbl WHERE id = 2`)
	if res2.err != nil || len(res2.rows) != 1 || string(res2.rows[0][0]) != "safe_value_two" {
		t.Fatalf("alias_tbl row 2 corrupted: err=%v rows=%v", res2.err, res2.rows)
	}
}

func TestW11_2_LookupSchemaOIDZeroAllocs(t *testing.T) {
	small := &collections.RowSchema{
		Columns: []collections.RowColumnDef{
			{Name: "id", Type: collections.RowColInt64, PrimaryKey: true},
			{Name: "balance", Type: collections.RowColInt64},
			{Name: "score", Type: collections.RowColFloat64},
			{Name: "active", Type: collections.RowColBool},
			{Name: "tag", Type: collections.RowColString},
			{Name: "raw", Type: collections.RowColBytes},
		},
	}
	wideCols := make([]collections.RowColumnDef, 24)
	for i := range wideCols {
		wideCols[i] = collections.RowColumnDef{
			Name: fmt.Sprintf("col_%02d", i),
			Type: collections.RowColInt64,
		}
	}
	wide := &collections.RowSchema{Columns: wideCols}

	for _, schema := range []*collections.RowSchema{small, wide} {
		wantOIDs := schemaOIDMap(schema)
		wantParamOIDs := schemaParamOIDMap(schema)
		for _, col := range schema.Columns {
			got, ok := lookupSchemaOID(schema, col.Name, false)
			if !ok || got != wantOIDs[col.Name] {
				t.Fatalf("lookupSchemaOID(%q, false) = (%d, %v), want (%d, true)", col.Name, got, ok, wantOIDs[col.Name])
			}
			gotP, okP := lookupSchemaOID(schema, col.Name, true)
			if !okP || gotP != wantParamOIDs[col.Name] {
				t.Fatalf("lookupSchemaOID(%q, true) = (%d, %v), want (%d, true)", col.Name, gotP, okP, wantParamOIDs[col.Name])
			}
		}
		if _, ok := lookupSchemaOID(schema, "missing_col", false); ok {
			t.Fatalf("expected missing_col lookup to return false")
		}
	}

	// Verify 0 allocs/op on both small (linear scan) and wide (cached) schemas.
	allocsSmall := testing.AllocsPerRun(200, func() {
		oid, ok := lookupSchemaOID(small, "tag", false)
		if !ok || oid != OIDText {
			t.Fatalf("unexpected small lookup: %d %v", oid, ok)
		}
	})
	if allocsSmall != 0 {
		t.Fatalf("lookupSchemaOID(small) allocs = %.1f, want 0", allocsSmall)
	}

	allocsWide := testing.AllocsPerRun(200, func() {
		oid, ok := lookupSchemaOID(wide, "col_23", false)
		if !ok || oid != OIDInt8 {
			t.Fatalf("unexpected wide lookup: %d %v", oid, ok)
		}
	})
	if allocsWide != 0 {
		t.Fatalf("lookupSchemaOID(wide) allocs = %.1f, want 0", allocsWide)
	}
}

func TestW11_2_PGWireMultiStmtCopyStdinOverwritesReadBuf(t *testing.T) {
	env := startTestServer(t, Config{})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if r := c.simpleQuery(`CREATE TABLE w11_2_copy_multi (id BIGINT PRIMARY KEY, label TEXT) ENGINE=row`); r.err != nil {
		t.Fatalf("CREATE TABLE: %v", r.err)
	}

	// Send a multi-statement Simple Query where COPY FROM STDIN reads large
	// CopyData frames (reusing and overwriting the server wire read buffer)
	// before the trailing SELECT statement executes.
	multiSQL := `COPY w11_2_copy_multi (id, label) FROM STDIN; SELECT id, label FROM w11_2_copy_multi ORDER BY id`
	if err := c.writeMsg(msgQuery, append([]byte(multiSQL), 0)); err != nil {
		t.Fatalf("write Query: %v", err)
	}
	if err := c.w.Flush(); err != nil {
		t.Fatalf("flush Query: %v", err)
	}

	// Expect CopyInResponse.
	msgType, _, err := c.readMsg()
	if err != nil {
		t.Fatalf("read CopyInResponse: %v", err)
	}
	if msgType != respCopyInResponse {
		t.Fatalf("expected CopyInResponse ('G'), got %q", msgType)
	}

	// Send large CopyData payload to thoroughly overwrite wc.readBuf.
	bigPad := strings.Repeat("Z", 4096)
	copyPayload := fmt.Sprintf("1\trow1-%s\n2\trow2-%s\n3\trow3-%s\n", bigPad, bigPad, bigPad)
	if err := c.writeMsg(msgCopyData, []byte(copyPayload)); err != nil {
		t.Fatalf("write CopyData: %v", err)
	}
	if err := c.writeMsg(msgCopyDone, nil); err != nil {
		t.Fatalf("write CopyDone: %v", err)
	}
	if err := c.w.Flush(); err != nil {
		t.Fatalf("flush CopyDone: %v", err)
	}

	var tags []string
	var rows [][][]byte
	for {
		mt, payload, err := c.readMsg()
		if err != nil {
			t.Fatalf("readMsg: %v", err)
		}
		switch mt {
		case respCommandComplete:
			tag, _, _ := readCString(payload, 0)
			tags = append(tags, tag)
		case respRowDescription:
		case respDataRow:
			rows = append(rows, parseDataRow(payload))
		case respError:
			t.Fatalf("unexpected PG error after multi-stmt COPY: %v", parseErrorPayload(payload))
		case respReadyForQuery:
			goto done
		}
	}
done:
	if len(tags) != 2 || tags[0] != "COPY 3" || tags[1] != "SELECT 3" {
		t.Fatalf("tags = %v, want [COPY 3, SELECT 3]", tags)
	}
	if len(rows) != 3 || string(rows[0][0]) != "1" || string(rows[1][0]) != "2" || string(rows[2][0]) != "3" {
		t.Fatalf("rows count=%d, want 3 uncorrupted rows", len(rows))
	}
	if !strings.HasPrefix(string(rows[0][1]), "row1-ZZZ") {
		t.Fatalf("row 0 label corrupted: prefix=%q", string(rows[0][1])[:min(16, len(rows[0][1]))])
	}
}

func TestW11_2_PGWireSuspendedPortalCancelMidStream(t *testing.T) {
	env := startNativeTestServer(t, Config{})
	directSess, err := env.srv.connector.OpenDirectSession()
	if err != nil {
		t.Fatalf("OpenDirectSession: %v", err)
	}

	var out bytes.Buffer
	h := &connHandler{
		srv:        env.srv,
		wc:         &wireConn{w: bufio.NewWriterSize(&out, 4096)},
		directSess: directSess,
		txState:    'I',
		params:     map[string]string{"database": "treedb"},
		session:    map[string]string{},
		stmts:      make(map[string]*preparedStmt),
		portals:    make(map[string]*portal),
	}
	defer h.cleanup()

	readFrames := func() (msgs []struct {
		typ     byte
		payload []byte
	}) {
		t.Helper()
		if err := h.wc.flush(); err != nil {
			t.Fatalf("flush: %v", err)
		}
		raw := out.Bytes()
		off := 0
		for off < len(raw) {
			if off+5 > len(raw) {
				t.Fatalf("truncated wire frame at %d/%d", off, len(raw))
			}
			typ := raw[off]
			l := int(binary.BigEndian.Uint32(raw[off+1 : off+5]))
			if off+1+l > len(raw) {
				t.Fatalf("truncated wire payload at %d (len=%d, total=%d)", off, l, len(raw))
			}
			p := append([]byte(nil), raw[off+5:off+1+l]...)
			msgs = append(msgs, struct {
				typ     byte
				payload []byte
			}{typ: typ, payload: p})
			off += 1 + l
		}
		out.Reset()
		return msgs
	}

	mustSimple := func(sqlStr string) {
		t.Helper()
		if err := h.handleSimpleQuery(append([]byte(sqlStr), 0)); err != nil {
			t.Fatalf("handleSimpleQuery(%q): %v", sqlStr, err)
		}
		for _, m := range readFrames() {
			if m.typ == respError {
				t.Fatalf("unexpected error for %q: %v", sqlStr, parseErrorPayload(m.payload))
			}
		}
	}

	mustSimple(`CREATE TABLE w11_2_cancel (id BIGINT PRIMARY KEY, val BIGINT) ENGINE=row`)
	mustSimple(`INSERT INTO w11_2_cancel (id, val) VALUES (1,10),(2,20),(3,30),(4,40),(5,50)`)
	mustSimple(`BEGIN`)

	// Parse, Bind, and Execute with maxRows=1 to suspend the portal cleanly on
	// the handler goroutine (zero race on h.portals / p.rowCancel).
	if err := h.handleParse(buildParsePayload("s_cancel", `SELECT id, val FROM w11_2_cancel ORDER BY id`, nil)); err != nil {
		t.Fatalf("handleParse: %v", err)
	}
	if err := h.handleBind(buildBindPayload("p_cancel", "s_cancel", nil, nil, nil)); err != nil {
		t.Fatalf("handleBind: %v", err)
	}
	if err := h.handleExecute(buildExecutePayload("p_cancel", 1)); err != nil {
		t.Fatalf("handleExecute(1): %v", err)
	}
	var gotSuspended bool
	var batch1Rows int
	for _, m := range readFrames() {
		switch m.typ {
		case respDataRow:
			batch1Rows++
		case respPortalSuspended:
			gotSuspended = true
		case respError:
			t.Fatalf("unexpected error before cancel: %v", parseErrorPayload(m.payload))
		}
	}
	if !gotSuspended || batch1Rows != 1 {
		t.Fatalf("expected PortalSuspended after 1 row, got suspended=%v rows=%d", gotSuspended, batch1Rows)
	}

	// Cancel the suspended portal's row context on the same goroutine, then
	// resume Execute(0) and verify immediate SQLStateQueryCanceled (57014)
	// with zero additional DataRows.
	p := h.portals["p_cancel"]
	if p == nil || p.rowCancel == nil {
		t.Fatalf("expected active suspended portal p_cancel with rowCancel")
	}
	p.rowCancel()

	if err := h.handleExecute(buildExecutePayload("p_cancel", 0)); err != nil {
		t.Fatalf("handleExecute(0) after cancel: %v", err)
	}
	var gotErr *PGError
	for _, m := range readFrames() {
		switch m.typ {
		case respDataRow:
			t.Fatalf("unexpected DataRow after portal cancellation")
		case respError:
			gotErr = parseErrorPayload(m.payload)
		}
	}
	if gotErr == nil || gotErr.Code != SQLStateQueryCanceled {
		t.Fatalf("post-cancel error = %v, want SQLSTATE %s", gotErr, SQLStateQueryCanceled)
	}
	h.skipUntilSync = false

	// ROLLBACK recovers cleanly and subsequent queries succeed.
	mustSimple(`ROLLBACK`)
	if err := h.handleSimpleQuery(append([]byte(`SELECT COUNT(*) FROM w11_2_cancel`), 0)); err != nil {
		t.Fatalf("post-rollback SELECT: %v", err)
	}
	var countVal string
	for _, m := range readFrames() {
		if m.typ == respError {
			t.Fatalf("post-rollback SELECT error: %v", parseErrorPayload(m.payload))
		}
		if m.typ == respDataRow {
			row := parseDataRow(m.payload)
			if len(row) == 1 {
				countVal = string(row[0])
			}
		}
	}
	if countVal != "5" {
		t.Fatalf("post-rollback COUNT(*) = %q, want 5", countVal)
	}
}

func TestW11_2_PGWireSelectStarJoinVirtualCatalogDescribe(t *testing.T) {
	env := startTestServer(t, Config{})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if r := c.simpleQuery(`CREATE TABLE w11_2_vcat_t (id BIGINT PRIMARY KEY, rel TEXT) ENGINE=row`); r.err != nil {
		t.Fatalf("CREATE TABLE: %v", r.err)
	}
	if r := c.simpleQuery(`INSERT INTO w11_2_vcat_t (id, rel) VALUES (1, 'w11_2_vcat_t')`); r.err != nil {
		t.Fatalf("INSERT: %v", r.err)
	}

	q := `SELECT * FROM w11_2_vcat_t t JOIN pg_catalog.pg_class c ON t.rel = c.relname`

	// 1. Simple Query: RowDescription must include both primary RowSchema columns
	//    and joined pg_catalog.pg_class columns, matching the returned DataRow width.
	res := c.simpleQuery(q)
	if res.err != nil {
		t.Fatalf("Simple Query JOIN pg_catalog.pg_class failed: %v", res.err)
	}
	if len(res.rows) != 1 {
		t.Fatalf("expected 1 row from JOIN pg_catalog.pg_class, got %d", len(res.rows))
	}
	if len(res.cols) <= 2 {
		t.Fatalf("expected >2 columns (table + pg_class), got %d: %+v", len(res.cols), res.cols)
	}
	if len(res.cols) != len(res.rows[0]) {
		t.Fatalf("RowDescription cols (%d) != DataRow values (%d)", len(res.cols), len(res.rows[0]))
	}

	// 2. Extended Query Parse+Describe+Bind+Execute: Describe must match live
	//    executed columns without triggering "cached plan must not change result type".
	c.parseStmt(t, "s_vcat_join", q, nil)
	if err := c.writeMsg(msgDescribe, append([]byte{'S'}, append([]byte("s_vcat_join"), 0)...)); err != nil {
		t.Fatalf("Describe: %v", err)
	}
	if err := c.writeMsg(msgSync, nil); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if err := c.w.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	var descCols []colDesc
	for {
		mt, payload, err := c.readMsg()
		if err != nil {
			t.Fatalf("readMsg Describe: %v", err)
		}
		switch mt {
		case respParamDescription:
		case respRowDescription:
			descCols = parseRowDescription(payload)
		case respError:
			t.Fatalf("Describe error: %v", parseErrorPayload(payload))
		case respReadyForQuery:
			goto descDone
		}
	}
descDone:
	if len(descCols) != len(res.cols) {
		t.Fatalf("Extended Describe cols (%d) != Simple Query cols (%d)", len(descCols), len(res.cols))
	}
	ext := c.execExtended(t, "s_vcat_join", nil, nil, nil, 0)
	if ext.err != nil {
		t.Fatalf("Extended Execute JOIN pg_catalog.pg_class failed: %v", ext.err)
	}
	if len(ext.rows) != 1 || len(ext.rows[0]) != len(descCols) {
		t.Fatalf("Extended Execute rows=%d rowCols=%d, want 1 row with %d cols", len(ext.rows), len(ext.rows[0]), len(descCols))
	}
}

func BenchmarkW11_2_PGWireSimpleQueryPointSelectAndReturning(b *testing.B) {
	env := w11_2_startNativeRelaxedServer(b)
	c := dialPG(b, "tcp", env.addr, false)
	defer c.close()

	if r := c.simpleQuery(`CREATE TABLE bench_items (id BIGINT PRIMARY KEY, val BIGINT, label TEXT) ENGINE=row`); r.err != nil {
		b.Fatalf("CREATE TABLE: %v", r.err)
	}
	for i := 1; i <= 100; i++ {
		q := fmt.Sprintf(`INSERT INTO bench_items (id, val, label) VALUES (%d, %d, 'item-%d')`, i, i*100, i)
		if r := c.simpleQuery(q); r.err != nil {
			b.Fatalf("INSERT %d: %v", i, r.err)
		}
	}

	b.Run("SimpleSelect", func(b *testing.B) {
		q := `SELECT id, val, label FROM bench_items WHERE id = 42`
		// Warm parse cache & buffers.
		if r := c.simpleQuery(q); r.err != nil || len(r.rows) != 1 {
			b.Fatalf("warmup SELECT: err=%v rows=%d", r.err, len(r.rows))
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if r := c.simpleQuery(q); r.err != nil {
				b.Fatalf("SELECT: %v", r.err)
			}
		}
	})

	b.Run("SimpleUpdateReturning", func(b *testing.B) {
		q := `UPDATE bench_items SET val = val + 1 WHERE id = 42 RETURNING id`
		if r := c.simpleQuery(q); r.err != nil || len(r.rows) != 1 {
			b.Fatalf("warmup UPDATE RETURNING: err=%v rows=%d", r.err, len(r.rows))
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if r := c.simpleQuery(q); r.err != nil {
				b.Fatalf("UPDATE RETURNING: %v", r.err)
			}
		}
	})

	b.Run("SimpleTxSelectUpdateCommit", func(b *testing.B) {
		selQ := `SELECT id, val FROM bench_items WHERE id = 42`
		updQ := `UPDATE bench_items SET val = val + 1 WHERE id = 42 RETURNING id`
		// Warmup.
		if r := c.simpleQuery(`BEGIN`); r.err != nil {
			b.Fatalf("warmup BEGIN: %v", r.err)
		}
		if r := c.simpleQuery(selQ); r.err != nil {
			b.Fatalf("warmup SELECT: %v", r.err)
		}
		if r := c.simpleQuery(updQ); r.err != nil {
			b.Fatalf("warmup UPDATE: %v", r.err)
		}
		if r := c.simpleQuery(`COMMIT`); r.err != nil {
			b.Fatalf("warmup COMMIT: %v", r.err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if r := c.simpleQuery(`BEGIN`); r.err != nil {
				b.Fatalf("BEGIN: %v", r.err)
			}
			if r := c.simpleQuery(selQ); r.err != nil {
				b.Fatalf("SELECT: %v", r.err)
			}
			if r := c.simpleQuery(updQ); r.err != nil {
				b.Fatalf("UPDATE: %v", r.err)
			}
			if r := c.simpleQuery(`COMMIT`); r.err != nil {
				b.Fatalf("COMMIT: %v", r.err)
			}
		}
	})

	// Also benchmark server-side handleSimpleQuery directly (excluding TCP client
	// test-harness allocations) to show exact server-side allocs/op and ns/op.
	b.Run("ServerDirect_SimpleSelect", func(b *testing.B) {
		var out bytes.Buffer
		var payload = append([]byte(`SELECT id, val, label FROM bench_items WHERE id = 42`), 0)
		var h *connHandler
		if env.srv.connector != nil {
			ds, err := env.srv.connector.OpenDirectSession()
			if err != nil {
				b.Fatalf("OpenDirectSession: %v", err)
			}
			h = &connHandler{
				srv:        env.srv,
				wc:         &wireConn{w: bufio.NewWriterSize(&out, 4096)},
				directSess: ds,
				txState:    'I',
				params:     map[string]string{"database": "treedb"},
				session:    map[string]string{},
				stmts:      make(map[string]*preparedStmt),
				portals:    make(map[string]*portal),
			}
		} else {
			sc, err := env.srv.db.Conn(env.srv.baseCtx)
			if err != nil {
				b.Fatalf("db.Conn: %v", err)
			}
			h = &connHandler{
				srv:     env.srv,
				wc:      &wireConn{w: bufio.NewWriterSize(&out, 4096)},
				sqlConn: sc,
				txState: 'I',
				params:  map[string]string{"database": "treedb"},
				session: map[string]string{},
				stmts:   make(map[string]*preparedStmt),
				portals: make(map[string]*portal),
			}
		}
		defer h.cleanup()
		// Warmup.
		if err := h.handleSimpleQuery(payload); err != nil {
			b.Fatalf("warmup: %v", err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out.Reset()
			if err := h.handleSimpleQuery(payload); err != nil {
				b.Fatalf("handleSimpleQuery: %v", err)
			}
		}
	})

	b.Run("ServerDirect_SimpleUpdateReturning", func(b *testing.B) {
		var out bytes.Buffer
		var payload = append([]byte(`UPDATE bench_items SET val = val + 1 WHERE id = 42 RETURNING id`), 0)
		var h *connHandler
		if env.srv.connector != nil {
			ds, err := env.srv.connector.OpenDirectSession()
			if err != nil {
				b.Fatalf("OpenDirectSession: %v", err)
			}
			h = &connHandler{
				srv:        env.srv,
				wc:         &wireConn{w: bufio.NewWriterSize(&out, 4096)},
				directSess: ds,
				txState:    'I',
				params:     map[string]string{"database": "treedb"},
				session:    map[string]string{},
				stmts:      make(map[string]*preparedStmt),
				portals:    make(map[string]*portal),
			}
		} else {
			sc, err := env.srv.db.Conn(env.srv.baseCtx)
			if err != nil {
				b.Fatalf("db.Conn: %v", err)
			}
			h = &connHandler{
				srv:     env.srv,
				wc:      &wireConn{w: bufio.NewWriterSize(&out, 4096)},
				sqlConn: sc,
				txState: 'I',
				params:  map[string]string{"database": "treedb"},
				session: map[string]string{},
				stmts:   make(map[string]*preparedStmt),
				portals: make(map[string]*portal),
			}
		}
		defer h.cleanup()
		if err := h.handleSimpleQuery(payload); err != nil {
			b.Fatalf("warmup: %v", err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out.Reset()
			if err := h.handleSimpleQuery(payload); err != nil {
				b.Fatalf("handleSimpleQuery: %v", err)
			}
		}
	})

	b.Run("ServerDirect_SimpleTxSelectUpdateCommit", func(b *testing.B) {
		var out bytes.Buffer
		pBegin := append([]byte(`BEGIN`), 0)
		pSel := append([]byte(`SELECT id, val FROM bench_items WHERE id = 42`), 0)
		pUpd := append([]byte(`UPDATE bench_items SET val = val + 1 WHERE id = 42 RETURNING id`), 0)
		pCommit := append([]byte(`COMMIT`), 0)
		var h *connHandler
		if env.srv.connector != nil {
			ds, err := env.srv.connector.OpenDirectSession()
			if err != nil {
				b.Fatalf("OpenDirectSession: %v", err)
			}
			h = &connHandler{
				srv:        env.srv,
				wc:         &wireConn{w: bufio.NewWriterSize(&out, 4096)},
				directSess: ds,
				txState:    'I',
				params:     map[string]string{"database": "treedb"},
				session:    map[string]string{},
				stmts:      make(map[string]*preparedStmt),
				portals:    make(map[string]*portal),
			}
		} else {
			sc, err := env.srv.db.Conn(env.srv.baseCtx)
			if err != nil {
				b.Fatalf("db.Conn: %v", err)
			}
			h = &connHandler{
				srv:     env.srv,
				wc:      &wireConn{w: bufio.NewWriterSize(&out, 4096)},
				sqlConn: sc,
				txState: 'I',
				params:  map[string]string{"database": "treedb"},
				session: map[string]string{},
				stmts:   make(map[string]*preparedStmt),
				portals: make(map[string]*portal),
			}
		}
		defer h.cleanup()
		for _, p := range [][]byte{pBegin, pSel, pUpd, pCommit} {
			if err := h.handleSimpleQuery(p); err != nil {
				b.Fatalf("warmup: %v", err)
			}
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			out.Reset()
			if err := h.handleSimpleQuery(pBegin); err != nil {
				b.Fatalf("BEGIN: %v", err)
			}
			if err := h.handleSimpleQuery(pSel); err != nil {
				b.Fatalf("SELECT: %v", err)
			}
			if err := h.handleSimpleQuery(pUpd); err != nil {
				b.Fatalf("UPDATE: %v", err)
			}
			if err := h.handleSimpleQuery(pCommit); err != nil {
				b.Fatalf("COMMIT: %v", err)
			}
		}
	})
}

// Keep unused encoding/binary import check satisfied if refactored.
var _ = binary.BigEndian
