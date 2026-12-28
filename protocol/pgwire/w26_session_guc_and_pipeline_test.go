package pgwire

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"io"
	"testing"
	"time"
)

type countingWriter struct {
	buf    bytes.Buffer
	writes int
}

func (w *countingWriter) Write(p []byte) (int, error) {
	w.writes++
	return w.buf.Write(p)
}

type blockingTailReader struct {
	initial []byte
	readIdx int
	onBlock func()
}

func (r *blockingTailReader) Read(p []byte) (int, error) {
	if r.readIdx < len(r.initial) {
		n := copy(p, r.initial[r.readIdx:])
		r.readIdx += n
		return n, nil
	}
	if r.onBlock != nil {
		r.onBlock()
	}
	return 0, io.EOF
}

type rwPair struct {
	r io.Reader
	w io.Writer
}

func (p rwPair) Read(b []byte) (int, error)  { return p.r.Read(b) }
func (p rwPair) Write(b []byte) (int, error) { return p.w.Write(b) }

func encodeSimpleQueryMsg(sqlStr string) []byte {
	bodyLen := len(sqlStr) + 1
	frame := make([]byte, 5+bodyLen)
	frame[0] = msgQuery
	binary.BigEndian.PutUint32(frame[1:5], uint32(4+bodyLen))
	copy(frame[5:], sqlStr)
	frame[len(frame)-1] = 0
	return frame
}

func readOneSimpleReply(t *testing.T, c *pgClient) queryResult {
	t.Helper()
	var res queryResult
	for {
		msgType, payload, err := c.readMsg()
		if err != nil {
			t.Fatalf("readMsg: %v", err)
		}
		switch msgType {
		case respRowDescription:
			res.cols = parseRowDescription(payload)
		case respDataRow:
			res.rows = append(res.rows, parseDataRow(payload))
		case respCommandComplete:
			res.tag, _, _ = readCString(payload, 0)
		case respEmptyQuery:
			res.empty = true
		case respError:
			res.err = parseErrorPayload(payload)
		case respReadyForQuery:
			res.state = payload[0]
			c.state = res.state
			return res
		}
	}
}

func assertSimpleScalar(t *testing.T, c *pgClient, sqlStr, want string) {
	t.Helper()
	res := c.simpleQuery(sqlStr)
	if res.err != nil {
		t.Fatalf("%s: unexpected error: %v", sqlStr, res.err)
	}
	if len(res.rows) != 1 || len(res.rows[0]) != 1 {
		t.Fatalf("%s: got rows=%v, want 1x1 scalar %q", sqlStr, res.rows, want)
	}
	if got := string(res.rows[0][0]); got != want {
		t.Fatalf("%s: got %q, want %q", sqlStr, got, want)
	}
}

func TestW26_CanonicalPGSessionParamKey(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"", ""},
		{"search_path", "search_path"},
		{"application_name", "application_name"},
		{"datestyle", "datestyle"},
		{"timezone", "timezone"},
		{"statement_timeout", "statement_timeout"},
		{"treedb.max_memory_bytes", "max_memory_bytes"},
		{"TreeDB.Max_Memory_Bytes", "max_memory_bytes"},
		{"  treedb.max_memory_bytes\t", "max_memory_bytes"},
		{"DateStyle", "datestyle"},
		{"  TimeZone\r\n", "timezone"},
		{"Search_Path", "search_path"},
	}
	for _, tc := range cases {
		if got := canonicalPGSessionParamKey(tc.in); got != tc.want {
			t.Errorf("canonicalPGSessionParamKey(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}

	zeroAllocKeys := []string{
		"",
		"search_path",
		"application_name",
		"datestyle",
		"timezone",
		"statement_timeout",
		"treedb.max_memory_bytes",
	}
	for _, k := range zeroAllocKeys {
		allocs := testing.AllocsPerRun(100, func() {
			_ = canonicalPGSessionParamKey(k)
		})
		if allocs != 0 {
			t.Errorf("canonicalPGSessionParamKey(%q) allocs = %.1f, want 0", k, allocs)
		}
	}
}

func TestW26_LookupSessionParamAndCanonicalSession(t *testing.T) {
	c := &connHandler{
		session: map[string]string{
			"datestyle":        "ISO, MDY",
			"timezone":         "UTC",
			"application_name": "initial",
		},
	}

	// Exact canonical lookup and mixed-case lookup both resolve via direct map access.
	if v, ok := c.lookupSessionParam("DateStyle"); !ok || v != "ISO, MDY" {
		t.Fatalf("lookupSessionParam(DateStyle) = (%q, %v), want (ISO, MDY, true)", v, ok)
	}
	if v, ok := c.lookupSessionParam("TimeZone"); !ok || v != "UTC" {
		t.Fatalf("lookupSessionParam(TimeZone) = (%q, %v), want (UTC, true)", v, ok)
	}
	if k, v, ok := c.findSessionKey("DateStyle"); !ok || k != "datestyle" || v != "ISO, MDY" {
		t.Fatalf("findSessionKey(DateStyle) = (%q, %q, %v), want (datestyle, ISO, MDY, true)", k, v, ok)
	}
	if v, ok := c.lookupSessionParam("statement_timeout"); ok || v != "" {
		t.Fatalf("lookupSessionParam(statement_timeout) = (%q, %v), want (\"\", false)", v, ok)
	}

	// Switch-based built-ins.
	if v, ok := c.lookupSessionParam("DEFAULT_TRANSACTION_ISOLATION"); !ok || v != "read committed" {
		t.Fatalf("lookupSessionParam(DEFAULT_TRANSACTION_ISOLATION) = (%q, %v), want (read committed, true)", v, ok)
	}
	if v, ok := c.lookupSessionParam("TRANSACTION_ISOLATION"); !ok || v != "read committed" {
		t.Fatalf("lookupSessionParam(TRANSACTION_ISOLATION) = (%q, %v), want (read committed, true)", v, ok)
	}
	if v, ok := c.lookupSessionParam("TRANSACTION_READ_ONLY"); !ok || v != "off" {
		t.Fatalf("lookupSessionParam(TRANSACTION_READ_ONLY) = (%q, %v), want (off, true)", v, ok)
	}

	// Unset canonical GUC lookup must be 0 allocs.
	allocs := testing.AllocsPerRun(100, func() {
		_, _ = c.lookupSessionParam("statement_timeout")
	})
	if allocs != 0 {
		t.Errorf("lookupSessionParam(statement_timeout) allocs = %.1f, want 0", allocs)
	}

	// Exercise setSessionParam, alias remapping, savepoint rollback, and commit undo.
	if _, err := c.setSessionParam("TreeDB.Max_Memory_Bytes", "4096", false, false); err != nil {
		t.Fatalf("setSessionParam alias: %v", err)
	}
	if v, ok := c.lookupSessionParam("max_memory_bytes"); !ok || v != "4096" {
		t.Fatalf("alias lookup max_memory_bytes = (%q, %v), want (4096, true)", v, ok)
	}
	if _, err := c.setSessionParam("Application_Name", "reset_app", false, true); err != nil {
		t.Fatalf("setSessionParam reset: %v", err)
	}
	if v, ok := c.lookupSessionParam("application_name"); !ok || v != "reset_app" {
		t.Fatalf("after reset application_name = (%q, %v), want (reset_app, true)", v, ok)
	}

	c.txState = 'T'
	c.directTx = true
	c.savepointNames = []string{"sp1"}
	if _, err := c.setSessionParam("Search_Path", "s1, public", true, false); err != nil {
		t.Fatalf("setSessionParam local Search_Path: %v", err)
	}
	c.rollbackLocalSessionAfterSavepoint(0)
	if _, ok := c.lookupSessionParam("search_path"); ok {
		t.Fatalf("expected search_path to be removed after savepoint rollback")
	}

	c.savepointNames = nil
	if _, err := c.setSessionParam("Application_Name", "tx_app", true, false); err != nil {
		t.Fatalf("setSessionParam local Application_Name: %v", err)
	}
	c.restoreLocalSessionOnCommit()
	if v, ok := c.lookupSessionParam("application_name"); !ok || v != "reset_app" {
		t.Fatalf("after commit undo application_name = (%q, %v), want (reset_app, true)", v, ok)
	}

	for k := range c.session {
		if canon := canonicalPGSessionParamKey(k); k != canon {
			t.Errorf("non-canonical key %q found in c.session (want %q)", k, canon)
		}
	}
}

func TestW26_SessionGUCParityWire(t *testing.T) {
	env := startTestServer(t, Config{})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	// Startup ParameterStatus preserves mixed-case DateStyle / TimeZone on wire.
	if got := c.params["DateStyle"]; got != "ISO, MDY" {
		t.Fatalf("startup ParameterStatus DateStyle = %q, want ISO, MDY", got)
	}
	if got := c.params["TimeZone"]; got != "UTC" {
		t.Fatalf("startup ParameterStatus TimeZone = %q, want UTC", got)
	}

	assertSimpleScalar(t, c, "SHOW DateStyle", "ISO, MDY")
	assertSimpleScalar(t, c, "SHOW datestyle", "ISO, MDY")
	assertSimpleScalar(t, c, "SHOW TimeZone", "UTC")
	assertSimpleScalar(t, c, "SHOW timezone", "UTC")

	// Mixed-case SET/SHOW Search_Path and alias TreeDB.Max_Memory_Bytes.
	if res := c.simpleQuery("SET Search_Path TO public, pg_catalog"); res.err != nil {
		t.Fatalf("SET Search_Path: %v", res.err)
	}
	assertSimpleScalar(t, c, "SHOW SEARCH_PATH", "public, pg_catalog")

	if res := c.simpleQuery("SET TreeDB.Max_Memory_Bytes = '1048576'"); res.err != nil {
		t.Fatalf("SET TreeDB.Max_Memory_Bytes: %v", res.err)
	}
	assertSimpleScalar(t, c, "SHOW max_memory_bytes", "1048576")
	assertSimpleScalar(t, c, "SHOW TreeDB.Max_Memory_Bytes", "1048576")

	// SET LOCAL Application_Name with SAVEPOINT rollback and COMMIT undo.
	if res := c.simpleQuery("BEGIN"); res.err != nil {
		t.Fatalf("BEGIN: %v", res.err)
	}
	if res := c.simpleQuery("SET LOCAL Application_Name = 'tx_app'"); res.err != nil {
		t.Fatalf("SET LOCAL tx_app: %v", res.err)
	}
	assertSimpleScalar(t, c, "SHOW application_name", "tx_app")

	if res := c.simpleQuery("SAVEPOINT sp1"); res.err != nil {
		t.Fatalf("SAVEPOINT sp1: %v", res.err)
	}
	if res := c.simpleQuery("SET LOCAL Application_Name = 'sp_app'"); res.err != nil {
		t.Fatalf("SET LOCAL sp_app: %v", res.err)
	}
	assertSimpleScalar(t, c, "SHOW APPLICATION_NAME", "sp_app")

	if res := c.simpleQuery("ROLLBACK TO SAVEPOINT sp1"); res.err != nil {
		t.Fatalf("ROLLBACK TO SAVEPOINT sp1: %v", res.err)
	}
	assertSimpleScalar(t, c, "SHOW application_name", "tx_app")

	if res := c.simpleQuery("COMMIT"); res.err != nil {
		t.Fatalf("COMMIT: %v", res.err)
	}
	assertSimpleScalar(t, c, "SHOW application_name", "pgwire_test")

	// set_config with mixed case.
	assertSimpleScalar(t, c, "SELECT pg_catalog.set_config('Application_Name', 'cfg_app', false)", "cfg_app")
	assertSimpleScalar(t, c, "SHOW application_name", "cfg_app")
}

func TestW26_FlushIfPipelineDrainedAndReadMessageCoalescing(t *testing.T) {
	t.Run("flush_when_reader_drained", func(t *testing.T) {
		cw := &countingWriter{}
		wc := newWireConn(rwPair{r: bytes.NewReader(nil), w: cw}, 0)
		ch := &connHandler{wc: wc}
		if err := wc.writeReadyForQuery('I'); err != nil {
			t.Fatalf("writeReadyForQuery: %v", err)
		}
		if err := ch.flushIfPipelineDrained(); err != nil {
			t.Fatalf("flushIfPipelineDrained: %v", err)
		}
		if cw.writes != 1 {
			t.Fatalf("writes = %d, want 1", cw.writes)
		}
	})

	t.Run("defer_when_reader_has_data_and_under_threshold", func(t *testing.T) {
		cw := &countingWriter{}
		q1 := encodeSimpleQueryMsg("SELECT 1")
		q2 := encodeSimpleQueryMsg("SELECT 2")
		stream := append(append([]byte(nil), q1...), q2...)
		wc := newWireConn(rwPair{r: bytes.NewReader(stream), w: cw}, 0)
		ch := &connHandler{wc: wc}

		// Read q1; q2 remains buffered in wc.r.
		typ, _, err := wc.readMessage()
		if err != nil || typ != msgQuery {
			t.Fatalf("readMessage q1 = (%q, %v), want ('Q', nil)", typ, err)
		}
		if wc.r.Buffered() < len(q2) {
			t.Fatalf("expected q2 buffered, got %d < %d", wc.r.Buffered(), len(q2))
		}
		if err := wc.writeReadyForQuery('I'); err != nil {
			t.Fatalf("writeReadyForQuery: %v", err)
		}
		if err := ch.flushIfPipelineDrained(); err != nil {
			t.Fatalf("flushIfPipelineDrained: %v", err)
		}
		if cw.writes != 0 {
			t.Fatalf("writes after q1 = %d, want 0 (coalesced)", cw.writes)
		}

		// Reading fully-buffered q2 must NOT flush q1's buffered reply.
		typ, _, err = wc.readMessage()
		if err != nil || typ != msgQuery {
			t.Fatalf("readMessage q2 = (%q, %v), want ('Q', nil)", typ, err)
		}
		if cw.writes != 0 {
			t.Fatalf("writes after reading buffered q2 = %d, want 0", cw.writes)
		}

		// Reader is now drained, so flushIfPipelineDrained flushes once.
		if err := wc.writeReadyForQuery('I'); err != nil {
			t.Fatalf("writeReadyForQuery: %v", err)
		}
		if err := ch.flushIfPipelineDrained(); err != nil {
			t.Fatalf("flushIfPipelineDrained: %v", err)
		}
		if cw.writes != 1 {
			t.Fatalf("writes after drain = %d, want 1", cw.writes)
		}
	})

	t.Run("flush_when_write_buffer_hits_16k_threshold", func(t *testing.T) {
		cw := &countingWriter{}
		wc := newWireConn(rwPair{r: bytes.NewReader(encodeSimpleQueryMsg("SELECT 1")), w: cw}, 0)
		ch := &connHandler{wc: wc}
		// Prime wc.r buffer without consuming all bytes.
		if _, err := wc.r.Peek(1); err != nil {
			t.Fatalf("Peek: %v", err)
		}
		payload := make([]byte, pipelineFlushThreshold)
		if _, err := wc.w.Write(payload); err != nil {
			t.Fatalf("Write: %v", err)
		}
		if err := ch.flushIfPipelineDrained(); err != nil {
			t.Fatalf("flushIfPipelineDrained: %v", err)
		}
		if cw.writes != 1 {
			t.Fatalf("writes at threshold = %d, want 1", cw.writes)
		}
	})

	t.Run("readMessage_flushes_before_partial_header_read", func(t *testing.T) {
		cw := &countingWriter{}
		flushedBeforeBlock := false
		br := &blockingTailReader{
			initial: []byte{msgQuery, 0}, // only 2 of 5 header bytes
			onBlock: func() {
				flushedBeforeBlock = cw.writes == 1 && cw.buf.Len() > 0
			},
		}
		wc := newWireConn(rwPair{r: br, w: cw}, 0)
		if err := wc.writeReadyForQuery('I'); err != nil {
			t.Fatalf("writeReadyForQuery: %v", err)
		}
		if _, _, err := wc.readMessage(); err != io.EOF && err != io.ErrUnexpectedEOF {
			t.Fatalf("readMessage err = %v, want EOF/ErrUnexpectedEOF", err)
		}
		if !flushedBeforeBlock {
			t.Fatalf("expected buffered reply to flush before blocking header read (writes=%d len=%d)", cw.writes, cw.buf.Len())
		}
	})

	t.Run("readMessage_flushes_before_partial_payload_read", func(t *testing.T) {
		cw := &countingWriter{}
		full := encodeSimpleQueryMsg("SELECT 1234567890")
		partial := full[:len(full)-3] // full 5-byte header + truncated payload
		flushedBeforeBlock := false
		br := &blockingTailReader{
			initial: partial,
			onBlock: func() {
				flushedBeforeBlock = cw.writes == 1 && cw.buf.Len() > 0
			},
		}
		wc := newWireConn(rwPair{r: br, w: cw}, 0)
		if err := wc.writeReadyForQuery('I'); err != nil {
			t.Fatalf("writeReadyForQuery: %v", err)
		}
		if _, _, err := wc.readMessage(); err != io.EOF && err != io.ErrUnexpectedEOF {
			t.Fatalf("readMessage err = %v, want EOF/ErrUnexpectedEOF", err)
		}
		if !flushedBeforeBlock {
			t.Fatalf("expected buffered reply to flush before blocking payload read (writes=%d len=%d)", cw.writes, cw.buf.Len())
		}
	})

	t.Run("readMessage_nil_writer_safe", func(t *testing.T) {
		q := encodeSimpleQueryMsg("SELECT 1")
		wc := wireConn{r: bufio.NewReader(bytes.NewReader(q)), maxFrameBytes: DefaultMaxFrameBytes}
		typ, _, err := wc.readMessage()
		if err != nil || typ != msgQuery {
			t.Fatalf("readMessage(nil w) = (%q, %v), want ('Q', nil)", typ, err)
		}
	})
}

func TestW26_PipelineSimpleQueryBatchAndPartialTrailingWire(t *testing.T) {
	env := startTestServer(t, Config{})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	// 1. Pipelined batch Q1+Q2+Q3 in a single TCP write returns all 3 complete responses.
	q1 := encodeSimpleQueryMsg("SELECT 1")
	q2 := encodeSimpleQueryMsg("SELECT 2")
	q3 := encodeSimpleQueryMsg("SELECT 3")
	var batch []byte
	batch = append(batch, q1...)
	batch = append(batch, q2...)
	batch = append(batch, q3...)
	if _, err := c.nc.Write(batch); err != nil {
		t.Fatalf("write batch: %v", err)
	}
	for i, want := range []string{"1", "2", "3"} {
		res := readOneSimpleReply(t, c)
		if res.err != nil {
			t.Fatalf("batch reply %d error: %v", i+1, res.err)
		}
		if len(res.rows) != 1 || string(res.rows[0][0]) != want {
			t.Fatalf("batch reply %d got %v, want %q", i+1, res.rows, want)
		}
	}

	// 2. Partial trailing message (Q1 + first 2 bytes of Q2): Q1 reply must flush without deadlock.
	qA := encodeSimpleQueryMsg("SELECT 10")
	qB := encodeSimpleQueryMsg("SELECT 20")
	var partHdr []byte
	partHdr = append(partHdr, qA...)
	partHdr = append(partHdr, qB[:2]...)
	if _, err := c.nc.Write(partHdr); err != nil {
		t.Fatalf("write partial header: %v", err)
	}
	if err := c.nc.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatalf("SetReadDeadline: %v", err)
	}
	resA := readOneSimpleReply(t, c)
	if resA.err != nil || len(resA.rows) != 1 || string(resA.rows[0][0]) != "10" {
		t.Fatalf("partial-header qA got (%v, %v), want 10", resA.rows, resA.err)
	}
	if _, err := c.nc.Write(qB[2:]); err != nil {
		t.Fatalf("write rest of qB: %v", err)
	}
	resB := readOneSimpleReply(t, c)
	if resB.err != nil || len(resB.rows) != 1 || string(resB.rows[0][0]) != "20" {
		t.Fatalf("partial-header qB got (%v, %v), want 20", resB.rows, resB.err)
	}

	// 3. Complete header + partial payload (Q1 + full header + truncated payload of Q2).
	qC := encodeSimpleQueryMsg("SELECT 30")
	qD := encodeSimpleQueryMsg("SELECT 40")
	var partPayload []byte
	partPayload = append(partPayload, qC...)
	partPayload = append(partPayload, qD[:len(qD)-4]...)
	if _, err := c.nc.Write(partPayload); err != nil {
		t.Fatalf("write partial payload: %v", err)
	}
	resC := readOneSimpleReply(t, c)
	if resC.err != nil || len(resC.rows) != 1 || string(resC.rows[0][0]) != "30" {
		t.Fatalf("partial-payload qC got (%v, %v), want 30", resC.rows, resC.err)
	}
	if _, err := c.nc.Write(qD[len(qD)-4:]); err != nil {
		t.Fatalf("write rest of qD: %v", err)
	}
	resD := readOneSimpleReply(t, c)
	if resD.err != nil || len(resD.rows) != 1 || string(resD.rows[0][0]) != "40" {
		t.Fatalf("partial-payload qD got (%v, %v), want 40", resD.rows, resD.err)
	}
	_ = c.nc.SetReadDeadline(time.Time{})

	// 4. Pipelined Q + Terminate must flush Q's response before closing.
	c2 := dialPG(t, "tcp", env.addr, false)
	qLast := encodeSimpleQueryMsg("SELECT 99")
	term := []byte{msgTerminate, 0, 0, 0, 4}
	if _, err := c2.nc.Write(append(qLast, term...)); err != nil {
		t.Fatalf("write q+terminate: %v", err)
	}
	if err := c2.nc.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatalf("SetReadDeadline c2: %v", err)
	}
	resLast := readOneSimpleReply(t, c2)
	if resLast.err != nil || len(resLast.rows) != 1 || string(resLast.rows[0][0]) != "99" {
		t.Fatalf("q+terminate got (%v, %v), want 99", resLast.rows, resLast.err)
	}
	_ = c2.nc.Close()
}

func TestW26_PipelineFlushBeforeAdvisoryLockWait(t *testing.T) {
	env := startTestServer(t, Config{})
	holder := dialPG(t, "tcp", env.addr, false)
	defer holder.close()

	// Connection B acquires advisory lock 2.
	if _, err := holder.nc.Write(encodeSimpleQueryMsg("SELECT pg_advisory_lock(2)")); err != nil {
		t.Fatalf("holder lock write: %v", err)
	}
	if res := readOneSimpleReply(t, holder); res.err != nil {
		t.Fatalf("holder lock failed: %v", res.err)
	}

	// Connection A pipelines SELECT 1 followed by SELECT pg_advisory_lock(2)
	// in a single write so both frames sit buffered together.
	waiter := dialPG(t, "tcp", env.addr, false)
	defer waiter.close()
	var batch []byte
	batch = append(batch, encodeSimpleQueryMsg("SELECT 1")...)
	batch = append(batch, encodeSimpleQueryMsg("SELECT pg_advisory_lock(2)")...)
	if _, err := waiter.nc.Write(batch); err != nil {
		t.Fatalf("waiter batch write: %v", err)
	}

	// SELECT 1 must flush before waiter blocks on pg_advisory_lock(2).
	if err := waiter.nc.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatalf("SetReadDeadline: %v", err)
	}
	res1 := readOneSimpleReply(t, waiter)
	if res1.err != nil || len(res1.rows) != 1 || string(res1.rows[0][0]) != "1" {
		t.Fatalf("waiter q1 got (%v, %v), want 1", res1.rows, res1.err)
	}

	// Release holder's lock only after confirming waiter received q1's reply.
	if _, err := holder.nc.Write(encodeSimpleQueryMsg("SELECT pg_advisory_unlock(2)")); err != nil {
		t.Fatalf("holder unlock write: %v", err)
	}
	if res := readOneSimpleReply(t, holder); res.err != nil {
		t.Fatalf("holder unlock failed: %v", res.err)
	}

	res2 := readOneSimpleReply(t, waiter)
	if res2.err != nil {
		t.Fatalf("waiter q2 advisory lock failed: %v", res2.err)
	}
}

func TestW26_PipelineFlushBeforeDDLBarrierAndStagedDDLCommit(t *testing.T) {
	env := w11_2_startNativeRelaxedServer(t)
	setup := dialPG(t, "tcp", env.addr, false)
	defer setup.close()
	if _, err := setup.nc.Write(encodeSimpleQueryMsg("CREATE TABLE t_ddl_base (id INT PRIMARY KEY)")); err != nil {
		t.Fatalf("setup create: %v", err)
	}
	if res := readOneSimpleReply(t, setup); res.err != nil {
		t.Fatalf("setup create err: %v", res.err)
	}

	t.Run("direct_create_table", func(t *testing.T) {
		holder := dialPG(t, "tcp", env.addr, false)
		defer holder.close()
		for _, q := range []string{"BEGIN", "INSERT INTO t_ddl_base (id) VALUES (1)"} {
			if _, err := holder.nc.Write(encodeSimpleQueryMsg(q)); err != nil {
				t.Fatalf("holder write %q: %v", q, err)
			}
			if res := readOneSimpleReply(t, holder); res.err != nil {
				t.Fatalf("holder %q err: %v", q, res.err)
			}
		}

		waiter := dialPG(t, "tcp", env.addr, false)
		defer waiter.close()
		var batch []byte
		batch = append(batch, encodeSimpleQueryMsg("SELECT 1")...)
		batch = append(batch, encodeSimpleQueryMsg("CREATE TABLE t_ddl_direct (id INT PRIMARY KEY)")...)
		if _, err := waiter.nc.Write(batch); err != nil {
			t.Fatalf("waiter batch: %v", err)
		}
		_ = waiter.nc.SetReadDeadline(time.Now().Add(5 * time.Second))
		res1 := readOneSimpleReply(t, waiter)
		if res1.err != nil || len(res1.rows) != 1 || string(res1.rows[0][0]) != "1" {
			t.Fatalf("waiter q1 got (%v, %v), want 1", res1.rows, res1.err)
		}

		if _, err := holder.nc.Write(encodeSimpleQueryMsg("COMMIT")); err != nil {
			t.Fatalf("holder commit write: %v", err)
		}
		if res := readOneSimpleReply(t, holder); res.err != nil {
			t.Fatalf("holder commit err: %v", res.err)
		}
		if res2 := readOneSimpleReply(t, waiter); res2.err != nil {
			t.Fatalf("waiter direct DDL err: %v", res2.err)
		}
	})

	t.Run("staged_ddl_commit", func(t *testing.T) {
		holder := dialPG(t, "tcp", env.addr, false)
		defer holder.close()
		for _, q := range []string{"BEGIN", "INSERT INTO t_ddl_base (id) VALUES (2)"} {
			if _, err := holder.nc.Write(encodeSimpleQueryMsg(q)); err != nil {
				t.Fatalf("holder write %q: %v", q, err)
			}
			if res := readOneSimpleReply(t, holder); res.err != nil {
				t.Fatalf("holder %q err: %v", q, res.err)
			}
		}

		waiter := dialPG(t, "tcp", env.addr, false)
		defer waiter.close()
		for _, q := range []string{"BEGIN", "CREATE TABLE t_ddl_staged (id INT PRIMARY KEY)"} {
			if _, err := waiter.nc.Write(encodeSimpleQueryMsg(q)); err != nil {
				t.Fatalf("waiter setup %q: %v", q, err)
			}
			if res := readOneSimpleReply(t, waiter); res.err != nil {
				t.Fatalf("waiter setup %q err: %v", q, res.err)
			}
		}
		var batch []byte
		batch = append(batch, encodeSimpleQueryMsg("SELECT 1")...)
		batch = append(batch, encodeSimpleQueryMsg("COMMIT")...)
		if _, err := waiter.nc.Write(batch); err != nil {
			t.Fatalf("waiter batch: %v", err)
		}
		_ = waiter.nc.SetReadDeadline(time.Now().Add(5 * time.Second))
		res1 := readOneSimpleReply(t, waiter)
		if res1.err != nil || len(res1.rows) != 1 || string(res1.rows[0][0]) != "1" {
			t.Fatalf("waiter q1 got (%v, %v), want 1", res1.rows, res1.err)
		}

		if _, err := holder.nc.Write(encodeSimpleQueryMsg("COMMIT")); err != nil {
			t.Fatalf("holder commit write: %v", err)
		}
		if res := readOneSimpleReply(t, holder); res.err != nil {
			t.Fatalf("holder commit err: %v", res.err)
		}
		if res2 := readOneSimpleReply(t, waiter); res2.err != nil {
			t.Fatalf("waiter staged DDL commit err: %v", res2.err)
		}
	})
}

func TestW26_PipelineFlushBeforeBatchRowLockWait(t *testing.T) {
	env := w11_2_startNativeRelaxedServer(t)
	setup := dialPG(t, "tcp", env.addr, false)
	defer setup.close()
	for _, q := range []string{
		"CREATE TABLE t_batch_lock (id INT PRIMARY KEY, v INT)",
		"INSERT INTO t_batch_lock (id, v) VALUES (1, 10), (2, 20), (3, 30)",
	} {
		if _, err := setup.nc.Write(encodeSimpleQueryMsg(q)); err != nil {
			t.Fatalf("setup %q: %v", q, err)
		}
		if res := readOneSimpleReply(t, setup); res.err != nil {
			t.Fatalf("setup %q err: %v", q, res.err)
		}
	}

	holder := dialPG(t, "tcp", env.addr, false)
	defer holder.close()
	for _, q := range []string{"BEGIN", "SELECT id FROM t_batch_lock WHERE id = 2 FOR UPDATE"} {
		if _, err := holder.nc.Write(encodeSimpleQueryMsg(q)); err != nil {
			t.Fatalf("holder %q: %v", q, err)
		}
		if res := readOneSimpleReply(t, holder); res.err != nil {
			t.Fatalf("holder %q err: %v", q, res.err)
		}
	}

	waiter := dialPG(t, "tcp", env.addr, false)
	defer waiter.close()
	var batch []byte
	batch = append(batch, encodeSimpleQueryMsg("SELECT 1")...)
	batch = append(batch, encodeSimpleQueryMsg("SELECT id FROM t_batch_lock WHERE id IN (2, 3) FOR UPDATE")...)
	if _, err := waiter.nc.Write(batch); err != nil {
		t.Fatalf("waiter batch: %v", err)
	}
	_ = waiter.nc.SetReadDeadline(time.Now().Add(5 * time.Second))
	res1 := readOneSimpleReply(t, waiter)
	if res1.err != nil || len(res1.rows) != 1 || string(res1.rows[0][0]) != "1" {
		t.Fatalf("waiter q1 got (%v, %v), want 1", res1.rows, res1.err)
	}

	if _, err := holder.nc.Write(encodeSimpleQueryMsg("COMMIT")); err != nil {
		t.Fatalf("holder commit: %v", err)
	}
	if res := readOneSimpleReply(t, holder); res.err != nil {
		t.Fatalf("holder commit err: %v", res.err)
	}
	res2 := readOneSimpleReply(t, waiter)
	if res2.err != nil || len(res2.rows) != 2 {
		t.Fatalf("waiter batch lock got (%v, %v), want 2 rows", res2.rows, res2.err)
	}
}

func TestW26_FailedPreWaitFlushAbortsWait(t *testing.T) {
	env := startTestServer(t, Config{})
	holder := dialPG(t, "tcp", env.addr, false)
	defer holder.close()
	if _, err := holder.nc.Write(encodeSimpleQueryMsg("SELECT pg_advisory_lock(77)")); err != nil {
		t.Fatalf("holder lock: %v", err)
	}
	if res := readOneSimpleReply(t, holder); res.err != nil {
		t.Fatalf("holder lock err: %v", res.err)
	}

	directSess, err := env.srv.connector.OpenDirectSession()
	if err != nil {
		t.Fatalf("OpenDirectSession: %v", err)
	}
	writeErr := io.ErrClosedPipe
	ch := &connHandler{
		srv:        env.srv,
		wc:         &wireConn{w: bufio.NewWriterSize(failingWriter{err: writeErr}, 4096)},
		directSess: directSess,
		txState:    'I',
		params:     map[string]string{"database": "treedb"},
		session:    map[string]string{},
		stmts:      make(map[string]*preparedStmt),
		portals:    make(map[string]*portal),
	}
	defer ch.cleanup()
	if err := ch.wc.writeReadyForQuery('I'); err != nil {
		t.Fatalf("buffer reply: %v", err)
	}
	ctx := ch.baseDatabaseCtx()
	_, execErr := directSess.ExecDirect(ctx, "SELECT pg_advisory_lock(77)", nil, nil)
	if execErr == nil {
		t.Fatalf("expected failed pre-wait flush to abort advisory lock wait")
	}
	if _, err := holder.nc.Write(encodeSimpleQueryMsg("SELECT pg_advisory_unlock(77)")); err != nil {
		t.Fatalf("holder unlock: %v", err)
	}
	if res := readOneSimpleReply(t, holder); res.err != nil {
		t.Fatalf("holder unlock err: %v", res.err)
	}
}

type failingWriter struct {
	err error
}

func (f failingWriter) Write([]byte) (int, error) {
	return 0, f.err
}

func BenchmarkW26_LookupSessionParam(b *testing.B) {
	c := &connHandler{
		session: map[string]string{
			"server_version":              "17.0 (TreeDB)",
			"client_encoding":             "UTF8",
			"server_encoding":             "UTF8",
			"standard_conforming_strings": "on",
			"integer_datetimes":           "on",
			"datestyle":                   "ISO, MDY",
			"timezone":                    "UTC",
			"bytea_output":                "hex",
			"fsync":                       "on",
			"synchronous_commit":          "on",
			"full_page_writes":            "on",
		},
	}

	b.Run("unset_canonical", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_, _ = c.lookupSessionParam("statement_timeout")
		}
	})
	b.Run("set_canonical", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_, _ = c.lookupSessionParam("timezone")
		}
	})
	b.Run("builtin_switch", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_, _ = c.lookupSessionParam("transaction_isolation")
		}
	})
}
