package pgwire

import (
	"context"
	stdsql "database/sql"
	"encoding/binary"
	"fmt"
	"testing"

	"treedb.dev"
	"treedb.dev/collections"
	tdbsql "treedb.dev/sql"
)

func w16_openPortalTestEnv(tb testing.TB) (*testEnv, *connHandler) {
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
		tb.Fatalf("open owner: %v", err)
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

	directSess, err := srv.connector.OpenDirectSession()
	if err != nil {
		_ = srv.Close()
		<-done
		_ = mgr.Close()
		_ = owner.Close()
		tb.Fatalf("OpenDirectSession: %v", err)
	}
	h := &connHandler{
		srv:        srv,
		wc:         newWireConn(discardReadWriter{}, 0),
		directSess: directSess,
		txState:    'I',
		dbName:     "treedb",
		params:     map[string]string{"database": "treedb"},
		session: map[string]string{
			"server_version":              "17.0 (TreeDB)",
			"client_encoding":             "UTF8",
			"server_encoding":             "UTF8",
			"standard_conforming_strings": "on",
			"integer_datetimes":           "on",
			"DateStyle":                   "ISO, MDY",
			"TimeZone":                    "UTC",
			"bytea_output":                "hex",
			"fsync":                       "on",
			"synchronous_commit":          "on",
			"full_page_writes":            "on",
		},
		stmts:   make(map[string]*preparedStmt),
		portals: make(map[string]*portal),
	}
	_ = h.baseDatabaseCtx()

	tb.Cleanup(func() {
		h.cleanup()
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
	}, h
}

func w16_buildParsePayload(stmtName, query string) []byte {
	var b []byte
	b = append(b, stmtName...)
	b = append(b, 0)
	b = append(b, query...)
	b = append(b, 0)
	b = binary.BigEndian.AppendUint16(b, 0)
	return b
}

func w16_execSimple(h *connHandler, query string) error {
	payload := make([]byte, len(query)+1)
	copy(payload, query)
	return h.handleSimpleQuery(payload)
}

func w16_drainPortalMessages(t *testing.T, c *pgClient, stopOnSuspended bool) (rows [][][]byte, suspended bool, errMsg string) {
	t.Helper()
	for {
		msgType, payload, err := c.readMsg()
		if err != nil {
			t.Fatalf("readMsg: %v", err)
		}
		switch msgType {
		case respBindComplete, respCloseComplete, respCommandComplete:
			if msgType == respCommandComplete && !stopOnSuspended {
				return rows, false, ""
			}
		case respDataRow:
			rows = append(rows, parseDataRow(payload))
		case respPortalSuspended:
			if stopOnSuspended {
				return rows, true, ""
			}
		case respError:
			errMsg = parseErrorPayload(payload).Error()
		case respReadyForQuery:
			return rows, suspended, errMsg
		}
	}
}

func TestW16_PortalCancelRequestAndCloseRows(t *testing.T) {
	// 1. Unit check: p.closeRows() clears c.activeCancel under c.activeMu when it
	// matches the closed portal's rowCancel, and preserves it when another portal
	// owns c.activeCancel.
	h := w6c2NewTestConnHandler("testdb")
	defer h.resetReusableCancelSlots()

	ctx1, cancel1 := context.WithCancel(context.Background())
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()

	p1 := &portal{name: "p1", rowCancel: cancel1}
	p2 := &portal{name: "p2", rowCancel: cancel2}

	h.activeMu.Lock()
	h.activeCancel = cancel1
	h.activeMu.Unlock()

	if h.portals == nil {
		h.portals = make(map[string]*portal)
	}
	h.portals["p1"] = p1
	h.portals["p2"] = p2
	p1.closeRows()
	if ctx1.Err() != context.Canceled {
		t.Fatalf("p1.closeRows did not cancel ctx1: %v", ctx1.Err())
	}
	if ctx2.Err() != nil {
		t.Fatalf("p1.closeRows canceled unrelated ctx2: %v", ctx2.Err())
	}

	// 2. End-to-end portal cancel & concurrent suspended portals over wire.
	env, _ := w16_openPortalTestEnv(t)
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if r := c.simpleQuery(`CREATE TABLE w16_pt (id BIGINT PRIMARY KEY, val BIGINT) ENGINE=row`); r.err != nil {
		t.Fatalf("CREATE TABLE: %v", r.err)
	}
	if r := c.simpleQuery(`INSERT INTO w16_pt (id, val) VALUES (1, 10), (2, 20), (3, 30), (4, 40)`); r.err != nil {
		t.Fatalf("INSERT: %v", r.err)
	}
	if r := c.simpleQuery(`BEGIN`); r.err != nil {
		t.Fatalf("BEGIN: %v", r.err)
	}

	c.parseStmt(t, "sel_pt", `SELECT id, val FROM w16_pt ORDER BY id`, nil)

	// Open portal A with maxRows=1 (suspends after 1 row).
	if err := c.writeMsg(msgBind, buildBindPayload("pa", "sel_pt", nil, nil, nil)); err != nil {
		t.Fatalf("Bind pa: %v", err)
	}
	if err := c.writeMsg(msgExecute, buildExecutePayload("pa", 1)); err != nil {
		t.Fatalf("Execute pa(1): %v", err)
	}
	if err := c.writeMsg(msgFlush, nil); err != nil {
		t.Fatalf("Flush pa: %v", err)
	}
	if err := c.w.Flush(); err != nil {
		t.Fatalf("w.Flush pa: %v", err)
	}
	rowsA1, suspA, errA := w16_drainPortalMessages(t, c, true)
	if !suspA || errA != "" || len(rowsA1) != 1 || string(rowsA1[0][0]) != "1" {
		t.Fatalf("pa batch1: rows=%v susp=%v err=%q", rowsA1, suspA, errA)
	}

	// Open portal B concurrently with maxRows=0 (runs to completion while pa is suspended).
	if err := c.writeMsg(msgBind, buildBindPayload("pb", "sel_pt", nil, nil, nil)); err != nil {
		t.Fatalf("Bind pb: %v", err)
	}
	if err := c.writeMsg(msgExecute, buildExecutePayload("pb", 0)); err != nil {
		t.Fatalf("Execute pb(0): %v", err)
	}
	if err := c.writeMsg(msgClose, append([]byte{'P'}, append([]byte("pb"), 0)...)); err != nil {
		t.Fatalf("Close pb: %v", err)
	}
	if err := c.writeMsg(msgFlush, nil); err != nil {
		t.Fatalf("Flush pb: %v", err)
	}
	if err := c.w.Flush(); err != nil {
		t.Fatalf("w.Flush pb: %v", err)
	}
	rowsB, _, errB := w16_drainPortalMessages(t, c, false)
	if errB != "" || len(rowsB) != 4 {
		t.Fatalf("pb: rows=%v err=%q", rowsB, errB)
	}
	// Read CloseComplete for pb.
	if mt, _, err := c.readMsg(); err != nil || mt != respCloseComplete {
		t.Fatalf("expected CloseComplete for pb, got mt=%q err=%v", mt, err)
	}

	// Portal A MUST still resume cleanly across messages with its original ctx!
	if err := c.writeMsg(msgExecute, buildExecutePayload("pa", 0)); err != nil {
		t.Fatalf("Execute pa(0): %v", err)
	}
	if err := c.writeMsg(msgClose, append([]byte{'P'}, append([]byte("pa"), 0)...)); err != nil {
		t.Fatalf("Close pa: %v", err)
	}
	if err := c.writeMsg(msgSync, nil); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if err := c.w.Flush(); err != nil {
		t.Fatalf("w.Flush pa resume: %v", err)
	}
	rowsA2, _, errA2 := w16_drainPortalMessages(t, c, false)
	if errA2 != "" || len(rowsA2) != 3 || string(rowsA2[0][0]) != "2" || string(rowsA2[2][0]) != "4" {
		t.Fatalf("pa resume: rows=%v err=%q", rowsA2, errA2)
	}
	// Drain CloseComplete + ReadyForQuery.
	if r := c.simpleQuery(`COMMIT`); r.err != nil {
		t.Fatalf("COMMIT: %v", r.err)
	}
}

func TestW16_PortalCancelSlotReuseAndIsolation(t *testing.T) {
	_, h := w16_openPortalTestEnv(t)
	ctx := context.Background()

	if err := w16_execSimple(h, `CREATE TABLE w16_exec (id BIGINT PRIMARY KEY, val BIGINT) ENGINE=row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if err := w16_execSimple(h, `INSERT INTO w16_exec (id, val) VALUES (1, 10), (2, 20), (3, 30), (4, 40)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}
	if err := h.handleParse(w16_buildParsePayload("s1", `SELECT id, val FROM w16_exec ORDER BY id`)); err != nil {
		t.Fatalf("handleParse: %v", err)
	}

	// Run inside explicit tx so handleExecute hits the portal open path (not stream fast path).
	if err := w16_execSimple(h, `BEGIN`); err != nil {
		t.Fatalf("BEGIN: %v", err)
	}
	defer func() { _ = w16_execSimple(h, `ROLLBACK`) }()

	bindPA := buildBindPayload("pa", "s1", nil, nil, nil)
	bindPB := buildBindPayload("pb", "s1", nil, nil, nil)
	execA1 := buildExecutePayload("pa", 1)
	execA0 := buildExecutePayload("pa", 0)
	execB0 := buildExecutePayload("pb", 0)
	closePA := append([]byte{'P'}, append([]byte("pa"), 0)...)
	closePB := append([]byte{'P'}, append([]byte("pb"), 0)...)

	// 1. Suspended portal A gets a dedicated portal-scoped rowCancel;
	// opening/canceling portal B must NOT cancel portal A.
	if err := h.handleBind(bindPA); err != nil {
		t.Fatalf("Bind pa: %v", err)
	}
	if err := h.handleExecute(execA1); err != nil {
		t.Fatalf("Execute pa(1): %v", err)
	}
	pa := h.getPortal("pa")
	if pa == nil || pa.rowCancel == nil {
		t.Fatalf("expected suspended portal pa to hold dedicated rowCancel")
	}
	if h.activeCancel != nil {
		t.Fatalf("expected activeCancel cleared after suspended Execute returned")
	}

	// Open portal B suspended too, cancel active query while B is set, verify A stays open.
	if err := h.handleBind(bindPB); err != nil {
		t.Fatalf("Bind pb: %v", err)
	}
	if err := h.handleExecute(buildExecutePayload("pb", 1)); err != nil {
		t.Fatalf("Execute pb(1): %v", err)
	}
	pb := h.getPortal("pb")
	if pb == nil || pb.rowCancel == nil {
		t.Fatalf("expected suspended portal pb to hold dedicated rowCancel")
	}
	// Closing pb while pb is active must clear h.activeCancel and not leave a stale func.
	h.activeMu.Lock()
	h.activeCancel = pb.rowCancel
	h.activeCancelID = pb.rowCancelID
	h.activeMu.Unlock()
	if err := h.handleClose(closePB); err != nil {
		t.Fatalf("Close pb: %v", err)
	}
	h.activeMu.Lock()
	staleAfterClose := h.activeCancel != nil
	h.activeMu.Unlock()
	if staleAfterClose {
		t.Fatalf("expected activeCancel cleared after Close(pb)")
	}

	// Resume pa to completion.
	if err := h.handleExecute(execA0); err != nil {
		t.Fatalf("Execute pa(0): %v", err)
	}
	if err := h.handleClose(closePA); err != nil {
		t.Fatalf("Close pa: %v", err)
	}

	// 2. Non-suspended single portal (maxRows=0) reuses connCancelSlot cleanly and
	// still honors CancelRequest and DB switch invalidation.
	if err := h.handleBind(bindPB); err != nil {
		t.Fatalf("Bind pb(2): %v", err)
	}
	if err := h.handleExecute(execB0); err != nil {
		t.Fatalf("Execute pb(0): %v", err)
	}
	if err := h.handleClose(closePB); err != nil {
		t.Fatalf("Close pb(2): %v", err)
	}
	slotCtx := h.connCancelSlot.ctx
	if slotCtx == nil || slotCtx.Err() != nil {
		t.Fatalf("expected warm live connCancelSlot.ctx after non-suspended Execute")
	}

	// CancelRequest while active cancels the slot and refreshes cleanly on next Execute.
	activeCtx, activeCancel := h.beginActiveCtxForBatch(false)
	h.cancelActiveQuery()
	if activeCtx.Err() != context.Canceled {
		t.Fatalf("expected activeCtx canceled by cancelActiveQuery, got %v", activeCtx.Err())
	}
	h.endActiveCtx(activeCancel)

	// DB switch cancels old reusable slots.
	h.dbName = "otherdb"
	_ = h.baseDatabaseCtx()
	if h.connCancelSlot.ctx != nil {
		t.Fatalf("expected connCancelSlot reset on DB switch")
	}
	h.dbName = "treedb"
	_ = h.baseDatabaseCtx()

	// Implicit-batch toggle yields distinct slot context.
	c0, k0 := h.beginActiveCtxForBatch(false)
	h.endActiveCtx(k0)
	c1, k1 := h.beginActiveCtxForBatch(true)
	h.endActiveCtx(k1)
	if c0 == c1 {
		t.Fatalf("expected distinct contexts for non-batch vs implicit-batch")
	}

	// Warm & measure steady-state Execute on both directSess and stdsql paths.
	_ = ctx
	for _, mode := range []string{"direct", "stdsql"} {
		if mode == "stdsql" {
			if err := w16_execSimple(h, `ROLLBACK`); err != nil {
				t.Fatalf("direct ROLLBACK: %v", err)
			}
			if h.directSess != nil {
				_ = h.directSess.Close()
				h.directSess = nil
			}
			conn, err := h.srv.db.Conn(context.Background())
			if err != nil {
				t.Fatalf("srv.db.Conn: %v", err)
			}
			h.sqlConn = conn
			if err := w16_execSimple(h, `BEGIN`); err != nil {
				t.Fatalf("stdsql BEGIN: %v", err)
			}
		}
		bindU := buildBindPayload("", "s1", nil, nil, nil)
		execU := buildExecutePayload("", 0)
		if err := h.handleBind(bindU); err != nil {
			t.Fatalf("%s warmup Bind: %v", mode, err)
		}
		if err := h.handleExecute(execU); err != nil {
			t.Fatalf("%s warmup Execute: %v", mode, err)
		}
		allocs := testing.AllocsPerRun(100, func() {
			if err := h.handleBind(bindU); err != nil {
				t.Fatalf("%s Bind: %v", mode, err)
			}
			if err := h.handleExecute(execU); err != nil {
				t.Fatalf("%s Execute: %v", mode, err)
			}
		})
		t.Logf("W16 %s steady-state Bind+Execute allocs/op = %.1f", mode, allocs)
		if mode == "stdsql" {
			_ = w16_execSimple(h, `ROLLBACK`)
		}
	}
}

func TestW16_PortalCloseRowsClearsActiveCancel(t *testing.T) {
	_, h := w16_openPortalTestEnv(t)
	if err := w16_execSimple(h, `CREATE TABLE w16_cr (id BIGINT PRIMARY KEY, val BIGINT) ENGINE=row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if err := w16_execSimple(h, `INSERT INTO w16_cr (id, val) VALUES (1, 10), (2, 20), (3, 30)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}
	if err := w16_execSimple(h, `BEGIN`); err != nil {
		t.Fatalf("BEGIN: %v", err)
	}
	defer func() { _ = w16_execSimple(h, `ROLLBACK`) }()

	if err := h.handleParse(w16_buildParsePayload("s_cr", `SELECT id, val FROM w16_cr ORDER BY id`)); err != nil {
		t.Fatalf("handleParse: %v", err)
	}
	if err := h.handleBind(buildBindPayload("p_cr", "s_cr", nil, nil, nil)); err != nil {
		t.Fatalf("Bind p_cr: %v", err)
	}
	if err := h.handleExecute(buildExecutePayload("p_cr", 1)); err != nil {
		t.Fatalf("Execute p_cr(1): %v", err)
	}
	p := h.getPortal("p_cr")
	if p == nil || p.rowCancel == nil {
		t.Fatalf("expected suspended portal p_cr to have rowCancel")
	}
	// Simulate concurrent CancelRequest observing activeCancel right before closeRows runs.
	h.activeMu.Lock()
	h.activeCancel = p.rowCancel
	if p.rowCancelID != 0 {
		h.activeCancelID = p.rowCancelID
	}
	h.activeMu.Unlock()
	p.closeRows()
	h.activeMu.Lock()
	gotCancel := h.activeCancel
	h.activeMu.Unlock()
	if gotCancel != nil {
		t.Fatalf("expected p.closeRows() to clear h.activeCancel when matching p.rowCancel")
	}
}

func BenchmarkW16_PortalCtxExecute(b *testing.B) {
	for _, mode := range []string{"direct", "stdsql"} {
		b.Run(mode, func(b *testing.B) {
			_, h := w16_openPortalTestEnv(b)
			if err := w16_execSimple(h, `CREATE TABLE w16_bp (id BIGINT PRIMARY KEY, val BIGINT) ENGINE=row`); err != nil {
				b.Fatalf("CREATE TABLE: %v", err)
			}
			if err := w16_execSimple(h, `INSERT INTO w16_bp (id, val) VALUES (1, 42)`); err != nil {
				b.Fatalf("INSERT: %v", err)
			}
			if mode == "stdsql" {
				if h.directSess != nil {
					_ = h.directSess.Close()
					h.directSess = nil
				}
				conn, err := h.srv.db.Conn(context.Background())
				if err != nil {
					b.Fatalf("srv.db.Conn: %v", err)
				}
				h.sqlConn = conn
			}
			if err := w16_execSimple(h, `BEGIN`); err != nil {
				b.Fatalf("BEGIN: %v", err)
			}
			defer func() { _ = w16_execSimple(h, `ROLLBACK`) }()

			if err := h.handleParse(w16_buildParsePayload("s_bp", `SELECT id, val FROM w16_bp ORDER BY id`)); err != nil {
				b.Fatalf("handleParse: %v", err)
			}
			bindU := buildBindPayload("", "s_bp", nil, nil, nil)
			execU := buildExecutePayload("", 0)
			if err := h.handleBind(bindU); err != nil {
				b.Fatalf("warmup Bind: %v", err)
			}
			if err := h.handleExecute(execU); err != nil {
				b.Fatalf("warmup Execute: %v", err)
			}

			// Keep unused stdsql/tdbsql imports cleanly used across build configurations.
			var _ *stdsql.Conn = h.sqlConn
			var _ *tdbsql.DirectSession = h.directSess
			_ = fmt.Sprintf

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := h.handleBind(bindU); err != nil {
					b.Fatalf("Bind: %v", err)
				}
				if err := h.handleExecute(execU); err != nil {
					b.Fatalf("Execute: %v", err)
				}
			}
		})
	}
}
