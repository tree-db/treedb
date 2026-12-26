package pgwire

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"io"
	"testing"

	"treedb.dev"
	"treedb.dev/collections"
	tdbsql "treedb.dev/sql"
)

type discardReadWriter struct{}

func (discardReadWriter) Read(p []byte) (int, error)  { return 0, io.EOF }
func (discardReadWriter) Write(p []byte) (int, error) { return len(p), nil }

func TestW14_WriteReadyForQueryZeroAllocAndWireFrame(t *testing.T) {
	for _, state := range []byte{'I', 'T', 'E', 'X'} {
		var buf bytes.Buffer
		wc := newWireConn(&buf, 0)
		if err := wc.writeReadyForQuery(state); err != nil {
			t.Fatalf("writeReadyForQuery(%q): %v", state, err)
		}
		if err := wc.w.Flush(); err != nil {
			t.Fatalf("Flush(%q): %v", state, err)
		}
		want := []byte{respReadyForQuery, 0, 0, 0, 5, state}
		if got := buf.Bytes(); !bytes.Equal(got, want) {
			t.Fatalf("writeReadyForQuery(%q) frame = %x, want %x", state, got, want)
		}
	}

	wc := newWireConn(discardReadWriter{}, 0)
	for _, state := range []byte{'I', 'T', 'E', 'X'} {
		allocs := testing.AllocsPerRun(100, func() {
			if err := wc.writeReadyForQuery(state); err != nil {
				t.Fatalf("writeReadyForQuery(%q): %v", state, err)
			}
		})
		if allocs != 0 {
			t.Errorf("writeReadyForQuery(%q) allocs = %.1f, want 0", state, allocs)
		}
	}
}

func TestW14_MatchPlainTxnControlKeyword(t *testing.T) {
	positive := []struct {
		in   string
		want string
	}{
		{"BEGIN", "BEGIN"},
		{"begin", "BEGIN"},
		{"begin;", "BEGIN"},
		{"BEGIN ; ", "BEGIN"},
		{"COMMIT", "COMMIT"},
		{"COMMIT \n", "COMMIT"},
		{"commit\t;\r\n", "COMMIT"},
		{"END", "END"},
		{"END;", "END"},
		{"ROLLBACK", "ROLLBACK"},
		{"rollback ;", "ROLLBACK"},
		{"ABORT", "ABORT"},
		{"abort\f;", "ABORT"},
	}
	for _, tc := range positive {
		got, ok := matchPlainTxnControlKeyword(tc.in)
		if !ok || got != tc.want {
			t.Errorf("matchPlainTxnControlKeyword(%q) = (%q, %v), want (%q, true)", tc.in, got, ok, tc.want)
		}
		allocs := testing.AllocsPerRun(100, func() {
			if c, matched := matchPlainTxnControlKeyword(tc.in); !matched || c != tc.want {
				t.Fatalf("unexpected mismatch for %q", tc.in)
			}
		})
		if allocs != 0 {
			t.Errorf("matchPlainTxnControlKeyword(%q) allocs = %.1f, want 0", tc.in, allocs)
		}
	}

	negative := []string{
		"",
		"SELECT 1",
		"BEGIN WORK",
		"BEGIN TRANSACTION",
		"BEGIN ISOLATION LEVEL SERIALIZABLE",
		"BEGIN;;",
		"BEGIN; ;",
		"BEGIN -- c",
		"BEGIN /* c */",
		"BEGIN; -- c",
		"BEGIN\v",
		"BEGINX",
		"BEGIN$1",
		"START TRANSACTION",
		"COMMIT AND CHAIN",
		"COMMIT WORK",
		"COMMIT TRANSACTION",
		"ROLLBACK TO SAVEPOINT sp1",
		"ROLLBACK AND CHAIN",
		"SET TRANSACTION READ ONLY",
		";BEGIN",
	}
	for _, in := range negative {
		if got, ok := matchPlainTxnControlKeyword(in); ok {
			t.Errorf("matchPlainTxnControlKeyword(%q) = (%q, true), want (\"\", false)", in, got)
		}
	}
}

func TestW14_TryHandleTxnControlZeroAllocs(t *testing.T) {
	ctx := context.Background()
	wc := newWireConn(discardReadWriter{}, 0)

	t.Run("plain_idle_commit_end_rollback_abort", func(t *testing.T) {
		ch := &connHandler{
			wc:      wc,
			txState: 'I',
		}
		for _, sqlStr := range []string{" COMMIT \n", "COMMIT;", "END", "end;", "ROLLBACK", "rollback;", "ABORT", "abort ;"} {
			allocs := testing.AllocsPerRun(100, func() {
				handled, err := ch.tryHandleTxnControl(ctx, sqlStr)
				if !handled || err != nil {
					t.Fatalf("tryHandleTxnControl(%q) = (%v, %v)", sqlStr, handled, err)
				}
			})
			if allocs != 0 {
				t.Errorf("tryHandleTxnControl(%q) allocs = %.1f, want 0", sqlStr, allocs)
			}
		}
	})

	t.Run("plain_nested_begin", func(t *testing.T) {
		ch := &connHandler{
			wc:      wc,
			txState: 'T',
		}
		for _, sqlStr := range []string{"BEGIN", "begin;", "/* c */ BEGIN;"} {
			allocs := testing.AllocsPerRun(100, func() {
				handled, err := ch.tryHandleTxnControl(ctx, sqlStr)
				if !handled || err != nil {
					t.Fatalf("tryHandleTxnControl(%q) = (%v, %v)", sqlStr, handled, err)
				}
			})
			if allocs != 0 {
				t.Errorf("tryHandleTxnControl(%q) allocs = %.1f, want 0", sqlStr, allocs)
			}
		}
	})

	t.Run("plain_begin_implicit_promotion_uses_embedded_txOptsStorage", func(t *testing.T) {
		ch := &connHandler{
			wc:                wc,
			txState:           'I',
			directImplicit:    true,
			implicitIsolation: stdsql.LevelSnapshot,
		}
		allocs := testing.AllocsPerRun(100, func() {
			ch.txState = 'I'
			ch.directTx = false
			ch.directImplicit = true
			ch.txOpts = nil
			handled, err := ch.tryHandleTxnControl(ctx, "BEGIN")
			if !handled || err != nil {
				t.Fatalf("tryHandleTxnControl(BEGIN promote) = (%v, %v)", handled, err)
			}
			if ch.txState != 'T' || !ch.directTx || ch.directImplicit {
				t.Fatalf("unexpected state after BEGIN promote: state=%q directTx=%v directImplicit=%v", ch.txState, ch.directTx, ch.directImplicit)
			}
			if ch.txOpts != &ch.txOptsStorage || ch.txOpts.Isolation != stdsql.LevelSnapshot || ch.txOpts.ReadOnly {
				t.Fatalf("unexpected txOpts after BEGIN promote: ptr_match=%v opts=%+v", ch.txOpts == &ch.txOptsStorage, ch.txOpts)
			}
		})
		if allocs != 0 {
			t.Errorf("tryHandleTxnControl(BEGIN promote) allocs = %.1f, want 0", allocs)
		}
	})

	t.Run("plain_failed_tx_begin_and_recovery", func(t *testing.T) {
		ch := &connHandler{
			wc:      wc,
			txState: 'E',
		}
		allocsBeginErr := testing.AllocsPerRun(100, func() {
			handled, err := ch.tryHandleTxnControl(ctx, "BEGIN")
			if !handled || err != ErrInFailedTxn {
				t.Fatalf("tryHandleTxnControl(BEGIN in E) = (%v, %v), want (true, ErrInFailedTxn)", handled, err)
			}
		})
		if allocsBeginErr != 0 {
			t.Errorf("tryHandleTxnControl(BEGIN in E) allocs = %.1f, want 0", allocsBeginErr)
		}

		for _, sqlStr := range []string{"COMMIT", "END", "ROLLBACK", "ABORT"} {
			allocs := testing.AllocsPerRun(100, func() {
				ch.txState = 'E'
				handled, err := ch.tryHandleTxnControl(ctx, sqlStr)
				if !handled || err != nil || ch.txState != 'I' {
					t.Fatalf("tryHandleTxnControl(%q in E) = (%v, %v, state=%q)", sqlStr, handled, err, ch.txState)
				}
			})
			if allocs != 0 {
				t.Errorf("tryHandleTxnControl(%q in E) allocs = %.1f, want 0", sqlStr, allocs)
			}
		}
	})
}

func TestW14_TxnControlParity(t *testing.T) {
	env := startNativeTestServer(t, Config{})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if r := c.simpleQuery(`CREATE TABLE w14_txn_t (id BIGINT PRIMARY KEY, val BIGINT) ENGINE=row`); r.err != nil {
		t.Fatalf("CREATE TABLE: %v", r.err)
	}

	mustShow := func(param, want string) {
		t.Helper()
		r := c.simpleQuery("SHOW " + param)
		if r.err != nil || len(r.rows) != 1 || len(r.rows[0]) != 1 || string(r.rows[0][0]) != want {
			t.Fatalf("SHOW %s = (err=%v, rows=%q), want %q", param, r.err, r.rows, want)
		}
	}

	// 1. Plain single-keyword variants (BEGIN, begin;, COMMIT \n, END, ROLLBACK, ABORT).
	if r := c.simpleQuery("BEGIN"); r.err != nil || r.tag != "BEGIN" || r.state != 'T' {
		t.Fatalf("BEGIN: %+v", r)
	}
	if r := c.simpleQuery("INSERT INTO w14_txn_t VALUES (1, 10)"); r.err != nil || r.state != 'T' {
		t.Fatalf("INSERT 1: %+v", r)
	}
	if r := c.simpleQuery(" COMMIT \n"); r.err != nil || r.tag != "COMMIT" || r.state != 'I' {
		t.Fatalf("COMMIT: %+v", r)
	}
	if r := c.simpleQuery("begin;"); r.err != nil || r.tag != "BEGIN" || r.state != 'T' {
		t.Fatalf("begin;: %+v", r)
	}
	if r := c.simpleQuery("INSERT INTO w14_txn_t VALUES (2, 20)"); r.err != nil || r.state != 'T' {
		t.Fatalf("INSERT 2: %+v", r)
	}
	if r := c.simpleQuery("END"); r.err != nil || r.tag != "COMMIT" || r.state != 'I' {
		t.Fatalf("END: %+v", r)
	}
	if r := c.simpleQuery("BEGIN"); r.err != nil || r.state != 'T' {
		t.Fatalf("BEGIN 3: %+v", r)
	}
	if r := c.simpleQuery("INSERT INTO w14_txn_t VALUES (3, 30)"); r.err != nil || r.state != 'T' {
		t.Fatalf("INSERT 3: %+v", r)
	}
	if r := c.simpleQuery("ROLLBACK"); r.err != nil || r.tag != "ROLLBACK" || r.state != 'I' {
		t.Fatalf("ROLLBACK: %+v", r)
	}
	if r := c.simpleQuery("BEGIN"); r.err != nil || r.state != 'T' {
		t.Fatalf("BEGIN 4: %+v", r)
	}
	if r := c.simpleQuery("INSERT INTO w14_txn_t VALUES (4, 40)"); r.err != nil || r.state != 'T' {
		t.Fatalf("INSERT 4: %+v", r)
	}
	if r := c.simpleQuery("ABORT"); r.err != nil || r.tag != "ROLLBACK" || r.state != 'I' {
		t.Fatalf("ABORT: %+v", r)
	}

	// 2. Multi-statement rejections must stay identical in tryHandleTxnControl
	// (and Extended Query Parse, which disallows multi-statement payloads).
	{
		ch := &connHandler{}
		for _, multi := range []string{"BEGIN; SELECT 1", "COMMIT; COMMIT"} {
			handled, err := ch.tryHandleTxnControl(context.Background(), multi)
			if !handled || err != errMultiStatement {
				t.Fatalf("tryHandleTxnControl(%q) = (%v, %v), want (true, errMultiStatement)", multi, handled, err)
			}
		}
	}
	for _, multi := range []string{"BEGIN; SELECT 1", "COMMIT; COMMIT"} {
		if err := c.writeMsg(msgParse, buildParsePayload("", multi, nil)); err != nil {
			t.Fatalf("write Parse(%q): %v", multi, err)
		}
		if err := c.writeMsg(msgSync, nil); err != nil {
			t.Fatalf("write Sync(%q): %v", multi, err)
		}
		if err := c.w.Flush(); err != nil {
			t.Fatalf("Flush(%q): %v", multi, err)
		}
		var pgErr *PGError
		for {
			msgType, payload, err := c.readMsg()
			if err != nil {
				t.Fatalf("readMsg(%q): %v", multi, err)
			}
			if msgType == respError {
				pgErr = parseErrorPayload(payload)
			} else if msgType == respReadyForQuery {
				break
			}
		}
		if pgErr == nil || pgErr.Code != SQLStateFeatureNotSupported {
			t.Fatalf("Parse(%q): err=%v, want SQLSTATE %s", multi, pgErr, SQLStateFeatureNotSupported)
		}
	}

	// 3. SQL comments and trailing double semicolon.
	if r := c.simpleQuery("BEGIN -- trailing comment"); r.err != nil || r.tag != "BEGIN" || r.state != 'T' {
		t.Fatalf("BEGIN -- comment: %+v", r)
	}
	if r := c.simpleQuery("/* leading */ COMMIT"); r.err != nil || r.tag != "COMMIT" || r.state != 'I' {
		t.Fatalf("/* c */ COMMIT: %+v", r)
	}
	if r := c.simpleQuery("/* outer /* nested */ */ BEGIN;"); r.err != nil || r.tag != "BEGIN" || r.state != 'T' {
		t.Fatalf("nested comment BEGIN: %+v", r)
	}
	if r := c.simpleQuery("COMMIT;;"); r.err != nil || r.tag != "COMMIT" || r.state != 'I' {
		t.Fatalf("COMMIT;;: %+v", r)
	}

	// 4. BEGIN WORK and BEGIN TRANSACTION ISOLATION LEVEL SERIALIZABLE READ ONLY.
	if r := c.simpleQuery("BEGIN WORK"); r.err != nil || r.tag != "BEGIN" || r.state != 'T' {
		t.Fatalf("BEGIN WORK: %+v", r)
	}
	if r := c.simpleQuery("COMMIT"); r.err != nil || r.state != 'I' {
		t.Fatalf("COMMIT after BEGIN WORK: %+v", r)
	}

	if r := c.simpleQuery("BEGIN TRANSACTION ISOLATION LEVEL SERIALIZABLE READ ONLY"); r.err != nil || r.tag != "BEGIN" || r.state != 'T' {
		t.Fatalf("BEGIN SERIALIZABLE READ ONLY: %+v", r)
	}
	mustShow("transaction_isolation", "serializable")
	mustShow("transaction_read_only", "on")

	// COMMIT AND CHAIN must preserve isolation and read-only across multiple chains
	// without aliasing or clobbering txOptsStorage.
	if r := c.simpleQuery("COMMIT AND CHAIN"); r.err != nil || r.tag != "COMMIT" || r.state != 'T' {
		t.Fatalf("COMMIT AND CHAIN #1: %+v", r)
	}
	mustShow("transaction_isolation", "serializable")
	mustShow("transaction_read_only", "on")

	if r := c.simpleQuery("COMMIT AND CHAIN"); r.err != nil || r.tag != "COMMIT" || r.state != 'T' {
		t.Fatalf("COMMIT AND CHAIN #2: %+v", r)
	}
	mustShow("transaction_isolation", "serializable")
	mustShow("transaction_read_only", "on")

	// Write inside chained READ ONLY transaction must fail with 25006 and put txn into 'E'.
	if r := c.simpleQuery("INSERT INTO w14_txn_t VALUES (99, 99)"); r.err == nil || r.err.Code != SQLStateReadOnlySQLTransaction || r.state != 'E' {
		t.Fatalf("write in chained READ ONLY tx: %+v", r)
	}
	// ROLLBACK AND CHAIN from 'E' recovers to 'T' while preserving SERIALIZABLE + READ ONLY!
	if r := c.simpleQuery("ROLLBACK AND CHAIN"); r.err != nil || r.tag != "ROLLBACK" || r.state != 'T' {
		t.Fatalf("ROLLBACK AND CHAIN from E: %+v", r)
	}
	mustShow("transaction_isolation", "serializable")
	mustShow("transaction_read_only", "on")

	// Plain ROLLBACK exits chained tx back to idle defaults.
	if r := c.simpleQuery("ROLLBACK"); r.err != nil || r.tag != "ROLLBACK" || r.state != 'I' {
		t.Fatalf("ROLLBACK end chain: %+v", r)
	}
	mustShow("transaction_read_only", "off")

	// 5. SET TRANSACTION READ ONLY + COMMIT AND CHAIN + nested BEGIN.
	if r := c.simpleQuery("BEGIN"); r.err != nil || r.state != 'T' {
		t.Fatalf("BEGIN for SET TRANSACTION: %+v", r)
	}
	if r := c.simpleQuery("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"); r.err != nil || r.tag != "SET" || r.state != 'T' {
		t.Fatalf("SET TRANSACTION: %+v", r)
	}
	mustShow("transaction_isolation", "repeatable read")
	mustShow("transaction_read_only", "on")
	// Nested BEGIN is a no-op returning BEGIN while keeping 'T' and options intact.
	if r := c.simpleQuery("BEGIN"); r.err != nil || r.tag != "BEGIN" || r.state != 'T' {
		t.Fatalf("nested BEGIN: %+v", r)
	}
	mustShow("transaction_isolation", "repeatable read")
	mustShow("transaction_read_only", "on")
	if r := c.simpleQuery("COMMIT AND CHAIN"); r.err != nil || r.tag != "COMMIT" || r.state != 'T' {
		t.Fatalf("COMMIT AND CHAIN after SET TRANSACTION: %+v", r)
	}
	mustShow("transaction_isolation", "repeatable read")
	mustShow("transaction_read_only", "on")
	if r := c.simpleQuery("ROLLBACK"); r.err != nil || r.state != 'I' {
		t.Fatalf("ROLLBACK after SET TRANSACTION chain: %+v", r)
	}

	// 6. SAVEPOINT / ROLLBACK TO SAVEPOINT recovery from 'E'.
	if r := c.simpleQuery("BEGIN"); r.err != nil || r.state != 'T' {
		t.Fatalf("BEGIN for savepoint: %+v", r)
	}
	if r := c.simpleQuery("INSERT INTO w14_txn_t VALUES (10, 100)"); r.err != nil || r.state != 'T' {
		t.Fatalf("INSERT 10: %+v", r)
	}
	if r := c.simpleQuery("SAVEPOINT sp1"); r.err != nil || r.tag != "SAVEPOINT" || r.state != 'T' {
		t.Fatalf("SAVEPOINT sp1: %+v", r)
	}
	if r := c.simpleQuery("INSERT INTO w14_txn_t VALUES (11, 110)"); r.err != nil || r.state != 'T' {
		t.Fatalf("INSERT 11: %+v", r)
	}
	// Trigger failed-tx 'E' state via duplicate PK.
	if r := c.simpleQuery("INSERT INTO w14_txn_t VALUES (10, 999)"); r.err == nil || r.state != 'E' {
		t.Fatalf("expected error entering E state, got %+v", r)
	}
	// BEGIN in 'E' returns 25P02 (ErrInFailedTxn).
	if r := c.simpleQuery("BEGIN"); r.err == nil || r.err.Code != SQLStateInFailedTxn || r.state != 'E' {
		t.Fatalf("BEGIN in E state: %+v", r)
	}
	// ROLLBACK TO SAVEPOINT recovers to 'T' and discards id=11 while keeping id=10.
	if r := c.simpleQuery("ROLLBACK TO SAVEPOINT sp1"); r.err != nil || r.tag != "ROLLBACK" || r.state != 'T' {
		t.Fatalf("ROLLBACK TO SAVEPOINT sp1: %+v", r)
	}
	if r := c.simpleQuery("COMMIT"); r.err != nil || r.tag != "COMMIT" || r.state != 'I' {
		t.Fatalf("COMMIT after ROLLBACK TO SAVEPOINT: %+v", r)
	}

	// 7. Failed-tx 'E' recovery on COMMIT returns ROLLBACK tag and 'I' state.
	if r := c.simpleQuery("BEGIN"); r.err != nil || r.state != 'T' {
		t.Fatalf("BEGIN for E-state COMMIT: %+v", r)
	}
	if r := c.simpleQuery("INSERT INTO w14_txn_t VALUES (10, 999)"); r.err == nil || r.state != 'E' {
		t.Fatalf("expected E state on duplicate PK, got %+v", r)
	}
	if r := c.simpleQuery("COMMIT"); r.err != nil || r.tag != "ROLLBACK" || r.state != 'I' {
		t.Fatalf("COMMIT in E state = %+v, want tag=ROLLBACK state=I", r)
	}

	// Verify final committed rows are exactly {1, 2, 10}.
	r := c.simpleQuery("SELECT id FROM w14_txn_t ORDER BY id")
	if r.err != nil || len(r.rows) != 3 ||
		string(r.rows[0][0]) != "1" ||
		string(r.rows[1][0]) != "2" ||
		string(r.rows[2][0]) != "10" {
		t.Fatalf("final rows = (err=%v, rows=%q), want [1, 2, 10]", r.err, r.rows)
	}
}

func BenchmarkW14_WriteReadyForQuery(b *testing.B) {
	wc := newWireConn(discardReadWriter{}, 0)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = wc.writeReadyForQuery('T')
		_ = wc.writeReadyForQuery('I')
	}
}

func BenchmarkW14_TxnControlWire(b *testing.B) {
	b.Run("PlainDispatch", func(b *testing.B) {
		ctx := context.Background()
		wc := newWireConn(discardReadWriter{}, 0)
		ch := &connHandler{
			wc:                wc,
			txState:           'I',
			implicitIsolation: stdsql.LevelReadCommitted,
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			ch.directImplicit = true
			if _, err := ch.tryHandleTxnControl(ctx, "BEGIN"); err != nil {
				b.Fatalf("BEGIN: %v", err)
			}
			_ = wc.writeReadyForQuery(ch.txState)
			ch.directTx = false
			ch.txState = 'I'
			if _, err := ch.tryHandleTxnControl(ctx, "COMMIT"); err != nil {
				b.Fatalf("COMMIT: %v", err)
			}
			_ = wc.writeReadyForQuery(ch.txState)
		}
	})

	b.Run("DirectSessionBeginCommit", func(b *testing.B) {
		opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, b.TempDir())
		opts.MemtableMode = "cow_btree"
		opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		opts.BackgroundIndexVacuumInterval = -1
		opts.BackgroundStorageCompactionInterval = -1
		opts.DisableBackgroundPrune = true
		owner, err := treedb.Open(opts)
		if err != nil {
			b.Fatalf("open: %v", err)
		}
		defer func() { _ = owner.Close() }()
		backend, err := owner.NativeSemanticBackend()
		if err != nil {
			b.Fatalf("NativeSemanticBackend: %v", err)
		}
		mgr := collections.NewCollectionManager(backend)
		defer func() { _ = mgr.Close() }()
		srv := New(mgr, Config{})
		defer func() { _ = srv.Close() }()
		conn, err := tdbsql.NewConnector(mgr).OpenDirectSession()
		if err != nil {
			b.Fatalf("OpenDirectSession: %v", err)
		}
		defer func() { _ = conn.Close() }()

		ctx := context.Background()
		wc := newWireConn(discardReadWriter{}, 0)
		ch := &connHandler{
			srv:        srv,
			wc:         wc,
			directSess: conn,
			txState:    'I',
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := ch.tryHandleTxnControl(ctx, "BEGIN"); err != nil {
				b.Fatalf("BEGIN: %v", err)
			}
			_ = wc.writeReadyForQuery(ch.txState)
			if _, err := ch.tryHandleTxnControl(ctx, "COMMIT"); err != nil {
				b.Fatalf("COMMIT: %v", err)
			}
			_ = wc.writeReadyForQuery(ch.txState)
		}
	})
}
