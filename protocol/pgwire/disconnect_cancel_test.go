package pgwire

import (
	"context"
	stdsql "database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func setDisconnectWatchdogTimings(t *testing.T, grace, interval time.Duration) {
	t.Helper()
	origGrace := disconnectPollGrace
	origInterval := disconnectPollInterval
	disconnectPollGrace = grace
	disconnectPollInterval = interval
	t.Cleanup(func() {
		disconnectPollGrace = origGrace
		disconnectPollInterval = origInterval
	})
}

type disconnectTestDriver struct {
	mu          sync.Mutex
	onQuery     func(ctx context.Context, query string) (driver.Rows, error)
	queryCount  atomic.Int64
	activeCount atomic.Int64
}

func (d *disconnectTestDriver) Open(string) (driver.Conn, error) {
	return &disconnectTestConn{drv: d}, nil
}

type disconnectTestConnector struct {
	drv *disconnectTestDriver
}

func (c *disconnectTestConnector) Connect(context.Context) (driver.Conn, error) {
	return c.drv.Open("")
}

func (c *disconnectTestConnector) Driver() driver.Driver {
	return c.drv
}

type disconnectTestConn struct {
	drv *disconnectTestDriver
}

func (c *disconnectTestConn) Prepare(query string) (driver.Stmt, error) {
	return &disconnectTestStmt{drv: c.drv, query: query}, nil
}

func (c *disconnectTestConn) PrepareContext(_ context.Context, query string) (driver.Stmt, error) {
	return &disconnectTestStmt{drv: c.drv, query: query}, nil
}

func (c *disconnectTestConn) Close() error { return nil }

func (c *disconnectTestConn) Begin() (driver.Tx, error) {
	return &disconnectTestTx{}, nil
}

func (c *disconnectTestConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	return &disconnectTestTx{}, nil
}

func (c *disconnectTestConn) ExecContext(_ context.Context, _ string, _ []driver.NamedValue) (driver.Result, error) {
	return driver.RowsAffected(1), nil
}

func (c *disconnectTestConn) QueryContext(ctx context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	c.drv.queryCount.Add(1)
	c.drv.activeCount.Add(1)
	defer c.drv.activeCount.Add(-1)
	c.drv.mu.Lock()
	fn := c.drv.onQuery
	c.drv.mu.Unlock()
	if fn != nil {
		return fn(ctx, query)
	}
	return &disconnectStaticRows{vals: []string{"ok"}}, nil
}

type disconnectTestStmt struct {
	drv   *disconnectTestDriver
	query string
}

func (s *disconnectTestStmt) Close() error  { return nil }
func (s *disconnectTestStmt) NumInput() int { return -1 }

func (s *disconnectTestStmt) Exec([]driver.Value) (driver.Result, error) {
	return driver.RowsAffected(1), nil
}

func (s *disconnectTestStmt) ExecContext(context.Context, []driver.NamedValue) (driver.Result, error) {
	return driver.RowsAffected(1), nil
}

func (s *disconnectTestStmt) Query([]driver.Value) (driver.Rows, error) {
	return &disconnectStaticRows{vals: []string{"ok"}}, nil
}

func (s *disconnectTestStmt) QueryContext(ctx context.Context, _ []driver.NamedValue) (driver.Rows, error) {
	s.drv.queryCount.Add(1)
	s.drv.activeCount.Add(1)
	defer s.drv.activeCount.Add(-1)
	s.drv.mu.Lock()
	fn := s.drv.onQuery
	s.drv.mu.Unlock()
	if fn != nil {
		return fn(ctx, s.query)
	}
	return &disconnectStaticRows{vals: []string{"ok"}}, nil
}

type disconnectTestTx struct{}

func (t *disconnectTestTx) Commit() error   { return nil }
func (t *disconnectTestTx) Rollback() error { return nil }

type disconnectStaticRows struct {
	vals []string
	idx  int
}

func (r *disconnectStaticRows) Columns() []string { return []string{"ok"} }
func (r *disconnectStaticRows) Close() error      { return nil }
func (r *disconnectStaticRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.vals) {
		return io.EOF
	}
	dest[0] = r.vals[r.idx]
	r.idx++
	return nil
}

// disconnectBlockingRows yields one initial row immediately and then blocks on
// the second Next call until ctx is canceled or unblock is closed.
type disconnectBlockingRows struct {
	ctx      context.Context
	started  chan struct{}
	unblock  chan struct{}
	doneErr  chan error
	emitted  int
	markOnce sync.Once
	errOnce  sync.Once
}

func (r *disconnectBlockingRows) Columns() []string { return []string{"ok"} }
func (r *disconnectBlockingRows) Close() error      { return nil }
func (r *disconnectBlockingRows) Next(dest []driver.Value) error {
	if r.emitted == 0 {
		r.emitted++
		dest[0] = "row1"
		return nil
	}
	r.markOnce.Do(func() {
		if r.started != nil {
			close(r.started)
		}
	})
	select {
	case <-r.ctx.Done():
		err := r.ctx.Err()
		r.errOnce.Do(func() {
			if r.doneErr != nil {
				r.doneErr <- err
			}
		})
		return err
	case <-r.unblock:
		return io.EOF
	}
}

func startDisconnectTestServer(t *testing.T, drv *disconnectTestDriver) (*Server, string) {
	t.Helper()
	db := stdsql.OpenDB(&disconnectTestConnector{drv: drv})
	srv := New(nil, Config{DB: db})
	ln, err := srv.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = srv.Close()
		_ = db.Close()
		t.Fatalf("listen: %v", err)
	}
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- srv.Serve(ln)
	}()
	t.Cleanup(func() {
		_ = srv.Close()
		<-serveDone
		_ = db.Close()
	})
	return srv, ln.Addr().String()
}

func readSimpleQueryResult(c *pgClient) queryResult {
	var res queryResult
	for {
		typ, payload, err := c.readMsg()
		if err != nil {
			res.err = &PGError{Code: "08006", Message: err.Error()}
			return res
		}
		switch typ {
		case respRowDescription:
			res.cols = parseRowDescription(payload)
		case respDataRow:
			res.rows = append(res.rows, parseDataRow(payload))
		case respCommandComplete:
			tag, _, _ := readCString(payload, 0)
			res.tag = tag
		case respEmptyQuery:
			res.empty = true
		case respError:
			res.err = parseErrorPayload(payload)
		case respReadyForQuery:
			res.state = payload[0]
			return res
		}
	}
}

func TestPGWire_DisconnectCancelsInFlightSimpleQuery(t *testing.T) {
	setDisconnectWatchdogTimings(t, 25*time.Millisecond, 20*time.Millisecond)

	queryStarted := make(chan struct{})
	unblock := make(chan struct{})
	queryErrCh := make(chan error, 1)

	drv := &disconnectTestDriver{
		onQuery: func(ctx context.Context, query string) (driver.Rows, error) {
			if strings.Contains(strings.ToLower(query), "block_me") {
				close(queryStarted)
				select {
				case <-ctx.Done():
					queryErrCh <- ctx.Err()
					return nil, ctx.Err()
				case <-unblock:
					queryErrCh <- nil
					return &disconnectStaticRows{vals: []string{"unblocked"}}, nil
				}
			}
			return &disconnectStaticRows{vals: []string{"ok"}}, nil
		},
	}
	_, addr := startDisconnectTestServer(t, drv)

	c := dialPG(t, "tcp", addr, false)
	if err := c.writeMsg(msgQuery, append([]byte("SELECT ok FROM block_me"), 0)); err != nil {
		t.Fatalf("write Query: %v", err)
	}
	if err := c.w.Flush(); err != nil {
		t.Fatalf("flush Query: %v", err)
	}

	select {
	case <-queryStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for blocking simple query to start")
	}

	// Abruptly close the client TCP socket without sending Terminate or CancelRequest.
	closeStart := time.Now()
	if err := c.nc.Close(); err != nil {
		t.Fatalf("close client tcp conn: %v", err)
	}

	select {
	case err := <-queryErrCh:
		elapsed := time.Since(closeStart)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled after TCP disconnect, got %v", err)
		}
		if elapsed > 500*time.Millisecond {
			t.Fatalf("disconnect cancellation took too long: %v (want <= 500ms)", elapsed)
		}
	case <-time.After(2 * time.Second):
		close(unblock)
		t.Fatal("timed out waiting for in-flight simple query context cancellation on TCP disconnect")
	}
}

func TestPGWire_DisconnectCancelsInFlightExtendedQuery(t *testing.T) {
	setDisconnectWatchdogTimings(t, 25*time.Millisecond, 20*time.Millisecond)

	queryStarted := make(chan struct{})
	unblock := make(chan struct{})
	queryErrCh := make(chan error, 1)

	drv := &disconnectTestDriver{
		onQuery: func(ctx context.Context, query string) (driver.Rows, error) {
			if strings.Contains(strings.ToLower(query), "block_ext") {
				close(queryStarted)
				select {
				case <-ctx.Done():
					queryErrCh <- ctx.Err()
					return nil, ctx.Err()
				case <-unblock:
					queryErrCh <- nil
					return &disconnectStaticRows{vals: []string{"unblocked"}}, nil
				}
			}
			return &disconnectStaticRows{vals: []string{"ok"}}, nil
		},
	}
	_, addr := startDisconnectTestServer(t, drv)

	c := dialPG(t, "tcp", addr, false)
	c.parseStmt(t, "s_block", "SELECT ok FROM block_ext", nil)
	if err := c.writeMsg(msgBind, buildBindPayload("p_block", "s_block", nil, nil, nil)); err != nil {
		t.Fatalf("write Bind: %v", err)
	}
	if err := c.writeMsg(msgExecute, buildExecutePayload("p_block", 0)); err != nil {
		t.Fatalf("write Execute: %v", err)
	}
	if err := c.writeMsg(msgSync, nil); err != nil {
		t.Fatalf("write Sync: %v", err)
	}
	if err := c.w.Flush(); err != nil {
		t.Fatalf("flush Execute: %v", err)
	}

	select {
	case <-queryStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for blocking extended query to start")
	}

	closeStart := time.Now()
	if err := c.nc.Close(); err != nil {
		t.Fatalf("close client tcp conn: %v", err)
	}

	select {
	case err := <-queryErrCh:
		elapsed := time.Since(closeStart)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled after TCP disconnect on extended Execute, got %v", err)
		}
		if elapsed > 500*time.Millisecond {
			t.Fatalf("extended Execute disconnect cancellation took too long: %v (want <= 500ms)", elapsed)
		}
	case <-time.After(2 * time.Second):
		close(unblock)
		t.Fatal("timed out waiting for in-flight extended query context cancellation on TCP disconnect")
	}
}

func TestPGWire_DisconnectCancelsSuspendedPortalExecute(t *testing.T) {
	setDisconnectWatchdogTimings(t, 25*time.Millisecond, 20*time.Millisecond)

	resumeBlocked := make(chan struct{})
	unblock := make(chan struct{})
	rowErrCh := make(chan error, 1)

	drv := &disconnectTestDriver{
		onQuery: func(ctx context.Context, query string) (driver.Rows, error) {
			if strings.Contains(strings.ToLower(query), "block_portal") {
				return &disconnectBlockingRows{
					ctx:     ctx,
					started: resumeBlocked,
					unblock: unblock,
					doneErr: rowErrCh,
				}, nil
			}
			return &disconnectStaticRows{vals: []string{"ok"}}, nil
		},
	}
	_, addr := startDisconnectTestServer(t, drv)

	c := dialPG(t, "tcp", addr, false)
	if res := c.simpleQuery("BEGIN"); res.err != nil {
		t.Fatalf("BEGIN: %+v", res)
	}
	c.parseStmt(t, "s_port", "SELECT ok FROM block_portal", nil)

	// First Execute with maxRows=1 opens a dedicated portal-scoped rowCtx and suspends after row1.
	if err := c.writeMsg(msgBind, buildBindPayload("p_port", "s_port", nil, nil, nil)); err != nil {
		t.Fatalf("write Bind: %v", err)
	}
	if err := c.writeMsg(msgExecute, buildExecutePayload("p_port", 1)); err != nil {
		t.Fatalf("write Execute(1): %v", err)
	}
	if err := c.writeMsg(msgFlush, nil); err != nil {
		t.Fatalf("write Flush: %v", err)
	}
	if err := c.w.Flush(); err != nil {
		t.Fatalf("flush Execute(1): %v", err)
	}
	gotSuspended := false
	for !gotSuspended {
		typ, _, err := c.readMsg()
		if err != nil {
			t.Fatalf("readMsg before suspend: %v", err)
		}
		if typ == respPortalSuspended {
			gotSuspended = true
		} else if typ == respError {
			t.Fatalf("unexpected error before suspend")
		}
	}

	// Resume portal; second row blocks until rowCtx is canceled.
	if err := c.writeMsg(msgExecute, buildExecutePayload("p_port", 0)); err != nil {
		t.Fatalf("write Execute(0): %v", err)
	}
	if err := c.writeMsg(msgSync, nil); err != nil {
		t.Fatalf("write Sync: %v", err)
	}
	if err := c.w.Flush(); err != nil {
		t.Fatalf("flush Execute(0): %v", err)
	}

	select {
	case <-resumeBlocked:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for resumed portal Execute to block")
	}

	closeStart := time.Now()
	if err := c.nc.Close(); err != nil {
		t.Fatalf("close client tcp conn: %v", err)
	}

	select {
	case err := <-rowErrCh:
		elapsed := time.Since(closeStart)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled on suspended portal rowCtx, got %v", err)
		}
		if elapsed > 500*time.Millisecond {
			t.Fatalf("suspended portal disconnect cancellation took too long: %v (want <= 500ms)", elapsed)
		}
	case <-time.After(2 * time.Second):
		close(unblock)
		t.Fatal("timed out waiting for resumed suspended portal context cancellation on TCP disconnect")
	}
}

func TestPGWire_PipelinedQueriesNotFalselyCanceled(t *testing.T) {
	setDisconnectWatchdogTimings(t, 20*time.Millisecond, 15*time.Millisecond)

	t.Run("SimpleQueryPipeline", func(t *testing.T) {
		slowStarted := make(chan struct{})
		releaseSlow := make(chan struct{})

		drv := &disconnectTestDriver{
			onQuery: func(ctx context.Context, query string) (driver.Rows, error) {
				q := strings.ToLower(query)
				if strings.Contains(q, "slow_pipe") {
					close(slowStarted)
					select {
					case <-ctx.Done():
						return nil, ctx.Err()
					case <-releaseSlow:
						return &disconnectStaticRows{vals: []string{"first"}}, nil
					}
				}
				return &disconnectStaticRows{vals: []string{"second"}}, nil
			},
		}
		_, addr := startDisconnectTestServer(t, drv)

		c := dialPG(t, "tcp", addr, false)
		defer c.close()

		// Send first slow query and wait until it is executing.
		if err := c.writeMsg(msgQuery, append([]byte("SELECT ok FROM slow_pipe"), 0)); err != nil {
			t.Fatalf("write Query 1: %v", err)
		}
		if err := c.w.Flush(); err != nil {
			t.Fatalf("flush Query 1: %v", err)
		}

		select {
		case <-slowStarted:
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for slow_pipe to start")
		}

		// Pipeline a second SimpleQuery on the same TCP connection while Query 1 is still active.
		// Unread bytes sit in the server's socket receive buffer while the watchdog polls!
		if err := c.writeMsg(msgQuery, append([]byte("SELECT ok FROM fast_pipe"), 0)); err != nil {
			t.Fatalf("write Query 2: %v", err)
		}
		if err := c.w.Flush(); err != nil {
			t.Fatalf("flush Query 2: %v", err)
		}

		// Let the disconnect watchdog fire and poll connDisconnected multiple times while
		// Query 2's unread bytes are buffered on the socket.
		time.Sleep(110 * time.Millisecond)
		close(releaseSlow)

		res1 := readSimpleQueryResult(c)
		if res1.err != nil {
			t.Fatalf("pipelined Query 1 was falsely failed/canceled: %+v", res1.err)
		}
		if len(res1.rows) != 1 || string(res1.rows[0][0]) != "first" {
			t.Fatalf("Query 1 rows = %v, want [[first]]", res1.rows)
		}

		res2 := readSimpleQueryResult(c)
		if res2.err != nil {
			t.Fatalf("pipelined Query 2 failed (unread bytes corrupted?): %+v", res2.err)
		}
		if len(res2.rows) != 1 || string(res2.rows[0][0]) != "second" {
			t.Fatalf("Query 2 rows = %v, want [[second]]", res2.rows)
		}
	})

	t.Run("ExtendedQueryPipeline", func(t *testing.T) {
		slowStarted := make(chan struct{})
		releaseSlow := make(chan struct{})

		drv := &disconnectTestDriver{
			onQuery: func(ctx context.Context, query string) (driver.Rows, error) {
				q := strings.ToLower(query)
				if strings.Contains(q, "slow_ext_pipe") {
					close(slowStarted)
					select {
					case <-ctx.Done():
						return nil, ctx.Err()
					case <-releaseSlow:
						return &disconnectStaticRows{vals: []string{"ext1"}}, nil
					}
				}
				return &disconnectStaticRows{vals: []string{"ext2"}}, nil
			},
		}
		_, addr := startDisconnectTestServer(t, drv)

		c := dialPG(t, "tcp", addr, false)
		defer c.close()

		c.parseStmt(t, "s1", "SELECT ok FROM slow_ext_pipe", nil)
		c.parseStmt(t, "s2", "SELECT ok FROM fast_ext_pipe", nil)

		// Pipeline Bind+Execute for s1 followed immediately by Bind+Execute for s2 + Sync.
		if err := c.writeMsg(msgBind, buildBindPayload("p1", "s1", nil, nil, nil)); err != nil {
			t.Fatalf("write Bind p1: %v", err)
		}
		if err := c.writeMsg(msgExecute, buildExecutePayload("p1", 0)); err != nil {
			t.Fatalf("write Execute p1: %v", err)
		}
		if err := c.writeMsg(msgBind, buildBindPayload("p2", "s2", nil, nil, nil)); err != nil {
			t.Fatalf("write Bind p2: %v", err)
		}
		if err := c.writeMsg(msgExecute, buildExecutePayload("p2", 0)); err != nil {
			t.Fatalf("write Execute p2: %v", err)
		}
		if err := c.writeMsg(msgSync, nil); err != nil {
			t.Fatalf("write Sync: %v", err)
		}
		if err := c.w.Flush(); err != nil {
			t.Fatalf("flush extended pipeline: %v", err)
		}

		select {
		case <-slowStarted:
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for slow_ext_pipe to start")
		}

		// Hold Query 1 open across multiple disconnect watchdog polls while s2's Bind/Execute/Sync
		// frames remain buffered on the TCP socket.
		time.Sleep(110 * time.Millisecond)
		close(releaseSlow)

		var gotVals []string
		for {
			typ, payload, err := c.readMsg()
			if err != nil {
				t.Fatalf("readMsg: %v", err)
			}
			switch typ {
			case respDataRow:
				row := parseDataRow(payload)
				if len(row) > 0 {
					gotVals = append(gotVals, string(row[0]))
				}
			case respError:
				t.Fatalf("pipelined extended query falsely errored/canceled: %v", parseErrorPayload(payload))
			case respReadyForQuery:
				if len(gotVals) != 2 || gotVals[0] != "ext1" || gotVals[1] != "ext2" {
					t.Fatalf("extended pipeline values = %v, want [ext1 ext2]", gotVals)
				}
				return
			}
		}
	})
}

func TestPGWire_FastQueriesCleanAndZeroSteadyStateAllocsWithTCP(t *testing.T) {
	setDisconnectWatchdogTimings(t, 250*time.Millisecond, 250*time.Millisecond)

	drv := &disconnectTestDriver{}
	_, addr := startDisconnectTestServer(t, drv)

	c := dialPG(t, "tcp", addr, false)
	defer c.close()

	for i := 0; i < 50; i++ {
		res := c.simpleQuery("SELECT ok FROM fast_q")
		if res.err != nil {
			t.Fatalf("fast query %d failed: %+v", i, res.err)
		}
		if len(res.rows) != 1 || string(res.rows[0][0]) != "ok" {
			t.Fatalf("fast query %d rows = %v, want [[ok]]", i, res.rows)
		}
	}

	// Verify steady-state beginActiveCtxForBatch + endActiveCtx with a real TCPConn
	// allocates 0 bytes/op and never fires the watchdog timer.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()
	clientConn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer clientConn.Close()
	serverConn, err := ln.Accept()
	if err != nil {
		t.Fatalf("accept: %v", err)
	}
	defer serverConn.Close()

	h := w6c2NewTestConnHandler("tcpbenchdb")
	h.nc = serverConn
	defer h.cleanup()

	// Warm once (allocates the single reusable connCancelSlot + reusable *time.Timer).
	ctx0, cancel0 := h.beginActiveCtxForBatch(false)
	h.endActiveCtx(cancel0)
	if ctx0.Err() != nil {
		t.Fatalf("warmup active ctx unexpectedly canceled: %v", ctx0.Err())
	}

	allocs := testing.AllocsPerRun(100, func() {
		ctx, cancel := h.beginActiveCtxForBatch(false)
		if ctx != ctx0 {
			t.Fatal("active ctx was not reused")
		}
		h.endActiveCtx(cancel)
	})
	if allocs != 0 {
		t.Fatalf("steady-state TCP beginActiveCtxForBatch/endActiveCtx allocs = %.1f, want 0", allocs)
	}
	h.disconnectMu.Lock()
	completedGen := h.disconnectCompletedGen
	h.disconnectMu.Unlock()
	if completedGen != 0 {
		t.Fatalf("watchdog timer unexpectedly fired %d times on fast queries", completedGen)
	}
}

func TestPGWire_LongRunningNormalCompletionAndBoundaryRace(t *testing.T) {
	t.Run("RepeatedLongQueriesReuseConnCleanly", func(t *testing.T) {
		setDisconnectWatchdogTimings(t, 15*time.Millisecond, 10*time.Millisecond)

		drv := &disconnectTestDriver{
			onQuery: func(ctx context.Context, _ string) (driver.Rows, error) {
				select {
				case <-ctx.Done():
					return nil, ctx.Err()
				case <-time.After(55 * time.Millisecond):
					return &disconnectStaticRows{vals: []string{"done"}}, nil
				}
			},
		}
		_, addr := startDisconnectTestServer(t, drv)

		c := dialPG(t, "tcp", addr, false)
		defer c.close()

		// Run multiple queries exceeding grace period; each starts and cleanly stops
		// the watchdog goroutine without canceling the reusable slot or leaking goroutines.
		for i := 0; i < 4; i++ {
			res := c.simpleQuery("SELECT ok FROM slow_ok")
			if res.err != nil {
				t.Fatalf("long query %d failed: %+v", i, res.err)
			}
			if len(res.rows) != 1 || string(res.rows[0][0]) != "done" {
				t.Fatalf("long query %d rows = %v, want [[done]]", i, res.rows)
			}
		}
	})

	t.Run("TimerStopBoundaryRaceStress", func(t *testing.T) {
		setDisconnectWatchdogTimings(t, 1*time.Millisecond, 1*time.Millisecond)

		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		defer ln.Close()
		clientConn, err := net.Dial("tcp", ln.Addr().String())
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer clientConn.Close()
		serverConn, err := ln.Accept()
		if err != nil {
			t.Fatalf("accept: %v", err)
		}
		defer serverConn.Close()

		h := w6c2NewTestConnHandler("racedb")
		h.nc = serverConn
		defer h.cleanup()

		var stopCancel atomic.Bool
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stopCancel.Load() {
				h.cancelActiveQuery()
				time.Sleep(300 * time.Microsecond)
			}
		}()

		for i := 0; i < 150; i++ {
			ctx, cancel := h.beginActiveCtxForBatch(i%2 == 1)
			// Exercise both fast-stop (<1ms) and boundary/post-fire (~1-2ms) paths.
			if i%3 == 0 {
				time.Sleep(1500 * time.Microsecond)
			} else if i%3 == 1 {
				time.Sleep(900 * time.Microsecond)
			}
			_ = ctx.Err()
			h.endActiveCtx(cancel)
		}

		stopCancel.Store(true)
		wg.Wait()

		// Confirm a clean live context after the boundary race stress test.
		ctx, cancel := h.beginActiveCtxForBatch(false)
		defer h.endActiveCtx(cancel)
		if ctx.Err() != nil {
			t.Fatalf("post-stress fresh active ctx unexpectedly canceled: %v", ctx.Err())
		}
	})
}
