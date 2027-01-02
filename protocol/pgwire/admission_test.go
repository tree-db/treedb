package pgwire

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"database/sql/driver"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"treedb.dev/query"
	tdbsql "treedb.dev/sql"
)

func startAdmissionTestServer(t *testing.T, drv *disconnectTestDriver, maxConcurrent int) (*Server, string) {
	t.Helper()
	db := stdsql.OpenDB(&disconnectTestConnector{drv: drv})
	srv := New(nil, Config{
		DB:                   db,
		MaxConcurrentQueries: maxConcurrent,
	})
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

func sendCancelRequest(t *testing.T, addr string, pid, secret int32) {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial cancel: %v", err)
	}
	defer func() { _ = conn.Close() }()
	var pkt [16]byte
	binary.BigEndian.PutUint32(pkt[0:4], 16)
	binary.BigEndian.PutUint32(pkt[4:8], CancelRequestCode)
	binary.BigEndian.PutUint32(pkt[8:12], uint32(pid))
	binary.BigEndian.PutUint32(pkt[12:16], uint32(secret))
	if _, err := conn.Write(pkt[:]); err != nil {
		t.Fatalf("write cancel: %v", err)
	}
}

func TestIsLightweightAdmissionBypassSQL(t *testing.T) {
	bypassCases := []string{
		"",
		"   \t\n  ",
		";",
		"; ; ;",
		"-- health check comment only",
		"/* block comment */ ; -- trailing",
		"SELECT 1",
		"SELECT 1;",
		"/* ping */ SELECT 1 ;",
		"-- readiness\nselect 1",
		"SELECT version()",
		"SELECT current_setting('TimeZone')",
		"SELECT current_database(), pg_backend_pid()",
		"SELECT 'from select union'",
		`SELECT 1 AS "from"`,
		"SELECT 1 + 2",
		"BEGIN",
		"BEGIN TRANSACTION",
		"BEGIN ISOLATION LEVEL SERIALIZABLE",
		"START TRANSACTION",
		"START TRANSACTION READ ONLY",
		"COMMIT",
		"COMMIT AND CHAIN",
		"END",
		"ROLLBACK",
		"ROLLBACK TO SAVEPOINT sp1",
		"ABORT",
		"SAVEPOINT sp1",
		"RELEASE SAVEPOINT sp1",
		"RELEASE sp1",
		"SET application_name = 'probe'",
		"SET LOCAL search_path = public",
		"RESET ALL",
		"RESET application_name",
		"SHOW server_version",
		"SHOW transaction isolation level;",
		"DEALLOCATE ALL",
		"DEALLOCATE stmt1",
		"CLOSE ALL",
		"CLOSE cur1",
		"DISCARD ALL",
		"LISTEN events",
		"UNLISTEN *",
		"NOTIFY events, 'ping'",
	}
	for _, q := range bypassCases {
		if !isLightweightAdmissionBypassSQL(q) {
			t.Errorf("isLightweightAdmissionBypassSQL(%q) = false, want true", q)
		}
	}

	admitCases := []string{
		"SELECT * FROM hits",
		"SELECT count(*) FROM hits WHERE WatchID > 0",
		"SELECT (SELECT count(*) FROM hits)",
		"SELECT (SELECT 1)",
		"SELECT 1 UNION SELECT 2",
		"SELECT 1 UNION ALL SELECT 2",
		"SELECT 1 INTERSECT SELECT 1",
		"SELECT 1 EXCEPT SELECT 2",
		"WITH cte AS (SELECT 1) SELECT * FROM cte",
		"VALUES (1), (2)",
		"TABLE hits",
		"INSERT INTO hits (id) VALUES (1)",
		"UPDATE hits SET x = 1",
		"DELETE FROM hits",
		"COPY hits FROM STDIN",
		"COPY hits FROM '/tmp/hits.csv'",
		"CREATE TABLE t2 AS SELECT * FROM hits",
		"CREATE INDEX idx ON hits (id)",
		"EXPLAIN SELECT 1",
		"SELECT pg_sleep(1)",
		"SELECT generate_series(1, 1000000)",
		"SELECT 1 INTO tmp_tbl",
		"SELECT unnest(ARRAY[1, 2, 3])",
		"SELECT 1; SELECT * FROM hits",
		"BEGIN; SELECT * FROM hits",
		"START foo",
		"/* unterminated block comment",
	}
	for _, q := range admitCases {
		if isLightweightAdmissionBypassSQL(q) {
			t.Errorf("isLightweightAdmissionBypassSQL(%q) = true, want false", q)
		}
	}
}

func TestQueryAdmissionGate_Unit(t *testing.T) {
	if g := newQueryAdmissionGate(0); g != nil {
		t.Fatalf("newQueryAdmissionGate(0) = %v, want nil", g)
	}
	if g := newQueryAdmissionGate(-3); g != nil {
		t.Fatalf("newQueryAdmissionGate(-3) = %v, want nil", g)
	}

	// Nil gate is a safe no-op.
	var nilGate *queryAdmissionGate
	if rel, err := nilGate.acquire(context.Background(), "SELECT * FROM hits"); err != nil || rel != nil {
		t.Fatalf("nilGate.acquire = (relNil=%v, err=%v), want (true, nil)", rel == nil, err)
	}

	g := newQueryAdmissionGate(1)
	// Pre-canceled context never acquires even when a slot is free.
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if rel, err := g.acquire(canceledCtx, "SELECT * FROM hits"); !errors.Is(err, context.Canceled) || rel != nil {
		t.Fatalf("pre-canceled acquire = (relNil=%v, err=%v), want (true, context.Canceled)", rel == nil, err)
	}
	if len(g.sem) != 0 {
		t.Fatalf("slot leaked after pre-canceled acquire: len(sem)=%d", len(g.sem))
	}

	// Acquire, verify bypass works while occupied, verify double release is idempotent.
	rel, err := g.acquire(context.Background(), "SELECT * FROM hits")
	if err != nil || rel == nil {
		t.Fatalf("acquire heavy: relNil=%v err=%v", rel == nil, err)
	}
	if bypassRel, bypassErr := g.acquire(context.Background(), "SELECT 1"); bypassErr != nil || bypassRel != nil {
		t.Fatalf("bypass while full = (relNil=%v, err=%v), want (true, nil)", bypassRel == nil, bypassErr)
	}
	rel()
	rel() // idempotent second call must not block or corrupt sem
	if len(g.sem) != 0 {
		t.Fatalf("len(sem)=%d after double release, want 0", len(g.sem))
	}
}

func TestPGWire_AdmissionControl_MaxConcurrent1_QueuesAndProbeBypasses(t *testing.T) {
	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	var firstOnce sync.Once
	var curActive atomic.Int64
	var maxActive atomic.Int64

	recordPeak := func(v int64) {
		for {
			old := maxActive.Load()
			if v <= old || maxActive.CompareAndSwap(old, v) {
				return
			}
		}
	}

	drv := &disconnectTestDriver{
		onQuery: func(ctx context.Context, query string) (driver.Rows, error) {
			if strings.Contains(strings.ToLower(query), "heavy_q") {
				n := curActive.Add(1)
				recordPeak(n)
				defer curActive.Add(-1)
				if strings.Contains(strings.ToLower(query), "heavy_q1") {
					firstOnce.Do(func() { close(firstStarted) })
					select {
					case <-releaseFirst:
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				} else {
					time.Sleep(15 * time.Millisecond)
				}
				return &disconnectStaticRows{vals: []string{"done"}}, nil
			}
			return &disconnectStaticRows{vals: []string{"ok"}}, nil
		},
	}
	_, addr := startAdmissionTestServer(t, drv, 1)

	// Start heavy query #1 occupying the single admission slot.
	c1 := dialPG(t, "tcp", addr, false)
	defer c1.close()
	res1Ch := make(chan queryResult, 1)
	go func() {
		res1Ch <- c1.simpleQuery("SELECT ok FROM heavy_q1")
	}()

	select {
	case <-firstStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for heavy_q1 to enter driver")
	}

	// Queue 3 additional heavy queries on separate connections.
	const queuedCount = 3
	queuedRes := make(chan queryResult, queuedCount)
	var wg sync.WaitGroup
	for i := 0; i < queuedCount; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			c := dialPG(t, "tcp", addr, false)
			defer c.close()
			queuedRes <- c.simpleQuery("SELECT ok FROM heavy_q_queued")
		}(i)
	}

	// While the single slot is held and heavy queries are queued, trivial healthcheck
	// and session/transaction probes MUST bypass the semaphore and finish promptly.
	probeDone := make(chan error, 1)
	go func() {
		probe := dialPG(t, "tcp", addr, false)
		defer probe.close()
		probes := []string{
			"",
			"SELECT 1",
			"SELECT 1;",
			"/* health */ SELECT version()",
			"SHOW server_version",
			"SET application_name = 'healthcheck'",
			"RESET application_name",
			"BEGIN",
			"COMMIT",
			"BEGIN",
			"ROLLBACK",
			"SELECT current_setting('timezone')",
		}
		for _, q := range probes {
			res := probe.simpleQuery(q)
			if res.err != nil {
				probeDone <- errors.New(q + ": " + res.err.Error())
				return
			}
		}
		probeDone <- nil
	}()

	select {
	case err := <-probeDone:
		if err != nil {
			close(releaseFirst)
			t.Fatalf("lightweight probe failed while heavy slot occupied: %v", err)
		}
	case <-time.After(2 * time.Second):
		close(releaseFirst)
		t.Fatal("lightweight probes stalled behind occupied admission slot")
	}

	// Release heavy_q1 and verify all queued queries complete with 0 errors and peak concurrency == 1.
	close(releaseFirst)
	if res1 := <-res1Ch; res1.err != nil || len(res1.rows) != 1 || string(res1.rows[0][0]) != "done" {
		t.Fatalf("heavy_q1 unexpected result: %+v", res1)
	}
	wg.Wait()
	close(queuedRes)
	for res := range queuedRes {
		if res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "done" {
			t.Fatalf("queued heavy query failed: %+v", res)
		}
	}
	if peak := maxActive.Load(); peak != 1 {
		t.Fatalf("peak concurrent heavy queries = %d, want 1", peak)
	}
}

func TestPGWire_AdmissionControl_MaxConcurrent2_SimpleAndExtended(t *testing.T) {
	bothEntered := make(chan struct{})
	releaseHolders := make(chan struct{})
	var holdersEntered atomic.Int64
	var curActive atomic.Int64
	var maxActive atomic.Int64

	recordPeak := func(v int64) {
		for {
			old := maxActive.Load()
			if v <= old || maxActive.CompareAndSwap(old, v) {
				return
			}
		}
	}

	drv := &disconnectTestDriver{
		onQuery: func(ctx context.Context, query string) (driver.Rows, error) {
			if strings.Contains(strings.ToLower(query), "cap2_") {
				n := curActive.Add(1)
				recordPeak(n)
				defer curActive.Add(-1)
				if strings.Contains(strings.ToLower(query), "cap2_hold") {
					if holdersEntered.Add(1) == 2 {
						close(bothEntered)
					}
					select {
					case <-releaseHolders:
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				} else {
					time.Sleep(15 * time.Millisecond)
				}
				return &disconnectStaticRows{vals: []string{"ok2"}}, nil
			}
			return &disconnectStaticRows{vals: []string{"ok"}}, nil
		},
	}
	_, addr := startAdmissionTestServer(t, drv, 2)

	// Fill both slots: one via Simple Query, one via Extended Query.
	holderErrCh := make(chan error, 2)
	go func() {
		c := dialPG(t, "tcp", addr, false)
		defer c.close()
		res := c.simpleQuery("SELECT ok FROM cap2_hold_simple")
		if res.err != nil {
			holderErrCh <- res.err
			return
		}
		holderErrCh <- nil
	}()
	go func() {
		c := dialPG(t, "tcp", addr, false)
		defer c.close()
		c.parseStmt(t, "s_hold", "SELECT ok FROM cap2_hold_ext", nil)
		if err := c.writeMsg(msgBind, buildBindPayload("p_hold", "s_hold", nil, nil, nil)); err != nil {
			holderErrCh <- err
			return
		}
		if err := c.writeMsg(msgExecute, buildExecutePayload("p_hold", 0)); err != nil {
			holderErrCh <- err
			return
		}
		if err := c.writeMsg(msgSync, nil); err != nil {
			holderErrCh <- err
			return
		}
		if err := c.w.Flush(); err != nil {
			holderErrCh <- err
			return
		}
		res := readSimpleQueryResult(c)
		if res.err != nil {
			holderErrCh <- res.err
			return
		}
		holderErrCh <- nil
	}()

	select {
	case <-bothEntered:
	case <-time.After(3 * time.Second):
		close(releaseHolders)
		t.Fatal("timed out waiting for 2 concurrent queries to fill both slots")
	}

	// Queue 4 more queries (2 simple, 2 extended).
	const waiters = 4
	waiterErrCh := make(chan error, waiters)
	var wg sync.WaitGroup
	for i := 0; i < waiters; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			c := dialPG(t, "tcp", addr, false)
			defer c.close()
			if idx%2 == 0 {
				res := c.simpleQuery("SELECT ok FROM cap2_wait_simple")
				if res.err != nil {
					waiterErrCh <- res.err
					return
				}
				waiterErrCh <- nil
				return
			}
			c.parseStmt(t, "s_wait", "SELECT ok FROM cap2_wait_ext", nil)
			if err := c.writeMsg(msgBind, buildBindPayload("p_wait", "s_wait", nil, nil, nil)); err != nil {
				waiterErrCh <- err
				return
			}
			if err := c.writeMsg(msgExecute, buildExecutePayload("p_wait", 0)); err != nil {
				waiterErrCh <- err
				return
			}
			if err := c.writeMsg(msgSync, nil); err != nil {
				waiterErrCh <- err
				return
			}
			if err := c.w.Flush(); err != nil {
				waiterErrCh <- err
				return
			}
			if res := readSimpleQueryResult(c); res.err != nil {
				waiterErrCh <- res.err
				return
			}
			waiterErrCh <- nil
		}(i)
	}

	// Probe via extended query (`SELECT 1` and `SELECT current_setting('timezone')`) must bypass while both slots are full.
	probe := dialPG(t, "tcp", addr, false)
	defer probe.close()
	for _, q := range []string{"SELECT 1", "SHOW server_version"} {
		res := probe.simpleQuery(q)
		if res.err != nil {
			close(releaseHolders)
			t.Fatalf("probe %q failed while slots full: %v", q, res.err)
		}
	}

	close(releaseHolders)
	for i := 0; i < 2; i++ {
		if err := <-holderErrCh; err != nil {
			t.Fatalf("holder query failed: %v", err)
		}
	}
	wg.Wait()
	close(waiterErrCh)
	for err := range waiterErrCh {
		if err != nil {
			t.Fatalf("queued query failed: %v", err)
		}
	}
	if peak := maxActive.Load(); peak != 2 {
		t.Fatalf("peak concurrent heavy queries = %d, want 2", peak)
	}
}

func TestPGWire_AdmissionControl_CancelRequestWhileQueued(t *testing.T) {
	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	var waiterEnteredDriver atomic.Bool

	drv := &disconnectTestDriver{
		onQuery: func(ctx context.Context, query string) (driver.Rows, error) {
			low := strings.ToLower(query)
			if strings.Contains(low, "hold_slot") {
				close(firstStarted)
				select {
				case <-releaseFirst:
					return &disconnectStaticRows{vals: []string{"held"}}, nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			if strings.Contains(low, "queued_canceled") {
				waiterEnteredDriver.Store(true)
			}
			return &disconnectStaticRows{vals: []string{"ok"}}, nil
		},
	}
	srv, addr := startAdmissionTestServer(t, drv, 1)

	holder := dialPG(t, "tcp", addr, false)
	defer holder.close()
	holderResCh := make(chan queryResult, 1)
	go func() {
		holderResCh <- holder.simpleQuery("SELECT ok FROM hold_slot")
	}()
	select {
	case <-firstStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for hold_slot")
	}

	// Start queued query on client B.
	waiter := dialPG(t, "tcp", addr, false)
	defer waiter.close()
	waiterResCh := make(chan queryResult, 1)
	go func() {
		waiterResCh <- waiter.simpleQuery("SELECT ok FROM queued_canceled")
	}()

	// Wait until waiter's activeCancel is registered on the server backend.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		srv.mu.Lock()
		h := srv.backends[backendKey{pid: waiter.pid, secret: waiter.secret}]
		srv.mu.Unlock()
		if h != nil {
			h.activeMu.Lock()
			armed := h.activeCancel != nil
			h.activeMu.Unlock()
			if armed {
				break
			}
		}
		time.Sleep(5 * time.Millisecond)
	}

	sendCancelRequest(t, addr, waiter.pid, waiter.secret)

	select {
	case res := <-waiterResCh:
		if res.err == nil || res.err.Code != SQLStateQueryCanceled {
			close(releaseFirst)
			t.Fatalf("expected 57014 query_canceled for queued query, got %+v", res)
		}
	case <-time.After(2 * time.Second):
		close(releaseFirst)
		t.Fatal("timed out waiting for CancelRequest to unblock queued query")
	}
	if waiterEnteredDriver.Load() {
		close(releaseFirst)
		t.Fatal("canceled queued query unexpectedly entered driver")
	}

	// Release holder and verify no slot was leaked (waiter connection is still healthy and can run a heavy query).
	close(releaseFirst)
	if res := <-holderResCh; res.err != nil {
		t.Fatalf("holder failed: %+v", res)
	}
	if res := waiter.simpleQuery("SELECT ok FROM after_cancel"); res.err != nil {
		t.Fatalf("subsequent query after cancel failed: %+v", res)
	}
	if len(srv.admission.sem) != 0 {
		t.Fatalf("admission slot leaked after cancel: len(sem)=%d", len(srv.admission.sem))
	}
}

func TestPGWire_AdmissionControl_DisconnectWhileQueued(t *testing.T) {
	setDisconnectWatchdogTimings(t, 25*time.Millisecond, 20*time.Millisecond)

	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	var waiterEnteredDriver atomic.Bool

	drv := &disconnectTestDriver{
		onQuery: func(ctx context.Context, query string) (driver.Rows, error) {
			low := strings.ToLower(query)
			if strings.Contains(low, "hold_disconnect") {
				close(firstStarted)
				select {
				case <-releaseFirst:
					return &disconnectStaticRows{vals: []string{"held"}}, nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			if strings.Contains(low, "queued_disconnect") {
				waiterEnteredDriver.Store(true)
			}
			return &disconnectStaticRows{vals: []string{"ok"}}, nil
		},
	}
	srv, addr := startAdmissionTestServer(t, drv, 1)

	holder := dialPG(t, "tcp", addr, false)
	defer holder.close()
	holderResCh := make(chan queryResult, 1)
	go func() {
		holderResCh <- holder.simpleQuery("SELECT ok FROM hold_disconnect")
	}()
	select {
	case <-firstStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for hold_disconnect")
	}

	// Send queued query on waiter, wait until backend registers activeCtx, then abruptly close TCP conn.
	waiter := dialPG(t, "tcp", addr, false)
	waiterKey := backendKey{pid: waiter.pid, secret: waiter.secret}
	if err := waiter.writeMsg(msgQuery, append([]byte("SELECT ok FROM queued_disconnect"), 0)); err != nil {
		close(releaseFirst)
		t.Fatalf("write Query: %v", err)
	}
	if err := waiter.w.Flush(); err != nil {
		close(releaseFirst)
		t.Fatalf("flush Query: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		srv.mu.Lock()
		h := srv.backends[waiterKey]
		srv.mu.Unlock()
		if h != nil {
			h.activeMu.Lock()
			armed := h.activeCancel != nil
			h.activeMu.Unlock()
			if armed {
				break
			}
		}
		time.Sleep(5 * time.Millisecond)
	}

	_ = waiter.nc.Close()

	// Wait for the disconnected queued backend to exit cleanly while holder STILL holds the only slot.
	exitDeadline := time.Now().Add(2 * time.Second)
	exited := false
	for time.Now().Before(exitDeadline) {
		srv.mu.Lock()
		_, exists := srv.backends[waiterKey]
		srv.mu.Unlock()
		if !exists {
			exited = true
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !exited {
		close(releaseFirst)
		t.Fatal("disconnected queued client did not unblock and exit while slot was held")
	}
	if waiterEnteredDriver.Load() {
		close(releaseFirst)
		t.Fatal("disconnected queued query unexpectedly entered driver")
	}

	// Release holder and verify slots are completely clean.
	close(releaseFirst)
	if res := <-holderResCh; res.err != nil {
		t.Fatalf("holder failed: %+v", res)
	}
	after := dialPG(t, "tcp", addr, false)
	defer after.close()
	if res := after.simpleQuery("SELECT ok FROM after_disconnect"); res.err != nil {
		t.Fatalf("query after disconnected waiter failed: %+v", res)
	}
	if len(srv.admission.sem) != 0 {
		t.Fatalf("admission slot leaked after disconnect: len(sem)=%d", len(srv.admission.sem))
	}
}

func TestPGWire_AdmissionControl_SuspendedPortalReleasesSlot(t *testing.T) {
	drv := &disconnectTestDriver{
		onQuery: func(ctx context.Context, query string) (driver.Rows, error) {
			if strings.Contains(strings.ToLower(query), "two_rows") {
				return &disconnectStaticRows{vals: []string{"r1", "r2"}}, nil
			}
			return &disconnectStaticRows{vals: []string{"other"}}, nil
		},
	}
	srv, addr := startAdmissionTestServer(t, drv, 1)

	c1 := dialPG(t, "tcp", addr, false)
	defer c1.close()
	c1.parseStmt(t, "s_two", "SELECT ok FROM two_rows", nil)
	if err := c1.writeMsg(msgBind, buildBindPayload("p_two", "s_two", nil, nil, nil)); err != nil {
		t.Fatalf("Bind: %v", err)
	}
	if err := c1.writeMsg(msgExecute, buildExecutePayload("p_two", 1)); err != nil {
		t.Fatalf("Execute(1): %v", err)
	}
	if err := c1.writeMsg(msgFlush, nil); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if err := c1.w.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}

	gotSuspended := false
	for !gotSuspended {
		typ, _, err := c1.readMsg()
		if err != nil {
			t.Fatalf("readMsg: %v", err)
		}
		if typ == respPortalSuspended {
			gotSuspended = true
		} else if typ == respError {
			t.Fatal("unexpected error before PortalSuspended")
		}
	}

	// While c1's portal is suspended (idle), c2 MUST be able to execute a heavy query immediately.
	c2 := dialPG(t, "tcp", addr, false)
	defer c2.close()
	doneC2 := make(chan queryResult, 1)
	go func() {
		doneC2 <- c2.simpleQuery("SELECT ok FROM other_table")
	}()
	select {
	case res := <-doneC2:
		if res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "other" {
			t.Fatalf("c2 query while c1 portal suspended failed: %+v", res)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("c2 deadlocked on admission slot held across suspended portal idle time")
	}

	// Now resume c1's suspended portal to completion.
	if err := c1.writeMsg(msgExecute, buildExecutePayload("p_two", 0)); err != nil {
		t.Fatalf("Execute(0): %v", err)
	}
	if err := c1.writeMsg(msgSync, nil); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if err := c1.w.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	if res := readSimpleQueryResult(c1); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "r2" {
		t.Fatalf("resumed portal unexpected result: %+v", res)
	}
	if len(srv.admission.sem) != 0 {
		t.Fatalf("admission slot leaked after suspended portal: len(sem)=%d", len(srv.admission.sem))
	}
}

func TestPGWire_AdmissionControl_ServerCloseUnblocksQueued(t *testing.T) {
	firstStarted := make(chan struct{})
	var waiterEnteredDriver atomic.Bool

	drv := &disconnectTestDriver{
		onQuery: func(ctx context.Context, query string) (driver.Rows, error) {
			low := strings.ToLower(query)
			if strings.Contains(low, "hold_close") {
				close(firstStarted)
				<-ctx.Done()
				return nil, ctx.Err()
			}
			if strings.Contains(low, "wait_close") {
				waiterEnteredDriver.Store(true)
			}
			return &disconnectStaticRows{vals: []string{"ok"}}, nil
		},
	}

	db := stdsql.OpenDB(&disconnectTestConnector{drv: drv})
	defer func() { _ = db.Close() }()
	srv := New(nil, Config{
		DB:                   db,
		MaxConcurrentQueries: 1,
	})
	ln, err := srv.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- srv.Serve(ln)
	}()

	addr := ln.Addr().String()
	var clientWG sync.WaitGroup
	holder := dialPG(t, "tcp", addr, false)
	defer func() {
		clientWG.Wait()
		holder.close()
	}()
	clientWG.Add(1)
	go func() {
		defer clientWG.Done()
		_ = holder.simpleQuery("SELECT ok FROM hold_close")
	}()
	select {
	case <-firstStarted:
	case <-time.After(3 * time.Second):
		_ = srv.Close()
		t.Fatal("timed out waiting for hold_close")
	}

	waiter := dialPG(t, "tcp", addr, false)
	defer func() {
		clientWG.Wait()
		waiter.close()
	}()
	waiterKey := backendKey{pid: waiter.pid, secret: waiter.secret}
	clientWG.Add(1)
	go func() {
		defer clientWG.Done()
		_ = waiter.simpleQuery("SELECT ok FROM wait_close")
	}()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		srv.mu.Lock()
		h := srv.backends[waiterKey]
		srv.mu.Unlock()
		if h != nil {
			h.activeMu.Lock()
			armed := h.activeCancel != nil
			h.activeMu.Unlock()
			if armed {
				break
			}
		}
		time.Sleep(5 * time.Millisecond)
	}

	closeDone := make(chan error, 1)
	go func() {
		closeDone <- srv.Close()
	}()
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("srv.Close returned error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("srv.Close hung with queued admission waiter")
	}
	<-serveDone
	if waiterEnteredDriver.Load() {
		t.Fatal("queued waiter unexpectedly entered driver during Server.Close")
	}
}

func TestPGWire_AdmissionControl_ExplicitTxBypassesGateNoRowLockDeadlock(t *testing.T) {
	env := startNativeTestServer(t, Config{MaxConcurrentQueries: 1})

	sessA := dialPG(t, "tcp", env.addr, false)
	defer sessA.close()
	sessB := dialPG(t, "tcp", env.addr, false)

	for _, q := range []string{
		`CREATE TABLE jobs (id BIGINT PRIMARY KEY, status TEXT, val BIGINT) ENGINE=row`,
		`INSERT INTO jobs (id, status, val) VALUES (1, 'pending', 10)`,
	} {
		if res := sessA.simpleQuery(q); res.err != nil {
			sessB.close()
			t.Fatalf("setup %q: %+v", q, res)
		}
	}

	// Prepare Session B's autocommit UPDATE before Session A locks row 1.
	// Using a non-PK predicate over Extended Query enters ensureImplicitDMLTx
	// (implicit READ COMMITTED tx, NOT an explicit tx), so Session B acquires
	// the sole admission permit and then blocks waiting on Session A's row lock.
	sessB.parseStmt(t, "s_upd", `UPDATE jobs SET val = 20 WHERE status = 'pending'`, nil)

	// Session A starts an explicit transaction and acquires the row lock on id=1.
	if res := sessA.simpleQuery(`BEGIN`); res.err != nil {
		sessB.close()
		t.Fatalf("sessA BEGIN: %+v", res)
	}
	if res := sessA.simpleQuery(`SELECT id FROM jobs WHERE id = 1 FOR UPDATE`); res.err != nil {
		sessB.close()
		t.Fatalf("sessA FOR UPDATE: %+v", res)
	}

	sessBDone := make(chan queryResult, 1)
	sessBExited := make(chan struct{})
	go func() {
		defer close(sessBExited)
		if err := sessB.writeMsg(msgBind, buildBindPayload("p_upd", "s_upd", nil, nil, nil)); err != nil {
			sessBDone <- queryResult{err: &PGError{Code: "08006", Message: err.Error()}}
			return
		}
		if err := sessB.writeMsg(msgExecute, buildExecutePayload("p_upd", 0)); err != nil {
			sessBDone <- queryResult{err: &PGError{Code: "08006", Message: err.Error()}}
			return
		}
		if err := sessB.writeMsg(msgSync, nil); err != nil {
			sessBDone <- queryResult{err: &PGError{Code: "08006", Message: err.Error()}}
			return
		}
		if err := sessB.w.Flush(); err != nil {
			sessBDone <- queryResult{err: &PGError{Code: "08006", Message: err.Error()}}
			return
		}
		sessBDone <- readSimpleQueryResult(sessB)
	}()
	defer func() {
		select {
		case <-sessBExited:
		case <-time.After(3 * time.Second):
			_ = sessB.nc.Close()
			<-sessBExited
		}
		sessB.close()
	}()

	// Wait until Session B holds the sole admission permit and verify it stays
	// blocked waiting on Session A's row lock.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if len(env.srv.admission.sem) == 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if len(env.srv.admission.sem) != 1 {
		t.Fatalf("expected Session B to hold the sole admission permit while waiting on row lock, len(sem)=%d", len(env.srv.admission.sem))
	}
	select {
	case resB := <-sessBDone:
		t.Fatalf("Session B returned prematurely while Session A held FOR UPDATE lock: %+v", resB)
	case <-time.After(40 * time.Millisecond):
	}

	// Session A runs a follow-up UPDATE and COMMIT inside its explicit transaction.
	// Without explicit-tx admission bypass, this would deadlock against Session B.
	sessADone := make(chan error, 1)
	go func() {
		if res := sessA.simpleQuery(`UPDATE jobs SET val = 15 WHERE id = 1`); res.err != nil {
			sessADone <- res.err
			return
		}
		if res := sessA.simpleQuery(`COMMIT`); res.err != nil {
			sessADone <- res.err
			return
		}
		sessADone <- nil
	}()

	select {
	case err := <-sessADone:
		if err != nil {
			t.Fatalf("Session A UPDATE+COMMIT failed: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("deadlock: Session A UPDATE+COMMIT blocked on admission permit held by Session B waiting for Session A's row lock")
	}

	select {
	case resB := <-sessBDone:
		if resB.err != nil {
			t.Fatalf("Session B UPDATE failed after Session A COMMIT: %+v", resB)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for Session B UPDATE after Session A COMMIT")
	}

	res := sessA.simpleQuery(`SELECT val FROM jobs WHERE id = 1`)
	if res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "20" {
		t.Fatalf("unexpected final row value after both updates: %+v", res)
	}
	if len(env.srv.admission.sem) != 0 {
		t.Fatalf("admission slot leaked: len(sem)=%d", len(env.srv.admission.sem))
	}
}

func TestPGWire_AdmissionControl_PipelineFlushesBeforeWait(t *testing.T) {
	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})

	drv := &disconnectTestDriver{
		onQuery: func(ctx context.Context, query string) (driver.Rows, error) {
			low := strings.ToLower(query)
			if strings.Contains(low, "pipe_hold") {
				close(firstStarted)
				select {
				case <-releaseFirst:
					return &disconnectStaticRows{vals: []string{"held"}}, nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			return &disconnectStaticRows{vals: []string{"pipe_ok"}}, nil
		},
	}
	_, addr := startAdmissionTestServer(t, drv, 1)

	holder := dialPG(t, "tcp", addr, false)
	defer holder.close()
	holderResCh := make(chan queryResult, 1)
	go func() {
		holderResCh <- holder.simpleQuery("SELECT ok FROM pipe_hold")
	}()
	select {
	case <-firstStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for pipe_hold")
	}

	// Pipeline two Simple Query messages in a single TCP flush:
	// 1) lightweight SELECT 1 (buffered by flushIfPipelineDrained while msg 2 is already in wc.r)
	// 2) heavy SELECT ok FROM pipe_wait (must flush msg 1's buffered reply BEFORE blocking on admission)
	pipe := dialPG(t, "tcp", addr, false)
	defer pipe.close()
	if err := pipe.writeMsg(msgQuery, append([]byte("SELECT 1"), 0)); err != nil {
		close(releaseFirst)
		t.Fatalf("write pipelined msg 1: %v", err)
	}
	if err := pipe.writeMsg(msgQuery, append([]byte("SELECT ok FROM pipe_wait"), 0)); err != nil {
		close(releaseFirst)
		t.Fatalf("write pipelined msg 2: %v", err)
	}
	if err := pipe.w.Flush(); err != nil {
		close(releaseFirst)
		t.Fatalf("flush pipelined messages: %v", err)
	}

	// First reply MUST arrive promptly even while holder still holds the sole permit.
	res1Ch := make(chan queryResult, 1)
	go func() {
		res1Ch <- readSimpleQueryResult(pipe)
	}()
	select {
	case res1 := <-res1Ch:
		if res1.err != nil || len(res1.rows) != 1 || string(res1.rows[0][0]) != "1" {
			close(releaseFirst)
			t.Fatalf("unexpected pipelined reply 1: %+v", res1)
		}
	case <-time.After(2 * time.Second):
		close(releaseFirst)
		t.Fatal("pipelined SELECT 1 reply was not flushed before second query blocked on admission")
	}

	// Release holder and confirm the second pipelined reply arrives cleanly.
	close(releaseFirst)
	if res := <-holderResCh; res.err != nil {
		t.Fatalf("holder failed: %+v", res)
	}
	if res2 := readSimpleQueryResult(pipe); res2.err != nil || len(res2.rows) != 1 || string(res2.rows[0][0]) != "pipe_ok" {
		t.Fatalf("unexpected pipelined reply 2: %+v", res2)
	}
}

func TestPGWire_AdmissionControl_ImplicitTxContinuationBeforeSyncNoDeadlock(t *testing.T) {
	env := startNativeTestServer(t, Config{MaxConcurrentQueries: 1})

	sessA := dialPG(t, "tcp", env.addr, false)
	defer sessA.close()
	sessB := dialPG(t, "tcp", env.addr, false)

	for _, q := range []string{
		`CREATE TABLE jobs (id BIGINT PRIMARY KEY, status TEXT, val BIGINT) ENGINE=row`,
		`INSERT INTO jobs (id, status, val) VALUES (1, 'pending', 10)`,
	} {
		if res := sessA.simpleQuery(q); res.err != nil {
			sessB.close()
			t.Fatalf("setup %q: %+v", q, res)
		}
	}

	// Prepare statements before starting the implicit extended-protocol cycle.
	sessA.parseStmt(t, "a_upd", `UPDATE jobs SET val = 15 WHERE status = 'pending'`, nil)
	sessA.parseStmt(t, "a_sel", `SELECT val FROM jobs WHERE id = 1`, nil)
	sessB.parseStmt(t, "b_upd", `UPDATE jobs SET val = 20 WHERE status = 'pending'`, nil)

	// Session A runs an extended-protocol UPDATE with Flush (NO Sync yet):
	// starts an implicit READ COMMITTED transaction holding the row lock on id=1
	// until Sync, while releasing the admission permit at the end of Execute.
	if err := sessA.writeMsg(msgBind, buildBindPayload("pa_upd", "a_upd", nil, nil, nil)); err != nil {
		sessB.close()
		t.Fatalf("sessA Bind a_upd: %v", err)
	}
	if err := sessA.writeMsg(msgExecute, buildExecutePayload("pa_upd", 0)); err != nil {
		sessB.close()
		t.Fatalf("sessA Execute a_upd: %v", err)
	}
	if err := sessA.writeMsg(msgFlush, nil); err != nil {
		sessB.close()
		t.Fatalf("sessA Flush a_upd: %v", err)
	}
	if err := sessA.w.Flush(); err != nil {
		sessB.close()
		t.Fatalf("sessA wire Flush: %v", err)
	}
	for {
		typ, payload, err := sessA.readMsg()
		if err != nil {
			sessB.close()
			t.Fatalf("sessA readMsg a_upd: %v", err)
		}
		if typ == respError {
			sessB.close()
			t.Fatalf("sessA a_upd error: %+v", parseErrorPayload(payload))
		}
		if typ == respCommandComplete {
			break
		}
	}

	// Session B starts a conflicting autocommit UPDATE: acquires the sole
	// admission permit and blocks waiting on Session A's implicit-tx row lock.
	sessBDone := make(chan queryResult, 1)
	sessBExited := make(chan struct{})
	go func() {
		defer close(sessBExited)
		if err := sessB.writeMsg(msgBind, buildBindPayload("pb_upd", "b_upd", nil, nil, nil)); err != nil {
			sessBDone <- queryResult{err: &PGError{Code: "08006", Message: err.Error()}}
			return
		}
		if err := sessB.writeMsg(msgExecute, buildExecutePayload("pb_upd", 0)); err != nil {
			sessBDone <- queryResult{err: &PGError{Code: "08006", Message: err.Error()}}
			return
		}
		if err := sessB.writeMsg(msgSync, nil); err != nil {
			sessBDone <- queryResult{err: &PGError{Code: "08006", Message: err.Error()}}
			return
		}
		if err := sessB.w.Flush(); err != nil {
			sessBDone <- queryResult{err: &PGError{Code: "08006", Message: err.Error()}}
			return
		}
		sessBDone <- readSimpleQueryResult(sessB)
	}()
	defer func() {
		select {
		case <-sessBExited:
		case <-time.After(3 * time.Second):
			_ = sessB.nc.Close()
			<-sessBExited
		}
		sessB.close()
	}()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if len(env.srv.admission.sem) == 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if len(env.srv.admission.sem) != 1 {
		t.Fatalf("expected Session B to hold the sole admission permit, len(sem)=%d", len(env.srv.admission.sem))
	}
	select {
	case resB := <-sessBDone:
		t.Fatalf("Session B returned prematurely while Session A held implicit-tx row lock: %+v", resB)
	case <-time.After(40 * time.Millisecond):
	}

	// Session A continues its pre-Sync pipeline with a heavy SELECT and Sync.
	// Because c.hasAnyTx() is true, Session A bypasses the admission gate and
	// finishes + commits its implicit tx without deadlocking against Session B.
	sessADone := make(chan queryResult, 1)
	go func() {
		if err := sessA.writeMsg(msgBind, buildBindPayload("pa_sel", "a_sel", nil, nil, nil)); err != nil {
			sessADone <- queryResult{err: &PGError{Code: "08006", Message: err.Error()}}
			return
		}
		if err := sessA.writeMsg(msgExecute, buildExecutePayload("pa_sel", 0)); err != nil {
			sessADone <- queryResult{err: &PGError{Code: "08006", Message: err.Error()}}
			return
		}
		if err := sessA.writeMsg(msgSync, nil); err != nil {
			sessADone <- queryResult{err: &PGError{Code: "08006", Message: err.Error()}}
			return
		}
		if err := sessA.w.Flush(); err != nil {
			sessADone <- queryResult{err: &PGError{Code: "08006", Message: err.Error()}}
			return
		}
		sessADone <- readSimpleQueryResult(sessA)
	}()

	select {
	case resA := <-sessADone:
		if resA.err != nil || len(resA.rows) != 1 || string(resA.rows[0][0]) != "15" {
			t.Fatalf("Session A continuation failed: %+v", resA)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("deadlock: Session A implicit-tx continuation before Sync blocked on admission permit held by Session B")
	}

	select {
	case resB := <-sessBDone:
		if resB.err != nil {
			t.Fatalf("Session B UPDATE failed after Session A Sync: %+v", resB)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for Session B UPDATE after Session A Sync")
	}

	res := sessA.simpleQuery(`SELECT val FROM jobs WHERE id = 1`)
	if res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "20" {
		t.Fatalf("unexpected final row value: %+v", res)
	}
	if len(env.srv.admission.sem) != 0 {
		t.Fatalf("admission slot leaked: len(sem)=%d", len(env.srv.admission.sem))
	}
}

func TestPGWire_AdmissionControl_XactAdvisoryLockContinuationBeforeSyncNoDeadlock(t *testing.T) {
	env := startNativeTestServer(t, Config{MaxConcurrentQueries: 1})

	sessA := dialPG(t, "tcp", env.addr, false)
	defer sessA.close()
	sessB := dialPG(t, "tcp", env.addr, false)

	for _, q := range []string{
		`CREATE TABLE adv_tbl (id BIGINT PRIMARY KEY, val BIGINT) ENGINE=row`,
		`INSERT INTO adv_tbl (id, val) VALUES (1, 42)`,
	} {
		if res := sessA.simpleQuery(q); res.err != nil {
			sessB.close()
			t.Fatalf("setup %q: %+v", q, res)
		}
	}

	sessA.parseStmt(t, "a_lock", `SELECT pg_advisory_xact_lock(2054)`, nil)
	sessA.parseStmt(t, "a_read", `SELECT val FROM adv_tbl WHERE id = 1`, nil)

	// Session A acquires a transaction-scoped advisory lock in an implicit
	// extended-protocol cycle with Flush (NO Sync yet -> lock held until Sync).
	if err := sessA.writeMsg(msgBind, buildBindPayload("pa_lock", "a_lock", nil, nil, nil)); err != nil {
		sessB.close()
		t.Fatalf("sessA Bind a_lock: %v", err)
	}
	if err := sessA.writeMsg(msgExecute, buildExecutePayload("pa_lock", 0)); err != nil {
		sessB.close()
		t.Fatalf("sessA Execute a_lock: %v", err)
	}
	if err := sessA.writeMsg(msgFlush, nil); err != nil {
		sessB.close()
		t.Fatalf("sessA Flush a_lock: %v", err)
	}
	if err := sessA.w.Flush(); err != nil {
		sessB.close()
		t.Fatalf("sessA wire Flush: %v", err)
	}
	for {
		typ, payload, err := sessA.readMsg()
		if err != nil {
			sessB.close()
			t.Fatalf("sessA readMsg a_lock: %v", err)
		}
		if typ == respError {
			sessB.close()
			t.Fatalf("sessA a_lock error: %+v", parseErrorPayload(payload))
		}
		if typ == respCommandComplete {
			break
		}
	}

	// Session B runs a heavy query (has FROM, so it acquires the sole admission
	// permit) that blocks waiting on Session A's xact advisory lock 2054.
	sessBDone := make(chan queryResult, 1)
	sessBExited := make(chan struct{})
	go func() {
		defer close(sessBExited)
		sessBDone <- sessB.simpleQuery(`SELECT id, pg_advisory_xact_lock(2054) FROM adv_tbl WHERE id = 1`)
	}()
	defer func() {
		select {
		case <-sessBExited:
		case <-time.After(3 * time.Second):
			_ = sessB.nc.Close()
			<-sessBExited
		}
		sessB.close()
	}()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if len(env.srv.admission.sem) == 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if len(env.srv.admission.sem) != 1 {
		t.Fatalf("expected Session B to hold the sole admission permit while waiting on xact advisory lock, len(sem)=%d", len(env.srv.admission.sem))
	}
	select {
	case resB := <-sessBDone:
		t.Fatalf("Session B returned prematurely while Session A held xact advisory lock: %+v", resB)
	case <-time.After(40 * time.Millisecond):
	}

	// Session A continues its pre-Sync pipeline with a heavy SELECT and Sync.
	// Because c.hasXactAdvisoryLocks() is true, Session A bypasses the admission
	// gate, reads val=42, and Sync releases xact advisory lock 2054 for Session B.
	sessADone := make(chan queryResult, 1)
	go func() {
		if err := sessA.writeMsg(msgBind, buildBindPayload("pa_read", "a_read", nil, nil, nil)); err != nil {
			sessADone <- queryResult{err: &PGError{Code: "08006", Message: err.Error()}}
			return
		}
		if err := sessA.writeMsg(msgExecute, buildExecutePayload("pa_read", 0)); err != nil {
			sessADone <- queryResult{err: &PGError{Code: "08006", Message: err.Error()}}
			return
		}
		if err := sessA.writeMsg(msgSync, nil); err != nil {
			sessADone <- queryResult{err: &PGError{Code: "08006", Message: err.Error()}}
			return
		}
		if err := sessA.w.Flush(); err != nil {
			sessADone <- queryResult{err: &PGError{Code: "08006", Message: err.Error()}}
			return
		}
		sessADone <- readSimpleQueryResult(sessA)
	}()

	select {
	case resA := <-sessADone:
		if resA.err != nil || len(resA.rows) != 1 || string(resA.rows[0][0]) != "42" {
			t.Fatalf("Session A xact-advisory continuation failed: %+v", resA)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("deadlock: Session A xact-advisory continuation before Sync blocked on admission permit held by Session B")
	}

	select {
	case resB := <-sessBDone:
		if resB.err != nil || len(resB.rows) != 1 || string(resB.rows[0][0]) != "1" {
			t.Fatalf("Session B failed after Session A Sync released xact advisory lock: %+v", resB)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for Session B after Session A Sync")
	}
	if len(env.srv.admission.sem) != 0 {
		t.Fatalf("admission slot leaked: len(sem)=%d", len(env.srv.admission.sem))
	}
}

func TestPGWire_AdmissionControl_SessionAdvisoryLockNoDeadlock(t *testing.T) {
	env := startNativeTestServer(t, Config{MaxConcurrentQueries: 1})

	sessA := dialPG(t, "tcp", env.addr, false)
	defer sessA.close()
	sessB := dialPG(t, "tcp", env.addr, false)

	for _, q := range []string{
		`CREATE TABLE adv_sess_tbl (id BIGINT PRIMARY KEY, val BIGINT) ENGINE=row`,
		`INSERT INTO adv_sess_tbl (id, val) VALUES (1, 99)`,
	} {
		if res := sessA.simpleQuery(q); res.err != nil {
			sessB.close()
			t.Fatalf("setup %q: %+v", q, res)
		}
	}

	// Session A acquires a session-scoped advisory lock (held across idle time
	// until explicitly unlocked or disconnected).
	if res := sessA.simpleQuery(`SELECT pg_advisory_lock(99)`); res.err != nil {
		sessB.close()
		t.Fatalf("sessA pg_advisory_lock(99): %+v", res)
	}

	// Session B runs a table-backed SELECT waiting on pg_advisory_lock(99):
	// takes the sole admission permit and blocks on Session A's advisory lock.
	sessBDone := make(chan queryResult, 1)
	sessBExited := make(chan struct{})
	go func() {
		defer close(sessBExited)
		sessBDone <- sessB.simpleQuery(`SELECT id, pg_advisory_lock(99) FROM adv_sess_tbl WHERE id = 1`)
	}()
	defer func() {
		select {
		case <-sessBExited:
		case <-time.After(3 * time.Second):
			_ = sessB.nc.Close()
			<-sessBExited
		}
		sessB.close()
	}()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if len(env.srv.admission.sem) == 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if len(env.srv.admission.sem) != 1 {
		t.Fatalf("expected Session B to hold the sole admission permit while waiting on session advisory lock, len(sem)=%d", len(env.srv.admission.sem))
	}
	select {
	case resB := <-sessBDone:
		t.Fatalf("Session B returned prematurely while Session A held session advisory lock: %+v", resB)
	case <-time.After(40 * time.Millisecond):
	}

	// Session A runs a table-backed SELECT while Session B holds the sole
	// admission permit, then unlocks advisory lock 99. Because Session A holds
	// a session advisory lock, it bypasses admission without deadlocking.
	sessADone := make(chan error, 1)
	go func() {
		res := sessA.simpleQuery(`SELECT val FROM adv_sess_tbl WHERE id = 1`)
		if res.err != nil {
			sessADone <- res.err
			return
		}
		if len(res.rows) != 1 || string(res.rows[0][0]) != "99" {
			sessADone <- errors.New("unexpected row from adv_sess_tbl")
			return
		}
		if uRes := sessA.simpleQuery(`SELECT pg_advisory_unlock(99)`); uRes.err != nil {
			sessADone <- uRes.err
			return
		}
		sessADone <- nil
	}()

	select {
	case err := <-sessADone:
		if err != nil {
			t.Fatalf("Session A table SELECT + unlock failed: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("deadlock: Session A holding session advisory lock blocked on admission permit held by Session B")
	}

	select {
	case resB := <-sessBDone:
		if resB.err != nil || len(resB.rows) != 1 || string(resB.rows[0][0]) != "1" {
			t.Fatalf("Session B failed after Session A unlocked advisory lock: %+v", resB)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for Session B after Session A unlocked advisory lock")
	}
	if res := sessB.simpleQuery(`SELECT pg_advisory_unlock(99)`); res.err != nil {
		t.Fatalf("sessB pg_advisory_unlock(99): %+v", res)
	}
	if len(env.srv.admission.sem) != 0 {
		t.Fatalf("admission slot leaked: len(sem)=%d", len(env.srv.admission.sem))
	}
}

func TestPGWire_AdmissionControl_MaxConcurrent1_PressureTrimRaceFree(t *testing.T) {
	drv := &disconnectTestDriver{
		onQuery: func(ctx context.Context, query string) (driver.Rows, error) {
			return &disconnectStaticRows{vals: []string{"ok"}}, nil
		},
	}
	srv, addr := startAdmissionTestServer(t, drv, 1)

	const (
		clients          = 4
		queriesPerClient = 8
	)
	errCh := make(chan error, clients)
	var wg sync.WaitGroup
	for i := 0; i < clients; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			c := dialPG(t, "tcp", addr, false)
			defer c.close()
			for q := 0; q < queriesPerClient; q++ {
				res := c.simpleQuery("SELECT ok FROM small_host_pressure_tbl")
				if res.err != nil {
					errCh <- res.err
					return
				}
				if len(res.rows) != 1 || string(res.rows[0][0]) != "ok" {
					errCh <- errors.New("unexpected row from small_host_pressure_tbl")
					return
				}
			}
			errCh <- nil
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatalf("concurrent heavy query under MaxConcurrentQueries=1 failed: %v", err)
		}
	}
	if len(srv.admission.sem) != 0 {
		t.Fatalf("admission slot leaked: len(sem)=%d", len(srv.admission.sem))
	}
}

func TestSmallHostPressureReclaimer_ThresholdsAndCooldown(t *testing.T) {
	if (*smallHostPressureReclaimer)(nil).maybeReclaim() {
		t.Fatal("nil reclaimer must not reclaim")
	}
	if (*queryAdmissionGate)(nil).reclaimSmallHostPressure() {
		t.Fatal("nil admission gate must not reclaim")
	}
	if g := newQueryAdmissionGate(3); g.pressureReclaimer == nil {
		t.Fatalf("expected non-nil pressureReclaimer when limit=3")
	}
	if g := newQueryAdmissionGate(2); g.pressureReclaimer == nil {
		t.Fatalf("expected non-nil pressureReclaimer when limit=2")
	}

	now := time.Unix(1700000000, 0)
	var limit int64 = 4 << 30 // 4 GiB small host (<= 5 GiB)
	var used int64 = 3 << 30  // 75% > 65%
	usedOK := true
	reclaimCount := 0

	r := newSmallHostPressureReclaimer()
	r.memLimitFn = func() int64 { return limit }
	r.runtimeUsedFn = func() (int64, bool) { return used, usedOK }
	r.reclaimFn = func() {
		reclaimCount++
		now = now.Add(50 * time.Millisecond)
	}
	r.nowFn = func() time.Time { return now }

	// Unlimited, zero, or negative GOMEMLIMIT never reclaims.
	for _, badLimit := range []int64{math.MaxInt64, 0, -1} {
		limit = badLimit
		if r.maybeReclaim() || reclaimCount != 0 {
			t.Fatalf("limit=%d must not reclaim (count=%d)", badLimit, reclaimCount)
		}
	}

	// Large-host GOMEMLIMIT (> 5 GiB, e.g. 19.2 GiB on 32 GiB RAM) stays silent below 75%.
	limit = (192 << 30) / 10
	used = (limit/100)*70 + ((limit%100)*70)/100
	if r.maybeReclaim() || reclaimCount != 0 {
		t.Fatalf("19.2 GiB host at 70%% must not trigger GC/FreeOSMemory (count=%d)", reclaimCount)
	}
	// Just below 75% on > 5 GiB host still stays silent.
	largeHighWater := (limit/100)*largeHostPressureReclaimHighWaterPct +
		((limit%100)*largeHostPressureReclaimHighWaterPct)/100
	used = largeHighWater - 1
	if r.maybeReclaim() || reclaimCount != 0 {
		t.Fatalf("19.2 GiB host below 75%% must not trigger GC/FreeOSMemory (count=%d)", reclaimCount)
	}
	// At >= 75% on > 5 GiB host, GC/FreeOSMemory triggers.
	used = largeHighWater
	if !r.maybeReclaim() || reclaimCount != 1 {
		t.Fatalf("19.2 GiB host at 75%% should reclaim (count=%d)", reclaimCount)
	}
	now = now.Add(smallHostPressureReclaimMinInterval)
	// Forced reclaim (after ErrMemoryLimitExceeded) fires even below threshold,
	// while still honoring cooldown and finite GOMEMLIMIT checks.
	used = (limit / 100) * 40
	if !r.maybeReclaimWithForce(true) || reclaimCount != 2 {
		t.Fatalf("forced reclaim after OOM should fire at 40%% (count=%d)", reclaimCount)
	}
	if r.maybeReclaimWithForce(true) || reclaimCount != 2 {
		t.Fatalf("forced reclaim must still respect cooldown (count=%d)", reclaimCount)
	}
	now = now.Add(smallHostPressureReclaimMinInterval)
	limit = math.MaxInt64
	if r.maybeReclaimWithForce(true) || reclaimCount != 2 {
		t.Fatalf("forced reclaim must stay disabled when GOMEMLIMIT is unset (count=%d)", reclaimCount)
	}
	reclaimCount = 0

	// Exact inclusive boundary (5 GiB) reclaims when usage exceeds 65%.
	limit = smallHostPressureReclaimMaxGoMemLimitBytes
	used = (limit/100)*smallHostPressureReclaimHighWaterPct +
		((limit%100)*smallHostPressureReclaimHighWaterPct)/100 + 1
	if !r.maybeReclaim() || reclaimCount != 1 {
		t.Fatalf("exact 5 GiB inclusive boundary should reclaim (count=%d)", reclaimCount)
	}
	now = now.Add(smallHostPressureReclaimMinInterval)

	// Small-host GOMEMLIMIT (4 GiB) at or below 65% never reclaims.
	limit = 4 << 30
	highWater := (limit/100)*smallHostPressureReclaimHighWaterPct +
		((limit%100)*smallHostPressureReclaimHighWaterPct)/100
	used = highWater
	if r.maybeReclaim() || reclaimCount != 1 {
		t.Fatalf("usage at highWater must not reclaim (count=%d)", reclaimCount)
	}

	// Unavailable runtime metrics never reclaim.
	used = highWater + 1
	usedOK = false
	if r.maybeReclaim() || reclaimCount != 1 {
		t.Fatalf("unavailable metrics must not reclaim (count=%d)", reclaimCount)
	}
	usedOK = true

	// Above 65% on a small host triggers reclaim.
	if !r.maybeReclaim() || reclaimCount != 2 {
		t.Fatalf("expected reclaim above highWater (count=%d)", reclaimCount)
	}

	// Immediately calling again within minInterval (250 ms) is throttled.
	now = now.Add(100 * time.Millisecond)
	if r.maybeReclaim() || reclaimCount != 2 {
		t.Fatalf("expected cooldown throttle (count=%d)", reclaimCount)
	}

	// Once cooldown elapses, high pressure reclaims again.
	now = now.Add(smallHostPressureReclaimMinInterval)
	if !r.maybeReclaim() || reclaimCount != 3 {
		t.Fatalf("expected reclaim after cooldown (count=%d)", reclaimCount)
	}

	// Concurrent callers serialize on r.mu and cooldown throttles duplicate reclaims.
	concGate := newQueryAdmissionGate(2)
	var concReclaims atomic.Int32
	fixedNow := time.Unix(1700001000, 0)
	concGate.pressureReclaimer.memLimitFn = func() int64 { return 4 << 30 }
	concGate.pressureReclaimer.runtimeUsedFn = func() (int64, bool) { return 3 << 30, true }
	concGate.pressureReclaimer.nowFn = func() time.Time { return fixedNow }
	concGate.pressureReclaimer.reclaimFn = func() {
		concReclaims.Add(1)
		time.Sleep(10 * time.Millisecond)
	}
	var concWG sync.WaitGroup
	for i := 0; i < 4; i++ {
		concWG.Add(1)
		go func() {
			defer concWG.Done()
			concGate.reclaimSmallHostPressure()
		}()
	}
	concWG.Wait()
	if got := concReclaims.Load(); got != 1 {
		t.Fatalf("concurrent reclaim calls within cooldown = %d, want 1", got)
	}

	// Exercise real runtime/metrics reader without custom runtimeUsedFn, and
	// verify the default runtime.GC() + debug.FreeOSMemory() path drops freshly
	// Put sync.Pool entries (clearing Go's two-generation victim cache).
	realReader := newSmallHostPressureReclaimer()
	realReader.mu.Lock()
	realUsed, ok := realReader.readRuntimeMemUsageLocked()
	realReader.mu.Unlock()
	if !ok || realUsed <= 0 {
		t.Fatalf("real runtime/metrics read failed: used=%d ok=%v", realUsed, ok)
	}
	var pool sync.Pool
	pool.Put(make([]byte, 64<<10))
	realReader.memLimitFn = func() int64 { return 4 << 30 }
	realReader.runtimeUsedFn = func() (int64, bool) { return 3 << 30, true }
	if !realReader.maybeReclaim() {
		t.Fatal("expected default reclaim path to execute above highWater")
	}
	if v := pool.Get(); v != nil {
		t.Fatalf("expected freshly pooled buffer to be evicted past victim cache, got non-nil len=%d", len(v.([]byte)))
	}
}

func TestPGWire_AdmissionControl_SmallHostReclaimBeforeWakeup(t *testing.T) {
	q1Started := make(chan struct{})
	q1Release := make(chan struct{})
	var reclaimDone atomic.Bool
	var q2SawReclaim atomic.Bool
	var reclaimCalls atomic.Int32

	drv := &disconnectTestDriver{
		onQuery: func(ctx context.Context, query string) (driver.Rows, error) {
			if strings.Contains(query, "q1_heavy") {
				close(q1Started)
				<-q1Release
				return &disconnectStaticRows{vals: []string{"q1"}}, nil
			}
			if strings.Contains(query, "q2_queued") {
				q2SawReclaim.Store(reclaimDone.Load())
				return &disconnectStaticRows{vals: []string{"q2"}}, nil
			}
			return &disconnectStaticRows{vals: []string{"ok"}}, nil
		},
	}
	srv, addr := startAdmissionTestServer(t, drv, 1)
	srv.admission.pressureReclaimer.memLimitFn = func() int64 { return 4 << 30 }
	srv.admission.pressureReclaimer.runtimeUsedFn = func() (int64, bool) { return 3 << 30, true }
	srv.admission.pressureReclaimer.minInterval = 0
	srv.admission.pressureReclaimer.reclaimFn = func() {
		reclaimCalls.Add(1)
		time.Sleep(15 * time.Millisecond)
		reclaimDone.Store(true)
	}

	c1 := dialPG(t, "tcp", addr, false)
	c2 := dialPG(t, "tcp", addr, false)
	var wg sync.WaitGroup
	t.Cleanup(func() {
		wg.Wait()
		c1.close()
		c2.close()
	})

	q1Res := make(chan queryResult, 1)
	q2Res := make(chan queryResult, 1)
	wg.Add(1)
	go func() {
		defer wg.Done()
		q1Res <- c1.simpleQuery("SELECT ok FROM q1_heavy")
	}()
	select {
	case <-q1Started:
	case <-time.After(3 * time.Second):
		close(q1Release)
		t.Fatal("timed out waiting for q1 to start")
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		q2Res <- c2.simpleQuery("SELECT ok FROM q2_queued")
	}()
	// Wait deterministically until c2's query has entered handleSimpleQuery
	// (activeCancel registered on its backend) and is blocked on admission.
	q2Queued := false
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		srv.mu.Lock()
		h := srv.backends[backendKey{pid: c2.pid, secret: c2.secret}]
		srv.mu.Unlock()
		if h != nil {
			h.activeMu.Lock()
			armed := h.activeCancel != nil
			h.activeMu.Unlock()
			if armed {
				q2Queued = true
				break
			}
		}
		time.Sleep(2 * time.Millisecond)
	}
	if !q2Queued {
		close(q1Release)
		t.Fatal("timed out waiting for q2 to queue behind q1")
	}
	close(q1Release)
	wg.Wait()

	if r1 := <-q1Res; r1.err != nil || len(r1.rows) != 1 || string(r1.rows[0][0]) != "q1" {
		t.Fatalf("q1 unexpected result: %+v", r1)
	}
	if r2 := <-q2Res; r2.err != nil || len(r2.rows) != 1 || string(r2.rows[0][0]) != "q2" {
		t.Fatalf("q2 unexpected result: %+v", r2)
	}
	if !q2SawReclaim.Load() {
		t.Fatal("q2 started before q1's small-host pressure reclaim completed")
	}
	if got := reclaimCalls.Load(); got < 2 {
		t.Fatalf("expected reclaim calls >= 2 (after q1 and q2), got %d", got)
	}
	if len(srv.admission.sem) != 0 {
		t.Fatalf("admission slot leaked: len(sem)=%d", len(srv.admission.sem))
	}
}

func TestPGWire_AdmissionControl_LargeHostOOMTriggersForcedReclaim(t *testing.T) {
	var reclaimCalls atomic.Int32
	var shouldOOM atomic.Bool
	shouldOOM.Store(true)

	drv := &disconnectTestDriver{
		onQuery: func(ctx context.Context, q string) (driver.Rows, error) {
			if shouldOOM.Load() {
				shouldOOM.Store(false)
				return nil, query.ErrMemoryLimitExceeded
			}
			return &disconnectStaticRows{vals: []string{"ok"}}, nil
		},
	}
	srv, addr := startAdmissionTestServer(t, drv, 4) // cap(sem) > 2 (e.g. 32 GiB multi-slot host)
	if srv.admission.pressureReclaimer == nil {
		t.Fatal("expected pressureReclaimer for cap(sem)=4")
	}
	srv.admission.pressureReclaimer.memLimitFn = func() int64 { return (192 << 30) / 10 } // 19.2 GiB
	srv.admission.pressureReclaimer.runtimeUsedFn = func() (int64, bool) { return 8 << 30, true }
	srv.admission.pressureReclaimer.minInterval = 0
	srv.admission.pressureReclaimer.reclaimFn = func() {
		reclaimCalls.Add(1)
	}

	c := dialPG(t, "tcp", addr, false)
	defer c.close()

	// Normal query below 75% on 19.2 GiB host must NOT trigger GC/FreeOSMemory.
	shouldOOM.Store(false)
	if r := c.simpleQuery("SELECT ok FROM light_large_host"); r.err != nil {
		t.Fatalf("unexpected error: %v", r.err)
	}
	if got := reclaimCalls.Load(); got != 0 {
		t.Fatalf("expected 0 GC reclaims below 75%% on 19.2 GiB host, got %d", got)
	}

	// Query returning ErrMemoryLimitExceeded must force reclaim even though usage < 75%.
	shouldOOM.Store(true)
	rOOM := c.simpleQuery("SELECT ok FROM oom_large_host")
	if rOOM.err == nil {
		t.Fatal("expected ErrMemoryLimitExceeded response")
	}
	if got := reclaimCalls.Load(); got != 1 {
		t.Fatalf("expected exactly 1 forced reclaim after ErrMemoryLimitExceeded (no double notify), got %d", got)
	}
	if len(srv.admission.sem) != 0 {
		t.Fatalf("admission slot leaked: len(sem)=%d", len(srv.admission.sem))
	}

	// Verify pending OOM sequence semantics:
	// 1) cooldown-blocked OOM stays pending until cooldown elapses
	// 2) concurrent OOM raised during reclaim is NOT cleared
	// 3) handled OOM does not trigger a second forced reclaim
	seqGate := newQueryAdmissionGate(2)
	seqNow := time.Unix(1700002000, 0)
	var seqReclaims int
	var bumpDuringReclaim bool
	seqGate.pressureReclaimer.memLimitFn = func() int64 { return (192 << 30) / 10 }
	seqGate.pressureReclaimer.runtimeUsedFn = func() (int64, bool) { return 8 << 30, true }
	seqGate.pressureReclaimer.nowFn = func() time.Time { return seqNow }
	seqGate.pressureReclaimer.reclaimFn = func() {
		seqReclaims++
		if bumpDuringReclaim {
			bumpDuringReclaim = false
			seqGate.markOOMPressure()
		}
	}
	// First reclaim runs and clears seq 1.
	seqGate.markOOMPressure()
	if !seqGate.reclaimPendingOrPressure() || seqReclaims != 1 || seqGate.hasPendingOOM() {
		t.Fatalf("expected seq 1 handled: calls=%d pending=%v", seqReclaims, seqGate.hasPendingOOM())
	}
	// Next call with no new OOM must NOT reclaim again.
	seqNow = seqNow.Add(smallHostPressureReclaimMinInterval)
	if seqGate.reclaimPendingOrPressure() || seqReclaims != 1 {
		t.Fatalf("expected no duplicate reclaim after handled OOM: calls=%d", seqReclaims)
	}
	// OOM arriving within cooldown must remain pending and fire once cooldown expires.
	seqNow = seqNow.Add(smallHostPressureReclaimMinInterval - 10*time.Millisecond)
	seqGate.markOOMPressure()
	// Prime cooldown with a reclaim at t0.
	seqNow = time.Unix(1700003000, 0)
	bumpDuringReclaim = true
	if !seqGate.reclaimPendingOrPressure() || seqReclaims != 2 || !seqGate.hasPendingOOM() {
		t.Fatalf("expected concurrent OOM posted during reclaim to stay pending: calls=%d pending=%v",
			seqReclaims, seqGate.hasPendingOOM())
	}
	// Immediately within cooldown: reclaim blocked, flag stays pending.
	seqNow = seqNow.Add(50 * time.Millisecond)
	if seqGate.reclaimPendingOrPressure() || seqReclaims != 2 || !seqGate.hasPendingOOM() {
		t.Fatalf("expected cooldown to preserve pending OOM: calls=%d pending=%v",
			seqReclaims, seqGate.hasPendingOOM())
	}
	// Once cooldown expires: preserved OOM fires and clears.
	seqNow = seqNow.Add(smallHostPressureReclaimMinInterval)
	if !seqGate.reclaimPendingOrPressure() || seqReclaims != 3 || seqGate.hasPendingOOM() {
		t.Fatalf("expected preserved OOM to run after cooldown: calls=%d pending=%v",
			seqReclaims, seqGate.hasPendingOOM())
	}
}

func TestPGWire_AdmissionControl_SimpleOOMReclaimsBeforeQueuedWaiter(t *testing.T) {
	q1Started := make(chan struct{})
	q1Release := make(chan struct{})
	var reclaimDone atomic.Bool
	var q2SawReclaim atomic.Bool
	var reclaimCalls atomic.Int32

	drv := &disconnectTestDriver{
		onQuery: func(ctx context.Context, q string) (driver.Rows, error) {
			if strings.Contains(q, "q1_oom") {
				close(q1Started)
				<-q1Release
				return nil, query.ErrMemoryLimitExceeded
			}
			if strings.Contains(q, "q2_after_oom") {
				q2SawReclaim.Store(reclaimDone.Load())
				return &disconnectStaticRows{vals: []string{"q2"}}, nil
			}
			return &disconnectStaticRows{vals: []string{"ok"}}, nil
		},
	}
	srv, addr := startAdmissionTestServer(t, drv, 1)
	srv.admission.pressureReclaimer.memLimitFn = func() int64 { return (192 << 30) / 10 } // 19.2 GiB
	srv.admission.pressureReclaimer.runtimeUsedFn = func() (int64, bool) { return 8 << 30, true }
	srv.admission.pressureReclaimer.minInterval = 0
	srv.admission.pressureReclaimer.reclaimFn = func() {
		reclaimCalls.Add(1)
		time.Sleep(15 * time.Millisecond)
		reclaimDone.Store(true)
	}

	c1 := dialPG(t, "tcp", addr, false)
	c2 := dialPG(t, "tcp", addr, false)
	var wg sync.WaitGroup
	t.Cleanup(func() {
		wg.Wait()
		c1.close()
		c2.close()
	})

	q1Res := make(chan queryResult, 1)
	q2Res := make(chan queryResult, 1)
	wg.Add(1)
	go func() {
		defer wg.Done()
		q1Res <- c1.simpleQuery("SELECT ok FROM q1_oom")
	}()
	select {
	case <-q1Started:
	case <-time.After(3 * time.Second):
		close(q1Release)
		t.Fatal("timed out waiting for q1 to start")
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		q2Res <- c2.simpleQuery("SELECT ok FROM q2_after_oom")
	}()
	q2Queued := false
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		srv.mu.Lock()
		h := srv.backends[backendKey{pid: c2.pid, secret: c2.secret}]
		srv.mu.Unlock()
		if h != nil {
			h.activeMu.Lock()
			armed := h.activeCancel != nil
			h.activeMu.Unlock()
			if armed {
				q2Queued = true
				break
			}
		}
		time.Sleep(2 * time.Millisecond)
	}
	if !q2Queued {
		close(q1Release)
		t.Fatal("timed out waiting for q2 to queue behind q1")
	}
	close(q1Release)
	wg.Wait()

	if r1 := <-q1Res; r1.err == nil {
		t.Fatalf("expected q1 ErrMemoryLimitExceeded, got nil")
	}
	if r2 := <-q2Res; r2.err != nil || len(r2.rows) != 1 || string(r2.rows[0][0]) != "q2" {
		t.Fatalf("q2 unexpected result: %+v", r2)
	}
	if !q2SawReclaim.Load() {
		t.Fatal("q2 started before q1's simple-query OOM reclaim completed")
	}
	if got := reclaimCalls.Load(); got != 1 {
		t.Fatalf("expected exactly 1 forced reclaim for q1 OOM, got %d", got)
	}
}

func TestPGWire_AdmissionControl_LiveHeapBackpressureAndReclaim(t *testing.T) {
	const GiB = int64(1 << 30)
	limit := (int64(192) << 30) / 10 // 19.2 GiB (32 GiB host auto-GOMEMLIMIT)

	g := newQueryAdmissionGate(4)
	var liveHeap atomic.Int64
	var idleBytes atomic.Int64
	var usedBytes atomic.Int64
	var reclaimCalls atomic.Int32
	var freeOSOnlyCalls atomic.Int32

	g.pressureReclaimer.memLimitFn = func() int64 { return limit }
	g.pressureReclaimer.runtimeUsedFn = func() (int64, bool) { return usedBytes.Load(), true }
	g.pressureReclaimer.heapIdleFn = func() (int64, bool) { return idleBytes.Load(), true }
	g.pressureReclaimer.liveHeapFn = func() (int64, bool) { return liveHeap.Load(), true }
	g.pressureReclaimer.minInterval = 0
	g.pressureReclaimer.reclaimFn = func() { reclaimCalls.Add(1) }
	g.pressureReclaimer.freeOSOnlyFn = func() { freeOSOnlyCalls.Add(1) }

	// 1. First query acquires unconditionally even if live heap is already high (no deadlock).
	high := (limit / 100) * 85
	liveHeap.Store(high)
	usedBytes.Store(high) // real runtime invariant: total - released >= HeapInuse + StackInuse
	rel1, err, ok := g.tryAcquire(context.Background())
	if err != nil || !ok || rel1 == nil {
		t.Fatalf("first query must acquire even under high live heap: err=%v ok=%v", err, ok)
	}

	// 2. Second query pauses on tryAcquire while live heap >= 80% of 19.2 GiB.
	if rel2, err2, ok2 := g.tryAcquire(context.Background()); err2 != nil || ok2 || rel2 != nil {
		t.Fatalf("second query must backpressure on live heap >= 80%%: relNil=%v err=%v ok=%v", rel2 == nil, err2, ok2)
	}

	// 3. Blocking acquire unblocks cleanly once live heap drops below 80%.
	acqDone := make(chan func(), 1)
	go func() {
		r, aErr := g.acquireBlocking(context.Background())
		if aErr != nil {
			t.Errorf("acquireBlocking unexpected error: %v", aErr)
			return
		}
		acqDone <- r
	}()
	time.Sleep(20 * time.Millisecond)
	select {
	case <-acqDone:
		t.Fatal("second query admitted while live heap remained >= 80%")
	default:
	}
	if reclaimCalls.Load() == 0 && freeOSOnlyCalls.Load() == 0 {
		t.Fatal("expected backpressure wait to attempt pressure reclaim")
	}

	// Drop live heap below 80% and notify.
	low := (limit / 100) * 50
	liveHeap.Store(low)
	usedBytes.Store(low)
	g.notifyPressureChange()
	var rel2 func()
	select {
	case rel2 = <-acqDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for second query to unblock after live heap dropped")
	}

	// 4. Context cancel while parked on live-heap backpressure returns promptly.
	liveHeap.Store((limit / 100) * 85)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if r3, aErr := g.acquireBlocking(ctx); !errors.Is(aErr, context.DeadlineExceeded) || r3 != nil {
		t.Fatalf("expected context.DeadlineExceeded during backpressure wait, got relNil=%v err=%v", r3 == nil, aErr)
	}

	rel2()
	rel1()

	// 5. Large-host (>5 GiB) post-query unscavenged HeapIdle-HeapReleased >= 25% triggers FreeOSMemory-only reclaim.
	beforeFree := freeOSOnlyCalls.Load()
	usedBytes.Store(10 * GiB) // ~52% (< 75% high-water)
	idleBytes.Store((limit / 100) * 26)
	if !g.reclaimPressure(false) {
		t.Fatal("expected idle-only FreeOSMemory reclaim when HeapIdle-HeapReleased >= 25% of GOMEMLIMIT")
	}
	if got := freeOSOnlyCalls.Load(); got != beforeFree+1 {
		t.Fatalf("freeOSOnlyCalls=%d, want %d", got, beforeFree+1)
	}

	// Below 25% idle and below 75% used stays silent.
	idleBytes.Store((limit / 100) * 20)
	if g.reclaimPressure(false) {
		t.Fatal("expected no reclaim when both used < 75% and idle < 25%")
	}

	// 6. Real runtime/metrics reader returns valid non-negative live heap value.
	realReclaimer := newSmallHostPressureReclaimer()
	if got, ok := realReclaimer.readLiveHeapInuse(); !ok || got <= 0 {
		t.Fatalf("real readLiveHeapInuse failed: got=%d ok=%v", got, ok)
	}

	// 7. Request that queued on a full semaphore while heap was LOW must recheck
	// live-heap pressure after waking on a freed permit (when another query stays active).
	g2 := newQueryAdmissionGate(2)
	var lh2 atomic.Int64
	var used2 atomic.Int64
	var rec2 atomic.Int32
	g2.pressureReclaimer.memLimitFn = func() int64 { return limit }
	g2.pressureReclaimer.runtimeUsedFn = func() (int64, bool) { return used2.Load(), true }
	g2.pressureReclaimer.heapIdleFn = func() (int64, bool) { return 0, true }
	g2.pressureReclaimer.liveHeapFn = func() (int64, bool) { return lh2.Load(), true }
	g2.pressureReclaimer.minInterval = 0
	g2.pressureReclaimer.reclaimFn = func() { rec2.Add(1) }

	lh2.Store((limit / 100) * 40)
	used2.Store((limit / 100) * 40)
	s1, err1, ok1 := g2.tryAcquire(context.Background())
	s2, err2, ok2 := g2.tryAcquire(context.Background())
	if err1 != nil || !ok1 || err2 != nil || !ok2 {
		t.Fatalf("expected both permits acquired under low heap: ok1=%v ok2=%v err1=%v err2=%v", ok1, ok2, err1, err2)
	}
	w3Done := make(chan func(), 1)
	go func() {
		r, wErr := g2.acquireBlocking(context.Background())
		if wErr != nil {
			t.Errorf("waiter acquireBlocking unexpected error: %v", wErr)
			return
		}
		w3Done <- r
	}()
	// Give waiter a moment to enter the full-semaphore wait while heap is still low.
	time.Sleep(15 * time.Millisecond)
	// Raise heap above 80%, then release s1 while s2 remains active.
	lh2.Store((limit / 100) * 85)
	used2.Store((limit / 100) * 85)
	s1()
	time.Sleep(25 * time.Millisecond)
	select {
	case <-w3Done:
		t.Fatal("waiter bypassed live-heap pressure recheck after permit release while s2 stayed active")
	default:
	}
	if rec2.Load() == 0 {
		t.Fatal("expected waiter to trigger pressure reclaim after rechecking live heap")
	}
	// Release s2 (or drop heap) -> waiter must unblock cleanly.
	lh2.Store((limit / 100) * 40)
	used2.Store((limit / 100) * 40)
	g2.notifyPressureChange()
	select {
	case s3 := <-w3Done:
		s3()
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for waiter to proceed after heap dropped")
	}
	s2()

	// 8. Shared 1s reclaim backoff across staggered admission waiters, and
	// tryAcquire does not block while r.mu is held during synchronous reclaim.
	g3 := newQueryAdmissionGate(2)
	now3 := time.Unix(1700005000, 0)
	var now3Mu sync.Mutex
	var rec3 atomic.Int32
	g3.pressureReclaimer.memLimitFn = func() int64 { return limit }
	g3.pressureReclaimer.runtimeUsedFn = func() (int64, bool) { return (limit / 100) * 85, true }
	g3.pressureReclaimer.heapIdleFn = func() (int64, bool) { return 0, true }
	g3.pressureReclaimer.liveHeapFn = nil // exercise real liveSamplesMu separation
	g3.pressureReclaimer.nowFn = func() time.Time {
		now3Mu.Lock()
		defer now3Mu.Unlock()
		return now3
	}
	g3.pressureReclaimer.reclaimFn = func() { rec3.Add(1) }

	// First waiter triggers reclaim; staggered second waiter 200ms later shares cooldown.
	if !g3.maybeReclaimForAdmissionWait() || rec3.Load() != 1 {
		t.Fatalf("expected first admission-wait reclaim to run (rec=%d)", rec3.Load())
	}
	now3Mu.Lock()
	now3 = now3.Add(200 * time.Millisecond)
	now3Mu.Unlock()
	if g3.maybeReclaimForAdmissionWait() || rec3.Load() != 1 {
		t.Fatalf("expected second staggered waiter within 1s to be throttled (rec=%d)", rec3.Load())
	}
	now3Mu.Lock()
	now3 = now3.Add(liveHeapBackpressureReclaimBackoff)
	now3Mu.Unlock()
	if !g3.maybeReclaimForAdmissionWait() || rec3.Load() != 2 {
		t.Fatalf("expected reclaim after 1s shared backoff elapsed (rec=%d)", rec3.Load())
	}

	// Hold r.mu simulating an in-progress GC/FreeOSMemory; tryAcquire must return immediately.
	g3.pressureReclaimer.mu.Lock()
	tryDone := make(chan struct{})
	go func() {
		defer close(tryDone)
		rel, tErr, ok := g3.tryAcquire(context.Background())
		if tErr != nil || !ok || rel == nil {
			t.Errorf("tryAcquire blocked or failed while r.mu held: err=%v ok=%v", tErr, ok)
			return
		}
		rel()
	}()
	select {
	case <-tryDone:
	case <-time.After(500 * time.Millisecond):
		g3.pressureReclaimer.mu.Unlock()
		t.Fatal("tryAcquire blocked behind synchronous reclaim mutex r.mu")
	}
	g3.pressureReclaimer.mu.Unlock()
}

func TestPGWire_ProcessSharedQueryBudget_ScalesUnder4ParallelWorkers(t *testing.T) {
	const (
		GiB           = int64(1 << 30)
		baseMaxMem    = (32 * GiB) / 6       // ~5.33 GiB (ClickBench RAM/6)
		sharedPoolCap = (13056 * GiB) / 1000 // ~13.056 GiB (68% of 19.2 GiB GOMEMLIMIT)
	)
	// Nil/zero pool keeps full baseMaxMem.
	noPool := newQueryAdmissionGate(4)
	if got := noPool.effectiveMaxMemoryBytes(baseMaxMem); got != baseMaxMem {
		t.Fatalf("noPool effectiveMaxMemoryBytes=%d want %d", got, baseMaxMem)
	}

	g := newQueryAdmissionGateWithPool(4, sharedPoolCap)
	srv := &Server{
		cfg:       Config{MaxMemoryBytes: baseMaxMem, MaxConcurrentQueries: 4, SharedQueryMemoryPoolBytes: sharedPoolCap},
		admission: g,
	}
	makeConn := func() *connHandler {
		return &connHandler{srv: srv, session: make(map[string]string)}
	}
	effectiveBudget := func(c *connHandler) int64 {
		v, ok := c.lookupSessionParam("max_memory_bytes")
		if !ok {
			return baseMaxMem
		}
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			t.Fatalf("parse max_memory_bytes %q: %v", v, err)
		}
		return n
	}

	// Unadmitted query / probe retains full baseMaxMem (lookup returns false -> engine default).
	cProbe := makeConn()
	if v, ok := cProbe.lookupSessionParam("max_memory_bytes"); ok {
		t.Fatalf("unadmitted lookupSessionParam = (%q, true), want (\"\", false)", v)
	}

	// Staggered arrival: c1 enters solo and locks full baseMaxMem, then c2..c4 arrive
	// one-by-one. The reservation ledger must strictly keep sum <= sharedPoolCap.
	c1, c2, c3, c4, c5 := makeConn(), makeConn(), makeConn(), makeConn(), makeConn()
	rel1, _, _ := c1.acquireQueryAdmission(context.Background(), "SELECT * FROM hits")
	if rel1 == nil {
		t.Fatal("expected rel1")
	}
	if b1 := effectiveBudget(c1); b1 != baseMaxMem {
		t.Fatalf("solo admitted budget=%d want full baseMaxMem=%d", b1, baseMaxMem)
	}
	rel2, _, _ := c2.acquireQueryAdmission(context.Background(), "SELECT * FROM hits")
	b2 := effectiveBudget(c2)
	rel3, _, _ := c3.acquireQueryAdmission(context.Background(), "SELECT * FROM hits")
	b3 := effectiveBudget(c3)
	rel4, _, _ := c4.acquireQueryAdmission(context.Background(), "SELECT * FROM hits")
	b4 := effectiveBudget(c4)
	if rel2 == nil || rel3 == nil || rel4 == nil {
		t.Fatal("expected all 4 concurrent workers to be admitted")
	}
	sum := baseMaxMem + b2 + b3 + b4
	if sum > sharedPoolCap {
		t.Fatalf("staggered combined budgets %d (%d+%d+%d+%d) exceed shared pool %d", sum, baseMaxMem, b2, b3, b4, sharedPoolCap)
	}
	if b2 < 2*GiB || b3 < 2*GiB || b4 < 2*GiB {
		t.Fatalf("expected non-starved staggered worker budgets >= 2 GiB, got b2=%d b3=%d b4=%d", b2, b3, b4)
	}

	// Explicit session SET max_memory_bytes below grant takes precedence and uses binary units matching SQL;
	// explicit session SET above grant cannot exceed the admitted reservation.
	c1.session["max_memory_bytes"] = "1 MB"
	if v, ok := c1.lookupSessionParam("max_memory_bytes"); !ok || v != "1048576" {
		t.Fatalf("explicit session override 1 MB got (%q, %v), want (\"1048576\", true)", v, ok)
	}
	c1.session["max_memory_bytes"] = "1GB"
	if v, ok := c1.lookupSessionParam("max_memory_bytes"); !ok || v != strconv.FormatInt(1<<30, 10) {
		t.Fatalf("explicit session override 1GB got (%q, %v), want (%d, true)", v, ok, 1<<30)
	}
	c1.session["max_memory_bytes"] = strconv.FormatInt(baseMaxMem*2, 10)
	if v, ok := c1.lookupSessionParam("max_memory_bytes"); !ok || v != strconv.FormatInt(baseMaxMem, 10) {
		t.Fatalf("explicit session override above grant got (%q, %v), want clamped %d", v, ok, baseMaxMem)
	}
	delete(c1.session, "max_memory_bytes")

	// Releasing c1 replenishes budget for c5 without double-counting on double-release.
	rel1()
	rel1()
	rel5, _, _ := c5.acquireQueryAdmission(context.Background(), "SELECT * FROM hits")
	if rel5 == nil {
		t.Fatal("expected rel5 after releasing c1")
	}
	b5 := effectiveBudget(c5)
	if b2+b3+b4+b5 > sharedPoolCap {
		t.Fatalf("replenished sum %d exceeds shared pool %d", b2+b3+b4+b5, sharedPoolCap)
	}

	// Release all workers -> activeAdmitted == 0 and reservedBytes == 0.
	rel5()
	rel4()
	rel3()
	rel2()
	if got := g.activeAdmitted.Load(); got != 0 {
		t.Fatalf("activeAdmitted after releasing all = %d, want 0", got)
	}
	g.poolMu.Lock()
	rem := g.reservedBytes
	g.poolMu.Unlock()
	if rem != 0 {
		t.Fatalf("reservedBytes after releasing all = %d, want 0", rem)
	}

	// Exhausted pool waits for release (or ctx cancellation) instead of granting 1 byte.
	tightPool := newQueryAdmissionGateWithPool(2, 4*GiB)
	tightSrv := &Server{
		cfg:       Config{MaxMemoryBytes: 5 * GiB, MaxConcurrentQueries: 2, SharedQueryMemoryPoolBytes: 4 * GiB},
		admission: tightPool,
	}
	t1 := &connHandler{srv: tightSrv, session: make(map[string]string)}
	t2 := &connHandler{srv: tightSrv, session: map[string]string{"max_memory_bytes": "DEFAULT"}}
	tRel1, _, _ := t1.acquireQueryAdmission(context.Background(), "SELECT * FROM hits")
	if tRel1 == nil {
		t.Fatal("expected tRel1")
	}
	waitCtx, cancelWait := context.WithCancel(context.Background())
	t2Done := make(chan int64, 1)
	go func() {
		r, aErr, _ := t2.acquireQueryAdmission(waitCtx, "SELECT * FROM hits")
		if aErr != nil || r == nil {
			t2Done <- -1
			return
		}
		v, ok := t2.lookupSessionParam("max_memory_bytes")
		if !ok {
			t2Done <- 5 * GiB
		} else {
			n, _ := strconv.ParseInt(v, 10, 64)
			t2Done <- n
		}
		r()
	}()
	// Must NOT complete while t1 holds the entire 4 GiB pool.
	select {
	case got := <-t2Done:
		cancelWait()
		tRel1()
		t.Fatalf("t2 unexpectedly proceeded while pool exhausted (budget=%d)", got)
	case <-time.After(40 * time.Millisecond):
	}
	// Release t1 -> t2 wakes and receives the full 4 GiB pool (ignoring DEFAULT override).
	tRel1()
	select {
	case got := <-t2Done:
		cancelWait()
		if got != 4*GiB {
			t.Fatalf("t2 budget after wait = %d, want %d (DEFAULT ignored)", got, 4*GiB)
		}
	case <-time.After(2 * time.Second):
		cancelWait()
		t.Fatal("t2 did not wake after t1 released pool")
	}

	// Zero-charge release must never decrement or clear a live peer's reservation.
	zPool := newQueryAdmissionGateWithPool(2, 4*GiB)
	zSrv := &Server{
		cfg:       Config{MaxMemoryBytes: 0, MaxConcurrentQueries: 2, SharedQueryMemoryPoolBytes: 4 * GiB},
		admission: zPool,
	}
	zc := &connHandler{srv: zSrv, session: map[string]string{"max_memory_bytes": "2 GiB"}}
	zRel, _, _ := zc.acquireQueryAdmission(context.Background(), "SELECT * FROM hits")
	if zRel == nil {
		t.Fatal("expected zRel")
	}
	zPool.releaseQueryBudget(0)
	zPool.poolMu.Lock()
	zCnt, zBytes := zPool.reservedCount, zPool.reservedBytes
	zPool.poolMu.Unlock()
	if zCnt != 1 || zBytes != 2*GiB {
		t.Fatalf("zero-charge release corrupted peer ledger: count=%d bytes=%d want (1, %d)", zCnt, zBytes, 2*GiB)
	}
	zRel()

	// Suspended portal retains its pool reservation when execution slot releases,
	// reuses it on resume without deadlocking, and frees it on closeRows().
	pPool := newQueryAdmissionGateWithPool(2, 4*GiB)
	pSrv := &Server{
		cfg:       Config{MaxMemoryBytes: 4 * GiB, MaxConcurrentQueries: 2, SharedQueryMemoryPoolBytes: 4 * GiB},
		admission: pPool,
	}
	pc := &connHandler{srv: pSrv, session: make(map[string]string), portals: make(map[string]*portal)}
	p := &portal{owner: pc}
	pc.portals["p1"] = p
	pRel, _, _ := pc.acquireQueryAdmissionForPortal(context.Background(), "SELECT * FROM hits", p)
	if pRel == nil {
		t.Fatal("expected pRel")
	}
	pRel() // Simulate PortalSuspended releasing execution slot while cursor remains open.
	pPool.poolMu.Lock()
	heldBytes, heldCnt := pPool.reservedBytes, pPool.reservedCount
	pPool.poolMu.Unlock()
	if heldCnt != 1 || heldBytes != 4*GiB {
		t.Fatalf("suspended portal dropped reservation: count=%d bytes=%d want (1, %d)", heldCnt, heldBytes, 4*GiB)
	}
	// Resuming the suspended portal reuses its held grant without blocking.
	pRel2, aErr2, _ := pc.acquireQueryAdmissionForPortal(context.Background(), "SELECT * FROM hits", p)
	if aErr2 != nil || pRel2 == nil {
		t.Fatalf("resume suspended portal failed: relNil=%v err=%v", pRel2 == nil, aErr2)
	}
	pRel2()
	// A second distinct portal on the same connection must NOT bypass reservation or deadlock.
	pOther := &portal{owner: pc}
	p.directRows = &tdbsql.DirectRows{} // mark p as open on pc
	pOtherRel, pOtherErr, _ := pc.acquireQueryAdmissionForPortal(context.Background(), "SELECT * FROM hits", pOther)
	p.directRows = nil
	if pOtherRel != nil || !errors.Is(pOtherErr, query.ErrMemoryLimitExceeded) {
		if pOtherRel != nil {
			pOtherRel()
		}
		t.Fatalf("second portal while pool exhausted by own portal = (relNil=%v, err=%v), want ErrMemoryLimitExceeded", pOtherRel == nil, pOtherErr)
	}
	// closeRows() releases the pool reservation idempotently.
	p.closeRows()
	p.closeRows()
	pPool.poolMu.Lock()
	afterBytes, afterCnt := pPool.reservedBytes, pPool.reservedCount
	pPool.poolMu.Unlock()
	if afterCnt != 0 || afterBytes != 0 {
		t.Fatalf("closeRows leaked reservation: count=%d bytes=%d want (0, 0)", afterCnt, afterBytes)
	}
}

func TestPGWire_CopyFromStdin_EnforcesSharedPoolGrant(t *testing.T) {
	const poolBytes = 1024
	env := startTestServer(t, Config{
		DefaultEngine:              "row",
		MaxConcurrentQueries:       2,
		MaxMemoryBytes:             poolBytes,
		SharedQueryMemoryPoolBytes: poolBytes,
	})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if res := c.simpleQuery(`CREATE TABLE cp_budget_row (id bigint NOT NULL PRIMARY KEY, name text NOT NULL)`); res.err != nil {
		t.Fatalf("CREATE row table: %v", res.err)
	}
	if res := c.simpleQuery(`CREATE TABLE cp_budget_doc (_id text, body text)`); res.err != nil {
		t.Fatalf("CREATE doc table: %v", res.err)
	}

	// Row-schema COPY exceeding the 1024-byte grant must fail before publishing rows.
	_ = c.writeMsg(msgQuery, append([]byte("COPY cp_budget_row FROM STDIN (FORMAT text)"), 0))
	_ = c.w.Flush()
	expectMsg(t, c, respCopyInResponse)
	var buf bytes.Buffer
	big := strings.Repeat("x", 400)
	for i := 0; i < 6; i++ {
		fmt.Fprintf(&buf, "%d\t%s\n", i, big)
	}
	_ = c.writeMsg(msgCopyData, buf.Bytes())
	_ = c.writeMsg(msgCopyDone, nil)
	_ = c.w.Flush()

	typ, payload, err := c.readMsg()
	if err != nil || typ != respError {
		t.Fatalf("row COPY expected ErrorResponse on budget exceeded, got typ=%q err=%v", typ, err)
	}
	if pgErr := parseErrorPayload(payload); !strings.Contains(pgErr.Message, "admitted query memory budget") {
		t.Fatalf("row COPY unexpected error: %+v", pgErr)
	}
	expectReady(t, c, 'I')
	if res := c.simpleQuery("SELECT COUNT(*) FROM cp_budget_row"); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "0" {
		t.Fatalf("row COPY expected 0 rows after budget failure, got %+v", res)
	}

	// Document COPY exceeding the 1024-byte grant must fail before publishing rows.
	_ = c.writeMsg(msgQuery, append([]byte("COPY cp_budget_doc (_id, body) FROM STDIN (FORMAT text)"), 0))
	_ = c.w.Flush()
	expectMsg(t, c, respCopyInResponse)
	buf.Reset()
	for i := 0; i < 6; i++ {
		fmt.Fprintf(&buf, "d%d\t%s\n", i, big)
	}
	_ = c.writeMsg(msgCopyData, buf.Bytes())
	_ = c.writeMsg(msgCopyDone, nil)
	_ = c.w.Flush()

	typ, payload, err = c.readMsg()
	if err != nil || typ != respError {
		t.Fatalf("doc COPY expected ErrorResponse on budget exceeded, got typ=%q err=%v", typ, err)
	}
	if pgErr := parseErrorPayload(payload); !strings.Contains(pgErr.Message, "admitted query memory budget") {
		t.Fatalf("doc COPY unexpected error: %+v", pgErr)
	}
	expectReady(t, c, 'I')
	if res := c.simpleQuery("SELECT COUNT(*) FROM cp_budget_doc"); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "0" {
		t.Fatalf("doc COPY expected 0 rows after budget failure, got %+v", res)
	}
}
