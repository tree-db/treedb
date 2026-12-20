package pgwire

import (
	"testing"
	"time"
)

func TestPGWire_AdvisoryLockReleasedOnDisconnect(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	cA := dialPG(t, "tcp", env.addr, false)
	cB := dialPG(t, "tcp", env.addr, false)
	defer cB.close()
	cC := dialPG(t, "tcp", env.addr, false)
	defer cC.close()

	// Client A holds session locks 777 and 888, plus an xact lock 779 inside BEGIN.
	for _, stmt := range []string{
		`SELECT pg_advisory_lock(777)`,
		`SELECT pg_advisory_lock(888)`,
		`BEGIN`,
		`SELECT pg_advisory_xact_lock(779)`,
	} {
		if res := cA.simpleQuery(stmt); res.err != nil {
			t.Fatalf("client A %s: %s: %v", stmt, res.err.Code, res.err)
		}
	}

	// Client B (on a distinct pooled conn) cannot acquire 777 or 779.
	for _, q := range []string{`SELECT pg_try_advisory_lock(777)`, `SELECT pg_try_advisory_lock(779)`} {
		res := cB.simpleQuery(q)
		if res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "f" {
			t.Fatalf("client B %s while A connected: got %+v, want 'f'", q, res)
		}
	}

	// Client C blocks waiting for session lock 888 held by A.
	cCDone := make(chan queryResult, 1)
	go func() {
		cCDone <- cC.simpleQuery(`SELECT pg_advisory_lock(888)`)
	}()
	time.Sleep(30 * time.Millisecond)
	select {
	case res := <-cCDone:
		t.Fatalf("client C unblocked before A disconnected: %+v", res)
	default:
	}

	// Disconnect client A; pooled conn returns via cleanup() without closing driver.Conn.
	cA.close()

	// Client C must unblock promptly without waiting for another client to reuse A's conn.
	select {
	case res := <-cCDone:
		if res.err != nil {
			t.Fatalf("client C lock 888 failed after A disconnect: %s: %v", res.err.Code, res.err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("client C stayed blocked on 888 after client A disconnected")
	}
	if res := cC.simpleQuery(`SELECT pg_advisory_unlock(888)`); res.err != nil || string(res.rows[0][0]) != "t" {
		t.Fatalf("client C unlock 888: %+v", res)
	}

	// Client B must also acquire 777 (session lock) and 779 (xact lock) promptly.
	for _, q := range []string{`SELECT pg_try_advisory_lock(777)`, `SELECT pg_try_advisory_lock(779)`} {
		deadline := time.Now().Add(3 * time.Second)
		acquired := false
		for time.Now().Before(deadline) {
			res := cB.simpleQuery(q)
			if res.err != nil {
				t.Fatalf("client B %s: %s: %v", q, res.err.Code, res.err)
			}
			if len(res.rows) == 1 && string(res.rows[0][0]) == "t" {
				acquired = true
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if !acquired {
			t.Fatalf("client B could not acquire via %s after client A disconnected", q)
		}
	}
	if res := cB.simpleQuery(`SELECT pg_advisory_unlock_all()`); res.err != nil {
		t.Fatalf("client B unlock_all: %s: %v", res.err.Code, res.err)
	}
}

func TestPGWire_MultiStatementImplicitXactHoldsLock(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	cA := dialPG(t, "tcp", env.addr, false)
	defer cA.close()
	cB := dialPG(t, "tcp", env.addr, false)
	defer cB.close()

	// Client B holds key 2 so client A's second statement in one simple Query blocks.
	if res := cB.simpleQuery(`SELECT pg_advisory_lock(2)`); res.err != nil {
		t.Fatalf("client B lock 2: %s: %v", res.err.Code, res.err)
	}

	aDone := make(chan queryResult, 1)
	go func() {
		aDone <- cA.simpleQuery(`SELECT pg_advisory_xact_lock(1); SELECT pg_advisory_lock(2)`)
	}()

	// Wait until client A has executed statement 1 and holds xact lock 1 while blocked on statement 2.
	deadline := time.Now().Add(3 * time.Second)
	held := false
	for time.Now().Before(deadline) {
		res := cB.simpleQuery(`SELECT pg_try_advisory_lock(1)`)
		if res.err != nil {
			t.Fatalf("client B probe 1: %s: %v", res.err.Code, res.err)
		}
		if len(res.rows) == 1 && string(res.rows[0][0]) == "f" {
			held = true
			break
		}
		if res := cB.simpleQuery(`SELECT pg_advisory_unlock(1)`); res.err != nil {
			t.Fatalf("client B unlock temp 1: %s: %v", res.err.Code, res.err)
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !held {
		_ = cB.simpleQuery(`SELECT pg_advisory_unlock(2)`)
		t.Fatal("client A did not keep xact lock 1 held while statement 2 blocked on key 2")
	}

	// Release key 2 so client A finishes; key 1 must release immediately after the message completes.
	if res := cB.simpleQuery(`SELECT pg_advisory_unlock(2)`); res.err != nil {
		t.Fatalf("client B unlock 2: %s: %v", res.err.Code, res.err)
	}
	select {
	case res := <-aDone:
		if res.err != nil {
			t.Fatalf("client A multi-statement failed: %s: %v", res.err.Code, res.err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("client A multi-statement did not finish after unlock 2")
	}
	if res := cB.simpleQuery(`SELECT pg_try_advisory_lock(1)`); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "t" {
		t.Fatalf("client B could not acquire 1 after multi-statement finished: %+v", res)
	}
	_ = cB.simpleQuery(`SELECT pg_advisory_unlock_all()`)
	_ = cA.simpleQuery(`SELECT pg_advisory_unlock_all()`)
}

func TestPGWire_BlockedWaiterDisconnectReleasesOtherLocks(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	cA := dialPG(t, "tcp", env.addr, false)
	defer cA.close()
	cB := dialPG(t, "tcp", env.addr, false)

	// A holds key 2, B holds key 3.
	if res := cA.simpleQuery(`SELECT pg_advisory_lock(2)`); res.err != nil {
		t.Fatalf("client A lock 2: %s: %v", res.err.Code, res.err)
	}
	if res := cB.simpleQuery(`SELECT pg_advisory_lock(3)`); res.err != nil {
		t.Fatalf("client B lock 3: %s: %v", res.err.Code, res.err)
	}
	if res := cA.simpleQuery(`SELECT pg_try_advisory_lock(3)`); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "f" {
		t.Fatalf("client A unexpectedly acquired 3: %+v", res)
	}

	// B blocks waiting for A's key 2.
	if err := cB.writeMsg(msgQuery, append([]byte(`SELECT pg_advisory_lock(2)`), 0)); err != nil {
		t.Fatalf("client B write blocking query: %v", err)
	}
	if err := cB.w.Flush(); err != nil {
		t.Fatalf("client B flush blocking query: %v", err)
	}
	time.Sleep(40 * time.Millisecond)

	// Disconnect B while A continues holding key 2; B's wait must cancel and release key 3.
	cB.close()

	deadline := time.Now().Add(3 * time.Second)
	acquired := false
	for time.Now().Before(deadline) {
		res := cA.simpleQuery(`SELECT pg_try_advisory_lock(3)`)
		if res.err != nil {
			t.Fatalf("client A probe 3: %s: %v", res.err.Code, res.err)
		}
		if len(res.rows) == 1 && string(res.rows[0][0]) == "t" {
			acquired = true
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if !acquired {
		t.Fatal("client A could not acquire key 3 after blocked waiter B disconnected")
	}
	_ = cA.simpleQuery(`SELECT pg_advisory_unlock_all()`)
}

func TestPGWire_DiscardAllReleasesSessionLocks(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	cA := dialPG(t, "tcp", env.addr, false)
	defer cA.close()
	cB := dialPG(t, "tcp", env.addr, false)
	defer cB.close()

	if res := cA.simpleQuery(`SELECT pg_advisory_lock(1)`); res.err != nil {
		t.Fatalf("client A lock 1: %s: %v", res.err.Code, res.err)
	}
	if res := cB.simpleQuery(`SELECT pg_try_advisory_lock(1)`); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "f" {
		t.Fatalf("client B unexpectedly acquired 1 before DISCARD ALL: %+v", res)
	}
	if res := cA.simpleQuery(`DISCARD ALL`); res.err != nil {
		t.Fatalf("client A DISCARD ALL: %s: %v", res.err.Code, res.err)
	}
	if res := cB.simpleQuery(`SELECT pg_try_advisory_lock(1)`); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "t" {
		t.Fatalf("client B failed to acquire 1 after client A DISCARD ALL: %+v", res)
	}
	_ = cB.simpleQuery(`SELECT pg_advisory_unlock_all()`)
}

func TestPGWire_ExtendedQueryHoldsXactLockUntilSync(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	cA := dialPG(t, "tcp", env.addr, false)
	defer cA.close()
	cB := dialPG(t, "tcp", env.addr, false)
	defer cB.close()

	// Send Parse + Bind + Execute + Flush (no Sync yet).
	cA.writeParse("", `SELECT pg_advisory_xact_lock(1201)`, nil)
	cA.writeBind("", "", nil, nil, nil)
	cA.writeExecute("", 0)
	if err := cA.writeMsg(msgFlush, nil); err != nil {
		t.Fatalf("write Flush: %v", err)
	}
	if err := cA.w.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}

	// Drain responses up to CommandComplete (no ReadyForQuery until Sync).
	for {
		typ, payload, err := cA.readMsg()
		if err != nil {
			t.Fatalf("read extended response: %v", err)
		}
		if typ == respError {
			t.Fatalf("unexpected error response: %+v", parseErrorPayload(payload))
		}
		if typ == respCommandComplete {
			break
		}
	}

	// Between Execute and Sync, the xact lock MUST remain held.
	if res := cB.simpleQuery(`SELECT pg_try_advisory_lock(1201)`); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "f" {
		t.Fatalf("client B acquired 1201 before client A sent Sync: %+v", res)
	}

	// Sync commits the implicit transaction and releases 1201.
	cA.writeSync()
	if res := cA.readUntilReady(t); res.err != nil {
		t.Fatalf("client A Sync failed: %s: %v", res.err.Code, res.err)
	}
	if res := cB.simpleQuery(`SELECT pg_try_advisory_lock(1201)`); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "t" {
		t.Fatalf("client B could not acquire 1201 after client A Sync: %+v", res)
	}
	_ = cB.simpleQuery(`SELECT pg_advisory_unlock_all()`)
}

func TestPGWire_MultiStatementTxnBoundaries(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	cA := dialPG(t, "tcp", env.addr, false)
	defer cA.close()
	cB := dialPG(t, "tcp", env.addr, false)
	defer cB.close()

	// Case 1: SELECT pg_advisory_xact_lock(1202); COMMIT; SELECT pg_advisory_lock(1203)
	// COMMIT must release 1202 even while statement 3 blocks on 1203.
	if res := cB.simpleQuery(`SELECT pg_advisory_lock(1203)`); res.err != nil {
		t.Fatalf("client B lock 1203: %s: %v", res.err.Code, res.err)
	}
	aDone := make(chan queryResult, 1)
	go func() {
		aDone <- cA.simpleQuery(`SELECT pg_advisory_xact_lock(1202); COMMIT; SELECT pg_advisory_lock(1203)`)
	}()

	// Wait until 1202 is released after COMMIT while statement 3 blocks on 1203.
	time.Sleep(60 * time.Millisecond)
	if res := cB.simpleQuery(`SELECT pg_try_advisory_lock(1202)`); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "t" {
		_ = cB.simpleQuery(`SELECT pg_advisory_unlock(1203)`)
		t.Fatalf("COMMIT inside multi-statement did not release xact lock 1202: %+v", res)
	}
	_ = cB.simpleQuery(`SELECT pg_advisory_unlock(1202)`)
	_ = cB.simpleQuery(`SELECT pg_advisory_unlock(1203)`)
	select {
	case res := <-aDone:
		if res.err != nil {
			t.Fatalf("case 1 client A failed: %s: %v", res.err.Code, res.err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("case 1 client A did not complete")
	}
	_ = cA.simpleQuery(`SELECT pg_advisory_unlock_all()`)

	// Case 2: Message starting inside an explicit tx and continuing after COMMIT.
	for _, stmt := range []string{`BEGIN`, `SELECT pg_advisory_xact_lock(1204)`} {
		if res := cA.simpleQuery(stmt); res.err != nil {
			t.Fatalf("case 2 setup %s: %s: %v", stmt, res.err.Code, res.err)
		}
	}
	if res := cB.simpleQuery(`SELECT pg_advisory_lock(1206)`); res.err != nil {
		t.Fatalf("client B lock 1206: %s: %v", res.err.Code, res.err)
	}
	aDone2 := make(chan queryResult, 1)
	go func() {
		aDone2 <- cA.simpleQuery(`COMMIT; SELECT pg_advisory_xact_lock(1205); SELECT pg_advisory_lock(1206)`)
	}()

	// Wait until client A has committed 1204 and acquired 1205 while blocked on 1206.
	deadline := time.Now().Add(3 * time.Second)
	held1205 := false
	for time.Now().Before(deadline) {
		res := cB.simpleQuery(`SELECT pg_try_advisory_lock(1205)`)
		if res.err != nil {
			t.Fatalf("client B probe 1205: %s: %v", res.err.Code, res.err)
		}
		if len(res.rows) == 1 && string(res.rows[0][0]) == "f" {
			held1205 = true
			break
		}
		_ = cB.simpleQuery(`SELECT pg_advisory_unlock(1205)`)
		time.Sleep(5 * time.Millisecond)
	}
	if !held1205 {
		_ = cB.simpleQuery(`SELECT pg_advisory_unlock(1206)`)
		t.Fatal("post-COMMIT xact lock 1205 was not held while final statement blocked on 1206")
	}
	// Pre-COMMIT lock 1204 must already be free.
	if res := cB.simpleQuery(`SELECT pg_try_advisory_lock(1204)`); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "t" {
		_ = cB.simpleQuery(`SELECT pg_advisory_unlock(1206)`)
		t.Fatalf("pre-COMMIT lock 1204 was not released: %+v", res)
	}
	_ = cB.simpleQuery(`SELECT pg_advisory_unlock(1204)`)
	_ = cB.simpleQuery(`SELECT pg_advisory_unlock(1206)`)
	select {
	case res := <-aDone2:
		if res.err != nil {
			t.Fatalf("case 2 client A failed: %s: %v", res.err.Code, res.err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("case 2 client A did not complete")
	}
	// Post-message, 1205 must be released.
	if res := cB.simpleQuery(`SELECT pg_try_advisory_lock(1205)`); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "t" {
		t.Fatalf("post-COMMIT lock 1205 was not released after message finished: %+v", res)
	}
	_ = cB.simpleQuery(`SELECT pg_advisory_unlock_all()`)
	_ = cA.simpleQuery(`SELECT pg_advisory_unlock_all()`)
}

func TestPGWire_ConstrainedDMLPreservesOuterXactLock(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	cA := dialPG(t, "tcp", env.addr, false)
	defer cA.close()
	cB := dialPG(t, "tcp", env.addr, false)
	defer cB.close()

	if res := cA.simpleQuery(`CREATE TABLE adv_chk (id BIGINT CHECK (id > 0))`); res.err != nil {
		t.Fatalf("CREATE TABLE adv_chk: %s: %v", res.err.Code, res.err)
	}
	if res := cB.simpleQuery(`SELECT pg_advisory_lock(1302)`); res.err != nil {
		t.Fatalf("client B lock 1302: %s: %v", res.err.Code, res.err)
	}

	aDone := make(chan queryResult, 1)
	go func() {
		aDone <- cA.simpleQuery(`SELECT pg_advisory_xact_lock(1301); INSERT INTO adv_chk (id) VALUES (1); SELECT pg_advisory_lock(1302)`)
	}()

	// Wait until client A has acquired 1301, completed the constrained INSERT, and blocked on 1302.
	deadline := time.Now().Add(3 * time.Second)
	held := false
	for time.Now().Before(deadline) {
		res := cB.simpleQuery(`SELECT pg_try_advisory_lock(1301)`)
		if res.err != nil {
			t.Fatalf("client B probe 1301: %s: %v", res.err.Code, res.err)
		}
		if len(res.rows) == 1 && string(res.rows[0][0]) == "f" {
			held = true
			break
		}
		_ = cB.simpleQuery(`SELECT pg_advisory_unlock(1301)`)
		time.Sleep(5 * time.Millisecond)
	}
	if !held {
		_ = cB.simpleQuery(`SELECT pg_advisory_unlock(1302)`)
		t.Fatal("constrained INSERT released outer xact lock 1301 before final statement finished")
	}

	// Verify 1301 is still held after the INSERT has already committed its row.
	if res := cB.simpleQuery(`SELECT COUNT(*) FROM adv_chk`); res.err == nil && len(res.rows) == 1 && string(res.rows[0][0]) == "1" {
		if probe := cB.simpleQuery(`SELECT pg_try_advisory_lock(1301)`); probe.err != nil || len(probe.rows) != 1 || string(probe.rows[0][0]) != "f" {
			_ = cB.simpleQuery(`SELECT pg_advisory_unlock(1302)`)
			t.Fatalf("1301 became free after constrained INSERT committed: %+v", probe)
		}
	}

	_ = cB.simpleQuery(`SELECT pg_advisory_unlock(1302)`)
	select {
	case res := <-aDone:
		if res.err != nil {
			t.Fatalf("client A multi-statement failed: %s: %v", res.err.Code, res.err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("client A did not complete after unlock 1302")
	}
	if res := cB.simpleQuery(`SELECT pg_try_advisory_lock(1301)`); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "t" {
		t.Fatalf("1301 was not released after message finished: %+v", res)
	}
	_ = cB.simpleQuery(`SELECT pg_advisory_unlock_all()`)
	_ = cA.simpleQuery(`SELECT pg_advisory_unlock_all()`)
}
