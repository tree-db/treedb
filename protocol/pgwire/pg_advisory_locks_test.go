package pgwire

import (
	"encoding/binary"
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

	// Wait until the INSERT has committed its row, then verify 1301 is still held.
	insertDeadline := time.Now().Add(3 * time.Second)
	inserted := false
	for time.Now().Before(insertDeadline) {
		res := cB.simpleQuery(`SELECT COUNT(*) FROM adv_chk`)
		if res.err != nil {
			_ = cB.simpleQuery(`SELECT pg_advisory_unlock(1302)`)
			t.Fatalf("client B COUNT adv_chk: %s: %v", res.err.Code, res.err)
		}
		if len(res.rows) == 1 && string(res.rows[0][0]) == "1" {
			inserted = true
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !inserted {
		_ = cB.simpleQuery(`SELECT pg_advisory_unlock(1302)`)
		t.Fatal("constrained INSERT row did not become visible before lock-retention check")
	}
	if probe := cB.simpleQuery(`SELECT pg_try_advisory_lock(1301)`); probe.err != nil || len(probe.rows) != 1 || string(probe.rows[0][0]) != "f" {
		_ = cB.simpleQuery(`SELECT pg_advisory_unlock(1302)`)
		t.Fatalf("1301 became free after constrained INSERT committed: %+v", probe)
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

func TestPGWire_FailedExplicitTxReleasesXactLocks(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	cA := dialPG(t, "tcp", env.addr, false)
	defer cA.close()
	cB := dialPG(t, "tcp", env.addr, false)
	defer cB.close()

	// Case 1: Simple query failure inside explicit tx releases xact lock (1501), preserves session lock (1502).
	for _, stmt := range []string{`BEGIN`, `SELECT pg_advisory_xact_lock(1501)`, `SELECT pg_advisory_lock(1502)`} {
		if res := cA.simpleQuery(stmt); res.err != nil {
			t.Fatalf("simple setup %s: %s: %v", stmt, res.err.Code, res.err)
		}
	}
	if res := cA.simpleQuery(`SELECT pg_advisory_lock('bad')`); res.err == nil {
		t.Fatal("expected error for invalid lock key")
	}
	if res := cB.simpleQuery(`SELECT pg_try_advisory_lock(1501)`); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "t" {
		t.Fatalf("failed simple tx did not release xact lock 1501: %+v", res)
	}
	if res := cB.simpleQuery(`SELECT pg_try_advisory_lock(1502)`); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "f" {
		t.Fatalf("failed simple tx unexpectedly released session lock 1502: %+v", res)
	}
	_ = cB.simpleQuery(`SELECT pg_advisory_unlock_all()`)
	_ = cA.simpleQuery(`ROLLBACK`)
	_ = cA.simpleQuery(`SELECT pg_advisory_unlock_all()`)

	// Case 2: Extended query failure inside explicit tx releases xact lock (1503).
	for _, stmt := range []string{`BEGIN`, `SELECT pg_advisory_xact_lock(1503)`} {
		if res := cA.simpleQuery(stmt); res.err != nil {
			t.Fatalf("ext setup %s: %s: %v", stmt, res.err.Code, res.err)
		}
	}
	cA.writeParse("", `SELECT pg_advisory_lock('bad')`, nil)
	cA.writeBind("", "", nil, nil, nil)
	cA.writeExecute("", 0)
	cA.writeSync()
	if res := cA.readUntilReady(t); res.err == nil {
		t.Fatal("expected extended query error")
	}
	if res := cB.simpleQuery(`SELECT pg_try_advisory_lock(1503)`); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "t" {
		t.Fatalf("failed extended tx did not release xact lock 1503: %+v", res)
	}
	_ = cB.simpleQuery(`SELECT pg_advisory_unlock_all()`)
	_ = cA.simpleQuery(`ROLLBACK`)

	// Case 3: Failure after SAVEPOINT releases post-savepoint xact lock (1505), preserves pre-savepoint (1504).
	for _, stmt := range []string{`BEGIN`, `SELECT pg_advisory_xact_lock(1504)`, `SAVEPOINT sp1`, `SELECT pg_advisory_xact_lock(1505)`} {
		if res := cA.simpleQuery(stmt); res.err != nil {
			t.Fatalf("sp setup %s: %s: %v", stmt, res.err.Code, res.err)
		}
	}
	if res := cA.simpleQuery(`SELECT pg_advisory_lock('bad')`); res.err == nil {
		t.Fatal("expected savepoint error")
	}
	if res := cB.simpleQuery(`SELECT pg_try_advisory_lock(1505)`); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "t" {
		t.Fatalf("post-savepoint xact lock 1505 not released on error: %+v", res)
	}
	if res := cB.simpleQuery(`SELECT pg_try_advisory_lock(1504)`); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "f" {
		t.Fatalf("pre-savepoint xact lock 1504 unexpectedly released on error: %+v", res)
	}
	_ = cB.simpleQuery(`SELECT pg_advisory_unlock_all()`)
	_ = cA.simpleQuery(`ROLLBACK`)
}

func TestPGWire_ExplicitTxDeadlockVictimUnblocksSurvivor(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	cA := dialPG(t, "tcp", env.addr, false)
	defer cA.close()
	cB := dialPG(t, "tcp", env.addr, false)
	defer cB.close()

	for _, stmt := range []string{`BEGIN`, `SELECT pg_advisory_xact_lock(1601)`} {
		if res := cA.simpleQuery(stmt); res.err != nil {
			t.Fatalf("cA %s: %s: %v", stmt, res.err.Code, res.err)
		}
	}
	for _, stmt := range []string{`BEGIN`, `SELECT pg_advisory_xact_lock(1602)`} {
		if res := cB.simpleQuery(stmt); res.err != nil {
			t.Fatalf("cB %s: %s: %v", stmt, res.err.Code, res.err)
		}
	}

	aDone := make(chan queryResult, 1)
	go func() {
		aDone <- cA.simpleQuery(`SELECT pg_advisory_xact_lock(1602)`)
	}()
	time.Sleep(40 * time.Millisecond)

	// cB becomes the deadlock victim (40P01) and must release 1602 immediately without ROLLBACK/disconnect.
	victimRes := cB.simpleQuery(`SELECT pg_advisory_xact_lock(1601)`)
	if victimRes.err == nil || victimRes.err.Code != "40P01" {
		t.Fatalf("expected 40P01 deadlock error for cB, got %+v", victimRes)
	}

	select {
	case res := <-aDone:
		if res.err != nil {
			t.Fatalf("surviving cA failed after deadlock victim aborted: %s: %v", res.err.Code, res.err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("surviving cA stayed blocked after deadlock victim received 40P01")
	}
	_ = cA.simpleQuery(`COMMIT`)
	_ = cB.simpleQuery(`ROLLBACK`)
}

func TestPGWire_AdvisoryLockBoolOIDAndBinary(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	q := `SELECT pg_try_advisory_lock(1701), pg_catalog.pg_try_advisory_lock_shared(1701), pg_try_advisory_xact_lock(1701), pg_try_advisory_xact_lock_shared(1701), pg_advisory_unlock(1701), pg_advisory_unlock_shared(1701)`
	c.writeParse("", q, nil)
	c.writeBind("", "", nil, nil, []int16{1})
	c.writeDescribe('P', "")
	c.writeExecute("", 0)
	c.writeSync()

	var (
		colOIDs []uint32
		rowData [][]byte
		want    = []byte{1}
	)
	for {
		typ, payload, err := c.readMsg()
		if err != nil {
			t.Fatalf("readMsg: %v", err)
		}
		switch typ {
		case respError:
			t.Fatalf("unexpected error: %+v", parseErrorPayload(payload))
		case respRowDescription:
			for _, cd := range parseRowDescription(payload) {
				colOIDs = append(colOIDs, cd.OID)
			}
		case respDataRow:
			rowData = parseDataRow(payload)
		case respReadyForQuery:
			goto done
		}
	}
done:
	if len(colOIDs) != 6 {
		t.Fatalf("colOIDs len = %d, want 6 (%v)", len(colOIDs), colOIDs)
	}
	for i, oid := range colOIDs {
		if oid != OIDBool {
			t.Fatalf("col %d OID = %d, want OIDBool (%d)", i, oid, OIDBool)
		}
	}
	if len(rowData) != 6 {
		t.Fatalf("rowData len = %d, want 6", len(rowData))
	}
	for i, cell := range rowData {
		if len(cell) != 1 || cell[0] != want[0] {
			t.Fatalf("col %d binary bool = %x, want 01", i, cell)
		}
	}
	// Also verify false binary byte (0x00) for unlocking an unheld key.
	c.writeParse("", `SELECT pg_advisory_unlock(1701)`, nil)
	c.writeBind("", "", nil, nil, []int16{1})
	c.writeExecute("", 0)
	c.writeSync()
	var falseCell []byte
	for {
		typ, payload, err := c.readMsg()
		if err != nil {
			t.Fatalf("readMsg false: %v", err)
		}
		if typ == respError {
			t.Fatalf("unexpected error false: %+v", parseErrorPayload(payload))
		}
		if typ == respDataRow {
			cells := parseDataRow(payload)
			falseCell = cells[0]
		}
		if typ == respReadyForQuery {
			break
		}
	}
	if len(falseCell) != 1 || falseCell[0] != 0x00 {
		t.Fatalf("false binary bool = %x, want 00", falseCell)
	}
}

func TestPGWire_DeadlockRejectsRollbackToSavepoint(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	cA := dialPG(t, "tcp", env.addr, false)
	defer cA.close()
	cB := dialPG(t, "tcp", env.addr, false)
	defer cB.close()

	for _, stmt := range []string{`BEGIN`, `SELECT pg_advisory_xact_lock(1901)`, `SAVEPOINT s1`} {
		if res := cA.simpleQuery(stmt); res.err != nil {
			t.Fatalf("cA %s: %s: %v", stmt, res.err.Code, res.err)
		}
	}
	for _, stmt := range []string{`BEGIN`, `SELECT pg_advisory_xact_lock(1902)`} {
		if res := cB.simpleQuery(stmt); res.err != nil {
			t.Fatalf("cB %s: %s: %v", stmt, res.err.Code, res.err)
		}
	}

	bDone := make(chan queryResult, 1)
	go func() {
		bDone <- cB.simpleQuery(`SELECT pg_advisory_xact_lock(1901)`)
	}()
	time.Sleep(40 * time.Millisecond)

	// cA hits deadlock (40P01) which aborts the whole transaction and releases 1901.
	res := cA.simpleQuery(`SELECT pg_advisory_xact_lock(1902)`)
	if res.err == nil || res.err.Code != "40P01" {
		t.Fatalf("expected 40P01 for cA, got %+v", res)
	}

	// cB unblocks immediately.
	select {
	case bRes := <-bDone:
		if bRes.err != nil {
			t.Fatalf("surviving cB failed: %s: %v", bRes.err.Code, bRes.err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("surviving cB stayed blocked after cA deadlock")
	}

	// cA must NOT be allowed to resume via ROLLBACK TO SAVEPOINT s1.
	spRes := cA.simpleQuery(`ROLLBACK TO SAVEPOINT s1`)
	if spRes.err == nil || spRes.err.Code != "25P02" {
		t.Fatalf("expected 25P02 rejecting ROLLBACK TO SAVEPOINT after deadlock, got %+v", spRes)
	}

	// Full ROLLBACK restores idle cleanly, and subsequent BEGIN/SAVEPOINT/ROLLBACK TO works again.
	if rbRes := cA.simpleQuery(`ROLLBACK`); rbRes.err != nil {
		t.Fatalf("full ROLLBACK failed: %s: %v", rbRes.err.Code, rbRes.err)
	}
	for _, stmt := range []string{`BEGIN`, `SAVEPOINT s2`, `ROLLBACK TO SAVEPOINT s2`, `ROLLBACK`} {
		if okRes := cA.simpleQuery(stmt); okRes.err != nil {
			t.Fatalf("post-recovery %s failed: %s: %v", stmt, okRes.err.Code, okRes.err)
		}
	}
	_ = cB.simpleQuery(`COMMIT`)
}

func TestPGWire_StorageFallbackPreservesOuterXactLock(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	cA := dialPG(t, "tcp", env.addr, false)
	defer cA.close()
	cB := dialPG(t, "tcp", env.addr, false)
	defer cB.close()

	if res := cA.simpleQuery(`CREATE TABLE adv_fb (id BIGINT)`); res.err != nil {
		t.Fatalf("CREATE TABLE adv_fb: %s: %v", res.err.Code, res.err)
	}

	drainToCmdComplete := func(c *pgClient, label string) {
		t.Helper()
		for {
			typ, payload, err := c.readMsg()
			if err != nil {
				t.Fatalf("%s readMsg: %v", label, err)
			}
			if typ == respError {
				t.Fatalf("%s unexpected error: %+v", label, parseErrorPayload(payload))
			}
			if typ == respCommandComplete {
				return
			}
		}
	}

	// Step 1: acquire xact lock 2201 in extended query (no Sync).
	cA.writeParse("", `SELECT pg_advisory_xact_lock(2201)`, nil)
	cA.writeBind("", "", nil, nil, nil)
	cA.writeExecute("", 0)
	if err := cA.writeMsg(msgFlush, nil); err != nil {
		t.Fatal(err)
	}
	if err := cA.w.Flush(); err != nil {
		t.Fatal(err)
	}
	drainToCmdComplete(cA, "lock 2201")

	// Step 2: INSERT into legacy template-v1 row table triggers rollbackStorageAttempt fallback.
	cA.writeParse("", `INSERT INTO adv_fb (id) VALUES (1)`, nil)
	cA.writeBind("", "", nil, nil, nil)
	cA.writeExecute("", 0)
	if err := cA.writeMsg(msgFlush, nil); err != nil {
		t.Fatal(err)
	}
	if err := cA.w.Flush(); err != nil {
		t.Fatal(err)
	}
	drainToCmdComplete(cA, "fallback insert")

	// Step 3: BEFORE Sync, xact lock 2201 MUST still be held.
	if res := cB.simpleQuery(`SELECT pg_try_advisory_lock(2201)`); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "f" {
		t.Fatalf("storage fallback released outer xact lock 2201 before Sync: %+v", res)
	}

	// Step 4: Sync ends the implicit cycle and releases 2201.
	cA.writeSync()
	if res := cA.readUntilReady(t); res.err != nil {
		t.Fatalf("cA Sync failed: %s: %v", res.err.Code, res.err)
	}
	if res := cB.simpleQuery(`SELECT pg_try_advisory_lock(2201)`); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "t" {
		t.Fatalf("cB could not acquire 2201 after Sync: %+v", res)
	}
	_ = cB.simpleQuery(`SELECT pg_advisory_unlock_all()`)
}

func TestPGWire_StmtKindExecHoldsXactLockUntilSync(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	cA := dialPG(t, "tcp", env.addr, false)
	defer cA.close()
	cB := dialPG(t, "tcp", env.addr, false)
	defer cB.close()

	if res := cA.simpleQuery(`CREATE TABLE adv_exec (ok BOOLEAN)`); res.err != nil {
		t.Fatalf("CREATE TABLE adv_exec: %s: %v", res.err.Code, res.err)
	}

	// Execute INSERT (stmtKindExec) calling pg_try_advisory_xact_lock(2401) without Sync.
	cA.writeParse("", `INSERT INTO adv_exec (ok) VALUES (pg_try_advisory_xact_lock(2401))`, nil)
	cA.writeBind("", "", nil, nil, nil)
	cA.writeExecute("", 0)
	if err := cA.writeMsg(msgFlush, nil); err != nil {
		t.Fatal(err)
	}
	if err := cA.w.Flush(); err != nil {
		t.Fatal(err)
	}
	for {
		typ, payload, err := cA.readMsg()
		if err != nil {
			t.Fatalf("readMsg: %v", err)
		}
		if typ == respError {
			t.Fatalf("unexpected error: %+v", parseErrorPayload(payload))
		}
		if typ == respCommandComplete {
			break
		}
	}

	// Before Sync, 2401 MUST stay held.
	if res := cB.simpleQuery(`SELECT pg_try_advisory_lock(2401)`); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "f" {
		t.Fatalf("cB acquired 2401 before Sync after stmtKindExec INSERT: %+v", res)
	}

	// After Sync, 2401 is released.
	cA.writeSync()
	if res := cA.readUntilReady(t); res.err != nil {
		t.Fatalf("cA Sync: %s: %v", res.err.Code, res.err)
	}
	if res := cB.simpleQuery(`SELECT pg_try_advisory_lock(2401)`); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "t" {
		t.Fatalf("cB could not acquire 2401 after Sync: %+v", res)
	}
	_ = cB.simpleQuery(`SELECT pg_advisory_unlock_all()`)
}

func TestPGWire_AdvisoryLockParamOIDInferenceAndBinaryBind(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	parseParamOIDs := func(payload []byte) []uint32 {
		n := int(binary.BigEndian.Uint16(payload[:2]))
		out := make([]uint32, n)
		for i := range n {
			out[i] = binary.BigEndian.Uint32(payload[2+i*4 : 6+i*4])
		}
		return out
	}

	// 1-arg without client-supplied param OIDs -> inferred OIDInt8 (20).
	c.writeParse("", `SELECT pg_try_advisory_lock($1)`, nil)
	c.writeDescribe('S', "")
	b8 := make([]byte, 8)
	binary.BigEndian.PutUint64(b8, 2501)
	c.writeBind("", "", []int16{1}, [][]byte{b8}, []int16{1})
	c.writeExecute("", 0)
	c.writeSync()

	var paramOIDs []uint32
	var cell []byte
	for {
		typ, payload, err := c.readMsg()
		if err != nil {
			t.Fatalf("1-arg readMsg: %v", err)
		}
		switch typ {
		case respError:
			t.Fatalf("1-arg unexpected error: %+v", parseErrorPayload(payload))
		case respParamDescription:
			paramOIDs = parseParamOIDs(payload)
		case respDataRow:
			cell = parseDataRow(payload)[0]
		case respReadyForQuery:
			goto done1
		}
	}
done1:
	if len(paramOIDs) != 1 || paramOIDs[0] != OIDInt8 {
		t.Fatalf("1-arg paramOIDs = %v, want [%d]", paramOIDs, OIDInt8)
	}
	if len(cell) != 1 || cell[0] != 0x01 {
		t.Fatalf("1-arg binary bool = %x, want 01", cell)
	}

	// 2-arg pg_catalog.-qualified without client-supplied param OIDs -> [OIDInt4, OIDInt4].
	c.writeParse("", `SELECT pg_catalog.pg_try_advisory_lock($1, $2)`, nil)
	c.writeDescribe('S', "")
	p1 := make([]byte, 4)
	p2 := make([]byte, 4)
	binary.BigEndian.PutUint32(p1, 7)
	binary.BigEndian.PutUint32(p2, 9)
	c.writeBind("", "", []int16{1, 1}, [][]byte{p1, p2}, []int16{1})
	c.writeExecute("", 0)
	c.writeSync()

	paramOIDs = nil
	cell = nil
	for {
		typ, payload, err := c.readMsg()
		if err != nil {
			t.Fatalf("2-arg readMsg: %v", err)
		}
		switch typ {
		case respError:
			t.Fatalf("2-arg unexpected error: %+v", parseErrorPayload(payload))
		case respParamDescription:
			paramOIDs = parseParamOIDs(payload)
		case respDataRow:
			cell = parseDataRow(payload)[0]
		case respReadyForQuery:
			goto done2
		}
	}
done2:
	if len(paramOIDs) != 2 || paramOIDs[0] != OIDInt4 || paramOIDs[1] != OIDInt4 {
		t.Fatalf("2-arg paramOIDs = %v, want [%d %d]", paramOIDs, OIDInt4, OIDInt4)
	}
	if len(cell) != 1 || cell[0] != 0x01 {
		t.Fatalf("2-arg binary bool = %x, want 01", cell)
	}
	_ = c.simpleQuery(`SELECT pg_advisory_unlock_all()`)
}

func TestPGWire_AdvisoryLockInsertValueParamOIDInference(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	if res := c.simpleQuery(`CREATE TABLE adv_exec (ok BOOLEAN)`); res.err != nil {
		t.Fatalf("CREATE TABLE adv_exec: %s: %v", res.err.Code, res.err)
	}

	parseParamOIDs := func(payload []byte) []uint32 {
		n := int(binary.BigEndian.Uint16(payload[:2]))
		out := make([]uint32, n)
		for i := range n {
			out[i] = binary.BigEndian.Uint32(payload[2+i*4 : 6+i*4])
		}
		return out
	}

	c.writeParse("", `INSERT INTO adv_exec(ok) VALUES (pg_try_advisory_lock($1))`, nil)
	c.writeDescribe('S', "")
	b8 := make([]byte, 8)
	binary.BigEndian.PutUint64(b8, 2509)
	c.writeBind("", "", []int16{1}, [][]byte{b8}, nil)
	c.writeExecute("", 0)
	c.writeSync()

	var paramOIDs []uint32
	for {
		typ, payload, err := c.readMsg()
		if err != nil {
			t.Fatalf("readMsg: %v", err)
		}
		switch typ {
		case respError:
			t.Fatalf("INSERT advisory binary param unexpected error: %+v", parseErrorPayload(payload))
		case respParamDescription:
			paramOIDs = parseParamOIDs(payload)
		case respReadyForQuery:
			goto done
		}
	}
done:
	if len(paramOIDs) != 1 || paramOIDs[0] != OIDInt8 {
		t.Fatalf("INSERT advisory paramOIDs = %v, want [%d]", paramOIDs, OIDInt8)
	}
	res := c.simpleQuery(`SELECT ok FROM adv_exec`)
	if res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "t" {
		t.Fatalf("adv_exec rows = %+v, err = %v; want [[t]]", res.rows, res.err)
	}
	_ = c.simpleQuery(`SELECT pg_advisory_unlock_all()`)
}

func TestPGWire_AdvisoryLockTextRangeErrorSQLState22003(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	cases := []struct {
		name  string
		query string
		args  [][]byte
		want  string
	}{
		{name: "int4_overflow", query: `SELECT pg_try_advisory_lock($1, $2)`, args: [][]byte{[]byte("2147483648"), []byte("1")}, want: "22003"},
		{name: "int4_syntax", query: `SELECT pg_try_advisory_lock($1, $2)`, args: [][]byte{[]byte("notanint"), []byte("1")}, want: "22P02"},
		{name: "int8_overflow", query: `SELECT pg_try_advisory_lock($1)`, args: [][]byte{[]byte("9223372036854775808")}, want: "22003"},
		{name: "int8_syntax", query: `SELECT pg_try_advisory_lock($1)`, args: [][]byte{[]byte("notabigint")}, want: "22P02"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fmts := make([]int16, len(tc.args))
			c.writeParse("", tc.query, nil)
			c.writeBind("", "", fmts, tc.args, nil)
			c.writeExecute("", 0)
			c.writeSync()
			var gotCode string
			for {
				typ, payload, err := c.readMsg()
				if err != nil {
					t.Fatalf("readMsg: %v", err)
				}
				if typ == respError {
					gotCode = parseErrorPayload(payload).Code
				}
				if typ == respReadyForQuery {
					break
				}
			}
			if gotCode != tc.want {
				t.Fatalf("%s: SQLSTATE = %q, want %q", tc.name, gotCode, tc.want)
			}
		})
	}
}

func TestPGWire_BeginPreservesExecutedQueryForAdvScope(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	cA := dialPG(t, "tcp", env.addr, false)
	defer cA.close()
	cB := dialPG(t, "tcp", env.addr, false)
	defer cB.close()

	// Acquire xact lock 2701 in extended query (no Sync yet), then promote via BEGIN.
	cA.writeParse("", `SELECT pg_advisory_xact_lock(2701)`, nil)
	cA.writeBind("", "", nil, nil, nil)
	cA.writeExecute("", 0)
	if err := cA.writeMsg(msgFlush, nil); err != nil {
		t.Fatal(err)
	}
	if err := cA.w.Flush(); err != nil {
		t.Fatal(err)
	}
	for {
		typ, payload, err := cA.readMsg()
		if err != nil {
			t.Fatalf("readMsg: %v", err)
		}
		if typ == respError {
			t.Fatalf("unexpected error: %+v", parseErrorPayload(payload))
		}
		if typ == respCommandComplete {
			break
		}
	}

	cA.writeParse("", `BEGIN`, nil)
	cA.writeBind("", "", nil, nil, nil)
	cA.writeExecute("", 0)
	cA.writeSync()
	if res := cA.readUntilReady(t); res.err != nil {
		t.Fatalf("BEGIN promote failed: %s: %v", res.err.Code, res.err)
	}

	// SET TRANSACTION ISOLATION LEVEL must be rejected with 25001 because
	// a query already executed in the promoted advisory scope.
	setRes := cA.simpleQuery(`SET TRANSACTION ISOLATION LEVEL SERIALIZABLE`)
	if setRes.err == nil || setRes.err.Code != "25001" {
		t.Fatalf("expected 25001 rejecting SET TRANSACTION ISOLATION LEVEL, got %+v", setRes)
	}
	_ = cA.simpleQuery(`ROLLBACK`)
	if res := cB.simpleQuery(`SELECT pg_try_advisory_lock(2701)`); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "t" {
		t.Fatalf("cB could not acquire 2701 after ROLLBACK: %+v", res)
	}
	_ = cB.simpleQuery(`SELECT pg_advisory_unlock_all()`)

	// SET (without any xact advisory lock) followed by BEGIN MUST still allow
	// SET TRANSACTION ISOLATION LEVEL SERIALIZABLE.
	if res := cA.simpleQuery(`SET application_name = 'test'; BEGIN; SET TRANSACTION ISOLATION LEVEL SERIALIZABLE`); res.err != nil {
		t.Fatalf("SET + BEGIN + SET TRANSACTION ISOLATION LEVEL failed: %s: %v", res.err.Code, res.err)
	}
	_ = cA.simpleQuery(`ROLLBACK`)
}

func TestPGWire_ExtendedInsertSelectFallbackSingleHold(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	cA := dialPG(t, "tcp", env.addr, false)
	defer cA.close()
	cB := dialPG(t, "tcp", env.addr, false)
	defer cB.close()

	// Legacy template-v1 target triggers ErrTxnUnsupportedSchema -> rollbackStorageAttempt fallback.
	if res := cA.simpleQuery(`CREATE TABLE adv_ins_sel (ok BOOLEAN)`); res.err != nil {
		t.Fatalf("CREATE TABLE adv_ins_sel: %s: %v", res.err.Code, res.err)
	}

	cA.writeParse("", `INSERT INTO adv_ins_sel (ok) SELECT pg_try_advisory_lock(2901)`, nil)
	cA.writeBind("", "", nil, nil, nil)
	cA.writeExecute("", 0)
	cA.writeSync()
	if res := cA.readUntilReady(t); res.err != nil {
		t.Fatalf("extended INSERT ... SELECT failed: %s: %v", res.err.Code, res.err)
	}

	// Verify stored value is true.
	if res := cA.simpleQuery(`SELECT ok FROM adv_ins_sel`); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "t" {
		t.Fatalf("expected stored ok='t', got %+v", res)
	}

	// A single unlock MUST release the lock completely (fallback must not double-acquire).
	if res := cA.simpleQuery(`SELECT pg_advisory_unlock(2901)`); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "t" {
		t.Fatalf("cA first unlock failed: %+v", res)
	}
	if res := cB.simpleQuery(`SELECT pg_try_advisory_lock(2901)`); res.err != nil || len(res.rows) != 1 || string(res.rows[0][0]) != "t" {
		t.Fatalf("cB could not acquire 2901 after single unlock (fallback double-acquired!): %+v", res)
	}
	_ = cB.simpleQuery(`SELECT pg_advisory_unlock_all()`)
}

func TestPGWire_AdvisoryLockVoidOIDAndEmptyPayload(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	c := dialPG(t, "tcp", env.addr, false)
	defer c.close()

	parseDataRowLengths := func(payload []byte) []int32 {
		n := int(binary.BigEndian.Uint16(payload[:2]))
		off := 2
		lens := make([]int32, n)
		for i := range n {
			l := int32(binary.BigEndian.Uint32(payload[off : off+4]))
			off += 4
			lens[i] = l
			if l > 0 {
				off += int(l)
			}
		}
		return lens
	}

	q := `SELECT pg_advisory_lock(3301), pg_catalog.pg_advisory_lock_shared(3301), pg_advisory_xact_lock(3301), pg_advisory_xact_lock_shared(3301), pg_advisory_unlock_all(), pg_advisory_lock(NULL)`
	for _, fmtCode := range []int16{FormatText, FormatBinary} {
		c.writeParse("", q, nil)
		c.writeBind("", "", nil, nil, []int16{fmtCode})
		c.writeDescribe('P', "")
		c.writeExecute("", 0)
		c.writeSync()

		var (
			colOIDs []uint32
			rowLens []int32
		)
		for {
			typ, payload, err := c.readMsg()
			if err != nil {
				t.Fatalf("fmt=%d readMsg: %v", fmtCode, err)
			}
			switch typ {
			case respError:
				t.Fatalf("fmt=%d unexpected error: %+v", fmtCode, parseErrorPayload(payload))
			case respRowDescription:
				for _, cd := range parseRowDescription(payload) {
					colOIDs = append(colOIDs, cd.OID)
				}
			case respDataRow:
				rowLens = parseDataRowLengths(payload)
			case respReadyForQuery:
				goto done
			}
		}
	done:
		if len(colOIDs) != 6 {
			t.Fatalf("fmt=%d colOIDs len = %d, want 6 (%v)", fmtCode, len(colOIDs), colOIDs)
		}
		for i, oid := range colOIDs {
			if oid != OIDVoid {
				t.Fatalf("fmt=%d col %d OID = %d, want OIDVoid (%d)", fmtCode, i, oid, OIDVoid)
			}
		}
		if len(rowLens) != 6 {
			t.Fatalf("fmt=%d rowLens len = %d, want 6", fmtCode, len(rowLens))
		}
		for i := range 5 {
			if rowLens[i] != 0 {
				t.Fatalf("fmt=%d col %d void wire length = %d, want 0", fmtCode, i, rowLens[i])
			}
		}
		if rowLens[5] != -1 {
			t.Fatalf("fmt=%d col 5 NULL arg wire length = %d, want -1 (SQL NULL)", fmtCode, rowLens[5])
		}
	}
}
