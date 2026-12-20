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
