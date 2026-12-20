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
