package pgwire

import (
	"testing"
	"time"
)

func TestPGWireCurrentTimestampPreparedBanking(t *testing.T) {
	env := startNativeTestServer(t, Config{DefaultEngine: "row"})
	client := dialPG(t, "tcp", env.addr, false)
	defer client.close()
	exec := func(stmt string) {
		t.Helper()
		if res := client.simpleQuery(stmt); res.err != nil {
			t.Fatalf("%s: %s: %v", stmt, res.err.Code, res.err)
		}
	}
	exec(`CREATE TABLE pgbench_history (tid int, bid int, aid int, delta int, mtime timestamp, filler char(22))`)
	client.writeParse("history", `INSERT INTO pgbench_history (tid,bid,aid,delta,mtime) VALUES (1,1,1,$1,CURRENT_TIMESTAMP)`, nil)
	client.writeSync()
	if res := client.readUntilReady(t); res.err != nil {
		t.Fatal(res.err)
	}
	bind := func(portal, delta string) {
		client.writeBind(portal, "history", nil, [][]byte{[]byte(delta)}, nil)
		client.writeExecute(portal, 0)
	}
	execute := func(delta string) {
		t.Helper()
		bind("", delta)
		client.writeSync()
		if res := client.readUntilReady(t); res.err != nil {
			t.Fatalf("prepared stock history insert: %s: %v", res.err.Code, res.err)
		}
	}
	read := func(delta string) string {
		t.Helper()
		res := client.simpleQuery(`SELECT mtime FROM pgbench_history WHERE delta = ` + delta)
		if res.err != nil || len(res.rows) != 1 || len(res.rows[0]) != 1 || len(res.rows[0][0]) == 0 {
			t.Fatalf("timestamp for delta %s: %+v", delta, res)
		}
		return string(res.rows[0][0])
	}

	before := time.Now()
	exec("BEGIN")
	afterBegin := time.Now()
	time.Sleep(20 * time.Millisecond)
	execute("8")
	exec("SAVEPOINT keep_time")
	execute("9")
	exec("ROLLBACK TO SAVEPOINT keep_time")
	exec("SET LOCAL timezone TO 'America/New_York'")
	execute("10")
	exec("SET LOCAL timezone TO 'UTC'")
	execute("11")
	exec("COMMIT")
	stamp := read("8")
	if got := read("11"); got != stamp {
		t.Fatalf("timestamp changed within one transaction: %q -> %q", stamp, got)
	}
	got, err := time.Parse("2006-01-02 15:04:05.999999", stamp)
	if err != nil || got.Nanosecond()%1000 != 0 || got.Before(before.Truncate(time.Microsecond)) || got.After(afterBegin) {
		t.Fatalf("UTC timestamp %q parsed as %v (%v), want microsecond value in [%v, %v]", stamp, got, err, before, afterBegin)
	}
	loc, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	if want := got.In(loc).Format("2006-01-02 15:04:05.999999"); read("10") != want {
		t.Fatalf("timestamp did not use the execution time zone, want %q", want)
	}

	bind("implicit_first", "12")
	if err := client.w.Flush(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond)
	bind("implicit_second", "13")
	client.writeSync()
	if res := client.readUntilReady(t); res.err != nil {
		t.Fatal(res.err)
	}
	implicit := read("12")
	if implicit == stamp || read("13") != implicit {
		t.Fatalf("implicit transaction timestamp = %q and %q, prior transaction = %q", implicit, read("13"), stamp)
	}
	execute("14")
	if got := read("14"); got == implicit {
		t.Fatalf("next Execute reused implicit timestamp %q", got)
	}

	client.writeParse("history_return", `INSERT INTO pgbench_history (tid,delta,mtime) VALUES (1,$1,CURRENT_TIMESTAMP) RETURNING mtime`, nil)
	client.writeBind("first_return", "history_return", nil, [][]byte{[]byte("15")}, nil)
	client.writeExecute("first_return", 0)
	if err := client.w.Flush(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond)
	bind("follow_return", "16")
	client.writeSync()
	res := client.readUntilReady(t)
	if res.err != nil || len(res.rows) != 1 || len(res.rows[0]) != 1 {
		t.Fatalf("extended RETURNING result: %+v", res)
	}
	if got := string(res.rows[0][0]); got != read("15") || got != read("16") {
		t.Fatalf("RETURNING timestamp = %q, stored timestamps = %q and %q", got, read("15"), read("16"))
	}

	exec("BEGIN")
	execute("17")
	if rejected := client.simpleQuery(`INSERT INTO pgbench_history (delta, mtime) VALUES (18, unknown_name)`); rejected.err == nil || rejected.err.Code != "0A000" {
		t.Fatalf("unexpected unknown name result: %+v", rejected)
	}
	if rejected := client.simpleQuery(`INSERT INTO pgbench_history (delta, mtime) VALUES (18, CURRENT_TIMESTAMP)`); rejected.err == nil || rejected.err.Code != "25P02" {
		t.Fatalf("expected failed transaction state: %+v", rejected)
	}
	exec("ROLLBACK")
	before = time.Now()
	execute("18")
	stamp = read("18")
	got, err = time.Parse("2006-01-02 15:04:05.999999", stamp)
	if err != nil || got.Before(before.Truncate(time.Microsecond)) || got.After(time.Now()) {
		t.Fatalf("timestamp after rollback = %q, parsed as %v (%v), want a fresh instant", stamp, got, err)
	}

	// Defaulted CURRENT_TIMESTAMP column on prepared INSERT ... RETURNING
	// must share the implicit transaction timestamp across executions before Sync.
	exec(`CREATE TABLE pgbench_default_ts (id int primary key, created_at timestamp DEFAULT CURRENT_TIMESTAMP)`)
	client.writeParse("default_ts_return", `INSERT INTO pgbench_default_ts (id) VALUES ($1) RETURNING created_at`, nil)
	client.writeBind("dts_first", "default_ts_return", nil, [][]byte{[]byte("1")}, nil)
	client.writeExecute("dts_first", 0)
	if err := client.w.Flush(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond)
	client.writeBind("dts_second", "default_ts_return", nil, [][]byte{[]byte("2")}, nil)
	client.writeExecute("dts_second", 0)
	client.writeSync()
	dtsRes := client.readUntilReady(t)
	if dtsRes.err != nil || len(dtsRes.rows) != 2 || len(dtsRes.rows[0]) != 1 || len(dtsRes.rows[1]) != 1 {
		t.Fatalf("extended defaulted RETURNING result: %+v", dtsRes)
	}
	dts1, dts2 := string(dtsRes.rows[0][0]), string(dtsRes.rows[1][0])
	if dts1 == "" || dts1 != dts2 {
		t.Fatalf("defaulted CURRENT_TIMESTAMP changed within implicit tx: %q -> %q", dts1, dts2)
	}
	readDTS := func(id string) string {
		t.Helper()
		r := client.simpleQuery(`SELECT created_at FROM pgbench_default_ts WHERE id = ` + id)
		if r.err != nil || len(r.rows) != 1 || len(r.rows[0]) != 1 || len(r.rows[0][0]) == 0 {
			t.Fatalf("stored defaulted timestamp for id %s: %+v", id, r)
		}
		return string(r.rows[0][0])
	}
	if got1, got2 := readDTS("1"), readDTS("2"); got1 != dts1 || got2 != dts1 {
		t.Fatalf("stored defaulted timestamps = %q and %q, RETURNING = %q", got1, got2, dts1)
	}

	// Positional INSERT ... SELECT ... RETURNING with omitted trailing
	// CURRENT_TIMESTAMP default must also share the implicit tx timestamp
	// across executions before Sync.
	client.writeParse("default_ts_select_return", `INSERT INTO pgbench_default_ts SELECT $1::int RETURNING created_at`, nil)
	client.writeBind("dtss_first", "default_ts_select_return", nil, [][]byte{[]byte("3")}, nil)
	client.writeExecute("dtss_first", 0)
	if err := client.w.Flush(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond)
	client.writeBind("dtss_second", "default_ts_select_return", nil, [][]byte{[]byte("4")}, nil)
	client.writeExecute("dtss_second", 0)
	client.writeSync()
	dtssRes := client.readUntilReady(t)
	if dtssRes.err != nil || len(dtssRes.rows) != 2 || len(dtssRes.rows[0]) != 1 || len(dtssRes.rows[1]) != 1 {
		t.Fatalf("extended positional INSERT SELECT RETURNING result: %+v", dtssRes)
	}
	dtss1, dtss2 := string(dtssRes.rows[0][0]), string(dtssRes.rows[1][0])
	if dtss1 == "" || dtss1 != dtss2 {
		t.Fatalf("positional INSERT SELECT CURRENT_TIMESTAMP changed within implicit tx: %q -> %q", dtss1, dtss2)
	}
	if got3, got4 := readDTS("3"), readDTS("4"); got3 != dtss1 || got4 != dtss1 {
		t.Fatalf("stored positional INSERT SELECT timestamps = %q and %q, RETURNING = %q", got3, got4, dtss1)
	}

	// Defaulted CURRENT_TIMESTAMP column on prepared UPDATE ... SET updated_at = DEFAULT ... RETURNING updated_at
	// must also share the implicit transaction timestamp across executions before Sync.
	exec(`CREATE TABLE pgbench_default_upd_ts (id int primary key, updated_at timestamp DEFAULT CURRENT_TIMESTAMP)`)
	exec(`INSERT INTO pgbench_default_upd_ts (id, updated_at) VALUES (1, '2020-01-01 00:00:00'), (2, '2020-01-01 00:00:00')`)
	client.writeParse("default_upd_ts_return", `UPDATE pgbench_default_upd_ts SET updated_at = DEFAULT WHERE id = $1 RETURNING updated_at`, nil)
	client.writeBind("duts_first", "default_upd_ts_return", nil, [][]byte{[]byte("1")}, nil)
	client.writeExecute("duts_first", 0)
	if err := client.w.Flush(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond)
	client.writeBind("duts_second", "default_upd_ts_return", nil, [][]byte{[]byte("2")}, nil)
	client.writeExecute("duts_second", 0)
	client.writeSync()
	dutsRes := client.readUntilReady(t)
	if dutsRes.err != nil || len(dutsRes.rows) != 2 || len(dutsRes.rows[0]) != 1 || len(dutsRes.rows[1]) != 1 {
		t.Fatalf("extended defaulted UPDATE RETURNING result: %+v", dutsRes)
	}
	duts1, duts2 := string(dutsRes.rows[0][0]), string(dutsRes.rows[1][0])
	if duts1 == "" || duts1 != duts2 || duts1 == "2020-01-01 00:00:00" {
		t.Fatalf("defaulted UPDATE CURRENT_TIMESTAMP changed within implicit tx: %q -> %q", duts1, duts2)
	}
}
