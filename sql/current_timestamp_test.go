package sql_test

import (
	"context"
	stdsql "database/sql"
	"errors"
	"testing"
	"time"

	tdbsql "treedb.dev/sql"
)

const historyDDL = `CREATE TABLE pgbench_history (tid int, bid int, aid int, delta int, mtime timestamp, filler char(22))`
const historyInsert = `INSERT INTO pgbench_history (tid,bid,aid,delta,mtime) VALUES (1,1,1,$1,CURRENT_TIMESTAMP)`

func TestCurrentTimestampPreparedBanking(t *testing.T) {
	ctx := context.Background()
	db, err := stdsql.Open("treedb", t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := conn.ExecContext(ctx, query, args...); err != nil {
			t.Fatalf("%s: %v", query, err)
		}
	}
	read := func(delta int, expect bool) string {
		t.Helper()
		var got stdsql.NullString
		err := conn.QueryRowContext(ctx, `SELECT mtime FROM pgbench_history WHERE delta = $1`, delta).Scan(&got)
		if err != nil || got.Valid != expect {
			t.Fatalf("delta %d: mtime %+v, err %v", delta, got, err)
		}
		return got.String
	}
	exec(historyDDL)
	prepared, err := conn.PrepareContext(ctx, historyInsert)
	if err != nil {
		t.Fatal(err)
	}
	defer prepared.Close()
	insert := func(ctx context.Context, delta int) {
		t.Helper()
		if _, err := prepared.ExecContext(ctx, delta); err != nil {
			t.Fatalf("prepared stock history insert: %v", err)
		}
	}
	before := time.Now().UTC()
	exec("BEGIN")
	afterBegin := time.Now().UTC()
	time.Sleep(20 * time.Millisecond)
	insert(ctx, 8)
	exec("SAVEPOINT history_save")
	insert(ctx, 9)
	exec("ROLLBACK TO SAVEPOINT history_save")
	insert(ctx, 10)
	exec("COMMIT")
	first := read(8, true)
	if got := read(10, true); got != first {
		t.Fatalf("savepoint changed transaction timestamp: %q -> %q", first, got)
	}
	verifyCurrentTimestampWindow(t, first, before, afterBegin)

	txBefore := time.Now().UTC()
	tx, err := conn.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	txAfter := time.Now().UTC()
	time.Sleep(20 * time.Millisecond)
	var stamp string
	if err := tx.QueryRowContext(ctx, `INSERT INTO pgbench_history (tid,delta,mtime) VALUES (1,11,current_timestamp) RETURNING mtime`).Scan(&stamp); err != nil {
		t.Fatal(err)
	}
	verifyCurrentTimestampWindow(t, stamp, txBefore, txAfter)
	if stamp == first {
		t.Fatalf("new driver transaction reused %q", first)
	}

	zoneCtx := tdbsql.WithSessionParamLookup(ctx, func(key string) (string, bool) {
		return "America/New_York", key == "timezone"
	})
	if err := tx.QueryRowContext(zoneCtx, `INSERT INTO pgbench_history (tid,delta,mtime) VALUES (1,12,Current_Timestamp) RETURNING mtime`).Scan(&stamp); err != nil {
		t.Fatal(err)
	}
	newYork, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	verifyCurrentTimestampWindow(t, stamp, txBefore.In(newYork), txAfter.In(newYork))
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := prepared.ExecContext(canceled, -1); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled prepared insert: %v", err)
	}
	exec("BEGIN")
	if _, err := conn.ExecContext(ctx, `INSERT INTO pgbench_history (tid,mtime) VALUES (1,unknown_name)`); err == nil {
		t.Fatal("unknown name accepted")
	}
	exec("ROLLBACK")
	before = time.Now().UTC()
	insert(ctx, 13)
	verifyCurrentTimestampWindow(t, read(13, true), before, time.Now().UTC())

	exec(`INSERT INTO pgbench_history (tid,delta,mtime) VALUES (1,14,$1), (1,15,NULL), (1,16,'2020-01-02 03:04:05')`, "2020-01-02 03:04:05.123456")
	if got := read(14, true); got != "2020-01-02 03:04:05.123456" {
		t.Fatalf("parameter timestamp changed to %q", got)
	}
	read(15, false)
	if got := read(16, true); got != "2020-01-02 03:04:05" {
		t.Fatalf("literal timestamp changed to %q", got)
	}
}

func TestCurrentTimestampScopeAndReturning(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer db.Close()
	for _, ddl := range []string{
		`CREATE TABLE stamp_scope (id int PRIMARY KEY, plain timestamp without time zone, "Stamp" timestamp, precise timestamp(3), zone timestamp with time zone, text_value text)`,
		`ALTER TABLE stamp_scope ADD COLUMN added timestamp(0) without time zone`,
		`ALTER TABLE stamp_scope ADD COLUMN changed timestamp`,
		`ALTER TABLE stamp_scope ALTER COLUMN changed TYPE timestamp(4)`,
		`CREATE TABLE stamp_scope_copy (LIKE stamp_scope)`,
	} {
		if _, err := db.Exec(ddl); err != nil {
			t.Fatalf("%s: %v", ddl, err)
		}
	}
	for _, insert := range []string{
		`INSERT INTO stamp_scope (id, plain) VALUES (1,"current_timestamp")`,
		`INSERT INTO stamp_scope (id, plain) VALUES (1,stamp_scope.current_timestamp)`,
		`INSERT INTO stamp_scope (id, plain) VALUES (1,unknown_name)`,
		`INSERT INTO stamp_scope (id, precise) VALUES (1,CURRENT_TIMESTAMP)`,
		`INSERT INTO stamp_scope (id, added) VALUES (1,CURRENT_TIMESTAMP)`,
		`INSERT INTO stamp_scope (id, changed) VALUES (1,CURRENT_TIMESTAMP)`,
		`INSERT INTO stamp_scope_copy (id, precise) VALUES (1,CURRENT_TIMESTAMP)`,
		`INSERT INTO stamp_scope (id, zone) VALUES (1,CURRENT_TIMESTAMP)`,
		`INSERT INTO stamp_scope (id, text_value) VALUES (1,CURRENT_TIMESTAMP)`,
		`INSERT INTO stamp_scope (id, plain) VALUES (1,CURRENT_TIMESTAMP(3))`,
		`INSERT INTO stamp_scope (id, plain) VALUES (1,CURRENT_TIMESTAMP::timestamp)`,
	} {
		if _, err := db.Exec(insert); err == nil {
			t.Fatalf("accepted unsupported case: %s", insert)
		}
	}
	var selected stdsql.NullString
	if err := db.QueryRow(`INSERT INTO stamp_scope (id, plain) SELECT -1,CURRENT_TIMESTAMP RETURNING plain`).Scan(&selected); err != nil || selected.Valid {
		t.Fatalf("INSERT ... SELECT yielded %+v, err %v, want existing NULL result", selected, err)
	}

	before := time.Now().UTC()
	rows, err := db.Query(`INSERT INTO stamp_scope (id, plain, "Stamp") VALUES (1,CURRENT_TIMESTAMP,current_timestamp),(2,CurRent_TimeStamp,CURRENT_TIMESTAMP) RETURNING plain,"Stamp"`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var first string
	count := 0
	for rows.Next() {
		var plain, quoted string
		if err := rows.Scan(&plain, &quoted); err != nil {
			t.Fatal(err)
		}
		if count == 0 {
			first = plain
		}
		if plain != first || quoted != first {
			t.Fatalf("one statement returned differing timestamps: %q, %q, %q", first, plain, quoted)
		}
		count++
	}
	if err := rows.Err(); err != nil || count != 2 {
		t.Fatalf("RETURNING rows = %d, err %v", count, err)
	}
	verifyCurrentTimestampWindow(t, first, before, time.Now().UTC())
}

func TestCurrentTimestampTypmodRetainsCompositeValidation(t *testing.T) {
	mgr, cleanup := openTestManager(t)
	defer cleanup()
	db := tdbsql.OpenDB(mgr)
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE stamp_composite (precise timestamp(3), wide timestamp(7))`); err != nil {
		t.Fatal(err)
	}
	stmt := `SELECT precise, wide FROM json_populate_record(ROW('2026-01-02 03:04:05.123456', '2026-01-02 03:04:05.654321')::stamp_composite, '{}')`
	var precise, wide string
	if err := db.QueryRow(stmt).Scan(&precise, &wide); err != nil || precise != "2026-01-02 03:04:05.123456" || wide != "2026-01-02 03:04:05.654321" {
		t.Fatalf("composite fields = %q, %q (%v), want existing timestamp text", precise, wide, err)
	}
	stmt = `SELECT precise FROM json_populate_record(ROW('oops', NULL)::stamp_composite, '{}')`
	err := db.QueryRow(stmt).Scan(&precise)
	var state interface{ SQLState() string }
	if !errors.As(err, &state) || state.SQLState() != "22007" {
		t.Fatalf("invalid composite timestamp: got %v, want SQLSTATE 22007", err)
	}
}

func verifyCurrentTimestampWindow(t *testing.T, stamp string, lo, hi time.Time) {
	t.Helper()
	const layout = "2006-01-02 15:04:05.999999"
	got, err := time.ParseInLocation(layout, stamp, lo.Location())
	if err != nil || got.Nanosecond()%1000 != 0 || got.Before(lo.Truncate(time.Microsecond)) || got.After(hi) {
		t.Fatalf("timestamp %q parsed as %v (%v), want microsecond timestamp in [%v, %v]", stamp, got, err, lo, hi)
	}
}
