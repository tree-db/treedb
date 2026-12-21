package sql

import (
	"context"
	stdsql "database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/query"
)

func advLockOpenDB(t testing.TB) (*Connector, *stdsql.DB, func()) {
	t.Helper()
	opts := treedb.OptionsFor(treedb.ProfileDurable, t.TempDir())
	opts.ValueLog.PointerThreshold = 128
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	backend, closeBackend, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(backend)
	connector := NewConnector(mgr)
	db := stdsql.OpenDB(connector)
	db.SetMaxOpenConns(8)
	db.SetMaxIdleConns(8)
	cleanup := func() {
		_ = db.Close()
		_ = mgr.Close()
		_ = closeBackend()
	}
	return connector, db, cleanup
}

func advLockQueryBool(t *testing.T, ctx context.Context, conn *stdsql.Conn, q string, args ...any) bool {
	t.Helper()
	var got bool
	if err := conn.QueryRowContext(ctx, q, args...).Scan(&got); err != nil {
		t.Fatalf("%s: unexpected error: %v", q, err)
	}
	return got
}

func advLockQueryVoid(t *testing.T, ctx context.Context, conn *stdsql.Conn, q string, args ...any) {
	t.Helper()
	var got stdsql.NullString
	if err := conn.QueryRowContext(ctx, q, args...).Scan(&got); err != nil {
		t.Fatalf("%s: unexpected error: %v", q, err)
	}
	if !got.Valid || got.String != "" {
		t.Fatalf("%s: expected non-null empty void, got %#v", q, got)
	}
}

func advLockQueryNull(t *testing.T, ctx context.Context, conn *stdsql.Conn, q string, args ...any) {
	t.Helper()
	var got stdsql.NullString
	if err := conn.QueryRowContext(ctx, q, args...).Scan(&got); err != nil {
		t.Fatalf("%s: unexpected error: %v", q, err)
	}
	if got.Valid {
		t.Fatalf("%s: expected NULL, got %v", q, got.String)
	}
}

func advLockQuerySQLState(t *testing.T, ctx context.Context, conn *stdsql.Conn, wantCode, q string, args ...any) {
	t.Helper()
	var dummy any
	err := conn.QueryRowContext(ctx, q, args...).Scan(&dummy)
	if err == nil {
		t.Fatalf("%s: expected SQLSTATE %s, got nil", q, wantCode)
	}
	var se *SQLStateError
	if !errors.As(err, &se) {
		t.Fatalf("%s: expected *SQLStateError(%s), got %T: %v", q, wantCode, err, err)
	}
	if se.SQLState() != wantCode {
		t.Fatalf("%s: SQLSTATE = %q, want %q (msg=%q)", q, se.SQLState(), wantCode, se.Message)
	}
}

func TestPGAdvisoryLock_SessionBasicAndNamespaces(t *testing.T) {
	_, db, cleanup := advLockOpenDB(t)
	defer cleanup()

	ctx := context.Background()
	c1, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c1.Close()
	c2, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()

	// 1-arg lock via pg_advisory_lock and pg_catalog prefix.
	advLockQueryVoid(t, ctx, c1, `SELECT pg_advisory_lock($1)`, int64(42))
	if advLockQueryBool(t, ctx, c2, `SELECT pg_try_advisory_lock($1)`, int64(42)) {
		t.Fatal("c2 unexpectedly acquired 1-arg lock 42 held by c1")
	}

	// Distinct 2-arg namespace (0, 42) must not conflict with 1-arg (42).
	if !advLockQueryBool(t, ctx, c2, `SELECT pg_try_advisory_lock($1, $2)`, int32(0), int32(42)) {
		t.Fatal("c2 failed to acquire 2-arg lock (0, 42) in separate namespace")
	}
	if advLockQueryBool(t, ctx, c1, `SELECT pg_try_advisory_lock(0, 42)`) {
		t.Fatal("c1 unexpectedly acquired 2-arg lock (0, 42) held by c2")
	}
	if !advLockQueryBool(t, ctx, c2, `SELECT pg_catalog.pg_advisory_unlock(0, 42)`) {
		t.Fatal("c2 failed to unlock 2-arg lock (0, 42)")
	}

	// Boundary values for int64 and (int32, int32).
	for _, k := range []int64{math.MinInt64, math.MaxInt64, -1} {
		advLockQueryVoid(t, ctx, c1, `SELECT pg_catalog.pg_advisory_lock($1)`, k)
		if advLockQueryBool(t, ctx, c2, `SELECT pg_try_advisory_lock($1)`, k) {
			t.Fatalf("c2 acquired boundary 1-arg lock %d", k)
		}
		if !advLockQueryBool(t, ctx, c1, `SELECT pg_advisory_unlock($1)`, k) {
			t.Fatalf("c1 failed to unlock boundary 1-arg lock %d", k)
		}
	}
	for _, pair := range [][2]int64{
		{math.MinInt32, math.MaxInt32},
		{math.MaxInt32, math.MinInt32},
		{-1, -1},
	} {
		advLockQueryVoid(t, ctx, c1, `SELECT pg_advisory_lock($1, $2)`, pair[0], pair[1])
		if advLockQueryBool(t, ctx, c2, `SELECT pg_try_advisory_lock($1, $2)`, pair[0], pair[1]) {
			t.Fatalf("c2 acquired boundary 2-arg lock %v", pair)
		}
		if !advLockQueryBool(t, ctx, c1, `SELECT pg_advisory_unlock($1, $2)`, pair[0], pair[1]) {
			t.Fatalf("c1 failed to unlock boundary 2-arg lock %v", pair)
		}
	}

	// Re-entrancy: c1 holds 42 twice, must unlock twice.
	advLockQueryVoid(t, ctx, c1, `SELECT pg_advisory_lock(42)`)
	if advLockQueryBool(t, ctx, c2, `SELECT pg_advisory_unlock(42)`) {
		t.Fatal("c2 unlocked c1's lock")
	}
	if !advLockQueryBool(t, ctx, c1, `SELECT pg_advisory_unlock(42)`) {
		t.Fatal("first unlock by c1 failed")
	}
	if advLockQueryBool(t, ctx, c2, `SELECT pg_try_advisory_lock(42)`) {
		t.Fatal("c2 acquired lock 42 while c1 still held re-entrant count 1")
	}
	if !advLockQueryBool(t, ctx, c1, `SELECT pg_advisory_unlock(42)`) {
		t.Fatal("second unlock by c1 failed")
	}
	if advLockQueryBool(t, ctx, c1, `SELECT pg_advisory_unlock(42)`) {
		t.Fatal("third unlock by c1 should return false")
	}
	if !advLockQueryBool(t, ctx, c2, `SELECT pg_try_advisory_lock(42)`) {
		t.Fatal("c2 should acquire lock 42 after both unlocks")
	}
	if !advLockQueryBool(t, ctx, c2, `SELECT pg_advisory_unlock(42)`) {
		t.Fatal("c2 unlock failed")
	}
}

func TestPGAdvisoryLock_Int4OverflowAndNull(t *testing.T) {
	connector, db, cleanup := advLockOpenDB(t)
	defer cleanup()

	ctx := context.Background()
	c1, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c1.Close()

	// 2-arg out of int4 range must fail with SQLSTATE 22003 (never truncate).
	overflowCases := []string{
		`SELECT pg_advisory_lock(2147483648, 0)`,
		`SELECT pg_advisory_lock(0, 2147483648)`,
		`SELECT pg_advisory_lock(-2147483649, 0)`,
		`SELECT pg_advisory_lock(0, -2147483649)`,
		`SELECT pg_try_advisory_lock(2147483648, 1)`,
		`SELECT pg_advisory_unlock(1, -2147483649)`,
		`SELECT pg_advisory_xact_lock(2147483648, 0)`,
		`SELECT pg_advisory_lock('2147483648', 0)`,
		`SELECT pg_advisory_lock('99999999999999999999')`,
	}
	for _, q := range overflowCases {
		advLockQuerySQLState(t, ctx, c1, "22003", q)
	}
	advLockQuerySQLState(t, ctx, c1, "22P02", `SELECT pg_advisory_lock('not-an-int')`)

	// STRICT NULL semantics: any NULL argument returns NULL without locking/unlocking.
	advLockQueryNull(t, ctx, c1, `SELECT pg_advisory_lock(NULL)`)
	advLockQueryNull(t, ctx, c1, `SELECT pg_try_advisory_lock(NULL)`)
	advLockQueryNull(t, ctx, c1, `SELECT pg_advisory_unlock(NULL)`)
	advLockQueryNull(t, ctx, c1, `SELECT pg_advisory_lock(NULL, 1)`)
	advLockQueryNull(t, ctx, c1, `SELECT pg_advisory_lock(1, NULL)`)
	advLockQueryNull(t, ctx, c1, `SELECT pg_try_advisory_lock(NULL, NULL)`)
	advLockQueryNull(t, ctx, c1, `SELECT pg_advisory_unlock(1, NULL)`)
	advLockQueryNull(t, ctx, c1, `SELECT pg_advisory_lock(NULL, 2147483648)`)
	advLockQueryNull(t, ctx, c1, `SELECT pg_advisory_xact_lock(NULL)`)
	advLockQueryNull(t, ctx, c1, `SELECT pg_try_advisory_xact_lock_shared(1, NULL)`)

	// Wrong arg counts.
	for _, q := range []string{
		`SELECT pg_advisory_lock()`,
		`SELECT pg_advisory_lock(1, 2, 3)`,
		`SELECT pg_advisory_unlock_all(1)`,
	} {
		var dummy any
		if err := c1.QueryRowContext(ctx, q).Scan(&dummy); err == nil {
			t.Fatalf("%s: expected syntax error for wrong arg count, got nil", q)
		}
	}

	if connector.advisoryLocks != nil && len(connector.advisoryLocks.entries) != 0 {
		t.Fatalf("expected empty lock table, got %d entries", len(connector.advisoryLocks.entries))
	}
}

func TestPGAdvisoryLock_SharedAndExclusive(t *testing.T) {
	connector, db, cleanup := advLockOpenDB(t)
	defer cleanup()

	ctx := context.Background()
	c1, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c1.Close()
	c2, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()

	// Both sessions can hold shared locks simultaneously.
	advLockQueryVoid(t, ctx, c1, `SELECT pg_advisory_lock_shared(7)`)
	if !advLockQueryBool(t, ctx, c2, `SELECT pg_try_advisory_lock_shared(7)`) {
		t.Fatal("c2 failed to acquire shared lock 7 alongside c1")
	}

	// Exclusive upgrade fails while another session also holds shared.
	if advLockQueryBool(t, ctx, c1, `SELECT pg_try_advisory_lock(7)`) {
		t.Fatal("c1 unexpectedly upgraded to exclusive while c2 held shared")
	}

	// Once c2 unlocks shared, c1 (sole shared holder) can upgrade to exclusive.
	if !advLockQueryBool(t, ctx, c2, `SELECT pg_advisory_unlock_shared(7)`) {
		t.Fatal("c2 failed to unlock shared lock 7")
	}
	if !advLockQueryBool(t, ctx, c1, `SELECT pg_try_advisory_lock(7)`) {
		t.Fatal("c1 failed to upgrade to exclusive as sole shared holder")
	}

	// Exclusive holder cannot be bypassed by shared try-lock on another session.
	if advLockQueryBool(t, ctx, c2, `SELECT pg_try_advisory_lock_shared(7)`) {
		t.Fatal("c2 acquired shared lock while c1 held exclusive")
	}

	// Re-entrant shared hold by exclusive owner is allowed and tracked separately.
	if !advLockQueryBool(t, ctx, c1, `SELECT pg_try_advisory_lock_shared(7)`) {
		t.Fatal("c1 failed re-entrant shared lock while holding exclusive")
	}
	if !advLockQueryBool(t, ctx, c1, `SELECT pg_advisory_unlock_shared(7)`) {
		t.Fatal("c1 first shared unlock failed")
	}
	if !advLockQueryBool(t, ctx, c1, `SELECT pg_advisory_unlock_shared(7)`) {
		t.Fatal("c1 second shared unlock failed")
	}
	if advLockQueryBool(t, ctx, c1, `SELECT pg_advisory_unlock_shared(7)`) {
		t.Fatal("c1 third shared unlock should return false")
	}
	// Exclusive hold must still be active.
	if advLockQueryBool(t, ctx, c2, `SELECT pg_try_advisory_lock_shared(7)`) {
		t.Fatal("c2 acquired shared lock while c1 still held exclusive")
	}
	if !advLockQueryBool(t, ctx, c1, `SELECT pg_advisory_unlock(7)`) {
		t.Fatal("c1 exclusive unlock failed")
	}
	if !advLockQueryBool(t, ctx, c2, `SELECT pg_try_advisory_lock(7)`) {
		t.Fatal("c2 should acquire exclusive lock 7 after c1 unlocked")
	}
	if !advLockQueryBool(t, ctx, c2, `SELECT pg_advisory_unlock(7)`) {
		t.Fatal("c2 exclusive unlock failed")
	}

	connector.advisoryMu.Lock()
	tbl := connector.advisoryLocks
	connector.advisoryMu.Unlock()
	tbl.mu.Lock()
	n := len(tbl.entries)
	tbl.mu.Unlock()
	if n != 0 {
		t.Fatalf("expected empty lock table, got %d entries", n)
	}
}

func TestPGAdvisoryLock_BlockingAndContextCancelWaiterCleanup(t *testing.T) {
	connector, db, cleanup := advLockOpenDB(t)
	defer cleanup()

	ctx := context.Background()
	c1, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c1.Close()
	c2, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()

	advLockQueryVoid(t, ctx, c1, `SELECT pg_advisory_lock(100)`)

	// Cancel many waiters while c1 still holds the lock; none may leak in e.waiters.
	for range 10 {
		waitCtx, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
		var dummy stdsql.NullString
		err := c2.QueryRowContext(waitCtx, `SELECT pg_advisory_lock(100)`).Scan(&dummy)
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected DeadlineExceeded, got %v", err)
		}
	}

	connector.advisoryMu.Lock()
	tbl := connector.advisoryLocks
	connector.advisoryMu.Unlock()
	tbl.mu.Lock()
	e := tbl.entries[advisoryLockKey{key: 100, two: false}]
	waiterCount := 0
	if e != nil {
		waiterCount = len(e.waiters)
	}
	tbl.mu.Unlock()
	if waiterCount != 0 {
		t.Fatalf("cancelled waiters leaked: len(e.waiters) = %d, want 0", waiterCount)
	}

	// Blocking waiter wakes promptly when c1 unlocks.
	done := make(chan error, 1)
	go func() {
		var dummy stdsql.NullString
		done <- c2.QueryRowContext(ctx, `SELECT pg_advisory_lock(100)`).Scan(&dummy)
	}()

	time.Sleep(30 * time.Millisecond)
	select {
	case err := <-done:
		t.Fatalf("c2 returned early before unlock: %v", err)
	default:
	}

	if !advLockQueryBool(t, ctx, c1, `SELECT pg_advisory_unlock(100)`) {
		t.Fatal("c1 unlock failed")
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("blocked waiter returned error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("blocked waiter did not wake after unlock")
	}

	if !advLockQueryBool(t, ctx, c2, `SELECT pg_advisory_unlock(100)`) {
		t.Fatal("c2 unlock failed")
	}

	tbl.mu.Lock()
	n := len(tbl.entries)
	tbl.mu.Unlock()
	if n != 0 {
		t.Fatalf("expected empty lock table after release, got %d", n)
	}
}

func TestPGAdvisoryLock_UnlockAllAndConnCloseAndResetSession(t *testing.T) {
	connector, db, cleanup := advLockOpenDB(t)
	defer cleanup()

	ctx := context.Background()
	c1, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	c2, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()

	// pg_advisory_unlock_all releases all session locks, NOT xact locks.
	tx, err := c1.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	var nullBool stdsql.NullString
	if err := tx.QueryRowContext(ctx, `SELECT pg_advisory_lock(11)`).Scan(&nullBool); err != nil {
		t.Fatal(err)
	}
	if err := tx.QueryRowContext(ctx, `SELECT pg_advisory_lock_shared(12, 34)`).Scan(&nullBool); err != nil {
		t.Fatal(err)
	}
	if err := tx.QueryRowContext(ctx, `SELECT pg_advisory_xact_lock(13)`).Scan(&nullBool); err != nil {
		t.Fatal(err)
	}
	if err := tx.QueryRowContext(ctx, `SELECT pg_advisory_unlock_all()`).Scan(&nullBool); err != nil {
		t.Fatal(err)
	}
	if !nullBool.Valid || nullBool.String != "" {
		t.Fatalf("pg_advisory_unlock_all expected non-null empty void, got %#v", nullBool)
	}
	if !advLockQueryBool(t, ctx, c2, `SELECT pg_try_advisory_lock(11)`) {
		t.Fatal("c2 failed to acquire 11 after unlock_all")
	}
	if !advLockQueryBool(t, ctx, c2, `SELECT pg_try_advisory_lock(12, 34)`) {
		t.Fatal("c2 failed to acquire (12, 34) after unlock_all")
	}
	if advLockQueryBool(t, ctx, c2, `SELECT pg_try_advisory_lock(13)`) {
		t.Fatal("pg_advisory_unlock_all must NOT release xact lock 13")
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if !advLockQueryBool(t, ctx, c2, `SELECT pg_try_advisory_lock(13)`) {
		t.Fatal("c2 failed to acquire 13 after tx rollback")
	}
	advLockQueryVoid(t, ctx, c2, `SELECT pg_advisory_unlock_all()`)

	// Closing c1 releases its session locks automatically (Raw + Close path).
	advLockQueryVoid(t, ctx, c1, `SELECT pg_advisory_lock(21)`)
	if advLockQueryBool(t, ctx, c2, `SELECT pg_try_advisory_lock(21)`) {
		t.Fatal("c2 acquired 21 while c1 still held it")
	}
	// Trigger ResetSession explicitly on c1's underlying *sqlConn.
	if err := c1.Raw(func(driverConn any) error {
		return driverConn.(*sqlConn).ResetSession(ctx)
	}); err != nil {
		t.Fatalf("ResetSession: %v", err)
	}
	if !advLockQueryBool(t, ctx, c2, `SELECT pg_try_advisory_lock(21)`) {
		t.Fatal("c2 failed to acquire 21 after ResetSession")
	}
	advLockQueryVoid(t, ctx, c2, `SELECT pg_advisory_unlock_all()`)

	// Direct sqlConn.Close releases session locks.
	rawConn, err := connector.Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	sc := rawConn.(*sqlConn)
	tbl := sc.advisoryLockTable()
	ok, err := tbl.tryLock(sc, advisoryLockKey{key: 22}, false, false)
	if err != nil || !ok {
		t.Fatalf("raw conn tryLock(22) failed: ok=%v err=%v", ok, err)
	}
	if advLockQueryBool(t, ctx, c2, `SELECT pg_try_advisory_lock(22)`) {
		t.Fatal("c2 acquired 22 while raw conn still held it")
	}
	if err := sc.Close(); err != nil {
		t.Fatalf("raw conn Close: %v", err)
	}
	if !advLockQueryBool(t, ctx, c2, `SELECT pg_try_advisory_lock(22)`) {
		t.Fatal("c2 failed to acquire 22 after raw conn Close")
	}
	_ = c1.Close()
}

func TestPGAdvisoryLock_XactCommitRollbackSavepointAndAutocommit(t *testing.T) {
	_, db, cleanup := advLockOpenDB(t)
	defer cleanup()

	ctx := context.Background()
	c1, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c1.Close()
	c2, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()

	// Autocommit xact locks release before returning.
	advLockQueryVoid(t, ctx, c1, `SELECT pg_advisory_xact_lock(55)`)
	if !advLockQueryBool(t, ctx, c1, `SELECT pg_try_advisory_xact_lock(55)`) {
		t.Fatal("autocommit pg_try_advisory_xact_lock(55) failed")
	}
	advLockQueryVoid(t, ctx, c1, `SELECT pg_advisory_xact_lock_shared(55)`)
	if !advLockQueryBool(t, ctx, c1, `SELECT pg_try_advisory_xact_lock_shared(55)`) {
		t.Fatal("autocommit pg_try_advisory_xact_lock_shared(55) failed")
	}
	if !advLockQueryBool(t, ctx, c2, `SELECT pg_try_advisory_lock(55)`) {
		t.Fatal("c2 failed to acquire 55 after c1 autocommit xact locks")
	}
	// While c2 holds 55, c1's autocommit try_xact returns false and blocking xact waits then releases.
	if advLockQueryBool(t, ctx, c1, `SELECT pg_try_advisory_xact_lock(55)`) {
		t.Fatal("c1 autocommit try_xact unexpectedly succeeded while c2 held 55")
	}
	done := make(chan error, 1)
	go func() {
		var dummy stdsql.NullString
		done <- c1.QueryRowContext(ctx, `SELECT pg_advisory_xact_lock(55)`).Scan(&dummy)
	}()
	time.Sleep(25 * time.Millisecond)
	if !advLockQueryBool(t, ctx, c2, `SELECT pg_advisory_unlock(55)`) {
		t.Fatal("c2 unlock 55 failed")
	}
	if err := <-done; err != nil {
		t.Fatalf("c1 blocking autocommit xact lock failed: %v", err)
	}
	if !advLockQueryBool(t, ctx, c2, `SELECT pg_try_advisory_lock(55)`) {
		t.Fatal("c2 failed to re-acquire 55 after c1 blocking autocommit xact lock returned")
	}
	if !advLockQueryBool(t, ctx, c2, `SELECT pg_advisory_unlock(55)`) {
		t.Fatal("c2 second unlock 55 failed")
	}

	// Explicit tx: xact lock vs session unlock separation + savepoint non-release + commit.
	tx, err := c1.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	var nullBool stdsql.NullString
	if err := tx.QueryRowContext(ctx, `SELECT pg_advisory_xact_lock(66)`).Scan(&nullBool); err != nil {
		t.Fatal(err)
	}
	var unlocked bool
	if err := tx.QueryRowContext(ctx, `SELECT pg_advisory_unlock(66)`).Scan(&unlocked); err != nil {
		t.Fatal(err)
	}
	if unlocked {
		t.Fatal("pg_advisory_unlock must NOT unlock xact holds")
	}
	// Mixed session + xact hold on 66: pg_advisory_unlock drops only the session hold.
	if err := tx.QueryRowContext(ctx, `SELECT pg_advisory_lock(66)`).Scan(&nullBool); err != nil {
		t.Fatal(err)
	}
	if err := tx.QueryRowContext(ctx, `SELECT pg_advisory_unlock(66)`).Scan(&unlocked); err != nil {
		t.Fatal(err)
	}
	if !unlocked {
		t.Fatal("pg_advisory_unlock should unlock the session hold on 66")
	}
	if advLockQueryBool(t, ctx, c2, `SELECT pg_try_advisory_lock(66)`) {
		t.Fatal("c2 acquired 66 while xact hold still active")
	}

	// ROLLBACK TO SAVEPOINT releases xact locks acquired after the savepoint
	// (matching PostgreSQL), decrements re-entrant xact holds back to the
	// savepoint snapshot, and preserves pre-savepoint xact holds and all session locks.
	if _, err := tx.ExecContext(ctx, `SAVEPOINT sp1`); err != nil {
		t.Fatal(err)
	}
	if err := tx.QueryRowContext(ctx, `SELECT pg_advisory_xact_lock(66)`).Scan(&nullBool); err != nil {
		t.Fatal(err)
	}
	if err := tx.QueryRowContext(ctx, `SELECT pg_advisory_xact_lock(67)`).Scan(&nullBool); err != nil {
		t.Fatal(err)
	}
	if err := tx.QueryRowContext(ctx, `SELECT pg_advisory_lock(68)`).Scan(&nullBool); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `SAVEPOINT sp2`); err != nil {
		t.Fatal(err)
	}
	if err := tx.QueryRowContext(ctx, `SELECT pg_advisory_xact_lock(69)`).Scan(&nullBool); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `ROLLBACK TO SAVEPOINT sp2`); err != nil {
		t.Fatal(err)
	}
	if !advLockQueryBool(t, ctx, c2, `SELECT pg_try_advisory_lock(69)`) {
		t.Fatal("ROLLBACK TO SAVEPOINT sp2 did not release post-savepoint xact lock 69")
	}
	if !advLockQueryBool(t, ctx, c2, `SELECT pg_advisory_unlock(69)`) {
		t.Fatal("c2 unlock 69 failed")
	}
	if advLockQueryBool(t, ctx, c2, `SELECT pg_try_advisory_lock(67)`) {
		t.Fatal("ROLLBACK TO SAVEPOINT sp2 unexpectedly released sp1 xact lock 67")
	}
	if _, err := tx.ExecContext(ctx, `ROLLBACK TO SAVEPOINT sp1`); err != nil {
		t.Fatal(err)
	}
	if !advLockQueryBool(t, ctx, c2, `SELECT pg_try_advisory_lock(67)`) {
		t.Fatal("ROLLBACK TO SAVEPOINT sp1 did not release post-savepoint xact lock 67")
	}
	if !advLockQueryBool(t, ctx, c2, `SELECT pg_advisory_unlock(67)`) {
		t.Fatal("c2 unlock 67 failed")
	}
	for _, k := range []int64{66, 68} {
		if advLockQueryBool(t, ctx, c2, `SELECT pg_try_advisory_lock($1)`, k) {
			t.Fatalf("ROLLBACK TO SAVEPOINT sp1 unexpectedly released lock %d", k)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	// Commit releases pre-savepoint xact lock (66) while preserving session lock (68).
	if !advLockQueryBool(t, ctx, c2, `SELECT pg_try_advisory_lock(66)`) {
		t.Fatal("c2 failed to acquire 66 after commit")
	}
	if !advLockQueryBool(t, ctx, c2, `SELECT pg_advisory_unlock(66)`) {
		t.Fatal("c2 unlock 66 failed")
	}
	if advLockQueryBool(t, ctx, c2, `SELECT pg_try_advisory_lock(68)`) {
		t.Fatal("commit unexpectedly released session lock 68")
	}
	advLockQueryVoid(t, ctx, c1, `SELECT pg_advisory_unlock_all()`)
	advLockQueryVoid(t, ctx, c2, `SELECT pg_advisory_unlock_all()`)

	// Rollback releases xact locks while preserving session locks.
	tx2, err := c1.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx2.Rollback() }()
	if err := tx2.QueryRowContext(ctx, `SELECT pg_advisory_xact_lock(70)`).Scan(&nullBool); err != nil {
		t.Fatal(err)
	}
	if err := tx2.QueryRowContext(ctx, `SELECT pg_advisory_lock(71)`).Scan(&nullBool); err != nil {
		t.Fatal(err)
	}
	if err := tx2.Rollback(); err != nil {
		t.Fatal(err)
	}
	if !advLockQueryBool(t, ctx, c2, `SELECT pg_try_advisory_lock(70)`) {
		t.Fatal("c2 failed to acquire 70 after rollback")
	}
	if advLockQueryBool(t, ctx, c2, `SELECT pg_try_advisory_lock(71)`) {
		t.Fatal("rollback unexpectedly released session lock 71")
	}
}

func TestPGAdvisoryLock_TableBackedQuery(t *testing.T) {
	_, db, cleanup := advLockOpenDB(t)
	defer cleanup()

	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `CREATE TABLE adv_items (id BIGINT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO adv_items (id) VALUES (1), (2), (3)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE adv_tx_items WITH (document_format = 'json')`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO adv_tx_items (_id, id) VALUES ('a1', 1), ('a2', 2), ('a3', 3)`); err != nil {
		t.Fatal(err)
	}

	c1, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c1.Close()
	c2, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()

	queryAll := func(conn *stdsql.Conn, q string) []bool {
		rows, err := conn.QueryContext(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		defer rows.Close()
		var out []bool
		for rows.Next() {
			var id int64
			var ok bool
			if err := rows.Scan(&id, &ok); err != nil {
				t.Fatalf("%s scan: %v", q, err)
			}
			out = append(out, ok)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("%s rows err: %v", q, err)
		}
		return out
	}

	got1 := queryAll(c1, `SELECT id, pg_try_advisory_lock(id) FROM adv_items ORDER BY id`)
	if len(got1) != 3 || !got1[0] || !got1[1] || !got1[2] {
		t.Fatalf("c1 table-backed try_lock = %v, want [true true true]", got1)
	}
	got2 := queryAll(c2, `SELECT id, pg_try_advisory_lock(id) FROM adv_items ORDER BY id`)
	if len(got2) != 3 || got2[0] || got2[1] || got2[2] {
		t.Fatalf("c2 table-backed try_lock = %v, want [false false false]", got2)
	}
	unlocked := queryAll(c1, `SELECT id, pg_advisory_unlock(id) FROM adv_items ORDER BY id`)
	if len(unlocked) != 3 || !unlocked[0] || !unlocked[1] || !unlocked[2] {
		t.Fatalf("c1 table-backed unlock = %v, want [true true true]", unlocked)
	}

	// Table-backed xact lock inside an explicit transaction.
	tx, err := c1.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	rows, err := tx.QueryContext(ctx, `SELECT id, pg_try_advisory_xact_lock(id) FROM adv_tx_items ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	var count int
	for rows.Next() {
		var id int64
		var ok bool
		if err := rows.Scan(&id, &ok); err != nil {
			t.Fatal(err)
		}
		if !ok {
			t.Fatalf("tx table-backed xact lock id=%d returned false", id)
		}
		count++
	}
	rows.Close()
	if count != 3 {
		t.Fatalf("expected 3 rows, got %d", count)
	}
	got2 = queryAll(c2, `SELECT id, pg_try_advisory_lock(id) FROM adv_items ORDER BY id`)
	if len(got2) != 3 || got2[0] || got2[1] || got2[2] {
		t.Fatalf("c2 during tx = %v, want [false false false]", got2)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	got2 = queryAll(c2, `SELECT id, pg_try_advisory_lock(id) FROM adv_items ORDER BY id`)
	if len(got2) != 3 || !got2[0] || !got2[1] || !got2[2] {
		t.Fatalf("c2 after commit = %v, want [true true true]", got2)
	}
}

func TestPGAdvisoryLock_ConcurrentAcquireVsCloseResetUnlockRace(t *testing.T) {
	connector := &Connector{}
	conns := make([]*sqlConn, 4)
	for i := range conns {
		conns[i] = &sqlConn{connector: connector}
	}
	tbl := conns[0].advisoryLockTable()
	keys := []advisoryLockKey{
		{key: 1, two: false},
		{key: 2, two: false},
		{key: 1, two: true},
	}

	// Phase 1: concurrent tryLock / lock / unlockOne / ResetSession releases.
	var wg sync.WaitGroup
	for i, c := range conns {
		wg.Add(1)
		go func(id int, sc *sqlConn) {
			defer wg.Done()
			for iter := range 150 {
				k := keys[(iter+id)%len(keys)]
				shared := iter%2 == 0
				xact := iter%3 == 0
				switch iter % 5 {
				case 0:
					_, _ = tbl.tryLock(sc, k, shared, xact)
				case 1:
					ctx, cancel := context.WithTimeout(context.Background(), 2*time.Millisecond)
					_ = tbl.lock(ctx, sc, k, shared, xact)
					cancel()
				case 2:
					tbl.unlockOne(sc, k, shared)
				case 3:
					sc.releaseAllXactAdvisoryLocks()
				case 4:
					sc.releaseAllSessionAdvisoryLocks()
				}
			}
		}(i, c)
	}
	// Extra goroutines racing ResetSession-equivalent cleanup and unlockOne against acquires.
	for _, c := range conns {
		wg.Add(1)
		go func(sc *sqlConn) {
			defer wg.Done()
			for iter := range 150 {
				sc.releaseAllAdvisoryLocks(false)
				tbl.unlockOne(sc, keys[iter%len(keys)], iter%2 == 0)
			}
		}(c)
	}
	wg.Wait()

	for _, c := range conns {
		c.releaseAllAdvisoryLocks(false)
	}
	tbl.mu.Lock()
	if len(tbl.entries) != 0 {
		t.Fatalf("phase 1 leaked %d lock entries", len(tbl.entries))
	}
	tbl.mu.Unlock()

	// Phase 2: concurrent acquires racing with Close (markClosed = true).
	for i, c := range conns {
		wg.Add(2)
		go func(id int, sc *sqlConn) {
			defer wg.Done()
			for iter := range 80 {
				k := keys[(iter+id)%len(keys)]
				_, err := tbl.tryLock(sc, k, iter%2 == 0, false)
				if err != nil {
					return
				}
				ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
				if err := tbl.lock(ctx, sc, k, iter%2 == 1, false); err != nil && !errors.Is(err, context.DeadlineExceeded) {
					cancel()
					return
				}
				cancel()
			}
		}(i, c)
		go func(sc *sqlConn) {
			defer wg.Done()
			time.Sleep(time.Millisecond)
			sc.releaseAllAdvisoryLocks(true)
		}(c)
	}
	wg.Wait()

	tbl.mu.Lock()
	if len(tbl.entries) != 0 {
		t.Fatalf("phase 2 leaked %d lock entries after Close", len(tbl.entries))
	}
	tbl.mu.Unlock()
	for i, c := range conns {
		c.advisoryMu.Lock()
		if len(c.sessAdvLocks) != 0 || len(c.xactAdvLocks) != 0 || !c.advClosed {
			t.Fatalf("conn %d invalid post-close state: sess=%d xact=%d closed=%v", i, len(c.sessAdvLocks), len(c.xactAdvLocks), c.advClosed)
		}
		c.advisoryMu.Unlock()
	}
}

func TestPGAdvisoryLock_XactLockHeldUntilCommitCompletes(t *testing.T) {
	_, db, cleanup := advLockOpenDB(t)
	defer cleanup()

	ctx := context.Background()
	c1, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c1.Close()
	c2, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()

	// Pause commit right after clearActiveTx(tx) and before tx.Commit(ctx).
	inCommit := make(chan struct{})
	releaseCommit := make(chan struct{})
	if err := c1.Raw(func(driverConn any) error {
		driverConn.(*sqlConn).beforeCommitTestHook = func() {
			close(inCommit)
			<-releaseCommit
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = c1.Raw(func(driverConn any) error {
			driverConn.(*sqlConn).beforeCommitTestHook = nil
			return nil
		})
	}()

	tx, err := c1.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	var nullBool stdsql.NullString
	if err := tx.QueryRowContext(ctx, `SELECT pg_advisory_xact_lock(801)`).Scan(&nullBool); err != nil {
		t.Fatal(err)
	}

	commitDone := make(chan error, 1)
	go func() {
		commitDone <- tx.Commit()
	}()

	select {
	case <-inCommit:
	case <-time.After(3 * time.Second):
		t.Fatal("commit did not reach beforeCommitTestHook")
	}

	// While c1 is paused inside commit (after clearActiveTx), c2 MUST NOT acquire 801.
	if advLockQueryBool(t, ctx, c2, `SELECT pg_try_advisory_lock(801)`) {
		close(releaseCommit)
		t.Fatal("c2 acquired xact lock 801 before commit completed")
	}
	waiterDone := make(chan error, 1)
	go func() {
		var dummy stdsql.NullString
		waiterDone <- c2.QueryRowContext(ctx, `SELECT pg_advisory_lock(801)`).Scan(&dummy)
	}()
	time.Sleep(25 * time.Millisecond)
	select {
	case err := <-waiterDone:
		close(releaseCommit)
		t.Fatalf("c2 waiter unblocked before commit completed: %v", err)
	default:
	}

	// Allow commit to complete; c2 must then wake and acquire 801.
	close(releaseCommit)
	if err := <-commitDone; err != nil {
		t.Fatalf("tx.Commit failed: %v", err)
	}
	select {
	case err := <-waiterDone:
		if err != nil {
			t.Fatalf("c2 waiter failed after commit: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("c2 waiter did not wake after commit completed")
	}
	if !advLockQueryBool(t, ctx, c2, `SELECT pg_advisory_unlock(801)`) {
		t.Fatal("c2 unlock 801 failed")
	}

	// Verify abort/failure path during commit also holds lock until abort completes.
	inCommit2 := make(chan struct{})
	releaseCommit2 := make(chan struct{})
	if err := c1.Raw(func(driverConn any) error {
		driverConn.(*sqlConn).beforeCommitTestHook = func() {
			close(inCommit2)
			<-releaseCommit2
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	tx2, err := c1.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx2.Rollback() }()
	if err := tx2.QueryRowContext(ctx, `SELECT pg_advisory_xact_lock(802)`).Scan(&nullBool); err != nil {
		t.Fatal(err)
	}
	commit2Done := make(chan error, 1)
	go func() {
		// Use raw sqlConn.commitActiveTx with a pre-cancelled ctx after hook runs.
		commit2Done <- c1.Raw(func(driverConn any) error {
			sc := driverConn.(*sqlConn)
			cctx, cancel := context.WithCancel(ctx)
			sc.beforeCommitTestHook = func() {
				cancel()
				close(inCommit2)
				<-releaseCommit2
			}
			return sc.commitActiveTx(cctx, sc.activeTx)
		})
	}()
	select {
	case <-inCommit2:
	case <-time.After(3 * time.Second):
		t.Fatal("commit2 did not reach beforeCommitTestHook")
	}
	if advLockQueryBool(t, ctx, c2, `SELECT pg_try_advisory_lock(802)`) {
		close(releaseCommit2)
		t.Fatal("c2 acquired xact lock 802 before failing commit aborted")
	}
	close(releaseCommit2)
	if err := <-commit2Done; !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled from failing commit, got %v", err)
	}
	if !advLockQueryBool(t, ctx, c2, `SELECT pg_try_advisory_lock(802)`) {
		t.Fatal("c2 failed to acquire 802 after failing commit finished")
	}
	advLockQueryVoid(t, ctx, c2, `SELECT pg_advisory_unlock_all()`)
}

func TestPGAdvisoryLock_AutocommitXactHeldForFullStatement(t *testing.T) {
	_, db, cleanup := advLockOpenDB(t)
	defer cleanup()

	ctx := context.Background()
	c1, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c1.Close()
	c2, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()

	// c2 holds key 902 so c1's single autocommit statement blocks after acquiring xact lock 901.
	advLockQueryVoid(t, ctx, c2, `SELECT pg_advisory_lock(902)`)
	stmtCtx, cancelStmt := context.WithCancel(ctx)
	defer cancelStmt()

	stmtDone := make(chan error, 1)
	go func() {
		var a, b stdsql.NullString
		stmtDone <- c1.QueryRowContext(stmtCtx, `SELECT pg_advisory_xact_lock(901), pg_advisory_lock(902)`).Scan(&a, &b)
	}()

	// Wait until c1 has executed column 1 and acquired xact lock 901.
	deadline := time.Now().Add(3 * time.Second)
	held := false
	for time.Now().Before(deadline) {
		if !advLockQueryBool(t, ctx, c2, `SELECT pg_try_advisory_lock(901)`) {
			held = true
			break
		}
		if !advLockQueryBool(t, ctx, c2, `SELECT pg_advisory_unlock(901)`) {
			t.Fatal("c2 failed to unlock temporary 901 probe")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !held {
		cancelStmt()
		_ = advLockQueryBool(t, ctx, c2, `SELECT pg_advisory_unlock(902)`)
		t.Fatal("c1 autocommit statement did not hold xact lock 901 while blocked on key 902")
	}

	// Unlock 902 so c1 finishes; key 901 must be released immediately after statement completion.
	if !advLockQueryBool(t, ctx, c2, `SELECT pg_advisory_unlock(902)`) {
		t.Fatal("c2 unlock 902 failed")
	}
	if err := <-stmtDone; err != nil {
		t.Fatalf("c1 autocommit statement failed: %v", err)
	}
	if !advLockQueryBool(t, ctx, c2, `SELECT pg_try_advisory_lock(901)`) {
		t.Fatal("c2 failed to acquire 901 after c1 autocommit statement completed")
	}
	advLockQueryVoid(t, ctx, c1, `SELECT pg_advisory_unlock_all()`)
	advLockQueryVoid(t, ctx, c2, `SELECT pg_advisory_unlock_all()`)

	// Verify cancellation path also releases autocommit xact lock 903.
	advLockQueryVoid(t, ctx, c2, `SELECT pg_advisory_lock(904)`)
	cancelCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	cancelDone := make(chan error, 1)
	go func() {
		var a, b stdsql.NullString
		cancelDone <- c1.QueryRowContext(cancelCtx, `SELECT pg_advisory_xact_lock(903), pg_advisory_lock(904)`).Scan(&a, &b)
	}()
	deadline = time.Now().Add(3 * time.Second)
	held = false
	for time.Now().Before(deadline) {
		if !advLockQueryBool(t, ctx, c2, `SELECT pg_try_advisory_lock(903)`) {
			held = true
			break
		}
		if !advLockQueryBool(t, ctx, c2, `SELECT pg_advisory_unlock(903)`) {
			t.Fatal("c2 failed to unlock temporary 903 probe")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !held {
		cancel()
		_ = advLockQueryBool(t, ctx, c2, `SELECT pg_advisory_unlock(904)`)
		t.Fatal("c1 autocommit statement did not hold xact lock 903 before cancel")
	}
	cancel()
	if err := <-cancelDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if !advLockQueryBool(t, ctx, c2, `SELECT pg_try_advisory_lock(903)`) {
		t.Fatal("c2 failed to acquire 903 after c1 autocommit statement was cancelled")
	}
	advLockQueryVoid(t, ctx, c2, `SELECT pg_advisory_unlock_all()`)
}

func TestPGAdvisoryLock_InsertReturningAndFailClosed(t *testing.T) {
	_, db, cleanup := advLockOpenDB(t)
	defer cleanup()

	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `CREATE TABLE adv_ret (id BIGINT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE adv_ret_tx WITH (document_format = 'json')`); err != nil {
		t.Fatal(err)
	}

	c1, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c1.Close()
	c2, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()

	// c1 holds key 1001. c2's INSERT ... RETURNING pg_try_advisory_lock(1001) must return false (NOT silently true).
	advLockQueryVoid(t, ctx, c1, `SELECT pg_advisory_lock(1001)`)
	var got bool
	if err := c2.QueryRowContext(ctx, `INSERT INTO adv_ret (id) VALUES (1) RETURNING pg_try_advisory_lock(1001)`).Scan(&got); err != nil {
		t.Fatalf("INSERT RETURNING try_lock (conflict): %v", err)
	}
	if got {
		t.Fatal("c2 INSERT RETURNING pg_try_advisory_lock(1001) returned true while c1 held key 1001")
	}

	// Non-conflicting INSERT ... RETURNING must actually acquire key 1002 on c2.
	if err := c2.QueryRowContext(ctx, `INSERT INTO adv_ret (id) VALUES (2) RETURNING pg_try_advisory_lock(1002)`).Scan(&got); err != nil {
		t.Fatalf("INSERT RETURNING try_lock (free): %v", err)
	}
	if !got {
		t.Fatal("c2 INSERT RETURNING pg_try_advisory_lock(1002) returned false for free lock")
	}
	if advLockQueryBool(t, ctx, c1, `SELECT pg_try_advisory_lock(1002)`) {
		t.Fatal("c1 acquired 1002 even though c2 acquired it via INSERT RETURNING")
	}
	if !advLockQueryBool(t, ctx, c2, `SELECT pg_advisory_unlock(1002)`) {
		t.Fatal("c2 unlock 1002 failed")
	}

	// Also verify transactional INSERT ... RETURNING path propagates catalogCtx.
	tx, err := c2.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	if err := tx.QueryRowContext(ctx, `INSERT INTO adv_ret_tx (_id, id) VALUES ('r1', 1) RETURNING pg_try_advisory_lock(1001)`).Scan(&got); err != nil {
		t.Fatalf("tx INSERT RETURNING try_lock (conflict): %v", err)
	}
	if got {
		t.Fatal("c2 tx INSERT RETURNING pg_try_advisory_lock(1001) returned true while c1 held key 1001")
	}
	advLockQueryVoid(t, ctx, c1, `SELECT pg_advisory_unlock_all()`)

	// Direct evaluation without a connection context must fail closed with SQLSTATE 0A000.
	litArg := []*query.Expr{query.Lit(query.Int64Value(1))}
	for _, tc := range []struct {
		name string
		args []*query.Expr
	}{
		{"PG_TRY_ADVISORY_LOCK", litArg},
		{"PG_ADVISORY_LOCK", litArg},
		{"PG_ADVISORY_UNLOCK", litArg},
		{"PG_ADVISORY_UNLOCK_ALL", nil},
	} {
		expr, handled, lerr := lowerPGAdvisoryLockFunc(tc.name, tc.args, context.Background())
		if !handled || lerr != nil {
			t.Fatalf("lower %s: handled=%v err=%v", tc.name, handled, lerr)
		}
		ce, cerr := query.CompileExpr(expr, func(string) int { return 0 }, nil)
		if cerr != nil {
			t.Fatalf("compile %s: %v", tc.name, cerr)
		}
		if _, evalErr := ce.Eval(nil, query.RowMeta{}, nil, query.NullSemanticsSQL); evalErr == nil {
			t.Fatalf("%s without connection must fail closed", tc.name)
		} else {
			var se *SQLStateError
			if !errors.As(evalErr, &se) || se.SQLState() != "0A000" {
				t.Fatalf("%s: expected SQLSTATE 0A000, got %T: %v", tc.name, evalErr, evalErr)
			}
		}
	}
}

func TestPGAdvisoryLock_DeadlockDetection(t *testing.T) {
	connector, db, cleanup := advLockOpenDB(t)
	defer cleanup()

	ctx := context.Background()
	c1, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c1.Close()
	c2, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()

	// Case 1: Shared -> exclusive upgrade deadlock on the same key (1101).
	advLockQueryVoid(t, ctx, c1, `SELECT pg_advisory_lock_shared(1101)`)
	advLockQueryVoid(t, ctx, c2, `SELECT pg_advisory_lock_shared(1101)`)

	c1Done := make(chan error, 1)
	go func() {
		var dummy stdsql.NullString
		c1Done <- c1.QueryRowContext(ctx, `SELECT pg_advisory_lock(1101)`).Scan(&dummy)
	}()

	// Wait until c1 registers as waiting on 1101.
	connector.advisoryMu.Lock()
	tbl := connector.advisoryLocks
	connector.advisoryMu.Unlock()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		tbl.mu.Lock()
		n := len(tbl.waiting)
		tbl.mu.Unlock()
		if n == 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	// c2 requesting exclusive upgrade on 1101 must immediately fail with SQLSTATE 40P01.
	advLockQuerySQLState(t, ctx, c2, "40P01", `SELECT pg_advisory_lock(1101)`)

	// Releasing c2's shared hold lets c1's upgrade succeed.
	if !advLockQueryBool(t, ctx, c2, `SELECT pg_advisory_unlock_shared(1101)`) {
		t.Fatal("c2 unlock_shared 1101 failed")
	}
	select {
	case err := <-c1Done:
		if err != nil {
			t.Fatalf("c1 upgrade after c2 unlock failed: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("c1 upgrade did not unblock after c2 unlock")
	}
	advLockQueryVoid(t, ctx, c1, `SELECT pg_advisory_unlock_all()`)

	// Case 2: Opposite-order exclusive deadlock (1102 <-> 1103).
	advLockQueryVoid(t, ctx, c1, `SELECT pg_advisory_lock(1102)`)
	advLockQueryVoid(t, ctx, c2, `SELECT pg_advisory_lock(1103)`)

	c1Done2 := make(chan error, 1)
	go func() {
		var dummy stdsql.NullString
		c1Done2 <- c1.QueryRowContext(ctx, `SELECT pg_advisory_lock(1103)`).Scan(&dummy)
	}()

	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		tbl.mu.Lock()
		n := len(tbl.waiting)
		tbl.mu.Unlock()
		if n == 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	advLockQuerySQLState(t, ctx, c2, "40P01", `SELECT pg_advisory_lock(1102)`)

	if !advLockQueryBool(t, ctx, c2, `SELECT pg_advisory_unlock(1103)`) {
		t.Fatal("c2 unlock 1103 failed")
	}
	select {
	case err := <-c1Done2:
		if err != nil {
			t.Fatalf("c1 lock 1103 after c2 unlock failed: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("c1 lock 1103 did not unblock after c2 unlock")
	}
	advLockQueryVoid(t, ctx, c1, `SELECT pg_advisory_unlock_all()`)

	tbl.mu.Lock()
	entries, waiting := len(tbl.entries), len(tbl.waiting)
	tbl.mu.Unlock()
	if entries != 0 || waiting != 0 {
		t.Fatalf("expected empty lock table after deadlock tests, got entries=%d waiting=%d", entries, waiting)
	}
}

func TestPGAdvisoryLock_SharedAcrossConnectors(t *testing.T) {
	opts := treedb.OptionsFor(treedb.ProfileDurable, t.TempDir())
	opts.ValueLog.PointerThreshold = 128
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	backend, closeBackend, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(backend)
	defer func() {
		_ = mgr.Close()
		_ = closeBackend()
	}()

	db1 := stdsql.OpenDB(NewConnector(mgr))
	db2 := stdsql.OpenDB(NewConnector(mgr))
	defer db2.Close()

	ctx := context.Background()
	c1, err := db1.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	c2, err := db2.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()

	advLockQueryVoid(t, ctx, c1, `SELECT pg_advisory_lock(42)`)
	if advLockQueryBool(t, ctx, c2, `SELECT pg_try_advisory_lock(42)`) {
		t.Fatal("db2 unexpectedly acquired lock 42 held by db1 on same CollectionManager")
	}

	// Closing db1 BEFORE its checked-out conn c1 must keep the shared table
	// reachable so closing c1 still releases lock 42 for db2.
	_ = db1.Close()
	if advLockQueryBool(t, ctx, c2, `SELECT pg_try_advisory_lock(42)`) {
		t.Fatal("db2 acquired lock 42 while db1's checked-out conn c1 was still open")
	}
	_ = c1.Close()
	if !advLockQueryBool(t, ctx, c2, `SELECT pg_try_advisory_lock(42)`) {
		t.Fatal("db2 failed to acquire lock 42 after db1's checked-out conn c1 closed")
	}
	if !advLockQueryBool(t, ctx, c2, `SELECT pg_advisory_unlock(42)`) {
		t.Fatal("db2 unlock 42 failed")
	}
	_ = c2.Close()
	_ = db2.Close()

	sharedAdvisoryMu.Lock()
	_, stillPresent := sharedAdvisoryTables[mgr.BackendIdentity()]
	sharedAdvisoryMu.Unlock()
	if stillPresent {
		t.Fatal("sharedAdvisoryTables leaked entry after all connectors closed")
	}
}

func TestPGAdvisoryLock_PartitionedInsertReturning(t *testing.T) {
	db, err := stdsql.Open("treedb", t.TempDir())
	if err != nil {
		t.Fatalf("open treedb: %v", err)
	}
	defer db.Close()
	db.SetMaxOpenConns(4)
	db.SetMaxIdleConns(4)

	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `CREATE TABLE adv_part (id BIGINT) PARTITION BY RANGE (id)`); err != nil {
		t.Fatalf("CREATE partitioned parent: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE adv_part_p1 PARTITION OF adv_part FOR VALUES FROM (0) TO (100)`); err != nil {
		t.Fatalf("CREATE partition: %v", err)
	}

	c1, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c1.Close()
	c2, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()

	advLockQueryVoid(t, ctx, c1, `SELECT pg_advisory_lock(2101)`)
	var got bool
	if err := c2.QueryRowContext(ctx, `INSERT INTO adv_part (id) VALUES (1) RETURNING pg_try_advisory_lock(2101)`).Scan(&got); err != nil {
		t.Fatalf("partitioned INSERT RETURNING try_lock (conflict): %v", err)
	}
	if got {
		t.Fatal("c2 partitioned INSERT RETURNING pg_try_advisory_lock(2101) returned true while c1 held 2101")
	}
	if err := c2.QueryRowContext(ctx, `INSERT INTO adv_part (id) VALUES (2) RETURNING pg_try_advisory_lock(2102)`).Scan(&got); err != nil {
		t.Fatalf("partitioned INSERT RETURNING try_lock (free): %v", err)
	}
	if !got {
		t.Fatal("c2 partitioned INSERT RETURNING pg_try_advisory_lock(2102) returned false")
	}
	if advLockQueryBool(t, ctx, c1, `SELECT pg_try_advisory_lock(2102)`) {
		t.Fatal("c1 acquired 2102 despite c2 acquiring it via partitioned INSERT RETURNING")
	}
	advLockQueryVoid(t, ctx, c1, `SELECT pg_advisory_unlock_all()`)
	advLockQueryVoid(t, ctx, c2, `SELECT pg_advisory_unlock_all()`)
}

func TestPGAdvisoryLock_ExclWaiterPreventsSharedStarvation(t *testing.T) {
	connector, db, cleanup := advLockOpenDB(t)
	defer cleanup()

	ctx := context.Background()
	c1, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c1.Close()
	c2, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()
	c3, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c3.Close()

	// c1 holds shared lock 1401; c2 queues for exclusive lock 1401.
	advLockQueryVoid(t, ctx, c1, `SELECT pg_advisory_lock_shared(1401)`)
	c2Done := make(chan error, 1)
	go func() {
		var dummy stdsql.NullString
		c2Done <- c2.QueryRowContext(ctx, `SELECT pg_advisory_lock(1401)`).Scan(&dummy)
	}()

	connector.advisoryMu.Lock()
	tbl := connector.advisoryLocks
	connector.advisoryMu.Unlock()
	key := advisoryLockKey{key: 1401}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		tbl.mu.Lock()
		e := tbl.entries[key]
		ew := 0
		if e != nil {
			ew = e.exclWaiters
		}
		tbl.mu.Unlock()
		if ew == 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	// New reader c3 must NOT bypass queued exclusive waiter c2 (try_lock -> false).
	if advLockQueryBool(t, ctx, c3, `SELECT pg_try_advisory_lock_shared(1401)`) {
		t.Fatal("c3 new shared try_lock bypassed queued exclusive waiter c2")
	}

	// Existing shared holder c1 MUST still be allowed re-entrant shared lock.
	if !advLockQueryBool(t, ctx, c1, `SELECT pg_try_advisory_lock_shared(1401)`) {
		t.Fatal("c1 re-entrant shared try_lock denied despite already holding shared lock")
	}

	// Blocking new reader c3 must wait behind c2.
	c3Done := make(chan error, 1)
	go func() {
		var dummy stdsql.NullString
		c3Done <- c3.QueryRowContext(ctx, `SELECT pg_advisory_lock_shared(1401)`).Scan(&dummy)
	}()
	time.Sleep(30 * time.Millisecond)
	select {
	case err := <-c3Done:
		t.Fatalf("c3 blocking shared bypassed queued exclusive waiter c2: %v", err)
	default:
	}

	// c1 unlocks both shared holds -> c2 MUST acquire exclusive FIRST while c3 stays blocked.
	if !advLockQueryBool(t, ctx, c1, `SELECT pg_advisory_unlock_shared(1401)`) {
		t.Fatal("c1 first unlock_shared failed")
	}
	if !advLockQueryBool(t, ctx, c1, `SELECT pg_advisory_unlock_shared(1401)`) {
		t.Fatal("c1 second unlock_shared failed")
	}
	select {
	case err := <-c2Done:
		if err != nil {
			t.Fatalf("c2 exclusive failed: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("c2 exclusive waiter did not acquire after c1 unlocked")
	}
	time.Sleep(25 * time.Millisecond)
	select {
	case err := <-c3Done:
		t.Fatalf("c3 shared unblocked while c2 still held exclusive: %v", err)
	default:
	}

	// Once c2 unlocks exclusive, c3 acquires shared.
	if !advLockQueryBool(t, ctx, c2, `SELECT pg_advisory_unlock(1401)`) {
		t.Fatal("c2 unlock exclusive failed")
	}
	select {
	case err := <-c3Done:
		if err != nil {
			t.Fatalf("c3 shared failed after c2 unlock: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("c3 shared waiter did not acquire after c2 unlocked")
	}
	if !advLockQueryBool(t, ctx, c3, `SELECT pg_advisory_unlock_shared(1401)`) {
		t.Fatal("c3 unlock_shared failed")
	}

	tbl.mu.Lock()
	entries, waiting := len(tbl.entries), len(tbl.waiting)
	tbl.mu.Unlock()
	if entries != 0 || waiting != 0 {
		t.Fatalf("expected empty lock table, got entries=%d waiting=%d", entries, waiting)
	}
}

func TestPGAdvisoryLock_CancelledExclWaiterWakesSharedAndWriterPrefDeadlock(t *testing.T) {
	connector, db, cleanup := advLockOpenDB(t)
	defer cleanup()

	ctx := context.Background()
	cA, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer cA.Close()
	cB, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer cB.Close()
	cC, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer cC.Close()

	connector.advisoryMu.Lock()
	tbl := connector.advisoryLocks
	connector.advisoryMu.Unlock()

	// Case 1: Cancelling the last queued exclusive waiter wakes waiting shared readers immediately.
	advLockQueryVoid(t, ctx, cA, `SELECT pg_advisory_lock_shared(1801)`)
	if tbl == nil {
		connector.advisoryMu.Lock()
		tbl = connector.advisoryLocks
		connector.advisoryMu.Unlock()
	}
	keyX := advisoryLockKey{key: 1801}
	bCtx, cancelB := context.WithCancel(ctx)
	bDone := make(chan error, 1)
	go func() {
		var dummy stdsql.NullString
		bDone <- cB.QueryRowContext(bCtx, `SELECT pg_advisory_lock(1801)`).Scan(&dummy)
	}()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		tbl.mu.Lock()
		e := tbl.entries[keyX]
		ew := 0
		if e != nil {
			ew = e.exclWaiters
		}
		tbl.mu.Unlock()
		if ew == 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	cDone := make(chan error, 1)
	go func() {
		var dummy stdsql.NullString
		cDone <- cC.QueryRowContext(ctx, `SELECT pg_advisory_lock_shared(1801)`).Scan(&dummy)
	}()
	time.Sleep(25 * time.Millisecond)
	select {
	case err := <-cDone:
		cancelB()
		t.Fatalf("cC shared bypassed queued exclusive waiter cB: %v", err)
	default:
	}

	// Cancel cB while cA STILL holds shared 1801 -> cC MUST acquire shared promptly.
	cancelB()
	if err := <-bDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cB context.Canceled, got %v", err)
	}
	select {
	case err := <-cDone:
		if err != nil {
			t.Fatalf("cC shared failed after cB cancelled: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("cC shared stayed blocked after last exclusive waiter cB cancelled")
	}
	advLockQueryVoid(t, ctx, cA, `SELECT pg_advisory_unlock_all()`)
	advLockQueryVoid(t, ctx, cC, `SELECT pg_advisory_unlock_all()`)

	// Case 2: 3-session writer-preference deadlock:
	// A holds shared(X), B waits exclusive(X), C holds exclusive(Y) and waits shared(X) behind B,
	// A requests exclusive(Y) -> must detect deadlock (40P01) immediately.
	advLockQueryVoid(t, ctx, cA, `SELECT pg_advisory_lock_shared(1802)`)
	advLockQueryVoid(t, ctx, cC, `SELECT pg_advisory_lock(1803)`)

	bCtx2, cancelB2 := context.WithCancel(ctx)
	bDone2 := make(chan error, 1)
	go func() {
		var dummy stdsql.NullString
		bDone2 <- cB.QueryRowContext(bCtx2, `SELECT pg_advisory_lock(1802)`).Scan(&dummy)
	}()
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		tbl.mu.Lock()
		e := tbl.entries[advisoryLockKey{key: 1802}]
		ew := 0
		if e != nil {
			ew = e.exclWaiters
		}
		tbl.mu.Unlock()
		if ew == 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	cCtx2, cancelC2 := context.WithCancel(ctx)
	cDone2 := make(chan error, 1)
	go func() {
		var dummy stdsql.NullString
		cDone2 <- cC.QueryRowContext(cCtx2, `SELECT pg_advisory_lock_shared(1802)`).Scan(&dummy)
	}()
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		tbl.mu.Lock()
		wn := len(tbl.waiting)
		tbl.mu.Unlock()
		if wn == 2 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	advLockQuerySQLState(t, ctx, cA, "40P01", `SELECT pg_advisory_lock(1803)`)

	cancelB2()
	cancelC2()
	<-bDone2
	<-cDone2
	advLockQueryVoid(t, ctx, cA, `SELECT pg_advisory_unlock_all()`)
	advLockQueryVoid(t, ctx, cC, `SELECT pg_advisory_unlock_all()`)

	tbl.mu.Lock()
	entries, waiting := len(tbl.entries), len(tbl.waiting)
	tbl.mu.Unlock()
	if entries != 0 || waiting != 0 {
		t.Fatalf("expected empty lock table, got entries=%d waiting=%d", entries, waiting)
	}
}

func TestPGAdvisoryLock_VolatileInSQLFuncAndGeneratedCol(t *testing.T) {
	_, db, cleanup := advLockOpenDB(t)
	defer cleanup()

	ctx := context.Background()
	c1, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c1.Close()
	c2, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()

	// STRICT SQL function must NOT silently evaluate pg_try_advisory_lock twice.
	if _, err := db.ExecContext(ctx, `CREATE FUNCTION strict_id(x boolean) RETURNS boolean AS $$ SELECT x $$ LANGUAGE SQL STRICT`); err != nil {
		t.Fatalf("CREATE FUNCTION strict_id: %v", err)
	}
	var got bool
	if err := c1.QueryRowContext(ctx, `SELECT strict_id(pg_try_advisory_lock(2001))`).Scan(&got); err == nil {
		// If ever supported with single evaluation, verify only 1 hold was acquired.
		if !advLockQueryBool(t, ctx, c1, `SELECT pg_advisory_unlock(2001)`) {
			t.Fatal("c1 failed single unlock after strict_id")
		}
		if !advLockQueryBool(t, ctx, c2, `SELECT pg_try_advisory_lock(2001)`) {
			t.Fatal("strict_id duplicated pg_try_advisory_lock(2001) hold")
		}
		advLockQueryVoid(t, ctx, c2, `SELECT pg_advisory_unlock_all()`)
	} else if !errors.Is(err, ErrUnsupportedSQL) {
		t.Fatalf("expected ErrUnsupportedSQL for repeated volatile arg in strict_id, got %v", err)
	}
	// Verify no leaked hold remains from the rejected call.
	if !advLockQueryBool(t, ctx, c2, `SELECT pg_try_advisory_lock(2001)`) {
		t.Fatal("rejected strict_id call leaked lock 2001")
	}
	advLockQueryVoid(t, ctx, c2, `SELECT pg_advisory_unlock_all()`)

	// Non-strict single-reference SQL function acquires exactly 1 hold.
	if _, err := db.ExecContext(ctx, `CREATE FUNCTION adv_id(x boolean) RETURNS boolean AS $$ SELECT x $$ LANGUAGE SQL`); err != nil {
		t.Fatalf("CREATE FUNCTION adv_id: %v", err)
	}
	if !advLockQueryBool(t, ctx, c1, `SELECT adv_id(pg_try_advisory_lock(2002))`) {
		t.Fatal("adv_id(pg_try_advisory_lock(2002)) returned false")
	}
	if !advLockQueryBool(t, ctx, c1, `SELECT pg_advisory_unlock(2002)`) {
		t.Fatal("c1 single unlock 2002 failed")
	}
	if !advLockQueryBool(t, ctx, c2, `SELECT pg_try_advisory_lock(2002)`) {
		t.Fatal("adv_id acquired more than 1 hold on 2002")
	}
	advLockQueryVoid(t, ctx, c2, `SELECT pg_advisory_unlock_all()`)

	// Generated columns must reject volatile advisory lock functions.
	if _, err := db.ExecContext(ctx, `CREATE TABLE adv_gen_bad (id BIGINT, lk BOOLEAN GENERATED ALWAYS AS (pg_try_advisory_lock(id)) STORED)`); err == nil {
		t.Fatal("expected generated column using pg_try_advisory_lock to be rejected as volatile")
	}
}

func TestPGAdvisoryLock_UpdateFromPropagatesCatalogCtx(t *testing.T) {
	_, db, cleanup := advLockOpenDB(t)
	defer cleanup()

	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `CREATE TABLE adv_uf (id BIGINT, ok BOOLEAN)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE adv_src (id BIGINT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO adv_uf (id, ok) VALUES (1, false)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO adv_src (id) VALUES (1)`); err != nil {
		t.Fatal(err)
	}

	c1, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c1.Close()
	c2, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()

	// While c1 holds 2301, UPDATE ... FROM must observe conflict and store false.
	advLockQueryVoid(t, ctx, c1, `SELECT pg_advisory_lock(2301)`)
	if _, err := c2.ExecContext(ctx, `UPDATE adv_uf SET ok = pg_try_advisory_lock(2301) FROM adv_src WHERE adv_uf.id = adv_src.id`); err != nil {
		t.Fatalf("UPDATE FROM conflict: %v", err)
	}
	var okVal bool
	if err := c2.QueryRowContext(ctx, `SELECT ok FROM adv_uf WHERE id = 1`).Scan(&okVal); err != nil {
		t.Fatal(err)
	}
	if okVal {
		t.Fatal("UPDATE FROM set ok=true while c1 held key 2301")
	}

	// Once c1 unlocks, UPDATE ... FROM acquires 2301 on c2 and stores true.
	if !advLockQueryBool(t, ctx, c1, `SELECT pg_advisory_unlock(2301)`) {
		t.Fatal("c1 unlock 2301 failed")
	}
	if _, err := c2.ExecContext(ctx, `UPDATE adv_uf SET ok = pg_try_advisory_lock(2301) FROM adv_src WHERE adv_uf.id = adv_src.id`); err != nil {
		t.Fatalf("UPDATE FROM free: %v", err)
	}
	if err := c2.QueryRowContext(ctx, `SELECT ok FROM adv_uf WHERE id = 1`).Scan(&okVal); err != nil {
		t.Fatal(err)
	}
	if !okVal {
		t.Fatal("UPDATE FROM set ok=false when key 2301 was free")
	}
	if advLockQueryBool(t, ctx, c1, `SELECT pg_try_advisory_lock(2301)`) {
		t.Fatal("c1 acquired 2301 despite c2 locking it via UPDATE FROM")
	}
	advLockQueryVoid(t, ctx, c2, `SELECT pg_advisory_unlock_all()`)
}

func TestPGAdvisoryLock_ConcurrentFirstLookupVsClose(t *testing.T) {
	opts := treedb.OptionsFor(treedb.ProfileDurable, t.TempDir())
	opts.ValueLog.PointerThreshold = 128
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	backend, closeBackend, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(backend)
	defer func() {
		_ = mgr.Close()
		_ = closeBackend()
	}()
	connector := NewConnector(mgr)

	for range 64 {
		sc := &sqlConn{connector: connector}
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			_ = sc.advisoryLockTable()
		}()
		go func() {
			defer wg.Done()
			sc.releaseAllAdvisoryLocks(true)
		}()
		wg.Wait()
		sc.releaseAllAdvisoryLocks(true)
	}

	sharedAdvisoryMu.Lock()
	_, stillPresent := sharedAdvisoryTables[mgr.BackendIdentity()]
	sharedAdvisoryMu.Unlock()
	if stillPresent {
		t.Fatal("sharedAdvisoryTables leaked entry after concurrent first-lookup vs Close")
	}
}

func TestPGAdvisoryLock_TableFuncArgs(t *testing.T) {
	_, db, cleanup := advLockOpenDB(t)
	defer cleanup()

	ctx := context.Background()
	c1, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c1.Close()
	c2, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()

	// Conflicting lock inside table-function arg must return false (not 0A000 or true).
	advLockQueryVoid(t, ctx, c1, `SELECT pg_advisory_lock(2601)`)
	if advLockQueryBool(t, ctx, c2, `SELECT * FROM unnest(ARRAY[pg_try_advisory_lock(2601)])`) {
		t.Fatal("unnest(ARRAY[pg_try_advisory_lock(2601)]) returned true while c1 held 2601")
	}

	// Free lock inside table-function arg acquires the lock on c2.
	if !advLockQueryBool(t, ctx, c2, `SELECT * FROM unnest(ARRAY[pg_try_advisory_lock(2602)])`) {
		t.Fatal("unnest(ARRAY[pg_try_advisory_lock(2602)]) returned false for free lock")
	}
	if advLockQueryBool(t, ctx, c1, `SELECT pg_try_advisory_lock(2602)`) {
		t.Fatal("c1 acquired 2602 despite c2 locking it via unnest arg")
	}
	advLockQueryVoid(t, ctx, c1, `SELECT pg_advisory_unlock_all()`)
	advLockQueryVoid(t, ctx, c2, `SELECT pg_advisory_unlock_all()`)
}

func TestPGAdvisoryLock_MixedReturningTableLockNoDeadlock(t *testing.T) {
	_, db, cleanup := advLockOpenDB(t)
	defer cleanup()

	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `CREATE TABLE adv_mix (id BIGINT)`); err != nil {
		t.Fatal(err)
	}

	cA, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer cA.Close()
	cB, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer cB.Close()

	advLockQueryVoid(t, ctx, cA, `SELECT pg_advisory_lock(2801)`)

	// Blocking advisory lock inside RETURNING (direct or wrapped) and inside
	// DML VALUES is rejected immediately with 0A000 so it cannot deadlock
	// against table locks.
	advLockQuerySQLState(t, ctx, cB, "0A000", `INSERT INTO adv_mix (id) VALUES (1) RETURNING pg_advisory_lock(2801)`)
	advLockQuerySQLState(t, ctx, cB, "0A000", `INSERT INTO adv_mix (id) VALUES (1) RETURNING pg_advisory_lock(2801) IS NULL`)
	advLockQuerySQLState(t, ctx, cB, "0A000", `INSERT INTO adv_mix (id) VALUES (pg_advisory_lock(2801)) RETURNING id`)
	// A can still insert into adv_mix without deadlock.
	if _, err := cA.ExecContext(ctx, `INSERT INTO adv_mix (id) VALUES (4)`); err != nil {
		t.Fatalf("cA insert after rejected blocking DML: %v", err)
	}

	// Non-blocking try_lock in RETURNING still works without blocking or deadlocking.
	if advLockQueryBool(t, ctx, cB, `INSERT INTO adv_mix (id) VALUES (2) RETURNING pg_try_advisory_lock(2801)`) {
		t.Fatal("cB try_lock in RETURNING returned true while cA held 2801")
	}
	if !advLockQueryBool(t, ctx, cA, `INSERT INTO adv_mix (id) VALUES (3) RETURNING pg_try_advisory_lock(2801)`) {
		t.Fatal("cA re-entrant try_lock in RETURNING returned false")
	}
	advLockQueryVoid(t, ctx, cA, `SELECT pg_advisory_unlock_all()`)
}

func TestPGAdvisoryLock_LateralJoinOnCondition(t *testing.T) {
	_, db, cleanup := advLockOpenDB(t)
	defer cleanup()

	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `CREATE TABLE adv_lat (id BIGINT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO adv_lat (id) VALUES (2951), (2952)`); err != nil {
		t.Fatal(err)
	}

	c1, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c1.Close()
	c2, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()

	// c1 holds 2951 so only row 2952 matches JOIN LATERAL ... ON pg_try_advisory_lock(t.id).
	advLockQueryVoid(t, ctx, c1, `SELECT pg_advisory_lock(2951)`)
	rows, err := c2.QueryContext(ctx, `SELECT t.id FROM adv_lat t JOIN LATERAL (SELECT t.id AS id) s ON pg_try_advisory_lock(t.id) ORDER BY t.id`)
	if err != nil {
		t.Fatalf("JOIN LATERAL ON pg_try_advisory_lock: %v", err)
	}
	var got []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			t.Fatal(err)
		}
		got = append(got, id)
	}
	rows.Close()
	if len(got) != 1 || got[0] != 2952 {
		t.Fatalf("JOIN LATERAL matched ids = %v, want [2952]", got)
	}
	if advLockQueryBool(t, ctx, c1, `SELECT pg_try_advisory_lock(2952)`) {
		t.Fatal("c1 acquired 2952 despite c2 locking it in JOIN LATERAL ON")
	}
	advLockQueryVoid(t, ctx, c1, `SELECT pg_advisory_unlock_all()`)
	advLockQueryVoid(t, ctx, c2, `SELECT pg_advisory_unlock_all()`)
}

func TestPGAdvisoryLock_TxDDLBarrierRejectsContendedWait(t *testing.T) {
	_, db, cleanup := advLockOpenDB(t)
	defer cleanup()

	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `CREATE TABLE adv_ddl WITH (document_format = 'json')`); err != nil {
		t.Fatal(err)
	}

	cA, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer cA.Close()
	cB, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer cB.Close()

	// Session A holds advisory lock 1.
	advLockQueryVoid(t, ctx, cA, `SELECT pg_advisory_lock(1)`)

	// Session B starts a tx and performs DML, acquiring txDDLUnlock.
	txB, err := cB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = txB.Rollback() }()
	if _, err := txB.ExecContext(ctx, `INSERT INTO adv_ddl (_id, v) VALUES ('d1', 1)`); err != nil {
		t.Fatalf("txB insert: %v", err)
	}

	// Contended blocking advisory wait while holding txDDLUnlock MUST fail
	// immediately with SQLSTATE 0A000 instead of deadlocking with ALTER TABLE.
	var dummy stdsql.NullString
	err = txB.QueryRowContext(ctx, `SELECT pg_advisory_lock(1)`).Scan(&dummy)
	var se *SQLStateError
	if !errors.As(err, &se) || se.SQLState() != "0A000" {
		t.Fatalf("expected SQLSTATE 0A000 for contended wait holding txDDLUnlock, got %v", err)
	}

	// Uncontended blocking advisory lock still succeeds while holding txDDLUnlock.
	if err := txB.QueryRowContext(ctx, `SELECT pg_advisory_lock(2)`).Scan(&dummy); err != nil {
		t.Fatalf("uncontended pg_advisory_lock(2) failed while holding txDDLUnlock: %v", err)
	}
	if err := txB.Rollback(); err != nil {
		t.Fatalf("txB rollback: %v", err)
	}
	// Session A's ALTER TABLE completes cleanly (not deadlocked).
	if _, err := cA.ExecContext(ctx, `ALTER TABLE adv_ddl ADD COLUMN extra TEXT`); err != nil {
		t.Fatalf("cA ALTER TABLE failed: %v", err)
	}
	advLockQueryVoid(t, ctx, cA, `SELECT pg_advisory_unlock_all()`)
	advLockQueryVoid(t, ctx, cB, `SELECT pg_advisory_unlock_all()`)
}

func waitForAdvisoryLockWaiter(t *testing.T, connector *Connector, key int64, two bool, timeout time.Duration) {
	t.Helper()
	want := advisoryLockKey{key: key, two: two}
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		tbl := acquireConnectorAdvisoryTable(connector)
		if tbl != nil {
			tbl.mu.Lock()
			for _, w := range tbl.waiting {
				if w.key == want {
					tbl.mu.Unlock()
					return
				}
			}
			tbl.mu.Unlock()
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for advisory lock waiter on key %d (two=%v)", key, two)
}

func acquireConnectorAdvisoryTable(connector *Connector) *advisoryLockTable {
	if connector == nil {
		return nil
	}
	connector.advisoryMu.Lock()
	defer connector.advisoryMu.Unlock()
	return connector.advisoryLocks
}

func TestPGAdvisoryLock_DatabaseSQLDeadlockAbortsVictim(t *testing.T) {
	connector, db, cleanup := advLockOpenDB(t)
	defer cleanup()

	ctx := context.Background()
	cA, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer cA.Close()
	cB, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer cB.Close()

	txA, err := cA.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = txA.Rollback() }()
	txB, err := cB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = txB.Rollback() }()

	var voidVal stdsql.NullString
	if err := txA.QueryRowContext(ctx, `SELECT pg_advisory_xact_lock(3101)`).Scan(&voidVal); err != nil {
		t.Fatal(err)
	}
	if err := txB.QueryRowContext(ctx, `SELECT pg_advisory_xact_lock(3102)`).Scan(&voidVal); err != nil {
		t.Fatal(err)
	}

	aDone := make(chan error, 1)
	go func() {
		var v stdsql.NullString
		aDone <- txA.QueryRowContext(ctx, `SELECT pg_advisory_xact_lock(3102)`).Scan(&v)
	}()
	waitForAdvisoryLockWaiter(t, connector, 3102, false, 3*time.Second)

	// txB hits deadlock (40P01) which must abort txB and release 3102 immediately.
	err = txB.QueryRowContext(ctx, `SELECT pg_advisory_xact_lock(3101)`).Scan(&voidVal)
	var se *SQLStateError
	if !errors.As(err, &se) || se.SQLState() != "40P01" {
		t.Fatalf("expected SQLSTATE 40P01 for victim txB, got %v", err)
	}

	// Survivor txA must progress immediately WITHOUT victim calling Rollback() or Close().
	select {
	case aErr := <-aDone:
		if aErr != nil {
			t.Fatalf("surviving txA failed after victim deadlock: %v", aErr)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("surviving txA stayed blocked after victim txB received 40P01")
	}

	// Subsequent statement on victim txB must fail with 25P02.
	var one int
	err = txB.QueryRowContext(ctx, `SELECT 1`).Scan(&one)
	if !errors.As(err, &se) || se.SQLState() != "25P02" {
		t.Fatalf("expected SQLSTATE 25P02 on victim txB after deadlock, got %v", err)
	}

	// Victim txB.Commit() must FAIL (never return nil).
	err = txB.Commit()
	if !errors.As(err, &se) || se.SQLState() != "25P02" {
		t.Fatalf("expected SQLSTATE 25P02 from victim txB.Commit(), got %v", err)
	}

	// Survivor txA commits cleanly.
	if err := txA.Commit(); err != nil {
		t.Fatalf("surviving txA.Commit() failed: %v", err)
	}
}

func TestPGAdvisoryLock_VoidResultVsNull(t *testing.T) {
	_, db, cleanup := advLockOpenDB(t)
	defer cleanup()

	ctx := context.Background()
	c, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	// Successful void calls MUST NOT be SQL NULL.
	for _, q := range []string{
		`SELECT pg_advisory_lock(3201) IS NULL`,
		`SELECT pg_advisory_lock_shared(3201) IS NULL`,
		`SELECT pg_advisory_xact_lock(3201) IS NULL`,
		`SELECT pg_advisory_xact_lock_shared(3201) IS NULL`,
		`SELECT pg_advisory_unlock_all() IS NULL`,
	} {
		if advLockQueryBool(t, ctx, c, q) {
			t.Fatalf("%s returned true, want false (void is not SQL NULL)", q)
		}
	}

	// STRICT NULL propagation MUST still return SQL NULL.
	for _, q := range []string{
		`SELECT pg_advisory_lock(NULL) IS NULL`,
		`SELECT pg_advisory_lock(NULL, 1) IS NULL`,
		`SELECT pg_advisory_lock(1, NULL) IS NULL`,
		`SELECT pg_advisory_xact_lock(1, NULL) IS NULL`,
		`SELECT pg_advisory_lock_shared(NULL) IS NULL`,
	} {
		if !advLockQueryBool(t, ctx, c, q) {
			t.Fatalf("%s returned false, want true (STRICT NULL propagation)", q)
		}
	}
}

func advLockTriggerDeadlockVictim(t *testing.T, ctx context.Context, cA, cB *stdsql.Conn, k1, k2 int64) (*stdsql.Tx, *stdsql.Tx) {
	t.Helper()
	txA, err := cA.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	txB, err := cB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	var voidVal stdsql.NullString
	if err := txA.QueryRowContext(ctx, `SELECT pg_advisory_xact_lock($1)`, k1).Scan(&voidVal); err != nil {
		t.Fatal(err)
	}
	if err := txB.QueryRowContext(ctx, `SELECT pg_advisory_xact_lock($1)`, k2).Scan(&voidVal); err != nil {
		t.Fatal(err)
	}
	aDone := make(chan error, 1)
	go func() {
		var v stdsql.NullString
		aDone <- txA.QueryRowContext(ctx, `SELECT pg_advisory_xact_lock($1)`, k2).Scan(&v)
	}()
	time.Sleep(40 * time.Millisecond)

	err = txB.QueryRowContext(ctx, `SELECT pg_advisory_xact_lock($1)`, k1).Scan(&voidVal)
	var se *SQLStateError
	if !errors.As(err, &se) || se.SQLState() != "40P01" {
		t.Fatalf("expected SQLSTATE 40P01 for victim txB, got %v", err)
	}
	select {
	case aErr := <-aDone:
		if aErr != nil {
			t.Fatalf("surviving txA failed: %v", aErr)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("surviving txA stayed blocked after victim deadlock")
	}
	return txA, txB
}

func TestPGAdvisoryLock_DeadlockVictimRejectsSQLRollbackAndAutocommit(t *testing.T) {
	_, db, cleanup := advLockOpenDB(t)
	defer cleanup()

	ctx := context.Background()
	cA, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer cA.Close()
	cB, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer cB.Close()

	txA, txB := advLockTriggerDeadlockVictim(t, ctx, cA, cB, 3301, 3302)
	defer func() { _ = txA.Rollback() }()
	defer func() { _ = txB.Rollback() }()

	// Driver-managed tx handle must reject SQL ROLLBACK without clearing deadlock state.
	if _, err := txB.ExecContext(ctx, `ROLLBACK`); !errors.Is(err, ErrTransactionsUnsupported) {
		t.Fatalf("expected ErrTransactionsUnsupported for SQL ROLLBACK on deadlocked driver tx, got %v", err)
	}

	// Subsequent DDL on the same victim handle must fail with 25P02, not autocommit.
	var se *SQLStateError
	_, err = txB.ExecContext(ctx, `CREATE TABLE deadlock_victim_tbl (id INT PRIMARY KEY)`)
	if !errors.As(err, &se) || se.SQLState() != "25P02" {
		t.Fatalf("expected SQLSTATE 25P02 for CREATE TABLE on victim txB, got %v", err)
	}

	if err := txB.Rollback(); err != nil {
		t.Fatalf("victim txB.Rollback() failed: %v", err)
	}
	if err := txA.Commit(); err != nil {
		t.Fatalf("txA.Commit() failed: %v", err)
	}

	// Table must not exist after rollback.
	if _, err := db.ExecContext(ctx, `INSERT INTO deadlock_victim_tbl (id) VALUES (1)`); err == nil {
		t.Fatal("deadlock_victim_tbl should not exist after victim txB rolled back")
	}
}

func TestPGAdvisoryLock_DeadlockVictimRejectsCopyFrom(t *testing.T) {
	dataDir := t.TempDir()
	ndjsonPath := filepath.Join(dataDir, "rows.ndjson")
	if err := os.WriteFile(ndjsonPath, []byte(`{"id":1,"name":"bad"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	db, _ := ingestFilesOpenSQLDB(t, WithAllowCopyFromFile(true), WithCopyFromRoots([]string{dataDir}))
	db.SetMaxOpenConns(4)
	db.SetMaxIdleConns(4)

	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `CREATE TABLE adv_copy_victim (id INT PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatal(err)
	}

	cA, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer cA.Close()
	cB, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer cB.Close()

	txA, txB := advLockTriggerDeadlockVictim(t, ctx, cA, cB, 3401, 3402)
	defer func() { _ = txA.Rollback() }()
	defer func() { _ = txB.Rollback() }()

	var se *SQLStateError
	_, err = txB.ExecContext(ctx, fmt.Sprintf(`COPY adv_copy_victim FROM '%s' (FORMAT ndjson)`, ndjsonPath))
	if !errors.As(err, &se) || se.SQLState() != "25P02" {
		t.Fatalf("expected SQLSTATE 25P02 for COPY FROM on victim txB, got %v", err)
	}

	if err := txB.Rollback(); err != nil {
		t.Fatalf("victim txB.Rollback() failed: %v", err)
	}
	if err := txA.Commit(); err != nil {
		t.Fatalf("txA.Commit() failed: %v", err)
	}

	var count int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM adv_copy_victim`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("expected 0 rows in adv_copy_victim after rejected COPY FROM, got %d", count)
	}
}

func TestPGAdvisoryLock_LimitZeroSkipsVolatileAdvisoryCalls(t *testing.T) {
	_, db, cleanup := advLockOpenDB(t)
	defer cleanup()

	ctx := context.Background()
	cA, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer cA.Close()
	cB, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer cB.Close()

	// 1. SELECT pg_try_advisory_lock(7) LIMIT 0 returns 0 rows (with column metadata)
	// and does NOT acquire lock 7.
	rows, err := cA.QueryContext(ctx, `SELECT pg_try_advisory_lock(7) AS ok LIMIT 0`)
	if err != nil {
		t.Fatalf("LIMIT 0 try_lock query failed: %v", err)
	}
	cols, err := rows.Columns()
	if err != nil {
		_ = rows.Close()
		t.Fatal(err)
	}
	if len(cols) != 1 || cols[0] != "ok" {
		_ = rows.Close()
		t.Fatalf("LIMIT 0 cols=%v, want [ok]", cols)
	}
	if rows.Next() {
		_ = rows.Close()
		t.Fatal("expected 0 rows from LIMIT 0 query")
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		t.Fatal(err)
	}
	_ = rows.Close()

	if advLockQueryBool(t, ctx, cA, `SELECT pg_advisory_unlock(7)`) {
		t.Fatal("pg_advisory_unlock(7) returned true after LIMIT 0 query; lock 7 must not have been acquired")
	}

	// 2. Contended blocking SELECT pg_advisory_lock(8) LIMIT 0 returns 0 rows immediately without blocking.
	if !advLockQueryBool(t, ctx, cA, `SELECT pg_try_advisory_lock(8)`) {
		t.Fatal("cA failed to acquire lock 8")
	}
	defer advLockQueryBool(t, ctx, cA, `SELECT pg_advisory_unlock(8)`)

	qCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	rows2, err := cB.QueryContext(qCtx, `SELECT pg_advisory_lock(8) LIMIT 0`)
	if err != nil {
		t.Fatalf("LIMIT 0 blocking advisory lock failed or blocked: %v", err)
	}
	cols2, err := rows2.Columns()
	if err != nil {
		_ = rows2.Close()
		t.Fatal(err)
	}
	if len(cols2) != 1 {
		_ = rows2.Close()
		t.Fatalf("LIMIT 0 blocking lock cols=%v, want 1 column", cols2)
	}
	if rows2.Next() {
		_ = rows2.Close()
		t.Fatal("expected 0 rows from contended LIMIT 0 blocking lock query")
	}
	if err := rows2.Err(); err != nil {
		_ = rows2.Close()
		t.Fatal(err)
	}
	rows2.Close()

	// 3. Scalar subquery with contended blocking lock under LIMIT 0 returns 0 rows without blocking.
	rows3, err := cB.QueryContext(qCtx, `SELECT (SELECT pg_advisory_lock(8)) LIMIT 0`)
	if err != nil {
		t.Fatalf("LIMIT 0 scalar subquery blocking advisory lock failed or blocked: %v", err)
	}
	if rows3.Next() {
		_ = rows3.Close()
		t.Fatal("expected 0 rows from LIMIT 0 scalar subquery query")
	}
	_ = rows3.Close()

	// 4. WHERE predicate advisory lock under LIMIT 0 acquires no locks.
	rows4, err := cA.QueryContext(ctx, `SELECT i FROM generate_series(1,2) AS g(i) WHERE pg_try_advisory_lock(i+40) LIMIT 0`)
	if err != nil {
		t.Fatalf("LIMIT 0 WHERE advisory lock failed: %v", err)
	}
	if rows4.Next() {
		_ = rows4.Close()
		t.Fatal("expected 0 rows from LIMIT 0 WHERE query")
	}
	_ = rows4.Close()
	if advLockQueryBool(t, ctx, cA, `SELECT pg_advisory_unlock(41)`) || advLockQueryBool(t, ctx, cA, `SELECT pg_advisory_unlock(42)`) {
		t.Fatal("LIMIT 0 WHERE acquired advisory lock 41 or 42")
	}

	// 5. Positive LIMIT slices rows before projecting volatile advisory calls.
	var got31 bool
	if err := cA.QueryRowContext(ctx, `SELECT pg_try_advisory_lock(i+30) FROM generate_series(1,2) AS g(i) LIMIT 1`).Scan(&got31); err != nil {
		t.Fatalf("LIMIT 1 advisory lock failed: %v", err)
	}
	if !got31 {
		t.Fatal("expected LIMIT 1 query to acquire lock 31")
	}
	if !advLockQueryBool(t, ctx, cA, `SELECT pg_advisory_unlock(31)`) {
		t.Fatal("expected lock 31 to be held after LIMIT 1 query")
	}
	if advLockQueryBool(t, ctx, cA, `SELECT pg_advisory_unlock(32)`) {
		t.Fatal("LIMIT 1 query acquired excluded row lock 32")
	}

	// 6. LIMIT 0 preserves non-evaluating validation (invalid arity and ORDER BY ordinal).
	if _, err := cA.QueryContext(ctx, `SELECT pg_advisory_lock() LIMIT 0`); err == nil {
		t.Fatal("expected arity error for SELECT pg_advisory_lock() LIMIT 0")
	}
	if _, err := cA.QueryContext(ctx, `SELECT i FROM generate_series(1,2) AS g(i) ORDER BY 2 LIMIT 0`); err == nil {
		t.Fatal("expected out-of-range ORDER BY error for LIMIT 0 query")
	}

	// 7. Large LIMIT + positive OFFSET must not overflow offset + limit.
	var lastRow int64
	if err := cA.QueryRowContext(ctx, `SELECT i FROM generate_series(1,2) AS g(i) OFFSET 1 LIMIT 9223372036854775807`).Scan(&lastRow); err != nil {
		t.Fatalf("OFFSET 1 LIMIT MaxInt64 failed: %v", err)
	}
	if lastRow != 2 {
		t.Fatalf("OFFSET 1 LIMIT MaxInt64 got %d, want 2", lastRow)
	}
}

func TestPGAdvisoryLock_RejectsBlockingWaitWhileHoldingRowLocks(t *testing.T) {
	opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, t.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	owner, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("open native owner: %v", err)
	}
	defer func() { _ = owner.Close() }()
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := collections.NewCollectionManager(backend)
	defer func() { _ = mgr.Close() }()
	db := OpenDB(mgr)
	defer func() { _ = db.Close() }()
	db.SetMaxOpenConns(8)
	db.SetMaxIdleConns(8)

	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `CREATE TABLE adv_rowlock_tbl (id INT PRIMARY KEY, v INT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO adv_rowlock_tbl (id, v) VALUES (1, 10)`); err != nil {
		t.Fatal(err)
	}

	cA, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer cA.Close()
	cB, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer cB.Close()

	txA, err := cA.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = txA.Rollback() }()
	txB, err := cB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = txB.Rollback() }()

	// txA acquires a row lock; txB acquires advisory lock 7.
	var v int64
	if err := txA.QueryRowContext(ctx, `SELECT v FROM adv_rowlock_tbl WHERE id = 1 FOR UPDATE`).Scan(&v); err != nil {
		t.Fatalf("txA SELECT FOR UPDATE: %v", err)
	}
	var dummy string
	if err := txB.QueryRowContext(ctx, `SELECT pg_advisory_xact_lock(7)`).Scan(&dummy); err != nil {
		t.Fatalf("txB pg_advisory_xact_lock(7): %v", err)
	}

	// txA attempts a blocking wait on advisory lock 7 while holding a row lock;
	// must fail immediately with 0A000 instead of deadlocking across managers.
	var se *SQLStateError
	err = txA.QueryRowContext(ctx, `SELECT pg_advisory_xact_lock(7)`).Scan(&dummy)
	if !errors.As(err, &se) || se.SQLState() != "0A000" {
		t.Fatalf("expected SQLSTATE 0A000 for blocking advisory wait while holding row lock, got %v", err)
	}
}

func TestPGAdvisoryLock_ReturningUpdateEvaluatesOnce(t *testing.T) {
	_, db, cleanup := advLockOpenDB(t)
	defer cleanup()

	ctx := context.Background()
	c, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	if _, err := c.ExecContext(ctx, `CREATE TABLE adv_ret_upd (id INT PRIMARY KEY, v INT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := c.ExecContext(ctx, `INSERT INTO adv_ret_upd (id, v) VALUES (1, 10), (2, 20)`); err != nil {
		t.Fatal(err)
	}

	// 1. Point-update RETURNING pg_advisory_unlock(42) unlocks once and returns true.
	if !advLockQueryBool(t, ctx, c, `SELECT pg_try_advisory_lock(42)`) {
		t.Fatal("failed to acquire lock 42")
	}
	if got := advLockQueryBool(t, ctx, c, `UPDATE adv_ret_upd SET v = 11 WHERE id = 1 RETURNING pg_advisory_unlock(42)`); !got {
		t.Fatal("point-update RETURNING pg_advisory_unlock(42) returned false; likely evaluated twice during preflight")
	}
	if advLockQueryBool(t, ctx, c, `SELECT pg_advisory_unlock(42)`) {
		t.Fatal("expected lock 42 to have no remaining holds")
	}

	// 2. Point-update RETURNING pg_try_advisory_lock(43) acquires exactly ONE hold.
	if got := advLockQueryBool(t, ctx, c, `UPDATE adv_ret_upd SET v = 12 WHERE id = 1 RETURNING pg_try_advisory_lock(43)`); !got {
		t.Fatal("point-update RETURNING pg_try_advisory_lock(43) returned false")
	}
	if !advLockQueryBool(t, ctx, c, `SELECT pg_advisory_unlock(43)`) {
		t.Fatal("first unlock of 43 returned false")
	}
	if advLockQueryBool(t, ctx, c, `SELECT pg_advisory_unlock(43)`) {
		t.Fatal("second unlock of 43 returned true; RETURNING likely evaluated twice during preflight")
	}

	// 3. Scanned-update RETURNING pg_advisory_unlock(44) unlocks once and returns true.
	if !advLockQueryBool(t, ctx, c, `SELECT pg_try_advisory_lock(44)`) {
		t.Fatal("failed to acquire lock 44")
	}
	if got := advLockQueryBool(t, ctx, c, `UPDATE adv_ret_upd SET v = 13 WHERE v = 12 RETURNING pg_advisory_unlock(44)`); !got {
		t.Fatal("scanned-update RETURNING pg_advisory_unlock(44) returned false; likely evaluated twice during preflight")
	}

	// 4. Failed UPDATE (PK conflict) must NOT unlock 45 during preflight.
	if !advLockQueryBool(t, ctx, c, `SELECT pg_try_advisory_lock(45)`) {
		t.Fatal("failed to acquire lock 45")
	}
	defer advLockQueryBool(t, ctx, c, `SELECT pg_advisory_unlock(45)`)
	if _, err := c.ExecContext(ctx, `UPDATE adv_ret_upd SET id = 2 WHERE id = 1 RETURNING pg_advisory_unlock(45)`); err == nil {
		t.Fatal("expected PK conflict error on UPDATE id = 2")
	}
	// If preflight unlocked 45, the defer would fail? Let's explicitly check with a second conn.
	c2, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()
	if advLockQueryBool(t, ctx, c2, `SELECT pg_try_advisory_lock(45)`) {
		_ = advLockQueryBool(t, ctx, c2, `SELECT pg_advisory_unlock(45)`)
		t.Fatal("failed UPDATE unlocked advisory lock 45 during preflight")
	}

	// 5. Failing branch guarded by pg_try_advisory_lock must error BEFORE committing UPDATE.
	var beforeV int64
	if err := c.QueryRowContext(ctx, `SELECT v FROM adv_ret_upd WHERE id = 1`).Scan(&beforeV); err != nil {
		t.Fatal(err)
	}
	if _, err := c.ExecContext(ctx, `UPDATE adv_ret_upd SET v = 999 WHERE id = 1 RETURNING CASE WHEN pg_try_advisory_lock(46) THEN div(v, v-v) ELSE 0 END`); err == nil {
		t.Fatal("expected division-by-zero error when pg_try_advisory_lock(46) succeeds")
	}
	_ = advLockQueryBool(t, ctx, c, `SELECT pg_advisory_unlock(46)`)
	var afterV int64
	if err := c.QueryRowContext(ctx, `SELECT v FROM adv_ret_upd WHERE id = 1`).Scan(&afterV); err != nil {
		t.Fatal(err)
	}
	if afterV != beforeV {
		t.Fatalf("UPDATE committed v=%d despite failing RETURNING branch (want %d)", afterV, beforeV)
	}
}

func TestPGAdvisoryLock_DeadlockVictimRejectsBeginMVCCAndSQLBegin(t *testing.T) {
	connector, db, cleanup := advLockOpenDB(t)
	defer cleanup()

	ctx := context.Background()
	cA, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer cA.Close()
	cB, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer cB.Close()

	txA, txB := advLockTriggerDeadlockVictim(t, ctx, cA, cB, 3501, 3502)
	defer func() { _ = txA.Rollback() }()
	defer func() { _ = txB.Rollback() }()

	var se *SQLStateError
	// Driver-managed tx handle must reject SQL BEGIN with ErrTransactionsUnsupported.
	if _, err := txB.ExecContext(ctx, `BEGIN`); !errors.Is(err, ErrTransactionsUnsupported) {
		t.Fatalf("expected ErrTransactionsUnsupported for SQL BEGIN on victim driver txB, got %v", err)
	}

	// Non-driver-managed connection with txAbortedByDeadlock must reject both
	// SQL BEGIN and beginMVCC with 25P02.
	rawConn, err := connector.Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rawConn.Close()
	sc := rawConn.(*sqlConn)
	sc.txAbortedByDeadlock = true
	if _, err := sc.execSQLTxnControl(ctx, sqlTxnControlBegin, nil); !errors.As(err, &se) || se.SQLState() != "25P02" {
		t.Fatalf("expected SQLSTATE 25P02 for SQL BEGIN on deadlock-aborted conn, got %v", err)
	}
	if _, err := sc.beginMVCC(ctx, driver.TxOptions{}); !errors.As(err, &se) || se.SQLState() != "25P02" {
		t.Fatalf("expected SQLSTATE 25P02 for beginMVCC on deadlock-aborted conn, got %v", err)
	}
	sc.txAbortedByDeadlock = false
}

func TestPGAdvisoryLock_LimitZeroAggregateAndWindow(t *testing.T) {
	_, db, cleanup := advLockOpenDB(t)
	defer cleanup()

	ctx := context.Background()
	c, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	for _, q := range []string{
		`SELECT sum(i) FROM generate_series(1,2) AS g(i) LIMIT 0`,
		`SELECT count(*) FROM generate_series(1,2) AS g(i) LIMIT 0`,
		`SELECT row_number() OVER (ORDER BY i) FROM generate_series(1,2) AS g(i) LIMIT 0`,
	} {
		rows, err := c.QueryContext(ctx, q)
		if err != nil {
			t.Fatalf("%s failed: %v", q, err)
		}
		if rows.Next() {
			rows.Close()
			t.Fatalf("%s unexpectedly returned a row", q)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			t.Fatalf("%s rows.Err: %v", q, err)
		}
		rows.Close()
	}

	if _, err := c.QueryContext(ctx, `SELECT pg_try_advisory_lock() LIMIT 0`); err == nil {
		t.Fatal("expected syntax error for invalid zero-arg pg_try_advisory_lock() LIMIT 0")
	}
}

func TestPGAdvisoryLock_LimitZeroDerivedTable(t *testing.T) {
	_, db, cleanup := advLockOpenDB(t)
	defer cleanup()

	ctx := context.Background()
	c1, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c1.Close()
	c2, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()

	for _, q := range []string{
		`SELECT pg_try_advisory_lock(77) FROM (SELECT pg_try_advisory_lock(78) AS a) x LIMIT 0`,
		`SELECT * FROM (SELECT pg_try_advisory_lock(10) AS ok) AS t LIMIT 0`,
		`WITH cte AS (SELECT pg_try_advisory_lock(79) AS ok) SELECT * FROM cte LIMIT 0`,
	} {
		rows, err := c1.QueryContext(ctx, q)
		if err != nil {
			t.Fatalf("%s failed: %v", q, err)
		}
		if rows.Next() {
			rows.Close()
			t.Fatalf("%s unexpectedly returned a row", q)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			t.Fatalf("%s rows.Err: %v", q, err)
		}
		rows.Close()
	}

	for _, key := range []int64{10, 77, 78, 79} {
		if advLockQueryBool(t, ctx, c1, fmt.Sprintf(`SELECT pg_advisory_unlock(%d)`, key)) {
			t.Fatalf("LIMIT 0 derived query unexpectedly acquired advisory lock %d", key)
		}
	}

	// Verify contended blocking lock inside derived table does not stall LIMIT 0.
	advLockQueryVoid(t, ctx, c2, `SELECT pg_advisory_lock(80)`)
	defer advLockQueryVoid(t, ctx, c2, `SELECT pg_advisory_unlock_all()`)
	qCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	rows, err := c1.QueryContext(qCtx, `SELECT * FROM (SELECT pg_advisory_lock(80) AS ok) AS t LIMIT 0`)
	if err != nil {
		t.Fatalf("contended derived LIMIT 0 failed: %v", err)
	}
	if rows.Next() {
		rows.Close()
		t.Fatal("contended derived LIMIT 0 unexpectedly returned a row")
	}
	rows.Close()
}

func TestPGAdvisoryLock_OrderByLimitDefersLockProjection(t *testing.T) {
	_, db, cleanup := advLockOpenDB(t)
	defer cleanup()

	ctx := context.Background()
	c1, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c1.Close()
	c2, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()

	// Ascending ORDER BY i LIMIT 1: must acquire ONLY key 1, not 2 or 3.
	if !advLockQueryBool(t, ctx, c1, `SELECT pg_try_advisory_lock(i) FROM generate_series(1,3) AS g(i) ORDER BY i LIMIT 1`) {
		t.Fatal("expected lock 1 to succeed")
	}
	if advLockQueryBool(t, ctx, c1, `SELECT pg_advisory_unlock(3)`) {
		t.Fatal("ORDER BY i LIMIT 1 acquired excluded advisory lock 3")
	}
	if advLockQueryBool(t, ctx, c1, `SELECT pg_advisory_unlock(2)`) {
		t.Fatal("ORDER BY i LIMIT 1 acquired excluded advisory lock 2")
	}
	if !advLockQueryBool(t, ctx, c2, `SELECT pg_try_advisory_lock(3)`) {
		t.Fatal("c2 could not acquire excluded advisory lock 3")
	}
	_ = advLockQueryBool(t, ctx, c2, `SELECT pg_advisory_unlock(3)`)
	if !advLockQueryBool(t, ctx, c1, `SELECT pg_advisory_unlock(1)`) {
		t.Fatal("expected lock 1 to be held by c1")
	}

	// Positional ORDER BY 1 DESC LIMIT 1 referencing non-lock column i: must acquire ONLY key 3.
	rows, err := c1.QueryContext(ctx, `SELECT i, pg_try_advisory_lock(i) FROM generate_series(1,3) AS g(i) ORDER BY 1 DESC LIMIT 1`)
	if err != nil {
		t.Fatalf("ORDER BY 1 DESC LIMIT 1 failed: %v", err)
	}
	var gotI int64
	var gotOK bool
	if !rows.Next() {
		rows.Close()
		t.Fatal("expected 1 row from ORDER BY 1 DESC LIMIT 1")
	}
	if err := rows.Scan(&gotI, &gotOK); err != nil {
		rows.Close()
		t.Fatal(err)
	}
	rows.Close()
	if gotI != 3 || !gotOK {
		t.Fatalf("got (%d, %v), want (3, true)", gotI, gotOK)
	}
	if advLockQueryBool(t, ctx, c1, `SELECT pg_advisory_unlock(1)`) {
		t.Fatal("ORDER BY 1 DESC LIMIT 1 acquired excluded advisory lock 1")
	}
	if !advLockQueryBool(t, ctx, c1, `SELECT pg_advisory_unlock(3)`) {
		t.Fatal("expected lock 3 to be held by c1")
	}
}

func TestPGAdvisoryLock_MaxLimitOffsetNoOverflow(t *testing.T) {
	_, db, cleanup := advLockOpenDB(t)
	defer cleanup()

	ctx := context.Background()
	rows, err := db.QueryContext(ctx, `SELECT i FROM generate_series(1,3) AS g(i) LIMIT 9223372036854775807 OFFSET 1`)
	if err != nil {
		t.Fatalf("max LIMIT + OFFSET query failed: %v", err)
	}
	defer rows.Close()

	var got []int64
	for rows.Next() {
		var v int64
		if err := rows.Scan(&v); err != nil {
			t.Fatal(err)
		}
		got = append(got, v)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0] != 2 || got[1] != 3 {
		t.Fatalf("got %v, want [2 3]", got)
	}
}

func TestPGAdvisoryLock_OrderByLimitReusesVolatileProjection(t *testing.T) {
	_, db, cleanup := advLockOpenDB(t)
	defer cleanup()

	ctx := context.Background()
	c1, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c1.Close()

	// Sequences are created lazily on first nextval().
	var got int64
	if err := c1.QueryRowContext(ctx, `SELECT nextval('adv_order_seq') FROM generate_series(1,3) AS g(i) ORDER BY 1 LIMIT 1`).Scan(&got); err != nil {
		t.Fatalf("ORDER BY 1 LIMIT 1 nextval: %v", err)
	}
	if got != 1 {
		t.Fatalf("got %d, want 1", got)
	}
	var cur int64
	if err := c1.QueryRowContext(ctx, `SELECT currval('adv_order_seq')`).Scan(&cur); err != nil {
		t.Fatalf("currval(adv_order_seq): %v", err)
	}
	if cur != 3 {
		t.Fatalf("currval = %d, want 3 (projection must not be evaluated twice)", cur)
	}

	if err := c1.QueryRowContext(ctx, `SELECT nextval('adv_order_seq_dup') FROM generate_series(1,3) AS g(i) ORDER BY 1, 1 DESC LIMIT 1`).Scan(&got); err != nil {
		t.Fatalf("ORDER BY 1, 1 DESC LIMIT 1 nextval: %v", err)
	}
	if got != 1 {
		t.Fatalf("dup got %d, want 1", got)
	}
	if err := c1.QueryRowContext(ctx, `SELECT currval('adv_order_seq_dup')`).Scan(&cur); err != nil {
		t.Fatalf("currval(adv_order_seq_dup): %v", err)
	}
	if cur != 3 {
		t.Fatalf("dup currval = %d, want 3 (duplicate ORDER BY projection key must not re-evaluate)", cur)
	}
}

func TestPGAdvisoryLock_LimitZeroValidatesSubqueries(t *testing.T) {
	_, db, cleanup := advLockOpenDB(t)
	defer cleanup()

	ctx := context.Background()
	c1, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c1.Close()

	for _, q := range []string{
		`SELECT (SELECT 1 FROM missing_review_table) LIMIT 0`,
		`SELECT 1 WHERE EXISTS (SELECT 1 FROM missing_review_table) LIMIT 0`,
		`SELECT 1 ORDER BY (SELECT 1 FROM missing_review_table) LIMIT 0`,
	} {
		rows, err := c1.QueryContext(ctx, q)
		if err == nil {
			rows.Close()
			t.Fatalf("%s: expected error for missing table, got nil", q)
		}
	}

	// Valid subquery containing advisory lock must still not execute under LIMIT 0.
	rows, err := c1.QueryContext(ctx, `SELECT (SELECT pg_advisory_lock(91)) LIMIT 0`)
	if err != nil {
		t.Fatalf("LIMIT 0 advisory-lock subquery failed: %v", err)
	}
	if rows.Next() {
		rows.Close()
		t.Fatal("LIMIT 0 advisory-lock subquery unexpectedly returned a row")
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		t.Fatalf("LIMIT 0 advisory-lock subquery rows.Err: %v", err)
	}
	rows.Close()
	if advLockQueryBool(t, ctx, c1, `SELECT pg_advisory_unlock(91)`) {
		t.Fatal("LIMIT 0 advisory-lock subquery unexpectedly acquired lock 91")
	}
}

func TestPGAdvisoryLock_WindowLimitDefersLockProjection(t *testing.T) {
	_, db, cleanup := advLockOpenDB(t)
	defer cleanup()

	ctx := context.Background()
	c1, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c1.Close()
	c2, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()

	// Window + LIMIT 1 without ORDER BY: must acquire lock 91 exactly ONCE.
	var ok bool
	var rn int64
	if err := c1.QueryRowContext(ctx, `SELECT pg_try_advisory_lock(91), row_number() OVER () FROM generate_series(1,3) AS g(i) LIMIT 1`).Scan(&ok, &rn); err != nil {
		t.Fatalf("window LIMIT 1 query failed: %v", err)
	}
	if !ok || rn != 1 {
		t.Fatalf("got (%v, %d), want (true, 1)", ok, rn)
	}
	if !advLockQueryBool(t, ctx, c1, `SELECT pg_advisory_unlock(91)`) {
		t.Fatal("expected lock 91 to be held once")
	}
	if advLockQueryBool(t, ctx, c1, `SELECT pg_advisory_unlock(91)`) {
		t.Fatal("window LIMIT 1 acquired advisory lock 91 more than once")
	}

	// Window + OFFSET 1 LIMIT 1: row 2 must keep rn=2 and lock ONLY key 2.
	if err := c1.QueryRowContext(ctx, `SELECT pg_try_advisory_lock(i), row_number() OVER () FROM generate_series(1,3) AS g(i) OFFSET 1 LIMIT 1`).Scan(&ok, &rn); err != nil {
		t.Fatalf("window OFFSET 1 LIMIT 1 query failed: %v", err)
	}
	if !ok || rn != 2 {
		t.Fatalf("OFFSET 1 LIMIT 1 got (%v, %d), want (true, 2)", ok, rn)
	}
	if advLockQueryBool(t, ctx, c1, `SELECT pg_advisory_unlock(1)`) {
		t.Fatal("window OFFSET 1 LIMIT 1 acquired excluded lock 1")
	}
	if advLockQueryBool(t, ctx, c1, `SELECT pg_advisory_unlock(3)`) {
		t.Fatal("window OFFSET 1 LIMIT 1 acquired excluded lock 3")
	}
	if !advLockQueryBool(t, ctx, c1, `SELECT pg_advisory_unlock(2)`) {
		t.Fatal("expected lock 2 to be held by c1")
	}

	// Window + ORDER BY window alias DESC LIMIT 1: must acquire ONLY key 3.
	if err := c1.QueryRowContext(ctx, `SELECT pg_try_advisory_lock(i), row_number() OVER (ORDER BY i) AS rn FROM generate_series(1,3) AS g(i) ORDER BY rn DESC LIMIT 1`).Scan(&ok, &rn); err != nil {
		t.Fatalf("window ORDER BY rn DESC LIMIT 1 failed: %v", err)
	}
	if !ok || rn != 3 {
		t.Fatalf("ORDER BY rn DESC LIMIT 1 got (%v, %d), want (true, 3)", ok, rn)
	}
	if advLockQueryBool(t, ctx, c1, `SELECT pg_advisory_unlock(1)`) || advLockQueryBool(t, ctx, c1, `SELECT pg_advisory_unlock(2)`) {
		t.Fatal("window ORDER BY rn DESC LIMIT 1 acquired excluded lock 1 or 2")
	}
	if !advLockQueryBool(t, ctx, c2, `SELECT pg_try_advisory_lock(1)`) {
		t.Fatal("c2 could not acquire excluded lock 1")
	}
	_ = advLockQueryBool(t, ctx, c2, `SELECT pg_advisory_unlock(1)`)
	if !advLockQueryBool(t, ctx, c1, `SELECT pg_advisory_unlock(3)`) {
		t.Fatal("expected lock 3 to be held by c1")
	}

	// Window + DISTINCT must NOT defer independent projection before dedup.
	rows, err := c1.QueryContext(ctx, `SELECT DISTINCT pg_try_advisory_lock(i), count(*) OVER () FROM generate_series(1,3) AS g(i) LIMIT 1`)
	if err != nil {
		t.Fatalf("window DISTINCT LIMIT 1 failed: %v", err)
	}
	rows.Close()
	if !advLockQueryBool(t, ctx, c1, `SELECT pg_advisory_unlock(1)`) ||
		!advLockQueryBool(t, ctx, c1, `SELECT pg_advisory_unlock(2)`) ||
		!advLockQueryBool(t, ctx, c1, `SELECT pg_advisory_unlock(3)`) {
		t.Fatal("window DISTINCT LIMIT 1 should have evaluated all rows before DISTINCT")
	}
}

func TestPGAdvisoryLock_ZeroRowWhereDefersScalarSubquery(t *testing.T) {
	_, db, cleanup := advLockOpenDB(t)
	defer cleanup()

	ctx := context.Background()
	c1, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c1.Close()

	// WHERE eliminates all outer rows: scalar projection subquery must NOT execute.
	for _, q := range []string{
		`SELECT (SELECT pg_try_advisory_lock(91)) FROM generate_series(1,1) AS g(i) WHERE i = 2`,
		`SELECT (SELECT pg_try_advisory_lock(91)), i FROM generate_series(1,1) AS g(i) WHERE i = 2 GROUP BY i`,
		`SELECT (SELECT pg_try_advisory_lock(91)) FROM generate_series(1,0) AS g(i)`,
	} {
		rows, err := c1.QueryContext(ctx, q)
		if err != nil {
			t.Fatalf("%s failed: %v", q, err)
		}
		if rows.Next() {
			rows.Close()
			t.Fatalf("%s unexpectedly returned a row", q)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			t.Fatalf("%s rows.Err: %v", q, err)
		}
		rows.Close()
		if advLockQueryBool(t, ctx, c1, `SELECT pg_advisory_unlock(91)`) {
			t.Fatalf("%s unexpectedly acquired advisory lock 91", q)
		}
	}

	// WHERE eliminates all outer rows, but scalar subquery has 2 columns: must error.
	if rows, err := c1.QueryContext(ctx, `SELECT (SELECT 1, 2) FROM generate_series(1,1) AS g(i) WHERE i = 2`); err == nil {
		rows.Close()
		t.Fatal("expected syntax error for 2-column scalar subquery with empty WHERE")
	}

	// WHERE eliminates all outer rows with ungrouped aggregate: MUST return 1 row and execute subquery.
	var ok bool
	var cnt int64
	if err := c1.QueryRowContext(ctx, `SELECT (SELECT pg_try_advisory_lock(91)), count(*) FROM generate_series(1,1) AS g(i) WHERE i = 2`).Scan(&ok, &cnt); err != nil {
		t.Fatalf("ungrouped agg with empty WHERE failed: %v", err)
	}
	if !ok || cnt != 0 {
		t.Fatalf("ungrouped agg got (%v, %d), want (true, 0)", ok, cnt)
	}
	if !advLockQueryBool(t, ctx, c1, `SELECT pg_advisory_unlock(91)`) {
		t.Fatal("expected ungrouped agg scalar subquery to acquire lock 91")
	}

	// Existing IN (SELECT ...) semantics on empty WHERE must continue working.
	rows, err := c1.QueryContext(ctx, `SELECT i IN (SELECT 1) FROM generate_series(1,1) AS g(i) WHERE i = 2`)
	if err != nil {
		t.Fatalf("IN subquery with empty WHERE failed: %v", err)
	}
	if rows.Next() {
		rows.Close()
		t.Fatal("IN subquery with empty WHERE unexpectedly returned a row")
	}
	rows.Close()
}

func TestPGAdvisoryLock_LimitZeroScalarSubqueryColumnCount(t *testing.T) {
	_, db, cleanup := advLockOpenDB(t)
	defer cleanup()

	ctx := context.Background()
	c1, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c1.Close()

	// Scalar subqueries returning != 1 column must fail even under LIMIT 0.
	for _, q := range []string{
		`SELECT (SELECT 1, 2) LIMIT 0`,
		`SELECT 1 + (SELECT 1, 2) LIMIT 0`,
		`SELECT 1 ORDER BY (SELECT 1, 2) LIMIT 0`,
	} {
		rows, err := c1.QueryContext(ctx, q)
		if err == nil {
			rows.Close()
			t.Fatalf("%s: expected syntax error for multi-column scalar subquery, got nil", q)
		}
		if !errors.Is(err, ErrSyntax) {
			t.Fatalf("%s: got err %v, want ErrSyntax", q, err)
		}
	}

	// EXISTS allows multi-column subqueries under LIMIT 0.
	for _, q := range []string{
		`SELECT EXISTS (SELECT 1, 2) LIMIT 0`,
		`SELECT 1 WHERE EXISTS (SELECT 1, 2) LIMIT 0`,
	} {
		rows, err := c1.QueryContext(ctx, q)
		if err != nil {
			t.Fatalf("%s failed: %v", q, err)
		}
		if rows.Next() {
			rows.Close()
			t.Fatalf("%s unexpectedly returned a row", q)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			t.Fatalf("%s rows.Err: %v", q, err)
		}
		rows.Close()
	}
}

func TestPGAdvisoryLock_LimitZeroTableFuncDoesNotExecuteArgs(t *testing.T) {
	_, db, cleanup := advLockOpenDB(t)
	defer cleanup()

	ctx := context.Background()
	c1, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c1.Close()
	c2, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()

	// Hold lock 42 on c2 so executing pg_advisory_lock(42) on c1 would block.
	advLockQueryVoid(t, ctx, c2, `SELECT pg_advisory_lock(42)`)
	defer advLockQueryVoid(t, ctx, c2, `SELECT pg_advisory_unlock_all()`)

	qCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	for _, q := range []string{
		`SELECT * FROM unnest(ARRAY[pg_advisory_lock(42)]) LIMIT 0`,
		`SELECT * FROM generate_series(1, 2) AS g(i) JOIN unnest(ARRAY[pg_advisory_lock(42)]) AS u(x) ON true LIMIT 0`,
		`SELECT * FROM unnest(ARRAY[pg_try_advisory_lock(43)]) LIMIT 0`,
		`SELECT * FROM generate_series(1, 2) AS g(i) JOIN generate_series(1, 2) AS h(j) ON true LIMIT 0`,
		`SELECT * FROM unnest(ARRAY[1 IN (SELECT 1)]) LIMIT 0`,
	} {
		rows, err := c1.QueryContext(qCtx, q)
		if err != nil {
			t.Fatalf("%s failed: %v", q, err)
		}
		if rows.Next() {
			rows.Close()
			t.Fatalf("%s unexpectedly returned a row", q)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			t.Fatalf("%s rows.Err: %v", q, err)
		}
		rows.Close()
	}

	if advLockQueryBool(t, ctx, c1, `SELECT pg_advisory_unlock(43)`) {
		t.Fatal("LIMIT 0 unnest unexpectedly acquired advisory lock 43")
	}

	// Still validates table-function arity, column aliases, and nested subqueries.
	for _, q := range []string{
		`SELECT * FROM unnest(ARRAY[pg_advisory_lock()]) LIMIT 0`,
		`SELECT * FROM unnest(ARRAY[1]) AS u(a, b) LIMIT 0`,
		`SELECT * FROM unnest(ARRAY[(SELECT 1, 2)]) LIMIT 0`,
		`SELECT * FROM unnest(ARRAY[(SELECT 1), pg_advisory_lock()]) LIMIT 0`,
		`SELECT * FROM unnest(ARRAY[pg_advisory_lock() IN (SELECT 1)]) LIMIT 0`,
		`SELECT * FROM generate_series(1) LIMIT 0`,
		`SELECT * FROM generate_series(1, 2) AS g(a, b) LIMIT 0`,
	} {
		rows, err := c1.QueryContext(ctx, q)
		if err == nil {
			rows.Close()
			t.Fatalf("%s: expected validation error under LIMIT 0, got nil", q)
		}
	}
}

func TestPGAdvisoryLock_ZeroRowGroupByDeferredSubquery(t *testing.T) {
	_, db, cleanup := advLockOpenDB(t)
	defer cleanup()

	ctx := context.Background()
	c1, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("db.Conn: %v", err)
	}
	defer c1.Close()

	for _, q := range []string{
		`SELECT count(*) FROM generate_series(1,1) AS g(i) WHERE i = 2 GROUP BY (SELECT 99)`,
		`SELECT i FROM generate_series(1,1) AS g(i) WHERE i = 2 GROUP BY i HAVING (SELECT true)`,
		`SELECT sum((SELECT 1)) FROM generate_series(1,0) AS g(i) GROUP BY i`,
		`SELECT sum((SELECT 1)) OVER () FROM generate_series(1,0) AS g(i)`,
		`SELECT sum(i) OVER (ORDER BY i ROWS (SELECT 1) PRECEDING) FROM generate_series(1,0) AS g(i)`,
		`SELECT sum((SELECT 1)) OVER (ORDER BY i ROWS (SELECT 1) PRECEDING) FROM generate_series(1,0) AS g(i)`,
	} {
		rows, err := c1.QueryContext(ctx, q)
		if err != nil {
			t.Fatalf("%s failed: %v", q, err)
		}
		if rows.Next() {
			rows.Close()
			t.Fatalf("expected 0 rows for %s", q)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			t.Fatalf("%s rows.Err: %v", q, err)
		}
		rows.Close()
	}
}
