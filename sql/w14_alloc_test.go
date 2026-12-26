package sql

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/query"
)

func w14_2_openDB(tb testing.TB) (*stdsql.DB, *collections.CollectionManager, func()) {
	tb.Helper()
	opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, tb.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	owner, err := treedb.Open(opts)
	if err != nil {
		tb.Fatalf("treedb.Open: %v", err)
	}
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		_ = owner.Close()
		tb.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := collections.NewCollectionManager(backend)
	sqlDB := OpenDB(mgr)
	cleanup := func() {
		_ = sqlDB.Close()
		_ = mgr.Close()
		_ = owner.Close()
	}
	return sqlDB, mgr, cleanup
}

func TestW14_2_LookupMaxMemoryBytesZeroAllocAndMutation(t *testing.T) {
	ctx := context.Background()
	_, mgr, cleanup := w14_2_openDB(t)
	defer cleanup()

	connector := NewConnector(mgr)
	sess, err := connector.OpenDirectSession()
	if err != nil {
		t.Fatalf("OpenDirectSession: %v", err)
	}
	defer func() { _ = sess.Close() }()
	conn := sess.conn

	wantDefault := strconv.FormatInt(query.DefaultMaxMemoryBytes, 10)
	if got, ok := conn.lookupSessionSetting(nil, "max_memory_bytes"); !ok || got != wantDefault {
		t.Fatalf("default max_memory_bytes = (%q, %v), want (%q, true)", got, ok, wantDefault)
	}
	if got, ok := conn.lookupSessionSetting(nil, "treedb.max_memory_bytes"); !ok || got != wantDefault {
		t.Fatalf("default treedb.max_memory_bytes = (%q, %v), want (%q, true)", got, ok, wantDefault)
	}

	allocsDefault := testing.AllocsPerRun(200, func() {
		v1, ok1 := conn.lookupSessionSetting(nil, "max_memory_bytes")
		v2, ok2 := conn.lookupSessionSetting(nil, "treedb.max_memory_bytes")
		if !ok1 || !ok2 || v1 != wantDefault || v2 != wantDefault {
			t.Fatal("unexpected default max_memory_bytes lookup")
		}
	})
	if allocsDefault != 0 {
		t.Fatalf("lookupSessionSetting(default max_memory_bytes) allocs = %.1f, want 0", allocsDefault)
	}

	// Custom session SET max_memory_bytes must reflect immediately and hit cached string with 0 allocs.
	if _, err := sess.ExecDirect(ctx, `SET max_memory_bytes = '64MB'`, nil, nil); err != nil {
		t.Fatalf("SET max_memory_bytes 64MB: %v", err)
	}
	want64 := strconv.FormatInt(64<<20, 10)
	if got, ok := conn.lookupSessionSetting(nil, "max_memory_bytes"); !ok || got != want64 {
		t.Fatalf("after SET 64MB = (%q, %v), want (%q, true)", got, ok, want64)
	}
	allocsCustom := testing.AllocsPerRun(200, func() {
		v, ok := conn.lookupSessionSetting(nil, "max_memory_bytes")
		if !ok || v != want64 {
			t.Fatal("unexpected 64MB lookup")
		}
	})
	if allocsCustom != 0 {
		t.Fatalf("lookupSessionSetting(custom max_memory_bytes) allocs = %.1f, want 0", allocsCustom)
	}

	// Changing to a second custom value must self-invalidate without stale cache hits.
	if _, err := sess.ExecDirect(ctx, `SET max_memory_bytes = '32MB'`, nil, nil); err != nil {
		t.Fatalf("SET max_memory_bytes 32MB: %v", err)
	}
	want32 := strconv.FormatInt(32<<20, 10)
	if got, ok := conn.lookupSessionSetting(nil, "max_memory_bytes"); !ok || got != want32 {
		t.Fatalf("after SET 32MB = (%q, %v), want (%q, true)", got, ok, want32)
	}

	// RESET max_memory_bytes restores default with 0 allocs.
	if _, err := sess.ExecDirect(ctx, `RESET max_memory_bytes`, nil, nil); err != nil {
		t.Fatalf("RESET max_memory_bytes: %v", err)
	}
	if got, ok := conn.lookupSessionSetting(nil, "max_memory_bytes"); !ok || got != wantDefault {
		t.Fatalf("after RESET = (%q, %v), want (%q, true)", got, ok, wantDefault)
	}

	// Transaction-local set_config('max_memory_bytes', ..., true) inside tx + ROLLBACK reverts cleanly.
	if err := sess.BeginTx(ctx, driver.TxOptions{}); err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	if _, err := sess.QueryDirect(ctx, `SELECT set_config('max_memory_bytes', '16MB', true)`, nil, nil, nil, nil); err != nil {
		t.Fatalf("set_config local max_memory_bytes: %v", err)
	}
	if got, ok := conn.lookupSessionSetting(nil, "max_memory_bytes"); !ok || got != "16MB" {
		t.Fatalf("inside tx set_config local 16MB = (%q, %v), want (16MB, true)", got, ok)
	}
	if err := sess.Rollback(); err != nil {
		t.Fatalf("Rollback: %v", err)
	}
	if got, ok := conn.lookupSessionSetting(nil, "max_memory_bytes"); !ok || got != wantDefault {
		t.Fatalf("after Rollback = (%q, %v), want (%q, true)", got, ok, wantDefault)
	}
}

func TestW14_2_StmtCatalogContextZeroAllocAndFourSlotCache(t *testing.T) {
	ctx := context.Background()
	_, mgr, cleanup := w14_2_openDB(t)
	defer cleanup()

	connector := NewConnector(mgr)
	conn := &sqlConn{connector: connector}
	defer func() { _ = conn.Close() }()

	// Build 4 distinct parent contexts with SessionParamLookup attached.
	ctxs := make([]context.Context, 4)
	for i := range ctxs {
		tag := fmt.Sprintf("tag_%d", i)
		ctxs[i] = WithSessionParamLookup(context.WithValue(ctx, struct{ id int }{i}, i), func(k string) (string, bool) {
			if k == "app.tag" {
				return tag, true
			}
			return "", false
		})
	}

	// Warm all 4 slots.
	wrapped := make([]context.Context, 4)
	for i := range ctxs {
		wrapped[i] = conn.withConnStatementContext(ctxs[i], nil)
	}

	// Concurrent readers calling Value(sessionParamLookupCtxKey{}) must be race-free.
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			idx := gid % len(wrapped)
			want := fmt.Sprintf("tag_%d", idx)
			for iter := 0; iter < 100; iter++ {
				fn := SessionParamLookupFromContext(wrapped[idx])
				if fn == nil {
					t.Errorf("nil lookup on wrapped[%d]", idx)
					return
				}
				if got, ok := fn("app.tag"); !ok || got != want {
					t.Errorf("wrapped[%d](app.tag) = (%q, %v), want (%q, true)", idx, got, ok, want)
					return
				}
			}
		}(g)
	}
	wg.Wait()

	// Steady-state 4-slot rotation + SessionParamLookupFromContext + re-wrap short-circuit = 0 allocs.
	allocs := testing.AllocsPerRun(200, func() {
		for i := range ctxs {
			w := conn.withConnStatementContext(ctxs[i], nil)
			if w != wrapped[i] {
				t.Fatal("4-slot cache missed")
			}
			if conn.withConnStatementContext(w, nil) != w {
				t.Fatal("re-wrap short-circuit missed")
			}
			if SessionParamLookupFromContext(w) == nil {
				t.Fatal("nil lookup")
			}
		}
	})
	if allocs != 0 {
		t.Fatalf("withConnStatementContext 4-slot + SessionParamLookupFromContext allocs = %.1f, want 0", allocs)
	}

	// Fresh wrapper with prevLookup != nil: selectHasSessionDomainCastCtx on a SELECT
	// without CAST must NOT materialize lazyFn on stmtCatalogContext.
	freshParent := WithSessionParamLookup(context.WithValue(ctx, struct{ id int }{99}, 99), func(string) (string, bool) {
		return "", false
	})
	freshWrapped := conn.withConnStatementContext(freshParent, nil)
	sc, ok := freshWrapped.(*stmtCatalogContext)
	if !ok {
		t.Fatalf("expected *stmtCatalogContext, got %T", freshWrapped)
	}
	selParsed, err := Parse(`SELECT id, val FROM items WHERE id = $1`)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if selectHasSessionDomainCastCtx(freshWrapped, selParsed.(*SelectStmt)) {
		t.Fatal("expected false for SELECT without CAST")
	}
	if sc.lazyReady.Load() {
		t.Fatal("selectHasSessionDomainCastCtx should not force stmtCatalogContext.lazyReady when SELECT has no CAST")
	}
}

func TestW14_2_TableLockGuardAndTxDDLBarrierZeroAlloc(t *testing.T) {
	ctx := context.Background()
	_, mgr, cleanup := w14_2_openDB(t)
	defer cleanup()

	// Keep one reader alive so the map entry stays warm during steady-state alloc checks.
	hold, err := acquireTableReadLockGuard(ctx, mgr, "w14_lock_tbl")
	if err != nil {
		t.Fatalf("acquireTableReadLockGuard(hold): %v", err)
	}
	defer hold.Release()

	allocsRead := testing.AllocsPerRun(200, func() {
		g, err := acquireTableReadLockGuard(ctx, mgr, "w14_lock_tbl")
		if err != nil {
			t.Fatal(err)
		}
		g.Release()
		g.Release() // idempotent double release
	})
	if allocsRead != 0 {
		t.Fatalf("acquireTableReadLockGuard steady-state allocs = %.1f, want 0", allocsRead)
	}
	hold.Release()

	// Write lock guard mutual exclusion check + double release idempotency.
	wg, err := acquireTableWriteLockGuard(ctx, mgr, "w14_lock_tbl")
	if err != nil {
		t.Fatalf("acquireTableWriteLockGuard: %v", err)
	}
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := acquireTableReadLockGuard(canceledCtx, mgr, "w14_lock_tbl"); err == nil {
		t.Fatal("expected canceled context error while write lock held")
	}
	wg.Release()
	wg.Release()

	// acquireTxDDLReadLock + detach + release on a *sqlConn reuses txDDLGuard + txDDLUnlockBound.
	connector := NewConnector(mgr)
	conn := &sqlConn{connector: connector}
	defer func() { _ = conn.Close() }()

	// Keep one barrier reader warm so map entry creation does not skew per-tx allocs.
	barrierHold, err := acquireTableReadLockGuard(ctx, mgr, txDDLBarrierLockKey)
	if err != nil {
		t.Fatalf("barrierHold: %v", err)
	}
	defer barrierHold.Release()

	// Warm once to bind txDDLUnlockBound.
	if err := conn.acquireTxDDLReadLock(ctx); err != nil {
		t.Fatalf("acquireTxDDLReadLock warm: %v", err)
	}
	releaseTxDDLUnlock(conn.detachTxDDLUnlock())

	allocsDDL := testing.AllocsPerRun(200, func() {
		if err := conn.acquireTxDDLReadLock(ctx); err != nil {
			t.Fatal(err)
		}
		releaseTxDDLUnlock(conn.detachTxDDLUnlock())
	})
	if allocsDDL != 0 {
		t.Fatalf("acquireTxDDLReadLock steady-state allocs = %.1f, want 0", allocsDDL)
	}

	// Safety check: if a detached unlock is held across a second acquireTxDDLReadLock,
	// both locks remain independent and release cleanly without clobbering.
	if err := conn.acquireTxDDLReadLock(ctx); err != nil {
		t.Fatalf("acquire 1: %v", err)
	}
	u1 := conn.detachTxDDLUnlock()
	if err := conn.acquireTxDDLReadLock(ctx); err != nil {
		t.Fatalf("acquire 2: %v", err)
	}
	u2 := conn.detachTxDDLUnlock()
	releaseTxDDLUnlock(u1)
	releaseTxDDLUnlock(u2)
}

func TestW14_2_DirectSessionInlineTxZeroAllocAndParity(t *testing.T) {
	ctx := context.Background()
	_, mgr, cleanup := w14_2_openDB(t)
	defer cleanup()

	connector := NewConnector(mgr)
	sess, err := connector.OpenDirectSession()
	if err != nil {
		t.Fatalf("OpenDirectSession: %v", err)
	}
	defer func() { _ = sess.Close() }()

	// Commit/Rollback without active tx returns "transaction already closed".
	if err := sess.Commit(); err == nil || !strings.Contains(err.Error(), "transaction already closed") {
		t.Fatalf("Commit without tx = %v, want transaction already closed", err)
	}
	if err := sess.Rollback(); err == nil || !strings.Contains(err.Error(), "transaction already closed") {
		t.Fatalf("Rollback without tx = %v, want transaction already closed", err)
	}

	// Unsupported isolation level must fail cleanly and leave session usable.
	if err := sess.BeginTx(ctx, driver.TxOptions{Isolation: driver.IsolationLevel(stdsql.LevelLinearizable)}); !errors.Is(err, ErrTransactionsUnsupported) {
		t.Fatalf("unsupported isolation err = %v, want ErrTransactionsUnsupported", err)
	}
	if sess.InTx() || sess.hasTx {
		t.Fatal("session left InTx after failed BeginTx")
	}

	// BeginTx -> nested BeginTx rejected -> Commit -> double Commit / Rollback rejected.
	if err := sess.BeginTx(ctx, driver.TxOptions{Isolation: driver.IsolationLevel(stdsql.LevelReadCommitted)}); err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	if !sess.InTx() {
		t.Fatal("expected InTx=true")
	}
	if err := sess.BeginTx(ctx, driver.TxOptions{}); !errors.Is(err, ErrTransactionsUnsupported) {
		t.Fatalf("nested BeginTx err = %v, want ErrTransactionsUnsupported", err)
	}
	if err := sess.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if sess.InTx() || sess.hasTx {
		t.Fatal("expected InTx=false after Commit")
	}
	if err := sess.Commit(); err == nil || !strings.Contains(err.Error(), "transaction already closed") {
		t.Fatalf("double Commit err = %v, want transaction already closed", err)
	}
	if err := sess.Rollback(); err == nil || !strings.Contains(err.Error(), "transaction already closed") {
		t.Fatalf("Rollback after Commit err = %v, want transaction already closed", err)
	}

	// Verify inline sqlTx saves at least 1 allocation vs sqlConn.BeginTx (&sqlTx{}).
	conn := &sqlConn{connector: connector}
	defer func() { _ = conn.Close() }()
	opts := driver.TxOptions{Isolation: driver.IsolationLevel(stdsql.LevelReadCommitted)}

	// Warm both paths.
	if err := sess.BeginTx(ctx, opts); err != nil {
		t.Fatalf("warm DirectSession.BeginTx: %v", err)
	}
	if err := sess.Commit(); err != nil {
		t.Fatalf("warm DirectSession.Commit: %v", err)
	}
	if tx, err := conn.BeginTx(ctx, opts); err != nil {
		t.Fatalf("warm sqlConn.BeginTx: %v", err)
	} else if err := tx.Commit(); err != nil {
		t.Fatalf("warm sqlConn.Commit: %v", err)
	}

	directAllocs := testing.AllocsPerRun(100, func() {
		if err := sess.BeginTx(ctx, opts); err != nil {
			t.Fatal(err)
		}
		if err := sess.Commit(); err != nil {
			t.Fatal(err)
		}
	})
	driverAllocs := testing.AllocsPerRun(100, func() {
		tx, err := conn.BeginTx(ctx, opts)
		if err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	})
	if directAllocs >= driverAllocs {
		t.Fatalf("DirectSession BeginTx+Commit allocs (%.1f) not lower than sqlConn.BeginTx+Commit (%.1f)", directAllocs, driverAllocs)
	}
}

func TestW14_2_TriggerGatedUpdateColsAndTriggersFireCorrectly(t *testing.T) {
	ctx := context.Background()
	sqlDB, mgr, cleanup := w14_2_openDB(t)
	defer cleanup()

	stmts := []string{
		`CREATE TABLE w14_trg_t (id BIGINT PRIMARY KEY, val BIGINT, note TEXT) ENGINE = row`,
		`CREATE TABLE w14_trg_log (id BIGINT PRIMARY KEY, tag TEXT) ENGINE = row`,
		`CREATE TABLE w14_notrg_t (id BIGINT PRIMARY KEY, val BIGINT) ENGINE = row`,
		`INSERT INTO w14_trg_t (id, val, note) VALUES (1, 10, 'init')`,
		`INSERT INTO w14_notrg_t (id, val) VALUES (1, 100), (2, 200)`,
		`CREATE FUNCTION w14_log_before() RETURNS TRIGGER LANGUAGE SQL AS $$ INSERT INTO w14_trg_log (id, tag) VALUES (1, 'before_val') $$`,
		`CREATE FUNCTION w14_log_after() RETURNS TRIGGER LANGUAGE SQL AS $$ INSERT INTO w14_trg_log (id, tag) VALUES (2, 'after_val') $$`,
		`CREATE TRIGGER trg_before_val BEFORE UPDATE OF val ON w14_trg_t FOR EACH ROW EXECUTE FUNCTION w14_log_before()`,
		`CREATE TRIGGER trg_after_val AFTER UPDATE OF val ON w14_trg_t FOR EACH ROW EXECUTE FUNCTION w14_log_after()`,
	}
	for _, s := range stmts {
		if _, err := sqlDB.ExecContext(ctx, s); err != nil {
			t.Fatalf("setup %q: %v", s, err)
		}
	}

	// 1. Updating 'note' must NOT fire UPDATE OF val triggers.
	tx, err := sqlDB.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx 1: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE w14_trg_t SET note = 'changed' WHERE id = 1`); err != nil {
		_ = tx.Rollback()
		t.Fatalf("UPDATE note: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit 1: %v", err)
	}
	var logCount int64
	if err := sqlDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM w14_trg_log`).Scan(&logCount); err != nil {
		t.Fatalf("count log 1: %v", err)
	}
	if logCount != 0 {
		t.Fatalf("expected 0 trigger log rows after updating non-trigger col, got %d", logCount)
	}

	// 2. Updating 'val' via UPDATE ... RETURNING MUST fire both BEFORE and AFTER triggers.
	tx, err = sqlDB.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx 2: %v", err)
	}
	var gotVal int64
	if err := tx.QueryRowContext(ctx, `UPDATE w14_trg_t SET val = val + 5 WHERE id = 1 RETURNING val`).Scan(&gotVal); err != nil {
		_ = tx.Rollback()
		t.Fatalf("UPDATE val RETURNING: %v", err)
	}
	if gotVal != 15 {
		_ = tx.Rollback()
		t.Fatalf("RETURNING val = %d, want 15", gotVal)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit 2: %v", err)
	}
	if err := sqlDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM w14_trg_log`).Scan(&logCount); err != nil {
		t.Fatalf("count log 2: %v", err)
	}
	if logCount != 2 {
		t.Fatalf("expected 2 trigger log rows after UPDATE OF val, got %d", logCount)
	}

	// Verify updateAssignmentColumnsInto lowercases column names into caller-provided buffer with 0 allocs.
	var colStack [4]string
	assigns := []Assignment{{Column: "VAL"}, {Column: "note"}}
	gotCols := updateAssignmentColumnsInto(colStack[:0], assigns)
	if len(gotCols) != 2 || gotCols[0] != "val" || gotCols[1] != "note" {
		t.Fatalf("updateAssignmentColumnsInto = %v, want [val note]", gotCols)
	}

	// 3. Table without triggers: verify both speculative RC delta-rebase path (cloned singleOps)
	// and locked point-UPDATE path produce exact values across back-to-back updates.
	connector := NewConnector(mgr)
	sess, err := connector.OpenDirectSession()
	if err != nil {
		t.Fatalf("OpenDirectSession: %v", err)
	}
	defer func() { _ = sess.Close() }()

	if tableHasTriggers(mgr, "w14_notrg_t") {
		t.Fatal("expected w14_notrg_t to report no triggers")
	}
	updStmt, err := Parse(`UPDATE w14_notrg_t SET val = val + $1 WHERE id = $2`)
	if err != nil {
		t.Fatalf("Parse upd: %v", err)
	}
	if err := sess.BeginTx(ctx, driver.TxOptions{Isolation: driver.IsolationLevel(stdsql.LevelReadCommitted)}); err != nil {
		t.Fatalf("BeginTx 3: %v", err)
	}
	// First update hits speculative RC delta-rebase (retains cloned singleOps past statement exit).
	if n, err := sess.ExecDirectParams(ctx, "", updStmt, []ParamValue{
		{Val: query.Int64Value(7)},
		{Val: query.Int64Value(1)},
	}); err != nil || n != 1 {
		t.Fatalf("speculative UPDATE #1 = (%d, %v), want (1, nil)", n, err)
	}
	// Second update overwrites pooled updScratch.opsBuf with different delta/target;
	// must NOT mutate the first staged delta rebase closure!
	if n, err := sess.ExecDirectParams(ctx, "", updStmt, []ParamValue{
		{Val: query.Int64Value(13)},
		{Val: query.Int64Value(2)},
	}); err != nil || n != 1 {
		t.Fatalf("speculative UPDATE #2 = (%d, %v), want (1, nil)", n, err)
	}
	if err := sess.Commit(); err != nil {
		t.Fatalf("Commit 3: %v", err)
	}

	var v1, v2 int64
	if err := sqlDB.QueryRowContext(ctx, `SELECT val FROM w14_notrg_t WHERE id = 1`).Scan(&v1); err != nil {
		t.Fatalf("select id=1: %v", err)
	}
	if err := sqlDB.QueryRowContext(ctx, `SELECT val FROM w14_notrg_t WHERE id = 2`).Scan(&v2); err != nil {
		t.Fatalf("select id=2: %v", err)
	}
	if v1 != 107 || v2 != 213 {
		t.Fatalf("after speculative updates got (v1=%d, v2=%d), want (107, 213)", v1, v2)
	}
}

func TestW14_2_TriggerCatalogErrorPropagated(t *testing.T) {
	ctx := context.Background()
	sqlDB, mgr, cleanup := w14_2_openDB(t)
	defer cleanup()

	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE w14_trg_err_t (id BIGINT PRIMARY KEY, val BIGINT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `INSERT INTO w14_trg_err_t (id, val) VALUES (1, 10)`); err != nil {
		t.Fatalf("seed INSERT: %v", err)
	}

	trigCol, err := openOrCreateTriggersCollection(mgr)
	if err != nil {
		t.Fatalf("openOrCreateTriggersCollection: %v", err)
	}
	if _, err := trigCol.InsertBatch([][]byte{[]byte("w14_trg_err_t.corrupt")}, [][]byte{[]byte("{not-json")}); err != nil {
		t.Fatalf("insert corrupt trigger metadata: %v", err)
	}
	triggerCatalogCache.Delete(trigCol)

	queries := []struct {
		name string
		sql  string
	}{
		{"INSERT", `INSERT INTO w14_trg_err_t (id, val) VALUES (2, 20)`},
		{"INSERT_ON_CONFLICT", `INSERT INTO w14_trg_err_t (id, val) VALUES (1, 99) ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val`},
		{"UPDATE", `UPDATE w14_trg_err_t SET val = 30 WHERE id = 1`},
		{"UPDATE_RETURNING", `UPDATE w14_trg_err_t SET val = 40 WHERE id = 1 RETURNING id, val`},
	}
	for _, tc := range queries {
		tx, err := sqlDB.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("%s BeginTx: %v", tc.name, err)
		}
		if tc.name == "UPDATE_RETURNING" {
			var rows *stdsql.Rows
			rows, err = tx.QueryContext(ctx, tc.sql)
			if rows != nil {
				_ = rows.Close()
			}
		} else {
			_, err = tx.ExecContext(ctx, tc.sql)
		}
		_ = tx.Rollback()
		if err == nil || !strings.Contains(err.Error(), "corrupt trigger metadata") {
			t.Fatalf("%s: got err=%v, want error containing %q", tc.name, err, "corrupt trigger metadata")
		}
	}

	// Explicitly exercise fireInsertAfterTriggersInTx directly (INSERT returns early on BEFORE hook).
	connector := NewConnector(mgr)
	sess, err := connector.OpenDirectSession()
	if err != nil {
		t.Fatalf("OpenDirectSession: %v", err)
	}
	defer func() { _ = sess.Close() }()
	insStmt := &InsertStmt{Table: "w14_trg_err_t"}
	if err := sess.conn.fireInsertAfterTriggersInTx(ctx, insStmt, 1, 1, 0); err == nil || !strings.Contains(err.Error(), "corrupt trigger metadata") {
		t.Fatalf("fireInsertAfterTriggersInTx: got err=%v, want error containing %q", err, "corrupt trigger metadata")
	}

	// Verify table data was untouched across all failed statements.
	var count, val int64
	if err := sqlDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM w14_trg_err_t`).Scan(&count); err != nil {
		t.Fatalf("count rows: %v", err)
	}
	if err := sqlDB.QueryRowContext(ctx, `SELECT val FROM w14_trg_err_t WHERE id = 1`).Scan(&val); err != nil {
		t.Fatalf("select id=1: %v", err)
	}
	if count != 1 || val != 10 {
		t.Fatalf("table mutated despite trigger catalog error: count=%d val=%d, want count=1 val=10", count, val)
	}
}

func TestW14_2_DirectPKPointSelectParityAndScratchReuse(t *testing.T) {
	ctx := context.Background()
	sqlDB, mgr, cleanup := w14_2_openDB(t)
	defer cleanup()

	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE w14_pk_sel (id BIGINT PRIMARY KEY, balance BIGINT, label TEXT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	for i := int64(1); i <= 10; i++ {
		if _, err := sqlDB.ExecContext(ctx, `INSERT INTO w14_pk_sel (id, balance, label) VALUES ($1, $2, $3)`, i, i*100, fmt.Sprintf("row-%d", i)); err != nil {
			t.Fatalf("INSERT %d: %v", i, err)
		}
	}

	connector := NewConnector(mgr)
	sess, err := connector.OpenDirectSession()
	if err != nil {
		t.Fatalf("OpenDirectSession: %v", err)
	}
	defer func() { _ = sess.Close() }()

	primaryStmt, err := Parse(`SELECT id, balance FROM w14_pk_sel WHERE id = $1`)
	if err != nil {
		t.Fatalf("Parse primary: %v", err)
	}
	secondaryStmt, err := Parse(`SELECT _id, balance FROM w14_pk_sel WHERE id = $1`)
	if err != nil {
		t.Fatalf("Parse secondary: %v", err)
	}

	if err := sess.BeginTx(ctx, driver.TxOptions{Isolation: driver.IsolationLevel(stdsql.LevelReadCommitted)}); err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	defer func() { _ = sess.Rollback() }()

	for i := int64(1); i <= 10; i++ {
		var gotID, gotBal int64
		var gotCols []string
		n, err := sess.QueryDirectParams(ctx, "", primaryStmt, []ParamValue{{Val: query.Int64Value(i)}},
			func(cols []string) error {
				gotCols = cols
				return nil
			},
			func(vals []query.Value) error {
				gotID = vals[0].I64
				gotBal = vals[1].I64
				return nil
			},
		)
		if err != nil || n != 1 || gotID != i || gotBal != i*100 || len(gotCols) != 2 || gotCols[0] != "id" || gotCols[1] != "balance" {
			t.Fatalf("primary iter %d: n=%d err=%v cols=%v id=%d bal=%d", i, n, err, gotCols, gotID, gotBal)
		}

		var gotDocID string
		var secBal int64
		var secCols []string
		n, err = sess.QueryDirectParams(ctx, "", secondaryStmt, []ParamValue{{Val: query.Int64Value(i)}},
			func(cols []string) error {
				secCols = cols
				return nil
			},
			func(vals []query.Value) error {
				gotDocID = vals[0].AsString()
				secBal = vals[1].I64
				return nil
			},
		)
		if err != nil || n != 1 || gotDocID == "" || secBal != i*100 || len(secCols) != 2 || secCols[0] != "_id" || secCols[1] != "balance" {
			t.Fatalf("secondary iter %d: n=%d err=%v cols=%v docID=%q bal=%d", i, n, err, secCols, gotDocID, secBal)
		}
	}
}

func TestW14_2_PooledSQLPatchDocSlabZeroAliasingAndRollback(t *testing.T) {
	// 1. Direct unit test of pooled sqlPatchDocSlab chunk reuse + multi-chunk rollover.
	const numDocs = 256
	const docSize = 400 // 256 * 400 = ~100 KiB > 64 KiB chunk => forces rollover
	var firstPass [][]byte
	func() {
		slab := newPooledSQLPatchDocSlab(numDocs)
		defer slab.release()
		firstPass = make([][]byte, numDocs)
		for i := 0; i < numDocs; i++ {
			src := bytes.Repeat([]byte{byte('a' + (i % 26))}, docSize)
			firstPass[i] = slab.copy(src)
		}
		for i := 0; i < numDocs; i++ {
			want := bytes.Repeat([]byte{byte('a' + (i % 26))}, docSize)
			if !bytes.Equal(firstPass[i], want) {
				t.Fatalf("slab 1 doc %d corrupted during rollover", i)
			}
		}
	}()
	// Second slab borrows the pooled chunks and overwrites them cleanly.
	func() {
		slab := newPooledSQLPatchDocSlab(numDocs)
		defer slab.release()
		slices2 := make([][]byte, numDocs)
		for i := 0; i < numDocs; i++ {
			src := bytes.Repeat([]byte{byte('A' + (i % 26))}, docSize)
			slices2[i] = slab.copy(src)
		}
		for i := 0; i < numDocs; i++ {
			want := bytes.Repeat([]byte{byte('A' + (i % 26))}, docSize)
			if !bytes.Equal(slices2[i], want) {
				t.Fatalf("slab 2 doc %d corrupted on pooled chunk reuse", i)
			}
		}
	}()

	// 2. End-to-end batched UPDATE across consecutive transactions + CHECK failure rollback.
	ctx := context.Background()
	sqlDB, _, cleanup := w14_2_openDB(t)
	defer cleanup()

	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE w14_batch_upd (id BIGINT PRIMARY KEY, grp BIGINT, val BIGINT CHECK (val >= 0), payload TEXT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	const rowsN = 64
	for i := int64(1); i <= rowsN; i++ {
		if _, err := sqlDB.ExecContext(ctx, `INSERT INTO w14_batch_upd (id, grp, val, payload) VALUES ($1, 1, $2, $3)`, i, i*10, strings.Repeat(fmt.Sprintf("%02d", i%100), 40)); err != nil {
			t.Fatalf("INSERT %d: %v", i, err)
		}
	}

	// Run 5 consecutive batched UPDATEs inside transactions; verify zero cross-statement aliasing.
	for round := int64(1); round <= 5; round++ {
		tx, err := sqlDB.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
		if err != nil {
			t.Fatalf("BeginTx round %d: %v", round, err)
		}
		if res, err := tx.ExecContext(ctx, `UPDATE w14_batch_upd SET val = val + 1, payload = $1 WHERE grp = 1`, fmt.Sprintf("round-%d-%s", round, strings.Repeat("x", 120))); err != nil {
			_ = tx.Rollback()
			t.Fatalf("batch UPDATE round %d: %v", round, err)
		} else if n, _ := res.RowsAffected(); n != rowsN {
			_ = tx.Rollback()
			t.Fatalf("batch UPDATE round %d affected = %d, want %d", round, n, rowsN)
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("Commit round %d: %v", round, err)
		}
	}

	// Trigger a CHECK constraint violation mid-batch (val >= 0) and verify prior rows remain intact.
	tx, err := sqlDB.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx check-fail: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE w14_batch_upd SET val = val - 100 WHERE grp = 1`); err == nil {
		_ = tx.Rollback()
		t.Fatal("expected CHECK violation error")
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit after failed stmt: %v", err)
	}

	// Verify all 64 rows have exact expected values from round 5.
	wantPayload := fmt.Sprintf("round-5-%s", strings.Repeat("x", 120))
	for i := int64(1); i <= rowsN; i++ {
		var val int64
		var payload string
		if err := sqlDB.QueryRowContext(ctx, `SELECT val, payload FROM w14_batch_upd WHERE id = $1`, i).Scan(&val, &payload); err != nil {
			t.Fatalf("verify row %d: %v", i, err)
		}
		if val != i*10+5 || payload != wantPayload {
			t.Fatalf("row %d = (val=%d, payload_len=%d), want (val=%d, payload=%q)", i, val, len(payload), i*10+5, wantPayload)
		}
	}
}

func BenchmarkW14_LookupMaxMemoryBytes(b *testing.B) {
	_, mgr, cleanup := w14_2_openDB(b)
	defer cleanup()
	connector := NewConnector(mgr)
	conn := &sqlConn{connector: connector}
	defer func() { _ = conn.Close() }()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		v, ok := conn.lookupSessionSetting(nil, "max_memory_bytes")
		if !ok || v == "" {
			b.Fatal("missing max_memory_bytes")
		}
	}
}

func BenchmarkW14_WithConnStatementContextFourSlot(b *testing.B) {
	ctx := context.Background()
	_, mgr, cleanup := w14_2_openDB(b)
	defer cleanup()
	connector := NewConnector(mgr)
	conn := &sqlConn{connector: connector}
	defer func() { _ = conn.Close() }()

	var ctxs [4]context.Context
	for i := range ctxs {
		ctxs[i] = WithSessionParamLookup(context.WithValue(ctx, struct{ id int }{i}, i), func(string) (string, bool) {
			return "", false
		})
		_ = conn.withConnStatementContext(ctxs[i], nil)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		w := conn.withConnStatementContext(ctxs[i&3], nil)
		if w == nil {
			b.Fatal("nil wrapped ctx")
		}
	}
}

func BenchmarkW14_TableLockGuard(b *testing.B) {
	ctx := context.Background()
	_, mgr, cleanup := w14_2_openDB(b)
	defer cleanup()

	hold, err := acquireTableReadLockGuard(ctx, mgr, "w14_bench_lock")
	if err != nil {
		b.Fatalf("hold: %v", err)
	}
	defer hold.Release()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		g, err := acquireTableReadLockGuard(ctx, mgr, "w14_bench_lock")
		if err != nil {
			b.Fatal(err)
		}
		g.Release()
	}
}

func BenchmarkW14_DirectSessionBeginCommit(b *testing.B) {
	ctx := context.Background()
	_, mgr, cleanup := w14_2_openDB(b)
	defer cleanup()

	connector := NewConnector(mgr)
	sess, err := connector.OpenDirectSession()
	if err != nil {
		b.Fatalf("OpenDirectSession: %v", err)
	}
	defer func() { _ = sess.Close() }()
	opts := driver.TxOptions{Isolation: driver.IsolationLevel(stdsql.LevelReadCommitted)}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := sess.BeginTx(ctx, opts); err != nil {
			b.Fatal(err)
		}
		if err := sess.Commit(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkW14_DirectPKPointSelectAndUpdateInTx(b *testing.B) {
	ctx := context.Background()
	sqlDB, mgr, cleanup := w14_2_openDB(b)
	defer cleanup()

	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE w14_bench_kv (id BIGINT PRIMARY KEY, val BIGINT) ENGINE = row`); err != nil {
		b.Fatalf("CREATE TABLE: %v", err)
	}
	for i := int64(1); i <= 64; i++ {
		if _, err := sqlDB.ExecContext(ctx, `INSERT INTO w14_bench_kv (id, val) VALUES ($1, $2)`, i, i*10); err != nil {
			b.Fatalf("INSERT %d: %v", i, err)
		}
	}

	connector := NewConnector(mgr)
	sess, err := connector.OpenDirectSession()
	if err != nil {
		b.Fatalf("OpenDirectSession: %v", err)
	}
	defer func() { _ = sess.Close() }()

	selStmt, err := Parse(`SELECT val FROM w14_bench_kv WHERE id = $1 FOR UPDATE`)
	if err != nil {
		b.Fatalf("Parse sel: %v", err)
	}
	updStmt, err := Parse(`UPDATE w14_bench_kv SET val = val + 1 WHERE id = $1`)
	if err != nil {
		b.Fatalf("Parse upd: %v", err)
	}
	parentCtx := WithSessionParamLookup(ctx, func(string) (string, bool) { return "", false })
	opts := driver.TxOptions{Isolation: driver.IsolationLevel(stdsql.LevelReadCommitted)}
	params := []ParamValue{{Val: query.Int64Value(1)}}
	onCols := func([]string) error { return nil }
	onRow := func([]query.Value) error { return nil }

	// Warm caches/pools.
	if err := sess.BeginTx(parentCtx, opts); err != nil {
		b.Fatal(err)
	}
	if _, err := sess.QueryDirectParams(parentCtx, "", selStmt, params, onCols, onRow); err != nil {
		b.Fatal(err)
	}
	if _, err := sess.ExecDirectParams(parentCtx, "", updStmt, params); err != nil {
		b.Fatal(err)
	}
	if err := sess.Commit(); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		params[0].Val = query.Int64Value(int64(i%64) + 1)
		if err := sess.BeginTx(parentCtx, opts); err != nil {
			b.Fatal(err)
		}
		if _, err := sess.QueryDirectParams(parentCtx, "", selStmt, params, onCols, onRow); err != nil {
			b.Fatal(err)
		}
		if _, err := sess.ExecDirectParams(parentCtx, "", updStmt, params); err != nil {
			b.Fatal(err)
		}
		if err := sess.Commit(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkW14_BatchedUpdateInTx(b *testing.B) {
	ctx := context.Background()
	sqlDB, mgr, cleanup := w14_2_openDB(b)
	defer cleanup()

	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE w14_bench_batch (id BIGINT PRIMARY KEY, grp BIGINT, val BIGINT, payload TEXT) ENGINE = row`); err != nil {
		b.Fatalf("CREATE TABLE: %v", err)
	}
	payload := strings.Repeat("p", 160)
	for i := int64(1); i <= 64; i++ {
		if _, err := sqlDB.ExecContext(ctx, `INSERT INTO w14_bench_batch (id, grp, val, payload) VALUES ($1, 1, $2, $3)`, i, i, payload); err != nil {
			b.Fatalf("INSERT %d: %v", i, err)
		}
	}

	connector := NewConnector(mgr)
	sess, err := connector.OpenDirectSession()
	if err != nil {
		b.Fatalf("OpenDirectSession: %v", err)
	}
	defer func() { _ = sess.Close() }()

	updStmt, err := Parse(`UPDATE w14_bench_batch SET val = val + 1 WHERE grp = 1`)
	if err != nil {
		b.Fatalf("Parse batch upd: %v", err)
	}
	opts := driver.TxOptions{Isolation: driver.IsolationLevel(stdsql.LevelReadCommitted)}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := sess.BeginTx(ctx, opts); err != nil {
			b.Fatal(err)
		}
		if _, err := sess.ExecDirectParams(ctx, "", updStmt, nil); err != nil {
			b.Fatal(err)
		}
		if err := sess.Commit(); err != nil {
			b.Fatal(err)
		}
	}
}
