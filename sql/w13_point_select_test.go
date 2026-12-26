package sql

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"database/sql/driver"
	"math"
	"sync"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/query"
)

func w13_1_openDB(tb testing.TB) (*stdsql.DB, *collections.CollectionManager, func()) {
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

func TestW13_1_InferSelectOutputSQLTypes_CacheInvalidationAndRace(t *testing.T) {
	ctx := context.Background()
	sqlDB, mgr, cleanup := w13_1_openDB(t)
	defer cleanup()

	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE w13_1_types (id BIGINT PRIMARY KEY, balance BIGINT, note TEXT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	col, err := mgr.OpenCollectionShared("w13_1_types")
	if err != nil {
		t.Fatalf("OpenCollectionShared: %v", err)
	}

	parsed, err := Parse(`SELECT id, balance, note FROM w13_1_types WHERE id = $1`)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	sel := parsed.(*SelectStmt)
	outCols := []string{"id", "balance", "note"}

	got := inferSelectOutputSQLTypes(col, sel, outCols)
	if len(got) != 3 || got[0] != "BIGINT" || got[1] != "BIGINT" || got[2] != "TEXT" {
		t.Fatalf("initial inferSelectOutputSQLTypes = %v, want [BIGINT BIGINT TEXT]", got)
	}

	// Cache hit must allocate 0 objects.
	allocs := testing.AllocsPerRun(200, func() {
		types := inferSelectOutputSQLTypes(col, sel, outCols)
		if len(types) != 3 || types[1] != "BIGINT" {
			t.Fatal("unexpected cached types")
		}
	})
	if allocs != 0 {
		t.Fatalf("inferSelectOutputSQLTypes cache-hit allocs = %.1f, want 0", allocs)
	}

	// Mutating caller's outCols slice must not corrupt cached key.
	mutCols := []string{"id", "balance", "note"}
	_ = inferSelectOutputSQLTypes(col, sel, mutCols)
	mutCols[0] = "MUTATED"
	got2 := inferSelectOutputSQLTypes(col, sel, []string{"id", "balance", "note"})
	if len(got2) != 3 || got2[0] != "BIGINT" || got2[2] != "TEXT" {
		t.Fatalf("after mutCols mutation got %v", got2)
	}

	// Concurrent -race stress across ParseCache-shared SelectStmt + ALTER TABLE + DROP/CREATE.
	parsedStar, err := Parse(`SELECT * FROM w13_1_types`)
	if err != nil {
		t.Fatalf("Parse star: %v", err)
	}
	selStar := parsedStar.(*SelectStmt)

	var wg sync.WaitGroup
	stop := make(chan struct{})
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					c, cerr := mgr.OpenCollectionShared("w13_1_types")
					if cerr != nil {
						continue
					}
					_ = inferSelectOutputSQLTypes(c, sel, outCols)
					_ = inferSelectOutputSQLTypes(c, selStar, []string{"id", "balance", "note", "extra"})
				}
			}
		}()
	}

	if _, err := sqlDB.ExecContext(ctx, `ALTER TABLE w13_1_types ADD COLUMN extra DOUBLE PRECISION`); err != nil {
		close(stop)
		wg.Wait()
		t.Fatalf("ALTER TABLE ADD COLUMN: %v", err)
	}
	colAfterAlter, err := mgr.OpenCollectionShared("w13_1_types")
	if err != nil {
		close(stop)
		wg.Wait()
		t.Fatalf("OpenCollectionShared after ALTER: %v", err)
	}
	starTypes := inferSelectOutputSQLTypes(colAfterAlter, selStar, []string{"id", "balance", "note", "extra"})
	if len(starTypes) != 4 || starTypes[3] != "DOUBLE PRECISION" {
		close(stop)
		wg.Wait()
		t.Fatalf("after ALTER starTypes = %v, want 4 cols ending in DOUBLE PRECISION", starTypes)
	}

	if _, err := sqlDB.ExecContext(ctx, `DROP TABLE w13_1_types`); err != nil {
		close(stop)
		wg.Wait()
		t.Fatalf("DROP TABLE: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE w13_1_types (id BIGINT PRIMARY KEY, balance TEXT, note BOOLEAN) ENGINE = row`); err != nil {
		close(stop)
		wg.Wait()
		t.Fatalf("re-CREATE TABLE: %v", err)
	}
	close(stop)
	wg.Wait()

	colRecreated, err := mgr.OpenCollectionShared("w13_1_types")
	if err != nil {
		t.Fatalf("OpenCollectionShared after recreate: %v", err)
	}
	recreatedTypes := inferSelectOutputSQLTypes(colRecreated, sel, outCols)
	if len(recreatedTypes) != 3 || recreatedTypes[0] != "BIGINT" || recreatedTypes[1] != "TEXT" || recreatedTypes[2] != "BOOLEAN" {
		t.Fatalf("after DROP+CREATE recreatedTypes = %v, want [BIGINT TEXT BOOLEAN]", recreatedTypes)
	}
}

func TestW13_1_QueryRowsSingleOwnerPoolingAndDoubleCloseSafety(t *testing.T) {
	ctx := context.Background()
	sqlDB, mgr, cleanup := w13_1_openDB(t)
	defer cleanup()

	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE w13_1_accounts (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `INSERT INTO w13_1_accounts (id, balance) VALUES (1, 100), (2, 250)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	connector := NewConnector(mgr)
	sess, err := connector.OpenDirectSession()
	if err != nil {
		t.Fatalf("OpenDirectSession: %v", err)
	}
	defer func() { _ = sess.Close() }()

	if err := sess.BeginTx(ctx, driver.TxOptions{Isolation: driver.IsolationLevel(stdsql.LevelReadCommitted)}); err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	defer func() { _ = sess.Rollback() }()

	parsed, err := Parse(`SELECT balance FROM w13_1_accounts WHERE id = $1`)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	sel := parsed.(*SelectStmt)
	params := []ParamValue{{Val: query.Int64Value(1)}}

	// 1. DirectSession.QueryDirectParams uses pooled *queryRows cleanly across iterations.
	for i := 0; i < 20; i++ {
		var got int64
		n, err := sess.QueryDirectParams(ctx, "", sel, params, nil, func(vals []query.Value) error {
			got = vals[0].I64
			return nil
		})
		if err != nil || n != 1 || got != 100 {
			t.Fatalf("iter %d QueryDirectParams = (n=%d got=%d err=%v)", i, n, got, err)
		}
		if sess.conn.sessionSettingsCache.poolQueryRows {
			t.Fatalf("poolQueryRows flag leaked true after QueryDirectParams")
		}
	}

	// 2. DirectRows double-Close() is safe and idempotent with pooled *queryRows.
	dr, err := sess.OpenDirectRows(ctx, "", sel, []driver.NamedValue{{Ordinal: 1, Value: int64(2)}})
	if err != nil {
		t.Fatalf("OpenDirectRows: %v", err)
	}
	if cols := dr.Columns(); len(cols) != 1 || cols[0] != "balance" {
		_ = dr.Close()
		t.Fatalf("DirectRows.Columns = %v, want [balance]", cols)
	}
	vals, ok, err := dr.NextValues(nil)
	if err != nil || !ok || vals[0].I64 != 250 {
		_ = dr.Close()
		t.Fatalf("DirectRows.NextValues = (%v, %v, %v), want 250", vals, ok, err)
	}
	if err := dr.Close(); err != nil {
		t.Fatalf("DirectRows.Close #1: %v", err)
	}
	if err := dr.Close(); err != nil {
		t.Fatalf("DirectRows.Close #2: %v", err)
	}

	// 3. Direct driver.Rows via newQueryRowsWithSelectPooled (external database/sql path)
	// MUST NOT be pooled and must tolerate double-Close() safely.
	col, err := mgr.OpenCollectionShared("w13_1_accounts")
	if err != nil {
		t.Fatalf("OpenCollectionShared: %v", err)
	}
	cs, res, rel, err := executeSelectInTxWithPool(ctx, col, mgr, sess.conn.activeTx, sess.conn.stagedTemplateJSON, sel, params, query.QueryOptions{}, true)
	if err != nil {
		t.Fatalf("executeSelectInTxWithPool: %v", err)
	}
	releaseCalls := 0
	qr := newQueryRowsWithSelectPooled(cs, sel, res, func() {
		releaseCalls++
		if rel != nil {
			rel()
		}
	})
	if qr.pooled {
		t.Fatalf("external newQueryRowsWithSelectPooled must have pooled=false")
	}
	if err := qr.Close(); err != nil {
		t.Fatalf("qr.Close #1: %v", err)
	}
	if err := qr.Close(); err != nil {
		t.Fatalf("qr.Close #2: %v", err)
	}
	if releaseCalls != 1 {
		t.Fatalf("releaseCalls after double Close = %d, want 1", releaseCalls)
	}
}

func TestW13_1_WithConnStatementContext_TwoSlotCacheAndInvalidation(t *testing.T) {
	ctx := context.Background()
	_, mgr, cleanup := w13_1_openDB(t)
	defer cleanup()

	connector := NewConnector(mgr)
	conn := &sqlConn{connector: connector}
	defer func() { _ = conn.Close() }()

	parentVal1 := "p1_v1"
	parentVal2 := "p2_v1"
	ctx1 := WithSessionParamLookup(context.WithValue(ctx, struct{ id int }{1}, 1), func(k string) (string, bool) {
		if k == "app.tag" {
			return parentVal1, true
		}
		return "", false
	})
	ctx2 := WithSessionParamLookup(context.WithValue(ctx, struct{ id int }{2}, 2), func(k string) (string, bool) {
		if k == "app.tag" {
			return parentVal2, true
		}
		return "", false
	})

	// Warm both slots.
	w1 := conn.withConnStatementContext(ctx1, nil)
	w2 := conn.withConnStatementContext(ctx2, nil)
	if v, ok := lookupSessionParamFromCtx(w1, "app.tag"); !ok || v != "p1_v1" {
		t.Fatalf("w1 lookup = (%q, %v), want (p1_v1, true)", v, ok)
	}
	if v, ok := lookupSessionParamFromCtx(w2, "app.tag"); !ok || v != "p2_v1" {
		t.Fatalf("w2 lookup = (%q, %v), want (p2_v1, true)", v, ok)
	}
	if fn := SessionParamLookupFromContext(w1); fn == nil {
		t.Fatalf("SessionParamLookupFromContext(w1) = nil")
	} else if v, ok := fn("app.tag"); !ok || v != "p1_v1" {
		t.Fatalf("SessionParamLookupFromContext(w1)(app.tag) = (%q, %v)", v, ok)
	}
	if fn := SessionParamLookupFromContext(w2); fn == nil {
		t.Fatalf("SessionParamLookupFromContext(w2) = nil")
	} else if v, ok := fn("app.tag"); !ok || v != "p2_v1" {
		t.Fatalf("SessionParamLookupFromContext(w2)(app.tag) = (%q, %v)", v, ok)
	}

	// Alternating between 2 parent contexts must hit the 2-slot cache with 0 allocs/op.
	allocs := testing.AllocsPerRun(200, func() {
		a := conn.withConnStatementContext(ctx1, nil)
		b := conn.withConnStatementContext(ctx2, nil)
		if a != w1 || b != w2 {
			t.Fatal("2-slot cache missed on alternating parent contexts")
		}
		if SessionParamLookupFromContext(a) == nil || SessionParamLookupFromContext(b) == nil {
			t.Fatal("nil lookup on cached ctx")
		}
	})
	if allocs != 0 {
		t.Fatalf("withConnStatementContext 2-slot alternating allocs = %.1f, want 0", allocs)
	}

	// invalidateSessionSettingsCache must clear BOTH slots.
	conn.invalidateSessionSettingsCache()
	if conn.sessionSettingsCache.lastStmtPrev[0].parent != nil || conn.sessionSettingsCache.lastStmtPrev[1].parent != nil {
		t.Fatalf("invalidateSessionSettingsCache did not clear both lastStmtPrev slots")
	}
	w1After := conn.withConnStatementContext(ctx1, nil)
	w2After := conn.withConnStatementContext(ctx2, nil)
	if w1After == w1 || w2After == w2 {
		t.Fatalf("expected fresh wrappers after invalidateSessionSettingsCache")
	}

	// clearSessionSettingsCache must also clear BOTH slots and cachedTxTableLoader.
	conn.clearSessionSettingsCache()
	if conn.sessionSettingsCache.lastStmtPrev[0].parent != nil || conn.sessionSettingsCache.lastStmtPrev[1].parent != nil ||
		conn.sessionSettingsCache.lastStmtNoPrev[0].parent != nil || conn.sessionSettingsCache.lastStmtNoPrev[1].parent != nil ||
		conn.sessionSettingsCache.cachedTxTableLoader != nil {
		t.Fatalf("clearSessionSettingsCache left stale state")
	}
}

func TestW13_1_TxTableLoaderZeroAllocs(t *testing.T) {
	ctx := context.Background()
	_, mgr, cleanup := w13_1_openDB(t)
	defer cleanup()

	connector := NewConnector(mgr)
	conn := &sqlConn{connector: connector}
	defer func() { _ = conn.Close() }()

	if loader := conn.txTableLoader(); loader != nil {
		t.Fatalf("expected nil txTableLoader outside tx")
	}
	tx, err := conn.BeginTx(ctx, driver.TxOptions{Isolation: driver.IsolationLevel(stdsql.LevelReadCommitted)})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	defer func() { _ = tx.Rollback() }()

	// Warm cached closure once.
	if loader := conn.txTableLoader(); loader == nil {
		t.Fatalf("expected non-nil txTableLoader inside tx")
	}
	allocs := testing.AllocsPerRun(200, func() {
		if conn.txTableLoader() == nil {
			t.Fatal("nil txTableLoader")
		}
	})
	if allocs != 0 {
		t.Fatalf("txTableLoader allocs = %.1f, want 0", allocs)
	}
}

func TestW13_1_DirectPKPointSelect_NarrowTableFastProjAndOutColsIsolation(t *testing.T) {
	ctx := context.Background()
	sqlDB, mgr, cleanup := w13_1_openDB(t)
	defer cleanup()

	// 2-column narrow table (< td1sSlottedMinFields => unslotted TD1D).
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE w13_1_narrow (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `INSERT INTO w13_1_narrow (id, balance) VALUES (1, 777), (2, 888)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	col, err := mgr.OpenCollectionShared("w13_1_narrow")
	if err != nil {
		t.Fatalf("OpenCollectionShared: %v", err)
	}
	parsed, err := Parse(`SELECT balance FROM w13_1_narrow WHERE id = $1`)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	sel := parsed.(*SelectStmt)

	tx, err := mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()

	params := []ParamValue{{Val: query.Int64Value(1)}}
	hitsBefore := txDirectPKPointFastPathHits.Load()

	// Pooled path: verify value, fast-path hit, and outCols caller mutation isolation.
	cs1, res1, rel1, err := executeSelectInTxWithPool(ctx, col, mgr, tx, nil, sel, params, query.QueryOptions{}, true)
	if err != nil {
		t.Fatalf("executeSelectInTxWithPool #1: %v", err)
	}
	if txDirectPKPointFastPathHits.Load() <= hitsBefore {
		t.Fatalf("expected txDirectPKPointFastPathHits to increment")
	}
	if len(res1.Rows) != 1 || res1.Rows[0].Values[0].I64 != 777 {
		if rel1 != nil {
			rel1()
		}
		t.Fatalf("unexpected res1: %+v", res1)
	}
	if len(cs1.Columns) != 1 || cs1.Columns[0] != "balance" {
		if rel1 != nil {
			rel1()
		}
		t.Fatalf("cs1.Columns = %v, want [balance]", cs1.Columns)
	}
	// Mutate returned Columns slice; cached shape.outCols must stay pristine.
	cs1.Columns[0] = "MUTATED_POOLED"
	if rel1 != nil {
		rel1()
	}

	cs2, res2, rel2, err := executeSelectInTxWithPool(ctx, col, mgr, tx, nil, sel, params, query.QueryOptions{}, true)
	if err != nil {
		t.Fatalf("executeSelectInTxWithPool #2: %v", err)
	}
	defer func() {
		if rel2 != nil {
			rel2()
		}
	}()
	if len(cs2.Columns) != 1 || cs2.Columns[0] != "balance" || res2.Rows[0].Values[0].I64 != 777 {
		t.Fatalf("after mutation cs2.Columns=%v res2=%+v", cs2.Columns, res2)
	}
}

func TestW13_1_ExecUpdateInTx_LockTrackerRollbackAndCommitParity(t *testing.T) {
	ctx := context.Background()
	sqlDB, mgr, cleanup := w13_1_openDB(t)
	defer cleanup()

	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE w13_1_upd (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL CHECK (balance >= 0)) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `INSERT INTO w13_1_upd (id, balance) VALUES (1, 100), (2, 50)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	tx, err := sqlDB.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	defer func() { _ = tx.Rollback() }()

	// 1. Speculative delta rebase UPDATE succeeds cleanly (zero lockTracker acquisition).
	if _, err := tx.ExecContext(ctx, `UPDATE w13_1_upd SET balance = balance + $1 WHERE id = $2`, int64(25), int64(1)); err != nil {
		t.Fatalf("UPDATE #1: %v", err)
	}
	// 2. CHECK-violating UPDATE fails cleanly and restores any newly acquired row lock.
	if _, err := tx.ExecContext(ctx, `UPDATE w13_1_upd SET balance = balance - $1 WHERE id = $2`, int64(200), int64(2)); err == nil {
		t.Fatalf("expected CHECK violation on id=2")
	}
	// 3. Another concurrent READ COMMITTED tx must be able to update id=2 without blocking
	// (proving id=2's statement lock was restored on CHECK failure).
	tx2, err := sqlDB.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx tx2: %v", err)
	}
	if _, err := tx2.ExecContext(ctx, `UPDATE w13_1_upd SET balance = 60 WHERE id = 2`); err != nil {
		_ = tx2.Rollback()
		t.Fatalf("tx2 UPDATE id=2 failed (lock leaked?): %v", err)
	}
	if err := tx2.Commit(); err != nil {
		t.Fatalf("tx2 Commit: %v", err)
	}

	if err := tx.Commit(); err != nil {
		t.Fatalf("tx Commit: %v", err)
	}
	var b1, b2 int64
	if err := sqlDB.QueryRowContext(ctx, `SELECT balance FROM w13_1_upd WHERE id = 1`).Scan(&b1); err != nil || b1 != 125 {
		t.Fatalf("id=1 balance = (%d, %v), want 125", b1, err)
	}
	if err := sqlDB.QueryRowContext(ctx, `SELECT balance FROM w13_1_upd WHERE id = 2`).Scan(&b2); err != nil || b2 != 60 {
		t.Fatalf("id=2 balance = (%d, %v), want 60", b2, err)
	}
	_ = mgr
}

func TestW13_1_EncodePKIDIntoParityAndZeroAllocs(t *testing.T) {
	var buf [16]byte
	for _, v := range []int64{math.MinInt64, -1, 0, 1, 42, math.MaxInt64} {
		if got, want := encodeInt64PKIDInto(&buf, v), encodeInt64PKID(v); !bytes.Equal(got, want) {
			t.Fatalf("encodeInt64PKIDInto(%d) = %x, want %x", v, got, want)
		}
	}
	for _, v := range []uint64{0, 1, 42, math.MaxInt64, math.MaxUint64} {
		if got, want := encodeUint64PKIDInto(&buf, v), encodeUint64PKID(v); !bytes.Equal(got, want) {
			t.Fatalf("encodeUint64PKIDInto(%d) = %x, want %x", v, got, want)
		}
	}
	for _, f := range []float64{-1e10, -0.0, 0.0, 1.5, 1e10} {
		if got, want := encodeFloat64PKIDInto(&buf, f), encodeFloat64PKID(f); !bytes.Equal(got, want) {
			t.Fatalf("encodeFloat64PKIDInto(%v) = %x, want %x", f, got, want)
		}
	}
	allocs := testing.AllocsPerRun(200, func() {
		var b [16]byte
		res := encodeInt64PKIDInto(&b, 123456)
		if len(res) != 16 {
			t.Fatal("unexpected len")
		}
	})
	if allocs != 0 {
		t.Fatalf("encodeInt64PKIDInto allocs = %.1f, want 0", allocs)
	}
}

type w13_1_panicOnValueCtx struct {
	context.Context
	conn        *sqlConn
	sawPoolTrue *bool
}

func (c w13_1_panicOnValueCtx) Value(key any) any {
	if _, ok := key.(sessionParamLookupCtxKey); ok {
		if c.sawPoolTrue != nil && c.conn != nil {
			*c.sawPoolTrue = c.conn.sessionSettingsCache.poolQueryRows
		}
		panic("w13_1 injected panic inside execQueryASTParams")
	}
	return c.Context.Value(key)
}

func TestW13_1_AutoParamOpenDriverRowsPanicRestoresPoolQueryRows(t *testing.T) {
	ctx := context.Background()
	sqlDB, mgr, cleanup := w13_1_openDB(t)
	defer cleanup()

	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE w13_1_panic_tbl (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `INSERT INTO w13_1_panic_tbl (id, balance) VALUES (1, 100)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	connector := NewConnector(mgr)
	sess, err := connector.OpenDirectSession()
	if err != nil {
		t.Fatalf("OpenDirectSession: %v", err)
	}
	defer func() { _ = sess.Close() }()

	if err := sess.BeginTx(ctx, driver.TxOptions{Isolation: driver.IsolationLevel(stdsql.LevelReadCommitted)}); err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	defer func() { _ = sess.Rollback() }()

	// Auto-parameterized branch (preParsed == nil, params == nil, literal SQL).
	// Panic inside execQueryASTParams (after poolQueryRows=true is set) must
	// still restore poolQueryRows=false via defer.
	var (
		recovered   any
		sawPoolTrue bool
	)
	func() {
		defer func() {
			recovered = recover()
		}()
		pCtx := w13_1_panicOnValueCtx{
			Context:     ctx,
			conn:        sess.conn,
			sawPoolTrue: &sawPoolTrue,
		}
		_, _ = sess.QueryDirectParams(pCtx, `SELECT balance FROM w13_1_panic_tbl WHERE id = 1`, nil, nil, nil, nil)
	}()
	if recovered == nil {
		t.Fatalf("expected injected panic inside auto-parameterized openDriverRowsCore")
	}
	if !sawPoolTrue {
		t.Fatalf("expected panic to occur while poolQueryRows == true inside execQueryASTParams")
	}
	if sess.conn.sessionSettingsCache.poolQueryRows {
		t.Fatalf("poolQueryRows leaked true after recovered panic on auto-parameterized branch")
	}
}

func TestW13_1_DatabaseSQLColumnsPreservedAfterCloseAndPoolReuse(t *testing.T) {
	ctx := context.Background()
	sqlDB, mgr, cleanup := w13_1_openDB(t)
	defer cleanup()

	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE w13_1_cols_a (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE a: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE w13_1_cols_b (id BIGINT PRIMARY KEY, other_col BIGINT NOT NULL) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE b: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `INSERT INTO w13_1_cols_a (id, balance) VALUES (1, 111)`); err != nil {
		t.Fatalf("INSERT a: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `INSERT INTO w13_1_cols_b (id, other_col) VALUES (1, 222)`); err != nil {
		t.Fatalf("INSERT b: %v", err)
	}

	tx, err := sqlDB.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	defer func() { _ = tx.Rollback() }()

	rows1, err := tx.QueryContext(ctx, `SELECT balance FROM w13_1_cols_a WHERE id = $1`, int64(1))
	if err != nil {
		t.Fatalf("QueryContext #1: %v", err)
	}
	retainedCols, err := rows1.Columns()
	if err != nil || len(retainedCols) != 1 || retainedCols[0] != "balance" {
		_ = rows1.Close()
		t.Fatalf("rows1.Columns() = (%v, %v), want [balance]", retainedCols, err)
	}
	if !rows1.Next() {
		_ = rows1.Close()
		t.Fatalf("rows1.Next() = false")
	}
	var v1 int64
	if err := rows1.Scan(&v1); err != nil || v1 != 111 {
		_ = rows1.Close()
		t.Fatalf("rows1.Scan = (%d, %v), want 111", v1, err)
	}
	if err := rows1.Close(); err != nil {
		t.Fatalf("rows1.Close: %v", err)
	}

	// Execute additional queries on a different column (including DirectSession
	// which uses pooled outColsBuf) so txPointSelectResultPool recycles entries.
	connector := NewConnector(mgr)
	sess, err := connector.OpenDirectSession()
	if err != nil {
		t.Fatalf("OpenDirectSession: %v", err)
	}
	defer func() { _ = sess.Close() }()
	if err := sess.BeginTx(ctx, driver.TxOptions{Isolation: driver.IsolationLevel(stdsql.LevelReadCommitted)}); err != nil {
		t.Fatalf("sess.BeginTx: %v", err)
	}
	defer func() { _ = sess.Rollback() }()
	parsedB, err := Parse(`SELECT other_col FROM w13_1_cols_b WHERE id = $1`)
	if err != nil {
		t.Fatalf("Parse b: %v", err)
	}
	for i := 0; i < 8; i++ {
		dr, err := sess.OpenDirectRows(ctx, "", parsedB, []driver.NamedValue{{Ordinal: 1, Value: int64(1)}})
		if err != nil {
			t.Fatalf("OpenDirectRows #%d: %v", i, err)
		}
		drCols := dr.Columns()
		if len(drCols) != 1 || drCols[0] != "other_col" {
			_ = dr.Close()
			t.Fatalf("DirectRows.Columns() = %v, want [other_col]", drCols)
		}
		if err := dr.Close(); err != nil {
			t.Fatalf("DirectRows.Close #%d: %v", i, err)
		}
		if len(drCols) != 1 || drCols[0] != "other_col" {
			t.Fatalf("DirectRows.Columns() corrupted after Close: %q", drCols)
		}
	}

	// database/sql caller's retained column slice MUST still be intact after Close() + pool reuse.
	if len(retainedCols) != 1 || retainedCols[0] != "balance" {
		t.Fatalf("retained database/sql Columns() corrupted after Close()/reuse: got %q, want [balance]", retainedCols)
	}

	// DirectSession QueryDirectParams onCols saved across return and a second
	// query on a different table/column must remain valid and uncorrupted.
	parsedA, err := Parse(`SELECT balance FROM w13_1_cols_a WHERE id = $1`)
	if err != nil {
		t.Fatalf("Parse a: %v", err)
	}
	var savedOnCols []string
	if _, err := sess.QueryDirectParams(ctx, "", parsedA, []ParamValue{{Val: query.Int64Value(1)}}, func(cols []string) error {
		savedOnCols = cols
		return nil
	}, nil); err != nil {
		t.Fatalf("QueryDirectParams a: %v", err)
	}
	var savedOnColsB []string
	if _, err := sess.QueryDirectParams(ctx, "", parsedB, []ParamValue{{Val: query.Int64Value(1)}}, func(cols []string) error {
		savedOnColsB = cols
		return nil
	}, nil); err != nil {
		t.Fatalf("QueryDirectParams b: %v", err)
	}
	if len(savedOnCols) != 1 || savedOnCols[0] != "balance" {
		t.Fatalf("saved onCols from QueryDirectParams corrupted after return + 2nd query: %q, want [balance]", savedOnCols)
	}
	if len(savedOnColsB) != 1 || savedOnColsB[0] != "other_col" {
		t.Fatalf("saved onColsB = %q, want [other_col]", savedOnColsB)
	}

	// Direct non-read-only-outCols path (poolValues=true, readOnlyOutCols=false):
	// cs.Columns must remain independently owned and intact after rel() + pool reuse
	// and mutating it must not corrupt cached shape.outCols.
	colA, err := mgr.OpenCollectionShared("w13_1_cols_a")
	if err != nil {
		t.Fatalf("OpenCollectionShared a: %v", err)
	}
	selA := parsedA.(*SelectStmt)
	csUnpooledCols, _, relUnpooledCols, err := executeSelectInTxWithPoolEx(ctx, colA, mgr, sess.conn.activeTx, sess.conn.stagedTemplateJSON, selA, []ParamValue{{Val: query.Int64Value(1)}}, query.QueryOptions{}, true, false)
	if err != nil {
		t.Fatalf("executeSelectInTxWithPoolEx(readOnlyOutCols=false): %v", err)
	}
	savedUnpooledCols := csUnpooledCols.Columns
	if relUnpooledCols != nil {
		relUnpooledCols()
	}
	colB, err := mgr.OpenCollectionShared("w13_1_cols_b")
	if err != nil {
		t.Fatalf("OpenCollectionShared b: %v", err)
	}
	selB := parsedB.(*SelectStmt)
	_, _, relReuse, err := executeSelectInTxWithPoolEx(ctx, colB, mgr, sess.conn.activeTx, sess.conn.stagedTemplateJSON, selB, []ParamValue{{Val: query.Int64Value(1)}}, query.QueryOptions{}, true, true)
	if err != nil {
		t.Fatalf("executeSelectInTxWithPoolEx(reuse): %v", err)
	}
	if relReuse != nil {
		relReuse()
	}
	if len(savedUnpooledCols) != 1 || savedUnpooledCols[0] != "balance" {
		t.Fatalf("executeSelectInTxWithPoolEx(readOnlyOutCols=false) Columns corrupted after rel()+reuse: %q", savedUnpooledCols)
	}
	savedUnpooledCols[0] = "MUTATED_UNPOOLED"
	if shape := selA.getPKFastShape(); shape == nil || len(shape.outCols) != 1 || shape.outCols[0] != "balance" {
		t.Fatalf("shape.outCols corrupted: %+v", shape)
	}
}

func TestW13_1_InferSelectOutputSQLTypes_SmallSchemaUnicodeToLowerParity(t *testing.T) {
	ctx := context.Background()
	sqlDB, mgr, cleanup := w13_1_openDB(t)
	defer cleanup()

	// "s" (ASCII) and "ſ" (U+017F, Latin small letter long s) compare equal under
	// strings.EqualFold but distinct under strings.ToLower. Small RowSchema linear
	// scan must match strings.ToLower semantics identically to the map path.
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE w13_1_unicode_cols (id BIGINT PRIMARY KEY, "s" BIGINT, "ſ" TEXT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	col, err := mgr.OpenCollectionShared("w13_1_unicode_cols")
	if err != nil {
		t.Fatalf("OpenCollectionShared: %v", err)
	}

	parsed, err := Parse(`SELECT "s", "ſ" FROM w13_1_unicode_cols WHERE id = $1`)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	sel := parsed.(*SelectStmt)
	got := inferSelectOutputSQLTypes(col, sel, []string{"s", "ſ"})
	if len(got) != 2 || got[0] != "BIGINT" || got[1] != "TEXT" {
		t.Fatalf("inferSelectOutputSQLTypes([s, ſ]) = %v, want [BIGINT TEXT]", got)
	}

	gotCol := inferCollectionOutputSQLTypes(col, []string{"s", "ſ", "S"})
	if len(gotCol) != 3 || gotCol[0] != "BIGINT" || gotCol[1] != "TEXT" || gotCol[2] != "BIGINT" {
		t.Fatalf("inferCollectionOutputSQLTypes([s, ſ, S]) = %v, want [BIGINT TEXT BIGINT]", gotCol)
	}
}

func BenchmarkW13_1_DirectSessionTxPointSelectNarrow2Col(b *testing.B) {
	ctx := context.Background()
	sqlDB, mgr, cleanup := w13_1_openDB(b)
	defer cleanup()

	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE w13_1_bench_acc (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL) ENGINE = row`); err != nil {
		b.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `INSERT INTO w13_1_bench_acc (id, balance) VALUES (1, 1000)`); err != nil {
		b.Fatalf("INSERT: %v", err)
	}

	connector := NewConnector(mgr)
	sess, err := connector.OpenDirectSession()
	if err != nil {
		b.Fatalf("OpenDirectSession: %v", err)
	}
	defer func() { _ = sess.Close() }()

	if err := sess.BeginTx(ctx, driver.TxOptions{Isolation: driver.IsolationLevel(stdsql.LevelReadCommitted)}); err != nil {
		b.Fatalf("BeginTx: %v", err)
	}
	defer func() { _ = sess.Rollback() }()

	parsed, err := Parse(`SELECT balance FROM w13_1_bench_acc WHERE id = $1`)
	if err != nil {
		b.Fatalf("Parse: %v", err)
	}
	params := []ParamValue{{Val: query.Int64Value(1)}}
	var sink int64
	onRow := func(vals []query.Value) error {
		sink += vals[0].I64
		return nil
	}

	// Warm caches/templates once.
	if _, err := sess.QueryDirectParams(ctx, "", parsed, params, nil, onRow); err != nil {
		b.Fatalf("warmup: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := sess.QueryDirectParams(ctx, "", parsed, params, nil, onRow); err != nil {
			b.Fatal(err)
		}
	}
	_ = sink
}

func BenchmarkW13_1_InferSelectOutputSQLTypes(b *testing.B) {
	ctx := context.Background()
	sqlDB, mgr, cleanup := w13_1_openDB(b)
	defer cleanup()

	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE w13_1_bench_types (id BIGINT PRIMARY KEY, balance BIGINT, note TEXT) ENGINE = row`); err != nil {
		b.Fatalf("CREATE TABLE: %v", err)
	}
	col, err := mgr.OpenCollectionShared("w13_1_bench_types")
	if err != nil {
		b.Fatalf("OpenCollectionShared: %v", err)
	}
	parsed, err := Parse(`SELECT id, balance, note FROM w13_1_bench_types WHERE id = $1`)
	if err != nil {
		b.Fatalf("Parse: %v", err)
	}
	sel := parsed.(*SelectStmt)
	outCols := []string{"id", "balance", "note"}
	_ = inferSelectOutputSQLTypes(col, sel, outCols)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		got := inferSelectOutputSQLTypes(col, sel, outCols)
		if len(got) != 3 {
			b.Fatal("unexpected len")
		}
	}
}

func BenchmarkW13_1_WithConnStatementContext_TwoAlternatingParents(b *testing.B) {
	ctx := context.Background()
	_, mgr, cleanup := w13_1_openDB(b)
	defer cleanup()

	connector := NewConnector(mgr)
	conn := &sqlConn{connector: connector}
	defer func() { _ = conn.Close() }()

	ctx1 := WithSessionParamLookup(context.WithValue(ctx, struct{ id int }{1}, 1), func(k string) (string, bool) { return "", false })
	ctx2 := WithSessionParamLookup(context.WithValue(ctx, struct{ id int }{2}, 2), func(k string) (string, bool) { return "", false })
	_ = conn.withConnStatementContext(ctx1, nil)
	_ = conn.withConnStatementContext(ctx2, nil)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c := ctx1
		if i&1 != 0 {
			c = ctx2
		}
		if conn.withConnStatementContext(c, nil) == nil {
			b.Fatal("nil ctx")
		}
	}
}

func BenchmarkW13_1_TxTableLoader(b *testing.B) {
	ctx := context.Background()
	_, mgr, cleanup := w13_1_openDB(b)
	defer cleanup()

	connector := NewConnector(mgr)
	conn := &sqlConn{connector: connector}
	defer func() { _ = conn.Close() }()
	tx, err := conn.BeginTx(ctx, driver.TxOptions{Isolation: driver.IsolationLevel(stdsql.LevelReadCommitted)})
	if err != nil {
		b.Fatalf("BeginTx: %v", err)
	}
	defer func() { _ = tx.Rollback() }()
	_ = conn.txTableLoader()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if conn.txTableLoader() == nil {
			b.Fatal("nil loader")
		}
	}
}

func BenchmarkW13_1_ExecUpdateInTx_PointDelta(b *testing.B) {
	ctx := context.Background()
	sqlDB, mgr, cleanup := w13_1_openDB(b)
	defer cleanup()

	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE w13_1_bench_upd (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL) ENGINE = row`); err != nil {
		b.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `INSERT INTO w13_1_bench_upd (id, balance) VALUES (1, 1000)`); err != nil {
		b.Fatalf("INSERT: %v", err)
	}

	connector := NewConnector(mgr)
	sess, err := connector.OpenDirectSession()
	if err != nil {
		b.Fatalf("OpenDirectSession: %v", err)
	}
	defer func() { _ = sess.Close() }()

	if err := sess.BeginTx(ctx, driver.TxOptions{Isolation: driver.IsolationLevel(stdsql.LevelReadCommitted)}); err != nil {
		b.Fatalf("BeginTx: %v", err)
	}
	defer func() { _ = sess.Rollback() }()

	parsed, err := Parse(`UPDATE w13_1_bench_upd SET balance = balance + $1 WHERE id = $2`)
	if err != nil {
		b.Fatalf("Parse: %v", err)
	}
	params := []ParamValue{{Val: query.Int64Value(1)}, {Val: query.Int64Value(1)}}
	if _, err := sess.ExecDirectParams(ctx, "", parsed, params); err != nil {
		b.Fatalf("warmup: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := sess.ExecDirectParams(ctx, "", parsed, params); err != nil {
			b.Fatal(err)
		}
	}
}
