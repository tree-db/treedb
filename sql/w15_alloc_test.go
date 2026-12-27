package sql

import (
	"context"
	stdsql "database/sql"
	"database/sql/driver"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/query"
)

func w15_openDB(tb testing.TB) (*stdsql.DB, *collections.CollectionManager, func()) {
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

func TestW15_WithConnStatementContext_FreshCancelAndCrossConn(t *testing.T) {
	ctx := context.Background()
	_, mgr, cleanup := w15_openDB(t)
	defer cleanup()

	connector := NewConnector(mgr)
	conn1 := &sqlConn{connector: connector}
	defer func() { _ = conn1.Close() }()
	conn2 := &sqlConn{connector: connector}
	defer func() { _ = conn2.Close() }()

	if _, err := conn1.setConnSessionParam("app.conn", "c1", false); err != nil {
		t.Fatalf("conn1 setConnSessionParam: %v", err)
	}
	if _, err := conn2.setConnSessionParam("app.conn", "c2", false); err != nil {
		t.Fatalf("conn2 setConnSessionParam: %v", err)
	}

	parent1 := WithSessionParamLookup(ctx, func(k string) (string, bool) {
		if k == "app.parent" {
			return "p1", true
		}
		return "", false
	})
	parent2 := WithSessionParamLookup(ctx, func(k string) (string, bool) {
		if k == "app.parent" {
			return "p2", true
		}
		return "", false
	})

	// Two distinct conn-local sessions with distinct parent closures must never cross-talk.
	child1, cancel1 := context.WithCancel(parent1)
	defer cancel1()
	child2, cancel2 := context.WithCancel(parent2)
	defer cancel2()

	w1 := conn1.withConnStatementContext(child1, nil)
	w2 := conn2.withConnStatementContext(child2, nil)
	fn1 := SessionParamLookupFromContext(w1)
	fn2 := SessionParamLookupFromContext(w2)
	if v, ok := fn1("app.conn"); !ok || v != "c1" {
		t.Fatalf("conn1 app.conn = (%q, %v), want (c1, true)", v, ok)
	}
	if v, ok := fn1("app.parent"); !ok || v != "p1" {
		t.Fatalf("conn1 app.parent = (%q, %v), want (p1, true)", v, ok)
	}
	if v, ok := fn2("app.conn"); !ok || v != "c2" {
		t.Fatalf("conn2 app.conn = (%q, %v), want (c2, true)", v, ok)
	}
	if v, ok := fn2("app.parent"); !ok || v != "p2" {
		t.Fatalf("conn2 app.parent = (%q, %v), want (p2, true)", v, ok)
	}

	// Same conn with a DIFFERENT parent closure must also remain isolated.
	child1b, cancel1b := context.WithCancel(parent2)
	defer cancel1b()
	w1b := conn1.withConnStatementContext(child1b, nil)
	fn1b := SessionParamLookupFromContext(w1b)
	if v, ok := fn1b("app.conn"); !ok || v != "c1" {
		t.Fatalf("conn1/p2 app.conn = (%q, %v), want (c1, true)", v, ok)
	}
	if v, ok := fn1b("app.parent"); !ok || v != "p2" {
		t.Fatalf("conn1/p2 app.parent = (%q, %v), want (p2, true)", v, ok)
	}
	if v, ok := fn1("app.parent"); !ok || v != "p1" {
		t.Fatalf("conn1/p1 mutated after p2 = (%q, %v), want (p1, true)", v, ok)
	}

	// TestW14 invariant: SELECT without CAST on fresh wrapper with prevLookup != nil
	// must NOT materialize lazyReady.
	selNoCast, err := Parse(`SELECT id, val FROM w15_tbl WHERE id = $1`)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	freshChild, freshCancel := context.WithCancel(parent1)
	defer freshCancel()
	freshWrapped := conn1.withConnStatementContext(freshChild, selNoCast)
	sc, ok := freshWrapped.(*stmtCatalogContext)
	if !ok {
		t.Fatalf("expected *stmtCatalogContext, got %T", freshWrapped)
	}
	if selectHasSessionDomainCastCtx(freshWrapped, selNoCast.(*SelectStmt)) {
		t.Fatal("expected false for SELECT without CAST")
	}
	if sc.lazyReady.Load() {
		t.Fatal("selectHasSessionDomainCastCtx must leave lazyReady == false when SELECT has no CAST")
	}

	// Test concurrent reads of SessionParamLookupFromContext across distinct wrappers.
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			c := conn1
			p := parent1
			wantConn, wantParent := "c1", "p1"
			if id%2 == 1 {
				c = conn2
				p = parent2
				wantConn, wantParent = "c2", "p2"
			}
			for i := 0; i < 64; i++ {
				ch, cancel := context.WithCancel(p)
				w := c.withConnStatementContext(ch, selNoCast)
				fn := SessionParamLookupFromContext(w)
				if fn == nil {
					cancel()
					t.Errorf("nil lookup for g=%d i=%d", id, i)
					return
				}
				if vc, ok := fn("app.conn"); !ok || vc != wantConn {
					cancel()
					t.Errorf("g=%d app.conn = (%q, %v), want (%q, true)", id, vc, ok, wantConn)
					return
				}
				if vp, ok := fn("app.parent"); !ok || vp != wantParent {
					cancel()
					t.Errorf("g=%d app.parent = (%q, %v), want (%q, true)", id, vp, ok, wantParent)
					return
				}
				cancel()
			}
		}(g)
	}
	wg.Wait()

	// Cached prevLookup hit inside getLazyLookup() must not lose cancel semantics
	// and must incur 0 allocations once prev is warmed on the connection.
	warmChildren := make([]context.Context, 201)
	warmCancels := make([]context.CancelFunc, 201)
	warmWrapped := make([]context.Context, 201)
	for i := range warmChildren {
		warmChildren[i], warmCancels[i] = context.WithCancel(parent1)
		warmWrapped[i] = conn1.withConnStatementContext(warmChildren[i], nil)
	}
	idx := 0
	lazyAllocs := testing.AllocsPerRun(200, func() {
		fn := SessionParamLookupFromContext(warmWrapped[idx])
		idx++
		if fn == nil {
			t.Fatal("nil lookup")
		}
	})
	for _, cancel := range warmCancels {
		cancel()
	}
	if lazyAllocs != 0 {
		t.Fatalf("getLazyLookup on warmed prev allocs = %.1f, want 0", lazyAllocs)
	}

	cancelParent, cancelFn := context.WithCancel(parent1)
	cw := conn1.withConnStatementContext(cancelParent, nil)
	if cw.Err() != nil {
		t.Fatalf("expected nil Err before cancel, got %v", cw.Err())
	}
	cancelFn()
	if cw.Err() != context.Canceled {
		t.Fatalf("expected context.Canceled after cancel, got %v", cw.Err())
	}

	// Test executeSelectInTxCoreWithMeta with fresh cancel ctx does not force lazyReady
	// for a simple SELECT without CAST or function calls.
	sqlDB := OpenDB(mgr)
	defer func() { _ = sqlDB.Close() }()
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE w15_lazy (id BIGINT PRIMARY KEY, grp BIGINT, val TEXT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx, `INSERT INTO w15_lazy (id, grp, val) VALUES (1, 1, 'a'), (2, 1, 'b')`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}
	sess, err := connector.OpenDirectSession()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sess.Close() }()
	opts := driver.TxOptions{Isolation: driver.IsolationLevel(stdsql.LevelReadCommitted)}
	if err := sess.BeginTx(parent1, opts); err != nil {
		t.Fatal(err)
	}
	selScan, err := Parse(`SELECT id, val FROM w15_lazy WHERE grp = 1 ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	qChild, qCancel := context.WithCancel(parent1)
	defer qCancel()
	qWrapped := sess.conn.withConnStatementContext(qChild, selScan)
	qSC := qWrapped.(*stmtCatalogContext)
	var gotVals []string
	if _, err := sess.QueryDirectParams(qWrapped, "", selScan, nil, nil, func(vals []query.Value) error {
		gotVals = append(gotVals, fmt.Sprintf("%d:%s", vals[0].I64, string(vals[1].Bytes)))
		return nil
	}); err != nil {
		t.Fatalf("QueryDirectParams: %v", err)
	}
	if err := sess.Commit(); err != nil {
		t.Fatal(err)
	}
	if strings.Join(gotVals, ",") != "1:a,2:b" {
		t.Fatalf("got %v, want [1:a 2:b]", gotVals)
	}
	if qSC.lazyReady.Load() {
		t.Fatal("executeSelectInTxCoreWithMeta should not force stmtCatalogContext.lazyReady when SELECT has no CAST or function calls")
	}

	// Verify clearSessionSettingsCache leaves subsequent lookups functional and isolated.
	conn1.clearSessionSettingsCache()
	afterClearChild, afterClearCancel := context.WithCancel(parent1)
	defer afterClearCancel()
	afterClearFn := SessionParamLookupFromContext(conn1.withConnStatementContext(afterClearChild, nil))
	if v, ok := afterClearFn("app.conn"); !ok || v != "c1" {
		t.Fatalf("after clearSessionSettingsCache app.conn = (%q, %v), want (c1, true)", v, ok)
	}
	if v, ok := afterClearFn("app.parent"); !ok || v != "p1" {
		t.Fatalf("after clearSessionSettingsCache app.parent = (%q, %v), want (p1, true)", v, ok)
	}
}

func TestW15_ExecUpdateInTx_PendingZeroAliasingAndRollback(t *testing.T) {
	ctx := context.Background()
	sqlDB, mgr, cleanup := w15_openDB(t)
	defer cleanup()

	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE w15_upd (id BIGINT PRIMARY KEY, grp BIGINT, val BIGINT, note TEXT, CHECK (val >= 0)) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	for i := int64(1); i <= 32; i++ {
		grp := int64(1)
		if i > 16 {
			grp = 2
		}
		note := fmt.Sprintf("row_%02d_%s", i, strings.Repeat("x", int(i%7)*8))
		if _, err := sqlDB.ExecContext(ctx, `INSERT INTO w15_upd (id, grp, val, note) VALUES ($1, $2, $3, $4)`, i, grp, i*10, note); err != nil {
			t.Fatalf("INSERT %d: %v", i, err)
		}
	}

	connector := NewConnector(mgr)
	sess, err := connector.OpenDirectSession()
	if err != nil {
		t.Fatalf("OpenDirectSession: %v", err)
	}
	defer func() { _ = sess.Close() }()
	opts := driver.TxOptions{Isolation: driver.IsolationLevel(stdsql.LevelReadCommitted)}

	// 1. Multi-row update grp=1 committed.
	if err := sess.BeginTx(ctx, opts); err != nil {
		t.Fatal(err)
	}
	n, err := sess.ExecDirect(ctx, `UPDATE w15_upd SET val = val + 5, note = 'u1' WHERE grp = 1`, nil, nil)
	if err != nil {
		t.Fatalf("UPDATE grp=1: %v", err)
	}
	if n != 16 {
		t.Fatalf("UPDATE grp=1 affected = %d, want 16", n)
	}
	if err := sess.Commit(); err != nil {
		t.Fatal(err)
	}

	// 2. Multi-row update grp=2 rolled back explicitly; must not alias grp=1.
	if err := sess.BeginTx(ctx, opts); err != nil {
		t.Fatal(err)
	}
	if _, err := sess.ExecDirect(ctx, `UPDATE w15_upd SET val = val + 100, note = 'rolled_back' WHERE grp = 2`, nil, nil); err != nil {
		t.Fatalf("UPDATE grp=2: %v", err)
	}
	if err := sess.Rollback(); err != nil {
		t.Fatal(err)
	}

	// 3. Failing CHECK constraint mid-statement must roll back atomically.
	if err := sess.BeginTx(ctx, opts); err != nil {
		t.Fatal(err)
	}
	if _, err := sess.ExecDirect(ctx, `UPDATE w15_upd SET val = val - 1000 WHERE grp = 2`, nil, nil); err == nil {
		t.Fatal("expected CHECK constraint error")
	}
	if err := sess.Rollback(); err != nil {
		t.Fatal(err)
	}

	// 4. Subsequent update touching different row count (all 32 rows).
	if err := sess.BeginTx(ctx, opts); err != nil {
		t.Fatal(err)
	}
	n, err = sess.ExecDirect(ctx, `UPDATE w15_upd SET val = val + 1 WHERE grp IN (1, 2)`, nil, nil)
	if err != nil {
		t.Fatalf("UPDATE all: %v", err)
	}
	if n != 32 {
		t.Fatalf("UPDATE all affected = %d, want 32", n)
	}
	if err := sess.Commit(); err != nil {
		t.Fatal(err)
	}

	// Verify exact values for all 32 rows.
	rows, err := sqlDB.QueryContext(ctx, `SELECT id, grp, val, note FROM w15_upd ORDER BY id`)
	if err != nil {
		t.Fatalf("verify SELECT: %v", err)
	}
	defer func() { _ = rows.Close() }()
	count := 0
	for rows.Next() {
		var id, grp, val int64
		var note string
		if err := rows.Scan(&id, &grp, &val, &note); err != nil {
			t.Fatalf("Scan: %v", err)
		}
		count++
		if id <= 16 {
			wantVal := id*10 + 5 + 1
			if grp != 1 || val != wantVal || note != "u1" {
				t.Fatalf("row %d = (grp=%d val=%d note=%q), want (1 %d \"u1\")", id, grp, val, note, wantVal)
			}
		} else {
			wantVal := id*10 + 1
			wantNote := fmt.Sprintf("row_%02d_%s", id, strings.Repeat("x", int(id%7)*8))
			if grp != 2 || val != wantVal || note != wantNote {
				t.Fatalf("row %d = (grp=%d val=%d note=%q), want (2 %d %q)", id, grp, val, note, wantVal, wantNote)
			}
		}
	}
	if count != 32 {
		t.Fatalf("row count = %d, want 32", count)
	}

	// 5. Concurrent multi-row updates on disjoint groups must be race-free.
	var wg sync.WaitGroup
	for g := int64(1); g <= 2; g++ {
		wg.Add(1)
		go func(grp int64) {
			defer wg.Done()
			s, err := connector.OpenDirectSession()
			if err != nil {
				t.Errorf("OpenDirectSession grp=%d: %v", grp, err)
				return
			}
			defer func() { _ = s.Close() }()
			updSQL := fmt.Sprintf(`UPDATE w15_upd SET val = val + 2 WHERE grp = %d`, grp)
			for i := 0; i < 10; i++ {
				if err := s.BeginTx(ctx, opts); err != nil {
					t.Errorf("BeginTx grp=%d: %v", grp, err)
					return
				}
				if _, err := s.ExecDirect(ctx, updSQL, nil, nil); err != nil {
					_ = s.Rollback()
					t.Errorf("ExecDirect grp=%d: %v", grp, err)
					return
				}
				if err := s.Commit(); err != nil {
					t.Errorf("Commit grp=%d: %v", grp, err)
					return
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestW15_SelectInTx_StagedRowReuseAndParity(t *testing.T) {
	ctx := context.Background()
	sqlDB, mgr, cleanup := w15_openDB(t)
	defer cleanup()

	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE w15_sel (id BIGINT PRIMARY KEY, grp BIGINT, cat TEXT, score BIGINT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	for i := int64(1); i <= 24; i++ {
		grp := (i - 1) % 3
		cat := fmt.Sprintf("c%d", i%4)
		score := (25 - i) * 3
		if _, err := sqlDB.ExecContext(ctx, `INSERT INTO w15_sel (id, grp, cat, score) VALUES ($1, $2, $3, $4)`, i, grp, cat, score); err != nil {
			t.Fatalf("INSERT %d: %v", i, err)
		}
	}

	connector := NewConnector(mgr)
	sess, err := connector.OpenDirectSession()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sess.Close() }()
	opts := driver.TxOptions{Isolation: driver.IsolationLevel(stdsql.LevelReadCommitted)}

	// Run repeated queries exercising DISTINCT, ORDER BY, LIMIT/OFFSET, PK IN, and FOR UPDATE.
	if err := sess.BeginTx(ctx, opts); err != nil {
		t.Fatal(err)
	}

	// 1. DISTINCT + ORDER BY + LIMIT
	var cats []string
	if _, err := sess.QueryDirect(ctx, `SELECT DISTINCT cat FROM w15_sel ORDER BY cat ASC LIMIT 3 OFFSET 1`, nil, nil, nil, func(vals []query.Value) error {
		cats = append(cats, string(vals[0].Bytes))
		return nil
	}); err != nil {
		t.Fatalf("DISTINCT query: %v", err)
	}
	if strings.Join(cats, ",") != "c1,c2,c3" {
		t.Fatalf("DISTINCT cats = %v, want [c1 c2 c3]", cats)
	}

	// 2. PK IN fast path with ORDER BY + FOR UPDATE
	var pkIDs []int64
	if _, err := sess.QueryDirect(ctx, `SELECT id, score FROM w15_sel WHERE id IN (10, 2, 18, 6) ORDER BY score ASC FOR UPDATE`, nil, nil, nil, func(vals []query.Value) error {
		pkIDs = append(pkIDs, vals[0].I64)
		return nil
	}); err != nil {
		t.Fatalf("PK IN FOR UPDATE: %v", err)
	}
	// scores: id=18 -> 21, id=10 -> 45, id=6 -> 57, id=2 -> 69
	wantPKIDs := []int64{18, 10, 6, 2}
	if fmt.Sprint(pkIDs) != fmt.Sprint(wantPKIDs) {
		t.Fatalf("PK IN ids = %v, want %v", pkIDs, wantPKIDs)
	}

	// 3. Scan with LIMIT + FOR UPDATE under READ COMMITTED.
	var limIDs []int64
	if _, err := sess.QueryDirect(ctx, `SELECT id FROM w15_sel WHERE grp = 0 LIMIT 4 FOR UPDATE`, nil, nil, nil, func(vals []query.Value) error {
		limIDs = append(limIDs, vals[0].I64)
		return nil
	}); err != nil {
		t.Fatalf("scan LIMIT FOR UPDATE: %v", err)
	}
	if len(limIDs) != 4 {
		t.Fatalf("scan LIMIT FOR UPDATE len = %d, want 4 (%v)", len(limIDs), limIDs)
	}

	// 4. Verify DISTINCT + CAST still produces correct results.
	var castIDs []string
	if _, err := sess.QueryDirect(ctx, `SELECT CAST(id AS TEXT) FROM w15_sel WHERE id IN (3, 1, 2) ORDER BY id ASC`, nil, nil, nil, func(vals []query.Value) error {
		castIDs = append(castIDs, string(vals[0].Bytes))
		return nil
	}); err != nil {
		t.Fatalf("CAST query: %v", err)
	}
	if strings.Join(castIDs, ",") != "1,2,3" {
		t.Fatalf("CAST ids = %v, want [1 2 3]", castIDs)
	}

	if err := sess.Commit(); err != nil {
		t.Fatal(err)
	}

	// 5. Verify RC refresh + refill path: tx1 locks row 1, tx2 runs
	// SELECT id FROM w15_sel WHERE grp = 0 LIMIT 3 FOR UPDATE, synchronizes
	// deterministically after its initial scan stages candidates, and then tx1
	// commits an update moving row 1 out of grp=0.
	tx1, err := sqlDB.BeginTx(ctx, &stdsql.TxOptions{Isolation: stdsql.LevelReadCommitted})
	if err != nil {
		t.Fatal(err)
	}
	tx1Closed := false
	defer func() {
		if !tx1Closed {
			_ = tx1.Rollback()
		}
	}()
	if _, err := tx1.ExecContext(ctx, `UPDATE w15_sel SET grp = 99 WHERE id = 1`); err != nil {
		t.Fatal(err)
	}

	initialScanDone := make(chan struct{})
	var hookOnce sync.Once
	hookFn := func() {
		hookOnce.Do(func() { close(initialScanDone) })
	}
	testBeforeSelectForUpdateRCLock.Store(&hookFn)
	defer testBeforeSelectForUpdateRCLock.Store(nil)

	tx2Done := make(chan []int64, 1)
	tx2Err := make(chan error, 1)
	go func() {
		s2, err := connector.OpenDirectSession()
		if err != nil {
			tx2Err <- err
			return
		}
		defer func() { _ = s2.Close() }()
		if err := s2.BeginTx(ctx, opts); err != nil {
			tx2Err <- err
			return
		}
		var out []int64
		if _, err := s2.QueryDirect(ctx, `SELECT id FROM w15_sel WHERE grp = 0 LIMIT 3 FOR UPDATE`, nil, nil, nil, func(vals []query.Value) error {
			out = append(out, vals[0].I64)
			return nil
		}); err != nil {
			_ = s2.Rollback()
			tx2Err <- err
			return
		}
		if err := s2.Commit(); err != nil {
			tx2Err <- err
			return
		}
		tx2Done <- out
	}()

	select {
	case <-initialScanDone:
	case err := <-tx2Err:
		t.Fatalf("tx2 failed before entering RC lock acquisition: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for tx2 to enter RC lock acquisition")
	}

	// Commit tx1 so tx2 sees row 1 moved out of grp=0 and must refill past initial stopAfter.
	if err := tx1.Commit(); err != nil {
		t.Fatal(err)
	}
	tx1Closed = true
	select {
	case err := <-tx2Err:
		t.Fatalf("tx2 RC refresh+refill failed: %v", err)
	case got := <-tx2Done:
		if fmt.Sprint(got) != "[4 7 10]" {
			t.Fatalf("tx2 RC refresh+refill got %v, want [4 7 10]", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for tx2 RC refresh+refill")
	}

	// 6. Verify QueryResult.Rows returned from consecutive queries are independent.
	col, err := mgr.OpenCollection("w15_sel")
	if err != nil {
		t.Fatal(err)
	}
	sel1 := w15MustParseSelect(`SELECT id, cat FROM w15_sel WHERE id IN (2, 4) ORDER BY id`)
	sel2 := w15MustParseSelect(`SELECT id, cat FROM w15_sel WHERE id IN (3, 5) ORDER BY id`)
	tx, err := mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Abort() }()
	meta, err := tx.MetaView("w15_sel")
	if err != nil {
		t.Fatal(err)
	}
	_, res1, err := executeSelectInTxCoreWithMeta(ctx, col, mgr, tx, meta, nil, sel1, nil, query.QueryOptions{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, res2, err := executeSelectInTxCoreWithMeta(ctx, col, mgr, tx, meta, nil, sel2, nil, query.QueryOptions{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(res1.Rows) != 2 || len(res2.Rows) != 2 {
		t.Fatalf("unexpected row counts: %d, %d", len(res1.Rows), len(res2.Rows))
	}
	if res1.Rows[0].Values[0].I64 != 2 || res1.Rows[1].Values[0].I64 != 4 {
		t.Fatalf("res1 mutated after res2: got %d, %d", res1.Rows[0].Values[0].I64, res1.Rows[1].Values[0].I64)
	}
	if res2.Rows[0].Values[0].I64 != 3 || res2.Rows[1].Values[0].I64 != 5 {
		t.Fatalf("res2 unexpected: got %d, %d", res2.Rows[0].Values[0].I64, res2.Rows[1].Values[0].I64)
	}

	// 7. Regression: domain casts in LIMIT and OFFSET inside a transaction must still receive sessionLookup.
	if _, err := sqlDB.ExecContext(ctx, `CREATE DOMAIN w15_page_int AS BIGINT`); err != nil {
		t.Fatalf("CREATE DOMAIN: %v", err)
	}
	if err := sess.BeginTx(ctx, opts); err != nil {
		t.Fatal(err)
	}
	var domIDs []int64
	if _, err := sess.QueryDirect(ctx, `SELECT id FROM w15_sel ORDER BY id ASC LIMIT ('2'::w15_page_int) OFFSET ('1'::w15_page_int)`, nil, nil, nil, func(vals []query.Value) error {
		domIDs = append(domIDs, vals[0].I64)
		return nil
	}); err != nil {
		_ = sess.Rollback()
		t.Fatalf("SELECT LIMIT/OFFSET domain cast failed: %v", err)
	}
	if err := sess.Commit(); err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(domIDs) != "[2 3]" {
		t.Fatalf("LIMIT/OFFSET domain cast ids = %v, want [2 3]", domIDs)
	}
}

func w15MustParseSelect(q string) *SelectStmt {
	stmt, err := Parse(q)
	if err != nil {
		panic(err)
	}
	return stmt.(*SelectStmt)
}

func BenchmarkW15_WithConnStatementContext_FreshCancelAndLookup(b *testing.B) {
	ctx := context.Background()
	_, mgr, cleanup := w15_openDB(b)
	defer cleanup()

	connector := NewConnector(mgr)
	conn := &sqlConn{connector: connector}
	defer func() { _ = conn.Close() }()

	parent := WithSessionParamLookup(ctx, func(k string) (string, bool) {
		return "", false
	})
	selStmt := w15MustParseSelect(`SELECT id, val FROM w15_bench WHERE id = $1`)

	// Warm once.
	ch, cancel := context.WithCancel(parent)
	w := conn.withConnStatementContext(ch, selStmt)
	_ = SessionParamLookupFromContext(w)
	cancel()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ch, cancel := context.WithCancel(parent)
		w := conn.withConnStatementContext(ch, selStmt)
		if SessionParamLookupFromContext(w) == nil {
			b.Fatal("nil lookup")
		}
		cancel()
	}
}

func BenchmarkW15_ExecUpdateInTx_MultiRow(b *testing.B) {
	ctx := context.Background()
	sqlDB, mgr, cleanup := w15_openDB(b)
	defer cleanup()

	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE w15_bench_upd (id BIGINT PRIMARY KEY, grp BIGINT, val BIGINT, payload TEXT) ENGINE = row`); err != nil {
		b.Fatal(err)
	}
	payload := strings.Repeat("p", 128)
	for i := int64(1); i <= 64; i++ {
		if _, err := sqlDB.ExecContext(ctx, `INSERT INTO w15_bench_upd (id, grp, val, payload) VALUES ($1, 1, $2, $3)`, i, i, payload); err != nil {
			b.Fatal(err)
		}
	}

	connector := NewConnector(mgr)
	sess, err := connector.OpenDirectSession()
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = sess.Close() }()
	updStmt, err := Parse(`UPDATE w15_bench_upd SET val = val + 1 WHERE grp = 1`)
	if err != nil {
		b.Fatal(err)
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

func BenchmarkW15_SelectInTx_MultiRowScan(b *testing.B) {
	ctx := context.Background()
	sqlDB, mgr, cleanup := w15_openDB(b)
	defer cleanup()

	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE w15_bench_sel (id BIGINT PRIMARY KEY, grp BIGINT, val BIGINT) ENGINE = row`); err != nil {
		b.Fatal(err)
	}
	for i := int64(1); i <= 64; i++ {
		if _, err := sqlDB.ExecContext(ctx, `INSERT INTO w15_bench_sel (id, grp, val) VALUES ($1, 1, $2)`, i, i*10); err != nil {
			b.Fatal(err)
		}
	}

	connector := NewConnector(mgr)
	sess, err := connector.OpenDirectSession()
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = sess.Close() }()
	selStmt := w15MustParseSelect(`SELECT id, val FROM w15_bench_sel WHERE grp = 1`)
	parent := WithSessionParamLookup(ctx, func(string) (string, bool) { return "", false })
	opts := driver.TxOptions{Isolation: driver.IsolationLevel(stdsql.LevelReadCommitted)}
	onRow := func([]query.Value) error { return nil }

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := sess.BeginTx(parent, opts); err != nil {
			b.Fatal(err)
		}
		if _, err := sess.QueryDirectParams(parent, "", selStmt, nil, nil, onRow); err != nil {
			b.Fatal(err)
		}
		if err := sess.Commit(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkW15_SelectInTx_PKIn(b *testing.B) {
	ctx := context.Background()
	sqlDB, mgr, cleanup := w15_openDB(b)
	defer cleanup()

	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE w15_bench_pkin (id BIGINT PRIMARY KEY, val BIGINT) ENGINE = row`); err != nil {
		b.Fatal(err)
	}
	for i := int64(1); i <= 64; i++ {
		if _, err := sqlDB.ExecContext(ctx, `INSERT INTO w15_bench_pkin (id, val) VALUES ($1, $2)`, i, i*10); err != nil {
			b.Fatal(err)
		}
	}

	connector := NewConnector(mgr)
	sess, err := connector.OpenDirectSession()
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = sess.Close() }()
	selStmt := w15MustParseSelect(`SELECT id, val FROM w15_bench_pkin WHERE id IN (1, 5, 9, 13, 17, 21, 25, 29, 33, 37, 41, 45, 49, 53, 57, 61)`)
	opts := driver.TxOptions{Isolation: driver.IsolationLevel(stdsql.LevelReadCommitted)}
	onRow := func([]query.Value) error { return nil }

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := sess.BeginTx(ctx, opts); err != nil {
			b.Fatal(err)
		}
		if _, err := sess.QueryDirectParams(ctx, "", selStmt, nil, nil, onRow); err != nil {
			b.Fatal(err)
		}
		if err := sess.Commit(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkW15_SelectInTx_ForUpdate_RC(b *testing.B) {
	ctx := context.Background()
	sqlDB, mgr, cleanup := w15_openDB(b)
	defer cleanup()
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE w15_bench_fu (id BIGINT PRIMARY KEY, grp BIGINT, val BIGINT) ENGINE = row`); err != nil {
		b.Fatal(err)
	}
	for i := int64(1); i <= 64; i++ {
		if _, err := sqlDB.ExecContext(ctx, `INSERT INTO w15_bench_fu (id, grp, val) VALUES ($1, 1, $2)`, i, i*10); err != nil {
			b.Fatal(err)
		}
	}

	connector := NewConnector(mgr)
	sess, err := connector.OpenDirectSession()
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = sess.Close() }()
	selStmt := w15MustParseSelect(`SELECT id, val FROM w15_bench_fu WHERE grp = 1 LIMIT 16 FOR UPDATE`)
	opts := driver.TxOptions{Isolation: driver.IsolationLevel(stdsql.LevelReadCommitted)}
	onRow := func([]query.Value) error { return nil }

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := sess.BeginTx(ctx, opts); err != nil {
			b.Fatal(err)
		}
		if _, err := sess.QueryDirectParams(ctx, "", selStmt, nil, nil, onRow); err != nil {
			b.Fatal(err)
		}
		if err := sess.Commit(); err != nil {
			b.Fatal(err)
		}
	}
}
