package sql

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"treedb.dev/collections"
	"treedb.dev/query"
)

func w21_3_buildPKInSelectSQL(table string, n int, forUpdate bool) string {
	var b strings.Builder
	fmt.Fprintf(&b, "SELECT id, balance, tag FROM %s WHERE id IN (", table)
	for i := 1; i <= n; i++ {
		if i > 1 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, "%d", i)
	}
	b.WriteByte(')')
	if forUpdate {
		b.WriteString(" FOR UPDATE")
	}
	return b.String()
}

func TestW21_3_RawDocArenaPoolLockedReadAliasingAndBudget(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	_, conn, db := w7_1385_openNativeCOWDB(t)
	if _, err := db.ExecContext(ctx, `CREATE TABLE sel_w21_arena (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL, tag TEXT NOT NULL, active BOOLEAN NOT NULL) ENGINE = row`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if _, err := db.ExecContext(ctx, w7_1385_buildInsertSQL("sel_w21_arena", 1, 256)); err != nil {
		t.Fatalf("seed: %v", err)
	}
	col, err := conn.mgr.OpenCollection("sel_w21_arena")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	parsed256, err := Parse(w21_3_buildPKInSelectSQL("sel_w21_arena", 256, true))
	if err != nil {
		t.Fatalf("Parse 256: %v", err)
	}
	sel256 := parsed256.(*SelectStmt)

	// 1. Run RC SELECT ... FOR UPDATE in tx1 to warm txSelectRawDocArenaPool and
	// populate tx1's locked-read cache, then run a second SELECT ... FOR UPDATE
	// in tx2 (reusing pooled rawDocArena) and verify zero aliasing/corruption
	// across subsequent updates.
	tx1, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction tx1: %v", err)
	}
	_, res1, rel1, err := executeSelectInTxWithPool(ctx, col, conn.mgr, tx1, nil, sel256, nil, query.QueryOptions{}, true)
	if err != nil {
		_ = tx1.Abort()
		t.Fatalf("tx1 executeSelectInTxWithPool: %v", err)
	}
	if len(res1.Rows) != 256 {
		if rel1 != nil {
			rel1()
		}
		_ = tx1.Abort()
		t.Fatalf("tx1 rows=%d want 256", len(res1.Rows))
	}
	if rel1 != nil {
		rel1()
	}
	// Release locks on tx1 so tx2 can lock and mutate the same rows while
	// reusing the pooled rawDocArena backing buffer.
	if err := tx1.Commit(ctx); err != nil {
		t.Fatalf("tx1 Commit: %v", err)
	}

	tx2, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction tx2: %v", err)
	}
	defer func() { _ = tx2.Abort() }()

	_, res2, rel2, err := executeSelectInTxWithPool(ctx, col, conn.mgr, tx2, nil, sel256, nil, query.QueryOptions{}, true)
	if err != nil {
		t.Fatalf("tx2 executeSelectInTxWithPool: %v", err)
	}
	if len(res2.Rows) != 256 {
		if rel2 != nil {
			rel2()
		}
		t.Fatalf("tx2 rows=%d want 256", len(res2.Rows))
	}
	for i, r := range res2.Rows {
		wantID := int64(i + 1)
		if r.Values[0].I64 != wantID || r.Values[1].I64 != wantID*100 || string(r.Values[2].Bytes) != fmt.Sprintf("row_%d", wantID) {
			if rel2 != nil {
				rel2()
			}
			t.Fatalf("row %d mismatch: got (%d, %d, %q)", i, r.Values[0].I64, r.Values[1].I64, string(r.Values[2].Bytes))
		}
	}
	if rel2 != nil {
		rel2()
	}

	// Verify locked-read cache remained uncorrupted after rawDocArena returned to pool.
	// Mutating a pooled rawDocArena buffer directly must not alter tx2's locked-read cache.
	poisonPtr := txSelectRawDocArenaPool.Get().(*[]byte)
	poisonBuf := (*poisonPtr)[:cap(*poisonPtr)]
	for i := range poisonBuf {
		poisonBuf[i] = 0xAA
	}
	*poisonPtr = poisonBuf[:0]
	txSelectRawDocArenaPool.Put(poisonPtr)

	// Re-read in tx2 (same tx, locked-read cache still active) and verify exact values.
	_, res2b, rel2b, err := executeSelectInTxWithPool(ctx, col, conn.mgr, tx2, nil, sel256, nil, query.QueryOptions{}, true)
	if err != nil {
		t.Fatalf("tx2 re-read executeSelectInTxWithPool: %v", err)
	}
	for i, r := range res2b.Rows {
		wantID := int64(i + 1)
		if r.Values[0].I64 != wantID || r.Values[1].I64 != wantID*100 || string(r.Values[2].Bytes) != fmt.Sprintf("row_%d", wantID) {
			if rel2b != nil {
				rel2b()
			}
			t.Fatalf("post-poison row %d mismatch: got (%d, %d, %q)", i, r.Values[0].I64, r.Values[1].I64, string(r.Values[2].Bytes))
		}
	}
	if rel2b != nil {
		rel2b()
	}
	if err := tx2.Commit(ctx); err != nil {
		t.Fatalf("tx2 Commit: %v", err)
	}

	// 2. Verify maxMem clamp with a large pooled buffer (128 KiB): exact budget
	// succeeds without falsely tripping dropRawDocArenaIfOverBudget or ErrMemoryLimitExceeded,
	// and exactBytes-1 returns ErrMemoryLimitExceeded.
	bigBuf := make([]byte, 0, 128<<10)
	txSelectRawDocArenaPool.Put(&bigBuf)

	parsed10, err := Parse(w21_3_buildPKInSelectSQL("sel_w21_arena", 10, true))
	if err != nil {
		t.Fatalf("Parse 10: %v", err)
	}
	sel10 := parsed10.(*SelectStmt)

	tx3, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction tx3: %v", err)
	}
	defer func() { _ = tx3.Abort() }()

	_, unbounded, relUnb, err := executeSelectInTxWithPool(ctx, col, conn.mgr, tx3, nil, sel10, nil, query.QueryOptions{}, true)
	if err != nil {
		t.Fatalf("unbounded select: %v", err)
	}
	var exactBytes int64
	for _, r := range unbounded.Rows {
		rb := int64(len(r.ID)) + 64
		for _, v := range r.Values {
			rb += query.ValueApproxBytes(v)
		}
		exactBytes += rb
	}
	if relUnb != nil {
		relUnb()
	}

	// Put large pooled buffer again right before tight maxMem select.
	bigBuf2 := make([]byte, 0, 128<<10)
	txSelectRawDocArenaPool.Put(&bigBuf2)

	_, resExact, relExact, err := executeSelectInTxWithPool(ctx, col, conn.mgr, tx3, nil, sel10, nil, query.QueryOptions{MaxMemoryBytes: exactBytes}, true)
	if err != nil {
		t.Fatalf("exact MaxMemoryBytes (%d) with pooled rawDocArena failed: %v", exactBytes, err)
	}
	if len(resExact.Rows) != 10 {
		if relExact != nil {
			relExact()
		}
		t.Fatalf("exact budget rows=%d want 10", len(resExact.Rows))
	}
	if relExact != nil {
		relExact()
	}

	_, _, relFail, err := executeSelectInTxWithPool(ctx, col, conn.mgr, tx3, nil, sel10, nil, query.QueryOptions{MaxMemoryBytes: exactBytes - 1}, true)
	if relFail != nil {
		relFail()
		t.Fatalf("expected nil releaseValues on ErrMemoryLimitExceeded")
	}
	if !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("MaxMemoryBytes=%d got err=%v want ErrMemoryLimitExceeded", exactBytes-1, err)
	}

	// 3. Verify oversized buffer (> txSelectRawDocArenaPoolMaxCap) is dropped on return.
	oversized := make([]byte, 0, txSelectRawDocArenaPoolMaxCap+1)
	oversizedPtr := &oversized
	putTxSelectRawDocArena(oversizedPtr)
	if *oversizedPtr != nil {
		t.Fatalf("expected oversized rawDocArena slice to be cleared/dropped, got cap=%d", cap(*oversizedPtr))
	}
}

func TestW21_3_OutRowsAndIDChunkPoolingLifecycle(t *testing.T) {
	// 1. Unit test pooled outRows and ID byte chunks on txSelectValueChunker.
	vc := txSelectValueChunker{cols: 2, usePool: true}
	ic := txSelectByteChunker{valChunker: &vc}

	firstID := ic.copyID([]byte("id_0"), 0, 0)
	if string(firstID) != "id_0" || len(vc.idChunkHandles) != 0 {
		t.Fatalf("first ID should be exact unpooled: got=%q handles=%d", firstID, len(vc.idChunkHandles))
	}
	secondID := ic.copyID([]byte("id_1"), 0, 0)
	if string(secondID) != "id_1" || len(vc.idChunkHandles) != 1 {
		t.Fatalf("second ID should borrow pooled chunk: got=%q handles=%d", secondID, len(vc.idChunkHandles))
	}

	out := vc.allocOutRows(16)
	if len(out) != 16 || vc.outRowsHandle == nil {
		t.Fatalf("allocOutRows(16): len=%d handle=%v", len(out), vc.outRowsHandle)
	}
	for i := range out {
		out[i] = query.Row{
			ID:     []byte(fmt.Sprintf("k_%d", i)),
			Values: []query.Value{query.Int64Value(int64(i))},
		}
	}
	capturedOutHandle := vc.outRowsHandle
	if !vc.hasPooledHandles() {
		t.Fatalf("expected hasPooledHandles() == true")
	}

	rel := vc.detachRelease()
	if rel == nil {
		t.Fatalf("expected non-nil detachRelease closure")
	}
	if vc.hasPooledHandles() || vc.outRowsHandle != nil || len(vc.idChunkHandles) != 0 {
		t.Fatalf("detachRelease did not clear chunker handles")
	}
	rel()
	// Verify clear(outRows[:cap(outRows)]) zeroed all pointers.
	cleared := (*capturedOutHandle)[:cap(*capturedOutHandle)]
	for i, r := range cleared {
		if r.ID != nil || r.Values != nil {
			t.Fatalf("outRows slot %d not cleared after release: %+v", i, r)
		}
	}
	rel() // idempotent second call

	// 2. Clamped maxMem in copyID must fall back to unpooled (0 idChunkHandles).
	clampedVC := txSelectValueChunker{cols: 1, usePool: true}
	clampedIC := txSelectByteChunker{valChunker: &clampedVC}
	_ = clampedIC.copyID([]byte("id_0"), 512, 0) // first row exact
	gotClamped := clampedIC.copyID([]byte("id_1"), 512, 0)
	if string(gotClamped) != "id_1" {
		t.Fatalf("clamped copyID mismatch: got %q", gotClamped)
	}
	if len(clampedVC.idChunkHandles) != 0 {
		t.Fatalf("clamped copyID must not borrow fixed-size pool chunk, got handles=%d", len(clampedVC.idChunkHandles))
	}
	clampedVC.release()

	// 3. Over-cap outRows (> txSelectOutRowsPoolMaxCap) falls back to unpooled.
	overVC := txSelectValueChunker{cols: 1, usePool: true}
	overOut := overVC.allocOutRows(txSelectOutRowsPoolMaxCap + 1)
	if len(overOut) != txSelectOutRowsPoolMaxCap+1 || overVC.outRowsHandle != nil {
		t.Fatalf("over-cap outRows should be unpooled: len=%d handle=%v", len(overOut), overVC.outRowsHandle)
	}

	// 4. poolValues == false keeps outRows and ID chunks 100% unpooled.
	unpooledVC := txSelectValueChunker{cols: 2, usePool: false}
	unpooledIC := txSelectByteChunker{valChunker: &unpooledVC}
	_ = unpooledIC.copyID([]byte("id_0"), 0, 0)
	_ = unpooledIC.copyID([]byte("id_1"), 0, 0)
	_ = unpooledVC.allocOutRows(32)
	_ = unpooledVC.allocOutRowsCap(32)
	if unpooledVC.hasPooledHandles() || unpooledVC.detachRelease() != nil {
		t.Fatalf("usePool=false must never borrow pooled handles")
	}

	// 5. End-to-end executeSelectInTxWithPool: PK-IN fast path, general scan path,
	// empty result, MaxResultBytes error, and poolValues=false.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, conn, db := w7_1385_openNativeCOWDB(t)
	if _, err := db.ExecContext(ctx, `CREATE TABLE sel_w21_pool (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL, tag TEXT NOT NULL, active BOOLEAN NOT NULL) ENGINE = row`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if _, err := db.ExecContext(ctx, w7_1385_buildInsertSQL("sel_w21_pool", 1, 64)); err != nil {
		t.Fatalf("seed: %v", err)
	}
	col, err := conn.mgr.OpenCollection("sel_w21_pool")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	tx, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()

	// 5a. PK-IN fast path with poolValues=true.
	pkParsed, err := Parse(w21_3_buildPKInSelectSQL("sel_w21_pool", 48, false))
	if err != nil {
		t.Fatalf("Parse PK-IN: %v", err)
	}
	pkSel := pkParsed.(*SelectStmt)
	_, pkRes, pkRel, err := executeSelectInTxWithPool(ctx, col, conn.mgr, tx, nil, pkSel, nil, query.QueryOptions{}, true)
	if err != nil {
		t.Fatalf("PK-IN poolValues=true: %v", err)
	}
	if pkRel == nil || len(pkRes.Rows) != 48 {
		if pkRel != nil {
			pkRel()
		}
		t.Fatalf("PK-IN poolValues=true: rel=%v rows=%d want non-nil/48", pkRel != nil, len(pkRes.Rows))
	}
	pkRel()
	pkRel() // idempotent

	// 5b. General scan path with poolValues=true.
	genParsed, err := Parse(`SELECT id, balance, tag FROM sel_w21_pool WHERE id >= 1 ORDER BY id ASC`)
	if err != nil {
		t.Fatalf("Parse general: %v", err)
	}
	genSel := genParsed.(*SelectStmt)
	_, genRes, genRel, err := executeSelectInTxWithPool(ctx, col, conn.mgr, tx, nil, genSel, nil, query.QueryOptions{}, true)
	if err != nil {
		t.Fatalf("general poolValues=true: %v", err)
	}
	if genRel == nil || len(genRes.Rows) != 64 {
		if genRel != nil {
			genRel()
		}
		t.Fatalf("general poolValues=true: rel=%v rows=%d want non-nil/64", genRel != nil, len(genRes.Rows))
	}
	genRel()
	genRel()

	// 5c. Empty result auto-releases and returns nil releaseFn.
	emptyParsed, err := Parse(`SELECT id, balance, tag FROM sel_w21_pool WHERE id IN (999998, 999999)`)
	if err != nil {
		t.Fatalf("Parse empty: %v", err)
	}
	_, emptyRes, emptyRel, err := executeSelectInTxWithPool(ctx, col, conn.mgr, tx, nil, emptyParsed.(*SelectStmt), nil, query.QueryOptions{}, true)
	if err != nil {
		t.Fatalf("empty select: %v", err)
	}
	if emptyRel != nil || len(emptyRes.Rows) != 0 {
		if emptyRel != nil {
			emptyRel()
		}
		t.Fatalf("empty select: rel=%v rows=%d want nil/0", emptyRel != nil, len(emptyRes.Rows))
	}

	// 5d. checkTxResultSize failure auto-releases and returns nil releaseFn.
	_, _, sizeRel, err := executeSelectInTxWithPool(ctx, col, conn.mgr, tx, nil, pkSel, nil, query.QueryOptions{MaxResultBytes: 1}, true)
	if err == nil {
		if sizeRel != nil {
			sizeRel()
		}
		t.Fatalf("expected MaxResultBytes error")
	}
	if sizeRel != nil {
		sizeRel()
		t.Fatalf("expected nil releaseFn on MaxResultBytes error")
	}

	// 5e. poolValues=false returns nil releaseFn and unpooled rows that survive
	// subsequent pooled selects.
	_, unpooledRes, unpooledRel, err := executeSelectInTxWithPool(ctx, col, conn.mgr, tx, nil, pkSel, nil, query.QueryOptions{}, false)
	if err != nil {
		t.Fatalf("poolValues=false: %v", err)
	}
	if unpooledRel != nil || len(unpooledRes.Rows) != 48 {
		t.Fatalf("poolValues=false: rel=%v rows=%d want nil/48", unpooledRel != nil, len(unpooledRes.Rows))
	}
	savedID0 := append([]byte(nil), unpooledRes.Rows[0].ID...)
	savedVal0 := unpooledRes.Rows[0].Values[0].I64

	// Run another pooled select and release it; unpooledRes must remain intact.
	_, _, relAfter, err := executeSelectInTxWithPool(ctx, col, conn.mgr, tx, nil, pkSel, nil, query.QueryOptions{}, true)
	if err != nil {
		t.Fatalf("pooled after unpooled: %v", err)
	}
	if relAfter != nil {
		relAfter()
	}
	if !bytes.Equal(unpooledRes.Rows[0].ID, savedID0) || unpooledRes.Rows[0].Values[0].I64 != savedVal0 {
		t.Fatalf("unpooled result mutated after subsequent pooled select")
	}
}

func TestW21_3_TxSelectIDsPoolAndRace(t *testing.T) {
	// 1. Unit test acquireTxSelectIDs / releaseTxSelectIDs clearing and cap guard.
	sp, ids := acquireTxSelectIDs(128)
	if sp == nil || len(ids) != 128 || cap(ids) < 128 {
		t.Fatalf("acquireTxSelectIDs(128): sp=%v len=%d cap=%d", sp, len(ids), cap(ids))
	}
	for i := range ids {
		ids[i] = []byte(fmt.Sprintf("id_%d", i))
	}
	releaseTxSelectIDs(sp, ids)
	for i, b := range ids[:cap(ids)] {
		if b != nil {
			t.Fatalf("ids[%d] not cleared after releaseTxSelectIDs", i)
		}
	}

	overSp, overIDs := acquireTxSelectIDs(txSelectIDsPoolMaxCap + 1)
	if overSp != nil || len(overIDs) != txSelectIDsPoolMaxCap+1 {
		t.Fatalf("over-cap acquireTxSelectIDs: sp=%v len=%d", overSp, len(overIDs))
	}
	releaseTxSelectIDs(overSp, overIDs)

	// 2. Concurrent -race test on PK-IN SELECT ... FOR UPDATE with len(staged) > 32.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, conn, db := w7_1385_openNativeCOWDB(t)
	if _, err := db.ExecContext(ctx, `CREATE TABLE sel_w21_ids (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL, tag TEXT NOT NULL, active BOOLEAN NOT NULL) ENGINE = row`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if _, err := db.ExecContext(ctx, w7_1385_buildInsertSQL("sel_w21_ids", 1, 128)); err != nil {
		t.Fatalf("seed: %v", err)
	}
	col, err := conn.mgr.OpenCollection("sel_w21_ids")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	parsed, err := Parse(w21_3_buildPKInSelectSQL("sel_w21_ids", 64, true))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	sel := parsed.(*SelectStmt)

	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for iter := 0; iter < 5; iter++ {
				tx, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
				if err != nil {
					errCh <- err
					return
				}
				_, res, rel, err := executeSelectInTxWithPool(ctx, col, conn.mgr, tx, nil, sel, nil, query.QueryOptions{}, true)
				if err != nil {
					_ = tx.Abort()
					errCh <- err
					return
				}
				if len(res.Rows) != 64 {
					if rel != nil {
						rel()
					}
					_ = tx.Abort()
					errCh <- fmt.Errorf("got %d rows, want 64", len(res.Rows))
					return
				}
				if rel != nil {
					rel()
				}
				_ = tx.Abort()
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatalf("concurrent PK-IN FOR UPDATE: %v", err)
		}
	}
}

type w21NonComparableCtx struct {
	context.Context
	tag []int // slice field makes struct non-comparable => cacheable == false
}

func TestW21_3_WithConnStatementContext_LockFreeNonCacheableAndRace(t *testing.T) {
	ctx := context.Background()
	_, mgr, cleanup := w14_2_openDB(t)
	defer cleanup()

	connector := NewConnector(mgr)
	conn := &sqlConn{connector: connector}
	defer func() { _ = conn.Close() }()
	conn.sessionParams = map[string]string{
		canonicalSessionParamKey("app.w21"): "ok",
	}

	// First call on !cacheable context initializes bgStmtCtx lazily.
	nc1 := w21NonComparableCtx{Context: ctx, tag: []int{1}}
	w1 := conn.withConnStatementContext(nc1, nil)
	fn1 := SessionParamLookupFromContext(w1)
	if fn1 == nil {
		t.Fatalf("expected non-nil SessionParamLookup on !cacheable context")
	}
	if got, ok := fn1("app.w21"); !ok || got != "ok" {
		t.Fatalf("fn1(app.w21) = (%q, %v), want (\"ok\", true)", got, ok)
	}
	if conn.sessionSettingsCache.bgStmtCtx.Load() == nil {
		t.Fatalf("expected bgStmtCtx to be initialized after first !cacheable call")
	}

	// Subsequent !cacheable call uses lock-free bgStmtCtx.Load() path.
	nc2 := w21NonComparableCtx{Context: ctx, tag: []int{2}}
	w2 := conn.withConnStatementContext(nc2, nil)
	fn2 := SessionParamLookupFromContext(w2)
	if fn2 == nil {
		t.Fatalf("expected non-nil SessionParamLookup on second !cacheable context")
	}
	if got, ok := fn2("app.w21"); !ok || got != "ok" {
		t.Fatalf("fn2(app.w21) = (%q, %v), want (\"ok\", true)", got, ok)
	}

	// Concurrent -race test mixing !cacheable calls, cacheable calls, and cache clears.
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			for iter := 0; iter < 100; iter++ {
				if gid == 0 && iter%20 == 0 {
					conn.clearSessionSettingsCache()
					continue
				}
				var w context.Context
				if gid%2 == 0 {
					w = conn.withConnStatementContext(w21NonComparableCtx{Context: ctx, tag: []int{gid, iter}}, nil)
				} else {
					w = conn.withConnStatementContext(context.WithValue(ctx, struct{ id int }{gid}, iter), nil)
				}
				fn := SessionParamLookupFromContext(w)
				if fn == nil {
					t.Errorf("nil lookup on goroutine %d iter %d", gid, iter)
					return
				}
				if got, ok := fn("app.w21"); !ok || got != "ok" {
					t.Errorf("lookup(app.w21) = (%q, %v), want (\"ok\", true)", got, ok)
					return
				}
			}
		}(g)
	}
	wg.Wait()
}

func benchmarkW21_3_PKInSelectForUpdate(b *testing.B, n int) {
	ctx := context.Background()
	_, conn, db := w7_1385_openNativeCOWDB(b)
	table := fmt.Sprintf("sel_w21_bench_%d", n)
	if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE %s (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL, tag TEXT NOT NULL, active BOOLEAN NOT NULL) ENGINE = row`, table)); err != nil {
		b.Fatalf("create table: %v", err)
	}
	if _, err := db.ExecContext(ctx, w7_1385_buildInsertSQL(table, 1, n)); err != nil {
		b.Fatalf("seed: %v", err)
	}
	col, err := conn.mgr.OpenCollection(table)
	if err != nil {
		b.Fatalf("OpenCollection: %v", err)
	}
	parsed, err := Parse(w21_3_buildPKInSelectSQL(table, n, true))
	if err != nil {
		b.Fatalf("Parse: %v", err)
	}
	sel := parsed.(*SelectStmt)

	tx, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
	if err != nil {
		b.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()

	// Warm pools before timing.
	_, res, rel, err := executeSelectInTxWithPool(ctx, col, conn.mgr, tx, nil, sel, nil, query.QueryOptions{}, true)
	if err != nil {
		b.Fatalf("warmup: %v", err)
	}
	if len(res.Rows) != n {
		if rel != nil {
			rel()
		}
		b.Fatalf("warmup rows=%d want %d", len(res.Rows), n)
	}
	if rel != nil {
		rel()
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, r, releaseFn, err := executeSelectInTxWithPool(ctx, col, conn.mgr, tx, nil, sel, nil, query.QueryOptions{}, true)
		if err != nil {
			b.Fatalf("executeSelectInTxWithPool: %v", err)
		}
		if len(r.Rows) != n {
			if releaseFn != nil {
				releaseFn()
			}
			b.Fatalf("rows=%d want %d", len(r.Rows), n)
		}
		if releaseFn != nil {
			releaseFn()
		}
	}
}

func BenchmarkW21_3_PKInSelectForUpdate_256(b *testing.B) {
	benchmarkW21_3_PKInSelectForUpdate(b, 256)
}

func BenchmarkW21_3_PKInSelectForUpdate_1024(b *testing.B) {
	benchmarkW21_3_PKInSelectForUpdate(b, 1024)
}
