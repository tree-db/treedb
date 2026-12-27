package sql

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"database/sql/driver"
	"fmt"
	"sync"
	"testing"
	"time"

	"treedb.dev/collections"
	"treedb.dev/query"
)

func TestW17_UpdateBorrowed_TemplateV1AndPlainJSONAndHadLockRestore(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, conn, db := w7_1385_openNativeCOWDB(t)

	// 1. TemplateV1 table (non-delta SET hits tx.UpdateBorrowed fast path).
	if _, err := db.ExecContext(ctx, `
		CREATE TABLE w17_tpl (
			id BIGINT PRIMARY KEY,
			v BIGINT NOT NULL,
			note TEXT NOT NULL
		) ENGINE = row
	`); err != nil {
		t.Fatalf("CREATE TABLE w17_tpl: %v", err)
	}
	if _, err := db.ExecContext(ctx, `
		INSERT INTO w17_tpl (id, v, note) VALUES
			(1, 10, 'init-1'),
			(2, 20, 'init-2'),
			(3, 30, 'init-3')
	`); err != nil {
		t.Fatalf("INSERT w17_tpl: %v", err)
	}

	// 2. Plain JSON collection table.
	if _, err := conn.mgr.CreateCollection(&collections.CollectionMeta{
		Name: "w17_json",
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatJSON,
		},
	}); err != nil {
		t.Fatalf("CreateCollection w17_json: %v", err)
	}
	jcol, err := conn.mgr.OpenCollection("w17_json")
	if err != nil {
		t.Fatalf("OpenCollection w17_json: %v", err)
	}
	for i := 1; i <= 3; i++ {
		id := []byte(fmt.Sprintf("j%d", i))
		doc := []byte(fmt.Sprintf(`{"_id":"j%d","v":%d,"note":"json-%d"}`, i, i*10, i))
		if _, err := jcol.Insert(id, doc); err != nil {
			t.Fatalf("insert w17_json %d: %v", i, err)
		}
	}

	drvConn, err := conn.Connect(ctx)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer func() { _ = drvConn.Close() }()
	sc := drvConn.(*sqlConn)

	// Run multiple TemplateV1 and JSON point UPDATEs inside an RC tx, reading
	// back staged values and checking zero hotScratch aliasing.
	drvTx, err := sc.BeginTx(ctx, driver.TxOptions{Isolation: driver.IsolationLevel(stdsql.LevelReadCommitted)})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	if err := sc.acquireTxDDLReadLock(ctx); err != nil {
		_ = drvTx.Rollback()
		t.Fatalf("acquireTxDDLReadLock: %v", err)
	}
	rawTx := sc.activeTx

	tplStmt1, err := Parse(`UPDATE w17_tpl SET v = 111, note = 'alpha-long-value-0123456789' WHERE id = 1`)
	if err != nil {
		_ = drvTx.Rollback()
		t.Fatalf("Parse tpl 1: %v", err)
	}
	tplStmt2, err := Parse(`UPDATE w17_tpl SET v = 222, note = 'beta-long-value-9876543210' WHERE id = 2`)
	if err != nil {
		_ = drvTx.Rollback()
		t.Fatalf("Parse tpl 2: %v", err)
	}
	// Pre-populate stagedTemplateJSON for row 1 to exercise the stagedRaw path.
	id1 := encodeInt64PKID(1)
	setStagedTemplateJSON(&sc.stagedTemplateJSON, "w17_tpl", id1, []byte(`{"id":1,"v":10,"note":"init-1"}`))

	if n, err := execUpdateInTx(ctx, sc, conn.mgr, rawTx, &sc.stagedTemplateJSON, tplStmt1.(*UpdateStmt), nil, query.QueryOptions{}); err != nil || n != 1 {
		_ = drvTx.Rollback()
		t.Fatalf("execUpdateInTx tpl 1: n=%d err=%v", n, err)
	}
	if n, err := execUpdateInTx(ctx, sc, conn.mgr, rawTx, &sc.stagedTemplateJSON, tplStmt2.(*UpdateStmt), nil, query.QueryOptions{}); err != nil || n != 1 {
		_ = drvTx.Rollback()
		t.Fatalf("execUpdateInTx tpl 2: n=%d err=%v", n, err)
	}

	// Plain JSON point UPDATEs hitting tx.UpdateBorrowed.
	jStmt1, err := Parse(`UPDATE w17_json SET v = 101, note = 'json-updated-one' WHERE _id = 'j1'`)
	if err != nil {
		_ = drvTx.Rollback()
		t.Fatalf("Parse json 1: %v", err)
	}
	jStmt2, err := Parse(`UPDATE w17_json SET v = 202, note = 'json-updated-two' WHERE _id = 'j2'`)
	if err != nil {
		_ = drvTx.Rollback()
		t.Fatalf("Parse json 2: %v", err)
	}
	if n, err := execUpdateInTx(ctx, sc, conn.mgr, rawTx, &sc.stagedTemplateJSON, jStmt1.(*UpdateStmt), nil, query.QueryOptions{}); err != nil || n != 1 {
		_ = drvTx.Rollback()
		t.Fatalf("execUpdateInTx json 1: n=%d err=%v", n, err)
	}
	if n, err := execUpdateInTx(ctx, sc, conn.mgr, rawTx, &sc.stagedTemplateJSON, jStmt2.(*UpdateStmt), nil, query.QueryOptions{}); err != nil || n != 1 {
		_ = drvTx.Rollback()
		t.Fatalf("execUpdateInTx json 2: n=%d err=%v", n, err)
	}

	// Exercise hadLock == true row-lock restore + pooled tracker reuse.
	// Hold SHARE lock on row 3, record upgrade + rollback tracker repeatedly
	// with different keys overwriting pooled keyInline storage.
	id3 := encodeInt64PKID(3)
	if ok, _, _, _, lErr := rawTx.LockKeyForReadCommittedRefresh(ctx, "w17_tpl", id3, collections.RowLockModeShare, false, false); lErr != nil || !ok {
		_ = drvTx.Rollback()
		t.Fatalf("lock row 3 SHARE: ok=%v err=%v", ok, lErr)
	}
	for i := 0; i < 64; i++ {
		prevMode, hadLock := rawTx.RowLockInfo("w17_tpl", id3)
		if !hadLock || prevMode != collections.RowLockModeShare {
			_ = drvTx.Rollback()
			t.Fatalf("iter %d: RowLockInfo = (%v, %v), want (Share, true)", i, prevMode, hadLock)
		}
		if ok, _, _, _, lErr := rawTx.LockKeyForReadCommittedRefresh(ctx, "w17_tpl", id3, collections.RowLockModeUpdate, false, false); lErr != nil || !ok {
			_ = drvTx.Rollback()
			t.Fatalf("iter %d: upgrade lock: ok=%v err=%v", i, ok, lErr)
		}
		tr := acquirePooledStmtRowLockTracker(rawTx, "w17_tpl")
		tr.recordKeyCopy(id3, prevMode, hadLock)
		// Do not commit: restoreAll() must restore Share using pooled keyCopy.
		releasePooledStmtRowLockTracker(tr)

		// Reuse pooled tracker and overwrite keyInline with a distinct key.
		overwrite := acquirePooledStmtRowLockTracker(rawTx, "w17_tpl")
		overwriteKey := []byte(fmt.Sprintf("ZZZZZZZZ-%02d", i))
		overwrite.recordKeyCopy(overwriteKey, collections.RowLockModeNone, false)
		overwrite.commit()
		releasePooledStmtRowLockTracker(overwrite)

		afterMode, afterHad := rawTx.RowLockInfo("w17_tpl", id3)
		if !afterHad || afterMode != collections.RowLockModeShare {
			_ = drvTx.Rollback()
			t.Fatalf("iter %d: lock corrupted after pool reuse: (%v, %v)", i, afterMode, afterHad)
		}
	}

	if err := drvTx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	// Verify persisted TemplateV1 rows.
	var v int64
	var note string
	if err := db.QueryRowContext(ctx, `SELECT v, note FROM w17_tpl WHERE id = 1`).Scan(&v, &note); err != nil {
		t.Fatalf("SELECT w17_tpl 1: %v", err)
	}
	if v != 111 || note != "alpha-long-value-0123456789" {
		t.Fatalf("w17_tpl row 1 = (%d, %q)", v, note)
	}
	if err := db.QueryRowContext(ctx, `SELECT v, note FROM w17_tpl WHERE id = 2`).Scan(&v, &note); err != nil {
		t.Fatalf("SELECT w17_tpl 2: %v", err)
	}
	if v != 222 || note != "beta-long-value-9876543210" {
		t.Fatalf("w17_tpl row 2 = (%d, %q)", v, note)
	}
	if err := db.QueryRowContext(ctx, `SELECT v, note FROM w17_tpl WHERE id = 3`).Scan(&v, &note); err != nil {
		t.Fatalf("SELECT w17_tpl 3: %v", err)
	}
	if v != 30 || note != "init-3" {
		t.Fatalf("w17_tpl row 3 = (%d, %q)", v, note)
	}

	// Verify persisted JSON rows.
	gotJ1, err := jcol.Get([]byte("j1"))
	if err != nil || !bytes.Contains(gotJ1, []byte(`"v":101`)) || !bytes.Contains(gotJ1, []byte(`"json-updated-one"`)) {
		t.Fatalf("w17_json j1 = %q err=%v", gotJ1, err)
	}
	gotJ2, err := jcol.Get([]byte("j2"))
	if err != nil || !bytes.Contains(gotJ2, []byte(`"v":202`)) || !bytes.Contains(gotJ2, []byte(`"json-updated-two"`)) {
		t.Fatalf("w17_json j2 = %q err=%v", gotJ2, err)
	}
	gotJ3, err := jcol.Get([]byte("j3"))
	if err != nil || !bytes.Contains(gotJ3, []byte(`"v":30`)) || !bytes.Contains(gotJ3, []byte(`"json-3"`)) {
		t.Fatalf("w17_json j3 = %q err=%v", gotJ3, err)
	}
}

func TestW17_TxMatCache_PooledInvalidationRefreshDrainRace(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, conn, db := w7_1385_openNativeCOWDB(t)

	// Create 4 TemplateV1 tables so txMatCache fills BOTH inline[2] and extra[].
	cols := make([]*collections.Collection, 4)
	for i := range cols {
		tbl := fmt.Sprintf("w17_mc_%d", i)
		if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE %s (id BIGINT PRIMARY KEY, v BIGINT NOT NULL) ENGINE = row`, tbl)); err != nil {
			t.Fatalf("CREATE TABLE %s: %v", tbl, err)
		}
		if _, err := db.ExecContext(ctx, fmt.Sprintf(`INSERT INTO %s (id, v) VALUES (1, %d)`, tbl, i+1)); err != nil {
			t.Fatalf("INSERT %s: %v", tbl, i+1)
		}
		c, err := conn.mgr.OpenCollection(tbl)
		if err != nil {
			t.Fatalf("OpenCollection %s: %v", tbl, err)
		}
		cols[i] = c
	}

	drvConn, err := conn.Connect(ctx)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer func() { _ = drvConn.Close() }()
	sc := drvConn.(*sqlConn)

	// 1. Uncached path (!canCacheTxMaterializer): returns own=true with pooled handle.
	rawUncached, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction uncached: %v", err)
	}
	um, upm, uOwn, err := sc.acquireTxMaterializer(rawUncached, cols[0])
	if err != nil {
		_ = rawUncached.Abort()
		t.Fatalf("acquireTxMaterializer uncached: %v", err)
	}
	if !uOwn || um == nil || upm.Mat != um {
		releaseTxMatRef(um, upm)
		_ = rawUncached.Abort()
		t.Fatalf("uncached acquire = (mat=%v, pm=%v, own=%v), want own=true and pm.Mat==mat", um, upm.Mat, uOwn)
	}
	releaseTxMatRef(um, upm)
	if err := rawUncached.Abort(); err != nil {
		t.Fatalf("Abort uncached: %v", err)
	}

	// 2. Cached path covering inline[0..1], extra[0..1], replace -> retired,
	//    drain, invalidate, and concurrent refresh/acquire under -race.
	drvTx, err := sc.BeginTx(ctx, driver.TxOptions{Isolation: driver.IsolationLevel(stdsql.LevelReadCommitted)})
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	rawTx := sc.activeTx
	if !sc.canCacheTxMaterializer(rawTx) {
		_ = drvTx.Rollback()
		t.Fatalf("expected canCacheTxMaterializer=true")
	}

	// Populate all 4 slots (2 inline + 2 extra).
	mats := make([]*collections.StoredDocumentJSONMaterializer, len(cols))
	for i, col := range cols {
		m, pm, own, err := sc.acquireTxMaterializer(rawTx, col)
		if err != nil {
			_ = drvTx.Rollback()
			t.Fatalf("acquireTxMaterializer %d: %v", i, err)
		}
		if own || pm.Mat != nil || m == nil {
			_ = drvTx.Rollback()
			t.Fatalf("slot %d: expected cached own=false, pm.Mat=nil, got own=%v pm=%v m=%v", i, own, pm.Mat, m)
		}
		mats[i] = m
	}

	// Verify cached entries in both inline and extra hold pooled wrappers.
	sh := &txMatRegistry[txRegistryShardIdx(rawTx)]
	sh.mu.Lock()
	cache := sh.entries[rawTx]
	if cache == nil || cache.n != 2 || len(cache.extra) != 2 {
		sh.mu.Unlock()
		_ = drvTx.Rollback()
		t.Fatalf("unexpected cache shape: %+v", cache)
	}
	for i := 0; i < cache.n; i++ {
		if cache.inline[i].pooled.Mat != cache.inline[i].mat {
			sh.mu.Unlock()
			_ = drvTx.Rollback()
			t.Fatalf("inline[%d] missing pooled wrapper", i)
		}
	}
	for i := range cache.extra {
		if cache.extra[i].pooled.Mat != cache.extra[i].mat {
			sh.mu.Unlock()
			_ = drvTx.Rollback()
			t.Fatalf("extra[%d] missing pooled wrapper", i)
		}
	}
	sh.mu.Unlock()

	// Replace inline[0] and extra[0]: stale pooled entries move into retired.
	rep0, cached0, err := replaceOrReuseRegisteredTxMaterializer(cols[0], mats[0])
	if err != nil || !cached0 || rep0 == nil || rep0 == mats[0] {
		_ = drvTx.Rollback()
		t.Fatalf("replace inline[0]: mat=%v cached=%v err=%v", rep0, cached0, err)
	}
	rep2, cached2, err := replaceOrReuseRegisteredTxMaterializer(cols[2], mats[2])
	if err != nil || !cached2 || rep2 == nil || rep2 == mats[2] {
		_ = drvTx.Rollback()
		t.Fatalf("replace extra[0]: mat=%v cached=%v err=%v", rep2, cached2, err)
	}
	// Repeat replace with already-retired mats[0] should reuse rep0.
	reuse0, cachedReuse0, err := replaceOrReuseRegisteredTxMaterializer(cols[0], mats[0])
	if err != nil || !cachedReuse0 || reuse0 != rep0 {
		_ = drvTx.Rollback()
		t.Fatalf("reuse retired inline[0]: mat=%v want=%v cached=%v err=%v", reuse0, rep0, cachedReuse0, err)
	}
	sh.mu.Lock()
	retiredLen := len(sh.entries[rawTx].retired)
	sh.mu.Unlock()
	if retiredLen != 2 {
		_ = drvTx.Rollback()
		t.Fatalf("retired len = %d, want 2", retiredLen)
	}
	drainRetiredTxMaterializers(rawTx)

	// Invalidate inline[1] (pooled) and extra[1] (pooled), then re-acquire.
	sc.invalidateTxMaterializer(rawTx, cols[1])
	sc.invalidateTxMaterializer(rawTx, cols[3])
	if _, _, _, err := sc.acquireTxMaterializer(rawTx, cols[1]); err != nil {
		_ = drvTx.Rollback()
		t.Fatalf("re-acquire inline[1]: %v", err)
	}
	if _, _, _, err := sc.acquireTxMaterializer(rawTx, cols[3]); err != nil {
		_ = drvTx.Rollback()
		t.Fatalf("re-acquire extra[1]: %v", err)
	}

	// Simulate closed pooled entries in inline[1] and extra[1] (e.g. tx refresh)
	// and verify acquireTxMaterializer retires their pooled wrappers cleanly.
	sh.mu.Lock()
	var closedInline, closedExtra *collections.StoredDocumentJSONMaterializer
	for i := 0; i < cache.n; i++ {
		if cache.inline[i].col == cols[1] {
			closedInline = cache.inline[i].mat
		}
	}
	for i := range cache.extra {
		if cache.extra[i].col == cols[3] {
			closedExtra = cache.extra[i].mat
		}
	}
	sh.mu.Unlock()
	if closedInline == nil || closedExtra == nil {
		_ = drvTx.Rollback()
		t.Fatalf("expected pooled inline/extra handles before simulated refresh close")
	}
	_ = closedInline.Close()
	_ = closedExtra.Close()
	if _, _, _, err := sc.acquireTxMaterializer(rawTx, cols[1]); err != nil {
		_ = drvTx.Rollback()
		t.Fatalf("acquire after close inline[1]: %v", err)
	}
	if _, _, _, err := sc.acquireTxMaterializer(rawTx, cols[3]); err != nil {
		_ = drvTx.Rollback()
		t.Fatalf("acquire after close extra[1]: %v", err)
	}
	sh.mu.Lock()
	retiredAfterClose := len(sh.entries[rawTx].retired)
	sh.mu.Unlock()
	if retiredAfterClose != 2 {
		_ = drvTx.Rollback()
		t.Fatalf("retiredAfterClose = %d, want 2 (closed pooled wrappers must be retired, not leaked)", retiredAfterClose)
	}
	drainRetiredTxMaterializers(rawTx)

	// Concurrent acquire / replace / drain / invalidate stress under -race.
	var wg sync.WaitGroup
	errCh := make(chan error, 16)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			for iter := 0; iter < 50; iter++ {
				col := cols[(gid+iter)%len(cols)]
				m, pm, own, aErr := sc.acquireTxMaterializer(rawTx, col)
				if aErr != nil {
					errCh <- aErr
					return
				}
				if own {
					releaseTxMatRef(m, pm)
				}
				if iter%7 == 0 {
					rm, cached, rErr := replaceOrReuseRegisteredTxMaterializer(col, m)
					if rErr != nil {
						errCh <- rErr
						return
					}
					if !cached && rm != nil {
						_ = rm.Close()
					}
				}
				if iter%11 == 0 {
					drainRetiredTxMaterializers(rawTx)
				}
				if iter%13 == 0 {
					sc.invalidateTxMaterializer(rawTx, col)
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for rErr := range errCh {
		_ = drvTx.Rollback()
		t.Fatalf("concurrent txMatCache error: %v", rErr)
	}

	if err := drvTx.Rollback(); err != nil {
		t.Fatalf("Rollback: %v", err)
	}
	if got := txMatRegistryLen(); got != 0 {
		t.Fatalf("txMatRegistryLen after Rollback = %d, want 0", got)
	}
}

func TestW17_RecordKeyCopy_HadLockZeroAlloc(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, conn, db := w7_1385_openNativeCOWDB(t)
	if _, err := db.ExecContext(ctx, `CREATE TABLE w17_lk (id BIGINT PRIMARY KEY, v BIGINT NOT NULL) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO w17_lk (id, v) VALUES (1, 1)`); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	rawTx, err := conn.mgr.BeginTransaction(collections.TransactionOptions{Isolation: collections.IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = rawTx.Abort() }()

	inlineID := encodeInt64PKID(1)
	tr := acquirePooledStmtRowLockTracker(rawTx, "w17_lk")
	defer releasePooledStmtRowLockTracker(tr)

	// Warm tracker slice capacity so steady-state recordKeyCopy measures key copy only.
	tr.recordKeyCopy(inlineID, collections.RowLockModeShare, true)
	tr.tracker.records = tr.tracker.records[:0]
	tr.keyBuf = tr.keyInline[:0]

	allocs := testing.AllocsPerRun(500, func() {
		tr.recordKeyCopy(inlineID, collections.RowLockModeShare, true)
		tr.tracker.records = tr.tracker.records[:0]
		tr.keyBuf = tr.keyInline[:0]
	})
	if allocs != 0 {
		t.Fatalf("recordKeyCopy(hadLock=true, inline ID) allocs = %.2f, want 0", allocs)
	}

	// Bounded ID larger than keyInline triggers pooled keyBuf growth once, then 0 allocs.
	boundedID := bytes.Repeat([]byte("k"), pooledStmtRowLockKeyInlineCap+16)
	tr.recordKeyCopy(boundedID, collections.RowLockModeShare, true)
	tr.tracker.records = tr.tracker.records[:0]
	tr.keyBuf = tr.keyBuf[:0]
	allocsBounded := testing.AllocsPerRun(500, func() {
		tr.recordKeyCopy(boundedID, collections.RowLockModeShare, true)
		tr.tracker.records = tr.tracker.records[:0]
		tr.keyBuf = tr.keyBuf[:0]
	})
	if allocsBounded != 0 {
		t.Fatalf("recordKeyCopy(hadLock=true, bounded ID) allocs = %.2f, want 0", allocsBounded)
	}
}

func BenchmarkW17_RecordKeyCopy_HadLock(b *testing.B) {
	id := encodeInt64PKID(42)
	tr := &pooledStmtRowLockTracker{}
	tr.tracker.init(nil, "bench")
	tr.recordKeyCopy(id, collections.RowLockModeShare, true)
	tr.tracker.records = tr.tracker.records[:0]
	tr.keyBuf = tr.keyInline[:0]

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tr.recordKeyCopy(id, collections.RowLockModeShare, true)
		tr.tracker.records = tr.tracker.records[:0]
		tr.keyBuf = tr.keyInline[:0]
	}
}

func BenchmarkW17_ExecUpdateInTx_TemplateV1Point(b *testing.B) {
	ctx := context.Background()
	_, conn, db := w7_1385_openNativeCOWDB(b)
	if _, err := db.ExecContext(ctx, `CREATE TABLE w17_bench (id BIGINT PRIMARY KEY, v BIGINT NOT NULL) ENGINE = row`); err != nil {
		b.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO w17_bench (id, v) VALUES (1, 0)`); err != nil {
		b.Fatalf("INSERT: %v", err)
	}
	drvConn, err := conn.Connect(ctx)
	if err != nil {
		b.Fatalf("Connect: %v", err)
	}
	defer func() { _ = drvConn.Close() }()
	sc := drvConn.(*sqlConn)
	drvTx, err := sc.BeginTx(ctx, driver.TxOptions{Isolation: driver.IsolationLevel(stdsql.LevelReadCommitted)})
	if err != nil {
		b.Fatalf("BeginTx: %v", err)
	}
	defer func() { _ = drvTx.Rollback() }()
	rawTx := sc.activeTx
	id1 := encodeInt64PKID(1)
	if ok, _, _, _, err := rawTx.LockKeyForReadCommittedRefresh(ctx, "w17_bench", id1, collections.RowLockModeUpdate, false, false); err != nil || !ok {
		b.Fatalf("lock: ok=%v err=%v", ok, err)
	}
	parsed0, err := Parse(`UPDATE w17_bench SET v = 10 WHERE id = 1`)
	if err != nil {
		b.Fatalf("Parse 0: %v", err)
	}
	parsed1, err := Parse(`UPDATE w17_bench SET v = 20 WHERE id = 1`)
	if err != nil {
		b.Fatalf("Parse 1: %v", err)
	}
	stmts := [2]*UpdateStmt{parsed0.(*UpdateStmt), parsed1.(*UpdateStmt)}
	var qOpts query.QueryOptions
	// Warmup materializer cache and scratch.
	if _, err := execUpdateInTx(ctx, sc, conn.mgr, rawTx, &sc.stagedTemplateJSON, stmts[0], nil, qOpts); err != nil {
		b.Fatalf("warmup: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := execUpdateInTx(ctx, sc, conn.mgr, rawTx, &sc.stagedTemplateJSON, stmts[i&1], nil, qOpts); err != nil {
			b.Fatalf("execUpdateInTx: %v", err)
		}
	}
}
