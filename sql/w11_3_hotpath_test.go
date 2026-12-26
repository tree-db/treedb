package sql

import (
	"context"
	"database/sql/driver"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"treedb.dev/collections"
)

// ============================================================================
// Task 1: Double-buffered async serial high-water prefetch tests
// ============================================================================

func TestW11_3_SerialAsyncPrefetchHidesPersistLatencyAndPreemptionSafe(t *testing.T) {
	t.Run("async_prefetch_hides_persist_latency", func(t *testing.T) {
		mgr, cleanup := openSerialSeqTestManager(t)
		defer cleanup()

		ctx := context.Background()
		const tbl = "w11_3_seq_prefetch_latency"
		if _, _, err := mgr.CreateCollectionWithStatus(collections.CollectionMeta{
			Name: tbl,
			Options: collections.CollectionOptions{
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("create collection: %v", err)
		}
		col, err := mgr.OpenCollection(tbl)
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		key := serialSeqKey{dbID: mgr.BackendIdentity(), table: tbl, column: "id"}

		origPersist := persistSerialValueFn
		defer func() { persistSerialValueFn = origPersist }()
		defer evictSerialSeqEntry(key)

		var persistCalls atomic.Int64
		var prefetchRanWithoutEntryMu atomic.Bool
		var idsAllocatedDuringPrefetch atomic.Int64
		var allocatedCount atomic.Int64

		persistSerialValueFn = func(m *collections.CollectionManager, table, colName string, val int64) error {
			if table == tbl && colName == "id" {
				callNum := persistCalls.Add(1)
				if callNum == 2 {
					// On the 2nd reserve (4096 -> 8192), async prefetch must NOT hold entry.mu,
					// allowing concurrent workers to keep allocating from the remaining 1024 IDs
					// during the 20ms simulated durable commit delay.
					serialSeqMu.RLock()
					e := serialSeqMap[key]
					serialSeqMu.RUnlock()
					if e != nil && e.mu.TryLock() {
						prefetchRanWithoutEntryMu.Store(true)
						e.mu.Unlock()
					}
					before := allocatedCount.Load()
					time.Sleep(20 * time.Millisecond)
					after := allocatedCount.Load()
					if after > before {
						idsAllocatedDuringPrefetch.Store(after - before)
					}
				}
			}
			return origPersist(m, table, colName, val)
		}

		// Prime first block [1..4096] so workers start on the lock-free fast path.
		first, err := nextSerialValue(ctx, mgr, col, tbl, "id")
		if err != nil || first != 1 {
			t.Fatalf("first nextSerialValue = (%d, %v), want (1, nil)", first, err)
		}
		allocatedCount.Store(1)

		const workers = 16
		const total = 6000
		const remaining = total - 1
		seen := make([]atomic.Bool, total+1)
		seen[1].Store(true)

		var wg sync.WaitGroup
		errCh := make(chan error, workers)
		var nextTask atomic.Int64

		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					idx := nextTask.Add(1)
					if idx > remaining {
						return
					}
					id, err := nextSerialValue(ctx, mgr, col, tbl, "id")
					if err != nil {
						errCh <- err
						return
					}
					allocatedCount.Add(1)
					if id < 1 || id > total {
						errCh <- fmt.Errorf("id out of range: %d (want 1..%d)", id, total)
						return
					}
					if !seen[id].CompareAndSwap(false, true) {
						errCh <- fmt.Errorf("duplicate serial id: %d", id)
						return
					}
					// Light pacing (~20k-40k ops/s aggregate) so workers visibly overlap
					// with the 20ms background prefetch across the 1024-ID runway.
					if idx%8 == 0 {
						time.Sleep(300 * time.Microsecond)
					}
				}
			}()
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatal(err)
		}

		for id := 1; id <= total; id++ {
			if !seen[id].Load() {
				t.Fatalf("missing serial id %d", id)
			}
		}

		wantPersists := (int64(total) + serialReserveBlockSize - 1) / serialReserveBlockSize
		if got := persistCalls.Load(); got != wantPersists {
			t.Fatalf("persistCalls = %d, want %d", got, wantPersists)
		}
		if !prefetchRanWithoutEntryMu.Load() {
			t.Fatalf("expected 2nd persist (4096->8192) to run via async prefetch without holding entry.mu")
		}
		if got := idsAllocatedDuringPrefetch.Load(); got == 0 {
			t.Fatalf("expected concurrent workers to allocate IDs lock-free while async prefetch slept 20ms, got 0")
		}

		// Crash/reopen monotonicity check after eviction drain.
		evictSerialSeqEntry(key)
		afterReopen, err := nextSerialValue(ctx, mgr, col, tbl, "id")
		if err != nil {
			t.Fatalf("nextSerialValue after reopen: %v", err)
		}
		wantAfterReopen := 2*serialReserveBlockSize + 1
		if afterReopen != wantAfterReopen {
			t.Fatalf("afterReopen = %d, want %d", afterReopen, wantAfterReopen)
		}
	})

	t.Run("preemption_stale_hw_guard_and_reset_drain", func(t *testing.T) {
		mgr, cleanup := openSerialSeqTestManager(t)
		defer cleanup()

		ctx := context.Background()
		const tbl = "w11_3_seq_preempt_drain"
		if _, _, err := mgr.CreateCollectionWithStatus(collections.CollectionMeta{
			Name: tbl,
			Options: collections.CollectionOptions{
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			t.Fatalf("create collection: %v", err)
		}
		col, err := mgr.OpenCollection(tbl)
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		key := serialSeqKey{dbID: mgr.BackendIdentity(), table: tbl, column: "id"}

		origPersist := persistSerialValueFn
		defer func() { persistSerialValueFn = origPersist }()
		origDelete := deletePersistedTableSerialDocsFn
		defer func() { deletePersistedTableSerialDocsFn = origDelete }()
		defer resetTableSerialSequences(mgr, tbl)

		var persistCalls atomic.Int64
		prefetchEntered := make(chan struct{})
		releasePrefetch := make(chan struct{})
		var prefetchFinished atomic.Bool
		var deleteSawUnfinishedPrefetch atomic.Bool

		persistSerialValueFn = func(m *collections.CollectionManager, table, colName string, val int64) error {
			if table == tbl && colName == "id" {
				callNum := persistCalls.Add(1)
				if callNum == 2 {
					close(prefetchEntered)
					<-releasePrefetch
					err := origPersist(m, table, colName, val)
					prefetchFinished.Store(true)
					return err
				}
			}
			return origPersist(m, table, colName, val)
		}
		deletePersistedTableSerialDocsFn = func(m *collections.CollectionManager, table string) {
			if table == tbl && !prefetchFinished.Load() {
				deleteSawUnfinishedPrefetch.Store(true)
			}
			origDelete(m, table)
		}

		// Allocate 1..3072 to trigger async prefetch for 4096->8192.
		triggerVal := serialReserveBlockSize - serialReserveBlockSize/4
		for i := int64(1); i <= triggerVal; i++ {
			got, err := nextSerialValue(ctx, mgr, col, tbl, "id")
			if err != nil || got != i {
				t.Fatalf("alloc %d = (%d, %v)", i, got, err)
			}
		}

		// Wait until the async prefetch goroutine is actively blocked inside persistSerialValueFn.
		select {
		case <-prefetchEntered:
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for async prefetch at %d", triggerVal)
		}

		// Start resetTableSerialSequences while prefetch is in-flight: reset MUST wait
		// for prefetchWG.Wait() BEFORE calling deletePersistedTableSerialDocsFn!
		resetDone := make(chan struct{})
		go func() {
			defer close(resetDone)
			resetTableSerialSequences(mgr, tbl)
		}()

		select {
		case <-resetDone:
			t.Fatalf("resetTableSerialSequences returned while async prefetch was still in-flight")
		case <-time.After(40 * time.Millisecond):
		}

		// Release prefetch -> reset must drain it, delete persisted docs, and finish cleanly.
		close(releasePrefetch)
		select {
		case <-resetDone:
		case <-time.After(3 * time.Second):
			t.Fatalf("resetTableSerialSequences timed out waiting for prefetch drain")
		}
		if deleteSawUnfinishedPrefetch.Load() {
			t.Fatalf("deletePersistedTableSerialDocsFn ran before async prefetch finished")
		}
		if serialTableResetActive.Load() != 0 {
			t.Fatalf("serialTableResetActive = %d, want 0", serialTableResetActive.Load())
		}

		// Persisted doc must be gone after reset, and fresh allocation must restart at 1.
		if _, hasPersisted, err := loadPersistedSerialValue(mgr, tbl, "id"); err != nil || hasPersisted {
			t.Fatalf("persisted serial doc survived reset: hasPersisted=%v err=%v", hasPersisted, err)
		}

		// Restore normal counting persist hook and verify stale-hw preemption guard.
		persistCalls.Store(0)
		persistSerialValueFn = func(m *collections.CollectionManager, table, colName string, val int64) error {
			if table == tbl && colName == "id" {
				persistCalls.Add(1)
			}
			return origPersist(m, table, colName, val)
		}

		fresh, err := nextSerialValue(ctx, mgr, col, tbl, "id")
		if err != nil || fresh != 1 {
			t.Fatalf("fresh serial after reset = (%d, %v), want (1, nil)", fresh, err)
		}
		if got := persistCalls.Load(); got != 1 {
			t.Fatalf("persistCalls after fresh alloc = %d, want 1", got)
		}

		// Simulate a preempted goroutine invoking startPrefetch/runPrefetch with a stale hw.
		serialSeqMu.RLock()
		e := serialSeqMap[key]
		serialSeqMu.RUnlock()
		if e == nil {
			t.Fatalf("expected active entry for %s", tbl)
		}
		staleHW := serialReserveBlockSize - 1
		if e.prefetchActive.CompareAndSwap(false, true) {
			e.startPrefetch(mgr, tbl, "id", staleHW)
		}
		e.prefetchWG.Wait()
		if e.prefetchActive.Load() {
			t.Fatalf("prefetchActive remained true after stale-hw startPrefetch exit")
		}
		e.runPrefetch(mgr, tbl, "id", staleHW, persistSerialValueFn)
		if got := persistCalls.Load(); got != 1 {
			t.Fatalf("stale-hw guard failed: persistCalls = %d, want 1", got)
		}
	})
}

// ============================================================================
// Task 2: Authoritative zero-alloc readViewRecord tests
// ============================================================================

func TestW11_3_ReadViewRecordZeroAllocsAndDirectMgrVisibility(t *testing.T) {
	ctx := context.Background()
	mgr, cleanup := openSerialSeqTestManager(t)
	defer cleanup()

	db := OpenDB(mgr)
	defer func() { _ = db.Close() }()

	if _, err := db.ExecContext(ctx, `CREATE TABLE w11_3_view_base (id BIGINT PRIMARY KEY, name TEXT)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}

	// 1. Zero allocs when no views exist (both non-tx and active-tx paths).
	if rec, err := readViewRecord(ctx, mgr, "w11_3_view_base"); err != nil || rec != nil {
		t.Fatalf("non-tx readViewRecord(no views) = (%q, %v), want (nil, nil)", rec, err)
	}
	nonTxAllocs := testing.AllocsPerRun(200, func() {
		rec, err := readViewRecord(ctx, mgr, "w11_3_view_base")
		if err != nil || rec != nil {
			t.Fatalf("non-tx readViewRecord failed: rec=%q err=%v", rec, err)
		}
	})
	if nonTxAllocs != 0 {
		t.Fatalf("non-tx readViewRecord(no views) allocs/op = %.1f, want 0", nonTxAllocs)
	}

	c1 := &sqlConn{connector: NewConnector(mgr)}
	drvTx1, err := c1.BeginTx(ctx, driver.TxOptions{})
	if err != nil {
		t.Fatalf("c1.BeginTx: %v", err)
	}
	tx1Ctx := &catalogContext{Context: ctx, conn: c1}
	if viewTx(tx1Ctx, mgr) == nil {
		_ = drvTx1.Rollback()
		t.Fatalf("expected non-nil viewTx for active transaction")
	}
	if rec, err := readViewRecord(tx1Ctx, mgr, "w11_3_view_base"); err != nil || rec != nil {
		_ = drvTx1.Rollback()
		t.Fatalf("tx readViewRecord(no views) = (%q, %v), want (nil, nil)", rec, err)
	}
	txAllocs := testing.AllocsPerRun(200, func() {
		rec, err := readViewRecord(tx1Ctx, mgr, "w11_3_view_base")
		if err != nil || rec != nil {
			t.Fatalf("tx readViewRecord failed: rec=%q err=%v", rec, err)
		}
	})
	if txAllocs != 0 {
		_ = drvTx1.Rollback()
		t.Fatalf("tx readViewRecord(no views) allocs/op = %.1f, want 0", txAllocs)
	}

	// 2. Uncommitted CREATE VIEW is immediately visible in the same tx, hidden
	// from other connections, and disappears immediately on ROLLBACK.
	createStmt, err := Parse(`CREATE VIEW w11_3_uncommitted_v AS SELECT id, name FROM w11_3_view_base`)
	if err != nil {
		_ = drvTx1.Rollback()
		t.Fatalf("Parse CREATE VIEW: %v", err)
	}
	if _, err := c1.writeViewInTx(tx1Ctx, createStmt.(*CreateViewStmt), nil); err != nil {
		_ = drvTx1.Rollback()
		t.Fatalf("writeViewInTx: %v", err)
	}
	rec, err := readViewRecord(tx1Ctx, mgr, "w11_3_uncommitted_v")
	if err != nil || len(rec) == 0 {
		_ = drvTx1.Rollback()
		t.Fatalf("uncommitted view not visible in own tx: rec=%q err=%v", rec, err)
	}
	// Separate connection without tx must NOT see the uncommitted view.
	if otherRec, err := readViewRecord(ctx, mgr, "w11_3_uncommitted_v"); err != nil || len(otherRec) != 0 {
		_ = drvTx1.Rollback()
		t.Fatalf("uncommitted view leaked to non-tx reader: rec=%q err=%v", otherRec, err)
	}

	if err := drvTx1.Rollback(); err != nil {
		t.Fatalf("Rollback: %v", err)
	}

	// After ROLLBACK, reservedViewsCollection does not exist again -> nil + 0 allocs.
	drvTxAfterRB, err := c1.BeginTx(ctx, driver.TxOptions{})
	if err != nil {
		t.Fatalf("BeginTx after rollback: %v", err)
	}
	if rec, err := readViewRecord(tx1Ctx, mgr, "w11_3_uncommitted_v"); err != nil || rec != nil {
		_ = drvTxAfterRB.Rollback()
		t.Fatalf("rolled back view still visible: rec=%q err=%v", rec, err)
	}
	afterRBAllocs := testing.AllocsPerRun(200, func() {
		rec, err := readViewRecord(tx1Ctx, mgr, "w11_3_uncommitted_v")
		if err != nil || rec != nil {
			t.Fatalf("readViewRecord after rollback failed: rec=%q err=%v", rec, err)
		}
	})
	_ = drvTxAfterRB.Rollback()
	if afterRBAllocs != 0 {
		t.Fatalf("tx readViewRecord after rollback allocs/op = %.1f, want 0", afterRBAllocs)
	}

	// 3. Direct mgr.CreateCollectionWithStatus(reservedViewsCollection) MUST be
	// immediately visible to readViewRecord (both tx and non-tx, short & >64-byte names).
	if _, _, err := mgr.CreateCollectionWithStatus(collections.CollectionMeta{
		Name: reservedViewsCollection,
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatJSON,
		},
	}); err != nil {
		t.Fatalf("direct CreateCollectionWithStatus(%s): %v", reservedViewsCollection, err)
	}
	viewsCol, err := mgr.OpenCollection(reservedViewsCollection)
	if err != nil {
		t.Fatalf("OpenCollection(%s): %v", reservedViewsCollection, err)
	}
	shortName := "direct_view_short"
	longName := "direct_view_long_" + strings.Repeat("x", 80)
	shortDoc := []byte(`{"name":"direct_view_short","sql":"SELECT 1"}`)
	longDoc := []byte(`{"name":"` + longName + `","sql":"SELECT 2"}`)
	if _, err := viewsCol.InsertBatch([][]byte{[]byte(shortName), []byte(longName)}, [][]byte{shortDoc, longDoc}); err != nil {
		t.Fatalf("InsertBatch direct views: %v", err)
	}

	drvTxDirect, err := c1.BeginTx(ctx, driver.TxOptions{})
	if err != nil {
		t.Fatalf("BeginTx direct: %v", err)
	}
	defer func() { _ = drvTxDirect.Rollback() }()

	for _, tc := range []struct {
		name string
		want string
	}{
		{shortName, string(shortDoc)},
		{longName, string(longDoc)},
	} {
		gotTx, err := readViewRecord(tx1Ctx, mgr, tc.name)
		if err != nil || string(gotTx) != tc.want {
			t.Fatalf("tx readViewRecord(%q) = (%q, %v), want (%q, nil)", tc.name, gotTx, err, tc.want)
		}
		gotNonTx, err := readViewRecord(ctx, mgr, tc.name)
		if err != nil || string(gotNonTx) != tc.want {
			t.Fatalf("non-tx readViewRecord(%q) = (%q, %v), want (%q, nil)", tc.name, gotNonTx, err, tc.want)
		}
	}
}

// ============================================================================
// Task 3: Sharded read-mostly ParseCache tests
// ============================================================================

func TestW11_3_ParseCacheShardedConcurrentGetZeroAllocs(t *testing.T) {
	cache := NewParseCache(DefaultParseCacheCap)
	if len(cache.shards) != parseCacheShards {
		t.Fatalf("default ParseCache shards = %d, want %d", len(cache.shards), parseCacheShards)
	}

	// Build 64 distinct queries across shards.
	const numQueries = 64
	queries := make([]string, numQueries)
	wantStmts := make([]Stmt, numQueries)
	for i := 0; i < numQueries; i++ {
		queries[i] = fmt.Sprintf("SELECT id, val FROM tbl_%02d WHERE id = $1", i)
		stmt, err := cache.Parse(queries[i])
		if err != nil {
			t.Fatalf("Parse query %d: %v", i, err)
		}
		wantStmts[i] = stmt
	}

	// Verify 0 allocs/op on Get hit.
	allocs := testing.AllocsPerRun(500, func() {
		s, ok := cache.Get(queries[17])
		if !ok || s != wantStmts[17] {
			t.Fatalf("Get hit mismatch: ok=%v", ok)
		}
	})
	if allocs != 0 {
		t.Fatalf("ParseCache.Get allocs/op = %.1f, want 0", allocs)
	}

	// Verify 64-goroutine concurrent Get executes with zero races and exact hits.
	var wg sync.WaitGroup
	errCh := make(chan error, 64)
	for g := 0; g < 64; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			for i := 0; i < 2000; i++ {
				qi := (gid + i) % numQueries
				s, ok := cache.Get(queries[qi])
				if !ok || s != wantStmts[qi] {
					errCh <- fmt.Errorf("goroutine %d iter %d query %d: ok=%v stmtMatch=%v", gid, i, qi, ok, s == wantStmts[qi])
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	// Verify Put clones sqlStr so mutating/discarding a caller buffer does not alias.
	buf := []byte("SELECT id FROM cloned_key_tbl WHERE id = 1")
	sCloned, err := ParseUncached(string(buf))
	if err != nil {
		t.Fatalf("ParseUncached: %v", err)
	}
	// Create a string view backed by a larger string slice and put it.
	big := strings.Repeat(" ", 4096) + string(buf)
	sub := big[4096:]
	cache.Put(sub, sCloned)
	gotCloned, ok := cache.Get(string(buf))
	if !ok || gotCloned != sCloned {
		t.Fatalf("cloned key lookup failed: ok=%v", ok)
	}

	// Verify clock second-chance eviction preserves recently accessed entry in a small cache.
	small := NewParseCache(4)
	for i := 0; i < 4; i++ {
		q := fmt.Sprintf("SELECT %d FROM clock_t", i)
		if _, err := small.Parse(q); err != nil {
			t.Fatalf("small.Parse(%d): %v", i, err)
		}
	}
	// Mark entry 0 as hot (referenced=true).
	if _, ok := small.Get("SELECT 0 FROM clock_t"); !ok {
		t.Fatalf("expected entry 0 in small cache")
	}
	// Inserting entry 4 should give entry 0 a second chance and evict entry 1 instead!
	if _, err := small.Parse("SELECT 4 FROM clock_t"); err != nil {
		t.Fatalf("small.Parse(4): %v", err)
	}
	if _, ok := small.Get("SELECT 0 FROM clock_t"); !ok {
		t.Fatalf("expected hot entry 0 to survive second-chance clock eviction")
	}
	if _, ok := small.Get("SELECT 1 FROM clock_t"); ok {
		t.Fatalf("expected cold entry 1 to be evicted by clock hand")
	}

	// Verify concurrent Get + Put + Clear under -race.
	raceCache := NewParseCache(64)
	var rwg sync.WaitGroup
	for g := 0; g < 32; g++ {
		rwg.Add(1)
		go func(gid int) {
			defer rwg.Done()
			for i := 0; i < 500; i++ {
				q := queries[(gid*7+i)%numQueries]
				switch i % 20 {
				case 0:
					if gid == 0 {
						raceCache.Clear()
					}
				case 1, 2:
					raceCache.Put(q, wantStmts[(gid*7+i)%numQueries])
				default:
					if s, ok := raceCache.Get(q); ok && s != wantStmts[(gid*7+i)%numQueries] {
						t.Errorf("mismatched stmt for %q", q)
						return
					}
				}
			}
		}(g)
	}
	rwg.Wait()

	raceCache.Clear()
	for _, q := range queries {
		if _, ok := raceCache.Get(q); ok {
			t.Fatalf("entry %q survived Clear()", q)
		}
	}
}

// ============================================================================
// A/B Benchmarks (compile identically on origin/main and W11-3 branch)
// ============================================================================

func BenchmarkW11_3_NextSerialValueParallel64(b *testing.B) {
	b.Run("PacedWith2msPersist", func(b *testing.B) {
		mgr, cleanup := openSerialSeqTestManager(b)
		defer cleanup()

		ctx := context.Background()
		const tbl = "bench_w11_3_serial_paced"
		if _, _, err := mgr.CreateCollectionWithStatus(collections.CollectionMeta{
			Name: tbl,
			Options: collections.CollectionOptions{
				DocumentFormat: collections.DocumentFormatJSON,
			},
		}); err != nil {
			b.Fatalf("create collection: %v", err)
		}
		col, err := mgr.OpenCollection(tbl)
		if err != nil {
			b.Fatalf("OpenCollection: %v", err)
		}
		origPersist := persistSerialValueFn
		defer func() { persistSerialValueFn = origPersist }()
		defer evictSerialSeqEntry(serialSeqKey{dbID: mgr.BackendIdentity(), table: tbl, column: "id"})
		persistSerialValueFn = func(m *collections.CollectionManager, table, colName string, val int64) error {
			if table == tbl && colName == "id" {
				// Realistic ~2ms durable fdatasync cost observed in P4 pprof.
				time.Sleep(2 * time.Millisecond)
			}
			return origPersist(m, table, colName, val)
		}

		// Prime initial block so timing reflects steady-state refill overlap.
		if _, err := nextSerialValue(ctx, mgr, col, tbl, "id"); err != nil {
			b.Fatalf("prime: %v", err)
		}

		p := runtime.GOMAXPROCS(0)
		mult := (64 + p - 1) / p
		if mult < 1 {
			mult = 1
		}
		var totalCallNs atomic.Int64
		var maxCallNs atomic.Int64
		b.SetParallelism(mult)
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				// Simulate non-serial per-tx work (~250us per worker across 64
				// workers => ~256k ops/s, so 1024-ID prefetch runway is ~4ms > 2ms).
				time.Sleep(250 * time.Microsecond)
				t0 := time.Now()
				if _, err := nextSerialValue(ctx, mgr, col, tbl, "id"); err != nil {
					b.Errorf("nextSerialValue: %v", err)
					return
				}
				d := time.Since(t0).Nanoseconds()
				totalCallNs.Add(d)
				for {
					cur := maxCallNs.Load()
					if d <= cur || maxCallNs.CompareAndSwap(cur, d) {
						break
					}
				}
			}
		})
		b.StopTimer()
		if b.N > 0 {
			b.ReportMetric(float64(totalCallNs.Load())/float64(b.N), "call_ns/op")
			b.ReportMetric(float64(maxCallNs.Load())/1e3, "max_call_us")
		}
	})

	b.Run("DurableInsert64", func(b *testing.B) {
		mgr, cleanup := openSerialSeqTestManager(b)
		defer cleanup()

		db := OpenDB(mgr)
		defer func() { _ = db.Close() }()
		db.SetMaxOpenConns(64)
		db.SetMaxIdleConns(64)

		const tbl = "bench_w11_3_serial_insert"
		if _, err := db.Exec(`CREATE TABLE ` + tbl + ` (id BIGSERIAL PRIMARY KEY, name TEXT)`); err != nil {
			b.Fatalf("CREATE TABLE: %v", err)
		}
		defer resetTableSerialSequences(mgr, tbl)

		// Prime initial serial block.
		if _, err := db.Exec(`INSERT INTO ` + tbl + ` (name) VALUES ('init')`); err != nil {
			b.Fatalf("prime INSERT: %v", err)
		}

		p := runtime.GOMAXPROCS(0)
		mult := (64 + p - 1) / p
		if mult < 1 {
			mult = 1
		}
		b.SetParallelism(mult)
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if _, err := db.Exec(`INSERT INTO ` + tbl + ` (name) VALUES ('payload')`); err != nil {
					b.Errorf("INSERT: %v", err)
					return
				}
			}
		})
	})
}

func BenchmarkW11_3_ParseCacheGetParallel64(b *testing.B) {
	cache := NewParseCache(DefaultParseCacheCap)
	const numQueries = 64
	queries := make([]string, numQueries)
	for i := 0; i < numQueries; i++ {
		queries[i] = fmt.Sprintf(
			"SELECT id, balance, status FROM accounts_%02d WHERE id = $1 AND status = $2",
			i,
		)
		if _, err := cache.Parse(queries[i]); err != nil {
			b.Fatalf("Parse query %d: %v", i, err)
		}
	}

	p := runtime.GOMAXPROCS(0)
	mult := (64 + p - 1) / p
	if mult < 1 {
		mult = 1
	}
	b.SetParallelism(mult)
	b.ReportAllocs()
	b.ResetTimer()
	var workerSeq atomic.Uint64
	b.RunParallel(func(pb *testing.PB) {
		idx := int(workerSeq.Add(1))
		for pb.Next() {
			q := queries[idx&(numQueries-1)]
			idx++
			if _, ok := cache.Get(q); !ok {
				b.Errorf("cache miss for %q", q)
				return
			}
		}
	})
}

func BenchmarkW11_3_ReadViewRecordNoViews(b *testing.B) {
	ctx := context.Background()
	mgr, cleanup := openSerialSeqTestManager(b)
	defer cleanup()

	db := OpenDB(mgr)
	defer func() { _ = db.Close() }()
	if _, err := db.ExecContext(ctx, `CREATE TABLE bench_w11_3_accounts (id BIGINT PRIMARY KEY, balance BIGINT)`); err != nil {
		b.Fatalf("CREATE TABLE: %v", err)
	}

	c := &sqlConn{connector: NewConnector(mgr)}
	drvTx, err := c.BeginTx(ctx, driver.TxOptions{})
	if err != nil {
		b.Fatalf("BeginTx: %v", err)
	}
	defer func() { _ = drvTx.Rollback() }()
	viewCtx := &catalogContext{Context: ctx, conn: c}

	// Sanity check before timing.
	if rec, err := readViewRecord(viewCtx, mgr, "bench_w11_3_accounts"); err != nil || rec != nil {
		b.Fatalf("readViewRecord warmup = (%q, %v), want (nil, nil)", rec, err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := readViewRecord(viewCtx, mgr, "bench_w11_3_accounts"); err != nil {
			b.Fatalf("readViewRecord: %v", err)
		}
	}
}
