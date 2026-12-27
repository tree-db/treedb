package sql

import (
	"bytes"
	"context"
	"fmt"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

func makeW20BatchFixtures(n, payloadBytes int, tag string) ([][]byte, [][]byte) {
	ids := make([][]byte, n)
	raws := make([][]byte, n)
	pad := strings.Repeat("p", payloadBytes)
	for i := 0; i < n; i++ {
		ids[i] = []byte(fmt.Sprintf("%s_k%06d", tag, i))
		raws[i] = []byte(fmt.Sprintf(`{"id":%d,"tag":"%s","payload":"%s"}`, i, tag, pad))
	}
	return ids, raws
}

func snapshotGlobalMapPoolFree() []map[string][]byte {
	globalStagedTemplateJSONMapPool.mu.Lock()
	defer globalStagedTemplateJSONMapPool.mu.Unlock()
	out := make([]map[string][]byte, len(globalStagedTemplateJSONMapPool.free))
	copy(out, globalStagedTemplateJSONMapPool.free)
	return out
}

func mapPtr(m map[string][]byte) uintptr {
	if m == nil {
		return 0
	}
	return reflect.ValueOf(m).Pointer()
}

func isolateGlobalStagedJSONPools(t *testing.T) {
	t.Helper()
	globalStagedTemplateJSONMapPool.mu.Lock()
	savedMaps := globalStagedTemplateJSONMapPool.free
	globalStagedTemplateJSONMapPool.free = nil
	globalStagedTemplateJSONMapPool.mu.Unlock()

	globalStagedTemplateJSONChunkPool.mu.Lock()
	savedChunks := globalStagedTemplateJSONChunkPool.free
	globalStagedTemplateJSONChunkPool.free = nil
	globalStagedTemplateJSONChunkPool.mu.Unlock()

	t.Cleanup(func() {
		globalStagedTemplateJSONMapPool.mu.Lock()
		globalStagedTemplateJSONMapPool.free = savedMaps
		globalStagedTemplateJSONMapPool.mu.Unlock()

		globalStagedTemplateJSONChunkPool.mu.Lock()
		globalStagedTemplateJSONChunkPool.free = savedChunks
		globalStagedTemplateJSONChunkPool.mu.Unlock()
	})
}

func TestW20_StagedTemplateJSONMapPool_ReuseAcrossTxsAndGC(t *testing.T) {
	if stagedTemplateJSONMapPoolMaxEntries != 8192 {
		t.Fatalf("stagedTemplateJSONMapPoolMaxEntries = %d, want 8192", stagedTemplateJSONMapPoolMaxEntries)
	}
	if stagedTemplateJSONMapPoolMaxMaps != 16 {
		t.Fatalf("stagedTemplateJSONMapPoolMaxMaps = %d, want 16", stagedTemplateJSONMapPoolMaxMaps)
	}

	isolateGlobalStagedJSONPools(t)

	for _, n := range []int{65, 256, 1024, 4096, 8192} {
		t.Run(fmt.Sprintf("n=%d", n), func(t *testing.T) {
			globalStagedTemplateJSONMapPool.mu.Lock()
			globalStagedTemplateJSONMapPool.free = nil
			globalStagedTemplateJSONMapPool.mu.Unlock()
			globalStagedTemplateJSONChunkPool.mu.Lock()
			globalStagedTemplateJSONChunkPool.free = nil
			globalStagedTemplateJSONChunkPool.mu.Unlock()

			ids1, raws1 := makeW20BatchFixtures(n, 64, "tx1")
			ids2, raws2 := makeW20BatchFixtures(n, 64, "tx2")

			var c sqlConn
			// First tx allocates and warms both chunk and map pools.
			c.setStagedTemplateJSONBatch("tbl", ids1, raws1)
			if !c.stagedTemplateJSONOversized {
				t.Fatalf("expected stagedTemplateJSONOversized=true for n=%d", n)
			}
			if c.stagedTemplateJSONTooLarge {
				t.Fatalf("expected stagedTemplateJSONTooLarge=false for n=%d", n)
			}
			warmMap := c.stagedTemplateJSON["tbl"]
			if len(warmMap) != n {
				t.Fatalf("tx1 len(tbl)=%d, want %d", len(warmMap), n)
			}
			warmPtr := mapPtr(warmMap)

			// Reset must clear and return warmMap to the strong map pool BEFORE
			// recycling chunks, while still dropping c.stagedTemplateJSONReuse.
			c.resetStagedTemplateJSON()
			if c.stagedTemplateJSON != nil || c.stagedTemplateJSONReuse != nil || c.stagedTemplateJSONChunks != nil {
				t.Fatalf("after reset: staged=%v reuse=%v chunks=%v, want all nil",
					c.stagedTemplateJSON != nil, c.stagedTemplateJSONReuse != nil, c.stagedTemplateJSONChunks != nil)
			}
			if c.stagedTemplateJSONOversized || c.stagedTemplateJSONTooLarge {
				t.Fatalf("after reset: oversized=%v tooLarge=%v, want both false",
					c.stagedTemplateJSONOversized, c.stagedTemplateJSONTooLarge)
			}

			freeAfterReset := snapshotGlobalMapPoolFree()
			if len(freeAfterReset) != 1 {
				t.Fatalf("map pool len after reset = %d, want 1", len(freeAfterReset))
			}
			if mapPtr(freeAfterReset[0]) != warmPtr {
				t.Fatalf("pooled map pointer mismatch: got %x, want %x", mapPtr(freeAfterReset[0]), warmPtr)
			}
			if len(freeAfterReset[0]) != 0 {
				t.Fatalf("pooled map not cleared: len=%d, want 0", len(freeAfterReset[0]))
			}

			// Strong pool must survive repeated GC cycles intact.
			runtime.GC()
			runtime.GC()
			freeAfterGC := snapshotGlobalMapPoolFree()
			if len(freeAfterGC) != 1 || mapPtr(freeAfterGC[0]) != warmPtr {
				t.Fatalf("map pool did not survive GC: len=%d", len(freeAfterGC))
			}

			// Second tx must pop and reuse the exact same inner map with zero cross-tx bleed.
			c.setStagedTemplateJSONBatch("tbl", ids2, raws2)
			gotMap := c.stagedTemplateJSON["tbl"]
			if mapPtr(gotMap) != warmPtr {
				t.Fatalf("tx2 allocated fresh map %x instead of reusing pooled map %x", mapPtr(gotMap), warmPtr)
			}
			if _, ok := lookupStagedTemplateJSON(c.stagedTemplateJSON, "tbl", ids1[0]); ok {
				t.Fatalf("cross-tx bleed: tx2 saw tx1 key %q", ids1[0])
			}
			for i := 0; i < n; i++ {
				got, ok := lookupStagedTemplateJSON(c.stagedTemplateJSON, "tbl", ids2[i])
				if !ok || !bytes.Equal(got, raws2[i]) {
					t.Fatalf("tx2 row %d lookup=(%q, %v), want (%q, true)", i, got, ok, raws2[i])
				}
			}
			c.resetStagedTemplateJSON()

			// Steady-state allocation check for large batches: map buckets must be reused.
			if n >= 1024 {
				var mBefore, mAfter runtime.MemStats
				const iters = 20
				runtime.GC()
				runtime.ReadMemStats(&mBefore)
				for i := 0; i < iters; i++ {
					c.setStagedTemplateJSONBatch("tbl", ids2, raws2)
					c.resetStagedTemplateJSON()
				}
				runtime.ReadMemStats(&mAfter)
				bytesPerOp := float64(mAfter.TotalAlloc-mBefore.TotalAlloc) / float64(iters)
				// Without map pooling, n=1024 allocates ~48 KiB and n=4096 allocates ~190 KiB
				// in Go map buckets per op. With map + chunk pooling, only the tiny outer map
				// and chunk slice header allocate (< 4 KiB/op).
				const maxSteadyBytesPerOp = 4096
				if bytesPerOp >= maxSteadyBytesPerOp {
					t.Fatalf("pooled n=%d bytes/op=%.0f, want < %d (map bucket churn not eliminated)",
						n, bytesPerOp, maxSteadyBytesPerOp)
				}
				t.Logf("n=%d steadyBytesPerOp=%.0f", n, bytesPerOp)
			}
		})
	}
}

func TestW20_StagedTemplateJSONMapPool_SmallMapsStayOnConn(t *testing.T) {
	isolateGlobalStagedJSONPools(t)

	ids64, raws64 := makeW20BatchFixtures(connStagedJSONMaxRetainedTableLen, 48, "small")
	var c sqlConn
	c.setStagedTemplateJSONBatch("t64", ids64, raws64)
	if c.stagedTemplateJSONOversized || c.stagedTemplateJSONTooLarge {
		t.Fatalf("n=64 flags: oversized=%v tooLarge=%v, want both false",
			c.stagedTemplateJSONOversized, c.stagedTemplateJSONTooLarge)
	}
	smallPtr := mapPtr(c.stagedTemplateJSON["t64"])
	c.resetStagedTemplateJSON()

	if c.stagedTemplateJSONReuse == nil {
		t.Fatalf("expected n=64 map retained on sqlConn.stagedTemplateJSONReuse")
	}
	if mapPtr(c.stagedTemplateJSONReuse["t64"]) != smallPtr {
		t.Fatalf("expected exact small map retained on sqlConn")
	}
	if got := len(snapshotGlobalMapPoolFree()); got != 0 {
		t.Fatalf("n=64 must not enter global map pool, got len=%d", got)
	}
}

func TestW20_StagedTemplateJSONMapPool_CapAndOverflowDroppedToGC(t *testing.T) {
	var p stagedTemplateJSONMapStrongPool

	if got := p.get(); got != nil {
		t.Fatalf("empty pool get() = %v, want nil", got)
	}
	p.put(nil)
	if len(p.free) != 0 {
		t.Fatalf("put(nil) populated pool: len=%d", len(p.free))
	}

	// Non-empty map passed to put() must be cleared before retention.
	dirty := map[string][]byte{"k": []byte("v")}
	p.put(dirty)
	gotDirty := p.get()
	if gotDirty == nil || len(gotDirty) != 0 {
		t.Fatalf("put(dirty) returned %v (len=%d), want cleared non-nil map", gotDirty, len(gotDirty))
	}

	const total = stagedTemplateJSONMapPoolMaxMaps + 12
	seen := make(map[uintptr]struct{}, total)
	for i := 0; i < total; i++ {
		m := make(map[string][]byte, 128)
		m["probe"] = []byte("x")
		seen[mapPtr(m)] = struct{}{}
		p.put(m)
	}

	p.mu.Lock()
	gotLen := len(p.free)
	p.mu.Unlock()
	if gotLen != stagedTemplateJSONMapPoolMaxMaps {
		t.Fatalf("pool len = %d, want exact cap %d", gotLen, stagedTemplateJSONMapPoolMaxMaps)
	}

	runtime.GC()
	runtime.GC()
	p.mu.Lock()
	gotLenAfterGC := len(p.free)
	p.mu.Unlock()
	if gotLenAfterGC != stagedTemplateJSONMapPoolMaxMaps {
		t.Fatalf("pool len after GC = %d, want %d", gotLenAfterGC, stagedTemplateJSONMapPoolMaxMaps)
	}

	popped := make(map[uintptr]struct{}, stagedTemplateJSONMapPoolMaxMaps)
	for i := 0; i < stagedTemplateJSONMapPoolMaxMaps; i++ {
		m := p.get()
		if m == nil {
			t.Fatalf("pop[%d] returned nil before exhausting cap", i)
		}
		if len(m) != 0 {
			t.Fatalf("pop[%d] returned non-empty map len=%d", i, len(m))
		}
		ptr := mapPtr(m)
		if _, ok := seen[ptr]; !ok {
			t.Fatalf("pop[%d] returned unexpected map pointer %x", i, ptr)
		}
		if _, dup := popped[ptr]; dup {
			t.Fatalf("pop[%d] returned duplicate map pointer %x", i, ptr)
		}
		popped[ptr] = struct{}{}
	}
	if extra := p.get(); extra != nil {
		t.Fatalf("expected nil after draining %d maps, got non-nil", stagedTemplateJSONMapPoolMaxMaps)
	}
}

func TestW20_StagedTemplateJSONMapPool_TooLargeDroppedToGC(t *testing.T) {
	isolateGlobalStagedJSONPools(t)

	t.Run("direct_batch_over_8192", func(t *testing.T) {
		globalStagedTemplateJSONMapPool.mu.Lock()
		globalStagedTemplateJSONMapPool.free = nil
		globalStagedTemplateJSONMapPool.mu.Unlock()

		const n = stagedTemplateJSONMapPoolMaxEntries + 1
		ids, raws := makeW20BatchFixtures(n, 32, "big")
		var c sqlConn
		c.setStagedTemplateJSONBatch("tbl", ids, raws)
		if !c.stagedTemplateJSONTooLarge {
			t.Fatalf("expected stagedTemplateJSONTooLarge=true for n=%d", n)
		}
		c.resetStagedTemplateJSON()
		if c.stagedTemplateJSONTooLarge {
			t.Fatalf("expected stagedTemplateJSONTooLarge reset to false")
		}
		if got := len(snapshotGlobalMapPoolFree()); got != 0 {
			t.Fatalf("n=%d map must be dropped to GC, but pool has len=%d", n, got)
		}
	})

	t.Run("peak_over_8192_then_deleted_into_range", func(t *testing.T) {
		globalStagedTemplateJSONMapPool.mu.Lock()
		globalStagedTemplateJSONMapPool.free = nil
		globalStagedTemplateJSONMapPool.mu.Unlock()

		const n = stagedTemplateJSONMapPoolMaxEntries + 100
		ids, raws := makeW20BatchFixtures(n, 32, "shrink")
		var c sqlConn
		c.setStagedTemplateJSONBatch("tbl", ids, raws)
		if !c.stagedTemplateJSONTooLarge {
			t.Fatalf("expected stagedTemplateJSONTooLarge=true after n=%d insert", n)
		}
		// Delete enough rows to bring len(tbl) back into (64, 8192].
		for i := 0; i < 5000; i++ {
			deleteStagedTemplateJSON(c.stagedTemplateJSON, "tbl", ids[i])
		}
		if cur := len(c.stagedTemplateJSON["tbl"]); cur <= connStagedJSONMaxRetainedTableLen || cur > stagedTemplateJSONMapPoolMaxEntries {
			t.Fatalf("post-delete len=%d, want in (64, 8192]", cur)
		}
		c.resetStagedTemplateJSON()
		if got := len(snapshotGlobalMapPoolFree()); got != 0 {
			t.Fatalf("map that peaked > 8192 must be dropped to GC after deletes, pool len=%d", got)
		}

		// Subsequent normal-sized tx on the same conn must pool normally.
		ids256, raws256 := makeW20BatchFixtures(256, 32, "normal")
		c.setStagedTemplateJSONBatch("tbl", ids256, raws256)
		if c.stagedTemplateJSONTooLarge {
			t.Fatalf("expected stagedTemplateJSONTooLarge=false on subsequent n=256 tx")
		}
		c.resetStagedTemplateJSON()
		if got := len(snapshotGlobalMapPoolFree()); got != 1 {
			t.Fatalf("subsequent n=256 tx should pool map, got pool len=%d", got)
		}
	})

	t.Run("cumulative_two_batches_exceed_8192_then_deleted", func(t *testing.T) {
		globalStagedTemplateJSONMapPool.mu.Lock()
		globalStagedTemplateJSONMapPool.free = nil
		globalStagedTemplateJSONMapPool.mu.Unlock()

		idsA, rawsA := makeW20BatchFixtures(5000, 32, "a")
		idsB, rawsB := makeW20BatchFixtures(5000, 32, "b")
		var c sqlConn
		c.setStagedTemplateJSONBatch("tbl", idsA, rawsA)
		if c.stagedTemplateJSONTooLarge {
			t.Fatalf("first 5000 batch should not set tooLarge")
		}
		c.setStagedTemplateJSONBatch("tbl", idsB, rawsB)
		if !c.stagedTemplateJSONTooLarge {
			t.Fatalf("cumulative 10000 entries should set tooLarge=true")
		}
		for i := 0; i < 4000; i++ {
			deleteStagedTemplateJSON(c.stagedTemplateJSON, "tbl", idsB[i])
		}
		c.resetStagedTemplateJSON()
		if got := len(snapshotGlobalMapPoolFree()); got != 0 {
			t.Fatalf("cumulative >8192 map must be dropped to GC, pool len=%d", got)
		}
	})

	t.Run("duplicate_keys_with_n_over_8192", func(t *testing.T) {
		globalStagedTemplateJSONMapPool.mu.Lock()
		globalStagedTemplateJSONMapPool.free = nil
		globalStagedTemplateJSONMapPool.mu.Unlock()

		const n = stagedTemplateJSONMapPoolMaxEntries + 500
		ids := make([][]byte, n)
		raws := make([][]byte, n)
		for i := 0; i < n; i++ {
			ids[i] = []byte(fmt.Sprintf("dup_k%04d", i%200))
			raws[i] = []byte(`{"v":1}`)
		}
		var c sqlConn
		c.setStagedTemplateJSONBatch("tbl", ids, raws)
		if !c.stagedTemplateJSONTooLarge {
			t.Fatalf("batch with n=%d > 8192 must set tooLarge even with duplicate keys", n)
		}
		c.resetStagedTemplateJSON()
		if got := len(snapshotGlobalMapPoolFree()); got != 0 {
			t.Fatalf("pre-sized >8192 map with duplicate keys must be dropped to GC, pool len=%d", got)
		}
	})

	t.Run("single_row_loop_over_8192_then_deleted", func(t *testing.T) {
		globalStagedTemplateJSONMapPool.mu.Lock()
		globalStagedTemplateJSONMapPool.free = nil
		globalStagedTemplateJSONMapPool.mu.Unlock()

		var c sqlConn
		raw := []byte(`{"v":1}`)
		for i := 0; i <= stagedTemplateJSONMapPoolMaxEntries; i++ {
			c.setStagedTemplateJSON("tbl", []byte(fmt.Sprintf("s%05d", i)), raw)
		}
		if !c.stagedTemplateJSONTooLarge {
			t.Fatalf("single-row growth > 8192 must set tooLarge=true")
		}
		for i := 0; i < 8000; i++ {
			deleteStagedTemplateJSON(c.stagedTemplateJSON, "tbl", []byte(fmt.Sprintf("s%05d", i)))
		}
		c.resetStagedTemplateJSON()
		if got := len(snapshotGlobalMapPoolFree()); got != 0 {
			t.Fatalf("single-row >8192 map must be dropped to GC after deletes, pool len=%d", got)
		}
	})
}

func TestW20_StagedTemplateJSONMapPool_SavepointRollbackCommitAndDDLIsolation(t *testing.T) {
	t.Run("ddl_detach_does_not_clear_or_pool_map", func(t *testing.T) {
		isolateGlobalStagedJSONPools(t)

		const n = 256
		ids, raws := makeW20BatchFixtures(n, 64, "ddl")
		var c1 sqlConn
		c1.setStagedTemplateJSONBatch("t_ddl", ids, raws)
		detached := c1.stagedTemplateJSON
		detachedInnerPtr := mapPtr(detached["t_ddl"])

		c1.txDDLOps = []txDDLOp{{}}
		c1.clearActiveTxState(nil)
		if c1.stagedTemplateJSON != nil || c1.stagedTemplateJSONOversized || c1.stagedTemplateJSONTooLarge {
			t.Fatalf("after DDL detach: staged=%v oversized=%v tooLarge=%v",
				c1.stagedTemplateJSON != nil, c1.stagedTemplateJSONOversized, c1.stagedTemplateJSONTooLarge)
		}
		for _, m := range snapshotGlobalMapPoolFree() {
			if mapPtr(m) == detachedInnerPtr {
				t.Fatalf("DDL detach recycled active map into global pool")
			}
		}

		// Another connection runs multiple batches and resets; detached map must remain intact.
		var c2 sqlConn
		otherIDs, otherRaws := makeW20BatchFixtures(n, 64, "other")
		for r := 0; r < 5; r++ {
			c2.setStagedTemplateJSONBatch("t_other", otherIDs, otherRaws)
			c2.resetStagedTemplateJSON()
		}
		for i := 0; i < n; i++ {
			got, ok := lookupStagedTemplateJSON(detached, "t_ddl", ids[i])
			if !ok || !bytes.Equal(got, raws[i]) {
				t.Fatalf("detached row %d corrupted after other conn activity", i)
			}
		}
	})

	t.Run("close_resets_flags", func(t *testing.T) {
		var c sqlConn
		ids, raws := makeW20BatchFixtures(stagedTemplateJSONMapPoolMaxEntries+1, 16, "cls")
		c.setStagedTemplateJSONBatch("t_cls", ids, raws)
		if !c.stagedTemplateJSONTooLarge {
			t.Fatalf("expected tooLarge=true before Close")
		}
		if err := c.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if c.stagedTemplateJSONOversized || c.stagedTemplateJSONTooLarge || c.stagedTemplateJSONChunks != nil {
			t.Fatalf("Close did not reset staged flags: oversized=%v tooLarge=%v chunks=%v",
				c.stagedTemplateJSONOversized, c.stagedTemplateJSONTooLarge, c.stagedTemplateJSONChunks != nil)
		}
	})

	t.Run("sql_commit_rollback_savepoint_and_ddl_commit", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_, _, db := w9_1434_openNativeCOWDB(t)
		db.SetMaxOpenConns(1)
		db.SetMaxIdleConns(1)

		buildInsert := func(table string, start, count int, prefix string) string {
			var b strings.Builder
			fmt.Fprintf(&b, `INSERT INTO %s (id, val) VALUES `, table)
			for i := 0; i < count; i++ {
				if i > 0 {
					b.WriteByte(',')
				}
				fmt.Fprintf(&b, "(%d, '%s_%04d')", start+i, prefix, i)
			}
			return b.String()
		}

		sqlConnWrap, err := db.Conn(ctx)
		if err != nil {
			t.Fatalf("db.Conn: %v", err)
		}
		defer func() { _ = sqlConnWrap.Close() }()

		// 1. DDL + >64-row INSERT in the same transaction -> COMMIT.
		if _, err := sqlConnWrap.ExecContext(ctx, `BEGIN`); err != nil {
			t.Fatalf("BEGIN ddl: %v", err)
		}
		if _, err := sqlConnWrap.ExecContext(ctx, `CREATE TABLE w20_tbl (id BIGINT PRIMARY KEY, val TEXT)`); err != nil {
			t.Fatalf("CREATE TABLE: %v", err)
		}
		if _, err := sqlConnWrap.ExecContext(ctx, buildInsert("w20_tbl", 1, 100, "ddl")); err != nil {
			t.Fatalf("INSERT ddl: %v", err)
		}
		if _, err := sqlConnWrap.ExecContext(ctx, `COMMIT`); err != nil {
			t.Fatalf("COMMIT ddl: %v", err)
		}
		var cnt int64
		if err := sqlConnWrap.QueryRowContext(ctx, `SELECT COUNT(*) FROM w20_tbl`).Scan(&cnt); err != nil {
			t.Fatalf("SELECT COUNT after ddl commit: %v", err)
		}
		if cnt != 100 {
			t.Fatalf("COUNT after DDL commit = %d, want 100", cnt)
		}

		// 2. SAVEPOINT / ROLLBACK TO SAVEPOINT / COMMIT with >64-row batches.
		if _, err := sqlConnWrap.ExecContext(ctx, `BEGIN`); err != nil {
			t.Fatalf("BEGIN sp: %v", err)
		}
		if _, err := sqlConnWrap.ExecContext(ctx, buildInsert("w20_tbl", 1001, 120, "keep")); err != nil {
			t.Fatalf("INSERT keep: %v", err)
		}
		if _, err := sqlConnWrap.ExecContext(ctx, `SAVEPOINT s1`); err != nil {
			t.Fatalf("SAVEPOINT: %v", err)
		}
		if _, err := sqlConnWrap.ExecContext(ctx, buildInsert("w20_tbl", 2001, 120, "drop")); err != nil {
			t.Fatalf("INSERT drop: %v", err)
		}
		if _, err := sqlConnWrap.ExecContext(ctx, `ROLLBACK TO SAVEPOINT s1`); err != nil {
			t.Fatalf("ROLLBACK TO SAVEPOINT: %v", err)
		}
		if err := sqlConnWrap.QueryRowContext(ctx, `SELECT COUNT(*) FROM w20_tbl`).Scan(&cnt); err != nil {
			t.Fatalf("SELECT COUNT in sp tx: %v", err)
		}
		if cnt != 220 {
			t.Fatalf("in-tx COUNT after savepoint rollback = %d, want 220", cnt)
		}
		if _, err := sqlConnWrap.ExecContext(ctx, `COMMIT`); err != nil {
			t.Fatalf("COMMIT sp: %v", err)
		}

		// 3. Full ROLLBACK of >64-row batch must not bleed into next tx.
		if _, err := sqlConnWrap.ExecContext(ctx, `BEGIN`); err != nil {
			t.Fatalf("BEGIN rb: %v", err)
		}
		if _, err := sqlConnWrap.ExecContext(ctx, buildInsert("w20_tbl", 3001, 150, "aborted")); err != nil {
			t.Fatalf("INSERT aborted: %v", err)
		}
		if _, err := sqlConnWrap.ExecContext(ctx, `ROLLBACK`); err != nil {
			t.Fatalf("ROLLBACK: %v", err)
		}
		if err := sqlConnWrap.QueryRowContext(ctx, `SELECT COUNT(*) FROM w20_tbl`).Scan(&cnt); err != nil {
			t.Fatalf("SELECT COUNT after rollback: %v", err)
		}
		if cnt != 220 {
			t.Fatalf("COUNT after full rollback = %d, want 220", cnt)
		}
	})
}

func TestW20_StagedTemplateJSONMapPool_ConcurrentRace(t *testing.T) {
	const workers = 8
	const iters = 48

	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			ids64, raws64 := makeW20BatchFixtures(64, 48, fmt.Sprintf("s%d", id))
			ids256, raws256 := makeW20BatchFixtures(256, 64, fmt.Sprintf("m%d", id))
			ids1024, raws1024 := makeW20BatchFixtures(1024, 64, fmt.Sprintf("l%d", id))
			idsBig, rawsBig := makeW20BatchFixtures(stagedTemplateJSONMapPoolMaxEntries+10, 16, fmt.Sprintf("x%d", id))

			var c sqlConn
			for i := 0; i < iters; i++ {
				var ids, raws [][]byte
				switch i % 8 {
				case 0:
					ids, raws = ids64, raws64
				case 7:
					ids, raws = idsBig, rawsBig
				case 3, 6:
					ids, raws = ids1024, raws1024
				default:
					ids, raws = ids256, raws256
				}
				c.setStagedTemplateJSONBatch("tbl", ids, raws)
				var snap map[string]map[string][]byte
				if i%5 == 0 {
					snap = cloneStagedTemplateJSON(c.stagedTemplateJSON)
				}
				for j := 0; j < len(ids); j += 17 {
					got, ok := lookupStagedTemplateJSON(c.stagedTemplateJSON, "tbl", ids[j])
					if !ok || !bytes.Equal(got, raws[j]) {
						errCh <- fmt.Errorf("worker %d iter %d row %d corrupted", id, i, j)
						return
					}
				}
				c.resetStagedTemplateJSON()
				if snap != nil {
					for j := 0; j < len(ids); j += 17 {
						got, ok := lookupStagedTemplateJSON(snap, "tbl", ids[j])
						if !ok || !bytes.Equal(got, raws[j]) {
							errCh <- fmt.Errorf("worker %d iter %d snap row %d corrupted", id, i, j)
							return
						}
					}
				}
			}
			_ = c.Close()
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	if n := len(snapshotGlobalMapPoolFree()); n > stagedTemplateJSONMapPoolMaxMaps {
		t.Fatalf("global map pool exceeded cap: %d > %d", n, stagedTemplateJSONMapPoolMaxMaps)
	}
}

func benchmarkW20SetStagedTemplateJSONBatchPeriodicGC(b *testing.B, n int) {
	ids, raws := makeW20BatchFixtures(n, 160, "bench")
	const gcEvery = 32
	b.Run("Pooled", func(b *testing.B) {
		var c sqlConn
		// Warm both pools once before measurement.
		c.setStagedTemplateJSONBatch("tbl", ids, raws)
		c.resetStagedTemplateJSON()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if i > 0 && i%gcEvery == 0 {
				b.StopTimer()
				runtime.GC()
				b.StartTimer()
			}
			c.setStagedTemplateJSONBatch("tbl", ids, raws)
			c.resetStagedTemplateJSON()
		}
	})
	b.Run("Unpooled", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if i > 0 && i%gcEvery == 0 {
				b.StopTimer()
				runtime.GC()
				b.StartTimer()
			}
			var m map[string]map[string][]byte
			setStagedTemplateJSONBatch(&m, "tbl", ids, raws)
		}
	})
}

func BenchmarkW20_SetStagedTemplateJSONBatch_PeriodicGC_1024(b *testing.B) {
	benchmarkW20SetStagedTemplateJSONBatchPeriodicGC(b, 1024)
}

func BenchmarkW20_SetStagedTemplateJSONBatch_PeriodicGC_4096(b *testing.B) {
	benchmarkW20SetStagedTemplateJSONBatchPeriodicGC(b, 4096)
}
