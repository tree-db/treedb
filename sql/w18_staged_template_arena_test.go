package sql

import (
	"bytes"
	"context"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"
)

func makeW18BatchFixtures(n, payloadBytes int, tag string) ([][]byte, [][]byte) {
	ids := make([][]byte, n)
	raws := make([][]byte, n)
	pad := strings.Repeat("p", payloadBytes)
	for i := 0; i < n; i++ {
		ids[i] = []byte(fmt.Sprintf("%s_k%06d", tag, i))
		raws[i] = []byte(fmt.Sprintf(`{"id":%d,"tag":"%s","payload":"%s"}`, i, tag, pad))
	}
	return ids, raws
}

func snapshotGlobalChunkPoolFree() [][]byte {
	globalStagedTemplateJSONChunkPool.mu.Lock()
	defer globalStagedTemplateJSONChunkPool.mu.Unlock()
	out := make([][]byte, len(globalStagedTemplateJSONChunkPool.free))
	copy(out, globalStagedTemplateJSONChunkPool.free)
	return out
}

func chunkPtr(b []byte) uintptr {
	if len(b) == 0 {
		return 0
	}
	return uintptr(unsafe.Pointer(&b[0]))
}

func TestW18_StagedTemplateJSONChunkPool_ReuseAcrossTxsAndGC(t *testing.T) {
	if stagedTemplateJSONChunkPoolMaxBytes != 16<<20 {
		t.Fatalf("stagedTemplateJSONChunkPoolMaxBytes = %d, want %d", stagedTemplateJSONChunkPoolMaxBytes, 16<<20)
	}
	if stagedTemplateJSONChunkPoolMaxChunks != 256 {
		t.Fatalf("stagedTemplateJSONChunkPoolMaxChunks = %d, want 256", stagedTemplateJSONChunkPoolMaxChunks)
	}

	// Drain global pool into a local snapshot so we observe exact pointers cleanly
	// and restore afterward.
	globalStagedTemplateJSONChunkPool.mu.Lock()
	savedFree := globalStagedTemplateJSONChunkPool.free
	globalStagedTemplateJSONChunkPool.free = nil
	globalStagedTemplateJSONChunkPool.mu.Unlock()
	t.Cleanup(func() {
		globalStagedTemplateJSONChunkPool.mu.Lock()
		globalStagedTemplateJSONChunkPool.free = savedFree
		globalStagedTemplateJSONChunkPool.mu.Unlock()
	})

	for _, n := range []int{256, 4096} {
		t.Run(fmt.Sprintf("n=%d", n), func(t *testing.T) {
			globalStagedTemplateJSONChunkPool.mu.Lock()
			globalStagedTemplateJSONChunkPool.free = nil
			globalStagedTemplateJSONChunkPool.mu.Unlock()

			ids1, raws1 := makeW18BatchFixtures(n, 96, "tx1")
			ids2, raws2 := makeW18BatchFixtures(n, 96, "tx2")

			var c sqlConn
			// First tx warms the pool.
			c.setStagedTemplateJSONBatch("tbl", ids1, raws1)
			if !c.stagedTemplateJSONOversized {
				t.Fatalf("expected stagedTemplateJSONOversized=true for n=%d", n)
			}
			wantChunks := len(c.stagedTemplateJSONChunks)
			if wantChunks < 2 {
				t.Fatalf("expected at least 2 pooled chunks (keys + values) for n=%d, got %d", n, wantChunks)
			}
			warmPtrs := make(map[uintptr]struct{}, wantChunks)
			for i, ch := range c.stagedTemplateJSONChunks {
				if len(ch) != stagedTemplateJSONChunkMaxBytes || cap(ch) != stagedTemplateJSONChunkMaxBytes {
					t.Fatalf("chunk[%d] len=%d cap=%d, want %d", i, len(ch), cap(ch), stagedTemplateJSONChunkMaxBytes)
				}
				warmPtrs[chunkPtr(ch)] = struct{}{}
			}
			// Reset must recycle chunks BEFORE the oversized early return.
			c.resetStagedTemplateJSON()
			if c.stagedTemplateJSON != nil || c.stagedTemplateJSONChunks != nil || c.stagedTemplateJSONReuse != nil {
				t.Fatalf("after reset: staged=%v chunks=%v reuse=%v, want all nil",
					c.stagedTemplateJSON != nil, c.stagedTemplateJSONChunks != nil, c.stagedTemplateJSONReuse != nil)
			}
			if c.stagedTemplateJSONOversized {
				t.Fatalf("expected stagedTemplateJSONOversized=false after reset")
			}

			freeAfterReset := snapshotGlobalChunkPoolFree()
			if len(freeAfterReset) != wantChunks {
				t.Fatalf("free pool len=%d after reset, want %d (must recycle before oversized early return)",
					len(freeAfterReset), wantChunks)
			}

			// Force GC twice; strong freelist must survive GC intact.
			runtime.GC()
			runtime.GC()
			freeAfterGC := snapshotGlobalChunkPoolFree()
			if len(freeAfterGC) != wantChunks {
				t.Fatalf("free pool len=%d after GC, want %d", len(freeAfterGC), wantChunks)
			}
			for _, ch := range freeAfterGC {
				if _, ok := warmPtrs[chunkPtr(ch)]; !ok {
					t.Fatalf("chunk pointer changed across GC")
				}
			}

			// Second tx must reuse the exact same pooled chunks with zero cross-tx bleed.
			c.setStagedTemplateJSONBatch("tbl", ids2, raws2)
			if len(c.stagedTemplateJSONChunks) != wantChunks {
				t.Fatalf("tx2 chunk count=%d, want %d", len(c.stagedTemplateJSONChunks), wantChunks)
			}
			for i, ch := range c.stagedTemplateJSONChunks {
				if _, ok := warmPtrs[chunkPtr(ch)]; !ok {
					t.Fatalf("tx2 chunk[%d] was freshly allocated instead of reused from pool", i)
				}
			}
			if _, ok := lookupStagedTemplateJSON(c.stagedTemplateJSON, "tbl", ids1[0]); ok {
				t.Fatalf("cross-tx bleed: tx2 saw tx1 key %q", ids1[0])
			}
			for i := 0; i < n; i++ {
				got, ok := lookupStagedTemplateJSON(c.stagedTemplateJSON, "tbl", ids2[i])
				if !ok || !bytes.Equal(got, raws2[i]) {
					t.Fatalf("tx2 row %d lookup=(%q, %v), want (%q, true)", i, got, ok, raws2[i])
				}
				if cap(got) != len(got) {
					t.Fatalf("tx2 row %d not cap-clamped: len=%d cap=%d", i, len(got), cap(got))
				}
			}
			c.resetStagedTemplateJSON()

			// Steady-state bytes allocated per op must not include fresh 64 KiB chunks.
			var mBefore, mAfter runtime.MemStats
			const iters = 20
			runtime.GC()
			runtime.ReadMemStats(&mBefore)
			for i := 0; i < iters; i++ {
				c.setStagedTemplateJSONBatch("tbl", ids2, raws2)
				c.resetStagedTemplateJSON()
			}
			runtime.ReadMemStats(&mAfter)
			totalChunkBytes := uint64(wantChunks * stagedTemplateJSONChunkMaxBytes)
			bytesPerOp := float64(mAfter.TotalAlloc-mBefore.TotalAlloc) / float64(iters)
			// With pooling, per-op allocations are only the Go map + tiny slice headers,
			// strictly smaller than the 64 KiB chunks that were previously allocated fresh.
			if bytesPerOp >= float64(totalChunkBytes) {
				t.Fatalf("pooled n=%d bytes/op=%.0f, expected < chunk bytes %.0f", n, bytesPerOp, float64(totalChunkBytes))
			}
			t.Logf("n=%d chunks=%d chunkBytes=%d steadyBytesPerOp=%.0f", n, wantChunks, totalChunkBytes, bytesPerOp)
		})
	}
}

func TestW18_StagedTemplateJSONChunkPool_GlobalCapAndOverflow(t *testing.T) {
	var p stagedTemplateJSONChunkPool
	const extra = 32
	const total = stagedTemplateJSONChunkPoolMaxChunks + extra

	held := make([][]byte, total)
	seen := make(map[uintptr]struct{}, total)
	for i := 0; i < total; i++ {
		ch := p.get()
		if len(ch) != stagedTemplateJSONChunkMaxBytes || cap(ch) != stagedTemplateJSONChunkMaxBytes {
			t.Fatalf("chunk[%d] len=%d cap=%d, want %d", i, len(ch), cap(ch), stagedTemplateJSONChunkMaxBytes)
		}
		ptr := chunkPtr(ch)
		if _, dup := seen[ptr]; dup {
			t.Fatalf("duplicate live chunk pointer at index %d", i)
		}
		seen[ptr] = struct{}{}
		held[i] = ch
	}

	// Include an odd-sized slice to ensure putAll ignores non-64 KiB chunks.
	bad := make([]byte, 1024)
	p.putAll([][]byte{bad})
	p.mu.Lock()
	if len(p.free) != 0 {
		p.mu.Unlock()
		t.Fatalf("putAll accepted non-64 KiB chunk")
	}
	p.mu.Unlock()

	p.putAll(held)

	p.mu.Lock()
	freeLen := len(p.free)
	p.mu.Unlock()
	if freeLen != stagedTemplateJSONChunkPoolMaxChunks {
		t.Fatalf("strong freelist len=%d, want exact cap %d (16 MiB)", freeLen, stagedTemplateJSONChunkPoolMaxChunks)
	}

	runtime.GC()
	p.mu.Lock()
	freeLenAfterGC := len(p.free)
	p.mu.Unlock()
	if freeLenAfterGC != stagedTemplateJSONChunkPoolMaxChunks {
		t.Fatalf("strong freelist len after GC=%d, want %d", freeLenAfterGC, stagedTemplateJSONChunkPoolMaxChunks)
	}

	// Re-acquire all total chunks; none may alias each other and all must be valid 64 KiB slices.
	reheld := make([][]byte, total)
	seen2 := make(map[uintptr]struct{}, total)
	for i := 0; i < total; i++ {
		ch := p.get()
		if len(ch) != stagedTemplateJSONChunkMaxBytes || cap(ch) != stagedTemplateJSONChunkMaxBytes {
			t.Fatalf("reheld[%d] len=%d cap=%d, want %d", i, len(ch), cap(ch), stagedTemplateJSONChunkMaxBytes)
		}
		ptr := chunkPtr(ch)
		if _, dup := seen2[ptr]; dup {
			t.Fatalf("duplicate live reheld chunk pointer at index %d", i)
		}
		seen2[ptr] = struct{}{}
		reheld[i] = ch
	}
	p.putAll(reheld)
	p.mu.Lock()
	finalLen := len(p.free)
	p.mu.Unlock()
	if finalLen != stagedTemplateJSONChunkPoolMaxChunks {
		t.Fatalf("final strong freelist len=%d, want %d", finalLen, stagedTemplateJSONChunkPoolMaxChunks)
	}
}

func TestW18_StagedTemplateJSONChunkPool_DDLDetachSavepointAndDirectCopyIsolation(t *testing.T) {
	// 1. DDL detach branch in clearActiveTxState MUST NOT recycle chunks.
	t.Run("ddl_detach_does_not_recycle", func(t *testing.T) {
		globalStagedTemplateJSONChunkPool.mu.Lock()
		savedFree := globalStagedTemplateJSONChunkPool.free
		globalStagedTemplateJSONChunkPool.free = nil
		globalStagedTemplateJSONChunkPool.mu.Unlock()
		t.Cleanup(func() {
			globalStagedTemplateJSONChunkPool.mu.Lock()
			globalStagedTemplateJSONChunkPool.free = savedFree
			globalStagedTemplateJSONChunkPool.mu.Unlock()
		})

		const n = 256
		ids, raws := makeW18BatchFixtures(n, 128, "ddl")
		var c1 sqlConn
		c1.setStagedTemplateJSONBatch("t_ddl", ids, raws)
		detachedMap := c1.stagedTemplateJSON
		detachedPtrs := make(map[uintptr]struct{}, len(c1.stagedTemplateJSONChunks))
		for _, ch := range c1.stagedTemplateJSONChunks {
			detachedPtrs[chunkPtr(ch)] = struct{}{}
		}
		// Enter the DDL detach branch in clearActiveTxState safely (activeTx == nil, tx == nil, len(txDDLOps) > 0).
		c1.txDDLOps = []txDDLOp{{}}
		c1.clearActiveTxState(nil)
		if c1.stagedTemplateJSON != nil || c1.stagedTemplateJSONChunks != nil || c1.stagedTemplateJSONOversized {
			t.Fatalf("after DDL detach: staged=%v chunks=%v oversized=%v",
				c1.stagedTemplateJSON != nil, c1.stagedTemplateJSONChunks != nil, c1.stagedTemplateJSONOversized)
		}
		for _, ch := range snapshotGlobalChunkPoolFree() {
			if _, leaked := detachedPtrs[chunkPtr(ch)]; leaked {
				t.Fatalf("DDL detach recycled chunk back into global pool")
			}
		}

		// Another conn runs multiple batches and resets; detached map must remain untouched.
		var c2 sqlConn
		otherIDs, otherRaws := makeW18BatchFixtures(n, 128, "other")
		for r := 0; r < 5; r++ {
			c2.setStagedTemplateJSONBatch("t_other", otherIDs, otherRaws)
			c2.resetStagedTemplateJSON()
		}
		for i := 0; i < n; i++ {
			got, ok := lookupStagedTemplateJSON(detachedMap, "t_ddl", ids[i])
			if !ok || !bytes.Equal(got, raws[i]) {
				t.Fatalf("detached row %d corrupted after other conn activity", i)
			}
		}
	})

	// 2. Savepoint/clone deep-copy isolation across pooled chunk reset & overwrite.
	t.Run("clone_isolation", func(t *testing.T) {
		const n = 256
		ids, raws := makeW18BatchFixtures(n, 128, "sp")
		var c sqlConn
		c.setStagedTemplateJSONBatch("t_sp", ids, raws)
		snap := cloneStagedTemplateJSON(c.stagedTemplateJSON)
		c.resetStagedTemplateJSON()

		// Overwrite recycled chunks via a completely different batch.
		overIDs, overRaws := makeW18BatchFixtures(n, 128, "OVR")
		c.setStagedTemplateJSONBatch("t_sp", overIDs, overRaws)
		c.resetStagedTemplateJSON()

		for i := 0; i < n; i++ {
			got, ok := lookupStagedTemplateJSON(snap, "t_sp", ids[i])
			if !ok || !bytes.Equal(got, raws[i]) {
				t.Fatalf("cloned snapshot row %d corrupted after pool reuse: got (%q, %v)", i, got, ok)
			}
		}
	})

	// 3. > 32 KiB oversized entry gets an exact independent copy outside pooled chunks.
	t.Run("oversized_direct_copy_and_boundaries", func(t *testing.T) {
		const n = 80
		ids, raws := makeW18BatchFixtures(n, 64, "mix")
		bigVal := bytes.Repeat([]byte("B"), stagedTemplateJSONDirectMinBytes+257)
		bigKey := bytes.Repeat([]byte("K"), stagedTemplateJSONDirectMinBytes+19)
		ids[10] = bigKey
		raws[10] = bigVal
		ids[11] = []byte{}
		raws[12] = nil

		var c sqlConn
		c.setStagedTemplateJSONBatch("t_mix", ids, raws)
		gotBig, ok := lookupStagedTemplateJSON(c.stagedTemplateJSON, "t_mix", bigKey)
		if !ok || !bytes.Equal(gotBig, bigVal) {
			t.Fatalf("oversized entry mismatch: ok=%v len=%d want=%d", ok, len(gotBig), len(bigVal))
		}
		if cap(gotBig) != len(gotBig) {
			t.Fatalf("oversized entry not exact copy: len=%d cap=%d", len(gotBig), cap(gotBig))
		}
		gotBigPtr := chunkPtr(gotBig)
		for i, ch := range c.stagedTemplateJSONChunks {
			lo := chunkPtr(ch)
			hi := lo + uintptr(len(ch))
			if gotBigPtr >= lo && gotBigPtr < hi {
				t.Fatalf("oversized entry unexpectedly points inside pooled chunk[%d]", i)
			}
		}
		// Mutate caller buffers; stored map must be unaffected.
		bigVal[0] = 'X'
		bigKey[0] = 'Y'
		wantBigKey := bytes.Repeat([]byte("K"), stagedTemplateJSONDirectMinBytes+19)
		wantBigVal := bytes.Repeat([]byte("B"), stagedTemplateJSONDirectMinBytes+257)
		gotBig2, ok2 := lookupStagedTemplateJSON(c.stagedTemplateJSON, "t_mix", wantBigKey)
		if !ok2 || !bytes.Equal(gotBig2, wantBigVal) {
			t.Fatalf("oversized entry aliased caller buffer")
		}
		if gotEmptyKey, ok := lookupStagedTemplateJSON(c.stagedTemplateJSON, "t_mix", nil); !ok || !bytes.Equal(gotEmptyKey, raws[11]) {
			t.Fatalf("empty key lookup failed: (%q, %v)", gotEmptyKey, ok)
		}
		if gotNilVal, ok := lookupStagedTemplateJSON(c.stagedTemplateJSON, "t_mix", ids[12]); !ok || gotNilVal != nil {
			t.Fatalf("nil value lookup = (%q, %v), want (nil, true)", gotNilVal, ok)
		}

		// Close must clear stagedTemplateJSONChunks cleanly.
		if err := c.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if c.stagedTemplateJSONChunks != nil {
			t.Fatalf("expected stagedTemplateJSONChunks == nil after Close")
		}

		// n == 64 boundary must stay on small slab path (no pooled chunks).
		ids64, raws64 := makeW18BatchFixtures(connStagedJSONMaxRetainedTableLen, 64, "b64")
		var c64 sqlConn
		c64.setStagedTemplateJSONBatch("t64", ids64, raws64)
		if len(c64.stagedTemplateJSONChunks) != 0 {
			t.Fatalf("n=64 should not acquire pooled chunks, got %d", len(c64.stagedTemplateJSONChunks))
		}
		c64.resetStagedTemplateJSON()

		// n == 65 boundary must use pooled chunks and set oversized flag.
		ids65, raws65 := makeW18BatchFixtures(connStagedJSONMaxRetainedTableLen+1, 64, "b65")
		c64.setStagedTemplateJSONBatch("t65", ids65, raws65)
		if len(c64.stagedTemplateJSONChunks) == 0 || !c64.stagedTemplateJSONOversized {
			t.Fatalf("n=65 chunks=%d oversized=%v, want >0 and true",
				len(c64.stagedTemplateJSONChunks), c64.stagedTemplateJSONOversized)
		}
		c64.resetStagedTemplateJSON()
	})

	// 4. End-to-end SQL SAVEPOINT / ROLLBACK TO SAVEPOINT with >64-row INSERT.
	t.Run("sql_savepoint_rollback_large_batch", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_, _, db := w9_1434_openNativeCOWDB(t)
		db.SetMaxOpenConns(1)
		db.SetMaxIdleConns(1)

		if _, err := db.ExecContext(ctx, `CREATE TABLE w18_sp (id BIGINT PRIMARY KEY, val TEXT)`); err != nil {
			t.Fatalf("CREATE TABLE: %v", err)
		}
		buildInsert := func(start, count int, prefix string) string {
			var b strings.Builder
			b.WriteString(`INSERT INTO w18_sp (id, val) VALUES `)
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

		if _, err := sqlConnWrap.ExecContext(ctx, `BEGIN`); err != nil {
			t.Fatalf("BEGIN: %v", err)
		}
		if _, err := sqlConnWrap.ExecContext(ctx, buildInsert(1, 100, "keep")); err != nil {
			t.Fatalf("INSERT keep: %v", err)
		}
		if _, err := sqlConnWrap.ExecContext(ctx, `SAVEPOINT s1`); err != nil {
			t.Fatalf("SAVEPOINT: %v", err)
		}
		if _, err := sqlConnWrap.ExecContext(ctx, buildInsert(1001, 100, "drop")); err != nil {
			t.Fatalf("INSERT drop: %v", err)
		}
		if _, err := sqlConnWrap.ExecContext(ctx, `ROLLBACK TO SAVEPOINT s1`); err != nil {
			t.Fatalf("ROLLBACK TO SAVEPOINT: %v", err)
		}
		var cnt int64
		if err := sqlConnWrap.QueryRowContext(ctx, `SELECT COUNT(*) FROM w18_sp`).Scan(&cnt); err != nil {
			t.Fatalf("SELECT COUNT in tx: %v", err)
		}
		if cnt != 100 {
			t.Fatalf("in-tx COUNT after rollback to savepoint = %d, want 100", cnt)
		}
		if _, err := sqlConnWrap.ExecContext(ctx, `COMMIT`); err != nil {
			t.Fatalf("COMMIT: %v", err)
		}
		if err := sqlConnWrap.QueryRowContext(ctx, `SELECT COUNT(*) FROM w18_sp`).Scan(&cnt); err != nil {
			t.Fatalf("SELECT COUNT after commit: %v", err)
		}
		if cnt != 100 {
			t.Fatalf("post-commit COUNT = %d, want 100", cnt)
		}
	})
}

func TestW18_StagedTemplateJSONChunkPool_ConcurrentRace(t *testing.T) {
	const workers = 8
	const iters = 64

	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			ids256, raws256 := makeW18BatchFixtures(256, 128, fmt.Sprintf("w%d", id))
			ids512, raws512 := makeW18BatchFixtures(512, 192, fmt.Sprintf("W%d", id))
			var c sqlConn
			for i := 0; i < iters; i++ {
				ids, raws := ids256, raws256
				if i%7 == 0 {
					ids, raws = ids512, raws512
				}
				c.setStagedTemplateJSONBatch("tbl", ids, raws)
				var snap map[string]map[string][]byte
				if i%5 == 0 {
					snap = cloneStagedTemplateJSON(c.stagedTemplateJSON)
				}
				for j := 0; j < len(ids); j++ {
					got, ok := lookupStagedTemplateJSON(c.stagedTemplateJSON, "tbl", ids[j])
					if !ok || !bytes.Equal(got, raws[j]) {
						errCh <- fmt.Errorf("worker %d iter %d row %d corrupted", id, i, j)
						return
					}
				}
				c.resetStagedTemplateJSON()
				if snap != nil {
					for j := 0; j < len(ids); j++ {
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
	if n := len(snapshotGlobalChunkPoolFree()); n > stagedTemplateJSONChunkPoolMaxChunks {
		t.Fatalf("global pool exceeded cap: %d > %d", n, stagedTemplateJSONChunkPoolMaxChunks)
	}
}

func benchmarkW18SetStagedTemplateJSONBatch(b *testing.B, n int) {
	ids, raws := makeW18BatchFixtures(n, 160, "bench")
	b.Run("Pooled", func(b *testing.B) {
		var c sqlConn
		// Warm pool once before measurement.
		c.setStagedTemplateJSONBatch("tbl", ids, raws)
		c.resetStagedTemplateJSON()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			c.setStagedTemplateJSONBatch("tbl", ids, raws)
			c.resetStagedTemplateJSON()
		}
	})
	b.Run("Unpooled", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var m map[string]map[string][]byte
			setStagedTemplateJSONBatch(&m, "tbl", ids, raws)
		}
	})
}

func BenchmarkW18_SetStagedTemplateJSONBatch_1024(b *testing.B) {
	benchmarkW18SetStagedTemplateJSONBatch(b, 1024)
}

func BenchmarkW18_SetStagedTemplateJSONBatch_4096(b *testing.B) {
	benchmarkW18SetStagedTemplateJSONBatch(b, 4096)
}
