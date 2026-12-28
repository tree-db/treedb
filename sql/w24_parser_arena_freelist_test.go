package sql

import (
	"context"
	"database/sql/driver"
	"fmt"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"

	"treedb.dev/query"
)

func TestW24_ParserLitArenaSurvivesGC(t *testing.T) {
	drainParserLitArenaFreelist()
	defer drainParserLitArenaFreelist()

	q := buildW22SelectInQuery("w24_gc_accounts", makeW22IDRange(20000, 60), "FOR UPDATE")
	if len(q) < ephemeralLargeLiteralSQLMinLen || len(q) >= 512 {
		t.Fatalf("60-ID query len=%d, want in [%d, 512)", len(q), ephemeralLargeLiteralSQLMinLen)
	}

	warmed := acquireParserLitArena()
	stmt, err := parseSQLWithLitArena(q, true, warmed)
	if err != nil || stmt == nil {
		warmed.release()
		t.Fatalf("parseSQLWithLitArena: stmt=%v err=%v", stmt, err)
	}
	exprSlab := warmed.allocExprSlab(8)
	if len(exprSlab) != 8 {
		warmed.release()
		t.Fatalf("allocExprSlab(8) len=%d, want 8", len(exprSlab))
	}
	rows, rowIdx := warmed.allocRowSlice()
	if rowIdx < 0 {
		warmed.release()
		t.Fatalf("allocRowSlice returned invalid slot %d", rowIdx)
	}
	rows = append(rows, exprSlab)
	warmed.retainRowSlice(rowIdx, rows)
	vals := warmed.allocQueryValues(60)
	if len(vals) != 60 {
		warmed.release()
		t.Fatalf("allocQueryValues(60) len=%d, want 60", len(vals))
	}

	if len(warmed.chunks) == 0 || len(warmed.exprChunks) == 0 || len(warmed.rowSlices) == 0 ||
		len(warmed.inExprLists) == 0 || len(warmed.inValSlices) == 0 {
		warmed.release()
		t.Fatalf("expected all 5 arena pools populated: chunks=%d exprChunks=%d rowSlices=%d inExprLists=%d inValSlices=%d",
			len(warmed.chunks), len(warmed.exprChunks), len(warmed.rowSlices),
			len(warmed.inExprLists), len(warmed.inValSlices))
	}

	chunk0Ptr := &warmed.chunks[0][:1][0]
	expr0Ptr := &warmed.exprChunks[0][:1][0]
	row0Ptr := &warmed.rowSlices[0][:1][0]
	inExpr0Ptr := &warmed.inExprLists[0][:1][0]
	inVal0Ptr := &warmed.inValSlices[0][:1][0]

	warmed.release()

	// Multiple GC cycles must NOT drain parserLitArenaFreelist.
	runtime.GC()
	runtime.GC()

	reacquired := acquireParserLitArena()
	defer reacquired.release()

	if reacquired != warmed {
		t.Fatalf("expected same warmed *parserLitArena after runtime.GC(); got %p, want %p", reacquired, warmed)
	}
	if reacquired.cur != 0 || reacquired.exprCur != 0 || reacquired.rowSliceCur != 0 ||
		reacquired.inExprListCur != 0 || reacquired.inValSliceCur != 0 {
		t.Fatalf("reacquired arena cursors not reset: cur=%d exprCur=%d rowSliceCur=%d inExprListCur=%d inValSliceCur=%d",
			reacquired.cur, reacquired.exprCur, reacquired.rowSliceCur,
			reacquired.inExprListCur, reacquired.inValSliceCur)
	}
	if &reacquired.chunks[0][:1][0] != chunk0Ptr {
		t.Fatalf("chunks[0] backing array changed across runtime.GC()")
	}
	if &reacquired.exprChunks[0][:1][0] != expr0Ptr {
		t.Fatalf("exprChunks[0] backing array changed across runtime.GC()")
	}
	if &reacquired.rowSlices[0][:1][0] != row0Ptr {
		t.Fatalf("rowSlices[0] backing array changed across runtime.GC()")
	}
	if &reacquired.inExprLists[0][:1][0] != inExpr0Ptr {
		t.Fatalf("inExprLists[0] backing array changed across runtime.GC()")
	}
	if &reacquired.inValSlices[0][:1][0] != inVal0Ptr {
		t.Fatalf("inValSlices[0] backing array changed across runtime.GC()")
	}

	// Re-using the post-GC arena must reuse the exact same backing slices with zero cold re-allocations.
	stmt2, err := parseSQLWithLitArena(q, true, reacquired)
	if err != nil || stmt2 == nil {
		t.Fatalf("post-GC parseSQLWithLitArena: stmt=%v err=%v", stmt2, err)
	}
	_ = reacquired.allocExprSlab(8)
	_, _ = reacquired.allocRowSlice()
	vals2 := reacquired.allocQueryValues(60)
	if len(vals2) != 60 {
		t.Fatalf("post-GC allocQueryValues(60) len=%d, want 60", len(vals2))
	}
	if &reacquired.chunks[0][:1][0] != chunk0Ptr {
		t.Fatalf("chunks[0] reallocated on post-GC reuse")
	}
	if &reacquired.exprChunks[0][:1][0] != expr0Ptr {
		t.Fatalf("exprChunks[0] reallocated on post-GC reuse")
	}
	if &reacquired.rowSlices[0][:1][0] != row0Ptr {
		t.Fatalf("rowSlices[0] reallocated on post-GC reuse")
	}
	if &reacquired.inExprLists[0][:1][0] != inExpr0Ptr {
		t.Fatalf("inExprLists[0] reallocated on post-GC reuse")
	}
	if &reacquired.inValSlices[0][:1][0] != inVal0Ptr || &vals2[0] != inVal0Ptr {
		t.Fatalf("inValSlices[0] reallocated on post-GC reuse")
	}
}

func TestW24_ParserLitArenaFreelistCapAndLIFO(t *testing.T) {
	drainParserLitArenaFreelist()
	defer drainParserLitArenaFreelist()

	const total = parserLitArenaFreelistMax + 8
	arenas := make([]*parserLitArena, total)
	seen := make(map[*parserLitArena]int, total)
	for i := 0; i < total; i++ {
		a := acquireParserLitArena()
		if prev, dup := seen[a]; dup {
			t.Fatalf("acquire %d returned duplicate arena from index %d", i, prev)
		}
		seen[a] = i
		arenas[i] = a
	}

	// Release all 24 arenas; only the first parserLitArenaFreelistMax (16) are retained,
	// and the remaining 8 overflow cleanly to GC.
	for i := 0; i < total; i++ {
		arenas[i].release()
	}

	parserLitArenaFreelist.mu.Lock()
	gotN := parserLitArenaFreelist.n
	parserLitArenaFreelist.mu.Unlock()
	if gotN != parserLitArenaFreelistMax {
		t.Fatalf("freelist len after %d releases = %d, want cap %d", total, gotN, parserLitArenaFreelistMax)
	}

	// Pop all retained arenas and verify strict LIFO order of indices [15..0].
	for i := parserLitArenaFreelistMax - 1; i >= 0; i-- {
		got := acquireParserLitArena()
		if got != arenas[i] {
			t.Fatalf("LIFO pop expected arenas[%d] (%p), got %p", i, arenas[i], got)
		}
	}

	// Freelist is now empty with all slots nil'd; next acquire allocates a fresh arena.
	parserLitArenaFreelist.mu.Lock()
	emptyN := parserLitArenaFreelist.n
	for i := range parserLitArenaFreelist.items {
		if parserLitArenaFreelist.items[i] != nil {
			parserLitArenaFreelist.mu.Unlock()
			t.Fatalf("freelist slot %d not nil after draining", i)
		}
	}
	parserLitArenaFreelist.mu.Unlock()
	if emptyN != 0 {
		t.Fatalf("freelist len after popping all items = %d, want 0", emptyN)
	}

	fresh := acquireParserLitArena()
	if _, wasOld := seen[fresh]; wasOld {
		t.Fatalf("expected fresh allocation after freelist empty, got previously seen %p", fresh)
	}
}

func TestW24_MediumSelectIn60RoutesEphemeralWithoutCachePollution(t *testing.T) {
	if ephemeralLargeLiteralSQLMinLen != 256 {
		t.Fatalf("ephemeralLargeLiteralSQLMinLen = %d, want 256", ephemeralLargeLiteralSQLMinLen)
	}

	const cacheCap = 8
	cache := NewParseCache(cacheCap)
	conn := w18_openTestConnectorWithCache(t, cache)
	sess, err := conn.OpenDirectSession()
	if err != nil {
		t.Fatalf("OpenDirectSession: %v", err)
	}
	defer sess.Close()

	const totalRows = 200
	w23SeedSmallIDAccountsTable(t, sess, "w24_accounts", totalRows)
	cache.Clear()

	ctx := context.Background()

	// Fill all ParseCache slots with hot small queries.
	hotKeys := make([]string, cacheCap)
	for i := 0; i < cacheCap; i++ {
		q := fmt.Sprintf("SELECT id FROM w24_accounts WHERE id = %d", 50000+i)
		hotKeys[i] = q
		if _, err := cache.Parse(q); err != nil {
			t.Fatalf("cache.Parse(%q): %v", q, err)
		}
		if _, ok := cache.Get(q); !ok {
			t.Fatalf("expected hot key %d in cache", i)
		}
	}

	// Execute 16 unique 60-ID SELECT ... WHERE id IN (...) FOR UPDATE queries
	// with lengths strictly in [256, 512).
	const numQueries = 16
	mediumQueries := make([]string, numQueries)
	var uncachedSelect *SelectStmt
	for i := 0; i < numQueries; i++ {
		ids := makeW22IDRange(int64(1+i*5), 60)
		q := buildW22SelectInQuery("w24_accounts", ids, "FOR UPDATE")
		if len(q) < ephemeralLargeLiteralSQLMinLen || len(q) >= 512 {
			t.Fatalf("query %d len=%d, want in [%d, 512)", i, len(q), ephemeralLargeLiteralSQLMinLen)
		}
		mediumQueries[i] = q

		if err := sess.BeginTx(ctx, driver.TxOptions{}); err != nil {
			t.Fatalf("BeginTx(%d): %v", i, err)
		}
		got := w22QueryAccountRows(t, sess, ctx, q, nil)
		if err := sess.Commit(); err != nil {
			t.Fatalf("Commit(%d): %v", i, err)
		}
		if len(got) != len(ids) {
			t.Fatalf("query %d returned %d rows, want %d", i, len(got), len(ids))
		}
		if i == 0 {
			uncachedStmt, err := ParseUncached(q)
			if err != nil {
				t.Fatalf("ParseUncached: %v", err)
			}
			uncachedSelect = uncachedStmt.(*SelectStmt)
			if err := sess.BeginTx(ctx, driver.TxOptions{}); err != nil {
				t.Fatalf("BeginTx(unpooled): %v", err)
			}
			want := w22QueryAccountRows(t, sess, ctx, q, uncachedStmt)
			if err := sess.Commit(); err != nil {
				t.Fatalf("Commit(unpooled): %v", err)
			}
			w22SortAccountRows(got)
			w22SortAccountRows(want)
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("row parity mismatch between ephemeral arena and ParseUncached for 60-ID SELECT")
			}
		}
	}

	// All hot keys must survive; none of the 60-ID queries may pollute ParseCache.
	for i, k := range hotKeys {
		if _, ok := cache.Get(k); !ok {
			t.Fatalf("hot key %d was evicted by 60-ID ephemeral SELECT: %q", i, k)
		}
	}
	for i, q := range mediumQueries {
		if _, ok := cache.Get(q); ok {
			t.Fatalf("60-ID SELECT %d (%d B) unexpectedly cached in ParseCache", i, len(q))
		}
	}

	// Verify selectOutputTypesCacheTable did not retain an ephemeral w24_accounts SelectStmt.
	for i := range selectOutputTypesCacheTable {
		entry := selectOutputTypesCacheTable[i].Load()
		if entry == nil {
			continue
		}
		if entry.sel != nil && entry.sel.ephemeralArena != nil {
			t.Fatalf("selectOutputTypesCacheTable[%d] retained non-nil sel.ephemeralArena", i)
		}
		if entry.fromName == "w24_accounts" && entry.sel != uncachedSelect {
			t.Fatalf("selectOutputTypesCacheTable[%d] retained ephemeral w24_accounts SelectStmt", i)
		}
	}

	// Malformed 60-ID SELECT in [256, 512) must release arena cleanly on parse error.
	badMedium := buildW22SelectInQuery("w24_accounts", makeW22IDRange(1, 60), "WHERE BOGUS SYNTAX")
	if len(badMedium) < ephemeralLargeLiteralSQLMinLen || len(badMedium) >= 512 {
		t.Fatalf("badMedium len=%d, want in [%d, 512)", len(badMedium), ephemeralLargeLiteralSQLMinLen)
	}
	if _, err := sess.QueryDirect(ctx, badMedium, nil, nil, nil, nil); err == nil {
		t.Fatalf("expected syntax error on malformed 60-ID SELECT")
	}
	afterErr := w22QueryAccountRows(t, sess, ctx, mediumQueries[0], nil)
	if len(afterErr) != 60 {
		t.Fatalf("post-error 60-ID SELECT returned %d rows, want 60", len(afterErr))
	}

	// < 256 B tooManyLiterals DML MUST still populate ParseCache.
	var sbSmall strings.Builder
	sbSmall.WriteString("INSERT INTO w24_accounts (id) VALUES ")
	for i := 0; i < maxAutoParamLiterals+2; i++ {
		if i > 0 {
			sbSmall.WriteString(", ")
		}
		fmt.Fprintf(&sbSmall, "(%d)", 900000+i)
	}
	smallMulti := sbSmall.String()
	if len(smallMulti) >= ephemeralLargeLiteralSQLMinLen {
		t.Fatalf("expected smallMulti < %d B, got %d B", ephemeralLargeLiteralSQLMinLen, len(smallMulti))
	}
	if n, err := sess.ExecDirect(ctx, smallMulti, nil, nil); err != nil || n != int64(maxAutoParamLiterals+2) {
		t.Fatalf("smallMulti ExecDirect = (%d, %v), want (%d, nil)", n, err, maxAutoParamLiterals+2)
	}
	if _, ok := cache.Get(smallMulti); !ok {
		t.Fatalf("expected < %d B tooManyLiterals DML (%d B) to still populate ParseCache",
			ephemeralLargeLiteralSQLMinLen, len(smallMulti))
	}
}

func TestW24_ParserLitArenaFreelistConcurrentRace(t *testing.T) {
	drainParserLitArenaFreelist()
	defer drainParserLitArenaFreelist()

	// Phase 1: High-contention freelist acquire/use/release + GC stress with > 16 goroutines.
	const poolWorkers = parserLitArenaFreelistMax + 8
	const poolIters = 100
	var wg sync.WaitGroup
	errCh := make(chan error, poolWorkers+8)

	for w := 0; w < poolWorkers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			q := buildW22SelectInQuery("w24_pool_race", makeW22IDRange(int64(20000+workerID*3), 60), "FOR UPDATE")
			for it := 0; it < poolIters; it++ {
				a := acquireParserLitArena()
				stmt, err := parseSQLWithLitArena(q, true, a)
				if err != nil || stmt == nil {
					a.release()
					errCh <- fmt.Errorf("pool worker %d it %d parseSQLWithLitArena: %v", workerID, it, err)
					return
				}
				_ = a.allocExprSlab(4)
				rows, idx := a.allocRowSlice()
				if idx >= 0 {
					a.retainRowSlice(idx, rows)
				}
				vals := a.allocQueryValues(60)
				if len(vals) != 60 {
					a.release()
					errCh <- fmt.Errorf("pool worker %d it %d allocQueryValues len=%d", workerID, it, len(vals))
					return
				}
				a.release()
				if workerID == 0 && it%25 == 0 {
					runtime.GC()
				}
			}
		}(w)
	}
	wg.Wait()

	parserLitArenaFreelist.mu.Lock()
	afterPoolN := parserLitArenaFreelist.n
	parserLitArenaFreelist.mu.Unlock()
	if afterPoolN > parserLitArenaFreelistMax {
		t.Fatalf("freelist len %d exceeded cap %d under concurrent stress", afterPoolN, parserLitArenaFreelistMax)
	}

	// Phase 2: Concurrent DirectSession 60-ID SELECT ... IN (...) FOR UPDATE in [256, 512).
	_, conn := w11_2_openTestConnector(t)
	ctx := context.Background()
	setupSess, err := conn.OpenDirectSession()
	if err != nil {
		t.Fatalf("OpenDirectSession(setup): %v", err)
	}
	w23SeedSmallIDAccountsTable(t, setupSess, "w24_race_accounts", 200)
	_ = setupSess.Close()

	const sqlWorkers = 8
	const sqlIters = 12
	for w := 0; w < sqlWorkers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			sess, err := conn.OpenDirectSession()
			if err != nil {
				errCh <- err
				return
			}
			defer sess.Close()
			for it := 0; it < sqlIters; it++ {
				startID := int64(1 + (workerID*7+it*11)%120)
				ids := makeW22IDRange(startID, 60)
				q := buildW22SelectInQuery("w24_race_accounts", ids, "FOR UPDATE")
				if len(q) < ephemeralLargeLiteralSQLMinLen || len(q) >= 512 {
					errCh <- fmt.Errorf("w%d it%d len=%d out of [%d, 512)", workerID, it, len(q), ephemeralLargeLiteralSQLMinLen)
					return
				}
				if err := sess.BeginTx(ctx, driver.TxOptions{}); err != nil {
					errCh <- fmt.Errorf("w%d it%d BeginTx: %v", workerID, it, err)
					return
				}
				var count int
				_, err := sess.QueryDirect(ctx, q, nil, nil, nil, func(vals []query.Value) error {
					id := vals[0].I64
					bal := vals[1].I64
					idx := int(id - 1)
					wantBal := int64((idx+1)*100 + (idx % 17))
					if id < startID || id >= startID+60 || bal != wantBal {
						return fmt.Errorf("unexpected row id=%d bal=%d wantBal=%d", id, bal, wantBal)
					}
					count++
					return nil
				})
				if err != nil {
					_ = sess.Rollback()
					errCh <- fmt.Errorf("w%d it%d QueryDirect: %v", workerID, it, err)
					return
				}
				if err := sess.Commit(); err != nil {
					errCh <- fmt.Errorf("w%d it%d Commit: %v", workerID, it, err)
					return
				}
				if count != 60 {
					errCh <- fmt.Errorf("w%d it%d count=%d, want 60", workerID, it, count)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent race error: %v", err)
	}
}

func BenchmarkW24_ParserLitArenaPostGC(b *testing.B) {
	// Use IDs > maxSmallIntLiteral (16383) so parse benchmarks exercise chunks + inExprLists + inValSlices.
	parseQ := buildW22SelectInQuery("w24_bench_accounts", makeW22IDRange(20000, 60), "FOR UPDATE")
	if len(parseQ) < ephemeralLargeLiteralSQLMinLen || len(parseQ) >= 512 {
		b.Fatalf("60-ID parseQ len=%d, want in [%d, 512)", len(parseQ), ephemeralLargeLiteralSQLMinLen)
	}

	b.Run("parse_60_ids/no_arena", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			stmt, err := parseSQL(parseQ, true)
			if err != nil || stmt == nil {
				b.Fatalf("parseSQL: %v", err)
			}
		}
	})

	b.Run("parse_60_ids/freelist_arena_post_gc", func(b *testing.B) {
		drainParserLitArenaFreelist()
		// Warm one arena, release it, and force GC to verify steady-state reuse across GC.
		warm := acquireParserLitArena()
		if _, err := parseSQLWithLitArena(parseQ, true, warm); err != nil {
			warm.release()
			b.Fatalf("warm parseSQLWithLitArena: %v", err)
		}
		_ = warm.allocQueryValues(60)
		warm.release()
		runtime.GC()
		runtime.GC()

		b.ResetTimer()
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			arena := acquireParserLitArena()
			stmt, err := parseSQLWithLitArena(parseQ, true, arena)
			if err != nil || stmt == nil {
				arena.release()
				b.Fatalf("parseSQLWithLitArena: %v", err)
			}
			_ = arena.allocQueryValues(60)
			arena.release()
		}
	})

	q := buildW22SelectInQuery("w24_bench_accounts", makeW22IDRange(1, 60), "FOR UPDATE")
	if len(q) < ephemeralLargeLiteralSQLMinLen || len(q) >= 512 {
		b.Fatalf("60-ID e2e query len=%d, want in [%d, 512)", len(q), ephemeralLargeLiteralSQLMinLen)
	}

	cache := NewParseCache(64)
	conn := w18_openTestConnectorWithCache(b, cache)
	sess, err := conn.OpenDirectSession()
	if err != nil {
		b.Fatalf("OpenDirectSession: %v", err)
	}
	defer sess.Close()
	w23SeedSmallIDAccountsTable(b, sess, "w24_bench_accounts", 100)
	cache.Clear()
	ctx := context.Background()

	b.Run("e2e_60_ids/unpooled", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			stmt, err := ParseUncached(q)
			if err != nil {
				b.Fatalf("ParseUncached: %v", err)
			}
			if err := sess.BeginTx(ctx, driver.TxOptions{}); err != nil {
				b.Fatalf("BeginTx: %v", err)
			}
			n, err := sess.QueryDirect(ctx, q, stmt, nil, nil, func(_ []query.Value) error { return nil })
			if err != nil || n != 60 {
				_ = sess.Rollback()
				b.Fatalf("QueryDirect(unpooled): n=%d err=%v", n, err)
			}
			if err := sess.Commit(); err != nil {
				b.Fatalf("Commit: %v", err)
			}
		}
	})

	b.Run("e2e_60_ids/freelist_ephemeral_post_gc", func(b *testing.B) {
		// Warm path and force GC before measuring steady-state allocations.
		if err := sess.BeginTx(ctx, driver.TxOptions{}); err != nil {
			b.Fatalf("warm BeginTx: %v", err)
		}
		if _, err := sess.QueryDirect(ctx, q, nil, nil, nil, func(_ []query.Value) error { return nil }); err != nil {
			_ = sess.Rollback()
			b.Fatalf("warm QueryDirect: %v", err)
		}
		if err := sess.Commit(); err != nil {
			b.Fatalf("warm Commit: %v", err)
		}
		runtime.GC()
		runtime.GC()

		b.ResetTimer()
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if err := sess.BeginTx(ctx, driver.TxOptions{}); err != nil {
				b.Fatalf("BeginTx: %v", err)
			}
			n, err := sess.QueryDirect(ctx, q, nil, nil, nil, func(_ []query.Value) error { return nil })
			if err != nil || n != 60 {
				_ = sess.Rollback()
				b.Fatalf("QueryDirect(ephemeral): n=%d err=%v", n, err)
			}
			if err := sess.Commit(); err != nil {
				b.Fatalf("Commit: %v", err)
			}
		}
	})

	if _, hit := cache.Get(q); hit {
		b.Fatalf("60-ID query unexpectedly entered ParseCache during benchmark")
	}
}
