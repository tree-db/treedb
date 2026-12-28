package sql

import (
	"context"
	"database/sql/driver"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"

	"treedb.dev/query"
)

func w23SeedSmallIDAccountsTable(tb testing.TB, sess *DirectSession, table string, totalRows int) {
	tb.Helper()
	ctx := context.Background()
	if _, err := sess.ExecDirect(ctx, fmt.Sprintf(`
		CREATE TABLE %s (
			id BIGINT PRIMARY KEY,
			balance BIGINT,
			grp BIGINT,
			tag TEXT
		) ENGINE=row
	`, table), nil, nil); err != nil {
		tb.Fatalf("CREATE TABLE %s: %v", table, err)
	}
	const batchSize = 200
	for start := 0; start < totalRows; start += batchSize {
		end := start + batchSize
		if end > totalRows {
			end = totalRows
		}
		var b strings.Builder
		b.Grow((end-start)*48 + 64)
		fmt.Fprintf(&b, "INSERT INTO %s (id, balance, grp, tag) VALUES ", table)
		for i := start; i < end; i++ {
			if i > start {
				b.WriteString(", ")
			}
			id := int64(i + 1)
			bal := int64((i+1)*100 + (i % 17))
			grp := int64(i % 16)
			fmt.Fprintf(&b, "(%d, %d, %d, 'acct_%04d')", id, bal, grp, i+1)
		}
		if _, err := sess.ExecDirect(ctx, b.String(), nil, nil); err != nil {
			tb.Fatalf("seed INSERT %s [%d..%d): %v", table, start, end, err)
		}
	}
}

func TestW23_NormalizeTooManyLiteralsAllThreeBailouts(t *testing.T) {
	// 1. String literal bailout (> maxAutoParamLiterals strings).
	var sbStr strings.Builder
	sbStr.WriteString("SELECT id FROM accounts WHERE tag IN (")
	for i := 0; i < maxAutoParamLiterals+4; i++ {
		if i > 0 {
			sbStr.WriteString(", ")
		}
		fmt.Fprintf(&sbStr, "'s%02d'", i)
	}
	sbStr.WriteByte(')')
	strSQL := sbStr.String()

	// 2. Unsigned int literal bailout (> maxAutoParamLiterals unsigned ints).
	var sbUint strings.Builder
	sbUint.WriteString("SELECT id FROM accounts WHERE id IN (")
	for i := 0; i < maxAutoParamLiterals+4; i++ {
		if i > 0 {
			sbUint.WriteString(", ")
		}
		fmt.Fprintf(&sbUint, "%d", i+1)
	}
	sbUint.WriteByte(')')
	uintSQL := sbUint.String()

	// 3. Negative int literal bailout (> maxAutoParamLiterals negative ints).
	var sbNeg strings.Builder
	sbNeg.WriteString("SELECT id FROM accounts WHERE id IN (")
	for i := 0; i < maxAutoParamLiterals+4; i++ {
		if i > 0 {
			sbNeg.WriteString(", ")
		}
		fmt.Fprintf(&sbNeg, "-%d", i+1)
	}
	sbNeg.WriteByte(')')
	negSQL := sbNeg.String()

	// 4. Negative controls where tooManyLiterals must be false.
	withinLimitSQL := "SELECT id FROM accounts WHERE id IN (1, 2, 3, 4)"
	longStrSQL := fmt.Sprintf("SELECT id FROM accounts WHERE tag = '%s'", strings.Repeat("a", maxAutoParamStringLen+8))
	orderBySQL := "SELECT id FROM accounts WHERE id IN (1, 2, 3) ORDER BY id"
	oversizedSQL := buildW22SelectInQuery("accounts", makeW22IDRange(w22AccountBaseID, 256), "FOR UPDATE")
	if len(oversizedSQL) <= maxAutoParamSQLLen {
		t.Fatalf("expected oversizedSQL > %d bytes, got %d", maxAutoParamSQLLen, len(oversizedSQL))
	}

	cases := []struct {
		name        string
		sql         string
		wantOK      bool
		wantTooMany bool
	}{
		{name: "string_too_many", sql: strSQL, wantOK: false, wantTooMany: true},
		{name: "uint_too_many", sql: uintSQL, wantOK: false, wantTooMany: true},
		{name: "neg_int_too_many", sql: negSQL, wantOK: false, wantTooMany: true},
		{name: "within_limit", sql: withinLimitSQL, wantOK: true, wantTooMany: false},
		{name: "long_string_single", sql: longStrSQL, wantOK: false, wantTooMany: false},
		{name: "bailout_keyword_few_lits", sql: orderBySQL, wantOK: false, wantTooMany: false},
		{name: "oversized_sql", sql: oversizedSQL, wantOK: false, wantTooMany: false},
	}

	cache := NewParseCache(16)
	tplBuf := make([]byte, 0, maxAutoParamSQLLen+64)
	paramsBuf := make([]ParamValue, 0, maxAutoParamLiterals)

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, _, ok, tooMany := normalizeSimpleSQLTemplateInfo(tc.sql, tplBuf, paramsBuf)
			if ok != tc.wantOK || tooMany != tc.wantTooMany {
				t.Fatalf("normalizeSimpleSQLTemplateInfo(%s) = (ok=%v, tooMany=%v), want (%v, %v)",
					tc.name, ok, tooMany, tc.wantOK, tc.wantTooMany)
			}
			_, _, wrapOK := normalizeSimpleSQLTemplate(tc.sql, tplBuf, paramsBuf)
			if wrapOK != tc.wantOK {
				t.Fatalf("normalizeSimpleSQLTemplate(%s) ok = %v, want %v", tc.name, wrapOK, tc.wantOK)
			}
			_, _, pOK, pTooMany := parseAutoParameterizedWithCacheInfo(cache, tc.sql, tplBuf, paramsBuf)
			if pOK != tc.wantOK || pTooMany != tc.wantTooMany {
				t.Fatalf("parseAutoParameterizedWithCacheInfo(%s) = (ok=%v, tooMany=%v), want (%v, %v)",
					tc.name, pOK, pTooMany, tc.wantOK, tc.wantTooMany)
			}
			_, _, pWrapOK := parseAutoParameterizedWithCache(cache, tc.sql, tplBuf, paramsBuf)
			if pWrapOK != tc.wantOK {
				t.Fatalf("parseAutoParameterizedWithCache(%s) ok = %v, want %v", tc.name, pWrapOK, tc.wantOK)
			}
		})
	}
}

func TestW23_LargeLiteralSelectInDirectSessionAndNoCachePollution(t *testing.T) {
	const cacheCap = 8
	cache := NewParseCache(cacheCap)
	conn := w18_openTestConnectorWithCache(t, cache)
	sess, err := conn.OpenDirectSession()
	if err != nil {
		t.Fatalf("OpenDirectSession: %v", err)
	}
	defer sess.Close()

	const totalRows = 700
	w23SeedSmallIDAccountsTable(t, sess, "w23_accounts", totalRows)
	cache.Clear()

	ctx := context.Background()

	// Fill all ParseCache slots with hot small queries.
	hotKeys := make([]string, cacheCap)
	for i := 0; i < cacheCap; i++ {
		q := fmt.Sprintf("SELECT id FROM w23_accounts WHERE id = %d", 50000+i)
		hotKeys[i] = q
		if _, err := cache.Parse(q); err != nil {
			t.Fatalf("cache.Parse(%q): %v", q, err)
		}
		if _, ok := cache.Get(q); !ok {
			t.Fatalf("expected hot key %d in cache", i)
		}
	}

	// Execute 20 unique 550-ID SELECT ... WHERE id IN (...) FOR UPDATE queries
	// that are >= ephemeralLargeLiteralSQLMinLen (512 B) and <= maxAutoParamSQLLen (4096 B).
	const numQueries = 20
	largeQueries := make([]string, numQueries)
	var uncachedSelect *SelectStmt
	for i := 0; i < numQueries; i++ {
		ids := makeW22IDRange(int64(1+i*5), 550)
		q := buildW22SelectInQuery("w23_accounts", ids, "FOR UPDATE")
		if len(q) < ephemeralLargeLiteralSQLMinLen || len(q) > maxAutoParamSQLLen {
			t.Fatalf("query %d len=%d, want in [%d, %d]", i, len(q), ephemeralLargeLiteralSQLMinLen, maxAutoParamSQLLen)
		}
		largeQueries[i] = q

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
			// Verify exact row parity against ParseUncached.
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
				t.Fatalf("row parity mismatch between pooled ephemeral arena and ParseUncached")
			}
		}
	}

	// Hot keys must remain in ParseCache; none of the large-literal SELECTs may enter ParseCache.
	for i, k := range hotKeys {
		if _, ok := cache.Get(k); !ok {
			t.Fatalf("hot key %d was evicted by large-literal SELECT: %q", i, k)
		}
	}
	for i, q := range largeQueries {
		if _, ok := cache.Get(q); ok {
			t.Fatalf("large-literal SELECT %d unexpectedly cached in ParseCache", i)
		}
	}

	// Verify no entry in selectOutputTypesCacheTable retains a non-nil ephemeralArena
	// or cached an ephemeral w23_accounts SelectStmt (excluding the ParseUncached comparison stmt).
	for i := range selectOutputTypesCacheTable {
		entry := selectOutputTypesCacheTable[i].Load()
		if entry == nil {
			continue
		}
		if entry.sel != nil && entry.sel.ephemeralArena != nil {
			t.Fatalf("selectOutputTypesCacheTable[%d] retained non-nil sel.ephemeralArena", i)
		}
		if entry.fromName == "w23_accounts" && entry.sel != uncachedSelect {
			t.Fatalf("selectOutputTypesCacheTable[%d] retained ephemeral w23_accounts SelectStmt", i)
		}
	}

	// Large tooManyLiterals DML (>= 512 B, <= 4096 B) via ExecDirect must also use
	// ephemeral arena and not pollute ParseCache.
	var largeIns strings.Builder
	largeIns.WriteString("INSERT INTO w23_accounts (id, balance, grp, tag) VALUES ")
	for i := 0; i < 40; i++ {
		if i > 0 {
			largeIns.WriteString(", ")
		}
		id := 800000 + i
		fmt.Fprintf(&largeIns, "(%d, %d, %d, 'bulk_%04d')", id, id*10, i%16, i)
	}
	largeInsSQL := largeIns.String()
	if len(largeInsSQL) < ephemeralLargeLiteralSQLMinLen || len(largeInsSQL) > maxAutoParamSQLLen {
		t.Fatalf("largeInsSQL len=%d, want in [%d, %d]", len(largeInsSQL), ephemeralLargeLiteralSQLMinLen, maxAutoParamSQLLen)
	}
	if n, err := sess.ExecDirect(ctx, largeInsSQL, nil, nil); err != nil || n != 40 {
		t.Fatalf("largeInsSQL ExecDirect = (%d, %v), want (40, nil)", n, err)
	}
	if _, ok := cache.Get(largeInsSQL); ok {
		t.Fatalf("large-literal INSERT unexpectedly cached in ParseCache")
	}

	var largeDel strings.Builder
	largeDel.WriteString("DELETE FROM w23_accounts WHERE id IN (")
	for i := 0; i < 120; i++ {
		if i > 0 {
			largeDel.WriteString(", ")
		}
		fmt.Fprintf(&largeDel, "%d", 800000+i)
	}
	largeDel.WriteByte(')')
	largeDelSQL := largeDel.String()
	if len(largeDelSQL) < ephemeralLargeLiteralSQLMinLen || len(largeDelSQL) > maxAutoParamSQLLen {
		t.Fatalf("largeDelSQL len=%d, want in [%d, %d]", len(largeDelSQL), ephemeralLargeLiteralSQLMinLen, maxAutoParamSQLLen)
	}
	if n, err := sess.ExecDirect(ctx, largeDelSQL, nil, nil); err != nil || n != 40 {
		t.Fatalf("largeDelSQL ExecDirect = (%d, %v), want (40, nil)", n, err)
	}
	if _, ok := cache.Get(largeDelSQL); ok {
		t.Fatalf("large-literal DELETE unexpectedly cached in ParseCache")
	}

	// Small tooManyLiterals DML (< ephemeralLargeLiteralSQLMinLen = 512 B) MUST still populate ParseCache.
	var sbSmall strings.Builder
	sbSmall.WriteString("INSERT INTO w23_accounts (id) VALUES ")
	for i := 0; i < maxAutoParamLiterals+2; i++ {
		if i > 0 {
			sbSmall.WriteString(", ")
		}
		fmt.Fprintf(&sbSmall, "(%d)", 900000+i)
	}
	smallMulti := sbSmall.String()
	if len(smallMulti) >= ephemeralLargeLiteralSQLMinLen {
		t.Fatalf("expected smallMulti < %d bytes, got %d", ephemeralLargeLiteralSQLMinLen, len(smallMulti))
	}
	if n, err := sess.ExecDirect(ctx, smallMulti, nil, nil); err != nil || n != int64(maxAutoParamLiterals+2) {
		t.Fatalf("smallMulti ExecDirect = (%d, %v), want (%d, nil)", n, err, maxAutoParamLiterals+2)
	}
	if _, ok := cache.Get(smallMulti); !ok {
		t.Fatalf("expected < %d B tooManyLiterals DML to still populate ParseCache", ephemeralLargeLiteralSQLMinLen)
	}

	// Pre-cached large-literal SELECT must hit cache.Get(queryStr) first and execute cleanly.
	preCachedQ := buildW22SelectInQuery("w23_accounts", makeW22IDRange(1, 500), "FOR UPDATE")
	if len(preCachedQ) < ephemeralLargeLiteralSQLMinLen || len(preCachedQ) > maxAutoParamSQLLen {
		t.Fatalf("preCachedQ len=%d, want in [%d, %d]", len(preCachedQ), ephemeralLargeLiteralSQLMinLen, maxAutoParamSQLLen)
	}
	if _, err := cache.Parse(preCachedQ); err != nil {
		t.Fatalf("cache.Parse(preCachedQ): %v", err)
	}
	if err := sess.BeginTx(ctx, driver.TxOptions{}); err != nil {
		t.Fatalf("BeginTx(preCached): %v", err)
	}
	gotCached := w22QueryAccountRows(t, sess, ctx, preCachedQ, nil)
	if err := sess.Commit(); err != nil {
		t.Fatalf("Commit(preCached): %v", err)
	}
	if len(gotCached) != 500 {
		t.Fatalf("pre-cached SELECT returned %d rows, want 500", len(gotCached))
	}

	// Malformed large tooManyLiterals SQL (both SELECT and INSERT) must release arena cleanly on parse error.
	badSelect := buildW22SelectInQuery("w23_accounts", makeW22IDRange(1, 500), "WHERE BOGUS SYNTAX")
	if len(badSelect) < ephemeralLargeLiteralSQLMinLen || len(badSelect) > maxAutoParamSQLLen {
		t.Fatalf("badSelect len=%d, want in [%d, %d]", len(badSelect), ephemeralLargeLiteralSQLMinLen, maxAutoParamSQLLen)
	}
	if _, err := sess.QueryDirect(ctx, badSelect, nil, nil, nil, nil); err == nil {
		t.Fatalf("expected syntax error on malformed large-literal SELECT")
	}

	badInsert := largeInsSQL + ", (999999,"
	if len(badInsert) < ephemeralLargeLiteralSQLMinLen || len(badInsert) > maxAutoParamSQLLen {
		t.Fatalf("badInsert len=%d, want in [%d, %d]", len(badInsert), ephemeralLargeLiteralSQLMinLen, maxAutoParamSQLLen)
	}
	if _, err := sess.ExecDirect(ctx, badInsert, nil, nil); err == nil {
		t.Fatalf("expected syntax error on malformed large-literal INSERT")
	}

	// Subsequent valid large-literal SELECT must still return exact rows after error-path releases.
	afterErr := w22QueryAccountRows(t, sess, ctx, buildW22SelectInQuery("w23_accounts", makeW22IDRange(1, 500), ""), nil)
	if len(afterErr) != 500 {
		t.Fatalf("post-error SELECT returned %d rows, want 500", len(afterErr))
	}
}

func TestW23_LargeLiteralCustomSearchPath(t *testing.T) {
	_, conn := w11_2_openTestConnector(t)
	sess, err := conn.OpenDirectSession()
	if err != nil {
		t.Fatalf("OpenDirectSession: %v", err)
	}
	defer sess.Close()

	ctx := context.Background()
	if _, err := sess.ExecDirect(ctx, `CREATE SCHEMA w23_sp`, nil, nil); err != nil {
		t.Fatalf("CREATE SCHEMA w23_sp: %v", err)
	}
	if _, err := sess.ExecDirect(ctx, `SET search_path TO w23_sp`, nil, nil); err != nil {
		t.Fatalf("SET search_path: %v", err)
	}

	w23SeedSmallIDAccountsTable(t, sess, "w23_sp_accounts", 600)

	ids := makeW22IDRange(1, 550)
	q := buildW22SelectInQuery("w23_sp_accounts", ids, "FOR UPDATE")
	if len(q) < ephemeralLargeLiteralSQLMinLen || len(q) > maxAutoParamSQLLen {
		t.Fatalf("search_path query len=%d, want in [%d, %d]", len(q), ephemeralLargeLiteralSQLMinLen, maxAutoParamSQLLen)
	}

	if err := sess.BeginTx(ctx, driver.TxOptions{}); err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	got := w22QueryAccountRows(t, sess, ctx, q, nil)
	if err := sess.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if len(got) != len(ids) {
		t.Fatalf("custom search_path SELECT IN returned %d rows, want %d", len(got), len(ids))
	}

	for i := range selectOutputTypesCacheTable {
		entry := selectOutputTypesCacheTable[i].Load()
		if entry == nil {
			continue
		}
		if entry.sel != nil && entry.sel.ephemeralArena != nil {
			t.Fatalf("selectOutputTypesCacheTable[%d] retained non-nil sel.ephemeralArena", i)
		}
		if entry.fromName == "w23_sp_accounts" || entry.fromName == "w23_sp.w23_sp_accounts" {
			t.Fatalf("selectOutputTypesCacheTable[%d] retained ephemeral search_path SelectStmt (fromName=%q)", i, entry.fromName)
		}
	}
}

func TestW23_LargeLiteralConcurrentRace(t *testing.T) {
	_, conn := w11_2_openTestConnector(t)
	ctx := context.Background()

	const totalRows = 700
	setupSess, err := conn.OpenDirectSession()
	if err != nil {
		t.Fatalf("OpenDirectSession(setup): %v", err)
	}
	w23SeedSmallIDAccountsTable(t, setupSess, "w23_race_accounts", totalRows)
	_ = setupSess.Close()

	const workers = 8
	const iters = 8
	errCh := make(chan error, workers)
	var wg sync.WaitGroup

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			sess, err := conn.OpenDirectSession()
			if err != nil {
				errCh <- err
				return
			}
			defer sess.Close()

			for it := 0; it < iters; it++ {
				startID := int64(1 + (workerID*13+it*19)%150)
				ids := makeW22IDRange(startID, 500)

				switch it % 4 {
				case 0:
					// 500-ID SELECT ... WHERE id IN (...) FOR UPDATE inside tx (<= 4096 B).
					q := buildW22SelectInQuery("w23_race_accounts", ids, "FOR UPDATE")
					if len(q) < ephemeralLargeLiteralSQLMinLen || len(q) > maxAutoParamSQLLen {
						errCh <- fmt.Errorf("w%d it%d len=%d out of [%d, %d]", workerID, it, len(q), ephemeralLargeLiteralSQLMinLen, maxAutoParamSQLLen)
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
						if id < startID || id >= startID+500 || bal != wantBal {
							return fmt.Errorf("unexpected row id=%d bal=%d wantBal=%d", id, bal, wantBal)
						}
						count++
						return nil
					})
					if err != nil {
						_ = sess.Rollback()
						errCh <- fmt.Errorf("w%d it%d QueryDirect IN FOR UPDATE: %v", workerID, it, err)
						return
					}
					if err := sess.Commit(); err != nil {
						errCh <- fmt.Errorf("w%d it%d Commit: %v", workerID, it, err)
						return
					}
					if count != 500 {
						errCh <- fmt.Errorf("w%d it%d IN FOR UPDATE count=%d, want 500", workerID, it, count)
						return
					}

				case 1:
					// Multi-IN predicate (<= 4096 B).
					wantGrp := int64(workerID % 8)
					grps := []int64{wantGrp, wantGrp + 8}
					q := buildW22SelectMultiInQuery("w23_race_accounts", ids, grps, "")
					var count int
					_, err := sess.QueryDirect(ctx, q, nil, nil, nil, func(vals []query.Value) error {
						id := vals[0].I64
						idx := int(id - 1)
						if id < startID || id >= startID+500 {
							return fmt.Errorf("multi-IN id out of range: id=%d", id)
						}
						if int64(idx%8) != wantGrp {
							return fmt.Errorf("multi-IN grp mismatch: id=%d grp=%d want=%d", id, idx%16, wantGrp)
						}
						count++
						return nil
					})
					if err != nil {
						errCh <- fmt.Errorf("w%d it%d multi-IN: %v", workerID, it, err)
						return
					}
					if count == 0 {
						errCh <- fmt.Errorf("w%d it%d multi-IN count=0", workerID, it)
						return
					}

				case 2:
					// NOT IN (...) (<= 4096 B).
					q := buildW22SelectNotInQuery("w23_race_accounts", ids, "")
					var count int
					_, err := sess.QueryDirect(ctx, q, nil, nil, nil, func(vals []query.Value) error {
						id := vals[0].I64
						if id >= startID && id < startID+500 {
							return fmt.Errorf("NOT IN returned excluded id=%d", id)
						}
						count++
						return nil
					})
					if err != nil {
						errCh <- fmt.Errorf("w%d it%d NOT IN: %v", workerID, it, err)
						return
					}
					if count != totalRows-500 {
						errCh <- fmt.Errorf("w%d it%d NOT IN count=%d, want %d", workerID, it, count, totalRows-500)
						return
					}

				case 3:
					// Parse error on large-literal SELECT must release arena cleanly under concurrency.
					bad := buildW22SelectInQuery("w23_race_accounts", ids, "WHERE BOGUS SYNTAX")
					if _, err := sess.QueryDirect(ctx, bad, nil, nil, nil, nil); err == nil {
						errCh <- fmt.Errorf("w%d it%d expected syntax error", workerID, it)
						return
					}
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

func BenchmarkW23_LargeLiteralSelectIn500(b *testing.B) {
	cache := NewParseCache(64)
	conn := w18_openTestConnectorWithCache(b, cache)
	sess, err := conn.OpenDirectSession()
	if err != nil {
		b.Fatalf("OpenDirectSession: %v", err)
	}
	defer sess.Close()

	w23SeedSmallIDAccountsTable(b, sess, "w23_bench_accounts", 600)
	cache.Clear()

	ctx := context.Background()
	ids := makeW22IDRange(1, 500)
	q := buildW22SelectInQuery("w23_bench_accounts", ids, "FOR UPDATE")
	if len(q) < ephemeralLargeLiteralSQLMinLen || len(q) > maxAutoParamSQLLen {
		b.Fatalf("500-ID query len=%d, want in [%d, %d]", len(q), ephemeralLargeLiteralSQLMinLen, maxAutoParamSQLLen)
	}

	b.Run("500_ids/e2e_unpooled", func(b *testing.B) {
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
			if err != nil || n != int64(len(ids)) {
				_ = sess.Rollback()
				b.Fatalf("QueryDirect(unpooled): n=%d err=%v", n, err)
			}
			if err := sess.Commit(); err != nil {
				b.Fatalf("Commit: %v", err)
			}
		}
	})

	b.Run("500_ids/e2e_pooled_arena", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if err := sess.BeginTx(ctx, driver.TxOptions{}); err != nil {
				b.Fatalf("BeginTx: %v", err)
			}
			n, err := sess.QueryDirect(ctx, q, nil, nil, nil, func(_ []query.Value) error { return nil })
			if err != nil || n != int64(len(ids)) {
				_ = sess.Rollback()
				b.Fatalf("QueryDirect(pooled): n=%d err=%v", n, err)
			}
			if err := sess.Commit(); err != nil {
				b.Fatalf("Commit: %v", err)
			}
		}
	})

	if _, hit := cache.Get(q); hit {
		b.Fatalf("500-ID query unexpectedly entered ParseCache during benchmark")
	}
}
