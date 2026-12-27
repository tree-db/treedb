package sql

import (
	"context"
	"database/sql/driver"
	"fmt"
	"reflect"
	"runtime"
	"sort"
	"strings"
	"sync"
	"testing"

	"treedb.dev/query"
)

const w22AccountBaseID int64 = 1_000_000_000_000_000

func buildW22SelectInQuery(table string, ids []int64, suffix string) string {
	var b strings.Builder
	b.Grow(len(ids)*20 + 128 + len(suffix))
	fmt.Fprintf(&b, "SELECT id, balance FROM %s WHERE id IN (", table)
	for i, id := range ids {
		if i > 0 {
			b.WriteString(", ")
		}
		fmt.Fprintf(&b, "%d", id)
	}
	b.WriteByte(')')
	if suffix != "" {
		b.WriteByte(' ')
		b.WriteString(suffix)
	}
	return b.String()
}

func buildW22SelectMultiInQuery(table string, ids []int64, groups []int64, suffix string) string {
	var b strings.Builder
	b.Grow((len(ids)+len(groups))*20 + 160 + len(suffix))
	fmt.Fprintf(&b, "SELECT id, balance FROM %s WHERE id IN (", table)
	for i, id := range ids {
		if i > 0 {
			b.WriteString(", ")
		}
		fmt.Fprintf(&b, "%d", id)
	}
	b.WriteString(") AND grp IN (")
	for i, g := range groups {
		if i > 0 {
			b.WriteString(", ")
		}
		fmt.Fprintf(&b, "%d", g)
	}
	b.WriteByte(')')
	if suffix != "" {
		b.WriteByte(' ')
		b.WriteString(suffix)
	}
	return b.String()
}

func buildW22SelectNotInQuery(table string, excludedIDs []int64, suffix string) string {
	var b strings.Builder
	b.Grow(len(excludedIDs)*20 + 128 + len(suffix))
	fmt.Fprintf(&b, "SELECT id, balance FROM %s WHERE id NOT IN (", table)
	for i, id := range excludedIDs {
		if i > 0 {
			b.WriteString(", ")
		}
		fmt.Fprintf(&b, "%d", id)
	}
	b.WriteByte(')')
	if suffix != "" {
		b.WriteByte(' ')
		b.WriteString(suffix)
	}
	return b.String()
}

func makeW22IDRange(start int64, count int) []int64 {
	out := make([]int64, count)
	for i := 0; i < count; i++ {
		out[i] = start + int64(i)
	}
	return out
}

type w22AccountRow struct {
	id      int64
	balance int64
}

func w22QueryAccountRows(t testing.TB, sess *DirectSession, ctx context.Context, q string, preParsed Stmt) []w22AccountRow {
	t.Helper()
	var out []w22AccountRow
	_, err := sess.QueryDirect(ctx, q, preParsed, nil, nil, func(vals []query.Value) error {
		if len(vals) != 2 {
			return fmt.Errorf("unexpected column count %d", len(vals))
		}
		out = append(out, w22AccountRow{
			id:      vals[0].I64,
			balance: vals[1].I64,
		})
		return nil
	})
	if err != nil {
		t.Fatalf("QueryDirect failed: %v", err)
	}
	return out
}

func w22SortAccountRows(rows []w22AccountRow) {
	sort.Slice(rows, func(i, j int) bool {
		return rows[i].id < rows[j].id
	})
}

func w22SeedAccountsTable(tb testing.TB, sess *DirectSession, table string, totalRows int) {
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
		b.Grow((end-start)*64 + 64)
		fmt.Fprintf(&b, "INSERT INTO %s (id, balance, grp, tag) VALUES ", table)
		for i := start; i < end; i++ {
			if i > start {
				b.WriteString(", ")
			}
			id := w22AccountBaseID + int64(i)
			bal := int64((i+1)*100 + (i % 17))
			grp := int64(i % 16)
			fmt.Fprintf(&b, "(%d, %d, %d, 'acct_%04d')", id, bal, grp, i)
		}
		if _, err := sess.ExecDirect(ctx, b.String(), nil, nil); err != nil {
			tb.Fatalf("seed INSERT %s [%d..%d): %v", table, start, end, err)
		}
	}
}

func TestW22_SelectInArenaASTParity(t *testing.T) {
	ids256 := makeW22IDRange(w22AccountBaseID, 256)
	ids1024 := makeW22IDRange(w22AccountBaseID, 1024)
	idsOverflow := makeW22IDRange(w22AccountBaseID, parserLitArenaInListMaxCap+128)
	grps := []int64{1, 3, 5, 7, 9, 11, 13, 15}

	cases := []struct {
		name string
		sql  string
	}{
		{
			name: "in_256_for_update",
			sql:  buildW22SelectInQuery("accounts", ids256, "FOR UPDATE"),
		},
		{
			name: "in_1024_for_update",
			sql:  buildW22SelectInQuery("accounts", ids1024, "FOR UPDATE"),
		},
		{
			name: "multi_in_predicates",
			sql:  buildW22SelectMultiInQuery("accounts", ids1024, grps, "FOR UPDATE"),
		},
		{
			name: "not_in_1024",
			sql:  buildW22SelectNotInQuery("accounts", ids1024, "ORDER BY id ASC LIMIT 50"),
		},
		{
			name: "in_with_residual_order_limit",
			sql:  buildW22SelectInQuery("accounts", ids1024, "AND balance >= 50000 ORDER BY balance DESC LIMIT 25"),
		},
		{
			name: "in_exceeding_max_cap",
			sql:  buildW22SelectInQuery("accounts", idsOverflow, "FOR UPDATE"),
		},
	}

	arena := &parserLitArena{}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			uncachedStmt, err := ParseUncached(tc.sql)
			if err != nil {
				t.Fatalf("ParseUncached(%s): %v", tc.name, err)
			}
			arenaStmt, err := parseSQLWithLitArena(strings.Clone(tc.sql), true, arena)
			if err != nil {
				arena.release()
				t.Fatalf("parseSQLWithLitArena(%s): %v", tc.name, err)
			}
			if !reflect.DeepEqual(arenaStmt, uncachedStmt) {
				arena.release()
				t.Fatalf("AST mismatch for %s between parseSQLWithLitArena and ParseUncached", tc.name)
			}
			arena.release()
			arena = acquireParserLitArena()
		})
	}
	arena.release()

	// Verify Parse() and ParseUncached() remain 100% unpooled and independent of arena churn.
	sample := buildW22SelectMultiInQuery("accounts", ids256, grps, "FOR UPDATE")
	pubParse, err := Parse(sample)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	pubUncached, err := ParseUncached(sample)
	if err != nil {
		t.Fatalf("ParseUncached: %v", err)
	}
	for i := 0; i < 8; i++ {
		a := acquireParserLitArena()
		q := buildW22SelectMultiInQuery("accounts", makeW22IDRange(w22AccountBaseID+int64(i*1000), 512), grps, "FOR UPDATE")
		_, err := parseSQLWithLitArena(q, true, a)
		a.release()
		if err != nil {
			t.Fatalf("churn parse %d: %v", i, err)
		}
	}
	runtime.GC()
	fresh, err := ParseUncached(sample)
	if err != nil {
		t.Fatalf("fresh ParseUncached: %v", err)
	}
	if !reflect.DeepEqual(pubParse, fresh) {
		t.Fatalf("Parse() AST mutated after arena churn")
	}
	if !reflect.DeepEqual(pubUncached, fresh) {
		t.Fatalf("ParseUncached() AST mutated after arena churn")
	}
}

func isZeroQueryValue(v query.Value) bool {
	return v.Kind == 0 && !v.Bool && v.I64 == 0 && v.U64 == 0 && v.F64 == 0 && v.Bytes == nil && v.Elems == nil
}

func TestW22_SelectInArenaReleaseClearsAndCaps(t *testing.T) {
	a := &parserLitArena{}
	lit := &LiteralExpr{Val: query.Int64Value(999999)}

	// 1. Exercise inExprLists: allocate > parserLitArenaMaxInLists slots,
	// grow within cap, grow beyond cap, and verify disjointness.
	totalLists := parserLitArenaMaxInLists + 4
	for i := 0; i < totalLists; i++ {
		list, idx := a.allocInExprList()
		if i < parserLitArenaMaxInLists {
			if idx != i {
				t.Fatalf("inExprList %d: idx=%d, want %d", i, idx, i)
			}
			if len(list) != 0 || cap(list) != parserLitArenaInListInitCap {
				t.Fatalf("inExprList %d: len=%d cap=%d, want 0/%d", i, len(list), cap(list), parserLitArenaInListInitCap)
			}
			list = append(list, lit, lit)
			if len(a.inExprLists[idx]) != 0 {
				t.Fatalf("expected arena stored inExprLists[%d] len == 0, got %d", idx, len(a.inExprLists[idx]))
			}
			if i == 1 {
				for len(list) < 600 {
					list = append(list, lit)
				}
				a.retainInExprList(idx, list)
				if cap(a.inExprLists[idx]) < 600 || cap(a.inExprLists[idx]) > parserLitArenaInListMaxCap {
					t.Fatalf("retained inExprLists[1] cap = %d, want in [600, %d]", cap(a.inExprLists[idx]), parserLitArenaInListMaxCap)
				}
			}
			if i == 2 {
				prevCap := cap(a.inExprLists[idx])
				for len(list) < parserLitArenaInListMaxCap+100 {
					list = append(list, lit)
				}
				a.retainInExprList(idx, list)
				if cap(a.inExprLists[idx]) != prevCap {
					t.Fatalf("oversized inExprList was retained: cap=%d, want %d", cap(a.inExprLists[idx]), prevCap)
				}
			}
		} else {
			if idx != -1 || list != nil {
				t.Fatalf("overflow inExprList %d: got (len=%d, idx=%d), want (nil, -1)", i, len(list), idx)
			}
		}
	}

	// 2. Exercise allocQueryValues: nil receiver, zero length, pooled slots,
	// overflow beyond parserLitArenaMaxInValSlices, and oversized length.
	var nilArena *parserLitArena
	if nv := nilArena.allocQueryValues(4); len(nv) != 4 {
		t.Fatalf("nilArena.allocQueryValues(4) len = %d, want 4", len(nv))
	}
	if zv := a.allocQueryValues(0); len(zv) != 0 {
		t.Fatalf("allocQueryValues(0) len = %d, want 0", len(zv))
	}
	if hv := a.allocQueryValues(parserLitArenaInValMaxCap + 17); len(hv) != parserLitArenaInValMaxCap+17 {
		t.Fatalf("oversized allocQueryValues len = %d, want %d", len(hv), parserLitArenaInValMaxCap+17)
	}
	if len(a.inValSlices) != 0 {
		t.Fatalf("oversized allocQueryValues polluted inValSlices: len=%d", len(a.inValSlices))
	}

	totalValSlices := parserLitArenaMaxInValSlices + 3
	for i := 0; i < totalValSlices; i++ {
		n := 16
		if i == 1 {
			n = 1024
		}
		vals := a.allocQueryValues(n)
		if len(vals) != n || cap(vals) != n {
			t.Fatalf("inValSlice %d: len=%d cap=%d, want %d/%d", i, len(vals), cap(vals), n, n)
		}
		for j := range vals {
			vals[j] = query.StringValue(fmt.Sprintf("v_%d_%d", i, j))
		}
	}
	if len(a.inValSlices) != parserLitArenaMaxInValSlices {
		t.Fatalf("len(a.inValSlices) = %d, want %d", len(a.inValSlices), parserLitArenaMaxInValSlices)
	}

	// Manually inject oversized and excess entries to verify release() clears full-cap and truncates.
	oversizedList := make([]Expr, 0, parserLitArenaInListMaxCap+32)
	oversizedList = append(oversizedList, lit)
	a.inExprLists[3] = oversizedList[:0]

	extraList := make([]Expr, 0, parserLitArenaInListInitCap)
	extraList = append(extraList, lit)
	a.inExprLists = append(a.inExprLists, extraList[:0])
	a.inExprListCur = len(a.inExprLists)
	origListAll := a.inExprLists[:len(a.inExprLists):cap(a.inExprLists)]

	oversizedVals := make([]query.Value, 1, parserLitArenaInValMaxCap+32)
	oversizedVals[0] = query.StringValue("oversized")
	a.inValSlices[3] = oversizedVals[:0]

	extraVals := make([]query.Value, 1, parserLitArenaInValInitCap)
	extraVals[0] = query.StringValue("extra")
	a.inValSlices = append(a.inValSlices, extraVals[:0])
	a.inValSliceCur = len(a.inValSlices)
	origValsAll := a.inValSlices[:len(a.inValSlices):cap(a.inValSlices)]

	a.release()

	// Verify inExprLists cleared full-cap and capped.
	if a.inExprListCur != 0 {
		t.Fatalf("a.inExprListCur after release = %d, want 0", a.inExprListCur)
	}
	if len(a.inExprLists) != parserLitArenaMaxInLists {
		t.Fatalf("len(a.inExprLists) after release = %d, want %d", len(a.inExprLists), parserLitArenaMaxInLists)
	}
	for i, buf := range a.inExprLists {
		if i == 3 {
			if buf != nil {
				t.Fatalf("oversized inExprLists[3] not dropped on release (cap=%d)", cap(buf))
			}
			if oversizedList[:1][0] != nil {
				t.Fatalf("oversizedList slot 0 not cleared before dropping")
			}
			continue
		}
		if len(buf) != 0 {
			t.Fatalf("inExprLists[%d] len = %d, want 0", i, len(buf))
		}
		if cap(buf) > parserLitArenaInListMaxCap {
			t.Fatalf("inExprLists[%d] cap = %d exceeds max %d", i, cap(buf), parserLitArenaInListMaxCap)
		}
		full := buf[:cap(buf)]
		for j, e := range full {
			if e != nil {
				t.Fatalf("inExprLists[%d][%d] not cleared after release (full-cap clear missing)", i, j)
			}
		}
	}
	if origListAll[parserLitArenaMaxInLists] != nil {
		t.Fatalf("truncated inExprLists backing slot not nil'd")
	}

	// Verify inValSlices cleared full-cap and capped.
	if a.inValSliceCur != 0 {
		t.Fatalf("a.inValSliceCur after release = %d, want 0", a.inValSliceCur)
	}
	if len(a.inValSlices) != parserLitArenaMaxInValSlices {
		t.Fatalf("len(a.inValSlices) after release = %d, want %d", len(a.inValSlices), parserLitArenaMaxInValSlices)
	}
	for i, buf := range a.inValSlices {
		if i == 3 {
			if buf != nil {
				t.Fatalf("oversized inValSlices[3] not dropped on release (cap=%d)", cap(buf))
			}
			if !isZeroQueryValue(oversizedVals[:1][0]) {
				t.Fatalf("oversizedVals slot 0 not cleared before dropping")
			}
			continue
		}
		if len(buf) != 0 {
			t.Fatalf("inValSlices[%d] len = %d, want 0", i, len(buf))
		}
		if cap(buf) > parserLitArenaInValMaxCap {
			t.Fatalf("inValSlices[%d] cap = %d exceeds max %d", i, cap(buf), parserLitArenaInValMaxCap)
		}
		full := buf[:cap(buf)]
		for j, v := range full {
			if !isZeroQueryValue(v) {
				t.Fatalf("inValSlices[%d][%d] not cleared after release: %+v", i, j, v)
			}
		}
	}
	if origValsAll[parserLitArenaMaxInValSlices] != nil {
		t.Fatalf("truncated inValSlices backing slot not nil'd")
	}

	// Re-allocating nil'd slots must cleanly re-initialize.
	reinit := &parserLitArena{
		inExprLists: [][]Expr{nil},
		inValSlices: [][]query.Value{nil},
	}
	lbuf, lidx := reinit.allocInExprList()
	if lidx != 0 || cap(lbuf) != parserLitArenaInListInitCap {
		t.Fatalf("re-alloc nil inExprLists slot: idx=%d cap=%d", lidx, cap(lbuf))
	}
	vbuf := reinit.allocQueryValues(32)
	if len(vbuf) != 32 || cap(reinit.inValSlices[0]) < 32 {
		t.Fatalf("re-alloc nil inValSlices slot: len=%d cap=%d", len(vbuf), cap(reinit.inValSlices[0]))
	}
	reinit.release()
}

func TestW22_SelectInDirectSessionExecutionParity(t *testing.T) {
	_, conn := w11_2_openTestConnector(t)
	sess, err := conn.OpenDirectSession()
	if err != nil {
		t.Fatalf("OpenDirectSession: %v", err)
	}
	defer sess.Close()

	const totalRows = 1200
	w22SeedAccountsTable(t, sess, "w22_accounts", totalRows)

	ctx := context.Background()
	ids1024 := makeW22IDRange(w22AccountBaseID, 1024)
	grpsOdd := []int64{1, 3, 5, 7, 9, 11, 13, 15}

	queries := []struct {
		name  string
		sql   string
		inTx  bool
		order bool
	}{
		{
			name: "in_1024_for_update_in_tx",
			sql:  buildW22SelectInQuery("w22_accounts", ids1024, "FOR UPDATE"),
			inTx: true,
		},
		{
			name: "multi_in_for_update_in_tx",
			sql:  buildW22SelectMultiInQuery("w22_accounts", ids1024, grpsOdd, "FOR UPDATE"),
			inTx: true,
		},
		{
			name: "not_in_1024",
			sql:  buildW22SelectNotInQuery("w22_accounts", ids1024, ""),
		},
		{
			name:  "in_residual_and_order_limit",
			sql:   buildW22SelectInQuery("w22_accounts", ids1024, "AND balance >= 50000 ORDER BY balance DESC LIMIT 25"),
			order: true,
		},
	}

	for _, tc := range queries {
		t.Run(tc.name, func(t *testing.T) {
			if len(tc.sql) <= maxAutoParamSQLLen {
				t.Fatalf("expected oversized SQL > %d bytes, got %d", maxAutoParamSQLLen, len(tc.sql))
			}
			uncachedStmt, err := ParseUncached(tc.sql)
			if err != nil {
				t.Fatalf("ParseUncached: %v", err)
			}

			var gotPooled, gotUnpooled []w22AccountRow
			if tc.inTx {
				if err := sess.BeginTx(ctx, driver.TxOptions{}); err != nil {
					t.Fatalf("BeginTx(pooled): %v", err)
				}
				gotPooled = w22QueryAccountRows(t, sess, ctx, tc.sql, nil)
				if err := sess.Commit(); err != nil {
					t.Fatalf("Commit(pooled): %v", err)
				}
				if err := sess.BeginTx(ctx, driver.TxOptions{}); err != nil {
					t.Fatalf("BeginTx(unpooled): %v", err)
				}
				gotUnpooled = w22QueryAccountRows(t, sess, ctx, tc.sql, uncachedStmt)
				if err := sess.Commit(); err != nil {
					t.Fatalf("Commit(unpooled): %v", err)
				}
			} else {
				gotPooled = w22QueryAccountRows(t, sess, ctx, tc.sql, nil)
				gotUnpooled = w22QueryAccountRows(t, sess, ctx, tc.sql, uncachedStmt)
			}

			if len(gotPooled) == 0 {
				t.Fatalf("expected non-empty rows for %s", tc.name)
			}
			if !tc.order {
				w22SortAccountRows(gotPooled)
				w22SortAccountRows(gotUnpooled)
			}
			if !reflect.DeepEqual(gotPooled, gotUnpooled) {
				t.Fatalf("%s row mismatch: pooled len=%d unpooled len=%d", tc.name, len(gotPooled), len(gotUnpooled))
			}
		})
	}

	// Error paths: oversized parse error and execution error must cleanly release the arena.
	badSyntax := buildW22SelectInQuery("w22_accounts", ids1024, "WHERE BOGUS SYNTAX")
	if len(badSyntax) <= maxAutoParamSQLLen {
		t.Fatalf("expected oversized bad syntax SQL")
	}
	if _, err := sess.QueryDirect(ctx, badSyntax, nil, nil, nil, nil); err == nil {
		t.Fatalf("expected syntax error on malformed oversized SELECT")
	}

	missingTbl := buildW22SelectInQuery("w22_no_such_table", ids1024, "FOR UPDATE")
	if _, err := sess.QueryDirect(ctx, missingTbl, nil, nil, nil, nil); err == nil {
		t.Fatalf("expected table-not-found error on oversized SELECT")
	}

	// Subsequent valid oversized SELECT must still succeed with exact rows.
	afterErr := w22QueryAccountRows(t, sess, ctx, buildW22SelectInQuery("w22_accounts", ids1024, ""), nil)
	if len(afterErr) != len(ids1024) {
		t.Fatalf("post-error SELECT returned %d rows, want %d", len(afterErr), len(ids1024))
	}

	// Verify no entry in selectOutputTypesCacheTable retains a non-nil ephemeralArena.
	for i := range selectOutputTypesCacheTable {
		if entry := selectOutputTypesCacheTable[i].Load(); entry != nil && entry.sel != nil {
			if entry.sel.ephemeralArena != nil {
				t.Fatalf("selectOutputTypesCacheTable[%d] retained non-nil sel.ephemeralArena", i)
			}
		}
	}
}

func TestW22_SelectInCustomSearchPathDoesNotCacheEphemeralArena(t *testing.T) {
	_, conn := w11_2_openTestConnector(t)
	sess, err := conn.OpenDirectSession()
	if err != nil {
		t.Fatalf("OpenDirectSession: %v", err)
	}
	defer sess.Close()

	ctx := context.Background()
	if _, err := sess.ExecDirect(ctx, `CREATE SCHEMA w22_sp`, nil, nil); err != nil {
		t.Fatalf("CREATE SCHEMA w22_sp: %v", err)
	}
	if _, err := sess.ExecDirect(ctx, `SET search_path TO w22_sp`, nil, nil); err != nil {
		t.Fatalf("SET search_path: %v", err)
	}

	const totalRows = 300
	w22SeedAccountsTable(t, sess, "w22_sp_accounts", totalRows)

	ids := makeW22IDRange(w22AccountBaseID, 256)
	q := buildW22SelectInQuery("w22_sp_accounts", ids, "FOR UPDATE")
	if len(q) <= maxAutoParamSQLLen {
		t.Fatalf("expected oversized SQL > %d bytes, got %d", maxAutoParamSQLLen, len(q))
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

	// Verify neither the original SelectStmt nor resolveSelect's shallow copy
	// was stored in selectOutputTypesCacheTable, and no cached entry retains
	// a non-nil ephemeralArena.
	for i := range selectOutputTypesCacheTable {
		entry := selectOutputTypesCacheTable[i].Load()
		if entry == nil {
			continue
		}
		if entry.sel != nil && entry.sel.ephemeralArena != nil {
			t.Fatalf("selectOutputTypesCacheTable[%d] retained non-nil sel.ephemeralArena", i)
		}
		if entry.fromName == "w22_sp_accounts" || entry.fromName == "w22_sp.w22_sp_accounts" {
			t.Fatalf("selectOutputTypesCacheTable[%d] retained ephemeral search_path SelectStmt (fromName=%q)", i, entry.fromName)
		}
	}
}

func TestW22_SelectInConcurrentRace(t *testing.T) {
	_, conn := w11_2_openTestConnector(t)
	ctx := context.Background()

	const totalRows = 1200
	setupSess, err := conn.OpenDirectSession()
	if err != nil {
		t.Fatalf("OpenDirectSession(setup): %v", err)
	}
	w22SeedAccountsTable(t, setupSess, "w22_race_accounts", totalRows)
	_ = setupSess.Close()

	const workers = 8
	const iters = 6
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
				startOffset := (workerID*17 + it*23) % 160
				ids := makeW22IDRange(w22AccountBaseID+int64(startOffset), 1024)

				switch it % 4 {
				case 0:
					// Oversized SELECT ... WHERE id IN (...) FOR UPDATE inside tx.
					q := buildW22SelectInQuery("w22_race_accounts", ids, "FOR UPDATE")
					if err := sess.BeginTx(ctx, driver.TxOptions{}); err != nil {
						errCh <- fmt.Errorf("w%d it%d BeginTx: %v", workerID, it, err)
						return
					}
					var count int
					_, err := sess.QueryDirect(ctx, q, nil, nil, nil, func(vals []query.Value) error {
						id := vals[0].I64
						bal := vals[1].I64
						idx := int(id - w22AccountBaseID)
						wantBal := int64((idx+1)*100 + (idx % 17))
						if idx < startOffset || idx >= startOffset+1024 || bal != wantBal {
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
					if count != 1024 {
						errCh <- fmt.Errorf("w%d it%d IN FOR UPDATE count=%d, want 1024", workerID, it, count)
						return
					}

				case 1:
					// Multiple IN (...) predicates with disjoint group filter.
					wantGrp := int64(workerID % 8)
					grps := []int64{wantGrp, wantGrp + 8}
					q := buildW22SelectMultiInQuery("w22_race_accounts", ids, grps, "")
					var count int
					_, err := sess.QueryDirect(ctx, q, nil, nil, nil, func(vals []query.Value) error {
						idx := int(vals[0].I64 - w22AccountBaseID)
						if idx < startOffset || idx >= startOffset+1024 {
							return fmt.Errorf("multi-IN id out of range: idx=%d", idx)
						}
						if int64(idx%8) != wantGrp {
							return fmt.Errorf("multi-IN grp mismatch: idx=%d grp=%d want=%d", idx, idx%16, wantGrp)
						}
						count++
						return nil
					})
					if err != nil {
						errCh <- fmt.Errorf("w%d it%d multi-IN: %v", workerID, it, err)
						return
					}
					if count != 128 {
						errCh <- fmt.Errorf("w%d it%d multi-IN count=%d, want 128", workerID, it, count)
						return
					}

				case 2:
					// NOT IN (...)
					q := buildW22SelectNotInQuery("w22_race_accounts", ids, "")
					var count int
					_, err := sess.QueryDirect(ctx, q, nil, nil, nil, func(vals []query.Value) error {
						idx := int(vals[0].I64 - w22AccountBaseID)
						if idx >= startOffset && idx < startOffset+1024 {
							return fmt.Errorf("NOT IN returned excluded idx=%d", idx)
						}
						count++
						return nil
					})
					if err != nil {
						errCh <- fmt.Errorf("w%d it%d NOT IN: %v", workerID, it, err)
						return
					}
					if count != totalRows-1024 {
						errCh <- fmt.Errorf("w%d it%d NOT IN count=%d, want %d", workerID, it, count, totalRows-1024)
						return
					}

				case 3:
					// IN (...) with residual AND + ORDER BY + LIMIT.
					q := buildW22SelectInQuery("w22_race_accounts", ids, "AND balance >= 20000 ORDER BY balance DESC LIMIT 20")
					var count int
					prevBal := int64(1<<62 - 1)
					_, err := sess.QueryDirect(ctx, q, nil, nil, nil, func(vals []query.Value) error {
						bal := vals[1].I64
						if bal < 20000 || bal > prevBal {
							return fmt.Errorf("order/filter violation: bal=%d prev=%d", bal, prevBal)
						}
						prevBal = bal
						count++
						return nil
					})
					if err != nil {
						errCh <- fmt.Errorf("w%d it%d residual ORDER/LIMIT: %v", workerID, it, err)
						return
					}
					if count != 20 {
						errCh <- fmt.Errorf("w%d it%d residual ORDER/LIMIT count=%d, want 20", workerID, it, count)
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

func BenchmarkW22_SelectInPool(b *testing.B) {
	_, conn := w11_2_openTestConnector(b)
	sess, err := conn.OpenDirectSession()
	if err != nil {
		b.Fatalf("OpenDirectSession: %v", err)
	}
	defer sess.Close()

	w22SeedAccountsTable(b, sess, "w22_bench_accounts", 1024)
	ctx := context.Background()

	for _, idCount := range []int{256, 1024} {
		ids := makeW22IDRange(w22AccountBaseID, idCount)
		q := buildW22SelectInQuery("w22_bench_accounts", ids, "FOR UPDATE")
		if len(q) <= maxAutoParamSQLLen {
			b.Fatalf("expected %d-ID query > %d bytes, got %d", idCount, maxAutoParamSQLLen, len(q))
		}

		b.Run(fmt.Sprintf("%d_ids/parse_no_arena", idCount), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				stmt, err := parseSQL(q, true)
				if err != nil || stmt == nil {
					b.Fatalf("parseSQL: %v", err)
				}
			}
		})

		b.Run(fmt.Sprintf("%d_ids/parse_lit_arena", idCount), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				arena := acquireParserLitArena()
				stmt, err := parseSQLWithLitArena(q, true, arena)
				if err != nil || stmt == nil {
					arena.release()
					b.Fatalf("parseSQLWithLitArena: %v", err)
				}
				arena.release()
			}
		})

		b.Run(fmt.Sprintf("%d_ids/e2e_unpooled", idCount), func(b *testing.B) {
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
				if err != nil || n != int64(idCount) {
					_ = sess.Rollback()
					b.Fatalf("QueryDirect(unpooled): n=%d err=%v", n, err)
				}
				if err := sess.Commit(); err != nil {
					b.Fatalf("Commit: %v", err)
				}
			}
		})

		b.Run(fmt.Sprintf("%d_ids/e2e_pooled_arena", idCount), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if err := sess.BeginTx(ctx, driver.TxOptions{}); err != nil {
					b.Fatalf("BeginTx: %v", err)
				}
				n, err := sess.QueryDirect(ctx, q, nil, nil, nil, func(_ []query.Value) error { return nil })
				if err != nil || n != int64(idCount) {
					_ = sess.Rollback()
					b.Fatalf("QueryDirect(pooled): n=%d err=%v", n, err)
				}
				if err := sess.Commit(); err != nil {
					b.Fatalf("Commit: %v", err)
				}
			}
		})
	}
}
