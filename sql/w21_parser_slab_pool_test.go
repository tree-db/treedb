package sql

import (
	"context"
	"fmt"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"

	"treedb.dev/query"
)

func buildW21InsertUnionValues(table string, baseA, rowsA, baseB, rowsB int) string {
	var b strings.Builder
	b.Grow((rowsA+rowsB)*128 + 256)
	fmt.Fprintf(&b, "INSERT INTO %s (id, big_num, small_num, flag, score, label, raw, note) VALUES ", table)
	writeRows := func(base, count int) {
		for i := 0; i < count; i++ {
			if i > 0 {
				b.WriteString(", ")
			}
			id := base + i
			bigNum := int64(100000 + id*37)
			if i%3 == 0 {
				bigNum = -bigNum
			}
			smallNum := int64((i % 17) - 5)
			flag := i%2 == 0
			score := float64(id) + 0.25
			rawHex := fmt.Sprintf("%08x", uint32(id*2654435761))
			label := fmt.Sprintf("row_%05d_%s", id, strings.Repeat("x", 16))
			note := "NULL"
			if i%4 != 0 {
				note = fmt.Sprintf("'note_%d'", id)
			}
			fmt.Fprintf(&b, "(%d, %d, %d, %t, %.2f, '%s', '\\x%s', %s)",
				id, bigNum, smallNum, flag, score, label, rawHex, note)
		}
	}
	writeRows(baseA, rowsA)
	b.WriteString(" UNION ALL VALUES ")
	writeRows(baseB, rowsB)
	return b.String()
}

func buildW21RaggedInsert(table string, rowCount int) string {
	var b strings.Builder
	b.Grow(rowCount*64 + 128)
	fmt.Fprintf(&b, "INSERT INTO %s VALUES ", table)
	for i := 0; i < rowCount; i++ {
		if i > 0 {
			b.WriteString(", ")
		}
		width := 3 + (i % 5)
		b.WriteByte('(')
		for c := 0; c < width; c++ {
			if c > 0 {
				b.WriteString(", ")
			}
			fmt.Fprintf(&b, "%d", i*100+c)
		}
		b.WriteByte(')')
	}
	return b.String()
}

func buildW21WideSingleRowInsert(table string, cols int) string {
	var b strings.Builder
	b.Grow(cols*10 + 128)
	fmt.Fprintf(&b, "INSERT INTO %s VALUES (", table)
	for c := 0; c < cols; c++ {
		if c > 0 {
			b.WriteString(", ")
		}
		fmt.Fprintf(&b, "%d", c+1000)
	}
	b.WriteString("), (")
	for c := 0; c < cols; c++ {
		if c > 0 {
			b.WriteString(", ")
		}
		fmt.Fprintf(&b, "%d", c+2000)
	}
	b.WriteString("), (")
	for c := 0; c < cols; c++ {
		if c > 0 {
			b.WriteString(", ")
		}
		fmt.Fprintf(&b, "%d", c+3000)
	}
	b.WriteByte(')')
	return b.String()
}

func buildW21MultiValuesJoinInsert(table string, rows int) string {
	var b strings.Builder
	b.Grow(rows*64 + 256)
	fmt.Fprintf(&b, "INSERT INTO %s (id, v) SELECT v1.id, v1.x + v2.y FROM (VALUES ", table)
	for i := 0; i < rows; i++ {
		if i > 0 {
			b.WriteString(", ")
		}
		fmt.Fprintf(&b, "(%d, %d)", i+1, (i+1)*10)
	}
	b.WriteString(") AS v1(id, x) JOIN (VALUES ")
	for i := 0; i < rows; i++ {
		if i > 0 {
			b.WriteString(", ")
		}
		fmt.Fprintf(&b, "(%d, %d)", i+1, (i+1)*100)
	}
	b.WriteString(") AS v2(id, y) ON v1.id = v2.id")
	return b.String()
}

func TestW21_ParserSlabPoolASTParity(t *testing.T) {
	cases := []struct {
		name string
		sql  string
	}{
		{
			name: "insert_260_rows_slab",
			sql:  buildW18OversizedInsert("w21_t", 100000, 260),
		},
		{
			name: "insert_600_rows_slab_growth",
			sql:  buildW18OversizedInsert("w21_t", 200000, 600),
		},
		{
			name: "insert_union_all_values",
			sql:  buildW21InsertUnionValues("w21_t", 300000, 150, 400000, 160),
		},
		{
			name: "update_from_values_300_rows",
			sql:  buildW18OversizedUpdateValues("w21_t", 500000, 300),
		},
		{
			name: "multi_values_join_insert",
			sql:  buildW21MultiValuesJoinInsert("w21_t", 280),
		},
		{
			name: "ragged_rows_no_col_list",
			sql:  buildW21RaggedInsert("w21_t", 270),
		},
		{
			name: "wide_row_exceeding_expr_chunk_cap",
			sql:  buildW21WideSingleRowInsert("w21_t", parserLitArenaExprChunkCap+128),
		},
	}

	// Reuse a single arena across all cases to verify zero cross-parse aliasing
	// or stale slot leakage after release.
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
			// Re-acquire from pool or continue using arena cleanly.
			arena = acquireParserLitArena()
		})
	}
	arena.release()

	// Verify Parse() and ParseUncached() remain completely independent of arena churn.
	sample := buildW21InsertUnionValues("w21_pub", 1000, 40, 2000, 40)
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
		_, err := parseSQLWithLitArena(buildW18OversizedInsert("w21_churn", i*1000, 300), true, a)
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

func TestW21_ParserArenaSlabReleaseClearsAndCaps(t *testing.T) {
	a := &parserLitArena{}
	lit := &LiteralExpr{Val: query.Int64Value(123456)}

	// 1. Allocate > parserLitArenaMaxExprChunks full slabs; overflow must be unpooled.
	totalExprSlabs := parserLitArenaMaxExprChunks + 4
	for i := 0; i < totalExprSlabs; i++ {
		s := a.allocExprSlab(parserLitArenaExprChunkCap)
		if len(s) != parserLitArenaExprChunkCap || cap(s) != parserLitArenaExprChunkCap {
			t.Fatalf("slab %d: len=%d cap=%d, want %d", i, len(s), cap(s), parserLitArenaExprChunkCap)
		}
		for j := range s {
			s[j] = lit
		}
	}
	if len(a.exprChunks) != parserLitArenaMaxExprChunks {
		t.Fatalf("len(a.exprChunks) = %d, want %d", len(a.exprChunks), parserLitArenaMaxExprChunks)
	}
	// Oversized single slab (> parserLitArenaExprChunkCap) must be unpooled.
	huge := a.allocExprSlab(parserLitArenaExprChunkCap + 17)
	if len(huge) != parserLitArenaExprChunkCap+17 {
		t.Fatalf("huge slab len = %d, want %d", len(huge), parserLitArenaExprChunkCap+17)
	}
	if len(a.exprChunks) != parserLitArenaMaxExprChunks {
		t.Fatalf("len(a.exprChunks) grew after huge slab: %d", len(a.exprChunks))
	}

	// 2. Allocate > parserLitArenaMaxRowSlices row slices and mutate via append
	// while arena's stored slice header still has len == 0.
	totalRowSlices := parserLitArenaMaxRowSlices + 4
	for i := 0; i < totalRowSlices; i++ {
		rows, idx := a.allocRowSlice()
		if i < parserLitArenaMaxRowSlices {
			if idx != i {
				t.Fatalf("rowSlice %d: idx=%d, want %d", i, idx, i)
			}
			if len(rows) != 0 || cap(rows) != parserLitArenaRowSliceInitCap {
				t.Fatalf("rowSlice %d: len=%d cap=%d, want 0/%d", i, len(rows), cap(rows), parserLitArenaRowSliceInitCap)
			}
			// Append within initial cap: local rows.len grows while a.rowSlices[idx].len stays 0.
			rows = append(rows, []Expr{lit}, []Expr{lit})
			if len(a.rowSlices[idx]) != 0 {
				t.Fatalf("expected arena stored rowSlices[%d] len == 0, got %d", idx, len(a.rowSlices[idx]))
			}
			if i == 1 {
				// Grow within max cap and retain.
				for len(rows) < 600 {
					rows = append(rows, []Expr{lit})
				}
				a.retainRowSlice(idx, rows)
				if cap(a.rowSlices[idx]) < 600 || cap(a.rowSlices[idx]) > parserLitArenaRowSliceMaxCap {
					t.Fatalf("retained cap = %d, want in [600, %d]", cap(a.rowSlices[idx]), parserLitArenaRowSliceMaxCap)
				}
			}
			if i == 2 {
				// Grow beyond max cap; retainRowSlice must NOT retain oversized backing array.
				prevCap := cap(a.rowSlices[idx])
				for len(rows) < parserLitArenaRowSliceMaxCap+100 {
					rows = append(rows, []Expr{lit})
				}
				a.retainRowSlice(idx, rows)
				if cap(a.rowSlices[idx]) != prevCap {
					t.Fatalf("oversized rowSlice was retained: cap=%d, want %d", cap(a.rowSlices[idx]), prevCap)
				}
			}
		} else {
			if idx != -1 || rows != nil {
				t.Fatalf("overflow rowSlice %d: got (len=%d, idx=%d), want (nil, -1)", i, len(rows), idx)
			}
		}
	}

	// Manually append extra entries beyond caps to verify release() truncates and nils backing slots.
	extraExpr := make([]Expr, 8, parserLitArenaExprChunkCap)
	extraExpr[0] = lit
	a.exprChunks = append(a.exprChunks, extraExpr)
	a.exprCur = len(a.exprChunks)
	origExprAll := a.exprChunks[:len(a.exprChunks):cap(a.exprChunks)]

	oversizedRowBuf := make([][]Expr, 0, parserLitArenaRowSliceMaxCap+64)
	oversizedRowBuf = append(oversizedRowBuf, []Expr{lit})
	a.rowSlices[3] = oversizedRowBuf[:0]

	extraRow := make([][]Expr, 0, parserLitArenaRowSliceInitCap)
	extraRow = append(extraRow, []Expr{lit})
	a.rowSlices = append(a.rowSlices, extraRow[:0])
	a.rowSliceCur = len(a.rowSlices)
	origRowAll := a.rowSlices[:len(a.rowSlices):cap(a.rowSlices)]

	a.release()

	// Verify exprChunks cleared full-cap and capped.
	if a.exprCur != 0 {
		t.Fatalf("a.exprCur after release = %d, want 0", a.exprCur)
	}
	if len(a.exprChunks) != parserLitArenaMaxExprChunks {
		t.Fatalf("len(a.exprChunks) after release = %d, want %d", len(a.exprChunks), parserLitArenaMaxExprChunks)
	}
	for i, ch := range a.exprChunks {
		if len(ch) != 0 {
			t.Fatalf("exprChunks[%d] len = %d, want 0", i, len(ch))
		}
		full := ch[:cap(ch)]
		for j, e := range full {
			if e != nil {
				t.Fatalf("exprChunks[%d][%d] not cleared after release: %v", i, j, e)
			}
		}
	}
	if origExprAll[parserLitArenaMaxExprChunks] != nil {
		t.Fatalf("truncated exprChunks backing slot not nil'd")
	}

	// Verify rowSlices cleared full-cap (even though stored len was 0!) and capped.
	if a.rowSliceCur != 0 {
		t.Fatalf("a.rowSliceCur after release = %d, want 0", a.rowSliceCur)
	}
	if len(a.rowSlices) != parserLitArenaMaxRowSlices {
		t.Fatalf("len(a.rowSlices) after release = %d, want %d", len(a.rowSlices), parserLitArenaMaxRowSlices)
	}
	for i, buf := range a.rowSlices {
		if i == 3 {
			if buf != nil {
				t.Fatalf("oversized rowSlices[3] not dropped on release (cap=%d)", cap(buf))
			}
			// Verify oversized backing array was also cleared before dropping.
			if oversizedRowBuf[:1][0] != nil {
				t.Fatalf("oversizedRowBuf slot 0 not cleared before dropping")
			}
			continue
		}
		if len(buf) != 0 {
			t.Fatalf("rowSlices[%d] len = %d, want 0", i, len(buf))
		}
		if cap(buf) > parserLitArenaRowSliceMaxCap {
			t.Fatalf("rowSlices[%d] cap = %d exceeds max %d", i, cap(buf), parserLitArenaRowSliceMaxCap)
		}
		full := buf[:cap(buf)]
		for j, r := range full {
			if r != nil {
				t.Fatalf("rowSlices[%d][%d] not cleared after release (full-cap clear missing!)", i, j)
			}
		}
	}
	if origRowAll[parserLitArenaMaxRowSlices] != nil {
		t.Fatalf("truncated rowSlices backing slot not nil'd")
	}

	// Re-allocating a nil'd rowSlices slot must cleanly re-initialize.
	reinit := &parserLitArena{
		rowSlices: [][][]Expr{nil},
	}
	buf, idx := reinit.allocRowSlice()
	if idx != 0 || cap(buf) != parserLitArenaRowSliceInitCap {
		t.Fatalf("re-alloc nil rowSlice slot: idx=%d cap=%d", idx, cap(buf))
	}
	reinit.release()
}

func TestW21_ParserSlabPoolMultiValuesExecution(t *testing.T) {
	_, conn := w11_2_openTestConnector(t)
	sess, err := conn.OpenDirectSession()
	if err != nil {
		t.Fatalf("OpenDirectSession: %v", err)
	}
	defer sess.Close()

	ctx := context.Background()
	if _, err := sess.ExecDirect(ctx, `
		CREATE TABLE w21_exec (
			id BIGINT PRIMARY KEY,
			big_num BIGINT,
			small_num BIGINT,
			flag BOOLEAN,
			score DOUBLE PRECISION,
			label TEXT,
			raw BYTEA,
			note TEXT
		) ENGINE=row
	`, nil, nil); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}

	// 1. Oversized INSERT ... VALUES ... UNION ALL VALUES ...
	const rowsA = 140
	const rowsB = 150
	unionIns := buildW21InsertUnionValues("w21_exec", 100000, rowsA, 200000, rowsB)
	if len(unionIns) <= maxAutoParamSQLLen {
		t.Fatalf("expected oversized UNION INSERT > %d bytes, got %d", maxAutoParamSQLLen, len(unionIns))
	}
	n, err := sess.ExecDirect(ctx, unionIns, nil, nil)
	if err != nil {
		t.Fatalf("UNION INSERT: %v", err)
	}
	if n != rowsA+rowsB {
		t.Fatalf("UNION INSERT affected %d rows, want %d", n, rowsA+rowsB)
	}

	// 2. Oversized UPDATE ... FROM (VALUES ...) updating all 150 rows from batch B.
	upd := buildW18OversizedUpdateValues("w21_exec", 200000, rowsB)
	if len(upd) <= maxAutoParamSQLLen {
		t.Fatalf("expected oversized UPDATE > %d bytes, got %d", maxAutoParamSQLLen, len(upd))
	}
	n, err = sess.ExecDirect(ctx, upd, nil, nil)
	if err != nil {
		t.Fatalf("UPDATE ... FROM (VALUES ...): %v", err)
	}
	if n != rowsB {
		t.Fatalf("UPDATE affected %d rows, want %d", n, rowsB)
	}

	// 3. Oversized INSERT that fails at execution time (duplicate PK) must still release arena cleanly.
	dupIns := buildW18OversizedInsert("w21_exec", 100000, 80)
	if _, err := sess.ExecDirect(ctx, dupIns, nil, nil); err == nil {
		t.Fatalf("expected duplicate PK error on repeated oversized INSERT")
	}

	// 4. Subsequent valid oversized INSERT must succeed cleanly with reused arena.
	const rowsC = 260
	insC := buildW18OversizedInsert("w21_exec", 300000, rowsC)
	n, err = sess.ExecDirect(ctx, insC, nil, nil)
	if err != nil {
		t.Fatalf("post-error INSERT: %v", err)
	}
	if n != rowsC {
		t.Fatalf("post-error INSERT affected %d rows, want %d", n, rowsC)
	}

	// Verify exact row contents across all 3 batches.
	rows := w18ReadAllRows(t, sess, "w21_exec")
	wantTotal := rowsA + rowsB + rowsC
	if len(rows) != wantTotal {
		t.Fatalf("got %d rows, want %d", len(rows), wantTotal)
	}
	for i := 0; i < rowsA; i++ {
		w18AssertRowEqual(t, rows[i], w18ExpectedRow(100000+i, 100000))
	}
	for i := 0; i < rowsB; i++ {
		id := 200000 + i
		want := w18ExpectedRow(id, 200000)
		want.bigNum = int64(500000 + id*13)
		want.label = fmt.Sprintf("upd_%05d_%s", id, strings.Repeat("u", 20))
		want.flag = i%2 == 1
		w18AssertRowEqual(t, rows[rowsA+i], want)
	}
	for i := 0; i < rowsC; i++ {
		w18AssertRowEqual(t, rows[rowsA+rowsB+i], w18ExpectedRow(300000+i, 300000))
	}
}

func TestW21_ParserSlabPoolConcurrentRace(t *testing.T) {
	_, conn := w11_2_openTestConnector(t)
	ctx := context.Background()

	const workers = 8
	const batchesPerWorker = 4
	const rowsPerBatch = 260

	setupSess, err := conn.OpenDirectSession()
	if err != nil {
		t.Fatalf("OpenDirectSession(setup): %v", err)
	}
	for w := 0; w < workers; w++ {
		if _, err := setupSess.ExecDirect(ctx, fmt.Sprintf(`
			CREATE TABLE w21_race_%d (
				id BIGINT PRIMARY KEY,
				big_num BIGINT,
				small_num BIGINT,
				flag BOOLEAN,
				score DOUBLE PRECISION,
				label TEXT,
				raw BYTEA,
				note TEXT
			) ENGINE=row
		`, w), nil, nil); err != nil {
			_ = setupSess.Close()
			t.Fatalf("CREATE TABLE w21_race_%d: %v", w, err)
		}
	}
	_ = setupSess.Close()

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
			tbl := fmt.Sprintf("w21_race_%d", workerID)
			for b := 0; b < batchesPerWorker; b++ {
				baseID := (workerID*100000 + b*1000) + 100000
				if b%2 == 0 {
					ins := buildW18OversizedInsert(tbl, baseID, rowsPerBatch)
					if n, err := sess.ExecDirect(ctx, ins, nil, nil); err != nil || n != rowsPerBatch {
						errCh <- fmt.Errorf("worker %d batch %d INSERT: n=%d err=%v", workerID, b, n, err)
						return
					}
				} else {
					half := rowsPerBatch / 2
					ins := buildW21InsertUnionValues(tbl, baseID, half, baseID+half, rowsPerBatch-half)
					if n, err := sess.ExecDirect(ctx, ins, nil, nil); err != nil || n != rowsPerBatch {
						errCh <- fmt.Errorf("worker %d batch %d UNION INSERT: n=%d err=%v", workerID, b, n, err)
						return
					}
				}
				upd := buildW18OversizedUpdateValues(tbl, baseID, rowsPerBatch)
				if n, err := sess.ExecDirect(ctx, upd, nil, nil); err != nil || n != rowsPerBatch {
					errCh <- fmt.Errorf("worker %d batch %d UPDATE: n=%d err=%v", workerID, b, n, err)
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

	verifySess, err := conn.OpenDirectSession()
	if err != nil {
		t.Fatalf("OpenDirectSession(verify): %v", err)
	}
	defer verifySess.Close()
	for w := 0; w < workers; w++ {
		tbl := fmt.Sprintf("w21_race_%d", w)
		rows := w18ReadAllRows(t, verifySess, tbl)
		wantCount := batchesPerWorker * rowsPerBatch
		if len(rows) != wantCount {
			t.Fatalf("%s row count = %d, want %d", tbl, len(rows), wantCount)
		}
	}
}

func BenchmarkW21_ParserSlabPoolInsert(b *testing.B) {
	for _, rowCount := range []int{256, 1024} {
		q := buildW18OversizedInsert("w21_bench", 100000, rowCount)
		b.Run(fmt.Sprintf("%d_rows/no_arena", rowCount), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				stmt, err := parseSQL(q, true)
				if err != nil || stmt == nil {
					b.Fatalf("parseSQL: %v", err)
				}
			}
		})
		b.Run(fmt.Sprintf("%d_rows/lit_arena", rowCount), func(b *testing.B) {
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
	}
}

func BenchmarkW21_ParserSlabPoolUpdateValues(b *testing.B) {
	for _, rowCount := range []int{256, 1024} {
		q := buildW18OversizedUpdateValues("w21_bench", 100000, rowCount)
		b.Run(fmt.Sprintf("%d_rows/no_arena", rowCount), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				stmt, err := parseSQL(q, true)
				if err != nil || stmt == nil {
					b.Fatalf("parseSQL: %v", err)
				}
			}
		})
		b.Run(fmt.Sprintf("%d_rows/lit_arena", rowCount), func(b *testing.B) {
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
	}
}
