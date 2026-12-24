package sql

import (
	"fmt"
	"math"
	"strings"
	"sync"
	"testing"

	"treedb.dev/query"
)

func w6c2BuildInsertMultiRowSQL(rows int, withCols bool) string {
	var sb strings.Builder
	sb.Grow(rows * 32)
	if withCols {
		sb.WriteString("INSERT INTO accounts (id, delta, tag, active) VALUES ")
	} else {
		sb.WriteString("INSERT INTO accounts VALUES ")
	}
	for i := 0; i < rows; i++ {
		if i > 0 {
			sb.WriteByte(',')
		}
		id := i + 1
		delta := (i % 1000) - 500
		tag := i % 100
		active := "true"
		if i%3 == 0 {
			active = "false"
		} else if i%5 == 0 {
			active = "NULL"
		}
		fmt.Fprintf(&sb, "(%d, %d, %d, %s)", id, delta, tag, active)
	}
	return sb.String()
}

func w6c2BuildValuesMultiRowSQL(rows int) string {
	var sb strings.Builder
	sb.Grow(rows * 24)
	sb.WriteString("VALUES ")
	for i := 0; i < rows; i++ {
		if i > 0 {
			sb.WriteByte(',')
		}
		delta := (i % 1000) - 500
		fmt.Fprintf(&sb, "(%d, %d, %d, %d)", i+1, delta, i%256, 1000-(i%1000))
	}
	return sb.String()
}

func TestW6C2_SmallIntLiteralInterningAndImmutability(t *testing.T) {
	// Verify boundary values inside and outside [-1024, 16383], including unary
	// negation that would mutate a shared LiteralExpr if not guarded.
	sqlStr := `SELECT -1025, -1024, -1, 0, 1, 1024, 1025, 16383, 16384, -16383, -16384, -(-1), -(-1024), -(-1025), -(-16383), -9223372036854775808`
	want := []int64{
		-1025, -1024, -1, 0, 1, 1024, 1025, 16383, 16384,
		-16383, -16384, 1, 1024, 1025, 16383, math.MinInt64,
	}

	// Run concurrently under -race to verify static interned entries are never written.
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for iter := 0; iter < 50; iter++ {
				stmt, err := parseSQL(sqlStr, true)
				if err != nil {
					t.Errorf("parseSQL(intern=true): %v", err)
					return
				}
				sel := stmt.(*SelectStmt)
				if len(sel.Select) != len(want) {
					t.Errorf("select len = %d, want %d", len(sel.Select), len(want))
					return
				}
				for i, w := range want {
					lit, ok := sel.Select[i].Expr.(*LiteralExpr)
					if !ok {
						t.Errorf("col %d: got %T, want *LiteralExpr", i, sel.Select[i].Expr)
						return
					}
					if lit.Val.Kind != query.KindInt64 || lit.Val.I64 != w {
						t.Errorf("col %d: got %+v, want Int64(%d)", i, lit.Val, w)
						return
					}
				}
				// Verify static interned pointer identity for in-range values.
				if sel.Select[1].Expr.(*LiteralExpr) != &smallIntLiterals[0] {
					t.Errorf("-1024 should point to static smallIntLiterals[0]")
					return
				}
				if sel.Select[7].Expr.(*LiteralExpr) != &smallIntLiterals[maxSmallIntLiteral-minSmallIntLiteral] {
					t.Errorf("16383 should point to static smallIntLiterals[max]")
					return
				}
				if sel.Select[0].Expr.(*LiteralExpr) == &smallIntLiterals[1025-minSmallIntLiteral] {
					t.Errorf("-1025 must not alias smallIntLiterals[1025]")
					return
				}
				if sel.Select[9].Expr.(*LiteralExpr) == &smallIntLiterals[16383-minSmallIntLiteral] {
					t.Errorf("-16383 must not alias smallIntLiterals[16383]")
					return
				}
			}
		}()
	}
	wg.Wait()

	// Re-verify positive entries that were negated above were never mutated.
	for _, n := range []int64{-1024, -1, 0, 1, 1024, 1025, 16383} {
		got := smallIntLiteral(n)
		if got == nil || got.Val.Kind != query.KindInt64 || got.Val.I64 != n {
			t.Fatalf("smallIntLiteral(%d) corrupted: %+v", n, got)
		}
	}
}

func TestW6C2_ParseUncachedMutableLiteralsIsolated(t *testing.T) {
	const sqlStr = `SELECT 1, 1, -1, -1, -(-1), -42, -42, true, true, false, false, NULL, NULL`
	cache := NewParseCache(8)

	// Populate cached read-only AST first so we verify ParseUncached mutations
	// cannot corrupt cached Parse ASTs or the static intern tables.
	cachedBefore, err := cache.Parse(sqlStr)
	if err != nil {
		t.Fatalf("cache.Parse: %v", err)
	}

	mutStmt, err := ParseUncached(sqlStr)
	if err != nil {
		t.Fatalf("ParseUncached: %v", err)
	}
	mutSel := mutStmt.(*SelectStmt)
	if len(mutSel.Select) != 13 {
		t.Fatalf("select len = %d, want 13", len(mutSel.Select))
	}

	// Verify every literal occurrence in ParseUncached is a private, non-interned node.
	seen := make(map[*LiteralExpr]int, len(mutSel.Select))
	for i, item := range mutSel.Select {
		lit := item.Expr.(*LiteralExpr)
		if prev, dup := seen[lit]; dup {
			t.Fatalf("ParseUncached col %d aliases col %d LiteralExpr pointer", i, prev)
		}
		seen[lit] = i
		if lit == &nullLiteral || lit == &trueLiteral || lit == &falseLiteral {
			t.Fatalf("ParseUncached col %d returned static null/bool literal", i)
		}
		if lit.Val.Kind == query.KindInt64 && lit == smallIntLiteral(lit.Val.I64) {
			t.Fatalf("ParseUncached col %d (%d) returned static smallIntLiterals entry", i, lit.Val.I64)
		}
	}

	// Mutate the first occurrence of every literal kind (including folded negatives).
	mutSel.Select[0].Expr.(*LiteralExpr).Val = query.Int64Value(999001)  // 1
	mutSel.Select[2].Expr.(*LiteralExpr).Val = query.Int64Value(-999002) // -1
	mutSel.Select[4].Expr.(*LiteralExpr).Val = query.Int64Value(999003)  // -(-1)
	mutSel.Select[5].Expr.(*LiteralExpr).Val = query.Int64Value(-999004) // -42
	mutSel.Select[7].Expr.(*LiteralExpr).Val = query.BoolValue(false)    // true
	mutSel.Select[9].Expr.(*LiteralExpr).Val = query.BoolValue(true)     // false
	mutSel.Select[11].Expr.(*LiteralExpr).Val = query.Int64Value(999005) // NULL

	// Verify sibling occurrences in the same AST are untouched.
	if got := mutSel.Select[1].Expr.(*LiteralExpr).Val; got.Kind != query.KindInt64 || got.I64 != 1 {
		t.Fatalf("sibling 1 corrupted: %+v", got)
	}
	if got := mutSel.Select[3].Expr.(*LiteralExpr).Val; got.Kind != query.KindInt64 || got.I64 != -1 {
		t.Fatalf("sibling -1 corrupted: %+v", got)
	}
	if got := mutSel.Select[6].Expr.(*LiteralExpr).Val; got.Kind != query.KindInt64 || got.I64 != -42 {
		t.Fatalf("sibling -42 corrupted: %+v", got)
	}
	if got := mutSel.Select[8].Expr.(*LiteralExpr).Val; got.Kind != query.KindBool || !got.Bool {
		t.Fatalf("sibling true corrupted: %+v", got)
	}
	if got := mutSel.Select[10].Expr.(*LiteralExpr).Val; got.Kind != query.KindBool || got.Bool {
		t.Fatalf("sibling false corrupted: %+v", got)
	}
	if got := mutSel.Select[12].Expr.(*LiteralExpr).Val; got.Kind != query.KindNull {
		t.Fatalf("sibling NULL corrupted: %+v", got)
	}

	// Verify cached AST and fresh Parse/ParseUncached calls remain completely intact.
	freshCached, err := cache.Parse(sqlStr)
	if err != nil {
		t.Fatalf("cache.Parse after mutation: %v", err)
	}
	freshUncached, err := ParseUncached(sqlStr)
	if err != nil {
		t.Fatalf("ParseUncached after mutation: %v", err)
	}
	wantVals := []query.Value{
		query.Int64Value(1), query.Int64Value(1),
		query.Int64Value(-1), query.Int64Value(-1),
		query.Int64Value(1),
		query.Int64Value(-42), query.Int64Value(-42),
		query.BoolValue(true), query.BoolValue(true),
		query.BoolValue(false), query.BoolValue(false),
		query.NullValue(), query.NullValue(),
	}
	for label, st := range map[string]Stmt{
		"cachedBefore":  cachedBefore,
		"freshCached":   freshCached,
		"freshUncached": freshUncached,
	} {
		sel := st.(*SelectStmt)
		for i, want := range wantVals {
			got := sel.Select[i].Expr.(*LiteralExpr).Val
			if got.Kind != want.Kind || got.I64 != want.I64 || got.Bool != want.Bool {
				t.Fatalf("%s col %d corrupted: got %+v, want %+v", label, i, got, want)
			}
		}
	}
}

func TestW6C2_InsertNoColsWideThenNarrowLinearMemory(t *testing.T) {
	// Wide first row (1,024 exprs) followed by 1,000 narrow 1-expr rows
	// (total 2,024 exprs) must allocate O(total exprs), NOT O(1024 * 1000).
	const (
		wideWidth  = 1024
		narrowRows = 1000
	)
	var sb strings.Builder
	sb.WriteString("INSERT INTO t VALUES (")
	for c := 0; c < wideWidth; c++ {
		if c > 0 {
			sb.WriteByte(',')
		}
		fmt.Fprintf(&sb, "%d", c)
	}
	sb.WriteByte(')')
	for r := 0; r < narrowRows; r++ {
		fmt.Fprintf(&sb, ",(%d)", r%500)
	}
	wideThenNarrowSQL := sb.String()

	stmt, err := parseSQL(wideThenNarrowSQL, true)
	if err != nil {
		t.Fatalf("parseSQL wide-then-narrow: %v", err)
	}
	ins := stmt.(*InsertStmt)
	if len(ins.Rows) != 1+narrowRows {
		t.Fatalf("rows = %d, want %d", len(ins.Rows), 1+narrowRows)
	}
	if len(ins.Rows[0]) != wideWidth || cap(ins.Rows[0]) != wideWidth {
		t.Fatalf("row 0 len=%d cap=%d, want %d/%d", len(ins.Rows[0]), cap(ins.Rows[0]), wideWidth, wideWidth)
	}
	for r := 1; r <= narrowRows; r++ {
		if len(ins.Rows[r]) != 1 || cap(ins.Rows[r]) != 1 {
			t.Fatalf("row %d len=%d cap=%d, want 1/1", r, len(ins.Rows[r]), cap(ins.Rows[r]))
		}
		if got := ins.Rows[r][0].(*LiteralExpr).Val.I64; got != int64((r-1)%500) {
			t.Fatalf("row %d val=%d, want %d", r, got, (r-1)%500)
		}
	}

	// Verify allocated bytes per parse are strictly O(totalExprs) (well under 512 KiB;
	// reserving firstRowWidth per narrow row would allocate >16 MiB).
	res := testing.Benchmark(func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			s, err := parseSQL(wideThenNarrowSQL, true)
			if err != nil {
				b.Fatal(err)
			}
			w6c2BenchStmtSink = s
		}
	})
	if bpo := res.AllocedBytesPerOp(); bpo > 512*1024 {
		t.Fatalf("wide-then-narrow allocated %d B/op (> 512 KiB), indicates O(firstRowWidth * numRows) blowup", bpo)
	}

	// Also verify alternating narrow (1 expr) and wide (1,024 exprs) rows never
	// abandon mostly-empty slab chunks.
	var alt strings.Builder
	alt.WriteString("INSERT INTO t VALUES (1)")
	for pair := 0; pair < 20; pair++ {
		alt.WriteString(",(")
		for c := 0; c < wideWidth; c++ {
			if c > 0 {
				alt.WriteByte(',')
			}
			fmt.Fprintf(&alt, "%d", c%100)
		}
		alt.WriteString("),(1)")
	}
	altStmt, err := parseSQL(alt.String(), true)
	if err != nil {
		t.Fatalf("parseSQL alternating narrow/wide: %v", err)
	}
	altIns := altStmt.(*InsertStmt)
	if len(altIns.Rows) != 1+40 {
		t.Fatalf("alt rows = %d, want 41", len(altIns.Rows))
	}
	for i, row := range altIns.Rows {
		if cap(row) != len(row) {
			t.Fatalf("alt row %d len=%d cap=%d, want cap==len", i, len(row), cap(row))
		}
	}
}

func TestW6C2_InsertAndValuesRowSlabNoAliasingAndParseCacheHygiene(t *testing.T) {
	t.Run("single_row_insert_parse_cache_exact_capacity", func(t *testing.T) {
		cache := NewParseCache(16)
		cases := []struct {
			name    string
			sql     string
			wantLen int
		}{
			{"with_cols", `INSERT INTO t (a, b, c) VALUES (1, 'hello', NULL)`, 3},
			{"no_cols_small", `INSERT INTO t VALUES (1, -5, 'x', true, false, NULL)`, 6},
			{"no_cols_wide_18", `INSERT INTO t VALUES (1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18)`, 18},
		}
		for _, tc := range cases {
			stmt1, err := cache.Parse(tc.sql)
			if err != nil {
				t.Fatalf("%s: Parse: %v", tc.name, err)
			}
			ins := stmt1.(*InsertStmt)
			if len(ins.Rows) != 1 {
				t.Fatalf("%s: rows=%d, want 1", tc.name, len(ins.Rows))
			}
			if len(ins.Rows[0]) != tc.wantLen || cap(ins.Rows[0]) != tc.wantLen {
				t.Fatalf("%s: row len=%d cap=%d, want exact %d", tc.name, len(ins.Rows[0]), cap(ins.Rows[0]), tc.wantLen)
			}
			// ParseCache hit returns the exact cached AST.
			stmt2, err := cache.Parse(tc.sql)
			if err != nil {
				t.Fatalf("%s: cached Parse: %v", tc.name, err)
			}
			if stmt1 != stmt2 {
				t.Fatalf("%s: expected ParseCache hit to return identical Stmt pointer", tc.name)
			}
		}
	})

	t.Run("two_row_insert_and_values_no_oversized_slab_retained", func(t *testing.T) {
		// 2-row INSERT / VALUES cached in ParseCache must allocate exact per-row
		// slices rather than retaining a 64-element (1024 B) chunk slab for row 2.
		for _, tc := range []struct {
			name   string
			oneRow string
			twoRow string
		}{
			{
				name:   "insert_with_cols",
				oneRow: `INSERT INTO t (a, b) VALUES (1, 2)`,
				twoRow: `INSERT INTO t (a, b) VALUES (1, 2), (3, 4)`,
			},
			{
				name:   "insert_no_cols",
				oneRow: `INSERT INTO t VALUES (1, 2)`,
				twoRow: `INSERT INTO t VALUES (1, 2), (3, 4)`,
			},
			{
				name:   "values_source",
				oneRow: `WITH c AS (SELECT 1) VALUES (1, 2)`,
				twoRow: `WITH c AS (SELECT 1) VALUES (1, 2), (3, 4)`,
			},
		} {
			stmt, err := parseSQL(tc.twoRow, true)
			if err != nil {
				t.Fatalf("%s: parseSQL: %v", tc.name, err)
			}
			var rows [][]Expr
			if ins, ok := stmt.(*InsertStmt); ok {
				rows = ins.Rows
			} else {
				rows = stmt.(*SelectStmt).Values
			}
			if len(rows) != 2 {
				t.Fatalf("%s: rows=%d, want 2", tc.name, len(rows))
			}
			for i, r := range rows {
				if len(r) != 2 || cap(r) != 2 {
					t.Fatalf("%s: row %d len=%d cap=%d, want 2/2", tc.name, i, len(r), cap(r))
				}
			}
			// Compare 2-row vs 1-row allocated bytes: exact storage for row 2 adds
			// only ~64-80 B, whereas allocating a 64-elem []Expr slab adds >= 1024 B.
			res1 := testing.Benchmark(func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					s, err := parseSQL(tc.oneRow, true)
					if err != nil {
						b.Fatal(err)
					}
					w6c2BenchStmtSink = s
				}
			})
			res2 := testing.Benchmark(func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					s, err := parseSQL(tc.twoRow, true)
					if err != nil {
						b.Fatal(err)
					}
					w6c2BenchStmtSink = s
				}
			})
			if delta := res2.AllocedBytesPerOp() - res1.AllocedBytesPerOp(); delta >= 256 {
				t.Fatalf("%s: 2-row vs 1-row delta = %d B/op (1-row=%d, 2-row=%d), expected < 256 B/op without 64-elem slab",
					tc.name, delta, res1.AllocedBytesPerOp(), res2.AllocedBytesPerOp())
			}
		}
	})

	t.Run("multi_row_insert_no_cross_row_aliasing", func(t *testing.T) {
		const nRows = 1024
		sqlStr := w6c2BuildInsertMultiRowSQL(nRows, true)
		stmt, err := ParseUncached(sqlStr)
		if err != nil {
			t.Fatalf("ParseUncached 1024-row INSERT: %v", err)
		}
		ins := stmt.(*InsertStmt)
		if len(ins.Rows) != nRows {
			t.Fatalf("rows=%d, want %d", len(ins.Rows), nRows)
		}
		for i, row := range ins.Rows {
			if len(row) != 4 || cap(row) != 4 {
				t.Fatalf("row %d: len=%d cap=%d, want 4/4 (3-index cap-clamped)", i, len(row), cap(row))
			}
			if got := row[0].(*LiteralExpr).Val.I64; got != int64(i+1) {
				t.Fatalf("row %d col 0 = %d, want %d", i, got, i+1)
			}
			if got := row[1].(*LiteralExpr).Val.I64; got != int64((i%1000)-500) {
				t.Fatalf("row %d col 1 = %d, want %d", i, got, (i%1000)-500)
			}
		}
		// Appending to row[i] MUST NOT clobber row[i+1].
		sentinel := &LiteralExpr{Val: query.Int64Value(999999)}
		for i := 0; i < nRows-1; i++ {
			_ = append(ins.Rows[i], sentinel)
		}
		for i, row := range ins.Rows {
			if got := row[0].(*LiteralExpr).Val.I64; got != int64(i+1) {
				t.Fatalf("after append: row %d col 0 clobbered to %d, want %d", i, got, i+1)
			}
		}
	})

	t.Run("multi_row_insert_no_cols_ragged_spill", func(t *testing.T) {
		// Row 0 has width 2; subsequent rows include wider rows (3, 10, 70 cols)
		// to exercise slab spill when remaining chunk capacity is exceeded.
		var sb strings.Builder
		sb.WriteString("INSERT INTO t VALUES (1, 2)")
		for r := 0; r < 40; r++ {
			sb.WriteString(", (")
			width := 2
			if r == 31 || r == 35 {
				width = 70
			} else if r%7 == 0 {
				width = 5
			}
			for c := 0; c < width; c++ {
				if c > 0 {
					sb.WriteByte(',')
				}
				fmt.Fprintf(&sb, "%d", r*100+c)
			}
			sb.WriteByte(')')
		}
		stmt, err := ParseUncached(sb.String())
		if err != nil {
			t.Fatalf("ParseUncached ragged INSERT: %v", err)
		}
		ins := stmt.(*InsertStmt)
		if len(ins.Rows) != 41 {
			t.Fatalf("rows=%d, want 41", len(ins.Rows))
		}
		for i, row := range ins.Rows {
			if cap(row) != len(row) {
				t.Fatalf("ragged row %d: len=%d cap=%d, want cap==len", i, len(row), cap(row))
			}
		}
		if len(ins.Rows[32]) != 70 {
			t.Fatalf("row 32 len=%d, want 70", len(ins.Rows[32]))
		}
		if got := ins.Rows[32][69].(*LiteralExpr).Val.I64; got != 3169 {
			t.Fatalf("row 32 col 69 = %d, want 3169", got)
		}
	})

	t.Run("insert_values_union_and_current_timestamp", func(t *testing.T) {
		stmtTS, err := ParseUncached(`INSERT INTO t (a, ts) VALUES (1, 'x'), (2, CURRENT_TIMESTAMP)`)
		if err != nil {
			t.Fatalf("ParseUncached CURRENT_TIMESTAMP: %v", err)
		}
		if !stmtTS.(*InsertStmt).hasCurrentTimestamp {
			t.Fatalf("expected hasCurrentTimestamp=true for row 1 CURRENT_TIMESTAMP")
		}

		stmtUnion, err := ParseUncached(`INSERT INTO t (a, b) VALUES (1, -10), (2, 20), (3, NULL) UNION ALL VALUES (4, 40)`)
		if err != nil {
			t.Fatalf("ParseUncached INSERT VALUES UNION: %v", err)
		}
		insU := stmtUnion.(*InsertStmt)
		if insU.Select == nil || insU.Rows != nil {
			t.Fatalf("expected UNION rewrite to populate Select and clear Rows")
		}
		if len(insU.Select.Values) != 3 {
			t.Fatalf("LHS values rows = %d, want 3", len(insU.Select.Values))
		}
		for i, row := range insU.Select.Values {
			if len(row) != 2 || cap(row) != 2 {
				t.Fatalf("UNION row %d: len=%d cap=%d, want 2/2", i, len(row), cap(row))
			}
		}
	})

	t.Run("values_source_single_and_multi_row_no_aliasing", func(t *testing.T) {
		// WITH ... VALUES exercises (*parser).parseValuesSource directly.
		single, err := ParseUncached(`WITH c AS (SELECT 1) VALUES (1, 'a', NULL)`)
		if err != nil {
			t.Fatalf("ParseUncached 1-row VALUES source: %v", err)
		}
		sSel := single.(*SelectStmt)
		if len(sSel.Values) != 1 || len(sSel.Values[0]) != 3 || cap(sSel.Values[0]) != 3 {
			t.Fatalf("1-row VALUES source len=%d cap=%d, want 3/3", len(sSel.Values[0]), cap(sSel.Values[0]))
		}

		const nRows = 1024
		multi, err := ParseUncached("WITH c AS (SELECT 1) " + w6c2BuildValuesMultiRowSQL(nRows))
		if err != nil {
			t.Fatalf("ParseUncached 1024-row VALUES source: %v", err)
		}
		mSel := multi.(*SelectStmt)
		if len(mSel.Values) != nRows {
			t.Fatalf("VALUES source rows=%d, want %d", len(mSel.Values), nRows)
		}
		sentinel := &LiteralExpr{Val: query.Int64Value(888888)}
		for i, row := range mSel.Values {
			if len(row) != 4 || cap(row) != 4 {
				t.Fatalf("VALUES source row %d: len=%d cap=%d, want 4/4", i, len(row), cap(row))
			}
			_ = append(row, sentinel)
		}
		for i, row := range mSel.Values {
			if got := row[0].(*LiteralExpr).Val.I64; got != int64(i+1) {
				t.Fatalf("VALUES source row %d col 0 clobbered to %d, want %d", i, got, i+1)
			}
		}
	})
}

var w6c2BenchStmtSink Stmt

func BenchmarkParseInsertMultiRow_1024(b *testing.B) {
	sqlStr := w6c2BuildInsertMultiRowSQL(1024, true)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		stmt, err := parseSQL(sqlStr, true)
		if err != nil {
			b.Fatal(err)
		}
		w6c2BenchStmtSink = stmt
	}
}

func BenchmarkParseValuesMultiRow_1024(b *testing.B) {
	sqlStr := "WITH c AS (SELECT 1) " + w6c2BuildValuesMultiRowSQL(1024)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		stmt, err := parseSQL(sqlStr, true)
		if err != nil {
			b.Fatal(err)
		}
		w6c2BenchStmtSink = stmt
	}
}
