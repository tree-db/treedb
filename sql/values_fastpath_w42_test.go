package sql

import (
	"math"
	"strings"
	"testing"

	"treedb.dev/query"
)

func TestW42_ParseFastPosInt64(t *testing.T) {
	cases := []struct {
		raw  string
		want int64
		ok   bool
	}{
		{"", 0, false},
		{"0", 0, true},
		{"007", 7, true},
		{"42", 42, true},
		{"999999999999999999", 999999999999999999, true}, // 18 digits
		{"1000000000000000000", 0, false},                // 19 digits -> fallback
		{"9223372036854775807", 0, false},                // MaxInt64 (19 digits)
		{"9223372036854775808", 0, false},                // -MinInt64 abs (19 digits)
		{"-1", 0, false},
		{"1a", 0, false},
		{"1.0", 0, false},
	}
	for _, tc := range cases {
		got, ok := parseFastPosInt64(tc.raw)
		if ok != tc.ok || got != tc.want {
			t.Fatalf("parseFastPosInt64(%q) = (%d, %v), want (%d, %v)", tc.raw, got, ok, tc.want, tc.ok)
		}
	}
}

func assertLitValueEqual(t *testing.T, label string, e Expr, want query.Value) {
	t.Helper()
	lit, ok := e.(*LiteralExpr)
	if !ok {
		t.Fatalf("%s: got %T, want *LiteralExpr(%+v)", label, e, want)
	}
	if lit.Val.Kind != want.Kind {
		t.Fatalf("%s: kind = %v, want %v (got=%+v want=%+v)", label, lit.Val.Kind, want.Kind, lit.Val, want)
	}
	switch want.Kind {
	case query.KindNull:
	case query.KindBool:
		if lit.Val.Bool != want.Bool {
			t.Fatalf("%s: bool = %v, want %v", label, lit.Val.Bool, want.Bool)
		}
	case query.KindInt64:
		if lit.Val.I64 != want.I64 {
			t.Fatalf("%s: i64 = %d, want %d", label, lit.Val.I64, want.I64)
		}
	case query.KindUint64:
		if lit.Val.U64 != want.U64 {
			t.Fatalf("%s: u64 = %d, want %d", label, lit.Val.U64, want.U64)
		}
	case query.KindFloat64:
		if lit.Val.F64 != want.F64 {
			t.Fatalf("%s: f64 = %v, want %v", label, lit.Val.F64, want.F64)
		}
	case query.KindString:
		if string(lit.Val.Bytes) != string(want.Bytes) {
			t.Fatalf("%s: str = %q, want %q", label, lit.Val.Bytes, want.Bytes)
		}
	default:
		t.Fatalf("%s: unexpected kind %v", label, want.Kind)
	}
}

func TestW42_ValuesFastPath_InsertAndUpdateFromValuesParity(t *testing.T) {
	wantRow := []query.Value{
		query.Int64Value(1),
		query.Int64Value(0),
		query.Int64Value(-50),
		query.Int64Value(999999999999999999),  // 18 digits
		query.Int64Value(-999999999999999999), // -18 digits
		query.Int64Value(math.MaxInt64),       // 19 digits
		query.Int64Value(math.MinInt64),       // -MinInt64 fallback
		query.Uint64Value(math.MaxUint64),     // uint64 fallback
		query.Float64Value(1e25),              // float64 fallback
		query.StringValue("it's ok"),          // doubled quote escape
		query.StringValue("line1\nline2"),     // E'...'
		query.StringValue("raw'dollar"),       // $$...$$
		query.BoolValue(true),
		query.BoolValue(false),
		query.NullValue(),
	}

	rowSQL := `(1, 0, -50, 999999999999999999, -999999999999999999, 9223372036854775807, -9223372036854775808, 18446744073709551615, 10000000000000000000000000, 'it''s ok', E'line1\nline2', $$raw'dollar$$, TRUE, FALSE, NULL)`

	// 1. INSERT with explicit column list (colHint / slab path).
	cols := "c1,c2,c3,c4,c5,c6,c7,c8,c9,c10,c11,c12,c13,c14,c15"
	insStmt, err := Parse("INSERT INTO t (" + cols + ") VALUES " + rowSQL + ", " + rowSQL)
	if err != nil {
		t.Fatalf("Parse(INSERT explicit cols): %v", err)
	}
	ins := insStmt.(*InsertStmt)
	if len(ins.Rows) != 2 {
		t.Fatalf("INSERT rows = %d, want 2", len(ins.Rows))
	}
	for rIdx, row := range ins.Rows {
		if len(row) != len(wantRow) {
			t.Fatalf("INSERT row %d len = %d, want %d", rIdx, len(row), len(wantRow))
		}
		for cIdx, want := range wantRow {
			assertLitValueEqual(t, "INSERT explicit", row[cIdx], want)
		}
	}

	// 2. INSERT without explicit column list (ragged slab path).
	ragStmt, err := Parse("INSERT INTO t VALUES " + rowSQL)
	if err != nil {
		t.Fatalf("Parse(INSERT ragged): %v", err)
	}
	rag := ragStmt.(*InsertStmt)
	if len(rag.Rows) != 1 || len(rag.Rows[0]) != len(wantRow) {
		t.Fatalf("INSERT ragged shape = %d rows", len(rag.Rows))
	}
	for cIdx, want := range wantRow {
		assertLitValueEqual(t, "INSERT ragged", rag.Rows[0][cIdx], want)
	}

	// 3. UPDATE ... FROM (VALUES ...) (parseValuesListOnly path).
	updSQL := "UPDATE t SET c1 = v.c1 FROM (VALUES " + rowSQL + ", " + rowSQL + ") AS v(" + cols + ") WHERE t.c1 = v.c1"
	updStmt, err := Parse(updSQL)
	if err != nil {
		t.Fatalf("Parse(UPDATE FROM VALUES): %v", err)
	}
	upd := updStmt.(*UpdateStmt)
	if upd.From == nil || upd.From.Subquery == nil || len(upd.From.Subquery.Values) != 2 {
		t.Fatalf("UPDATE From.Subquery.Values missing or wrong row count: %+v", upd.From)
	}
	for rIdx, row := range upd.From.Subquery.Values {
		if len(row) != len(wantRow) {
			t.Fatalf("UPDATE row %d len = %d, want %d", rIdx, len(row), len(wantRow))
		}
		for cIdx, want := range wantRow {
			assertLitValueEqual(t, "UPDATE VALUES", row[cIdx], want)
		}
	}

	// 4. Compound expressions after TokMinus/TokInt must fall through cleanly without corrupting lexer state.
	compoundSQL := "INSERT INTO t (a,b,c,d,e,f,g) VALUES (-5 + 1, -5::bigint, 1::bigint, -(5), -(1234567890123456789), -0, 7)"
	compStmt, err := Parse(compoundSQL)
	if err != nil {
		t.Fatalf("Parse(compound): %v", err)
	}
	comp := compStmt.(*InsertStmt)
	if len(comp.Rows) != 1 || len(comp.Rows[0]) != 7 {
		t.Fatalf("compound row len = %d, want 7", len(comp.Rows[0]))
	}
	if _, ok := comp.Rows[0][0].(*BinaryExpr); !ok {
		t.Fatalf("col 0 (-5 + 1): got %T, want *BinaryExpr", comp.Rows[0][0])
	}
	// PostgreSQL precedence: -5::bigint binds cast tighter than unary minus -> -(5::bigint).
	if u, ok := comp.Rows[0][1].(*UnaryExpr); !ok {
		t.Fatalf("col 1 (-5::bigint): got %T, want *UnaryExpr", comp.Rows[0][1])
	} else if _, ok := u.Child.(*CastExpr); !ok {
		t.Fatalf("col 1 (-5::bigint) inner: got %T, want *CastExpr", u.Child)
	}
	if _, ok := comp.Rows[0][2].(*CastExpr); !ok {
		t.Fatalf("col 2 (1::bigint): got %T, want *CastExpr", comp.Rows[0][2])
	}
	assertLitValueEqual(t, "col 3 (-(5))", comp.Rows[0][3], query.Int64Value(-5))
	assertLitValueEqual(t, "col 4 (-(1234567890123456789))", comp.Rows[0][4], query.Int64Value(-1234567890123456789))
	assertLitValueEqual(t, "col 5 (-0)", comp.Rows[0][5], query.Int64Value(0))
	assertLitValueEqual(t, "col 6 (7)", comp.Rows[0][6], query.Int64Value(7))

	// 5. CURRENT_TIMESTAMP detection must still trigger when non-literal expressions appear.
	tsStmt, err := Parse("INSERT INTO t (a, b, c) VALUES (1, -2, CURRENT_TIMESTAMP)")
	if err != nil {
		t.Fatalf("Parse(CURRENT_TIMESTAMP): %v", err)
	}
	tsIns := tsStmt.(*InsertStmt)
	if !tsIns.hasCurrentTimestamp {
		t.Fatal("expected hasCurrentTimestamp == true")
	}
	tsRagStmt, err := Parse("INSERT INTO t VALUES (1, 'x', CURRENT_TIMESTAMP)")
	if err != nil {
		t.Fatalf("Parse(CURRENT_TIMESTAMP ragged): %v", err)
	}
	if !tsRagStmt.(*InsertStmt).hasCurrentTimestamp {
		t.Fatal("expected ragged hasCurrentTimestamp == true")
	}

	// 6. Verify parseExprRowExact paths directly (both colHint > 0 and stackBuf colHint == 0).
	for _, hint := range []int{0, 4} {
		p := &parser{lex: NewLexer(rowSQL)}
		p.advance()
		var hasTS bool
		row, err := p.parseExprRowExact(hint, &hasTS)
		if err != nil {
			t.Fatalf("parseExprRowExact(hint=%d): %v", hint, err)
		}
		if hasTS {
			t.Fatalf("parseExprRowExact(hint=%d): unexpected hasTS=true", hint)
		}
		if len(row) != len(wantRow) {
			t.Fatalf("parseExprRowExact(hint=%d): len=%d want=%d", hint, len(row), len(wantRow))
		}
		for cIdx, want := range wantRow {
			assertLitValueEqual(t, "parseExprRowExact", row[cIdx], want)
		}
	}

	// 7. Syntax errors & trailing tokens must still fail cleanly.
	badSQLs := []string{
		"INSERT INTO t (a, b) VALUES (1, -)",
		"INSERT INTO t (a, b) VALUES (-5 6)",
		"INSERT INTO t (a) VALUES (1 trailing)",
		"INSERT INTO t (a) VALUES ('unterminated)",
		"INSERT INTO t (a) VALUES (1, )",
		"UPDATE t SET a = v.a FROM (VALUES (-5 6)) AS v(a) WHERE t.a = v.a",
		"UPDATE t SET a = v.a FROM (VALUES ()) AS v(a) WHERE t.a = v.a",
	}
	for _, bad := range badSQLs {
		if _, err := Parse(bad); err == nil {
			t.Fatalf("Parse(%q) unexpectedly succeeded", bad)
		}
	}

	// 8. Multi-row INSERT sanity (exercises slab growth alongside fast path).
	var sb strings.Builder
	sb.WriteString("INSERT INTO t (a, b, c) VALUES ")
	for i := 0; i < 64; i++ {
		if i > 0 {
			sb.WriteByte(',')
		}
		sb.WriteString("(1, -2, 'ok')")
	}
	bigStmt, err := Parse(sb.String())
	if err != nil {
		t.Fatalf("Parse(multi-row): %v", err)
	}
	if len(bigStmt.(*InsertStmt).Rows) != 64 {
		t.Fatalf("multi-row len = %d, want 64", len(bigStmt.(*InsertStmt).Rows))
	}
}
