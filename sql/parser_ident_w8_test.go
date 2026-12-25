package sql

import (
	"fmt"
	"strings"
	"testing"
)

func TestW8_ParserAllocIdentSmallStmtBytesAndParity(t *testing.T) {
	// Verify 1-, 2-, 3-, and 4-part quoted/unquoted identifier parity across
	// slab growth boundaries (2 -> 8 -> 16).
	const identCount = 20
	var b strings.Builder
	b.WriteString("SELECT ")
	for i := 0; i < identCount; i++ {
		if i > 0 {
			b.WriteString(", ")
		}
		switch i % 4 {
		case 0:
			fmt.Fprintf(&b, "c%d", i)
		case 1:
			fmt.Fprintf(&b, "t.c%d", i)
		case 2:
			fmt.Fprintf(&b, `"S"."T"."Col%d"`, i)
		case 3:
			fmt.Fprintf(&b, "a.b.c.d%d", i)
		}
	}
	b.WriteString(" FROM tbl t WHERE t.id = $1")

	stmt, err := ParseUncached(b.String())
	if err != nil {
		t.Fatalf("ParseUncached(%d idents): %v", identCount, err)
	}
	sel, ok := stmt.(*SelectStmt)
	if !ok {
		t.Fatalf("expected *SelectStmt, got %T", stmt)
	}
	if len(sel.Select) != identCount {
		t.Fatalf("len(sel.Select) = %d, want %d", len(sel.Select), identCount)
	}
	for i := 0; i < identCount; i++ {
		id, ok := sel.Select[i].Expr.(*IdentExpr)
		if !ok || id == nil {
			t.Fatalf("Select[%d] = %T, want *IdentExpr", i, sel.Select[i].Expr)
		}
		var wantPath string
		switch i % 4 {
		case 0:
			wantPath = fmt.Sprintf("c%d", i)
		case 1:
			wantPath = fmt.Sprintf("t.c%d", i)
		case 2:
			wantPath = fmt.Sprintf("S.T.Col%d", i)
		case 3:
			wantPath = fmt.Sprintf("a.b.c.d%d", i)
		}
		if got := id.Path(); got != wantPath {
			t.Fatalf("Select[%d].Path() = %q, want %q", i, got, wantPath)
		}
		if cap(id.Parts) != len(id.Parts) || cap(id.quotedParts) != len(id.quotedParts) {
			t.Fatalf("Select[%d] not cap-sealed: Parts=%d/%d quoted=%d/%d", i, len(id.Parts), cap(id.Parts), len(id.quotedParts), cap(id.quotedParts))
		}
	}

	// Verify small 2-ident OLTP statements no longer allocate an 8-element
	// IdentExpr slab (~768 B) for only 2 identifiers.
	smallSelect := `SELECT balance FROM accounts WHERE id = $1 FOR UPDATE`
	res := testing.Benchmark(func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			s, err := ParseUncached(smallSelect)
			if err != nil || s == nil {
				b.Fatal(err)
			}
		}
	})
	if got := res.AllocedBytesPerOp(); got > 1500 {
		t.Fatalf("ParseUncached(2-ident SELECT) B/op = %d, want <= 1500 (would regress to ~1768 B/op with cap=8 ident slab)", got)
	}
}

func BenchmarkW8_ParserAllocIdent(b *testing.B) {
	cases := []struct {
		name string
		sql  string
	}{
		{name: "2Ident_Select", sql: `SELECT balance FROM accounts WHERE id = $1 FOR UPDATE`},
		{name: "2Ident_Update", sql: `UPDATE accounts SET balance = balance - $1 WHERE id = $2`},
		{name: "4Ident_Select", sql: `SELECT a, b, c FROM items WHERE id = $1`},
		{name: "10Ident_Qualified", sql: `SELECT t.a, t.b, t.c, t.d, t.e, t.f, t.g, t.h FROM items t WHERE t.id = $1 AND t.active = true`},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				s, err := ParseUncached(tc.sql)
				if err != nil || s == nil {
					b.Fatal(err)
				}
			}
		})
	}
}
