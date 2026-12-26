package pgwire

import (
	"reflect"
	"testing"
)

func w13_2CheckSplitParity(t *testing.T, s string) {
	t.Helper()
	for _, stopAfterTwo := range []bool{false, true} {
		gotFirst, gotRest, gotMore, gotErr := splitSQLStatementsLimit(s, stopAfterTwo)
		wantFirst, wantRest, wantMore, wantErr := splitSQLStatementsLimitSlow(s, stopAfterTwo)
		if (gotErr != nil) != (wantErr != nil) {
			t.Fatalf("splitSQLStatementsLimit(%q, %v) err mismatch: got=%v want=%v", s, stopAfterTwo, gotErr, wantErr)
		}
		if gotErr != nil {
			gp := MapError(gotErr)
			wp := MapError(wantErr)
			if gp.Code != wp.Code || gp.Message != wp.Message {
				t.Fatalf("splitSQLStatementsLimit(%q, %v) PGError mismatch: got=%+v want=%+v", s, stopAfterTwo, gp, wp)
			}
			continue
		}
		if gotFirst != wantFirst || gotMore != wantMore || !reflect.DeepEqual(gotRest, wantRest) {
			t.Fatalf("splitSQLStatementsLimit(%q, %v) mismatch:\n got=(%q, %#v, %v)\nwant=(%q, %#v, %v)",
				s, stopAfterTwo, gotFirst, gotRest, gotMore, wantFirst, wantRest, wantMore)
		}
	}
}

func TestW13_2_SplitSQLStatementsLimit_FastPathAndDifferentialParity(t *testing.T) {
	mustHitFast := []struct {
		name string
		in   string
		want string
	}{
		{"empty", "", ""},
		{"spaces_only", "   \t\n\r\f\v  ", ""},
		{"single_semi", ";", ""},
		{"whitespace_around_single_semi", " \f\v ; \t\r\n ", ""},
		{"simple_select", "SELECT 1", "SELECT 1"},
		{"select_with_ws_and_semi", " \f\vSELECT id, balance FROM accounts WHERE id = 42 ; \r\n\t", "SELECT id, balance FROM accounts WHERE id = 42"},
		{"arithmetic_sub", "UPDATE accounts SET balance = balance - 10 WHERE id = 42;", "UPDATE accounts SET balance = balance - 10 WHERE id = 42"},
		{"arithmetic_div", "SELECT a / b, c - d, -1 FROM metrics WHERE x = 100 / 5;", "SELECT a / b, c - d, -1 FROM metrics WHERE x = 100 / 5"},
		{"trailing_minus", "SELECT 1 -", "SELECT 1 -"},
		{"trailing_slash", "SELECT 1 /", "SELECT 1 /"},
		{"negative_number_no_semi", "INSERT INTO t (id, delta) VALUES (1, -50)", "INSERT INTO t (id, delta) VALUES (1, -50)"},
		{"utf8_identifier", "SELECT café FROM tbl;", "SELECT café FROM tbl"},
	}
	for _, tc := range mustHitFast {
		t.Run("fast/"+tc.name, func(t *testing.T) {
			got, ok := trySplitSinglePlainSQLStatement(tc.in)
			if !ok {
				t.Fatalf("expected fast path hit for %q", tc.in)
			}
			if got != tc.want {
				t.Fatalf("trySplitSinglePlainSQLStatement(%q) = %q, want %q", tc.in, got, tc.want)
			}
			w13_2CheckSplitParity(t, tc.in)
		})
	}

	mustBailSlow := []struct {
		name string
		in   string
	}{
		{"single_quote", "SELECT 'hello'"},
		{"single_quote_with_semi", "SELECT 'a;b'"},
		{"unterminated_single_quote", "SELECT 'unterminated"},
		{"escape_string", `SELECT E'escaped\';semi'`},
		{"backslash_bare", `SELECT a \ b`},
		{"double_quote", `SELECT "col;1" FROM t`},
		{"unterminated_double_quote", `SELECT "col`},
		{"backtick_quote_with_semi", "SELECT `ident;with;semi` FROM t"},
		{"unterminated_backtick", "SELECT `unterminated"},
		{"dollar_quote", "SELECT $$a;b$$"},
		{"dollar_tag_quote", "SELECT $tag$a;b$tag$"},
		{"unterminated_dollar_quote", "SELECT $tag$unterminated"},
		{"dollar_param", "SELECT $1"},
		{"line_comment", "SELECT 1 -- comment"},
		{"line_comment_adjacent", "SELECT 1--comment"},
		{"line_comment_only", "-- only comment\n"},
		{"block_comment", "SELECT /* mid */ 1"},
		{"nested_block_comment", "/* outer /* inner */ still */ SELECT 1"},
		{"unterminated_block_comment", "SELECT 1 /* unclosed"},
		{"double_semi", ";;"},
		{"leading_semi_then_stmt", "; SELECT 1"},
		{"trailing_double_semi", "SELECT 1;;"},
		{"multi_stmt", "SELECT 1; SELECT 2"},
		{"multi_stmt_three", "BEGIN; UPDATE t SET v = v - 1 WHERE id = 1; COMMIT;"},
		{"semi_then_line_comment", "SELECT 1; -- trailing"},
		{"semi_then_unterminated_comment", "SELECT 1; /* unclosed"},
	}
	for _, tc := range mustBailSlow {
		t.Run("bail/"+tc.name, func(t *testing.T) {
			if _, ok := trySplitSinglePlainSQLStatement(tc.in); ok {
				t.Fatalf("expected fast path bail for %q", tc.in)
			}
			w13_2CheckSplitParity(t, tc.in)
		})
	}

	// Exhaustive combinatorial differential sweep over tricky tokens & separators.
	ws := []string{"", " ", "\t", "\n", "\r", "\f", "\v", " \f\v\t\r\n"}
	bodies := []string{
		"",
		";",
		";;",
		"SELECT 1",
		"UPDATE a SET b = b - 10 WHERE id = 1",
		"SELECT a / b - c / d",
		"SELECT 1 -",
		"SELECT 1 /",
		"SELECT 'a;b'",
		`SELECT "a;b"`,
		"SELECT `a;b`",
		"SELECT `unclosed",
		"SELECT $$a;b$$",
		`SELECT E'a\';b'`,
		"SELECT 1 -- c",
		"SELECT 1 /* c */",
		"SELECT 1 /* a /* b */ c */",
		"SELECT 1 /* unclosed",
	}
	suffixes := []string{"", ";", " ; ", ";;", "; SELECT 2", "; -- c", "; /* unclosed"}
	for _, pre := range ws {
		for _, body := range bodies {
			for _, suf := range suffixes {
				w13_2CheckSplitParity(t, pre+body+suf)
			}
		}
	}

	// Zero-allocation assertion on fast-path queries including arithmetic '-' and '/'.
	for _, q := range []string{
		"SELECT id, balance FROM accounts WHERE id = 42;",
		"UPDATE accounts SET balance = balance - 10 WHERE id = 42;",
		"SELECT a / b FROM metrics WHERE id = 7;",
	} {
		allocs := testing.AllocsPerRun(200, func() {
			first, rest, hasMore, err := splitSQLStatementsLimit(q, false)
			if err != nil || first == "" || len(rest) != 0 || hasMore {
				t.Fatalf("unexpected split for %q: (%q, %v, %v, %v)", q, first, rest, hasMore, err)
			}
		})
		if allocs != 0 {
			t.Fatalf("splitSQLStatementsLimit(%q) allocs = %v, want 0", q, allocs)
		}
	}
}

func BenchmarkW13_2_SplitSQLStatementsLimit(b *testing.B) {
	cases := []struct {
		name string
		sql  string
	}{
		{"SimpleSelect", "SELECT id, balance, status FROM accounts WHERE id = 42;"},
		{"UpdateArithmetic", "UPDATE accounts SET balance = balance - 10 WHERE id = 42;"},
		{"InsertPlain", "INSERT INTO transfers (id, source_id, dest_id, amount) VALUES (1001, 42, 99, 250);"},
		{"QuotedBail", "INSERT INTO accounts (id, owner, balance) VALUES (42, 'alice', 1000);"},
		{"MultiStmt", "BEGIN; UPDATE accounts SET balance = balance - 10 WHERE id = 42; COMMIT;"},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				first, _, _, err := splitSQLStatementsLimit(tc.sql, false)
				if err != nil || first == "" {
					b.Fatalf("split failed: first=%q err=%v", first, err)
				}
			}
		})
	}
}
