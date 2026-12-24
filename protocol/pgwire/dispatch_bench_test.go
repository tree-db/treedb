package pgwire

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

func TestDispatchLeadingCommentsAndKeywords(t *testing.T) {
	cases := []struct {
		sql  string
		want string
	}{
		{"SELECT 1", "SELECT"},
		{"  \t\n select * from accounts", "SELECT"},
		{"-- leading comment\nupdate accounts set balance = 1", "UPDATE"},
		{"/* outer /* nested */ still comment */ INSERT INTO transfers VALUES (1,2,3)", "INSERT"},
		{"/* c1 */ -- c2\n  DeAlLoCaTe ALL", "DEALLOCATE"},
		{"/* unterminated comment SELECT 1", ""},
		{"   ", ""},
		{"/* c */ BEGIN", "BEGIN"},
		{"-- c\nSET TRANSACTION ISOLATION LEVEL READ COMMITTED", "SET"},
		{"-- comment\r\nSELECT 1", "SELECT"},
		{"-- comment\rSELECT 1", "SELECT"},
		{`"BEGIN"`, ""},
		{`"SET" foo = 1`, ""},
		{`"SHOW" TimeZone`, ""},
		{`"RESET" ALL`, ""},
		{`"DISCARD" ALL`, ""},
		{`"DEALLOCATE" ALL`, ""},
		{`'SET' foo`, ""},
		{`$$DISCARD$$ ALL`, ""},
		{"(SELECT 1)", ""},
	}
	for _, tc := range cases {
		if got := firstKeywordUpper(tc.sql); got != tc.want {
			t.Errorf("firstKeywordUpper(%q) = %q, want %q", tc.sql, got, tc.want)
		}
	}

	// Verify session SELECT shortcut matching handles comments and rejects long queries.
	sessionSelCases := []struct {
		sql  string
		want string
	}{
		{"SELECT 1", "select1"},
		{"SELECT 1;", ""},
		{"/* comment */ select   version( )", "selectversion()"},
		{"-- line\nSELECT pg_backend_pid()", "selectpg_backend_pid()"},
		{"SELECT current_database()", "selectcurrent_database()"},
		{"SELECT id, balance FROM accounts WHERE id IN (1, 2, 3) FOR UPDATE", ""},
	}
	for _, tc := range sessionSelCases {
		_, rest := firstKeywordUpperAndRest(tc.sql)
		if got := matchSessionSelect(rest); got != tc.want {
			t.Errorf("matchSessionSelect(%q) = %q, want %q", tc.sql, got, tc.want)
		}
		if tc.want != "" {
			if _, ok := describeSessionStatement(tc.sql); !ok {
				t.Errorf("describeSessionStatement(%q) = false, want true", tc.sql)
			}
			if !isSessionStatement(tc.sql) {
				t.Errorf("isSessionStatement(%q) = false, want true", tc.sql)
			}
		} else {
			if _, ok := describeSessionStatement(tc.sql); ok {
				t.Errorf("describeSessionStatement(%q) = true, want false", tc.sql)
			}
			if isSessionStatement(tc.sql) {
				t.Errorf("isSessionStatement(%q) = true, want false", tc.sql)
			}
		}
	}

	// Verify leading comments on DEALLOCATE / SET / SHOW / RESET / DISCARD still classify as session statements.
	for _, q := range []string{
		"-- lead\nSET application_name = 'x'",
		"/* nested /* ok */ */ SHOW TimeZone",
		"/* c */ RESET ALL",
		"-- c\nDISCARD ALL",
		"/* c */ DEALLOCATE ALL",
	} {
		if !isSessionStatement(q) {
			t.Errorf("isSessionStatement(%q) = false, want true", q)
		}
	}
	if isSessionStatement("-- c\nSET CONSTRAINTS ALL DEFERRED") {
		t.Errorf("SET CONSTRAINTS must not be classified as session statement")
	}
	if isSessionStatement("/* c */ SHOW TABLES") {
		t.Errorf("SHOW TABLES must not be classified as session statement")
	}
	for _, q := range []string{
		"SET search_path = myschema",
		"/* c */ SET search_path = myschema",
		"SHOW search_path",
		"-- c\nSHOW search_path",
	} {
		if isSessionStatement(q) {
			t.Errorf("isSessionStatement(%q) = true, want false", q)
		}
	}
	for _, q := range []string{
		`"SET" foo = 1`,
		`'SET' foo`,
		`"SHOW" TimeZone`,
		`"RESET" ALL`,
		`"DISCARD" ALL`,
		`"DEALLOCATE" ALL`,
		`$$DISCARD$$ ALL`,
		"SET=1",
		"SHOW=1",
		"RESET(1)",
		"DISCARD=1",
		"DEALLOCATE=1",
	} {
		if isSessionStatement(q) {
			t.Errorf("isSessionStatement(%q) = true, want false", q)
		}
		if _, ok := describeSessionStatement(q); ok {
			t.Errorf("describeSessionStatement(%q) = true, want false", q)
		}
		ch := &connHandler{session: make(map[string]string), params: make(map[string]string)}
		if handled, err := ch.tryHandleSession(q, true, 0); handled || err != nil {
			t.Errorf("tryHandleSession(%q) = (%v, %v), want (false, nil)", q, handled, err)
		}
	}
	for _, q := range []string{
		"/* outer /* nested */ */ BEGIN",
		"/* outer /* nested */ */ SET TRANSACTION ISOLATION LEVEL READ COMMITTED",
	} {
		if !isTxnControlStatement(q) {
			t.Errorf("isTxnControlStatement(%q) = false, want true", q)
		}
	}
	for _, q := range []string{
		`"BEGIN"`,
		`"SET" TRANSACTION ISOLATION LEVEL READ COMMITTED`,
	} {
		if isTxnControlStatement(q) {
			t.Errorf("isTxnControlStatement(%q) = true, want false", q)
		}
	}
}

func TestDispatchTryHandleTxnControlPreservesMultiStatementError(t *testing.T) {
	ch := &connHandler{}
	handled, err := ch.tryHandleTxnControl(context.Background(), "SELECT 1; SELECT 2")
	if !handled || err != errMultiStatement {
		t.Fatalf("tryHandleTxnControl(multi-stmt) = (%v, %v), want (true, errMultiStatement)", handled, err)
	}
	handled, err = ch.tryHandleTxnControl(context.Background(), "UPDATE accounts SET balance = balance + 1 WHERE id = 1")
	if handled || err != nil {
		t.Fatalf("tryHandleTxnControl(UPDATE) = (%v, %v), want (false, nil)", handled, err)
	}
}

func TestDispatchZeroAllocsOnLargeStatements(t *testing.T) {
	stmts := buildLargeDispatchTestStatements(1024)
	ch := &connHandler{session: make(map[string]string), params: make(map[string]string)}
	ctx := context.Background()
	for name, q := range stmts {
		allocs := testing.AllocsPerRun(50, func() {
			if handled, err := ch.tryHandleTxnControl(ctx, q); handled || err != nil {
				t.Fatalf("%s: tryHandleTxnControl = (%v, %v)", name, handled, err)
			}
			if handled, err := ch.tryHandleSession(q, true, 0); handled || err != nil {
				t.Fatalf("%s: tryHandleSession = (%v, %v)", name, handled, err)
			}
			if _, ok := describeSessionStatement(q); ok {
				t.Fatalf("%s: describeSessionStatement = true", name)
			}
			if isSessionStatement(q) {
				t.Fatalf("%s: isSessionStatement = true", name)
			}
		})
		if allocs != 0 {
			t.Errorf("%s: dispatch allocs = %.1f, want 0", name, allocs)
		}
	}
}

func buildLargeDispatchTestStatements(n int) map[string]string {
	var upd, ins, sel strings.Builder
	upd.WriteString("UPDATE accounts SET balance = balance + v.delta FROM (VALUES ")
	ins.WriteString("INSERT INTO transfers (source_id, dest_id, amount) VALUES ")
	sel.WriteString("SELECT id, balance FROM accounts WHERE id IN (")
	for i := 1; i <= n; i++ {
		if i > 1 {
			upd.WriteByte(',')
			ins.WriteByte(',')
			sel.WriteByte(',')
		}
		fmt.Fprintf(&upd, "(%d,%d)", i, i%100-50)
		fmt.Fprintf(&ins, "(%d,%d,%d)", i, i+1, i%500+1)
		fmt.Fprintf(&sel, "%d", i)
	}
	upd.WriteString(") AS v(id, delta) WHERE accounts.id = v.id")
	sel.WriteString(") ORDER BY id FOR UPDATE")
	return map[string]string{
		"update_values_1024": upd.String(),
		"insert_values_1024": ins.String(),
		"select_pk_in_1024":  sel.String(),
	}
}

func BenchmarkPGWireDispatchLargeStatements(b *testing.B) {
	stmts := buildLargeDispatchTestStatements(1024)
	ch := &connHandler{session: make(map[string]string), params: make(map[string]string)}
	ctx := context.Background()
	for _, name := range []string{"update_values_1024", "insert_values_1024", "select_pk_in_1024"} {
		q := stmts[name]
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				_, _ = ch.tryHandleTxnControl(ctx, q)
				_, _ = ch.tryHandleSession(q, true, 0)
				_, _ = describeSessionStatement(q)
			}
		})
	}
}
