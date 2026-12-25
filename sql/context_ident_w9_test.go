package sql

import (
	"context"
	stdsql "database/sql"
	"strings"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

type w9_1431_uncomparableCtx struct {
	context.Context
	fn func()
}

func w9_1431_openNativeDB(tb testing.TB) (*treedb.DB, *Connector, *stdsql.DB) {
	tb.Helper()
	opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, tb.TempDir())
	opts.MemtableMode = "cow_btree"
	opts.COWMemtableLimits = treedb.StandaloneCOWMemtableLimits()
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.BackgroundIndexVacuumInterval = -1
	opts.BackgroundStorageCompactionInterval = -1
	opts.DisableBackgroundPrune = true
	owner, err := treedb.Open(opts)
	if err != nil {
		tb.Fatalf("treedb.Open: %v", err)
	}
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		_ = owner.Close()
		tb.Fatalf("NativeSemanticBackend: %v", err)
	}
	mgr := collections.NewCollectionManager(backend)
	conn := NewConnector(mgr)
	db := stdsql.OpenDB(conn)
	tb.Cleanup(func() {
		_ = db.Close()
		_ = conn.Close()
		_ = mgr.Close()
		_ = owner.Close()
	})
	return owner, conn, db
}

func TestW9_1431_WithConnStatementContext_ZeroAllocAndPrecedence(t *testing.T) {
	_, conn, db := w9_1431_openNativeDB(t)
	ctx := context.Background()

	// Create custom types in public and s1 schemas to verify search_path shadowing.
	if _, err := db.ExecContext(ctx, `CREATE SCHEMA s1`); err != nil {
		t.Fatalf("CREATE SCHEMA s1: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TYPE mood AS ENUM ('happy', 'sad')`); err != nil {
		t.Fatalf("CREATE TYPE mood: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TYPE s1.status AS ENUM ('open', 'closed')`); err != nil {
		t.Fatalf("CREATE TYPE s1.status: %v", err)
	}

	rawConn, err := conn.Connect(ctx)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	sc := rawConn.(*sqlConn)
	defer func() { _ = sc.Close() }()

	selStmt, err := Parse(`SELECT id, balance FROM accounts WHERE id = 1 FOR UPDATE`)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}

	// 1. Zero-alloc check with reused cancelCtx (prev == nil).
	cancelCtxNoPrev, cancel1 := context.WithCancel(context.Background())
	defer cancel1()
	_ = sc.withConnStatementContext(cancelCtxNoPrev, selStmt) // warm cache
	allocsNoPrev := testing.AllocsPerRun(200, func() {
		w := sc.withConnStatementContext(cancelCtxNoPrev, selStmt)
		if catalogConn(w) != sc {
			t.Fatalf("catalogConn mismatch")
		}
	})
	if allocsNoPrev != 0 {
		t.Fatalf("withConnStatementContext(prev==nil) allocs = %.1f, want 0", allocsNoPrev)
	}

	// 2. Zero-alloc check with pgwire-style reused cancelCtx wrapping WithSessionParamLookup (prev != nil).
	parentWithPrev := WithSessionParamLookup(context.Background(), func(key string) (string, bool) {
		if strings.EqualFold(key, "custom_param") {
			return "parent_val", true
		}
		if strings.EqualFold(key, "treedb.aggregate_metadata") {
			return "off", true
		}
		return "", false
	})
	cancelCtxWithPrev, cancel2 := context.WithCancel(parentWithPrev)
	defer cancel2()
	_ = sc.withConnStatementContext(cancelCtxWithPrev, selStmt) // warm cache
	allocsWithPrev := testing.AllocsPerRun(200, func() {
		w := sc.withConnStatementContext(cancelCtxWithPrev, selStmt)
		if catalogConn(w) != sc {
			t.Fatalf("catalogConn mismatch")
		}
	})
	if allocsWithPrev != 0 {
		t.Fatalf("withConnStatementContext(prev!=nil) allocs = %.1f, want 0", allocsWithPrev)
	}

	// 3. Precedence verification: parent lookup, default search_path, type lookup, search_path shadowing.
	wrapped := sc.withConnStatementContext(cancelCtxWithPrev, selStmt)
	lookup := SessionParamLookupFromContext(wrapped)
	if lookup == nil {
		t.Fatalf("missing session lookup")
	}
	if v, ok := lookup("custom_param"); !ok || v != "parent_val" {
		t.Fatalf("custom_param = (%q, %v), want (parent_val, true)", v, ok)
	}
	if v, ok := lookup("treedb.aggregate_metadata"); !ok || v != "off" {
		t.Fatalf("treedb.aggregate_metadata = (%q, %v), want (off, true)", v, ok)
	}
	if v, ok := lookup("search_path"); !ok || v == "" {
		t.Fatalf("default search_path = (%q, %v), want non-empty", v, ok)
	}
	// Without explicit search_path, public type 'mood' resolves.
	if raw, ok := lookup(typeLookupPrefix + "mood"); !ok || !strings.Contains(raw, "happy") {
		t.Fatalf("unqualified mood before search_path = (%q, %v), want happy enum", raw, ok)
	}
	// Set explicit search_path = s1 (excluding public): unqualified 'status' resolves,
	// while unqualified 'mood' MUST be shadowed (returns "", false without falling through to withTypeSession!).
	sc.searchPath = []string{"s1"}
	sc.searchPathSet = true
	if raw, ok := lookup(typeLookupPrefix + "status"); !ok || !strings.Contains(raw, "open") {
		t.Fatalf("unqualified s1.status = (%q, %v), want open enum", raw, ok)
	}
	if raw, ok := lookup(typeLookupPrefix + "mood"); ok || raw != "" {
		t.Fatalf("unqualified mood under search_path=s1 = (%q, %v), want (\"\", false) shadowing public", raw, ok)
	}
	// Qualified public.mood still resolves even when search_path=s1.
	if raw, ok := lookup(typeLookupPrefix + "public.mood"); !ok || !strings.Contains(raw, "happy") {
		t.Fatalf("qualified public.mood = (%q, %v), want happy enum", raw, ok)
	}
	sc.searchPath = nil
	sc.searchPathSet = false

	// 4. Sequence session lazy init through fused context.
	if res, ok := lookup(seqLookupPrefix + "nextval\x00w9_seq\x00"); !ok || res != "v:1" {
		t.Fatalf("seq nextval #1 = (%q, %v), want (v:1, true)", res, ok)
	}
	if res, ok := lookup(seqLookupPrefix + "currval\x00w9_seq\x00"); !ok || res != "v:1" {
		t.Fatalf("seq currval = (%q, %v), want (v:1, true)", res, ok)
	}
	if res, ok := lookup(seqLookupPrefix + "nextval\x00w9_seq\x00"); !ok || res != "v:2" {
		t.Fatalf("seq nextval #2 = (%q, %v), want (v:2, true)", res, ok)
	}

	// 5. Uncomparable custom context must not panic.
	badCtx := w9_1431_uncomparableCtx{Context: parentWithPrev, fn: func() {}}
	_ = sc.withConnStatementContext(badCtx, selStmt)
	_ = sc.withConnStatementContext(badCtx, selStmt)

	// 6. INSERT with CURRENT_TIMESTAMP still attaches insertStatementTimestampKey.
	insTS, err := Parse(`INSERT INTO logs (ts) VALUES (CURRENT_TIMESTAMP)`)
	if err != nil {
		t.Fatalf("Parse INSERT CURRENT_TIMESTAMP: %v", err)
	}
	tsCtx := sc.withConnStatementContext(cancelCtxWithPrev, insTS)
	if micros, _ := tsCtx.Value(insertStatementTimestampKey{}).(int64); micros == 0 {
		t.Fatalf("expected non-zero insertStatementTimestampKey on INSERT CURRENT_TIMESTAMP")
	}
	if catalogConn(tsCtx) != sc {
		t.Fatalf("catalogConn lost behind insertStatementTimestampKey")
	}
}

func BenchmarkW9_1_ConnStatementContext(b *testing.B) {
	_, conn, _ := w9_1431_openNativeDB(b)
	rawConn, err := conn.Connect(context.Background())
	if err != nil {
		b.Fatalf("Connect: %v", err)
	}
	sc := rawConn.(*sqlConn)
	defer func() { _ = sc.Close() }()

	selStmt, err := Parse(`SELECT id, balance FROM accounts WHERE id = 1 FOR UPDATE`)
	if err != nil {
		b.Fatalf("Parse: %v", err)
	}
	parent := WithSessionParamLookup(context.Background(), func(key string) (string, bool) { return "", false })
	reusedCancel, cancel := context.WithCancel(parent)
	defer cancel()

	// Warm cache before timing.
	_ = sc.withConnStatementContext(reusedCancel, selStmt)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ctx := sc.withConnStatementContext(reusedCancel, selStmt)
		if ctx == nil {
			b.Fatal("nil ctx")
		}
	}
}

func BenchmarkW9_1_ParseOLTPStatements(b *testing.B) {
	cases := []struct {
		name string
		sql  string
	}{
		{name: "3Ident_Select", sql: `SELECT id, balance FROM accounts WHERE id = 42 FOR UPDATE`},
		{name: "2Ident_Update", sql: `UPDATE accounts SET balance = balance - 10 WHERE id = 42`},
		{name: "Insert_3Col", sql: `INSERT INTO transfers (source_id, dest_id, amount) VALUES (1, 2, 10)`},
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
