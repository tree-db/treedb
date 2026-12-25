package pgwire

import (
	"testing"
)

func w7_1386_setupRowSchemaEnv(tb testing.TB) (*testEnv, *connHandler) {
	tb.Helper()
	env := startNativeTestServer(tb, Config{DefaultEngine: "row"})
	client := dialPG(tb, "tcp", env.addr, false)
	defer client.close()

	res := client.simpleQuery(`CREATE TABLE w7_pg_items (
		id BIGINT PRIMARY KEY,
		k BIGINT NOT NULL,
		c CHAR(120) NOT NULL,
		pad CHAR(60) NOT NULL,
		extra_a INT DEFAULT 0,
		extra_b TEXT DEFAULT ''
	)`)
	if res.err != nil {
		tb.Fatalf("CREATE TABLE w7_pg_items: %v", res.err)
	}
	if idxRes := client.simpleQuery(`CREATE INDEX idx_w7_pg_items_k ON w7_pg_items (k)`); idxRes.err != nil {
		tb.Fatalf("CREATE INDEX: %v", idxRes.err)
	}
	ch := &connHandler{srv: env.srv}
	return env, ch
}

func TestW7_1386_PgwireLookupRowSchema_CachedMetaAndDDLInvalidation(t *testing.T) {
	env, ch := w7_1386_setupRowSchemaEnv(t)

	schema := ch.lookupRowSchema("w7_pg_items")
	if schema == nil || len(schema.Columns) != 6 {
		t.Fatalf("initial lookupRowSchema: got %+v, want 6 columns", schema)
	}
	if _, ok := ch.lookupCollectionMeta("nonexistent_w7_table"); ok {
		t.Fatalf("expected false for nonexistent table")
	}

	// Steady-state lookupRowSchema & lookupCollectionMeta must incur 0 heap allocs (no OpenCollection or Meta deep copy).
	allocs := testing.AllocsPerRun(100, func() {
		s := ch.lookupRowSchema("w7_pg_items")
		if s == nil || len(s.Columns) != 6 {
			t.Fatal("unexpected schema")
		}
		if _, ok := ch.lookupCollectionMeta("w7_pg_items"); !ok {
			t.Fatal("unexpected missing meta")
		}
	})
	if allocs != 0 {
		t.Fatalf("steady-state lookupRowSchema + lookupCollectionMeta allocs = %.1f, want 0", allocs)
	}

	// Execute ALTER TABLE ADD COLUMN over pgwire and verify immediate visibility + 0 steady-state allocs.
	client := dialPG(t, "tcp", env.addr, false)
	defer client.close()

	if res := client.simpleQuery(`ALTER TABLE w7_pg_items ADD COLUMN added_col TEXT`); res.err != nil {
		t.Fatalf("ALTER TABLE ADD COLUMN: %v", res.err)
	}
	schemaAfter := ch.lookupRowSchema("w7_pg_items")
	if schemaAfter == nil || len(schemaAfter.Columns) != 7 || schemaAfter.Columns[6].Name != "added_col" {
		t.Fatalf("after ALTER TABLE ADD COLUMN: got %+v, want 7 columns ending in added_col", schemaAfter)
	}

	// Verify wire SELECT * RowDescription also reflects the new 7th column immediately.
	if ins := client.simpleQuery(`INSERT INTO w7_pg_items (id, k, c, pad, added_col) VALUES (1, 10, 'c1', 'p1', 'ok')`); ins.err != nil {
		t.Fatalf("INSERT after ALTER TABLE: %v", ins.err)
	}
	selRes := client.simpleQuery(`SELECT * FROM w7_pg_items WHERE id = 1`)
	if selRes.err != nil || len(selRes.cols) != 7 || selRes.cols[6].Name != "added_col" || len(selRes.rows) != 1 || string(selRes.rows[0][6]) != "ok" {
		t.Fatalf("SELECT * after ALTER TABLE mismatch: cols=%v rows=%v err=%v", selRes.cols, selRes.rows, selRes.err)
	}

	allocsAfterDDL := testing.AllocsPerRun(100, func() {
		s := ch.lookupRowSchema("w7_pg_items")
		if s == nil || len(s.Columns) != 7 {
			t.Fatal("unexpected schema after DDL")
		}
	})
	if allocsAfterDDL != 0 {
		t.Fatalf("post-DDL steady-state lookupRowSchema allocs = %.1f, want 0", allocsAfterDDL)
	}

	// Verify DROP TABLE immediately invalidates CachedMeta lookup.
	if drop := client.simpleQuery(`DROP TABLE w7_pg_items`); drop.err != nil {
		t.Fatalf("DROP TABLE: %v", drop.err)
	}
	if s := ch.lookupRowSchema("w7_pg_items"); s != nil {
		t.Fatalf("expected nil schema after DROP TABLE, got %+v", s)
	}
}

func BenchmarkPgwireLookupRowSchema(b *testing.B) {
	_, ch := w7_1386_setupRowSchemaEnv(b)
	if s := ch.lookupRowSchema("w7_pg_items"); s == nil || len(s.Columns) != 6 {
		b.Fatalf("warmup lookupRowSchema failed: %+v", s)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s := ch.lookupRowSchema("w7_pg_items")
		if s == nil || len(s.Columns) != 6 {
			b.Fatal("unexpected schema")
		}
	}
}
