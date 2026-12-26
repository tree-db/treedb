package sql

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"fmt"
	"strings"
	"sync"
	"testing"

	"treedb.dev/query"
)

func w12_4_openTestDB(t testing.TB) (*Connector, *stdsql.DB) {
	t.Helper()
	dc, err := (&treedbDriver{}).OpenConnector(t.TempDir())
	if err != nil {
		t.Fatalf("OpenConnector: %v", err)
	}
	conn := dc.(*Connector)
	db := stdsql.OpenDB(conn)
	t.Cleanup(func() {
		_ = db.Close()
		_ = conn.Close()
	})
	return conn, db
}

func w12_4_buildValuesUpdateSQL(table, alias string, n int, delta int64) string {
	var sb strings.Builder
	sb.Grow(128 + n*16)
	if alias != "" {
		fmt.Fprintf(&sb, "UPDATE %s AS %s SET balance = %s.balance + v.delta FROM (VALUES ", table, alias, alias)
	} else {
		fmt.Fprintf(&sb, "UPDATE %s SET balance = balance + v.delta FROM (VALUES ", table)
	}
	for i := 1; i <= n; i++ {
		if i > 1 {
			sb.WriteByte(',')
		}
		fmt.Fprintf(&sb, "(%d,%d)", i, delta)
	}
	if alias != "" {
		fmt.Fprintf(&sb, ") AS v(id, delta) WHERE %s.id = v.id", alias)
	} else {
		fmt.Fprintf(&sb, ") AS v(id, delta) WHERE %s.id = v.id", table)
	}
	return sb.String()
}

func TestW12_4_MultiDMLJoinAliasAndScopeParity(t *testing.T) {
	conn, db := w12_4_openTestDB(t)
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, `CREATE TABLE acct_w12_4 (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL, label TEXT) ENGINE = row`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	var ins strings.Builder
	ins.WriteString(`INSERT INTO acct_w12_4 (id, balance, label) VALUES `)
	const totalRows = 300
	for i := 1; i <= totalRows; i++ {
		if i > 1 {
			ins.WriteByte(',')
		}
		fmt.Fprintf(&ins, "(%d, %d, 'row_%d')", i, i*100, i)
	}
	if _, err := db.ExecContext(ctx, ins.String()); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	// 1. Direct loadCollectionRowsByIDsWithOptions parity across alias forms and empty ids.
	t.Run("LoadCollectionRowsByIDsDirectAlias", func(t *testing.T) {
		col, err := conn.mgr.OpenCollection("acct_w12_4")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		pkCol := col.MetaView().Options.RowSchema.Columns[0]
		id1, _ := encodePKQueryValueForSeek(pkCol, query.Int64Value(1))
		id2, _ := encodePKQueryValueForSeek(pkCol, query.Int64Value(2))
		ids := [][]byte{id1, id2}

		cases := []struct {
			name       string
			alias      string
			ids        [][]byte
			includeDoc bool
		}{
			{"SameAliasNoDoc", "acct_w12_4", ids, false},
			{"DiffAliasNoDoc", "a", ids, false},
			{"EmptyAliasWithDoc", "", ids, true},
			{"EmptyIDsAliased", "a", nil, false},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				tbl, err := loadCollectionRowsByIDsWithOptions(ctx, col, nil, nil, "acct_w12_4", tc.alias, tc.ids, newMemBudget(query.QueryOptions{}), tc.includeDoc)
				if err != nil {
					t.Fatalf("loadCollectionRowsByIDsWithOptions: %v", err)
				}
				defer tbl.releaseOwnedSlab()

				ref := newMemTable(tbl.columns).cloneWithAlias(tc.alias, "acct_w12_4")
				if len(tbl.colIndex) != len(ref.colIndex) {
					t.Fatalf("colIndex len=%d want %d (got=%v want=%v)", len(tbl.colIndex), len(ref.colIndex), tbl.colIndex, ref.colIndex)
				}
				for k, wantIdx := range ref.colIndex {
					if gotIdx, ok := tbl.colIndex[k]; !ok || gotIdx != wantIdx {
						t.Fatalf("colIndex[%q]=%d (ok=%v), want %d", k, gotIdx, ok, wantIdx)
					}
				}
				if len(tbl.rootAliases) != len(ref.rootAliases) {
					t.Fatalf("rootAliases=%v want %v", tbl.rootAliases, ref.rootAliases)
				}
				for k, wantV := range ref.rootAliases {
					if tbl.rootAliases[k] != wantV {
						t.Fatalf("rootAliases[%q]=%v want %v", k, tbl.rootAliases[k], wantV)
					}
				}
				if len(tbl.rows) != len(tc.ids) {
					t.Fatalf("rows=%d want %d", len(tbl.rows), len(tc.ids))
				}
				if len(tbl.rows) > 0 {
					balSlot := tbl.colIndex["balance"]
					if tbl.rows[0][balSlot].I64 != 100 || tbl.rows[1][balSlot].I64 != 200 {
						t.Fatalf("balances=%d,%d want 100,200", tbl.rows[0][balSlot].I64, tbl.rows[1][balSlot].I64)
					}
				}
			})
		}
	})

	// 2. Unaliased & aliased UPDATE ... FROM (VALUES ...) across stack (<=64) and pooled (256) scratch regimes,
	// plus duplicate source keys (first match wins) and residual WHERE + subquery in SET.
	t.Run("AliasedUnaliasedDuplicatesAndSubquery", func(t *testing.T) {
		// Stack regime (4 rows), unaliased.
		if _, err := db.ExecContext(ctx, w12_4_buildValuesUpdateSQL("acct_w12_4", "", 4, 10)); err != nil {
			t.Fatalf("unaliased stack UPDATE: %v", err)
		}
		// Pool regime (256 rows), aliased.
		if _, err := db.ExecContext(ctx, w12_4_buildValuesUpdateSQL("acct_w12_4", "a", 256, 5)); err != nil {
			t.Fatalf("aliased pool UPDATE: %v", err)
		}
		// Duplicate keys in VALUES: first matching source row (delta=7) must win over second (delta=999).
		if _, err := db.ExecContext(ctx, `UPDATE acct_w12_4 AS a SET balance = a.balance + v.delta FROM (VALUES (1, 7), (1, 999), (2, 13)) AS v(id, delta) WHERE a.id = v.id`); err != nil {
			t.Fatalf("duplicate VALUES UPDATE: %v", err)
		}
		// Residual WHERE + scalar subquery in SET (exercises curScope built during WHERE compilation).
		if _, err := db.ExecContext(ctx, `UPDATE acct_w12_4 AS a SET balance = a.balance + (SELECT 3) FROM (VALUES (3, 100), (4, 100)) AS v(id, lim) WHERE a.id = v.id AND a.balance > v.lim`); err != nil {
			t.Fatalf("residual WHERE + subquery SET UPDATE: %v", err)
		}

		// Exact PK fast path (WHERE has ONLY a.id = v.id, skipping WHERE compilation so
		// evalMultiDMLJoin returns curScope == nil) with correlated EXISTS in SET,
		// exercising lazy multiDMLJoinResult.scope() reconstruction for both FROM (v.id)
		// and target (a.id) outer references.
		if _, err := db.ExecContext(ctx, `CREATE TABLE bonus_w12_4 (id BIGINT PRIMARY KEY) ENGINE = row`); err != nil {
			t.Fatalf("CREATE TABLE bonus: %v", err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO bonus_w12_4 (id) VALUES (5), (7)`); err != nil {
			t.Fatalf("INSERT bonus: %v", err)
		}
		hitsBefore := multiDMLPointFastPathHits.Load()
		if _, err := db.ExecContext(ctx, `UPDATE acct_w12_4 AS a SET balance = a.balance + CASE WHEN EXISTS (SELECT 1 FROM bonus_w12_4 AS b WHERE b.id = v.id) THEN 100 ELSE 1 END FROM (VALUES (5, 0), (6, 0)) AS v(id, tag) WHERE a.id = v.id`); err != nil {
			t.Fatalf("exact PK fast-path correlated EXISTS (v.id) SET UPDATE: %v", err)
		}
		if got := multiDMLPointFastPathHits.Load() - hitsBefore; got != 1 {
			t.Fatalf("expected exact PK fast-path hit for correlated EXISTS (v.id) SET, delta=%d", got)
		}
		hitsBefore = multiDMLPointFastPathHits.Load()
		if _, err := db.ExecContext(ctx, `UPDATE acct_w12_4 AS a SET balance = a.balance + CASE WHEN EXISTS (SELECT 1 FROM bonus_w12_4 AS b WHERE b.id = a.id) THEN 200 ELSE 2 END FROM (VALUES (7, 0), (8, 0)) AS v(id, tag) WHERE a.id = v.id`); err != nil {
			t.Fatalf("exact PK fast-path correlated EXISTS (a.id) SET UPDATE: %v", err)
		}
		if got := multiDMLPointFastPathHits.Load() - hitsBefore; got != 1 {
			t.Fatalf("expected exact PK fast-path hit for correlated EXISTS (a.id) SET, delta=%d", got)
		}

		checkBal := func(id, want int64) {
			t.Helper()
			var got int64
			if err := db.QueryRowContext(ctx, fmt.Sprintf("SELECT balance FROM acct_w12_4 WHERE id = %d", id)).Scan(&got); err != nil {
				t.Fatalf("SELECT id=%d: %v", id, err)
			}
			if got != want {
				t.Fatalf("id=%d balance=%d, want %d", id, got, want)
			}
		}
		// id=1: 100 + 10 + 5 + 7 = 122
		checkBal(1, 122)
		// id=2: 200 + 10 + 5 + 13 = 228
		checkBal(2, 228)
		// id=3: 300 + 10 + 5 + 3 = 318
		checkBal(3, 318)
		// id=5: 500 + 5 + 100 (EXISTS matched v.id=5) = 605
		checkBal(5, 605)
		// id=6: 600 + 5 + 1 (EXISTS did not match v.id=6) = 606
		checkBal(6, 606)
		// id=7: 700 + 5 + 200 (EXISTS matched a.id=7) = 905
		checkBal(7, 905)
		// id=8: 800 + 5 + 2 (EXISTS did not match a.id=8) = 807
		checkBal(8, 807)
		// id=256: 25600 + 5 = 25605
		checkBal(256, 25605)
		// id=257: untouched = 25700
		checkBal(257, 25700)
	})

	// 3. Self-join with explicit target alias: PostgreSQL hides target's bare name so FROM binds to it.
	t.Run("SelfJoinWithAlias", func(t *testing.T) {
		if _, err := db.ExecContext(ctx, `CREATE TABLE emp_w12_4 (id BIGINT PRIMARY KEY, score BIGINT NOT NULL) ENGINE = row`); err != nil {
			t.Fatalf("CREATE TABLE emp: %v", err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO emp_w12_4 (id, score) VALUES (1, 10), (2, 20), (3, 30)`); err != nil {
			t.Fatalf("INSERT emp: %v", err)
		}
		if _, err := db.ExecContext(ctx, `UPDATE emp_w12_4 AS e SET score = e.score + emp_w12_4.score FROM emp_w12_4 WHERE e.id = emp_w12_4.id`); err != nil {
			t.Fatalf("self-join UPDATE: %v", err)
		}
		for id, want := range map[int64]int64{1: 20, 2: 40, 3: 60} {
			var got int64
			if err := db.QueryRowContext(ctx, fmt.Sprintf("SELECT score FROM emp_w12_4 WHERE id = %d", id)).Scan(&got); err != nil {
				t.Fatalf("SELECT emp %d: %v", id, err)
			}
			if got != want {
				t.Fatalf("emp id=%d score=%d want %d", id, got, want)
			}
		}
	})

	// 4. Views & cyclic view detection with lazy ec.visitedViews.
	t.Run("ViewsAndCyclicViewDetection", func(t *testing.T) {
		if _, err := db.ExecContext(ctx, `CREATE TABLE vsrc_w12_4 (id BIGINT PRIMARY KEY, delta BIGINT NOT NULL) ENGINE = row`); err != nil {
			t.Fatalf("CREATE TABLE vsrc: %v", err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO vsrc_w12_4 (id, delta) VALUES (260, 42), (261, 58)`); err != nil {
			t.Fatalf("INSERT vsrc: %v", err)
		}
		if _, err := db.ExecContext(ctx, `CREATE VIEW v_deltas_w12_4 AS SELECT id, delta FROM vsrc_w12_4`); err != nil {
			t.Fatalf("CREATE VIEW v_deltas: %v", err)
		}
		if _, err := db.ExecContext(ctx, `UPDATE acct_w12_4 AS a SET balance = a.balance + v.delta FROM v_deltas_w12_4 AS v WHERE a.id = v.id`); err != nil {
			t.Fatalf("UPDATE FROM view: %v", err)
		}
		var b260, b261 int64
		if err := db.QueryRowContext(ctx, `SELECT balance FROM acct_w12_4 WHERE id = 260`).Scan(&b260); err != nil {
			t.Fatalf("SELECT 260: %v", err)
		}
		if err := db.QueryRowContext(ctx, `SELECT balance FROM acct_w12_4 WHERE id = 261`).Scan(&b261); err != nil {
			t.Fatalf("SELECT 261: %v", err)
		}
		if b260 != 26042 || b261 != 26158 {
			t.Fatalf("view UPDATE balances=%d,%d want 26042,26158", b260, b261)
		}

		// Create a mutually recursive view cycle and verify both SELECT and UPDATE ... FROM reject it.
		if _, err := db.ExecContext(ctx, `CREATE VIEW cyc_a_w12_4 AS SELECT id FROM vsrc_w12_4`); err != nil {
			t.Fatalf("CREATE VIEW cyc_a: %v", err)
		}
		if _, err := db.ExecContext(ctx, `CREATE VIEW cyc_b_w12_4 AS SELECT id FROM cyc_a_w12_4`); err != nil {
			t.Fatalf("CREATE VIEW cyc_b: %v", err)
		}
		if _, err := db.ExecContext(ctx, `CREATE OR REPLACE VIEW cyc_a_w12_4 AS SELECT id FROM cyc_b_w12_4`); err != nil {
			t.Fatalf("CREATE OR REPLACE VIEW cyc_a: %v", err)
		}
		if _, err := db.QueryContext(ctx, `SELECT * FROM cyc_a_w12_4`); err == nil || !strings.Contains(err.Error(), "cyclic view reference") {
			t.Fatalf("expected cyclic view error on SELECT, got: %v", err)
		}
		if _, err := db.ExecContext(ctx, `UPDATE acct_w12_4 AS a SET balance = a.balance + 1 FROM cyc_a_w12_4 AS v WHERE a.id = v.id`); err == nil || !strings.Contains(err.Error(), "cyclic view reference") {
			t.Fatalf("expected cyclic view error on UPDATE FROM, got: %v", err)
		}
	})

	// 5. Concurrent -race stress exercising pooled scratch (256 rows) + stack scratch (16 rows).
	t.Run("ConcurrentRace", func(t *testing.T) {
		const workers = 4
		for w := 0; w < workers; w++ {
			tbl := fmt.Sprintf("conc_w12_4_%d", w)
			if _, err := db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE %s (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL) ENGINE = row`, tbl)); err != nil {
				t.Fatalf("CREATE %s: %v", tbl, err)
			}
			var sb strings.Builder
			fmt.Fprintf(&sb, "INSERT INTO %s (id, balance) VALUES ", tbl)
			for i := 1; i <= 128; i++ {
				if i > 1 {
					sb.WriteByte(',')
				}
				fmt.Fprintf(&sb, "(%d, 1000)", i)
			}
			if _, err := db.ExecContext(ctx, sb.String()); err != nil {
				t.Fatalf("INSERT %s: %v", tbl, err)
			}
		}

		var wg sync.WaitGroup
		errCh := make(chan error, workers)
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func(worker int) {
				defer wg.Done()
				tbl := fmt.Sprintf("conc_w12_4_%d", worker)
				qPool := w12_4_buildValuesUpdateSQL(tbl, "a", 128, 3)
				qStack := w12_4_buildValuesUpdateSQL(tbl, "", 16, 2)
				for iter := 0; iter < 5; iter++ {
					if _, err := db.ExecContext(ctx, qPool); err != nil {
						errCh <- fmt.Errorf("worker %d pool iter %d: %w", worker, iter, err)
						return
					}
					if _, err := db.ExecContext(ctx, qStack); err != nil {
						errCh <- fmt.Errorf("worker %d stack iter %d: %w", worker, iter, err)
						return
					}
				}
			}(w)
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatal(err)
		}
		for w := 0; w < workers; w++ {
			tbl := fmt.Sprintf("conc_w12_4_%d", w)
			var b1, b100 int64
			if err := db.QueryRowContext(ctx, fmt.Sprintf("SELECT balance FROM %s WHERE id = 1", tbl)).Scan(&b1); err != nil {
				t.Fatalf("SELECT %s id=1: %v", tbl, err)
			}
			if err := db.QueryRowContext(ctx, fmt.Sprintf("SELECT balance FROM %s WHERE id = 100", tbl)).Scan(&b100); err != nil {
				t.Fatalf("SELECT %s id=100: %v", tbl, err)
			}
			if b1 != 1025 || b100 != 1015 {
				t.Fatalf("%s balances=%d,%d want 1025,1015", tbl, b1, b100)
			}
		}
	})
	// 6. Regression: tables with UUID or JSONB[]/array columns preceding later scalar
	// columns (markMemTablePGArrayCols partially populates tbl.scalarTypes before the
	// RowSchema scalarTypes loop in loadCollectionRowsByIDsWithOptions).
	t.Run("UUIDAndJSONBArrayBeforeScalarPKFastPath", func(t *testing.T) {
		if _, err := db.ExecContext(ctx, `CREATE TABLE uuid_acct_w12_4 (id BIGINT PRIMARY KEY, u UUID NOT NULL, balance BIGINT NOT NULL) ENGINE = row`); err != nil {
			t.Fatalf("CREATE TABLE uuid_acct: %v", err)
		}
		const (
			u1 = "11111111-1111-1111-1111-111111111111"
			u2 = "22222222-2222-2222-2222-222222222222"
		)
		if _, err := db.ExecContext(ctx, fmt.Sprintf(`INSERT INTO uuid_acct_w12_4 (id, u, balance) VALUES (1, '%s', 100), (2, '%s', 200)`, u1, u2)); err != nil {
			t.Fatalf("INSERT uuid_acct: %v", err)
		}
		hitsBefore := multiDMLPointFastPathHits.Load()
		if _, err := db.ExecContext(ctx, `UPDATE uuid_acct_w12_4 AS t SET balance = t.balance + v.delta FROM (VALUES (1, 25), (2, 75)) AS v(id, delta) WHERE t.id = v.id`); err != nil {
			t.Fatalf("UPDATE uuid_acct: %v", err)
		}
		if got := multiDMLPointFastPathHits.Load() - hitsBefore; got != 1 {
			t.Fatalf("expected PK fast-path hit on uuid_acct, delta=%d", got)
		}
		var gotU string
		var gotBal int64
		if err := db.QueryRowContext(ctx, `SELECT u, balance FROM uuid_acct_w12_4 WHERE id = 1`).Scan(&gotU, &gotBal); err != nil {
			t.Fatalf("SELECT uuid_acct 1: %v", err)
		}
		if gotU != u1 || gotBal != 125 {
			t.Fatalf("uuid_acct 1 = (%q, %d), want (%q, 125)", gotU, gotBal, u1)
		}
		if err := db.QueryRowContext(ctx, `SELECT u, balance FROM uuid_acct_w12_4 WHERE id = 2`).Scan(&gotU, &gotBal); err != nil {
			t.Fatalf("SELECT uuid_acct 2: %v", err)
		}
		if gotU != u2 || gotBal != 275 {
			t.Fatalf("uuid_acct 2 = (%q, %d), want (%q, 275)", gotU, gotBal, u2)
		}

		// JSONB[] array column before a later scalar column.
		if _, err := db.ExecContext(ctx, `CREATE TABLE jsonb_arr_w12_4 (id BIGINT PRIMARY KEY, docs JSONB[], balance BIGINT NOT NULL) ENGINE = row`); err != nil {
			t.Fatalf("CREATE TABLE jsonb_arr: %v", err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO jsonb_arr_w12_4 (id, docs, balance) VALUES (1, ARRAY['{"a":1}'::jsonb], 50), (2, ARRAY['{"b":2}'::jsonb], 80)`); err != nil {
			t.Fatalf("INSERT jsonb_arr: %v", err)
		}
		hitsBefore = multiDMLPointFastPathHits.Load()
		if _, err := db.ExecContext(ctx, `UPDATE jsonb_arr_w12_4 AS t SET balance = t.balance + v.delta FROM (VALUES (1, 15), (2, 20)) AS v(id, delta) WHERE t.id = v.id`); err != nil {
			t.Fatalf("UPDATE jsonb_arr: %v", err)
		}
		if got := multiDMLPointFastPathHits.Load() - hitsBefore; got != 1 {
			t.Fatalf("expected PK fast-path hit on jsonb_arr, delta=%d", got)
		}
		if err := db.QueryRowContext(ctx, `SELECT balance FROM jsonb_arr_w12_4 WHERE id = 1`).Scan(&gotBal); err != nil {
			t.Fatalf("SELECT jsonb_arr 1: %v", err)
		}
		if gotBal != 65 {
			t.Fatalf("jsonb_arr 1 balance=%d want 65", gotBal)
		}
		if err := db.QueryRowContext(ctx, `SELECT balance FROM jsonb_arr_w12_4 WHERE id = 2`).Scan(&gotBal); err != nil {
			t.Fatalf("SELECT jsonb_arr 2: %v", err)
		}
		if gotBal != 100 {
			t.Fatalf("jsonb_arr 2 balance=%d want 100", gotBal)
		}
	})
}

func BenchmarkW12_4_LoadCollectionRowsByIDsAliased256(b *testing.B) {
	conn, db := w12_4_openTestDB(b)
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, `CREATE TABLE bench_load_w12_4 (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL, label TEXT, status BIGINT NOT NULL) ENGINE = row`); err != nil {
		b.Fatalf("CREATE TABLE: %v", err)
	}
	const n = 256
	var sb strings.Builder
	sb.WriteString(`INSERT INTO bench_load_w12_4 (id, balance, label, status) VALUES `)
	for i := 1; i <= n; i++ {
		if i > 1 {
			sb.WriteByte(',')
		}
		fmt.Fprintf(&sb, "(%d, %d, 'acct_%04d', 1)", i, i*100, i)
	}
	if _, err := db.ExecContext(ctx, sb.String()); err != nil {
		b.Fatalf("INSERT: %v", err)
	}

	col, err := conn.mgr.OpenCollection("bench_load_w12_4")
	if err != nil {
		b.Fatalf("OpenCollection: %v", err)
	}
	pkCol := col.MetaView().Options.RowSchema.Columns[0]
	ids := make([][]byte, n)
	for i := 0; i < n; i++ {
		idBytes, ok := encodePKQueryValueForSeek(pkCol, query.Int64Value(int64(i+1)))
		if !ok {
			b.Fatalf("encodePKQueryValueForSeek(%d) failed", i+1)
		}
		ids[i] = bytes.Clone(idBytes)
	}

	// Warm rowTemplateID & caches.
	warm, err := loadCollectionRowsByIDsWithOptions(ctx, col, nil, nil, "bench_load_w12_4", "a", ids, newMemBudget(query.QueryOptions{}), false)
	if err != nil {
		b.Fatalf("warm load: %v", err)
	}
	if len(warm.rows) != n {
		b.Fatalf("warm rows=%d want %d", len(warm.rows), n)
	}
	warm.releaseOwnedSlab()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tbl, err := loadCollectionRowsByIDsWithOptions(ctx, col, nil, nil, "bench_load_w12_4", "a", ids, newMemBudget(query.QueryOptions{}), false)
		if err != nil {
			b.Fatalf("load: %v", err)
		}
		if len(tbl.rows) != n {
			b.Fatalf("rows=%d want %d", len(tbl.rows), n)
		}
		tbl.releaseOwnedSlab()
	}
}

func BenchmarkW12_4_EvalMultiDMLJoinValues256(b *testing.B) {
	conn, db := w12_4_openTestDB(b)
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, `CREATE TABLE bench_join_w12_4 (id BIGINT PRIMARY KEY, balance BIGINT NOT NULL, label TEXT) ENGINE = row`); err != nil {
		b.Fatalf("CREATE TABLE: %v", err)
	}
	const n = 256
	var sb strings.Builder
	sb.WriteString(`INSERT INTO bench_join_w12_4 (id, balance, label) VALUES `)
	for i := 1; i <= n; i++ {
		if i > 1 {
			sb.WriteByte(',')
		}
		fmt.Fprintf(&sb, "(%d, %d, 'acct_%04d')", i, i*100, i)
	}
	if _, err := db.ExecContext(ctx, sb.String()); err != nil {
		b.Fatalf("INSERT: %v", err)
	}

	rawSQL := w12_4_buildValuesUpdateSQL("bench_join_w12_4", "a", n, 5)
	parsed, err := Parse(rawSQL)
	if err != nil {
		b.Fatalf("Parse: %v", err)
	}
	stmt, ok := parsed.(*UpdateStmt)
	if !ok {
		b.Fatalf("expected *UpdateStmt, got %T", parsed)
	}
	joinCtx := withMultiDMLOmitDoc(ctx)

	// Warm rowTemplateID & pools.
	warm, err := evalMultiDMLJoin(joinCtx, conn.mgr, stmt.Table, stmt.Alias, stmt.From, stmt.FromJoins, stmt.Where, nil, query.QueryOptions{}, newMemBudget(query.QueryOptions{}), nil)
	if err != nil {
		b.Fatalf("warm evalMultiDMLJoin: %v", err)
	}
	if len(warm.matchedIDs) != n {
		b.Fatalf("warm matchedIDs=%d want %d", len(warm.matchedIDs), n)
	}
	warm.releaseJoinedSlab()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := evalMultiDMLJoin(joinCtx, conn.mgr, stmt.Table, stmt.Alias, stmt.From, stmt.FromJoins, stmt.Where, nil, query.QueryOptions{}, newMemBudget(query.QueryOptions{}), nil)
		if err != nil {
			b.Fatalf("evalMultiDMLJoin: %v", err)
		}
		if len(res.matchedIDs) != n {
			b.Fatalf("matchedIDs=%d want %d", len(res.matchedIDs), n)
		}
		res.releaseJoinedSlab()
	}
}
