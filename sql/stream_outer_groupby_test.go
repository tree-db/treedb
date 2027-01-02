package sql

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strings"
	"testing"

	"treedb.dev/collections"
	"treedb.dev/query"
)

func setupStreamOuterHitsDB(t *testing.T, rowCount int) (*collections.CollectionManager, *stdsql.DB, func()) {
	t.Helper()
	mgr, db, cleanup := cb1b4OpenTestDB(t)
	cb1b4ExecMust(t, db, `CREATE TABLE hits (
		CounterID INT NOT NULL,
		UserID INT NOT NULL,
		FUniqID INT NOT NULL,
		ClientIP INT NOT NULL,
		URL TEXT NOT NULL,
		SearchPhrase TEXT NOT NULL,
		AdvEngineID INT NOT NULL
	) ENGINE = column`)
	cb1b4ExecMust(t, db, `CREATE TABLE hits_empty (
		CounterID INT NOT NULL,
		UserID INT NOT NULL,
		FUniqID INT NOT NULL,
		ClientIP INT NOT NULL,
		URL TEXT NOT NULL,
		SearchPhrase TEXT NOT NULL,
		AdvEngineID INT NOT NULL
	) ENGINE = column`)

	if rowCount > 0 {
		col, err := mgr.OpenCollection("hits")
		if err != nil {
			cleanup()
			t.Fatalf("open hits: %v", err)
		}
		const batchSize = 1000
		for base := 0; base < rowCount; base += batchSize {
			end := min(base+batchSize, rowCount)
			ids := make([][]byte, 0, end-base)
			docs := make([][]byte, 0, end-base)
			for i := base; i < end; i++ {
				// High cardinality UserID / FUniqID (~rowCount distinct groups) so
				// materializing inner memTable exceeds a tight 2 MiB budget.
				counterID := i % 1500
				userID := 100000 + i
				funiqID := 500000 + i
				clientIP := (i * 37) % 13
				url := fmt.Sprintf("https://site.test/p/%d", i%19)
				phrase := ""
				if i%4 == 0 {
					phrase = fmt.Sprintf("term_%d", i%7)
				}
				adv := i % 3
				ids = append(ids, []byte(fmt.Sprintf("h_%07d", i)))
				docs = append(docs, []byte(fmt.Sprintf(`{"CounterID":%d,"UserID":%d,"FUniqID":%d,"ClientIP":%d,"URL":%q,"SearchPhrase":%q,"AdvEngineID":%d}`,
					counterID, userID, funiqID, clientIP, url, phrase, adv)))
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				cleanup()
				t.Fatalf("InsertBatch: %v", err)
			}
		}
		if err := col.Flush(); err != nil {
			cleanup()
			t.Fatalf("Flush: %v", err)
		}
	}
	return mgr, db, cleanup
}

func assertSQLRowsEqual(t *testing.T, label string, got, want [][]any) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: row count mismatch: got %d, want %d\n got=%v\nwant=%v", label, len(got), len(want), got, want)
	}
	for i := range got {
		if len(got[i]) != len(want[i]) {
			t.Fatalf("%s: row %d col count mismatch: got %d, want %d", label, i, len(got[i]), len(want[i]))
		}
		for j := range got[i] {
			gv, wv := got[i][j], want[i][j]
			if gf, gok := gv.(float64); gok {
				if wf, wok := wv.(float64); wok {
					if math.Abs(gf-wf) <= 1e-9*math.Max(1, math.Abs(wf)) {
						continue
					}
				}
			}
			if !reflect.DeepEqual(gv, wv) {
				t.Fatalf("%s: row %d col %d mismatch:\n got=%#v\nwant=%#v", label, i, j, gv, wv)
			}
		}
	}
}

func memTableToAnyRows(tbl *memTable) [][]any {
	out := make([][]any, len(tbl.rows))
	for i, r := range tbl.rows {
		row := make([]any, len(r))
		for j, v := range r {
			switch v.Kind {
			case query.KindMissing, query.KindNull:
				row[j] = nil
			case query.KindInt64:
				row[j] = v.I64
			case query.KindUint64:
				row[j] = int64(v.U64)
			case query.KindFloat64:
				row[j] = v.F64
			case query.KindBool:
				row[j] = v.Bool
			case query.KindString, query.KindBytes:
				row[j] = v.AsString()
			default:
				row[j] = v
			}
		}
		out[i] = row
	}
	return out
}

func parseSelectStmtForTest(t *testing.T, mgr *collections.CollectionManager, sqlText string) *SelectStmt {
	t.Helper()
	stmt, err := Parse(sqlText)
	if err != nil {
		t.Fatalf("Parse(%q): %v", sqlText, err)
	}
	sel, ok := stmt.(*SelectStmt)
	if !ok {
		t.Fatalf("expected *SelectStmt, got %T", stmt)
	}
	resolved, err := resolveSelectWithSearchPath(context.Background(), mgr, nil, sel)
	if err != nil {
		t.Fatalf("resolveSelectWithSearchPath(%q): %v", sqlText, err)
	}
	return resolved
}

func runHookDirectly(t *testing.T, mgr *collections.CollectionManager, sqlText string, maxMem int64) (*memTable, bool, error) {
	t.Helper()
	sel := parseSelectStmtForTest(t, mgr, sqlText)
	opts := query.QueryOptions{
		MaxMemoryBytes: maxMem,
		NullSemantics:  query.NullSemanticsSQL,
	}
	ec := &extendedExecCtx{
		ctx:    context.Background(),
		mgr:    mgr,
		opts:   opts,
		budget: newMemBudget(opts),
		ctes:   make(map[string]*memTable),
	}
	return tryEvalStreamingOuterGroupBy(ec, sel, nil, false, nil)
}

func runWithoutHook(t *testing.T, mgr *collections.CollectionManager, sqlText string, maxMem int64) (*memTable, error) {
	t.Helper()
	prev := tryEvalStreamingOuterGroupByHook
	tryEvalStreamingOuterGroupByHook = nil
	defer func() { tryEvalStreamingOuterGroupByHook = prev }()

	sel := parseSelectStmtForTest(t, mgr, sqlText)
	opts := query.QueryOptions{
		MaxMemoryBytes: maxMem,
		NullSemantics:  query.NullSemanticsSQL,
	}
	ec := &extendedExecCtx{
		ctx:    context.Background(),
		mgr:    mgr,
		opts:   opts,
		budget: newMemBudget(opts),
		ctes:   make(map[string]*memTable),
	}
	return ec.evalSelect(sel, nil)
}

func TestStreamOuterGroupBy_Q015_Q039_Q086_Q095_Q099_BoundedMemParity(t *testing.T) {
	// 18,000 rows with 18,000 unique UserIDs/FUniqIDs exceeds a 2 MiB budget when
	// materializing inner memTable ([][]query.Value), proving streaming is required.
	mgr, db, cleanup := setupStreamOuterHitsDB(t, 18000)
	defer cleanup()

	const tightMem = int64(2 << 20)
	const largeMem = int64(64 << 20)

	tightDB := OpenDB(mgr, WithMaxMemoryBytes(tightMem))
	defer tightDB.Close()

	// Note: q015 is tested directly through tryEvalStreamingOuterGroupBy until
	// the 6-line hook move above `if stmt.setOp != nil` lands in sql/subquery.go
	// (Option B). q039, q086, q095, and q099 run end-to-end through stdsql.DB.
	q015 := func(tbl string) string {
		return fmt.Sprintf(`
			WITH per_user AS (
				SELECT UserID, COUNT(*) AS cnt, COUNT(DISTINCT ClientIP) AS ips
				FROM %s
				GROUP BY UserID
			),
			buckets AS (
				SELECT CASE
					WHEN ips <= 1 THEN 1
					WHEN ips <= 3 THEN 2
					ELSE 3
				END AS bucket_id, ips
				FROM per_user
			)
			SELECT bucket_id, COUNT(*) AS users, MAX(ips) AS max_ips
			FROM buckets
			GROUP BY bucket_id
			UNION ALL
			SELECT 99, COUNT(*) AS users, MAX(ips) AS max_ips
			FROM buckets
			ORDER BY bucket_id
		`, tbl)
	}
	q039 := func(tbl string) string {
		return fmt.Sprintf(`
			WITH uv AS (
				SELECT CounterID, UserID, COUNT(*) AS views
				FROM %s
				GROUP BY CounterID, UserID
			),
			c AS (
				SELECT CounterID, COUNT(*) AS users, SUM(views) AS total_views
				FROM uv
				GROUP BY CounterID
				HAVING COUNT(*) >= 1
			)
			SELECT CASE
				WHEN users <= 5 THEN 1
				WHEN users <= 12 THEN 2
				ELSE 3
			END AS depth_class,
			COUNT(*) AS sites,
			SUM(total_views) AS all_views
			FROM c
			GROUP BY depth_class
			ORDER BY depth_class
		`, tbl)
	}
	q086 := func(tbl string) string {
		return fmt.Sprintf(`
			WITH drift_values AS (
				SELECT UserID, COUNT(*) AS hits_cnt, MAX(ClientIP) - MIN(ClientIP) AS ip_drift
				FROM %s
				WHERE AdvEngineID >= 0
				GROUP BY UserID
			)
			SELECT CASE WHEN ip_drift = 0 THEN 0 ELSE 1 END AS drifted,
			       COUNT(*) AS users,
			       SUM(hits_cnt) AS total_hits
			FROM drift_values
			GROUP BY drifted
			ORDER BY drifted
		`, tbl)
	}
	q095 := func(tbl string) string {
		return fmt.Sprintf(`
			WITH per_funiq AS (
				SELECT FUniqID, COUNT(DISTINCT URL) AS urls, COUNT(DISTINCT ClientIP) AS ips
				FROM %s
				GROUP BY FUniqID
			)
			SELECT CASE WHEN urls <= 1 THEN 'one' ELSE 'many' END AS user_bucket,
			       COUNT(*) AS users,
			       SUM(ips) AS total_ips
			FROM per_funiq
			GROUP BY user_bucket
			ORDER BY user_bucket
		`, tbl)
	}
	q099 := func(tbl string) string {
		return fmt.Sprintf(`
			SELECT CASE
				WHEN ips <= 1 THEN 1
				WHEN ips <= 2 THEN 2
				ELSE 3
			END AS ip_bucket,
			COUNT(*) AS users,
			SUM(cnt) AS total_hits
			FROM (
				SELECT UserID, COUNT(*) AS cnt, COUNT(DISTINCT ClientIP) AS ips
				FROM %s
				GROUP BY UserID
			) u
			GROUP BY ip_bucket
			ORDER BY ip_bucket
		`, tbl)
	}

	// q015: populated + empty table parity via direct hook call.
	t.Run("q015_dual_branch_union_all", func(t *testing.T) {
		sqlText := q015("hits")
		if _, err := runWithoutHook(t, mgr, sqlText, tightMem); !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("expected unstreamed q015 under 2 MiB to fail with ErrMemoryLimitExceeded, got %v", err)
		}
		refTbl, err := runWithoutHook(t, mgr, sqlText, largeMem)
		if err != nil {
			t.Fatalf("reference q015 failed: %v", err)
		}
		beforeHits := streamOuterGroupByHits.Load()
		gotTbl, handled, err := runHookDirectly(t, mgr, sqlText, tightMem)
		if err != nil || !handled {
			t.Fatalf("streaming q015 handled=%v err=%v", handled, err)
		}
		if streamOuterGroupByHits.Load() <= beforeHits {
			t.Fatalf("expected streamOuterGroupByHits to increment for q015")
		}
		assertSQLRowsEqual(t, "q015_populated", memTableToAnyRows(gotTbl), memTableToAnyRows(refTbl))

		// 0-row empty table: branch 1 emits 0 rows, branch 2 emits [99, 0, NULL].
		emptySQL := q015("hits_empty")
		refEmpty, err := runWithoutHook(t, mgr, emptySQL, largeMem)
		if err != nil {
			t.Fatalf("reference empty q015 failed: %v", err)
		}
		gotEmpty, handled, err := runHookDirectly(t, mgr, emptySQL, tightMem)
		if err != nil || !handled {
			t.Fatalf("streaming empty q015 handled=%v err=%v", handled, err)
		}
		assertSQLRowsEqual(t, "q015_empty", memTableToAnyRows(gotEmpty), memTableToAnyRows(refEmpty))
		wantEmpty := [][]any{{int64(99), int64(0), nil}}
		assertSQLRowsEqual(t, "q015_empty_exact", memTableToAnyRows(gotEmpty), wantEmpty)
	})

	// End-to-end SQL tests for q039, q086, q095, q099.
	cases := []struct {
		name  string
		build func(string) string
	}{
		{"q039_3stage_uv_c_depth_class", q039},
		{"q086_drift_values", q086},
		{"q095_multi_count_distinct_funiqid", q095},
		{"q099_userid_ip_bucket", q099},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sqlText := tc.build("hits")
			// Confirm unstreamed materialization blows the 2 MiB budget.
			if _, err := runWithoutHook(t, mgr, sqlText, tightMem); !errors.Is(err, query.ErrMemoryLimitExceeded) {
				t.Fatalf("%s: expected unstreamed execution under 2 MiB to fail with ErrMemoryLimitExceeded, got %v", tc.name, err)
			}
			refTbl, err := runWithoutHook(t, mgr, sqlText, largeMem)
			if err != nil {
				t.Fatalf("%s: reference failed: %v", tc.name, err)
			}
			beforeHits := streamOuterGroupByHits.Load()
			got := cb1b4QueryRows(t, tightDB, sqlText)
			if streamOuterGroupByHits.Load() <= beforeHits {
				t.Fatalf("%s: expected streamOuterGroupByHits to increment", tc.name)
			}
			assertSQLRowsEqual(t, tc.name, got, memTableToAnyRows(refTbl))

			// Empty table parity.
			emptySQL := tc.build("hits_empty")
			refEmpty, err := runWithoutHook(t, mgr, emptySQL, largeMem)
			if err != nil {
				t.Fatalf("%s empty reference failed: %v", tc.name, err)
			}
			gotEmpty := cb1b4QueryRows(t, tightDB, emptySQL)
			assertSQLRowsEqual(t, tc.name+"_empty", gotEmpty, memTableToAnyRows(refEmpty))
		})
	}

	// Verify Stage 2 queryspill.Store spillover specifically when c exceeds budget.
	t.Run("q039_stage2_queryspill_under_tight_budget", func(t *testing.T) {
		sqlText := q039("hits")
		refTbl, err := runWithoutHook(t, mgr, sqlText, largeMem)
		if err != nil {
			t.Fatalf("q039 reference failed: %v", err)
		}
		beforeSpills := streamOuterStage2SpillEvents.Load()
		beforeChunks := streamOuterStage2SpillChunks.Load()
		// 1500 CounterIDs * ~180B/entry ≈ 270 KiB > stage2Budget (128 KiB / 2 = 64 KiB).
		gotTbl, handled, err := runHookDirectly(t, mgr, sqlText, 128<<10)
		if err != nil || !handled {
			t.Fatalf("q039 tight stage2 handled=%v err=%v", handled, err)
		}
		if streamOuterStage2SpillEvents.Load() <= beforeSpills || streamOuterStage2SpillChunks.Load() <= beforeChunks {
			t.Fatalf("expected Stage 2 queryspill spillover: events delta=%d chunks delta=%d",
				streamOuterStage2SpillEvents.Load()-beforeSpills,
				streamOuterStage2SpillChunks.Load()-beforeChunks)
		}
		assertSQLRowsEqual(t, "q039_spilled", memTableToAnyRows(gotTbl), memTableToAnyRows(refTbl))
	})

	// Suppress unused db variable cleanly if needed; also check simple sanity via db.
	_ = db
}

func TestStreamOuterGroupBy_DeclinesAndSemantics(t *testing.T) {
	mgr, db, cleanup := setupStreamOuterHitsDB(t, 200)
	defer cleanup()

	baseSQL := `
		WITH u AS (
			SELECT UserID, COUNT(*) AS cnt
			FROM hits
			GROUP BY UserID
			HAVING COUNT(*) >= 1
		)
		SELECT CAST(cnt AS INT) AS c, COUNT(*) AS users
		FROM u
		GROUP BY CAST(cnt AS INT)
		ORDER BY c DESC
		LIMIT 5 OFFSET 0
	`

	t.Run("having_cast_orderby_limit_offset_parity", func(t *testing.T) {
		refTbl, err := runWithoutHook(t, mgr, baseSQL, 16<<20)
		if err != nil {
			t.Fatalf("ref failed: %v", err)
		}
		got := cb1b4QueryRows(t, db, baseSQL)
		assertSQLRowsEqual(t, "having_cast", got, memTableToAnyRows(refTbl))
	})

	t.Run("declines_rnHint_zeroRow_volatile_and_maxResultBytes", func(t *testing.T) {
		sel := parseSelectStmtForTest(t, mgr, baseSQL)
		opts := query.QueryOptions{MaxMemoryBytes: 16 << 20, NullSemantics: query.NullSemanticsSQL}
		ec := &extendedExecCtx{
			ctx:    context.Background(),
			mgr:    mgr,
			opts:   opts,
			budget: newMemBudget(opts),
			ctes:   make(map[string]*memTable),
		}

		if _, handled, err := tryEvalStreamingOuterGroupBy(ec, sel, nil, true, nil); err != nil || handled {
			t.Fatalf("zeroRowMode should decline: handled=%v err=%v", handled, err)
		}
		if _, handled, err := tryEvalStreamingOuterGroupBy(ec, sel, nil, false, &rowNumberTopKHint{}); err != nil || handled {
			t.Fatalf("rnHint != nil should decline: handled=%v err=%v", handled, err)
		}
		volSel := parseSelectStmtForTest(t, mgr, `
			WITH u AS (SELECT UserID, COUNT(*) AS cnt FROM hits GROUP BY UserID)
			SELECT RANDOM() AS r, COUNT(*) FROM u GROUP BY RANDOM()
		`)
		if _, handled, err := tryEvalStreamingOuterGroupBy(ec, volSel, nil, false, nil); err != nil || handled {
			t.Fatalf("volatile RANDOM() should decline: handled=%v err=%v", handled, err)
		}
		resOpts := query.QueryOptions{MaxMemoryBytes: 16 << 20, MaxResultBytes: 1024, NullSemantics: query.NullSemanticsSQL}
		resEC := &extendedExecCtx{
			ctx:    context.Background(),
			mgr:    mgr,
			opts:   resOpts,
			budget: newMemBudget(resOpts),
			ctes:   make(map[string]*memTable),
		}
		if _, handled, err := tryEvalStreamingOuterGroupBy(resEC, sel, nil, false, nil); err != nil || handled {
			t.Fatalf("MaxResultBytes > 0 should decline: handled=%v err=%v", handled, err)
		}
	})

	t.Run("propagates_canceled_context", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		sel := parseSelectStmtForTest(t, mgr, baseSQL)
		opts := query.QueryOptions{MaxMemoryBytes: 16 << 20, NullSemantics: query.NullSemanticsSQL}
		ec := &extendedExecCtx{
			ctx:    ctx,
			mgr:    mgr,
			opts:   opts,
			budget: newMemBudget(opts),
			ctes:   make(map[string]*memTable),
		}
		_, _, err := tryEvalStreamingOuterGroupBy(ec, sel, nil, false, nil)
		if !errors.Is(err, context.Canceled) && (err == nil || !strings.Contains(err.Error(), "context canceled")) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
	})

	t.Run("qualified_source_refs_and_exact_case_orderby_aliases", func(t *testing.T) {
		qualSQL := `
			WITH u AS (
				SELECT UserID, COUNT(*) AS cnt, MAX(ClientIP) AS max_ip
				FROM hits
				GROUP BY UserID
			),
			b AS (
				SELECT u.cnt AS c, u.max_ip AS ip
				FROM u
				WHERE u.cnt >= 1
			)
			SELECT SUM(b.c) AS total_c, MAX(b.ip) AS top_ip
			FROM b
		`
		refQual, err := runWithoutHook(t, mgr, qualSQL, 16<<20)
		if err != nil {
			t.Fatalf("qualified ref failed: %v", err)
		}
		beforeHits := streamOuterGroupByHits.Load()
		gotQual := cb1b4QueryRows(t, db, qualSQL)
		if streamOuterGroupByHits.Load() <= beforeHits {
			t.Fatalf("expected streaming path for qualified refs")
		}
		assertSQLRowsEqual(t, "qualified_source_refs", gotQual, memTableToAnyRows(refQual))

		// Qualified ref with FROM alias (FROM u AS x).
		aliasSQL := `
			WITH u AS (
				SELECT UserID, COUNT(*) AS cnt
				FROM hits
				GROUP BY UserID
			)
			SELECT SUM(x.cnt) AS total_cnt
			FROM u AS x
		`
		refAlias, err := runWithoutHook(t, mgr, aliasSQL, 16<<20)
		if err != nil {
			t.Fatalf("alias ref failed: %v", err)
		}
		gotAlias := cb1b4QueryRows(t, db, aliasSQL)
		assertSQLRowsEqual(t, "qualified_alias_ref", gotAlias, memTableToAnyRows(refAlias))

		// Exact-case ORDER BY alias resolution ("X" vs "x" must NOT fold/collide!).
		caseUpSQL := `
			WITH u AS (
				SELECT CounterID AS k, COUNT(*) AS cnt
				FROM hits
				GROUP BY CounterID
			)
			SELECT u.k AS "X", -u.k AS "x", COUNT(*) AS c
			FROM u
			GROUP BY u.k
			ORDER BY "X" ASC
			LIMIT 1
		`
		refUp, err := runWithoutHook(t, mgr, caseUpSQL, 16<<20)
		if err != nil {
			t.Fatalf("caseUp ref failed: %v", err)
		}
		gotUp := cb1b4QueryRows(t, db, caseUpSQL)
		assertSQLRowsEqual(t, "exact_case_orderby_X", gotUp, memTableToAnyRows(refUp))

		caseLoSQL := `
			WITH u AS (
				SELECT CounterID AS k, COUNT(*) AS cnt
				FROM hits
				GROUP BY CounterID
			)
			SELECT u.k AS "X", -u.k AS "x", COUNT(*) AS c
			FROM u
			GROUP BY u.k
			ORDER BY "x" ASC
			LIMIT 1
		`
		refLo, err := runWithoutHook(t, mgr, caseLoSQL, 16<<20)
		if err != nil {
			t.Fatalf("caseLo ref failed: %v", err)
		}
		gotLo := cb1b4QueryRows(t, db, caseLoSQL)
		assertSQLRowsEqual(t, "exact_case_orderby_x", gotLo, memTableToAnyRows(refLo))
	})

	t.Run("derived_column_aliases_decline_and_exact_cte_names_and_norm_proj", func(t *testing.T) {
		// 1. Derived table with column alias list must decline cleanly (not drop aliases).
		derivedAliasSQL := `
			SELECT k_renamed, COUNT(*) AS c
			FROM (
				SELECT UserID, COUNT(*) AS cnt
				FROM hits
				GROUP BY UserID
			) AS d(k_renamed, v_renamed)
			GROUP BY k_renamed
		`
		sel := parseSelectStmtForTest(t, mgr, derivedAliasSQL)
		opts := query.QueryOptions{MaxMemoryBytes: 16 << 20, NullSemantics: query.NullSemanticsSQL}
		ec := &extendedExecCtx{
			ctx:    context.Background(),
			mgr:    mgr,
			opts:   opts,
			budget: newMemBudget(opts),
			ctes:   make(map[string]*memTable),
		}
		if _, handled, err := tryEvalStreamingOuterGroupBy(ec, sel, nil, false, nil); err != nil || handled {
			t.Fatalf("derived ColumnAliases should decline: handled=%v err=%v", handled, err)
		}

		// 2. Quoted CTE "A" must NOT match lowercase table `a`!
		cb1b4ExecMust(t, db, `CREATE TABLE a (k INT NOT NULL, v INT NOT NULL) ENGINE = column`)
		cb1b4ExecMust(t, db, `INSERT INTO a VALUES (1, 100), (2, 200)`)
		cteCaseSQL := `
			WITH "A" AS (
				SELECT UserID AS k, COUNT(*) AS v
				FROM hits
				GROUP BY UserID
			)
			SELECT k, SUM(v) AS sv
			FROM a
			GROUP BY k
			ORDER BY k
		`
		refCase, err := runWithoutHook(t, mgr, cteCaseSQL, 16<<20)
		if err != nil {
			t.Fatalf("cteCase ref failed: %v", err)
		}
		gotCase := cb1b4QueryRows(t, db, cteCaseSQL)
		assertSQLRowsEqual(t, "exact_cte_name_A_vs_a", gotCase, memTableToAnyRows(refCase))

		// 3. Projection CTE selecting qualified column without explicit alias normalizes name.
		normProjSQL := `
			WITH u AS (
				SELECT UserID, COUNT(*) AS cnt
				FROM hits
				GROUP BY UserID
			),
			p AS (
				SELECT u.cnt
				FROM u
			)
			SELECT SUM(cnt) AS total_cnt
			FROM p
		`
		refNorm, err := runWithoutHook(t, mgr, normProjSQL, 16<<20)
		if err != nil {
			t.Fatalf("normProj ref failed: %v", err)
		}
		beforeHits := streamOuterGroupByHits.Load()
		gotNorm := cb1b4QueryRows(t, db, normProjSQL)
		if streamOuterGroupByHits.Load() <= beforeHits {
			t.Fatalf("expected streaming path for normalized qualified projection CTE")
		}
		assertSQLRowsEqual(t, "norm_qualified_proj_cte", gotNorm, memTableToAnyRows(refNorm))

		// 4. Exact-case GROUP BY and HAVING alias preservation ("X" vs "x").
		gbCaseSQL := `
			WITH u AS (
				SELECT CounterID AS k, COUNT(*) AS cnt
				FROM hits
				GROUP BY CounterID
			)
			SELECT u.k % 5 AS "X", (u.k + 1) % 5 AS "x", COUNT(*) AS c
			FROM u
			GROUP BY "X", "x"
			HAVING "X" >= 2
			ORDER BY "X", "x"
		`
		refGBCase, err := runWithoutHook(t, mgr, gbCaseSQL, 16<<20)
		if err != nil {
			t.Fatalf("gbCase ref failed: %v", err)
		}
		gotGBCase := cb1b4QueryRows(t, db, gbCaseSQL)
		assertSQLRowsEqual(t, "exact_case_groupby_having_X_x", gotGBCase, memTableToAnyRows(refGBCase))
	})

	t.Run("orderby_ordinal_bounds_hidden_alias_collision_unsupported_agg_and_stage2_norm", func(t *testing.T) {
		opts := query.QueryOptions{MaxMemoryBytes: 16 << 20, NullSemantics: query.NullSemanticsSQL}
		newEC := func() *extendedExecCtx {
			return &extendedExecCtx{
				ctx:    context.Background(),
				mgr:    mgr,
				opts:   opts,
				budget: newMemBudget(opts),
				ctes:   make(map[string]*memTable),
			}
		}

		// 1. Out-of-range ORDER BY ordinal must decline fast path.
		oorSQL := `
			WITH u AS (SELECT UserID, COUNT(*) AS cnt FROM hits GROUP BY UserID)
			SELECT COUNT(*) AS c FROM u ORDER BY 99
		`
		if _, handled, err := tryEvalStreamingOuterGroupBy(newEC(), parseSelectStmtForTest(t, mgr, oorSQL), nil, false, nil); err != nil || handled {
			t.Fatalf("out-of-range ORDER BY ordinal should decline: handled=%v err=%v", handled, err)
		}

		// 2. User alias __sog_ob_0 must NOT collide with synthesized hidden sort alias.
		collideSQL := `
			WITH u AS (SELECT CounterID, COUNT(*) AS cnt FROM hits GROUP BY CounterID)
			SELECT CounterID AS __sog_ob_0, COUNT(*) AS c
			FROM u
			GROUP BY CounterID
			ORDER BY CounterID DESC, COUNT(*) ASC
			LIMIT 5
		`
		refCollide, err := runWithoutHook(t, mgr, collideSQL, 16<<20)
		if err != nil {
			t.Fatalf("collide ref failed: %v", err)
		}
		beforeHits := streamOuterGroupByHits.Load()
		gotCollide := cb1b4QueryRows(t, db, collideSQL)
		if streamOuterGroupByHits.Load() <= beforeHits {
			t.Fatalf("expected streaming path for __sog_ob_0 collision test")
		}
		assertSQLRowsEqual(t, "hidden_alias_collision", gotCollide, memTableToAnyRows(refCollide))

		// 3. Unsupported aggregate (STRING_AGG) must decline cleanly.
		strAggSQL := `
			WITH u AS (SELECT UserID, COUNT(*) AS cnt FROM hits GROUP BY UserID)
			SELECT STRING_AGG('x', ',') AS s FROM u
		`
		if _, handled, err := tryEvalStreamingOuterGroupBy(newEC(), parseSelectStmtForTest(t, mgr, strAggSQL), nil, false, nil); err != nil || handled {
			t.Fatalf("STRING_AGG should decline: handled=%v err=%v", handled, err)
		}

		// 4. Intermediate aggregate CTE normalizes qualified output name (u.UserID -> UserID).
		stage2NormSQL := `
			WITH u AS (SELECT UserID, COUNT(*) AS cnt FROM hits GROUP BY UserID),
			c AS (SELECT u.UserID, SUM(cnt) AS n FROM u GROUP BY u.UserID)
			SELECT SUM(UserID) AS sum_uid FROM c
		`
		refStage2Norm, err := runWithoutHook(t, mgr, stage2NormSQL, 16<<20)
		if err != nil {
			t.Fatalf("stage2Norm ref failed: %v", err)
		}
		beforeHits = streamOuterGroupByHits.Load()
		gotStage2Norm := cb1b4QueryRows(t, db, stage2NormSQL)
		if streamOuterGroupByHits.Load() <= beforeHits {
			t.Fatalf("expected streaming path for normalized stage2 CTE output")
		}
		assertSQLRowsEqual(t, "stage2_norm_qualified_col", gotStage2Norm, memTableToAnyRows(refStage2Norm))

		// 5. catalogCtx / sessionLookup propagation (to_regclass('hits')).
		catSQL := `
			WITH u AS (SELECT UserID, COUNT(*) AS cnt FROM hits GROUP BY UserID)
			SELECT to_regclass('hits')::text AS reg, COUNT(*) AS c
			FROM u
		`
		prevHook := tryEvalStreamingOuterGroupByHook
		tryEvalStreamingOuterGroupByHook = nil
		refCat := cb1b4QueryRows(t, db, catSQL)
		tryEvalStreamingOuterGroupByHook = prevHook
		beforeHits = streamOuterGroupByHits.Load()
		gotCat := cb1b4QueryRows(t, db, catSQL)
		if streamOuterGroupByHits.Load() <= beforeHits {
			t.Fatalf("expected streaming path for to_regclass query")
		}
		if len(gotCat) != 1 || gotCat[0][0] == nil {
			t.Fatalf("expected non-nil OID for to_regclass('hits'), got %v", gotCat)
		}
		assertSQLRowsEqual(t, "catalog_ctx_to_regclass", gotCat, refCat)

		// 6. Preserve asPGArrayCols metadata so MIN(parse_ident('a.b')) and
		// array group keys format as PostgreSQL {a,b} instead of JSON ["a","b"].
		arrSQL := `
			WITH u AS (SELECT UserID, COUNT(*) AS cnt FROM hits GROUP BY UserID)
			SELECT MIN(parse_ident('a.b'))::text AS mn, COUNT(*) AS c
			FROM u
			GROUP BY parse_ident('a.b')
		`
		tryEvalStreamingOuterGroupByHook = nil
		refArr := cb1b4QueryRows(t, db, arrSQL)
		tryEvalStreamingOuterGroupByHook = prevHook
		beforeHits = streamOuterGroupByHits.Load()
		gotArr := cb1b4QueryRows(t, db, arrSQL)
		if streamOuterGroupByHits.Load() <= beforeHits {
			t.Fatalf("expected streaming path for pg array metadata test")
		}
		if len(gotArr) != 1 || gotArr[0][0] != "{a,b}" {
			t.Fatalf("expected PostgreSQL array text {a,b}, got %v", gotArr)
		}
		assertSQLRowsEqual(t, "pg_array_metadata_preserved", gotArr, refArr)
	})

	t.Run("stage2_minmax_growth_cap_and_shared_budget", func(t *testing.T) {
		// 1. Oversized MAX string update on an existing Stage 2 group must be
		// bounded by budget (return ErrMemoryLimitExceeded on single-group
		// overflow, and spill cleanly without double-applying when >1 group).
		sel := parseSelectStmtForTest(t, mgr, `
			WITH u AS (SELECT CounterID, URL FROM hits GROUP BY CounterID, URL),
			c AS (SELECT CounterID, MAX(URL) AS mx FROM u GROUP BY CounterID)
			SELECT COUNT(*) AS cnt FROM c
		`)
		spec := &streamGroupStageSpec{stmt: sel.With[1].Query}
		inSchema := newMemTable([]string{"CounterID", "URL"})
		compiled, ok := compileStreamGroupStage(spec, inSchema, nil)
		if !ok {
			t.Fatalf("compileStreamGroupStage failed")
		}

		// Case A: single group with oversized MAX update -> ErrMemoryLimitExceeded.
		bigStr := strings.Repeat("z", 8192)
		sharedA := &memBudget{limit: 1024}
		sA, ok := newStreamStage2Aggregator(context.Background(), compiled, nil, 1024, sharedA, func([]query.Value) error { return nil })
		if !ok {
			t.Fatalf("newStreamStage2Aggregator failed")
		}
		if err := sA.add([]query.Value{query.Int64Value(1), query.StringValue("a")}); err != nil {
			sA.close()
			t.Fatalf("initial small add failed: %v", err)
		}
		err := sA.add([]query.Value{query.Int64Value(1), query.StringValue(bigStr)})
		sA.close()
		if !errors.Is(err, query.ErrMemoryLimitExceeded) {
			t.Fatalf("expected ErrMemoryLimitExceeded on oversized MAX update, got %v", err)
		}
		if sharedA.used != 0 {
			t.Fatalf("expected balanced shared budget (0) after close, got %d", sharedA.used)
		}

		// Case B: Stage 2 + outer state each fit individually under shared
		// budget (4096 bytes), but together exceed it -> ErrMemoryLimitExceeded
		// and balanced ec.budget.used afterwards.
		sharedB := &memBudget{limit: 4096}
		var outerUsed int64
		sB, ok := newStreamStage2Aggregator(context.Background(), compiled, nil, 4096, sharedB, func(_ []query.Value) error {
			// Simulate outer accumulator charging 3000 bytes while Stage 2 still holds ~2400 bytes.
			outerUsed += 3000
			return sharedB.addBytes(3000)
		})
		if !ok {
			t.Fatalf("newStreamStage2Aggregator B failed")
		}
		for i := 0; i < 4; i++ {
			if err := sB.add([]query.Value{query.Int64Value(int64(i)), query.StringValue(strings.Repeat("x", 400))}); err != nil {
				sB.close()
				t.Fatalf("sB.add(%d) failed: %v", i, err)
			}
		}
		if sharedB.used == 0 || sharedB.used > sharedB.limit {
			sB.close()
			t.Fatalf("expected Stage 2 shared usage in (0, %d], got %d", sharedB.limit, sharedB.used)
		}
		finishErr := sB.finish()
		sB.close()
		if !errors.Is(finishErr, query.ErrMemoryLimitExceeded) {
			t.Fatalf("expected ErrMemoryLimitExceeded when Stage 2 + outer exceed shared budget, got %v", finishErr)
		}
		if sharedB.used != outerUsed {
			t.Fatalf("expected sharedB.used=%d (outer only) after Stage 2 close, got %d", outerUsed, sharedB.used)
		}
	})

	t.Run("json_provenance_and_mixed_json_minmax_parity", func(t *testing.T) {
		prevHook := tryEvalStreamingOuterGroupByHook
		defer func() { tryEvalStreamingOuterGroupByHook = prevHook }()

		// 1. JSON string containing object-shaped text must remain a decoded
		// JSON string through Stage 2 grouping so downstream dotted lookup returns NULL.
		jsonStrSQL := `
			WITH u AS (SELECT UserID, COUNT(*) AS cnt FROM hits GROUP BY UserID),
			c AS (
				SELECT JSON_EXTRACT('{"s":"{\"a\":1}"}', '$.s') AS jv, COUNT(*) AS n
				FROM u
				GROUP BY JSON_EXTRACT('{"s":"{\"a\":1}"}', '$.s')
			)
			SELECT jv->'a' AS dot_a, COUNT(*) AS rows_c
			FROM c
			GROUP BY jv->'a'
		`
		tryEvalStreamingOuterGroupByHook = nil
		refJSON := cb1b4QueryRows(t, db, jsonStrSQL)
		tryEvalStreamingOuterGroupByHook = prevHook
		beforeHits := streamOuterGroupByHits.Load()
		gotJSON := cb1b4QueryRows(t, db, jsonStrSQL)
		if streamOuterGroupByHits.Load() <= beforeHits {
			t.Fatalf("expected streaming path for json_provenance test")
		}
		assertSQLRowsEqual(t, "json_string_provenance_stage2", gotJSON, refJSON)

		// 2. Mixed JSON/JSONB MIN/MAX argument must preserve JSON string "123"
		// instead of numeric 123 (via compileMixedJSONNormalizedExpr).
		mixedSQL := `
			WITH u AS (SELECT UserID, COUNT(*) AS cnt FROM hits GROUP BY UserID)
			SELECT MIN(COALESCE(JSON_EXTRACT('{"x":"123"}', '$.x'), CAST('{}' AS JSONB))) AS mx, COUNT(*) AS c
			FROM u
		`
		tryEvalStreamingOuterGroupByHook = nil
		refMixed := cb1b4QueryRows(t, db, mixedSQL)
		tryEvalStreamingOuterGroupByHook = prevHook
		beforeHits = streamOuterGroupByHits.Load()
		gotMixed := cb1b4QueryRows(t, db, mixedSQL)
		if streamOuterGroupByHits.Load() <= beforeHits {
			t.Fatalf("expected streaming path for mixed_json_minmax test")
		}
		assertSQLRowsEqual(t, "mixed_json_minmax_parity", gotMixed, refMixed)
	})
}
