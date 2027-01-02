package sql

import (
	"context"
	stdsql "database/sql"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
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

	// All 5 queries (including q015 UNION ALL) run end-to-end through stdsql.DB.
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

	// q015: populated + empty table parity end-to-end through stdsql.DB.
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
		got := cb1b4QueryRows(t, tightDB, sqlText)
		if streamOuterGroupByHits.Load() <= beforeHits {
			t.Fatalf("expected streamOuterGroupByHits to increment for q015 via stdsql.DB")
		}
		assertSQLRowsEqual(t, "q015_populated", got, memTableToAnyRows(refTbl))

		// 0-row empty table: branch 1 emits 0 rows, branch 2 emits [99, 0, NULL].
		emptySQL := q015("hits_empty")
		refEmpty, err := runWithoutHook(t, mgr, emptySQL, largeMem)
		if err != nil {
			t.Fatalf("reference empty q015 failed: %v", err)
		}
		gotEmpty := cb1b4QueryRows(t, tightDB, emptySQL)
		assertSQLRowsEqual(t, "q015_empty", gotEmpty, memTableToAnyRows(refEmpty))
		wantEmpty := [][]any{{int64(99), int64(0), nil}}
		assertSQLRowsEqual(t, "q015_empty_exact", gotEmpty, wantEmpty)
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
			// Note: for q039, disabling tryEvalStreamingOuterGroupByHook alone still
			// allows T2 CTE-pair streaming of uv->c inside the WITH loop, so verify
			// uv materialization directly exceeds 2 MiB when q039 succeeds.
			if _, err := runWithoutHook(t, mgr, sqlText, tightMem); !errors.Is(err, query.ErrMemoryLimitExceeded) {
				if tc.name == "q039_3stage_uv_c_depth_class" && err == nil {
					uvOnly := `SELECT CounterID, UserID, COUNT(*) AS views FROM hits GROUP BY CounterID, UserID`
					if _, uvErr := runWithoutHook(t, mgr, uvOnly, tightMem); !errors.Is(uvErr, query.ErrMemoryLimitExceeded) {
						t.Fatalf("%s: expected unstreamed uv under 2 MiB to fail with ErrMemoryLimitExceeded, got %v", tc.name, uvErr)
					}
				} else {
					t.Fatalf("%s: expected unstreamed execution under 2 MiB to fail with ErrMemoryLimitExceeded, got %v", tc.name, err)
				}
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

func assertNoLeakedCB1B8SpillDirs(t *testing.T) {
	t.Helper()
	entries, err := os.ReadDir(os.TempDir())
	if err != nil {
		t.Fatalf("ReadDir(temp): %v", err)
	}
	for _, ent := range entries {
		name := ent.Name()
		if strings.HasPrefix(name, "treedb-sog-") || strings.HasPrefix(name, "treedb-win-runsum-") {
			t.Fatalf("leaked spill temp dir: %s", filepath.Join(os.TempDir(), name))
		}
	}
}

func TestQ015_SetOpMetadataReconciliationAndLimitZero(t *testing.T) {
	_, db, cleanup := setupStreamOuterHitsDB(t, 120)
	defer cleanup()
	defer assertNoLeakedCB1B8SpillDirs(t)

	prevHook := tryEvalStreamingOuterGroupByHook
	defer func() { tryEvalStreamingOuterGroupByHook = prevHook }()

	// Branch 1 emits decoded JSON string; branch 2 emits JSONB or plain text.
	jsonUnionSQL := `
		WITH u AS (
			SELECT UserID, COUNT(*) AS cnt
			FROM hits
			GROUP BY UserID
		)
		SELECT JSON_EXTRACT('{"s":"hello"}', '$.s') AS v, COUNT(*) AS c
		FROM u
		GROUP BY JSON_EXTRACT('{"s":"hello"}', '$.s')
		UNION ALL
		SELECT CAST('{"k":1}' AS JSONB) AS v, COUNT(*) AS c
		FROM u
		ORDER BY c DESC
	`
	tryEvalStreamingOuterGroupByHook = nil
	refJSON := cb1b4QueryRows(t, db, jsonUnionSQL)
	tryEvalStreamingOuterGroupByHook = prevHook
	beforeHits := streamOuterGroupByHits.Load()
	gotJSON := cb1b4QueryRows(t, db, jsonUnionSQL)
	if streamOuterGroupByHits.Load() <= beforeHits {
		t.Fatalf("expected streaming path for UNION ALL JSON metadata reconciliation")
	}
	assertSQLRowsEqual(t, "q015_json_reconcile", gotJSON, refJSON)

	// Branch 1 emits PGArray; branch 2 emits non-array scalar -> scalarTypes cleared safely.
	scalarMixSQL := `
		WITH u AS (
			SELECT UserID, COUNT(*) AS cnt
			FROM hits
			GROUP BY UserID
		)
		SELECT CAST(COUNT(*) AS INT) AS v, 1 AS tag
		FROM u
		UNION ALL
		SELECT CAST(COUNT(*) AS TEXT) AS v, 2 AS tag
		FROM u
		ORDER BY tag
	`
	tryEvalStreamingOuterGroupByHook = nil
	refMix := cb1b4QueryRows(t, db, scalarMixSQL)
	tryEvalStreamingOuterGroupByHook = prevHook
	gotMix := cb1b4QueryRows(t, db, scalarMixSQL)
	assertSQLRowsEqual(t, "q015_scalar_mix", gotMix, refMix)

	// Trailing LIMIT 0 on UNION ALL must return 0 rows and skip streaming hook.
	limitZeroSQL := `
		WITH u AS (
			SELECT UserID, COUNT(*) AS cnt
			FROM hits
			GROUP BY UserID
		)
		SELECT COUNT(*) AS c FROM u
		UNION ALL
		SELECT COUNT(*) AS c FROM u
		LIMIT 0
	`
	beforeHits = streamOuterGroupByHits.Load()
	gotZero := cb1b4QueryRows(t, db, limitZeroSQL)
	if streamOuterGroupByHits.Load() != beforeHits {
		t.Fatalf("expected LIMIT 0 UNION ALL to decline streaming hook")
	}
	if len(gotZero) != 0 {
		t.Fatalf("expected 0 rows for LIMIT 0 UNION ALL, got %v", gotZero)
	}
}

func TestQ010_SingleConsumerCTEPairStreaming(t *testing.T) {
	// 12,000 rows with 12,000 distinct (ClientIP, UserID) pairs overflows a 1 MiB
	// budget when materializing m into ec.ctes["m"], proving CTE-pair streaming.
	mgr, db, cleanup := setupStreamOuterHitsDB(t, 12000)
	defer cleanup()
	defer assertNoLeakedCB1B8SpillDirs(t)

	cb1b4ExecMust(t, db, `CREATE TABLE ip_info (ClientIP INT NOT NULL, label TEXT NOT NULL) ENGINE = column`)
	for ip := 0; ip < 13; ip++ {
		cb1b4ExecMust(t, db, fmt.Sprintf(`INSERT INTO ip_info VALUES (%d, 'ip_%02d')`, ip, ip))
	}

	const tightMem = int64(1 << 20)
	const largeMem = int64(64 << 20)
	tightDB := OpenDB(mgr, WithMaxMemoryBytes(tightMem))
	defer tightDB.Close()

	q010 := func(tbl string) string {
		return fmt.Sprintf(`
			WITH m AS (
				SELECT ClientIP, UserID, COUNT(*) AS hits
				FROM %s
				GROUP BY ClientIP, UserID
			),
			p AS (
				SELECT ClientIP, COUNT(*) AS users, SUM(hits) AS total_hits
				FROM m
				GROUP BY ClientIP
				ORDER BY total_hits DESC, ClientIP ASC
				LIMIT 10
			),
			info AS (
				SELECT ClientIP, label FROM ip_info
			)
			SELECT p.ClientIP, p.users, p.total_hits, info.label
			FROM p
			JOIN info ON p.ClientIP = info.ClientIP
			ORDER BY p.total_hits DESC, p.ClientIP ASC
		`, tbl)
	}

	sqlText := q010("hits")
	// Verify unstreamed execution fails under tight 1 MiB budget.
	refTbl, err := runWithoutHook(t, mgr, sqlText, largeMem)
	if err != nil {
		t.Fatalf("q010 reference failed: %v", err)
	}
	if _, err := runWithoutHook(t, mgr, sqlText, tightMem); !errors.Is(err, query.ErrMemoryLimitExceeded) {
		// Note: runWithoutHook still runs the WITH loop; prove tightMem is tight enough
		// by verifying direct materialization of m alone exceeds tightMem.
		mOnly := `SELECT ClientIP, UserID, COUNT(*) AS hits FROM hits GROUP BY ClientIP, UserID`
		if _, mErr := runWithoutHook(t, mgr, mOnly, tightMem); !errors.Is(mErr, query.ErrMemoryLimitExceeded) {
			t.Fatalf("expected m materialization under 1 MiB to exceed memory limit, got %v (q010 err=%v)", mErr, err)
		}
	}

	beforePair := streamCTEPairHits.Load()
	got := cb1b4QueryRows(t, tightDB, sqlText)
	if streamCTEPairHits.Load() <= beforePair {
		t.Fatalf("expected streamCTEPairHits to increment for q010")
	}
	assertSQLRowsEqual(t, "q010_cte_pair_streaming", got, memTableToAnyRows(refTbl))

	// Empty table parity.
	emptySQL := q010("hits_empty")
	refEmpty, err := runWithoutHook(t, mgr, emptySQL, largeMem)
	if err != nil {
		t.Fatalf("q010 empty reference failed: %v", err)
	}
	gotEmpty := cb1b4QueryRows(t, tightDB, emptySQL)
	assertSQLRowsEqual(t, "q010_empty", gotEmpty, memTableToAnyRows(refEmpty))

	// Exact-case guard: "M" must NOT bind to lowercase `m`.
	cb1b4ExecMust(t, db, `CREATE TABLE m (ClientIP INT NOT NULL, hits INT NOT NULL) ENGINE = column`)
	cb1b4ExecMust(t, db, `INSERT INTO m VALUES (1, 777), (2, 888)`)
	caseSQL := `
		WITH "M" AS (
			SELECT ClientIP, UserID, COUNT(*) AS hits
			FROM hits
			GROUP BY ClientIP, UserID
		),
		p AS (
			SELECT ClientIP, SUM(hits) AS total_hits
			FROM m
			GROUP BY ClientIP
		)
		SELECT p.ClientIP, p.total_hits FROM p ORDER BY p.ClientIP
	`
	refCase, err := runWithoutHook(t, mgr, caseSQL, largeMem)
	if err != nil {
		t.Fatalf("q010 exact-case ref failed: %v", err)
	}
	beforePair = streamCTEPairHits.Load()
	gotCase := cb1b4QueryRows(t, db, caseSQL)
	if streamCTEPairHits.Load() != beforePair {
		t.Fatalf("expected exact-case M vs m NOT to trigger CTE-pair streaming")
	}
	assertSQLRowsEqual(t, "q010_exact_case_M_vs_m", gotCase, memTableToAnyRows(refCase))

	// Multi-consumer CTE m (referenced twice) must NOT trigger CTE-pair streaming.
	multiRefSQL := `
		WITH m AS (
			SELECT ClientIP, UserID, COUNT(*) AS hits
			FROM hits
			GROUP BY ClientIP, UserID
		),
		p AS (
			SELECT ClientIP, SUM(hits) AS total_hits
			FROM m
			GROUP BY ClientIP
		)
		SELECT p.ClientIP, p.total_hits, (SELECT COUNT(*) FROM m) AS m_cnt
		FROM p
		ORDER BY p.ClientIP
		LIMIT 5
	`
	beforePair = streamCTEPairHits.Load()
	gotMulti := cb1b4QueryRows(t, db, multiRefSQL)
	if streamCTEPairHits.Load() != beforePair {
		t.Fatalf("expected multi-consumer CTE m NOT to trigger CTE-pair streaming")
	}
	refMulti, err := runWithoutHook(t, mgr, multiRefSQL, largeMem)
	if err != nil {
		t.Fatalf("q010 multi-ref ref failed: %v", err)
	}
	assertSQLRowsEqual(t, "q010_multi_ref", gotMulti, memTableToAnyRows(refMulti))

	// Shadowing guard (PRRT_kwDOWSOVKs7LRQWI): later sibling CTE named `hits`
	// must NOT shadow deferred predecessor CTE `m`'s definition-time binding.
	shadowSQL := `
		WITH m AS (
			SELECT ClientIP, COUNT(*) AS cnt
			FROM hits
			GROUP BY ClientIP
		),
		hits AS (
			SELECT 999999 AS ClientIP WHERE 1 = 0
		),
		p AS (
			SELECT ClientIP, SUM(cnt) AS total_cnt
			FROM m
			GROUP BY ClientIP
		)
		SELECT ClientIP, total_cnt FROM p ORDER BY ClientIP
	`
	refShadow := cb1b4QueryRows(t, db, `SELECT ClientIP, COUNT(*) AS total_cnt FROM hits GROUP BY ClientIP ORDER BY ClientIP`)
	beforePair = streamCTEPairHits.Load()
	gotShadow := cb1b4QueryRows(t, db, shadowSQL)
	if streamCTEPairHits.Load() != beforePair {
		t.Fatalf("expected shadowed base-table CTE NOT to defer/stream")
	}
	assertSQLRowsEqual(t, "q010_later_cte_shadow_guard", gotShadow, refShadow)

	// Consumer CTE LIMIT 0 (PRRT_kwDOWSOVKs7LRQWU): must short-circuit cleanly
	// without scanning deferred predecessor m.
	limitZeroConsumerSQL := `
		WITH m AS (
			SELECT ClientIP, UserID, COUNT(*) AS hits
			FROM hits
			GROUP BY ClientIP, UserID
		),
		p AS (
			SELECT ClientIP, SUM(hits) AS total_hits
			FROM m
			GROUP BY ClientIP
			LIMIT 0
		)
		SELECT ClientIP, total_hits FROM p
	`
	beforePair = streamCTEPairHits.Load()
	gotLimitZero := cb1b4QueryRows(t, db, limitZeroConsumerSQL)
	if streamCTEPairHits.Load() != beforePair {
		t.Fatalf("expected LIMIT 0 consumer CTE NOT to trigger streaming execution")
	}
	if len(gotLimitZero) != 0 {
		t.Fatalf("expected 0 rows for LIMIT 0 consumer CTE, got %v", gotLimitZero)
	}

	// Consumer CTE negative LIMIT/OFFSET must fail with ErrSyntax.
	for _, badSQL := range []string{
		`WITH m AS (SELECT ClientIP, COUNT(*) AS hits FROM hits GROUP BY ClientIP),
		      p AS (SELECT ClientIP, SUM(hits) AS s FROM m GROUP BY ClientIP LIMIT -1)
		 SELECT * FROM p`,
		`WITH m AS (SELECT ClientIP, COUNT(*) AS hits FROM hits GROUP BY ClientIP),
		      p AS (SELECT ClientIP, SUM(hits) AS s FROM m GROUP BY ClientIP OFFSET -1)
		 SELECT * FROM p`,
	} {
		rows, err := db.Query(badSQL)
		if err == nil {
			rows.Close()
		}
		if !errors.Is(err, ErrSyntax) {
			t.Fatalf("expected ErrSyntax for %q, got %v", badSQL, err)
		}
	}
}

func TestQ039_MultiHopDerivedTableChain(t *testing.T) {
	// 18,000 rows with 18,000 distinct (CounterID, UserID) pairs exceeds 2 MiB
	// when materializing uv; multi-hop derived table chain streams uv -> c -> outer.
	mgr, _, cleanup := setupStreamOuterHitsDB(t, 18000)
	defer cleanup()
	defer assertNoLeakedCB1B8SpillDirs(t)

	const tightMem = int64(2 << 20)
	const spillMem = int64(128 << 10)
	const largeMem = int64(64 << 20)
	tightDB := OpenDB(mgr, WithMaxMemoryBytes(tightMem))
	defer tightDB.Close()
	spillDB := OpenDB(mgr, WithMaxMemoryBytes(spillMem))
	defer spillDB.Close()

	q039Derived := func(tbl string) string {
		return fmt.Sprintf(`
			SELECT CASE
				WHEN users <= 5 THEN 1
				WHEN users <= 12 THEN 2
				ELSE 3
			END AS depth_class,
			COUNT(*) AS sites,
			SUM(total_views) AS all_views
			FROM (
				SELECT CounterID, COUNT(*) AS users, SUM(views) AS total_views
				FROM (
					SELECT CounterID, UserID, COUNT(*) AS views
					FROM %s
					GROUP BY CounterID, UserID
				) uv
				GROUP BY CounterID
				HAVING COUNT(*) >= 1
			) c
			GROUP BY depth_class
			ORDER BY depth_class
		`, tbl)
	}

	sqlText := q039Derived("hits")
	if _, err := runWithoutHook(t, mgr, sqlText, tightMem); !errors.Is(err, query.ErrMemoryLimitExceeded) {
		t.Fatalf("expected unstreamed derived q039 under 2 MiB to fail with ErrMemoryLimitExceeded, got %v", err)
	}
	refTbl, err := runWithoutHook(t, mgr, sqlText, largeMem)
	if err != nil {
		t.Fatalf("derived q039 reference failed: %v", err)
	}

	beforeHits := streamOuterGroupByHits.Load()
	got := cb1b4QueryRows(t, tightDB, sqlText)
	if streamOuterGroupByHits.Load() <= beforeHits {
		t.Fatalf("expected streamOuterGroupByHits to increment for derived q039")
	}
	assertSQLRowsEqual(t, "q039_derived_2hop", got, memTableToAnyRows(refTbl))

	// Tight 128 KiB budget forces Stage 2 queryspill.Store spillover.
	beforeSpills := streamOuterStage2SpillEvents.Load()
	beforeChunks := streamOuterStage2SpillChunks.Load()
	gotSpill := cb1b4QueryRows(t, spillDB, sqlText)
	if streamOuterStage2SpillEvents.Load() <= beforeSpills || streamOuterStage2SpillChunks.Load() <= beforeChunks {
		t.Fatalf("expected Stage 2 queryspill spillover on derived q039: events=%d chunks=%d",
			streamOuterStage2SpillEvents.Load()-beforeSpills,
			streamOuterStage2SpillChunks.Load()-beforeChunks)
	}
	assertSQLRowsEqual(t, "q039_derived_2hop_spilled", gotSpill, memTableToAnyRows(refTbl))

	// 3-hop chain with projection derived table between c and outer: uv -> c -> d -> outer.
	q039Proj := fmt.Sprintf(`
		SELECT depth_class, COUNT(*) AS sites, SUM(total_views) AS all_views
		FROM (
			SELECT CASE WHEN users <= 5 THEN 1 WHEN users <= 12 THEN 2 ELSE 3 END AS depth_class,
			       total_views
			FROM (
				SELECT CounterID, COUNT(*) AS users, SUM(views) AS total_views
				FROM (
					SELECT CounterID, UserID, COUNT(*) AS views
					FROM hits
					GROUP BY CounterID, UserID
				) uv
				GROUP BY CounterID
			) c
		) d
		GROUP BY depth_class
		ORDER BY depth_class
	`)
	beforeHits = streamOuterGroupByHits.Load()
	gotProj := cb1b4QueryRows(t, tightDB, q039Proj)
	if streamOuterGroupByHits.Load() <= beforeHits {
		t.Fatalf("expected streamOuterGroupByHits to increment for 3-hop derived uv->c->d->outer")
	}
	assertSQLRowsEqual(t, "q039_derived_3hop_proj", gotProj, memTableToAnyRows(refTbl))

	// Empty table parity.
	emptySQL := q039Derived("hits_empty")
	refEmpty, err := runWithoutHook(t, mgr, emptySQL, largeMem)
	if err != nil {
		t.Fatalf("derived q039 empty reference failed: %v", err)
	}
	gotEmpty := cb1b4QueryRows(t, tightDB, emptySQL)
	assertSQLRowsEqual(t, "q039_derived_empty", gotEmpty, memTableToAnyRows(refEmpty))

	// Inner derived table with column aliases must decline streaming cleanly.
	aliasDerivedSQL := `
		SELECT depth_class, COUNT(*) AS sites
		FROM (
			SELECT CASE WHEN users <= 5 THEN 1 ELSE 2 END AS depth_class, users
			FROM (
				SELECT cid, COUNT(*) AS users
				FROM (
					SELECT CounterID, UserID, COUNT(*) AS views
					FROM hits
					GROUP BY CounterID, UserID
				) AS uv(cid, uid, views)
				GROUP BY cid
			) c
		) d
		GROUP BY depth_class
		ORDER BY depth_class
	`
	sel := parseSelectStmtForTest(t, mgr, aliasDerivedSQL)
	opts := query.QueryOptions{MaxMemoryBytes: largeMem, NullSemantics: query.NullSemanticsSQL}
	ec := &extendedExecCtx{
		ctx:    context.Background(),
		mgr:    mgr,
		opts:   opts,
		budget: newMemBudget(opts),
		ctes:   make(map[string]*memTable),
	}
	if _, handled, err := tryEvalStreamingOuterGroupBy(ec, sel, nil, false, nil); err != nil || handled {
		t.Fatalf("nested derived table with ColumnAliases should decline: handled=%v err=%v", handled, err)
	}
}

func TestCB1B12_Q015_WrappedSetOpUnwrap(t *testing.T) {
	mgr, _, cleanup := setupStreamOuterHitsDB(t, 6000)
	defer cleanup()
	defer assertNoLeakedCB1B8SpillDirs(t)

	const tightMem = int64(512 << 10)
	const largeMem = int64(64 << 20)
	tightDB := OpenDB(mgr, WithMaxMemoryBytes(tightMem))
	defer tightDB.Close()

	// Exact q015 shape: wrapped FROM (branch1 UNION ALL branch2) t ORDER BY bucket_id
	q015Wrapped := `
		WITH per_user AS (
			SELECT UserID, COUNT(*) AS views, COUNT(DISTINCT ClientIP) AS ips
			FROM hits
			GROUP BY UserID
		),
		buckets AS (
			SELECT CASE WHEN views <= 2 THEN 1 WHEN views <= 5 THEN 2 ELSE 3 END AS bucket_id, ips
			FROM per_user
		)
		SELECT t.bucket_id AS bucket_id, t.users, t.max_ips
		FROM (
			SELECT bucket_id, COUNT(*) AS users, MAX(ips) AS max_ips
			FROM buckets
			GROUP BY bucket_id
			UNION ALL
			SELECT 99 AS bucket_id, COUNT(*) AS users, MAX(ips) AS max_ips
			FROM buckets
		) t
		ORDER BY t.bucket_id ASC
	`
	refTbl, err := runWithoutHook(t, mgr, q015Wrapped, largeMem)
	if err != nil {
		t.Fatalf("q015 wrapped reference failed: %v", err)
	}
	beforeHits := streamOuterGroupByHits.Load()
	got := cb1b4QueryRows(t, tightDB, q015Wrapped)
	if streamOuterGroupByHits.Load() <= beforeHits {
		t.Fatalf("expected streamOuterGroupByHits to increment for wrapped q015 UNION ALL")
	}
	assertSQLRowsEqual(t, "q015_wrapped_setop_unwrap", got, memTableToAnyRows(refTbl))

	// Negative: inner setOp with LIMIT must NOT unwrap past outer ORDER BY.
	qInnerLimit := `
		WITH per_user AS (
			SELECT UserID, COUNT(*) AS views, COUNT(DISTINCT ClientIP) AS ips
			FROM hits
			GROUP BY UserID
		),
		buckets AS (
			SELECT CASE WHEN views <= 2 THEN 1 ELSE 2 END AS bucket_id, ips
			FROM per_user
		)
		SELECT bucket_id, users
		FROM (
			SELECT bucket_id, COUNT(*) AS users FROM buckets GROUP BY bucket_id
			UNION ALL
			SELECT 99 AS bucket_id, COUNT(*) AS users FROM buckets
			LIMIT 1
		) t
		ORDER BY bucket_id ASC
	`
	refLim, err := runWithoutHook(t, mgr, qInnerLimit, largeMem)
	if err != nil {
		t.Fatalf("inner limit ref failed: %v", err)
	}
	beforeHits = streamOuterGroupByHits.Load()
	largeDB := OpenDB(mgr, WithMaxMemoryBytes(largeMem))
	defer largeDB.Close()
	gotLim := cb1b4QueryRows(t, largeDB, qInnerLimit)
	if streamOuterGroupByHits.Load() != beforeHits {
		t.Fatalf("expected wrapped setOp with inner LIMIT to decline unwrap")
	}
	assertSQLRowsEqual(t, "q015_wrapped_inner_limit_decline", gotLim, memTableToAnyRows(refLim))

	// Regression (Codex PRRT_kwDOWSOVKs7LSldm + treedb-autoreview HIGH):
	// unaliased qualified column b.bucket_id in branch 1 normalizes to bucket_id
	// so outer t.bucket_id and set-level ORDER BY bucket_id both resolve cleanly.
	qQualUnion := `
		WITH per_user AS (
			SELECT UserID, COUNT(*) AS views, COUNT(DISTINCT ClientIP) AS ips
			FROM hits
			GROUP BY UserID
		),
		buckets AS (
			SELECT CASE WHEN views <= 2 THEN 1 ELSE 2 END AS bucket_id, ips
			FROM per_user
		)
		SELECT t.bucket_id, t.users
		FROM (
			SELECT b.bucket_id, COUNT(*) AS users FROM buckets b GROUP BY b.bucket_id
			UNION ALL
			SELECT 99 AS bucket_id, COUNT(*) AS users FROM buckets
		) t
		ORDER BY t.bucket_id ASC
	`
	refQual, err := runWithoutHook(t, mgr, qQualUnion, largeMem)
	if err != nil {
		t.Fatalf("q015 qualified union ref failed: %v", err)
	}
	beforeHits = streamOuterGroupByHits.Load()
	gotQual := cb1b4QueryRows(t, tightDB, qQualUnion)
	if streamOuterGroupByHits.Load() <= beforeHits {
		t.Fatalf("expected streamOuterGroupByHits to increment for qualified branch-1 UNION ALL")
	}
	assertSQLRowsEqual(t, "q015_wrapped_qualified_union_norm", gotQual, memTableToAnyRows(refQual))
}

func TestCB1B12_Q010_TerminalBranchSpill(t *testing.T) {
	mgr, db, cleanup := cb1b4OpenTestDB(t)
	defer cleanup()
	defer assertNoLeakedCB1B8SpillDirs(t)

	cb1b4ExecMust(t, db, `CREATE TABLE q10_hits (ClientIP INT NOT NULL, UserID INT NOT NULL) ENGINE = column`)
	cb1b4ExecMust(t, db, `CREATE TABLE q10_info (ClientIP INT NOT NULL, label TEXT NOT NULL) ENGINE = column`)

	// 7,000 distinct ClientIPs in terminal branch `p` under 512 KiB budget
	// (256 KiB termBudget) forces typed int64 queryspill.Store spillover + Top-K.
	var vals []string
	for ip := 1; ip <= 7000; ip++ {
		vals = append(vals, fmt.Sprintf("(%d, %d)", ip, ip*10))
		if ip%2000 == 0 {
			vals = append(vals, fmt.Sprintf("(%d, %d)", ip, ip*10+1))
		}
	}
	for i := 0; i < len(vals); i += 500 {
		end := i + 500
		if end > len(vals) {
			end = len(vals)
		}
		cb1b4ExecMust(t, db, `INSERT INTO q10_hits VALUES `+strings.Join(vals[i:end], ", "))
	}
	cb1b4ExecMust(t, db, `INSERT INTO q10_info VALUES (2000, 'top1'), (4000, 'top2'), (6000, 'top3'), (1, 'one'), (2, 'two'), (3, 'three'), (4, 'four'), (5, 'five'), (6, 'six'), (7, 'seven')`)

	const tightMem = int64(512 << 10)
	const largeMem = int64(64 << 20)
	tightDB := OpenDB(mgr, WithMaxMemoryBytes(tightMem))
	defer tightDB.Close()

	sqlText := `
		WITH m AS (
			SELECT ClientIP, UserID, COUNT(*) AS hits
			FROM q10_hits
			GROUP BY ClientIP, UserID
		),
		p AS (
			SELECT ClientIP, COUNT(*) AS users, SUM(hits) AS total_hits
			FROM m
			GROUP BY ClientIP
			ORDER BY total_hits DESC, ClientIP ASC
			LIMIT 10
		),
		info AS (
			SELECT ClientIP, label FROM q10_info
		)
		SELECT p.ClientIP, p.users, p.total_hits, info.label
		FROM p
		JOIN info ON p.ClientIP = info.ClientIP
		ORDER BY p.total_hits DESC, p.ClientIP ASC
	`
	refTbl, err := runWithoutHook(t, mgr, sqlText, largeMem)
	if err != nil {
		t.Fatalf("q010 terminal spill reference failed: %v", err)
	}
	beforePair := streamCTEPairHits.Load()
	beforeSpills := streamOuterStage2SpillEvents.Load()
	beforeTyped := streamOuterTypedInt64Hits.Load()
	got := cb1b4QueryRows(t, tightDB, sqlText)
	if streamCTEPairHits.Load() <= beforePair {
		t.Fatalf("expected streamCTEPairHits to increment for q010 terminal spill")
	}
	if streamOuterTypedInt64Hits.Load() <= beforeTyped {
		t.Fatalf("expected end-to-end q010 to activate typed int64 fast path (INT64 planner metadata)")
	}
	if streamOuterStage2SpillEvents.Load() <= beforeSpills {
		t.Fatalf("expected terminal-branch queryspill.Store spillover for q010 under 256 KiB")
	}
	assertSQLRowsEqual(t, "q010_terminal_branch_spill", got, memTableToAnyRows(refTbl))

	// Regression (treedb-autoreview HIGH PRRT_kwDOWSOVKs7LSnAH): non-sort projection
	// that errors only on a group excluded by LIMIT must NOT fail terminal Top-K.
	qFallible := `
		WITH m AS (
			SELECT ClientIP, UserID, COUNT(*) AS hits
			FROM q10_hits
			GROUP BY ClientIP, UserID
		),
		p AS (
			SELECT ClientIP, COUNT(*) AS users, SUM(hits) AS total_hits,
			       mod(1, CASE WHEN ClientIP = 4499 THEN 0 ELSE 1 END) AS safe_flag
			FROM m
			GROUP BY ClientIP
			ORDER BY total_hits DESC, ClientIP ASC
			LIMIT 10
		)
		SELECT ClientIP, users, total_hits, safe_flag
		FROM p
		ORDER BY total_hits DESC, ClientIP ASC
	`
	refFall, err := runWithoutHook(t, mgr, qFallible, largeMem)
	if err != nil {
		t.Fatalf("q010 fallible excluded-row ref failed: %v", err)
	}
	gotFall := cb1b4QueryRows(t, tightDB, qFallible)
	assertSQLRowsEqual(t, "q010_terminal_deferred_nonsort_proj", gotFall, memTableToAnyRows(refFall))
}

func TestCB1B12_GroupRowSink_AllocTrim(t *testing.T) {
	src := newMemTable([]string{"a", "b"})
	ps := []streamProjStage{{
		items: []SelectItem{
			{Expr: &IdentExpr{Parts: []string{"a"}}, Alias: "a"},
			{Expr: &IdentExpr{Parts: []string{"b"}}, Alias: "b"},
		},
	}}
	compiled, _, ok := compileStreamProjStages(ps, src, nil)
	if !ok || len(compiled) != 1 {
		t.Fatalf("compileStreamProjStages failed")
	}
	stage := &compiled[0]
	row := []query.Value{query.Int64Value(42), query.Int64Value(99)}
	dst := make([]query.Value, 2)
	want, keepW, err := stage.eval(row)
	if err != nil || !keepW {
		t.Fatalf("eval failed: keep=%v err=%v", keepW, err)
	}
	allocs := testing.AllocsPerRun(1000, func() {
		keep, err := stage.evalInto(dst, row)
		if err != nil || !keep {
			t.Fatalf("evalInto failed: keep=%v err=%v", keep, err)
		}
	})
	if allocs != 0 {
		t.Fatalf("expected 0 allocs/run for compiledStreamProjStage.evalInto, got %v", allocs)
	}
	if !valueTuplesEqual(dst, want) {
		t.Fatalf("evalInto mismatch: got %v, want %v", dst, want)
	}
}

func TestCB1B15_AdaptiveSpillChunkCap(t *testing.T) {
	if got := computeStreamOuterSpillChunkCap(256<<10, 8); got != 4<<10 {
		t.Fatalf("tiny budget chunkCap: got %d, want %d", got, 4<<10)
	}
	if got := computeStreamOuterSpillChunkCap(16<<20, 16); got != 64<<10 {
		t.Fatalf("medium budget chunkCap: got %d, want %d", got, 64<<10)
	}
	if got := computeStreamOuterSpillChunkCap(64<<20, 16); got != 256<<10 {
		t.Fatalf("production budget chunkCap: got %d, want %d", got, 256<<10)
	}
	if got := computeStreamOuterSpillChunkCap(512<<20, 16); got != 256<<10 {
		t.Fatalf("large budget chunkCap: got %d, want %d", got, 256<<10)
	}
	if got := computeStreamOuterSpillChunkCap(16<<10, 16); got != 256 {
		t.Fatalf("clamped tiny budget chunkCap: got %d, want 256", got)
	}
}

func TestCB1B15_TypedInt64Stage2_ParitySpillAndFallback(t *testing.T) {
	defer assertNoLeakedCB1B8SpillDirs(t)

	// Build a single-int64-key spec with COUNT(*), SUM, AVG, MIN, MAX.
	src := newMemTable([]string{"ClientIP", "hits"})
	src.scalarTypes = []string{"INT", "BIGINT"}
	stmt := &SelectStmt{
		From:    TableRef{Name: "m"},
		GroupBy: []Expr{&IdentExpr{Parts: []string{"ClientIP"}}},
		Select: []SelectItem{
			{Expr: &IdentExpr{Parts: []string{"ClientIP"}}, Alias: "ClientIP"},
			{Expr: &FuncExpr{Name: "COUNT", Star: true}, Alias: "cnt"},
			{Expr: &FuncExpr{Name: "SUM", Args: []Expr{&IdentExpr{Parts: []string{"hits"}}}}, Alias: "sum_h"},
			{Expr: &FuncExpr{Name: "AVG", Args: []Expr{&IdentExpr{Parts: []string{"hits"}}}}, Alias: "avg_h"},
			{Expr: &FuncExpr{Name: "MIN", Args: []Expr{&IdentExpr{Parts: []string{"hits"}}}}, Alias: "min_h"},
			{Expr: &FuncExpr{Name: "MAX", Args: []Expr{&IdentExpr{Parts: []string{"hits"}}}}, Alias: "max_h"},
		},
	}
	spec, ok := compileStreamGroupStage(&streamGroupStageSpec{stmt: stmt}, src, nil)
	if !ok {
		t.Fatal("compileStreamGroupStage failed")
	}

	collect := func(budget int64, typed bool, rows [][]query.Value) map[int64][]query.Value {
		t.Helper()
		out := make(map[int64][]query.Value)
		agg, ok := newStreamStage2Aggregator(context.Background(), spec, nil, budget, nil, func(r []query.Value) error {
			cp := make([]query.Value, len(r))
			copy(cp, r)
			key := cp[0].I64
			if cp[0].Kind != query.KindInt64 {
				key = -999999999 // sentinel for NULL key
			}
			out[key] = cp
			return nil
		})
		if !ok {
			t.Fatal("newStreamStage2Aggregator failed")
		}
		defer agg.close()
		if !typed {
			agg.typedActive = false
			agg.typedIdx = nil
		}
		for _, r := range rows {
			if err := agg.add(r); err != nil {
				t.Fatalf("agg.add failed: %v", err)
			}
		}
		if err := agg.finish(); err != nil {
			t.Fatalf("agg.finish failed: %v", err)
		}
		return out
	}

	// 1. Spilled parity across 3,000 keys (forces tag=2/3 compact binary spill + replay) under 32 KiB.
	var rows [][]query.Value
	for i := 0; i < 6000; i++ {
		k := int64(i % 3000)
		h := int64((i%17 + 1) * (i%3 + 1))
		if i%97 == 0 {
			rows = append(rows, []query.Value{query.Int64Value(k), query.NullValue()})
		} else {
			rows = append(rows, []query.Value{query.Int64Value(k), query.Int64Value(h)})
		}
	}
	beforeTyped := streamOuterTypedInt64Hits.Load()
	beforeSpills := streamOuterStage2SpillEvents.Load()
	want := collect(64<<20, false, rows)
	gotSpill := collect(32<<10, true, rows)
	if streamOuterTypedInt64Hits.Load() <= beforeTyped {
		t.Fatal("expected streamOuterTypedInt64Hits to increment")
	}
	if streamOuterStage2SpillEvents.Load() <= beforeSpills {
		t.Fatal("expected typed spill event under 32 KiB")
	}
	if len(gotSpill) != len(want) {
		t.Fatalf("group count mismatch: got %d, want %d", len(gotSpill), len(want))
	}
	for k, w := range want {
		g, ok := gotSpill[k]
		if !ok || !valueTuplesEqual(g, w) {
			t.Fatalf("key %d mismatch: got %v, want %v", k, g, w)
		}
	}

	// 2. Dynamic fallback parity: NULL key + int64 SUM overflow (MaxInt64 + 10).
	edgeRows := [][]query.Value{
		{query.Int64Value(1), query.Int64Value(math.MaxInt64 - 5)},
		{query.Int64Value(1), query.Int64Value(10)},
		{query.NullValue(), query.Int64Value(7)},
		{query.NullValue(), query.Int64Value(3)},
		{query.Int64Value(2), query.Int64Value(-5)},
		{query.Int64Value(2), query.Int64Value(12)},
	}
	wantEdge := collect(64<<20, false, edgeRows)
	gotEdgeInMem := collect(64<<20, true, edgeRows)
	for k, w := range wantEdge {
		if g, ok := gotEdgeInMem[k]; !ok || !valueTuplesEqual(g, w) {
			t.Fatalf("edge in-mem key %d mismatch: got %v, want %v", k, g, w)
		}
	}

	// 3. Parallel typed partition replay parity under 8 MiB budget.
	agg, ok := newStreamStage2Aggregator(context.Background(), spec, nil, 8<<20, nil, func([]query.Value) error { return nil })
	if !ok {
		t.Fatal("newStreamStage2Aggregator failed")
	}
	defer agg.close()
	if agg.chunkCap != 64<<10 {
		t.Fatalf("expected 64 KiB chunkCap at 8 MiB, got %d", agg.chunkCap)
	}
	parOut := make(map[int64][]query.Value)
	agg.emit = func(r []query.Value) error {
		cp := make([]query.Value, len(r))
		copy(cp, r)
		parOut[cp[0].I64] = cp
		return nil
	}
	if err := agg.spillToDiskLocked(); err != nil {
		t.Fatalf("spillToDiskLocked failed: %v", err)
	}
	for _, r := range rows {
		if err := agg.add(r); err != nil {
			t.Fatalf("parallel agg.add failed: %v", err)
		}
	}
	if err := agg.finish(); err != nil {
		t.Fatalf("parallel agg.finish failed: %v", err)
	}
	if len(parOut) != len(want) {
		t.Fatalf("parallel group count mismatch: got %d, want %d", len(parOut), len(want))
	}
	for k, w := range want {
		if g, ok := parOut[k]; !ok || !valueTuplesEqual(g, w) {
			t.Fatalf("parallel key %d mismatch: got %v, want %v", k, g, w)
		}
	}

	// 4. Regression (Codex P1 PRRT_kwDOWSOVKs7LTN3n): equivalent numeric keys
	//    Int64Value(1), Float64Value(1), Uint64Value(1) must route to the same
	//    spill partition after spill and merge into a single group.
	numAgg, ok := newStreamStage2Aggregator(context.Background(), spec, nil, 64<<10, nil, nil)
	if !ok {
		t.Fatal("newStreamStage2Aggregator failed")
	}
	defer numAgg.close()
	numOut := make(map[int64][]query.Value)
	numAgg.emit = func(r []query.Value) error {
		cp := make([]query.Value, len(r))
		copy(cp, r)
		numOut[cp[0].I64] = cp
		return nil
	}
	if err := numAgg.spillToDiskLocked(); err != nil {
		t.Fatalf("numAgg spillToDiskLocked failed: %v", err)
	}
	for _, r := range [][]query.Value{
		{query.Int64Value(1), query.Int64Value(10)},
		{query.Float64Value(1.0), query.Int64Value(20)},
		{query.Uint64Value(1), query.Int64Value(30)},
		{query.DateTimeValue(1), query.Int64Value(40)},
	} {
		if err := numAgg.add(r); err != nil {
			t.Fatalf("numAgg.add failed: %v", err)
		}
	}
	if err := numAgg.finish(); err != nil {
		t.Fatalf("numAgg.finish failed: %v", err)
	}
	if len(numOut) != 1 || numOut[1][1].I64 != 4 || numOut[1][2].I64 != 100 {
		t.Fatalf("equivalent numeric/datetime key merge failed: got %v (want 1 group with cnt=4 sum=100)", numOut)
	}

	// 5. Regression (treedb-autoreview PRRT_kwDOWSOVKs7LTP6X): planner emits INT64
	//    for BIGINT columns via sqlTypeToMemScalarString; verify isInt64ScalarTypeName
	//    accepts it AND end-to-end q010 activates streamOuterTypedInt64Hits.
	if !isInt64ScalarTypeName("INT64") || !isInt64ScalarTypeName("INT32") || !isInt64ScalarTypeName("INT16") {
		t.Fatal("expected isInt64ScalarTypeName to accept planner-emitted INT64/INT32/INT16")
	}

	// 6. Regression (treedb-autoreview PRRT_kwDOWSOVKs7LTP6d): MicroTimestampValue tags
	//    must route through the lossless generic path (both key and MIN/MAX args).
	microAgg, ok := newStreamStage2Aggregator(context.Background(), spec, nil, 64<<20, nil, nil)
	if !ok {
		t.Fatal("newStreamStage2Aggregator failed")
	}
	defer microAgg.close()
	var microGot []query.Value
	microAgg.emit = func(r []query.Value) error {
		microGot = append([]query.Value(nil), r...)
		return nil
	}
	tsVal := query.MicroTimestampValue(1700000000123456)
	if err := microAgg.add([]query.Value{tsVal, tsVal}); err != nil {
		t.Fatalf("microAgg.add failed: %v", err)
	}
	if err := microAgg.finish(); err != nil {
		t.Fatalf("microAgg.finish failed: %v", err)
	}
	if len(microGot) == 0 || !microGot[0].IsMicroTimestamp() || !microGot[4].IsMicroTimestamp() {
		t.Fatalf("MicroTimestampValue tag lost in typed fast path: got %+v", microGot)
	}
}

func BenchmarkCB1B15_TypedInt64VsGeneric_200K(b *testing.B) {
	src := newMemTable([]string{"ClientIP", "hits"})
	src.scalarTypes = []string{"INT", "BIGINT"}
	stmt := &SelectStmt{
		From:    TableRef{Name: "m"},
		GroupBy: []Expr{&IdentExpr{Parts: []string{"ClientIP"}}},
		Select: []SelectItem{
			{Expr: &IdentExpr{Parts: []string{"ClientIP"}}, Alias: "ClientIP"},
			{Expr: &FuncExpr{Name: "COUNT", Star: true}, Alias: "users"},
			{Expr: &FuncExpr{Name: "SUM", Args: []Expr{&IdentExpr{Parts: []string{"hits"}}}}, Alias: "total_hits"},
		},
	}
	spec, ok := compileStreamGroupStage(&streamGroupStageSpec{stmt: stmt}, src, nil)
	if !ok {
		b.Fatal("compileStreamGroupStage failed")
	}
	rows := make([][]query.Value, 200000)
	for i := range rows {
		rows[i] = []query.Value{query.Int64Value(int64(i % 20000)), query.Int64Value(int64(i%10 + 1))}
	}
	for _, tc := range []struct {
		name  string
		typed bool
	}{
		{"generic", false},
		{"typed_int64", true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for it := 0; it < b.N; it++ {
				agg, ok := newStreamStage2Aggregator(context.Background(), spec, nil, 64<<20, nil, func([]query.Value) error { return nil })
				if !ok {
					b.Fatal("newStreamStage2Aggregator failed")
				}
				if !tc.typed {
					agg.typedActive = false
					agg.typedIdx = nil
				}
				for _, r := range rows {
					if err := agg.add(r); err != nil {
						b.Fatal(err)
					}
				}
				if err := agg.finish(); err != nil {
					b.Fatal(err)
				}
				agg.close()
			}
		})
	}
}
