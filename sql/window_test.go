package sql

import (
	"fmt"
	"strings"
	"testing"

	"treedb.dev/query"
)

func TestQ011_UnpartitionedRunningSumWindowSpill(t *testing.T) {
	mgr, db, cleanup := cb1b4OpenTestDB(t)
	defer cleanup()
	defer assertNoLeakedCB1B8SpillDirs(t)

	cb1b4ExecMust(t, db, `CREATE TABLE hits (
		CounterID INT NOT NULL,
		URL TEXT NOT NULL
	) ENGINE = column`)
	cb1b4ExecMust(t, db, `CREATE TABLE hits_empty (
		CounterID INT NOT NULL,
		URL TEXT NOT NULL
	) ENGINE = column`)

	// Insert ~6,000 distinct URLs with varying counts across multiple CounterIDs
	// so `pages` exceeds a tight 256 KiB budget and forces multi-run sorted spill
	// and multi-pass k-way merge via internal/queryspill.Store.
	col, err := mgr.OpenCollection("hits")
	if err != nil {
		t.Fatalf("open hits: %v", err)
	}
	const totalRows = 9000
	const batchSize = 1000
	for base := 0; base < totalRows; base += batchSize {
		end := min(base+batchSize, totalRows)
		ids := make([][]byte, 0, end-base)
		docs := make([][]byte, 0, end-base)
		for i := base; i < end; i++ {
			counterID := i % 80
			// Skewed URL popularity + long enough URL strings so runs spill quickly.
			urlIdx := i % 6000
			if i%5 == 0 {
				urlIdx = i % 100
			}
			url := fmt.Sprintf("https://example.test/section/%02d/page/%05d/path-padding-data", urlIdx%17, urlIdx)
			if i%97 == 0 {
				url = ""
			}
			ids = append(ids, []byte(fmt.Sprintf("h_%07d", i)))
			docs = append(docs, []byte(fmt.Sprintf(`{"CounterID":%d,"URL":%q}`, counterID, url)))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	const tightMem = int64(256 << 10)
	const largeMem = int64(64 << 20)
	tightDB := OpenDB(mgr, WithMaxMemoryBytes(tightMem))
	defer tightDB.Close()
	refDB := OpenDB(mgr, WithMaxMemoryBytes(largeMem))
	defer refDB.Close()

	// Exact q011 shape: c (small top-CounterID CTE) -> pages (GROUP BY URL with
	// WHERE CounterID IN (SELECT CounterID FROM c) AND URL <> '') -> ranked (global
	// running SUM + total SUM) -> outer GROUP BY band.
	q011 := func(tbl string) string {
		return fmt.Sprintf(`
			WITH c AS (
				SELECT CounterID
				FROM %s
				GROUP BY CounterID
				ORDER BY COUNT(*) DESC, CounterID ASC
				LIMIT 40
			),
			pages AS (
				SELECT URL, COUNT(*) AS views
				FROM %s
				WHERE CounterID IN (SELECT CounterID FROM c) AND URL <> ''
				GROUP BY URL
			),
			ranked AS (
				SELECT URL, views,
				       SUM(views) OVER (ORDER BY views DESC, URL ASC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS cum_views,
				       SUM(views) OVER () AS total_views
				FROM pages
			)
			SELECT CASE
				WHEN cum_views * 4 <= total_views THEN 1
				WHEN cum_views * 2 <= total_views THEN 2
				ELSE 3
			END AS band,
			COUNT(*) AS pages,
			SUM(views) AS views
			FROM ranked
			GROUP BY band
			ORDER BY band
		`, tbl, tbl)
	}

	// Independent non-streaming reference (extra reference to `pages` forces
	// classic memTable materialization + evalWindows instead of T4 streaming).
	q011NoStream := `
		WITH c AS (
			SELECT CounterID
			FROM hits
			GROUP BY CounterID
			ORDER BY COUNT(*) DESC, CounterID ASC
			LIMIT 40
		),
		pages AS (
			SELECT URL, COUNT(*) AS views
			FROM hits
			WHERE CounterID IN (SELECT CounterID FROM c) AND URL <> ''
			GROUP BY URL
		),
		ranked AS (
			SELECT URL, views,
			       SUM(views) OVER (ORDER BY views DESC, URL ASC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS cum_views,
			       SUM(views) OVER () AS total_views
			FROM pages
		)
		SELECT CASE
			WHEN cum_views * 4 <= total_views THEN 1
			WHEN cum_views * 2 <= total_views THEN 2
			ELSE 3
		END AS band,
		COUNT(*) AS pages,
		SUM(views) AS views
		FROM ranked
		WHERE (SELECT COUNT(*) FROM pages) >= 0
		GROUP BY band
		ORDER BY band
	`
	beforeRefHits := runningSumWindowHits.Load()
	refRows := cb1b4QueryRows(t, refDB, q011NoStream)
	if runningSumWindowHits.Load() != beforeRefHits {
		t.Fatalf("expected non-streaming reference query to bypass runningSumWindow")
	}
	// Also confirm generous-memory streaming matches classic evalWindows exactly.
	beforeRefStreamHits := runningSumWindowHits.Load()
	streamRefRows := cb1b4QueryRows(t, refDB, q011("hits"))
	t.Logf("refDB stream: hits=%d spills=%d runs=%d",
		runningSumWindowHits.Load()-beforeRefStreamHits,
		runningSumWindowSpillEvents.Load(),
		runningSumWindowSpillRuns.Load())
	if runningSumWindowHits.Load() <= beforeRefStreamHits {
		t.Fatalf("expected refDB q011 to hit runningSumWindow")
	}
	assertSQLRowsEqual(t, "q011_stream_vs_classic", streamRefRows, refRows)

	// Under 256 KiB budget: must stream AND spill multiple sorted runs via queryspill.Store.
	beforeHits := runningSumWindowHits.Load()
	beforeSpills := runningSumWindowSpillEvents.Load()
	beforeRuns := runningSumWindowSpillRuns.Load()

	gotRows := cb1b4QueryRows(t, tightDB, q011("hits"))
	t.Logf("tightDB q011 (256 KiB): hits=%d spills=%d runs=%d",
		runningSumWindowHits.Load()-beforeHits,
		runningSumWindowSpillEvents.Load()-beforeSpills,
		runningSumWindowSpillRuns.Load()-beforeRuns)
	if runningSumWindowHits.Load() <= beforeHits {
		t.Fatalf("expected runningSumWindowHits to increment")
	}
	if runningSumWindowSpillEvents.Load() <= beforeSpills || runningSumWindowSpillRuns.Load()-beforeRuns < 2 {
		t.Fatalf("expected multi-run disk spill via queryspill.Store: events delta=%d runs delta=%d",
			runningSumWindowSpillEvents.Load()-beforeSpills,
			runningSumWindowSpillRuns.Load()-beforeRuns)
	}
	assertSQLRowsEqual(t, "q011_spilled_parity", gotRows, refRows)

	// Empty table parity (0 rows, 0 spill dirs).
	emptySQL := q011("hits_empty")
	gotEmpty := cb1b4QueryRows(t, tightDB, emptySQL)
	if len(gotEmpty) != 0 {
		t.Fatalf("expected 0 rows for empty q011, got %v", gotEmpty)
	}

	// Shape B: pages -> main directly (without intermediate ranked CTE), with LIMIT.
	shapeBSQL := `
		WITH pages AS (
			SELECT URL, COUNT(*) AS views
			FROM hits
			WHERE URL <> ''
			GROUP BY URL
		)
		SELECT URL, views,
		       SUM(views) OVER (ORDER BY views DESC, URL ASC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS cum_views,
		       SUM(views) OVER () AS total_views
		FROM pages
	`
	refShapeB, err := runWithoutHook(t, mgr, shapeBSQL, largeMem)
	if err != nil {
		t.Fatalf("shapeB ref failed: %v", err)
	}
	beforeHits = runningSumWindowHits.Load()
	gotShapeB := cb1b4QueryRows(t, refDB, shapeBSQL)
	if runningSumWindowHits.Load() <= beforeHits {
		t.Fatalf("expected runningSumWindowHits to increment for Shape B")
	}
	assertSQLRowsEqual(t, "q011_shape_b_parity", gotShapeB, memTableToAnyRows(refShapeB))
}

func TestWindowTopKAndSelfCTESeams_UnconsumedFallback(t *testing.T) {
	_, db, cleanup := cb1b4OpenTestDB(t)
	defer cleanup()

	cb1b4ExecMust(t, db, `CREATE TABLE seam_t (k INT NOT NULL, v INT NOT NULL) ENGINE = column`)
	cb1b4ExecMust(t, db, `INSERT INTO seam_t VALUES (1, 10), (2, 20), (1, 30)`)

	// 1. tryEvalSelfCTEScalarAggHook seam (CTE query enters evalSelectWithModeHint).
	var selfCalled bool
	prevSelf := tryEvalSelfCTEScalarAggHook
	tryEvalSelfCTEScalarAggHook = func(ec *extendedExecCtx, stmt *SelectStmt, outer *outerScope) (*memTable, bool, error) {
		selfCalled = true
		tbl := newMemTable([]string{"ok"})
		tbl.rows = [][]query.Value{{query.Int64Value(99)}}
		return tbl, true, nil
	}
	defer func() { tryEvalSelfCTEScalarAggHook = prevSelf }()
	gotSelf := cb1b4QueryRows(t, db, `WITH x AS (SELECT k FROM seam_t) SELECT k FROM x`)
	if !selfCalled || len(gotSelf) != 1 || gotSelf[0][0] != int64(99) {
		t.Fatalf("self CTE scalar agg hook seam failed: called=%v got=%v", selfCalled, gotSelf)
	}
	tryEvalSelfCTEScalarAggHook = prevSelf

	// 2. tryDeferGroupByCTEForWindowTopKHook + unconsumed deferred CTE safety fallback.
	var deferCalled, evalCalled bool
	prevDefer := tryDeferGroupByCTEForWindowTopKHook
	prevEval := tryEvalDeferredWindowTopKCTEHook
	tryDeferGroupByCTEForWindowTopKHook = func(ec *extendedExecCtx, stmt *SelectStmt, cteIdx int, deferredCTEs map[string]*CTEDef) (bool, error) {
		deferCalled = true
		return stmt.With[cteIdx].Name == "g", nil
	}
	tryEvalDeferredWindowTopKCTEHook = func(ec *extendedExecCtx, stmt *SelectStmt, cteIdx int, cteHint *rowNumberTopKHint, deferredCTEs map[string]*CTEDef) (*memTable, bool, error) {
		evalCalled = true
		// Deliberately decline so fallback must materialize `g`.
		return nil, false, nil
	}
	defer func() {
		tryDeferGroupByCTEForWindowTopKHook = prevDefer
		tryEvalDeferredWindowTopKCTEHook = prevEval
	}()

	got := cb1b4QueryRows(t, db, `
		WITH g AS (SELECT k, SUM(v) AS sv FROM seam_t GROUP BY k),
		     r AS (SELECT k, sv FROM g)
		SELECT k, sv FROM r ORDER BY k
	`)
	if !deferCalled || !evalCalled {
		t.Fatalf("expected defer/eval hooks to be called: defer=%v eval=%v", deferCalled, evalCalled)
	}
	assertSQLRowsEqual(t, "deferred_cte_unconsumed_fallback", got, [][]any{{int64(1), int64(40)}, {int64(2), int64(20)}})
}

func TestQ011_ReviewFixes_CollisionFreeSynNames_Shadow_And_UUIDInSubquery(t *testing.T) {
	mgr, db, cleanup := cb1b4OpenTestDB(t)
	defer cleanup()
	defer assertNoLeakedCB1B8SpillDirs(t)

	cb1b4ExecMust(t, db, `CREATE TABLE rf_hits (
		CounterID INT NOT NULL,
		URL TEXT NOT NULL
	) ENGINE = column`)
	for i := 0; i < 60; i++ {
		cb1b4ExecMust(t, db, fmt.Sprintf(`INSERT INTO rf_hits VALUES (%d, 'https://t.test/p/%02d')`, i%5, i%20))
	}

	const largeMem = int64(64 << 20)
	refDB := OpenDB(mgr, WithMaxMemoryBytes(largeMem))
	defer refDB.Close()

	// 1. Collision-free synthetic names (PRRT_kwDOWSOVKs7LRQWJ / PRRT_kwDOWSOVKs7LRN4d):
	// source CTE exposes column named `__rswin_0`, which must NOT collide with
	// the running-sum / total-sum synthesized window columns.
	t.Run("collision_free_rswin_0_column", func(t *testing.T) {
		q := func(extraRef string) string {
			return fmt.Sprintf(`
				WITH pages AS (
					SELECT URL AS __rswin_0, COUNT(*) AS views
					FROM rf_hits
					GROUP BY URL
				),
				ranked AS (
					SELECT __rswin_0, views,
					       SUM(views) OVER (ORDER BY views DESC, __rswin_0 ASC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS cum_views,
					       SUM(views) OVER () AS total_views
					FROM pages
				)
				SELECT CASE
					WHEN cum_views * 2 <= total_views THEN 1
					ELSE 2
				END AS band,
				COUNT(*) AS pages,
				SUM(views) AS views,
				MAX(__rswin_0) AS max_url
				FROM ranked
				%s
				GROUP BY band
				ORDER BY band
			`, extraRef)
		}
		refRows := cb1b4QueryRows(t, refDB, q(`WHERE (SELECT COUNT(*) FROM pages) >= 0`))
		beforeHits := runningSumWindowHits.Load()
		gotRows := cb1b4QueryRows(t, refDB, q(``))
		if runningSumWindowHits.Load() <= beforeHits {
			t.Fatalf("expected runningSumWindowHits to increment for __rswin_0 source column query")
		}
		assertSQLRowsEqual(t, "rswin_0_collision_free", gotRows, refRows)
	})

	// 2. Later sibling CTE shadowing guard (PRRT_kwDOWSOVKs7LRQWI).
	t.Run("later_cte_shadows_pages_base_table", func(t *testing.T) {
		shadowQ := `
			WITH pages AS (
				SELECT URL, COUNT(*) AS views
				FROM rf_hits
				GROUP BY URL
			),
			rf_hits AS (
				SELECT 'shadow' AS URL WHERE 1 = 0
			),
			ranked AS (
				SELECT URL, views,
				       SUM(views) OVER (ORDER BY views DESC, URL ASC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS cum_views,
				       SUM(views) OVER () AS total_views
				FROM pages
			)
			SELECT CASE WHEN cum_views * 2 <= total_views THEN 1 ELSE 2 END AS band,
			       COUNT(*) AS pages,
			       SUM(views) AS views
			FROM ranked
			GROUP BY band
			ORDER BY band
		`
		refQ := `
			WITH pages AS (
				SELECT URL, COUNT(*) AS views
				FROM rf_hits
				GROUP BY URL
			),
			ranked AS (
				SELECT URL, views,
				       SUM(views) OVER (ORDER BY views DESC, URL ASC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS cum_views,
				       SUM(views) OVER () AS total_views
				FROM pages
			)
			SELECT CASE WHEN cum_views * 2 <= total_views THEN 1 ELSE 2 END AS band,
			       COUNT(*) AS pages,
			       SUM(views) AS views
			FROM ranked
			WHERE (SELECT COUNT(*) FROM pages) >= 0
			GROUP BY band
			ORDER BY band
		`
		refRows := cb1b4QueryRows(t, refDB, refQ)
		beforeHits := runningSumWindowHits.Load()
		gotRows := cb1b4QueryRows(t, refDB, shadowQ)
		if runningSumWindowHits.Load() != beforeHits {
			t.Fatalf("expected shadowed base-table pages CTE NOT to defer/stream")
		}
		assertSQLRowsEqual(t, "q011_later_cte_shadow_guard", gotRows, refRows)
	})

	// 3. UUID IN (SELECT ...) rewrite guard (PRRT_kwDOWSOVKs7LRQWS): uppercase vs
	// lowercase UUID matching must preserve UUID coercion semantics.
	t.Run("uuid_in_subquery_declines_untyped_literal_rewrite", func(t *testing.T) {
		cb1b4ExecMust(t, db, `CREATE TABLE uuid_hits (
			TenantText TEXT NOT NULL,
			URL TEXT NOT NULL
		) ENGINE = column`)
		cb1b4ExecMust(t, db, `CREATE TABLE uuid_filter (
			TenantUUID UUID NOT NULL
		)`)
		const u1Lower = "550e8400-e29b-41d4-a716-446655440000"
		const u1Upper = "550E8400-E29B-41D4-A716-446655440000"
		const u2Lower = "6ba7b810-9dad-11d1-80b4-00c04fd430c8"
		cb1b4ExecMust(t, db, fmt.Sprintf(`INSERT INTO uuid_hits VALUES ('%s', 'u1_a'), ('%s', 'u1_b'), ('%s', 'u2_a')`, u1Upper, u1Lower, u2Lower))
		cb1b4ExecMust(t, db, fmt.Sprintf(`INSERT INTO uuid_filter VALUES ('%s')`, u1Lower))

		uuidQ := func(extraRef string) string {
			return fmt.Sprintf(`
				WITH c AS (
					SELECT TenantUUID FROM uuid_filter
				),
				pages AS (
					SELECT URL, COUNT(*) AS views
					FROM uuid_hits
					WHERE TenantText IN (SELECT TenantUUID FROM c)
					GROUP BY URL
				),
				ranked AS (
					SELECT URL, views,
					       SUM(views) OVER (ORDER BY views DESC, URL ASC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS cum_views,
					       SUM(views) OVER () AS total_views
					FROM pages
				)
				SELECT CASE WHEN cum_views * 2 <= total_views THEN 1 ELSE 2 END AS band,
				       COUNT(*) AS pages,
				       SUM(views) AS views
				FROM ranked
				%s
				GROUP BY band
				ORDER BY band
			`, extraRef)
		}

		refRows := cb1b4QueryRows(t, refDB, uuidQ(`WHERE (SELECT COUNT(*) FROM pages) >= 0`))
		beforeHits := runningSumWindowHits.Load()
		gotRows := cb1b4QueryRows(t, refDB, uuidQ(``))
		if runningSumWindowHits.Load() != beforeHits {
			t.Fatalf("expected UUID IN (SELECT ...) subquery to decline untyped literal rewrite")
		}
		assertSQLRowsEqual(t, "uuid_in_subquery_parity", gotRows, refRows)
	})
}

func TestCB1B12_Q011_FourCTEChainStreaming(t *testing.T) {
	mgr, db, cleanup := cb1b4OpenTestDB(t)
	defer cleanup()
	defer assertNoLeakedCB1B8SpillDirs(t)

	cb1b4ExecMust(t, db, `CREATE TABLE hits (
		CounterID INT NOT NULL,
		URL TEXT NOT NULL
	) ENGINE = column`)
	var vals []string
	for cid := 1; cid <= 30; cid++ {
		for u := 1; u <= 80; u++ {
			reps := (u % 3) + 1
			for r := 0; r < reps; r++ {
				vals = append(vals, fmt.Sprintf("(%d, 'https://c%02d.example/page/%04d/%s')", cid, cid, u, strings.Repeat("p", 32)))
			}
		}
	}
	for i := 0; i < len(vals); i += 400 {
		end := i + 400
		if end > len(vals) {
			end = len(vals)
		}
		cb1b4ExecMust(t, db, `INSERT INTO hits VALUES `+strings.Join(vals[i:end], ", "))
	}

	const tightMem = int64(256 << 10)
	const largeMem = int64(64 << 20)
	refDB := OpenDB(mgr, WithMaxMemoryBytes(largeMem))
	defer refDB.Close()
	tightDB := OpenDB(mgr, WithMaxMemoryBytes(tightMem))
	defer tightDB.Close()

	// Shape A-proj: c -> pages -> ranked -> bands(proj) -> main(GROUP BY band)
	qProj := func(extraRef string) string {
		return fmt.Sprintf(`
			WITH c AS (
				SELECT CounterID
				FROM hits
				GROUP BY CounterID
				ORDER BY COUNT(*) DESC, CounterID ASC
				LIMIT 25
			),
			pages AS (
				SELECT URL, COUNT(*) AS views
				FROM hits
				WHERE CounterID IN (SELECT CounterID FROM c) AND URL <> ''
				GROUP BY URL
			),
			ranked AS (
				SELECT URL, views,
				       SUM(views) OVER (ORDER BY views DESC, URL ASC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS cum_views,
				       SUM(views) OVER () AS total_views
				FROM pages
			),
			bands AS (
				SELECT CASE
					WHEN cum_views * 4 <= total_views THEN 1
					WHEN cum_views * 2 <= total_views THEN 2
					ELSE 3
				END AS band,
				views
				FROM ranked
			)
			SELECT band, COUNT(*) AS pages, SUM(views) AS views
			FROM bands
			%s
			GROUP BY band
			ORDER BY band
		`, extraRef)
	}
	refProj := cb1b4QueryRows(t, refDB, qProj(`WHERE (SELECT COUNT(*) FROM pages) >= 0`))
	beforeHits := runningSumWindowHits.Load()
	beforeSpills := runningSumWindowSpillEvents.Load()
	gotProj := cb1b4QueryRows(t, tightDB, qProj(``))
	if runningSumWindowHits.Load() <= beforeHits {
		t.Fatalf("expected runningSumWindowHits to increment for 4-CTE Shape A-proj")
	}
	if runningSumWindowSpillEvents.Load() <= beforeSpills {
		t.Fatalf("expected runningSumWindowSpillEvents to increment for 4-CTE Shape A-proj under 256 KiB")
	}
	assertSQLRowsEqual(t, "q011_4cte_proj_chain", gotProj, refProj)

	// Shape A-agg: c -> pages -> ranked -> bands(GROUP BY band) -> main(ORDER BY band)
	qAgg := func(extraRef string) string {
		return fmt.Sprintf(`
			WITH c AS (
				SELECT CounterID
				FROM hits
				GROUP BY CounterID
				ORDER BY COUNT(*) DESC, CounterID ASC
				LIMIT 25
			),
			pages AS (
				SELECT URL, COUNT(*) AS views
				FROM hits
				WHERE CounterID IN (SELECT CounterID FROM c) AND URL <> ''
				GROUP BY URL
			),
			ranked AS (
				SELECT URL, views,
				       SUM(views) OVER (ORDER BY views DESC, URL ASC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS cum_views,
				       SUM(views) OVER () AS total_views
				FROM pages
			),
			bands AS (
				SELECT CASE
					WHEN cum_views * 4 <= total_views THEN 1
					WHEN cum_views * 2 <= total_views THEN 2
					ELSE 3
				END AS band,
				COUNT(*) AS pages,
				SUM(views) AS views
				FROM ranked
				%s
				GROUP BY band
			)
			SELECT band, pages, views
			FROM bands
			ORDER BY band
		`, extraRef)
	}
	refAgg := cb1b4QueryRows(t, refDB, qAgg(`WHERE (SELECT COUNT(*) FROM pages) >= 0`))
	beforeHits = runningSumWindowHits.Load()
	beforeSpills = runningSumWindowSpillEvents.Load()
	gotAgg := cb1b4QueryRows(t, tightDB, qAgg(``))
	if runningSumWindowHits.Load() <= beforeHits {
		t.Fatalf("expected runningSumWindowHits to increment for 4-CTE Shape A-agg")
	}
	if runningSumWindowSpillEvents.Load() <= beforeSpills {
		t.Fatalf("expected runningSumWindowSpillEvents to increment for 4-CTE Shape A-agg under 256 KiB")
	}
	assertSQLRowsEqual(t, "q011_4cte_agg_chain", gotAgg, refAgg)
}
