package sql

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"treedb.dev/collections"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/query"
)

func TestOmitPKExtended_WhiteboxNativeActivationAndProjectionNarrowing(t *testing.T) {
	dir := t.TempDir()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{
		RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1},
	}); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	d, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		Durability: backenddb.DurabilityDurable,
	})
	if err != nil {
		t.Fatalf("backenddb.Open: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	db := OpenDB(mgr, WithAllowCopyFromFile(true))
	defer func() {
		_ = db.Close()
		_ = mgr.Close()
		_ = d.Close()
	}()

	const ddl = `CREATE TABLE hits_wb (
    watchid BIGINT NOT NULL,
    advengineid BIGINT NOT NULL,
    eventdate TEXT NOT NULL,
    eventtime BIGINT NOT NULL,
    regionid BIGINT NOT NULL,
    userid BIGINT NOT NULL,
    resolutionwidth BIGINT NOT NULL,
    searchphrase TEXT NOT NULL,
    url TEXT NOT NULL,
    unusedpada TEXT NOT NULL,
    unusedpadb TEXT NOT NULL
) ENGINE = column WITH (
    document_format = 'json',
    retained_payload = 'none',
    omit_primary_key_index = true
) ORDER BY (eventdate, regionid, userid, eventtime)`
	if _, err := db.Exec(ddl); err != nil {
		t.Fatalf("CREATE TABLE hits_wb: %v", err)
	}
	ndjsonPath := filepath.Join(dir, "hits_wb.ndjson")
	f, err := os.Create(ndjsonPath)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	enc := json.NewEncoder(f)
	for i := 0; i < 40; i++ {
		_ = enc.Encode(map[string]any{
			"watchid":         i,
			"advengineid":     i % 4,
			"eventdate":       fmt.Sprintf("2013-07-%02d", 1+(i%10)),
			"eventtime":       1372636800 + i,
			"regionid":        10 + (i % 5),
			"userid":          100 + (i % 8),
			"resolutionwidth": 800 + (i%4)*200,
			"searchphrase":    fmt.Sprintf("p%d", i%5),
			"url":             fmt.Sprintf("https://example.com/%d", i%10),
			"unusedpada":      strings.Repeat("a", 32),
			"unusedpadb":      strings.Repeat("b", 32),
		})
	}
	_ = f.Close()
	if _, err := db.Exec(fmt.Sprintf(`COPY hits_wb FROM '%s' (FORMAT ndjson, COMPACT true)`, ndjsonPath)); err != nil {
		t.Fatalf("COPY: %v", err)
	}

	ctx := context.Background()
	newEC := func() *extendedExecCtx {
		return &extendedExecCtx{
			ctx:    ctx,
			mgr:    mgr,
			opts:   query.QueryOptions{NullSemantics: query.NullSemanticsSQL},
			budget: newMemBudget(query.QueryOptions{}),
			ctes:   make(map[string]*memTable),
		}
	}

	// 1. Verify q054, q084, q093 ALL execute via tryExecNativeDecorrelatedWhere
	//    (handled == true, zero loadCollectionToMemTable materialization!).
	nativeCases := []struct {
		name string
		sql  string
	}{
		{
			name: "q054_select_avg_case",
			sql:  `SELECT regionid, AVG(CASE WHEN resolutionwidth > (SELECT AVG(resolutionwidth) FROM hits_wb) THEN 1.0 ELSE 0.0 END) FROM hits_wb GROUP BY regionid ORDER BY regionid`,
		},
		{
			name: "q084_select_count_share",
			sql:  `SELECT advengineid, COUNT(*) * 1.0 / (SELECT COUNT(*) FROM hits_wb) AS share FROM hits_wb GROUP BY advengineid ORDER BY advengineid`,
		},
		{
			name: "q093_having_scalar_subquery",
			sql:  `SELECT regionid, COUNT(*) AS c FROM hits_wb GROUP BY regionid HAVING COUNT(*) >= (SELECT AVG(cnt) FROM (SELECT COUNT(*) AS cnt FROM hits_wb GROUP BY regionid) t) ORDER BY regionid`,
		},
	}
	for _, tc := range nativeCases {
		t.Run("native/"+tc.name, func(t *testing.T) {
			ast, err := Parse(tc.sql)
			if err != nil {
				t.Fatalf("Parse: %v", err)
			}
			sel := ast.(*SelectStmt)
			ec := newEC()
			tbl, _, _, _, handled, err := ec.tryExecNativeDecorrelatedWhere(sel, nil)
			if err != nil {
				t.Fatalf("tryExecNativeDecorrelatedWhere err=%v", err)
			}
			if !handled {
				t.Fatalf("expected handled=true for %s", tc.name)
			}
			if len(tbl.rows) == 0 {
				t.Fatalf("expected non-empty result for %s", tc.name)
			}
		})
	}

	// 2. Verify projection narrowing omits _id, _doc, and unused columns.
	t.Run("projection_narrowing_q001_cte", func(t *testing.T) {
		ast, err := Parse(`SELECT advengineid, regionid, ROW_NUMBER() OVER (PARTITION BY advengineid ORDER BY eventtime) AS rn FROM hits_wb WHERE advengineid <> 0`)
		if err != nil {
			t.Fatalf("Parse: %v", err)
		}
		sel := ast.(*SelectStmt)
		ec := newEC()
		proj := ec.buildMemTableProjection(sel, "hits_wb", "hits_wb")
		if proj.allCols || proj.needID || proj.needDoc {
			t.Fatalf("unexpected flags allCols=%v needID=%v needDoc=%v", proj.allCols, proj.needID, proj.needDoc)
		}
		for _, want := range []string{"advengineid", "regionid", "eventtime"} {
			if !proj.strictCols[want] {
				t.Fatalf("missing required column %q in strictCols=%v", want, proj.strictCols)
			}
		}
		for _, unwanted := range []string{"unusedpada", "unusedpadb", "url", "searchphrase"} {
			if proj.strictCols[unwanted] || proj.unqualCols[unwanted] {
				t.Fatalf("unexpected unused column %q in projection", unwanted)
			}
		}
		col, err := mgr.OpenCollection("hits_wb")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		schemaColSet := make(map[string]bool)
		for _, cn := range collectionDeclaredColumnNames(col.Meta()) {
			schemaColSet[cn] = true
		}
		qe := ec.compilePushdownWhereFilter(col, col.Meta(), "hits_wb", "hits_wb", sel.Where, schemaColSet)
		if qe == nil {
			t.Fatalf("expected non-nil pushdown filter for WHERE advengineid <> 0")
		}
	})

	// 3. Verify q100 small-CTE semi-join pushdown activates (and empty CTE sets emptyJoin=true).
	t.Run("cte_semijoin_pushdown", func(t *testing.T) {
		ast, err := Parse(`SELECT h.regionid, COUNT(*) FROM hits_wb h JOIN small_v v ON h.userid = v.userid GROUP BY h.regionid`)
		if err != nil {
			t.Fatalf("Parse: %v", err)
		}
		sel := ast.(*SelectStmt)
		ec := newEC()
		cte := newMemTable([]string{"userid"})
		cte.rows = [][]query.Value{{query.Int64Value(100)}, {query.Int64Value(101)}, {query.NullValue()}}
		ec.ctes["small_v"] = cte

		semiExpr, empty := ec.buildCTESemiJoinPushdown(sel, "h")
		if empty {
			t.Fatalf("unexpected empty=true for non-empty CTE")
		}
		inExpr, ok := semiExpr.(*InExpr)
		if !ok || len(inExpr.List) != 2 {
			col, _ := mgr.OpenCollection(sel.From.Name)
			var metaInfo string
			if col != nil {
				m := col.Meta()
				metaInfo = fmt.Sprintf("rs=%v dc=%v", m.Options.RowSchema != nil, m.Options.DocumentConstraints != nil)
			}
			t.Fatalf("expected InExpr with 2 non-null keys, got %#v (join=%+v on=%#v left=%#v right=%#v meta=%s)", semiExpr, sel.Join, sel.Join.OnExpr, sel.Join.leftIdent, sel.Join.rightIdent, metaInfo)
		}

		emptyCTE := newMemTable([]string{"userid"})
		emptyCTE.rows = [][]query.Value{{query.NullValue()}}
		ec.ctes["small_v"] = emptyCTE
		_, empty = ec.buildCTESemiJoinPushdown(sel, "h")
		if !empty {
			t.Fatalf("expected empty=true for all-NULL CTE")
		}
	})

	// 4. Verify custom loadTable (sql/txn.go) skips buildCTESemiJoinPushdown so budget is not charged.
	t.Run("custom_load_table_skips_cte_semijoin_budget", func(t *testing.T) {
		ast, err := Parse(`SELECT h.regionid, COUNT(*) FROM hits_wb h JOIN small_v v ON h.userid = v.userid GROUP BY h.regionid`)
		if err != nil {
			t.Fatalf("Parse: %v", err)
		}
		sel := ast.(*SelectStmt)
		cte := newMemTable([]string{"userid"})
		for i := 0; i < 64; i++ {
			cte.rows = append(cte.rows, []query.Value{query.Int64Value(int64(100 + i))})
		}
		run := func(limit int64) (int64, error) {
			ec := newEC()
			ec.budget = &memBudget{limit: limit}
			ec.ctes["small_v"] = cte
			ec.loadTable = func(_ context.Context, _ *collections.Collection, _, alias string, _ *memBudget) (*memTable, error) {
				tbl := newMemTable([]string{"regionid", "userid"})
				tbl.rows = [][]query.Value{{query.Int64Value(7), query.Int64Value(100)}}
				return tbl.cloneWithAlias(alias, "hits_wb"), nil
			}
			_, err := ec.evalSelectWithMode(sel, nil, false)
			return ec.budget.used, err
		}
		// Measure the budget charge of buildCTESemiJoinPushdown directly.
		probeEC := newEC()
		probeEC.budget = &memBudget{limit: 1 << 20}
		probeEC.ctes["small_v"] = cte
		semiExpr, empty := probeEC.buildCTESemiJoinPushdown(sel, "h")
		if empty || semiExpr == nil || probeEC.budget.used <= 0 {
			t.Fatalf("expected non-empty semi-join predicate charging budget, got expr=%#v empty=%v used=%d", semiExpr, empty, probeEC.budget.used)
		}
		// First pass with generous limit records exact custom-loader query usage.
		baseUsed, err := run(1 << 20)
		if err != nil {
			t.Fatalf("custom loadTable baseline failed: %v", err)
		}
		// Second pass with limit == baseUsed leaves zero room for the unused IN list charge.
		tightUsed, err := run(baseUsed)
		if err != nil {
			t.Fatalf("custom loadTable with exact budget %d failed (semi-join charge would be %d): %v", baseUsed, probeEC.budget.used, err)
		}
		if tightUsed != baseUsed {
			t.Fatalf("expected tightUsed=%d == baseUsed=%d", tightUsed, baseUsed)
		}
	})

	// 5. Verify volatility and pushdown safety guards (setOp, VALUES row 2+, WindowExpr, SET_CONFIG, UNNEST partWhere).
	t.Run("volatility_and_pushdown_guards", func(t *testing.T) {
		volatileSubqueries := []string{
			`SELECT 0 WHERE FALSE UNION ALL SELECT NEXTVAL('s')`,
			`VALUES (1), (NEXTVAL('s'))`,
			`SELECT ROW_NUMBER() OVER (ORDER BY NEXTVAL('s')) FROM hits_wb LIMIT 1`,
			`SELECT SET_CONFIG('application_name', 'x', false)`,
			`SELECT PG_CATALOG.SET_CONFIG('application_name', 'x', false)`,
			`SELECT CURRENT_SETTING('application_name')`,
			`SELECT PG_CATALOG.CURRENT_SETTING('application_name')`,
		}
		for _, q := range volatileSubqueries {
			ast, err := Parse(q)
			if err != nil {
				t.Fatalf("Parse(%q): %v", q, err)
			}
			if !selectHasVolatileDecorrelate(ast.(*SelectStmt)) {
				t.Fatalf("expected selectHasVolatileDecorrelate=true for %q", q)
			}
		}
		// SET_CONFIG must not pass single-table pushdown.
		astSC, err := Parse(`SELECT regionid FROM hits_wb WHERE SET_CONFIG('application_name', 'x', false) = 'x'`)
		if err != nil {
			t.Fatalf("Parse SET_CONFIG: %v", err)
		}
		if exprIsSafeForSingleTablePushdown(astSC.(*SelectStmt).Where, "hits_wb", "hits_wb", map[string]bool{"regionid": true}) {
			t.Fatalf("SET_CONFIG WHERE predicate must not be pushed down")
		}
		// UNNEST partition-pruning filter keeps qualified base-table predicate and drops UNNEST alias predicate.
		astU, err := Parse(`SELECT e FROM p CROSS JOIN UNNEST(items) AS e WHERE p.regionid = 1 AND e = 5`)
		if err != nil {
			t.Fatalf("Parse UNNEST: %v", err)
		}
		pruned := filterWhereConjunctsExcludingAlias(astU.(*SelectStmt).Where, "e", "p", "p")
		if pruned == nil {
			t.Fatalf("expected p.regionid = 1 to survive filterWhereConjunctsExcludingAlias")
		}
		if exprMentionsUnnestAlias(pruned, "e", "p", "p") {
			t.Fatalf("filtered partWhere must not reference unnest alias e")
		}
	})
}
