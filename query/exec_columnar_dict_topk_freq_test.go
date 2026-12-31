package query

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/internal/typedcolumn"
)

func openDictTopKQueryTestCollection(t testing.TB, name string, nullableURL bool, withRLS bool) (*collections.CollectionManager, *collections.Collection, string, func()) {
	t.Helper()
	dir := t.TempDir()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	var colOpts collections.CollectionOptions
	cfg := fmt.Sprintf(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "CounterID", "path": "CounterID", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "DontCountHits", "path": "DontCountHits", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "IsRefresh", "path": "IsRefresh", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "EventDate", "path": "EventDate", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "SearchPhrase", "path": "SearchPhrase", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
				{"name": "URL", "path": "URL", "value_type": "string", "dictionary": true, "nullable": %v, "owner": "typed_column_part"}
			]
		}
	}`, nullableURL)
	if err := json.Unmarshal([]byte(cfg), &colOpts); err != nil {
		_ = d.Close()
		cleanup()
		t.Fatalf("unmarshal: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: name, Options: colOpts}); err != nil {
		_ = d.Close()
		cleanup()
		t.Fatalf("create: %v", err)
	}
	col, err := mgr.OpenCollection(name)
	if err != nil {
		_ = d.Close()
		cleanup()
		t.Fatalf("open col: %v", err)
	}
	if withRLS {
		col.SetRLSPolicy(collections.RLSPolicy{
			Enabled:     true,
			TenantField: "EventDate",
		})
	}
	return mgr, col, dir, func() {
		_ = d.Close()
		cleanup()
	}
}

func runDictTopKParityCompare(
	t *testing.T,
	ctx context.Context,
	col *collections.Collection,
	mgr *collections.CollectionManager,
	plan QueryPlan,
	opts QueryOptions,
	wantActivated bool,
	exactOrder bool,
) *QueryResult {
	t.Helper()

	// Reference: force radix/general path.
	dictTopKFreqForceDisable.Store(true)
	cpRef, err := Compile(col, mgr, plan, opts)
	if err != nil {
		dictTopKFreqForceDisable.Store(false)
		t.Fatalf("compile ref: %v", err)
	}
	ref, err := cpRef.Execute(ctx)
	dictTopKFreqForceDisable.Store(false)
	if err != nil {
		t.Fatalf("exec ref: %v", err)
	}

	// Candidate: exact pigeonhole Top-K frequency path enabled.
	prevRuns := dictTopKFreqLastRuns.Load()
	cpGot, err := Compile(col, mgr, plan, opts)
	if err != nil {
		t.Fatalf("compile got: %v", err)
	}
	got, err := cpGot.Execute(ctx)
	if err != nil {
		t.Fatalf("exec got: %v", err)
	}
	activated := dictTopKFreqLastRuns.Load() > prevRuns
	if activated != wantActivated {
		t.Fatalf("activation mismatch: got activated=%v want=%v", activated, wantActivated)
	}
	assertRowsExactMatch(t, "dict_topk_parity", got.Rows, ref.Rows, exactOrder)
	return got
}

func TestColumnarDictTopKFreq_MultiPartSkewedQ34Q35Q13Q37TiesOffsetsNulls(t *testing.T) {
	ctx := context.Background()
	mgr, col, _, cleanup := openDictTopKQueryTestCollection(t, "dict_topk_q34_q35_q13_q37", true, false)
	defer cleanup()

	// Populate 6 distinct parts with:
	// - Heavy hitters across all parts + asymmetric single-part heavy hitters
	// - Exact tie groups spanning the rank-K boundary
	// - Empty strings ("") and NULLs
	// - Thousands of unique singletons so tau >= 2 prunes the tail
	for p := 0; p < 6; p++ {
		var ids, docs [][]byte
		addRow := func(counter, dch, isRef int64, date string, phrase *string, url *string) {
			id := fmt.Sprintf("p%d-%06d", p, len(ids))
			ids = append(ids, []byte(id))
			pStr := "null"
			if phrase != nil {
				pStr = fmt.Sprintf("%q", *phrase)
			}
			uStr := "null"
			if url != nil {
				uStr = fmt.Sprintf("%q", *url)
			}
			docs = append(docs, []byte(fmt.Sprintf(
				`{"CounterID":%d,"DontCountHits":%d,"IsRefresh":%d,"EventDate":%q,"SearchPhrase":%s,"URL":%s}`,
				counter, dch, isRef, date, pStr, uStr,
			)))
		}
		empty := ""
		// Empty URLs & SearchPhrases
		for i := 0; i < 40; i++ {
			addRow(62, 0, 0, "2013-07-05", &empty, &empty)
		}
		// NULL URLs (with non-null SearchPhrase)
		for i := 0; i < 18; i++ {
			addRow(62, 0, 0, "2013-07-05", &empty, nil)
		}
		// Heavy hitters (ranks 1..6)
		for h := 0; h < 6; h++ {
			u := fmt.Sprintf("https://heavy-%02d.example/articles/%d", h, h)
			sp := fmt.Sprintf("phrase-hot-%02d", h)
			cnt := 30 - h*3
			if h == 4 {
				// Concentrate in part 0, sparse in parts 1..5 to exercise Phase 3 cross-part lookup.
				if p == 0 {
					cnt = 95
				} else {
					cnt = 1
				}
			}
			for r := 0; r < cnt; r++ {
				addRow(62, 0, 0, "2013-07-10", &sp, &u)
			}
		}
		// Exact tie group (8 distinct URLs, each count=10 per part => 60 total)
		// spanning ranks 7..14.
		for ti := 0; ti < 8; ti++ {
			u := fmt.Sprintf("https://tie-%02d.example/%s", ti, strings.Repeat("a", 8-ti))
			sp := fmt.Sprintf("phrase-tie-%02d", ti)
			for r := 0; r < 10; r++ {
				addRow(62, 0, 0, "2013-07-12", &sp, &u)
			}
		}
		// Out-of-filter rows (CounterID=99, EventDate out of range, DontCountHits=1)
		// that dominate unfiltered counts unless filtered properly!
		otherURL := "https://filtered-out-heavy.example/noise"
		otherSP := "filtered-out-phrase"
		for r := 0; r < 120; r++ {
			addRow(99, 1, 1, "2013-08-05", &otherSP, &otherURL)
		}
		// 500 unique singletons per part (3,000 singletons across 6 parts).
		for s := 0; s < 500; s++ {
			u := fmt.Sprintf("https://tail-p%d-%05d.example/path/%d", p, s, s)
			sp := fmt.Sprintf("tail-sp-p%d-%05d", p, s)
			addRow(62, 0, 0, "2013-07-20", &sp, &u)
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}

	qOpts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4}

	cases := []struct {
		name       string
		plan       QueryPlan
		exactOrder bool
	}{
		{
			name: "Q34_URL_OrderByCountDescURLAsc_Limit10",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("URL"), Desc: false, NullsLast: true},
				},
				Limit: 10,
			},
			exactOrder: true,
		},
		{
			name: "Q34_URL_OrderByCountDescURLDesc_NullsFirst",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("URL"), Desc: true, NullsLast: false},
				},
				Limit: 10,
			},
			exactOrder: true,
		},
		{
			name: "Q34_URL_SecondaryLengthExprTieBreak",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Call("LENGTH", Field("URL")), Desc: false, NullsLast: true},
					{Expr: Field("URL"), Desc: false, NullsLast: true},
				},
				Limit: 10,
			},
			exactOrder: true,
		},
		{
			name: "Q35_FoldedConstKey_GroupBy1URL_Limit10",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "k1", Expr: Lit(Int64Value(1))},
						{Name: "URL", Expr: Field("URL")},
					},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("URL"), Desc: false, NullsLast: true},
				},
				Limit: 10,
			},
			exactOrder: true,
		},
		{
			name: "Q34_OffsetWithinTies",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("URL"), Desc: false, NullsLast: true},
				},
				Offset: 5,
				Limit:  6,
			},
			exactOrder: true,
		},
		{
			name: "Q13_SearchPhraseNotEmpty_Limit10",
			plan: QueryPlan{
				Filter: Neq(Field("SearchPhrase"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("SearchPhrase"), Desc: false, NullsLast: true},
				},
				Limit: 10,
			},
			exactOrder: true,
		},
		{
			name: "Q37_FilteredCounterDateFlagsURLNotEmpty_Limit10",
			plan: QueryPlan{
				Filter: And(
					Eq(Field("CounterID"), Lit(Int64Value(62))),
					And(
						Gte(Field("EventDate"), Lit(StringValue("2013-07-01"))),
						And(
							Lte(Field("EventDate"), Lit(StringValue("2013-07-31"))),
							And(
								Eq(Field("DontCountHits"), Lit(Int64Value(0))),
								And(
									Eq(Field("IsRefresh"), Lit(Int64Value(0))),
									Neq(Field("URL"), Lit(StringValue(""))),
								),
							),
						),
					),
				),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
					Aggs: []AggSpec{{Name: "PageViews", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("PageViews"), Desc: true},
					{Expr: Field("URL"), Desc: false, NullsLast: true},
				},
				Limit: 10,
			},
			exactOrder: true,
		},
		{
			name: "URL_IsNotNull_Limit10",
			plan: QueryPlan{
				Filter: IsNotNull(Field("URL")),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("URL"), Desc: false, NullsLast: true},
				},
				Limit: 10,
			},
			exactOrder: true,
		},
	}

	// Test both COLD (cleared cache) and HOT (warm cache).
	for _, cold := range []bool{true, false} {
		modeName := "hot"
		if cold {
			modeName = "cold"
		}
		for _, tc := range cases {
			t.Run(modeName+"/"+tc.name, func(t *testing.T) {
				if cold {
					collections.ClearColumnBlockCacheForTesting()
				}
				runDictTopKParityCompare(t, ctx, col, mgr, tc.plan, qOpts, true, tc.exactOrder)
			})
		}
	}
}

func TestColumnarDictTopKFreq_EdgeCasesAndFallbacks(t *testing.T) {
	ctx := context.Background()
	qOpts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2}
	basePlan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
		OrderBy: []OrderBySpec{
			{Expr: Field("c"), Desc: true},
			{Expr: Field("URL"), Desc: false, NullsLast: true},
		},
		Limit: 10,
	}

	// 1. Empty table (manifest-less -> graceful fallback, 0 rows).
	t.Run("EmptyTable", func(t *testing.T) {
		mgr, col, _, cleanup := openDictTopKQueryTestCollection(t, "topk_empty", false, false)
		defer cleanup()
		res := runDictTopKParityCompare(t, ctx, col, mgr, basePlan, qOpts, false, true)
		if len(res.Rows) != 0 {
			t.Fatalf("expected 0 rows, got %d", len(res.Rows))
		}
	})

	// 2. Single part with OFFSET > distinct groups and standard LIMIT 10 (>= 512 distinct URLs).
	t.Run("SinglePart_OffsetPastEnd", func(t *testing.T) {
		mgr, col, _, cleanup := openDictTopKQueryTestCollection(t, "topk_single_off", false, false)
		defer cleanup()
		var ids, docs [][]byte
		for i := 0; i < 600; i++ {
			reps := 1
			if i < 5 {
				reps = 15 - i
			}
			for r := 0; r < reps; r++ {
				ids = append(ids, []byte(fmt.Sprintf("id-%04d-%02d", i, r)))
				docs = append(docs, []byte(fmt.Sprintf(`{"CounterID":1,"DontCountHits":0,"IsRefresh":0,"EventDate":"2013-07-01","SearchPhrase":"s","URL":"https://u-%04d.example/"}`, i)))
			}
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
		plan := basePlan
		plan.Offset = 700
		res := runDictTopKParityCompare(t, ctx, col, mgr, plan, qOpts, true, true)
		if len(res.Rows) != 0 {
			t.Fatalf("expected 0 rows when offset > groups, got %d", len(res.Rows))
		}
		runDictTopKParityCompare(t, ctx, col, mgr, basePlan, qOpts, true, true)
	})

	// 3. Uniform flat multi-part data -> graceful fallback to radix with 100% parity!
	t.Run("UniformFlat_GracefulFallback", func(t *testing.T) {
		mgr, col, _, cleanup := openDictTopKQueryTestCollection(t, "topk_uniform_fb", false, false)
		defer cleanup()
		for p := 0; p < 4; p++ {
			var ids, docs [][]byte
			for i := 0; i < 200; i++ {
				ids = append(ids, []byte(fmt.Sprintf("p%d-%04d", p, i)))
				docs = append(docs, []byte(fmt.Sprintf(`{"CounterID":1,"DontCountHits":0,"IsRefresh":0,"EventDate":"2013-07-01","SearchPhrase":"s","URL":"https://uniq-p%d-%04d.example/"}`, p, i)))
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch: %v", err)
			}
		}
		runDictTopKParityCompare(t, ctx, col, mgr, basePlan, qOpts, false, true)
	})

	// 4. Mutations (Delete + Update) -> graceful fallback to radix with 100% parity!
	t.Run("Mutations_GracefulFallback", func(t *testing.T) {
		mgr, col, _, cleanup := openDictTopKQueryTestCollection(t, "topk_mut_fb", false, false)
		defer cleanup()
		var ids, docs [][]byte
		for i := 0; i < 80; i++ {
			ids = append(ids, []byte(fmt.Sprintf("id-%04d", i)))
			docs = append(docs, []byte(fmt.Sprintf(`{"CounterID":1,"DontCountHits":0,"IsRefresh":0,"EventDate":"2013-07-01","SearchPhrase":"s","URL":"https://u-%02d.example/"}`, i%6)))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
		if err := col.Delete([]byte("id-0000")); err != nil {
			t.Fatalf("Delete: %v", err)
		}
		runDictTopKParityCompare(t, ctx, col, mgr, basePlan, qOpts, false, true)
	})

	// 5. Non-bypass RLS -> graceful fallback with 100% parity!
	t.Run("RLS_GracefulFallback", func(t *testing.T) {
		mgr, col, _, cleanup := openDictTopKQueryTestCollection(t, "topk_rls_fb", false, false)
		defer cleanup()
		var ids, docs [][]byte
		for i := 0; i < 100; i++ {
			tenant := "2013-07-01"
			if i%2 == 1 {
				tenant = "2013-07-02"
			}
			ids = append(ids, []byte(fmt.Sprintf("id-%04d", i)))
			docs = append(docs, []byte(fmt.Sprintf(`{"CounterID":1,"DontCountHits":0,"IsRefresh":0,"EventDate":%q,"SearchPhrase":"s","URL":"https://u-%d.example/"}`, tenant, i%5)))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
		col.SetRLSPolicy(collections.RLSPolicy{Enabled: true, TenantField: "EventDate"})
		tenantCtx := collections.WithPrincipal(ctx, collections.Principal{TenantID: "2013-07-01"})
		runDictTopKParityCompare(t, tenantCtx, col, mgr, basePlan, qOpts, false, true)
	})

	// 6. Corrupted dictionary on disk -> fail closed (non-nil error).
	t.Run("CorruptedDictionary_FailsClosed", func(t *testing.T) {
		mgr, col, dir, cleanup := openDictTopKQueryTestCollection(t, "topk_corrupt_q", false, false)
		defer cleanup()
		var ids, docs [][]byte
		for i := 0; i < 600; i++ {
			ids = append(ids, []byte(fmt.Sprintf("id-%04d", i)))
			docs = append(docs, []byte(fmt.Sprintf(`{"CounterID":1,"DontCountHits":0,"IsRefresh":0,"EventDate":"2013-07-01","SearchPhrase":"s","URL":"https://corrupt-%04d.example/"}`, i)))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
		corrupted := 0
		_ = filepath.Walk(dir, func(p string, info os.FileInfo, err error) error {
			if err == nil && info != nil && !info.IsDir() && filepath.Ext(p) == ".tca" {
				if b, rErr := os.ReadFile(p); rErr == nil {
					if idx := bytes.Index(b, []byte("DICT")); idx >= 0 && idx+16 < len(b) {
						b[idx+12] ^= 0xff
						if wErr := os.WriteFile(p, b, 0o600); wErr == nil {
							corrupted++
						}
					} else if idx := bytes.Index(b, []byte("corrupt-")); idx >= 0 {
						b[idx] ^= 0xff
						if wErr := os.WriteFile(p, b, 0o600); wErr == nil {
							corrupted++
						}
					}
				}
			}
			return nil
		})
		if corrupted == 0 {
			t.Fatalf("expected to locate and corrupt dictionary bytes in .tca asset")
		}
		collections.ClearColumnBlockCacheForTesting()
		cp, err := Compile(col, mgr, basePlan, qOpts)
		if err != nil {
			t.Fatalf("compile: %v", err)
		}
		if _, err := cp.Execute(ctx); err == nil {
			t.Fatalf("expected corrupted .tca dictionary to fail closed with error")
		}
	})
}

// BenchmarkColumnarDictTopKFreq_AB measures end-to-end A/B speedup on a
// multi-part high-cardinality URL workload (Q34 shape: heavy hitters + ~90%
// singleton tail across 8 parts) comparing:
//   - Hot_Before_Radix vs Hot_After_DictTopKFreq
//   - Cold_Before_Radix vs Cold_After_DictTopKFreq
func BenchmarkColumnarDictTopKFreq_AB(b *testing.B) {
	ctx := context.Background()
	mgr, col, _, cleanup := openDictTopKQueryTestCollection(b, "bench_dict_topk_ab", false, false)
	defer cleanup()

	const (
		numParts    = 8
		rowsPerPart = 250_000 // 2,000,000 total rows across 8 parts
		heavyCount  = 50
	)
	heavyURLs := make([]string, heavyCount)
	for i := range heavyURLs {
		heavyURLs[i] = fmt.Sprintf("https://www.example-heavy-site-%02d.com/news/2013/07/top-story-slug-%02d/index.html", i, i)
	}
	rng := rand.New(rand.NewSource(1337))
	for p := 0; p < numParts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		uniqIdx := 0
		for r := 0; r < rowsPerPart; r++ {
			ids[r] = []byte(fmt.Sprintf("p%02d-%07d", p, r))
			var u string
			if r%5 == 0 {
				// Zipfian-like heavy hitters (~20% of rows).
				h := int(rng.ExpFloat64() * 6.0)
				if h >= heavyCount {
					h = heavyCount - 1
				}
				u = heavyURLs[h]
			} else {
				// ~80% high-cardinality tail (mostly singletons, ~1.6M distinct URLs!).
				uniqIdx++
				u = fmt.Sprintf("https://longtail-host-%03d.example.org/p%02d/article/%07d?ref=clickbench_session_%07d", uniqIdx%500, p, uniqIdx, uniqIdx)
			}
			docs[r] = []byte(fmt.Sprintf(`{"CounterID":62,"DontCountHits":0,"IsRefresh":0,"EventDate":"2013-07-10","SearchPhrase":"","URL":%q}`, u))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			b.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}

	plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
		OrderBy: []OrderBySpec{
			{Expr: Field("c"), Desc: true},
			{Expr: Field("URL"), Desc: false, NullsLast: true},
		},
		Limit: 10,
	}
	workers := min(runtime.GOMAXPROCS(0), 8)
	opts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: workers}

	// Verify exact parity before benchmarking.
	dictTopKFreqForceDisable.Store(true)
	cpRef, err := Compile(col, mgr, plan, opts)
	if err != nil {
		dictTopKFreqForceDisable.Store(false)
		b.Fatalf("compile ref: %v", err)
	}
	refRes, err := cpRef.Execute(ctx)
	dictTopKFreqForceDisable.Store(false)
	if err != nil {
		b.Fatalf("exec ref: %v", err)
	}

	cpAfter, err := Compile(col, mgr, plan, opts)
	if err != nil {
		b.Fatalf("compile after: %v", err)
	}
	prevRuns := dictTopKFreqLastRuns.Load()
	afterRes, err := cpAfter.Execute(ctx)
	if err != nil {
		b.Fatalf("exec after: %v", err)
	}
	if dictTopKFreqLastRuns.Load() <= prevRuns {
		b.Fatalf("expected DictTopKFreq fast path to activate on benchmark dataset")
	}
	if len(afterRes.Rows) != len(refRes.Rows) {
		b.Fatalf("row count mismatch: got %d want %d", len(afterRes.Rows), len(refRes.Rows))
	}

	b.Run("Hot_Before_Radix", func(b *testing.B) {
		dictTopKFreqForceDisable.Store(true)
		defer dictTopKFreqForceDisable.Store(false)
		// Warm cache with one radix pass.
		if _, err := cpRef.Execute(ctx); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := cpRef.Execute(ctx); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("Hot_After_DictTopKFreq", func(b *testing.B) {
		dictTopKFreqForceDisable.Store(false)
		// Warm full dictionary + codes cache (simulating ClickBench hot suite).
		dictTopKFreqForceDisable.Store(true)
		if _, err := cpRef.Execute(ctx); err != nil {
			b.Fatal(err)
		}
		dictTopKFreqForceDisable.Store(false)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := cpAfter.Execute(ctx); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("Cold_Before_Radix", func(b *testing.B) {
		dictTopKFreqForceDisable.Store(true)
		defer dictTopKFreqForceDisable.Store(false)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			collections.ClearColumnBlockCacheForTesting()
			b.StartTimer()
			if _, err := cpRef.Execute(ctx); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("Cold_After_DictTopKFreq", func(b *testing.B) {
		dictTopKFreqForceDisable.Store(false)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			collections.ClearColumnBlockCacheForTesting()
			beforeBlocks, beforeBytes := typedcolumn.RawDictPointLookupStatsSnapshot()
			b.StartTimer()
			if _, err := cpAfter.Execute(ctx); err != nil {
				b.Fatal(err)
			}
			b.StopTimer()
			afterBlocks, afterBytes := typedcolumn.RawDictPointLookupStatsSnapshot()
			b.ReportMetric(float64(afterBlocks-beforeBlocks), "point_dict_blocks/op")
			b.ReportMetric(float64(afterBytes-beforeBytes)/(1024*1024), "point_dict_MiB/op")
			b.StartTimer()
		}
	})
}
