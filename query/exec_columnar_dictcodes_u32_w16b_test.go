package query

import (
	"context"
	"encoding/json"
	"fmt"
	"sync/atomic"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

func openW16BDictCodesFixture(t testing.TB, nRows int, withMutations bool) (*collections.CollectionManager, *collections.Collection, *collections.Collection) {
	t.Helper()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	t.Cleanup(func() {
		_ = d.Close()
		cleanup()
	})
	mgr := collections.NewCollectionManager(d)

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "w16b_row"}); err != nil {
		t.Fatalf("CreateCollection row: %v", err)
	}
	rowCol, err := mgr.OpenCollection("w16b_row")
	if err != nil {
		t.Fatalf("OpenCollection row: %v", err)
	}

	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "CounterID", "path": "CounterID", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "UserID", "path": "UserID", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "EventTime", "path": "EventTime", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "SearchPhrase", "path": "SearchPhrase", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"},
				{"name": "URL", "path": "URL", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "Title", "path": "Title", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"},
				{"name": "Referer", "path": "Referer", "value_type": "string", "dictionary": true, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "w16b_col", Options: colOpts}); err != nil {
		t.Fatalf("CreateCollection col: %v", err)
	}
	colCol, err := mgr.OpenCollection("w16b_col")
	if err != nil {
		t.Fatalf("OpenCollection col: %v", err)
	}

	phrases := []string{
		"",
		"treedb",
		"clickbench",
		"google search",
		"golang columnar",
		"пример поиска",
		"日本語クエリ",
		"alpha",
		"beta",
		"gamma",
		"delta",
		"zeta",
	}
	urls := []string{
		"https://www.google.com/search?q=treedb",
		"https://maps.google.com/place/1",
		"https://example.com/google/page",
		"https://docs.golang.org/pkg/regexp/",
		"https://news.ycombinator.com/item?id=1",
		"http://пример.рф/путь/к/странице",
		"https://www.日本語.jp/テスト",
		"https://treedb.dev/benchmarks",
	}
	titles := []string{
		"Google Search Results",
		"TreeDB Columnar Engine",
		"Go Documentation",
		"ClickBench Analytical Suite",
		"Google Maps",
		"Example Page",
	}
	referers := []string{
		"",
		"https://www.example.com/a/b",
		"http://example.com/c",
		"https://docs.golang.org/pkg/regexp/",
		"http://пример.рф/путь",
		"https://www.日本語.jp/テスト",
		"https://www.google.com/search?q=1",
	}
	counterIDs := []int64{62, 62, 62, 100, 200, 300}

	batchSize := nRows / 2
	if batchSize < 1 {
		batchSize = nRows
	}
	for start := 0; start < nRows; start += batchSize {
		end := start + batchSize
		if end > nRows {
			end = nRows
		}
		ids := make([][]byte, 0, end-start)
		docs := make([][]byte, 0, end-start)
		for i := start; i < end; i++ {
			id := []byte(fmt.Sprintf("doc-%06d", i))
			counterID := counterIDs[i%len(counterIDs)]
			userID := int64(1000 + (i % 97))
			et := fmt.Sprintf("2013-07-%02d %02d:%02d:%02d", 1+(i%28), (i/60)%24, i%60, (i*7)%60)
			url := fmt.Sprintf("%s/%d", urls[i%len(urls)], i%64)
			ref := referers[i%len(referers)]

			doc := map[string]any{
				"CounterID": counterID,
				"UserID":    userID,
				"EventTime": et,
				"URL":       url,
				"Referer":   ref,
			}
			switch i % 19 {
			case 0:
				doc["SearchPhrase"] = nil
			case 1:
				// Missing SearchPhrase
			default:
				doc["SearchPhrase"] = phrases[i%len(phrases)]
			}
			switch i % 23 {
			case 0:
				doc["Title"] = nil
			case 1:
				// Missing Title
			default:
				doc["Title"] = titles[i%len(titles)]
			}
			raw, err := json.Marshal(doc)
			if err != nil {
				t.Fatalf("marshal doc %d: %v", i, err)
			}
			ids = append(ids, id)
			docs = append(docs, raw)
		}
		if _, err := rowCol.InsertBatch(ids, docs); err != nil {
			t.Fatalf("rowCol.InsertBatch: %v", err)
		}
		if _, err := colCol.InsertBatch(ids, docs); err != nil {
			t.Fatalf("colCol.InsertBatch: %v", err)
		}
	}

	if withMutations && nRows >= 40 {
		for i := 0; i < 40; i += 4 {
			id := []byte(fmt.Sprintf("doc-%06d", i))
			if _, err := rowCol.DeleteDocument(id); err != nil {
				t.Fatalf("rowCol.DeleteDocument(%s): %v", id, err)
			}
			if _, err := colCol.DeleteDocument(id); err != nil {
				t.Fatalf("colCol.DeleteDocument(%s): %v", id, err)
			}
		}
	}

	return mgr, rowCol, colCol
}

func runW16BQueryPlan(t testing.TB, col *collections.Collection, mgr *collections.CollectionManager, plan QueryPlan, opts QueryOptions) *QueryResult {
	t.Helper()
	cp, err := Compile(col, mgr, plan, opts)
	if err != nil {
		t.Fatalf("Compile(%s): %v", col.Name(), err)
	}
	res, err := cp.Execute(context.Background())
	if err != nil {
		t.Fatalf("Execute(%s): %v", col.Name(), err)
	}
	return res
}

func TestW16B_DictCodesU32_EndToEndParity(t *testing.T) {
	defer columnarDictCodesU32ForceDisable.Store(false)

	for _, withMutations := range []bool{false, true} {
		mode := "insert_only"
		if withMutations {
			mode = "with_visible_mask"
		}
		t.Run(mode, func(t *testing.T) {
			mgr, rowCol, colCol := openW16BDictCodesFixture(t, 1200, withMutations)

			q27KeyExpr := Call("REGEXP_REPLACE", Field("Referer"), Lit(StringValue(clickBenchURLHostPattern)), Lit(StringValue(`\1`)))

			cases := []struct {
				name string
				plan QueryPlan
			}{
				{
					name: "Q05_global_count_distinct_url",
					plan: QueryPlan{
						GroupBy: &GroupBySpec{
							Aggs: []AggSpec{{Name: "d", Op: AggCountDistinct, Expr: Field("URL")}},
						},
					},
				},
				{
					name: "Q12_radix_str_groupby_sum",
					plan: QueryPlan{
						Filter: Neq(Field("SearchPhrase"), Lit(StringValue(""))),
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
							Aggs: []AggSpec{
								{Name: "c", Op: AggCountStar},
								{Name: "s", Op: AggSum, Expr: Field("CounterID")},
							},
						},
						OrderBy: []OrderBySpec{
							{Field: "c", Desc: true},
							{Field: "SearchPhrase", Desc: false},
						},
						Limit: 10,
					},
				},
				{
					name: "Q14_radix_str_prewhere",
					plan: QueryPlan{
						Filter: And(
							Eq(Field("CounterID"), Lit(Int64Value(62))),
							Neq(Field("SearchPhrase"), Lit(StringValue(""))),
						),
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
							Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
						},
						OrderBy: []OrderBySpec{
							{Field: "c", Desc: true},
							{Field: "SearchPhrase", Desc: false},
						},
						Limit: 10,
					},
				},
				{
					name: "Q16_radix_i64_str_groupby",
					plan: QueryPlan{
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{
								{Name: "UserID", Expr: Field("UserID")},
								{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
							},
							Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
						},
						OrderBy: []OrderBySpec{
							{Field: "c", Desc: true},
							{Field: "UserID", Desc: false},
							{Field: "SearchPhrase", Desc: false},
						},
						Limit: 10,
					},
				},
				{
					name: "Q18_radix_i64_extract_str_groupby",
					plan: QueryPlan{
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{
								{Name: "UserID", Expr: Field("UserID")},
								{Name: "m", Expr: Call("EXTRACT", Lit(StringValue("MINUTE")), Field("EventTime"))},
								{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
							},
							Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
						},
						OrderBy: []OrderBySpec{
							{Field: "c", Desc: true},
							{Field: "UserID", Desc: false},
							{Field: "m", Desc: false},
							{Field: "SearchPhrase", Desc: false},
						},
						Limit: 10,
					},
				},
				{
					name: "Q20_count_star_dict_like",
					plan: QueryPlan{
						Filter: Like(Field("URL"), "%google%"),
						GroupBy: &GroupBySpec{
							Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
						},
					},
				},
				{
					name: "Q21_dict_eval_lazy_like",
					plan: QueryPlan{
						Filter: Like(Field("URL"), "%google%"),
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
							Aggs: []AggSpec{
								{Name: "min_url", Op: AggMin, Expr: Field("URL")},
								{Name: "c", Op: AggCountStar},
							},
						},
						OrderBy: []OrderBySpec{
							{Field: "c", Desc: true},
							{Field: "SearchPhrase", Desc: false},
						},
						Limit: 10,
					},
				},
				{
					name: "Q22_multi_dict_like_not_like",
					plan: QueryPlan{
						Filter: And(
							And(
								Like(Field("Title"), "%Google%"),
								Not(Like(Field("URL"), "%.google.%")),
							),
							Neq(Field("SearchPhrase"), Lit(StringValue(""))),
						),
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
							Aggs: []AggSpec{
								{Name: "min_url", Op: AggMin, Expr: Field("URL")},
								{Name: "c", Op: AggCountStar},
							},
						},
						OrderBy: []OrderBySpec{
							{Field: "c", Desc: true},
							{Field: "SearchPhrase", Desc: false},
						},
						Limit: 10,
					},
				},
				{
					name: "Q25_dict_string_topn_asc",
					plan: QueryPlan{
						Filter:      Neq(Field("SearchPhrase"), Lit(StringValue(""))),
						PostProject: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
						OrderBy:     []OrderBySpec{{Field: "SearchPhrase", Desc: false}},
						Limit:       10,
					},
				},
				{
					name: "Q25_dict_string_topn_desc",
					plan: QueryPlan{
						PostProject: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
						OrderBy:     []OrderBySpec{{Field: "SearchPhrase", Desc: true}},
						Limit:       10,
					},
				},
				{
					name: "Q24_topn_like_order_by_eventtime",
					plan: QueryPlan{
						Filter: Like(Field("URL"), "%google%"),
						PostProject: []NamedExpr{
							{Name: "EventTime", Expr: Field("EventTime")},
							{Name: "URL", Expr: Field("URL")},
							{Name: "Title", Expr: Field("Title")},
						},
						OrderBy: []OrderBySpec{
							{Field: "EventTime", Desc: false},
							{Field: "URL", Desc: false},
						},
						Limit: 10,
					},
				},
				{
					name: "Q27_dict_eval_regexp_len_avg",
					plan: QueryPlan{
						Filter: Neq(Field("Referer"), Lit(StringValue(""))),
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "k", Expr: q27KeyExpr}},
							Aggs: []AggSpec{
								{Name: "avg_len", Op: AggAvg, Expr: Call("LENGTH", Field("Referer"))},
								{Name: "c", Op: AggCountStar},
							},
						},
						OrderBy: []OrderBySpec{
							{Field: "c", Desc: true},
							{Field: "k", Desc: false},
						},
						Limit: 10,
					},
				},
				{
					name: "Q33_radix_highcard_url",
					plan: QueryPlan{
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
							Aggs: []AggSpec{
								{Name: "c", Op: AggCountStar},
								{Name: "s", Op: AggSum, Expr: Field("CounterID")},
							},
						},
						OrderBy: []OrderBySpec{
							{Field: "c", Desc: true},
							{Field: "URL", Desc: false},
						},
						Limit: 10,
					},
				},
				{
					name: "Q39_multikey_case_str_i64",
					plan: QueryPlan{
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{
								{Name: "CounterID", Expr: Field("CounterID")},
								{Name: "sp", Expr: Call("CASE", Eq(Field("SearchPhrase"), Lit(StringValue(""))), Lit(StringValue("empty")), Field("SearchPhrase"))},
							},
							Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
						},
						OrderBy: []OrderBySpec{
							{Field: "c", Desc: true},
							{Field: "CounterID", Desc: false},
							{Field: "sp", Desc: false},
						},
						Limit: 10,
					},
				},
			}

			opts := QueryOptions{
				NullSemantics:            NullSemanticsSQL,
				Workers:                  4,
				OmitRowID:                true,
				SkipOrderByDocIDTieBreak: true,
			}
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					wantRow := runW16BQueryPlan(t, rowCol, mgr, tc.plan, opts)

					// A: AcceptDictCodesU32 = true (zero-copy []uint32)
					columnarDictCodesU32ForceDisable.Store(false)
					gotU32 := runW16BQueryPlan(t, colCol, mgr, tc.plan, opts)
					if gotU32.Stats.Route != RouteColumnarScan {
						t.Fatalf("%s: expected RouteColumnarScan, got %s", tc.name, gotU32.Stats.Route)
					}
					if gotU32.Stats.PrimaryDocsRead != 0 {
						t.Fatalf("%s: expected PrimaryDocsRead=0, got %d", tc.name, gotU32.Stats.PrimaryDocsRead)
					}
					assertRowsEqual(t, tc.name+"[u32_vs_row]", gotU32.Rows, wantRow.Rows)

					// B: AcceptDictCodesU32 = false (widened []int64)
					columnarDictCodesU32ForceDisable.Store(true)
					gotI64 := runW16BQueryPlan(t, colCol, mgr, tc.plan, opts)
					columnarDictCodesU32ForceDisable.Store(false)
					assertRowsEqual(t, tc.name+"[u32_vs_i64]", gotU32.Rows, gotI64.Rows)
				})
			}
		})
	}
}

func TestW16B_TopKOrderFirstDictCodesU32EarlyKeepFull(t *testing.T) {
	const nRows = topKLazyMaxSurviving + 256
	dictArena := []byte("alpha" + "beta")
	dictOffsets := []uint32{0, 5, 9}
	codesU32 := make([]uint32, nRows)
	codesI64 := make([]int64, nRows)
	for i := range codesU32 {
		codesU32[i] = 0 // "alpha" <= "beta" cutoff -> every row survives
		codesI64[i] = 0
	}

	for _, useU32 := range []bool{true, false} {
		name := "DictCodesI64"
		if useU32 {
			name = "DictCodesU32"
		}
		t.Run(name, func(t *testing.T) {
			bound := &collections.ColumnTopKBound{
				Column:   "SearchPhrase",
				IsString: true,
				Desc:     false,
			}
			bound.UpdateString("beta")
			pf := &topKOrderFirstPreFilter{
				preCols:   []string{"SearchPhrase"},
				topKBound: bound,
				isString:  true,
				desc:      false,
				nullsLast: true,
				semantics: NullSemanticsSQL,
				workers:   make([]topKOrderFirstWorkerState, 1),
			}
			var scanCount atomic.Int64
			fn := pf.makePreFilterGranuleFn(context.Background(), &scanCount, 0, nil)

			col := collections.ProjectedColumnSlice{
				Name:        "SearchPhrase",
				Kind:        collections.ProjectedColumnString,
				DictArena:   dictArena,
				DictOffsets: dictOffsets,
			}
			if useU32 {
				col.DictCodesU32 = codesU32
			} else {
				col.DictCodes = codesI64
			}
			batch := &collections.ProjectedColumnBatch{
				Rows:    nRows,
				Columns: []collections.ProjectedColumnSlice{col},
			}

			keep, err := fn(0, batch)
			if err != nil {
				t.Fatalf("preFilterGranule: %v", err)
			}
			if !keep {
				t.Fatalf("expected keep=true when surviving rows exceed topKLazyMaxSurviving")
			}
			ws := &pf.workers[0]
			if ws.valid {
				t.Fatalf("expected ws.valid=false when topKLazyMaxSurviving (%d) cutoff triggers", topKLazyMaxSurviving)
			}
			if len(ws.survivingRows) != 0 {
				t.Fatalf("expected ws.survivingRows reset to len 0 on earlyKeepFull, got %d", len(ws.survivingRows))
			}
			if cap(ws.survivingRows) > topKLazyMaxSurviving*2 {
				t.Fatalf("expected survivingRows to stop growing near %d, got cap=%d", topKLazyMaxSurviving, cap(ws.survivingRows))
			}
		})
	}
}

func BenchmarkW16B_DictCodesU32_vs_Int64(b *testing.B) {
	mgr, _, colCol := openW16BDictCodesFixture(b, 65536, false)
	defer columnarDictCodesU32ForceDisable.Store(false)

	opts := QueryOptions{
		NullSemantics:            NullSemanticsSQL,
		Workers:                  4,
		OmitRowID:                true,
		SkipOrderByDocIDTieBreak: true,
	}
	queries := []struct {
		name string
		plan QueryPlan
	}{
		{
			name: "Q05_CountDistinctURL",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Aggs: []AggSpec{{Name: "d", Op: AggCountDistinct, Expr: Field("URL")}},
				},
			},
		},
		{
			name: "Q12_GroupBySearchPhrase",
			plan: QueryPlan{
				Filter: Neq(Field("SearchPhrase"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "s", Op: AggSum, Expr: Field("CounterID")},
					},
				},
				OrderBy: []OrderBySpec{{Field: "c", Desc: true}},
				Limit:   10,
			},
		},
		{
			name: "Q16_GroupByUserIDSearchPhrase",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "UserID", Expr: Field("UserID")},
						{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
					},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{{Field: "c", Desc: true}},
				Limit:   10,
			},
		},
		{
			name: "Q20_CountStarURLLike",
			plan: QueryPlan{
				Filter: Like(Field("URL"), "%google%"),
				GroupBy: &GroupBySpec{
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
			},
		},
		{
			name: "Q25_TopNSearchPhrase",
			plan: QueryPlan{
				Filter:      Neq(Field("SearchPhrase"), Lit(StringValue(""))),
				PostProject: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
				OrderBy:     []OrderBySpec{{Field: "SearchPhrase", Desc: false}},
				Limit:       10,
			},
		},
	}

	for _, q := range queries {
		cp, err := Compile(colCol, mgr, q.plan, opts)
		if err != nil {
			b.Fatalf("Compile(%s): %v", q.name, err)
		}
		// Warm block cache once before timing.
		columnarDictCodesU32ForceDisable.Store(false)
		if _, err := cp.Execute(context.Background()); err != nil {
			b.Fatalf("warmup(%s): %v", q.name, err)
		}

		b.Run(q.name+"/DictCodesU32", func(b *testing.B) {
			columnarDictCodesU32ForceDisable.Store(false)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := cp.Execute(context.Background()); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(q.name+"/DictCodesI64", func(b *testing.B) {
			columnarDictCodesU32ForceDisable.Store(true)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := cp.Execute(context.Background()); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
