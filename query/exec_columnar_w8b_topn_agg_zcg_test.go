package query

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/zeebo/xxh3"
	treedb "treedb.dev"
	"treedb.dev/collections"
)

type w8bTestFixture struct {
	mgr       *collections.CollectionManager
	rowCol    *collections.Collection
	colCol    *collections.Collection
	hybridCol *collections.Collection
	cleanup   func()
}

func w8bExec(ctx context.Context, col *collections.Collection, mgr *collections.CollectionManager, plan QueryPlan, opts QueryOptions) (*QueryResult, *CompiledPlan, error) {
	cp, err := Compile(col, mgr, plan, opts)
	if err != nil {
		return nil, nil, err
	}
	res, err := cp.Execute(ctx)
	return res, cp, err
}

// buildW8BMultiGranuleFixture builds matched row, pure-columnar, and hybrid
// collections spanning multiple parts and multiple 8192-row granules per part
// so Top-K granule pruning, string TopKBound, ZeroCopyGranules, and dict-eval
// paths all activate deterministically.
func buildW8BMultiGranuleFixture(tb testing.TB, numParts, rowsPerPart int, withNullPart bool) *w8bTestFixture {
	tb.Helper()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: tb.TempDir()})
	if err != nil {
		tb.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	done := func() {
		_ = cleanup()
	}
	mgr := collections.NewCollectionManager(d)

	cols := []collections.ColumnStoreColumn{
		{Name: "event_time", Path: "event_time", ValueType: collections.ColumnStoreValueString, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "opt_time", Path: "opt_time", ValueType: collections.ColumnStoreValueString, Dictionary: true, Nullable: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "seq", Path: "seq", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "tie_key", Path: "tie_key", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "region", Path: "region", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "user_id", Path: "user_id", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "denom", Path: "denom", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "url", Path: "url", ValueType: collections.ColumnStoreValueString, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "referer", Path: "referer", ValueType: collections.ColumnStoreValueString, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "payload", Path: "payload", ValueType: collections.ColumnStoreValueString, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
	}

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "w8b_row"}); err != nil {
		done()
		tb.Fatalf("CreateCollection row: %v", err)
	}
	rowCol, err := mgr.OpenCollection("w8b_row")
	if err != nil {
		done()
		tb.Fatalf("OpenCollection row: %v", err)
	}

	colOpts, err := collections.NewColumnCollectionOptions(collections.EnginePresetConfig{
		DocumentFormat:      collections.DocumentFormatJSON,
		Columns:             cols,
		RetainedPayload:     collections.ColumnRetainedPayloadNonColumn,
		ProfileSupport:      collections.ColumnStoreProfileBenchmarkRelaxed,
		OmitPrimaryKeyIndex: true,
	})
	if err != nil {
		done()
		tb.Fatalf("NewColumnCollectionOptions: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "w8b_col", Options: colOpts}); err != nil {
		done()
		tb.Fatalf("CreateCollection col: %v", err)
	}
	colCol, err := mgr.OpenCollection("w8b_col")
	if err != nil {
		done()
		tb.Fatalf("OpenCollection col: %v", err)
	}

	hybOpts, err := collections.NewHybridCollectionOptions(collections.EnginePresetConfig{
		DocumentFormat: collections.DocumentFormatJSON,
		Columns:        cols,
		ProfileSupport: collections.ColumnStoreProfileBenchmarkRelaxed,
	})
	if err != nil {
		done()
		tb.Fatalf("NewHybridCollectionOptions: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "w8b_hyb", Options: hybOpts}); err != nil {
		done()
		tb.Fatalf("CreateCollection hyb: %v", err)
	}
	hybCol, err := mgr.OpenCollection("w8b_hyb")
	if err != nil {
		done()
		tb.Fatalf("OpenCollection hyb: %v", err)
	}

	// Insert parts in shuffled timestamp order so OrderByZoneColumn & TopKBound
	// have real work to reorder and prune granules/parts.
	partOrder := make([]int, numParts)
	for i := range partOrder {
		partOrder[i] = i
	}
	if numParts >= 3 {
		partOrder[0], partOrder[numParts-1] = partOrder[numParts-1], partOrder[0]
	}

	hosts := []string{
		"https://www.google.com/search?q=treedb",
		"http://news.ycombinator.com/item?id=1",
		"https://café.example.org/αβγ/page",
		"http://www.docs.treedb.dev/guide/v1",
		"https://日本語.example.jp/path/item",
		"",
	}

	globalSeq := int64(0)
	for _, p := range partOrder {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			globalSeq++
			// Monotonically increasing timestamp per granule within each part,
			// with deliberate ties (bucket of 4 rows shares identical event_time).
			granule := i / 8192
			sec := p*100000 + granule*10000 + (i%8192)/4
			day := 1 + (sec/86400)%28
			hh := (sec / 3600) % 24
			mm := (sec / 60) % 60
			ss := sec % 60
			ev := fmt.Sprintf("2013-07-%02d %02d:%02d:%02d", day, hh, mm, ss)

			var optTime any = ev
			if withNullPart && p == numParts-1 {
				optTime = nil
			} else if i%37 == 0 {
				optTime = nil
			}

			tieKey := int64((rowsPerPart - i) % 97)
			region := int64((p*17 + i) % 32)
			userID := int64((p*1000 + i%257) * 13)
			denom := int64(1)
			if p == numParts-1 && i == rowsPerPart-1 {
				denom = 0
			}
			url := hosts[(p+i)%len(hosts)]
			referer := fmt.Sprintf("%s#%d", hosts[(p*3+i)%len(hosts)], i%64)
			payload := fmt.Sprintf("p%02d-g%02d-r%05d-seq%06d", p, granule, i, globalSeq)

			doc := map[string]any{
				"event_time": ev,
				"opt_time":   optTime,
				"seq":        globalSeq,
				"tie_key":    tieKey,
				"region":     region,
				"user_id":    userID,
				"denom":      denom,
				"url":        url,
				"referer":    referer,
				"payload":    payload,
			}
			b, err := json.Marshal(doc)
			if err != nil {
				done()
				tb.Fatalf("marshal: %v", err)
			}
			ids[i] = []byte(fmt.Sprintf("doc-%02d-%06d", p, i))
			docs[i] = b
		}
		for _, c := range []*collections.Collection{rowCol, colCol, hybCol} {
			if _, err := c.InsertBatch(ids, docs); err != nil {
				done()
				tb.Fatalf("InsertBatch %s: %v", c.MetaView().Name, err)
			}
		}
	}

	return &w8bTestFixture{
		mgr:       mgr,
		rowCol:    rowCol,
		colCol:    colCol,
		hybridCol: hybCol,
		cleanup:   done,
	}
}

func w8bAssertRowsMatch(t *testing.T, label string, got, want []Row) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: row count=%d want %d", label, len(got), len(want))
	}
	for i := range want {
		if len(got[i].Values) != len(want[i].Values) {
			t.Fatalf("%s row %d: cols=%d want %d", label, i, len(got[i].Values), len(want[i].Values))
		}
		for c := range want[i].Values {
			gv := got[i].Values[c]
			wv := want[i].Values[c]
			if CompareForSort(gv, wv, NullSemanticsSQL, false, true) != 0 || gv.Kind != wv.Kind {
				t.Fatalf("%s row %d col %d (%s): got=%+v want=%+v", label, i, c, want[i].Columns[c], gv, wv)
			}
		}
	}
}

func w8bSortRowsCanon(rows []Row) {
	sort.Slice(rows, func(i, j int) bool {
		for c := range rows[i].Values {
			if cmp := CompareForSort(rows[i].Values[c], rows[j].Values[c], NullSemanticsSQL, false, true); cmp != 0 {
				return cmp < 0
			}
		}
		return false
	})
}

func TestW8B_TopN_StringAndGranulePruning_AllPaths(t *testing.T) {
	ctx := context.Background()
	// 3 parts x 25000 rows = 75,000 rows (4 granules/part = 12 granules total).
	fx := buildW8BMultiGranuleFixture(t, 3, 25000, true)
	defer fx.cleanup()

	opts := QueryOptions{
		NullSemantics:            NullSemanticsSQL,
		Workers:                  2,
		OmitRowID:                true,
		SkipOrderByDocIDTieBreak: true,
	}

	// Capture scan stats via hook to verify granule pruning actually fires.
	var lastScanStats collections.ColumnarBatchScanStats
	var hookCalls atomic.Int64
	hookFn := func(st collections.ColumnarBatchScanStats) {
		lastScanStats = st
		hookCalls.Add(1)
	}
	prev := columnarPreFilterStatsHook.Swap(&hookFn)
	defer columnarPreFilterStatsHook.Store(prev)

	// 1. execColumnarLateTopN: multi-column projection with string ORDER BY ASC/DESC,
	// ties + secondary tie_key + OFFSET + Phase-2 FetchProjectedColumnRows exactness.
	for _, tc := range []struct {
		name      string
		orderBy   []OrderBySpec
		filter    *Expr
		limit     int
		offset    int
		wantPrune bool
	}{
		{
			name: "late_topn_str_asc_ties_offset",
			orderBy: []OrderBySpec{
				{Field: "event_time", Desc: false},
				{Field: "tie_key", Desc: false},
				{Field: "seq", Desc: false},
			},
			limit:     15,
			offset:    5,
			wantPrune: true,
		},
		{
			name: "late_topn_str_desc_ties",
			orderBy: []OrderBySpec{
				{Field: "event_time", Desc: true},
				{Field: "tie_key", Desc: true},
				{Field: "seq", Desc: true},
			},
			limit:     12,
			offset:    3,
			wantPrune: true,
		},
		{
			name: "late_topn_str_nulls_first_asc",
			orderBy: []OrderBySpec{
				{Field: "opt_time", Desc: false, NullsLast: false},
				{Field: "seq", Desc: false},
			},
			limit:     20,
			offset:    0,
			wantPrune: false, // NULLS FIRST keeps null granules
		},
		{
			name: "late_topn_str_nulls_last_asc",
			orderBy: []OrderBySpec{
				{Field: "opt_time", Desc: false, NullsLast: true},
				{Field: "seq", Desc: false},
			},
			limit:     15,
			offset:    0,
			wantPrune: true,
		},
		{
			name: "late_topn_str_with_prewhere_and_granule_prune",
			orderBy: []OrderBySpec{
				{Field: "event_time", Desc: false},
				{Field: "seq", Desc: false},
			},
			filter:    And(Like(Field("url"), "%google%"), Eq(Field("region"), Lit(Int64Value(3)))),
			limit:     10,
			offset:    2,
			wantPrune: true,
		},
		{
			name: "late_topn_int_asc_granule_prune",
			orderBy: []OrderBySpec{
				{Field: "seq", Desc: false},
			},
			limit:     10,
			offset:    0,
			wantPrune: true,
		},
		{
			name: "late_topn_int_desc_granule_prune",
			orderBy: []OrderBySpec{
				{Field: "seq", Desc: true},
			},
			limit:     10,
			offset:    4,
			wantPrune: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan := QueryPlan{
				PostProject: []NamedExpr{
					{Name: "event_time", Expr: Field("event_time")},
					{Name: "opt_time", Expr: Field("opt_time")},
					{Name: "seq", Expr: Field("seq")},
					{Name: "tie_key", Expr: Field("tie_key")},
					{Name: "payload", Expr: Field("payload")},
				},
				Filter:  tc.filter,
				OrderBy: tc.orderBy,
				Limit:   tc.limit,
				Offset:  tc.offset,
			}
			rowRes, _, err := w8bExec(ctx, fx.rowCol, fx.mgr, plan, opts)
			if err != nil {
				t.Fatalf("row Execute: %v", err)
			}
			lastScanStats = collections.ColumnarBatchScanStats{}
			colRes, cp, err := w8bExec(ctx, fx.colCol, fx.mgr, plan, opts)
			if err != nil {
				t.Fatalf("col Execute: %v", err)
			}
			if cp.colTopN == nil {
				t.Fatalf("expected 2-phase columnar late Top-N plan, notes=%v", cp.Explain().Notes)
			}
			w8bAssertRowsMatch(t, tc.name, colRes.Rows, rowRes.Rows)
			if tc.wantPrune && lastScanStats.GranulesPruned == 0 {
				t.Fatalf("%s: expected GranulesPruned > 0, got scanStats=%+v colStats=%+v", tc.name, lastScanStats, colRes.Stats)
			}
		})
	}

	// 2. tryExecColumnarDictStringTopK: single string column Top-K with ASC/DESC + NULLS FIRST/LAST + OFFSET.
	for _, tc := range []struct {
		name      string
		col       string
		desc      bool
		nullsLast bool
		offset    int
		limit     int
		wantPrune bool
	}{
		{"dict_str_topk_asc", "event_time", false, true, 5, 10, true},
		{"dict_str_topk_desc", "event_time", true, true, 0, 10, true},
		{"dict_str_topk_nulls_first", "opt_time", false, false, 0, 20, false},
		{"dict_str_topk_nulls_last", "opt_time", true, true, 3, 15, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan := QueryPlan{
				PostProject: []NamedExpr{{Name: tc.col, Expr: Field(tc.col)}},
				OrderBy:     []OrderBySpec{{Field: tc.col, Desc: tc.desc, NullsLast: tc.nullsLast}},
				Offset:      tc.offset,
				Limit:       tc.limit,
			}
			rowRes, _, err := w8bExec(ctx, fx.rowCol, fx.mgr, plan, opts)
			if err != nil {
				t.Fatalf("row Execute: %v", err)
			}
			lastScanStats = collections.ColumnarBatchScanStats{}
			colRes, _, err := w8bExec(ctx, fx.colCol, fx.mgr, plan, opts)
			if err != nil {
				t.Fatalf("col Execute: %v", err)
			}
			w8bAssertRowsMatch(t, tc.name, colRes.Rows, rowRes.Rows)
			if tc.wantPrune && lastScanStats.GranulesPruned == 0 {
				t.Fatalf("%s: expected GranulesPruned > 0, got scanStats=%+v stats=%+v", tc.name, lastScanStats, colRes.Stats)
			}
		})
	}

	// 3. execColumnarRows Top-N (all projected cols referenced by OrderBy, so colTopN is nil
	// and execColumnarRows handles TopKBound + EnableTopKGranulePruning).
	t.Run("exec_columnar_rows_str_topk_granule_prune", func(t *testing.T) {
		plan := QueryPlan{
			PostProject: []NamedExpr{
				{Name: "event_time", Expr: Field("event_time")},
				{Name: "seq", Expr: Field("seq")},
			},
			OrderBy: []OrderBySpec{
				{Field: "event_time", Desc: false},
				{Field: "seq", Desc: false},
			},
			Limit:  10,
			Offset: 2,
		}
		rowRes, _, err := w8bExec(ctx, fx.rowCol, fx.mgr, plan, opts)
		if err != nil {
			t.Fatalf("row Execute: %v", err)
		}
		lastScanStats = collections.ColumnarBatchScanStats{}
		colRes, cp, err := w8bExec(ctx, fx.colCol, fx.mgr, plan, opts)
		if err != nil {
			t.Fatalf("col Execute: %v", err)
		}
		if cp.colTopN != nil {
			t.Fatalf("expected execColumnarRows path (colTopN == nil)")
		}
		w8bAssertRowsMatch(t, "execColumnarRows_str_topk", colRes.Rows, rowRes.Rows)
		if lastScanStats.GranulesPruned == 0 {
			t.Fatalf("expected GranulesPruned > 0 on execColumnarRows string Top-K, got scanStats=%+v stats=%+v", lastScanStats, colRes.Stats)
		}
	})

	// 4. execLateMaterializedTopNColumnar (SELECT * on hybrid collection with ORDER BY string LIMIT K).
	t.Run("exec_late_mat_topn_columnar_str_part_prune", func(t *testing.T) {
		plan := QueryPlan{
			OrderBy: []OrderBySpec{
				{Field: "event_time", Desc: false},
				{Field: "seq", Desc: false},
			},
			Limit: 10,
		}
		rowRes, _, err := w8bExec(ctx, fx.rowCol, fx.mgr, plan, opts)
		if err != nil {
			t.Fatalf("row Execute: %v", err)
		}
		hybRes, _, err := w8bExec(ctx, fx.hybridCol, fx.mgr, plan, opts)
		if err != nil {
			t.Fatalf("hybrid Execute: %v", err)
		}
		if len(hybRes.Rows) != len(rowRes.Rows) {
			t.Fatalf("hybrid len=%d want %d", len(hybRes.Rows), len(rowRes.Rows))
		}
		for i := range rowRes.Rows {
			if hybRes.Rows[i].Values[0].Kind != rowRes.Rows[i].Values[0].Kind {
				t.Fatalf("row %d kind mismatch", i)
			}
		}
		if hybRes.Stats.PartsPruned == 0 {
			t.Fatalf("expected PartsPruned > 0 in execLateMaterializedTopNColumnar, got stats=%+v", hybRes.Stats)
		}
	})

	// 5. Fallible filter MUST NOT be pruned away (division by zero on last row must still fail!).
	t.Run("fallible_filter_preserves_error", func(t *testing.T) {
		plan := QueryPlan{
			PostProject: []NamedExpr{
				{Name: "event_time", Expr: Field("event_time")},
				{Name: "payload", Expr: Field("payload")},
			},
			Filter:  Eq(Call("MOD", Lit(Int64Value(1)), Field("denom")), Lit(Int64Value(0))),
			OrderBy: []OrderBySpec{{Field: "event_time", Desc: false}},
			Limit:   5,
		}
		_, _, err := w8bExec(ctx, fx.colCol, fx.mgr, plan, opts)
		if err == nil {
			t.Fatalf("expected division-by-zero error with fallible filter, got nil")
		}
	})
}

func TestW8B_ZeroCopyGranules_AllQueryPathsParityAndSafety(t *testing.T) {
	ctx := context.Background()
	// 2 parts x 18000 rows = 36,000 rows (3 granules/part = 6 granules total).
	fx := buildW8BMultiGranuleFixture(t, 2, 18000, false)
	defer fx.cleanup()

	opts := QueryOptions{
		NullSemantics:            NullSemanticsSQL,
		Workers:                  2,
		OmitRowID:                true,
		SkipOrderByDocIDTieBreak: true,
	}

	plans := []struct {
		name    string
		plan    QueryPlan
		ordered bool
	}{
		{
			name: "radix_int64_groupby",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "region", Expr: Field("region")}},
					Aggs: []AggSpec{
						{Name: "cnt", Op: AggCountStar},
						{Name: "sum_seq", Op: AggSum, Expr: Field("seq")},
						{Name: "min_tie", Op: AggMin, Expr: Field("tie_key")},
					},
				},
			},
		},
		{
			name: "radix_int64_pair_groupby",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "region", Expr: Field("region")},
						{Name: "tie_key", Expr: Field("tie_key")},
					},
					Aggs: []AggSpec{
						{Name: "cnt", Op: AggCountStar},
						{Name: "sum_user", Op: AggSum, Expr: Field("user_id")},
					},
				},
			},
		},
		{
			name: "radix_string_dict_preagg_parity",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "url", Expr: Field("url")}},
					Aggs: []AggSpec{
						{Name: "cnt", Op: AggCountStar},
						{Name: "sum_seq", Op: AggSum, Expr: Field("seq")},
					},
				},
			},
		},
		{
			name: "global_int64_count_distinct",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("user_id")}},
				},
			},
		},
		{
			name: "pair_hash_int64_count_distinct",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "region", Expr: Field("region")}},
					Aggs: []AggSpec{
						{Name: "u", Op: AggCountDistinct, Expr: Field("user_id")},
						{Name: "cnt", Op: AggCountStar},
					},
				},
			},
		},
		{
			name: "pair_hash_dict_string_count_distinct_multigranule",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "url", Expr: Field("url")}},
					Aggs: []AggSpec{
						{Name: "u", Op: AggCountDistinct, Expr: Field("user_id")},
						{Name: "cnt", Op: AggCountStar},
					},
				},
			},
		},
		{
			name: "pair_hash_multikey_count_distinct",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "region", Expr: Field("region")},
						{Name: "url", Expr: Field("url")},
					},
					Aggs: []AggSpec{
						{Name: "u", Op: AggCountDistinct, Expr: Field("user_id")},
					},
				},
			},
		},
		{
			name: "columnar_groupby_non_dict_eval_expr_key",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "r2", Expr: Bin(OpMod, Field("region"), Lit(Int64Value(7)))}},
					Aggs: []AggSpec{
						{Name: "cnt", Op: AggCountStar},
						{Name: "max_payload", Op: AggMax, Expr: Field("payload")},
					},
				},
			},
		},
		{
			name: "dict_eval_q27_int64_key_avg_len",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "region", Expr: Field("region")}},
					Aggs: []AggSpec{
						{Name: "avg_len", Op: AggAvg, Expr: Call("length", Field("url"))},
						{Name: "cnt", Op: AggCountStar},
					},
				},
			},
		},
		{
			name: "dict_eval_q28_regexp_host_avg_len_min",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "host", Expr: Call("regexp_replace", Field("referer"), Lit(StringValue(clickBenchURLHostPattern)), Lit(StringValue(`\1`)))},
					},
					Aggs: []AggSpec{
						{Name: "avg_len", Op: AggAvg, Expr: Call("length", Field("referer"))},
						{Name: "cnt", Op: AggCountStar},
						{Name: "min_ref", Op: AggMin, Expr: Field("referer")},
					},
				},
			},
		},
		{
			name: "simple_non_topn_scan_with_int_filter",
			plan: QueryPlan{
				PostProject: []NamedExpr{
					{Name: "seq", Expr: Field("seq")},
					{Name: "url", Expr: Field("url")},
				},
				Filter: Eq(Field("region"), Lit(Int64Value(5))),
			},
		},
	}

	// Run each query TWICE on colCol: pass 1 warms the column block cache; pass 2
	// executes directly on cached ZeroCopyGranules / DictRuneLens.
	for _, tc := range plans {
		t.Run(tc.name, func(t *testing.T) {
			rowRes, _, err := w8bExec(ctx, fx.rowCol, fx.mgr, tc.plan, opts)
			if err != nil {
				t.Fatalf("row Execute: %v", err)
			}
			if !tc.ordered {
				w8bSortRowsCanon(rowRes.Rows)
			}
			for pass := 0; pass < 2; pass++ {
				colRes, _, err := w8bExec(ctx, fx.colCol, fx.mgr, tc.plan, opts)
				if err != nil {
					t.Fatalf("col Execute pass %d: %v", pass, err)
				}
				if !tc.ordered {
					w8bSortRowsCanon(colRes.Rows)
				}
				w8bAssertRowsMatch(t, fmt.Sprintf("%s/pass=%d", tc.name, pass), colRes.Rows, rowRes.Rows)

				// Mutate returned byte slices to prove no ZeroCopyGranules cache aliasing!
				if pass == 0 {
					for i := range colRes.Rows {
						for j := range colRes.Rows[i].Values {
							if colRes.Rows[i].Values[j].Kind == KindString && len(colRes.Rows[i].Values[j].Bytes) > 0 {
								colRes.Rows[i].Values[j].Bytes[0] ^= 0xFF
							}
						}
					}
				}
			}
		})
	}

	// Also verify tight-mem global int64 COUNT(DISTINCT) with ZeroCopyGranules.
	t.Run("global_int64_count_distinct_tight_mem", func(t *testing.T) {
		plan := QueryPlan{
			GroupBy: &GroupBySpec{
				Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("user_id")}},
			},
		}
		tightOpts := opts
		tightOpts.MaxMemoryBytes = 256 << 10
		rowRes, _, err := w8bExec(ctx, fx.rowCol, fx.mgr, plan, opts)
		if err != nil {
			t.Fatalf("row Execute: %v", err)
		}
		colRes, _, err := w8bExec(ctx, fx.colCol, fx.mgr, plan, tightOpts)
		if err != nil {
			t.Fatalf("col Execute tight: %v", err)
		}
		w8bAssertRowsMatch(t, "tight_global_distinct", colRes.Rows, rowRes.Rows)
	})
}

func TestW8B_GroupTablePoolingAndBudgetSafety(t *testing.T) {
	t.Run("bytesKeyTypedGroupTable_pool_reuse_and_budget", func(t *testing.T) {
		// Warm pool with a medium table (~200 KiB).
		big := acquireBytesKeyTypedGroupTable(4096, 2, 0)
		for i := 0; i < 2000; i++ {
			k := []byte("host-key-" + strconv.Itoa(i))
			_, _, ok := big.findOrInsertBytes(k, xxh3.Hash(k))
			if !ok {
				t.Fatalf("insert failed at %d", i)
			}
		}
		bigBytes := big.approxBytes()
		releaseBytesKeyTypedGroupTable(big)

		// Tight budget caller MUST NOT receive the oversized pooled table.
		tight := acquireBytesKeyTypedGroupTable(64, 1, 2048)
		if tight.approxBytes() >= bigBytes {
			t.Fatalf("tight caller received oversized pooled table: got %d bytes (big=%d)", tight.approxBytes(), bigBytes)
		}
		releaseBytesKeyTypedGroupTable(tight)

		// Unconstrained caller cleanly reuses pooled table with reset state.
		reused := acquireBytesKeyTypedGroupTable(64, 2, 0)
		if len(reused.keyHashes) != 0 || len(reused.keyArena) != 0 || len(reused.aggs) != 0 {
			t.Fatalf("reused table not reset: keys=%d arena=%d aggs=%d", len(reused.keyHashes), len(reused.keyArena), len(reused.aggs))
		}
		releaseBytesKeyTypedGroupTable(reused)

		// Oversized table (> maxPooledBytesKeyTableBytes) is dropped cleanly.
		huge := &bytesKeyTypedGroupTable{
			tags:     make([]uint8, 64),
			slotIdx:  make([]int32, 64),
			keyArena: make([]byte, maxPooledBytesKeyTableBytes+1024),
		}
		releaseBytesKeyTypedGroupTable(huge)
	})

	t.Run("arenaGroupTable_pool_reuse_ensureAggExtra_and_budget", func(t *testing.T) {
		specs := []compiledAggSpec{
			{op: AggCountStar},
			{op: AggMin},
			{op: AggMax},
		}
		var emptyPool sync.Pool
		fresh, err := newArenaGroupTableWithPool(1, specs, NullSemanticsSQL, NewByteArena(0), NewValueArena(0), 0, nil, &emptyPool)
		if err != nil {
			t.Fatalf("newArenaGroupTable: %v", err)
		}
		if cap(fresh.entries) == 0 || cap(fresh.aggs) == 0 || cap(fresh.aggExtras) == 0 {
			t.Fatalf("expected pre-sized entries/aggs/aggExtras, got caps=%d/%d/%d", cap(fresh.entries), cap(fresh.aggs), cap(fresh.aggExtras))
		}
		fresh.releaseMemoryToPool(&emptyPool)

		// Scalar-only queries can leave reusable buffers with no aggregate extras.
		// Seed the pool on demand so reuse also works when the runtime drops pooled buffers.
		capacity := groupTableInitialCap * groupTableLoadNum / groupTableLoadDen
		scalarPool := sync.Pool{New: func() any {
			return &arenaGroupTableBufs{
				buckets: make([]groupBucket, groupTableInitialCap),
				entries: make([]groupEntry, 0, capacity),
				aggs:    make([]aggState, 0, 2*capacity),
			}
		}}
		tbl, err := newArenaGroupTableWithPool(1, specs, NullSemanticsSQL, NewByteArena(0), NewValueArena(0), 0, nil, &scalarPool)
		if err != nil {
			t.Fatalf("newArenaGroupTable with scalar buffers: %v", err)
		}
		if len(tbl.entries) != 0 || len(tbl.aggs) != 0 || cap(tbl.aggExtras) != 0 {
			t.Fatalf("expected empty reused scalar buffers, got entries=%d aggs=%d extras cap=%d", len(tbl.entries), len(tbl.aggs), cap(tbl.aggExtras))
		}
		for i := 0; i < 1500; i++ {
			k := []Value{StringValue(fmt.Sprintf("k-%05d", i))}
			idx, err := tbl.findOrCreateGroup(k)
			if err != nil {
				t.Fatalf("findOrCreateGroup %d: %v", i, err)
			}
			base := idx * len(specs)
			tbl.aggs[base].count++
			if err := tbl.updateAggState(&tbl.aggs[base+1], StringValue(fmt.Sprintf("val-%05d", i))); err != nil {
				t.Fatalf("updateAggState min: %v", err)
			}
			if err := tbl.updateAggState(&tbl.aggs[base+2], StringValue(fmt.Sprintf("val-%05d", i))); err != nil {
				t.Fatalf("updateAggState max: %v", err)
			}
		}
		if len(tbl.aggExtras) != 3000 {
			t.Fatalf("aggExtras len=%d want 3000", len(tbl.aggExtras))
		}
		tbl.releaseMemoryToPool(&scalarPool)

		// Tight-budget caller must succeed with small table and fail cleanly when exceeded.
		ba2 := NewByteArena(8192)
		va2 := NewValueArena(8192)
		tightTbl, err := newArenaGroupTableWithPool(1, specs, NullSemanticsSQL, ba2, va2, 8192, nil, &scalarPool)
		if err != nil {
			t.Fatalf("tight newArenaGroupTable unexpectedly failed (oversized pooled buffer leak?): %v", err)
		}
		if len(tightTbl.buckets) != groupTableInitialCap {
			t.Fatalf("tight table got %d buckets, want %d", len(tightTbl.buckets), groupTableInitialCap)
		}
		hitLimit := false
		for i := 0; i < 500; i++ {
			idx, err := tightTbl.findOrCreateGroup([]Value{StringValue(fmt.Sprintf("tight-key-%05d", i))})
			if err != nil {
				if errors.Is(err, ErrMemoryLimitExceeded) {
					hitLimit = true
					break
				}
				t.Fatalf("unexpected error: %v", err)
			}
			if err := tightTbl.updateAggState(&tightTbl.aggs[idx*len(specs)+1], StringValue("v")); err != nil {
				if errors.Is(err, ErrMemoryLimitExceeded) {
					hitLimit = true
					break
				}
				t.Fatalf("unexpected agg error: %v", err)
			}
		}
		if !hitLimit {
			t.Fatalf("expected ErrMemoryLimitExceeded under 8192B budget")
		}
		tightTbl.releaseMemoryToPool(&scalarPool)
	})

	t.Run("arenaGroupTable_many_aggs_bounded_prealloc_and_accounting", func(t *testing.T) {
		const budget = int64(256 << 10)
		manySpecs := make([]compiledAggSpec, 1000)
		for i := range manySpecs {
			if i%2 == 0 {
				manySpecs[i] = compiledAggSpec{op: AggSum}
			} else {
				manySpecs[i] = compiledAggSpec{op: AggMin}
			}
		}
		var shared atomic.Int64
		ba := NewByteArena(budget)
		va := NewValueArena(budget)
		tbl, err := newArenaGroupTable(1, manySpecs, NullSemanticsSQL, ba, va, budget, &shared)
		if err != nil {
			t.Fatalf("newArenaGroupTable(1000 aggs, 256KiB): %v", err)
		}
		defer tbl.releaseMemory()
		backingBytes := int64(len(tbl.buckets))*groupBucketSize +
			int64(cap(tbl.entries))*groupEntrySize +
			int64(cap(tbl.aggs))*aggStateSize +
			int64(cap(tbl.aggExtras))*aggExtraSize
		if backingBytes > budget {
			t.Fatalf("eager preallocation exceeded budget: backingBytes=%d > budget=%d", backingBytes, budget)
		}
		if tbl.memoryUsed() < backingBytes {
			t.Fatalf("reserved capacity not accounted: memoryUsed=%d < backingBytes=%d", tbl.memoryUsed(), backingBytes)
		}
		if shared.Load() < backingBytes {
			t.Fatalf("sharedMem did not account for reserved capacity: shared=%d < backingBytes=%d", shared.Load(), backingBytes)
		}
		hitLimit := false
		for i := 0; i < 64; i++ {
			idx, err := tbl.findOrCreateGroup([]Value{Int64Value(int64(i))})
			if err != nil {
				if errors.Is(err, ErrMemoryLimitExceeded) {
					hitLimit = true
					break
				}
				t.Fatalf("unexpected findOrCreateGroup error: %v", err)
			}
			for ai := range manySpecs {
				if manySpecs[ai].op == AggMin {
					if err := tbl.updateAggState(&tbl.aggs[idx*len(manySpecs)+ai], Int64Value(int64(i))); err != nil {
						if errors.Is(err, ErrMemoryLimitExceeded) {
							hitLimit = true
							break
						}
						t.Fatalf("unexpected updateAggState error: %v", err)
					}
				}
			}
			if hitLimit {
				break
			}
		}
		if !hitLimit {
			t.Fatalf("expected ErrMemoryLimitExceeded with 1000 aggs under 256KiB budget")
		}
	})

	t.Run("sameDictLocalGroupTable_bounded_acquire_and_presize", func(t *testing.T) {
		big := acquireSameDictLocalGroupTableBounded(4096, 3, true, 0)
		if cap(big.keyHashes) == 0 || cap(big.aggs) == 0 || cap(big.minMaxCodes) == 0 || cap(big.minMaxPrefix) == 0 {
			t.Fatalf("expected pre-sized sameDictLocalGroupTable slices")
		}
		bigBytes := big.approxBytes()
		releaseSameDictLocalGroupTable(big)

		tight := acquireSameDictLocalGroupTableBounded(64, 3, true, 4096)
		if tight.approxBytes() >= bigBytes {
			t.Fatalf("tight sameDictLocalGroupTable received oversized pooled table: %d >= %d", tight.approxBytes(), bigBytes)
		}
		releaseSameDictLocalGroupTable(tight)
	})
}

func BenchmarkW8B_TopN_StringGranulePrune_AB(b *testing.B) {
	ctx := context.Background()
	// 4 parts x 32768 rows = 131,072 rows (16 granules).
	fx := buildW8BMultiGranuleFixture(b, 4, 32768, false)
	defer fx.cleanup()

	opts := QueryOptions{
		NullSemantics:            NullSemanticsSQL,
		Workers:                  2,
		OmitRowID:                true,
		SkipOrderByDocIDTieBreak: true,
	}
	plan := QueryPlan{
		PostProject: []NamedExpr{
			{Name: "event_time", Expr: Field("event_time")},
			{Name: "seq", Expr: Field("seq")},
			{Name: "payload", Expr: Field("payload")},
		},
		OrderBy: []OrderBySpec{
			{Field: "event_time", Desc: false},
			{Field: "seq", Desc: false},
		},
		Limit: 10,
	}

	// Warm block cache.
	if _, _, err := w8bExec(ctx, fx.colCol, fx.mgr, plan, opts); err != nil {
		b.Fatalf("warmup: %v", err)
	}

	b.Run("GranulePrune_StringTopKBound_ON", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, _, err := w8bExec(ctx, fx.colCol, fx.mgr, plan, opts)
			if err != nil || len(res.Rows) != 10 {
				b.Fatalf("Execute: len=%d err=%v", len(res.Rows), err)
			}
		}
	})

	// Baseline: Disable granule Top-K pruning by requesting DocID tie-break (IncludeDocIDs=true).
	noGranuleOpts := opts
	noGranuleOpts.SkipOrderByDocIDTieBreak = false
	b.Run("GranulePrune_OFF_Baseline", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, _, err := w8bExec(ctx, fx.colCol, fx.mgr, plan, noGranuleOpts)
			if err != nil || len(res.Rows) != 10 {
				b.Fatalf("Execute baseline: len=%d err=%v", len(res.Rows), err)
			}
		}
	})
}

func BenchmarkW8B_ZeroCopyGranules_QueryScan_AB(b *testing.B) {
	ctx := context.Background()
	fx := buildW8BMultiGranuleFixture(b, 4, 32768, false)
	defer fx.cleanup()

	cols := []string{"region", "user_id", "seq"}
	// Warm block cache.
	if _, err := fx.colCol.ScanProjectedColumnsParallel(ctx, cols, collections.ColumnarBatchScanOptions{
		Workers:                       2,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
	}, func(_ int, _ *collections.ProjectedColumnBatch) error { return nil }); err != nil {
		b.Fatalf("warmup: %v", err)
	}

	for _, zc := range []bool{false, true} {
		name := "ZeroCopyGranules=false"
		if zc {
			name = "ZeroCopyGranules=true"
		}
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				var sum atomic.Int64
				_, err := fx.colCol.ScanProjectedColumnsParallel(ctx, cols, collections.ColumnarBatchScanOptions{
					Workers:                       2,
					SkipStringDictMaterialization: true,
					SkipDictBytesMaterialization:  true,
					ZeroCopyGranules:              zc,
				}, func(_ int, batch *collections.ProjectedColumnBatch) error {
					var s int64
					rVals := batch.Columns[0].Int64s
					uVals := batch.Columns[1].Int64s
					qVals := batch.Columns[2].Int64s
					for r := 0; r < batch.Rows; r++ {
						s += rVals[r] ^ uVals[r] ^ qVals[r]
					}
					sum.Add(s)
					return nil
				})
				if err != nil {
					b.Fatalf("scan: %v", err)
				}
			}
		})
	}
}

func BenchmarkW8B_GroupTablePooling_AB(b *testing.B) {
	const numKeys = 16384
	keys := make([][]byte, numKeys)
	hashes := make([]uint64, numKeys)
	vals := make([]Value, numKeys)
	for i := 0; i < numKeys; i++ {
		s := fmt.Sprintf("host-%05d.example.org", i)
		keys[i] = []byte(s)
		hashes[i] = xxh3.Hash(keys[i])
		vals[i] = StringBytesValue(keys[i])
	}

	b.Run("bytesKeyTypedGroupTable/UnpooledColdCap64", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			t := &bytesKeyTypedGroupTable{
				tags:    make([]uint8, 64),
				slotIdx: make([]int32, 64),
				numAggs: 2,
				limit:   (64 * 7) / 10,
			}
			for j := 0; j < numKeys; j++ {
				_, _, _ = t.findOrInsertBytes(keys[j], hashes[j])
			}
		}
	})

	b.Run("bytesKeyTypedGroupTable/PooledPreSized", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			t := acquireBytesKeyTypedGroupTable(numKeys*2, 2, 0)
			for j := 0; j < numKeys; j++ {
				_, _, _ = t.findOrInsertBytes(keys[j], hashes[j])
			}
			releaseBytesKeyTypedGroupTable(t)
		}
	})

	specs := []compiledAggSpec{{op: AggCountStar}, {op: AggMin}}
	b.Run("arenaGroupTable_with_aggExtra/UnpooledColdCap64", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			ba := NewByteArena(0)
			va := NewValueArena(0)
			t := &arenaGroupTable{
				semantics: NullSemanticsSQL,
				keyCount:  1,
				aggSpecs:  specs,
				buckets:   make([]groupBucket, 64),
				byteArena: ba,
				valArena:  va,
			}
			var kBuf [1]Value
			for j := 0; j < numKeys; j++ {
				kBuf[0] = vals[j]
				idx, err := t.findOrCreateGroupWithHash(hashes[j], kBuf[:])
				if err != nil {
					b.Fatal(err)
				}
				if err := t.updateAggState(&t.aggs[idx*2+1], vals[j]); err != nil {
					b.Fatal(err)
				}
			}
		}
	})

	b.Run("arenaGroupTable_with_aggExtra/PooledPreSized", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			ba := NewByteArena(0)
			va := NewValueArena(0)
			t, err := newArenaGroupTable(1, specs, NullSemanticsSQL, ba, va, 0, nil)
			if err != nil {
				b.Fatal(err)
			}
			var kBuf [1]Value
			for j := 0; j < numKeys; j++ {
				kBuf[0] = vals[j]
				idx, err := t.findOrCreateGroupWithHash(hashes[j], kBuf[:])
				if err != nil {
					b.Fatal(err)
				}
				if err := t.updateAggState(&t.aggs[idx*2+1], vals[j]); err != nil {
					b.Fatal(err)
				}
			}
			t.releaseMemory()
		}
	})

	b.Run("sameDictLocalGroupTable/UnpooledColdCap64", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			t := &sameDictLocalGroupTable{
				tags:      make([]uint8, 64),
				slotIdx:   make([]int32, 64),
				numAggs:   3,
				hasStrExt: true,
				limit:     (64 * 7) / 10,
			}
			for j := 0; j < numKeys; j++ {
				_, _, _ = t.findOrInsertBytes(keys[j], hashes[j], nil)
			}
		}
	})

	b.Run("sameDictLocalGroupTable/PooledPreSized", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			t := acquireSameDictLocalGroupTableBounded(numKeys*2, 3, true, 0)
			for j := 0; j < numKeys; j++ {
				_, _, _ = t.findOrInsertBytes(keys[j], hashes[j], nil)
			}
			releaseSameDictLocalGroupTable(t)
		}
	})
}
