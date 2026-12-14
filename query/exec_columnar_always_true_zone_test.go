package query

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"sync/atomic"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

func buildAlwaysTrueZoneQueryCollection(tb testing.TB, parts int, rowsPerPart int, sorted bool) (*collections.Collection, func()) {
	tb.Helper()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: tb.TempDir()})
	if err != nil {
		tb.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	sortKeyJSON := ""
	if sorted {
		sortKeyJSON = `,
			"sort_key": [
				{"column": "CounterID"},
				{"column": "EventDate"},
				{"column": "EventTime"}
			]`
	}
	cfgJSON := fmt.Sprintf(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "CounterID", "path": "CounterID", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "EventDate", "path": "EventDate", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "EventTime", "path": "EventTime", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "DontCountHits", "path": "DontCountHits", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "IsRefresh", "path": "IsRefresh", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "TraficSourceID", "path": "TraficSourceID", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "ClientIP", "path": "ClientIP", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "UserID", "path": "UserID", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "ResolutionWidth", "path": "ResolutionWidth", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "URL", "path": "URL", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "OptInt", "path": "OptInt", "value_type": "int64", "nullable": true, "owner": "typed_column_part"}
			]%s
		}
	}`, sortKeyJSON)
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(cfgJSON), &colOpts); err != nil {
		_ = d.Close()
		cleanup()
		tb.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "hits", Options: colOpts}); err != nil {
		_ = d.Close()
		cleanup()
		tb.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("hits")
	if err != nil {
		_ = d.Close()
		cleanup()
		tb.Fatalf("OpenCollection: %v", err)
	}

	for p := 0; p < parts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			ids[i] = []byte(fmt.Sprintf("p%02d-r%06d", p, i))
			var (
				cid     int64
				dt      string
				dch     int64
				ref     int64
				traf    int64
				url     string
				optJSON string
			)
			switch {
			case p == 0:
				// Completely pruned part (CounterID != 62).
				cid = 10
				dt = "2013-07-10"
				dch = 0
				ref = 0
				traf = -1
				url = fmt.Sprintf("https://example.org/p0/%d", i%32)
				optJSON = "1"
			case p == 1:
				// Boundary straddling part (mixed CounterID, EventDate, DontCountHits, IsRefresh, URL='', OptInt=null).
				if i%3 == 0 {
					cid = 61
				} else {
					cid = 62
				}
				if i%4 == 0 {
					dt = "2013-06-30"
				} else if i%4 == 1 {
					dt = "2013-08-01"
				} else {
					dt = "2013-07-02"
				}
				dch = int64(i % 2)
				ref = int64((i / 2) % 2)
				if i%5 == 0 {
					traf = 6
				} else if i%5 == 1 {
					traf = -1
				} else {
					traf = 3
				}
				if i%7 == 0 {
					url = ""
				} else if i%11 == 0 {
					url = fmt.Sprintf("https://google.com/search?q=%d", i%64)
				} else {
					url = fmt.Sprintf("https://example.org/p1/%d", i%64)
				}
				if i%6 == 0 {
					optJSON = "null"
				} else {
					optJSON = fmt.Sprintf("%d", i%4)
				}
			default:
				// Interior sorted part: CounterID=62, EventDate strictly inside July 2013,
				// DontCountHits=0, IsRefresh=0, non-empty URLs!
				cid = 62
				dt = fmt.Sprintf("2013-07-%02d", 2+((p*3+i)%28))
				dch = 0
				ref = 0
				if i%2 == 0 {
					traf = -1
				} else {
					traf = 6
				}
				if i%29 == 0 {
					url = fmt.Sprintf("https://google.com/page/%d", (p+i)%128)
				} else {
					url = fmt.Sprintf("https://site-%d.org/path/%d", p%4, i%128)
				}
				optJSON = "2"
			}
			docs[i] = []byte(fmt.Sprintf(
				`{"CounterID":%d,"EventDate":%q,"EventTime":%d,"DontCountHits":%d,"IsRefresh":%d,"TraficSourceID":%d,"ClientIP":%d,"UserID":%d,"ResolutionWidth":%d,"URL":%q,"OptInt":%s}`,
				cid, dt, 1372636800+p*100000+i, dch, ref, traf, 10000+(p*rowsPerPart+i)%256, 5000+(i%512), 800+(i%5)*200, url, optJSON,
			))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			_ = d.Close()
			cleanup()
			tb.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}
	return col, func() {
		_ = d.Close()
		cleanup()
	}
}

func TestColumnarAlwaysTrueZone_Q36ToQ42AndPreFilterGranuleParity(t *testing.T) {
	col, cleanup := buildAlwaysTrueZoneQueryCollection(t, 6, 400, true)
	defer cleanup()

	q36Filter := And(
		And(
			Eq(Field("CounterID"), Lit(Int64Value(62))),
			Gte(Field("EventDate"), Lit(StringValue("2013-07-01"))),
		),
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
	)

	q40Filter := And(
		And(
			Eq(Field("CounterID"), Lit(Int64Value(62))),
			Gte(Field("EventDate"), Lit(StringValue("2013-07-01"))),
		),
		And(
			Lte(Field("EventDate"), Lit(StringValue("2013-07-31"))),
			And(
				Eq(Field("IsRefresh"), Lit(Int64Value(0))),
				In(Field("TraficSourceID"), Int64Value(-1), Int64Value(6)),
			),
		),
	)

	likeFilter := And(
		Eq(Field("CounterID"), Lit(Int64Value(62))),
		And(
			Gte(Field("EventDate"), Lit(StringValue("2013-07-01"))),
			And(
				Lte(Field("EventDate"), Lit(StringValue("2013-07-31"))),
				Like(Field("URL"), "%google%"),
			),
		),
	)

	nullableFilter := And(
		Eq(Field("CounterID"), Lit(Int64Value(62))),
		Eq(Field("OptInt"), Lit(Int64Value(2))),
	)

	cases := []struct {
		name            string
		plan            QueryPlan
		opts            QueryOptions
		expectAlways    bool
		expectSkipFOnly bool
	}{
		{
			name: "Q36_CountStar_AllAlwaysTrue",
			plan: QueryPlan{
				Filter: q36Filter,
				GroupBy: &GroupBySpec{
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
			},
			opts:            QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2},
			expectAlways:    true,
			expectSkipFOnly: true,
		},
		{
			name: "Q36_GroupByURL_Radix",
			plan: QueryPlan{
				Filter: q36Filter,
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{{Field: "c", Desc: true}, {Field: "URL"}},
				Limit:   10,
			},
			opts:         QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2},
			expectAlways: true,
		},
		{
			name: "Q36_GroupByClientIP_Aggs",
			plan: QueryPlan{
				Filter: q36Filter,
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "ClientIP", Expr: Field("ClientIP")}},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "sum_w", Op: AggSum, Expr: Field("ResolutionWidth")},
						{Name: "avg_w", Op: AggAvg, Expr: Field("ResolutionWidth")},
					},
				},
				OrderBy: []OrderBySpec{{Field: "c", Desc: true}, {Field: "ClientIP"}},
				Limit:   10,
			},
			opts:         QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2},
			expectAlways: true,
		},
		{
			name: "Q40_MultiKey_InList",
			plan: QueryPlan{
				Filter: q40Filter,
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "ClientIP", Expr: Field("ClientIP")},
						{Name: "EventDate", Expr: Field("EventDate")},
					},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{{Field: "c", Desc: true}, {Field: "ClientIP"}, {Field: "EventDate"}},
				Limit:   10,
			},
			opts:         QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2},
			expectAlways: true,
		},
		{
			name: "Q20_GlobalCountStar_DictLike_ZeroCopy",
			plan: QueryPlan{
				Filter: Like(Field("URL"), "%google%"),
				GroupBy: &GroupBySpec{
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
			},
			opts: QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2},
		},
		{
			name: "PreFilterGranule_Rows_Limit_OmitRowID",
			plan: QueryPlan{
				Filter: likeFilter,
				PostProject: []NamedExpr{
					{Name: "ClientIP", Expr: Field("ClientIP")},
					{Name: "URL", Expr: Field("URL")},
				},
				OrderBy: []OrderBySpec{{Field: "ClientIP"}, {Field: "URL"}},
				Limit:   15,
			},
			opts:            QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2, OmitRowID: true, SkipOrderByDocIDTieBreak: true},
			expectAlways:    true,
			expectSkipFOnly: true,
		},
		{
			name: "PreFilterGranule_LateTopN_OmitRowID",
			plan: QueryPlan{
				Filter: q36Filter,
				PostProject: []NamedExpr{
					{Name: "EventTime", Expr: Field("EventTime")},
					{Name: "ClientIP", Expr: Field("ClientIP")},
					{Name: "ResolutionWidth", Expr: Field("ResolutionWidth")},
					{Name: "URL", Expr: Field("URL")},
				},
				OrderBy: []OrderBySpec{{Field: "EventTime", Desc: true}},
				Limit:   10,
			},
			opts:            QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2, OmitRowID: true, SkipOrderByDocIDTieBreak: true},
			expectAlways:    true,
			expectSkipFOnly: true,
		},
		{
			name: "LateTopN_WithDocIDs",
			plan: QueryPlan{
				Filter: likeFilter,
				PostProject: []NamedExpr{
					{Name: "EventTime", Expr: Field("EventTime")},
					{Name: "ClientIP", Expr: Field("ClientIP")},
					{Name: "ResolutionWidth", Expr: Field("ResolutionWidth")},
				},
				OrderBy: []OrderBySpec{{Field: "EventTime", Desc: true}},
				Limit:   10,
			},
			opts:            QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2},
			expectAlways:    true,
			expectSkipFOnly: true,
		},
		{
			name: "GlobalStringCountDistinct_AlwaysTrue",
			plan: QueryPlan{
				Filter: q36Filter,
				GroupBy: &GroupBySpec{
					Aggs: []AggSpec{{Name: "d", Op: AggCountDistinct, Expr: Field("URL")}},
				},
			},
			opts:            QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2},
			expectAlways:    true,
			expectSkipFOnly: true,
		},
		{
			name: "PairHashCountDistinct_WithDictRangeGuard",
			plan: QueryPlan{
				Filter: q36Filter,
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
					Aggs: []AggSpec{{Name: "du", Op: AggCountDistinct, Expr: Field("UserID")}},
				},
				OrderBy: []OrderBySpec{{Field: "du", Desc: true}, {Field: "URL"}},
				Limit:   10,
			},
			opts:         QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2},
			expectAlways: true,
		},
		{
			name: "NullableColumn_NullSafety",
			plan: QueryPlan{
				Filter: nullableFilter,
				GroupBy: &GroupBySpec{
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "s", Op: AggSum, Expr: Field("ClientIP")},
					},
				},
			},
			opts:            QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2},
			expectAlways:    true,
			expectSkipFOnly: true,
		},
	}

	ctx := context.Background()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// Reference execution (non-columnar parallel projected scan).
			refCP, err := Compile(col, nil, tc.plan, tc.opts)
			if err != nil {
				t.Fatalf("Compile ref: %v", err)
			}
			refRows, err := refCP.execParallelProjectedScan(ctx, &ExecutionStats{})
			if err != nil {
				t.Fatalf("execParallelProjectedScan ref: %v", err)
			}
			refRes := QueryResult{Rows: refRows}

			// Columnar execution with stats observer.
			var alwaysParts, skippedCols atomic.Int64
			obs := func(s collections.ColumnarBatchScanStats) {
				alwaysParts.Add(s.AlwaysTrueParts)
				skippedCols.Add(s.SkippedFilterOnlyColParts)
			}
			prev := columnarPreFilterStatsHook.Swap(&obs)
			defer columnarPreFilterStatsHook.Store(prev)

			cp, err := Compile(col, nil, tc.plan, tc.opts)
			if err != nil {
				t.Fatalf("Compile columnar: %v", err)
			}
			gotRes, err := cp.Execute(ctx)
			if err != nil {
				t.Fatalf("Execute columnar: %v", err)
			}

			if !reflect.DeepEqual(gotRes.Rows, refRes.Rows) {
				t.Fatalf("parity mismatch:\ngot =%+v\nwant=%+v", gotRes.Rows, refRes.Rows)
			}
			if tc.expectAlways && alwaysParts.Load() == 0 {
				t.Fatalf("expected AlwaysTrueParts > 0, got 0")
			}
			if tc.expectSkipFOnly && skippedCols.Load() == 0 {
				t.Fatalf("expected SkippedFilterOnlyColParts > 0, got 0")
			}

			// Also verify parity with PREWHERE disabled (ZeroCopyGranules / direct path).
			prevDisable := columnarPreFilterForceDisable.Swap(true)
			defer columnarPreFilterForceDisable.Store(prevDisable)
			cpNoPre, err := Compile(col, nil, tc.plan, tc.opts)
			if err != nil {
				t.Fatalf("Compile no-pre: %v", err)
			}
			noPreRes, err := cpNoPre.Execute(ctx)
			if err != nil {
				t.Fatalf("Execute no-pre: %v", err)
			}
			if !reflect.DeepEqual(noPreRes.Rows, refRes.Rows) {
				t.Fatalf("no-pre parity mismatch:\ngot =%+v\nwant=%+v", noPreRes.Rows, refRes.Rows)
			}
		})
	}
}

func TestColumnarAlwaysTrueZone_MutationsVisibilityParity(t *testing.T) {
	col, cleanup := buildAlwaysTrueZoneQueryCollection(t, 4, 200, false)
	defer cleanup()

	// Delete some rows on an interior always-true part so batch.Visible != nil!
	for i := 0; i < 40; i++ {
		if err := col.Delete([]byte(fmt.Sprintf("p02-r%06d", i))); err != nil {
			t.Fatalf("Delete: %v", err)
		}
	}

	filter := And(
		Eq(Field("CounterID"), Lit(Int64Value(62))),
		And(
			Gte(Field("EventDate"), Lit(StringValue("2013-07-01"))),
			And(
				Lte(Field("EventDate"), Lit(StringValue("2013-07-31"))),
				Eq(Field("DontCountHits"), Lit(Int64Value(0))),
			),
		),
	)
	plans := []QueryPlan{
		{
			Filter:  filter,
			GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "c", Op: AggCountStar}}},
		},
		{
			Filter: filter,
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{{Name: "ClientIP", Expr: Field("ClientIP")}},
				Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
			},
			OrderBy: []OrderBySpec{{Field: "c", Desc: true}, {Field: "ClientIP"}},
			Limit:   10,
		},
		{
			Filter: filter,
			PostProject: []NamedExpr{
				{Name: "EventTime", Expr: Field("EventTime")},
				{Name: "URL", Expr: Field("URL")},
			},
			OrderBy: []OrderBySpec{{Field: "EventTime", Desc: true}},
			Limit:   10,
		},
	}

	ctx := context.Background()
	for pi, plan := range plans {
		opts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2, OmitRowID: true, SkipOrderByDocIDTieBreak: true}
		refCP, err := Compile(col, nil, plan, opts)
		if err != nil {
			t.Fatalf("plan %d Compile ref: %v", pi, err)
		}
		refRows, err := refCP.execParallelProjectedScan(ctx, &ExecutionStats{})
		if err != nil {
			t.Fatalf("plan %d execParallelProjectedScan ref: %v", pi, err)
		}
		refRes := QueryResult{Rows: refRows}

		cp, err := Compile(col, nil, plan, opts)
		if err != nil {
			t.Fatalf("plan %d Compile columnar: %v", pi, err)
		}
		gotRes, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("plan %d Execute columnar: %v", pi, err)
		}
		if !reflect.DeepEqual(gotRes.Rows, refRes.Rows) {
			t.Fatalf("plan %d mutation parity mismatch:\ngot =%+v\nwant=%+v", pi, gotRes.Rows, refRes.Rows)
		}
	}
}

// TestPreFilterGranule_FallbackCombinedBatchRebuildsActiveOrder guards against
// reusing a narrower granule's ws.order on a combined part-level fallback batch
// (e.g., when TREEDB_COLUMN_BLOCK_CACHE_MB=0 causes PreFilterGranule to run per
// granule and fn to receive the combined surviving part batch).
func TestPreFilterGranule_FallbackCombinedBatchRebuildsActiveOrder(t *testing.T) {
	scanCols := []string{"a", "b", "payload"}
	filterRaw := And(Gt(Field("a"), Lit(Int64Value(0))), Gt(Field("b"), Lit(Int64Value(0))))
	slotByName := map[string]int{"a": 0, "b": 1, "payload": 2}
	ce, err := CompileExpr(filterRaw, func(p string) int { return slotByName[p] }, nil)
	if err != nil {
		t.Fatalf("CompileExpr: %v", err)
	}
	fastPreds, ok := compileColumnarFastFilter(ce)
	if !ok {
		t.Fatalf("compileColumnarFastFilter returned false")
	}
	zonePreds := []collections.ColumnZonePredicate{
		{Column: "a", Op: collections.ColumnZoneOpGt, IntVal: 0},
		{Column: "b", Op: collections.ColumnZoneOpGt, IntVal: 0},
	}
	bindColumnarFastPredsToZone(fastPreds, scanCols, zonePreds)

	pf := buildColumnarPreFilterSpec(scanCols, ce, fastPreds, NullSemanticsSQL, 1, false)
	if pf == nil {
		t.Fatalf("expected non-nil preFilterSpec")
	}
	preFn := pf.makePreFilterGranuleFn(context.Background(), nil, 0, nil)

	// Granule 0: mixed a in {-5, 3}, b in {1, 2} -> neither predicate always-true.
	g0 := &collections.ProjectedColumnBatch{
		Rows:       2,
		PartIdx:    0,
		Generation: 7,
		PartID:     11,
		Columns: []collections.ProjectedColumnSlice{
			{Name: "a", Kind: collections.ProjectedColumnInt64, Int64s: []int64{-5, 3}},
			{Name: "b", Kind: collections.ProjectedColumnInt64, Int64s: []int64{1, 2}},
		},
	}
	keep0, err := preFn(0, g0)
	if err != nil || !keep0 {
		t.Fatalf("granule 0 keep=(%v,%v) want (true,nil)", keep0, err)
	}

	// Granule 1 (last granule): a > 0 is proven always-true (bit 0 set), so ws.order omits pred 0!
	g1 := &collections.ProjectedColumnBatch{
		Rows:               2,
		PartIdx:            0,
		Generation:         7,
		PartID:             11,
		ZonePredicates:     zonePreds,
		AlwaysTrueZoneMask: 1 << 0,
		Columns: []collections.ProjectedColumnSlice{
			{Name: "a", Kind: collections.ProjectedColumnInt64, Int64s: []int64{4, 5}},
			{Name: "b", Kind: collections.ProjectedColumnInt64, Int64s: []int64{0, 6}},
		},
	}
	keep1, err := preFn(0, g1)
	if err != nil || !keep1 {
		t.Fatalf("granule 1 keep=(%v,%v) want (true,nil)", keep1, err)
	}

	// Combined part-level fallback batch: AlwaysTrueZoneMask is 0 (part has a=-5!).
	combined := &collections.ProjectedColumnBatch{
		Rows:       4,
		PartIdx:    0,
		Generation: 7,
		PartID:     11,
		Columns: []collections.ProjectedColumnSlice{
			{Name: "a", Kind: collections.ProjectedColumnInt64, Int64s: []int64{-5, 3, 4, 5}},
			{Name: "b", Kind: collections.ProjectedColumnInt64, Int64s: []int64{1, 2, 0, 6}},
			{Name: "payload", Kind: collections.ProjectedColumnInt64, Int64s: []int64{10, 20, 30, 40}},
		},
	}
	luts, order, cached := pf.consumeCachedActiveLUTs(0, combined)
	var matched []int
	if cached {
		matched = evalColumnarDictFilterMaskWithLUTs(combined, fastPreds, luts, order, nil)
	} else {
		var okEval bool
		matched, okEval = evalColumnarDictFilterMask(combined, fastPreds, nil, nil, NullSemanticsSQL)
		if !okEval {
			t.Fatalf("evalColumnarDictFilterMask returned false")
		}
	}
	// Row 0 has a=-5 (MUST be rejected!), Row 2 has b=0 (MUST be rejected!).
	want := []int{1, 3}
	if !reflect.DeepEqual(matched, want) {
		t.Fatalf("combined fallback batch matched=%v want %v (cached=%v order=%v)", matched, want, cached, order)
	}

	// Also verify dict-predicate case: if pred 0 is a dict pred omitted in granule 1
	// and never built for the part, consumeCachedActiveLUTs must return cached=false
	// rather than reusing a nil LUT.
	dictFilterRaw := And(Gte(Field("d"), Lit(StringValue("2013-07-01"))), Gt(Field("b"), Lit(Int64Value(0))))
	dictCols := []string{"d", "b", "payload"}
	dictSlots := map[string]int{"d": 0, "b": 1, "payload": 2}
	dictCE, err := CompileExpr(dictFilterRaw, func(p string) int { return dictSlots[p] }, nil)
	if err != nil {
		t.Fatalf("CompileExpr dict: %v", err)
	}
	dictFast, ok := compileColumnarFastFilter(dictCE)
	if !ok {
		t.Fatalf("compileColumnarFastFilter dict returned false")
	}
	dictZone := []collections.ColumnZonePredicate{
		{Column: "d", Op: collections.ColumnZoneOpGte, IsString: true, StrVal: "2013-07-01"},
		{Column: "b", Op: collections.ColumnZoneOpGt, IntVal: 0},
	}
	bindColumnarFastPredsToZone(dictFast, dictCols, dictZone)
	dictPF := buildColumnarPreFilterSpec(dictCols, dictCE, dictFast, NullSemanticsSQL, 1, false)
	dictPreFn := dictPF.makePreFilterGranuleFn(context.Background(), nil, 0, nil)

	// Granule with d >= '2013-07-01' always-true -> dict LUT for pred 0 is NOT built.
	dg := &collections.ProjectedColumnBatch{
		Rows:               2,
		PartIdx:            1,
		Generation:         8,
		PartID:             12,
		ZonePredicates:     dictZone,
		AlwaysTrueZoneMask: 1 << 0,
		Columns: []collections.ProjectedColumnSlice{
			{Name: "d", Kind: collections.ProjectedColumnString, Dict: []string{"2013-06-30", "2013-07-05"}, DictCodes: []int64{1, 1}},
			{Name: "b", Kind: collections.ProjectedColumnInt64, Int64s: []int64{0, 2}},
		},
	}
	if keep, err := dictPreFn(0, dg); err != nil || !keep {
		t.Fatalf("dict granule keep=(%v,%v) want (true,nil)", keep, err)
	}
	// Combined batch does NOT have bit 0 set -> must return cached=false so caller builds dict LUT.
	dictCombined := &collections.ProjectedColumnBatch{
		Rows:       2,
		PartIdx:    1,
		Generation: 8,
		PartID:     12,
		Columns: []collections.ProjectedColumnSlice{
			{Name: "d", Kind: collections.ProjectedColumnString, Dict: []string{"2013-06-30", "2013-07-05"}, DictCodes: []int64{0, 1}},
			{Name: "b", Kind: collections.ProjectedColumnInt64, Int64s: []int64{1, 2}},
			{Name: "payload", Kind: collections.ProjectedColumnInt64, Int64s: []int64{10, 20}},
		},
	}
	if _, _, cached := dictPF.consumeCachedActiveLUTs(0, dictCombined); cached {
		t.Fatalf("expected cached=false when active dict predicate LUT was not built")
	}
}

func BenchmarkColumnar_Q36Shape_AlwaysTrueAndPreFilterGranule(b *testing.B) {
	// 10 parts × 32,768 rows = 327,680 rows (8 interior sorted parts + 1 boundary + 1 pruned).
	col, cleanup := buildAlwaysTrueZoneQueryCollection(b, 10, 32768, true)
	defer cleanup()

	q36Filter := And(
		And(
			Eq(Field("CounterID"), Lit(Int64Value(62))),
			Gte(Field("EventDate"), Lit(StringValue("2013-07-01"))),
		),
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
	)
	likeFilter := And(
		Eq(Field("CounterID"), Lit(Int64Value(62))),
		And(
			Gte(Field("EventDate"), Lit(StringValue("2013-07-01"))),
			And(
				Lte(Field("EventDate"), Lit(StringValue("2013-07-31"))),
				Like(Field("URL"), "%google%"),
			),
		),
	)

	ctx := context.Background()
	opts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4, OmitRowID: true, SkipOrderByDocIDTieBreak: true}

	b.Run("Q36_CountStar_AlwaysTrue", func(b *testing.B) {
		plan := QueryPlan{
			Filter:  q36Filter,
			GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "c", Op: AggCountStar}}},
		}
		cp, err := Compile(col, nil, plan, opts)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := cp.Execute(ctx); err != nil {
			b.Fatal(err)
		}
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := cp.Execute(ctx); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("Q36_GroupByClientIP_AlwaysTrue", func(b *testing.B) {
		plan := QueryPlan{
			Filter: q36Filter,
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{{Name: "ClientIP", Expr: Field("ClientIP")}},
				Aggs: []AggSpec{
					{Name: "c", Op: AggCountStar},
					{Name: "sum_w", Op: AggSum, Expr: Field("ResolutionWidth")},
				},
			},
			OrderBy: []OrderBySpec{{Field: "c", Desc: true}},
			Limit:   10,
		}
		cp, err := Compile(col, nil, plan, opts)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := cp.Execute(ctx); err != nil {
			b.Fatal(err)
		}
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := cp.Execute(ctx); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("Q36_LateTopN_PreFilterGranule", func(b *testing.B) {
		plan := QueryPlan{
			Filter: likeFilter,
			PostProject: []NamedExpr{
				{Name: "EventTime", Expr: Field("EventTime")},
				{Name: "ClientIP", Expr: Field("ClientIP")},
				{Name: "ResolutionWidth", Expr: Field("ResolutionWidth")},
				{Name: "URL", Expr: Field("URL")},
			},
			OrderBy: []OrderBySpec{{Field: "EventTime", Desc: true}},
			Limit:   10,
		}
		cp, err := Compile(col, nil, plan, opts)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := cp.Execute(ctx); err != nil {
			b.Fatal(err)
		}
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := cp.Execute(ctx); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("Q20_DictLike_CountStar_ZeroCopy", func(b *testing.B) {
		plan := QueryPlan{
			Filter:  Like(Field("URL"), "%google%"),
			GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "c", Op: AggCountStar}}},
		}
		cp, err := Compile(col, nil, plan, opts)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := cp.Execute(ctx); err != nil {
			b.Fatal(err)
		}
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := cp.Execute(ctx); err != nil {
				b.Fatal(err)
			}
		}
	})
}
