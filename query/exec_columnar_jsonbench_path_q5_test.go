package query

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

func openJSONBenchNestedPathCollection(
	tb testing.TB,
	numParts int,
	rowsPerPart int,
	rowGen func(part, row int) map[string]any,
) (*collections.CollectionManager, *collections.Collection, func()) {
	tb.Helper()
	dir := tb.TempDir()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: dir})
	if err != nil {
		tb.Fatalf("open db: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	var colOpts collections.CollectionOptions
	raw := `{
		"document_format":"json",
		"primary_layout":"column_shredded",
		"column_store":{
			"enabled":true,
			"retained_payload":"non-column",
			"profile_support":"benchmark-relaxed",
			"columns":[
				{"name":"kind","path":"kind","value_type":"string","dictionary":true,"nullable":true,"owner":"typed_column_part"},
				{"name":"operation","path":"commit.operation","value_type":"string","dictionary":true,"nullable":true,"owner":"typed_column_part"},
				{"name":"collection","path":"commit.collection","value_type":"string","dictionary":true,"nullable":true,"owner":"typed_column_part"},
				{"name":"did","path":"did","value_type":"string","dictionary":true,"nullable":true,"owner":"typed_column_part"},
				{"name":"time_us","path":"time_us","value_type":"int64","nullable":true,"owner":"typed_column_part"}
			]
		}
	}`
	if err := json.Unmarshal([]byte(raw), &colOpts); err != nil {
		_ = mgr.Close()
		_ = d.Close()
		cleanup()
		tb.Fatalf("unmarshal options: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "bluesky", Options: colOpts}); err != nil {
		_ = mgr.Close()
		_ = d.Close()
		cleanup()
		tb.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("bluesky")
	if err != nil {
		_ = mgr.Close()
		_ = d.Close()
		cleanup()
		tb.Fatalf("OpenCollection: %v", err)
	}
	seq := 0
	for p := 0; p < numParts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			seq++
			ids[i] = []byte(fmt.Sprintf("%016d", seq))
			b, err := json.Marshal(rowGen(p, i))
			if err != nil {
				_ = mgr.Close()
				_ = d.Close()
				cleanup()
				tb.Fatalf("marshal row: %v", err)
			}
			docs[i] = b
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			_ = mgr.Close()
			_ = d.Close()
			cleanup()
			tb.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}
	return mgr, col, func() {
		_ = mgr.Close()
		_ = d.Close()
		cleanup()
	}
}

func subExpr(a, b *Expr) *Expr {
	return &Expr{Kind: ExprBinary, BinOp: OpSub, Left: a, Right: b}
}

func funcExpr(name string, args ...*Expr) *Expr {
	return &Expr{Kind: ExprFunc, FuncName: name, Args: args}
}

func makeBlueskyNestedDoc(kind, op, coll, did string, timeUS any, includeColl, includeDid, includeTime bool) map[string]any {
	commit := map[string]any{
		"operation": op,
	}
	if includeColl {
		commit["collection"] = coll
	}
	doc := map[string]any{
		"kind":   kind,
		"commit": commit,
	}
	if includeDid {
		doc["did"] = did
	}
	if includeTime {
		doc["time_us"] = timeUS
	}
	return doc
}

func buildJSONBenchPathQ1Plan() QueryPlan {
	return QueryPlan{
		CollectionName: "bluesky",
		Filter: And(
			Eq(Field("kind"), Lit(StringValue("commit"))),
			Eq(Field("commit.operation"), Lit(StringValue("create"))),
		),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "event", Expr: Field("commit.collection")}},
			Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
		},
		OrderBy: []OrderBySpec{
			{Field: "cnt", Desc: true},
			{Field: "event", Desc: false},
		},
	}
}

func buildJSONBenchPathQ3Plan() QueryPlan {
	hourExpr := funcExpr("EXTRACT",
		Lit(StringValue("HOUR")),
		funcExpr("TO_TIMESTAMP",
			funcExpr("DIV", Field("time_us"), Lit(Int64Value(1_000_000))),
		),
	)
	return QueryPlan{
		CollectionName: "bluesky",
		Filter: And(
			And(
				Eq(Field("kind"), Lit(StringValue("commit"))),
				Eq(Field("commit.operation"), Lit(StringValue("create"))),
			),
			In(Field("commit.collection"),
				StringValue("app.bsky.feed.post"),
				StringValue("app.bsky.feed.repost"),
				StringValue("app.bsky.feed.like"),
			),
		),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "event", Expr: Field("commit.collection")},
				{Name: "hour_of_day", Expr: hourExpr},
			},
			Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
		},
		OrderBy: []OrderBySpec{
			{Field: "hour_of_day", Desc: false},
			{Field: "event", Desc: false},
		},
	}
}

func buildJSONBenchPathQ4Plan(limit int) QueryPlan {
	return QueryPlan{
		CollectionName: "bluesky",
		Filter: And(
			And(
				Eq(Field("kind"), Lit(StringValue("commit"))),
				Eq(Field("commit.operation"), Lit(StringValue("create"))),
			),
			Eq(Field("commit.collection"), Lit(StringValue("app.bsky.feed.post"))),
		),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "user_id", Expr: Field("did")}},
			Aggs: []AggSpec{{Name: "first_post_ts", Op: AggMin, Expr: Field("time_us")}},
		},
		OrderBy: []OrderBySpec{
			{Field: "first_post_ts", Desc: false},
			{Field: "user_id", Desc: false},
		},
		Limit: limit,
	}
}

func buildJSONBenchPathQ5Plan(limit int, withTieBreaker bool) QueryPlan {
	spanExpr := funcExpr("DIV",
		subExpr(Field("max_ts"), Field("min_ts")),
		Lit(Int64Value(1000)),
	)
	orderBy := []OrderBySpec{
		{Expr: spanExpr, Desc: true},
	}
	if withTieBreaker {
		orderBy = append(orderBy, OrderBySpec{Field: "user_id", Desc: false})
	}
	return QueryPlan{
		CollectionName: "bluesky",
		Filter: And(
			And(
				Eq(Field("kind"), Lit(StringValue("commit"))),
				Eq(Field("commit.operation"), Lit(StringValue("create"))),
			),
			Eq(Field("commit.collection"), Lit(StringValue("app.bsky.feed.post"))),
		),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "user_id", Expr: Field("did")}},
			Aggs: []AggSpec{
				{Name: "max_ts", Op: AggMax, Expr: Field("time_us")},
				{Name: "min_ts", Op: AggMin, Expr: Field("time_us")},
			},
		},
		PostProject: []NamedExpr{
			{Name: "user_id", Expr: Field("user_id")},
			{Name: "activity_span", Expr: spanExpr},
		},
		OrderBy: orderBy,
		Limit:   limit,
	}
}

func TestJSONBenchPathColumns_Q1_Q3_Q4_Q5_RadixActivationAndParity(t *testing.T) {
	colls := []string{
		"app.bsky.feed.post",
		"app.bsky.feed.like",
		"app.bsky.feed.repost",
		"app.bsky.graph.follow",
		"app.bsky.actor.profile",
	}
	mgr, col, cleanup := openJSONBenchNestedPathCollection(t, 4, 2500, func(part, row int) map[string]any {
		idx := part*2500 + row
		kind := "commit"
		if idx%19 == 0 {
			kind = "identity"
		}
		op := "create"
		if idx%13 == 0 {
			op = "delete"
		}
		coll := colls[idx%len(colls)]
		includeColl := idx%47 != 0
		didIdx := (idx * 7) % 600
		did := fmt.Sprintf("did:plc:user%04d", didIdx)
		includeDid := idx%71 != 0
		// Distinct deterministic spans per did so Top-3 has unambiguous winners.
		base := int64(1_730_000_000_000_000) + int64(idx%24)*3_600_000_000
		ts := base + int64(didIdx)*int64(part+1)*1_234_567 + int64(row%17)*999
		if didIdx == 77 {
			ts = base + int64(part)*100_000_000_000
		} else if didIdx == 133 {
			ts = base + int64(part)*80_000_000_000
		} else if didIdx == 255 {
			ts = base + int64(part)*60_000_000_000
		}
		includeTime := idx%83 != 0
		return makeBlueskyNestedDoc(kind, op, coll, did, ts, includeColl, includeDid, includeTime)
	})
	defer cleanup()

	ctx := context.Background()
	opts := QueryOptions{
		NullSemantics: NullSemanticsSQL,
		Workers:       4,
	}

	runWithHooks := func(plan QueryPlan, hooks *radixSpillTestHooks) ([]Row, *CompiledPlan) {
		t.Helper()
		cp, err := Compile(col, mgr, plan, opts)
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		prev := radixTestHooks.Swap(hooks)
		defer radixTestHooks.Store(prev)
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("Execute: %v", err)
		}
		return res.Rows, cp
	}

	// 1. Q1: nested PATH 'commit.collection' must compile to dictPreAggStr radix.
	t.Run("q1_nested_path_hits_radix_dictPreAggStr", func(t *testing.T) {
		plan := buildJSONBenchPathQ1Plan()
		var usedRadix atomic.Bool
		got, cp := runWithHooks(plan, &radixSpillTestHooks{
			onComplete: func(st radixExecTelemetry) {
				if st.usedRadix {
					usedRadix.Store(true)
				}
			},
		})
		rp, ok := cp.compileRadixGroupByPlan()
		if !ok || rp == nil || !rp.dictPreAggStr {
			t.Fatalf("q1 compileRadixGroupByPlan ok=%v rp=%+v; expected dictPreAggStr=true", ok, rp)
		}
		if !usedRadix.Load() {
			t.Fatalf("expected q1 with PATH 'commit.collection' to execute via execColumnarRadixGroupBy")
		}
		want, _ := runWithHooks(plan, &radixSpillTestHooks{forceDisable: true})
		if !reflect.DeepEqual(formatQueryRowsForParity(got), formatQueryRowsForParity(want)) {
			t.Fatalf("q1 parity mismatch:\ngot:  %v\nwant: %v", formatQueryRowsForParity(got), formatQueryRowsForParity(want))
		}
	})

	// 2. Q3: nested PATH 'commit.collection' + EXTRACT(HOUR FROM TO_TIMESTAMP(DIV(time_us, 1e6))) hits radixShapeInt64String.
	t.Run("q3_nested_path_hits_radixShapeInt64String", func(t *testing.T) {
		plan := buildJSONBenchPathQ3Plan()
		var usedRadix atomic.Bool
		got, cp := runWithHooks(plan, &radixSpillTestHooks{
			onComplete: func(st radixExecTelemetry) {
				if st.usedRadix {
					usedRadix.Store(true)
				}
			},
		})
		rp, ok := cp.compileRadixGroupByPlan()
		if !ok || rp == nil || rp.shape != radixShapeInt64String {
			t.Fatalf("q3 compileRadixGroupByPlan ok=%v rp=%+v; expected radixShapeInt64String", ok, rp)
		}
		if !usedRadix.Load() {
			t.Fatalf("expected q3 with PATH 'commit.collection' to execute via execColumnarRadixGroupBy")
		}
		want, _ := runWithHooks(plan, &radixSpillTestHooks{forceDisable: true})
		if !reflect.DeepEqual(formatQueryRowsForParity(got), formatQueryRowsForParity(want)) {
			t.Fatalf("q3 parity mismatch:\ngot:  %v\nwant: %v", formatQueryRowsForParity(got), formatQueryRowsForParity(want))
		}
	})

	// 3. Q4: dictPreAggStrAggs with PreFilterGranule split matches disabled split and non-radix.
	t.Run("q4_nested_path_part_agg_split_parity", func(t *testing.T) {
		plan := buildJSONBenchPathQ4Plan(5)
		var usedRadix atomic.Bool
		got, cp := runWithHooks(plan, &radixSpillTestHooks{
			onComplete: func(st radixExecTelemetry) {
				if st.usedRadix {
					usedRadix.Store(true)
				}
			},
		})
		rp, ok := cp.compileRadixGroupByPlan()
		if !ok || rp == nil || !rp.dictPreAggStrAggs {
			t.Fatalf("q4 compileRadixGroupByPlan ok=%v rp=%+v; expected dictPreAggStrAggs=true", ok, rp)
		}
		if !usedRadix.Load() {
			t.Fatalf("expected q4 to execute via execColumnarRadixGroupBy")
		}
		wantNoSplit, _ := runWithHooks(plan, &radixSpillTestHooks{forceDisablePartAggSplit: true})
		wantNoRadix, _ := runWithHooks(plan, &radixSpillTestHooks{forceDisable: true})
		if !reflect.DeepEqual(formatQueryRowsForParity(got), formatQueryRowsForParity(wantNoSplit)) ||
			!reflect.DeepEqual(formatQueryRowsForParity(got), formatQueryRowsForParity(wantNoRadix)) {
			t.Fatalf("q4 parity mismatch:\ngot:     %v\nnoSplit: %v\nnoRadix: %v",
				formatQueryRowsForParity(got), formatQueryRowsForParity(wantNoSplit), formatQueryRowsForParity(wantNoRadix))
		}
	})

	// 4. Q5: DIV(MAX(time_us) - MIN(time_us), 1000) activates pruneAggDiffInt and matches general path 100%.
	t.Run("q5_div_max_minus_min_hits_pruneAggDiffInt_and_parity", func(t *testing.T) {
		for _, withTie := range []bool{false, true} {
			name := "single_order_by"
			if withTie {
				name = "with_tie_breaker"
			}
			t.Run(name, func(t *testing.T) {
				plan := buildJSONBenchPathQ5Plan(3, withTie)
				var usedRadix atomic.Bool
				var usedPruneDiff atomic.Bool
				var prunedCount atomic.Int64
				got, _ := runWithHooks(plan, &radixSpillTestHooks{
					onComplete: func(st radixExecTelemetry) {
						if st.usedRadix {
							usedRadix.Store(true)
						}
					},
					onTopKPruneDiff: func(used bool, pruned int64) {
						if used {
							usedPruneDiff.Store(true)
						}
						prunedCount.Add(pruned)
					},
				})
				if !usedRadix.Load() {
					t.Fatalf("expected q5 to execute via execColumnarRadixGroupBy")
				}
				if !usedPruneDiff.Load() || prunedCount.Load() == 0 {
					t.Fatalf("expected q5 to activate pruneAggDiffInt and prune losing groups (used=%v pruned=%d)", usedPruneDiff.Load(), prunedCount.Load())
				}
				wantNoPrune, _ := runWithHooks(plan, &radixSpillTestHooks{forceDisableAggDiffPrune: true, forceDisablePartAggSplit: true})
				wantNoRadix, _ := runWithHooks(plan, &radixSpillTestHooks{forceDisable: true})
				if !reflect.DeepEqual(formatQueryRowsForParity(got), formatQueryRowsForParity(wantNoPrune)) ||
					!reflect.DeepEqual(formatQueryRowsForParity(got), formatQueryRowsForParity(wantNoRadix)) {
					t.Fatalf("q5 parity mismatch:\ngot:     %v\nnoPrune: %v\nnoRadix: %v",
						formatQueryRowsForParity(got), formatQueryRowsForParity(wantNoPrune), formatQueryRowsForParity(wantNoRadix))
				}
			})
		}
	})
}

func TestComputeRadixAggDiffCut_ExactEquivalence(t *testing.T) {
	divisors := []int64{1, 2, 3, 7, 1000, 1_000_000, math.MaxInt64 - 1, math.MaxInt64}
	for _, d := range divisors {
		cuts := []int64{
			math.MinInt64,
			math.MinInt64 / d,
			(math.MinInt64 / d) + 1,
			-10, -2, -1, 0, 1, 2, 10,
			(math.MaxInt64 / d) - 1,
			math.MaxInt64 / d,
			math.MaxInt64,
		}
		if d > 1 {
			cuts = append(cuts, (math.MinInt64/d)-1, (math.MaxInt64/d)+1)
		}
		for _, desc := range []bool{true, false} {
			for _, cut := range cuts {
				diffCut, ok := computeRadixAggDiffCut(cut, d, desc)
				samples := []int64{
					math.MinInt64, math.MinInt64 + 1, math.MinInt64 + 2,
					-d*2 - 1, -d * 2, -d*2 + 1,
					-d - 1, -d, -d + 1,
					-1, 0, 1,
					d - 1, d, d + 1,
					d*2 - 1, d * 2, d*2 + 1,
					math.MaxInt64 - 2, math.MaxInt64 - 1, math.MaxInt64,
				}
				if ok {
					samples = append(samples, diffCut)
					if diffCut > math.MinInt64 {
						samples = append(samples, diffCut-1)
					}
					if diffCut < math.MaxInt64 {
						samples = append(samples, diffCut+1)
					}
				}
				for _, diff := range samples {
					q := diff / d
					var want bool
					if desc {
						want = q <= cut
					} else {
						want = q >= cut
					}
					var got bool
					if ok {
						if desc {
							got = diff <= diffCut
						} else {
							got = diff >= diffCut
						}
					}
					if got != want {
						t.Fatalf("d=%d desc=%v cut=%d diff=%d (q=%d): got=%v (ok=%v diffCut=%d), want=%v",
							d, desc, cut, diff, q, got, ok, diffCut, want)
					}
				}
			}
		}
	}
	if _, ok := computeRadixAggDiffCut(0, 0, true); ok {
		t.Fatalf("expected ok=false for d=0")
	}
	if _, ok := computeRadixAggDiffCut(0, -1000, true); ok {
		t.Fatalf("expected ok=false for d<0")
	}
}

func TestRadixTopKAggDiffPrune_EdgeCasesAndOverflow(t *testing.T) {
	ctx := context.Background()
	opts := QueryOptions{
		NullSemantics: NullSemanticsSQL,
		Workers:       4,
	}

	// 1. General parity across ASC/DESC, bare OpSub, negative divisor, negative span,
	//    NULLs (NULLS FIRST / NULLS LAST), OFFSET, HAVING, and SUM-COUNT.
	t.Run("parity_matrix", func(t *testing.T) {
		mgr, col, cleanup := openJSONBenchNestedPathCollection(t, 3, 400, func(part, row int) map[string]any {
			idx := part*400 + row
			gid := idx % 80
			did := fmt.Sprintf("did:edge:%03d", gid)
			includeDid := gid != 0
			// gid 1..3 have all-NULL time_us to exercise NULL ordering.
			includeTime := gid > 3 && idx%11 != 0
			var ts int64
			switch {
			case gid%5 == 0:
				// Negative timestamps exercising truncation-toward-zero around 0.
				ts = -5000 + int64(row%15)*333
			case gid%5 == 1:
				// Small sub-divisor spans (-999..+999).
				ts = int64(gid*100) + int64(row%7)*150
			default:
				ts = int64(gid)*10_000 + int64(part)*2500 + int64(row%20)*175
			}
			return makeBlueskyNestedDoc("commit", "create", "app.bsky.feed.post", did, ts, true, includeDid, includeTime)
		})
		defer cleanup()

		cases := []struct {
			name string
			plan QueryPlan
		}{
			{
				name: "div_1000_desc_limit_5_offset_2",
				plan: func() QueryPlan {
					p := buildJSONBenchPathQ5Plan(5, true)
					p.Offset = 2
					return p
				}(),
			},
			{
				name: "div_1000_asc_nulls_first",
				plan: func() QueryPlan {
					p := buildJSONBenchPathQ5Plan(6, true)
					p.OrderBy[0].Desc = false
					p.OrderBy[0].NullsLast = false
					return p
				}(),
			},
			{
				name: "div_1000_asc_nulls_last",
				plan: func() QueryPlan {
					p := buildJSONBenchPathQ5Plan(6, true)
					p.OrderBy[0].Desc = false
					p.OrderBy[0].NullsLast = true
					return p
				}(),
			},
			{
				name: "bare_sub_desc",
				plan: func() QueryPlan {
					sub := subExpr(Field("max_ts"), Field("min_ts"))
					return QueryPlan{
						CollectionName: "bluesky",
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "user_id", Expr: Field("did")}},
							Aggs: []AggSpec{
								{Name: "max_ts", Op: AggMax, Expr: Field("time_us")},
								{Name: "min_ts", Op: AggMin, Expr: Field("time_us")},
							},
						},
						OrderBy: []OrderBySpec{
							{Expr: sub, Desc: true},
							{Field: "user_id", Desc: false},
						},
						Limit: 5,
					}
				}(),
			},
			{
				name: "negative_divisor_desc",
				plan: func() QueryPlan {
					expr := funcExpr("DIV", subExpr(Field("max_ts"), Field("min_ts")), Lit(Int64Value(-1000)))
					return QueryPlan{
						CollectionName: "bluesky",
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "user_id", Expr: Field("did")}},
							Aggs: []AggSpec{
								{Name: "max_ts", Op: AggMax, Expr: Field("time_us")},
								{Name: "min_ts", Op: AggMin, Expr: Field("time_us")},
							},
						},
						OrderBy: []OrderBySpec{
							{Expr: expr, Desc: true},
							{Field: "user_id", Desc: false},
						},
						Limit: 5,
					}
				}(),
			},
			{
				name: "negative_span_min_minus_max_asc",
				plan: func() QueryPlan {
					expr := funcExpr("DIV", subExpr(Field("min_ts"), Field("max_ts")), Lit(Int64Value(1000)))
					return QueryPlan{
						CollectionName: "bluesky",
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "user_id", Expr: Field("did")}},
							Aggs: []AggSpec{
								{Name: "max_ts", Op: AggMax, Expr: Field("time_us")},
								{Name: "min_ts", Op: AggMin, Expr: Field("time_us")},
							},
						},
						OrderBy: []OrderBySpec{
							{Expr: expr, Desc: false},
							{Field: "user_id", Desc: false},
						},
						Limit: 5,
					}
				}(),
			},
			{
				name: "sum_minus_count_div_7_with_having",
				plan: func() QueryPlan {
					expr := funcExpr("DIV", subExpr(Field("sum_ts"), Field("cnt")), Lit(Int64Value(7)))
					return QueryPlan{
						CollectionName: "bluesky",
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "user_id", Expr: Field("did")}},
							Aggs: []AggSpec{
								{Name: "sum_ts", Op: AggSum, Expr: Field("time_us")},
								{Name: "cnt", Op: AggCountStar},
							},
						},
						Having: Gte(Field("cnt"), Lit(Int64Value(3))),
						OrderBy: []OrderBySpec{
							{Expr: expr, Desc: true},
							{Field: "user_id", Desc: false},
						},
						Limit: 5,
					}
				}(),
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				cp, err := Compile(col, mgr, tc.plan, opts)
				if err != nil {
					t.Fatalf("Compile: %v", err)
				}
				var usedPrune atomic.Bool
				prev := radixTestHooks.Swap(&radixSpillTestHooks{
					onTopKPruneDiff: func(used bool, _ int64) {
						if used {
							usedPrune.Store(true)
						}
					},
				})
				gotRes, err := cp.Execute(ctx)
				radixTestHooks.Store(prev)
				if err != nil {
					t.Fatalf("Execute fast: %v", err)
				}
				if !usedPrune.Load() {
					t.Fatalf("expected pruneAggDiffInt to activate for %s", tc.name)
				}

				prev2 := radixTestHooks.Swap(&radixSpillTestHooks{forceDisable: true})
				wantRes, err := cp.Execute(ctx)
				radixTestHooks.Store(prev2)
				if err != nil {
					t.Fatalf("Execute general: %v", err)
				}
				if !reflect.DeepEqual(formatQueryRowsForParity(gotRes.Rows), formatQueryRowsForParity(wantRes.Rows)) {
					t.Fatalf("%s parity mismatch:\ngot:  %v\nwant: %v",
						tc.name, formatQueryRowsForParity(gotRes.Rows), formatQueryRowsForParity(wantRes.Rows))
				}
			})
		}
	})

	// 2. Positive overflow: MaxInt64 - (-100) promotes to Uint64Value in SQL;
	//    must NEVER be pruned against a smaller int64 Top-K cutoff!
	t.Run("uint64_overflow_promotion_never_pruned", func(t *testing.T) {
		mgr, col, cleanup := openJSONBenchNestedPathCollection(t, 2, 100, func(part, row int) map[string]any {
			gid := row % 40
			did := fmt.Sprintf("did:ovf:%03d", gid)
			ts := int64(gid) * 1000
			if gid == 39 {
				if part == 0 {
					ts = math.MaxInt64
				} else {
					ts = -100
				}
			} else if part == 1 {
				ts += 50_000
			}
			return makeBlueskyNestedDoc("commit", "create", "app.bsky.feed.post", did, ts, true, true, true)
		})
		defer cleanup()

		plan := buildJSONBenchPathQ5Plan(2, true)
		cp, err := Compile(col, mgr, plan, opts)
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		gotRes, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("Execute fast: %v", err)
		}
		prev := radixTestHooks.Swap(&radixSpillTestHooks{forceDisable: true})
		wantRes, err := cp.Execute(ctx)
		radixTestHooks.Store(prev)
		if err != nil {
			t.Fatalf("Execute general: %v", err)
		}
		if !reflect.DeepEqual(formatQueryRowsForParity(gotRes.Rows), formatQueryRowsForParity(wantRes.Rows)) {
			t.Fatalf("overflow promotion mismatch:\ngot:  %v\nwant: %v",
				formatQueryRowsForParity(gotRes.Rows), formatQueryRowsForParity(wantRes.Rows))
		}
		if len(gotRes.Rows) < 1 || gotRes.Rows[0].Values[0].AsString() != "did:ovf:039" {
			t.Fatalf("expected did:ovf:039 to win Top-1, got %v", formatQueryRowsForParity(gotRes.Rows))
		}
	})

	// 2b. Real intra-part granule split (>= 4 granules in 1 part = 40,960 rows)
	//     for dictPreAggStrAggs verifies cross-granule merge parity on Q4 & Q5.
	t.Run("real_intrapart_granule_split_q4_q5_parity", func(t *testing.T) {
		const singlePartRows = 40_960 // 5 granules (default 8,192 rows/granule), triggers intra-part split!
		mgr, col, cleanup := openJSONBenchNestedPathCollection(t, 1, singlePartRows, func(_, row int) map[string]any {
			gid := row % 500
			did := fmt.Sprintf("did:split:%04d", gid)
			includeDid := row%101 != 0
			kind := "commit"
			if row%23 == 0 {
				kind = "identity"
			}
			op := "create"
			if row%19 == 0 {
				op = "delete"
			}
			coll := "app.bsky.feed.post"
			if row%3 == 0 {
				coll = "app.bsky.feed.like"
			}
			// Spread timestamps monotonically across all 5 granules so every
			// granule contributes new MIN/MAX bounds for the same did.
			ts := int64(1_730_000_000_000_000) + int64(row)*10_000 + int64(gid)*1234
			if gid == 42 {
				ts += int64(row) * 500_000
			} else if gid == 99 {
				ts += int64(row) * 350_000
			}
			return makeBlueskyNestedDoc(kind, op, coll, did, ts, true, includeDid, true)
		})
		defer cleanup()

		for name, plan := range map[string]QueryPlan{
			"q4_split": buildJSONBenchPathQ4Plan(5),
			"q5_split": buildJSONBenchPathQ5Plan(5, true),
		} {
			t.Run(name, func(t *testing.T) {
				cp, err := Compile(col, mgr, plan, opts)
				if err != nil {
					t.Fatalf("Compile: %v", err)
				}
				var granuleHits atomic.Int64
				var workerMask atomic.Uint64
				var firstPartID atomic.Uint64
				prevSplit := radixTestHooks.Swap(&radixSpillTestHooks{
					onPartDictGranule: func(partID uint64, workerID int) {
						granuleHits.Add(1)
						firstPartID.CompareAndSwap(0, partID)
						if partID == firstPartID.Load() && workerID >= 0 && workerID < 64 {
							workerMask.Or(uint64(1) << uint(workerID))
						}
					},
				})
				gotRes, err := cp.Execute(ctx)
				radixTestHooks.Store(prevSplit)
				if err != nil {
					t.Fatalf("Execute split: %v", err)
				}
				if granuleHits.Load() < 4 || workerMask.Load() == 0 {
					t.Fatalf("%s expected >= 4 part-dict granule calls on split part, got hits=%d workerMask=%#x",
						name, granuleHits.Load(), workerMask.Load())
				}
				prev := radixTestHooks.Swap(&radixSpillTestHooks{forceDisablePartAggSplit: true})
				wantNoSplit, err := cp.Execute(ctx)
				radixTestHooks.Store(prev)
				if err != nil {
					t.Fatalf("Execute noSplit: %v", err)
				}
				prev2 := radixTestHooks.Swap(&radixSpillTestHooks{forceDisable: true})
				wantNoRadix, err := cp.Execute(ctx)
				radixTestHooks.Store(prev2)
				if err != nil {
					t.Fatalf("Execute noRadix: %v", err)
				}
				if !reflect.DeepEqual(formatQueryRowsForParity(gotRes.Rows), formatQueryRowsForParity(wantNoSplit.Rows)) ||
					!reflect.DeepEqual(formatQueryRowsForParity(gotRes.Rows), formatQueryRowsForParity(wantNoRadix.Rows)) {
					t.Fatalf("%s split parity mismatch:\ngot:     %v\nnoSplit: %v\nnoRadix: %v",
						name, formatQueryRowsForParity(gotRes.Rows), formatQueryRowsForParity(wantNoSplit.Rows), formatQueryRowsForParity(wantNoRadix.Rows))
				}
			})
		}
	})

	// 2c. Float64 SUM/AVG cancellation-sensitive single-part test (>= 4 granules):
	//     verifies non-associative float64 SUM/AVG stays unsplit and matches sequential order.
	t.Run("float64_sum_avg_stays_unsplit_exact_cancellation", func(t *testing.T) {
		dir := t.TempDir()
		d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: dir})
		if err != nil {
			t.Fatalf("open db: %v", err)
		}
		mgr := collections.NewCollectionManager(d)
		defer func() {
			_ = mgr.Close()
			_ = d.Close()
			cleanupDB()
		}()
		var colOpts collections.CollectionOptions
		raw := `{
			"document_format":"json",
			"primary_layout":"column_shredded",
			"column_store":{
				"enabled":true,
				"retained_payload":"non-column",
				"profile_support":"benchmark-relaxed",
				"columns":[
					{"name":"kind","path":"kind","value_type":"string","dictionary":true,"nullable":true,"owner":"typed_column_part"},
					{"name":"did","path":"did","value_type":"string","dictionary":true,"nullable":true,"owner":"typed_column_part"},
					{"name":"val","path":"val","value_type":"double","nullable":true,"owner":"typed_column_part"}
				]
			}
		}`
		if err := json.Unmarshal([]byte(raw), &colOpts); err != nil {
			t.Fatalf("unmarshal options: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "flt", Options: colOpts}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("flt")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		const nRows = 40_960
		ids := make([][]byte, nRows)
		docs := make([][]byte, nRows)
		for r := 0; r < nRows; r++ {
			ids[r] = []byte(fmt.Sprintf("%016d", r+1))
			v := 0.0
			switch r {
			case 0:
				v = 1e16
			case 20_000:
				v = -1e16
			case 35_000:
				v = 1.0
			}
			b, _ := json.Marshal(map[string]any{"kind": "commit", "did": "did:cancel", "val": v})
			docs[r] = b
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
		plan := QueryPlan{
			CollectionName: "flt",
			Filter:         Eq(Field("kind"), Lit(StringValue("commit"))),
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{{Name: "did", Expr: Field("did")}},
				Aggs: []AggSpec{
					{Name: "s", Op: AggSum, Expr: Field("val")},
					{Name: "a", Op: AggAvg, Expr: Field("val")},
				},
			},
		}
		cp, err := Compile(col, mgr, plan, opts)
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		gotRes, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("Execute: %v", err)
		}
		if len(gotRes.Rows) != 1 || gotRes.Rows[0].Values[1].F64 != 1.0 {
			t.Fatalf("expected exact sequential cancellation sum=1.0, got %v", formatQueryRowsForParity(gotRes.Rows))
		}
	})

	// 3. Negative underflow error (MinInt64 - 100 -> "bigint out of range") must NOT be hidden by LIMIT 1 pruning!
	t.Run("underflow_error_never_hidden_by_prune", func(t *testing.T) {
		mgr, col, cleanup := openJSONBenchNestedPathCollection(t, 2, 60, func(part, row int) map[string]any {
			gid := row % 30
			did := fmt.Sprintf("did:err:%03d", gid)
			ts := int64(gid) * 1000
			if gid == 29 {
				if part == 0 {
					ts = math.MinInt64
				} else {
					ts = 100
				}
			} else if part == 1 {
				ts += 100_000
			}
			return makeBlueskyNestedDoc("commit", "create", "app.bsky.feed.post", did, ts, true, true, true)
		})
		defer cleanup()

		expr := funcExpr("DIV", subExpr(Field("min_ts"), Field("max_ts")), Lit(Int64Value(1000)))
		plan := QueryPlan{
			CollectionName: "bluesky",
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{{Name: "user_id", Expr: Field("did")}},
				Aggs: []AggSpec{
					{Name: "min_ts", Op: AggMin, Expr: Field("time_us")},
					{Name: "max_ts", Op: AggMax, Expr: Field("time_us")},
				},
			},
			OrderBy: []OrderBySpec{{Expr: expr, Desc: true}},
			Limit:   1,
		}
		cp, err := Compile(col, mgr, plan, opts)
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		_, errFast := cp.Execute(ctx)
		if errFast == nil || !strings.Contains(errFast.Error(), "out of range") {
			t.Fatalf("expected out of range error from fast path, got %v", errFast)
		}
	})

	// 4. DIV(MinInt64 - 0, -1) -> "bigint out of range" must NOT be hidden by LIMIT 1 pruning!
	t.Run("div_min_int64_by_neg1_error_never_hidden", func(t *testing.T) {
		mgr, col, cleanup := openJSONBenchNestedPathCollection(t, 2, 60, func(part, row int) map[string]any {
			gid := row % 30
			did := fmt.Sprintf("did:derr:%03d", gid)
			ts := int64(gid) * 1000
			if gid == 29 {
				if part == 0 {
					ts = math.MinInt64
				} else {
					ts = 0
				}
			} else if part == 1 {
				ts += 100_000
			}
			return makeBlueskyNestedDoc("commit", "create", "app.bsky.feed.post", did, ts, true, true, true)
		})
		defer cleanup()

		expr := funcExpr("DIV", subExpr(Field("min_ts"), Field("max_ts")), Lit(Int64Value(-1)))
		plan := QueryPlan{
			CollectionName: "bluesky",
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{{Name: "user_id", Expr: Field("did")}},
				Aggs: []AggSpec{
					{Name: "min_ts", Op: AggMin, Expr: Field("time_us")},
					{Name: "max_ts", Op: AggMax, Expr: Field("time_us")},
				},
			},
			OrderBy: []OrderBySpec{{Expr: expr, Desc: false}},
			Limit:   1,
		}
		cp, err := Compile(col, mgr, plan, opts)
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		_, errFast := cp.Execute(ctx)
		if errFast == nil || !strings.Contains(errFast.Error(), "out of range") {
			t.Fatalf("expected out of range error for DIV(MinInt64, -1), got %v", errFast)
		}
	})
}

func BenchmarkJSONBenchPath_Q1_Q3_Q5_AB(b *testing.B) {
	colls := []string{
		"app.bsky.feed.post",
		"app.bsky.feed.like",
		"app.bsky.feed.repost",
		"app.bsky.graph.follow",
		"app.bsky.actor.profile",
	}
	// 3 parts x 60K rows = 180K rows, 45K unique dids (realistic Bluesky shape
	// where surviving parts < CPU cores so granule split + Top-K prune both shine).
	const (
		numParts    = 3
		rowsPerPart = 60_000
		numDids     = 45_000
	)
	dids := make([]string, numDids)
	for i := range dids {
		dids[i] = fmt.Sprintf("did:plc:benchuser%06d", i)
	}
	mgr, col, cleanup := openJSONBenchNestedPathCollection(b, numParts, rowsPerPart, func(part, row int) map[string]any {
		idx := part*rowsPerPart + row
		kind := "commit"
		if idx%20 == 0 {
			kind = "identity"
		}
		op := "create"
		if idx%10 == 0 {
			op = "delete"
		}
		coll := colls[idx%len(colls)]
		did := dids[(idx*7)%numDids]
		ts := int64(1_730_000_000_000_000) + int64(idx%24)*3_600_000_000 + int64(idx%1000)*1_000_000 + int64(part)*10_000_000
		return makeBlueskyNestedDoc(kind, op, coll, did, ts, true, true, true)
	})
	defer cleanup()

	ctx := context.Background()
	opts := QueryOptions{
		NullSemantics: NullSemanticsSQL,
		Workers:       8,
	}

	runBench := func(b *testing.B, plan QueryPlan, hooks *radixSpillTestHooks) {
		cp, err := Compile(col, mgr, plan, opts)
		if err != nil {
			b.Fatalf("Compile: %v", err)
		}
		prev := radixTestHooks.Swap(hooks)
		defer radixTestHooks.Store(prev)
		// Warm up caches once.
		if _, err := cp.Execute(ctx); err != nil {
			b.Fatalf("warmup Execute: %v", err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := cp.Execute(ctx)
			if err != nil || len(res.Rows) == 0 {
				b.Fatalf("Execute: rows=%d err=%v", len(res.Rows), err)
			}
		}
	}

	b.Run("Q1_BEFORE_NoRadix", func(b *testing.B) {
		runBench(b, buildJSONBenchPathQ1Plan(), &radixSpillTestHooks{forceDisable: true})
	})
	b.Run("Q1_AFTER_RadixPathFix", func(b *testing.B) {
		runBench(b, buildJSONBenchPathQ1Plan(), nil)
	})
	b.Run("Q3_BEFORE_NoRadix", func(b *testing.B) {
		runBench(b, buildJSONBenchPathQ3Plan(), &radixSpillTestHooks{forceDisable: true})
	})
	b.Run("Q3_AFTER_RadixPathFix", func(b *testing.B) {
		runBench(b, buildJSONBenchPathQ3Plan(), nil)
	})
	b.Run("Q5_BEFORE_NoDiffPruneNoSplit", func(b *testing.B) {
		runBench(b, buildJSONBenchPathQ5Plan(3, false), &radixSpillTestHooks{
			forceDisableAggDiffPrune: true,
			forceDisablePartAggSplit: true,
		})
	})
	b.Run("Q5_AFTER_DiffPruneAndSplit", func(b *testing.B) {
		runBench(b, buildJSONBenchPathQ5Plan(3, false), nil)
	})
}
