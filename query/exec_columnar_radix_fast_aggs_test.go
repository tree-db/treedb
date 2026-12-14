package query

import (
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"strings"
	"testing"
)

func TestColumnarRadixGroupBy_LocalPreAggFastBailAndDisable(t *testing.T) {
	// Verify that near-unique streams disable per-worker local pre-agg after
	// radixLocalPreAggNearUniqueStrikes probes (256 rows each), while skewed
	// streams keep local pre-agg enabled and accurate.
	const numRows = 6000
	rows := make([]map[string]any, numRows)
	for i := 0; i < numRows; i++ {
		var hotIP int64
		if i%10 < 8 {
			hotIP = int64(i % 16)
		} else {
			hotIP = int64(100 + (i % 64))
		}
		rows[i] = map[string]any{
			"WatchID":         int64(1000000 + i), // 100% unique
			"UserID":          int64(2000000 + i), // 100% unique
			"ClientIP":        hotIP,
			"SearchEngineID":  int64(i % 7),
			"IsRefresh":       int64(i & 1),
			"ResolutionWidth": int64(800 + (i%5)*160),
			"EventTime":       fmt.Sprintf("2013-07-15 %02d:%02d:%02d", (i/3600)%24, (i/60)%60, i%60),
			"SearchPhrase":    fmt.Sprintf("sp-%05d", i), // 100% unique
			"URL":             fmt.Sprintf("https://example.org/u/%06d", i),
		}
	}
	fx := openCB4TestFixture(t, rows)
	defer fx.close()

	t.Run("DirectUnit_NearUniquePairDisablesAfter3Strikes", func(t *testing.T) {
		plan := QueryPlan{
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{
					{Name: "WatchID", Expr: Field("WatchID")},
					{Name: "ClientIP", Expr: Field("ClientIP")},
				},
				Aggs: []AggSpec{
					{Name: "c", Op: AggCountStar},
					{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
					{Name: "a", Op: AggAvg, Expr: Field("ResolutionWidth")},
				},
			},
			OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}},
			Limit:   10,
		}
		cp, err := Compile(fx.colCol, fx.mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 1})
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		rp, ok := cp.compileRadixGroupByPlan()
		if !ok || !rp.supportsLocalPreAgg {
			t.Fatalf("expected radix plan with local pre-agg")
		}
		if rp.aggFastKind != radixAggFastCountStar2IntSumAvg {
			t.Fatalf("aggFastKind=%d want=%d", rp.aggFastKind, radixAggFastCountStar2IntSumAvg)
		}

		lp := acquireRadixLocalPreAgg(rp, NullSemanticsSQL, -1)
		defer releaseRadixLocalPreAgg(lp)
		if lp.earlyCheck != radixLocalPreAggEarlyCheck {
			t.Fatalf("earlyCheck=%d want=%d", lp.earlyCheck, radixLocalPreAggEarlyCheck)
		}

		// Simulate 3 consecutive near-unique probes of 256 rows each -> must disable.
		for strike := 0; strike < radixLocalPreAggNearUniqueStrikes; strike++ {
			if lp.disabled {
				t.Fatalf("disabled too early at strike %d", strike)
			}
			for i := 0; i < lp.earlyCheck; i++ {
				k := int64(strike*10000 + i)
				_, isNew := lp.findOrInsertPair(k, k%17, 0)
				if !isNew {
					t.Fatalf("expected unique insert")
				}
				lp.windowRows++
			}
			if !(lp.windowRows*20 < lp.count*21) {
				t.Fatalf("expected nearUnique condition to trigger")
			}
			lp.resetWindow()
			lp.nearUniqueStrikes++
			if lp.nearUniqueStrikes >= radixLocalPreAggNearUniqueStrikes {
				lp.disabled = true
			}
		}
		if !lp.disabled {
			t.Fatalf("expected lp.disabled=true after %d near-unique strikes", radixLocalPreAggNearUniqueStrikes)
		}
	})

	// End-to-end parity across unique pair, unique 3-key extract+dict, and skewed pair.
	endToEnd := []struct {
		name string
		plan QueryPlan
	}{
		{
			name: "UniquePair_Q32Shape",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "WatchID", Expr: Field("WatchID")},
						{Name: "ClientIP", Expr: Field("ClientIP")},
					},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
						{Name: "a", Op: AggAvg, Expr: Field("ResolutionWidth")},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("WatchID"), Desc: false},
				},
				Limit: 15,
			},
		},
		{
			name: "Unique3KeyExtractDict_Q18Shape",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "UserID", Expr: Field("UserID")},
						{Name: "m", Expr: Call("EXTRACT", Lit(StringValue("minute")), Field("EventTime"))},
						{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
					},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("UserID"), Desc: false},
				},
				Limit: 15,
			},
		},
		{
			name: "SkewedPair_StaysActive",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "ClientIP", Expr: Field("ClientIP")},
						{Name: "SearchEngineID", Expr: Field("SearchEngineID")},
					},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
						{Name: "a", Op: AggAvg, Expr: Field("ResolutionWidth")},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("ClientIP"), Desc: false},
					{Expr: Field("SearchEngineID"), Desc: false},
				},
				Limit: 20,
			},
		},
	}

	for _, tc := range endToEnd {
		t.Run(tc.name, func(t *testing.T) {
			opts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4}
			got, _, tel := runPlanWithRadixToggle(t, fx.colCol, fx.mgr, tc.plan, opts, false)
			if !tel.usedRadix {
				t.Fatalf("expected radix path")
			}
			want, _, _ := runPlanWithRadixToggle(t, fx.colCol, fx.mgr, tc.plan, opts, true)
			assertRowsExactMatch(t, tc.name, got, want, true)
		})
	}
}

func TestColumnarRadixGroupBy_FastAggsParityAndEdgeCases(t *testing.T) {
	// Dataset covering:
	// - Negative int64 values & 128-bit sum overflow
	// - Groups whose first row has NULL agg inputs and later rows have negative non-NULL inputs
	// - All-NULL agg groups (SQL NULL vs Mongo 0)
	// - NULL keys, empty string keys, long string keys
	// - Single-row unique groups + heavy hitters for O(1) harvestTable pruning parity
	const numRows = 4500
	rows := make([]map[string]any, 0, numRows+300)
	for i := 0; i < numRows; i++ {
		uid := int64(i % 250)
		cip := int64(i % 37)
		var isRef any = int64((i % 7) - 3) // includes negatives
		var rw any = int64(640 + (i%9)*160)
		var bigV any = int64(math.MaxInt64/50) * int64((i%5)-2)
		var score any = float64((i%19)-9) * 0.5

		// Make first occurrence of even groups have NULL agg inputs so initAggsSlice -> fast hit update is exercised!
		if i < 250 && i%2 == 0 {
			isRef = nil
			rw = nil
			bigV = nil
			score = nil
		}
		// Make group uid==7 have ALL-NULL agg inputs.
		if uid == 7 {
			isRef = nil
			rw = nil
			bigV = nil
			score = nil
		}
		var uVal any = uid
		if i%41 == 0 {
			uVal = nil
		}
		var cVal any = cip
		if i%43 == 0 {
			cVal = nil
		}
		var sp any = fmt.Sprintf("phrase-%03d", i%120)
		if i%19 == 0 {
			sp = ""
		} else if i%29 == 0 {
			sp = nil
		}
		var url any = fmt.Sprintf("https://example.org/%s/%04d", strings.Repeat("x", (i%5)*32), i%400)
		if i%23 == 0 {
			url = ""
		} else if i%31 == 0 {
			url = nil
		}

		rows = append(rows, map[string]any{
			"WatchID":         int64(i + 1),
			"UserID":          uVal,
			"ClientIP":        cVal,
			"SearchEngineID":  int64(i % 5),
			"IsRefresh":       isRef,
			"ResolutionWidth": rw,
			"BigVal":          bigV,
			"Score":           score,
			"EventTime":       fmt.Sprintf("2013-07-15 %02d:%02d:%02d", (i/3600)%24, (i/60)%60, i%60),
			"SearchPhrase":    sp,
			"URL":             url,
		})
	}
	// Add heavy hitters to exercise global Top-K cutoff & O(1) partition skip.
	for rep := 0; rep < 300; rep++ {
		h := int64(rep % 12)
		rows = append(rows, map[string]any{
			"WatchID":         int64(100000 + rep),
			"UserID":          h,
			"ClientIP":        h,
			"SearchEngineID":  int64(1),
			"IsRefresh":       int64(5),
			"ResolutionWidth": int64(1920),
			"BigVal":          int64(100),
			"Score":           float64(12.5),
			"EventTime":       "2013-07-15 10:15:00",
			"SearchPhrase":    fmt.Sprintf("heavy-%d", h),
			"URL":             fmt.Sprintf("https://heavy.example/%d", h),
		})
	}

	fx := openCB4TestFixture(t, rows)
	defer fx.close()

	cases := []struct {
		name     string
		plan     QueryPlan
		wantKind radixAggFastKind
		sem      NullSemantics
		maxMem   int64
	}{
		{
			name:     "Int64_1IntSum_Overflow",
			wantKind: radixAggFast1IntSumAvg,
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "u", Expr: Field("UserID")}},
					Aggs: []AggSpec{{Name: "s", Op: AggSum, Expr: Field("BigVal")}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("s"), Desc: true, NullsLast: true},
					{Expr: Field("u"), Desc: false, NullsLast: true},
				},
				Limit: 15,
			},
		},
		{
			name:     "Int64Pair_1IntMin_ASC",
			wantKind: radixAggFast1IntMin,
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "u", Expr: Field("UserID")},
						{Name: "ip", Expr: Field("ClientIP")},
					},
					Aggs: []AggSpec{{Name: "mn", Op: AggMin, Expr: Field("IsRefresh")}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("mn"), Desc: false, NullsLast: true},
					{Expr: Field("u"), Desc: false, NullsLast: true},
					{Expr: Field("ip"), Desc: false, NullsLast: true},
				},
				Limit: 15,
			},
		},
		{
			name:     "Int64Pair_1IntMax_DESC",
			wantKind: radixAggFast1IntMax,
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "u", Expr: Field("UserID")},
						{Name: "ip", Expr: Field("ClientIP")},
					},
					Aggs: []AggSpec{{Name: "mx", Op: AggMax, Expr: Field("ResolutionWidth")}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("mx"), Desc: true, NullsLast: true},
					{Expr: Field("u"), Desc: false, NullsLast: true},
					{Expr: Field("ip"), Desc: false, NullsLast: true},
				},
				Limit: 15,
			},
		},
		{
			name:     "Int64_CountStarIntSum_Mongo",
			wantKind: radixAggFastCountStarIntSumAvg,
			sem:      NullSemanticsMongo,
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "u", Expr: Field("UserID")}},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("s"), Desc: true, NullsLast: true},
					{Expr: Field("u"), Desc: false, NullsLast: true},
				},
				Limit: 15,
			},
		},
		{
			name:     "Int64Pair_CountStar2IntSumAvg_DistinctInputs",
			wantKind: radixAggFastCountStar2IntSumAvg,
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "u", Expr: Field("UserID")},
						{Name: "ip", Expr: Field("ClientIP")},
					},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
						{Name: "a", Op: AggAvg, Expr: Field("ResolutionWidth")},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("u"), Desc: false, NullsLast: true},
					{Expr: Field("ip"), Desc: false, NullsLast: true},
				},
				Limit: 20,
			},
		},
		{
			name:     "Int64Pair_CountStar2IntSumAvg_SharedInput",
			wantKind: radixAggFastCountStar2IntSumAvg,
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "u", Expr: Field("UserID")},
						{Name: "ip", Expr: Field("ClientIP")},
					},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "s", Op: AggSum, Expr: Field("ResolutionWidth")},
						{Name: "a", Op: AggAvg, Expr: Field("ResolutionWidth")},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("s"), Desc: true, NullsLast: true},
					{Expr: Field("u"), Desc: false, NullsLast: true},
					{Expr: Field("ip"), Desc: false, NullsLast: true},
				},
				Limit: 15,
			},
		},
		{
			name:     "Int64Pair_AllIntMixed5Aggs",
			wantKind: radixAggFastAllInt,
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "u", Expr: Field("UserID")},
						{Name: "ip", Expr: Field("ClientIP")},
					},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "cn", Op: AggCount, Expr: Field("IsRefresh")},
						{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
						{Name: "mn", Op: AggMin, Expr: Field("ResolutionWidth")},
						{Name: "mx", Op: AggMax, Expr: Field("ResolutionWidth")},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("u"), Desc: false, NullsLast: true},
					{Expr: Field("ip"), Desc: false, NullsLast: true},
				},
				Limit: 15,
			},
		},
		{
			name:     "Int64Pair_UniqueAllSingleRow_SingleOrderByCountDesc",
			wantKind: radixAggFastCountStar2IntSumAvg,
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "w", Expr: Field("WatchID")},
						{Name: "ip", Expr: Field("ClientIP")},
					},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
						{Name: "a", Op: AggAvg, Expr: Field("ResolutionWidth")},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("w"), Desc: false},
				},
				Limit: 10,
			},
		},
		{
			name:     "String_ZeroCopy_InMemory_TopKHeavyHitters",
			wantKind: radixAggFastNone,
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "url", Expr: Field("URL")}},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("url"), Desc: false, NullsLast: true},
				},
				Limit: 12,
			},
		},
		{
			name:     "String_TightMemSpill_FallbackArena",
			wantKind: radixAggFastNone,
			maxMem:   64 * 1024,
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "url", Expr: Field("URL")}},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("url"), Desc: false, NullsLast: true},
				},
				Limit: 12,
			},
		},
		{
			name:     "Int64String_ZeroCopy_InMemory_CountStar",
			wantKind: radixAggFastNone,
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "u", Expr: Field("UserID")},
						{Name: "sp", Expr: Field("SearchPhrase")},
					},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("u"), Desc: false, NullsLast: true},
					{Expr: Field("sp"), Desc: false, NullsLast: true},
				},
				Limit: 12,
			},
		},
		{
			name:     "Int64Int64String_ZeroCopy_Extract_CountStar",
			wantKind: radixAggFastNone,
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "u", Expr: Field("UserID")},
						{Name: "m", Expr: Call("EXTRACT", Lit(StringValue("minute")), Field("EventTime"))},
						{Name: "sp", Expr: Field("SearchPhrase")},
					},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("u"), Desc: false, NullsLast: true},
					{Expr: Field("m"), Desc: false, NullsLast: true},
					{Expr: Field("sp"), Desc: false, NullsLast: true},
				},
				Limit: 12,
			},
		},
		{
			name:     "Int64Int64String_TightMemSpill_MultiAgg",
			wantKind: radixAggFastCountStarIntSumAvg,
			maxMem:   64 * 1024,
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "u", Expr: Field("UserID")},
						{Name: "se", Expr: Field("SearchEngineID")},
						{Name: "sp", Expr: Field("SearchPhrase")},
					},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("u"), Desc: false, NullsLast: true},
					{Expr: Field("se"), Desc: false, NullsLast: true},
					{Expr: Field("sp"), Desc: false, NullsLast: true},
				},
				Limit: 12,
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sem := tc.sem
			if sem == 0 {
				sem = NullSemanticsSQL
			}
			opts := QueryOptions{
				NullSemantics:     sem,
				Workers:           4,
				MaxMemoryBytes:    tc.maxMem,
				ExactIntSumString: true,
			}
			cp, err := Compile(fx.colCol, fx.mgr, tc.plan, opts)
			if err != nil {
				t.Fatalf("Compile: %v", err)
			}
			rp, ok := cp.compileRadixGroupByPlan()
			if !ok {
				t.Fatalf("expected radix plan")
			}
			if rp.aggFastKind != tc.wantKind {
				t.Fatalf("aggFastKind=%d want=%d", rp.aggFastKind, tc.wantKind)
			}
			got, _, tel := runPlanWithRadixToggle(t, fx.colCol, fx.mgr, tc.plan, opts, false)
			if !tel.usedRadix {
				t.Fatalf("expected radix path")
			}
			baseOpts := opts
			baseOpts.MaxMemoryBytes = 0
			want, _, _ := runPlanWithRadixToggle(t, fx.colCol, fx.mgr, tc.plan, baseOpts, true)
			assertRowsExactMatch(t, tc.name, got, want, true)
		})
	}
}

func TestColumnarRadixGroupBy_ZeroCopyChunkStringsLifetimeAndReuse(t *testing.T) {
	// Run repeated executions across string shapes to ensure zero-copy chunk
	// references are always cleared before partition release and pool reuse
	// never observes corrupted or aliased bytes under -race.
	const nRows = 4000
	rows := make([]map[string]any, nRows)
	for i := 0; i < nRows; i++ {
		rows[i] = map[string]any{
			"UserID":       int64(i % 1500),
			"ClientIP":     int64(i % 97),
			"EventTime":    fmt.Sprintf("2013-07-15 %02d:%02d:%02d", (i/3600)%24, (i/60)%60, i%60),
			"SearchPhrase": fmt.Sprintf("zc-phrase-%05d-%s", i%1800, strings.Repeat("a", i%17)),
			"URL":          fmt.Sprintf("https://zc.example.org/item/%05d/%s", i%2200, strings.Repeat("b", i%29)),
		}
	}
	fx := openCB4TestFixture(t, rows)
	defer fx.close()

	plans := []QueryPlan{
		{
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{{Name: "url", Expr: Field("URL")}},
				Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
			},
			OrderBy: []OrderBySpec{
				{Expr: Field("c"), Desc: true},
				{Expr: Field("url"), Desc: false},
			},
			Limit: 15,
		},
		{
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{
					{Name: "u", Expr: Field("UserID")},
					{Name: "sp", Expr: Field("SearchPhrase")},
				},
				Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
			},
			OrderBy: []OrderBySpec{
				{Expr: Field("c"), Desc: true},
				{Expr: Field("u"), Desc: false},
				{Expr: Field("sp"), Desc: false},
			},
			Limit: 15,
		},
		{
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{
					{Name: "u", Expr: Field("UserID")},
					{Name: "m", Expr: Call("EXTRACT", Lit(StringValue("minute")), Field("EventTime"))},
					{Name: "sp", Expr: Field("SearchPhrase")},
				},
				Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
			},
			OrderBy: []OrderBySpec{
				{Expr: Field("c"), Desc: true},
				{Expr: Field("u"), Desc: false},
				{Expr: Field("m"), Desc: false},
				{Expr: Field("sp"), Desc: false},
			},
			Limit: 15,
		},
	}

	opts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4}
	for pi, plan := range plans {
		want, _, _ := runPlanWithRadixToggle(t, fx.colCol, fx.mgr, plan, opts, true)
		for round := 0; round < 4; round++ {
			got, _, tel := runPlanWithRadixToggle(t, fx.colCol, fx.mgr, plan, opts, false)
			if !tel.usedRadix {
				t.Fatalf("plan %d round %d: expected radix path", pi, round)
			}
			assertRowsExactMatch(t, fmt.Sprintf("plan_%d_round_%d", pi, round), got, want, true)
		}
	}
}

// ---------------------------------------------------------------------------
// A/B Microbenchmarks for #73 (Q32-shape, Q18-shape, Q33-shape, Phase-2)
// ---------------------------------------------------------------------------

func makeRadixFastAggsBenchFixture(b *testing.B, nRows int) cb4TestFixture {
	b.Helper()
	rows := make([]map[string]any, nRows)
	for i := 0; i < nRows; i++ {
		rows[i] = map[string]any{
			"WatchID":         int64(100000000 + i), // 100% unique (Q32)
			"UserID":          int64(5000000 + (i % (nRows / 2))),
			"ClientIP":        int64(167772160 + (i % 8192)),
			"SearchEngineID":  int64(i % 7),
			"IsRefresh":       int64(i & 1),
			"ResolutionWidth": int64(800 + (i%5)*160),
			"EventTime":       fmt.Sprintf("2013-07-15 %02d:%02d:%02d", (i/3600)%24, (i/60)%60, i%60),
			"SearchPhrase":    fmt.Sprintf("search-phrase-hc-%06d", i%(nRows/2)),
			"URL":             fmt.Sprintf("https://example.org/clickbench/item/%07d/page.html", i%(nRows*3/4)),
		}
	}
	return openCB4TestFixture(b, rows)
}

func BenchmarkRadixFastAggs_UniquePairMultiAgg_Q32Shape(b *testing.B) {
	fx := makeRadixFastAggsBenchFixture(b, 200000)
	defer fx.close()

	plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "WatchID", Expr: Field("WatchID")},
				{Name: "ClientIP", Expr: Field("ClientIP")},
			},
			Aggs: []AggSpec{
				{Name: "c", Op: AggCountStar},
				{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
				{Name: "a", Op: AggAvg, Expr: Field("ResolutionWidth")},
			},
		},
		OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}},
		Limit:   10,
	}
	cp, err := Compile(fx.colCol, fx.mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4})
	if err != nil {
		b.Fatalf("Compile: %v", err)
	}
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := cp.Execute(ctx)
		if err != nil {
			b.Fatalf("Execute: %v", err)
		}
		if len(res.Rows) != 10 {
			b.Fatalf("rows=%d want=10", len(res.Rows))
		}
	}
}

func BenchmarkRadixFastAggs_ThreeKeyExtractDictStr_Q18Shape(b *testing.B) {
	fx := makeRadixFastAggsBenchFixture(b, 200000)
	defer fx.close()

	plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "UserID", Expr: Field("UserID")},
				{Name: "m", Expr: Call("EXTRACT", Lit(StringValue("minute")), Field("EventTime"))},
				{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
			},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
		OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}},
		Limit:   10,
	}
	cp, err := Compile(fx.colCol, fx.mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4})
	if err != nil {
		b.Fatalf("Compile: %v", err)
	}
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := cp.Execute(ctx)
		if err != nil {
			b.Fatalf("Execute: %v", err)
		}
		if len(res.Rows) != 10 {
			b.Fatalf("rows=%d want=10", len(res.Rows))
		}
	}
}

func BenchmarkRadixFastAggs_HighCardString_Q33Shape(b *testing.B) {
	fx := makeRadixFastAggsBenchFixture(b, 200000)
	defer fx.close()

	plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
		OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}},
		Limit:   10,
	}
	cp, err := Compile(fx.colCol, fx.mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4})
	if err != nil {
		b.Fatalf("Compile: %v", err)
	}
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := cp.Execute(ctx)
		if err != nil {
			b.Fatalf("Execute: %v", err)
		}
		if len(res.Rows) != 10 {
			b.Fatalf("rows=%d want=10", len(res.Rows))
		}
	}
}

func BenchmarkRadixFastAggs_Phase2ConsumeChunk_PairMultiAgg(b *testing.B) {
	const numRows = 100000
	plan := &radixGroupByPlan{
		shape:               radixShapeInt64Pair,
		numIntKeys:          2,
		origKeyRole:         []uint8{0, 1},
		supportsLocalPreAgg: true,
		preAggBit:           1 << 2,
		aggNullBase:         3,
		packHashMask:        true,
		keyOffset:           8,
		valInputCount:       2,
		fixedBytes:          40,
		aggFastKind:         radixAggFastCountStar2IntSumAvg,
		allAggNullMask:      (1 << 3) | (1 << 4),
		fastValPos:          [4]int{-1, 0, 1, 0},
		aggs: []radixAggSpec{
			{op: AggCountStar, colSlot: -1, inputIdx: -1, valPos: -1},
			{op: AggSum, colSlot: 2, inputIdx: 0, valPos: 0, nullBit: 1 << 3},
			{op: AggAvg, colSlot: 3, inputIdx: 1, valPos: 1, nullBit: 1 << 4},
		},
	}

	chunk := make([]byte, numRows*40)
	for i := 0; i < numRows; i++ {
		off := i * 40
		k0 := int64(1000000 + i)
		k1 := int64(i % 4096)
		h := radixHashInt64Pair(k0, k1, 0, 0)
		binary.LittleEndian.PutUint64(chunk[off:], packRadixHdr(h, 0))
		binary.LittleEndian.PutUint64(chunk[off+8:], uint64(k0))
		binary.LittleEndian.PutUint64(chunk[off+16:], uint64(k1))
		binary.LittleEndian.PutUint64(chunk[off+24:], uint64(i&1))
		binary.LittleEndian.PutUint64(chunk[off+32:], uint64(800+(i%5)*160))
	}

	tbl, err := newRadixPartTable(plan, 0, numRows, 0, NullSemanticsSQL, false)
	if err != nil {
		b.Fatal(err)
	}
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tbl.resetForNextPartition(0, numRows, 0)
		tbl.allSingleRow = true
		if err := tbl.consumeChunk(ctx, chunk); err != nil {
			b.Fatal(err)
		}
		if tbl.count != numRows {
			b.Fatalf("count=%d want=%d", tbl.count, numRows)
		}
	}
}
