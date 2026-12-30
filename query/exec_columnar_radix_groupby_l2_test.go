package query

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
)

func TestChooseRadixPartitionLayout_L2ScalingAndBudgets(t *testing.T) {
	radixTestHooks.Store(nil)
	defer radixTestHooks.Store(nil)

	// Unbounded memory defaults to 512 L2-resident partitions with 4 KiB staging slots.
	parts, buf := chooseRadixPartitionLayout(16, 0)
	if parts != 512 || buf != 4096 {
		t.Fatalf("unbounded: got (%d, %d), want (512, 4096)", parts, buf)
	}

	// >= 4 GiB scales up to 1024 partitions while staying well under maxMem/4.
	parts, buf = chooseRadixPartitionLayout(16, 4<<30)
	if parts != 1024 || buf != 4096 {
		t.Fatalf("4GiB/16w: got (%d, %d), want (1024, 4096)", parts, buf)
	}
	if int64(16)*int64(parts)*int64(buf) > (4<<30)/4 {
		t.Fatalf("4GiB/16w staging exceeds maxMem/4")
	}

	// 1 GiB / 16 workers uses 512 partitions.
	parts, buf = chooseRadixPartitionLayout(16, 1<<30)
	if parts != 512 || buf != 4096 {
		t.Fatalf("1GiB/16w: got (%d, %d), want (512, 4096)", parts, buf)
	}

	// Tight memory budgets must strictly bound workers * parts * buf <= maxMem/4
	// (down to the (8, 512) floor).
	for _, tc := range []struct {
		workers int
		maxMem  int64
	}{
		{4, 256 * 1024},
		{2, 64 * 1024},
		{8, 16 * 1024 * 1024},
		{32, 64 * 1024 * 1024},
		{64, 4 << 30},
	} {
		p, b := chooseRadixPartitionLayout(tc.workers, tc.maxMem)
		if p < radixMinPartitions || p&(p-1) != 0 {
			t.Fatalf("workers=%d maxMem=%d: invalid parts=%d", tc.workers, tc.maxMem, p)
		}
		if b < radixMinWorkerBufBytes {
			t.Fatalf("workers=%d maxMem=%d: invalid buf=%d", tc.workers, tc.maxMem, b)
		}
		if int64(tc.workers)*int64(p)*int64(b) > tc.maxMem/4 {
			t.Fatalf("workers=%d maxMem=%d: staging %d exceeds maxMem/4 (%d)",
				tc.workers, tc.maxMem, int64(tc.workers)*int64(p)*int64(b), tc.maxMem/4)
		}
	}

	// Ultra-tight floor (2 KiB).
	parts, buf = chooseRadixPartitionLayout(2, 2048)
	if parts != radixMinPartitions || buf != radixMinWorkerBufBytes {
		t.Fatalf("2KiB/2w: got (%d, %d), want (%d, %d)", parts, buf, radixMinPartitions, radixMinWorkerBufBytes)
	}

	// forcePartitions hook overrides partition count.
	for _, wantParts := range []int{16, 128, 512, 1024} {
		radixTestHooks.Store(&radixSpillTestHooks{forcePartitions: wantParts})
		p, _ := chooseRadixPartitionLayout(4, 0)
		if p != wantParts {
			t.Fatalf("forcePartitions=%d: got %d", wantParts, p)
		}
	}
}

func TestRadixPackedHeader_HashBitsAndMaskPreservation(t *testing.T) {
	hashes := []uint64{
		0,
		1,
		0xFFFFFFFFFFFFFFFF,
		radixHashInt64(123456789, false, 0),
		radixHashInt64Pair(-42, 987654321, 0, 0),
		radixHashString([]byte("https://example.com/path/12345"), false, 0),
		radixHashInt64Int64String(77, 19, []byte("query phrase"), 0, 0),
	}
	var buf [16]byte
	for _, h := range hashes {
		for m := 0; m < 256; m++ {
			mask := uint8(m)
			writeRadixRecordHeader(buf[:], true, uint64(mask), h)
			gotMask, gotH := readRadixRecordHeader(buf[:], true)
			if gotMask != uint64(mask) {
				t.Fatalf("packed mask mismatch: got=%d want=%d", gotMask, mask)
			}
			if radixH2(gotH) != radixH2(h) {
				t.Fatalf("packed H2 mismatch: got=%d want=%d (h=%#x)", radixH2(gotH), radixH2(h), h)
			}
			for shift := uint(4); shift <= 32; shift += 4 {
				bMask := (uint64(1) << shift) - 1
				if (gotH & bMask) != (h & bMask) {
					t.Fatalf("packed low %d bits mismatch: got=%#x want=%#x", shift, gotH&bMask, h&bMask)
				}
			}
		}

		// Unpacked 16-byte header preserves full 64-bit mask and full 64-bit hash.
		wideMask := uint64(0xA5A55A5AF00DFACE)
		writeRadixRecordHeader(buf[:], false, wideMask, h)
		gotMask, gotH := readRadixRecordHeader(buf[:], false)
		if gotMask != wideMask || gotH != h {
			t.Fatalf("unpacked header mismatch: got=(%#x, %#x) want=(%#x, %#x)", gotMask, gotH, wideMask, h)
		}
	}
}

func TestColumnarRadixGroupBy_PrecomputedHashAllShapesAnd1024Partitions(t *testing.T) {
	const numRows = 6000
	rows := make([]map[string]any, numRows)
	for i := 0; i < numRows; i++ {
		rec := map[string]any{
			"WatchID":         int64(10000 + (i % 1409)),
			"UserID":          int64(2000 + (i % 317)),
			"ClientIP":        int64(500 + (i % 113)),
			"SearchEngineID":  int64(i % 7),
			"IsRefresh":       int64(i & 1),
			"ResolutionWidth": int64(800 + (i%5)*160),
			"BigVal":          int64(i * 11),
			"Score":           float64((i%19)-9) * 0.75,
			"EventTime":       fmt.Sprintf("2013-07-15 %02d:%02d:%02d", (i/3600)%24, (i/60)%60, i%60),
			"SearchPhrase":    fmt.Sprintf("phrase-%04d", i%401),
			"URL":             fmt.Sprintf("https://example.org/p/%04d", i%523),
			"PlainTag":        fmt.Sprintf("pt-%04d", i%311),
		}
		if i%23 == 0 {
			rec["WatchID"] = nil
		}
		if i%29 == 0 {
			rec["ClientIP"] = nil
		}
		if i%31 == 0 {
			rec["SearchPhrase"] = nil
		}
		if i%37 == 0 {
			rec["URL"] = nil
		}
		if i%41 == 0 {
			rec["ResolutionWidth"] = nil
			rec["Score"] = nil
		}
		rows[i] = rec
	}
	fx := openCB4TestFixture(t, rows)
	defer fx.close()

	plans := []struct {
		name string
		plan QueryPlan
	}{
		{
			name: "Int64_WideUnpackedMask",
			// > 6 distinct agg input columns forces nullMaskBytes=4 (packHashMask=false, 16B header).
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "WatchID", Expr: Field("WatchID")}},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "c1", Op: AggCount, Expr: Field("UserID")},
						{Name: "c2", Op: AggCount, Expr: Field("ClientIP")},
						{Name: "c3", Op: AggCount, Expr: Field("SearchEngineID")},
						{Name: "s1", Op: AggSum, Expr: Field("IsRefresh")},
						{Name: "s2", Op: AggSum, Expr: Field("ResolutionWidth")},
						{Name: "s3", Op: AggSum, Expr: Field("BigVal")},
						{Name: "a1", Op: AggAvg, Expr: Field("Score")},
						{Name: "c4", Op: AggCount, Expr: Field("URL")},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("WatchID"), NullsLast: true},
				},
				Limit: 20,
			},
		},
		{
			name: "Int64Pair_MultiAgg",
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
					{Expr: Field("WatchID"), NullsLast: true},
					{Expr: Field("ClientIP"), NullsLast: true},
				},
				Limit: 20,
			},
		},
		{
			name: "SingleString_MultiAgg",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "s", Op: AggSum, Expr: Field("ResolutionWidth")},
						{Name: "mx", Op: AggMax, Expr: Field("Score")},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("URL"), NullsLast: true},
				},
				Limit: 20,
			},
		},
		{
			name: "Int64String_CountStar",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "UserID", Expr: Field("UserID")},
						{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
					},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("UserID"), NullsLast: true},
					{Expr: Field("SearchPhrase"), NullsLast: true},
				},
				Limit: 20,
			},
		},
		{
			name: "Int64Int64String_Extract",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "UserID", Expr: Field("UserID")},
						{Name: "m", Expr: Call("EXTRACT", Lit(StringValue("minute")), Field("EventTime"))},
						{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
					},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("UserID"), NullsLast: true},
					{Expr: Field("m"), NullsLast: true},
					{Expr: Field("SearchPhrase"), NullsLast: true},
				},
				Limit: 20,
			},
		},
	}

	configs := []struct {
		name      string
		maxMem    int64
		wantParts int
	}{
		{"Parts512_Default", 0, 512},
		{"Parts1024_LargeMem", 4 << 30, 1024},
		{"TightMem_RecursiveRepart", 64 * 1024, 0},
	}

	for _, tc := range plans {
		want, _, _ := runPlanWithRadixToggle(t, fx.colCol, fx.mgr, tc.plan, QueryOptions{
			NullSemantics: NullSemanticsSQL,
			Workers:       4,
		}, true)

		for _, cfg := range configs {
			t.Run(tc.name+"/"+cfg.name, func(t *testing.T) {
				got, _, tel := runPlanWithRadixToggle(t, fx.colCol, fx.mgr, tc.plan, QueryOptions{
					NullSemantics:  NullSemanticsSQL,
					Workers:        4,
					MaxMemoryBytes: cfg.maxMem,
				}, false)
				if !tel.usedRadix {
					t.Fatalf("expected radix path")
				}
				if cfg.wantParts > 0 && tel.partitions != cfg.wantParts {
					t.Fatalf("partitions=%d want=%d", tel.partitions, cfg.wantParts)
				}
				assertRowsExactMatch(t, tc.name+"/"+cfg.name, got, want, true)
			})
		}
	}
}

func TestColumnarRadixGroupBy_SampledPartitionLimitFastPathAndFallback(t *testing.T) {
	// Dataset 1: High-cardinality dataset (>= 2000 distinct groups) so sampled
	// partitions [0, 16) out of 512 easily yield >= K groups on Pass 1.
	const hcRows = 6000
	highCard := make([]map[string]any, hcRows)
	for i := 0; i < hcRows; i++ {
		rec := map[string]any{
			"WatchID":         int64(10000 + (i % 2500)),
			"UserID":          int64(1000 + (i % 2100)),
			"ClientIP":        int64(500 + (i % 97)),
			"SearchEngineID":  int64(i % 5),
			"IsRefresh":       int64(i & 1),
			"ResolutionWidth": int64(800 + (i%5)*160),
			"Score":           float64(i%17) * 0.5,
			"EventTime":       fmt.Sprintf("2013-07-15 %02d:%02d:00", (i/60)%24, i%60),
			"SearchPhrase":    fmt.Sprintf("sp-%04d", i%2100),
			"URL":             fmt.Sprintf("https://sample.example/u/%04d", i%2200),
			"PlainTag":        fmt.Sprintf("pt-%04d", i%2000),
		}
		if i%31 == 0 {
			rec["UserID"] = nil
		}
		if i%37 == 0 {
			rec["SearchPhrase"] = nil
		}
		if i%41 == 0 {
			rec["URL"] = nil
		}
		if i%43 == 0 {
			rec["ResolutionWidth"] = nil
		}
		highCard[i] = rec
	}
	fxHC := openCB4TestFixture(t, highCard)
	defer fxHC.close()

	// Build ground truth lookup maps from full non-radix execution and verify
	// that every row emitted by unordered LIMIT has 100% exact global aggregates.
	verifyUnorderedLimit := func(
		t *testing.T,
		fx cb4TestFixture,
		groupBy *GroupBySpec,
		filter *Expr,
		offset, limit int,
		opts QueryOptions,
		hooks *radixSpillTestHooks,
		wantSampledFast bool,
		wantSampledFallback bool,
		wantRowCount int,
	) {
		t.Helper()
		fullPlan := QueryPlan{
			Filter:  filter,
			GroupBy: groupBy,
		}
		baseOpts := opts
		baseOpts.MaxMemoryBytes = 0
		fullRows, fullStats, _ := runPlanWithRadixToggle(t, fx.colCol, fx.mgr, fullPlan, baseOpts, true)
		numKeys := len(groupBy.Keys)
		truth := make(map[string]Row, len(fullRows))
		for _, r := range fullRows {
			kb, _ := json.Marshal(r.Values[:numKeys])
			truth[string(kb)] = r
		}

		limitPlan := QueryPlan{
			Filter:  filter,
			GroupBy: groupBy,
			Offset:  offset,
			Limit:   limit,
		}
		var tel radixExecTelemetry
		h := radixSpillTestHooks{
			onComplete: func(s radixExecTelemetry) { tel = s },
		}
		if hooks != nil {
			h.forcePartitions = hooks.forcePartitions
			h.forceSampleParts = hooks.forceSampleParts
			h.onSpillDir = hooks.onSpillDir
		}
		radixTestHooks.Store(&h)
		defer radixTestHooks.Store(nil)

		cp, err := Compile(fx.colCol, fx.mgr, limitPlan, opts)
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		res, err := cp.Execute(context.Background())
		if err != nil {
			t.Fatalf("Execute: %v", err)
		}
		if !tel.usedRadix {
			t.Fatalf("expected radix path")
		}
		if wantSampledFast && !tel.sampledFastPath {
			t.Fatalf("expected sampledFastPath=true, got telemetry=%+v", tel)
		}
		if wantSampledFallback && !tel.sampledFallback {
			t.Fatalf("expected sampledFallback=true, got telemetry=%+v", tel)
		}
		if !wantSampledFast && tel.sampledFastPath {
			t.Fatalf("expected sampledFastPath=false, got telemetry=%+v", tel)
		}
		wantRowsExamined := fullStats.RowsExamined
		if wantSampledFallback {
			// Sampled pass + full radix fallback share one cumulative scanCount.
			wantRowsExamined = 2 * fullStats.RowsExamined
		}
		if res.Stats.RowsExamined != wantRowsExamined {
			t.Fatalf("RowsExamined got=%d want=%d", res.Stats.RowsExamined, wantRowsExamined)
		}
		if len(res.Rows) != wantRowCount {
			t.Fatalf("row count got=%d want=%d (telemetry=%+v)", len(res.Rows), wantRowCount, tel)
		}
		seen := make(map[string]bool, len(res.Rows))
		for i, r := range res.Rows {
			kb, _ := json.Marshal(r.Values[:numKeys])
			ks := string(kb)
			if seen[ks] {
				t.Fatalf("duplicate group %s at row %d", ks, i)
			}
			seen[ks] = true
			wantRow, ok := truth[ks]
			if !ok {
				t.Fatalf("unexpected group %s at row %d", ks, i)
			}
			assertRowsExactMatch(t, fmt.Sprintf("group_%s", ks), []Row{r}, []Row{wantRow}, true)
		}
	}

	opts4 := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4}

	// 1. Sampled fast path (>= K groups in sampled partitions) across all 5 shapes + OFFSET + filters.
	t.Run("FastPath_Int64_MultiAgg", func(t *testing.T) {
		verifyUnorderedLimit(t, fxHC, &GroupBySpec{
			Keys: []NamedExpr{{Name: "WatchID", Expr: Field("WatchID")}},
			Aggs: []AggSpec{
				{Name: "c", Op: AggCountStar},
				{Name: "s", Op: AggSum, Expr: Field("ResolutionWidth")},
				{Name: "a", Op: AggAvg, Expr: Field("Score")},
			},
		}, nil, 0, 10, opts4, nil, true, false, 10)
	})

	t.Run("FastPath_Int64Pair_OffsetLimit", func(t *testing.T) {
		verifyUnorderedLimit(t, fxHC, &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "WatchID", Expr: Field("WatchID")},
				{Name: "ClientIP", Expr: Field("ClientIP")},
			},
			Aggs: []AggSpec{
				{Name: "c", Op: AggCountStar},
				{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
			},
		}, nil, 4, 10, opts4, nil, true, false, 10)
	})

	t.Run("FastPath_SingleDictString_MultiAgg", func(t *testing.T) {
		verifyUnorderedLimit(t, fxHC, &GroupBySpec{
			Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
			Aggs: []AggSpec{
				{Name: "c", Op: AggCountStar},
				{Name: "s", Op: AggSum, Expr: Field("ResolutionWidth")},
			},
		}, nil, 0, 10, opts4, nil, true, false, 10)
	})

	t.Run("FastPath_SinglePlainString_CountStar", func(t *testing.T) {
		verifyUnorderedLimit(t, fxHC, &GroupBySpec{
			Keys: []NamedExpr{{Name: "PlainTag", Expr: Field("PlainTag")}},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		}, nil, 0, 10, opts4, nil, true, false, 10)
	})

	t.Run("FastPath_Int64String_Q17_Filtered", func(t *testing.T) {
		verifyUnorderedLimit(t, fxHC, &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "UserID", Expr: Field("UserID")},
				{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
			},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		}, Bin(OpNeq, Field("SearchEngineID"), Lit(Int64Value(0))), 0, 10, opts4, nil, true, false, 10)
	})

	t.Run("FastPath_Int64Int64String_Extract", func(t *testing.T) {
		verifyUnorderedLimit(t, fxHC, &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "UserID", Expr: Field("UserID")},
				{Name: "m", Expr: Call("EXTRACT", Lit(StringValue("minute")), Field("EventTime"))},
				{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
			},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		}, nil, 0, 10, opts4, nil, true, false, 10)
	})

	// 2. Fallback (< K groups in sampled partitions -> clean full scan parity).
	// Low-cardinality + skewed dataset (only 8 distinct keys, heavily skewed).
	const lcRows = 3000
	lowCard := make([]map[string]any, lcRows)
	for i := 0; i < lcRows; i++ {
		k := int64(i % 8)
		if i%10 < 7 {
			k = 0 // heavy skew on key 0
		}
		var u any = k
		var sp any = fmt.Sprintf("skew-%d", k)
		if k == 7 {
			u = nil
			sp = nil
		}
		lowCard[i] = map[string]any{
			"WatchID":         int64(i),
			"UserID":          u,
			"ClientIP":        k,
			"SearchEngineID":  int64(i % 3),
			"IsRefresh":       int64(i & 1),
			"ResolutionWidth": int64(1024),
			"Score":           float64(k),
			"EventTime":       "2013-07-15 12:00:00",
			"SearchPhrase":    sp,
			"URL":             fmt.Sprintf("https://skew.example/%d", k),
			"PlainTag":        fmt.Sprintf("t-%d", k),
		}
	}
	fxLC := openCB4TestFixture(t, lowCard)
	defer fxLC.close()

	t.Run("Fallback_TotalGroupsLessThanLimit", func(t *testing.T) {
		// 8 total groups < LIMIT 10 -> sampled pass yields < 10 -> clean fallback returns all 8 exact groups.
		verifyUnorderedLimit(t, fxLC, &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "UserID", Expr: Field("UserID")},
				{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
			},
			Aggs: []AggSpec{
				{Name: "c", Op: AggCountStar},
				{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
			},
		}, nil, 0, 10, opts4, nil, false, true, 8)
	})

	t.Run("Fallback_OffsetPlusLimitExceedsTotalGroups", func(t *testing.T) {
		// 8 total groups, OFFSET 5 LIMIT 10 -> fallback returns exact 3 remaining groups.
		verifyUnorderedLimit(t, fxLC, &GroupBySpec{
			Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		}, nil, 5, 10, opts4, nil, false, true, 3)
	})

	t.Run("Fallback_SkewedSampleMissesTarget", func(t *testing.T) {
		// Force sampleParts=1 out of 512 on highCard with LIMIT 25:
		// partition 0 has ~2500/512 ≈ 5 groups (< 25), forcing fallback to full scan which returns exact 25.
		verifyUnorderedLimit(t, fxHC, &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "UserID", Expr: Field("UserID")},
				{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
			},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		}, nil, 0, 25, opts4, &radixSpillTestHooks{forcePartitions: 512, forceSampleParts: 1}, false, true, 25)
	})

	// 3. Empty collection and 0-match filter must finish in 1 pass without fallback.
	t.Run("EmptyCollectionAndZeroMatchFilter", func(t *testing.T) {
		plan := QueryPlan{
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{
					{Name: "UserID", Expr: Field("UserID")},
					{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
				},
				Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
			},
			Limit: 10,
		}
		gotEmpty, _, _ := runPlanWithRadixToggle(t, fxHC.empty, fxHC.mgr, plan, opts4, false)
		if len(gotEmpty) != 0 {
			t.Fatalf("empty: rows=%d want 0", len(gotEmpty))
		}

		zeroPlan := plan
		zeroPlan.Filter = Bin(OpEq, Field("WatchID"), Lit(Int64Value(-999999)))
		gotZero, _, telZero := runPlanWithRadixToggle(t, fxHC.colCol, fxHC.mgr, zeroPlan, opts4, false)
		if len(gotZero) != 0 || !telZero.sampledFastPath || telZero.sampledFallback {
			t.Fatalf("zero-match: rows=%d tel=%+v", len(gotZero), telZero)
		}
	})

	// 4. SELECT DISTINCT over PostProject + LIMIT must NOT sample (distinct collapses groups).
	t.Run("DistinctDisablesSampling", func(t *testing.T) {
		plan := QueryPlan{
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{{Name: "UserID", Expr: Field("UserID")}},
				Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
			},
			PostProject: []NamedExpr{{Name: "c", Expr: Field("c")}},
			Distinct:    true,
			Limit:       5,
		}
		got, _, tel := runPlanWithRadixToggle(t, fxHC.colCol, fxHC.mgr, plan, opts4, false)
		if !tel.usedRadix || tel.sampledFastPath || tel.sampledFallback {
			t.Fatalf("DISTINCT should not use sampled path: tel=%+v", tel)
		}
		if len(got) == 0 || len(got) > 5 {
			t.Fatalf("DISTINCT rows=%d", len(got))
		}
	})

	// 5. Tight MaxMemoryBytes and MaxScanDocs under unordered LIMIT: zero spill leaks & proper errors.
	t.Run("TightMemoryAndScanLimit", func(t *testing.T) {
		var dirMu sync.Mutex
		var spillDirs []string
		verifyUnorderedLimit(t, fxHC, &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "WatchID", Expr: Field("WatchID")},
				{Name: "ClientIP", Expr: Field("ClientIP")},
			},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		}, nil, 0, 10, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        2,
			MaxMemoryBytes: 128 * 1024,
		}, &radixSpillTestHooks{
			onSpillDir: func(dir string) {
				dirMu.Lock()
				spillDirs = append(spillDirs, dir)
				dirMu.Unlock()
			},
		}, false, false, 10)
		for _, d := range spillDirs {
			if _, err := os.Stat(d); !os.IsNotExist(err) {
				t.Fatalf("leaked spill dir: %s", d)
			}
		}

		// Tight memory that still allows >= 32 partitions (64 parts -> 16 sampled)
		// must succeed on the sampled fast path with zero spill leaks.
		spillDirs = nil
		verifyUnorderedLimit(t, fxHC, &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "WatchID", Expr: Field("WatchID")},
				{Name: "ClientIP", Expr: Field("ClientIP")},
			},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		}, nil, 0, 10, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        2,
			MaxMemoryBytes: 512 * 1024,
		}, &radixSpillTestHooks{
			onSpillDir: func(dir string) {
				dirMu.Lock()
				spillDirs = append(spillDirs, dir)
				dirMu.Unlock()
			},
		}, true, false, 10)
		for _, d := range spillDirs {
			if _, err := os.Stat(d); !os.IsNotExist(err) {
				t.Fatalf("leaked spill dir (sampled tight mem): %s", d)
			}
		}

		// MaxScanDocs enforced on sampled pass.
		scanPlan := QueryPlan{
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{
					{Name: "UserID", Expr: Field("UserID")},
					{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
				},
				Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
			},
			Limit: 10,
		}
		cp, err := Compile(fxHC.colCol, fxHC.mgr, scanPlan, QueryOptions{
			NullSemantics: NullSemanticsSQL,
			Workers:       4,
			MaxScanDocs:   50,
		})
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		if _, err := cp.Execute(context.Background()); !errors.Is(err, ErrScanLimitExceeded) {
			t.Fatalf("MaxScanDocs got err=%v want ErrScanLimitExceeded", err)
		}
	})
}

func makeRadixL2BenchFixture(b *testing.B, nRows int) cb4TestFixture {
	b.Helper()
	rows := make([]map[string]any, nRows)
	for i := 0; i < nRows; i++ {
		rows[i] = map[string]any{
			"WatchID":         int64(1000000 + (i % (nRows / 2))),
			"UserID":          int64(500000 + (i % (nRows / 3))),
			"ClientIP":        int64(167772160 + (i % 4096)),
			"SearchEngineID":  int64(i % 7),
			"IsRefresh":       int64(i & 1),
			"ResolutionWidth": int64(800 + (i%5)*160),
			"EventTime":       fmt.Sprintf("2013-07-15 %02d:%02d:%02d", (i/3600)%24, (i/60)%60, i%60),
			"SearchPhrase":    fmt.Sprintf("search-phrase-key-%06d", i%(nRows/4)),
			"URL":             fmt.Sprintf("https://example.org/item/%06d/page.html", i%(nRows/2)),
		}
	}
	return openCB4TestFixture(b, rows)
}

func BenchmarkRadixGroupBy_L2Partitions_Int64Pair(b *testing.B) {
	fx := makeRadixL2BenchFixture(b, 200000)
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

	for _, parts := range []int{128, 512, 1024} {
		b.Run(fmt.Sprintf("Parts%d", parts), func(b *testing.B) {
			radixTestHooks.Store(&radixSpillTestHooks{forcePartitions: parts})
			defer radixTestHooks.Store(nil)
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
		})
	}
}

func BenchmarkRadixGroupBy_L2Partitions_SingleString(b *testing.B) {
	fx := makeRadixL2BenchFixture(b, 200000)
	defer fx.close()

	plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
		OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}},
		Limit:   10,
	}

	for _, parts := range []int{128, 512, 1024} {
		b.Run(fmt.Sprintf("Parts%d", parts), func(b *testing.B) {
			radixTestHooks.Store(&radixSpillTestHooks{forcePartitions: parts})
			defer radixTestHooks.Store(nil)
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
		})
	}
}

func BenchmarkRadixGroupBy_L2Partitions_Int64Int64String(b *testing.B) {
	fx := makeRadixL2BenchFixture(b, 200000)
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

	for _, parts := range []int{128, 512, 1024} {
		b.Run(fmt.Sprintf("Parts%d", parts), func(b *testing.B) {
			radixTestHooks.Store(&radixSpillTestHooks{forcePartitions: parts})
			defer radixTestHooks.Store(nil)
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
		})
	}
}

func BenchmarkRadixGroupBy_NoOrderByLimit10(b *testing.B) {
	fx := makeRadixL2BenchFixture(b, 200000)
	defer fx.close()

	plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "UserID", Expr: Field("UserID")},
				{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
			},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
		Limit: 10,
	}

	for _, tc := range []struct {
		name  string
		hooks *radixSpillTestHooks
	}{
		{"Sampled_16of512", &radixSpillTestHooks{forcePartitions: 512}},
		{"Sampled_32of1024", &radixSpillTestHooks{forcePartitions: 1024}},
		{"FullNoSample_512", &radixSpillTestHooks{forcePartitions: 512, forceSampleParts: 512}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			radixTestHooks.Store(tc.hooks)
			defer radixTestHooks.Store(nil)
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
		})
	}
}
