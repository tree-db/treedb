package query

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

func TestRadixLeadKeySample_UnitHelperAndOverflowSafety(t *testing.T) {
	// 1. Single value -> ColumnZoneOpEq
	single := radixLeadKeySample{
		useValueSet: true,
		contiguous:  true,
		values:      []int64{math.MinInt64},
		minVal:      math.MinInt64,
		maxVal:      math.MinInt64,
	}
	if !single.containsInt64(math.MinInt64) || single.containsInt64(math.MinInt64+1) || single.containsInt64(0) {
		t.Fatalf("single extreme min membership mismatch")
	}
	if single.allowsNull() {
		t.Fatalf("value-set sample must not allow NULL")
	}
	zps := single.zonePredicates("UserID")
	if len(zps) != 1 || zps[0].Op != collections.ColumnZoneOpEq || zps[0].IntVal != math.MinInt64 {
		t.Fatalf("single zonePredicates=%+v, want Eq(MinInt64)", zps)
	}

	// 2. Contiguous range crossing zero -> Gte + Lte
	contigVals := []int64{-2, -1, 0, 1, 2}
	contig := radixLeadKeySample{
		useValueSet: true,
		contiguous:  uint64(contigVals[len(contigVals)-1])-uint64(contigVals[0]) == uint64(len(contigVals)-1),
		values:      contigVals,
		minVal:      -2,
		maxVal:      2,
	}
	if !contig.contiguous {
		t.Fatalf("expected contiguous=true for [-2..2]")
	}
	for v := int64(-4); v <= 4; v++ {
		want := v >= -2 && v <= 2
		if got := contig.containsInt64(v); got != want {
			t.Fatalf("contig.containsInt64(%d)=%v want %v", v, got, want)
		}
	}
	zps = contig.zonePredicates("UserID")
	if len(zps) != 2 || zps[0].Op != collections.ColumnZoneOpGte || zps[0].IntVal != -2 ||
		zps[1].Op != collections.ColumnZoneOpLte || zps[1].IntVal != 2 {
		t.Fatalf("contig zonePredicates=%+v, want Gte(-2)+Lte(2)", zps)
	}

	// 3. Extreme non-contiguous values spanning full signed 64-bit domain (no overflow!)
	sparseVals := []int64{math.MinInt64, math.MinInt64 + 1, -100, 0, 42, math.MaxInt64 - 1, math.MaxInt64}
	sparse := radixLeadKeySample{
		useValueSet: true,
		contiguous:  uint64(sparseVals[len(sparseVals)-1])-uint64(sparseVals[0]) == uint64(len(sparseVals)-1),
		values:      sparseVals,
		minVal:      sparseVals[0],
		maxVal:      sparseVals[len(sparseVals)-1],
	}
	if sparse.contiguous {
		t.Fatalf("expected contiguous=false for full-domain sparse values")
	}
	for _, v := range sparseVals {
		if !sparse.containsInt64(v) {
			t.Fatalf("sparse missing member %d", v)
		}
	}
	for _, absent := range []int64{math.MinInt64 + 2, -101, -99, -1, 1, 41, 43, math.MaxInt64 - 2} {
		if sparse.containsInt64(absent) {
			t.Fatalf("sparse falsely matched non-member %d", absent)
		}
	}
	zps = sparse.zonePredicates("UserID")
	if len(zps) != 1 || zps[0].Op != collections.ColumnZoneOpIn || len(zps[0].IntSet) != len(sparseVals) {
		t.Fatalf("sparse zonePredicates=%+v, want In(%d)", zps, len(sparseVals))
	}
}

func buildRadixLimitSampleCollection(
	tb testing.TB,
	parts int,
	granulesPerPart int,
	rowsPerGranule int,
	genRow func(part, granule, rowInGranule, globalRow int) map[string]any,
) (*collections.Collection, *collections.CollectionManager, func()) {
	tb.Helper()

	opts := treedb.OptionsFor(treedb.ProfileDurable, tb.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		tb.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)

	colSpecJSON := `{
		"document_format": "json",
		"primary_layout": "row",
		"column_sidecars": {
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "UserID", "path": "UserID", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "ClientIP", "path": "ClientIP", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "CounterID", "path": "CounterID", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "IsRefresh", "path": "IsRefresh", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "Metric", "path": "Metric", "value_type": "double", "nullable": true, "owner": "typed_column_part"},
				{"name": "SearchPhrase", "path": "SearchPhrase", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"}
			]
		}
	}`
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(colSpecJSON), &colOpts); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "limit_sample_col",
		Options: colOpts,
	}); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("create collection: %v", err)
	}
	col, err := mgr.OpenCollection("limit_sample_col")
	if err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("open collection: %v", err)
	}

	rowsPerPart := granulesPerPart * rowsPerGranule
	ids := make([][]byte, rowsPerPart)
	docs := make([][]byte, rowsPerPart)
	globalRow := 0
	for p := 0; p < parts; p++ {
		for g := 0; g < granulesPerPart; g++ {
			for r := 0; r < rowsPerGranule; r++ {
				idx := g*rowsPerGranule + r
				ids[idx] = []byte(fmt.Sprintf("ls_%03d_%06d", p, idx))
				rec := genRow(p, g, r, globalRow)
				b, mErr := json.Marshal(rec)
				if mErr != nil {
					_ = mgr.Close()
					_ = cleanupDB()
					tb.Fatalf("marshal: %v", mErr)
				}
				docs[idx] = b
				globalRow++
			}
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			_ = mgr.Close()
			_ = cleanupDB()
			tb.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}

	return col, mgr, func() {
		_ = mgr.Close()
		_ = cleanupDB()
	}
}

func assertUnorderedLimitMatchesFullRef(
	t *testing.T,
	label string,
	col *collections.Collection,
	mgr *collections.CollectionManager,
	limitPlan QueryPlan,
	qOpts QueryOptions,
	hooks *radixSpillTestHooks,
) (*QueryResult, radixExecTelemetry, radixLeadSampleTestStats, bool) {
	t.Helper()

	var gotTel radixExecTelemetry
	var gotSampleStats radixLeadSampleTestStats
	var sawSampleStats atomic.Bool

	h := radixSpillTestHooks{
		onComplete: func(s radixExecTelemetry) { gotTel = s },
	}
	if hooks != nil {
		h.forcePartitions = hooks.forcePartitions
		h.forceSampleParts = hooks.forceSampleParts
	}
	radixTestHooks.Store(&h)
	sampleHook := func(st radixLeadSampleTestStats) {
		gotSampleStats = st
		sawSampleStats.Store(true)
	}
	radixLeadSampleStatsHook.Store(&sampleHook)

	cp, err := Compile(col, mgr, limitPlan, qOpts)
	if err != nil {
		radixTestHooks.Store(nil)
		radixLeadSampleStatsHook.Store(nil)
		t.Fatalf("%s Compile: %v", label, err)
	}
	res, err := cp.Execute(context.Background())
	radixTestHooks.Store(nil)
	radixLeadSampleStatsHook.Store(nil)
	if err != nil {
		t.Fatalf("%s Execute: %v", label, err)
	}

	fullPlan := limitPlan
	fullPlan.Limit = 0
	fullPlan.Offset = 0
	refOpts := qOpts
	refOpts.MaxScanDocs = 0
	refOpts.MaxMemoryBytes = 0
	wantAll, _, _ := runPlanWithRadixToggle(t, col, mgr, fullPlan, refOpts, true)

	wantCount := len(wantAll) - limitPlan.Offset
	if wantCount < 0 {
		wantCount = 0
	}
	if limitPlan.Limit > 0 && wantCount > limitPlan.Limit {
		wantCount = limitPlan.Limit
	}
	if len(res.Rows) != wantCount {
		t.Fatalf("%s: got %d rows, want %d (total full groups=%d, tel=%+v)", label, len(res.Rows), wantCount, len(wantAll), gotTel)
	}
	wantSet := make(map[string]int, len(wantAll))
	for _, r := range wantAll {
		wantSet[canonicalRowsKey(r)]++
	}
	seen := make(map[string]bool, len(res.Rows))
	for i, r := range res.Rows {
		k := canonicalRowsKey(r)
		if wantSet[k] == 0 {
			t.Fatalf("%s: row %d (%s) missing or aggregate mismatch vs full reference", label, i, k)
		}
		if seen[k] {
			t.Fatalf("%s: duplicate group returned: %s", label, k)
		}
		seen[k] = true
	}

	return res, gotTel, gotSampleStats, sawSampleStats.Load()
}

func TestRadixLeadKeyIntervalSample_ExactParityAndEdgeCases(t *testing.T) {
	pad := strings.Repeat("xy", 16)
	qOpts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4}

	// Dataset A: Multi-part clustered with NULLs, negatives, extreme int64s, and varied aggregates.
	col, mgr, cleanup := buildRadixLimitSampleCollection(t, 16, 4, 256, func(p, g, r, globalRow int) map[string]any {
		var uid any
		switch {
		case p == 0 && g == 0 && r < 16:
			uid = nil // NULL leading keys
		case p == 0 && g == 0 && r == 16:
			uid = int64(math.MinInt64)
		case p == 0 && g == 0 && r == 17:
			uid = int64(math.MinInt64 + 1)
		case p == 0 && g == 0 && r == 18:
			uid = int64(math.MaxInt64 - 1)
		case p == 0 && g == 0 && r == 19:
			uid = int64(math.MaxInt64)
		default:
			// Clustered per part, negative in parts 0..3, positive in parts 4..15.
			base := int64(p-4) * 1000
			uid = base + int64(g*16+(r%16))
		}
		var sp any = fmt.Sprintf("sp_%02d_%02d_%s", p, r%11, pad)
		if r%29 == 0 {
			sp = nil
		}
		cid := int64(10 + (r % 5))
		if g%2 == 0 && r%3 == 0 {
			cid = 62
		}
		return map[string]any{
			"UserID":       uid,
			"ClientIP":     int64(100 + (r % 19)),
			"CounterID":    cid,
			"IsRefresh":    int64((globalRow % 7) - 3),
			"Metric":       float64((globalRow%23)-11) * 0.25,
			"SearchPhrase": sp,
		}
	})
	defer cleanup()

	baseGB := &GroupBySpec{
		Keys: []NamedExpr{
			{Name: "UserID", Expr: Field("UserID")},
			{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
		},
		Aggs: []AggSpec{
			{Name: "c", Op: AggCountStar},
			{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
			{Name: "a", Op: AggAvg, Expr: Field("Metric")},
			{Name: "mn", Op: AggMin, Expr: Field("ClientIP")},
			{Name: "mx", Op: AggMax, Expr: Field("ClientIP")},
		},
	}

	t.Run("Unfiltered_Limit10_MultiAgg", func(t *testing.T) {
		_, tel, st, saw := assertUnorderedLimitMatchesFullRef(t, "Limit10", col, mgr, QueryPlan{
			GroupBy: baseGB,
			Limit:   10,
		}, qOpts, nil)
		if !tel.usedRadix || !tel.sampledFastPath || tel.sampledFallback {
			t.Fatalf("unexpected tel: %+v", tel)
		}
		if !saw || !st.usedValueSet || st.populateDictHashes {
			t.Fatalf("expected usedValueSet=true & populateDictHashes=false, saw=%v st=%+v", saw, st)
		}
	})

	t.Run("Offset5_Limit10", func(t *testing.T) {
		_, tel, st, saw := assertUnorderedLimitMatchesFullRef(t, "Offset5Limit10", col, mgr, QueryPlan{
			GroupBy: baseGB,
			Offset:  5,
			Limit:   10,
		}, qOpts, nil)
		if !tel.usedRadix || !tel.sampledFastPath || tel.sampledFallback {
			t.Fatalf("unexpected tel: %+v", tel)
		}
		if !saw || !st.usedValueSet || st.populateDictHashes {
			t.Fatalf("expected usedValueSet=true & populateDictHashes=false, saw=%v st=%+v", saw, st)
		}
	})

	t.Run("Boundary_Limit1_And_Limit64_And_Limit65", func(t *testing.T) {
		for _, tc := range []struct {
			limit        int
			wantValueSet bool
		}{
			{limit: 1, wantValueSet: true},
			{limit: 64, wantValueSet: true},
			{limit: 65, wantValueSet: false},
		} {
			_, tel, st, saw := assertUnorderedLimitMatchesFullRef(t, fmt.Sprintf("Limit%d", tc.limit), col, mgr, QueryPlan{
				GroupBy: baseGB,
				Limit:   tc.limit,
			}, qOpts, nil)
			if !tel.usedRadix || !tel.sampledFastPath {
				t.Fatalf("Limit %d: unexpected tel: %+v", tc.limit, tel)
			}
			if !saw || st.usedValueSet != tc.wantValueSet || st.populateDictHashes {
				t.Fatalf("Limit %d: saw=%v st=%+v wantValueSet=%v", tc.limit, saw, st, tc.wantValueSet)
			}
		}
	})

	t.Run("Filtered_NonDict_CounterID62", func(t *testing.T) {
		_, tel, st, saw := assertUnorderedLimitMatchesFullRef(t, "FilteredCounterID62", col, mgr, QueryPlan{
			Filter:  Eq(Field("CounterID"), Lit(Int64Value(62))),
			GroupBy: baseGB,
			Limit:   10,
		}, qOpts, nil)
		if !tel.usedRadix || !tel.sampledFastPath || tel.sampledFallback {
			t.Fatalf("unexpected tel: %+v", tel)
		}
		if !saw || !st.usedValueSet || st.populateDictHashes {
			t.Fatalf("expected usedValueSet=true & populateDictHashes=false, saw=%v st=%+v", saw, st)
		}
	})

	t.Run("SingleInt64Key_WithAggs_Limit10", func(t *testing.T) {
		_, tel, st, saw := assertUnorderedLimitMatchesFullRef(t, "SingleKeyAggs", col, mgr, QueryPlan{
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{{Name: "UserID", Expr: Field("UserID")}},
				Aggs: []AggSpec{
					{Name: "c", Op: AggCountStar},
					{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
				},
			},
			Limit: 10,
		}, qOpts, nil)
		if !tel.usedRadix || !tel.sampledFastPath || tel.sampledFallback {
			t.Fatalf("unexpected tel: %+v", tel)
		}
		if !saw || !st.usedValueSet {
			t.Fatalf("expected usedValueSet=true, saw=%v st=%+v", saw, st)
		}
	})

	t.Run("Int64Pair_And_Int64Int64String", func(t *testing.T) {
		_, tel, st, saw := assertUnorderedLimitMatchesFullRef(t, "Int64Pair", col, mgr, QueryPlan{
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{
					{Name: "UserID", Expr: Field("UserID")},
					{Name: "ClientIP", Expr: Field("ClientIP")},
				},
				Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
			},
			Limit: 12,
		}, qOpts, nil)
		if !tel.usedRadix || !tel.sampledFastPath || !saw || !st.usedValueSet {
			t.Fatalf("Int64Pair: tel=%+v saw=%v st=%+v", tel, saw, st)
		}

		_, tel, st, saw = assertUnorderedLimitMatchesFullRef(t, "Int64Int64String", col, mgr, QueryPlan{
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{
					{Name: "UserID", Expr: Field("UserID")},
					{Name: "ClientIP", Expr: Field("ClientIP")},
					{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
				},
				Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
			},
			Limit: 10,
		}, qOpts, nil)
		if !tel.usedRadix || !tel.sampledFastPath || !saw || !st.usedValueSet || st.populateDictHashes {
			t.Fatalf("Int64Int64String: tel=%+v saw=%v st=%+v", tel, saw, st)
		}
	})

	t.Run("Having_And_OrderBy_DisableSampling", func(t *testing.T) {
		_, tel, _, saw := assertUnorderedLimitMatchesFullRef(t, "WithHaving", col, mgr, QueryPlan{
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{
					{Name: "UserID", Expr: Field("UserID")},
					{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
				},
				Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
			},
			Having: Gt(Field("c"), Lit(Int64Value(1))),
			Limit:  10,
		}, qOpts, nil)
		if !tel.usedRadix || tel.sampledFastPath || saw {
			t.Fatalf("HAVING must disable sampling: tel=%+v saw=%v", tel, saw)
		}

		// ORDER BY uses TopK (not unordered limit sampling).
		var orderTel radixExecTelemetry
		var orderSaw atomic.Bool
		radixTestHooks.Store(&radixSpillTestHooks{
			onComplete: func(s radixExecTelemetry) { orderTel = s },
		})
		hook := func(radixLeadSampleTestStats) { orderSaw.Store(true) }
		radixLeadSampleStatsHook.Store(&hook)
		cp, err := Compile(col, mgr, QueryPlan{
			GroupBy: baseGB,
			OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}, {Expr: Field("UserID")}},
			Limit:   10,
		}, qOpts)
		if err != nil {
			radixTestHooks.Store(nil)
			radixLeadSampleStatsHook.Store(nil)
			t.Fatalf("OrderBy Compile: %v", err)
		}
		res, err := cp.Execute(context.Background())
		radixTestHooks.Store(nil)
		radixLeadSampleStatsHook.Store(nil)
		if err != nil {
			t.Fatalf("OrderBy Execute: %v", err)
		}
		if len(res.Rows) != 10 || !orderTel.usedRadix || orderTel.sampledFastPath || orderSaw.Load() {
			t.Fatalf("ORDER BY must disable sampling: rows=%d tel=%+v saw=%v", len(res.Rows), orderTel, orderSaw.Load())
		}
	})

	t.Run("Mutations_DeletesPreservedExact", func(t *testing.T) {
		// Delete a subset of rows from part 0 (including sampled keys) and verify exact parity.
		for idx := 0; idx < 120; idx += 3 {
			if err := col.Delete([]byte(fmt.Sprintf("ls_000_%06d", idx))); err != nil {
				t.Fatalf("Delete: %v", err)
			}
		}
		_, tel, st, saw := assertUnorderedLimitMatchesFullRef(t, "AfterDeletes", col, mgr, QueryPlan{
			GroupBy: baseGB,
			Limit:   10,
		}, qOpts, nil)
		if !tel.usedRadix || !tel.sampledFastPath || !saw || !st.usedValueSet || st.populateDictHashes {
			t.Fatalf("AfterDeletes: tel=%+v saw=%v st=%+v", tel, saw, st)
		}
	})

	// Dataset B: Constant leading key (globalMin == globalMax):
	//  - When composite groups >= keep: fast path succeeds on 1 value!
	//  - When composite groups < keep: clean fallback returns all exact groups!
	t.Run("ConstantLeadingKey_FastPathAndFallback", func(t *testing.T) {
		constCol, constMgr, constCleanup := buildRadixLimitSampleCollection(t, 4, 1, 2500, func(p, g, r, globalRow int) map[string]any {
			return map[string]any{
				"UserID":       int64(777),
				"ClientIP":     int64(r % 5),
				"CounterID":    int64(1),
				"IsRefresh":    int64(r % 3),
				"Metric":       float64(r),
				"SearchPhrase": fmt.Sprintf("const_sp_%02d", r%20),
			}
		})
		defer constCleanup()

		// 20 distinct (777, sp) groups >= LIMIT 10 -> succeeds on pass 1!
		_, tel, st, saw := assertUnorderedLimitMatchesFullRef(t, "ConstKey_EnoughGroups", constCol, constMgr, QueryPlan{
			GroupBy: baseGB,
			Limit:   10,
		}, qOpts, nil)
		if !tel.usedRadix || !tel.sampledFastPath || tel.sampledFallback || !saw || !st.usedValueSet || st.sampleSize != 1 {
			t.Fatalf("ConstKey_EnoughGroups: tel=%+v saw=%v st=%+v", tel, saw, st)
		}

		// Only 5 distinct (777, ClientIP) groups < LIMIT 10 -> falls back cleanly and returns all 5!
		res, tel, _, _ := assertUnorderedLimitMatchesFullRef(t, "ConstKey_Fallback", constCol, constMgr, QueryPlan{
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{
					{Name: "UserID", Expr: Field("UserID")},
					{Name: "ClientIP", Expr: Field("ClientIP")},
				},
				Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
			},
			Limit: 10,
		}, qOpts, nil)
		if len(res.Rows) != 5 || !tel.usedRadix || !tel.sampledFallback {
			t.Fatalf("ConstKey_Fallback: rows=%d tel=%+v", len(res.Rows), tel)
		}
	})

	// Dataset C: All-NULL leading key -> probe finds 0 non-null values, cleanly falls back.
	t.Run("AllNullLeadingKey_FallbackExact", func(t *testing.T) {
		nullCol, nullMgr, nullCleanup := buildRadixLimitSampleCollection(t, 4, 2, 128, func(p, g, r, globalRow int) map[string]any {
			return map[string]any{
				"UserID":       nil,
				"ClientIP":     int64(r % 4),
				"CounterID":    int64(1),
				"IsRefresh":    int64(1),
				"Metric":       float64(1.5),
				"SearchPhrase": fmt.Sprintf("null_sp_%02d", r%4),
			}
		})
		defer nullCleanup()

		res, tel, _, _ := assertUnorderedLimitMatchesFullRef(t, "AllNullKey", nullCol, nullMgr, QueryPlan{
			GroupBy: baseGB,
			Limit:   10,
		}, qOpts, nil)
		if len(res.Rows) != 4 || !tel.usedRadix {
			t.Fatalf("AllNullKey: rows=%d tel=%+v", len(res.Rows), tel)
		}
	})
}

func TestRadixLeadKeyIntervalSample_ColdPartAndGranulePruningAndLazyDictHashes(t *testing.T) {
	pad := strings.Repeat("search_phrase_payload_", 3)
	qOpts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4}
	q17Plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "UserID", Expr: Field("UserID")},
				{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
			},
			Aggs: []AggSpec{
				{Name: "c", Op: AggCountStar},
				{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
			},
		},
		Limit: 10,
	}

	// 1. Clustered multi-part table (24 parts x 8 granules x 256 rows = 49,152 rows):
	//    Each part has a disjoint contiguous UserID range -> zone maps prune >= 23/24 parts (>95%)!
	t.Run("ClusteredMultiPart_ZonePrunesOver90PctParts", func(t *testing.T) {
		const (
			parts           = 24
			granulesPerPart = 8
			rowsPerGranule  = 256
		)
		col, mgr, cleanup := buildRadixLimitSampleCollection(t, parts, granulesPerPart, rowsPerGranule, func(p, g, r, globalRow int) map[string]any {
			uid := int64(p*10000 + g*500 + (r % 64))
			return map[string]any{
				"UserID":       uid,
				"ClientIP":     int64(r % 32),
				"CounterID":    int64(62),
				"IsRefresh":    int64(r & 1),
				"Metric":       float64(r),
				"SearchPhrase": fmt.Sprintf("clustered_p%02d_g%d_r%03d_%s", p, g, r%128, pad),
			}
		})
		defer cleanup()

		// Verify COUNT(*)-only Q17 shape also disables PopulateDictHashes (so dict-ref
		// registration sees 0 pre-hashed dicts) and prunes >= 90% of parts.
		q17CountOnly := QueryPlan{
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{
					{Name: "UserID", Expr: Field("UserID")},
					{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
				},
				Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
			},
			Limit: 10,
		}
		radixDictRefLastPassRefs.Store(-1)
		resCS, telCS, stCS, sawCS := assertUnorderedLimitMatchesFullRef(t, "Clustered_CountStar", col, mgr, q17CountOnly, qOpts, nil)
		if !telCS.usedRadix || !telCS.sampledFastPath || !sawCS || !stCS.usedValueSet || stCS.populateDictHashes {
			t.Fatalf("Clustered_CountStar: tel=%+v saw=%v st=%+v", telCS, sawCS, stCS)
		}
		if gotRefs := radixDictRefLastPassRefs.Load(); gotRefs != 0 {
			t.Fatalf("Clustered_CountStar: expected radixDictRefLastPassRefs=0 when PopulateDictHashes=false, got %d", gotRefs)
		}
		if resCS.Stats.PartsPruned < int64(parts*9/10) {
			t.Fatalf("Clustered_CountStar: PartsPruned=%d want >= %d", resCS.Stats.PartsPruned, parts*9/10)
		}

		res, tel, st, saw := assertUnorderedLimitMatchesFullRef(t, "Clustered", col, mgr, q17Plan, qOpts, nil)
		if !tel.usedRadix || !tel.sampledFastPath || tel.sampledFallback {
			t.Fatalf("Clustered: unexpected tel=%+v", tel)
		}
		if !saw || !st.usedValueSet {
			t.Fatalf("Clustered: expected usedValueSet=true, saw=%v st=%+v", saw, st)
		}
		if st.populateDictHashes {
			t.Fatalf("Clustered: expected PopulateDictHashes=false during leading-key sampled pass")
		}
		// Part 0 covers [0..3563], parts 1..23 start at >= 10000 -> 23/24 parts (>95%) must be pruned!
		minPrunedParts := int64(parts * 9 / 10)
		if st.partsPruned < minPrunedParts || res.Stats.PartsPruned < minPrunedParts {
			t.Fatalf("Clustered: partsPruned=%d (stats=%d) want >= %d of %d (st=%+v)",
				st.partsPruned, res.Stats.PartsPruned, minPrunedParts, st.partsTotal, st)
		}
		totalGranules := st.granulesScanned + st.granulesPruned
		if totalGranules > 0 && st.granulesPruned*10 < totalGranules*9 {
			t.Fatalf("Clustered: granulesPruned=%d/%d want >= 90%% (st=%+v)", st.granulesPruned, totalGranules, st)
		}

		// Generous MaxScanDocs (above 3*totalRows + probe cap) must preserve
		// speculative value-set pruning rather than forcing a full input scan.
		genOpts := qOpts
		genOpts.MaxScanDocs = int64(parts*granulesPerPart*rowsPerGranule) * 5
		resGen, telGen, stGen, sawGen := assertUnorderedLimitMatchesFullRef(t, "Clustered_GenerousMaxScan", col, mgr, q17Plan, genOpts, nil)
		if !telGen.usedRadix || !telGen.sampledFastPath || telGen.sampledFallback || !sawGen || !stGen.usedValueSet {
			t.Fatalf("Clustered_GenerousMaxScan: expected value-set sampled path, tel=%+v saw=%v st=%+v", telGen, sawGen, stGen)
		}
		if stGen.partsPruned < minPrunedParts || resGen.Stats.PartsPruned < minPrunedParts {
			t.Fatalf("Clustered_GenerousMaxScan: partsPruned=%d (stats=%d) want >= %d of %d (st=%+v)",
				stGen.partsPruned, resGen.Stats.PartsPruned, minPrunedParts, stGen.partsTotal, stGen)
		}
	})

	// 2. Semi-clustered multi-part table (24 parts x 8 granules x 256 rows):
	//    Adjacent parts overlap by 25%, granules within each part advance monotonically.
	//    Zone maps + PreFilterGranule must skip >90% of granules!
	t.Run("SemiClusteredMultiPart_PrunesOver90PctGranules", func(t *testing.T) {
		const (
			parts           = 24
			granulesPerPart = 8
			rowsPerGranule  = 256
		)
		col, mgr, cleanup := buildRadixLimitSampleCollection(t, parts, granulesPerPart, rowsPerGranule, func(p, g, r, globalRow int) map[string]any {
			uid := int64(p*600 + g*100 + (r % 128))
			return map[string]any{
				"UserID":       uid,
				"ClientIP":     int64(r % 16),
				"CounterID":    int64(62),
				"IsRefresh":    int64(r % 3),
				"Metric":       float64(r),
				"SearchPhrase": fmt.Sprintf("semi_p%02d_g%d_r%03d_%s", p, g, r%96, pad),
			}
		})
		defer cleanup()

		_, tel, st, saw := assertUnorderedLimitMatchesFullRef(t, "SemiClustered", col, mgr, q17Plan, qOpts, nil)
		if !tel.usedRadix || !tel.sampledFastPath || tel.sampledFallback {
			t.Fatalf("SemiClustered: unexpected tel=%+v", tel)
		}
		if !saw || !st.usedValueSet || st.populateDictHashes {
			t.Fatalf("SemiClustered: expected usedValueSet=true & populateDictHashes=false, saw=%v st=%+v", saw, st)
		}
		totalGranules := st.granulesScanned + st.granulesPruned
		if totalGranules == 0 || st.granulesPruned*10 < totalGranules*9 {
			t.Fatalf("SemiClustered: granulesPruned=%d/%d want >= 90%% (st=%+v)", st.granulesPruned, totalGranules, st)
		}
	})

	// 3. Unclustered / random high-cardinality 64-bit UserID across 128 parts x 256 rows:
	//    Every part spans the entire 64-bit domain (so 0 parts prune via part min/max),
	//    and each UserID appears independently across random parts (testing exact cross-part
	//    aggregation). Exact value-set sampling (~8 concrete UserIDs out of ~16,384 for
	//    LIMIT 6) causes PreFilterGranule to skip >90% of parts/granules before decoding
	//    SearchPhrase dicts/codes, whereas old 16/512 hash sampling skips ~0%!
	t.Run("UnclusteredRandom64Bit_PreFilterGranulePrunesOver90PctVsHash", func(t *testing.T) {
		const (
			parts           = 128
			granulesPerPart = 1
			rowsPerGranule  = 256
		)
		col, mgr, cleanup := buildRadixLimitSampleCollection(t, parts, granulesPerPart, rowsPerGranule, func(p, g, r, globalRow int) map[string]any {
			// Independently scattered 64-bit UserIDs across all 128 random parts.
			keyIdx := fmix64(uint64(globalRow)+1) % 32768
			uid := int64(fmix64(keyIdx + 0x9e3779b97f4a7c15))
			return map[string]any{
				"UserID":       uid,
				"ClientIP":     int64(r % 16),
				"CounterID":    int64(62),
				"IsRefresh":    int64(r & 1),
				"Metric":       float64(r),
				"SearchPhrase": fmt.Sprintf("rand_p%03d_r%03d_%s", p, r%64, pad),
			}
		})
		defer cleanup()

		unclusteredPlan := q17Plan
		unclusteredPlan.Limit = 4

		_, telVS, stVS, sawVS := assertUnorderedLimitMatchesFullRef(t, "Unclustered_ValueSet", col, mgr, unclusteredPlan, qOpts, nil)
		if !telVS.usedRadix || !telVS.sampledFastPath || telVS.sampledFallback {
			t.Fatalf("Unclustered_ValueSet: tel=%+v", telVS)
		}
		if !sawVS || !stVS.usedValueSet || stVS.populateDictHashes {
			t.Fatalf("Unclustered_ValueSet: saw=%v st=%+v", sawVS, stVS)
		}
		totalGran := stVS.granulesScanned + stVS.granulesPruned
		if totalGran == 0 || stVS.granulesPruned*10 < totalGran*9 {
			t.Fatalf("Unclustered_ValueSet: granulesPruned=%d/%d (preFilter=%d) want >= 90%% (st=%+v)",
				stVS.granulesPruned, totalGran, stVS.preFilterGranPruned, stVS)
		}

		// Compare against forced 16/512 hash sampling (old rate = 3.125%).
		_, telHash, stHash, sawHash := assertUnorderedLimitMatchesFullRef(t, "Unclustered_Hash16of512", col, mgr, unclusteredPlan, qOpts, &radixSpillTestHooks{
			forcePartitions:  512,
			forceSampleParts: 16,
		})
		t.Logf("Unclustered A/B: ValueSet pruned=%d/%d (partsPruned=%d, preFilter=%d) vs Hash16of512 pruned=%d/%d (partsPruned=%d)",
			stVS.granulesPruned, totalGran, stVS.partsPruned, stVS.preFilterGranPruned,
			stHash.granulesPruned, stHash.granulesScanned+stHash.granulesPruned, stHash.partsPruned)
		if !telHash.usedRadix || !sawHash || stHash.usedValueSet || stHash.populateDictHashes {
			t.Fatalf("Unclustered_Hash16of512: tel=%+v saw=%v st=%+v", telHash, sawHash, stHash)
		}
		if stVS.granulesPruned <= stHash.granulesPruned {
			t.Fatalf("expected value-set granulesPruned (%d) > hash16/512 granulesPruned (%d)",
				stVS.granulesPruned, stHash.granulesPruned)
		}
	})
}

func TestRadixLeadKeyIntervalSample_ProbeChargesSharedScanCountAndMaxScanDocs(t *testing.T) {
	qOpts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2}
	plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "UserID", Expr: Field("UserID")},
				{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
			},
			Aggs: []AggSpec{
				{Name: "c", Op: AggCountStar},
				{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
			},
		},
		Limit: 10,
	}

	// 1. Usable value-set probe: 4 disjoint clustered parts x 4,096 rows each.
	//    Probe scans Part 0 (4,096 rows); value-set pass prunes Parts 1..3 and
	//    scans Part 0 (4,096 rows) -> combined 8,192 rows examined!
	t.Run("UsableValueSet_EnforcesCombinedMaxScanAndAccountsRowsExamined", func(t *testing.T) {
		const rowsPerPart = 4096
		col, mgr, cleanup := buildRadixLimitSampleCollection(t, 4, 1, rowsPerPart, func(p, g, r, globalRow int) map[string]any {
			return map[string]any{
				"UserID":       int64(p*10000 + r),
				"ClientIP":     int64(r % 16),
				"CounterID":    int64(62),
				"IsRefresh":    int64(r & 1),
				"Metric":       float64(r),
				"SearchPhrase": fmt.Sprintf("scan_p%d_r%04d", p, r%64),
			}
		})
		defer cleanup()

		// MaxScanDocs=6000 > single pass (4096) but < combined probe+agg (8192):
		// must fail with ErrScanLimitExceeded!
		limitedOpts := qOpts
		limitedOpts.MaxScanDocs = 6000
		cpLim, err := Compile(col, mgr, plan, limitedOpts)
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		if _, err := cpLim.Execute(context.Background()); !errors.Is(err, ErrScanLimitExceeded) {
			t.Fatalf("MaxScanDocs=6000 got err=%v want ErrScanLimitExceeded", err)
		}

		// MaxScanDocs=10000 >= combined (8192): must succeed and report exact 8192 RowsExamined.
		okOpts := qOpts
		okOpts.MaxScanDocs = 10000
		res, tel, st, saw := assertUnorderedLimitMatchesFullRef(t, "CombinedScanBudgetOK", col, mgr, plan, okOpts, nil)
		if !tel.usedRadix || !tel.sampledFastPath || tel.sampledFallback || !saw || !st.usedValueSet {
			t.Fatalf("unexpected tel=%+v saw=%v st=%+v", tel, saw, st)
		}
		if res.Stats.RowsExamined != 2*rowsPerPart {
			t.Fatalf("RowsExamined=%d want %d (probe %d + agg %d)", res.Stats.RowsExamined, 2*rowsPerPart, rowsPerPart, rowsPerPart)
		}
	})

	// 2. Unusable probe (all-NULL leading keys across 4 parts x 2,500 rows = 10,000 rows,
	//    20 distinct SearchPhrase values, LIMIT 5): probe yields no usable value set
	//    but MUST still charge its 10,000 rows to shared scanCount!
	t.Run("UnusableProbe_StillChargesSharedScanCount", func(t *testing.T) {
		const (
			parts       = 4
			rowsPerPart = 2500
			totalRows   = parts * rowsPerPart
		)
		col, mgr, cleanup := buildRadixLimitSampleCollection(t, parts, 1, rowsPerPart, func(p, g, r, globalRow int) map[string]any {
			return map[string]any{
				"UserID":       nil,
				"ClientIP":     int64(r % 8),
				"CounterID":    int64(62),
				"IsRefresh":    int64(r & 1),
				"Metric":       float64(r),
				"SearchPhrase": fmt.Sprintf("allnull_sp_%02d", r%20),
			}
		})
		defer cleanup()

		nullPlan := plan
		nullPlan.Limit = 5

		// With #2084's tight MaxScanDocs guard, MaxScanDocs=15,000 >= totalRows=10,000
		// skips speculative sampling and succeeds via a direct full pass (<= 10,000 rows).
		limitedOpts := qOpts
		limitedOpts.MaxScanDocs = 15000
		cpLim, err := Compile(col, mgr, nullPlan, limitedOpts)
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		if resLim, err := cpLim.Execute(context.Background()); err != nil || resLim.Stats.RowsExamined > totalRows {
			t.Fatalf("all-NULL MaxScanDocs=15000 got err=%v rows=%+v want nil and <= %d", err, resLim.Stats.RowsExamined, totalRows)
		}
		// Below totalRows, MaxScanDocs still fails closed with ErrScanLimitExceeded.
		tooTightOpts := qOpts
		tooTightOpts.MaxScanDocs = totalRows - 1
		cpTooTight, err := Compile(col, mgr, nullPlan, tooTightOpts)
		if err != nil {
			t.Fatalf("Compile tooTight: %v", err)
		}
		if _, err := cpTooTight.Execute(context.Background()); !errors.Is(err, ErrScanLimitExceeded) {
			t.Fatalf("all-NULL MaxScanDocs=%d got err=%v want ErrScanLimitExceeded", tooTightOpts.MaxScanDocs, err)
		}

		// With sufficient budget, RowsExamined must include probe + main pass (>= 2*totalRows).
		// (If NULL happens to hash outside sampled partitions on pass 1, pass 2 full scan runs.)
		cpOK, err := Compile(col, mgr, nullPlan, qOpts)
		if err != nil {
			t.Fatalf("Compile OK: %v", err)
		}
		var gotTel radixExecTelemetry
		radixTestHooks.Store(&radixSpillTestHooks{
			onComplete: func(s radixExecTelemetry) { gotTel = s },
		})
		res, err := cpOK.Execute(context.Background())
		radixTestHooks.Store(nil)
		if err != nil {
			t.Fatalf("Execute OK: %v", err)
		}
		if len(res.Rows) != 5 {
			t.Fatalf("rows=%d want 5", len(res.Rows))
		}
		if gotTel.sampledFastPath && res.Stats.RowsExamined != 2*totalRows {
			t.Fatalf("RowsExamined=%d want %d (probe %d + agg %d)", res.Stats.RowsExamined, 2*totalRows, totalRows, totalRows)
		}
	})
}

func TestRadixLeadKeyIntervalSample_SkewedPrefixRetriesHashSamplingBeforeFullPass(t *testing.T) {
	// 8 parts x 10,000 rows = 80,000 rows:
	//   Parts 0..6 (70,000 rows > maxProbeRows=65,536): all rows have (UserID=1, SearchPhrase="skew_only") -> 1 group.
	//   Part 7 (10,000 rows): 2,500 distinct (UserID, SearchPhrase) groups.
	// Probe hits maxProbeRows with picked=[1]. Value-set pass yields 1 < 10 groups,
	// so execRadixGroupByPass retries with leading-key hash sampling (original zonePreds,
	// shared scanCount) and succeeds on sampledFastPath without falling back to a full scan!
	const (
		parts       = 8
		rowsPerPart = 10000
	)
	col, mgr, cleanup := buildRadixLimitSampleCollection(t, parts, 1, rowsPerPart, func(p, g, r, globalRow int) map[string]any {
		if p < 7 {
			return map[string]any{
				"UserID":       int64(1),
				"ClientIP":     int64(1),
				"CounterID":    int64(62),
				"IsRefresh":    int64(1),
				"Metric":       float64(1),
				"SearchPhrase": "skew_only",
			}
		}
		uid := int64(1000 + (r % 2500))
		return map[string]any{
			"UserID":       uid,
			"ClientIP":     int64(r % 16),
			"CounterID":    int64(62),
			"IsRefresh":    int64(r & 1),
			"Metric":       float64(r),
			"SearchPhrase": fmt.Sprintf("diverse_%04d", r%2500),
		}
	})
	defer cleanup()

	qOpts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4}
	plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "UserID", Expr: Field("UserID")},
				{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
			},
			Aggs: []AggSpec{
				{Name: "c", Op: AggCountStar},
				{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
			},
		},
		Limit: 10,
	}

	var mu sync.Mutex
	var attempts []radixLeadSampleTestStats
	var gotTel radixExecTelemetry
	radixTestHooks.Store(&radixSpillTestHooks{
		onComplete: func(s radixExecTelemetry) { gotTel = s },
	})
	sampleHook := func(st radixLeadSampleTestStats) {
		mu.Lock()
		attempts = append(attempts, st)
		mu.Unlock()
	}
	radixLeadSampleStatsHook.Store(&sampleHook)

	cp, err := Compile(col, mgr, plan, qOpts)
	if err != nil {
		radixTestHooks.Store(nil)
		radixLeadSampleStatsHook.Store(nil)
		t.Fatalf("Compile: %v", err)
	}
	res, err := cp.Execute(context.Background())
	radixTestHooks.Store(nil)
	radixLeadSampleStatsHook.Store(nil)
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}

	if !gotTel.usedRadix || !gotTel.sampledFastPath || gotTel.sampledFallback {
		t.Fatalf("expected hash-sampling retry to succeed on sampledFastPath without full fallback; tel=%+v", gotTel)
	}
	if len(attempts) != 2 {
		t.Fatalf("expected 2 sampled attempts (value-set then hash retry), got %d: %+v", len(attempts), attempts)
	}
	if !attempts[0].usedValueSet || attempts[0].sampleSize != 1 {
		t.Fatalf("attempt 0: expected usedValueSet=true sampleSize=1, got %+v", attempts[0])
	}
	if attempts[1].usedValueSet || attempts[1].populateDictHashes {
		t.Fatalf("attempt 1: expected hash retry (usedValueSet=false, populateDictHashes=false), got %+v", attempts[1])
	}
	// Cumulative RowsExamined must include probe (70k) + value-set (70k) + hash-retry (80k) > 80k!
	if res.Stats.RowsExamined <= int64(parts*rowsPerPart) {
		t.Fatalf("expected cumulative RowsExamined > %d across probe + value-set + hash retry, got %d",
			parts*rowsPerPart, res.Stats.RowsExamined)
	}

	// Verify exact aggregate parity against full non-radix reference.
	fullPlan := plan
	fullPlan.Limit = 0
	wantAll, _, _ := runPlanWithRadixToggle(t, col, mgr, fullPlan, qOpts, true)
	if len(res.Rows) != 10 {
		t.Fatalf("got %d rows, want 10", len(res.Rows))
	}
	wantSet := make(map[string]int, len(wantAll))
	for _, r := range wantAll {
		wantSet[canonicalRowsKey(r)]++
	}
	seen := make(map[string]bool, len(res.Rows))
	for i, r := range res.Rows {
		k := canonicalRowsKey(r)
		if wantSet[k] == 0 {
			t.Fatalf("row %d (%s) missing or aggregate mismatch vs full reference", i, k)
		}
		if seen[k] {
			t.Fatalf("duplicate group returned: %s", k)
		}
		seen[k] = true
	}

	// With #2084's tight MaxScanDocs guard, enough budget for 1 full pass skips
	// speculative sampling/retry and succeeds cleanly within totalRows.
	limOpts := qOpts
	limOpts.MaxScanDocs = int64(parts*rowsPerPart) + 10000
	cpLim, err := Compile(col, mgr, plan, limOpts)
	if err != nil {
		t.Fatalf("Compile limited: %v", err)
	}
	if resLim, err := cpLim.Execute(context.Background()); err != nil || resLim.Stats.RowsExamined > int64(parts*rowsPerPart) {
		t.Fatalf("skewed retry MaxScanDocs got err=%v rows=%d want nil and <= %d", err, resLim.Stats.RowsExamined, parts*rowsPerPart)
	}
	// Below totalRows, MaxScanDocs still fails closed with ErrScanLimitExceeded.
	tooTightSkew := qOpts
	tooTightSkew.MaxScanDocs = int64(parts*rowsPerPart) - 1
	cpTightSkew, err := Compile(col, mgr, plan, tooTightSkew)
	if err != nil {
		t.Fatalf("Compile tight skew: %v", err)
	}
	if _, err := cpTightSkew.Execute(context.Background()); !errors.Is(err, ErrScanLimitExceeded) {
		t.Fatalf("skewed tight MaxScanDocs got err=%v want ErrScanLimitExceeded", err)
	}
}

func TestRadixLeadKeyIntervalSample_CumulativeMaxScanAcrossFullFallbackAndCallerBoundary(t *testing.T) {
	qOpts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2}

	// 1. Sampled attempts -> full radix fallback shares ONE cumulative scanCount:
	//    4 parts x 2,500 rows = 10,000 rows, constant UserID=777, only 5 distinct
	//    ClientIP groups (< LIMIT 10):
	//      probe (10,000) + value-set (10,000) + hash retry (10,000) + full fallback (10,000) = 40,000.
	t.Run("FullRadixFallback_SharesCumulativeMaxScanAndRowsExamined", func(t *testing.T) {
		const (
			parts       = 4
			rowsPerPart = 2500
			totalRows   = parts * rowsPerPart
		)
		col, mgr, cleanup := buildRadixLimitSampleCollection(t, parts, 1, rowsPerPart, func(p, g, r, globalRow int) map[string]any {
			return map[string]any{
				"UserID":       int64(777),
				"ClientIP":     int64(r % 5),
				"CounterID":    int64(62),
				"IsRefresh":    int64(r & 1),
				"Metric":       float64(r),
				"SearchPhrase": fmt.Sprintf("fb_sp_%d", r%5),
			}
		})
		defer cleanup()

		plan := QueryPlan{
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{
					{Name: "UserID", Expr: Field("UserID")},
					{Name: "ClientIP", Expr: Field("ClientIP")},
				},
				Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
			},
			Limit: 10,
		}

		// With #2084's tight MaxScanDocs guard, MaxScanDocs=35,000 >= totalRows=10,000
		// skips speculative sampling passes and succeeds via a direct full pass.
		limOpts := qOpts
		limOpts.MaxScanDocs = 35000
		cpLim, err := Compile(col, mgr, plan, limOpts)
		if err != nil {
			t.Fatalf("Compile limited: %v", err)
		}
		if resLim, err := cpLim.Execute(context.Background()); err != nil || resLim.Stats.RowsExamined > totalRows {
			t.Fatalf("full fallback MaxScanDocs=35000 got err=%v rows=%d want nil and <= %d", err, resLim.Stats.RowsExamined, totalRows)
		}
		// Below totalRows, MaxScanDocs still fails closed with ErrScanLimitExceeded.
		tooTightFB := qOpts
		tooTightFB.MaxScanDocs = totalRows - 1
		cpTightFB, err := Compile(col, mgr, plan, tooTightFB)
		if err != nil {
			t.Fatalf("Compile tight fallback: %v", err)
		}
		if _, err := cpTightFB.Execute(context.Background()); !errors.Is(err, ErrScanLimitExceeded) {
			t.Fatalf("full fallback tight MaxScanDocs got err=%v want ErrScanLimitExceeded", err)
		}

		// With MaxScanDocs=0, must succeed with exact 5 groups and cumulative 40,000 RowsExamined.
		res, tel, _, _ := assertUnorderedLimitMatchesFullRef(t, "FullFallbackCumulative", col, mgr, plan, qOpts, nil)
		if len(res.Rows) != 5 || !tel.usedRadix || !tel.sampledFallback {
			t.Fatalf("unexpected rows=%d tel=%+v", len(res.Rows), tel)
		}
		if res.Stats.RowsExamined != 4*totalRows {
			t.Fatalf("RowsExamined=%d want %d (probe+vs+hash+full)", res.Stats.RowsExamined, 4*totalRows)
		}
	})

	// 2. Caller boundary (errRadixFallback after scanning -> execColumnarGroupBy fallback):
	//    4 disjoint clustered parts x 4,096 rows = 16,384 rows.
	//    Radix probes Part 0 (4,096 rows) and starts scanning Part 0 (4,096 rows) before
	//    returning errRadixFallback (used=false). execColumnarGroupBy then runs the general
	//    columnar GROUP BY (16,384 rows) -> combined 24,576 rows.
	t.Run("CallerBoundary_ErrRadixFallbackPreservesPriorScannedBudgetAndRows", func(t *testing.T) {
		const (
			parts       = 4
			rowsPerPart = 4096
			totalRows   = parts * rowsPerPart
		)
		col, mgr, cleanup := buildRadixLimitSampleCollection(t, parts, 1, rowsPerPart, func(p, g, r, globalRow int) map[string]any {
			return map[string]any{
				"UserID":       int64(p*10000 + r),
				"ClientIP":     int64(r % 16),
				"CounterID":    int64(62),
				"IsRefresh":    int64(r & 1),
				"Metric":       float64(r),
				"SearchPhrase": fmt.Sprintf("cb_p%d_r%04d", p, r%64),
			}
		})
		defer cleanup()

		plan := QueryPlan{
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{
					{Name: "UserID", Expr: Field("UserID")},
					{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
				},
				Aggs: []AggSpec{
					{Name: "c", Op: AggCountStar},
					{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
				},
			},
			Limit: 10,
		}

		// MaxScanDocs=20,000 fits radix (8,192) and general columnar (16,384)
		// individually, but combined (24,576) must fail with ErrScanLimitExceeded!
		radixForceFallbackAfterScan.Store(true)
		limOpts := qOpts
		limOpts.MaxScanDocs = 20000
		cpLim, err := Compile(col, mgr, plan, limOpts)
		if err != nil {
			radixForceFallbackAfterScan.Store(false)
			t.Fatalf("Compile limited: %v", err)
		}
		_, execErr := cpLim.Execute(context.Background())
		radixForceFallbackAfterScan.Store(false)
		if !errors.Is(execErr, ErrScanLimitExceeded) {
			t.Fatalf("caller boundary MaxScanDocs=20000 got err=%v want ErrScanLimitExceeded", execErr)
		}

		// With MaxScanDocs=0, fallback succeeds and RowsExamined includes prior radix scan work (> totalRows).
		radixForceFallbackAfterScan.Store(true)
		cpOK, err := Compile(col, mgr, plan, qOpts)
		if err != nil {
			radixForceFallbackAfterScan.Store(false)
			t.Fatalf("Compile OK: %v", err)
		}
		res, err := cpOK.Execute(context.Background())
		radixForceFallbackAfterScan.Store(false)
		if err != nil {
			t.Fatalf("Execute OK: %v", err)
		}
		if len(res.Rows) != 10 {
			t.Fatalf("rows=%d want 10", len(res.Rows))
		}
		if res.Stats.RowsExamined <= totalRows {
			t.Fatalf("RowsExamined=%d want > %d (must include prior radix probe/scan rows)", res.Stats.RowsExamined, totalRows)
		}
	})
}

func TestRadixLeadKeyIntervalSample_BlockCacheDisabledBoundedProbeSelection(t *testing.T) {
	// 1. Subprocess with TREEDB_COLUMN_BLOCK_CACHE_MB=0 and a >65,536-row single part:
	//    verifies the value-set probe is skipped (does NOT decode the whole >65,536-row
	//    part in a probe step) while keeping exact parity and lazy dict hashing.
	t.Run("BlockCacheDisabled_SkipsProbeOnLargePartOver65536", func(t *testing.T) {
		cmd := exec.Command(os.Args[0], "-test.run=^TestRadixLeadKeyIntervalSample_BlockCacheDisabledSubprocess$")
		cmd.Env = append(os.Environ(), "TREEDB_COLUMN_BLOCK_CACHE_MB=0", "TREEDB_LEAD_SAMPLE_BLOCK_CACHE_OFF=1")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("block-cache-disabled subprocess failed: %v\n%s", err, string(out))
		}
	})

	// 2. Bounded chunked filter selection & granule overshoot guard in probeRadixLeadingKeySample:
	//    verifies selChunkCap strictly bounds maxChunkLen and maxProbeRows (65,536) is never overshot.
	t.Run("BoundedChunkedFilterAndNoGranuleOvershoot", func(t *testing.T) {
		// 10 parts x 7,000 rows = 70,000 all-NULL rows -> probe must stop before
		// decoding a granule that would overshoot maxProbeRows (65,536).
		colNull, mgrNull, cleanupNull := buildRadixLimitSampleCollection(t, 10, 1, 7000, func(p, g, r, globalRow int) map[string]any {
			return map[string]any{
				"UserID":       nil,
				"ClientIP":     int64(r % 16),
				"CounterID":    int64(62),
				"IsRefresh":    int64(r & 1),
				"Metric":       float64(r),
				"SearchPhrase": fmt.Sprintf("cap_sp_%02d", r%20),
			}
		})
		defer cleanupNull()

		plan := QueryPlan{
			Filter: Bin(OpNeq, Field("CounterID"), Lit(Int64Value(0))),
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{
					{Name: "UserID", Expr: Field("UserID")},
					{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
				},
				Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
			},
			Limit: 10,
		}
		cpNull, err := Compile(colNull, mgrNull, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2})
		if err != nil {
			t.Fatalf("Compile null: %v", err)
		}
		fastFilter, _ := compileColumnarFastFilterSplit(cpNull.filterExpr)
		var sc atomic.Int64
		_, metaNull, err := cpNull.probeRadixLeadingKeySample(
			context.Background(), "UserID", fastFilter, cpNull.extractColumnarZonePredicates(),
			12, 1, 64, &sc, 0,
		)
		if err != nil {
			t.Fatalf("probeRadixLeadingKeySample null: %v", err)
		}
		if metaNull.rowsExamined > 65536 || sc.Load() > 65536 {
			t.Fatalf("probe overshot 65,536 cap: meta.rowsExamined=%d sc=%d", metaNull.rowsExamined, sc.Load())
		}

		// Filtered 1-part 40,000-row collection with 95% match rate and tight selChunkCap=64:
		// verifies chunked filter evaluation respects selChunkCap without allocating an unbounded slice.
		colFilt, mgrFilt, cleanupFilt := buildRadixLimitSampleCollection(t, 1, 1, 40000, func(p, g, r, globalRow int) map[string]any {
			cid := int64(62)
			if r%20 == 0 {
				cid = 0
			}
			return map[string]any{
				"UserID":       int64(100000 + (r % 5000)),
				"ClientIP":     int64(r % 32),
				"CounterID":    cid,
				"IsRefresh":    int64(r & 1),
				"Metric":       float64(r),
				"SearchPhrase": fmt.Sprintf("chunk_sp_%04d", r%500),
			}
		})
		defer cleanupFilt()

		cpFilt, err := Compile(colFilt, mgrFilt, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2})
		if err != nil {
			t.Fatalf("Compile filt: %v", err)
		}
		fastFilt, _ := compileColumnarFastFilterSplit(cpFilt.filterExpr)
		var scFilt atomic.Int64
		sample, metaFilt, err := cpFilt.probeRadixLeadingKeySample(
			context.Background(), "UserID", fastFilt, cpFilt.extractColumnarZonePredicates(),
			12, 1, 64, &scFilt, 0,
		)
		if err != nil {
			t.Fatalf("probeRadixLeadingKeySample filt: %v", err)
		}
		if !sample.useValueSet || len(sample.values) != 12 {
			t.Fatalf("expected 12 sampled values, got %+v", sample)
		}
		if metaFilt.chunkCap != 64 || metaFilt.maxChunkLen <= 0 || metaFilt.maxChunkLen > 64 {
			t.Fatalf("expected bounded chunkCap=64 and maxChunkLen in (0,64], got %+v", metaFilt)
		}
		if metaFilt.rowsExamined > 65536 || scFilt.Load() != metaFilt.rowsExamined {
			t.Fatalf("unexpected probe rows: meta=%d sc=%d", metaFilt.rowsExamined, scFilt.Load())
		}
	})
}

func TestRadixLeadKeyIntervalSample_BlockCacheDisabledSubprocess(t *testing.T) {
	if os.Getenv("TREEDB_LEAD_SAMPLE_BLOCK_CACHE_OFF") != "1" {
		t.Skip("helper subprocess test invoked by TestRadixLeadKeyIntervalSample_BlockCacheDisabledBoundedProbeSelection")
	}

	// 1 large part of 70,000 rows (> 65,536 maxProbeRows!) with TREEDB_COLUMN_BLOCK_CACHE_MB=0.
	// Because ZeroCopyGranules is unavailable when the block cache is disabled, the scanner
	// would decode the entire 70,000-row part before calling back. Verify that
	// shouldProbeRadixLeadingKey skips the value-set probe completely (0 probe rows decoded,
	// falling straight to leading-key hash sampling with PopulateDictHashes=false).
	const totalRows = 70000
	col, mgr, cleanup := buildRadixLimitSampleCollection(t, 1, 1, totalRows, func(p, g, r, globalRow int) map[string]any {
		cid := int64(62)
		if r%20 == 0 {
			cid = 0
		}
		return map[string]any{
			"UserID":       int64(100000 + (r % 5000)),
			"ClientIP":     int64(r % 32),
			"CounterID":    cid,
			"IsRefresh":    int64(r & 1),
			"Metric":       float64(r),
			"SearchPhrase": fmt.Sprintf("uncached_sp_%04d", r%500),
		}
	})
	defer cleanup()

	plan := QueryPlan{
		Filter: Bin(OpNeq, Field("CounterID"), Lit(Int64Value(0))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "UserID", Expr: Field("UserID")},
				{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
			},
			Aggs: []AggSpec{
				{Name: "c", Op: AggCountStar},
				{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
			},
		},
		Limit: 10,
	}

	res, tel, st, saw := assertUnorderedLimitMatchesFullRef(t, "Uncached_LargePartOver65536", col, mgr, plan, QueryOptions{
		NullSemantics: NullSemanticsSQL,
		Workers:       2,
	}, nil)
	if !tel.usedRadix || !tel.sampledFastPath || tel.sampledFallback {
		t.Fatalf("Uncached_LargePartOver65536: unexpected tel=%+v", tel)
	}
	if !saw || st.usedValueSet || st.populateDictHashes {
		t.Fatalf("Uncached_LargePartOver65536: expected probe skipped (usedValueSet=false, populateDictHashes=false), saw=%v st=%+v", saw, st)
	}
	if st.probeMaxBatchRows != 0 {
		t.Fatalf("Uncached_LargePartOver65536: expected 0 probe batches decoded, got probeMaxBatchRows=%d", st.probeMaxBatchRows)
	}
	if res.Stats.RowsExamined != totalRows {
		t.Fatalf("Uncached_LargePartOver65536: RowsExamined=%d want %d (single hash-sampled pass, no whole-part probe decode)", res.Stats.RowsExamined, totalRows)
	}
}

func TestRadixLeadKeySample_Uint32SkippedAndTightMaxScanDirectFull(t *testing.T) {
	ctx := context.Background()

	t.Run("uint32_leading_key_skips_probe_with_cache_enabled", func(t *testing.T) {
		opts := treedb.OptionsFor(treedb.ProfileDurable, t.TempDir())
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
		if err != nil {
			t.Fatalf("open backend: %v", err)
		}
		defer func() { _ = cleanupDB() }()
		mgr := collections.NewCollectionManager(d)
		defer func() { _ = mgr.Close() }()

		colSpecJSON := `{
			"document_format": "json",
			"primary_layout": "row",
			"column_sidecars": {
				"profile_support": "benchmark-relaxed",
				"columns": [
					{"name": "UID", "path": "UID", "value_type": "uint32", "nullable": false, "owner": "typed_column_part"},
					{"name": "Tag", "path": "Tag", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"}
				]
			}
		}`
		var colOpts collections.CollectionOptions
		if err := json.Unmarshal([]byte(colSpecJSON), &colOpts); err != nil {
			t.Fatalf("unmarshal colOpts: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "uint32_lead",
			Options: colOpts,
		}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("uint32_lead")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		// Build > 65,536 rows in 1 part so whole-part fallback would exceed maxProbeRows.
		const totalRows = 70000
		ids := make([][]byte, totalRows)
		docs := make([][]byte, totalRows)
		for i := 0; i < totalRows; i++ {
			ids[i] = []byte(fmt.Sprintf("d-%06d", i))
			docs[i] = []byte(fmt.Sprintf(`{"UID":%d,"Tag":"t%03d"}`, i%5000, i%200))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}
		plan := QueryPlan{
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{
					{Name: "UID", Expr: Field("UID")},
					{Name: "Tag", Expr: Field("Tag")},
				},
				Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
			},
			Limit: 10,
		}
		cp, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2})
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		if cp.shouldProbeRadixLeadingKey(ctx, "UID") {
			t.Fatalf("expected shouldProbeRadixLeadingKey(UID) == false for UINT32 leading column")
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("Execute: %v", err)
		}
		if len(res.Rows) != 10 {
			t.Fatalf("rows=%d want 10", len(res.Rows))
		}
		if res.Stats.RowsExamined != totalRows {
			t.Fatalf("RowsExamined=%d want %d (no UINT32 probe decode)", res.Stats.RowsExamined, totalRows)
		}
	})

	t.Run("tight_max_scan_docs_uses_direct_full_pass", func(t *testing.T) {
		const totalRows = 12000
		col, mgr, cleanup := buildRadixLimitSampleCollection(t, 24, 1, 500, func(p, g, r, globalRow int) map[string]any {
			return map[string]any{
				"UserID":       int64(globalRow % 200),
				"ClientIP":     int64(r % 16),
				"CounterID":    int64(62),
				"IsRefresh":    int64(r & 1),
				"Metric":       float64(r),
				"SearchPhrase": fmt.Sprintf("sp_%03d", globalRow%50),
			}
		})
		defer cleanup()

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
		// With MaxScanDocs == totalRows, speculative sampling + retry would exceed
		// MaxScanDocs; direct full pass completes cleanly within budget.
		cp, err := Compile(col, mgr, plan, QueryOptions{
			NullSemantics: NullSemanticsSQL,
			Workers:       2,
			MaxScanDocs:   totalRows,
		})
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("Execute with tight MaxScanDocs=%d failed: %v", totalRows, err)
		}
		if len(res.Rows) != 10 {
			t.Fatalf("rows=%d want 10", len(res.Rows))
		}
		if res.Stats.RowsExamined > totalRows {
			t.Fatalf("RowsExamined=%d exceeds tight MaxScanDocs=%d", res.Stats.RowsExamined, totalRows)
		}
	})
}

func TestRadixBudgetPreflight_RLSMixedPartDoesNotScanRows(t *testing.T) {
	col, mgr := w2MetaRLSOpenColOnly(t, "radix_preflight_rls_mixed")
	const perTenant = 100
	ids := make([][]byte, 0, perTenant*2)
	docs := make([][]byte, 0, perTenant*2)
	for i := 0; i < perTenant*2; i++ {
		tenant := "t1"
		if i%2 == 1 {
			tenant = "t2"
		}
		ids = append(ids, []byte(fmt.Sprintf("doc-%04d", i)))
		docs = append(docs, []byte(fmt.Sprintf(`{"tenant_id":%q,"category":"cat_%d","amount":%d}`, tenant, i%20, i)))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	col.SetRLSPolicy(collections.RLSPolicy{Enabled: true, TenantField: "tenant_id"})

	plan := QueryPlan{
		CollectionName: "radix_preflight_rls_mixed",
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "category", Expr: Field("category")}},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
		Limit: 5,
	}
	cp, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2, MaxScanDocs: perTenant})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	ctxT1 := collections.WithPrincipal(context.Background(), collections.Principal{TenantID: "t1"})

	// 1. Bound single-tenant equality RLS on a mixed-tenant part must decline
	//    via QueryColumnMetadataAggregatesForBoundRLSEq without scanning rows.
	boundCP := *cp
	boundCP.rlsOnlyFilter = true
	boundCP.rlsOnlyTenantField = "tenant_id"
	boundCP.rlsOnlyTenantVal = "t1"
	if boundCP.radixBudgetTightForSpeculative(ctxT1, perTenant, nil, 3, true) {
		t.Fatalf("expected mixed-tenant bound RLS preflight to decline (return false) without scanning")
	}

	// 2. Non-rlsOnlyFilter RLS plan must skip the generic metadata preflight entirely.
	nonBoundCP := *cp
	nonBoundCP.rlsOnlyFilter = false
	if nonBoundCP.radixBudgetTightForSpeculative(ctxT1, perTenant, nil, 3, true) {
		t.Fatalf("expected non-bound RLS preflight to return false without calling generic metadata aggregates")
	}

	// 3. End-to-end execution still enforces MaxScanDocs and returns exact tenant-scoped rows.
	//    The mixed-tenant part has perTenant*2 rows, so MaxScanDocs=perTenant*2 fits
	//    while MaxScanDocs=1 fails closed.
	cpRun, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2, MaxScanDocs: perTenant * 2})
	if err != nil {
		t.Fatalf("Compile(run): %v", err)
	}
	res, err := cpRun.Execute(ctxT1)
	if err != nil {
		t.Fatalf("Execute(t1): %v", err)
	}
	if len(res.Rows) != 5 {
		t.Fatalf("rows=%d want 5", len(res.Rows))
	}
	if res.Stats.RowsExamined > perTenant*2 {
		t.Fatalf("RowsExamined=%d exceeds MaxScanDocs=%d", res.Stats.RowsExamined, perTenant*2)
	}
	// Too-tight MaxScanDocs fails closed.
	cpTight, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2, MaxScanDocs: 1})
	if err != nil {
		t.Fatalf("Compile(tight): %v", err)
	}
	if _, err := cpTight.Execute(ctxT1); !errors.Is(err, ErrScanLimitExceeded) {
		t.Fatalf("tight Execute(t1) err=%v want ErrScanLimitExceeded", err)
	}
}

func BenchmarkRadixGroupBy_UnorderedLimit10_ValueSetVsHash(b *testing.B) {
	pad := strings.Repeat("search_phrase_bench_", 3)
	q17Plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "UserID", Expr: Field("UserID")},
				{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
			},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
		Limit: 10,
	}

	for _, layout := range []struct {
		name      string
		clustered bool
	}{
		{name: "Clustered", clustered: true},
		{name: "Unclustered", clustered: false},
	} {
		b.Run(layout.name, func(b *testing.B) {
			col, mgr, cleanup := buildRadixLimitSampleCollection(b, 32, 8, 512, func(p, g, r, globalRow int) map[string]any {
				var uid int64
				if layout.clustered {
					uid = int64(p*20000 + g*1000 + (r % 256))
				} else {
					uid = int64(fmix64(uint64(globalRow/2) + 0x9e3779b97f4a7c15))
				}
				return map[string]any{
					"UserID":       uid,
					"ClientIP":     int64(r % 64),
					"CounterID":    int64(62),
					"IsRefresh":    int64(r & 1),
					"Metric":       float64(r),
					"SearchPhrase": fmt.Sprintf("bench_p%02d_g%d_r%03d_%s", p, g, r%256, pad),
				}
			})
			defer cleanup()

			for _, mode := range []struct {
				name  string
				hooks *radixSpillTestHooks
			}{
				{name: "ValueSetZonePruned", hooks: nil},
				{name: "HashSample_16of512", hooks: &radixSpillTestHooks{forcePartitions: 512, forceSampleParts: 16}},
				{name: "FullNoSample_512", hooks: &radixSpillTestHooks{forcePartitions: 512, forceSampleParts: 512}},
			} {
				b.Run(mode.name, func(b *testing.B) {
					radixTestHooks.Store(mode.hooks)
					defer radixTestHooks.Store(nil)
					cp, err := Compile(col, mgr, q17Plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4})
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
		})
	}
}
