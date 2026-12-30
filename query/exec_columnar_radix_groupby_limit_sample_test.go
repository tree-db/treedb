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

		// Combined probe (10,000) + main pass (10,000) = 20,000 > MaxScanDocs=15,000.
		limitedOpts := qOpts
		limitedOpts.MaxScanDocs = 15000
		cpLim, err := Compile(col, mgr, nullPlan, limitedOpts)
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		if _, err := cpLim.Execute(context.Background()); !errors.Is(err, ErrScanLimitExceeded) {
			t.Fatalf("all-NULL MaxScanDocs=15000 got err=%v want ErrScanLimitExceeded", err)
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

	// Verify MaxScanDocs enforces cumulative probe + value-set + hash retry!
	limOpts := qOpts
	limOpts.MaxScanDocs = int64(parts*rowsPerPart) + 10000 // enough for 1 full pass, not probe+vs+hash
	cpLim, err := Compile(col, mgr, plan, limOpts)
	if err != nil {
		t.Fatalf("Compile limited: %v", err)
	}
	if _, err := cpLim.Execute(context.Background()); !errors.Is(err, ErrScanLimitExceeded) {
		t.Fatalf("skewed retry MaxScanDocs got err=%v want ErrScanLimitExceeded", err)
	}
}

func TestRadixLeadKeyIntervalSample_BlockCacheDisabledBoundedProbeSelection(t *testing.T) {
	cmd := exec.Command(os.Args[0], "-test.run=^TestRadixLeadKeyIntervalSample_BlockCacheDisabledSubprocess$")
	cmd.Env = append(os.Environ(), "TREEDB_COLUMN_BLOCK_CACHE_MB=0", "TREEDB_LEAD_SAMPLE_BLOCK_CACHE_OFF=1")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("block-cache-disabled subprocess failed: %v\n%s", err, string(out))
	}
}

func TestRadixLeadKeyIntervalSample_BlockCacheDisabledSubprocess(t *testing.T) {
	if os.Getenv("TREEDB_LEAD_SAMPLE_BLOCK_CACHE_OFF") != "1" {
		t.Skip("helper subprocess test invoked by TestRadixLeadKeyIntervalSample_BlockCacheDisabledBoundedProbeSelection")
	}

	// 1 large part of 40,000 rows (> 16,384 so shouldProbeRadixLeadingKey is true)
	// with a mostly-matching non-dict filter (CounterID != 0 matches ~95% = 38,000 rows).
	// With TREEDB_COLUMN_BLOCK_CACHE_MB=0, ScanProjectedColumnsParallel delivers the
	// entire 40,000-row part to the probe callback; the probe must use a bounded
	// chunked selection buffer (<= 1024 and <= selChunkCap) rather than allocating
	// an unbounded 38,000-row selection slice.
	const totalRows = 40000
	col, mgr, cleanup := buildRadixLimitSampleCollection(t, 1, 1, totalRows, func(p, g, r, globalRow int) map[string]any {
		cid := int64(62)
		if r%20 == 0 {
			cid = 0 // 5% rejected, 95% match -> prevents always-true bypass!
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

	// Case 1: Unbounded MaxMemoryBytes -> probe still bounds selection chunk to <= 1024.
	_, telUnb, stUnb, sawUnb := assertUnorderedLimitMatchesFullRef(t, "Uncached_Unbounded", col, mgr, plan, QueryOptions{
		NullSemantics: NullSemanticsSQL,
		Workers:       2,
	}, nil)
	if !telUnb.usedRadix || !telUnb.sampledFastPath || !sawUnb || !stUnb.usedValueSet || stUnb.populateDictHashes {
		t.Fatalf("Uncached_Unbounded: tel=%+v saw=%v st=%+v", telUnb, sawUnb, stUnb)
	}
	if stUnb.probeMaxBatchRows < totalRows {
		t.Fatalf("expected whole-part batch (%d rows) with block cache disabled, got probeMaxBatchRows=%d",
			totalRows, stUnb.probeMaxBatchRows)
	}
	if stUnb.probeChunkCap <= 0 || stUnb.probeChunkCap > 1024 {
		t.Fatalf("Uncached_Unbounded: probeChunkCap=%d want in (0, 1024]", stUnb.probeChunkCap)
	}
	if stUnb.probeMaxChunkLen <= 0 || stUnb.probeMaxChunkLen > stUnb.probeChunkCap {
		t.Fatalf("Uncached_Unbounded: probeMaxChunkLen=%d want in (0, %d]", stUnb.probeMaxChunkLen, stUnb.probeChunkCap)
	}

	// Case 2: Tight MaxMemoryBytes -> probe chunk cap must stay <= radix selection budget selChunkCap.
	const tightMem = int64(512 * 1024)
	_, wantSelCap, _, bErr := planRadixSelectionBudget(tightMem, 2, true)
	if bErr != nil || wantSelCap <= 0 {
		t.Fatalf("planRadixSelectionBudget(%d): cap=%d err=%v", tightMem, wantSelCap, bErr)
	}
	_, telTight, stTight, sawTight := assertUnorderedLimitMatchesFullRef(t, "Uncached_TightMem", col, mgr, plan, QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		Workers:        2,
		MaxMemoryBytes: tightMem,
	}, nil)
	if !telTight.usedRadix || !telTight.sampledFastPath || !sawTight || !stTight.usedValueSet {
		t.Fatalf("Uncached_TightMem: tel=%+v saw=%v st=%+v", telTight, sawTight, stTight)
	}
	if stTight.probeChunkCap <= 0 || stTight.probeChunkCap > wantSelCap || stTight.probeChunkCap > 1024 {
		t.Fatalf("Uncached_TightMem: probeChunkCap=%d want <= min(%d, 1024)", stTight.probeChunkCap, wantSelCap)
	}
	if stTight.probeMaxChunkLen <= 0 || stTight.probeMaxChunkLen > stTight.probeChunkCap {
		t.Fatalf("Uncached_TightMem: probeMaxChunkLen=%d want in (0, %d]", stTight.probeMaxChunkLen, stTight.probeChunkCap)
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
