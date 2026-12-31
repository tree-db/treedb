package query

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

func TestW3Filter_SelectivityOrderAndSmallIntInCompilation(t *testing.T) {
	// Q42-style conjunction in unfavorable SQL order (low-selectivity predicates first).
	expr := And(
		Gte(Field("EventDate"), Lit(Int64Value(15887))),
		And(
			Lte(Field("EventDate"), Lit(Int64Value(15917))),
			And(
				Eq(Field("IsRefresh"), Lit(Int64Value(0))),
				And(
					&Expr{
						Kind:  ExprInList,
						Child: Field("TraficSourceID"),
						List:  []Value{Int64Value(-1), Int64Value(6), Int64Value(-1)}, // duplicate should dedup
					},
					And(
						Neq(Field("IsLink"), Lit(Int64Value(0))),
						And(
							Eq(Field("CounterID"), Lit(Int64Value(62))),
							And(
								Eq(Field("RefererHash"), Lit(Int64Value(3594120000172545465))),
								Eq(Field("URLHash"), Lit(Int64Value(2868770270353813622))),
							),
						),
					),
				),
			),
		),
	)

	slots := map[string]int{
		"EventDate":      0,
		"IsRefresh":      1,
		"TraficSourceID": 2,
		"IsLink":         3,
		"CounterID":      4,
		"RefererHash":    5,
		"URLHash":        6,
	}
	ce, err := CompileExpr(expr, func(p string) int { return slots[p] }, nil)
	if err != nil {
		t.Fatalf("compileExpr: %v", err)
	}
	preds, ok := compileColumnarFastFilter(ce)
	if !ok {
		t.Fatalf("expected compileColumnarFastFilter to succeed")
	}
	if len(preds) != 8 {
		t.Fatalf("expected 8 predicates, got %d", len(preds))
	}

	// Verify small IN deduplicated to intSmallLen == 2 and retained intSet.
	inPred := preds[3]
	if inPred.kind != colPredIntIn || inPred.intSmallLen != 2 || len(inPred.intSet) != 2 {
		t.Fatalf("unexpected small IN pred: kind=%v smallLen=%d setLen=%d", inPred.kind, inPred.intSmallLen, len(inPred.intSet))
	}
	if !inPred.intInContains(-1) || !inPred.intInContains(6) || inPred.intInContains(0) {
		t.Fatalf("intInContains mismatch for small IN")
	}

	// Build a minimal batch and check buildActiveDictPredLUTs ordering.
	batch := &collections.ProjectedColumnBatch{
		Rows: 2,
		Columns: []collections.ProjectedColumnSlice{
			{Name: "EventDate", Kind: collections.ProjectedColumnInt64, Int64s: []int64{15890, 15900}},
			{Name: "IsRefresh", Kind: collections.ProjectedColumnInt64, Int64s: []int64{0, 0}},
			{Name: "TraficSourceID", Kind: collections.ProjectedColumnInt64, Int64s: []int64{-1, 6}},
			{Name: "IsLink", Kind: collections.ProjectedColumnInt64, Int64s: []int64{1, 1}},
			{Name: "CounterID", Kind: collections.ProjectedColumnInt64, Int64s: []int64{62, 62}},
			{Name: "RefererHash", Kind: collections.ProjectedColumnInt64, Int64s: []int64{3594120000172545465, 111}},
			{Name: "URLHash", Kind: collections.ProjectedColumnInt64, Int64s: []int64{2868770270353813622, 222}},
		},
	}
	_, order, allTrue, impossible := buildActiveDictPredLUTs(batch, preds, nil, NullSemanticsSQL)
	if allTrue || impossible {
		t.Fatalf("unexpected allTrue=%v impossible=%v", allTrue, impossible)
	}
	// Expected ascending score order:
	// 0: RefererHash (idx 6, score 1)
	// 1: URLHash     (idx 7, score 1)
	// 2: CounterID   (idx 5, score 3)
	// 3: TraficSourceID IN (idx 3, score 14)
	// 4: IsRefresh=0 (idx 2, score 25)
	// 5: EventDate>= (idx 0, score 35)
	// 6: EventDate<= (idx 1, score 35)
	// 7: IsLink<>0   (idx 4, score 85)
	wantOrder := []int{6, 7, 5, 3, 2, 0, 1, 4}
	if !slices.Equal(order, wantOrder) {
		t.Fatalf("selectivity order = %v, want %v", order, wantOrder)
	}

	// Verify PreFilterGranule preserves selectivity order on BOTH granule 1 and
	// granule 2 of the same part (samePart == true).
	pf := buildColumnarPreFilterSpec(
		[]string{"EventDate", "IsRefresh", "TraficSourceID", "IsLink", "CounterID", "RefererHash", "URLHash", "Payload"},
		ce, preds, NullSemanticsSQL, 1, false,
	)
	if pf == nil {
		t.Fatal("expected non-nil columnarPreFilterSpec")
	}
	defer pf.release()
	preFn := pf.makePreFilterGranuleFn(context.Background(), nil, 0, nil)
	g1 := &collections.ProjectedColumnBatch{
		Rows:                     2,
		Generation:               1,
		PartID:                   9,
		PartIdx:                  0,
		GranulePhysicalFirstRows: []int{0},
		Columns:                  batch.Columns,
	}
	g2 := &collections.ProjectedColumnBatch{
		Rows:                     2,
		Generation:               1,
		PartID:                   9,
		PartIdx:                  0,
		GranulePhysicalFirstRows: []int{2},
		Columns:                  batch.Columns,
	}
	if keep, err := preFn(0, g1); err != nil || !keep {
		t.Fatalf("g1 preFn: keep=%v err=%v", keep, err)
	}
	if !slices.Equal(pf.workers[0].order, wantOrder) {
		t.Fatalf("g1 prefilter order = %v, want %v", pf.workers[0].order, wantOrder)
	}
	if keep, err := preFn(0, g2); err != nil || !keep {
		t.Fatalf("g2 preFn: keep=%v err=%v", keep, err)
	}
	if !slices.Equal(pf.workers[0].order, wantOrder) {
		t.Fatalf("g2 (samePart) prefilter order = %v, want %v", pf.workers[0].order, wantOrder)
	}
}

func TestW3Filter_IntInSizesNullsNegativesAndParity(t *testing.T) {
	// Test 0 (manual empty set), 1, 2, 3, 4, 5, 8, 16, 17, 32 elements for both
	// IN and NOT IN, including negative ints, 0, MinInt64, MaxInt64, NULLs,
	// Missing rows, and Visible row masks across ALL columnar filter entrypoints.
	vals := []int64{
		math.MinInt64, -100, -1, 0, 1, 2, 3, 4, 5, 6, 7, 8,
		15, 16, 17, 31, 32, 999, math.MaxInt64, -1, 6, 0,
	}
	n := len(vals)
	valid := make([]bool, n)
	missing := make([]bool, n)
	vis := make([]bool, n)
	for i := range vals {
		valid[i] = i%7 != 0
		missing[i] = i%11 == 0
		vis[i] = i%5 != 0
	}

	sizeCases := [][]int64{
		{}, // manual empty set
		{-1},
		{-1, 6},
		{math.MinInt64, 0, math.MaxInt64},
		{-100, -1, 6, 999},
		{-1, 0, 1, 2, 3},
		{-100, -1, 0, 1, 2, 3, 6, math.MaxInt64},
		{-100, -1, 0, 1, 2, 3, 4, 5, 6, 7, 8, 15, 16, 999, math.MinInt64, math.MaxInt64},
		{-100, -1, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14}, // 17 -> map fallback
		func() []int64 {
			out := make([]int64, 32)
			for i := range out {
				out[i] = int64(i) - 5
			}
			return out
		}(),
	}

	for _, elems := range sizeCases {
		for _, negated := range []bool{false, true} {
			for _, withNulls := range []bool{false, true} {
				for _, withVis := range []bool{false, true} {
					var pred columnarFastPred
					if len(elems) == 0 {
						pred = columnarFastPred{
							slotIdx: 0,
							kind:    colPredIntIn,
							intSet:  map[int64]struct{}{},
							negated: negated,
						}
					} else {
						list := make([]Value, len(elems))
						for i, v := range elems {
							list[i] = Int64Value(v)
						}
						e := &Expr{Kind: ExprInList, Child: Field("c"), List: list, Negated: negated}
						ce, err := CompileExpr(e, func(p string) int { return 0 }, nil)
						if err != nil {
							t.Fatalf("compileExpr len=%d neg=%v: %v", len(elems), negated, err)
						}
						preds, ok := compileColumnarFastFilter(ce)
						if !ok || len(preds) != 1 {
							t.Fatalf("compileColumnarFastFilter failed len=%d", len(elems))
						}
						pred = preds[0]
						if len(elems) <= columnarIntInSmallMax && int(pred.intSmallLen) != len(elems) {
							t.Fatalf("expected intSmallLen=%d, got %d", len(elems), pred.intSmallLen)
						}
						if len(elems) > columnarIntInSmallMax && pred.intSmallLen != 0 {
							t.Fatalf("expected map fallback (intSmallLen=0) for len=%d, got %d", len(elems), pred.intSmallLen)
						}
					}

					col := collections.ProjectedColumnSlice{
						Name:   "c",
						Kind:   collections.ProjectedColumnInt64,
						Int64s: vals,
					}
					if withNulls {
						col.Valid = valid
						col.Missing = missing
					}
					batch := &collections.ProjectedColumnBatch{
						Rows:    n,
						Columns: []collections.ProjectedColumnSlice{col},
					}
					if withVis {
						batch.Visible = vis
					}

					// Ground truth.
					refSet := make(map[int64]struct{}, len(elems))
					for _, v := range elems {
						refSet[v] = struct{}{}
					}
					var want []int
					for r := 0; r < n; r++ {
						if withVis && !vis[r] {
							continue
						}
						if withNulls && (!valid[r] || missing[r]) {
							continue
						}
						_, found := refSet[vals[r]]
						if found != negated {
							want = append(want, r)
						}
					}

					preds := []columnarFastPred{pred}
					gotFast, ok := evalColumnarFastFilterMask(batch, preds, nil, nil, NullSemanticsSQL)
					if !ok || !slices.Equal(gotFast, want) {
						t.Fatalf("evalColumnarFastFilterMask len=%d neg=%v null=%v vis=%v: got=%v want=%v", len(elems), negated, withNulls, withVis, gotFast, want)
					}
					gotDict, ok := evalColumnarDictFilterMask(batch, preds, nil, nil, NullSemanticsSQL)
					if !ok || !slices.Equal(gotDict, want) {
						t.Fatalf("evalColumnarDictFilterMask len=%d neg=%v null=%v vis=%v: got=%v want=%v", len(elems), negated, withNulls, withVis, gotDict, want)
					}
					gotCnt, ok := countColumnarDictFilterMatches(batch, preds, nil, nil, NullSemanticsSQL)
					if !ok || gotCnt != int64(len(want)) {
						t.Fatalf("countColumnarDictFilterMatches len=%d neg=%v null=%v vis=%v: got=%d want=%d", len(elems), negated, withNulls, withVis, gotCnt, len(want))
					}
					gotAny := rangeHasColumnarDictFilterMatch(batch, preds, nil, []int{0}, 0, n)
					if gotAny != (len(want) > 0) {
						t.Fatalf("rangeHasColumnarDictFilterMatch single len=%d neg=%v null=%v vis=%v: got=%v want=%v", len(elems), negated, withNulls, withVis, gotAny, len(want) > 0)
					}

					// Multi-predicate refinement path: add a dummy second predicate that matches all non-null rows.
					preds2 := []columnarFastPred{
						{slotIdx: 0, kind: colPredIntNeq, intVal: 123456789},
						pred,
					}
					gotRefine, ok := evalColumnarFastFilterMask(batch, preds2, nil, nil, NullSemanticsSQL)
					if !ok || !slices.Equal(gotRefine, want) {
						t.Fatalf("refine evalColumnarFastFilterMask len=%d neg=%v: got=%v want=%v", len(elems), negated, gotRefine, want)
					}
					luts2 := make([][]uint8, len(preds2))
					gotRefine2 := evalColumnarDictFilterMaskWithLUTs(batch, preds2, luts2, []int{0, 1}, nil)
					if !slices.Equal(gotRefine2, want) {
						t.Fatalf("refine evalColumnarDictFilterMaskWithLUTs len=%d neg=%v: got=%v want=%v", len(elems), negated, gotRefine2, want)
					}
					gotAnyMulti := rangeHasColumnarDictFilterMatch(batch, preds2, luts2, []int{1, 0}, 0, n)
					if gotAnyMulti != (len(want) > 0) {
						t.Fatalf("rangeHasColumnarDictFilterMatch multi len=%d neg=%v: got=%v want=%v", len(elems), negated, gotAnyMulti, len(want) > 0)
					}
				}
			}
		}
	}
}

func TestW3Filter_PreFilterSurvivorHandoffAndFailClosedGuards(t *testing.T) {
	ctx := context.Background()
	expr := And(
		Eq(Field("IsRefresh"), Lit(Int64Value(0))),
		And(
			&Expr{Kind: ExprInList, Child: Field("TraficSourceID"), List: []Value{Int64Value(-1), Int64Value(6)}},
			Eq(Field("RefererHash"), Lit(Int64Value(3594120000172545465))),
		),
	)
	slotsPF := map[string]int{"IsRefresh": 0, "TraficSourceID": 1, "RefererHash": 2}
	ce, err := CompileExpr(expr, func(p string) int { return slotsPF[p] }, nil)
	if err != nil {
		t.Fatalf("compileExpr: %v", err)
	}
	preds, ok := compileColumnarFastFilter(ce)
	if !ok {
		t.Fatal("expected fast filter")
	}

	pf := buildColumnarPreFilterSpec(
		[]string{"IsRefresh", "TraficSourceID", "RefererHash", "Payload"},
		ce, preds, NullSemanticsSQL, 2, false,
	)
	if pf == nil {
		t.Fatal("expected non-nil preFilter")
	}
	pf.setCollectSurvivors(true)
	defer pf.release()

	preFn := pf.makePreFilterGranuleFn(ctx, nil, 0, nil)
	vis := []bool{true, false, true, true, true}
	preBatch := &collections.ProjectedColumnBatch{
		Rows:                     5,
		Generation:               3,
		PartID:                   7,
		PartIdx:                  1,
		GranulePhysicalFirstRows: []int{100},
		Visible:                  vis,
		Columns: []collections.ProjectedColumnSlice{
			{Name: "IsRefresh", Kind: collections.ProjectedColumnInt64, Int64s: []int64{0, 0, 0, 1, 0}},
			{Name: "TraficSourceID", Kind: collections.ProjectedColumnInt64, Int64s: []int64{-1, -1, 6, -1, 6}},
			{Name: "RefererHash", Kind: collections.ProjectedColumnInt64, Int64s: []int64{3594120000172545465, 3594120000172545465, 3594120000172545465, 3594120000172545465, 999}},
		},
	}

	keep, err := preFn(0, preBatch)
	if err != nil || !keep {
		t.Fatalf("preFn: keep=%v err=%v", keep, err)
	}
	// Matching rows are 0 and 2 (row 1 is invisible, row 3 IsRefresh=1, row 4 RefererHash!=target).
	fullBatch := *preBatch
	rows, ok := pf.consumePreFilteredRows(0, &fullBatch)
	if !ok || !slices.Equal(rows, []int{0, 2}) {
		t.Fatalf("consumePreFilteredRows: ok=%v rows=%v, want [0 2]", ok, rows)
	}
	// Single-use: second consume on same batch must fail closed.
	if _, ok := pf.consumePreFilteredRows(0, &fullBatch); ok {
		t.Fatalf("expected second consumePreFilteredRows to return false")
	}

	// Fail-closed checks on any granule/metadata mismatch.
	mismatches := []struct {
		name   string
		mutate func(b *collections.ProjectedColumnBatch)
	}{
		{"wrong_part_id", func(b *collections.ProjectedColumnBatch) { b.PartID = 8 }},
		{"wrong_phys_first_row", func(b *collections.ProjectedColumnBatch) { b.GranulePhysicalFirstRows = []int{101} }},
		{"multi_granule_fallback", func(b *collections.ProjectedColumnBatch) { b.GranulePhysicalFirstRows = []int{100, 105} }},
		{"wrong_rows", func(b *collections.ProjectedColumnBatch) { b.Rows = 4 }},
		{"changed_zone_mask", func(b *collections.ProjectedColumnBatch) { b.AlwaysTrueZoneMask = 1 }},
		{"non_empty_zone_slice", func(b *collections.ProjectedColumnBatch) { b.AlwaysTrueZonePreds = []bool{true} }},
		{"different_vis_slice", func(b *collections.ProjectedColumnBatch) { b.Visible = []bool{true, false, true, true, true} }},
		{"nil_vis_mismatch", func(b *collections.ProjectedColumnBatch) { b.Visible = nil }},
	}
	for _, tc := range mismatches {
		if keep, err := preFn(0, preBatch); err != nil || !keep {
			t.Fatalf("%s: re-seed preFn failed: keep=%v err=%v", tc.name, keep, err)
		}
		bad := *preBatch
		tc.mutate(&bad)
		if _, ok := pf.consumePreFilteredRows(0, &bad); ok {
			t.Fatalf("%s: expected consumePreFilteredRows to fail closed", tc.name)
		}
	}
}

func TestW3Filter_LUTPoolBoundsZeroingAndConcurrentRace(t *testing.T) {
	// 1. Bucket boundaries, zeroing, tight maxCap, and strict max cap enforcement.
	for _, n := range []int{1, 17, 255, 256, 257, 1024, 8192, 8193, 65536, maxPooledColumnarLUTCap} {
		b := acquireColumnarLUT(n, 0)
		if len(b) != n {
			t.Fatalf("acquireColumnarLUT(%d): len=%d", n, len(b))
		}
		for i := range b {
			b[i] = 0xAA
		}
		releaseColumnarLUT(b)

		b2 := acquireColumnarLUT(n, 0)
		if len(b2) != n {
			t.Fatalf("re-acquire(%d): len=%d", n, len(b2))
		}
		for i, v := range b2 {
			if v != 0 {
				t.Fatalf("re-acquire(%d) dirty byte at %d: %#x", n, i, v)
			}
		}
		releaseColumnarLUT(b2)
	}

	// Oversized buffer > maxPooledColumnarLUTCap must bypass the pool.
	over := acquireColumnarLUT(maxPooledColumnarLUTCap+1, 0)
	if len(over) != maxPooledColumnarLUTCap+1 {
		t.Fatalf("oversized len=%d", len(over))
	}
	releaseColumnarLUT(over)

	// Tight maxCap prevents power-of-2 rounding from exceeding budget.
	tight := acquireColumnarLUT(9216, 10000)
	if len(tight) != 9216 || cap(tight) > 10000 {
		t.Fatalf("tight maxCap violated: len=%d cap=%d want cap<=10000", len(tight), cap(tight))
	}
	releaseColumnarLUT(tight)

	// Regression: releasing a non-power-of-two exact-sized buffer (e.g. 9216 B)
	// must NOT pollute the 8192 B bucket or bounce a subsequent capped (8192, 8192) request.
	exact8K := acquireColumnarLUT(8192, 8192)
	if cap(exact8K) != 8192 {
		t.Fatalf("expected 8192-cap buffer, got %d", cap(exact8K))
	}
	releaseColumnarLUT(exact8K)
	nonPow2 := make([]uint8, 9216)
	releaseColumnarLUT(nonPow2)
	reused8K := acquireColumnarLUT(8192, 8192)
	if cap(reused8K) != 8192 {
		t.Fatalf("expected capped 8192 request to get 8192-cap buffer, got %d", cap(reused8K))
	}
	releaseColumnarLUT(reused8K)

	// Regression: two active 300-byte LUTs under an exact 600-byte budget must
	// both succeed without the first LUT rounding up to 512 B and starving the second.
	{
		makeSmallDictCol := func(name string, dLen int) collections.ProjectedColumnSlice {
			var arena []byte
			offs := make([]uint32, dLen+1)
			for i := 0; i < dLen; i++ {
				offs[i] = uint32(len(arena))
				arena = append(arena, fmt.Sprintf("hit-%04d", i)...)
			}
			offs[dLen] = uint32(len(arena))
			return collections.ProjectedColumnSlice{
				Name:         name,
				Kind:         collections.ProjectedColumnString,
				DictArena:    arena,
				DictOffsets:  offs,
				DictCodesU32: []uint32{0, 1},
			}
		}
		tightBatch := &collections.ProjectedColumnBatch{
			Rows:                     2,
			Generation:               2,
			PartID:                   11,
			PartIdx:                  0,
			GranulePhysicalFirstRows: []int{0},
			Columns: []collections.ProjectedColumnSlice{
				makeSmallDictCol("C0", 300),
				makeSmallDictCol("C1", 300),
			},
		}
		tExpr := And(Like(Field("C0"), "%hit-%"), Like(Field("C1"), "%hit-%"))
		tSlots := map[string]int{"C0": 0, "C1": 1}
		tCE, err := CompileExpr(tExpr, func(p string) int { return tSlots[p] }, nil)
		if err != nil {
			t.Fatalf("CompileExpr tight 600B: %v", err)
		}
		tPreds, ok := compileColumnarFastFilter(tCE)
		if !ok {
			t.Fatal("expected fast filter for tight 600B")
		}

		// columnarPartLUTCache under exact 600-byte budget.
		var cur atomic.Int64
		var cache columnarPartLUTCache
		cache.setMemoryBudget(&cur, 600)
		luts, order, allTrue, impossible, ok := cache.evalActiveLUTs(tightBatch, tPreds, NullSemanticsSQL)
		if err := cache.takeBudgetErr(); err != nil {
			t.Fatalf("PartLUTCache 2x300B under 600B budget failed: %v", err)
		}
		if !ok || allTrue || impossible || len(luts) != 2 || len(order) != 2 {
			t.Fatalf("PartLUTCache 2x300B unexpected result: ok=%v allTrue=%v imp=%v", ok, allTrue, impossible)
		}
		if cur.Load() > 600 {
			t.Fatalf("PartLUTCache 2x300B exceeded budget: cur=%d > 600", cur.Load())
		}
		cache.release()
		if cur.Load() != 0 {
			t.Fatalf("PartLUTCache curMem leak: %d", cur.Load())
		}

		// columnarPreFilterSpec (part and granule modes) under exact 600-byte budget.
		for _, granuleMode := range []bool{false, true} {
			pf := buildColumnarPreFilterSpec([]string{"C0", "C1", "Payload"}, tCE, tPreds, NullSemanticsSQL, 1, false)
			pf.setMemoryBudget(&cur, 600)
			if granuleMode {
				pf.setCollectSurvivors(true)
				keep, err := pf.makePreFilterGranuleFn(context.Background(), nil, 0, nil)(0, tightBatch)
				if err != nil || !keep {
					t.Fatalf("PreFilterGranule 2x300B under 600B failed: keep=%v err=%v cur=%d", keep, err, cur.Load())
				}
			} else {
				keep, err := pf.makePreFilterFn(context.Background(), nil, 0, nil)(0, tightBatch, nil)
				if err != nil || !keep {
					t.Fatalf("PreFilter 2x300B under 600B failed: keep=%v err=%v cur=%d", keep, err, cur.Load())
				}
			}
			if cur.Load() > 600 {
				t.Fatalf("PreFilter granule=%v 2x300B exceeded budget: cur=%d > 600", granuleMode, cur.Load())
			}
			pf.release()
			if cur.Load() != 0 {
				t.Fatalf("PreFilter granule=%v curMem leak: %d", granuleMode, cur.Load())
			}
		}
	}

	// Regression: rejected multi-predicate granule must NOT allocate ws.matchedRows,
	// and tight maxMem on survivor growth must stay within budget and fail open cleanly.
	{
		const nRows = 1024
		colA := make([]int64, nRows)
		colB := make([]int64, nRows)
		for i := range colA {
			colA[i] = 77777 // 100% match pred 0
			colB[i] = 1     // 0% match pred 1 (wants 0)
		}
		rejBatch := &collections.ProjectedColumnBatch{
			Rows:                     nRows,
			Generation:               3,
			PartID:                   1,
			PartIdx:                  0,
			GranulePhysicalFirstRows: []int{0},
			Columns: []collections.ProjectedColumnSlice{
				{Name: "A", Kind: collections.ProjectedColumnInt64, Int64s: colA},
				{Name: "B", Kind: collections.ProjectedColumnInt64, Int64s: colB},
			},
		}
		rExpr := And(Eq(Field("A"), Lit(Int64Value(77777))), Eq(Field("B"), Lit(Int64Value(0))))
		rSlots := map[string]int{"A": 0, "B": 1}
		rCE, _ := CompileExpr(rExpr, func(p string) int { return rSlots[p] }, nil)
		rPreds, _ := compileColumnarFastFilter(rCE)
		pf := buildColumnarPreFilterSpec([]string{"A", "B", "Payload"}, rCE, rPreds, NullSemanticsSQL, 1, false)
		var cur atomic.Int64
		pf.setMemoryBudget(&cur, 256)
		pf.setCollectSurvivors(true)
		preFn := pf.makePreFilterGranuleFn(context.Background(), nil, 0, nil)
		keep, err := preFn(0, rejBatch)
		if err != nil || keep {
			t.Fatalf("expected rejected granule keep=false err=nil, got keep=%v err=%v", keep, err)
		}
		if cap(pf.workers[0].matchedRows) != 0 || pf.workers[0].matchedRowsAcc != 0 || cur.Load() != 0 {
			t.Fatalf("rejected granule allocated survivor buffer: cap=%d acc=%d cur=%d", cap(pf.workers[0].matchedRows), pf.workers[0].matchedRowsAcc, cur.Load())
		}

		// Now make all 1024 rows match so survivor slice (8192 B) exceeds 256 B budget:
		// must fail open (keep=true, matchedValid=false) without exceeding budget.
		for i := range colB {
			colB[i] = 0
		}
		keep, err = preFn(0, rejBatch)
		if err != nil || !keep {
			t.Fatalf("tight-budget survivor granule expected fail-open keep=true err=nil, got keep=%v err=%v", keep, err)
		}
		if _, handoffOK := pf.consumePreFilteredRows(0, rejBatch); handoffOK {
			t.Fatalf("expected handoff disabled when survivor growth exceeds maxMem")
		}
		if cur.Load() > 256 {
			t.Fatalf("survivor accounting exceeded budget: cur=%d > 256", cur.Load())
		}
		pf.release()
		if cur.Load() != 0 {
			t.Fatalf("expected cur=0 after pf.release(), got %d", cur.Load())
		}
	}

	// 2. Concurrent -race stress test across columnarPartLUTCache & columnarPreFilterSpec.
	makeDictCol := func(name string, dictSize, rows int, hitEvery int) collections.ProjectedColumnSlice {
		var arena []byte
		offs := make([]uint32, dictSize+1)
		for i := 0; i < dictSize; i++ {
			offs[i] = uint32(len(arena))
			if i%hitEvery == 0 {
				arena = append(arena, fmt.Sprintf("https://hit.example/%06d", i)...)
			} else {
				arena = append(arena, fmt.Sprintf("https://miss.example/%06d", i)...)
			}
		}
		offs[dictSize] = uint32(len(arena))
		codes := make([]uint32, rows)
		for r := 0; r < rows; r++ {
			codes[r] = uint32(r % dictSize)
		}
		return collections.ProjectedColumnSlice{
			Name:         name,
			Kind:         collections.ProjectedColumnString,
			DictArena:    arena,
			DictOffsets:  offs,
			DictCodesU32: codes,
		}
	}

	partSizes := []int{300, 1500, 9000, 4000, 18000}
	parts := make([]*collections.ProjectedColumnBatch, len(partSizes))
	for i, ds := range partSizes {
		parts[i] = &collections.ProjectedColumnBatch{
			Rows:                     64,
			Generation:               1,
			PartID:                   uint64(i + 1),
			PartIdx:                  i,
			GranulePhysicalFirstRows: []int{0},
			Columns: []collections.ProjectedColumnSlice{
				makeDictCol("URL", ds, 64, 8),
				makeDictCol("Title", ds/2+1, 64, 4),
			},
		}
	}

	expr := And(Like(Field("URL"), "%hit.example%"), Like(Field("Title"), "%hit.example%"))
	slotsLUT := map[string]int{"URL": 0, "Title": 1}
	ce, err := CompileExpr(expr, func(p string) int { return slotsLUT[p] }, nil)
	if err != nil {
		t.Fatalf("compileExpr: %v", err)
	}
	preds, ok := compileColumnarFastFilter(ce)
	if !ok {
		t.Fatal("expected fast filter")
	}

	const goroutines = 12
	const iters = 20
	var wg sync.WaitGroup
	errCh := make(chan error, goroutines)
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			ctx := context.Background()
			for it := 0; it < iters; it++ {
				var curMem atomic.Int64
				var maxMem int64
				if (gid+it)%3 == 0 {
					maxMem = 64 << 10 // tight budget exercising exact-size fallback & reclaim
				}

				// Exercise columnarPartLUTCache.
				var cache columnarPartLUTCache
				cache.setMemoryBudget(&curMem, maxMem)
				for _, p := range parts {
					luts, order, allTrue, impossible, ok := cache.evalActiveLUTs(p, preds, NullSemanticsSQL)
					if err := cache.takeBudgetErr(); err != nil {
						continue
					}
					if !ok || allTrue || impossible {
						errCh <- fmt.Errorf("cache unexpected ok=%v allTrue=%v imp=%v", ok, allTrue, impossible)
						return
					}
					got := evalColumnarDictFilterMaskWithLUTs(p, preds, luts, order, nil)
					if len(got) != 8 { // rows 0,8,16,24,32,40,48,56 match both %8==0 and %4==0
						errCh <- fmt.Errorf("cache matched=%d want 8", len(got))
						return
					}
				}
				cache.release()
				if curMem.Load() != 0 {
					errCh <- fmt.Errorf("cache curMem leak: %d", curMem.Load())
					return
				}

				// Exercise columnarPreFilterSpec with multi-worker parallel fan-out.
				pf := buildColumnarPreFilterSpec([]string{"URL", "Title", "Payload"}, ce, preds, NullSemanticsSQL, 4, false)
				pf.setMemoryBudget(&curMem, maxMem)
				pf.setCollectSurvivors(true)
				preFn := pf.makePreFilterGranuleFn(ctx, nil, 0, nil)
				var innerWG sync.WaitGroup
				for w := 0; w < 4; w++ {
					innerWG.Add(1)
					go func(wid int) {
						defer innerWG.Done()
						for _, p := range parts {
							keep, err := preFn(wid, p)
							if err != nil {
								return
							}
							if !keep {
								errCh <- fmt.Errorf("prefilter pruned matching part")
								return
							}
							if rows, ok := pf.consumePreFilteredRows(wid, p); ok && len(rows) != 8 {
								errCh <- fmt.Errorf("prefilter survivors=%d want 8", len(rows))
								return
							}
						}
					}(w)
				}
				innerWG.Wait()
				pf.release()
				if curMem.Load() != 0 {
					errCh <- fmt.Errorf("prefilter curMem leak: %d", curMem.Load())
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func TestW3Filter_GlobalStringCountDistinctLazyPartsAndHighWorkersParity(t *testing.T) {
	// 1. Unit-level check of lazy inline/refs allocation on globalStrDistinctWorkerParts.
	wp := &globalStrDistinctWorkerParts{}
	if wp.globalStrDistinctInlineParts != nil || wp.refs != nil {
		t.Fatalf("expected fresh workerParts to have nil inline and refs")
	}
	wp.syncPartCurAll()
	wp.refreshPartCurAll()
	_ = wp.ensureRefs()
	if wp.refs == nil || wp.globalStrDistinctInlineParts != nil {
		t.Fatalf("expected ensureRefs to leave inline nil")
	}
	var cur atomic.Int64
	releaseGlobalStrDistinctWorkerParts(wp, &cur)
	if cur.Load() != 0 {
		t.Fatalf("expected cur=0 after release, got %d", cur.Load())
	}

	// 2. End-to-end parity across empty, 1-part, multi-part, filtered, and high workers (192).
	ctx := context.Background()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() {
		_ = d.Close()
		cleanup()
	}()
	mgr := collections.NewCollectionManager(d)
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "CounterID", "path": "CounterID", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "EventDate", "path": "EventDate", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "IsRefresh", "path": "IsRefresh", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "TraficSourceID", "path": "TraficSourceID", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "RefererHash", "path": "RefererHash", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "URLHash", "path": "URLHash", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "URL", "path": "URL", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "w3_hits", Options: colOpts}); err != nil {
		t.Fatalf("create: %v", err)
	}
	col, err := mgr.OpenCollection("w3_hits")
	if err != nil {
		t.Fatalf("open col: %v", err)
	}

	runCountDistinct := func(filter *Expr, workers int) int64 {
		plan := QueryPlan{
			Filter:  filter,
			GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "d", Op: AggCountDistinct, Expr: Field("URL")}}},
		}
		cp, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: workers})
		if err != nil {
			t.Fatalf("compile workers=%d: %v", workers, err)
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("exec workers=%d: %v", workers, err)
		}
		if len(res.Rows) != 1 {
			t.Fatalf("expected 1 row, got %d", len(res.Rows))
		}
		return res.Rows[0].Values[0].I64
	}

	// Empty collection parity.
	if got := runCountDistinct(nil, 192); got != 0 {
		t.Fatalf("empty COUNT(DISTINCT) workers=192: got=%d want 0", got)
	}

	// Insert multiple separate parts with overlapping URLs, empty strings, and NULLs.
	const targetRefHash = int64(3594120000172545465)
	const targetURLHash = int64(2868770270353813622)
	allDistinct := make(map[string]struct{})
	q41Distinct := make(map[string]struct{})
	var q42Rows int64

	insertPart := func(partNum, rows int) {
		ids := make([][]byte, 0, rows)
		docs := make([][]byte, 0, rows)
		for i := 0; i < rows; i++ {
			cid := int64(62)
			if i%3 == 0 {
				cid = 100
			}
			edate := int64(15887 + (i % 40))
			isRef := int64(0)
			if i%20 == 0 {
				isRef = 1
			}
			tsrc := int64(i%9 - 2)
			rhash := int64(1000000 + i)
			if i%17 == 0 {
				rhash = targetRefHash
			}
			uhash := int64(2000000 + i)
			if i%34 == 0 {
				uhash = targetURLHash
			}
			var urlJSON string
			var urlVal string
			var hasURL bool
			switch {
			case i%29 == 0:
				urlJSON = "null"
			case i%23 == 0:
				urlJSON = `""`
				urlVal = ""
				hasURL = true
			default:
				urlVal = fmt.Sprintf("https://site.example/p/%d/%d", (partNum+i)%3, i%250)
				urlJSON = fmt.Sprintf("%q", urlVal)
				hasURL = true
			}
			ids = append(ids, []byte(fmt.Sprintf("p%d-r%05d", partNum, i)))
			docs = append(docs, []byte(fmt.Sprintf(
				`{"CounterID":%d,"EventDate":%d,"IsRefresh":%d,"TraficSourceID":%d,"RefererHash":%d,"URLHash":%d,"URL":%s}`,
				cid, edate, isRef, tsrc, rhash, uhash, urlJSON,
			)))
			if hasURL {
				allDistinct[urlVal] = struct{}{}
			}
			matchQ41 := cid == 62 && edate >= 15887 && edate <= 15917 && isRef == 0 && (tsrc == -1 || tsrc == 6) && rhash == targetRefHash
			if matchQ41 && hasURL {
				q41Distinct[urlVal] = struct{}{}
			}
			if matchQ41 && uhash == targetURLHash {
				q42Rows++
			}
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch part %d: %v", partNum, err)
		}
	}

	// Single-part parity.
	insertPart(0, 600)
	if got1, got192 := runCountDistinct(nil, 1), runCountDistinct(nil, 192); got1 != int64(len(allDistinct)) || got192 != got1 {
		t.Fatalf("single-part COUNT(DISTINCT): w1=%d w192=%d want=%d", got1, got192, len(allDistinct))
	}

	// Multi-part parity (4 parts).
	for p := 1; p < 4; p++ {
		insertPart(p, 600)
	}
	if got1, got192 := runCountDistinct(nil, 1), runCountDistinct(nil, 192); got1 != int64(len(allDistinct)) || got192 != got1 {
		t.Fatalf("multi-part COUNT(DISTINCT): w1=%d w192=%d want=%d", got1, got192, len(allDistinct))
	}

	// Filtered Q41-style COUNT(DISTINCT URL) parity (PreFilterGranule + survivor handoff + high workers).
	q41Filter := And(
		Gte(Field("EventDate"), Lit(Int64Value(15887))),
		And(
			Lte(Field("EventDate"), Lit(Int64Value(15917))),
			And(
				Eq(Field("IsRefresh"), Lit(Int64Value(0))),
				And(
					&Expr{Kind: ExprInList, Child: Field("TraficSourceID"), List: []Value{Int64Value(-1), Int64Value(6)}},
					And(
						Eq(Field("CounterID"), Lit(Int64Value(62))),
						Eq(Field("RefererHash"), Lit(Int64Value(targetRefHash))),
					),
				),
			),
		),
	)
	for _, disablePF := range []bool{false, true} {
		columnarPreFilterForceDisable.Store(disablePF)
		got1 := runCountDistinct(q41Filter, 1)
		got192 := runCountDistinct(q41Filter, 192)
		if got1 != int64(len(q41Distinct)) || got192 != got1 {
			columnarPreFilterForceDisable.Store(false)
			t.Fatalf("filtered Q41 COUNT(DISTINCT) disablePF=%v: w1=%d w192=%d want=%d", disablePF, got1, got192, len(q41Distinct))
		}
	}
	columnarPreFilterForceDisable.Store(false)

	// Q42-style COUNT(*) and row projection parity with PREWHERE enabled vs disabled.
	q42Filter := And(q41Filter, Eq(Field("URLHash"), Lit(Int64Value(targetURLHash))))
	for _, disablePF := range []bool{false, true} {
		columnarPreFilterForceDisable.Store(disablePF)
		cpCnt, err := Compile(col, mgr, QueryPlan{
			Filter:  q42Filter,
			GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "c", Op: AggCountStar}}},
		}, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 8})
		if err != nil {
			columnarPreFilterForceDisable.Store(false)
			t.Fatalf("compile q42 count: %v", err)
		}
		resCnt, err := cpCnt.Execute(ctx)
		if err != nil {
			columnarPreFilterForceDisable.Store(false)
			t.Fatalf("exec q42 count: %v", err)
		}
		if len(resCnt.Rows) != 1 || resCnt.Rows[0].Values[0].I64 != q42Rows {
			columnarPreFilterForceDisable.Store(false)
			t.Fatalf("q42 count disablePF=%v: got=%+v want=%d", disablePF, resCnt.Rows, q42Rows)
		}

		cpRows, err := Compile(col, mgr, QueryPlan{
			Filter:      q42Filter,
			PostProject: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
		}, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 8, OmitRowID: true})
		if err != nil {
			columnarPreFilterForceDisable.Store(false)
			t.Fatalf("compile q42 rows: %v", err)
		}
		resRows, err := cpRows.Execute(ctx)
		if err != nil {
			columnarPreFilterForceDisable.Store(false)
			t.Fatalf("exec q42 rows: %v", err)
		}
		if int64(len(resRows.Rows)) != q42Rows {
			columnarPreFilterForceDisable.Store(false)
			t.Fatalf("q42 rows disablePF=%v: got=%d want=%d", disablePF, len(resRows.Rows), q42Rows)
		}
	}
	columnarPreFilterForceDisable.Store(false)
}

// ============================================================================
// A/B Microbenchmarks (Targets 1, 2, and 3)
// ============================================================================

func BenchmarkW3Filter_Q41Q42IntPredAndSmallIN(b *testing.B) {
	const rows = 65536
	const targetRefHash = int64(3594120000172545465)
	const targetURLHash = int64(2868770270353813622)

	eventDate := make([]int64, rows)
	isRefresh := make([]int64, rows)
	traficSrc := make([]int64, rows)
	counterID := make([]int64, rows)
	refHash := make([]int64, rows)
	urlHash := make([]int64, rows)
	for r := 0; r < rows; r++ {
		eventDate[r] = 15887 + int64(r%31) // 100% match [15887..15917]
		if r%33 == 0 {
			isRefresh[r] = 1 // 97% match = 0
		}
		switch r % 5 {
		case 0:
			traficSrc[r] = -1
		case 1:
			traficSrc[r] = 6
		default:
			traficSrc[r] = int64(r % 10)
		}
		if r%4 == 0 {
			counterID[r] = 62 // 25% match
		} else {
			counterID[r] = int64(r % 100)
		}
		if r%1024 == 0 {
			refHash[r] = targetRefHash // ~0.1% match
		} else {
			refHash[r] = int64(r) * 7919
		}
		if r%4096 == 0 {
			urlHash[r] = targetURLHash // ~0.025% match
		} else {
			urlHash[r] = int64(r) * 104729
		}
	}

	batch := &collections.ProjectedColumnBatch{
		Rows:                     rows,
		Generation:               1,
		PartID:                   1,
		PartIdx:                  0,
		GranulePhysicalFirstRows: []int{0},
		Columns: []collections.ProjectedColumnSlice{
			{Name: "EventDate", Kind: collections.ProjectedColumnInt64, Int64s: eventDate},
			{Name: "IsRefresh", Kind: collections.ProjectedColumnInt64, Int64s: isRefresh},
			{Name: "TraficSourceID", Kind: collections.ProjectedColumnInt64, Int64s: traficSrc},
			{Name: "CounterID", Kind: collections.ProjectedColumnInt64, Int64s: counterID},
			{Name: "RefererHash", Kind: collections.ProjectedColumnInt64, Int64s: refHash},
			{Name: "URLHash", Kind: collections.ProjectedColumnInt64, Int64s: urlHash},
		},
	}

	expr := And(
		Gte(Field("EventDate"), Lit(Int64Value(15887))),
		And(
			Lte(Field("EventDate"), Lit(Int64Value(15917))),
			And(
				Eq(Field("IsRefresh"), Lit(Int64Value(0))),
				And(
					&Expr{Kind: ExprInList, Child: Field("TraficSourceID"), List: []Value{Int64Value(-1), Int64Value(6)}},
					And(
						Eq(Field("CounterID"), Lit(Int64Value(62))),
						And(
							Eq(Field("RefererHash"), Lit(Int64Value(targetRefHash))),
							Eq(Field("URLHash"), Lit(Int64Value(targetURLHash))),
						),
					),
				),
			),
		),
	)
	benchSlots := map[string]int{
		"EventDate":      0,
		"IsRefresh":      1,
		"TraficSourceID": 2,
		"CounterID":      3,
		"RefererHash":    4,
		"URLHash":        5,
	}
	ce, err := CompileExpr(expr, func(p string) int { return benchSlots[p] }, nil)
	if err != nil {
		b.Fatalf("compileExpr: %v", err)
	}
	preds, ok := compileColumnarFastFilter(ce)
	if !ok {
		b.Fatal("expected fast filter")
	}

	b.Run("evalColumnarDictFilterMask", func(b *testing.B) {
		var dst []int
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			dst, _ = evalColumnarDictFilterMask(batch, preds, dst[:0], nil, NullSemanticsSQL)
		}
		if len(dst) == 0 {
			b.Fatal("expected matches")
		}
	})

	b.Run("PreFilterGranule_plus_fn", func(b *testing.B) {
		ctx := context.Background()
		pf := buildColumnarPreFilterSpec(
			[]string{"EventDate", "IsRefresh", "TraficSourceID", "CounterID", "RefererHash", "URLHash", "Payload"},
			ce, preds, NullSemanticsSQL, 1, false,
		)
		pf.setCollectSurvivors(true)
		defer pf.release()
		preFn := pf.makePreFilterGranuleFn(ctx, nil, 0, nil)
		var sel []int
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			keep, err := preFn(0, batch)
			if err != nil || !keep {
				b.Fatalf("preFn: keep=%v err=%v", keep, err)
			}
			if rows, ok := pf.consumePreFilteredRows(0, batch); ok {
				if len(rows) == 0 {
					b.Fatal("expected survivors")
				}
			} else if luts, order, cached := pf.consumeCachedActiveLUTs(0, batch); cached {
				sel = evalColumnarDictFilterMaskWithLUTs(batch, preds, luts, order, sel[:0])
			}
		}
	})

	b.Run("small_IN_only_65k", func(b *testing.B) {
		inExpr := &Expr{Kind: ExprInList, Child: Field("TraficSourceID"), List: []Value{Int64Value(-1), Int64Value(6)}}
		inCE, _ := CompileExpr(inExpr, func(p string) int { return 2 }, nil)
		inPreds, _ := compileColumnarFastFilter(inCE)
		var dst []int
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			dst, _ = evalColumnarDictFilterMask(batch, inPreds, dst[:0], nil, NullSemanticsSQL)
		}
		if len(dst) == 0 {
			b.Fatal("expected matches")
		}
	})
}

func BenchmarkW3Filter_DictLUTPoolReuse(b *testing.B) {
	const numParts = 16
	const dictLen = 65536
	var arena []byte
	offs := make([]uint32, dictLen+1)
	for i := 0; i < dictLen; i++ {
		offs[i] = uint32(len(arena))
		if i%64 == 0 {
			arena = append(arena, fmt.Sprintf("https://google.com/search?q=%06d", i)...)
		} else {
			arena = append(arena, fmt.Sprintf("https://example.org/item/%06d", i)...)
		}
	}
	offs[dictLen] = uint32(len(arena))
	codes := make([]uint32, 1024)
	for i := range codes {
		codes[i] = uint32(i)
	}

	parts := make([]*collections.ProjectedColumnBatch, numParts)
	for p := 0; p < numParts; p++ {
		parts[p] = &collections.ProjectedColumnBatch{
			Rows:                     len(codes),
			Generation:               1,
			PartID:                   uint64(p + 1),
			PartIdx:                  p,
			GranulePhysicalFirstRows: []int{0},
			Columns: []collections.ProjectedColumnSlice{
				{
					Name:         "URL",
					Kind:         collections.ProjectedColumnString,
					DictArena:    arena,
					DictOffsets:  offs,
					DictCodesU32: codes,
				},
			},
		}
	}

	expr := Like(Field("URL"), "%google%")
	ce, err := CompileExpr(expr, func(p string) int { return 0 }, nil)
	if err != nil {
		b.Fatalf("compileExpr: %v", err)
	}
	preds, _ := compileColumnarFastFilter(ce)

	b.Run("PartLUTCache_16parts_64Kdict", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var cache columnarPartLUTCache
			for _, part := range parts {
				luts, order, _, _, ok := cache.evalActiveLUTs(part, preds, NullSemanticsSQL)
				if !ok || len(luts) == 0 || len(order) == 0 {
					b.Fatal("evalActiveLUTs failed")
				}
			}
			cache.release()
		}
	})

	b.Run("PreFilterSpec_16parts_64Kdict", func(b *testing.B) {
		ctx := context.Background()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			pf := buildColumnarPreFilterSpec([]string{"URL", "Payload"}, ce, preds, NullSemanticsSQL, 8, false)
			preFn := pf.makePreFilterGranuleFn(ctx, nil, 0, nil)
			for pIdx, part := range parts {
				keep, err := preFn(pIdx%8, part)
				if err != nil || !keep {
					b.Fatalf("preFn: keep=%v err=%v", keep, err)
				}
			}
			pf.release()
		}
	})
}

func BenchmarkW3Filter_GlobalStringCountDistinctHighWorkers(b *testing.B) {
	ctx := context.Background()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: b.TempDir()})
	if err != nil {
		b.Fatalf("open: %v", err)
	}
	defer func() {
		_ = d.Close()
		cleanup()
	}()
	mgr := collections.NewCollectionManager(d)
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "URL", "path": "URL", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		b.Fatalf("unmarshal: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "bench_cd", Options: colOpts}); err != nil {
		b.Fatalf("create: %v", err)
	}
	col, err := mgr.OpenCollection("bench_cd")
	if err != nil {
		b.Fatalf("open col: %v", err)
	}

	const numParts = 16
	const rowsPerPart = 4096
	for p := 0; p < numParts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			ids[i] = []byte(fmt.Sprintf("p%02d-r%05d", p, i))
			docs[i] = []byte(fmt.Sprintf(`{"URL":"https://site-%02d.example.com/path/%05d"}`, (p+i)%8, (p*512+i)%16384))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			b.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}

	plan := QueryPlan{
		GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "d", Op: AggCountDistinct, Expr: Field("URL")}}},
	}
	cp, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 192})
	if err != nil {
		b.Fatalf("compile: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := cp.Execute(ctx)
		if err != nil || len(res.Rows) != 1 || res.Rows[0].Values[0].I64 == 0 {
			b.Fatalf("exec: err=%v rows=%+v", err, res)
		}
	}
}

func BenchmarkW3Filter_EndToEndQ42PreFilter(b *testing.B) {
	ctx := context.Background()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: b.TempDir()})
	if err != nil {
		b.Fatalf("open: %v", err)
	}
	defer func() {
		_ = d.Close()
		cleanup()
	}()
	mgr := collections.NewCollectionManager(d)
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "EventDate", "path": "EventDate", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "IsRefresh", "path": "IsRefresh", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "TraficSourceID", "path": "TraficSourceID", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "CounterID", "path": "CounterID", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "RefererHash", "path": "RefererHash", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "URLHash", "path": "URLHash", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "Payload", "path": "Payload", "value_type": "int64", "nullable": false, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		b.Fatalf("unmarshal: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "bench_q42", Options: colOpts}); err != nil {
		b.Fatalf("create: %v", err)
	}
	col, err := mgr.OpenCollection("bench_q42")
	if err != nil {
		b.Fatalf("open col: %v", err)
	}

	const targetRefHash = int64(3594120000172545465)
	const targetURLHash = int64(2868770270353813622)
	const numParts = 8
	const rowsPerPart = 8192
	for p := 0; p < numParts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			cid := int64(62)
			if i%4 != 0 {
				cid = int64(i % 100)
			}
			isRef := int64(0)
			if i%33 == 0 {
				isRef = 1
			}
			tsrc := int64(i % 10)
			if i%5 == 0 {
				tsrc = -1
			} else if i%5 == 1 {
				tsrc = 6
			}
			rhash := int64(i) * 7919
			if i%512 == 0 {
				rhash = targetRefHash
			}
			uhash := int64(i) * 104729
			if i%1024 == 0 {
				uhash = targetURLHash
			}
			ids[i] = []byte(fmt.Sprintf("p%02d-r%05d", p, i))
			docs[i] = []byte(fmt.Sprintf(
				`{"EventDate":%d,"IsRefresh":%d,"TraficSourceID":%d,"CounterID":%d,"RefererHash":%d,"URLHash":%d,"Payload":%d}`,
				15887+(i%31), isRef, tsrc, cid, rhash, uhash, i,
			))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			b.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}

	filter := And(
		Gte(Field("EventDate"), Lit(Int64Value(15887))),
		And(
			Lte(Field("EventDate"), Lit(Int64Value(15917))),
			And(
				Eq(Field("IsRefresh"), Lit(Int64Value(0))),
				And(
					&Expr{Kind: ExprInList, Child: Field("TraficSourceID"), List: []Value{Int64Value(-1), Int64Value(6)}},
					And(
						Eq(Field("CounterID"), Lit(Int64Value(62))),
						And(
							Eq(Field("RefererHash"), Lit(Int64Value(targetRefHash))),
							Eq(Field("URLHash"), Lit(Int64Value(targetURLHash))),
						),
					),
				),
			),
		),
	)
	plan := QueryPlan{
		Filter:  filter,
		GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "s", Op: AggSum, Expr: Field("Payload")}}},
	}
	cp, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4})
	if err != nil {
		b.Fatalf("compile: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := cp.Execute(ctx)
		if err != nil || len(res.Rows) != 1 {
			b.Fatalf("exec: err=%v rows=%+v", err, res)
		}
	}
}
