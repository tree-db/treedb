package query

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"sync"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

func vw1BuildDictArena(entries []string) ([]byte, []uint32) {
	total := 0
	for _, s := range entries {
		total += len(s)
	}
	arena := make([]byte, 0, total)
	offs := make([]uint32, len(entries)+1)
	for i, s := range entries {
		offs[i] = uint32(len(arena))
		arena = append(arena, s...)
	}
	offs[len(entries)] = uint32(len(arena))
	return arena, offs
}

func vw1CompileFastPreds(t testing.TB, scanCols []string, expr *Expr) []columnarFastPred {
	t.Helper()
	slots := make(map[string]int, len(scanCols))
	for i, c := range scanCols {
		slots[c] = i
	}
	ce, err := CompileExpr(expr, func(p string) int { return slots[p] }, nil)
	if err != nil {
		t.Fatalf("CompileExpr: %v", err)
	}
	preds, ok := compileColumnarFastFilter(ce)
	if !ok {
		t.Fatalf("compileColumnarFastFilter returned false")
	}
	return preds
}

func TestAdaptiveConjunctReorder_HellersteinRankMath(t *testing.T) {
	// Expensive 0.5%-selectivity predicate vs cheap 3%-selectivity predicate:
	// Naive selectivity-only reorder promotes the expensive predicate; Hellerstein
	// rank ((costNs/seenRows)/(1 - sel + 1e-6)) must favor the cheap predicate.
	cheap := conjunctStat{seenRows: 8192, keptRows: 246, costNs: 8192 * 2}      // ~2 ns/row, 3.0% sel
	expensive := conjunctStat{seenRows: 8192, keptRows: 41, costNs: 8192 * 200} // ~200 ns/row, 0.5% sel

	rCheap, okCheap := hellersteinRank(cheap)
	rExp, okExp := hellersteinRank(expensive)
	if !okCheap || !okExp {
		t.Fatalf("expected both predicates seen: cheap=%v exp=%v", okCheap, okExp)
	}
	wantCheap := 2.0 / (1.0 - float64(246)/float64(8192) + adaptiveConjunctRankEpsilon)
	wantExp := 200.0 / (1.0 - float64(41)/float64(8192) + adaptiveConjunctRankEpsilon)
	if math.Abs(rCheap-wantCheap) > 1e-9 {
		t.Fatalf("cheap rank mismatch: got=%.12f want=%.12f", rCheap, wantCheap)
	}
	if math.Abs(rExp-wantExp) > 1e-9 {
		t.Fatalf("expensive rank mismatch: got=%.12f want=%.12f", rExp, wantExp)
	}
	if !(rCheap < rExp) {
		t.Fatalf("Hellerstein must rank cheap (%.4f) ahead of expensive (%.4f)", rCheap, rExp)
	}

	var ord columnarConjunctOrderer
	ord.ensurePreds(2)
	ord.record(0, int(expensive.seenRows), int(expensive.keptRows), expensive.costNs)
	ord.record(1, int(cheap.seenRows), int(cheap.keptRows), cheap.costNs)
	group := []int{0, 1}
	ord.finishGranule(group, nil)
	ord.applyOrder(group)
	if !reflect.DeepEqual(group, []int{1, 0}) {
		t.Fatalf("expected [1, 0] after checkpoint 0, got %v", group)
	}
}

func TestAdaptiveConjunctReorder_TieBreakAndEdges(t *testing.T) {
	// Zero seenRows -> unseen (+Inf, false).
	if r, seen := hellersteinRank(conjunctStat{seenRows: 0, keptRows: 0, costNs: 100}); seen || !math.IsInf(r, 1) {
		t.Fatalf("unseen rank mismatch: r=%v seen=%v", r, seen)
	}
	// Negative seenRows -> unseen (+Inf, false).
	if r, seen := hellersteinRank(conjunctStat{seenRows: -5, keptRows: 0, costNs: 100}); seen || !math.IsInf(r, 1) {
		t.Fatalf("negative seenRows mismatch: r=%v seen=%v", r, seen)
	}
	// Zero-match (sel == 0).
	rZero, seen := hellersteinRank(conjunctStat{seenRows: 100, keptRows: 0, costNs: 1000})
	if !seen || math.Abs(rZero-10.0/(1.0+adaptiveConjunctRankEpsilon)) > 1e-9 {
		t.Fatalf("zero-match rank mismatch: r=%v seen=%v", rZero, seen)
	}
	// All-match (sel == 1).
	rAll, seen := hellersteinRank(conjunctStat{seenRows: 100, keptRows: 100, costNs: 1000})
	if !seen || math.Abs(rAll-10.0/adaptiveConjunctRankEpsilon) > 1e-3 {
		t.Fatalf("all-match rank mismatch: r=%v seen=%v", rAll, seen)
	}
	// Clamp keptRows > seenRows to sel == 1 and keptRows < 0 to sel == 0.
	rHighClamp, _ := hellersteinRank(conjunctStat{seenRows: 100, keptRows: 250, costNs: 1000})
	if rHighClamp != rAll {
		t.Fatalf("keptRows > seenRows not clamped: got=%v want=%v", rHighClamp, rAll)
	}
	rLowClamp, _ := hellersteinRank(conjunctStat{seenRows: 100, keptRows: -10, costNs: 1000})
	if rLowClamp != rZero {
		t.Fatalf("keptRows < 0 not clamped: got=%v want=%v", rLowClamp, rZero)
	}
	// Negative costNs clamped to 0.
	rNegCost, _ := hellersteinRank(conjunctStat{seenRows: 100, keptRows: 50, costNs: -99})
	if rNegCost != 0 {
		t.Fatalf("negative costNs not clamped to 0: got=%v", rNegCost)
	}

	// Tie-break deterministically by original predicate index ascending, and
	// keep unseen conjuncts after seen conjuncts in original order.
	var ord columnarConjunctOrderer
	ord.ensurePreds(5)
	ord.record(2, 100, 10, 1000) // rank = 10/0.9
	ord.record(0, 100, 10, 1000) // identical rank, smaller origIdx -> before 2
	ord.record(4, 100, 99, 1000) // rank = 10/0.01 -> after 0 and 2
	// preds 1 and 3 are unseen -> must stay after 4 in order [1, 3].
	group := []int{4, 3, 2, 1, 0}
	ord.finishGranule(group, nil)
	ord.applyOrder(group)
	want := []int{0, 2, 4, 1, 3}
	if !reflect.DeepEqual(group, want) {
		t.Fatalf("tie-break/unseen order mismatch: got=%v want=%v", group, want)
	}
}

func TestAdaptiveConjunctReorder_CheckpointScheduleNoOscillation(t *testing.T) {
	var ord columnarConjunctOrderer
	ord.ensurePreds(2)

	cheapGroup := []int{0, 1}

	// granuleIdx 0: pred 0 cheaper than pred 1 -> checkpoint 0 keeps [0, 1].
	if !ord.shouldSample() {
		t.Fatalf("granule 0 must sample")
	}
	ord.record(0, 1000, 100, 1000)
	ord.record(1, 1000, 900, 1000)
	ord.finishGranule(cheapGroup, nil)
	ord.applyOrder(cheapGroup)
	if !reflect.DeepEqual(cheapGroup, []int{0, 1}) {
		t.Fatalf("after checkpoint 0: got=%v want=[0 1]", cheapGroup)
	}

	// granuleIdx 1 and 2: flip stats heavily toward pred 1; MUST NOT reorder yet.
	for g := 1; g <= 2; g++ {
		if ord.granuleIdx != g || !ord.shouldSample() {
			t.Fatalf("unexpected granuleIdx=%d shouldSample=%v", ord.granuleIdx, ord.shouldSample())
		}
		ord.record(0, 1000, 990, 50000)
		ord.record(1, 1000, 10, 100)
		ord.finishGranule(cheapGroup, nil)
		ord.applyOrder(cheapGroup)
		if !reflect.DeepEqual(cheapGroup, []int{0, 1}) {
			t.Fatalf("granule %d oscillated early: got=%v want=[0 1]", g, cheapGroup)
		}
	}

	// granuleIdx 3: checkpoint 1 fires and MUST reorder to [1, 0].
	if ord.granuleIdx != 3 || !ord.shouldSample() {
		t.Fatalf("expected granuleIdx=3 shouldSample=true")
	}
	ord.record(0, 1000, 990, 50000)
	ord.record(1, 1000, 10, 100)
	ord.finishGranule(cheapGroup, nil)
	ord.applyOrder(cheapGroup)
	if !reflect.DeepEqual(cheapGroup, []int{1, 0}) {
		t.Fatalf("after checkpoint 1 (granule 3): got=%v want=[1 0]", cheapGroup)
	}

	// granuleIdx 4..7: still sampled, MUST NOT reorder again.
	for g := 4; g < adaptiveConjunctSampleGranules; g++ {
		if ord.granuleIdx != g || !ord.shouldSample() {
			t.Fatalf("expected granuleIdx=%d shouldSample=true", g)
		}
		ord.record(0, 10000, 1, 1)
		ord.record(1, 10000, 9999, 1000000)
		ord.finishGranule(cheapGroup, nil)
		ord.applyOrder(cheapGroup)
		if !reflect.DeepEqual(cheapGroup, []int{1, 0}) {
			t.Fatalf("granule %d oscillated after checkpoint 1: got=%v want=[1 0]", g, cheapGroup)
		}
	}

	// granuleIdx >= 8: sampling stops completely and ignores further records.
	if ord.shouldSample() {
		t.Fatalf("granuleIdx=%d must not sample", ord.granuleIdx)
	}
	prevSeen0 := ord.stats[0].seenRows
	ord.record(0, 5000, 1, 1)
	if ord.stats[0].seenRows != prevSeen0 {
		t.Fatalf("record() mutated stats after sample window closed")
	}
	ord.applyOrder(cheapGroup)
	if !reflect.DeepEqual(cheapGroup, []int{1, 0}) {
		t.Fatalf("steady state order changed: got=%v want=[1 0]", cheapGroup)
	}
}

func TestAdaptiveConjunctReorder_DisableHook(t *testing.T) {
	prev := adaptiveConjunctReorderDisable.Swap(true)
	defer adaptiveConjunctReorderDisable.Store(prev)

	cols := []string{"A", "B", "URL", "Title"}
	expr := And(
		And(Eq(Field("A"), Lit(Int64Value(1))), Eq(Field("B"), Lit(Int64Value(2)))),
		And(Like(Field("URL"), "%google%"), &Expr{Kind: ExprLike, Child: Field("Title"), Pattern: "%ads%", Negated: true}),
	)
	preds := vw1CompileFastPreds(t, cols, expr)

	urlEntries := make([]string, 4096)
	titleEntries := make([]string, 4096)
	for i := range urlEntries {
		if i%5 == 0 {
			urlEntries[i] = fmt.Sprintf("https://google.com/%d", i)
		} else {
			urlEntries[i] = fmt.Sprintf("https://example.org/%d", i)
		}
		if i%10 == 0 {
			titleEntries[i] = fmt.Sprintf("ads item %d", i)
		} else {
			titleEntries[i] = fmt.Sprintf("normal item %d", i)
		}
	}
	urlArena, urlOffs := vw1BuildDictArena(urlEntries)
	titleArena, titleOffs := vw1BuildDictArena(titleEntries)

	const n = 200
	aVals := make([]int64, n)
	bVals := make([]int64, n)
	uCodes := make([]int64, n)
	tCodes := make([]int64, n)
	for i := 0; i < n; i++ {
		aVals[i] = 1 // 100% match
		if i%20 == 0 {
			bVals[i] = 2 // 5% match
		}
		uCodes[i] = int64(i)
		tCodes[i] = int64(i)
	}
	batch := &collections.ProjectedColumnBatch{
		Rows:       n,
		PartIdx:    0,
		Generation: 1,
		PartID:     1,
		Columns: []collections.ProjectedColumnSlice{
			{Name: "A", Kind: collections.ProjectedColumnInt64, Int64s: aVals},
			{Name: "B", Kind: collections.ProjectedColumnInt64, Int64s: bVals},
			{Name: "URL", Kind: collections.ProjectedColumnString, DictArena: urlArena, DictOffsets: urlOffs, DictCodes: uCodes},
			{Name: "Title", Kind: collections.ProjectedColumnString, DictArena: titleArena, DictOffsets: titleOffs, DictCodes: tCodes},
		},
	}

	var cache columnarLazyDictLikeCache
	defer cache.release()
	for g := 0; g < 10; g++ {
		got, ok := cache.evalFilter(batch, preds, nil, NullSemanticsSQL)
		if !ok {
			t.Fatalf("granule %d evalFilter failed", g)
		}
		want, _ := evalColumnarDictFilterMask(batch, preds, nil, nil, NullSemanticsSQL)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("granule %d mismatch: got=%v want=%v", g, got, want)
		}
	}
	if cache.orderer.granuleIdx != 0 || cache.orderer.cheapReordered || cache.orderer.likeReordered {
		t.Fatalf("disable hook violated: granuleIdx=%d cheapReordered=%v likeReordered=%v",
			cache.orderer.granuleIdx, cache.orderer.cheapReordered, cache.orderer.likeReordered)
	}
	if !reflect.DeepEqual(cache.cheapOrder, []int{0, 1}) {
		t.Fatalf("expected static cheapOrder [0 1] when disabled, got %v", cache.cheapOrder)
	}
}

func TestAdaptiveConjunctReorder_GroupIsolationAndLazyPromotion(t *testing.T) {
	prev := adaptiveConjunctReorderDisable.Swap(false)
	defer adaptiveConjunctReorderDisable.Store(prev)

	const dictLen = 4096
	urlEntries := make([]string, dictLen)
	titleEntries := make([]string, dictLen)
	for i := 0; i < dictLen; i++ {
		if i%50 == 0 {
			urlEntries[i] = fmt.Sprintf("https://www.google.com/p/%d", i)
		} else {
			urlEntries[i] = fmt.Sprintf("https://cdn.example.net/%d", i)
		}
		if i%3 == 0 {
			titleEntries[i] = fmt.Sprintf("spam %d", i)
		} else {
			titleEntries[i] = fmt.Sprintf("news %d", i)
		}
	}
	urlArena, urlOffs := vw1BuildDictArena(urlEntries)
	titleArena, titleOffs := vw1BuildDictArena(titleEntries)

	// Cheap preds: A (index 0, 100% match), B (index 1, 2% match).
	// Like preds: Title NOT LIKE '%spam%' (index 2, ~67% match), URL LIKE '%google%' (index 3, 2% match).
	cols := []string{"A", "B", "Title", "URL"}
	expr := And(
		And(Eq(Field("A"), Lit(Int64Value(1))), Eq(Field("B"), Lit(Int64Value(2)))),
		And(&Expr{Kind: ExprLike, Child: Field("Title"), Pattern: "%spam%", Negated: true}, Like(Field("URL"), "%google%")),
	)
	preds := vw1CompileFastPreds(t, cols, expr)

	const n = 2000
	aVals := make([]int64, n)
	bVals := make([]int64, n)
	tCodes := make([]int64, n)
	uCodes := make([]int64, n)
	for r := 0; r < n; r++ {
		aVals[r] = 1
		if r%50 == 0 {
			bVals[r] = 2 // 40 rows survive cheap preds (40*4 < 4096 -> lazy mode)
		}
		tCodes[r] = int64(r % dictLen)
		uCodes[r] = int64((r * 7) % dictLen)
	}

	var cache columnarLazyDictLikeCache
	defer cache.release()

	beforeLazy := lazyDictLikeLazyHits.Load()
	for g := 0; g < 12; g++ {
		batch := &collections.ProjectedColumnBatch{
			Rows:       n,
			PartIdx:    0,
			Generation: 1,
			PartID:     42,
			Columns: []collections.ProjectedColumnSlice{
				{Name: "A", Kind: collections.ProjectedColumnInt64, Int64s: aVals},
				{Name: "B", Kind: collections.ProjectedColumnInt64, Int64s: bVals},
				{Name: "Title", Kind: collections.ProjectedColumnString, DictArena: titleArena, DictOffsets: titleOffs, DictCodes: tCodes},
				{Name: "URL", Kind: collections.ProjectedColumnString, DictArena: urlArena, DictOffsets: urlOffs, DictCodes: uCodes},
			},
		}
		got, ok := cache.evalFilter(batch, preds, nil, NullSemanticsSQL)
		if !ok {
			t.Fatalf("granule %d evalFilter failed", g)
		}
		want, _ := evalColumnarDictFilterMask(batch, preds, nil, nil, NullSemanticsSQL)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("granule %d parity mismatch: got=%v want=%v", g, got, want)
		}
		// Verify strict group isolation: cheapOrder only contains {0, 1} and
		// likeOrder only contains {2, 3}.
		for _, pi := range cache.cheapOrder {
			if isExpensiveDictLikePred(&preds[pi]) {
				t.Fatalf("granule %d hoisted expensive dict-LIKE pred %d into cheapOrder %v", g, pi, cache.cheapOrder)
			}
		}
		for _, pi := range cache.likeOrder {
			if !isExpensiveDictLikePred(&preds[pi]) {
				t.Fatalf("granule %d moved cheap pred %d into likeOrder %v", g, pi, cache.likeOrder)
			}
		}
	}
	if lazyDictLikeLazyHits.Load() <= beforeLazy {
		t.Fatalf("expected lazy 3-state dict-LIKE hits to be preserved")
	}

	// Verify lazy 3-state LUT promotion when cumulative evaluated codes > dictLen/2.
	var promoCache columnarLazyDictLikeCache
	defer promoCache.release()
	beforeEager := lazyDictLikeEagerFallbacks.Load()
	for g := 0; g < 6; g++ {
		pa := make([]int64, 600)
		pb := make([]int64, 600)
		pt := make([]int64, 600)
		pu := make([]int64, 600)
		for r := 0; r < 600; r++ {
			pa[r] = 1
			pb[r] = 2
			code := int64((g*600 + r) % dictLen)
			pt[r] = code
			pu[r] = code
		}
		batch := &collections.ProjectedColumnBatch{
			Rows:       600,
			PartIdx:    0,
			Generation: 1,
			PartID:     99,
			Columns: []collections.ProjectedColumnSlice{
				{Name: "A", Kind: collections.ProjectedColumnInt64, Int64s: pa},
				{Name: "B", Kind: collections.ProjectedColumnInt64, Int64s: pb},
				{Name: "Title", Kind: collections.ProjectedColumnString, DictArena: titleArena, DictOffsets: titleOffs, DictCodes: pt},
				{Name: "URL", Kind: collections.ProjectedColumnString, DictArena: urlArena, DictOffsets: urlOffs, DictCodes: pu},
			},
		}
		got, ok := promoCache.evalFilter(batch, preds, nil, NullSemanticsSQL)
		if !ok {
			t.Fatalf("promotion granule %d failed", g)
		}
		want, _ := evalColumnarDictFilterMask(batch, preds, nil, nil, NullSemanticsSQL)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("promotion granule %d mismatch: got=%d want=%d", g, len(got), len(want))
		}
	}
	if lazyDictLikeEagerFallbacks.Load() <= beforeEager {
		t.Fatalf("expected cumulative > dictLen/2 eager LUT promotion")
	}
}

func TestAdaptiveConjunctReorder_NullAndVisibilityParity(t *testing.T) {
	prev := adaptiveConjunctReorderDisable.Swap(false)
	defer adaptiveConjunctReorderDisable.Store(prev)

	const dictLen = 256
	spEntries := make([]string, dictLen)
	urlEntries := make([]string, dictLen)
	titleEntries := make([]string, dictLen)
	for i := 0; i < dictLen; i++ {
		if i == 0 {
			spEntries[i] = ""
		} else {
			spEntries[i] = fmt.Sprintf("sp_%03d", i)
		}
		if i%5 == 0 {
			urlEntries[i] = fmt.Sprintf("https://google.com/%d", i)
		} else if i%7 == 0 {
			urlEntries[i] = fmt.Sprintf("https://yahoo.com/%d", i)
		} else {
			urlEntries[i] = fmt.Sprintf("https://example.com/%d", i)
		}
		if i%4 == 0 {
			titleEntries[i] = fmt.Sprintf("Google News %d", i)
		} else {
			titleEntries[i] = fmt.Sprintf("Other %d", i)
		}
	}
	spArena, spOffs := vw1BuildDictArena(spEntries)
	urlArena, urlOffs := vw1BuildDictArena(urlEntries)
	titleArena, titleOffs := vw1BuildDictArena(titleEntries)

	cols := []string{"A", "B", "C", "SP", "URL", "Title"}
	expr := And(
		And(
			And(Gt(Field("A"), Lit(Int64Value(10))), Lte(Field("B"), Lit(Int64Value(50)))),
			And(
				And(IsNotNull(Field("C")), &Expr{Kind: ExprInList, Child: Field("C"), List: []Value{Int64Value(1), Int64Value(2), Int64Value(3)}}),
				Neq(Field("SP"), Lit(StringValue(""))),
			),
		),
		And(
			Or(Like(Field("URL"), "%google%"), Like(Field("URL"), "%yahoo%")),
			&Expr{Kind: ExprLike, Child: Field("Title"), Pattern: "%Google%", Negated: false},
		),
	)
	preds := vw1CompileFastPreds(t, cols, expr)

	// Build batches testing both int64 DictCodes and uint32 DictCodesU32,
	// Valid, Missing, Visible, and varying AlwaysTrueZonePreds across granules.
	for _, useU32 := range []bool{false, true} {
		name := "int64_codes"
		if useU32 {
			name = "u32_codes"
		}
		t.Run(name, func(t *testing.T) {
			var adaptiveCache, staticCache columnarLazyDictLikeCache
			defer adaptiveCache.release()
			defer staticCache.release()
			adaptiveCache.setAdaptiveReorder(true)
			staticCache.setAdaptiveReorder(false)

			for g := 0; g < 16; g++ {
				const n = 300
				a := make([]int64, n)
				b := make([]int64, n)
				c := make([]int64, n)
				aValid := make([]bool, n)
				bMissing := make([]bool, n)
				cValid := make([]bool, n)
				vis := make([]bool, n)
				spCodes := make([]int64, n)
				urlCodes := make([]int64, n)
				titleCodes := make([]int64, n)
				spU32 := make([]uint32, n)
				urlU32 := make([]uint32, n)
				titleU32 := make([]uint32, n)
				spValid := make([]bool, n)
				urlValid := make([]bool, n)
				titleMissing := make([]bool, n)

				for r := 0; r < n; r++ {
					x := r + g*17
					a[r] = int64(x % 40)
					b[r] = int64((x * 3) % 80)
					c[r] = int64(x % 5)
					aValid[r] = x%11 != 0
					bMissing[r] = x%13 == 0
					cValid[r] = x%17 != 0
					vis[r] = x%19 != 0
					sc := x % dictLen
					uc := (x * 5) % dictLen
					tc := (x * 3) % dictLen
					spCodes[r] = int64(sc)
					urlCodes[r] = int64(uc)
					titleCodes[r] = int64(tc)
					spU32[r] = uint32(sc)
					urlU32[r] = uint32(uc)
					titleU32[r] = uint32(tc)
					spValid[r] = x%23 != 0
					urlValid[r] = x%29 != 0
					titleMissing[r] = x%31 == 0
				}

				spCol := collections.ProjectedColumnSlice{Name: "SP", Kind: collections.ProjectedColumnString, DictArena: spArena, DictOffsets: spOffs, Valid: spValid}
				urlCol := collections.ProjectedColumnSlice{Name: "URL", Kind: collections.ProjectedColumnString, DictArena: urlArena, DictOffsets: urlOffs, Valid: urlValid}
				titleCol := collections.ProjectedColumnSlice{Name: "Title", Kind: collections.ProjectedColumnString, DictArena: titleArena, DictOffsets: titleOffs, Missing: titleMissing}
				if useU32 {
					spCol.DictCodesU32 = spU32
					urlCol.DictCodesU32 = urlU32
					titleCol.DictCodesU32 = titleU32
				} else {
					spCol.DictCodes = spCodes
					urlCol.DictCodes = urlCodes
					titleCol.DictCodes = titleCodes
				}

				batch := &collections.ProjectedColumnBatch{
					Rows:       n,
					PartIdx:    g / 4,
					Generation: 1,
					PartID:     uint64(1 + g/4),
					Visible:    vis,
					Columns: []collections.ProjectedColumnSlice{
						{Name: "A", Kind: collections.ProjectedColumnInt64, Int64s: a, Valid: aValid},
						{Name: "B", Kind: collections.ProjectedColumnInt64, Int64s: b, Missing: bMissing},
						{Name: "C", Kind: collections.ProjectedColumnInt64, Int64s: c, Valid: cValid},
						spCol,
						urlCol,
						titleCol,
					},
				}

				gotAdaptive, okA := adaptiveCache.evalFilter(batch, preds, nil, NullSemanticsSQL)
				gotStatic, okS := staticCache.evalFilter(batch, preds, nil, NullSemanticsSQL)
				want, okW := evalColumnarDictFilterMask(batch, preds, nil, nil, NullSemanticsSQL)
				if !okA || !okS || !okW {
					t.Fatalf("granule %d ok flags: adaptive=%v static=%v want=%v", g, okA, okS, okW)
				}
				if !reflect.DeepEqual(gotAdaptive, want) || !reflect.DeepEqual(gotStatic, want) {
					t.Fatalf("granule %d parity mismatch:\n adaptive=%v\n static=%v\n want=%v", g, gotAdaptive, gotStatic, want)
				}
			}
		})
	}
}

func TestAdaptiveConjunctReorder_AllIntPredKindsParity(t *testing.T) {
	cols := []string{"A", "B", "URL", "Title"}
	// Covers IsNull, IntEq, IntNeq, IntLt, IntLte, IntGt, IntGte, IntIn, and dict predicates.
	expr := And(
		And(
			And(
				And(IsNull(Field("A")), Neq(Field("B"), Lit(Int64Value(7)))),
				And(Lt(Field("B"), Lit(Int64Value(100))), Gte(Field("B"), Lit(Int64Value(0)))),
			),
			And(
				And(Gt(Field("B"), Lit(Int64Value(-1))), Lte(Field("B"), Lit(Int64Value(50)))),
				&Expr{Kind: ExprInList, Child: Field("B"), List: []Value{Int64Value(2), Int64Value(4), Int64Value(6), Int64Value(10)}},
			),
		),
		And(Like(Field("URL"), "%hit%"), &Expr{Kind: ExprLike, Child: Field("Title"), Pattern: "%bad%", Negated: true}),
	)
	preds := vw1CompileFastPreds(t, cols, expr)

	urlEntries := make([]string, 32)
	titleEntries := make([]string, 32)
	for i := 0; i < 32; i++ {
		if i%2 == 0 {
			urlEntries[i] = fmt.Sprintf("hit_%d", i)
		} else {
			urlEntries[i] = fmt.Sprintf("miss_%d", i)
		}
		if i%5 == 0 {
			titleEntries[i] = fmt.Sprintf("bad_%d", i)
		} else {
			titleEntries[i] = fmt.Sprintf("good_%d", i)
		}
	}
	urlArena, urlOffs := vw1BuildDictArena(urlEntries)
	titleArena, titleOffs := vw1BuildDictArena(titleEntries)

	const n = 200
	a := make([]int64, n)
	aValid := make([]bool, n)
	b := make([]int64, n)
	bValid := make([]bool, n)
	uCodes := make([]int64, n)
	tCodes := make([]int64, n)
	for r := 0; r < n; r++ {
		aValid[r] = r%2 == 0
		b[r] = int64(r % 12)
		bValid[r] = r%9 != 0
		uCodes[r] = int64(r % 32)
		tCodes[r] = int64(r % 32)
	}
	batch := &collections.ProjectedColumnBatch{
		Rows:       n,
		Generation: 1,
		PartID:     7,
		Columns: []collections.ProjectedColumnSlice{
			{Name: "A", Kind: collections.ProjectedColumnInt64, Int64s: a, Valid: aValid},
			{Name: "B", Kind: collections.ProjectedColumnInt64, Int64s: b, Valid: bValid},
			{Name: "URL", Kind: collections.ProjectedColumnString, DictArena: urlArena, DictOffsets: urlOffs, DictCodes: uCodes},
			{Name: "Title", Kind: collections.ProjectedColumnString, DictArena: titleArena, DictOffsets: titleOffs, DictCodes: tCodes},
		},
	}

	var cache columnarLazyDictLikeCache
	defer cache.release()
	cache.setAdaptiveReorder(true)
	want, _ := evalColumnarDictFilterMask(batch, preds, nil, nil, NullSemanticsSQL)
	for g := 0; g < 10; g++ {
		got, ok := cache.evalFilter(batch, preds, nil, NullSemanticsSQL)
		if !ok || !reflect.DeepEqual(got, want) {
			t.Fatalf("granule %d mismatch: ok=%v got=%v want=%v", g, ok, got, want)
		}
	}
}

func TestAdaptiveConjunctReorder_ParallelRace(t *testing.T) {
	prev := adaptiveConjunctReorderDisable.Swap(false)
	defer adaptiveConjunctReorderDisable.Store(prev)

	const dictLen = 4096
	urlEntries := make([]string, dictLen)
	titleEntries := make([]string, dictLen)
	for i := 0; i < dictLen; i++ {
		if i%13 == 0 {
			urlEntries[i] = fmt.Sprintf("https://google.com/%d", i)
		} else {
			urlEntries[i] = fmt.Sprintf("https://example.org/%d", i)
		}
		if i%3 == 0 {
			titleEntries[i] = fmt.Sprintf("noise %d", i)
		} else {
			titleEntries[i] = fmt.Sprintf("keep %d", i)
		}
	}
	urlArena, urlOffs := vw1BuildDictArena(urlEntries)
	titleArena, titleOffs := vw1BuildDictArena(titleEntries)

	cols := []string{"A", "B", "Title", "URL"}
	expr := And(
		And(Eq(Field("A"), Lit(Int64Value(1))), Eq(Field("B"), Lit(Int64Value(2)))),
		And(&Expr{Kind: ExprLike, Child: Field("Title"), Pattern: "%noise%", Negated: true}, Like(Field("URL"), "%google%")),
	)
	preds := vw1CompileFastPreds(t, cols, expr)

	const n = 1024
	a := make([]int64, n)
	b := make([]int64, n)
	tCodes := make([]int64, n)
	uCodes := make([]int64, n)
	for r := 0; r < n; r++ {
		a[r] = 1
		if r%25 == 0 {
			b[r] = 2
		}
		tCodes[r] = int64(r % dictLen)
		uCodes[r] = int64((r * 11) % dictLen)
	}
	batch := &collections.ProjectedColumnBatch{
		Rows:       n,
		PartIdx:    0,
		Generation: 1,
		PartID:     5,
		Columns: []collections.ProjectedColumnSlice{
			{Name: "A", Kind: collections.ProjectedColumnInt64, Int64s: a},
			{Name: "B", Kind: collections.ProjectedColumnInt64, Int64s: b},
			{Name: "Title", Kind: collections.ProjectedColumnString, DictArena: titleArena, DictOffsets: titleOffs, DictCodes: tCodes},
			{Name: "URL", Kind: collections.ProjectedColumnString, DictArena: urlArena, DictOffsets: urlOffs, DictCodes: uCodes},
		},
	}
	want, ok := evalColumnarDictFilterMask(batch, preds, nil, nil, NullSemanticsSQL)
	if !ok {
		t.Fatalf("oracle evalColumnarDictFilterMask failed")
	}

	const workers = 8
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			var cache columnarLazyDictLikeCache
			defer cache.release()
			dst := make([]int, 0, n)
			for g := 0; g < 24; g++ {
				got, ok := cache.evalFilter(batch, preds, dst[:0], NullSemanticsSQL)
				if !ok {
					errCh <- fmt.Errorf("worker %d granule %d returned !ok", id, g)
					return
				}
				if !reflect.DeepEqual(got, want) {
					errCh <- fmt.Errorf("worker %d granule %d mismatch: got=%d want=%d", id, g, len(got), len(want))
					return
				}
				dst = got[:0]
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func TestAdaptiveConjunctReorder_SteadyStateZeroAlloc(t *testing.T) {
	cols := []string{"A", "B", "Title", "URL"}
	expr := And(
		And(Eq(Field("A"), Lit(Int64Value(1))), Eq(Field("B"), Lit(Int64Value(2)))),
		And(&Expr{Kind: ExprLike, Child: Field("Title"), Pattern: "%noise%", Negated: true}, Like(Field("URL"), "%google%")),
	)
	preds := vw1CompileFastPreds(t, cols, expr)

	const dictLen = 4096
	urlEntries := make([]string, dictLen)
	titleEntries := make([]string, dictLen)
	for i := 0; i < dictLen; i++ {
		urlEntries[i] = fmt.Sprintf("https://example.org/%d", i)
		titleEntries[i] = fmt.Sprintf("title %d", i)
	}
	urlEntries[0] = "https://google.com/0"
	urlArena, urlOffs := vw1BuildDictArena(urlEntries)
	titleArena, titleOffs := vw1BuildDictArena(titleEntries)

	const n = 1024
	a := make([]int64, n)
	b := make([]int64, n)
	tCodes := make([]int64, n)
	uCodes := make([]int64, n)
	for r := 0; r < n; r++ {
		a[r] = 1
		if r%20 == 0 {
			b[r] = 2
		}
		tCodes[r] = int64(r % 64)
		uCodes[r] = int64(r % 64)
	}
	batch := &collections.ProjectedColumnBatch{
		Rows:       n,
		PartIdx:    0,
		Generation: 1,
		PartID:     1,
		Columns: []collections.ProjectedColumnSlice{
			{Name: "A", Kind: collections.ProjectedColumnInt64, Int64s: a},
			{Name: "B", Kind: collections.ProjectedColumnInt64, Int64s: b},
			{Name: "Title", Kind: collections.ProjectedColumnString, DictArena: titleArena, DictOffsets: titleOffs, DictCodes: tCodes},
			{Name: "URL", Kind: collections.ProjectedColumnString, DictArena: urlArena, DictOffsets: urlOffs, DictCodes: uCodes},
		},
	}

	var cache columnarLazyDictLikeCache
	defer cache.release()
	cache.setAdaptiveReorder(true)
	dst := make([]int, 0, n)
	// Warm past the 8-granule sampling window and initial LUT sizing.
	for g := 0; g < 10; g++ {
		got, ok := cache.evalFilter(batch, preds, dst[:0], NullSemanticsSQL)
		if !ok {
			t.Fatalf("warmup failed")
		}
		dst = got[:0]
	}

	allocs := testing.AllocsPerRun(50, func() {
		got, ok := cache.evalFilter(batch, preds, dst[:0], NullSemanticsSQL)
		if !ok {
			t.Fatalf("steady state evalFilter failed")
		}
		dst = got[:0]
	})
	if allocs != 0 {
		t.Fatalf("expected 0 allocs/run in steady state, got %.2f", allocs)
	}
}

func TestAdaptiveConjunctReorder_EndToEndMultiKeyParity(t *testing.T) {
	opts := treedb.OptionsFor(treedb.ProfileDurable, t.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	defer func() {
		_ = mgr.Close()
		_ = cleanupDB()
	}()

	var rowOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{"document_format":"json"}`), &rowOpts); err != nil {
		t.Fatalf("unmarshal row opts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "vw1_row", Options: rowOpts}); err != nil {
		t.Fatalf("create row col: %v", err)
	}
	colJSON := `{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "RegionID", "path": "RegionID", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "CounterID", "path": "CounterID", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "SearchPhrase", "path": "SearchPhrase", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"},
				{"name": "URL", "path": "URL", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"},
				{"name": "Title", "path": "Title", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"}
			]
		}
	}`
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(colJSON), &colOpts); err != nil {
		t.Fatalf("unmarshal col opts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "vw1_col", Options: colOpts}); err != nil {
		t.Fatalf("create col: %v", err)
	}
	rowCol, err := mgr.OpenCollection("vw1_row")
	if err != nil {
		t.Fatalf("open row col: %v", err)
	}
	colCol, err := mgr.OpenCollection("vw1_col")
	if err != nil {
		t.Fatalf("open col: %v", err)
	}

	const parts = 2
	const rowsPerPart = 4096
	for p := 0; p < parts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			gid := p*rowsPerPart + i
			ids[i] = []byte(fmt.Sprintf("p%02d-r%05d", p, i))
			region := int64(1)
			if i%20 == 0 {
				region = 2
			}
			counter := int64(10)
			if i%7 == 0 {
				counter = 62
			}
			sp := ""
			if i%3 != 0 {
				sp = fmt.Sprintf("kw_%d", gid%15)
			}
			url := fmt.Sprintf("https://cdn.example.net/%d", gid)
			title := fmt.Sprintf("Normal %d", gid)
			if i%5 == 0 {
				url = fmt.Sprintf("https://www.google.com/s?q=%d", gid)
			}
			if i%11 == 0 {
				title = fmt.Sprintf("Ads %d", gid)
			}
			if i%41 == 0 {
				docs[i] = []byte(fmt.Sprintf(`{"RegionID":%d,"CounterID":%d,"SearchPhrase":null,"URL":%q,"Title":%q}`, region, counter, url, title))
			} else {
				docs[i] = []byte(fmt.Sprintf(`{"RegionID":%d,"CounterID":%d,"SearchPhrase":%q,"URL":%q,"Title":%q}`, region, counter, sp, url, title))
			}
		}
		if _, err := rowCol.InsertBatch(ids, docs); err != nil {
			t.Fatalf("row InsertBatch: %v", err)
		}
		if _, err := colCol.InsertBatch(ids, docs); err != nil {
			t.Fatalf("col InsertBatch: %v", err)
		}
		if err := colCol.Flush(); err != nil {
			t.Fatalf("col Flush: %v", err)
		}
	}

	plan := QueryPlan{
		Filter: And(
			And(
				And(Eq(Field("RegionID"), Lit(Int64Value(1))), Neq(Field("SearchPhrase"), Lit(StringValue("")))),
				Eq(Field("CounterID"), Lit(Int64Value(62))),
			),
			And(
				&Expr{Kind: ExprLike, Child: Field("Title"), Pattern: "%Ads%", Negated: true},
				Like(Field("URL"), "%google%"),
			),
		),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
			Aggs: []AggSpec{
				{Name: "c", Op: AggCountStar},
				{Name: "min_url", Op: AggMin, Expr: Field("URL")},
			},
		},
		OrderBy: []OrderBySpec{
			{Field: "c", Desc: true},
			{Field: "SearchPhrase", Desc: false, NullsLast: true},
		},
		Limit: 20,
	}

	ctx := context.Background()
	qOpts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2, OmitRowID: true}
	cpRow, err := Compile(rowCol, mgr, plan, qOpts)
	if err != nil {
		t.Fatalf("compile row: %v", err)
	}
	wantRes, err := cpRow.Execute(ctx)
	if err != nil {
		t.Fatalf("exec row: %v", err)
	}
	if len(wantRes.Rows) == 0 {
		t.Fatalf("expected non-empty end-to-end result rows")
	}

	prevLazy := lazyDictLikeForceDisable.Swap(false)
	defer lazyDictLikeForceDisable.Store(prevLazy)
	prevAdapt := adaptiveConjunctReorderDisable.Load()
	defer adaptiveConjunctReorderDisable.Store(prevAdapt)

	for _, disable := range []bool{true, false} {
		label := "adaptive_enabled"
		if disable {
			label = "adaptive_disabled"
		}
		t.Run(label, func(t *testing.T) {
			adaptiveConjunctReorderDisable.Store(disable)
			cpCol, err := Compile(colCol, mgr, plan, qOpts)
			if err != nil {
				t.Fatalf("compile col: %v", err)
			}
			gotRes, err := cpCol.Execute(ctx)
			if err != nil {
				t.Fatalf("exec col: %v", err)
			}
			if !reflect.DeepEqual(gotRes.Rows, wantRes.Rows) {
				t.Fatalf("end-to-end parity mismatch:\n got=%v\n want=%v", gotRes.Rows, wantRes.Rows)
			}
		})
	}
}

func BenchmarkAdaptiveConjunctReorder(b *testing.B) {
	const (
		numGranules = 64
		rowsPerGran = 8192
		dictLen     = 16384
	)

	// Build realistic skewed multi-column data across 64 x 8,192-row granules
	// (524,288 rows total). Initial order is worst-first for both cheap and
	// like groups:
	//   cheapOrder: [A (98% sel), B (50% sel), C (0.5% sel)]
	//   likeOrder:  [Title LIKE '%e%' (90% sel, positive), URL NOT LIKE '%google%' (2% sel, negated)]
	urlEntries := make([]string, dictLen)
	titleEntries := make([]string, dictLen)
	for i := 0; i < dictLen; i++ {
		if i%50 == 0 {
			urlEntries[i] = fmt.Sprintf("https://cdn.example.net/static/resource/%d/index.html", i)
		} else {
			urlEntries[i] = fmt.Sprintf("https://www.google.com/search?q=analytics+query+%d&hl=en", i)
		}
		if i%10 == 0 {
			titleEntries[i] = fmt.Sprintf("xyz %d", i)
		} else {
			titleEntries[i] = fmt.Sprintf("enterprise dashboard report %d", i)
		}
	}
	urlArena, urlOffs := vw1BuildDictArena(urlEntries)
	titleArena, titleOffs := vw1BuildDictArena(titleEntries)

	buildGranules := func(partStride int) []*collections.ProjectedColumnBatch {
		batches := make([]*collections.ProjectedColumnBatch, numGranules)
		for g := 0; g < numGranules; g++ {
			a := make([]int64, rowsPerGran)
			bv := make([]int64, rowsPerGran)
			c := make([]int64, rowsPerGran)
			tCodes := make([]uint32, rowsPerGran)
			uCodes := make([]uint32, rowsPerGran)
			for r := 0; r < rowsPerGran; r++ {
				gid := g*rowsPerGran + r
				if r%20 == 0 {
					// 95% match (a[r] == 1 when r%20 != 0)
				} else {
					a[r] = 1
				}
				if r%2 == 0 {
					bv[r] = 1 // 50% match
				}
				if r%199 == 0 {
					c[r] = 1 // ~0.5% match (coprime with 2 and 20)
				}
				tCodes[r] = uint32((gid * 7) % dictLen)
				uCodes[r] = uint32((gid * 13) % dictLen)
			}
			partID := uint64(1 + g/partStride)
			batches[g] = &collections.ProjectedColumnBatch{
				Rows:       rowsPerGran,
				PartIdx:    g / partStride,
				Generation: 1,
				PartID:     partID,
				Columns: []collections.ProjectedColumnSlice{
					{Name: "A", Kind: collections.ProjectedColumnInt64, Int64s: a},
					{Name: "B", Kind: collections.ProjectedColumnInt64, Int64s: bv},
					{Name: "C", Kind: collections.ProjectedColumnInt64, Int64s: c},
					{Name: "Title", Kind: collections.ProjectedColumnString, DictArena: titleArena, DictOffsets: titleOffs, DictCodesU32: tCodes},
					{Name: "URL", Kind: collections.ProjectedColumnString, DictArena: urlArena, DictOffsets: urlOffs, DictCodesU32: uCodes},
				},
			}
		}
		return batches
	}

	skewedPreds := vw1CompileFastPreds(b,
		[]string{"A", "B", "C", "Title", "URL"},
		And(
			And(
				And(Eq(Field("A"), Lit(Int64Value(1))), Eq(Field("B"), Lit(Int64Value(1)))),
				Eq(Field("C"), Lit(Int64Value(1))),
			),
			And(
				Like(Field("Title"), "%e%"),
				&Expr{Kind: ExprLike, Child: Field("URL"), Pattern: "%google%", Negated: true},
			),
		),
	)
	skewedLikePreds := vw1CompileFastPreds(b,
		[]string{"A", "B", "C", "Title", "URL"},
		And(
			Eq(Field("C"), Lit(Int64Value(1))),
			And(
				Like(Field("Title"), "%e%"),
				&Expr{Kind: ExprLike, Child: Field("URL"), Pattern: "%google%", Negated: true},
			),
		),
	)
	twoPreds := vw1CompileFastPreds(b,
		[]string{"A", "B", "C", "Title", "URL"},
		And(
			Eq(Field("C"), Lit(Int64Value(1))),
			Like(Field("URL"), "%google%"),
		),
	)

	batches := buildGranules(8)
	prevAdapt := adaptiveConjunctReorderDisable.Load()
	defer adaptiveConjunctReorderDisable.Store(prevAdapt)

	runBench := func(b *testing.B, preds []columnarFastPred, disable bool) {
		var cache columnarLazyDictLikeCache
		defer cache.release()
		dst := make([]int, 0, rowsPerGran)
		var total int64
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			cache.reset()
			cache.setAdaptiveReorder(!disable)
			for _, batch := range batches {
				got, ok := cache.evalFilter(batch, preds, dst[:0], NullSemanticsSQL)
				if !ok {
					b.Fatalf("evalFilter failed")
				}
				total += int64(len(got))
				dst = got[:0]
			}
		}
		if total == 0 {
			b.Fatalf("unexpected 0 total rows")
		}
	}

	b.Run("SkewedMultiPred/StaticDisabled", func(b *testing.B) {
		runBench(b, skewedPreds, true)
	})
	b.Run("SkewedMultiPred/AdaptiveEnabled", func(b *testing.B) {
		runBench(b, skewedPreds, false)
	})
	b.Run("SkewedDictLikeOnly/StaticDisabled", func(b *testing.B) {
		runBench(b, skewedLikePreds, true)
	})
	b.Run("SkewedDictLikeOnly/AdaptiveEnabled", func(b *testing.B) {
		runBench(b, skewedLikePreds, false)
	})
	b.Run("UniformTwoPred/StaticDisabled", func(b *testing.B) {
		runBench(b, twoPreds, true)
	})
	b.Run("UniformTwoPred/AdaptiveEnabled", func(b *testing.B) {
		runBench(b, twoPreds, false)
	})
}
