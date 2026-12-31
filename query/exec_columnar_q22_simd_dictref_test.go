package query

import (
	"context"
	"encoding/json"
	"fmt"
	"math/bits"
	"reflect"
	"sync/atomic"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

func TestQ22_SortedDictEmptyCode_O1FastPath(t *testing.T) {
	// Sorted dictionary WITH empty string at code 0 -> emptyCode == 0, no LUT allocated.
	spSortedWithEmpty := []string{"", "alpha", "beta", "gamma"}
	spArena1, spOffs1 := buildW15TestDictArena(spSortedWithEmpty)

	// Sorted dictionary WITHOUT empty string -> emptyCode == -1.
	spSortedNoEmpty := []string{"alpha", "beta", "gamma"}
	spArena2, spOffs2 := buildW15TestDictArena(spSortedNoEmpty)

	// Unsorted dictionary -> must NOT claim O(1) emptyCode.
	spUnsorted := []string{"beta", "", "alpha"}
	spArena3, spOffs3 := buildW15TestDictArena(spUnsorted)

	// Sorted dictionary with DUPLICATE empty strings at codes 0 and 1 -> must fail closed (false).
	spDupEmpty := []string{"", "", "alpha"}
	spArena4, spOffs4 := buildW15TestDictArena(spDupEmpty)

	// Single-entry sorted dictionary with only "".
	spOnlyEmpty := []string{""}
	spArena5, spOffs5 := buildW15TestDictArena(spOnlyEmpty)

	t.Run("resolveSortedDictEmptyCode", func(t *testing.T) {
		col1 := collections.ProjectedColumnSlice{
			Kind: collections.ProjectedColumnString, DictArena: spArena1, DictOffsets: spOffs1,
			DictCodesU32: []uint32{0, 1, 2}, DictSorted: true,
		}
		if ec, ok := resolveSortedDictEmptyCode(&col1, 3); !ok || ec != 0 {
			t.Fatalf("sorted with empty: got (%d, %v), want (0, true)", ec, ok)
		}

		col2 := collections.ProjectedColumnSlice{
			Kind: collections.ProjectedColumnString, DictArena: spArena2, DictOffsets: spOffs2,
			DictCodesU32: []uint32{0, 1, 2}, DictSorted: true,
		}
		if ec, ok := resolveSortedDictEmptyCode(&col2, 3); !ok || ec != -1 {
			t.Fatalf("sorted without empty: got (%d, %v), want (-1, true)", ec, ok)
		}

		col3 := collections.ProjectedColumnSlice{
			Kind: collections.ProjectedColumnString, DictArena: spArena3, DictOffsets: spOffs3,
			DictCodesU32: []uint32{0, 1, 2}, DictSorted: false,
		}
		if _, ok := resolveSortedDictEmptyCode(&col3, 3); ok {
			t.Fatalf("unsorted dict unexpectedly resolved empty code")
		}

		col4 := collections.ProjectedColumnSlice{
			Kind: collections.ProjectedColumnString, DictArena: spArena4, DictOffsets: spOffs4,
			DictCodesU32: []uint32{0, 1, 2}, DictSorted: true,
		}
		if _, ok := resolveSortedDictEmptyCode(&col4, 3); ok {
			t.Fatalf("duplicate empty dict unexpectedly resolved single empty code")
		}

		col5 := collections.ProjectedColumnSlice{
			Kind: collections.ProjectedColumnString, DictArena: spArena5, DictOffsets: spOffs5,
			DictCodesU32: []uint32{0}, DictSorted: true,
		}
		if ec, ok := resolveSortedDictEmptyCode(&col5, 1); !ok || ec != 0 {
			t.Fatalf("single empty entry: got (%d, %v), want (0, true)", ec, ok)
		}
	})

	t.Run("LazyFilterSkipsCheapDictLUTOnSortedDict", func(t *testing.T) {
		const urlDictLen = 4096
		urls := make([]string, urlDictLen)
		for i := range urls {
			if i%13 == 0 {
				urls[i] = fmt.Sprintf("https://www.google.com/search?q=%d", i)
			} else {
				urls[i] = fmt.Sprintf("https://example.org/p/%d", i)
			}
		}
		urlArena, urlOffs := buildW15TestDictArena(urls)

		slots := map[string]int{"SearchPhrase": 0, "URL": 1}
		for _, isEq := range []bool{false, true} {
			var spPred *Expr
			if isEq {
				spPred = Eq(Field("SearchPhrase"), Lit(StringValue("")))
			} else {
				spPred = Neq(Field("SearchPhrase"), Lit(StringValue("")))
			}
			filterExpr := And(Like(Field("URL"), "%google%"), spPred)
			ce, err := CompileExpr(filterExpr, func(p string) int { return slots[p] }, nil)
			if err != nil {
				t.Fatalf("CompileExpr: %v", err)
			}
			fastPreds, ok := compileColumnarFastFilter(ce)
			if !ok {
				t.Fatalf("compileColumnarFastFilter returned false")
			}

			for _, tc := range []struct {
				name       string
				arena      []byte
				offs       []uint32
				sorted     bool
				codes      []uint32
				valid      []bool
				wantNoSlot bool
			}{
				{"sorted_with_empty", spArena1, spOffs1, true, []uint32{0, 1, 2, 0, 3, 1}, nil, true},
				{"sorted_with_empty_nullable", spArena1, spOffs1, true, []uint32{0, 1, 2, 0, 3, 1}, []bool{true, false, true, true, true, true}, true},
				{"sorted_no_empty", spArena2, spOffs2, true, []uint32{0, 1, 2, 0, 1, 2}, nil, true},
				{"sorted_no_empty_nullable", spArena2, spOffs2, true, []uint32{0, 1, 2, 0, 1, 2}, []bool{true, false, true, true, true, true}, true},
				{"unsorted", spArena3, spOffs3, false, []uint32{0, 1, 2, 1, 0, 2}, nil, false},
				{"sorted_dup_empty", spArena4, spOffs4, true, []uint32{0, 1, 2, 0, 1, 2}, nil, false},
			} {
				batch := &collections.ProjectedColumnBatch{
					Rows:       6,
					Generation: 1,
					PartID:     99,
					Columns: []collections.ProjectedColumnSlice{
						{
							Name:         "SearchPhrase",
							Kind:         collections.ProjectedColumnString,
							DictArena:    tc.arena,
							DictOffsets:  tc.offs,
							DictCodesU32: tc.codes,
							DictSorted:   tc.sorted,
							Valid:        tc.valid,
						},
						{
							Name:         "URL",
							Kind:         collections.ProjectedColumnString,
							DictArena:    urlArena,
							DictOffsets:  urlOffs,
							DictCodesU32: []uint32{0, 13, 2, 26, 39, 5},
							DictSorted:   true,
						},
					},
				}
				var cache columnarLazyDictLikeCache
				got, ok := cache.evalFilter(batch, fastPreds, nil, NullSemanticsSQL)
				if !ok {
					cache.release()
					t.Fatalf("isEq=%v %s: evalFilter failed", isEq, tc.name)
				}
				want, ok := evalColumnarDictFilterMask(batch, fastPreds, nil, nil, NullSemanticsSQL)
				if !ok || !reflect.DeepEqual(got, want) {
					cache.release()
					t.Fatalf("isEq=%v %s: got=%v want=%v", isEq, tc.name, got, want)
				}
				// Find the SearchPhrase predicate slot index.
				spPredIdx := -1
				for pi := range fastPreds {
					if fastPreds[pi].slotIdx == 0 {
						spPredIdx = pi
						break
					}
				}
				if tc.wantNoSlot && spPredIdx >= 0 && spPredIdx < len(cache.slots) && len(cache.slots[spPredIdx].lut) != 0 {
					cache.release()
					t.Fatalf("isEq=%v %s: expected zero LUT allocation for sorted emptyCode pred, got len=%d",
						isEq, tc.name, len(cache.slots[spPredIdx].lut))
				}
				// Verify caller's batch was NOT mutated.
				if batch.Columns[0].HasDictEmptyCode {
					cache.release()
					t.Fatalf("isEq=%v %s: caller batch.Columns[0].HasDictEmptyCode mutated", isEq, tc.name)
				}
				cache.release()
			}
		}
	})
}

func TestQ22_LazyDictLike_SIMDPromotionAndInPlaceNonSIMDPromotion(t *testing.T) {
	const dictLen = 4096 // >= lazyDictLikeMinDictLen (2048)

	urls := make([]string, dictLen)
	for i := 0; i < dictLen; i++ {
		if i%19 == 0 {
			urls[i] = fmt.Sprintf("https://www.google.com/search?q=%d", i)
		} else {
			urls[i] = fmt.Sprintf("https://cdn.example.net/item/%d", i)
		}
	}
	urlArena, urlOffs := buildW15TestDictArena(urls)
	spArena, spOffs := buildW15TestDictArena([]string{"", "p1", "p2"})
	slots := map[string]int{"SearchPhrase": 0, "URL": 1}

	t.Run("SIMD_PromotesAtEighthDictLen", func(t *testing.T) {
		filterExpr := And(Like(Field("URL"), "%google%"), Neq(Field("SearchPhrase"), Lit(StringValue(""))))
		ce, err := CompileExpr(filterExpr, func(p string) int { return slots[p] }, nil)
		if err != nil {
			t.Fatalf("CompileExpr: %v", err)
		}
		fastPreds, ok := compileColumnarFastFilter(ce)
		if !ok {
			t.Fatalf("compileColumnarFastFilter failed")
		}
		var cache columnarLazyDictLikeCache
		defer cache.release()

		// Feed granules of 300 distinct codes (< 4096/8 = 512 per granule):
		// Granule 0: lazy (300 evaluated <= 512)
		// Granule 1: lazy (600 evaluated > 512)
		// Granule 2: MUST promote to SIMD eager full-dict LUT!
		beforeEager := lazyDictLikeEagerFallbacks.Load()
		beforeLazy := lazyDictLikeLazyHits.Load()
		for g := 0; g < 3; g++ {
			spC := make([]uint32, 300)
			uC := make([]uint32, 300)
			for r := 0; r < 300; r++ {
				spC[r] = 1
				uC[r] = uint32(g*300 + r)
			}
			bg := &collections.ProjectedColumnBatch{
				Rows: 300, Generation: 1, PartID: 77, PartIdx: 0,
				Columns: []collections.ProjectedColumnSlice{
					{Name: "SearchPhrase", Kind: collections.ProjectedColumnString, DictArena: spArena, DictOffsets: spOffs, DictCodesU32: spC, DictSorted: true},
					{Name: "URL", Kind: collections.ProjectedColumnString, DictArena: urlArena, DictOffsets: urlOffs, DictCodesU32: uC},
				},
			}
			got, ok := cache.evalFilter(bg, fastPreds, nil, NullSemanticsSQL)
			if !ok {
				t.Fatalf("granule %d failed", g)
			}
			want, _ := evalColumnarDictFilterMask(bg, fastPreds, nil, nil, NullSemanticsSQL)
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("granule %d mismatch: got=%v want=%v", g, got, want)
			}
		}
		if gotLazy := lazyDictLikeLazyHits.Load() - beforeLazy; gotLazy != 2 {
			t.Fatalf("expected 2 lazy hits before SIMD promotion at dLen/8, got %d", gotLazy)
		}
		if gotEager := lazyDictLikeEagerFallbacks.Load() - beforeEager; gotEager != 1 {
			t.Fatalf("expected 1 SIMD eager promotion at granule 2, got %d", gotEager)
		}
	})

	t.Run("NonSIMD_ILIKE_InPlacePromotionExactParity", func(t *testing.T) {
		// Case-insensitive ILIKE is NOT SIMD-eligible; it must promote in-place
		// after dLen/2 without discarding already-evaluated codes, and preserve
		// 100% parity including negated NOT ILIKE.
		for _, negated := range []bool{false, true} {
			filterExpr := And(
				&Expr{Kind: ExprLike, Child: Field("URL"), Pattern: "%GOOGLE%", CaseInsensitive: true, Negated: negated},
				Neq(Field("SearchPhrase"), Lit(StringValue(""))),
			)
			ce, err := CompileExpr(filterExpr, func(p string) int { return slots[p] }, nil)
			if err != nil {
				t.Fatalf("CompileExpr: %v", err)
			}
			fastPreds, ok := compileColumnarFastFilter(ce)
			if !ok {
				t.Fatalf("compileColumnarFastFilter failed")
			}
			var cache columnarLazyDictLikeCache
			beforeEager := lazyDictLikeEagerFallbacks.Load()
			for g := 0; g < 6; g++ {
				spC := make([]uint32, 600)
				uC := make([]uint32, 600)
				for r := 0; r < 600; r++ {
					spC[r] = 1
					uC[r] = uint32((g*600 + r) % dictLen)
				}
				bg := &collections.ProjectedColumnBatch{
					Rows: 600, Generation: 1, PartID: 88, PartIdx: 0,
					Columns: []collections.ProjectedColumnSlice{
						{Name: "SearchPhrase", Kind: collections.ProjectedColumnString, DictArena: spArena, DictOffsets: spOffs, DictCodesU32: spC, DictSorted: true},
						{Name: "URL", Kind: collections.ProjectedColumnString, DictArena: urlArena, DictOffsets: urlOffs, DictCodesU32: uC},
					},
				}
				got, ok := cache.evalFilter(bg, fastPreds, nil, NullSemanticsSQL)
				if !ok {
					cache.release()
					t.Fatalf("neg=%v granule %d failed", negated, g)
				}
				want, _ := evalColumnarDictFilterMask(bg, fastPreds, nil, nil, NullSemanticsSQL)
				if !reflect.DeepEqual(got, want) {
					cache.release()
					t.Fatalf("neg=%v granule %d mismatch: got=%d want=%d", negated, g, len(got), len(want))
				}
			}
			if lazyDictLikeEagerFallbacks.Load() <= beforeEager {
				cache.release()
				t.Fatalf("neg=%v expected in-place eager promotion", negated)
			}
			cache.release()
		}
	})

	t.Run("SkewedSingleCodeDenseGranuleStaysLazy", func(t *testing.T) {
		const largeDictLen = 8192
		largeURLs := make([]string, largeDictLen)
		for i := range largeURLs {
			largeURLs[i] = fmt.Sprintf("https://cdn.example.net/item/%d", i)
		}
		largeURLs[42] = "https://www.google.com/only-touched-code"
		lArena, lOffs := buildW15TestDictArena(largeURLs)

		filterExpr := And(Like(Field("URL"), "%google%"), Neq(Field("SearchPhrase"), Lit(StringValue(""))))
		ce, err := CompileExpr(filterExpr, func(p string) int { return slots[p] }, nil)
		if err != nil {
			t.Fatalf("CompileExpr: %v", err)
		}
		fastPreds, ok := compileColumnarFastFilter(ce)
		if !ok {
			t.Fatalf("compileColumnarFastFilter failed")
		}

		// 1024-row granule where 512 rows (50% density) survive SearchPhrase <> '',
		// but ALL 512 survivors share a single URL code (42). Must stay lazy and test only 1 code!
		spC := make([]uint32, 1024)
		uC := make([]uint32, 1024)
		for r := 0; r < 1024; r++ {
			if r < 512 {
				spC[r] = 1
				uC[r] = 42
			} else {
				spC[r] = 0
				uC[r] = uint32(r)
			}
		}
		bg := &collections.ProjectedColumnBatch{
			Rows: 1024, Generation: 1, PartID: 123, PartIdx: 0,
			Columns: []collections.ProjectedColumnSlice{
				{Name: "SearchPhrase", Kind: collections.ProjectedColumnString, DictArena: spArena, DictOffsets: spOffs, DictCodesU32: spC, DictSorted: true},
				{Name: "URL", Kind: collections.ProjectedColumnString, DictArena: lArena, DictOffsets: lOffs, DictCodesU32: uC},
			},
		}
		var cache columnarLazyDictLikeCache
		defer cache.release()

		beforeLazy := lazyDictLikeLazyHits.Load()
		beforeEager := lazyDictLikeEagerFallbacks.Load()
		beforeCodes := lazyDictLikeCodesTested.Load()
		got, ok := cache.evalFilter(bg, fastPreds, nil, NullSemanticsSQL)
		if !ok {
			t.Fatalf("evalFilter failed")
		}
		want, _ := evalColumnarDictFilterMask(bg, fastPreds, nil, nil, NullSemanticsSQL)
		if !reflect.DeepEqual(got, want) || len(got) != 512 {
			t.Fatalf("skewed granule mismatch: got=%d want=%d", len(got), len(want))
		}
		if lazyDictLikeLazyHits.Load() != beforeLazy+1 || lazyDictLikeEagerFallbacks.Load() != beforeEager {
			t.Fatalf("expected skewed single-code granule to stay lazy (lazy=%d eager=%d)",
				lazyDictLikeLazyHits.Load()-beforeLazy, lazyDictLikeEagerFallbacks.Load()-beforeEager)
		}
		if tested := lazyDictLikeCodesTested.Load() - beforeCodes; tested != 1 {
			t.Fatalf("expected exactly 1 code tested on skewed granule, got %d", tested)
		}
	})

	t.Run("TightBudgetLUTPaddingDoesNotExhaustSecondLUT", func(t *testing.T) {
		var curMem, peakMem atomic.Int64
		var cache columnarLazyDictLikeCache
		cache.setMemoryBudget(&curMem, &peakMem, 6000)
		cache.ensurePredCapacity(2)
		defer cache.release()

		// Two 2,500-entry LUTs fit in 6,000 bytes (5,000 <= 6,000), whereas
		// reserving a 4,096-byte pooled bucket for the first would exhaust the budget.
		lut0, err := cache.ensureSlotLUT(&cache.slots[0], 2500, true)
		if err != nil || len(lut0) != 2500 {
			t.Fatalf("slot 0 ensureSlotLUT(2500) err=%v len=%d", err, len(lut0))
		}
		cache.slots[0].valid = true
		cache.slots[0].dictLen = 2500
		lut0[7] = lazyDictStateTrue

		lut1, err := cache.ensureSlotLUT(&cache.slots[1], 2500, true)
		if err != nil || len(lut1) != 2500 {
			t.Fatalf("slot 1 ensureSlotLUT(2500) err=%v len=%d curMem=%d", err, len(lut1), curMem.Load())
		}
		if cache.slots[0].lut[7] != lazyDictStateTrue {
			t.Fatalf("slot 0 LUT data lost after padding reclaim")
		}
		if curMem.Load() > 6000 {
			t.Fatalf("curMem=%d exceeded 6000 budget", curMem.Load())
		}
		cache.release()
		if curMem.Load() != 0 {
			t.Fatalf("curMem=%d not fully released after cache.release()", curMem.Load())
		}
	})

	t.Run("UncacheableBatchTightBudgetPreservesActiveCheapLUT", func(t *testing.T) {
		const nEntries = 2500
		c0Vals := make([]string, nEntries)
		c1Vals := make([]string, nEntries)
		c2Vals := make([]string, nEntries)
		for i := 0; i < nEntries; i++ {
			c0Vals[i] = fmt.Sprintf("k0_%04d", i)
			c1Vals[i] = fmt.Sprintf("k1_%04d", i)
			if i%5 == 0 {
				c2Vals[i] = fmt.Sprintf("https://www.google.com/p/%04d", i)
			} else {
				c2Vals[i] = fmt.Sprintf("https://example.org/p/%04d", i)
			}
		}
		c0Arena, c0Offs := buildW15TestDictArena(c0Vals)
		c1Arena, c1Offs := buildW15TestDictArena(c1Vals)
		c2Arena, c2Offs := buildW15TestDictArena(c2Vals)

		localSlots := map[string]int{"Col0": 0, "Col1": 1, "Col2": 2}
		// Two unsorted cheap dict predicates + one expensive dict LIKE on an
		// uncacheable batch (Generation=0, PartID=0 => slot.valid=false).
		fExpr := And(
			And(Eq(Field("Col0"), Lit(StringValue("k0_0005"))), Eq(Field("Col1"), Lit(StringValue("k1_0005")))),
			Like(Field("Col2"), "%google%"),
		)
		ce, err := CompileExpr(fExpr, func(p string) int { return localSlots[p] }, nil)
		if err != nil {
			t.Fatalf("CompileExpr: %v", err)
		}
		fPreds, ok := compileColumnarFastFilter(ce)
		if !ok {
			t.Fatalf("compileColumnarFastFilter failed")
		}
		batch := &collections.ProjectedColumnBatch{
			Rows: 4, Generation: 0, PartID: 0,
			Columns: []collections.ProjectedColumnSlice{
				{Name: "Col0", Kind: collections.ProjectedColumnString, DictArena: c0Arena, DictOffsets: c0Offs, DictCodesU32: []uint32{5, 1, 5, 2}},
				{Name: "Col1", Kind: collections.ProjectedColumnString, DictArena: c1Arena, DictOffsets: c1Offs, DictCodesU32: []uint32{5, 5, 1, 5}},
				{Name: "Col2", Kind: collections.ProjectedColumnString, DictArena: c2Arena, DictOffsets: c2Offs, DictCodesU32: []uint32{5, 5, 5, 1}},
			},
		}

		// Budget 3000 fits only 1 of the two 2500-byte cheap LUTs: MUST fail closed with
		// ErrMemoryLimitExceeded, NEVER silently reclaim Col0's active cheapLUT and return empty.
		var curMem, peakMem atomic.Int64
		var cache columnarLazyDictLikeCache
		cache.setMemoryBudget(&curMem, &peakMem, 3000)
		defer cache.release()
		got, evalOK := cache.evalFilter(batch, fPreds, nil, NullSemanticsSQL)
		if evalOK || cache.takeBudgetErr() != ErrMemoryLimitExceeded {
			t.Fatalf("expected ErrMemoryLimitExceeded when two 2500-byte cheap LUTs exceed 3000-byte budget, got ok=%v matched=%v", evalOK, got)
		}

		// Budget 8000 fits all three 2500-byte LUTs (7500 <= 8000): MUST preserve all active LUTs and return [0].
		cache.release()
		curMem.Store(0)
		peakMem.Store(0)
		cache.setMemoryBudget(&curMem, &peakMem, 8000)
		got, evalOK = cache.evalFilter(batch, fPreds, nil, NullSemanticsSQL)
		if !evalOK || cache.takeBudgetErr() != nil {
			t.Fatalf("expected success under 8000-byte budget, got ok=%v", evalOK)
		}
		if !reflect.DeepEqual(got, []int{0}) {
			t.Fatalf("expected matched=[0], got %v", got)
		}
	})
}

func TestQ22_ChooseMKPhase1Layout_SelectiveLazyLikeScaling(t *testing.T) {
	isPow2 := func(n int) bool { return n > 0 && n&(n-1) == 0 }
	wantShift := func(n int) uint { return uint(64 - bits.TrailingZeros(uint(n))) }

	// Non-lazy queries retain exact phase1ScatterWorkers + chooseMKParts behavior.
	for _, workers := range []int{1, 16, 48, 64, 128, 192} {
		for _, maxMem := range []int64{0, 64 << 20, 8 << 20} {
			p1, np, sh := chooseMKPhase1Layout(workers, maxMem, false)
			wantP1 := phase1ScatterWorkers(workers)
			wantNP, wantSh := chooseMKParts(workers, maxMem)
			if p1 != wantP1 || np != wantNP || sh != wantSh {
				t.Fatalf("non-lazy w=%d mem=%d: got (%d,%d,%d) want (%d,%d,%d)",
					workers, maxMem, p1, np, sh, wantP1, wantNP, wantSh)
			}
		}
	}

	// Selective lazy-LIKE on 192-core host with ample memory scales Phase-1 workers
	// to 192 while keeping scatter partitions bounded at 64.
	p1, np, sh := chooseMKPhase1Layout(192, 0, true)
	if p1 != 192 || np != mkLazyLikeMaxParts || sh != wantShift(mkLazyLikeMaxParts) {
		t.Fatalf("lazy 192c unbounded: got (%d,%d,%d), want (192,%d,%d)", p1, np, sh, mkLazyLikeMaxParts, wantShift(mkLazyLikeMaxParts))
	}

	// Tight memory budget keeps Phase-1 workers and scatter matrix bounded.
	for _, maxMem := range []int64{256 << 20, 64 << 20, 8 << 20, 256} {
		p1, np, sh := chooseMKPhase1Layout(192, maxMem, true)
		if p1 < 1 || p1 > 192 || !isPow2(np) || sh != wantShift(np) {
			t.Fatalf("lazy 192c mem=%d invalid layout (%d,%d,%d)", maxMem, p1, np, sh)
		}
		if maxMem == 64<<20 && p1 != phase1ScatterWorkers(192) {
			t.Fatalf("lazy 192c 64MiB expected bounded p1=%d, got %d", phase1ScatterWorkers(192), p1)
		}
	}
}

func TestQ22_StrAggDictRef_SortedUnsortedNullsUTF8AndTightMemoryParity(t *testing.T) {
	opts := treedb.OptionsFor(treedb.ProfileDurable, t.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	t.Cleanup(func() {
		_ = mgr.Close()
		_ = cleanupDB()
	})

	rowJSON := `{"document_format":"json"}`
	var rowOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(rowJSON), &rowOpts); err != nil {
		t.Fatalf("unmarshal row opts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "q22_row", Options: rowOpts}); err != nil {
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
				{"name": "SearchPhrase", "path": "SearchPhrase", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"},
				{"name": "URL", "path": "URL", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"},
				{"name": "Title", "path": "Title", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"},
				{"name": "Bucket", "path": "Bucket", "value_type": "int64", "nullable": true, "owner": "typed_column_part"}
			]
		}
	}`
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(colJSON), &colOpts); err != nil {
		t.Fatalf("unmarshal col opts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "q22_col", Options: colOpts}); err != nil {
		t.Fatalf("create col: %v", err)
	}

	rowCol, err := mgr.OpenCollection("q22_row")
	if err != nil {
		t.Fatalf("open row: %v", err)
	}
	colCol, err := mgr.OpenCollection("q22_col")
	if err != nil {
		t.Fatalf("open col: %v", err)
	}

	// Build 4 flushed parts with:
	// - empty strings, NULLs, missing fields, non-ASCII UTF-8 URLs/Titles/Phrases,
	// - shared long prefixes (>8 bytes) to exercise compareBytesAfterPrefix8,
	// - cross-part MIN/MAX winners and ties,
	// - deleted rows (Visible mask).
	const parts = 4
	const rowsPerPart = 3000
	var deleteIDs [][]byte
	for p := 0; p < parts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			gid := p*rowsPerPart + i
			id := []byte(fmt.Sprintf("p%02d-r%05d", p, i))
			ids[i] = id
			if gid%71 == 0 {
				deleteIDs = append(deleteIDs, id)
			}
			var sp string
			switch {
			case i%10 != 0:
				sp = ""
			case i%30 == 0:
				sp = fmt.Sprintf("поиск_%d", gid%25) // UTF-8 Cyrillic
			default:
				sp = fmt.Sprintf("phrase_%02d", gid%30)
			}
			var url, title string
			switch {
			case i%11 == 0:
				// Shared 24-byte prefix to stress after-prefix8 comparison across parts
				url = fmt.Sprintf("https://www.google.com/search?q=sameprefix_%02d_p%d_%05d", gid%7, p, i)
				title = fmt.Sprintf("Google Заголовок %02d_%05d", p, i)
			case i%17 == 0:
				url = "" // empty string MIN candidate!
				title = fmt.Sprintf("Google Empty URL %d", gid)
			case i%23 == 0:
				url = fmt.Sprintf("https://news.example.org/αβγ/%05d", gid)
				title = fmt.Sprintf("About Google UTF8 日本語 %05d", gid)
			default:
				url = fmt.Sprintf("https://cdn.example.net/static/%02d/%05d", p, i)
				title = fmt.Sprintf("Generic Title %05d", gid)
			}

			bucket := int64(gid % 12)
			switch {
			case i%41 == 0:
				docs[i] = []byte(fmt.Sprintf(`{"SearchPhrase":%q,"URL":null,"Title":%q,"Bucket":%d}`, sp, title, bucket))
			case i%43 == 0:
				docs[i] = []byte(fmt.Sprintf(`{"SearchPhrase":%q,"URL":%q,"Bucket":%d}`, sp, url, bucket)) // Title missing
			case i%47 == 0:
				docs[i] = []byte(fmt.Sprintf(`{"SearchPhrase":null,"URL":%q,"Title":%q,"Bucket":%d}`, url, title, bucket))
			default:
				docs[i] = []byte(fmt.Sprintf(`{"SearchPhrase":%q,"URL":%q,"Title":%q,"Bucket":%d}`, sp, url, title, bucket))
			}
		}
		if _, err := rowCol.InsertBatch(ids, docs); err != nil {
			t.Fatalf("row insert: %v", err)
		}
		if _, err := colCol.InsertBatch(ids, docs); err != nil {
			t.Fatalf("col insert: %v", err)
		}
		if err := colCol.Flush(); err != nil {
			t.Fatalf("col flush: %v", err)
		}
	}
	for _, id := range deleteIDs {
		if err := rowCol.Delete(id); err != nil {
			t.Fatalf("row delete: %v", err)
		}
		if err := colCol.Delete(id); err != nil {
			t.Fatalf("col delete: %v", err)
		}
	}

	ctx := context.Background()
	plans := []struct {
		name string
		plan QueryPlan
	}{
		{
			name: "Q22_MinURL_MaxURL_CountStar",
			plan: QueryPlan{
				Filter: And(
					Like(Field("URL"), "%google%"),
					Neq(Field("SearchPhrase"), Lit(StringValue(""))),
				),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
					Aggs: []AggSpec{
						{Name: "min_url", Op: AggMin, Expr: Field("URL")},
						{Name: "max_url", Op: AggMax, Expr: Field("URL")},
						{Name: "min_title", Op: AggMin, Expr: Field("Title")},
						{Name: "c", Op: AggCountStar},
					},
				},
				OrderBy: []OrderBySpec{
					{Field: "c", Desc: true},
					{Field: "SearchPhrase", Desc: false, NullsLast: true},
				},
				Limit: 15,
			},
		},
		{
			name: "Q23_TitleLike_URLNotLike_EmptyAndNullMinMax",
			plan: QueryPlan{
				Filter: And(
					And(
						Like(Field("Title"), "%Google%"),
						&Expr{Kind: ExprLike, Child: Field("URL"), Pattern: "%.google.%", Negated: true},
					),
					Neq(Field("SearchPhrase"), Lit(StringValue(""))),
				),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
					Aggs: []AggSpec{
						{Name: "min_url", Op: AggMin, Expr: Field("URL")},
						{Name: "max_url", Op: AggMax, Expr: Field("URL")},
						{Name: "min_title", Op: AggMin, Expr: Field("Title")},
						{Name: "max_title", Op: AggMax, Expr: Field("Title")},
						{Name: "c", Op: AggCountStar},
					},
				},
				OrderBy: []OrderBySpec{
					{Field: "c", Desc: true},
					{Field: "SearchPhrase", Desc: false, NullsLast: true},
				},
				Limit: 20,
			},
		},
		{
			name: "IntKeyOnly_WithStrAggDictRef",
			plan: QueryPlan{
				Filter: Neq(Field("SearchPhrase"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "Bucket", Expr: Field("Bucket")}},
					Aggs: []AggSpec{
						{Name: "min_url", Op: AggMin, Expr: Field("URL")},
						{Name: "max_url", Op: AggMax, Expr: Field("URL")},
						{Name: "c", Op: AggCountStar},
					},
				},
				OrderBy: []OrderBySpec{
					{Field: "Bucket", Desc: false, NullsLast: true},
				},
			},
		},
	}

	for _, tc := range plans {
		t.Run(tc.name, func(t *testing.T) {
			rowOptsQ := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4, OmitRowID: true}
			cpRow, err := Compile(rowCol, mgr, tc.plan, rowOptsQ)
			if err != nil {
				t.Fatalf("compile row: %v", err)
			}
			wantRes, err := cpRow.Execute(ctx)
			if err != nil {
				t.Fatalf("exec row: %v", err)
			}
			if len(wantRes.Rows) == 0 {
				t.Fatalf("expected non-empty reference rows")
			}

			// 1. Compare with strAgg dictRef disabled vs enabled (and verify activation!).
			mkStrAggDictRefForceDisable.Store(true)
			cpNoRef, err := Compile(colCol, mgr, tc.plan, rowOptsQ)
			if err != nil {
				mkStrAggDictRefForceDisable.Store(false)
				t.Fatalf("compile noRef: %v", err)
			}
			noRefRes, err := cpNoRef.Execute(ctx)
			mkStrAggDictRefForceDisable.Store(false)
			if err != nil {
				t.Fatalf("exec noRef: %v", err)
			}
			assertMKRowsParity(t, tc.name+" noRef vs row", noRefRes.Rows, wantRes.Rows)

			beforeHits := mkStrAggDictRefExecHits.Load()
			cpRef, err := Compile(colCol, mgr, tc.plan, rowOptsQ)
			if err != nil {
				t.Fatalf("compile ref: %v", err)
			}
			refRes, err := cpRef.Execute(ctx)
			if err != nil {
				t.Fatalf("exec ref: %v", err)
			}
			if mkStrAggDictRefExecHits.Load() <= beforeHits {
				t.Fatalf("%s: expected mkStrAggDictRefExecHits to increment", tc.name)
			}
			assertMKRowsParity(t, tc.name+" ref vs row", refRes.Rows, wantRes.Rows)

			// 2. Tight memory budget (forces dictRef pin decline + small slabs while staying within budget).
			tightOpts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4, MaxMemoryBytes: 2 << 20, OmitRowID: true}
			cpTight, err := Compile(colCol, mgr, tc.plan, tightOpts)
			if err != nil {
				t.Fatalf("compile tight: %v", err)
			}
			tightRes, err := cpTight.Execute(ctx)
			if err != nil {
				t.Fatalf("exec tight: %v", err)
			}
			assertMKRowsParity(t, tc.name+" tight vs row", tightRes.Rows, wantRes.Rows)

			// 2b. Ultra-tight budget: verify fail-closed or exact parity (must never panic or return wrong rows).
			ultraTightOpts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4, MaxMemoryBytes: 128 << 10, OmitRowID: true}
			cpUltra, err := Compile(colCol, mgr, tc.plan, ultraTightOpts)
			if err != nil {
				t.Fatalf("compile ultraTight: %v", err)
			}
			ultraRes, err := cpUltra.Execute(ctx)
			if err == nil {
				assertMKRowsParity(t, tc.name+" ultraTight vs row", ultraRes.Rows, wantRes.Rows)
			}

			// 3. High worker count (exercises selective lazy-LIKE Phase-1 scaling).
			hiOpts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 64, MaxMemoryBytes: 512 << 20, OmitRowID: true}
			cpHi, err := Compile(colCol, mgr, tc.plan, hiOpts)
			if err != nil {
				t.Fatalf("compile hiWorkers: %v", err)
			}
			hiRes, err := cpHi.Execute(ctx)
			if err != nil {
				t.Fatalf("exec hiWorkers: %v", err)
			}
			assertMKRowsParity(t, tc.name+" hiWorkers vs row", hiRes.Rows, wantRes.Rows)
		})
	}
}

func TestQ22_StrAggDictRef_DirectUnsortedAndCrossDictUnit(t *testing.T) {
	// Exercise unsorted dictRef + sorted dictRef + inline bytes mixed in one mkStrAggSlot.
	aSorted, oSorted := buildW15TestDictArena([]string{"", "aaa_00000001", "bbb_00000001", "zzz_00000001"})
	aUnsorted, oUnsorted := buildW15TestDictArena([]string{"zzz_99999999", "aaa_00000000", "mmm_12345678"})
	refs := []mkDictRef{
		{},
		{arena: aSorted, offsets: oSorted, sorted: true},
		{arena: aUnsorted, offsets: oUnsorted, sorted: false},
	}

	// MIN test
	var minSlot = mkStrAggSlot{off: mkStrAggUnset}
	var arena []byte
	mkUpdateStrAggDictRef(&minSlot, arena, 1, 3, true, nil, refs, nil, false) // zzz_00000001
	mkUpdateStrAggDictRef(&minSlot, arena, 1, 1, true, nil, refs, nil, false) // aaa_00000001 (code compare!)
	if got := string(mkResolveStrAggSlotBytes(&minSlot, arena, refs)); got != "aaa_00000001" {
		t.Fatalf("MIN same sorted dict: got %q, want aaa_00000001", got)
	}
	mkUpdateStrAggDictRef(&minSlot, arena, 2, 1, false, nil, refs, nil, false) // aaa_00000000 (cross-dict beats aaa_00000001)
	if got := string(mkResolveStrAggSlotBytes(&minSlot, arena, refs)); got != "aaa_00000000" {
		t.Fatalf("MIN cross unsorted dict: got %q, want aaa_00000000", got)
	}
	mkUpdateStrAggDictRef(&minSlot, arena, 1, 0, true, nil, refs, nil, false) // "" beats everything
	if got := string(mkResolveStrAggSlotBytes(&minSlot, arena, refs)); got != "" {
		t.Fatalf("MIN empty string: got %q, want \"\"", got)
	}
	if len(arena) != 0 {
		t.Fatalf("expected zero bytes copied into strArena for dictRef MIN, got %d", len(arena))
	}

	// MAX test including inline byte candidate overriding dictRef
	var maxSlot = mkStrAggSlot{off: mkStrAggUnset}
	mkUpdateStrAggDictRef(&maxSlot, arena, 1, 1, true, nil, refs, nil, true)  // aaa_00000001
	mkUpdateStrAggDictRef(&maxSlot, arena, 1, 3, true, nil, refs, nil, true)  // zzz_00000001
	mkUpdateStrAggDictRef(&maxSlot, arena, 2, 0, false, nil, refs, nil, true) // zzz_99999999
	if got := string(mkResolveStrAggSlotBytes(&maxSlot, arena, refs)); got != "zzz_99999999" {
		t.Fatalf("MAX cross dict: got %q, want zzz_99999999", got)
	}
	mkUpdateStrAggBytes(&maxSlot, &arena, []byte("zzzz_inline"), refs, nil, true)
	if got := string(mkResolveStrAggSlotBytes(&maxSlot, arena, refs)); got != "zzzz_inline" {
		t.Fatalf("MAX inline override: got %q, want zzzz_inline", got)
	}
}

func BenchmarkMultiKeyQ22_SIMD_DictRef_AB(b *testing.B) {
	// Realistic Q22 / Q21 workload:
	//   - 8 parts x 65,536 rows = 524,288 rows
	//   - ~25% SearchPhrase <> '' (hits the lazy-LIKE scalar cliff under old dLen/2 threshold!)
	//   - High-cardinality URL/Title dictionaries (~65k unique ~100-byte URLs/Titles per part)
	//   - ~2% URL LIKE '%google%' -> exercises MIN(URL) + SearchPhrase GROUP BY + ORDER BY c DESC LIMIT 10
	opts := treedb.OptionsFor(treedb.ProfileDurable, b.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		b.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	b.Cleanup(func() {
		_ = mgr.Close()
		_ = cleanupDB()
	})

	colJSON := `{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "SearchPhrase", "path": "SearchPhrase", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "URL", "path": "URL", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "Title", "path": "Title", "value_type": "string", "dictionary": true, "owner": "typed_column_part"}
			]
		}
	}`
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(colJSON), &colOpts); err != nil {
		b.Fatalf("unmarshal: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "hits_q22_ab", Options: colOpts}); err != nil {
		b.Fatalf("create col: %v", err)
	}
	col, err := mgr.OpenCollection("hits_q22_ab")
	if err != nil {
		b.Fatalf("open col: %v", err)
	}

	const (
		parts       = 8
		rowsPerPart = 65_536
	)
	for p := 0; p < parts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			gid := p*rowsPerPart + i
			ids[i] = []byte(fmt.Sprintf("p%02d-r%06d", p, i))
			var sp string
			if i%4 == 0 { // 25% non-empty SearchPhrase -> stresses lazy->SIMD promotion + MIN(URL)
				sp = fmt.Sprintf("clickbench query phrase %d", gid%600)
			}
			var url, title string
			if i%50 == 0 {
				url = fmt.Sprintf("https://www.google.com/search?q=analytics+benchmark+query+%d&page=%d&utm_source=web&session=%d", gid, p, i%1024)
				title = fmt.Sprintf("Google Search Results - Analytics Benchmark Query Page %d Part %d", gid, p)
			} else {
				url = fmt.Sprintf("https://cdn.example.net/static/catalog/product/category-%d/item-%d/details.html?v=2026&ref=%d", i%97, gid, p)
				title = fmt.Sprintf("Online Store Product Catalog Specification & Customer Reviews Entry %d", gid)
			}
			docs[i] = []byte(fmt.Sprintf(`{"SearchPhrase":%q,"URL":%q,"Title":%q}`, sp, url, title))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			b.Fatalf("InsertBatch: %v", err)
		}
		if err := col.Flush(); err != nil {
			b.Fatalf("Flush: %v", err)
		}
	}

	q22Plan := QueryPlan{
		Filter: And(
			Like(Field("URL"), "%google%"),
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
			{Field: "SearchPhrase", Desc: false, NullsLast: true},
		},
		Limit: 10,
	}

	ctx := context.Background()
	qOpts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 8, OmitRowID: true}

	run := func(b *testing.B, promoteDiv int64, disableStrAggDictRef bool) {
		lazyDictLikePromoteDivOverride.Store(promoteDiv)
		mkStrAggDictRefForceDisable.Store(disableStrAggDictRef)
		defer func() {
			lazyDictLikePromoteDivOverride.Store(0)
			mkStrAggDictRefForceDisable.Store(false)
		}()
		cp, err := Compile(col, mgr, q22Plan, qOpts)
		if err != nil {
			b.Fatalf("compile: %v", err)
		}
		if _, err := cp.Execute(ctx); err != nil {
			b.Fatalf("warmup: %v", err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := cp.Execute(ctx)
			if err != nil || len(res.Rows) == 0 {
				b.Fatalf("exec: rows=%d err=%v", len(res.Rows), err)
			}
		}
	}

	b.Run("Q22/Before_ScalarHalfPromote_NoStrAggDictRef", func(b *testing.B) { run(b, 2, true) })
	b.Run("Q22/After_SIMDEighthPromote_StrAggDictRef", func(b *testing.B) { run(b, 0, false) })

	// Isolate DictSorted code-domain MIN/MAX(URL) + dictRef scatter without LIKE filter.
	minMaxPlan := QueryPlan{
		Filter: Neq(Field("SearchPhrase"), Lit(StringValue(""))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
			Aggs: []AggSpec{
				{Name: "min_url", Op: AggMin, Expr: Field("URL")},
				{Name: "max_url", Op: AggMax, Expr: Field("URL")},
				{Name: "c", Op: AggCountStar},
			},
		},
		OrderBy: []OrderBySpec{
			{Field: "c", Desc: true},
			{Field: "SearchPhrase", Desc: false, NullsLast: true},
		},
		Limit: 10,
	}
	runMinMax := func(b *testing.B, disableStrAggDictRef bool) {
		mkStrAggDictRefForceDisable.Store(disableStrAggDictRef)
		defer mkStrAggDictRefForceDisable.Store(false)
		cp, err := Compile(col, mgr, minMaxPlan, qOpts)
		if err != nil {
			b.Fatalf("compile: %v", err)
		}
		if _, err := cp.Execute(ctx); err != nil {
			b.Fatalf("warmup: %v", err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := cp.Execute(ctx)
			if err != nil || len(res.Rows) == 0 {
				b.Fatalf("exec: rows=%d err=%v", len(res.Rows), err)
			}
		}
	}
	b.Run("StrAgg_MinMaxURL/Before_RawCopy", func(b *testing.B) { runMinMax(b, true) })
	b.Run("StrAgg_MinMaxURL/After_DictRefSortedCode", func(b *testing.B) { runMinMax(b, false) })
}
