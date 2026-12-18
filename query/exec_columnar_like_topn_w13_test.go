package query

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

func TestW13DictSearchGallopingAndSingleByteParity(t *testing.T) {
	// Include empty entries at start, middle, and end, boundary-straddling
	// adjacent entries, single-byte high-density matches, and repeated hits.
	entries := []string{
		"",
		"",
		"a",
		"abgoog",
		"le_not_match",
		"le_google_hit_1",
		"",
		"x/y/z/google/google",
		"http://example.com/a/b/c",
		"https://example.org/search?q=go",
		"",
		"zzz_tail_a",
		"",
	}
	arena, offsets, dictBytes := buildTestDictArena(entries)

	needles := []string{"a", "/", "z", "q", "google", "http", "le_", "nonexistent"}
	for _, needle := range needles {
		nb := []byte(needle)
		for _, neg := range []bool{false, true} {
			got := make([]uint8, len(entries))
			evalDictContainsContiguous(arena, offsets, nb, neg, nil, got)
			for i, b := range dictBytes {
				want := bytes.Contains(b, nb)
				if neg {
					want = !want
				}
				if (got[i] != 0) != want {
					t.Fatalf("needle=%q neg=%v entry[%d]=%q: got=%v want=%v", needle, neg, i, entries[i], got[i] != 0, want)
				}
			}
		}
	}

	// Verify dictCodeForOffsetFrom across every byte offset in arena.
	for code := 0; code < len(entries); code++ {
		for pos := offsets[code]; pos < offsets[code+1]; pos++ {
			if got := dictCodeForOffset(offsets, pos); got != code {
				t.Fatalf("dictCodeForOffset(pos=%d)=%d want %d", pos, got, code)
			}
			for minCode := 0; minCode <= code; minCode++ {
				if got := dictCodeForOffsetFrom(offsets, minCode, pos); got != code {
					t.Fatalf("dictCodeForOffsetFrom(min=%d, pos=%d)=%d want %d", minCode, pos, got, code)
				}
			}
		}
	}
}

func TestW13FastFilterMaskEarlyExitAndSelectivityParity(t *testing.T) {
	entries := []string{
		"https://alpha.example/home",
		"https://beta.example/search?q=google",
		"https://gamma.example/about",
		"https://delta.example/docs",
	}
	arena, offsets, _ := buildTestDictArena(entries)

	const n = 200
	intVals := make([]int64, n)
	dictCodes := make([]int64, n)
	visible := make([]bool, n)
	for i := 0; i < n; i++ {
		intVals[i] = int64(i % 10)
		dictCodes[i] = int64(i % len(entries))
		visible[i] = i%7 != 0
	}

	batch := &collections.ProjectedColumnBatch{
		Rows:    n,
		Visible: visible,
		Columns: []collections.ProjectedColumnSlice{
			{
				Name:   "k",
				Kind:   collections.ProjectedColumnInt64,
				Int64s: intVals,
			},
			{
				Name:        "url",
				Kind:        collections.ProjectedColumnString,
				DictArena:   arena,
				DictOffsets: offsets,
				DictCodes:   dictCodes,
			},
		},
	}

	// 1. Impossible dict predicate short-circuits to 0 rows.
	predsImpossible := []columnarFastPred{
		{slotIdx: 0, kind: colPredIntNeq, intVal: 999},
		{slotIdx: 1, kind: colPredDictLike, likeFast: likeFastContains, likeNeedle: []byte("never_matches")},
	}
	var lutScratch []uint8
	rows, ok := evalColumnarFastFilterMask(batch, predsImpossible, nil, &lutScratch, NullSemanticsSQL)
	if !ok || len(rows) != 0 {
		t.Fatalf("impossible dict filter: ok=%v len=%d want ok=true len=0", ok, len(rows))
	}

	// 2. Multi-predicate selectivity reordering parity (non-selective IntNeq + selective DictLike).
	predsMixed := []columnarFastPred{
		{slotIdx: 0, kind: colPredIntNeq, intVal: 3},
		{slotIdx: 1, kind: colPredDictLike, likeFast: likeFastContains, likeNeedle: []byte("google")},
	}
	got, ok := evalColumnarFastFilterMask(batch, predsMixed, nil, &lutScratch, NullSemanticsSQL)
	if !ok {
		t.Fatalf("mixed fast filter unexpectedly fell back")
	}
	var want []int
	for r := 0; r < n; r++ {
		if visible[r] && intVals[r] != 3 && bytes.Contains([]byte(entries[dictCodes[r]]), []byte("google")) {
			want = append(want, r)
		}
	}
	if len(got) != len(want) {
		t.Fatalf("mixed filter len=%d want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("mixed filter[%d]=%d want %d", i, got[i], want[i])
		}
	}
}

func w13Proj(fields ...string) []NamedExpr {
	out := make([]NamedExpr, len(fields))
	for i, f := range fields {
		out[i] = NamedExpr{Name: f, Expr: Field(f)}
	}
	return out
}

func TestW13ColumnarLateTopNAndDictStringTopKParity(t *testing.T) {
	ctx := context.Background()
	fx := buildW8BMultiGranuleFixture(t, 4, 18000, true)
	defer fx.cleanup()

	opts := QueryOptions{
		Workers:                  4,
		OmitRowID:                true,
		SkipOrderByDocIDTieBreak: true,
	}

	assertParity := func(name string, plan QueryPlan) {
		t.Helper()
		rowRes, _, err := w8bExec(ctx, fx.rowCol, fx.mgr, plan, opts)
		if err != nil {
			t.Fatalf("%s row exec: %v", name, err)
		}
		colRes, _, err := w8bExec(ctx, fx.colCol, fx.mgr, plan, opts)
		if err != nil {
			t.Fatalf("%s col exec: %v", name, err)
		}
		if len(colRes.Rows) != len(rowRes.Rows) {
			t.Fatalf("%s row count mismatch: col=%d row=%d", name, len(colRes.Rows), len(rowRes.Rows))
		}
		for i := range rowRes.Rows {
			if len(colRes.Rows[i].Values) != len(rowRes.Rows[i].Values) {
				t.Fatalf("%s row[%d] col count mismatch: col=%d row=%d", name, i, len(colRes.Rows[i].Values), len(rowRes.Rows[i].Values))
			}
			for j := range rowRes.Rows[i].Values {
				if CompareForSort(colRes.Rows[i].Values[j], rowRes.Rows[i].Values[j], NullSemanticsSQL, false, false) != 0 {
					t.Fatalf("%s row[%d] col[%d] mismatch: col=%v row=%v", name, i, j, colRes.Rows[i].Values[j], rowRes.Rows[i].Values[j])
				}
			}
		}
	}

	// 1. Filtered late-materialized Top-N ordered by int64 (DESC & ASC) with ties + secondary sort key.
	for _, desc := range []bool{true, false} {
		assertParity(fmt.Sprintf("LateTopN_Int64_Filter_desc=%v", desc), QueryPlan{
			Filter: And(
				Neq(Field("region"), Lit(Int64Value(999))),
				Like(Field("url"), "%google%"),
			),
			OrderBy: []OrderBySpec{
				{Field: "tie_key", Desc: desc},
				{Field: "seq", Desc: desc},
			},
			PostProject: w13Proj("tie_key", "seq", "url", "payload"),
			Offset:      3,
			Limit:       15,
		})
	}

	// 2. Unfiltered late-materialized Top-N ordered by int64 DESC (exercises directBoundRejectsRow in general loop).
	assertParity("LateTopN_Int64_Unfiltered", QueryPlan{
		OrderBy:     []OrderBySpec{{Field: "seq", Desc: true}},
		PostProject: w13Proj("seq", "url", "payload"),
		Limit:       20,
	})

	// 3. Complex infallible filter (OR) + late-materialized Top-N ordered by int64 DESC
	// (exercises directBoundRejectsRow BEFORE EvalBool in general loop).
	assertParity("LateTopN_Int64_ComplexInfallibleOR", QueryPlan{
		Filter: Or(
			Eq(Field("region"), Lit(Int64Value(1))),
			Eq(Field("region"), Lit(Int64Value(3))),
		),
		OrderBy:     []OrderBySpec{{Field: "seq", Desc: true}},
		PostProject: w13Proj("seq", "region", "payload"),
		Limit:       12,
	})

	// 4. Filtered late-materialized Top-N ordered by dict string (DESC & ASC) with payload late materialization.
	for _, desc := range []bool{true, false} {
		assertParity(fmt.Sprintf("LateTopN_DictStr_desc=%v", desc), QueryPlan{
			Filter: Like(Field("url"), "%google%"),
			OrderBy: []OrderBySpec{
				{Field: "event_time", Desc: desc},
				{Field: "seq", Desc: desc},
			},
			PostProject: w13Proj("event_time", "seq", "payload"),
			Offset:      2,
			Limit:       12,
		})
	}

	// 5. Single-column dictionary-only ORDER BY dictCol LIMIT K (ZeroCopyGranules + part LUT cache + precomputedCands).
	for _, desc := range []bool{true, false} {
		for _, nullsLast := range []bool{false, true} {
			assertParity(fmt.Sprintf("DictStringTopK_opt_time_desc=%v_nullsLast=%v", desc, nullsLast), QueryPlan{
				OrderBy:     []OrderBySpec{{Field: "opt_time", Desc: desc, NullsLast: nullsLast}},
				PostProject: w13Proj("opt_time"),
				Offset:      5,
				Limit:       25,
			})
		}
		assertParity(fmt.Sprintf("DictStringTopK_url_like_desc=%v", desc), QueryPlan{
			Filter:      Like(Field("url"), "%google%"),
			OrderBy:     []OrderBySpec{{Field: "url", Desc: desc}},
			PostProject: w13Proj("url"),
			Offset:      2,
			Limit:       15,
		})
	}
}

func TestW13DictStringTopKMongoNullsAcrossGranulesAndHeapCoalesce(t *testing.T) {
	// 1. Regression test for Codex P2 / CodeRabbit Major:
	// Under NullSemanticsMongo, a nullable string part whose first granule has
	// no NULLs (all "excluded") and whose second granule has NULLs must not
	// reuse the cached impossible/fast LUT on the nullable granule; NULL != "excluded"
	// must evaluate true under Mongo semantics.
	ctx := context.Background()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanup() }()
	mgr := collections.NewCollectionManager(d)

	cols := []collections.ColumnStoreColumn{
		{Name: "s", Path: "s", ValueType: collections.ColumnStoreValueString, Dictionary: true, Nullable: true, Owner: collections.TypedStorageOwnerColumnPart},
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "w13_mongo_row"}); err != nil {
		t.Fatalf("CreateCollection row: %v", err)
	}
	rowCol, err := mgr.OpenCollection("w13_mongo_row")
	if err != nil {
		t.Fatalf("OpenCollection row: %v", err)
	}
	colOpts, err := collections.NewColumnCollectionOptions(collections.EnginePresetConfig{
		DocumentFormat:      collections.DocumentFormatJSON,
		Columns:             cols,
		RetainedPayload:     collections.ColumnRetainedPayloadNonColumn,
		ProfileSupport:      collections.ColumnStoreProfileBenchmarkRelaxed,
		OmitPrimaryKeyIndex: true,
	})
	if err != nil {
		t.Fatalf("NewColumnCollectionOptions: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "w13_mongo_col", Options: colOpts}); err != nil {
		t.Fatalf("CreateCollection col: %v", err)
	}
	colCol, err := mgr.OpenCollection("w13_mongo_col")
	if err != nil {
		t.Fatalf("OpenCollection col: %v", err)
	}

	// Single part spanning 2 granules (8192 + 128 rows):
	// granule 0: all "excluded" (Valid == nil, Missing == nil)
	// granule 1: NULL rows (Valid != nil)
	const totalRows = 8192 + 128
	ids := make([][]byte, totalRows)
	docs := make([][]byte, totalRows)
	docExcluded, _ := json.Marshal(map[string]any{"s": "excluded"})
	docNull, _ := json.Marshal(map[string]any{"s": nil})
	for i := 0; i < totalRows; i++ {
		ids[i] = []byte(fmt.Sprintf("r%06d", i))
		if i < 8192 {
			docs[i] = docExcluded
		} else {
			docs[i] = docNull
		}
	}
	if _, err := rowCol.InsertBatch(ids, docs); err != nil {
		t.Fatalf("rowCol.InsertBatch: %v", err)
	}
	if _, err := colCol.InsertBatch(ids, docs); err != nil {
		t.Fatalf("colCol.InsertBatch: %v", err)
	}

	plan := QueryPlan{
		Filter:      Neq(Field("s"), Lit(StringValue("excluded"))),
		OrderBy:     []OrderBySpec{{Field: "s", Desc: false}},
		PostProject: w13Proj("s"),
		Limit:       5,
	}
	opts := QueryOptions{
		Workers:                  1,
		OmitRowID:                true,
		SkipOrderByDocIDTieBreak: true,
		NullSemantics:            NullSemanticsMongo,
	}
	// Run twice so the second run exercises warm ZeroCopyGranules cache.
	for run := 0; run < 2; run++ {
		rowRes, _, err := w8bExec(ctx, rowCol, mgr, plan, opts)
		if err != nil {
			t.Fatalf("run %d row exec: %v", run, err)
		}
		colRes, _, err := w8bExec(ctx, colCol, mgr, plan, opts)
		if err != nil {
			t.Fatalf("run %d col exec: %v", run, err)
		}
		if len(colRes.Rows) != 5 || len(rowRes.Rows) != 5 {
			t.Fatalf("run %d expected 5 NULL rows under NullSemanticsMongo, got col=%d row=%d", run, len(colRes.Rows), len(rowRes.Rows))
		}
		for i := range rowRes.Rows {
			if colRes.Rows[i].Values[0].Kind != KindNull {
				t.Fatalf("run %d row[%d]: got kind=%v want KindNull", run, i, colRes.Rows[i].Values[0].Kind)
			}
		}
	}

	// 2. Regression test for CodeRabbit Minor: repeated values across granules
	// coalesce into a single dictStringTopKHeap entry without double-charging memory.
	h := &dictStringTopKHeap{limit: 16384, desc: false}
	var totalMem, peakMem atomic.Int64
	val256 := strings.Repeat("a", 256)
	const tightBudget = 500 // 1 entry = 256+48 = 304 bytes fits; 2 entries = 608 bytes would fail.
	if _, _, err := h.push(val256, 8192, tightBudget, &totalMem, &peakMem); err != nil {
		t.Fatalf("first push failed unexpectedly: %v", err)
	}
	if _, _, err := h.push(val256, 8192, tightBudget, &totalMem, &peakMem); err != nil {
		t.Fatalf("second push of identical value failed under tight budget: %v", err)
	}
	if len(h.entries) != 1 || h.entries[0].count != 16384 || h.totalCount != 16384 {
		t.Fatalf("expected coalesced single entry count=16384, got len=%d total=%d", len(h.entries), h.totalCount)
	}

	// 3. Regression test for Codex P2 (4920845102): large-K indexed coalescing
	// maintains exact valIdx invariants across push/siftUp/popRoot/siftDown in O(K log K).
	hBig := &dictStringTopKHeap{limit: 4000, desc: false}
	var bigMem, bigPeak atomic.Int64
	for i := 5000; i >= 1; i-- {
		s := fmt.Sprintf("k%06d", i)
		if _, _, err := hBig.push(s, 1, 64<<20, &bigMem, &bigPeak); err != nil {
			t.Fatalf("large-K push %d: %v", i, err)
		}
	}
	if hBig.valIdx == nil {
		t.Fatalf("expected valIdx map to activate for large-K heap (len=%d)", len(hBig.entries))
	}
	// Push duplicates of retained keys and verify coalescing + eviction + valIdx consistency.
	for i := 1; i <= 100; i++ {
		s := fmt.Sprintf("k%06d", i)
		if _, _, err := hBig.push(s, 2, 64<<20, &bigMem, &bigPeak); err != nil {
			t.Fatalf("large-K duplicate push %d: %v", i, err)
		}
	}
	if len(hBig.valIdx) != len(hBig.entries) {
		t.Fatalf("valIdx len=%d != entries len=%d", len(hBig.valIdx), len(hBig.entries))
	}
	for idx, e := range hBig.entries {
		if gotIdx, ok := hBig.valIdx[e.val]; !ok || gotIdx != idx {
			t.Fatalf("valIdx[%q]=%d (ok=%v), want %d", e.val, gotIdx, ok, idx)
		}
	}
	if hBig.totalCount < 4000 {
		t.Fatalf("expected totalCount >= 4000, got %d", hBig.totalCount)
	}
}

func BenchmarkW13DictSearchHighDensity(b *testing.B) {
	const dictSize = 40000
	arena, offsets, dictBytes := buildClickBenchURLDict(dictSize)
	lut := make([]uint8, dictSize)

	// High-density single-byte needle ('/') and medium-density ('http').
	for _, tc := range []struct {
		name   string
		needle []byte
	}{
		{"SingleByte_Slash", []byte("/")},
		{"HighDensity_http", []byte("http")},
		{"MediumDensity_search", []byte("search")},
		{"LowDensity_google", []byte("google")},
	} {
		b.Run("PerEntry/"+tc.name, func(b *testing.B) {
			b.SetBytes(int64(len(arena)))
			for i := 0; i < b.N; i++ {
				for code, e := range dictBytes {
					if bytes.Contains(e, tc.needle) {
						lut[code] = 1
					} else {
						lut[code] = 0
					}
				}
			}
		})
		b.Run("ContiguousSIMD/"+tc.name, func(b *testing.B) {
			b.SetBytes(int64(len(arena)))
			for i := 0; i < b.N; i++ {
				evalDictContainsContiguous(arena, offsets, tc.needle, false, nil, lut)
			}
		})
	}
}

func BenchmarkW13ColumnarLateTopNAndDictTopK(b *testing.B) {
	ctx := context.Background()
	fx := buildW8BMultiGranuleFixture(b, 6, 32768, false)
	defer fx.cleanup()

	opts := QueryOptions{
		Workers:                  4,
		OmitRowID:                true,
		SkipOrderByDocIDTieBreak: true,
	}

	plans := []struct {
		name string
		plan QueryPlan
	}{
		{
			name: "LateTopN_Filtered_Int64_DESC_Limit10",
			plan: QueryPlan{
				Filter: And(
					Neq(Field("region"), Lit(Int64Value(999))),
					Like(Field("url"), "%google%"),
				),
				OrderBy:     []OrderBySpec{{Field: "seq", Desc: true}},
				PostProject: w13Proj("seq", "url", "payload"),
				Limit:       10,
			},
		},
		{
			name: "LateTopN_Unfiltered_Int64_DESC_Limit10",
			plan: QueryPlan{
				OrderBy:     []OrderBySpec{{Field: "seq", Desc: true}},
				PostProject: w13Proj("seq", "url", "payload"),
				Limit:       10,
			},
		},
		{
			name: "LateTopN_Filtered_DictStr_DESC_Limit10",
			plan: QueryPlan{
				Filter:      Like(Field("url"), "%google%"),
				OrderBy:     []OrderBySpec{{Field: "event_time", Desc: true}},
				PostProject: w13Proj("event_time", "url", "payload"),
				Limit:       10,
			},
		},
		{
			name: "DictStringTopK_Filtered_DESC_Limit10",
			plan: QueryPlan{
				Filter:      Like(Field("url"), "%google%"),
				OrderBy:     []OrderBySpec{{Field: "url", Desc: true}},
				PostProject: w13Proj("url"),
				Limit:       10,
			},
		},
	}

	for _, tc := range plans {
		cp, err := Compile(fx.colCol, fx.mgr, tc.plan, opts)
		if err != nil {
			b.Fatalf("Compile(%s): %v", tc.name, err)
		}
		// Warm block cache.
		if _, err := cp.Execute(ctx); err != nil {
			b.Fatalf("Warm(%s): %v", tc.name, err)
		}
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				res, err := cp.Execute(ctx)
				if err != nil || len(res.Rows) == 0 {
					b.Fatalf("%s: err=%v rows=%d", tc.name, err, len(res.Rows))
				}
			}
		})
	}
}
