package query

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"reflect"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

func buildW15TestDictArena(entries []string) ([]byte, []uint32) {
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

func TestW15BuildPreFilterSpec_CheapPredFirst(t *testing.T) {
	compileFilter := func(t *testing.T, scanCols []string, expr *Expr) (*CompiledExpr, []columnarFastPred) {
		t.Helper()
		slots := make(map[string]int, len(scanCols))
		for i, c := range scanCols {
			slots[c] = i
		}
		ce, err := CompileExpr(expr, func(p string) int { return slots[p] }, nil)
		if err != nil {
			t.Fatalf("CompileExpr: %v", err)
		}
		fp, ok := compileColumnarFastFilter(ce)
		if !ok {
			t.Fatalf("compileColumnarFastFilter returned false")
		}
		return ce, fp
	}

	lazyDictLikeForceDisable.Store(false)
	columnarPreFilterForceDisable.Store(false)

	// 1. Q21 shape: scanCols=[SearchPhrase, URL], WHERE URL LIKE '%google%' AND SearchPhrase <> ''.
	// Lazy-enabled PREWHERE puts cheap pred (SearchPhrase <> '') in PreFilterColumns so URL is treated
	// as payload and skipped on granules with 0 non-empty SearchPhrase rows, while non-lazy callers
	// (buildColumnarPreFilterSpec) remain unchanged.
	q21Cols := []string{"SearchPhrase", "URL"}
	q21Expr := And(Like(Field("URL"), "%google%"), Neq(Field("SearchPhrase"), Lit(StringValue(""))))
	ce, fp := compileFilter(t, q21Cols, q21Expr)
	if nonLazyPF := buildColumnarPreFilterSpec(q21Cols, ce, fp, NullSemanticsSQL, 4, false); nonLazyPF != nil {
		t.Fatalf("Q21 non-lazy buildColumnarPreFilterSpec = %+v, want nil", nonLazyPF)
	}
	pf := buildColumnarPreFilterSpecWithLazyLike(q21Cols, ce, fp, NullSemanticsSQL, 4, false)
	if pf == nil {
		t.Fatalf("Q21: expected non-nil preFilterSpec when cheap pred separates from LIKE col")
	}
	if !reflect.DeepEqual(pf.preCols, []string{"SearchPhrase"}) {
		t.Fatalf("Q21 preCols = %v, want [SearchPhrase]", pf.preCols)
	}
	if len(pf.prePreds) != 1 || len(pf.fullPreds) != 2 {
		t.Fatalf("Q21 prePreds=%d fullPreds=%d, want 1 and 2", len(pf.prePreds), len(pf.fullPreds))
	}

	// 2. Q22 shape: scanCols=[SearchPhrase, URL, Title], WHERE Title LIKE '%Google%' AND URL NOT LIKE '%.google.%' AND SearchPhrase <> ''.
	q22Cols := []string{"SearchPhrase", "URL", "Title"}
	q22Expr := And(
		And(
			Like(Field("Title"), "%Google%"),
			&Expr{Kind: ExprLike, Child: Field("URL"), Pattern: "%.google.%", Negated: true},
		),
		Neq(Field("SearchPhrase"), Lit(StringValue(""))),
	)
	ce, fp = compileFilter(t, q22Cols, q22Expr)
	pf = buildColumnarPreFilterSpecWithLazyLike(q22Cols, ce, fp, NullSemanticsSQL, 4, false)
	if pf == nil {
		t.Fatalf("Q22: expected non-nil preFilterSpec")
	}
	if !reflect.DeepEqual(pf.preCols, []string{"SearchPhrase"}) {
		t.Fatalf("Q22 preCols = %v, want [SearchPhrase]", pf.preCols)
	}
	if len(pf.prePreds) != 1 || len(pf.fullPreds) != 3 {
		t.Fatalf("Q22 prePreds=%d fullPreds=%d, want 1 and 3", len(pf.prePreds), len(pf.fullPreds))
	}

	// 2b. Non-lazy callers (e.g. LateTopN / row scan with payload col) keep all filter predicates in prePreds.
	topNCols := []string{"SearchPhrase", "URL", "Payload"}
	ce, fp = compileFilter(t, topNCols, q21Expr)
	nonLazyTopN := buildColumnarPreFilterSpec(topNCols, ce, fp, NullSemanticsSQL, 4, true)
	if nonLazyTopN == nil || len(nonLazyTopN.prePreds) != 2 || !reflect.DeepEqual(nonLazyTopN.preCols, []string{"SearchPhrase", "URL"}) {
		t.Fatalf("non-lazy TopN preFilterSpec = %+v, want preCols=[SearchPhrase URL] prePreds=2", nonLazyTopN)
	}

	// 3. Only LIKE (no cheap pred): keeps URL in preCols as before.
	onlyLikeExpr := Like(Field("URL"), "%google%")
	ce, fp = compileFilter(t, q21Cols, onlyLikeExpr)
	pf = buildColumnarPreFilterSpecWithLazyLike(q21Cols, ce, fp, NullSemanticsSQL, 4, false)
	if pf == nil || !reflect.DeepEqual(pf.preCols, []string{"URL"}) {
		t.Fatalf("OnlyLike preCols = %v, want [URL]", pf)
	}

	// 4. Only cheap preds: keeps all cheap cols in preCols as before.
	cheapOnlyCols := []string{"CounterID", "SearchPhrase", "URL"}
	cheapOnlyExpr := And(Eq(Field("CounterID"), Lit(Int64Value(62))), Neq(Field("SearchPhrase"), Lit(StringValue(""))))
	ce, fp = compileFilter(t, cheapOnlyCols, cheapOnlyExpr)
	pf = buildColumnarPreFilterSpecWithLazyLike(cheapOnlyCols, ce, fp, NullSemanticsSQL, 4, false)
	if pf == nil || !reflect.DeepEqual(pf.preCols, []string{"CounterID", "SearchPhrase"}) {
		t.Fatalf("CheapOnly preCols = %v, want [CounterID SearchPhrase]", pf)
	}
}

func TestW15LazyDictLike_UnitAndTransitions(t *testing.T) {
	const dictLen = 4096 // >= lazyDictLikeMinDictLen (2048)

	urlEntries := make([]string, dictLen)
	for i := 0; i < dictLen; i++ {
		if i%17 == 0 {
			urlEntries[i] = fmt.Sprintf("https://www.google.com/search?q=%d", i)
		} else {
			urlEntries[i] = fmt.Sprintf("https://cdn.example.org/asset/%d", i)
		}
	}
	urlArena, urlOffs := buildW15TestDictArena(urlEntries)
	spEntries := []string{"", "alpha", "beta", "gamma"}
	spArena, spOffs := buildW15TestDictArena(spEntries)

	slots := map[string]int{"SearchPhrase": 0, "URL": 1}
	filterExpr := And(Like(Field("URL"), "%google%"), Neq(Field("SearchPhrase"), Lit(StringValue(""))))
	ce, err := CompileExpr(filterExpr, func(p string) int { return slots[p] }, nil)
	if err != nil {
		t.Fatalf("CompileExpr: %v", err)
	}
	fastPreds, ok := compileColumnarFastFilter(ce)
	if !ok {
		t.Fatalf("compileColumnarFastFilter returned false")
	}

	var cache columnarLazyDictLikeCache
	defer cache.release()

	// Granule 0 of part (Gen=1, PartID=10, PartIdx=0): 100 rows, only 10 survive SearchPhrase <> '',
	// touching only 5 distinct URL codes (each repeated twice).
	spCodes0 := make([]int64, 100)
	urlCodes0 := make([]int64, 100)
	for r := 0; r < 100; r++ {
		if r < 10 {
			spCodes0[r] = 1
			urlCodes0[r] = int64((r % 5) * 17) // codes 0, 17, 34, 51, 68 (all match '%google%')
		} else {
			spCodes0[r] = 0
			urlCodes0[r] = int64(100 + r) // never touched!
		}
	}
	b0 := &collections.ProjectedColumnBatch{
		Rows:       100,
		PartIdx:    0,
		Generation: 1,
		PartID:     10,
		Columns: []collections.ProjectedColumnSlice{
			{Name: "SearchPhrase", Kind: collections.ProjectedColumnString, DictArena: spArena, DictOffsets: spOffs, DictCodes: spCodes0},
			{Name: "URL", Kind: collections.ProjectedColumnString, DictArena: urlArena, DictOffsets: urlOffs, DictCodes: urlCodes0},
		},
	}

	beforeLazy := lazyDictLikeLazyHits.Load()
	beforeCodes := lazyDictLikeCodesTested.Load()
	got0, ok := cache.evalFilter(b0, fastPreds, nil, NullSemanticsSQL)
	if !ok {
		t.Fatalf("granule 0 evalFilter failed")
	}
	want0, ok := evalColumnarDictFilterMask(b0, fastPreds, nil, nil, NullSemanticsSQL)
	if !ok || !reflect.DeepEqual(got0, want0) {
		t.Fatalf("granule 0 mismatch: got=%v want=%v", got0, want0)
	}
	if lazyDictLikeLazyHits.Load() != beforeLazy+1 {
		t.Fatalf("granule 0 expected lazy hit")
	}
	if tested := lazyDictLikeCodesTested.Load() - beforeCodes; tested != 5 {
		t.Fatalf("granule 0 expected exactly 5 distinct codes tested, got %d", tested)
	}

	// Granule 1 of SAME part: repeats the same 5 URL codes + 3 new codes (non-matching).
	// Previously tested 5 codes MUST be served from the 3-state LUT with 0 re-evaluation!
	spCodes1 := make([]int64, 16)
	urlCodes1 := make([]int64, 16)
	for r := 0; r < 16; r++ {
		spCodes1[r] = 2
		if r < 10 {
			urlCodes1[r] = int64((r % 5) * 17) // cached true
		} else {
			urlCodes1[r] = int64(200 + (r % 3)) // 3 new non-matching codes (200, 201, 202)
		}
	}
	b1 := &collections.ProjectedColumnBatch{
		Rows:       16,
		PartIdx:    0,
		Generation: 1,
		PartID:     10,
		Columns: []collections.ProjectedColumnSlice{
			{Name: "SearchPhrase", Kind: collections.ProjectedColumnString, DictArena: spArena, DictOffsets: spOffs, DictCodes: spCodes1},
			{Name: "URL", Kind: collections.ProjectedColumnString, DictArena: urlArena, DictOffsets: urlOffs, DictCodes: urlCodes1},
		},
	}
	beforeCodes = lazyDictLikeCodesTested.Load()
	got1, ok := cache.evalFilter(b1, fastPreds, nil, NullSemanticsSQL)
	if !ok {
		t.Fatalf("granule 1 evalFilter failed")
	}
	want1, _ := evalColumnarDictFilterMask(b1, fastPreds, nil, nil, NullSemanticsSQL)
	if !reflect.DeepEqual(got1, want1) {
		t.Fatalf("granule 1 mismatch: got=%v want=%v", got1, want1)
	}
	if tested := lazyDictLikeCodesTested.Load() - beforeCodes; tested != 3 {
		t.Fatalf("granule 1 expected exactly 3 newly tested codes (5 cached), got %d", tested)
	}

	// Granule 2 of SAME part with high selectivity (len(matched)*4 >= dictLen -> 1500*4 >= 4096):
	// MUST seamlessly promote to eager full-dict LUT!
	spCodes2 := make([]int64, 1500)
	urlCodes2 := make([]int64, 1500)
	for r := 0; r < 1500; r++ {
		spCodes2[r] = 1
		urlCodes2[r] = int64(r)
	}
	b2 := &collections.ProjectedColumnBatch{
		Rows:       1500,
		PartIdx:    0,
		Generation: 1,
		PartID:     10,
		Columns: []collections.ProjectedColumnSlice{
			{Name: "SearchPhrase", Kind: collections.ProjectedColumnString, DictArena: spArena, DictOffsets: spOffs, DictCodes: spCodes2},
			{Name: "URL", Kind: collections.ProjectedColumnString, DictArena: urlArena, DictOffsets: urlOffs, DictCodes: urlCodes2},
		},
	}
	beforeEager := lazyDictLikeEagerFallbacks.Load()
	got2, ok := cache.evalFilter(b2, fastPreds, nil, NullSemanticsSQL)
	if !ok {
		t.Fatalf("granule 2 evalFilter failed")
	}
	want2, _ := evalColumnarDictFilterMask(b2, fastPreds, nil, nil, NullSemanticsSQL)
	if !reflect.DeepEqual(got2, want2) {
		t.Fatalf("granule 2 eager-fallback mismatch: got=%d want=%d", len(got2), len(want2))
	}
	if lazyDictLikeEagerFallbacks.Load() <= beforeEager {
		t.Fatalf("granule 2 expected eager fallback promotion")
	}

	// Granule 3 of DIFFERENT part (PartID=11) with inverted dictionary at code 0:
	// MUST clear 3-state LUT so stale verdicts from PartID=10 never leak!
	urlEntriesNew := append([]string(nil), urlEntries...)
	urlEntriesNew[0] = "https://no-match.example.org/"
	urlEntriesNew[1] = "https://www.google.com/new-match"
	urlArenaNew, urlOffsNew := buildW15TestDictArena(urlEntriesNew)
	b3 := &collections.ProjectedColumnBatch{
		Rows:       2,
		PartIdx:    0,
		Generation: 1,
		PartID:     11,
		Columns: []collections.ProjectedColumnSlice{
			{Name: "SearchPhrase", Kind: collections.ProjectedColumnString, DictArena: spArena, DictOffsets: spOffs, DictCodes: []int64{1, 1}},
			{Name: "URL", Kind: collections.ProjectedColumnString, DictArena: urlArenaNew, DictOffsets: urlOffsNew, DictCodes: []int64{0, 1}},
		},
	}
	got3, ok := cache.evalFilter(b3, fastPreds, nil, NullSemanticsSQL)
	if !ok || !reflect.DeepEqual(got3, []int{1}) {
		t.Fatalf("part change mismatch: got=%v want=[1]", got3)
	}

	// Uncacheable batch (Generation=0, PartID=0) with NULLs, Missing, Visible, and Dict ([]string) fallback.
	bUncache := &collections.ProjectedColumnBatch{
		Rows:    6,
		Visible: []bool{true, false, true, true, true, true},
		Columns: []collections.ProjectedColumnSlice{
			{
				Name:      "SearchPhrase",
				Kind:      collections.ProjectedColumnString,
				Dict:      spEntries,
				DictCodes: []int64{1, 1, 1, 1, 1, 1},
				Valid:     []bool{true, true, false, true, true, true},
			},
			{
				Name:      "URL",
				Kind:      collections.ProjectedColumnString,
				Dict:      urlEntriesNew,
				DictCodes: []int64{1, 1, 1, 1, 1, 0},
				Valid:     []bool{true, true, true, false, true, true},
				Missing:   []bool{false, false, false, false, true, false},
			},
		},
	}
	gotU, ok := cache.evalFilter(bUncache, fastPreds, nil, NullSemanticsSQL)
	if !ok {
		t.Fatalf("uncacheable batch evalFilter failed")
	}
	wantU, _ := evalColumnarDictFilterMask(bUncache, fastPreds, nil, nil, NullSemanticsSQL)
	if !reflect.DeepEqual(gotU, wantU) || !reflect.DeepEqual(gotU, []int{0}) {
		t.Fatalf("uncacheable NULL/Missing/Visible mismatch: got=%v want=%v", gotU, wantU)
	}

	// Cumulative lazy evaluation threshold (> dictLen/2) upgrades seamlessly to eager.
	// Use a fresh part (PartID=12) and feed 4 granules of 600 distinct codes each (600*4 < 4096):
	// after 4 granules (2400 > 2048), the 5th granule must promote to eager.
	beforeEager = lazyDictLikeEagerFallbacks.Load()
	for g := 0; g < 5; g++ {
		spC := make([]int64, 600)
		uC := make([]int64, 600)
		for r := 0; r < 600; r++ {
			spC[r] = 1
			uC[r] = int64((g*600 + r) % dictLen)
		}
		bg := &collections.ProjectedColumnBatch{
			Rows:       600,
			PartIdx:    0,
			Generation: 1,
			PartID:     12,
			Columns: []collections.ProjectedColumnSlice{
				{Name: "SearchPhrase", Kind: collections.ProjectedColumnString, DictArena: spArena, DictOffsets: spOffs, DictCodes: spC},
				{Name: "URL", Kind: collections.ProjectedColumnString, DictArena: urlArena, DictOffsets: urlOffs, DictCodes: uC},
			},
		}
		gotG, ok := cache.evalFilter(bg, fastPreds, nil, NullSemanticsSQL)
		if !ok {
			t.Fatalf("cumulative granule %d failed", g)
		}
		wantG, _ := evalColumnarDictFilterMask(bg, fastPreds, nil, nil, NullSemanticsSQL)
		if !reflect.DeepEqual(gotG, wantG) {
			t.Fatalf("cumulative granule %d mismatch: got=%d want=%d", g, len(gotG), len(wantG))
		}
	}
	if lazyDictLikeEagerFallbacks.Load() <= beforeEager {
		t.Fatalf("expected cumulative > dictLen/2 threshold to promote to eager")
	}
}

type w15LazyLikeFixture struct {
	mgr     *collections.CollectionManager
	rowCol  *collections.Collection
	colCol  *collections.Collection
	cleanup func()
}

func openW15LazyLikeFixture(tb testing.TB, parts, rowsPerPart int, withNulls bool, deleteEvery int, highSelectivity bool) *w15LazyLikeFixture {
	tb.Helper()
	opts := treedb.OptionsFor(treedb.ProfileDurable, tb.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		tb.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	tb.Cleanup(func() {
		_ = mgr.Close()
		_ = cleanupDB()
	})

	rowColJSON := `{"document_format":"json"}`
	var rowOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(rowColJSON), &rowOpts); err != nil {
		tb.Fatalf("unmarshal row opts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "hits_w15_row", Options: rowOpts}); err != nil {
		tb.Fatalf("create row col: %v", err)
	}

	colJSON := `{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "CounterID", "path": "CounterID", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "SearchPhrase", "path": "SearchPhrase", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"},
				{"name": "URL", "path": "URL", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"},
				{"name": "Title", "path": "Title", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"}
			]
		}
	}`
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(colJSON), &colOpts); err != nil {
		tb.Fatalf("unmarshal col opts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "hits_w15_col", Options: colOpts}); err != nil {
		tb.Fatalf("create col: %v", err)
	}

	rowCol, err := mgr.OpenCollection("hits_w15_row")
	if err != nil {
		tb.Fatalf("open row col: %v", err)
	}
	colCol, err := mgr.OpenCollection("hits_w15_col")
	if err != nil {
		tb.Fatalf("open col: %v", err)
	}

	var deleteIDs [][]byte
	for p := 0; p < parts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		// Part 0 has 0 non-empty SearchPhrase rows when !highSelectivity so PREWHERE skips decoding URL/Title.
		zeroCheapPart := !highSelectivity && p == 0
		for i := 0; i < rowsPerPart; i++ {
			gid := p*rowsPerPart + i
			id := []byte(fmt.Sprintf("p%02d-r%06d", p, i))
			ids[i] = id
			if deleteEvery > 0 && gid%deleteEvery == 0 {
				deleteIDs = append(deleteIDs, id)
			}

			cid := int64(62)
			if i%5 != 0 {
				cid = int64(10 + (i % 7))
			}

			var sp string
			if !zeroCheapPart && (highSelectivity || i%12 == 0) {
				sp = fmt.Sprintf("phrase_%d", gid%40)
			}

			var url, title string
			switch {
			case i%19 == 0:
				url = fmt.Sprintf("https://www.google.com/search?q=%d&p=%d", gid, p)
				title = fmt.Sprintf("Google Search %d", gid)
			case i%23 == 0:
				url = fmt.Sprintf("https://news.example.org/article/%d", gid)
				title = fmt.Sprintf("About Google Cloud %d", gid)
			case i%29 == 0:
				url = fmt.Sprintf("https://search.yahoo.com/find/%d", gid)
				title = fmt.Sprintf("Yahoo Results %d", gid)
			default:
				url = fmt.Sprintf("https://cdn.example.net/static/page/%d/item.html", gid)
				title = fmt.Sprintf("Generic Document Title %d", gid)
			}

			if withNulls && i%37 == 0 {
				docs[i] = []byte(fmt.Sprintf(`{"CounterID":%d,"SearchPhrase":null,"URL":%q,"Title":%q}`, cid, url, title))
			} else if withNulls && i%41 == 0 {
				docs[i] = []byte(fmt.Sprintf(`{"CounterID":%d,"SearchPhrase":%q,"URL":null,"Title":%q}`, cid, sp, title))
			} else if withNulls && i%43 == 0 {
				docs[i] = []byte(fmt.Sprintf(`{"CounterID":%d,"SearchPhrase":%q,"URL":%q}`, cid, sp, url)) // Title missing
			} else if withNulls && i%47 == 0 {
				docs[i] = []byte(fmt.Sprintf(`{"SearchPhrase":%q,"URL":%q,"Title":%q}`, sp, url, title)) // CounterID missing
			} else {
				docs[i] = []byte(fmt.Sprintf(`{"CounterID":%d,"SearchPhrase":%q,"URL":%q,"Title":%q}`, cid, sp, url, title))
			}
		}
		if _, err := rowCol.InsertBatch(ids, docs); err != nil {
			tb.Fatalf("row InsertBatch: %v", err)
		}
		if _, err := colCol.InsertBatch(ids, docs); err != nil {
			tb.Fatalf("col InsertBatch: %v", err)
		}
		if err := colCol.Flush(); err != nil {
			tb.Fatalf("col Flush: %v", err)
		}
	}
	for _, id := range deleteIDs {
		if err := rowCol.Delete(id); err != nil {
			tb.Fatalf("row Delete: %v", err)
		}
		if err := colCol.Delete(id); err != nil {
			tb.Fatalf("col Delete: %v", err)
		}
	}

	return &w15LazyLikeFixture{
		mgr:     mgr,
		rowCol:  rowCol,
		colCol:  colCol,
		cleanup: func() {},
	}
}

func runW15LazyLikeParitySuite(t *testing.T, highSelectivity bool) {
	t.Helper()
	// 4 parts x 4096 rows = 16,384 rows with ~4096 unique URLs & Titles per part (> 2048 lazy threshold).
	fx := openW15LazyLikeFixture(t, 4, 4096, true, 53, highSelectivity)
	defer fx.cleanup()

	ctx := context.Background()
	opts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4, OmitRowID: true}

	cases := []struct {
		name           string
		plan           QueryPlan
		expectLazyHits bool
	}{
		{
			name: "Q21_URL_Like_And_SearchPhrase_Neq",
			plan: QueryPlan{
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
			},
			expectLazyHits: !highSelectivity,
		},
		{
			name: "Q22_Title_Like_And_URL_NotLike_And_SearchPhrase_Neq",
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
						{Name: "min_title", Op: AggMin, Expr: Field("Title")},
						{Name: "c", Op: AggCountStar},
					},
				},
				OrderBy: []OrderBySpec{
					{Field: "c", Desc: true},
					{Field: "SearchPhrase", Desc: false, NullsLast: true},
				},
				Limit: 10,
			},
			expectLazyHits: !highSelectivity,
		},
		{
			name: "MultiLike_OR_And_SearchPhrase_Neq",
			plan: QueryPlan{
				Filter: And(
					Or(Like(Field("URL"), "%google%"), Like(Field("URL"), "%yahoo%")),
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
			},
			expectLazyHits: !highSelectivity,
		},
		{
			name: "IntCheapPred_And_NotLike",
			plan: QueryPlan{
				Filter: And(
					Eq(Field("CounterID"), Lit(Int64Value(62))),
					&Expr{Kind: ExprLike, Child: Field("URL"), Pattern: "%.google.%", Negated: true},
				),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
					Aggs: []AggSpec{
						{Name: "max_url", Op: AggMax, Expr: Field("URL")},
						{Name: "c", Op: AggCountStar},
					},
				},
				OrderBy: []OrderBySpec{
					{Field: "c", Desc: true},
					{Field: "SearchPhrase", Desc: false, NullsLast: true},
				},
				Limit: 10,
			},
			expectLazyHits: false, // 20% int selectivity -> ~800/4096 rows per part, may use lazy or eager
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cpRow, err := Compile(fx.rowCol, fx.mgr, tc.plan, opts)
			if err != nil {
				t.Fatalf("compile row: %v", err)
			}
			wantRes, err := cpRow.Execute(ctx)
			if err != nil {
				t.Fatalf("exec row: %v", err)
			}

			// Eager baseline (lazyDictLikeForceDisable = true).
			lazyDictLikeForceDisable.Store(true)
			cpEager, err := Compile(fx.colCol, fx.mgr, tc.plan, opts)
			if err != nil {
				lazyDictLikeForceDisable.Store(false)
				t.Fatalf("compile eager: %v", err)
			}
			eagerRes, err := cpEager.Execute(ctx)
			lazyDictLikeForceDisable.Store(false)
			if err != nil {
				t.Fatalf("exec eager: %v", err)
			}

			// Lazy 3-state dict-LIKE path.
			beforeMK := multiKeyFastExecHits.Load()
			beforeLazy := lazyDictLikeLazyHits.Load()
			beforeEagerFB := lazyDictLikeEagerFallbacks.Load()
			beforeCodes := lazyDictLikeCodesTested.Load()

			cpLazy, err := Compile(fx.colCol, fx.mgr, tc.plan, opts)
			if err != nil {
				t.Fatalf("compile lazy: %v", err)
			}
			gotRes, err := cpLazy.Execute(ctx)
			if err != nil {
				t.Fatalf("exec lazy: %v", err)
			}

			if multiKeyFastExecHits.Load() <= beforeMK {
				t.Fatalf("%s: expected tryExecColumnarMultiKeyGroupBy hit", tc.name)
			}
			assertMKRowsParity(t, tc.name+" vs row", gotRes.Rows, wantRes.Rows)
			assertMKRowsParity(t, tc.name+" vs eager", gotRes.Rows, eagerRes.Rows)

			if tc.expectLazyHits {
				if lazyDictLikeLazyHits.Load() <= beforeLazy {
					t.Fatalf("%s: expected lazy 3-state dict-LIKE hits > 0", tc.name)
				}
				if eagerFB := lazyDictLikeEagerFallbacks.Load() - beforeEagerFB; eagerFB != 0 {
					t.Fatalf("%s: expected 0 eager LIKE fallbacks on low-selectivity fixture, got %d", tc.name, eagerFB)
				}
				// Verify we skipped the vast majority of the 3*4096 = 12,288 active-part dict entries.
				tested := lazyDictLikeCodesTested.Load() - beforeCodes
				if tested >= 4096 {
					t.Fatalf("%s: expected lazy mode to skip >66%% of dict entries, but tested %d", tc.name, tested)
				}
			}
			if highSelectivity && tc.name == "Q21_URL_Like_And_SearchPhrase_Neq" {
				if lazyDictLikeEagerFallbacks.Load() <= beforeEagerFB {
					t.Fatalf("%s: expected high-selectivity query to fall back to eager mode", tc.name)
				}
			}
		})
	}
}

func TestW15LazyDictLike_EndToEndParity(t *testing.T) {
	t.Run("LowSelectivity_LazyPath", func(t *testing.T) {
		runW15LazyLikeParitySuite(t, false)
	})
	t.Run("HighSelectivity_EagerFallback", func(t *testing.T) {
		runW15LazyLikeParitySuite(t, true)
	})
	t.Run("BlockCacheDisabled_Subprocess", func(t *testing.T) {
		cmd := exec.Command(os.Args[0], "-test.run=^TestW15LazyDictLike_BlockCacheDisabledSubprocess$")
		cmd.Env = append(os.Environ(), "TREEDB_COLUMN_BLOCK_CACHE_MB=0", "TREEDB_W15_RUN_SUBPROCESS=1")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("block-cache-disabled subprocess failed: %v\n%s", err, string(out))
		}
	})
}

func TestW15LazyDictLike_BlockCacheDisabledSubprocess(t *testing.T) {
	if os.Getenv("TREEDB_W15_RUN_SUBPROCESS") != "1" {
		t.Skip("helper subprocess test invoked by TestW15LazyDictLike_EndToEndParity")
	}
	runW15LazyLikeParitySuite(t, false)
	runW15LazyLikeParitySuite(t, true)
}

func openW15RealisticQ21Q22BenchCol(b *testing.B, parts, rowsPerPart int) (*collections.CollectionManager, *collections.Collection, func()) {
	b.Helper()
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
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "hits_w15_bench", Options: colOpts}); err != nil {
		b.Fatalf("create col: %v", err)
	}
	col, err := mgr.OpenCollection("hits_w15_bench")
	if err != nil {
		b.Fatalf("open col: %v", err)
	}

	// Realistic ClickBench Q21/Q22 distribution:
	//   - ~8% SearchPhrase <> '' selectivity (92% empty string)
	//   - ~100k unique URL and Title strings per part (~80-110 byte URLs/Titles)
	//   - ~0.5% URL LIKE '%google%' and ~0.4% Title LIKE '%Google%'
	for p := 0; p < parts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			gid := p*rowsPerPart + i
			ids[i] = []byte(fmt.Sprintf("p%02d-r%06d", p, i))
			var sp string
			if i%25 < 2 { // 8% non-empty SearchPhrase
				sp = fmt.Sprintf("clickbench search phrase %d", gid%500)
			}
			var url, title string
			switch {
			case i%200 == 0:
				url = fmt.Sprintf("https://www.google.com/search?q=analytics+benchmark+query+%d&page=%d&utm_source=web", gid, p)
				title = fmt.Sprintf("Google Search Results - Analytics Benchmark Query Page %d Part %d", gid, p)
			case i%250 == 1:
				url = fmt.Sprintf("https://news.example.org/technology/cloud/story/%d/full-article-view?ref=home", gid)
				title = fmt.Sprintf("Breaking News About Google Cloud Infrastructure Update %d", gid)
			default:
				url = fmt.Sprintf("https://cdn.example.net/static/catalog/product/category-%d/item-%d/details.html?v=2026", i%97, gid)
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
	return mgr, col, func() {}
}

func BenchmarkW15LazyDictLike_Q21_Q22(b *testing.B) {
	// 4 parts x 100,000 rows = 400k rows with 100k-entry URL/Title dictionaries per part
	// and 8% SearchPhrase <> '' selectivity.
	mgr, col, cleanup := openW15RealisticQ21Q22BenchCol(b, 4, 100_000)
	defer cleanup()

	ctx := context.Background()
	opts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4, OmitRowID: true}

	q21Plan := QueryPlan{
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

	q22Plan := QueryPlan{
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
				{Name: "min_title", Op: AggMin, Expr: Field("Title")},
				{Name: "c", Op: AggCountStar},
			},
		},
		OrderBy: []OrderBySpec{
			{Field: "c", Desc: true},
			{Field: "SearchPhrase", Desc: false, NullsLast: true},
		},
		Limit: 10,
	}

	runBench := func(b *testing.B, plan QueryPlan, disableLazy bool) {
		lazyDictLikeForceDisable.Store(disableLazy)
		defer lazyDictLikeForceDisable.Store(false)
		cp, err := Compile(col, mgr, plan, opts)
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

	b.Run("Q21/Before_EagerDictLike", func(b *testing.B) { runBench(b, q21Plan, true) })
	b.Run("Q21/After_Lazy3StateDictLike", func(b *testing.B) { runBench(b, q21Plan, false) })
	b.Run("Q22/Before_EagerDictLike", func(b *testing.B) { runBench(b, q22Plan, true) })
	b.Run("Q22/After_Lazy3StateDictLike", func(b *testing.B) { runBench(b, q22Plan, false) })
}
