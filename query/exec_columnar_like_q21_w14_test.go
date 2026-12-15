package query

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

// ============================================================================
// Part 1: Zero-Waste evalDictContainsContiguous / evalDictMultiLikeContiguous
//         & dictCodeForOffsetFrom Linear+Gallop Exactness Tests
// ============================================================================

func TestW14DictSearchReturnHitsAndZeroWasteSkip(t *testing.T) {
	entries := []string{
		"",
		"",
		"https://example.com/abgoog",
		"le_boundary_straddle_only",
		"https://www.google.com/search?q=one",
		"https://www.google.com/search?q=two",
		"https://www.google.com/maps/three",
		"https://www.google.com/news/four",
		"https://www.google.com/mail/five",
		"https://yandex.ru/search/?text=treedb",
		"https://bing.com/search?q=go",
		"a",
		"",
		"zzzz/tail/a",
		"",
	}
	arena, offsets, dictBytes := buildTestDictArena(entries)
	n := len(entries)

	// 1. 0-hit positive search MUST return 0 AND leave a pre-dirtied LUT untouched
	//    (proving zero-waste skip of clear(lut[:nCodes])).
	for _, needle := range []string{"nonexistent_needle", "Q", "abgoogle_straddle"} {
		nb := []byte(needle)
		lut := make([]uint8, n)
		for i := range lut {
			lut[i] = 0xAA
		}
		hits := evalDictContainsContiguous(arena, offsets, nb, false, nil, lut)
		if hits != 0 {
			t.Fatalf("needle=%q: got hits=%d, want 0", needle, hits)
		}
		for i, v := range lut {
			if v != 0xAA {
				t.Fatalf("needle=%q: expected 0-hit !negated to skip clear, but lut[%d]=0x%02x", needle, i, v)
			}
		}
	}

	// 2. 0-hit positive with verifyFn rejecting all prefilter candidates MUST return 0
	//    and leave a pre-dirtied LUT untouched.
	{
		lut := make([]uint8, n)
		for i := range lut {
			lut[i] = 0xCC
		}
		hits := evalDictContainsContiguous(arena, offsets, []byte("google"), false, func(entry []byte) bool {
			return bytes.Contains(entry, []byte("never_present"))
		}, lut)
		if hits != 0 {
			t.Fatalf("verifyFn all-reject: got hits=%d, want 0", hits)
		}
		for i, v := range lut {
			if v != 0xCC {
				t.Fatalf("verifyFn all-reject: expected lazy clear skipped, but lut[%d]=0x%02x", i, v)
			}
		}
	}

	// 3. Exact returned hits AND LUT bits across positive/negated, single-byte/multi-byte,
	//    empty needle, all-hit, partial-hit, and dirty initial LUT buffers.
	needles := []string{"", "a", "z", "Q", "google", "abgoogle", "https://", "nonexistent"}
	for _, needle := range needles {
		nb := []byte(needle)
		for _, neg := range []bool{false, true} {
			lut := make([]uint8, n)
			for i := range lut {
				lut[i] = 0x55 // intentionally dirty
			}
			hits := evalDictContainsContiguous(arena, offsets, nb, neg, nil, lut)
			wantHits := 0
			for _, b := range dictBytes {
				m := bytes.Contains(b, nb)
				if neg {
					m = !m
				}
				if m {
					wantHits++
				}
			}
			if hits != wantHits {
				t.Fatalf("needle=%q neg=%v: hits=%d want=%d", needle, neg, hits, wantHits)
			}
			if hits > 0 {
				for i, b := range dictBytes {
					want := bytes.Contains(b, nb)
					if neg {
						want = !want
					}
					if (lut[i] != 0) != want {
						t.Fatalf("needle=%q neg=%v entry[%d]=%q: lut=%d want=%v", needle, neg, i, entries[i], lut[i], want)
					}
				}
			}
		}
	}

	// 4. Multi-segment LIKE with verifyFn (positive & negated, dirty LUT).
	for _, pat := range []string{"%https%google%search%", "%https%yandex%treedb%", "%google%never%"} {
		pb := []byte(pat)
		lit := extractLongestLikeLiteral(pb)
		for _, neg := range []bool{false, true} {
			lut := make([]uint8, n)
			for i := range lut {
				lut[i] = 0x77
			}
			hits := evalDictContainsContiguous(arena, offsets, lit, neg, func(b []byte) bool {
				return matchSQLLike(b, pb, false)
			}, lut)
			wantHits := 0
			for _, b := range dictBytes {
				m := matchSQLLike(b, pb, false)
				if neg {
					m = !m
				}
				if m {
					wantHits++
				}
			}
			if hits != wantHits {
				t.Fatalf("pat=%q neg=%v: hits=%d want=%d", pat, neg, hits, wantHits)
			}
			if hits > 0 {
				for i, b := range dictBytes {
					want := matchSQLLike(b, pb, false)
					if neg {
						want = !want
					}
					if (lut[i] != 0) != want {
						t.Fatalf("pat=%q neg=%v entry[%d]=%q: lut=%d want=%v", pat, neg, i, entries[i], lut[i], want)
					}
				}
			}
		}
	}

	// 5. evalDictMultiLikeContiguous: SIMD union (<=15 needles, including overlapping needles
	//    hitting the SAME entry — verifying exact deduplicated hit count!) and Aho-Corasick (>=16).
	multiSets := []struct {
		name    string
		needles [][]byte
	}{
		{
			name:    "simd_overlapping",
			needles: [][]byte{[]byte("google"), []byte("search"), []byte("www.google.com"), []byte("yandex")},
		},
		{
			name:    "simd_zero_hit",
			needles: [][]byte{[]byte("nope_1"), []byte("nope_2"), []byte("nope_3")},
		},
		{
			name:    "simd_with_empty",
			needles: [][]byte{[]byte("nope_1"), []byte("")},
		},
		{
			name: "ac_18_needles",
			needles: [][]byte{
				[]byte("google"), []byte("yandex"), []byte("bing"), []byte("maps"),
				[]byte("news"), []byte("mail"), []byte("search"), []byte("n01"),
				[]byte("n02"), []byte("n03"), []byte("n04"), []byte("n05"),
				[]byte("n06"), []byte("n07"), []byte("n08"), []byte("n09"),
				[]byte("n10"), []byte("zzzz"),
			},
		},
	}
	for _, ms := range multiSets {
		ac := compileAhoCorasick(ms.needles)
		for _, neg := range []bool{false, true} {
			lut := make([]uint8, n)
			for i := range lut {
				lut[i] = 0xBB
			}
			hits := evalDictMultiLikeContiguous(arena, offsets, ms.needles, ac, neg, lut)
			wantHits := 0
			for _, b := range dictBytes {
				m := false
				for _, nd := range ms.needles {
					if bytes.Contains(b, nd) {
						m = true
						break
					}
				}
				if neg {
					m = !m
				}
				if m {
					wantHits++
				}
			}
			if hits != wantHits {
				t.Fatalf("multi %s neg=%v: hits=%d want=%d", ms.name, neg, hits, wantHits)
			}
			if ms.name == "simd_zero_hit" && !neg {
				for i, v := range lut {
					if v != 0xBB {
						t.Fatalf("multi simd_zero_hit !neg: expected clear skipped, lut[%d]=0x%02x", i, v)
					}
				}
			}
			if hits > 0 {
				for i, b := range dictBytes {
					want := false
					for _, nd := range ms.needles {
						if bytes.Contains(b, nd) {
							want = true
							break
						}
					}
					if neg {
						want = !want
					}
					if (lut[i] != 0) != want {
						t.Fatalf("multi %s neg=%v entry[%d]=%q: lut=%d want=%v", ms.name, neg, i, entries[i], lut[i], want)
					}
				}
			}
		}
	}

	// 6. Exhaustive dictCodeForOffsetFrom parity across every byte offset & minCode
	//    (verifies 4-step linear probe + galloping + binary search).
	for code := 0; code < n; code++ {
		for pos := offsets[code]; pos < offsets[code+1]; pos++ {
			for minCode := 0; minCode <= code; minCode++ {
				if got := dictCodeForOffsetFrom(offsets, minCode, pos); got != code {
					t.Fatalf("dictCodeForOffsetFrom(min=%d, pos=%d)=%d want %d", minCode, pos, got, code)
				}
			}
		}
	}
}

func TestW14BuildDictPredLUT_DirtyScratchReuseAcrossParts(t *testing.T) {
	// Part 0 has matches, Part 1 has 0 matches (must NOT read stale scratch), Part 2 has matches.
	a0, o0, _ := buildTestDictArena([]string{"https://a.test", "https://www.google.com/1", "https://b.test"})
	a1, o1, _ := buildTestDictArena([]string{"https://c.test", "https://d.test", "https://e.test"})
	a2, o2, _ := buildTestDictArena([]string{"https://www.google.com/2", "https://f.test", "https://www.google.com/3"})

	pred := columnarFastPred{
		slotIdx:    0,
		kind:       colPredDictLike,
		likeFast:   likeFastContains,
		likeNeedle: []byte("google"),
	}
	intPred := columnarFastPred{
		slotIdx: 1,
		kind:    colPredIntEq,
		intVal:  7,
	}

	var lutScratch []uint8
	mkBatch := func(arena []byte, offs []uint32, codes []int64, ints []int64) *collections.ProjectedColumnBatch {
		return &collections.ProjectedColumnBatch{
			Rows: len(codes),
			Columns: []collections.ProjectedColumnSlice{
				{
					Name:        "URL",
					Kind:        collections.ProjectedColumnString,
					DictArena:   arena,
					DictOffsets: offs,
					DictCodes:   codes,
				},
				{
					Name:   "RegionID",
					Kind:   collections.ProjectedColumnInt64,
					Int64s: ints,
				},
			},
		}
	}

	b0 := mkBatch(a0, o0, []int64{0, 1, 2, 1}, []int64{7, 7, 7, 9})
	rows0, ok := evalColumnarFastFilterMask(b0, []columnarFastPred{pred, intPred}, nil, &lutScratch, NullSemanticsSQL)
	if !ok || len(rows0) != 1 || rows0[0] != 1 {
		t.Fatalf("part0: ok=%v rows=%v want [1]", ok, rows0)
	}

	// Part 1: 0 matches for google; lutScratch currently has 1 at index 1!
	b1 := mkBatch(a1, o1, []int64{0, 1, 2, 1}, []int64{7, 7, 7, 7})
	rows1, ok := evalColumnarFastFilterMask(b1, []columnarFastPred{pred, intPred}, nil, &lutScratch, NullSemanticsSQL)
	if !ok || len(rows1) != 0 {
		t.Fatalf("part1 (0-hit with dirty scratch): ok=%v rows=%v want []", ok, rows1)
	}

	// Part 2: matches at codes 0 and 2.
	b2 := mkBatch(a2, o2, []int64{0, 1, 2, 0}, []int64{7, 7, 7, 8})
	rows2, ok := evalColumnarFastFilterMask(b2, []columnarFastPred{pred, intPred}, nil, &lutScratch, NullSemanticsSQL)
	if !ok || len(rows2) != 2 || rows2[0] != 0 || rows2[1] != 2 {
		t.Fatalf("part2: ok=%v rows=%v want [0 2]", ok, rows2)
	}
}

// ============================================================================
// Part 2: Q21 Path Verification + General String MIN/MAX Multi-Key Parity Tests
// ============================================================================

type w14Q21Fixture struct {
	mgr     *collections.CollectionManager
	rowCol  *collections.Collection
	colCol  *collections.Collection
	cleanup func()
}

func openW14Q21TwoColFixture(tb testing.TB, parts, rowsPerPart int, withNulls bool, deleteEvery int) *w14Q21Fixture {
	tb.Helper()
	opts := treedb.OptionsFor(treedb.ProfileDurable, tb.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		tb.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "q21_row",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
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
				{"name": "SearchPhrase", "path": "SearchPhrase", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"},
				{"name": "URL", "path": "URL", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"}
			]
		}
	}`
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(colJSON), &colOpts); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "q21_col", Options: colOpts}); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("create col col: %v", err)
	}
	rowCol, _ := mgr.OpenCollection("q21_row")
	colCol, _ := mgr.OpenCollection("q21_col")

	var deleteIDs [][]byte
	for p := 0; p < parts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		// Make part 0 have 0 google matches to exercise 0-hit LUT + PreFilterGranule skipping!
		hasGoogle := p != 0 || parts == 1
		for i := 0; i < rowsPerPart; i++ {
			gid := p*rowsPerPart + i
			id := []byte(fmt.Sprintf("p%02d-r%06d", p, i))
			ids[i] = id
			if deleteEvery > 0 && gid%deleteEvery == 0 {
				deleteIDs = append(deleteIDs, id)
			}
			doc := make(map[string]any, 2)
			switch {
			case withNulls && gid%29 == 0:
				doc["SearchPhrase"] = nil
			case withNulls && gid%31 == 0:
				// missing SearchPhrase
			case gid%5 < 3:
				doc["SearchPhrase"] = ""
			default:
				doc["SearchPhrase"] = fmt.Sprintf("phrase_%03d", gid%40)
			}

			switch {
			case withNulls && gid%23 == 0:
				doc["URL"] = nil
			case withNulls && gid%27 == 0:
				// missing URL
			case hasGoogle && gid%7 == 0:
				// Vary URL length and suffix after identical 8-byte "https://" prefix
				// to exercise prefix8 tie-break, in-place overwrite, and arena growth.
				switch gid % 5 {
				case 0:
					doc["URL"] = fmt.Sprintf("https://www.google.com/search?q=z_%05d_very_long_query_string_payload", gid%1000)
				case 1:
					doc["URL"] = fmt.Sprintf("https://www.google.com/a/%03d", gid%50)
				case 2:
					doc["URL"] = fmt.Sprintf("http://google.com/p/%04d", gid%200)
				case 3:
					doc["URL"] = "google"
				default:
					doc["URL"] = fmt.Sprintf("https://maps.google.com/place/%04d", gid%300)
				}
			default:
				doc["URL"] = fmt.Sprintf("https://shop.example.org/item/%05d", gid%500)
			}
			raw, err := json.Marshal(doc)
			if err != nil {
				tb.Fatalf("marshal: %v", err)
			}
			docs[i] = raw
		}
		for _, col := range []*collections.Collection{rowCol, colCol} {
			if _, err := col.InsertBatch(ids, docs); err != nil {
				tb.Fatalf("InsertBatch %s: %v", col.Name(), err)
			}
			if err := col.Flush(); err != nil {
				tb.Fatalf("Flush %s: %v", col.Name(), err)
			}
		}
	}
	if len(deleteIDs) > 0 {
		for _, col := range []*collections.Collection{rowCol, colCol} {
			for _, id := range deleteIDs {
				if err := col.Delete(id); err != nil {
					tb.Fatalf("Delete %s: %v", col.Name(), err)
				}
			}
			if err := col.Flush(); err != nil {
				tb.Fatalf("Flush after delete %s: %v", col.Name(), err)
			}
		}
	}
	return &w14Q21Fixture{
		mgr:    mgr,
		rowCol: rowCol,
		colCol: colCol,
		cleanup: func() {
			_ = mgr.Close()
			_ = cleanupDB()
		},
	}
}

func TestW14Q21ExecutorPathAndExplain(t *testing.T) {
	fx := openW14Q21TwoColFixture(t, 4, 500, true, 19)
	defer fx.cleanup()

	plan := QueryPlan{
		Filter: Like(Field("URL"), "%google%"),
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
	opts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4}
	ctx := context.Background()

	// Compile & verify Explain() routes to RouteColumnarScan.
	colCompiled, err := Compile(fx.colCol, fx.mgr, plan, opts)
	if err != nil {
		t.Fatalf("compile col: %v", err)
	}
	exp := colCompiled.Explain()
	if exp.Route != RouteColumnarScan {
		t.Fatalf("Q21 Explain().Route = %v, want %v (notes=%v)", exp.Route, RouteColumnarScan, exp.Notes)
	}

	// Verify Q21 hits tryExecColumnarMultiKeyGroupBy (NOT generic arenaGroupTable fallback).
	beforeHits := multiKeyFastExecHits.Load()
	gotRes, err := colCompiled.Execute(ctx)
	if err != nil {
		t.Fatalf("exec col fast: %v", err)
	}
	afterHits := multiKeyFastExecHits.Load()
	if afterHits <= beforeHits {
		t.Fatalf("Q21 expected tryExecColumnarMultiKeyGroupBy hit, counter stayed %d", afterHits)
	}
	if gotRes.Stats.PrimaryDocsRead != 0 || gotRes.Stats.FullDocsMaterialized != 0 {
		t.Fatalf("Q21 expected 0 primary/full docs read, got primary=%d full=%d",
			gotRes.Stats.PrimaryDocsRead, gotRes.Stats.FullDocsMaterialized)
	}

	// Compare against row-store oracle and generic columnar fallback.
	rowCompiled, err := Compile(fx.rowCol, fx.mgr, plan, opts)
	if err != nil {
		t.Fatalf("compile row: %v", err)
	}
	wantRes, err := rowCompiled.Execute(ctx)
	if err != nil {
		t.Fatalf("exec row: %v", err)
	}

	multiKeyFastForceDisable.Store(true)
	colFbCompiled, err := Compile(fx.colCol, fx.mgr, plan, opts)
	if err != nil {
		multiKeyFastForceDisable.Store(false)
		t.Fatalf("compile col fallback: %v", err)
	}
	fbRes, err := colFbCompiled.Execute(ctx)
	multiKeyFastForceDisable.Store(false)
	if err != nil {
		t.Fatalf("exec col fallback: %v", err)
	}

	assertMKRowsParity(t, "Q21 vs row", gotRes.Rows, wantRes.Rows)
	assertMKRowsParity(t, "Q21 vs fallback", gotRes.Rows, fbRes.Rows)
}

func TestW14MultiKeyStringMinMaxParityMatrix(t *testing.T) {
	fx := openMKTestFixture(t, 4, 500, true, true, 0)
	defer fx.cleanup()

	sqlOpts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4}
	mongoOpts := QueryOptions{NullSemantics: NullSemanticsMongo, Workers: 4}

	// 1. Q21 shape on full schema with LIKE + ORDER BY c DESC LIMIT 10.
	runMKParityCase(t, fx, "q21_like_min_str_count_limit", QueryPlan{
		Filter: Like(Field("path_url"), "%/p/1%"),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "ref", Expr: Field("ref_url")}},
			Aggs: []AggSpec{
				{Name: "min_path", Op: AggMin, Expr: Field("path_url")},
				{Name: "c", Op: AggCountStar},
			},
		},
		OrderBy: []OrderBySpec{
			{Field: "c", Desc: true},
			{Field: "ref", Desc: false, NullsLast: true},
		},
		Limit: 10,
	}, sqlOpts, true)

	// 2. String-only MIN + MAX (aggStride == 0, numStrAggs == 2, flat & dict string cols).
	runMKParityCase(t, fx, "str_only_min_max_dict_and_flat", QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "k1", Expr: Field("k_int1")}},
			Aggs: []AggSpec{
				{Name: "min_path", Op: AggMin, Expr: Field("path_url")},
				{Name: "max_path", Op: AggMax, Expr: Field("path_url")},
				{Name: "min_flat", Op: AggMin, Expr: Field("flat_tag")},
				{Name: "max_flat", Op: AggMax, Expr: Field("flat_tag")},
			},
		},
		OrderBy: []OrderBySpec{
			{Field: "min_path", Desc: false, NullsLast: true},
			{Field: "k1", Desc: false, NullsLast: true},
		},
		Limit:  12,
		Offset: 2,
	}, sqlOpts, true)

	// 3. Multi-key + CASE WHEN + mixed numeric & string aggs + HAVING + OFFSET/LIMIT.
	runMKParityCase(t, fx, "multikey_case_mixed_aggs_having", QueryPlan{
		Filter: Eq(Field("tenant_id"), Lit(Int64Value(62))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "k1", Expr: Field("k_int1")},
				{
					Name: "bucket",
					Expr: Call("CASE",
						Eq(Field("cond_a"), Lit(Int64Value(0))),
						Field("ref_url"),
						Lit(StringValue("")),
					),
				},
			},
			Aggs: []AggSpec{
				{Name: "min_url", Op: AggMin, Expr: Field("path_url")},
				{Name: "max_url", Op: AggMax, Expr: Field("path_url")},
				{Name: "sum_i", Op: AggSum, Expr: Field("metric_i")},
				{Name: "cnt_f", Op: AggCount, Expr: Field("metric_f")},
				{Name: "c", Op: AggCountStar},
			},
		},
		Having: And(Gte(Field("c"), Lit(Int64Value(2))), IsNotNull(Field("min_url"))),
		OrderBy: []OrderBySpec{
			{Field: "c", Desc: true},
			{Field: "k1", Desc: false, NullsLast: true},
			{Field: "bucket", Desc: false, NullsLast: true},
		},
		Limit:  15,
		Offset: 1,
	}, sqlOpts, true)

	// 4. Mongo null semantics parity (unfiltered so nullable filter fallback isn't triggered).
	runMKParityCase(t, fx, "mongo_semantics_min_max_str", QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "day", Expr: Field("day_num")}},
			Aggs: []AggSpec{
				{Name: "min_url", Op: AggMin, Expr: Field("path_url")},
				{Name: "max_tag", Op: AggMax, Expr: Field("flat_tag")},
				{Name: "sum_i", Op: AggSum, Expr: Field("metric_i")},
				{Name: "c", Op: AggCountStar},
			},
		},
		OrderBy: []OrderBySpec{
			{Field: "day", Desc: false, NullsLast: true},
		},
	}, mongoOpts, true)

	// 5. Zero-match LIKE filter (0 groups created, must hit fast path cleanly).
	runMKParityCase(t, fx, "zero_match_like_min_str", QueryPlan{
		Filter: Like(Field("path_url"), "%never_matches_anything_w14%"),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "ref", Expr: Field("ref_url")}},
			Aggs: []AggSpec{
				{Name: "min_url", Op: AggMin, Expr: Field("path_url")},
				{Name: "c", Op: AggCountStar},
			},
		},
		OrderBy: []OrderBySpec{{Field: "c", Desc: true}},
		Limit:   10,
	}, sqlOpts, true)

	// 6. Tight MaxMemoryBytes (forces clean fallback with exact parity) & MaxScanDocs.
	t.Run("tight_mem_and_max_scan", func(t *testing.T) {
		ctx := context.Background()
		plan := QueryPlan{
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{{Name: "ref", Expr: Field("ref_url")}},
				Aggs: []AggSpec{
					{Name: "min_url", Op: AggMin, Expr: Field("path_url")},
					{Name: "max_url", Op: AggMax, Expr: Field("path_url")},
					{Name: "c", Op: AggCountStar},
				},
			},
			OrderBy: []OrderBySpec{
				{Field: "c", Desc: true},
				{Field: "ref", Desc: false, NullsLast: true},
			},
		}
		rowC, err := Compile(fx.rowCol, fx.mgr, plan, sqlOpts)
		if err != nil {
			t.Fatalf("compile row: %v", err)
		}
		wantRes, err := rowC.Execute(ctx)
		if err != nil {
			t.Fatalf("exec row: %v", err)
		}

		// Tight memory budget that causes Phase-1/Phase-2 fallback inside multi-key
		// while still allowing generic fallback to succeed.
		tightOpts := QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        2,
			MaxMemoryBytes: 64 << 10,
		}
		colC, err := Compile(fx.colCol, fx.mgr, plan, tightOpts)
		if err != nil {
			t.Fatalf("compile tight col: %v", err)
		}
		gotRes, err := colC.Execute(ctx)
		if err != nil && !errors.Is(err, ErrMemoryLimitExceeded) {
			t.Fatalf("exec tight col unexpected err: %v", err)
		}
		if err == nil {
			assertMKRowsParity(t, "tight_mem vs row", gotRes.Rows, wantRes.Rows)
		}

		// MaxScanDocs must enforce ErrScanLimitExceeded cleanly.
		scanLimitOpts := QueryOptions{
			NullSemantics: NullSemanticsSQL,
			Workers:       2,
			MaxScanDocs:   50,
		}
		colScanC, err := Compile(fx.colCol, fx.mgr, plan, scanLimitOpts)
		if err != nil {
			t.Fatalf("compile maxScan col: %v", err)
		}
		if _, err := colScanC.Execute(ctx); !errors.Is(err, ErrScanLimitExceeded) {
			t.Fatalf("expected ErrScanLimitExceeded, got %v", err)
		}
	})
}

func TestW14MultiKeyStringMinMax_HighCardinalityDirectScatterAndEdgeStrings(t *testing.T) {
	// Forces near-unique stream (ws.localDisabled = true direct 64-way scatter path)
	// and tests empty string "", NUL byte "\x00", NULL-only groups, short (<8B)
	// strings, shared 8-byte prefix strings, and growing/shrinking updates.
	opts := treedb.OptionsFor(treedb.ProfileDurable, t.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	defer cleanupDB()
	mgr := collections.NewCollectionManager(d)
	defer mgr.Close()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "edge_row",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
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
				{"name": "k", "path": "k", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"},
				{"name": "u", "path": "u", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"}
			]
		}
	}`
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(colJSON), &colOpts); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "edge_col", Options: colOpts}); err != nil {
		t.Fatalf("create col: %v", err)
	}
	rowCol, _ := mgr.OpenCollection("edge_row")
	colCol, _ := mgr.OpenCollection("edge_col")

	type rec struct {
		k    any
		u    any
		hasU bool
	}
	var recs []rec
	// Edge groups:
	recs = append(recs,
		// NULL-only group
		rec{k: "g_null_only", u: nil, hasU: true},
		rec{k: "g_null_only", hasU: false},
		// Empty string vs NUL byte vs short string
		rec{k: "g_empty_vs_nul", u: "a", hasU: true},
		rec{k: "g_empty_vs_nul", u: "\x00", hasU: true},
		rec{k: "g_empty_vs_nul", u: "", hasU: true},
		rec{k: "g_empty_vs_nul", u: nil, hasU: true},
		// Shared 8-byte prefix ("http://w") with shrinking & growing strings
		rec{k: "g_shared_pfx", u: "http://www.google.com/m/medium", hasU: true},
		rec{k: "g_shared_pfx", u: "http://www.google.com/z/very_long_max_url_payload_1234567890", hasU: true},
		rec{k: "g_shared_pfx", u: "http://www.google.com/a", hasU: true},
		rec{k: "g_shared_pfx", u: "http://www.google.com/a/longer", hasU: true},
		// 7-byte vs 8-byte with trailing NUL
		rec{k: "g_len7_vs_len8", u: "abcdefg\x00", hasU: true},
		rec{k: "g_len7_vs_len8", u: "abcdefg", hasU: true},
		rec{k: "g_len7_vs_len8", u: "abcdefgh", hasU: true},
	)
	// Add 1200 unique keys (exceeds mkLocalEarlyCheck=256 with 0% hit rate -> forces direct 64-way scatter!)
	// plus second occurrences in a later batch so Phase-2 merges across slabs.
	for i := 0; i < 1200; i++ {
		recs = append(recs, rec{
			k:    fmt.Sprintf("uniq_%05d", i),
			u:    fmt.Sprintf("https://www.google.com/u/%05d/z", i),
			hasU: true,
		})
	}
	for i := 0; i < 200; i++ {
		recs = append(recs, rec{
			k:    fmt.Sprintf("uniq_%05d", i),
			u:    fmt.Sprintf("https://www.google.com/u/%05d/a_smaller_shorter", i),
			hasU: true,
		})
	}

	const batchSize = 500
	for start := 0; start < len(recs); start += batchSize {
		end := start + batchSize
		if end > len(recs) {
			end = len(recs)
		}
		ids := make([][]byte, end-start)
		docs := make([][]byte, end-start)
		for i := start; i < end; i++ {
			ids[i-start] = []byte(fmt.Sprintf("id_%06d", i))
			m := map[string]any{"k": recs[i].k}
			if recs[i].hasU {
				m["u"] = recs[i].u
			}
			raw, err := json.Marshal(m)
			if err != nil {
				t.Fatalf("marshal: %v", err)
			}
			docs[i-start] = raw
		}
		for _, col := range []*collections.Collection{rowCol, colCol} {
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch: %v", err)
			}
			if err := col.Flush(); err != nil {
				t.Fatalf("Flush: %v", err)
			}
		}
	}

	fx := &mkTestFixture{mgr: mgr, rowCol: rowCol, colCol: colCol}
	plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "k", Expr: Field("k")}},
			Aggs: []AggSpec{
				{Name: "min_u", Op: AggMin, Expr: Field("u")},
				{Name: "max_u", Op: AggMax, Expr: Field("u")},
				{Name: "c", Op: AggCountStar},
			},
		},
		OrderBy: []OrderBySpec{
			{Field: "k", Desc: false, NullsLast: true},
		},
	}
	runMKParityCase(t, fx, "direct_scatter_and_edge_strings", plan, QueryOptions{
		NullSemantics: NullSemanticsSQL,
		Workers:       4,
	}, true)
}

// ============================================================================
// BEFORE / AFTER Microbenchmarks (200k-entry dict arenas & Q20/Q21/Q22 shapes)
// ============================================================================

// legacyEvalDictContainsBefore mirrors pre-W14 behavior (always clear + scan +
// O(dictLen) byte-by-byte countNonZeroBytes pass) for apples-to-apples microbench.
func legacyEvalDictContainsBefore(arena []byte, offsets []uint32, needle []byte, negated bool, lut []uint8) int {
	nCodes := len(offsets) - 1
	if nCodes <= 0 {
		return 0
	}
	if negated {
		for i := 0; i < nCodes; i++ {
			lut[i] = 1
		}
	} else {
		clear(lut[:nCodes])
	}
	hitVal := uint8(1)
	if negated {
		hitVal = 0
	}
	markDictContainsContiguous(arena, offsets, needle, hitVal, nil, lut)
	if bytes.IndexByte(lut[:nCodes], 1) < 0 {
		return 0
	}
	hits := 0
	for _, v := range lut[:nCodes] {
		if v != 0 {
			hits++
		}
	}
	return hits
}

func legacyDictCodeForOffsetPureGallop(offsets []uint32, minCode int, pos uint32) int {
	n := len(offsets) - 1
	if minCode >= n {
		return n
	}
	if offsets[minCode+1] > pos {
		return minCode
	}
	lo := minCode + 1
	step := 1
	hi := lo + step
	for hi < n && offsets[hi+1] <= pos {
		lo = hi + 1
		step <<= 1
		hi = lo + step
	}
	if hi > n {
		hi = n
	}
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if offsets[mid+1] <= pos {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

func buildW14DenseClusterDict(n int) ([]byte, []uint32) {
	entries := make([]string, n)
	for i := 0; i < n; i++ {
		// Create clusters of 6 consecutive google matches every 64 entries.
		if i%64 < 6 {
			entries[i] = fmt.Sprintf("https://www.google.com/search?q=cluster_%d", i)
		} else {
			entries[i] = fmt.Sprintf("https://shop.example.org/catalog/item/%d/details", i)
		}
	}
	arena, offsets, _ := buildTestDictArena(entries)
	return arena, offsets
}

func BenchmarkW14DictSearch200k(b *testing.B) {
	const dictN = 200_000
	arenaSparse, offsetsSparse, _ := buildClickBenchURLDict(dictN)
	arenaDense, offsetsDense := buildW14DenseClusterDict(dictN)
	lut := make([]uint8, dictN)

	cases := []struct {
		name    string
		arena   []byte
		offsets []uint32
		needle  []byte
		negated bool
	}{
		{"ZeroHit", arenaSparse, offsetsSparse, []byte("nonexistent_xyz_needle"), false},
		{"SparseGoogle_Q20", arenaSparse, offsetsSparse, []byte("google"), false},
		{"DenseCluster", arenaDense, offsetsDense, []byte("google"), false},
		{"NegatedGoogle_Q22", arenaSparse, offsetsSparse, []byte(".google."), true},
	}

	for _, tc := range cases {
		b.Run(tc.name+"/Before_ClearAndCount", func(b *testing.B) {
			b.SetBytes(int64(len(tc.arena)))
			b.ReportAllocs()
			b.ResetTimer()
			var sink int
			for i := 0; i < b.N; i++ {
				sink += legacyEvalDictContainsBefore(tc.arena, tc.offsets, tc.needle, tc.negated, lut)
			}
			if sink == -1 {
				b.Fatal("impossible")
			}
		})
		b.Run(tc.name+"/After_ZeroWaste", func(b *testing.B) {
			b.SetBytes(int64(len(tc.arena)))
			b.ReportAllocs()
			b.ResetTimer()
			var sink int
			for i := 0; i < b.N; i++ {
				sink += evalDictContainsContiguous(tc.arena, tc.offsets, tc.needle, tc.negated, nil, lut)
			}
			if sink == -1 {
				b.Fatal("impossible")
			}
		})
	}

	// Microbenchmark dictCodeForOffsetFrom: pure gallop vs linear-4 + gallop on dense clusters.
	var densePositions []uint32
	for c := 0; c < dictN; c++ {
		if c%64 < 6 {
			densePositions = append(densePositions, offsetsDense[c]+12)
		}
	}
	b.Run("DictCodeLookupDense/Before_PureGallop", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		var sink int
		for i := 0; i < b.N; i++ {
			minCode := 0
			for _, pos := range densePositions {
				code := legacyDictCodeForOffsetPureGallop(offsetsDense, minCode, pos)
				sink += code
				minCode = code + 1
			}
		}
		if sink == -1 {
			b.Fatal("impossible")
		}
	})
	b.Run("DictCodeLookupDense/After_Linear4Gallop", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		var sink int
		for i := 0; i < b.N; i++ {
			minCode := 0
			for _, pos := range densePositions {
				code := dictCodeForOffsetFrom(offsetsDense, minCode, pos)
				sink += code
				minCode = code + 1
			}
		}
		if sink == -1 {
			b.Fatal("impossible")
		}
	})
}

func openW14ClickBenchLikeBenchCol(b *testing.B, parts, rowsPerPart int) (*collections.CollectionManager, *collections.Collection, func()) {
	b.Helper()
	opts := treedb.OptionsFor(treedb.ProfileDurable, b.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		b.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)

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
		_ = mgr.Close()
		_ = cleanupDB()
		b.Fatalf("unmarshal: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "hits_w14", Options: colOpts}); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		b.Fatalf("create col: %v", err)
	}
	col, _ := mgr.OpenCollection("hits_w14")

	for p := 0; p < parts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		// 25% of parts have 0 google URLs (exercises 0-hit LUT & granule skip).
		hasGoogle := p%4 != 0
		for i := 0; i < rowsPerPart; i++ {
			gid := p*rowsPerPart + i
			ids[i] = []byte(fmt.Sprintf("p%02d-r%06d", p, i))
			var sp, url, title string
			if i%10 < 7 {
				sp = ""
			} else {
				sp = fmt.Sprintf("query phrase %d", gid%500)
			}
			if hasGoogle && i%50 == 0 {
				url = fmt.Sprintf("https://www.google.com/search?q=analytics+%d&page=%d", gid%2000, i%20)
				title = fmt.Sprintf("Google Search Results %d", gid%500)
			} else if hasGoogle && i%113 == 0 {
				url = fmt.Sprintf("https://news.example.org/story/%d", gid%4000)
				title = fmt.Sprintf("Article about Google Cloud %d", gid%1000)
			} else if hasGoogle && i%4 == 1 {
				// Matches '%catalog%' (~20% match rate) for high-match Q21 aggregation bench.
				url = fmt.Sprintf("https://shop.example.org/catalog/item/%d/details?ref=%d", gid%15000, i%7)
				title = fmt.Sprintf("Online Store Product Page %d", gid%10000)
			} else {
				url = fmt.Sprintf("https://cdn.example.net/static/asset/%d/v%d.js", gid%15000, i%7)
				title = fmt.Sprintf("Static Asset Page %d", gid%10000)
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
	return mgr, col, func() {
		_ = mgr.Close()
		_ = cleanupDB()
	}
}

func BenchmarkW14Q20Q21Q22Shapes(b *testing.B) {
	mgr, col, cleanup := openW14ClickBenchLikeBenchCol(b, 8, 24_000)
	defer cleanup()

	ctx := context.Background()
	opts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4}

	// Q21: SELECT SearchPhrase, MIN(URL), COUNT(*) AS c FROM hits WHERE URL LIKE '%google%' GROUP BY SearchPhrase ORDER BY c DESC LIMIT 10
	q21Plan := QueryPlan{
		Filter: Like(Field("URL"), "%google%"),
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

	b.Run("Q21/Before_FallbackArenaGroupTable", func(b *testing.B) {
		multiKeyFastForceDisable.Store(true)
		defer multiKeyFastForceDisable.Store(false)
		cp, err := Compile(col, mgr, q21Plan, opts)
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
	})

	b.Run("Q21/After_MultiKeyFastStringMin", func(b *testing.B) {
		multiKeyFastForceDisable.Store(false)
		cp, err := Compile(col, mgr, q21Plan, opts)
		if err != nil {
			b.Fatalf("compile: %v", err)
		}
		before := multiKeyFastExecHits.Load()
		if _, err := cp.Execute(ctx); err != nil {
			b.Fatalf("warmup: %v", err)
		}
		if multiKeyFastExecHits.Load() <= before {
			b.Fatalf("expected tryExecColumnarMultiKeyGroupBy hit")
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := cp.Execute(ctx)
			if err != nil || len(res.Rows) == 0 {
				b.Fatalf("exec: rows=%d err=%v", len(res.Rows), err)
			}
		}
	})

	// Q21 high-match (~19% surviving rows, ~500 groups): isolates GroupBy + MIN(URL) throughput.
	q21HighPlan := QueryPlan{
		Filter: Like(Field("URL"), "%catalog%"),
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
	b.Run("Q21_HighMatch/Before_FallbackArenaGroupTable", func(b *testing.B) {
		multiKeyFastForceDisable.Store(true)
		defer multiKeyFastForceDisable.Store(false)
		cp, err := Compile(col, mgr, q21HighPlan, opts)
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
	})
	b.Run("Q21_HighMatch/After_MultiKeyFastStringMin", func(b *testing.B) {
		multiKeyFastForceDisable.Store(false)
		cp, err := Compile(col, mgr, q21HighPlan, opts)
		if err != nil {
			b.Fatalf("compile: %v", err)
		}
		before := multiKeyFastExecHits.Load()
		if _, err := cp.Execute(ctx); err != nil {
			b.Fatalf("warmup: %v", err)
		}
		if multiKeyFastExecHits.Load() <= before {
			b.Fatalf("expected tryExecColumnarMultiKeyGroupBy hit")
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := cp.Execute(ctx)
			if err != nil || len(res.Rows) == 0 {
				b.Fatalf("exec: rows=%d err=%v", len(res.Rows), err)
			}
		}
	})

	// Q20: SELECT COUNT(*) FROM hits WHERE URL LIKE '%google%'
	q20Plan := QueryPlan{
		Filter: Like(Field("URL"), "%google%"),
		GroupBy: &GroupBySpec{
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
	}
	b.Run("Q20/CountLikeGoogle", func(b *testing.B) {
		cp, err := Compile(col, mgr, q20Plan, opts)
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
			if err != nil || len(res.Rows) != 1 {
				b.Fatalf("exec: rows=%d err=%v", len(res.Rows), err)
			}
		}
	})

	// Q22-like multi-predicate LIKE shape without COUNT(DISTINCT):
	// SELECT SearchPhrase, MIN(URL), MIN(Title), COUNT(*) AS c FROM hits
	// WHERE Title LIKE '%Google%' AND URL NOT LIKE '%.google.%' AND SearchPhrase <> ''
	// GROUP BY SearchPhrase ORDER BY c DESC LIMIT 10
	q22ShapePlan := QueryPlan{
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
	b.Run("Q22Shape/Before_FallbackArenaGroupTable", func(b *testing.B) {
		multiKeyFastForceDisable.Store(true)
		defer multiKeyFastForceDisable.Store(false)
		cp, err := Compile(col, mgr, q22ShapePlan, opts)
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
	})
	b.Run("Q22Shape/After_MultiKeyFastStringMin", func(b *testing.B) {
		multiKeyFastForceDisable.Store(false)
		cp, err := Compile(col, mgr, q22ShapePlan, opts)
		if err != nil {
			b.Fatalf("compile: %v", err)
		}
		before := multiKeyFastExecHits.Load()
		if _, err := cp.Execute(ctx); err != nil {
			b.Fatalf("warmup: %v", err)
		}
		if multiKeyFastExecHits.Load() <= before {
			b.Fatalf("expected tryExecColumnarMultiKeyGroupBy hit")
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := cp.Execute(ctx)
			if err != nil || len(res.Rows) == 0 {
				b.Fatalf("exec: rows=%d err=%v", len(res.Rows), err)
			}
		}
	})
}
