package query

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"testing"
	"unicode/utf8"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

func TestW13_Int64SliceIsConstant(t *testing.T) {
	cases := []struct {
		name string
		s    []int64
		want bool
	}{
		{"empty", nil, true},
		{"single", []int64{42}, true},
		{"const_2", []int64{7, 7}, true},
		{"const_5", []int64{9, 9, 9, 9, 9}, true},
		{"const_17", []int64{3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3}, true},
		{"diff_first_last", []int64{1, 1, 1, 2}, false},
		{"diff_mid", []int64{5, 5, 6, 5, 5}, false},
		{"diff_unrolled_lane", []int64{5, 5, 5, 5, 5, 9, 5, 5, 5}, false},
		{"diff_tail", []int64{5, 5, 5, 5, 5, 5, 5, 5, 5, 8, 5}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := int64SliceIsConstant(tc.s); got != tc.want {
				t.Fatalf("int64SliceIsConstant(%v) = %v, want %v", tc.s, got, tc.want)
			}
		})
	}
}

func TestW13_ConstAndMixedInt64KeyDictLenParity(t *testing.T) {
	ctx := context.Background()

	type dictVariant struct {
		name      string
		entries   []string
		allASCII  bool
		validUTF8 bool
		withLens  bool
	}
	variants := []dictVariant{
		{
			name:      "ASCII_Flat",
			entries:   []string{"", "https://a.example.com/1", "https://b.example.com/longer/path?x=1", "short"},
			allASCII:  true,
			validUTF8: true,
			withLens:  false,
		},
		{
			name:      "UTF8_WithDictRuneLens",
			entries:   []string{"", "https://пример.рф/путь", "日本語テスト/🚀", "ascii-only"},
			allASCII:  false,
			validUTF8: true,
			withLens:  true,
		},
		{
			name:      "UTF8_NoDictRuneLens",
			entries:   []string{"", "https://пример.рф/путь", "日本語テスト/🚀", "ascii-only"},
			allASCII:  false,
			validUTF8: true,
			withLens:  false,
		},
		{
			name:      "MalformedUTF8",
			entries:   []string{"", "ok", "bad-\xff-\xfe-utf8", "café-\xc3"},
			allASCII:  false,
			validUTF8: false,
			withLens:  false,
		},
	}

	buildBatch := func(v dictVariant, constKey bool, nullableArg bool, withVis bool) (*collections.ProjectedColumnBatch, []int64, []string, []bool, []bool) {
		const rows = 512
		var arena []byte
		offs := make([]uint32, 1, len(v.entries)+1)
		var runeLens []uint32
		for _, s := range v.entries {
			arena = append(arena, s...)
			offs = append(offs, uint32(len(arena)))
			if v.withLens {
				runeLens = append(runeLens, uint32(utf8.RuneCountInString(s)))
			}
		}

		keys := make([]int64, rows)
		codes := make([]int64, rows)
		var valid []bool
		var vis []bool
		if nullableArg {
			valid = make([]bool, rows)
		}
		if withVis {
			vis = make([]bool, rows)
		}
		for r := 0; r < rows; r++ {
			if constKey {
				keys[r] = 62
			} else {
				// Clustered runs of length 32 + a few scattered keys.
				if r%19 == 0 {
					keys[r] = int64(100 + (r % 5))
				} else {
					keys[r] = int64(10 + r/32)
				}
			}
			codes[r] = int64(r % len(v.entries))
			if nullableArg {
				valid[r] = r%7 != 0
			}
			if withVis {
				vis[r] = r%5 != 0
			}
		}

		batch := &collections.ProjectedColumnBatch{
			Rows:    rows,
			Visible: vis,
			Columns: []collections.ProjectedColumnSlice{
				{
					Name:   "CounterID",
					Kind:   collections.ProjectedColumnInt64,
					Int64s: keys,
				},
				{
					Name:          "URL",
					Kind:          collections.ProjectedColumnString,
					DictArena:     arena,
					DictOffsets:   offs,
					DictCodes:     codes,
					DictAllASCII:  v.allASCII,
					DictValidUTF8: v.validUTF8,
					DictRuneLens:  runeLens,
					Valid:         valid,
				},
			},
		}
		return batch, keys, v.entries, valid, vis
	}

	plans := []struct {
		name string
		aggs []dictEvalAggSpec
		spec []compiledAggSpec
	}{
		{
			name: "AvgAndCountStar",
			aggs: []dictEvalAggSpec{
				{op: AggAvg, kind: dictEvalAggLength, colSlot: 1},
				{op: AggCountStar, kind: dictEvalAggCountStar, colSlot: -1},
			},
			spec: []compiledAggSpec{{op: AggAvg}, {op: AggCountStar}},
		},
		{
			name: "CountStarAndAvg_Reversed",
			aggs: []dictEvalAggSpec{
				{op: AggCountStar, kind: dictEvalAggCountStar, colSlot: -1},
				{op: AggAvg, kind: dictEvalAggLength, colSlot: 1},
			},
			spec: []compiledAggSpec{{op: AggCountStar}, {op: AggAvg}},
		},
		{
			name: "AllAggs_WithMinMax",
			aggs: []dictEvalAggSpec{
				{op: AggAvg, kind: dictEvalAggLength, colSlot: 1},
				{op: AggSum, kind: dictEvalAggLength, colSlot: 1},
				{op: AggMin, kind: dictEvalAggLength, colSlot: 1},
				{op: AggMax, kind: dictEvalAggLength, colSlot: 1},
				{op: AggCount, kind: dictEvalAggLength, colSlot: 1},
				{op: AggCountStar, kind: dictEvalAggCountStar, colSlot: -1},
			},
			spec: []compiledAggSpec{
				{op: AggAvg}, {op: AggSum}, {op: AggMin}, {op: AggMax}, {op: AggCount}, {op: AggCountStar},
			},
		},
	}

	for _, v := range variants {
		for _, constKey := range []bool{true, false} {
			for _, nullableArg := range []bool{false, true} {
				for _, filtered := range []bool{false, true} {
					withVis := !filtered && nullableArg
					batch, keys, entries, valid, vis := buildBatch(v, constKey, nullableArg, withVis)
					var matched []int
					if filtered {
						for r := 0; r < batch.Rows; r++ {
							if r%3 != 0 {
								matched = append(matched, r)
							}
						}
					}
					for _, ps := range plans {
						name := fmt.Sprintf("%s/const=%v/null=%v/filt=%v/%s", v.name, constKey, nullableArg, filtered, ps.name)
						t.Run(name, func(t *testing.T) {
							plan := columnarDictEvalPlan{
								keyKind:   dictEvalKeyField,
								keySlot:   0,
								aggs:      ps.aggs,
								hasLenAgg: true,
							}
							tbl := mustNewTestArenaGroupTable(t, 1, ps.spec)
							scr := &ExecutorScratch{GroupKeys: make([]Value, 1)}
							handled, err := accumulateInt64KeyDictLenPart(ctx, batch, plan, filtered, matched, tbl, scr)
							if err != nil || !handled {
								t.Fatalf("accumulateInt64KeyDictLenPart: handled=%v err=%v", handled, err)
							}

							type refState struct {
								cntStar  int64
								cntValid int64
								sum      int64
								minLen   int64
								maxLen   int64
							}
							want := make(map[int64]*refState)
							visitRow := func(r int) {
								k := keys[r]
								st := want[k]
								if st == nil {
									st = &refState{minLen: math.MaxInt64, maxLen: math.MinInt64}
									want[k] = st
								}
								st.cntStar++
								if valid != nil && !valid[r] {
									return
								}
								rl := int64(utf8.RuneCountInString(entries[batch.Columns[1].DictCodes[r]]))
								st.cntValid++
								st.sum += rl
								if rl < st.minLen {
									st.minLen = rl
								}
								if rl > st.maxLen {
									st.maxLen = rl
								}
							}
							if filtered {
								for _, r := range matched {
									visitRow(r)
								}
							} else {
								for r := 0; r < batch.Rows; r++ {
									if vis != nil && !vis[r] {
										continue
									}
									visitRow(r)
								}
							}

							if len(tbl.entries) != len(want) {
								t.Fatalf("groups=%d want=%d", len(tbl.entries), len(want))
							}
							numAggs := len(ps.aggs)
							for ei := range tbl.entries {
								gk := tbl.entries[ei].keys
								if len(gk) != 1 || gk[0].Kind != KindInt64 {
									t.Fatalf("unexpected key %+v", gk)
								}
								st := want[gk[0].I64]
								if st == nil {
									t.Fatalf("unexpected group key %d", gk[0].I64)
								}
								for ai, a := range ps.aggs {
									got := tbl.finalizeAgg(&tbl.aggs[ei*numAggs+ai])
									switch a.kind {
									case dictEvalAggCountStar:
										if got.Kind != KindInt64 || got.I64 != st.cntStar {
											t.Fatalf("key=%d agg[%d] COUNT(*)=%+v want %d", gk[0].I64, ai, got, st.cntStar)
										}
									case dictEvalAggLength:
										switch a.op {
										case AggCount:
											if got.Kind != KindInt64 || got.I64 != st.cntValid {
												t.Fatalf("key=%d agg[%d] COUNT=%+v want %d", gk[0].I64, ai, got, st.cntValid)
											}
										case AggSum:
											if st.cntValid == 0 {
												if got.Kind != KindNull {
													t.Fatalf("key=%d agg[%d] SUM=%+v want NULL", gk[0].I64, ai, got)
												}
											} else if got.Kind != KindInt64 || got.I64 != st.sum {
												t.Fatalf("key=%d agg[%d] SUM=%+v want %d", gk[0].I64, ai, got, st.sum)
											}
										case AggAvg:
											if st.cntValid == 0 {
												if got.Kind != KindNull {
													t.Fatalf("key=%d agg[%d] AVG=%+v want NULL", gk[0].I64, ai, got)
												}
											} else {
												wantAvg := float64(st.sum) / float64(st.cntValid)
												if got.Kind != KindFloat64 || math.IsNaN(got.F64) || math.Abs(got.F64-wantAvg) > 1e-9 {
													t.Fatalf("key=%d agg[%d] AVG=%+v want %v", gk[0].I64, ai, got, wantAvg)
												}
											}
										case AggMin:
											if st.cntValid == 0 {
												if got.Kind != KindNull {
													t.Fatalf("key=%d agg[%d] MIN=%+v want NULL", gk[0].I64, ai, got)
												}
											} else if got.Kind != KindInt64 || got.I64 != st.minLen {
												t.Fatalf("key=%d agg[%d] MIN=%+v want %d", gk[0].I64, ai, got, st.minLen)
											}
										case AggMax:
											if st.cntValid == 0 {
												if got.Kind != KindNull {
													t.Fatalf("key=%d agg[%d] MAX=%+v want NULL", gk[0].I64, ai, got)
												}
											} else if got.Kind != KindInt64 || got.I64 != st.maxLen {
												t.Fatalf("key=%d agg[%d] MAX=%+v want %d", gk[0].I64, ai, got, st.maxLen)
											}
										}
									}
								}
							}
						})
					}
				}
			}
		}
	}
}

func assertW13RowsParity(t *testing.T, label string, got, want []Row) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: row count mismatch: got %d, want %d", label, len(got), len(want))
	}
	for i := range want {
		if len(got[i].Values) != len(want[i].Values) {
			t.Fatalf("%s: row %d col count mismatch: got %d, want %d", label, i, len(got[i].Values), len(want[i].Values))
		}
		for j := range want[i].Values {
			gv, wv := got[i].Values[j], want[i].Values[j]
			if gv.Kind == KindFloat64 && wv.Kind == KindFloat64 {
				gNaN, wNaN := math.IsNaN(gv.F64), math.IsNaN(wv.F64)
				if gNaN || wNaN {
					if gNaN != wNaN {
						t.Fatalf("%s: row %d col %d NaN mismatch: got %v, want %v", label, i, j, gv.F64, wv.F64)
					}
					continue
				}
				diff := math.Abs(gv.F64 - wv.F64)
				tol := 1e-9 * math.Max(1.0, math.Abs(wv.F64))
				if diff > tol {
					t.Fatalf("%s: row %d col %d float mismatch: got %v, want %v", label, i, j, gv.F64, wv.F64)
				}
				continue
			}
			if !reflect.DeepEqual(gv, wv) {
				t.Fatalf("%s: row %d col %d mismatch:\n  got:  %#v\n  want: %#v", label, i, j, gv, wv)
			}
		}
	}
}

func openW13DictEvalFixture(tb testing.TB, parts, rowsPerPart int) (*collections.CollectionManager, *collections.Collection, *collections.Collection) {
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
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "w13_row",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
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
				{"name": "tenant_id", "path": "tenant_id", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "ref_url", "path": "ref_url", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"}
			]
		}
	}`
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(colJSON), &colOpts); err != nil {
		tb.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "w13_col", Options: colOpts}); err != nil {
		tb.Fatalf("create col col: %v", err)
	}
	rowCol, _ := mgr.OpenCollection("w13_row")
	colCol, _ := mgr.OpenCollection("w13_col")

	// Use > 8192 rows per part so each part has multiple granules and
	// PreFilterGranule can prune non-matching granules inside surviving parts.
	for p := 0; p < parts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			ids[i] = []byte(fmt.Sprintf("p%02d-r%06d", p, i))
			// Put tenant_id=62 only in the first granule (rows < 512). In subsequent
			// 8K granules, alternate 10 and 100 so the granule zone map [10, 100]
			// overlaps 62 (cannot be zone-pruned) and PreFilterGranule must prune it.
			tenantID := int64(10)
			if i < 512 {
				tenantID = 62
			} else if i%2 == 1 {
				tenantID = 100
			}
			hostIdx := (p*37 + i) % 120
			pathSuffix := fmt.Sprintf("path-%04d-part-%d", (i*13+p)%500, p)
			var ref string
			switch i % 11 {
			case 0:
				ref = ""
			case 1:
				ref = fmt.Sprintf("https://www.host-%03d.example.com/%s", hostIdx, pathSuffix)
			case 2:
				ref = fmt.Sprintf("http://host-%03d.example.com/путь/%s", hostIdx, pathSuffix)
			default:
				ref = fmt.Sprintf("https://host-%03d.example.com/%s", hostIdx, pathSuffix)
			}
			docs[i] = []byte(fmt.Sprintf(`{"tenant_id":%d,"ref_url":%q}`, tenantID, ref))
		}
		if _, err := rowCol.InsertBatch(ids, docs); err != nil {
			tb.Fatalf("rowCol.InsertBatch: %v", err)
		}
		if _, err := colCol.InsertBatch(ids, docs); err != nil {
			tb.Fatalf("colCol.InsertBatch: %v", err)
		}
	}
	return mgr, rowCol, colCol
}

func TestW13_DictEvalPart_PreFilterGranuleAndLazyMinMaxParity(t *testing.T) {
	mgr, rowCol, colCol := openW13DictEvalFixture(t, 2, 16384)

	ctx := context.Background()
	hostKeyExpr := Call("REGEXP_REPLACE", Field("ref_url"), Lit(StringValue(clickBenchURLHostPattern)), Lit(StringValue(`\1`)))
	lenRefExpr := Call("LENGTH", Field("ref_url"))

	queries := []struct {
		name             string
		plan             QueryPlan
		expectGranPruned bool
	}{
		{
			name: "DirectDictKey_MinMax_PreFilterGranule",
			plan: QueryPlan{
				Filter: And(Eq(Field("tenant_id"), Lit(Int64Value(62))), Neq(Field("ref_url"), Lit(StringValue("")))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "ref_url", Expr: Field("ref_url")}},
					Aggs: []AggSpec{
						{Name: "avg_l", Op: AggAvg, Expr: lenRefExpr},
						{Name: "c", Op: AggCountStar},
						{Name: "mn", Op: AggMin, Expr: Field("ref_url")},
						{Name: "mx", Op: AggMax, Expr: Field("ref_url")},
					},
				},
				OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}, {Expr: Field("ref_url")}},
				Limit:   20,
			},
			expectGranPruned: true,
		},
		{
			name: "RegexpHost_LazyMinMax_PreFilterGranule",
			plan: QueryPlan{
				Filter: And(Eq(Field("tenant_id"), Lit(Int64Value(62))), Neq(Field("ref_url"), Lit(StringValue("")))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: hostKeyExpr}},
					Aggs: []AggSpec{
						{Name: "avg_l", Op: AggAvg, Expr: lenRefExpr},
						{Name: "c", Op: AggCountStar},
						{Name: "mn", Op: AggMin, Expr: Field("ref_url")},
						{Name: "mx", Op: AggMax, Expr: Field("ref_url")},
					},
				},
				Having:  Gt(Field("c"), Lit(Int64Value(2))),
				OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}, {Expr: Field("k")}},
				Limit:   25,
			},
			expectGranPruned: true,
		},
		{
			name: "RegexpHost_LazyMinMax_NoPreFilter",
			plan: QueryPlan{
				Filter: Neq(Field("ref_url"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: hostKeyExpr}},
					Aggs: []AggSpec{
						{Name: "avg_l", Op: AggAvg, Expr: lenRefExpr},
						{Name: "c", Op: AggCountStar},
						{Name: "mn", Op: AggMin, Expr: Field("ref_url")},
					},
				},
				Having:  Gt(Field("c"), Lit(Int64Value(5))),
				OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}, {Expr: Field("k")}},
				Limit:   20,
			},
			expectGranPruned: false,
		},
	}

	qOpts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2}
	for _, tc := range queries {
		t.Run(tc.name, func(t *testing.T) {
			rowCompiled, err := Compile(rowCol, mgr, tc.plan, qOpts)
			if err != nil {
				t.Fatalf("compile row: %v", err)
			}
			rowRes, err := rowCompiled.Execute(ctx)
			if err != nil {
				t.Fatalf("exec row: %v", err)
			}

			var preStats collections.ColumnarBatchScanStats
			hook := func(st collections.ColumnarBatchScanStats) { preStats = st }
			columnarPreFilterStatsHook.Store(&hook)
			colCompiled, err := Compile(colCol, mgr, tc.plan, qOpts)
			if err != nil {
				columnarPreFilterStatsHook.Store(nil)
				t.Fatalf("compile col: %v", err)
			}
			colRes, err := colCompiled.Execute(ctx)
			columnarPreFilterStatsHook.Store(nil)
			if err != nil {
				t.Fatalf("exec col: %v", err)
			}
			if tc.expectGranPruned && preStats.PreFilterGranulesPruned == 0 {
				t.Fatalf("expected PreFilterGranulesPruned > 0, got stats=%+v", preStats)
			}
			assertW13RowsParity(t, tc.name, colRes.Rows, rowRes.Rows)
		})
	}
}

// TestW13_DictEvalPart_WorkerCodeCountsSlabResizeParity reproduces the exact
// dense(1024) -> sparse(300) -> dense(1024) slab-reuse sequence on a single
// worker (Workers=1) to verify stale tail counters are never leaked across
// parts with differing dictionary cardinalities.
func TestW13_DictEvalPart_WorkerCodeCountsSlabResizeParity(t *testing.T) {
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

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "slab_row",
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
				{"name": "tenant_id", "path": "tenant_id", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "ref_url", "path": "ref_url", "value_type": "string", "dictionary": true, "owner": "typed_column_part"}
			]
		}
	}`
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(colJSON), &colOpts); err != nil {
		t.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "slab_col", Options: colOpts}); err != nil {
		t.Fatalf("create col col: %v", err)
	}
	rowCol, _ := mgr.OpenCollection("slab_row")
	colCol, _ := mgr.OpenCollection("slab_col")

	// Part 0: dense, 1024 distinct strings, all rows match tenant_id=62.
	// Part 1: sparse, 300 distinct strings, only 10 rows match tenant_id=62 (10*4 < 300 -> useSparse=true).
	// Part 2: dense, 1024 distinct strings (distinct from Part 0), all rows match tenant_id=62.
	// Part 3: sparse, 1024 distinct strings, only 20 rows match tenant_id=62 (20*4 < 1024 -> useSparse=true).
	partSpecs := []struct {
		rows      int
		dictCard  int
		matchRows int
		prefix    string
	}{
		{rows: 2048, dictCard: 1024, matchRows: 2048, prefix: "p0"},
		{rows: 600, dictCard: 300, matchRows: 10, prefix: "p1"},
		{rows: 2048, dictCard: 1024, matchRows: 2048, prefix: "p2"},
		{rows: 2048, dictCard: 1024, matchRows: 20, prefix: "p3"},
	}
	for p, ps := range partSpecs {
		ids := make([][]byte, ps.rows)
		docs := make([][]byte, ps.rows)
		for i := 0; i < ps.rows; i++ {
			ids[i] = []byte(fmt.Sprintf("p%d-r%05d", p, i))
			tid := int64(10)
			if i < ps.matchRows {
				tid = 62
			}
			u := fmt.Sprintf("https://%s-host-%04d.example.com/item/%d", ps.prefix, i%ps.dictCard, i%ps.dictCard)
			docs[i] = []byte(fmt.Sprintf(`{"tenant_id":%d,"ref_url":%q}`, tid, u))
		}
		if _, err := rowCol.InsertBatch(ids, docs); err != nil {
			t.Fatalf("rowCol.InsertBatch p%d: %v", p, err)
		}
		if _, err := colCol.InsertBatch(ids, docs); err != nil {
			t.Fatalf("colCol.InsertBatch p%d: %v", p, err)
		}
	}

	ctx := context.Background()
	hostKeyExpr := Call("REGEXP_REPLACE", Field("ref_url"), Lit(StringValue(clickBenchURLHostPattern)), Lit(StringValue(`\1`)))
	lenRefExpr := Call("LENGTH", Field("ref_url"))
	qOpts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 1}

	plans := []struct {
		name string
		plan QueryPlan
	}{
		{
			name: "DirectDictKey",
			plan: QueryPlan{
				Filter: Eq(Field("tenant_id"), Lit(Int64Value(62))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "ref_url", Expr: Field("ref_url")}},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "avg_l", Op: AggAvg, Expr: lenRefExpr},
					},
				},
				OrderBy: []OrderBySpec{{Expr: Field("ref_url")}},
			},
		},
		{
			name: "RegexpDictKey",
			plan: QueryPlan{
				Filter: Eq(Field("tenant_id"), Lit(Int64Value(62))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: hostKeyExpr}},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "avg_l", Op: AggAvg, Expr: lenRefExpr},
						{Name: "mn", Op: AggMin, Expr: Field("ref_url")},
					},
				},
				OrderBy: []OrderBySpec{{Expr: Field("k")}},
			},
		},
	}

	for _, tc := range plans {
		t.Run(tc.name, func(t *testing.T) {
			rc, err := Compile(rowCol, mgr, tc.plan, qOpts)
			if err != nil {
				t.Fatalf("compile row: %v", err)
			}
			want, err := rc.Execute(ctx)
			if err != nil {
				t.Fatalf("exec row: %v", err)
			}
			cc, err := Compile(colCol, mgr, tc.plan, qOpts)
			if err != nil {
				t.Fatalf("compile col: %v", err)
			}
			got, err := cc.Execute(ctx)
			if err != nil {
				t.Fatalf("exec col: %v", err)
			}
			assertW13RowsParity(t, tc.name, got.Rows, want.Rows)
		})
	}
}

func TestW13_MultiKeyBoundAndPhase2TagParity(t *testing.T) {
	fix := openMKTestFixture(t, 4, 2000, true, false, 0)
	defer fix.cleanup()

	qOpts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2}
	srcCaseEq2 := Call("CASE",
		And(Eq(Field("cond_a"), Lit(Int64Value(0))), Eq(Field("cond_b"), Lit(Int64Value(0)))),
		Field("ref_url"),
		Lit(StringValue("")),
	)
	srcCaseEq1 := Call("CASE",
		Eq(Field("cond_a"), Lit(Int64Value(0))),
		Lit(StringValue("direct")),
		Field("ref_url"),
	)

	runMKParityCase(t, fix, "ConditionalEq2_ThenCol_ElseConst_CountStar_HighCard", QueryPlan{
		Filter: mkAnd(
			Eq(Field("tenant_id"), Lit(Int64Value(62))),
			Gte(Field("day_num"), Lit(Int64Value(1))),
			Lte(Field("day_num"), Lit(Int64Value(31))),
			Eq(Field("flag_a"), Lit(Int64Value(0))),
		),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "k_int1", Expr: Field("k_int1")},
				{Name: "k_int2", Expr: Field("k_int2")},
				{Name: "k_int3", Expr: Field("k_int3")},
				{Name: "src", Expr: srcCaseEq2},
				{Name: "dst", Expr: Field("path_url")},
			},
			Aggs: []AggSpec{
				{Name: "pageviews", Op: AggCountStar},
			},
		},
		OrderBy: []OrderBySpec{
			{Expr: Field("pageviews"), Desc: true},
			{Expr: Field("k_int1")},
			{Expr: Field("k_int2")},
			{Expr: Field("k_int3")},
			{Expr: Field("src")},
			{Expr: Field("dst")},
		},
		Limit:  20,
		Offset: 5,
	}, qOpts, true)

	runMKParityCase(t, fix, "ConditionalEq1_ThenConst_ElseCol_CountStar", QueryPlan{
		Filter: Eq(Field("tenant_id"), Lit(Int64Value(62))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "k_int2", Expr: Field("k_int2")},
				{Name: "src", Expr: srcCaseEq1},
				{Name: "dst", Expr: Field("path_url")},
			},
			Aggs: []AggSpec{
				{Name: "c", Op: AggCountStar},
			},
		},
		OrderBy: []OrderBySpec{
			{Expr: Field("c"), Desc: true},
			{Expr: Field("k_int2")},
			{Expr: Field("src")},
			{Expr: Field("dst")},
		},
		Limit: 25,
	}, qOpts, true)

	runMKParityCase(t, fix, "ConditionalEq2_GeneralAggs_SumAvg", QueryPlan{
		Filter: Eq(Field("tenant_id"), Lit(Int64Value(62))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "k_int2", Expr: Field("k_int2")},
				{Name: "src", Expr: srcCaseEq2},
			},
			Aggs: []AggSpec{
				{Name: "c", Op: AggCountStar},
				{Name: "sm", Op: AggSum, Expr: Field("metric_i")},
				{Name: "av", Op: AggAvg, Expr: Field("metric_i")},
			},
		},
		Having: Gte(Field("c"), Lit(Int64Value(2))),
		OrderBy: []OrderBySpec{
			{Expr: Field("c"), Desc: true},
			{Expr: Field("k_int2")},
			{Expr: Field("src")},
		},
		Limit: 20,
	}, qOpts, true)
}

// ============================================================================
// Representative Microbenchmarks (A/B Verification for Wave 13 #140)
// ============================================================================

func BenchmarkW13_Int64KeyDictLen_ConstPart(b *testing.B) {
	const (
		rows    = 65536
		dictLen = 4096
	)
	buildBatch := func(allASCII, withRuneLens bool) *collections.ProjectedColumnBatch {
		var arena []byte
		offs := make([]uint32, 1, dictLen+1)
		var runeLens []uint32
		for i := 0; i < dictLen; i++ {
			var s string
			if allASCII {
				s = fmt.Sprintf("https://example.com/item/%06d?ref=bench&k=%d", i, i%97)
			} else {
				s = fmt.Sprintf("https://пример.рф/страница/%06d?k=%d", i, i%97)
			}
			arena = append(arena, s...)
			offs = append(offs, uint32(len(arena)))
			if withRuneLens {
				runeLens = append(runeLens, uint32(utf8.RuneCountInString(s)))
			}
		}
		keys := make([]int64, rows)
		codes := make([]int64, rows)
		for r := 0; r < rows; r++ {
			keys[r] = 62 // constant-part Min == Max
			codes[r] = int64((r * 2654435761) & (dictLen - 1))
		}
		return &collections.ProjectedColumnBatch{
			Rows: rows,
			Columns: []collections.ProjectedColumnSlice{
				{Name: "CounterID", Kind: collections.ProjectedColumnInt64, Int64s: keys},
				{
					Name:          "URL",
					Kind:          collections.ProjectedColumnString,
					DictArena:     arena,
					DictOffsets:   offs,
					DictCodes:     codes,
					DictAllASCII:  allASCII,
					DictValidUTF8: true,
					DictRuneLens:  runeLens,
				},
			},
		}
	}

	plan := columnarDictEvalPlan{
		keyKind: dictEvalKeyField,
		keySlot: 0,
		aggs: []dictEvalAggSpec{
			{op: AggAvg, kind: dictEvalAggLength, colSlot: 1},
			{op: AggCountStar, kind: dictEvalAggCountStar, colSlot: -1},
		},
		hasLenAgg: true,
	}
	spec := []compiledAggSpec{{op: AggAvg}, {op: AggCountStar}}
	ctx := context.Background()

	runSub := func(b *testing.B, allASCII, withRuneLens bool) {
		batch := buildBatch(allASCII, withRuneLens)
		scr := &ExecutorScratch{GroupKeys: make([]Value, 1)}
		b.ResetTimer()
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			tbl := mustNewTestArenaGroupTable(b, 1, spec)
			if ok, err := accumulateInt64KeyDictLenPart(ctx, batch, plan, false, nil, tbl, scr); err != nil || !ok {
				b.Fatalf("ok=%v err=%v", ok, err)
			}
		}
	}

	b.Run("ConstPart_ASCIIFlat", func(b *testing.B) { runSub(b, true, false) })
	b.Run("ConstPart_UTF8_DictRuneLens", func(b *testing.B) { runSub(b, false, true) })
	b.Run("ConstPart_UTF8_NoRuneLens", func(b *testing.B) { runSub(b, false, false) })
}

func BenchmarkW13_DictEvalPart_PreFilterGranuleLazyMinMax(b *testing.B) {
	mgr, _, colCol := openW13DictEvalFixture(b, 4, 32768)

	ctx := context.Background()
	hostKeyExpr := Call("REGEXP_REPLACE", Field("ref_url"), Lit(StringValue(clickBenchURLHostPattern)), Lit(StringValue(`\1`)))
	lenRefExpr := Call("LENGTH", Field("ref_url"))
	plan := QueryPlan{
		Filter: And(Eq(Field("tenant_id"), Lit(Int64Value(62))), Neq(Field("ref_url"), Lit(StringValue("")))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "k", Expr: hostKeyExpr}},
			Aggs: []AggSpec{
				{Name: "avg_l", Op: AggAvg, Expr: lenRefExpr},
				{Name: "c", Op: AggCountStar},
				{Name: "mn", Op: AggMin, Expr: Field("ref_url")},
			},
		},
		Having:  Gt(Field("c"), Lit(Int64Value(2))),
		OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}, {Expr: Field("k")}},
		Limit:   25,
	}
	qOpts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4}
	compiled, err := Compile(colCol, mgr, plan, qOpts)
	if err != nil {
		b.Fatalf("Compile: %v", err)
	}
	// Warm block cache.
	if _, err := compiled.Execute(ctx); err != nil {
		b.Fatalf("warmup: %v", err)
	}
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := compiled.Execute(ctx); err != nil {
			b.Fatalf("exec: %v", err)
		}
	}
}

func BenchmarkW13_MultiKeyConditionalGroupBy(b *testing.B) {
	fix := openMKTestFixture(b, 4, 16384, true, false, 0)
	defer fix.cleanup()

	ctx := context.Background()
	srcCaseEq2 := Call("CASE",
		And(Eq(Field("cond_a"), Lit(Int64Value(0))), Eq(Field("cond_b"), Lit(Int64Value(0)))),
		Field("ref_url"),
		Lit(StringValue("")),
	)
	plan := QueryPlan{
		Filter: mkAnd(
			Eq(Field("tenant_id"), Lit(Int64Value(62))),
			Gte(Field("day_num"), Lit(Int64Value(1))),
			Lte(Field("day_num"), Lit(Int64Value(31))),
			Eq(Field("flag_a"), Lit(Int64Value(0))),
		),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "k_int1", Expr: Field("k_int1")},
				{Name: "k_int2", Expr: Field("k_int2")},
				{Name: "k_int3", Expr: Field("k_int3")},
				{Name: "src", Expr: srcCaseEq2},
				{Name: "dst", Expr: Field("path_url")},
			},
			Aggs: []AggSpec{
				{Name: "pageviews", Op: AggCountStar},
			},
		},
		OrderBy: []OrderBySpec{
			{Expr: Field("pageviews"), Desc: true},
			{Expr: Field("k_int1")},
			{Expr: Field("k_int2")},
			{Expr: Field("k_int3")},
			{Expr: Field("src")},
			{Expr: Field("dst")},
		},
		Limit:  10,
		Offset: 5,
	}
	qOpts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4}
	multiKeyFastForceDisable.Store(false)
	compiled, err := Compile(fix.colCol, fix.mgr, plan, qOpts)
	if err != nil {
		b.Fatalf("Compile: %v", err)
	}
	// Warm block cache.
	if _, err := compiled.Execute(ctx); err != nil {
		b.Fatalf("warmup: %v", err)
	}
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := compiled.Execute(ctx); err != nil {
			b.Fatalf("exec: %v", err)
		}
	}
}
