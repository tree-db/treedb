package query

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"os/exec"
	"reflect"
	"testing"
	"unicode/utf8"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

func TestW15B_FindSingleDictNeqExclCode(t *testing.T) {
	makeFlatCol := func(entries []string, sorted bool) *collections.ProjectedColumnSlice {
		var arena []byte
		offs := make([]uint32, 1, len(entries)+1)
		for _, s := range entries {
			arena = append(arena, s...)
			offs = append(offs, uint32(len(arena)))
		}
		return &collections.ProjectedColumnSlice{
			Kind:        collections.ProjectedColumnString,
			DictArena:   arena,
			DictOffsets: offs,
			DictSorted:  sorted,
		}
	}

	t.Run("CachedLUT", func(t *testing.T) {
		col := makeFlatCol([]string{"a", "", "b"}, false)
		if code, ok := findSingleDictNeqExclCode(col, []byte(""), []uint8{1, 1, 1}); !ok || code != -1 {
			t.Fatalf("absent LUT: got (%d, %v), want (-1, true)", code, ok)
		}
		if code, ok := findSingleDictNeqExclCode(col, []byte(""), []uint8{1, 0, 1}); !ok || code != 1 {
			t.Fatalf("single LUT: got (%d, %v), want (1, true)", code, ok)
		}
		if _, ok := findSingleDictNeqExclCode(col, []byte(""), []uint8{0, 1, 0}); ok {
			t.Fatalf("duplicate LUT: expected ok=false")
		}
	})

	t.Run("FlatUnsorted", func(t *testing.T) {
		col := makeFlatCol([]string{"beta", "", "alpha", "foo"}, false)
		if code, ok := findSingleDictNeqExclCode(col, []byte(""), nil); !ok || code != 1 {
			t.Fatalf("empty present: got (%d, %v), want (1, true)", code, ok)
		}
		if code, ok := findSingleDictNeqExclCode(col, []byte("foo"), nil); !ok || code != 3 {
			t.Fatalf("foo present: got (%d, %v), want (3, true)", code, ok)
		}
		if code, ok := findSingleDictNeqExclCode(col, []byte("missing"), nil); !ok || code != -1 {
			t.Fatalf("missing: got (%d, %v), want (-1, true)", code, ok)
		}
		dupEmpty := makeFlatCol([]string{"", "a", ""}, false)
		if _, ok := findSingleDictNeqExclCode(dupEmpty, []byte(""), nil); ok {
			t.Fatalf("dup empty: expected ok=false")
		}
		dupFoo := makeFlatCol([]string{"foo", "a", "foo"}, false)
		if _, ok := findSingleDictNeqExclCode(dupFoo, []byte("foo"), nil); ok {
			t.Fatalf("dup foo: expected ok=false")
		}
	})

	t.Run("FlatSorted", func(t *testing.T) {
		col := makeFlatCol([]string{"alpha", "beta", "foo", "zeta"}, true)
		if code, ok := findSingleDictNeqExclCode(col, []byte("foo"), nil); !ok || code != 2 {
			t.Fatalf("sorted present: got (%d, %v), want (2, true)", code, ok)
		}
		if code, ok := findSingleDictNeqExclCode(col, []byte("gamma"), nil); !ok || code != -1 {
			t.Fatalf("sorted absent: got (%d, %v), want (-1, true)", code, ok)
		}
		dupSorted := makeFlatCol([]string{"alpha", "foo", "foo", "zeta"}, true)
		if _, ok := findSingleDictNeqExclCode(dupSorted, []byte("foo"), nil); ok {
			t.Fatalf("sorted dup: expected ok=false")
		}
	})

	t.Run("DictBytesAndDictString", func(t *testing.T) {
		bytesCol := &collections.ProjectedColumnSlice{
			Kind:      collections.ProjectedColumnString,
			DictBytes: [][]byte{[]byte("x"), []byte("foo"), []byte("y")},
		}
		if code, ok := findSingleDictNeqExclCode(bytesCol, []byte("foo"), nil); !ok || code != 1 {
			t.Fatalf("DictBytes: got (%d, %v), want (1, true)", code, ok)
		}
		if code, ok := findSingleDictNeqExclCode(bytesCol, []byte("zzz"), nil); !ok || code != -1 {
			t.Fatalf("DictBytes absent: got (%d, %v), want (-1, true)", code, ok)
		}
		strCol := &collections.ProjectedColumnSlice{
			Kind: collections.ProjectedColumnString,
			Dict: []string{"x", "foo", "y"},
		}
		if code, ok := findSingleDictNeqExclCode(strCol, []byte("foo"), nil); !ok || code != 1 {
			t.Fatalf("DictString: got (%d, %v), want (1, true)", code, ok)
		}
		if code, ok := findSingleDictNeqExclCode(strCol, []byte("zzz"), nil); !ok || code != -1 {
			t.Fatalf("DictString absent: got (%d, %v), want (-1, true)", code, ok)
		}
	})
}

func TestW15B_FusedDictNeq_UnitParity(t *testing.T) {
	ctx := context.Background()

	type dictVariant struct {
		name      string
		entries   []string
		mode      string // "flat", "bytes", "string"
		allASCII  bool
		validUTF8 bool
		withLens  bool
		sorted    bool
	}
	variants := []dictVariant{
		{
			name:      "ASCII_Flat_EmptyPresent",
			entries:   []string{"", "https://a.example.com/1", "https://foo.example.com/excl", "short"},
			mode:      "flat",
			allASCII:  true,
			validUTF8: true,
		},
		{
			name:      "ASCII_Flat_EmptyAbsent_Sorted",
			entries:   []string{"alpha", "https://a.example.com/1", "https://foo.example.com/excl", "zeta"},
			mode:      "flat",
			allASCII:  true,
			validUTF8: true,
			sorted:    true,
		},
		{
			name:      "UTF8_WithDictRuneLens",
			entries:   []string{"", "https://пример.рф/путь", "https://foo.example.com/excl", "日本語テスト/🚀"},
			mode:      "flat",
			allASCII:  false,
			validUTF8: true,
			withLens:  true,
		},
		{
			name:      "UTF8_NoDictRuneLens",
			entries:   []string{"", "https://пример.рф/путь", "https://foo.example.com/excl", "日本語テスト/🚀"},
			mode:      "flat",
			allASCII:  false,
			validUTF8: true,
			withLens:  false,
		},
		{
			name:      "MalformedUTF8",
			entries:   []string{"", "ok", "bad-\xff-\xfe-utf8", "café-\xc3"},
			mode:      "flat",
			allASCII:  false,
			validUTF8: false,
		},
		{
			name:      "DictBytes_UTF8",
			entries:   []string{"", "café", "https://foo.example.com/excl", "🚀"},
			mode:      "bytes",
			allASCII:  false,
			validUTF8: true,
		},
		{
			name:      "DictString_UTF8",
			entries:   []string{"", "café", "https://foo.example.com/excl", "🚀"},
			mode:      "string",
			allASCII:  false,
			validUTF8: true,
		},
		{
			name:      "SingleEntryAllExcluded",
			entries:   []string{""},
			mode:      "flat",
			allASCII:  true,
			validUTF8: true,
		},
	}

	buildDictCol := func(v dictVariant, name string, codes []int64, valid, missing []bool) collections.ProjectedColumnSlice {
		col := collections.ProjectedColumnSlice{
			Name:          name,
			Kind:          collections.ProjectedColumnString,
			DictCodes:     codes,
			DictAllASCII:  v.allASCII,
			DictValidUTF8: v.validUTF8,
			DictSorted:    v.sorted,
			Valid:         valid,
			Missing:       missing,
		}
		switch v.mode {
		case "flat":
			var arena []byte
			offs := make([]uint32, 1, len(v.entries)+1)
			for _, s := range v.entries {
				arena = append(arena, s...)
				offs = append(offs, uint32(len(arena)))
				if v.withLens {
					col.DictRuneLens = append(col.DictRuneLens, uint32(utf8.RuneCountInString(s)))
				}
			}
			col.DictArena = arena
			col.DictOffsets = offs
		case "bytes":
			col.DictBytes = make([][]byte, len(v.entries))
			for i, s := range v.entries {
				col.DictBytes[i] = []byte(s)
			}
		case "string":
			col.Dict = append([]string(nil), v.entries...)
		}
		return col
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
			name: "CountStarAndSum_Reversed",
			aggs: []dictEvalAggSpec{
				{op: AggCountStar, kind: dictEvalAggCountStar, colSlot: -1},
				{op: AggSum, kind: dictEvalAggLength, colSlot: 1},
			},
			spec: []compiledAggSpec{{op: AggCountStar}, {op: AggSum}},
		},
		{
			name: "AvgOnly",
			aggs: []dictEvalAggSpec{
				{op: AggAvg, kind: dictEvalAggLength, colSlot: 1},
			},
			spec: []compiledAggSpec{{op: AggAvg}},
		},
		{
			name: "AllAggs_MinMaxCount",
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

	targets := []string{"", "https://foo.example.com/excl", "not-in-dict"}

	for _, v := range variants {
		for _, target := range targets {
			for _, nullableURL := range []bool{false, true} {
				for _, nullableKey := range []bool{false, true} {
					for _, withVis := range []bool{false, true} {
						for _, withCachedLUT := range []bool{false, true} {
							const rows = 300
							keys := make([]int64, rows)
							codes := make([]int64, rows)
							for r := 0; r < rows; r++ {
								// Clustered runs of keys to exercise 1-register prevKey coalescing.
								keys[r] = int64((r / 17) % 7)
								codes[r] = int64((r * 7) % len(v.entries))
							}
							// Include out-of-range codes on a couple rows to verify exact parity.
							codes[13] = -1
							codes[29] = int64(len(v.entries))

							var urlValid, urlMissing []bool
							if nullableURL {
								urlValid = make([]bool, rows)
								urlMissing = make([]bool, rows)
								for r := 0; r < rows; r++ {
									urlValid[r] = r%11 != 0
									urlMissing[r] = r%19 == 0
								}
							}
							var keyValid, keyMissing []bool
							if nullableKey {
								keyValid = make([]bool, rows)
								keyMissing = make([]bool, rows)
								for r := 0; r < rows; r++ {
									keyValid[r] = r%13 != 0
									keyMissing[r] = r%23 == 0
								}
							}
							var vis []bool
							if withVis {
								vis = make([]bool, rows)
								for r := 0; r < rows; r++ {
									vis[r] = r%5 != 0
								}
							}

							batch := &collections.ProjectedColumnBatch{
								Rows:    rows,
								Visible: vis,
								Columns: []collections.ProjectedColumnSlice{
									{
										Name:    "CounterID",
										Kind:    collections.ProjectedColumnInt64,
										Int64s:  keys,
										Valid:   keyValid,
										Missing: keyMissing,
									},
									buildDictCol(v, "URL", codes, urlValid, urlMissing),
								},
							}
							preds := []columnarFastPred{
								{kind: colPredDictNeq, slotIdx: 1, strVal: []byte(target)},
							}

							var cachedLUTs [][]uint8
							var cachedOrder []int
							if withCachedLUT {
								var scratchLUT []uint8
								luts, order, _, impossible := buildActiveDictPredLUTs(batch, preds, &scratchLUT, NullSemanticsSQL)
								if !impossible {
									cachedLUTs = luts
									cachedOrder = order
								}
							}

							for _, ps := range plans {
								plan := columnarDictEvalPlan{
									keyKind:   dictEvalKeyField,
									keySlot:   0,
									aggs:      ps.aggs,
									hasLenAgg: true,
								}
								// Reference: standard mask + accumulateInt64KeyDictLenPart.
								refTbl := mustNewTestArenaGroupTable(t, 1, ps.spec)
								refScr := &ExecutorScratch{GroupKeys: make([]Value, 1)}
								var lutScratch []uint8
								matched, ok := evalColumnarDictFilterMask(batch, preds, nil, &lutScratch, NullSemanticsSQL)
								if !ok {
									t.Fatalf("evalColumnarDictFilterMask failed unexpectedly")
								}
								if len(matched) > 0 {
									if handled, err := accumulateInt64KeyDictLenPart(ctx, batch, plan, true, matched, refTbl, refScr); err != nil || !handled {
										t.Fatalf("ref accumulateInt64KeyDictLenPart: handled=%v err=%v", handled, err)
									}
								}

								// Fused path.
								gotTbl := mustNewTestArenaGroupTable(t, 1, ps.spec)
								gotScr := &ExecutorScratch{GroupKeys: make([]Value, 1)}
								beforeHits := fusedDictNeqFastPathHits.Load()
								handled, err := tryAccumulateColumnarDictEvalFusedNeqPart(ctx, batch, plan, preds, cachedLUTs, cachedOrder, NullSemanticsSQL, gotTbl, gotScr)
								if err != nil || !handled {
									t.Fatalf("%s target=%q nullURL=%v nullKey=%v vis=%v lut=%v %s: handled=%v err=%v",
										v.name, target, nullableURL, nullableKey, withVis, withCachedLUT, ps.name, handled, err)
								}
								if fusedDictNeqFastPathHits.Load() <= beforeHits {
									t.Fatalf("expected fusedDictNeqFastPathHits to increment")
								}

								assertArenaGroupTablesEqual(t, fmt.Sprintf("%s/t=%q/nU=%v/nK=%v/vis=%v/lut=%v/%s",
									v.name, target, nullableURL, nullableKey, withVis, withCachedLUT, ps.name), gotTbl, refTbl)
							}
						}
					}
				}
			}
		}
	}

	// Verify duplicate dictionary entries matching target fall back cleanly (handled=false, err=nil).
	t.Run("DuplicateDictFallback", func(t *testing.T) {
		batch := &collections.ProjectedColumnBatch{
			Rows: 4,
			Columns: []collections.ProjectedColumnSlice{
				{Name: "CounterID", Kind: collections.ProjectedColumnInt64, Int64s: []int64{1, 1, 2, 2}},
				{
					Name:         "URL",
					Kind:         collections.ProjectedColumnString,
					DictBytes:    [][]byte{[]byte(""), []byte("abc"), []byte("")},
					DictCodes:    []int64{0, 1, 2, 1},
					DictAllASCII: true,
				},
			},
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
		preds := []columnarFastPred{{kind: colPredDictNeq, slotIdx: 1, strVal: []byte("")}}
		tbl := mustNewTestArenaGroupTable(t, 1, []compiledAggSpec{{op: AggAvg}, {op: AggCountStar}})
		scr := &ExecutorScratch{GroupKeys: make([]Value, 1)}
		handled, err := tryAccumulateColumnarDictEvalFusedNeqPart(ctx, batch, plan, preds, nil, nil, NullSemanticsSQL, tbl, scr)
		if err != nil || handled {
			t.Fatalf("duplicate dict entries: got handled=%v err=%v, want (false, nil)", handled, err)
		}
	})

	// Verify non-SQL NullSemantics with nullable filter column falls back cleanly.
	t.Run("NonSQLNullSemanticsFallback", func(t *testing.T) {
		batch := &collections.ProjectedColumnBatch{
			Rows: 4,
			Columns: []collections.ProjectedColumnSlice{
				{Name: "CounterID", Kind: collections.ProjectedColumnInt64, Int64s: []int64{1, 1, 2, 2}},
				{
					Name:         "URL",
					Kind:         collections.ProjectedColumnString,
					DictBytes:    [][]byte{[]byte(""), []byte("abc")},
					DictCodes:    []int64{0, 1, 1, 1},
					DictAllASCII: true,
					Valid:        []bool{true, false, true, true},
				},
			},
		}
		plan := columnarDictEvalPlan{
			keyKind:   dictEvalKeyField,
			keySlot:   0,
			aggs:      []dictEvalAggSpec{{op: AggAvg, kind: dictEvalAggLength, colSlot: 1}},
			hasLenAgg: true,
		}
		preds := []columnarFastPred{{kind: colPredDictNeq, slotIdx: 1, strVal: []byte("")}}
		tbl := mustNewTestArenaGroupTable(t, 1, []compiledAggSpec{{op: AggAvg}})
		scr := &ExecutorScratch{GroupKeys: make([]Value, 1)}
		handled, err := tryAccumulateColumnarDictEvalFusedNeqPart(ctx, batch, plan, preds, nil, nil, NullSemanticsMongo, tbl, scr)
		if err != nil || handled {
			t.Fatalf("non-SQL null semantics: got handled=%v err=%v, want (false, nil)", handled, err)
		}
	})

	// Verify filter on a different dict column than length(...) (general fused path).
	t.Run("DifferentFilterColumn", func(t *testing.T) {
		batch := &collections.ProjectedColumnBatch{
			Rows: 6,
			Columns: []collections.ProjectedColumnSlice{
				{Name: "CounterID", Kind: collections.ProjectedColumnInt64, Int64s: []int64{10, 10, 10, 20, 20, 20}},
				{
					Name:          "URL",
					Kind:          collections.ProjectedColumnString,
					DictBytes:     [][]byte{[]byte("a"), []byte("hello"), []byte("привет")},
					DictCodes:     []int64{0, 1, 2, 1, 2, 0},
					DictValidUTF8: true,
				},
				{
					Name:         "Referer",
					Kind:         collections.ProjectedColumnString,
					DictBytes:    [][]byte{[]byte(""), []byte("ref1")},
					DictCodes:    []int64{0, 1, 1, 0, 1, 1},
					DictAllASCII: true,
				},
			},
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
		preds := []columnarFastPred{{kind: colPredDictNeq, slotIdx: 2, strVal: []byte("")}}
		spec := []compiledAggSpec{{op: AggAvg}, {op: AggCountStar}}

		refTbl := mustNewTestArenaGroupTable(t, 1, spec)
		refScr := &ExecutorScratch{GroupKeys: make([]Value, 1)}
		var lutScratch []uint8
		matched, ok := evalColumnarDictFilterMask(batch, preds, nil, &lutScratch, NullSemanticsSQL)
		if !ok {
			t.Fatalf("evalColumnarDictFilterMask failed")
		}
		if handled, err := accumulateInt64KeyDictLenPart(ctx, batch, plan, true, matched, refTbl, refScr); err != nil || !handled {
			t.Fatalf("ref: handled=%v err=%v", handled, err)
		}

		gotTbl := mustNewTestArenaGroupTable(t, 1, spec)
		gotScr := &ExecutorScratch{GroupKeys: make([]Value, 1)}
		if handled, err := tryAccumulateColumnarDictEvalFusedNeqPart(ctx, batch, plan, preds, nil, nil, NullSemanticsSQL, gotTbl, gotScr); err != nil || !handled {
			t.Fatalf("got: handled=%v err=%v", handled, err)
		}
		assertArenaGroupTablesEqual(t, "DifferentFilterColumn", gotTbl, refTbl)
	})
}

func assertArenaGroupTablesEqual(t *testing.T, label string, got, want *arenaGroupTable) {
	t.Helper()
	if len(got.entries) != len(want.entries) {
		t.Fatalf("%s: groups=%d want %d", label, len(got.entries), len(want.entries))
	}
	numAggs := len(want.aggSpecs)
	type keyTag struct {
		isNull bool
		val    int64
	}
	wantMap := make(map[keyTag]int, len(want.entries))
	for i := range want.entries {
		kv := want.entries[i].keys[0]
		wantMap[keyTag{isNull: kv.Kind == KindNull, val: kv.I64}] = i
	}
	for i := range got.entries {
		kv := got.entries[i].keys[0]
		wi, ok := wantMap[keyTag{isNull: kv.Kind == KindNull, val: kv.I64}]
		if !ok {
			t.Fatalf("%s: unexpected group key %+v", label, kv)
		}
		for ai := 0; ai < numAggs; ai++ {
			gv := got.finalizeAgg(&got.aggs[i*numAggs+ai])
			wv := want.finalizeAgg(&want.aggs[wi*numAggs+ai])
			if gv.Kind != wv.Kind {
				t.Fatalf("%s: key=%+v agg[%d] kind=%v want %v", label, kv, ai, gv.Kind, wv.Kind)
			}
			switch gv.Kind {
			case KindNull:
			case KindInt64:
				if gv.I64 != wv.I64 {
					t.Fatalf("%s: key=%+v agg[%d] i64=%d want %d", label, kv, ai, gv.I64, wv.I64)
				}
			case KindFloat64:
				if math.Abs(gv.F64-wv.F64) > 1e-9 {
					t.Fatalf("%s: key=%+v agg[%d] f64=%v want %v", label, kv, ai, gv.F64, wv.F64)
				}
			default:
				if !reflect.DeepEqual(gv, wv) {
					t.Fatalf("%s: key=%+v agg[%d] val=%v want %v", label, kv, ai, gv, wv)
				}
			}
		}
	}
}

func openW15BQ27Fixture(tb testing.TB) (*collections.Collection, *collections.Collection) {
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
		Name:    "q27_row",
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
				{"name": "CounterID", "path": "CounterID", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "URL", "path": "URL", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"}
			]
		}
	}`
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(colJSON), &colOpts); err != nil {
		tb.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "q27_col", Options: colOpts}); err != nil {
		tb.Fatalf("create col col: %v", err)
	}
	rowCol, err := mgr.OpenCollection("q27_row")
	if err != nil {
		tb.Fatalf("open row col: %v", err)
	}
	colCol, err := mgr.OpenCollection("q27_col")
	if err != nil {
		tb.Fatalf("open col col: %v", err)
	}

	insertPart := func(ids, docs [][]byte) {
		if _, err := rowCol.InsertBatch(ids, docs); err != nil {
			tb.Fatalf("rowCol.InsertBatch: %v", err)
		}
		if _, err := colCol.InsertBatch(ids, docs); err != nil {
			tb.Fatalf("colCol.InsertBatch: %v", err)
		}
	}

	// Part 0: ASCII-only URLs WITH empty string present, clustered CounterID.
	{
		const n = 2000
		ids := make([][]byte, n)
		docs := make([][]byte, n)
		for i := 0; i < n; i++ {
			ids[i] = []byte(fmt.Sprintf("p0-%06d", i))
			cid := int64(100 + (i/40)%12)
			var u string
			switch i % 25 {
			case 0:
				u = ""
			case 1:
				u = "https://foo.example.com/bar"
			default:
				u = fmt.Sprintf("https://site%02d.example.com/path/%03d", i%17, i%97)
			}
			docs[i] = []byte(fmt.Sprintf(`{"CounterID":%d,"URL":%q}`, cid, u))
		}
		insertPart(ids, docs)
	}

	// Part 1: Mixed UTF-8 URLs with NO empty string (exclCode == -1 for URL <> '').
	{
		const n = 2000
		ids := make([][]byte, n)
		docs := make([][]byte, n)
		for i := 0; i < n; i++ {
			ids[i] = []byte(fmt.Sprintf("p1-%06d", i))
			cid := int64(100 + (i/35)%12)
			var u string
			switch i % 4 {
			case 0:
				u = fmt.Sprintf("https://пример.рф/страница/%03d", i%89)
			case 1:
				u = fmt.Sprintf("https://example.jp/日本語/%03d/🚀", i%53)
			case 2:
				u = "https://foo.example.com/bar"
			default:
				u = fmt.Sprintf("https://ascii.example.com/p/%03d", i%71)
			}
			docs[i] = []byte(fmt.Sprintf(`{"CounterID":%d,"URL":%q}`, cid, u))
		}
		insertPart(ids, docs)
	}

	// Part 2: NULL URLs, Missing URLs, NULL CounterID, empty strings, and deleted rows.
	{
		const n = 1000
		ids := make([][]byte, n)
		docs := make([][]byte, n)
		for i := 0; i < n; i++ {
			ids[i] = []byte(fmt.Sprintf("p2-%06d", i))
			cid := int64(100 + (i/25)%12)
			switch i % 10 {
			case 0:
				docs[i] = []byte(fmt.Sprintf(`{"CounterID":%d,"URL":null}`, cid))
			case 1:
				docs[i] = []byte(fmt.Sprintf(`{"CounterID":%d}`, cid)) // missing URL
			case 2:
				docs[i] = []byte(`{"CounterID":null,"URL":"https://nullkey.example.com/путь"}`)
			case 3:
				docs[i] = []byte(fmt.Sprintf(`{"CounterID":%d,"URL":""}`, cid))
			case 4:
				docs[i] = []byte(fmt.Sprintf(`{"CounterID":%d,"URL":"https://foo.example.com/bar"}`, cid))
			default:
				docs[i] = []byte(fmt.Sprintf(`{"CounterID":%d,"URL":"https://p2.example.com/item/%03d"}`, cid, i%61))
			}
		}
		insertPart(ids, docs)
		// Delete a subset of rows in Part 2 to exercise batch.Visible != nil.
		for i := 0; i < n; i += 7 {
			if err := rowCol.Delete(ids[i]); err != nil {
				tb.Fatalf("rowCol.Delete: %v", err)
			}
			if err := colCol.Delete(ids[i]); err != nil {
				tb.Fatalf("colCol.Delete: %v", err)
			}
		}
	}

	return rowCol, colCol
}

func runW15BQ27EndToEndChecks(t *testing.T) {
	t.Helper()
	rowCol, colCol := openW15BQ27Fixture(t)
	ctx := context.Background()

	lenURLExpr := Call("LENGTH", Field("URL"))
	queries := []struct {
		name string
		plan QueryPlan
	}{
		{
			name: "Q27_EmptyNeq",
			plan: QueryPlan{
				Filter: Neq(Field("URL"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "CounterID", Expr: Field("CounterID")}},
					Aggs: []AggSpec{
						{Name: "l", Op: AggAvg, Expr: lenURLExpr},
						{Name: "c", Op: AggCountStar},
					},
				},
				Having:  Gt(Field("c"), Lit(Int64Value(5))),
				OrderBy: []OrderBySpec{{Expr: Field("l"), Desc: true}, {Expr: Field("CounterID")}},
				Limit:   25,
			},
		},
		{
			name: "Q27_NonEmptyNeq",
			plan: QueryPlan{
				Filter: Neq(Field("URL"), Lit(StringValue("https://foo.example.com/bar"))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "CounterID", Expr: Field("CounterID")}},
					Aggs: []AggSpec{
						{Name: "l", Op: AggAvg, Expr: lenURLExpr},
						{Name: "c", Op: AggCountStar},
					},
				},
				OrderBy: []OrderBySpec{{Expr: Field("CounterID")}},
			},
		},
		{
			name: "Q27_ReversedCountSum",
			plan: QueryPlan{
				Filter: Neq(Field("URL"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "CounterID", Expr: Field("CounterID")}},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "s", Op: AggSum, Expr: lenURLExpr},
					},
				},
				OrderBy: []OrderBySpec{{Expr: Field("CounterID")}},
			},
		},
		{
			name: "Q27_AllLengthAggs",
			plan: QueryPlan{
				Filter: Neq(Field("URL"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "CounterID", Expr: Field("CounterID")}},
					Aggs: []AggSpec{
						{Name: "a", Op: AggAvg, Expr: lenURLExpr},
						{Name: "s", Op: AggSum, Expr: lenURLExpr},
						{Name: "mn", Op: AggMin, Expr: lenURLExpr},
						{Name: "mx", Op: AggMax, Expr: lenURLExpr},
						{Name: "cl", Op: AggCount, Expr: lenURLExpr},
						{Name: "c", Op: AggCountStar},
					},
				},
				OrderBy: []OrderBySpec{{Expr: Field("CounterID")}},
			},
		},
	}

	for _, tc := range queries {
		for _, workers := range []int{1, 4} {
			t.Run(fmt.Sprintf("%s/w%d", tc.name, workers), func(t *testing.T) {
				opts := QueryOptions{Workers: workers, NullSemantics: NullSemanticsSQL}
				rowCompiled, err := Compile(rowCol, nil, tc.plan, opts)
				if err != nil {
					t.Fatalf("Compile(row): %v", err)
				}
				colCompiled, err := Compile(colCol, nil, tc.plan, opts)
				if err != nil {
					t.Fatalf("Compile(col): %v", err)
				}

				wantRes, err := rowCompiled.Execute(ctx)
				if err != nil {
					t.Fatalf("Execute(row): %v", err)
				}
				beforeHits := fusedDictNeqFastPathHits.Load()
				gotRes, err := colCompiled.Execute(ctx)
				if err != nil {
					t.Fatalf("Execute(col): %v", err)
				}
				if fusedDictNeqFastPathHits.Load() <= beforeHits {
					t.Fatalf("expected fusedDictNeqFastPathHits to increment for %s", tc.name)
				}
				if len(gotRes.Rows) != len(wantRes.Rows) {
					t.Fatalf("row count=%d want %d", len(gotRes.Rows), len(wantRes.Rows))
				}
				for i := range wantRes.Rows {
					gr := gotRes.Rows[i].Values
					wr := wantRes.Rows[i].Values
					if len(gr) != len(wr) {
						t.Fatalf("row %d cols=%d want %d", i, len(gr), len(wr))
					}
					for c := range wr {
						if gr[c].Kind != wr[c].Kind {
							t.Fatalf("row %d col %d kind=%v want %v (got=%v want=%v)", i, c, gr[c].Kind, wr[c].Kind, gr, wr)
						}
						if gr[c].Kind == KindFloat64 {
							if math.Abs(gr[c].F64-wr[c].F64) > 1e-9 {
								t.Fatalf("row %d col %d f64=%v want %v", i, c, gr[c].F64, wr[c].F64)
							}
						} else if !reflect.DeepEqual(gr[c], wr[c]) {
							t.Fatalf("row %d col %d val=%v want %v", i, c, gr[c], wr[c])
						}
					}
				}
			})
		}
	}
}

func TestW15B_Q27_FusedNeq_EndToEndParity(t *testing.T) {
	if os.Getenv("TREEDB_W15B_Q27_SUBPROCESS") == "1" {
		runW15BQ27EndToEndChecks(t)
		return
	}
	// Block cache ON (default).
	t.Run("BlockCacheOn", func(t *testing.T) {
		runW15BQ27EndToEndChecks(t)
	})
	// Block cache OFF (subprocess with TREEDB_COLUMN_BLOCK_CACHE_MB=0).
	t.Run("BlockCacheOff", func(t *testing.T) {
		cmd := exec.Command(os.Args[0], "-test.run=^TestW15B_Q27_FusedNeq_EndToEndParity$")
		cmd.Env = append(os.Environ(), "TREEDB_COLUMN_BLOCK_CACHE_MB=0", "TREEDB_W15B_Q27_SUBPROCESS=1")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("block-cache-off subprocess failed: %v\n%s", err, string(out))
		}
	})
}

// ============================================================================
// Realistic Q27-Shape Benchmark (Clustered CounterID, 99.9% URL <> '')
// ============================================================================

func BenchmarkW15B_Q27_FusedDictNeq(b *testing.B) {
	const (
		rows      = 524288
		dictLen   = 16384
		numGroups = 1024
		runLen    = 128 // realistic clustered CounterID runs
	)

	buildBatch := func(allASCII, withRuneLens, emptyPresent bool) *collections.ProjectedColumnBatch {
		var arena []byte
		offs := make([]uint32, 1, dictLen+1)
		var runeLens []uint32
		for i := 0; i < dictLen; i++ {
			var s string
			if i == 0 && emptyPresent {
				s = ""
			} else if allASCII {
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
			keys[r] = int64(((r / runLen) * 31) % numGroups)
			if emptyPresent && r%1000 == 0 {
				codes[r] = 0 // 0.1% empty URLs -> 99.9% selectivity
			} else {
				c := int64((r * 2654435761) & (dictLen - 1))
				if emptyPresent && c == 0 {
					c = 1
				}
				codes[r] = c
			}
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
	preds := []columnarFastPred{{kind: colPredDictNeq, slotIdx: 1, strVal: []byte("")}}
	ctx := context.Background()

	cases := []struct {
		name         string
		allASCII     bool
		withRuneLens bool
		emptyPresent bool
	}{
		{"UTF8_DictRuneLens_EmptyPresent", false, true, true},
		{"UTF8_DictRuneLens_EmptyAbsent", false, true, false},
		{"ASCII_Flat_EmptyPresent", true, false, true},
	}

	for _, tc := range cases {
		batch := buildBatch(tc.allASCII, tc.withRuneLens, tc.emptyPresent)
		var lutScratch []uint8
		luts, order, _, _ := buildActiveDictPredLUTs(batch, preds, &lutScratch, NullSemanticsSQL)

		b.Run(tc.name+"/Baseline_MaskAndAccum", func(b *testing.B) {
			tbl := mustNewTestArenaGroupTable(b, 1, spec)
			scr := &ExecutorScratch{GroupKeys: make([]Value, 1)}
			sel := make([]int, 0, rows)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				matched := evalColumnarDictFilterMaskWithLUTs(batch, preds, luts, order, sel[:0])
				sel = matched[:0]
				if ok, err := accumulateInt64KeyDictLenPart(ctx, batch, plan, true, matched, tbl, scr); err != nil || !ok {
					b.Fatalf("ok=%v err=%v", ok, err)
				}
			}
			b.ReportMetric(float64(rows)*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
		})

		b.Run(tc.name+"/FusedNeq", func(b *testing.B) {
			tbl := mustNewTestArenaGroupTable(b, 1, spec)
			scr := &ExecutorScratch{GroupKeys: make([]Value, 1)}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if ok, err := tryAccumulateColumnarDictEvalFusedNeqPart(ctx, batch, plan, preds, luts, order, NullSemanticsSQL, tbl, scr); err != nil || !ok {
					b.Fatalf("ok=%v err=%v", ok, err)
				}
			}
			b.ReportMetric(float64(rows)*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
		})
	}
}
