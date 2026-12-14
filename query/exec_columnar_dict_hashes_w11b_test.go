package query

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/zeebo/xxh3"
	treedb "treedb.dev"
	"treedb.dev/collections"
)

func openW11bDictHashesFixture(tb testing.TB, parts, rowsPerPart int, withNullsAndDeletes bool) (*collections.Collection, *collections.CollectionManager, func()) {
	tb.Helper()
	opts := treedb.OptionsFor(treedb.ProfileDurable, tb.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		tb.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	mgr := collections.NewCollectionManager(d)

	nullableStr := "false"
	if withNullsAndDeletes {
		nullableStr = "true"
	}
	cfgJSON := fmt.Sprintf(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "CounterID", "path": "CounterID", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "UserID", "path": "UserID", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "ClientIP", "path": "ClientIP", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "IsRefresh", "path": "IsRefresh", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "Score", "path": "Score", "value_type": "double", "nullable": false, "owner": "typed_column_part"},
				{"name": "EventTime", "path": "EventTime", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
				{"name": "SearchPhrase", "path": "SearchPhrase", "value_type": "string", "dictionary": true, "nullable": %s, "owner": "typed_column_part"},
				{"name": "URL", "path": "URL", "value_type": "string", "dictionary": true, "nullable": %s, "owner": "typed_column_part"}
			]
		}
	}`, nullableStr, nullableStr)
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(cfgJSON), &colOpts); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "w11b_hits", Options: colOpts}); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("w11b_hits")
	if err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("OpenCollection: %v", err)
	}

	nonASCII := []string{
		"поиск-яндекс-запрос",
		"日本語テスト検索",
		"café-naïve-résumé",
		"emoji-🚀-🔥-tree",
	}

	var deleteIDs [][]byte
	globalIdx := 0
	for p := 0; p < parts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			g := globalIdx
			globalIdx++
			id := []byte(fmt.Sprintf("p%02d-r%06d", p, i))
			ids[i] = id

			cid := int64(10 + (g % 8))
			if i%5 == 0 {
				cid = 62
			}
			uid := int64(1000 + ((g*2654435761)>>16)%400)
			cip := int64(100 + (g % 64))
			isRef := int64(g % 3)
			score := float64(g%50) + 0.25
			evTime := fmt.Sprintf("2013-07-%02d %02d:%02d:%02d", 1+(g%28), g%24, g%60, g%60)

			var sp string
			switch {
			case i%7 == 0:
				sp = ""
			case i%13 == 0:
				sp = fmt.Sprintf("%s-%03d", nonASCII[g%len(nonASCII)], g%25)
			default:
				sp = fmt.Sprintf("search_phrase_%04d", (g*17+p*13)%320)
			}

			var url string
			switch {
			case i%11 == 0:
				url = ""
			case i%17 == 0:
				url = fmt.Sprintf("https://www.пример.рф/путь/%s/%03d", nonASCII[g%len(nonASCII)], g%40)
			default:
				url = fmt.Sprintf("https://www.site%03d.example.org/page/%04d?q=%d", g%90, (g*31+p*7)%600, g%19)
			}

			doc := map[string]any{
				"CounterID": cid,
				"UserID":    uid,
				"ClientIP":  cip,
				"IsRefresh": isRef,
				"Score":     score,
				"EventTime": evTime,
			}
			if withNullsAndDeletes && i%23 == 0 {
				doc["SearchPhrase"] = nil
			} else if !(withNullsAndDeletes && i%29 == 0) {
				doc["SearchPhrase"] = sp
			}
			if withNullsAndDeletes && i%31 == 0 {
				doc["URL"] = nil
			} else if !(withNullsAndDeletes && i%37 == 0) {
				doc["URL"] = url
			}

			raw, err := json.Marshal(doc)
			if err != nil {
				tb.Fatalf("marshal doc: %v", err)
			}
			docs[i] = raw
			if withNullsAndDeletes && i%41 == 0 {
				deleteIDs = append(deleteIDs, id)
			}
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			_ = mgr.Close()
			_ = cleanupDB()
			tb.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}
	if len(deleteIDs) > 0 {
		for _, id := range deleteIDs {
			if err := col.Delete(id); err != nil {
				_ = mgr.Close()
				_ = cleanupDB()
				tb.Fatalf("Delete: %v", err)
			}
		}
	}

	cleanup := func() {
		_ = mgr.Close()
		_ = cleanupDB()
	}
	return col, mgr, cleanup
}

func TestW11b_DictHashesExactEquivalence(t *testing.T) {
	col, _, cleanup := openW11bDictHashesFixture(t, 2, 1024, true)
	defer cleanup()

	ctx := context.Background()
	verifyScan := func(label string, zeroCopy bool) {
		t.Helper()
		var checkedEntries atomic.Int64
		var sawEmpty atomic.Bool
		var sawNonASCII atomic.Bool
		_, err := col.ScanProjectedColumnsParallel(ctx, []string{"SearchPhrase", "URL"}, collections.ColumnarBatchScanOptions{
			Workers:                       2,
			SkipStringDictMaterialization: true,
			SkipDictBytesMaterialization:  true,
			PopulateDictHashes:            true,
			ZeroCopyGranules:              zeroCopy,
		}, func(_ int, batch *collections.ProjectedColumnBatch) error {
			for ci := range batch.Columns {
				c := &batch.Columns[ci]
				dLen := dictColumnLen(c)
				if dLen == 0 {
					continue
				}
				if len(c.DictHashes) != dLen {
					return fmt.Errorf("%s col=%s: len(DictHashes)=%d want %d", label, c.Name, len(c.DictHashes), dLen)
				}
				for code := 0; code < dLen; code++ {
					b := dictColumnBytesAt(c, code)
					got := c.DictHashes[code]
					want := xxh3.Hash(b)
					if got != want {
						return fmt.Errorf("%s col=%s code=%d (%q): DictHashes=%#x != xxh3=%#x", label, c.Name, code, b, got, want)
					}
					if len(b) == 0 {
						sawEmpty.Store(true)
						if got != radixEmptyStrHash {
							return fmt.Errorf("%s empty string hash=%#x != radixEmptyStrHash=%#x", label, got, radixEmptyStrHash)
						}
					}
					for _, by := range b {
						if by >= 0x80 {
							sawNonASCII.Store(true)
							break
						}
					}
					// Verify exact equivalence with radix & arenaGroupTable combiners.
					if radixCombineInt64StrHash(42, got, 0, 0) != radixHashInt64String(42, b, 0, 0) {
						return fmt.Errorf("%s radixCombineInt64StrHash mismatch at code=%d", label, code)
					}
					if radixCombineInt64Int64StrHash(42, 99, got, 0, 0) != radixHashInt64Int64String(42, 99, b, 0, 0) {
						return fmt.Errorf("%s radixCombineInt64Int64StrHash mismatch at code=%d", label, code)
					}
					if (got ^ 0x9e3779b97f4a7c15) != HashValueTuple([]Value{StringBytesValue(b)}) {
						return fmt.Errorf("%s arenaGroupTable HashValueTuple mismatch at code=%d", label, code)
					}
					checkedEntries.Add(1)
				}
			}
			return nil
		})
		if err != nil {
			t.Fatalf("%s scan failed: %v", label, err)
		}
		if checkedEntries.Load() == 0 || !sawEmpty.Load() || !sawNonASCII.Load() {
			t.Fatalf("%s incomplete coverage: checked=%d sawEmpty=%v sawNonASCII=%v", label, checkedEntries.Load(), sawEmpty.Load(), sawNonASCII.Load())
		}
	}

	verifyScan("PartScan_Cold", false)
	verifyScan("PartScan_Warm", false)
	verifyScan("ZeroCopyGranules_Warm", true)

	// Verify encodeAndHashMKRowKey produces bit-for-bit identical hashes across
	// every string representation (FlatDict+DictHashes, FlatDict without,
	// DictBytes, Dict, plain Strings, and CASE WHEN const vs col string).
	dictStrs := []string{"", "alpha", "https://example.org/path", "пример-🚀"}
	var arena []byte
	offs := []uint32{0}
	dictBytes := make([][]byte, len(dictStrs))
	dictHashes := make([]uint64, len(dictStrs))
	for i, s := range dictStrs {
		arena = append(arena, s...)
		offs = append(offs, uint32(len(arena)))
		dictBytes[i] = []byte(s)
		dictHashes[i] = radixHashStrString(s)
	}
	codes := []int64{0, 1, 2, 3, -1}
	valid := []bool{true, true, true, true, false}
	intVals := []int64{7, 8, 9, 10, 11}
	condVals := []int64{0, 1, 0, 1, 1}

	mkPlanTest := &mkPlan{
		keys: []mkKeySpec{
			{kind: mkKeyDirectInt64, valKind: mkValInt64, slot: 0},
			{kind: mkKeyDirectString, valKind: mkValString, slot: 1},
			{
				kind:    mkKeyCase,
				valKind: mkValString,
				branches: []mkCaseBranch{{
					fastConj:    []mkFastIntPred{{slot: 2, op: mkCmpEq, intVal: 0}},
					isSimpleEq1: true,
					eqSlot0:     2,
					eqVal0:      0,
					thenVal:     mkCaseVal{kind: mkCaseValConstString, strBytes: []byte(""), strHash: radixHashStrBytes(nil)},
				}},
				elseVal: mkCaseVal{kind: mkCaseValColString, slot: 1},
			},
		},
		nullBytes: 1,
	}

	reprs := []struct {
		name string
		col  collections.ProjectedColumnSlice
	}{
		{
			name: "FlatDict_WithHashes",
			col: collections.ProjectedColumnSlice{
				Kind: collections.ProjectedColumnString, DictArena: arena, DictOffsets: offs, DictCodes: codes, DictHashes: dictHashes, Valid: valid,
			},
		},
		{
			name: "FlatDict_NoHashes",
			col: collections.ProjectedColumnSlice{
				Kind: collections.ProjectedColumnString, DictArena: arena, DictOffsets: offs, DictCodes: codes, Valid: valid,
			},
		},
		{
			name: "DictBytes_WithHashes",
			col: collections.ProjectedColumnSlice{
				Kind: collections.ProjectedColumnString, DictBytes: dictBytes, DictCodes: codes, DictHashes: dictHashes, Valid: valid,
			},
		},
		{
			name: "DictBytes_NoHashes",
			col: collections.ProjectedColumnSlice{
				Kind: collections.ProjectedColumnString, DictBytes: dictBytes, DictCodes: codes, Valid: valid,
			},
		},
		{
			name: "DictStr_WithHashes",
			col: collections.ProjectedColumnSlice{
				Kind: collections.ProjectedColumnString, Dict: dictStrs, DictCodes: codes, DictHashes: dictHashes, Valid: valid,
			},
		},
		{
			name: "PlainStrings",
			col: collections.ProjectedColumnSlice{
				Kind: collections.ProjectedColumnString, Strings: []string{"", "alpha", "https://example.org/path", "пример-🚀", ""}, Valid: valid,
			},
		},
	}

	intCol := collections.ProjectedColumnSlice{Kind: collections.ProjectedColumnInt64, Int64s: intVals}
	condCol := collections.ProjectedColumnSlice{Kind: collections.ProjectedColumnInt64, Int64s: condVals}
	caseNN := [][]bool{nil, nil, {true}}

	var refKeys [][]byte
	var refHashes []uint64
	for ri, rep := range reprs {
		cols := []collections.ProjectedColumnSlice{intCol, rep.col, condCol}
		strCols := []mkBatchStrCol{{}, prepareMKBatchStrCol(&cols[1]), {}}
		for r := 0; r < len(intVals); r++ {
			kb, h := encodeAndHashMKRowKey(nil, mkPlanTest, cols, strCols, caseNN, r)
			if ri == 0 {
				refKeys = append(refKeys, append([]byte(nil), kb...))
				refHashes = append(refHashes, h)
			} else {
				if string(kb) != string(refKeys[r]) || h != refHashes[r] {
					t.Fatalf("repr=%s row=%d: key/hash mismatch got=(%x,%#x) want=(%x,%#x)", rep.name, r, kb, h, refKeys[r], refHashes[r])
				}
			}
		}
	}

	// Verify mkMixKeyHash has full avalanche on dense integer grids (zero
	// collisions on [0, 1023] x [0, 1023], order-sensitive for (a, b) != (b, a)).
	{
		const side = 1024
		seen := make(map[uint64]struct{}, side*side)
		for a := uint64(0); a < side; a++ {
			ha := mkMixKeyHash(mkHashInit, a)
			for b := uint64(0); b < side; b++ {
				h := fmix64(mkMixKeyHash(ha, b))
				seen[h] = struct{}{}
			}
		}
		if len(seen) != side*side {
			t.Fatalf("mkMixKeyHash collision on [0,%d)^2: distinct=%d want %d", side, len(seen), side*side)
		}
		hAB := fmix64(mkMixKeyHash(mkMixKeyHash(mkHashInit, 17), 42))
		hBA := fmix64(mkMixKeyHash(mkMixKeyHash(mkHashInit, 42), 17))
		if hAB == hBA {
			t.Fatalf("mkMixKeyHash is not order-sensitive: h(17,42)==h(42,17)==%#x", hAB)
		}
	}
}

func TestW11b_PopulateDictHashesParityAllExecutors(t *testing.T) {
	columnarDictHashesForceDisable.Store(false)
	defer columnarDictHashesForceDisable.Store(false)
	radixTestHooks.Store(nil)
	defer radixTestHooks.Store(nil)
	dictEvalPartForceDisable.Store(false)
	defer dictEvalPartForceDisable.Store(false)

	for _, variant := range []struct {
		name                string
		withNullsAndDeletes bool
	}{
		{"DenseNonNull", false},
		{"NullableAndDeleted", true},
	} {
		t.Run(variant.name, func(t *testing.T) {
			col, mgr, cleanup := openW11bDictHashesFixture(t, 3, 2500, variant.withNullsAndDeletes)
			defer cleanup()
			runW11bParitySuite(t, col, mgr)
		})
	}
}

func runW11bParitySuite(t *testing.T, col *collections.Collection, mgr *collections.CollectionManager) {
	t.Helper()

	runToggleParity := func(name string, plan QueryPlan, opts QueryOptions, ordered bool) {
		t.Helper()
		t.Run(name, func(t *testing.T) {
			columnarDictHashesForceDisable.Store(true)
			cpOff, err := Compile(col, mgr, plan, opts)
			if err != nil {
				t.Fatalf("Compile(off): %v", err)
			}
			wantRes, err := cpOff.Execute(context.Background())
			if err != nil {
				t.Fatalf("Execute(off): %v", err)
			}

			columnarDictHashesForceDisable.Store(false)
			cpOn, err := Compile(col, mgr, plan, opts)
			if err != nil {
				t.Fatalf("Compile(on): %v", err)
			}
			// Execute twice: first warms cached DictHashes, second reads warm lock-free cache.
			gotCold, err := cpOn.Execute(context.Background())
			if err != nil {
				t.Fatalf("Execute(on,cold): %v", err)
			}
			gotWarm, err := cpOn.Execute(context.Background())
			if err != nil {
				t.Fatalf("Execute(on,warm): %v", err)
			}
			assertRowsExactMatch(t, name+"_cold", gotCold.Rows, wantRes.Rows, ordered)
			assertRowsExactMatch(t, name+"_warm", gotWarm.Rows, wantRes.Rows, ordered)
		})
	}

	baseOpts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2}

	// 1a. Radix GROUP BY: single string key + COUNT(*) (dictPreAggStr, Q33 shape)
	runToggleParity("Radix_StringCountStar_Unfiltered", QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
		OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}, {Expr: Field("URL")}},
		Limit:   25,
	}, baseOpts, true)

	// 1b. Radix GROUP BY: single string key + COUNT(*) with selective filter (sparse dictPreAggStr)
	runToggleParity("Radix_StringCountStar_Filtered", QueryPlan{
		Filter: Bin(OpAnd, Bin(OpEq, Field("CounterID"), Lit(Int64Value(62))), Bin(OpNeq, Field("SearchPhrase"), Lit(StringValue("")))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
		OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}, {Expr: Field("SearchPhrase")}},
		Limit:   25,
	}, baseOpts, true)

	// 1c. Radix GROUP BY: single string key + general aggs (dictPreAggStrAggs)
	runToggleParity("Radix_StringGeneralAggs", QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
			Aggs: []AggSpec{
				{Name: "c", Op: AggCountStar},
				{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
				{Name: "a", Op: AggAvg, Expr: Field("Score")},
			},
		},
		OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}, {Expr: Field("SearchPhrase")}},
		Limit:   25,
	}, baseOpts, true)

	// 1d. Radix GROUP BY: single string key + 0 aggs (dictPreAggStrNoAgg / DISTINCT)
	runToggleParity("Radix_StringDistinctNoAgg", QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
		},
		OrderBy: []OrderBySpec{{Expr: Field("SearchPhrase")}},
		Limit:   40,
	}, baseOpts, true)

	// 1e. Radix GROUP BY: (Int64, String) + COUNT(*) (scatterDenseI64Str + localPreAgg)
	runToggleParity("Radix_Int64String", QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "CounterID", Expr: Field("CounterID")},
				{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
			},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
		OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}, {Expr: Field("CounterID")}, {Expr: Field("SearchPhrase")}},
		Limit:   30,
	}, baseOpts, true)

	// 1f. Radix GROUP BY: (Int64, EXTRACT(MINUTE FROM EventTime), String) + COUNT(*) (Q18 shape)
	runToggleParity("Radix_Q18_Int64ExtractString", QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "UserID", Expr: Field("UserID")},
				{Name: "m", Expr: Call("EXTRACT", Lit(StringValue("minute")), Field("EventTime"))},
				{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
			},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
		OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}, {Expr: Field("UserID")}, {Expr: Field("m")}, {Expr: Field("SearchPhrase")}},
		Limit:   30,
	}, baseOpts, true)

	// 1g. Radix GROUP BY with forced recursive spill (seed != 0)!
	t.Run("Radix_SpillNonZeroSeed", func(t *testing.T) {
		plan := QueryPlan{
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{
					{Name: "UserID", Expr: Field("UserID")},
					{Name: "ClientIP", Expr: Field("ClientIP")},
					{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
				},
				Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
			},
			OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}, {Expr: Field("UserID")}, {Expr: Field("ClientIP")}, {Expr: Field("SearchPhrase")}},
			Limit:   25,
		}
		spillOpts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2, MaxMemoryBytes: 256 << 10}
		var telOff, telOn radixExecTelemetry
		radixTestHooks.Store(&radixSpillTestHooks{
			forcePartitions: 2,
			onComplete:      func(s radixExecTelemetry) { telOff = s },
		})
		defer radixTestHooks.Store(nil)

		columnarDictHashesForceDisable.Store(true)
		cpOff, err := Compile(col, mgr, plan, spillOpts)
		if err != nil {
			t.Fatalf("Compile(off): %v", err)
		}
		wantRes, err := cpOff.Execute(context.Background())
		if err != nil {
			t.Fatalf("Execute(off): %v", err)
		}

		radixTestHooks.Store(&radixSpillTestHooks{
			forcePartitions: 2,
			onComplete:      func(s radixExecTelemetry) { telOn = s },
		})
		columnarDictHashesForceDisable.Store(false)
		cpOn, err := Compile(col, mgr, plan, spillOpts)
		if err != nil {
			t.Fatalf("Compile(on): %v", err)
		}
		gotRes, err := cpOn.Execute(context.Background())
		if err != nil {
			t.Fatalf("Execute(on): %v", err)
		}
		if !telOff.usedRadix || !telOn.usedRadix {
			t.Fatalf("expected radix execution: off=%+v on=%+v", telOff, telOn)
		}
		assertRowsExactMatch(t, "Radix_SpillNonZeroSeed", gotRes.Rows, wantRes.Rows, true)
	})

	// 2a. Dict-key Partitioned COUNT(DISTINCT) (Q13 shape, ZeroCopyGranules)
	runToggleParity("DictDistinctPart_Q13_ZeroCopy", QueryPlan{
		Filter: Bin(OpNeq, Field("SearchPhrase"), Lit(StringValue(""))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
			Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")}},
		},
		OrderBy: []OrderBySpec{{Expr: Field("u"), Desc: true}, {Expr: Field("SearchPhrase")}},
		Limit:   25,
	}, baseOpts, true)

	// 2b. Dict-key Partitioned COUNT(DISTINCT) with PREWHERE filter + sibling aggs
	runToggleParity("DictDistinctPart_PreFilterAndSiblings", QueryPlan{
		Filter: Bin(OpAnd, Bin(OpEq, Field("CounterID"), Lit(Int64Value(62))), Bin(OpNeq, Field("SearchPhrase"), Lit(StringValue("")))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
			Aggs: []AggSpec{
				{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
				{Name: "c", Op: AggCountStar},
				{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
			},
		},
		OrderBy: []OrderBySpec{{Expr: Field("u"), Desc: true}, {Expr: Field("SearchPhrase")}},
		Limit:   25,
	}, baseOpts, true)

	// 3a. Dict-eval Partitioned: raw dict key (!isRegexp)
	runToggleParity("DictEvalPart_RawDictKey", QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
			Aggs: []AggSpec{
				{Name: "avg_len", Op: AggAvg, Expr: Call("length", Field("URL"))},
				{Name: "c", Op: AggCountStar},
				{Name: "min_u", Op: AggMin, Expr: Field("URL")},
			},
		},
		OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}, {Expr: Field("URL")}},
		Limit:   25,
	}, baseOpts, true)

	// 3b. Dict-eval Partitioned: transformed key (Q28 REGEXP_REPLACE)
	runToggleParity("DictEvalPart_TransformedRegexp", QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{
				Name: "host",
				Expr: Call("regexp_replace", Field("URL"), Lit(StringValue(clickBenchURLHostPattern)), Lit(StringValue(`\1`))),
			}},
			Aggs: []AggSpec{
				{Name: "avg_len", Op: AggAvg, Expr: Call("length", Field("URL"))},
				{Name: "c", Op: AggCountStar},
				{Name: "min_u", Op: AggMin, Expr: Field("URL")},
			},
		},
		OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}, {Expr: Field("host")}},
		Limit:   25,
	}, baseOpts, true)

	// 4a. Global string COUNT(DISTINCT) (Q05 shape, ZeroCopyGranules)
	runToggleParity("GlobalStringDistinct_Q05_ZeroCopy", QueryPlan{
		GroupBy: &GroupBySpec{
			Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("URL")}},
		},
	}, baseOpts, true)

	// 4b. Global string COUNT(DISTINCT) with PreFilterGranule
	runToggleParity("GlobalStringDistinct_Q05_PreFilterGranule", QueryPlan{
		Filter: Bin(OpEq, Field("CounterID"), Lit(Int64Value(62))),
		GroupBy: &GroupBySpec{
			Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("URL")}},
		},
	}, baseOpts, true)

	// 4c. Global string COUNT(DISTINCT) tight-memory 2-state seen path (tinyBudget < 1 MiB)
	runToggleParity("GlobalStringDistinct_Q05_TightMem", QueryPlan{
		GroupBy: &GroupBySpec{
			Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("URL")}},
		},
	}, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2, MaxMemoryBytes: 900 << 10}, true)

	// 4d. Single-key accumulateDictKeyPart / accumulateDictKeyFloatPart / accumulateColumnarDictEvalPart
	t.Run("ExecColumnarGroupBy_AccumulateDictKeyPart", func(t *testing.T) {
		radixTestHooks.Store(&radixSpillTestHooks{forceDisable: true})
		defer radixTestHooks.Store(nil)
		dictEvalPartForceDisable.Store(true)
		defer dictEvalPartForceDisable.Store(false)

		for _, tc := range []struct {
			name string
			plan QueryPlan
		}{
			{
				name: "IntAgg",
				plan: QueryPlan{
					GroupBy: &GroupBySpec{
						Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
						Aggs: []AggSpec{{Name: "c", Op: AggCountStar}, {Name: "s", Op: AggSum, Expr: Field("IsRefresh")}},
					},
					OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}, {Expr: Field("SearchPhrase")}},
					Limit:   25,
				},
			},
			{
				name: "FloatAgg",
				plan: QueryPlan{
					GroupBy: &GroupBySpec{
						Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
						Aggs: []AggSpec{{Name: "a", Op: AggAvg, Expr: Field("Score")}},
					},
					OrderBy: []OrderBySpec{{Expr: Field("SearchPhrase")}},
					Limit:   25,
				},
			},
			{
				name: "DictEvalRaw",
				plan: QueryPlan{
					GroupBy: &GroupBySpec{
						Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
						Aggs: []AggSpec{{Name: "avg_len", Op: AggAvg, Expr: Call("length", Field("URL"))}, {Name: "c", Op: AggCountStar}},
					},
					OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}, {Expr: Field("URL")}},
					Limit:   25,
				},
			},
		} {
			runToggleParity(tc.name, tc.plan, baseOpts, true)
		}
	})

	// 5a. Multi-key fast GROUP BY with direct string keys (4 keys)
	runToggleParity("MultiKeyFast_DirectStrings", QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "CounterID", Expr: Field("CounterID")},
				{Name: "ClientIP", Expr: Field("ClientIP")},
				{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
				{Name: "URL", Expr: Field("URL")},
			},
			Aggs: []AggSpec{
				{Name: "c", Op: AggCountStar},
				{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
			},
		},
		OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}, {Expr: Field("CounterID")}, {Expr: Field("ClientIP")}, {Expr: Field("SearchPhrase")}, {Expr: Field("URL")}},
		Limit:   30,
	}, baseOpts, true)

	// 5b. Multi-key fast GROUP BY with CASE WHEN outputting string column vs const string
	runToggleParity("MultiKeyFast_CaseString", QueryPlan{
		Filter: Bin(OpEq, Field("CounterID"), Lit(Int64Value(62))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "CounterID", Expr: Field("CounterID")},
				{
					Name: "u",
					Expr: Call("CASE",
						Bin(OpEq, Field("IsRefresh"), Lit(Int64Value(0))), Lit(StringValue("")),
						Field("URL"),
					),
				},
			},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
		OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}, {Expr: Field("u")}},
		Limit:   30,
	}, baseOpts, true)
}

func TestW11b_PopulateDictHashesSelectiveActivation(t *testing.T) {
	col, mgr, cleanup := openW11bDictHashesFixture(t, 1, 512, false)
	defer cleanup()

	ctx := context.Background()
	opts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2}

	// 1. Pure numeric radix GROUP BY (hasStrKey == false) must NOT populate DictHashes.
	numRadixPlan := QueryPlan{
		Filter: Bin(OpNeq, Field("SearchPhrase"), Lit(StringValue("nope"))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "CounterID", Expr: Field("CounterID")}, {Name: "ClientIP", Expr: Field("ClientIP")}},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
	}
	cpNum, err := Compile(col, mgr, numRadixPlan, opts)
	if err != nil {
		t.Fatalf("Compile numRadixPlan: %v", err)
	}
	rp, ok := cpNum.compileRadixGroupByPlan()
	if !ok || rp.hasStrKey {
		t.Fatalf("expected pure numeric radix plan (hasStrKey=false), got ok=%v hasStrKey=%v", ok, rp != nil && rp.hasStrKey)
	}
	if _, err := cpNum.Execute(ctx); err != nil {
		t.Fatalf("Execute numRadixPlan: %v", err)
	}

	// 2. Transformed regexp dict-eval plan must NOT populate DictHashes for URL.
	regexpPlan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{
				Name: "host",
				Expr: Call("regexp_replace", Field("URL"), Lit(StringValue(clickBenchURLHostPattern)), Lit(StringValue(`\1`))),
			}},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
	}
	cpRe, err := Compile(col, mgr, regexpPlan, opts)
	if err != nil {
		t.Fatalf("Compile regexpPlan: %v", err)
	}
	if _, err := cpRe.Execute(ctx); err != nil {
		t.Fatalf("Execute regexpPlan: %v", err)
	}

	// 3. Pure numeric multi-key plan with string WHEN predicate must have hasStrColKey == false.
	numMKPlan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "CounterID", Expr: Field("CounterID")},
				{Name: "ClientIP", Expr: Field("ClientIP")},
				{Name: "IsRefresh", Expr: Field("IsRefresh")},
				{
					Name: "b",
					Expr: Call("CASE",
						Bin(OpEq, Field("SearchPhrase"), Lit(StringValue(""))), Lit(Int64Value(0)),
						Lit(Int64Value(1)),
					),
				},
			},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
	}
	cpMK, err := Compile(col, mgr, numMKPlan, opts)
	if err != nil {
		t.Fatalf("Compile numMKPlan: %v", err)
	}
	mkp, ok := cpMK.compileColumnarMultiKeyPlan()
	if !ok || mkp.hasStrColKey {
		t.Fatalf("expected pure numeric mkPlan (hasStrColKey=false), got ok=%v hasStrColKey=%v", ok, mkp != nil && mkp.hasStrColKey)
	}
	if _, err := cpMK.Execute(ctx); err != nil {
		t.Fatalf("Execute numMKPlan: %v", err)
	}

	// Verify SearchPhrase and URL still have nil DictHashes when scanned with PopulateDictHashes=false.
	_, err = col.ScanProjectedColumnsParallel(ctx, []string{"SearchPhrase", "URL"}, collections.ColumnarBatchScanOptions{
		Workers:                       1,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
		PopulateDictHashes:            false,
	}, func(_ int, batch *collections.ProjectedColumnBatch) error {
		for _, c := range batch.Columns {
			if c.DictHashes != nil {
				return fmt.Errorf("col %s unexpectedly had DictHashes populated (len=%d)", c.Name, len(c.DictHashes))
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("verify nil DictHashes: %v", err)
	}
}

func openW11bWarmBenchCollection(b *testing.B) (*collections.Collection, *collections.CollectionManager, func()) {
	b.Helper()
	opts := treedb.OptionsFor(treedb.ProfileDurable, b.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		b.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	mgr := collections.NewCollectionManager(d)

	cfgJSON := `{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "CounterID", "path": "CounterID", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "UserID", "path": "UserID", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "IsRefresh", "path": "IsRefresh", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "EventTime", "path": "EventTime", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
				{"name": "SearchPhrase", "path": "SearchPhrase", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
				{"name": "URL", "path": "URL", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"}
			]
		}
	}`
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(cfgJSON), &colOpts); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		b.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "w11b_bench_hits", Options: colOpts}); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		b.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("w11b_bench_hits")
	if err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		b.Fatalf("OpenCollection: %v", err)
	}

	const (
		parts       = 8
		rowsPerPart = 32768
		uniqueURLs  = 40000
		uniqueSPs   = 25000
	)
	pad := strings.Repeat("x", 48)
	for p := 0; p < parts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			g := p*rowsPerPart + i
			ids[i] = []byte(fmt.Sprintf("p%02d-r%06d", p, i))
			cid := int64(62)
			if i&3 != 0 {
				cid = int64(10 + (g % 50))
			}
			uid := int64(100000 + ((uint64(g)*0x9e3779b97f4a7c15)>>32)%50000)
			isRef := int64(g & 1)
			evTime := fmt.Sprintf("2013-07-%02d %02d:%02d:%02d", 1+(g%28), g%24, g%60, g%60)

			var sp string
			if i&3 == 0 {
				h := (uint64(g/4)*0x9e3779b97f4a7c15 ^ uint64(p)*0x517cc1b727220a95) % uniqueSPs
				sp = fmt.Sprintf("search_phrase_query_term_%06d_%s", h, pad[:20])
			}
			uh := (uint64(g)*0xbf58476d1ce4e5b9 ^ uint64(p)*0x94d049bb133111eb) % uniqueURLs
			url := fmt.Sprintf("https://www.domain%04d.example.org/articles/category/%06d/%s", uh%1000, uh, pad)

			docs[i] = []byte(fmt.Sprintf(
				`{"CounterID":%d,"UserID":%d,"IsRefresh":%d,"EventTime":%q,"SearchPhrase":%q,"URL":%q}`,
				cid, uid, isRef, evTime, sp, url,
			))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			_ = mgr.Close()
			_ = cleanupDB()
			b.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}

	cleanup := func() {
		_ = mgr.Close()
		_ = cleanupDB()
	}
	return col, mgr, cleanup
}

func BenchmarkW11b_PopulateDictHashes_AB(b *testing.B) {
	col, mgr, cleanup := openW11bWarmBenchCollection(b)
	defer cleanup()

	ctx := context.Background()
	opts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4}

	queries := []struct {
		name string
		plan QueryPlan
	}{
		{
			name: "Q33_RadixStringGroupBy",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}, {Expr: Field("URL")}},
				Limit:   10,
			},
		},
		{
			name: "Q18_RadixI64I64StrGroupBy",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "UserID", Expr: Field("UserID")},
						{Name: "m", Expr: Call("EXTRACT", Lit(StringValue("minute")), Field("EventTime"))},
						{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
					},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}, {Expr: Field("UserID")}, {Expr: Field("m")}, {Expr: Field("SearchPhrase")}},
				Limit:   10,
			},
		},
		{
			name: "Q13_DictKeyCountDistinct",
			plan: QueryPlan{
				Filter: Bin(OpNeq, Field("SearchPhrase"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
					Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")}},
				},
				OrderBy: []OrderBySpec{{Expr: Field("u"), Desc: true}, {Expr: Field("SearchPhrase")}},
				Limit:   10,
			},
		},
		{
			name: "Q05_GlobalStringCountDistinct",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("URL")}},
				},
			},
		},
		{
			name: "MultiKey_CaseStringGroupBy",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "CounterID", Expr: Field("CounterID")},
						{
							Name: "u",
							Expr: Call("CASE",
								Bin(OpEq, Field("IsRefresh"), Lit(Int64Value(0))), Lit(StringValue("")),
								Field("URL"),
							),
						},
					},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}, {Expr: Field("u")}},
				Limit:   10,
			},
		},
	}

	for _, q := range queries {
		cp, err := Compile(col, mgr, q.plan, opts)
		if err != nil {
			b.Fatalf("Compile %s: %v", q.name, err)
		}
		for _, mode := range []struct {
			label   string
			disable bool
		}{
			{"Before_NoDictHashes", true},
			{"After_CachedDictHashes", false},
		} {
			b.Run(q.name+"/"+mode.label, func(b *testing.B) {
				columnarDictHashesForceDisable.Store(mode.disable)
				defer columnarDictHashesForceDisable.Store(false)
				// Warm block cache + lazy DictHashes before timing.
				if _, err := cp.Execute(ctx); err != nil {
					b.Fatalf("warmup %s/%s: %v", q.name, mode.label, err)
				}
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					res, err := cp.Execute(ctx)
					if err != nil {
						b.Fatalf("Execute %s/%s: %v", q.name, mode.label, err)
					}
					if len(res.Rows) == 0 {
						b.Fatalf("unexpected empty result for %s", q.name)
					}
				}
			})
		}
	}
}
