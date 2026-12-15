package query

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"sync/atomic"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

type w14TopNFixture struct {
	mgr     *collections.CollectionManager
	rowCol  *collections.Collection
	colCol  *collections.Collection
	cleanup func()
}

func w14Proj(fields ...string) []NamedExpr {
	out := make([]NamedExpr, len(fields))
	for i, f := range fields {
		out[i] = NamedExpr{Name: f, Expr: Field(f)}
	}
	return out
}

func w14AssertRowsEqualSem(t *testing.T, label string, got, want []Row, sem NullSemantics, strictNullMissingKind, checkID bool) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: row count mismatch: got=%d want=%d", label, len(got), len(want))
	}
	for i := range want {
		if checkID && !bytes.Equal(got[i].ID, want[i].ID) {
			t.Fatalf("%s row[%d]: ID mismatch got=%q want=%q", label, i, got[i].ID, want[i].ID)
		}
		if len(got[i].Values) != len(want[i].Values) {
			t.Fatalf("%s row[%d]: col count mismatch: got=%d want=%d", label, i, len(got[i].Values), len(want[i].Values))
		}
		for c := range want[i].Values {
			gv := got[i].Values[c]
			wv := want[i].Values[c]
			if CompareForSort(gv, wv, sem, false, true) != 0 {
				t.Fatalf("%s row[%d] col[%d]: got=%+v want=%+v", label, i, c, gv, wv)
			}
			if strictNullMissingKind && gv.Kind != wv.Kind {
				t.Fatalf("%s row[%d] col[%d]: kind mismatch got=%+v want=%+v", label, i, c, gv, wv)
			}
		}
	}
}

func w14AssertRowsEqual(t *testing.T, label string, got, want []Row) {
	t.Helper()
	w14AssertRowsEqualSem(t, label, got, want, NullSemanticsSQL, true, false)
}

// buildW14TopNFixture constructs a multi-part, multi-granule dataset with:
//   - large URL-like dictionary (`url`, ~uniqueDictPerPart distinct strings/part)
//   - large search-phrase dictionary (`search_phrase`, ~40% empty "", ties, high cardinality)
//   - nullable/missing string (`opt_phrase`) and sort columns (`opt_time`, `opt_ts`)
//   - overlapping part-level min/max timestamps (`event_time`, `event_ts`) so part-level
//     zone pruning cannot trivially drop parts 1..N-1, forcing granule-level TopKBound
//     prefiltering and lazy per-row LIKE evaluation to fire deterministically.
func buildW14TopNFixture(
	tb testing.TB,
	numParts int,
	rowsPerPart int,
	uniqueDictPerPart int,
	withRowStore bool,
	allowMutations bool,
) *w14TopNFixture {
	tb.Helper()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: tb.TempDir()})
	if err != nil {
		tb.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	done := func() { _ = cleanup() }
	mgr := collections.NewCollectionManager(d)

	cols := []collections.ColumnStoreColumn{
		{Name: "event_time", Path: "event_time", ValueType: collections.ColumnStoreValueString, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "opt_time", Path: "opt_time", ValueType: collections.ColumnStoreValueString, Dictionary: true, Nullable: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "event_ts", Path: "event_ts", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "opt_ts", Path: "opt_ts", ValueType: collections.ColumnStoreValueInt64, Nullable: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "seq", Path: "seq", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "region", Path: "region", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "url", Path: "url", ValueType: collections.ColumnStoreValueString, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "referer", Path: "referer", ValueType: collections.ColumnStoreValueString, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "search_phrase", Path: "search_phrase", ValueType: collections.ColumnStoreValueString, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "opt_phrase", Path: "opt_phrase", ValueType: collections.ColumnStoreValueString, Dictionary: true, Nullable: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "payload", Path: "payload", ValueType: collections.ColumnStoreValueString, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
	}

	var rowCol *collections.Collection
	if withRowStore {
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "w14_row"}); err != nil {
			done()
			tb.Fatalf("CreateCollection row: %v", err)
		}
		rowCol, err = mgr.OpenCollection("w14_row")
		if err != nil {
			done()
			tb.Fatalf("OpenCollection row: %v", err)
		}
	}

	colOpts, err := collections.NewColumnCollectionOptions(collections.EnginePresetConfig{
		DocumentFormat:      collections.DocumentFormatJSON,
		Columns:             cols,
		RetainedPayload:     collections.ColumnRetainedPayloadNonColumn,
		ProfileSupport:      collections.ColumnStoreProfileBenchmarkRelaxed,
		OmitPrimaryKeyIndex: !allowMutations,
	})
	if err != nil {
		done()
		tb.Fatalf("NewColumnCollectionOptions: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "w14_col", Options: colOpts}); err != nil {
		done()
		tb.Fatalf("CreateCollection col: %v", err)
	}
	colCol, err := mgr.OpenCollection("w14_col")
	if err != nil {
		done()
		tb.Fatalf("OpenCollection col: %v", err)
	}

	// Deterministic pseudo-random helper (LCG) for repeatable tests/benchmarks.
	var rng uint64 = 0x9e3779b97f4a7c15
	nextU64 := func() uint64 {
		rng = rng*6364136223846793005 + 1442695040888963407
		return rng
	}

	if uniqueDictPerPart < 64 {
		uniqueDictPerPart = 64
	}

	globalSeq := int64(0)
	for p := 0; p < numParts; p++ {
		// Pre-build a large per-part URL and SearchPhrase pool so each part has a
		// realistic high-cardinality dictionary.
		urlPool := make([]string, uniqueDictPerPart)
		phrasePool := make([]string, uniqueDictPerPart)
		for u := 0; u < uniqueDictPerPart; u++ {
			switch {
			case u%97 == 0:
				urlPool[u] = fmt.Sprintf("https://www.google.com/search?q=treedb+part%02d+item%06d&lang=en&ref=home", p, u)
			case u%131 == 0:
				urlPool[u] = fmt.Sprintf("https://yandex.ru/yandsearch?text=query_%02d_%06d&lr=213", p, u)
			default:
				urlPool[u] = fmt.Sprintf("https://news%03d.example.org/articles/2013/07/%02d/story-%06d-details.html", u%251, 1+(u%28), u)
			}
			// Make search_phrase ranges overlap across parts so parts cannot all be
			// trivially pruned before scanning dictionaries.
			lead := byte('a' + (u % 26))
			if u%17 == 0 {
				lead = byte('z' - (p % 3))
			}
			phrasePool[u] = fmt.Sprintf("%c_phrase_%05d_p%02d", lead, u, p)
		}

		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			globalSeq++
			granule := i / 8192

			// Construct timestamps so:
			// - Part 0 has the earliest timestamps across its granules (ts=1000..),
			//   so OrderByZoneColumn schedules Part 0 first and Part 0 granule 0
			//   immediately establishes a tight ASC Top-K cutoff (~ts <= 1300).
			// - Parts 1..N-1 have mostly much later timestamps, with realistic
			//   granule/part overlap:
			//     * Parts with p%3 == 0 have 6 early rows in granule 0 (ts=1050..1150)
			//       creating real Top-K competition and lazy per-row LIKE hits.
			//     * Other parts have an outlier row at ts=1250 in granule 0 (overlapping
			//       the part min/max or granule min/max) while granules 1..G-1 have
			//       ZERO rows <= cutoff (pruned by topKBoundPreFilterGranule!).
			// - Deliberate ties (every bucket of 4 rows shares identical timestamp).
			var ts int64
			if p == 0 {
				ts = int64(1000 + granule*5000 + (i%8192)/4)
			} else if p%3 == 0 && i < 8 {
				// Tiny overlap in granule 0 (real Top-K competition & lazy LIKE).
				ts = int64(1050 + p*3 + i/4)
			} else if i == 0 {
				// Single outlier in granule 0 near cutoff so part min/max overlaps
				// while remaining granules/rows fail topKBound.
				ts = int64(1220 + p*5)
			} else {
				// Majority of rows are well past the ASC cutoff (and near the top for DESC).
				ts = int64(100000 + p*50000 + granule*10000 + (i%8192)/4)
			}

			day := 1 + (ts/86400)%28
			hh := (ts / 3600) % 24
			mm := (ts / 60) % 60
			ss := ts % 60
			ev := fmt.Sprintf("2013-07-%02d %02d:%02d:%02d.%06d", day, hh, mm, ss, ts%1000000)

			uIdx := int(nextU64() % uint64(uniqueDictPerPart))
			url := urlPool[uIdx]

			var phrase string
			if i%5 < 2 {
				phrase = ""
			} else {
				phrase = phrasePool[int(nextU64()%uint64(uniqueDictPerPart))]
			}

			var referer string
			if i%3 != 0 {
				referer = fmt.Sprintf("https://ref.example.net/p%d/g%d/%d", p, granule, i%128)
			}

			region := int64((p*7 + i) % 16)
			payload := fmt.Sprintf("p%02d-g%02d-r%05d-seq%07d", p, granule, i, globalSeq)

			doc := map[string]any{
				"event_time":    ev,
				"event_ts":      ts,
				"seq":           globalSeq,
				"region":        region,
				"url":           url,
				"referer":       referer,
				"search_phrase": phrase,
				"payload":       payload,
			}
			// Populate nullable fields with a mix of values, explicit NULLs, and omitted (Missing).
			switch i % 41 {
			case 0:
				doc["opt_time"] = nil
				doc["opt_ts"] = nil
				doc["opt_phrase"] = nil
			case 1:
				// Omit opt_time, opt_ts, opt_phrase -> MissingValue().
			default:
				doc["opt_time"] = ev
				doc["opt_ts"] = ts
				doc["opt_phrase"] = phrase
			}

			b, err := json.Marshal(doc)
			if err != nil {
				done()
				tb.Fatalf("marshal: %v", err)
			}
			ids[i] = []byte(fmt.Sprintf("doc-%02d-%06d", p, i))
			docs[i] = b
		}
		if rowCol != nil {
			if _, err := rowCol.InsertBatch(ids, docs); err != nil {
				done()
				tb.Fatalf("rowCol.InsertBatch part %d: %v", p, err)
			}
		}
		if _, err := colCol.InsertBatch(ids, docs); err != nil {
			done()
			tb.Fatalf("colCol.InsertBatch part %d: %v", p, err)
		}
	}

	return &w14TopNFixture{
		mgr:     mgr,
		rowCol:  rowCol,
		colCol:  colCol,
		cleanup: done,
	}
}

func TestW14DictStringTopK_ParityAndSingleNeqFastPath(t *testing.T) {
	ctx := context.Background()
	// 5 parts x 18,000 rows (>2 granules per part) with high-cardinality search_phrase dict.
	fx := buildW14TopNFixture(t, 5, 18000, 3000, true, false)
	defer fx.cleanup()

	baseOpts := QueryOptions{
		NullSemantics:            NullSemanticsSQL,
		Workers:                  4,
		OmitRowID:                true,
		SkipOrderByDocIDTieBreak: true,
	}

	assertParity := func(name string, plan QueryPlan, opts QueryOptions) {
		t.Helper()
		t.Run(name, func(t *testing.T) {
			cpRow, err := Compile(fx.rowCol, fx.mgr, plan, opts)
			if err != nil {
				t.Fatalf("compile row: %v", err)
			}
			wantRes, err := cpRow.Execute(ctx)
			if err != nil {
				t.Fatalf("exec row: %v", err)
			}

			// New W14 path (ZeroCopyGranules=false, workerPartCands, single colPredDictNeq fast path).
			dictStringTopKDisableW14.Store(false)
			cpCol, err := Compile(fx.colCol, fx.mgr, plan, opts)
			if err != nil {
				t.Fatalf("compile col: %v", err)
			}
			gotRes, err := cpCol.Execute(ctx)
			if err != nil {
				t.Fatalf("exec col (W14): %v", err)
			}
			strictKind := !opts.SkipOrderByDocIDTieBreak || opts.NullSemantics == NullSemanticsSQL
			checkID := !opts.OmitRowID
			w14AssertRowsEqualSem(t, name+"/W14_vs_row", gotRes.Rows, wantRes.Rows, opts.NullSemantics, strictKind, checkID)

			// Re-run warm to verify cached PartCol / dict reuse.
			gotWarm, err := cpCol.Execute(ctx)
			if err != nil {
				t.Fatalf("exec col (W14 warm): %v", err)
			}
			w14AssertRowsEqualSem(t, name+"/W14_warm_vs_row", gotWarm.Rows, wantRes.Rows, opts.NullSemantics, strictKind, checkID)

			// Also verify parity against legacy pre-W14 path.
			dictStringTopKDisableW14.Store(true)
			defer dictStringTopKDisableW14.Store(false)
			legacyRes, err := cpCol.Execute(ctx)
			if err != nil {
				t.Fatalf("exec col (legacy): %v", err)
			}
			w14AssertRowsEqualSem(t, name+"/W14_vs_legacy", gotRes.Rows, legacyRes.Rows, opts.NullSemantics, strictKind, checkID)
		})
	}

	// 1. Q25 shape: single colPredDictNeq (`search_phrase <> ''`), DESC & ASC, with OFFSET.
	for _, desc := range []bool{true, false} {
		assertParity(fmt.Sprintf("SingleDictNeq_Empty_desc=%v", desc), QueryPlan{
			Filter:      Neq(Field("search_phrase"), Lit(StringValue(""))),
			OrderBy:     []OrderBySpec{{Field: "search_phrase", Desc: desc}},
			PostProject: w14Proj("search_phrase"),
			Offset:      4,
			Limit:       15,
		}, baseOpts)
	}

	// 2. Non-empty single colPredDictNeq literal that is actually present in
	// the unfiltered top results (in buildW14TopNFixture, u=0 has lead='z' so
	// "z_phrase_00000_p00" is present; query the actual top non-empty value first
	// to guarantee the inline <> check actively excludes a live winning string).
	topProbe, err := Compile(fx.colCol, fx.mgr, QueryPlan{
		Filter:      Neq(Field("search_phrase"), Lit(StringValue(""))),
		OrderBy:     []OrderBySpec{{Field: "search_phrase", Desc: false}},
		PostProject: w14Proj("search_phrase"),
		Limit:       1,
	}, baseOpts)
	if err != nil {
		t.Fatalf("compile probe: %v", err)
	}
	probeRes, err := topProbe.Execute(ctx)
	if err != nil || len(probeRes.Rows) != 1 {
		t.Fatalf("exec probe: err=%v rows=%d", err, len(probeRes.Rows))
	}
	presentMinPhrase := probeRes.Rows[0].Values[0].AsString()
	if presentMinPhrase == "" {
		t.Fatalf("expected non-empty presentMinPhrase")
	}
	assertParity("SingleDictNeq_NonEmpty_ASC", QueryPlan{
		Filter:      Neq(Field("search_phrase"), Lit(StringValue(presentMinPhrase))),
		OrderBy:     []OrderBySpec{{Field: "search_phrase", Desc: false}},
		PostProject: w14Proj("search_phrase"),
		Offset:      2,
		Limit:       12,
	}, baseOpts)

	// 3. Nullable + missing string column with single colPredDictNeq under BOTH SQL and Mongo semantics.
	for _, sem := range []NullSemantics{NullSemanticsSQL, NullSemanticsMongo} {
		for _, desc := range []bool{false, true} {
			for _, nullsLast := range []bool{false, true} {
				opts := baseOpts
				opts.NullSemantics = sem
				assertParity(fmt.Sprintf("NullableNeq_sem=%d_desc=%v_nullsLast=%v", sem, desc, nullsLast), QueryPlan{
					Filter:      Neq(Field("opt_phrase"), Lit(StringValue(""))),
					OrderBy:     []OrderBySpec{{Field: "opt_phrase", Desc: desc, NullsLast: nullsLast}},
					PostProject: w14Proj("opt_phrase"),
					Offset:      3,
					Limit:       10,
				}, opts)
			}
		}
	}

	// 4. LIKE filter on single dict string column (exercises LUT + workerPartCands).
	for _, desc := range []bool{true, false} {
		assertParity(fmt.Sprintf("DictLike_desc=%v", desc), QueryPlan{
			Filter:      Like(Field("url"), "%google%"),
			OrderBy:     []OrderBySpec{{Field: "url", Desc: desc}},
			PostProject: w14Proj("url"),
			Offset:      2,
			Limit:       10,
		}, baseOpts)
	}

	// 5. MaxScanDocs enforcement.
	t.Run("MaxScanDocs", func(t *testing.T) {
		opts := baseOpts
		opts.MaxScanDocs = 100
		plan := QueryPlan{
			Filter:      Neq(Field("search_phrase"), Lit(StringValue(""))),
			OrderBy:     []OrderBySpec{{Field: "search_phrase", Desc: true}},
			PostProject: w14Proj("search_phrase"),
			Limit:       10,
		}
		cp, err := Compile(fx.colCol, fx.mgr, plan, opts)
		if err != nil {
			t.Fatalf("compile: %v", err)
		}
		if _, err := cp.Execute(ctx); !errors.Is(err, ErrScanLimitExceeded) {
			t.Fatalf("expected ErrScanLimitExceeded, got %v", err)
		}
	})

	// 6. Tight MaxMemoryBytes enforcement.
	t.Run("MaxMemoryBytes", func(t *testing.T) {
		opts := baseOpts
		opts.MaxMemoryBytes = 128
		plan := QueryPlan{
			Filter:      Neq(Field("search_phrase"), Lit(StringValue(""))),
			OrderBy:     []OrderBySpec{{Field: "search_phrase", Desc: true}},
			PostProject: w14Proj("search_phrase"),
			Limit:       50,
		}
		cp, err := Compile(fx.colCol, fx.mgr, plan, opts)
		if err != nil {
			t.Fatalf("compile: %v", err)
		}
		if _, err := cp.Execute(ctx); !errors.Is(err, ErrMemoryLimitExceeded) {
			t.Fatalf("expected ErrMemoryLimitExceeded, got %v", err)
		}
	})
}

func TestW14LateTopN_OrderFirstPreFilterAndLazyLike_Parity(t *testing.T) {
	ctx := context.Background()
	// 5 parts x 18,000 rows (>2 granules per part), overlapping timestamps across parts.
	fx := buildW14TopNFixture(t, 5, 18000, 3000, true, false)
	defer fx.cleanup()

	baseOpts := QueryOptions{
		NullSemantics:            NullSemanticsSQL,
		Workers:                  4,
		OmitRowID:                true,
		SkipOrderByDocIDTieBreak: true,
	}

	assertParity := func(name string, plan QueryPlan, opts QueryOptions, expectOrderFirstPrune bool) {
		t.Helper()
		t.Run(name, func(t *testing.T) {
			cpRow, err := Compile(fx.rowCol, fx.mgr, plan, opts)
			if err != nil {
				t.Fatalf("compile row: %v", err)
			}
			wantRes, err := cpRow.Execute(ctx)
			if err != nil {
				t.Fatalf("exec row: %v", err)
			}

			// Capture scan stats on the W14 order-key-first path.
			lateTopNOrderFirstDisable.Store(false)
			columnarPreFilterForceDisable.Store(false)
			cpCol, err := Compile(fx.colCol, fx.mgr, plan, opts)
			if err != nil {
				t.Fatalf("compile col: %v", err)
			}
			if cpCol.colTopN == nil {
				t.Fatalf("expected 2-phase columnar late Top-N plan, notes=%v", cpCol.Explain().Notes)
			}
			var gotStats collections.ColumnarBatchScanStats
			hook := func(st collections.ColumnarBatchScanStats) {
				gotStats = st
			}
			prevHook := columnarPreFilterStatsHook.Swap(&hook)
			gotRes, err := cpCol.Execute(ctx)
			columnarPreFilterStatsHook.Store(prevHook)
			if err != nil {
				t.Fatalf("exec col (W14): %v", err)
			}
			checkID := !opts.OmitRowID
			strictKind := !opts.SkipOrderByDocIDTieBreak || opts.NullSemantics == NullSemanticsSQL
			w14AssertRowsEqualSem(t, name+"/W14_vs_row", gotRes.Rows, wantRes.Rows, opts.NullSemantics, strictKind, checkID)

			if expectOrderFirstPrune && gotStats.PreFilterGranulesPruned == 0 {
				t.Fatalf("%s: expected PreFilterGranulesPruned > 0 on order-key-first TopKBound prefilter, got stats=%+v", name, gotStats)
			}

			// Re-run warm (cached granules/dicts).
			gotWarm, err := cpCol.Execute(ctx)
			if err != nil {
				t.Fatalf("exec col (W14 warm): %v", err)
			}
			w14AssertRowsEqualSem(t, name+"/W14_warm_vs_row", gotWarm.Rows, wantRes.Rows, opts.NullSemantics, strictKind, checkID)

			// Verify parity against pre-W14 LIKE-in-PreFilterColumns path.
			lateTopNOrderFirstDisable.Store(true)
			legacyRes, err := cpCol.Execute(ctx)
			lateTopNOrderFirstDisable.Store(false)
			if err != nil {
				t.Fatalf("exec col (legacy): %v", err)
			}
			w14AssertRowsEqualSem(t, name+"/W14_vs_legacy", gotRes.Rows, legacyRes.Rows, opts.NullSemantics, strictKind, checkID)

			// Verify parity with PREWHERE completely disabled.
			columnarPreFilterForceDisable.Store(true)
			noPreRes, err := cpCol.Execute(ctx)
			columnarPreFilterForceDisable.Store(false)
			if err != nil {
				t.Fatalf("exec col (noPre): %v", err)
			}
			w14AssertRowsEqualSem(t, name+"/W14_vs_noPre", gotRes.Rows, noPreRes.Rows, opts.NullSemantics, strictKind, checkID)
		})
	}

	// 1. Q23 shape: WHERE url LIKE '%google%' ORDER BY event_time ASC/DESC (with ties + secondary sort + OFFSET).
	assertParity("Q23_StrSort_ASC_Ties_Offset", QueryPlan{
		Filter: Like(Field("url"), "%google%"),
		OrderBy: []OrderBySpec{
			{Field: "event_time", Desc: false},
			{Field: "seq", Desc: false},
		},
		PostProject: w14Proj("event_time", "seq", "url", "payload"),
		Offset:      3,
		Limit:       10,
	}, baseOpts, true)

	assertParity("Q23_StrSort_DESC_Ties_Offset", QueryPlan{
		Filter: Like(Field("url"), "%google%"),
		OrderBy: []OrderBySpec{
			{Field: "event_time", Desc: true},
			{Field: "seq", Desc: true},
		},
		PostProject: w14Proj("event_time", "seq", "url", "payload"),
		Offset:      2,
		Limit:       12,
	}, baseOpts, false)

	// 2. Int64 sort key (`event_ts`): ASC & DESC with ties + secondary sort + OFFSET.
	assertParity("Int64Sort_ASC_Ties_Offset", QueryPlan{
		Filter: Like(Field("url"), "%google%"),
		OrderBy: []OrderBySpec{
			{Field: "event_ts", Desc: false},
			{Field: "seq", Desc: false},
		},
		PostProject: w14Proj("event_ts", "seq", "url", "payload"),
		Offset:      4,
		Limit:       15,
	}, baseOpts, true)

	assertParity("Int64Sort_DESC_Ties_Offset", QueryPlan{
		Filter: Like(Field("url"), "%google%"),
		OrderBy: []OrderBySpec{
			{Field: "event_ts", Desc: true},
			{Field: "seq", Desc: true},
		},
		PostProject: w14Proj("event_ts", "seq", "url", "payload"),
		Offset:      2,
		Limit:       10,
	}, baseOpts, false)

	// 3. Nullable + Missing sort keys (string `opt_time` and int64 `opt_ts`),
	// all 4 combinations of ASC/DESC x NULLS FIRST/LAST.
	for _, col := range []string{"opt_time", "opt_ts"} {
		for _, desc := range []bool{false, true} {
			for _, nullsLast := range []bool{false, true} {
				assertParity(fmt.Sprintf("NullableSort_%s_desc=%v_nullsLast=%v", col, desc, nullsLast), QueryPlan{
					Filter: Like(Field("url"), "%google%"),
					OrderBy: []OrderBySpec{
						{Field: col, Desc: desc, NullsLast: nullsLast},
						{Field: "seq", Desc: desc},
					},
					PostProject: w14Proj(col, "seq", "url", "payload"),
					Offset:      2,
					Limit:       12,
				}, baseOpts, false)
			}
		}
	}

	// 4. Multi-predicate filters:
	// 4a. Selective int64 equality (`region = 3`) + `url LIKE '%google%'` (uses standard PREWHERE).
	assertParity("MultiPred_IntEq_And_DictLike", QueryPlan{
		Filter: And(
			Eq(Field("region"), Lit(Int64Value(3))),
			Like(Field("url"), "%google%"),
		),
		OrderBy: []OrderBySpec{
			{Field: "event_time", Desc: false},
			{Field: "seq", Desc: false},
		},
		PostProject: w14Proj("event_time", "region", "seq", "url", "payload"),
		Offset:      1,
		Limit:       10,
	}, baseOpts, false)

	// 4a2. Non-selective int64 filter (`region <> 3`) + `url LIKE '%google%'` (exercises preIntPreds in order-key-first prefilter).
	assertParity("MultiPred_IntNeq_And_DictLike", QueryPlan{
		Filter: And(
			Neq(Field("region"), Lit(Int64Value(3))),
			Like(Field("url"), "%google%"),
		),
		OrderBy: []OrderBySpec{
			{Field: "event_time", Desc: false},
			{Field: "seq", Desc: false},
		},
		PostProject: w14Proj("event_time", "region", "seq", "url", "payload"),
		Offset:      1,
		Limit:       10,
	}, baseOpts, true)

	// 4b. Always-true int64 zone predicate (`region <> 999`, FilterOnlyColumns) + `url LIKE '%google%'`.
	assertParity("MultiPred_AlwaysTrueInt_And_DictLike", QueryPlan{
		Filter: And(
			Neq(Field("region"), Lit(Int64Value(999))),
			Like(Field("url"), "%google%"),
		),
		OrderBy: []OrderBySpec{
			{Field: "event_ts", Desc: false},
			{Field: "seq", Desc: false},
		},
		PostProject: w14Proj("event_ts", "seq", "url", "payload"),
		Offset:      2,
		Limit:       10,
	}, baseOpts, true)

	// 4c. Two dict predicates (`url LIKE '%google%' AND referer <> ''`).
	assertParity("MultiPred_DictLike_And_DictNeq", QueryPlan{
		Filter: And(
			Like(Field("url"), "%google%"),
			Neq(Field("referer"), Lit(StringValue(""))),
		),
		OrderBy: []OrderBySpec{
			{Field: "event_time", Desc: false},
			{Field: "seq", Desc: false},
		},
		PostProject: w14Proj("event_time", "seq", "url", "referer", "payload"),
		Offset:      1,
		Limit:       10,
	}, baseOpts, true)

	// 4d. Multi-LIKE (`url LIKE '%google%' OR url LIKE '%yandex%'`).
	assertParity("MultiLike_Or", QueryPlan{
		Filter: Or(
			Like(Field("url"), "%google%"),
			Like(Field("url"), "%yandex%"),
		),
		OrderBy: []OrderBySpec{
			{Field: "event_time", Desc: false},
			{Field: "seq", Desc: false},
		},
		PostProject: w14Proj("event_time", "seq", "url", "payload"),
		Offset:      2,
		Limit:       15,
	}, baseOpts, true)

	// 4e. Negated LIKE (`url NOT LIKE '%example%'`).
	assertParity("NegatedLike", QueryPlan{
		Filter: &Expr{Kind: ExprLike, Child: Field("url"), Pattern: "%example%", Negated: true},
		OrderBy: []OrderBySpec{
			{Field: "event_ts", Desc: false},
			{Field: "seq", Desc: false},
		},
		PostProject: w14Proj("event_ts", "seq", "url", "payload"),
		Limit:       10,
	}, baseOpts, true)

	// 4f. Zero-match LIKE (`url LIKE '%never_matches_anything%'`).
	assertParity("ZeroMatch_Like", QueryPlan{
		Filter: Like(Field("url"), "%never_matches_anything%"),
		OrderBy: []OrderBySpec{
			{Field: "event_time", Desc: false},
			{Field: "seq", Desc: false},
		},
		PostProject: w14Proj("event_time", "seq", "url", "payload"),
		Limit:       10,
	}, baseOpts, false)

	// 5. IncludeDocIDs = true (OmitRowID=false, SkipOrderByDocIDTieBreak=false).
	// Also verifies exact Row.ID equality via checkID = !opts.OmitRowID.
	docIDOpts := QueryOptions{
		NullSemantics:            NullSemanticsSQL,
		Workers:                  4,
		OmitRowID:                false,
		SkipOrderByDocIDTieBreak: false,
	}
	assertParity("IncludeDocIDs_TieBreak", QueryPlan{
		Filter:      Like(Field("url"), "%google%"),
		OrderBy:     []OrderBySpec{{Field: "event_time", Desc: false}},
		PostProject: w14Proj("event_time", "url", "payload"),
		Offset:      2,
		Limit:       12,
	}, docIDOpts, false)

	// 5b. Prefix / Exact LIKE patterns stay on filter-first path (not orderFirstPF),
	// and preserve exact row parity.
	assertParity("PrefixLike_FilterFirst", QueryPlan{
		Filter: Like(Field("url"), "https://www.google.com/%"),
		OrderBy: []OrderBySpec{
			{Field: "event_time", Desc: false},
			{Field: "seq", Desc: false},
		},
		PostProject: w14Proj("event_time", "seq", "url", "payload"),
		Limit:       10,
	}, baseOpts, false)

	// 6. NullSemanticsMongo fail-open parity with nullable columns.
	mongoOpts := baseOpts
	mongoOpts.NullSemantics = NullSemanticsMongo
	assertParity("MongoNullSemantics_Nullable", QueryPlan{
		Filter: And(
			Neq(Field("opt_ts"), Lit(Int64Value(-1))),
			Like(Field("opt_phrase"), "%phrase%"),
		),
		OrderBy: []OrderBySpec{
			{Field: "opt_time", Desc: false, NullsLast: false},
			{Field: "seq", Desc: false},
		},
		PostProject: w14Proj("opt_time", "seq", "opt_phrase", "payload"),
		Offset:      1,
		Limit:       10,
	}, mongoOpts, false)

	// 7. MaxScanDocs accuracy even when topKBoundPreFilterGranule prunes granules.
	t.Run("MaxScanDocs_PrunedGranulesCounted", func(t *testing.T) {
		opts := baseOpts
		opts.MaxScanDocs = 5000 // < 90,000 total rows across 5 parts
		plan := QueryPlan{
			Filter: Like(Field("url"), "%google%"),
			OrderBy: []OrderBySpec{
				{Field: "event_time", Desc: false},
				{Field: "seq", Desc: false},
			},
			PostProject: w14Proj("event_time", "seq", "url", "payload"),
			Limit:       10,
		}
		cp, err := Compile(fx.colCol, fx.mgr, plan, opts)
		if err != nil {
			t.Fatalf("compile: %v", err)
		}
		if _, err := cp.Execute(ctx); !errors.Is(err, ErrScanLimitExceeded) {
			t.Fatalf("expected ErrScanLimitExceeded, got %v", err)
		}
	})

	// 8. MaxMemoryBytes enforcement.
	t.Run("MaxMemoryBytes", func(t *testing.T) {
		opts := baseOpts
		opts.MaxMemoryBytes = 256
		plan := QueryPlan{
			Filter: Like(Field("url"), "%google%"),
			OrderBy: []OrderBySpec{
				{Field: "event_time", Desc: false},
				{Field: "seq", Desc: false},
			},
			PostProject: w14Proj("event_time", "seq", "url", "payload"),
			Limit:       50,
		}
		cp, err := Compile(fx.colCol, fx.mgr, plan, opts)
		if err != nil {
			t.Fatalf("compile: %v", err)
		}
		if _, err := cp.Execute(ctx); !errors.Is(err, ErrMemoryLimitExceeded) {
			t.Fatalf("expected ErrMemoryLimitExceeded, got %v", err)
		}
	})
}

func TestW14TopN_MutationsVisibleParity(t *testing.T) {
	ctx := context.Background()
	fx := buildW14TopNFixture(t, 4, 10000, 1500, true, true)
	defer fx.cleanup()

	// Delete early winning rows across parts so batch.Visible != nil is exercised
	// in both tryExecColumnarDictStringTopK and execColumnarLateTopN.
	for p := 0; p < 4; p++ {
		for i := 0; i < 40; i += 2 {
			id := []byte(fmt.Sprintf("doc-%02d-%06d", p, i))
			if err := fx.rowCol.Delete(id); err != nil {
				t.Fatalf("rowCol.Delete(%s): %v", id, err)
			}
			if err := fx.colCol.Delete(id); err != nil {
				t.Fatalf("colCol.Delete(%s): %v", id, err)
			}
		}
	}

	opts := QueryOptions{
		NullSemantics:            NullSemanticsSQL,
		Workers:                  4,
		OmitRowID:                true,
		SkipOrderByDocIDTieBreak: true,
	}

	plans := []struct {
		name string
		plan QueryPlan
	}{
		{
			name: "DictStringTopK_Visible_Neq",
			plan: QueryPlan{
				Filter:      Neq(Field("search_phrase"), Lit(StringValue(""))),
				OrderBy:     []OrderBySpec{{Field: "search_phrase", Desc: true}},
				PostProject: w14Proj("search_phrase"),
				Offset:      2,
				Limit:       15,
			},
		},
		{
			name: "LateTopN_Visible_StrSort_Like",
			plan: QueryPlan{
				Filter: Like(Field("url"), "%google%"),
				OrderBy: []OrderBySpec{
					{Field: "event_time", Desc: false},
					{Field: "seq", Desc: false},
				},
				PostProject: w14Proj("event_time", "seq", "url", "payload"),
				Offset:      1,
				Limit:       15,
			},
		},
		{
			name: "LateTopN_Visible_IntSort_MultiPred",
			plan: QueryPlan{
				Filter: And(
					Eq(Field("region"), Lit(Int64Value(2))),
					Like(Field("url"), "%google%"),
				),
				OrderBy: []OrderBySpec{
					{Field: "event_ts", Desc: false},
					{Field: "seq", Desc: false},
				},
				PostProject: w14Proj("event_ts", "region", "seq", "url", "payload"),
				Limit:       10,
			},
		},
	}

	for _, tc := range plans {
		t.Run(tc.name, func(t *testing.T) {
			cpRow, err := Compile(fx.rowCol, fx.mgr, tc.plan, opts)
			if err != nil {
				t.Fatalf("compile row: %v", err)
			}
			wantRes, err := cpRow.Execute(ctx)
			if err != nil {
				t.Fatalf("exec row: %v", err)
			}

			cpCol, err := Compile(fx.colCol, fx.mgr, tc.plan, opts)
			if err != nil {
				t.Fatalf("compile col: %v", err)
			}
			gotRes, err := cpCol.Execute(ctx)
			if err != nil {
				t.Fatalf("exec col: %v", err)
			}
			w14AssertRowsEqual(t, tc.name, gotRes.Rows, wantRes.Rows)
		})
	}
}

func TestW14OrderFirstPreFilter_FallbackRejectedGranuleAndBlockCacheDisabled(t *testing.T) {
	// 1. Direct unit regression for CodeRabbit Major (4922363956):
	// When block cache is disabled, ScanProjectedColumnsParallel invokes
	// PreFilterGranule across every granule of a part BEFORE calling fn once on
	// the surviving granule(s). If granule 0 keeps rows and granule 1 is rejected,
	// granule 1 must invalidate saved survivor state BEFORE reusing its buffer so
	// fn never receives a stale/cleared survivor slice for granule 0.
	t.Run("RejectedGranuleInvalidatesSavedSurvivors", func(t *testing.T) {
		bound := &collections.ColumnTopKBound{Column: "event_ts", Desc: false, IsString: false}
		bound.Update(100)
		preds := []columnarFastPred{
			{slotIdx: 1, kind: colPredDictLike, likeFast: likeFastContains, likeNeedle: []byte("google")},
		}
		pf := buildTopKOrderFirstPreFilter(
			[]string{"event_ts", "url"},
			preds,
			bound,
			"event_ts",
			0,
			false,
			true,
			false,
			NullSemanticsSQL,
			1,
		)
		if pf == nil {
			t.Fatalf("expected non-nil topKOrderFirstPreFilter")
		}
		preFn := pf.makePreFilterGranuleFn(context.Background(), nil, 0, nil)

		g0 := &collections.ProjectedColumnBatch{
			Rows:                     3,
			PartIdx:                  1,
			Generation:               42,
			PartID:                   7,
			GranuleRowOffsets:        []int{0, 3},
			GranulePhysicalFirstRows: []int{0},
			Columns: []collections.ProjectedColumnSlice{
				{Name: "event_ts", Kind: collections.ProjectedColumnInt64, Int64s: []int64{50, 200, 75}},
			},
		}
		keep0, err := preFn(0, g0)
		if err != nil || !keep0 {
			t.Fatalf("granule 0 keep=(%v,%v), want (true,nil)", keep0, err)
		}

		// Granule 1 of the SAME part has 0 rows <= 100 and is rejected.
		g1 := &collections.ProjectedColumnBatch{
			Rows:                     3,
			PartIdx:                  1,
			Generation:               42,
			PartID:                   7,
			GranuleRowOffsets:        []int{0, 3},
			GranulePhysicalFirstRows: []int{3},
			Columns: []collections.ProjectedColumnSlice{
				{Name: "event_ts", Kind: collections.ProjectedColumnInt64, Int64s: []int64{500, 600, 700}},
			},
		}
		keep1, err := preFn(0, g1)
		if err != nil || keep1 {
			t.Fatalf("granule 1 keep=(%v,%v), want (false,nil)", keep1, err)
		}

		// Now fn receives the single surviving granule (g0): consumeSurvivingRows
		// MUST return ok=false (not ok=true with an empty slice!) so fn rescans
		// sortCol rather than silently dropping g0's surviving rows!
		if rows, _, ok := pf.consumeSurvivingRows(0, g0); ok {
			t.Fatalf("expected consumeSurvivingRows to return ok=false after rejected granule 1, got ok=true rows=%v", rows)
		}
	})

	// 2. Unit check for CodeRabbit Minor (4922363948): exact and prefix LIKE
	// patterns stay on filter-first PREWHERE rather than triggering orderFirstPF.
	t.Run("ExactAndPrefixLikeSkipOrderFirst", func(t *testing.T) {
		cols := []string{"event_time", "url"}
		for _, tc := range []struct {
			name string
			pred columnarFastPred
			want bool
		}{
			{"Exact", columnarFastPred{slotIdx: 1, kind: colPredDictLike, likeFast: likeFastExact, likeNeedle: []byte("foo")}, false},
			{"Prefix", columnarFastPred{slotIdx: 1, kind: colPredDictLike, likeFast: likeFastPrefix, likeNeedle: []byte("https://")}, false},
			{"MatchAll", columnarFastPred{slotIdx: 1, kind: colPredDictLike, likeFast: likeFastMatchAll}, false},
			{"CaseInsensitivePrefix", columnarFastPred{slotIdx: 1, kind: colPredDictLike, likeFast: likeFastPrefix, caseInsensitive: true}, true},
			{"Contains", columnarFastPred{slotIdx: 1, kind: colPredDictLike, likeFast: likeFastContains, likeNeedle: []byte("google")}, true},
			{"Suffix", columnarFastPred{slotIdx: 1, kind: colPredDictLike, likeFast: likeFastSuffix, likeNeedle: []byte(".html")}, true},
			{"General", columnarFastPred{slotIdx: 1, kind: colPredDictLike, likeFast: likeFastGeneral, likePattern: []byte("%a%b%")}, true},
			{"MultiLike", columnarFastPred{slotIdx: 1, kind: colPredDictMultiLike}, true},
		} {
			got := fastFilterHasExpensiveDictLikeOnOtherCol(cols, []columnarFastPred{tc.pred}, 0, "event_time")
			if got != tc.want {
				t.Fatalf("%s: fastFilterHasExpensiveDictLikeOnOtherCol=%v want %v", tc.name, got, tc.want)
			}
		}
	})

	// 3. End-to-end regression with TREEDB_COLUMN_BLOCK_CACHE_MB=0 (block cache
	// disabled in a fresh subprocess so the non-zero-copy PreFilterGranule path
	// runs across multi-granule parts where granule 0 survives and granules 1..2
	// are rejected!).
	t.Run("EndToEnd_BlockCacheDisabled", func(t *testing.T) {
		cmd := exec.Command(os.Args[0], "-test.run=^TestW14LateTopN_BlockCacheDisabledSubprocess$")
		cmd.Env = append(os.Environ(), "TREEDB_COLUMN_BLOCK_CACHE_MB=0", "TREEDB_W14_RUN_SUBPROCESS=1")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("block-cache-disabled subprocess failed: %v\n%s", err, string(out))
		}
	})
}

func TestW14LateTopN_BlockCacheDisabledSubprocess(t *testing.T) {
	if os.Getenv("TREEDB_W14_RUN_SUBPROCESS") != "1" {
		t.Skip("helper subprocess test invoked by TestW14OrderFirstPreFilter_FallbackRejectedGranuleAndBlockCacheDisabled")
	}
	ctx := context.Background()
	fx := buildW14TopNFixture(t, 4, 18000, 2000, true, false)
	defer fx.cleanup()

	opts := QueryOptions{
		NullSemantics:            NullSemanticsSQL,
		Workers:                  2,
		OmitRowID:                true,
		SkipOrderByDocIDTieBreak: true,
	}
	for _, tc := range []struct {
		name string
		plan QueryPlan
	}{
		{
			name: "StrEventTime_ASC_LikeGoogle",
			plan: QueryPlan{
				Filter: Like(Field("url"), "%google%"),
				OrderBy: []OrderBySpec{
					{Field: "event_time", Desc: false},
					{Field: "seq", Desc: false},
				},
				PostProject: w14Proj("event_time", "seq", "url", "payload"),
				Offset:      2,
				Limit:       12,
			},
		},
		{
			name: "Int64EventTS_ASC_LikeGoogle",
			plan: QueryPlan{
				Filter: Like(Field("url"), "%google%"),
				OrderBy: []OrderBySpec{
					{Field: "event_ts", Desc: false},
					{Field: "seq", Desc: false},
				},
				PostProject: w14Proj("event_ts", "seq", "url", "payload"),
				Offset:      2,
				Limit:       12,
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cpRow, err := Compile(fx.rowCol, fx.mgr, tc.plan, opts)
			if err != nil {
				t.Fatalf("compile row: %v", err)
			}
			wantRes, err := cpRow.Execute(ctx)
			if err != nil {
				t.Fatalf("exec row: %v", err)
			}
			cpCol, err := Compile(fx.colCol, fx.mgr, tc.plan, opts)
			if err != nil {
				t.Fatalf("compile col: %v", err)
			}
			gotRes, err := cpCol.Execute(ctx)
			if err != nil {
				t.Fatalf("exec col: %v", err)
			}
			w14AssertRowsEqual(t, tc.name, gotRes.Rows, wantRes.Rows)
		})
	}
}

func BenchmarkW14_DictStringTopK_Q25Shape_BeforeAfter(b *testing.B) {
	ctx := context.Background()
	// 8 parts x 32,768 rows (4 granules/part = 32 granules), 20,000 unique strings/part.
	fx := buildW14TopNFixture(b, 8, 32768, 20000, false, false)
	defer fx.cleanup()

	opts := QueryOptions{
		NullSemantics:            NullSemanticsSQL,
		Workers:                  4,
		OmitRowID:                true,
		SkipOrderByDocIDTieBreak: true,
	}
	plan := QueryPlan{
		Filter:      Neq(Field("search_phrase"), Lit(StringValue(""))),
		OrderBy:     []OrderBySpec{{Field: "search_phrase", Desc: true}},
		PostProject: w14Proj("search_phrase"),
		Limit:       10,
	}
	cp, err := Compile(fx.colCol, fx.mgr, plan, opts)
	if err != nil {
		b.Fatalf("Compile: %v", err)
	}

	for _, tc := range []struct {
		name       string
		disableW14 bool
	}{
		{"Before_ZCG_FullLUT", true},
		{"After_PartCol_InlineNeq", false},
	} {
		b.Run(tc.name, func(b *testing.B) {
			dictStringTopKDisableW14.Store(tc.disableW14)
			defer dictStringTopKDisableW14.Store(false)
			// Warm caches.
			if _, err := cp.Execute(ctx); err != nil {
				b.Fatalf("warm: %v", err)
			}
			b.ResetTimer()
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				res, err := cp.Execute(ctx)
				if err != nil || len(res.Rows) != 10 {
					b.Fatalf("exec: err=%v rows=%d", err, len(res.Rows))
				}
			}
		})
	}
}

func BenchmarkW14_LateTopN_LikeOrderBy_Q23Shape_BeforeAfter(b *testing.B) {
	ctx := context.Background()
	// 8 parts x 32,768 rows (4 granules/part = 32 granules), 20,000 unique URLs/part (~2 MB dict/part).
	fx := buildW14TopNFixture(b, 8, 32768, 20000, false, false)
	defer fx.cleanup()

	opts := QueryOptions{
		NullSemantics:            NullSemanticsSQL,
		Workers:                  4,
		OmitRowID:                true,
		SkipOrderByDocIDTieBreak: true,
	}

	shapes := []struct {
		name string
		plan QueryPlan
	}{
		{
			name: "StrEventTime_ASC_LikeGoogle",
			plan: QueryPlan{
				Filter:      Like(Field("url"), "%google%"),
				OrderBy:     []OrderBySpec{{Field: "event_time", Desc: false}},
				PostProject: w14Proj("event_time", "url", "payload"),
				Limit:       10,
			},
		},
		{
			name: "Int64EventTS_ASC_LikeGoogle",
			plan: QueryPlan{
				Filter:      Like(Field("url"), "%google%"),
				OrderBy:     []OrderBySpec{{Field: "event_ts", Desc: false}},
				PostProject: w14Proj("event_ts", "url", "payload"),
				Limit:       10,
			},
		},
	}

	for _, sh := range shapes {
		cp, err := Compile(fx.colCol, fx.mgr, sh.plan, opts)
		if err != nil {
			b.Fatalf("Compile(%s): %v", sh.name, err)
		}
		for _, mode := range []struct {
			name    string
			disable bool
		}{
			{"Before_LikePreFilter", true},
			{"After_OrderFirstLazyLike", false},
		} {
			b.Run(sh.name+"/"+mode.name, func(b *testing.B) {
				lateTopNOrderFirstDisable.Store(mode.disable)
				defer lateTopNOrderFirstDisable.Store(false)

				var lastPruned atomic.Int64
				hook := func(st collections.ColumnarBatchScanStats) {
					lastPruned.Store(st.PreFilterGranulesPruned)
				}
				prev := columnarPreFilterStatsHook.Swap(&hook)
				defer columnarPreFilterStatsHook.Store(prev)

				// Warm caches.
				if _, err := cp.Execute(ctx); err != nil {
					b.Fatalf("warm: %v", err)
				}
				b.ResetTimer()
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					res, err := cp.Execute(ctx)
					if err != nil || len(res.Rows) != 10 {
						b.Fatalf("exec: err=%v rows=%d", err, len(res.Rows))
					}
				}
				b.ReportMetric(float64(lastPruned.Load()), "pre_granules_pruned/op")
			})
		}
	}
}
