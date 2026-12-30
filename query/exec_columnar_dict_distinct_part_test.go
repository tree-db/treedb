package query

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sync/atomic"
	"testing"

	"github.com/zeebo/xxh3"
	treedb "treedb.dev"
	"treedb.dev/collections"
)

func TestDictDistinctPart_UnitPhase2LazyPromotionAndCompaction(t *testing.T) {
	// 1. Verify chooseDictDistinctParts scaling across worker counts and budgets.
	np, sh := chooseDictDistinctParts(16, 0)
	if np != dictDistinctDefaultParts || sh != 57 {
		t.Fatalf("unbounded w=16 layout=(%d,%d) want (%d,57)", np, sh, dictDistinctDefaultParts)
	}
	np192, sh192 := chooseDictDistinctParts(192, 0)
	if np192 != 512 || sh192 != 55 {
		t.Fatalf("unbounded w=192 layout=(%d,%d) want (512,55)", np192, sh192)
	}
	np512, sh512 := chooseDictDistinctParts(512, 0)
	if np512 != dictDistinctMaxParts || sh512 != 54 {
		t.Fatalf("unbounded w=512 layout=(%d,%d) want (%d,54)", np512, sh512, dictDistinctMaxParts)
	}
	npTight, shTight := chooseDictDistinctParts(8, 32<<10)
	if npTight > 16 || shTight < 60 {
		t.Fatalf("tight 32KiB layout=(%d,%d)", npTight, shTight)
	}
	npTiny, shTiny := chooseDictDistinctParts(8, 256)
	if npTiny != 1 || shTiny != 64 {
		t.Fatalf("tiny 256B layout=(%d,%d) want (1,64)", npTiny, shTiny)
	}
	if uint64(0xdeadbeefcafebabe)>>shTiny != 0 {
		t.Fatalf("expected shift 64 to map to partition 0")
	}

	// 2. Verify codeMap generation wraparound clears full backing slice.
	sc := &dictDistinctBatchScratch{nullActiveIdx: -1}
	var used, peak atomic.Int64
	if !sc.nextCodeMap(32, 0, &used, &peak) {
		t.Fatalf("nextCodeMap(32) failed")
	}
	sc.codeMapGen = math.MaxUint32
	full := sc.codeMap[:cap(sc.codeMap)]
	full[len(full)-1] = dictDistinctCodeSlot{gen: 1, entry: 99}
	if !sc.nextCodeMap(16, 0, &used, &peak) {
		t.Fatalf("nextCodeMap wraparound failed")
	}
	if sc.codeMapGen != 1 {
		t.Fatalf("codeMapGen=%d want 1", sc.codeMapGen)
	}
	if sc.codeMap[:cap(sc.codeMap)][cap(sc.codeMap)-1].gen != 0 {
		t.Fatalf("expected full backing slice cleared on wraparound")
	}

	// 3. Verify lazy firstVal promotion, NULL key, NULL-only group, string
	//    sibling in-place overwrite, and compactInPlace exactness.
	specs := []distinctSiblingAggSpec{
		{aggIdx: 1, op: AggCountStar, colSlot: -1},
		{aggIdx: 2, op: AggMin, colSlot: 2},
		{aggIdx: 3, op: AggMax, colSlot: 2},
	}
	kinds := []siblingAggKind{sibKindCountOnly, sibKindString, sibKindString}

	var pb dictDistinctPartBuf
	appendRec := func(key string, isNull bool, cnt int64, minS, maxS string, hasStr bool, vals []int64) {
		var kb []byte
		var h uint64
		if isNull {
			h = bytesKeyNullHash
		} else {
			kb = []byte(key)
			h = xxh3.Hash(kb)
		}
		var arena []byte
		aggs := make([]typedAggAccum, 3)
		aggs[0].count = cnt
		if hasStr {
			off1 := uint32(len(arena))
			arena = append(arena, minS...)
			aggs[1].setStrRange(off1, uint32(len(minS)))
			aggs[1].count = 1
			off2 := uint32(len(arena))
			arena = append(arena, maxS...)
			aggs[2].setStrRange(off2, uint32(len(maxS)))
			aggs[2].count = 1
		}
		sibBytes := dictDistinctSibEncodedBytes(specs, kinds, aggs)
		recSize := 16 + len(kb) + sibBytes + len(vals)*8
		pb.appendSliceValsFast(h, kb, isNull, vals, specs, kinds, aggs, arena, recSize)
	}

	// Single-val key seen twice with same value (stays in firstVal, never touches pairFlatSet).
	appendRec("solo", false, 2, "zzz_long_title", "aaa", true, []int64{42})
	appendRec("solo", false, 3, "b", "zzzz_longer_max", true, []int64{42})
	// Multi-val key across records with duplicates.
	appendRec("multi", false, 1, "m_mid", "m_mid", true, []int64{10, 20})
	appendRec("multi", false, 4, "m_a", "m_z", true, []int64{20, 30, 10})
	// NULL-only distinct values group (dc = 0).
	appendRec("null_vals", false, 2, "", "", false, nil)
	// Empty non-null string key.
	appendRec("", false, 1, "e1", "e1", true, []int64{7})
	// NULL group key.
	appendRec("", true, 2, "n2", "n2", true, []int64{100, 100})
	appendRec("", true, 1, "n1", "n9", true, []int64{200})

	var curMem, peakMem atomic.Int64
	compTbl := newDictDistinctPhase2Table(64, len(specs))
	var compSetHeld int64
	compSet := &pairFlatSet{}
	defer releasePairFlatSet(compSet, &curMem, &compSetHeld)

	safe, err := pb.compactInPlace(specs, kinds, NullSemanticsSQL, compTbl, compSet, &compSetHeld, 0, &curMem, &peakMem)
	if err != nil || !safe {
		t.Fatalf("compactInPlace: safe=%v err=%v", safe, err)
	}
	if pb.recCount != 5 {
		t.Fatalf("compacted recCount=%d want 5", pb.recCount)
	}

	// Consume compacted buffer into a fresh Phase-2 table and verify exact results.
	p2 := newDictDistinctPhase2Table(64, len(specs))
	var p2SetHeld int64
	p2Set := &pairFlatSet{}
	defer releasePairFlatSet(p2Set, &curMem, &p2SetHeld)
	setReady := false
	safe, err = p2.consumeFlatBuf(pb.buf, pb.recCount, specs, kinds, NullSemanticsSQL, p2Set, &setReady, 64, &p2SetHeld, 0, &curMem, &peakMem)
	if err != nil || !safe {
		t.Fatalf("consumeFlatBuf: safe=%v err=%v", safe, err)
	}
	if len(p2.keys) != 5 {
		t.Fatalf("p2 groups=%d want 5", len(p2.keys))
	}

	type wantGroup struct {
		dc   int64
		cnt  int64
		minS string
		maxS string
		null bool
	}
	want := map[string]wantGroup{
		"solo":      {dc: 1, cnt: 5, minS: "b", maxS: "zzzz_longer_max"},
		"multi":     {dc: 3, cnt: 5, minS: "m_a", maxS: "m_z"},
		"null_vals": {dc: 0, cnt: 2, null: true},
		"":          {dc: 1, cnt: 1, minS: "e1", maxS: "e1"},
		"<NULL>":    {dc: 2, cnt: 3, minS: "n1", maxS: "n9"},
	}
	for gi := range p2.keys {
		km := p2.keys[gi]
		k := "<NULL>"
		if km.length != dictDistinctNullKeyLen {
			k = string(p2.keyArena[km.off : km.off+km.length])
		}
		w, ok := want[k]
		if !ok {
			t.Fatalf("unexpected group key %q", k)
		}
		if p2.distinctCounts[gi] != w.dc {
			t.Fatalf("key %q dc=%d want %d", k, p2.distinctCounts[gi], w.dc)
		}
		base := gi * len(specs)
		if p2.aggs[base].count != w.cnt {
			t.Fatalf("key %q count=%d want %d", k, p2.aggs[base].count, w.cnt)
		}
		if w.null {
			if p2.aggs[base+1].count != 0 || p2.aggs[base+2].count != 0 {
				t.Fatalf("key %q expected null min/max", k)
			}
		} else {
			moff, mlen := p2.aggs[base+1].strRange()
			gotMin := string(p2.aggStrArena[moff : moff+mlen])
			xoff, xlen := p2.aggs[base+2].strRange()
			gotMax := string(p2.aggStrArena[xoff : xoff+xlen])
			if gotMin != w.minS || gotMax != w.maxS {
				t.Fatalf("key %q min=%q max=%q want (%q, %q)", k, gotMin, gotMax, w.minS, w.maxS)
			}
		}
		delete(want, k)
	}
	if len(want) != 0 {
		t.Fatalf("missing groups: %+v", want)
	}

	// 4. Verify compactInPlace charges CSR scratch buffers to curMem/peakMem
	//    and declines compaction cleanly without corrupting pb when maxMem
	//    cannot accommodate the CSR scratch allocation.
	var tightPB dictDistinctPartBuf
	for r := 0; r < 4; r++ {
		kb := []byte("csr_budget_key")
		h := xxh3.Hash(kb)
		vals := make([]int64, 16)
		for i := range vals {
			vals[i] = int64(r*8 + i)
		}
		recSize := 16 + len(kb) + len(vals)*8
		tightPB.appendSliceValsFast(h, kb, false, vals, nil, nil, nil, nil, recSize)
	}
	origBytes := append([]byte(nil), tightPB.buf...)
	origRecs := tightPB.recCount
	origVals := tightPB.valCount

	var cMem, cPeak atomic.Int64
	tightTbl := newDictDistinctPhase2Table(64, 0)
	// Pre-warm tightTbl backing slices so consumeFlatBuf needs zero growth and
	// the tight budget specifically exercises the CSR scratch reservation.
	if _, _, err := tightTbl.findOrInsert([]byte("csr_budget_key"), xxh3.Hash([]byte("csr_budget_key")), 0, nil, nil); err != nil {
		t.Fatalf("prewarm tightTbl: %v", err)
	}
	tightTbl.reset()
	tightTbl.accounted = tightTbl.approxBytes()
	cMem.Store(tightTbl.accounted)
	var tightSetHeld int64
	tightSet := &pairFlatSet{}
	defer releasePairFlatSet(tightSet, &cMem, &tightSetHeld)
	if err := tightSet.resetFor(64, 0, &cMem, &cPeak, &tightSetHeld); err != nil {
		t.Fatalf("tightSet.resetFor: %v", err)
	}
	// Budget fits existing compTbl + compSet, but NOT the CSR scratch (~224B).
	beforeCSR := cMem.Load()
	csrTightBudget := beforeCSR + 32
	safe, cerr := tightPB.compactInPlace(nil, nil, NullSemanticsSQL, tightTbl, tightSet, &tightSetHeld, csrTightBudget, &cMem, &cPeak)
	if !safe || !errors.Is(cerr, ErrMemoryLimitExceeded) {
		t.Fatalf("expected ErrMemoryLimitExceeded declining compaction, got safe=%v err=%v", safe, cerr)
	}
	if tightPB.recCount != origRecs || tightPB.valCount != origVals || string(tightPB.buf) != string(origBytes) {
		t.Fatalf("declined compaction modified pb: recs=%d/%d vals=%d/%d", tightPB.recCount, origRecs, tightPB.valCount, origVals)
	}
	if cMem.Load() != beforeCSR {
		t.Fatalf("curMem leaked after declined compaction: got %d want %d", cMem.Load(), beforeCSR)
	}

	// With sufficient budget, compaction succeeds, records CSR peak, and releases CSR scratch.
	cPeak.Store(beforeCSR)
	safe, cerr = tightPB.compactInPlace(nil, nil, NullSemanticsSQL, tightTbl, tightSet, &tightSetHeld, beforeCSR+4096, &cMem, &cPeak)
	if !safe || cerr != nil {
		t.Fatalf("expected compaction with sufficient CSR budget to succeed: safe=%v err=%v", safe, cerr)
	}
	if tightPB.recCount != 1 || tightPB.valCount != 40 {
		t.Fatalf("compacted tightPB recs=%d vals=%d want 1/40", tightPB.recCount, tightPB.valCount)
	}
	wantAfter := tightTbl.accounted + tightSetHeld
	if cMem.Load() != wantAfter {
		t.Fatalf("curMem not refunded after compaction: got %d want %d (tbl=%d set=%d)", cMem.Load(), wantAfter, tightTbl.accounted, tightSetHeld)
	}
	if cPeak.Load() <= wantAfter {
		t.Fatalf("expected peakMem > %d to include CSR scratch, got %d", wantAfter, cPeak.Load())
	}
}

func TestDictDistinctPart_ParityVsLegacyAndRow(t *testing.T) {
	ctx := context.Background()
	for _, nullable := range []bool{false, true} {
		modeName := "non_null"
		if nullable {
			modeName = "nullable"
		}
		t.Run(modeName, func(t *testing.T) {
			opts := treedb.OptionsFor(treedb.ProfileDurable, t.TempDir())
			opts.BackgroundCheckpointInterval = -1
			opts.BackgroundCheckpointIdleDuration = -1
			d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
			if err != nil {
				t.Fatalf("open backend: %v", err)
			}
			defer func() { _ = cleanupDB() }()
			mgr := collections.NewCollectionManager(d)
			defer func() { _ = mgr.Close() }()

			if _, err := mgr.CreateCollection(&collections.CollectionMeta{
				Name:    "ddp_row",
				Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
			}); err != nil {
				t.Fatalf("create row: %v", err)
			}
			nullStr := "false"
			if nullable {
				nullStr = "true"
			}
			colSpecJSON := fmt.Sprintf(`{
				"document_format": "json",
				"primary_layout": "row",
				"column_sidecars": {
					"profile_support": "benchmark-relaxed",
					"columns": [
						{"name": "UserID", "path": "UserID", "value_type": "int64", "nullable": %s, "owner": "typed_column_part"},
						{"name": "Metric", "path": "Metric", "value_type": "int64", "nullable": %s, "owner": "typed_column_part"},
						{"name": "Score", "path": "Score", "value_type": "double", "nullable": %s, "owner": "typed_column_part"},
						{"name": "SearchPhrase", "path": "SearchPhrase", "value_type": "string", "dictionary": true, "nullable": %s, "owner": "typed_column_part"},
						{"name": "Title", "path": "Title", "value_type": "string", "dictionary": true, "nullable": %s, "owner": "typed_column_part"},
						{"name": "URL", "path": "URL", "value_type": "string", "dictionary": true, "nullable": %s, "owner": "typed_column_part"},
						{"name": "RawNote", "path": "RawNote", "value_type": "string", "dictionary": false, "nullable": %s, "owner": "typed_column_part"}
					]
				}
			}`, nullStr, nullStr, nullStr, nullStr, nullStr, nullStr, nullStr)
			var colOpts collections.CollectionOptions
			if err := json.Unmarshal([]byte(colSpecJSON), &colOpts); err != nil {
				t.Fatalf("unmarshal colOpts: %v", err)
			}
			if _, err := mgr.CreateCollection(&collections.CollectionMeta{
				Name:    "ddp_col",
				Options: colOpts,
			}); err != nil {
				t.Fatalf("create col: %v", err)
			}
			rowCol, err := mgr.OpenCollection("ddp_row")
			if err != nil {
				t.Fatalf("open row: %v", err)
			}
			colCol, err := mgr.OpenCollection("ddp_col")
			if err != nil {
				t.Fatalf("open col: %v", err)
			}

			// 6 parts x 12,000 rows (multi-granule per part) with hot keys,
			// tail singletons, NULL keys, NULL-only distinct-val groups,
			// cross-part duplicates, and non-dict strings.
			const parts = 6
			const partRows = 12000
			for p := 0; p < parts; p++ {
				ids := make([][]byte, 0, partRows)
				docs := make([][]byte, 0, partRows)
				for j := 0; j < partRows; j++ {
					idx := p*partRows + j
					ids = append(ids, []byte(fmt.Sprintf("ddp_%08d", idx)))

					var phraseJSON, titleJSON, urlJSON, rawJSON, userJSON, metricJSON, scoreJSON string
					switch {
					case nullable && idx%67 == 0:
						phraseJSON = "null"
					case nullable && idx%97 == 1:
						phraseJSON = `"only_null_users"`
					case idx%4 != 0:
						phraseJSON = `""`
					case idx%16 == 0:
						phraseJSON = fmt.Sprintf(`"hot_phrase_%02d"`, (idx/16)%15)
					default:
						phraseJSON = fmt.Sprintf(`"tail_phrase_%04d"`, (idx/4)%1400)
					}

					if nullable && (idx%97 == 1 || idx%43 == 0) {
						userJSON = "null"
					} else {
						userJSON = fmt.Sprintf("%d", int64((idx/3)%2500+100))
					}

					if nullable && idx%31 == 0 {
						metricJSON = "null"
						scoreJSON = "null"
						titleJSON = "null"
						urlJSON = "null"
						rawJSON = "null"
					} else {
						metricJSON = fmt.Sprintf("%d", int64((idx%100)-40))
						scoreJSON = fmt.Sprintf("%.2f", float64(idx%40)*0.25)
						if idx%29 == 0 {
							titleJSON = fmt.Sprintf(`"Welcome Google Search %03d"`, idx%80)
						} else {
							titleJSON = fmt.Sprintf(`"Regular Page Title %03d"`, idx%350)
						}
						if idx%87 == 0 {
							urlJSON = fmt.Sprintf(`"https://maps.google.com/p/%d"`, idx%90)
						} else {
							urlJSON = fmt.Sprintf(`"https://example.org/item/%04d"`, idx%450)
						}
						rawJSON = fmt.Sprintf(`"raw_bucket_%03d"`, idx%120)
					}

					docs = append(docs, []byte(fmt.Sprintf(
						`{"UserID":%s,"Metric":%s,"Score":%s,"SearchPhrase":%s,"Title":%s,"URL":%s,"RawNote":%s}`,
						userJSON, metricJSON, scoreJSON, phraseJSON, titleJSON, urlJSON, rawJSON,
					)))
				}
				if _, err := rowCol.InsertBatch(ids, docs); err != nil {
					t.Fatalf("row InsertBatch %d: %v", p, err)
				}
				if _, err := colCol.InsertBatch(ids, docs); err != nil {
					t.Fatalf("col InsertBatch %d: %v", p, err)
				}
			}

			plans := []struct {
				name string
				plan QueryPlan
			}{
				{
					name: "q13_topk_limit10",
					plan: QueryPlan{
						Filter: Neq(Field("SearchPhrase"), Lit(StringValue(""))),
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
							Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")}},
						},
						OrderBy: []OrderBySpec{{Field: "u", Desc: true}, {Field: "SearchPhrase", NullsLast: true}},
						Limit:   10,
					},
				},
				{
					name: "q13_topk_offset5_limit10",
					plan: QueryPlan{
						Filter: Neq(Field("SearchPhrase"), Lit(StringValue(""))),
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
							Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")}},
						},
						OrderBy: []OrderBySpec{{Field: "u", Desc: true}, {Field: "SearchPhrase", NullsLast: true}},
						Offset:  5,
						Limit:   10,
					},
				},
				{
					name: "q13_full_and_having",
					plan: QueryPlan{
						Filter: Neq(Field("SearchPhrase"), Lit(StringValue(""))),
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
							Aggs: []AggSpec{
								{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
								{Name: "u2", Op: AggCountDistinct, Expr: Field("UserID")},
							},
						},
						Having:  Gte(Field("u"), Lit(Int64Value(5))),
						OrderBy: []OrderBySpec{{Field: "SearchPhrase", NullsLast: true}},
					},
				},
				{
					name: "q22_multi_dict_siblings_topk",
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
								{Name: "min_u", Op: AggMin, Expr: Field("URL")},
								{Name: "min_t", Op: AggMin, Expr: Field("Title")},
								{Name: "c", Op: AggCountStar},
								{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
							},
						},
						OrderBy: []OrderBySpec{{Field: "c", Desc: true}, {Field: "SearchPhrase", NullsLast: true}},
						Limit:   10,
					},
				},
				{
					name: "unfiltered_all_sibling_types",
					plan: QueryPlan{
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
							Aggs: []AggSpec{
								{Name: "c", Op: AggCountStar},
								{Name: "cnt_m", Op: AggCount, Expr: Field("Metric")},
								{Name: "sum_m", Op: AggSum, Expr: Field("Metric")},
								{Name: "avg_m", Op: AggAvg, Expr: Field("Metric")},
								{Name: "min_m", Op: AggMin, Expr: Field("Metric")},
								{Name: "max_m", Op: AggMax, Expr: Field("Metric")},
								{Name: "sum_s", Op: AggSum, Expr: Field("Score")},
								{Name: "avg_s", Op: AggAvg, Expr: Field("Score")},
								{Name: "min_s", Op: AggMin, Expr: Field("Score")},
								{Name: "max_s", Op: AggMax, Expr: Field("Score")},
								{Name: "min_t", Op: AggMin, Expr: Field("Title")},
								{Name: "max_t", Op: AggMax, Expr: Field("Title")},
								{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
							},
						},
						OrderBy: []OrderBySpec{{Field: "SearchPhrase", NullsLast: true}},
					},
				},
				{
					name: "plain_non_dict_string_key",
					plan: QueryPlan{
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "RawNote", Expr: Field("RawNote")}},
							Aggs: []AggSpec{
								{Name: "c", Op: AggCountStar},
								{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
							},
						},
						OrderBy: []OrderBySpec{{Field: "RawNote", NullsLast: true}},
					},
				},
				{
					name: "like_lut_filter_with_siblings",
					plan: QueryPlan{
						Filter: Like(Field("SearchPhrase"), "%hot%"),
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
							Aggs: []AggSpec{
								{Name: "c", Op: AggCountStar},
								{Name: "min_u", Op: AggMin, Expr: Field("URL")},
								{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
							},
						},
						OrderBy: []OrderBySpec{{Field: "SearchPhrase", NullsLast: true}},
					},
				},
			}

			verifyPlans := func(tag string, workerList []int) {
				for _, workers := range workerList {
					for _, tc := range plans {
						t.Run(fmt.Sprintf("%s_%s_w%d", tag, tc.name, workers), func(t *testing.T) {
							qOpts := QueryOptions{Workers: workers, NullSemantics: NullSemanticsSQL}
							rowCP, err := Compile(rowCol, mgr, tc.plan, qOpts)
							if err != nil {
								t.Fatalf("compile row: %v", err)
							}
							want, err := rowCP.Execute(ctx)
							if err != nil {
								t.Fatalf("exec row: %v", err)
							}

							// New 2-phase L2-partitioned path.
							dictDistinctPartForceDisable.Store(false)
							colCP, err := Compile(colCol, mgr, tc.plan, qOpts)
							if err != nil {
								t.Fatalf("compile col: %v", err)
							}
							got, err := colCP.Execute(ctx)
							if err != nil {
								t.Fatalf("exec col: %v", err)
							}
							if len(got.Rows) != len(want.Rows) {
								t.Fatalf("row count mismatch: got %d want %d", len(got.Rows), len(want.Rows))
							}
							for i := range want.Rows {
								for j := range want.Rows[i].Values {
									if cmp, _ := CompareValues(got.Rows[i].Values[j], want.Rows[i].Values[j], NullSemanticsSQL); cmp != 0 {
										t.Fatalf("row %d col %d mismatch: got %v want %v", i, j, got.Rows[i].Values[j], want.Rows[i].Values[j])
									}
									// Mutate returned byte slices to prove zero cache aliasing.
									if got.Rows[i].Values[j].Kind == KindString && len(got.Rows[i].Values[j].Bytes) > 0 {
										got.Rows[i].Values[j].Bytes[0] ^= 0xff
									}
								}
							}

							// Verify second execution after mutating returned bytes is unaffected.
							got2, err := colCP.Execute(ctx)
							if err != nil {
								t.Fatalf("exec col2: %v", err)
							}
							if len(got2.Rows) != len(want.Rows) {
								t.Fatalf("col2 row count mismatch: got %d want %d", len(got2.Rows), len(want.Rows))
							}
							for i := range want.Rows {
								for j := range want.Rows[i].Values {
									if cmp, _ := CompareValues(got2.Rows[i].Values[j], want.Rows[i].Values[j], NullSemanticsSQL); cmp != 0 {
										t.Fatalf("col2 row %d col %d mismatch after mutation: got %v want %v", i, j, got2.Rows[i].Values[j], want.Rows[i].Values[j])
									}
								}
							}

							// Legacy Mode B parity check.
							dictDistinctPartForceDisable.Store(true)
							defer dictDistinctPartForceDisable.Store(false)
							legacy, err := colCP.Execute(ctx)
							if err != nil {
								t.Fatalf("exec legacy: %v", err)
							}
							if len(legacy.Rows) != len(want.Rows) {
								t.Fatalf("legacy row count mismatch: got %d want %d", len(legacy.Rows), len(want.Rows))
							}
							for i := range want.Rows {
								for j := range want.Rows[i].Values {
									if cmp, _ := CompareValues(legacy.Rows[i].Values[j], want.Rows[i].Values[j], NullSemanticsSQL); cmp != 0 {
										t.Fatalf("legacy row %d col %d mismatch: got %v want %v", i, j, legacy.Rows[i].Values[j], want.Rows[i].Values[j])
									}
								}
							}
						})
					}
				}
			}

			verifyPlans("clean", []int{1, 4, 8})

			// Delete a slice of rows to exercise visibility bitmaps across parts.
			for j := 500; j < 3500; j += 7 {
				id := []byte(fmt.Sprintf("ddp_%08d", j))
				if err := rowCol.Delete(id); err != nil {
					t.Fatalf("row Delete: %v", err)
				}
				if err := colCol.Delete(id); err != nil {
					t.Fatalf("col Delete: %v", err)
				}
			}
			verifyPlans("mutated", []int{4})
		})
	}
}

func TestDictDistinctPart_MemoryBudgetAndCompaction(t *testing.T) {
	ctx := context.Background()
	opts := treedb.OptionsFor(treedb.ProfileDurable, t.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	defer func() { _ = cleanupDB() }()
	mgr := collections.NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "ddp_mem_row",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("create row: %v", err)
	}
	colSpecJSON := `{
		"document_format": "json",
		"primary_layout": "row",
		"column_sidecars": {
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "UserID", "path": "UserID", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "SearchPhrase", "path": "SearchPhrase", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
				{"name": "Title", "path": "Title", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"}
			]
		}
	}`
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(colSpecJSON), &colOpts); err != nil {
		t.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "ddp_mem_col",
		Options: colOpts,
	}); err != nil {
		t.Fatalf("create col: %v", err)
	}
	rowCol, err := mgr.OpenCollection("ddp_mem_row")
	if err != nil {
		t.Fatalf("open row: %v", err)
	}
	colCol, err := mgr.OpenCollection("ddp_mem_col")
	if err != nil {
		t.Fatalf("open col: %v", err)
	}

	// 12 parts x 3,000 rows = 36,000 duplicate-heavy rows across 80 unique phrases
	// and 200 unique UserIDs: raw cross-part duplicates exceed 512 KiB while the
	// compacted unique set easily fits inside 512 KiB.
	const parts = 12
	const partRows = 3000
	for p := 0; p < parts; p++ {
		ids := make([][]byte, 0, partRows)
		docs := make([][]byte, 0, partRows)
		for j := 0; j < partRows; j++ {
			idx := p*partRows + j
			ids = append(ids, []byte(fmt.Sprintf("mb_%08d", idx)))
			phrase := fmt.Sprintf("phrase_budget_%03d", j%80)
			title := fmt.Sprintf("title_budget_%03d", (j+p)%100)
			user := int64((j % 200) + 1)
			docs = append(docs, []byte(fmt.Sprintf(
				`{"UserID":%d,"SearchPhrase":%q,"Title":%q}`,
				user, phrase, title,
			)))
		}
		if _, err := rowCol.InsertBatch(ids, docs); err != nil {
			t.Fatalf("row InsertBatch %d: %v", p, err)
		}
		if _, err := colCol.InsertBatch(ids, docs); err != nil {
			t.Fatalf("col InsertBatch %d: %v", p, err)
		}
	}

	plans := []struct {
		name string
		plan QueryPlan
	}{
		{
			name: "q13_budget",
			plan: QueryPlan{
				Filter: Neq(Field("SearchPhrase"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
					Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")}},
				},
				OrderBy: []OrderBySpec{{Field: "SearchPhrase"}},
			},
		},
		{
			name: "q22_siblings_budget",
			plan: QueryPlan{
				Filter: Neq(Field("SearchPhrase"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "min_t", Op: AggMin, Expr: Field("Title")},
						{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
					},
				},
				OrderBy: []OrderBySpec{{Field: "SearchPhrase"}},
			},
		},
	}

	for _, tc := range plans {
		t.Run(tc.name, func(t *testing.T) {
			rowCP, err := Compile(rowCol, mgr, tc.plan, QueryOptions{Workers: 1, NullSemantics: NullSemanticsSQL})
			if err != nil {
				t.Fatalf("compile row: %v", err)
			}
			want, err := rowCP.Execute(ctx)
			if err != nil {
				t.Fatalf("exec row: %v", err)
			}

			tightCP, err := Compile(colCol, mgr, tc.plan, QueryOptions{
				Workers:        2,
				NullSemantics:  NullSemanticsSQL,
				MaxMemoryBytes: 512 << 10,
			})
			if err != nil {
				t.Fatalf("compile tight: %v", err)
			}
			got, err := tightCP.Execute(ctx)
			if err != nil {
				t.Fatalf("exec tight: %v", err)
			}
			if len(got.Rows) != len(want.Rows) {
				t.Fatalf("tight row count=%d want %d", len(got.Rows), len(want.Rows))
			}
			for i := range want.Rows {
				for j := range want.Rows[i].Values {
					if cmp, _ := CompareValues(got.Rows[i].Values[j], want.Rows[i].Values[j], NullSemanticsSQL); cmp != 0 {
						t.Fatalf("tight row %d col %d mismatch: got %v want %v", i, j, got.Rows[i].Values[j], want.Rows[i].Values[j])
					}
				}
			}

			tooTightCP, err := Compile(colCol, mgr, tc.plan, QueryOptions{
				Workers:        2,
				NullSemantics:  NullSemanticsSQL,
				MaxMemoryBytes: 256,
			})
			if err != nil {
				t.Fatalf("compile tooTight: %v", err)
			}
			if _, err := tooTightCP.Execute(ctx); !errors.Is(err, ErrMemoryLimitExceeded) {
				t.Fatalf("MaxMemoryBytes=256: got %v want ErrMemoryLimitExceeded", err)
			}

			scanLimCP, err := Compile(colCol, mgr, tc.plan, QueryOptions{
				Workers:       2,
				NullSemantics: NullSemanticsSQL,
				MaxScanDocs:   5000,
			})
			if err != nil {
				t.Fatalf("compile scanLim: %v", err)
			}
			if _, err := scanLimCP.Execute(ctx); !errors.Is(err, ErrScanLimitExceeded) {
				t.Fatalf("MaxScanDocs=5000: got %v want ErrScanLimitExceeded", err)
			}
		})
	}
}

func TestDictDistinctPart_FloatOverflowFallback(t *testing.T) {
	ctx := context.Background()
	opts := treedb.OptionsFor(treedb.ProfileDurable, t.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	defer func() { _ = cleanupDB() }()
	mgr := collections.NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "ddp_flt_row",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("create row: %v", err)
	}
	colSpecJSON := `{
		"document_format": "json",
		"primary_layout": "row",
		"column_sidecars": {
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "UserID", "path": "UserID", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "SearchPhrase", "path": "SearchPhrase", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
				{"name": "BigVal", "path": "BigVal", "value_type": "double", "nullable": false, "owner": "typed_column_part"}
			]
		}
	}`
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(colSpecJSON), &colOpts); err != nil {
		t.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "ddp_flt_col",
		Options: colOpts,
	}); err != nil {
		t.Fatalf("create col: %v", err)
	}
	rowCol, err := mgr.OpenCollection("ddp_flt_row")
	if err != nil {
		t.Fatalf("open row: %v", err)
	}
	colCol, err := mgr.OpenCollection("ddp_flt_col")
	if err != nil {
		t.Fatalf("open col: %v", err)
	}

	// Values near MaxFloat64/1.5 exceed maxSafeFloatPartSum and must cleanly
	// fall back to the general columnar path with exact parity against row scan.
	const huge = 1e308
	for p := 0; p < 2; p++ {
		ids := [][]byte{[]byte(fmt.Sprintf("f_%d_0", p)), []byte(fmt.Sprintf("f_%d_1", p))}
		docs := [][]byte{
			[]byte(fmt.Sprintf(`{"UserID":%d,"SearchPhrase":"alpha","BigVal":%g}`, p+1, huge)),
			[]byte(fmt.Sprintf(`{"UserID":%d,"SearchPhrase":"alpha","BigVal":%g}`, p+10, -huge)),
		}
		if _, err := rowCol.InsertBatch(ids, docs); err != nil {
			t.Fatalf("row InsertBatch: %v", err)
		}
		if _, err := colCol.InsertBatch(ids, docs); err != nil {
			t.Fatalf("col InsertBatch: %v", err)
		}
	}

	plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
			Aggs: []AggSpec{
				{Name: "s", Op: AggSum, Expr: Field("BigVal")},
				{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
			},
		},
	}
	qOpts := QueryOptions{Workers: 2, NullSemantics: NullSemanticsSQL}
	rowCP, err := Compile(rowCol, mgr, plan, qOpts)
	if err != nil {
		t.Fatalf("compile row: %v", err)
	}
	want, err := rowCP.Execute(ctx)
	if err != nil {
		t.Fatalf("exec row: %v", err)
	}
	colCP, err := Compile(colCol, mgr, plan, qOpts)
	if err != nil {
		t.Fatalf("compile col: %v", err)
	}
	got, err := colCP.Execute(ctx)
	if err != nil {
		t.Fatalf("exec col: %v", err)
	}
	if len(got.Rows) != len(want.Rows) {
		t.Fatalf("row count=%d want %d", len(got.Rows), len(want.Rows))
	}
	for i := range want.Rows {
		for j := range want.Rows[i].Values {
			if cmp, _ := CompareValues(got.Rows[i].Values[j], want.Rows[i].Values[j], NullSemanticsSQL); cmp != 0 {
				t.Fatalf("row %d col %d mismatch: got %v want %v", i, j, got.Rows[i].Values[j], want.Rows[i].Values[j])
			}
		}
	}
}

func openHighCardDictDistinctBenchCollection(b *testing.B, parts, partRows, uniquePhrases int) (*collections.Collection, *collections.CollectionManager, func()) {
	b.Helper()
	opts := treedb.OptionsFor(treedb.ProfileDurable, b.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		b.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)

	colSpecJSON := `{
		"document_format": "json",
		"primary_layout": "row",
		"column_sidecars": {
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "UserID", "path": "UserID", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "SearchPhrase", "path": "SearchPhrase", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
				{"name": "Title", "path": "Title", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
				{"name": "URL", "path": "URL", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"}
			]
		}
	}`
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(colSpecJSON), &colOpts); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		b.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "bench_ddp_highcard",
		Options: colOpts,
	}); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		b.Fatalf("create collection: %v", err)
	}
	col, err := mgr.OpenCollection("bench_ddp_highcard")
	if err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		b.Fatalf("open collection: %v", err)
	}

	// Precompute strings to speed up benchmark setup.
	hotPhrases := make([]string, 256)
	for i := range hotPhrases {
		hotPhrases[i] = fmt.Sprintf("hot_search_phrase_%03d", i)
	}

	for p := 0; p < parts; p++ {
		ids := make([][]byte, 0, partRows)
		docs := make([][]byte, 0, partRows)
		for j := 0; j < partRows; j++ {
			idx := p*partRows + j
			phrase := ""
			// ~25% non-empty SearchPhrase (ClickBench Q13 shape), spanning
			// `uniquePhrases` distinct strings across parts plus Zipfian hot keys.
			if j&3 == 0 {
				if j&31 == 0 {
					phrase = hotPhrases[(idx/32)&255]
				} else {
					// Mix cross-part overlap so every worker sees overlapping strings.
					h := uint64(idx/4)*0x9e3779b97f4a7c15 ^ uint64(p)*0x517cc1b727220a95
					phrase = fmt.Sprintf("search_query_term_%06d", h%uint64(uniquePhrases))
				}
			}
			title := fmt.Sprintf("regular_website_title_%05d", idx%25000)
			if j%40 == 0 {
				title = fmt.Sprintf("Google Search Results Page %04d", (idx/40)%2000)
			}
			url := fmt.Sprintf("https://example.org/p/%05d/article?k=%d", idx%30000, idx%100)
			if j%200 == 0 {
				url = fmt.Sprintf("https://maps.google.com/view/%d", idx%500)
			}
			userID := int64((idx/2)%150000 + 1)
			ids = append(ids, []byte(fmt.Sprintf("hc_%08d", idx)))
			docs = append(docs, []byte(fmt.Sprintf(
				`{"UserID":%d,"SearchPhrase":%q,"Title":%q,"URL":%q}`,
				userID, phrase, title, url,
			)))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			_ = mgr.Close()
			_ = cleanupDB()
			b.Fatalf("InsertBatch %d: %v", p, err)
		}
	}
	return col, mgr, func() {
		_ = mgr.Close()
		_ = cleanupDB()
	}
}

func BenchmarkDictDistinctPart_AB(b *testing.B) {
	// 32 parts x 32,768 rows = 1,048,576 rows, 100,000 unique cross-part
	// SearchPhrase strings, 16 workers (ClickBench Q13/Q22 high-cardinality shape).
	col, mgr, cleanup := openHighCardDictDistinctBenchCollection(b, 32, 32768, 100000)
	defer cleanup()
	ctx := context.Background()

	cases := []struct {
		name string
		plan QueryPlan
	}{
		{
			name: "Q13_1M_32p_100kUniq_16w",
			plan: QueryPlan{
				Filter: Neq(Field("SearchPhrase"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
					Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")}},
				},
				OrderBy: []OrderBySpec{{Field: "u", Desc: true}, {Field: "SearchPhrase"}},
				Limit:   10,
			},
		},
		{
			name: "Q13_WithSiblings_1M_32p_16w",
			plan: QueryPlan{
				Filter: Neq(Field("SearchPhrase"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
					Aggs: []AggSpec{
						{Name: "min_u", Op: AggMin, Expr: Field("URL")},
						{Name: "min_t", Op: AggMin, Expr: Field("Title")},
						{Name: "c", Op: AggCountStar},
						{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
					},
				},
				OrderBy: []OrderBySpec{{Field: "c", Desc: true}, {Field: "SearchPhrase"}},
				Limit:   10,
			},
		},
		{
			name: "Q22_MultiDictPreFilter_1M_32p_16w",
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
						{Name: "min_u", Op: AggMin, Expr: Field("URL")},
						{Name: "min_t", Op: AggMin, Expr: Field("Title")},
						{Name: "c", Op: AggCountStar},
						{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
					},
				},
				OrderBy: []OrderBySpec{{Field: "c", Desc: true}, {Field: "SearchPhrase"}},
				Limit:   10,
			},
		},
	}

	for _, tc := range cases {
		for _, mode := range []struct {
			name    string
			disable bool
		}{
			{name: "LegacyModeB", disable: true},
			{name: "L2Partitioned", disable: false},
		} {
			b.Run(tc.name+"/"+mode.name, func(b *testing.B) {
				dictDistinctPartForceDisable.Store(mode.disable)
				defer dictDistinctPartForceDisable.Store(false)

				cp, err := Compile(col, mgr, tc.plan, QueryOptions{
					Workers:        16,
					NullSemantics:  NullSemanticsSQL,
					MaxMemoryBytes: 256 << 20,
				})
				if err != nil {
					b.Fatalf("Compile: %v", err)
				}
				if _, err := cp.Execute(ctx); err != nil {
					b.Fatalf("warmup Execute: %v", err)
				}
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					res, err := cp.Execute(ctx)
					if err != nil {
						b.Fatalf("Execute: %v", err)
					}
					if len(res.Rows) == 0 {
						b.Fatalf("expected non-empty results")
					}
				}
			})
		}
	}
}

func TestDictDistinctPart_PopulateDictHashesPolicy(t *testing.T) {
	cases := []struct {
		name          string
		hasFastFilter bool
		keySlots      []int
		fastFilter    []columnarFastPred
		want          bool
	}{
		{
			name:          "no_fast_filter_enabled",
			hasFastFilter: false,
			keySlots:      []int{0},
			fastFilter:    []columnarFastPred{{kind: colPredDictLike, slotIdx: 1}},
			want:          true,
		},
		{
			name:          "same_col_neq_enabled",
			hasFastFilter: true,
			keySlots:      []int{0},
			fastFilter:    []columnarFastPred{{kind: colPredDictNeq, slotIdx: 0}},
			want:          true,
		},
		{
			name:          "q22_like_and_not_like_disabled",
			hasFastFilter: true,
			keySlots:      []int{0},
			fastFilter: []columnarFastPred{
				{kind: colPredDictLike, slotIdx: 1},
				{kind: colPredDictLike, slotIdx: 2, negated: true},
				{kind: colPredDictNeq, slotIdx: 0},
			},
			want: false,
		},
		{
			name:          "multi_like_disabled",
			hasFastFilter: true,
			keySlots:      []int{0},
			fastFilter:    []columnarFastPred{{kind: colPredDictMultiLike, slotIdx: 1}},
			want:          false,
		},
		{
			name:          "non_key_dict_eq_disabled",
			hasFastFilter: true,
			keySlots:      []int{0},
			fastFilter:    []columnarFastPred{{kind: colPredDictEq, slotIdx: 1}},
			want:          false,
		},
		{
			name:          "unknown_key_slots_with_key_dict_pred_disabled",
			hasFastFilter: true,
			keySlots:      nil,
			fastFilter:    []columnarFastPred{{kind: colPredDictNeq, slotIdx: 0}},
			want:          false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := dictDistinctPartWantPopulateDictHashes(tc.hasFastFilter, tc.keySlots, tc.fastFilter)
			if got != tc.want {
				t.Fatalf("dictDistinctPartWantPopulateDictHashes(%v, %v, %v) = %v, want %v",
					tc.hasFastFilter, tc.keySlots, tc.fastFilter, got, tc.want)
			}
		})
	}
}
