package query

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/zeebo/xxh3"
	"treedb.dev/collections"
)

func TestW16C_MKWordCanonicalHashParity(t *testing.T) {
	// Verify mkWordCanonicalHash + encodeMKWordTupleToBytes match
	// encodeAndHashMKRowKeyBound bit-for-bit across int64, bool, dict strings,
	// empty strings at code 0 and non-zero code, and CASE(dict, '').
	makeDict := func(entries []string) ([]byte, []uint32, []uint64) {
		var arena []byte
		offs := make([]uint32, 1, len(entries)+1)
		hashes := make([]uint64, len(entries))
		for i, s := range entries {
			arena = append(arena, s...)
			offs = append(offs, uint32(len(arena)))
			hashes[i] = radixHashStrString(s)
		}
		return arena, offs, hashes
	}

	a1, o1, h1 := makeDict([]string{"", "https://a.example/1", "https://b.example/2"})
	// Unsorted dictionary where "" is at non-zero index 2.
	a2, o2, h2 := makeDict([]string{"https://b.example/2", "https://c.example/3", ""})

	var curMem, peakMem atomic.Int64
	reg := newMKDictRefRegistry(1<<20, 4<<20, &curMem, &peakMem)
	defer reg.release()
	id1, ok1 := reg.registerWithHashes(a1, o1, h1)
	id2, ok2 := reg.registerWithHashes(a2, o2, h2)
	if !ok1 || !ok2 {
		t.Fatalf("registerWithHashes failed: ok1=%v ok2=%v", ok1, ok2)
	}
	refs := reg.snapshot()

	plan := &mkPlan{
		keys: []mkKeySpec{
			{kind: mkKeyDirectInt64, valKind: mkValInt64, slot: 0},
			{kind: mkKeyDirectBool, valKind: mkValBool, slot: 1},
			{kind: mkKeyDirectString, valKind: mkValString, slot: 2},
			{kind: mkKeyDirectString, valKind: mkValString, slot: 3},
		},
		nullBytes:    1,
		hasStrColKey: true,
		numStrKeys:   2,
		strKeyIdx:    []int{-1, -1, 0, 1},
		dictRefBytes: 1,
	}
	keyKinds := []mkValKind{mkValInt64, mkValBool, mkValString, mkValString}
	isStr := []bool{false, false, true, true}

	cols := []collections.ProjectedColumnSlice{
		{Kind: collections.ProjectedColumnInt64, Int64s: []int64{-7, 0, 42}},
		{Kind: collections.ProjectedColumnBool, Bools: []bool{false, true, true}},
		{
			Kind:          collections.ProjectedColumnString,
			DictArena:     a1,
			DictOffsets:   o1,
			DictCodesU32:  []uint32{0, 1, 2},
			DictHashes:    h1,
			DictImmutable: true,
		},
		{
			Kind:          collections.ProjectedColumnString,
			DictArena:     a2,
			DictOffsets:   o2,
			DictCodesU32:  []uint32{2, 0, 1}, // row 0 is "" at code 2!
			DictHashes:    h2,
			DictImmutable: true,
		},
	}
	strCols := make([]mkBatchStrCol, 4)
	sc2 := prepareMKBatchStrCol(&cols[2])
	sc2.dictRefID = id1
	sc2.emptyCode = 0
	strCols[2] = sc2
	sc3 := prepareMKBatchStrCol(&cols[3])
	sc3.dictRefID = id2
	strCols[3] = sc3

	boundByte := bindMKBatchKeys(nil, plan, cols, strCols, nil, 3, true)
	wordKeys, ok := bindMKWordBatchKeys(nil, plan, cols, strCols, nil, 3)
	if !ok {
		t.Fatalf("bindMKWordBatchKeys returned false")
	}

	var rec [mkWordMaxKeys]uint64
	for r := 0; r < 3; r++ {
		kbRef, hRef := encodeAndHashMKRowKeyBound(nil, boundByte, plan, cols, strCols, nil, r, true, 0)
		hDirect, ok := extractAndHashMKWordRow(&rec, wordKeys, r)
		if !ok {
			t.Fatalf("row %d: extractAndHashMKWordRow failed", r)
		}
		hCanon := mkWordCanonicalHash(rec[:4], keyKinds, refs)
		if hDirect != hRef || hCanon != hRef {
			t.Fatalf("row %d hash mismatch: ref=%#x direct=%#x canon=%#x", r, hRef, hDirect, hCanon)
		}
		kbWord := encodeMKWordTupleToBytes(nil, rec[:4], plan)
		if !mkEncodedKeysEqual(kbRef, kbWord, plan, refs) {
			t.Fatalf("row %d encoded key mismatch: ref=%x word=%x", r, kbRef, kbWord)
		}
	}

	// Cross-dict equality: "" as 0 vs "" at non-zero code (id2<<32 | 2),
	// and "https://b.example/2" at (id1<<32 | 2) vs (id2<<32 | 0).
	wA := []uint64{42, 1, 0, (uint64(id1) << 32) | 2}
	wB := []uint64{42, 1, (uint64(id2) << 32) | 2, (uint64(id2) << 32) | 0}
	if !mkWordKeysEqualCrossDict(wA, wB, isStr, refs) {
		t.Fatalf("expected cross-dict equal tuples to match")
	}
	wC := []uint64{42, 1, (uint64(id2) << 32) | 1, (uint64(id2) << 32) | 0}
	if mkWordKeysEqualCrossDict(wA, wC, isStr, refs) {
		t.Fatalf("expected differing tuples not to match")
	}
}

func TestW16C_MKSelectTopKCountIndices(t *testing.T) {
	// 200 groups with many ties on count=1, 2, 5, 10 and unique top counts.
	counts := make([]uint64, 200)
	for i := range counts {
		switch {
		case i%20 == 0:
			counts[i] = uint64(50 + i)
		case i%7 == 0:
			counts[i] = 10
		case i%3 == 0:
			counts[i] = 5
		default:
			counts[i] = 1
		}
	}

	for _, desc := range []bool{true, false} {
		// 1. Single-key mode: returns exact top-15 indices matching sorted order.
		sel, _, _ := mkSelectTopKCountIndices(counts, len(counts), 1, 0, 15, desc, true, false, false, 0, nil)
		if len(sel) != 15 {
			t.Fatalf("desc=%v single-key len=%d want 15", desc, len(sel))
		}
		// Compute reference 15th threshold.
		sorted := append([]uint64(nil), counts...)
		for i := 0; i < len(sorted); i++ {
			for j := i + 1; j < len(sorted); j++ {
				if (desc && sorted[j] > sorted[i]) || (!desc && sorted[j] < sorted[i]) {
					sorted[i], sorted[j] = sorted[j], sorted[i]
				}
			}
		}
		refCut := int64(sorted[14])
		for _, it := range sel {
			if int64(counts[it.gi]) != it.cnt {
				t.Fatalf("desc=%v stale cnt %d != %d", desc, it.cnt, counts[it.gi])
			}
			if (desc && it.cnt < refCut) || (!desc && it.cnt > refCut) {
				t.Fatalf("desc=%v selected cnt=%d worse than refCut=%d", desc, it.cnt, refCut)
			}
		}

		// 2. Multi-key mode: cutoff must be <= refCut (DESC) / >= refCut (ASC),
		// never excluding any tie on refCut.
		_, hasCut, cut := mkSelectTopKCountIndices(counts, len(counts), 1, 0, 15, desc, false, false, false, 0, nil)
		if !hasCut || cut != refCut {
			t.Fatalf("desc=%v multi-key hasCut=%v cut=%d want %d", desc, hasCut, cut, refCut)
		}
	}
}

func TestW16C_Q39_WordFastParityAndFallback(t *testing.T) {
	ctx := context.Background()

	// Build a multi-part non-null collection that exercises mkWordFast end-to-end
	// (including > 4096 distinct groups per part for adaptive local bailout +
	// Zipfian hot head for local pre-agg + multi-part cross-dict merging).
	mgr, col, cleanup := openW15BQ39BenchCollection(t, 60_000, 12_000, 6)
	defer cleanup()

	srcCase := Call("CASE",
		And(Eq(Field("SearchEngineID"), Lit(Int64Value(0))), Eq(Field("AdvEngineID"), Lit(Int64Value(0)))),
		Field("Referer"),
		Lit(StringValue("")),
	)

	plans := []struct {
		name           string
		plan           QueryPlan
		expectWordFast bool
	}{
		{
			name: "Q39_MultiKeyOrderBy_OffsetLimit",
			plan: QueryPlan{
				Filter: mkAnd(
					Eq(Field("CounterID"), Lit(Int64Value(62))),
					Gte(Field("EventDate"), Lit(Int64Value(1))),
					Lte(Field("EventDate"), Lit(Int64Value(31))),
					Eq(Field("IsRefresh"), Lit(Int64Value(0))),
				),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "TraficSourceID", Expr: Field("TraficSourceID")},
						{Name: "SearchEngineID", Expr: Field("SearchEngineID")},
						{Name: "AdvEngineID", Expr: Field("AdvEngineID")},
						{Name: "Src", Expr: srcCase},
						{Name: "URL", Expr: Field("URL")},
					},
					Aggs: []AggSpec{{Name: "PageViews", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("PageViews"), Desc: true},
					{Expr: Field("TraficSourceID")},
					{Expr: Field("SearchEngineID")},
					{Expr: Field("AdvEngineID")},
					{Expr: Field("Src")},
					{Expr: Field("URL")},
				},
				Limit:  10,
				Offset: 250,
			},
			expectWordFast: true,
		},
		{
			name: "Q39_SingleOrderBy_Desc_OffsetLimit",
			plan: QueryPlan{
				Filter: mkAnd(
					Eq(Field("CounterID"), Lit(Int64Value(62))),
					Eq(Field("IsRefresh"), Lit(Int64Value(0))),
				),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "TraficSourceID", Expr: Field("TraficSourceID")},
						{Name: "SearchEngineID", Expr: Field("SearchEngineID")},
						{Name: "AdvEngineID", Expr: Field("AdvEngineID")},
						{Name: "Src", Expr: srcCase},
						{Name: "URL", Expr: Field("URL")},
					},
					Aggs: []AggSpec{{Name: "PageViews", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("PageViews"), Desc: true},
				},
				Limit:  10,
				Offset: 500,
			},
			expectWordFast: true,
		},
		{
			name: "Q39_SingleOrderBy_Asc_OffsetLimit",
			plan: QueryPlan{
				Filter: Eq(Field("CounterID"), Lit(Int64Value(62))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "TraficSourceID", Expr: Field("TraficSourceID")},
						{Name: "Src", Expr: srcCase},
						{Name: "URL", Expr: Field("URL")},
					},
					Aggs: []AggSpec{{Name: "PageViews", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("PageViews"), Desc: false},
				},
				Limit:  15,
				Offset: 20,
			},
			expectWordFast: true,
		},
		{
			name: "Q39_WithHaving_And_Offset",
			plan: QueryPlan{
				Filter: Eq(Field("CounterID"), Lit(Int64Value(62))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "TraficSourceID", Expr: Field("TraficSourceID")},
						{Name: "SearchEngineID", Expr: Field("SearchEngineID")},
						{Name: "Src", Expr: srcCase},
						{Name: "URL", Expr: Field("URL")},
					},
					Aggs: []AggSpec{{Name: "PageViews", Op: AggCountStar}},
				},
				Having: Gte(Field("PageViews"), Lit(Int64Value(3))),
				OrderBy: []OrderBySpec{
					{Expr: Field("PageViews"), Desc: true},
					{Expr: Field("TraficSourceID")},
					{Expr: Field("SearchEngineID")},
					{Expr: Field("Src")},
					{Expr: Field("URL")},
				},
				Limit:  20,
				Offset: 5,
			},
			expectWordFast: true,
		},
		{
			name: "Q39_SingleOrderAscOffset",
			plan: QueryPlan{
				Filter: Eq(Field("CounterID"), Lit(Int64Value(62))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "TraficSourceID", Expr: Field("TraficSourceID")},
						{Name: "SearchEngineID", Expr: Field("SearchEngineID")},
						{Name: "AdvEngineID", Expr: Field("AdvEngineID")},
						{Name: "Src", Expr: srcCase},
						{Name: "URL", Expr: Field("URL")},
					},
					Aggs: []AggSpec{{Name: "PageViews", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{{Expr: Field("PageViews"), Desc: false}},
				Limit:   10,
				Offset:  40,
			},
			expectWordFast: true,
		},
		{
			name: "Q39_SingleOrderOffsetPastEnd",
			plan: QueryPlan{
				Filter: Eq(Field("CounterID"), Lit(Int64Value(62))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "TraficSourceID", Expr: Field("TraficSourceID")},
						{Name: "SearchEngineID", Expr: Field("SearchEngineID")},
						{Name: "AdvEngineID", Expr: Field("AdvEngineID")},
						{Name: "Src", Expr: srcCase},
						{Name: "URL", Expr: Field("URL")},
					},
					Aggs: []AggSpec{{Name: "PageViews", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{{Expr: Field("PageViews"), Desc: true}},
				Limit:   10,
				Offset:  50000,
			},
			expectWordFast: true,
		},
		{
			name: "Q39_EmptyMatch",
			plan: QueryPlan{
				Filter: Eq(Field("CounterID"), Lit(Int64Value(999999))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "TraficSourceID", Expr: Field("TraficSourceID")},
						{Name: "Src", Expr: srcCase},
						{Name: "URL", Expr: Field("URL")},
					},
					Aggs: []AggSpec{{Name: "PageViews", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{{Expr: Field("PageViews"), Desc: true}},
				Limit:   10,
			},
			expectWordFast: true,
		},
	}

	// Warm block cache so DictImmutable=true across all parts.
	warmCP, err := Compile(col, mgr, plans[0].plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4, MaxMemoryBytes: 512 << 20})
	if err != nil {
		t.Fatalf("warm compile: %v", err)
	}
	if _, err := warmCP.Execute(ctx); err != nil {
		t.Fatalf("warm exec: %v", err)
	}

	for _, tc := range plans {
		t.Run(tc.name, func(t *testing.T) {
			for _, workers := range []int{1, 4} {
				cp, err := Compile(col, mgr, tc.plan, QueryOptions{
					NullSemantics:  NullSemanticsSQL,
					Workers:        workers,
					MaxMemoryBytes: 512 << 20,
				})
				if err != nil {
					t.Fatalf("compile w=%d: %v", workers, err)
				}

				// Baseline: old byte-encoded path (word fast disabled).
				mkWordFastForceDisable.Store(true)
				wantRes, err := cp.Execute(ctx)
				mkWordFastForceDisable.Store(false)
				if err != nil {
					t.Fatalf("baseline exec w=%d: %v", workers, err)
				}

				// Optimized: fixed-word fast path enabled.
				wordHitsBefore := mkWordFastExecHits.Load()
				gotRes, err := cp.Execute(ctx)
				if err != nil {
					t.Fatalf("wordfast exec w=%d: %v", workers, err)
				}
				if tc.expectWordFast && !columnBlockCacheDisabledByEnv() && mkWordFastExecHits.Load() <= wordHitsBefore {
					t.Fatalf("expected mkWordFastExecHits increment (w=%d)", workers)
				}

				if len(tc.plan.OrderBy) == 1 {
					// Single ORDER BY column: counts at every position must match identically
					// (tie order among equal PageViews is unspecified in SQL).
					if len(gotRes.Rows) != len(wantRes.Rows) {
						t.Fatalf("w=%d row len=%d want %d", workers, len(gotRes.Rows), len(wantRes.Rows))
					}
					cntCol := len(tc.plan.GroupBy.Keys)
					for i := range wantRes.Rows {
						if gotRes.Rows[i].Values[cntCol].I64 != wantRes.Rows[i].Values[cntCol].I64 {
							t.Fatalf("w=%d row %d count=%d want %d", workers, i, gotRes.Rows[i].Values[cntCol].I64, wantRes.Rows[i].Values[cntCol].I64)
						}
					}
				} else {
					assertMKRowsParity(t, fmt.Sprintf("%s/w=%d", tc.name, workers), gotRes.Rows, wantRes.Rows)
				}
			}
		})
	}
}

func TestW16C_Q05_InlineShortEntryAndExactCacheParity(t *testing.T) {
	ctx := context.Background()

	// 1. Direct collision unit test for 32B inline (<=23B) and out-of-line (>23B)
	// entries in globalStrDistinctPhase2Set (including hash == 0 and mixed dict-ref).
	t.Run("Phase2Set_ShortInlineAndLongOutOfLineCollisions", func(t *testing.T) {
		var curMem, peakMem atomic.Int64
		set := newGlobalStrDistinctPhase2Set(64)
		set.accounted = set.approxBytes()
		curMem.Store(set.accounted)
		peakMem.Store(set.accounted)

		const hCol = uint64(0x123456789ABCDEF0)
		var buf []byte
		recs := 0
		add := func(h uint64, s string) {
			buf = appendTestInlineRec(buf, h, []byte(s))
			recs++
		}
		// Short strings (1..23B) with colliding hashes (including hash==0).
		add(0, "a")
		add(0, "a") // dup
		add(0, "b") // same len, colliding hash 0
		add(hCol, "short-8b")
		add(hCol, "short-8b") // dup 8B
		add(hCol, "short-16-bytes!!")
		add(hCol, "short-16-bytes!!") // dup 16B
		add(hCol, "short-23-bytes-exact!!!")
		add(hCol, "short-23-bytes-exact!!!") // dup 23B
		add(hCol, "short-23-bytes-other!!!") // same 23B len, diff bytes
		// Out-of-line strings (>= 24B) colliding on same hash.
		add(hCol, "long-string-24-bytes-000")
		add(hCol, "long-string-24-bytes-000") // dup 24B
		add(hCol, "long-string-24-bytes-111") // diff 24B
		add(hCol, "very-long-string-exceeding-23-bytes-for-out-of-line-zero-copy-storage")
		add(hCol, "very-long-string-exceeding-23-bytes-for-out-of-line-zero-copy-storage")

		set.zeroCopyChunks = append(set.zeroCopyChunks, buf)
		if err := set.consumeChunkZeroCopy(ctx, nil, 0, buf, recs, 0, &curMem, &peakMem); err != nil {
			t.Fatalf("consumeChunkZeroCopy: %v", err)
		}
		// Distinct: "a", "b", "short-8b", "short-16-bytes!!", "short-23-bytes-exact!!!",
		// "short-23-bytes-other!!!", "long-string-24-bytes-000", "long-string-24-bytes-111", "very-long-..." = 9.
		if len(set.entries) != 9 {
			t.Fatalf("len(entries)=%d want 9", len(set.entries))
		}

		// Mix with dict-ref records matching both inline (<=23B) and out-of-line (>23B) entries.
		reg := buildTestDictRefView([]string{
			"short-23-bytes-exact!!!",
			"long-string-24-bytes-000",
			"brand-new-dictref-short",
			"brand-new-dictref-long-string-over-24-bytes",
		})
		var refBuf []byte
		refBuf = appendTestRefRec(refBuf, hCol, 1, 0)                                                             // dup of inline 23B
		refBuf = appendTestRefRec(refBuf, hCol, 1, 1)                                                             // dup of out-of-line 24B
		refBuf = appendTestRefRec(refBuf, hCol, 1, 2)                                                             // new (colliding hash)
		refBuf = appendTestRefRec(refBuf, xxh3.Hash([]byte("brand-new-dictref-long-string-over-24-bytes")), 1, 3) // new
		if err := set.consumeRefChunkMixed(ctx, nil, refBuf, 4, reg, 0, &curMem, &peakMem); err != nil {
			t.Fatalf("consumeRefChunkMixed: %v", err)
		}
		if len(set.entries) != 11 {
			t.Fatalf("after mixed len(entries)=%d want 11", len(set.entries))
		}
	})

	// 2. End-to-end parity across high-dup short strings, 0%-dup unique strings
	// (exercising exact-cache adaptive bailout), UTF-8, empty strings, and tight budgets.
	for _, shape := range []struct {
		name      string
		allUnique bool
	}{
		{name: "HighDupShortAndMedium", allUnique: false},
		{name: "ZeroDupAdaptiveBailout", allUnique: true},
	} {
		t.Run(shape.name, func(t *testing.T) {
			mgr, col, cleanup := openW15AQ05Collection(t, "w16c_q05_"+shape.name, false)
			defer cleanup()

			const (
				numParts    = 24
				rowsPerPart = 1024
			)
			want := make(map[string]struct{}, numParts*rowsPerPart)
			for p := 0; p < numParts; p++ {
				ids := make([][]byte, rowsPerPart)
				docs := make([][]byte, rowsPerPart)
				for i := 0; i < rowsPerPart; i++ {
					idx := p*rowsPerPart + i
					ids[i] = []byte(fmt.Sprintf("k-%06d", idx))
					var s string
					if shape.allUnique {
						s = fmt.Sprintf("uniq-%02d-%06d-xy", p, idx)
					} else {
						switch {
						case i%10 < 5:
							s = ""
						case i%10 < 8:
							s = fmt.Sprintf("запрос %04d", (idx*13)%300) // ~18B UTF-8
						case i%10 == 8:
							s = fmt.Sprintf("medium-query-phrase-len-30-%04d", (idx*7)%400) // 31B (>23B, <=55B)
						default:
							s = fmt.Sprintf("tail-phrase-%02d-%06d", p, idx%8000)
						}
					}
					want[s] = struct{}{}
					docs[i] = []byte(fmt.Sprintf(`{"SearchPhrase":%q}`, s))
				}
				if _, err := col.InsertBatch(ids, docs); err != nil {
					t.Fatalf("InsertBatch p=%d: %v", p, err)
				}
			}
			wantCount := int64(len(want))
			plan := QueryPlan{
				GroupBy: &GroupBySpec{Aggs: []AggSpec{{Name: "cd", Op: AggCountDistinct, Expr: Field("SearchPhrase")}}},
			}

			for _, workers := range []int{1, 4, 8} {
				for _, budget := range []int64{0, 2 << 20, 64 << 20} {
					cp, err := Compile(col, mgr, plan, QueryOptions{
						NullSemantics:  NullSemanticsSQL,
						Workers:        workers,
						MaxMemoryBytes: budget,
					})
					if err != nil {
						t.Fatalf("compile w=%d b=%d: %v", workers, budget, err)
					}
					globalStrDistinctW16COptForceDisable.Store(true)
					resBase, err := cp.Execute(ctx)
					globalStrDistinctW16COptForceDisable.Store(false)
					if err != nil {
						t.Fatalf("base exec w=%d b=%d: %v", workers, budget, err)
					}
					resOpt, err := cp.Execute(ctx)
					if err != nil {
						t.Fatalf("opt exec w=%d b=%d: %v", workers, budget, err)
					}
					if len(resBase.Rows) != 1 || resBase.Rows[0].Values[0].I64 != wantCount {
						t.Fatalf("base w=%d b=%d got %+v want %d", workers, budget, resBase.Rows, wantCount)
					}
					if len(resOpt.Rows) != 1 || resOpt.Rows[0].Values[0].I64 != wantCount {
						t.Fatalf("opt w=%d b=%d got %+v want %d", workers, budget, resOpt.Rows, wantCount)
					}
				}
			}
		})
	}
}

func TestW16C_Q05_CollectNewCodesBitsU32_AlignmentAndRuns(t *testing.T) {
	const dictLen = 200
	patterns := []struct {
		name  string
		build func(n int) []uint32
	}{
		{
			name: "SparseDominantZero",
			build: func(n int) []uint32 {
				out := make([]uint32, n)
				for i := range out {
					if i%9 == 3 {
						out[i] = uint32((i * 17) % dictLen)
					}
				}
				return out
			},
		},
		{
			name: "ClusteredRunsAndOutOfRange",
			build: func(n int) []uint32 {
				out := make([]uint32, n)
				for i := range out {
					switch {
					case i%31 == 0:
						out[i] = dictLen + uint32(i%5) // out-of-range
					default:
						out[i] = uint32((i / 6) % dictLen)
					}
				}
				return out
			},
		},
		{
			name: "HighCardUniform",
			build: func(n int) []uint32 {
				out := make([]uint32, n)
				for i := range out {
					out[i] = uint32((i*73 + 11) % (dictLen + 3))
				}
				return out
			},
		},
	}

	for _, pat := range patterns {
		for _, n := range []int{0, 1, 2, 7, 8, 9, 15, 16, 17, 63, 64, 65, 513} {
			for _, offset := range []int{0, 1} {
				raw := pat.build(n + offset)
				codes := raw[offset:]

				seenRef := make([]uint8, dictLen)
				wantSlice := collectGlobalStrDistinctNewCodes(codes, nil, len(codes), nil, false, false, nil, seenRef, nil)
				wantSet := make(map[uint32]struct{}, len(wantSlice))
				for _, c := range wantSlice {
					wantSet[c] = struct{}{}
				}

				seenBits := make([]uint64, (dictLen+63)>>6)
				gotSlice := collectGlobalStrDistinctNewCodesBitsU32(codes, nil, len(codes), nil, false, false, nil, seenBits, dictLen, nil)
				if len(gotSlice) != len(wantSet) {
					t.Fatalf("%s n=%d off=%d: len(got)=%d want=%d", pat.name, n, offset, len(gotSlice), len(wantSet))
				}
				gotSet := make(map[uint32]struct{}, len(gotSlice))
				for _, c := range gotSlice {
					if _, dup := gotSet[c]; dup {
						t.Fatalf("%s n=%d off=%d: duplicate emitted code %d", pat.name, n, offset, c)
					}
					if _, ok := wantSet[c]; !ok {
						t.Fatalf("%s n=%d off=%d: unexpected code %d", pat.name, n, offset, c)
					}
					gotSet[c] = struct{}{}
				}
			}
		}
	}
}

func TestW16C_Q39_Q05_ConcurrentRace(t *testing.T) {
	ctx := context.Background()
	mgr, col, cleanup := openW15BQ39BenchCollection(t, 24_000, 4_000, 4)
	defer cleanup()

	srcCase := Call("CASE",
		And(Eq(Field("SearchEngineID"), Lit(Int64Value(0))), Eq(Field("AdvEngineID"), Lit(Int64Value(0)))),
		Field("Referer"),
		Lit(StringValue("")),
	)
	q39Plan := QueryPlan{
		Filter: Eq(Field("CounterID"), Lit(Int64Value(62))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "TraficSourceID", Expr: Field("TraficSourceID")},
				{Name: "SearchEngineID", Expr: Field("SearchEngineID")},
				{Name: "AdvEngineID", Expr: Field("AdvEngineID")},
				{Name: "Src", Expr: srcCase},
				{Name: "URL", Expr: Field("URL")},
			},
			Aggs: []AggSpec{{Name: "PageViews", Op: AggCountStar}},
		},
		OrderBy: []OrderBySpec{
			{Expr: Field("PageViews"), Desc: true},
			{Expr: Field("TraficSourceID")},
			{Expr: Field("URL")},
		},
		Limit:  10,
		Offset: 50,
	}
	q05Plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Aggs: []AggSpec{{Name: "cd", Op: AggCountDistinct, Expr: Field("URL")}},
		},
	}

	cp39, err := Compile(col, mgr, q39Plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4, MaxMemoryBytes: 256 << 20})
	if err != nil {
		t.Fatalf("compile q39: %v", err)
	}
	cp05, err := Compile(col, mgr, q05Plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4, MaxMemoryBytes: 256 << 20})
	if err != nil {
		t.Fatalf("compile q05: %v", err)
	}
	want39, err := cp39.Execute(ctx)
	if err != nil {
		t.Fatalf("ref q39: %v", err)
	}
	want05, err := cp05.Execute(ctx)
	if err != nil {
		t.Fatalf("ref q05: %v", err)
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for iter := 0; iter < 3; iter++ {
				if id%2 == 0 {
					got, err := cp39.Execute(ctx)
					if err != nil {
						errCh <- err
						return
					}
					if len(got.Rows) != len(want39.Rows) {
						errCh <- fmt.Errorf("q39 rows=%d want %d", len(got.Rows), len(want39.Rows))
						return
					}
				} else {
					got, err := cp05.Execute(ctx)
					if err != nil {
						errCh <- err
						return
					}
					if len(got.Rows) != 1 || got.Rows[0].Values[0].I64 != want05.Rows[0].Values[0].I64 {
						errCh <- fmt.Errorf("q05 got=%+v want=%+v", got.Rows, want05.Rows)
						return
					}
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

// BenchmarkW16C_Q39_MultiKeyCaseGroupBy_AB measures BEFORE (pre-W16C byte-encoded
// dict-ref path) vs AFTER (W16C fixed-word per-part code-space pre-agg + word
// Phase-2 + shared global Top-K cutoff & deferred decoding) on the exact Q39 shape.
func BenchmarkW16C_Q39_MultiKeyCaseGroupBy_AB(b *testing.B) {
	ctx := context.Background()
	// 2M rows across 8 parts with 200k unique URL+Referer strings (ClickBench Q39 shape).
	mgr, col, cleanup := openW15BQ39BenchCollection(b, 2_000_000, 200_000, 8)
	defer cleanup()

	srcCase := Call("CASE",
		And(Eq(Field("SearchEngineID"), Lit(Int64Value(0))), Eq(Field("AdvEngineID"), Lit(Int64Value(0)))),
		Field("Referer"),
		Lit(StringValue("")),
	)
	planSingleOrder := QueryPlan{
		Filter: mkAnd(
			Eq(Field("CounterID"), Lit(Int64Value(62))),
			Gte(Field("EventDate"), Lit(Int64Value(1))),
			Lte(Field("EventDate"), Lit(Int64Value(31))),
			Eq(Field("IsRefresh"), Lit(Int64Value(0))),
		),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "TraficSourceID", Expr: Field("TraficSourceID")},
				{Name: "SearchEngineID", Expr: Field("SearchEngineID")},
				{Name: "AdvEngineID", Expr: Field("AdvEngineID")},
				{Name: "Src", Expr: srcCase},
				{Name: "URL", Expr: Field("URL")},
			},
			Aggs: []AggSpec{{Name: "PageViews", Op: AggCountStar}},
		},
		OrderBy: []OrderBySpec{
			{Expr: Field("PageViews"), Desc: true},
		},
		Limit:  10,
		Offset: 1000,
	}

	cp, err := Compile(col, mgr, planSingleOrder, QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		Workers:        8,
		MaxMemoryBytes: 1 << 30,
	})
	if err != nil {
		b.Fatalf("compile: %v", err)
	}

	// Warm block cache & verify parity.
	mkWordFastForceDisable.Store(true)
	baseRes, err := cp.Execute(ctx)
	mkWordFastForceDisable.Store(false)
	if err != nil || len(baseRes.Rows) != 10 {
		b.Fatalf("warm base: len=%d err=%v", len(baseRes.Rows), err)
	}
	optRes, err := cp.Execute(ctx)
	if err != nil || len(optRes.Rows) != 10 {
		b.Fatalf("warm opt: len=%d err=%v", len(optRes.Rows), err)
	}
	for i := range baseRes.Rows {
		if baseRes.Rows[i].Values[5].I64 != optRes.Rows[i].Values[5].I64 {
			b.Fatalf("parity mismatch row %d: base=%d opt=%d", i, baseRes.Rows[i].Values[5].I64, optRes.Rows[i].Values[5].I64)
		}
	}

	b.Run("BEFORE_ByteDictRef", func(b *testing.B) {
		mkWordFastForceDisable.Store(true)
		defer mkWordFastForceDisable.Store(false)
		if _, err := cp.Execute(ctx); err != nil {
			b.Fatalf("warm: %v", err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := cp.Execute(ctx)
			if err != nil || len(res.Rows) != 10 {
				b.Fatalf("exec: len=%d err=%v", len(res.Rows), err)
			}
		}
	})

	b.Run("AFTER_WordFast", func(b *testing.B) {
		mkWordFastForceDisable.Store(false)
		if _, err := cp.Execute(ctx); err != nil {
			b.Fatalf("warm: %v", err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := cp.Execute(ctx)
			if err != nil || len(res.Rows) != 10 {
				b.Fatalf("exec: len=%d err=%v", len(res.Rows), err)
			}
		}
	})
}

// BenchmarkW16C_Q05_GlobalStringCountDistinct_AB measures BEFORE (pre-W16C
// []uint8 seen + no shared hot inline table) vs AFTER (W16C []uint64 bitset
// seen + 8-code SWAR run-skip + dict-exhaustion early exit + L1d partCur +
// 2-way 64B-cache-line shared read-only hot inline dedup table + 24B AoS
// zero-copy Phase-2 entries).
func BenchmarkW16C_Q05_GlobalStringCountDistinct_AB(b *testing.B) {
	ctx := context.Background()
	mgr, col, cleanup := openW15AQ05Collection(b, "bench_w16c_q05_208p", false)
	defer cleanup()

	// ClickBench SearchPhrase shape: 208 parts x 32768 rows = 6.8M rows,
	// ~80% empty "", ~15% Zipfian shared short phrases (~18B), ~5% unique tail.
	const (
		numParts    = 208
		rowsPerPart = 32768
	)
	want := make(map[string]struct{}, 1<<18)
	var idBuf []byte
	var docBuf []byte
	ids := make([][]byte, rowsPerPart)
	docs := make([][]byte, rowsPerPart)
	for p := 0; p < numParts; p++ {
		idBuf = idBuf[:0]
		docBuf = docBuf[:0]
		for i := 0; i < rowsPerPart; i++ {
			idx := p*rowsPerPart + i
			idStart := len(idBuf)
			idBuf = append(idBuf, 'q')
			idBuf = strconv.AppendInt(idBuf, int64(idx), 10)
			ids[i] = idBuf[idStart:len(idBuf)]

			var s string
			r := i % 100
			switch {
			case r < 80:
				s = ""
			case r < 90:
				// Hot head (~1000 phrases recurring across all 208 parts).
				s = fmt.Sprintf("hot query %04d", (i*13+p*7)%1000)
			case r < 96:
				// Mid Zipf (~16k phrases shared across parts).
				s = fmt.Sprintf("search term %06d", (i*17+p*131)%16000)
			default:
				// Long tail (~250k distinct phrases).
				s = fmt.Sprintf("tail-%03d-%08d", p%16, idx%250000)
			}
			want[s] = struct{}{}
			dStart := len(docBuf)
			docBuf = append(docBuf, `{"SearchPhrase":"`...)
			docBuf = append(docBuf, s...)
			docBuf = append(docBuf, `"}`...)
			docs[i] = docBuf[dStart:len(docBuf)]
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			b.Fatalf("InsertBatch p=%d: %v", p, err)
		}
	}
	wantCount := int64(len(want))

	plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Aggs: []AggSpec{{Name: "cd", Op: AggCountDistinct, Expr: Field("SearchPhrase")}},
		},
	}
	cp, err := Compile(col, mgr, plan, QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		Workers:        16,
		MaxMemoryBytes: 512 << 20,
	})
	if err != nil {
		b.Fatalf("compile: %v", err)
	}

	// Warm block cache + DictHashes.
	res, err := cp.Execute(ctx)
	if err != nil || len(res.Rows) != 1 || res.Rows[0].Values[0].I64 != wantCount {
		b.Fatalf("warm exec err=%v rows=%+v want=%d", err, res.Rows, wantCount)
	}

	for _, arm := range []struct {
		name    string
		disable bool
	}{
		{name: "BEFORE_PreW16C", disable: true},
		{name: "AFTER_W16C", disable: false},
	} {
		b.Run(arm.name, func(b *testing.B) {
			globalStrDistinctW16COptForceDisable.Store(arm.disable)
			defer globalStrDistinctW16COptForceDisable.Store(false)
			if _, err := cp.Execute(ctx); err != nil {
				b.Fatalf("warm: %v", err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				r, err := cp.Execute(ctx)
				if err != nil {
					b.Fatalf("exec: %v", err)
				}
				if len(r.Rows) != 1 || r.Rows[0].Values[0].I64 != wantCount {
					b.Fatalf("got %+v want %d", r.Rows, wantCount)
				}
			}
		})
	}
}

// Keep unused imports clean if math is referenced in future subtests.
var _ = math.MaxInt64
