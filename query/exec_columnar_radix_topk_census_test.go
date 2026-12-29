package query

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"sync/atomic"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

func TestRadixTopKCensus_Q33Q34TiesNullsAndOffsetsParity(t *testing.T) {
	ctx := context.Background()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() {
		_ = d.Close()
		cleanup()
	}()
	mgr := collections.NewCollectionManager(d)
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "URL", "path": "URL", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "q33_q34_census", Options: colOpts}); err != nil {
		t.Fatalf("create: %v", err)
	}
	col, err := mgr.OpenCollection("q33_q34_census")
	if err != nil {
		t.Fatalf("open col: %v", err)
	}

	// Build 2 parts with:
	// - heavy hitters (including "" and NULL)
	// - exact ties at rank 5..8 to verify strict `<` tie-breaking with secondary ORDER BY URL ASC
	// - many unique tail URLs
	writePart := func(prefix string, startIdx int) {
		var ids, docs [][]byte
		add := func(url *string, count int) {
			for i := 0; i < count; i++ {
				id := fmt.Sprintf("%s-%05d", prefix, startIdx+len(ids))
				ids = append(ids, []byte(id))
				if url == nil {
					docs = append(docs, []byte(`{"URL":null}`))
				} else {
					docs = append(docs, []byte(fmt.Sprintf(`{"URL":%q}`, *url)))
				}
			}
		}
		empty := ""
		add(&empty, 25)
		add(nil, 20)
		for i := 0; i < 4; i++ {
			u := fmt.Sprintf("https://top-%d.example/", i)
			add(&u, 18-i)
		}
		// Exact tie group (count=7 per part -> 14 total) spanning rank boundary.
		for i := 0; i < 8; i++ {
			u := fmt.Sprintf("https://tie-%02d.example/", i)
			add(&u, 7)
		}
		for i := 0; i < 200; i++ {
			u := fmt.Sprintf("https://tail-%s-%03d.example/", prefix, i)
			add(&u, 1+(i%3))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch(%s): %v", prefix, err)
		}
	}
	writePart("p1", 0)
	writePart("p2", 10000)

	plans := []struct {
		name string
		plan QueryPlan
	}{
		{
			name: "Q33_limit10",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("URL"), Desc: false, NullsLast: true},
				},
				Limit: 10,
			},
		},
		{
			name: "Q34_const_key_limit10",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "k1", Expr: Lit(Int64Value(1))},
						{Name: "URL", Expr: Field("URL")},
					},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("URL"), Desc: false, NullsLast: false},
				},
				Limit: 10,
			},
		},
		{
			name: "Q33_offset_and_ties",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("URL"), Desc: false, NullsLast: true},
				},
				Offset: 4,
				Limit:  6,
			},
		},
		{
			name: "Q33_keep_gt_distinct",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("URL"), Desc: false, NullsLast: true},
				},
				Limit: 900,
			},
		},
	}

	for _, tc := range plans {
		for _, sem := range []NullSemantics{NullSemanticsSQL, NullSemanticsMongo} {
			t.Run(tc.name+"/sem="+fmt.Sprint(sem), func(t *testing.T) {
				opts := QueryOptions{NullSemantics: sem, Workers: 2}
				radixTopKCensusForceDisable.Store(true)
				cpRef, err := Compile(col, mgr, tc.plan, opts)
				if err != nil {
					radixTopKCensusForceDisable.Store(false)
					t.Fatalf("compile ref: %v", err)
				}
				ref, err := cpRef.Execute(ctx)
				radixTopKCensusForceDisable.Store(false)
				if err != nil {
					t.Fatalf("exec ref: %v", err)
				}

				cpGot, err := Compile(col, mgr, tc.plan, opts)
				if err != nil {
					t.Fatalf("compile got: %v", err)
				}
				prevRuns := radixTopKCensusLastRuns.Load()
				prevParFB := radixTopKCensusLastParallelFallback.Load()
				got, err := cpGot.Execute(ctx)
				if err != nil {
					t.Fatalf("exec got: %v", err)
				}
				if radixTopKCensusLastRuns.Load() <= prevRuns {
					t.Fatalf("%s: expected skewed Top-K query to activate census path", tc.name)
				}
				if tc.name != "Q33_keep_gt_distinct" && radixTopKCensusLastParallelFallback.Load() > prevParFB {
					t.Fatalf("%s: unexpected parallel fallback on skewed Top-K query", tc.name)
				}

				assertRowsExactMatch(t, tc.name, got.Rows, ref.Rows, true)
				if got.Stats.GroupsCreated != ref.Stats.GroupsCreated {
					t.Fatalf("%s: GroupsCreated got=%d want=%d", tc.name, got.Stats.GroupsCreated, ref.Stats.GroupsCreated)
				}
				if got.Stats.MemoryBytesUsed <= 0 {
					t.Fatalf("%s: expected MemoryBytesUsed > 0", tc.name)
				}
			})
		}
	}
}

func TestRadixPartCensusTable_OverflowAndTopKExtraction(t *testing.T) {
	// Tight budget must immediately overflow and emit sentinel(math.MaxInt64).
	tbl := acquireRadixPartCensusTable(1024, 64)
	defer releaseRadixPartCensusTable(tbl)
	if !tbl.overflow {
		t.Fatal("expected tight budget to mark census table overflow")
	}
	cands, nextUpper := tbl.extractTopK(7, 10)
	if len(cands) != 1 || !cands[0].isSentinel || cands[0].partIdx != 7 || nextUpper != math.MaxInt64 {
		t.Fatalf("unexpected overflow sentinel: cands=%+v nextUpper=%d", cands, nextUpper)
	}

	// Normal extraction: exact top-k + exact nextUpper across non-retained keys.
	tbl.reset(64, 0)
	for i := uint64(1); i <= 20; i++ {
		if !tbl.add(i*17, i, 0) {
			t.Fatalf("unexpected overflow adding key %d", i)
		}
	}
	// Add duplicate count to key 17 (1 -> 101).
	if !tbl.add(17, 100, 0) {
		t.Fatal("unexpected overflow on duplicate add")
	}
	cands, nextUpper = tbl.extractTopK(3, 5)
	if len(cands) != 5 {
		t.Fatalf("got %d cands want 5", len(cands))
	}
	if nextUpper != 16 {
		t.Fatalf("got nextUpper=%d want 16 (top 5 are 101,20,19,18,17)", nextUpper)
	}

	// Tie at the keep-th boundary must set nextUpper == minTop so strict `<`
	// in Phase 2b preserves tied candidates.
	tbl.reset(64, 0)
	for i := uint64(1); i <= 8; i++ {
		tbl.add(i*31, 10, 0)
	}
	tbl.add(9*31, 50, 0)
	cands, nextUpper = tbl.extractTopK(2, 4)
	if len(cands) != 4 || nextUpper != 10 {
		t.Fatalf("tie boundary: got len=%d nextUpper=%d want len=4 nextUpper=10", len(cands), nextUpper)
	}

	// Heap-allocated top branch (keep > 16) + uint64 > math.MaxInt64 clamping.
	tbl.reset(64, 0)
	for i := uint64(1); i <= 25; i++ {
		tbl.add(i*13, i, 0)
	}
	tbl.add(9999, uint64(math.MaxInt64)+10, 0)
	cands, nextUpper = tbl.extractTopK(5, 20)
	if len(cands) != 20 || nextUpper != 6 {
		t.Fatalf("keep=20: got len=%d nextUpper=%d want len=20 nextUpper=6", len(cands), nextUpper)
	}
	var sawClamped bool
	for _, c := range cands {
		if c.key == 9999 && c.upper == math.MaxInt64 {
			sawClamped = true
		}
	}
	if !sawClamped {
		t.Fatalf("expected key 9999 clamped to math.MaxInt64 in %+v", cands)
	}
}

func TestRadixTopKCensus_I64Str_I64I64Str_And_Int64PairPackedI32Parity(t *testing.T) {
	ctx := context.Background()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() {
		_ = d.Close()
		cleanup()
	}()
	mgr := collections.NewCollectionManager(d)
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "WatchID", "path": "WatchID", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "ClientIP", "path": "ClientIP", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "UserID", "path": "UserID", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "EventTime", "path": "EventTime", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
				{"name": "SearchPhrase", "path": "SearchPhrase", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
				{"name": "IsRefresh", "path": "IsRefresh", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "ResolutionWidth", "path": "ResolutionWidth", "value_type": "int64", "nullable": false, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "cb_multi_census", Options: colOpts}); err != nil {
		t.Fatalf("create: %v", err)
	}
	col, err := mgr.OpenCollection("cb_multi_census")
	if err != nil {
		t.Fatalf("open col: %v", err)
	}

	// Build 2 parts (> 256 rows each to exercise 32-way super-bucket two-pass
	// scatter, compact []int8 extract LUT, 32B packed int32 records, and int32
	// overflow fallback to 40B records).
	writePart := func(partNum int) {
		var ids, docs [][]byte
		addRow := func(watchID, ip, userID int64, ts, phrase string, refresh, width int64) {
			ids = append(ids, []byte(fmt.Sprintf("p%d-%05d", partNum, len(ids))))
			docs = append(docs, []byte(fmt.Sprintf(
				`{"WatchID":%d,"ClientIP":%d,"UserID":%d,"EventTime":%q,"SearchPhrase":%q,"IsRefresh":%d,"ResolutionWidth":%d}`,
				watchID, ip, userID, ts, phrase, refresh, width,
			)))
		}
		// Heavy hitters with ties + int32 overflow values on agg columns.
		for rep := 0; rep < 12; rep++ {
			addRow(100, 10, 1000, "2013-07-15 12:34:56", "alpha", 1, 1920)
		}
		for rep := 0; rep < 9; rep++ {
			// Exercise int32 overflow fallback (> MaxInt32 and < MinInt32).
			addRow(200, 20, 2000, "2013-07-15 12:15:01", "", int64(math.MaxInt32)+500, int64(math.MinInt32)-99)
		}
		// Exact tie cluster spanning Top-K boundary (count=6 per part -> 12 total).
		for i := int64(0); i < 8; i++ {
			for rep := 0; rep < 6; rep++ {
				addRow(300+i, 30+i, 3000+i, fmt.Sprintf("2013-07-15 14:%02d:09", i), fmt.Sprintf("tie-%02d", i), i%2, 1000+i*10)
			}
		}
		// Unique tail rows (350/part) to force multi-partition scatter and
		// verify unique-count (maxCount==1) single-ORDER-BY stopping.
		for i := int64(0); i < 350; i++ {
			wid := int64(partNum)*100000 + 1000 + i
			addRow(wid, 500+i%50, 10000+i%40, fmt.Sprintf("2013-07-16 %02d:%02d:%02d", i%24, i%60, (i*7)%60), fmt.Sprintf("q-%03d", i%70), i%2, 800+(i%1000))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch(part=%d): %v", partNum, err)
		}
	}
	writePart(1)
	writePart(2)

	extractMinute := &Expr{Kind: ExprFunc, FuncName: "EXTRACT", Args: []*Expr{Lit(StringValue("minute")), Field("EventTime")}}

	plans := []struct {
		name     string
		singleOB bool
		plan     QueryPlan
	}{
		{
			name: "Q16_I64Str_with_tiebreak",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "UserID", Expr: Field("UserID")},
						{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
					},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("UserID"), Desc: false},
					{Expr: Field("SearchPhrase"), Desc: false},
				},
				Limit: 10,
			},
		},
		{
			name: "Q16_I64Str_reversed_key_role",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
						{Name: "UserID", Expr: Field("UserID")},
					},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("SearchPhrase"), Desc: false},
					{Expr: Field("UserID"), Desc: false},
				},
				Limit: 10,
			},
		},
		{
			name: "Q18_I64I64Str_extract_minute_with_tiebreak",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "UserID", Expr: Field("UserID")},
						{Name: "m", Expr: extractMinute},
						{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
					},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("UserID"), Desc: false},
					{Expr: Field("m"), Desc: false},
					{Expr: Field("SearchPhrase"), Desc: false},
				},
				Limit: 10,
			},
		},
		{
			name: "Q18_I64I64Str_extract_minute_filtered",
			plan: QueryPlan{
				Filter: Neq(Field("SearchPhrase"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "UserID", Expr: Field("UserID")},
						{Name: "m", Expr: extractMinute},
						{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
					},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("UserID"), Desc: false},
					{Expr: Field("m"), Desc: false},
					{Expr: Field("SearchPhrase"), Desc: false},
				},
				Limit: 10,
			},
		},
		{
			name: "Q32_Int64Pair_packedI32_and_overflow_with_tiebreak",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "WatchID", Expr: Field("WatchID")},
						{Name: "ClientIP", Expr: Field("ClientIP")},
					},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
						{Name: "a", Op: AggAvg, Expr: Field("ResolutionWidth")},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("WatchID"), Desc: false},
					{Expr: Field("ClientIP"), Desc: false},
				},
				Limit: 10,
			},
		},
		{
			name:     "Q32_Int64Pair_single_ORDER_BY_unique_filter",
			singleOB: true,
			plan: QueryPlan{
				Filter: Gte(Field("WatchID"), Lit(Int64Value(100000))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "WatchID", Expr: Field("WatchID")},
						{Name: "ClientIP", Expr: Field("ClientIP")},
					},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
						{Name: "a", Op: AggAvg, Expr: Field("ResolutionWidth")},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
				},
				Limit: 10,
			},
		},
		{
			name: "Q30_Int64Pair_filtered_packedI32",
			plan: QueryPlan{
				Filter: Neq(Field("SearchPhrase"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "WatchID", Expr: Field("WatchID")},
						{Name: "ClientIP", Expr: Field("ClientIP")},
					},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
						{Name: "a", Op: AggAvg, Expr: Field("ResolutionWidth")},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("WatchID"), Desc: false},
				},
				Limit: 10,
			},
		},
	}

	for _, tc := range plans {
		t.Run(tc.name, func(t *testing.T) {
			opts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2}
			if tc.singleOB {
				// Phase 1 scans collection parts concurrently; with disjoint keys
				// per part and no secondary ORDER BY, use Workers: 1 so Phase 1
				// emits identical partition chunk order for ref vs got.
				opts.Workers = 1
			}
			radixTopKCensusForceDisable.Store(true)
			cpRef, err := Compile(col, mgr, tc.plan, opts)
			if err != nil {
				radixTopKCensusForceDisable.Store(false)
				t.Fatalf("compile ref: %v", err)
			}
			ref, err := cpRef.Execute(ctx)
			radixTopKCensusForceDisable.Store(false)
			if err != nil {
				t.Fatalf("exec ref: %v", err)
			}

			cpGot, err := Compile(col, mgr, tc.plan, opts)
			if err != nil {
				t.Fatalf("compile got: %v", err)
			}
			got, err := cpGot.Execute(ctx)
			if err != nil {
				t.Fatalf("exec got: %v", err)
			}

			if tc.singleOB {
				assertRowsExactMatch(t, tc.name, got.Rows, ref.Rows, true)
			} else {
				assertRowsExactMatch(t, tc.name, got.Rows, ref.Rows, true)
			}
			if got.Stats.GroupsCreated != ref.Stats.GroupsCreated {
				t.Fatalf("%s: GroupsCreated got=%d want=%d", tc.name, got.Stats.GroupsCreated, ref.Stats.GroupsCreated)
			}
			// Also verify parity when dict-ref scattering is disabled (exercises inline flat/DictBytes scatter fallback).
			if tc.name == "Q18_I64I64Str_extract_minute_with_tiebreak" || tc.name == "Q18_I64I64Str_extract_minute_filtered" {
				radixDictRefForceDisable.Store(true)
				cpInline, err := Compile(col, mgr, tc.plan, opts)
				if err != nil {
					radixDictRefForceDisable.Store(false)
					t.Fatalf("compile inline: %v", err)
				}
				gotInline, err := cpInline.Execute(ctx)
				radixDictRefForceDisable.Store(false)
				if err != nil {
					t.Fatalf("exec inline: %v", err)
				}
				assertRowsExactMatch(t, tc.name+"/inline", gotInline.Rows, ref.Rows, true)
			}
		})
	}
}

func makeCensusInlineStrChunk(startKey uint64, nKeys int, rowCnt uint64, strLen int) []byte {
	recLen := 20 + strLen
	buf := make([]byte, nKeys*recLen)
	for i := 0; i < nKeys; i++ {
		off := i * recLen
		key := (startKey + uint64(i)) & radixHashPayloadMask
		binary.LittleEndian.PutUint64(buf[off:off+8], key)
		binary.LittleEndian.PutUint64(buf[off+8:off+16], rowCnt)
		binary.LittleEndian.PutUint32(buf[off+16:off+20], uint32(strLen))
		for j := 0; j < strLen; j++ {
			buf[off+20+j] = byte('a' + (i+j)%26)
		}
	}
	return buf
}

func makeCensusInlineI64StrChunk(startKey uint64, nKeys int, strLen int) []byte {
	recLen := 20 + strLen
	buf := make([]byte, nKeys*recLen)
	for i := 0; i < nKeys; i++ {
		off := i * recLen
		key := (startKey + uint64(i)) & radixHashPayloadMask
		binary.LittleEndian.PutUint64(buf[off:off+8], key)
		binary.LittleEndian.PutUint64(buf[off+8:off+16], startKey+uint64(i))
		binary.LittleEndian.PutUint32(buf[off+16:off+20], uint32(strLen))
		for j := 0; j < strLen; j++ {
			buf[off+20+j] = byte('a' + (i+j)%26)
		}
	}
	return buf
}

func makeCensusInlineI64I64StrChunk(startKey uint64, nKeys int, strLen int) []byte {
	recLen := 28 + strLen
	buf := make([]byte, nKeys*recLen)
	for i := 0; i < nKeys; i++ {
		off := i * recLen
		key := (startKey + uint64(i)) & radixHashPayloadMask
		binary.LittleEndian.PutUint64(buf[off:off+8], key)
		binary.LittleEndian.PutUint64(buf[off+8:off+16], startKey+uint64(i))
		binary.LittleEndian.PutUint64(buf[off+16:off+24], (startKey+uint64(i))*3)
		binary.LittleEndian.PutUint32(buf[off+24:off+28], uint32(strLen))
		for j := 0; j < strLen; j++ {
			buf[off+28+j] = byte('a' + (i+j)%26)
		}
	}
	return buf
}

func makeCensusInt64PairChunk(startKey uint64, nKeys int, packedI32 bool) []byte {
	if packedI32 {
		buf := make([]byte, nKeys*32)
		for i := 0; i < nKeys; i++ {
			off := i * 32
			key := ((uint64(radixPackedI32PairFlag) << 56) | ((startKey + uint64(i)) & radixHashPayloadMask))
			binary.LittleEndian.PutUint64(buf[off:off+8], key)
			binary.LittleEndian.PutUint64(buf[off+8:off+16], startKey+uint64(i))
			binary.LittleEndian.PutUint64(buf[off+16:off+24], (startKey+uint64(i))*7)
			binary.LittleEndian.PutUint64(buf[off+24:off+32], 1)
		}
		return buf
	}
	buf := make([]byte, nKeys*40)
	for i := 0; i < nKeys; i++ {
		off := i * 40
		key := (startKey + uint64(i)) & radixHashPayloadMask
		binary.LittleEndian.PutUint64(buf[off:off+8], key)
		binary.LittleEndian.PutUint64(buf[off+8:off+16], startKey+uint64(i))
		binary.LittleEndian.PutUint64(buf[off+16:off+24], (startKey+uint64(i))*7)
		binary.LittleEndian.PutUint64(buf[off+24:off+32], 1)
		binary.LittleEndian.PutUint64(buf[off+32:off+40], 2)
	}
	return buf
}

func TestRadixTopKCensus_OverflowStopsChunkReadingAndRespectsCancel(t *testing.T) {
	ctx := context.Background()

	t.Run("OverflowStopsForEachChunk", func(t *testing.T) {
		shapes := []struct {
			name    string
			mkChunk func(start uint64, n int) []byte
			consume func(tbl *radixPartCensusTable, ch []byte, budget int64) error
		}{
			{
				name: "dictPreAggStr",
				mkChunk: func(start uint64, n int) []byte {
					return makeCensusInlineStrChunk(start, n, 1, 8)
				},
				consume: func(tbl *radixPartCensusTable, ch []byte, budget int64) error {
					return tbl.consumeChunk(ctx, ch, budget)
				},
			},
			{
				name: "I64Str",
				mkChunk: func(start uint64, n int) []byte {
					return makeCensusInlineI64StrChunk(start, n, 8)
				},
				consume: func(tbl *radixPartCensusTable, ch []byte, budget int64) error {
					return tbl.consumeChunkI64Str(ctx, ch, 0, false, budget)
				},
			},
			{
				name: "I64I64Str",
				mkChunk: func(start uint64, n int) []byte {
					return makeCensusInlineI64I64StrChunk(start, n, 8)
				},
				consume: func(tbl *radixPartCensusTable, ch []byte, budget int64) error {
					return tbl.consumeChunkI64I64Str(ctx, ch, 0, false, budget)
				},
			},
			{
				name: "Int64Pair_standard",
				mkChunk: func(start uint64, n int) []byte {
					return makeCensusInt64PairChunk(start, n, false)
				},
				consume: func(tbl *radixPartCensusTable, ch []byte, budget int64) error {
					return tbl.consumeChunkInt64Pair(ctx, ch, 5, 0, 0, false, budget)
				},
			},
			{
				name: "Int64Pair_packedI32",
				mkChunk: func(start uint64, n int) []byte {
					return makeCensusInt64PairChunk(start, n, true)
				},
				consume: func(tbl *radixPartCensusTable, ch []byte, budget int64) error {
					return tbl.consumeChunkInt64Pair(ctx, ch, 5, 0, 0, true, budget)
				},
			},
		}

		for _, sc := range shapes {
			t.Run(sc.name, func(t *testing.T) {
				store := newRadixSpillStore(1, 0, t.TempDir())
				defer store.Close()
				for c := 0; c < 5; c++ {
					ch := sc.mkChunk(uint64(c*100+1), 100)
					if err := store.AppendChunk(0, ch, 100); err != nil {
						t.Fatalf("AppendChunk(%d): %v", c, err)
					}
				}
				if err := store.SealForRead(); err != nil {
					t.Fatalf("SealForRead: %v", err)
				}
				// Force spill to disk so we exercise spill-file chunk reads.
				if err := store.EnsureMaxLiveBytes(0); err != nil {
					t.Fatalf("EnsureMaxLiveBytes: %v", err)
				}
				const budget = 1024 // 64 slots -> growAt=38, overflows on first chunk of 100 keys.
				tbl := acquireRadixPartCensusTable(64, budget)
				defer releaseRadixPartCensusTable(tbl)
				var scratch []byte
				chunksRead := 0
				err := store.ForEachChunk(0, &scratch, func(ch []byte) error {
					chunksRead++
					return sc.consume(tbl, ch, budget)
				})
				if !tbl.overflow {
					t.Fatalf("%s: expected tbl.overflow=true", sc.name)
				}
				if !errors.Is(err, errCensusOverflow) {
					t.Fatalf("%s: expected errCensusOverflow from ForEachChunk, got %v (chunksRead=%d)", sc.name, err, chunksRead)
				}
				if chunksRead != 1 {
					t.Fatalf("%s: ForEachChunk read %d chunks after overflow, want 1", sc.name, chunksRead)
				}
			})
		}
	})

	t.Run("CanceledContextBeforeClaimingPartition", func(t *testing.T) {
		store := newRadixSpillStore(4, 0, t.TempDir())
		defer store.Close()
		for p := 0; p < 4; p++ {
			ch := makeCensusInlineStrChunk(uint64(p*100+1), 20, 1, 8)
			if err := store.AppendChunk(p, ch, 20); err != nil {
				t.Fatalf("AppendChunk(%d): %v", p, err)
			}
		}
		if err := store.SealForRead(); err != nil {
			t.Fatalf("SealForRead: %v", err)
		}
		if err := store.EnsureMaxLiveBytes(0); err != nil {
			t.Fatalf("EnsureMaxLiveBytes: %v", err)
		}
		// Remove spill files on disk: if Phase 2a checks ctx.Err() before claiming
		// partitions, it must return context.Canceled without trying os.Open.
		for p := 0; p < 4; p++ {
			if store.parts[p].spillPath != "" {
				_ = os.Remove(store.parts[p].spillPath)
			}
		}
		canceledCtx, cancel := context.WithCancel(ctx)
		cancel()

		cp := &CompiledPlan{
			orderBy: []compiledOrderBy{{desc: true}},
		}
		plan := &radixGroupByPlan{
			dictPreAggStr: true,
			origKeyRole:   []uint8{radixKeyRoleStr},
			aggs:          []radixAggSpec{{op: AggCountStar}},
		}
		collector := &radixPhase2Collector{
			cp:   cp,
			mode: radixOutTopK,
			keep: 10,
		}
		err := cp.execDictPreAggTopKCensus(canceledCtx, plan, store, 0, nil, 4, 2, 4096, 10, collector,
			func(context.Context, *radixSpillStore, int, int64, int, uint64, int64, **radixPartTable, **radixL2SubSplitter, *[]byte, *ExecutorScratch) error {
				t.Fatal("aggregatePartition must not be called on canceled context")
				return nil
			})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
	})
}

func TestRadixTopKCensus_ExactTieBreakParityAllShapes(t *testing.T) {
	ctx := context.Background()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() {
		_ = d.Close()
		cleanup()
	}()
	mgr := collections.NewCollectionManager(d)
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "URL", "path": "URL", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"},
				{"name": "WatchID", "path": "WatchID", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "ClientIP", "path": "ClientIP", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "UserID", "path": "UserID", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "EventTime", "path": "EventTime", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
				{"name": "SearchPhrase", "path": "SearchPhrase", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
				{"name": "IsRefresh", "path": "IsRefresh", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "ResolutionWidth", "path": "ResolutionWidth", "value_type": "int64", "nullable": false, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "census_ties_all_shapes", Options: colOpts}); err != nil {
		t.Fatalf("create: %v", err)
	}
	col, err := mgr.OpenCollection("census_ties_all_shapes")
	if err != nil {
		t.Fatalf("open col: %v", err)
	}

	// Build 2 parts with >= 2500 rows total so census activates across all 4
	// shapes, with heavy tie clusters both above and straddling LIMIT/OFFSET.
	writePart := func(partNum int) {
		var ids, docs [][]byte
		addRow := func(url string, watchID, ip, userID int64, ts, phrase string, refresh, width int64) {
			ids = append(ids, []byte(fmt.Sprintf("p%d-%05d", partNum, len(ids))))
			docs = append(docs, []byte(fmt.Sprintf(
				`{"URL":%q,"WatchID":%d,"ClientIP":%d,"UserID":%d,"EventTime":%q,"SearchPhrase":%q,"IsRefresh":%d,"ResolutionWidth":%d}`,
				url, watchID, ip, userID, ts, phrase, refresh, width,
			)))
		}
		// Top tie cluster (6 groups all count=12 per part -> 24 total):
		// tests intra-partition and cross-partition tie ordering above cutoff.
		for i := int64(0); i < 6; i++ {
			for rep := 0; rep < 12; rep++ {
				addRow(
					fmt.Sprintf("https://top-tie-%02d.example/", i),
					100, 10+i, // same WatchID=100 for partial ORDER BY WatchID tie test
					1000, // same UserID=1000 for partial ORDER BY UserID tie test
					"2013-07-15 12:10:00",
					fmt.Sprintf("top-phrase-%02d", i),
					i%2, 1000+i*10,
				)
			}
		}
		// Boundary tie cluster (24 groups all count=5 per part -> 10 total):
		// guarantees multiple tied groups in the SAME partition straddling LIMIT 10 and OFFSET 4 LIMIT 6.
		for i := int64(0); i < 24; i++ {
			for rep := 0; rep < 5; rep++ {
				addRow(
					fmt.Sprintf("https://cut-tie-%02d.example/", i),
					200+(i/6), 100+i,
					2000+(i/6),
					fmt.Sprintf("2013-07-15 14:%02d:00", i%6),
					fmt.Sprintf("cut-phrase-%02d", i),
					(i+int64(rep))%2, 1200+i*5,
				)
			}
		}
		// Unique / low-count tail (1200 rows/part) to force multi-partition scatter
		// and meet the totalRows >= activeParts*64 activation threshold.
		for i := int64(0); i < 1200; i++ {
			gid := int64(partNum)*100000 + i
			addRow(
				fmt.Sprintf("https://tail-%d.example/", gid),
				10000+gid, 50000+(i%97),
				30000+(i%89),
				fmt.Sprintf("2013-07-16 %02d:%02d:00", i%24, i%60),
				fmt.Sprintf("tail-phrase-%d", gid),
				i%2, 800+(i%500),
			)
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch(part=%d): %v", partNum, err)
		}
	}
	writePart(1)
	writePart(2)

	extractMinute := &Expr{Kind: ExprFunc, FuncName: "EXTRACT", Args: []*Expr{Lit(StringValue("minute")), Field("EventTime")}}

	cases := []struct {
		name string
		plan QueryPlan
	}{
		{
			name: "SingleKey_CountOnly_Limit10",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}},
				Limit:   10,
			},
		},
		{
			name: "SingleKey_CountOnly_Offset4Limit8",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}},
				Offset:  4,
				Limit:   8,
			},
		},
		{
			name: "I64Str_CountOnly_Limit10",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "UserID", Expr: Field("UserID")},
						{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
					},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}},
				Limit:   10,
			},
		},
		{
			name: "I64Str_PartialOrderBy_Offset4Limit8",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "UserID", Expr: Field("UserID")},
						{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
					},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("UserID"), Desc: false},
				},
				Offset: 4,
				Limit:  8,
			},
		},
		{
			name: "I64I64Str_CountOnly_Offset4Limit8",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "UserID", Expr: Field("UserID")},
						{Name: "m", Expr: extractMinute},
						{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
					},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}},
				Offset:  4,
				Limit:   8,
			},
		},
		{
			name: "Int64Pair_CountStarOnly_Offset4Limit8",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "WatchID", Expr: Field("WatchID")},
						{Name: "ClientIP", Expr: Field("ClientIP")},
					},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}},
				Offset:  4,
				Limit:   8,
			},
		},
		{
			name: "Int64Pair_MultiAgg_CountOnly_Offset4Limit8",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "WatchID", Expr: Field("WatchID")},
						{Name: "ClientIP", Expr: Field("ClientIP")},
					},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
						{Name: "a", Op: AggAvg, Expr: Field("ResolutionWidth")},
					},
				},
				OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}},
				Offset:  4,
				Limit:   8,
			},
		},
		{
			name: "Int64Pair_MultiAgg_PartialOrderBy_Limit10",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "WatchID", Expr: Field("WatchID")},
						{Name: "ClientIP", Expr: Field("ClientIP")},
					},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
						{Name: "a", Op: AggAvg, Expr: Field("ResolutionWidth")},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("WatchID"), Desc: false},
				},
				Limit: 10,
			},
		},
	}

	opts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2}
	radixTestHooks.Store(&radixSpillTestHooks{forcePartitions: 4})
	defer radixTestHooks.Store(nil)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			radixTopKCensusForceDisable.Store(true)
			cpRef, err := Compile(col, mgr, tc.plan, opts)
			if err != nil {
				radixTopKCensusForceDisable.Store(false)
				t.Fatalf("compile ref: %v", err)
			}
			ref, err := cpRef.Execute(ctx)
			radixTopKCensusForceDisable.Store(false)
			if err != nil {
				t.Fatalf("exec ref: %v", err)
			}

			// Repeat 5 times to catch nondeterministic Go map iteration order.
			for iter := 0; iter < 5; iter++ {
				cpGot, err := Compile(col, mgr, tc.plan, opts)
				if err != nil {
					t.Fatalf("compile got iter=%d: %v", iter, err)
				}
				prevRuns := radixTopKCensusLastRuns.Load()
				got, err := cpGot.Execute(ctx)
				if err != nil {
					t.Fatalf("exec got iter=%d: %v", iter, err)
				}
				if radixTopKCensusLastRuns.Load() <= prevRuns {
					t.Fatalf("%s/iter=%d: expected census Top-K path to activate", tc.name, iter)
				}
				assertRowsExactMatch(t, fmt.Sprintf("%s/iter=%d", tc.name, iter), got.Rows, ref.Rows, true)
				if got.Stats.GroupsCreated != ref.Stats.GroupsCreated {
					t.Fatalf("%s/iter=%d: GroupsCreated got=%d want=%d", tc.name, iter, got.Stats.GroupsCreated, ref.Stats.GroupsCreated)
				}
			}
		})
	}
}

func TestRadixTopKCensus_MemoryBudgetReservationAndFallback(t *testing.T) {
	ctx := context.Background()

	t.Run("DirectTightBudgetFallsBackAndRefunds", func(t *testing.T) {
		const numParts = 16
		const keep = 64
		store := newRadixSpillStore(numParts, 0, t.TempDir())
		defer store.Close()
		for p := 0; p < numParts; p++ {
			// Each partition has 64 keys with 512-byte strings: candidates + candHeap
			// alone are >= 16*64*32 = 32 KiB, and verification strings are >= 32 KiB/part.
			ch := makeCensusInlineStrChunk(uint64(p*100+1), 64, uint64(100-p), 512)
			if err := store.AppendChunk(p, ch, 64); err != nil {
				t.Fatalf("AppendChunk(%d): %v", p, err)
			}
		}
		if err := store.SealForRead(); err != nil {
			t.Fatalf("SealForRead: %v", err)
		}
		if err := store.EnsureMaxLiveBytes(0); err != nil {
			t.Fatalf("EnsureMaxLiveBytes: %v", err)
		}

		// Tight budget: 16 KiB cannot hold outs+candHeap+verification strings,
		// so census must refund its bytes and fall back to aggregatePartition
		// without exceeding collector.maxMem or releasing partitions early.
		const tightMaxMem = 16 << 10
		cp := &CompiledPlan{
			orderBy: []compiledOrderBy{
				{expr: &CompiledExpr{kind: ExprFieldRef, slotIdx: 1}, desc: true},
				{expr: &CompiledExpr{kind: ExprFieldRef, slotIdx: 0}, desc: false},
			},
		}
		plan := &radixGroupByPlan{
			dictPreAggStr: true,
			origKeyRole:   []uint8{radixKeyRoleStr},
			aggs:          []radixAggSpec{{op: AggCountStar}},
		}
		collector := &radixPhase2Collector{
			cp:     cp,
			mode:   radixOutTopK,
			keep:   keep,
			maxMem: tightMaxMem,
		}
		var aggCalls atomic.Int64
		prevMemFB := radixTopKCensusLastMemFallbacks.Load()
		err := cp.execDictPreAggTopKCensus(ctx, plan, store, 0, nil, numParts, 2, 4096, keep, collector,
			func(wCtx context.Context, st *radixSpillStore, partIdx int, partSeq int64, depth int, seed uint64, budget int64, reusableTbl **radixPartTable, l2Split **radixL2SubSplitter, chunkScratch *[]byte, scratch *ExecutorScratch) error {
				if st.PartitionRowCount(partIdx) == 0 {
					t.Errorf("partition %d had 0 rows on fallback", partIdx)
				}
				// Verify partition was NOT prematurely released (spill file still readable).
				var sawRows int
				if err := st.ForEachChunk(partIdx, chunkScratch, func(ch []byte) error {
					sawRows += len(ch)
					return nil
				}); err != nil {
					return err
				}
				if sawRows == 0 {
					t.Errorf("partition %d had empty chunks on fallback", partIdx)
				}
				st.ReleasePartition(partIdx)
				aggCalls.Add(1)
				collector.totalGroups.Add(64)
				return nil
			})
		if err != nil {
			t.Fatalf("execDictPreAggTopKCensus tight maxMem: %v", err)
		}
		if radixTopKCensusLastMemFallbacks.Load() <= prevMemFB {
			t.Fatalf("expected census memory fallback counter to increment")
		}
		if aggCalls.Load() != numParts {
			t.Fatalf("expected fallback aggregatePartition on all %d partitions, got %d", numParts, aggCalls.Load())
		}
		if leaked := collector.activeHTMem.Load(); leaked != 0 {
			t.Fatalf("activeHTMem leaked %d bytes after census fallback", leaked)
		}
		if peak := collector.peakMem.Load(); peak > tightMaxMem {
			t.Fatalf("peakMem=%d exceeded tightMaxMem=%d", peak, tightMaxMem)
		}
		if collector.totalGroups.Load() != numParts*64 {
			t.Fatalf("totalGroups got=%d want=%d", collector.totalGroups.Load(), numParts*64)
		}
	})

	t.Run("DirectVerifyPhaseMidLoopBudgetFallback", func(t *testing.T) {
		const numParts = 4
		const keep = 8
		store := newRadixSpillStore(numParts, 0, t.TempDir())
		defer store.Close()
		for p := 0; p < numParts; p++ {
			// Only 4 keys per partition, so outs + candHeap are tiny (< 2 KiB),
			// but each key has an 8 KiB string so Phase 2b verification (~32 KiB)
			// exceeds maxMem = 12 KiB and must fall back cleanly without leaking.
			ch := makeCensusInlineStrChunk(uint64(p*100+1), 4, uint64(50-p), 8192)
			if err := store.AppendChunk(p, ch, 4); err != nil {
				t.Fatalf("AppendChunk(%d): %v", p, err)
			}
		}
		if err := store.SealForRead(); err != nil {
			t.Fatalf("SealForRead: %v", err)
		}
		if err := store.EnsureMaxLiveBytes(0); err != nil {
			t.Fatalf("EnsureMaxLiveBytes: %v", err)
		}

		const verifyMaxMem = 12 << 10
		cp := &CompiledPlan{
			orderBy: []compiledOrderBy{
				{expr: &CompiledExpr{kind: ExprFieldRef, slotIdx: 1}, desc: true},
				{expr: &CompiledExpr{kind: ExprFieldRef, slotIdx: 0}, desc: false},
			},
		}
		plan := &radixGroupByPlan{
			dictPreAggStr: true,
			origKeyRole:   []uint8{radixKeyRoleStr},
			aggs:          []radixAggSpec{{op: AggCountStar}},
		}
		collector := &radixPhase2Collector{
			cp:     cp,
			mode:   radixOutTopK,
			keep:   keep,
			maxMem: verifyMaxMem,
		}
		prevMemFB := radixTopKCensusLastMemFallbacks.Load()
		var aggCalls atomic.Int64
		err := cp.execDictPreAggTopKCensus(ctx, plan, store, 0, nil, numParts, 2, 4096, keep, collector,
			func(wCtx context.Context, st *radixSpillStore, partIdx int, partSeq int64, depth int, seed uint64, budget int64, reusableTbl **radixPartTable, l2Split **radixL2SubSplitter, chunkScratch *[]byte, scratch *ExecutorScratch) error {
				var sawBytes int
				if err := st.ForEachChunk(partIdx, chunkScratch, func(ch []byte) error {
					sawBytes += len(ch)
					return nil
				}); err != nil {
					return err
				}
				if sawBytes == 0 {
					t.Errorf("partition %d had empty chunks on verify fallback", partIdx)
				}
				st.ReleasePartition(partIdx)
				aggCalls.Add(1)
				collector.totalGroups.Add(4)
				return nil
			})
		if err != nil {
			t.Fatalf("execDictPreAggTopKCensus verify budget fallback: %v", err)
		}
		if radixTopKCensusLastMemFallbacks.Load() <= prevMemFB {
			t.Fatalf("expected verify phase memory fallback counter to increment")
		}
		if aggCalls.Load() != numParts {
			t.Fatalf("aggregatePartition calls got=%d want=%d", aggCalls.Load(), numParts)
		}
		if leaked := collector.activeHTMem.Load(); leaked != 0 {
			t.Fatalf("activeHTMem leaked %d bytes after verify fallback", leaked)
		}
		if peak := collector.peakMem.Load(); peak > verifyMaxMem {
			t.Fatalf("peakMem=%d exceeded verifyMaxMem=%d", peak, verifyMaxMem)
		}
		if collector.totalGroups.Load() != numParts*4 {
			t.Fatalf("totalGroups got=%d want=%d", collector.totalGroups.Load(), numParts*4)
		}
	})

	t.Run("EndToEndLongStringsTightMaxMem", func(t *testing.T) {
		d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer func() {
			_ = d.Close()
			cleanup()
		}()
		mgr := collections.NewCollectionManager(d)
		var colOpts collections.CollectionOptions
		if err := json.Unmarshal([]byte(`{
			"document_format": "json",
			"primary_layout": "column_shredded",
			"column_store": {
				"enabled": true,
				"retained_payload": "non-column",
				"profile_support": "benchmark-relaxed",
				"columns": [
					{"name": "URL", "path": "URL", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"}
				]
			}
		}`), &colOpts); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "census_tight_mem", Options: colOpts}); err != nil {
			t.Fatalf("create: %v", err)
		}
		col, err := mgr.OpenCollection("census_tight_mem")
		if err != nil {
			t.Fatalf("open col: %v", err)
		}

		pad := make([]byte, 400)
		for i := range pad {
			pad[i] = 'x'
		}
		padStr := string(pad)
		var ids, docs [][]byte
		for i := 0; i < 600; i++ {
			ids = append(ids, []byte(fmt.Sprintf("id-%05d", i)))
			u := fmt.Sprintf("https://long-%03d.example/%s", i%150, padStr)
			docs = append(docs, []byte(fmt.Sprintf(`{"URL":%q}`, u)))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}

		plan := QueryPlan{
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
				Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
			},
			OrderBy: []OrderBySpec{
				{Expr: Field("c"), Desc: true},
				{Expr: Field("URL"), Desc: false},
			},
			Limit: 30,
		}
		opts := QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        2,
			MaxMemoryBytes: 48 << 10,
		}
		radixTopKCensusForceDisable.Store(true)
		cpRef, err := Compile(col, mgr, plan, opts)
		if err != nil {
			radixTopKCensusForceDisable.Store(false)
			t.Fatalf("compile ref: %v", err)
		}
		ref, err := cpRef.Execute(ctx)
		radixTopKCensusForceDisable.Store(false)
		if err != nil {
			t.Fatalf("exec ref: %v", err)
		}

		runsBefore := radixTopKCensusLastRuns.Load()
		memFallbacksBefore := radixTopKCensusLastMemFallbacks.Load()
		cpGot, err := Compile(col, mgr, plan, opts)
		if err != nil {
			t.Fatalf("compile got: %v", err)
		}
		got, err := cpGot.Execute(ctx)
		if err != nil {
			t.Fatalf("exec got: %v", err)
		}
		if radixTopKCensusLastRuns.Load() <= runsBefore {
			t.Fatalf("expected census path to activate under tight MaxMemoryBytes, runs before=%d after=%d", runsBefore, radixTopKCensusLastRuns.Load())
		}
		if radixTopKCensusLastMemFallbacks.Load() <= memFallbacksBefore {
			t.Fatalf("expected census memory fallback to trigger under tight MaxMemoryBytes, fallbacks before=%d after=%d", memFallbacksBefore, radixTopKCensusLastMemFallbacks.Load())
		}
		assertRowsExactMatch(t, "tight_mem", got.Rows, ref.Rows, true)
		if got.Stats.GroupsCreated != ref.Stats.GroupsCreated {
			t.Fatalf("GroupsCreated got=%d want=%d", got.Stats.GroupsCreated, ref.Stats.GroupsCreated)
		}
	})
}

func TestRadixTopKCensus_AllEqualCountParallelFallback(t *testing.T) {
	ctx := context.Background()

	t.Run("DirectParallelConcurrencyCheck", func(t *testing.T) {
		const numParts = 32
		const keep = 10
		store := newRadixSpillStore(numParts, 0, t.TempDir())
		defer store.Close()
		for p := 0; p < numParts; p++ {
			// Every partition has 32 unique keys all with count=1 (> keep), so
			// every partition emits a sentinel with upper=1 and must be fully aggregated.
			ch := makeCensusInlineStrChunk(uint64(p*1000+1), 32, 1, 12)
			if err := store.AppendChunk(p, ch, 32); err != nil {
				t.Fatalf("AppendChunk(%d): %v", p, err)
			}
		}
		if err := store.SealForRead(); err != nil {
			t.Fatalf("SealForRead: %v", err)
		}

		cp := &CompiledPlan{
			orderBy: []compiledOrderBy{
				{expr: &CompiledExpr{kind: ExprFieldRef, slotIdx: 1}, desc: true},
				{expr: &CompiledExpr{kind: ExprFieldRef, slotIdx: 0}, desc: false},
			},
		}
		plan := &radixGroupByPlan{
			dictPreAggStr: true,
			origKeyRole:   []uint8{radixKeyRoleStr},
			aggs:          []radixAggSpec{{op: AggCountStar}},
		}
		collector := &radixPhase2Collector{
			cp:   cp,
			mode: radixOutTopK,
			keep: keep,
		}

		var curConc, maxConc, calls atomic.Int32
		err := cp.execDictPreAggTopKCensus(ctx, plan, store, 0, nil, numParts, 4, 0, keep, collector,
			func(wCtx context.Context, st *radixSpillStore, partIdx int, partSeq int64, depth int, seed uint64, budget int64, reusableTbl **radixPartTable, l2Split **radixL2SubSplitter, chunkScratch *[]byte, scratch *ExecutorScratch) error {
				c := curConc.Add(1)
				for {
					prev := maxConc.Load()
					if c <= prev || maxConc.CompareAndSwap(prev, c) {
						break
					}
				}
				time.Sleep(2 * time.Millisecond)
				curConc.Add(-1)
				calls.Add(1)
				st.ReleasePartition(partIdx)
				collector.totalGroups.Add(32)
				return nil
			})
		if err != nil {
			t.Fatalf("execDictPreAggTopKCensus: %v", err)
		}
		if calls.Load() != numParts {
			t.Fatalf("aggregatePartition calls got=%d want=%d", calls.Load(), numParts)
		}
		if maxConc.Load() < 2 {
			t.Fatalf("tie-heavy sentinel query aggregated serially (maxConcurrent=%d, want >= 2)", maxConc.Load())
		}
		if collector.totalGroups.Load() != numParts*32 {
			t.Fatalf("totalGroups got=%d want=%d", collector.totalGroups.Load(), numParts*32)
		}
	})

	t.Run("EndToEndAllEqualCountParity", func(t *testing.T) {
		d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer func() {
			_ = d.Close()
			cleanup()
		}()
		mgr := collections.NewCollectionManager(d)
		var colOpts collections.CollectionOptions
		if err := json.Unmarshal([]byte(`{
			"document_format": "json",
			"primary_layout": "column_shredded",
			"column_store": {
				"enabled": true,
				"retained_payload": "non-column",
				"profile_support": "benchmark-relaxed",
				"columns": [
					{"name": "URL", "path": "URL", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"}
				]
			}
		}`), &colOpts); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "census_all_eq", Options: colOpts}); err != nil {
			t.Fatalf("create: %v", err)
		}
		col, err := mgr.OpenCollection("census_all_eq")
		if err != nil {
			t.Fatalf("open col: %v", err)
		}
		for part := 0; part < 2; part++ {
			var ids, docs [][]byte
			for i := 0; i < 2000; i++ {
				gid := part*2000 + i
				ids = append(ids, []byte(fmt.Sprintf("id-%06d", gid)))
				docs = append(docs, []byte(fmt.Sprintf(`{"URL":"https://unique-%06d.example/"}`, gid)))
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch(part=%d): %v", part, err)
			}
		}

		plan := QueryPlan{
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
				Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
			},
			OrderBy: []OrderBySpec{
				{Expr: Field("c"), Desc: true},
				{Expr: Field("URL"), Desc: false},
			},
			Limit: 10,
		}
		opts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4}

		radixTopKCensusForceDisable.Store(true)
		cpRef, err := Compile(col, mgr, plan, opts)
		if err != nil {
			radixTopKCensusForceDisable.Store(false)
			t.Fatalf("compile ref: %v", err)
		}
		ref, err := cpRef.Execute(ctx)
		radixTopKCensusForceDisable.Store(false)
		if err != nil {
			t.Fatalf("exec ref: %v", err)
		}

		cpGot, err := Compile(col, mgr, plan, opts)
		if err != nil {
			t.Fatalf("compile got: %v", err)
		}
		prevParFB := radixTopKCensusLastParallelFallback.Load()
		got, err := cpGot.Execute(ctx)
		if err != nil {
			t.Fatalf("exec got: %v", err)
		}
		if radixTopKCensusLastParallelFallback.Load() <= prevParFB {
			t.Fatalf("expected parallel fallback to activate on all-equal-count tie-heavy query")
		}
		assertRowsExactMatch(t, "all_equal_count", got.Rows, ref.Rows, true)
		if got.Stats.GroupsCreated != ref.Stats.GroupsCreated {
			t.Fatalf("GroupsCreated got=%d want=%d", got.Stats.GroupsCreated, ref.Stats.GroupsCreated)
		}
	})
}

func BenchmarkRadixTopKCensus_AllEqualCount(b *testing.B) {
	ctx := context.Background()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: b.TempDir()})
	if err != nil {
		b.Fatalf("open: %v", err)
	}
	defer func() {
		_ = d.Close()
		cleanup()
	}()
	mgr := collections.NewCollectionManager(d)
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "URL", "path": "URL", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		b.Fatalf("unmarshal: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "bench_all_eq", Options: colOpts}); err != nil {
		b.Fatalf("create: %v", err)
	}
	col, err := mgr.OpenCollection("bench_all_eq")
	if err != nil {
		b.Fatalf("open col: %v", err)
	}
	for part := 0; part < 4; part++ {
		var ids, docs [][]byte
		for i := 0; i < 4000; i++ {
			gid := part*4000 + i
			ids = append(ids, []byte(fmt.Sprintf("id-%06d", gid)))
			docs = append(docs, []byte(fmt.Sprintf(`{"URL":"https://bench-unique-%06d.example/path"}`, gid)))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			b.Fatalf("InsertBatch(part=%d): %v", part, err)
		}
	}

	plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
		OrderBy: []OrderBySpec{
			{Expr: Field("c"), Desc: true},
			{Expr: Field("URL"), Desc: false},
		},
		Limit: 10,
	}
	opts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4}

	for _, disable := range []bool{false, true} {
		name := "census_enabled"
		if disable {
			name = "census_disabled"
		}
		b.Run(name, func(b *testing.B) {
			radixTopKCensusForceDisable.Store(disable)
			defer radixTopKCensusForceDisable.Store(false)
			cp, err := Compile(col, mgr, plan, opts)
			if err != nil {
				b.Fatalf("compile: %v", err)
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				res, err := cp.Execute(ctx)
				if err != nil {
					b.Fatalf("exec: %v", err)
				}
				if len(res.Rows) != 10 {
					b.Fatalf("rows=%d want 10", len(res.Rows))
				}
			}
		})
	}
}
