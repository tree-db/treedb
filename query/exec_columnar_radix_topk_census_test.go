package query

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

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
		const keysPerPart = 32
		const tightMaxMem = 12 << 10
		store := newRadixSpillStore(numParts, tightMaxMem, t.TempDir())
		defer store.Close()
		for p := 0; p < numParts; p++ {
			// Split 32 keys across 2 small chunks so per-partition census table
			// stays at 64 slots (1024 B == perW floor) and never prematurely
			// overflows to 1-element sentinels before candidate retention
			// (16*32*24 = 12 KiB + scratch) deterministically exceeds tightMaxMem
			// regardless of GOMAXPROCS scheduling.
			for c := 0; c < 2; c++ {
				ch := makeCensusInlineStrChunk(uint64(p*100+c*16+1), 16, 100, 128)
				if err := store.AppendChunk(p, ch, 16); err != nil {
					t.Fatalf("AppendChunk(%d, %d): %v", p, c, err)
				}
			}
		}
		if err := store.SealForRead(); err != nil {
			t.Fatalf("SealForRead: %v", err)
		}
		if err := store.EnsureMaxLiveBytes(0); err != nil {
			t.Fatalf("EnsureMaxLiveBytes: %v", err)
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
		const keep = 24
		const verifyMaxMem = 48 << 10
		store := newRadixSpillStore(numParts, verifyMaxMem, t.TempDir())
		defer store.Close()
		for p := 0; p < numParts; p++ {
			// Split 24 keys across 24 small chunks (1 key x 4 KiB = ~4.1 KiB/chunk)
			// so Phase 2a's spill reader (4 KiB), chunk scratch (~4.1 KiB), and census
			// metadata easily fit inside verifyMaxMem (48 KiB), while Phase 2b
			// verification materializing 24 x 4 KiB strings (~96 KiB) exceeds the cap
			// mid-verification and falls back cleanly without leaking.
			for c := 0; c < 24; c++ {
				ch := makeCensusInlineStrChunk(uint64(p*100+c+1), 1, uint64(50-p), 4096)
				// Ensure every chunk's 4 KiB string is distinct so verification
				// cannot deduplicate them into a single entry.
				binary.LittleEndian.PutUint64(ch[20:28], uint64(p*100+c+1))
				if err := store.AppendChunk(p, ch, 1); err != nil {
					t.Fatalf("AppendChunk(%d, %d): %v", p, c, err)
				}
			}
		}
		if err := store.SealForRead(); err != nil {
			t.Fatalf("SealForRead: %v", err)
		}
		if err := store.EnsureMaxLiveBytes(0); err != nil {
			t.Fatalf("EnsureMaxLiveBytes: %v", err)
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
			cp:     cp,
			mode:   radixOutTopK,
			keep:   keep,
			maxMem: verifyMaxMem,
		}
		prevMemFB := radixTopKCensusLastMemFallbacks.Load()
		prevVerify := radixTopKCensusLastVerifyAttempts.Load()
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
				collector.totalGroups.Add(24)
				return nil
			})
		if err != nil {
			t.Fatalf("execDictPreAggTopKCensus verify budget fallback: %v", err)
		}
		if radixTopKCensusLastVerifyAttempts.Load() <= prevVerify {
			t.Fatalf("expected Phase 2b verification to be reached before falling back")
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
		if collector.totalGroups.Load() != numParts*24 {
			t.Fatalf("totalGroups got=%d want=%d", collector.totalGroups.Load(), numParts*24)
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
			u := fmt.Sprintf("https://long-%03d.example/%s", i%300, padStr)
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
			Limit: 20,
		}
		opts := QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        2,
			MaxMemoryBytes: 64 << 10,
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

func TestRadixTopKCensus_SpillReaderAndScratchBudgetCharging(t *testing.T) {
	t.Run("ReaderBufferDegradesUnderTightBudgetAndRejectsOversizedChunk", func(t *testing.T) {
		store := newRadixSpillStore(1, 0, t.TempDir()) // spillReaderBufBytes = 64 KiB
		defer store.Close()
		ch := makeCensusInlineStrChunk(1, 1, 1, 32)
		if err := store.AppendChunk(0, ch, 1); err != nil {
			t.Fatalf("AppendChunk: %v", err)
		}
		if err := store.SealForRead(); err != nil {
			t.Fatalf("SealForRead: %v", err)
		}
		if err := store.EnsureMaxLiveBytes(0); err != nil {
			t.Fatalf("EnsureMaxLiveBytes: %v", err)
		}

		// Tight budget below preferred 64 KiB reader but above chunk size must
		// degrade reader size and succeed while staying strictly within tightMax.
		const tightMax = 8 << 10
		collector := &radixPhase2Collector{maxMem: tightMax}
		mem := &radixCensusMemTracker{collector: collector, store: store}
		var scratch radixCensusChunkScratch
		defer scratch.release(mem)

		called := false
		if err := forEachCensusChunk(store, 0, &scratch, mem, func(got []byte) error {
			called = true
			if len(got) != len(ch) {
				t.Fatalf("chunk len=%d, want %d", len(got), len(ch))
			}
			return nil
		}); err != nil {
			t.Fatalf("tight budget degraded reader failed: %v", err)
		}
		if !called {
			t.Fatal("expected callback under degraded reader fallback")
		}
		scratch.release(mem)
		if got := collector.activeHTMem.Load(); got != 0 {
			t.Fatalf("activeHTMem leaked %d bytes", got)
		}
		if peak := collector.peakMem.Load(); peak > tightMax {
			t.Fatalf("peakMem=%d exceeded tightMax=%d", peak, tightMax)
		}

		// Budget strictly below chunk size must reject before allocating scratch.
		tooSmallMax := int64(len(ch) - 1)
		tooSmallCollector := &radixPhase2Collector{maxMem: tooSmallMax}
		tooSmallMem := &radixCensusMemTracker{collector: tooSmallCollector, store: store}
		var scratch2 radixCensusChunkScratch
		defer scratch2.release(tooSmallMem)

		called2 := false
		err := forEachCensusChunk(store, 0, &scratch2, tooSmallMem, func([]byte) error {
			called2 = true
			return nil
		})
		if !errors.Is(err, errCensusMemExceeded) {
			t.Fatalf("got err=%v, want errCensusMemExceeded", err)
		}
		if called2 {
			t.Fatal("callback must not run when chunk exceeds budget even with unbuffered reader")
		}
		if scratch2.buf != nil || scratch2.reserved != 0 {
			t.Fatalf("expected unallocated scratch on chunk reject, got cap=%d reserved=%d", cap(scratch2.buf), scratch2.reserved)
		}
		if got := tooSmallCollector.activeHTMem.Load(); got != 0 {
			t.Fatalf("activeHTMem leaked %d bytes", got)
		}
		if peak := tooSmallCollector.peakMem.Load(); peak > tooSmallMax {
			t.Fatalf("peakMem=%d exceeded tooSmallMax=%d", peak, tooSmallMax)
		}
	})

	t.Run("ScratchGrowthExceedsBudgetRejectsBeforeAlloc", func(t *testing.T) {
		store := newRadixSpillStore(1, 32<<10, t.TempDir()) // spillReaderBufBytes = 4096
		defer store.Close()
		ch1 := makeCensusInlineStrChunk(1, 1, 1, 1004)  // 1024 B
		ch2 := makeCensusInlineStrChunk(2, 1, 1, 12268) // 12288 B
		if err := store.AppendChunk(0, ch1, 1); err != nil {
			t.Fatalf("AppendChunk(1): %v", err)
		}
		if err := store.AppendChunk(0, ch2, 1); err != nil {
			t.Fatalf("AppendChunk(2): %v", err)
		}
		if err := store.SealForRead(); err != nil {
			t.Fatalf("SealForRead: %v", err)
		}
		if err := store.EnsureMaxLiveBytes(0); err != nil {
			t.Fatalf("EnsureMaxLiveBytes: %v", err)
		}

		// With tightMax = 12 KiB and ch2 = 12288 B, reader+frame co-budgeting
		// selects direct reads (0B reader) so ch1 (1024 B) and ch2 (12288 B)
		// both succeed strictly within 12 KiB.
		const exactFrameMax = 12 << 10
		fitCollector := &radixPhase2Collector{maxMem: exactFrameMax}
		fitMem := &radixCensusMemTracker{collector: fitCollector, store: store}
		var fitScratch radixCensusChunkScratch
		defer fitScratch.release(fitMem)
		fitSeen := 0
		if err := forEachCensusChunk(store, 0, &fitScratch, fitMem, func(ch []byte) error {
			fitSeen++
			return nil
		}); err != nil {
			t.Fatalf("forEachCensusChunk under exact frame budget (12 KiB) failed: %v", err)
		}
		if fitSeen != 2 {
			t.Fatalf("fitSeen=%d want 2", fitSeen)
		}
		fitScratch.release(fitMem)
		if got := fitCollector.activeHTMem.Load(); got != 0 {
			t.Fatalf("fit activeHTMem leaked %d bytes", got)
		}
		if peak := fitCollector.peakMem.Load(); peak > exactFrameMax {
			t.Fatalf("fit peakMem=%d exceeded exactFrameMax=%d", peak, exactFrameMax)
		}

		// With tightMax = 8 KiB, ch1 (1024 B) fits via direct read, but ch2
		// (12288 B) exceeds tightMax and must reject BEFORE allocating.
		const tightMax = 8 << 10
		collector := &radixPhase2Collector{maxMem: tightMax}
		mem := &radixCensusMemTracker{collector: collector, store: store}
		var scratch radixCensusChunkScratch
		defer scratch.release(mem)

		chunksSeen := 0
		err := forEachCensusChunk(store, 0, &scratch, mem, func(ch []byte) error {
			chunksSeen++
			return nil
		})
		if !errors.Is(err, errCensusMemExceeded) {
			t.Fatalf("got err=%v, want errCensusMemExceeded", err)
		}
		if chunksSeen != 1 {
			t.Fatalf("chunksSeen=%d want 1", chunksSeen)
		}
		if scratch.buf != nil || scratch.reserved != 0 {
			t.Fatalf("expected scratch released on failed growth, got cap=%d reserved=%d", cap(scratch.buf), scratch.reserved)
		}
		if got := collector.activeHTMem.Load(); got != 0 {
			t.Fatalf("activeHTMem leaked %d bytes", got)
		}
		if peak := collector.peakMem.Load(); peak > tightMax {
			t.Fatalf("peakMem=%d exceeded tightMax=%d", peak, tightMax)
		}
	})

	t.Run("ScratchStaysChargedAcrossPartitionsUntilReleased", func(t *testing.T) {
		store := newRadixSpillStore(2, 32<<10, t.TempDir()) // spillReaderBufBytes = 4096
		defer store.Close()
		ch0 := makeCensusInlineStrChunk(1, 1, 1, 1004) // 1024 B
		ch1 := makeCensusInlineStrChunk(2, 1, 1, 2028) // 2048 B
		if err := store.AppendChunk(0, ch0, 1); err != nil {
			t.Fatalf("AppendChunk(0): %v", err)
		}
		if err := store.AppendChunk(1, ch1, 1); err != nil {
			t.Fatalf("AppendChunk(1): %v", err)
		}
		if err := store.SealForRead(); err != nil {
			t.Fatalf("SealForRead: %v", err)
		}
		if err := store.EnsureMaxLiveBytes(0); err != nil {
			t.Fatalf("EnsureMaxLiveBytes: %v", err)
		}

		readerBytes := int64(store.spillReaderBufBytes)
		collector := &radixPhase2Collector{maxMem: 32 << 10}
		mem := &radixCensusMemTracker{collector: collector, store: store}
		var scratch radixCensusChunkScratch

		var inScan0 int64
		if err := forEachCensusChunk(store, 0, &scratch, mem, func(ch []byte) error {
			inScan0 = collector.activeHTMem.Load()
			return nil
		}); err != nil {
			t.Fatalf("scan 0: %v", err)
		}
		if inScan0 != readerBytes+int64(len(ch0)) {
			t.Fatalf("during scan 0: activeHTMem=%d want %d", inScan0, readerBytes+int64(len(ch0)))
		}
		if after0 := collector.activeHTMem.Load(); after0 != int64(len(ch0)) {
			t.Fatalf("after scan 0: activeHTMem=%d want %d (reader released, scratch retained)", after0, len(ch0))
		}

		var inScan1 int64
		if err := forEachCensusChunk(store, 1, &scratch, mem, func(ch []byte) error {
			inScan1 = collector.activeHTMem.Load()
			return nil
		}); err != nil {
			t.Fatalf("scan 1: %v", err)
		}
		if inScan1 != readerBytes+int64(len(ch1)) {
			t.Fatalf("during scan 1: activeHTMem=%d want %d", inScan1, readerBytes+int64(len(ch1)))
		}
		if after1 := collector.activeHTMem.Load(); after1 != int64(len(ch1)) {
			t.Fatalf("after scan 1: activeHTMem=%d want %d", after1, len(ch1))
		}

		scratch.release(mem)
		if got := collector.activeHTMem.Load(); got != 0 {
			t.Fatalf("after scratch release: activeHTMem=%d want 0", got)
		}
	})
}

func TestRadixTopKCensus_Phase2aPreAllocationReservations(t *testing.T) {
	t.Run("ResetRejectsBeforeAllocating", func(t *testing.T) {
		store := newRadixSpillStore(1, 0, t.TempDir())
		defer store.Close()
		collector := &radixPhase2Collector{maxMem: 512} // < 64*16 = 1024
		mem := &radixCensusMemTracker{collector: collector, store: store}
		tbl, ok := acquireRadixPartCensusTableWithMem(64, 0, mem)
		if ok || tbl != nil {
			releaseRadixPartCensusTable(tbl)
			t.Fatalf("expected acquire to fail before allocating, got tbl=%v ok=%v", tbl, ok)
		}
		if got := collector.activeHTMem.Load(); got != 0 {
			t.Fatalf("activeHTMem=%d want 0", got)
		}
		if peak := collector.peakMem.Load(); peak != 0 {
			t.Fatalf("peakMem=%d want 0", peak)
		}
	})

	t.Run("GrowReservesOldAndNewDuringRehash", func(t *testing.T) {
		store := newRadixSpillStore(1, 0, t.TempDir())
		defer store.Close()

		// 64 slots = 1024 B, 128 slots = 2048 B. Rehashing requires 1024 + 2048 = 3072 B.
		// Budget 2560 fits 1024 and 2048 individually, but NOT simultaneously during rehash.
		collector := &radixPhase2Collector{maxMem: 2560}
		mem := &radixCensusMemTracker{collector: collector, store: store}
		tbl, ok := acquireRadixPartCensusTableWithMem(16, 0, mem)
		if !ok {
			t.Fatal("initial 64-slot table should fit in 2560 B")
		}
		defer releaseRadixPartCensusTable(tbl)

		var failedAt uint64
		for i := uint64(1); i <= 60; i++ {
			if !tbl.add(i, 1, 0) {
				failedAt = i
				break
			}
		}
		if failedAt == 0 || !tbl.memExceeded || tbl.overflow {
			t.Fatalf("expected memExceeded on grow (failedAt=%d memExceeded=%v overflow=%v)", failedAt, tbl.memExceeded, tbl.overflow)
		}
		if len(tbl.slots) != 64 {
			t.Fatalf("table grew to %d slots despite failed reservation", len(tbl.slots))
		}
		if tbl.reserved != 1024 || collector.activeHTMem.Load() != 1024 {
			t.Fatalf("reserved=%d activeHTMem=%d want 1024", tbl.reserved, collector.activeHTMem.Load())
		}
		if peak := collector.peakMem.Load(); peak > 2560 {
			t.Fatalf("peakMem=%d exceeded 2560", peak)
		}

		// With 3072 B, rehash succeeds, peaks at 3072, and releases old 1024 down to 2048.
		collector.maxMem = 3072
		tbl.memExceeded = false
		if !tbl.add(failedAt, 1, 0) {
			t.Fatalf("expected grow to succeed with maxMem=3072")
		}
		if len(tbl.slots) != 128 {
			t.Fatalf("len(slots)=%d want 128", len(tbl.slots))
		}
		if peak := collector.peakMem.Load(); peak != 3072 {
			t.Fatalf("peakMem=%d want 3072 (old+new during rehash)", peak)
		}
		if tbl.reserved != 2048 || collector.activeHTMem.Load() != 2048 {
			t.Fatalf("after rehash: reserved=%d activeHTMem=%d want 2048", tbl.reserved, collector.activeHTMem.Load())
		}
	})

	t.Run("ExtractTopKReservesCandsAndTempHeapBeforeAlloc", func(t *testing.T) {
		store := newRadixSpillStore(1, 0, t.TempDir())
		defer store.Close()

		const keep = 32 // > 16 stackTop so temp heap = 32*16 = 512 B, cands = 32*32 = 1024 B
		candBytes := int64(keep) * int64(unsafe.Sizeof(radixCensusCand{}))
		tempHeapBytes := int64(keep) * int64(unsafe.Sizeof(radixFlatK64Slot{}))

		collector := &radixPhase2Collector{maxMem: 8192}
		mem := &radixCensusMemTracker{collector: collector, store: store}
		tbl, ok := acquireRadixPartCensusTableWithMem(32, 0, mem)
		if !ok {
			t.Fatal("acquire table failed")
		}
		defer releaseRadixPartCensusTable(tbl)
		for i := uint64(1); i <= 32; i++ {
			if !tbl.add(i*7, i, 0) {
				t.Fatalf("add(%d) failed", i)
			}
		}
		baseMem := tbl.reserved

		// Fits candBytes alone, but NOT candBytes + tempHeapBytes.
		collector.maxMem = baseMem + candBytes + tempHeapBytes - 1
		collector.peakMem.Store(baseMem)
		cands, _, _, ok := tbl.extractTopKWithMem(0, keep, mem)
		if ok || cands != nil {
			t.Fatalf("expected extractTopKWithMem to fail before allocating temp heap, got ok=%v len=%d", ok, len(cands))
		}
		if got := collector.activeHTMem.Load(); got != baseMem {
			t.Fatalf("activeHTMem=%d want %d", got, baseMem)
		}

		// Exact budget for candBytes + tempHeapBytes succeeds and releases tempHeapBytes.
		collector.maxMem = baseMem + candBytes + tempHeapBytes
		cands, nextUpper, candMem, ok := tbl.extractTopKWithMem(0, keep, mem)
		if !ok || len(cands) != keep || nextUpper != 0 || candMem != candBytes {
			t.Fatalf("extractTopKWithMem got ok=%v len=%d nextUpper=%d candMem=%d", ok, len(cands), nextUpper, candMem)
		}
		if peak := collector.peakMem.Load(); peak != baseMem+candBytes+tempHeapBytes {
			t.Fatalf("peakMem=%d want %d", peak, baseMem+candBytes+tempHeapBytes)
		}
		if got := collector.activeHTMem.Load(); got != baseMem+candBytes {
			t.Fatalf("after extract: activeHTMem=%d want %d (temp heap released)", got, baseMem+candBytes)
		}
		mem.release(candMem)
	})
}

func TestRadixTopKCensus_VerifierKeyCopyAndRowMaterializationPreReserve(t *testing.T) {
	ctx := context.Background()

	type shapeCase struct {
		name      string
		strLen    int
		numCols   int
		keySlot   int
		cntSlot   int
		makeChunk func(rep int, strLen int) []byte
		verify    func(cp *CompiledPlan, store *radixSpillStore, mem *radixCensusMemTracker, scratch *ExecutorScratch, cs *radixCensusChunkScratch) ([]radixTopKItem, int64, error)
	}

	cases := []shapeCase{
		{
			name:    "dictPreAggStr",
			strLen:  6144,
			numCols: 2,
			keySlot: 0,
			cntSlot: 1,
			makeChunk: func(rep int, strLen int) []byte {
				one := makeCensusInlineStrChunk(42, 1, 1, strLen)
				out := make([]byte, 0, len(one)*rep)
				for i := 0; i < rep; i++ {
					out = append(out, one...)
				}
				return out
			},
			verify: func(cp *CompiledPlan, store *radixSpillStore, mem *radixCensusMemTracker, scratch *ExecutorScratch, cs *radixCensusChunkScratch) ([]radixTopKItem, int64, error) {
				return cp.verifyCensusKeysInPartition(ctx, store, nil, 0, []uint64{42}, cs, scratch, mem)
			},
		},
		{
			name:    "I64Str",
			strLen:  6144,
			numCols: 3,
			keySlot: 1,
			cntSlot: 2,
			makeChunk: func(rep int, strLen int) []byte {
				one := makeCensusInlineI64StrChunk(42, 1, strLen)
				out := make([]byte, 0, len(one)*rep)
				for i := 0; i < rep; i++ {
					out = append(out, one...)
				}
				return out
			},
			verify: func(cp *CompiledPlan, store *radixSpillStore, mem *radixCensusMemTracker, scratch *ExecutorScratch, cs *radixCensusChunkScratch) ([]radixTopKItem, int64, error) {
				plan := &radixGroupByPlan{
					shape:         radixShapeInt64String,
					origKeyRole:   []uint8{radixKeyRoleInt0, radixKeyRoleStr},
					aggs:          []radixAggSpec{{op: AggCountStar}},
					countStarOnly: true,
				}
				return cp.verifyCensusKeysInPartitionI64Str(ctx, plan, store, nil, 0, []uint64{42}, cs, scratch, mem)
			},
		},
		{
			name:    "I64I64Str",
			strLen:  6144,
			numCols: 4,
			keySlot: 2,
			cntSlot: 3,
			makeChunk: func(rep int, strLen int) []byte {
				one := makeCensusInlineI64I64StrChunk(42, 1, strLen)
				out := make([]byte, 0, len(one)*rep)
				for i := 0; i < rep; i++ {
					out = append(out, one...)
				}
				return out
			},
			verify: func(cp *CompiledPlan, store *radixSpillStore, mem *radixCensusMemTracker, scratch *ExecutorScratch, cs *radixCensusChunkScratch) ([]radixTopKItem, int64, error) {
				plan := &radixGroupByPlan{
					shape:         radixShapeInt64Int64String,
					origKeyRole:   []uint8{radixKeyRoleInt0, radixKeyRoleInt1, radixKeyRoleStr},
					aggs:          []radixAggSpec{{op: AggCountStar}},
					countStarOnly: true,
				}
				return cp.verifyCensusKeysInPartitionI64I64Str(ctx, plan, store, nil, 0, []uint64{42}, cs, scratch, mem)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// Use a spilled store with small reader buffer (4 KiB) and 40 identical
			// 6 KiB records split across chunks so non-owning lookup hits 39 times.
			store := newRadixSpillStore(1, 32<<10, t.TempDir())
			defer store.Close()
			for i := 0; i < 40; i++ {
				ch := tc.makeChunk(1, tc.strLen)
				if err := store.AppendChunk(0, ch, 1); err != nil {
					t.Fatalf("AppendChunk(%d): %v", i, err)
				}
			}
			if err := store.SealForRead(); err != nil {
				t.Fatalf("SealForRead: %v", err)
			}
			if err := store.EnsureMaxLiveBytes(0); err != nil {
				t.Fatalf("EnsureMaxLiveBytes: %v", err)
			}

			cp := &CompiledPlan{
				orderBy: []compiledOrderBy{
					{expr: &CompiledExpr{kind: ExprFieldRef, slotIdx: tc.cntSlot}, desc: true},
					{expr: &CompiledExpr{kind: ExprFieldRef, slotIdx: tc.keySlot}, desc: false},
				},
			}
			scratch := AcquireExecutorScratch(0)
			defer scratch.Release()

			// Subcase 1: Budget fits spill reader (4 KiB) + chunkScratch (~6.2 KiB)
			// = ~10.2 KiB, but NOT the owned 6 KiB key copy in exact (~16.4 KiB).
			{
				const keyRejectBudget = 12 << 10
				collector := &radixPhase2Collector{maxMem: keyRejectBudget}
				mem := &radixCensusMemTracker{collector: collector, store: store}
				var cs radixCensusChunkScratch
				items, itemsMem, err := tc.verify(cp, store, mem, scratch, &cs)
				cs.release(mem)
				if !errors.Is(err, errCensusMemExceeded) {
					t.Fatalf("key-copy budget: got err=%v items=%d, want errCensusMemExceeded", err, len(items))
				}
				if itemsMem != 0 || collector.activeHTMem.Load() != 0 {
					t.Fatalf("key-copy reject leaked memory: itemsMem=%d activeHTMem=%d", itemsMem, collector.activeHTMem.Load())
				}
				if peak := collector.peakMem.Load(); peak > keyRejectBudget {
					t.Fatalf("key-copy reject peakMem=%d exceeded %d", peak, keyRejectBudget)
				}
			}

			// Subcase 2: Budget fits reader (4 KiB) + chunkScratch (~6.2 KiB) + exact key (~6.3 KiB)
			// = ~16.5 KiB, and even after reader is released (~12.5 KiB), does NOT fit materializing
			// the result row StringValue copy (~6.5 KiB -> ~19 KiB total).
			{
				const rowRejectBudget = 17 << 10
				collector := &radixPhase2Collector{maxMem: rowRejectBudget}
				mem := &radixCensusMemTracker{collector: collector, store: store}
				var cs radixCensusChunkScratch
				items, itemsMem, err := tc.verify(cp, store, mem, scratch, &cs)
				cs.release(mem)
				if !errors.Is(err, errCensusMemExceeded) {
					t.Fatalf("row-materialize budget: got err=%v items=%d, want errCensusMemExceeded", err, len(items))
				}
				if itemsMem != 0 || collector.activeHTMem.Load() != 0 {
					t.Fatalf("row-materialize reject leaked memory: itemsMem=%d activeHTMem=%d", itemsMem, collector.activeHTMem.Load())
				}
				if peak := collector.peakMem.Load(); peak > rowRejectBudget {
					t.Fatalf("row-materialize reject peakMem=%d exceeded %d", peak, rowRejectBudget)
				}
			}

			// Subcase 3: Budget fits chunkScratch (~6.2 KiB) + exact key (~6.3 KiB) + ONE copy
			// of result row payload (~6.5 KiB) = ~19 KiB, while 40 repeated records hit the
			// non-owning lookup path AND aliased orderKeys[1] is NOT double-charged (+6 KiB = 25 KiB).
			{
				const fitBudget = 22 << 10
				collector := &radixPhase2Collector{maxMem: fitBudget}
				mem := &radixCensusMemTracker{collector: collector, store: store}
				var cs radixCensusChunkScratch
				items, itemsMem, err := tc.verify(cp, store, mem, scratch, &cs)
				if err != nil {
					cs.release(mem)
					t.Fatalf("expected fit under %d B (no double-charge on aliased orderKey or repeated lookups), got %v", fitBudget, err)
				}
				if len(items) != 1 || items[0].row[tc.cntSlot].I64 != 40 {
					t.Fatalf("unexpected verified items: %+v", items)
				}
				wantItemMem := int64(tc.numCols+len(cp.orderBy))*2*valueElemSize + int64(tc.strLen)
				if items[0].memBytes != wantItemMem {
					t.Fatalf("item.memBytes=%d want %d (aliased string payload must not be charged twice)", items[0].memBytes, wantItemMem)
				}
				if peak := collector.peakMem.Load(); peak > fitBudget {
					t.Fatalf("peakMem=%d exceeded fitBudget=%d", peak, fitBudget)
				}
				mem.release(itemsMem)
				cs.release(mem)
				if got := collector.activeHTMem.Load(); got != 0 {
					t.Fatalf("activeHTMem=%d want 0 after release", got)
				}
			}
		})
	}

	t.Run("Int64PairRowMaterializationPreReserve", func(t *testing.T) {
		store := newRadixSpillStore(1, 0, t.TempDir())
		defer store.Close()
		ch := makeCensusInt64PairChunk(10, 4, false)
		if err := store.AppendChunk(0, ch, 4); err != nil {
			t.Fatalf("AppendChunk: %v", err)
		}
		if err := store.SealForRead(); err != nil {
			t.Fatalf("SealForRead: %v", err)
		}
		live := store.LiveMemBytes()
		plan := &radixGroupByPlan{
			shape:         radixShapeInt64Pair,
			origKeyRole:   []uint8{radixKeyRoleInt0, radixKeyRoleInt1},
			aggs:          []radixAggSpec{{op: AggCountStar}},
			countStarOnly: true,
			fixedBytes:    40,
		}
		cp := &CompiledPlan{
			orderBy: []compiledOrderBy{
				{expr: &CompiledExpr{kind: ExprFieldRef, slotIdx: 2}, desc: true},
				{expr: &CompiledExpr{kind: ExprFieldRef, slotIdx: 0}, desc: false},
			},
		}
		scratch := AcquireExecutorScratch(0)
		defer scratch.Release()

		// Fits wantSet + exactCounts + keys + items header (~800 B), but NOT 4 rows + orderKeys (~1500 B).
		tightMax := live + 1024
		collector := &radixPhase2Collector{maxMem: tightMax}
		mem := &radixCensusMemTracker{collector: collector, store: store}
		var cs radixCensusChunkScratch
		items, itemsMem, err := cp.verifyCensusKeysInPartitionInt64Pair(ctx, plan, store, 0, []uint64{10, 11, 12, 13}, &cs, scratch, mem)
		cs.release(mem)
		if !errors.Is(err, errCensusMemExceeded) {
			t.Fatalf("Int64Pair row-materialize: got err=%v items=%d, want errCensusMemExceeded", err, len(items))
		}
		if itemsMem != 0 || collector.activeHTMem.Load() != 0 {
			t.Fatalf("Int64Pair reject leaked memory: itemsMem=%d activeHTMem=%d", itemsMem, collector.activeHTMem.Load())
		}
		if peak := collector.peakMem.Load(); peak > tightMax {
			t.Fatalf("peakMem=%d exceeded tightMax=%d", peak, tightMax)
		}
	})
}

func TestRadixTopKCensus_SentinelReleasesAggregationBuffersBetweenIterations(t *testing.T) {
	ctx := context.Background()
	const numParts = 4
	const keep = 2
	const origPartBudget = 64 << 10

	store := newRadixSpillStore(numParts, 0, t.TempDir())
	defer store.Close()
	// Partitions 0 and 1 have 4 keys each (> keep=2) with high counts so both
	// emit high-upper sentinels and invoke aggregatePartition serially (p2Workers=1).
	// Partitions 2 and 3 have 1 low-count key each so they verify normally.
	if err := store.AppendChunk(0, makeCensusInlineStrChunk(1, 4, 100, 16), 4); err != nil {
		t.Fatalf("AppendChunk(0): %v", err)
	}
	if err := store.AppendChunk(1, makeCensusInlineStrChunk(101, 4, 90, 16), 4); err != nil {
		t.Fatalf("AppendChunk(1): %v", err)
	}
	if err := store.AppendChunk(2, makeCensusInlineStrChunk(201, 1, 10, 16), 1); err != nil {
		t.Fatalf("AppendChunk(2): %v", err)
	}
	if err := store.AppendChunk(3, makeCensusInlineStrChunk(301, 1, 5, 16), 1); err != nil {
		t.Fatalf("AppendChunk(3): %v", err)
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
		cp:     cp,
		mode:   radixOutTopK,
		keep:   keep,
		maxMem: 512 << 10,
	}

	var sentinelCalls int
	err := cp.execDictPreAggTopKCensus(ctx, plan, store, 0, nil, numParts, 1, origPartBudget, keep, collector,
		func(wCtx context.Context, st *radixSpillStore, partIdx int, partSeq int64, depth int, seed uint64, budget int64, reusableTbl **radixPartTable, l2Split **radixL2SubSplitter, chunkScratch *[]byte, scratch *ExecutorScratch) error {
			sentinelCalls++
			if budget != origPartBudget {
				t.Errorf("sentinel call %d (part %d): budget=%d want original %d", sentinelCalls, partIdx, budget, origPartBudget)
			}
			if *reusableTbl != nil {
				t.Errorf("sentinel call %d (part %d): reusableTbl was retained across census iterations", sentinelCalls, partIdx)
			}
			if *l2Split != nil {
				t.Errorf("sentinel call %d (part %d): l2Split was retained across census iterations", sentinelCalls, partIdx)
			}
			if cap(*chunkScratch) != 0 {
				t.Errorf("sentinel call %d (part %d): chunkScratch cap=%d was retained across census iterations", sentinelCalls, partIdx, cap(*chunkScratch))
			}
			// Simulate aggregatePartition leaving backing buffers in both pointers and scratch.
			*reusableTbl = &radixPartTable{}
			*l2Split = &radixL2SubSplitter{}
			*chunkScratch = make([]byte, 4096)
			collector.totalGroups.Add(4)
			return nil
		})
	if err != nil {
		t.Fatalf("execDictPreAggTopKCensus: %v", err)
	}
	if sentinelCalls < 2 {
		t.Fatalf("expected >= 2 sentinel aggregatePartition calls, got %d", sentinelCalls)
	}
	if got := collector.activeHTMem.Load(); got != 0 {
		t.Fatalf("activeHTMem=%d want 0", got)
	}
}

func TestRadixTopKCensus_SerialSentinelBudgetsSpillIOBeforeAggregatePartition(t *testing.T) {
	ctx := context.Background()
	const numParts = 4
	const keep = 2

	// Create a store that spills Partition 0 to disk with a chunk >= 32 KiB (> 16 KiB trigger floor).
	store := newRadixSpillStore(numParts, 32<<10, t.TempDir())
	defer store.Close()
	bigChunk := makeCensusInlineStrChunk(1, 16, 100, 2048) // ~33 KiB > 16 KiB trigger -> spills
	if err := store.AppendChunk(0, bigChunk, 16); err != nil {
		t.Fatalf("AppendChunk(0): %v", err)
	}
	if err := store.AppendChunk(1, makeCensusInlineStrChunk(101, 1, 10, 16), 1); err != nil {
		t.Fatalf("AppendChunk(1): %v", err)
	}
	if err := store.SealForRead(); err != nil {
		t.Fatalf("SealForRead: %v", err)
	}
	spillIO := store.PartitionSpillReadMemBytes(0)
	if spillIO <= 0 {
		t.Fatalf("expected spilled partition 0 to report positive PartitionSpillReadMemBytes, got %d", spillIO)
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

	// Pick collector.maxMem so origPartBudget alone fits, while origPartBudget + spillIO
	// exceeds collector.maxMem alongside retained census metadata: census must release
	// its retained state (activeHTMem == 0) BEFORE calling aggregatePartition.
	const origPartBudget = 32 << 10
	collector := &radixPhase2Collector{
		cp:     cp,
		mode:   radixOutTopK,
		keep:   keep,
		maxMem: store.LiveMemBytes() + origPartBudget + spillIO/2,
	}

	fallbacksBefore := radixTopKCensusLastMemFallbacks.Load()
	var sawPart0 bool
	var activeHTDuringPart0 int64 = -1
	err := cp.execDictPreAggTopKCensus(ctx, plan, store, 0, nil, numParts, 1, origPartBudget, keep, collector,
		func(wCtx context.Context, st *radixSpillStore, partIdx int, partSeq int64, depth int, seed uint64, budget int64, reusableTbl **radixPartTable, l2Split **radixL2SubSplitter, chunkScratch *[]byte, scratch *ExecutorScratch) error {
			if budget != origPartBudget {
				t.Errorf("part %d: budget=%d want original %d", partIdx, budget, origPartBudget)
			}
			if partIdx == 0 {
				sawPart0 = true
				activeHTDuringPart0 = collector.activeHTMem.Load()
			}
			collector.totalGroups.Add(1)
			return nil
		})
	if err != nil {
		t.Fatalf("execDictPreAggTopKCensus: %v", err)
	}
	if !sawPart0 {
		t.Fatalf("expected sentinel partition 0 to be aggregated via legacy fallback")
	}
	if activeHTDuringPart0 != 0 {
		t.Fatalf("expected census state released before aggregating spilled sentinel part 0, activeHTMem=%d", activeHTDuringPart0)
	}
	if radixTopKCensusLastMemFallbacks.Load() <= fallbacksBefore {
		t.Fatalf("expected census mem fallback counter to increment when partBudget + spillIO exceeded maxMem")
	}
}

func TestRadixPhase2Collector_TopKHeapBackingArrayBudgetAndStripRetention(t *testing.T) {
	cp := &CompiledPlan{
		orderBy: []compiledOrderBy{
			{expr: &CompiledExpr{kind: ExprFieldRef, slotIdx: 0}, desc: true},
		},
	}
	// Budget allows initial 8-slot backing array + item payloads, but rejects
	// even minimum 8 -> 9 slot growth.
	const keep = 16
	const itemPayload = int64(64)
	initCapBytes := int64(8) * radixTopKItemStructBytes
	tightMax := initCapBytes + 8*itemPayload + int64(9)*radixTopKItemStructBytes - 1

	c := &radixPhase2Collector{
		cp:     cp,
		mode:   radixOutTopK,
		keep:   keep,
		maxMem: tightMax,
	}
	for i := 0; i < 8; i++ {
		it := radixTopKItem{
			orderKeys: []Value{Int64Value(int64(100 - i))},
			partSeq:   int64(i) << uint(4*radixMaxRecursiveDepth),
			entryIdx:  i,
			memBytes:  itemPayload,
		}
		if err := c.pushGlobalTopKLocked(it); err != nil {
			t.Fatalf("push %d unexpectedly failed: %v", i, err)
		}
	}
	if c.topKHeapCapMem != initCapBytes {
		t.Fatalf("topKHeapCapMem=%d want %d", c.topKHeapCapMem, initCapBytes)
	}
	wantMem := initCapBytes + 8*itemPayload
	if c.topKMem != wantMem {
		t.Fatalf("topKMem=%d want %d", c.topKMem, wantMem)
	}

	// 9th push cannot even fit minimum 8 -> 9 slot growth (exceeding tightMax):
	// must fail with ErrMemoryLimitExceeded without mutating topKMem or growing topKHeap.
	it9 := radixTopKItem{
		orderKeys: []Value{Int64Value(50)},
		partSeq:   int64(8) << uint(4*radixMaxRecursiveDepth),
		entryIdx:  8,
		memBytes:  itemPayload,
	}
	if err := c.pushGlobalTopKLocked(it9); !errors.Is(err, ErrMemoryLimitExceeded) {
		t.Fatalf("9th push: got err=%v want ErrMemoryLimitExceeded", err)
	}
	if c.topKMem != wantMem || len(c.topKHeap) != 8 || cap(c.topKHeap) != 8 {
		t.Fatalf("failed growth mutated collector: topKMem=%d len=%d cap=%d", c.topKMem, len(c.topKHeap), cap(c.topKHeap))
	}

	// Also verify shared-budget enforcement: when activeHTMem + liveChunks leave
	// too little room even for minimum 8 -> 9 heap growth, pushGlobalTopKLocked fails closed.
	c2 := &radixPhase2Collector{
		cp:     cp,
		mode:   radixOutTopK,
		keep:   keep,
		maxMem: initCapBytes + 8*itemPayload + int64(9)*radixTopKItemStructBytes + 512,
	}
	for i := 0; i < 8; i++ {
		if err := c2.pushGlobalTopKLocked(radixTopKItem{
			orderKeys: []Value{Int64Value(int64(100 - i))},
			partSeq:   int64(i) << uint(4*radixMaxRecursiveDepth),
			entryIdx:  i,
			memBytes:  itemPayload,
		}); err != nil {
			t.Fatalf("c2 push %d: %v", i, err)
		}
	}
	c2.activeHTMem.Store(1024)
	if err := c2.pushGlobalTopKLocked(it9); !errors.Is(err, ErrMemoryLimitExceeded) {
		t.Fatalf("c2 9th push under activeHTMem pressure: got err=%v want ErrMemoryLimitExceeded", err)
	}
	if len(c2.topKHeap) != 8 || cap(c2.topKHeap) != 8 {
		t.Fatalf("c2 failed growth mutated heap: len=%d cap=%d", len(c2.topKHeap), cap(c2.topKHeap))
	}
}

func TestRadixSpillStore_IncreasingChunkSizesAndReadBudgetEnforcement(t *testing.T) {
	store := newRadixSpillStore(2, 32<<10, t.TempDir())
	defer store.Close()
	// Force immediate spilling on the first chunk so every subsequent AppendChunk
	// writes its own separate framed record with strictly increasing sizes.
	store.spillTrigger = 1

	sizes := []int{512, 2048, 8192, 24576}
	for idx, sz := range sizes {
		buf := make([]byte, sz)
		for i := range buf {
			buf[i] = byte((idx*31 + i) & 0xff)
		}
		if err := store.AppendChunk(0, buf, 1); err != nil {
			t.Fatalf("AppendChunk(%d, %d): %v", idx, sz, err)
		}
	}
	if err := store.SealForRead(); err != nil {
		t.Fatalf("SealForRead: %v", err)
	}
	wantReadMem := int64(store.spillReaderBufBytes) + 24576
	if got := store.PartitionSpillReadMemBytes(0); got != wantReadMem {
		t.Fatalf("PartitionSpillReadMemBytes(0) = %d, want %d", got, wantReadMem)
	}
	wantMinReadMem := int64(24576)
	if got := store.PartitionSpillMinReadMemBytes(0); got != wantMinReadMem {
		t.Fatalf("PartitionSpillMinReadMemBytes(0) = %d, want %d", got, wantMinReadMem)
	}

	// Budget 1 byte below the minimum unbuffered read requirement (maxFrame)
	// must reject BEFORE reading/allocating.
	tightCollector := &radixPhase2Collector{maxMem: wantMinReadMem - 1, store: store}
	store.readBudget = tightCollector
	var scratch []byte
	if err := store.ForEachChunk(0, &scratch, func(ch []byte) error {
		t.Fatalf("unexpected chunk callback under tight read budget")
		return nil
	}); !errors.Is(err, ErrMemoryLimitExceeded) {
		t.Fatalf("ForEachChunk under tight budget: got %v, want ErrMemoryLimitExceeded", err)
	}
	if tightCollector.activeHTMem.Load() != 0 || scratch != nil {
		t.Fatalf("tight budget leaked state: activeHTMem=%d scratchLen=%d", tightCollector.activeHTMem.Load(), len(scratch))
	}

	// Budget at exact maxFrame (below preferred 64 KiB reader + maxFrame) must
	// still succeed via the unbuffered reader fallback without exceeding maxMem.
	minFitCollector := &radixPhase2Collector{maxMem: wantMinReadMem, store: store}
	store.readBudget = minFitCollector
	var minGotSizes []int
	if err := store.ForEachChunk(0, &scratch, func(ch []byte) error {
		idx := len(minGotSizes)
		if len(ch) != sizes[idx] || ch[0] != byte((idx*31)&0xff) || ch[len(ch)-1] != byte((idx*31+len(ch)-1)&0xff) {
			t.Fatalf("unbuffered fallback chunk %d corrupt: len=%d", idx, len(ch))
		}
		if cur := minFitCollector.activeHTMem.Load(); cur > wantMinReadMem {
			t.Fatalf("unbuffered fallback exceeded maxMem: activeHTMem=%d > %d", cur, wantMinReadMem)
		}
		minGotSizes = append(minGotSizes, len(ch))
		return nil
	}); err != nil {
		t.Fatalf("ForEachChunk under min unbuffered budget: %v", err)
	}
	if len(minGotSizes) != len(sizes) {
		t.Fatalf("unbuffered fallback got %d chunks, want %d", len(minGotSizes), len(sizes))
	}
	if minFitCollector.activeHTMem.Load() != 0 || scratch != nil {
		t.Fatalf("min fit budget leaked state: activeHTMem=%d scratch=%v", minFitCollector.activeHTMem.Load(), scratch != nil)
	}

	// Exact preferred wantReadMem must succeed across all increasing chunks and
	// release both activeHTMem and scratch on return.
	fitCollector := &radixPhase2Collector{maxMem: wantReadMem, store: store}
	store.readBudget = fitCollector
	var gotSizes []int
	if err := store.ForEachChunk(0, &scratch, func(ch []byte) error {
		idx := len(gotSizes)
		if len(ch) != sizes[idx] || ch[0] != byte((idx*31)&0xff) || ch[len(ch)-1] != byte((idx*31+len(ch)-1)&0xff) {
			t.Fatalf("chunk %d corrupt: len=%d", idx, len(ch))
		}
		gotSizes = append(gotSizes, len(ch))
		return nil
	}); err != nil {
		t.Fatalf("ForEachChunk under exact budget: %v", err)
	}
	if len(gotSizes) != len(sizes) {
		t.Fatalf("got %d chunks, want %d", len(gotSizes), len(sizes))
	}
	if fitCollector.activeHTMem.Load() != 0 || scratch != nil {
		t.Fatalf("fit budget leaked state: activeHTMem=%d scratch=%v", fitCollector.activeHTMem.Load(), scratch != nil)
	}
	if fitCollector.memHolders.Load() != 0 {
		t.Fatalf("fit budget leaked memHolders=%d, want 0", fitCollector.memHolders.Load())
	}

	// Budget fitting the 1024-byte degraded buffered reader (1024 + maxFrame)
	// must balance memHolders symmetrically (leaving memHolders == 0 on return).
	midBudget := int64(1024) + wantMinReadMem
	midCollector := &radixPhase2Collector{maxMem: midBudget, store: store}
	store.readBudget = midCollector
	var midGotSizes []int
	if err := store.ForEachChunk(0, &scratch, func(ch []byte) error {
		midGotSizes = append(midGotSizes, len(ch))
		return nil
	}); err != nil {
		t.Fatalf("ForEachChunk under degraded 1024B reader budget: %v", err)
	}
	if len(midGotSizes) != len(sizes) {
		t.Fatalf("degraded 1024B reader got %d chunks, want %d", len(midGotSizes), len(sizes))
	}
	if midCollector.activeHTMem.Load() != 0 || midCollector.memHolders.Load() != 0 || scratch != nil {
		t.Fatalf("degraded 1024B reader leaked state: activeHTMem=%d memHolders=%d scratch=%v",
			midCollector.activeHTMem.Load(), midCollector.memHolders.Load(), scratch != nil)
	}
}

func TestRadixPartTable_ZeroCopyChunkRefsBudgetCharged(t *testing.T) {
	plan := &radixGroupByPlan{
		shape:         radixShapeString,
		hasStrKey:     true,
		countStarOnly: true,
	}
	tbl, err := newRadixPartTableWithOpts(plan, 1, 16, 128, 0, NullSemanticsSQL, false, true)
	if err != nil {
		t.Fatalf("newRadixPartTableWithOpts: %v", err)
	}
	baseMem := tbl.memBytes()
	// Allow only the initial 8-slot chunkRefs backing array (8*24B), denying growth to 16 slots.
	maxMem := baseMem + 8*radixChunkRefBytes
	collector := &radixPhase2Collector{maxMem: maxMem}
	tbl.budgetBytes = maxMem
	tbl.sharedBudget = collector
	if err := tbl.ensureSharedBudget(baseMem); err != nil {
		t.Fatalf("ensureSharedBudget(baseMem): %v", err)
	}
	defer tbl.releaseSharedBudget()

	for i := 0; i < 8; i++ {
		idx, err := tbl.appendZeroCopyChunkRef([]byte("k"))
		if err != nil {
			t.Fatalf("appendZeroCopyChunkRef(%d) failed unexpectedly: %v", i, err)
		}
		if idx != i {
			t.Fatalf("appendZeroCopyChunkRef(%d) idx=%d", i, idx)
		}
	}
	if got := tbl.memBytes(); got != maxMem {
		t.Fatalf("memBytes() after 8 chunkRefs = %d, want %d", got, maxMem)
	}
	if got := collector.activeHTMem.Load(); got != maxMem {
		t.Fatalf("collector.activeHTMem after 8 chunkRefs = %d, want %d", got, maxMem)
	}
	// 9th chunkRef would grow backing array to 16 slots (requiring 8+16 slots transient) and must fail cleanly.
	if _, err := tbl.appendZeroCopyChunkRef([]byte("k")); !errors.Is(err, errRadixPartitionTooLarge) {
		t.Fatalf("9th appendZeroCopyChunkRef: got %v, want errRadixPartitionTooLarge", err)
	}
	if len(tbl.chunkRefs) != 8 {
		t.Fatalf("len(chunkRefs) after denied growth = %d, want 8", len(tbl.chunkRefs))
	}
}

func TestRadixCollector_SharedBudgetAtomicityAndParallelWaitNoDeadlock(t *testing.T) {
	cp := &CompiledPlan{
		orderBy: []compiledOrderBy{{desc: true}},
		opts:    QueryOptions{NullSemantics: NullSemanticsSQL},
	}

	t.Run("atomic_active_and_topk_reservations", func(t *testing.T) {
		const maxMem = int64(2048)
		c := &radixPhase2Collector{
			cp:     cp,
			mode:   radixOutTopK,
			keep:   4,
			maxMem: maxMem,
		}
		var wg sync.WaitGroup
		for g := 0; g < 4; g++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				for i := 0; i < 400; i++ {
					if c.tryReserveActiveMem(600) {
						c.memWaitMu.Lock()
						used := c.activeHTMem.Load() + c.topKMem
						c.memWaitMu.Unlock()
						if used > maxMem {
							t.Errorf("worker %d observed budget overflow during active reserve: %d > %d", id, used, maxMem)
						}
						c.releaseActiveMem(600)
					}
					c.mu.Lock()
					_ = c.pushGlobalTopKLocked(radixTopKItem{
						orderKeys: []Value{Int64Value(int64(id*1000 + i))},
						partSeq:   int64(id),
						entryIdx:  i,
						memBytes:  256 + int64((i%4)*64),
					})
					c.memWaitMu.Lock()
					used := c.activeHTMem.Load() + c.topKMem
					c.memWaitMu.Unlock()
					c.mu.Unlock()
					if used > maxMem {
						t.Errorf("worker %d observed budget overflow after Top-K push: %d > %d", id, used, maxMem)
					}
				}
			}(g)
		}
		wg.Wait()
		if got := c.peakMem.Load(); got > maxMem {
			t.Fatalf("peakMem=%d exceeded maxMem=%d", got, maxMem)
		}
	})

	t.Run("parallel_l2_holders_do_not_deadlock", func(t *testing.T) {
		c := &radixPhase2Collector{
			cp:     cp,
			mode:   radixOutTopK,
			keep:   4,
			maxMem: 1000,
		}
		// Two L2 workers each retain a 400-byte sub-splitter buffer (total 800/1000).
		if !c.tryReserveActiveMemHeld(400) || !c.tryReserveActiveMemHeld(400) {
			t.Fatalf("expected both L2 sub-buffer reservations to fit")
		}
		start := make(chan struct{})
		done := make(chan bool, 2)
		for i := 0; i < 2; i++ {
			go func() {
				<-start
				// Request 500 bytes while holding 400 bytes: 400+500 <= 1000 could
				// fit ONLY if the other worker released, so both workers entering
				// wait simultaneously must break symmetry without deadlocking.
				ok := c.acquireActiveMemWait(context.Background(), 500, 1, 400)
				if ok {
					c.releaseActiveMemHolder(500)
				}
				c.releaseHeldHTMem(400)
				done <- ok
			}()
		}
		close(start)
		for i := 0; i < 2; i++ {
			select {
			case <-done:
			case <-time.After(3 * time.Second):
				t.Fatalf("parallel L2 workers deadlocked in acquireActiveMemWait")
			}
		}
		if got := c.activeHTMem.Load(); got != 0 {
			t.Fatalf("activeHTMem=%d want 0", got)
		}
		if got := c.memHolders.Load(); got != 0 {
			t.Fatalf("memHolders=%d want 0", got)
		}
	})

	t.Run("wait_unblocks_on_context_cancel", func(t *testing.T) {
		c := &radixPhase2Collector{
			cp:     cp,
			mode:   radixOutTopK,
			keep:   4,
			maxMem: 1000,
		}
		// Another active holder occupies 600 bytes and never releases before cancel.
		c.addHeldHTMem(600)
		defer c.releaseHeldHTMem(600)

		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan bool, 1)
		go func() {
			done <- c.acquireActiveMemWait(ctx, 500, 0, 0)
		}()
		time.Sleep(25 * time.Millisecond)
		cancel()
		select {
		case ok := <-done:
			if ok {
				c.releaseActiveMemHolder(500)
				t.Fatalf("expected acquireActiveMemWait to fail on context cancellation")
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("acquireActiveMemWait hung after context cancellation")
		}
	})

	t.Run("saturating_topk_reserve_no_overflow", func(t *testing.T) {
		const maxMem = int64(2 << 30)
		if got := estimateCappedTopKReserve(math.MaxInt, 512, maxMem/2); got != maxMem/2 {
			t.Fatalf("estimateCappedTopKReserve(MaxInt) = %d, want %d", got, maxMem/2)
		}
		if got := estimateCappedTopKReserve(10, 512, maxMem/2); got != 5120 {
			t.Fatalf("estimateCappedTopKReserve(10, 512) = %d, want 5120", got)
		}
		if got := estimateCappedTopKReserve(0, 512, maxMem/2); got != 0 {
			t.Fatalf("estimateCappedTopKReserve(0) = %d, want 0", got)
		}
	})

	t.Run("atomic_reserved_topk_transfer_no_spurious_oom", func(t *testing.T) {
		// Exact budget fits 1 heap backing array (8 slots) + 1 winner (256B), with
		// zero slack. Pre-reserving 256B in activeHTMem and atomically transferring
		// it via pushGlobalTopKFromReservedLocked must succeed with zero window for
		// a concurrent spill-read reservation to steal the 256B.
		const itemBytes = int64(256)
		const growBytes = int64(4) * radixTopKItemStructBytes
		c := &radixPhase2Collector{
			cp:     cp,
			mode:   radixOutTopK,
			keep:   4,
			maxMem: growBytes + itemBytes,
		}
		if !c.tryReserveActiveMemHeld(itemBytes) {
			t.Fatalf("expected initial reservation of %dB to succeed", itemBytes)
		}
		held := itemBytes
		c.mu.Lock()
		err := c.pushGlobalTopKFromReservedLocked(radixTopKItem{
			orderKeys: []Value{Int64Value(10)},
			partSeq:   1,
			entryIdx:  0,
			memBytes:  itemBytes,
		}, &held)
		c.mu.Unlock()
		c.releaseActiveMemHolder(held)
		if err != nil {
			t.Fatalf("pushGlobalTopKFromReservedLocked failed: %v", err)
		}
		if held != 0 {
			t.Fatalf("expected pre-reserved bytes fully transferred, remaining=%d", held)
		}
		if got := c.activeHTMem.Load(); got != 0 {
			t.Fatalf("activeHTMem=%d, want 0", got)
		}
		if got := c.topKMem; got != growBytes+itemBytes {
			t.Fatalf("topKMem=%d, want %d", got, growBytes+itemBytes)
		}
	})

	t.Run("part_table_reserves_shared_budget_upfront", func(t *testing.T) {
		plan := &radixGroupByPlan{
			shape:         radixShapeInt64,
			countStarOnly: true,
			packHashMask:  true,
			keyOffset:     8,
			fixedBytes:    16,
		}
		c := &radixPhase2Collector{
			cp:     cp,
			mode:   radixOutTopK,
			keep:   4,
			maxMem: 512,
		}
		// Fill 400B of 512B so a 16-bucket flatI64 table (16*16=256B) cannot fit.
		c.addHeldHTMem(400)
		defer c.releaseHeldHTMem(400)
		tbl, err := acquireRadixPartTableWithSharedBudget(plan, 1, 16, 256, 512, NullSemanticsSQL, false, false, false, c)
		if !errors.Is(err, errRadixSharedBudgetDenied) || tbl != nil {
			releaseRadixPartTable(tbl)
			t.Fatalf("expected upfront shared-budget rejection (errRadixSharedBudgetDenied), got tbl=%v err=%v", tbl, err)
		}
		if got := c.activeHTMem.Load(); got != 400 {
			t.Fatalf("failed upfront reservation mutated activeHTMem: got %d want 400", got)
		}
	})

	t.Run("winner_spill_codec_preserves_datetime_and_special_values", func(t *testing.T) {
		var buf bytes.Buffer
		bw := bufio.NewWriter(&buf)
		oid := [12]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}
		orig := radixTopKItem{
			orderKeys: []Value{DateTimeValue(1735689600123), MicroTimestampValue(9876543210)},
			row: []Value{
				DateTimeValue(1735689600123),
				ObjectIDValue(oid),
				BytesWithSubtypeValue([]byte{0xde, 0xad}, 0x80),
				StringValue("dt_winner"),
			},
			partSeq:  42,
			entryIdx: 7,
			memBytes: 384,
		}
		if err := encodeRadixTopKItem(bw, orig); err != nil {
			t.Fatalf("encodeRadixTopKItem: %v", err)
		}
		if err := bw.Flush(); err != nil {
			t.Fatalf("Flush: %v", err)
		}
		br := bufio.NewReader(&buf)
		hdr, err := readRadixTopKItemHeader(br)
		if err != nil {
			t.Fatalf("readRadixTopKItemHeader: %v", err)
		}
		if hdr.memBytes != orig.memBytes || hdr.partSeq != orig.partSeq || hdr.entryIdx != orig.entryIdx {
			t.Fatalf("hdr=%+v want partSeq=%d entryIdx=%d memBytes=%d", hdr, orig.partSeq, orig.entryIdx, orig.memBytes)
		}
		got, err := decodeRadixTopKItemBody(br, hdr)
		if err != nil {
			t.Fatalf("decodeRadixTopKItemBody: %v", err)
		}
		if got.orderKeys[0].Kind != KindDateTime || got.orderKeys[0].I64 != 1735689600123 {
			t.Fatalf("orderKey[0] = %+v, want DateTime(1735689600123)", got.orderKeys[0])
		}
		if got.orderKeys[1].Kind != KindInt64 || got.orderKeys[1].tsUnit != tsUnitMicro || got.orderKeys[1].I64 != 9876543210 {
			t.Fatalf("orderKey[1] = %+v, want MicroTimestamp(9876543210)", got.orderKeys[1])
		}
		if got.row[1].Kind != KindObjectID || !bytes.Equal(got.row[1].Bytes, oid[:]) {
			t.Fatalf("row[1] = %+v, want ObjectID(%x)", got.row[1], oid)
		}
		if got.row[2].Kind != KindBytes || byte(got.row[2].I64) != 0x80 || !bytes.Equal(got.row[2].Bytes, []byte{0xde, 0xad}) {
			t.Fatalf("row[2] = %+v, want Bytes(0x80, dead)", got.row[2])
		}
	})
}

func TestRadixTopKCensus_SingleWorkerInMemorySentinelDoesNotAbandonCensus(t *testing.T) {
	ctx := context.Background()
	const numParts = 4
	const keep = 2

	// Create 4 in-memory partitions; partition 0 has 128 small keys so census
	// emits a sentinel for partition 0 while partitions 1..3 have 2 keys each.
	store := newRadixSpillStore(numParts, 64<<20, t.TempDir())
	defer store.Close()
	if err := store.AppendChunk(0, makeCensusInlineStrChunk(1, 128, 100, 16), 128); err != nil {
		t.Fatalf("AppendChunk(0): %v", err)
	}
	for p := 1; p < numParts; p++ {
		if err := store.AppendChunk(p, makeCensusInlineStrChunk(uint64(p*1000+1), 2, 10, 16), 2); err != nil {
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
		hasStrKey:     true,
		shape:         radixShapeString,
		origKeyRole:   []uint8{radixKeyRoleStr},
		aggs:          []radixAggSpec{{op: AggCountStar}},
	}
	// Mirror the 1-worker production caller where partBudget == maxMem - liveBytes.
	const maxMem = 4 << 20
	partBudget := maxMem - store.LiveMemBytes()
	collector := &radixPhase2Collector{
		cp:     cp,
		mode:   radixOutTopK,
		keep:   keep,
		maxMem: maxMem,
		store:  store,
	}
	prevMemFB := radixTopKCensusLastMemFallbacks.Load()
	var aggParts []int
	err := cp.execDictPreAggTopKCensus(ctx, plan, store, 0, nil, numParts, 1, partBudget, keep, collector,
		func(wCtx context.Context, st *radixSpillStore, partIdx int, partSeq int64, depth int, seed uint64, budget int64, reusableTbl **radixPartTable, l2Split **radixL2SubSplitter, chunkScratch *[]byte, scratch *ExecutorScratch) error {
			aggParts = append(aggParts, partIdx)
			// Push 2 winners with count=100 so partitions 1..3 (upper=10) are pruned.
			for i := 0; i < 2; i++ {
				if err := collector.pushGlobalTopKLocked(radixTopKItem{
					orderKeys: []Value{Int64Value(100), StringValue(fmt.Sprintf("k%d", i))},
					row:       []Value{StringValue(fmt.Sprintf("k%d", i)), Int64Value(100)},
					partSeq:   partSeq,
					entryIdx:  i,
					memBytes:  64,
				}); err != nil {
					return err
				}
			}
			collector.totalGroups.Add(128)
			return nil
		})
	if err != nil {
		t.Fatalf("execDictPreAggTopKCensus 1-worker sentinel: %v", err)
	}
	if radixTopKCensusLastMemFallbacks.Load() != prevMemFB {
		t.Fatalf("1-worker in-memory sentinel unexpectedly abandoned census (memFallbacks incremented)")
	}
	if len(aggParts) != 1 || aggParts[0] != 0 {
		t.Fatalf("expected only sentinel partition 0 aggregated while partitions 1..3 pruned, got %v", aggParts)
	}
}

func TestRadixTopK_EntryOwnedBytesBoundDictAndSpillSkipLoser(t *testing.T) {
	// 1. entryOwnedBytesBound must cover tupleOwnedBytes for both fixed-width
	// shapes and dictionary-backed string shapes (where e.length == 0).
	dictStr := strings.Repeat("dict-payload-", 40) // 520 bytes
	dictRefs := []radixDictRef{{
		arena:   []byte(dictStr),
		offsets: []uint32{0, uint32(len(dictStr))},
	}}
	shapes := []struct {
		name  string
		shape radixKeyShape
		roles []uint8
	}{
		{name: "int64", shape: radixShapeInt64, roles: []uint8{radixKeyRoleInt0}},
		{name: "str_dict", shape: radixShapeString, roles: []uint8{radixKeyRoleStr}},
		{name: "i64_str_dict", shape: radixShapeInt64String, roles: []uint8{radixKeyRoleInt0, radixKeyRoleStr}},
		{name: "i64_i64_str_dict", shape: radixShapeInt64Int64String, roles: []uint8{radixKeyRoleInt0, radixKeyRoleInt1, radixKeyRoleStr}},
	}
	for _, tc := range shapes {
		t.Run(tc.name, func(t *testing.T) {
			plan := &radixGroupByPlan{
				shape:         tc.shape,
				origKeyRole:   tc.roles,
				aggs:          []radixAggSpec{{op: AggCountStar}},
				countStarOnly: true,
			}
			tbl := &radixPartTable{
				plan:     plan,
				dictRefs: dictRefs,
				count:    1,
				counts:   []int64{7},
			}
			switch tc.shape {
			case radixShapeInt64:
				tbl.entI64 = []radixEntryI64{{key: 42}}
			case radixShapeString:
				tbl.entStr = []radixEntryStr{{off: 0, length: 0, isDictRef: 1}}
			case radixShapeInt64String:
				tbl.entI64Str = []radixEntryI64Str{{k0: 42, off: 0, length: 0, isDictRef: 1}}
			case radixShapeInt64Int64String:
				tbl.entI64I64Str = []radixEntryI64I64Str{{k0: 42, k1: 99, off: 0, length: 0, isDictRef: 1}}
			}
			bound := tbl.entryOwnedBytesBound(0)
			var arena ByteArena
			row, err := tbl.materializeEntryOwned(0, &arena)
			if err != nil {
				t.Fatalf("materializeEntryOwned: %v", err)
			}
			actual := tupleOwnedBytes(row)
			if bound < actual {
				t.Fatalf("%s: entryOwnedBytesBound=%d < actual tupleOwnedBytes=%d", tc.name, bound, actual)
			}
		})
	}

	// 2. Spill codec round-trip: loser candidate header carries keyBytes +
	// rowEncodedBytes so replay can skip loser payload without decoding row,
	// while winner candidate decodes exact orderKeys + row.
	var buf bytes.Buffer
	loserPayload := strings.Repeat("L", 4096)
	loser := radixTopKItem{
		orderKeys: []Value{Int64Value(1)},
		row:       []Value{StringValue(loserPayload), Int64Value(1)},
		partSeq:   0,
		entryIdx:  0,
	}
	loser.memBytes = tupleOwnedBytes(loser.orderKeys) + tupleOwnedBytes(loser.row)
	winner := radixTopKItem{
		orderKeys: []Value{Int64Value(999)},
		row:       []Value{StringValue("winner"), Int64Value(999)},
		partSeq:   0,
		entryIdx:  1,
	}
	winner.memBytes = tupleOwnedBytes(winner.orderKeys) + tupleOwnedBytes(winner.row)
	if err := encodeRadixTopKItem(&buf, loser); err != nil {
		t.Fatalf("encode loser: %v", err)
	}
	if err := encodeRadixTopKItem(&buf, winner); err != nil {
		t.Fatalf("encode winner: %v", err)
	}
	br := bufio.NewReader(&buf)
	hdr1, err := readRadixTopKItemHeader(br)
	if err != nil {
		t.Fatalf("read hdr1: %v", err)
	}
	if hdr1.keyBytes >= hdr1.memBytes || hdr1.rowEncodedBytes < 4096 {
		t.Fatalf("unexpected hdr1=%+v", hdr1)
	}
	keys1, err := decodeRadixTopKItemKeys(br, hdr1.nKeys)
	if err != nil || len(keys1) != 1 || keys1[0].I64 != 1 {
		t.Fatalf("decode keys1 = (%v, %v), want [1]", keys1, err)
	}
	// Skip loser row payload directly without decoding or allocating it.
	if _, err := io.CopyN(io.Discard, br, int64(hdr1.rowEncodedBytes)); err != nil {
		t.Fatalf("skip loser row: %v", err)
	}
	hdr2, err := readRadixTopKItemHeader(br)
	if err != nil {
		t.Fatalf("read hdr2: %v", err)
	}
	keys2, err := decodeRadixTopKItemKeys(br, hdr2.nKeys)
	if err != nil || len(keys2) != 1 || keys2[0].I64 != 999 {
		t.Fatalf("decode keys2 = (%v, %v), want [999]", keys2, err)
	}
	row2, err := decodeRadixTopKItemRow(br)
	if err != nil || len(row2) != 2 || row2[0].AsString() != "winner" || row2[1].I64 != 999 {
		t.Fatalf("decode row2 = (%v, %v), want [winner, 999]", row2, err)
	}
}

func TestRadixNonTopK_ReservesRowAndSlabBeforeMaterializing(t *testing.T) {
	// Verify both radixOutAll and radixOutUnorderedLimit size and reserve
	// owned payload + slab memory BEFORE cloning string keys or allocating
	// valSlab, and succeed cleanly when concurrent headroom is released.
	payload := strings.Repeat("P", 16<<10) // 16 KiB string group key
	plan := &radixGroupByPlan{
		shape:         radixShapeString,
		origKeyRole:   []uint8{radixKeyRoleStr},
		aggs:          []radixAggSpec{{op: AggCountStar}},
		countStarOnly: true,
	}
	makeTable := func(rows int) *radixPartTable {
		tbl := &radixPartTable{
			plan:     plan,
			count:    rows,
			counts:   make([]int64, rows),
			entStr:   make([]radixEntryStr, rows),
			strArena: make([]byte, 0, rows*len(payload)),
		}
		for i := 0; i < rows; i++ {
			off := uint64(len(tbl.strArena))
			tbl.strArena = append(tbl.strArena, payload...)
			tbl.entStr[i] = radixEntryStr{off: off, length: uint32(len(payload))}
			tbl.counts[i] = int64(i + 1)
		}
		return tbl
	}

	cp := &CompiledPlan{opts: QueryOptions{NullSemantics: NullSemanticsSQL}}

	for _, mode := range []struct {
		name string
		out  radixOutputMode
		keep int
	}{
		{name: "radixOutAll", out: radixOutAll, keep: 0},
		{name: "radixOutUnorderedLimit", out: radixOutUnorderedLimit, keep: 2},
	} {
		t.Run(mode.name, func(t *testing.T) {
			tbl := makeTable(2)
			rowBound := tbl.entryOwnedBytesBound(0)

			// 1. Over-budget row fails before materialization with zero leaked
			// activeHTMem, collectedMem, or memHolders.
			cTight := &radixPhase2Collector{
				cp:     cp,
				mode:   mode.out,
				keep:   mode.keep,
				maxMem: rowBound / 2,
			}
			var scratch ExecutorScratch
			err := cTight.harvestTable(context.Background(), tbl, 0, &scratch)
			if !errors.Is(err, ErrMemoryLimitExceeded) {
				t.Fatalf("tight maxMem harvest err = %v, want ErrMemoryLimitExceeded", err)
			}
			if cTight.activeHTMem.Load() != 0 || cTight.collectedMemAtomic.Load() != 0 || cTight.memHolders.Load() != 0 {
				t.Fatalf("leaked budget on OOM: active=%d collected=%d holders=%d",
					cTight.activeHTMem.Load(), cTight.collectedMemAtomic.Load(), cTight.memHolders.Load())
			}

			// 2. When another holder temporarily occupies headroom, harvest
			// blocks in reserveLocal BEFORE cloning/allocating and completes
			// cleanly once the peer releases, never exceeding maxMem.
			maxMem := 2*(rowBound+64) + 1024
			cWait := &radixPhase2Collector{
				cp:     cp,
				mode:   mode.out,
				keep:   mode.keep,
				maxMem: maxMem,
			}
			peerHold := maxMem - 512
			if !cWait.tryReserveActiveMemHeld(peerHold) {
				t.Fatalf("failed to reserve peerHold=%d", peerHold)
			}
			doneCh := make(chan error, 1)
			go func() {
				var s ExecutorScratch
				doneCh <- cWait.harvestTable(context.Background(), tbl, 0, &s)
			}()
			time.Sleep(15 * time.Millisecond)
			select {
			case err := <-doneCh:
				t.Fatalf("harvest returned early while peer held headroom: err=%v", err)
			default:
			}
			cWait.releaseActiveMemHolder(peerHold)
			if err := <-doneCh; err != nil {
				t.Fatalf("harvest after peer release: %v", err)
			}
			if cWait.activeHTMem.Load() != 0 || cWait.memHolders.Load() != 0 {
				t.Fatalf("residual active=%d holders=%d after commit",
					cWait.activeHTMem.Load(), cWait.memHolders.Load())
			}
			if got := cWait.collectedMemAtomic.Load(); got <= 0 || got > maxMem {
				t.Fatalf("collectedMem=%d out of (0, %d]", got, maxMem)
			}
			if gotPeak := cWait.peakMem.Load(); gotPeak > maxMem {
				t.Fatalf("peakMem=%d exceeded maxMem=%d", gotPeak, maxMem)
			}
		})
	}
}

func TestRadixRepartition_StreamsWideRecordDirectWhenStagingDenied(t *testing.T) {
	// Verify that repartitionRadixChunkWithBudget streams wide (>256 B) records
	// directly to the child spill file via AppendFramedRecordDirect when the
	// shared budget cannot hold a second staging copy in RAM.
	plan := &radixGroupByPlan{
		shape:         radixShapeString,
		hasStrKey:     true,
		origKeyRole:   []uint8{radixKeyRoleStr},
		aggs:          []radixAggSpec{{op: AggCountStar}},
		countStarOnly: true,
		packHashMask:  true,
		keyOffset:     8,
		fixedBytes:    12, // 8B packed header + 4B strLen
	}
	wideKey := strings.Repeat("W", 2048)
	chunk := make([]byte, 12+len(wideKey))
	h0 := radixHashString([]byte(wideKey), false, 0)
	binary.LittleEndian.PutUint64(chunk[0:8], packRadixHdr(h0, 0))
	binary.LittleEndian.PutUint32(chunk[8:12], uint32(len(wideKey)))
	copy(chunk[12:], wideKey)

	subStore := newRadixSpillStore(4, 1024, t.TempDir())
	defer subStore.Close()
	// Exhaust the collector budget so ensureSubBufCap denies any staging buffer
	// allocation, forcing the zero-copy AppendFramedRecordDirect fallback.
	budget := &radixPhase2Collector{maxMem: 512}
	budget.activeHTMem.Store(512)
	subBufs := make([][]byte, 4)
	subCounts := make([]int64, 4)
	var charged int64
	if err := repartitionRadixChunkWithBudget(context.Background(), plan, chunk, 12345, 62, subBufs, subCounts, 256, subStore, nil, budget, &charged); err != nil {
		t.Fatalf("repartitionRadixChunkWithBudget(wide record): %v", err)
	}
	totalRows := int64(0)
	var gotKey string
	for sp := 0; sp < 4; sp++ {
		if subStore.PartitionRowCount(sp) == 0 {
			continue
		}
		totalRows += subStore.PartitionRowCount(sp)
		var scratch []byte
		if err := subStore.ForEachChunk(sp, &scratch, func(ch []byte) error {
			if len(ch) != len(chunk) {
				return fmt.Errorf("re-read len=%d want %d", len(ch), len(chunk))
			}
			gotLen := binary.LittleEndian.Uint32(ch[8:12])
			if int(gotLen) != len(wideKey) {
				return fmt.Errorf("re-read strLen=%d want %d", gotLen, len(wideKey))
			}
			gotKey = string(ch[12:])
			return nil
		}); err != nil {
			t.Fatalf("ForEachChunk(%d): %v", sp, err)
		}
	}
	if totalRows != 1 || gotKey != wideKey {
		t.Fatalf("got (rows=%d, keyLen=%d), want (1, %d)", totalRows, len(gotKey), len(wideKey))
	}
}

func TestRadixTopKReplay_TwoPassSkipsWideEarlyLoserAndLargeTrailingSortKey(t *testing.T) {
	// 1. Wide losing row BEFORE a small winning row under a budget that fits
	//    the winner + reader buffer + key-only selection, but NOT the wide loser's
	//    row payload (LIMIT 1). Pass 1 selects only the winner by key; Pass 2
	//    skips the wide loser's payload completely.
	t.Run("wide_early_loser_before_small_winner", func(t *testing.T) {
		spillPath := filepath.Join(t.TempDir(), "topk_wide_loser.spill")
		f, err := os.Create(spillPath)
		if err != nil {
			t.Fatalf("create spill: %v", err)
		}
		wideLoser := radixTopKItem{
			orderKeys: []Value{Int64Value(100)},
			row:       []Value{StringValue(strings.Repeat("W", 16<<10)), Int64Value(100)},
			partSeq:   0,
			entryIdx:  0,
		}
		wideLoser.memBytes = tupleOwnedBytes(wideLoser.orderKeys) + tupleOwnedBytes(wideLoser.row)
		smallWinner := radixTopKItem{
			orderKeys: []Value{Int64Value(1)},
			row:       []Value{StringValue("ok"), Int64Value(1)},
			partSeq:   0,
			entryIdx:  1,
		}
		smallWinner.memBytes = tupleOwnedBytes(smallWinner.orderKeys) + tupleOwnedBytes(smallWinner.row)
		if err := encodeRadixTopKItem(f, wideLoser); err != nil {
			_ = f.Close()
			t.Fatalf("encode wideLoser: %v", err)
		}
		if err := encodeRadixTopKItem(f, smallWinner); err != nil {
			_ = f.Close()
			t.Fatalf("encode smallWinner: %v", err)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("close spill: %v", err)
		}

		cp := &CompiledPlan{
			opts: QueryOptions{NullSemantics: NullSemanticsSQL},
			orderBy: []compiledOrderBy{
				{desc: false, nullsLast: true},
			},
		}
		// Budget fits reader(512) + smallWinner(mem + 1-slot heap grow) + Pass 1 keys,
		// but is far below wideLoser.memBytes (16 KiB+).
		maxMem := int64(2048)
		if maxMem >= wideLoser.memBytes {
			t.Fatalf("test setup: maxMem=%d must be < wideLoser.memBytes=%d", maxMem, wideLoser.memBytes)
		}
		c := &radixPhase2Collector{
			cp:     cp,
			mode:   radixOutTopK,
			keep:   1,
			maxMem: maxMem,
		}
		if err := c.replaySpilledTopKWinners(context.Background(), spillPath, 0, 0); err != nil {
			t.Fatalf("replaySpilledTopKWinners: %v", err)
		}
		if len(c.topKHeap) != 1 || c.topKHeap[0].orderKeys[0].I64 != 1 || c.topKHeap[0].row[0].AsString() != "ok" {
			t.Fatalf("unexpected topKHeap=%+v", c.topKHeap)
		}
		if c.activeHTMem.Load() != 0 || c.memHolders.Load() != 0 {
			t.Fatalf("leaked activeHTMem=%d holders=%d", c.activeHTMem.Load(), c.memHolders.Load())
		}
		if gotPeak := c.peakMem.Load(); gotPeak > maxMem {
			t.Fatalf("peakMem=%d exceeded maxMem=%d", gotPeak, maxMem)
		}
	})

	// 2. Spilled loser with a small leading sort key (loses to existing heap root)
	//    and a huge trailing sort key (> maxMem): Pass 1 rejects it on key[0]
	//    before ever reserving key[1].
	t.Run("reject_loser_before_reserving_trailing_sort_key", func(t *testing.T) {
		spillPath := filepath.Join(t.TempDir(), "topk_large_key2.spill")
		f, err := os.Create(spillPath)
		if err != nil {
			t.Fatalf("create spill: %v", err)
		}
		loser := radixTopKItem{
			orderKeys: []Value{Int64Value(50), StringValue(strings.Repeat("K", 16<<10))},
			row:       []Value{StringValue("loser"), Int64Value(50)},
			partSeq:   1,
			entryIdx:  0,
		}
		loser.memBytes = tupleOwnedBytes(loser.orderKeys) + tupleOwnedBytes(loser.row)
		better := radixTopKItem{
			orderKeys: []Value{Int64Value(1), StringValue("s")},
			row:       []Value{StringValue("best"), Int64Value(1)},
			partSeq:   1,
			entryIdx:  1,
		}
		better.memBytes = tupleOwnedBytes(better.orderKeys) + tupleOwnedBytes(better.row)
		if err := encodeRadixTopKItem(f, loser); err != nil {
			_ = f.Close()
			t.Fatalf("encode loser: %v", err)
		}
		if err := encodeRadixTopKItem(f, better); err != nil {
			_ = f.Close()
			t.Fatalf("encode better: %v", err)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("close spill: %v", err)
		}

		cp := &CompiledPlan{
			opts: QueryOptions{NullSemantics: NullSemanticsSQL},
			orderBy: []compiledOrderBy{
				{desc: false, nullsLast: true},
				{desc: false, nullsLast: true},
			},
		}
		seedRoot := radixTopKItem{
			orderKeys: []Value{Int64Value(10), StringValue("seed")},
			row:       []Value{StringValue("seed"), Int64Value(10)},
			partSeq:   0,
			entryIdx:  0,
		}
		seedRoot.memBytes = tupleOwnedBytes(seedRoot.orderKeys) + tupleOwnedBytes(seedRoot.row)
		maxMem := int64(2048)
		c := &radixPhase2Collector{
			cp:       cp,
			mode:     radixOutTopK,
			keep:     1,
			maxMem:   maxMem,
			topKHeap: []radixTopKItem{seedRoot},
			topKMem:  seedRoot.memBytes,
		}
		c.topKMemAtomic.Store(seedRoot.memBytes)
		if err := c.replaySpilledTopKWinners(context.Background(), spillPath, 0, 0); err != nil {
			t.Fatalf("replaySpilledTopKWinners: %v", err)
		}
		if len(c.topKHeap) != 1 || c.topKHeap[0].orderKeys[0].I64 != 1 || c.topKHeap[0].row[0].AsString() != "best" {
			t.Fatalf("unexpected topKHeap=%+v", c.topKHeap)
		}
		if c.activeHTMem.Load() != 0 || c.memHolders.Load() != 0 {
			t.Fatalf("leaked activeHTMem=%d holders=%d", c.activeHTMem.Load(), c.memHolders.Load())
		}
	})

	// 3. Combined global+spill selection: with keep=2, global=[1,100], and
	//    spill=[50(wide), 2(small)], seeding pass1Heap with global candidates
	//    eliminates 50 in Pass 1 so Pass 2 never reserves 50's wide payload.
	t.Run("combined_global_and_spill_skips_provable_loser_payload", func(t *testing.T) {
		spillPath := filepath.Join(t.TempDir(), "topk_combined_global.spill")
		f, err := os.Create(spillPath)
		if err != nil {
			t.Fatalf("create spill: %v", err)
		}
		wideMid := radixTopKItem{
			orderKeys: []Value{Int64Value(50)},
			row:       []Value{StringValue(strings.Repeat("M", 16<<10)), Int64Value(50)},
			partSeq:   1,
			entryIdx:  0,
		}
		wideMid.memBytes = tupleOwnedBytes(wideMid.orderKeys) + tupleOwnedBytes(wideMid.row)
		smallTwo := radixTopKItem{
			orderKeys: []Value{Int64Value(2)},
			row:       []Value{StringValue("two"), Int64Value(2)},
			partSeq:   1,
			entryIdx:  1,
		}
		smallTwo.memBytes = tupleOwnedBytes(smallTwo.orderKeys) + tupleOwnedBytes(smallTwo.row)
		if err := encodeRadixTopKItem(f, wideMid); err != nil {
			_ = f.Close()
			t.Fatalf("encode wideMid: %v", err)
		}
		if err := encodeRadixTopKItem(f, smallTwo); err != nil {
			_ = f.Close()
			t.Fatalf("encode smallTwo: %v", err)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("close spill: %v", err)
		}

		cp := &CompiledPlan{
			opts: QueryOptions{NullSemantics: NullSemanticsSQL},
			orderBy: []compiledOrderBy{
				{desc: false, nullsLast: true},
			},
		}
		g1 := radixTopKItem{
			orderKeys: []Value{Int64Value(1)},
			row:       []Value{StringValue("one"), Int64Value(1)},
			partSeq:   0,
			entryIdx:  0,
		}
		g1.memBytes = tupleOwnedBytes(g1.orderKeys) + tupleOwnedBytes(g1.row)
		g100 := radixTopKItem{
			orderKeys: []Value{Int64Value(100)},
			row:       []Value{StringValue("hundred"), Int64Value(100)},
			partSeq:   0,
			entryIdx:  1,
		}
		g100.memBytes = tupleOwnedBytes(g100.orderKeys) + tupleOwnedBytes(g100.row)
		maxMem := int64(4096)
		if maxMem >= wideMid.memBytes {
			t.Fatalf("test setup: maxMem=%d must be < wideMid.memBytes=%d", maxMem, wideMid.memBytes)
		}
		c := &radixPhase2Collector{
			cp:   cp,
			mode: radixOutTopK,
			keep: 2,
			// Max-heap root is 100 (worse), child is 1.
			topKHeap: []radixTopKItem{g100, g1},
			topKMem:  g100.memBytes + g1.memBytes,
			maxMem:   maxMem,
		}
		c.topKMemAtomic.Store(c.topKMem)
		if err := c.replaySpilledTopKWinners(context.Background(), spillPath, 0, 0); err != nil {
			t.Fatalf("replaySpilledTopKWinners(combined): %v", err)
		}
		if len(c.topKHeap) != 2 {
			t.Fatalf("len(topKHeap)=%d want 2", len(c.topKHeap))
		}
		keys := []int64{c.topKHeap[0].orderKeys[0].I64, c.topKHeap[1].orderKeys[0].I64}
		if !((keys[0] == 2 && keys[1] == 1) || (keys[0] == 1 && keys[1] == 2)) {
			t.Fatalf("combined topKHeap keys=%v, want [2, 1]", keys)
		}
		if c.activeHTMem.Load() != 0 || c.memHolders.Load() != 0 {
			t.Fatalf("leaked activeHTMem=%d holders=%d", c.activeHTMem.Load(), c.memHolders.Load())
		}
		if gotPeak := c.peakMem.Load(); gotPeak > maxMem {
			t.Fatalf("peakMem=%d exceeded maxMem=%d", gotPeak, maxMem)
		}
	})

	// 4. L2 decode scratch estimate: unaligned numeric buffer accounts for word copy.
	t.Run("l2_decode_scratch_bytes", func(t *testing.T) {
		numPlan := &radixGroupByPlan{hasStrKey: false}
		strPlan := &radixGroupByPlan{hasStrKey: true}
		backing := make([]byte, 72)
		unaligned := backing[1:65] // 64 bytes, 1-byte misaligned -> cannot zero-copy
		if got := radixSubTableDecodeScratchBytes(numPlan, unaligned); got != 64 {
			t.Fatalf("unaligned numeric scratch = %d, want 64", got)
		}
		if got := radixSubTableDecodeScratchBytes(strPlan, unaligned); got != 0 {
			t.Fatalf("string plan scratch = %d, want 0", got)
		}
	})

	// 5. Pinned evicted global Top-K key stays charged in topKMem until unpinned.
	t.Run("pinned_evicted_global_key_stays_charged_until_unpinned", func(t *testing.T) {
		cp := &CompiledPlan{
			opts:    QueryOptions{NullSemantics: NullSemanticsSQL},
			orderBy: []compiledOrderBy{{desc: false, nullsLast: true}},
		}
		wideKey := strings.Repeat("E", 4096)
		oldItem := radixTopKItem{
			orderKeys: []Value{StringValue(wideKey)},
			row:       []Value{StringValue(wideKey)},
			partSeq:   0,
			entryIdx:  0,
		}
		oldItem.memBytes = tupleOwnedBytes(oldItem.orderKeys) + tupleOwnedBytes(oldItem.row)
		newItem := radixTopKItem{
			orderKeys: []Value{StringValue("0")},
			row:       []Value{StringValue("0")},
			partSeq:   1,
			entryIdx:  0,
		}
		newItem.memBytes = tupleOwnedBytes(newItem.orderKeys) + tupleOwnedBytes(newItem.row)

		c := &radixPhase2Collector{
			cp:       cp,
			mode:     radixOutTopK,
			keep:     1,
			topKHeap: []radixTopKItem{oldItem},
			topKMem:  oldItem.memBytes,
			maxMem:   oldItem.memBytes + newItem.memBytes + 4096,
		}
		c.topKMemAtomic.Store(c.topKMem)

		c.mu.Lock()
		pin, ok := c.tryPinTopKItemLocked(0)
		if !ok || pin == nil {
			c.mu.Unlock()
			t.Fatalf("tryPinTopKItemLocked failed")
		}
		pinnedKeyMem := pin.keyMem
		if pinnedKeyMem < int64(len(wideKey)) {
			c.mu.Unlock()
			t.Fatalf("pinnedKeyMem=%d < len(wideKey)=%d", pinnedKeyMem, len(wideKey))
		}
		if err := c.pushGlobalTopKLocked(newItem); err != nil {
			c.mu.Unlock()
			t.Fatalf("pushGlobalTopKLocked: %v", err)
		}
		afterEvictMem := c.topKMem
		c.mu.Unlock()

		// Evicted item's key bytes + pin struct bytes must still be charged while pinned.
		wantWhilePinned := newItem.memBytes + pinnedKeyMem + radixTopKKeyPinStructBytes
		if afterEvictMem != wantWhilePinned {
			t.Fatalf("topKMem while evicted key pinned = %d, want %d", afterEvictMem, wantWhilePinned)
		}
		// Unpinning must refund the retained key bytes and wake waiters.
		c.unpinTopKKey(pin)
		if got := c.topKMemAtomic.Load(); got != newItem.memBytes {
			t.Fatalf("topKMem after unpin = %d, want %d", got, newItem.memBytes)
		}
	})

	// 6. Replay waits for a peer Phase 2 worker to release in-RAM spill-store
	//    partitions instead of failing immediately with ErrMemoryLimitExceeded.
	t.Run("replay_waits_for_peer_release_partition", func(t *testing.T) {
		spillPath := filepath.Join(t.TempDir(), "topk_wait_peer_store.spill")
		f, err := os.Create(spillPath)
		if err != nil {
			t.Fatalf("create spill: %v", err)
		}
		winner := radixTopKItem{
			orderKeys: []Value{Int64Value(1)},
			row:       []Value{StringValue("ok"), Int64Value(1)},
			partSeq:   0,
			entryIdx:  0,
		}
		winner.memBytes = tupleOwnedBytes(winner.orderKeys) + tupleOwnedBytes(winner.row)
		if err := encodeRadixTopKItem(f, winner); err != nil {
			_ = f.Close()
			t.Fatalf("encode winner: %v", err)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("close spill: %v", err)
		}

		store := newRadixSpillStore(2, 64<<10, t.TempDir())
		defer store.Close()
		// Keep 16 KiB live in partition 1 (in-RAM, not spilled).
		if err := store.AppendChunk(1, make([]byte, 16<<10), 1); err != nil {
			t.Fatalf("AppendChunk: %v", err)
		}
		cp := &CompiledPlan{
			opts:    QueryOptions{NullSemantics: NullSemanticsSQL},
			orderBy: []compiledOrderBy{{desc: false, nullsLast: true}},
		}
		// Budget fits replay once partition 1 is released, NOT while 16 KiB is live.
		c := &radixPhase2Collector{
			cp:     cp,
			mode:   radixOutTopK,
			keep:   1,
			maxMem: 4096,
			store:  store,
		}
		store.readBudget = c
		// Register 2 active Phase 2 workers (replay worker + peer worker).
		c.activePhase2Workers.Store(2)

		errCh := make(chan error, 1)
		go func() {
			errCh <- c.replaySpilledTopKWinners(context.Background(), spillPath, 0, 0)
		}()
		// Give replay time to enter acquireActiveMemWait while partition 1 is live.
		time.Sleep(25 * time.Millisecond)
		select {
		case err := <-errCh:
			t.Fatalf("replay exited early before peer released partition: err=%v", err)
		default:
		}
		// Peer finishes partition 1 and releases it, waking replay.
		store.ReleasePartition(1)
		c.activePhase2Workers.Add(-1)
		c.broadcastMemReleased()

		select {
		case err := <-errCh:
			if err != nil {
				t.Fatalf("replaySpilledTopKWinners after peer ReleasePartition: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("replaySpilledTopKWinners timed out waiting for peer ReleasePartition")
		}
		if len(c.topKHeap) != 1 || c.topKHeap[0].row[0].AsString() != "ok" {
			t.Fatalf("unexpected topKHeap=%+v", c.topKHeap)
		}
		if c.activeHTMem.Load() != 0 || c.memHolders.Load() != 0 {
			t.Fatalf("leaked activeHTMem=%d holders=%d", c.activeHTMem.Load(), c.memHolders.Load())
		}
	})

	// 7. Pass 2 skips a stale Pass-1 winner's wide trailing key if global topKHeap
	//    tightened before Pass 2 decodes it.
	t.Run("pass2_skips_stale_winner_wide_trailing_key", func(t *testing.T) {
		spillPath := filepath.Join(t.TempDir(), "topk_pass2_stale_wide_key.spill")
		f, err := os.Create(spillPath)
		if err != nil {
			t.Fatalf("create spill: %v", err)
		}
		// Record 0: key=(10, 16KiB_str) — wins Pass 1 against empty global heap when
		// only small records are compared, OR here: keep=1, Pass 1 has record 0=(50, 16KiB)
		// and record 1=(1, "ok") so record 0 is skipped in Pass 1... wait: to force Pass 2
		// to encounter a stale winner with a wide trailing key, record 0=(5, "ok") wins
		// Pass 1 against global=(10, "seed"), while record 1=(2, "best") is NOT in spill.
		// Even simpler: with keep=2 and spill=[rec0=(20, 16KiB), rec1=(1, "a")], seed
		// global with [(10, "mid")] -> both rec0 and rec1 beat an unfull heap? No, with
		// keep=1, global=[], rec0=(20, 16KiB) would exceed maxMem in Pass 1 unless Pass 1
		// doesn't fail on it; instead test the Pass-2 incremental cutoff directly by
		// verifying a record with key=(50, 16KiB) is rejected on key[0] against a
		// tight live global root (1, "a") under a budget smaller than 16 KiB.
		staleWide := radixTopKItem{
			orderKeys: []Value{Int64Value(50), StringValue(strings.Repeat("Z", 16<<10))},
			row:       []Value{StringValue("stale"), Int64Value(50)},
			partSeq:   1,
			entryIdx:  0,
		}
		staleWide.memBytes = tupleOwnedBytes(staleWide.orderKeys) + tupleOwnedBytes(staleWide.row)
		smallWin := radixTopKItem{
			orderKeys: []Value{Int64Value(1), StringValue("w")},
			row:       []Value{StringValue("win"), Int64Value(1)},
			partSeq:   1,
			entryIdx:  1,
		}
		smallWin.memBytes = tupleOwnedBytes(smallWin.orderKeys) + tupleOwnedBytes(smallWin.row)
		if err := encodeRadixTopKItem(f, staleWide); err != nil {
			_ = f.Close()
			t.Fatalf("encode staleWide: %v", err)
		}
		if err := encodeRadixTopKItem(f, smallWin); err != nil {
			_ = f.Close()
			t.Fatalf("encode smallWin: %v", err)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("close spill: %v", err)
		}

		cp := &CompiledPlan{
			opts: QueryOptions{NullSemantics: NullSemanticsSQL},
			orderBy: []compiledOrderBy{
				{desc: false, nullsLast: true},
				{desc: false, nullsLast: true},
			},
		}
		// Seed global heap with a single item worse than smallWin but better than staleWide.
		seed := radixTopKItem{
			orderKeys: []Value{Int64Value(10), StringValue("seed")},
			row:       []Value{StringValue("seed"), Int64Value(10)},
			partSeq:   0,
			entryIdx:  0,
		}
		seed.memBytes = tupleOwnedBytes(seed.orderKeys) + tupleOwnedBytes(seed.row)
		maxMem := int64(2048)
		c := &radixPhase2Collector{
			cp:       cp,
			mode:     radixOutTopK,
			keep:     1,
			topKHeap: []radixTopKItem{seed},
			topKMem:  seed.memBytes,
			maxMem:   maxMem,
		}
		c.topKMemAtomic.Store(seed.memBytes)
		if err := c.replaySpilledTopKWinners(context.Background(), spillPath, 0, 0); err != nil {
			t.Fatalf("replaySpilledTopKWinners: %v", err)
		}
		if len(c.topKHeap) != 1 || c.topKHeap[0].row[0].AsString() != "win" {
			t.Fatalf("unexpected topKHeap=%+v", c.topKHeap)
		}
		if c.peakMem.Load() > maxMem {
			t.Fatalf("peakMem=%d exceeded maxMem=%d", c.peakMem.Load(), maxMem)
		}
	})

	// 8. Global string bound pins topKHeap[0] under finite maxMem (never leaves
	//    unpinned string bytes in globalBound) and unpins cleanly on release.
	t.Run("string_global_bound_pinned_under_budget", func(t *testing.T) {
		cp := &CompiledPlan{
			opts:    QueryOptions{NullSemantics: NullSemanticsSQL},
			orderBy: []compiledOrderBy{{desc: false, nullsLast: true}},
		}
		wideStr := strings.Repeat("S", 4096)
		it1 := radixTopKItem{
			orderKeys: []Value{StringValue(wideStr)},
			row:       []Value{StringValue(wideStr)},
			partSeq:   0,
			entryIdx:  0,
		}
		it1.memBytes = tupleOwnedBytes(it1.orderKeys) + tupleOwnedBytes(it1.row)
		it2 := radixTopKItem{
			orderKeys: []Value{StringValue("0")},
			row:       []Value{StringValue("0")},
			partSeq:   1,
			entryIdx:  0,
		}
		it2.memBytes = tupleOwnedBytes(it2.orderKeys) + tupleOwnedBytes(it2.row)

		c := &radixPhase2Collector{
			cp:     cp,
			mode:   radixOutTopK,
			keep:   1,
			maxMem: it1.memBytes + it2.memBytes + 4096,
		}
		c.mu.Lock()
		if err := c.pushGlobalTopKLocked(it1); err != nil {
			c.mu.Unlock()
			t.Fatalf("push it1: %v", err)
		}
		c.mu.Unlock()
		if c.globalBound.Load() != nil {
			t.Fatalf("expected globalBound nil for heap-backed string key under finite maxMem")
		}
		gb, pin := c.pinGlobalBound()
		if gb == nil || pin == nil || !bytes.Equal(valueZeroCopyBytes(gb.key0), []byte(wideStr)) {
			t.Fatalf("pinGlobalBound returned unexpected (%+v, %+v)", gb, pin)
		}
		pinnedKeyMem := pin.keyMem
		// Evict it1 while pruning worker holds pin: evicted key bytes must stay charged.
		c.mu.Lock()
		if err := c.pushGlobalTopKLocked(it2); err != nil {
			c.mu.Unlock()
			t.Fatalf("push it2: %v", err)
		}
		memWhilePinned := c.topKMem
		c.mu.Unlock()
		if memWhilePinned < it2.memBytes+pinnedKeyMem {
			t.Fatalf("topKMem while pruning bound pinned = %d, want >= %d", memWhilePinned, it2.memBytes+pinnedKeyMem)
		}
		c.unpinTopKKey(pin)
		if got := c.topKMemAtomic.Load(); got != it2.memBytes+c.topKHeapCapMem {
			t.Fatalf("topKMem after unpin = %d, want %d", got, it2.memBytes+c.topKHeapCapMem)
		}
	})

	// 9. Int64 COUNT(*) fast path keeps table slices consistent on entry-growth failure.
	t.Run("int64_fastpath_syncout_preserves_table_slices_on_failure", func(t *testing.T) {
		plan := &radixGroupByPlan{
			shape:            radixShapeInt64,
			countStarOnly:    true,
			packHashMask:     true,
			keyOffset:        8,
			fixedBytes:       16,
			preAggFixedBytes: 24,
			preAggBit:        1,
		}
		// Build a 16-bucket table with tiny budget that allows counts growth but
		// rejects subsequent entI64 growth in ensureEntryBudget.
		tbl := &radixPartTable{
			plan:     plan,
			slotMeta: make([]uint16, 128),
			slots:    make([]uint32, 128),
			gen:      1,
			growAt:   100,
			counts:   make([]int64, 0, 16),
			entI64:   make([]radixEntryI64, 0, 16),
		}
		// Allow counts growth (16 -> 64 = +48*8 net, peak +64*8), then deny entI64 growth (64 * 16B).
		tbl.budgetBytes = tbl.memBytes() + 48*8 + 64*radixEntryI64Bytes - 1
		// Build 17 distinct 16B records so 17th insert triggers prepareInsertSlow.
		chunk := make([]byte, 17*16)
		for i := 0; i < 17; i++ {
			k := int64(i + 1)
			h := fmix64(uint64(k))
			binary.LittleEndian.PutUint64(chunk[i*16:i*16+8], packRadixHdr(h, 0))
			binary.LittleEndian.PutUint64(chunk[i*16+8:i*16+16], uint64(k))
		}
		err := tbl.consumeChunk(context.Background(), chunk)
		if !errors.Is(err, errRadixPartitionTooLarge) {
			t.Fatalf("consumeChunk err = %v, want errRadixPartitionTooLarge", err)
		}
		// syncOut must NOT have overwritten t.counts back to the old 16-cap slice!
		if cap(tbl.counts) < 64 {
			t.Fatalf("syncOut restored stale pre-growth counts slice: cap=%d, want >= 64", cap(tbl.counts))
		}
	})

	// 10. Autoreview 6552130632: streaming compare for huge losing string/bytes keys
	//     (>256B shared prefix), lazy pass1Heap seeding, stack-first >8 ORDER BY keys,
	//     and exact ValueApproxBytes (0 payload for fixed-width keys).
	t.Run("replay_streaming_wide_string_and_lazy_pass1_and_fixed_key_mem", func(t *testing.T) {
		orderBy := make([]compiledOrderBy, 10)
		for i := range orderBy {
			orderBy[i] = compiledOrderBy{desc: false, nullsLast: true}
		}
		cp := &CompiledPlan{
			opts:    QueryOptions{NullSemantics: NullSemanticsSQL},
			orderBy: orderBy,
		}
		prefix := strings.Repeat("A", 1024)
		cutStr := prefix + "M" + strings.Repeat("0", 512)
		loserStr := prefix + "Z" + strings.Repeat("9", 32<<10) // 33 KiB loser
		winnerStr := prefix + "B" + strings.Repeat("1", 512)   // 1537 B winner

		makeKeys := func(s string) []Value {
			ks := make([]Value, 10)
			ks[0] = StringValue(s)
			for i := 1; i < len(ks); i++ {
				ks[i] = Int64Value(int64(i))
			}
			return ks
		}
		seed := radixTopKItem{
			orderKeys: makeKeys(cutStr),
			row:       []Value{StringValue("seed")},
			partSeq:   0,
			entryIdx:  0,
		}
		seed.memBytes = tupleOwnedBytes(seed.orderKeys) + tupleOwnedBytes(seed.row)

		// 10a. All-losing spill with 33 KiB string key and 10 ORDER BY keys under
		//      a tight budget that CANNOT fit pass1Heap seeding OR the 33 KiB string
		//      must still succeed cleanly (lazy pass1Heap + streaming compare + 0-alloc stack).
		spillLoser := filepath.Join(t.TempDir(), "all_losers.spill")
		f, err := os.Create(spillLoser)
		if err != nil {
			t.Fatalf("create all_losers.spill: %v", err)
		}
		loserItem := radixTopKItem{
			orderKeys: makeKeys(loserStr),
			row:       []Value{StringValue("lose")},
			partSeq:   1,
			entryIdx:  0,
		}
		loserItem.memBytes = tupleOwnedBytes(loserItem.orderKeys) + tupleOwnedBytes(loserItem.row)
		if err := encodeRadixTopKItem(f, loserItem); err != nil {
			_ = f.Close()
			t.Fatalf("encode loser: %v", err)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("close all_losers.spill: %v", err)
		}
		// Verify fixed-width key header stores ValueApproxBytes(Int64) == valueElemSize.
		var rawBuf bytes.Buffer
		fixedItem := radixTopKItem{
			orderKeys: []Value{Int64Value(42)},
			row:       []Value{Int64Value(42)},
		}
		if err := encodeRadixTopKItem(&rawBuf, fixedItem); err != nil {
			t.Fatalf("encode fixedItem: %v", err)
		}
		rawBytes := rawBuf.Bytes()
		kMem := int64(binary.LittleEndian.Uint64(rawBytes[60+8 : 60+16]))
		if kMem != valueElemSize {
			t.Fatalf("fixed-width key header kMemBytes = %d, want %d", kMem, valueElemSize)
		}

		// 10c. Surviving spill record with 17 ORDER BY keys (growing the heap-backed
		//      key slice twice: stack[8] -> 16 -> 17) must release BOTH activeHTMem
		//      and memHolders cleanly back to 0, and Pass 2 must reserve rowMem
		//      independently of key-slot estimates even under scalar expression keys.
		orderBy17 := make([]compiledOrderBy, 17)
		keys17Win := make([]Value, 17)
		keys17Seed := make([]Value, 17)
		for i := range orderBy17 {
			orderBy17[i] = compiledOrderBy{desc: false, nullsLast: true}
			keys17Win[i] = Int64Value(int64(i + 1))
			keys17Seed[i] = Int64Value(int64(i + 100))
		}
		cp17 := &CompiledPlan{
			opts:    QueryOptions{NullSemantics: NullSemanticsSQL},
			orderBy: orderBy17,
		}
		spill17 := filepath.Join(t.TempDir(), "keys17.spill")
		f17, err := os.Create(spill17)
		if err != nil {
			t.Fatalf("create keys17.spill: %v", err)
		}
		it17 := radixTopKItem{
			orderKeys: keys17Win,
			row:       []Value{StringValue("row17")},
			partSeq:   1,
			entryIdx:  0,
			// Intentionally charge keys only once (as expression sort keys do)
			// so hdr.memBytes - tupleOwnedBytes(orderKeys) would have clamped <= 0.
			memBytes: int64(len(keys17Win))*valueElemSize + tupleOwnedBytes([]Value{StringValue("row17")}),
		}
		if err := encodeRadixTopKItem(f17, it17); err != nil {
			_ = f17.Close()
			t.Fatalf("encode it17: %v", err)
		}
		if err := f17.Close(); err != nil {
			t.Fatalf("close keys17.spill: %v", err)
		}
		seed17 := radixTopKItem{
			orderKeys: keys17Seed,
			row:       []Value{StringValue("seed17")},
			partSeq:   0,
			entryIdx:  0,
		}
		seed17.memBytes = int64(len(keys17Seed))*valueElemSize + tupleOwnedBytes(seed17.row)
		c17 := &radixPhase2Collector{
			cp:       cp17,
			mode:     radixOutTopK,
			keep:     1,
			topKHeap: []radixTopKItem{seed17},
			topKMem:  seed17.memBytes,
			maxMem:   seed17.memBytes + it17.memBytes + 4096,
		}
		c17.topKMemAtomic.Store(seed17.memBytes)
		if err := c17.replaySpilledTopKWinners(context.Background(), spill17, 0, 0); err != nil {
			t.Fatalf("replaySpilledTopKWinners 17 keys: %v", err)
		}
		if c17.activeHTMem.Load() != 0 || c17.memHolders.Load() != 0 {
			t.Fatalf("17-key replay leaked budget: activeHTMem=%d memHolders=%d", c17.activeHTMem.Load(), c17.memHolders.Load())
		}
		if len(c17.topKHeap) != 1 || c17.topKHeap[0].row[0].AsString() != "row17" {
			t.Fatalf("17-key replay unexpected heap: %+v", c17.topKHeap)
		}

		// 10d. Array-valued global Top-K bound must use pinned path under finite
		//      maxMem, charge radixTopKKeyPinStructBytes while pinned, detach the
		//      pin object when refs drop to 0, and refund pinBytes cleanly.
		arrKey := ArrayValue([]Value{Int64Value(1), StringValue(strings.Repeat("x", 512))})
		itArr := radixTopKItem{
			orderKeys: []Value{arrKey},
			row:       []Value{arrKey},
			partSeq:   0,
			entryIdx:  0,
		}
		itArr.memBytes = tupleOwnedBytes(itArr.orderKeys) + tupleOwnedBytes(itArr.row)
		cpArr := &CompiledPlan{
			opts:    QueryOptions{NullSemantics: NullSemanticsSQL},
			orderBy: []compiledOrderBy{{desc: false, nullsLast: true}},
		}
		cArr := &radixPhase2Collector{
			cp:     cpArr,
			mode:   radixOutTopK,
			keep:   1,
			maxMem: itArr.memBytes + radixTopKItemStructBytes*8 + radixTopKKeyPinStructBytes + 128,
		}
		cArr.mu.Lock()
		if err := cArr.pushGlobalTopKLocked(itArr); err != nil {
			cArr.mu.Unlock()
			t.Fatalf("push itArr: %v", err)
		}
		cArr.mu.Unlock()
		if cArr.globalBound.Load() != nil {
			t.Fatalf("expected array globalBound nil under finite maxMem")
		}
		baseTopKMem := cArr.topKMemAtomic.Load()
		gbArr, pinArr := cArr.pinGlobalBound()
		if gbArr == nil || pinArr == nil {
			t.Fatalf("expected pinned array globalBound, got (%v, %v)", gbArr, pinArr)
		}
		if got := cArr.topKMemAtomic.Load(); got != baseTopKMem+radixTopKKeyPinStructBytes {
			t.Fatalf("topKMem while array bound pinned = %d, want %d", got, baseTopKMem+radixTopKKeyPinStructBytes)
		}
		cArr.unpinTopKKey(pinArr)
		if got := cArr.topKMemAtomic.Load(); got != baseTopKMem {
			t.Fatalf("topKMem after unpin = %d, want %d", got, baseTopKMem)
		}
		if cArr.topKHeap[0].keyPin != nil {
			t.Fatalf("expected keyPin detached from topKHeap[0] after refs reached 0")
		}

		// 10e. Autoreview 6552680198 regressions:
		//      (1) Unseeded Pass-1 selection merges against live c.topKHeap before Pass 2
		//          so an early wide row beaten by a later narrow winner is never materialized.
		//      (2) Oversized key equal to cutoff / beaten by a later narrow winner uses
		//          on-disk streaming comparison instead of aborting Pass 1 prematurely.
		//      (3) Malformed oversized string length in spill stream fails with io.ErrUnexpectedEOF
		//          before allocating.
		cp2 := &CompiledPlan{
			opts:    QueryOptions{NullSemantics: NullSemanticsSQL},
			orderBy: []compiledOrderBy{{desc: false, nullsLast: true}},
		}
		// (1) Unseeded merge: K=2, global heap holds [10, 50], budget cannot fit O(K) global
		//     snapshot + 2 pins OR the 32 KiB early wide row (key=30), while later narrow winner
		//     (key=20) beats key=30 so exact merged top-2 is [10, 20].
		gBest := radixTopKItem{
			orderKeys: []Value{Int64Value(10)},
			row:       []Value{Int64Value(10)},
			partSeq:   0,
			entryIdx:  0,
		}
		gBest.memBytes = tupleOwnedBytes(gBest.orderKeys) + tupleOwnedBytes(gBest.row)
		gWorst := radixTopKItem{
			orderKeys: []Value{Int64Value(50)},
			row:       []Value{Int64Value(50)},
			partSeq:   0,
			entryIdx:  1,
		}
		gWorst.memBytes = tupleOwnedBytes(gWorst.orderKeys) + tupleOwnedBytes(gWorst.row)
		earlyWide := radixTopKItem{
			orderKeys: []Value{Int64Value(30)},
			row:       []Value{StringValue(strings.Repeat("W", 32<<10))},
			partSeq:   1,
			entryIdx:  0,
		}
		earlyWide.memBytes = tupleOwnedBytes(earlyWide.orderKeys) + tupleOwnedBytes(earlyWide.row)
		laterNarrow := radixTopKItem{
			orderKeys: []Value{Int64Value(20)},
			row:       []Value{Int64Value(20)},
			partSeq:   1,
			entryIdx:  1,
		}
		laterNarrow.memBytes = tupleOwnedBytes(laterNarrow.orderKeys) + tupleOwnedBytes(laterNarrow.row)

		spillUnseeded := filepath.Join(t.TempDir(), "unseeded_merge.spill")
		fu, err := os.Create(spillUnseeded)
		if err != nil {
			t.Fatalf("create unseeded_merge.spill: %v", err)
		}
		if err := encodeRadixTopKItem(fu, earlyWide); err != nil {
			_ = fu.Close()
			t.Fatalf("encode earlyWide: %v", err)
		}
		if err := encodeRadixTopKItem(fu, laterNarrow); err != nil {
			_ = fu.Close()
			t.Fatalf("encode laterNarrow: %v", err)
		}
		if err := fu.Close(); err != nil {
			t.Fatalf("close unseeded_merge.spill: %v", err)
		}
		cUnseeded := &radixPhase2Collector{
			cp:       cp2,
			mode:     radixOutTopK,
			keep:     2,
			topKHeap: []radixTopKItem{gWorst, gBest}, // max-heap root is gWorst(50)
			topKMem:  gBest.memBytes + gWorst.memBytes,
			// Well below 32 KiB earlyWide row, enough for Pass 1 keys + narrow winner.
			maxMem: gBest.memBytes + gWorst.memBytes + 4096,
		}
		cUnseeded.topKMemAtomic.Store(cUnseeded.topKMem)
		if err := cUnseeded.replaySpilledTopKWinners(context.Background(), spillUnseeded, 0, 0); err != nil {
			t.Fatalf("replaySpilledTopKWinners unseeded early-wide/later-narrow: %v", err)
		}
		if len(cUnseeded.topKHeap) != 2 || cUnseeded.topKHeap[0].orderKeys[0].I64 != 20 {
			t.Fatalf("unseeded merge unexpected heap root=%+v", cUnseeded.topKHeap)
		}

		// (2) Wide key equal to cutoff (tie broken by partSeq, or beaten by later smaller winner)
		//     must NOT abort Pass 1 with ErrMemoryLimitExceeded.
		wideCut := strings.Repeat("M", 16<<10)
		seedWide := radixTopKItem{
			orderKeys: []Value{StringValue(wideCut)},
			row:       []Value{StringValue("seed")},
			partSeq:   10,
			entryIdx:  0,
		}
		seedWide.memBytes = tupleOwnedBytes(seedWide.orderKeys) + tupleOwnedBytes(seedWide.row)
		candWideBetter := radixTopKItem{
			orderKeys: []Value{StringValue(wideCut)},
			row:       []Value{StringValue("wide_early")},
			partSeq:   5, // ties key, beats partSeq=10, but key > budget slack!
			entryIdx:  0,
		}
		candWideBetter.memBytes = tupleOwnedBytes(candWideBetter.orderKeys) + tupleOwnedBytes(candWideBetter.row)
		candSmallBest := radixTopKItem{
			orderKeys: []Value{StringValue("A")},
			row:       []Value{StringValue("small_best")},
			partSeq:   20,
			entryIdx:  0,
		}
		candSmallBest.memBytes = tupleOwnedBytes(candSmallBest.orderKeys) + tupleOwnedBytes(candSmallBest.row)

		spillWideKey := filepath.Join(t.TempDir(), "wide_key_evicted.spill")
		fw, err := os.Create(spillWideKey)
		if err != nil {
			t.Fatalf("create wide_key_evicted.spill: %v", err)
		}
		if err := encodeRadixTopKItem(fw, candWideBetter); err != nil {
			_ = fw.Close()
			t.Fatalf("encode candWideBetter: %v", err)
		}
		if err := encodeRadixTopKItem(fw, candSmallBest); err != nil {
			_ = fw.Close()
			t.Fatalf("encode candSmallBest: %v", err)
		}
		if err := fw.Close(); err != nil {
			t.Fatalf("close wide_key_evicted.spill: %v", err)
		}
		cWide := &radixPhase2Collector{
			cp:       cp2,
			mode:     radixOutTopK,
			keep:     1,
			topKHeap: []radixTopKItem{seedWide},
			topKMem:  seedWide.memBytes,
			// Cannot fit a second 16 KiB key in RAM, only enough for small_best.
			maxMem: seedWide.memBytes + 2048,
		}
		cWide.topKMemAtomic.Store(cWide.topKMem)
		if err := cWide.replaySpilledTopKWinners(context.Background(), spillWideKey, 0, 0); err != nil {
			t.Fatalf("replaySpilledTopKWinners wide key beaten by later small winner: %v", err)
		}
		if len(cWide.topKHeap) != 1 || cWide.topKHeap[0].row[0].AsString() != "small_best" {
			t.Fatalf("wide key replay unexpected winner: %+v", cWide.topKHeap)
		}

		// (3) Bounded spill value decoder rejects malformed oversized string length before allocation.
		var badBuf bytes.Buffer
		badBuf.WriteByte(byte(KindString))
		var badLen [4]byte
		binary.LittleEndian.PutUint32(badLen[:], 1<<30) // 1 GiB claim in 5-byte stream
		badBuf.Write(badLen[:])
		badBudget := spillDecodeBudget{remEnc: int64(badBuf.Len()), remMem: 64}
		if _, err := decodeRadixSpillValueBounded(&badBuf, &badBudget); !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("decodeRadixSpillValueBounded oversized length = %v, want io.ErrUnexpectedEOF", err)
		}

		// Budget only allows seed + pin struct slack (24B): cannot allocate
		// pass1Heap (64B+), 10-key slice (320B), OR loserStr (33 KiB).
		cLoser := &radixPhase2Collector{
			cp:       cp,
			mode:     radixOutTopK,
			keep:     1,
			topKHeap: []radixTopKItem{seed},
			topKMem:  seed.memBytes,
			maxMem:   seed.memBytes + radixTopKKeyPinStructBytes,
		}
		cLoser.topKMemAtomic.Store(seed.memBytes)
		if err := cLoser.replaySpilledTopKWinners(context.Background(), spillLoser, 0, 0); err != nil {
			t.Fatalf("replaySpilledTopKWinners all-losing wide string under tiny budget: %v", err)
		}
		if len(cLoser.topKHeap) != 1 || cLoser.topKHeap[0].row[0].AsString() != "seed" {
			t.Fatalf("unexpected all-loser heap: %+v", cLoser.topKHeap)
		}

		// 10b. Mixed loser (33 KiB) + winner (shared 1024B prefix > 256B stack buf):
		//      budget < 33 KiB still rejects loser without allocating it and losslessly
		//      reconstructs the winning string from cutBytes[:off] + stream remainder.
		spillMixed := filepath.Join(t.TempDir(), "mixed_wide.spill")
		f2, err := os.Create(spillMixed)
		if err != nil {
			t.Fatalf("create mixed_wide.spill: %v", err)
		}
		winItem := radixTopKItem{
			orderKeys: makeKeys(winnerStr),
			row:       []Value{StringValue("win")},
			partSeq:   2,
			entryIdx:  0,
		}
		winItem.memBytes = tupleOwnedBytes(winItem.orderKeys) + tupleOwnedBytes(winItem.row)
		if err := encodeRadixTopKItem(f2, loserItem); err != nil {
			_ = f2.Close()
			t.Fatalf("encode loser in mixed: %v", err)
		}
		if err := encodeRadixTopKItem(f2, winItem); err != nil {
			_ = f2.Close()
			t.Fatalf("encode winner in mixed: %v", err)
		}
		if err := f2.Close(); err != nil {
			t.Fatalf("close mixed_wide.spill: %v", err)
		}
		cMixed := &radixPhase2Collector{
			cp:       cp,
			mode:     radixOutTopK,
			keep:     1,
			topKHeap: []radixTopKItem{seed},
			topKMem:  seed.memBytes,
			maxMem:   seed.memBytes + winItem.memBytes + 8192, // well below 33 KiB loser
		}
		cMixed.topKMemAtomic.Store(seed.memBytes)
		if err := cMixed.replaySpilledTopKWinners(context.Background(), spillMixed, 0, 0); err != nil {
			t.Fatalf("replaySpilledTopKWinners mixed wide string: %v", err)
		}
		if len(cMixed.topKHeap) != 1 || cMixed.topKHeap[0].row[0].AsString() != "win" || cMixed.topKHeap[0].orderKeys[0].AsString() != winnerStr {
			t.Fatalf("mixed wide string winner mismatch: got row=%v keyLen=%d want keyLen=%d",
				cMixed.topKHeap[0].row, len(cMixed.topKHeap[0].orderKeys[0].Bytes), len(winnerStr))
		}

		// 10c. Codex P1 regression: array ORDER BY key whose Pass-1 reservation fails
		//      must preserve an undecided comparison state instead of falling through
		//      to trailing keys / partSeq tie-breakers as if equal to the cutoff.
		arrCP := &CompiledPlan{
			orderBy: []compiledOrderBy{
				{expr: &CompiledExpr{kind: ExprFieldRef, slotIdx: 0}, desc: false},
			},
		}
		makeArrKey := func(prefix string, payloadLen int) Value {
			return ArrayValue([]Value{StringValue(prefix + strings.Repeat("m", payloadLen))})
		}
		seedArr0 := radixTopKItem{
			orderKeys: []Value{makeArrKey("b0", 1024)},
			row:       []Value{StringValue("seed_arr_0")},
			partSeq:   0,
			entryIdx:  0,
		}
		seedArr0.memBytes = tupleOwnedBytes(seedArr0.orderKeys) + tupleOwnedBytes(seedArr0.row)
		seedArr1 := radixTopKItem{
			orderKeys: []Value{makeArrKey("c0", 1024)},
			row:       []Value{StringValue("seed_arr_1")},
			partSeq:   1,
			entryIdx:  0,
		}
		seedArr1.memBytes = tupleOwnedBytes(seedArr1.orderKeys) + tupleOwnedBytes(seedArr1.row)
		// Two spilled candidates fill pass1Heap (keep=2) and consume Pass-1 key memory.
		candArr1 := radixTopKItem{
			orderKeys: []Value{makeArrKey("a2", 1024)},
			row:       []Value{StringValue("cand_arr_1")},
			partSeq:   2,
			entryIdx:  0,
		}
		candArr1.memBytes = tupleOwnedBytes(candArr1.orderKeys) + tupleOwnedBytes(candArr1.row)
		candArr2 := radixTopKItem{
			orderKeys: []Value{makeArrKey("a1", 1024)},
			row:       []Value{StringValue("cand_arr_2")},
			partSeq:   3,
			entryIdx:  0,
		}
		candArr2.memBytes = tupleOwnedBytes(candArr2.orderKeys) + tupleOwnedBytes(candArr2.row)
		// Better ascending key ("a0" < "a1" < "a2"), LARGER partSeq (5 > 2) so
		// erroneously treating the skipped array key as cmpState==0 would discard it!
		winArr := radixTopKItem{
			orderKeys: []Value{makeArrKey("a0", 1024)},
			row:       []Value{StringValue("win_arr")},
			partSeq:   5,
			entryIdx:  0,
		}
		winArr.memBytes = tupleOwnedBytes(winArr.orderKeys) + tupleOwnedBytes(winArr.row)
		spillArrP1 := filepath.Join(t.TempDir(), "arr_undecided.spill")
		fa, err := os.Create(spillArrP1)
		if err != nil {
			t.Fatalf("create arr_undecided.spill: %v", err)
		}
		for _, it := range []radixTopKItem{candArr1, candArr2, winArr} {
			if err := encodeRadixTopKItem(fa, it); err != nil {
				_ = fa.Close()
				t.Fatalf("encode %v: %v", it.row, err)
			}
		}
		if err := fa.Close(); err != nil {
			t.Fatalf("close arr_undecided.spill: %v", err)
		}
		// Budget fits topKHeap (seedArr0+seedArr1) + two array keys (candArr1+candArr2)
		// plus Pass-1 heap metadata, but NOT a third simultaneous array key: winArr
		// hits keysOnDisk=true during Pass 1, preserves undecided comparison state,
		// demotes candArr2 to compare on-disk within budget, and wins into top-2!
		seedPairMem := seedArr0.memBytes + seedArr1.memBytes
		cArrP1 := &radixPhase2Collector{
			cp:       arrCP,
			mode:     radixOutTopK,
			keep:     2,
			topKHeap: []radixTopKItem{seedArr1, seedArr0}, // max-heap: worst (c0) at root
			topKMem:  seedPairMem,
			maxMem:   seedPairMem + candArr1.memBytes + candArr2.memBytes + 768,
		}
		cArrP1.topKMemAtomic.Store(seedPairMem)
		if err := cArrP1.replaySpilledTopKWinners(context.Background(), spillArrP1, 0, 0); err != nil {
			t.Fatalf("replaySpilledTopKWinners array undecided compare: %v", err)
		}
		var gotRows []string
		for _, it := range cArrP1.topKHeap {
			gotRows = append(gotRows, it.row[0].AsString())
		}
		sort.Strings(gotRows)
		if len(gotRows) != 2 || gotRows[0] != "cand_arr_2" || gotRows[1] != "win_arr" {
			t.Fatalf("array undecided compare wrong top-2: got %v, want [cand_arr_2 win_arr]", gotRows)
		}
		if peak := cArrP1.peakMem.Load(); peak > cArrP1.maxMem {
			t.Fatalf("array undecided compare peakMem=%d exceeded maxMem=%d", peak, cArrP1.maxMem)
		}

		// 10d. Codex P2 regression: oversized array ORDER BY key that cannot fit in
		//      shared maxMem MUST fail closed with ErrMemoryLimitExceeded during
		//      on-disk comparison rather than decoding outside activeHTMem.
		hugeArr := radixTopKItem{
			orderKeys: []Value{makeArrKey("a", 32<<10)},
			row:       []Value{StringValue("huge_arr")},
			partSeq:   1,
			entryIdx:  0,
		}
		hugeArr.memBytes = tupleOwnedBytes(hugeArr.orderKeys) + tupleOwnedBytes(hugeArr.row)
		spillArrP2 := filepath.Join(t.TempDir(), "arr_oversize.spill")
		fa2, err := os.Create(spillArrP2)
		if err != nil {
			t.Fatalf("create arr_oversize.spill: %v", err)
		}
		if err := encodeRadixTopKItem(fa2, hugeArr); err != nil {
			_ = fa2.Close()
			t.Fatalf("encode hugeArr: %v", err)
		}
		if err := fa2.Close(); err != nil {
			t.Fatalf("close arr_oversize.spill: %v", err)
		}
		cArrP2 := &radixPhase2Collector{
			cp:       arrCP,
			mode:     radixOutTopK,
			keep:     1,
			topKHeap: []radixTopKItem{seedArr0},
			topKMem:  seedArr0.memBytes,
			maxMem:   seedArr0.memBytes + 4096, // well below 32 KiB hugeArr key
		}
		cArrP2.topKMemAtomic.Store(seedArr0.memBytes)
		if err := cArrP2.replaySpilledTopKWinners(context.Background(), spillArrP2, 0, 0); !errors.Is(err, ErrMemoryLimitExceeded) {
			t.Fatalf("oversized array on-disk compare err=%v, want ErrMemoryLimitExceeded", err)
		}
		if peak := cArrP2.peakMem.Load(); peak > cArrP2.maxMem {
			t.Fatalf("oversized array on-disk compare peakMem=%d exceeded maxMem=%d", peak, cArrP2.maxMem)
		}
		if leaked := cArrP2.activeHTMem.Load(); leaked != 0 {
			t.Fatalf("oversized array on-disk compare leaked activeHTMem=%d", leaked)
		}

		// 10e. Pass-1 heap-growth retry with disk-backed keys: with LIMIT 1, an early
		//      wide-key candidate whose decoded keys fit but leave no room for the
		//      pass1Heap slot must demote its keys to keysOnDisk and retry the slot
		//      reservation so a later narrow winner can still win without OOM.
		wideSlotCP := &CompiledPlan{
			orderBy: []compiledOrderBy{
				{expr: &CompiledExpr{kind: ExprFieldRef, slotIdx: 0}, desc: false},
			},
		}
		earlyWideSlot := radixTopKItem{
			orderKeys: []Value{StringValue("m" + strings.Repeat("w", 2048))},
			row:       []Value{StringValue("early_wide")},
			partSeq:   1,
			entryIdx:  0,
		}
		earlyWideSlot.memBytes = tupleOwnedBytes(earlyWideSlot.orderKeys) + tupleOwnedBytes(earlyWideSlot.row)
		lateNarrowSlot := radixTopKItem{
			orderKeys: []Value{StringValue("a")},
			row:       []Value{StringValue("late_narrow")},
			partSeq:   2,
			entryIdx:  0,
		}
		lateNarrowSlot.memBytes = tupleOwnedBytes(lateNarrowSlot.orderKeys) + tupleOwnedBytes(lateNarrowSlot.row)
		spillSlot := filepath.Join(t.TempDir(), "pass1_slot_retry.spill")
		fsSlot, err := os.Create(spillSlot)
		if err != nil {
			t.Fatalf("create pass1_slot_retry.spill: %v", err)
		}
		if err := encodeRadixTopKItem(fsSlot, earlyWideSlot); err != nil {
			_ = fsSlot.Close()
			t.Fatalf("encode earlyWideSlot: %v", err)
		}
		if err := encodeRadixTopKItem(fsSlot, lateNarrowSlot); err != nil {
			_ = fsSlot.Close()
			t.Fatalf("encode lateNarrowSlot: %v", err)
		}
		if err := fsSlot.Close(); err != nil {
			t.Fatalf("close pass1_slot_retry.spill: %v", err)
		}
		// Budget fits earlyWideSlot's decoded keys (~2112 B) alone, NOT earlyWideSlot's keys
		// + pass1Heap slot (~96 B) simultaneously -> forces demotion to keysOnDisk
		// on ensurePass1HeapCap retry, then lateNarrowSlot wins and fits cleanly.
		earlyKeyMem := tupleOwnedBytes(earlyWideSlot.orderKeys)
		cSlot := &radixPhase2Collector{
			cp:     wideSlotCP,
			mode:   radixOutTopK,
			keep:   1,
			maxMem: earlyKeyMem + 32,
		}
		if err := cSlot.replaySpilledTopKWinners(context.Background(), spillSlot, 0, 0); err != nil {
			t.Fatalf("replaySpilledTopKWinners pass1 slot retry with disk-backed keys: %v", err)
		}
		if len(cSlot.topKHeap) != 1 || cSlot.topKHeap[0].row[0].AsString() != "late_narrow" {
			t.Fatalf("pass1 slot retry wrong winner: got %+v, want late_narrow", cSlot.topKHeap)
		}
		if peak := cSlot.peakMem.Load(); peak > cSlot.maxMem {
			t.Fatalf("pass1 slot retry peakMem=%d exceeded maxMem=%d", peak, cSlot.maxMem)
		}

		// 10f. Pass-2 displaced-row reclaim: with a full heap holding a wide outgoing
		//      row and a tight budget that cannot hold outgoing + incoming rows
		//      simultaneously, replay must reclaim the displaced outgoing row before
		//      charging and decoding the incoming winner (while staying <= maxMem).
		outgoingWide := radixTopKItem{
			orderKeys: []Value{StringValue("z")},
			row:       []Value{StringValue("out_" + strings.Repeat("o", 4096))},
			partSeq:   0,
			entryIdx:  0,
		}
		outgoingWide.memBytes = tupleOwnedBytes(outgoingWide.orderKeys) + tupleOwnedBytes(outgoingWide.row)
		incomingWide := radixTopKItem{
			orderKeys: []Value{StringValue("a")},
			row:       []Value{StringValue("in__" + strings.Repeat("i", 4096))},
			partSeq:   1,
			entryIdx:  0,
		}
		incomingWide.memBytes = tupleOwnedBytes(incomingWide.orderKeys) + tupleOwnedBytes(incomingWide.row)
		spillReclaim := filepath.Join(t.TempDir(), "pass2_reclaim_row.spill")
		frReclaim, err := os.Create(spillReclaim)
		if err != nil {
			t.Fatalf("create pass2_reclaim_row.spill: %v", err)
		}
		if err := encodeRadixTopKItem(frReclaim, incomingWide); err != nil {
			_ = frReclaim.Close()
			t.Fatalf("encode incomingWide: %v", err)
		}
		if err := frReclaim.Close(); err != nil {
			t.Fatalf("close pass2_reclaim_row.spill: %v", err)
		}
		// Budget fits outgoingWide + incomingWide's small key + pass1 slot metadata,
		// but CANNOT fit outgoingWide.row (4 KiB) + incomingWide.row (4 KiB) together.
		cReclaim := &radixPhase2Collector{
			cp:       wideSlotCP,
			mode:     radixOutTopK,
			keep:     1,
			topKHeap: []radixTopKItem{outgoingWide},
			topKMem:  outgoingWide.memBytes,
			maxMem:   outgoingWide.memBytes + 1024,
		}
		cReclaim.topKMemAtomic.Store(outgoingWide.memBytes)
		if err := cReclaim.replaySpilledTopKWinners(context.Background(), spillReclaim, 0, 0); err != nil {
			t.Fatalf("replaySpilledTopKWinners reclaim displaced outgoing row: %v", err)
		}
		if len(cReclaim.topKHeap) != 1 || cReclaim.topKHeap[0].row[0].AsString() != incomingWide.row[0].AsString() {
			t.Fatalf("pass2 reclaim wrong winner: got %+v", cReclaim.topKHeap)
		}
		if peak := cReclaim.peakMem.Load(); peak > cReclaim.maxMem {
			t.Fatalf("pass2 reclaim peakMem=%d exceeded maxMem=%d", peak, cReclaim.maxMem)
		}
		if leaked := cReclaim.activeHTMem.Load(); leaked != 0 {
			t.Fatalf("pass2 reclaim leaked activeHTMem=%d", leaked)
		}

		// 10g. Codex P2 regression: Pass-2 displaced winner reclaim before decoding
		//      wide replacement ORDER BY keys (either wide-key winner fits alone,
		//      not both simultaneously).
		outgoingWideKey := radixTopKItem{
			orderKeys: []Value{StringValue("z" + strings.Repeat("o", 4096))},
			row:       []Value{StringValue("out_wide_key")},
			partSeq:   0,
			entryIdx:  0,
		}
		outgoingWideKey.memBytes = tupleOwnedBytes(outgoingWideKey.orderKeys) + tupleOwnedBytes(outgoingWideKey.row)
		incomingWideKey := radixTopKItem{
			orderKeys: []Value{StringValue("a" + strings.Repeat("i", 4096))},
			row:       []Value{StringValue("in_wide_key")},
			partSeq:   1,
			entryIdx:  0,
		}
		incomingWideKey.memBytes = tupleOwnedBytes(incomingWideKey.orderKeys) + tupleOwnedBytes(incomingWideKey.row)
		spillReclaimKey := filepath.Join(t.TempDir(), "pass2_reclaim_key.spill")
		fk, err := os.Create(spillReclaimKey)
		if err != nil {
			t.Fatalf("create pass2_reclaim_key.spill: %v", err)
		}
		if err := encodeRadixTopKItem(fk, incomingWideKey); err != nil {
			_ = fk.Close()
			t.Fatalf("encode incomingWideKey: %v", err)
		}
		if err := fk.Close(); err != nil {
			t.Fatalf("close pass2_reclaim_key.spill: %v", err)
		}
		// Budget fits outgoingWideKey + pass1 slot metadata (~1 KiB), NOT both 4 KiB keys together.
		cReclaimKey := &radixPhase2Collector{
			cp:       wideSlotCP,
			mode:     radixOutTopK,
			keep:     1,
			topKHeap: []radixTopKItem{outgoingWideKey},
			topKMem:  outgoingWideKey.memBytes,
			maxMem:   outgoingWideKey.memBytes + 1024,
		}
		cReclaimKey.topKMemAtomic.Store(outgoingWideKey.memBytes)
		if err := cReclaimKey.replaySpilledTopKWinners(context.Background(), spillReclaimKey, 0, 0); err != nil {
			t.Fatalf("replaySpilledTopKWinners reclaim displaced winner before wide replacement key: %v", err)
		}
		if len(cReclaimKey.topKHeap) != 1 || cReclaimKey.topKHeap[0].row[0].AsString() != "in_wide_key" {
			t.Fatalf("pass2 wide-key reclaim wrong winner: got %+v", cReclaimKey.topKHeap)
		}
		if peak := cReclaimKey.peakMem.Load(); peak > cReclaimKey.maxMem {
			t.Fatalf("pass2 wide-key reclaim peakMem=%d exceeded maxMem=%d", peak, cReclaimKey.maxMem)
		}
		if leaked := cReclaimKey.activeHTMem.Load(); leaked != 0 {
			t.Fatalf("pass2 wide-key reclaim leaked activeHTMem=%d", leaked)
		}

		// 10h. Codex P2 & treedb-autoreview regression: reclaim ALL resident rows
		//      proven to lose by the merged Top-K cutoff before Pass 2 materializes
		//      a wide first winner (rank 0, 16 KiB) followed by a small second winner
		//      (rank 1) when resident heap holds rank 50 (16 KiB) and rank 100 (small)
		//      under a 24 KiB budget.
		resWide := radixTopKItem{
			orderKeys: []Value{Int64Value(50)},
			row:       []Value{StringValue("res50_" + strings.Repeat("r", 16<<10))},
			partSeq:   0,
			entryIdx:  0,
		}
		resWide.memBytes = tupleOwnedBytes(resWide.orderKeys) + tupleOwnedBytes(resWide.row)
		resSmall := radixTopKItem{
			orderKeys: []Value{Int64Value(100)},
			row:       []Value{StringValue("res100_small")},
			partSeq:   0,
			entryIdx:  1,
		}
		resSmall.memBytes = tupleOwnedBytes(resSmall.orderKeys) + tupleOwnedBytes(resSmall.row)
		spillWide0 := radixTopKItem{
			orderKeys: []Value{Int64Value(0)},
			row:       []Value{StringValue("sp0_" + strings.Repeat("w", 16<<10))},
			partSeq:   1,
			entryIdx:  0,
		}
		spillWide0.memBytes = tupleOwnedBytes(spillWide0.orderKeys) + tupleOwnedBytes(spillWide0.row)
		spillSmall1 := radixTopKItem{
			orderKeys: []Value{Int64Value(1)},
			row:       []Value{StringValue("sp1_small")},
			partSeq:   1,
			entryIdx:  1,
		}
		spillSmall1.memBytes = tupleOwnedBytes(spillSmall1.orderKeys) + tupleOwnedBytes(spillSmall1.row)

		spillPreEvict := filepath.Join(t.TempDir(), "pass2_preevict_proven_losers.spill")
		fpe, err := os.Create(spillPreEvict)
		if err != nil {
			t.Fatalf("create pass2_preevict_proven_losers.spill: %v", err)
		}
		if err := encodeRadixTopKItem(fpe, spillWide0); err != nil {
			_ = fpe.Close()
			t.Fatalf("encode spillWide0: %v", err)
		}
		if err := encodeRadixTopKItem(fpe, spillSmall1); err != nil {
			_ = fpe.Close()
			t.Fatalf("encode spillSmall1: %v", err)
		}
		if err := fpe.Close(); err != nil {
			t.Fatalf("close pass2_preevict_proven_losers.spill: %v", err)
		}
		// Max-heap root must be the worst resident item (rank 100) at index 0.
		initTopKMem := resWide.memBytes + resSmall.memBytes
		cPreEvict := &radixPhase2Collector{
			cp:       wideSlotCP,
			mode:     radixOutTopK,
			keep:     2,
			topKHeap: []radixTopKItem{resSmall, resWide},
			topKMem:  initTopKMem,
			maxMem:   24 << 10,
		}
		cPreEvict.topKMemAtomic.Store(initTopKMem)
		if err := cPreEvict.replaySpilledTopKWinners(context.Background(), spillPreEvict, 0, 0); err != nil {
			t.Fatalf("replaySpilledTopKWinners pre-evict proven losers: %v", err)
		}
		if len(cPreEvict.topKHeap) != 2 {
			t.Fatalf("pre-evict len(topKHeap) = %d, want 2", len(cPreEvict.topKHeap))
		}
		gotRanks := []int64{cPreEvict.topKHeap[0].orderKeys[0].I64, cPreEvict.topKHeap[1].orderKeys[0].I64}
		if !((gotRanks[0] == 1 && gotRanks[1] == 0) || (gotRanks[0] == 0 && gotRanks[1] == 1)) {
			t.Fatalf("pre-evict wrong winners: got ranks=%v, want {0, 1}", gotRanks)
		}
		if peak := cPreEvict.peakMem.Load(); peak > cPreEvict.maxMem {
			t.Fatalf("pre-evict peakMem=%d exceeded maxMem=%d", peak, cPreEvict.maxMem)
		}
		if leaked := cPreEvict.activeHTMem.Load(); leaked != 0 {
			t.Fatalf("pre-evict leaked activeHTMem=%d", leaked)
		}
	})
}

func TestAcquireRadixPartTableWithSharedBudget_PooledResetBudgetAndCapacity(t *testing.T) {
	flatPlan := &radixGroupByPlan{
		shape:         radixShapeInt64,
		countStarOnly: true,
		packHashMask:  true,
		keyOffset:     8,
		fixedBytes:    16,
	}

	// 1. Incompatible non-flat pooled table (retaining only scratch/chunkRefs
	//    after flat cleanup) must NOT allocate replacement buckets before
	//    reserving from shared budget; when shared.maxMem < 16*radixFlatI64SlotBytes
	//    (256 B), acquire fails closed with errRadixSharedBudgetDenied and leaves
	//    shared.activeHTMem == 0 and peakMem == 0.
	t.Run("incompatible_pooled_table_reserves_before_allocating", func(t *testing.T) {
		nonFlat := &radixPartTable{
			slotMeta:     make([]uint16, 64),
			slots:        make([]uint32, 64),
			wordsScratch: make([]uint64, 16), // 128 B retained scratch
		}
		radixPartTablePool.Put(nonFlat)
		shared := &radixPhase2Collector{maxMem: 16*radixFlatI64SlotBytes - 1}
		tbl, err := acquireRadixPartTableWithSharedBudget(flatPlan, 1, 16, 0, 4096, NullSemanticsSQL, false, false, false, shared)
		if !errors.Is(err, errRadixSharedBudgetDenied) || tbl != nil {
			if tbl != nil {
				releaseRadixPartTable(tbl)
			}
			t.Fatalf("incompatible pooled table under tight shared cap: tbl=%v err=%v, want (nil, errRadixSharedBudgetDenied)", tbl != nil, err)
		}
		if got := shared.activeHTMem.Load(); got != 0 {
			t.Fatalf("shared.activeHTMem leaked=%d, want 0", got)
		}
		if got := shared.peakMem.Load(); got != 0 {
			t.Fatalf("shared.peakMem=%d, want 0", got)
		}
	})

	// 2. Already-reserved 64-slot pooled flat table (1024 B) with a 4096 B
	//    per-table budget and estRows=32 must keep all 64 slots usable under a
	//    1024 B shared budget instead of shrinking to 32 slots and failing
	//    growFlatI64 on the 20th distinct key.
	t.Run("keeps_already_reserved_flat_capacity_usable", func(t *testing.T) {
		pooled := &radixPartTable{
			flatI64: make([]radixFlatI64Slot, 64),
		}
		radixPartTablePool.Put(pooled)
		const flat64Bytes = int64(64) * radixFlatI64SlotBytes
		shared := &radixPhase2Collector{maxMem: flat64Bytes}
		tbl, err := acquireRadixPartTableWithSharedBudget(flatPlan, 1, 32, 0, 4096, NullSemanticsSQL, false, false, false, shared)
		if err != nil {
			t.Fatalf("acquireRadixPartTableWithSharedBudget(64-slot pooled): %v", err)
		}
		defer releaseRadixPartTable(tbl)
		if len(tbl.flatI64) != 64 {
			t.Fatalf("len(tbl.flatI64) = %d, want 64 (already-reserved slots must remain usable)", len(tbl.flatI64))
		}
		if got := shared.activeHTMem.Load(); got != flat64Bytes {
			t.Fatalf("shared.activeHTMem = %d, want %d", got, flat64Bytes)
		}
		// Build one 8-byte-aligned raw int64 block with 32 distinct keys so
		// decodeChunkWords uses zero-copy words (0 wordsScratch allocation).
		words := make([]uint64, 33)
		words[0] = (uint64(radixRawI64BlockFlag) << 56) | 32
		for i := 1; i <= 32; i++ {
			words[i] = uint64(i)
		}
		chunk := unsafe.Slice((*byte)(unsafe.Pointer(unsafe.SliceData(words))), len(words)*8)
		if err := tbl.consumeChunkInt64Flat(context.Background(), chunk); err != nil {
			t.Fatalf("consumeChunkInt64Flat(32 distinct keys) failed unexpectedly (premature grow?): %v", err)
		}
		if tbl.count != 32 {
			t.Fatalf("tbl.count = %d, want 32", tbl.count)
		}
		if len(tbl.flatI64) != 64 {
			t.Fatalf("tbl.flatI64 grew unexpectedly to %d", len(tbl.flatI64))
		}
		if peak := shared.peakMem.Load(); peak > flat64Bytes {
			t.Fatalf("shared.peakMem=%d exceeded flat64Bytes=%d", peak, flat64Bytes)
		}
	})

	// 3. Kind-rank short-circuit without payload decode: under SQL DESC order,
	//    a wide spilled Object key sorts ahead of a wide incumbent String key
	//    purely by type rank even when both payloads cannot fit in RAM together.
	t.Run("spilled_object_beats_incumbent_string_by_kind_rank_without_decode", func(t *testing.T) {
		descCP := &CompiledPlan{
			orderBy: []compiledOrderBy{{desc: true}},
			opts:    QueryOptions{NullSemantics: NullSemanticsSQL},
		}
		incStr := radixTopKItem{
			orderKeys: []Value{StringValue(strings.Repeat("s", 4096))},
			row:       []Value{StringValue("incumbent_str")},
			partSeq:   0,
			entryIdx:  0,
		}
		incStr.memBytes = tupleOwnedBytes(incStr.orderKeys) + tupleOwnedBytes(incStr.row)
		wideObj := radixTopKItem{
			orderKeys: []Value{ObjectValue([]Value{
				StringValue("k"), StringValue(strings.Repeat("o", 4096)),
			})},
			row:      []Value{StringValue("winner_obj")},
			partSeq:  1,
			entryIdx: 0,
		}
		wideObj.memBytes = tupleOwnedBytes(wideObj.orderKeys) + tupleOwnedBytes(wideObj.row)

		spillPath := filepath.Join(t.TempDir(), "kind_rank_obj_vs_str.spill")
		f, err := os.Create(spillPath)
		if err != nil {
			t.Fatalf("create spill: %v", err)
		}
		if err := encodeRadixTopKItem(f, wideObj); err != nil {
			_ = f.Close()
			t.Fatalf("encode wideObj: %v", err)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("close spill: %v", err)
		}
		// Budget fits wideObj + pass1 slot metadata (~1 KiB), NOT both 4 KiB keys simultaneously!
		c := &radixPhase2Collector{
			cp:       descCP,
			mode:     radixOutTopK,
			keep:     1,
			topKHeap: []radixTopKItem{incStr},
			topKMem:  incStr.memBytes,
			maxMem:   max(incStr.memBytes, wideObj.memBytes) + 1024,
		}
		c.topKMemAtomic.Store(incStr.memBytes)
		if err := c.replaySpilledTopKWinners(context.Background(), spillPath, 0, 0); err != nil {
			t.Fatalf("replaySpilledTopKWinners kind-rank object vs string: %v", err)
		}
		if len(c.topKHeap) != 1 || c.topKHeap[0].row[0].AsString() != "winner_obj" {
			t.Fatalf("wrong winner: got %+v", c.topKHeap)
		}
		if peak := c.peakMem.Load(); peak > c.maxMem {
			t.Fatalf("peakMem=%d exceeded maxMem=%d", peak, c.maxMem)
		}
		if leaked := c.activeHTMem.Load(); leaked != 0 || c.memHolders.Load() != 0 {
			t.Fatalf("leaked activeHTMem=%d memHolders=%d", leaked, c.memHolders.Load())
		}
	})
}

func TestRadixTopK_Autoreview6553913777_PinIndexHeapGrowEvictAndTieRestart(t *testing.T) {
	descCP := &CompiledPlan{
		orderBy: []compiledOrderBy{{desc: true}},
		opts:    QueryOptions{NullSemantics: NullSemanticsSQL},
	}

	t.Run("pin_heapIdx_maintained_across_swaps_eviction_and_unpin", func(t *testing.T) {
		c := &radixPhase2Collector{
			cp:     descCP,
			mode:   radixOutTopK,
			keep:   16,
			maxMem: 1 << 20,
		}
		var pins []*radixTopKKeyPin
		// Push 10 items (triggering heap backing-array growth from 0 -> 8 -> 16)
		// and pin every live entry as the heap reorders via sift-up/down.
		for i := 0; i < 10; i++ {
			it := radixTopKItem{
				orderKeys: []Value{Int64Value(int64(100 - i*5))},
				row:       []Value{Int64Value(int64(i))},
				partSeq:   int64(i),
				entryIdx:  i,
				memBytes:  128,
			}
			if err := c.pushGlobalTopKLocked(it); err != nil {
				t.Fatalf("push %d: %v", i, err)
			}
			// Pin all currently unpinned entries and verify heapIdx matches position.
			for j := range c.topKHeap {
				if c.topKHeap[j].keyPin == nil {
					pin, ok := c.tryPinTopKItemLocked(j)
					if !ok || pin == nil {
						t.Fatalf("tryPinTopKItemLocked(%d) failed", j)
					}
					pins = append(pins, pin)
				}
				if c.topKHeap[j].keyPin.heapIdx != j {
					t.Fatalf("heapIdx mismatch after push %d at j=%d: got %d", i, j, c.topKHeap[j].keyPin.heapIdx)
				}
			}
		}
		// Fill up to keep=16 and force eviction via full-heap replacement and pop.
		for i := 10; i < 16; i++ {
			it := radixTopKItem{
				orderKeys: []Value{Int64Value(int64(100 - i*5))},
				row:       []Value{Int64Value(int64(i))},
				partSeq:   int64(i),
				entryIdx:  i,
				memBytes:  128,
			}
			if err := c.pushGlobalTopKLocked(it); err != nil {
				t.Fatalf("push %d: %v", i, err)
			}
			for j := range c.topKHeap {
				if c.topKHeap[j].keyPin != nil && c.topKHeap[j].keyPin.heapIdx != j {
					t.Fatalf("heapIdx mismatch after fill %d at j=%d: got %d", i, j, c.topKHeap[j].keyPin.heapIdx)
				}
			}
		}
		rootPin := c.topKHeap[0].keyPin
		if rootPin == nil {
			var ok bool
			rootPin, ok = c.tryPinTopKItemLocked(0)
			if !ok {
				t.Fatal("pin root failed")
			}
			pins = append(pins, rootPin)
		}
		// Replace root with a strictly better, smaller item (exercises postRefund after replacement).
		repl := radixTopKItem{
			orderKeys: []Value{Int64Value(500)},
			row:       []Value{Int64Value(999)},
			partSeq:   99,
			entryIdx:  0,
			memBytes:  64,
		}
		if err := c.pushGlobalTopKLocked(repl); err != nil {
			t.Fatalf("replace root: %v", err)
		}
		if !rootPin.evicted || rootPin.heapIdx != -1 {
			t.Fatalf("expected evicted rootPin evicted=true heapIdx=-1, got evicted=%v heapIdx=%d", rootPin.evicted, rootPin.heapIdx)
		}
		for j := range c.topKHeap {
			if c.topKHeap[j].keyPin != nil && c.topKHeap[j].keyPin.heapIdx != j {
				t.Fatalf("heapIdx mismatch after replace at j=%d: got %d", j, c.topKHeap[j].keyPin.heapIdx)
			}
		}
		// Pop root for replay and verify remaining pin indices stay exact.
		_ = c.popTopKRootForReplayLocked(0)
		for j := range c.topKHeap {
			if c.topKHeap[j].keyPin != nil && c.topKHeap[j].keyPin.heapIdx != j {
				t.Fatalf("heapIdx mismatch after pop at j=%d: got %d", j, c.topKHeap[j].keyPin.heapIdx)
			}
		}
		// Unpin all pins in O(1) and verify no stale keyPin remains on the heap.
		for _, pin := range pins {
			c.unpinTopKKey(pin)
		}
		for j := range c.topKHeap {
			if c.topKHeap[j].keyPin != nil {
				t.Fatalf("expected nil keyPin at j=%d after unpin", j)
			}
		}
	})

	t.Run("non_unique_tie_fallback_restarts_clean_phase2_state", func(t *testing.T) {
		ctx := context.Background()
		const numParts = 4
		const keep = 2
		store := newRadixSpillStore(numParts, 64<<20, t.TempDir())
		defer store.Close()
		// Partition 0 has two distinct tied groups with count=50; partitions 1..3 have smaller counts.
		buf0 := makeCensusInlineStrChunk(1, 2, 50, 12)
		if err := store.AppendChunk(0, buf0, 2); err != nil {
			t.Fatalf("AppendChunk(0): %v", err)
		}
		for p := 1; p < numParts; p++ {
			if err := store.AppendChunk(p, makeCensusInlineStrChunk(uint64(p*100+1), 1, 10, 12), 1); err != nil {
				t.Fatalf("AppendChunk(%d): %v", p, err)
			}
		}
		if err := store.SealForRead(); err != nil {
			t.Fatalf("SealForRead: %v", err)
		}
		// Non-unique ORDER BY (count DESC only -> fullTieBreak == false).
		cp := &CompiledPlan{
			orderBy: []compiledOrderBy{{expr: &CompiledExpr{kind: ExprFieldRef, slotIdx: 1}, desc: true}},
			opts:    QueryOptions{NullSemantics: NullSemanticsSQL},
		}
		plan := &radixGroupByPlan{
			dictPreAggStr: true,
			hasStrKey:     true,
			shape:         radixShapeString,
			origKeyRole:   []uint8{radixKeyRoleStr},
			aggs:          []radixAggSpec{{op: AggCountStar}},
		}
		collector := &radixPhase2Collector{
			cp:     cp,
			mode:   radixOutTopK,
			keep:   keep,
			maxMem: 4 << 20,
			store:  store,
		}
		var seenParts [numParts]atomic.Int32
		var sawNonEmptyHeapOnStart atomic.Bool
		err := cp.execDictPreAggTopKCensus(ctx, plan, store, 0, nil, numParts, 1, 2<<20, keep, collector,
			func(wCtx context.Context, st *radixSpillStore, partIdx int, partSeq int64, depth int, seed uint64, budget int64, reusableTbl **radixPartTable, l2Split **radixL2SubSplitter, chunkScratch *[]byte, scratch *ExecutorScratch) error {
				if seenParts[partIdx].Add(1) == 1 && partIdx == 0 && len(collector.topKHeap) != 0 {
					sawNonEmptyHeapOnStart.Store(true)
				}
				collector.totalGroups.Add(1)
				return nil
			})
		if err != nil {
			t.Fatalf("execDictPreAggTopKCensus tie clean restart: %v", err)
		}
		if sawNonEmptyHeapOnStart.Load() {
			t.Fatalf("expected collector heap to be cleanly reset before full tie restart")
		}
		for p := 0; p < numParts; p++ {
			if got := seenParts[p].Load(); got != 1 {
				t.Fatalf("expected full clean restart to aggregate all partitions, part %d seen %d times", p, got)
			}
		}
	})

	t.Run("full_memory_fallback_resets_grown_heap_capacity_before_restart", func(t *testing.T) {
		ctx := context.Background()
		const numParts = 4
		const keep = 16
		// Spill store with very low spillTrigger so partitions spill to disk.
		store := newRadixSpillStore(numParts, 256, t.TempDir())
		defer store.Close()
		// Partition 0 has 16 high-count groups so census verification populates
		// and grows collector.topKHeap (charging topKHeapCapMem in topKMemAtomic).
		if err := store.AppendChunk(0, makeCensusInlineStrChunk(1, 16, 100, 12), 16); err != nil {
			t.Fatalf("AppendChunk(0): %v", err)
		}
		// Partition 1 has many larger groups so census verification hits memory
		// fallback (before any serial sentinel releases a partition).
		if err := store.AppendChunk(1, makeCensusInlineStrChunk(1000, 200, 10, 48), 200); err != nil {
			t.Fatalf("AppendChunk(1): %v", err)
		}
		for p := 2; p < numParts; p++ {
			if err := store.AppendChunk(p, makeCensusInlineStrChunk(uint64(p*10000+1), 2, 5, 12), 2); err != nil {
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
			opts: QueryOptions{NullSemantics: NullSemanticsSQL},
		}
		plan := &radixGroupByPlan{
			dictPreAggStr: true,
			hasStrKey:     true,
			shape:         radixShapeString,
			origKeyRole:   []uint8{radixKeyRoleStr},
			aggs:          []radixAggSpec{{op: AggCountStar}},
		}
		const tightMaxMem = int64(24 << 10)
		// Pre-seed a grown empty backing slice + matching charge so the test
		// proves resetCollectorForCleanRestart discards nonzero pre-fallback
		// heap capacity and topKMemAtomic before restarting all partitions.
		seedHeap := make([]radixTopKItem, 0, keep)
		seedCapMem := int64(cap(seedHeap)) * radixTopKItemStructBytes
		collector := &radixPhase2Collector{
			cp:             cp,
			mode:           radixOutTopK,
			keep:           keep,
			maxMem:         tightMaxMem,
			store:          store,
			topKHeap:       seedHeap,
			topKHeapCapMem: seedCapMem,
			topKMem:        seedCapMem,
		}
		collector.topKMemAtomic.Store(seedCapMem)
		if cap(collector.topKHeap) == 0 || collector.topKMemAtomic.Load() != seedCapMem {
			t.Fatalf("precondition failed: cap=%d topKMem=%d", cap(collector.topKHeap), collector.topKMemAtomic.Load())
		}
		var seenParts [numParts]atomic.Int32
		var firstCheckDone atomic.Bool
		var heapCapAtRestart atomic.Int64
		var topKMemAtRestart atomic.Int64
		err := cp.execDictPreAggTopKCensus(ctx, plan, store, 0, nil, numParts, 1, tightMaxMem, keep, collector,
			func(wCtx context.Context, st *radixSpillStore, partIdx int, partSeq int64, depth int, seed uint64, budget int64, reusableTbl **radixPartTable, l2Split **radixL2SubSplitter, chunkScratch *[]byte, scratch *ExecutorScratch) error {
				if firstCheckDone.CompareAndSwap(false, true) {
					collector.mu.Lock()
					heapCapAtRestart.Store(int64(cap(collector.topKHeap)))
					topKMemAtRestart.Store(collector.topKMemAtomic.Load())
					collector.mu.Unlock()
				}
				seenParts[partIdx].Add(1)
				collector.totalGroups.Add(1)
				return nil
			})
		if err != nil {
			t.Fatalf("execDictPreAggTopKCensus full memory fallback: %v", err)
		}
		if !firstCheckDone.Load() {
			t.Fatalf("expected memory fallback to invoke runParallelPartitions")
		}
		if gotCap := heapCapAtRestart.Load(); gotCap != 0 {
			t.Fatalf("expected topKHeap backing array discarded on full memory fallback restart, got cap=%d", gotCap)
		}
		if gotMem := topKMemAtRestart.Load(); gotMem != 0 {
			t.Fatalf("expected topKMemAtomic==0 on full memory fallback restart, got %d", gotMem)
		}
		for p := 0; p < numParts; p++ {
			if got := seenParts[p].Load(); got != 1 {
				t.Fatalf("expected full memory fallback to run all partitions, part %d seen %d times", p, got)
			}
		}
	})

	t.Run("replay_best_first_order_fits_wide_winner_under_tight_budget", func(t *testing.T) {
		ascCP := &CompiledPlan{
			orderBy: []compiledOrderBy{{desc: false}},
			opts:    QueryOptions{NullSemantics: NullSemanticsSQL},
		}
		mkItem := func(k int64, rowPayload string, partSeq int64) radixTopKItem {
			it := radixTopKItem{
				orderKeys: []Value{Int64Value(k)},
				row:       []Value{Int64Value(k), StringValue(rowPayload)},
				partSeq:   partSeq,
				entryIdx:  0,
			}
			it.memBytes = tupleOwnedBytes(it.orderKeys) + tupleOwnedBytes(it.row)
			return it
		}
		wide50 := mkItem(50, strings.Repeat("A", 16<<10), 1)
		small100 := mkItem(100, "small-100", 2)
		wide1 := mkItem(1, strings.Repeat("B", 16<<10), 3)
		small0 := mkItem(0, "small-0", 4)

		spillPath := filepath.Join(t.TempDir(), "best_first.spill")
		f, err := os.Create(spillPath)
		if err != nil {
			t.Fatalf("create spill: %v", err)
		}
		// File order intentionally places wide1 BEFORE small0: replaying in
		// file order would only reclaim small100 while wide50 is still live
		// (> 24 KiB budget), whereas best-first replays small0 first (evicting
		// small100) and then wide1 (evicting wide50).
		if err := encodeRadixTopKItem(f, wide1); err != nil {
			_ = f.Close()
			t.Fatalf("encode wide1: %v", err)
		}
		if err := encodeRadixTopKItem(f, small0); err != nil {
			_ = f.Close()
			t.Fatalf("encode small0: %v", err)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("close spill: %v", err)
		}

		// Heap root [0] is worst (100), child [1] is wide50.
		initHeap := []radixTopKItem{small100, wide50}
		initCapMem := int64(cap(initHeap)) * radixTopKItemStructBytes
		initMem := small100.memBytes + wide50.memBytes + initCapMem
		c := &radixPhase2Collector{
			cp:             ascCP,
			mode:           radixOutTopK,
			keep:           2,
			topKHeap:       initHeap,
			topKHeapCapMem: initCapMem,
			topKMem:        initMem,
			maxMem:         24 << 10,
		}
		c.topKMemAtomic.Store(initMem)

		if err := c.replaySpilledTopKWinners(context.Background(), spillPath, 0, 0); err != nil {
			t.Fatalf("replaySpilledTopKWinners best-first: %v", err)
		}
		if len(c.topKHeap) != 2 {
			t.Fatalf("heap len=%d, want 2", len(c.topKHeap))
		}
		gotKeys := []int64{c.topKHeap[0].orderKeys[0].I64, c.topKHeap[1].orderKeys[0].I64}
		sort.Slice(gotKeys, func(i, j int) bool { return gotKeys[i] < gotKeys[j] })
		if gotKeys[0] != 0 || gotKeys[1] != 1 {
			t.Fatalf("final Top-K keys=%v, want [0 1]", gotKeys)
		}
		if peak := c.peakMem.Load(); peak > c.maxMem {
			t.Fatalf("peakMem=%d exceeded maxMem=%d", peak, c.maxMem)
		}
	})

	t.Run("replay_releases_oversized_pass1_metadata_before_decoding_winner", func(t *testing.T) {
		ascCP := &CompiledPlan{
			orderBy: []compiledOrderBy{{desc: false}},
			opts:    QueryOptions{NullSemantics: NullSemanticsSQL},
		}
		// Large seeded global heap (K=64 small entries -> Pass 1 seeds 64 slots
		// costing 64 * sizeof(pass1Candidate) ~= 6.6 KiB) with 1 surviving spill
		// winner whose row payload fits ONLY after Pass 1 metadata is released.
		const keep = 64
		initHeap := make([]radixTopKItem, 0, keep)
		var initPayload int64
		for i := 0; i < keep; i++ {
			it := radixTopKItem{
				orderKeys: []Value{Int64Value(int64(100 + i))},
				row:       []Value{Int64Value(int64(100 + i)), StringValue("s")},
				partSeq:   int64(i + 1),
				entryIdx:  i,
			}
			it.memBytes = tupleOwnedBytes(it.orderKeys) + tupleOwnedBytes(it.row)
			initPayload += it.memBytes
			initHeap = append(initHeap, it)
		}
		// Build a valid max-heap (worst/largest key at root index 0) so replay
		// sift-down operates on an invariant-preserving heap.
		for idx := len(initHeap)/2 - 1; idx >= 0; idx-- {
			i := idx
			for {
				l := 2*i + 1
				if l >= len(initHeap) {
					break
				}
				worst := l
				if r := l + 1; r < len(initHeap) && initHeap[r].orderKeys[0].I64 > initHeap[l].orderKeys[0].I64 {
					worst = r
				}
				if initHeap[i].orderKeys[0].I64 >= initHeap[worst].orderKeys[0].I64 {
					break
				}
				initHeap[i], initHeap[worst] = initHeap[worst], initHeap[i]
				i = worst
			}
		}

		winRowBytes := int(keep*unsafe.Sizeof(radixTopKItem{})) - 512
		if winRowBytes < 4096 {
			winRowBytes = 4096
		}
		winner := radixTopKItem{
			orderKeys: []Value{Int64Value(1)},
			row:       []Value{Int64Value(1), StringValue(strings.Repeat("W", winRowBytes))},
			partSeq:   999,
			entryIdx:  0,
		}
		winner.memBytes = tupleOwnedBytes(winner.orderKeys) + tupleOwnedBytes(winner.row)

		spillPath := filepath.Join(t.TempDir(), "release_pass1_meta.spill")
		f, err := os.Create(spillPath)
		if err != nil {
			t.Fatalf("create spill: %v", err)
		}
		if err := encodeRadixTopKItem(f, winner); err != nil {
			_ = f.Close()
			t.Fatalf("encode winner: %v", err)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("close spill: %v", err)
		}

		initCapMem := int64(cap(initHeap)) * radixTopKItemStructBytes
		initMem := initPayload + initCapMem
		// Budget allows Pass 1 seeding (64 pass1Candidate slots + 64 keyPins +
		// 512B reader buf) AND allows decoding winner AFTER Pass 1 metadata is
		// released, but CANNOT fit Pass 1 metadata + winner simultaneously!
		pass1Budget := int64(keep)*128 + int64(keep)*radixTopKKeyPinStructBytes + 1024
		needHeadroom := max(pass1Budget, winner.memBytes+1024)
		c := &radixPhase2Collector{
			cp:             ascCP,
			mode:           radixOutTopK,
			keep:           keep,
			topKHeap:       initHeap,
			topKHeapCapMem: initCapMem,
			topKMem:        initMem,
			maxMem:         initMem + needHeadroom,
		}
		c.topKMemAtomic.Store(initMem)

		if err := c.replaySpilledTopKWinners(context.Background(), spillPath, 0, 0); err != nil {
			t.Fatalf("replaySpilledTopKWinners release pass1 meta: %v", err)
		}
		if len(c.topKHeap) != keep {
			t.Fatalf("final Top-K heap len=%d, want %d", len(c.topKHeap), keep)
		}
		gotKeys := make([]int64, len(c.topKHeap))
		for i := range c.topKHeap {
			gotKeys[i] = c.topKHeap[i].orderKeys[0].I64
		}
		sort.Slice(gotKeys, func(i, j int) bool { return gotKeys[i] < gotKeys[j] })
		if gotKeys[0] != 1 {
			t.Fatalf("expected spilled winner key=1 at rank 0, got %v", gotKeys[:min(5, len(gotKeys))])
		}
		for i := 1; i < keep; i++ {
			want := int64(100 + i - 1)
			if gotKeys[i] != want {
				t.Fatalf("final Top-K key[%d]=%d, want %d", i, gotKeys[i], want)
			}
		}
		if peak := c.peakMem.Load(); peak > c.maxMem {
			t.Fatalf("peakMem=%d exceeded maxMem=%d", peak, c.maxMem)
		}
		if leaked := c.activeHTMem.Load(); leaked != 0 || c.memHolders.Load() != 0 {
			t.Fatalf("leaked activeHTMem=%d memHolders=%d", leaked, c.memHolders.Load())
		}
	})

	t.Run("harvest_reserves_output_slice_capacity_growth_within_maxMem", func(t *testing.T) {
		plan := &radixGroupByPlan{
			shape:         radixShapeString,
			origKeyRole:   []uint8{radixKeyRoleStr},
			aggs:          []radixAggSpec{{op: AggCountStar}},
			countStarOnly: true,
		}
		makeTbl := func(rows int) *radixPartTable {
			tbl := &radixPartTable{
				plan:     plan,
				count:    rows,
				counts:   make([]int64, rows),
				entStr:   make([]radixEntryStr, rows),
				strArena: make([]byte, 0, rows*16),
			}
			for i := 0; i < rows; i++ {
				s := fmt.Sprintf("k_%04d", i)
				off := uint64(len(tbl.strArena))
				tbl.strArena = append(tbl.strArena, s...)
				tbl.entStr[i] = radixEntryStr{off: off, length: uint32(len(s))}
				tbl.counts[i] = int64(i + 1)
			}
			return tbl
		}
		cp := &CompiledPlan{opts: QueryOptions{NullSemantics: NullSemanticsSQL}}
		for _, mode := range []radixOutputMode{radixOutAll, radixOutUnorderedLimit} {
			tbl := makeTbl(20)
			const maxMem = int64(32 << 10)
			c := &radixPhase2Collector{
				cp:     cp,
				mode:   mode,
				keep:   20,
				maxMem: maxMem,
			}
			var scratch ExecutorScratch
			if err := c.harvestTable(context.Background(), tbl, 0, &scratch); err != nil {
				t.Fatalf("mode=%v harvestTable: %v", mode, err)
			}
			if len(c.partRows) != 1 || len(c.partRows[0].rows) != 20 {
				t.Fatalf("mode=%v partRows=%+v, want 20 rows", mode, c.partRows)
			}
			if peak := c.peakMem.Load(); peak > maxMem {
				t.Fatalf("mode=%v peakMem=%d exceeded maxMem=%d", mode, peak, maxMem)
			}
			if c.activeHTMem.Load() != 0 || c.memHolders.Load() != 0 {
				t.Fatalf("mode=%v leaked activeHTMem=%d memHolders=%d", mode, c.activeHTMem.Load(), c.memHolders.Load())
			}
			// collectedMem must account for the final outer slice backing capacity too.
			minSliceCapMem := int64(cap(c.partRows[0].rows)) * int64(unsafe.Sizeof([]Value{}))
			if c.collectedMem < minSliceCapMem {
				t.Fatalf("mode=%v collectedMem=%d < outer slice cap bytes=%d", mode, c.collectedMem, minSliceCapMem)
			}
		}
	})

	t.Run("spill_frame_length_validation_and_frame_boundary_truncation", func(t *testing.T) {
		if _, err := validateRadixSpillFrameLen(math.MaxUint32, 1024); err == nil {
			t.Fatalf("expected validateRadixSpillFrameLen(MaxUint32, 1024) to fail")
		}
		if _, err := validateRadixSpillFrameLen(2048, 1024); err == nil {
			t.Fatalf("expected validateRadixSpillFrameLen(2048, 1024) to fail")
		}
		if n, err := validateRadixSpillFrameLen(1024, 1024); err != nil || n != 1024 {
			t.Fatalf("expected validateRadixSpillFrameLen(1024, 1024) = (1024, nil), got (%d, %v)", n, err)
		}

		// Create a sealed spilled partition with 2 complete frames.
		dir := t.TempDir()
		store := newRadixSpillStore(2, 16, dir)
		defer store.Close()
		frame1 := bytes.Repeat([]byte("A"), 64)
		frame2 := bytes.Repeat([]byte("B"), 64)
		if err := store.AppendChunk(0, frame1, 1); err != nil {
			t.Fatalf("AppendChunk frame1: %v", err)
		}
		if err := store.evictToTarget(0); err != nil {
			t.Fatalf("evictToTarget(0): %v", err)
		}
		if err := store.AppendChunk(0, frame2, 1); err != nil {
			t.Fatalf("AppendChunk frame2: %v", err)
		}
		if err := store.SealForRead(); err != nil {
			t.Fatalf("SealForRead: %v", err)
		}
		p := &store.parts[0]
		if !p.spilled || p.spillPath == "" {
			t.Fatalf("expected partition 0 to be spilled")
		}
		origBytes, err := os.ReadFile(p.spillPath)
		if err != nil {
			t.Fatalf("ReadFile spillPath: %v", err)
		}
		// 1) Truncate exactly at the frame boundary (drop complete trailing frame2).
		frame1WithHdr := 4 + len(frame1)
		if len(origBytes) <= frame1WithHdr {
			t.Fatalf("unexpected spill file length %d", len(origBytes))
		}
		if err := os.WriteFile(p.spillPath, origBytes[:frame1WithHdr], 0o600); err != nil {
			t.Fatalf("WriteFile truncated: %v", err)
		}
		var scratch []byte
		if err := store.ForEachChunkWithHeldOpts(context.Background(), 0, &scratch, 0, 0, true, func([]byte) error { return nil }); !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("ForEachChunkWithHeldOpts on frame-boundary truncation: got %v, want io.ErrUnexpectedEOF", err)
		}
		mem := &radixCensusMemTracker{collector: &radixPhase2Collector{maxMem: 1 << 20}, store: store}
		var cScratch radixCensusChunkScratch
		if err := forEachCensusChunk(store, 0, &cScratch, mem, func([]byte) error { return nil }); !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("forEachCensusChunk on frame-boundary truncation: got %v, want io.ErrUnexpectedEOF", err)
		}
		cScratch.release(mem)

		// 2) Corrupt frame header with length > p.maxSpillChunkBytes: must return
		//    a corruption error (not ErrMemoryLimitExceeded / errCensusMemExceeded).
		corrupt := append([]byte(nil), origBytes...)
		binary.LittleEndian.PutUint32(corrupt[:4], uint32(p.maxSpillChunkBytes+64))
		if err := os.WriteFile(p.spillPath, corrupt, 0o600); err != nil {
			t.Fatalf("WriteFile corrupt: %v", err)
		}
		if err := store.ForEachChunkWithHeldOpts(context.Background(), 0, &scratch, 0, 0, true, func([]byte) error { return nil }); err == nil || errors.Is(err, ErrMemoryLimitExceeded) {
			t.Fatalf("ForEachChunkWithHeldOpts on oversized header: got %v, want corruption error", err)
		}
		if err := forEachCensusChunk(store, 0, &cScratch, mem, func([]byte) error { return nil }); err == nil || errors.Is(err, errCensusMemExceeded) || errors.Is(err, ErrMemoryLimitExceeded) {
			t.Fatalf("forEachCensusChunk on oversized header: got %v, want corruption error", err)
		}
		cScratch.release(mem)
	})

	t.Run("replay_spilled_topk_reclaims_proven_loser_when_heap_fills_budget", func(t *testing.T) {
		cp := &CompiledPlan{
			opts: QueryOptions{NullSemantics: NullSemanticsSQL},
			orderBy: []compiledOrderBy{
				{desc: false, nullsLast: true},
			},
		}
		loser1 := radixTopKItem{
			orderKeys: []Value{Int64Value(100)},
			row:       []Value{Int64Value(100), StringValue(strings.Repeat("x", 1024))},
			partSeq:   1,
			entryIdx:  0,
		}
		loser1.memBytes = tupleOwnedBytes(loser1.orderKeys) + tupleOwnedBytes(loser1.row)
		keeper := radixTopKItem{
			orderKeys: []Value{Int64Value(50)},
			row:       []Value{Int64Value(50), StringValue(strings.Repeat("y", 1024))},
			partSeq:   1,
			entryIdx:  1,
		}
		keeper.memBytes = tupleOwnedBytes(keeper.orderKeys) + tupleOwnedBytes(keeper.row)

		// Leave only 16 bytes of headroom (< sizeof(pass1Candidate)) so Pass 1
		// cannot allocate even 1 slot without first proving and reclaiming loser1.
		residentTotal := loser1.memBytes + keeper.memBytes
		c := &radixPhase2Collector{
			cp:      cp,
			mode:    radixOutTopK,
			keep:    2,
			maxMem:  residentTotal + 16,
			topKMem: residentTotal,
		}
		c.topKMemAtomic.Store(residentTotal)
		// Max-heap root is the worst resident row (key=100).
		c.topKHeap = []radixTopKItem{loser1, keeper}

		// Spill a strictly better candidate (key=1) whose final replacement fits.
		spillWinner := radixTopKItem{
			orderKeys: []Value{Int64Value(1)},
			row:       []Value{Int64Value(1), StringValue(strings.Repeat("z", 256))},
			partSeq:   2,
			entryIdx:  0,
		}
		spillWinner.memBytes = tupleOwnedBytes(spillWinner.orderKeys) + tupleOwnedBytes(spillWinner.row)
		spillPath := filepath.Join(t.TempDir(), "topk_spill_full_budget.bin")
		f, err := os.Create(spillPath)
		if err != nil {
			t.Fatalf("create spill file: %v", err)
		}
		if err := encodeRadixTopKItem(f, spillWinner); err != nil {
			_ = f.Close()
			t.Fatalf("encodeRadixTopKItem: %v", err)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("close spill file: %v", err)
		}
		if err := c.replaySpilledTopKWinners(context.Background(), spillPath, 0, 0); err != nil {
			t.Fatalf("replaySpilledTopKWinners with full resident heap: %v", err)
		}
		if len(c.topKHeap) != 2 {
			t.Fatalf("expected 2 Top-K winners, got %d", len(c.topKHeap))
		}
		gotKeys := []int64{c.topKHeap[0].orderKeys[0].I64, c.topKHeap[1].orderKeys[0].I64}
		sort.Slice(gotKeys, func(i, j int) bool { return gotKeys[i] < gotKeys[j] })
		if gotKeys[0] != 1 || gotKeys[1] != 50 {
			t.Fatalf("final Top-K keys = %v, want [1 50]", gotKeys)
		}
		if peak := c.peakMem.Load(); peak > c.maxMem {
			t.Fatalf("peakMem=%d exceeded maxMem=%d", peak, c.maxMem)
		}
		if c.activeHTMem.Load() != 0 || c.memHolders.Load() != 0 {
			t.Fatalf("leaked activeHTMem=%d memHolders=%d", c.activeHTMem.Load(), c.memHolders.Load())
		}
	})

	t.Run("wait_shared_budget_progress_and_joint_spill_read_prereserved", func(t *testing.T) {
		c := &radixPhase2Collector{
			maxMem: 512,
		}
		// No runnable peer -> waitSharedBudgetProgress must return false immediately.
		if c.waitSharedBudgetProgress(context.Background(), 600, 0, 0) {
			t.Fatalf("expected waitSharedBudgetProgress to return false when need > maxMem")
		}
		// Peer holds 400B, releases after 15ms -> waiter must wake and return true.
		c.addHeldHTMem(400)
		go func() {
			time.Sleep(15 * time.Millisecond)
			c.releaseHeldHTMem(400)
		}()
		if !c.waitSharedBudgetProgress(context.Background(), 256, 0, 0) {
			t.Fatalf("expected waitSharedBudgetProgress to wake and return true after peer release")
		}

		// Verify ForEachChunkWithHeldPreReserved streams using caller-owned budget
		// without tripping errRadixSpillReadBudgetDenied when headroom is 0.
		dir := t.TempDir()
		store := newRadixSpillStore(2, 16, dir)
		defer store.Close()
		store.readBudget = c
		payload := bytes.Repeat([]byte("P"), 128)
		if err := store.AppendChunk(0, payload, 1); err != nil {
			t.Fatalf("AppendChunk: %v", err)
		}
		if err := store.EnsureMaxLiveBytes(0); err != nil {
			t.Fatalf("EnsureMaxLiveBytes(0): %v", err)
		}
		if err := store.SealForRead(); err != nil {
			t.Fatalf("SealForRead: %v", err)
		}
		if !store.parts[0].spilled {
			t.Fatalf("expected partition 0 to be spilled")
		}
		minRead := store.PartitionSpillMinReadMemBytes(0)
		if !c.acquireActiveMemWait(context.Background(), 512, 0, 0) {
			t.Fatalf("acquireActiveMemWait(512) failed")
		}
		defer c.releaseActiveMemHolder(512)
		var scratch []byte
		seen := 0
		if err := store.ForEachChunkWithHeldPreReserved(context.Background(), 0, &scratch, 1, 512, minRead, func(ch []byte) error {
			if !bytes.Equal(ch, payload) {
				return fmt.Errorf("payload mismatch")
			}
			seen++
			return nil
		}); err != nil {
			t.Fatalf("ForEachChunkWithHeldPreReserved: %v", err)
		}
		if seen != 1 {
			t.Fatalf("expected 1 chunk, got %d", seen)
		}
	})

	t.Run("direct_replay_rejects_truncated_last_losing_record", func(t *testing.T) {
		// Seed global Top-K with a better winner (key0=1) so the spilled record
		// (key0=999) is rejected as a loser in Pass 1 and its payload is skipped.
		// Force direct replay (br == nil) by consuming all activeMem headroom,
		// and truncate the last losing record inside its skipped payload.
		spillPath := filepath.Join(t.TempDir(), "truncated_loser.spill")
		f, err := os.Create(spillPath)
		if err != nil {
			t.Fatalf("create spill: %v", err)
		}
		loserPayload := bytes.Repeat([]byte("L"), 512)
		if err := encodeRadixTopKItem(f, radixTopKItem{
			orderKeys: []Value{Int64Value(999)},
			row:       []Value{Int64Value(999), BytesValue(loserPayload)},
			partSeq:   2,
			entryIdx:  0,
			memBytes:  640,
		}); err != nil {
			_ = f.Close()
			t.Fatalf("encode loser: %v", err)
		}
		fi, err := f.Stat()
		if err != nil {
			_ = f.Close()
			t.Fatalf("stat spill: %v", err)
		}
		// Truncate 100 bytes off the end of the losing record's row payload.
		if err := f.Truncate(fi.Size() - 100); err != nil {
			_ = f.Close()
			t.Fatalf("truncate spill: %v", err)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("close spill: %v", err)
		}

		cp := &CompiledPlan{
			orderBy: []compiledOrderBy{{desc: false, nullsLast: true}},
			opts:    QueryOptions{NullSemantics: NullSemanticsSQL},
		}
		c := &radixPhase2Collector{
			cp:     cp,
			keep:   1,
			maxMem: 4096,
			topKHeap: []radixTopKItem{{
				orderKeys: []Value{Int64Value(1)},
				row:       []Value{Int64Value(1)},
				partSeq:   1,
				entryIdx:  0,
				memBytes:  64,
			}},
			topKMem: 64,
		}
		c.topKMemAtomic.Store(64)
		// Consume remaining activeMem so replaySpilledTopKWinners cannot reserve
		// a buffered reader (br == nil -> direct Seek skip path).
		if !c.tryReserveActiveMemHeld(4032) {
			t.Fatalf("reserve activeMem failed")
		}
		defer c.releaseActiveMemHolder(4032)

		err = c.replaySpilledTopKWinners(context.Background(), spillPath, 1, 4032)
		if !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("direct replay of truncated last losing record err=%v, want io.ErrUnexpectedEOF", err)
		}
	})

	t.Run("phase2_row_arena_and_nonascii_lower_charged_to_shared_budget", func(t *testing.T) {
		// Verify ByteArena budget hooks charge before allocation, retain first
		// chunk across Reset, release on Release, and non-ASCII LOWER/UPPER
		// writes directly into the budgeted arena without exceeding maxMem.
		var curHeld, peakHeld atomic.Int64
		const capLimit = int64(8 << 10)
		arena := NewByteArena(capLimit)
		arena.SetBudgetHooks(
			func(delta int64) bool {
				for {
					prev := curHeld.Load()
					if prev+delta > capLimit {
						return false
					}
					if curHeld.CompareAndSwap(prev, prev+delta) {
						for {
							p := peakHeld.Load()
							if prev+delta <= p || peakHeld.CompareAndSwap(p, prev+delta) {
								break
							}
						}
						return true
					}
				}
			},
			func(delta int64) {
				curHeld.Add(-delta)
			},
		)

		lowerExpr, err := CompileExpr(Call("LOWER", Field("s")), func(path string) int { return 0 }, nil)
		if err != nil {
			t.Fatalf("CompileExpr LOWER: %v", err)
		}
		// Non-ASCII UTF-8 input (~2 KiB) that fits inside 8 KiB budget.
		wideNonASCII := strings.Repeat("ÜÄÖÉ", 256)
		v, err := lowerExpr.Eval([]Value{StringValue(wideNonASCII)}, RowMeta{}, arena, NullSemanticsSQL)
		if err != nil {
			t.Fatalf("Eval non-ASCII LOWER within budget: %v", err)
		}
		if v.AsString() != strings.ToLower(wideNonASCII) {
			t.Fatalf("non-ASCII LOWER output mismatch")
		}
		if curHeld.Load() <= 0 || peakHeld.Load() > capLimit {
			t.Fatalf("unexpected arena charge: curHeld=%d peakHeld=%d cap=%d", curHeld.Load(), peakHeld.Load(), capLimit)
		}
		// Reset retains the first chunk and keeps its capacity charged.
		arena.Reset()
		if curHeld.Load() != arena.AllocatedBytes() || curHeld.Load() == 0 {
			t.Fatalf("after Reset expected retained first chunk charged: curHeld=%d alloc=%d", curHeld.Load(), arena.AllocatedBytes())
		}
		// A string larger than the shared budget must be rejected before allocation.
		tooWide := strings.Repeat("Ü", int(capLimit))
		if _, err := lowerExpr.Eval([]Value{StringValue(tooWide)}, RowMeta{}, arena, NullSemanticsSQL); !errors.Is(err, ErrMemoryLimitExceeded) {
			t.Fatalf("oversize non-ASCII LOWER err=%v, want ErrMemoryLimitExceeded", err)
		}
		// Release must return 100% of retained arena capacity to the shared budget.
		arena.Release()
		if curHeld.Load() != 0 || arena.AllocatedBytes() != 0 {
			t.Fatalf("after Release expected zero charge: curHeld=%d alloc=%d", curHeld.Load(), arena.AllocatedBytes())
		}

		// Oversized first chunk (> maxPooledArenaChunkBytes) must clear chunks[0]
		// in its backing array before Reset refunds its capacity.
		bigArena := NewByteArena(0)
		var bigHeld atomic.Int64
		bigArena.SetBudgetHooks(
			func(delta int64) bool { bigHeld.Add(delta); return true },
			func(delta int64) { bigHeld.Add(-delta) },
		)
		if _, err := bigArena.Alloc(maxPooledArenaChunkBytes + 4096); err != nil {
			t.Fatalf("Alloc oversized chunk: %v", err)
		}
		bigArena.Reset()
		if bigHeld.Load() != 0 || bigArena.AllocatedBytes() != 0 {
			t.Fatalf("oversized Reset leak: bigHeld=%d alloc=%d", bigHeld.Load(), bigArena.AllocatedBytes())
		}
		if cap(bigArena.chunks) > 0 && bigArena.chunks[:1][0] != nil {
			t.Fatalf("oversized Reset retained backing slice reference in chunks[0]")
		}
	})

	t.Run("non_topk_having_arena_does_not_deadlock_single_worker", func(t *testing.T) {
		for _, mode := range []radixOutputMode{radixOutAll, radixOutUnorderedLimit} {
			plan := &radixGroupByPlan{
				shape:         radixShapeString,
				hasStrKey:     true,
				origKeyRole:   []uint8{radixKeyRoleStr},
				aggs:          []radixAggSpec{{op: AggCountStar}},
				countStarOnly: true,
			}
			var strArena []byte
			entStr := make([]radixEntryStr, 0, 4)
			counts := make([]int64, 0, 4)
			wideKey := strings.Repeat("A", 1024)
			for i := 0; i < 4; i++ {
				k := fmt.Sprintf("%s-%d", wideKey, i)
				off := uint64(len(strArena))
				strArena = append(strArena, k...)
				entStr = append(entStr, radixEntryStr{off: off, length: uint32(len(k))})
				counts = append(counts, 1)
			}
			tbl := &radixPartTable{
				plan:     plan,
				count:    4,
				counts:   counts,
				strArena: strArena,
				entStr:   entStr,
			}
			havingCE, err := CompileExpr(
				Neq(Call("LOWER", Field("k")), Lit(StringValue(""))),
				func(path string) int { return 0 },
				nil,
			)
			if err != nil {
				t.Fatalf("CompileExpr HAVING: %v", err)
			}
			cp := &CompiledPlan{
				havingExpr: havingCE,
				opts:       QueryOptions{NullSemantics: NullSemanticsSQL},
			}
			// Budget fits the RowArena chunk (exact fallback 1026B) for HAVING
			// but cannot also fit materialized output rows: single worker MUST
			// fail fast with ErrMemoryLimitExceeded instead of waiting on its
			// own retained RowArena holder.
			c := &radixPhase2Collector{
				cp:     cp,
				mode:   mode,
				keep:   10,
				maxMem: 1500,
			}
			scratch := AcquireExecutorScratch(c.maxMem)
			defer scratch.Release()

			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			errCh := make(chan error, 1)
			go func() {
				errCh <- c.harvestTableWithRelease(ctx, tbl, 1, scratch, nil, 0, 0)
			}()
			select {
			case gotErr := <-errCh:
				cancel()
				if !errors.Is(gotErr, ErrMemoryLimitExceeded) {
					t.Fatalf("mode=%v expected ErrMemoryLimitExceeded, got %v", mode, gotErr)
				}
			case <-ctx.Done():
				cancel()
				t.Fatalf("mode=%v deadlocked waiting on worker's own RowArena holder", mode)
			}
			if c.activeHTMem.Load() != 0 || c.memHolders.Load() != 0 {
				t.Fatalf("mode=%v leaked activeHTMem=%d memHolders=%d", mode, c.activeHTMem.Load(), c.memHolders.Load())
			}
		}
	})

	t.Run("topKHeapMinGrowFallbackWhenDoublingExceedsBudget", func(t *testing.T) {
		// Pre-populate topKHeap with len==cap==8 under keep=16. Geometric
		// doubling would ask for cap=16 (16*radixTopKItemStructBytes), while
		// minimum growth needs cap=9 (9*radixTopKItemStructBytes). Set maxMem
		// between cap=9 and cap=16 so doubling fails and len+1 succeeds.
		cp := &CompiledPlan{
			orderBy: []compiledOrderBy{{desc: false}},
			opts:    QueryOptions{NullSemantics: NullSemanticsSQL},
		}
		cap8Bytes := int64(8) * radixTopKItemStructBytes
		cap9Bytes := int64(9) * radixTopKItemStructBytes
		cap16Bytes := int64(16) * radixTopKItemStructBytes
		itemMem := int64(128)
		existingMem := int64(8)*itemMem + cap8Bytes
		tightMax := existingMem + itemMem + cap9Bytes + 32
		if tightMax >= existingMem+itemMem+cap16Bytes {
			t.Fatalf("invalid test budget: tightMax=%d >= doubling=%d", tightMax, existingMem+itemMem+cap16Bytes)
		}
		h := make([]radixTopKItem, 8, 8)
		for i := range h {
			h[i] = radixTopKItem{
				orderKeys: []Value{Int64Value(int64(i + 1))},
				row:       []Value{Int64Value(int64(i + 1))},
				partSeq:   1,
				entryIdx:  i,
				memBytes:  itemMem,
			}
		}
		c := &radixPhase2Collector{
			cp:             cp,
			mode:           radixOutTopK,
			keep:           16,
			maxMem:         tightMax,
			topKHeap:       h,
			topKHeapCapMem: cap8Bytes,
			topKMem:        existingMem,
		}
		c.topKMemAtomic.Store(existingMem)

		// 1. Direct pushGlobalTopKLocked must fall back to cap=9 and succeed.
		nextItem := radixTopKItem{
			orderKeys: []Value{Int64Value(9)},
			row:       []Value{Int64Value(9)},
			partSeq:   1,
			entryIdx:  8,
			memBytes:  itemMem,
		}
		c.mu.Lock()
		err := c.pushGlobalTopKLocked(nextItem)
		c.mu.Unlock()
		if err != nil {
			t.Fatalf("pushGlobalTopKLocked min-grow fallback failed: %v", err)
		}
		if len(c.topKHeap) != 9 || cap(c.topKHeap) != 9 {
			t.Fatalf("expected len=9 cap=9 after min-grow fallback, got len=%d cap=%d", len(c.topKHeap), cap(c.topKHeap))
		}

		// 2. replaySpilledTopKWinners must also fall back to len+1 (cap=10) when
		//    doubling (cap=16) exceeds maxMem.
		cap10Bytes := int64(10) * radixTopKItemStructBytes
		c.maxMem = c.topKMem + 1024 + cap10Bytes
		if c.maxMem >= c.topKMem+cap16Bytes {
			c.maxMem = c.topKMem + cap10Bytes + 256
		}
		spillFile := filepath.Join(t.TempDir(), "replay_min_grow.bin")
		f, err := os.Create(spillFile)
		if err != nil {
			t.Fatalf("create spill file: %v", err)
		}
		if err := encodeRadixTopKItem(f, radixTopKItem{
			orderKeys: []Value{Int64Value(10)},
			row:       []Value{Int64Value(10)},
			partSeq:   2,
			entryIdx:  0,
			memBytes:  itemMem,
		}); err != nil {
			_ = f.Close()
			t.Fatalf("encodeRadixTopKItem: %v", err)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("close spill file: %v", err)
		}
		if err := c.replaySpilledTopKWinners(context.Background(), spillFile, 0, 0); err != nil {
			t.Fatalf("replaySpilledTopKWinners min-grow fallback failed: %v", err)
		}
		if len(c.topKHeap) != 10 {
			t.Fatalf("expected len=10 after replay min-grow fallback, got len=%d", len(c.topKHeap))
		}
		if c.activeHTMem.Load() != 0 || c.memHolders.Load() != 0 {
			t.Fatalf("leaked activeHTMem=%d memHolders=%d", c.activeHTMem.Load(), c.memHolders.Load())
		}
	})

	t.Run("contendedSpillReusesMaterializedTupleAndShedsOptionalBufAndSpillsLHOnSortKeyOOM", func(t *testing.T) {
		// Build a radixPartTable with a non-direct ORDER BY expression (LOWER(k))
		// that allocates strings in RowArena. Under a tight maxMem budget:
		//  - Once lh holds early entries, evaluating LOWER(k) for a later entry
		//    hits ErrMemoryLimitExceeded, spills lh via enterContendedSpill(-1, nil, false),
		//    sheds the optional 512B contended spill write buffer if needed,
		//    reuses tupScratch without a duplicate fillTuple, and completes cleanly.
		store := newRadixSpillStore(2, 64<<10, t.TempDir())
		defer store.Close()
		plan := &radixGroupByPlan{
			shape:       radixShapeString,
			origKeyRole: []uint8{radixKeyRoleStr},
		}
		wide := strings.Repeat("Z", 1024)
		var strArena []byte
		var entStr []radixEntryStr
		var counts []int64
		for i := 0; i < 6; i++ {
			k := fmt.Sprintf("%s-%02d", wide, i)
			off := uint64(len(strArena))
			strArena = append(strArena, k...)
			entStr = append(entStr, radixEntryStr{off: off, length: uint32(len(k))})
			counts = append(counts, 1)
		}
		tbl := &radixPartTable{
			plan:     plan,
			count:    len(entStr),
			counts:   counts,
			strArena: strArena,
			entStr:   entStr,
		}
		orderCE, err := CompileExpr(
			Call("LOWER", Field("k")),
			func(path string) int { return 0 },
			nil,
		)
		if err != nil {
			t.Fatalf("CompileExpr ORDER BY: %v", err)
		}
		cp := &CompiledPlan{
			orderBy: []compiledOrderBy{{expr: orderCE, desc: false}},
			opts:    QueryOptions{NullSemantics: NullSemanticsSQL},
		}
		// Simulate live partition table memory held during the scan and released
		// via onTableDone() before replaySpilledTopKWinners.
		// Budget (6000B) fits:
		//   - live table (3800B) + lh (2 winners, ~2280B) -> OK while inserting
		//   - live table (3800B) + lh (~2280B) + LOWER(k) RowArena (1027B) = ~7107B > 6000B
		//     -> sort-key eval hits ErrMemoryLimitExceeded -> spills lh via
		//        enterContendedSpill(-1, nil, false)
		//   - live table (3800B) + optional 512B spill buf + LOWER(k) RowArena (1027B)
		//     when maxMem=5200 -> 5339B > 5200B -> sheds optional 512B spill buf
		//     and retries unbuffered (3800 + 1027 = 4827B <= 5200B), reusing
		//     tupScratch without a duplicate fillTuple
		//   - after scan, onTableDone() releases 3800B so replaySpilledTopKWinners
		//     fits keep=2 winners (~4700B) cleanly within maxMem=5200B.
		c := &radixPhase2Collector{
			cp:     cp,
			store:  store,
			mode:   radixOutTopK,
			keep:   2,
			maxMem: 5200,
		}
		const tblHeldBytes int64 = 3800
		if !c.tryReserveActiveMemHeld(tblHeldBytes) {
			t.Fatalf("failed to pre-reserve simulated table memory")
		}
		tblReleased := false
		onTableDone := func() (int32, int64) {
			if !tblReleased {
				tblReleased = true
				c.releaseActiveMemHolders(tblHeldBytes, 1)
			}
			return 0, 0
		}
		defer func() {
			if !tblReleased {
				c.releaseActiveMemHolders(tblHeldBytes, 1)
			}
		}()
		scratch := AcquireExecutorScratch(c.maxMem)
		defer scratch.Release()

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := c.harvestTableWithRelease(ctx, tbl, 1, scratch, onTableDone, 1, tblHeldBytes); err != nil {
			t.Fatalf("harvestTableWithRelease under tight sort-key budget failed: %v", err)
		}
		if len(c.topKHeap) != 2 {
			t.Fatalf("expected 2 top-K winners, got %d", len(c.topKHeap))
		}
		if c.activeHTMem.Load() != 0 || c.memHolders.Load() != 0 {
			t.Fatalf("leaked activeHTMem=%d memHolders=%d", c.activeHTMem.Load(), c.memHolders.Load())
		}
	})

	t.Run("transientPeerContentionWaitsInsteadOfRecursiveSplit", func(t *testing.T) {
		// Verify persistentHeadroomBytes excludes transient peer activeHTMem
		// so a partition's local cap does not prematurely trigger
		// errRadixPartitionTooLarge; instead shared admission returns
		// errRadixSharedBudgetDenied, waits for the peer to release activeHTMem,
		// and then acquires the table cleanly without recursive splitting.
		plan := &radixGroupByPlan{
			shape:       radixShapeInt64,
			numIntKeys:  1,
			origKeyRole: []uint8{radixKeyRoleInt0},
			aggs:        []radixAggSpec{{op: AggCountStar}},
		}
		store := newRadixSpillStore(2, 1<<20, t.TempDir())
		defer store.Close()
		cp := &CompiledPlan{
			opts: QueryOptions{NullSemantics: NullSemanticsSQL},
		}
		const maxMem = int64(64 << 10)
		const peerBytes = int64(62 << 10)
		collector := &radixPhase2Collector{
			cp:     cp,
			store:  store,
			mode:   radixOutAll,
			maxMem: maxMem,
		}
		collector.activePhase2Workers.Store(2)
		if !collector.tryReserveActiveMemHeld(peerBytes) {
			t.Fatalf("failed to reserve peer activeHTMem")
		}
		if gotPersist := collector.persistentHeadroomBytes(); gotPersist != maxMem {
			t.Fatalf("persistentHeadroomBytes=%d want %d (must exclude transient peer activeHTMem)", gotPersist, maxMem)
		}
		if gotCur := collector.currentHeadroomBytes(); gotCur != maxMem-peerBytes {
			t.Fatalf("currentHeadroomBytes=%d want %d", gotCur, maxMem-peerBytes)
		}

		// With effBudget derived from persistentHeadroomBytes (64 KiB), acquiring
		// a table for 1024 int64 rows while peer holds 62 KiB (only 2 KiB free)
		// must return errRadixSharedBudgetDenied (NOT errRadixPartitionTooLarge).
		tbl, err := acquireRadixPartTableWithSharedBudget(plan, 0, 1024, 1024*16, collector.persistentHeadroomBytes(), NullSemanticsSQL, false, false, false, collector)
		if !errors.Is(err, errRadixSharedBudgetDenied) {
			if tbl != nil {
				releaseRadixPartTable(tbl)
			}
			t.Fatalf("expected errRadixSharedBudgetDenied under peer contention, got %v", err)
		}
		var deniedErr radixSharedBudgetDeniedError
		if !errors.As(err, &deniedErr) || deniedErr.needBytes <= 0 {
			t.Fatalf("expected radixSharedBudgetDeniedError with positive needBytes, got %v", err)
		}

		// Release peer asynchronously; waitSharedBudgetProgress must unblock and
		// subsequent table acquisition must succeed cleanly.
		go func() {
			time.Sleep(20 * time.Millisecond)
			collector.releaseActiveMemHolder(peerBytes)
			collector.activePhase2Workers.Add(-1)
		}()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if !collector.waitSharedBudgetProgress(ctx, deniedErr.needBytes, 0, 0) {
			t.Fatalf("waitSharedBudgetProgress failed to unblock after peer released activeHTMem")
		}
		tbl, err = acquireRadixPartTableWithSharedBudget(plan, 0, 1024, 1024*16, collector.persistentHeadroomBytes(), NullSemanticsSQL, false, false, false, collector)
		if err != nil {
			t.Fatalf("acquireRadixPartTableWithSharedBudget after peer release failed: %v", err)
		}
		releaseRadixPartTable(tbl)
		if collector.activeHTMem.Load() != 0 || collector.memHolders.Load() != 0 {
			t.Fatalf("leaked activeHTMem=%d memHolders=%d", collector.activeHTMem.Load(), collector.memHolders.Load())
		}
	})

	t.Run("byteArenaSetBudgetHooksValidationAndScratchReleaseClearsBoth", func(t *testing.T) {
		var a ByteArena
		noopRes := func(int64) bool { return true }
		noopRel := func(int64) {}

		// 1. Unpaired callbacks must be rejected before any allocation.
		if err := a.SetBudgetHooks(noopRes, nil); err == nil {
			t.Fatalf("expected error for reserve-only hook")
		}
		if err := a.SetBudgetHooks(nil, noopRel); err == nil {
			t.Fatalf("expected error for release-only hook")
		}
		if a.onReserve != nil || a.onRelease != nil {
			t.Fatalf("rejected unpaired SetBudgetHooks mutated callbacks")
		}

		// 2. Installing paired callbacks on empty arena succeeds, and changing
		//    or clearing hooks while chunks are held (even after Reset) must fail
		//    until Release frees all chunks.
		var charged int64
		if err := a.SetBudgetHooks(
			func(d int64) bool { charged += d; return true },
			func(d int64) { charged -= d },
		); err != nil {
			t.Fatalf("valid SetBudgetHooks failed: %v", err)
		}
		if _, err := a.Alloc(64); err != nil {
			t.Fatalf("Alloc(64): %v", err)
		}
		if a.AllocatedBytes() == 0 || charged != a.AllocatedBytes() {
			t.Fatalf("expected charged=%d == allocated=%d > 0", charged, a.AllocatedBytes())
		}
		a.Reset()
		if a.AllocatedBytes() == 0 {
			t.Fatalf("expected Reset to retain first chunk")
		}
		if err := a.SetBudgetHooks(nil, nil); err == nil {
			t.Fatalf("expected error clearing hooks while arena holds chunk after Reset")
		}
		if err := a.SetBudgetHooks(noopRes, noopRel); err == nil {
			t.Fatalf("expected error replacing hooks while arena holds chunk")
		}
		a.Release()
		if charged != 0 || a.AllocatedBytes() != 0 {
			t.Fatalf("Release did not refund all bytes: charged=%d allocated=%d", charged, a.AllocatedBytes())
		}
		if err := a.SetBudgetHooks(nil, nil); err != nil {
			t.Fatalf("clearing hooks after Release failed: %v", err)
		}

		// 3. ExecutorScratch.Release must clear hooks on BOTH Bytes and RowArena.
		s := AcquireExecutorScratch(0)
		s.Bytes.Release()
		s.RowArena.Release()
		if err := s.Bytes.SetBudgetHooks(noopRes, noopRel); err != nil {
			t.Fatalf("s.Bytes.SetBudgetHooks: %v", err)
		}
		if err := s.RowArena.SetBudgetHooks(noopRes, noopRel); err != nil {
			t.Fatalf("s.RowArena.SetBudgetHooks: %v", err)
		}
		s.Release()
		if s.Bytes.onReserve != nil || s.Bytes.onRelease != nil {
			t.Fatalf("ExecutorScratch.Release left hooks installed on Bytes arena")
		}
		if s.RowArena.onReserve != nil || s.RowArena.onRelease != nil {
			t.Fatalf("ExecutorScratch.Release left hooks installed on RowArena")
		}
	})

	t.Run("byteArenaReclaimsEmptyChunkOnGrowthAndMaxContiguousAlloc", func(t *testing.T) {
		const capBytes = 96 << 10
		a := NewByteArena(capBytes)
		var shared, peak int64
		if err := a.SetBudgetHooks(
			func(d int64) bool {
				if shared+d > capBytes {
					return false
				}
				shared += d
				if shared > peak {
					peak = shared
				}
				return true
			},
			func(d int64) { shared -= d },
		); err != nil {
			t.Fatalf("SetBudgetHooks: %v", err)
		}
		defer a.Release()

		if _, err := a.Alloc(64); err != nil {
			t.Fatalf("Alloc(64): %v", err)
		}
		a.Reset()
		if a.UsedBytes() != 0 || a.AllocatedBytes() != 64<<10 {
			t.Fatalf("after Reset: used=%d allocated=%d, want 0 and 65536", a.UsedBytes(), a.AllocatedBytes())
		}
		if lim := a.maxContiguousAlloc(); lim != capBytes {
			t.Fatalf("maxContiguousAlloc after Reset = %d, want %d", lim, capBytes)
		}
		buf, err := a.Alloc(80 << 10)
		if err != nil {
			t.Fatalf("Alloc(80 KiB) after Reset with 96 KiB cap failed: %v", err)
		}
		if len(buf) != 80<<10 {
			t.Fatalf("len(buf) = %d, want %d", len(buf), 80<<10)
		}
		if peak > capBytes || shared != 80<<10 {
			t.Fatalf("shared=%d peak=%d, want shared=%d peak<=%d", shared, peak, 80<<10, capBytes)
		}
	})

	t.Run("harvestReleasesIdleRowArenaAfterHavingInAllAndUnorderedLimit", func(t *testing.T) {
		plan := &radixGroupByPlan{
			shape:         radixShapeString,
			origKeyRole:   []uint8{radixKeyRoleStr},
			aggs:          []radixAggSpec{{op: AggCountStar}},
			countStarOnly: true,
		}
		makeTbl := func() *radixPartTable {
			tbl := &radixPartTable{
				plan:     plan,
				count:    1,
				counts:   []int64{1},
				entStr:   []radixEntryStr{{off: 0, length: 4}},
				strArena: []byte("abcd"),
			}
			return tbl
		}
		// HAVING LOWER(k) = 'abcd' allocates in scratch.RowArena during EvalBool,
		// then RowArena.Reset() retains a 64 KiB empty chunk charged to activeHTMem.
		havingCE, err := CompileExpr(
			Eq(Call("LOWER", Field("k")), Lit(StringValue("abcd"))),
			func(string) int { return 0 },
			nil,
		)
		if err != nil {
			t.Fatalf("CompileExpr HAVING: %v", err)
		}
		cp := &CompiledPlan{
			opts:       QueryOptions{NullSemantics: NullSemanticsSQL},
			havingExpr: havingCE,
		}

		for _, tc := range []struct {
			name string
			mode radixOutputMode
			keep int
		}{
			{name: "radixOutAll", mode: radixOutAll, keep: 0},
			{name: "radixOutUnorderedLimit", mode: radixOutUnorderedLimit, keep: 1},
		} {
			t.Run(tc.name, func(t *testing.T) {
				// 64 KiB + 128 B leaves only 128 B headroom while the idle 64 KiB
				// RowArena chunk stays charged, smaller than a 512+ B output row/slab.
				const tightMax = (64 << 10) + 128
				c := &radixPhase2Collector{
					cp:     cp,
					mode:   tc.mode,
					keep:   tc.keep,
					maxMem: tightMax,
				}
				var s ExecutorScratch
				defer s.Release()
				if err := c.harvestTable(context.Background(), makeTbl(), 0, &s); err != nil {
					t.Fatalf("harvestTable(%s) with idle post-HAVING RowArena failed: %v", tc.name, err)
				}
				if c.activeHTMem.Load() != 0 || c.memHolders.Load() != 0 {
					t.Fatalf("leaked activeHTMem=%d memHolders=%d", c.activeHTMem.Load(), c.memHolders.Load())
				}
				if len(c.partRows) != 1 || len(c.partRows[0].rows) != 1 {
					t.Fatalf("expected 1 harvested row, got %+v", c.partRows)
				}
			})
		}
	})

	t.Run("tableScratchAccountingIncludesValBufAndAggStateScratch", func(t *testing.T) {
		aggs := make([]radixAggSpec, 10)
		for i := range aggs {
			aggs[i] = radixAggSpec{op: AggSum}
		}
		plan := &radixGroupByPlan{
			shape:               radixShapeInt64,
			origKeyRole:         []uint8{radixKeyRoleInt0},
			valInputCount:       10,
			aggs:                aggs,
			supportsLocalPreAgg: true,
		}
		wantScratch := int64(10)*8 + int64(10)*radixAggStateBytes
		if got := plan.phase2TableScratchBytes(); got != wantScratch {
			t.Fatalf("phase2TableScratchBytes = %d, want %d", got, wantScratch)
		}
		minInit := minRadixPartTableInitBytes(plan)
		if minInit != 16*radixBucketBytes+wantScratch {
			t.Fatalf("minRadixPartTableInitBytes = %d, want %d", minInit, 16*radixBucketBytes+wantScratch)
		}
		// Budget strictly smaller than buckets+scratch must fail with errRadixPartitionTooLarge.
		if tbl, err := newRadixPartTableWithSharedBudget(plan, 0, 1, 64, minInit-1, NullSemanticsSQL, false, false, false, nil); !errors.Is(err, errRadixPartitionTooLarge) {
			if tbl != nil {
				releaseRadixPartTable(tbl)
			}
			t.Fatalf("expected errRadixPartitionTooLarge when budget < buckets+scratch, got tbl=%v err=%v", tbl != nil, err)
		}
		// Shared collector with maxMem = minInit-1 must deny before allocation.
		cTight := &radixPhase2Collector{maxMem: minInit - 1}
		if tbl, err := newRadixPartTableWithSharedBudget(plan, 0, 1, 64, 0, NullSemanticsSQL, false, false, false, cTight); err == nil {
			releaseRadixPartTable(tbl)
			t.Fatalf("expected shared budget denial when maxMem < buckets+scratch")
		}
		if cTight.activeHTMem.Load() != 0 || cTight.memHolders.Load() != 0 {
			t.Fatalf("leaked shared budget on denial: active=%d holders=%d", cTight.activeHTMem.Load(), cTight.memHolders.Load())
		}
		// Exact worst-case budget must fit table + both scratch slices cleanly.
		wc := plan.worstCasePhase2TableBytes(1, 64, false)
		cFit := &radixPhase2Collector{maxMem: wc}
		tbl, err := newRadixPartTableWithSharedBudget(plan, 0, 1, 64, wc, NullSemanticsSQL, false, false, false, cFit)
		if err != nil {
			t.Fatalf("newRadixPartTableWithSharedBudget(wc=%d): %v", wc, err)
		}
		if cap(tbl.valBufScratch) < 10 || cap(tbl.aggStateScratch) < 10 {
			releaseRadixPartTable(tbl)
			t.Fatalf("scratch slices not allocated: val=%d agg=%d", cap(tbl.valBufScratch), cap(tbl.aggStateScratch))
		}
		if tbl.memBytes() > wc || cFit.activeHTMem.Load() != tbl.memBytes() {
			gotM := tbl.memBytes()
			gotA := cFit.activeHTMem.Load()
			releaseRadixPartTable(tbl)
			t.Fatalf("memBytes=%d activeHTMem=%d wc=%d", gotM, gotA, wc)
		}
		releaseRadixPartTable(tbl)
		if cFit.activeHTMem.Load() != 0 || cFit.memHolders.Load() != 0 {
			t.Fatalf("leaked after release: active=%d holders=%d", cFit.activeHTMem.Load(), cFit.memHolders.Load())
		}
	})

	t.Run("finalWinnerDirectSpillShedsWriterBufOnRowArenaOOM", func(t *testing.T) {
		// Verify that when final-winner direct-spill hits ErrMemoryLimitExceeded
		// inside tbl.fillTuple (because exactSumStr allocates in scratch.RowArena)
		// while the 4 KiB spillBuf is charged, spillEntryDirect sheds spillBuf
		// and retries unbuffered instead of failing.
		plan := &radixGroupByPlan{
			shape:       radixShapeInt64,
			origKeyRole: []uint8{radixKeyRoleInt0},
			aggs:        []radixAggSpec{{op: AggSum}},
		}
		ent := []radixEntryI64{{key: 1}, {key: 2}}
		aggs := []radixAggState{
			{count: 1, i64: 100, hi: 1},
			{count: 1, i64: 200, hi: 2},
		}
		tbl := &radixPartTable{
			plan:        plan,
			exactSumStr: true,
			count:       2,
			entI64:      ent,
			aggs:        aggs,
		}
		cp := &CompiledPlan{
			orderBy: []compiledOrderBy{{desc: true}},
			opts:    QueryOptions{NullSemantics: NullSemanticsSQL},
		}
		store := newRadixSpillStore(2, 4096, t.TempDir())
		defer store.Close()

		// Reserve simulated live table bytes released by onTableDone, leaving
		// enough headroom for lh + 512B/4KiB spillBuf, but tight enough that
		// RowArena needs the spillBuf bytes released to materialize exactSumStr.
		const liveTblBytes = 4096
		const maxMem = liveTblBytes + 1024
		c := &radixPhase2Collector{
			cp:     cp,
			mode:   radixOutTopK,
			keep:   2,
			maxMem: maxMem,
			store:  store,
		}
		if !c.tryReserveActiveMemHeld(liveTblBytes) {
			t.Fatalf("failed to reserve liveTblBytes")
		}
		released := false
		onTableDone := func() (int32, int64) {
			if !released {
				released = true
				c.releaseActiveMemHolder(liveTblBytes)
			}
			return 0, 0
		}
		var s ExecutorScratch
		defer s.Release()
		if err := c.harvestTableWithRelease(context.Background(), tbl, 0, &s, onTableDone, 1, liveTblBytes); err != nil {
			t.Fatalf("harvestTableWithRelease with tight spillBuf budget failed: %v", err)
		}
		if c.activeHTMem.Load() != 0 || c.memHolders.Load() != 0 {
			t.Fatalf("leaked active=%d holders=%d", c.activeHTMem.Load(), c.memHolders.Load())
		}
		if len(c.topKHeap) != 2 {
			t.Fatalf("topKHeap len = %d, want 2", len(c.topKHeap))
		}
	})

	t.Run("strArena_tight_budget_midpoint_growth_avoids_quadratic_copies", func(t *testing.T) {
		plan := &radixGroupByPlan{
			shape:         radixShapeString,
			hasStrKey:     true,
			countStarOnly: true,
		}
		// Budget (32 KiB) rejects 2x doubling of the 10 KiB strArena (12.6 + 20 = 32.6 KiB > 32 KiB)
		// while midpoint geometric convergence allocates ~15 KiB in one resize and
		// absorbs 150 short distinct keys without O(N^2) single-key copying.
		const budget = int64(32 << 10)
		tbl, err := newRadixPartTableWithSharedBudget(plan, 1, 64, 0, budget, NullSemanticsSQL, false, false, false, nil)
		if err != nil {
			t.Fatalf("newRadixPartTableWithSharedBudget: %v", err)
		}
		defer releaseRadixPartTable(tbl)
		if _, _, err := tbl.findOrInsertStrExWithHash(bytes.Repeat([]byte("a"), 10<<10), 0, radixHashString(bytes.Repeat([]byte("a"), 10<<10), false, 1), 0, false); err != nil {
			t.Fatalf("insert 10 KiB seed: %v", err)
		}
		resizes := 0
		prevCap := cap(tbl.strArena)
		for i := 0; i < 150; i++ {
			k := []byte(fmt.Sprintf("short_distinct_key_%04d", i))
			if _, _, err := tbl.findOrInsertStrExWithHash(k, 0, radixHashString(k, false, 1), 0, false); err != nil {
				t.Fatalf("insert short key %d (cap=%d len=%d mem=%d budget=%d): %v", i, cap(tbl.strArena), len(tbl.strArena), tbl.memBytes(), budget, err)
			}
			if c := cap(tbl.strArena); c != prevCap {
				resizes++
				prevCap = c
			}
		}
		if resizes > 8 {
			t.Fatalf("strArena resized %d times for 150 short keys under tight budget, want <= 8 (logarithmic)", resizes)
		}
	})

	t.Run("replay_skip_large_discarded_payloads_seeks_and_validates_eof", func(t *testing.T) {
		spillFile := filepath.Join(t.TempDir(), "skip_large_payload.bin")
		f, err := os.Create(spillFile)
		if err != nil {
			t.Fatalf("create spill file: %v", err)
		}
		widePayload := StringValue(strings.Repeat("P", 128<<10))
		for i := 0; i < 6; i++ {
			k := int64(100 - i) // i=5 (key=95) is the sole Top-1 winner
			rowVal := widePayload
			rowMem := int64(128<<10) + 256
			if i == 5 {
				rowVal = StringValue("winner_payload")
				rowMem = 256
			}
			item := radixTopKItem{
				orderKeys: []Value{Int64Value(k)},
				row:       []Value{Int64Value(k), rowVal},
				partSeq:   1,
				entryIdx:  i,
				memBytes:  rowMem,
			}
			if err := encodeRadixTopKItem(f, item); err != nil {
				_ = f.Close()
				t.Fatalf("encode item %d: %v", i, err)
			}
		}
		if err := f.Close(); err != nil {
			t.Fatalf("close spill file: %v", err)
		}

		cp := &CompiledPlan{
			orderBy: []compiledOrderBy{{desc: false}},
			opts:    QueryOptions{NullSemantics: NullSemanticsSQL},
		}
		c := &radixPhase2Collector{
			cp:     cp,
			mode:   radixOutTopK,
			keep:   1,
			maxMem: 64 << 10,
		}
		if err := c.replaySpilledTopKWinners(context.Background(), spillFile, 0, 0); err != nil {
			t.Fatalf("replaySpilledTopKWinners with 128 KiB discarded payloads failed: %v", err)
		}
		if len(c.topKHeap) != 1 || c.topKHeap[0].orderKeys[0].I64 != 95 || c.topKHeap[0].row[1].AsString() != "winner_payload" {
			t.Fatalf("unexpected topKHeap: %+v", c.topKHeap)
		}
		if c.activeHTMem.Load() != 0 || c.memHolders.Load() != 0 {
			t.Fatalf("leaked activeHTMem=%d memHolders=%d", c.activeHTMem.Load(), c.memHolders.Load())
		}

		// Truncate inside the first wide payload so logicalPos + n > spillSize
		// and verify seek-based skip returns io.ErrUnexpectedEOF.
		truncFile := filepath.Join(t.TempDir(), "skip_trunc.bin")
		raw, err := os.ReadFile(spillFile)
		if err != nil {
			t.Fatalf("read spillFile: %v", err)
		}
		if err := os.WriteFile(truncFile, raw[:32<<10], 0o600); err != nil {
			t.Fatalf("write truncFile: %v", err)
		}
		cTrunc := &radixPhase2Collector{
			cp:     cp,
			mode:   radixOutTopK,
			keep:   1,
			maxMem: 64 << 10,
		}
		if err := cTrunc.replaySpilledTopKWinners(context.Background(), truncFile, 0, 0); !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("truncated spill seek-skip err = %v, want io.ErrUnexpectedEOF", err)
		}
		if cTrunc.activeHTMem.Load() != 0 || cTrunc.memHolders.Load() != 0 {
			t.Fatalf("leaked on truncated spill activeHTMem=%d memHolders=%d", cTrunc.activeHTMem.Load(), cTrunc.memHolders.Load())
		}
	})

	t.Run("array_fill_reclaims_empty_retained_arena_chunk_and_respects_live_bytes", func(t *testing.T) {
		arena := NewByteArena(32 << 10)
		defer arena.Release()
		if _, err := arena.Alloc(1); err != nil {
			t.Fatalf("initial 1-byte Alloc: %v", err)
		}
		ce := &CompiledExpr{
			kind: ExprFunc,
			fn:   fnArrayFill,
			args: []*CompiledExpr{
				{kind: ExprLiteral, lit: Int64Value(1)},
				{kind: ExprLiteral, lit: ArrayValue([]Value{Int64Value(1)})},
			},
		}
		// While the chunk holds live bytes, remaining headroom is 0 so array_fill must fail.
		if _, err := ce.Eval(nil, RowMeta{}, arena, NullSemanticsSQL); !errors.Is(err, ErrMemoryLimitExceeded) {
			t.Fatalf("array_fill with live 32 KiB chunk err = %v, want ErrMemoryLimitExceeded", err)
		}
		// Reset retains the empty 32 KiB chunk; array_fill must reclaim it and succeed.
		arena.Reset()
		if !arena.hasEmptyRetainedChunk() {
			t.Fatalf("expected empty retained chunk after Reset")
		}
		val, err := ce.Eval(nil, RowMeta{}, arena, NullSemanticsSQL)
		if err != nil {
			t.Fatalf("array_fill after Reset with empty retained chunk failed: %v", err)
		}
		if val.Kind != KindArray || len(val.Elems) != 1 || val.Elems[0].I64 != 1 {
			t.Fatalf("unexpected array_fill result: %+v", val)
		}
		if arena.allocatedBytes != 0 || arena.heapReservedBytes <= 0 {
			t.Fatalf("expected idle chunk released and heap bytes reserved, allocated=%d heapReserved=%d", arena.allocatedBytes, arena.heapReservedBytes)
		}
		arena.Reset()
		if arena.AllocatedBytes() != 0 {
			t.Fatalf("expected Reset to clear heapReservedBytes, AllocatedBytes=%d", arena.AllocatedBytes())
		}

		// Shared-budget test: local arena maxBytes (64 KiB) still allows ARRAY_FILL,
		// but shared headroom is exhausted so ARRAY_FILL must reject via onReserve,
		// and once headroom opens up it reserves and refunds on Reset().
		sharedCap := int64(32 << 10)
		sharedUsed := sharedCap - 16 // only 16 bytes left, too small for ARRAY_FILL
		sharedArena := NewByteArena(64 << 10)
		defer sharedArena.Release()
		if err := sharedArena.SetBudgetHooks(
			func(delta int64) bool {
				if sharedUsed+delta > sharedCap {
					return false
				}
				sharedUsed += delta
				return true
			},
			func(delta int64) {
				sharedUsed -= delta
			},
		); err != nil {
			t.Fatalf("SetBudgetHooks: %v", err)
		}
		if _, err := ce.Eval(nil, RowMeta{}, sharedArena, NullSemanticsSQL); !errors.Is(err, ErrMemoryLimitExceeded) {
			t.Fatalf("array_fill with exhausted shared budget err = %v, want ErrMemoryLimitExceeded", err)
		}
		if sharedUsed != sharedCap-16 {
			t.Fatalf("failed array_fill leaked sharedUsed=%d, want %d", sharedUsed, sharedCap-16)
		}
		sharedUsed = 0
		if _, err := ce.Eval(nil, RowMeta{}, sharedArena, NullSemanticsSQL); err != nil {
			t.Fatalf("array_fill with available shared budget failed: %v", err)
		}
		if sharedUsed <= 0 {
			t.Fatalf("expected array_fill to charge sharedUsed > 0, got %d", sharedUsed)
		}
		sharedArena.Reset()
		if sharedUsed != 0 || sharedArena.AllocatedBytes() != 0 {
			t.Fatalf("expected Reset to refund sharedUsed=0 allocated=0, got %d/%d", sharedUsed, sharedArena.AllocatedBytes())
		}

		// Budget-boundary test for repeated string values: buildFilledArray
		// shares the original string payload across leaves and allocates only
		// totalSlots * sizeof(Value), so a 10-element fill of a 4 KiB string
		// must fit in an exact totalSlots*sizeof(Value) budget (not 10*4 KiB).
		const fillN = 10
		exactBacking := int64(fillN) * int64(unsafe.Sizeof(Value{}))
		strFillExpr := &CompiledExpr{
			kind: ExprFunc,
			fn:   fnArrayFill,
			args: []*CompiledExpr{
				{kind: ExprLiteral, lit: StringValue(strings.Repeat("s", 4<<10))},
				{kind: ExprLiteral, lit: ArrayValue([]Value{Int64Value(fillN)})},
			},
		}
		exactArena := NewByteArena(exactBacking)
		defer exactArena.Release()
		filled, err := strFillExpr.Eval(nil, RowMeta{}, exactArena, NullSemanticsSQL)
		if err != nil {
			t.Fatalf("array_fill repeated string at exact backing budget (%dB) failed: %v", exactBacking, err)
		}
		if filled.Kind != KindArray || len(filled.Elems) != fillN {
			t.Fatalf("unexpected filled array: kind=%v len=%d", filled.Kind, len(filled.Elems))
		}
		if exactArena.AllocatedBytes() != exactBacking {
			t.Fatalf("AllocatedBytes=%d, want exact backing %d", exactArena.AllocatedBytes(), exactBacking)
		}
		tooTightArena := NewByteArena(exactBacking - 1)
		defer tooTightArena.Release()
		if _, err := strFillExpr.Eval(nil, RowMeta{}, tooTightArena, NullSemanticsSQL); !errors.Is(err, ErrMemoryLimitExceeded) {
			t.Fatalf("array_fill repeated string below backing budget err = %v, want ErrMemoryLimitExceeded", err)
		}
	})

	t.Run("evictToTarget_writer_only_refunds_shared_live_including_on_flush_error", func(t *testing.T) {
		col := &radixPhase2Collector{maxMem: 64 << 10}
		store := newRadixSpillStore(1, 64<<10, t.TempDir())
		defer store.Close()
		store.spillWriterBufBytes = 4 << 10
		store.sharedLiveBudget = col

		f, err := os.CreateTemp(t.TempDir(), "writer-evict-*")
		if err != nil {
			t.Fatalf("CreateTemp: %v", err)
		}
		p := &store.parts[0]
		p.mu.Lock()
		p.spillFile = f
		p.spillPath = f.Name()
		store.maybeRestoreSpillWriterBufLocked(p)
		p.mu.Unlock()
		if col.activeHTMem.Load() != 4<<10 || store.liveMemBytes.Load() != 4<<10 {
			t.Fatalf("after restore: shared=%d live=%d, want 4096/4096", col.activeHTMem.Load(), store.liveMemBytes.Load())
		}
		if err := store.evictToTarget(0); err != nil {
			t.Fatalf("writer-only evictToTarget(0): %v", err)
		}
		if col.activeHTMem.Load() != 0 || store.liveMemBytes.Load() != 0 {
			t.Fatalf("after writer-only evict: shared=%d live=%d, want 0/0", col.activeHTMem.Load(), store.liveMemBytes.Load())
		}
		// Also verify refund on flush error: restore buffer, queue unflushed byte, close underlying spillFile.
		p.mu.Lock()
		store.maybeRestoreSpillWriterBufLocked(p)
		_, _ = p.spillBuf.Write([]byte("x"))
		_ = p.spillFile.Close()
		p.mu.Unlock()
		if err := store.evictToTarget(0); err == nil {
			t.Fatalf("expected flush error on closed spillFile")
		}
		if col.activeHTMem.Load() != 0 || store.liveMemBytes.Load() != 0 {
			t.Fatalf("after flush-error evict: shared=%d live=%d, want 0/0", col.activeHTMem.Load(), store.liveMemBytes.Load())
		}
	})
}

func makeBenchCensusInt64PairChunk(nRecs int, distinctMask uint64, packedI32 bool) []byte {
	recBytes := 40
	var hdrFlag uint64
	if packedI32 {
		recBytes = 32
		hdrFlag = uint64(radixPackedI32PairFlag) << 56
	}
	buf := make([]byte, nRecs*recBytes)
	var x uint64 = 0x9e3779b97f4a7c15
	for i := 0; i < nRecs; i++ {
		// SplitMix64 deterministic pseudo-random key stream.
		x += 0x9e3779b97f4a7c15
		z := x
		z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
		z = (z ^ (z >> 27)) * 0x94d049bb133111eb
		z ^= z >> 31
		k := (z & distinctMask) + 1
		// Re-hash k so keys scatter uniformly across table slots like real XXH3 hashes.
		h := (k * 0x9e3779b97f4a7c15) ^ ((k * 0xbf58476d1ce4e5b9) >> 29)
		h = (h & 0x00FFFFFFFFFFFFFF) | hdrFlag
		off := i * recBytes
		binary.LittleEndian.PutUint64(buf[off:off+8], h)
	}
	return buf
}

func makeBenchCensusI64I64StrDictRefChunk(nRecs int, distinctMask uint64, preAgg bool) []byte {
	const benchPreAggFlag byte = 0x40
	recBytes := 32
	hdrFlag := uint64(radixDictRefFlag) << 56
	if preAgg {
		recBytes = 40
		hdrFlag = uint64(radixDictRefFlag|benchPreAggFlag) << 56
	}
	buf := make([]byte, nRecs*recBytes)
	var x uint64 = 0x517cc1b727220a95
	for i := 0; i < nRecs; i++ {
		x += 0x9e3779b97f4a7c15
		z := x
		z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
		z = (z ^ (z >> 27)) * 0x94d049bb133111eb
		z ^= z >> 31
		k := (z & distinctMask) + 1
		h := (k * 0x9e3779b97f4a7c15) ^ ((k * 0xbf58476d1ce4e5b9) >> 29)
		h = (h & 0x00FFFFFFFFFFFFFF) | hdrFlag
		off := i * recBytes
		binary.LittleEndian.PutUint64(buf[off:off+8], h)
		if preAgg {
			binary.LittleEndian.PutUint64(buf[off+24:off+32], 3)
		}
	}
	return buf
}

func BenchmarkRadixPartCensusTable_ConsumeChunk(b *testing.B) {
	ctx := context.Background()
	const nRecs = 131072
	const budget = int64(32 << 20)

	cases := []struct {
		name         string
		initSlots    int
		distinctMask uint64
		kind         string
	}{
		{"Int64Pair5W_512Slots_L1", 512, 255, "pair5w"},
		{"Int64Pair5W_64KSlots_1MiB", 65536, 32767, "pair5w"},
		{"Int64Pair5W_256KSlots_4MiB", 262144, 131071, "pair5w"},
		{"Int64Pair4WPacked_256KSlots_4MiB", 262144, 131071, "pair4w"},
		{"I64I64Str32B_256KSlots_4MiB", 262144, 131071, "i64i64str32"},
		{"I64I64StrPre40B_256KSlots_4MiB", 262144, 131071, "i64i64str40"},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			var chunk []byte
			switch tc.kind {
			case "pair5w":
				chunk = makeBenchCensusInt64PairChunk(nRecs, tc.distinctMask, false)
			case "pair4w":
				chunk = makeBenchCensusInt64PairChunk(nRecs, tc.distinctMask, true)
			case "i64i64str32":
				chunk = makeBenchCensusI64I64StrDictRefChunk(nRecs, tc.distinctMask, false)
			case "i64i64str40":
				chunk = makeBenchCensusI64I64StrDictRefChunk(nRecs, tc.distinctMask, true)
			}
			tbl := acquireRadixPartCensusTable(tc.initSlots, budget)
			defer releaseRadixPartCensusTable(tbl)
			// Pre-populate so probes hit a realistic steady-state ~50% full table.
			var err error
			switch tc.kind {
			case "pair5w":
				err = tbl.consumeChunkInt64Pair(ctx, chunk, 5, 0, 0, false, budget)
			case "pair4w":
				err = tbl.consumeChunkInt64Pair(ctx, chunk, 5, 0, 0, true, budget)
			case "i64i64str32":
				err = tbl.consumeChunkI64I64Str(ctx, chunk, 0, true, budget)
			case "i64i64str40":
				err = tbl.consumeChunkI64I64Str(ctx, chunk, 0x40, true, budget)
			}
			if err != nil {
				b.Fatalf("warmup: %v", err)
			}
			b.ResetTimer()
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				switch tc.kind {
				case "pair5w":
					err = tbl.consumeChunkInt64Pair(ctx, chunk, 5, 0, 0, false, budget)
				case "pair4w":
					err = tbl.consumeChunkInt64Pair(ctx, chunk, 5, 0, 0, true, budget)
				case "i64i64str32":
					err = tbl.consumeChunkI64I64Str(ctx, chunk, 0, true, budget)
				case "i64i64str40":
					err = tbl.consumeChunkI64I64Str(ctx, chunk, 0x40, true, budget)
				}
				if err != nil {
					b.Fatalf("consume: %v", err)
				}
			}
		})
	}
}
