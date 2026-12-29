package query

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"testing"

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
				got, err := cpGot.Execute(ctx)
				if err != nil {
					t.Fatalf("exec got: %v", err)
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
				if len(got.Rows) != len(ref.Rows) || len(got.Rows) != 10 {
					t.Fatalf("%s: rows len got=%d ref=%d want 10", tc.name, len(got.Rows), len(ref.Rows))
				}
				// Every returned row must have exact count == 1 (all filtered WatchIDs are unique).
				for ri, row := range got.Rows {
					if row.Values[2].I64 != 1 {
						t.Fatalf("%s row %d: count got=%d want 1", tc.name, ri, row.Values[2].I64)
					}
				}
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
