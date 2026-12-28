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
