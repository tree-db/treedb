package query

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"sort"
	"strings"
	"sync/atomic"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

func openJSONBenchQ2Q3Collection(
	tb testing.TB,
	numParts int,
	rowsPerPart int,
	dictDid bool,
	rowGen func(part, row int) map[string]any,
) (*collections.CollectionManager, *collections.Collection, func()) {
	tb.Helper()
	dir := tb.TempDir()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: dir})
	if err != nil {
		tb.Fatalf("open db: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	var colOpts collections.CollectionOptions
	raw := fmt.Sprintf(`{
		"document_format":"json",
		"primary_layout":"column_shredded",
		"column_store":{
			"enabled":true,
			"retained_payload":"non-column",
			"profile_support":"benchmark-relaxed",
			"columns":[
				{"name":"kind","path":"kind","value_type":"string","dictionary":true,"nullable":true,"owner":"typed_column_part"},
				{"name":"operation","path":"operation","value_type":"string","dictionary":true,"nullable":true,"owner":"typed_column_part"},
				{"name":"collection","path":"collection","value_type":"string","dictionary":true,"nullable":true,"owner":"typed_column_part"},
				{"name":"did","path":"did","value_type":"string","dictionary":%v,"nullable":true,"owner":"typed_column_part"},
				{"name":"time_us","path":"time_us","value_type":"int64","nullable":true,"owner":"typed_column_part"}
			]
		}
	}`, dictDid)
	if err := json.Unmarshal([]byte(raw), &colOpts); err != nil {
		_ = mgr.Close()
		_ = d.Close()
		cleanup()
		tb.Fatalf("unmarshal options: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "bluesky", Options: colOpts}); err != nil {
		_ = mgr.Close()
		_ = d.Close()
		cleanup()
		tb.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("bluesky")
	if err != nil {
		_ = mgr.Close()
		_ = d.Close()
		cleanup()
		tb.Fatalf("OpenCollection: %v", err)
	}
	seq := 0
	for p := 0; p < numParts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			seq++
			ids[i] = []byte(fmt.Sprintf("%016d", seq))
			b, err := json.Marshal(rowGen(p, i))
			if err != nil {
				_ = mgr.Close()
				_ = d.Close()
				cleanup()
				tb.Fatalf("marshal row: %v", err)
			}
			docs[i] = b
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			_ = mgr.Close()
			_ = d.Close()
			cleanup()
			tb.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}
	return mgr, col, func() {
		_ = mgr.Close()
		_ = d.Close()
		cleanup()
	}
}

func formatQueryRowsForParity(rows []Row) []string {
	out := make([]string, len(rows))
	for i, r := range rows {
		parts := make([]string, len(r.Values))
		for j, v := range r.Values {
			if v.IsNullOrMissing() {
				parts[j] = "<NULL>"
			} else {
				parts[j] = fmt.Sprintf("%s:%v", v.Kind, v.AsString())
			}
		}
		out[i] = strings.Join(parts, "|")
	}
	return out
}

func runPlanWithDictDistinctToggle(
	t *testing.T,
	col *collections.Collection,
	mgr *collections.CollectionManager,
	plan QueryPlan,
	opts QueryOptions,
	disable bool,
) ([]Row, int64) {
	t.Helper()
	prev := dictDistinctPartForceDisable.Swap(disable)
	defer dictDistinctPartForceDisable.Store(prev)
	before := dictDistinctStrPartExecHits.Load()
	cp, err := Compile(col, mgr, plan, opts)
	if err != nil {
		t.Fatalf("Compile(disable=%v): %v", disable, err)
	}
	res, err := cp.Execute(context.Background())
	if err != nil {
		t.Fatalf("Execute(disable=%v): %v", disable, err)
	}
	return res.Rows, dictDistinctStrPartExecHits.Load() - before
}

func TestDictDistinctString_Q2_ParityAndEdgeCases(t *testing.T) {
	for _, dictDid := range []bool{true, false} {
		modeName := "dict_did"
		if !dictDid {
			modeName = "plain_did"
		}
		t.Run(modeName, func(t *testing.T) {
			events := []string{
				"app.bsky.feed.like",
				"app.bsky.feed.post",
				"app.bsky.feed.repost",
				"app.bsky.graph.follow",
				"", // valid empty-string group key!
			}
			mgr, col, cleanup := openJSONBenchQ2Q3Collection(t, 4, 400, dictDid, func(part, row int) map[string]any {
				doc := map[string]any{
					"time_us": int64(1725494400_000_000) + int64(part*1000+row)*1_000_000,
				}
				// Include filtered-out rows.
				if row%13 == 0 {
					doc["kind"] = "identity"
					doc["operation"] = "create"
					doc["collection"] = "app.bsky.feed.post"
					doc["did"] = fmt.Sprintf("did:plc:filtered_%d", row)
					return doc
				}
				doc["kind"] = "commit"
				if row%11 == 0 {
					doc["operation"] = "delete"
				} else {
					doc["operation"] = "create"
				}

				// Group where ALL did values are NULL (must emit COUNT(*)>0, COUNT(DISTINCT did)=0).
				if row%29 == 0 {
					doc["collection"] = "only_null_dids"
					return doc
				}
				// NULL group key.
				if row%19 == 0 {
					// omit collection -> NULL
				} else {
					doc["collection"] = events[(row+part)%len(events)]
				}

				// Distinct did distribution:
				// - NULL dids
				// - empty string "" did (valid distinct value!)
				// - cross-part duplicate dids (inserted in different order per part so dict codes differ!)
				switch {
				case row%17 == 0:
					// omit did -> NULL
				case row%23 == 0:
					doc["did"] = ""
				default:
					// Deliberately reverse/permute IDs across parts so the exact same
					// did string gets different per-part dict codes!
					uid := (row + part*7) % 120
					if part%2 == 1 {
						uid = 119 - uid
					}
					doc["did"] = fmt.Sprintf("did:plc:user_%04d", uid)
				}
				return doc
			})
			defer cleanup()

			q2Filter := And(
				Eq(Field("kind"), Lit(StringValue("commit"))),
				Eq(Field("operation"), Lit(StringValue("create"))),
			)

			cases := []struct {
				name string
				plan QueryPlan
			}{
				{
					name: "q2_count_star_and_distinct_did",
					plan: QueryPlan{
						CollectionName: "bluesky",
						Filter:         q2Filter,
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "event", Expr: Field("collection")}},
							Aggs: []AggSpec{
								{Name: "count", Op: AggCountStar},
								{Name: "users", Op: AggCountDistinct, Expr: Field("did")},
							},
						},
						OrderBy: []OrderBySpec{
							{Field: "count", Desc: true},
							{Field: "event", Desc: false},
						},
					},
				},
				{
					name: "unfiltered_with_null_group_and_empty_str",
					plan: QueryPlan{
						CollectionName: "bluesky",
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "event", Expr: Field("collection")}},
							Aggs: []AggSpec{
								{Name: "users", Op: AggCountDistinct, Expr: Field("did")},
							},
						},
						OrderBy: []OrderBySpec{
							{Field: "users", Desc: true},
							{Field: "event", Desc: false},
						},
					},
				},
				{
					name: "sibling_aggs_sum_avg_minmax_dup_distinct",
					plan: QueryPlan{
						CollectionName: "bluesky",
						Filter:         q2Filter,
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "event", Expr: Field("collection")}},
							Aggs: []AggSpec{
								{Name: "cnt", Op: AggCountStar},
								{Name: "cnt_did", Op: AggCount, Expr: Field("did")},
								{Name: "u1", Op: AggCountDistinct, Expr: Field("did")},
								{Name: "u2", Op: AggCountDistinct, Expr: Field("did")},
								{Name: "sum_t", Op: AggSum, Expr: Field("time_us")},
								{Name: "min_t", Op: AggMin, Expr: Field("time_us")},
								{Name: "max_t", Op: AggMax, Expr: Field("time_us")},
								{Name: "min_did", Op: AggMin, Expr: Field("did")},
								{Name: "max_did", Op: AggMax, Expr: Field("did")},
							},
						},
						Having: Gt(Field("cnt"), Lit(Int64Value(1))),
						OrderBy: []OrderBySpec{
							{Field: "cnt", Desc: true},
							{Field: "event", Desc: false},
						},
						Limit: 5,
					},
				},
				{
					name: "same_col_dict_filter_eq",
					plan: QueryPlan{
						CollectionName: "bluesky",
						Filter:         Eq(Field("collection"), Lit(StringValue("app.bsky.feed.post"))),
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "event", Expr: Field("collection")}},
							Aggs: []AggSpec{
								{Name: "count", Op: AggCountStar},
								{Name: "users", Op: AggCountDistinct, Expr: Field("did")},
							},
						},
					},
				},
				{
					name: "same_col_dict_filter_neq_empty",
					plan: QueryPlan{
						CollectionName: "bluesky",
						Filter:         Neq(Field("collection"), Lit(StringValue(""))),
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "event", Expr: Field("collection")}},
							Aggs: []AggSpec{
								{Name: "count", Op: AggCountStar},
								{Name: "users", Op: AggCountDistinct, Expr: Field("did")},
							},
						},
						OrderBy: []OrderBySpec{
							{Field: "count", Desc: true},
							{Field: "event", Desc: false},
						},
					},
				},
				{
					name: "empty_match_filter",
					plan: QueryPlan{
						CollectionName: "bluesky",
						Filter:         Eq(Field("kind"), Lit(StringValue("nonexistent"))),
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{{Name: "event", Expr: Field("collection")}},
							Aggs: []AggSpec{
								{Name: "count", Op: AggCountStar},
								{Name: "users", Op: AggCountDistinct, Expr: Field("did")},
							},
						},
					},
				},
			}

			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					for _, w := range []int{1, 4} {
						opts := QueryOptions{
							Workers:        w,
							NullSemantics:  NullSemanticsSQL,
							MaxMemoryBytes: 64 << 20,
						}
						gotRows, hits := runPlanWithDictDistinctToggle(t, col, mgr, tc.plan, opts, false)
						if hits == 0 {
							t.Fatalf("%s (workers=%d) did not activate execColumnarDictKeyPartitionedCountDistinctString", tc.name, w)
						}
						wantRows, _ := runPlanWithDictDistinctToggle(t, col, mgr, tc.plan, opts, true)
						got := formatQueryRowsForParity(gotRows)
						want := formatQueryRowsForParity(wantRows)
						if !reflect.DeepEqual(got, want) {
							t.Fatalf("%s (workers=%d) parity mismatch:\ngot:  %v\nwant: %v", tc.name, w, got, want)
						}
					}
				})
			}

			// Tight memory budget parity (triggers compaction) + tiny budget OOM fail-closed.
			t.Run("tight_memory_budget_parity", func(t *testing.T) {
				plan := cases[0].plan
				tightOpts := QueryOptions{
					Workers:        4,
					NullSemantics:  NullSemanticsSQL,
					MaxMemoryBytes: 512 << 10,
				}
				gotRows, hits := runPlanWithDictDistinctToggle(t, col, mgr, plan, tightOpts, false)
				if hits == 0 {
					t.Fatalf("tight budget did not activate string distinct path")
				}
				wantRows, _ := runPlanWithDictDistinctToggle(t, col, mgr, plan, QueryOptions{
					Workers:        4,
					NullSemantics:  NullSemanticsSQL,
					MaxMemoryBytes: 64 << 20,
				}, true)
				if !reflect.DeepEqual(formatQueryRowsForParity(gotRows), formatQueryRowsForParity(wantRows)) {
					t.Fatalf("tight budget mismatch:\ngot:  %v\nwant: %v", formatQueryRowsForParity(gotRows), formatQueryRowsForParity(wantRows))
				}

				// Tiny 512-byte budget must fail closed with ErrMemoryLimitExceeded.
				prev := dictDistinctPartForceDisable.Swap(false)
				defer dictDistinctPartForceDisable.Store(prev)
				cp, err := Compile(col, mgr, plan, QueryOptions{
					Workers:        2,
					NullSemantics:  NullSemanticsSQL,
					MaxMemoryBytes: 512,
				})
				if err != nil {
					t.Fatalf("Compile(tiny): %v", err)
				}
				if _, err := cp.Execute(context.Background()); err != ErrMemoryLimitExceeded {
					t.Fatalf("expected ErrMemoryLimitExceeded on 512B budget, got %v", err)
				}
			})
		})
	}
}

func TestStrDistinct128Set_DuplicateAtLoadThresholdDoesNotGrow(t *testing.T) {
	var curMem, peakMem atomic.Int64
	var held int64
	// Budget fits exactly one 64-slot set (64 * 25 = 1600 bytes) and rejects any growth.
	const exactCap = int64(64 * (1 + strDistinctRecBytes))
	s, err := acquireStrDistinct128Set(64, exactCap, exactCap, &curMem, &peakMem, &held)
	if err != nil {
		t.Fatalf("acquireStrDistinct128Set: %v", err)
	}
	defer releaseStrDistinct128Set(s, &curMem, &held)

	// Fill up to exact load threshold (s.limit == 44).
	for i := 0; i < s.limit; i++ {
		ins, err := s.insertCharged(1, uint64(i+1)*0x9e3779b97f4a7c15, uint64(i+100), exactCap, &curMem, &peakMem, &held)
		if err != nil || !ins {
			t.Fatalf("insert %d: ins=%v err=%v", i, ins, err)
		}
	}
	// Re-inserting every existing entry MUST succeed without attempting to grow.
	for i := 0; i < s.limit; i++ {
		ins, err := s.insertCharged(1, uint64(i+1)*0x9e3779b97f4a7c15, uint64(i+100), exactCap, &curMem, &peakMem, &held)
		if err != nil || ins {
			t.Fatalf("duplicate insert %d at threshold: ins=%v err=%v want (false, nil)", i, ins, err)
		}
	}
	// A genuinely new entry at threshold MUST fail closed with ErrMemoryLimitExceeded.
	if _, err := s.insertCharged(1, 0xdeadbeef, 0xcafebabe, exactCap, &curMem, &peakMem, &held); err != ErrMemoryLimitExceeded {
		t.Fatalf("expected ErrMemoryLimitExceeded on new entry past exact budget, got %v", err)
	}
}

func TestDictDistinctString_HighCardinalityCrossPartDedup(t *testing.T) {
	// 4 parts * 2,500 rows = 10,000 rows, 3,000 unique dids repeated across all 4 parts.
	mgr, col, cleanup := openJSONBenchQ2Q3Collection(t, 4, 2500, true, func(part, row int) map[string]any {
		uid := (row + part*137) % 3000
		ev := "app.bsky.feed.like"
		if row%5 == 0 {
			ev = "app.bsky.feed.post"
		}
		return map[string]any{
			"kind":       "commit",
			"operation":  "create",
			"collection": ev,
			"did":        fmt.Sprintf("did:plc:%024d", uid),
			"time_us":    int64(1725494400_000_000) + int64(row)*1000,
		}
	})
	defer cleanup()

	plan := QueryPlan{
		CollectionName: "bluesky",
		Filter: And(
			Eq(Field("kind"), Lit(StringValue("commit"))),
			Eq(Field("operation"), Lit(StringValue("create"))),
		),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "event", Expr: Field("collection")}},
			Aggs: []AggSpec{
				{Name: "count", Op: AggCountStar},
				{Name: "users", Op: AggCountDistinct, Expr: Field("did")},
			},
		},
		OrderBy: []OrderBySpec{{Field: "count", Desc: true}, {Field: "event", Desc: false}},
	}
	opts := QueryOptions{Workers: 8, NullSemantics: NullSemanticsSQL, MaxMemoryBytes: 64 << 20}
	got, hits := runPlanWithDictDistinctToggle(t, col, mgr, plan, opts, false)
	if hits == 0 {
		t.Fatalf("expected string distinct path hit")
	}
	want, _ := runPlanWithDictDistinctToggle(t, col, mgr, plan, opts, true)
	if !reflect.DeepEqual(formatQueryRowsForParity(got), formatQueryRowsForParity(want)) {
		t.Fatalf("high-cardinality parity mismatch:\ngot:  %v\nwant: %v", formatQueryRowsForParity(got), formatQueryRowsForParity(want))
	}
}

func TestRadixExtractUnixMicro_ExactMathParityAndEdgeCases(t *testing.T) {
	// Boundary timestamps: positive, exact hour boundaries, zero, negative
	// sub-second and multi-hour timestamps.
	timestamps := []int64{
		0,
		1,
		999_999,
		1_000_000,
		3_599_999_999,
		3_600_000_000,
		3_600_000_001,
		86_399_999_999,
		86_400_000_000,
		86_400_000_001,
		1725494400_000_000,
		1725494400_000_000 + 23*3_600_000_000 + 59*60_000_000 + 59_999_999,
		// Negative timestamps: DIV truncates toward zero while fromUnixTimestamp64Micro floors!
		-1,
		-500_000,
		-999_999,
		-1_000_000,
		-1_000_001,
		-3_599_999_999,
		-3_600_000_000,
		-3_600_000_001,
		-86_399_999_999,
		-86_400_000_000,
		-86_400_000_001,
		-62135596800 * 1_000_000, // 0001-01-01 00:00:00 UTC
	}

	// Verify the exact divergence between DIV(us, 1e6) and fromUnixTimestamp64Micro(us) on -500_000:
	if hDiv, isNull, fb := evalRadixExtractInt64Transformed(extractFieldHour, radixExtractIntDiv1e6PGTS, -500_000); isNull || fb || hDiv != 0 {
		t.Fatalf("DIV(-500_000, 1e6) hour=%d isNull=%v fb=%v want 0", hDiv, isNull, fb)
	}
	if hMicro, isNull, fb := evalRadixExtractInt64Transformed(extractFieldHour, radixExtractIntUnixMicro, -500_000); isNull || fb || hMicro != 23 {
		t.Fatalf("fromUnixTimestamp64Micro(-500_000) hour=%d isNull=%v fb=%v want 23", hMicro, isNull, fb)
	}

	// Build a multi-part bluesky collection containing all boundary timestamps plus NULLs.
	events := []string{"app.bsky.feed.post", "app.bsky.feed.repost", "app.bsky.feed.like"}
	rowsPerPart := len(timestamps) + 3
	mgr, col, cleanup := openJSONBenchQ2Q3Collection(t, 2, rowsPerPart, true, func(part, row int) map[string]any {
		doc := map[string]any{
			"kind":       "commit",
			"operation":  "create",
			"collection": events[(row+part)%len(events)],
			"did":        fmt.Sprintf("did:plc:u%d", row),
		}
		switch {
		case row == len(timestamps):
			// NULL time_us
		case row == len(timestamps)+1:
			// NULL collection
			delete(doc, "collection")
			doc["time_us"] = timestamps[0]
		case row == len(timestamps)+2:
			// Filtered-out event
			doc["collection"] = "app.bsky.graph.follow"
			doc["time_us"] = timestamps[1]
		default:
			doc["time_us"] = timestamps[row]
		}
		return doc
	})
	defer cleanup()

	q3Filter := And(
		And(
			Eq(Field("kind"), Lit(StringValue("commit"))),
			Eq(Field("operation"), Lit(StringValue("create"))),
		),
		In(Field("collection"),
			StringValue("app.bsky.feed.post"),
			StringValue("app.bsky.feed.repost"),
			StringValue("app.bsky.feed.like"),
		),
	)

	makeQ3Plan := func(hourExpr *Expr) QueryPlan {
		return QueryPlan{
			CollectionName: "bluesky",
			Filter:         q3Filter,
			PreProject: []NamedExpr{
				{Name: "event", Expr: Field("collection")},
				{Name: "hour_of_day", Expr: hourExpr},
			},
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{
					{Name: "event", Expr: Field("event")},
					{Name: "hour_of_day", Expr: Field("hour_of_day")},
				},
				Aggs: []AggSpec{
					{Name: "count", Op: AggCountStar},
				},
			},
			OrderBy: []OrderBySpec{
				{Field: "hour_of_day", Desc: false},
				{Field: "event", Desc: false},
			},
		}
	}

	exprCases := []struct {
		name      string
		expr      *Expr
		wantRadix bool
	}{
		{
			name:      "extract_hour_to_timestamp_div_1e6",
			expr:      Call("EXTRACT", Lit(StringValue("hour")), Call("TO_TIMESTAMP", Call("DIV", Field("time_us"), Lit(Int64Value(1_000_000))))),
			wantRadix: true,
		},
		{
			name:      "extract_minute_to_timestamp_intdiv_1e6",
			expr:      Call("EXTRACT", Lit(StringValue("minute")), Call("TO_TIMESTAMP", Call("INTDIV", Field("time_us"), Lit(Int64Value(1_000_000))))),
			wantRadix: true,
		},
		{
			name:      "extract_hour_fromUnixTimestamp64Micro",
			expr:      Call("EXTRACT", Lit(StringValue("hour")), Call("fromUnixTimestamp64Micro", Field("time_us"))),
			wantRadix: true,
		},
		{
			name:      "toHour_fromUnixTimestamp64Micro",
			expr:      Call("toHour", Call("fromUnixTimestamp64Micro", Field("time_us"))),
			wantRadix: true,
		},
		{
			name:      "toHour_to_timestamp_div_1e6",
			expr:      Call("toHour", Call("TO_TIMESTAMP", Call("DIV", Field("time_us"), Lit(Int64Value(1_000_000))))),
			wantRadix: true,
		},
		{
			// Float division MUST NOT falsely match radix rewrite (rounds differently at .999999!).
			name:      "extract_hour_to_timestamp_float_div_no_radix",
			expr:      Call("EXTRACT", Lit(StringValue("hour")), Call("TO_TIMESTAMP", &Expr{Kind: ExprBinary, BinOp: OpDiv, Left: Field("time_us"), Right: Lit(Float64Value(1_000_000))})),
			wantRadix: false,
		},
	}

	for _, tc := range exprCases {
		t.Run(tc.name, func(t *testing.T) {
			plan := makeQ3Plan(tc.expr)
			opts := QueryOptions{Workers: 4, NullSemantics: NullSemanticsSQL}

			// Check radix plan compilation match.
			cpRadix, err := Compile(col, mgr, plan, opts)
			if err != nil {
				t.Fatalf("Compile(radix): %v", err)
			}
			_, matched := cpRadix.compileRadixGroupByPlan()
			if matched != tc.wantRadix {
				t.Fatalf("%s compileRadixGroupByPlan matched=%v want %v", tc.name, matched, tc.wantRadix)
			}

			gotRes, err := cpRadix.Execute(context.Background())
			if err != nil {
				t.Fatalf("Execute(radix): %v", err)
			}

			// Compare against general interpreter with radix forced off.
			prevHooks := radixTestHooks.Swap(&radixSpillTestHooks{forceDisable: true})
			cpGen, err := Compile(col, mgr, plan, opts)
			if err != nil {
				radixTestHooks.Store(prevHooks)
				t.Fatalf("Compile(general): %v", err)
			}
			wantRes, err := cpGen.Execute(context.Background())
			radixTestHooks.Store(prevHooks)
			if err != nil {
				t.Fatalf("Execute(general): %v", err)
			}

			got := formatQueryRowsForParity(gotRes.Rows)
			want := formatQueryRowsForParity(wantRes.Rows)
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("%s radix vs general mismatch:\ngot:  %v\nwant: %v", tc.name, got, want)
			}
		})
	}

	// Out-of-range PostgreSQL to_timestamp value (math.MinInt64) must fall back and
	// return the exact interpreter error instead of silently computing a wrong hour.
	t.Run("out_of_range_pg_to_timestamp_errors_identically", func(t *testing.T) {
		oobMgr, oobCol, oobCleanup := openJSONBenchQ2Q3Collection(t, 1, 2, true, func(_, row int) map[string]any {
			ts := int64(1725494400_000_000)
			if row == 1 {
				ts = math.MinInt64
			}
			return map[string]any{
				"kind":       "commit",
				"operation":  "create",
				"collection": "app.bsky.feed.post",
				"did":        "did:plc:oob",
				"time_us":    ts,
			}
		})
		defer oobCleanup()

		plan := makeQ3Plan(Call("EXTRACT", Lit(StringValue("hour")), Call("TO_TIMESTAMP", Call("DIV", Field("time_us"), Lit(Int64Value(1_000_000))))))
		opts := QueryOptions{Workers: 2, NullSemantics: NullSemanticsSQL}
		cp, err := Compile(oobCol, oobMgr, plan, opts)
		if err != nil {
			t.Fatalf("Compile(oob): %v", err)
		}
		if _, err := cp.Execute(context.Background()); err == nil || !strings.Contains(err.Error(), "out of range") {
			t.Fatalf("expected out of range error on math.MinInt64 TO_TIMESTAMP(DIV), got %v", err)
		}
	})

	// Unordered LIMIT with a plain leading integer key and secondary TO_TIMESTAMP(DIV)
	// extract key MUST NOT hide an out-of-range timestamp in a non-sampled bucket.
	t.Run("unordered_limit_does_not_hide_out_of_range_pg_to_timestamp", func(t *testing.T) {
		dir := t.TempDir()
		d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: dir})
		if err != nil {
			t.Fatalf("open db: %v", err)
		}
		defer func() {
			_ = d.Close()
			cleanupDB()
		}()
		mgrLim := collections.NewCollectionManager(d)
		defer func() { _ = mgrLim.Close() }()
		var colOpts collections.CollectionOptions
		if err := json.Unmarshal([]byte(`{
			"document_format":"json",
			"primary_layout":"column_shredded",
			"column_store":{
				"enabled":true,
				"retained_payload":"non-column",
				"profile_support":"benchmark-relaxed",
				"columns":[
					{"name":"bucket","path":"bucket","value_type":"int64","owner":"typed_column_part"},
					{"name":"time_us","path":"time_us","value_type":"int64","owner":"typed_column_part"}
				]
			}
		}`), &colOpts); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		if _, err := mgrLim.CreateCollection(&collections.CollectionMeta{Name: "lim_ts", Options: colOpts}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		colLim, err := mgrLim.OpenCollection("lim_ts")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		// Part 0: 64 valid distinct buckets (ample to satisfy LIMIT 1 during sampling).
		// Part 1: contains an out-of-range math.MinInt64 timestamp in bucket 999.
		for p := 0; p < 2; p++ {
			ids := make([][]byte, 64)
			docs := make([][]byte, 64)
			for i := 0; i < 64; i++ {
				ids[i] = []byte(fmt.Sprintf("%02d-%04d", p, i))
				bucket := int64(p*1000 + i)
				ts := int64(1725494400_000_000) + int64(i)*3_600_000_000
				if p == 1 && i == 63 {
					ts = math.MinInt64
				}
				docs[i] = []byte(fmt.Sprintf(`{"bucket":%d,"time_us":%d}`, bucket, ts))
			}
			if _, err := colLim.InsertBatch(ids, docs); err != nil {
				t.Fatalf("InsertBatch part %d: %v", p, err)
			}
		}

		limPlan := QueryPlan{
			CollectionName: "lim_ts",
			PreProject: []NamedExpr{
				{Name: "bucket", Expr: Field("bucket")},
				{Name: "hour_of_day", Expr: Call("EXTRACT", Lit(StringValue("hour")), Call("TO_TIMESTAMP", Call("DIV", Field("time_us"), Lit(Int64Value(1_000_000)))))},
			},
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{
					{Name: "bucket", Expr: Field("bucket")},
					{Name: "hour_of_day", Expr: Field("hour_of_day")},
				},
				Aggs: []AggSpec{{Name: "count", Op: AggCountStar}},
			},
			Limit: 1, // Unordered LIMIT!
		}
		cpLim, err := Compile(colLim, mgrLim, limPlan, QueryOptions{Workers: 4, NullSemantics: NullSemanticsSQL})
		if err != nil {
			t.Fatalf("Compile(lim): %v", err)
		}
		rplan, ok := cpLim.compileRadixGroupByPlan()
		if !ok || !rplan.hasFallibleExtract {
			t.Fatalf("expected radix plan with hasFallibleExtract=true, got ok=%v plan=%+v", ok, rplan)
		}
		if _, err := cpLim.Execute(context.Background()); err == nil || !strings.Contains(err.Error(), "out of range") {
			t.Fatalf("unordered LIMIT hid out-of-range TO_TIMESTAMP(DIV) error: got %v", err)
		}
	})

	// Valid extended-year PostgreSQL timestamps (e.g. 10000-01-01, -4000-01-01) must
	// execute natively in radix without falling back or double-charging MaxScanDocs.
	t.Run("extended_year_pg_to_timestamp_no_rescan", func(t *testing.T) {
		extPGVals := []int64{
			253402300800 * 1_000_000,  // 10000-01-01 00:00:00 UTC
			253402304400 * 1_000_000,  // 10000-01-01 01:00:00 UTC
			-200000000000 * 1_000_000, // valid BC year inside [pgTimestampMinUnixSec, pgTimestampEndUnixSec)
		}
		extMgr, extCol, extCleanup := openJSONBenchQ2Q3Collection(t, 1, len(extPGVals), true, func(_, row int) map[string]any {
			return map[string]any{
				"kind":       "commit",
				"operation":  "create",
				"collection": "app.bsky.feed.post",
				"did":        "did:plc:extpg",
				"time_us":    extPGVals[row],
			}
		})
		defer extCleanup()

		plan := makeQ3Plan(Call("EXTRACT", Lit(StringValue("hour")), Call("TO_TIMESTAMP", Call("DIV", Field("time_us"), Lit(Int64Value(1_000_000))))))
		// Exact single-pass MaxScanDocs cap: if radix aborted and rescanned, this would return ErrScanLimitExceeded!
		opts := QueryOptions{Workers: 2, NullSemantics: NullSemanticsSQL, MaxScanDocs: int64(len(extPGVals))}
		cpRadix, err := Compile(extCol, extMgr, plan, opts)
		if err != nil {
			t.Fatalf("Compile(extPG radix): %v", err)
		}
		gotRes, err := cpRadix.Execute(context.Background())
		if err != nil {
			t.Fatalf("Execute(extPG radix with exact MaxScanDocs): %v", err)
		}
		prevHooks := radixTestHooks.Swap(&radixSpillTestHooks{forceDisable: true})
		cpGen, err := Compile(extCol, extMgr, plan, opts)
		if err != nil {
			radixTestHooks.Store(prevHooks)
			t.Fatalf("Compile(extPG gen): %v", err)
		}
		wantRes, err := cpGen.Execute(context.Background())
		radixTestHooks.Store(prevHooks)
		if err != nil {
			t.Fatalf("Execute(extPG gen): %v", err)
		}
		if !reflect.DeepEqual(formatQueryRowsForParity(gotRes.Rows), formatQueryRowsForParity(wantRes.Rows)) {
			t.Fatalf("extended year PG mismatch:\ngot:  %v\nwant: %v", formatQueryRowsForParity(gotRes.Rows), formatQueryRowsForParity(wantRes.Rows))
		}
	})

	// Extreme int64 values on fromUnixTimestamp64Micro (math.MinInt64, math.MaxInt64) must match interpreter.
	t.Run("extreme_unix_micro_parity", func(t *testing.T) {
		extVals := []int64{math.MinInt64, math.MinInt64 + 1, math.MaxInt64 - 1, math.MaxInt64}
		extMgr, extCol, extCleanup := openJSONBenchQ2Q3Collection(t, 1, len(extVals), true, func(_, row int) map[string]any {
			return map[string]any{
				"kind":       "commit",
				"operation":  "create",
				"collection": "app.bsky.feed.post",
				"did":        "did:plc:ext",
				"time_us":    extVals[row],
			}
		})
		defer extCleanup()

		plan := makeQ3Plan(Call("EXTRACT", Lit(StringValue("hour")), Call("fromUnixTimestamp64Micro", Field("time_us"))))
		opts := QueryOptions{Workers: 2, NullSemantics: NullSemanticsSQL}
		cpRadix, err := Compile(extCol, extMgr, plan, opts)
		if err != nil {
			t.Fatalf("Compile(ext radix): %v", err)
		}
		gotRes, err := cpRadix.Execute(context.Background())
		if err != nil {
			t.Fatalf("Execute(ext radix): %v", err)
		}
		prevHooks := radixTestHooks.Swap(&radixSpillTestHooks{forceDisable: true})
		cpGen, err := Compile(extCol, extMgr, plan, opts)
		if err != nil {
			radixTestHooks.Store(prevHooks)
			t.Fatalf("Compile(ext gen): %v", err)
		}
		wantRes, err := cpGen.Execute(context.Background())
		radixTestHooks.Store(prevHooks)
		if err != nil {
			t.Fatalf("Execute(ext gen): %v", err)
		}
		got := formatQueryRowsForParity(gotRes.Rows)
		want := formatQueryRowsForParity(wantRes.Rows)
		sort.Strings(got)
		sort.Strings(want)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("extreme unix micro mismatch:\ngot:  %v\nwant: %v", got, want)
		}
	})
}

func openJSONBenchABFixture(b *testing.B) (*collections.CollectionManager, *collections.Collection, func()) {
	b.Helper()
	// 8 parts * 25,000 rows = 200,000 rows, ~40,000 unique dids across parts, 10 collections.
	const baseUS int64 = 1725494400_000_000
	events := []string{
		"app.bsky.feed.like",
		"app.bsky.feed.like",
		"app.bsky.feed.like",
		"app.bsky.feed.like",
		"app.bsky.feed.post",
		"app.bsky.feed.post",
		"app.bsky.feed.repost",
		"app.bsky.graph.follow",
		"app.bsky.graph.block",
		"app.bsky.actor.profile",
	}
	return openJSONBenchQ2Q3Collection(b, 8, 25_000, true, func(part, row int) map[string]any {
		gid := part*25_000 + row
		uid := (gid*2654435761 ^ (part * 1009)) % 40_000
		if uid < 0 {
			uid = -uid
		}
		kind := "commit"
		op := "create"
		if row%20 == 0 {
			op = "delete"
		} else if row%31 == 0 {
			kind = "identity"
		}
		return map[string]any{
			"kind":       kind,
			"operation":  op,
			"collection": events[gid%len(events)],
			"did":        fmt.Sprintf("did:plc:%024d", uid),
			"time_us":    baseUS + int64(gid%86400)*1_000_000 + int64(row%1_000_000),
		}
	})
}

func BenchmarkJSONBenchQ2_StringCountDistinct_AB(b *testing.B) {
	mgr, col, cleanup := openJSONBenchABFixture(b)
	defer cleanup()

	plan := QueryPlan{
		CollectionName: "bluesky",
		Filter: And(
			Eq(Field("kind"), Lit(StringValue("commit"))),
			Eq(Field("operation"), Lit(StringValue("create"))),
		),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "event", Expr: Field("collection")}},
			Aggs: []AggSpec{
				{Name: "count", Op: AggCountStar},
				{Name: "users", Op: AggCountDistinct, Expr: Field("did")},
			},
		},
		OrderBy: []OrderBySpec{
			{Field: "count", Desc: true},
			{Field: "event", Desc: false},
		},
	}
	opts := QueryOptions{Workers: 8, NullSemantics: NullSemanticsSQL, MaxMemoryBytes: 128 << 20}
	ctx := context.Background()

	for _, tc := range []struct {
		name    string
		disable bool
	}{
		{"before_general", true},
		{"after_dict_distinct_128", false},
	} {
		b.Run(tc.name, func(b *testing.B) {
			prev := dictDistinctPartForceDisable.Swap(tc.disable)
			defer dictDistinctPartForceDisable.Store(prev)
			cp, err := Compile(col, mgr, plan, opts)
			if err != nil {
				b.Fatalf("Compile: %v", err)
			}
			// Warm once outside timed loop.
			if _, err := cp.Execute(ctx); err != nil {
				b.Fatalf("warm Execute: %v", err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				res, err := cp.Execute(ctx)
				if err != nil {
					b.Fatalf("Execute: %v", err)
				}
				if len(res.Rows) == 0 {
					b.Fatalf("empty result")
				}
			}
		})
	}
}

func BenchmarkJSONBenchQ3_ExtractHourDivMicro_AB(b *testing.B) {
	mgr, col, cleanup := openJSONBenchABFixture(b)
	defer cleanup()

	plan := QueryPlan{
		CollectionName: "bluesky",
		Filter: And(
			And(
				Eq(Field("kind"), Lit(StringValue("commit"))),
				Eq(Field("operation"), Lit(StringValue("create"))),
			),
			In(Field("collection"),
				StringValue("app.bsky.feed.post"),
				StringValue("app.bsky.feed.repost"),
				StringValue("app.bsky.feed.like"),
			),
		),
		PreProject: []NamedExpr{
			{Name: "event", Expr: Field("collection")},
			{Name: "hour_of_day", Expr: Call("EXTRACT", Lit(StringValue("hour")), Call("TO_TIMESTAMP", Call("DIV", Field("time_us"), Lit(Int64Value(1_000_000)))))},
		},
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "event", Expr: Field("event")},
				{Name: "hour_of_day", Expr: Field("hour_of_day")},
			},
			Aggs: []AggSpec{
				{Name: "count", Op: AggCountStar},
			},
		},
		OrderBy: []OrderBySpec{
			{Field: "hour_of_day", Desc: false},
			{Field: "event", Desc: false},
		},
	}
	opts := QueryOptions{Workers: 8, NullSemantics: NullSemanticsSQL, MaxMemoryBytes: 128 << 20}
	ctx := context.Background()

	for _, tc := range []struct {
		name         string
		disableRadix bool
	}{
		{"before_general", true},
		{"after_radix_extract_hour", false},
	} {
		b.Run(tc.name, func(b *testing.B) {
			var prev *radixSpillTestHooks
			if tc.disableRadix {
				prev = radixTestHooks.Swap(&radixSpillTestHooks{forceDisable: true})
			} else {
				prev = radixTestHooks.Swap(nil)
			}
			defer radixTestHooks.Store(prev)
			cp, err := Compile(col, mgr, plan, opts)
			if err != nil {
				b.Fatalf("Compile: %v", err)
			}
			if _, err := cp.Execute(ctx); err != nil {
				b.Fatalf("warm Execute: %v", err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				res, err := cp.Execute(ctx)
				if err != nil {
					b.Fatalf("Execute: %v", err)
				}
				if len(res.Rows) == 0 {
					b.Fatalf("empty result")
				}
			}
		})
	}
}
