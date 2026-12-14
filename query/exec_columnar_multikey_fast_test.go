package query

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

type mkTestFixture struct {
	mgr     *collections.CollectionManager
	rowCol  *collections.Collection
	colCol  *collections.Collection
	cleanup func()
}

func openMKTestFixture(tb testing.TB, parts, rowsPerPart int, sorted bool, withNullsAndMissing bool, deleteEvery int) *mkTestFixture {
	tb.Helper()
	opts := treedb.OptionsFor(treedb.ProfileDurable, tb.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		tb.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "events_row",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("create row col: %v", err)
	}

	sortKeyJSON := ""
	if sorted {
		sortKeyJSON = `,
			"sort_key": [
				{"column": "tenant_id"},
				{"column": "day_num"}
			]`
	}
	colJSON := fmt.Sprintf(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "tenant_id", "path": "tenant_id", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "day_num", "path": "day_num", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "flag_a", "path": "flag_a", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "flag_b", "path": "flag_b", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "cond_a", "path": "cond_a", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "cond_b", "path": "cond_b", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "k_int1", "path": "k_int1", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "k_int2", "path": "k_int2", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "k_int3", "path": "k_int3", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "k_bool", "path": "k_bool", "value_type": "bool", "nullable": true, "owner": "typed_column_part"},
				{"name": "path_url", "path": "path_url", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"},
				{"name": "ref_url", "path": "ref_url", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"},
				{"name": "flat_tag", "path": "flat_tag", "value_type": "string", "dictionary": false, "nullable": true, "owner": "typed_column_part"},
				{"name": "metric_i", "path": "metric_i", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "metric_f", "path": "metric_f", "value_type": "double", "nullable": true, "owner": "typed_column_part"}
			]%s
		}
	}`, sortKeyJSON)
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(colJSON), &colOpts); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "events_col", Options: colOpts}); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("create col col: %v", err)
	}
	rowCol, _ := mgr.OpenCollection("events_row")
	colCol, _ := mgr.OpenCollection("events_col")

	var deleteIDs [][]byte
	for p := 0; p < parts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			gid := p*rowsPerPart + i
			id := []byte(fmt.Sprintf("p%02d-r%06d", p, i))
			ids[i] = id
			if deleteEvery > 0 && gid%deleteEvery == 0 {
				deleteIDs = append(deleteIDs, id)
			}

			var tenantID, dayNum, flagA, flagB int64
			switch {
			case p == 0 && parts >= 4:
				// Completely pruned part for tenant_id == 62.
				tenantID = 11
				dayNum = 10
				flagA = 0
				flagB = 0
			case p == 1 && parts >= 4:
				// Boundary straddling part (mixed tenant_id, day_num, flags).
				if i%3 == 0 {
					tenantID = 61
				} else {
					tenantID = 62
				}
				dayNum = int64(1 + (i % 40))
				flagA = int64(i % 2)
				flagB = int64((i / 2) % 2)
			default:
				// Always-true part for tenant_id=62, day_num in [10, 25], flag_a=0, flag_b=0.
				tenantID = 62
				dayNum = int64(10 + (i % 16))
				flagA = 0
				flagB = 0
			}

			doc := map[string]any{
				"tenant_id": tenantID,
				"day_num":   dayNum,
				"flag_a":    flagA,
				"flag_b":    flagB,
				"k_int2":    int64(gid % 11),
				"k_int3":    int64((gid / 3) % 7),
			}

			if withNullsAndMissing {
				switch gid % 9 {
				case 0:
					doc["cond_a"] = int64(0)
					doc["cond_b"] = int64(0)
				case 1:
					doc["cond_a"] = int64(0)
					doc["cond_b"] = nil // SQL NULL
				case 2:
					// cond_a missing, cond_b = 0
					doc["cond_b"] = int64(0)
				case 3:
					doc["cond_a"] = int64(1)
					doc["cond_b"] = int64(0)
				case 4:
					doc["cond_a"] = int64(0)
					doc["cond_b"] = int64(2)
				default:
					doc["cond_a"] = int64(0)
					doc["cond_b"] = int64(0)
				}

				switch gid % 7 {
				case 0:
					doc["k_int1"] = nil
				case 1:
					// missing k_int1
				default:
					doc["k_int1"] = int64(gid % 5)
				}

				switch gid % 5 {
				case 0:
					doc["k_bool"] = nil
				case 1:
					// missing k_bool
				default:
					doc["k_bool"] = (gid % 2) == 0
				}

				switch gid % 13 {
				case 0:
					doc["path_url"] = nil
				case 1:
					// missing path_url
				case 2:
					doc["path_url"] = ""
				default:
					doc["path_url"] = fmt.Sprintf("https://example.org/p/%d", gid%29)
				}

				switch gid % 11 {
				case 0:
					doc["ref_url"] = nil
				case 1:
					// missing ref_url
				case 2:
					doc["ref_url"] = ""
				default:
					doc["ref_url"] = fmt.Sprintf("https://ref.example.net/r/%d", gid%19)
				}

				switch gid % 8 {
				case 0:
					doc["flat_tag"] = nil
				case 1:
					doc["flat_tag"] = ""
				default:
					doc["flat_tag"] = fmt.Sprintf("tag_%d", gid%6)
				}

				switch gid % 6 {
				case 0:
					doc["metric_i"] = nil
				case 1:
					// missing metric_i
				default:
					doc["metric_i"] = int64((gid % 200) - 50)
				}

				switch gid % 7 {
				case 0:
					doc["metric_f"] = nil
				default:
					doc["metric_f"] = float64(gid%100)*0.5 - 12.25
				}
			} else {
				doc["cond_a"] = int64(gid % 3)
				doc["cond_b"] = int64((gid / 3) % 2)
				doc["k_int1"] = int64(gid % 17)
				doc["k_bool"] = (gid % 2) == 0
				doc["path_url"] = fmt.Sprintf("https://example.org/item/%d", gid%64)
				doc["ref_url"] = fmt.Sprintf("https://ref.example.net/src/%d", gid%32)
				doc["flat_tag"] = fmt.Sprintf("tag_%d", gid%12)
				doc["metric_i"] = int64((gid % 500) - 100)
				doc["metric_f"] = float64(gid%100) * 1.25
			}

			raw, err := json.Marshal(doc)
			if err != nil {
				tb.Fatalf("marshal doc: %v", err)
			}
			docs[i] = raw
		}
		for _, col := range []*collections.Collection{rowCol, colCol} {
			if _, err := col.InsertBatch(ids, docs); err != nil {
				tb.Fatalf("InsertBatch %s: %v", col.Name(), err)
			}
			if err := col.Flush(); err != nil {
				tb.Fatalf("Flush %s: %v", col.Name(), err)
			}
		}
	}

	if len(deleteIDs) > 0 {
		for _, col := range []*collections.Collection{rowCol, colCol} {
			for _, id := range deleteIDs {
				if err := col.Delete(id); err != nil {
					tb.Fatalf("Delete %s: %v", col.Name(), err)
				}
			}
			if err := col.Flush(); err != nil {
				tb.Fatalf("Flush after delete %s: %v", col.Name(), err)
			}
		}
	}

	return &mkTestFixture{
		mgr:    mgr,
		rowCol: rowCol,
		colCol: colCol,
		cleanup: func() {
			_ = mgr.Close()
			_ = cleanupDB()
		},
	}
}

func assertMKRowsParity(t *testing.T, label string, got, want []Row) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: row count mismatch: got %d, want %d", label, len(got), len(want))
	}
	for i := range want {
		if len(got[i].Values) != len(want[i].Values) {
			t.Fatalf("%s: row %d col count mismatch: got %d, want %d", label, i, len(got[i].Values), len(want[i].Values))
		}
		for j := range want[i].Values {
			gv := got[i].Values[j]
			wv := want[i].Values[j]
			if gv.Kind == KindFloat64 && wv.Kind == KindFloat64 {
				if math.IsNaN(gv.F64) && math.IsNaN(wv.F64) {
					continue
				}
				diff := math.Abs(gv.F64 - wv.F64)
				tol := 1e-9 * math.Max(1.0, math.Abs(wv.F64))
				if diff > tol {
					t.Fatalf("%s: row %d col %d float mismatch: got %v, want %v", label, i, j, gv.F64, wv.F64)
				}
				continue
			}
			if !reflect.DeepEqual(gv, wv) {
				t.Fatalf("%s: row %d col %d mismatch:\n  got:  %#v\n  want: %#v", label, i, j, gv, wv)
			}
		}
	}
}

func runMKParityCase(t *testing.T, fx *mkTestFixture, name string, plan QueryPlan, opts QueryOptions, expectFastHit bool) {
	t.Helper()
	t.Run(name, func(t *testing.T) {
		ctx := context.Background()

		rowCompiled, err := Compile(fx.rowCol, fx.mgr, plan, opts)
		if err != nil {
			t.Fatalf("compile row: %v", err)
		}
		wantRes, err := rowCompiled.Execute(ctx)
		if err != nil {
			t.Fatalf("exec row: %v", err)
		}

		// Columnar generic fallback (multi-key fast disabled).
		multiKeyFastForceDisable.Store(true)
		colFallbackCompiled, err := Compile(fx.colCol, fx.mgr, plan, opts)
		if err != nil {
			multiKeyFastForceDisable.Store(false)
			t.Fatalf("compile col fallback: %v", err)
		}
		fallbackRes, err := colFallbackCompiled.Execute(ctx)
		multiKeyFastForceDisable.Store(false)
		if err != nil {
			t.Fatalf("exec col fallback: %v", err)
		}

		// Columnar multi-key fast path.
		beforeHits := multiKeyFastExecHits.Load()
		colFastCompiled, err := Compile(fx.colCol, fx.mgr, plan, opts)
		if err != nil {
			t.Fatalf("compile col fast: %v", err)
		}
		gotRes, err := colFastCompiled.Execute(ctx)
		if err != nil {
			t.Fatalf("exec col fast: %v", err)
		}
		afterHits := multiKeyFastExecHits.Load()

		if expectFastHit && afterHits <= beforeHits {
			t.Fatalf("%s: expected tryExecColumnarMultiKeyGroupBy to execute, but hit counter stayed %d", name, afterHits)
		}
		if expectFastHit {
			if gotRes.Stats.PrimaryDocsRead != 0 || gotRes.Stats.FullDocsMaterialized != 0 {
				t.Fatalf("%s: expected 0 primary/full docs read, got primary=%d full=%d", name, gotRes.Stats.PrimaryDocsRead, gotRes.Stats.FullDocsMaterialized)
			}
		}

		assertMKRowsParity(t, name+" vs row", gotRes.Rows, wantRes.Rows)
		assertMKRowsParity(t, name+" vs col-fallback", gotRes.Rows, fallbackRes.Rows)
	})
}

func mkAnd(exprs ...*Expr) *Expr {
	out := exprs[0]
	for _, e := range exprs[1:] {
		out = And(out, e)
	}
	return out
}

func TestColumnarMultiKeyGroupBy_ParityComprehensive(t *testing.T) {
	fx := openMKTestFixture(t, 5, 600, true, true, 0)
	defer fx.cleanup()

	baseOpts := QueryOptions{
		NullSemantics: NullSemanticsSQL,
		Workers:       4,
	}

	// 1. Multi-key CASE WHEN inline in GroupBy.Keys with range + equality filters,
	//    PreFilterGranule, FilterOnlyColumns, always-true parts, and ORDER BY + LIMIT + OFFSET.
	runMKParityCase(t, fx, "case_when_inline_filtered_limit_offset", QueryPlan{
		Filter: mkAnd(
			Eq(Field("tenant_id"), Lit(Int64Value(62))),
			Gte(Field("day_num"), Lit(Int64Value(10))),
			Lte(Field("day_num"), Lit(Int64Value(25))),
			Eq(Field("flag_a"), Lit(Int64Value(0))),
			Eq(Field("flag_b"), Lit(Int64Value(0))),
		),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "url", Expr: Field("path_url")},
				{Name: "k1", Expr: Field("k_int1")},
				{
					Name: "src",
					Expr: Call("CASE",
						And(Eq(Field("cond_a"), Lit(Int64Value(0))), Eq(Field("cond_b"), Lit(Int64Value(0)))),
						Field("ref_url"),
						Lit(StringValue("")),
					),
				},
			},
			Aggs: []AggSpec{
				{Name: "views", Op: AggCountStar},
			},
		},
		OrderBy: []OrderBySpec{
			{Field: "views", Desc: true},
			{Field: "url", Desc: false, NullsLast: true},
			{Field: "k1", Desc: false, NullsLast: true},
			{Field: "src", Desc: false, NullsLast: true},
		},
		Limit:  15,
		Offset: 5,
	}, baseOpts, true)

	// 2. Multi-key CASE WHEN via PreProject alias, multi-branch WHEN + ELSE NULL (omitted ELSE).
	runMKParityCase(t, fx, "case_when_preproject_multibranch_null_else", QueryPlan{
		Filter: Eq(Field("tenant_id"), Lit(Int64Value(62))),
		PreProject: []NamedExpr{
			{
				Name: "src_alias",
				Expr: Call("CASE",
					And(Eq(Field("cond_a"), Lit(Int64Value(0))), Eq(Field("cond_b"), Lit(Int64Value(0)))),
					Field("ref_url"),
					Or(Eq(Field("cond_a"), Lit(Int64Value(1))), IsNull(Field("cond_b"))),
					Lit(StringValue("fallback_branch")),
				),
			},
			{
				Name: "bucket_alias",
				Expr: Call("CASE",
					Not(Eq(Field("cond_a"), Lit(Int64Value(0)))),
					Field("k_int2"),
					Lit(Int64Value(-1)),
				),
			},
		},
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "src", Expr: Field("src_alias")},
				{Name: "bucket", Expr: Field("bucket_alias")},
				{Name: "flag", Expr: Field("k_bool")},
			},
			Aggs: []AggSpec{
				{Name: "c", Op: AggCountStar},
				{Name: "ci", Op: AggCount, Expr: Field("metric_i")},
				{Name: "cs", Op: AggCount, Expr: Field("path_url")},
				{Name: "si", Op: AggSum, Expr: Field("metric_i")},
				{Name: "ai", Op: AggAvg, Expr: Field("metric_i")},
				{Name: "mni", Op: AggMin, Expr: Field("metric_i")},
				{Name: "mxi", Op: AggMax, Expr: Field("metric_i")},
			},
		},
		OrderBy: []OrderBySpec{
			{Field: "c", Desc: true},
			{Field: "src", Desc: false, NullsLast: true},
			{Field: "bucket", Desc: false, NullsLast: true},
			{Field: "flag", Desc: false, NullsLast: true},
		},
	}, baseOpts, true)

	// 3. 3+ integer keys + 2 string keys (dict + flat string) + float aggregates + HAVING.
	runMKParityCase(t, fx, "many_keys_int_dict_flat_float_aggs_having", QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "k1", Expr: Field("k_int1")},
				{Name: "k2", Expr: Field("k_int2")},
				{Name: "k3", Expr: Field("k_int3")},
				{Name: "u", Expr: Field("path_url")},
				{Name: "t", Expr: Field("flat_tag")},
			},
			Aggs: []AggSpec{
				{Name: "c", Op: AggCountStar},
				{Name: "sf", Op: AggSum, Expr: Field("metric_f")},
				{Name: "af", Op: AggAvg, Expr: Field("metric_f")},
				{Name: "mnf", Op: AggMin, Expr: Field("metric_f")},
				{Name: "mxf", Op: AggMax, Expr: Field("metric_f")},
				{Name: "s_arith", Op: AggSum, Expr: Bin(OpAdd, Field("k_int2"), Lit(Int64Value(10)))},
			},
		},
		Having: Gte(Field("c"), Lit(Int64Value(2))),
		OrderBy: []OrderBySpec{
			{Field: "c", Desc: true},
			{Field: "k1", Desc: false, NullsLast: false},
			{Field: "k2", Desc: false, NullsLast: false},
			{Field: "k3", Desc: false, NullsLast: false},
			{Field: "u", Desc: false, NullsLast: false},
			{Field: "t", Desc: false, NullsLast: false},
		},
		Limit: 50,
	}, baseOpts, true)

	// 4. >8 group keys (verifies multi-byte null bitmask: nullBytes == 2).
	runMKParityCase(t, fx, "nine_keys_multibyte_nullmask", QueryPlan{
		Filter: Eq(Field("tenant_id"), Lit(Int64Value(62))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "g0", Expr: Field("k_int1")},
				{Name: "g1", Expr: Field("k_int2")},
				{Name: "g2", Expr: Field("k_int3")},
				{Name: "g3", Expr: Field("k_bool")},
				{Name: "g4", Expr: Field("cond_a")},
				{Name: "g5", Expr: Field("cond_b")},
				{Name: "g6", Expr: Field("flag_a")},
				{Name: "g7", Expr: Field("flat_tag")},
				{Name: "g8", Expr: Field("path_url")},
			},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
		OrderBy: []OrderBySpec{
			{Field: "c", Desc: true},
			{Field: "g0", Desc: false, NullsLast: true},
			{Field: "g1", Desc: false, NullsLast: true},
			{Field: "g2", Desc: false, NullsLast: true},
			{Field: "g3", Desc: false, NullsLast: true},
			{Field: "g4", Desc: false, NullsLast: true},
			{Field: "g5", Desc: false, NullsLast: true},
			{Field: "g6", Desc: false, NullsLast: true},
			{Field: "g7", Desc: false, NullsLast: true},
			{Field: "g8", Desc: false, NullsLast: true},
		},
		Limit: 25,
	}, baseOpts, true)

	// 5. Offset beyond total surviving groups -> empty result, no panic.
	runMKParityCase(t, fx, "offset_past_end", QueryPlan{
		Filter: Eq(Field("tenant_id"), Lit(Int64Value(62))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "k1", Expr: Field("k_int1")},
				{Name: "k2", Expr: Field("k_int2")},
				{Name: "k3", Expr: Field("k_int3")},
			},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
		OrderBy: []OrderBySpec{{Field: "c", Desc: true}},
		Limit:   10,
		Offset:  100000,
	}, baseOpts, true)

	// 6. Filter matching zero rows -> empty result, fast path still executes cleanly.
	runMKParityCase(t, fx, "empty_filter_result", QueryPlan{
		Filter: Eq(Field("tenant_id"), Lit(Int64Value(999999))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "u", Expr: Field("path_url")},
				{
					Name: "src",
					Expr: Call("CASE", Eq(Field("cond_a"), Lit(Int64Value(0))), Field("ref_url"), Lit(StringValue(""))),
				},
			},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
	}, baseOpts, true)

	// 7. Dict string filter + multi-key GROUP BY (ZeroCopyGranules + partLUTs / PreFilterGranule).
	runMKParityCase(t, fx, "dict_filter_multikey", QueryPlan{
		Filter: And(
			Neq(Field("path_url"), Lit(StringValue(""))),
			Eq(Field("tenant_id"), Lit(Int64Value(62))),
		),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "u", Expr: Field("path_url")},
				{Name: "r", Expr: Field("ref_url")},
				{Name: "k2", Expr: Field("k_int2")},
			},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
		OrderBy: []OrderBySpec{
			{Field: "c", Desc: true},
			{Field: "u", Desc: false, NullsLast: true},
			{Field: "r", Desc: false, NullsLast: true},
			{Field: "k2", Desc: false, NullsLast: true},
		},
		Limit: 20,
	}, baseOpts, true)

	// 8. Complex CASE WHEN conditions: IN, NOT IN, col-vs-col, string cmp, IS NOT NULL.
	runMKParityCase(t, fx, "complex_case_conditions", QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{
					Name: "cat",
					Expr: Call("CASE",
						And(In(Field("k_int2"), Int64Value(0), Int64Value(1), Int64Value(2)), IsNotNull(Field("k_int1"))),
						Lit(StringValue("low")),
						And(Gt(Field("k_int2"), Field("k_int3")), Eq(Field("flat_tag"), Lit(StringValue("tag_3")))),
						Field("ref_url"),
						Lit(StringValue("other")),
					),
				},
				{Name: "k3", Expr: Field("k_int3")},
				{Name: "k2", Expr: Field("k_int2")},
			},
			Aggs: []AggSpec{
				{Name: "c", Op: AggCountStar},
				{Name: "s", Op: AggSum, Expr: Field("metric_i")},
			},
		},
		OrderBy: []OrderBySpec{
			{Field: "c", Desc: true},
			{Field: "cat", Desc: false, NullsLast: true},
			{Field: "k3", Desc: false, NullsLast: true},
			{Field: "k2", Desc: false, NullsLast: true},
		},
	}, baseOpts, true)

	// 9. Zero-agg multi-key GROUP BY (SELECT DISTINCT equivalent).
	runMKParityCase(t, fx, "zero_agg_multikey", QueryPlan{
		Filter: Eq(Field("tenant_id"), Lit(Int64Value(62))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "k1", Expr: Field("k_int1")},
				{Name: "k2", Expr: Field("k_int2")},
				{Name: "k3", Expr: Field("k_int3")},
				{Name: "t", Expr: Field("flat_tag")},
			},
		},
		OrderBy: []OrderBySpec{
			{Field: "k1", Desc: false, NullsLast: true},
			{Field: "k2", Desc: false, NullsLast: true},
			{Field: "k3", Desc: false, NullsLast: true},
			{Field: "t", Desc: false, NullsLast: true},
		},
	}, baseOpts, true)

	// 10. Single-worker parity check.
	oneWorkerOpts := baseOpts
	oneWorkerOpts.Workers = 1
	runMKParityCase(t, fx, "single_worker_case_when", QueryPlan{
		Filter: Eq(Field("tenant_id"), Lit(Int64Value(62))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "u", Expr: Field("path_url")},
				{Name: "src", Expr: Call("CASE", And(Eq(Field("cond_a"), Lit(Int64Value(0))), Eq(Field("cond_b"), Lit(Int64Value(0)))), Field("ref_url"), Lit(StringValue("")))},
				{Name: "k2", Expr: Field("k_int2")},
			},
			Aggs: []AggSpec{
				{Name: "c", Op: AggCountStar},
				{Name: "s", Op: AggSum, Expr: Field("metric_i")},
			},
		},
		OrderBy: []OrderBySpec{
			{Field: "c", Desc: true},
			{Field: "u", Desc: false, NullsLast: true},
			{Field: "src", Desc: false, NullsLast: true},
			{Field: "k2", Desc: false, NullsLast: true},
		},
		Limit: 20,
	}, oneWorkerOpts, true)

	// 11. NullSemanticsMongo direct multi-key (SUM of all-null group => 0, not NULL).
	mongoOpts := QueryOptions{
		NullSemantics: NullSemanticsMongo,
		Workers:       4,
	}
	runMKParityCase(t, fx, "mongo_null_semantics_direct_keys", QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "k1", Expr: Field("k_int1")},
				{Name: "k2", Expr: Field("k_int2")},
				{Name: "k3", Expr: Field("k_int3")},
				{Name: "u", Expr: Field("path_url")},
			},
			Aggs: []AggSpec{
				{Name: "c", Op: AggCountStar},
				{Name: "si", Op: AggSum, Expr: Field("metric_i")},
				{Name: "sf", Op: AggSum, Expr: Field("metric_f")},
			},
		},
		OrderBy: []OrderBySpec{
			{Field: "c", Desc: true},
			{Field: "k1", Desc: false, NullsLast: true},
			{Field: "k2", Desc: false, NullsLast: true},
			{Field: "k3", Desc: false, NullsLast: true},
			{Field: "u", Desc: false, NullsLast: true},
		},
		Limit: 30,
	}, mongoOpts, true)
}

func TestColumnarMultiKeyGroupBy_VisibilityDeletesParity(t *testing.T) {
	// Unsorted columnar parts with deletes exercise batch.Visible != nil across
	// filtered (PreFilterGranule + always-true zone) and unfiltered (ZeroCopyGranules) paths.
	fx := openMKTestFixture(t, 5, 400, false, true, 11)
	defer fx.cleanup()

	opts := QueryOptions{
		NullSemantics: NullSemanticsSQL,
		Workers:       4,
	}

	runMKParityCase(t, fx, "visible_filtered_case_when", QueryPlan{
		Filter: mkAnd(
			Eq(Field("tenant_id"), Lit(Int64Value(62))),
			Gte(Field("day_num"), Lit(Int64Value(10))),
			Lte(Field("day_num"), Lit(Int64Value(25))),
			Eq(Field("flag_a"), Lit(Int64Value(0))),
			Eq(Field("flag_b"), Lit(Int64Value(0))),
		),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "url", Expr: Field("path_url")},
				{Name: "k1", Expr: Field("k_int1")},
				{
					Name: "src",
					Expr: Call("CASE",
						And(Eq(Field("cond_a"), Lit(Int64Value(0))), Eq(Field("cond_b"), Lit(Int64Value(0)))),
						Field("ref_url"),
						Lit(StringValue("")),
					),
				},
			},
			Aggs: []AggSpec{
				{Name: "views", Op: AggCountStar},
				{Name: "si", Op: AggSum, Expr: Field("metric_i")},
			},
		},
		OrderBy: []OrderBySpec{
			{Field: "views", Desc: true},
			{Field: "url", Desc: false, NullsLast: true},
			{Field: "k1", Desc: false, NullsLast: true},
			{Field: "src", Desc: false, NullsLast: true},
		},
		Limit:  20,
		Offset: 3,
	}, opts, true)

	runMKParityCase(t, fx, "visible_unfiltered_multikey", QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "k1", Expr: Field("k_int1")},
				{Name: "k2", Expr: Field("k_int2")},
				{Name: "k3", Expr: Field("k_int3")},
				{Name: "u", Expr: Field("path_url")},
			},
			Aggs: []AggSpec{
				{Name: "c", Op: AggCountStar},
				{Name: "ci", Op: AggCount, Expr: Field("metric_i")},
			},
		},
		OrderBy: []OrderBySpec{
			{Field: "c", Desc: true},
			{Field: "k1", Desc: false, NullsLast: true},
			{Field: "k2", Desc: false, NullsLast: true},
			{Field: "k3", Desc: false, NullsLast: true},
			{Field: "u", Desc: false, NullsLast: true},
		},
		Limit: 25,
	}, opts, true)
}

func TestColumnarMultiKeyGroupBy_HighCardBailoutAndLimits(t *testing.T) {
	// Build a high-cardinality fixture where every row has a nearly unique composite key
	// so the adaptive L1 local pre-agg bails out at mkLocalEarlyCheck and streams into
	// all 64 Phase-2 partitions.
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
		Name:    "hc_row",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		t.Fatalf("create hc_row: %v", err)
	}
	colJSON := `{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "a", "path": "a", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "b", "path": "b", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "c", "path": "c", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "s1", "path": "s1", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "s2", "path": "s2", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "bigv", "path": "bigv", "value_type": "int64", "owner": "typed_column_part"}
			]
		}
	}`
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(colJSON), &colOpts); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "hc_col", Options: colOpts}); err != nil {
		t.Fatalf("create hc_col: %v", err)
	}
	rowCol, _ := mgr.OpenCollection("hc_row")
	colCol, _ := mgr.OpenCollection("hc_col")

	const parts = 4
	const rowsPerPart = 1500
	for p := 0; p < parts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			gid := p*rowsPerPart + i
			ids[i] = []byte(fmt.Sprintf("p%02d-%06d", p, i))
			// High cardinality: unique every 2 rows -> forces local pre-agg bail-out.
			k := gid / 2
			bigv := int64(math.MaxInt64 / 2)
			if gid%2 == 1 {
				bigv = int64(math.MaxInt64/2) + 100
			}
			docs[i] = []byte(fmt.Sprintf(`{"a":%d,"b":%d,"c":%d,"s1":"https://host.test/u/%d","s2":"https://ref.test/r/%d","bigv":%d}`,
				k, gid%3, gid%2, k, k%500, bigv))
		}
		for _, col := range []*collections.Collection{rowCol, colCol} {
			if _, err := col.InsertBatch(ids, docs); err != nil {
				t.Fatalf("insert: %v", err)
			}
			if err := col.Flush(); err != nil {
				t.Fatalf("flush: %v", err)
			}
		}
	}

	ctx := context.Background()
	fx := &mkTestFixture{mgr: mgr, rowCol: rowCol, colCol: colCol}

	// 1. High-cardinality multi-key with CASE WHEN + int64 SUM overflow (ExactIntSumString=true and false).
	plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "a", Expr: Field("a")},
				{Name: "s1", Expr: Field("s1")},
				{
					Name: "src",
					Expr: Call("CASE",
						And(Eq(Field("b"), Lit(Int64Value(0))), Eq(Field("c"), Lit(Int64Value(0)))),
						Field("s2"),
						Lit(StringValue("")),
					),
				},
			},
			Aggs: []AggSpec{
				{Name: "cnt", Op: AggCountStar},
				{Name: "sbig", Op: AggSum, Expr: Field("bigv")},
			},
		},
		OrderBy: []OrderBySpec{
			{Field: "cnt", Desc: true},
			{Field: "a", Desc: false},
			{Field: "src", Desc: false},
		},
		Limit:  25,
		Offset: 10,
	}
	runMKParityCase(t, fx, "high_card_overflow_default", plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4}, true)
	runMKParityCase(t, fx, "high_card_overflow_exact_str", plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4, ExactIntSumString: true}, true)

	// 2. MaxScanDocs limit enforcement (unfiltered and filtered).
	for _, tc := range []struct {
		name   string
		filter *Expr
	}{
		{"unfiltered", nil},
		{"filtered", Eq(Field("c"), Lit(Int64Value(0)))},
	} {
		t.Run("max_scan_"+tc.name, func(t *testing.T) {
			p := plan
			p.Filter = tc.filter
			cp, err := Compile(colCol, mgr, p, QueryOptions{
				NullSemantics: NullSemanticsSQL,
				Workers:       2,
				MaxScanDocs:   500,
			})
			if err != nil {
				t.Fatalf("compile: %v", err)
			}
			_, err = cp.Execute(ctx)
			if !errors.Is(err, ErrScanLimitExceeded) {
				t.Fatalf("expected ErrScanLimitExceeded, got %v", err)
			}
		})
	}

	// 3. MaxMemoryBytes graceful fallback (tiny budget -> falls back to arenaGroupTable which
	//    either succeeds or returns ErrMemoryLimitExceeded, never panics or corrupts).
	t.Run("max_mem_tiny_fallback", func(t *testing.T) {
		cp, err := Compile(colCol, mgr, plan, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        4,
			MaxMemoryBytes: 16 << 10, // 16 KiB: too small for 3000 high-card groups
		})
		if err != nil {
			t.Fatalf("compile: %v", err)
		}
		_, err = cp.Execute(ctx)
		if !errors.Is(err, ErrMemoryLimitExceeded) {
			t.Fatalf("expected ErrMemoryLimitExceeded under 16 KiB budget, got %v", err)
		}
	})

	// 4. MaxMemoryBytes moderate budget where fast path might fall back on staging but
	//    generic arenaGroupTable succeeds on a low-cardinality query.
	t.Run("max_mem_moderate_graceful_fallback_succeeds", func(t *testing.T) {
		lowCardPlan := QueryPlan{
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{
					{Name: "b", Expr: Field("b")},
					{Name: "c", Expr: Field("c")},
					{Name: "src", Expr: Call("CASE", Eq(Field("b"), Lit(Int64Value(0))), Lit(StringValue("z")), Lit(StringValue("nz")))},
				},
				Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
			},
			OrderBy: []OrderBySpec{{Field: "b", Desc: false}, {Field: "c", Desc: false}},
		}
		cpRow, err := Compile(rowCol, mgr, lowCardPlan, QueryOptions{
			NullSemantics: NullSemanticsSQL,
			Workers:       2,
		})
		if err != nil {
			t.Fatalf("compile row: %v", err)
		}
		want, err := cpRow.Execute(ctx)
		if err != nil {
			t.Fatalf("exec row: %v", err)
		}
		// 128 KiB is tight enough to trigger memory-budget fallback out of the
		// 64-way partitioned fast path while still fitting the 6-group table in
		// the generic columnar arenaGroupTable fallback.
		optsTight := QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        2,
			MaxMemoryBytes: 128 << 10,
		}
		cpCol, err := Compile(colCol, mgr, lowCardPlan, optsTight)
		if err != nil {
			t.Fatalf("compile col: %v", err)
		}
		got, err := cpCol.Execute(ctx)
		if err != nil {
			t.Fatalf("exec col under 128 KiB budget: %v", err)
		}
		assertMKRowsParity(t, "tight_budget_low_card", got.Rows, want.Rows)
	})
}

func TestColumnarMultiKeyGroupBy_LargeKeyCountNullBitmap(t *testing.T) {
	// Regression test: >4096 group keys requires nullBytes > 512 (initial stack
	// scratch capacity). encodeMKRowKey must grow dst instead of panicking.
	const numKeys = 4200
	keys := make([]mkKeySpec, numKeys)
	for i := 0; i < numKeys; i++ {
		if i%2 == 0 {
			keys[i] = mkKeySpec{kind: mkKeyDirectInt64, valKind: mkValInt64, slot: 0}
		} else {
			keys[i] = mkKeySpec{kind: mkKeyDirectInt64, valKind: mkValInt64, slot: 1}
		}
	}
	plan := &mkPlan{
		keys:      keys,
		nullBytes: (numKeys + 7) / 8, // 525 > 512
	}
	cols := []collections.ProjectedColumnSlice{
		{Kind: collections.ProjectedColumnInt64, Int64s: []int64{42}},
		{Kind: collections.ProjectedColumnInt64, Int64s: []int64{0}, Valid: []bool{false}},
	}
	var stackKey [512]byte
	encoded := encodeMKRowKey(stackKey[:0], plan, cols, nil, nil, 0)
	decoded := make([]Value, numKeys)
	decodeMKKeyBorrowed(encoded, plan, decoded)
	for i := 0; i < numKeys; i++ {
		if i%2 == 0 {
			if decoded[i].Kind != KindInt64 || decoded[i].I64 != 42 {
				t.Fatalf("key %d = %#v, want Int64(42)", i, decoded[i])
			}
		} else if decoded[i].Kind != KindNull {
			t.Fatalf("key %d = %#v, want Null", i, decoded[i])
		}
	}
}

func BenchmarkColumnarMultiKeyGroupBy_AB(b *testing.B) {
	opts := treedb.OptionsFor(treedb.ProfileDurable, b.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		b.Fatalf("open backend: %v", err)
	}
	defer func() { _ = cleanupDB() }()
	mgr := collections.NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()

	colJSON := `{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "tenant_id", "path": "tenant_id", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "day_num", "path": "day_num", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "flag_a", "path": "flag_a", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "flag_b", "path": "flag_b", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "cond_a", "path": "cond_a", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "cond_b", "path": "cond_b", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "k_int", "path": "k_int", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "path_url", "path": "path_url", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "ref_url", "path": "ref_url", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "metric", "path": "metric", "value_type": "int64", "owner": "typed_column_part"}
			],
			"sort_key": [
				{"column": "tenant_id"},
				{"column": "day_num"}
			]
		}
	}`
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(colJSON), &colOpts); err != nil {
		b.Fatalf("unmarshal: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "bench_mk", Options: colOpts}); err != nil {
		b.Fatalf("create: %v", err)
	}
	col, err := mgr.OpenCollection("bench_mk")
	if err != nil {
		b.Fatalf("open: %v", err)
	}

	// 16 parts x 32768 rows = 524,288 rows (~360k surviving rows for tenant_id=62).
	const parts = 16
	const rowsPerPart = 32768
	for p := 0; p < parts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			gid := p*rowsPerPart + i
			ids[i] = []byte(fmt.Sprintf("p%02d-%06d", p, i))
			var tenantID, dayNum, flagA, flagB int64
			switch {
			case p < 4:
				tenantID = 10 + int64(p)
				dayNum = 15
			case p == 4:
				if i%2 == 0 {
					tenantID = 62
				} else {
					tenantID = 61
				}
				dayNum = int64(5 + (i % 30))
				flagA = int64(i % 4 / 3)
			default:
				tenantID = 62
				dayNum = int64(10 + (i % 20))
			}
			condA := int64(0)
			condB := int64(0)
			if gid%3 == 0 {
				condA = int64(1 + (gid % 5))
			}
			if gid%5 == 0 {
				condB = int64(1 + (gid % 3))
			}
			// Zipf-ish URL + Referer mix (~35k unique combinations).
			urlIdx := gid % 4096
			if gid%7 == 0 {
				urlIdx = gid % 32768
			}
			refIdx := gid % 512
			if gid%11 == 0 {
				refIdx = gid % 8192
			}
			docs[i] = []byte(fmt.Sprintf(
				`{"tenant_id":%d,"day_num":%d,"flag_a":%d,"flag_b":%d,"cond_a":%d,"cond_b":%d,"k_int":%d,"path_url":"https://site.example.org/section/%d/page/%d","ref_url":"https://ref.example.net/src/%d","metric":%d}`,
				tenantID, dayNum, flagA, flagB, condA, condB, gid%16, urlIdx%64, urlIdx, refIdx, gid%1000,
			))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			b.Fatalf("insert: %v", err)
		}
		if err := col.Flush(); err != nil {
			b.Fatalf("flush: %v", err)
		}
	}

	ctx := context.Background()
	qOpts := QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		Workers:        8,
		MaxMemoryBytes: 512 << 20,
	}

	caseWhenPlan := QueryPlan{
		Filter: mkAnd(
			Eq(Field("tenant_id"), Lit(Int64Value(62))),
			Gte(Field("day_num"), Lit(Int64Value(10))),
			Lte(Field("day_num"), Lit(Int64Value(29))),
			Eq(Field("flag_a"), Lit(Int64Value(0))),
			Eq(Field("flag_b"), Lit(Int64Value(0))),
		),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "url", Expr: Field("path_url")},
				{Name: "k_int", Expr: Field("k_int")},
				{
					Name: "src",
					Expr: Call("CASE",
						And(Eq(Field("cond_a"), Lit(Int64Value(0))), Eq(Field("cond_b"), Lit(Int64Value(0)))),
						Field("ref_url"),
						Lit(StringValue("")),
					),
				},
			},
			Aggs: []AggSpec{
				{Name: "views", Op: AggCountStar},
			},
		},
		OrderBy: []OrderBySpec{
			{Field: "views", Desc: true},
		},
		Limit:  10,
		Offset: 100,
	}

	multiAggPlan := QueryPlan{
		Filter: mkAnd(
			Eq(Field("tenant_id"), Lit(Int64Value(62))),
			Gte(Field("day_num"), Lit(Int64Value(10))),
			Lte(Field("day_num"), Lit(Int64Value(29))),
		),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "url", Expr: Field("path_url")},
				{Name: "ref", Expr: Field("ref_url")},
				{Name: "k_int", Expr: Field("k_int")},
				{Name: "cond_a", Expr: Field("cond_a")},
			},
			Aggs: []AggSpec{
				{Name: "cnt", Op: AggCountStar},
				{Name: "s", Op: AggSum, Expr: Field("metric")},
				{Name: "a", Op: AggAvg, Expr: Field("metric")},
				{Name: "mn", Op: AggMin, Expr: Field("metric")},
				{Name: "mx", Op: AggMax, Expr: Field("metric")},
			},
		},
		OrderBy: []OrderBySpec{
			{Field: "cnt", Desc: true},
		},
		Limit: 20,
	}

	cpCase, err := Compile(col, mgr, caseWhenPlan, qOpts)
	if err != nil {
		b.Fatalf("compile caseWhen: %v", err)
	}
	cpMulti, err := Compile(col, mgr, multiAggPlan, qOpts)
	if err != nil {
		b.Fatalf("compile multiAgg: %v", err)
	}

	// Warm block cache once before timing.
	if _, err := cpCase.Execute(ctx); err != nil {
		b.Fatalf("warmup caseWhen: %v", err)
	}
	if _, err := cpMulti.Execute(ctx); err != nil {
		b.Fatalf("warmup multiAgg: %v", err)
	}

	b.Run("CaseWhen_Filtered_TopK/GenericFallback", func(b *testing.B) {
		multiKeyFastForceDisable.Store(true)
		defer multiKeyFastForceDisable.Store(false)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := cpCase.Execute(ctx)
			if err != nil || len(res.Rows) == 0 {
				b.Fatalf("exec failed: len=%d err=%v", len(res.Rows), err)
			}
		}
	})

	b.Run("CaseWhen_Filtered_TopK/MultiKeyFast", func(b *testing.B) {
		multiKeyFastForceDisable.Store(false)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := cpCase.Execute(ctx)
			if err != nil || len(res.Rows) == 0 {
				b.Fatalf("exec failed: len=%d err=%v", len(res.Rows), err)
			}
		}
	})

	b.Run("MultiKey_4Keys_NumericAggs/GenericFallback", func(b *testing.B) {
		multiKeyFastForceDisable.Store(true)
		defer multiKeyFastForceDisable.Store(false)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := cpMulti.Execute(ctx)
			if err != nil || len(res.Rows) == 0 {
				b.Fatalf("exec failed: len=%d err=%v", len(res.Rows), err)
			}
		}
	})

	b.Run("MultiKey_4Keys_NumericAggs/MultiKeyFast", func(b *testing.B) {
		multiKeyFastForceDisable.Store(false)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := cpMulti.Execute(ctx)
			if err != nil || len(res.Rows) == 0 {
				b.Fatalf("exec failed: len=%d err=%v", len(res.Rows), err)
			}
		}
	})
}
