package query

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

func mustCompileTestExpr(t *testing.T, e *Expr, slotByPath map[string]int) *CompiledExpr {
	t.Helper()
	var fields []string
	var maxSlot int
	for _, s := range slotByPath {
		if s >= maxSlot {
			maxSlot = s + 1
		}
	}
	fields = make([]string, maxSlot)
	for p, s := range slotByPath {
		fields[s] = p
	}
	// Resolve field slots using the standard compiler helper.
	ce, err := CompileExpr(e, func(path string) int {
		s, ok := slotByPath[path]
		if !ok {
			t.Fatalf("unknown test field %q", path)
		}
		return s
	}, nil)
	if err != nil {
		t.Fatalf("compileExpr(%v): %v (fields=%v)", e, err, fields)
	}
	return ce
}

func TestColumnarResidualFilterSplitAndExact(t *testing.T) {
	slots := map[string]int{
		"category": 0,
		"amount":   1,
		"opt_str":  2,
		"opt_int":  3,
		"denom":    4,
	}

	mulExpr := &Expr{Kind: ExprBinary, BinOp: OpMul, Left: Field("amount"), Right: Lit(Int64Value(2))}
	slowExpr := Gt(mulExpr, Lit(Int64Value(100)))

	t.Run("nil_expr", func(t *testing.T) {
		pushed, residual := compileColumnarFastFilterSplit(nil)
		if len(pushed) != 0 || len(residual) != 0 {
			t.Fatalf("expected empty split for nil, got pushed=%d residual=%d", len(pushed), len(residual))
		}
		if preds, ok := compileColumnarFastFilter(nil); ok || preds != nil {
			t.Fatalf("expected (nil, false) for nil, got (%v, %v)", preds, ok)
		}
	})

	t.Run("pure_fast_with_null_preds", func(t *testing.T) {
		ce := mustCompileTestExpr(t, And(And(Eq(Field("category"), Lit(StringValue("api"))), IsNull(Field("opt_str"))), IsNotNull(Field("opt_int"))), slots)
		pushed, residual := compileColumnarFastFilterSplit(ce)
		if len(residual) != 0 {
			t.Fatalf("expected 0 residual, got %d", len(residual))
		}
		if len(pushed) != 3 {
			t.Fatalf("expected 3 pushed preds, got %d", len(pushed))
		}
		if pushed[0].kind != colPredDictEq || pushed[1].kind != colPredIsNull || pushed[2].kind != colPredIsNotNull {
			t.Fatalf("unexpected pred kinds: %v, %v, %v", pushed[0].kind, pushed[1].kind, pushed[2].kind)
		}
		exact, ok := compileColumnarFastFilter(ce)
		if !ok || len(exact) != 3 {
			t.Fatalf("expected compileColumnarFastFilter ok with 3 preds, got ok=%v len=%d", ok, len(exact))
		}
	})

	t.Run("mixed_left_right_nested", func(t *testing.T) {
		ce := mustCompileTestExpr(t, And(
			And(Eq(Field("category"), Lit(StringValue("api"))), slowExpr),
			And(Gt(Field("denom"), Lit(Int64Value(0))), IsNotNull(Field("opt_str"))),
		), slots)
		pushed, residual := compileColumnarFastFilterSplit(ce)
		if len(pushed) != 3 {
			t.Fatalf("expected 3 pushed preds, got %d", len(pushed))
		}
		if len(residual) != 1 {
			t.Fatalf("expected 1 residual expr, got %d", len(residual))
		}
		if exact, ok := compileColumnarFastFilter(ce); ok || exact != nil {
			t.Fatalf("expected compileColumnarFastFilter to decline mixed filter, got ok=%v len=%d", ok, len(exact))
		}
	})

	t.Run("pure_residual", func(t *testing.T) {
		ce := mustCompileTestExpr(t, slowExpr, slots)
		pushed, residual := compileColumnarFastFilterSplit(ce)
		if len(pushed) != 0 || len(residual) != 1 {
			t.Fatalf("expected (0 pushed, 1 residual), got (%d, %d)", len(pushed), len(residual))
		}
		if exact, ok := compileColumnarFastFilter(ce); ok || exact != nil {
			t.Fatalf("expected compileColumnarFastFilter to decline pure residual, got ok=%v len=%d", ok, len(exact))
		}
	})

	t.Run("is_null_subpath_rejected", func(t *testing.T) {
		ce := mustCompileTestExpr(t, IsNull(Field("opt_str")), slots)
		ce.child.subPath = []string{"nested"}
		pushed, residual := compileColumnarFastFilterSplit(ce)
		if len(pushed) != 0 || len(residual) != 1 {
			t.Fatalf("expected subpath IS NULL to stay residual, got pushed=%d residual=%d", len(pushed), len(residual))
		}
	})
}

func TestColumnarResidualIsNullParityAllSemantics(t *testing.T) {
	semanticsList := []struct {
		name string
		sem  NullSemantics
	}{
		{"SQL", NullSemanticsSQL},
		{"Mongo", NullSemanticsMongo},
	}

	// Build batches covering:
	// - Valid == nil && Missing == nil (non-null int64, float64, bool, bytes, string, dict string with invalid code)
	// - Valid-only bitmap
	// - Missing-only bitmap
	// - Both Valid and Missing bitmaps
	// - Visible mask with deleted rows
	const n = 6
	makeBatch := func(name string, col collections.ProjectedColumnSlice, vis []bool) *collections.ProjectedColumnBatch {
		return &collections.ProjectedColumnBatch{
			Rows:    n,
			Visible: vis,
			Columns: []collections.ProjectedColumnSlice{
				col,
				{
					Name:      "tag",
					Kind:      collections.ProjectedColumnString,
					Dict:      []string{"api", "web"},
					DictCodes: []int64{0, 1, 0, 0, 1, 0},
				},
			},
		}
	}

	colCases := []struct {
		name string
		col  collections.ProjectedColumnSlice
		vis  []bool
	}{
		{
			name: "int64_no_bitmaps",
			col: collections.ProjectedColumnSlice{
				Name:   "c",
				Kind:   collections.ProjectedColumnInt64,
				Int64s: []int64{0, 1, 2, 3, 4, 5},
			},
		},
		{
			name: "int64_valid_only",
			col: collections.ProjectedColumnSlice{
				Name:   "c",
				Kind:   collections.ProjectedColumnInt64,
				Int64s: []int64{10, 20, 30, 40, 50, 60},
				Valid:  []bool{true, false, true, false, true, false},
			},
		},
		{
			name: "int64_missing_only",
			col: collections.ProjectedColumnSlice{
				Name:    "c",
				Kind:    collections.ProjectedColumnInt64,
				Int64s:  []int64{10, 20, 30, 40, 50, 60},
				Missing: []bool{false, false, true, true, false, true},
			},
		},
		{
			name: "int64_valid_and_missing",
			col: collections.ProjectedColumnSlice{
				Name:    "c",
				Kind:    collections.ProjectedColumnInt64,
				Int64s:  []int64{10, 20, 30, 40, 50, 60},
				Valid:   []bool{true, false, true, false, true, true},
				Missing: []bool{false, false, true, true, false, false},
			},
			vis: []bool{true, true, true, false, true, true},
		},
		{
			name: "float64_no_bitmaps",
			col: collections.ProjectedColumnSlice{
				Name:     "c",
				Kind:     collections.ProjectedColumnFloat64,
				Float64s: []float64{1, 2, 3, 4, 5, 6},
			},
		},
		{
			name: "bool_valid_and_missing",
			col: collections.ProjectedColumnSlice{
				Name:    "c",
				Kind:    collections.ProjectedColumnBool,
				Bools:   []bool{true, false, true, false, true, false},
				Valid:   []bool{false, true, true, true, false, true},
				Missing: []bool{false, false, true, false, true, false},
			},
		},
		{
			name: "bytes_valid_only",
			col: collections.ProjectedColumnSlice{
				Name:  "c",
				Kind:  collections.ProjectedColumnBytes,
				Bytes: [][]byte{[]byte("a"), nil, []byte("b"), []byte("c"), nil, []byte("d")},
				Valid: []bool{true, false, true, true, false, true},
			},
		},
		{
			name: "string_plain_no_bitmaps",
			col: collections.ProjectedColumnSlice{
				Name:    "c",
				Kind:    collections.ProjectedColumnString,
				Strings: []string{"", "a", "b", "c", "d", "e"},
			},
		},
		{
			name: "string_dict_out_of_range_code_no_bitmaps",
			col: collections.ProjectedColumnSlice{
				Name:      "c",
				Kind:      collections.ProjectedColumnString,
				Dict:      []string{"x", "y"},
				DictCodes: []int64{0, -1, 1, 2, 0, 99},
			},
		},
		{
			name: "string_dict_offsets_valid_and_missing",
			col: collections.ProjectedColumnSlice{
				Name:        "c",
				Kind:        collections.ProjectedColumnString,
				DictArena:   []byte("xy"),
				DictOffsets: []uint32{0, 1, 2},
				DictCodes:   []int64{0, 1, 0, 1, -1, 0},
				Valid:       []bool{true, false, true, true, true, true},
				Missing:     []bool{false, false, true, false, false, false},
			},
		},
	}

	slots := map[string]int{"c": 0, "tag": 1}
	exprCases := []struct {
		name string
		expr *Expr
	}{
		{"is_null", IsNull(Field("c"))},
		{"is_not_null", IsNotNull(Field("c"))},
		{"tag_eq_and_is_null", And(Eq(Field("tag"), Lit(StringValue("api"))), IsNull(Field("c")))},
		{"tag_eq_and_is_not_null", And(Eq(Field("tag"), Lit(StringValue("api"))), IsNotNull(Field("c")))},
	}

	for _, sc := range semanticsList {
		t.Run(sc.name, func(t *testing.T) {
			for _, cc := range colCases {
				batch := makeBatch(cc.name, cc.col, cc.vis)
				for _, ec := range exprCases {
					ce := mustCompileTestExpr(t, ec.expr, slots)
					preds, ok := compileColumnarFastFilter(ce)
					if !ok {
						t.Fatalf("%s/%s: expected compileColumnarFastFilter ok", cc.name, ec.name)
					}

					// Ground truth via fillTupleFromColumnBatch + EvalBool.
					var want []int
					tuple := make([]Value, 2)
					var arena ByteArena
					for r := 0; r < batch.Rows; r++ {
						if batch.Visible != nil && !batch.Visible[r] {
							continue
						}
						fillTupleFromColumnBatch(tuple, batch.Columns, r)
						pass, err := ce.EvalBool(tuple, RowMeta{}, &arena, sc.sem)
						arena.Reset()
						if err != nil {
							t.Fatalf("%s/%s row %d EvalBool: %v", cc.name, ec.name, r, err)
						}
						if pass {
							want = append(want, r)
						}
					}

					// Under Document/Mongo semantics, compound predicates with tag='api' (no bitmaps) still pass.
					// Verify evalColumnarFastFilterMask.
					var lutScratch []uint8
					gotFast, okFast := evalColumnarFastFilterMask(batch, preds, nil, &lutScratch, sc.sem)
					if !okFast {
						t.Fatalf("%s/%s: evalColumnarFastFilterMask returned ok=false", cc.name, ec.name)
					}
					if !equalIntSlices(gotFast, want) {
						t.Fatalf("%s/%s fast mask mismatch: got=%v want=%v", cc.name, ec.name, gotFast, want)
					}

					// Verify evalColumnarDictFilterMask.
					gotDict, okDict := evalColumnarDictFilterMask(batch, preds, nil, &lutScratch, sc.sem)
					if !okDict {
						t.Fatalf("%s/%s: evalColumnarDictFilterMask returned ok=false", cc.name, ec.name)
					}
					if !equalIntSlices(gotDict, want) {
						t.Fatalf("%s/%s dict mask mismatch: got=%v want=%v", cc.name, ec.name, gotDict, want)
					}

					// Verify rangeHasColumnarDictFilterMatch.
					luts, order, allTrue, impossible := buildActiveDictPredLUTs(batch, preds, &lutScratch, sc.sem)
					var gotAny bool
					if allTrue {
						gotAny = columnarBatchVisibleRows(batch) > 0
					} else if !impossible {
						gotAny = rangeHasColumnarDictFilterMatch(batch, preds, luts, order, 0, batch.Rows)
					}
					wantAny := len(want) > 0
					if gotAny != wantAny {
						t.Fatalf("%s/%s rangeHas mismatch: got=%v want=%v (wantRows=%v)", cc.name, ec.name, gotAny, wantAny, want)
					}

					// Verify rowMatchesColumnarFastPred for each predicate individually on every row.
					for pi := range preds {
						if preds[pi].kind != colPredIsNull && preds[pi].kind != colPredIsNotNull {
							continue
						}
						subExpr := IsNull(Field("c"))
						if preds[pi].kind == colPredIsNotNull {
							subExpr = IsNotNull(Field("c"))
						}
						subCE := mustCompileTestExpr(t, subExpr, slots)
						for r := 0; r < batch.Rows; r++ {
							fillTupleFromColumnBatch(tuple, batch.Columns, r)
							w, err := subCE.EvalBool(tuple, RowMeta{}, &arena, sc.sem)
							arena.Reset()
							if err != nil {
								t.Fatalf("%s row %d sub EvalBool: %v", cc.name, r, err)
							}
							g := rowMatchesColumnarFastPred(batch, &preds[pi], nil, r)
							if g != w {
								t.Fatalf("%s row %d rowMatchesColumnarFastPred(%v): got=%v want=%v", cc.name, r, preds[pi].kind, g, w)
							}
						}
					}
				}
			}
		})
	}
}

func equalIntSlices(a, b []int) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func buildResidualFilterFixture(tb testing.TB, numParts, rowsPerPart int) (*collections.CollectionManager, *collections.Collection, *collections.Collection, func()) {
	tb.Helper()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: tb.TempDir()})
	if err != nil {
		tb.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	mgr := collections.NewCollectionManager(d)

	cols := []collections.ColumnStoreColumn{
		{Name: "category", Path: "category", ValueType: collections.ColumnStoreValueString, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "amount", Path: "amount", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "val_b", Path: "val_b", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "event_time", Path: "event_time", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "denom", Path: "denom", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "opt_str", Path: "opt_str", ValueType: collections.ColumnStoreValueString, Dictionary: true, Nullable: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "opt_int", Path: "opt_int", ValueType: collections.ColumnStoreValueInt64, Nullable: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "payload", Path: "payload", ValueType: collections.ColumnStoreValueString, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
	}

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "rf_row"}); err != nil {
		_ = cleanup()
		tb.Fatalf("CreateCollection rf_row: %v", err)
	}
	rowCol, err := mgr.OpenCollection("rf_row")
	if err != nil {
		_ = cleanup()
		tb.Fatalf("OpenCollection rf_row: %v", err)
	}

	colOpts, err := collections.NewColumnCollectionOptions(collections.EnginePresetConfig{
		DocumentFormat:      collections.DocumentFormatJSON,
		Columns:             cols,
		RetainedPayload:     collections.ColumnRetainedPayloadNonColumn,
		ProfileSupport:      collections.ColumnStoreProfileBenchmarkRelaxed,
		OmitPrimaryKeyIndex: true,
	})
	if err != nil {
		_ = cleanup()
		tb.Fatalf("NewColumnCollectionOptions: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "rf_col", Options: colOpts}); err != nil {
		_ = cleanup()
		tb.Fatalf("CreateCollection rf_col: %v", err)
	}
	colCol, err := mgr.OpenCollection("rf_col")
	if err != nil {
		_ = cleanup()
		tb.Fatalf("OpenCollection rf_col: %v", err)
	}

	cats := []string{"bulk", "web", "static", "batch", "metrics", "health", "audit", "debug", "trace", "other"}
	for p := 0; p < numParts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			id := p*rowsPerPart + i
			doc := makeResidualDoc(p, i, id, cats)
			raw, err := json.Marshal(doc)
			if err != nil {
				_ = cleanup()
				tb.Fatalf("marshal p=%d i=%d: %v", p, i, err)
			}
			ids[i] = []byte(fmt.Sprintf("k-%06d", id))
			docs[i] = raw
		}
		for _, c := range []*collections.Collection{rowCol, colCol} {
			if _, err := c.InsertBatch(ids, docs); err != nil {
				_ = cleanup()
				tb.Fatalf("InsertBatch %s p=%d: %v", c.MetaView().Name, p, err)
			}
		}
	}

	return mgr, rowCol, colCol, func() { _ = cleanup() }
}

func makeResidualDoc(p, i, id int, cats []string) map[string]any {
	cat := cats[id%len(cats)]
	// Only part 0 has category == "api" rows (so part >= 1 prunes under PREWHERE).
	if p == 0 && i%50 == 0 {
		cat = "api"
	}
	amount := int64((id * 7) % 120)
	valB := amount + int64(id%3)
	denom := int64(1)
	if p == 1 && i == 7 {
		denom = 0 // triggers division by zero if fallible filter is pruned away
	}
	doc := map[string]any{
		"category":   cat,
		"amount":     amount,
		"val_b":      valB,
		"event_time": int64(id),
		"denom":      denom,
		"payload":    fmt.Sprintf("payload-%03d", id%64),
	}
	if id%4 != 0 {
		doc["opt_str"] = fmt.Sprintf("opt-%02d", id%16)
	} else if id%8 == 0 {
		doc["opt_str"] = nil
	}
	if id%5 != 0 {
		doc["opt_int"] = int64(id % 100)
	} else if id%10 == 0 {
		doc["opt_int"] = nil
	}
	return doc
}

func TestColumnarResidualFilterEndToEndParity(t *testing.T) {
	ctx := context.Background()
	mgr, rowCol, colCol, cleanup := buildResidualFilterFixture(t, 2, 10000)
	defer cleanup()

	mulAmount := &Expr{Kind: ExprBinary, BinOp: OpMul, Left: Field("amount"), Right: Lit(Int64Value(2))}
	mixedFilter := And(Eq(Field("category"), Lit(StringValue("api"))), Gt(mulAmount, Lit(Int64Value(100))))
	infallibleMixed := And(Eq(Field("category"), Lit(StringValue("api"))), Eq(Field("amount"), Field("val_b")))

	plans := []struct {
		name    string
		plan    QueryPlan
		ordered bool
	}{
		{
			name: "rows_mixed_category_and_mul",
			plan: QueryPlan{
				PostProject: []NamedExpr{
					{Name: "event_time", Expr: Field("event_time")},
					{Name: "amount", Expr: Field("amount")},
					{Name: "payload", Expr: Field("payload")},
				},
				Filter:  mixedFilter,
				OrderBy: []OrderBySpec{{Field: "event_time", Desc: false}},
			},
			ordered: true,
		},
		{
			name: "groupby_mixed_category_and_mul",
			plan: QueryPlan{
				Filter: mixedFilter,
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "category", Expr: Field("category")}},
					Aggs: []AggSpec{
						{Name: "cnt", Op: AggCountStar},
						{Name: "sum_amt", Op: AggSum, Expr: Field("amount")},
					},
				},
			},
		},
		{
			name: "radix_groupby_mixed_category_and_mul",
			plan: QueryPlan{
				Filter: mixedFilter,
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "val_b", Expr: Field("val_b")}},
					Aggs: []AggSpec{
						{Name: "cnt", Op: AggCountStar},
						{Name: "sum_amt", Op: AggSum, Expr: Field("amount")},
					},
				},
				OrderBy: []OrderBySpec{{Field: "val_b", Desc: false}},
			},
			ordered: true,
		},
		{
			name: "late_topn_mixed_category_and_mul",
			plan: QueryPlan{
				PostProject: []NamedExpr{
					{Name: "event_time", Expr: Field("event_time")},
					{Name: "payload", Expr: Field("payload")},
				},
				Filter:  mixedFilter,
				OrderBy: []OrderBySpec{{Field: "event_time", Desc: false}},
				Limit:   5,
			},
			ordered: true,
		},
		{
			name: "rows_is_null_mixed_with_mul",
			plan: QueryPlan{
				PostProject: []NamedExpr{
					{Name: "event_time", Expr: Field("event_time")},
				},
				Filter:  And(IsNull(Field("opt_str")), Gt(mulAmount, Lit(Int64Value(100)))),
				OrderBy: []OrderBySpec{{Field: "event_time", Desc: false}},
				Limit:   50,
			},
			ordered: true,
		},
		{
			name: "rows_is_not_null_standalone",
			plan: QueryPlan{
				PostProject: []NamedExpr{
					{Name: "event_time", Expr: Field("event_time")},
				},
				Filter:  IsNotNull(Field("opt_int")),
				OrderBy: []OrderBySpec{{Field: "event_time", Desc: false}},
				Limit:   50,
			},
			ordered: true,
		},
		{
			name: "groupby_infallible_mixed_prewhere",
			plan: QueryPlan{
				Filter: infallibleMixed,
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "category", Expr: Field("category")}},
					Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
				},
			},
		},
	}

	for _, sem := range []NullSemantics{NullSemanticsSQL, NullSemanticsMongo} {
		opts := QueryOptions{
			NullSemantics:            sem,
			Workers:                  2,
			OmitRowID:                true,
			SkipOrderByDocIDTieBreak: true,
		}
		for _, tc := range plans {
			t.Run(fmt.Sprintf("%s/%s", sem, tc.name), func(t *testing.T) {
				rowRes, _, err := w8bExec(ctx, rowCol, mgr, tc.plan, opts)
				if err != nil {
					t.Fatalf("row exec failed: %v", err)
				}
				colRes, _, err := w8bExec(ctx, colCol, mgr, tc.plan, opts)
				if err != nil {
					t.Fatalf("col exec failed: %v", err)
				}
				if len(rowRes.Rows) != len(colRes.Rows) {
					t.Fatalf("row count mismatch: row=%d col=%d", len(rowRes.Rows), len(colRes.Rows))
				}
				if tc.ordered {
					for i := range rowRes.Rows {
						rb, _ := json.Marshal(rowRes.Rows[i].Values)
						cb, _ := json.Marshal(colRes.Rows[i].Values)
						if string(rb) != string(cb) {
							t.Fatalf("row %d mismatch:\n  row=%s\n  col=%s", i, rb, cb)
						}
					}
				} else {
					for i := range rowRes.Rows {
						rb, _ := json.Marshal(rowRes.Rows[i].Values)
						cb, _ := json.Marshal(colRes.Rows[i].Values)
						if string(rb) != string(cb) {
							t.Fatalf("unordered row %d mismatch:\n  row=%s\n  col=%s", i, rb, cb)
						}
					}
				}
			})
		}
	}

	// Verify buildColumnarPreFilterSpec preserves isInfallibleTopNExpr safety:
	// - infallible mixed filter enables PREWHERE
	// - fallible mixed filter (MOD(1, denom) = 0) MUST return nil from buildColumnarPreFilterSpec.
	t.Run("prefilter_infallible_safety", func(t *testing.T) {
		slots := map[string]int{"category": 0, "amount": 1, "val_b": 2, "denom": 3, "payload": 4}
		cols := []string{"category", "amount", "val_b", "denom", "payload"}

		infallibleCE := mustCompileTestExpr(t, infallibleMixed, slots)
		pushedInf, resInf := compileColumnarFastFilterSplit(infallibleCE)
		if len(pushedInf) != 1 || len(resInf) != 1 {
			t.Fatalf("expected (1 pushed, 1 residual), got (%d, %d)", len(pushedInf), len(resInf))
		}
		if pf := buildColumnarPreFilterSpec(cols, infallibleCE, pushedInf, NullSemanticsSQL, 2, false); pf == nil {
			t.Fatalf("expected PREWHERE spec to be built for infallible mixed filter")
		}

		fallibleExpr := And(Eq(Field("category"), Lit(StringValue("api"))), Eq(Call("MOD", Lit(Int64Value(1)), Field("denom")), Lit(Int64Value(0))))
		fallibleCE := mustCompileTestExpr(t, fallibleExpr, slots)
		pushedFal, resFal := compileColumnarFastFilterSplit(fallibleCE)
		if len(pushedFal) != 1 || len(resFal) != 1 {
			t.Fatalf("expected (1 pushed, 1 residual) for fallible filter, got (%d, %d)", len(pushedFal), len(resFal))
		}
		if pf := buildColumnarPreFilterSpec(cols, fallibleCE, pushedFal, NullSemanticsSQL, 2, false); pf != nil {
			t.Fatalf("expected PREWHERE spec to be nil for fallible mixed filter")
		}
	})
}

// BenchmarkColumnarResidualFilterSplit compares residual-only EvalBool across
// every row vs split-pushdown (evalColumnarDictFilterMask + evalResidualExprs
// only on rows surviving pushed predicates) on a selective mixed WHERE clause:
// WHERE category = 'api' AND (amount * 2 > 100).
func BenchmarkColumnarResidualFilterSplit(b *testing.B) {
	const numRows = 65536
	cats := []string{"bulk", "web", "static", "batch", "metrics", "health", "audit", "debug", "trace", "api"}
	dictCodes := make([]int64, numRows)
	amounts := make([]int64, numRows)
	for i := 0; i < numRows; i++ {
		if i%100 == 0 {
			dictCodes[i] = 9 // 1% selectivity on category = 'api'
		} else {
			dictCodes[i] = int64(i % 9)
		}
		amounts[i] = int64((i * 13) % 120)
	}
	batch := &collections.ProjectedColumnBatch{
		Rows: numRows,
		Columns: []collections.ProjectedColumnSlice{
			{Name: "category", Kind: collections.ProjectedColumnString, Dict: cats, DictCodes: dictCodes},
			{Name: "amount", Kind: collections.ProjectedColumnInt64, Int64s: amounts},
		},
	}
	slots := map[string]int{"category": 0, "amount": 1}
	mulAmount := &Expr{Kind: ExprBinary, BinOp: OpMul, Left: Field("amount"), Right: Lit(Int64Value(2))}
	expr := And(Eq(Field("category"), Lit(StringValue("api"))), Gt(mulAmount, Lit(Int64Value(100))))
	ce, err := CompileExpr(expr, func(path string) int {
		return slots[path]
	}, nil)
	if err != nil {
		b.Fatalf("compileExpr: %v", err)
	}
	pushed, residual := compileColumnarFastFilterSplit(ce)
	if len(pushed) != 1 || len(residual) != 1 {
		b.Fatalf("unexpected split: pushed=%d residual=%d", len(pushed), len(residual))
	}

	b.Run("residual_only", func(b *testing.B) {
		tuple := make([]Value, 2)
		var arena ByteArena
		var meta RowMeta
		var evalRows, matched int64
		b.ResetTimer()
		for it := 0; it < b.N; it++ {
			evalRows = 0
			matched = 0
			for r := 0; r < batch.Rows; r++ {
				fillTupleFromColumnBatch(tuple, batch.Columns, r)
				evalRows++
				ok, err := ce.EvalBool(tuple, meta, &arena, NullSemanticsSQL)
				arena.Reset()
				if err != nil {
					b.Fatal(err)
				}
				if ok {
					matched++
				}
			}
		}
		b.ReportMetric(float64(evalRows), "residual_eval_rows/op")
		b.ReportMetric(float64(matched), "matched_rows/op")
	})

	b.Run("split_pushdown", func(b *testing.B) {
		tuple := make([]Value, 2)
		var arena ByteArena
		var meta RowMeta
		var lutScratch []uint8
		sel := make([]int, 0, numRows/64)
		var evalRows, matched int64
		b.ResetTimer()
		for it := 0; it < b.N; it++ {
			evalRows = 0
			matched = 0
			rows, ok := evalColumnarDictFilterMask(batch, pushed, sel[:0], &lutScratch, NullSemanticsSQL)
			if !ok {
				b.Fatal("expected dict filter mask ok")
			}
			for _, r := range rows {
				fillTupleFromColumnBatch(tuple, batch.Columns, r)
				evalRows++
				pass, err := evalResidualExprs(residual, tuple, meta, &arena, NullSemanticsSQL)
				arena.Reset()
				if err != nil {
					b.Fatal(err)
				}
				if pass {
					matched++
				}
			}
			sel = rows[:0]
		}
		b.ReportMetric(float64(evalRows), "residual_eval_rows/op")
		b.ReportMetric(float64(matched), "matched_rows/op")
	})
}
