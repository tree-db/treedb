package query

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

func w2GroupByRoutingOpenCollection(t *testing.T, metaJSON string, docs [][]byte) (*collections.Collection, *collections.CollectionManager) {
	t.Helper()
	opts := treedb.OptionsFor(treedb.ProfileDurable, t.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("open durable backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	t.Cleanup(func() {
		_ = mgr.Close()
		_ = cleanupDB()
	})
	var meta collections.CollectionMeta
	if err := json.Unmarshal([]byte(metaJSON), &meta); err != nil {
		t.Fatalf("unmarshal meta: %v", err)
	}
	if _, err := mgr.CreateCollection(&meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	ids := make([][]byte, len(docs))
	for i := range docs {
		ids[i] = []byte(fmt.Sprintf("doc-%04d", i))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	return col, mgr
}

func w2GroupByRoutingAssertRowsEqual(t *testing.T, label string, got, want []Row) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: len(got)=%d want=%d\ngot=%+v\nwant=%+v", label, len(got), len(want), got, want)
	}
	for i := range want {
		if len(got[i].Values) != len(want[i].Values) {
			t.Fatalf("%s row[%d]: len(values)=%d want=%d", label, i, len(got[i].Values), len(want[i].Values))
		}
		for j, wv := range want[i].Values {
			gv := got[i].Values[j]
			if !reflect.DeepEqual(gv, wv) {
				t.Fatalf("%s row[%d][%d]: got=%+v want=%+v", label, i, j, gv, wv)
			}
		}
	}
}

func TestPlannerGroupBy_PrefersColumnarOverNonUniqueIndexedRowScan(t *testing.T) {
	metaJSON := `{
		"name": "w2_gb_idx_hybrid",
		"indexes": [
			{"name": "idx_tenant", "field": "tenant_id", "value_type": "string"},
			{"name": "idx_price", "field": "price", "value_type": "double"},
			{"name": "idx_uniq_code", "field": "code", "value_type": "string", "unique": true},
			{"name": "idx_uniq_compound", "components": [{"field": "tenant_id", "direction": 1}, {"field": "seq", "direction": 1}], "value_type": "bson-ordered-v2", "unique": true}
		],
		"options": {
			"column_sidecars": {
				"columns": [
					{"name": "tenant_id", "path": "tenant_id", "value_type": "string", "owner": "typed_column_part", "dictionary": true},
					{"name": "price", "path": "price", "value_type": "double", "owner": "typed_column_part"},
					{"name": "code", "path": "code", "value_type": "string", "owner": "typed_column_part", "dictionary": true},
					{"name": "seq", "path": "seq", "value_type": "int64", "owner": "typed_column_part"},
					{"name": "category", "path": "category", "value_type": "string", "owner": "typed_column_part", "dictionary": true},
					{"name": "amount", "path": "amount", "value_type": "int64", "owner": "typed_column_part"}
				]
			}
		}
	}`
	docs := [][]byte{
		[]byte(`{"tenant_id":"t1","price":12.5,"code":"c1","seq":1,"category":"books","amount":10,"extra":"x1"}`),
		[]byte(`{"tenant_id":"t1","price":19.5,"code":"c2","seq":2,"category":"books","amount":20,"extra":"x2"}`),
		[]byte(`{"tenant_id":"t1","price":12.5,"code":"c3","seq":3,"category":"games","amount":35,"extra":"x3"}`),
		[]byte(`{"tenant_id":"t2","price":99.5,"code":"c4","seq":1,"category":"books","amount":100,"extra":"x4"}`),
		[]byte(`{"tenant_id":"t2","price":50.0,"code":"c5","seq":2,"category":"music","amount":250,"extra":"x5"}`),
		[]byte(`{"tenant_id":"t3","price":75.0,"code":"c6","seq":1,"category":"games","amount":500,"extra":"x6"}`),
		[]byte(`{"tenant_id":"t_rare","price":88.5,"code":"c_rare1","seq":1,"category":"books","amount":7,"extra":"xr1"}`),
		[]byte(`{"tenant_id":"t_rare","price":88.5,"code":"c_rare2","seq":2,"category":"games","amount":9,"extra":"xr2"}`),
	}
	// Add 70 more rows for t1 (total 73 > rareIndexedGroupByLimit=64) and 70 for t2
	// so broad tenants execute on RouteColumnarScan while t_rare (2 rows <= 64)
	// uses the bounded-probe RouteIndexedRowScan fast path.
	for i := 0; i < 70; i++ {
		docs = append(docs,
			[]byte(fmt.Sprintf(`{"tenant_id":"t1","price":42.0,"code":"c1_extra_%03d","seq":%d,"category":"books","amount":1,"extra":"x1"}`, i, 10+i)),
			[]byte(fmt.Sprintf(`{"tenant_id":"t2","price":43.0,"code":"c2_extra_%03d","seq":%d,"category":"music","amount":2,"extra":"x2"}`, i, 10+i)),
		)
	}
	const t1RowCount = 73
	col, mgr := w2GroupByRoutingOpenCollection(t, metaJSON, docs)

	metaNoIdxJSON := `{
		"name": "w2_gb_noidx_hybrid",
		"options": {
			"column_sidecars": {
				"columns": [
					{"name": "tenant_id", "path": "tenant_id", "value_type": "string", "owner": "typed_column_part", "dictionary": true},
					{"name": "code", "path": "code", "value_type": "string", "owner": "typed_column_part", "dictionary": true},
					{"name": "seq", "path": "seq", "value_type": "int64", "owner": "typed_column_part"},
					{"name": "category", "path": "category", "value_type": "string", "owner": "typed_column_part", "dictionary": true},
					{"name": "amount", "path": "amount", "value_type": "int64", "owner": "typed_column_part"}
				]
			}
		}
	}`
	refCol, refMgr := w2GroupByRoutingOpenCollection(t, metaNoIdxJSON, docs)

	baseGroupBy := &GroupBySpec{
		Keys: []NamedExpr{{Name: "category", Expr: Field("category")}},
		Aggs: []AggSpec{
			{Name: "cnt", Op: AggCountStar},
			{Name: "sum_amt", Op: AggSum, Expr: Field("amount")},
		},
	}

	// 1. Explicit WHERE tenant_id = 't1' + GROUP BY category -> RouteColumnarScan, PrimaryDocsRead == 0, SelectedIndexes empty.
	planExplicit, err := Compile(col, mgr, QueryPlan{
		CollectionName: "w2_gb_idx_hybrid",
		Filter:         Eq(Field("tenant_id"), Lit(StringValue("t1"))),
		GroupBy:        baseGroupBy,
		OrderBy:        []OrderBySpec{{Field: "category"}},
	}, QueryOptions{})
	if err != nil {
		t.Fatalf("Compile(explicit): %v", err)
	}
	if got := planExplicit.Explain().Route; got != RouteColumnarScan {
		t.Fatalf("explicit GROUP BY route=%s, want %s", got, RouteColumnarScan)
	}
	if len(planExplicit.Explain().SelectedIndexes) != 0 {
		t.Fatalf("explicit GROUP BY stale SelectedIndexes=%v, want empty", planExplicit.Explain().SelectedIndexes)
	}
	if len(planExplicit.Explain().PushedPredicates) != 0 {
		t.Fatalf("explicit GROUP BY stale PushedPredicates=%v, want empty", planExplicit.Explain().PushedPredicates)
	}
	resExplicit, err := planExplicit.Execute(context.Background())
	if err != nil {
		t.Fatalf("Execute(explicit): %v", err)
	}
	if resExplicit.Stats.Route != RouteColumnarScan || resExplicit.Stats.PrimaryDocsRead != 0 {
		t.Fatalf("explicit stats=%+v, want RouteColumnarScan & PrimaryDocsRead=0", resExplicit.Stats)
	}
	refExplicit, err := Compile(refCol, refMgr, QueryPlan{
		CollectionName: "w2_gb_noidx_hybrid",
		Filter:         Eq(Field("tenant_id"), Lit(StringValue("t1"))),
		GroupBy:        baseGroupBy,
		OrderBy:        []OrderBySpec{{Field: "category"}},
	}, QueryOptions{})
	if err != nil {
		t.Fatalf("Compile(ref explicit): %v", err)
	}
	wantExplicit, err := refExplicit.Execute(context.Background())
	if err != nil {
		t.Fatalf("Execute(ref explicit): %v", err)
	}
	w2GroupByRoutingAssertRowsEqual(t, "explicit GROUP BY", resExplicit.Rows, wantExplicit.Rows)

	// 2. Full-key unique equality on single-field unique index -> MUST stay on RouteIndexedRowScan.
	planUniqSingle, err := Compile(col, mgr, QueryPlan{
		CollectionName: "w2_gb_idx_hybrid",
		Filter:         Eq(Field("code"), Lit(StringValue("c1"))),
		GroupBy:        baseGroupBy,
	}, QueryOptions{})
	if err != nil {
		t.Fatalf("Compile(uniq single): %v", err)
	}
	if got := planUniqSingle.Explain().Route; got != RouteIndexedRowScan {
		t.Fatalf("full-key unique single GROUP BY route=%s, want %s", got, RouteIndexedRowScan)
	}

	// 3. Full-key unique equality on compound unique index (tenant_id + seq) -> MUST stay on RouteIndexedRowScan.
	planUniqCompoundFull, err := Compile(col, mgr, QueryPlan{
		CollectionName: "w2_gb_idx_hybrid",
		Filter: And(
			Eq(Field("tenant_id"), Lit(StringValue("t1"))),
			Eq(Field("seq"), Lit(Int64Value(2))),
		),
		GroupBy: baseGroupBy,
	}, QueryOptions{})
	if err != nil {
		t.Fatalf("Compile(uniq compound full): %v", err)
	}
	if got := planUniqCompoundFull.Explain().Route; got != RouteIndexedRowScan {
		t.Fatalf("full-key compound unique GROUP BY route=%s, want %s", got, RouteIndexedRowScan)
	}

	// 4. Partial prefix of compound unique index (only tenant_id) -> routes to RouteColumnarScan!
	metaCompoundOnlyJSON := `{
		"name": "w2_gb_compound_uniq_only",
		"indexes": [
			{"name": "idx_uniq_compound", "components": [{"field": "tenant_id", "direction": 1}, {"field": "seq", "direction": 1}], "value_type": "bson-ordered-v2", "unique": true}
		],
		"options": {
			"column_sidecars": {
				"columns": [
					{"name": "tenant_id", "path": "tenant_id", "value_type": "string", "owner": "typed_column_part", "dictionary": true},
					{"name": "seq", "path": "seq", "value_type": "int64", "owner": "typed_column_part"},
					{"name": "category", "path": "category", "value_type": "string", "owner": "typed_column_part", "dictionary": true},
					{"name": "amount", "path": "amount", "value_type": "int64", "owner": "typed_column_part"}
				]
			}
		}
	}`
	colComp, mgrComp := w2GroupByRoutingOpenCollection(t, metaCompoundOnlyJSON, docs)
	planPartialPrefix, err := Compile(colComp, mgrComp, QueryPlan{
		CollectionName: "w2_gb_compound_uniq_only",
		Filter:         Eq(Field("tenant_id"), Lit(StringValue("t1"))),
		GroupBy:        baseGroupBy,
	}, QueryOptions{})
	if err != nil {
		t.Fatalf("Compile(partial compound unique): %v", err)
	}
	if got := planPartialPrefix.Explain().Route; got != RouteColumnarScan {
		t.Fatalf("partial-prefix compound unique GROUP BY route=%s, want %s", got, RouteColumnarScan)
	}
	if len(planPartialPrefix.Explain().SelectedIndexes) != 0 {
		t.Fatalf("partial-prefix compound unique stale SelectedIndexes=%v, want empty", planPartialPrefix.Explain().SelectedIndexes)
	}

	// 5. Short 2-value OR on unique index (code = 'c1' OR code = 'c4', folded to 2-value IN) ->
	// bounded to <= 2 rows, so RouteIndexedRowScan is preserved; large (> 16) unique IN routes to RouteColumnarScan.
	planOrUniq, err := Compile(col, mgr, QueryPlan{
		CollectionName: "w2_gb_idx_hybrid",
		Filter: Or(
			Eq(Field("code"), Lit(StringValue("c1"))),
			Eq(Field("code"), Lit(StringValue("c4"))),
		),
		GroupBy: baseGroupBy,
		OrderBy: []OrderBySpec{{Field: "category"}},
	}, QueryOptions{})
	if err != nil {
		t.Fatalf("Compile(OR unique): %v", err)
	}
	if got := planOrUniq.Explain().Route; got != RouteIndexedRowScan {
		t.Fatalf("short OR unique GROUP BY route=%s, want %s", got, RouteIndexedRowScan)
	}
	resOrUniq, err := planOrUniq.Execute(context.Background())
	if err != nil {
		t.Fatalf("Execute(OR unique): %v", err)
	}
	if len(resOrUniq.Rows) != 1 || resOrUniq.Rows[0].Values[1].I64 != 2 || resOrUniq.Rows[0].Values[2].I64 != 110 {
		t.Fatalf("short OR unique result mismatch: stats=%+v rows=%+v", resOrUniq.Stats, resOrUniq.Rows)
	}

	largeUniqIn := make([]Value, 20)
	largeUniqIn[0] = StringValue("c1")
	largeUniqIn[1] = StringValue("c4")
	for i := 2; i < len(largeUniqIn); i++ {
		largeUniqIn[i] = StringValue(fmt.Sprintf("c_miss_%02d", i))
	}
	planLargeUniqIn, err := Compile(col, mgr, QueryPlan{
		CollectionName: "w2_gb_idx_hybrid",
		Filter:         &Expr{Kind: ExprInList, Child: Field("code"), List: largeUniqIn},
		GroupBy:        baseGroupBy,
		OrderBy:        []OrderBySpec{{Field: "category"}},
	}, QueryOptions{})
	if err != nil {
		t.Fatalf("Compile(large unique IN): %v", err)
	}
	if got := planLargeUniqIn.Explain().Route; got != RouteColumnarScan {
		t.Fatalf("large unique IN GROUP BY route=%s, want %s", got, RouteColumnarScan)
	}
	resLargeUniqIn, err := planLargeUniqIn.Execute(context.Background())
	if err != nil {
		t.Fatalf("Execute(large unique IN): %v", err)
	}
	// Only 2 rows match (<= rareIndexedGroupByLimit), so the bounded index probe
	// switches execution to RouteIndexedRowScan instead of scanning all columnar rows.
	if resLargeUniqIn.Stats.Route != RouteIndexedRowScan || resLargeUniqIn.Stats.PrimaryDocsRead != 2 || len(resLargeUniqIn.Rows) != 1 || resLargeUniqIn.Rows[0].Values[1].I64 != 2 || resLargeUniqIn.Rows[0].Values[2].I64 != 110 {
		t.Fatalf("sparse large unique IN result mismatch: stats=%+v rows=%+v", resLargeUniqIn.Stats, resLargeUniqIn.Rows)
	}

	denseUniqIn := make([]Value, 0, 72)
	denseUniqIn = append(denseUniqIn, StringValue("c1"), StringValue("c4"))
	for i := 0; i < 70; i++ {
		denseUniqIn = append(denseUniqIn, StringValue(fmt.Sprintf("c1_extra_%03d", i)))
	}
	planDenseUniqIn, err := Compile(col, mgr, QueryPlan{
		CollectionName: "w2_gb_idx_hybrid",
		Filter:         &Expr{Kind: ExprInList, Child: Field("code"), List: denseUniqIn},
		GroupBy:        baseGroupBy,
		OrderBy:        []OrderBySpec{{Field: "category"}},
	}, QueryOptions{})
	if err != nil {
		t.Fatalf("Compile(dense unique IN): %v", err)
	}
	if got := planDenseUniqIn.Explain().Route; got != RouteColumnarScan {
		t.Fatalf("dense unique IN GROUP BY route=%s, want %s", got, RouteColumnarScan)
	}
	resDenseUniqIn, err := planDenseUniqIn.Execute(context.Background())
	if err != nil {
		t.Fatalf("Execute(dense unique IN): %v", err)
	}
	if resDenseUniqIn.Stats.Route != RouteColumnarScan || resDenseUniqIn.Stats.PrimaryDocsRead != 0 || len(resDenseUniqIn.Rows) != 1 || resDenseUniqIn.Rows[0].Values[1].I64 != 72 || resDenseUniqIn.Rows[0].Values[2].I64 != 180 {
		t.Fatalf("dense large unique IN result mismatch: stats=%+v rows=%+v", resDenseUniqIn.Stats, resDenseUniqIn.Rows)
	}

	// 6. Non-GroupBy OLTP lookup (WHERE tenant_id = 't1' LIMIT 10) -> MUST stay on RouteIndexedRowScan.
	planOLTP, err := Compile(col, mgr, QueryPlan{
		CollectionName: "w2_gb_idx_hybrid",
		Filter:         Eq(Field("tenant_id"), Lit(StringValue("t1"))),
		PostProject: []NamedExpr{
			{Name: "category", Expr: Field("category")},
			{Name: "amount", Expr: Field("amount")},
		},
		Limit: 10,
	}, QueryOptions{})
	if err != nil {
		t.Fatalf("Compile(OLTP): %v", err)
	}
	if got := planOLTP.Explain().Route; got != RouteIndexedRowScan {
		t.Fatalf("non-GroupBy OLTP lookup route=%s, want %s", got, RouteIndexedRowScan)
	}

	// 7. GROUP BY referencing a non-columnarized field ("extra") -> falls back cleanly to RouteIndexedRowScan.
	planNonCol, err := Compile(col, mgr, QueryPlan{
		CollectionName: "w2_gb_idx_hybrid",
		Filter:         Eq(Field("tenant_id"), Lit(StringValue("t1"))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "extra", Expr: Field("extra")}},
			Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
		},
	}, QueryOptions{})
	if err != nil {
		t.Fatalf("Compile(non-columnarized GROUP BY): %v", err)
	}
	if got := planNonCol.Explain().Route; got != RouteIndexedRowScan {
		t.Fatalf("non-columnarized GROUP BY route=%s, want %s", got, RouteIndexedRowScan)
	}

	// 8. Positive MaxScanDocs budget with selective index predicate -> MUST stay on RouteIndexedRowScan
	// so a surviving columnar granule with more total rows (148) than MaxScanDocs (73) does not
	// spuriously fail with ErrScanLimitExceeded when only 73 rows match tenant_id = 't1'.
	planMaxScan, err := Compile(col, mgr, QueryPlan{
		CollectionName: "w2_gb_idx_hybrid",
		Filter:         Eq(Field("tenant_id"), Lit(StringValue("t1"))),
		GroupBy:        baseGroupBy,
		OrderBy:        []OrderBySpec{{Field: "category"}},
	}, QueryOptions{MaxScanDocs: t1RowCount})
	if err != nil {
		t.Fatalf("Compile(MaxScanDocs): %v", err)
	}
	if got := planMaxScan.Explain().Route; got != RouteIndexedRowScan {
		t.Fatalf("MaxScanDocs GROUP BY route=%s, want %s", got, RouteIndexedRowScan)
	}
	resMaxScan, err := planMaxScan.Execute(context.Background())
	if err != nil {
		t.Fatalf("Execute(MaxScanDocs=%d): %v", t1RowCount, err)
	}
	w2GroupByRoutingAssertRowsEqual(t, "MaxScanDocs GROUP BY", resMaxScan.Rows, wantExplicit.Rows)

	// 8b. Selective float64 equality on a non-unique double index -> columnar fast filter
	// cannot push down float64 equality, so planner MUST preserve RouteIndexedRowScan.
	planFloatEq, err := Compile(col, mgr, QueryPlan{
		CollectionName: "w2_gb_idx_hybrid",
		Filter:         Eq(Field("price"), Lit(Float64Value(12.5))),
		GroupBy:        baseGroupBy,
		OrderBy:        []OrderBySpec{{Field: "category"}},
	}, QueryOptions{})
	if err != nil {
		t.Fatalf("Compile(float64 eq): %v", err)
	}
	if got := planFloatEq.Explain().Route; got != RouteIndexedRowScan {
		t.Fatalf("selective float64 eq GROUP BY route=%s, want %s", got, RouteIndexedRowScan)
	}
	resFloatEq, err := planFloatEq.Execute(context.Background())
	if err != nil {
		t.Fatalf("Execute(float64 eq): %v", err)
	}
	if len(resFloatEq.Rows) != 2 || resFloatEq.Rows[0].Values[1].I64 != 1 || resFloatEq.Rows[0].Values[2].I64 != 10 || resFloatEq.Rows[1].Values[1].I64 != 1 || resFloatEq.Rows[1].Values[2].I64 != 35 {
		t.Fatalf("float64 eq GROUP BY rows=%+v, want [{books 1 10} {games 1 35}]", resFloatEq.Rows)
	}

	// 8c. Adding `AND price IS NOT NULL` to selective float64 equality MUST STILL preserve
	// RouteIndexedRowScan (nullability-only fast predicates must not discard a selective double index).
	planFloatEqNotNull, err := Compile(col, mgr, QueryPlan{
		CollectionName: "w2_gb_idx_hybrid",
		Filter: And(
			Eq(Field("price"), Lit(Float64Value(12.5))),
			IsNotNull(Field("price")),
		),
		GroupBy: baseGroupBy,
		OrderBy: []OrderBySpec{{Field: "category"}},
	}, QueryOptions{})
	if err != nil {
		t.Fatalf("Compile(float64 eq AND IS NOT NULL): %v", err)
	}
	if got := planFloatEqNotNull.Explain().Route; got != RouteIndexedRowScan {
		t.Fatalf("selective float64 eq + IS NOT NULL GROUP BY route=%s, want %s", got, RouteIndexedRowScan)
	}
	resFloatEqNN, err := planFloatEqNotNull.Execute(context.Background())
	if err != nil {
		t.Fatalf("Execute(float64 eq AND IS NOT NULL): %v", err)
	}
	w2GroupByRoutingAssertRowsEqual(t, "float64 eq + IS NOT NULL GROUP BY", resFloatEqNN.Rows, resFloatEq.Rows)

	// 8d. Short positive IN list on single-field unique index and compound unique index -> RouteIndexedRowScan.
	planUniqInSingle, err := Compile(col, mgr, QueryPlan{
		CollectionName: "w2_gb_idx_hybrid",
		Filter:         &Expr{Kind: ExprInList, Child: Field("code"), List: []Value{StringValue("c1"), StringValue("c4")}},
		GroupBy:        baseGroupBy,
	}, QueryOptions{})
	if err != nil {
		t.Fatalf("Compile(unique single IN): %v", err)
	}
	if got := planUniqInSingle.Explain().Route; got != RouteIndexedRowScan {
		t.Fatalf("unique single IN GROUP BY route=%s, want %s", got, RouteIndexedRowScan)
	}
	planUniqInCompound, err := Compile(col, mgr, QueryPlan{
		CollectionName: "w2_gb_idx_hybrid",
		Filter: And(
			Eq(Field("tenant_id"), Lit(StringValue("t1"))),
			&Expr{Kind: ExprInList, Child: Field("seq"), List: []Value{Int64Value(1), Int64Value(2)}},
		),
		GroupBy: baseGroupBy,
	}, QueryOptions{})
	if err != nil {
		t.Fatalf("Compile(unique compound IN): %v", err)
	}
	if got := planUniqInCompound.Explain().Route; got != RouteIndexedRowScan {
		t.Fatalf("unique compound IN GROUP BY route=%s, want %s", got, RouteIndexedRowScan)
	}

	// 8e. Compound non-unique index (tenant_id, price) with pushable string prefix AND
	// unpushable double equality -> MUST preserve RouteIndexedRowScan.
	metaCompDoubleJSON := `{
		"name": "w2_gb_comp_double",
		"indexes": [
			{"name": "idx_tenant_price", "components": [{"field": "tenant_id", "direction": 1}, {"field": "price", "direction": 1}], "value_type": "bson-ordered-v2"},
			{"name": "idx_seq_v2", "components": [{"field": "seq", "direction": 1}], "value_type": "bson-ordered-v2"}
		],
		"options": {
			"column_sidecars": {
				"columns": [
					{"name": "tenant_id", "path": "tenant_id", "value_type": "string", "owner": "typed_column_part", "dictionary": true},
					{"name": "price", "path": "price", "value_type": "double", "owner": "typed_column_part"},
					{"name": "seq", "path": "seq", "value_type": "int64", "owner": "typed_column_part"},
					{"name": "category", "path": "category", "value_type": "string", "owner": "typed_column_part", "dictionary": true},
					{"name": "amount", "path": "amount", "value_type": "int64", "owner": "typed_column_part"}
				]
			}
		}
	}`
	colCompDouble, mgrCompDouble := w2GroupByRoutingOpenCollection(t, metaCompDoubleJSON, docs)
	planCompDouble, err := Compile(colCompDouble, mgrCompDouble, QueryPlan{
		CollectionName: "w2_gb_comp_double",
		Filter: And(
			Eq(Field("tenant_id"), Lit(StringValue("t1"))),
			Eq(Field("price"), Lit(Float64Value(12.5))),
		),
		GroupBy: baseGroupBy,
	}, QueryOptions{})
	if err != nil {
		t.Fatalf("Compile(compound prefix+double): %v", err)
	}
	if got := planCompDouble.Explain().Route; got != RouteIndexedRowScan {
		t.Fatalf("compound (tenant_id, price) with double eq route=%s, want %s", got, RouteIndexedRowScan)
	}

	// 8f. Indexed range with broad integer lower bound + selective fractional upper bound
	// (seq >= 0 AND seq <= 1.5) -> fractional upper bound is residual, MUST preserve RouteIndexedRowScan.
	planFracRange, err := Compile(colCompDouble, mgrCompDouble, QueryPlan{
		CollectionName: "w2_gb_comp_double",
		Filter: And(
			Gte(Field("seq"), Lit(Int64Value(0))),
			Lte(Field("seq"), Lit(Float64Value(1.5))),
		),
		GroupBy: baseGroupBy,
	}, QueryOptions{})
	if err != nil {
		t.Fatalf("Compile(fractional upper range): %v", err)
	}
	if got := planFracRange.Explain().Route; got != RouteIndexedRowScan {
		t.Fatalf("broad int lower + fractional upper range route=%s, want %s", got, RouteIndexedRowScan)
	}

	// 8g. Columnar GROUP BY runtime fallback preserves displaced index predicates (RouteIndexedRowScan)
	// instead of falling back to full-collection RouteParallelProjectedScan.
	if len(planExplicit.fallbackIndexPreds) == 0 {
		t.Fatalf("expected planExplicit to retain fallbackIndexPreds for displaced idx_tenant")
	}
	var fbStats ExecutionStats
	fbRows, err := planExplicit.execColumnarFallback(context.Background(), &fbStats)
	if err != nil {
		t.Fatalf("execColumnarFallback: %v", err)
	}
	if fbStats.Route != RouteIndexedRowScan {
		t.Fatalf("execColumnarFallback route=%s, want %s", fbStats.Route, RouteIndexedRowScan)
	}
	if fbStats.PrimaryDocsRead != t1RowCount {
		t.Fatalf("execColumnarFallback PrimaryDocsRead=%d, want %d (tenant t1 index candidates only)", fbStats.PrimaryDocsRead, t1RowCount)
	}
	w2GroupByRoutingAssertRowsEqual(t, "execColumnarFallback GROUP BY", fbRows, wantExplicit.Rows)

	// 8g2. Skewed rare dictionary-string value (t_rare has 2 rows <= rareIndexedGroupByLimit=64) ->
	// bounded covering-count probe keeps runtime execution on RouteIndexedRowScan (PrimaryDocsRead=2).
	planRare, err := Compile(col, mgr, QueryPlan{
		CollectionName: "w2_gb_idx_hybrid",
		Filter:         Eq(Field("tenant_id"), Lit(StringValue("t_rare"))),
		GroupBy:        baseGroupBy,
		OrderBy:        []OrderBySpec{{Field: "category"}},
	}, QueryOptions{})
	if err != nil {
		t.Fatalf("Compile(rare dict eq): %v", err)
	}
	resRare, err := planRare.Execute(context.Background())
	if err != nil {
		t.Fatalf("Execute(rare dict eq): %v", err)
	}
	if resRare.Stats.Route != RouteIndexedRowScan || resRare.Stats.PrimaryDocsRead != 2 {
		t.Fatalf("rare dict eq stats=%+v, want RouteIndexedRowScan & PrimaryDocsRead=2", resRare.Stats)
	}
	if len(resRare.Rows) != 2 || resRare.Rows[0].Values[2].I64 != 7 || resRare.Rows[1].Values[2].I64 != 9 {
		t.Fatalf("rare dict eq rows=%+v, want [{books 1 7} {games 1 9}]", resRare.Rows)
	}

	// 8h. Empty-input global aggregate parity under Mongo NullSemantics (SUM -> 0, PUSH -> []
	// matching RouteIndexedRowScan / arenaGroupTable.Finalize) directly on columnar scan.
	planEmptyMongoNoIdx, err := Compile(refCol, refMgr, QueryPlan{
		CollectionName: "w2_gb_noidx_hybrid",
		Filter:         Eq(Field("tenant_id"), Lit(StringValue("t_nonexistent"))),
		GroupBy: &GroupBySpec{
			Aggs: []AggSpec{
				{Name: "cnt", Op: AggCountStar},
				{Name: "sum_amt", Op: AggSum, Expr: Field("amount")},
				{Name: "cats", Op: AggPush, Expr: Field("category")},
			},
		},
	}, QueryOptions{NullSemantics: NullSemanticsMongo})
	if err != nil {
		t.Fatalf("Compile(empty Mongo global agg noidx): %v", err)
	}
	resEmptyMongoCol, err := planEmptyMongoNoIdx.Execute(context.Background())
	if err != nil {
		t.Fatalf("Execute(empty Mongo global agg noidx): %v", err)
	}
	if resEmptyMongoCol.Stats.Route != RouteColumnarScan {
		t.Fatalf("empty Mongo global agg noidx route=%s, want %s", resEmptyMongoCol.Stats.Route, RouteColumnarScan)
	}
	planEmptyMongo, err := Compile(col, mgr, QueryPlan{
		CollectionName: "w2_gb_idx_hybrid",
		Filter:         Eq(Field("tenant_id"), Lit(StringValue("t_nonexistent"))),
		GroupBy: &GroupBySpec{
			Aggs: []AggSpec{
				{Name: "cnt", Op: AggCountStar},
				{Name: "sum_amt", Op: AggSum, Expr: Field("amount")},
				{Name: "cats", Op: AggPush, Expr: Field("category")},
			},
		},
	}, QueryOptions{NullSemantics: NullSemanticsMongo})
	if err != nil {
		t.Fatalf("Compile(empty Mongo global agg): %v", err)
	}
	resEmptyMongo, err := planEmptyMongo.Execute(context.Background())
	if err != nil {
		t.Fatalf("Execute(empty Mongo global agg): %v", err)
	}
	w2GroupByRoutingAssertRowsEqual(t, "empty Mongo global agg", resEmptyMongoCol.Rows, resEmptyMongo.Rows)
	if len(resEmptyMongoCol.Rows) != 1 || resEmptyMongoCol.Rows[0].Values[1].Kind != KindInt64 || resEmptyMongoCol.Rows[0].Values[1].I64 != 0 || resEmptyMongoCol.Rows[0].Values[2].Kind != KindArray || len(resEmptyMongoCol.Rows[0].Values[2].Elems) != 0 {
		t.Fatalf("empty Mongo global agg got=%+v, want [0 0 []]", resEmptyMongoCol.Rows)
	}

	// 8i. Indexed dictionary:false string column -> MUST preserve RouteIndexedRowScan.
	metaNoDictJSON := `{
		"name": "w2_gb_nodict_str",
		"indexes": [
			{"name": "idx_tag", "field": "tag", "value_type": "string"}
		],
		"options": {
			"column_sidecars": {
				"columns": [
					{"name": "tag", "path": "tag", "value_type": "string", "owner": "typed_column_part", "dictionary": false},
					{"name": "category", "path": "category", "value_type": "string", "owner": "typed_column_part", "dictionary": true},
					{"name": "amount", "path": "amount", "value_type": "int64", "owner": "typed_column_part"}
				]
			}
		}
	}`
	noDictDocs := [][]byte{
		[]byte(`{"tag":"alpha","category":"books","amount":10}`),
		[]byte(`{"tag":"beta","category":"games","amount":20}`),
	}
	colNoDict, mgrNoDict := w2GroupByRoutingOpenCollection(t, metaNoDictJSON, noDictDocs)
	planNoDict, err := Compile(colNoDict, mgrNoDict, QueryPlan{
		CollectionName: "w2_gb_nodict_str",
		Filter:         Eq(Field("tag"), Lit(StringValue("alpha"))),
		GroupBy:        baseGroupBy,
	}, QueryOptions{})
	if err != nil {
		t.Fatalf("Compile(non-dict string): %v", err)
	}
	if got := planNoDict.Explain().Route; got != RouteIndexedRowScan {
		t.Fatalf("indexed dictionary:false string GROUP BY route=%s, want %s", got, RouteIndexedRowScan)
	}

	// 8j. Skewed non-unique integer index (WHERE seq = 1 where granules span [0..3]) ->
	// integer min/max cannot prune rare values inside range, so MUST preserve RouteIndexedRowScan.
	planIntEq, err := Compile(colCompDouble, mgrCompDouble, QueryPlan{
		CollectionName: "w2_gb_comp_double",
		Filter:         Eq(Field("seq"), Lit(Int64Value(1))),
		GroupBy:        baseGroupBy,
	}, QueryOptions{})
	if err != nil {
		t.Fatalf("Compile(non-unique int eq): %v", err)
	}
	if got := planIntEq.Explain().Route; got != RouteIndexedRowScan {
		t.Fatalf("non-unique int eq GROUP BY route=%s, want %s", got, RouteIndexedRowScan)
	}

	// 8k. Bound parameter ($1) literal-vs-parameter zone pruning & compile-time snapshot parity
	// (mutating the caller-owned Params slice between Compile and Execute must NOT change pruning or results).
	callerParams := []Value{StringValue("t1")}
	planParam, err := Compile(col, mgr, QueryPlan{
		CollectionName: "w2_gb_idx_hybrid",
		Filter:         Eq(Field("tenant_id"), &Expr{Kind: ExprParamRef, ParamIndex: 0}),
		GroupBy:        baseGroupBy,
		OrderBy:        []OrderBySpec{{Field: "category"}},
	}, QueryOptions{Params: callerParams})
	if err != nil {
		t.Fatalf("Compile(param eq): %v", err)
	}
	callerParams[0] = StringValue("t2")
	if got := planParam.Explain().Route; got != RouteColumnarScan {
		t.Fatalf("param GROUP BY route=%s, want %s", got, RouteColumnarScan)
	}
	if zpreds := planParam.extractColumnarZonePredicates(); len(zpreds) == 0 || zpreds[0].StrVal != "t1" {
		t.Fatalf("param extractColumnarZonePredicates=%+v, want StrVal=\"t1\" (compile-time snapshot)", zpreds)
	}
	resParam, err := planParam.Execute(context.Background())
	if err != nil {
		t.Fatalf("Execute(param eq): %v", err)
	}
	w2GroupByRoutingAssertRowsEqual(t, "param GROUP BY", resParam.Rows, wantExplicit.Rows)

	// 8l. Cross-namespace Name/Path collision on grouping key (group_key stored as "bucket",
	// later field has path "bucket" -> row_asset) MUST fail closed to RouteIndexedRowScan.
	metaColCollisionJSON := fmt.Sprintf(`{
		"name": "w2_gb_col_collision",
		"indexes": [
			{"name": "idx_tenant", "field": "tenant_id", "value_type": "string"}
		],
		"options": {
			"column_sidecars": {
				"columns": [
					{"name": "tenant_id", "path": "tenant_id", "value_type": "string", "owner": "typed_column_part", "dictionary": true},
					{"name": "bucket", "path": "group_key", "value_type": "string", "owner": "typed_column_part", "dictionary": true},
					{"name": "other_bucket", "path": "bucket", "value_type": "string", "owner": %q},
					{"name": "amount", "path": "amount", "value_type": "int64", "owner": "typed_column_part"}
				]
			}
		}
	}`, string(collections.TypedStorageOwnerRowAsset))
	collDocs := [][]byte{
		[]byte(`{"tenant_id":"t1","group_key":"real_g","bucket":"wrong_b","amount":15}`),
		[]byte(`{"tenant_id":"t1","group_key":"real_g","bucket":"wrong_b","amount":25}`),
	}
	colColl, mgrColl := w2GroupByRoutingOpenCollection(t, metaColCollisionJSON, collDocs)
	planColl, err := Compile(colColl, mgrColl, QueryPlan{
		CollectionName: "w2_gb_col_collision",
		Filter:         Eq(Field("tenant_id"), Lit(StringValue("t1"))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "gk", Expr: Field("group_key")}},
			Aggs: []AggSpec{
				{Name: "cnt", Op: AggCountStar},
				{Name: "sum_amt", Op: AggSum, Expr: Field("amount")},
			},
		},
	}, QueryOptions{})
	if err != nil {
		t.Fatalf("Compile(name/path collision): %v", err)
	}
	if got := planColl.Explain().Route; got != RouteIndexedRowScan {
		t.Fatalf("name/path collision GROUP BY route=%s, want %s", got, RouteIndexedRowScan)
	}
	resColl, err := planColl.Execute(context.Background())
	if err != nil {
		t.Fatalf("Execute(name/path collision): %v", err)
	}
	if len(resColl.Rows) != 1 || string(resColl.Rows[0].Values[0].Bytes) != "real_g" || resColl.Rows[0].Values[1].I64 != 2 || resColl.Rows[0].Values[2].I64 != 40 {
		t.Fatalf("name/path collision rows=%+v, want [real_g 2 40]", resColl.Rows)
	}

	// 9. RLS single-tenant and multi-org TenantIDs GROUP BY on indexed hybrid collection -> RouteColumnarScan + parity.
	col.SetRLSPolicy(collections.RLSPolicy{Enabled: true, TenantField: "tenant_id"})
	refCol.SetRLSPolicy(collections.RLSPolicy{Enabled: true, TenantField: "tenant_id"})

	planRLS, err := Compile(col, mgr, QueryPlan{
		CollectionName: "w2_gb_idx_hybrid",
		GroupBy:        baseGroupBy,
		OrderBy:        []OrderBySpec{{Field: "category"}},
	}, QueryOptions{})
	if err != nil {
		t.Fatalf("Compile(RLS): %v", err)
	}
	refPlanRLS, err := Compile(refCol, refMgr, QueryPlan{
		CollectionName: "w2_gb_noidx_hybrid",
		GroupBy:        baseGroupBy,
		OrderBy:        []OrderBySpec{{Field: "category"}},
	}, QueryOptions{})
	if err != nil {
		t.Fatalf("Compile(ref RLS): %v", err)
	}

	ctxSingle := collections.WithPrincipal(context.Background(), collections.Principal{TenantID: "t1"})
	resRLSSingle, err := planRLS.Execute(ctxSingle)
	if err != nil {
		t.Fatalf("Execute(RLS single): %v", err)
	}
	if resRLSSingle.Stats.Route != RouteColumnarScan || resRLSSingle.Stats.PrimaryDocsRead != 0 {
		t.Fatalf("RLS single stats=%+v, want RouteColumnarScan & PrimaryDocsRead=0", resRLSSingle.Stats)
	}
	wantRLSSingle, err := refPlanRLS.Execute(ctxSingle)
	if err != nil {
		t.Fatalf("Execute(ref RLS single): %v", err)
	}
	w2GroupByRoutingAssertRowsEqual(t, "RLS single GROUP BY", resRLSSingle.Rows, wantRLSSingle.Rows)

	ctxMulti := collections.WithPrincipal(context.Background(), collections.Principal{TenantIDs: []string{"t1", "t2"}})
	resRLSMulti, err := planRLS.Execute(ctxMulti)
	if err != nil {
		t.Fatalf("Execute(RLS multi): %v", err)
	}
	if resRLSMulti.Stats.Route != RouteColumnarScan || resRLSMulti.Stats.PrimaryDocsRead != 0 {
		t.Fatalf("RLS multi stats=%+v, want RouteColumnarScan & PrimaryDocsRead=0", resRLSMulti.Stats)
	}
	wantRLSMulti, err := refPlanRLS.Execute(ctxMulti)
	if err != nil {
		t.Fatalf("Execute(ref RLS multi): %v", err)
	}
	w2GroupByRoutingAssertRowsEqual(t, "RLS multi GROUP BY", resRLSMulti.Rows, wantRLSMulti.Rows)
}

func TestPlannerGroupBy_RareConjunctWithCommonSiblingIndex(t *testing.T) {
	metaJSON := `{
		"name": "w2_gb_rare_sibling_idx",
		"indexes": [
			{"name": "idx_status", "field": "status", "value_type": "string"},
			{"name": "idx_tenant", "field": "tenant_id", "value_type": "string"}
		],
		"options": {
			"column_sidecars": {
				"columns": [
					{"name": "status", "path": "status", "value_type": "string", "owner": "typed_column_part", "dictionary": true},
					{"name": "tenant_id", "path": "tenant_id", "value_type": "string", "owner": "typed_column_part", "dictionary": true},
					{"name": "category", "path": "category", "value_type": "string", "owner": "typed_column_part", "dictionary": true},
					{"name": "amount", "path": "amount", "value_type": "int64", "owner": "typed_column_part"}
				]
			}
		}
	}`
	metaNoIdxJSON := `{
		"name": "w2_gb_rare_sibling_noidx",
		"options": {
			"column_sidecars": {
				"columns": [
					{"name": "status", "path": "status", "value_type": "string", "owner": "typed_column_part", "dictionary": true},
					{"name": "tenant_id", "path": "tenant_id", "value_type": "string", "owner": "typed_column_part", "dictionary": true},
					{"name": "category", "path": "category", "value_type": "string", "owner": "typed_column_part", "dictionary": true},
					{"name": "amount", "path": "amount", "value_type": "int64", "owner": "typed_column_part"}
				]
			}
		}
	}`

	docs := make([][]byte, 0, 152)
	for i := 0; i < 150; i++ {
		docs = append(docs, []byte(fmt.Sprintf(`{"status":"active","tenant_id":"t_common","category":"books","amount":%d}`, i+1)))
	}
	docs = append(docs,
		[]byte(`{"status":"active","tenant_id":"t_rare","category":"books","amount":7}`),
		[]byte(`{"status":"archived","tenant_id":"t_rare","category":"games","amount":9}`),
	)

	col, mgr := w2GroupByRoutingOpenCollection(t, metaJSON, docs)
	refCol, refMgr := w2GroupByRoutingOpenCollection(t, metaNoIdxJSON, docs)

	gb := &GroupBySpec{
		Keys: []NamedExpr{{Name: "category", Expr: Field("category")}},
		Aggs: []AggSpec{
			{Name: "cnt", Op: AggCountStar},
			{Name: "sum_amt", Op: AggSum, Expr: Field("amount")},
		},
	}

	// Common conjunct listed first + rare conjunct listed second:
	// the runtime fallback must fetch candidates ONLY from the rare conjunct (2 candidates),
	// never materializing the 151-row posting list for status = 'active', and must apply the
	// full WHERE filter so the archived t_rare row is excluded.
	filterRareAndCommon := And(
		Eq(Field("status"), Lit(StringValue("active"))),
		Eq(Field("tenant_id"), Lit(StringValue("t_rare"))),
	)
	planRare, err := Compile(col, mgr, QueryPlan{
		CollectionName: "w2_gb_rare_sibling_idx",
		Filter:         filterRareAndCommon,
		GroupBy:        gb,
		OrderBy:        []OrderBySpec{{Field: "category"}},
	}, QueryOptions{})
	if err != nil {
		t.Fatalf("Compile(rare+common): %v", err)
	}
	if got := planRare.Explain().Route; got != RouteColumnarScan {
		t.Fatalf("rare+common Explain route=%s, want %s", got, RouteColumnarScan)
	}
	resRare, err := planRare.Execute(context.Background())
	if err != nil {
		t.Fatalf("Execute(rare+common): %v", err)
	}
	if resRare.Stats.Route != RouteIndexedRowScan {
		t.Fatalf("rare+common Exec route=%s, want %s", resRare.Stats.Route, RouteIndexedRowScan)
	}
	if resRare.Stats.IndexCandidates != 2 || resRare.Stats.PrimaryDocsRead != 2 {
		t.Fatalf("rare+common stats=%+v, want IndexCandidates=2 and PrimaryDocsRead=2 (must not scan common status index)", resRare.Stats)
	}
	refPlanRare, err := Compile(refCol, refMgr, QueryPlan{
		CollectionName: "w2_gb_rare_sibling_noidx",
		Filter:         filterRareAndCommon,
		GroupBy:        gb,
		OrderBy:        []OrderBySpec{{Field: "category"}},
	}, QueryOptions{})
	if err != nil {
		t.Fatalf("Compile(ref rare+common): %v", err)
	}
	wantRare, err := refPlanRare.Execute(context.Background())
	if err != nil {
		t.Fatalf("Execute(ref rare+common): %v", err)
	}
	w2GroupByRoutingAssertRowsEqual(t, "rare+common GROUP BY", resRare.Rows, wantRare.Rows)
	if len(resRare.Rows) != 1 || string(resRare.Rows[0].Values[0].Bytes) != "books" || resRare.Rows[0].Values[1].I64 != 1 || resRare.Rows[0].Values[2].I64 != 7 {
		t.Fatalf("rare+common rows=%+v, want [books 1 7]", resRare.Rows)
	}

	// Both conjuncts common (> 64 rows each) -> stays on RouteColumnarScan with zero primary reads.
	planBothCommon, err := Compile(col, mgr, QueryPlan{
		CollectionName: "w2_gb_rare_sibling_idx",
		Filter: And(
			Eq(Field("status"), Lit(StringValue("active"))),
			Eq(Field("tenant_id"), Lit(StringValue("t_common"))),
		),
		GroupBy: gb,
		OrderBy: []OrderBySpec{{Field: "category"}},
	}, QueryOptions{})
	if err != nil {
		t.Fatalf("Compile(both common): %v", err)
	}
	resBothCommon, err := planBothCommon.Execute(context.Background())
	if err != nil {
		t.Fatalf("Execute(both common): %v", err)
	}
	if resBothCommon.Stats.Route != RouteColumnarScan || resBothCommon.Stats.PrimaryDocsRead != 0 {
		t.Fatalf("both common stats=%+v, want RouteColumnarScan & PrimaryDocsRead=0", resBothCommon.Stats)
	}
	if len(resBothCommon.Rows) != 1 || resBothCommon.Rows[0].Values[1].I64 != 150 {
		t.Fatalf("both common rows=%+v, want cnt=150", resBothCommon.Rows)
	}
}
