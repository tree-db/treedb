package query

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

func w2MetaRLSOpenColOnly(t *testing.T, name string) (*collections.Collection, *collections.CollectionManager) {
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
	metaJSON := fmt.Sprintf(`{
		"name": %q,
		"options": {
			"document_format": "json",
			"primary_layout": "column_shredded",
			"column_store": {
				"enabled": true,
				"retained_payload": "none",
				"columns": [
					{"name": "tenant_id", "path": "tenant_id", "value_type": "string", "owner": "typed_column_part", "dictionary": true},
					{"name": "category", "path": "category", "value_type": "string", "owner": "typed_column_part", "dictionary": true},
					{"name": "amount", "path": "amount", "value_type": "int64", "owner": "typed_column_part"}
				]
			}
		}
	}`, name)
	if err := json.Unmarshal([]byte(metaJSON), &meta); err != nil {
		t.Fatalf("unmarshal meta: %v", err)
	}
	if _, err := mgr.CreateCollection(&meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	return col, mgr
}

func TestExecColumnarMetaRLS_PureAndDisjointParts(t *testing.T) {
	col, mgr := w2MetaRLSOpenColOnly(t, "w2_meta_rls_pure")

	// Flush separate batches so each tenant resides in its own pure-tenant part.
	if _, err := col.InsertBatch(
		[][]byte{[]byte("t1-1"), []byte("t1-2"), []byte("t1-3")},
		[][]byte{
			[]byte(`{"tenant_id":"t1","category":"api","amount":10}`),
			[]byte(`{"tenant_id":"t1","category":"web","amount":25}`),
			[]byte(`{"tenant_id":"t1","category":"api","amount":40}`),
		},
	); err != nil {
		t.Fatalf("InsertBatch(t1): %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush(t1): %v", err)
	}
	if _, err := col.InsertBatch(
		[][]byte{[]byte("t2-1"), []byte("t2-2")},
		[][]byte{
			[]byte(`{"tenant_id":"t2","category":"api","amount":100}`),
			[]byte(`{"tenant_id":"t2","category":"web","amount":300}`),
		},
	); err != nil {
		t.Fatalf("InsertBatch(t2): %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush(t2): %v", err)
	}

	col.SetRLSPolicy(collections.RLSPolicy{Enabled: true, TenantField: "tenant_id"})

	globalPlan, err := Compile(col, mgr, QueryPlan{
		CollectionName: "w2_meta_rls_pure",
		GroupBy: &GroupBySpec{
			Aggs: []AggSpec{
				{Name: "cnt", Op: AggCountStar},
				{Name: "sum_amt", Op: AggSum, Expr: Field("amount")},
				{Name: "min_amt", Op: AggMin, Expr: Field("amount")},
				{Name: "max_amt", Op: AggMax, Expr: Field("amount")},
			},
		},
	}, QueryOptions{})
	if err != nil {
		t.Fatalf("Compile(global): %v", err)
	}

	// 1. Pure-tenant t1 hits QueryColumnMetadataAggregates directly (PartsTotal == PartsPruned == 1, PrimaryDocsRead == 0).
	ctxT1 := collections.WithPrincipal(context.Background(), collections.Principal{TenantID: "t1"})
	res1, err := globalPlan.Execute(ctxT1)
	if err != nil {
		t.Fatalf("Execute(t1): %v", err)
	}
	if res1.Stats.Route != RouteColumnarScan || res1.Stats.PrimaryDocsRead != 0 {
		t.Fatalf("t1 stats=%+v, want RouteColumnarScan & PrimaryDocsRead=0", res1.Stats)
	}
	if res1.Stats.PartsTotal != 1 || res1.Stats.PartsPruned != 1 || res1.Stats.RowsExamined != 3 {
		t.Fatalf("t1 metadata stats=%+v, want PartsTotal=1 PartsPruned=1 RowsExamined=3", res1.Stats)
	}
	if len(res1.Rows) != 1 || res1.Rows[0].Values[0].I64 != 3 || res1.Rows[0].Values[1].I64 != 75 || res1.Rows[0].Values[2].I64 != 10 || res1.Rows[0].Values[3].I64 != 40 {
		t.Fatalf("t1 rows=%+v, want [3 75 10 40]", res1.Rows)
	}

	// 2. Disjoint tenant t999 returns COUNT(*)=0, SUM/MIN/MAX=NULL (SQL) and SUM=0 (Mongo) with 0 docs read.
	ctxNone := collections.WithPrincipal(context.Background(), collections.Principal{TenantID: "t999"})
	resNone, err := globalPlan.Execute(ctxNone)
	if err != nil {
		t.Fatalf("Execute(t999): %v", err)
	}
	if len(resNone.Rows) != 1 || resNone.Rows[0].Values[0].I64 != 0 || resNone.Rows[0].Values[1].Kind != KindNull || resNone.Rows[0].Values[2].Kind != KindNull || resNone.Rows[0].Values[3].Kind != KindNull {
		t.Fatalf("t999 rows=%+v, want [0 NULL NULL NULL]", resNone.Rows)
	}
	globalPlanMongo, err := Compile(col, mgr, QueryPlan{
		CollectionName: "w2_meta_rls_pure",
		GroupBy: &GroupBySpec{
			Aggs: []AggSpec{
				{Name: "cnt", Op: AggCountStar},
				{Name: "sum_amt", Op: AggSum, Expr: Field("amount")},
				{Name: "min_amt", Op: AggMin, Expr: Field("amount")},
				{Name: "max_amt", Op: AggMax, Expr: Field("amount")},
			},
		},
	}, QueryOptions{NullSemantics: NullSemanticsMongo})
	if err != nil {
		t.Fatalf("Compile(global mongo): %v", err)
	}
	resNoneMongo, err := globalPlanMongo.Execute(ctxNone)
	if err != nil {
		t.Fatalf("Execute(t999 mongo): %v", err)
	}
	if len(resNoneMongo.Rows) != 1 || resNoneMongo.Rows[0].Values[0].I64 != 0 || resNoneMongo.Rows[0].Values[1].Kind != KindInt64 || resNoneMongo.Rows[0].Values[1].I64 != 0 || resNoneMongo.Rows[0].Values[2].Kind != KindNull || resNoneMongo.Rows[0].Values[3].Kind != KindNull {
		t.Fatalf("t999 mongo rows=%+v, want [0 0 NULL NULL]", resNoneMongo.Rows)
	}

	// 3. COUNT(*)-only RLS query must NOT trigger unfiltered execFastCountStar; must return tenant-scoped count.
	countOnlyPlan, err := Compile(col, mgr, QueryPlan{
		CollectionName: "w2_meta_rls_pure",
		GroupBy: &GroupBySpec{
			Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
		},
	}, QueryOptions{})
	if err != nil {
		t.Fatalf("Compile(countOnly): %v", err)
	}
	resCnt1, err := countOnlyPlan.Execute(ctxT1)
	if err != nil {
		t.Fatalf("Execute(countOnly t1): %v", err)
	}
	if len(resCnt1.Rows) != 1 || resCnt1.Rows[0].Values[0].I64 != 3 || resCnt1.Stats.PartsTotal != 1 || resCnt1.Stats.PartsPruned != 1 {
		t.Fatalf("countOnly t1 rows=%+v stats=%+v, want cnt=3 via metadata agg", resCnt1.Rows, resCnt1.Stats)
	}

	// 4. User-filtered RLS query (WHERE category = 'api') must NOT bypass user filter via metadata shortcut.
	filteredPlan, err := Compile(col, mgr, QueryPlan{
		CollectionName: "w2_meta_rls_pure",
		Filter:         Eq(Field("category"), Lit(StringValue("api"))),
		GroupBy: &GroupBySpec{
			Aggs: []AggSpec{
				{Name: "cnt", Op: AggCountStar},
				{Name: "sum_amt", Op: AggSum, Expr: Field("amount")},
			},
		},
	}, QueryOptions{})
	if err != nil {
		t.Fatalf("Compile(filtered): %v", err)
	}
	resFilt, err := filteredPlan.Execute(ctxT1)
	if err != nil {
		t.Fatalf("Execute(filtered t1): %v", err)
	}
	if len(resFilt.Rows) != 1 || resFilt.Rows[0].Values[0].I64 != 2 || resFilt.Rows[0].Values[1].I64 != 50 {
		t.Fatalf("filtered t1 rows=%+v, want [2 50]", resFilt.Rows)
	}

	// 5. Multi-org TenantIDs (2+ tenants) sets rlsOnlyFilter=false and returns exact combined results.
	ctxMulti := collections.WithPrincipal(context.Background(), collections.Principal{TenantIDs: []string{"t1", "t2"}})
	resMulti, err := globalPlan.Execute(ctxMulti)
	if err != nil {
		t.Fatalf("Execute(multi): %v", err)
	}
	if len(resMulti.Rows) != 1 || resMulti.Rows[0].Values[0].I64 != 5 || resMulti.Rows[0].Values[1].I64 != 475 || resMulti.Rows[0].Values[2].I64 != 10 || resMulti.Rows[0].Values[3].I64 != 300 {
		t.Fatalf("multi rows=%+v, want [5 475 10 300]", resMulti.Rows)
	}

	// 6. Custom ReadFilter (even returning 0 extra predicates) disables rlsOnlyFilter to prevent TOCTOU.
	col.SetRLSPolicy(collections.RLSPolicy{
		Enabled:     true,
		TenantField: "tenant_id",
		ReadFilter: func(_ collections.Principal) ([]collections.RLSPredicate, bool) {
			return nil, true
		},
	})
	resRF, err := globalPlan.Execute(ctxT1)
	if err != nil {
		t.Fatalf("Execute(readFilter): %v", err)
	}
	if len(resRF.Rows) != 1 || resRF.Rows[0].Values[0].I64 != 3 || resRF.Rows[0].Values[1].I64 != 75 {
		t.Fatalf("readFilter t1 rows=%+v, want [3 75]", resRF.Rows)
	}
	// ReadFilter disables rlsOnlyFilter so execColumnarGroupBy runs (PartsTotal=2, PartsPruned=1)
	// rather than tryExecColumnarMetadataAggs (PartsTotal=1, PartsPruned=1).
	if resRF.Stats.PartsTotal != 2 || resRF.Stats.PartsPruned != 1 {
		t.Fatalf("readFilter t1 stats=%+v, want PartsTotal=2 PartsPruned=1 (metadata shortcut disabled)", resRF.Stats)
	}

	// 7. Restore default policy and run concurrent multi-tenant Execute on same *CompiledPlan under -race.
	col.SetRLSPolicy(collections.RLSPolicy{Enabled: true, TenantField: "tenant_id"})
	ctxT2 := collections.WithPrincipal(context.Background(), collections.Principal{TenantID: "t2"})
	var wg sync.WaitGroup
	wg.Add(16)
	for g := 0; g < 16; g++ {
		tenantTwo := g%2 == 1
		go func() {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				if tenantTwo {
					r, err := globalPlan.Execute(ctxT2)
					if err != nil {
						t.Errorf("concurrent t2: %v", err)
						return
					}
					if len(r.Rows) != 1 || r.Rows[0].Values[0].I64 != 2 || r.Rows[0].Values[1].I64 != 400 {
						t.Errorf("concurrent t2 cross-contamination: %+v", r.Rows)
						return
					}
				} else {
					r, err := globalPlan.Execute(ctxT1)
					if err != nil {
						t.Errorf("concurrent t1: %v", err)
						return
					}
					if len(r.Rows) != 1 || r.Rows[0].Values[0].I64 != 3 || r.Rows[0].Values[1].I64 != 75 {
						t.Errorf("concurrent t1 cross-contamination: %+v", r.Rows)
						return
					}
				}
			}
		}()
	}
	wg.Wait()
}

func TestExecColumnarMetaRLS_MixedPartFallbackParity(t *testing.T) {
	col, mgr := w2MetaRLSOpenColOnly(t, "w2_meta_rls_mixed")

	// Single batch mixes t1 and t2 in the same typedcolumn part.
	if _, err := col.InsertBatch(
		[][]byte{[]byte("m1"), []byte("m2"), []byte("m3"), []byte("m4")},
		[][]byte{
			[]byte(`{"tenant_id":"t1","category":"api","amount":12}`),
			[]byte(`{"tenant_id":"t2","category":"api","amount":999}`),
			[]byte(`{"tenant_id":"t1","category":"web","amount":28}`),
			[]byte(`{"tenant_id":"t2","category":"web","amount":1}`),
		},
	); err != nil {
		t.Fatalf("InsertBatch(mixed): %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush(mixed): %v", err)
	}

	col.SetRLSPolicy(collections.RLSPolicy{Enabled: true, TenantField: "tenant_id"})

	globalPlan, err := Compile(col, mgr, QueryPlan{
		CollectionName: "w2_meta_rls_mixed",
		GroupBy: &GroupBySpec{
			Aggs: []AggSpec{
				{Name: "cnt", Op: AggCountStar},
				{Name: "sum_amt", Op: AggSum, Expr: Field("amount")},
				{Name: "min_amt", Op: AggMin, Expr: Field("amount")},
				{Name: "max_amt", Op: AggMax, Expr: Field("amount")},
			},
		},
	}, QueryOptions{})
	if err != nil {
		t.Fatalf("Compile(mixed): %v", err)
	}

	ctxT1 := collections.WithPrincipal(context.Background(), collections.Principal{TenantID: "t1"})
	res1, err := globalPlan.Execute(ctxT1)
	if err != nil {
		t.Fatalf("Execute(mixed t1): %v", err)
	}
	if res1.Stats.PartsTotal != 1 || res1.Stats.PartsPruned != 0 {
		t.Fatalf("mixed t1 stats=%+v, want PartsTotal=1 PartsPruned=0 (mixed part decoded, not misreported as pruned)", res1.Stats)
	}
	if len(res1.Rows) != 1 || res1.Rows[0].Values[0].I64 != 2 || res1.Rows[0].Values[1].I64 != 40 || res1.Rows[0].Values[2].I64 != 12 || res1.Rows[0].Values[3].I64 != 28 {
		t.Fatalf("mixed t1 rows=%+v, want [2 40 12 28]", res1.Rows)
	}

	ctxT2 := collections.WithPrincipal(context.Background(), collections.Principal{TenantID: "t2"})
	res2, err := globalPlan.Execute(ctxT2)
	if err != nil {
		t.Fatalf("Execute(mixed t2): %v", err)
	}
	if res2.Stats.PartsTotal != 1 || res2.Stats.PartsPruned != 0 {
		t.Fatalf("mixed t2 stats=%+v, want PartsTotal=1 PartsPruned=0", res2.Stats)
	}
	if len(res2.Rows) != 1 || res2.Rows[0].Values[0].I64 != 2 || res2.Rows[0].Values[1].I64 != 1000 || res2.Rows[0].Values[2].I64 != 1 || res2.Rows[0].Values[3].I64 != 999 {
		t.Fatalf("mixed t2 rows=%+v, want [2 1000 1 999]", res2.Rows)
	}

	// MaxScanDocs must abort mixed-part RLS global aggregates via execColumnarGroupBy.
	planMaxScan, err := Compile(col, mgr, QueryPlan{
		CollectionName: "w2_meta_rls_mixed",
		GroupBy: &GroupBySpec{
			Aggs: []AggSpec{
				{Name: "cnt", Op: AggCountStar},
				{Name: "sum_amt", Op: AggSum, Expr: Field("amount")},
			},
		},
	}, QueryOptions{MaxScanDocs: 1})
	if err != nil {
		t.Fatalf("Compile(mixed maxScan): %v", err)
	}
	if _, err := planMaxScan.Execute(ctxT1); !errors.Is(err, ErrScanLimitExceeded) {
		t.Fatalf("Execute(mixed maxScan=1) err=%v, want ErrScanLimitExceeded", err)
	}
}

func TestExecColumnarMetaRLS_BoundRLSTOCTOUAndEdgeCases(t *testing.T) {
	col, mgr := w2MetaRLSOpenColOnly(t, "w2_meta_rls_edges")

	if _, err := col.InsertBatch(
		[][]byte{[]byte("v1"), []byte("v2"), []byte("v3")},
		[][]byte{
			[]byte(`{"tenant_id":"t_val","category":"api","amount":10}`),
			[]byte(`{"tenant_id":"t_val","category":"web","amount":20}`),
			[]byte(`{"tenant_id":"t_val","category":"api","amount":30}`),
		},
	); err != nil {
		t.Fatalf("InsertBatch(t_val): %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush(t_val): %v", err)
	}

	col.SetRLSPolicy(collections.RLSPolicy{Enabled: true, TenantField: "tenant_id"})
	ctxNulls := collections.WithPrincipal(context.Background(), collections.Principal{TenantID: "t_empty"})
	ctxVal := collections.WithPrincipal(context.Background(), collections.Principal{TenantID: "t_val"})

	// 1. NullSemanticsMongo SUM on a non-empty tenant where all matching rows have NULL amount -> COUNT(*)=2, SUM=0.
	var nullableMeta collections.CollectionMeta
	if err := json.Unmarshal([]byte(`{
		"name": "w2_meta_rls_nullable",
		"options": {
			"document_format": "json",
			"primary_layout": "column_shredded",
			"column_store": {
				"enabled": true,
				"retained_payload": "none",
				"columns": [
					{"name": "tenant_id", "path": "tenant_id", "value_type": "string", "owner": "typed_column_part", "dictionary": true},
					{"name": "category", "path": "category", "value_type": "string", "owner": "typed_column_part", "dictionary": true},
					{"name": "amount", "path": "amount", "value_type": "int64", "owner": "typed_column_part", "nullable": true}
				]
			}
		}
	}`), &nullableMeta); err != nil {
		t.Fatalf("unmarshal nullableMeta: %v", err)
	}
	if _, err := mgr.CreateCollection(&nullableMeta); err != nil {
		t.Fatalf("CreateCollection(nullable): %v", err)
	}
	nullCol, err := mgr.OpenCollection("w2_meta_rls_nullable")
	if err != nil {
		t.Fatalf("OpenCollection(nullable): %v", err)
	}
	if _, err := nullCol.InsertBatch(
		[][]byte{[]byte("n1"), []byte("n2")},
		[][]byte{
			[]byte(`{"tenant_id":"t_nulls","category":"api"}`),
			[]byte(`{"tenant_id":"t_nulls","category":"web"}`),
		},
	); err != nil {
		t.Fatalf("InsertBatch(t_nulls): %v", err)
	}
	if err := nullCol.Flush(); err != nil {
		t.Fatalf("Flush(t_nulls): %v", err)
	}
	nullCol.SetRLSPolicy(collections.RLSPolicy{Enabled: true, TenantField: "tenant_id"})
	planMongoNulls, err := Compile(nullCol, mgr, QueryPlan{
		CollectionName: "w2_meta_rls_nullable",
		GroupBy: &GroupBySpec{
			Aggs: []AggSpec{
				{Name: "cnt", Op: AggCountStar},
				{Name: "sum_amt", Op: AggSum, Expr: Field("amount")},
			},
		},
	}, QueryOptions{NullSemantics: NullSemanticsMongo})
	if err != nil {
		t.Fatalf("Compile(mongo nulls): %v", err)
	}
	resNulls, err := planMongoNulls.Execute(collections.WithPrincipal(context.Background(), collections.Principal{TenantID: "t_nulls"}))
	if err != nil {
		t.Fatalf("Execute(mongo nulls): %v", err)
	}
	if len(resNulls.Rows) != 1 || resNulls.Rows[0].Values[0].I64 != 2 || resNulls.Rows[0].Values[1].Kind != KindInt64 || resNulls.Rows[0].Values[1].I64 != 0 {
		t.Fatalf("mongo nulls rows=%+v, want [2 0]", resNulls.Rows)
	}

	// 2. PreProject disables metadata shortcut; Having and PostProject work cleanly on metadata results.
	planPreProj, err := Compile(col, mgr, QueryPlan{
		CollectionName: "w2_meta_rls_edges",
		PreProject:     []NamedExpr{{Name: "amt2", Expr: Bin(OpAdd, Field("amount"), Lit(Int64Value(1)))}},
		GroupBy: &GroupBySpec{
			Aggs: []AggSpec{{Name: "sum2", Op: AggSum, Expr: Field("amt2")}},
		},
	}, QueryOptions{})
	if err != nil {
		t.Fatalf("Compile(preProject): %v", err)
	}
	resPre, err := planPreProj.Execute(ctxVal)
	if err != nil {
		t.Fatalf("Execute(preProject): %v", err)
	}
	if len(resPre.Rows) != 1 || resPre.Rows[0].Values[0].I64 != 63 {
		t.Fatalf("preProject rows=%+v, want [63]", resPre.Rows)
	}

	planHavingPost, err := Compile(col, mgr, QueryPlan{
		CollectionName: "w2_meta_rls_edges",
		GroupBy: &GroupBySpec{
			Aggs: []AggSpec{
				{Name: "cnt", Op: AggCountStar},
				{Name: "sum_amt", Op: AggSum, Expr: Field("amount")},
			},
		},
		Having: Gt(Field("sum_amt"), Lit(Int64Value(50))),
		PostProject: []NamedExpr{
			{Name: "doubled", Expr: Bin(OpMul, Field("sum_amt"), Lit(Int64Value(2)))},
		},
	}, QueryOptions{})
	if err != nil {
		t.Fatalf("Compile(having+post): %v", err)
	}
	resHP, err := planHavingPost.Execute(ctxVal)
	if err != nil {
		t.Fatalf("Execute(having+post t_val): %v", err)
	}
	if resHP.Stats.PartsTotal != 1 || resHP.Stats.PartsPruned != 1 || len(resHP.Rows) != 1 || resHP.Rows[0].Values[0].I64 != 120 {
		t.Fatalf("having+post t_val rows=%+v stats=%+v, want [120] via metadata agg", resHP.Rows, resHP.Stats)
	}
	resHPFiltered, err := planHavingPost.Execute(ctxNulls)
	if err != nil {
		t.Fatalf("Execute(having+post t_nulls): %v", err)
	}
	if len(resHPFiltered.Rows) != 0 {
		t.Fatalf("having+post t_nulls rows=%+v, want empty (filtered by HAVING)", resHPFiltered.Rows)
	}

	// 3. MaxScanDocs on pure-tenant part returns ErrScanLimitExceeded when RowsExamined > MaxScanDocs.
	planPureMaxScan, err := Compile(col, mgr, QueryPlan{
		CollectionName: "w2_meta_rls_edges",
		GroupBy:        &GroupBySpec{Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}}},
	}, QueryOptions{MaxScanDocs: 2})
	if err != nil {
		t.Fatalf("Compile(pure maxScan): %v", err)
	}
	if _, err := planPureMaxScan.Execute(ctxVal); !errors.Is(err, ErrScanLimitExceeded) {
		t.Fatalf("Execute(pure maxScan=2 on 3-row tenant) err=%v, want ErrScanLimitExceeded", err)
	}

	// 4. Direct TOCTOU verification on QueryColumnMetadataAggregatesForBoundRLSEq.
	specs := []collections.ColumnMetadataAggSpec{
		{Op: collections.ColumnMetadataAggCountStar},
		{Op: collections.ColumnMetadataAggSum, Column: "amount"},
	}
	// Matching live policy succeeds on pure part.
	col.SetRLSPolicy(collections.RLSPolicy{Enabled: true, TenantField: "tenant_id"})
	if res, err := col.QueryColumnMetadataAggregatesForBoundRLSEq(ctxVal, specs, "tenant_id", "t_val"); err != nil || res.Values[0].Int64 != 3 || res.Values[1].Int64 != 60 {
		t.Fatalf("bound RLS matching policy: res=%+v err=%v", res, err)
	}
	// Mismatched tenant value declines with ErrColumnQueryPlanUnsupported.
	if _, err := col.QueryColumnMetadataAggregatesForBoundRLSEq(ctxVal, specs, "tenant_id", "other"); !errors.Is(err, collections.ErrColumnQueryPlanUnsupported) {
		t.Fatalf("bound RLS mismatched tenantVal err=%v, want ErrColumnQueryPlanUnsupported", err)
	}
	// ReadFilter installed concurrently declines with ErrColumnQueryPlanUnsupported.
	col.SetRLSPolicy(collections.RLSPolicy{
		Enabled:     true,
		TenantField: "tenant_id",
		ReadFilter:  func(_ collections.Principal) ([]collections.RLSPredicate, bool) { return nil, true },
	})
	if _, err := col.QueryColumnMetadataAggregatesForBoundRLSEq(ctxVal, specs, "tenant_id", "t_val"); !errors.Is(err, collections.ErrColumnQueryPlanUnsupported) {
		t.Fatalf("bound RLS ReadFilter drift err=%v, want ErrColumnQueryPlanUnsupported", err)
	}
	// RLS disabled concurrently declines with ErrColumnQueryPlanUnsupported.
	col.SetRLSPolicy(collections.RLSPolicy{Enabled: false})
	if _, err := col.QueryColumnMetadataAggregatesForBoundRLSEq(ctxVal, specs, "tenant_id", "t_val"); !errors.Is(err, collections.ErrColumnQueryPlanUnsupported) {
		t.Fatalf("bound RLS disabled drift err=%v, want ErrColumnQueryPlanUnsupported", err)
	}
}

func TestExecColumnarMetaRLS_IndexedHybridPureVsMixedRareTenant(t *testing.T) {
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
	metaJSON := `{
		"name": "w2_meta_rls_indexed_hybrid",
		"indexes": [
			{"name": "idx_tenant", "field": "tenant_id", "value_type": "string"}
		],
		"options": {
			"document_format": "json",
			"column_sidecars": {
				"columns": [
					{"name": "tenant_id", "path": "tenant_id", "value_type": "string", "owner": "typed_column_part", "dictionary": true},
					{"name": "amount", "path": "amount", "value_type": "int64", "owner": "typed_column_part"}
				]
			}
		}
	}`
	if err := json.Unmarshal([]byte(metaJSON), &meta); err != nil {
		t.Fatalf("unmarshal meta: %v", err)
	}
	if _, err := mgr.CreateCollection(&meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("w2_meta_rls_indexed_hybrid")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// First part: pure-tenant part for t_pure (70 rows > rareIndexedGroupByLimit=64).
	pureIDs := make([][]byte, 0, 70)
	pureDocs := make([][]byte, 0, 70)
	var pureSum int64
	for i := 0; i < 70; i++ {
		amt := int64(10 + i)
		pureSum += amt
		pureIDs = append(pureIDs, []byte(fmt.Sprintf("p%03d", i)))
		pureDocs = append(pureDocs, []byte(fmt.Sprintf(`{"tenant_id":"t_pure","amount":%d}`, amt)))
	}
	if _, err := col.InsertBatch(pureIDs, pureDocs); err != nil {
		t.Fatalf("InsertBatch(pure): %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush(pure): %v", err)
	}

	col.SetRLSPolicy(collections.RLSPolicy{Enabled: true, TenantField: "tenant_id"})
	plan, err := Compile(col, mgr, QueryPlan{
		CollectionName: "w2_meta_rls_indexed_hybrid",
		GroupBy: &GroupBySpec{
			Aggs: []AggSpec{
				{Name: "cnt", Op: AggCountStar},
				{Name: "sum_amt", Op: AggSum, Expr: Field("amount")},
			},
		},
	}, QueryOptions{})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}

	// Broad pure-tenant part (> 64 rows) stops the rare-index probe at key 65
	// and uses the metadata-direct fast path with zero primary reads.
	ctxPure := collections.WithPrincipal(context.Background(), collections.Principal{TenantID: "t_pure"})
	resPure, err := plan.Execute(ctxPure)
	if err != nil {
		t.Fatalf("Execute(pure): %v", err)
	}
	if resPure.Stats.Route != RouteColumnarScan || resPure.Stats.PrimaryDocsRead != 0 || resPure.Stats.PartsTotal != 1 || resPure.Stats.PartsPruned != 1 {
		t.Fatalf("pure indexed hybrid stats=%+v, want RouteColumnarScan PrimaryDocsRead=0 PartsTotal=1 PartsPruned=1", resPure.Stats)
	}
	if len(resPure.Rows) != 1 || resPure.Rows[0].Values[0].I64 != 70 || resPure.Rows[0].Values[1].I64 != pureSum {
		t.Fatalf("pure indexed hybrid rows=%+v, want [70 %d]", resPure.Rows, pureSum)
	}

	// Add 15 disjoint parts before the mixed part so a late-visited mixed part
	// cannot force a collection-wide metadata scan ahead of the rare-tenant seek.
	col.SetRLSPolicy(collections.RLSPolicy{})
	for p := 0; p < 15; p++ {
		if _, err := col.InsertBatch(
			[][]byte{[]byte(fmt.Sprintf("d%02d", p))},
			[][]byte{[]byte(fmt.Sprintf(`{"tenant_id":"t_other_%02d","amount":1}`, p))},
		); err != nil {
			t.Fatalf("InsertBatch(disjoint %d): %v", p, err)
		}
		if err := col.Flush(); err != nil {
			t.Fatalf("Flush(disjoint %d): %v", p, err)
		}
	}

	// Final part: mixed part with 100 rows of t_big + 2 rows of t_rare.
	ids := make([][]byte, 0, 102)
	docs := make([][]byte, 0, 102)
	for i := 0; i < 100; i++ {
		ids = append(ids, []byte(fmt.Sprintf("b%03d", i)))
		docs = append(docs, []byte(fmt.Sprintf(`{"tenant_id":"t_big","amount":%d}`, i+1)))
	}
	ids = append(ids, []byte("r1"), []byte("r2"))
	docs = append(docs, []byte(`{"tenant_id":"t_rare","amount":7}`), []byte(`{"tenant_id":"t_rare","amount":11}`))
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch(mixed): %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush(mixed): %v", err)
	}
	col.SetRLSPolicy(collections.RLSPolicy{Enabled: true, TenantField: "tenant_id"})

	// Rare tenant inside late mixed part takes the O(1) bounded indexed seek
	// BEFORE any metadata part inspection (PartsTotal == 0, IndexCandidates == 2, PrimaryDocsRead == 2).
	ctxRare := collections.WithPrincipal(context.Background(), collections.Principal{TenantID: "t_rare"})
	resRare, err := plan.Execute(ctxRare)
	if err != nil {
		t.Fatalf("Execute(rare mixed): %v", err)
	}
	if resRare.Stats.Route != RouteIndexedRowScan || resRare.Stats.IndexCandidates != 2 || resRare.Stats.PrimaryDocsRead != 2 || resRare.Stats.PartsTotal != 0 {
		t.Fatalf("rare mixed stats=%+v, want RouteIndexedRowScan IndexCandidates=2 PrimaryDocsRead=2 PartsTotal=0", resRare.Stats)
	}
	if len(resRare.Rows) != 1 || resRare.Rows[0].Values[0].I64 != 2 || resRare.Rows[0].Values[1].I64 != 18 {
		t.Fatalf("rare mixed rows=%+v, want [2 18]", resRare.Rows)
	}

	// ReadPredicate (ABAC) disables metadata shortcut even for pure-tenant t_pure part.
	col.SetRLSPolicy(collections.RLSPolicy{
		Enabled:     true,
		TenantField: "tenant_id",
		ReadPredicate: func(_ context.Context, p collections.Principal, doc []byte) (bool, error) {
			var m map[string]any
			if err := json.Unmarshal(doc, &m); err != nil {
				return false, err
			}
			tID, _ := m["tenant_id"].(string)
			amt, _ := m["amount"].(float64)
			return tID == p.TenantID && amt >= 78, nil
		},
	})
	resABAC, err := plan.Execute(ctxPure)
	if err != nil {
		t.Fatalf("Execute(ABAC pure): %v", err)
	}
	if len(resABAC.Rows) != 1 || resABAC.Rows[0].Values[0].I64 != 2 || resABAC.Rows[0].Values[1].I64 != 157 {
		t.Fatalf("ABAC pure rows=%+v, want [2 157]", resABAC.Rows)
	}
}

func TestExecColumnarMetaRLS_IntegerAvgParityPureVsMixed(t *testing.T) {
	colPure, mgrPure := w2MetaRLSOpenColOnly(t, "w2_meta_rls_avg_pure")
	if _, err := colPure.InsertBatch(
		[][]byte{[]byte("a1"), []byte("a2")},
		[][]byte{
			[]byte(`{"tenant_id":"t1","category":"api","amount":9007199254740993}`),
			[]byte(`{"tenant_id":"t1","category":"api","amount":-9007199254740992}`),
		},
	); err != nil {
		t.Fatalf("InsertBatch(pure): %v", err)
	}
	if err := colPure.Flush(); err != nil {
		t.Fatalf("Flush(pure): %v", err)
	}
	colPure.SetRLSPolicy(collections.RLSPolicy{Enabled: true, TenantField: "tenant_id"})

	colMixed, mgrMixed := w2MetaRLSOpenColOnly(t, "w2_meta_rls_avg_mixed")
	if _, err := colMixed.InsertBatch(
		[][]byte{[]byte("a1"), []byte("a2"), []byte("b1")},
		[][]byte{
			[]byte(`{"tenant_id":"t1","category":"api","amount":9007199254740993}`),
			[]byte(`{"tenant_id":"t1","category":"api","amount":-9007199254740992}`),
			[]byte(`{"tenant_id":"t2","category":"api","amount":1}`),
		},
	); err != nil {
		t.Fatalf("InsertBatch(mixed): %v", err)
	}
	if err := colMixed.Flush(); err != nil {
		t.Fatalf("Flush(mixed): %v", err)
	}
	colMixed.SetRLSPolicy(collections.RLSPolicy{Enabled: true, TenantField: "tenant_id"})

	planPure, err := Compile(colPure, mgrPure, QueryPlan{
		CollectionName: "w2_meta_rls_avg_pure",
		GroupBy:        &GroupBySpec{Aggs: []AggSpec{{Name: "avg_amt", Op: AggAvg, Expr: Field("amount")}}},
	}, QueryOptions{})
	if err != nil {
		t.Fatalf("Compile(pure avg): %v", err)
	}
	planMixed, err := Compile(colMixed, mgrMixed, QueryPlan{
		CollectionName: "w2_meta_rls_avg_mixed",
		GroupBy:        &GroupBySpec{Aggs: []AggSpec{{Name: "avg_amt", Op: AggAvg, Expr: Field("amount")}}},
	}, QueryOptions{})
	if err != nil {
		t.Fatalf("Compile(mixed avg): %v", err)
	}

	ctxT1 := collections.WithPrincipal(context.Background(), collections.Principal{TenantID: "t1"})
	resPure, err := planPure.Execute(ctxT1)
	if err != nil {
		t.Fatalf("Execute(pure avg): %v", err)
	}
	resMixed, err := planMixed.Execute(ctxT1)
	if err != nil {
		t.Fatalf("Execute(mixed avg): %v", err)
	}
	if len(resPure.Rows) != 1 || len(resMixed.Rows) != 1 || resPure.Rows[0].Values[0].F64 != resMixed.Rows[0].Values[0].F64 {
		t.Fatalf("RLS integer AVG pure vs mixed mismatch: pure=%+v mixed=%+v", resPure.Rows, resMixed.Rows)
	}
}
