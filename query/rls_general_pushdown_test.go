package query

import (
	"context"
	"encoding/json"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

func TestQueryRLS_ColumnarRoutePreserved_DefaultMultiOrgAndABAC(t *testing.T) {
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
	if err := json.Unmarshal([]byte(`{
		"name": "q_rls_push",
		"options": {
			"column_sidecars": {
				"columns": [
					{"name": "tenant_id", "path": "tenant_id", "value_type": "string", "owner": "typed_column_part", "dictionary": true},
					{"name": "category", "path": "category", "value_type": "string", "owner": "typed_column_part", "dictionary": true},
					{"name": "dept", "path": "dept", "value_type": "string", "owner": "typed_column_part", "dictionary": true},
					{"name": "amount", "path": "amount", "value_type": "int64", "owner": "typed_column_part"}
				]
			}
		}
	}`), &meta); err != nil {
		t.Fatalf("unmarshal meta: %v", err)
	}
	if _, err := mgr.CreateCollection(&meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("q_rls_push")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.InsertBatch(
		[][]byte{[]byte("a1"), []byte("a2"), []byte("b1"), []byte("c1")},
		[][]byte{
			[]byte(`{"tenant_id":"t1","category":"books","dept":"eng","amount":10}`),
			[]byte(`{"tenant_id":"t1","category":"books","dept":"hr","amount":20}`),
			[]byte(`{"tenant_id":"t2","category":"games","dept":"eng","amount":100}`),
			[]byte(`{"tenant_id":"t3","category":"games","dept":"eng","amount":1000}`),
		},
	); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	col.SetRLSPolicy(collections.RLSPolicy{Enabled: true, TenantField: "tenant_id"})

	plan, err := Compile(col, mgr, QueryPlan{
		CollectionName: "q_rls_push",
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "category", Expr: Field("category")}},
			Aggs: []AggSpec{
				{Name: "cnt", Op: AggCountStar},
				{Name: "sum_amt", Op: AggSum, Expr: Field("amount")},
			},
		},
	}, QueryOptions{})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}

	// 1. Default single-tenant RLS must stay on RouteColumnarScan (NOT downgrade to parallel_projected_scan!).
	ctxT1 := collections.WithPrincipal(context.Background(), collections.Principal{TenantID: "t1"})
	res1, err := plan.Execute(ctxT1)
	if err != nil {
		t.Fatalf("Execute(t1): %v", err)
	}
	if res1.Stats.Route != RouteColumnarScan {
		t.Fatalf("Execute(t1) route=%s, want %s (silent fallback regression!)", res1.Stats.Route, RouteColumnarScan)
	}
	if res1.Stats.PrimaryDocsRead != 0 {
		t.Fatalf("Execute(t1) primary_docs_read=%d, want 0", res1.Stats.PrimaryDocsRead)
	}
	if len(res1.Rows) != 1 || res1.Rows[0].Values[1].I64 != 2 || res1.Rows[0].Values[2].I64 != 30 {
		t.Fatalf("Execute(t1) rows=%+v, want [{books 2 30}]", res1.Rows)
	}

	// 2. Multi-org principal (TenantIDs: [t1, t2]) stays on RouteColumnarScan and excludes t3.
	ctxMulti := collections.WithPrincipal(context.Background(), collections.Principal{TenantIDs: []string{"t1", "t2"}})
	resM, err := plan.Execute(ctxMulti)
	if err != nil {
		t.Fatalf("Execute(multi): %v", err)
	}
	if resM.Stats.Route != RouteColumnarScan {
		t.Fatalf("Execute(multi) route=%s, want %s", resM.Stats.Route, RouteColumnarScan)
	}
	var totalSum int64
	for _, r := range resM.Rows {
		totalSum += r.Values[2].I64
	}
	if totalSum != 130 {
		t.Fatalf("Execute(multi) sum=%d, want 130", totalSum)
	}

	// 3. Declarative ReadFilter (dept == "eng") stays on RouteColumnarScan!
	col.SetRLSPolicy(collections.RLSPolicy{
		Enabled:     true,
		TenantField: "tenant_id",
		ReadFilter: func(_ collections.Principal) ([]collections.RLSPredicate, bool) {
			return []collections.RLSPredicate{{Field: "dept", Op: collections.RLSPredicateEq, StrVal: "eng"}}, true
		},
	})
	resF, err := plan.Execute(ctxMulti)
	if err != nil {
		t.Fatalf("Execute(readfilter): %v", err)
	}
	if resF.Stats.Route != RouteColumnarScan {
		t.Fatalf("Execute(readfilter) route=%s, want %s", resF.Stats.Route, RouteColumnarScan)
	}
	totalSum = 0
	for _, r := range resF.Rows {
		totalSum += r.Values[2].I64
	}
	if totalSum != 110 {
		t.Fatalf("Execute(readfilter) sum=%d, want 110", totalSum)
	}
}
