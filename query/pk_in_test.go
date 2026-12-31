package query_test

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"testing"

	"treedb.dev/collections"
	"treedb.dev/query"
)

func w30_1_encodeInt64PK(v int64) []byte {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], uint64(v)^(1<<63))
	return buf[:]
}

func w30_1_openPKInTestCol(t *testing.T, name string, n int) (*collections.Collection, func()) {
	t.Helper()
	mgr, cleanup := openTestManager(t)
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: name,
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatJSON,
		},
	}); err != nil {
		cleanup()
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(name)
	if err != nil {
		cleanup()
		t.Fatalf("OpenCollection: %v", err)
	}
	for i := 1; i <= n; i++ {
		id := w30_1_encodeInt64PK(int64(i))
		doc := fmt.Sprintf(`{"id":%d,"balance":%d,"tenant":%q}`, i, i*10, fmt.Sprintf("t%d", i%3))
		if _, err := col.Insert(id, []byte(doc)); err != nil {
			cleanup()
			t.Fatalf("Insert(%d): %v", i, err)
		}
	}
	return col, cleanup
}

func TestPrimaryKeyInPlanningAndParity(t *testing.T) {
	ctx := context.Background()
	col, cleanup := w30_1_openPKInTestCol(t, "pk_in_items", 200)
	defer cleanup()

	inExpr := func(ids ...int64) *query.Expr {
		vals := make([]query.Value, len(ids))
		for i, id := range ids {
			vals[i] = query.StringValue(string(w30_1_encodeInt64PK(id)))
		}
		return &query.Expr{Kind: query.ExprInList, Child: query.Field("_id"), List: vals}
	}
	eqID := func(id int64) *query.Expr {
		return query.Eq(query.Field("_id"), query.Lit(query.StringValue(string(w30_1_encodeInt64PK(id)))))
	}

	t.Run("dedup_missing_maxscan_and_asc", func(t *testing.T) {
		plan := query.QueryPlan{
			Filter:      inExpr(50, 2, 180, 2, 999999),
			PostProject: []query.NamedExpr{{Name: "id", Expr: query.Field("id")}, {Name: "balance", Expr: query.Field("balance")}},
			OrderBy:     []query.OrderBySpec{{Field: "_id"}},
		}
		cp, err := query.Compile(col, nil, plan, query.QueryOptions{NullSemantics: query.NullSemanticsSQL, MaxScanDocs: 5})
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		if cp.Explain().Route != query.RoutePrimaryKeyIn {
			t.Fatalf("route=%s, want %s", cp.Explain().Route, query.RoutePrimaryKeyIn)
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("Execute: %v", err)
		}
		if res.Stats.PrimaryDocsRead != 3 || res.Stats.RowsExamined != 3 {
			t.Fatalf("stats=%+v, want PrimaryDocsRead=3 RowsExamined=3", res.Stats)
		}
		want := []int64{2, 50, 180}
		if len(res.Rows) != len(want) {
			t.Fatalf("got %d rows, want %d", len(res.Rows), len(want))
		}
		for i, w := range want {
			if res.Rows[i].Values[0].I64 != w {
				t.Fatalf("row[%d].id=%d, want %d", i, res.Rows[i].Values[0].I64, w)
			}
		}

		// Exceeding MaxScanDocs fails closed.
		cpTight, err := query.Compile(col, nil, plan, query.QueryOptions{NullSemantics: query.NullSemanticsSQL, MaxScanDocs: 2})
		if err != nil {
			t.Fatalf("Compile tight: %v", err)
		}
		if _, err := cpTight.Execute(ctx); !errors.Is(err, query.ErrScanLimitExceeded) {
			t.Fatalf("expected ErrScanLimitExceeded, got %v", err)
		}
	})

	t.Run("desc_limit_offset_early_stop", func(t *testing.T) {
		plan := query.QueryPlan{
			Filter:      inExpr(10, 20, 30, 40, 50),
			PostProject: []query.NamedExpr{{Name: "id", Expr: query.Field("id")}},
			OrderBy:     []query.OrderBySpec{{Field: "_id", Desc: true}},
			Offset:      1,
			Limit:       2,
		}
		cp, err := query.Compile(col, nil, plan, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("Execute: %v", err)
		}
		if res.Stats.PrimaryDocsRead != 3 {
			t.Fatalf("expected early stop at 3 docs (offset 1 + limit 2), got %d", res.Stats.PrimaryDocsRead)
		}
		if len(res.Rows) != 2 || res.Rows[0].Values[0].I64 != 40 || res.Rows[1].Values[0].I64 != 30 {
			t.Fatalf("unexpected rows: %+v", res.Rows)
		}
	})

	t.Run("in_plus_range_prefers_pk_in", func(t *testing.T) {
		plan := query.QueryPlan{
			Filter: query.And(
				inExpr(5, 190),
				&query.Expr{Kind: query.ExprBinary, BinOp: query.OpGte, Left: query.Field("_id"), Right: query.Lit(query.StringValue(string(w30_1_encodeInt64PK(1))))},
			),
			PostProject: []query.NamedExpr{{Name: "id", Expr: query.Field("id")}},
		}
		cp, err := query.Compile(col, nil, plan, query.QueryOptions{NullSemantics: query.NullSemanticsSQL, MaxScanDocs: 5})
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		if cp.Explain().Route != query.RoutePrimaryKeyIn {
			t.Fatalf("route=%s, want %s", cp.Explain().Route, query.RoutePrimaryKeyIn)
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("Execute: %v", err)
		}
		if res.Stats.PrimaryDocsRead != 2 || len(res.Rows) != 2 {
			t.Fatalf("stats=%+v rows=%d, want 2/2", res.Stats, len(res.Rows))
		}
	})

	t.Run("in_plus_eq_intersection", func(t *testing.T) {
		plan := query.QueryPlan{
			Filter:      query.And(inExpr(1, 5, 9), eqID(5)),
			PostProject: []query.NamedExpr{{Name: "id", Expr: query.Field("id")}},
		}
		cp, err := query.Compile(col, nil, plan, query.QueryOptions{NullSemantics: query.NullSemanticsSQL, MaxScanDocs: 1})
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("Execute: %v", err)
		}
		if len(res.Rows) != 1 || res.Rows[0].Values[0].I64 != 5 || res.Stats.PrimaryDocsRead != 1 {
			t.Fatalf("got rows=%+v stats=%+v", res.Rows, res.Stats)
		}
	})

	t.Run("empty_intersection_scalar_count", func(t *testing.T) {
		plan := query.QueryPlan{
			Filter:  query.And(inExpr(1, 2), inExpr(3, 4)),
			GroupBy: &query.GroupBySpec{Aggs: []query.AggSpec{{Name: "cnt", Op: query.AggCountStar}}},
		}
		cp, err := query.Compile(col, nil, plan, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		if cp.Explain().Route != query.RoutePrimaryKeyIn {
			t.Fatalf("route=%s, want %s", cp.Explain().Route, query.RoutePrimaryKeyIn)
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("Execute: %v", err)
		}
		if len(res.Rows) != 1 || res.Rows[0].Values[0].I64 != 0 || res.Stats.PrimaryDocsRead != 0 {
			t.Fatalf("got rows=%+v stats=%+v, want 1 row with cnt=0 and 0 docs read", res.Rows, res.Stats)
		}
	})

	t.Run("residual_filter_and_groupby", func(t *testing.T) {
		plan := query.QueryPlan{
			Filter: query.And(
				inExpr(2, 5, 10, 15, 20),
				&query.Expr{Kind: query.ExprBinary, BinOp: query.OpGt, Left: query.Field("balance"), Right: query.Lit(query.Int64Value(100))},
			),
			GroupBy: &query.GroupBySpec{Aggs: []query.AggSpec{{Name: "cnt", Op: query.AggCountStar}, {Name: "sum_bal", Op: query.AggSum, Expr: query.Field("balance")}}},
		}
		cp, err := query.Compile(col, nil, plan, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("Execute: %v", err)
		}
		if len(res.Rows) != 1 || res.Rows[0].Values[0].I64 != 2 || res.Rows[0].Values[1].I64 != 350 {
			t.Fatalf("got rows=%+v, want cnt=2 sum_bal=350", res.Rows)
		}
	})

	t.Run("fail_closed_mongo_negated_nonstring", func(t *testing.T) {
		p := query.QueryPlan{Filter: inExpr(1, 2)}
		cpMongo, err := query.Compile(col, nil, p, query.QueryOptions{NullSemantics: query.NullSemanticsMongo})
		if err != nil {
			t.Fatalf("Compile mongo: %v", err)
		}
		if cpMongo.Explain().Route == query.RoutePrimaryKeyIn {
			t.Fatalf("mongo semantics must not select RoutePrimaryKeyIn")
		}
		pNeg := query.QueryPlan{Filter: &query.Expr{Kind: query.ExprInList, Negated: true, Child: query.Field("_id"), List: []query.Value{query.StringValue(string(w30_1_encodeInt64PK(1)))}}}
		cpNeg, err := query.Compile(col, nil, pNeg, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
		if err != nil {
			t.Fatalf("Compile neg: %v", err)
		}
		if cpNeg.Explain().Route == query.RoutePrimaryKeyIn {
			t.Fatalf("NOT IN must not select RoutePrimaryKeyIn")
		}
		pMixed := query.QueryPlan{Filter: &query.Expr{Kind: query.ExprInList, Child: query.Field("_id"), List: []query.Value{query.StringValue(string(w30_1_encodeInt64PK(1))), query.Int64Value(2)}}}
		cpMixed, err := query.Compile(col, nil, pMixed, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
		if err != nil {
			t.Fatalf("Compile mixed: %v", err)
		}
		if cpMixed.Explain().Route == query.RoutePrimaryKeyIn {
			t.Fatalf("non-KindString IN element must not select RoutePrimaryKeyIn")
		}
	})
}

func TestPrimaryKeyInRLSAndStreamParity(t *testing.T) {
	ctx := context.Background()
	col, cleanup := w30_1_openPKInTestCol(t, "pk_in_stream_rls", 100)
	defer cleanup()

	inExpr := func(ids ...int64) *query.Expr {
		vals := make([]query.Value, len(ids))
		for i, id := range ids {
			vals[i] = query.StringValue(string(w30_1_encodeInt64PK(id)))
		}
		return &query.Expr{Kind: query.ExprInList, Child: query.Field("_id"), List: vals}
	}

	// Stream() parity (ASC and DESC).
	for _, desc := range []bool{false, true} {
		plan := query.QueryPlan{
			Filter:      inExpr(3, 7, 11, 15, 19),
			PostProject: []query.NamedExpr{{Name: "id", Expr: query.Field("id")}, {Name: "balance", Expr: query.Field("balance")}},
			OrderBy:     []query.OrderBySpec{{Field: "_id", Desc: desc}},
		}
		cp, err := query.Compile(col, nil, plan, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
		if err != nil {
			t.Fatalf("Compile desc=%v: %v", desc, err)
		}
		execRes, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("Execute desc=%v: %v", desc, err)
		}
		var streamed []int64
		st, err := cp.Stream(ctx, func(vals []query.Value) error {
			streamed = append(streamed, vals[0].I64)
			return nil
		})
		if err != nil {
			t.Fatalf("Stream desc=%v: %v", desc, err)
		}
		if st.Route != query.RoutePrimaryKeyIn || len(streamed) != len(execRes.Rows) {
			t.Fatalf("desc=%v stream mismatch: route=%s len=%d vs %d", desc, st.Route, len(streamed), len(execRes.Rows))
		}
		for i := range streamed {
			if streamed[i] != execRes.Rows[i].Values[0].I64 {
				t.Fatalf("desc=%v row[%d]: stream=%d exec=%d", desc, i, streamed[i], execRes.Rows[i].Values[0].I64)
			}
		}
	}

	// Public RLS path parity (Execute with SetRLSPolicy + WithTenant).
	col.SetRLSPolicy(collections.RLSPolicy{Enabled: true, TenantField: "tenant"})
	rlsCtx := collections.WithPrincipal(ctx, collections.Principal{TenantID: "t1"})
	plan := query.QueryPlan{
		Filter:      inExpr(1, 2, 3, 4, 5, 6),
		PostProject: []query.NamedExpr{{Name: "id", Expr: query.Field("id")}, {Name: "tenant", Expr: query.Field("tenant")}},
		OrderBy:     []query.OrderBySpec{{Field: "_id"}},
	}
	cpRLS, err := query.Compile(col, nil, plan, query.QueryOptions{NullSemantics: query.NullSemanticsSQL})
	if err != nil {
		t.Fatalf("Compile RLS: %v", err)
	}
	if cpRLS.Explain().Route != query.RoutePrimaryKeyIn {
		t.Fatalf("RLS route=%s, want %s", cpRLS.Explain().Route, query.RoutePrimaryKeyIn)
	}
	res, err := cpRLS.Execute(rlsCtx)
	if err != nil {
		t.Fatalf("Execute RLS: %v", err)
	}
	if len(res.Rows) != 2 || res.Rows[0].Values[0].I64 != 1 || res.Rows[1].Values[0].I64 != 4 {
		t.Fatalf("unexpected RLS rows: %+v", res.Rows)
	}
}
