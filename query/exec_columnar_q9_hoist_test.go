package query

import (
	"context"
	"testing"
)

func TestArch4_Q9HoistedSiblingsAndL1KeyGICacheParity(t *testing.T) {
	ctx := context.Background()
	// Use 600 distinct ClientIP keys (> 256 L1 direct-mapped slots) across multiple parts
	// so L1 slot evictions and negative values are thoroughly exercised.
	const numRows = 6400
	rows := make([]map[string]any, numRows)
	for i := 0; i < numRows; i++ {
		part := i / 2048
		rows[i] = map[string]any{
			"ClientIP":        int64((i*37+part*19)%600) - 50,
			"IsRefresh":       int64((i % 11) - 3),
			"ResolutionWidth": int64(800 + (i%17)*64),
			"UserID":          int64(10000 + (i % 131) + part*29),
		}
	}
	fx := openCB4TestFixture(t, rows)
	defer fx.close()

	q9Plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "ClientIP", Expr: Field("ClientIP")}},
			Aggs: []AggSpec{
				{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
				{Name: "c", Op: AggCountStar},
				{Name: "a", Op: AggAvg, Expr: Field("ResolutionWidth")},
				{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
			},
		},
		OrderBy: []OrderBySpec{
			{Expr: Field("c"), Desc: true},
			{Expr: Field("ClientIP"), Desc: false},
		},
		Limit: 40,
	}

	opts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4}
	cpFast, err := Compile(fx.colCol, fx.mgr, q9Plan, opts)
	if err != nil {
		t.Fatalf("compile fast: %v", err)
	}
	gotFast, err := cpFast.Execute(ctx)
	if err != nil {
		t.Fatalf("exec fast: %v", err)
	}

	cpRef, err := Compile(fx.rowCol, fx.mgr, q9Plan, opts)
	if err != nil {
		t.Fatalf("compile ref: %v", err)
	}
	gotRef, err := cpRef.Execute(ctx)
	if err != nil {
		t.Fatalf("exec ref: %v", err)
	}

	assertRowsExactMatch(t, "Q9_Parity", gotFast.Rows, gotRef.Rows, true)
}
