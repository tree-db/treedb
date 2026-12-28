package query

import (
	"context"
	"fmt"
	"testing"
)

func TestRadixArch1_Sample256AndSharedPreAggObservability(t *testing.T) {
	unique := make([]int64, 256)
	for i := range unique {
		unique[i] = int64(1000000 + i*97)
	}
	if !radixSample256Int64NearUnique(unique) {
		t.Fatalf("expected unique 256-row sample to report nearUnique=true")
	}

	lowCard := make([]int64, 256)
	for i := range lowCard {
		lowCard[i] = int64(i % 128)
	}
	if radixSample256Int64NearUnique(lowCard) {
		t.Fatalf("expected 128-cardinality round-robin sample to report nearUnique=false")
	}

	// Shared store latch disables after 3 near-unique windows when 0 good windows exist.
	s1 := &radixSpillStore{}
	s1.recordPreAggWindow(true, true)
	s1.recordPreAggWindow(true, true)
	if s1.isPreAggDisabled() {
		t.Fatalf("disabled too early after 2 strikes")
	}
	s1.recordPreAggWindow(true, true)
	if !s1.isPreAggDisabled() {
		t.Fatalf("expected global preAggDisabled=true after 3 near-unique strikes")
	}

	// Skewed multi-modal stream with >=1 good window must NOT trip global disable.
	s2 := &radixSpillStore{}
	s2.recordPreAggWindow(false, false)
	for i := 0; i < 6; i++ {
		s2.recordPreAggWindow(true, true)
	}
	if s2.isPreAggDisabled() {
		t.Fatalf("expected global preAggDisabled=false when good compression windows exist")
	}
}

func TestRadixArch1_Q18AndQ32ClusteredAndUniqueParity(t *testing.T) {
	ctx := context.Background()
	const numRows = 6400
	rows := make([]map[string]any, numRows)
	for i := 0; i < numRows; i++ {
		watchID := int64(1000000 + i)
		var userID int64
		if (i/2048)%2 == 0 {
			userID = int64(i / 6) // clustered runs
		} else {
			userID = watchID // completely unique
		}
		sp := ""
		if i%5 == 0 {
			sp = fmt.Sprintf("phrase_%d", i%37)
		}
		rows[i] = map[string]any{
			"WatchID":         watchID,
			"UserID":          userID,
			"ClientIP":        int64(1000 + (i % 53)),
			"EventTime":       fmt.Sprintf("2013-07-15 10:%02d:%02d", (i/4)%60, i%60),
			"SearchPhrase":    sp,
			"IsRefresh":       int64(i % 2),
			"ResolutionWidth": int64(1024 + (i%7)*128),
		}
	}
	fx := openCB4TestFixture(t, rows)
	defer fx.close()

	checkParity := func(name string, plan QueryPlan) {
		t.Helper()
		opts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4}
		cpCol, err := Compile(fx.colCol, fx.mgr, plan, opts)
		if err != nil {
			t.Fatalf("%s compile col: %v", name, err)
		}
		gotCol, err := cpCol.Execute(ctx)
		if err != nil {
			t.Fatalf("%s exec col: %v", name, err)
		}
		cpRow, err := Compile(fx.rowCol, fx.mgr, plan, opts)
		if err != nil {
			t.Fatalf("%s compile row: %v", name, err)
		}
		gotRow, err := cpRow.Execute(ctx)
		if err != nil {
			t.Fatalf("%s exec row: %v", name, err)
		}
		assertRowsExactMatch(t, name, gotCol.Rows, gotRow.Rows, true)
	}

	checkParity("Q18_Shape", QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "UserID", Expr: Field("UserID")},
				{Name: "m", Expr: Call("EXTRACT", Lit(StringValue("minute")), Field("EventTime"))},
				{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
			},
			Aggs: []AggSpec{
				{Name: "c", Op: AggCountStar},
			},
		},
		OrderBy: []OrderBySpec{
			{Expr: Field("c"), Desc: true},
			{Expr: Field("UserID"), Desc: false},
			{Expr: Field("m"), Desc: false},
			{Expr: Field("SearchPhrase"), Desc: false},
		},
		Limit: 25,
	})

	checkParity("Q32_Shape", QueryPlan{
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
		Limit: 25,
	})
}
