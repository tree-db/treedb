package query

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
)

func TestArch2_RegisterDictRefChargedAtomicRollbackOnBudgetCap(t *testing.T) {
	reg := newRadixDictRefRegistry(1 << 20)
	arena := make([]byte, 4096)
	offs := []uint32{0, 2048, 4096}
	var curMem, peakMem atomic.Int64
	// Tight maxMem smaller than arena+offsets must decline without mutating reg.refs or curMem.
	if id, ok := registerDictRefCharged(reg, arena, offs, 1024, &curMem, &peakMem); ok || id != 0 {
		t.Fatalf("expected registration to fail under maxMem=1024, got id=%d ok=%v", id, ok)
	}
	if got := curMem.Load(); got != 0 {
		t.Fatalf("curMem leaked %d bytes on declined registration", got)
	}
	if got := reg.pinnedBytes(); got != 0 {
		t.Fatalf("reg.pinnedBytes() = %d, want 0", got)
	}
	// Out-of-bounds offsets[last] > len(arena) must decline cleanly.
	badOffs := []uint32{0, 5000}
	if id, ok := registerDictRefCharged(reg, arena, badOffs, 1<<20, &curMem, &peakMem); ok || id != 0 {
		t.Fatalf("expected out-of-bounds offsets to be declined")
	}
}

func TestArch2_DictDistinctZeroCopyDictRefAndCompactionParity(t *testing.T) {
	ctx := context.Background()
	const numRows = 6400
	rows := make([]map[string]any, numRows)
	for i := 0; i < numRows; i++ {
		part := i / 2048
		rec := map[string]any{
			"UserID":          int64((i % 97) + part*13),
			"ResolutionWidth": int64(10 + (i % 250)),
		}
		if i%29 == 0 {
			rec["SearchPhrase"] = nil
		} else if i%4 == 0 {
			rec["SearchPhrase"] = ""
		} else {
			rec["SearchPhrase"] = fmt.Sprintf("query_term_%03d", (i+part*7)%180)
		}
		rows[i] = rec
	}
	fx := openCB4TestFixture(t, rows)
	defer fx.close()

	plans := []struct {
		name   string
		maxMem int64
		plan   QueryPlan
	}{
		{
			name:   "Q13_NoSib_Unbounded",
			maxMem: 0,
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
					Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("u"), Desc: true},
					{Expr: Field("SearchPhrase"), Desc: false},
				},
				Limit: 30,
			},
		},
		{
			name:   "Q22_WithSibs_TightMemCompaction",
			maxMem: 8 << 20,
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "SearchPhrase", Expr: Field("SearchPhrase")}},
					Aggs: []AggSpec{
						{Name: "mn", Op: AggMin, Expr: Field("ResolutionWidth")},
						{Name: "mx", Op: AggMax, Expr: Field("ResolutionWidth")},
						{Name: "c", Op: AggCountStar},
						{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("SearchPhrase"), Desc: false},
				},
				Limit: 30,
			},
		},
	}

	for _, tc := range plans {
		t.Run(tc.name, func(t *testing.T) {
			cpFast, err := Compile(fx.colCol, fx.mgr, tc.plan, QueryOptions{
				NullSemantics:  NullSemanticsSQL,
				MaxMemoryBytes: tc.maxMem,
				Workers:        4,
			})
			if err != nil {
				t.Fatalf("compile fast: %v", err)
			}
			gotFast, err := cpFast.Execute(ctx)
			if err != nil {
				t.Fatalf("exec fast: %v", err)
			}

			cpRef, err := Compile(fx.rowCol, fx.mgr, tc.plan, QueryOptions{
				NullSemantics: NullSemanticsSQL,
				Workers:       4,
			})
			if err != nil {
				t.Fatalf("compile ref: %v", err)
			}
			gotRef, err := cpRef.Execute(ctx)
			if err != nil {
				t.Fatalf("exec ref: %v", err)
			}

			assertRowsExactMatch(t, tc.name, gotFast.Rows, gotRef.Rows, true)
		})
	}
}
