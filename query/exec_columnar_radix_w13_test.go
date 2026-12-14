package query

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"sync/atomic"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

func TestRadixW13_FuncDepGroupKeyElimination_CompileAndParity(t *testing.T) {
	rows := make([]map[string]any, 0, 4096)
	for i := 0; i < 4000; i++ {
		var cip any = int64((i % 251) - 100)
		if i%97 == 0 {
			cip = nil
		}
		rows = append(rows, map[string]any{
			"ClientIP":        cip,
			"SearchEngineID":  int64(i % 13),
			"IsRefresh":       int64(i % 5),
			"ResolutionWidth": int64(800 + (i%10)*100),
		})
	}
	// Edge values for int64 overflow/promotion parity: MaxInt64 + 1 -> Uint64, -MinInt64 -> Uint64.
	rows = append(rows,
		map[string]any{"ClientIP": int64(math.MaxInt64), "SearchEngineID": int64(1), "IsRefresh": int64(1), "ResolutionWidth": int64(1024)},
		map[string]any{"ClientIP": int64(math.MaxInt64), "SearchEngineID": int64(1), "IsRefresh": int64(2), "ResolutionWidth": int64(1024)},
	)

	fx := openCB4TestFixture(t, rows)
	defer fx.close()

	qOpts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2}

	// 1. Direct compileRadixGroupByPlan on 4 keys (c, c-1, c-2, c-3) without planner fold:
	//    verifies radix itself collapses to radixShapeInt64 with hasDerivedKeys=true.
	directPlan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "c0", Expr: Field("ClientIP")},
				{Name: "c1", Expr: Bin(OpSub, Field("ClientIP"), Lit(Int64Value(1)))},
				{Name: "c2", Expr: Bin(OpSub, Field("ClientIP"), Lit(Int64Value(2)))},
				{Name: "c3", Expr: Bin(OpSub, Field("ClientIP"), Lit(Int64Value(3)))},
			},
			Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
		},
		OrderBy: []OrderBySpec{
			{Expr: Field("cnt"), Desc: true},
			{Expr: Field("c0"), Desc: false, NullsLast: true},
		},
		Limit: 15,
	}
	cpDirect, err := Compile(fx.colCol, fx.mgr, directPlan, qOpts)
	if err != nil {
		t.Fatalf("Compile directPlan: %v", err)
	}
	rpDirect, ok := cpDirect.compileRadixGroupByPlan()
	if !ok {
		t.Fatalf("expected direct 4-key FD plan to compile to radix plan")
	}
	if rpDirect.shape != radixShapeInt64 || !rpDirect.hasDerivedKeys || rpDirect.numIntKeys != 1 {
		t.Fatalf("direct 4-key FD plan: shape=%d hasDerived=%v numIntKeys=%d, want radixShapeInt64 + hasDerived=true + numIntKeys=1",
			rpDirect.shape, rpDirect.hasDerivedKeys, rpDirect.numIntKeys)
	}

	// 2. End-to-end parity across PreProject-aliased FD plans (which bypass
	//    foldColumnarGroupByPlan and exercise radix FD elimination directly).
	cases := []struct {
		name           string
		plan           QueryPlan
		expectDerived  bool
		expectRadix    bool
		ordered        bool
		wantErrSubstr  string
	}{
		{
			name:          "PreProject_4Keys_Sub_TopK",
			expectDerived: true,
			expectRadix:   true,
			ordered:       true,
			plan: QueryPlan{
				PreProject: []NamedExpr{
					{Name: "c1", Expr: Bin(OpSub, Field("ClientIP"), Lit(Int64Value(1)))},
					{Name: "c2", Expr: Bin(OpSub, Field("ClientIP"), Lit(Int64Value(2)))},
					{Name: "c3", Expr: Bin(OpSub, Field("ClientIP"), Lit(Int64Value(3)))},
				},
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "c0", Expr: Field("ClientIP")},
						{Name: "c1", Expr: Field("c1")},
						{Name: "c2", Expr: Field("c2")},
						{Name: "c3", Expr: Field("c3")},
					},
					Aggs: []AggSpec{
						{Name: "cnt", Op: AggCountStar},
						{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("cnt"), Desc: true},
					{Expr: Field("c0"), Desc: false, NullsLast: true},
				},
				Limit: 20,
			},
		},
		{
			name:          "PreProject_Chained_AddMulNegBitNotCoalesce_MaxInt64Promotion",
			expectDerived: true,
			expectRadix:   true,
			ordered:       true,
			plan: QueryPlan{
				PreProject: []NamedExpr{
					{Name: "p1", Expr: Bin(OpAdd, Field("ClientIP"), Lit(Int64Value(1)))},
					{Name: "neg", Expr: &Expr{Kind: ExprUnary, UnOp: OpNeg, Child: Field("ClientIP")}},
					{Name: "bnot", Expr: &Expr{Kind: ExprUnary, UnOp: OpBitNot, Child: Field("ClientIP")}},
					{Name: "coal", Expr: &Expr{Kind: ExprFunc, FuncName: "COALESCE", Args: []*Expr{Field("ClientIP"), Lit(Int64Value(-9999))}}},
					{Name: "isnull", Expr: &Expr{Kind: ExprUnary, UnOp: OpIsNull, Child: Field("ClientIP")}},
				},
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "c0", Expr: Field("ClientIP")},
						{Name: "p1", Expr: Field("p1")},
						{Name: "neg", Expr: Field("neg")},
						{Name: "bnot", Expr: Field("bnot")},
						{Name: "coal", Expr: Field("coal")},
						{Name: "isnull", Expr: Field("isnull")},
					},
					Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c0"), Desc: true, NullsLast: false},
				},
				Limit: 15,
			},
		},
		{
			name:          "PreProject_OrderByDerivedKey_And_HavingOnDerived",
			expectDerived: true,
			expectRadix:   true,
			ordered:       true,
			plan: QueryPlan{
				Filter: Bin(OpLt, Field("ClientIP"), Lit(Int64Value(1000000))),
				PreProject: []NamedExpr{
					{Name: "scaled", Expr: Bin(OpMul, Field("ClientIP"), Lit(Int64Value(3)))},
					{Name: "shifted", Expr: Bin(OpAdd, Field("scaled"), Lit(Int64Value(7)))},
				},
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "c0", Expr: Field("ClientIP")},
						{Name: "shifted", Expr: Field("shifted")},
					},
					Aggs: []AggSpec{
						{Name: "cnt", Op: AggCountStar},
						{Name: "avgw", Op: AggAvg, Expr: Field("ResolutionWidth")},
					},
				},
				Having: Bin(OpGt, Field("shifted"), Lit(Int64Value(100))),
				OrderBy: []OrderBySpec{
					{Expr: Field("shifted"), Desc: true, NullsLast: true},
				},
				Limit: 25,
			},
		},
		{
			name:          "PreProject_DerivedAndAllRows_NoLimit",
			expectDerived: true,
			expectRadix:   true,
			ordered:       false,
			plan: QueryPlan{
				PreProject: []NamedExpr{
					{Name: "c1", Expr: Bin(OpSub, Field("ClientIP"), Lit(Int64Value(1)))},
				},
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "c0", Expr: Field("ClientIP")},
						{Name: "c1", Expr: Field("c1")},
					},
					Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
				},
			},
		},
		{
			name:          "Negative_TwoColumnDerivedExpr_MustNotCollapse",
			expectDerived: false,
			expectRadix:   false,
			ordered:       true,
			plan: QueryPlan{
				PreProject: []NamedExpr{
					{Name: "mix", Expr: Bin(OpAdd, Field("ClientIP"), Field("SearchEngineID"))},
				},
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "c0", Expr: Field("ClientIP")},
						{Name: "mix", Expr: Field("mix")},
					},
					Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("cnt"), Desc: true},
					{Expr: Field("c0"), Desc: false, NullsLast: true},
					{Expr: Field("mix"), Desc: false, NullsLast: true},
				},
				Limit: 10,
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cp, err := Compile(fx.colCol, fx.mgr, tc.plan, qOpts)
			if err != nil {
				t.Fatalf("Compile: %v", err)
			}
			rp, ok := cp.compileRadixGroupByPlan()
			if ok != tc.expectRadix {
				t.Fatalf("compileRadixGroupByPlan ok=%v want %v", ok, tc.expectRadix)
			}
			if ok && rp.hasDerivedKeys != tc.expectDerived {
				t.Fatalf("hasDerivedKeys=%v want %v", rp.hasDerivedKeys, tc.expectDerived)
			}
			got, _, tel := runPlanWithRadixToggle(t, fx.colCol, fx.mgr, tc.plan, qOpts, false)
			if tc.expectRadix && !tel.usedRadix {
				t.Fatalf("expected radix path to execute")
			}
			want, _, _ := runPlanWithRadixToggle(t, fx.colCol, fx.mgr, tc.plan, qOpts, true)
			assertRowsExactMatch(t, tc.name, got, want, tc.ordered)
		})
	}

	// 3. Overflow error parity: MinInt64 - 1 on a non-Top-K group MUST still
	//    return "bigint out of range" identically to non-radix execution!
	overflowRows := make([]map[string]any, 0, 512)
	for i := 0; i < 500; i++ {
		overflowRows = append(overflowRows, map[string]any{
			"ClientIP": int64(i % 5),
		})
	}
	// Single row with MinInt64 (count=1, will NOT make Top-1 by COUNT(*) DESC).
	overflowRows = append(overflowRows, map[string]any{
		"ClientIP": int64(math.MinInt64),
	})
	fxOv := openCB4TestFixture(t, overflowRows)
	defer fxOv.close()

	ovPlan := QueryPlan{
		PreProject: []NamedExpr{
			{Name: "c1", Expr: Bin(OpSub, Field("ClientIP"), Lit(Int64Value(1)))},
		},
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "c0", Expr: Field("ClientIP")},
				{Name: "c1", Expr: Field("c1")},
			},
			Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
		},
		OrderBy: []OrderBySpec{{Expr: Field("cnt"), Desc: true}},
		Limit:   1,
	}
	cpOv, err := Compile(fxOv.colCol, fxOv.mgr, ovPlan, qOpts)
	if err != nil {
		t.Fatalf("Compile ovPlan: %v", err)
	}
	rpOv, ok := cpOv.compileRadixGroupByPlan()
	if !ok || !rpOv.hasDerivedKeys || rpOv.derivedKeysInfallible {
		t.Fatalf("expected ovPlan to compile with hasDerivedKeys=true, derivedKeysInfallible=false; got ok=%v plan=%+v", ok, rpOv)
	}
	radixTestHooks.Store(nil)
	_, errRadix := cpOv.Execute(context.Background())
	radixTestHooks.Store(&radixSpillTestHooks{forceDisable: true})
	_, errRef := cpOv.Execute(context.Background())
	radixTestHooks.Store(nil)
	if errRadix == nil || errRef == nil {
		t.Fatalf("expected overflow error on both paths: errRadix=%v errRef=%v", errRadix, errRef)
	}
	if !strings.Contains(errRadix.Error(), "bigint out of range") {
		t.Fatalf("unexpected radix overflow error: %v", errRadix)
	}

	// 4. Unreferenced erroring PreProject must NOT be bypassed by radix.
	unrefErrPlan := QueryPlan{
		PreProject: []NamedExpr{
			{Name: "boom", Expr: Bin(OpSub, Field("ClientIP"), Lit(Int64Value(1)))},
		},
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "c0", Expr: Field("ClientIP")}},
			Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
		},
		Limit: 1,
	}
	cpUnref, err := Compile(fxOv.colCol, fxOv.mgr, unrefErrPlan, qOpts)
	if err != nil {
		t.Fatalf("Compile unrefErrPlan: %v", err)
	}
	if _, ok := cpUnref.compileRadixGroupByPlan(); ok {
		t.Fatalf("unreferenced potentially-erroring PreProject must not compile to radix plan")
	}

	// 5. Transitive PreProject inside short-circuiting COALESCE(1, boom) where
	//    boom = ClientIP - 1 MUST still return "bigint out of range" at MinInt64!
	coalesceShortCircuitPlan := QueryPlan{
		PreProject: []NamedExpr{
			{Name: "boom", Expr: Bin(OpSub, Field("ClientIP"), Lit(Int64Value(1)))},
			{Name: "safe", Expr: &Expr{Kind: ExprFunc, FuncName: "COALESCE", Args: []*Expr{Lit(Int64Value(1)), Field("boom")}}},
		},
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "c0", Expr: Field("ClientIP")},
				{Name: "safe", Expr: Field("safe")},
			},
			Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
		},
		OrderBy: []OrderBySpec{{Expr: Field("cnt"), Desc: true}},
		Limit:   1,
	}
	cpCoalesce, err := Compile(fxOv.colCol, fxOv.mgr, coalesceShortCircuitPlan, qOpts)
	if err != nil {
		t.Fatalf("Compile coalesceShortCircuitPlan: %v", err)
	}
	radixTestHooks.Store(nil)
	_, errCoalRadix := cpCoalesce.Execute(context.Background())
	radixTestHooks.Store(&radixSpillTestHooks{forceDisable: true})
	_, errCoalRef := cpCoalesce.Execute(context.Background())
	radixTestHooks.Store(nil)
	if errCoalRadix == nil || errCoalRef == nil || !strings.Contains(errCoalRadix.Error(), "bigint out of range") {
		t.Fatalf("transitive PreProject short-circuit must preserve overflow error: radix=%v ref=%v", errCoalRadix, errCoalRef)
	}

	// 6. Unordered LIMIT 1 with fallible derived key (c - 1) MUST NOT skip
	//    validation of non-sampled / later partitions containing MinInt64!
	unorderedOvPlan := QueryPlan{
		PreProject: []NamedExpr{
			{Name: "c1", Expr: Bin(OpSub, Field("ClientIP"), Lit(Int64Value(1)))},
		},
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "c0", Expr: Field("ClientIP")},
				{Name: "c1", Expr: Field("c1")},
			},
			Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
		},
		Limit: 1,
	}
	cpUnordOv, err := Compile(fxOv.colCol, fxOv.mgr, unorderedOvPlan, qOpts)
	if err != nil {
		t.Fatalf("Compile unorderedOvPlan: %v", err)
	}
	radixTestHooks.Store(&radixSpillTestHooks{forceSampleParts: 8})
	_, errUnordRadix := cpUnordOv.Execute(context.Background())
	radixTestHooks.Store(&radixSpillTestHooks{forceDisable: true})
	_, errUnordRef := cpUnordOv.Execute(context.Background())
	radixTestHooks.Store(nil)
	if errUnordRadix == nil || errUnordRef == nil || !strings.Contains(errUnordRadix.Error(), "bigint out of range") {
		t.Fatalf("unordered LIMIT with fallible derived key must preserve overflow error: radix=%v ref=%v", errUnordRadix, errUnordRef)
	}

	// 7. Exponential doubling PreProject chain (20 steps) must bail out in O(1)
	//    without expanding 2^20 AST nodes.
	doublingPP := make([]NamedExpr, 20)
	prevName := "ClientIP"
	for i := 0; i < 20; i++ {
		name := fmt.Sprintf("d%d", i)
		doublingPP[i] = NamedExpr{Name: name, Expr: Bin(OpAdd, Field(prevName), Field(prevName))}
		prevName = name
	}
	doublingPlan := QueryPlan{
		PreProject: doublingPP,
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "c0", Expr: Field("ClientIP")},
				{Name: "d19", Expr: Field("d19")},
			},
			Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
		},
		Limit: 5,
	}
	cpDoubling, err := Compile(fx.colCol, fx.mgr, doublingPlan, qOpts)
	if err != nil {
		t.Fatalf("Compile doublingPlan: %v", err)
	}
	if _, ok := cpDoubling.compileRadixGroupByPlan(); ok {
		t.Fatalf("exponential doubling PreProject chain must exceed expanded-node budget and fall back")
	}

	// 8. Unused PreProject OpBitNot on a float literal (~1.5) must NOT be
	//    treated as infallible and must surface the integer-operand error.
	bitNotFloatPlan := QueryPlan{
		PreProject: []NamedExpr{
			{Name: "badnot", Expr: &Expr{Kind: ExprUnary, UnOp: OpBitNot, Child: Lit(Float64Value(1.5))}},
			{Name: "c1", Expr: Bin(OpAdd, Field("ClientIP"), Lit(Int64Value(1)))},
		},
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "c0", Expr: Field("ClientIP")},
				{Name: "c1", Expr: Field("c1")},
			},
			Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
		},
		Limit: 1,
	}
	cpBitNot, err := Compile(fx.colCol, fx.mgr, bitNotFloatPlan, qOpts)
	if err != nil {
		t.Fatalf("Compile bitNotFloatPlan: %v", err)
	}
	if _, ok := cpBitNot.compileRadixGroupByPlan(); ok {
		t.Fatalf("unused PreProject ~1.5 must not compile to radix plan")
	}
	radixTestHooks.Store(nil)
	if _, err := cpBitNot.Execute(context.Background()); err == nil || !strings.Contains(err.Error(), "bitwise NOT requires integer operand") {
		t.Fatalf("expected bitwise NOT error on ~1.5, got %v", err)
	}
}

// buildRadixW13ClusteredCollection creates a multi-part, multi-granule columnar
// collection where UserID values are clustered per granule (1-4 distinct UserIDs
// per granule) alongside wide SearchPhrase strings and numeric columns so
// leading-key hash sampling + PreFilterGranule prunes non-sampled granules.
func buildRadixW13ClusteredCollection(tb testing.TB, parts, granulesPerPart, rowsPerGranule int, lowCard bool) (*collections.Collection, *collections.CollectionManager, func()) {
	tb.Helper()
	opts := treedb.OptionsFor(treedb.ProfileDurable, tb.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		tb.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)

	colSpecJSON := `{
		"document_format": "json",
		"primary_layout": "row",
		"column_sidecars": {
			"profile_support": "benchmark-relaxed",
			"granule_rows": 1024,
			"columns": [
				{"name": "UserID", "path": "UserID", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "ClientIP", "path": "ClientIP", "value_type": "int32", "nullable": false, "owner": "typed_column_part"},
				{"name": "CounterID", "path": "CounterID", "value_type": "int32", "nullable": false, "owner": "typed_column_part"},
				{"name": "IsRefresh", "path": "IsRefresh", "value_type": "int32", "nullable": false, "owner": "typed_column_part"},
				{"name": "SearchPhrase", "path": "SearchPhrase", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"}
			]
		}
	}`
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(colSpecJSON), &colOpts); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "w13_clustered",
		Options: colOpts,
	}); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("create collection: %v", err)
	}
	col, err := mgr.OpenCollection("w13_clustered")
	if err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("open collection: %v", err)
	}

	rowsPerPart := granulesPerPart * rowsPerGranule
	ids := make([][]byte, rowsPerPart)
	docs := make([][]byte, rowsPerPart)
	pad := strings.Repeat("abcdef0123456789", 4)
	for p := 0; p < parts; p++ {
		for g := 0; g < granulesPerPart; g++ {
			gID := p*granulesPerPart + g
			for r := 0; r < rowsPerGranule; r++ {
				idx := g*rowsPerGranule + r
				ids[idx] = []byte(fmt.Sprintf("w13_%02d_%06d", p, idx))
				var uid any
				if lowCard {
					uid = int64((gID % 6) + 1)
				} else if g == 0 && r < 4 {
					uid = nil // exercise NULL leading key
				} else {
					// 2 distinct UserIDs per 8192-row granule -> high granule pruning under sampling
					uid = int64((gID/8)*2 + (r & 1) + 1000)
				}
				cip := int64((gID*3 + (r % 16)) % 97)
				cid := int64(62)
				if g%3 != 0 {
					cid = int64(10 + (r % 20))
				}
				sp := fmt.Sprintf("phrase_%03d_%02d_%s", gID%40, r%7, pad)
				rec := map[string]any{
					"UserID":       uid,
					"ClientIP":     cip,
					"CounterID":    cid,
					"IsRefresh":    int64(r % 4),
					"SearchPhrase": sp,
				}
				b, mErr := json.Marshal(rec)
				if mErr != nil {
					tb.Fatalf("marshal: %v", mErr)
				}
				docs[idx] = b
			}
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			_ = mgr.Close()
			_ = cleanupDB()
			tb.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}

	return col, mgr, func() {
		_ = mgr.Close()
		_ = cleanupDB()
	}
}

func TestRadixW13_LeadingKeyHashSampling_PreFilterGranuleAndFallback(t *testing.T) {
	col, mgr, cleanup := buildRadixW13ClusteredCollection(t, 4, 32, 1024, false)
	defer cleanup()

	qOpts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2}

	verifyUnorderedLimitExact := func(t *testing.T, label string, plan QueryPlan, fullPlan QueryPlan, forceParts int, expectPruned, expectSampled, expectFallback bool) {
		t.Helper()
		var gotTel radixExecTelemetry
		var prePruned atomic.Int64
		radixTestHooks.Store(&radixSpillTestHooks{
			forceSampleParts: forceParts,
			onComplete: func(tel radixExecTelemetry) {
				gotTel = tel
			},
		})
		preHook := func(s collections.ColumnarBatchScanStats) {
			prePruned.Add(s.PreFilterGranulesPruned)
		}
		columnarPreFilterStatsHook.Store(&preHook)
		cp, err := Compile(col, mgr, plan, qOpts)
		if err != nil {
			radixTestHooks.Store(nil)
			columnarPreFilterStatsHook.Store(nil)
			t.Fatalf("%s Compile: %v", label, err)
		}
		res, err := cp.Execute(context.Background())
		radixTestHooks.Store(nil)
		columnarPreFilterStatsHook.Store(nil)
		if err != nil {
			t.Fatalf("%s Execute: %v", label, err)
		}
		got := res.Rows
		if !gotTel.usedRadix {
			t.Fatalf("%s: expected radix path", label)
		}
		if expectSampled && !gotTel.sampledFastPath {
			t.Fatalf("%s: expected sampledFastPath=true, got %+v", label, gotTel)
		}
		if expectFallback && !gotTel.sampledFallback {
			t.Fatalf("%s: expected sampledFallback=true, got %+v", label, gotTel)
		}
		if expectPruned && prePruned.Load() == 0 {
			t.Fatalf("%s: expected PreFilterGranulesPruned > 0, got 0", label)
		}

		// Compute full reference (no LIMIT, radix disabled) and verify every returned
		// group exists in the full result with 100% identical global aggregates!
		wantAll, _, _ := runPlanWithRadixToggle(t, col, mgr, fullPlan, qOpts, true)
		wantCount := len(wantAll) - plan.Offset
		if wantCount < 0 {
			wantCount = 0
		}
		if plan.Limit > 0 && wantCount > plan.Limit {
			wantCount = plan.Limit
		}
		if len(got) != wantCount {
			t.Fatalf("%s: got %d rows, want %d (total full groups=%d)", label, len(got), wantCount, len(wantAll))
		}
		wantSet := make(map[string]int, len(wantAll))
		for _, r := range wantAll {
			wantSet[canonicalRowsKey(r)]++
		}
		seen := make(map[string]bool, len(got))
		for i, r := range got {
			k := canonicalRowsKey(r)
			if wantSet[k] == 0 {
				t.Fatalf("%s: row %d (%s) missing or aggregate mismatch vs full reference", label, i, k)
			}
			if seen[k] {
				t.Fatalf("%s: duplicate group returned: %s", label, k)
			}
			seen[k] = true
		}
	}

	// 1. Unfiltered GROUP BY UserID, SearchPhrase LIMIT 10 (ClickBench Q17 shape):
	//    Leading-key sampling pushes radixHashInt64(UserID) into PreFilterGranule
	//    and skips decoding SearchPhrase on non-sampled granules!
	q17Full := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "UserID", Expr: Field("UserID")},
				{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
			},
			Aggs: []AggSpec{
				{Name: "c", Op: AggCountStar},
				{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
			},
		},
	}
	q17Lim := q17Full
	q17Lim.Limit = 10
	verifyUnorderedLimitExact(t, "Int64String_Unfiltered_Limit10", q17Lim, q17Full, 16, true, true, false)

	// 2. Filtered WHERE CounterID = 62 + GROUP BY UserID, SearchPhrase LIMIT 10:
	q17FiltFull := q17Full
	q17FiltFull.Filter = Eq(Field("CounterID"), Lit(Int64Value(62)))
	q17FiltLim := q17FiltFull
	q17FiltLim.Limit = 10
	verifyUnorderedLimitExact(t, "Int64String_Filtered_Limit10", q17FiltLim, q17FiltFull, 8, true, true, false)

	// 3. Int64Pair + OFFSET + LIMIT:
	pairFull := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "UserID", Expr: Field("UserID")},
				{Name: "ClientIP", Expr: Field("ClientIP")},
			},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
	}
	pairLim := pairFull
	pairLim.Limit = 12
	pairLim.Offset = 3
	verifyUnorderedLimitExact(t, "Int64Pair_Offset3_Limit12", pairLim, pairFull, 64, true, true, false)

	// 4. Int64Int64String + LIMIT 10:
	triFull := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "UserID", Expr: Field("UserID")},
				{Name: "ClientIP", Expr: Field("ClientIP")},
				{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
			},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
	}
	triLim := triFull
	triLim.Limit = 10
	verifyUnorderedLimitExact(t, "Int64Int64String_Limit10", triLim, triFull, 16, true, true, false)

	// 5. Fallback when sampled partitions yield < LIMIT groups:
	//    forceSampleParts=1 on 64 granules -> likely < 500 groups -> falls back cleanly!
	q17HighLim := q17Full
	q17HighLim.Limit = 500
	verifyUnorderedLimitExact(t, "Int64String_SampleFallback_Limit500", q17HighLim, q17Full, 1, false, false, true)

	// 6. Empty-result WHERE under leading-key sampling: must return 0 rows cleanly.
	emptyPlan := q17Full
	emptyPlan.Filter = Eq(Field("CounterID"), Lit(Int64Value(999999)))
	emptyPlan.Limit = 10
	gotEmpty, _, _ := runPlanWithRadixToggle(t, col, mgr, emptyPlan, qOpts, false)
	if len(gotEmpty) != 0 {
		t.Fatalf("empty-match WHERE under leading-key sampling returned %d rows, want 0", len(gotEmpty))
	}

	// 7. Low-cardinality fallback where sampled pass finds 0 matching granules at all:
	colLow, mgrLow, cleanupLow := buildRadixW13ClusteredCollection(t, 2, 4, 1024, true)
	defer cleanupLow()
	var lowTel radixExecTelemetry
	radixTestHooks.Store(&radixSpillTestHooks{
		forceSampleParts: 1,
		onComplete: func(tel radixExecTelemetry) {
			lowTel = tel
		},
	})
	cpLow, err := Compile(colLow, mgrLow, q17Lim, qOpts)
	if err != nil {
		radixTestHooks.Store(nil)
		t.Fatalf("Compile lowCard: %v", err)
	}
	resLow, err := cpLow.Execute(context.Background())
	radixTestHooks.Store(nil)
	if err != nil {
		t.Fatalf("Execute lowCard: %v", err)
	}
	gotLow := resLow.Rows
	wantLowAll, _, _ := runPlanWithRadixToggle(t, colLow, mgrLow, q17Full, qOpts, true)
	if len(gotLow) != min(10, len(wantLowAll)) {
		t.Fatalf("lowCard fallback got %d rows, want %d (tel=%+v)", len(gotLow), min(10, len(wantLowAll)), lowTel)
	}
	wantLowSet := make(map[string]int, len(wantLowAll))
	for _, r := range wantLowAll {
		wantLowSet[canonicalRowsKey(r)]++
	}
	for i, r := range gotLow {
		if wantLowSet[canonicalRowsKey(r)] == 0 {
			t.Fatalf("lowCard row %d mismatch vs reference", i)
		}
	}

	// 8. Potentially-erroring WHERE (BigVal - 1 > 0) with unordered LIMIT 1:
	//    leading-key granule pruning MUST NOT skip a non-sampled granule that
	//    contains BigVal = MinInt64 (which must return "bigint out of range").
	errWhereRows := make([]map[string]any, 0, 16384)
	for i := 0; i < 8192; i++ {
		errWhereRows = append(errWhereRows, map[string]any{
			"UserID":       int64(0),
			"BigVal":       int64(2),
			"SearchPhrase": fmt.Sprintf("ok_%d", i%3),
		})
	}
	for i := 0; i < 8192; i++ {
		bv := int64(2)
		if i == 0 {
			bv = math.MinInt64
		}
		errWhereRows = append(errWhereRows, map[string]any{
			"UserID":       int64(1),
			"BigVal":       bv,
			"SearchPhrase": "boom",
		})
	}
	fxErrW := openCB4TestFixture(t, errWhereRows)
	defer fxErrW.close()
	errWherePlan := QueryPlan{
		Filter: Bin(OpGt, Bin(OpSub, Field("BigVal"), Lit(Int64Value(1))), Lit(Int64Value(0))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "UserID", Expr: Field("UserID")},
				{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
			},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
		Limit: 1,
	}
	cpErrW, err := Compile(fxErrW.colCol, fxErrW.mgr, errWherePlan, qOpts)
	if err != nil {
		t.Fatalf("Compile errWherePlan: %v", err)
	}
	radixTestHooks.Store(&radixSpillTestHooks{forceSampleParts: 8})
	_, errW := cpErrW.Execute(context.Background())
	radixTestHooks.Store(nil)
	if errW == nil || !strings.Contains(errW.Error(), "bigint out of range") {
		t.Fatalf("potentially-erroring WHERE under unordered LIMIT must preserve overflow error, got %v", errW)
	}
}

func BenchmarkRadixW13_FuncDep_PreProject4Keys_AB(b *testing.B) {
	col, mgr, cleanup := buildRadixW13ClusteredCollection(b, 4, 32, 1024, false)
	defer cleanup()

	plan := QueryPlan{
		PreProject: []NamedExpr{
			{Name: "c1", Expr: Bin(OpSub, Field("ClientIP"), Lit(Int64Value(1)))},
			{Name: "c2", Expr: Bin(OpSub, Field("ClientIP"), Lit(Int64Value(2)))},
			{Name: "c3", Expr: Bin(OpSub, Field("ClientIP"), Lit(Int64Value(3)))},
		},
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "c0", Expr: Field("ClientIP")},
				{Name: "c1", Expr: Field("c1")},
				{Name: "c2", Expr: Field("c2")},
				{Name: "c3", Expr: Field("c3")},
			},
			Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
		},
		OrderBy: []OrderBySpec{
			{Expr: Field("cnt"), Desc: true},
			{Expr: Field("c0"), Desc: false, NullsLast: true},
		},
		Limit: 10,
	}
	qOpts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4}
	cp, err := Compile(col, mgr, plan, qOpts)
	if err != nil {
		b.Fatalf("Compile: %v", err)
	}

	b.Run("Radix_FD_Int64FastPath", func(b *testing.B) {
		radixTestHooks.Store(nil)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := cp.Execute(context.Background())
			if err != nil {
				b.Fatalf("Execute: %v", err)
			}
			if len(res.Rows) == 0 {
				b.Fatalf("Execute: empty rows")
			}
		}
	})

	b.Run("NonRadix_Baseline", func(b *testing.B) {
		radixTestHooks.Store(&radixSpillTestHooks{forceDisable: true})
		defer radixTestHooks.Store(nil)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := cp.Execute(context.Background())
			if err != nil {
				b.Fatalf("Execute: %v", err)
			}
			if len(res.Rows) == 0 {
				b.Fatalf("Execute: empty rows")
			}
		}
	})
}

func BenchmarkRadixW13_LeadingKeySample_Int64String_Limit10_AB(b *testing.B) {
	col, mgr, cleanup := buildRadixW13ClusteredCollection(b, 4, 32, 1024, false)
	defer cleanup()

	plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "UserID", Expr: Field("UserID")},
				{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
			},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
		Limit: 10,
	}
	qOpts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4}
	cp, err := Compile(col, mgr, plan, qOpts)
	if err != nil {
		b.Fatalf("Compile: %v", err)
	}

	b.Run("LeadingKeySample_PreFilterGranule", func(b *testing.B) {
		radixTestHooks.Store(nil)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := cp.Execute(context.Background())
			if err != nil {
				b.Fatalf("Execute: %v", err)
			}
			if len(res.Rows) != 10 {
				b.Fatalf("Execute: got %d rows, want 10", len(res.Rows))
			}
		}
	})

	b.Run("FullScan_NoSample", func(b *testing.B) {
		radixTestHooks.Store(&radixSpillTestHooks{forceSampleParts: 1 << 20})
		defer radixTestHooks.Store(nil)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := cp.Execute(context.Background())
			if err != nil {
				b.Fatalf("Execute: %v", err)
			}
			if len(res.Rows) != 10 {
				b.Fatalf("Execute: got %d rows, want 10", len(res.Rows))
			}
		}
	})
}
