package query

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"treedb.dev/collections"
)

func buildCB1B14TestFixture(t testing.TB, numParts, rowsPerPart int) (*collections.CollectionManager, *collections.Collection, func()) {
	t.Helper()
	cols := []collections.ColumnStoreColumn{
		{Name: "UserID", Path: "UserID", ValueType: collections.ColumnStoreValueInt64, Nullable: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "FUniqID", Path: "FUniqID", ValueType: collections.ColumnStoreValueInt64, Nullable: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "CounterID", Path: "CounterID", ValueType: collections.ColumnStoreValueInt32, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "RegionID", Path: "RegionID", ValueType: collections.ColumnStoreValueInt32, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "RemoteIP", Path: "RemoteIP", ValueType: collections.ColumnStoreValueInt32, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "CLID", Path: "CLID", ValueType: collections.ColumnStoreValueInt32, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "WindowClientHeight", Path: "WindowClientHeight", ValueType: collections.ColumnStoreValueInt16, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "Age", Path: "Age", ValueType: collections.ColumnStoreValueInt16, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "RatioF64", Path: "RatioF64", ValueType: collections.ColumnStoreValueDouble, Nullable: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "RatioF32", Path: "RatioF32", ValueType: collections.ColumnStoreValueFloat32, Nullable: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "EventDate", Path: "EventDate", ValueType: collections.ColumnStoreValueString, Nullable: true, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "EventTime", Path: "EventTime", ValueType: collections.ColumnStoreValueString, Nullable: true, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "SearchPhrase", Path: "SearchPhrase", ValueType: collections.ColumnStoreValueString, Nullable: true, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
	}
	mgr, col, cleanup := openRoaringDistinctTestCollection(t, "cb1b14_hits", cols)
	phrases := []string{"", "  google  ", "treedb clickbench", "  columnar spill  ", "roaring"}
	for p := 0; p < numParts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for r := 0; r < rowsPerPart; r++ {
			g := p*rowsPerPart + r
			ids[r] = []byte(fmt.Sprintf("doc_%07d", g))
			uidStr := fmt.Sprintf("%d", int64(1_000_000_000_000)+int64(g*7919)%int64(numParts*rowsPerPart/2+17))
			funiqStr := fmt.Sprintf("%d", int64(5_000_000_000_000)+int64(g/2)*131) // ~2 rows per FUniqID (99% 1-2 distinct vals!)
			// Include a hot FUniqID group with > 10 distinct values to exercise inline->overflow promotion.
			if g%29 == 0 {
				funiqStr = "9999999999999"
				uidStr = fmt.Sprintf("%d", int64(7_000_000_000_000)+int64(g))
			}
			if g%47 == 0 {
				funiqStr = "null"
			}
			if g%53 == 0 {
				uidStr = "null"
			}
			cid := int32(10 + (g % 7))
			reg := int32(1 + (g % 23))
			rip := int32(1000 + (g*37)%199)
			clid := int32(0)
			if g%3 != 0 {
				clid = int32(1 + (g % 15))
			}
			wch := int16(400 + (g*19)%800)
			if g%17 == 0 {
				wch = -int16(g % 100)
			}
			age := int16(18 + (g % 60))
			f64Str := fmt.Sprintf("%.2f", float64(g%100)*0.25)
			f32Str := fmt.Sprintf("%.2f", float64(g%50)*0.5)
			if g%41 == 0 {
				f64Str = "null"
				f32Str = "null"
			}
			ed := fmt.Sprintf(`"2013-07-%02d"`, 1+(g%31))
			et := fmt.Sprintf(`"2013-07-%02d %02d:%02d:%02d"`, 1+(g%31), g%24, (g*7)%60, (g*13)%60)
			if g%61 == 0 {
				ed = "null"
				et = "null"
			}
			sp := fmt.Sprintf("%q", phrases[g%len(phrases)])
			docs[r] = []byte(fmt.Sprintf(
				`{"UserID":%s,"FUniqID":%s,"CounterID":%d,"RegionID":%d,"RemoteIP":%d,"CLID":%d,"WindowClientHeight":%d,"Age":%d,"RatioF64":%s,"RatioF32":%s,"EventDate":%s,"EventTime":%s,"SearchPhrase":%s}`,
				uidStr, funiqStr, cid, reg, rip, clid, wch, age, f64Str, f32Str, ed, et, sp,
			))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			cleanup()
			t.Fatalf("insert part %d: %v", p, err)
		}
	}
	return mgr, col, cleanup
}

func sortRowsDeterministicallyCB1B14(rows []Row) {
	slices.SortFunc(rows, func(a, b Row) int {
		n := min(len(a.Values), len(b.Values))
		for i := 0; i < n; i++ {
			if c := CompareForSort(a.Values[i], b.Values[i], NullSemanticsSQL, false, true); c != 0 {
				return c
			}
		}
		return len(a.Values) - len(b.Values)
	})
}

func runCB1B14Parity(
	t *testing.T,
	ctx context.Context,
	col *collections.Collection,
	mgr *collections.CollectionManager,
	label string,
	plan QueryPlan,
	fastOpts QueryOptions,
) *QueryResult {
	t.Helper()
	cb1b14ForceDisable.Store(false)
	fastCP, err := Compile(col, mgr, plan, fastOpts)
	if err != nil {
		t.Fatalf("%s compile fast: %v", label, err)
	}
	got, err := fastCP.Execute(ctx)
	if err != nil {
		t.Fatalf("%s exec fast: %v", label, err)
	}

	// Compare against generic arenaGroupTable reference with columnar fast paths disabled.
	cb1b14ForceDisable.Store(true)
	cb1b11ForceDisable.Store(true)
	multiKeyFastForceDisable.Store(true)
	roaringCountDistinctForceDisable.Store(true)
	defer func() {
		cb1b14ForceDisable.Store(false)
		cb1b11ForceDisable.Store(false)
		multiKeyFastForceDisable.Store(false)
		roaringCountDistinctForceDisable.Store(false)
	}()
	refOpts := fastOpts
	refOpts.MaxMemoryBytes = 128 << 20
	refOpts.GroupRowSink = nil
	refCP, err := Compile(col, mgr, plan, refOpts)
	if err != nil {
		t.Fatalf("%s compile ref: %v", label, err)
	}
	want, err := refCP.Execute(ctx)
	if err != nil {
		t.Fatalf("%s exec ref: %v", label, err)
	}

	gotRows := slices.Clone(got.Rows)
	wantRows := slices.Clone(want.Rows)
	if len(plan.OrderBy) == 0 {
		sortRowsDeterministicallyCB1B14(gotRows)
		sortRowsDeterministicallyCB1B14(wantRows)
	}
	assertRoaringRowsEqual(t, label, gotRows, wantRows)
	return want
}

// T1 (q084): Unwrap widening numeric fnCast inside AVG/SUM/MIN/MAX/COUNT across
// PairHash, PairDistinctSpill, Roaring, MultiKey, and Radix.
func TestColumnarCastAvg_Q084ParityAndActivation(t *testing.T) {
	ctx := context.Background()
	mgr, col, cleanup := buildCB1B14TestFixture(t, 4, 600)
	defer cleanup()

	// 1. Exact q084 shape: GROUP BY CounterID + COUNT(DISTINCT UserID) + AVG(CAST(WindowClientHeight AS DOUBLE PRECISION))
	// + SUM(CAST(WindowClientHeight AS DOUBLE PRECISION)) + AVG(CAST(Age AS REAL)) + SUM(CAST(Age AS BIGINT)).
	q084 := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "cid", Expr: Field("CounterID")}},
			Aggs: []AggSpec{
				{Name: "c", Op: AggCountStar},
				{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
				{Name: "avg_h", Op: AggAvg, Expr: Call("CAST", Field("WindowClientHeight"), Lit(StringValue("DOUBLE PRECISION")))},
				{Name: "sum_h_f64", Op: AggSum, Expr: Call("CAST", Field("WindowClientHeight"), Lit(StringValue("FLOAT8")))},
				{Name: "avg_age_f32", Op: AggAvg, Expr: Call("CAST", Field("Age"), Lit(StringValue("REAL")))},
				{Name: "sum_age_i64", Op: AggSum, Expr: Call("CAST", Field("Age"), Lit(StringValue("BIGINT")))},
				{Name: "min_f64", Op: AggMin, Expr: Call("CAST", Field("RatioF64"), Lit(StringValue("DOUBLE PRECISION")))},
				{Name: "cnt_cast", Op: AggCount, Expr: Call("CAST", Field("RatioF32"), Lit(StringValue("REAL")))},
			},
		},
		OrderBy: []OrderBySpec{{Field: "cid", Desc: false}},
	}
	for _, w := range []int{1, 4} {
		phBefore := pairHashL2ExecHits.Load()
		runCB1B14Parity(t, ctx, col, mgr, fmt.Sprintf("q084_pairhash_inmem_w%d", w), q084, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        w,
			MaxMemoryBytes: 64 << 20,
		})
		if pairHashL2ExecHits.Load() <= phBefore {
			t.Fatalf("expected q084 AVG(CAST) to execute on PairHashCountDistinct (w=%d)", w)
		}
		// Tight 128 KiB budget forces PairDistinctSpill with CAST sibling aggs.
		runCB1B14Parity(t, ctx, col, mgr, fmt.Sprintf("q084_pairhash_spill_w%d", w), q084, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        w,
			MaxMemoryBytes: 128 << 10,
		})
	}

	// 2. Multi-COUNT(DISTINCT) Roaring path + AVG(CAST(... AS DOUBLE PRECISION)).
	q084Roaring := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "cid", Expr: Field("CounterID")}},
			Aggs: []AggSpec{
				{Name: "d1", Op: AggCountDistinct, Expr: Field("RegionID")},
				{Name: "d2", Op: AggCountDistinct, Expr: Field("RemoteIP")},
				{Name: "avg_h", Op: AggAvg, Expr: Call("CAST", Field("WindowClientHeight"), Lit(StringValue("DOUBLE PRECISION")))},
				{Name: "sum_h_f64", Op: AggSum, Expr: Call("CAST", Field("WindowClientHeight"), Lit(StringValue("DOUBLE PRECISION")))},
			},
		},
		OrderBy: []OrderBySpec{{Field: "cid", Desc: false}},
	}
	rBefore := roaringCountDistinctExecHits.Load()
	runCB1B14Parity(t, ctx, col, mgr, "q084_roaring_cast_avg", q084Roaring, QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		Workers:        4,
		MaxMemoryBytes: 64 << 20,
	})
	if roaringCountDistinctExecHits.Load() <= rBefore {
		t.Fatalf("expected q084Roaring to execute on RoaringCountDistinct")
	}

	// 3. MultiKey (no COUNT DISTINCT) + AVG(CAST(WindowClientHeight AS DOUBLE PRECISION)) + MIN(EventDate).
	q084MultiKey := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "cid", Expr: Field("CounterID")}},
			Aggs: []AggSpec{
				{Name: "avg_h", Op: AggAvg, Expr: Call("CAST", Field("WindowClientHeight"), Lit(StringValue("DOUBLE PRECISION")))},
				{Name: "sum_h_f64", Op: AggSum, Expr: Call("CAST", Field("WindowClientHeight"), Lit(StringValue("DOUBLE PRECISION")))},
				{Name: "min_ed", Op: AggMin, Expr: Field("EventDate")},
			},
		},
		OrderBy: []OrderBySpec{{Field: "cid", Desc: false}},
	}
	mkBefore := multiKeyFastExecHits.Load()
	runCB1B14Parity(t, ctx, col, mgr, "q084_multikey_cast_avg", q084MultiKey, QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		Workers:        4,
		MaxMemoryBytes: 64 << 20,
	})
	if multiKeyFastExecHits.Load() <= mkBefore {
		t.Fatalf("expected q084MultiKey to execute on MultiKey fast path")
	}

	// 4. Precision boundary: int64 values > 2^53 cast to DOUBLE PRECISION vs REAL must match scalar float64(v)/float32(v) rounding.
	mgrBigI, colBigI, cleanupBigI := openRoaringDistinctTestCollection(t, "cast_precision_i64", []collections.ColumnStoreColumn{
		{Name: "G", Path: "G", ValueType: collections.ColumnStoreValueInt32, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "Big", Path: "Big", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
	})
	defer cleanupBigI()
	if _, err := colBigI.InsertBatch(
		[][]byte{[]byte("1"), []byte("2")},
		[][]byte{
			[]byte(`{"G":1,"Big":9007199254740993}`), // 2^53 + 1 -> rounds to 2^53 in float64
			[]byte(`{"G":1,"Big":9007199254740993}`),
		},
	); err != nil {
		t.Fatalf("insert big int64: %v", err)
	}
	bigCastPlan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "g", Expr: Field("G")}},
			Aggs: []AggSpec{
				{Name: "s64", Op: AggSum, Expr: Call("CAST", Field("Big"), Lit(StringValue("DOUBLE PRECISION")))},
				{Name: "a64", Op: AggAvg, Expr: Call("CAST", Field("Big"), Lit(StringValue("DOUBLE PRECISION")))},
				{Name: "s32", Op: AggSum, Expr: Call("CAST", Field("Big"), Lit(StringValue("REAL")))},
			},
		},
	}
	runCB1B14Parity(t, ctx, colBigI, mgrBigI, "int64_above_2p53_cast_float_rounding", bigCastPlan, QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		Workers:        2,
		MaxMemoryBytes: 16 << 20,
	})
}

// T2 (q095): High-cardinality 64-bit GROUP BY FUniqID with 3+ COUNT(DISTINCT) columns
// spilling via queryspill.Store + compact inline 1-2-value fast slots + GroupRowSink.
func TestColumnarMultiDistinct_Q095PartitionedSpillAndSink(t *testing.T) {
	ctx := context.Background()
	mgr, col, cleanup := buildCB1B14TestFixture(t, 4, 800)
	defer cleanup()

	var spillDirs []string
	prevHooks := pairDistinctSpillHooks.Swap(&pairDistinctSpillTestHooks{
		onSpillDir: func(dir string) {
			spillDirs = append(spillDirs, dir)
		},
	})
	defer pairDistinctSpillHooks.Store(prevHooks)

	q095Full := QueryPlan{
		Filter: Or(IsNull(Field("FUniqID")), Neq(Field("FUniqID"), Lit(Int64Value(0)))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "f", Expr: Field("FUniqID")}},
			Aggs: []AggSpec{
				{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
				{Name: "ip", Op: AggCountDistinct, Expr: Field("RemoteIP")},
				{Name: "reg", Op: AggCountDistinct, Expr: Field("RegionID")},
				{Name: "sp", Op: AggCountDistinct, Expr: Call("BTRIM", Field("SearchPhrase"))},
				{Name: "avg_h", Op: AggAvg, Expr: Call("CAST", Field("WindowClientHeight"), Lit(StringValue("DOUBLE PRECISION")))},
				{Name: "c", Op: AggCountStar},
			},
		},
	}
	q095TopK := q095Full
	q095TopK.OrderBy = []OrderBySpec{
		{Field: "u", Desc: true},
		{Field: "ip", Desc: true},
		{Field: "reg", Desc: true},
		{Field: "f", Desc: false},
	}
	q095TopK.Limit = 25

	// Precompute full un-limited reference output for GroupRowSink verification.
	cb1b14ForceDisable.Store(true)
	roaringCountDistinctForceDisable.Store(true)
	refFullCP, err := Compile(col, mgr, q095Full, QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		Workers:        2,
		MaxMemoryBytes: 128 << 20,
	})
	if err != nil {
		roaringCountDistinctForceDisable.Store(false)
		cb1b14ForceDisable.Store(false)
		t.Fatalf("compile ref q095Full: %v", err)
	}
	wantFull, err := refFullCP.Execute(ctx)
	roaringCountDistinctForceDisable.Store(false)
	cb1b14ForceDisable.Store(false)
	if err != nil {
		t.Fatalf("exec ref q095Full: %v", err)
	}

	for _, budget := range []int64{192 << 10, 384 << 10} {
		for _, w := range []int{1, 4} {
			// 1. Top-K ORDER BY ... LIMIT 25 (ClickBench q095 shape) under tight 192/384 KiB budget.
			hitsBefore := cb1b14PartExecHits.Load()
			spillBefore := cb1b14PartSpillBytes.Load()
			runCB1B14Parity(t, ctx, col, mgr, fmt.Sprintf("q095_topk_spill_%dKiB_w%d", budget>>10, w), q095TopK, QueryOptions{
				NullSemantics:  NullSemanticsSQL,
				Workers:        w,
				MaxMemoryBytes: budget,
			})
			if cb1b14PartExecHits.Load() <= hitsBefore {
				t.Fatalf("expected q095 Top-K under %d KiB (w=%d) to execute on CB1B-14 partitioned spill executor", budget>>10, w)
			}
			if cb1b14PartSpillBytes.Load() <= spillBefore {
				t.Fatalf("expected q095 Top-K under %d KiB (w=%d) to spill bytes to queryspill.Store", budget>>10, w)
			}

			// 2. Un-limited GroupRowSink streaming parity under tight 192/384 KiB spill budget (0 retained rows).
			hitsBefore = cb1b14PartExecHits.Load()
			spillBefore = cb1b14PartSpillBytes.Load()
			var sinkRows []Row
			sinkCP, err := Compile(col, mgr, q095Full, QueryOptions{
				NullSemantics:  NullSemanticsSQL,
				Workers:        w,
				MaxMemoryBytes: budget,
				GroupRowSink: func(r Row) error {
					cloned := make([]Value, len(r.Values))
					for i, v := range r.Values {
						cloned[i] = CloneValueOwned(v)
					}
					sinkRows = append(sinkRows, Row{Values: cloned})
					return nil
				},
			})
			if err != nil {
				t.Fatalf("compile q095 sink: %v", err)
			}
			sinkRes, err := sinkCP.Execute(ctx)
			if err != nil {
				t.Fatalf("exec q095 sink (%d KiB, w=%d): %v", budget>>10, w, err)
			}
			if cb1b14PartExecHits.Load() <= hitsBefore || cb1b14PartSpillBytes.Load() <= spillBefore {
				t.Fatalf("expected q095 sink under %d KiB (w=%d) to spill via CB1B-14", budget>>10, w)
			}
			if len(sinkRes.Rows) != 0 {
				t.Fatalf("expected 0 materialized rows with GroupRowSink, got %d", len(sinkRes.Rows))
			}
			wantSorted := slices.Clone(wantFull.Rows)
			sortRowsDeterministicallyCB1B14(sinkRows)
			sortRowsDeterministicallyCB1B14(wantSorted)
			assertRoaringRowsEqual(t, fmt.Sprintf("q095_sink_%dKiB_w%d", budget>>10, w), sinkRows, wantSorted)
		}
	}

	// 3. Full un-limited materialized result (GroupRowSink == nil, Limit == 0) where 4-worker Roaring
	// exceeds 1 MiB across per-worker group tables and spills cleanly to CB1B-14.
	fullHitsBefore := cb1b14PartExecHits.Load()
	runCB1B14Parity(t, ctx, col, mgr, "q095_full_materialized_spill_1MiB_w4", q095Full, QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		Workers:        4,
		MaxMemoryBytes: 1 << 20,
	})
	if cb1b14PartExecHits.Load() <= fullHitsBefore {
		t.Fatalf("expected q095Full at 1 MiB (w=4) to spill via CB1B-14")
	}

	// Single hot group key with thousands of distinct 64-bit UserIDs & strings under 128 KiB budget
	// exercises single-hot-key value sub-partitioning (!multiKey).
	mgrHot, colHot, cleanupHot := openRoaringDistinctTestCollection(t, "cb1b14_hot_key", []collections.ColumnStoreColumn{
		{Name: "K", Path: "K", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "U", Path: "U", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "S", Path: "S", ValueType: collections.ColumnStoreValueString, Dictionary: false, Owner: collections.TypedStorageOwnerColumnPart},
	})
	defer cleanupHot()
	hotIDs := make([][]byte, 2500)
	hotDocs := make([][]byte, 2500)
	for i := range hotIDs {
		hotIDs[i] = []byte(fmt.Sprintf("h_%05d", i))
		hotDocs[i] = []byte(fmt.Sprintf(`{"K":42,"U":%d,"S":"val_%05d_%s"}`, 100000+i%1800, i%1500, strings.Repeat("x", 24)))
	}
	if _, err := colHot.InsertBatch(hotIDs, hotDocs); err != nil {
		t.Fatalf("insert hot rows: %v", err)
	}
	hotPlan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "k", Expr: Field("K")}},
			Aggs: []AggSpec{
				{Name: "du", Op: AggCountDistinct, Expr: Field("U")},
				{Name: "ds", Op: AggCountDistinct, Expr: Field("S")},
				{Name: "c", Op: AggCountStar},
			},
		},
	}
	runCB1B14Parity(t, ctx, colHot, mgrHot, "q095_single_hot_key_val_subsplit_128KiB", hotPlan, QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		Workers:        2,
		MaxMemoryBytes: 128 << 10,
	})

	// Fail-closed tiny budget (< 32 KiB) check.
	tinyCP, err := Compile(col, mgr, q095Full, QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		Workers:        2,
		MaxMemoryBytes: 8 << 10,
	})
	if err != nil {
		t.Fatalf("compile tiny q095: %v", err)
	}
	if _, err := tinyCP.Execute(ctx); !errors.Is(err, ErrMemoryLimitExceeded) {
		t.Fatalf("expected 8 KiB budget to fail ErrMemoryLimitExceeded, got %v", err)
	}

	// Verify 0 leaked spill directories.
	for _, d := range spillDirs {
		if d == "" {
			continue
		}
		if _, err := os.Stat(filepath.Clean(d)); !os.IsNotExist(err) {
			t.Fatalf("leaked spill directory %q (stat err=%v)", d, err)
		}
	}
}

// T3 (q064): High-cardinality GROUP BY UserID with MIN(EventDate), MAX(EventDate),
// MIN(EventTime), MAX(EventTime), conditional string MIN/MAX, and GroupRowSink under spill budgets.
func TestColumnarDateMinMax_Q064PartitionedSpillAndSink(t *testing.T) {
	ctx := context.Background()
	mgr, col, cleanup := buildCB1B14TestFixture(t, 4, 800)
	defer cleanup()

	q064 := QueryPlan{
		Filter: Neq(Field("CLID"), Lit(Int64Value(0))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "uid", Expr: Field("UserID")}},
			Aggs: []AggSpec{
				{Name: "min_age", Op: AggMin, Expr: Field("Age")},
				{Name: "min_d", Op: AggMin, Expr: Field("EventDate")},
				{Name: "max_d", Op: AggMax, Expr: Field("EventDate")},
				{Name: "min_t", Op: AggMin, Expr: Field("EventTime")},
				{Name: "max_t", Op: AggMax, Expr: Field("EventTime")},
				{Name: "min_cond_d", Op: AggMin, Expr: Call("CASE", Gt(Field("Age"), Lit(Int64Value(30))), Field("EventDate"))},
				{Name: "c", Op: AggCountStar},
			},
		},
	}

	// 1. Ample RAM (64 MiB): executes natively on MultiKey fast path.
	mkBefore := multiKeyFastExecHits.Load()
	want := runCB1B14Parity(t, ctx, col, mgr, "q064_inmem_multikey", q064, QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		Workers:        4,
		MaxMemoryBytes: 64 << 20,
	})
	if multiKeyFastExecHits.Load() <= mkBefore {
		t.Fatalf("expected ample-RAM q064 to execute on MultiKey fast path")
	}

	// 2. Tight RAM (192 KiB, where MultiKey cannot hold 64 in-RAM scatter partitions):
	// automatically spills via CB1B-14 queryspill.Store instead of arenaGroupTable
	// for both Top-K ORDER BY ... LIMIT (ClickBench q064 shape) and un-limited GroupRowSink!
	q064TopK := q064
	q064TopK.OrderBy = []OrderBySpec{
		{Field: "c", Desc: true},
		{Field: "uid", Desc: false},
	}
	q064TopK.Limit = 25

	for _, w := range []int{1, 4} {
		hitsBefore := cb1b14PartExecHits.Load()
		runCB1B14Parity(t, ctx, col, mgr, fmt.Sprintf("q064_topk_spill_192KiB_w%d", w), q064TopK, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        w,
			MaxMemoryBytes: 192 << 10,
		})
		if cb1b14PartExecHits.Load() <= hitsBefore {
			t.Fatalf("expected tight-RAM q064 Top-K (w=%d) to spill via CB1B-14 partitioned executor", w)
		}

		hitsBefore = cb1b14PartExecHits.Load()
		var sinkRows []Row
		sinkCP, err := Compile(col, mgr, q064, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        w,
			MaxMemoryBytes: 192 << 10,
			GroupRowSink: func(r Row) error {
				cloned := make([]Value, len(r.Values))
				for i, v := range r.Values {
					cloned[i] = CloneValueOwned(v)
				}
				sinkRows = append(sinkRows, Row{Values: cloned})
				return nil
			},
		})
		if err != nil {
			t.Fatalf("compile q064 sink: %v", err)
		}
		res, err := sinkCP.Execute(ctx)
		if err != nil {
			t.Fatalf("exec q064 sink (w=%d): %v", w, err)
		}
		if cb1b14PartExecHits.Load() <= hitsBefore {
			t.Fatalf("expected tight-RAM q064 sink (w=%d) to spill via CB1B-14 partitioned executor", w)
		}
		if len(res.Rows) != 0 {
			t.Fatalf("expected 0 retained rows on q064 GroupRowSink, got %d", len(res.Rows))
		}
		wantSorted := slices.Clone(want.Rows)
		sortRowsDeterministicallyCB1B14(sinkRows)
		sortRowsDeterministicallyCB1B14(wantSorted)
		assertRoaringRowsEqual(t, fmt.Sprintf("q064_sink_192KiB_w%d", w), sinkRows, wantSorted)
	}

	// 3. Multi-key (CounterID, EventDate) + Top-K ORDER BY ... LIMIT under tight 192 KiB spill budget.
	q064MultiKeySpill := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "cid", Expr: Field("CounterID")},
				{Name: "uid", Expr: Field("UserID")},
			},
			Aggs: []AggSpec{
				{Name: "min_d", Op: AggMin, Expr: Field("EventDate")},
				{Name: "max_d", Op: AggMax, Expr: Field("EventDate")},
				{Name: "c", Op: AggCountStar},
			},
		},
		OrderBy: []OrderBySpec{
			{Field: "c", Desc: true},
			{Field: "cid", Desc: false},
			{Field: "uid", Desc: false},
		},
		Limit: 25,
	}
	runCB1B14Parity(t, ctx, col, mgr, "q064_multikey_topk_spill_192KiB", q064MultiKeySpill, QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		Workers:        4,
		MaxMemoryBytes: 192 << 10,
	})

	// 4. >16 sibling aggregates ending in AggCountStar must decline CB1B-14 16-bit sibMask cleanly
	// and match reference COUNT(*) without shifting bit >= 16 to zero.
	manySibAggs := make([]AggSpec, 0, 18)
	manySibAggs = append(manySibAggs,
		AggSpec{Name: "min_d", Op: AggMin, Expr: Field("EventDate")},
		AggSpec{Name: "max_d", Op: AggMax, Expr: Field("EventDate")},
	)
	for i := 0; i < 15; i++ {
		manySibAggs = append(manySibAggs, AggSpec{
			Name: fmt.Sprintf("s_%d", i),
			Op:   AggSum,
			Expr: Field("Age"),
		})
	}
	manySibAggs = append(manySibAggs, AggSpec{Name: "trailing_cnt", Op: AggCountStar})
	manySibPlan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "cid", Expr: Field("CounterID")}},
			Aggs: manySibAggs,
		},
		OrderBy: []OrderBySpec{{Field: "cid", Desc: false}},
	}
	runCB1B14Parity(t, ctx, col, mgr, "q064_gt16_sibling_aggs_trailing_count_star", manySibPlan, QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		Workers:        2,
		MaxMemoryBytes: 16 << 20,
	})
}

func TestColumnarCB1B14_Round2ReviewRegressions(t *testing.T) {
	ctx := context.Background()

	t.Run("FloatSumCumulativeOverflowWithGroupRowSink", func(t *testing.T) {
		cols := []collections.ColumnStoreColumn{
			{Name: "GID", Path: "GID", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
			{Name: "A", Path: "A", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
			{Name: "B", Path: "B", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
			{Name: "Val", Path: "Val", ValueType: collections.ColumnStoreValueDouble, Owner: collections.TypedStorageOwnerColumnPart},
		}
		mgr, col, cleanup := openRoaringDistinctTestCollection(t, "cb1b14_fltsink", cols)
		defer cleanup()

		const numGroups = 96
		ids := make([][]byte, 0, numGroups*2)
		docs := make([][]byte, 0, numGroups*2)
		seq := 0
		for g := 0; g < numGroups; g++ {
			valStr := "1.25"
			if g == numGroups-1 {
				// Individually finite (5e307 < MaxFloat64), so Phase-1 scan accepts each row,
				// while cumulative absSum (1e308) trips checkFloatTypedAggSafe in reduction.
				valStr = "5e307"
			}
			for r := 0; r < 2; r++ {
				ids = append(ids, []byte(fmt.Sprintf("d_%04d", seq)))
				docs = append(docs, []byte(fmt.Sprintf(`{"GID":%d,"A":%d,"B":%d,"Val":%s}`, g, g*10+r, g*20+r, valStr)))
				seq++
			}
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("insert: %v", err)
		}

		plan := QueryPlan{
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{{Name: "gid", Expr: Field("GID")}},
				Aggs: []AggSpec{
					{Name: "da", Op: AggCountDistinct, Expr: Field("A")},
					{Name: "db", Op: AggCountDistinct, Expr: Field("B")},
					{Name: "sv", Op: AggSum, Expr: Field("Val")},
				},
			},
		}

		var gotSink []Row
		sinkCP, err := Compile(col, mgr, plan, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        2,
			MaxMemoryBytes: 512 << 10,
			GroupRowSink: func(r Row) error {
				cloned := make([]Value, len(r.Values))
				for i, v := range r.Values {
					cloned[i] = CloneValueOwned(v)
				}
				gotSink = append(gotSink, Row{Values: cloned})
				return nil
			},
		})
		if err != nil {
			t.Fatalf("compile sink: %v", err)
		}
		if _, err := sinkCP.Execute(ctx); err != nil {
			t.Fatalf("execute sink: %v", err)
		}

		cb1b14ForceDisable.Store(true)
		roaringCountDistinctForceDisable.Store(true)
		defer func() {
			cb1b14ForceDisable.Store(false)
			roaringCountDistinctForceDisable.Store(false)
		}()
		refCP, err := Compile(col, mgr, plan, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        1,
			MaxMemoryBytes: 32 << 20,
		})
		if err != nil {
			t.Fatalf("compile ref: %v", err)
		}
		want, err := refCP.Execute(ctx)
		if err != nil {
			t.Fatalf("execute ref: %v", err)
		}
		sortRowsDeterministicallyCB1B14(gotSink)
		sortRowsDeterministicallyCB1B14(want.Rows)
		assertRoaringRowsEqual(t, "float_sum_cum_overflow_sink", gotSink, want.Rows)
	})

	t.Run("HavingEvaluatedOnceOnSpillMaterialize", func(t *testing.T) {
		cols := []collections.ColumnStoreColumn{
			{Name: "GID", Path: "GID", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
			{Name: "A", Path: "A", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
			{Name: "B", Path: "B", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
		}
		mgr, col, cleanup := openRoaringDistinctTestCollection(t, "cb1b14_having_once", cols)
		defer cleanup()

		const numGroups = 1200
		ids := make([][]byte, numGroups)
		docs := make([][]byte, numGroups)
		for g := 0; g < numGroups; g++ {
			ids[g] = []byte(fmt.Sprintf("h_%04d", g))
			docs[g] = []byte(fmt.Sprintf(`{"GID":%d,"A":%d,"B":%d}`, g, g+1, g+2))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("insert: %v", err)
		}

		// First hex nibble of UUIDv4 is uniformly distributed in ['0'..'9','a'..'f']:
		// '< "8"' holds with exact probability 0.5 per evaluation. Over 1,200 groups,
		// 1 evaluation yields E=600 (sigma=17.32), whereas double evaluation yields E=300 (sigma=15.0).
		plan := QueryPlan{
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{{Name: "gid", Expr: Field("GID")}},
				Aggs: []AggSpec{
					{Name: "da", Op: AggCountDistinct, Expr: Field("A")},
					{Name: "db", Op: AggCountDistinct, Expr: Field("B")},
				},
			},
			Having: Lt(Call("SUBSTR", Call("GEN_RANDOM_UUID"), Lit(Int64Value(1)), Lit(Int64Value(1))), Lit(StringValue("8"))),
		}
		hitsBefore := cb1b14PartExecHits.Load()
		cp, err := Compile(col, mgr, plan, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        2,
			MaxMemoryBytes: 256 << 10,
		})
		if err != nil {
			t.Fatalf("compile having: %v", err)
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("execute having: %v", err)
		}
		if cb1b14PartExecHits.Load() <= hitsBefore {
			t.Fatalf("expected materialized HAVING query to execute via CB1B-14 spill path")
		}
		if len(res.Rows) < 450 || len(res.Rows) > 750 {
			t.Fatalf("expected ~600 groups (single HAVING evaluation, [450..750]), got %d (double evaluation ~300?)", len(res.Rows))
		}
	})

	t.Run("MultiKeyFloatCastRespectsMaxScanDocs", func(t *testing.T) {
		mgr, col, cleanup := buildCB1B14TestFixture(t, 10, 20) // 200 rows across 10 small parts
		defer cleanup()

		for _, agg := range []AggSpec{
			{Name: "avg_h", Op: AggAvg, Expr: Call("CAST", Field("WindowClientHeight"), Lit(StringValue("DOUBLE PRECISION")))},
			{Name: "min_h", Op: AggMin, Expr: Call("CAST", Field("WindowClientHeight"), Lit(StringValue("DOUBLE PRECISION")))},
			{Name: "cnt_h", Op: AggCount, Expr: Call("CAST", Field("WindowClientHeight"), Lit(StringValue("DOUBLE PRECISION")))},
		} {
			plan := QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "cid", Expr: Field("CounterID")}},
					Aggs: []AggSpec{
						agg,
						{Name: "min_s", Op: AggMin, Expr: Field("SearchPhrase")},
					},
				},
			}
			cp, err := Compile(col, mgr, plan, QueryOptions{
				NullSemantics:  NullSemanticsSQL,
				Workers:        2,
				MaxMemoryBytes: 256 << 10,
				MaxScanDocs:    50,
			})
			if err != nil {
				t.Fatalf("compile maxScan (%s): %v", agg.Name, err)
			}
			if _, err := cp.Execute(ctx); !errors.Is(err, ErrScanLimitExceeded) {
				t.Fatalf("expected ErrScanLimitExceeded (%s) with MaxScanDocs=50 on 200 rows, got %v", agg.Name, err)
			}
		}
	})

	t.Run("PreProjectShadowedCastAggParity", func(t *testing.T) {
		mgr, col, cleanup := buildCB1B14TestFixture(t, 4, 100)
		defer cleanup()

		// PreProject shadows physical column Age with Age + 100; CAST(Field("Age"), ...)
		// must aggregate the shadowed PreProject value across both Radix and MultiKey shapes.
		radixShadowPlan := QueryPlan{
			Filter: Gt(Field("Age"), Lit(Int64Value(0))),
			PreProject: []NamedExpr{
				{Name: "Age", Expr: Bin(OpAdd, Field("Age"), Lit(Int64Value(100)))},
			},
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{{Name: "cid", Expr: Field("CounterID")}},
				Aggs: []AggSpec{
					{Name: "sum_age", Op: AggSum, Expr: Call("CAST", Field("Age"), Lit(StringValue("BIGINT")))},
					{Name: "cnt_age", Op: AggCount, Expr: Call("CAST", Field("Age"), Lit(StringValue("BIGINT")))},
				},
			},
		}
		runCB1B14Parity(t, ctx, col, mgr, "preproject_shadow_cast_radix", radixShadowPlan, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        2,
			MaxMemoryBytes: 16 << 20,
		})

		mkShadowPlan := QueryPlan{
			Filter: Gt(Field("Age"), Lit(Int64Value(0))),
			PreProject: []NamedExpr{
				{Name: "Age", Expr: Lit(NullValue())},
			},
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{
					{Name: "cid", Expr: Field("CounterID")},
					{Name: "reg", Expr: Field("RegionID")},
					{Name: "ed", Expr: Field("EventDate")},
					{Name: "et", Expr: Field("EventTime")},
				},
				Aggs: []AggSpec{
					{Name: "cnt_age", Op: AggCount, Expr: Call("CAST", Field("Age"), Lit(StringValue("BIGINT")))},
					{Name: "avg_age", Op: AggAvg, Expr: Call("CAST", Field("Age"), Lit(StringValue("DOUBLE PRECISION")))},
				},
			},
		}
		runCB1B14Parity(t, ctx, col, mgr, "preproject_shadow_null_cast_multikey", mkShadowPlan, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        2,
			MaxMemoryBytes: 16 << 20,
		})
	})

	t.Run("PairHashIdentityFloatCastSinkCumulativeOverflow", func(t *testing.T) {
		cols := []collections.ColumnStoreColumn{
			{Name: "GID", Path: "GID", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
			{Name: "Tag", Path: "Tag", ValueType: collections.ColumnStoreValueString, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
			{Name: "Val", Path: "Val", ValueType: collections.ColumnStoreValueDouble, Owner: collections.TypedStorageOwnerColumnPart},
		}
		mgr, col, cleanup := openRoaringDistinctTestCollection(t, "cb1b14_ph_fltsink", cols)
		defer cleanup()

		const numGroups = 96
		ids := make([][]byte, 0, numGroups*2)
		docs := make([][]byte, 0, numGroups*2)
		seq := 0
		for g := 0; g < numGroups; g++ {
			valStr := "1.25"
			if g == numGroups-1 {
				valStr = "5e307"
			}
			for r := 0; r < 2; r++ {
				ids = append(ids, []byte(fmt.Sprintf("p_%04d", seq)))
				docs = append(docs, []byte(fmt.Sprintf(`{"GID":%d,"Tag":"t_%d_%d","Val":%s}`, g, g, r, valStr)))
				seq++
			}
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("insert: %v", err)
		}

		plan := QueryPlan{
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{{Name: "gid", Expr: Field("GID")}},
				Aggs: []AggSpec{
					{Name: "dt", Op: AggCountDistinct, Expr: Field("Tag")},
					{Name: "sv", Op: AggSum, Expr: Call("CAST", Field("Val"), Lit(StringValue("DOUBLE PRECISION")))},
				},
			},
		}

		var gotSink []Row
		sinkCP, err := Compile(col, mgr, plan, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        2,
			MaxMemoryBytes: 8 << 20,
			GroupRowSink: func(r Row) error {
				cloned := make([]Value, len(r.Values))
				for i, v := range r.Values {
					cloned[i] = CloneValueOwned(v)
				}
				gotSink = append(gotSink, Row{Values: cloned})
				return nil
			},
		})
		if err != nil {
			t.Fatalf("compile sink: %v", err)
		}
		if _, err := sinkCP.Execute(ctx); err != nil {
			t.Fatalf("execute sink: %v", err)
		}

		cb1b14ForceDisable.Store(true)
		roaringCountDistinctForceDisable.Store(true)
		defer func() {
			cb1b14ForceDisable.Store(false)
			roaringCountDistinctForceDisable.Store(false)
		}()
		refCP, err := Compile(col, mgr, plan, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        1,
			MaxMemoryBytes: 32 << 20,
		})
		if err != nil {
			t.Fatalf("compile ref: %v", err)
		}
		want, err := refCP.Execute(ctx)
		if err != nil {
			t.Fatalf("execute ref: %v", err)
		}
		sortRowsDeterministicallyCB1B14(gotSink)
		sortRowsDeterministicallyCB1B14(want.Rows)
		assertRoaringRowsEqual(t, "pairhash_identity_float_cast_sink", gotSink, want.Rows)
	})
}

func BenchmarkColumnarCB1B14FastPaths(b *testing.B) {
	ctx := context.Background()
	mgr, col, cleanup := buildCB1B14TestFixture(b, 16, 5000) // 80,000 rows, ~40,000 FUniqID groups
	defer cleanup()

	cases := []struct {
		name   string
		plan   QueryPlan
		budget int64
	}{
		{
			name:   "Q084_CastFloatAvg_CountDistinct",
			budget: 64 << 20,
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "cid", Expr: Field("CounterID")}},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
						{Name: "avg_h", Op: AggAvg, Expr: Call("CAST", Field("WindowClientHeight"), Lit(StringValue("DOUBLE PRECISION")))},
					},
				},
			},
		},
		{
			name:   "Q095_MultiDistinctSpill_2MiB",
			budget: 2 << 20, // forces Roaring spill handoff on 20k groups × 3 distinct cols
			plan: QueryPlan{
				Filter: Neq(Field("FUniqID"), Lit(Int64Value(0))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "f", Expr: Field("FUniqID")}},
					Aggs: []AggSpec{
						{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
						{Name: "ip", Op: AggCountDistinct, Expr: Field("RemoteIP")},
						{Name: "reg", Op: AggCountDistinct, Expr: Field("RegionID")},
					},
				},
			},
		},
		{
			name:   "Q064_DateMinMaxSpill_512KiB",
			budget: 512 << 10, // forces MultiKey spill handoff
			plan: QueryPlan{
				Filter: Neq(Field("CLID"), Lit(Int64Value(0))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "uid", Expr: Field("UserID")}},
					Aggs: []AggSpec{
						{Name: "min_d", Op: AggMin, Expr: Field("EventDate")},
						{Name: "max_d", Op: AggMax, Expr: Field("EventDate")},
						{Name: "c", Op: AggCountStar},
					},
				},
			},
		},
	}

	for _, bc := range cases {
		for _, fast := range []bool{true, false} {
			mode := "FastPath"
			if !fast {
				mode = "Fallback"
			}
			b.Run(bc.name+"_"+mode, func(b *testing.B) {
				cb1b14ForceDisable.Store(!fast)
				defer cb1b14ForceDisable.Store(false)
				cp, err := Compile(col, mgr, bc.plan, QueryOptions{
					NullSemantics:  NullSemanticsSQL,
					Workers:        4,
					MaxMemoryBytes: bc.budget,
					OmitRowID:      true,
					GroupRowSink:   func(Row) error { return nil },
				})
				if err != nil {
					b.Fatal(err)
				}
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if _, err := cp.Execute(ctx); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
