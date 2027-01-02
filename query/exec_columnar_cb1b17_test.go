package query

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync/atomic"
	"testing"

	"treedb.dev/collections"
)

func buildCB1B17TestFixture(t testing.TB, numParts, rowsPerPart int) (*collections.CollectionManager, *collections.Collection, func()) {
	t.Helper()
	cols := []collections.ColumnStoreColumn{
		{Name: "UserID", Path: "UserID", ValueType: collections.ColumnStoreValueInt64, Nullable: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "NullableIP", Path: "NullableIP", ValueType: collections.ColumnStoreValueInt64, Nullable: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "CounterID", Path: "CounterID", ValueType: collections.ColumnStoreValueInt32, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "RegionID", Path: "RegionID", ValueType: collections.ColumnStoreValueInt32, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "RemoteIP", Path: "RemoteIP", ValueType: collections.ColumnStoreValueInt32, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "WindowClientHeight", Path: "WindowClientHeight", ValueType: collections.ColumnStoreValueInt16, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "Age", Path: "Age", ValueType: collections.ColumnStoreValueInt16, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "EventTimeUnix", Path: "EventTimeUnix", ValueType: collections.ColumnStoreValueInt64, Nullable: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "EventDate", Path: "EventDate", ValueType: collections.ColumnStoreValueString, Nullable: true, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "EventTime", Path: "EventTime", ValueType: collections.ColumnStoreValueString, Nullable: true, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "SearchPhrase", Path: "SearchPhrase", ValueType: collections.ColumnStoreValueString, Nullable: true, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "FlatTime", Path: "FlatTime", ValueType: collections.ColumnStoreValueString, Nullable: true, Dictionary: false, Owner: collections.TypedStorageOwnerColumnPart},
	}
	mgr, col, cleanup := openRoaringDistinctTestCollection(t, "cb1b17_hits", cols)
	phrases := []string{"", "google", "clickbench treedb", "analytics", "columnar", "radix"}
	specialIPs := []int32{
		-1, -255, -256, -257, -512, -513, math.MinInt32 + 5,
		0, 1, 255, 256, 257, 512, 513, math.MaxInt32 - 5,
	}
	for p := 0; p < numParts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for r := 0; r < rowsPerPart; r++ {
			g := p*rowsPerPart + r
			ids[r] = []byte(fmt.Sprintf("doc_%07d", g))

			uidStr := fmt.Sprintf("%d", int64(1_000_000_000)+int64((g*193)%max(rowsPerPart*2, 64)))
			if g%53 == 0 {
				uidStr = "null"
			}
			cid := int32(100 + (g % 19))
			reg := int32(1 + (g % 11))

			var rip int32
			if g < len(specialIPs) {
				rip = specialIPs[g]
			} else if g%5 == 0 {
				rip = -int32(100 + (g*73)%20000)
			} else {
				rip = int32(1000 + (g*137)%65536)
			}
			nullIPStr := fmt.Sprintf("%d", rip)
			if g%43 == 0 {
				nullIPStr = "null"
			}

			day := 1 + (g % 31)
			hr := g % 24
			mn := (g * 7) % 60
			sc := (g * 13) % 60
			edStr := fmt.Sprintf(`"2013-07-%02d"`, day)
			tsRaw := fmt.Sprintf("2013-07-%02d %02d:%02d:%02d", day, hr, mn, sc)
			etStr := fmt.Sprintf("%q", tsRaw)
			ftStr := etStr
			unixSec := int64(1372636800) + int64(day-1)*86400 + int64(hr)*3600 + int64(mn)*60 + int64(sc)
			unixStr := fmt.Sprintf("%d", unixSec)
			if g%47 == 0 {
				edStr = "null"
				etStr = "null"
				ftStr = "null"
				unixStr = "null"
			}
			spStr := fmt.Sprintf("%q", phrases[g%len(phrases)])
			wch := int16(600 + (g*17)%500)
			age := int16(18 + (g % 55))

			docs[r] = []byte(fmt.Sprintf(
				`{"UserID":%s,"NullableIP":%s,"CounterID":%d,"RegionID":%d,"RemoteIP":%d,"WindowClientHeight":%d,"Age":%d,"EventTimeUnix":%s,"EventDate":%s,"EventTime":%s,"SearchPhrase":%s,"FlatTime":%s}`,
				uidStr, nullIPStr, cid, reg, rip, wch, age, unixStr, edStr, etStr, spStr, ftStr,
			))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			cleanup()
			t.Fatalf("insert part %d: %v", p, err)
		}
	}
	return mgr, col, cleanup
}

func runCB1B17Parity(
	t *testing.T,
	ctx context.Context,
	col *collections.Collection,
	mgr *collections.CollectionManager,
	label string,
	plan QueryPlan,
	fastOpts QueryOptions,
) *QueryResult {
	t.Helper()
	cb1b17ForceDisable.Store(false)
	fastCP, err := Compile(col, mgr, plan, fastOpts)
	if err != nil {
		t.Fatalf("%s compile fast: %v", label, err)
	}
	got, err := fastCP.Execute(ctx)
	if err != nil {
		t.Fatalf("%s exec fast: %v", label, err)
	}

	// Reference execution with columnar fast paths disabled -> arenaGroupTable.
	cb1b17ForceDisable.Store(true)
	cb1b14ForceDisable.Store(true)
	cb1b11ForceDisable.Store(true)
	multiKeyFastForceDisable.Store(true)
	roaringCountDistinctForceDisable.Store(true)
	dictDistinctPartForceDisable.Store(true)
	prevRadix := radixTestHooks.Swap(&radixSpillTestHooks{forceDisable: true})
	defer func() {
		radixTestHooks.Store(prevRadix)
		dictDistinctPartForceDisable.Store(false)
		roaringCountDistinctForceDisable.Store(false)
		multiKeyFastForceDisable.Store(false)
		cb1b11ForceDisable.Store(false)
		cb1b14ForceDisable.Store(false)
		cb1b17ForceDisable.Store(false)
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
	return got
}

// T1 (q014): Single-column derived int64 keys & compound same-column EXTRACT keys in Radix GROUP BY.
func TestColumnarCB1B17_RadixDerivedKeys_Q014(t *testing.T) {
	ctx := context.Background()
	mgr, col, cleanup := buildCB1B17TestFixture(t, 6, 450)
	defer cleanup()

	subnetExpr := Bin(OpSub, Field("RemoteIP"), Bin(OpMod, Field("RemoteIP"), Lit(Int64Value(256))))
	minuteDictExpr := Bin(
		OpAdd,
		Bin(OpMul, Call("EXTRACT", Lit(StringValue("HOUR")), Field("EventTime")), Lit(Int64Value(60))),
		Call("EXTRACT", Lit(StringValue("MINUTE")), Field("EventTime")),
	)

	q014PerMin := QueryPlan{
		Filter: Eq(Field("EventDate"), Lit(StringValue("2013-07-15"))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "subnet", Expr: subnetExpr},
				{Name: "minute", Expr: minuteDictExpr},
			},
			Aggs: []AggSpec{
				{Name: "cnt", Op: AggCountStar},
				{Name: "sum_age", Op: AggSum, Expr: Field("Age")},
				{Name: "avg_h", Op: AggAvg, Expr: Field("WindowClientHeight")},
			},
		},
	}

	// Verify compileRadixGroupByPlan classifies q014 directly onto radixShapeInt64Pair.
	cpCheck, err := Compile(col, mgr, q014PerMin, QueryOptions{NullSemantics: NullSemanticsSQL})
	if err != nil {
		t.Fatalf("compile q014 check: %v", err)
	}
	rPlan, ok := cpCheck.compileRadixGroupByPlan()
	if !ok || rPlan == nil || rPlan.shape != radixShapeInt64Pair {
		t.Fatalf("expected q014 per_min to compile as radixShapeInt64Pair, got ok=%v plan=%+v", ok, rPlan)
	}

	// Execute q014 across Workers={1,4}, ample RAM + tight 256 KiB spill, and verify LUT build + radix activation.
	for _, w := range []int{1, 4} {
		for _, budget := range []int64{32 << 20, 256 << 10} {
			var radixUsed atomic.Bool
			var lutBuilds atomic.Int64
			prevHooks := radixTestHooks.Swap(&radixSpillTestHooks{
				onComputedLUTBuild: func() { lutBuilds.Add(1) },
				onComplete: func(tel radixExecTelemetry) {
					if tel.usedRadix {
						radixUsed.Store(true)
					}
				},
			})
			label := fmt.Sprintf("q014_per_min_w%d_mem%dKiB", w, budget>>10)
			want := runCB1B17Parity(t, ctx, col, mgr, label, q014PerMin, QueryOptions{
				NullSemantics:  NullSemanticsSQL,
				Workers:        w,
				MaxMemoryBytes: budget,
			})
			radixTestHooks.Store(prevHooks)
			if !radixUsed.Load() {
				t.Fatalf("%s: expected Radix GROUP BY execution", label)
			}
			if lutBuilds.Load() == 0 {
				t.Fatalf("%s: expected dictionary LUT build for compound EXTRACT(EventTime)", label)
			}

			// Verify GroupRowSink streaming parity as well.
			var sinkRows []Row
			sinkCP, err := Compile(col, mgr, q014PerMin, QueryOptions{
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
				t.Fatalf("%s sink compile: %v", label, err)
			}
			if _, err := sinkCP.Execute(ctx); err != nil {
				t.Fatalf("%s sink exec: %v", label, err)
			}
			wantSorted := slices.Clone(want.Rows)
			sortRowsDeterministicallyCB1B14(sinkRows)
			sortRowsDeterministicallyCB1B14(wantSorted)
			assertRoaringRowsEqual(t, label+"_sink", sinkRows, wantSorted)
		}
	}

	// PreProject-aliased derived keys (as emitted by SQL derived-table / expression planners).
	q014PreProj := QueryPlan{
		Filter: Eq(Field("EventDate"), Lit(StringValue("2013-07-15"))),
		PreProject: []NamedExpr{
			{Name: "p_subnet", Expr: subnetExpr},
			{Name: "p_min", Expr: minuteDictExpr},
		},
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "subnet", Expr: Field("p_subnet")},
				{Name: "minute", Expr: Field("p_min")},
			},
			Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
		},
	}
	var preProjRadix atomic.Bool
	prevHooks := radixTestHooks.Swap(&radixSpillTestHooks{
		onComplete: func(tel radixExecTelemetry) {
			if tel.usedRadix {
				preProjRadix.Store(true)
			}
		},
	})
	runCB1B17Parity(t, ctx, col, mgr, "q014_preproject_aliases", q014PreProj, QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		Workers:        4,
		MaxMemoryBytes: 16 << 20,
	})
	radixTestHooks.Store(prevHooks)
	if !preProjRadix.Load() {
		t.Fatalf("expected PreProject-aliased q014 derived keys to execute on Radix GROUP BY")
	}

	// Additional derived arithmetic shapes: DIV(RemoteIP, 256), (RemoteIP + 17) % 256,
	// flat-string FlatTime compound EXTRACT, and integer EventTimeUnix compound EXTRACT.
	extraPlans := []struct {
		name string
		plan QueryPlan
	}{
		{
			name: "div_and_unix_compound_extract",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "div_ip", Expr: Call("DIV", Field("RemoteIP"), Lit(Int64Value(256)))},
						{Name: "min_u", Expr: Bin(
							OpAdd,
							Bin(OpMul, Call("EXTRACT", Lit(StringValue("HOUR")), Field("EventTimeUnix")), Lit(Int64Value(60))),
							Call("EXTRACT", Lit(StringValue("MINUTE")), Field("EventTimeUnix")),
						)},
					},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
			},
		},
		{
			name: "offset_mod_and_flattime_compound_extract",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "mod_ip", Expr: Bin(OpMod, Bin(OpAdd, Field("RemoteIP"), Lit(Int64Value(17))), Lit(Int64Value(256)))},
						{Name: "min_f", Expr: Bin(
							OpAdd,
							Bin(OpMul, Call("EXTRACT", Lit(StringValue("HOUR")), Field("FlatTime")), Lit(Int64Value(60))),
							Call("EXTRACT", Lit(StringValue("MINUTE")), Field("FlatTime")),
						)},
					},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
			},
		},
		{
			name: "nullable_int64_subnet_and_single_key_compound_extract",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "nsub", Expr: Bin(OpSub, Field("NullableIP"), Bin(OpMod, Field("NullableIP"), Lit(Int64Value(256))))},
						{Name: "minute", Expr: minuteDictExpr},
					},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
			},
		},
		{
			name: "single_key_compound_extract_lut_flat_i64",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "minute", Expr: minuteDictExpr},
					},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
			},
		},
	}
	for _, ep := range extraPlans {
		var used atomic.Bool
		prev := radixTestHooks.Swap(&radixSpillTestHooks{
			onComplete: func(tel radixExecTelemetry) {
				if tel.usedRadix {
					used.Store(true)
				}
			},
		})
		runCB1B17Parity(t, ctx, col, mgr, ep.name, ep.plan, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        4,
			MaxMemoryBytes: 16 << 20,
		})
		radixTestHooks.Store(prev)
		if !used.Load() {
			t.Fatalf("%s: expected Radix GROUP BY execution", ep.name)
		}
	}

	// Guardrail: binary OpDiv (RemoteIP / 256) is floating-point KindFloat64 in query IR
	// and MUST NOT be compiled as truncating integer division.
	floatDivPlan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "fdiv", Expr: Bin(OpDiv, Field("RemoteIP"), Lit(Int64Value(256)))}},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
	}
	cpFloatDiv, err := Compile(col, mgr, floatDivPlan, QueryOptions{NullSemantics: NullSemanticsSQL})
	if err != nil {
		t.Fatalf("compile float div: %v", err)
	}
	if _, ok := cpFloatDiv.compileRadixGroupByPlan(); ok {
		t.Fatalf("floating-point OpDiv must not compile as an int64 Radix group key")
	}
	runCB1B17Parity(t, ctx, col, mgr, "float_opdiv_not_hijacked", floatDivPlan, QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		Workers:        2,
		MaxMemoryBytes: 16 << 20,
	})
}

// T2 (q065, q007, q022, q059): Per-part dict-range LUT in PairHash / Roaring / CB1B14 COUNT(DISTINCT).
func TestColumnarCB1B17_PairHashDictRange_Q065_Q007_Q022_Q059(t *testing.T) {
	ctx := context.Background()
	mgr, col, cleanup := buildCB1B17TestFixture(t, 6, 450)
	defer cleanup()

	dateRangeInc := And(
		Gte(Field("EventDate"), Lit(StringValue("2013-07-08"))),
		Lte(Field("EventDate"), Lit(StringValue("2013-07-22"))),
	)
	dateRangeExcReversed := And(
		Lt(Lit(StringValue("2013-07-08")), Field("EventDate")),
		Gt(Lit(StringValue("2013-07-22")), Field("EventDate")),
	)

	// 1. q065 / q059 shape: integer key(s) + COUNT(DISTINCT UserID) under date range -> PairHash L2 (and Roaring).
	q065Plan := QueryPlan{
		Filter: dateRangeInc,
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "cid", Expr: Field("CounterID")},
				{Name: "reg", Expr: Field("RegionID")},
			},
			Aggs: []AggSpec{
				{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
				{Name: "c", Op: AggCountStar},
			},
		},
	}

	// Verify default execution of q065 (single wide Int64 COUNT(DISTINCT UserID)) lands directly on PairHash L2.
	phBefore := pairHashL2ExecHits.Load()
	runCB1B17Parity(t, ctx, col, mgr, "q065_date_range_inclusive", q065Plan, QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		Workers:        4,
		MaxMemoryBytes: 32 << 20,
	})
	if pairHashL2ExecHits.Load() <= phBefore {
		t.Fatalf("expected default q065 date-range COUNT(DISTINCT) to execute on PairHash L2 fast path")
	}

	// 2. q022 shape: string key + COUNT(DISTINCT UserID) under exclusive reversed date range -> DictKeyPartitioned PairHash.
	q022Plan := QueryPlan{
		Filter: And(dateRangeExcReversed, Neq(Field("SearchPhrase"), Lit(StringValue("")))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "sp", Expr: Field("SearchPhrase")}},
			Aggs: []AggSpec{
				{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
				{Name: "c", Op: AggCountStar},
			},
		},
	}
	roaringCountDistinctForceDisable.Store(true)
	ddBefore := dictDistinctPartExecHits.Load()
	q022CP, err := Compile(col, mgr, q022Plan, QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		Workers:        4,
		MaxMemoryBytes: 32 << 20,
	})
	if err != nil {
		roaringCountDistinctForceDisable.Store(false)
		t.Fatalf("compile q022: %v", err)
	}
	q022Got, err := q022CP.Execute(ctx)
	roaringCountDistinctForceDisable.Store(false)
	if err != nil {
		t.Fatalf("exec q022: %v", err)
	}
	if dictDistinctPartExecHits.Load() <= ddBefore {
		t.Fatalf("expected q022 date-range string-key COUNT(DISTINCT) to execute on DictDistinctPart fast path")
	}
	q022Want := runCB1B17Parity(t, ctx, col, mgr, "q022_date_range_exclusive_reversed", q022Plan, QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		Workers:        4,
		MaxMemoryBytes: 32 << 20,
	})
	q022GotRows := slices.Clone(q022Got.Rows)
	q022WantRows := slices.Clone(q022Want.Rows)
	sortRowsDeterministicallyCB1B14(q022GotRows)
	sortRowsDeterministicallyCB1B14(q022WantRows)
	assertRoaringRowsEqual(t, "q022_dict_part_vs_ref", q022GotRows, q022WantRows)

	// 3. Same-column dict-range filter + GROUP BY EventDate COUNT(DISTINCT UserID) (exercises sameColDictFilter LUT).
	sameColPlan := QueryPlan{
		Filter: dateRangeInc,
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "ed", Expr: Field("EventDate")}},
			Aggs: []AggSpec{
				{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
				{Name: "c", Op: AggCountStar},
			},
		},
	}
	roaringCountDistinctForceDisable.Store(true)
	ddSameBefore := dictDistinctPartExecHits.Load()
	sameCP, err := Compile(col, mgr, sameColPlan, QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		Workers:        4,
		MaxMemoryBytes: 4 << 20,
	})
	if err != nil {
		roaringCountDistinctForceDisable.Store(false)
		t.Fatalf("compile sameCol: %v", err)
	}
	sameGot, err := sameCP.Execute(ctx)
	roaringCountDistinctForceDisable.Store(false)
	if err != nil {
		t.Fatalf("exec sameCol: %v", err)
	}
	if dictDistinctPartExecHits.Load() <= ddSameBefore {
		t.Fatalf("expected sameCol date-range COUNT(DISTINCT) to execute on DictDistinctPart")
	}
	sameWant := runCB1B17Parity(t, ctx, col, mgr, "same_col_date_range", sameColPlan, QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		Workers:        4,
		MaxMemoryBytes: 16 << 20,
	})
	sameGotRows := slices.Clone(sameGot.Rows)
	sameWantRows := slices.Clone(sameWant.Rows)
	sortRowsDeterministicallyCB1B14(sameGotRows)
	sortRowsDeterministicallyCB1B14(sameWantRows)
	assertRoaringRowsEqual(t, "same_col_dict_part_vs_ref", sameGotRows, sameWantRows)

	// 4. q007 utot multi-COUNT(DISTINCT) with date range under both ample RAM (Roaring) and tight 192 KiB spill (CB1B-14).
	q007MultiPlan := QueryPlan{
		Filter: dateRangeInc,
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "ed", Expr: Field("EventDate")}},
			Aggs: []AggSpec{
				{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
				{Name: "ip", Op: AggCountDistinct, Expr: Field("RemoteIP")},
				{Name: "c", Op: AggCountStar},
			},
		},
		OrderBy: []OrderBySpec{{Field: "ed", Desc: false}},
		Limit:   20,
	}
	roarBefore := roaringCountDistinctExecHits.Load()
	runCB1B17Parity(t, ctx, col, mgr, "q007_multi_distinct_date_range_roaring", q007MultiPlan, QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		Workers:        4,
		MaxMemoryBytes: 32 << 20,
	})
	if roaringCountDistinctExecHits.Load() <= roarBefore {
		t.Fatalf("expected ample-RAM q007 multi-COUNT(DISTINCT) date-range query to execute on Roaring fast path")
	}
	cb14Before := cb1b14PartExecHits.Load()
	q007HighCardSpill := QueryPlan{
		Filter: dateRangeInc,
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "ed", Expr: Field("EventDate")},
				{Name: "uid", Expr: Field("UserID")},
			},
			Aggs: []AggSpec{
				{Name: "ip", Op: AggCountDistinct, Expr: Field("RemoteIP")},
				{Name: "sp", Op: AggCountDistinct, Expr: Field("SearchPhrase")},
				{Name: "c", Op: AggCountStar},
			},
		},
		OrderBy: []OrderBySpec{
			{Field: "c", Desc: true},
			{Field: "ed", Desc: false},
			{Field: "uid", Desc: false},
		},
		Limit: 20,
	}
	runCB1B17Parity(t, ctx, col, mgr, "q007_multi_distinct_date_range_spill_64KiB", q007HighCardSpill, QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		Workers:        4,
		MaxMemoryBytes: 64 << 10,
	})
	if cb1b14PartExecHits.Load() <= cb14Before {
		t.Fatalf("expected tight-RAM multi-COUNT(DISTINCT) date-range query to spill via CB1B-14")
	}

	// 5. Negative / boundary guards:
	// (a) Int column compared against string literal must decline dict-range LUT cleanly.
	intVsStrPlan := QueryPlan{
		Filter: Gte(Field("CounterID"), Lit(StringValue("105"))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "reg", Expr: Field("RegionID")}},
			Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")}},
		},
	}
	cpIntStr, err := Compile(col, mgr, intVsStrPlan, QueryOptions{NullSemantics: NullSemanticsSQL})
	if err != nil {
		t.Fatalf("compile intVsStr: %v", err)
	}
	if cpIntStr.canEvalColumnarDictRangePreds(false) {
		t.Fatalf("expected integer column vs string literal range pred to decline canEvalColumnarDictRangePreds")
	}

	// (b) Flat (non-dictionary) string column declines PairHash requireDict=true, succeeds with exact parity, and enforces MaxScanDocs.
	flatRangePlan := QueryPlan{
		Filter: Gte(Field("FlatTime"), Lit(StringValue("2013-07-10 00:00:00"))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "cid", Expr: Field("CounterID")}},
			Aggs: []AggSpec{{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")}},
		},
	}
	cpFlat, err := Compile(col, mgr, flatRangePlan, QueryOptions{NullSemantics: NullSemanticsSQL})
	if err != nil {
		t.Fatalf("compile flatRange: %v", err)
	}
	if cpFlat.canEvalColumnarDictRangePreds(true) {
		t.Fatalf("expected flat-string column to decline requireDict=true PairHash dict-range gate")
	}
	runCB1B17Parity(t, ctx, col, mgr, "flat_string_range_distinct", flatRangePlan, QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		Workers:        4,
		MaxMemoryBytes: 16 << 20,
	})

	cpMaxScan, err := Compile(col, mgr, q065Plan, QueryOptions{
		NullSemantics: NullSemanticsSQL,
		Workers:       2,
		MaxScanDocs:   50,
	})
	if err != nil {
		t.Fatalf("compile maxScan: %v", err)
	}
	if _, err := cpMaxScan.Execute(ctx); !errors.Is(err, ErrScanLimitExceeded) {
		t.Fatalf("expected ErrScanLimitExceeded on q065 with MaxScanDocs=50, got %v", err)
	}
}

func BenchmarkColumnarCB1B17FastPaths(b *testing.B) {
	ctx := context.Background()
	mgr, col, cleanup := buildCB1B17TestFixture(b, 16, 5000) // 80,000 rows
	defer cleanup()

	q014SubnetExpr := Bin(OpSub, Field("RemoteIP"), Bin(OpMod, Field("RemoteIP"), Lit(Int64Value(256))))
	q014MinuteExpr := Bin(
		OpAdd,
		Bin(OpMul, Call("EXTRACT", Lit(StringValue("HOUR")), Field("EventTime")), Lit(Int64Value(60))),
		Call("EXTRACT", Lit(StringValue("MINUTE")), Field("EventTime")),
	)
	// Match sql/query_ready_dispatch's PreProject-lowered QueryPlan for ClickBench q014 per_min.
	q014Plan := QueryPlan{
		PreProject: []NamedExpr{
			{Name: "__g0", Expr: q014SubnetExpr},
			{Name: "__g1", Expr: q014MinuteExpr},
		},
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "net24", Expr: Field("__g0")},
				{Name: "minute_of_day", Expr: Field("__g1")},
			},
			Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
		},
	}

	q065Plan := QueryPlan{
		Filter: And(
			Gte(Field("EventDate"), Lit(StringValue("2013-07-05"))),
			Lte(Field("EventDate"), Lit(StringValue("2013-07-25"))),
		),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "cid", Expr: Field("CounterID")}},
			Aggs: []AggSpec{
				{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
				{Name: "c", Op: AggCountStar},
			},
		},
	}

	cases := []struct {
		name           string
		plan           QueryPlan
		disableRoaring bool
	}{
		{name: "Q014_PerMin_RadixDerivedKeys", plan: q014Plan, disableRoaring: false},
		{name: "Q065_DateRange_PairHashCountDistinct", plan: q065Plan, disableRoaring: true},
	}

	for _, bc := range cases {
		for _, fast := range []bool{true, false} {
			mode := "FastPath"
			if !fast {
				mode = "Fallback"
			}
			b.Run(bc.name+"_"+mode, func(b *testing.B) {
				cb1b17ForceDisable.Store(!fast)
				roaringCountDistinctForceDisable.Store(bc.disableRoaring)
				defer func() {
					cb1b17ForceDisable.Store(false)
					roaringCountDistinctForceDisable.Store(false)
				}()
				cp, err := Compile(col, mgr, bc.plan, QueryOptions{
					NullSemantics:  NullSemanticsSQL,
					Workers:        4,
					MaxMemoryBytes: 64 << 20,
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
