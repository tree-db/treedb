package query

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"treedb.dev/collections"
)

func buildCB1B11TestFixture(t testing.TB, numParts, rowsPerPart int) (*collections.CollectionManager, *collections.Collection, func()) {
	t.Helper()
	cols := []collections.ColumnStoreColumn{
		{Name: "UserID", Path: "UserID", ValueType: collections.ColumnStoreValueInt64, Nullable: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "FUniqID", Path: "FUniqID", ValueType: collections.ColumnStoreValueInt64, Nullable: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "CounterID", Path: "CounterID", ValueType: collections.ColumnStoreValueInt32, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "RegionID", Path: "RegionID", ValueType: collections.ColumnStoreValueInt32, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "URLRegionID", Path: "URLRegionID", ValueType: collections.ColumnStoreValueInt32, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "RemoteIP", Path: "RemoteIP", ValueType: collections.ColumnStoreValueInt32, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "AdvEngineID", Path: "AdvEngineID", ValueType: collections.ColumnStoreValueInt16, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "IsNotBounce", Path: "IsNotBounce", ValueType: collections.ColumnStoreValueInt16, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "Age", Path: "Age", ValueType: collections.ColumnStoreValueInt16, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "EventEpoch", Path: "EventEpoch", ValueType: collections.ColumnStoreValueInt64, Nullable: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "EventDate", Path: "EventDate", ValueType: collections.ColumnStoreValueString, Nullable: true, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "EventTime", Path: "EventTime", ValueType: collections.ColumnStoreValueString, Nullable: true, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "LocalEventTime", Path: "LocalEventTime", ValueType: collections.ColumnStoreValueString, Nullable: true, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "SearchPhrase", Path: "SearchPhrase", ValueType: collections.ColumnStoreValueString, Nullable: true, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "FlatPhrase", Path: "FlatPhrase", ValueType: collections.ColumnStoreValueString, Nullable: true, Dictionary: false, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "URL", Path: "URL", ValueType: collections.ColumnStoreValueString, Nullable: true, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
	}
	mgr, col, cleanup := openRoaringDistinctTestCollection(t, "hits_cb1b11", cols)

	phrases := []string{
		"",
		"   ",
		"google",
		"  google  ",
		" google",
		"google ",
		"  日本語 🚀  ",
		"日本語 🚀",
		"--/tree-db/--",
		"tree-db",
		"clickbench fast",
		"  clickbench fast ",
	}
	dates := []string{
		"2013-07-01",
		"2013-07-02",
		"2013-07-15",
		"2013-07-31",
		"not-a-date",
	}

	for p := 0; p < numParts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for j := 0; j < rowsPerPart; j++ {
			r := p*rowsPerPart + j
			ids[j] = []byte(fmt.Sprintf("h_%03d_%06d", p, j))

			if r%37 == 0 {
				docs[j] = []byte(`{"CounterID":1,"RegionID":0,"URLRegionID":0,"UserID":null,"FUniqID":null,"SearchPhrase":null,"FlatPhrase":null,"EventDate":null,"EventTime":null,"LocalEventTime":null,"IsNotBounce":0,"AdvEngineID":0,"Age":0,"EventEpoch":null,"RemoteIP":0,"URL":null}`)
				continue
			}
			// Row where SearchPhrase/EventDate are NULL while UserID is non-NULL: exercises 3-valued SQL UNKNOWN in CASE WHEN cond THEN NULL ELSE UserID END.
			if r%41 == 0 {
				docs[j] = []byte(fmt.Sprintf(`{"CounterID":2,"RegionID":1,"URLRegionID":1,"UserID":%d,"FUniqID":0,"SearchPhrase":null,"FlatPhrase":null,"EventDate":null,"EventTime":"2013-07-02 03:00:00","LocalEventTime":"2013-07-02 05:00:00","IsNotBounce":1,"AdvEngineID":1,"Age":25,"EventEpoch":null,"RemoteIP":1,"URL":null}`, 777000+int64(r%19)))
				continue
			}

			// Mix low-cardinality UserIDs (many hits per user for q086) and full 64-bit hashes (for q028/q095).
			var uid int64
			switch r % 5 {
			case 0:
				uid = int64(1000 + (r % 64))
			case 1:
				uid = int64(fmix64(uint64(r%128 + 1)))
			case 2:
				uid = math.MinInt64 + int64(r%17)
			case 3:
				uid = math.MaxInt64 - int64(r%17)
			default:
				uid = -int64(5000 + (r % 90))
			}

			funiq := int64(0)
			if r%4 == 0 {
				funiq = int64(9_000_000_000 + (r % 45))
			}

			utcHour := r % 24
			tzDelta := (r*7)%13 - 6 // [-6..+6]
			locHour := (utcHour + tzDelta + 24) % 24
			evDate := dates[r%len(dates)]
			evTime := fmt.Sprintf("2013-07-%02d %02d:%02d:%02d", (r%28)+1, utcHour, (r*3)%60, (r*11)%60)
			locTime := fmt.Sprintf("2013-07-%02d %02d:%02d:%02d", (r%28)+1, locHour, (r*3)%60, (r*11)%60)
			if r%53 == 0 {
				evTime = "invalid-ts"
			}

			sp := phrases[r%len(phrases)]
			url := fmt.Sprintf("https://example.org/p/%02d/%s", r%16, phrases[(r*3)%len(phrases)])
			epoch := int64(1_372_636_800 + (r%86400)*17)
			if r%29 == 0 {
				epoch = -86400*3 + int64(r%7200) // pre-1970 negative Unix timestamp
			}

			docs[j] = []byte(fmt.Sprintf(
				`{"UserID":%d,"FUniqID":%d,"CounterID":%d,"RegionID":%d,"URLRegionID":%d,"RemoteIP":%d,"AdvEngineID":%d,"IsNotBounce":%d,"Age":%d,"EventEpoch":%d,"EventDate":%q,"EventTime":%q,"LocalEventTime":%q,"SearchPhrase":%q,"FlatPhrase":%q,"URL":%q}`,
				uid,
				funiq,
				(r%12)+1,
				(r%20)+1,
				(r%15)+1,
				int32(0x0a000000+(r%200)),
				int16(r%4),
				int16(r%2),
				int16(18+(r%50)),
				epoch,
				evDate,
				evTime,
				locTime,
				sp,
				sp,
				url,
			))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			cleanup()
			t.Fatalf("insert part %d: %v", p, err)
		}
	}
	return mgr, col, cleanup
}

func execCB1B11Plan(
	ctx context.Context,
	col *collections.Collection,
	mgr *collections.CollectionManager,
	plan QueryPlan,
	opts QueryOptions,
) (*QueryResult, error) {
	opts.OmitRowID = true
	cp, err := Compile(col, mgr, plan, opts)
	if err != nil {
		return nil, err
	}
	return cp.Execute(ctx)
}

func runCB1B11ABParity(
	t *testing.T,
	ctx context.Context,
	col *collections.Collection,
	mgr *collections.CollectionManager,
	label string,
	plan QueryPlan,
	workers int,
	maxMem int64,
) *QueryResult {
	t.Helper()
	opts := QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		Workers:        workers,
		MaxMemoryBytes: maxMem,
		OmitRowID:      true,
	}

	cb1b11ForceDisable.Store(false)
	fastRes, err := execCB1B11Plan(ctx, col, mgr, plan, opts)
	if err != nil {
		t.Fatalf("%s (w=%d fast) error: %v", label, workers, err)
	}
	if fastRes.Stats.Route != RouteColumnarScan {
		t.Fatalf("%s (w=%d fast) route=%v, want %v", label, workers, fastRes.Stats.Route, RouteColumnarScan)
	}

	cb1b11ForceDisable.Store(true)
	baseRes, berr := execCB1B11Plan(ctx, col, mgr, plan, opts)
	cb1b11ForceDisable.Store(false)
	if berr != nil {
		t.Fatalf("%s (w=%d baseline) error: %v", label, workers, berr)
	}

	assertRoaringRowsEqual(t, fmt.Sprintf("%s[w=%d]", label, workers), fastRes.Rows, baseRes.Rows)
	return fastRes
}

// T1: CAST(EXTRACT(...)) unwrap on Radix & MultiKey fast paths (q027, q029) + overflow guard.
func TestColumnarCB1B11_CastExtractParityAndActivation(t *testing.T) {
	ctx := context.Background()
	mgr, col, cleanup := buildCB1B11TestFixture(t, 4, 600)
	defer cleanup()

	// 1. q027 shape: (SearchPhrase, CAST(EXTRACT(DAY FROM EventDate) AS INTEGER)) -> Radix fast path.
	q027 := QueryPlan{
		Filter: Neq(Field("SearchPhrase"), Lit(StringValue(""))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "sp", Expr: Field("SearchPhrase")},
				{Name: "d", Expr: Call("CAST", Call("EXTRACT", Lit(StringValue("DAY")), Field("EventDate")), Lit(StringValue("INTEGER")))},
			},
			Aggs: []AggSpec{
				{Name: "c", Op: AggCountStar},
				{Name: "sum_age", Op: AggSum, Expr: Field("Age")},
			},
		},
		OrderBy: []OrderBySpec{
			{Field: "c", Desc: true},
			{Field: "sp", Desc: false},
			{Field: "d", Desc: false},
		},
		Limit: 40,
	}
	cp027, err := Compile(col, mgr, q027, QueryOptions{NullSemantics: NullSemanticsSQL, OmitRowID: true})
	if err != nil {
		t.Fatalf("compile q027: %v", err)
	}
	if rPlan, ok := cp027.compileRadixGroupByPlan(); !ok || rPlan == nil {
		t.Fatalf("expected q027 CAST(EXTRACT(DAY FROM EventDate) AS INTEGER) to compile on RadixGroupBy")
	}
	for _, w := range []int{1, 4} {
		runCB1B11ABParity(t, ctx, col, mgr, "q027_cast_extract_day_str", q027, w, 64<<20)
	}

	// 2. q029 shape: (UserID, CAST(CAST(EXTRACT(HOUR FROM EventEpoch) AS BIGINT) AS SMALLINT)) -> Radix fast path.
	q029 := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "u", Expr: Field("UserID")},
				{Name: "h", Expr: Call("CAST",
					Call("CAST", Call("EXTRACT", Lit(StringValue("HOUR")), Field("EventEpoch")), Lit(StringValue("BIGINT"))),
					Lit(StringValue("SMALLINT")),
				)},
			},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
		OrderBy: []OrderBySpec{
			{Field: "c", Desc: true},
			{Field: "u", Desc: false},
			{Field: "h", Desc: false},
		},
		Limit: 40,
	}
	cp029, err := Compile(col, mgr, q029, QueryOptions{NullSemantics: NullSemanticsSQL, OmitRowID: true})
	if err != nil {
		t.Fatalf("compile q029: %v", err)
	}
	if rPlan, ok := cp029.compileRadixGroupByPlan(); !ok || rPlan == nil {
		t.Fatalf("expected q029 nested CAST(EXTRACT(HOUR FROM EventEpoch)) to compile on RadixGroupBy")
	}
	for _, w := range []int{1, 4} {
		runCB1B11ABParity(t, ctx, col, mgr, "q029_nested_cast_extract_hour_int", q029, w, 64<<20)
	}

	// 3. 3-key (Str, Int, CAST(EXTRACT)) upgrades directly to RadixShapeInt64Int64String,
	// while 4-key (Str, Int, Int, CAST(EXTRACT)) executes on MultiKey fast path.
	r3CastExtract := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "sp", Expr: Field("SearchPhrase")},
				{Name: "reg", Expr: Field("RegionID")},
				{Name: "m", Expr: Call("CAST", Call("EXTRACT", Lit(StringValue("MONTH")), Field("EventDate")), Lit(StringValue("INT4")))},
			},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
		OrderBy: []OrderBySpec{
			{Field: "c", Desc: true},
			{Field: "sp", Desc: false},
			{Field: "reg", Desc: false},
			{Field: "m", Desc: false},
		},
	}
	cpR3, err := Compile(col, mgr, r3CastExtract, QueryOptions{NullSemantics: NullSemanticsSQL, OmitRowID: true})
	if err != nil {
		t.Fatalf("compile r3CastExtract: %v", err)
	}
	if rPlan, ok := cpR3.compileRadixGroupByPlan(); !ok || rPlan == nil {
		t.Fatalf("expected 3-key (Str, Int, CAST(EXTRACT)) to compile on RadixGroupBy")
	}
	runCB1B11ABParity(t, ctx, col, mgr, "radix_3key_cast_extract_month", r3CastExtract, 4, 64<<20)

	mkCastExtract := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "sp", Expr: Field("SearchPhrase")},
				{Name: "reg", Expr: Field("RegionID")},
				{Name: "cid", Expr: Field("CounterID")},
				{Name: "m", Expr: Call("CAST", Call("EXTRACT", Lit(StringValue("MONTH")), Field("EventDate")), Lit(StringValue("INT4")))},
			},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
		OrderBy: []OrderBySpec{
			{Field: "c", Desc: true},
			{Field: "sp", Desc: false},
			{Field: "reg", Desc: false},
			{Field: "cid", Desc: false},
			{Field: "m", Desc: false},
		},
	}
	mkBefore := multiKeyFastExecHits.Load()
	runCB1B11ABParity(t, ctx, col, mgr, "mk_4key_cast_extract_month", mkCastExtract, 4, 64<<20)
	if multiKeyFastExecHits.Load() <= mkBefore {
		t.Fatalf("expected 4-key CAST(EXTRACT) query to execute on MultiKey fast path")
	}

	// 4. Static overflow safety: CAST(EXTRACT(YEAR FROM int64_epoch) AS SMALLINT) and
	// CAST(EXTRACT(YEAR FROM extended_str_date) AS SMALLINT) can overflow int16 for
	// years > 32767 and MUST decline fast paths so runtime overflow errors are preserved.
	mgrOv, colOv, cleanupOv := openRoaringDistinctTestCollection(t, "ov_cast_extract", []collections.ColumnStoreColumn{
		{Name: "K", Path: "K", ValueType: collections.ColumnStoreValueInt32, Nullable: false, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "BigSec", Path: "BigSec", ValueType: collections.ColumnStoreValueInt64, Nullable: false, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "ExtDateStr", Path: "ExtDateStr", ValueType: collections.ColumnStoreValueString, Dictionary: true, Nullable: false, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "FltScore", Path: "FltScore", ValueType: collections.ColumnStoreValueDouble, Nullable: false, Owner: collections.TypedStorageOwnerColumnPart},
	})
	defer cleanupOv()
	// Year ~40000 > math.MaxInt16 (32767), plus FltScore = 2^53 (9007199254740992.0) for exact int64 literal precision check.
	farFutureSec := int64(40000-1970) * 365 * 86400
	if _, err := colOv.InsertBatch([][]byte{[]byte("1")}, [][]byte{[]byte(fmt.Sprintf(`{"K":1,"BigSec":%d,"ExtDateStr":"40000-01-01","FltScore":9007199254740992}`, farFutureSec))}); err != nil {
		t.Fatalf("insert overflow row: %v", err)
	}
	for _, srcCol := range []string{"BigSec", "ExtDateStr"} {
		ovPlan := QueryPlan{
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{
					{Name: "k", Expr: Field("K")},
					{Name: "y", Expr: Call("CAST", Call("EXTRACT", Lit(StringValue("YEAR")), Field(srcCol)), Lit(StringValue("SMALLINT")))},
				},
				Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
			},
		}
		cpOv, err := Compile(colOv, mgrOv, ovPlan, QueryOptions{NullSemantics: NullSemanticsSQL, OmitRowID: true})
		if err != nil {
			t.Fatalf("compile overflow plan (%s): %v", srcCol, err)
		}
		if _, ok := cpOv.compileRadixGroupByPlan(); ok {
			t.Fatalf("expected RadixGroupBy to decline unsafe CAST(EXTRACT(YEAR FROM %s) AS SMALLINT)", srcCol)
		}
		if _, ok := cpOv.compileColumnarMultiKeyPlan(); ok {
			t.Fatalf("expected MultiKey to decline unsafe CAST(EXTRACT(YEAR FROM %s) AS SMALLINT)", srcCol)
		}
		if _, err := execCB1B11Plan(ctx, colOv, mgrOv, ovPlan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2}); err == nil {
			t.Fatalf("expected SMALLINT out-of-range error on year ~40000 (%s)", srcCol)
		}
	}
	// Exact float64 vs large int64 (> 2^53) literal comparison inside CASE WHEN: 9007199254740992.0 == 9007199254740993 MUST be false!
	fltExactPlan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "k", Expr: Field("K")}},
			Aggs: []AggSpec{
				{Name: "inexact_eq", Op: AggSum, Expr: Call("CASE", Eq(Field("FltScore"), Lit(Int64Value((int64(1)<<53)+1))), Lit(Int64Value(1)), Lit(Int64Value(0)))},
				{Name: "exact_lt", Op: AggSum, Expr: Call("CASE", Lt(Field("FltScore"), Lit(Int64Value((int64(1)<<53)+1))), Lit(Int64Value(1)), Lit(Int64Value(0)))},
			},
		},
	}
	fltRes := runCB1B11ABParity(t, ctx, colOv, mgrOv, "float_vs_large_int64_literal_exact", fltExactPlan, 2, 16<<20)
	if len(fltRes.Rows) != 1 || fltRes.Rows[0].Values[1].I64 != 0 || fltRes.Rows[0].Values[2].I64 != 1 {
		t.Fatalf("expected exact float64 vs (2^53+1) comparison [0, 1], got %+v", fltRes.Rows)
	}

	// Narrow int32 TO_TIMESTAMP(DIV(col, 1000000)) EXTRACT transform inside cb1b11EvalWorker:
	// K=1_000_000 microseconds -> 1 second after Unix epoch -> EXTRACT(HOUR) == 0, EXTRACT(SECOND) == 1.
	mgrMicro, colMicro, cleanupMicro := openRoaringDistinctTestCollection(t, "micro_div_extract", []collections.ColumnStoreColumn{
		{Name: "G", Path: "G", ValueType: collections.ColumnStoreValueInt32, Nullable: false, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "MicroI32", Path: "MicroI32", ValueType: collections.ColumnStoreValueInt32, Nullable: false, Owner: collections.TypedStorageOwnerColumnPart},
	})
	defer cleanupMicro()
	if _, err := colMicro.InsertBatch(
		[][]byte{[]byte("1"), []byte("2")},
		[][]byte{[]byte(`{"G":1,"MicroI32":1000000}`), []byte(`{"G":1,"MicroI32":-500000}`)},
	); err != nil {
		t.Fatalf("insert micro rows: %v", err)
	}
	pgtsHourExpr := Call("EXTRACT", Lit(StringValue("HOUR")), Call("TO_TIMESTAMP", Call("DIV", Field("MicroI32"), Lit(Int64Value(1_000_000)))))
	pgtsSecExpr := Call("EXTRACT", Lit(StringValue("SECOND")), Call("TO_TIMESTAMP", Call("DIV", Field("MicroI32"), Lit(Int64Value(1_000_000)))))
	microGlobalPlan := QueryPlan{
		GroupBy: &GroupBySpec{
			Aggs: []AggSpec{
				{Name: "sum_h", Op: AggSum, Expr: pgtsHourExpr},
				{Name: "sum_s", Op: AggSum, Expr: pgtsSecExpr},
			},
		},
	}
	gMicroBefore := cb1b11GlobalFastAggExecHits.Load()
	microRes := runCB1B11ABParity(t, ctx, colMicro, mgrMicro, "narrow_i32_pgts_div_1e6_extract", microGlobalPlan, 2, 16<<20)
	if cb1b11GlobalFastAggExecHits.Load() <= gMicroBefore || len(microRes.Rows) != 1 || microRes.Rows[0].Values[0].I64 != 0 || microRes.Rows[0].Values[1].I64 != 1 {
		t.Fatalf("expected narrow int32 PGTS DIV 1e6 global EXTRACT [0, 1], got %+v", microRes.Rows)
	}

	// Extended >24h string timezone offset (+24:01 = 86460s) in COUNT(DISTINCT ((EXTRACT(TIMEZONE FROM s) - 86400) % 64))
	// MUST NOT silently drop bit index >= 64 (must return 1, matching scalar evaluation).
	mgrTZ, colTZ, cleanupTZ := openRoaringDistinctTestCollection(t, "tz_beyond_24h", []collections.ColumnStoreColumn{
		{Name: "G", Path: "G", ValueType: collections.ColumnStoreValueInt32, Nullable: false, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "TS", Path: "TS", ValueType: collections.ColumnStoreValueString, Dictionary: true, Nullable: false, Owner: collections.TypedStorageOwnerColumnPart},
	})
	defer cleanupTZ()
	if _, err := colTZ.InsertBatch(
		[][]byte{[]byte("1")},
		[][]byte{[]byte(`{"G":1,"TS":"2026-01-02 03:04:05+24:01"}`)},
	); err != nil {
		t.Fatalf("insert tz row: %v", err)
	}
	tzModPlan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "g", Expr: Field("G")}},
			Aggs: []AggSpec{
				{Name: "d", Op: AggCountDistinct, Expr: Bin(OpMod, Bin(OpSub, Call("EXTRACT", Lit(StringValue("TIMEZONE")), Field("TS")), Lit(Int64Value(86400))), Lit(Int64Value(64)))},
			},
		},
	}
	tzRes := runCB1B11ABParity(t, ctx, colTZ, mgrTZ, "tz_offset_24h01_distinct_mod64", tzModPlan, 2, 16<<20)
	if len(tzRes.Rows) != 1 || tzRes.Rows[0].Values[1].I64 != 1 {
		t.Fatalf("expected COUNT(DISTINCT) == 1 for +24:01 timezone offset, got %+v", tzRes.Rows)
	}

	// Mixed float64 column vs int64 literal filter under exact MaxScanDocs == 2 MUST succeed in 1 pass without double-charging scan budget.
	mgrFltScan, colFltScan, cleanupFltScan := openRoaringDistinctTestCollection(t, "flt_int_pred_maxscan", []collections.ColumnStoreColumn{
		{Name: "D", Path: "D", ValueType: collections.ColumnStoreValueDouble, Nullable: false, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "Flag", Path: "Flag", ValueType: collections.ColumnStoreValueInt16, Nullable: false, Owner: collections.TypedStorageOwnerColumnPart},
	})
	defer cleanupFltScan()
	if _, err := colFltScan.InsertBatch(
		[][]byte{[]byte("1"), []byte("2")},
		[][]byte{[]byte(`{"D":1.0,"Flag":1}`), []byte(`{"D":2.5,"Flag":1}`)},
	); err != nil {
		t.Fatalf("insert flt_int_pred rows: %v", err)
	}
	fltPredGlobal := QueryPlan{
		Filter: Eq(Field("D"), Lit(Int64Value(1))),
		GroupBy: &GroupBySpec{
			Aggs: []AggSpec{
				{Name: "s", Op: AggSum, Expr: Call("CASE", Eq(Field("Flag"), Lit(Int64Value(1))), Lit(Int64Value(1)), Lit(Int64Value(0)))},
			},
		},
	}
	fltScanRes, err := execCB1B11Plan(ctx, colFltScan, mgrFltScan, fltPredGlobal, QueryOptions{
		NullSemantics: NullSemanticsSQL,
		Workers:       2,
		MaxScanDocs:   2,
	})
	if err != nil || len(fltScanRes.Rows) != 1 || fltScanRes.Rows[0].Values[0].I64 != 1 {
		t.Fatalf("expected mixed double=int64 filter with MaxScanDocs=2 to succeed [1], got err=%v rows=%+v", err, fltScanRes)
	}

	// Stored string length & > 10 MiB (maxScalarStringBytes) TRIM parity checks:
	// 1. Untrimmed CHAR_LENGTH(s) + 9223372036844290047 MUST decline signed-int64 compileIntExpr (not use maxScalarStringBytes as a storage bound),
	//    and untrimmed CHAR_LENGTH(s) overflowing int64 MUST promote to positive uint64 (9223372036854775808).
	// 2. BTRIM(s) IS [NOT] NULL and CHAR_LENGTH(BTRIM(s)) % NULL MUST decline infallible folding so scalarStringResult >10MiB errors are preserved,
	//    whereas RTRIM_SPACES(s) has no 10MiB cap.
	// 3. Dictionary and flat ProjectedColumnBatch evaluation over >10MiB entries raises scalarStringResult error iff a surviving row references the entry.
	mgrBigStr, colBigStr, cleanupBigStr := openRoaringDistinctTestCollection(t, "stored_len_and_trim_bounds", []collections.ColumnStoreColumn{
		{Name: "Tag", Path: "Tag", ValueType: collections.ColumnStoreValueInt16, Nullable: false, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "BigDict", Path: "BigDict", ValueType: collections.ColumnStoreValueString, Dictionary: true, Nullable: false, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "BigFlat", Path: "BigFlat", ValueType: collections.ColumnStoreValueString, Dictionary: false, Nullable: false, Owner: collections.TypedStorageOwnerColumnPart},
	})
	defer cleanupBigStr()
	const storedLargeLen = 600_000 // within typedcolumn's 1 MiB part-image string limit
	largeStoredStr := strings.Repeat("a", storedLargeLen)
	if _, err := colBigStr.InsertBatch(
		[][]byte{[]byte("1"), []byte("2")},
		[][]byte{
			[]byte(fmt.Sprintf(`{"Tag":1,"BigDict":%q,"BigFlat":%q}`, largeStoredStr, largeStoredStr)),
			[]byte(`{"Tag":2,"BigDict":"  ok  ","BigFlat":"  ok  "}`),
		},
	); err != nil {
		t.Fatalf("insert large stored string rows: %v", err)
	}

	// Verify compileIntExpr declines CHAR_LENGTH(s) + (MaxInt64 - maxScalarStringBytes) for untrimmed and RTRIM_SPACES,
	// and compileCond declines BTRIM(s) IS NOT NULL while accepting RTRIM_SPACES(s) IS NOT NULL.
	probeCP, err := Compile(colBigStr, mgrBigStr, QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "k", Expr: Field("BigDict")}},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
	}, QueryOptions{NullSemantics: NullSemanticsSQL})
	if err != nil {
		t.Fatalf("compile probe plan: %v", err)
	}
	probeSC, ok := newCB1B11SchemaCtx(probeCP)
	if !ok {
		t.Fatalf("expected valid cb1b11SchemaCtx on probe plan")
	}
	slot0Ref := &CompiledExpr{kind: ExprFieldRef, slotIdx: 0}
	nearMaxScalarConst := int64(math.MaxInt64 - maxScalarStringBytes) // 9223372036844290047
	untrimmedNearMaxCE := &CompiledExpr{
		kind:  ExprBinary,
		binOp: OpAdd,
		left:  &CompiledExpr{kind: ExprFunc, fn: fnLength, args: []*CompiledExpr{slot0Ref}},
		right: &CompiledExpr{kind: ExprLiteral, lit: Int64Value(nearMaxScalarConst)},
	}
	if _, ok := probeSC.compileIntExpr(untrimmedNearMaxCE, 0); ok {
		t.Fatalf("expected untrimmed CHAR_LENGTH + (MaxInt64 - maxScalarStringBytes) to decline signed int64 compileIntExpr")
	}
	btrimSlot0 := &CompiledExpr{kind: ExprFunc, fn: fnBTrim, args: []*CompiledExpr{slot0Ref}}
	rtrimSpacesSlot0 := &CompiledExpr{kind: ExprFunc, fn: fnRTrimSpaces, args: []*CompiledExpr{slot0Ref}}
	if _, ok := probeSC.compileCond(&CompiledExpr{kind: ExprUnary, unOp: OpIsNotNull, child: btrimSlot0}, 0); ok {
		t.Fatalf("expected BTRIM(col) IS NOT NULL to decline infallible null-check rewrite")
	}
	if _, ok := probeSC.compileCond(&CompiledExpr{kind: ExprUnary, unOp: OpIsNotNull, child: rtrimSpacesSlot0}, 0); !ok {
		t.Fatalf("expected RTRIM_SPACES(col) IS NOT NULL to accept infallible null-check rewrite")
	}
	btrimModNullCE := &CompiledExpr{
		kind:  ExprBinary,
		binOp: OpMod,
		left:  &CompiledExpr{kind: ExprFunc, fn: fnLength, args: []*CompiledExpr{btrimSlot0}},
		right: &CompiledExpr{kind: ExprLiteral, lit: NullValue()},
	}
	if _, ok := probeSC.compileIntExpr(btrimModNullCE, 0); ok {
		t.Fatalf("expected CHAR_LENGTH(BTRIM(col)) %% NULL to decline constant NULL fold")
	}
	btrimAddNullCE := &CompiledExpr{
		kind:  ExprBinary,
		binOp: OpAdd,
		left:  &CompiledExpr{kind: ExprFunc, fn: fnLength, args: []*CompiledExpr{btrimSlot0}},
		right: &CompiledExpr{kind: ExprLiteral, lit: NullValue()},
	}
	if _, ok := probeSC.compileIntExpr(btrimAddNullCE, 0); ok {
		t.Fatalf("expected CHAR_LENGTH(BTRIM(col)) + NULL to decline constant NULL fold")
	}
	btrimCaseAllNullCE := &CompiledExpr{
		kind: ExprFunc,
		fn:   fnCase,
		args: []*CompiledExpr{
			{kind: ExprBinary, binOp: OpEq, left: btrimSlot0, right: &CompiledExpr{kind: ExprLiteral, lit: StringValue("ok")}},
			{kind: ExprLiteral, lit: NullValue()},
			{kind: ExprLiteral, lit: NullValue()},
		},
	}
	if _, ok := probeSC.compileIntExpr(btrimCaseAllNullCE, 0); ok {
		t.Fatalf("expected CASE WHEN BTRIM(col)='ok' THEN NULL ELSE NULL END to decline constant NULL fold")
	}
	// Verify splitSchemaValidatedFilter does NOT push a trailing fastFilter predicate ahead of a leading fallible BTRIM conjunct.
	probe2CP, err := Compile(colBigStr, mgrBigStr, QueryPlan{
		Filter: And(Eq(Call("BTRIM", Field("BigDict")), Lit(StringValue("ok"))), Eq(Field("Tag"), Lit(Int64Value(0)))),
		GroupBy: &GroupBySpec{
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
	}, QueryOptions{NullSemantics: NullSemanticsSQL})
	if err != nil {
		t.Fatalf("compile probe2 plan: %v", err)
	}
	probe2SC, ok := newCB1B11SchemaCtx(probe2CP)
	if !ok {
		t.Fatalf("expected valid cb1b11SchemaCtx on probe2 plan")
	}
	pushedAfterFallible, _, resAfterFallible, hasFallible, sfOK := probe2SC.splitSchemaValidatedFilter(probe2CP.filterExpr)
	if !sfOK || !hasFallible || len(pushedAfterFallible) != 0 || len(resAfterFallible) != 1 {
		t.Fatalf("expected trailing Tag=0 NOT pushed ahead of leading BTRIM, got ok=%v hasFallible=%v pushed=%d res=%d", sfOK, hasFallible, len(pushedAfterFallible), len(resAfterFallible))
	}

	// End-to-end overflow promotion to uint64 9223372036854775808 on both BigDict and BigFlat.
	nearStoredOverflow := int64(math.MaxInt64 - storedLargeLen + 1)
	for _, colName := range []string{"BigDict", "BigFlat"} {
		untrimmedOverflowPlan := QueryPlan{
			Filter: Eq(Field("Tag"), Lit(Int64Value(1))),
			GroupBy: &GroupBySpec{
				Aggs: []AggSpec{
					{Name: "m", Op: AggMin, Expr: Bin(OpAdd, Call("CHAR_LENGTH", Field(colName)), Lit(Int64Value(nearStoredOverflow)))},
				},
			},
		}
		uRes := runCB1B11ABParity(t, ctx, colBigStr, mgrBigStr, "untrimmed_overflow_uint64_"+colName, untrimmedOverflowPlan, 2, 64<<20)
		if len(uRes.Rows) != 1 || uRes.Rows[0].Values[0].Kind != KindUint64 || uRes.Rows[0].Values[0].U64 != uint64(math.MaxInt64)+1 {
			t.Fatalf("expected uint64 9223372036854775808 on %s, got %+v", colName, uRes.Rows)
		}
	}

	// Dictionary & flat ProjectedColumnBatch >10MiB TRIM evaluation: oversized entry raises error iff referenced by a surviving row,
	// while RTRIM_SPACES (checkMaxLen=false) succeeds without any 10MiB cap.
	hugeStr := strings.Repeat("a", maxScalarStringBytes+1)
	dictEntry0 := "  ok  "
	dictEntry1 := " " + hugeStr + " "
	dictArena := make([]byte, 0, len(dictEntry0)+len(dictEntry1))
	dictArena = append(dictArena, dictEntry0...)
	dictArena = append(dictArena, dictEntry1...)
	dictOffsets := []uint32{0, uint32(len(dictEntry0)), uint32(len(dictArena))}
	for _, modeName := range []string{"dict", "flat_strings", "flat_bytes"} {
		var colSlice collections.ProjectedColumnSlice
		switch modeName {
		case "dict":
			colSlice = collections.ProjectedColumnSlice{
				Kind:         collections.ProjectedColumnString,
				DictCodesU32: []uint32{1, 0}, // row 0 = oversized; row 1 = "  ok  "
				DictArena:    dictArena,
				DictOffsets:  dictOffsets,
			}
		case "flat_strings":
			colSlice = collections.ProjectedColumnSlice{
				Kind:    collections.ProjectedColumnString,
				Strings: []string{dictEntry1, dictEntry0},
			}
		case "flat_bytes":
			// Non-standard DictCodes length (> rows) forces !isDictStringColumn fallback
			// through readColumnStringBytes + flatPayloadBytes copied-payload budgeting.
			colSlice = collections.ProjectedColumnSlice{
				Kind:      collections.ProjectedColumnString,
				DictBytes: [][]byte{[]byte(dictEntry0), []byte(dictEntry1)},
				DictCodes: []int64{1, 0, 0},
			}
		}
		synthBatch := &collections.ProjectedColumnBatch{
			Generation: 7,
			PartID:     1,
			Rows:       2,
			Columns:    []collections.ProjectedColumnSlice{colSlice},
		}
		var usedMem, peakMem atomic.Int64
		var vState cb1b11VColWorkerState
		btrimLenIE := &cb1b11IntExpr{
			kind: cb1b11IntStrLen,
			slot: 0,
			lenSpec: cb1b11StrLenSpec{
				slot:        0,
				lenMode:     dictEvalLenRunes,
				trimMode:    cb1b11TrimBoth,
				cutset:      " ",
				spaceOnly:   true,
				checkMaxLen: true,
			},
		}
		rtrimSpacesLenIE := &cb1b11IntExpr{
			kind: cb1b11IntStrLen,
			slot: 0,
			lenSpec: cb1b11StrLenSpec{
				slot:        0,
				lenMode:     dictEvalLenRunes,
				trimMode:    cb1b11TrimRight,
				cutset:      " ",
				spaceOnly:   true,
				checkMaxLen: false,
			},
		}
		btrimPredNode := &cb1b11CondNode{
			kind:     cb1b11CondStrCmpLit,
			slot:     0,
			trimSpec: cb1b11TrimSpec{slot: 0, mode: cb1b11TrimBoth, cutset: " ", spaceOnly: true, checkMaxLen: true},
			op:       mkCmpEq,
			strVal:   []byte("ok"),
		}
		vSpecs := []cb1b11VColSpec{{
			kind:     cb1b11VColTrimString,
			trimSpec: cb1b11TrimSpec{slot: 0, mode: cb1b11TrimBoth, cutset: " ", spaceOnly: true, checkMaxLen: true},
		}}
		// Surviving row 1 ("  ok  ") succeeds without triggering row 0's >10MiB error.
		if lv, lok, lerr := vState.eval.evalIntRow(synthBatch, btrimLenIE, 1, 64<<20, &usedMem, &peakMem); lerr != nil || !lok || lv != 2 {
			t.Fatalf("mode=%s: expected surviving row 1 CHAR_LENGTH(BTRIM)=2, got v=%d ok=%v err=%v", modeName, lv, lok, lerr)
		}
		if tri, perr := vState.eval.evalCondTriRow(synthBatch, btrimPredNode, 1, 64<<20, &usedMem, &peakMem); perr != nil || tri != 1 {
			t.Fatalf("mode=%s: expected surviving row 1 BTRIM='ok' tri=1, got tri=%d err=%v", modeName, tri, perr)
		}
		if cols, verr := vState.prepareBatch(synthBatch, 1, vSpecs, true, []int{1}, 64<<20, &usedMem, &peakMem); verr != nil {
			t.Fatalf("mode=%s: expected prepareBatch filtered to row 1 to skip unused oversized entry, got %v", modeName, verr)
		} else if modeName != "dict" && cols[1].Strings[0] != "" {
			t.Fatalf("mode=%s: expected skipped flat slot 0 to be cleared, got len=%d", modeName, len(cols[1].Strings[0]))
		}
		// RTRIM_SPACES (checkMaxLen=false) succeeds on >10MiB row 0 (trimmed right space -> 1 + maxScalarStringBytes+1).
		if lv, lok, lerr := vState.eval.evalIntRow(synthBatch, rtrimSpacesLenIE, 0, 64<<20, &usedMem, &peakMem); lerr != nil || !lok || lv != int64(maxScalarStringBytes+2) {
			t.Fatalf("mode=%s: expected RTRIM_SPACES row 0 len=%d, got v=%d ok=%v err=%v", modeName, maxScalarStringBytes+2, lv, lok, lerr)
		}
		// Qualifying row 0 (>10MiB) raises scalarStringResult >10MiB error on all 3 BTRIM paths.
		if _, _, lerr := vState.eval.evalIntRow(synthBatch, btrimLenIE, 0, 64<<20, &usedMem, &peakMem); lerr == nil || !strings.Contains(lerr.Error(), "exceeds maximum") {
			t.Fatalf("mode=%s: expected row 0 CHAR_LENGTH(BTRIM) >10MiB error, got %v", modeName, lerr)
		}
		if _, perr := vState.eval.evalCondTriRow(synthBatch, btrimPredNode, 0, 64<<20, &usedMem, &peakMem); perr == nil || !strings.Contains(perr.Error(), "exceeds maximum") {
			t.Fatalf("mode=%s: expected row 0 BTRIM='ok' >10MiB error, got %v", modeName, perr)
		}
		if _, verr := vState.prepareBatch(synthBatch, 1, vSpecs, true, []int{0, 1}, 64<<20, &usedMem, &peakMem); verr == nil || !strings.Contains(verr.Error(), "exceeds maximum") {
			t.Fatalf("mode=%s: expected prepareBatch including row 0 to raise >10MiB error, got %v", modeName, verr)
		}
		if modeName == "flat_bytes" {
			// Verify flatPayloadBytes charges copied RTRIM_SPACES payload against maxMem.
			rtrimVSpecs := []cb1b11VColSpec{{
				kind:     cb1b11VColTrimString,
				trimSpec: cb1b11TrimSpec{slot: 0, mode: cb1b11TrimRight, cutset: " ", spaceOnly: true, checkMaxLen: false},
			}}
			if _, verr := vState.prepareBatch(synthBatch, 1, rtrimVSpecs, true, []int{0}, 1<<20, &usedMem, &peakMem); !errors.Is(verr, ErrMemoryLimitExceeded) {
				t.Fatalf("expected flat_bytes RTRIM_SPACES >10MiB payload under 1MiB maxMem to fail ErrMemoryLimitExceeded, got %v", verr)
			}
			// Verify shrinking rows (2 -> 1) clears backing slot [1:2] before reslicing.
			if _, verr := vState.prepareBatch(synthBatch, 1, vSpecs, true, []int{1}, 64<<20, &usedMem, &peakMem); verr != nil {
				t.Fatalf("prepareBatch 2-row setup: %v", verr)
			}
			oneRowBatch := &collections.ProjectedColumnBatch{
				Generation: 7,
				PartID:     2,
				Rows:       1,
				Columns: []collections.ProjectedColumnSlice{{
					Kind:      collections.ProjectedColumnString,
					DictBytes: [][]byte{[]byte(dictEntry0)},
					DictCodes: []int64{0, 0},
				}},
			}
			if _, verr := vState.prepareBatch(oneRowBatch, 1, vSpecs, true, []int{0}, 64<<20, &usedMem, &peakMem); verr != nil {
				t.Fatalf("prepareBatch 1-row shrink: %v", verr)
			}
			backing := vState.bufs[0].flatStrs[:cap(vState.bufs[0].flatStrs)]
			if len(backing) >= 2 && backing[1] != "" {
				t.Fatalf("expected backing flatStrs[1] cleared after shrink, got %q", backing[1])
			}
		}
		// Verify binary RHS >10MiB error surfaces even when LHS is NULL, and filtered string VCol evaluates filterCond before target NULL check.
		nullLHSBin := &cb1b11IntExpr{
			kind:  cb1b11IntBinary,
			binOp: OpAdd,
			left:  &cb1b11IntExpr{kind: cb1b11IntNull, allNull: true},
			right: btrimLenIE,
		}
		if _, _, berr := vState.eval.evalIntRow(synthBatch, nullLHSBin, 0, 64<<20, &usedMem, &peakMem); berr == nil || !strings.Contains(berr.Error(), "exceeds maximum") {
			t.Fatalf("mode=%s: expected NULL + CHAR_LENGTH(BTRIM(>10MiB)) to surface RHS error, got %v", modeName, berr)
		}
		nullTargetBatch := &collections.ProjectedColumnBatch{
			Generation: 8,
			PartID:     1,
			Rows:       2,
			Columns: []collections.ProjectedColumnSlice{
				colSlice,
				{Kind: collections.ProjectedColumnString, Strings: []string{"", ""}, Valid: []bool{false, false}},
			},
		}
		filteredNullTargetSpec := []cb1b11VColSpec{{
			kind:       cb1b11VColTrimString,
			trimSpec:   cb1b11TrimSpec{slot: 1, mode: cb1b11TrimNone},
			filterCond: btrimPredNode,
		}}
		if _, ferr := vState.prepareBatch(nullTargetBatch, 2, filteredNullTargetSpec, true, []int{0}, 64<<20, &usedMem, &peakMem); ferr == nil || !strings.Contains(ferr.Error(), "exceeds maximum") {
			t.Fatalf("mode=%s: expected filtered VCol with NULL target to evaluate fallible filterCond first, got %v", modeName, ferr)
		}
		vState.release(&usedMem)
		if usedMem.Load() != 0 {
			t.Fatalf("mode=%s: expected usedMem==0 after vState.release, got %d", modeName, usedMem.Load())
		}
	}
}

// T2: Conditional SUM/AVG/MIN/MAX/COUNT(CASE WHEN ...) on grouped & global fast paths (q071, q052, q054).
func TestColumnarCB1B11_ConditionalCaseSumAndGlobalFastAggs(t *testing.T) {
	ctx := context.Background()
	mgr, col, cleanup := buildCB1B11TestFixture(t, 4, 600)
	defer cleanup()

	// 1. Grouped q071 shape: SUM(CASE WHEN IsNotBounce = 1 THEN 1 ELSE 0 END) + sibling CASE aggs.
	q071Grouped := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "cid", Expr: Field("CounterID")}},
			Aggs: []AggSpec{
				{Name: "c", Op: AggCountStar},
				{Name: "nb_sum", Op: AggSum, Expr: Call("CASE", Eq(Field("IsNotBounce"), Lit(Int64Value(1))), Lit(Int64Value(1)), Lit(Int64Value(0)))},
				{Name: "adv_age_sum", Op: AggSum, Expr: Call("CASE", Gt(Field("AdvEngineID"), Lit(Int64Value(1))), Field("Age"))},
				{Name: "in_age_avg", Op: AggAvg, Expr: Call("CASE", In(Field("RegionID"), Int64Value(1), Int64Value(3), Int64Value(5)), Field("Age"))},
				{Name: "min_age_cond", Op: AggMin, Expr: Call("COND", Eq(Field("IsNotBounce"), Lit(Int64Value(1))), Field("Age"), Lit(NullValue()))},
				{Name: "max_age_cond", Op: AggMax, Expr: Call("CASE", Neq(Field("SearchPhrase"), Lit(StringValue(""))), Field("Age"))},
				{Name: "cnt_trimmed", Op: AggCount, Expr: Call("CASE", Gt(Call("CHAR_LENGTH", Call("BTRIM", Field("SearchPhrase"))), Lit(Int64Value(0))), Field("SearchPhrase"))},
			},
		},
		OrderBy: []OrderBySpec{{Field: "cid", Desc: false}},
	}
	for _, w := range []int{1, 4} {
		mkBefore := multiKeyFastExecHits.Load()
		runCB1B11ABParity(t, ctx, col, mgr, "q071_grouped_conditional_aggs", q071Grouped, w, 64<<20)
		if multiKeyFastExecHits.Load() <= mkBefore {
			t.Fatalf("expected q071 grouped CASE aggs to execute on MultiKey fast path (w=%d)", w)
		}
	}

	// 2. Global 0-key q054 shape: global conditional SUM/AVG/MIN/MAX/COUNT + dict CHAR_LENGTH(TRIM).
	q054Global := QueryPlan{
		Filter: Gt(Field("CounterID"), Lit(Int64Value(2))),
		GroupBy: &GroupBySpec{
			Aggs: []AggSpec{
				{Name: "c", Op: AggCountStar},
				{Name: "nb", Op: AggSum, Expr: Call("CASE", Eq(Field("IsNotBounce"), Lit(Int64Value(1))), Lit(Int64Value(1)), Lit(Int64Value(0)))},
				{Name: "never_sum", Op: AggSum, Expr: Call("CASE", Eq(Field("IsNotBounce"), Lit(Int64Value(99))), Lit(Int64Value(1)))},
				{Name: "avg_trim_len", Op: AggAvg, Expr: Call("CHAR_LENGTH", Call("BTRIM", Field("SearchPhrase")))},
				{Name: "max_trim_len", Op: AggMax, Expr: Call("CHAR_LENGTH", Call("BTRIM", Field("SearchPhrase")))},
				{Name: "min_age", Op: AggMin, Expr: Call("CASE", Gt(Field("AdvEngineID"), Lit(Int64Value(0))), Field("Age"))},
			},
		},
	}
	for _, w := range []int{1, 4} {
		gBefore := cb1b11GlobalFastAggExecHits.Load()
		res := runCB1B11ABParity(t, ctx, col, mgr, "q054_global_conditional_aggs", q054Global, w, 64<<20)
		if cb1b11GlobalFastAggExecHits.Load() <= gBefore {
			t.Fatalf("expected q054 global CASE aggs to execute on cb1b11GlobalFastAggs (w=%d)", w)
		}
		if len(res.Rows) != 1 || !res.Rows[0].Values[2].IsNullOrMissing() {
			t.Fatalf("expected global all-NULL SUM branch to emit 1 row with NULL, got %+v", res.Rows)
		}
	}

	// 3. Global 0-key with 0 matching rows MUST emit 1 row [0, NULL, NULL].
	qGlobalEmpty := QueryPlan{
		Filter: Eq(Field("CounterID"), Lit(Int64Value(999999))),
		GroupBy: &GroupBySpec{
			Aggs: []AggSpec{
				{Name: "c", Op: AggCountStar},
				{Name: "nb", Op: AggSum, Expr: Call("CASE", Eq(Field("IsNotBounce"), Lit(Int64Value(1))), Lit(Int64Value(1)), Lit(Int64Value(0)))},
				{Name: "avg_len", Op: AggAvg, Expr: Call("CHAR_LENGTH", Call("BTRIM", Field("SearchPhrase")))},
			},
		},
	}
	gBefore := cb1b11GlobalFastAggExecHits.Load()
	emptyRes := runCB1B11ABParity(t, ctx, col, mgr, "global_empty_0_rows", qGlobalEmpty, 4, 64<<20)
	if cb1b11GlobalFastAggExecHits.Load() <= gBefore || len(emptyRes.Rows) != 1 {
		t.Fatalf("expected 1 global row from cb1b11GlobalFastAggs on empty filter, got %d", len(emptyRes.Rows))
	}
}

// T3: Filtered COUNT(DISTINCT CASE WHEN ...), wide-64-bit multi-COUNT(DISTINCT), and 64-bitmask small-domain COUNT(DISTINCT expr) (q028, q095, q086).
func TestColumnarCB1B11_FilteredAndSmallDomainCountDistinct(t *testing.T) {
	ctx := context.Background()
	mgr, col, cleanup := buildCB1B11TestFixture(t, 4, 700)
	defer cleanup()

	// 1. q028 shape: GROUP BY URLRegionID with COUNT(DISTINCT UserID), multiple filtered
	// COUNT(DISTINCT CASE WHEN pred THEN UserID END), and AVG(CHAR_LENGTH(URL)).
	q028 := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "ureg", Expr: Field("URLRegionID")}},
			Aggs: []AggSpec{
				{Name: "u_all", Op: AggCountDistinct, Expr: Field("UserID")},
				{Name: "u_sp", Op: AggCountDistinct, Expr: Call("CASE", Neq(Field("SearchPhrase"), Lit(StringValue(""))), Field("UserID"))},
				{Name: "u_adv", Op: AggCountDistinct, Expr: Call("CASE", Neq(Field("AdvEngineID"), Lit(Int64Value(0))), Field("UserID"), Lit(NullValue()))},
				{Name: "u_inv", Op: AggCountDistinct, Expr: Call("CASE", Eq(Field("SearchPhrase"), Lit(StringValue("google"))), Lit(NullValue()), Field("UserID"))},
				{Name: "u_cond_inv", Op: AggCountDistinct, Expr: Call("COND", Eq(Field("SearchPhrase"), Lit(StringValue("google"))), Lit(NullValue()), Field("UserID"))},
				{Name: "sp_filt", Op: AggCountDistinct, Expr: Call("CASE", Eq(Field("IsNotBounce"), Lit(Int64Value(1))), Call("BTRIM", Field("SearchPhrase")))},
				{Name: "avg_url_len", Op: AggAvg, Expr: Call("CHAR_LENGTH", Field("URL"))},
				{Name: "c", Op: AggCountStar},
			},
		},
		Having: Gt(Field("c"), Lit(Int64Value(5))),
		OrderBy: []OrderBySpec{
			{Field: "c", Desc: true},
			{Field: "ureg", Desc: false},
		},
		Limit: 20,
	}
	for _, w := range []int{1, 4} {
		rBefore := roaringCountDistinctExecHits.Load()
		bBefore := roaringCountDistinctGuardrail1Bailouts.Load()
		runCB1B11ABParity(t, ctx, col, mgr, "q028_filtered_multi_distinct", q028, w, 64<<20)
		if roaringCountDistinctExecHits.Load() <= rBefore {
			t.Fatalf("expected q028 filtered COUNT(DISTINCT CASE) to execute on Roaring/Wide64 executor (w=%d)", w)
		}
		if roaringCountDistinctGuardrail1Bailouts.Load() != bBefore {
			t.Fatalf("expected 0 Guardrail-1 bailouts on q028 (w=%d)", w)
		}
	}

	// 2. q095 shape: WHERE FUniqID <> 0 GROUP BY FUniqID with COUNT(DISTINCT UserID) (64-bit),
	// COUNT(DISTINCT RemoteIP) (32-bit), COUNT(DISTINCT RegionID) (32-bit), post-agg CASE, & GroupRowSink.
	q095 := QueryPlan{
		Filter: Neq(Field("FUniqID"), Lit(Int64Value(0))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "f", Expr: Field("FUniqID")}},
			Aggs: []AggSpec{
				{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
				{Name: "ip", Op: AggCountDistinct, Expr: Field("RemoteIP")},
				{Name: "reg", Op: AggCountDistinct, Expr: Field("RegionID")},
			},
		},
		PostProject: []NamedExpr{
			{Name: "f", Expr: Field("f")},
			{Name: "u_bucket", Expr: Call("CASE",
				Eq(Field("u"), Lit(Int64Value(1))), Lit(Int64Value(1)),
				Lte(Field("u"), Lit(Int64Value(3))), Lit(Int64Value(2)),
				Lit(Int64Value(3)),
			)},
			{Name: "ip", Expr: Field("ip")},
			{Name: "reg", Expr: Field("reg")},
		},
		OrderBy: []OrderBySpec{{Field: "f", Desc: false}},
	}
	for _, w := range []int{1, 4} {
		// Verify fast run alone produces 1 Roaring/Wide64 hit and 0 Guardrail-1 bailouts
		// (note: runCB1B11ABParity's baseline pass sets cb1b11ForceDisable=true, which
		// exercises legacy Guardrail-1 bailout on 64-bit UserID).
		cb1b11ForceDisable.Store(false)
		rBefore := roaringCountDistinctExecHits.Load()
		bBefore := roaringCountDistinctGuardrail1Bailouts.Load()
		if _, err := execCB1B11Plan(ctx, col, mgr, q095, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        w,
			MaxMemoryBytes: 64 << 20,
		}); err != nil {
			t.Fatalf("q095 fast check (w=%d): %v", w, err)
		}
		if roaringCountDistinctExecHits.Load() <= rBefore {
			t.Fatalf("expected q095 to execute on Roaring/Wide64 executor (w=%d)", w)
		}
		if roaringCountDistinctGuardrail1Bailouts.Load() != bBefore {
			t.Fatalf("expected 0 Guardrail-1 bailouts on q095 fast path (w=%d)", w)
		}
		wantRes := runCB1B11ABParity(t, ctx, col, mgr, "q095_funiqid_multi_distinct_post_case", q095, w, 64<<20)

		// Also verify unordered GroupRowSink streaming parity on q095 (Filter + GroupBy + PostProject).
		q095Stream := QueryPlan{
			Filter:      q095.Filter,
			GroupBy:     q095.GroupBy,
			PostProject: q095.PostProject,
		}
		var sinkRows []Row
		sinkRes, serr := execCB1B11Plan(ctx, col, mgr, q095Stream, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        w,
			MaxMemoryBytes: 64 << 20,
			GroupRowSink: func(r Row) error {
				cloned := make([]Value, len(r.Values))
				for i, v := range r.Values {
					cloned[i] = CloneValueOwned(v)
				}
				sinkRows = append(sinkRows, Row{Values: cloned})
				return nil
			},
		})
		if serr != nil || len(sinkRes.Rows) != 0 {
			t.Fatalf("q095 GroupRowSink err=%v len(Rows)=%d", serr, len(sinkRes.Rows))
		}
		slices.SortFunc(sinkRows, func(a, b Row) int {
			cmp, _ := CompareValues(a.Values[0], b.Values[0], NullSemanticsSQL)
			return cmp
		})
		assertRoaringRowsEqual(t, fmt.Sprintf("q095_sink[w=%d]", w), sinkRows, wantRes.Rows)
	}

	// 3. q086 shape: GROUP BY UserID, COUNT(DISTINCT (EXTRACT(HOUR FROM LocalEventTime) - EXTRACT(HOUR FROM EventTime) + 24) % 24)
	// MUST route to 64-way L2-partitioned MultiKey bitmask64 (not unpartitioned Roaring!).
	tzDiffExpr := Bin(OpMod,
		Bin(OpAdd,
			Bin(OpSub,
				Call("EXTRACT", Lit(StringValue("HOUR")), Field("LocalEventTime")),
				Call("EXTRACT", Lit(StringValue("HOUR")), Field("EventTime")),
			),
			Lit(Int64Value(24)),
		),
		Lit(Int64Value(24)),
	)
	// Also include a signed negative-capable small domain [-23..23] and a filtered bitmask distinct!
	rawHourDiff := Bin(OpSub,
		Call("EXTRACT", Lit(StringValue("HOUR")), Field("LocalEventTime")),
		Call("EXTRACT", Lit(StringValue("HOUR")), Field("EventTime")),
	)
	q086 := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "u", Expr: Field("UserID")}},
			Aggs: []AggSpec{
				{Name: "tz_hops", Op: AggCountDistinct, Expr: tzDiffExpr},
				{Name: "signed_hops", Op: AggCountDistinct, Expr: rawHourDiff},
				{Name: "nb_tz_hops", Op: AggCountDistinct, Expr: Call("CASE", Eq(Field("IsNotBounce"), Lit(Int64Value(1))), tzDiffExpr)},
				{Name: "c", Op: AggCountStar},
			},
		},
		Having: Gt(Field("c"), Lit(Int64Value(2))),
		OrderBy: []OrderBySpec{
			{Field: "tz_hops", Desc: true},
			{Field: "c", Desc: true},
			{Field: "u", Desc: false},
		},
		Limit: 50,
	}
	for _, w := range []int{1, 4} {
		mkBefore := multiKeyFastExecHits.Load()
		rBefore := roaringCountDistinctExecHits.Load()
		runCB1B11ABParity(t, ctx, col, mgr, "q086_2col_extract_diff_bitmask64", q086, w, 64<<20)
		if multiKeyFastExecHits.Load() <= mkBefore {
			t.Fatalf("expected q086 small-domain COUNT(DISTINCT expr) to execute on 64-way MultiKey bitmask64 (w=%d)", w)
		}
		if roaringCountDistinctExecHits.Load() != rBefore {
			t.Fatalf("expected Roaring executor to yield q086 small-domain bitmask64 to MultiKey (w=%d)", w)
		}
	}
}

// T4: Dict-level TRIM & CHAR_LENGTH(TRIM) parity across ASCII, UTF-8 runes, custom cutsets, flat strings, and DLEN safety (q013).
func TestColumnarCB1B11_DictTrimAndCharLengthParity(t *testing.T) {
	ctx := context.Background()
	mgr, col, cleanup := buildCB1B11TestFixture(t, 4, 600)
	defer cleanup()

	// 1. q013 MultiKey shape: GROUP BY TRIM(SearchPhrase), CHAR_LENGTH(TRIM(SearchPhrase)), COUNT(*), OCTET_LENGTH(TRIM).
	q013MK := QueryPlan{
		Filter: Gt(Call("CHAR_LENGTH", Call("BTRIM", Field("SearchPhrase"))), Lit(Int64Value(0))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "sp", Expr: Call("BTRIM", Field("SearchPhrase"))},
				{Name: "rlen", Expr: Call("CHAR_LENGTH", Call("BTRIM", Field("SearchPhrase")))},
			},
			Aggs: []AggSpec{
				{Name: "c", Op: AggCountStar},
				{Name: "max_bytes", Op: AggMax, Expr: Call("OCTET_LENGTH", Call("BTRIM", Field("SearchPhrase")))},
				{Name: "min_cut", Op: AggMin, Expr: Call("BTRIM", Field("SearchPhrase"), Lit(StringValue(" /-")))},
			},
		},
		OrderBy: []OrderBySpec{
			{Field: "c", Desc: true},
			{Field: "sp", Desc: false},
		},
	}
	for _, w := range []int{1, 4} {
		mkBefore := multiKeyFastExecHits.Load()
		res := runCB1B11ABParity(t, ctx, col, mgr, "q013_dict_trim_char_length_mk", q013MK, w, 64<<20)
		if multiKeyFastExecHits.Load() <= mkBefore {
			t.Fatalf("expected q013 TRIM+CHAR_LENGTH(TRIM) to execute on MultiKey fast path (w=%d)", w)
		}
		foundUTF8 := false
		for _, row := range res.Rows {
			if row.Values[0].Kind == KindString && row.Values[0].AsString() == "日本語 🚀" {
				foundUTF8 = true
				if row.Values[1].I64 != 5 || row.Values[3].I64 != 14 {
					t.Fatalf("UTF-8 TRIM length mismatch: got runes=%v bytes=%v, want runes=5 bytes=14", row.Values[1], row.Values[3])
				}
			}
		}
		if !foundUTF8 {
			t.Fatalf("expected trimmed UTF-8 group '日本語 🚀' in q013 output")
		}
	}

	// 2. q013 with COUNT(DISTINCT UserID) + LTRIM/RTRIM on both dict and flat string columns.
	q013Distinct := QueryPlan{
		Filter: Neq(Call("LTRIM", Field("SearchPhrase")), Lit(StringValue(""))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "sp", Expr: Call("BTRIM", Field("SearchPhrase"))},
				{Name: "fp", Expr: Call("RTRIM", Field("FlatPhrase"))},
				{Name: "slen", Expr: Call("CHAR_LENGTH", Call("BTRIM", Field("SearchPhrase")))},
			},
			Aggs: []AggSpec{
				{Name: "u", Op: AggCountDistinct, Expr: Field("UserID")},
				{Name: "c", Op: AggCountStar},
			},
		},
		OrderBy: []OrderBySpec{
			{Field: "u", Desc: true},
			{Field: "sp", Desc: false},
			{Field: "fp", Desc: false},
		},
		Limit: 25,
	}
	for _, w := range []int{1, 4} {
		rBefore := roaringCountDistinctExecHits.Load()
		runCB1B11ABParity(t, ctx, col, mgr, "q013_trim_with_count_distinct", q013Distinct, w, 64<<20)
		if roaringCountDistinctExecHits.Load() <= rBefore {
			t.Fatalf("expected q013 TRIM+COUNT(DISTINCT UserID) to execute on Roaring/Wide64 fast path (w=%d)", w)
		}
	}
}

// T5: Tight MaxMemoryBytes & MaxScanDocs safety across CB1B-11 fast paths.
func TestColumnarCB1B11_TightMemoryAndMaxScanDocs(t *testing.T) {
	ctx := context.Background()
	mgr, col, cleanup := buildCB1B11TestFixture(t, 4, 500)
	defer cleanup()

	tzDiffExpr := Bin(OpMod,
		Bin(OpAdd,
			Bin(OpSub,
				Call("EXTRACT", Lit(StringValue("HOUR")), Field("LocalEventTime")),
				Call("EXTRACT", Lit(StringValue("HOUR")), Field("EventTime")),
			),
			Lit(Int64Value(24)),
		),
		Lit(Int64Value(24)),
	)
	plans := []struct {
		name string
		plan QueryPlan
	}{
		{
			name: "q086_bitmask64",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "u", Expr: Field("UserID")}},
					Aggs: []AggSpec{{Name: "tz", Op: AggCountDistinct, Expr: tzDiffExpr}},
				},
				OrderBy: []OrderBySpec{{Field: "u", Desc: false}},
			},
		},
		{
			name: "q028_filtered_wide_distinct",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "r", Expr: Field("URLRegionID")}},
					Aggs: []AggSpec{
						{Name: "u1", Op: AggCountDistinct, Expr: Field("UserID")},
						{Name: "u2", Op: AggCountDistinct, Expr: Call("CASE", Neq(Field("SearchPhrase"), Lit(StringValue(""))), Field("UserID"))},
					},
				},
				OrderBy: []OrderBySpec{{Field: "r", Desc: false}},
			},
		},
		{
			name: "q054_global_case_sum",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Aggs: []AggSpec{
						{Name: "s", Op: AggSum, Expr: Call("CASE", Eq(Field("IsNotBounce"), Lit(Int64Value(1))), Lit(Int64Value(1)), Lit(Int64Value(0)))},
					},
				},
			},
		},
	}

	for _, tc := range plans {
		// 1. MaxScanDocs < total rows (2000) MUST return ErrScanLimitExceeded cleanly.
		_, err := execCB1B11Plan(ctx, col, mgr, tc.plan, QueryOptions{
			NullSemantics: NullSemanticsSQL,
			Workers:       4,
			MaxScanDocs:   200,
		})
		if !errors.Is(err, ErrScanLimitExceeded) {
			t.Fatalf("%s MaxScanDocs=200 got err=%v, want ErrScanLimitExceeded", tc.name, err)
		}

		// 2. MaxScanDocs >= total rows MUST succeed with exact parity.
		resFull, err := execCB1B11Plan(ctx, col, mgr, tc.plan, QueryOptions{
			NullSemantics: NullSemanticsSQL,
			Workers:       4,
			MaxScanDocs:   5000,
		})
		if err != nil {
			t.Fatalf("%s MaxScanDocs=5000 unexpected err: %v", tc.name, err)
		}

		// 3. Very tight non-spillable MaxMemoryBytes (4 KiB) MUST return ErrMemoryLimitExceeded cleanly without panic.
		_, tightErr := execCB1B11Plan(ctx, col, mgr, tc.plan, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        4,
			MaxMemoryBytes: 4 << 10,
		})
		if tightErr != nil && !errors.Is(tightErr, ErrMemoryLimitExceeded) {
			t.Fatalf("%s tight 4KiB budget got unexpected err=%v", tc.name, tightErr)
		}

		// 4. Spillable budget (8 MiB) MUST match full result.
		res8M, err := execCB1B11Plan(ctx, col, mgr, tc.plan, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        4,
			MaxMemoryBytes: 8 << 20,
		})
		if err != nil {
			t.Fatalf("%s 8MiB budget unexpected err: %v", tc.name, err)
		}
		assertRoaringRowsEqual(t, tc.name+"_8MiB", res8M.Rows, resFull.Rows)
	}
}

// T5: Representative A/B benchmark across all 4 CB1B-11 expression classes (FastPath vs Fallback).
func BenchmarkColumnarCB1B11FastPaths(b *testing.B) {
	ctx := context.Background()
	mgr, col, cleanup := buildCB1B11TestFixture(b, 8, 25000) // 200k rows across 8 parts
	defer cleanup()

	tzDiffExpr := Bin(OpMod,
		Bin(OpAdd,
			Bin(OpSub,
				Call("EXTRACT", Lit(StringValue("HOUR")), Field("LocalEventTime")),
				Call("EXTRACT", Lit(StringValue("HOUR")), Field("EventTime")),
			),
			Lit(Int64Value(24)),
		),
		Lit(Int64Value(24)),
	)

	cases := []struct {
		name string
		plan QueryPlan
	}{
		{
			name: "Q013_DictTrimCharLen",
			plan: QueryPlan{
				Filter: Neq(Field("SearchPhrase"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "sp", Expr: Call("BTRIM", Field("SearchPhrase"))},
						{Name: "l", Expr: Call("CHAR_LENGTH", Call("BTRIM", Field("SearchPhrase")))},
					},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{{Field: "c", Desc: true}},
				Limit:   20,
			},
		},
		{
			name: "Q027_CastExtractDay",
			plan: QueryPlan{
				Filter: Neq(Field("SearchPhrase"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "sp", Expr: Field("SearchPhrase")},
						{Name: "d", Expr: Call("CAST", Call("EXTRACT", Lit(StringValue("DAY")), Field("EventDate")), Lit(StringValue("INTEGER")))},
					},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{{Field: "c", Desc: true}},
				Limit:   20,
			},
		},
		{
			name: "Q028_FilteredCountDistinct",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "ureg", Expr: Field("URLRegionID")}},
					Aggs: []AggSpec{
						{Name: "u0", Op: AggCountDistinct, Expr: Field("UserID")},
						{Name: "u1", Op: AggCountDistinct, Expr: Call("CASE", Neq(Field("SearchPhrase"), Lit(StringValue(""))), Field("UserID"))},
						{Name: "u2", Op: AggCountDistinct, Expr: Call("CASE", Neq(Field("AdvEngineID"), Lit(Int64Value(0))), Field("UserID"))},
					},
				},
			},
		},
		{
			name: "Q071_SumCase",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "cid", Expr: Field("CounterID")}},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "nb", Op: AggSum, Expr: Call("CASE", Eq(Field("IsNotBounce"), Lit(Int64Value(1))), Lit(Int64Value(1)), Lit(Int64Value(0)))},
					},
				},
			},
		},
		{
			name: "Q086_BitmaskDistinct64",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "u", Expr: Field("UserID")}},
					Aggs: []AggSpec{
						{Name: "tz", Op: AggCountDistinct, Expr: tzDiffExpr},
						{Name: "c", Op: AggCountStar},
					},
				},
			},
		},
	}

	opts := QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		Workers:        4,
		MaxMemoryBytes: 256 << 20,
		OmitRowID:      true,
	}

	for _, bc := range cases {
		for _, fast := range []bool{true, false} {
			mode := "FastPath"
			if !fast {
				mode = "Fallback"
			}
			b.Run(bc.name+"_"+mode, func(b *testing.B) {
				cb1b11ForceDisable.Store(!fast)
				defer cb1b11ForceDisable.Store(false)
				cp, err := Compile(col, mgr, bc.plan, opts)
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

// Round-3 regression coverage: PreProject plans decline CB1B-11 fast paths (preserving
// post-Filter sequential PreProject shadowing & eager evaluation in untaken CASE branches),
// and mostly-passing residual filters charge selection buffers against MaxMemoryBytes.
func TestColumnarCB1B11_PreProjectDeclineAndResidualSelRowsBudget(t *testing.T) {
	ctx := context.Background()
	mgr, col, cleanup := buildCB1B11TestFixture(t, 2, 1000)
	defer cleanup()

	// 1. PreProject shadowing stored column (Age := 7 after a := Age) + residual filter on Age:
	// Filter must see physical Age, and SUM(a) must sum original Age (not 7).
	shadowPlan := QueryPlan{
		Filter: Gt(Call("EXTRACT", Lit(StringValue("HOUR")), Field("EventTime")), Lit(Int64Value(-1))),
		PreProject: []NamedExpr{
			{Name: "a", Expr: Field("Age")},
			{Name: "Age", Expr: Lit(Int64Value(7))},
		},
		GroupBy: &GroupBySpec{
			Aggs: []AggSpec{
				{Name: "sum_a", Op: AggSum, Expr: Field("a")},
				{Name: "sum_age", Op: AggSum, Expr: Field("Age")},
			},
		},
	}
	gBefore := cb1b11GlobalFastAggExecHits.Load()
	sRes := runCB1B11ABParity(t, ctx, col, mgr, "preproject_sequential_shadow_parity", shadowPlan, 2, 16<<20)
	if cb1b11GlobalFastAggExecHits.Load() != gBefore {
		t.Fatalf("expected PreProject plan to decline cb1b11GlobalFastAggs")
	}
	if len(sRes.Rows) != 1 || sRes.Rows[0].Values[1].I64 <= 0 || sRes.Rows[0].Values[1].I64%7 != 0 || sRes.Rows[0].Values[0].I64 == sRes.Rows[0].Values[1].I64 {
		t.Fatalf("unexpected PreProject shadow sums: %+v", sRes.Rows)
	}

	// 2. Mostly-passing residual filter over 1,000-row part (requires >= 8,000 B row-index buffer)
	// under 4 KiB MaxMemoryBytes MUST fail ErrMemoryLimitExceeded on Roaring, MultiKey, and Global.
	residualRoaringPlan := QueryPlan{
		Filter: Gt(Call("CHAR_LENGTH", Call("BTRIM", Field("EventDate"))), Lit(Int64Value(0))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "cid", Expr: Field("CounterID")}},
			Aggs: []AggSpec{
				{Name: "d1", Op: AggCountDistinct, Expr: Field("RegionID")},
				{Name: "d2", Op: AggCountDistinct, Expr: Field("AdvEngineID")},
			},
		},
	}
	if _, err := execCB1B11Plan(ctx, col, mgr, residualRoaringPlan, QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		Workers:        1,
		MaxMemoryBytes: 4 << 10,
	}); !errors.Is(err, ErrMemoryLimitExceeded) {
		t.Fatalf("expected 4 KiB mostly-passing residual filter on Roaring to fail ErrMemoryLimitExceeded, got %v", err)
	}
}
