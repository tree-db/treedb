package query

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

func openW15BDateTruncFixture(tb testing.TB, rows []map[string]any) (*collections.CollectionManager, *collections.Collection, func()) {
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
			"columns": [
				{"name": "CounterID", "path": "CounterID", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "IsRefresh", "path": "IsRefresh", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "DontCountHits", "path": "DontCountHits", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "UserID", "path": "UserID", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "EventTS", "path": "EventTS", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "EventDate", "path": "EventDate", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"},
				{"name": "EventTime", "path": "EventTime", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"},
				{"name": "PlainEventTime", "path": "PlainEventTime", "value_type": "string", "dictionary": false, "nullable": true, "owner": "typed_column_part"},
				{"name": "Tag", "path": "Tag", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"}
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
		Name:    "hits",
		Options: colOpts,
	}); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("create hits: %v", err)
	}
	col, err := mgr.OpenCollection("hits")
	if err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("open hits: %v", err)
	}

	const batchSize = 4096
	for start := 0; start < len(rows); start += batchSize {
		end := min(start+batchSize, len(rows))
		ids := make([][]byte, 0, end-start)
		docs := make([][]byte, 0, end-start)
		for i := start; i < end; i++ {
			raw, err := json.Marshal(rows[i])
			if err != nil {
				tb.Fatalf("marshal row %d: %v", i, err)
			}
			ids = append(ids, []byte(fmt.Sprintf("r-%07d", i)))
			docs = append(docs, raw)
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			tb.Fatalf("insert batch: %v", err)
		}
	}

	return mgr, col, func() {
		_ = mgr.Close()
		_ = cleanupDB()
	}
}

func TestRadixW15B_DateTruncCivilMathParity(t *testing.T) {
	samples := []time.Time{
		time.Date(0, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(0, 2, 29, 23, 59, 59, 0, time.UTC),
		time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(1900, 2, 28, 12, 34, 56, 0, time.UTC),
		time.Date(1969, 12, 31, 23, 59, 59, 0, time.UTC),
		time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(2000, 2, 29, 15, 45, 30, 0, time.UTC),
		time.Date(2013, 7, 14, 12, 34, 56, 0, time.UTC),
		time.Date(2024, 12, 31, 23, 59, 59, 0, time.UTC),
		time.Date(9999, 12, 31, 23, 59, 59, 0, time.UTC),
	}
	units := []struct {
		name string
		unit dateTruncUnit
	}{
		{"second", dateUnitSecond},
		{"minute", dateUnitMinute},
		{"hour", dateUnitHour},
		{"day", dateUnitDay},
		{"month", dateUnitMonth},
		{"year", dateUnitYear},
	}

	for _, ts := range samples {
		sec := ts.Unix()
		formatted := ts.Format("2006-01-02 15:04:05")
		gotVal, err := formatRadixDateTruncUnix(sec, nil, true)
		if err != nil {
			t.Fatalf("formatRadixDateTruncUnix(%d): %v", sec, err)
		}
		if gotVal.AsString() != formatted {
			t.Fatalf("formatRadixDateTruncUnix(%d) = %q, want %q", sec, gotVal.AsString(), formatted)
		}

		for _, u := range units {
			ce := &CompiledExpr{
				kind:     ExprFunc,
				fn:       fnDateTrunc,
				dateUnit: u.unit,
				args: []*CompiledExpr{
					{kind: ExprLiteral, lit: StringValue(u.name)},
					{kind: ExprFieldRef, slotIdx: 0},
				},
			}
			wantStr, err := ce.evalDateTrunc([]Value{StringValue(formatted)}, RowMeta{}, nil, NullSemanticsSQL)
			if err != nil {
				t.Fatalf("evalDateTrunc(str,%s,%s): %v", u.name, formatted, err)
			}
			gotSec, isNull, ok := evalRadixDateTruncBytes(u.unit, []byte(formatted))
			if !ok || isNull {
				t.Fatalf("evalRadixDateTruncBytes(%s,%s) = (%d,%v,%v), want ok non-null", u.name, formatted, gotSec, isNull, ok)
			}
			gotFmt, _ := formatRadixDateTruncUnix(gotSec, nil, true)
			if gotFmt.AsString() != wantStr.AsString() {
				t.Fatalf("str unit=%s ts=%s: got %q, want %q", u.name, formatted, gotFmt.AsString(), wantStr.AsString())
			}

			wantInt, err := ce.evalDateTrunc([]Value{Int64Value(sec)}, RowMeta{}, nil, NullSemanticsSQL)
			if err != nil {
				t.Fatalf("evalDateTrunc(int,%s,%d): %v", u.name, sec, err)
			}
			gotIntSec, ok := evalRadixDateTruncInt64(u.unit, sec)
			if !ok {
				t.Fatalf("evalRadixDateTruncInt64(%s,%d) returned !ok", u.name, sec)
			}
			gotIntFmt, _ := formatRadixDateTruncUnix(gotIntSec, nil, true)
			if gotIntFmt.AsString() != wantInt.AsString() {
				t.Fatalf("int unit=%s ts=%d: got %q, want %q", u.name, sec, gotIntFmt.AsString(), wantInt.AsString())
			}
		}
	}

	// Empty string -> NULL with ok=true (no fallback needed).
	if _, isNull, ok := evalRadixDateTruncBytes(dateUnitMinute, nil); !ok || !isNull {
		t.Fatalf("empty bytes: expected isNull=true ok=true, got isNull=%v ok=%v", isNull, ok)
	}
	// 'T' separator -> ok=false (must fall back to preserve 'T').
	if _, _, ok := evalRadixDateTruncBytes(dateUnitMinute, []byte("2013-07-14T12:34:56")); ok {
		t.Fatalf("'T' separator must return ok=false for fallback")
	}
	// Invalid timestamp -> ok=false (must fall back).
	if _, _, ok := evalRadixDateTruncBytes(dateUnitMinute, []byte("not-a-timestamp")); ok {
		t.Fatalf("invalid timestamp must return ok=false for fallback")
	}
	// Out-of-range int64 years (< 0000 or > 9999) -> ok=false.
	if _, ok := evalRadixDateTruncInt64(dateUnitMinute, radixDateTruncMinUnix-1); ok {
		t.Fatalf("year < 0000 must return ok=false")
	}
	if _, ok := evalRadixDateTruncInt64(dateUnitMinute, radixDateTruncMaxUnix+1); ok {
		t.Fatalf("year > 9999 must return ok=false")
	}
}

func TestRadixW15B_DateTruncExhaustiveParity(t *testing.T) {
	base := time.Date(2013, 7, 14, 0, 0, 0, 0, time.UTC)
	rows := make([]map[string]any, 0, 4200)
	for i := 0; i < 4000; i++ {
		ts := base.Add(time.Duration(i*47) * time.Second)
		evStr := ts.Format("2006-01-02 15:04:05")
		if i%29 == 0 {
			// Include fractional seconds + Z suffix (parsed cleanly by parseASCIIDateTimePrefix).
			evStr += ".123Z"
		} else if i%31 == 0 {
			// Include ASCII date-only values (parsed cleanly by parseASCIIDate).
			evStr = ts.Format("2006-01-02")
		}
		rec := map[string]any{
			"CounterID":      int64(62),
			"IsRefresh":      int64(i % 4),
			"DontCountHits":  int64(i % 5),
			"UserID":         int64(100 + (i % 13)),
			"EventTS":        ts.Unix(),
			"EventDate":      ts.Format("2006-01-02"),
			"EventTime":      evStr,
			"PlainEventTime": evStr,
			"Tag":            fmt.Sprintf("tag-%d", i%7),
		}
		if i%17 == 0 {
			rec["CounterID"] = int64(99)
		}
		if i%53 == 0 {
			rec["EventTime"] = nil
			rec["PlainEventTime"] = nil
			rec["EventTS"] = nil
		} else if i%59 == 0 {
			delete(rec, "EventTime")
			delete(rec, "PlainEventTime")
			delete(rec, "EventTS")
		} else if i%67 == 0 {
			rec["EventTime"] = ""
			rec["PlainEventTime"] = ""
		}
		rows = append(rows, rec)
	}

	mgr, col, cleanup := openW15BDateTruncFixture(t, rows)
	defer cleanup()

	opts := QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		MaxMemoryBytes: 64 << 20,
	}

	// 1. All 6 units over dict string, plain string, and int64 columns, ASC and DESC, LIMIT/OFFSET.
	units := []string{"second", "minute", "hour", "day", "month", "year"}
	cols := []string{"EventTime", "PlainEventTime", "EventTS"}
	for _, colName := range cols {
		for _, unit := range units {
			offset := 3
			if unit == "month" || unit == "year" {
				offset = 0
			}
			for _, desc := range []bool{false, true} {
				for _, nullsLast := range []bool{false, true} {
					plan := QueryPlan{
						GroupBy: &GroupBySpec{
							Keys: []NamedExpr{
								{Name: "M", Expr: Call("DATE_TRUNC", Lit(StringValue(unit)), Field(colName))},
							},
							Aggs: []AggSpec{
								{Name: "PageViews", Op: AggCountStar},
							},
						},
						OrderBy: []OrderBySpec{
							{Expr: Field("M"), Desc: desc, NullsLast: nullsLast},
						},
						Offset: offset,
						Limit:  12,
					}
					got, _, tel := runPlanWithRadixToggle(t, col, mgr, plan, opts, false)
					want, _, _ := runPlanWithRadixToggle(t, col, mgr, plan, opts, true)
					label := fmt.Sprintf("col=%s unit=%s desc=%v nullsLast=%v", colName, unit, desc, nullsLast)
					if !tel.usedRadix {
						t.Fatalf("%s: expected radix fast path to execute, got usedRadix=false", label)
					}
					if len(got) == 0 {
						t.Fatalf("%s: expected non-empty rows", label)
					}
					assertRowsEqual(t, label, got, want)
				}
			}
		}
	}

	// 2. Exact Q42 shape: WHERE CounterID=62 AND EventDate BETWEEN '2013-07-14' AND '2013-07-15'
	//    AND IsRefresh=0 AND DontCountHits=0 GROUP BY DATE_TRUNC('minute', EventTime)
	//    ORDER BY DATE_TRUNC('minute', EventTime) LIMIT 10 OFFSET 100.
	q42Filter := And(
		Eq(Field("CounterID"), Lit(Int64Value(62))),
		And(
			Gte(Field("EventDate"), Lit(StringValue("2013-07-14"))),
			And(
				Lte(Field("EventDate"), Lit(StringValue("2013-07-15"))),
				And(
					Eq(Field("IsRefresh"), Lit(Int64Value(0))),
					Eq(Field("DontCountHits"), Lit(Int64Value(0))),
				),
			),
		),
	)
	q42Plan := QueryPlan{
		Filter: q42Filter,
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "M", Expr: Call("DATE_TRUNC", Lit(StringValue("minute")), Field("EventTime"))},
			},
			Aggs: []AggSpec{
				{Name: "PageViews", Op: AggCountStar},
			},
		},
		OrderBy: []OrderBySpec{
			{Expr: Field("M"), Desc: false},
		},
		Offset: 100,
		Limit:  10,
	}
	gotQ42, _, telQ42 := runPlanWithRadixToggle(t, col, mgr, q42Plan, opts, false)
	wantQ42, _, _ := runPlanWithRadixToggle(t, col, mgr, q42Plan, opts, true)
	if !telQ42.usedRadix {
		t.Fatalf("Q42: expected radix fast path to execute")
	}
	assertRowsEqual(t, "Q42", gotQ42, wantQ42)

	// 3. PreProject alias + HAVING + multi-key (int64 + DATE_TRUNC + string) + general aggs.
	multiPlan := QueryPlan{
		PreProject: []NamedExpr{
			{Name: "bucket", Expr: Call("DATE_TRUNC", Lit(StringValue("hour")), Field("EventTime"))},
		},
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "UserID", Expr: Field("UserID")},
				{Name: "bucket", Expr: Field("bucket")},
				{Name: "Tag", Expr: Field("Tag")},
			},
			Aggs: []AggSpec{
				{Name: "cnt", Op: AggCountStar},
				{Name: "sum_u", Op: AggSum, Expr: Field("UserID")},
				{Name: "min_u", Op: AggMin, Expr: Field("UserID")},
				{Name: "max_u", Op: AggMax, Expr: Field("UserID")},
			},
		},
		Having: Gte(Field("cnt"), Lit(Int64Value(2))),
		OrderBy: []OrderBySpec{
			{Expr: Field("bucket"), Desc: true},
			{Expr: Field("UserID"), Desc: false},
			{Expr: Field("Tag"), Desc: false},
		},
		Limit: 25,
	}
	gotMulti, _, telMulti := runPlanWithRadixToggle(t, col, mgr, multiPlan, opts, false)
	wantMulti, _, _ := runPlanWithRadixToggle(t, col, mgr, multiPlan, opts, true)
	if !telMulti.usedRadix {
		t.Fatalf("multiPlan: expected radix fast path to execute")
	}
	assertRowsEqual(t, "multiPlan", gotMulti, wantMulti)

	// 4. HAVING + allocating ORDER BY expression (e.g. CONCAT('x', M)) verifies
	//    RowArena is NOT reset between HAVING and ORDER BY while tupScratch holds
	//    arena-backed DATE_TRUNC string keys.
	for _, desc := range []bool{false, true} {
		havingAllocOrderPlan := QueryPlan{
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{
					{Name: "M", Expr: Call("DATE_TRUNC", Lit(StringValue("hour")), Field("EventTime"))},
				},
				Aggs: []AggSpec{
					{Name: "PageViews", Op: AggCountStar},
				},
			},
			Having: Gte(Field("PageViews"), Lit(Int64Value(2))),
			OrderBy: []OrderBySpec{
				{Expr: Call("CONCAT", Lit(StringValue("x")), Field("M")), Desc: desc},
			},
			Limit: 15,
		}
		gotHO, _, telHO := runPlanWithRadixToggle(t, col, mgr, havingAllocOrderPlan, opts, false)
		wantHO, _, _ := runPlanWithRadixToggle(t, col, mgr, havingAllocOrderPlan, opts, true)
		label := fmt.Sprintf("having_concat_order_desc=%v", desc)
		if !telHO.usedRadix {
			t.Fatalf("%s: expected radix fast path to execute", label)
		}
		if len(gotHO) == 0 {
			t.Fatalf("%s: expected non-empty rows", label)
		}
		assertRowsEqual(t, label, gotHO, wantHO)
	}

	// 5. Tight MaxMemoryBytes verifies RowArena reset on direct-order Top-K.
	tightOpts := QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		MaxMemoryBytes: 512 << 10,
	}
	gotTight, _, telTight := runPlanWithRadixToggle(t, col, mgr, q42Plan, tightOpts, false)
	if !telTight.usedRadix {
		t.Fatalf("Q42_tight_mem: expected radix fast path to execute")
	}
	assertRowsEqual(t, "Q42_tight_mem", gotTight, wantQ42)
}

func TestRadixW15B_DateTruncFallbackParity(t *testing.T) {
	cases := []struct {
		name    string
		colName string
		rows    []map[string]any
	}{
		{
			name:    "TSeparatorDictFallback",
			colName: "EventTime",
			rows: []map[string]any{
				{"EventTime": "2013-07-14 12:34:56", "CounterID": int64(62)},
				{"EventTime": "2013-07-14T12:34:56", "CounterID": int64(62)},
				{"EventTime": "2013-07-14T12:34:12", "CounterID": int64(62)},
				{"EventTime": "2013-07-14 12:34:01", "CounterID": int64(62)},
				{"EventTime": nil, "CounterID": int64(62)},
			},
		},
		{
			name:    "TSeparatorPlainFallback",
			colName: "PlainEventTime",
			rows: []map[string]any{
				{"PlainEventTime": "2013-07-14 12:34:56", "CounterID": int64(62)},
				{"PlainEventTime": "2013-07-14T12:34:56", "CounterID": int64(62)},
				{"PlainEventTime": "2013-07-14T12:34:12", "CounterID": int64(62)},
			},
		},
		{
			name:    "InvalidTimestampDictFallback",
			colName: "EventTime",
			rows: []map[string]any{
				{"EventTime": "2013-07-14 12:34:56", "CounterID": int64(62)},
				{"EventTime": "not-a-timestamp", "CounterID": int64(62)},
				{"EventTime": "2013-02-30 12:00:00", "CounterID": int64(62)},
				{"EventTime": " 2013-07-14 12:34:56 ", "CounterID": int64(62)},
				{"EventTime": nil, "CounterID": int64(62)},
			},
		},
		{
			name:    "InvalidTimestampPlainFallback",
			colName: "PlainEventTime",
			rows: []map[string]any{
				{"PlainEventTime": "2013-07-14 12:34:56", "CounterID": int64(62)},
				{"PlainEventTime": "garbage", "CounterID": int64(62)},
				{"PlainEventTime": " 2013-07-14 12:34:00 ", "CounterID": int64(62)},
			},
		},
		{
			name:    "Int64OutOfRangeYearFallback",
			colName: "EventTS",
			rows: []map[string]any{
				{"EventTS": time.Date(2013, 7, 14, 12, 34, 56, 0, time.UTC).Unix(), "CounterID": int64(62)},
				{"EventTS": radixDateTruncMaxUnix + 86400, "CounterID": int64(62)}, // year 10000
				{"EventTS": radixDateTruncMinUnix - 86400, "CounterID": int64(62)}, // year -1
			},
		},
	}

	opts := QueryOptions{NullSemantics: NullSemanticsSQL}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mgr, col, cleanup := openW15BDateTruncFixture(t, tc.rows)
			defer cleanup()

			for _, unit := range []string{"minute", "hour", "day"} {
				plan := QueryPlan{
					GroupBy: &GroupBySpec{
						Keys: []NamedExpr{
							{Name: "M", Expr: Call("DATE_TRUNC", Lit(StringValue(unit)), Field(tc.colName))},
						},
						Aggs: []AggSpec{
							{Name: "c", Op: AggCountStar},
						},
					},
					OrderBy: []OrderBySpec{
						{Expr: Field("M"), Desc: false},
					},
				}
				got, _, tel := runPlanWithRadixToggle(t, col, mgr, plan, opts, false)
				want, _, _ := runPlanWithRadixToggle(t, col, mgr, plan, opts, true)
				if tel.usedRadix {
					t.Fatalf("%s unit=%s: expected clean fallback (usedRadix=false), got true", tc.name, unit)
				}
				assertRowsEqual(t, tc.name+"_"+unit, got, want)
			}
		})
	}
}

func BenchmarkRadixW15B_Q42DateTrunc(b *testing.B) {
	const totalRows = 600_000
	base := time.Date(2013, 7, 14, 0, 0, 0, 0, time.UTC)
	rows := make([]map[string]any, totalRows)
	// Preformat timestamps across 2 days (172,800 seconds; 2,880 distinct minutes)
	// with clustered runs similar to ClickBench EventTime.
	const spanSeconds = 172_800
	tsStrings := make([]string, 2880*4)
	for i := range tsStrings {
		sec := (i * spanSeconds) / len(tsStrings)
		tsStrings[i] = base.Add(time.Duration(sec) * time.Second).Format("2006-01-02 15:04:05")
	}
	for i := 0; i < totalRows; i++ {
		idx := (i * len(tsStrings)) / totalRows
		evStr := tsStrings[idx]
		rows[i] = map[string]any{
			"CounterID":     int64(62),
			"IsRefresh":     int64(0),
			"DontCountHits": int64(0),
			"EventDate":     evStr[:10],
			"EventTime":     evStr,
		}
	}

	mgr, col, cleanup := openW15BDateTruncFixture(b, rows)
	defer cleanup()

	plan := QueryPlan{
		Filter: And(
			Eq(Field("CounterID"), Lit(Int64Value(62))),
			And(
				Gte(Field("EventDate"), Lit(StringValue("2013-07-14"))),
				And(
					Lte(Field("EventDate"), Lit(StringValue("2013-07-15"))),
					And(
						Eq(Field("IsRefresh"), Lit(Int64Value(0))),
						Eq(Field("DontCountHits"), Lit(Int64Value(0))),
					),
				),
			),
		),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "M", Expr: Call("DATE_TRUNC", Lit(StringValue("minute")), Field("EventTime"))},
			},
			Aggs: []AggSpec{
				{Name: "PageViews", Op: AggCountStar},
			},
		},
		OrderBy: []OrderBySpec{
			{Expr: Field("M"), Desc: false},
		},
		Offset: 1000,
		Limit:  10,
	}
	opts := QueryOptions{NullSemantics: NullSemanticsSQL}

	for _, tc := range []struct {
		name         string
		disableRadix bool
	}{
		{name: "RadixOn", disableRadix: false},
		{name: "RadixOff", disableRadix: true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			radixTestHooks.Store(&radixSpillTestHooks{forceDisable: tc.disableRadix})
			defer radixTestHooks.Store(nil)
			cp, err := Compile(col, mgr, plan, opts)
			if err != nil {
				b.Fatalf("Compile: %v", err)
			}
			// Warmup + sanity check.
			res, err := cp.Execute(context.Background())
			if err != nil {
				b.Fatalf("Execute warmup: %v", err)
			}
			if len(res.Rows) != 10 {
				b.Fatalf("expected 10 rows, got %d", len(res.Rows))
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				res, err := cp.Execute(context.Background())
				if err != nil {
					b.Fatalf("Execute: %v", err)
				}
				if len(res.Rows) != 10 {
					b.Fatalf("expected 10 rows, got %d", len(res.Rows))
				}
			}
		})
	}
}
