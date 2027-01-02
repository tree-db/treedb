package query

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"sync/atomic"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

func openGroupRowSinkTestFixture(t *testing.T, parts, rowsPerPart int) (*collections.CollectionManager, *collections.Collection, *collections.Collection, func()) {
	t.Helper()
	opts := treedb.OptionsFor(treedb.ProfileDurable, t.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	cleanup := func() {
		_ = mgr.Close()
		_ = cleanupDB()
	}

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "grs_row",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		cleanup()
		t.Fatalf("create grs_row: %v", err)
	}
	rowCol, err := mgr.OpenCollection("grs_row")
	if err != nil {
		cleanup()
		t.Fatalf("open grs_row: %v", err)
	}

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: "grs_col",
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatJSON,
			PrimaryLayout:  collections.PrimaryLayoutColumnShredded,
			ColumnStore: &collections.ColumnStoreConfig{
				Enabled:         true,
				RetainedPayload: collections.ColumnRetainedPayloadNonColumn,
				ProfileSupport:  collections.ColumnStoreProfileBenchmarkRelaxed,
				Columns: []collections.ColumnStoreColumn{
					{Name: "counter_id", Path: "counter_id", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
					{Name: "user_id", Path: "user_id", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
					{Name: "client_ip", Path: "client_ip", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
					{Name: "url", Path: "url", ValueType: collections.ColumnStoreValueString, Nullable: true, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
					{Name: "val", Path: "val", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
				},
			},
		},
	}); err != nil {
		cleanup()
		t.Fatalf("create grs_col: %v", err)
	}
	colCol, err := mgr.OpenCollection("grs_col")
	if err != nil {
		cleanup()
		t.Fatalf("open grs_col: %v", err)
	}

	for p := 0; p < parts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			id := p*rowsPerPart + i
			counterID := int64(id % 11)
			userID := int64((id * 7) % 53)
			clientIP := int64((id * 13) % 29)
			url := fmt.Sprintf("https://example.org/p/%d", id%17)
			val := int64((id % 19) + 1)
			ids[i] = []byte(fmt.Sprintf("d_%06d", id))
			if id%29 == 0 {
				docs[i] = []byte(fmt.Sprintf(`{"counter_id":%d,"user_id":%d,"client_ip":%d,"url":null,"val":%d}`,
					counterID, userID, clientIP, val))
			} else {
				docs[i] = []byte(fmt.Sprintf(`{"counter_id":%d,"user_id":%d,"client_ip":%d,"url":%q,"val":%d}`,
					counterID, userID, clientIP, url, val))
			}
		}
		if _, err := rowCol.InsertBatch(ids, docs); err != nil {
			cleanup()
			t.Fatalf("row InsertBatch part %d: %v", p, err)
		}
		if _, err := colCol.InsertBatch(ids, docs); err != nil {
			cleanup()
			t.Fatalf("col InsertBatch part %d: %v", p, err)
		}
		if err := colCol.Flush(); err != nil {
			cleanup()
			t.Fatalf("Flush part %d: %v", p, err)
		}
	}

	return mgr, rowCol, colCol, cleanup
}

func sortRowsForParity(rows []Row) {
	sort.Slice(rows, func(i, j int) bool {
		a, b := rows[i].Values, rows[j].Values
		for k := 0; k < len(a) && k < len(b); k++ {
			c := CompareForSort(a[k], b[k], NullSemanticsSQL, false, true)
			if c != 0 {
				return c < 0
			}
		}
		return len(a) < len(b)
	})
}

func assertRowsEqualUnordered(t *testing.T, label string, got, want []Row) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: row count mismatch: got %d, want %d", label, len(got), len(want))
	}
	g := append([]Row(nil), got...)
	w := append([]Row(nil), want...)
	sortRowsForParity(g)
	sortRowsForParity(w)
	for i := range g {
		if !reflect.DeepEqual(g[i].Values, w[i].Values) {
			t.Fatalf("%s: row %d mismatch:\n got=%#v\nwant=%#v", label, i, g[i].Values, w[i].Values)
		}
	}
}

func TestNativeGroupByExecutors_GroupRowSinkZeroSlice(t *testing.T) {
	_, rowCol, colCol, cleanup := openGroupRowSinkTestFixture(t, 3, 256)
	defer cleanup()

	ctx := context.Background()
	sentinel := errors.New("stop-after-first-row")

	runCase := func(name string, col *collections.Collection, plan *QueryPlan, expectHit func() bool, baseOpts QueryOptions) {
		t.Run(name, func(t *testing.T) {
			// Baseline without GroupRowSink.
			wantOpts := baseOpts
			wantOpts.GroupRowSink = nil
			wantCP, err := Compile(col, nil, *plan, wantOpts)
			if err != nil {
				t.Fatalf("compile baseline: %v", err)
			}
			wantRes, err := wantCP.Execute(ctx)
			if err != nil {
				t.Fatalf("execute baseline: %v", err)
			}
			if len(wantRes.Rows) == 0 {
				t.Fatalf("baseline returned 0 rows")
			}

			// Streaming with GroupRowSink must retain 0 QueryResult.Rows and match exactly.
			var streamed []Row
			sinkOpts := baseOpts
			sinkOpts.GroupRowSink = func(r Row) error {
				// Copy values and mutate the delivered slice to verify buffer ownership.
				saved := make([]Value, len(r.Values))
				copy(saved, r.Values)
				for i := range saved {
					saved[i] = CloneValueOwned(saved[i])
				}
				streamed = append(streamed, Row{Columns: r.Columns, Values: saved})
				if len(r.Values) > 0 {
					r.Values[0] = Int64Value(-999999)
				}
				return nil
			}
			sinkCP, err := Compile(col, nil, *plan, sinkOpts)
			if err != nil {
				t.Fatalf("compile sink: %v", err)
			}
			gotRes, err := sinkCP.Execute(ctx)
			if err != nil {
				t.Fatalf("execute sink: %v", err)
			}
			if expectHit != nil && !expectHit() {
				t.Fatalf("%s: expected target executor fast path to fire", name)
			}
			if len(gotRes.Rows) != 0 {
				t.Fatalf("%s: expected 0 retained QueryResult.Rows, got %d", name, len(gotRes.Rows))
			}
			assertRowsEqualUnordered(t, name, streamed, wantRes.Rows)

			// Error returned by GroupRowSink must terminate immediately with zero fallback.
			var errCalls atomic.Int64
			errOpts := baseOpts
			errOpts.GroupRowSink = func(_ Row) error {
				if errCalls.Add(1) == 1 {
					return sentinel
				}
				return nil
			}
			errCP, err := Compile(col, nil, *plan, errOpts)
			if err != nil {
				t.Fatalf("compile err: %v", err)
			}
			errRes, execErr := errCP.Execute(ctx)
			if !errors.Is(execErr, sentinel) && (execErr == nil || !strings.Contains(execErr.Error(), sentinel.Error())) {
				t.Fatalf("%s: expected sentinel error, got %v", name, execErr)
			}
			if errRes != nil && len(errRes.Rows) != 0 {
				t.Fatalf("%s: expected 0 retained rows on sink error, got %d", name, len(errRes.Rows))
			}
			if errCalls.Load() != 1 {
				t.Fatalf("%s: expected exactly 1 sink call on terminal error, got %d", name, errCalls.Load())
			}

			// MaxResultBytes > 0 must NOT bypass ErrResultSizeExceeded via GroupRowSink.
			if len(wantRes.Rows) > 1 {
				var bypassCalls atomic.Int64
				limOpts := baseOpts
				limOpts.MaxResultBytes = 1
				limOpts.GroupRowSink = func(_ Row) error {
					bypassCalls.Add(1)
					return nil
				}
				limCP, err := Compile(col, nil, *plan, limOpts)
				if err != nil {
					t.Fatalf("compile maxResultBytes: %v", err)
				}
				_, limErr := limCP.Execute(ctx)
				if !errors.Is(limErr, ErrResultSizeExceeded) {
					t.Fatalf("%s: expected ErrResultSizeExceeded with MaxResultBytes=1, got %v", name, limErr)
				}
				if bypassCalls.Load() != 0 {
					t.Fatalf("%s: expected 0 sink calls when MaxResultBytes=1, got %d", name, bypassCalls.Load())
				}
			}
		})
	}

	// 1. arenaGroupTable (non-columnar row store)
	runCase("arenaGroupTable", rowCol, &QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "counter_id", Expr: Field("counter_id")}},
			Aggs: []AggSpec{
				{Name: "cnt", Op: AggCountStar},
				{Name: "s", Op: AggSum, Expr: Field("val")},
			},
		},
		Having: Gt(Field("cnt"), Lit(Int64Value(1))),
		PostProject: []NamedExpr{
			{Name: "counter_id", Expr: Field("counter_id")},
			{Name: "cnt", Expr: Field("cnt")},
			{Name: "s1", Expr: Bin(OpAdd, Field("s"), Lit(Int64Value(1)))},
		},
	}, nil, QueryOptions{Workers: 2, NullSemantics: NullSemanticsSQL})

	// 1b. arenaGroupTable with DISTINCT
	runCase("arenaGroupTable_Distinct", rowCol, &QueryPlan{
		Distinct: true,
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "counter_id", Expr: Field("counter_id")}},
			Aggs: []AggSpec{
				{Name: "cnt", Op: AggCountStar},
			},
		},
		PostProject: []NamedExpr{
			{Name: "cnt", Expr: Field("cnt")},
		},
	}, nil, QueryOptions{Workers: 1, NullSemantics: NullSemanticsSQL})

	// 2. pairHash (single key + COUNT(DISTINCT))
	runCase("pairHash", colCol, &QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "counter_id", Expr: Field("counter_id")}},
			Aggs: []AggSpec{
				{Name: "ips", Op: AggCountDistinct, Expr: Field("client_ip")},
				{Name: "cnt", Op: AggCountStar},
			},
		},
	}, nil, QueryOptions{Workers: 2, NullSemantics: NullSemanticsSQL})

	// 3. multiKeyFast (GROUP BY counter_id, user_id) — invoked directly so radix
	// cannot shadow its GroupRowSink implementation.
	runDirect := func(name string, plan *QueryPlan, execFn func(cp *CompiledPlan, stats *ExecutionStats) ([]Row, bool, error)) {
		t.Run(name, func(t *testing.T) {
			baseOpts := QueryOptions{Workers: 2, NullSemantics: NullSemanticsSQL}
			wantCP, err := Compile(colCol, nil, *plan, baseOpts)
			if err != nil {
				t.Fatalf("compile baseline: %v", err)
			}
			var wantStats ExecutionStats
			wantRows, used, err := execFn(wantCP, &wantStats)
			if err != nil || !used || len(wantRows) == 0 {
				t.Fatalf("%s baseline used=%v len=%d err=%v", name, used, len(wantRows), err)
			}

			var streamed []Row
			sinkOpts := baseOpts
			sinkOpts.GroupRowSink = func(r Row) error {
				saved := make([]Value, len(r.Values))
				for i := range r.Values {
					saved[i] = CloneValueOwned(r.Values[i])
				}
				streamed = append(streamed, Row{Columns: r.Columns, Values: saved})
				if len(r.Values) > 0 {
					r.Values[0] = Int64Value(-999999)
				}
				return nil
			}
			sinkCP, err := Compile(colCol, nil, *plan, sinkOpts)
			if err != nil {
				t.Fatalf("compile sink: %v", err)
			}
			var sinkStats ExecutionStats
			gotRows, used, err := execFn(sinkCP, &sinkStats)
			if err != nil || !used {
				t.Fatalf("%s sink used=%v err=%v", name, used, err)
			}
			if len(gotRows) != 0 {
				t.Fatalf("%s: expected 0 retained rows, got %d", name, len(gotRows))
			}
			assertRowsEqualUnordered(t, name, streamed, wantRows)

			var errCalls atomic.Int64
			errOpts := baseOpts
			errOpts.GroupRowSink = func(_ Row) error {
				errCalls.Add(1)
				return sentinel
			}
			errCP, err := Compile(colCol, nil, *plan, errOpts)
			if err != nil {
				t.Fatalf("compile err: %v", err)
			}
			var errStats ExecutionStats
			_, errUsed, execErr := execFn(errCP, &errStats)
			if !errUsed {
				t.Fatalf("%s: expected used=true on sink error", name)
			}
			if !errors.Is(execErr, sentinel) {
				t.Fatalf("%s: expected sentinel error, got %v", name, execErr)
			}
			if errCalls.Load() != 1 {
				t.Fatalf("%s: expected exactly 1 sink call on terminal error, got %d", name, errCalls.Load())
			}
		})
	}

	runDirect("multiKeyFast", &QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "counter_id", Expr: Field("counter_id")},
				{Name: "user_id", Expr: Field("user_id")},
			},
			Aggs: []AggSpec{
				{Name: "cnt", Op: AggCountStar},
				{Name: "s", Op: AggSum, Expr: Field("val")},
			},
		},
	}, func(cp *CompiledPlan, stats *ExecutionStats) ([]Row, bool, error) {
		return cp.tryExecColumnarMultiKeyGroupBy(ctx, 2, 0, 0, stats)
	})

	// 4. dictEval (GROUP BY dictionary string key with same-column dict-eval agg, includes NULL url rows)
	runDirect("dictEval", &QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "url", Expr: Field("url")},
			},
			Aggs: []AggSpec{
				{Name: "cnt", Op: AggCountStar},
				{Name: "avg_len", Op: AggAvg, Expr: Call("length", Field("url"))},
			},
		},
	}, func(cp *CompiledPlan, stats *ExecutionStats) ([]Row, bool, error) {
		return cp.tryExecColumnarDictEvalPartitioned(ctx, 2, 0, 0, stats)
	})

	// 4b. dictEval with NULL key + HAVING filtering out the NULL group row.
	runDirect("dictEval_NullKey_Having", &QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "url", Expr: Field("url")},
			},
			Aggs: []AggSpec{
				{Name: "cnt", Op: AggCountStar},
				{Name: "avg_len", Op: AggAvg, Expr: Call("length", Field("url"))},
			},
		},
		Having: IsNotNull(Field("url")),
	}, func(cp *CompiledPlan, stats *ExecutionStats) ([]Row, bool, error) {
		return cp.tryExecColumnarDictEvalPartitioned(ctx, 2, 0, 0, stats)
	})

	// 5. dictDistinct (GROUP BY dictionary string key with COUNT(DISTINCT int))
	dictDistBefore := dictDistinctPartExecHits.Load()
	runCase("dictDistinct", colCol, &QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "url", Expr: Field("url")},
			},
			Aggs: []AggSpec{
				{Name: "ips", Op: AggCountDistinct, Expr: Field("client_ip")},
				{Name: "cnt", Op: AggCountStar},
			},
		},
	}, func() bool {
		after := dictDistinctPartExecHits.Load()
		hit := after > dictDistBefore
		dictDistBefore = after
		return hit
	}, QueryOptions{Workers: 2, NullSemantics: NullSemanticsSQL})

	// 6. radix (single int64 key with scalar aggs, verify via radixTestHooks)
	var radixHit atomic.Bool
	prevHooks := radixTestHooks.Load()
	radixTestHooks.Store(&radixSpillTestHooks{
		onComplete: func(tel radixExecTelemetry) {
			if tel.usedRadix {
				radixHit.Store(true)
			}
		},
	})
	defer radixTestHooks.Store(prevHooks)
	runCase("radix", colCol, &QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "user_id", Expr: Field("user_id")},
			},
			Aggs: []AggSpec{
				{Name: "cnt", Op: AggCountStar},
				{Name: "s", Op: AggSum, Expr: Field("val")},
				{Name: "mx", Op: AggMax, Expr: Field("client_ip")},
			},
		},
	}, func() bool {
		return radixHit.Swap(false)
	}, QueryOptions{Workers: 2, NullSemantics: NullSemanticsSQL})
}

func TestFinalizeGroupedTuples_NoValueElemSizeDoubleCount(t *testing.T) {
	cp := &CompiledPlan{
		outputCols: []string{"k", "v"},
		opts: QueryOptions{
			MaxMemoryBytes: 1024,
			NullSemantics:  NullSemanticsSQL,
		},
	}
	// Each row has 2 int64 values: actual ValueApproxBytes sum is 2 * valueElemSize.
	// Previously emitGroupedRows double-counted it as 4 * valueElemSize.
	maxRowsThatFit := int(1024 / (2 * valueElemSize))
	if maxRowsThatFit < 2 {
		t.Fatalf("unexpected valueElemSize=%d", valueElemSize)
	}
	tuples := make([][]Value, maxRowsThatFit)
	for i := range tuples {
		tuples[i] = []Value{Int64Value(int64(i)), Int64Value(int64(i * 2))}
	}
	var stats ExecutionStats
	rows, err := cp.emitGroupedRows(context.Background(), tuples, &stats)
	if err != nil {
		t.Fatalf("expected %d rows (%d bytes) to fit in 1024-byte budget without double-count, got err: %v",
			maxRowsThatFit, int64(maxRowsThatFit)*2*valueElemSize, err)
	}
	if len(rows) != maxRowsThatFit {
		t.Fatalf("got %d rows, want %d", len(rows), maxRowsThatFit)
	}
	wantMem := int64(maxRowsThatFit) * 2 * valueElemSize
	if stats.MemoryBytesUsed != wantMem {
		t.Fatalf("MemoryBytesUsed = %d, want %d", stats.MemoryBytesUsed, wantMem)
	}
}

func TestStage2ValueCodec_RoundTripAndErrors(t *testing.T) {
	vals := []Value{
		MissingValue(),
		NullValue(),
		BoolValue(true),
		Int64Value(-42),
		MicroTimestampValue(1700000000123456),
		Uint64Value(1<<63 + 7),
		Float64Value(3.25),
		StringValue("hello"),
		{Kind: KindBytes, I64: 99, Bytes: []byte{1, 2, 3}},
		{Kind: KindDateTime, I64: 1700000000},
		ArrayValue([]Value{Int64Value(1), StringValue("a")}),
	}
	var buf []byte
	for _, v := range vals {
		var err error
		buf, err = EncodeStage2Value(buf, v)
		if err != nil {
			t.Fatalf("EncodeStage2Value(%#v): %v", v, err)
		}
	}
	pos := 0
	for i, want := range vals {
		got, used, err := DecodeStage2Value(buf[pos:])
		if err != nil {
			t.Fatalf("DecodeStage2Value[%d]: %v", i, err)
		}
		pos += used
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("round-trip[%d]: got %#v, want %#v", i, got, want)
		}
	}
	if pos != len(buf) {
		t.Fatalf("trailing bytes: pos=%d len=%d", pos, len(buf))
	}
	if _, err := EncodeStage2Value(nil, Value{Kind: ValueKind(250)}); err == nil {
		t.Fatalf("expected error encoding unknown ValueKind")
	}
	if _, _, err := DecodeStage2Value([]byte{250}); err == nil {
		t.Fatalf("expected error decoding unknown ValueKind")
	}
}

func TestGroupRowSink_DistinctDeepCopyProtectsDedup(t *testing.T) {
	// Duplicate rows containing string and array payloads: mutating the first
	// delivered Row's Bytes/Elems buffers inside GroupRowSink must NOT corrupt
	// distinctSeen (so the duplicate row must still be suppressed!).
	run := func(name string, emitFn func(cp *CompiledPlan) ([]Row, error)) {
		t.Run(name, func(t *testing.T) {
			var delivered []string
			cp := &CompiledPlan{
				outputCols: []string{"s", "arr"},
				plan:       QueryPlan{Distinct: true},
				opts: QueryOptions{
					MaxMemoryBytes: 64 << 10,
					NullSemantics:  NullSemanticsSQL,
					GroupRowSink: func(r Row) error {
						// Capture value before mutating backing buffers in place.
						s := string(r.Values[0].Bytes)
						a0 := r.Values[1].Elems[0].I64
						delivered = append(delivered, fmt.Sprintf("%s:%d", s, a0))
						// Corrupt backing buffers to verify deep copy protects distinctSeen.
						if len(r.Values[0].Bytes) > 0 {
							r.Values[0].Bytes[0] = 'Z'
						}
						if len(r.Values[1].Elems) > 0 {
							r.Values[1].Elems[0] = Int64Value(-999)
						}
						return nil
					},
				},
			}
			rows, err := emitFn(cp)
			if err != nil {
				t.Fatalf("%s failed: %v", name, err)
			}
			if len(rows) != 0 {
				t.Fatalf("%s: expected 0 retained rows, got %d", name, len(rows))
			}
			want := []string{"alpha:1", "beta:2"}
			if !reflect.DeepEqual(delivered, want) {
				t.Fatalf("%s: delivered=%v, want %v", name, delivered, want)
			}
		})
	}

	makeTuples := func() [][]Value {
		return [][]Value{
			{StringValue("alpha"), ArrayValue([]Value{Int64Value(1)})},
			{StringValue("alpha"), ArrayValue([]Value{Int64Value(1)})},
			{StringValue("beta"), ArrayValue([]Value{Int64Value(2)})},
			{StringValue("alpha"), ArrayValue([]Value{Int64Value(1)})},
		}
	}

	run("emitGroupedRows", func(cp *CompiledPlan) ([]Row, error) {
		return cp.emitGroupedRows(context.Background(), makeTuples(), &ExecutionStats{})
	})

	run("streamGroupedEntriesToSink", func(cp *CompiledPlan) ([]Row, error) {
		tups := makeTuples()
		return cp.streamGroupedEntriesToSink(
			context.Background(),
			len(tups),
			2,
			func(idx int, dst []Value) { copy(dst, tups[idx]) },
			func(idx int) []Value {
				out := make([]Value, len(tups[idx]))
				for i := range out {
					out[i] = CloneValueOwned(tups[idx][i])
				}
				return out
			},
			64<<10,
			&ExecutionStats{},
		)
	})
}

func TestGroupRowSink_NoRetryOrFallbackAfterDelivery(t *testing.T) {
	_, _, colCol, cleanup := openGroupRowSinkTestFixture(t, 2, 128)
	defer cleanup()

	ctx := context.Background()

	// 1. Dispatcher (execColumnarGroupBy via Compile+Execute) must NOT retry or
	// fall back when GroupRowSink returns ErrMemoryLimitExceeded or
	// ErrColumnQueryPlanUnsupported after invoking the sink.
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"mem_limit_error", ErrMemoryLimitExceeded},
		{"plan_unsupported_error", collections.ErrColumnQueryPlanUnsupported},
	} {
		t.Run("dispatcher_"+tc.name, func(t *testing.T) {
			var calls atomic.Int64
			cp, err := Compile(colCol, nil, QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "user_id", Expr: Field("user_id")}},
					Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
				},
			}, QueryOptions{
				Workers:        2,
				MaxMemoryBytes: 8 << 20,
				NullSemantics:  NullSemanticsSQL,
				GroupRowSink: func(_ Row) error {
					calls.Add(1)
					return tc.err
				},
			})
			if err != nil {
				t.Fatalf("compile: %v", err)
			}
			_, execErr := cp.Execute(ctx)
			if !errors.Is(execErr, tc.err) {
				t.Fatalf("expected %v, got %v", tc.err, execErr)
			}
			if calls.Load() != 1 {
				t.Fatalf("expected exactly 1 sink call without fallback/retry, got %d", calls.Load())
			}
		})
	}

	// 2. tryExecColumnarDictEvalPartitioned must NOT retry with allowDictRef=false
	// once GroupRowSink has been invoked and returns ErrMemoryLimitExceeded.
	t.Run("dictEval_no_dictRef_retry_after_sink", func(t *testing.T) {
		var calls atomic.Int64
		cp, err := Compile(colCol, nil, QueryPlan{
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{{Name: "url", Expr: Field("url")}},
				Aggs: []AggSpec{
					{Name: "cnt", Op: AggCountStar},
					{Name: "avg_len", Op: AggAvg, Expr: Call("length", Field("url"))},
				},
			},
		}, QueryOptions{
			Workers:        2,
			MaxMemoryBytes: 8 << 20,
			NullSemantics:  NullSemanticsSQL,
			GroupRowSink: func(_ Row) error {
				calls.Add(1)
				return ErrMemoryLimitExceeded
			},
		})
		if err != nil {
			t.Fatalf("compile: %v", err)
		}
		_, used, execErr := cp.tryExecColumnarDictEvalPartitioned(ctx, 2, 8<<20, 0, &ExecutionStats{})
		if !used {
			t.Fatalf("expected used=true")
		}
		if !errors.Is(execErr, ErrMemoryLimitExceeded) {
			t.Fatalf("expected ErrMemoryLimitExceeded, got %v", execErr)
		}
		if calls.Load() != 1 {
			t.Fatalf("expected exactly 1 sink call without dictRef retry, got %d", calls.Load())
		}
	})

	// 3. Pair-hash COUNT(DISTINCT) path must NOT retry spill or fall back to
	// unsupported-plan fallback once GroupRowSink has been invoked.
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"mem_limit_error", ErrMemoryLimitExceeded},
		{"plan_unsupported_error", collections.ErrColumnQueryPlanUnsupported},
	} {
		t.Run("pairHash_"+tc.name, func(t *testing.T) {
			var calls atomic.Int64
			cp, err := Compile(colCol, nil, QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "counter_id", Expr: Field("counter_id")}},
					Aggs: []AggSpec{
						{Name: "ips", Op: AggCountDistinct, Expr: Field("client_ip")},
						{Name: "cnt", Op: AggCountStar},
					},
				},
			}, QueryOptions{
				Workers:        2,
				MaxMemoryBytes: 8 << 20,
				NullSemantics:  NullSemanticsSQL,
				GroupRowSink: func(_ Row) error {
					calls.Add(1)
					return tc.err
				},
			})
			if err != nil {
				t.Fatalf("compile: %v", err)
			}
			_, execErr := cp.Execute(ctx)
			if !errors.Is(execErr, tc.err) {
				t.Fatalf("expected %v, got %v", tc.err, execErr)
			}
			if calls.Load() != 1 {
				t.Fatalf("expected exactly 1 sink call on pairHash without retry/fallback, got %d", calls.Load())
			}
		})
	}
}
