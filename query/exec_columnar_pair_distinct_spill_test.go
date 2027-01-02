package query

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"treedb.dev"
	"treedb.dev/collections"
)

func cb1b1OpenTestCollection(t *testing.T, totalRows int, includeNulls bool, hotKey bool) (*collections.CollectionManager, *collections.Collection, func()) {
	t.Helper()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "UserID", "path": "UserID", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "CounterID", "path": "CounterID", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "ClientIP", "path": "ClientIP", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "URLRegionID", "path": "URLRegionID", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "URLHash", "path": "URLHash", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "Bytes", "path": "Bytes", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "URL", "path": "URL", "value_type": "string", "nullable": true, "dictionary": true, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		_ = d.Close()
		cleanup()
		t.Fatalf("unmarshal options: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "cb1b1_hits", Options: colOpts}); err != nil {
		_ = d.Close()
		cleanup()
		t.Fatalf("create collection: %v", err)
	}
	col, err := mgr.OpenCollection("cb1b1_hits")
	if err != nil {
		_ = d.Close()
		cleanup()
		t.Fatalf("open collection: %v", err)
	}

	const batchSize = 5000
	ctx := context.Background()
	for base := 0; base < totalRows; base += batchSize {
		n := batchSize
		if base+n > totalRows {
			n = totalRows - base
		}
		ids := make([][]byte, n)
		docs := make([][]byte, n)
		for i := 0; i < n; i++ {
			r := base + i
			ids[i] = []byte(fmt.Sprintf("r-%07d", r))
			userID := int64((r * 13) % 4096)
			counterID := int64((r * 7) % 1024)
			clientIP := int64((r * 17) % 20000)
			urlRegionID := int64((r * 3) % 64)
			urlHash := int64((r * 19) % 2048)
			bytesVal := int64((r % 500) + 1)
			urlVal := fmt.Sprintf("https://example.org/p/%d/item/%d", r%3000, r%17)
			if hotKey {
				userID = 42
				counterID = 42
				clientIP = int64(r) // all distinct to force hot-key value-hash sub-splitting
				urlVal = fmt.Sprintf("https://hot.example.org/u/%d", r)
			}
			if includeNulls && r%97 == 0 {
				docs[i] = []byte(fmt.Sprintf(`{"UserID":null,"CounterID":%d,"ClientIP":%d,"URLRegionID":null,"URLHash":%d,"Bytes":%d,"URL":null}`,
					counterID, clientIP, urlHash, bytesVal))
				continue
			}
			if includeNulls && r%89 == 0 {
				docs[i] = []byte(fmt.Sprintf(`{"UserID":%d,"CounterID":%d,"ClientIP":null,"URLRegionID":%d,"URLHash":%d,"Bytes":%d,"URL":"%s"}`,
					userID, counterID, urlRegionID, urlHash, bytesVal, urlVal))
				continue
			}
			docs[i] = []byte(fmt.Sprintf(`{"UserID":%d,"CounterID":%d,"ClientIP":%d,"URLRegionID":%d,"URLHash":%d,"Bytes":%d,"URL":"%s"}`,
				userID, counterID, clientIP, urlRegionID, urlHash, bytesVal, urlVal))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			_ = d.Close()
			cleanup()
			t.Fatalf("insert batch: %v", err)
		}
	}
	if _, err := col.ColumnStoreCompact(ctx, collections.ColumnStoreCompactOptions{}); err != nil {
		_ = d.Close()
		cleanup()
		t.Fatalf("compact columnar: %v", err)
	}
	return mgr, col, func() {
		_ = d.Close()
		cleanup()
	}
}

func cb1b1CanonicalRowKey(row Row) string {
	var b strings.Builder
	for i, v := range row.Values {
		if i > 0 {
			b.WriteByte('|')
		}
		switch v.Kind {
		case KindNull:
			b.WriteString("NULL")
		case KindInt64:
			fmt.Fprintf(&b, "I:%d", v.I64)
		case KindFloat64:
			// IEEE-754 / SQL MIN/MAX treat -0.0 and +0.0 as equal, so the
			// sign of zero depends on merge order; normalize for canonical compare.
			f := v.F64
			if f == 0 {
				f = 0
			}
			fmt.Fprintf(&b, "F:%g", f)
		case KindString:
			b.WriteString("S:")
			b.Write(v.Bytes)
		case KindBool:
			fmt.Fprintf(&b, "B:%t", v.Bool)
		default:
			fmt.Fprintf(&b, "?%d", v.Kind)
		}
	}
	return b.String()
}

func cb1b1AssertRowsUnorderedEqual(t *testing.T, label string, got, want []Row) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: row count = %d, want %d", label, len(got), len(want))
	}
	gk := make([]string, len(got))
	wk := make([]string, len(want))
	for i := range got {
		gk[i] = cb1b1CanonicalRowKey(got[i])
	}
	for i := range want {
		wk[i] = cb1b1CanonicalRowKey(want[i])
	}
	sort.Strings(gk)
	sort.Strings(wk)
	for i := range gk {
		if gk[i] != wk[i] {
			t.Fatalf("%s: mismatch at sorted row %d:\n  got:  %s\n  want: %s", label, i, gk[i], wk[i])
		}
	}
}

func cb1b1AssertRowsOrderedEqual(t *testing.T, label string, got, want []Row) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: row count = %d, want %d", label, len(got), len(want))
	}
	for i := range got {
		gk := cb1b1CanonicalRowKey(got[i])
		wk := cb1b1CanonicalRowKey(want[i])
		if gk != wk {
			t.Fatalf("%s: mismatch at row %d:\n  got:  %s\n  want: %s", label, i, gk, wk)
		}
	}
}

func cb1b1InstallSpillHooks(t *testing.T) (dirs *[]string, mu *sync.Mutex, lastTel *atomic.Pointer[pairDistinctSpillTelemetry]) {
	t.Helper()
	var (
		m    sync.Mutex
		ds   []string
		telP atomic.Pointer[pairDistinctSpillTelemetry]
	)
	prev := pairDistinctSpillHooks.Load()
	pairDistinctSpillHooks.Store(&pairDistinctSpillTestHooks{
		onSpillDir: func(dir string) {
			m.Lock()
			ds = append(ds, dir)
			m.Unlock()
		},
		onComplete: func(st pairDistinctSpillTelemetry) {
			cp := st
			telP.Store(&cp)
		},
	})
	t.Cleanup(func() {
		pairDistinctSpillHooks.Store(prev)
		m.Lock()
		defer m.Unlock()
		for _, dir := range ds {
			if _, err := os.Stat(dir); err == nil {
				t.Errorf("leaked spill temp dir: %s", dir)
			}
		}
	})
	return &ds, &m, &telP
}

func TestPairHashCountDistinctSpill_ParityTightBudgetAndCleanup(t *testing.T) {
	const totalRows = 52000
	mgr, col, cleanup := cb1b1OpenTestCollection(t, totalRows, true, false)
	defer cleanup()

	ctx := context.Background()

	cases := []struct {
		name    string
		plan    QueryPlan
		ordered bool
		useSink bool
	}{
		{
			name: "Q099_SingleInt64Key_CountDistinctClientIP_CountStar",
			plan: QueryPlan{
				CollectionName: "cb1b1_hits",
				GroupBy: &GroupBySpec{
					// CounterID has 1,024 distinct groups so full materialized
					// []Row fits under 512 KiB while 52k pairs spill to disk.
					Keys: []NamedExpr{{Name: "CounterID", Expr: Field("CounterID")}},
					Aggs: []AggSpec{
						{Name: "ips", Op: AggCountDistinct, Expr: Field("ClientIP")},
						{Name: "cnt", Op: AggCountStar},
					},
				},
			},
		},
		{
			name: "Q011_Int64Key_StringCountDistinctURL_OrderLimit5",
			plan: QueryPlan{
				CollectionName: "cb1b1_hits",
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "CounterID", Expr: Field("CounterID")}},
					Aggs: []AggSpec{
						{Name: "urls", Op: AggCountDistinct, Expr: Field("URL")},
						{Name: "cnt", Op: AggCountStar},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("urls"), Desc: true},
					{Expr: Field("CounterID"), Desc: false},
				},
				Limit: 5,
			},
			ordered: true,
		},
		{
			name: "Q034_MultiKey_RegionURLHash_CountDistinctUserID_Siblings",
			plan: QueryPlan{
				CollectionName: "cb1b1_hits",
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "URLRegionID", Expr: Field("URLRegionID")},
						{Name: "URLHash", Expr: Field("URLHash")},
					},
					Aggs: []AggSpec{
						{Name: "users", Op: AggCountDistinct, Expr: Field("UserID")},
						{Name: "cnt", Op: AggCountStar},
						{Name: "sum_b", Op: AggSum, Expr: Field("Bytes")},
						{Name: "min_b", Op: AggMin, Expr: Field("Bytes")},
						{Name: "max_b", Op: AggMax, Expr: Field("Bytes")},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("users"), Desc: true},
					{Expr: Field("URLRegionID"), Desc: false},
					{Expr: Field("URLHash"), Desc: false},
				},
				Limit: 25,
			},
			ordered: true,
		},
		{
			name: "HavingAndTopK_CountDistinctClientIP",
			plan: QueryPlan{
				CollectionName: "cb1b1_hits",
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "UserID", Expr: Field("UserID")}},
					Aggs: []AggSpec{
						{Name: "ips", Op: AggCountDistinct, Expr: Field("ClientIP")},
						{Name: "cnt", Op: AggCountStar},
					},
				},
				Having: Gte(Field("ips"), Lit(Int64Value(10))),
				OrderBy: []OrderBySpec{
					{Expr: Field("ips"), Desc: true},
					{Expr: Field("UserID"), Desc: false},
				},
				Limit: 5,
			},
			ordered: true,
		},
		{
			name: "GroupRowSink_Streaming_ZeroRetainedRows",
			plan: QueryPlan{
				CollectionName: "cb1b1_hits",
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "UserID", Expr: Field("UserID")}},
					Aggs: []AggSpec{
						{Name: "ips", Op: AggCountDistinct, Expr: Field("ClientIP")},
						{Name: "cnt", Op: AggCountStar},
					},
				},
			},
			useSink: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			refCP, err := Compile(col, mgr, tc.plan, QueryOptions{
				NullSemantics:  NullSemanticsSQL,
				Workers:        1,
				MaxMemoryBytes: 256 << 20,
			})
			if err != nil {
				t.Fatalf("compile ref: %v", err)
			}
			refRes, err := refCP.Execute(ctx)
			if err != nil {
				t.Fatalf("exec ref: %v", err)
			}
			if len(refRes.Rows) == 0 {
				t.Fatalf("expected non-empty reference result")
			}

			for _, workers := range []int{1, 4} {
				t.Run(fmt.Sprintf("w%d_512KiB", workers), func(t *testing.T) {
					_, _, telP := cb1b1InstallSpillHooks(t)
					const budget = 512 << 10
					opts := QueryOptions{
						NullSemantics:  NullSemanticsSQL,
						Workers:        workers,
						MaxMemoryBytes: budget,
					}
					var sinkRows []Row
					if tc.useSink {
						opts.GroupRowSink = func(r Row) error {
							sinkRows = append(sinkRows, r)
							return nil
						}
					}
					cp, err := Compile(col, mgr, tc.plan, opts)
					if err != nil {
						t.Fatalf("compile: %v", err)
					}
					res, err := cp.Execute(ctx)
					if err != nil {
						t.Fatalf("exec under 512 KiB budget: %v", err)
					}
					tel := telP.Load()
					if tel == nil || tel.spilledBytes <= 0 {
						t.Fatalf("expected disk spill telemetry (>0 bytes), got %+v", tel)
					}
					if tc.useSink {
						if len(res.Rows) != 0 {
							t.Fatalf("expected 0 retained QueryResult.Rows with GroupRowSink, got %d", len(res.Rows))
						}
						if tel.sinkRows != int64(len(refRes.Rows)) {
							t.Fatalf("sinkRows=%d, want %d", tel.sinkRows, len(refRes.Rows))
						}
						cb1b1AssertRowsUnorderedEqual(t, tc.name, sinkRows, refRes.Rows)
						return
					}
					if tc.ordered {
						cb1b1AssertRowsOrderedEqual(t, tc.name, res.Rows, refRes.Rows)
					} else {
						cb1b1AssertRowsUnorderedEqual(t, tc.name, res.Rows, refRes.Rows)
					}
				})
			}
		})
	}
}

func TestPairHashCountDistinctSpill_HotKeyValueSubSplit(t *testing.T) {
	const totalRows = 25000
	mgr, col, cleanup := cb1b1OpenTestCollection(t, totalRows, false, true)
	defer cleanup()

	ctx := context.Background()
	for _, valCol := range []string{"ClientIP", "URL"} {
		t.Run(valCol, func(t *testing.T) {
			_, _, telP := cb1b1InstallSpillHooks(t)
			plan := QueryPlan{
				CollectionName: "cb1b1_hits",
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "UserID", Expr: Field("UserID")}},
					Aggs: []AggSpec{
						{Name: "d", Op: AggCountDistinct, Expr: Field(valCol)},
						{Name: "cnt", Op: AggCountStar},
					},
				},
			}
			cp, err := Compile(col, mgr, plan, QueryOptions{
				NullSemantics:  NullSemanticsSQL,
				Workers:        2,
				MaxMemoryBytes: 256 << 10,
			})
			if err != nil {
				t.Fatalf("compile: %v", err)
			}
			res, err := cp.Execute(ctx)
			if err != nil {
				t.Fatalf("exec hot key (%s): %v", valCol, err)
			}
			if len(res.Rows) != 1 {
				t.Fatalf("rows = %d, want 1", len(res.Rows))
			}
			if gotD := res.Rows[0].Values[1].I64; gotD != totalRows {
				t.Fatalf("distinct(%s) = %d, want %d", valCol, gotD, totalRows)
			}
			if gotC := res.Rows[0].Values[2].I64; gotC != totalRows {
				t.Fatalf("count(*) = %d, want %d", gotC, totalRows)
			}
			if tel := telP.Load(); tel == nil || tel.spilledBytes <= 0 {
				t.Fatalf("expected spill for hot key %s, got %+v", valCol, tel)
			}
		})
	}
}

func TestPairHashCountDistinctSpill_TinyBudgetFailClosedAndCancelCleanup(t *testing.T) {
	const totalRows = 20000
	mgr, col, cleanup := cb1b1OpenTestCollection(t, totalRows, false, false)
	defer cleanup()

	plan := QueryPlan{
		CollectionName: "cb1b1_hits",
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "UserID", Expr: Field("UserID")}},
			Aggs: []AggSpec{
				{Name: "ips", Op: AggCountDistinct, Expr: Field("ClientIP")},
				{Name: "cnt", Op: AggCountStar},
			},
		},
	}

	// < 32 KiB must fail closed with ErrMemoryLimitExceeded and never spill.
	t.Run("FailClosedUnder32KiB", func(t *testing.T) {
		dirs, mu, _ := cb1b1InstallSpillHooks(t)
		cp, err := Compile(col, mgr, plan, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        2,
			MaxMemoryBytes: 16 << 10,
		})
		if err != nil {
			t.Fatalf("compile: %v", err)
		}
		_, err = cp.Execute(context.Background())
		if !errors.Is(err, ErrMemoryLimitExceeded) {
			t.Fatalf("expected ErrMemoryLimitExceeded for 16 KiB budget, got %v", err)
		}
		mu.Lock()
		nDirs := len(*dirs)
		mu.Unlock()
		if nDirs != 0 {
			t.Fatalf("expected 0 spill dirs created under 32 KiB fail-closed budget, got %d", nDirs)
		}
	})

	// Cancel mid-spill via onSpillDir hook and verify temp dir is deleted.
	t.Run("CancelMidSpillCleansTempDirs", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var (
			mu   sync.Mutex
			dirs []string
		)
		prev := pairDistinctSpillHooks.Load()
		pairDistinctSpillHooks.Store(&pairDistinctSpillTestHooks{
			onSpillDir: func(dir string) {
				mu.Lock()
				dirs = append(dirs, dir)
				mu.Unlock()
				cancel()
			},
		})
		defer pairDistinctSpillHooks.Store(prev)

		cp, err := Compile(col, mgr, plan, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        2,
			MaxMemoryBytes: 256 << 10,
		})
		if err != nil {
			t.Fatalf("compile: %v", err)
		}
		_, err = cp.Execute(ctx)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled mid-spill, got %v", err)
		}
		mu.Lock()
		recorded := append([]string(nil), dirs...)
		mu.Unlock()
		if len(recorded) == 0 {
			t.Fatal("expected at least one spill dir to be created before cancel")
		}
		for _, dir := range recorded {
			if _, statErr := os.Stat(dir); statErr == nil {
				t.Fatalf("leaked spill dir after cancel: %s", dir)
			}
		}
	})
}

func cb1b1OpenEdgeCaseCollection(t *testing.T) (*collections.CollectionManager, *collections.Collection, func()) {
	t.Helper()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "StrKey", "path": "StrKey", "value_type": "string", "nullable": true, "dictionary": true, "owner": "typed_column_part"},
				{"name": "StrVal", "path": "StrVal", "value_type": "string", "nullable": true, "dictionary": true, "owner": "typed_column_part"},
				{"name": "IntKey", "path": "IntKey", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "IntVal", "path": "IntVal", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "BigNum", "path": "BigNum", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "FltVal", "path": "FltVal", "value_type": "double", "nullable": true, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		_ = d.Close()
		cleanup()
		t.Fatalf("unmarshal options: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "cb1b1_edge", Options: colOpts}); err != nil {
		_ = d.Close()
		cleanup()
		t.Fatalf("create collection: %v", err)
	}
	col, err := mgr.OpenCollection("cb1b1_edge")
	if err != nil {
		_ = d.Close()
		cleanup()
		t.Fatalf("open collection: %v", err)
	}

	const totalRows = 25000
	ids := make([][]byte, 0, totalRows)
	docs := make([][]byte, 0, totalRows)
	for r := 0; r < totalRows; r++ {
		ids = append(ids, []byte(fmt.Sprintf("e-%05d", r)))
		bigNum := int64(math.MaxInt64 - 10)
		if r%2 == 1 {
			bigNum = int64(math.MaxInt64 - 5)
		}
		if r >= 2000 && r < 2200 {
			bigNum = int64(math.MinInt64 + 3)
		}
		flt := float64(r%17) * 0.5
		if r%13 == 0 {
			flt = math.Copysign(0, -1) // -0.0
		}
		intVal := (r * 17) % 1500
		switch r % 10 {
		case 0:
			// Explicit NULL StrKey and NULL StrVal.
			docs = append(docs, []byte(fmt.Sprintf(`{"StrKey":null,"StrVal":null,"IntKey":1,"IntVal":%d,"BigNum":%d,"FltVal":%g}`, intVal, bigNum, flt)))
		case 1:
			// Missing StrKey and Missing StrVal.
			docs = append(docs, []byte(fmt.Sprintf(`{"IntKey":2,"IntVal":%d,"BigNum":%d,"FltVal":%g}`, intVal, bigNum, flt)))
		case 2:
			// Empty string "" for both StrKey and StrVal (must stay distinct from NULL!).
			docs = append(docs, []byte(fmt.Sprintf(`{"StrKey":"","StrVal":"","IntKey":3,"IntVal":%d,"BigNum":%d,"FltVal":%g}`, intVal, bigNum, flt)))
		case 3:
			// Non-empty StrKey with empty StrVal.
			docs = append(docs, []byte(fmt.Sprintf(`{"StrKey":"k-%d","StrVal":"","IntKey":%d,"IntVal":%d,"BigNum":%d,"FltVal":null}`, r%200, r%200, intVal, bigNum)))
		case 4:
			// Empty StrKey with non-empty StrVal.
			docs = append(docs, []byte(fmt.Sprintf(`{"StrKey":"","StrVal":"v-%d","IntKey":%d,"IntVal":%d,"BigNum":%d,"FltVal":%g}`, r%500, r%200, intVal, bigNum, flt)))
		default:
			docs = append(docs, []byte(fmt.Sprintf(`{"StrKey":"k-%d","StrVal":"v-%d","IntKey":%d,"IntVal":%d,"BigNum":%d,"FltVal":%g}`, r%200, r%500, r%200, intVal, bigNum, flt)))
		}
	}
	ctx := context.Background()
	if _, err := col.InsertBatch(ids, docs); err != nil {
		_ = d.Close()
		cleanup()
		t.Fatalf("insert edge rows: %v", err)
	}
	if _, err := col.ColumnStoreCompact(ctx, collections.ColumnStoreCompactOptions{}); err != nil {
		_ = d.Close()
		cleanup()
		t.Fatalf("compact edge rows: %v", err)
	}
	return mgr, col, func() {
		_ = d.Close()
		cleanup()
	}
}

func TestPairHashCountDistinctSpill_EdgeCasesParity(t *testing.T) {
	mgr, col, cleanup := cb1b1OpenEdgeCaseCollection(t)
	defer cleanup()
	ctx := context.Background()

	// Disable dictDistinctPart so nullable singleStrK hits execColumnarPairHashCountDistinct
	// and execColumnarPairDistinctSpill directly.
	prevDisable := dictDistinctPartForceDisable.Swap(true)
	defer dictDistinctPartForceDisable.Store(prevDisable)

	t.Run("NullableSingleStrK_AndEmptyStringDistinctFromNull", func(t *testing.T) {
		plan := QueryPlan{
			CollectionName: "cb1b1_edge",
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{{Name: "StrKey", Expr: Field("StrKey")}},
				Aggs: []AggSpec{
					{Name: "d", Op: AggCountDistinct, Expr: Field("IntVal")},
					{Name: "cnt", Op: AggCountStar},
				},
			},
		}
		refCP, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 1, MaxMemoryBytes: 64 << 20})
		if err != nil {
			t.Fatalf("compile ref: %v", err)
		}
		refRes, err := refCP.Execute(ctx)
		if err != nil {
			t.Fatalf("exec ref: %v", err)
		}
		var sawNull, sawEmpty bool
		for _, row := range refRes.Rows {
			if row.Values[0].Kind == KindNull {
				sawNull = true
				// r%10 == 0 (2500 NULL) + r%10 == 1 (2500 Missing) = 5000 rows.
				if row.Values[2].I64 != 5000 {
					t.Fatalf("ref NULL group count = %d, want 5000", row.Values[2].I64)
				}
			} else if row.Values[0].Kind == KindString && len(row.Values[0].Bytes) == 0 {
				sawEmpty = true
				// r%10 == 2 (2500) + r%10 == 4 (2500) = 5000 rows.
				if row.Values[2].I64 != 5000 {
					t.Fatalf("ref empty-string group count = %d, want 5000", row.Values[2].I64)
				}
			}
		}
		if !sawNull || !sawEmpty {
			t.Fatalf("expected both NULL and empty-string groups (sawNull=%v sawEmpty=%v)", sawNull, sawEmpty)
		}

		_, _, telP := cb1b1InstallSpillHooks(t)
		cp, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2, MaxMemoryBytes: 128 << 10})
		if err != nil {
			t.Fatalf("compile spill: %v", err)
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("exec spill: %v", err)
		}
		if tel := telP.Load(); tel == nil || tel.spilledBytes <= 0 {
			t.Fatalf("expected spill telemetry, got %+v", tel)
		}
		cb1b1AssertRowsUnorderedEqual(t, "NullableSingleStrK", res.Rows, refRes.Rows)
	})

	t.Run("EmptyStringVsNullDistinctValues", func(t *testing.T) {
		plan := QueryPlan{
			CollectionName: "cb1b1_edge",
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{{Name: "IntKey", Expr: Field("IntKey")}},
				Aggs: []AggSpec{
					{Name: "d_str", Op: AggCountDistinct, Expr: Field("StrVal")},
					{Name: "cnt", Op: AggCountStar},
				},
			},
		}
		refCP, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 1, MaxMemoryBytes: 64 << 20})
		if err != nil {
			t.Fatalf("compile ref: %v", err)
		}
		refRes, err := refCP.Execute(ctx)
		if err != nil {
			t.Fatalf("exec ref: %v", err)
		}
		_, _, telP := cb1b1InstallSpillHooks(t)
		cp, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2, MaxMemoryBytes: 256 << 10})
		if err != nil {
			t.Fatalf("compile spill: %v", err)
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("exec spill: %v", err)
		}
		if tel := telP.Load(); tel == nil || tel.spilledBytes <= 0 {
			t.Fatalf("expected spill telemetry, got %+v", tel)
		}
		cb1b1AssertRowsUnorderedEqual(t, "EmptyStringVsNullDistinctValues", res.Rows, refRes.Rows)
		// Group IntKey=3 only ever has StrVal="" (non-NULL), so COUNT(DISTINCT StrVal) == 1.
		// Group IntKey=1 only ever has StrVal=NULL, so COUNT(DISTINCT StrVal) == 0.
		var sawKey1, sawKey3 bool
		for _, row := range res.Rows {
			if row.Values[0].I64 == 1 {
				sawKey1 = true
				if row.Values[1].I64 != 0 {
					t.Fatalf("IntKey=1 (all NULL StrVal) distinct = %d, want 0", row.Values[1].I64)
				}
			}
			if row.Values[0].I64 == 3 {
				sawKey3 = true
				if row.Values[1].I64 != 1 {
					t.Fatalf("IntKey=3 (all empty StrVal) distinct = %d, want 1", row.Values[1].I64)
				}
			}
		}
		if !sawKey1 || !sawKey3 {
			t.Fatalf("expected IntKey 1 and 3 (sawKey1=%v sawKey3=%v)", sawKey1, sawKey3)
		}
	})

	t.Run("FloatSiblings_And_Int64SumOverflowExactString", func(t *testing.T) {
		plan := QueryPlan{
			CollectionName: "cb1b1_edge",
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{{Name: "IntKey", Expr: Field("IntKey")}},
				Aggs: []AggSpec{
					{Name: "d", Op: AggCountDistinct, Expr: Field("IntVal")},
					{Name: "f_sum", Op: AggSum, Expr: Field("FltVal")},
					{Name: "f_avg", Op: AggAvg, Expr: Field("FltVal")},
					{Name: "f_min", Op: AggMin, Expr: Field("FltVal")},
					{Name: "f_max", Op: AggMax, Expr: Field("FltVal")},
					{Name: "big_sum", Op: AggSum, Expr: Field("BigNum")},
				},
			},
		}
		refCP, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, ExactIntSumString: true, Workers: 1, MaxMemoryBytes: 64 << 20})
		if err != nil {
			t.Fatalf("compile ref: %v", err)
		}
		refRes, err := refCP.Execute(ctx)
		if err != nil {
			t.Fatalf("exec ref: %v", err)
		}
		_, _, telP := cb1b1InstallSpillHooks(t)
		cp, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, ExactIntSumString: true, Workers: 2, MaxMemoryBytes: 256 << 10})
		if err != nil {
			t.Fatalf("compile spill: %v", err)
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("exec spill: %v", err)
		}
		if tel := telP.Load(); tel == nil || tel.spilledBytes <= 0 {
			t.Fatalf("expected spill telemetry, got %+v", tel)
		}
		cb1b1AssertRowsUnorderedEqual(t, "FloatAndOverflow", res.Rows, refRes.Rows)
	})

	t.Run("UseDirectLimitOffset_NoOrderByNoHaving", func(t *testing.T) {
		plan := QueryPlan{
			CollectionName: "cb1b1_edge",
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{{Name: "IntKey", Expr: Field("IntKey")}},
				Aggs: []AggSpec{
					{Name: "d", Op: AggCountDistinct, Expr: Field("IntVal")},
					{Name: "cnt", Op: AggCountStar},
				},
			},
			Offset: 5,
			Limit:  10,
		}
		fullPlan := QueryPlan{
			CollectionName: "cb1b1_edge",
			GroupBy:        plan.GroupBy,
		}
		refCP, err := Compile(col, mgr, fullPlan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 1, MaxMemoryBytes: 64 << 20})
		if err != nil {
			t.Fatalf("compile full ref: %v", err)
		}
		refRes, err := refCP.Execute(ctx)
		if err != nil {
			t.Fatalf("exec full ref: %v", err)
		}
		wantByKey := make(map[int64]string, len(refRes.Rows))
		for _, r := range refRes.Rows {
			wantByKey[r.Values[0].I64] = cb1b1CanonicalRowKey(r)
		}

		_, _, telP := cb1b1InstallSpillHooks(t)
		cp, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2, MaxMemoryBytes: 32 << 10})
		if err != nil {
			t.Fatalf("compile direct lim: %v", err)
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("exec direct lim: %v", err)
		}
		if tel := telP.Load(); tel == nil || tel.spilledBytes <= 0 {
			t.Fatalf("expected spill telemetry, got %+v", tel)
		}
		if len(res.Rows) != 10 {
			t.Fatalf("direct limit/offset rows = %d, want 10", len(res.Rows))
		}
		seen := make(map[int64]bool, len(res.Rows))
		for _, r := range res.Rows {
			k := r.Values[0].I64
			if seen[k] {
				t.Fatalf("duplicate key %d in direct limit/offset output", k)
			}
			seen[k] = true
			if got := cb1b1CanonicalRowKey(r); got != wantByKey[k] {
				t.Fatalf("mismatch for key %d:\n  got:  %s\n  want: %s", k, got, wantByKey[k])
			}
		}
	})
}

func TestPairHashCountDistinctSpill_FloatNaNAndOverflowFallback(t *testing.T) {
	// Test direct float NaN/-0.0 and float-overflow fallback directly through
	// execColumnarPairDistinctSpill's sibling merge path.
	schema := pairDistSpillSchema{
		sibKinds:    []siblingAggKind{sibKindFloat64, sibKindFloat64, sibKindFloat64},
		numSib:      3,
		siblingAggs: []distinctSiblingAggSpec{{aggIdx: 0, op: AggSum}, {aggIdx: 1, op: AggMin}, {aggIdx: 2, op: AggMax}},
		sem:         NullSemanticsSQL,
	}
	var cur, peak atomic.Int64
	mem := pairDistMemTracker{cur: &cur, peak: &peak, maxMem: 64 << 10}

	encodePair := func(aggs []typedAggAccum) []byte {
		b, err := schema.encodeSibAggs(nil, aggs, nil)
		if err != nil {
			t.Fatalf("encodeSibAggs: %v", err)
		}
		return b
	}

	// NaN + -0.0 merge semantics.
	var a1, a2, a3 typedAggAccum
	a1.count = 1
	a1.setFloatSum(math.Copysign(0, -1))
	a1.setFloatAbsSum(0)
	a2.count = 1
	a2.setFloatExt(math.NaN())
	a2.hasNaN = true
	a3.count = 1
	a3.setFloatExt(1.5)
	raw1 := encodePair([]typedAggAccum{a1, a2, a3})
	dst := make([]typedAggAccum, 3)
	safe, err := schema.mergeSibRaw(raw1, dst, nil, mem)
	if err != nil || !safe {
		t.Fatalf("merge NaN/-0.0 failed: safe=%v err=%v", safe, err)
	}
	if !dst[1].hasNaN || !math.IsNaN(dst[1].floatExt()) {
		t.Fatalf("expected MIN to preserve NaN, got %+v", dst[1])
	}
	if dst[0].floatSum() != 0 {
		t.Fatalf("expected SUM(-0.0) == 0, got %v", dst[0].floatSum())
	}
	// Verify spill wire encoding preserves raw IEEE-754 -0.0 sign bit losslessly.
	if gotBits := math.Float64frombits(binary.LittleEndian.Uint64(raw1[8:16])); !math.Signbit(gotBits) {
		t.Fatalf("expected spill wire encoding to preserve -0.0 sign bit, got %v", gotBits)
	}

	// Overflow > maxSafeFloatPartSum triggers safe=false fallback cleanly.
	var big typedAggAccum
	big.count = 1
	big.setFloatSum(maxSafeFloatPartSum)
	big.setFloatAbsSum(maxSafeFloatPartSum)
	rawBig := encodePair([]typedAggAccum{big, a2, a3})
	dst2 := make([]typedAggAccum, 3)
	if safe, err := schema.mergeSibRaw(rawBig, dst2, nil, mem); err != nil || !safe {
		t.Fatalf("first big float merge failed: safe=%v err=%v", safe, err)
	}
	if safe, err := schema.mergeSibRaw(rawBig, dst2, nil, mem); err != nil || safe {
		t.Fatalf("expected overflow safe=false fallback, got safe=%v err=%v", safe, err)
	}
}

func TestPairHashCountDistinctSpill_NoFallbackAfterGroupRowSinkDelivery(t *testing.T) {
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	defer func() {
		_ = d.Close()
		cleanup()
	}()
	mgr := collections.NewCollectionManager(d)
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "K", "path": "K", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "V", "path": "V", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "F", "path": "F", "value_type": "double", "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal options: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "cb1b1_sink_ovf", Options: colOpts}); err != nil {
		t.Fatalf("create collection: %v", err)
	}
	col, err := mgr.OpenCollection("cb1b1_sink_ovf")
	if err != nil {
		t.Fatalf("open collection: %v", err)
	}

	// Build 128 distinct safe keys (F=1.0) plus 1 overflowing key (K=999999,
	// two rows each with maxSafeFloatPartSum so mergeSibRaw returns safe=false)
	// across enough rows to guarantee Phase-2 processes at least one safe
	// partition before the overflowing partition.
	const safeKeys = 128
	var ids, docs [][]byte
	rowID := 0
	for k := 0; k < safeKeys; k++ {
		ids = append(ids, []byte(fmt.Sprintf("s-%06d", rowID)))
		docs = append(docs, []byte(fmt.Sprintf(`{"K":%d,"V":%d,"F":1.0}`, k, rowID)))
		rowID++
	}
	// Repeat safe rows so spill occurs under 128 KiB while Phase 2 processes
	// safe partitions before hitting the overflowing partition.
	for rep := 0; rep < 120; rep++ {
		for k := 0; k < safeKeys; k++ {
			ids = append(ids, []byte(fmt.Sprintf("s-%06d", rowID)))
			docs = append(docs, []byte(fmt.Sprintf(`{"K":%d,"V":%d,"F":1.0}`, k, rep)))
			rowID++
		}
	}
	for i := 0; i < 2; i++ {
		ids = append(ids, []byte(fmt.Sprintf("o-%d", i)))
		docs = append(docs, []byte(fmt.Sprintf(`{"K":999999,"V":%d,"F":%g}`, i, maxSafeFloatPartSum)))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("insert: %v", err)
	}
	ctx := context.Background()
	if _, err := col.ColumnStoreCompact(ctx, collections.ColumnStoreCompactOptions{}); err != nil {
		t.Fatalf("compact: %v", err)
	}

	plan := QueryPlan{
		CollectionName: "cb1b1_sink_ovf",
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "K", Expr: Field("K")}},
			Aggs: []AggSpec{
				{Name: "d", Op: AggCountDistinct, Expr: Field("V")},
				{Name: "fs", Op: AggSum, Expr: Field("F")},
			},
		},
	}

	var delivered atomic.Int64
	seen := make(map[int64]int)
	var seenMu sync.Mutex
	dirs, dirsMu, _ := cb1b1InstallSpillHooks(t)
	cp, err := Compile(col, mgr, plan, QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		Workers:        2,
		MaxMemoryBytes: 128 << 10,
		GroupRowSink: func(r Row) error {
			delivered.Add(1)
			seenMu.Lock()
			seen[r.Values[0].I64]++
			seenMu.Unlock()
			return nil
		},
	})
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	phPlan, ok := cp.compilePairHashCountDistinct()
	if !ok {
		t.Fatal("expected pairHashPlan")
	}
	fastFilter, hasFastFilter := compileColumnarFastFilter(cp.filterExpr)
	var st ExecutionStats
	_, used, execErr := cp.execColumnarPairDistinctSpillWithPriorScan(
		ctx, phPlan, fastFilter, hasFastFilter, false, nil, nil, 2, 128<<10, 0, 0, &st,
	)
	if !used {
		t.Fatalf("must NOT return used=false fallback after GroupRowSink delivery (err=%v, delivered=%d)", execErr, delivered.Load())
	}
	if execErr == nil {
		t.Fatal("expected error when float SUM overflows after GroupRowSink delivery, got nil")
	}
	if errors.Is(execErr, collections.ErrColumnQueryPlanUnsupported) {
		t.Fatalf("post-sink error must NOT wrap ErrColumnQueryPlanUnsupported (would trigger fallback): %v", execErr)
	}
	if !strings.Contains(execErr.Error(), "cannot fall back after GroupRowSink delivery") {
		t.Fatalf("expected terminal post-sink error message, got %v", execErr)
	}
	dirsMu.Lock()
	nDirs := len(*dirs)
	dirsMu.Unlock()
	if nDirs == 0 {
		t.Fatal("expected spill directory to be created during GroupRowSink overflow test")
	}
	if delivered.Load() == 0 {
		t.Fatal("expected at least one safe row delivered before overflow partition")
	}
	seenMu.Lock()
	for k, cnt := range seen {
		if cnt != 1 {
			seenMu.Unlock()
			t.Fatalf("duplicate GroupRowSink delivery for key %d: count=%d", k, cnt)
		}
	}
	seenMu.Unlock()
}

func TestPairHashCountDistinctSpill_PriorScanBudgetAndTinyFilter(t *testing.T) {
	mgr, col, cleanup := cb1b1OpenEdgeCaseCollection(t)
	defer cleanup()
	ctx := context.Background()

	plan := QueryPlan{
		CollectionName: "cb1b1_edge",
		Filter:         Gte(Field("IntKey"), Lit(Int64Value(5))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "IntKey", Expr: Field("IntKey")}},
			Aggs: []AggSpec{
				{Name: "d", Op: AggCountDistinct, Expr: Field("IntVal")},
				{Name: "cnt", Op: AggCountStar},
			},
		},
		Limit: 10,
	}

	// 1. Exhausted prior scan allowance (priorScanned == maxScan) MUST fail closed
	// with ErrScanLimitExceeded rather than treating 0 remaining as unlimited.
	cp, err := Compile(col, mgr, plan, QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		Workers:        2,
		MaxMemoryBytes: 64 << 10,
		MaxScanDocs:    100,
	})
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	phPlan, ok := cp.compilePairHashCountDistinct()
	if !ok {
		t.Fatal("expected pairHashPlan")
	}
	fastFilter, hasFastFilter := compileColumnarFastFilter(cp.filterExpr)
	var st ExecutionStats
	_, used, execErr := cp.execColumnarPairDistinctSpillWithPriorScan(
		ctx, phPlan, fastFilter, hasFastFilter, false, nil, nil, 2, 64<<10, 100, 100, &st,
	)
	if !used || !errors.Is(execErr, ErrScanLimitExceeded) {
		t.Fatalf("expected ErrScanLimitExceeded with exhausted prior scan (prior==max), got used=%v err=%v", used, execErr)
	}
	if st.RowsExamined < 100 {
		t.Fatalf("expected RowsExamined >= 100 including priorScanned, got %d", st.RowsExamined)
	}

	// 2. Filtered query under < 1 MiB budget uses direct row evaluation (no unbudgeted matched []int).
	fullRefCP, err := Compile(col, mgr, QueryPlan{
		CollectionName: "cb1b1_edge",
		Filter:         plan.Filter,
		GroupBy:        plan.GroupBy,
	}, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 1, MaxMemoryBytes: 64 << 20})
	if err != nil {
		t.Fatalf("compile ref: %v", err)
	}
	refRes, err := fullRefCP.Execute(ctx)
	if err != nil {
		t.Fatalf("exec ref: %v", err)
	}
	want := make(map[int64]string, len(refRes.Rows))
	for _, r := range refRes.Rows {
		want[r.Values[0].I64] = cb1b1CanonicalRowKey(r)
	}
	cpFilt, err := Compile(col, mgr, plan, QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		Workers:        2,
		MaxMemoryBytes: 64 << 10,
	})
	if err != nil {
		t.Fatalf("compile filt: %v", err)
	}
	res, err := cpFilt.Execute(ctx)
	if err != nil {
		t.Fatalf("exec tiny filtered spill: %v", err)
	}
	if len(res.Rows) != 10 {
		t.Fatalf("filtered rows = %d, want 10", len(res.Rows))
	}
	for _, r := range res.Rows {
		k := r.Values[0].I64
		if k < 5 {
			t.Fatalf("filter violated: got IntKey=%d", k)
		}
		if got := cb1b1CanonicalRowKey(r); got != want[k] {
			t.Fatalf("mismatch for key %d: got %s want %s", k, got, want[k])
		}
	}
}
