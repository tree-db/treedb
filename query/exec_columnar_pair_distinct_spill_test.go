package query

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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
			fmt.Fprintf(&b, "F:%g", v.F64)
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
