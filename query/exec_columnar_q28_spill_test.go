package query

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/zeebo/xxh3"
	"treedb.dev"
	"treedb.dev/collections"
)

func openQ28SpillTestCollection(
	t testing.TB,
	parts, rowsPerPart, numHosts int,
	includeNullsAndEmpty bool,
	compact bool,
) (*collections.CollectionManager, *collections.Collection, func()) {
	t.Helper()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open: %v", err)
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
				{"name": "UrlText", "path": "UrlText", "value_type": "string", "nullable": true, "dictionary": true, "owner": "typed_column_part"},
				{"name": "Bucket", "path": "Bucket", "value_type": "int64", "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		_ = d.Close()
		cleanup()
		t.Fatalf("unmarshal: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "web_events_spill", Options: colOpts}); err != nil {
		_ = d.Close()
		cleanup()
		t.Fatalf("create: %v", err)
	}
	col, err := mgr.OpenCollection("web_events_spill")
	if err != nil {
		_ = d.Close()
		cleanup()
		t.Fatalf("open col: %v", err)
	}

	var delIDs [][]byte
	for p := 0; p < parts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			rowNum := p*rowsPerPart + i
			id := []byte(fmt.Sprintf("ev-%04d-%05d", p, i))
			ids[i] = id
			bucket := rowNum % 7
			if includeNullsAndEmpty && rowNum%29 == 0 {
				docs[i] = []byte(fmt.Sprintf(`{"UrlText":null,"Bucket":%d}`, bucket))
				continue
			}
			var u string
			switch {
			case includeNullsAndEmpty && rowNum%23 == 0:
				u = ""
			case includeNullsAndEmpty && rowNum%37 == 0:
				u = fmt.Sprintf("plain-token-%04d", rowNum%19)
			case rowNum%11 == 0:
				// Multi-byte UTF-8 Cyrillic host & path (rune length != byte length).
				h := (rowNum * 31) % max(numHosts/4, 1)
				u = fmt.Sprintf("https://www.пример-%05d.рф/каталог/%d/страница-%d", h, (rowNum+p)%43, rowNum%101)
			case rowNum%5 == 0:
				// Hot hosts that easily pass HAVING COUNT(*) > N.
				h := rowNum % min(numHosts, 60)
				u = fmt.Sprintf("https://www.hot-%04d.example.org/p/%d/item-%d?k=v%d", h, (rowNum+p)%59, rowNum%89, rowNum%17)
			default:
				h := (rowNum * 131) % numHosts
				u = fmt.Sprintf("http://www.site-%05d.example.net/dir/%d/page-%d/extra-segment-%d", h, (rowNum+p)%67, rowNum%97, rowNum%23)
			}
			docs[i] = []byte(fmt.Sprintf(`{"UrlText":%q,"Bucket":%d}`, u, bucket))
			if includeNullsAndEmpty && rowNum%41 == 0 {
				delIDs = append(delIDs, id)
			}
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			_ = d.Close()
			cleanup()
			t.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}
	for _, id := range delIDs {
		if _, err := col.DeleteDocument(id); err != nil {
			_ = d.Close()
			cleanup()
			t.Fatalf("DeleteDocument: %v", err)
		}
	}
	if compact {
		if _, err := col.ColumnStoreCompact(context.Background(), collections.ColumnStoreCompactOptions{}); err != nil {
			_ = d.Close()
			cleanup()
			t.Fatalf("ColumnStoreCompact: %v", err)
		}
	}
	return mgr, col, func() {
		_ = d.Close()
		cleanup()
	}
}

func TestColumnarDictEvalQ28Spill_HighCardParityAndCleanup(t *testing.T) {
	ctx := context.Background()
	// 16 parts x 2048 rows = 32,768 rows across 4,500 distinct hosts (with
	// multi-byte UTF-8, NULLs, empty strings, and deletes), compacted so
	// DLEN v1 and multi-part column assets are exercised.
	mgr, col, cleanup := openQ28SpillTestCollection(t, 16, 2048, 4500, true, true)
	defer cleanup()

	hostKeyExpr := Call("REGEXP_REPLACE", Field("UrlText"), Lit(StringValue(testURLHostPattern)), Lit(StringValue(`\1`)))
	lenExpr := Call("LENGTH", Field("UrlText"))

	plans := []struct {
		name string
		plan QueryPlan
	}{
		{
			name: "Q28_OrderByCountDesc_Limit25_Offset10",
			plan: QueryPlan{
				Filter: Neq(Field("UrlText"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: hostKeyExpr}},
					Aggs: []AggSpec{
						{Name: "avg_l", Op: AggAvg, Expr: lenExpr},
						{Name: "c", Op: AggCountStar},
						{Name: "min_u", Op: AggMin, Expr: Field("UrlText")},
					},
				},
				Having: Gt(Field("c"), Lit(Int64Value(10))),
				OrderBy: []OrderBySpec{
					{Field: "c", Desc: true},
					{Field: "k", Desc: false},
				},
				Limit:  25,
				Offset: 10,
			},
		},
		{
			name: "Q28_OrderByAvgLenDesc_Limit25",
			plan: QueryPlan{
				Filter: Neq(Field("UrlText"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: hostKeyExpr}},
					Aggs: []AggSpec{
						{Name: "avg_l", Op: AggAvg, Expr: lenExpr},
						{Name: "c", Op: AggCountStar},
						{Name: "min_u", Op: AggMin, Expr: Field("UrlText")},
						{Name: "max_u", Op: AggMax, Expr: Field("UrlText")},
					},
				},
				Having: Gt(Field("c"), Lit(Int64Value(5))),
				OrderBy: []OrderBySpec{
					{Field: "avg_l", Desc: true},
					{Field: "k", Desc: false},
				},
				Limit: 25,
			},
		},
	}

	for _, tc := range plans {
		t.Run(tc.name, func(t *testing.T) {
			// Reference baseline from legacy per-worker arenaGroupTable path.
			dictEvalPartForceDisable.Store(true)
			refCP, err := Compile(col, mgr, tc.plan, QueryOptions{
				NullSemantics:  NullSemanticsSQL,
				Workers:        1,
				MaxMemoryBytes: 64 << 20,
			})
			if err != nil {
				dictEvalPartForceDisable.Store(false)
				t.Fatalf("compile ref: %v", err)
			}
			wantRes, err := refCP.Execute(ctx)
			dictEvalPartForceDisable.Store(false)
			if err != nil {
				t.Fatalf("exec ref: %v", err)
			}
			if len(wantRes.Rows) == 0 {
				t.Fatalf("expected non-empty reference rows")
			}

			// 1. Generous 64 MiB budget: in-memory zero-spill fast path.
			var dirMu sync.Mutex
			var spillDirs []string
			var lastTel dictEvalSpillTelemetry
			dictEvalSpillHooks.Store(&dictEvalSpillTestHooks{
				onSpillDir: func(dir string) {
					dirMu.Lock()
					spillDirs = append(spillDirs, dir)
					dirMu.Unlock()
				},
				onComplete: func(tel dictEvalSpillTelemetry) {
					lastTel = tel
				},
			})
			defer dictEvalSpillHooks.Store(nil)

			fastCP, err := Compile(col, mgr, tc.plan, QueryOptions{
				NullSemantics:  NullSemanticsSQL,
				Workers:        4,
				MaxMemoryBytes: 64 << 20,
			})
			if err != nil {
				t.Fatalf("compile fast: %v", err)
			}
			fastRes, err := fastCP.Execute(ctx)
			if err != nil {
				t.Fatalf("exec fast: %v", err)
			}
			compareResultRowsExact(t, tc.name+"_fast64M", fastRes.Rows, wantRes.Rows)
			if lastTel.spilledBytes != 0 || len(spillDirs) != 0 {
				t.Fatalf("expected zero spill at 64 MiB, got spilledBytes=%d dirs=%v", lastTel.spilledBytes, spillDirs)
			}

			// 2. Tight budgets forcing real external disk spill + recursive sub-split.
			// Note: 32,768 rows x 4,500 distinct hosts easily exceeds 64 KiB..256 KiB
			// in Phase 1 and Phase 2, exercising both Phase-1 spilling and Phase-2
			// recursive hash sub-partitioning!
			tightCases := []struct {
				label   string
				budget  int64
				workers int
			}{
				{label: "tight_256KiB_w2", budget: 256 << 10, workers: 2},
				{label: "tight_128KiB_w4", budget: 128 << 10, workers: 4},
				{label: "tight_64KiB_w2", budget: 64 << 10, workers: 2},
				{label: "tight_64KiB_w1", budget: 64 << 10, workers: 1},
			}
			anySpilled := false
			for _, bc := range tightCases {
				t.Run(bc.label, func(t *testing.T) {
					dirMu.Lock()
					spillDirs = nil
					dirMu.Unlock()
					lastTel = dictEvalSpillTelemetry{}

					cp, err := Compile(col, mgr, tc.plan, QueryOptions{
						NullSemantics:  NullSemanticsSQL,
						Workers:        bc.workers,
						MaxMemoryBytes: bc.budget,
					})
					if err != nil {
						t.Fatalf("compile %s: %v", bc.label, err)
					}
					gotRes, err := cp.Execute(ctx)
					if err != nil {
						t.Fatalf("exec %s: %v", bc.label, err)
					}
					compareResultRowsExact(t, tc.name+"_"+bc.label, gotRes.Rows, wantRes.Rows)
					if gotRes.Stats.GroupsCreated != wantRes.Stats.GroupsCreated {
						t.Fatalf("%s: GroupsCreated=%d want=%d", bc.label, gotRes.Stats.GroupsCreated, wantRes.Stats.GroupsCreated)
					}
					if gotRes.Stats.MemoryBytesUsed > bc.budget {
						t.Fatalf("%s: MemoryBytesUsed=%d exceeds budget=%d", bc.label, gotRes.Stats.MemoryBytesUsed, bc.budget)
					}
					if lastTel.spilledBytes > 0 {
						anySpilled = true
					}
					if len(spillDirs) == 0 || lastTel.spilledBytes == 0 {
						t.Fatalf("%s: expected real disk spill, got spilledBytes=%d dirs=%d", bc.label, lastTel.spilledBytes, len(spillDirs))
					}
					if bc.budget <= 64<<10 && lastTel.highDictBatches == 0 {
						t.Fatalf("%s: expected high-dictLen bounded streaming activation on compacted high-card part", bc.label)
					}
					// Verify every temporary spill directory was completely removed.
					for _, d := range spillDirs {
						if _, statErr := os.Stat(d); !os.IsNotExist(statErr) {
							t.Fatalf("%s: leaked spill dir %s (statErr=%v)", bc.label, d, statErr)
						}
					}
				})
			}
			if !anySpilled {
				t.Fatalf("expected at least one tight-budget case to spill to disk")
			}
		})
	}
}

func TestColumnarDictEvalSpill_ComputedStringTransformsParity(t *testing.T) {
	ctx := context.Background()
	mgr, col, cleanup := openQ28SpillTestCollection(t, 8, 1024, 1200, true, false)
	defer cleanup()

	lenExpr := Call("LENGTH", Field("UrlText"))
	cases := []struct {
		name    string
		keyExpr *Expr
	}{
		{name: "LOWER", keyExpr: Call("LOWER", Field("UrlText"))},
		{name: "UPPER", keyExpr: Call("UPPER", Field("UrlText"))},
		{name: "SUBSTRING_3arg", keyExpr: Call("SUBSTRING", Field("UrlText"), Lit(Int64Value(1)), Lit(Int64Value(26)))},
		{name: "SUBSTRING_2arg", keyExpr: Call("SUBSTRING", Field("UrlText"), Lit(Int64Value(9)))},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			plan := QueryPlan{
				Filter: Neq(Field("UrlText"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: tc.keyExpr}},
					Aggs: []AggSpec{
						{Name: "avg_l", Op: AggAvg, Expr: lenExpr},
						{Name: "c", Op: AggCountStar},
						{Name: "min_u", Op: AggMin, Expr: Field("UrlText")},
						{Name: "max_u", Op: AggMax, Expr: Field("UrlText")},
					},
				},
				Having: Gt(Field("c"), Lit(Int64Value(2))),
				OrderBy: []OrderBySpec{
					{Field: "c", Desc: true},
					{Field: "k", Desc: false},
				},
				Limit:  20,
				Offset: 5,
			}

			dictEvalPartForceDisable.Store(true)
			refCP, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 1, MaxMemoryBytes: 64 << 20})
			if err != nil {
				dictEvalPartForceDisable.Store(false)
				t.Fatalf("compile ref: %v", err)
			}
			wantRes, err := refCP.Execute(ctx)
			dictEvalPartForceDisable.Store(false)
			if err != nil {
				t.Fatalf("exec ref: %v", err)
			}

			var dirMu sync.Mutex
			var spillDirs []string
			var lastTel dictEvalSpillTelemetry
			dictEvalSpillHooks.Store(&dictEvalSpillTestHooks{
				onSpillDir: func(dir string) {
					dirMu.Lock()
					spillDirs = append(spillDirs, dir)
					dirMu.Unlock()
				},
				onComplete: func(tel dictEvalSpillTelemetry) {
					lastTel = tel
				},
			})
			defer dictEvalSpillHooks.Store(nil)

			// Run both generous (in-memory) and tight (forced disk spill) budgets.
			for _, budget := range []int64{64 << 20, 64 << 10} {
				dirMu.Lock()
				spillDirs = nil
				dirMu.Unlock()
				lastTel = dictEvalSpillTelemetry{}

				hitsBefore := dictEvalPartExecHits.Load()
				cp, err := Compile(col, mgr, plan, QueryOptions{
					NullSemantics:  NullSemanticsSQL,
					Workers:        4,
					MaxMemoryBytes: budget,
				})
				if err != nil {
					t.Fatalf("compile budget=%d: %v", budget, err)
				}
				gotRes, err := cp.Execute(ctx)
				if err != nil {
					t.Fatalf("exec budget=%d: %v", budget, err)
				}
				if dictEvalPartExecHits.Load() == hitsBefore {
					t.Fatalf("%s budget=%d: expected tryExecColumnarDictEvalPartitioned hit", tc.name, budget)
				}
				compareResultRowsExact(t, fmt.Sprintf("%s_b%d", tc.name, budget), gotRes.Rows, wantRes.Rows)
				if gotRes.Stats.MemoryBytesUsed > budget {
					t.Fatalf("%s budget=%d: MemoryBytesUsed=%d exceeds budget", tc.name, budget, gotRes.Stats.MemoryBytesUsed)
				}
				if budget == 64<<10 && lastTel.spilledBytes == 0 {
					t.Fatalf("%s budget=%d: expected disk spill", tc.name, budget)
				}
				for _, d := range spillDirs {
					if _, statErr := os.Stat(d); !os.IsNotExist(statErr) {
						t.Fatalf("%s: leaked spill dir %s", tc.name, d)
					}
				}
			}
		})
	}
}

func TestColumnarDictEvalSpill_EdgeCases_CancelLimitsNullsUTF8AndUnwritableTMPDIR(t *testing.T) {
	mgr, col, cleanup := openQ28SpillTestCollection(t, 12, 1024, 2400, true, false)
	defer cleanup()

	hostKeyExpr := Call("REGEXP_REPLACE", Field("UrlText"), Lit(StringValue(testURLHostPattern)), Lit(StringValue(`\1`)))
	lenExpr := Call("LENGTH", Field("UrlText"))
	basePlan := QueryPlan{
		Filter: Neq(Field("UrlText"), Lit(StringValue(""))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "k", Expr: hostKeyExpr}},
			Aggs: []AggSpec{
				{Name: "avg_l", Op: AggAvg, Expr: lenExpr},
				{Name: "c", Op: AggCountStar},
				{Name: "min_u", Op: AggMin, Expr: Field("UrlText")},
			},
		},
		Having: Gt(Field("c"), Lit(Int64Value(2))),
		OrderBy: []OrderBySpec{
			{Field: "c", Desc: true},
			{Field: "k", Desc: false},
		},
		Limit: 25,
	}

	// 1. Mid-spill context cancellation cleans up all temp spill dirs.
	t.Run("CancelMidSpillCleanup", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		var dirMu sync.Mutex
		var spillDirs []string
		dictEvalSpillHooks.Store(&dictEvalSpillTestHooks{
			onSpillDir: func(dir string) {
				dirMu.Lock()
				spillDirs = append(spillDirs, dir)
				dirMu.Unlock()
				cancel()
			},
		})
		defer dictEvalSpillHooks.Store(nil)

		cp, err := Compile(col, mgr, basePlan, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        4,
			MaxMemoryBytes: 64 << 10,
		})
		if err != nil {
			t.Fatalf("compile: %v", err)
		}
		_, err = cp.Execute(ctx)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
		if len(spillDirs) == 0 {
			t.Fatalf("expected spill dir creation before cancel")
		}
		for _, d := range spillDirs {
			if _, statErr := os.Stat(d); !os.IsNotExist(statErr) {
				t.Fatalf("leaked spill dir after cancel: %s", d)
			}
		}
	})

	// 2. MaxScanDocs enforcement under tight spill budget.
	t.Run("MaxScanDocsTightBudget", func(t *testing.T) {
		cp, err := Compile(col, mgr, basePlan, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        4,
			MaxMemoryBytes: 64 << 10,
			MaxScanDocs:    500,
		})
		if err != nil {
			t.Fatalf("compile: %v", err)
		}
		if _, err := cp.Execute(context.Background()); !errors.Is(err, ErrScanLimitExceeded) {
			t.Fatalf("got err=%v want ErrScanLimitExceeded", err)
		}
	})

	// 3. Impossibly tiny MaxMemoryBytes fails closed with ErrMemoryLimitExceeded
	//    and creates/leaks zero temp spill directories.
	t.Run("ImpossibleBudgetFailClosed", func(t *testing.T) {
		var dirMu sync.Mutex
		var spillDirs []string
		dictEvalSpillHooks.Store(&dictEvalSpillTestHooks{
			onSpillDir: func(dir string) {
				dirMu.Lock()
				spillDirs = append(spillDirs, dir)
				dirMu.Unlock()
			},
		})
		defer dictEvalSpillHooks.Store(nil)

		for _, tiny := range []int64{512, 2048} {
			cp, err := Compile(col, mgr, basePlan, QueryOptions{
				NullSemantics:  NullSemanticsSQL,
				Workers:        2,
				MaxMemoryBytes: tiny,
			})
			if err != nil {
				t.Fatalf("compile tiny=%d: %v", tiny, err)
			}
			if _, err := cp.Execute(context.Background()); !errors.Is(err, ErrMemoryLimitExceeded) {
				t.Fatalf("tiny=%d: got err=%v want ErrMemoryLimitExceeded", tiny, err)
			}
		}
		for _, d := range spillDirs {
			if _, statErr := os.Stat(d); !os.IsNotExist(statErr) {
				t.Fatalf("leaked spill dir on impossible budget: %s", d)
			}
		}
	})

	// 4. Empty result set (both filter-empty and HAVING-empty) under tight budget.
	t.Run("EmptyResultsTightBudget", func(t *testing.T) {
		emptyPlans := []QueryPlan{
			{
				Filter: Eq(Field("UrlText"), Lit(StringValue("does-not-exist-anywhere"))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: hostKeyExpr}},
					Aggs: []AggSpec{
						{Name: "avg_l", Op: AggAvg, Expr: lenExpr},
						{Name: "c", Op: AggCountStar},
						{Name: "min_u", Op: AggMin, Expr: Field("UrlText")},
					},
				},
			},
			{
				Filter: Neq(Field("UrlText"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: hostKeyExpr}},
					Aggs: []AggSpec{
						{Name: "avg_l", Op: AggAvg, Expr: lenExpr},
						{Name: "c", Op: AggCountStar},
						{Name: "min_u", Op: AggMin, Expr: Field("UrlText")},
					},
				},
				Having: Gt(Field("c"), Lit(Int64Value(1_000_000_000))),
				OrderBy: []OrderBySpec{
					{Field: "c", Desc: true},
				},
				Limit: 25,
			},
		}
		for i, ep := range emptyPlans {
			cp, err := Compile(col, mgr, ep, QueryOptions{
				NullSemantics:  NullSemanticsSQL,
				Workers:        2,
				MaxMemoryBytes: 64 << 10,
			})
			if err != nil {
				t.Fatalf("compile empty[%d]: %v", i, err)
			}
			res, err := cp.Execute(context.Background())
			if err != nil {
				t.Fatalf("exec empty[%d]: %v", i, err)
			}
			if len(res.Rows) != 0 {
				t.Fatalf("empty[%d]: got %d rows want 0", i, len(res.Rows))
			}
		}
	})

	// 5. Unfiltered query preserving NULL group + multi-byte UTF-8 rune lengths
	//    under tight budget that forces BOTH high-dictLen streaming AND disk spill.
	t.Run("NullGroupAndUTF8RuneLengthUnderSpill", func(t *testing.T) {
		plan := QueryPlan{
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{{Name: "k", Expr: hostKeyExpr}},
				Aggs: []AggSpec{
					{Name: "avg_l", Op: AggAvg, Expr: lenExpr},
					{Name: "sum_l", Op: AggSum, Expr: lenExpr},
					{Name: "c", Op: AggCountStar},
					{Name: "min_u", Op: AggMin, Expr: Field("UrlText")},
				},
			},
			OrderBy: []OrderBySpec{
				{Field: "c", Desc: true},
				{Field: "k", Desc: false},
			},
			Limit: 30,
		}
		dictEvalPartForceDisable.Store(true)
		refCP, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 1, MaxMemoryBytes: 64 << 20})
		if err != nil {
			dictEvalPartForceDisable.Store(false)
			t.Fatalf("compile ref: %v", err)
		}
		wantRes, err := refCP.Execute(context.Background())
		dictEvalPartForceDisable.Store(false)
		if err != nil {
			t.Fatalf("exec ref: %v", err)
		}

		var lastTel dictEvalSpillTelemetry
		dictEvalSpillHooks.Store(&dictEvalSpillTestHooks{
			onComplete: func(tel dictEvalSpillTelemetry) {
				lastTel = tel
			},
		})
		defer dictEvalSpillHooks.Store(nil)

		cp, err := Compile(col, mgr, plan, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        2,
			MaxMemoryBytes: 64 << 10,
		})
		if err != nil {
			t.Fatalf("compile tight: %v", err)
		}
		gotRes, err := cp.Execute(context.Background())
		if err != nil {
			t.Fatalf("exec tight: %v", err)
		}
		compareResultRowsExact(t, "null_utf8_64KiB", gotRes.Rows, wantRes.Rows)
		if lastTel.spilledBytes == 0 {
			t.Fatalf("expected spill at 64 KiB, got 0")
		}
	})

	// 6. Unwritable spill directory returns a clean error (no panic).
	t.Run("UnwritableSpillDirError", func(t *testing.T) {
		if runtime.GOOS == "windows" || os.Geteuid() == 0 {
			t.Skip("POSIX non-root read-only TMPDIR test")
		}
		roDir := filepath.Join(t.TempDir(), "ro-tmp")
		if err := os.Mkdir(roDir, 0o555); err != nil {
			t.Fatalf("mkdir: %v", err)
		}
		defer func() { _ = os.Chmod(roDir, 0o755) }()
		t.Setenv("TMPDIR", roDir)

		cp, err := Compile(col, mgr, basePlan, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        2,
			MaxMemoryBytes: 64 << 10,
		})
		if err != nil {
			t.Fatalf("compile: %v", err)
		}
		_, err = cp.Execute(context.Background())
		if err == nil {
			t.Fatalf("expected error when TMPDIR is read-only during spill, got nil")
		}
	})
}

func TestDictEvalPhase2Table_EmptyStringReplacementAndArenaCompaction(t *testing.T) {
	layout := dictEvalAggLayout{
		numAggs:      2,
		scalarStride: 1,
		numStrExt:    1,
		scalars: []dictEvalScalarSpec{
			{aggIdx: 0, op: dictEvalScalarCount, wordOff: 0, isStar: true},
		},
		strExts: []dictEvalStrExtSpec{
			{aggIdx: 1, strIdx: 0, isMax: false},
		},
	}

	// Case 1: Mixed live + empty + unset entries where nonempty -> empty MIN
	// replacement happens at a non-zero strArena offset, then arena compaction
	// shrinks len(strArena) below the old offset. Harvesting via strBytesAt /
	// fillTupleBorrowed must not panic and must preserve "" vs NULL.
	t.Run("MixedLiveEmptyAndUnsetCompaction", func(t *testing.T) {
		var curMem, peakMem atomic.Int64
		tbl := newDictEvalPhase2Table(64, layout.scalarStride, layout.numStrExt)
		tbl.accounted = tbl.approxBytes()
		curMem.Store(tbl.accounted)
		peakMem.Store(tbl.accounted)

		gLive, _, err := tbl.findOrInsertZeroCopy(0, []byte("k_live"), 0, xxh3.Hash([]byte("k_live")), 0, &curMem, &peakMem)
		if err != nil {
			t.Fatalf("insert k_live: %v", err)
		}
		gEmpty, _, err := tbl.findOrInsertZeroCopy(0, []byte("k_empty"), 0, xxh3.Hash([]byte("k_empty")), 0, &curMem, &peakMem)
		if err != nil {
			t.Fatalf("insert k_empty: %v", err)
		}
		gUnset, _, err := tbl.findOrInsertZeroCopy(0, []byte("k_unset"), 0, xxh3.Hash([]byte("k_unset")), 0, &curMem, &peakMem)
		if err != nil {
			t.Fatalf("insert k_unset: %v", err)
		}
		tbl.scalars[gLive] = 1
		tbl.scalars[gEmpty] = 2
		tbl.scalars[gUnset] = 1

		// Put a small live string at offset 0, then a large nonempty string at a
		// non-zero offset for gEmpty, then replace gEmpty's MIN with "".
		if err := tbl.updateStrExtCopied(gLive, 0, false, []byte("abc"), 0, &curMem, &peakMem); err != nil {
			t.Fatalf("update k_live: %v", err)
		}
		bigStr := []byte(strings.Repeat("z", 512))
		if err := tbl.updateStrExtCopied(gEmpty, 0, false, bigStr, 0, &curMem, &peakMem); err != nil {
			t.Fatalf("update k_empty big: %v", err)
		}
		if tbl.strMeta[gEmpty].off == 0 {
			t.Fatalf("expected non-zero initial offset for k_empty, got 0")
		}
		if err := tbl.updateStrExtCopied(gEmpty, 0, false, []byte(""), 0, &curMem, &peakMem); err != nil {
			t.Fatalf("update k_empty empty: %v", err)
		}
		if tbl.strMeta[gEmpty].off != 0 || tbl.strMeta[gEmpty].len != 0 {
			t.Fatalf("expected k_empty meta=(off=0,len=0) after empty replacement, got off=%d len=%d",
				tbl.strMeta[gEmpty].off, tbl.strMeta[gEmpty].len)
		}

		// Also verify defensive normalization inside tryCompactStrArena even if
		// an empty entry somehow carried a stale non-zero offset before compaction.
		tbl.strMeta[gEmpty].off = 400
		tbl.tryCompactStrArena(0, &curMem, &peakMem)
		if len(tbl.strArena) != 3 {
			t.Fatalf("expected compacted strArena len=3, got %d", len(tbl.strArena))
		}
		if tbl.strMeta[gEmpty].off != 0 || tbl.strMeta[gEmpty].len != 0 {
			t.Fatalf("expected compacted k_empty meta=(off=0,len=0), got off=%d len=%d",
				tbl.strMeta[gEmpty].off, tbl.strMeta[gEmpty].len)
		}
		if tbl.strMeta[gUnset].len != dictEvalStrUnset {
			t.Fatalf("expected k_unset to remain unset, got len=%d", tbl.strMeta[gUnset].len)
		}

		tup := make([]Value, 1+layout.numAggs)
		tbl.fillTupleBorrowed(gLive, &layout, NullSemanticsSQL, false, tup)
		if tup[2].Kind != KindString || string(tup[2].Bytes) != "abc" {
			t.Fatalf("k_live harvested=%+v want \"abc\"", tup[2])
		}
		tbl.fillTupleBorrowed(gEmpty, &layout, NullSemanticsSQL, false, tup)
		if tup[2].Kind != KindString || len(tup[2].Bytes) != 0 {
			t.Fatalf("k_empty harvested=%+v want empty string", tup[2])
		}
		tbl.fillTupleBorrowed(gUnset, &layout, NullSemanticsSQL, false, tup)
		if !tup[2].IsNullOrMissing() {
			t.Fatalf("k_unset harvested=%+v want NULL", tup[2])
		}
	})

	// Case 2: All copied string entries become empty (liveBytes == 0 compaction).
	t.Run("AllEmptyLiveBytesZeroCompaction", func(t *testing.T) {
		var curMem, peakMem atomic.Int64
		tbl := newDictEvalPhase2Table(64, layout.scalarStride, layout.numStrExt)
		tbl.accounted = tbl.approxBytes()
		curMem.Store(tbl.accounted)
		peakMem.Store(tbl.accounted)

		g0, _, err := tbl.findOrInsertZeroCopy(0, []byte("k0"), 0, xxh3.Hash([]byte("k0")), 0, &curMem, &peakMem)
		if err != nil {
			t.Fatalf("insert k0: %v", err)
		}
		g1, _, err := tbl.findOrInsertZeroCopy(0, []byte("k1"), 0, xxh3.Hash([]byte("k1")), 0, &curMem, &peakMem)
		if err != nil {
			t.Fatalf("insert k1: %v", err)
		}
		if err := tbl.updateStrExtCopied(g0, 0, false, []byte("alpha"), 0, &curMem, &peakMem); err != nil {
			t.Fatalf("update g0: %v", err)
		}
		if err := tbl.updateStrExtCopied(g1, 0, false, []byte("beta"), 0, &curMem, &peakMem); err != nil {
			t.Fatalf("update g1: %v", err)
		}
		if err := tbl.updateStrExtCopied(g0, 0, false, []byte(""), 0, &curMem, &peakMem); err != nil {
			t.Fatalf("replace g0 empty: %v", err)
		}
		if err := tbl.updateStrExtCopied(g1, 0, false, []byte(""), 0, &curMem, &peakMem); err != nil {
			t.Fatalf("replace g1 empty: %v", err)
		}
		// Force stale non-zero offset to prove liveBytes == 0 path normalizes it too.
		tbl.strMeta[g1].off = 5
		tbl.tryCompactStrArena(0, &curMem, &peakMem)
		if len(tbl.strArena) != 0 {
			t.Fatalf("expected strArena len=0, got %d", len(tbl.strArena))
		}
		tup := make([]Value, 1+layout.numAggs)
		for _, gi := range []int{g0, g1} {
			tbl.fillTupleBorrowed(gi, &layout, NullSemanticsSQL, false, tup)
			if tup[2].Kind != KindString || len(tup[2].Bytes) != 0 {
				t.Fatalf("group %d harvested=%+v want empty string", gi, tup[2])
			}
		}
	})
}

func TestDictEvalSpillStore_BoundedOpenWritersAndAppendReopen(t *testing.T) {
	ctx := context.Background()

	t.Run("Sequential256Parts_DefaultCap64_3Rounds", func(t *testing.T) {
		const (
			numParts = 256
			rounds   = 3
			maxMem   = 4 << 20
		)
		var curMem, peakMem atomic.Int64
		store := newDictEvalSpillStore(numParts, maxMem, &curMem, &peakMem, "")
		defer store.Close()

		expected := make([][][]byte, numParts)
		for r := 0; r < rounds; r++ {
			for p := 0; p < numParts; p++ {
				payload := []byte(fmt.Sprintf("part=%04d|round=%d|payload=%s", p, r, strings.Repeat("x", (p%17)+1)))
				if err := store.AppendChunk(p, payload, r+1); err != nil {
					t.Fatalf("AppendChunk(part=%d, round=%d): %v", p, r, err)
				}
				expected[p] = append(expected[p], payload)
				if openNow := store.OpenWriterCount(); openNow > dictEvalMaxOpenSpillWriters {
					t.Fatalf("OpenWriterCount=%d exceeds cap %d (part=%d round=%d)", openNow, dictEvalMaxOpenSpillWriters, p, r)
				}
			}
		}

		if peakOpen := store.PeakOpenWriterCount(); peakOpen > dictEvalMaxOpenSpillWriters || peakOpen == 0 {
			t.Fatalf("PeakOpenWriterCount=%d want in [1, %d]", peakOpen, dictEvalMaxOpenSpillWriters)
		}
		if err := store.SealForRead(); err != nil {
			t.Fatalf("SealForRead: %v", err)
		}
		if openNow := store.OpenWriterCount(); openNow != 0 {
			t.Fatalf("OpenWriterCount after SealForRead=%d want 0", openNow)
		}
		if gotCur := curMem.Load(); gotCur != 0 {
			t.Fatalf("curMem after SealForRead=%d want 0", gotCur)
		}
		if gotPeak := peakMem.Load(); gotPeak > maxMem {
			t.Fatalf("peakMem=%d exceeds maxMem=%d", gotPeak, maxMem)
		}

		spillDir := store.Dir()
		var scratch []byte
		for p := 0; p < numParts; p++ {
			var gotChunks [][]byte
			var gotRecs int
			if err := store.ForEachChunk(ctx, p, &scratch, func(chunk []byte, recs int) error {
				cp := append([]byte(nil), chunk...)
				gotChunks = append(gotChunks, cp)
				gotRecs += recs
				return nil
			}); err != nil {
				t.Fatalf("ForEachChunk(part=%d): %v", p, err)
			}
			if len(gotChunks) != len(expected[p]) {
				t.Fatalf("part %d chunk count=%d want %d", p, len(gotChunks), len(expected[p]))
			}
			wantRecs := rounds * (rounds + 1) / 2
			if gotRecs != wantRecs {
				t.Fatalf("part %d recs=%d want %d", p, gotRecs, wantRecs)
			}
			for i := range expected[p] {
				if !bytes.Equal(gotChunks[i], expected[p][i]) {
					t.Fatalf("part %d chunk %d=%q want %q", p, i, gotChunks[i], expected[p][i])
				}
			}
		}

		store.Close()
		if spillDir != "" {
			if _, err := os.Stat(spillDir); !os.IsNotExist(err) {
				t.Fatalf("spill dir %q still exists after Close: %v", spillDir, err)
			}
		}
	})

	t.Run("Concurrent160Parts_TightCap8_WithDropBuffers", func(t *testing.T) {
		const (
			numParts    = 160
			maxOpen     = 8
			numWorkers  = 16 // intentionally > maxOpen to exercise writerCond waiting
			roundsPerW  = 4
			maxMem      = 2 << 20
		)
		var curMem, peakMem atomic.Int64
		store := newDictEvalSpillStoreWithMaxOpen(numParts, maxOpen, maxMem, &curMem, &peakMem, "")
		defer store.Close()

		var (
			wg    sync.WaitGroup
			errCh = make(chan error, numWorkers+1)
		)
		for w := 0; w < numWorkers; w++ {
			wg.Add(1)
			go func(workerID int) {
				defer wg.Done()
				for r := 0; r < roundsPerW; r++ {
					for step := 0; step < numParts; step++ {
						p := (step + workerID*13 + r*7) % numParts
						payload := []byte(fmt.Sprintf("w=%02d|r=%d|p=%04d", workerID, r, p))
						if err := store.AppendChunk(p, payload, 1); err != nil {
							errCh <- fmt.Errorf("worker %d part %d round %d: %w", workerID, p, r, err)
							return
						}
					}
					if workerID%4 == 0 {
						if err := store.DropWriterBuffers(); err != nil {
							errCh <- fmt.Errorf("worker %d DropWriterBuffers: %w", workerID, err)
							return
						}
					}
				}
			}(w)
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatalf("concurrent spill error: %v", err)
		}

		if peakOpen := store.PeakOpenWriterCount(); peakOpen > maxOpen || peakOpen == 0 {
			t.Fatalf("PeakOpenWriterCount=%d want in [1, %d]", peakOpen, maxOpen)
		}
		if err := store.SealForRead(); err != nil {
			t.Fatalf("SealForRead: %v", err)
		}
		if openNow := store.OpenWriterCount(); openNow != 0 {
			t.Fatalf("OpenWriterCount after SealForRead=%d want 0", openNow)
		}
		if gotCur := curMem.Load(); gotCur != 0 {
			t.Fatalf("curMem after SealForRead=%d want 0", gotCur)
		}
		if gotPeak := peakMem.Load(); gotPeak > maxMem {
			t.Fatalf("peakMem=%d exceeds maxMem=%d", gotPeak, maxMem)
		}

		var scratch []byte
		wantChunksPerPart := numWorkers * roundsPerW
		for p := 0; p < numParts; p++ {
			seen := make(map[string]int, wantChunksPerPart)
			var gotRecs int
			if err := store.ForEachChunk(ctx, p, &scratch, func(chunk []byte, recs int) error {
				seen[string(chunk)]++
				gotRecs += recs
				return nil
			}); err != nil {
				t.Fatalf("ForEachChunk(part=%d): %v", p, err)
			}
			if gotRecs != wantChunksPerPart {
				t.Fatalf("part %d recs=%d want %d", p, gotRecs, wantChunksPerPart)
			}
			for w := 0; w < numWorkers; w++ {
				for r := 0; r < roundsPerW; r++ {
					want := fmt.Sprintf("w=%02d|r=%d|p=%04d", w, r, p)
					if seen[want] != 1 {
						t.Fatalf("part %d missing or duplicate chunk %q (count=%d)", p, want, seen[want])
					}
				}
			}
		}
	})

	t.Run("Max1024Parts_DefaultCap64_2Rounds", func(t *testing.T) {
		const (
			numParts = dictEvalMaxParts
			maxMem   = 8 << 20
		)
		var curMem, peakMem atomic.Int64
		store := newDictEvalSpillStore(numParts, maxMem, &curMem, &peakMem, "")
		defer store.Close()

		for r := 0; r < 2; r++ {
			for p := 0; p < numParts; p++ {
				payload := []byte(fmt.Sprintf("p%04d-r%d", p, r))
				if err := store.AppendChunk(p, payload, 1); err != nil {
					t.Fatalf("AppendChunk(part=%d, round=%d): %v", p, r, err)
				}
			}
		}
		if peakOpen := store.PeakOpenWriterCount(); peakOpen > dictEvalMaxOpenSpillWriters {
			t.Fatalf("PeakOpenWriterCount=%d exceeds cap %d", peakOpen, dictEvalMaxOpenSpillWriters)
		}
		if err := store.SealForRead(); err != nil {
			t.Fatalf("SealForRead: %v", err)
		}
		if openNow := store.OpenWriterCount(); openNow != 0 {
			t.Fatalf("OpenWriterCount after SealForRead=%d want 0", openNow)
		}
		var scratch []byte
		for p := 0; p < numParts; p++ {
			var chunks []string
			if err := store.ForEachChunk(ctx, p, &scratch, func(chunk []byte, recs int) error {
				chunks = append(chunks, string(chunk))
				return nil
			}); err != nil {
				t.Fatalf("ForEachChunk(part=%d): %v", p, err)
			}
			want0 := fmt.Sprintf("p%04d-r0", p)
			want1 := fmt.Sprintf("p%04d-r1", p)
			if len(chunks) != 2 || chunks[0] != want0 || chunks[1] != want1 {
				t.Fatalf("part %d chunks=%v want [%q %q]", p, chunks, want0, want1)
			}
		}
	})
}

func TestDictEvalPhase2Table_EnsureStrArenaCapReservesReplacementBuffer(t *testing.T) {
	tbl := &dictEvalPhase2Table{
		strArena: make([]byte, 4096, 4096),
	}
	baseBytes := tbl.approxBytes()
	tbl.accounted = baseBytes

	// Budget allows baseBytes + delta (4096) but NOT simultaneous oldCap (4096) + newCap (8192).
	// ensureStrArenaCap must reserve full newCap during copy and fail closed instead of exceeding maxMem.
	var curMem, peakMem atomic.Int64
	curMem.Store(baseBytes)
	peakMem.Store(baseBytes)
	tightMax := baseBytes + 4096 + 1024 // >= baseBytes + delta(4096), but < baseBytes + need(6144)
	if err := tbl.ensureStrArenaCap(2048, tightMax, &curMem, &peakMem); !errors.Is(err, ErrMemoryLimitExceeded) {
		t.Fatalf("ensureStrArenaCap under tight simultaneous-buffer budget: got err=%v want ErrMemoryLimitExceeded", err)
	}
	if curMem.Load() != baseBytes {
		t.Fatalf("curMem after failed growth=%d want %d", curMem.Load(), baseBytes)
	}

	// With enough budget for simultaneous oldCap (4096) + need (6144), growth succeeds,
	// peakMem captures the simultaneous peak, and oldCap is refunded after swap.
	okMax := baseBytes + 6144
	if err := tbl.ensureStrArenaCap(2048, okMax, &curMem, &peakMem); err != nil {
		t.Fatalf("ensureStrArenaCap under sufficient budget: %v", err)
	}
	if peakMem.Load() < baseBytes+6144 {
		t.Fatalf("peakMem=%d did not capture simultaneous old+new arena peak (>= %d)", peakMem.Load(), baseBytes+6144)
	}
	if peakMem.Load() > okMax {
		t.Fatalf("peakMem=%d exceeded okMax=%d", peakMem.Load(), okMax)
	}
	wantFinal := tbl.approxBytes()
	if curMem.Load() != wantFinal {
		t.Fatalf("curMem after growth swap=%d want %d (oldCap refunded)", curMem.Load(), wantFinal)
	}
}

func BenchmarkColumnarDictEvalQ28_HotVsSpilled(b *testing.B) {
	ctx := context.Background()
	mgr, col, cleanup := openQ28SpillTestCollection(b, 32, 4096, 12000, false, false)
	defer cleanup()

	hostKeyExpr := Call("REGEXP_REPLACE", Field("UrlText"), Lit(StringValue(testURLHostPattern)), Lit(StringValue(`\1`)))
	lenExpr := Call("LENGTH", Field("UrlText"))
	plan := QueryPlan{
		Filter: Neq(Field("UrlText"), Lit(StringValue(""))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "k", Expr: hostKeyExpr}},
			Aggs: []AggSpec{
				{Name: "avg_l", Op: AggAvg, Expr: lenExpr},
				{Name: "c", Op: AggCountStar},
				{Name: "min_u", Op: AggMin, Expr: Field("UrlText")},
			},
		},
		Having: Gt(Field("c"), Lit(Int64Value(5))),
		OrderBy: []OrderBySpec{
			{Field: "c", Desc: true},
			{Field: "k", Desc: false},
		},
		Limit:  25,
		Offset: 10,
	}

	for _, tc := range []struct {
		name   string
		budget int64
	}{
		{name: "HotInMemory_64MiB_w8", budget: 64 << 20},
		{name: "TightSpilled_512KiB_w8", budget: 512 << 10},
	} {
		b.Run(tc.name, func(b *testing.B) {
			cp, err := Compile(col, mgr, plan, QueryOptions{
				NullSemantics:  NullSemanticsSQL,
				Workers:        8,
				MaxMemoryBytes: tc.budget,
			})
			if err != nil {
				b.Fatalf("compile: %v", err)
			}
			res, err := cp.Execute(ctx)
			if err != nil || len(res.Rows) == 0 {
				b.Fatalf("warmup err=%v rows=%d", err, len(res.Rows))
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				res, err := cp.Execute(ctx)
				if err != nil {
					b.Fatalf("exec iter %d err=%v", i, err)
				}
				if len(res.Rows) == 0 {
					b.Fatalf("exec iter %d returned 0 rows", i)
				}
			}
		})
	}
}
