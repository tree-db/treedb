package query

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

func buildDictDistinctSpillTestCollection(t *testing.T, rows int, strVal bool) (*collections.Collection, *collections.CollectionManager, func()) {
	t.Helper()
	return buildDictDistinctSpillTestCollectionWithValMod(t, rows, strVal, 6000)
}

func buildDictDistinctSpillTestCollectionWithValMod(t *testing.T, rows int, strVal bool, valMod int) (*collections.Collection, *collections.CollectionManager, func()) {
	t.Helper()
	if valMod < 1 {
		valMod = 6000
	}
	opts := treedb.OptionsFor(treedb.ProfileDurable, t.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		t.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)

	valType := "int64"
	dictExtra := ""
	if strVal {
		valType = "string"
		dictExtra = `, "dictionary": true`
	}
	colSpecJSON := fmt.Sprintf(`{
		"document_format": "json",
		"primary_layout": "row",
		"column_sidecars": {
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "k", "path": "k", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"},
				{"name": "v", "path": "v", "value_type": "%s"%s, "nullable": true, "owner": "typed_column_part"},
				{"name": "m", "path": "m", "value_type": "int64", "nullable": true, "owner": "typed_column_part"}
			]
		}
	}`, valType, dictExtra)

	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(colSpecJSON), &colOpts); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		t.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "spill_distinct",
		Options: colOpts,
	}); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		t.Fatalf("create collection: %v", err)
	}
	col, err := mgr.OpenCollection("spill_distinct")
	if err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		t.Fatalf("open collection: %v", err)
	}

	const batchSize = 500
	for start := 0; start < rows; start += batchSize {
		end := start + batchSize
		if end > rows {
			end = rows
		}
		ids := make([][]byte, 0, end-start)
		docs := make([][]byte, 0, end-start)
		for i := start; i < end; i++ {
			var key any
			switch {
			case i%53 == 0:
				key = nil
			case i%37 == 0:
				key = ""
			default:
				key = fmt.Sprintf("grp-%05d-payload-%02d", i%320, i%5)
			}
			var val any
			if strVal {
				switch {
				case i%41 == 0:
					val = nil
				case i%29 == 0:
					val = ""
				default:
					val = fmt.Sprintf("val-%06d-suffix", (i*17)%1800)
				}
			} else {
				if i%41 == 0 {
					val = nil
				} else {
					val = int64((i * 17) % valMod)
				}
			}
			raw, err := json.Marshal(map[string]any{
				"k": key,
				"v": val,
				"m": int64((i % 97) - 48),
			})
			if err != nil {
				_ = mgr.Close()
				_ = cleanupDB()
				t.Fatalf("marshal doc: %v", err)
			}
			ids = append(ids, []byte(fmt.Sprintf("d-%06d", i)))
			docs = append(docs, raw)
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			_ = mgr.Close()
			_ = cleanupDB()
			t.Fatalf("InsertBatch: %v", err)
		}
	}
	cleanup := func() {
		_ = mgr.Close()
		_ = cleanupDB()
	}
	return col, mgr, cleanup
}

func captureDictEvalSpillDirs(t *testing.T) func() []string {
	t.Helper()
	var mu sync.Mutex
	var dirs []string
	prev := dictEvalSpillHooks.Swap(&dictEvalSpillTestHooks{
		onSpillDir: func(dir string) {
			mu.Lock()
			dirs = append(dirs, dir)
			mu.Unlock()
		},
	})
	t.Cleanup(func() {
		dictEvalSpillHooks.Store(prev)
	})
	return func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), dirs...)
	}
}

func assertSpillDirsCleaned(t *testing.T, dirs []string) {
	t.Helper()
	for _, dir := range dirs {
		if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("spill dir %q was not cleaned up (err=%v)", dir, err)
		}
	}
}

func TestDictDistinctPartSpill_ParityNullsSiblingsAndCleanup(t *testing.T) {
	prevDisable := dictDistinctPartForceDisable.Swap(false)
	defer dictDistinctPartForceDisable.Store(prevDisable)

	col, mgr, cleanup := buildDictDistinctSpillTestCollection(t, 40000, false)
	defer cleanup()

	cases := []struct {
		name string
		plan QueryPlan
	}{
		{
			name: "pure_count_distinct",
			plan: QueryPlan{
				CollectionName: "spill_distinct",
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: Field("k")}},
					Aggs: []AggSpec{
						{Name: "cd", Op: AggCountDistinct, Expr: Field("v")},
					},
				},
				OrderBy: []OrderBySpec{
					{Field: "cd", Desc: true},
					{Field: "k", Desc: false},
				},
			},
		},
		{
			name: "with_sibling_aggs",
			plan: QueryPlan{
				CollectionName: "spill_distinct",
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: Field("k")}},
					Aggs: []AggSpec{
						{Name: "cd", Op: AggCountDistinct, Expr: Field("v")},
						{Name: "cnt", Op: AggCountStar},
						{Name: "sm", Op: AggSum, Expr: Field("m")},
						{Name: "mn", Op: AggMin, Expr: Field("m")},
						{Name: "mx", Op: AggMax, Expr: Field("m")},
					},
				},
				OrderBy: []OrderBySpec{
					{Field: "cd", Desc: true},
					{Field: "k", Desc: false},
				},
			},
		},
		{
			name: "topk_limit_10",
			plan: QueryPlan{
				CollectionName: "spill_distinct",
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: Field("k")}},
					Aggs: []AggSpec{
						{Name: "cd", Op: AggCountDistinct, Expr: Field("v")},
						{Name: "cnt", Op: AggCountStar},
					},
				},
				OrderBy: []OrderBySpec{
					{Field: "cd", Desc: true},
					{Field: "k", Desc: false},
				},
				Limit: 10,
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			refCP, err := Compile(col, mgr, tc.plan, QueryOptions{
				Workers:        4,
				NullSemantics:  NullSemanticsSQL,
				MaxMemoryBytes: 64 << 20,
			})
			if err != nil {
				t.Fatalf("Compile ref: %v", err)
			}
			refRes, err := refCP.Execute(context.Background())
			if err != nil {
				t.Fatalf("Execute ref: %v", err)
			}

			for _, workers := range []int{1, 4} {
				t.Run(fmt.Sprintf("w%d", workers), func(t *testing.T) {
					getDirs := captureDictEvalSpillDirs(t)
					hitsBefore := dictDistinctPartExecHits.Load()
					spillsBefore := dictDistinctPartSpillEvents.Load()

					tightBudget := int64(160 << 10)
					if tc.name == "with_sibling_aggs" {
						tightBudget = int64(320 << 10)
					}
					if workers > 1 {
						tightBudget = int64(512 << 10)
						if tc.name == "with_sibling_aggs" {
							tightBudget = int64(768 << 10)
						}
					}
					tightCP, err := Compile(col, mgr, tc.plan, QueryOptions{
						Workers:        workers,
						NullSemantics:  NullSemanticsSQL,
						MaxMemoryBytes: tightBudget,
					})
					if err != nil {
						t.Fatalf("Compile tight: %v", err)
					}
					gotRes, err := tightCP.Execute(context.Background())
					if err != nil {
						t.Fatalf("Execute tight (%d KiB): %v (hits=%d spills=%d dirs=%d)",
							tightBudget>>10, err, dictDistinctPartExecHits.Load()-hitsBefore, dictDistinctPartSpillEvents.Load()-spillsBefore, len(getDirs()))
					}
					t.Logf("budget=%dKiB peakMem=%d spills=%d dirs=%d", tightBudget>>10, gotRes.Stats.MemoryBytesUsed, dictDistinctPartSpillEvents.Load()-spillsBefore, len(getDirs()))
					if dictDistinctPartExecHits.Load() <= hitsBefore {
						t.Fatalf("expected execColumnarDictKeyPartitionedCountDistinct activation")
					}
					// Single-worker runs deterministically exceed the tight budget and must spill.
					// Multi-worker runs may fit under compaction depending on GOMAXPROCS scheduling;
					// when they do spill, assert all spill directories are cleaned up.
					if workers == 1 && dictDistinctPartSpillEvents.Load() <= spillsBefore {
						t.Fatalf("expected Phase-1 spill to trigger under %d KiB budget", tightBudget>>10)
					}
					dirs := getDirs()
					if workers == 1 && len(dirs) == 0 {
						t.Fatalf("expected at least one spill dir to be created")
					}
					assertSpillDirsCleaned(t, dirs)

					got := formatQueryRowsForParity(gotRes.Rows)
					want := formatQueryRowsForParity(refRes.Rows)
					if !reflect.DeepEqual(got, want) {
						t.Fatalf("spill parity mismatch (got %d rows, want %d rows):\ngot[0..5]:  %v\nwant[0..5]: %v",
							len(got), len(want), got[:min(5, len(got))], want[:min(5, len(want))])
					}
				})
			}
		})
	}

	// Verify canceling from onSpillDir after a spill directory is created
	// returns context.Canceled and cleans up all spill directories.
	t.Run("cancel_cleanup", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var mu sync.Mutex
		var dirs []string
		prev := dictEvalSpillHooks.Swap(&dictEvalSpillTestHooks{
			onSpillDir: func(dir string) {
				mu.Lock()
				dirs = append(dirs, dir)
				mu.Unlock()
				cancel()
			},
		})
		defer dictEvalSpillHooks.Store(prev)

		cp, err := Compile(col, mgr, cases[0].plan, QueryOptions{
			Workers:        1,
			NullSemantics:  NullSemanticsSQL,
			MaxMemoryBytes: 160 << 10,
		})
		if err != nil {
			t.Fatalf("Compile cancel: %v", err)
		}
		_, err = cp.Execute(ctx)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
		mu.Lock()
		captured := append([]string(nil), dirs...)
		mu.Unlock()
		if len(captured) == 0 {
			t.Fatalf("expected at least one spill dir to be created before cancellation")
		}
		assertSpillDirsCleaned(t, captured)
	})

	// Regression test (PRRT_kwDOWSOVKs7LNhFi): ensure spilled partitions with
	// overlapping duplicate values never double-count on tight-budget retry.
	t.Run("spilled_overlap_no_double_count", func(t *testing.T) {
		refCP, err := Compile(col, mgr, cases[0].plan, QueryOptions{
			Workers:        1,
			NullSemantics:  NullSemanticsSQL,
			MaxMemoryBytes: 64 << 20,
		})
		if err != nil {
			t.Fatalf("Compile ref: %v", err)
		}
		refRes, err := refCP.Execute(context.Background())
		if err != nil {
			t.Fatalf("Execute ref: %v", err)
		}
		getDirs := captureDictEvalSpillDirs(t)
		spillsBefore := dictDistinctPartSpillEvents.Load()
		tightCP, err := Compile(col, mgr, cases[0].plan, QueryOptions{
			Workers:        1,
			NullSemantics:  NullSemanticsSQL,
			MaxMemoryBytes: 144 << 10,
		})
		if err != nil {
			t.Fatalf("Compile tight: %v", err)
		}
		gotRes, err := tightCP.Execute(context.Background())
		if err != nil {
			t.Fatalf("Execute tight (144 KiB): %v", err)
		}
		if dictDistinctPartSpillEvents.Load() <= spillsBefore {
			t.Fatalf("expected spill events under 144 KiB")
		}
		assertSpillDirsCleaned(t, getDirs())
		if !reflect.DeepEqual(formatQueryRowsForParity(gotRes.Rows), formatQueryRowsForParity(refRes.Rows)) {
			t.Fatalf("spilled overlap parity mismatch")
		}
	})
}

func TestDictDistinctStringPartSpill_ParityAndCleanup(t *testing.T) {
	prevDisable := dictDistinctPartForceDisable.Swap(false)
	defer dictDistinctPartForceDisable.Store(prevDisable)

	col, mgr, cleanup := buildDictDistinctSpillTestCollection(t, 40000, true)
	defer cleanup()

	plan := QueryPlan{
		CollectionName: "spill_distinct",
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "k", Expr: Field("k")}},
			Aggs: []AggSpec{
				{Name: "cd", Op: AggCountDistinct, Expr: Field("v")},
				{Name: "cnt", Op: AggCountStar},
			},
		},
		OrderBy: []OrderBySpec{
			{Field: "cd", Desc: true},
			{Field: "k", Desc: false},
		},
	}

	refCP, err := Compile(col, mgr, plan, QueryOptions{
		Workers:        4,
		NullSemantics:  NullSemanticsSQL,
		MaxMemoryBytes: 64 << 20,
	})
	if err != nil {
		t.Fatalf("Compile ref: %v", err)
	}
	refRes, err := refCP.Execute(context.Background())
	if err != nil {
		t.Fatalf("Execute ref: %v", err)
	}

	getDirs := captureDictEvalSpillDirs(t)
	hitsBefore := dictDistinctStrPartExecHits.Load()
	spillsBefore := dictDistinctStrPartSpillEvents.Load()

	tightCP, err := Compile(col, mgr, plan, QueryOptions{
		Workers:        4,
		NullSemantics:  NullSemanticsSQL,
		MaxMemoryBytes: 512 << 10,
	})
	if err != nil {
		t.Fatalf("Compile tight: %v", err)
	}
	gotRes, err := tightCP.Execute(context.Background())
	if err != nil {
		t.Fatalf("Execute tight (512 KiB): %v", err)
	}
	t.Logf("str peakMem=%d spills=%d dirs=%d", gotRes.Stats.MemoryBytesUsed, dictDistinctStrPartSpillEvents.Load()-spillsBefore, len(getDirs()))
	if dictDistinctStrPartExecHits.Load() <= hitsBefore {
		t.Fatalf("expected execColumnarDictKeyPartitionedCountDistinctString activation")
	}
	if dictDistinctStrPartSpillEvents.Load() <= spillsBefore {
		t.Fatalf("expected string COUNT(DISTINCT) Phase-1 spill to trigger under 512 KiB budget")
	}
	dirs := getDirs()
	if len(dirs) == 0 {
		t.Fatalf("expected at least one spill dir to be created")
	}
	assertSpillDirsCleaned(t, dirs)

	got := formatQueryRowsForParity(gotRes.Rows)
	want := formatQueryRowsForParity(refRes.Rows)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("string spill parity mismatch (got %d rows, want %d rows):\ngot[0..5]:  %v\nwant[0..5]: %v",
			len(got), len(want), got[:min(5, len(got))], want[:min(5, len(want))])
	}
}

// Regression test (PRRT_kwDOWSOVKs7LN5BB): ensureStrSpillTmpBuf must never
// return more records than wantRecs even when shared memory frees between
// reservation attempts on a short tail.
func TestEnsureStrSpillTmpBuf_ShortTailNeverExceedsWantRecs(t *testing.T) {
	const wantRecs = 2
	const maxMem = int64(256)
	var curMem, peakMem atomic.Int64
	var tmp []byte
	var tmpHeld int64
	var stackRec [strDistinctRecBytes]byte

	// Pin memory so initial candidates fail, then free budget inside dropWriters
	// (simulating a peer releasing shared budget mid-attempt).
	curMem.Store(maxMem)
	dropWriters := func() error {
		curMem.Store(0)
		return nil
	}
	dst, gotRecs, err := ensureStrSpillTmpBuf(wantRecs, &tmp, &tmpHeld, stackRec[:], dropWriters, maxMem, &curMem, &peakMem)
	if err != nil {
		t.Fatalf("ensureStrSpillTmpBuf: %v", err)
	}
	if gotRecs < 1 || gotRecs > wantRecs {
		t.Fatalf("gotRecs=%d out of range [1..%d]", gotRecs, wantRecs)
	}
	if len(dst) < gotRecs*strDistinctRecBytes {
		t.Fatalf("len(dst)=%d < gotRecs*24=%d", len(dst), gotRecs*strDistinctRecBytes)
	}
	if tmpHeld > 0 {
		curMem.Add(-tmpHeld)
	}
	if curMem.Load() != 0 {
		t.Fatalf("curMem leaked: got %d, want 0", curMem.Load())
	}
}

// Regression test (PRRT_kwDOWSOVKs7LN5BF / PRRT_kwDOWSOVKs7LONBH): parallel
// Phase-2 spilled execution (budget >= 1 MiB so tinyBudget=false and
// phase2Workers > 1) retries an OOM-deferred spilled partition serially with
// its spill file intact, matches the unspilled reference output, and cleans up.
func TestDictDistinctPartSpill_ParallelPhase2RetryParity(t *testing.T) {
	prevDisable := dictDistinctPartForceDisable.Swap(false)
	defer dictDistinctPartForceDisable.Store(prevDisable)
	prevInject := dictDistinctPhase2SpillInjectRetryOOM.Swap(false)
	defer dictDistinctPhase2SpillInjectRetryOOM.Store(prevInject)

	// Build enough distinct (k, v) pairs to force Phase-1 spilling above 1 MiB
	// deterministically even when background compaction merges L0 parts into one
	// part (gcd(320, 65537) == 1 -> ~117K irreducible distinct pairs > 1 MiB),
	// while keeping tinyBudget=false so Phase 2 runs with phase2Workers > 1.
	col, mgr, cleanup := buildDictDistinctSpillTestCollectionWithValMod(t, 120000, false, 65537)
	defer cleanup()

	plan := QueryPlan{
		CollectionName: "spill_distinct",
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "k", Expr: Field("k")}},
			Aggs: []AggSpec{
				{Name: "cd", Op: AggCountDistinct, Expr: Field("v")},
			},
		},
		OrderBy: []OrderBySpec{
			{Field: "cd", Desc: true},
			{Field: "k", Desc: false},
		},
	}

	refCP, err := Compile(col, mgr, plan, QueryOptions{
		Workers:        4,
		NullSemantics:  NullSemanticsSQL,
		MaxMemoryBytes: 64 << 20,
	})
	if err != nil {
		t.Fatalf("Compile ref: %v", err)
	}
	refRes, err := refCP.Execute(context.Background())
	if err != nil {
		t.Fatalf("Execute ref: %v", err)
	}
	want := formatQueryRowsForParity(refRes.Rows)

	getDirs := captureDictEvalSpillDirs(t)
	spillsBefore := dictDistinctPartSpillEvents.Load()
	retriesBefore := dictDistinctPhase2SpillOOMRetries.Load()
	dictDistinctPhase2SpillInjectRetryOOM.Store(true)
	cp, err := Compile(col, mgr, plan, QueryOptions{
		Workers:        4,
		NullSemantics:  NullSemanticsSQL,
		MaxMemoryBytes: 1 << 20,
	})
	if err != nil {
		t.Fatalf("Compile(1 MiB): %v", err)
	}
	gotRes, err := cp.Execute(context.Background())
	if err != nil {
		t.Fatalf("Execute(1 MiB): %v", err)
	}
	if dictDistinctPartSpillEvents.Load() <= spillsBefore {
		t.Fatalf("expected spill events under 1 MiB")
	}
	if dictDistinctPhase2SpillOOMRetries.Load() <= retriesBefore {
		t.Fatalf("expected parallel Phase-2 spilled partition retry to fire (retriesBefore=%d after=%d)",
			retriesBefore, dictDistinctPhase2SpillOOMRetries.Load())
	}
	assertSpillDirsCleaned(t, getDirs())
	if got := formatQueryRowsForParity(gotRes.Rows); !reflect.DeepEqual(got, want) {
		t.Fatalf("parallel Phase-2 spill parity mismatch at 1 MiB")
	}
}

func seedWarmDictDistinctPoolsForTightBudgetTest() {
	wp := newDictDistinctWorkerParts(dictDistinctDefaultParts)
	for i := 0; i < dictDistinctDefaultParts; i++ {
		data, kind, raw := acquireDictSlab(dictSlabTier0Size)
		wp.parts[i].buf = data
		wp.parts[i].curKind = kind
		wp.parts[i].curRaw = raw
		wp.parts[i].capBytes = int64(cap(data))
	}
	releaseDictDistinctWorkerParts(wp, dictDistinctDefaultParts, nil)

	tbl := newDictDistinctPhase2Table(16384, 4)
	tbl.ensureEmptyEntryCap(8192)
	releaseDictDistinctPhase2Table(tbl)

	var used atomic.Int64
	var held int64
	ps := &pairFlatSet{
		tags:  make([]uint8, 8192),
		slots: make([]pairHashKV, 8192),
	}
	releaseDictDistinctPairSet(ps, &used, &held)
}

func TestDictDistinctPartSpill_WarmPoolsTightBudgetMultiWorkerParity(t *testing.T) {
	prevDisable := dictDistinctPartForceDisable.Swap(false)
	defer dictDistinctPartForceDisable.Store(prevDisable)

	col, mgr, cleanup := buildDictDistinctSpillTestCollection(t, 40000, false)
	defer cleanup()

	plan := QueryPlan{
		CollectionName: "spill_distinct",
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "k", Expr: Field("k")}},
			Aggs: []AggSpec{
				{Name: "cd", Op: AggCountDistinct, Expr: Field("v")},
				{Name: "cnt", Op: AggCountStar},
				{Name: "sm", Op: AggSum, Expr: Field("m")},
				{Name: "mn", Op: AggMin, Expr: Field("m")},
				{Name: "mx", Op: AggMax, Expr: Field("m")},
			},
		},
		OrderBy: []OrderBySpec{
			{Field: "cd", Desc: true},
			{Field: "k", Desc: false},
		},
	}

	refCP, err := Compile(col, mgr, plan, QueryOptions{
		Workers:        4,
		NullSemantics:  NullSemanticsSQL,
		MaxMemoryBytes: 64 << 20,
	})
	if err != nil {
		t.Fatalf("Compile ref: %v", err)
	}
	refRes, err := refCP.Execute(context.Background())
	if err != nil {
		t.Fatalf("Execute ref: %v", err)
	}
	want := formatQueryRowsForParity(refRes.Rows)

	for _, budget := range []int64{768 << 10, 1 << 20} {
		for iter := 0; iter < 3; iter++ {
			seedWarmDictDistinctPoolsForTightBudgetTest()
			getDirs := captureDictEvalSpillDirs(t)
			cp, err := Compile(col, mgr, plan, QueryOptions{
				Workers:        4,
				NullSemantics:  NullSemanticsSQL,
				MaxMemoryBytes: budget,
			})
			if err != nil {
				t.Fatalf("budget=%dKiB iter=%d Compile: %v", budget>>10, iter, err)
			}
			gotRes, err := cp.Execute(context.Background())
			if err != nil {
				t.Fatalf("budget=%dKiB iter=%d Execute with warm pools: %v", budget>>10, iter, err)
			}
			if gotRes.Stats.MemoryBytesUsed > budget {
				t.Fatalf("budget=%dKiB iter=%d peak memory %d exceeded budget %d", budget>>10, iter, gotRes.Stats.MemoryBytesUsed, budget)
			}
			assertSpillDirsCleaned(t, getDirs())
			if got := formatQueryRowsForParity(gotRes.Rows); !reflect.DeepEqual(got, want) {
				t.Fatalf("budget=%dKiB iter=%d warm-pool spill parity mismatch", budget>>10, iter)
			}
		}
	}
}
