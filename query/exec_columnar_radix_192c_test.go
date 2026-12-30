package query

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

func TestRadix192c_LayoutAndZeroCopySlabScaling(t *testing.T) {
	radixTestHooks.Store(nil)
	defer radixTestHooks.Store(nil)

	t.Run("chooseRadixPartitionLayout", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			workers   int
			maxMem    int64
			wantParts int
			wantBuf   int
		}{
			{"16w_unbounded", 16, 0, 512, 4096},
			{"48w_unbounded", 48, 0, 512, 4096},
			{"64w_unbounded", 64, 0, 512, 4096},
			{"192w_unbounded", 192, 0, 512, 4096},
			{"16w_4GiB", 16, 4 << 30, 1024, 4096},
			{"48w_4GiB", 48, 4 << 30, 1024, 4096},
			{"64w_4GiB", 64, 4 << 30, 512, 4096},
			{"192w_4GiB", 192, 4 << 30, 512, 4096},
			{"192w_64GiB", 192, 64 << 30, 512, 4096},
			// Tight budgets scale against phase1ScatterWorkers(workers) (<= 48),
			// keeping 64w and 192w identical and bounded by maxMem/4.
			{"16w_16MiB", 16, 16 << 20, 256, 1024},
			{"48w_16MiB", 48, 16 << 20, 64, 1024},
			{"64w_16MiB", 64, 16 << 20, 64, 1024},
			{"192w_16MiB", 192, 16 << 20, 64, 1024},
		} {
			gotParts, gotBuf := chooseRadixPartitionLayout(tc.workers, tc.maxMem)
			if gotParts != tc.wantParts || gotBuf != tc.wantBuf {
				t.Errorf("%s: chooseRadixPartitionLayout(%d, %d) = (%d, %d), want (%d, %d)",
					tc.name, tc.workers, tc.maxMem, gotParts, gotBuf, tc.wantParts, tc.wantBuf)
			}
			if tc.maxMem > 0 {
				p1w := phase1ScatterWorkers(tc.workers)
				staging := int64(p1w) * int64(gotParts) * int64(gotBuf)
				if staging > tc.maxMem/4 {
					t.Errorf("%s: Phase-1 staging=%d exceeds maxMem/4=%d (p1w=%d parts=%d buf=%d)",
						tc.name, staging, tc.maxMem/4, p1w, gotParts, gotBuf)
				}
			}
		}
	})

	t.Run("chooseRadixZeroCopyMaxSlabWithReserved_Phase1Capped", func(t *testing.T) {
		for _, w := range []int{16, 48, 64, 192} {
			p1w := phase1ScatterWorkers(w)
			for _, maxMem := range []int64{0, 16 << 20, 512 << 20, 3 << 30, 4 << 30, 64 << 30} {
				parts, _ := chooseRadixPartitionLayout(w, maxMem)
				store := newRadixSpillStore(parts, maxMem, "")
				trigger := store.spillTrigger
				store.Close()

				reserved := int64(0)
				if maxMem >= 4096 {
					// Simulate dictPinCap (maxMem/4) deducted from spillTrigger.
					reserved = maxMem / 4
					if trigger > reserved+4096 {
						trigger -= reserved
					} else if maxMem/4 >= 1024 {
						trigger = maxMem / 4
					}
				}
				slab := chooseRadixZeroCopyMaxSlabWithInputs(p1w, parts, maxMem, trigger, reserved, math.MaxInt64)
				if maxMem > 0 && slab > 0 {
					worst := trigger + reserved + int64(p1w)*int64(parts)*int64(slab)
					if worst > maxMem {
						t.Errorf("w=%d (p1w=%d) parts=%d maxMem=%d: trigger(%d)+reserved(%d)+slabBudget(%d)=%d > maxMem",
							w, p1w, parts, maxMem, trigger, reserved, int64(p1w)*int64(parts)*int64(slab), worst)
					}
				}
			}
		}

		// Capping Phase-1 at phase1ScatterWorkers(192)=48 unlocks 8 KiB slabs on
		// large-budget 512-partition runs (2x larger than 4 KiB under uncapped 192w).
		p1w192 := phase1ScatterWorkers(192)
		slab192Cap := chooseRadixZeroCopyMaxSlabWithInputs(p1w192, 512, 64<<30, 56<<30, 0, math.MaxInt64)
		if slab192Cap < radixMemSlabSmallBytes {
			t.Fatalf("192c capped (p1w=%d) 512p@64GiB: got slab=%d, want >= %d",
				p1w192, slab192Cap, radixMemSlabSmallBytes)
		}
		slab192Unbounded := chooseRadixZeroCopyMaxSlabWithInputs(p1w192, 512, 0, 0, 0, math.MaxInt64)
		if slab192Unbounded < radixMemSlabTinyBytes {
			t.Fatalf("192c capped (p1w=%d) 512p unbounded: got slab=%d, want >= %d",
				p1w192, slab192Unbounded, radixMemSlabTinyBytes)
		}
	})
}

func openRadix192cMultiPartFixture(tb testing.TB, rows []map[string]any, batchSize int) cb4TestFixture {
	tb.Helper()
	opts := treedb.OptionsFor(treedb.ProfileDurable, tb.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanupDB, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		tb.Fatalf("open backend: %v", err)
	}
	mgr := collections.NewCollectionManager(d)

	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "r192_row",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("create r192_row: %v", err)
	}

	colSpecJSON := `{
		"document_format": "json",
		"primary_layout": "row",
		"column_sidecars": {
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "WatchID", "path": "WatchID", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "UserID", "path": "UserID", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "ClientIP", "path": "ClientIP", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "SearchEngineID", "path": "SearchEngineID", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "IsRefresh", "path": "IsRefresh", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "ResolutionWidth", "path": "ResolutionWidth", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "SearchPhrase", "path": "SearchPhrase", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"},
				{"name": "URL", "path": "URL", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"}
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
		Name:    "r192_col",
		Options: colOpts,
	}); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("create r192_col: %v", err)
	}

	rowCol, err := mgr.OpenCollection("r192_row")
	if err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("open r192_row: %v", err)
	}
	colCol, err := mgr.OpenCollection("r192_col")
	if err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("open r192_col: %v", err)
	}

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
		if _, err := rowCol.InsertBatch(ids, docs); err != nil {
			tb.Fatalf("insert row batch: %v", err)
		}
		if _, err := colCol.InsertBatch(ids, docs); err != nil {
			tb.Fatalf("insert col batch: %v", err)
		}
	}

	return cb4TestFixture{
		mgr:    mgr,
		rowCol: rowCol,
		colCol: colCol,
		close: func() {
			_ = mgr.Close()
			_ = cleanupDB()
		},
	}
}

func TestRadix192c_EndToEndParityAndParallelFlush(t *testing.T) {
	// 20 parts x 256 rows = 5,120 rows so Phase 1 activates many concurrent
	// workers (up to phase1ScatterWorkers) and exercises parallel post-Phase-1
	// localPreAgg + staging/zero-copy flush and Phase 2 fan-in under -race.
	const totalRows = 5120
	rows := make([]map[string]any, 0, totalRows)
	for i := 0; i < totalRows; i++ {
		rec := map[string]any{
			"WatchID":         int64(10000 + (i % 509)),
			"UserID":          int64(1000 + (i % 97)),
			"ClientIP":        int64(500 + (i % 43)),
			"SearchEngineID":  int64(i % 11),
			"IsRefresh":       int64(i % 3),
			"ResolutionWidth": int64(800 + (i%6)*160),
			"SearchPhrase":    fmt.Sprintf("phrase-%d", i%53),
			"URL":             fmt.Sprintf("https://example.com/path/%d", i%131),
		}
		if i%7 == 0 {
			rec["SearchPhrase"] = ""
		}
		if i%23 == 0 {
			rec["UserID"] = nil
		}
		if i%29 == 0 {
			rec["ClientIP"] = nil
		}
		if i%31 == 0 {
			rec["URL"] = nil
		}
		if i%37 == 0 {
			rec["SearchPhrase"] = nil
		}
		if i%19 == 0 {
			rec["IsRefresh"] = nil
			rec["ResolutionWidth"] = nil
		}
		rows = append(rows, rec)
	}

	fx := openRadix192cMultiPartFixture(t, rows, 256)
	defer fx.close()

	cases := []struct {
		name string
		plan QueryPlan
	}{
		{
			name: "Q15_Int64_LocalPreAgg",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "UserID", Expr: Field("UserID")}},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("UserID"), Desc: false, NullsLast: true},
				},
				Limit: 25,
			},
		},
		{
			name: "Q32_PairInt64_CountSumAvg",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "SearchEngineID", Expr: Field("SearchEngineID")},
						{Name: "ClientIP", Expr: Field("ClientIP")},
					},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
						{Name: "a", Op: AggAvg, Expr: Field("ResolutionWidth")},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("SearchEngineID"), Desc: false, NullsLast: true},
					{Expr: Field("ClientIP"), Desc: false, NullsLast: true},
				},
				Limit: 25,
			},
		},
		{
			name: "Q33_DictString_Filtered",
			plan: QueryPlan{
				Filter: Bin(OpNeq, Field("URL"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("URL"), Desc: false, NullsLast: true},
				},
				Limit: 25,
			},
		},
		{
			name: "Q18_ThreeKey_Int64Int64String",
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "UserID", Expr: Field("UserID")},
						{Name: "SearchEngineID", Expr: Field("SearchEngineID")},
						{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
					},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("UserID"), Desc: false, NullsLast: true},
					{Expr: Field("SearchEngineID"), Desc: false, NullsLast: true},
					{Expr: Field("SearchPhrase"), Desc: false, NullsLast: true},
				},
				Limit: 25,
			},
		},
	}

	// Compute row-scan ground truth once per query.
	wantByCase := make(map[string][]Row, len(cases))
	for _, tc := range cases {
		cpRow, err := Compile(fx.rowCol, fx.mgr, tc.plan, QueryOptions{
			NullSemantics: NullSemanticsSQL,
			Workers:       4,
		})
		if err != nil {
			t.Fatalf("%s compile row: %v", tc.name, err)
		}
		resRow, err := cpRow.Execute(context.Background())
		if err != nil {
			t.Fatalf("%s execute row: %v", tc.name, err)
		}
		wantByCase[tc.name] = resRow.Rows
	}

	configs := []struct {
		name      string
		workers   int
		maxMem    int64
		wantSpill bool
	}{
		{"64w_unbounded", 64, 0, false},
		{"192w_unbounded", 192, 0, false},
		{"64w_tight_spill", 64, 256 << 10, true},
		{"192w_tight_spill", 192, 256 << 10, true},
	}

	for _, cfg := range configs {
		cfg := cfg
		t.Run(cfg.name, func(t *testing.T) {
			sawSpill := false
			for _, tc := range cases {
				opts := QueryOptions{
					NullSemantics:  NullSemanticsSQL,
					Workers:        cfg.workers,
					MaxMemoryBytes: cfg.maxMem,
				}
				got, _, tel := runPlanWithRadixToggle(t, fx.colCol, fx.mgr, tc.plan, opts, false)
				if !tel.usedRadix {
					t.Fatalf("%s/%s: expected radix path to be used", cfg.name, tc.name)
				}
				if tel.spillCount > 0 {
					sawSpill = true
				}
				assertRowsExactMatch(t, cfg.name+"/"+tc.name, got, wantByCase[tc.name], true)
			}
			if cfg.wantSpill && !sawSpill {
				t.Fatalf("%s: expected tight MaxMemoryBytes=%d to exercise disk spilling across at least one query", cfg.name, cfg.maxMem)
			}
		})
	}
}

func TestRadix192c_ParallelFlushCancelAndErrorSafety(t *testing.T) {
	// Build a multi-part fixture (24 parts x 256 rows = 6,144 rows) so Phase 1
	// populates many active workers and enters the production parallel flush
	// coordinator in execRadixGroupByPass. With forcePartitions=128 and
	// MaxMemoryBytes=128KiB (spillTrigger=64KiB), per-worker partition staging
	// holds only a few tuples during Phase 1 (zero spills in Phase 1), then the
	// post-Phase-1 parallel flush coordinator pushes store.liveMemBytes over
	// spillTrigger across concurrent workers.
	const totalRows = 6144
	rows := make([]map[string]any, 0, totalRows)
	for i := 0; i < totalRows; i++ {
		rows = append(rows, map[string]any{
			"WatchID":         int64(10000 + i),
			"UserID":          int64(1000 + (i % 509)),
			"ClientIP":        int64(500 + (i % 97)),
			"SearchEngineID":  int64(i % 13),
			"IsRefresh":       int64(i % 2),
			"ResolutionWidth": int64(800 + (i%5)*160),
			"SearchPhrase":    fmt.Sprintf("p-%d", i%61),
			"URL":             fmt.Sprintf("https://example.com/%d", i%127),
		})
	}
	fx := openRadix192cMultiPartFixture(t, rows, 256)
	defer fx.close()

	plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "SearchEngineID", Expr: Field("SearchEngineID")},
				{Name: "ClientIP", Expr: Field("ClientIP")},
			},
			Aggs: []AggSpec{
				{Name: "c", Op: AggCountStar},
				{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
			},
		},
		OrderBy: []OrderBySpec{
			{Expr: Field("c"), Desc: true},
			{Expr: Field("SearchEngineID"), Desc: false, NullsLast: true},
			{Expr: Field("ClientIP"), Desc: false, NullsLast: true},
		},
		Limit: 25,
	}

	cpRow, err := Compile(fx.rowCol, fx.mgr, plan, QueryOptions{
		NullSemantics: NullSemanticsSQL,
		Workers:       4,
	})
	if err != nil {
		t.Fatalf("compile row baseline: %v", err)
	}
	resRow, err := cpRow.Execute(context.Background())
	if err != nil {
		t.Fatalf("exec row baseline: %v", err)
	}
	wantRows := resRow.Rows

	t.Run("ExecRadixGroupByPass_SpillErrorDuringParallelFlush", func(t *testing.T) {
		defer radixTestHooks.Store(nil)

		var (
			hookCalls   atomic.Int64
			capturedMu  sync.Mutex
			capturedDir string
		)
		radixTestHooks.Store(&radixSpillTestHooks{
			forcePartitions: 128,
			onSpillDir: func(dir string) {
				hookCalls.Add(1)
				capturedMu.Lock()
				capturedDir = dir
				capturedMu.Unlock()
				// Remove the spill directory right before spillPartitionLocked
				// calls os.Create(part_XXXX.bin), injecting a deterministic
				// real spill error (os.ErrNotExist) inside the production
				// parallel flush coordinator after workers have started.
				_ = os.RemoveAll(dir)
			},
		})

		cp, err := Compile(fx.colCol, fx.mgr, plan, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        16,
			MaxMemoryBytes: 128 << 10,
		})
		if err != nil {
			t.Fatalf("compile: %v", err)
		}
		_, execErr := cp.Execute(context.Background())
		if hookCalls.Load() == 0 {
			t.Fatalf("expected onSpillDir hook to fire during parallel flush")
		}
		if execErr == nil {
			t.Fatalf("expected spill error from execRadixGroupByPass, got nil")
		}
		if !errors.Is(execErr, os.ErrNotExist) || !strings.Contains(execErr.Error(), "create spill partition file") {
			t.Fatalf("expected original wrapped spill os.ErrNotExist error, got: %v", execErr)
		}
		capturedMu.Lock()
		dir := capturedDir
		capturedMu.Unlock()
		if dir != "" {
			if _, statErr := os.Stat(dir); !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("expected spill dir %q to be absent after error, statErr=%v", dir, statErr)
			}
		}

		// Verify pooled worker state was cleanly released by running a clean
		// follow-up query with hooks disabled and checking exact parity.
		radixTestHooks.Store(nil)
		got, _, tel := runPlanWithRadixToggle(t, fx.colCol, fx.mgr, plan, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        16,
			MaxMemoryBytes: 128 << 10,
		}, false)
		if !tel.usedRadix {
			t.Fatalf("expected follow-up query to use radix path")
		}
		assertRowsExactMatch(t, "followup_after_spill_error", got, wantRows, true)
	})

	t.Run("ExecRadixGroupByPass_CancelDuringParallelFlush", func(t *testing.T) {
		defer radixTestHooks.Store(nil)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		var (
			hookCalls   atomic.Int64
			capturedMu  sync.Mutex
			capturedDir string
		)
		radixTestHooks.Store(&radixSpillTestHooks{
			forcePartitions: 128,
			onSpillDir: func(dir string) {
				hookCalls.Add(1)
				capturedMu.Lock()
				capturedDir = dir
				capturedMu.Unlock()
				// Cancel context mid-flush after workers have started spilling
				// so sibling flush goroutines observe flushCtx cancellation.
				cancel()
			},
		})

		cp, err := Compile(fx.colCol, fx.mgr, plan, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        16,
			MaxMemoryBytes: 128 << 10,
		})
		if err != nil {
			t.Fatalf("compile: %v", err)
		}
		_, execErr := cp.Execute(ctx)
		if hookCalls.Load() == 0 {
			t.Fatalf("expected onSpillDir hook to fire mid-flush before cancellation")
		}
		if !errors.Is(execErr, context.Canceled) {
			t.Fatalf("expected context.Canceled from execRadixGroupByPass, got: %v", execErr)
		}

		// Verify store.Close() cleaned up the spill directory before return.
		capturedMu.Lock()
		dir := capturedDir
		capturedMu.Unlock()
		if dir != "" {
			if _, statErr := os.Stat(dir); !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("expected store.Close() to remove spill dir %q on cancel, statErr=%v", dir, statErr)
			}
		}

		// Verify clean follow-up execution after mid-flush cancellation.
		radixTestHooks.Store(nil)
		got, _, tel := runPlanWithRadixToggle(t, fx.colCol, fx.mgr, plan, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        16,
			MaxMemoryBytes: 128 << 10,
		}, false)
		if !tel.usedRadix {
			t.Fatalf("expected follow-up query to use radix path")
		}
		assertRowsExactMatch(t, "followup_after_cancel", got, wantRows, true)
	})

	t.Run("FlushAllFrom_MidFlightCancelAndWorkerRelease", func(t *testing.T) {
		const numParts = 128
		const numWorkers = 8

		store := newRadixSpillStore(numParts, 0, "")
		defer store.Close()

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		// Cancel context dynamically after workers have started and polled ctx
		// at least once (i==0), verifying sibling workers observe cancellation
		// mid-loop (at i==16) and release() clears all worker state.
		var errChecks atomic.Int64
		midCtx := &cancelAfterNthErrCtx{
			Context: ctx,
			cancel:  cancel,
			failAt:  int64(numWorkers + 1),
			onBefore: func(_ int64) {
				errChecks.Add(1)
			},
		}

		workers := make([]*radixPhase1Worker, numWorkers)
		for wi := 0; wi < numWorkers; wi++ {
			zc := acquireRadixPhase1ZeroCopyBufs(numParts)
			ws := &radixPhase1Worker{
				zcMeta:   zc,
				zeroCopy: true,
				maxSlab:  radixMemSlabTinyBytes,
				bufs:     zc.bufs,
				counts:   zc.counts,
				flushes:  zc.flushes,
			}
			for p := 0; p < numParts; p++ {
				ch := acquireRadixSpillChunk(radixMemSlabTinyBytes)
				ch = append(ch, make([]byte, 32)...)
				ws.bufs[p] = ch
				ws.counts[p] = 1
			}
			workers[wi] = ws
		}

		var (
			canceledCount atomic.Int64
			wg            sync.WaitGroup
		)
		startGate := make(chan struct{})
		for wi := 0; wi < numWorkers; wi++ {
			startPart := (wi * numParts) / numWorkers
			wg.Add(1)
			go func(w *radixPhase1Worker, sp int) {
				defer wg.Done()
				defer w.release()
				<-startGate
				err := w.flushAllFrom(midCtx, store, sp)
				if errors.Is(err, context.Canceled) {
					canceledCount.Add(1)
				} else if err != nil {
					t.Errorf("unexpected non-cancel error: %v", err)
				}
			}(workers[wi], startPart)
		}
		close(startGate)
		wg.Wait()

		if canceledCount.Load() == 0 {
			t.Fatalf("expected sibling workers to observe mid-flight context.Canceled (checks=%d)", errChecks.Load())
		}
		for wi, w := range workers {
			if w.bufs != nil || w.zcMeta != nil || w.staging != nil || w.localPreAgg != nil {
				t.Fatalf("worker %d state not cleanly released: bufs=%v zcMeta=%v staging=%v localPreAgg=%v",
					wi, w.bufs != nil, w.zcMeta != nil, w.staging != nil, w.localPreAgg != nil)
			}
		}
	})

	t.Run("ProductionCoordinator_MidFlushSpillErrorAndReleaseL1Scratch", func(t *testing.T) {
		const numParts = 64
		const numWorkers = 16

		blocker := filepath.Join(t.TempDir(), "not_a_dir")
		if err := os.WriteFile(blocker, []byte("x"), 0o600); err != nil {
			t.Fatalf("write blocker: %v", err)
		}
		store := newRadixSpillStore(numParts, 256, filepath.Join(blocker, "spill"))
		defer store.Close()
		store.spillTrigger = 1

		wStates := make([]*radixPhase1Worker, numWorkers)
		workersCopy := make([]*radixPhase1Worker, numWorkers)
		for wi := 0; wi < numWorkers; wi++ {
			st := acquireRadixPhase1Staging(numParts, radixMinWorkerBufBytes)
			ws := &radixPhase1Worker{
				staging: st,
				bufs:    st.bufs,
				counts:  st.counts,
			}
			for p := 0; p < numParts; p++ {
				ws.bufs[p] = append(ws.bufs[p], make([]byte, 24)...)
				ws.counts[p] = 1
			}
			wStates[wi] = ws
			workersCopy[wi] = ws
		}
		err := flushRadixPhase1Workers(context.Background(), wStates, store, 0, numParts)
		if err == nil {
			t.Fatalf("expected spill error from production flush coordinator")
		}
		if errors.Is(err, context.Canceled) {
			t.Fatalf("expected original spill error, got context.Canceled: %v", err)
		}
		for wi := range wStates {
			if wStates[wi] != nil {
				t.Fatalf("worker %d slot not cleared before coordinator returned", wi)
			}
			if workersCopy[wi].staging != nil || workersCopy[wi].bufs != nil {
				t.Fatalf("worker %d staging buffers not released before coordinator returned", wi)
			}
		}

		// Verify releaseL1StageScratch returns idle scatter scratch to the shared
		// Phase-1 budget before draining so resident chunks avoid false spills.
		store2 := newRadixSpillStore(4, 16<<10, t.TempDir())
		defer store2.Close()
		var extraMem atomic.Int64
		store2.phase1ExtraMem = &extraMem
		store2.phase1Cap = 16 << 10
		ws2 := &radixPhase1Worker{
			oversizeMem: &extraMem,
			oversizeCap: 16 << 10,
			phase1Store: store2,
		}
		if !ws2.tryReserveL1StageDelta(12<<10, store2) {
			t.Fatalf("reserve L1 stage scratch failed")
		}
		ws2.l1StageMem = 12 << 10
		ws2.releaseL1StageScratch()
		if extraMem.Load() != 0 || ws2.l1StageMem != 0 {
			t.Fatalf("releaseL1StageScratch did not release scratch: extraMem=%d l1StageMem=%d", extraMem.Load(), ws2.l1StageMem)
		}
		if err := store2.AppendChunk(0, make([]byte, 4096), 1); err != nil {
			t.Fatalf("AppendChunk after releasing scratch: %v", err)
		}
		if store2.spilledBytes.Load() != 0 {
			t.Fatalf("expected 4KiB chunk to remain resident after releasing L1 scratch, spilledBytes=%d", store2.spilledBytes.Load())
		}
	})
}
