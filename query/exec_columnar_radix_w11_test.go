package query

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

func TestRadixW11_L2SubSplitShapeRestrictionAnd4GBudget(t *testing.T) {
	radixTestHooks.Store(nil)
	defer radixTestHooks.Store(nil)

	if radixMaxRetainedL2SubBufBytes != 4<<20 {
		t.Fatalf("radixMaxRetainedL2SubBufBytes=%d want %d", radixMaxRetainedL2SubBufBytes, 4<<20)
	}

	// Verify worstCasePhase2TableBytes is a sound upper bound on exact pre-sized
	// radixPartTable.memBytes() across shapes and Go large-object page boundaries.
	plans := []*radixGroupByPlan{
		{shape: radixShapeInt64, countStarOnly: true},
		{
			shape: radixShapeInt64Pair,
			aggs:  []radixAggSpec{{op: AggCountStar}, {op: AggSum}, {op: AggAvg}},
		},
		{shape: radixShapeString, hasStrKey: true, countStarOnly: true},
		{shape: radixShapeInt64String, hasStrKey: true, countStarOnly: true},
		{shape: radixShapeInt64Int64String, hasStrKey: true, countStarOnly: true},
	}
	for _, p := range plans {
		for _, rows := range []int64{65, 512, 1500, 2050, 6125, 12000} {
			tb := rows * 48
			wc := p.worstCasePhase2TableBytes(rows, tb, p.hasStrKey)
			tbl, err := newRadixPartTableInternal(p, 0, rows, tb, wc, NullSemanticsSQL, false, p.hasStrKey, true)
			if err != nil {
				t.Fatalf("shape=%d rows=%d wc=%d: newRadixPartTableInternal failed: %v", p.shape, rows, wc, err)
			}
			if got := tbl.memBytes(); got > wc {
				t.Fatalf("shape=%d rows=%d: actual memBytes=%d > worstCase=%d", p.shape, rows, got, wc)
			}
			if !reusableTableFitsBudget(tbl, p, rows, tb, p.hasStrKey, wc) {
				t.Fatalf("shape=%d rows=%d: reusableTableFitsBudget rejected exact-sized table at budget=%d (mem=%d)", p.shape, rows, wc, tbl.memBytes())
			}
			releaseRadixPartTable(tbl)
		}
	}

	// Verify selective shrinkIfOversized drops only oversized sub-buffers instead
	// of clearing all 16 sub-buffers when total slightly exceeds 4 MiB.
	s := &radixL2SubSplitter{}
	s.prepare(16, 256<<10) // 16 * 256 KiB = 4 MiB exact
	s.bufs[3] = growRadixL2SubBuf(s.bufs[3], 40)
	if s.totalCapBytes() <= radixMaxRetainedL2SubBufBytes {
		t.Fatalf("expected totalCapBytes > 4 MiB after growth, got %d", s.totalCapBytes())
	}
	s.shrinkIfOversized(radixMaxRetainedL2SubBufBytes)
	if s.totalCapBytes() > radixMaxRetainedL2SubBufBytes {
		t.Fatalf("totalCapBytes=%d still exceeds 4 MiB after shrink", s.totalCapBytes())
	}
	nonNil := 0
	for _, b := range s.bufs {
		if b != nil {
			nonNil++
		}
	}
	if nonNil < 14 {
		t.Fatalf("expected selective shrink to retain >=14/16 sub-buffers, retained %d", nonNil)
	}

	// Verify exact tight-budget Q32 execution right near the L2 budget boundary
	// succeeds without errRadixPartitionTooLarge or leaked spill directories.
	const numRows = 60000
	rows := make([]map[string]any, numRows)
	for i := 0; i < numRows; i++ {
		rows[i] = map[string]any{
			"WatchID":         int64(100000 + i),
			"ClientIP":        int64(i % 1021),
			"IsRefresh":       int64(i & 1),
			"ResolutionWidth": int64(800 + (i%5)*160),
		}
	}
	fx := openCB4TestFixture(t, rows)
	defer fx.close()

	plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "WatchID", Expr: Field("WatchID")},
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
			{Expr: Field("WatchID"), Desc: false},
		},
		Limit: 20,
	}
	want, _, _ := runPlanWithRadixToggle(t, fx.colCol, fx.mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2}, true)

	for _, budget := range []int64{4 << 20, 8 << 20, 16 << 20} {
		var dirMu sync.Mutex
		var spillDirs []string
		var tel radixExecTelemetry
		radixTestHooks.Store(&radixSpillTestHooks{
			forcePartitions: 2,
			onSpillDir: func(dir string) {
				dirMu.Lock()
				spillDirs = append(spillDirs, dir)
				dirMu.Unlock()
			},
			onComplete: func(s radixExecTelemetry) { tel = s },
		})
		cp, err := Compile(fx.colCol, fx.mgr, plan, QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        2,
			MaxMemoryBytes: budget,
		})
		if err != nil {
			radixTestHooks.Store(nil)
			t.Fatalf("Compile budget=%d: %v", budget, err)
		}
		res, err := cp.Execute(context.Background())
		radixTestHooks.Store(nil)
		if err != nil {
			t.Fatalf("Execute budget=%d: %v", budget, err)
		}
		if !tel.usedRadix {
			t.Fatalf("budget=%d: expected radix path", budget)
		}
		assertRowsExactMatch(t, fmt.Sprintf("budget_%d", budget), res.Rows, want, true)
		for _, d := range spillDirs {
			if _, statErr := os.Stat(d); !os.IsNotExist(statErr) {
				t.Fatalf("budget=%d: leaked spill dir %s", budget, d)
			}
		}
	}
}

func TestRadixW11_LocalPreAggCutoff_15PctRetained_NearUniqueBails(t *testing.T) {
	ctx := context.Background()
	cp := &CompiledPlan{opts: QueryOptions{NullSemantics: NullSemanticsSQL}}
	plan := &radixGroupByPlan{
		shape:               radixShapeInt64,
		numIntKeys:          1,
		intKeys:             [2]radixIntKeySource{{colSlot: 0}},
		strKeySlot:          -1,
		packHashMask:        true,
		keyOffset:           8,
		fixedBytes:          16,
		preAggFixedBytes:    24,
		countStarOnly:       true,
		supportsLocalPreAgg: true,
		preAggBit:           1 << 1,
		aggs:                []radixAggSpec{{op: AggCountStar, inputIdx: -1, valPos: -1}},
	}

	runStream := func(dupRateMode string) bool {
		store := newRadixSpillStore(16, 0, "")
		defer store.Close()
		zc := acquireRadixPhase1ZeroCopyBufs(16)
		w := &radixPhase1Worker{
			zcMeta:   zc,
			zeroCopy: true,
			maxSlab:  radixMemSlabBytes,
			bufs:     zc.bufs,
			counts:   zc.counts,
			flushes:  zc.flushes,
		}
		defer w.release()
		const batchRows = 8192
		vals := make([]int64, batchRows)
		for bIdx := 0; bIdx < 48; bIdx++ {
			base := bIdx * batchRows
			for i := 0; i < batchRows; i++ {
				g := base + i
				switch dupRateMode {
				case "17pct":
					// 6 rows -> 5 distinct keys (~16.7% hit rate, >= 12.5% threshold).
					vals[i] = int64(g - g/6)
				case "2pct":
					// 50 rows -> 49 distinct keys (~2.0% hit rate, < 4.8% nearUnique).
					vals[i] = int64(g - g/50)
				}
			}
			batch := &collections.ProjectedColumnBatch{
				Rows: batchRows,
				Columns: []collections.ProjectedColumnSlice{
					{Name: "k", Kind: collections.ProjectedColumnInt64, Int64s: vals},
				},
			}
			if err := cp.partitionBatchRadix(ctx, plan, batch, w, store, 60, 16, false, -1, false, nil, nil); err != nil {
				t.Fatalf("%s batch %d: %v", dupRateMode, bIdx, err)
			}
		}
		return w.localPreAgg != nil && w.localPreAgg.disabled
	}

	if disabled := runStream("17pct"); disabled {
		t.Fatalf("17%% duplicate stream should keep local pre-agg enabled, got disabled=true")
	}
	if disabled := runStream("2pct"); !disabled {
		t.Fatalf("2%% near-unique stream should fast-bail and disable local pre-agg, got disabled=false")
	}
}

func TestRadixW11_PreFilterGranuleAndAlwaysTrueParity(t *testing.T) {
	col, mgr, cleanup := buildRadixW11ColumnCollection(t, 4, 65536)
	defer cleanup()

	cases := []struct {
		name               string
		plan               QueryPlan
		ordered            bool
		unordered          bool
		expectGranPruned   bool
		expectSkippedFOnly bool
		forceSampledParts  int
	}{
		{
			name:             "NumericPair_WhereStrNeqEmpty",
			ordered:          true,
			expectGranPruned: false, // zone maps prune SearchPhrase="" granules directly
			plan: QueryPlan{
				Filter: Neq(Field("SearchPhrase"), Lit(StringValue(""))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "WatchID", Expr: Field("WatchID")},
						{Name: "ClientIP", Expr: Field("ClientIP")},
					},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("WatchID"), Desc: false},
				},
				Limit: 25,
			},
		},
		{
			name:             "NumericPair_MultiRangeAndStr_FilterOnly",
			ordered:          true,
			expectGranPruned: false, // SearchPhrase="" granules are pruned at zone-map layer
			plan: QueryPlan{
				Filter: And(
					Eq(Field("CounterID"), Lit(Int64Value(62))),
					Neq(Field("SearchPhrase"), Lit(StringValue(""))),
				),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "WatchID", Expr: Field("WatchID")},
						{Name: "ClientIP", Expr: Field("ClientIP")},
					},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "a", Op: AggAvg, Expr: Field("ResolutionWidth")},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("WatchID"), Desc: false},
				},
				Limit: 25,
			},
		},
		{
			name:               "NumericSingle_AlwaysTrueRangeGranules",
			ordered:            true,
			expectGranPruned:   false,
			expectSkippedFOnly: true,
			plan: QueryPlan{
				Filter: And(
					Bin(OpGte, Field("CounterID"), Lit(Int64Value(10))),
					Bin(OpLte, Field("CounterID"), Lit(Int64Value(200))),
				),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "ClientIP", Expr: Field("ClientIP")}},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("ClientIP"), Desc: false},
				},
				Limit: 25,
			},
		},
		{
			name:             "NumericPair_CounterEq62_PreFilterGranulePrunes",
			ordered:          true,
			expectGranPruned: true,
			plan: QueryPlan{
				Filter: Eq(Field("CounterID"), Lit(Int64Value(62))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "WatchID", Expr: Field("WatchID")},
						{Name: "ClientIP", Expr: Field("ClientIP")},
					},
					Aggs: []AggSpec{
						{Name: "c", Op: AggCountStar},
						{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
					},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("WatchID"), Desc: false},
				},
				Limit: 25,
			},
		},
		{
			name:    "SameColDictFilter_MultiPredWithAlwaysTrue",
			ordered: true,
			plan: QueryPlan{
				Filter: And(
					Neq(Field("URL"), Lit(StringValue(""))),
					Bin(OpGte, Field("URL"), Lit(StringValue("https://example.org/item/0000000"))),
				),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("c"), Desc: true},
					{Expr: Field("URL"), Desc: false},
				},
				Limit: 20,
			},
		},
		{
			name:              "NumericPair_UnorderedLimit_Sampled_PreFilterGranule",
			unordered:         true,
			expectGranPruned:  true,
			forceSampledParts: 8,
			plan: QueryPlan{
				Filter: And(
					Eq(Field("CounterID"), Lit(Int64Value(62))),
					Neq(Field("SearchPhrase"), Lit(StringValue(""))),
				),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "WatchID", Expr: Field("WatchID")},
						{Name: "ClientIP", Expr: Field("ClientIP")},
					},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
				Limit: 15,
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.unordered {
				fullPlan := tc.plan
				fullPlan.Limit = 0
				wantAll, _, _ := runPlanWithRadixToggle(t, col, mgr, fullPlan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4}, true)
				truth := make(map[string]Row, len(wantAll))
				for _, r := range wantAll {
					truth[fmt.Sprintf("%v|%v", r.Values[0], r.Values[1])] = r
				}
				var tel radixExecTelemetry
				radixTestHooks.Store(&radixSpillTestHooks{
					forcePartitions:  32,
					forceSampleParts: tc.forceSampledParts,
					onComplete:       func(s radixExecTelemetry) { tel = s },
				})
				defer radixTestHooks.Store(nil)
				cp, err := Compile(col, mgr, tc.plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4})
				if err != nil {
					t.Fatalf("Compile: %v", err)
				}
				res, err := cp.Execute(context.Background())
				if err != nil {
					t.Fatalf("Execute: %v", err)
				}
				if !tel.usedRadix {
					t.Fatalf("expected radix path")
				}
				if len(res.Rows) != tc.plan.Limit {
					t.Fatalf("got %d rows want %d", len(res.Rows), tc.plan.Limit)
				}
				for _, r := range res.Rows {
					k := fmt.Sprintf("%v|%v", r.Values[0], r.Values[1])
					wr, ok := truth[k]
					if !ok {
						t.Fatalf("unexpected group %s", k)
					}
					assertRowsExactMatch(t, tc.name, []Row{r}, []Row{wr}, true)
				}
				return
			}

			want, _, _ := runPlanWithRadixToggle(t, col, mgr, tc.plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4, MaxMemoryBytes: 512 << 20}, true)

			var preStats collections.ColumnarBatchScanStats
			hook := func(s collections.ColumnarBatchScanStats) {
				preStats = s
			}
			columnarPreFilterStatsHook.Store(&hook)
			defer columnarPreFilterStatsHook.Store(nil)

			got, _, tel := runPlanWithRadixToggle(t, col, mgr, tc.plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4, MaxMemoryBytes: 512 << 20}, false)
			if !tel.usedRadix {
				t.Fatalf("expected radix path, got tel=%+v", tel)
			}
			if tc.expectGranPruned && preStats.PreFilterGranulesPruned == 0 {
				t.Fatalf("expected PreFilterGranulesPruned > 0, got stats=%+v", preStats)
			}
			if tc.expectSkippedFOnly && preStats.SkippedFilterOnlyColParts == 0 {
				t.Fatalf("expected SkippedFilterOnlyColParts > 0, got stats=%+v", preStats)
			}
			assertRowsExactMatch(t, tc.name, got, want, tc.ordered)
		})
	}
}

func TestRadixW11_Scatter5U64CursorParityAndHashQuality(t *testing.T) {
	// Verify radixHashInt64Pair0 matches radixHashInt64Pair(k0, k1, 0, 0) and
	// distributes keys uniformly across 1024 partitions.
	var partCounts [1024]int
	const nKeys = 65536
	for i := 0; i < nKeys; i++ {
		k0 := int64(10_000_000 + i)
		k1 := int64(167772160 + (i % 65536))
		h0 := radixHashInt64Pair0(k0, k1)
		h1 := radixHashInt64Pair(k0, k1, 0, 0)
		if h0 != h1 {
			t.Fatalf("hash mismatch at i=%d: %#x vs %#x", i, h0, h1)
		}
		partCounts[h0>>54]++
	}
	minC, maxC := nKeys, 0
	for _, c := range partCounts {
		if c < minC {
			minC = c
		}
		if c > maxC {
			maxC = c
		}
	}
	if minC < 25 || maxC > 120 {
		t.Fatalf("poor 1024-part hash uniformity for mean=64: min=%d max=%d", minC, maxC)
	}

	// Verify cursor scatter (unfiltered + filtered, full + sampled, zeroCopy + staging)
	// produces exact 40-byte wire records matching writeRadixRec5U64.
	const rows = 5000
	k0s := make([]int64, rows)
	k1s := make([]int64, rows)
	v0s := make([]int64, rows)
	v1s := make([]int64, rows)
	matched := make([]int, 0, rows/2)
	for i := 0; i < rows; i++ {
		k0s[i] = int64(i*31 - 500)
		k1s[i] = int64(i % 97)
		v0s[i] = int64(i * 3)
		v1s[i] = int64(i * 7)
		if i&1 == 0 {
			matched = append(matched, i)
		}
	}
	ctx := context.Background()

	for _, tc := range []struct {
		name      string
		numParts  int
		partLimit int
		zeroCopy  bool
		filtered  bool
	}{
		{"Full512_ZeroCopy", 512, 512, true, false},
		{"Full1024_ZeroCopy", 1024, 1024, true, false},
		{"Filtered512_ZeroCopy", 512, 512, true, true},
		{"Sampled512_Limit16_ZeroCopy", 512, 16, true, false},
		{"FilteredSampled512_Staging", 512, 16, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			shift := uint(64 - trailingZerosPow2(tc.numParts))
			store := newRadixSpillStore(tc.partLimit, 0, "")
			defer store.Close()
			var w *radixPhase1Worker
			if tc.zeroCopy {
				zc := acquireRadixPhase1ZeroCopyBufs(tc.partLimit)
				w = &radixPhase1Worker{
					zcMeta:   zc,
					zeroCopy: true,
					maxSlab:  radixMemSlabTinyBytes, // force frequent refills!
					bufs:     zc.bufs,
					counts:   zc.counts,
					flushes:  zc.flushes,
				}
			} else {
				st := acquireRadixPhase1Staging(tc.partLimit, 512)
				w = &radixPhase1Worker{
					staging: st,
					bufs:    st.bufs,
					counts:  st.counts,
				}
			}
			defer w.release()

			var err error
			if tc.filtered {
				err = w.scatterDenseInt64Pair5U64Filtered(ctx, k0s, k1s, v0s, v1s, matched, shift, tc.partLimit, store)
			} else {
				err = w.scatterDenseInt64Pair5U64(ctx, k0s, k1s, v0s, v1s, 0, rows, shift, tc.partLimit, store)
			}
			if err != nil {
				t.Fatalf("scatter: %v", err)
			}
			if err := w.flushAll(store); err != nil {
				t.Fatalf("flushAll: %v", err)
			}
			if err := store.SealForRead(); err != nil {
				t.Fatalf("SealForRead: %v", err)
			}

			var wantCount int64
			srcRows := rows
			if tc.filtered {
				srcRows = len(matched)
			}
			for i := 0; i < srcRows; i++ {
				r := i
				if tc.filtered {
					r = matched[i]
				}
				h := radixHashInt64Pair0(k0s[r], k1s[r])
				if int(h>>shift) < tc.partLimit {
					wantCount++
				}
			}
			var gotCount int64
			var chunkSc []byte
			for p := 0; p < tc.partLimit; p++ {
				gotCount += store.PartitionRowCount(p)
				if err := store.ForEachChunk(p, &chunkSc, func(ch []byte) error {
					if len(ch)%40 != 0 {
						return fmt.Errorf("part %d len=%d not multiple of 40", p, len(ch))
					}
					for off := 0; off < len(ch); off += 40 {
						hdr := binary.LittleEndian.Uint64(ch[off:])
						k0 := int64(binary.LittleEndian.Uint64(ch[off+8:]))
						k1 := int64(binary.LittleEndian.Uint64(ch[off+16:]))
						if hdr>>56 != 0 {
							return fmt.Errorf("expected mask=0, got %d", hdr>>56)
						}
						wantH := radixHashInt64Pair0(k0, k1)
						if hdr != (wantH & radixHashPayloadMask) {
							return fmt.Errorf("hdr=%#x want %#x", hdr, wantH&radixHashPayloadMask)
						}
						if int(wantH>>shift) != p {
							return fmt.Errorf("wrong partition %d want %d", p, int(wantH>>shift))
						}
					}
					return nil
				}); err != nil {
					t.Fatalf("verify part %d: %v", p, err)
				}
			}
			if gotCount != wantCount {
				t.Fatalf("row count mismatch: got=%d want=%d", gotCount, wantCount)
			}
		})
	}

	// Regression test for concurrent cursor pool reuse (no data race on
	// radixPhase1Worker.release returning rec5Cursors to radixPhase1ZeroCopyPool).
	t.Run("ConcurrentZeroCopyCursorPoolReuse", func(t *testing.T) {
		const goroutines = 16
		const iters = 32
		const numParts = 128
		shift := uint(64 - trailingZerosPow2(numParts))
		var wg sync.WaitGroup
		wg.Add(goroutines)
		for g := 0; g < goroutines; g++ {
			go func() {
				defer wg.Done()
				for it := 0; it < iters; it++ {
					store := newRadixSpillStore(numParts, 0, "")
					zc := acquireRadixPhase1ZeroCopyBufs(numParts)
					w := &radixPhase1Worker{
						zcMeta:   zc,
						zeroCopy: true,
						maxSlab:  radixMemSlabTinyBytes,
						bufs:     zc.bufs,
						counts:   zc.counts,
						flushes:  zc.flushes,
					}
					if err := w.scatterDenseInt64Pair5U64(ctx, k0s[:256], k1s[:256], v0s[:256], v1s[:256], 0, 256, shift, numParts, store); err != nil {
						t.Errorf("scatter: %v", err)
					}
					if err := w.flushAll(store); err != nil {
						t.Errorf("flushAll: %v", err)
					}
					w.release()
					store.Close()
				}
			}()
		}
		wg.Wait()
	})
}

func TestRadixW11_SameColDictFilter_ReorderedPredsPreserveSourceLUTs(t *testing.T) {
	// Regression test: s >= 'b' (4/5 match, backed by ws.lutScratch) AND s < 'c'
	// (2/5 match, reordered to order[0]) must intersect without overwriting
	// luts[0] before reading it.
	vals := []string{"a", "b", "c", "d", "e"}
	rows := make([]map[string]any, 500)
	for i := range rows {
		rows[i] = map[string]any{
			"URL": vals[i%len(vals)],
		}
	}
	fx := openCB4TestFixture(t, rows)
	defer fx.close()

	plan := QueryPlan{
		Filter: And(
			Bin(OpGte, Field("URL"), Lit(StringValue("b"))),
			Bin(OpLt, Field("URL"), Lit(StringValue("c"))),
		),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
		OrderBy: []OrderBySpec{{Expr: Field("URL"), Desc: false}},
	}
	want, _, _ := runPlanWithRadixToggle(t, fx.colCol, fx.mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2}, true)
	got, _, tel := runPlanWithRadixToggle(t, fx.colCol, fx.mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2}, false)
	if !tel.usedRadix {
		t.Fatalf("expected radix path")
	}
	if len(got) != 1 || string(got[0].Values[0].Bytes) != "b" || got[0].Values[1].I64 != 100 {
		t.Fatalf("expected only (b, 100), got=%v want=%v", got, want)
	}
	assertRowsExactMatch(t, "same_col_dict_reordered", got, want, true)

	// Also verify direct fallback path where buildActiveDictPredLUTs places
	// predicate 0's LUT in ws.lutScratch and reorders predicate 1 to order[0].
	batch := &collections.ProjectedColumnBatch{
		Rows: 5,
		Columns: []collections.ProjectedColumnSlice{{
			Name:      "URL",
			Kind:      collections.ProjectedColumnString,
			Dict:      vals,
			DictCodes: []int64{0, 1, 2, 3, 4},
		}},
	}
	fastFilter := []columnarFastPred{
		{slotIdx: 0, kind: colPredDictGte, strVal: []byte("b")},
		{slotIdx: 0, kind: colPredDictLt, strVal: []byte("c")},
	}
	var ws radixPhase1Worker
	defer ws.partLUTs.release()
	luts, order, allTrue, impossible, ok := ws.partLUTs.evalActiveLUTs(batch, fastFilter, NullSemanticsSQL)
	if !ok || allTrue || impossible || len(order) != 2 {
		t.Fatalf("unexpected evalActiveLUTs result: ok=%v order=%v allTrue=%v impossible=%v", ok, order, allTrue, impossible)
	}
	src0 := luts[order[0]]
	combined, err := ws.partLUTs.ensureLUTBuf(len(fastFilter), len(src0))
	if err != nil {
		t.Fatalf("ensureLUTBuf: %v", err)
	}
	copy(combined, src0)
	for oi := 1; oi < len(order); oi++ {
		other := luts[order[oi]]
		for ci := range combined {
			if combined[ci] == 0 || other[ci] == 0 {
				combined[ci] = 0
			}
		}
	}
	wantMask := []uint8{0, 1, 0, 0, 0}
	for ci, wv := range wantMask {
		if combined[ci] != wv {
			t.Fatalf("code %d (%q): got %d want %d (full=%v)", ci, vals[ci], combined[ci], wv, combined)
		}
	}
}

func buildRadixW11ColumnCollection(tb testing.TB, parts, rowsPerPart int) (*collections.Collection, *collections.CollectionManager, func()) {
	tb.Helper()
	opts := treedb.OptionsFor(treedb.ProfileDurable, tb.TempDir())
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(opts)
	if err != nil {
		tb.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	mgr := collections.NewCollectionManager(d)
	cfgJSON := `{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "CounterID", "path": "CounterID", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "WatchID", "path": "WatchID", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "UserID", "path": "UserID", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "ClientIP", "path": "ClientIP", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "IsRefresh", "path": "IsRefresh", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "ResolutionWidth", "path": "ResolutionWidth", "value_type": "int64", "owner": "typed_column_part"},
				{"name": "EventTime", "path": "EventTime", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "SearchPhrase", "path": "SearchPhrase", "value_type": "string", "dictionary": true, "owner": "typed_column_part"},
				{"name": "URL", "path": "URL", "value_type": "string", "dictionary": true, "owner": "typed_column_part"}
			]
		}
	}`
	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(cfgJSON), &colOpts); err != nil {
		_ = mgr.Close()
		_ = cleanup()
		tb.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "w11_hits", Options: colOpts}); err != nil {
		_ = mgr.Close()
		_ = cleanup()
		tb.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("w11_hits")
	if err != nil {
		_ = mgr.Close()
		_ = cleanup()
		tb.Fatalf("OpenCollection: %v", err)
	}

	globalRow := 0
	for p := 0; p < parts; p++ {
		ids := make([][]byte, rowsPerPart)
		docs := make([][]byte, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			ids[i] = []byte(fmt.Sprintf("p%02d-r%06d", p, i))
			g := globalRow
			globalRow++

			// Create realistic granule-level selectivity:
			// - Granules 0..5 in each part have CounterID in [100..200], SearchPhrase == ""
			// - Granule 6 (rows 49152..57343) has CounterID == 62 (always true), mixed SearchPhrase
			// - Granule 7 (rows 57344..65535) has CounterID == 62, SearchPhrase != ""
			var cid int64
			var sp string
			gran := i / 8192
			switch gran % 8 {
			case 6:
				cid = 62
				if i%3 == 0 {
					sp = fmt.Sprintf("kw-%04d", g%2000)
				}
			case 7:
				cid = 62
				sp = fmt.Sprintf("kw-%04d", g%2000)
			default:
				// Include values on both sides of 62 (10 and 150) so zone min/max
				// overlaps CounterID=62, forcing PreFilterGranule to prune these granules.
				if i%8192 == 0 {
					cid = 10
				} else {
					cid = int64(100 + (i % 50))
				}
				sp = ""
			}
			// UserID has ~17% duplicate rate (6 rows -> 5 distinct keys) for pre-agg bench.
			uid := int64(5_000_000 + (g - g/6))
			docs[i] = []byte(fmt.Sprintf(
				`{"CounterID":%d,"WatchID":%d,"UserID":%d,"ClientIP":%d,"IsRefresh":%d,"ResolutionWidth":%d,"EventTime":"2013-07-15 %02d:%02d:%02d","SearchPhrase":%q,"URL":"https://example.org/item/%07d/index.html"}`,
				cid,
				10_000_000+g,
				uid,
				167772160+(g%65536),
				g&1,
				800+(g%5)*160,
				(g/3600)%24, (g/60)%60, g%60,
				sp,
				g,
			))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			_ = mgr.Close()
			_ = cleanup()
			tb.Fatalf("InsertBatch part %d: %v", p, err)
		}
	}

	return col, mgr, func() {
		_ = mgr.Close()
		_ = cleanup()
	}
}

// BenchmarkRadixW11_Phase1Scatter5U64 directly isolates the 512-way and 1024-way
// Phase-1 dense int64-pair + 2 int64 agg scatter loop (writeRadixRec5U64).
func BenchmarkRadixW11_Phase1Scatter5U64(b *testing.B) {
	const batchRows = 65536
	const numBatches = 16 // ~1.05M rows per op -> steady-state 64 KiB slab writes
	k0 := make([]int64, batchRows)
	k1 := make([]int64, batchRows)
	v0 := make([]int64, batchRows)
	v1 := make([]int64, batchRows)
	for i := 0; i < batchRows; i++ {
		k0[i] = int64(10_000_000 + i*17)
		k1[i] = int64(167772160 + (i % 65536))
		v0[i] = int64(i & 1)
		v1[i] = int64(800 + (i%5)*160)
	}
	batch := &collections.ProjectedColumnBatch{
		Rows: batchRows,
		Columns: []collections.ProjectedColumnSlice{
			{Name: "WatchID", Kind: collections.ProjectedColumnInt64, Int64s: k0},
			{Name: "ClientIP", Kind: collections.ProjectedColumnInt64, Int64s: k1},
			{Name: "IsRefresh", Kind: collections.ProjectedColumnInt64, Int64s: v0},
			{Name: "ResolutionWidth", Kind: collections.ProjectedColumnInt64, Int64s: v1},
		},
	}
	plan := &radixGroupByPlan{
		shape:         radixShapeInt64Pair,
		numIntKeys:    2,
		intKeys:       [2]radixIntKeySource{{colSlot: 0}, {colSlot: 1}},
		strKeySlot:    -1,
		packHashMask:  true,
		keyOffset:     8,
		fixedBytes:    40,
		valInputCount: 2,
		aggInputs: []radixAggInput{
			{colSlot: 2, needVal: true, valPos: 0},
			{colSlot: 3, needVal: true, valPos: 1},
		},
		aggs: []radixAggSpec{
			{op: AggCountStar, inputIdx: -1, valPos: -1},
			{op: AggSum, colSlot: 2, inputIdx: 0, valPos: 0, nullBit: 1 << 3},
			{op: AggAvg, colSlot: 3, inputIdx: 1, valPos: 1, nullBit: 1 << 4},
		},
		aggFastKind:    radixAggFastCountStar2IntSumAvg,
		allAggNullMask: (1 << 3) | (1 << 4),
		fastValPos:     [4]int{-1, 0, 1, -1},
	}
	cp := &CompiledPlan{opts: QueryOptions{NullSemantics: NullSemanticsSQL}}
	ctx := context.Background()

	for _, numParts := range []int{512, 1024} {
		b.Run(fmt.Sprintf("Parts%d", numParts), func(b *testing.B) {
			shift := uint(64 - trailingZerosPow2(numParts))
			b.ReportAllocs()
			b.SetBytes(int64(batchRows * numBatches * 40))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				store := newRadixSpillStore(numParts, 0, "")
				zc := acquireRadixPhase1ZeroCopyBufs(numParts)
				w := &radixPhase1Worker{
					zcMeta:   zc,
					zeroCopy: true,
					maxSlab:  radixMemSlabBytes,
					bufs:     zc.bufs,
					counts:   zc.counts,
					flushes:  zc.flushes,
				}
				for bi := 0; bi < numBatches; bi++ {
					if err := cp.partitionBatchRadix(ctx, plan, batch, w, store, shift, numParts, false, -1, false, nil, nil); err != nil {
						b.Fatalf("partitionBatchRadix: %v", err)
					}
				}
				if err := w.flushAll(store); err != nil {
					b.Fatalf("flushAll: %v", err)
				}
				w.release()
				store.Close()
			}
		})
	}
}

func trailingZerosPow2(n int) int {
	tz := 0
	for (n >> tz) > 1 {
		tz++
	}
	return tz
}

// BenchmarkRadixW11_EndToEndSuite measures Q32 (generous vs tight budget),
// Q33 string, ~17% dup local pre-agg (Q18-like), and filtered numeric scans.
func BenchmarkRadixW11_EndToEndSuite(b *testing.B) {
	col, mgr, cleanup := buildRadixW11ColumnCollection(b, 12, 65536) // 786,432 rows across 12 multi-granule parts
	defer cleanup()
	ctx := context.Background()

	b.Run("Q32_Generous12G", func(b *testing.B) {
		plan := QueryPlan{
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{
					{Name: "WatchID", Expr: Field("WatchID")},
					{Name: "ClientIP", Expr: Field("ClientIP")},
				},
				Aggs: []AggSpec{
					{Name: "c", Op: AggCountStar},
					{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
					{Name: "a", Op: AggAvg, Expr: Field("ResolutionWidth")},
				},
			},
			OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}},
			Limit:   10,
		}
		radixTestHooks.Store(&radixSpillTestHooks{forcePartitions: 8})
		defer radixTestHooks.Store(nil)
		cp, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 8, MaxMemoryBytes: 12 << 30})
		if err != nil {
			b.Fatalf("Compile: %v", err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := cp.Execute(ctx)
			if err != nil {
				b.Fatalf("Execute: %v", err)
			}
			if len(res.Rows) != 10 {
				b.Fatalf("rows=%d", len(res.Rows))
			}
		}
	})

	b.Run("Q32_TightBudget", func(b *testing.B) {
		plan := QueryPlan{
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{
					{Name: "WatchID", Expr: Field("WatchID")},
					{Name: "ClientIP", Expr: Field("ClientIP")},
				},
				Aggs: []AggSpec{
					{Name: "c", Op: AggCountStar},
					{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
					{Name: "a", Op: AggAvg, Expr: Field("ResolutionWidth")},
				},
			},
			OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}},
			Limit:   10,
		}
		radixTestHooks.Store(&radixSpillTestHooks{forcePartitions: 8})
		defer radixTestHooks.Store(nil)
		// 128 MiB budget across 8 workers -> ~8-10 MiB/worker Phase-2 budget where
		// 2x worstCase/reusable over-estimation & 16 MiB retained sub-bufs thrash.
		cp, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 8, MaxMemoryBytes: 128 << 20})
		if err != nil {
			b.Fatalf("Compile: %v", err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := cp.Execute(ctx)
			if err != nil {
				b.Fatalf("Execute: %v", err)
			}
			if len(res.Rows) != 10 {
				b.Fatalf("rows=%d", len(res.Rows))
			}
		}
	})

	b.Run("Q33_String", func(b *testing.B) {
		plan := QueryPlan{
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
				Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
			},
			OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}},
			Limit:   10,
		}
		radixTestHooks.Store(&radixSpillTestHooks{forcePartitions: 8})
		defer radixTestHooks.Store(nil)
		cp, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 8, MaxMemoryBytes: 1 << 30})
		if err != nil {
			b.Fatalf("Compile: %v", err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := cp.Execute(ctx)
			if err != nil {
				b.Fatalf("Execute: %v", err)
			}
			if len(res.Rows) != 10 {
				b.Fatalf("rows=%d", len(res.Rows))
			}
		}
	})

	b.Run("PreAgg_17PctDup_I64I64Str", func(b *testing.B) {
		plan := QueryPlan{
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{
					{Name: "UserID", Expr: Field("UserID")},
					{Name: "m", Expr: Call("EXTRACT", Lit(StringValue("minute")), Field("EventTime"))},
					{Name: "SearchPhrase", Expr: Field("SearchPhrase")},
				},
				Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
			},
			OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}},
			Limit:   10,
		}
		cp, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 8, MaxMemoryBytes: 1 << 30})
		if err != nil {
			b.Fatalf("Compile: %v", err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := cp.Execute(ctx)
			if err != nil {
				b.Fatalf("Execute: %v", err)
			}
			if len(res.Rows) != 10 {
				b.Fatalf("rows=%d", len(res.Rows))
			}
		}
	})

	b.Run("FilteredNumeric_WhereStrNeqEmpty", func(b *testing.B) {
		plan := QueryPlan{
			Filter: Neq(Field("SearchPhrase"), Lit(StringValue(""))),
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{
					{Name: "WatchID", Expr: Field("WatchID")},
					{Name: "ClientIP", Expr: Field("ClientIP")},
				},
				Aggs: []AggSpec{
					{Name: "c", Op: AggCountStar},
					{Name: "s", Op: AggSum, Expr: Field("IsRefresh")},
				},
			},
			OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}},
			Limit:   10,
		}
		cp, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 8, MaxMemoryBytes: 1 << 30})
		if err != nil {
			b.Fatalf("Compile: %v", err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := cp.Execute(ctx)
			if err != nil {
				b.Fatalf("Execute: %v", err)
			}
			if len(res.Rows) != 10 {
				b.Fatalf("rows=%d", len(res.Rows))
			}
		}
	})

	b.Run("FilteredNumeric_MultiRangeAndStr", func(b *testing.B) {
		plan := QueryPlan{
			Filter: And(
				Eq(Field("CounterID"), Lit(Int64Value(62))),
				Neq(Field("SearchPhrase"), Lit(StringValue(""))),
			),
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{
					{Name: "WatchID", Expr: Field("WatchID")},
					{Name: "ClientIP", Expr: Field("ClientIP")},
				},
				Aggs: []AggSpec{
					{Name: "c", Op: AggCountStar},
					{Name: "s", Op: AggSum, Expr: Field("ResolutionWidth")},
				},
			},
			OrderBy: []OrderBySpec{{Expr: Field("c"), Desc: true}},
			Limit:   10,
		}
		cp, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 8, MaxMemoryBytes: 1 << 30})
		if err != nil {
			b.Fatalf("Compile: %v", err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			res, err := cp.Execute(ctx)
			if err != nil {
				b.Fatalf("Execute: %v", err)
			}
			if len(res.Rows) != 10 {
				b.Fatalf("rows=%d", len(res.Rows))
			}
		}
	})
}
