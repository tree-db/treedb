package query

import (
	"context"
	"math"
	"runtime"
	"testing"

	"treedb.dev/collections"
)

func TestRadixW15_LocalPreAgg_FlatI64LifecycleAndMemoryAccounting(t *testing.T) {
	plan := makeRadixW14Int64Plan()
	if !plan.useFlatI64Table() {
		t.Fatalf("expected plan.useFlatI64Table() == true")
	}

	// Exact memory accounting: buckets * 16B.
	if got, want := plan.localPreAggBytes(8192, 4096), int64(8192*radixFlatI64SlotBytes); got != want {
		t.Fatalf("localPreAggBytes(8192, 4096) = %d, want %d", got, want)
	}
	if got, want := plan.localPreAggBytes(512, 256), int64(512*radixFlatI64SlotBytes); got != want {
		t.Fatalf("localPreAggBytes(512, 256) = %d, want %d", got, want)
	}

	// Populate the legacy pool first to verify flatI64 uses an isolated pool
	// and never retains stale legacy slotMeta/slots/entI64/counts buffers.
	legacyPlan := makeRadixW14Int64Plan()
	legacyPlan.countStarOnly = false
	legacyPlan.aggs = []radixAggSpec{{op: AggSum, colSlot: 0, inputIdx: 0, valPos: 0, wireBytes: 8}}
	lpLegacy := acquireRadixLocalPreAgg(legacyPlan, NullSemanticsSQL, -1)
	if lpLegacy.slotMeta == nil || lpLegacy.flatI64 != nil {
		t.Fatalf("expected legacy localPreAgg to allocate slotMeta and not flatI64")
	}
	releaseRadixLocalPreAgg(lpLegacy)

	// Unbounded budget -> full 8192 buckets, no legacy arrays allocated.
	lp := acquireRadixLocalPreAgg(plan, NullSemanticsSQL, -1)
	if lp.disabled {
		t.Fatalf("expected enabled localPreAgg")
	}
	if len(lp.flatI64) != radixLocalPreAggBuckets || lp.flatMask != uint64(radixLocalPreAggBuckets-1) {
		t.Fatalf("flatI64 len=%d mask=%d, want %d/%d", len(lp.flatI64), lp.flatMask, radixLocalPreAggBuckets, radixLocalPreAggBuckets-1)
	}
	if lp.slotMeta != nil || lp.slots != nil || lp.entI64 != nil || lp.counts != nil {
		t.Fatalf("flatI64 localPreAgg must not allocate legacy slotMeta/slots/entI64/counts")
	}

	// Dirty state without flushing before release must be cleaned on next acquire.
	if isNew := lp.addFlatI64(42, false, 7); !isNew {
		t.Fatalf("expected new key 42")
	}
	if isNew := lp.addFlatI64(0, true, 3); !isNew {
		t.Fatalf("expected new NULL key")
	}
	if lp.count != 2 || lp.flatNonNullCount != 1 || lp.flatNullCount != 3 {
		t.Fatalf("unexpected counts: count=%d nonNull=%d null=%d", lp.count, lp.flatNonNullCount, lp.flatNullCount)
	}
	// Mark disabled while holding flatI64 to verify pool return still works.
	lp.disabled = true
	releaseRadixLocalPreAgg(lp)

	lp2 := acquireRadixLocalPreAgg(plan, NullSemanticsSQL, -1)
	defer releaseRadixLocalPreAgg(lp2)
	if lp2.disabled || lp2.count != 0 || lp2.flatNonNullCount != 0 || lp2.flatNullCount != 0 {
		t.Fatalf("reacquired localPreAgg not cleanly reset: disabled=%v count=%d nonNull=%d null=%d",
			lp2.disabled, lp2.count, lp2.flatNonNullCount, lp2.flatNullCount)
	}
	for i, s := range lp2.flatI64 {
		if s.count != 0 {
			t.Fatalf("reacquired flatI64[%d] dirty: %+v", i, s)
		}
	}

	// Tight budget shrinks buckets to 1024 (16 KiB).
	lpSmall := acquireRadixLocalPreAgg(plan, NullSemanticsSQL, 16<<10)
	if lpSmall.disabled || lpSmall.buckets != 1024 || lpSmall.maxEntries != 512 || len(lpSmall.flatI64) != 1024 {
		t.Fatalf("tight budget 16KiB: disabled=%v buckets=%d maxEntries=%d flatLen=%d",
			lpSmall.disabled, lpSmall.buckets, lpSmall.maxEntries, len(lpSmall.flatI64))
	}
	releaseRadixLocalPreAgg(lpSmall)

	// Sub-minimum budget (< 512 * 16B = 8 KiB) disables localPreAgg.
	lpTiny := acquireRadixLocalPreAgg(plan, NullSemanticsSQL, 4096)
	if !lpTiny.disabled {
		t.Fatalf("expected disabled localPreAgg under 4096B budget")
	}
	releaseRadixLocalPreAgg(lpTiny)
}

func TestRadixW15_LocalPreAgg_RunLengthCoalescingAndParity(t *testing.T) {
	ctx := context.Background()
	plan := makeRadixW14Int64Plan()
	cp := &CompiledPlan{
		opts: QueryOptions{NullSemantics: NullSemanticsSQL},
	}

	edgeKeys := []int64{
		0, 1, -1, math.MinInt64, math.MaxInt64,
		math.MinInt64 + 1, math.MaxInt64 - 1, 777, -777,
	}

	cases := []struct {
		name     string
		vals     []int64
		filtered bool
		matched  []int
	}{
		{
			name: "empty",
			vals: nil,
		},
		{
			name: "single_row",
			vals: []int64{math.MinInt64},
		},
		{
			name: "single_long_run_crossing_4096",
			vals: func() []int64 {
				out := make([]int64, 9000)
				for i := range out {
					out[i] = 123456789
				}
				return out
			}(),
		},
		{
			name: "clustered_edge_keys_and_mid_batch_flushes",
			vals: func() []int64 {
				// > 5000 distinct keys with ~6 rows/key -> exercises multiple maxEntries (4096) flushes
				// without bailing out, plus edge keys in runs of length 1..9.
				out := make([]int64, 0, 35000)
				for i, k := range edgeKeys {
					for r := 0; r < (i%5)+1; r++ {
						out = append(out, k)
					}
				}
				for k := int64(1000); k < 6200; k++ {
					runLen := int(k%7) + 3 // 3..9 rows/key (avg 6)
					for r := 0; r < runLen; r++ {
						out = append(out, k)
					}
				}
				// Revisit earlier keys to test post-flush re-insertion.
				for _, k := range edgeKeys {
					out = append(out, k, k)
				}
				return out
			}(),
		},
		{
			name: "filtered_clustered_runs",
			vals: func() []int64 {
				out := make([]int64, 0, 20000)
				for k := int64(-200); k < 4500; k++ {
					for r := 0; r < 4; r++ {
						out = append(out, k)
					}
				}
				return out
			}(),
			filtered: true,
			matched: func() []int {
				// Pick every 1st and 2nd row of each 4-row run, skipping some keys.
				m := make([]int, 0, 10000)
				for i := 0; i < 4700*4; i += 4 {
					if (i/4)%3 == 0 {
						continue
					}
					m = append(m, i, i+1)
				}
				return m
			}(),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			const numParts = 16
			const shift = 60
			store := newRadixSpillStore(numParts, 0, "")
			defer store.Close()

			zc := acquireRadixPhase1ZeroCopyBufs(numParts)
			w := &radixPhase1Worker{
				zcMeta:   zc,
				zeroCopy: true,
				maxSlab:  radixMemSlabTinyBytes,
				bufs:     zc.bufs,
				counts:   zc.counts,
				flushes:  zc.flushes,
			}
			defer w.release()

			batch := &collections.ProjectedColumnBatch{
				Rows: len(tc.vals),
				Columns: []collections.ProjectedColumnSlice{
					{Name: "k", Kind: collections.ProjectedColumnInt64, Int64s: tc.vals},
				},
			}
			if err := cp.partitionBatchRadix(ctx, plan, batch, w, store, shift, numParts, false, -1, tc.filtered, tc.matched, nil); err != nil {
				t.Fatalf("partitionBatchRadix: %v", err)
			}
			if w.localPreAgg != nil && w.localPreAgg.count > 0 {
				if err := w.flushLocalPreAggCrossPart(ctx, store, shift); err != nil {
					t.Fatalf("flushLocalPreAggCrossPart: %v", err)
				}
			}
			if err := w.flushAll(store); err != nil {
				t.Fatalf("flushAll: %v", err)
			}
			if err := store.SealForRead(); err != nil {
				t.Fatalf("SealForRead: %v", err)
			}

			want := make(map[int64]uint64)
			if tc.filtered {
				for _, r := range tc.matched {
					want[tc.vals[r]]++
				}
			} else {
				for _, k := range tc.vals {
					want[k]++
				}
			}

			got, gotNull := consumeAllFlatI64Parts(t, ctx, plan, store, numParts)
			if gotNull != 0 {
				t.Fatalf("unexpected NULL count %d", gotNull)
			}
			assertCountMapEqual(t, got, want)
		})
	}
}

func TestRadixW15_LocalPreAgg_EarlyBailoutExactHandoff(t *testing.T) {
	ctx := context.Background()
	plan := makeRadixW14Int64Plan()
	cp := &CompiledPlan{
		opts: QueryOptions{NullSemantics: NullSemanticsSQL},
	}

	// Near-unique stream with occasional 2-element runs so bailout triggers
	// mid-batch on a key transition and hands off the remaining suffix to
	// scatterDenseInt64Raw without losing or duplicating a single row.
	const totalRows = 5000
	vals := make([]int64, totalRows)
	for i := 0; i < totalRows; i++ {
		if i%50 == 1 {
			vals[i] = vals[i-1] // rare duplicate (< 2% hit rate -> nearUnique)
		} else {
			vals[i] = int64(i) * 10007
		}
	}

	for _, filtered := range []bool{false, true} {
		name := "unfiltered"
		var matched []int
		if filtered {
			name = "filtered"
			for i := 0; i < totalRows; i++ {
				if i%5 != 4 {
					matched = append(matched, i)
				}
			}
		}
		t.Run(name, func(t *testing.T) {
			const numParts = 16
			const shift = 60
			store := newRadixSpillStore(numParts, 0, "")
			defer store.Close()

			zc := acquireRadixPhase1ZeroCopyBufs(numParts)
			w := &radixPhase1Worker{
				zcMeta:   zc,
				zeroCopy: true,
				maxSlab:  radixMemSlabTinyBytes,
				bufs:     zc.bufs,
				counts:   zc.counts,
				flushes:  zc.flushes,
			}
			defer w.release()

			batch := &collections.ProjectedColumnBatch{
				Rows: len(vals),
				Columns: []collections.ProjectedColumnSlice{
					{Name: "k", Kind: collections.ProjectedColumnInt64, Int64s: vals},
				},
			}
			// Run 4 identical near-unique batches so bypass/strikes progress all the way to disabled=true.
			want := make(map[int64]uint64)
			for rep := 0; rep < 4; rep++ {
				if err := cp.partitionBatchRadix(ctx, plan, batch, w, store, shift, numParts, false, -1, filtered, matched, nil); err != nil {
					t.Fatalf("rep %d partitionBatchRadix: %v", rep, err)
				}
				if filtered {
					for _, r := range matched {
						want[vals[r]]++
					}
				} else {
					for _, k := range vals {
						want[k]++
					}
				}
			}
			if w.localPreAgg == nil || (w.localPreAgg.bypassLeft == 0 && !w.localPreAgg.disabled) {
				t.Fatalf("expected early bailout to activate bypass or disable, got bypassLeft=%d disabled=%v",
					w.localPreAgg.bypassLeft, w.localPreAgg.disabled)
			}
			if w.localPreAgg.count > 0 {
				if err := w.flushLocalPreAggCrossPart(ctx, store, shift); err != nil {
					t.Fatalf("flushLocalPreAggCrossPart: %v", err)
				}
			}
			if err := w.flushAll(store); err != nil {
				t.Fatalf("flushAll: %v", err)
			}
			if err := store.SealForRead(); err != nil {
				t.Fatalf("SealForRead: %v", err)
			}

			got, gotNull := consumeAllFlatI64Parts(t, ctx, plan, store, numParts)
			if gotNull != 0 {
				t.Fatalf("unexpected NULL count %d", gotNull)
			}
			assertCountMapEqual(t, got, want)
		})
	}
}

func TestRadixW15_LocalPreAgg_MixedDenseNullableAndVisibleBatches(t *testing.T) {
	ctx := context.Background()
	plan := makeRadixW14Int64Plan()
	cp := &CompiledPlan{
		opts: QueryOptions{NullSemantics: NullSemanticsSQL},
	}

	const numParts = 16
	const shift = 60
	store := newRadixSpillStore(numParts, 0, "")
	defer store.Close()

	zc := acquireRadixPhase1ZeroCopyBufs(numParts)
	w := &radixPhase1Worker{
		zcMeta:   zc,
		zeroCopy: true,
		maxSlab:  radixMemSlabTinyBytes,
		bufs:     zc.bufs,
		counts:   zc.counts,
		flushes:  zc.flushes,
	}
	defer w.release()

	want := make(map[int64]uint64)
	var wantNull uint64

	// Batch 1: Dense non-null (uses tryLocalPreAggDenseFlatI64).
	b1Vals := make([]int64, 0, 600)
	for k := int64(1); k <= 50; k++ {
		for r := 0; r < 12; r++ {
			b1Vals = append(b1Vals, k)
			want[k]++
		}
	}
	b1 := &collections.ProjectedColumnBatch{
		Rows: len(b1Vals),
		Columns: []collections.ProjectedColumnSlice{
			{Name: "k", Kind: collections.ProjectedColumnInt64, Int64s: b1Vals},
		},
	}
	if err := cp.partitionBatchRadix(ctx, plan, b1, w, store, shift, numParts, false, -1, false, nil, nil); err != nil {
		t.Fatalf("batch 1: %v", err)
	}

	// Batch 2: Nullable column with NULLs (uses generic loop -> addFlatI64 on the SAME worker).
	b2Vals := make([]int64, 300)
	b2Valid := make([]bool, 300)
	for i := 0; i < 300; i++ {
		if i%5 == 0 {
			b2Valid[i] = false
			wantNull++
		} else {
			k := int64((i % 25) + 1)
			b2Vals[i] = k
			b2Valid[i] = true
			want[k]++
		}
	}
	b2 := &collections.ProjectedColumnBatch{
		Rows: len(b2Vals),
		Columns: []collections.ProjectedColumnSlice{
			{Name: "k", Kind: collections.ProjectedColumnInt64, Int64s: b2Vals, Valid: b2Valid},
		},
	}
	if err := cp.partitionBatchRadix(ctx, plan, b2, w, store, shift, numParts, false, -1, false, nil, nil); err != nil {
		t.Fatalf("batch 2: %v", err)
	}

	// Batch 3: Non-null with batch.Visible != nil (uses generic loop -> addFlatI64).
	b3Vals := make([]int64, 200)
	b3Vis := make([]bool, 200)
	for i := 0; i < 200; i++ {
		k := int64((i % 20) + 40)
		b3Vals[i] = k
		if i%3 != 0 {
			b3Vis[i] = true
			want[k]++
		}
	}
	b3 := &collections.ProjectedColumnBatch{
		Rows:    len(b3Vals),
		Visible: b3Vis,
		Columns: []collections.ProjectedColumnSlice{
			{Name: "k", Kind: collections.ProjectedColumnInt64, Int64s: b3Vals},
		},
	}
	if err := cp.partitionBatchRadix(ctx, plan, b3, w, store, shift, numParts, false, -1, false, nil, nil); err != nil {
		t.Fatalf("batch 3: %v", err)
	}

	if w.localPreAgg == nil || w.localPreAgg.flatNullCount != wantNull {
		t.Fatalf("expected flatNullCount=%d before flush, got %d", wantNull, w.localPreAgg.flatNullCount)
	}
	if err := w.flushLocalPreAggCrossPart(ctx, store, shift); err != nil {
		t.Fatalf("flushLocalPreAggCrossPart: %v", err)
	}
	if err := w.flushAll(store); err != nil {
		t.Fatalf("flushAll: %v", err)
	}
	if err := store.SealForRead(); err != nil {
		t.Fatalf("SealForRead: %v", err)
	}

	got, gotNull := consumeAllFlatI64Parts(t, ctx, plan, store, numParts)
	if gotNull != wantNull {
		t.Fatalf("NULL count=%d want %d", gotNull, wantNull)
	}
	assertCountMapEqual(t, got, want)
}

func TestRadixW15_LocalPreAgg_ContextCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	plan := makeRadixW14Int64Plan()
	cp := &CompiledPlan{opts: QueryOptions{NullSemantics: NullSemanticsSQL}}
	store := newRadixSpillStore(16, 0, "")
	defer store.Close()

	zc := acquireRadixPhase1ZeroCopyBufs(16)
	w := &radixPhase1Worker{
		zcMeta:   zc,
		zeroCopy: true,
		maxSlab:  radixMemSlabTinyBytes,
		bufs:     zc.bufs,
		counts:   zc.counts,
		flushes:  zc.flushes,
	}
	defer w.release()

	vals := make([]int64, 10000)
	batch := &collections.ProjectedColumnBatch{
		Rows: len(vals),
		Columns: []collections.ProjectedColumnSlice{
			{Name: "k", Kind: collections.ProjectedColumnInt64, Int64s: vals},
		},
	}
	if err := cp.partitionBatchRadix(ctx, plan, batch, w, store, 60, 16, false, -1, false, nil, nil); err == nil {
		t.Fatalf("expected context.Canceled error")
	}
}

func TestRadixW15_LocalPreAgg_EndToEndSQLParity(t *testing.T) {
	// Build a clustered collection exercising Q15 (UserID ~6 rows/key),
	// Q35 (ClientIP ~27 rows/key with derived c-1, c-2, c-3), NULLs, and filters.
	const totalRows = 24000
	rows := make([]map[string]any, 0, totalRows)
	for i := 0; i < totalRows; i++ {
		userID := int64(i/6) + 100_000
		clientIP := int32((i / 27) + 10_000)
		if i%997 == 0 {
			userID = math.MinInt64 + 10
		}
		var nullKey any = int64(i / 8)
		if i%11 == 0 {
			nullKey = nil
		}
		rows = append(rows, map[string]any{
			"DenseKey":   userID,
			"NullKey":    nullKey,
			"ClientIP32": clientIP,
			"ClientIP64": int64(clientIP),
			"Tag":        int32(i % 4),
		})
	}

	col, mgr, cleanup := buildRadixW14Int64Collection(t, rows)
	defer cleanup()

	cases := []struct {
		name    string
		plan    QueryPlan
		ordered bool
		mem     int64
	}{
		{
			name:    "Q15_clustered_UserID",
			ordered: true,
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: Field("DenseKey")}},
					Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("cnt"), Desc: true},
					{Expr: Field("k"), Desc: false},
				},
				Limit: 25,
			},
		},
		{
			name:    "Q15_filtered",
			ordered: true,
			plan: QueryPlan{
				Filter: Bin(OpNeq, Field("Tag"), Lit(Int64Value(0))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: Field("DenseKey")}},
					Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("cnt"), Desc: true},
					{Expr: Field("k"), Desc: false},
				},
				Limit: 25,
			},
		},
		{
			name:    "Q35_clustered_ClientIP32_derived",
			ordered: true,
			plan: QueryPlan{
				PreProject: []NamedExpr{
					{Name: "c1", Expr: Bin(OpSub, Field("ClientIP32"), Lit(Int64Value(1)))},
					{Name: "c2", Expr: Bin(OpSub, Field("ClientIP32"), Lit(Int64Value(2)))},
					{Name: "c3", Expr: Bin(OpSub, Field("ClientIP32"), Lit(Int64Value(3)))},
				},
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "c0", Expr: Field("ClientIP32")},
						{Name: "c1", Expr: Field("c1")},
						{Name: "c2", Expr: Field("c2")},
						{Name: "c3", Expr: Field("c3")},
					},
					Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("cnt"), Desc: true},
					{Expr: Field("c0"), Desc: false},
				},
				Limit: 25,
			},
		},
		{
			name:    "Q35_clustered_ClientIP64_derived",
			ordered: true,
			plan: QueryPlan{
				PreProject: []NamedExpr{
					{Name: "c1", Expr: Bin(OpSub, Field("ClientIP64"), Lit(Int64Value(1)))},
					{Name: "c2", Expr: Bin(OpSub, Field("ClientIP64"), Lit(Int64Value(2)))},
					{Name: "c3", Expr: Bin(OpSub, Field("ClientIP64"), Lit(Int64Value(3)))},
				},
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{
						{Name: "c0", Expr: Field("ClientIP64")},
						{Name: "c1", Expr: Field("c1")},
						{Name: "c2", Expr: Field("c2")},
						{Name: "c3", Expr: Field("c3")},
					},
					Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("cnt"), Desc: true},
					{Expr: Field("c0"), Desc: false},
				},
				Limit: 25,
			},
		},
		{
			name:    "NullKey_with_NULLs",
			ordered: true,
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: Field("NullKey")}},
					Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("cnt"), Desc: true},
					{Expr: Field("k"), Desc: false},
				},
				Limit: 25,
			},
		},
		{
			name:    "Tight_MemoryLimit",
			ordered: true,
			mem:     128 << 10,
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: Field("DenseKey")}},
					Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("cnt"), Desc: true},
					{Expr: Field("k"), Desc: false},
				},
				Limit: 25,
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			qOpts := QueryOptions{
				NullSemantics:  NullSemanticsSQL,
				Workers:        4,
				MaxMemoryBytes: tc.mem,
			}
			cp, err := Compile(col, mgr, tc.plan, qOpts)
			if err != nil {
				t.Fatalf("Compile: %v", err)
			}
			rp, ok := cp.compileRadixGroupByPlan()
			if !ok || !rp.useFlatI64Table() {
				t.Fatalf("expected flat int64 radix plan, got ok=%v plan=%+v", ok, rp)
			}

			got, _, tel := runPlanWithRadixToggle(t, col, mgr, tc.plan, qOpts, false)
			if !tel.usedRadix {
				t.Fatalf("expected radix path to execute")
			}
			oracleOpts := qOpts
			oracleOpts.MaxMemoryBytes = 0
			want, _, _ := runPlanWithRadixToggle(t, col, mgr, tc.plan, oracleOpts, true)
			assertRowsExactMatch(t, tc.name, got, want, tc.ordered)
		})
	}
}

func consumeAllFlatI64Parts(t *testing.T, ctx context.Context, plan *radixGroupByPlan, store *radixSpillStore, numParts int) (map[int64]uint64, uint64) {
	t.Helper()
	tbl, err := newRadixPartTableWithOpts(plan, 0, 16, 0, 0, NullSemanticsSQL, false, false)
	if err != nil {
		t.Fatalf("newRadixPartTableWithOpts: %v", err)
	}
	defer releaseRadixPartTable(tbl)

	got := make(map[int64]uint64)
	var gotNull uint64
	var scratch []byte
	for p := 0; p < numParts; p++ {
		if store.PartitionRowCount(p) == 0 {
			continue
		}
		tbl.resetForNextPartition(0, 16, 0)
		tbl.allSingleRow = true
		tbl.maxCountStar = 0
		if err := store.ForEachChunk(p, &scratch, func(ch []byte) error {
			return tbl.consumeChunk(ctx, ch)
		}); err != nil {
			t.Fatalf("part %d consumeChunk: %v", p, err)
		}
		for _, s := range tbl.flatI64 {
			if s.count == 0 {
				continue
			}
			if _, dup := got[s.key]; dup {
				t.Fatalf("duplicate key %d across partitions", s.key)
			}
			got[s.key] = s.count
		}
		gotNull += tbl.flatNullCount
	}
	return got, gotNull
}

func assertCountMapEqual(t *testing.T, got, want map[int64]uint64) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("distinct key count = %d, want %d", len(got), len(want))
	}
	for k, w := range want {
		if g, ok := got[k]; !ok || g != w {
			t.Fatalf("key %d: got %d (present=%v), want %d", k, g, ok, w)
		}
	}
}

// buildRadixW15ClusteredBatches generates realistic clustered int64 batches where
// consecutive runs average avgRunLen rows/key (modeling ClickBench UserID ~5.8
// rows/key and ClientIP ~27 rows/key) while keeping localPreAgg active on 100% of rows.
func buildRadixW15ClusteredBatches(totalRows, avgRunLen, batchRows int) []*collections.ProjectedColumnBatch {
	numBatches := (totalRows + batchRows - 1) / batchRows
	batches := make([]*collections.ProjectedColumnBatch, numBatches)
	var x uint64 = 0x517cc1b727220a95
	nextRand := func() uint64 {
		x += 0x9e3779b97f4a7c15
		z := x
		z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
		z = (z ^ (z >> 27)) * 0x94d049bb133111eb
		return z ^ (z >> 31)
	}

	var curKey int64 = int64(nextRand())
	remRun := avgRunLen
	for bi := 0; bi < numBatches; bi++ {
		n := batchRows
		if rem := totalRows - bi*batchRows; rem < n {
			n = rem
		}
		vals := make([]int64, n)
		for i := 0; i < n; i++ {
			if remRun <= 0 {
				curKey = int64(nextRand())
				// Vary run length around avgRunLen: [1 .. 2*avgRunLen-1]
				remRun = int(nextRand()%uint64(2*avgRunLen-1)) + 1
			}
			vals[i] = curKey
			remRun--
		}
		batches[bi] = &collections.ProjectedColumnBatch{
			Rows: n,
			Columns: []collections.ProjectedColumnSlice{
				{Name: "k", Kind: collections.ProjectedColumnInt64, Int64s: vals},
			},
		}
	}
	return batches
}

func BenchmarkRadixW15_LocalPreAgg_Q15_ClusteredUserID(b *testing.B) {
	// Realistic ClickBench Q15 shape: clustered UserID (~6 rows/key, localPreAgg stays active).
	const (
		totalRows = 10_000_000
		avgRunLen = 6
		batchRows = 8192
		numParts  = 512
	)
	batches := buildRadixW15ClusteredBatches(totalRows, avgRunLen, batchRows)
	workers := min(runtime.GOMAXPROCS(0), 8)
	plan := makeRadixW14Int64Plan()
	runRadixW14SyntheticBench(b, plan, batches, workers, numParts, 10)
}

func BenchmarkRadixW15_LocalPreAgg_Q35_ClusteredClientIP(b *testing.B) {
	// Realistic ClickBench Q35 shape: clustered ClientIP (~27 rows/key, derived c-1, c-2, c-3).
	const (
		totalRows = 10_000_000
		avgRunLen = 27
		batchRows = 8192
		numParts  = 512
	)
	batches := buildRadixW15ClusteredBatches(totalRows, avgRunLen, batchRows)
	workers := min(runtime.GOMAXPROCS(0), 8)

	plan := makeRadixW14Int64Plan()
	plan.origKeyRole = []uint8{radixKeyRoleInt0, radixKeyRoleDerived, radixKeyRoleDerived, radixKeyRoleDerived}
	plan.hasDerivedKeys = true
	plan.derivedKeysInfallible = true
	plan.derivedSafeMin = math.MinInt64 + 3
	plan.derivedSafeMax = math.MaxInt64
	sub1 := &CompiledExpr{kind: ExprBinary, binOp: OpSub, left: &CompiledExpr{kind: ExprFieldRef, slotIdx: 0}, right: &CompiledExpr{kind: ExprLiteral, lit: Int64Value(1)}}
	sub2 := &CompiledExpr{kind: ExprBinary, binOp: OpSub, left: &CompiledExpr{kind: ExprFieldRef, slotIdx: 0}, right: &CompiledExpr{kind: ExprLiteral, lit: Int64Value(2)}}
	sub3 := &CompiledExpr{kind: ExprBinary, binOp: OpSub, left: &CompiledExpr{kind: ExprFieldRef, slotIdx: 0}, right: &CompiledExpr{kind: ExprLiteral, lit: Int64Value(3)}}
	plan.derivedKeyExpr = []*CompiledExpr{nil, sub1, sub2, sub3}

	runRadixW14SyntheticBench(b, plan, batches, workers, numParts, 10)
}
