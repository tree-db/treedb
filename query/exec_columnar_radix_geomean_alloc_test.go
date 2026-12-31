package query

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

func buildRadixGeomeanFixture(tb testing.TB, numParts, rowsPerPart int, withNulls bool) (*collections.CollectionManager, *collections.Collection, *collections.Collection, func()) {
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
		Name:    "geo_row",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("create geo_row: %v", err)
	}

	colSpecJSON := `{
		"document_format": "json",
		"primary_layout": "row",
		"column_sidecars": {
			"profile_support": "benchmark-relaxed",
			"granule_rows": 512,
			"columns": [
				{"name": "CounterID", "path": "CounterID", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "EventDate", "path": "EventDate", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "IsRefresh", "path": "IsRefresh", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "IsLink", "path": "IsLink", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "IsDownload", "path": "IsDownload", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "ClientIP", "path": "ClientIP", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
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
		Name:    "geo_col",
		Options: colOpts,
	}); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("create geo_col: %v", err)
	}

	rowCol, err := mgr.OpenCollection("geo_row")
	if err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("open geo_row: %v", err)
	}
	colCol, err := mgr.OpenCollection("geo_col")
	if err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("open geo_col: %v", err)
	}

	docIdx := 0
	for p := 0; p < numParts; p++ {
		// Vary URL dictionary cardinality across parts to exercise shrinking
		// dictLen across consecutive parts under maxMem > 0.
		dictCard := 1200 - (p%5)*173
		if dictCard < 128 {
			dictCard = 128
		}
		ids := make([][]byte, 0, rowsPerPart)
		docs := make([][]byte, 0, rowsPerPart)
		for i := 0; i < rowsPerPart; i++ {
			cid := int64(62)
			if i%7 != 0 {
				cid = int64(10 + (i % 50))
			}
			edate := int64(15890 + (i % 40))
			isRef := int64(i % 2)
			isLink := int64(1)
			if i%3 == 0 {
				isLink = 0
			}
			isDl := int64(0)
			if i%11 == 0 {
				isDl = 1
			}
			ip := int64(1000 + ((i*17 + p*31) % 300))
			if i%13 == 0 {
				ip = int64(50000 + (i % 50))
			}
			doc := map[string]any{
				"CounterID":  cid,
				"EventDate":  edate,
				"IsRefresh":  isRef,
				"IsLink":     isLink,
				"IsDownload": isDl,
				"ClientIP":   ip,
				"URL":        fmt.Sprintf("https://example.com/p%d/path/%05d", p%3, (i*13+p)%dictCard),
			}
			if withNulls {
				if i%29 == 0 {
					doc["URL"] = nil
				}
				if i%37 == 0 {
					doc["ClientIP"] = nil
				}
			}
			raw, mErr := json.Marshal(doc)
			if mErr != nil {
				tb.Fatalf("marshal doc: %v", mErr)
			}
			ids = append(ids, []byte(fmt.Sprintf("g-%07d", docIdx)))
			docs = append(docs, raw)
			docIdx++
		}
		if _, err := rowCol.InsertBatch(ids, docs); err != nil {
			tb.Fatalf("rowCol InsertBatch part %d: %v", p, err)
		}
		if _, err := colCol.InsertBatch(ids, docs); err != nil {
			tb.Fatalf("colCol InsertBatch part %d: %v", p, err)
		}
	}

	return mgr, rowCol, colCol, func() {
		_ = mgr.Close()
		_ = cleanupDB()
	}
}

func makeQ39FilterExpr() *Expr {
	f1 := Bin(OpEq, Field("CounterID"), Lit(Int64Value(62)))
	f2 := Bin(OpGte, Field("EventDate"), Lit(Int64Value(15890)))
	f3 := Bin(OpLte, Field("EventDate"), Lit(Int64Value(15915)))
	f4 := Bin(OpEq, Field("IsRefresh"), Lit(Int64Value(0)))
	f5 := Bin(OpNeq, Field("IsLink"), Lit(Int64Value(0)))
	f6 := Bin(OpEq, Field("IsDownload"), Lit(Int64Value(0)))
	return And(And(And(f1, f2), And(f3, f4)), And(f5, f6))
}

func TestRadixGeomean_Q39PartScopedGranuleDictPreAggParity(t *testing.T) {
	radixTestHooks.Store(nil)
	defer radixTestHooks.Store(nil)

	mgr, rowCol, colCol, cleanup := buildRadixGeomeanFixture(t, 6, 3000, true)
	defer cleanup()

	// Q39-shaped selective filter + GROUP BY URL ORDER BY COUNT(*) DESC, URL ASC LIMIT 25 OFFSET 5
	plan := QueryPlan{
		Filter: makeQ39FilterExpr(),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
		OrderBy: []OrderBySpec{
			{Expr: Field("c"), Desc: true},
			{Expr: Field("URL"), Desc: false, NullsLast: true},
		},
		Offset: 5,
		Limit:  25,
	}

	qOpts := QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		MaxMemoryBytes: 64 << 20,
		Workers:        8,
	}

	wantCP, err := Compile(rowCol, mgr, plan, qOpts)
	if err != nil {
		t.Fatalf("Compile rowCol: %v", err)
	}
	wantRes, err := wantCP.Execute(context.Background())
	if err != nil {
		t.Fatalf("Execute rowCol: %v", err)
	}
	if len(wantRes.Rows) == 0 {
		t.Fatalf("expected non-empty Q39 fixture results")
	}

	for _, tc := range []struct {
		name   string
		maxMem int64
	}{
		{"unbounded", 0},
		{"prod_64MiB", 64 << 20},
		{"tight_4MiB", 4 << 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := qOpts
			opts.MaxMemoryBytes = tc.maxMem
			gotRows, stats, tel := runPlanWithRadixToggle(t, colCol, mgr, plan, opts, false)
			if !tel.usedRadix {
				t.Fatalf("expected radix fast path (%s)", tc.name)
			}
			if stats.RowsExamined == 0 {
				t.Fatalf("expected non-zero RowsExamined for %s, got %+v", tc.name, stats)
			}
			assertRowsExactMatch(t, "Q39_"+tc.name, gotRows, wantRes.Rows, true)
		})
	}
}

func TestRadixGeomean_Q36RawI64L1StagingAndL2DistinctGuardParity(t *testing.T) {
	radixTestHooks.Store(nil)
	defer radixTestHooks.Store(nil)

	mgr, rowCol, colCol, cleanup := buildRadixGeomeanFixture(t, 4, 4096, true)
	defer cleanup()

	// Q36-shaped query: GROUP BY ClientIP ORDER BY COUNT(*) DESC, ClientIP ASC LIMIT 20
	plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "ClientIP", Expr: Field("ClientIP")}},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
		OrderBy: []OrderBySpec{
			{Expr: Field("c"), Desc: true},
			{Expr: Field("ClientIP"), Desc: false, NullsLast: true},
		},
		Limit: 20,
	}

	qOpts := QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		MaxMemoryBytes: 64 << 20,
		Workers:        8,
	}

	wantCP, err := Compile(rowCol, mgr, plan, qOpts)
	if err != nil {
		t.Fatalf("Compile rowCol: %v", err)
	}
	wantRes, err := wantCP.Execute(context.Background())
	if err != nil {
		t.Fatalf("Execute rowCol: %v", err)
	}
	if len(wantRes.Rows) == 0 {
		t.Fatalf("expected non-empty Q36 fixture results")
	}

	// Force 512 partitions to exercise 32-super-bucket L1 staging in scatterDenseInt64Raw.
	var gotTel radixExecTelemetry
	radixTestHooks.Store(&radixSpillTestHooks{
		forcePartitions: 512,
		onComplete: func(st radixExecTelemetry) {
			gotTel = st
		},
	})
	colCP, err := Compile(colCol, mgr, plan, qOpts)
	if err != nil {
		t.Fatalf("Compile colCol: %v", err)
	}
	gotRes, err := colCP.Execute(context.Background())
	if err != nil {
		t.Fatalf("Execute colCol (512 parts): %v", err)
	}
	if !gotTel.usedRadix {
		t.Fatalf("expected radix groupby fast path")
	}
	assertRowsExactMatch(t, "Q36_512parts", gotRes.Rows, wantRes.Rows, true)
}

func TestRadixGeomean_ScatterDenseInt64Raw_L1StagingExactParity(t *testing.T) {
	const numParts = 512
	const shift = 55 // 64 - 9
	const n = 20000
	vals := make([]int64, n)
	wantCounts := make(map[int64]int64, 512)
	for i := 0; i < n; i++ {
		k := int64((i*2654435761)%(1<<14)) - 8192
		vals[i] = k
		wantCounts[k]++
	}

	store := newRadixSpillStore(numParts, 64<<20, t.TempDir())
	defer store.Close()
	zc := acquireRadixPhase1ZeroCopyBufs(numParts)
	w := &radixPhase1Worker{
		ctx:      context.Background(),
		zcMeta:   zc,
		zeroCopy: true,
		maxSlab:  radixMemSlabBytes,
		bufs:     zc.bufs,
		counts:   zc.counts,
		flushes:  zc.flushes,
	}
	defer w.release()

	if err := w.scatterDenseInt64Raw(context.Background(), vals, 0, n, shift, numParts, store); err != nil {
		t.Fatalf("scatterDenseInt64Raw: %v", err)
	}
	if err := w.flushAll(store); err != nil {
		t.Fatalf("flushAll: %v", err)
	}
	if err := store.SealForRead(); err != nil {
		t.Fatalf("SealForRead: %v", err)
	}

	plan := &radixGroupByPlan{
		shape:         radixShapeInt64,
		numIntKeys:    1,
		countStarOnly: true,
		packHashMask:  true,
		keyOffset:     8,
		fixedBytes:    16,
		preAggBit:     1 << 3,
	}
	gotCounts := make(map[int64]int64, len(wantCounts))
	var chunkScratch []byte
	for p := 0; p < numParts; p++ {
		if store.PartitionRowCount(p) == 0 {
			continue
		}
		tbl, err := acquireRadixPartTableWithSharedBudget(plan, 0, store.PartitionRowCount(p), store.PartitionTotalBytes(p), 0, NullSemanticsSQL, false, false, false, nil)
		if err != nil {
			t.Fatalf("acquire part %d: %v", p, err)
		}
		err = store.ForEachChunk(p, &chunkScratch, func(ch []byte) error {
			return tbl.consumeChunk(context.Background(), ch)
		})
		if err != nil {
			releaseRadixPartTable(tbl)
			t.Fatalf("consume part %d: %v", p, err)
		}
		for _, slot := range tbl.flatI64 {
			if slot.count > 0 {
				gotCounts[slot.key] += int64(slot.count)
			}
		}
		releaseRadixPartTable(tbl)
	}
	if len(gotCounts) != len(wantCounts) {
		t.Fatalf("distinct key count mismatch: got=%d want=%d", len(gotCounts), len(wantCounts))
	}
	for k, wc := range wantCounts {
		if gc := gotCounts[k]; gc != wc {
			t.Fatalf("key %d count mismatch: got=%d want=%d", k, gc, wc)
		}
	}
}

func TestRadixGeomean_EstimatePartitionDistinctSkipsSpuriousL2Split(t *testing.T) {
	// 120,000 raw int64 rows in one partition with only 2,000 distinct keys:
	// rc (120k) would trigger L2 sub-split, whereas estimated distinct (~2k-4k)
	// fits comfortably inside L2 (<= 1 MiB) and must return k == 0.
	const numParts = 8
	const rows = 120_000
	const distinctKeys = 2_000
	store := newRadixSpillStore(numParts, 64<<20, t.TempDir())
	defer store.Close()

	const blkKeys = 4000
	for off := 0; off < rows; off += blkKeys {
		words := make([]uint64, 1+blkKeys)
		words[0] = (uint64(radixRawI64BlockFlag) << 56) | uint64(blkKeys)
		for i := 0; i < blkKeys; i++ {
			words[1+i] = uint64((off + i) % distinctKeys)
		}
		ch := make([]byte, len(words)*8)
		for i, w := range words {
			ch[i*8+0] = byte(w)
			ch[i*8+1] = byte(w >> 8)
			ch[i*8+2] = byte(w >> 16)
			ch[i*8+3] = byte(w >> 24)
			ch[i*8+4] = byte(w >> 32)
			ch[i*8+5] = byte(w >> 40)
			ch[i*8+6] = byte(w >> 48)
			ch[i*8+7] = byte(w >> 56)
		}
		if err := store.AppendChunk(0, ch, blkKeys); err != nil {
			t.Fatalf("AppendChunk: %v", err)
		}
	}
	if err := store.SealForRead(); err != nil {
		t.Fatalf("SealForRead: %v", err)
	}
	plan := &radixGroupByPlan{
		shape:         radixShapeInt64,
		numIntKeys:    1,
		countStarOnly: true,
		packHashMask:  true,
		keyOffset:     8,
		fixedBytes:    16,
	}
	est, ok := estimateRadixPartitionDistinct(plan, store, 0, rows)
	if !ok {
		t.Fatalf("expected estimateRadixPartitionDistinct ok=true")
	}
	if est >= 30_000 {
		t.Fatalf("expected low-distinct estimate < 30k, got %d", est)
	}
	if k := chooseRadixL2SubPartitions(plan, est, store.PartitionTotalBytes(0), 64<<20); k != 0 {
		t.Fatalf("expected no L2 sub-split for L2-resident distinct estimate %d, got k=%d", est, k)
	}
}

func TestRadixGeomean_Phase1DictBufWarmReuseUnderMaxMemAndPoolRelease(t *testing.T) {
	const budget = int64(256 << 10)
	w := &radixPhase1Worker{oversizeCap: 1}
	defer w.release()

	dc1 := w.prepareDictCountsDense(4096, budget)
	ptr1 := &dc1[0]
	cap1 := cap(dc1)

	dc2 := w.prepareDictCountsDense(3900, budget)
	if &dc2[0] != ptr1 || cap(dc2) != cap1 {
		t.Fatalf("expected warm dictCounts reuse on shrink 4096->3900 under 256KiB budget; cap %d->%d", cap1, cap(dc2))
	}

	dc3 := w.prepareDictCountsDense(3500, budget)
	if &dc3[0] != ptr1 || cap(dc3) != cap1 {
		t.Fatalf("expected warm dictCounts reuse on shrink 3900->3500 under 256KiB budget; cap %d->%d", cap1, cap(dc3))
	}

	_, sp1, act1 := w.prepareDictSparseCountBuffers(2048, budget)
	spPtr := &sp1[0]
	actCap := cap(act1)
	_, sp2, act2 := w.prepareDictSparseCountBuffers(1900, budget)
	if &sp2[0] != spPtr || cap(act2) != actCap {
		t.Fatalf("expected warm sparse buffers reuse on shrink 2048->1900 under 256KiB budget")
	}
}

func TestRadixGeomean_ShardedPartTablePoolAndSpillStorePartsPool(t *testing.T) {
	flatPlan := &radixGroupByPlan{
		shape:         radixShapeInt64,
		countStarOnly: true,
		packHashMask:  true,
		keyOffset:     8,
		fixedBytes:    16,
	}
	strAggPlan := &radixGroupByPlan{
		shape:     radixShapeString,
		hasStrKey: true,
		aggs:      []radixAggSpec{{op: AggCountStar}, {op: AggSum}},
	}
	if radixPartTablePoolSlot(flatPlan) == radixPartTablePoolSlot(strAggPlan) {
		t.Fatalf("expected distinct pool slots for flatI64 vs string+aggs")
	}

	// Drain any previously pooled tables from earlier tests in the same binary
	// (and tolerate GC clearing sync.Pool entries) by checking deterministically
	// via a dedicated put/get cycle on the sharded slot right after clearing it.
	flatSlot := radixPartTablePoolSlot(flatPlan)
	for radixPartTablePools[flatSlot].Get() != nil {
	}
	tFlat, err := newRadixPartTableWithSharedBudget(flatPlan, 0, 1024, 16384, 0, NullSemanticsSQL, false, false, false, nil)
	if err != nil {
		t.Fatalf("new flat: %v", err)
	}
	tStr, err := newRadixPartTableWithSharedBudget(strAggPlan, 0, 1024, 32768, 0, NullSemanticsSQL, false, false, false, nil)
	if err != nil {
		t.Fatalf("new str: %v", err)
	}
	flatCap := cap(tFlat.flatI64)
	releaseRadixPartTable(tFlat)
	releaseRadixPartTable(tStr)

	shared := &radixPhase2Collector{maxMem: 16 << 20}
	gotFlat, err := acquireRadixPartTableWithSharedBudget(flatPlan, 0, 512, 8192, 4<<20, NullSemanticsSQL, false, false, false, shared)
	if err != nil {
		t.Fatalf("acquire flat: %v", err)
	}
	if cap(gotFlat.flatI64) < 1024 {
		t.Fatalf("expected valid flat table with cap >= 1024, got %d (released cap=%d)", cap(gotFlat.flatI64), flatCap)
	}
	if gotFlat.entStr != nil || gotFlat.aggs != nil {
		t.Fatalf("sharded flat pool returned cross-shape string/agg slices")
	}
	releaseRadixPartTable(gotFlat)
	if shared.activeHTMem.Load() != 0 {
		t.Fatalf("shared.activeHTMem leaked=%d after release", shared.activeHTMem.Load())
	}

	for i := 0; i < 4; i++ {
		st := newRadixSpillStore(512, 64<<20, "")
		if !st.partsPooled || len(st.parts) != 512 {
			t.Fatalf("iter %d: expected pooled 512 parts, got pooled=%v len=%d", i, st.partsPooled, len(st.parts))
		}
		if err := st.AppendChunk(7, []byte("0123456789abcdef"), 1); err != nil {
			t.Fatalf("AppendChunk: %v", err)
		}
		st.Close()
	}
}

func TestRadixGeomean_PartScopedDictPreAggRejectsMutableDict(t *testing.T) {
	ctx := context.Background()
	store := newRadixSpillStore(8, 64<<20, t.TempDir())
	defer store.Close()
	st := acquireRadixPhase1Staging(8, 4096)
	w := &radixPhase1Worker{
		ctx:     ctx,
		staging: st,
		bufs:    st.bufs,
		counts:  st.counts,
	}
	defer w.release()

	plan := &radixGroupByPlan{
		shape:         radixShapeString,
		hasStrKey:     true,
		strKeySlot:    0,
		countStarOnly: true,
		dictPreAggStr: true,
	}
	cp := &CompiledPlan{}

	// First granule uses an immutable part dictionary -> accepted & retained.
	immArena := []byte("alpha" + "beta")
	immOffs := []uint32{0, 5, 9}
	immBatch := &collections.ProjectedColumnBatch{
		Generation: 1,
		PartID:     11,
		Rows:       2,
		Columns: []collections.ProjectedColumnSlice{{
			Kind:          collections.ProjectedColumnString,
			DictArena:     immArena,
			DictOffsets:   immOffs,
			DictImmutable: true,
			DictCodesU32:  []uint32{0, 1},
		}},
	}
	handled, err := w.accumulatePartDictPreAggChunk(ctx, cp, plan, immBatch, store, 61, 8, -1, true, []int{0, 1})
	if err != nil || !handled || !w.partDictActive {
		t.Fatalf("expected immutable dict granule to be accumulated: handled=%v active=%v err=%v", handled, w.partDictActive, err)
	}
	if w.partDictSlice.DictCodesU32 != nil || w.partDictSlice.Dict != nil || w.partDictSlice.DictBytes != nil {
		t.Fatalf("expected partDictSlice to retain only immutable dict metadata, not per-granule/mutable slices")
	}

	// Next granule has DictImmutable=false (colScratch-backed) -> must flush prior
	// part cleanly and return handled=false so caller emits immediately.
	mutBatch := &collections.ProjectedColumnBatch{
		Generation: 1,
		PartID:     12,
		Rows:       1,
		Columns: []collections.ProjectedColumnSlice{{
			Kind:          collections.ProjectedColumnString,
			DictArena:     []byte("gamma"),
			DictOffsets:   []uint32{0, 5},
			DictImmutable: false,
			DictCodesU32:  []uint32{0},
		}},
	}
	handled, err = w.accumulatePartDictPreAggChunk(ctx, cp, plan, mutBatch, store, 61, 8, -1, true, []int{0})
	if err != nil || handled || w.partDictActive {
		t.Fatalf("expected mutable dict granule to flush prior part and decline deferral: handled=%v active=%v err=%v", handled, w.partDictActive, err)
	}
}

func TestRadixGeomean_TryReuseTableReservesBeforeGrowingUnderSharedBudget(t *testing.T) {
	flatPlan := &radixGroupByPlan{
		shape:         radixShapeInt64,
		countStarOnly: true,
		packHashMask:  true,
		keyOffset:     8,
		fixedBytes:    16,
	}
	// Tight shared budget: fits initial 64-bucket flat table (1 KiB) + headroom,
	// but CANNOT fit growing to 16,384 buckets (256 KiB).
	shared := &radixPhase2Collector{maxMem: 64 << 10}
	tbl, err := newRadixPartTableWithSharedBudget(flatPlan, 0, 32, 512, 64<<10, NullSemanticsSQL, false, false, false, shared)
	if err != nil {
		t.Fatalf("new flat table: %v", err)
	}
	origCap := cap(tbl.flatI64)
	reusable := tbl

	// Attempting reuse for 8192 estRows (wantBuckets=16384 -> 256 KiB > 64 KiB maxMem)
	// must fail cleanly BEFORE allocating larger flatI64 buckets.
	got, ok := tryReuseRadixPartTableWithSharedBudget(&reusable, flatPlan, 1, 8192, 131072, 0, false, true, shared)
	if ok || got != nil {
		t.Fatalf("expected reuse denial when bucket growth exceeds shared.maxMem; got ok=%v", ok)
	}
	if cap(tbl.flatI64) != origCap {
		t.Fatalf("bucket slice grew before shared budget reservation: cap %d -> %d", origCap, cap(tbl.flatI64))
	}
	releaseRadixPartTable(reusable)
	if shared.activeHTMem.Load() != 0 || shared.memHolders.Load() != 0 {
		t.Fatalf("expected clean shared budget release, got activeHTMem=%d holders=%d", shared.activeHTMem.Load(), shared.memHolders.Load())
	}
}

func TestRadixGeomean_DictScratchBudgetRespectedWithOversizedPooledSlabs(t *testing.T) {
	// Finding #1 regression: retained dictHashes cap=640 (5120 B) + dictGen cap=256,
	// budget=8192 B, dictLen=512, with a pooled uint32 slab of cap=1024 (4096 B).
	// Total retained bytes after prepareDictHashes must stay <= 8192 B.
	t.Run("PrepareDictHashesAccountsForRetainedHashCap", func(t *testing.T) {
		const budget = int64(8192)
		var w radixPhase1Worker
		defer w.release()
		w.dictHashes = make([]uint64, 640)
		w.dictGen = make([]uint32, 256)
		pooled := make([]uint32, 0, 1024)
		columnarUint32SlabPool.Put(&pooled)
		if _, _, _, ok := w.prepareDictHashes(512, budget); !ok {
			t.Fatalf("prepareDictHashes(512, 8192) unexpectedly failed")
		}
		if got := w.dictHashRetainedBytes(); got > budget {
			t.Fatalf("dictHashRetainedBytes=%d exceeded budget=%d (hashCap=%d genCap=%d)",
				got, budget, cap(w.dictHashes), cap(w.dictGen))
		}
	})

	// Finding #2 regression: retained dictActive cap=768 (3072 B) + dictGen cap=256,
	// budget=5120 B, dictLen=512, with a pooled uint32 slab of cap=768 (3072 B).
	// Growing dictGen must account for retained dictActive capacity so combined
	// bytes never exceed 5120 B even before prepareDictActive runs.
	t.Run("PrepareDictDistinctAndSparseAccountForRetainedActiveCap", func(t *testing.T) {
		const budgetDistinct = int64(5120)
		var w radixPhase1Worker
		defer w.release()
		w.dictGen = make([]uint32, 256)
		w.dictActive = make([]uint32, 0, 768)
		pooled := make([]uint32, 0, 768)
		columnarUint32SlabPool.Put(&pooled)
		w.prepareDictDistinctBuffers(512, budgetDistinct)
		if got := int64(cap(w.dictGen))*4 + int64(cap(w.dictActive))*4; got > budgetDistinct {
			t.Fatalf("distinct retained=%d exceeded budget=%d (genCap=%d activeCap=%d)",
				got, budgetDistinct, cap(w.dictGen), cap(w.dictActive))
		}

		// Sparse counts: dictLen=512 needs >= 8192 B; budget=9216 B with
		// retained dictActive cap=768 (3072 B) + dictCounts cap=512 (4096 B).
		const budgetSparse = int64(9216)
		var ws radixPhase1Worker
		defer ws.release()
		ws.dictGen = make([]uint32, 256)
		ws.dictCounts = make([]int64, 512)
		ws.dictActive = make([]uint32, 0, 768)
		pooled2 := make([]uint32, 0, 768)
		columnarUint32SlabPool.Put(&pooled2)
		ws.prepareDictSparseCountBuffers(512, budgetSparse)
		if got := int64(cap(ws.dictGen))*4 + int64(cap(ws.dictCounts))*8 + int64(cap(ws.dictActive))*4; got > budgetSparse {
			t.Fatalf("sparse retained=%d exceeded budget=%d (genCap=%d countsCap=%d activeCap=%d)",
				got, budgetSparse, cap(ws.dictGen), cap(ws.dictCounts), cap(ws.dictActive))
		}
	})
}

func BenchmarkRadixQ36_Q39_AllocAndSpeed_AB(b *testing.B) {
	mgr, _, colCol, cleanup := buildRadixGeomeanFixture(b, 8, 6000, false)
	defer cleanup()

	q36Plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "ClientIP", Expr: Field("ClientIP")}},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
		OrderBy: []OrderBySpec{
			{Expr: Field("c"), Desc: true},
			{Expr: Field("ClientIP"), Desc: false, NullsLast: true},
		},
		Limit: 10,
	}
	q39Plan := QueryPlan{
		Filter: makeQ39FilterExpr(),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
		OrderBy: []OrderBySpec{
			{Expr: Field("c"), Desc: true},
			{Expr: Field("URL"), Desc: false, NullsLast: true},
		},
		Offset: 5,
		Limit:  10,
	}
	multiPartURLPlan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "URL", Expr: Field("URL")}},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
		OrderBy: []OrderBySpec{
			{Expr: Field("c"), Desc: true},
			{Expr: Field("URL"), Desc: false, NullsLast: true},
		},
		Limit: 10,
	}

	qOpts := QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		MaxMemoryBytes: 512 << 20,
		Workers:        8,
	}

	cases := []struct {
		name string
		plan QueryPlan
	}{
		{"Q36_GroupByClientIP_MaxMem512MiB", q36Plan},
		{"Q39_FilteredGroupByURL_MaxMem512MiB", q39Plan},
		{"MultiPart_GroupByURL_MaxMem512MiB", multiPartURLPlan},
	}

	for _, tc := range cases {
		cp, err := Compile(colCol, mgr, tc.plan, qOpts)
		if err != nil {
			b.Fatalf("Compile %s: %v", tc.name, err)
		}
		// Warm block cache & pools outside benchmark timing.
		res, err := cp.Execute(context.Background())
		if err != nil || len(res.Rows) == 0 {
			b.Fatalf("warmup %s failed: len=%d err=%v", tc.name, len(res.Rows), err)
		}
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				res, err := cp.Execute(context.Background())
				if err != nil || len(res.Rows) == 0 {
					b.Fatalf("exec %s failed: len=%d err=%v", tc.name, len(res.Rows), err)
				}
			}
		})
	}
}
