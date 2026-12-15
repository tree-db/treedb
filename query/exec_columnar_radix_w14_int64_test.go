package query

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

func buildRadixW14Int64Collection(tb testing.TB, rows []map[string]any) (*collections.Collection, *collections.CollectionManager, func()) {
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
			"granule_rows": 512,
			"columns": [
				{"name": "DenseKey", "path": "DenseKey", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "NullKey", "path": "NullKey", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "ClientIP32", "path": "ClientIP32", "value_type": "int32", "nullable": false, "owner": "typed_column_part"},
				{"name": "ClientIP64", "path": "ClientIP64", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "Tag", "path": "Tag", "value_type": "int32", "nullable": false, "owner": "typed_column_part"}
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
		Name:    "w14_int64",
		Options: colOpts,
	}); err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("create collection: %v", err)
	}
	col, err := mgr.OpenCollection("w14_int64")
	if err != nil {
		_ = mgr.Close()
		_ = cleanupDB()
		tb.Fatalf("open collection: %v", err)
	}

	const batchSize = 2048
	for start := 0; start < len(rows); start += batchSize {
		end := min(start+batchSize, len(rows))
		ids := make([][]byte, end-start)
		docs := make([][]byte, end-start)
		for i := start; i < end; i++ {
			ids[i-start] = []byte(fmt.Sprintf("w14_%07d", i))
			b, mErr := json.Marshal(rows[i])
			if mErr != nil {
				_ = mgr.Close()
				_ = cleanupDB()
				tb.Fatalf("marshal row %d: %v", i, mErr)
			}
			docs[i-start] = b
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			_ = mgr.Close()
			_ = cleanupDB()
			tb.Fatalf("InsertBatch [%d:%d]: %v", start, end, err)
		}
	}

	return col, mgr, func() {
		_ = mgr.Close()
		_ = cleanupDB()
	}
}

func makeRadixW14Int64Plan() *radixGroupByPlan {
	return &radixGroupByPlan{
		shape:               radixShapeInt64,
		numIntKeys:          1,
		intKeys:             [2]radixIntKeySource{{colSlot: 0}},
		strKeySlot:          -1,
		origKeyRole:         []uint8{radixKeyRoleInt0},
		aggs:                []radixAggSpec{{op: AggCountStar, colSlot: -1, inputIdx: -1, valPos: -1, wireBytes: 8}},
		countStarOnly:       true,
		supportsLocalPreAgg: true,
		preAggBit:           1 << 1,
		aggNullBase:         2,
		nullMaskBytes:       1,
		packHashMask:        true,
		keyOffset:           8,
		fixedBytes:          16,
		preAggFixedBytes:    24,
		aggWireBytes:        8,
	}
}

func TestRadixW14_RawBlockAndFlatI64_UnitAndEdgeKeys(t *testing.T) {
	ctx := context.Background()
	plan := makeRadixW14Int64Plan()
	if !plan.useFlatI64Table() {
		t.Fatalf("expected plan.useFlatI64Table() == true")
	}

	edgeKeys := []int64{
		0,
		1,
		-1,
		math.MinInt64,
		math.MaxInt64,
		math.MinInt64 + 1,
		math.MaxInt64 - 1,
		42,
		-42,
		1 << 40,
		-(1 << 40),
	}

	for _, zeroCopy := range []bool{true, false} {
		for _, sampleLimit := range []int{16, 7} {
			name := fmt.Sprintf("zc=%v_partLimit=%d", zeroCopy, sampleLimit)
			t.Run(name, func(t *testing.T) {
				if !radixNativeLE {
					t.Skip("raw unsafe LE scatter path is gated on radixNativeLE")
				}
				const numParts = 16
				const shift = 60
				store := newRadixSpillStore(numParts, 0, "")
				defer store.Close()

				var w *radixPhase1Worker
				if zeroCopy {
					zc := acquireRadixPhase1ZeroCopyBufs(numParts)
					w = &radixPhase1Worker{
						zcMeta:   zc,
						zeroCopy: true,
						maxSlab:  radixMemSlabTinyBytes, // 4 KiB forces frequent slab refills
						bufs:     zc.bufs,
						counts:   zc.counts,
						flushes:  zc.flushes,
					}
				} else {
					st := acquireRadixPhase1Staging(numParts, radixMinWorkerBufBytes)
					w = &radixPhase1Worker{
						staging: st,
						bufs:    st.bufs,
						counts:  st.counts,
					}
				}
				defer w.release()

				want := make(map[int64]uint64)
				var wantNull uint64

				// 1. Seed mixed standard 16B + preAgg 24B records (including NULLs and edge keys).
				seedStd := func(k int64, isNull bool, preCnt int64) {
					h := radixHashInt64(k, isNull, 0)
					p := int(h >> shift)
					if p >= sampleLimit {
						return
					}
					var mask uint8
					if isNull {
						mask |= 1
						k = 0
					}
					need := 16
					if preCnt > 0 {
						mask |= byte(plan.preAggBit)
						need = 24
					}
					b, off, err := w.reserveBufSlow(p, need, store)
					if err != nil {
						t.Fatalf("reserveBufSlow: %v", err)
					}
					binary.LittleEndian.PutUint64(b[off:], packRadixHdr(h, mask))
					binary.LittleEndian.PutUint64(b[off+8:], uint64(k))
					if preCnt > 0 {
						binary.LittleEndian.PutUint64(b[off+16:], uint64(preCnt))
					}
					w.counts[p]++
					if isNull {
						if preCnt > 0 {
							wantNull += uint64(preCnt)
						} else {
							wantNull++
						}
					} else {
						if preCnt > 0 {
							want[k] += uint64(preCnt)
						} else {
							want[k]++
						}
					}
				}

				seedStd(0, true, 0)
				seedStd(0, true, 5)
				for _, k := range edgeKeys {
					seedStd(k, false, 3)
					seedStd(k, false, 0)
				}

				// 2. Scatter raw 8-byte blocks (both unfiltered and filtered) into the SAME buffers.
				vals := make([]int64, 0, 12000)
				for rep := 0; rep < 5; rep++ {
					vals = append(vals, edgeKeys...)
				}
				for i := 0; i < 10000; i++ {
					vals = append(vals, int64((i%2048)-1024))
				}
				if err := w.scatterDenseInt64Raw(ctx, vals, 0, len(vals), shift, sampleLimit, store); err != nil {
					t.Fatalf("scatterDenseInt64Raw: %v", err)
				}
				for _, k := range vals {
					if int(fmix64(uint64(k))>>shift) < sampleLimit {
						want[k]++
					}
				}

				// Interleave another standard record after raw block to prove clean block boundaries.
				seedStd(math.MinInt64, false, 7)
				seedStd(0, true, 2)

				// Filtered raw scatter.
				matched := make([]int, 0, len(vals)/2)
				for i := 0; i < len(vals); i += 2 {
					matched = append(matched, i)
				}
				if err := w.scatterDenseInt64RawFiltered(ctx, vals, matched, shift, sampleLimit, store); err != nil {
					t.Fatalf("scatterDenseInt64RawFiltered: %v", err)
				}
				for _, r := range matched {
					k := vals[r]
					if int(fmix64(uint64(k))>>shift) < sampleLimit {
						want[k]++
					}
				}

				if err := w.flushAll(store); err != nil {
					t.Fatalf("flushAll: %v", err)
				}
				if err := store.SealForRead(); err != nil {
					t.Fatalf("SealForRead: %v", err)
				}

				// 3. Consume every partition into a single reused flat radixPartTable (testing reset/clear/grow).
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
					// Deliberately start small (estRows=16) so growFlatI64() exercises mid-chunk growth!
					tbl.resetForNextPartition(0, 16, 0)
					tbl.allSingleRow = true
					tbl.maxCountStar = 0
					err := store.ForEachChunk(p, &scratch, func(ch []byte) error {
						return tbl.consumeChunk(ctx, ch)
					})
					if err != nil {
						t.Fatalf("part %d consumeChunk: %v", p, err)
					}
					if tbl.slotMeta != nil || tbl.slots != nil || tbl.entI64 != nil || tbl.counts != nil {
						t.Fatalf("flatI64 mode must not allocate legacy slotMeta/slots/entI64/counts")
					}
					nonNullSeen := 0
					for i, s := range tbl.flatI64 {
						if s.count == 0 {
							continue
						}
						nonNullSeen++
						if _, dup := got[s.key]; dup {
							t.Fatalf("duplicate key %d across partitions", s.key)
						}
						got[s.key] = s.count
						v, err := tbl.readSlotValue(i, 0, nil)
						if err != nil || v.Kind != KindInt64 || v.I64 != s.key {
							t.Fatalf("readSlotValue key mismatch: v=%v err=%v want %d", v, err, s.key)
						}
						cv, err := tbl.readSlotValue(i, 1, nil)
						if err != nil || cv.Kind != KindInt64 || uint64(cv.I64) != s.count {
							t.Fatalf("readSlotValue count mismatch: v=%v err=%v want %d", cv, err, s.count)
						}
					}
					if nonNullSeen != tbl.flatNonNullCount {
						t.Fatalf("part %d: nonNullSeen=%d != flatNonNullCount=%d", p, nonNullSeen, tbl.flatNonNullCount)
					}
					wantCount := nonNullSeen
					if tbl.flatNullCount > 0 {
						wantCount++
						gotNull += tbl.flatNullCount
						nv, err := tbl.readSlotValue(len(tbl.flatI64), 0, nil)
						if err != nil || nv.Kind != KindNull {
							t.Fatalf("readSlotValue NULL key mismatch: v=%v err=%v", nv, err)
						}
						nc, err := tbl.readSlotValue(len(tbl.flatI64), 1, nil)
						if err != nil || nc.Kind != KindInt64 || uint64(nc.I64) != tbl.flatNullCount {
							t.Fatalf("readSlotValue NULL count mismatch: v=%v err=%v want %d", nc, err, tbl.flatNullCount)
						}
					}
					if tbl.count != wantCount {
						t.Fatalf("part %d: tbl.count=%d want %d", p, tbl.count, wantCount)
					}
				}

				if gotNull != wantNull {
					t.Fatalf("NULL count=%d want %d", gotNull, wantNull)
				}
				if len(got) != len(want) {
					t.Fatalf("distinct non-null keys=%d want %d", len(got), len(want))
				}
				for k, wc := range want {
					if gc := got[k]; gc != wc {
						t.Fatalf("key %d: got count %d want %d", k, gc, wc)
					}
				}
			})
		}
	}

	// Verify NULL-only partition and cross-shape pool reuse (flatI64 <-> Int64Pair).
	t.Run("NullOnlyPartition_And_CrossShapePoolReuse", func(t *testing.T) {
		tbl, err := acquireRadixPartTableWithOpts(plan, 0, 32, 0, 0, NullSemanticsSQL, false, false)
		if err != nil {
			t.Fatalf("acquireRadixPartTableWithOpts: %v", err)
		}
		hNull := radixHashInt64(0, true, 0)
		ch := make([]byte, 16+24)
		binary.LittleEndian.PutUint64(ch[0:], packRadixHdr(hNull, 1))
		binary.LittleEndian.PutUint64(ch[8:], 0)
		binary.LittleEndian.PutUint64(ch[16:], packRadixHdr(hNull, 1|byte(plan.preAggBit)))
		binary.LittleEndian.PutUint64(ch[24:], 0)
		binary.LittleEndian.PutUint64(ch[32:], 4)
		tbl.allSingleRow = true
		tbl.maxCountStar = 0
		if err := tbl.consumeChunk(ctx, ch); err != nil {
			t.Fatalf("consumeChunk null-only: %v", err)
		}
		if tbl.count != 1 || tbl.flatNonNullCount != 0 || tbl.flatNullCount != 5 || tbl.maxCountStar != 5 || tbl.allSingleRow {
			t.Fatalf("unexpected null-only state: count=%d nonNull=%d nullCnt=%d max=%d single=%v",
				tbl.count, tbl.flatNonNullCount, tbl.flatNullCount, tbl.maxCountStar, tbl.allSingleRow)
		}
		releaseRadixPartTable(tbl)

		// Reuse with Int64Pair under a tight budget (must drop flatI64 cleanly).
		pairPlan := &radixGroupByPlan{shape: radixShapeInt64Pair, numIntKeys: 2, countStarOnly: true, packHashMask: true, keyOffset: 8, fixedBytes: 24}
		tbl2, err := acquireRadixPartTableWithOpts(pairPlan, 0, 32, 0, 64*1024, NullSemanticsSQL, false, false)
		if err != nil {
			t.Fatalf("acquire pair table: %v", err)
		}
		if tbl2.flatI64 != nil {
			t.Fatalf("expected flatI64 dropped under budget for non-flat plan")
		}
		releaseRadixPartTable(tbl2)
	})
}

// TestRadixW14_StdAggHeaderBit7Collision_L2AndRepartition guards against
// mistaking a standard non-countStarOnly radixShapeInt64 record whose packed
// header mask has bit 7 (0x80 == radixRawI64BlockFlag, e.g. the 6th COUNT(col)
// aggregate's null bit when valInputCount == 0 and fixedBytes == 16) for a raw
// 8-byte int64 block during L2 sub-splitting or recursive re-partitioning.
func TestRadixW14_StdAggHeaderBit7Collision_L2AndRepartition(t *testing.T) {
	ctx := context.Background()
	aggs := make([]radixAggSpec, 6)
	aggInputs := make([]radixAggInput, 6)
	for i := 0; i < 6; i++ {
		aggInputs[i] = radixAggInput{colSlot: i + 1, needVal: false, valPos: -1}
		aggs[i] = radixAggSpec{
			op:        AggCount,
			colSlot:   i + 1,
			inputIdx:  i,
			valPos:    -1,
			nullBit:   uint64(1) << uint(2+i), // i==5 -> bit 7 (0x80 == radixRawI64BlockFlag)
			wireBytes: 8,
		}
	}
	plan := &radixGroupByPlan{
		shape:               radixShapeInt64,
		numIntKeys:          1,
		intKeys:             [2]radixIntKeySource{{colSlot: 0}},
		strKeySlot:          -1,
		origKeyRole:         []uint8{radixKeyRoleInt0},
		aggs:                aggs,
		aggInputs:           aggInputs,
		countStarOnly:       false,
		supportsLocalPreAgg: true,
		preAggBit:           1 << 1,
		aggNullBase:         2,
		nullMaskBytes:       1,
		packHashMask:        true,
		keyOffset:           8,
		fixedBytes:          16,
		preAggFixedBytes:    16 + 6*8,
		aggWireBytes:        6 * 8,
	}
	if plan.useFlatI64Table() {
		t.Fatalf("multi-agg plan must not enable useFlatI64Table()")
	}

	const numRows = 64
	chunk := make([]byte, numRows*16)
	for i := 0; i < numRows; i++ {
		k0 := int64(1000 + i%16)
		h := radixHashInt64(k0, false, 0)
		// Set bit 7 (0x80 = 6th COUNT(col) NULL) so hdr>>56 collides with radixRawI64BlockFlag!
		binary.LittleEndian.PutUint64(chunk[i*16:], packRadixHdr(h, radixRawI64BlockFlag))
		binary.LittleEndian.PutUint64(chunk[i*16+8:], uint64(k0))
	}

	// 1. L2 sub-splitter must scatter all 64 standard 16-byte records without panic.
	splitter := acquireRadixL2SubSplitter()
	defer releaseRadixL2SubSplitter(splitter)
	splitter.prepare(4, 256)
	if err := splitter.scatterChunk(ctx, plan, chunk, 3); err != nil {
		t.Fatalf("L2 scatterChunk: %v", err)
	}
	var totalL2Rows int64
	gotL2 := make(map[int64][2]int64) // key -> [agg0 non-null count, agg5 null-skipped count]
	for sp := 0; sp < 4; sp++ {
		totalL2Rows += splitter.counts[sp]
		if splitter.counts[sp] == 0 {
			continue
		}
		tbl, err := newRadixPartTable(plan, 0, splitter.counts[sp], 0, NullSemanticsSQL, false)
		if err != nil {
			t.Fatalf("newRadixPartTable L2 sp=%d: %v", sp, err)
		}
		if err := tbl.consumeChunk(ctx, splitter.bufs[sp]); err != nil {
			t.Fatalf("consumeChunk L2 sp=%d: %v", sp, err)
		}
		for ei := 0; ei < tbl.count; ei++ {
			k := tbl.entI64[ei].key
			gotL2[k] = [2]int64{
				tbl.finalizeAggValue(ei, 0).I64,
				tbl.finalizeAggValue(ei, 5).I64,
			}
		}
	}
	if totalL2Rows != numRows {
		t.Fatalf("L2 totalRows=%d want %d", totalL2Rows, numRows)
	}
	if len(gotL2) != 16 {
		t.Fatalf("L2 distinct groups=%d want 16", len(gotL2))
	}
	for k := int64(1000); k < 1016; k++ {
		if gotL2[k] != [2]int64{4, 0} {
			t.Fatalf("L2 key %d: got agg0/agg5=%v want [4 0]", k, gotL2[k])
		}
	}

	// 2. Recursive re-partitioner must re-scatter all 64 standard 16-byte records without panic.
	subStore := newRadixSpillStore(8, 0, "")
	defer subStore.Close()
	subBufs := make([][]byte, 8)
	subCounts := make([]int64, 8)
	nextSeed := radixNextSeed(0, 0)
	if err := repartitionRadixChunk(ctx, plan, chunk, nextSeed, 61, subBufs, subCounts, 256, subStore); err != nil {
		t.Fatalf("repartitionRadixChunk: %v", err)
	}
	for sp := 0; sp < 8; sp++ {
		if len(subBufs[sp]) > 0 {
			if err := subStore.AppendChunk(sp, subBufs[sp], subCounts[sp]); err != nil {
				t.Fatalf("AppendChunk sp=%d: %v", sp, err)
			}
		}
	}
	if err := subStore.SealForRead(); err != nil {
		t.Fatalf("SealForRead: %v", err)
	}
	var totalRepartRows int64
	gotRepart := make(map[int64][2]int64)
	var scratch []byte
	for sp := 0; sp < 8; sp++ {
		rc := subStore.PartitionRowCount(sp)
		totalRepartRows += rc
		if rc == 0 {
			continue
		}
		tbl, err := newRadixPartTable(plan, nextSeed, rc, 0, NullSemanticsSQL, false)
		if err != nil {
			t.Fatalf("newRadixPartTable repart sp=%d: %v", sp, err)
		}
		err = subStore.ForEachChunk(sp, &scratch, func(ch []byte) error {
			return tbl.consumeChunk(ctx, ch)
		})
		if err != nil {
			t.Fatalf("consumeChunk repart sp=%d: %v", sp, err)
		}
		for ei := 0; ei < tbl.count; ei++ {
			k := tbl.entI64[ei].key
			gotRepart[k] = [2]int64{
				tbl.finalizeAggValue(ei, 0).I64,
				tbl.finalizeAggValue(ei, 5).I64,
			}
		}
	}
	if totalRepartRows != numRows {
		t.Fatalf("repartition totalRows=%d want %d", totalRepartRows, numRows)
	}
	if len(gotRepart) != 16 {
		t.Fatalf("repartition distinct groups=%d want 16", len(gotRepart))
	}
	for k := int64(1000); k < 1016; k++ {
		if gotRepart[k] != [2]int64{4, 0} {
			t.Fatalf("repartition key %d: got agg0/agg5=%v want [4 0]", k, gotRepart[k])
		}
	}
}

func TestRadixW14_Int64CountStar_FullParityMatrix(t *testing.T) {
	const totalRows = 12000
	rows := make([]map[string]any, 0, totalRows+12)
	specials := []int64{0, -1, 1, math.MinInt64, math.MaxInt64, -9999999999, 9999999999}
	for i := 0; i < totalRows; i++ {
		var dk int64
		switch {
		case i%53 == 0:
			dk = specials[i%len(specials)]
		case i%5 == 0:
			dk = int64((i % 29) - 14) // hot skewed keys
		default:
			dk = int64(i%3500) - 1750 // high-cardinality keys
		}
		var nk any = dk
		if i%19 == 0 {
			nk = nil
		}
		cip := int64((i % 733) - 366)
		rows = append(rows, map[string]any{
			"DenseKey":   dk,
			"NullKey":    nk,
			"ClientIP32": cip,
			"ClientIP64": cip * 1000003,
			"Tag":        int64(i % 7),
		})
	}
	// Ensure edge values also exist with varying multiplicities.
	for idx, k := range specials {
		for rep := 0; rep <= idx%3; rep++ {
			rows = append(rows, map[string]any{
				"DenseKey":   k,
				"NullKey":    k,
				"ClientIP32": int64(idx - 3),
				"ClientIP64": int64(idx*1000 - 3000),
				"Tag":        int64(1),
			})
		}
	}

	col, mgr, cleanup := buildRadixW14Int64Collection(t, rows)
	defer cleanup()

	qOpts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4}

	cases := []struct {
		name      string
		plan      QueryPlan
		ordered   bool
		unordered bool
	}{
		{
			name:    "Q15_Dense_TopK_Desc_Limit10",
			ordered: true,
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: Field("DenseKey")}},
					Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("cnt"), Desc: true},
					{Expr: Field("k"), Desc: false, NullsLast: true},
				},
				Limit: 10,
			},
		},
		{
			name:    "Q15_Dense_TopK_Desc_Offset3_Limit10",
			ordered: true,
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: Field("DenseKey")}},
					Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("cnt"), Desc: true},
					{Expr: Field("k"), Desc: false, NullsLast: true},
				},
				Offset: 3,
				Limit:  10,
			},
		},
		{
			name:    "Q15_Dense_TopK_Asc_Limit12",
			ordered: true,
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: Field("DenseKey")}},
					Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("cnt"), Desc: false},
					{Expr: Field("k"), Desc: false, NullsLast: true},
				},
				Limit: 12,
			},
		},
		{
			name:    "Q15_Dense_OrderByKey_Desc_Limit15",
			ordered: true,
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: Field("DenseKey")}},
					Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("k"), Desc: true, NullsLast: true},
				},
				Limit: 15,
			},
		},
		{
			name:    "Q15_Dense_Filtered_TopK",
			ordered: true,
			plan: QueryPlan{
				Filter: Bin(OpGte, Field("Tag"), Lit(Int64Value(2))),
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: Field("DenseKey")}},
					Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("cnt"), Desc: true},
					{Expr: Field("k"), Desc: false},
				},
				Limit: 15,
			},
		},
		{
			name:    "Q15_Dense_Having_TopK",
			ordered: true,
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: Field("DenseKey")}},
					Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
				},
				Having: Bin(OpGt, Field("cnt"), Lit(Int64Value(3))),
				OrderBy: []OrderBySpec{
					{Expr: Field("cnt"), Desc: true},
					{Expr: Field("k"), Desc: true},
				},
				Limit: 20,
			},
		},
		{
			name:    "Q15_Dense_AllRows_Having",
			ordered: false,
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: Field("DenseKey")}},
					Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
				},
				Having: Bin(OpGte, Field("cnt"), Lit(Int64Value(2))),
			},
		},
		{
			name:      "Q15_Dense_UnorderedLimit10",
			unordered: true,
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: Field("DenseKey")}},
					Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
				},
				Limit: 10,
			},
		},
		{
			name:    "NullableKey_TopK_Desc_WithNulls",
			ordered: true,
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: Field("NullKey")}},
					Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("cnt"), Desc: true},
					{Expr: Field("k"), Desc: false, NullsLast: true},
				},
				Limit: 15,
			},
		},
		{
			name:    "NullableKey_OrderByKey_Asc_NullsFirst",
			ordered: true,
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: Field("NullKey")}},
					Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("k"), Desc: false, NullsLast: false},
				},
				Limit: 10,
			},
		},
		{
			name:    "NullableKey_OrderByKey_Desc_NullsLast",
			ordered: true,
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: Field("NullKey")}},
					Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
				},
				OrderBy: []OrderBySpec{
					{Expr: Field("k"), Desc: true, NullsLast: true},
				},
				Limit: 10,
			},
		},
		{
			name:    "NullableKey_AllRows_NoLimit",
			ordered: false,
			plan: QueryPlan{
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: Field("NullKey")}},
					Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
				},
			},
		},
		{
			name:    "Q35_Int32_PreProject_DerivedInfallible",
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
				Limit: 10,
			},
		},
		{
			name:    "Q35_Int64_PreProject_DerivedValidated_Having",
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
				Having: Bin(OpGt, Field("cnt"), Lit(Int64Value(5))),
				OrderBy: []OrderBySpec{
					{Expr: Field("cnt"), Desc: true},
					{Expr: Field("c0"), Desc: false},
				},
				Limit: 15,
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cp, err := Compile(col, mgr, tc.plan, qOpts)
			if err != nil {
				t.Fatalf("Compile: %v", err)
			}
			rp, ok := cp.compileRadixGroupByPlan()
			if !ok || !rp.useFlatI64Table() {
				t.Fatalf("expected flat int64 radix plan, got ok=%v plan=%+v", ok, rp)
			}
			if tc.name == "Q35_Int32_PreProject_DerivedInfallible" {
				if !rp.hasDerivedKeys || !rp.derivedKeysInfallible {
					t.Fatalf("Q35 Int32 must be derivedKeysInfallible=true, got hasDerived=%v inf=%v",
						rp.hasDerivedKeys, rp.derivedKeysInfallible)
				}
			}
			if tc.name == "Q35_Int64_PreProject_DerivedValidated_Having" {
				if !rp.hasDerivedKeys || rp.derivedKeysInfallible || rp.derivedSafeMin != math.MinInt64+3 {
					t.Fatalf("Q35 Int64 safe range mismatch: hasDerived=%v inf=%v safeMin=%d",
						rp.hasDerivedKeys, rp.derivedKeysInfallible, rp.derivedSafeMin)
				}
			}

			got, _, tel := runPlanWithRadixToggle(t, col, mgr, tc.plan, qOpts, false)
			if !tel.usedRadix {
				t.Fatalf("expected radix path to execute")
			}
			if tc.unordered {
				// For unordered LIMIT, verify exact group count and every returned (k, cnt)
				// exists in the full non-radix result set with identical count.
				fullPlan := tc.plan
				fullPlan.Limit = 0
				wantAll, _, _ := runPlanWithRadixToggle(t, col, mgr, fullPlan, qOpts, true)
				if len(got) != tc.plan.Limit {
					t.Fatalf("unordered limit got %d rows want %d", len(got), tc.plan.Limit)
				}
				wantMap := make(map[int64]int64, len(wantAll))
				for _, r := range wantAll {
					wantMap[r.Values[0].I64] = r.Values[1].I64
				}
				seen := make(map[int64]bool, len(got))
				for _, r := range got {
					k := r.Values[0].I64
					c := r.Values[1].I64
					if seen[k] {
						t.Fatalf("duplicate key %d in unordered limit", k)
					}
					seen[k] = true
					if wc, ok := wantMap[k]; !ok || wc != c {
						t.Fatalf("unordered limit key %d: got count %d want %d (ok=%v)", k, c, wc, ok)
					}
				}
				return
			}
			want, _, _ := runPlanWithRadixToggle(t, col, mgr, tc.plan, qOpts, true)
			assertRowsExactMatch(t, tc.name, got, want, tc.ordered)
		})
	}
}

func TestRadixW14_SpillRecursiveAndL2SubSplit_Parity(t *testing.T) {
	const totalRows = 16000
	rows := make([]map[string]any, totalRows)
	for i := 0; i < totalRows; i++ {
		var dk int64
		if i%31 == 0 {
			dk = math.MinInt64 + int64(i%5)
		} else if i%37 == 0 {
			dk = math.MaxInt64 - int64(i%5)
		} else {
			dk = int64(i%6000) - 3000
		}
		var nk any = dk
		if i%41 == 0 {
			nk = nil
		}
		rows[i] = map[string]any{
			"DenseKey":   dk,
			"NullKey":    nk,
			"ClientIP32": int64(i % 2000),
			"ClientIP64": int64(i%2000) - 1000,
			"Tag":        int64(i % 3),
		}
	}

	col, mgr, cleanup := buildRadixW14Int64Collection(t, rows)
	defer cleanup()

	basePlan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "k", Expr: Field("DenseKey")}},
			Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
		},
		OrderBy: []OrderBySpec{
			{Expr: Field("cnt"), Desc: true},
			{Expr: Field("k"), Desc: false, NullsLast: true},
		},
		Limit: 25,
	}
	wantDense, _, _ := runPlanWithRadixToggle(t, col, mgr, basePlan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2}, true)

	nullPlan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "k", Expr: Field("NullKey")}},
			Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
		},
		OrderBy: []OrderBySpec{
			{Expr: Field("cnt"), Desc: true},
			{Expr: Field("k"), Desc: false, NullsLast: true},
		},
		Limit: 25,
	}
	wantNull, _, _ := runPlanWithRadixToggle(t, col, mgr, nullPlan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2}, true)

	t.Run("TightBudget_DiskSpill_And_RecursiveSubSplit", func(t *testing.T) {
		var tel radixExecTelemetry
		radixTestHooks.Store(&radixSpillTestHooks{
			forcePartitions: 4,
			forceL2SubParts: -1, // force recursive sub-split rather than L2 sub-split
			onComplete: func(s radixExecTelemetry) {
				tel = s
			},
		})
		defer radixTestHooks.Store(nil)

		// 32 KiB total budget across 4 partitions (~1500 distinct keys/part ->
		// 64 KiB flat table > 32 KiB budget) forces disk spilling AND recursive
		// sub-splitting (repartitionRadixChunk on raw 8-byte blocks + seed != 0).
		opts := QueryOptions{
			NullSemantics:  NullSemanticsSQL,
			Workers:        2,
			MaxMemoryBytes: 32 * 1024,
		}
		cp, err := Compile(col, mgr, basePlan, opts)
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		res, err := cp.Execute(context.Background())
		if err != nil {
			t.Fatalf("Execute tight budget: %v", err)
		}
		if !tel.usedRadix || tel.spillCount == 0 || tel.recursiveSplits == 0 {
			t.Fatalf("expected spill + recursive split telemetry, got %+v", tel)
		}
		assertRowsExactMatch(t, "TightBudget_Dense", res.Rows, wantDense, true)
	})

	t.Run("L2SubSplit_RawAndMixedChunks", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			plan QueryPlan
			want []Row
		}{
			{"DenseRaw", basePlan, wantDense},
			{"NullableMixed", nullPlan, wantNull},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var tel radixExecTelemetry
				radixTestHooks.Store(&radixSpillTestHooks{
					forcePartitions: 4,
					forceL2SubParts: 8,
					onComplete: func(s radixExecTelemetry) {
						tel = s
					},
				})
				defer radixTestHooks.Store(nil)

				opts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 4}
				cp, err := Compile(col, mgr, tc.plan, opts)
				if err != nil {
					t.Fatalf("Compile: %v", err)
				}
				res, err := cp.Execute(context.Background())
				if err != nil {
					t.Fatalf("Execute L2 sub-split: %v", err)
				}
				if !tel.usedRadix || tel.l2SubSplits == 0 {
					t.Fatalf("expected L2 sub-split telemetry, got %+v", tel)
				}
				assertRowsExactMatch(t, tc.name, res.Rows, tc.want, true)
			})
		}
	})
}

func TestRadixW14_DerivedKeysOverflowValidation_FlatI64(t *testing.T) {
	rows := make([]map[string]any, 0, 1024)
	for i := 0; i < 1000; i++ {
		rows = append(rows, map[string]any{
			"DenseKey":   int64(i % 10),
			"NullKey":    int64(i % 10),
			"ClientIP32": int64(i % 10),
			"ClientIP64": int64(i % 10),
			"Tag":        int64(1),
		})
	}
	// Single row with MinInt64 (count=1, pruned by Top-1 COUNT(*) DESC unless
	// validateDerivedKeys eagerly scans flatI64 before Top-K pruning!).
	rows = append(rows, map[string]any{
		"DenseKey":   int64(math.MinInt64),
		"NullKey":    nil,
		"ClientIP32": int64(0),
		"ClientIP64": int64(math.MinInt64),
		"Tag":        int64(1),
	})

	col, mgr, cleanup := buildRadixW14Int64Collection(t, rows)
	defer cleanup()
	qOpts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2}

	t.Run("MinInt64_Sub1_OverflowPreserved", func(t *testing.T) {
		ovPlan := QueryPlan{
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
			OrderBy: []OrderBySpec{{Expr: Field("cnt"), Desc: true}},
			Limit:   1,
		}
		cp, err := Compile(col, mgr, ovPlan, qOpts)
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		rp, ok := cp.compileRadixGroupByPlan()
		if !ok || !rp.useFlatI64Table() || !rp.hasDerivedKeys || rp.derivedKeysInfallible {
			t.Fatalf("unexpected plan: ok=%v rp=%+v", ok, rp)
		}
		radixTestHooks.Store(nil)
		_, err = cp.Execute(context.Background())
		if err == nil || !strings.Contains(err.Error(), "bigint out of range") {
			t.Fatalf("expected bigint out of range error on MinInt64 - 1, got %v", err)
		}
	})

	t.Run("NullGroup_DerivedErrorPreserved", func(t *testing.T) {
		// COALESCE(NullKey, MinInt64 - 1) short-circuits for all non-null keys
		// and ONLY overflows on the single NULL group (count=1, below Top-1).
		nullOvPlan := QueryPlan{
			PreProject: []NamedExpr{
				{Name: "d", Expr: &Expr{
					Kind:     ExprFunc,
					FuncName: "COALESCE",
					Args:     []*Expr{Field("NullKey"), Bin(OpSub, Lit(Int64Value(math.MinInt64)), Lit(Int64Value(1)))},
				}},
			},
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{
					{Name: "k", Expr: Field("NullKey")},
					{Name: "d", Expr: Field("d")},
				},
				Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
			},
			OrderBy: []OrderBySpec{{Expr: Field("cnt"), Desc: true}},
			Limit:   1,
		}
		cp, err := Compile(col, mgr, nullOvPlan, qOpts)
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		rp, ok := cp.compileRadixGroupByPlan()
		if !ok || !rp.useFlatI64Table() || !rp.hasDerivedKeys || rp.derivedKeysInfallible {
			t.Fatalf("unexpected plan: ok=%v rp=%+v", ok, rp)
		}
		radixTestHooks.Store(nil)
		_, err = cp.Execute(context.Background())
		if err == nil || !strings.Contains(err.Error(), "bigint out of range") {
			t.Fatalf("expected bigint out of range error on NULL group, got %v", err)
		}
	})
}

// runRadixW14SyntheticBench executes the full Phase-1 scatter + Phase-2
// aggregate + Top-K harvest pipeline on pre-built synthetic batches using only
// existing package-query primitives so it measures exact BEFORE vs AFTER
// performance on high-cardinality Q15 (1.7M groups) and Q35 (350K groups) shapes.
func runRadixW14SyntheticBench(
	b *testing.B,
	plan *radixGroupByPlan,
	batches []*collections.ProjectedColumnBatch,
	workers int,
	numParts int,
	keep int,
) {
	b.Helper()
	ctx := context.Background()
	shift := uint(64 - 9) // default 512 parts
	switch numParts {
	case 256:
		shift = 56
	case 512:
		shift = 55
	case 1024:
		shift = 54
	}
	numKeys := len(plan.origKeyRole)
	cp := &CompiledPlan{
		opts: QueryOptions{NullSemantics: NullSemanticsSQL, Workers: workers},
		orderBy: []compiledOrderBy{
			{expr: &CompiledExpr{kind: ExprFieldRef, slotIdx: numKeys}, desc: true},
		},
	}

	b.ReportAllocs()
	b.ResetTimer()
	for iter := 0; iter < b.N; iter++ {
		store := newRadixSpillStore(numParts, 0, "")
		wStates := make([]*radixPhase1Worker, workers)
		var nextBatch atomic.Int64
		var p1Err error
		var errOnce sync.Once
		var wg sync.WaitGroup

		for wi := 0; wi < workers; wi++ {
			wg.Add(1)
			go func(workerID int) {
				defer wg.Done()
				zc := acquireRadixPhase1ZeroCopyBufs(numParts)
				ws := &radixPhase1Worker{
					zcMeta:   zc,
					zeroCopy: true,
					maxSlab:  radixMemSlabBytes,
					bufs:     zc.bufs,
					counts:   zc.counts,
					flushes:  zc.flushes,
				}
				wStates[workerID] = ws
				for {
					bi := int(nextBatch.Add(1) - 1)
					if bi >= len(batches) {
						return
					}
					if err := cp.partitionBatchRadix(ctx, plan, batches[bi], ws, store, shift, numParts, false, -1, false, nil, nil); err != nil {
						errOnce.Do(func() { p1Err = err })
						return
					}
				}
			}(wi)
		}
		wg.Wait()
		if p1Err != nil {
			store.Close()
			b.Fatalf("Phase 1: %v", p1Err)
		}
		for i, ws := range wStates {
			if ws != nil {
				if ws.localPreAgg != nil && ws.localPreAgg.count > 0 {
					if err := ws.flushLocalPreAggCrossPart(ctx, store, shift); err != nil {
						store.Close()
						b.Fatalf("flushLocalPreAggCrossPart: %v", err)
					}
				}
				if err := ws.flushAll(store); err != nil {
					store.Close()
					b.Fatalf("flushAll: %v", err)
				}
				ws.release()
				wStates[i] = nil
			}
		}
		if err := store.SealForRead(); err != nil {
			store.Close()
			b.Fatalf("SealForRead: %v", err)
		}

		collector := &radixPhase2Collector{
			cp:   cp,
			mode: radixOutTopK,
			keep: keep,
		}
		var nextPart atomic.Int64
		var p2Err error
		var p2ErrOnce sync.Once
		for wi := 0; wi < workers; wi++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				scratch := AcquireExecutorScratch(0)
				defer scratch.Release()
				var chunkScratch []byte
				var reusableTbl *radixPartTable
				defer func() {
					if reusableTbl != nil {
						releaseRadixPartTable(reusableTbl)
					}
				}()
				for {
					p := int(nextPart.Add(1) - 1)
					if p >= numParts {
						return
					}
					rc := store.PartitionRowCount(p)
					if rc == 0 {
						continue
					}
					tb := store.PartitionTotalBytes(p)
					var tbl *radixPartTable
					var err error
					if reusableTbl != nil {
						tbl = reusableTbl
						reusableTbl = nil
						tbl.resetForNextPartitionWithOpts(0, rc, tb, 0, false)
					} else {
						tbl, err = acquireRadixPartTableWithOpts(plan, 0, rc, tb, 0, NullSemanticsSQL, false, false)
					}
					if err == nil {
						tbl.allSingleRow = true
						tbl.maxCountStar = 0
						err = store.ForEachChunk(p, &chunkScratch, func(ch []byte) error {
							return tbl.consumeChunk(ctx, ch)
						})
					}
					if err != nil {
						releaseRadixPartTable(tbl)
						p2ErrOnce.Do(func() { p2Err = err })
						return
					}
					if err := collector.harvestTable(ctx, tbl, int64(p), scratch); err != nil {
						releaseRadixPartTable(tbl)
						p2ErrOnce.Do(func() { p2Err = err })
						return
					}
					reusableTbl = tbl
					store.ReleasePartition(p)
				}
			}()
		}
		wg.Wait()
		store.Close()
		if p2Err != nil {
			b.Fatalf("Phase 2: %v", p2Err)
		}
		if len(collector.topKHeap) != keep {
			b.Fatalf("topKHeap len=%d want %d", len(collector.topKHeap), keep)
		}
	}
}

func buildRadixW14SyntheticBatches(totalRows, distinctGroups, batchRows int) []*collections.ProjectedColumnBatch {
	numBatches := (totalRows + batchRows - 1) / batchRows
	batches := make([]*collections.ProjectedColumnBatch, numBatches)
	var x uint64 = 0x9e3779b97f4a7c15
	for bi := 0; bi < numBatches; bi++ {
		n := batchRows
		if rem := totalRows - bi*batchRows; rem < n {
			n = rem
		}
		vals := make([]int64, n)
		for i := 0; i < n; i++ {
			// SplitMix64 PRNG for realistic pseudo-random high-cardinality key distribution
			x += 0x9e3779b97f4a7c15
			z := x
			z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
			z = (z ^ (z >> 27)) * 0x94d049bb133111eb
			z ^= z >> 31
			vals[i] = int64(z % uint64(distinctGroups))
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

func BenchmarkRadixW14_Q15_1M7Groups(b *testing.B) {
	// Q15 shape: SELECT UserID, COUNT(*) AS c FROM hits GROUP BY UserID ORDER BY c DESC LIMIT 10
	// Synthetic 5.1M rows across 1.7M distinct int64 groups (~3 rows/group).
	const (
		totalRows      = 5_100_000
		distinctGroups = 1_700_000
		batchRows      = 8192
		numParts       = 512
	)
	batches := buildRadixW14SyntheticBatches(totalRows, distinctGroups, batchRows)
	workers := min(runtime.GOMAXPROCS(0), 8)
	plan := makeRadixW14Int64Plan()
	runRadixW14SyntheticBench(b, plan, batches, workers, numParts, 10)
}

func BenchmarkRadixW14_Q35_350KGroups(b *testing.B) {
	// Q35 shape: SELECT ClientIP, ClientIP-1, ClientIP-2, ClientIP-3, COUNT(*) AS c
	// FROM hits GROUP BY ClientIP, ClientIP-1, ClientIP-2, ClientIP-3 ORDER BY c DESC LIMIT 10
	// Synthetic 5M rows across 350K distinct ClientIP groups (~14 rows/group).
	const (
		totalRows      = 5_000_000
		distinctGroups = 350_000
		batchRows      = 8192
		numParts       = 512
	)
	batches := buildRadixW14SyntheticBatches(totalRows, distinctGroups, batchRows)
	workers := min(runtime.GOMAXPROCS(0), 8)

	makeQ35Plan := func(infallible bool) *radixGroupByPlan {
		p := makeRadixW14Int64Plan()
		p.origKeyRole = []uint8{radixKeyRoleInt0, radixKeyRoleDerived, radixKeyRoleDerived, radixKeyRoleDerived}
		p.hasDerivedKeys = true
		p.derivedKeysInfallible = infallible
		p.derivedSafeMin = math.MinInt64 + 3
		p.derivedSafeMax = math.MaxInt64
		sub1 := &CompiledExpr{kind: ExprBinary, binOp: OpSub, left: &CompiledExpr{kind: ExprFieldRef, slotIdx: 0}, right: &CompiledExpr{kind: ExprLiteral, lit: Int64Value(1)}}
		sub2 := &CompiledExpr{kind: ExprBinary, binOp: OpSub, left: &CompiledExpr{kind: ExprFieldRef, slotIdx: 0}, right: &CompiledExpr{kind: ExprLiteral, lit: Int64Value(2)}}
		sub3 := &CompiledExpr{kind: ExprBinary, binOp: OpSub, left: &CompiledExpr{kind: ExprFieldRef, slotIdx: 0}, right: &CompiledExpr{kind: ExprLiteral, lit: Int64Value(3)}}
		p.derivedKeyExpr = []*CompiledExpr{nil, sub1, sub2, sub3}
		if !infallible {
			p.derivedValidateExprs = []*CompiledExpr{sub1, sub2, sub3}
		}
		return p
	}

	b.Run("Int32_Infallible", func(b *testing.B) {
		runRadixW14SyntheticBench(b, makeQ35Plan(true), batches, workers, numParts, 10)
	})
	b.Run("Int64_SafeRangeValidated", func(b *testing.B) {
		runRadixW14SyntheticBench(b, makeQ35Plan(false), batches, workers, numParts, 10)
	})
}
