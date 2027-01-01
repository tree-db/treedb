package query

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math/bits"
	"os"
	"strings"
	"sync"
	"testing"
	"unsafe"

	"treedb.dev/collections"
)

func TestRadixW12_CopyShortPtrAndVarHdr_AllLengthsAndAlignments(t *testing.T) {
	// Exercise every length in [0..130] at every source/dest alignment mod 16
	// to verify exact byte fidelity and checkptr cleanliness under -race.
	srcBacking := make([]byte, 256)
	for i := range srcBacking {
		srcBacking[i] = byte((i*37 + 11) & 0xFF)
	}
	dstBacking := make([]byte, 256)

	for srcOff := 0; srcOff < 16; srcOff++ {
		for dstOff := 0; dstOff < 16; dstOff++ {
			for n := 0; n <= 130; n++ {
				for i := range dstBacking {
					dstBacking[i] = 0xA5
				}
				src := srcBacking[srcOff : srcOff+n]
				dst := dstBacking[dstOff : dstOff+n]
				copyShortBytes(dst, src)
				if !bytes.Equal(dst, src) {
					t.Fatalf("copyShortBytes srcOff=%d dstOff=%d n=%d mismatch", srcOff, dstOff, n)
				}
				if dstOff > 0 && dstBacking[dstOff-1] != 0xA5 {
					t.Fatalf("copyShortBytes underwrote guard byte at srcOff=%d dstOff=%d n=%d", srcOff, dstOff, n)
				}
				if dstBacking[dstOff+n] != 0xA5 {
					t.Fatalf("copyShortBytes overwrote guard byte at srcOff=%d dstOff=%d n=%d", srcOff, dstOff, n)
				}

				for i := range dstBacking {
					dstBacking[i] = 0x5A
				}
				copyShortString(dst, string(src))
				if !bytes.Equal(dst, src) {
					t.Fatalf("copyShortString srcOff=%d dstOff=%d n=%d mismatch", srcOff, dstOff, n)
				}
				if dstBacking[dstOff+n] != 0x5A {
					t.Fatalf("copyShortString overwrote guard byte at srcOff=%d dstOff=%d n=%d", srcOff, dstOff, n)
				}
			}
		}
	}

	// Verify writeRadixVarHdr{12,20,28,36} at unaligned offsets 0..7.
	const (
		w0  = uint64(0x0123456789ABCDEF)
		w1  = uint64(0xFEDCBA9876543210)
		w2  = uint64(0x1122334455667788)
		w3  = uint64(0x99AABBCCDDEEFF00)
		u32 = uint32(0xDEADBEEF)
	)
	buf := make([]byte, 64)
	for off := 0; off < 8; off++ {
		p := unsafe.Add(unsafe.Pointer(unsafe.SliceData(buf)), uintptr(off))

		clear(buf)
		writeRadixVarHdr12(p, w0, u32)
		if binary.LittleEndian.Uint64(buf[off:]) != w0 || binary.LittleEndian.Uint32(buf[off+8:]) != u32 {
			t.Fatalf("writeRadixVarHdr12 mismatch at off=%d", off)
		}

		clear(buf)
		writeRadixVarHdr20(p, w0, w1, u32)
		if binary.LittleEndian.Uint64(buf[off:]) != w0 ||
			binary.LittleEndian.Uint64(buf[off+8:]) != w1 ||
			binary.LittleEndian.Uint32(buf[off+16:]) != u32 {
			t.Fatalf("writeRadixVarHdr20 mismatch at off=%d", off)
		}

		clear(buf)
		writeRadixVarHdr28(p, w0, w1, w2, u32)
		if binary.LittleEndian.Uint64(buf[off:]) != w0 ||
			binary.LittleEndian.Uint64(buf[off+8:]) != w1 ||
			binary.LittleEndian.Uint64(buf[off+16:]) != w2 ||
			binary.LittleEndian.Uint32(buf[off+24:]) != u32 {
			t.Fatalf("writeRadixVarHdr28 mismatch at off=%d", off)
		}

		clear(buf)
		writeRadixVarHdr36(p, w0, w1, w2, w3, u32)
		if binary.LittleEndian.Uint64(buf[off:]) != w0 ||
			binary.LittleEndian.Uint64(buf[off+8:]) != w1 ||
			binary.LittleEndian.Uint64(buf[off+16:]) != w2 ||
			binary.LittleEndian.Uint64(buf[off+24:]) != w3 ||
			binary.LittleEndian.Uint32(buf[off+32:]) != u32 {
			t.Fatalf("writeRadixVarHdr36 mismatch at off=%d", off)
		}
	}
}

func TestRadixW12_Q34ConstKeyFoldingHitsDictPreAggStr(t *testing.T) {
	// Verify GROUP BY 1, URL (ClickBench Q34 shape) folds cleanly into a
	// single-key radixShapeString plan with dictPreAggStr == true and matches
	// the non-radix reference output identically.
	rows := make([]map[string]any, 4000)
	for i := 0; i < len(rows); i++ {
		url := fmt.Sprintf("https://example.com/page/%d", i%313)
		if i%97 == 0 {
			url = ""
		}
		rows[i] = map[string]any{
			"URL": url,
		}
	}
	fx := openCB4TestFixture(t, rows)
	defer fx.close()

	plan := QueryPlan{
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "one", Expr: Lit(Int64Value(1))},
				{Name: "URL", Expr: Field("URL")},
			},
			Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
		},
		OrderBy: []OrderBySpec{
			{Expr: Field("c"), Desc: true},
			{Expr: Field("URL"), Desc: false},
		},
		Limit: 10,
	}

	cp, err := Compile(fx.colCol, fx.mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	folded, ok := cp.foldColumnarGroupByPlan()
	if !ok {
		t.Fatalf("expected Q34 plan to fold constant group key")
	}
	rp, ok := folded.compileRadixGroupByPlan()
	if !ok {
		t.Fatalf("expected folded Q34 plan to compile to radix plan")
	}
	if rp.shape != radixShapeString || !rp.dictPreAggStr {
		t.Fatalf("folded Q34 plan shape=%d dictPreAggStr=%v, want radixShapeString + dictPreAggStr=true", rp.shape, rp.dictPreAggStr)
	}

	got, _, tel := runPlanWithRadixToggle(t, fx.colCol, fx.mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2}, false)
	if !tel.usedRadix {
		t.Fatalf("expected Q34 execution to use radix path")
	}
	want, _, _ := runPlanWithRadixToggle(t, fx.colCol, fx.mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2}, true)
	assertRowsExactMatch(t, "Q34_folded_dictPreAggStr", got, want, true)
}

func TestRadixW12_LargeBudgetSpillTriggerAndSpilledNumericL2SubSplit(t *testing.T) {
	radixTestHooks.Store(nil)
	defer radixTestHooks.Store(nil)

	// 1) Small/medium budgets preserve conservative maxMem/2 trigger.
	sSmall := newRadixSpillStore(64, 256<<10, "")
	defer sSmall.Close()
	if sSmall.spillTrigger != 128<<10 {
		t.Fatalf("256KiB spillTrigger=%d want %d", sSmall.spillTrigger, 128<<10)
	}
	sMed := newRadixSpillStore(512, 512<<20, "")
	defer sMed.Close()
	if sMed.spillTrigger != 256<<20 {
		t.Fatalf("512MiB spillTrigger=%d want %d", sMed.spillTrigger, 256<<20)
	}

	// 2) Large budgets (>= 1 GiB) reserve max(maxMem/4, 2*256MiB) so 4 GiB
	// keeps 3.0 GiB (75%) in memory before spilling, leaving 1 GiB headroom for
	// worker staging, Phase-2 tables, and GC overshoot.
	s4G := newRadixSpillStore(1024, 4<<30, "")
	defer s4G.Close()
	want4G := int64(4<<30) - int64(1<<30)
	if s4G.spillTrigger != want4G {
		t.Fatalf("4GiB spillTrigger=%d want %d", s4G.spillTrigger, want4G)
	}
	if evict := s4G.spillEvictTarget(); evict != want4G*7/8 {
		t.Fatalf("4GiB spillEvictTarget=%d want %d", evict, want4G*7/8)
	}

	// 3) Verify spilled numeric partitions can still use Phase-2 L2 sub-splitting
	// when sub-buffers + sub-table fit within budget, with exact parity and zero leaked dirs.
	const numRows = 60000
	rows := make([]map[string]any, numRows)
	for i := 0; i < numRows; i++ {
		rows[i] = map[string]any{
			"WatchID":         int64(100000 + i),
			"ClientIP":        int64(i % 997),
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

	var dirMu sync.Mutex
	var spillDirs []string
	var tel radixExecTelemetry
	// Force 4 partitions + budget 3 MiB: 60k * 40B = 2.4 MB > spillTrigger (1.5 MiB)
	// so Phase 1 spills partitions to disk, while each partition is ~600 KB
	// (tb*2 + estSubHT ~ 1.62 MB <= htTotalBudget ~ 1.89 MB) so Phase-2 L2
	// sub-splitting fires on both in-memory and spilled partitions.
	radixTestHooks.Store(&radixSpillTestHooks{
		forcePartitions: 4,
		forceL2SubParts: 4,
		onSpillDir: func(dir string) {
			dirMu.Lock()
			spillDirs = append(spillDirs, dir)
			dirMu.Unlock()
		},
		onComplete: func(s radixExecTelemetry) { tel = s },
	})
	cp, err := Compile(fx.colCol, fx.mgr, plan, QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		Workers:        1,
		MaxMemoryBytes: 3 << 20,
	})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	res, err := cp.Execute(context.Background())
	radixTestHooks.Store(nil)
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if !tel.usedRadix {
		t.Fatalf("expected radix path")
	}
	if tel.spilledParts == 0 {
		t.Fatalf("expected Phase 1 disk spill, got spilledParts=0")
	}
	if tel.l2SubSplits != 4 {
		t.Fatalf("expected Phase 2 L2 sub-split to fire on all 4 partitions (including %d spilled), got l2SubSplits=%d", tel.spilledParts, tel.l2SubSplits)
	}
	assertRowsExactMatch(t, "spilled_numeric_l2_subsplit", res.Rows, want, true)
	for _, d := range spillDirs {
		if _, statErr := os.Stat(d); !os.IsNotExist(statErr) {
			t.Fatalf("leaked spill dir %s", d)
		}
	}
}

func TestRadixW12_ConsumeChunkPair5Word_NullsAndPreAggParity(t *testing.T) {
	// Exercise the specialized 5-word consumeChunkInt64Pair fast path mixed
	// with NULL keys, NULL agg inputs, duplicate updates, and pre-aggregated records.
	rows := make([]map[string]any, 4000)
	for i := 0; i < len(rows); i++ {
		rec := map[string]any{
			"WatchID":         int64(i % 750),
			"ClientIP":        int64(i % 250),
			"IsRefresh":       int64(i % 7),
			"ResolutionWidth": int64(800 + (i%11)*100),
		}
		if i%41 == 0 {
			rec["WatchID"] = nil
		}
		if i%53 == 0 {
			rec["ClientIP"] = nil
		}
		if i%29 == 0 {
			rec["IsRefresh"] = nil
		}
		if i%37 == 0 {
			rec["ResolutionWidth"] = nil
		}
		rows[i] = rec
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
			{Expr: Field("WatchID"), Desc: false, NullsLast: true},
			{Expr: Field("ClientIP"), Desc: false, NullsLast: true},
		},
		Limit: 50,
	}

	want, _, _ := runPlanWithRadixToggle(t, fx.colCol, fx.mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2}, true)
	got, _, tel := runPlanWithRadixToggle(t, fx.colCol, fx.mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2}, false)
	if !tel.usedRadix {
		t.Fatalf("expected radix path")
	}
	assertRowsExactMatch(t, "pair_5word_nulls_preagg", got, want, true)
}

func BenchmarkRadixW12_DictPreAggStrScatter(b *testing.B) {
	const (
		nRows    = 262144
		dictSize = 65536
		numParts = 512
	)
	var arena []byte
	offsets := make([]uint32, dictSize+1)
	hashes := make([]uint64, dictSize)
	for i := 0; i < dictSize; i++ {
		offsets[i] = uint32(len(arena))
		s := fmt.Sprintf("https://example.org/u/%06d/item?k=%d", i, i%97)
		arena = append(arena, s...)
		hashes[i] = radixHashStrBytes(arena[offsets[i]:])
	}
	offsets[dictSize] = uint32(len(arena))
	codes := make([]int64, nRows)
	for r := 0; r < nRows; r++ {
		codes[r] = int64(r % dictSize)
	}
	batch := &collections.ProjectedColumnBatch{
		Rows: nRows,
		Columns: []collections.ProjectedColumnSlice{
			{
				Name:        "URL",
				Kind:        collections.ProjectedColumnString,
				DictArena:   arena,
				DictOffsets: offsets,
				DictHashes:  hashes,
				DictCodes:   codes,
			},
		},
	}
	plan := &radixGroupByPlan{
		shape:         radixShapeString,
		hasStrKey:     true,
		strKeySlot:    0,
		countStarOnly: true,
		dictPreAggStr: true,
		packHashMask:  true,
		keyOffset:     8,
		fixedBytes:    20,
	}
	cp := &CompiledPlan{opts: QueryOptions{NullSemantics: NullSemanticsSQL}}
	ctx := context.Background()
	shift := uint(64 - bits.TrailingZeros(uint(numParts)))

	b.ReportAllocs()
	b.SetBytes(int64(dictSize) * 58)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		store := newRadixSpillStore(numParts, 0, "")
		zc := acquireRadixPhase1ZeroCopyBufs(numParts)
		w := &radixPhase1Worker{
			zcMeta:   zc,
			zeroCopy: true,
			maxSlab:  radixMemSlabMedBytes,
			bufs:     zc.bufs,
			counts:   zc.counts,
			flushes:  zc.flushes,
		}
		if err := cp.partitionBatchRadix(ctx, plan, batch, w, store, shift, numParts, false, -1, false, nil, nil); err != nil {
			b.Fatalf("partitionBatchRadix: %v", err)
		}
		if err := w.flushAll(store); err != nil {
			b.Fatalf("flushAll: %v", err)
		}
		w.release()
		store.Close()
	}
}

func BenchmarkRadixW12_Phase2ConsumeChunkString(b *testing.B) {
	const (
		numRows = 50000
		strLen  = 44
	)
	plan := &radixGroupByPlan{
		shape:         radixShapeString,
		hasStrKey:     true,
		countStarOnly: true,
		dictPreAggStr: true,
		packHashMask:  true,
		keyOffset:     8,
		fixedBytes:    20,
	}
	recSize := 20 + strLen
	chunk := make([]byte, numRows*recSize)
	pos := 0
	for i := 0; i < numRows; i++ {
		s := fmt.Sprintf("https://example.org/p/%06d/%s", i, strings.Repeat("x", strLen-29))
		h := radixHashStrString(s)
		binary.LittleEndian.PutUint64(chunk[pos:], packRadixHdr(h, 0))
		binary.LittleEndian.PutUint64(chunk[pos+8:], uint64(1+(i&3)))
		binary.LittleEndian.PutUint32(chunk[pos+16:], uint32(strLen))
		copy(chunk[pos+20:], s)
		pos += recSize
	}
	ctx := context.Background()

	b.ReportAllocs()
	b.SetBytes(int64(len(chunk)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tbl, err := newRadixPartTableInternal(plan, 0, numRows, int64(len(chunk)), 0, NullSemanticsSQL, false, true, true)
		if err != nil {
			b.Fatalf("newRadixPartTableInternal: %v", err)
		}
		if err := tbl.consumeChunk(ctx, chunk); err != nil {
			b.Fatalf("consumeChunk: %v", err)
		}
		if tbl.count != numRows {
			b.Fatalf("count=%d want %d", tbl.count, numRows)
		}
		releaseRadixPartTable(tbl)
	}
}
