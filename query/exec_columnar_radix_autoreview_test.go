package query

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	treedb "treedb.dev"
	"treedb.dev/collections"
)

// Regression test (#1904 / #1879): verify radixLUTSubBudget is monotonically
// non-decreasing across all maxMem values including the 4 KiB and 8 KiB
// boundaries, and verify computeRadixLUTMemCap returns 0 for integer-only
// filters so store.spillTrigger is left unchanged.
func TestRadixLUTSubBudget_MonotonicAndDictPredGated(t *testing.T) {
	if got := radixLUTSubBudget(0); got != 0 {
		t.Fatalf("radixLUTSubBudget(0) = %d, want 0", got)
	}
	prev := int64(0)
	checkPoints := []int64{1, 512, 1024, 2047, 2048, 2049, 4095, 4096, 4097, 8191, 8192, 8193, 16383, 16384, 16385, 65536, 64 << 20}
	for _, mm := range checkPoints {
		got := radixLUTSubBudget(mm)
		if got < prev {
			t.Fatalf("radixLUTSubBudget not monotonic: maxMem=%d gave %d < prev %d", mm, got, prev)
		}
		if got > mm {
			t.Fatalf("radixLUTSubBudget(%d) = %d exceeds maxMem", mm, got)
		}
		prev = got
	}
	if radixLUTSubBudget(8191) < 1536 || radixLUTSubBudget(8192) < 1536 {
		t.Fatalf("expected >=1536B LUT allowance across 8191/8192 boundary, got %d / %d",
			radixLUTSubBudget(8191), radixLUTSubBudget(8192))
	}

	// Integer-only pushed filter must NOT reserve LUT memory (leaves spillTrigger intact).
	intOnlyFilter := []columnarFastPred{{kind: colPredIntEq, slotIdx: 0, intVal: 42}}
	if got := computeRadixLUTMemCap(true, intOnlyFilter, 64<<20); got != 0 {
		t.Fatalf("expected 0 LUT reservation for integer-only filter, got %d", got)
	}
	// Dictionary pushed filter reserves monotonic sub-budget.
	dictFilter := []columnarFastPred{{kind: colPredDictLike, slotIdx: 0, likeFast: likeFastContains, likeNeedle: []byte("abc")}}
	if got := computeRadixLUTMemCap(true, dictFilter, 64<<20); got != (64<<20)/8 {
		t.Fatalf("expected 8 MiB LUT reservation for dict filter on 64 MiB budget, got %d", got)
	}
}

// Regression test (#1904 / #1879): single-worker PREWHERE scanning two parts
// whose dictionary sizes swap between predicates (9 KiB + 1 KiB, then 1 KiB +
// 9 KiB) must reclaim oversized prior-part LUT buffers before failing under a
// 12 KiB budget. Also verifies failOpenOnBudget keeps all granules when a LUT
// exceeds a fixed sub-budget smaller than maxMem.
func TestPreFilter_ReclaimsOversizedLUTBuffersAcrossSwappedParts(t *testing.T) {
	ctx := context.Background()
	makeDict := func(prefix string, n int) []string {
		d := make([]string, n)
		for i := range d {
			d[i] = fmt.Sprintf("%s-%05d", prefix, i)
		}
		return d
	}
	dict9K_A := makeDict("a", 9*1024)
	dict1K_B := makeDict("b", 1024)
	dict1K_A := makeDict("a", 1024)
	dict9K_B := makeDict("b", 9*1024)

	filterExpr := And(
		Like(Field("ColA"), "%00001%"),
		Like(Field("ColB"), "%00001%"),
	)
	slotByName := map[string]int{"ColA": 0, "ColB": 1, "Payload": 2}
	compiled, err := CompileExpr(filterExpr, func(p string) int { return slotByName[p] }, nil)
	if err != nil {
		t.Fatalf("CompileExpr: %v", err)
	}
	fastFilter, ok := compileColumnarFastFilter(compiled)
	if !ok || len(fastFilter) != 2 {
		t.Fatalf("expected 2 pushed dict LIKE predicates, got ok=%v len=%d", ok, len(fastFilter))
	}

	const budget = int64(12 * 1024)
	part1 := &collections.ProjectedColumnBatch{
		Rows:       2,
		Generation: 1,
		PartID:     1,
		PartIdx:    0,
		Columns: []collections.ProjectedColumnSlice{
			{Name: "ColA", Kind: collections.ProjectedColumnString, Dict: dict9K_A, DictCodesU32: []uint32{0, 1}},
			{Name: "ColB", Kind: collections.ProjectedColumnString, Dict: dict1K_B, DictCodesU32: []uint32{0, 1}},
		},
	}
	part2 := &collections.ProjectedColumnBatch{
		Rows:       2,
		Generation: 1,
		PartID:     2,
		PartIdx:    1,
		Columns: []collections.ProjectedColumnSlice{
			{Name: "ColA", Kind: collections.ProjectedColumnString, Dict: dict1K_A, DictCodesU32: []uint32{0, 1}},
			{Name: "ColB", Kind: collections.ProjectedColumnString, Dict: dict9K_B, DictCodesU32: []uint32{0, 1}},
		},
	}

	for _, tc := range []struct {
		name    string
		granule bool
	}{
		{name: "part_prefilter", granule: false},
		{name: "granule_prefilter", granule: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pf := buildColumnarPreFilterSpec([]string{"ColA", "ColB", "Payload"}, compiled, fastFilter, NullSemanticsSQL, 1, false)
			if pf == nil {
				t.Fatal("expected non-nil columnarPreFilterSpec")
			}
			var cur atomic.Int64
			pf.setMemoryBudget(&cur, budget)
			defer pf.release()

			var scanCount atomic.Int64
			if tc.granule {
				fn := pf.makePreFilterGranuleFn(ctx, &scanCount, 0, nil)
				keep1, err := fn(0, part1)
				if err != nil || !keep1 {
					t.Fatalf("part1 failed: keep=%v err=%v cur=%d", keep1, err, cur.Load())
				}
				keep2, err := fn(0, part2)
				if err != nil || !keep2 {
					t.Fatalf("part2 failed after swapped dict sizes: keep=%v err=%v cur=%d", keep2, err, cur.Load())
				}
			} else {
				fn := pf.makePreFilterFn(ctx, &scanCount, 0, nil)
				keep1, err := fn(0, part1, nil)
				if err != nil || !keep1 {
					t.Fatalf("part1 failed: keep=%v err=%v cur=%d", keep1, err, cur.Load())
				}
				keep2, err := fn(0, part2, nil)
				if err != nil || !keep2 {
					t.Fatalf("part2 failed after swapped dict sizes: keep=%v err=%v cur=%d", keep2, err, cur.Load())
				}
			}
			if cur.Load() > budget {
				t.Fatalf("charged bytes %d exceeded budget %d", cur.Load(), budget)
			}
			pf.release()
			if cur.Load() != 0 {
				t.Fatalf("expected 0 bytes after release, got %d", cur.Load())
			}

			// Verify failOpenOnBudget fails open without returning ErrMemoryLimitExceeded.
			pf.setMemoryBudget(&cur, 2048)
			pf.setFailOpenOnBudget(true)
			if tc.granule {
				fn := pf.makePreFilterGranuleFn(ctx, &scanCount, 0, nil)
				keep, err := fn(0, part1)
				if err != nil || !keep {
					t.Fatalf("expected granule failOpenOnBudget to return (true, nil), got (%v, %v)", keep, err)
				}
			} else {
				fn := pf.makePreFilterFn(ctx, &scanCount, 0, nil)
				keepGran := []bool{false}
				keep, err := fn(0, part1, keepGran)
				if err != nil || !keep || !keepGran[0] {
					t.Fatalf("expected part failOpenOnBudget to return (true, nil) with keepGran=[true], got (%v, %v, %v)", keep, err, keepGran)
				}
			}
		})
	}
}

// Regression test (#1904 / #1886): verify two-pass scatter with no consecutive
// duplicates uses a single lazy L1 stage buffer (4U64 packed-int32 stage for
// int32-range payloads, 5U64 wide stage when sampled payloads exceed int32) with
// exact oversizeMem accounting and zero duplicate staging allocations.
func TestRadixTwoPassScatter_LazyL1Rec4StageNoConsecutiveDup(t *testing.T) {
	ctx := context.Background()
	const rows = 512
	const numParts = 256

	t.Run("int32_range_uses_compact_4u64_stage", func(t *testing.T) {
		k0s := make([]int64, rows)
		k1s := make([]int64, rows)
		v0s := make([]int64, rows)
		v1s := make([]int64, rows)
		for i := 0; i < rows; i++ {
			k0s[i] = int64(i * 7)
			k1s[i] = int64(i * 13)
			v0s[i] = 1
			v1s[i] = 2
		}
		store := newRadixSpillStore(numParts, 64<<20, t.TempDir())
		defer store.Close()

		var oversizeMem atomic.Int64
		staging := acquireRadixPhase1Staging(numParts, 4096)
		w := &radixPhase1Worker{
			staging:     staging,
			bufs:        staging.bufs,
			counts:      staging.counts,
			oversizeMem: &oversizeMem,
			oversizeCap: 400 << 10,
		}
		defer w.release()

		err := w.scatterDenseInt64Pair5U64RLE(ctx, k0s, k1s, v0s, v1s, 0, rows, 56, numParts, byte(0x80), store)
		if err != nil {
			t.Fatalf("scatterDenseInt64Pair5U64RLE: %v", err)
		}
		if len(w.l1StageWords) != 8192*4 {
			t.Fatalf("expected l1StageWords to be used for packed 4U64 stage (%d words), got len=%d", 8192*4, len(w.l1StageWords))
		}
		if got := oversizeMem.Load(); got != 8192*4*8 {
			t.Fatalf("expected exact 256KiB direct L1 rec4 stage charge, got %d", got)
		}
	})

	t.Run("wide_int64_uses_5u64_stage", func(t *testing.T) {
		k0s := make([]int64, rows)
		k1s := make([]int64, rows)
		v0s := make([]int64, rows)
		v1s := make([]int64, rows)
		for i := 0; i < rows; i++ {
			k0s[i] = int64(i * 7)
			k1s[i] = int64(i * 13)
			v0s[i] = int64(math.MaxInt32) + int64(i+1)
			v1s[i] = int64(math.MinInt32) - int64(i+1)
		}
		store := newRadixSpillStore(numParts, 64<<20, t.TempDir())
		defer store.Close()

		var oversizeMem atomic.Int64
		staging := acquireRadixPhase1Staging(numParts, 4096)
		w := &radixPhase1Worker{
			staging:     staging,
			bufs:        staging.bufs,
			counts:      staging.counts,
			oversizeMem: &oversizeMem,
			oversizeCap: 400 << 10,
		}
		defer w.release()

		err := w.scatterDenseInt64Pair5U64RLE(ctx, k0s, k1s, v0s, v1s, 0, rows, 56, numParts, byte(0x80), store)
		if err != nil {
			t.Fatalf("scatterDenseInt64Pair5U64RLE: %v", err)
		}
		if len(w.l1StageWords) != 8192*5 {
			t.Fatalf("expected l1StageWords to be used for 5U64 pair stage (%d words), got len=%d", 8192*5, len(w.l1StageWords))
		}
		if got := oversizeMem.Load(); got != 8192*5*8 {
			t.Fatalf("expected exact 320KiB direct L1 pair stage charge, got %d", got)
		}
	})
}

// Regression test (#1904 / #1886): verify mixed 36-byte inline NULL records and
// 32-byte compact dictionary records flushed via flushSuper4 encode valid
// little-endian bytes even at 4-byte-aligned (non-8-byte-aligned) offsets.
func TestRadixFlushI64I64Dict_UnalignedLittleEndianCompactRecords(t *testing.T) {
	ctx := context.Background()
	const numParts = 256
	const shift = 56
	store := newRadixSpillStore(numParts, 64<<20, t.TempDir())
	defer store.Close()

	dictReg := newRadixDictRefRegistry(64 << 20)
	staging := acquireRadixPhase1Staging(numParts, 8192)
	w := &radixPhase1Worker{
		staging: staging,
		bufs:    staging.bufs,
		counts:  staging.counts,
		dictReg: dictReg,
	}
	defer w.release()

	dictVals := []string{"alpha", "beta", "gamma", "delta"}
	dictBytes := make([]byte, 0, 64)
	dictOffsets := make([]uint32, len(dictVals)+1)
	dictHashes := make([]uint64, len(dictVals))
	for i, s := range dictVals {
		dictOffsets[i] = uint32(len(dictBytes))
		dictBytes = append(dictBytes, s...)
		dictHashes[i] = radixHashString([]byte(s), false, 0)
	}
	dictOffsets[len(dictVals)] = uint32(len(dictBytes))
	sc := &collections.ProjectedColumnSlice{
		Name:          "URL",
		Kind:          collections.ProjectedColumnString,
		Dict:          dictVals,
		DictArena:     dictBytes,
		DictOffsets:   dictOffsets,
		DictHashes:    dictHashes,
		DictImmutable: true,
	}

	plan := &radixGroupByPlan{
		shape:         radixShapeInt64Int64String,
		countStarOnly: true,
		packHashMask:  true,
		preAggBit:     1 << 3,
		keyOffset:     8,
		aggs:          []radixAggSpec{{op: AggCountStar}},
	}
	lp := &radixLocalPreAgg{plan: plan}
	const totalEntries = 2048
	lp.entI64I64Dict = make([]radixLocalEntryI64I64Dict, totalEntries)
	lp.counts = make([]int64, totalEntries)
	for i := 0; i < totalEntries; i++ {
		switch i % 3 {
		case 0:
			lp.entI64I64Dict[i] = radixLocalEntryI64I64Dict{k0: int64(i), k1: int64(i * 2), nullMask: 4}
			lp.counts[i] = 2
		case 1:
			lp.entI64I64Dict[i] = radixLocalEntryI64I64Dict{k0: int64(i), k1: int64(i * 2), code: uint32(i % len(dictVals)), nullMask: 0}
			lp.counts[i] = 1
		default:
			lp.entI64I64Dict[i] = radixLocalEntryI64I64Dict{k0: int64(i), k1: int64(i * 2), code: uint32(i % len(dictVals)), nullMask: 0}
			lp.counts[i] = 5
		}
	}
	lp.count = totalEntries
	w.localPreAgg = lp

	if err := w.flushLocalPreAggDictPart(ctx, sc, store, shift, 0); err != nil {
		t.Fatalf("flushLocalPreAggDictPart: %v", err)
	}
	if err := w.flushAll(store); err != nil {
		t.Fatalf("flushAll: %v", err)
	}

	seenNull := 0
	seenDict32 := 0
	seenDict40 := 0
	seenUnalignedDict32 := 0
	seenUnalignedDict40 := 0
	var scratchBuf []byte
	for p := 0; p < numParts; p++ {
		if err := store.ForEachChunk(p, &scratchBuf, func(chunk []byte) error {
			pos := 0
			for pos < len(chunk) {
				hdr := binary.LittleEndian.Uint64(chunk[pos : pos+8])
				hf := uint8(hdr >> 56)
				if hf&radixDictRefFlag != 0 {
					isPreAgg := hf&byte(plan.preAggBit) != 0
					recLen := 32
					if isPreAgg {
						recLen = 40
					}
					if pos+recLen > len(chunk) {
						return fmt.Errorf("truncated compact dict record (len=%d) at part=%d pos=%d chunkLen=%d", recLen, p, pos, len(chunk))
					}
					k0 := int64(binary.LittleEndian.Uint64(chunk[pos+8 : pos+16]))
					k1 := int64(binary.LittleEndian.Uint64(chunk[pos+16 : pos+24]))
					if k1 != k0*2 {
						return fmt.Errorf("corrupted compact record k0=%d k1=%d at pos=%d", k0, k1, pos)
					}
					var refCode uint64
					if isPreAgg {
						cnt := int64(binary.LittleEndian.Uint64(chunk[pos+24 : pos+32]))
						if cnt != 5 {
							return fmt.Errorf("corrupted 40-byte compact count=%d want 5 at pos=%d", cnt, pos)
						}
						refCode = binary.LittleEndian.Uint64(chunk[pos+32 : pos+40])
						if uint32(refCode) >= uint32(len(dictVals)) {
							return fmt.Errorf("corrupted 40-byte compact refCode=%#x at pos=%d", refCode, pos)
						}
						if pos%8 == 4 {
							seenUnalignedDict40++
						}
						seenDict40++
					} else {
						refCode = binary.LittleEndian.Uint64(chunk[pos+24 : pos+32])
						if uint32(refCode) >= uint32(len(dictVals)) {
							return fmt.Errorf("corrupted 32-byte compact refCode=%#x at pos=%d", refCode, pos)
						}
						if pos%8 == 4 {
							seenUnalignedDict32++
						}
						seenDict32++
					}
					pos += recLen
				} else {
					if pos+36 > len(chunk) {
						return fmt.Errorf("truncated inline record at part=%d pos=%d len=%d", p, pos, len(chunk))
					}
					strLen := int(binary.LittleEndian.Uint32(chunk[pos+32 : pos+36]))
					if strLen != 0 {
						return fmt.Errorf("expected empty NULL inline strLen=0, got %d", strLen)
					}
					seenNull++
					pos += 36
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("decode partition %d: %v", p, err)
		}
	}
	if seenNull+seenDict32+seenDict40 != totalEntries || seenNull == 0 || seenDict32 == 0 || seenDict40 == 0 {
		t.Fatalf("record count mismatch: seenNull=%d seenDict32=%d seenDict40=%d want total=%d", seenNull, seenDict32, seenDict40, totalEntries)
	}
	if seenUnalignedDict32 == 0 || seenUnalignedDict40 == 0 {
		t.Fatalf("expected unaligned pos%%8 == 4 records for BOTH 32B and 40B compact widths, got 32B=%d 40B=%d", seenUnalignedDict32, seenUnalignedDict40)
	}
}

func TestEvalColumnarFastFilterMaskNoLUTPreservesAlwaysTrueOmittedFilterOnlyColumn(t *testing.T) {
	// Simulate a batch where `flag = 1` is proven always-true by zone metadata
	// and FilterOnlyColumns omitted its Int64s slice, while `URL LIKE '%needle%'`
	// exceeds the LUT sub-budget and falls back to row-wise evaluation.
	dictVals := []string{"https://alpha.example/x", "https://hit.example/needle/1", "https://beta.example/y"}
	var arena []byte
	offs := make([]uint32, len(dictVals)+1)
	for i, s := range dictVals {
		offs[i] = uint32(len(arena))
		arena = append(arena, s...)
	}
	offs[len(dictVals)] = uint32(len(arena))

	zonePreds := []collections.ColumnZonePredicate{
		{Column: "flag", Op: collections.ColumnZoneOpEq, IntVal: 1},
	}
	batch := &collections.ProjectedColumnBatch{
		Rows:               4,
		ZonePredicates:     zonePreds,
		AlwaysTrueZoneMask: 1 << 0,
		Columns: []collections.ProjectedColumnSlice{
			{
				Name:   "flag",
				Kind:   collections.ProjectedColumnInt64,
				Int64s: nil, // omitted by FilterOnlyColumns because zone-proven always true
			},
			{
				Name:         "URL",
				Kind:         collections.ProjectedColumnString,
				DictArena:    arena,
				DictOffsets:  offs,
				DictCodesU32: []uint32{0, 1, 2, 1},
			},
		},
	}
	preds := []columnarFastPred{
		{slotIdx: 0, kind: colPredIntEq, intVal: 1},
		{slotIdx: 1, kind: colPredDictLike, likeFast: likeFastContains, likeNeedle: []byte("needle")},
	}
	bindColumnarFastPredsToZone(preds, []string{"flag", "URL"}, zonePreds)

	// Force LUT sub-budget exhaustion on the URL dict predicate.
	var lutMem atomic.Int64
	var partLUTs columnarPartLUTCache
	partLUTs.setMemoryBudget(&lutMem, 1) // 1 byte < dictLen(3)
	if _, _, _, _, ok := partLUTs.evalActiveLUTs(batch, preds, NullSemanticsSQL); ok {
		t.Fatalf("expected evalActiveLUTs to reject under tiny LUT sub-budget")
	}
	if err := partLUTs.takeBudgetErr(); !errors.Is(err, ErrMemoryLimitExceeded) {
		t.Fatalf("expected ErrMemoryLimitExceeded from takeBudgetErr, got %v", err)
	}

	got, ok, err := evalColumnarFastFilterMaskNoLUT(context.Background(), batch, preds, nil, NullSemanticsSQL)
	if err != nil {
		t.Fatalf("unexpected error from evalColumnarFastFilterMaskNoLUT: %v", err)
	}
	if !ok {
		t.Fatalf("expected evalColumnarFastFilterMaskNoLUT to succeed")
	}
	want := []int{1, 3}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("matched rows = %v, want %v", got, want)
	}

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, err := evalColumnarFastFilterMaskNoLUT(canceledCtx, batch, preds, nil, NullSemanticsSQL); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled from evalColumnarFastFilterMaskNoLUT, got %v", err)
	}
}

func TestPreFilterReclaimLUTShrinkRespectsMaxMemAndGranuleFallbackCachesPerPart(t *testing.T) {
	t.Run("reclaim_shrink_never_exceeds_maxMem", func(t *testing.T) {
		var curMem atomic.Int64
		pf := &columnarPreFilterSpec{
			workers: make([]columnarPreFilterWorkerState, 1),
			curMem:  &curMem,
			maxMem:  100, // old buffer=80, active len=32 => 80+32=112 > 100, must skip shrink
		}
		ws := &pf.workers[0]
		big := make([]uint8, 32, 80)
		ws.lutBufs = [][]uint8{big}
		ws.luts = [][]uint8{big}
		ws.lutBufAcc = []int64{80}
		curMem.Store(80)

		if reclaimed := pf.reclaimWorkerLUTBufs(ws, 1); reclaimed {
			t.Fatalf("expected shrink skipped when reserving replacement would exceed maxMem (curMem=%d)", curMem.Load())
		}
		if curMem.Load() != 80 || ws.lutBufAcc[0] != 80 {
			t.Fatalf("unexpected accounting after skipped shrink: curMem=%d acc=%d", curMem.Load(), ws.lutBufAcc[0])
		}

		// With headroom >= 32 (maxMem=128), shrink succeeds and refunds oldAcc cleanly.
		pf.maxMem = 128
		if reclaimed := pf.reclaimWorkerLUTBufs(ws, 1); !reclaimed {
			t.Fatalf("expected shrink to succeed when replacement fits in headroom")
		}
		if got := curMem.Load(); got != ws.lutBufAcc[0] || got >= 80 {
			t.Fatalf("unexpected accounting after shrink: curMem=%d acc=%d", got, ws.lutBufAcc[0])
		}
	})

	t.Run("granule_fallback_avoids_rebuilding_partial_luts_and_keeps_scan_limit", func(t *testing.T) {
		makeDictCol := func(name string, n int) collections.ProjectedColumnSlice {
			var arena []byte
			offs := make([]uint32, n+1)
			for i := 0; i < n; i++ {
				offs[i] = uint32(len(arena))
				arena = append(arena, fmt.Sprintf("v-%04d", i)...)
			}
			offs[n] = uint32(len(arena))
			return collections.ProjectedColumnSlice{
				Name:         name,
				Kind:         collections.ProjectedColumnString,
				DictArena:    arena,
				DictOffsets:  offs,
				DictCodesU32: []uint32{0, 1},
			}
		}
		preds := []columnarFastPred{
			{slotIdx: 0, kind: colPredDictLike, likeFast: likeFastContains, likeNeedle: []byte("v-000")},
			{slotIdx: 1, kind: colPredDictLike, likeFast: likeFastContains, likeNeedle: []byte("v-000")},
		}
		pf := &columnarPreFilterSpec{
			preCols:   []string{"c0", "c1"},
			prePreds:  preds,
			fullPreds: preds,
			semantics: NullSemanticsSQL,
			workers:   make([]columnarPreFilterWorkerState, 1),
		}
		var curMem atomic.Int64
		// Budget allows c0 (16 bytes) but rejects c1 (128 bytes).
		pf.setMemoryBudget(&curMem, 48)
		pf.setFailOpenOnBudget(true)
		defer pf.release()

		var scanCount atomic.Int64
		fn := pf.makePreFilterGranuleFn(context.Background(), &scanCount, 5, nil)

		batch := &collections.ProjectedColumnBatch{
			Rows:       2,
			PartIdx:    0,
			Generation: 7,
			PartID:     42,
			Columns: []collections.ProjectedColumnSlice{
				makeDictCol("c0", 16),
				makeDictCol("c1", 128),
			},
		}

		// Granule 1: c1 exceeds budget -> fail open, release partial c0 LUT, cache part fallback.
		keep, err := fn(0, batch)
		if err != nil || !keep {
			t.Fatalf("granule 1: keep=%v err=%v, want (true, nil)", keep, err)
		}
		if curMem.Load() != 0 {
			t.Fatalf("expected partial LUT bytes refunded on budget fallback, got curMem=%d", curMem.Load())
		}
		if _, _, cached := pf.consumeCachedActiveLUTs(0, batch); cached {
			t.Fatalf("partial fallback LUTs must never be exposed via consumeCachedActiveLUTs")
		}

		// Granule 2 of same part: hits cached fallback without rebuilding c0 LUT.
		keep, err = fn(0, batch)
		if err != nil || !keep {
			t.Fatalf("granule 2: keep=%v err=%v, want (true, nil)", keep, err)
		}
		if curMem.Load() != 0 {
			t.Fatalf("granule 2 rebuilt LUTs instead of reusing part fallback, curMem=%d", curMem.Load())
		}
		if scanCount.Load() != 4 {
			t.Fatalf("scanCount=%d, want 4", scanCount.Load())
		}

		// Granule 3 exceeds maxScan=5 -> scan-limit accounting must still fire.
		if _, err := fn(0, batch); !errors.Is(err, ErrScanLimitExceeded) {
			t.Fatalf("granule 3: err=%v, want ErrScanLimitExceeded", err)
		}
	})

	t.Run("prefilter_retries_fresh_when_oversized_buffer_blocks_shrink", func(t *testing.T) {
		makeDictCol := func(name string, n int) collections.ProjectedColumnSlice {
			var arena []byte
			offs := make([]uint32, n+1)
			for i := 0; i < n; i++ {
				offs[i] = uint32(len(arena))
				arena = append(arena, fmt.Sprintf("v-%04d", i)...)
			}
			offs[n] = uint32(len(arena))
			return collections.ProjectedColumnSlice{
				Name:         name,
				Kind:         collections.ProjectedColumnString,
				DictArena:    arena,
				DictOffsets:  offs,
				DictCodesU32: []uint32{0, 1},
			}
		}
		preds := []columnarFastPred{
			{slotIdx: 0, kind: colPredDictLike, likeFast: likeFastContains, likeNeedle: []byte("v-000")},
			{slotIdx: 1, kind: colPredDictLike, likeFast: likeFastContains, likeNeedle: []byte("v-000")},
		}
		for _, mode := range []string{"whole_part", "granule"} {
			t.Run(mode, func(t *testing.T) {
				var curMem atomic.Int64
				pf := &columnarPreFilterSpec{
					preCols:   []string{"c0", "c1"},
					prePreds:  preds,
					fullPreds: preds,
					semantics: NullSemanticsSQL,
					workers:   make([]columnarPreFilterWorkerState, 1),
				}
				// Cap 100 bytes: seed slot 0 with an 80-byte reused buffer so shrinking to 32 bytes
				// requires 80+32=112 > 100 headroom, and a second 64-byte LUT cannot fit without
				// discarding old buffers and retrying fresh (32 + 64 = 96 <= 100).
				pf.setMemoryBudget(&curMem, 100)
				pf.setFailOpenOnBudget(false)
				defer pf.release()

				ws := &pf.workers[0]
				big := make([]uint8, 80)
				ws.lutBufs = [][]uint8{big, nil}
				ws.lutBufAcc = []int64{int64(cap(big)), 0}
				curMem.Store(int64(cap(big)))

				batch := &collections.ProjectedColumnBatch{
					Rows:       2,
					PartIdx:    1,
					Generation: 9,
					PartID:     99,
					Columns: []collections.ProjectedColumnSlice{
						makeDictCol("c0", 32),
						makeDictCol("c1", 64),
					},
				}

				var keep bool
				var err error
				if mode == "whole_part" {
					fn := pf.makePreFilterFn(context.Background(), nil, 0, nil)
					keep, err = fn(0, batch, nil)
				} else {
					fn := pf.makePreFilterGranuleFn(context.Background(), nil, 0, nil)
					keep, err = fn(0, batch)
				}
				if err != nil || !keep {
					t.Fatalf("%s: expected fresh retry to succeed under 100B cap, got keep=%v err=%v curMem=%d", mode, keep, err, curMem.Load())
				}
				if curMem.Load() <= 0 || curMem.Load() > 100 {
					t.Fatalf("%s: curMem=%d out of (0, 100]", mode, curMem.Load())
				}
			})
		}
	})

	t.Run("whole_part_prefilter_fail_open_releases_partial_luts", func(t *testing.T) {
		makeDictCol := func(name string, n int) collections.ProjectedColumnSlice {
			var arena []byte
			offs := make([]uint32, n+1)
			for i := 0; i < n; i++ {
				offs[i] = uint32(len(arena))
				arena = append(arena, fmt.Sprintf("v-%04d", i)...)
			}
			offs[n] = uint32(len(arena))
			return collections.ProjectedColumnSlice{
				Name:         name,
				Kind:         collections.ProjectedColumnString,
				DictArena:    arena,
				DictOffsets:  offs,
				DictCodesU32: []uint32{0, 1},
			}
		}
		preds := []columnarFastPred{
			{slotIdx: 0, kind: colPredDictLike, likeFast: likeFastContains, likeNeedle: []byte("v-000")},
			{slotIdx: 1, kind: colPredDictLike, likeFast: likeFastContains, likeNeedle: []byte("v-000")},
		}
		var curMem atomic.Int64
		pf := &columnarPreFilterSpec{
			preCols:   []string{"c0", "c1"},
			prePreds:  preds,
			fullPreds: preds,
			semantics: NullSemanticsSQL,
			workers:   make([]columnarPreFilterWorkerState, 1),
		}
		// 60 + 60 = 120 > 100: c0 allocates 60B then c1 fails; fail-open must release c0.
		pf.setMemoryBudget(&curMem, 100)
		pf.setFailOpenOnBudget(true)
		defer pf.release()

		fn := pf.makePreFilterFn(context.Background(), nil, 0, nil)
		batch := &collections.ProjectedColumnBatch{
			Rows:       2,
			PartIdx:    0,
			Generation: 5,
			PartID:     11,
			Columns: []collections.ProjectedColumnSlice{
				makeDictCol("c0", 60),
				makeDictCol("c1", 60),
			},
		}
		keepGranules := []bool{false, false}
		keep, err := fn(0, batch, keepGranules)
		if err != nil || !keep || !keepGranules[0] || !keepGranules[1] {
			t.Fatalf("whole-part fail-open: keep=%v keepGranules=%v err=%v", keep, keepGranules, err)
		}
		if curMem.Load() != 0 {
			t.Fatalf("whole-part fail-open leaked partial LUT bytes: curMem=%d want 0", curMem.Load())
		}
	})

	t.Run("part_lut_cache_avoids_rebuilding_non_fitting_set_allows_subsets_and_recovers_after_transient_contention", func(t *testing.T) {
		makeDictCol := func(name string, n int) collections.ProjectedColumnSlice {
			var arena []byte
			offs := make([]uint32, n+1)
			for i := 0; i < n; i++ {
				offs[i] = uint32(len(arena))
				arena = append(arena, fmt.Sprintf("v-%04d", i)...)
			}
			offs[n] = uint32(len(arena))
			return collections.ProjectedColumnSlice{
				Name:         name,
				Kind:         collections.ProjectedColumnString,
				DictArena:    arena,
				DictOffsets:  offs,
				DictCodesU32: []uint32{0, 1},
			}
		}
		zonePreds := []collections.ColumnZonePredicate{
			{Column: "c0", Op: collections.ColumnZoneOpEq, IsString: true, StrVal: "v-0000"},
			{Column: "c1", Op: collections.ColumnZoneOpEq, IsString: true, StrVal: "v-0000"},
		}
		preds := []columnarFastPred{
			{slotIdx: 0, kind: colPredDictEq, strVal: []byte("v-0000")},
			{slotIdx: 1, kind: colPredDictEq, strVal: []byte("v-0000")},
		}
		bindColumnarFastPredsToZone(preds, []string{"c0", "c1"}, zonePreds)
		if preds[0].zonePredIdx <= 0 || preds[1].zonePredIdx <= 0 {
			t.Fatalf("expected zonePredIdx bound for both preds, got %d %d", preds[0].zonePredIdx, preds[1].zonePredIdx)
		}

		// 1. Non-fitting active set {c0(60), c1(60)} (120B > 100B cap):
		// must fail fast without building partial LUTs, yet allow subset {0} (60B <= 100B) when c1 is always-true,
		// and preserve cached subset {0} when a later block needs {0,1} again.
		var curMem atomic.Int64
		var cache columnarPartLUTCache
		cache.setMemoryBudget(&curMem, 100)
		cache.setFailOpenOnBudget(true)
		defer cache.release()

		bothActive := &collections.ProjectedColumnBatch{
			Rows:       2,
			PartIdx:    0,
			Generation: 12,
			PartID:     34,
			Columns: []collections.ProjectedColumnSlice{
				makeDictCol("c0", 60),
				makeDictCol("c1", 60),
			},
		}
		if _, _, _, _, ok := cache.evalActiveLUTs(bothActive, preds, NullSemanticsSQL); ok {
			t.Fatalf("expected both-active block (120B) to exceed 100B cap")
		}
		if err := cache.takeBudgetErr(); !errors.Is(err, ErrMemoryLimitExceeded) {
			t.Fatalf("expected ErrMemoryLimitExceeded, got %v", err)
		}
		if curMem.Load() != 0 {
			t.Fatalf("partial LUT allocated on non-fitting evalActiveLUTs: curMem=%d", curMem.Load())
		}

		// Block with c1 always-true only needs c0 (60B <= 100B): must succeed!
		onlyC0Active := *bothActive
		onlyC0Active.AlwaysTrueZoneMask = 1 << 1
		luts, order, allTrue, impossible, ok := cache.evalActiveLUTs(&onlyC0Active, preds, NullSemanticsSQL)
		if !ok || allTrue || impossible || len(order) != 1 || order[0] != 0 || len(luts[0]) != 60 {
			t.Fatalf("subset block failed: ok=%v allTrue=%v impossible=%v order=%v", ok, allTrue, impossible, order)
		}
		c0Acc := curMem.Load()
		if c0Acc != 60 {
			t.Fatalf("unexpected curMem for c0 subset: %d want 60", c0Acc)
		}

		// Subsequent both-active block skips immediately without evicting cached c0 LUT.
		if _, _, _, _, ok := cache.evalActiveLUTs(bothActive, preds, NullSemanticsSQL); ok {
			t.Fatalf("expected repeated both-active block to skip under 100B cap")
		}
		if err := cache.takeBudgetErr(); !errors.Is(err, ErrMemoryLimitExceeded) {
			t.Fatalf("expected ErrMemoryLimitExceeded on repeated both-active block, got %v", err)
		}
		if curMem.Load() != c0Acc || !cache.valid || len(cache.luts[0]) != 60 {
			t.Fatalf("skipping non-fitting block corrupted cached subset LUT: curMem=%d want %d valid=%v", curMem.Load(), c0Acc, cache.valid)
		}

		// 2. Transient contention from another worker must NOT permanently blacklist {c0(32), c1(32)} under 100B cap.
		var sharedMem atomic.Int64
		sharedMem.Store(50) // peer worker temporarily holds 50B
		var transientCache columnarPartLUTCache
		transientCache.setMemoryBudget(&sharedMem, 100)
		defer transientCache.release()

		fittingBatch := &collections.ProjectedColumnBatch{
			Rows:       2,
			PartIdx:    1,
			Generation: 12,
			PartID:     35,
			Columns: []collections.ProjectedColumnSlice{
				makeDictCol("c0", 32),
				makeDictCol("c1", 32),
			},
		}
		if _, _, _, _, ok := transientCache.evalActiveLUTs(fittingBatch, preds, NullSemanticsSQL); ok {
			t.Fatalf("expected transient contention to reject fitting batch while peer holds 50B")
		}
		if err := transientCache.takeBudgetErr(); !errors.Is(err, ErrMemoryLimitExceeded) {
			t.Fatalf("expected ErrMemoryLimitExceeded under transient contention, got %v", err)
		}
		if sharedMem.Load() != 50 {
			t.Fatalf("transient contention leaked partial LUT bytes: sharedMem=%d want 50", sharedMem.Load())
		}
		if transientCache.hasNoFitMask(1, 12, 35, 0b11) {
			t.Fatalf("transient contention must NOT record permanent noFitMask for fitting predicates")
		}

		// Peer releases its 50B -> next block on the SAME part must succeed with LUTs!
		sharedMem.Add(-50)
		luts2, order2, allTrue2, impossible2, ok2 := transientCache.evalActiveLUTs(fittingBatch, preds, NullSemanticsSQL)
		if !ok2 || allTrue2 || impossible2 || len(order2) != 2 || len(luts2[0]) != 32 || len(luts2[1]) != 32 {
			t.Fatalf("expected recovery after transient contention cleared: ok=%v allTrue=%v impossible=%v order=%v", ok2, allTrue2, impossible2, order2)
		}

		// 3. Non-fail-open callers must preserve ordered zero-hit pruning when the
		// first predicate fits and matches 0 entries, even if combined LUT sizes > cap.
		var strictMem atomic.Int64
		var strictCache columnarPartLUTCache
		strictCache.setMemoryBudget(&strictMem, 100)
		defer strictCache.release()
		zeroHitPreds := []columnarFastPred{
			{slotIdx: 0, kind: colPredDictEq, strVal: []byte("no-such-value")},
			{slotIdx: 1, kind: colPredDictEq, strVal: []byte("v-0000")},
		}
		_, _, _, impossibleZero, okZero := strictCache.evalActiveLUTs(bothActive, zeroHitPreds, NullSemanticsSQL)
		if !okZero || !impossibleZero {
			t.Fatalf("expected non-fail-open zero-hit first predicate to prune as impossible, got ok=%v impossible=%v err=%v", okZero, impossibleZero, strictCache.takeBudgetErr())
		}

		// 4. Failing open on a NEW part must release prior-part retained LUT buffers
		// so peer workers regain shared budget headroom immediately.
		nextPartTooBig := &collections.ProjectedColumnBatch{
			Rows:       2,
			PartIdx:    2,
			Generation: 13,
			PartID:     99,
			Columns: []collections.ProjectedColumnSlice{
				makeDictCol("c0", 60),
				makeDictCol("c1", 60),
			},
		}
		if _, _, _, _, ok := cache.evalActiveLUTs(nextPartTooBig, preds, NullSemanticsSQL); ok {
			t.Fatalf("expected new part (120B > 100B) to fail open")
		}
		if err := cache.takeBudgetErr(); !errors.Is(err, ErrMemoryLimitExceeded) {
			t.Fatalf("expected ErrMemoryLimitExceeded on oversized new part, got %v", err)
		}
		if curMem.Load() != 0 {
			t.Fatalf("expected prior-part LUT buffers released on new-part budget fail-open, got curMem=%d", curMem.Load())
		}

		// 5. Same for makePreFilterGranuleFn: failing open on a new oversized part
		// releases prior-part LUT buffers immediately.
		var pfMem atomic.Int64
		pf := &columnarPreFilterSpec{
			preCols:   []string{"c0", "c1"},
			prePreds:  preds,
			fullPreds: preds,
			semantics: NullSemanticsSQL,
			workers:   make([]columnarPreFilterWorkerState, 1),
		}
		pf.setMemoryBudget(&pfMem, 100)
		pf.setFailOpenOnBudget(true)
		defer pf.release()
		granuleFn := pf.makePreFilterGranuleFn(context.Background(), nil, 0, nil)
		if keep, err := granuleFn(0, &onlyC0Active); err != nil || !keep {
			t.Fatalf("granuleFn(onlyC0Active): keep=%v err=%v", keep, err)
		}
		if pfMem.Load() != 60 {
			t.Fatalf("expected pfMem=60 after caching part 1 subset, got %d", pfMem.Load())
		}
		if keep, err := granuleFn(0, nextPartTooBig); err != nil || !keep {
			t.Fatalf("granuleFn(nextPartTooBig): keep=%v err=%v", keep, err)
		}
		if pfMem.Load() != 0 {
			t.Fatalf("expected makePreFilterGranuleFn to release prior-part LUT buffers on new-part fail-open, got pfMem=%d", pfMem.Load())
		}
	})
}

func TestColumnarFastFilterMaskNoLUTChunked_BoundsSelectionMemoryAndMatchesFull(t *testing.T) {
	// Verify radixSelChunkCap bounds per-worker selection memory well below
	// MaxMemoryBytes even for a 32,768-row batch across multiple workers.
	const maxMem = 64 << 10
	const workers = 4
	chunkCap := radixSelChunkCap(maxMem, workers)
	if chunkCap < 16 || int64(chunkCap)*int64(unsafe.Sizeof(int(0)))*workers > maxMem/2 {
		t.Fatalf("radixSelChunkCap(%d, %d) = %d exceeds bounded selection budget", maxMem, workers, chunkCap)
	}
	if uncapped := radixSelChunkCap(0, workers); uncapped != 0 {
		t.Fatalf("radixSelChunkCap(0, %d) = %d, want 0", workers, uncapped)
	}

	const nRows = 32768
	var arena []byte
	offs := make([]uint32, 5)
	entries := []string{"miss", "match-a", "match-b", "match-c"}
	for i, s := range entries {
		offs[i] = uint32(len(arena))
		arena = append(arena, s...)
	}
	offs[len(entries)] = uint32(len(arena))
	codes := make([]uint32, nRows)
	for i := 0; i < nRows; i++ {
		if i%5 == 0 {
			codes[i] = 0
		} else {
			codes[i] = uint32(1 + (i % 3))
		}
	}
	batch := &collections.ProjectedColumnBatch{
		Rows: nRows,
		Columns: []collections.ProjectedColumnSlice{
			{
				Name:         "URL",
				Kind:         collections.ProjectedColumnString,
				DictArena:    arena,
				DictOffsets:  offs,
				DictCodesU32: codes,
			},
		},
	}
	preds := []columnarFastPred{
		{slotIdx: 0, kind: colPredDictLike, likeFast: likeFastContains, likeNeedle: []byte("match-")},
	}

	want, ok, err := evalColumnarFastFilterMaskNoLUT(context.Background(), batch, preds, nil, NullSemanticsSQL)
	if err != nil || !ok {
		t.Fatalf("evalColumnarFastFilterMaskNoLUT: ok=%v err=%v", ok, err)
	}

	buf := make([]int, 0, chunkCap)
	var got []int
	chunkCount := 0
	ok, err = evalColumnarFastFilterMaskNoLUTChunked(context.Background(), batch, preds, buf, chunkCap, NullSemanticsSQL, func(chunk []int) error {
		chunkCount++
		if len(chunk) == 0 || len(chunk) > chunkCap {
			t.Fatalf("chunk %d len=%d outside (0, %d]", chunkCount, len(chunk), chunkCap)
		}
		if cap(chunk) > chunkCap {
			t.Fatalf("chunk %d cap=%d exceeded chunkCap=%d", chunkCount, cap(chunk), chunkCap)
		}
		got = append(got, chunk...)
		return nil
	})
	if err != nil || !ok {
		t.Fatalf("evalColumnarFastFilterMaskNoLUTChunked: ok=%v err=%v", ok, err)
	}
	if chunkCount < 2 {
		t.Fatalf("expected multiple chunks for %d matches with chunkCap=%d, got %d", len(want), chunkCap, chunkCount)
	}
	if len(got) != len(want) {
		t.Fatalf("chunked len=%d, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("row[%d] = %d, want %d", i, got[i], want[i])
		}
	}

	// Verify all-zone-proven-true (len(active)==0) also chunks without growing cap.
	zoneBatch := &collections.ProjectedColumnBatch{
		Rows:               2048,
		AlwaysTrueZoneMask: 1,
		Columns: []collections.ProjectedColumnSlice{
			{Name: "flag", Kind: collections.ProjectedColumnInt64},
		},
	}
	zonePreds := []columnarFastPred{
		{slotIdx: 0, kind: colPredIntEq, intVal: 1, zonePredIdx: 1},
	}
	zoneSeen := 0
	ok, err = evalColumnarFastFilterMaskNoLUTChunked(context.Background(), zoneBatch, zonePreds, buf, chunkCap, NullSemanticsSQL, func(chunk []int) error {
		if len(chunk) == 0 || len(chunk) > chunkCap || cap(chunk) > chunkCap {
			t.Fatalf("zone chunk len=%d cap=%d exceeded chunkCap=%d", len(chunk), cap(chunk), chunkCap)
		}
		zoneSeen += len(chunk)
		return nil
	})
	if err != nil || !ok || zoneSeen != 2048 {
		t.Fatalf("zone chunked: ok=%v err=%v seen=%d, want 2048", ok, err, zoneSeen)
	}
}

func TestRadixGroupBy_ReusesFetchedPreFilterLUTsWhenCombinedLUTExceedsBudget(t *testing.T) {
	// Two individual LUTs (2 * 16 = 32B) fit inside a 40B shared LUT budget,
	// while a 3rd combined LUT (+16B = 48B) exceeds it. Verify that once
	// consumeCachedActiveLUTs invalidates the part-level cache entry, the
	// already-fetched LUTs still evaluate matching rows cleanly.
	var arena []byte
	const dictLen = 16
	offs := make([]uint32, dictLen+1)
	for i := 0; i < dictLen; i++ {
		offs[i] = uint32(len(arena))
		if i%2 == 0 {
			arena = append(arena, fmt.Sprintf("alpha-beta-%02d", i)...)
		} else {
			arena = append(arena, fmt.Sprintf("alpha-only-%02d", i)...)
		}
	}
	offs[dictLen] = uint32(len(arena))

	batch := &collections.ProjectedColumnBatch{
		Rows:       6,
		PartIdx:    0,
		Generation: 3,
		PartID:     99,
		Columns: []collections.ProjectedColumnSlice{
			{
				Name:         "URL",
				Kind:         collections.ProjectedColumnString,
				DictArena:    arena,
				DictOffsets:  offs,
				DictCodesU32: []uint32{0, 1, 2, 3, 4, 5},
			},
		},
	}
	preds := []columnarFastPred{
		{slotIdx: 0, kind: colPredDictLike, likeFast: likeFastContains, likeNeedle: []byte("alpha")},
		{slotIdx: 0, kind: colPredDictLike, likeFast: likeFastContains, likeNeedle: []byte("beta")},
	}

	var sharedLUTMem atomic.Int64
	const sharedCap = 40 // fits 2*16B=32B, rejects 3rd 16B combined LUT (48B > 40B)
	pf := &columnarPreFilterSpec{
		preCols:   []string{"URL"},
		prePreds:  preds,
		fullPreds: preds,
		semantics: NullSemanticsSQL,
		workers:   make([]columnarPreFilterWorkerState, 1),
	}
	pf.setMemoryBudget(&sharedLUTMem, sharedCap)
	pf.setFailOpenOnBudget(true)
	defer pf.release()

	var partLUTs columnarPartLUTCache
	partLUTs.setMemoryBudget(&sharedLUTMem, sharedCap)
	defer partLUTs.release()

	preFn := pf.makePreFilterFn(context.Background(), nil, 0, nil)
	if keep, err := preFn(0, batch, nil); err != nil || !keep {
		t.Fatalf("preFn: keep=%v err=%v", keep, err)
	}
	fetchedLUTs, fetchedOrder, cached := pf.consumeCachedActiveLUTs(0, batch)
	if !cached || len(fetchedOrder) != 2 {
		t.Fatalf("expected 2 cached active LUTs, cached=%v order=%v", cached, fetchedOrder)
	}
	// Part-level consume invalidated the cache entry.
	if _, _, cachedAgain := pf.consumeCachedActiveLUTs(0, batch); cachedAgain {
		t.Fatalf("expected second consumeCachedActiveLUTs on same part to return false")
	}
	// Allocating the combined LUT hits the shared 40B budget.
	if _, err := partLUTs.ensureLUTBuf(len(preds), dictLen); !errors.Is(err, ErrMemoryLimitExceeded) {
		t.Fatalf("expected combined LUT allocation to hit ErrMemoryLimitExceeded, got %v", err)
	}
	// Passing the already-fetched LUTs directly to evalColumnarDictFilterMaskWithLUTs
	// evaluates all matching rows accurately without rebuilding LUTs.
	got := evalColumnarDictFilterMaskWithLUTs(batch, preds, fetchedLUTs, fetchedOrder, nil)
	want := []int{0, 2, 4}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] || got[2] != want[2] {
		t.Fatalf("evalColumnarDictFilterMaskWithLUTs = %v, want %v", got, want)
	}

	// Verify chunked LUT evaluator produces identical rows and never exceeds chunkCap.
	chunkBuf := make([]int, 0, 2)
	var chunkedGot []int
	if err := evalColumnarDictFilterMaskWithLUTsChunked(context.Background(), batch, preds, fetchedLUTs, fetchedOrder, chunkBuf, 2, NullSemanticsSQL, func(ch []int) error {
		if len(ch) == 0 || len(ch) > 2 || cap(ch) > 2 {
			t.Fatalf("chunked LUT chunk len=%d cap=%d exceeded cap=2", len(ch), cap(ch))
		}
		chunkedGot = append(chunkedGot, ch...)
		return nil
	}); err != nil {
		t.Fatalf("evalColumnarDictFilterMaskWithLUTsChunked: %v", err)
	}
	if len(chunkedGot) != len(want) || chunkedGot[0] != want[0] || chunkedGot[1] != want[1] || chunkedGot[2] != want[2] {
		t.Fatalf("evalColumnarDictFilterMaskWithLUTsChunked = %v, want %v", chunkedGot, want)
	}
}

func TestColumnarDictFilterMaskWithLUTsChunked_LargeBatchVisibilityAndZoneMask(t *testing.T) {
	const nRows = 16384
	const chunkCap = 128

	var arena []byte
	offs := make([]uint32, 4)
	for i, s := range []string{"drop", "keep-a", "keep-b"} {
		offs[i] = uint32(len(arena))
		arena = append(arena, s...)
	}
	offs[3] = uint32(len(arena))

	codes := make([]uint32, nRows)
	ints := make([]int64, nRows)
	vis := make([]bool, nRows)
	for r := 0; r < nRows; r++ {
		vis[r] = r%3 != 0
		ints[r] = int64(r % 10) // matches first pred 100% if >= 0
		if r%5 == 0 {
			codes[r] = 1
		} else if r%7 == 0 {
			codes[r] = 2
		} else {
			codes[r] = 0
		}
	}
	batch := &collections.ProjectedColumnBatch{
		Rows:               nRows,
		Visible:            vis,
		AlwaysTrueZoneMask: 1, // zonePredIdx=1 is proven always true
		Columns: []collections.ProjectedColumnSlice{
			{Name: "flag", Kind: collections.ProjectedColumnInt64}, // omitted by zone
			{Name: "k", Kind: collections.ProjectedColumnInt64, Int64s: ints},
			{Name: "URL", Kind: collections.ProjectedColumnString, DictArena: arena, DictOffsets: offs, DictCodesU32: codes},
		},
	}
	preds := []columnarFastPred{
		{slotIdx: 0, kind: colPredIntEq, intVal: 1, zonePredIdx: 1},
		{slotIdx: 1, kind: colPredIntGte, intVal: 0}, // matches 100% of rows
		{slotIdx: 2, kind: colPredDictLike, likeFast: likeFastContains, likeNeedle: []byte("keep-")},
	}
	luts := [][]uint8{nil, nil, {0, 1, 1}}
	order := []int{0, 1, 2}

	want := evalColumnarDictFilterMaskWithLUTs(batch, preds, luts, order, nil)
	buf := make([]int, 0, chunkCap)
	var got []int
	chunks := 0
	if err := evalColumnarDictFilterMaskWithLUTsChunked(context.Background(), batch, preds, luts, order, buf, chunkCap, NullSemanticsSQL, func(ch []int) error {
		chunks++
		if len(ch) == 0 || len(ch) > chunkCap || cap(ch) > chunkCap {
			t.Fatalf("chunk %d len=%d cap=%d exceeded %d", chunks, len(ch), cap(ch), chunkCap)
		}
		got = append(got, ch...)
		return nil
	}); err != nil {
		t.Fatalf("evalColumnarDictFilterMaskWithLUTsChunked: %v", err)
	}
	if chunks < 2 {
		t.Fatalf("expected multiple chunks, got %d", chunks)
	}
	if len(got) != len(want) {
		t.Fatalf("got len=%d want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("row[%d] = %d want %d", i, got[i], want[i])
		}
	}

	// Verify emitVisibleRowChunks honors visibility mask and chunkCap.
	var visGot []int
	if err := emitVisibleRowChunks(context.Background(), batch, buf, chunkCap, func(ch []int) error {
		if len(ch) == 0 || len(ch) > chunkCap || cap(ch) > chunkCap {
			t.Fatalf("emitVisibleRowChunks len=%d cap=%d exceeded %d", len(ch), cap(ch), chunkCap)
		}
		visGot = append(visGot, ch...)
		return nil
	}); err != nil {
		t.Fatalf("emitVisibleRowChunks: %v", err)
	}
	wantVis := fillAllVisibleRowIndices(batch, nil)
	if len(visGot) != len(wantVis) {
		t.Fatalf("emitVisibleRowChunks len=%d want %d", len(visGot), len(wantVis))
	}
}

func TestRadixChunkedDictPreAgg_BatchLevelDedupAndParity(t *testing.T) {
	ctx := context.Background()
	const nRows = 2048
	const chunkCap = 32 // 64 chunks across the batch
	const dictLen = 5

	var arena []byte
	offs := make([]uint32, dictLen+1)
	for i := 0; i < dictLen; i++ {
		offs[i] = uint32(len(arena))
		arena = append(arena, fmt.Sprintf("key-%d", i)...)
	}
	offs[dictLen] = uint32(len(arena))

	codes := make([]uint32, nRows)
	valid := make([]bool, nRows)
	vals := make([]int64, nRows)
	wantCounts := make(map[string]int64, dictLen+1)
	wantSums := make(map[string]int64, dictLen+1)
	for r := 0; r < nRows; r++ {
		vals[r] = int64((r % 11) + 1)
		if r%17 == 0 {
			valid[r] = false
			codes[r] = 0
			wantCounts["<NULL>"]++
			wantSums["<NULL>"] += vals[r]
		} else {
			valid[r] = true
			c := uint32(r % dictLen)
			codes[r] = c
			k := fmt.Sprintf("key-%d", c)
			wantCounts[k]++
			wantSums[k] += vals[r]
		}
	}

	batch := &collections.ProjectedColumnBatch{
		Rows: nRows,
		Columns: []collections.ProjectedColumnSlice{
			{
				Name:         "k",
				Kind:         collections.ProjectedColumnString,
				DictArena:    arena,
				DictOffsets:  offs,
				DictCodesU32: codes,
				Valid:        valid,
			},
			{
				Name:   "v",
				Kind:   collections.ProjectedColumnInt64,
				Int64s: vals,
			},
		},
	}

	runChunked := func(t *testing.T, plan *radixGroupByPlan, budget int64, wantKind radixChunkedDictPreAggKind) int64 {
		t.Helper()
		const numParts = 8
		shift := uint(64 - 3)
		store := newRadixSpillStore(numParts, 64<<20, t.TempDir())
		defer store.Close()
		st := acquireRadixPhase1Staging(numParts, 4096)
		ws := &radixPhase1Worker{
			staging: st,
			bufs:    st.bufs,
			counts:  st.counts,
		}
		defer ws.release()
		cp := &CompiledPlan{opts: QueryOptions{NullSemantics: NullSemanticsSQL}}

		acc := initRadixChunkedDictPreAgg(plan, batch, ws, budget)
		if acc.kind != wantKind {
			t.Fatalf("initRadixChunkedDictPreAgg kind=%v, want %v", acc.kind, wantKind)
		}
		for start := 0; start < nRows; start += chunkCap {
			end := min(start+chunkCap, nRows)
			ch := make([]int, end-start)
			for i := range ch {
				ch[i] = start + i
			}
			if err := acc.consumeChunk(ctx, ch, NullSemanticsSQL); err != nil {
				t.Fatalf("consumeChunk [%d:%d]: %v", start, end, err)
			}
		}
		if err := acc.flush(ctx, cp, store, shift, numParts); err != nil {
			t.Fatalf("flush: %v", err)
		}
		if err := ws.flushAll(store); err != nil {
			t.Fatalf("flushAll: %v", err)
		}
		var totalRecs int64
		for p := 0; p < numParts; p++ {
			totalRecs += store.PartitionRowCount(p)
		}
		return totalRecs
	}

	t.Run("count_star_sparse", func(t *testing.T) {
		plan := &radixGroupByPlan{
			shape:         radixShapeString,
			strKeySlot:    0,
			countStarOnly: true,
			dictPreAggStr: true,
			fixedBytes:    20,
		}
		gotRecs := runChunked(t, plan, 1<<20, radixChunkedDictCountSparse)
		if gotRecs != dictLen+1 {
			t.Fatalf("sparse COUNT(*) emitted %d Phase-1 records across %d chunks, want %d (one per batch key + NULL)", gotRecs, nRows/chunkCap, dictLen+1)
		}
	})

	t.Run("count_star_dense", func(t *testing.T) {
		plan := &radixGroupByPlan{
			shape:         radixShapeString,
			strKeySlot:    0,
			countStarOnly: true,
			dictPreAggStr: true,
			fixedBytes:    20,
		}
		// dictLen*8 = 40 <= budget < dictLen*16 = 80 forces dense batch accumulation.
		gotRecs := runChunked(t, plan, int64(dictLen)*8, radixChunkedDictCountDense)
		if gotRecs != dictLen+1 {
			t.Fatalf("dense COUNT(*) emitted %d Phase-1 records across %d chunks, want %d (one per batch key + NULL)", gotRecs, nRows/chunkCap, dictLen+1)
		}
	})

	t.Run("general_aggs", func(t *testing.T) {
		plan := &radixGroupByPlan{
			shape:             radixShapeString,
			strKeySlot:        0,
			dictPreAggStrAggs: true,
			aggs: []radixAggSpec{
				{op: AggCountStar, colSlot: -1, inputIdx: -1, wireBytes: 8},
				{op: AggSum, colSlot: 1, inputIdx: 0, wireBytes: 16},
			},
			aggInputs:  []radixAggInput{{colSlot: 1}},
			fixedBytes: 12 + 8 + 16,
		}
		gotRecs := runChunked(t, plan, 1<<20, radixChunkedDictAggs)
		if gotRecs != dictLen+1 {
			t.Fatalf("general aggs emitted %d Phase-1 records across %d chunks, want %d (one per batch key + NULL)", gotRecs, nRows/chunkCap, dictLen+1)
		}
	})

	t.Run("distinct_no_agg", func(t *testing.T) {
		plan := &radixGroupByPlan{
			shape:              radixShapeString,
			strKeySlot:         0,
			dictPreAggStrNoAgg: true,
			fixedBytes:         12,
		}
		gotRecs := runChunked(t, plan, 1<<20, radixChunkedDictDistinct)
		if gotRecs != dictLen+1 {
			t.Fatalf("DISTINCT emitted %d Phase-1 records across %d chunks, want %d (one per batch key + NULL)", gotRecs, nRows/chunkCap, dictLen+1)
		}
	})

	// End-to-end columnar parity check: tight MaxMemoryBytes (forcing chunked
	// selection with repeated dictionary keys across chunks) matches unbounded execution.
	t.Run("e2e_chunked_dict_groupby_parity", func(t *testing.T) {
		d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer func() {
			_ = d.Close()
			cleanup()
		}()
		mgr := collections.NewCollectionManager(d)
		defer func() { _ = mgr.Close() }()

		var colOpts collections.CollectionOptions
		if err := json.Unmarshal([]byte(`{
			"document_format": "json",
			"primary_layout": "row",
			"column_sidecars": {
				"profile_support": "benchmark-relaxed",
				"columns": [
					{"name": "grp", "path": "grp", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"},
					{"name": "flag", "path": "flag", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
					{"name": "val", "path": "val", "value_type": "int64", "nullable": true, "owner": "typed_column_part"}
				]
			}
		}`), &colOpts); err != nil {
			t.Fatalf("unmarshal colOpts: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "chunk_dict_parity",
			Options: colOpts,
		}); err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("chunk_dict_parity")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		const total = 4096
		ids := make([][]byte, total)
		docs := make([][]byte, total)
		for i := 0; i < total; i++ {
			ids[i] = []byte(fmt.Sprintf("r-%05d", i))
			docs[i] = []byte(fmt.Sprintf(`{"grp":"grp-%02d","flag":%d,"val":%d}`, i%12, i%4, (i%7)+1))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch: %v", err)
		}

		for _, tc := range []struct {
			name string
			aggs []AggSpec
		}{
			{name: "count_star", aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}}},
			{name: "sum_and_count", aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}, {Name: "sum_v", Op: AggSum, Expr: Field("val")}}},
			{name: "distinct", aggs: nil},
		} {
			t.Run(tc.name, func(t *testing.T) {
				qPlan := QueryPlan{
					CollectionName: "chunk_dict_parity",
					Filter:         Neq(Field("flag"), Lit(Int64Value(0))),
					GroupBy: &GroupBySpec{
						Keys: []NamedExpr{{Name: "grp", Expr: Field("grp")}},
						Aggs: tc.aggs,
					},
					OrderBy: []OrderBySpec{{Field: "grp"}},
				}
				// Compare against an independent non-radix execution baseline
				// (forceDisable=true) rather than default MaxMemoryBytes=0,
				// which still selects the 64 MiB chunked radix path.
				radixTestHooks.Store(&radixSpillTestHooks{forceDisable: true})
				cpRef, err := Compile(col, mgr, qPlan, QueryOptions{NullSemantics: NullSemanticsSQL})
				if err != nil {
					radixTestHooks.Store(nil)
					t.Fatalf("Compile reference: %v", err)
				}
				resRef, err := cpRef.Execute(ctx)
				radixTestHooks.Store(nil)
				if err != nil {
					t.Fatalf("Execute reference: %v", err)
				}

				var tel radixExecTelemetry
				var chunkCount atomic.Int64
				radixTestHooks.Store(&radixSpillTestHooks{
					onComplete:       func(s radixExecTelemetry) { tel = s },
					onSelectionChunk: func() { chunkCount.Add(1) },
				})
				defer radixTestHooks.Store(nil)

				cpTight, err := Compile(col, mgr, qPlan, QueryOptions{
					NullSemantics:  NullSemanticsSQL,
					MaxMemoryBytes: 64 << 10,
					Workers:        2,
				})
				if err != nil {
					t.Fatalf("Compile tight: %v", err)
				}
				resTight, err := cpTight.Execute(ctx)
				if err != nil {
					t.Fatalf("Execute tight: %v", err)
				}
				if !tel.usedRadix {
					t.Fatalf("expected radix executor path for %s", tc.name)
				}
				if chunkCount.Load() < 2 {
					t.Fatalf("expected tight-budget radix run to emit >= 2 selection chunks for %s, got %d", tc.name, chunkCount.Load())
				}
				if len(resTight.Rows) != len(resRef.Rows) {
					t.Fatalf("row count tight=%d ref=%d", len(resTight.Rows), len(resRef.Rows))
				}
				for ri := range resRef.Rows {
					for ci := range resRef.Rows[ri].Values {
						gotV := resTight.Rows[ri].Values[ci]
						wantV := resRef.Rows[ri].Values[ci]
						if gotV.IsNullOrMissing() != wantV.IsNullOrMissing() {
							t.Fatalf("row %d col %d NULL mismatch: tight=%v ref=%v", ri, ci, gotV, wantV)
						}
						if !gotV.IsNullOrMissing() {
							if cmp, ok := CompareValues(gotV, wantV, NullSemanticsSQL); !ok || cmp != 0 {
								t.Fatalf("row %d col %d mismatch: tight=%v ref=%v", ri, ci, gotV, wantV)
							}
						}
					}
				}
			})
		}
	})
}

func TestRadixChunkedComputedKeyLUTsBuiltOncePerBatchAndFallback(t *testing.T) {
	ctx := context.Background()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() {
		_ = d.Close()
		cleanup()
	}()
	mgr := collections.NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()

	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "row",
		"column_sidecars": {
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "ts", "path": "ts", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"},
				{"name": "flag", "path": "flag", "value_type": "int64", "nullable": true, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "chunk_computed_lut",
		Options: colOpts,
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("chunk_computed_lut")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	const total = 4096
	ids := make([][]byte, total)
	docs := make([][]byte, total)
	for i := 0; i < total; i++ {
		ids[i] = []byte(fmt.Sprintf("ts-%05d", i))
		docs[i] = []byte(fmt.Sprintf(`{"ts":"2026-01-%02d %02d:00:00","flag":%d}`, (i%3)+1, i%24, i%4))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	qPlan := QueryPlan{
		CollectionName: "chunk_computed_lut",
		Filter:         Neq(Field("flag"), Lit(Int64Value(0))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "yr", Expr: Call("EXTRACT", Lit(StringValue("hour")), Field("ts"))},
			},
			Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
		},
		OrderBy: []OrderBySpec{{Field: "yr"}},
	}
	cpUnbounded, err := Compile(col, mgr, qPlan, QueryOptions{NullSemantics: NullSemanticsSQL})
	if err != nil {
		t.Fatalf("Compile unbounded: %v", err)
	}
	resUnbounded, err := cpUnbounded.Execute(ctx)
	if err != nil {
		t.Fatalf("Execute unbounded: %v", err)
	}

	var lutBuilds atomic.Int64
	var tel radixExecTelemetry
	radixTestHooks.Store(&radixSpillTestHooks{
		onComputedLUTBuild: func() { lutBuilds.Add(1) },
		onComplete:         func(s radixExecTelemetry) { tel = s },
	})
	defer radixTestHooks.Store(nil)

	// Tight memory forces selChunkCap=512 (6 nonempty chunks across 3072 matched
	// rows in a single 4096-row batch).
	cpTight, err := Compile(col, mgr, qPlan, QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		MaxMemoryBytes: 64 << 10,
		Workers:        2,
	})
	if err != nil {
		t.Fatalf("Compile tight: %v", err)
	}
	resTight, err := cpTight.Execute(ctx)
	if err != nil {
		t.Fatalf("Execute tight: %v", err)
	}
	if !tel.usedRadix {
		t.Fatalf("expected radix executor path")
	}
	if len(resTight.Rows) != len(resUnbounded.Rows) {
		t.Fatalf("row count tight=%d unbounded=%d", len(resTight.Rows), len(resUnbounded.Rows))
	}
	for ri := range resUnbounded.Rows {
		for ci := range resUnbounded.Rows[ri].Values {
			gotV := resTight.Rows[ri].Values[ci]
			wantV := resUnbounded.Rows[ri].Values[ci]
			if gotV.IsNullOrMissing() != wantV.IsNullOrMissing() {
				t.Fatalf("row %d col %d NULL mismatch: tight=%v unbounded=%v", ri, ci, gotV, wantV)
			}
			if !gotV.IsNullOrMissing() {
				if cmp, ok := CompareValues(gotV, wantV, NullSemanticsSQL); !ok || cmp != 0 {
					t.Fatalf("row %d col %d mismatch: tight=%v unbounded=%v", ri, ci, gotV, wantV)
				}
			}
		}
	}
	// A single 4096-row columnar batch split into 6 selection chunks must build
	// the computed-key dict LUT once per batch (1), not once per chunk (6).
	if builds := lutBuilds.Load(); builds != 1 {
		t.Fatalf("computed LUT builds = %d, want 1 (once per batch, not once per chunk)", builds)
	}

	// Verify DATE_TRUNC fallback is preserved when an unparseable timestamp enters
	// prepareRadixBatchComputedLUTs.
	badBatch := &collections.ProjectedColumnBatch{
		Rows: 4,
		Columns: []collections.ProjectedColumnSlice{
			{
				Kind:      collections.ProjectedColumnString,
				Dict:      []string{"not-a-timestamp"},
				DictCodes: []int64{0, 0, 0, 0},
			},
		},
	}
	dtPlan := &radixGroupByPlan{
		shape:      radixShapeInt64,
		numIntKeys: 1,
		intKeys: [2]radixIntKeySource{
			{colSlot: 0, isDateTrunc: true, isStrDateTrunc: true, dateTruncUnit: dateUnitDay},
		},
	}
	w := &radixPhase1Worker{}
	if _, fbErr := prepareRadixBatchComputedLUTs(dtPlan, badBatch, w, true); !errors.Is(fbErr, errRadixFallback) {
		t.Fatalf("prepareRadixBatchComputedLUTs bad DATE_TRUNC err=%v, want errRadixFallback", fbErr)
	}
}

func TestRadixCombinedDictLUTFallbackEndToEnd(t *testing.T) {
	ctx := context.Background()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() {
		_ = d.Close()
		cleanup()
	}()
	mgr := collections.NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()

	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "row",
		"column_sidecars": {
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "grp", "path": "grp", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal colOpts: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "combined_lut_fb",
		Options: colOpts,
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("combined_lut_fb")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	// 3800 distinct dictionary entries across 4000 rows:
	// With MaxMemoryBytes=256KiB and Workers=1:
	//   perWorkerPreAggBudget = 32768B (3800*8=30400B <= 32768B -> fitsPreAgg=true)
	//   lutMemCap             = 32768B
	//   8 active dict preds   = 8*3800B = 30400B <= 32768B (individual LUTs fit!)
	//   9th combined LUT      = 9*3800B = 34200B >  32768B (exceeds lutMemCap -> fetched-LUT fallback!)
	const dictLen = 3800
	const total = 4000
	ids := make([][]byte, total)
	docs := make([][]byte, total)
	for i := 0; i < total; i++ {
		ids[i] = []byte(fmt.Sprintf("r-%05d", i))
		docs[i] = []byte(fmt.Sprintf(`{"grp":"g-%04d"}`, i%dictLen))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	var filterExpr *Expr
	for i := 0; i < 8; i++ {
		p := Neq(Field("grp"), Lit(StringValue(fmt.Sprintf("g-%04d", i))))
		if filterExpr == nil {
			filterExpr = p
		} else {
			filterExpr = And(filterExpr, p)
		}
	}
	qPlan := QueryPlan{
		CollectionName: "combined_lut_fb",
		Filter:         filterExpr,
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "grp", Expr: Field("grp")}},
			Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
		},
		OrderBy: []OrderBySpec{{Field: "grp"}},
		Limit:   50,
	}

	cpUnbounded, err := Compile(col, mgr, qPlan, QueryOptions{NullSemantics: NullSemanticsSQL})
	if err != nil {
		t.Fatalf("Compile unbounded: %v", err)
	}
	resUnbounded, err := cpUnbounded.Execute(ctx)
	if err != nil {
		t.Fatalf("Execute unbounded: %v", err)
	}

	var combinedFallbacks atomic.Int64
	var tel radixExecTelemetry
	radixTestHooks.Store(&radixSpillTestHooks{
		onCombinedLUTFallback: func() { combinedFallbacks.Add(1) },
		onComplete:            func(s radixExecTelemetry) { tel = s },
	})
	defer radixTestHooks.Store(nil)

	cpTight, err := Compile(col, mgr, qPlan, QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		MaxMemoryBytes: 256 << 10,
		Workers:        1,
	})
	if err != nil {
		t.Fatalf("Compile tight: %v", err)
	}
	resTight, err := cpTight.Execute(ctx)
	if err != nil {
		t.Fatalf("Execute tight: %v", err)
	}
	if !tel.usedRadix {
		t.Fatalf("expected radix executor path")
	}
	if combinedFallbacks.Load() == 0 {
		t.Fatalf("expected combined-LUT budget fallback to trigger inside execRadixGroupByPass")
	}
	if len(resTight.Rows) != len(resUnbounded.Rows) {
		t.Fatalf("row count tight=%d unbounded=%d", len(resTight.Rows), len(resUnbounded.Rows))
	}
	for ri := range resUnbounded.Rows {
		for ci := range resUnbounded.Rows[ri].Values {
			gotV := resTight.Rows[ri].Values[ci]
			wantV := resUnbounded.Rows[ri].Values[ci]
			if gotV.IsNullOrMissing() != wantV.IsNullOrMissing() {
				t.Fatalf("row %d col %d NULL mismatch: tight=%v unbounded=%v", ri, ci, gotV, wantV)
			}
			if !gotV.IsNullOrMissing() {
				if cmp, ok := CompareValues(gotV, wantV, NullSemanticsSQL); !ok || cmp != 0 {
					t.Fatalf("row %d col %d mismatch: tight=%v unbounded=%v", ri, ci, gotV, wantV)
				}
			}
		}
	}
}

func TestRadixChunkedCompositeDictPreAgg_PreservesDedupAndAvoidsFalseCutoff(t *testing.T) {
	ctx := context.Background()
	// 128 distinct composite keys repeated across 4 chunks of 128 rows each
	// (512 rows total): each chunk alone has 128/128 unique keys (>= 64, near-
	// unique chunk-locally!), which previously flushed 4x (512 Phase-1 records)
	// and tripped store.isPreAggDisabled() after 3 chunk flushes. Keeping the
	// bounded composite table across chunks of the same batch must emit exactly
	// 128 Phase-1 records and keep store.isPreAggDisabled() == false.
	const (
		distinctKeys = 128
		numChunks    = 4
		nRows        = distinctKeys * numChunks
	)
	var arena []byte
	offs := make([]uint32, distinctKeys+1)
	for i := 0; i < distinctKeys; i++ {
		offs[i] = uint32(len(arena))
		arena = append(arena, fmt.Sprintf("s-%03d", i)...)
	}
	offs[distinctKeys] = uint32(len(arena))

	k0s := make([]int64, nRows)
	k1s := make([]int64, nRows)
	codes := make([]uint32, nRows)
	for r := 0; r < nRows; r++ {
		key := r % distinctKeys
		k0s[r] = int64(key)
		k1s[r] = int64(key * 10)
		codes[r] = uint32(key)
	}

	batch := &collections.ProjectedColumnBatch{
		Rows: nRows,
		Columns: []collections.ProjectedColumnSlice{
			{Name: "k0", Kind: collections.ProjectedColumnInt64, Int64s: k0s},
			{Name: "k1", Kind: collections.ProjectedColumnInt64, Int64s: k1s},
			{Name: "s", Kind: collections.ProjectedColumnString, DictArena: arena, DictOffsets: offs, DictCodesU32: codes},
		},
	}

	for _, tc := range []struct {
		name string
		plan *radixGroupByPlan
	}{
		{
			name: "int64_dict",
			plan: &radixGroupByPlan{
				shape:               radixShapeInt64String,
				numIntKeys:          1,
				intKeys:             [2]radixIntKeySource{{colSlot: 0}},
				hasStrKey:           true,
				strKeySlot:          2,
				countStarOnly:       true,
				supportsLocalPreAgg: true,
				packHashMask:        true,
				preAggBit:           1 << 2,
				fixedBytes:          28,
				preAggFixedBytes:    36,
			},
		},
		{
			name: "int64_int64_dict",
			plan: &radixGroupByPlan{
				shape:               radixShapeInt64Int64String,
				numIntKeys:          2,
				intKeys:             [2]radixIntKeySource{{colSlot: 0}, {colSlot: 1}},
				hasStrKey:           true,
				strKeySlot:          2,
				countStarOnly:       true,
				supportsLocalPreAgg: true,
				packHashMask:        true,
				preAggBit:           1 << 3,
				fixedBytes:          36,
				preAggFixedBytes:    44,
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const numParts = 8
			shift := uint(64 - 3)
			store := newRadixSpillStore(numParts, 64<<20, t.TempDir())
			defer store.Close()
			st := acquireRadixPhase1Staging(numParts, 4096)
			ws := &radixPhase1Worker{
				staging: st,
				bufs:    st.bufs,
				counts:  st.counts,
			}
			defer ws.release()
			cp := &CompiledPlan{opts: QueryOptions{NullSemantics: NullSemanticsSQL}}
			prepared := radixBatchComputedLUTs{deferDictFlush: true}
			for chIdx := 0; chIdx < numChunks; chIdx++ {
				chunk := make([]int, distinctKeys)
				base := chIdx * distinctKeys
				for i := range chunk {
					chunk[i] = base + i
				}
				if err := cp.partitionBatchRadixWithLUTs(ctx, tc.plan, batch, ws, store, shift, numParts, false, 1<<20, true, chunk, nil, &prepared); err != nil {
					t.Fatalf("chunk %d: %v", chIdx, err)
				}
			}
			if err := ws.finishLocalPreAggDictBatch(ctx, &batch.Columns[tc.plan.strKeySlot], store, shift, 1<<20); err != nil {
				t.Fatalf("finishLocalPreAggDictBatch: %v", err)
			}
			if err := ws.flushAll(store); err != nil {
				t.Fatalf("flushAll: %v", err)
			}
			var totalRecs int64
			for p := 0; p < numParts; p++ {
				totalRecs += store.PartitionRowCount(p)
			}
			if totalRecs != distinctKeys {
				t.Fatalf("%s emitted %d Phase-1 records across %d chunks, want %d (deduplicated across chunks)", tc.name, totalRecs, numChunks, distinctKeys)
			}
			if store.isPreAggDisabled() {
				t.Fatalf("%s falsely tripped shared store.isPreAggDisabled() across chunked batch", tc.name)
			}
		})
	}

	// Verify prepareRadixBatchComputedLUTs caches extLUTHasNull accurately for
	// both non-null and nullable computed-key dictionaries.
	w := &radixPhase1Worker{}
	extPlan := &radixGroupByPlan{
		shape:      radixShapeInt64,
		numIntKeys: 1,
		intKeys: [2]radixIntKeySource{
			{colSlot: 0, isExtract: true, isStrExtract: true, extractField: extractFieldHour},
		},
	}
	nonNullBatch := &collections.ProjectedColumnBatch{
		Rows: 2,
		Columns: []collections.ProjectedColumnSlice{{
			Kind:      collections.ProjectedColumnString,
			Dict:      []string{"2026-01-01 01:00:00", "2026-01-01 02:00:00"},
			DictCodes: []int64{0, 1},
		}},
	}
	gotNoNull, err := prepareRadixBatchComputedLUTs(extPlan, nonNullBatch, w, true)
	if err != nil || !gotNoNull.hasExtLUT[0] || gotNoNull.extLUTHasNull[0] {
		t.Fatalf("non-null LUT got (%+v, %v), want hasExtLUT=true extLUTHasNull=false", gotNoNull, err)
	}
	nullBatch := &collections.ProjectedColumnBatch{
		Rows: 2,
		Columns: []collections.ProjectedColumnSlice{{
			Kind:      collections.ProjectedColumnString,
			Dict:      []string{"2026-01-01 01:00:00", "not-a-timestamp"},
			DictCodes: []int64{0, 1},
		}},
	}
	gotWithNull, err := prepareRadixBatchComputedLUTs(extPlan, nullBatch, w, true)
	if err != nil || !gotWithNull.hasExtLUT[0] || !gotWithNull.extLUTHasNull[0] {
		t.Fatalf("nullable LUT got (%+v, %v), want hasExtLUT=true extLUTHasNull=true", gotWithNull, err)
	}
}

func TestRadixGroupBy_FallibleMixedFilterPreservesEvalOrderAndZoneParity(t *testing.T) {
	ctx := context.Background()

	// Build a typed-column-part collection where:
	// - Row 0 has x = math.MaxInt64 (overflows x * x), tag = "skip"
	// - Row 1 has x = 5, tag = "keep"
	// - Row 2 has x = 7, tag = "keep"
	// Left-to-right WHERE (x * x > 0) AND tag = 'keep' MUST raise an overflow
	// error on Row 0 across BOTH radix GROUP BY and generic columnar GROUP BY
	// instead of letting pushed predicate tag = 'keep' silently hide the error.
	// Also test a zone-proven filter-only column (flag = 1 on all rows) with a
	// fallible residual after tag = 'keep' to verify short-circuiting and that
	// flag is NOT omitted from projection.
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("OpenBackendWithCachedLeafLog: %v", err)
	}
	defer func() { _ = cleanup() }()
	mgr := collections.NewCollectionManager(d)

	cols := []collections.ColumnStoreColumn{
		{Name: "grp", Path: "grp", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "x", Path: "x", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "flag", Path: "flag", ValueType: collections.ColumnStoreValueInt64, Owner: collections.TypedStorageOwnerColumnPart},
		{Name: "tag", Path: "tag", ValueType: collections.ColumnStoreValueString, Dictionary: true, Owner: collections.TypedStorageOwnerColumnPart},
	}
	colOpts, err := collections.NewColumnCollectionOptions(collections.EnginePresetConfig{
		DocumentFormat:      collections.DocumentFormatJSON,
		Columns:             cols,
		RetainedPayload:     collections.ColumnRetainedPayloadNonColumn,
		ProfileSupport:      collections.ColumnStoreProfileBenchmarkRelaxed,
		OmitPrimaryKeyIndex: true,
	})
	if err != nil {
		t.Fatalf("NewColumnCollectionOptions: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "fallible_mixed_col", Options: colOpts}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("fallible_mixed_col")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	docs := [][]byte{
		[]byte(`{"grp":1,"x":9223372036854775807,"flag":1,"tag":"skip"}`),
		[]byte(`{"grp":1,"x":5,"flag":1,"tag":"keep"}`),
		[]byte(`{"grp":2,"x":7,"flag":1,"tag":"keep"}`),
	}
	ids := [][]byte{[]byte("r0"), []byte("r1"), []byte("r2")}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	opts := QueryOptions{
		NullSemantics:            NullSemanticsSQL,
		Workers:                  2,
		OmitRowID:                true,
		SkipOrderByDocIDTieBreak: true,
	}

	// 1. Fallible residual BEFORE pushed predicate: x * x > 0 AND tag = 'keep'
	// must error identically on BOTH radix GROUP BY (single key) and generic
	// columnar GROUP BY (multi-key).
	mulXX := &Expr{Kind: ExprBinary, BinOp: OpMul, Left: Field("x"), Right: Field("x")}
	fallibleFirstFilter := And(Gt(mulXX, Lit(Int64Value(0))), Eq(Field("tag"), Lit(StringValue("keep"))))

	radixPlan := QueryPlan{
		Filter: fallibleFirstFilter,
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "grp", Expr: Field("grp")}},
			Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
		},
	}
	if _, _, err := w8bExec(ctx, col, mgr, radixPlan, opts); err == nil {
		t.Fatalf("expected overflow error from radix GROUP BY on (x * x > 0) AND tag = 'keep', got nil")
	}

	genericPlan := QueryPlan{
		Filter: fallibleFirstFilter,
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "grp", Expr: Field("grp")},
				{Name: "g2", Expr: Field("flag")},
				{Name: "g3", Expr: Field("x")},
			},
			Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
		},
	}
	if _, _, err := w8bExec(ctx, col, mgr, genericPlan, opts); err == nil {
		t.Fatalf("expected overflow error from generic columnar GROUP BY on (x * x > 0) AND tag = 'keep', got nil")
	}

	// 2. Short-circuit safety + zone-proven filter-only column parity:
	// tag = 'keep' AND flag = 1 AND (x * x > 0) skips Row 0 (tag='skip') before
	// evaluating x * x, AND flag = 1 (zone-proven true across all rows) must
	// still be projected and evaluate true for Rows 1 & 2 instead of reading NULL.
	shortCircuitFilter := And(
		And(Eq(Field("tag"), Lit(StringValue("keep"))), Eq(Field("flag"), Lit(Int64Value(1)))),
		Gt(mulXX, Lit(Int64Value(0))),
	)
	radixPlanOK := QueryPlan{
		Filter: shortCircuitFilter,
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "grp", Expr: Field("grp")}},
			Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
		},
		OrderBy: []OrderBySpec{{Field: "grp"}},
	}
	resRadix, _, err := w8bExec(ctx, col, mgr, radixPlanOK, opts)
	if err != nil {
		t.Fatalf("Execute radix shortCircuit: %v", err)
	}
	if len(resRadix.Rows) != 2 {
		t.Fatalf("radix shortCircuit rows = %d, want 2 (zone-proven flag=1 must not read as NULL)", len(resRadix.Rows))
	}

	genericPlanOK := QueryPlan{
		Filter: shortCircuitFilter,
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{
				{Name: "grp", Expr: Field("grp")},
				{Name: "flag", Expr: Field("flag")},
				{Name: "x", Expr: Field("x")},
			},
			Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
		},
	}
	resGeneric, _, err := w8bExec(ctx, col, mgr, genericPlanOK, opts)
	if err != nil {
		t.Fatalf("Execute generic shortCircuit: %v", err)
	}
	if len(resGeneric.Rows) != 2 {
		t.Fatalf("generic shortCircuit rows = %d, want 2", len(resGeneric.Rows))
	}
}

func TestRadixGroupBy_LeadingKeySampleRespectsSelChunkCap(t *testing.T) {
	ctx := context.Background()
	const (
		totalRows   = 4096
		selChunkCap = 256
		leadShift   = uint(62) // 4 buckets; limit=1 selects 25% of hash space
		leadLimit   = uint64(1)
	)
	// Find a deterministic int64 key that hashes into the leading-key sample,
	// and one that does not.
	var sampledKey, excludedKey int64
	foundSampled, foundExcluded := false, false
	for k := int64(1); !foundSampled || !foundExcluded; k++ {
		if fmix64(uint64(k))>>leadShift < leadLimit {
			if !foundSampled {
				sampledKey = k
				foundSampled = true
			}
		} else if !foundExcluded {
			excludedKey = k
			foundExcluded = true
		}
	}

	vals := make([]int64, totalRows)
	vis := make([]bool, totalRows)
	valid := make([]bool, totalRows)
	missing := make([]bool, totalRows)
	for i := 0; i < totalRows; i++ {
		vals[i] = sampledKey
		vis[i] = i%17 != 0
		valid[i] = i%29 != 0
		missing[i] = i%43 == 0
		if i%11 == 0 {
			vals[i] = excludedKey
		}
	}
	batch := &collections.ProjectedColumnBatch{
		Rows:    totalRows,
		Visible: vis,
		Columns: []collections.ProjectedColumnSlice{{
			Name:    "k",
			Kind:    collections.ProjectedColumnInt64,
			Int64s:  vals,
			Valid:   valid,
			Missing: missing,
		}},
	}

	want := filterRowsByLeadingKeySample(batch, 0, leadShift, leadLimit, false, nil, nil)
	if len(want) <= selChunkCap*4 {
		t.Fatalf("expected > %d sampled rows to exercise multi-chunk streaming, got %d", selChunkCap*4, len(want))
	}

	selBuf := make([]int, 0, selChunkCap)
	var got []int
	chunks := 0
	err := emitLeadingKeySampleRowChunks(ctx, batch, 0, leadShift, leadLimit, selBuf, selChunkCap, func(chunk []int) error {
		chunks++
		if len(chunk) == 0 || len(chunk) > selChunkCap {
			t.Fatalf("chunk len = %d, want in [1, %d]", len(chunk), selChunkCap)
		}
		if cap(chunk) > selChunkCap {
			t.Fatalf("chunk cap = %d exceeded selChunkCap = %d", cap(chunk), selChunkCap)
		}
		got = append(got, chunk...)
		return nil
	})
	if err != nil {
		t.Fatalf("emitLeadingKeySampleRowChunks: %v", err)
	}
	if chunks < 5 {
		t.Fatalf("expected >= 5 bounded chunks, got %d", chunks)
	}
	if len(got) != len(want) {
		t.Fatalf("got %d sampled rows, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("sampled row[%d] = %d, want %d", i, got[i], want[i])
		}
	}
}

func TestRadixChunkedDictCount_PromotesSparseToDensePreservingCountsAndNulls(t *testing.T) {
	const (
		dictLen = 64
		rows    = 128
	)
	dict := make([]string, dictLen)
	for i := range dict {
		dict[i] = fmt.Sprintf("k%02d", i)
	}
	codes := make([]uint32, rows)
	valid := make([]bool, rows)
	for i := 0; i < rows; i++ {
		if i%16 == 0 {
			valid[i] = false
			continue
		}
		valid[i] = true
		codes[i] = uint32(i % dictLen)
	}
	batch := &collections.ProjectedColumnBatch{
		Rows: rows,
		Columns: []collections.ProjectedColumnSlice{{
			Name:         "grp",
			Kind:         collections.ProjectedColumnString,
			Dict:         dict,
			DictCodesU32: codes,
			Valid:        valid,
		}},
	}
	plan := &radixGroupByPlan{
		shape:         radixShapeString,
		countStarOnly: true,
		dictPreAggStr: true,
		strKeySlot:    0,
	}
	st := acquireRadixPhase1Staging(8, 4096)
	w := &radixPhase1Worker{
		staging: st,
		bufs:    st.bufs,
		counts:  st.counts,
	}
	defer w.release()
	// Pre-fill stale non-zero counts from a previous generation so promotion
	// must zero stale entries while preserving current-generation counts.
	w.dictCounts = make([]int64, dictLen)
	for i := range w.dictCounts {
		w.dictCounts[i] = 999999
	}

	acc := initRadixChunkedDictPreAgg(plan, batch, w, 1<<20)
	if acc.kind != radixChunkedDictCountSparse {
		t.Fatalf("initial kind = %v, want sparse", acc.kind)
	}
	// First chunk (< dictLen/4 = 16): stays sparse, records both valid codes and NULLs.
	chunk1 := make([]int, 10)
	for i := range chunk1 {
		chunk1[i] = i
	}
	if err := acc.consumeChunk(context.Background(), chunk1, NullSemanticsSQL); err != nil {
		t.Fatalf("consumeChunk 1: %v", err)
	}
	if acc.kind != radixChunkedDictCountSparse {
		t.Fatalf("after chunk1 (10 < 16) kind = %v, want sparse", acc.kind)
	}
	// Second chunk pushes cumulative matched rows past dictLen/4 (10+12=22 >= 16),
	// triggering in-place promotion to dense.
	chunk2 := make([]int, 12)
	for i := range chunk2 {
		chunk2[i] = 10 + i
	}
	if err := acc.consumeChunk(context.Background(), chunk2, NullSemanticsSQL); err != nil {
		t.Fatalf("consumeChunk 2: %v", err)
	}
	if acc.kind != radixChunkedDictCountDense {
		t.Fatalf("after chunk2 (22 >= 16) kind = %v, want dense", acc.kind)
	}
	// Third chunk runs directly on dense accumulator.
	chunk3 := make([]int, rows-22)
	for i := range chunk3 {
		chunk3[i] = 22 + i
	}
	if err := acc.consumeChunk(context.Background(), chunk3, NullSemanticsSQL); err != nil {
		t.Fatalf("consumeChunk 3: %v", err)
	}

	var wantCounts [dictLen]int64
	var wantNulls int64
	for i := 0; i < rows; i++ {
		if !valid[i] {
			wantNulls++
		} else {
			wantCounts[codes[i]]++
		}
	}
	if acc.nullCnt != wantNulls {
		t.Fatalf("nullCnt = %d, want %d", acc.nullCnt, wantNulls)
	}
	for c := 0; c < dictLen; c++ {
		if w.dictCounts[c] != wantCounts[c] {
			t.Fatalf("dictCounts[%d] = %d, want %d", c, w.dictCounts[c], wantCounts[c])
		}
	}
}

func TestRadixChunkedRawI64Scatter_ReusesOpenCursorsAndCoalescesSparseLUTWindows(t *testing.T) {
	if !radixNativeLE {
		t.Skip("raw int64 fast scatter requires little-endian")
	}
	const (
		totalRows = 8192
		chunkCap  = 256
		numParts  = 4
		shift     = 62
	)
	keys := make([]int64, totalRows)
	flags := make([]int64, totalRows)
	for i := 0; i < totalRows; i++ {
		keys[i] = int64(100000 + i)
		if i%64 == 0 { // 128 surviving rows across 32 windows (< chunkCap)
			flags[i] = 1
		}
	}
	batch := &collections.ProjectedColumnBatch{
		Rows: totalRows,
		Columns: []collections.ProjectedColumnSlice{
			{Name: "k", Kind: collections.ProjectedColumnInt64, Int64s: keys},
			{Name: "flag", Kind: collections.ProjectedColumnInt64, Int64s: flags},
		},
	}
	preds := []columnarFastPred{{
		kind:    colPredIntEq,
		slotIdx: 1,
		intVal:  1,
	}}
	order := []int{0}

	// 1. Sparse selection coalesces across windows into a single flush (< chunkCap).
	flushCalls := 0
	var coalesced []int
	if err := evalColumnarDictFilterMaskWithLUTsChunked(
		context.Background(), batch, preds, nil, order,
		make([]int, 0, chunkCap), chunkCap, NullSemanticsSQL,
		func(chunk []int) error {
			flushCalls++
			coalesced = append(coalesced, chunk...)
			return nil
		},
	); err != nil {
		t.Fatalf("evalColumnarDictFilterMaskWithLUTsChunked: %v", err)
	}
	if flushCalls != 1 {
		t.Fatalf("sparse LUT windows emitted %d chunks for 128 surviving rows (chunkCap=%d), want 1", flushCalls, chunkCap)
	}
	if len(coalesced) != totalRows/64 {
		t.Fatalf("coalesced len = %d, want %d", len(coalesced), totalRows/64)
	}

	// 2. Reusing open rawI64Cursors across multiple chunks writes a single
	// 8-byte raw block header per partition instead of one header per chunk.
	store := newRadixSpillStore(numParts, 64<<20, t.TempDir())
	defer store.Close()
	st := acquireRadixPhase1Staging(numParts, 4096)
	w := &radixPhase1Worker{
		staging: st,
		bufs:    st.bufs,
		counts:  st.counts,
	}
	defer w.release()
	cursors := w.initRawI64Cursors(numParts)
	for i := 0; i < len(coalesced); i += 4 {
		end := min(i+4, len(coalesced))
		if err := w.scatterDenseInt64RawFilteredWithCursors(context.Background(), keys, coalesced[i:end], shift, numParts, store, cursors); err != nil {
			t.Fatalf("scatterDenseInt64RawFilteredWithCursors: %v", err)
		}
	}
	w.syncRawI64Cursors(cursors)
	var totalWritten int64
	for p := 0; p < numParts; p++ {
		cnt := w.counts[p]
		if cnt == 0 {
			continue
		}
		totalWritten += cnt
		// Exactly ONE 8-byte header + cnt*8 payload bytes when cursor stayed open.
		wantBytes := int(8 + cnt*8)
		if len(w.bufs[p]) != wantBytes {
			t.Fatalf("part %d len=%d bytes for %d keys, want %d (single raw block header)", p, len(w.bufs[p]), cnt, wantBytes)
		}
	}
	if totalWritten != int64(len(coalesced)) {
		t.Fatalf("totalWritten = %d, want %d", totalWritten, len(coalesced))
	}

	// 3. When adaptive local pre-aggregation resumes after lp.bypassLeft expires
	// on a later chunk, open rawI64Cursors must be synced & invalidated before
	// tryLocalPreAggBatch writes into w.bufs so no raw keys/headers are corrupted.
	store2 := newRadixSpillStore(numParts, 64<<20, t.TempDir())
	defer store2.Close()
	st2 := acquireRadixPhase1Staging(numParts, 4096)
	w2 := &radixPhase1Worker{
		staging: st2,
		bufs:    st2.bufs,
		counts:  st2.counts,
	}
	defer w2.release()
	plan := &radixGroupByPlan{
		shape:               radixShapeInt64,
		numIntKeys:          1,
		intKeys:             [2]radixIntKeySource{{colSlot: 0}},
		aggs:                []radixAggSpec{{op: AggCountStar}},
		countStarOnly:       true,
		packHashMask:        true,
		keyOffset:           8,
		fixedBytes:          16,
		preAggBit:           1 << 1,
		preAggFixedBytes:    24,
		supportsLocalPreAgg: true,
	}
	// Repeat keys so resumed local pre-aggregation actually aggregates & flushes.
	repKeys := make([]int64, 512)
	for i := range repKeys {
		repKeys[i] = int64(i % 8)
	}
	repBatch := &collections.ProjectedColumnBatch{
		Rows: len(repKeys),
		Columns: []collections.ProjectedColumnSlice{{
			Name:   "k",
			Kind:   collections.ProjectedColumnInt64,
			Int64s: repKeys,
		}},
	}
	w2.localPreAgg = &radixLocalPreAgg{
		plan:       plan,
		sem:        NullSemanticsSQL,
		isFlatI64:  plan.useFlatI64Table(),
		bypassLeft: 16,
		bypassStep: radixLocalPreAggBypassInit,
	}
	prepLUTs := radixBatchComputedLUTs{prepared: true, deferRawI64Sync: true}
	cp := &CompiledPlan{opts: QueryOptions{NullSemantics: NullSemanticsSQL}}
	chunkA := make([]int, 16)
	for i := range chunkA {
		chunkA[i] = i
	}
	chunkB := make([]int, len(repKeys)-16)
	for i := range chunkB {
		chunkB[i] = 16 + i
	}
	// Chunk A hits bypassLeft==16 -> opens rawI64Cursors (stays open).
	if err := cp.partitionBatchRadixWithLUTs(context.Background(), plan, repBatch, w2, store2, shift, numParts, false, 1<<20, true, chunkA, nil, &prepLUTs); err != nil {
		t.Fatalf("partitionBatch chunkA: %v", err)
	}
	if prepLUTs.rawI64Cursors == nil {
		t.Fatalf("expected rawI64Cursors to remain open after bypassed chunkA")
	}
	// Chunk B expires bypassLeft -> tryLocalPreAggBatch must sync & clear rawI64Cursors
	// before aggregating and flushing into w2.bufs.
	if err := cp.partitionBatchRadixWithLUTs(context.Background(), plan, repBatch, w2, store2, shift, numParts, false, 1<<20, true, chunkB, nil, &prepLUTs); err != nil {
		t.Fatalf("partitionBatch chunkB: %v", err)
	}
	if prepLUTs.rawI64Cursors != nil {
		t.Fatalf("expected rawI64Cursors to be synced and cleared when local pre-agg resumed")
	}
	if err := w2.flushLocalPreAggCrossPart(context.Background(), store2, shift); err != nil {
		t.Fatalf("flushLocalPreAggCrossPart: %v", err)
	}
	if err := w2.flushAll(store2); err != nil {
		t.Fatalf("flushAll: %v", err)
	}
	// Verify every key in repKeys was counted exactly once across all partitions.
	var totalCount int64
	for p := 0; p < numParts; p++ {
		if store2.PartitionRowCount(p) == 0 {
			continue
		}
		tbl, err := newRadixPartTable(plan, 0, 64, 0, NullSemanticsSQL, false)
		if err != nil {
			t.Fatalf("newRadixPartTable: %v", err)
		}
		var scratch []byte
		if err := store2.ForEachChunk(p, &scratch, func(ch []byte) error {
			return tbl.consumeChunk(context.Background(), ch)
		}); err != nil {
			t.Fatalf("consumeChunk part %d: %v", p, err)
		}
		if tbl.plan.useFlatI64Table() {
			for _, slot := range tbl.flatI64 {
				totalCount += int64(slot.count)
			}
			totalCount += int64(tbl.flatNullCount)
		} else {
			for _, c := range tbl.counts {
				totalCount += c
			}
		}
	}
	if totalCount != int64(len(repKeys)) {
		t.Fatalf("totalCount across partitions = %d, want %d (corrupted raw block / pre-agg flush)", totalCount, len(repKeys))
	}
}

func TestRadixSelectionBudget_ClampsWorkersAndAccountsZeroCopySlab(t *testing.T) {
	const intBytes = int64(unsafe.Sizeof(int(0)))

	// 64 workers with 4 KiB budget: total selection slice bytes MUST stay
	// <= maxMem/8 (512 B), never overridden by a 16-row floor (8 KiB).
	effW, capRows, selMem, err := planRadixSelectionBudget(4096, 64, true)
	if err != nil {
		t.Fatalf("planRadixSelectionBudget(4096, 64): %v", err)
	}
	if effW < 1 || effW > 64 || capRows < 1 {
		t.Fatalf("unexpected effW=%d capRows=%d", effW, capRows)
	}
	if selMem != int64(effW)*int64(capRows)*intBytes || selMem > 4096/8 {
		t.Fatalf("selMem=%d exceeds maxMem/8=%d (effW=%d capRows=%d)", selMem, 4096/8, effW, capRows)
	}

	// 64 workers with 256 B budget: maxMem/8=32 B fits at most 32/intBytes workers.
	if raw := radixSelChunkCap(256, 64); raw != -1 {
		t.Fatalf("radixSelChunkCap(256, 64) = %d, want -1", raw)
	}
	effW2, capRows2, selMem2, err := planRadixSelectionBudget(256, 64, true)
	if err != nil {
		t.Fatalf("planRadixSelectionBudget(256, 64): %v", err)
	}
	wantMaxW := int((256 / 8) / intBytes)
	if effW2 != wantMaxW || capRows2 != 1 || selMem2 != int64(wantMaxW)*intBytes {
		t.Fatalf("planRadixSelectionBudget(256, 64) = (effW=%d, cap=%d, mem=%d), want (%d, 1, %d)",
			effW2, capRows2, selMem2, wantMaxW, int64(wantMaxW)*intBytes)
	}

	// Budget too small for even 1 selection index returns ErrMemoryLimitExceeded
	// rather than falling back to 0 (unbounded).
	if _, _, _, err := planRadixSelectionBudget(intBytes*4, 4, true); !errors.Is(err, ErrMemoryLimitExceeded) {
		t.Fatalf("planRadixSelectionBudget(tiny) err = %v, want ErrMemoryLimitExceeded", err)
	}

	// Large 64 GiB budget must not overflow int on 32-bit platforms before clamping.
	if w64, c64, m64, err := planRadixSelectionBudget(int64(64)<<30, 1, true); err != nil || w64 != 1 || c64 != 4096 || m64 != 4096*intBytes {
		t.Fatalf("planRadixSelectionBudget(64GiB, 1, true) = (%d, %d, %d, %v), want (1, 4096, %d, nil)", w64, c64, m64, err, 4096*intBytes)
	}
	if c64 := radixSelChunkCap(int64(64)<<30, 1); c64 != 4096 {
		t.Fatalf("radixSelChunkCap(64GiB, 1) = %d, want 4096", c64)
	}

	// Unbounded or non-selection plans do not clamp workers or reserve selection bytes.
	if w0, c0, m0, err := planRadixSelectionBudget(0, 16, true); err != nil || w0 != 16 || c0 != 0 || m0 != 0 {
		t.Fatalf("planRadixSelectionBudget(0, 16, true) = (%d, %d, %d, %v), want (16, 0, 0, nil)", w0, c0, m0, err)
	}
	if w0, c0, m0, err := planRadixSelectionBudget(256, 16, false); err != nil || w0 != 16 || c0 != 0 || m0 != 0 {
		t.Fatalf("planRadixSelectionBudget(256, 16, false) = (%d, %d, %d, %v), want (16, 0, 0, nil)", w0, c0, m0, err)
	}
}

func TestRadixChunkedPair5Scatter_ReusesOpenCursorsAcrossChunks(t *testing.T) {
	if !radixNativeLE {
		t.Skip("little-endian dense pair5 fast path test")
	}
	const numParts = 16
	const shift = uint(60) // 64 - log2(16)
	const nRows = 128
	k0s := make([]int64, nRows)
	k1s := make([]int64, nRows)
	v0s := make([]int64, nRows)
	v1s := make([]int64, nRows)
	for i := 0; i < nRows; i++ {
		// Consecutive runs of 2 identical keys exercise RLE coalescing too.
		k0s[i] = int64(i / 2)
		k1s[i] = int64((i / 2) * 3)
		v0s[i] = int64(i + 1)
		v1s[i] = int64((i + 1) * 10)
	}
	batch := &collections.ProjectedColumnBatch{
		Rows: nRows,
		Columns: []collections.ProjectedColumnSlice{
			{Name: "k0", Kind: collections.ProjectedColumnInt64, Int64s: k0s},
			{Name: "k1", Kind: collections.ProjectedColumnInt64, Int64s: k1s},
			{Name: "v0", Kind: collections.ProjectedColumnInt64, Int64s: v0s},
			{Name: "v1", Kind: collections.ProjectedColumnInt64, Int64s: v1s},
		},
	}

	cp := &CompiledPlan{opts: QueryOptions{NullSemantics: NullSemanticsSQL}}

	for _, rle := range []bool{false, true} {
		name := "fixed5U64"
		if rle {
			name = "rle5U64"
		}
		t.Run(name, func(t *testing.T) {
			store := newRadixSpillStore(numParts, 64<<20, t.TempDir())
			defer store.Close()
			st := acquireRadixPhase1Staging(numParts, 4096)
			w := &radixPhase1Worker{staging: st, bufs: st.bufs, counts: st.counts}
			defer w.release()

			plan := &radixGroupByPlan{
				shape:         radixShapeInt64Pair,
				numIntKeys:    2,
				intKeys:       [2]radixIntKeySource{{colSlot: 0}, {colSlot: 1}},
				packHashMask:  true,
				keyOffset:     8,
				fixedBytes:    40,
				valInputCount: 2,
				aggInputs: []radixAggInput{
					{colSlot: 2, needVal: true, valPos: 0},
					{colSlot: 3, needVal: true, valPos: 1},
				},
				aggs: []radixAggSpec{
					{op: AggCountStar, inputIdx: -1, valPos: -1, wireBytes: 8},
					{op: AggSum, inputIdx: 0, valPos: 0, wireBytes: 24},
					{op: AggAvg, inputIdx: 1, valPos: 1, wireBytes: 24},
				},
				fastValPos: [4]int{-1, 0, 1, -1},
			}
			if rle {
				plan.aggFastKind = radixAggFastCountStar2IntSumAvg
				plan.preAggFixedBytes = 80
				plan.preAggBit = 1 << 5
				plan.supportsLocalPreAgg = true
			}
			prep := radixBatchComputedLUTs{prepared: true, deferRawI64Sync: true}
			var firstPtr uintptr
			for off := 0; off < nRows; off += 16 {
				chunk := make([]int, 16)
				for j := range chunk {
					chunk[j] = off + j
				}
				if err := cp.partitionBatchRadixWithLUTs(context.Background(), plan, batch, w, store, shift, numParts, false, 0, true, chunk, nil, &prep); err != nil {
					t.Fatalf("partitionBatch chunk %d: %v", off, err)
				}
				if rle {
					if prep.pair5VarCursors == nil {
						t.Fatalf("expected pair5VarCursors to remain open after chunk %d", off)
					}
					ptr := uintptr(unsafe.Pointer(unsafe.SliceData(prep.pair5VarCursors)))
					if firstPtr == 0 {
						firstPtr = ptr
					} else if ptr != firstPtr {
						t.Fatalf("pair5VarCursors re-initialized across chunks")
					}
				} else {
					if prep.pair5Cursors == nil {
						t.Fatalf("expected pair5Cursors to remain open after chunk %d", off)
					}
					ptr := uintptr(unsafe.Pointer(unsafe.SliceData(prep.pair5Cursors)))
					if firstPtr == 0 {
						firstPtr = ptr
					} else if ptr != firstPtr {
						t.Fatalf("pair5Cursors re-initialized across chunks")
					}
				}
			}
			prep.syncOpenScatterCursors(w)
			if prep.pair5Cursors != nil || prep.pair5VarCursors != nil {
				t.Fatalf("expected open pair cursors cleared after syncOpenScatterCursors")
			}
			if err := w.flushAll(store); err != nil {
				t.Fatalf("flushAll: %v", err)
			}
			var totalGroups int
			var totalCount, totalSum0, totalSum1 int64
			for p := 0; p < numParts; p++ {
				if store.PartitionRowCount(p) == 0 {
					continue
				}
				tbl, err := newRadixPartTable(plan, 0, 64, 0, NullSemanticsSQL, false)
				if err != nil {
					t.Fatalf("newRadixPartTable: %v", err)
				}
				var scratch []byte
				if err := store.ForEachChunk(p, &scratch, func(ch []byte) error {
					return tbl.consumeChunk(context.Background(), ch)
				}); err != nil {
					t.Fatalf("consumeChunk part %d: %v", p, err)
				}
				totalGroups += tbl.count
				for i := 0; i < tbl.count; i++ {
					totalCount += tbl.aggs[i*3+0].count
					totalSum0 += tbl.aggs[i*3+1].i64
					totalSum1 += tbl.aggs[i*3+2].i64
				}
			}
			wantSum0 := int64(nRows * (nRows + 1) / 2)
			if totalGroups != nRows/2 || totalCount != nRows || totalSum0 != wantSum0 || totalSum1 != wantSum0*10 {
				t.Fatalf("got (groups=%d, count=%d, sum0=%d, sum1=%d), want (%d, %d, %d, %d)",
					totalGroups, totalCount, totalSum0, totalSum1, nRows/2, nRows, wantSum0, wantSum0*10)
			}
		})
	}
}

func TestColumnarMixedFilter_InfallibleInListKeepsPruningAndGroupByLimitEarlyExitGuardsFallibleZonePruning(t *testing.T) {
	ctx := context.Background()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open: %v", err)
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
				{"name": "tag", "path": "tag", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
				{"name": "grp", "path": "grp", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "x", "path": "x", "value_type": "int64", "nullable": false, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "mixed_filter_guard", Options: colOpts}); err != nil {
		t.Fatalf("create: %v", err)
	}
	col, err := mgr.OpenCollection("mixed_filter_guard")
	if err != nil {
		t.Fatalf("open col: %v", err)
	}

	// Part 1: all rows have tag="skip", with an overflowing x=9223372036854775807
	// so any fallible arithmetic predicate (x * x > 0) MUST visit this part rather
	// than pruning it via tag="keep".
	var ids1, docs1 [][]byte
	for i := 0; i < 64; i++ {
		x := int64(i + 1)
		if i == 10 {
			x = int64(1<<63 - 1)
		}
		ids1 = append(ids1, []byte(fmt.Sprintf("p1-%03d", i)))
		docs1 = append(docs1, []byte(fmt.Sprintf(`{"tag":"skip","grp":%d,"x":%d}`, i%5, x)))
	}
	if _, err := col.InsertBatch(ids1, docs1); err != nil {
		t.Fatalf("InsertBatch part1: %v", err)
	}
	// Part 2: all rows have tag="keep" with small safe x values.
	var ids2, docs2 [][]byte
	for i := 0; i < 64; i++ {
		ids2 = append(ids2, []byte(fmt.Sprintf("p2-%03d", i)))
		docs2 = append(docs2, []byte(fmt.Sprintf(`{"tag":"keep","grp":%d,"x":%d}`, i%4, i%3)))
	}
	if _, err := col.InsertBatch(ids2, docs2); err != nil {
		t.Fatalf("InsertBatch part2: %v", err)
	}

	opts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2}

	// 1. Mixed filter with NULL-containing IN list (`tag = 'keep' AND x IN (1, NULL)`):
	// IN with direct column child is infallible, so zone pruning on `tag = 'keep'`
	// MUST remain active while preserving exact SQL result parity.
	inNullFilter := And(
		Eq(Field("tag"), Lit(StringValue("keep"))),
		In(Field("x"), Int64Value(1), NullValue()),
	)
	for _, tc := range []struct {
		name string
		plan QueryPlan
	}{
		{
			name: "row_scan",
			plan: QueryPlan{
				Filter:      inNullFilter,
				PostProject: []NamedExpr{{Name: "grp", Expr: Field("grp")}},
			},
		},
		{
			name: "groupby_count",
			plan: QueryPlan{
				Filter: inNullFilter,
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "grp", Expr: Field("grp")}},
					Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
				},
			},
		},
	} {
		t.Run("infallible_in_null_"+tc.name, func(t *testing.T) {
			cp, err := Compile(col, mgr, tc.plan, opts)
			if err != nil {
				t.Fatalf("Compile: %v", err)
			}
			res, err := cp.Execute(ctx)
			if err != nil {
				t.Fatalf("Execute: %v", err)
			}
			if res.Stats.PartsPruned == 0 {
				t.Fatalf("expected tag='keep' zone pruning to stay active with infallible IN (1, NULL) residual, got PartsPruned=0 (PartsTotal=%d)", res.Stats.PartsTotal)
			}
			if tc.name == "row_scan" {
				// Part 2 has 64 rows with x = i%3 -> 21 rows have x == 1.
				if len(res.Rows) != 21 {
					t.Fatalf("row_scan len=%d, want 21", len(res.Rows))
				}
			} else {
				var total int64
				for _, r := range res.Rows {
					total += r.Values[1].I64
				}
				if total != 21 {
					t.Fatalf("groupby_count total=%d, want 21", total)
				}
			}
		})
	}

	// 2. GROUP BY grp LIMIT 10 (no aggs -> early-exit path in exec_columnar_planner_fold.go)
	// with fallible `x * x > 0 AND tag = 'keep'`: zone pruning MUST be disabled so the
	// overflowing row in Part 1 (`tag = 'skip'`) still triggers an arithmetic overflow error.
	t.Run("groupby_limit_early_exit_fallible_zone_guard", func(t *testing.T) {
		falliblePlan := QueryPlan{
			Filter: And(
				Gt(Bin(OpMul, Field("x"), Field("x")), Lit(Int64Value(0))),
				Eq(Field("tag"), Lit(StringValue("keep"))),
			),
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{{Name: "grp", Expr: Field("grp")}},
			},
			Limit: 10,
		}
		cp, err := Compile(col, mgr, falliblePlan, opts)
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		if _, err := cp.Execute(ctx); err == nil {
			t.Fatalf("expected arithmetic overflow error from Part 1 row rather than zone-pruning Part 1 on GROUP BY LIMIT early-exit path")
		}
	})

	// 3. Zone-only pushdown (MatchArrayElem integer IN produces a zone predicate
	// without a compiled fastFilter predicate under SQL null semantics) combined
	// with an overflowing first conjunct `(x * x > 0) AND grp IN (999)`: zone
	// pruning MUST still be disabled across row scan and GROUP BY paths.
	t.Run("zone_only_pushdown_fallible_residual_guard", func(t *testing.T) {
		zoneOnlyIn := &Expr{
			Kind:           ExprInList,
			Child:          Field("grp"),
			List:           []Value{Int64Value(999)},
			MatchArrayElem: true,
		}
		fallibleZoneOnly := And(
			Gt(Bin(OpMul, Field("x"), Field("x")), Lit(Int64Value(0))),
			zoneOnlyIn,
		)
		for _, tc := range []struct {
			name string
			plan QueryPlan
		}{
			{
				name: "row_scan",
				plan: QueryPlan{
					Filter:      fallibleZoneOnly,
					PostProject: []NamedExpr{{Name: "grp", Expr: Field("grp")}},
				},
			},
			{
				name: "groupby",
				plan: QueryPlan{
					Filter: fallibleZoneOnly,
					GroupBy: &GroupBySpec{
						Keys: []NamedExpr{{Name: "grp", Expr: Field("grp")}},
						Aggs: []AggSpec{{Name: "c", Op: AggCountStar}},
					},
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				cp, err := Compile(col, mgr, tc.plan, opts)
				if err != nil {
					t.Fatalf("Compile: %v", err)
				}
				if _, err := cp.Execute(ctx); err == nil {
					t.Fatalf("%s: expected arithmetic overflow error rather than zone-pruning Part 1 via zone-only MatchArrayElem IN", tc.name)
				}
			})
		}
	})
}

func TestResolveSameColDictFilter_DoesNotRetainBorrowedPreFilterLUT(t *testing.T) {
	// Build a single-predicate PREWHERE spec with a cached LUT for part 1 and
	// verify resolveSameColDictFilter uses it for the current callback without
	// retaining the borrowed slice in cache.sameColLUT across parts.
	dictVals := []string{"hit-a", "miss-b", "hit-c", "miss-d"}
	var arena []byte
	offs := make([]uint32, len(dictVals)+1)
	for i, s := range dictVals {
		offs[i] = uint32(len(arena))
		arena = append(arena, s...)
	}
	offs[len(dictVals)] = uint32(len(arena))
	keyCol := collections.ProjectedColumnSlice{
		Name:         "k",
		Kind:         collections.ProjectedColumnString,
		DictArena:    arena,
		DictOffsets:  offs,
		DictCodesU32: []uint32{0, 1, 2, 3},
	}
	batch := &collections.ProjectedColumnBatch{
		Rows:       4,
		Generation: 1,
		PartID:     1,
		PartIdx:    0,
		Columns:    []collections.ProjectedColumnSlice{keyCol},
	}
	preds := []columnarFastPred{
		{slotIdx: 0, kind: colPredDictLike, likeFast: likeFastPrefix, likeNeedle: []byte("hit-")},
	}
	borrowedLUT := []uint8{1, 0, 1, 0}
	preFilter := &columnarPreFilterSpec{
		fullPreds: preds,
		semantics: NullSemanticsSQL,
		workers: []columnarPreFilterWorkerState{
			{
				valid:       true,
				granuleMode: true,
				gen:         1,
				partID:      1,
				partIdx:     0,
				luts:        [][]uint8{borrowedLUT},
				lutHits:     []int{2},
				order:       []int{0},
			},
		},
	}
	var cache sameColDictFilterCache
	var sc1, sc2 []uint8
	mode, _, hits, lut, err := resolveSameColDictFilter(&cache, preFilter, 0, batch, &keyCol, preds, NullSemanticsSQL, &sc1, &sc2)
	if err != nil {
		t.Fatalf("resolveSameColDictFilter: %v", err)
	}
	if mode != dictFilterLUTMode || hits != 2 || len(lut) != 4 {
		t.Fatalf("got (mode=%v, hits=%d, len=%d), want (dictFilterLUTMode, 2, 4)", mode, hits, len(lut))
	}
	if &lut[0] != &borrowedLUT[0] {
		t.Fatalf("expected resolveSameColDictFilter to borrow PREWHERE LUT for current callback")
	}
	if cache.valid || cache.sameColLUT != nil {
		t.Fatalf("resolveSameColDictFilter retained borrowed PREWHERE LUT in cache (valid=%v, sameColLUT=%v)", cache.valid, cache.sameColLUT)
	}

	// Simulate PREWHERE releasing/reusing borrowedLUT on a subsequent budget retry:
	// the next callback must rebuild into its own scratch rather than reading stale memory.
	copy(borrowedLUT, []uint8{0, 0, 0, 0})
	preFilter.workers[0].valid = false
	mode2, _, hits2, lut2, err := resolveSameColDictFilter(&cache, preFilter, 0, batch, &keyCol, preds, NullSemanticsSQL, &sc1, &sc2)
	if err != nil {
		t.Fatalf("resolveSameColDictFilter(retry): %v", err)
	}
	if mode2 != dictFilterLUTMode || hits2 != 2 || len(lut2) != 4 || lut2[0] != 1 || lut2[1] != 0 || lut2[2] != 1 || lut2[3] != 0 {
		t.Fatalf("retry got (mode=%v, hits=%d, lut=%v), want (dictFilterLUTMode, 2, [1 0 1 0])", mode2, hits2, lut2)
	}
}

func TestColumnarMixedFilter_UnaryNegPreservesPruningAndLateMatTopNPreservesOrder(t *testing.T) {
	ctx := context.Background()
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() {
		_ = d.Close()
		cleanup()
	}()
	mgr := collections.NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()

	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "column_shredded",
		"column_store": {
			"enabled": true,
			"retained_payload": "non-column",
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "tag", "path": "tag", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
				{"name": "x", "path": "x", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "ord", "path": "ord", "value_type": "int64", "nullable": false, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "neg_latemat_guard",
		Options: colOpts,
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("neg_latemat_guard")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	// Part 1: tag='skip' with x=MaxInt64 (overflows on x*x, infallible on -x).
	var ids1, docs1 [][]byte
	for i := 0; i < 64; i++ {
		ids1 = append(ids1, []byte(fmt.Sprintf("p1_%03d", i)))
		docs1 = append(docs1, []byte(fmt.Sprintf(`{"tag":"skip","x":%d,"ord":%d,"payload":"p1-%d"}`, int64(1<<63-1), i, i)))
	}
	if _, err := col.InsertBatch(ids1, docs1); err != nil {
		t.Fatalf("InsertBatch p1: %v", err)
	}

	// Part 2: tag='keep' with small positive/negative x.
	var ids2, docs2 [][]byte
	for i := 0; i < 64; i++ {
		xv := int64(10)
		if i%2 == 1 {
			xv = -5
		}
		ids2 = append(ids2, []byte(fmt.Sprintf("p2_%03d", i)))
		docs2 = append(docs2, []byte(fmt.Sprintf(`{"tag":"keep","x":%d,"ord":%d,"payload":"p2-%d"}`, xv, 100+i, i)))
	}
	if _, err := col.InsertBatch(ids2, docs2); err != nil {
		t.Fatalf("InsertBatch p2: %v", err)
	}

	opts := QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 2}

	// 1. Infallible unary negation (`tag = 'keep' AND -x < 0`) must keep
	//    part-level zone pruning active (PartsPruned > 0) and return exact rows.
	t.Run("unary_neg_preserves_part_pruning", func(t *testing.T) {
		negX := &Expr{Kind: ExprUnary, UnOp: OpNeg, Child: Field("x")}
		plan := QueryPlan{
			Filter: And(
				Eq(Field("tag"), Lit(StringValue("keep"))),
				Lt(negX, Lit(Int64Value(0))),
			),
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{{Name: "tag", Expr: Field("tag")}},
				Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
			},
		}
		cp, err := Compile(col, mgr, plan, opts)
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		res, err := cp.Execute(ctx)
		if err != nil {
			t.Fatalf("Execute: %v", err)
		}
		if len(res.Rows) != 1 || res.Rows[0].Values[1].I64 != 32 {
			t.Fatalf("got rows=%+v, want [[keep 32]]", res.Rows)
		}
		if res.Stats.PartsPruned == 0 {
			t.Fatalf("expected PartsPruned > 0 for tag='keep' AND -x < 0, got stats=%+v", res.Stats)
		}
	})

	// 2. Late-materialized Top-N with `x * x > 0 AND tag = 'keep'` must NOT
	//    discard Part 1's x=MaxInt64 rows via the batch fast path before
	//    evaluating `x * x`; left-to-right SQL evaluation must return overflow.
	t.Run("late_mat_topn_preserves_fallible_eval_order", func(t *testing.T) {
		plan := QueryPlan{
			Filter: And(
				Gt(Bin(OpMul, Field("x"), Field("x")), Lit(Int64Value(0))),
				Eq(Field("tag"), Lit(StringValue("keep"))),
			),
			PostProject: []NamedExpr{
				{Name: "tag", Expr: Field("tag")},
				{Name: "payload", Expr: Field("payload")},
			},
			OrderBy: []OrderBySpec{{Field: "ord", Desc: false}},
			Limit:   5,
		}
		cp, err := Compile(col, mgr, plan, opts)
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		if cp.Explain().Route != RouteLateMaterializedTopN {
			t.Fatalf("expected RouteLateMaterializedTopN, got route=%v", cp.Explain().Route)
		}
		if _, err := cp.Execute(ctx); err == nil {
			t.Fatalf("expected arithmetic overflow error in late-materialized Top-N rather than skipping x=MaxInt64 via fastPreds")
		}
	})

	// 4. Columnar late Top-N (with explicit ORDER BY + LIMIT + projected payload on
	//    a columnar store so buildColumnarLateTopNSpec handles Phase 1) must also
	//    preserve left-to-right fallible WHERE evaluation order.
	t.Run("columnar_late_topn_preserves_fallible_eval_order", func(t *testing.T) {
		var topNOpts collections.CollectionOptions
		if err := json.Unmarshal([]byte(`{
			"document_format": "json",
			"primary_layout": "column_shredded",
			"column_store": {
				"enabled": true,
				"retained_payload": "non-column",
				"profile_support": "benchmark-relaxed",
				"columns": [
					{"name": "tag", "path": "tag", "value_type": "string", "dictionary": true, "nullable": false, "owner": "typed_column_part"},
					{"name": "x", "path": "x", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
					{"name": "ord", "path": "ord", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
					{"name": "payload", "path": "payload", "value_type": "string", "nullable": false, "owner": "typed_column_part"}
				]
			}
		}`), &topNOpts); err != nil {
			t.Fatalf("unmarshal topNOpts: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{
			Name:    "neg_latemat_guard_topn",
			Options: topNOpts,
		}); err != nil {
			t.Fatalf("CreateCollection neg_latemat_guard_topn: %v", err)
		}
		topNCol, err := mgr.OpenCollection("neg_latemat_guard_topn")
		if err != nil {
			t.Fatalf("OpenCollection neg_latemat_guard_topn: %v", err)
		}
		if _, err := topNCol.InsertBatch(ids1, docs1); err != nil {
			t.Fatalf("InsertBatch topN p1: %v", err)
		}
		if _, err := topNCol.InsertBatch(ids2, docs2); err != nil {
			t.Fatalf("InsertBatch topN p2: %v", err)
		}
		plan := QueryPlan{
			Filter: And(
				Gt(Bin(OpMul, Field("x"), Field("x")), Lit(Int64Value(0))),
				Eq(Field("tag"), Lit(StringValue("keep"))),
			),
			PostProject: []NamedExpr{
				{Name: "tag", Expr: Field("tag")},
				{Name: "payload", Expr: Field("payload")},
			},
			OrderBy: []OrderBySpec{{Field: "ord", Desc: false}},
			Limit:   2,
		}
		cp, err := Compile(topNCol, mgr, plan, opts)
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		if cp.colTopN == nil {
			t.Fatalf("expected columnar late Top-N plan (cp.colTopN != nil)")
		}
		if len(cp.colTopN.phase1FastFilter) != 0 {
			t.Fatalf("expected phase1FastFilter cleared for fallible residual, got %d fast preds", len(cp.colTopN.phase1FastFilter))
		}
		if _, err := cp.Execute(ctx); err == nil {
			t.Fatalf("expected arithmetic overflow error in columnar late Top-N")
		}
	})
}

func TestFitRadixCompactPhase1Budget_RespectsRemainingUpperBoundAndNeverDisablesSpill(t *testing.T) {
	// 1. 8 KiB budget, 2 workers, minimum layout 8 parts x 512B = 4096B/worker:
	//    2 workers would consume all 8 KiB in staging alone. Must clamp to 1
	//    worker (4096B staging) and fit spillTrigger strictly within the
	//    remaining 4096B while remaining >= 1 (never 0).
	w, trig, err := fitRadixCompactPhase1Budget(8192, 4096, 0, 2, 8, 512)
	if err != nil {
		t.Fatalf("fitRadixCompactPhase1Budget(8KiB, 2w): %v", err)
	}
	if w != 1 {
		t.Fatalf("effWorkers = %d, want 1", w)
	}
	staging := int64(w) * 8 * 512
	remaining := int64(8192) - staging
	if trig < 1 || trig > remaining {
		t.Fatalf("effTrigger = %d outside [1, %d]", trig, remaining)
	}

	// 2. When minimum 1-worker staging + Phase-1 reserves + one spill chunk
	//    cannot fit in maxMem, must fail closed with ErrMemoryLimitExceeded.
	if _, _, err := fitRadixCompactPhase1Budget(4096, 2048, 0, 2, 8, 512); !errors.Is(err, ErrMemoryLimitExceeded) {
		t.Fatalf("4KiB tight budget err = %v, want ErrMemoryLimitExceeded", err)
	}
	if _, _, err := fitRadixCompactPhase1Budget(8192, 4096, 4096, 2, 8, 512); !errors.Is(err, ErrMemoryLimitExceeded) {
		t.Fatalf("8KiB with 4KiB reserves err = %v, want ErrMemoryLimitExceeded", err)
	}

	// 3. Even when remaining budget equals exactly one spill chunk (512B),
	//    trigger must remain positive (>= 1) and <= remaining.
	w2, trig2, err := fitRadixCompactPhase1Budget(4608, 4096, 0, 4, 8, 512)
	if err != nil {
		t.Fatalf("exact 1-worker + 1-chunk fit: %v", err)
	}
	if w2 != 1 || trig2 < 1 || trig2 > 512 {
		t.Fatalf("exact fit got (w=%d, trig=%d), want (1, [1..512])", w2, trig2)
	}

	// 4. Bounded staging acquisition must NOT reuse a larger pooled slab.
	big := acquireRadixPhase1Staging(16, 4096) // 64 KiB
	radixPhase1StagingPool.Put(big)
	small := acquireRadixPhase1StagingBounded(8, 512) // 4 KiB
	if cap(small.slab) != 8*512 {
		t.Fatalf("acquireRadixPhase1StagingBounded reused oversized slab: cap=%d want %d", cap(small.slab), 8*512)
	}

	// 5. AppendChunk under a tight spillTrigger (< 4 KiB) must never allocate a
	//    4 KiB chunk that exceeds spillTrigger and must spill directly when full.
	tightStore := newRadixSpillStore(8, 6144, t.TempDir())
	defer tightStore.Close()
	tightStore.spillTrigger = 1536
	if err := tightStore.AppendChunk(0, make([]byte, 512), 1); err != nil {
		t.Fatalf("tight AppendChunk 0: %v", err)
	}
	if got := tightStore.LiveMemBytes(); got > tightStore.spillTrigger {
		t.Fatalf("AppendChunk exceeded spillTrigger on first flush: live=%d > trigger=%d", got, tightStore.spillTrigger)
	}
	if err := tightStore.AppendChunk(1, make([]byte, 2048), 1); err != nil {
		t.Fatalf("oversized AppendChunk 1: %v", err)
	}
	if got := tightStore.LiveMemBytes(); got > tightStore.spillTrigger {
		t.Fatalf("oversized AppendChunk exceeded spillTrigger: live=%d > trigger=%d", got, tightStore.spillTrigger)
	}

	// 6. Compact worker oversize packed-key allocation must enforce remaining
	//    budget BEFORE allocating and release charge on flush.
	var ovMem atomic.Int64
	wkr := &radixPhase1Worker{
		staging:     small,
		bufs:        small.bufs,
		counts:      small.counts,
		oversizeMem: &ovMem,
		oversizeCap: 1536,
	}
	defer wkr.release()
	var vc radixVarCursor
	if err := wkr.refillVarCursor(0, &vc, 2048, tightStore); !errors.Is(err, ErrMemoryLimitExceeded) {
		t.Fatalf("oversized packed key > remaining budget: got err=%v, want ErrMemoryLimitExceeded", err)
	}
	if ovMem.Load() != 0 {
		t.Fatalf("rejected oversize buffer leaked charge: %d", ovMem.Load())
	}
	if err := wkr.refillVarCursor(0, &vc, 1024, tightStore); err != nil {
		t.Fatalf("fitting oversize packed key (1024 <= 1536): %v", err)
	}
	if ovMem.Load() != 1024 {
		t.Fatalf("expected ovMem=1024 while oversize buffer live, got %d", ovMem.Load())
	}
	wkr.bufs[0] = wkr.bufs[0][:1024]
	wkr.counts[0] = 1
	if err := wkr.flushPart(0, tightStore); err != nil {
		t.Fatalf("flushPart oversize: %v", err)
	}
	if ovMem.Load() != 0 {
		t.Fatalf("flushPart did not release oversize charge: %d", ovMem.Load())
	}

	// 7. Disabled dictionary LUT caches must bypass LUT allocation completely.
	var lutCur atomic.Int64
	var lutCache columnarPartLUTCache
	lutCache.setMemoryBudget(&lutCur, 0)
	lutCache.setDisableLUT(true)
	if _, _, _, _, ok := lutCache.evalActiveLUTs(&collections.ProjectedColumnBatch{Rows: 1}, nil, NullSemanticsSQL); ok {
		t.Fatalf("expected disabled LUT cache to bypass LUT evaluation")
	}

	// 8. Whole-part makePreFilterFn must also honor setDisableLUT(true) with
	//    zero LUT allocations and keep all candidate granules.
	var pfCur atomic.Int64
	dictPreds := []columnarFastPred{{slotIdx: 0, kind: colPredDictEq, strVal: []byte("k0")}}
	pfDis := &columnarPreFilterSpec{
		preCols:   []string{"k"},
		prePreds:  dictPreds,
		fullPreds: dictPreds,
		semantics: NullSemanticsSQL,
		workers:   make([]columnarPreFilterWorkerState, 1),
	}
	pfDis.setMemoryBudget(&pfCur, 0)
	pfDis.setDisableLUT(true)
	defer pfDis.release()
	preFn := pfDis.makePreFilterFn(context.Background(), nil, 0, nil)
	keepGran := []bool{false, false}
	dictBatch := &collections.ProjectedColumnBatch{
		Rows:       2,
		PartIdx:    1,
		Generation: 1,
		PartID:     1,
		Columns: []collections.ProjectedColumnSlice{{
			Name:         "k",
			Kind:         collections.ProjectedColumnString,
			DictArena:    []byte("k0k1"),
			DictOffsets:  []uint32{0, 2, 4},
			DictCodesU32: []uint32{0, 1},
		}},
	}
	if keep, err := preFn(0, dictBatch, keepGran); err != nil || !keep || !keepGran[0] || !keepGran[1] {
		t.Fatalf("disabled makePreFilterFn = (keep=%v, err=%v, keepGran=%v), want (true, nil, [true true])", keep, err, keepGran)
	}
	if pfCur.Load() != 0 {
		t.Fatalf("disabled makePreFilterFn allocated LUT bytes: %d", pfCur.Load())
	}

	// 9. Shared Phase-1 budget between AppendChunk and oversize worker staging
	//    never exceeds phase1Cap even with writer buffers enabled, and concurrent
	//    workers reserving within capacity never fail spuriously on contention.
	var sharedExtra atomic.Int64
	sharedStore := newRadixSpillStore(4, 8192, t.TempDir())
	defer sharedStore.Close()
	sharedStore.spillTrigger = 2048
	sharedStore.spillWriterBufBytes = 1024
	sharedStore.setPhase1SharedBudget(&sharedExtra, 2048)

	sharedExtra.Store(1536) // worker holds 1536B oversize buffer; only 512B left
	if err := sharedStore.AppendChunk(0, make([]byte, 1024), 1); err != nil {
		t.Fatalf("AppendChunk while oversize live: %v", err)
	}
	if got := sharedStore.LiveMemBytes() + sharedExtra.Load(); got > 2048 {
		t.Fatalf("shared Phase-1 budget exceeded: live=%d + extra=%d = %d > 2048", sharedStore.LiveMemBytes(), sharedExtra.Load(), got)
	}
	sharedExtra.Store(0)

	var concMem atomic.Int64
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			st := acquireRadixPhase1StagingBounded(4, 256)
			w := &radixPhase1Worker{
				staging:     st,
				bufs:        st.bufs,
				counts:      st.counts,
				oversizeMem: &concMem,
				oversizeCap: 8 * 512,
			}
			defer w.release()
			for iter := 0; iter < 50; iter++ {
				if err := w.reserveOversizeBuf(0, 512, nil); err != nil {
					errs <- err
					return
				}
				w.releaseOversizePart(0)
			}
		}(g)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent reserveOversizeBuf failed spuriously: %v", err)
	}
	if concMem.Load() != 0 {
		t.Fatalf("concurrent oversize charge leaked: %d", concMem.Load())
	}

	// 10. Reclaiming open spill-writer buffers lets reserveOversizeBuf fit a
	//     record equal to phase1Cap, keeping the spilled partition writable
	//     unbuffered afterward.
	var reclaimExtra atomic.Int64
	reclaimStore := newRadixSpillStore(2, 16384, t.TempDir())
	defer reclaimStore.Close()
	reclaimStore.spillTrigger = 8192
	reclaimStore.spillWriterBufBytes = 1024
	reclaimStore.setPhase1SharedBudget(&reclaimExtra, 8192)
	// Force partition 0 onto disk with a 1 KiB open spill-writer buffer.
	if err := reclaimStore.spillAndWriteDirect(0, make([]byte, 512)); err != nil {
		t.Fatalf("spillAndWriteDirect(0): %v", err)
	}
	if got := reclaimStore.LiveMemBytes(); got != 1024 {
		t.Fatalf("expected 1024B spill-writer buffer charged, got %d", got)
	}
	stReclaim := acquireRadixPhase1StagingBounded(2, 256)
	wReclaim := &radixPhase1Worker{
		staging:     stReclaim,
		bufs:        stReclaim.bufs,
		counts:      stReclaim.counts,
		oversizeMem: &reclaimExtra,
		oversizeCap: 8192,
	}
	defer wReclaim.release()
	if err := wReclaim.reserveOversizeBuf(1, 8192, reclaimStore); err != nil {
		t.Fatalf("reserveOversizeBuf(8192) should reclaim 1024B spill-writer buffer: %v", err)
	}
	if got := reclaimStore.LiveMemBytes(); got != 0 {
		t.Fatalf("expected spill-writer buffer reclaimed to 0, got %d", got)
	}
	wReclaim.releaseOversizePart(1)
	// Appending another chunk to spilled partition 0 still succeeds (unbuffered).
	if err := reclaimStore.AppendChunk(0, make([]byte, 256), 1); err != nil {
		t.Fatalf("AppendChunk to spilled partition after writer buffer reclaim: %v", err)
	}

	// 11. AppendChunk spills directly without evicting unrelated resident
	//     partitions when extra staging + incoming slabCap exceeds spillTrigger.
	var directExtra atomic.Int64
	directStore := newRadixSpillStore(2, 16384, t.TempDir())
	defer directStore.Close()
	directStore.spillTrigger = 8192
	directStore.spillWriterBufBytes = 1024
	directStore.setPhase1SharedBudget(&directExtra, 12288)
	// Keep an unrelated 4 KiB slab resident in partition 1.
	if err := directStore.AppendChunk(1, make([]byte, 4096), 1); err != nil {
		t.Fatalf("AppendChunk(1, 4096): %v", err)
	}
	if directStore.parts[1].spilled {
		t.Fatalf("expected partition 1 resident before direct spill")
	}
	// Caller holds a 5 KiB staging buffer and flushes a 5 KiB chunk to part 0
	// (5K + 5K = 10K > 8K spillTrigger): must spill part 0 directly and leave
	// unrelated partition 1 resident in memory!
	directExtra.Store(5120)
	if err := directStore.AppendChunk(0, make([]byte, 5120), 1); err != nil {
		t.Fatalf("AppendChunk(0, 5120): %v", err)
	}
	if directStore.parts[1].spilled {
		t.Fatalf("unrelated resident partition 1 was needlessly evicted on direct-spill chunk")
	}
	if !directStore.parts[0].spilled {
		t.Fatalf("expected partition 0 spilled directly")
	}
	directExtra.Store(0)

	// 12. Two oversized records in different partitions that each fit the
	//     shared Phase-1 cap individually (6 KiB each vs 8 KiB cap) but NOT
	//     simultaneously (12 KiB > 8 KiB) must succeed by flushing completed
	//     oversized records promptly and before failing the next reservation.
	var twoExtra atomic.Int64
	twoStore := newRadixSpillStore(2, 16384, t.TempDir())
	defer twoStore.Close()
	twoStore.spillTrigger = 8192
	twoStore.spillWriterBufBytes = 1024
	twoStore.setPhase1SharedBudget(&twoExtra, 8192)
	stTwo := acquireRadixPhase1StagingBounded(2, 256)
	wTwo := &radixPhase1Worker{
		staging:     stTwo,
		bufs:        stTwo.bufs,
		counts:      stTwo.counts,
		oversizeMem: &twoExtra,
		oversizeCap: 8192,
	}
	defer wTwo.release()

	// Stage a completed 6 KiB oversized record in partition 0.
	b0, n0, err := wTwo.reserveBufSlow(0, 6144, twoStore)
	if err != nil {
		t.Fatalf("reserveBufSlow(part 0, 6144): %v", err)
	}
	b0[n0] = 0xAA
	wTwo.bufs[0] = b0
	wTwo.counts[0] = 1
	// Now reserve a 6 KiB oversized record in partition 1: must flush partition
	// 0's completed oversized record first and succeed without exceeding 8 KiB!
	b1, n1, err := wTwo.reserveBufSlow(1, 6144, twoStore)
	if err != nil {
		t.Fatalf("reserveBufSlow(part 1, 6144) after part 0 oversized record: %v", err)
	}
	b1[n1] = 0xBB
	wTwo.bufs[1] = b1
	wTwo.counts[1] = 1
	if err := wTwo.flushPart(1, twoStore); err != nil {
		t.Fatalf("flushPart(1): %v", err)
	}
	if twoExtra.Load() != 0 {
		t.Fatalf("oversize staging charge leaked: %d", twoExtra.Load())
	}
	if twoStore.PartitionRowCount(0) != 1 || twoStore.PartitionRowCount(1) != 1 {
		t.Fatalf("partition row counts = (%d, %d), want (1, 1)", twoStore.PartitionRowCount(0), twoStore.PartitionRowCount(1))
	}

	// Also verify prompt flush via flushOversizeVarCursor releases staging
	// immediately so a second worker can reserve right away.
	cursors := wTwo.initVarCursors(2)
	if err := wTwo.refillVarCursor(0, &cursors[0], 6144, twoStore); err != nil {
		t.Fatalf("refillVarCursor(part 0, 6144): %v", err)
	}
	cursors[0].off = 6144
	cursors[0].count = 1
	if err := wTwo.flushOversizeVarCursor(0, &cursors[0], twoStore); err != nil {
		t.Fatalf("flushOversizeVarCursor(part 0): %v", err)
	}
	if twoExtra.Load() != 0 {
		t.Fatalf("flushOversizeVarCursor did not release oversize staging immediately: %d", twoExtra.Load())
	}
	// Peer worker can now immediately reserve a 6 KiB record under the same 8 KiB cap.
	stPeer := acquireRadixPhase1StagingBounded(2, 256)
	wPeer := &radixPhase1Worker{
		staging:     stPeer,
		bufs:        stPeer.bufs,
		counts:      stPeer.counts,
		oversizeMem: &twoExtra,
		oversizeCap: 8192,
	}
	defer wPeer.release()
	if err := wPeer.reserveOversizeBuf(1, 6144, twoStore); err != nil {
		t.Fatalf("peer reserveOversizeBuf(6144) failed after worker 1 prompt flush: %v", err)
	}
	wPeer.releaseOversizePart(1)

	// 13. Concurrent peer contention on shared Phase-1 oversize budget: worker 2
	//     must wait cleanly while worker 1 temporarily holds 6 KiB of an 8 KiB
	//     cap, then succeed once worker 1 releases; individually oversized records
	//     (> 8 KiB) still fail immediately, and context cancellation unblocks wait
	//     after the waiter has actually parked in Cond.Wait.
	if err := wTwo.reserveOversizeBuf(0, 6144, twoStore); err != nil {
		t.Fatalf("worker 1 reserveOversizeBuf(6144): %v", err)
	}
	wTwoHeld := true
	defer func() {
		if wTwoHeld {
			wTwo.releaseOversizePart(0)
			wTwoHeld = false
		}
	}()
	peerCtx, peerCancel := context.WithCancel(context.Background())
	defer peerCancel()
	peerParked := make(chan struct{}, 1)
	wPeer.ctx = peerCtx
	wPeer.onBudgetWait = func() {
		select {
		case peerParked <- struct{}{}:
		default:
		}
	}
	peerDone := make(chan error, 1)
	peerJoined := false
	defer func() {
		if !peerJoined {
			peerCancel()
			twoStore.broadcastPhase1Budget()
			<-peerDone
		}
		wPeer.onBudgetWait = nil
		wPeer.ctx = nil
	}()
	go func() {
		peerDone <- wPeer.reserveOversizeBuf(1, 6144, twoStore)
	}()
	select {
	case <-peerParked:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for peer worker to park in Cond.Wait")
	}
	// Cancelled third worker must park in Cond.Wait while worker 1 holds the
	// budget charge, then unblock cleanly with context.Canceled upon cancel().
	cancelCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stCancel := acquireRadixPhase1StagingBounded(2, 256)
	cancelParked := make(chan struct{}, 1)
	wCancel := &radixPhase1Worker{
		ctx:         cancelCtx,
		staging:     stCancel,
		bufs:        stCancel.bufs,
		counts:      stCancel.counts,
		oversizeMem: &twoExtra,
		oversizeCap: 8192,
		onBudgetWait: func() {
			select {
			case cancelParked <- struct{}{}:
			default:
			}
		},
	}
	defer wCancel.release()
	cancelDone := make(chan error, 1)
	cancelJoined := false
	defer func() {
		if !cancelJoined {
			cancel()
			twoStore.broadcastPhase1Budget()
			<-cancelDone
		}
	}()
	go func() {
		cancelDone <- wCancel.reserveOversizeBuf(1, 6144, twoStore)
	}()
	select {
	case <-cancelParked:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for cancelled worker to park in Cond.Wait")
	}
	cancel()
	select {
	case err := <-cancelDone:
		cancelJoined = true
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled peer reserveOversizeBuf = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for cancelled peer reserveOversizeBuf to unblock")
	}
	// Release worker 1 -> waiting peer worker 2 must wake and succeed.
	wTwo.releaseOversizePart(0)
	wTwoHeld = false
	select {
	case err := <-peerDone:
		peerJoined = true
		if err != nil {
			t.Fatalf("waiting peer reserveOversizeBuf failed: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for peer reserveOversizeBuf to wake after release")
	}
	wPeer.releaseOversizePart(1)
	wPeer.onBudgetWait = nil
	wPeer.ctx = nil
	// Individually oversized record (> 8 KiB) still fails immediately.
	if err := wPeer.reserveOversizeBuf(1, 9000, twoStore); !errors.Is(err, ErrMemoryLimitExceeded) {
		t.Fatalf("individually oversized reserveOversizeBuf(9000) = %v, want ErrMemoryLimitExceeded", err)
	}

	// 14. Reclaimed spill-writer buffers are automatically restored when Phase-1
	//     headroom returns on subsequent AppendChunk / AppendOwnedChunk calls.
	if reclaimStore.parts[0].spillBuf != nil {
		// Force reclaim again if AppendChunk restored it in test 10.
		if err := reclaimStore.evictToTarget(0); err != nil {
			t.Fatalf("evictToTarget(0): %v", err)
		}
	}
	if reclaimStore.parts[0].spillBuf != nil {
		t.Fatalf("expected spillBuf nil after evictToTarget(0)")
	}
	if err := reclaimStore.AppendChunk(0, make([]byte, 128), 1); err != nil {
		t.Fatalf("AppendChunk after headroom returned: %v", err)
	}
	if reclaimStore.parts[0].spillBuf == nil {
		t.Fatalf("expected AppendChunk to restore spillBuf when headroom returned")
	}
	if err := reclaimStore.evictToTarget(0); err != nil {
		t.Fatalf("evictToTarget(0) #2: %v", err)
	}
	if reclaimStore.parts[0].spillBuf != nil {
		t.Fatalf("expected spillBuf nil after second evictToTarget(0)")
	}
	ownedCh := make([]byte, 128)
	if err := reclaimStore.AppendOwnedChunk(0, ownedCh, 1); err != nil {
		t.Fatalf("AppendOwnedChunk after headroom returned: %v", err)
	}
	if reclaimStore.parts[0].spillBuf == nil {
		t.Fatalf("expected AppendOwnedChunk to restore spillBuf when headroom returned")
	}

	// 15. Oversize-admission retry must stay in compact mode even when dropping
	//     optional dictionary/LUT reservations would otherwise enable zero-copy,
	//     so records still exceeding the revised Phase-1 budget fail closed with
	//     ErrMemoryLimitExceeded while records fitting the reclaimed budget pass.
	t.Run("OversizeRetryStaysCompactWhenZeroCopyWouldBecomeEligible", func(t *testing.T) {
		const (
			retryMaxMem    = int64(40 << 10)
			retryWorkers   = 1
			retryParts     = 2
			retryWorkerBuf = 4096
		)
		// Verify exact transition precondition: with dictPinCap (10 KiB) deducted
		// from spillTrigger (20 KiB -> 10 KiB), zero-copy is ineligible (0);
		// without dictPinCap, zero-copy WOULD become eligible (> 0).
		initStore := newRadixSpillStore(retryParts, retryMaxMem, "")
		initTrigger := initStore.spillTrigger
		initStore.Close()
		dictCap := retryMaxMem / 4
		withReserveTrigger := initTrigger - dictCap
		if slab := chooseRadixZeroCopyMaxSlabWithReserved(retryWorkers, retryParts, retryMaxMem, withReserveTrigger, dictCap); slab != 0 {
			t.Fatalf("precondition failed: expected compact mode (slab=0) with dict reserve, got slab=%d", slab)
		}
		if slab := chooseRadixZeroCopyMaxSlabWithReserved(retryWorkers, retryParts, retryMaxMem, initTrigger, 0); slab == 0 {
			t.Fatalf("precondition failed: expected zero-copy eligible (slab>0) without dict reserve, got 0")
		}

		runCase := func(name string, payloadLen int) error {
			d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
			if err != nil {
				t.Fatalf("%s: open treedb: %v", name, err)
			}
			defer func() {
				_ = d.Close()
				cleanup()
			}()
			mgr := collections.NewCollectionManager(d)
			defer func() { _ = mgr.Close() }()
			var colOpts collections.CollectionOptions
			if err := json.Unmarshal([]byte(`{
				"document_format": "json",
				"primary_layout": "row",
				"column_sidecars": {
					"profile_support": "benchmark-relaxed",
					"columns": [
						{"name": "k", "path": "k", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"},
						{"name": "v", "path": "v", "value_type": "int64", "nullable": true, "owner": "typed_column_part"}
					]
				}
			}`), &colOpts); err != nil {
				t.Fatalf("%s: unmarshal colOpts: %v", name, err)
			}
			if _, err := mgr.CreateCollection(&collections.CollectionMeta{
				Name:    name,
				Options: colOpts,
			}); err != nil {
				t.Fatalf("%s: CreateCollection: %v", name, err)
			}
			col, err := mgr.OpenCollection(name)
			if err != nil {
				t.Fatalf("%s: OpenCollection: %v", name, err)
			}
			bigKey := strings.Repeat("x", payloadLen)
			if _, err := col.Insert([]byte("r1"), []byte(fmt.Sprintf(`{"k":%q,"v":1}`, bigKey))); err != nil {
				t.Fatalf("%s: Insert: %v", name, err)
			}
			if err := col.Flush(); err != nil {
				t.Fatalf("%s: Flush: %v", name, err)
			}
			qPlan := QueryPlan{
				CollectionName: name,
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: Field("k")}},
					Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
				},
			}
			cp, err := Compile(col, mgr, qPlan, QueryOptions{
				NullSemantics:  NullSemanticsSQL,
				MaxMemoryBytes: retryMaxMem,
			})
			if err != nil {
				t.Fatalf("%s: Compile: %v", name, err)
			}
			rgPlan, ok := cp.compileRadixGroupByPlan()
			if !ok {
				t.Fatalf("%s: expected radix group-by plan", name)
			}
			var stats ExecutionStats
			_, _, _, execErr := cp.execRadixGroupByPass(
				context.Background(), rgPlan, retryWorkers, retryMaxMem, 0, retryParts, retryWorkerBuf,
				0, radixOutAll, 0, 0, false, &stats,
			)
			return execErr
		}

		// Record > revised compact oversizeCap (~32 KiB) must still fail closed
		// even though dropping dictPinCap would otherwise make zero-copy eligible.
		if err := runCase("retry_oversize_fail", 36<<10); !errors.Is(err, ErrMemoryLimitExceeded) {
			t.Fatalf("oversize record exceeding revised compact cap: err=%v, want ErrMemoryLimitExceeded", err)
		}
		// Control case within budget succeeds cleanly in compact mode.
		if err := runCase("retry_within_budget_ok", 8<<10); err != nil {
			t.Fatalf("control record within compact budget failed: %v", err)
		}

		// Multi-worker request (workers=4) on a single-task scan with a record
		// that exceeds the 4-worker compact oversize cap (48KiB - 4*2*4KiB = 16KiB)
		// but fits the 1-worker retry cap (48KiB - 1*2*4KiB = 40KiB) must succeed.
		dMulti, cleanMulti, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
		if err != nil {
			t.Fatalf("multi-worker open treedb: %v", err)
		}
		defer func() {
			_ = dMulti.Close()
			cleanMulti()
		}()
		mgrMulti := collections.NewCollectionManager(dMulti)
		defer func() { _ = mgrMulti.Close() }()
		var multiOpts collections.CollectionOptions
		if err := json.Unmarshal([]byte(`{
			"document_format": "json",
			"primary_layout": "row",
			"column_sidecars": {
				"profile_support": "benchmark-relaxed",
				"columns": [
					{"name": "k", "path": "k", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"},
					{"name": "v", "path": "v", "value_type": "int64", "nullable": true, "owner": "typed_column_part"}
				]
			}
		}`), &multiOpts); err != nil {
			t.Fatalf("unmarshal multiOpts: %v", err)
		}
		if _, err := mgrMulti.CreateCollection(&collections.CollectionMeta{Name: "retry_fewer_workers", Options: multiOpts}); err != nil {
			t.Fatalf("CreateCollection retry_fewer_workers: %v", err)
		}
		colMulti, err := mgrMulti.OpenCollection("retry_fewer_workers")
		if err != nil {
			t.Fatalf("OpenCollection retry_fewer_workers: %v", err)
		}
		if _, err := colMulti.Insert([]byte("r1"), []byte(fmt.Sprintf(`{"k":%q,"v":1}`, strings.Repeat("z", 18<<10)))); err != nil {
			t.Fatalf("Insert retry_fewer_workers: %v", err)
		}
		if err := colMulti.Flush(); err != nil {
			t.Fatalf("Flush retry_fewer_workers: %v", err)
		}
		const multiMaxMem = int64(48 << 10)
		cpMulti, err := Compile(colMulti, mgrMulti, QueryPlan{
			CollectionName: "retry_fewer_workers",
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{{Name: "k", Expr: Field("k")}},
				Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
			},
		}, QueryOptions{NullSemantics: NullSemanticsSQL, MaxMemoryBytes: multiMaxMem})
		if err != nil {
			t.Fatalf("Compile retry_fewer_workers: %v", err)
		}
		rgMulti, ok := cpMulti.compileRadixGroupByPlan()
		if !ok {
			t.Fatalf("expected radix group-by plan for retry_fewer_workers")
		}
		var statsMulti ExecutionStats
		if _, used, _, err := cpMulti.execRadixGroupByPass(
			context.Background(), rgMulti, 4, multiMaxMem, 0, 2, 4096,
			0, radixOutAll, 0, 0, false, &statsMulti,
		); err != nil || !used {
			t.Fatalf("fewer-workers compact retry failed: used=%v err=%v", used, err)
		}
	})

	// 16. Zero-copy AppendOwnedChunkTransfer enforces the shared Phase-1 cap,
	//     atomically transfers oversize staging charges into liveMemBytes, and
	//     spills directly to disk without exceeding cap when retention cannot fit.
	t.Run("ZeroCopyFlushEnforcesSharedPhase1Budget", func(t *testing.T) {
		var extra atomic.Int64
		st := newRadixSpillStore(2, 16<<10, t.TempDir())
		defer st.Close()
		st.setPhase1SharedBudget(&extra, 8<<10)

		// Charge 5 KiB of active peer oversize staging; flushing a 4 KiB owned
		// chunk without releasing extra would total 9 KiB > 8 KiB cap and must
		// spill directly to disk without leaving liveMemBytes + extra > 8 KiB.
		if !st.tryReserveExtraMem(5 << 10) {
			t.Fatalf("tryReserveExtraMem(5 KiB) failed")
		}
		ch4K := make([]byte, 4<<10)
		if err := st.AppendOwnedChunkTransfer(0, ch4K, 1, 0); err != nil {
			t.Fatalf("AppendOwnedChunkTransfer overflow direct spill: %v", err)
		}
		if got := st.LiveMemBytes() + extra.Load(); got > 8<<10 {
			t.Fatalf("combined live+extra=%d exceeded shared cap 8 KiB", got)
		}
		if !st.parts[0].spilled {
			t.Fatalf("expected partition 0 to spill directly when live+extra+chunk > cap")
		}

		// Now atomically transfer a 4 KiB oversize staging charge into a 4 KiB
		// owned chunk on partition 1: post-transfer extra=1 KiB + live=4 KiB = 5 KiB <= 8 KiB!
		chTransfer := make([]byte, 4<<10)
		if err := st.AppendOwnedChunkTransfer(1, chTransfer, 1, 4<<10); err != nil {
			t.Fatalf("AppendOwnedChunkTransfer atomic transfer: %v", err)
		}
		if extra.Load() != 1<<10 {
			t.Fatalf("expected extra=1 KiB after 4 KiB atomic transfer, got %d", extra.Load())
		}
		if st.parts[1].memBytes != 4<<10 {
			t.Fatalf("expected part 1 memBytes=4 KiB after transfer, got %d", st.parts[1].memBytes)
		}
		if got := st.LiveMemBytes() + extra.Load(); got > 8<<10 {
			t.Fatalf("combined live+extra=%d exceeded shared cap 8 KiB after transfer", got)
		}
		st.releaseExtraMem(1 << 10)

		// Equal-size transfer (releaseExtra == addLive) must still wake a peer
		// sleeping in reserveOversizeBuf because the transferred bytes are now
		// evictable resident spill memory.
		var wakeExtra atomic.Int64
		wakeStore := newRadixSpillStore(2, 16<<10, t.TempDir())
		defer wakeStore.Close()
		wakeStore.setPhase1SharedBudget(&wakeExtra, 8<<10)
		if !wakeStore.tryReserveExtraMem(6 << 10) {
			t.Fatalf("wakeStore tryReserveExtraMem(6 KiB) failed")
		}
		stWaiter := acquireRadixPhase1StagingBounded(2, 256)
		waiterCtx, waiterCancel := context.WithCancel(context.Background())
		defer waiterCancel()
		waiterParked := make(chan struct{}, 1)
		wWaiter := &radixPhase1Worker{
			ctx:         waiterCtx,
			staging:     stWaiter,
			bufs:        stWaiter.bufs,
			counts:      stWaiter.counts,
			oversizeMem: &wakeExtra,
			oversizeCap: 8 << 10,
			phase1Store: wakeStore,
			onBudgetWait: func() {
				select {
				case waiterParked <- struct{}{}:
				default:
				}
			},
		}
		defer wWaiter.release()
		waitDone := make(chan error, 1)
		waitJoined := false
		defer func() {
			if !waitJoined {
				waiterCancel()
				wakeStore.broadcastPhase1Budget()
				<-waitDone
			}
		}()
		go func() {
			waitDone <- wWaiter.reserveOversizeBuf(1, 6<<10, wakeStore)
		}()
		select {
		case <-waiterParked:
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for equal-size transfer waiter to park in Cond.Wait")
		}
		// Transfer the 6 KiB staging charge into a 6 KiB owned chunk (releaseExtra == addLive).
		ch6K := make([]byte, 6<<10)
		if err := wakeStore.AppendOwnedChunkTransfer(0, ch6K, 1, 6<<10); err != nil {
			t.Fatalf("wakeStore AppendOwnedChunkTransfer(6 KiB): %v", err)
		}
		select {
		case err := <-waitDone:
			waitJoined = true
			if err != nil {
				t.Fatalf("waiting peer reserveOversizeBuf failed to wake on equal-size transfer: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for equal-size transfer to wake parked reserveOversizeBuf waiter")
		}
		wWaiter.releaseOversizePart(1)
	})

	// 17. Phase-1 pre-aggregation memory (preAggMemCap = maxMem/8) is reserved
	//     BEFORE fitting staging/oversizeCap so live worker dictCounts buffers
	//     plus oversized admissions cannot push Phase 1 above maxMem; retrying
	//     with allowOptionalDictReserve=false sheds preAggMemCap (disabling
	//     pre-agg buffers) so records fitting the reclaimed budget succeed.
	t.Run("Phase1PreAggReservedInOversizeCap", func(t *testing.T) {
		const (
			paMaxMem    = int64(32 << 10) // 32 KiB
			paWorkers   = 1
			paParts     = 2
			paWorkerBuf = 4096 // compactStaging = 8 KiB
		)
		// With allowOptionalDictReserve=true:
		//   dictPinCap = 8 KiB, preAggMemCap = 4 KiB => phase1Reserved = 12 KiB
		//   oversizeCap = 32 - 8 - 12 = 12 KiB.
		// A 14 KiB dictionary entry would have fit if preAggMemCap were omitted
		// (16 KiB) while dictCounts is live, so attempt 1 MUST return
		// errRadixOversizeAdmission, and full execRadixGroupByPass retry
		// (allowOptionalDictReserve=false => preAggMemCap=0, oversizeCap=24 KiB)
		// MUST succeed. A 26 KiB entry MUST still fail closed.
		buildPlan := func(name string, bigLen int) (*CompiledPlan, *radixGroupByPlan, func()) {
			d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
			if err != nil {
				t.Fatalf("%s: open treedb: %v", name, err)
			}
			mgr := collections.NewCollectionManager(d)
			var colOpts collections.CollectionOptions
			if err := json.Unmarshal([]byte(`{
				"document_format": "json",
				"primary_layout": "row",
				"column_sidecars": {
					"profile_support": "benchmark-relaxed",
					"columns": [
						{"name": "k", "path": "k", "value_type": "string", "dictionary": true, "nullable": true, "owner": "typed_column_part"}
					]
				}
			}`), &colOpts); err != nil {
				t.Fatalf("%s: unmarshal colOpts: %v", name, err)
			}
			if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: name, Options: colOpts}); err != nil {
				t.Fatalf("%s: CreateCollection: %v", name, err)
			}
			col, err := mgr.OpenCollection(name)
			if err != nil {
				t.Fatalf("%s: OpenCollection: %v", name, err)
			}
			// Populate 16 small dictionary entries (dictCounts = 128 B <= 4 KiB preAgg budget)
			// plus one oversized entry of bigLen bytes so Phase-2 output fits well inside 32 KiB.
			for i := 0; i < 16; i++ {
				if _, err := col.Insert([]byte(fmt.Sprintf("r%03d", i)), []byte(fmt.Sprintf(`{"k":"key_%03d"}`, i))); err != nil {
					t.Fatalf("%s: Insert small %d: %v", name, i, err)
				}
			}
			if _, err := col.Insert([]byte("rbig"), []byte(fmt.Sprintf(`{"k":%q}`, strings.Repeat("p", bigLen)))); err != nil {
				t.Fatalf("%s: Insert big: %v", name, err)
			}
			if err := col.Flush(); err != nil {
				t.Fatalf("%s: Flush: %v", name, err)
			}
			cp, err := Compile(col, mgr, QueryPlan{
				CollectionName: name,
				GroupBy: &GroupBySpec{
					Keys: []NamedExpr{{Name: "k", Expr: Field("k")}},
					Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
				},
			}, QueryOptions{NullSemantics: NullSemanticsSQL, MaxMemoryBytes: paMaxMem})
			if err != nil {
				t.Fatalf("%s: Compile: %v", name, err)
			}
			rg, ok := cp.compileRadixGroupByPlan()
			if !ok || !rg.dictPreAggStr {
				t.Fatalf("%s: expected dictPreAggStr radix plan, got ok=%v dictPreAggStr=%v", name, ok, rg != nil && rg.dictPreAggStr)
			}
			return cp, rg, func() {
				_ = mgr.Close()
				_ = d.Close()
				cleanup()
			}
		}

		cp14, rg14, clean14 := buildPlan("preagg_oversize_14k", 14<<10)
		defer clean14()
		var sc atomic.Int64
		var stats ExecutionStats
		_, _, _, attempt1Err := cp14.execRadixGroupByPassWithDictReserve(
			context.Background(), rg14, paWorkers, paMaxMem, 0, paParts, paWorkerBuf,
			0, radixOutAll, 0, 0, false, true, &sc, &stats,
		)
		if !errors.Is(attempt1Err, errRadixOversizeAdmission) {
			t.Fatalf("attempt 1 with live preAggMemCap reserved and 14 KiB entry: err=%v, want errRadixOversizeAdmission", attempt1Err)
		}
		rows, used, _, retryErr := cp14.execRadixGroupByPass(
			context.Background(), rg14, paWorkers, paMaxMem, 0, paParts, paWorkerBuf,
			0, radixOutAll, 0, 0, false, &stats,
		)
		if retryErr != nil || !used || len(rows) != 17 {
			t.Fatalf("retry shedding preAggMemCap on 14 KiB entry: used=%v len=%d err=%v, want used=true len=17 err=nil", used, len(rows), retryErr)
		}

		cp26, rg26, clean26 := buildPlan("preagg_oversize_26k", 26<<10)
		defer clean26()
		if _, _, _, err := cp26.execRadixGroupByPass(
			context.Background(), rg26, paWorkers, paMaxMem, 0, paParts, paWorkerBuf,
			0, radixOutAll, 0, 0, false, &stats,
		); !errors.Is(err, ErrMemoryLimitExceeded) {
			t.Fatalf("26 KiB entry exceeding reclaimed compact cap: err=%v, want ErrMemoryLimitExceeded", err)
		}
	})

	// 18. Sparse->dense worker reuse releases unused dictGen/dictActive before
	//     growing dictCounts, DISTINCT exact-caps dictActive to dictLen when all
	//     codes are selected, and generic fallback honors dictFilterLUT.
	t.Run("SparseToDenseBufferReleaseAndExactCappedDistinctActive", func(t *testing.T) {
		const workerBudget = int64(64 << 10)
		st := acquireRadixPhase1StagingBounded(8, 1024)
		w := &radixPhase1Worker{
			ctx:         context.Background(),
			staging:     st,
			bufs:        st.bufs,
			counts:      st.counts,
			oversizeCap: 1, // mark bounded
		}
		defer w.release()
		store := newRadixSpillStore(8, 64<<20, t.TempDir())
		defer store.Close()

		// Step A: 4096-entry sparse batch (4096*16 = 64 KiB) retains dictGen + dictActive.
		makeDictBatch := func(dictLen, rows int) *collections.ProjectedColumnBatch {
			vals := make([]string, dictLen)
			codes := make([]uint32, rows)
			for i := 0; i < dictLen; i++ {
				vals[i] = fmt.Sprintf("k_%05d", i)
			}
			for r := 0; r < rows; r++ {
				codes[r] = uint32(r % dictLen)
			}
			return &collections.ProjectedColumnBatch{
				Rows: rows,
				Columns: []collections.ProjectedColumnSlice{{
					Name:         "k",
					Kind:         collections.ProjectedColumnString,
					Dict:         vals,
					DictCodesU32: codes,
				}},
			}
		}
		cp := &CompiledPlan{opts: QueryOptions{NullSemantics: NullSemanticsSQL}}
		countPlan := &radixGroupByPlan{
			shape:         radixShapeString,
			hasStrKey:     true,
			strKeySlot:    0,
			countStarOnly: true,
			dictPreAggStr: true,
			packHashMask:  true,
			keyOffset:     8,
			fixedBytes:    20,
			preAggBit:     1 << 3,
		}
		bSparse := makeDictBatch(4096, 16)
		matchedSparse := []int{0, 1, 2, 3}
		if err := cp.partitionBatchRadixWithLUTs(context.Background(), countPlan, bSparse, w, store, 61, 8, false, workerBudget, true, matchedSparse, nil, nil); err != nil {
			t.Fatalf("sparse batch: %v", err)
		}
		if cap(w.dictGen) != 4096 || cap(w.dictActive) != 4096 {
			t.Fatalf("sparse batch caps: dictGen=%d dictActive=%d, want 4096/4096", cap(w.dictGen), cap(w.dictActive))
		}
		// Step B: 8192-entry dense batch (8192*8 = 64 KiB == workerBudget) must
		// release dictGen and dictActive before growing dictCounts so retained <= 64 KiB.
		bDense := makeDictBatch(8192, 8192)
		if err := cp.partitionBatchRadixWithLUTs(context.Background(), countPlan, bDense, w, store, 61, 8, false, workerBudget, false, nil, nil, nil); err != nil {
			t.Fatalf("dense batch: %v", err)
		}
		retained := int64(cap(w.dictCounts))*8 + int64(cap(w.dictGen))*4 + int64(cap(w.dictActive))*4
		if retained > workerBudget {
			t.Fatalf("sparse->dense retained bytes=%d exceeded workerBudget=%d (counts=%d gen=%d active=%d)",
				retained, workerBudget, cap(w.dictCounts), cap(w.dictGen), cap(w.dictActive))
		}

		// Step C: DISTINCT batch selecting ALL 8192 dictionary codes at exact
		// budget boundary (8192*8 = 64 KiB) must not grow dictActive past 8192.
		distinctPlan := &radixGroupByPlan{
			shape:              radixShapeString,
			hasStrKey:          true,
			strKeySlot:         0,
			dictPreAggStrNoAgg: true,
			packHashMask:       true,
			keyOffset:          8,
			fixedBytes:         12,
		}
		allMatched := make([]int, 8192)
		for i := range allMatched {
			allMatched[i] = i
		}
		if err := cp.partitionBatchRadixWithLUTs(context.Background(), distinctPlan, bDense, w, store, 61, 8, false, workerBudget, true, allMatched, nil, nil); err != nil {
			t.Fatalf("distinct all-codes batch: %v", err)
		}
		retainedDistinct := int64(cap(w.dictCounts))*8 + int64(cap(w.dictGen))*4 + int64(cap(w.dictActive))*4 + int64(cap(w.dictAggs))*radixAggStateBytes
		if retainedDistinct > workerBudget || cap(w.dictActive) > 8192 {
			t.Fatalf("distinct all-codes exceeded budget: retained=%d budget=%d activeCap=%d", retainedDistinct, workerBudget, cap(w.dictActive))
		}

		// Step D: If dictFilterLUT is supplied when pre-agg budget is 0 (falls
		// back to generic row-wise partitioning), dictFilterLUT must still filter rows!
		if err := w.flushAll(store); err != nil {
			t.Fatalf("flushAll store before Step D: %v", err)
		}
		storeLUT := newRadixSpillStore(8, 64<<20, t.TempDir())
		defer storeLUT.Close()
		bSmall := makeDictBatch(8, 8)
		lut := make([]uint8, 8)
		lut[2] = 1
		lut[5] = 1
		if err := cp.partitionBatchRadixWithLUTs(context.Background(), countPlan, bSmall, w, storeLUT, 61, 8, false, 0, false, nil, lut, nil); err != nil {
			t.Fatalf("dictFilterLUT generic fallback: %v", err)
		}
		if err := w.flushAll(storeLUT); err != nil {
			t.Fatalf("flushAll storeLUT: %v", err)
		}
		var totalRows int64
		for p := 0; p < 8; p++ {
			totalRows += storeLUT.PartitionRowCount(p)
		}
		if totalRows != 2 {
			t.Fatalf("dictFilterLUT generic fallback emitted %d rows, want 2", totalRows)
		}
	})

	t.Run("SingleWorkerOversizeRetryDropsPreAggReserveOnly", func(t *testing.T) {
		// Unfiltered string GROUP BY with SUM (dictPinCap=0, lutMemCap=0,
		// preAggMemCap>0) on 1 worker: oversized string fits only once the
		// pre-aggregation reserve is dropped on retry.
		d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
		if err != nil {
			t.Fatalf("open: %v", err)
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
					{"name": "k", "path": "k", "value_type": "string", "dictionary": false, "nullable": false, "owner": "typed_column_part"},
					{"name": "v", "path": "v", "value_type": "int64", "nullable": false, "owner": "typed_column_part"}
				]
			}
		}`), &colOpts); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		if _, err := mgr.CreateCollection(&collections.CollectionMeta{Name: "preagg_retry_1w", Options: colOpts}); err != nil {
			t.Fatalf("create: %v", err)
		}
		col, err := mgr.OpenCollection("preagg_retry_1w")
		if err != nil {
			t.Fatalf("open col: %v", err)
		}
		// Compute a budget where maxMem=32 KiB gives preAggMemCap=4 KiB,
		// dictPinCap=0 (non-dict string), lutMemCap=0 (no filter):
		// a ~14 KiB record exceeds oversizeCap with preAggMemCap reserved,
		// and fits once execRadixGroupByPass retries with allowOptionalDictReserve=false.
		bigStr := strings.Repeat("Z", 14000)
		ids := make([][]byte, 10)
		docs := make([][]byte, 10)
		for i := 0; i < 9; i++ {
			ids[i] = []byte(fmt.Sprintf("r%02d", i))
			docs[i] = []byte(fmt.Sprintf(`{"k":"small-%d","v":%d}`, i%3, i+1))
		}
		ids[9] = []byte("r09")
		docs[9] = []byte(fmt.Sprintf(`{"k":%q,"v":100}`, bigStr))
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("insert: %v", err)
		}
		plan := QueryPlan{
			GroupBy: &GroupBySpec{
				Keys: []NamedExpr{{Name: "k", Expr: Field("k")}},
				Aggs: []AggSpec{{Name: "s", Op: AggSum, Expr: Field("v")}},
			},
		}
		cp, err := Compile(col, mgr, plan, QueryOptions{NullSemantics: NullSemanticsSQL, Workers: 1, MaxMemoryBytes: 32 << 10})
		if err != nil {
			t.Fatalf("compile: %v", err)
		}
		res, err := cp.Execute(context.Background())
		if err != nil {
			t.Fatalf("expected 1-worker oversize record to succeed after dropping preAggMemCap on retry, got err=%v", err)
		}
		if len(res.Rows) != 4 {
			t.Fatalf("rows=%d, want 4", len(res.Rows))
		}
	})

	t.Run("ComputedDictLUTRespectsBudgetAndRowByRowFallback", func(t *testing.T) {
		// Large dictionary column with EXTRACT and DATE_TRUNC: when budget is
		// smaller than dictLen*9, prepareRadixBatchComputedLUTsWithBudget must
		// skip/release the LUT and hoistRadixIntKey must still evaluate rows
		// accurately (including preserving DATE_TRUNC error fallback).
		dict := make([]string, 512)
		codes := make([]uint32, 4)
		for i := range dict {
			dict[i] = fmt.Sprintf("2024-01-%02d 12:34:56", (i%28)+1)
		}
		codes[0], codes[1], codes[2], codes[3] = 0, 1, 2, 3
		batch := &collections.ProjectedColumnBatch{
			Rows: 4,
			Columns: []collections.ProjectedColumnSlice{{
				Kind:         collections.ProjectedColumnString,
				Dict:         dict,
				DictCodesU32: codes,
			}},
		}
		extPlan := &radixGroupByPlan{
			numIntKeys: 1,
			intKeys: [2]radixIntKeySource{{
				colSlot:      0,
				isExtract:    true,
				isStrExtract: true,
				extractField: extractFieldDay,
			}},
		}
		w := &radixPhase1Worker{}
		// Pre-populate retained slices to ensure they are dropped when over budget.
		w.extractVals[0] = make([]int64, 0, 1024)
		w.extractNull[0] = make([]uint8, 0, 1024)
		// Budget 1024 bytes < 512*9 = 4608 bytes -> must skip LUT and release retained slices.
		built, err := prepareRadixBatchComputedLUTsWithBudget(extPlan, batch, w, true, 1024)
		if err != nil {
			t.Fatalf("prepareRadixBatchComputedLUTsWithBudget extract: %v", err)
		}
		if built.hasExtLUT[0] {
			t.Fatalf("expected hasExtLUT[0]=false under tight budget")
		}
		if cap(w.extractVals[0]) != 0 || cap(w.extractNull[0]) != 0 {
			t.Fatalf("expected retained computed LUT slices released, got caps %d/%d", cap(w.extractVals[0]), cap(w.extractNull[0]))
		}
		hk := hoistRadixIntKey(&batch.Columns[0], extPlan.intKeys[0], built.hasExtLUT[0], w.extractVals[0], w.extractNull[0])
		for r := 0; r < 4; r++ {
			v, isNull := hk.read(r)
			if isNull || v != int64(r+1) {
				t.Fatalf("row-by-row dict EXTRACT row %d = (%d, %v), want (%d, false)", r, v, isNull, r+1)
			}
		}

		// DATE_TRUNC with invalid timestamp under budget=0 must preserve fallback=true.
		badDict := []string{"not-a-timestamp"}
		badBatch := &collections.ProjectedColumnBatch{
			Rows: 1,
			Columns: []collections.ProjectedColumnSlice{{
				Kind:         collections.ProjectedColumnString,
				Dict:         badDict,
				DictCodesU32: []uint32{0},
			}},
		}
		dtPlan := &radixGroupByPlan{
			numIntKeys: 1,
			intKeys: [2]radixIntKeySource{{
				colSlot:        0,
				isDateTrunc:    true,
				isStrDateTrunc: true,
				dateTruncUnit:  dateUnitDay,
			}},
		}
		builtDT, err := prepareRadixBatchComputedLUTsWithBudget(dtPlan, badBatch, w, true, 0)
		if err != nil {
			t.Fatalf("prepareRadixBatchComputedLUTsWithBudget date_trunc budget=0: %v", err)
		}
		if builtDT.hasExtLUT[0] {
			t.Fatalf("expected hasExtLUT[0]=false for budget=0")
		}
		hkDT := hoistRadixIntKey(&badBatch.Columns[0], dtPlan.intKeys[0], builtDT.hasExtLUT[0], w.extractVals[0], w.extractNull[0])
		_, _ = hkDT.read(0)
		if !hkDT.fallback {
			t.Fatalf("expected row-by-row dict DATE_TRUNC invalid timestamp to set fallback=true")
		}
	})

	t.Run("ComputedLUTAndLazyLocalPreAggShareSinglePerWorkerBudget", func(t *testing.T) {
		// Both the computed-key LUT (512 * 9 = 4608 B) and the minimum flat
		// localPreAgg table (512 * 16 = 8192 B) fit individually in a 10 KiB
		// per-worker budget, but NOT together (12800 B > 10240 B). Combined
		// retained backing capacities must never exceed perWorkerPreAggBudget,
		// and oversized pooled localPreAgg tables must not bypass the cap.
		const minFlatBytes = int64(radixLocalPreAggMinBuckets) * 16 // 8192 B
		const workerBudget = int64(10 << 10)                        // 10240 B
		plan := &radixGroupByPlan{
			shape:               radixShapeInt64,
			numIntKeys:          1,
			countStarOnly:       true,
			packHashMask:        true,
			keyOffset:           8,
			fixedBytes:          16,
			supportsLocalPreAgg: true,
			intKeys: [2]radixIntKeySource{{
				colSlot:      0,
				isExtract:    true,
				isStrExtract: true,
				extractField: extractFieldDay,
			}},
		}
		// Seed the flat localPreAgg pool with an oversized (full 8192-bucket = 128 KiB)
		// table so acquireRadixLocalPreAgg must reject it under tight budgets.
		bigPooled := acquireRadixLocalPreAgg(plan, NullSemanticsSQL, -1)
		if bigPooled.retainedCapBytes() <= workerBudget {
			t.Fatalf("expected unbounded pooled localPreAgg > %d B, got %d", workerBudget, bigPooled.retainedCapBytes())
		}
		releaseRadixLocalPreAgg(bigPooled)

		dict := make([]string, 512)
		codes := make([]uint32, 64)
		for i := range dict {
			dict[i] = fmt.Sprintf("2024-01-%02d 12:34:56", (i%28)+1)
		}
		for i := range codes {
			codes[i] = uint32(i % 28)
		}
		batch := &collections.ProjectedColumnBatch{
			Rows: 64,
			Columns: []collections.ProjectedColumnSlice{{
				Kind:         collections.ProjectedColumnString,
				Dict:         dict,
				DictCodesU32: codes,
			}},
		}
		cp := &CompiledPlan{opts: QueryOptions{NullSemantics: NullSemanticsSQL}}
		store := newRadixSpillStore(8, 64<<20, t.TempDir())
		defer store.Close()
		st := acquireRadixPhase1StagingBounded(8, 1024)
		w := &radixPhase1Worker{
			ctx:         context.Background(),
			staging:     st,
			bufs:        st.bufs,
			counts:      st.counts,
			oversizeCap: 1,
		}
		defer w.release()
		if err := cp.partitionBatchRadixWithLUTs(context.Background(), plan, batch, w, store, 61, 8, false, workerBudget, false, nil, nil, nil); err != nil {
			t.Fatalf("partitionBatchRadixWithLUTs: %v", err)
		}
		totalRetained := w.computedLUTRetainedBytes() + w.localPreAgg.retainedCapBytes()
		if totalRetained > workerBudget {
			t.Fatalf("combined computed LUT (%d B) + localPreAgg (%d B) = %d B exceeded workerBudget=%d B",
				w.computedLUTRetainedBytes(), w.localPreAgg.retainedCapBytes(), totalRetained, workerBudget)
		}

		// Also verify tight-budget acquisition rejects the oversized pooled table directly.
		smallLP := acquireRadixLocalPreAgg(plan, NullSemanticsSQL, minFlatBytes)
		defer releaseRadixLocalPreAgg(smallLP)
		if smallLP.disabled {
			t.Fatalf("expected minimum %d B flat localPreAgg to fit in %d B budget", minFlatBytes, minFlatBytes)
		}
		if got := smallLP.retainedCapBytes(); got > minFlatBytes {
			t.Fatalf("smallLP.retainedCapBytes()=%d exceeded %d B (oversized pooled buffer leaked)", got, minFlatBytes)
		}
	})

	t.Run("NonFlatPooledPreAggPostResizeWithinBudget", func(t *testing.T) {
		countPlan := &radixGroupByPlan{
			shape:               radixShapeInt64Pair,
			numIntKeys:          2,
			countStarOnly:       true,
			supportsLocalPreAgg: true,
		}
		sumPlan := &radixGroupByPlan{
			shape:               radixShapeInt64Pair,
			numIntKeys:          2,
			countStarOnly:       false,
			aggs:                []radixAggSpec{{op: AggSum}},
			supportsLocalPreAgg: true,
		}
		minMaxEntries := radixLocalPreAggMaxEntries / (radixLocalPreAggBuckets / radixLocalPreAggMinBuckets)
		minSumBytes := sumPlan.localPreAggBytes(radixLocalPreAggMinBuckets, minMaxEntries)
		// Warm the non-flat pool with a COUNT(*) candidate whose existing arrays
		// fit within minSumBytes on their own, but would exceed minSumBytes once
		// sumPlan allocates its aggs slice while retaining the old counts slice.
		countCand := acquireRadixLocalPreAgg(countPlan, NullSemanticsSQL, minSumBytes)
		if countCand.disabled {
			t.Fatalf("expected COUNT(*) localPreAgg to fit in %d B", minSumBytes)
		}
		if countCand.retainedCapBytes() > minSumBytes {
			t.Fatalf("countCand retained=%d > %d", countCand.retainedCapBytes(), minSumBytes)
		}
		if countCand.projectedCapBytesFor(sumPlan, radixLocalPreAggMinBuckets, minMaxEntries) <= minSumBytes {
			t.Fatalf("test setup invariant: expected COUNT(*) candidate projected for SUM to exceed %d B", minSumBytes)
		}
		releaseRadixLocalPreAgg(countCand)

		sumLP := acquireRadixLocalPreAgg(sumPlan, NullSemanticsSQL, minSumBytes)
		defer releaseRadixLocalPreAgg(sumLP)
		if sumLP.disabled {
			t.Fatalf("expected minimum SUM localPreAgg to fit in %d B", minSumBytes)
		}
		if got := sumLP.retainedCapBytes(); got > minSumBytes {
			t.Fatalf("sumLP.retainedCapBytes()=%d exceeded budget=%d after resizing pooled COUNT(*) candidate", got, minSumBytes)
		}
	})

	t.Run("PrepareDictHashesDropsOrResizesOversizedScratch", func(t *testing.T) {
		var w radixPhase1Worker
		if _, _, _, ok := w.prepareDictHashes(1024, -1); !ok {
			t.Fatalf("expected unbounded prepareDictHashes(1024) to succeed")
		}
		if got := int64(cap(w.dictHashes))*8 + int64(cap(w.dictGen))*4; got < 1024*12 {
			t.Fatalf("expected warmed dict hash scratch >= %d B, got %d", 1024*12, got)
		}

		// Request a smaller dictionary under a tighter budget that fits the
		// smaller dictionary (128*12 = 1536 B <= 2048 B) but NOT the warmed
		// 12 KiB backing arrays.
		if _, _, _, ok := w.prepareDictHashes(128, 2048); !ok {
			t.Fatalf("expected bounded prepareDictHashes(128, 2048) to succeed")
		}
		if got := int64(cap(w.dictHashes))*8 + int64(cap(w.dictGen))*4; got > 2048 {
			t.Fatalf("retained dict hash scratch=%d B exceeded budget=2048 B", got)
		}

		// Rejecting admission under an even tighter budget must also release
		// oversized retained scratch rather than leaving it attached to w.
		if _, _, _, ok := w.prepareDictHashes(512, 1024); ok {
			t.Fatalf("expected bounded prepareDictHashes(512, 1024) to fail")
		}
		if got := int64(cap(w.dictHashes))*8 + int64(cap(w.dictGen))*4; got > 1024 {
			t.Fatalf("rejected prepareDictHashes left oversized scratch=%d B > budget=1024 B", got)
		}
	})

	t.Run("DenseScatterFallbackAndDeferredFlushDeductLUTBudget", func(t *testing.T) {
		// Construct (Int64, EXTRACT(DAY FROM str_ts), FlatDict String) + COUNT(*)
		// with NO precomputed string DictHashes.
		// - Computed LUT for 512 timestamps: 512*8 + 512 = 4608 B.
		// - String dict hash scratch for 512 strings: 512*12 = 6144 B.
		// - Budget = 8192 B: fits EITHER the LUT (4608 B) OR dict hashes (6144 B)
		//   alone, and prevents localPreAgg (min > 8192 B), so dense scatter runs
		//   with the live LUT retained and MUST NOT also allocate 6144 B dict hashes.
		const workerBudget = int64(8192)
		plan := &radixGroupByPlan{
			shape:               radixShapeInt64Int64String,
			numIntKeys:          2,
			hasStrKey:           true,
			strKeySlot:          2,
			countStarOnly:       true,
			packHashMask:        true,
			keyOffset:           8,
			fixedBytes:          28,
			preAggBit:           1,
			preAggFixedBytes:    36,
			supportsLocalPreAgg: true,
			intKeys: [2]radixIntKeySource{
				{colSlot: 0},
				{
					colSlot:      1,
					isExtract:    true,
					isStrExtract: true,
					extractField: extractFieldDay,
				},
			},
		}
		tsDict := make([]string, 512)
		for i := range tsDict {
			tsDict[i] = fmt.Sprintf("2024-01-%02d 00:00:00", (i%28)+1)
		}
		strArena := make([]byte, 0, 512*8)
		strOffsets := make([]uint32, 513)
		for i := 0; i < 512; i++ {
			strOffsets[i] = uint32(len(strArena))
			strArena = append(strArena, fmt.Sprintf("s%04d", i)...)
		}
		strOffsets[512] = uint32(len(strArena))

		const nRows = 64
		c0 := make([]int64, nRows)
		c1Codes := make([]uint32, nRows)
		c2Codes := make([]uint32, nRows)
		for i := 0; i < nRows; i++ {
			c0[i] = int64(i % 7)
			c1Codes[i] = uint32(i % 28)
			c2Codes[i] = uint32(i % 16)
		}
		batch := &collections.ProjectedColumnBatch{
			Rows: nRows,
			Columns: []collections.ProjectedColumnSlice{
				{Kind: collections.ProjectedColumnInt64, Int64s: c0},
				{Kind: collections.ProjectedColumnString, Dict: tsDict, DictCodesU32: c1Codes},
				{Kind: collections.ProjectedColumnString, DictArena: strArena, DictOffsets: strOffsets, DictCodesU32: c2Codes},
			},
		}

		cp := &CompiledPlan{opts: QueryOptions{NullSemantics: NullSemanticsSQL}}
		store := newRadixSpillStore(8, 64<<20, t.TempDir())
		defer store.Close()
		st := acquireRadixPhase1StagingBounded(8, 1024)
		w := &radixPhase1Worker{
			ctx:         context.Background(),
			staging:     st,
			bufs:        st.bufs,
			counts:      st.counts,
			oversizeCap: 1,
		}
		defer w.release()

		if err := cp.partitionBatchRadixWithLUTs(context.Background(), plan, batch, w, store, 61, 8, false, workerBudget, false, nil, nil, nil); err != nil {
			t.Fatalf("partitionBatchRadixWithLUTs dense scatter: %v", err)
		}
		dictHashRetained := int64(cap(w.dictHashes))*8 + int64(cap(w.dictGen))*4
		totalRetained := w.computedLUTRetainedBytes() + w.localPreAgg.retainedCapBytes() + dictHashRetained
		if totalRetained > workerBudget {
			t.Fatalf("dense scatter retained LUT(%d)+localPreAgg(%d)+dictHash(%d)=%d exceeded workerBudget=%d",
				w.computedLUTRetainedBytes(), w.localPreAgg.retainedCapBytes(), dictHashRetained, totalRetained, workerBudget)
		}

		// Now verify deferred composite-dictionary flush also deducts live LUT
		// bytes from the worker budget when DictHashes are absent.
		minMaxEntries := radixLocalPreAggMaxEntries / (radixLocalPreAggBuckets / radixLocalPreAggMinBuckets)
		minLP := plan.localPreAggBytes(radixLocalPreAggMinBuckets, minMaxEntries)
		flushWorkerBudget := minLP + w.computedLUTRetainedBytes() + 2048 // enough for LUT + localPreAgg, NOT + 6144 B dictHashes
		w2St := acquireRadixPhase1StagingBounded(8, 1024)
		w2 := &radixPhase1Worker{
			ctx:         context.Background(),
			staging:     w2St,
			bufs:        w2St.bufs,
			counts:      w2St.counts,
			oversizeCap: 1,
		}
		defer w2.release()
		lutState := radixBatchComputedLUTs{deferDictFlush: true, deferRawI64Sync: true}
		chunk := make([]int, nRows)
		for i := range chunk {
			chunk[i] = i
		}
		if err := cp.partitionBatchRadixWithLUTs(context.Background(), plan, batch, w2, store, 61, 8, false, flushWorkerBudget, true, chunk, nil, &lutState); err != nil {
			t.Fatalf("partitionBatchRadixWithLUTs chunked pre-agg: %v", err)
		}
		flushBudget := flushWorkerBudget
		if used := w2.computedLUTRetainedBytes(); used >= flushBudget {
			flushBudget = 0
		} else {
			flushBudget -= used
		}
		if err := w2.finishLocalPreAggDictBatch(context.Background(), &batch.Columns[2], store, 61, flushBudget); err != nil {
			t.Fatalf("finishLocalPreAggDictBatch: %v", err)
		}
		dictHashRetained2 := int64(cap(w2.dictHashes))*8 + int64(cap(w2.dictGen))*4
		totalRetained2 := w2.computedLUTRetainedBytes() + w2.localPreAgg.retainedCapBytes() + dictHashRetained2
		if totalRetained2 > flushWorkerBudget {
			t.Fatalf("deferred dict flush retained LUT(%d)+localPreAgg(%d)+dictHash(%d)=%d exceeded flushWorkerBudget=%d",
				w2.computedLUTRetainedBytes(), w2.localPreAgg.retainedCapBytes(), dictHashRetained2, totalRetained2, flushWorkerBudget)
		}
	})

	t.Run("DictHashScratchCountedInLUTAndLocalPreAggAndL1StageBudgeted", func(t *testing.T) {
		// 1. Two-batch LUT admission with retained dictHash scratch:
		//    Batch 1 warms 6,144 B of dictHash scratch; Batch 2 admits a 4,608 B
		//    computed LUT under an 8 KiB budget. Combined retained bytes must
		//    stay <= 8192 B (releasing dictHash scratch before admitting the LUT).
		const budget8K = int64(8192)
		var w radixPhase1Worker
		defer w.release()
		if _, _, _, ok := w.prepareDictHashes(512, 512*12); !ok {
			t.Fatalf("expected initial prepareDictHashes(512, 6144) to succeed")
		}
		if got := w.dictHashRetainedBytes(); got != 512*12 {
			t.Fatalf("dictHashRetainedBytes=%d, want 6144", got)
		}
		tsDict := make([]string, 512)
		for i := range tsDict {
			tsDict[i] = fmt.Sprintf("2024-01-%02d 00:00:00", (i%28)+1)
		}
		codes := make([]uint32, 32)
		for i := range codes {
			codes[i] = uint32(i % 28)
		}
		planLUT := &radixGroupByPlan{
			shape:      radixShapeInt64,
			numIntKeys: 1,
			intKeys: [2]radixIntKeySource{{
				colSlot:      0,
				isExtract:    true,
				isStrExtract: true,
				extractField: extractFieldDay,
			}},
		}
		batchLUT := &collections.ProjectedColumnBatch{
			Rows: 32,
			Columns: []collections.ProjectedColumnSlice{{
				Kind:         collections.ProjectedColumnString,
				Dict:         tsDict,
				DictCodesU32: codes,
			}},
		}
		if _, err := prepareRadixBatchComputedLUTsWithBudget(planLUT, batchLUT, &w, false, budget8K); err != nil {
			t.Fatalf("prepareRadixBatchComputedLUTsWithBudget: %v", err)
		}
		if w.computedLUTRetainedBytes() == 0 {
			t.Fatalf("expected computed LUT to be admitted under budget=%d", budget8K)
		}
		if w.dictHashRetainedBytes() != 0 {
			t.Fatalf("expected dictHash scratch to be released before admitting LUT; retained=%d", w.dictHashRetainedBytes())
		}
		if total := w.computedLUTRetainedBytes() + w.dictHashRetainedBytes(); total > budget8K {
			t.Fatalf("LUT(%d)+dictHash(%d)=%d exceeded budget=%d",
				w.computedLUTRetainedBytes(), w.dictHashRetainedBytes(), total, budget8K)
		}

		// 2. Dense scatter (without precomputed DictHashes) -> localPreAgg
		//    (with precomputed DictHashes): retained localPreAgg + dictHash
		//    must stay <= workerBudget.
		minMaxEntries := radixLocalPreAggMaxEntries / (radixLocalPreAggBuckets / radixLocalPreAggMinBuckets)
		planComp := &radixGroupByPlan{
			shape:               radixShapeInt64String,
			numIntKeys:          1,
			hasStrKey:           true,
			strKeySlot:          1,
			countStarOnly:       true,
			packHashMask:        true,
			keyOffset:           8,
			fixedBytes:          20,
			preAggBit:           1,
			preAggFixedBytes:    28,
			supportsLocalPreAgg: true,
			intKeys:             [2]radixIntKeySource{{colSlot: 0}},
		}
		minLP := planComp.localPreAggBytes(radixLocalPreAggMinBuckets, minMaxEntries)
		transBudget := minLP + 1024 // fits minLP, NOT minLP + 6144 B dictHashes
		store := newRadixSpillStore(8, 64<<20, t.TempDir())
		defer store.Close()
		st := acquireRadixPhase1StagingBounded(8, 1024)
		w2 := &radixPhase1Worker{
			ctx:         context.Background(),
			staging:     st,
			bufs:        st.bufs,
			counts:      st.counts,
			oversizeCap: 1,
		}
		defer w2.release()
		if _, _, _, ok := w2.prepareDictHashes(512, transBudget); !ok {
			t.Fatalf("expected warm prepareDictHashes(512, %d) to succeed", transBudget)
		}
		strArena := make([]byte, 0, 512*8)
		strOffsets := make([]uint32, 513)
		strHashes := make([]uint64, 512)
		for i := 0; i < 512; i++ {
			strOffsets[i] = uint32(len(strArena))
			s := fmt.Sprintf("k%04d", i)
			strArena = append(strArena, s...)
			strHashes[i] = uint64(i+1) * 0x9e3779b97f4a7c15
		}
		strOffsets[512] = uint32(len(strArena))
		c0 := make([]int64, 64)
		c1 := make([]uint32, 64)
		for i := range c0 {
			c0[i] = int64(i % 4)
			c1[i] = uint32(i % 4)
		}
		batchPreHash := &collections.ProjectedColumnBatch{
			Rows: 64,
			Columns: []collections.ProjectedColumnSlice{
				{Kind: collections.ProjectedColumnInt64, Int64s: c0},
				{Kind: collections.ProjectedColumnString, DictArena: strArena, DictOffsets: strOffsets, DictHashes: strHashes, DictCodesU32: c1},
			},
		}
		cp := &CompiledPlan{opts: QueryOptions{NullSemantics: NullSemanticsSQL}}
		if err := cp.partitionBatchRadixWithLUTs(context.Background(), planComp, batchPreHash, w2, store, 61, 8, false, transBudget, false, nil, nil, nil); err != nil {
			t.Fatalf("partitionBatchRadixWithLUTs transition: %v", err)
		}
		if total := w2.localPreAgg.retainedCapBytes() + w2.dictHashRetainedBytes() + w2.computedLUTRetainedBytes(); total > transBudget {
			t.Fatalf("transition localPreAgg(%d)+dictHash(%d)+LUT(%d)=%d exceeded transBudget=%d",
				w2.localPreAgg.retainedCapBytes(), w2.dictHashRetainedBytes(), w2.computedLUTRetainedBytes(), total, transBudget)
		}

		// 3. Two-pass scatter scratch uses one aligned backing buffer shared across
		//    40-byte (l1PairStage, 320 KiB) and 32-byte (l1Rec4Stage, 256 KiB) modes:
		//    alternating modes reuses the same backing storage with zero extra
		//    allocation, grows only when wider bytes are needed, preserves the 32B
		//    buffer when growing to 40B fails budget, and releases cleanly.
		var extraMem atomic.Int64
		w3 := &radixPhase1Worker{
			oversizeMem: &extraMem,
			oversizeCap: 400 << 10, // fits 320 KiB once; NOT two separate buffers (576 KiB)
		}
		s5, ok := w3.tryAcquireL1PairStage(8192, nil)
		if !ok || len(s5) != 8192 {
			t.Fatalf("expected l1PairStage(8192) to fit in 400 KiB cap")
		}
		basePtr := unsafe.Pointer(unsafe.SliceData(s5))
		if got := extraMem.Load(); got != 320<<10 {
			t.Fatalf("after l1PairStage extraMem=%d, want %d", got, 320<<10)
		}
		s4, ok := w3.tryAcquireL1Rec4Stage(8192, nil)
		if !ok || len(s4) != 8192 {
			t.Fatalf("expected l1Rec4Stage(8192) to reuse backing buffer")
		}
		if unsafe.Pointer(unsafe.SliceData(s4)) != basePtr {
			t.Fatalf("expected l1Rec4Stage to reuse l1PairStage backing array without reallocating")
		}
		if got := extraMem.Load(); got != 320<<10 {
			t.Fatalf("after reusing 320 KiB backing buffer for l1Rec4Stage extraMem=%d, want %d", got, 320<<10)
		}
		w3.release()
		if got := extraMem.Load(); got != 0 {
			t.Fatalf("after w3.release() extraMem=%d, want 0", got)
		}

		// Under a 400 KiB cap: 256 KiB (l1Rec4Stage) fits, growing to 320 KiB
		// (l1PairStage) requires 256 + 320 = 576 KiB transient peak so it MUST
		// be denied while preserving the existing 256 KiB buffer intact.
		wMid := &radixPhase1Worker{
			oversizeMem: &extraMem,
			oversizeCap: 400 << 10,
		}
		s4Mid, ok := wMid.tryAcquireL1Rec4Stage(8192, nil)
		if !ok || len(s4Mid) != 8192 {
			t.Fatalf("expected l1Rec4Stage(8192) to fit in 400 KiB cap")
		}
		midPtr := unsafe.Pointer(unsafe.SliceData(s4Mid))
		if _, ok := wMid.tryAcquireL1PairStage(8192, nil); ok {
			t.Fatalf("expected l1PairStage(8192) growth rejected under 400 KiB cap (256+320=576 KiB transient peak)")
		}
		if got := extraMem.Load(); got != 256<<10 {
			t.Fatalf("after denied growth extraMem=%d, want %d", got, 256<<10)
		}
		if s4Again, ok := wMid.tryAcquireL1Rec4Stage(8192, nil); !ok || unsafe.Pointer(unsafe.SliceData(s4Again)) != midPtr {
			t.Fatalf("expected existing 256 KiB l1Rec4Stage buffer preserved after wider growth denial")
		}
		wMid.release()
		if got := extraMem.Load(); got != 0 {
			t.Fatalf("after wMid.release() extraMem=%d, want 0", got)
		}

		// Under a 600 KiB cap: 256 + 320 = 576 KiB fits during growth, and
		// after swapping the old 256 KiB charge is refunded leaving 320 KiB.
		wGrow := &radixPhase1Worker{
			oversizeMem: &extraMem,
			oversizeCap: 600 << 10,
		}
		if _, ok := wGrow.tryAcquireL1Rec4Stage(8192, nil); !ok {
			t.Fatalf("expected l1Rec4Stage(8192) to fit in 600 KiB cap")
		}
		if _, ok := wGrow.tryAcquireL1PairStage(8192, nil); !ok {
			t.Fatalf("expected l1PairStage(8192) growth to succeed under 600 KiB cap")
		}
		if got := extraMem.Load(); got != 320<<10 {
			t.Fatalf("after growth swap extraMem=%d, want %d", got, 320<<10)
		}
		wGrow.release()
		if got := extraMem.Load(); got != 0 {
			t.Fatalf("after wGrow.release() extraMem=%d, want 0", got)
		}

		// Tight 128 KiB cap must reject both 2-pass buffers cleanly.
		w4 := &radixPhase1Worker{
			oversizeMem: &extraMem,
			oversizeCap: 128 << 10,
		}
		if _, ok := w4.tryAcquireL1PairStage(8192, nil); ok {
			t.Fatalf("expected l1PairStage(8192) rejected under 128 KiB cap")
		}
		if _, ok := w4.tryAcquireL1Rec4Stage(8192, nil); ok {
			t.Fatalf("expected l1Rec4Stage(8192) rejected under 128 KiB cap")
		}
		if got := extraMem.Load(); got != 0 {
			t.Fatalf("rejected 2-pass stage left extraMem=%d, want 0", got)
		}

		// 4. Shared Phase 1 store budget: L1 scratch uses phase1BudgetMu via
		//    tryReserveScratchMem, is excluded from releasable peer extra memory
		//    in reserveOversize (no hang when peer holds retained scratch), and
		//    a worker reclaims its own idle scratch before retrying admission.
		sharedStore := newRadixSpillStore(8, 64<<20, t.TempDir())
		defer sharedStore.Close()
		var sharedExtra atomic.Int64
		sharedStore.setPhase1SharedBudget(&sharedExtra, 400<<10)
		wSelf := &radixPhase1Worker{
			ctx:            context.Background(),
			phase1Store:    sharedStore,
			oversizeMem:    &sharedExtra,
			oversizeCap:    400 << 10,
			oversizeByPart: make([]int64, 8),
		}
		if _, ok := wSelf.tryAcquireL1PairStage(8192, sharedStore); !ok {
			t.Fatalf("expected shared l1PairStage(8192) to fit in 400 KiB cap")
		}
		if got := sharedStore.phase1ScratchMem.Load(); got != 320<<10 {
			t.Fatalf("phase1ScratchMem=%d, want %d", got, 320<<10)
		}
		// Worker requests 200 KiB oversize record: fits ONLY after reclaiming
		// its own idle 320 KiB L1 scratch (must succeed immediately without hanging).
		if err := wSelf.reserveOversizeBuf(0, 200<<10, sharedStore); err != nil {
			t.Fatalf("reserveOversizeBuf after self L1 scratch reclaim: %v", err)
		}
		if wSelf.l1StageMem != 0 || sharedStore.phase1ScratchMem.Load() != 0 {
			t.Fatalf("expected self L1 scratch reclaimed: l1StageMem=%d scratchMem=%d", wSelf.l1StageMem, sharedStore.phase1ScratchMem.Load())
		}
		wSelf.releaseOversizePart(0)

		// Now peer holds 320 KiB retained L1 scratch; waiter requests 200 KiB
		// oversize record (320 + 200 > 400 KiB). Because peer's scratch is
		// retained until scan end (not transient), waiter must immediately return
		// errRadixOversizeAdmission instead of parking indefinitely.
		wPeer := &radixPhase1Worker{
			ctx:         context.Background(),
			phase1Store: sharedStore,
			oversizeMem: &sharedExtra,
			oversizeCap: 400 << 10,
		}
		if _, ok := wPeer.tryAcquireL1PairStage(8192, sharedStore); !ok {
			t.Fatalf("expected peer l1PairStage(8192) to fit")
		}
		errCh := make(chan error, 1)
		go func() {
			errCh <- wSelf.reserveOversizeBuf(0, 200<<10, sharedStore)
		}()
		select {
		case gotErr := <-errCh:
			if !errors.Is(gotErr, errRadixOversizeAdmission) {
				t.Fatalf("expected errRadixOversizeAdmission when only peer scratch is held, got %v", gotErr)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("reserveOversize hung waiting on retained peer L1 scratch")
		}
		wPeer.release()
		wSelf.release()
		if sharedExtra.Load() != 0 || sharedStore.phase1ScratchMem.Load() != 0 {
			t.Fatalf("leaked shared mem after release: extra=%d scratch=%d", sharedExtra.Load(), sharedStore.phase1ScratchMem.Load())
		}

		// 5. Negative flat-dictionary code (-1) and empty dictOffsets must return
		//    NULL cleanly without uint64(-1)+1 wraparound panic on dictOffsets[-1].
		hoistedInt := &radixHoistedIntKey{
			strKind:     1,
			dictCodes:   []int64{-1, 0, 1},
			dictArena:   []byte("ab"),
			dictOffsets: []uint32{0, 2},
		}
		if b, isNull := hoistedInt.readStrBytes(0); !isNull || b != nil {
			t.Fatalf("hoistedInt.readStrBytes(code=-1) = (%q, %v), want (nil, true)", string(b), isNull)
		}
		if b, isNull := hoistedInt.readStrBytes(1); isNull || string(b) != "ab" {
			t.Fatalf("hoistedInt.readStrBytes(code=0) = (%q, %v), want (\"ab\", false)", string(b), isNull)
		}
		if b, isNull := hoistedInt.readStrBytes(2); !isNull || b != nil {
			t.Fatalf("hoistedInt.readStrBytes(code=1 OOB) = (%q, %v), want (nil, true)", string(b), isNull)
		}
		hoistedEmpty := &radixHoistedIntKey{
			strKind:   1,
			dictCodes: []int64{-1, 0},
		}
		if b, isNull := hoistedEmpty.readStrBytes(0); !isNull || b != nil {
			t.Fatalf("hoistedEmpty.readStrBytes(code=-1) = (%q, %v), want (nil, true)", string(b), isNull)
		}
	})
}

func TestRadixSelectionBudget_TinyBudgetPrunedQueryFallsBack(t *testing.T) {
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() {
		_ = d.Close()
		cleanup()
	}()
	mgr := collections.NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()

	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "row",
		"column_sidecars": {
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "grp", "path": "grp", "value_type": "int64", "nullable": false, "owner": "typed_column_part"},
				{"name": "val", "path": "val", "value_type": "int64", "nullable": false, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal options: %v", err)
	}
	meta := collections.CollectionMeta{
		Name:    "radix_tiny_budget_pruned",
		Options: colOpts,
	}
	if _, err := mgr.CreateCollection(&meta); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	const nRows = 128
	ids := make([][]byte, nRows)
	docs := make([][]byte, nRows)
	for i := 0; i < nRows; i++ {
		ids[i] = []byte(fmt.Sprintf("r%04d", i))
		docs[i] = []byte(fmt.Sprintf(`{"grp":%d,"val":%d}`, i%8, i+1))
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	plan := QueryPlan{
		CollectionName: meta.Name,
		Filter:         Gt(Field("val"), Lit(Int64Value(999999))),
		GroupBy: &GroupBySpec{
			Keys: []NamedExpr{{Name: "grp", Expr: Field("grp")}},
			Aggs: []AggSpec{{Name: "cnt", Op: AggCountStar}},
		},
	}
	// Budget below 64B cannot fit even 1 selection index in maxMem/8 on 64-bit,
	// so the radix pre-scan admission must fall back to the general executor,
	// which prunes every part via zone maps and returns 0 rows cleanly.
	cp, err := Compile(col, mgr, plan, QueryOptions{
		NullSemantics:  NullSemanticsSQL,
		MaxMemoryBytes: 32,
	})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	res, err := cp.Execute(context.Background())
	if err != nil {
		t.Fatalf("Execute pruned query with 32B budget: %v", err)
	}
	if len(res.Rows) != 0 {
		t.Fatalf("got %d rows, want 0", len(res.Rows))
	}
}

func TestRadixGrowthPeakAndSpillHysteresis(t *testing.T) {
	// 1. prepareDictHashes growing 1024 -> 2048 under exact final-capacity budget
	//    (2048 * 12 = 24 KiB) must release prior slices and reset dictCurGen
	//    instead of overlapping old + new buffers (32 KiB).
	w := &radixPhase1Worker{}
	h1, g1, cg1, ok := w.prepareDictHashes(1024, 24<<10)
	if !ok || len(h1) != 1024 || len(g1) != 1024 || cg1 != 1 {
		t.Fatalf("initial prepareDictHashes(1024): ok=%v lenH=%d lenG=%d cg=%d", ok, len(h1), len(g1), cg1)
	}
	h2, g2, cg2, ok := w.prepareDictHashes(2048, 24<<10)
	if !ok || len(h2) != 2048 || len(g2) != 2048 || cg2 != 1 {
		t.Fatalf("growth prepareDictHashes(2048) under 24KiB: ok=%v lenH=%d lenG=%d cg=%d", ok, len(h2), len(g2), cg2)
	}
	if int64(cap(w.dictHashes))*8+int64(cap(w.dictGen))*4 > 24<<10 {
		t.Fatalf("retained dict hash scratch exceeded 24KiB: %d", int64(cap(w.dictHashes))*8+int64(cap(w.dictGen))*4)
	}

	// 2. AppendChunk preserves spill hysteresis when incoming resident slab
	//    crosses spillTrigger (evicts toward spillEvictTarget, not just fit-only).
	store := newRadixSpillStore(8, 32<<10, t.TempDir())
	defer store.Close()
	store.spillTrigger = 16 << 10
	payload := make([]byte, 4096)
	for i := range payload {
		payload[i] = 'A'
	}
	for p := 0; p < 8; p++ {
		if err := store.AppendChunk(p, payload, 1); err != nil {
			t.Fatalf("AppendChunk(%d): %v", p, err)
		}
	}
	if store.spilledBytes.Load() == 0 {
		t.Fatalf("expected spill to occur across 8 x 4KiB chunks under 16KiB trigger")
	}
	if live := store.liveMemBytes.Load(); live > store.spillTrigger {
		t.Fatalf("liveMemBytes=%d exceeded spillTrigger=%d", live, store.spillTrigger)
	}

	// 3. Computed LUT growth from 1024 -> 2048 under tight 18 KiB budget keeps
	//    extractVals and extractNull paired and fits without overlap.
	wLUT := &radixPhase1Worker{}
	wLUT.extractVals[0] = make([]int64, 1024)
	wLUT.extractNull[0] = make([]uint8, 1024)
	plan := &radixGroupByPlan{
		numIntKeys: 1,
		intKeys: [2]radixIntKeySource{{
			colSlot:      0,
			isExtract:    true,
			isStrExtract: true,
			extractField: extractFieldHour,
		}},
	}
	dict := make([]string, 2048)
	var arena []byte
	offsets := make([]uint32, len(dict)+1)
	for i := range dict {
		s := fmt.Sprintf("2026-01-01 %02d:00:00", i%24)
		offsets[i] = uint32(len(arena))
		arena = append(arena, s...)
	}
	offsets[len(dict)] = uint32(len(arena))
	batch := &collections.ProjectedColumnBatch{
		Rows: 1,
		Columns: []collections.ProjectedColumnSlice{{
			Kind:        collections.ProjectedColumnString,
			DictArena:   arena,
			DictOffsets: offsets,
			DictCodes:   []int64{0},
		}},
	}
	out, err := prepareRadixBatchComputedLUTsWithBudget(plan, batch, wLUT, false, 18<<10)
	if err != nil {
		t.Fatalf("prepareRadixBatchComputedLUTsWithBudget: %v", err)
	}
	if !out.hasExtLUT[0] || len(wLUT.extractVals[0]) != 2048 || len(wLUT.extractNull[0]) != 2048 {
		t.Fatalf("computed LUT growth under 18KiB failed: hasExtLUT=%v lenVals=%d lenNull=%d", out.hasExtLUT[0], len(wLUT.extractVals[0]), len(wLUT.extractNull[0]))
	}
}

func TestRadixPhase1SampledPlainIntSkipsUnusedPreAggReserve(t *testing.T) {
	// Plain integer GROUP BY has supportsLocalPreAgg=true, hasStrKey=false,
	// dictPreAggStr=false, and no computed-key LUTs. In a sampled pass
	// (isSampled=true), local pre-aggregation is disabled, so Phase 1 must not
	// deduct an unused maxMem/8 preAggMemCap from the staging/spill budget.
	plainInt := &radixGroupByPlan{
		numIntKeys:          1,
		supportsLocalPreAgg: true,
	}
	if radixPhase1NeedsScratch(plainInt, true) {
		t.Fatalf("sampled plain-integer plan should skip unused Phase-1 scratch reserve")
	}
	if !radixPhase1NeedsScratch(plainInt, false) {
		t.Fatalf("unsampled plain-integer plan with local pre-agg should retain Phase-1 scratch reserve")
	}
	strPlan := &radixGroupByPlan{hasStrKey: true}
	if !radixPhase1NeedsScratch(strPlan, true) {
		t.Fatalf("sampled string-key plan must retain Phase-1 scratch reserve")
	}
	dictPreAgg := &radixGroupByPlan{dictPreAggStr: true}
	if !radixPhase1NeedsScratch(dictPreAgg, true) {
		t.Fatalf("sampled dictPreAggStr plan must retain Phase-1 scratch reserve")
	}
	computedInt := &radixGroupByPlan{
		numIntKeys: 1,
		intKeys:    [2]radixIntKeySource{{isExtract: true}},
	}
	if !radixPhase1NeedsScratch(computedInt, true) {
		t.Fatalf("sampled computed-key LUT plan must retain Phase-1 scratch reserve")
	}
}

func TestColumnarLeadingSafeZonePruningWithFallibleResidual(t *testing.T) {
	d, cleanup, err := treedb.OpenBackendWithCachedLeafLog(treedb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() {
		_ = d.Close()
		cleanup()
	}()
	mgr := collections.NewCollectionManager(d)
	defer func() { _ = mgr.Close() }()

	var colOpts collections.CollectionOptions
	if err := json.Unmarshal([]byte(`{
		"document_format": "json",
		"primary_layout": "row",
		"column_sidecars": {
			"profile_support": "benchmark-relaxed",
			"columns": [
				{"name": "id", "path": "id", "value_type": "int64", "nullable": true, "owner": "typed_column_part"},
				{"name": "tag", "path": "tag", "value_type": "string", "nullable": true, "dictionary": true, "owner": "typed_column_part"},
				{"name": "x", "path": "x", "value_type": "int64", "nullable": false, "owner": "typed_column_part"}
			]
		}
	}`), &colOpts); err != nil {
		t.Fatalf("unmarshal options: %v", err)
	}

	makeCol := func(name string, includeNullID bool) *collections.Collection {
		meta := collections.CollectionMeta{Name: name, Options: colOpts}
		if _, err := mgr.CreateCollection(&meta); err != nil {
			t.Fatalf("CreateCollection %s: %v", name, err)
		}
		col, err := mgr.OpenCollection(name)
		if err != nil {
			t.Fatalf("OpenCollection %s: %v", name, err)
		}
		const nRows = 64
		ids := make([][]byte, nRows)
		docs := make([][]byte, nRows)
		for i := 0; i < nRows; i++ {
			ids[i] = []byte(fmt.Sprintf("r%04d", i))
			if includeNullID && i == 0 {
				docs[i] = []byte(fmt.Sprintf(`{"id":null,"tag":null,"x":%d}`, math.MaxInt64))
			} else {
				docs[i] = []byte(fmt.Sprintf(`{"id":%d,"tag":"other-%04d","x":%d}`, 100+i, i, math.MaxInt64))
			}
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("InsertBatch %s: %v", name, err)
		}
		return col
	}

	fallibleMul := Gt(&Expr{Kind: ExprBinary, BinOp: OpMul, Left: Field("x"), Right: Field("x")}, Lit(Int64Value(0)))
	leadEq := Eq(Field("id"), Lit(Int64Value(42)))

	// 1. Prunable non-null range: id in [100..163] with NullCount==0 and
	//    filter `id = 42 AND x * x > 0` must prune the part via leading zone
	//    predicate so it returns 0 rows without triggering overflow or
	//    hitting MaxScanDocs=1.
	colNoNull := makeCol("zone_lead_nonnull", false)
	cpPrune, err := Compile(colNoNull, mgr, QueryPlan{
		CollectionName: "zone_lead_nonnull",
		Filter:         And(leadEq, fallibleMul),
		PostProject:    []NamedExpr{{Name: "id", Expr: Field("id")}},
	}, QueryOptions{
		NullSemantics: NullSemanticsSQL,
		MaxScanDocs:   1,
	})
	if err != nil {
		t.Fatalf("Compile prunable non-null: %v", err)
	}
	resPrune, err := cpPrune.Execute(context.Background())
	if err != nil {
		t.Fatalf("Execute prunable non-null range should prune part (got err=%v)", err)
	}
	if len(resPrune.Rows) != 0 {
		t.Fatalf("prunable non-null range got %d rows, want 0", len(resPrune.Rows))
	}

	// 2. NULL leading value: `id = 42 AND x * x > 0` when a row has id=NULL
	//    must NOT prune the part because NULL AND (x*x > 0) must still
	//    evaluate the fallible RHS and return an overflow error.
	colWithNull := makeCol("zone_lead_withnull", true)
	cpNull, err := Compile(colWithNull, mgr, QueryPlan{
		CollectionName: "zone_lead_withnull",
		Filter:         And(leadEq, fallibleMul),
		PostProject:    []NamedExpr{{Name: "id", Expr: Field("id")}},
	}, QueryOptions{
		NullSemantics: NullSemanticsSQL,
	})
	if err != nil {
		t.Fatalf("Compile null leading: %v", err)
	}
	if _, err := cpNull.Execute(context.Background()); err == nil {
		t.Fatalf("NULL leading value with fallible RHS must NOT prune; expected overflow error, got nil")
	}

	// 3. Reversed conjunct order: `x * x > 0 AND id = 42` on non-null range
	//    must NOT push `id = 42` ahead of the fallible LHS; expected overflow error.
	cpRev, err := Compile(colNoNull, mgr, QueryPlan{
		CollectionName: "zone_lead_nonnull",
		Filter:         And(fallibleMul, leadEq),
		PostProject:    []NamedExpr{{Name: "id", Expr: Field("id")}},
	}, QueryOptions{
		NullSemantics: NullSemanticsSQL,
	})
	if err != nil {
		t.Fatalf("Compile reversed order: %v", err)
	}
	if _, err := cpRev.Execute(context.Background()); err == nil {
		t.Fatalf("reversed conjunct order `x * x > 0 AND id = 42` must NOT prune; expected overflow error, got nil")
	}

	// 4. Cold-vs-warm string zone-cache regression: `tag = 'keep' AND x * x > 0`
	//    on a nullable string column must still prune on both cold and warm runs
	//    when NullCount==0, and must NOT prune on either cold or warm runs when
	//    a row has tag=NULL (even after projectedPartNullableZoneCache is warmed).
	strLeadEq := Eq(Field("tag"), Lit(StringValue("keep")))
	for run := 0; run < 2; run++ {
		phase := "cold"
		if run == 1 {
			phase = "warm"
		}
		cpStrPrune, err := Compile(colNoNull, mgr, QueryPlan{
			CollectionName: "zone_lead_nonnull",
			Filter:         And(strLeadEq, fallibleMul),
			PostProject:    []NamedExpr{{Name: "tag", Expr: Field("tag")}},
		}, QueryOptions{
			NullSemantics: NullSemanticsSQL,
			MaxScanDocs:   1,
		})
		if err != nil {
			t.Fatalf("Compile string prunable (%s): %v", phase, err)
		}
		resStrPrune, err := cpStrPrune.Execute(context.Background())
		if err != nil {
			t.Fatalf("Execute string prunable (%s) should prune part (got err=%v)", phase, err)
		}
		if len(resStrPrune.Rows) != 0 {
			t.Fatalf("string prunable (%s) got %d rows, want 0", phase, len(resStrPrune.Rows))
		}

		cpStrNull, err := Compile(colWithNull, mgr, QueryPlan{
			CollectionName: "zone_lead_withnull",
			Filter:         And(strLeadEq, fallibleMul),
			PostProject:    []NamedExpr{{Name: "tag", Expr: Field("tag")}},
		}, QueryOptions{
			NullSemantics: NullSemanticsSQL,
		})
		if err != nil {
			t.Fatalf("Compile string null leading (%s): %v", phase, err)
		}
		if _, err := cpStrNull.Execute(context.Background()); err == nil {
			t.Fatalf("NULL leading string value with fallible RHS (%s) must NOT prune; expected overflow error, got nil", phase)
		}
	}
}
