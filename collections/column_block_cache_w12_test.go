package collections

import (
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"testing"

	"treedb.dev/internal/typedcolumn"
)

func TestColumnBlockCache_W12_CrossShardGlobalApproxLRUEviction(t *testing.T) {
	// 16 MiB budget -> 16 shards. Fill cache with cold column A dicts (~16 MiB),
	// then shift working set to column B dicts (~8 MiB, fitting comfortably in
	// budget). Power-of-4-choices global approximate LRU must evict cold column
	// A entries before freshly admitted column B entries so Pass 2 of column B
	// achieves ~100% hit rate.
	const maxBytes int64 = 16 << 20
	cache := newColumnBlockCache(maxBytes)
	defer cache.Close()

	makeDict := func(tag string, partIdx int, numEntries int) *columnBlockCachedDict {
		vals := make([]string, numEntries)
		for i := 0; i < numEntries; i++ {
			vals[i] = fmt.Sprintf("https://%s.example.org/p%04d/item-%05d-padding-xxxxxxxxxxxxxxxxxxxx", tag, partIdx, i)
		}
		return newColumnBlockCachedDictFromFlat(nil, nil, vals, nil, nil)
	}

	const numHotParts = 96
	const numColdParts = 130

	// Phase 1: Warm fitting column A ("url", ~7.5 MiB < 50% of budget).
	hotPKs := make([]columnBlockPartKey, numHotParts)
	for p := 0; p < numHotParts; p++ {
		hotPKs[p] = i5BlockCachePartKey("/tmp/w12_shift", "ns", uint32(1000+p), 0)
		if !cache.putDict(hotPKs[p], "url", columnBlockDictModeValuesByCode, makeDict("url-init", p, 1024)) {
			t.Fatalf("initial putDict url part %d failed", p)
		}
	}

	// Phase 2: Fill the cache with columns B ("referer") and C ("title") (~20 MiB > 16 MiB)
	// so column A ("url") is displaced.
	for p := 0; p < numColdParts; p++ {
		pk := i5BlockCachePartKey("/tmp/w12_shift", "ns", uint32(p+1), 0)
		cache.putDict(pk, "referer", columnBlockDictModeValuesByCode, makeDict("referer", p, 1024))
		cache.putDict(pk, "title", columnBlockDictModeValuesByCode, makeDict("title", p, 1024))
	}
	if st := cache.Stats(); st.UsedBytes < maxBytes*90/100 {
		t.Fatalf("expected cold fill >= 90%% of budget, got used=%d max=%d", st.UsedBytes, maxBytes)
	}
	displacedHits := 0
	for p := 0; p < numHotParts; p++ {
		if _, ok := cache.getDict(hotPKs[p], "url", columnBlockDictModeValuesByCode); ok {
			displacedHits++
		}
	}
	if displacedHits == numHotParts {
		t.Fatalf("expected column A (url) to be displaced by B/C fill, got %d/%d still resident", displacedHits, numHotParts)
	}

	// Phase 3: Return to displaced column A ("url") — Pass 1 re-admits all misses,
	// Pass 2 must achieve 100% dictionary hit rate.
	for p := 0; p < numHotParts; p++ {
		if _, ok := cache.getDict(hotPKs[p], "url", columnBlockDictModeValuesByCode); !ok {
			if !cache.putDict(hotPKs[p], "url", columnBlockDictModeValuesByCode, makeDict("url-return", p, 1024)) {
				t.Fatalf("return putDict url part %d failed", p)
			}
		}
	}

	hotHits := 0
	for p := 0; p < numHotParts; p++ {
		if _, ok := cache.getDict(hotPKs[p], "url", columnBlockDictModeValuesByCode); ok {
			hotHits++
		}
	}
	if hotHits != numHotParts {
		t.Fatalf("working-set return hot hits=%d/%d, want 100%% retention (stats=%+v)", hotHits, numHotParts, cache.Stats())
	}
	if st := cache.Stats(); st.UsedBytes < 0 || st.UsedBytes > maxBytes {
		t.Fatalf("budget violated: used=%d max=%d", st.UsedBytes, maxBytes)
	}
}

func TestColumnBlockCache_W12_MemoryLimitAdaptiveShedding(t *testing.T) {
	const maxBytes int64 = 16 << 20
	cache := newColumnBlockCache(maxBytes)
	defer cache.Close()

	var (
		simLimit   atomic.Int64
		simUsed    atomic.Int64
		simGCCycle atomic.Uint64
	)
	simLimit.Store(math.MaxInt64) // start with GOMEMLIMIT unset
	cache.memLimitFn = func() int64 { return simLimit.Load() }
	cache.memUsageFn = func() (int64, uint64, bool) {
		return simUsed.Load(), simGCCycle.Load(), true
	}

	makeGran := func(seed int64) *columnBlockCachedGranule {
		vals := make([]int64, 16384) // 128 KiB
		vals[0] = (int64(1) << 40) + seed
		return newColumnBlockCachedInt64Granule(vals, nil, nil)
	}

	// Populate 64 cold entries (~8 MiB) then 24 hot entries (~3 MiB) = ~11 MiB total.
	const numCold = 64
	const numHot = 24
	coldPKs := make([]columnBlockPartKey, numCold)
	hotPKs := make([]columnBlockPartKey, numHot)
	for i := 0; i < numCold; i++ {
		coldPKs[i] = i5BlockCachePartKey("/tmp/w12_mem", "ns", uint32(i+1), 0)
		if !cache.putGranule(coldPKs[i], "cold_col", 0, makeGran(int64(i))) {
			t.Fatalf("put cold granule %d failed", i)
		}
	}
	for i := 0; i < numHot; i++ {
		hotPKs[i] = i5BlockCachePartKey("/tmp/w12_mem", "ns", uint32(1000+i), 0)
		if !cache.putGranule(hotPKs[i], "hot_col", 0, makeGran(int64(1000+i))) {
			t.Fatalf("put hot granule %d failed", i)
		}
	}
	beforeUsed := cache.Stats().UsedBytes
	if beforeUsed < 10<<20 {
		t.Fatalf("expected >= 10 MiB populated, got %d", beforeUsed)
	}

	// 1. With GOMEMLIMIT unset, maybeTrimForMemoryLimit must be a no-op.
	simUsed.Store(30 << 20)
	cache.maybeTrimForMemoryLimit()
	if got := cache.Stats().UsedBytes; got != beforeUsed {
		t.Fatalf("unset GOMEMLIMIT unexpectedly trimmed cache: before=%d after=%d", beforeUsed, got)
	}

	// 2. With GOMEMLIMIT=20 MiB and runtimeUsed=14 MiB (70% <= 78% high-water), must not trim.
	simLimit.Store(20 << 20)
	simUsed.Store(14 << 20)
	simGCCycle.Store(10)
	cache.maybeTrimForMemoryLimit()
	if got := cache.Stats().UsedBytes; got != beforeUsed {
		t.Fatalf("below high-water unexpectedly trimmed cache: before=%d after=%d", beforeUsed, got)
	}

	// 3. Push runtimeUsed=18 MiB (90% > 78% of 20 MiB; target=13 MiB -> excess=5 MiB).
	// Must shed ~5 MiB of the globally OLDEST cold entries while retaining hot entries.
	simUsed.Store(18 << 20)
	cache.maybeTrimForMemoryLimit()
	afterTrim1 := cache.Stats().UsedBytes
	if afterTrim1 >= beforeUsed-(4<<20) {
		t.Fatalf("expected >= 4 MiB shed under memory pressure: before=%d after=%d", beforeUsed, afterTrim1)
	}
	hotSurviving := 0
	for i := 0; i < numHot; i++ {
		if _, ok := cache.getGranule(hotPKs[i], "hot_col", 0); ok {
			hotSurviving++
		}
	}
	if hotSurviving != numHot {
		t.Fatalf("memory pressure trim evicted hot entries: surviving=%d/%d (before=%d after=%d)",
			hotSurviving, numHot, beforeUsed, afterTrim1)
	}

	// 4. Same GC cycle guard: calling again while simGCCycle==10 must NOT double-trim.
	cache.maybeTrimForMemoryLimit()
	if got := cache.Stats().UsedBytes; got != afterTrim1 {
		t.Fatalf("double-trimmed within same GC cycle: afterTrim1=%d afterSecondCall=%d", afterTrim1, got)
	}

	// 5. Potentially overlapping GC cycle (postCycle+1 = 11) must STILL be guarded
	// because Go's GC cycle counter counts completions, so cycle 11 may already
	// have been concurrently marking when trim 1 unlinked victims.
	simGCCycle.Store(11)
	simUsed.Store(19 << 20)
	cache.maybeTrimForMemoryLimit()
	if got := cache.Stats().UsedBytes; got != afterTrim1 {
		t.Fatalf("double-trimmed on potentially overlapping cycle postCycle+1: afterTrim1=%d got=%d", afterTrim1, got)
	}

	// 6. Full post-eviction GC cycle (postCycle+2 = 12) with persistent pressure
	// trims down toward minFloor (min(maxBytes/4, limit/16)) and never violates
	// budget or drops below 0.
	simGCCycle.Store(12)
	cache.maybeTrimForMemoryLimit()
	afterTrim2 := cache.Stats().UsedBytes
	if afterTrim2 >= afterTrim1 {
		t.Fatalf("expected further trim after full post-eviction GC cycle (postCycle+2): afterTrim1=%d afterTrim2=%d", afterTrim1, afterTrim2)
	}
	if afterTrim2 < 0 || afterTrim2 > maxBytes {
		t.Fatalf("invalid UsedBytes after trim: %d", afterTrim2)
	}

	// 7. If a GC cycle completes DURING eviction (pre=10, post=11), the
	// post-eviction sample must anchor minNextTrimGCCycle at postCycle+2 = 13,
	// so cycle 12 cannot double-trim and cycle 13 can.
	t.Run("gc_cycle_completes_during_eviction", func(t *testing.T) {
		c2 := newColumnBlockCache(maxBytes)
		defer c2.Close()

		var (
			lim2   atomic.Int64
			used2  atomic.Int64
			cycle2 atomic.Uint64
			hooked atomic.Bool
		)
		lim2.Store(20 << 20)
		cycle2.Store(10)
		c2.memLimitFn = func() int64 { return lim2.Load() }
		c2.memUsageFn = func() (int64, uint64, bool) { return used2.Load(), cycle2.Load(), true }
		c2.testEvictColdPassHook = func(pass int) {
			if pass == 0 && hooked.CompareAndSwap(false, true) {
				cycle2.Store(11)
			}
		}

		for i := 0; i < 88; i++ {
			pk := i5BlockCachePartKey("/tmp/w12_mem_midgc", "ns", uint32(i+1), 0)
			if !c2.putGranule(pk, "col", 0, makeGran(int64(i))) {
				t.Fatalf("put granule %d failed", i)
			}
		}
		before := c2.Stats().UsedBytes
		used2.Store(17 << 20) // 85% > 78%; target=13 MiB -> excess=4 MiB
		c2.maybeTrimForMemoryLimit()
		if !hooked.Load() {
			t.Fatalf("expected testEvictColdPassHook to fire during first trim")
		}
		after1 := c2.Stats().UsedBytes
		if after1 >= before-(3<<20) {
			t.Fatalf("expected first trim to shed >= 3 MiB: before=%d after=%d", before, after1)
		}

		// Cycle 12 is postCycle+1 (not preCycle+2), so it must still be blocked.
		used2.Store(19 << 20)
		cycle2.Store(12)
		c2.maybeTrimForMemoryLimit()
		if got := c2.Stats().UsedBytes; got != after1 {
			t.Fatalf("trimmed too early on cycle 12 after mid-eviction GC (postCycle=11): after1=%d got=%d", after1, got)
		}

		// Cycle 13 is postCycle+2, so persistent pressure must trim again.
		cycle2.Store(13)
		c2.maybeTrimForMemoryLimit()
		after2 := c2.Stats().UsedBytes
		if after2 >= after1 {
			t.Fatalf("expected further trim on cycle 13 (postCycle+2): after1=%d after2=%d", after1, after2)
		}
	})
}

func TestColumnBlockCache_W12_ForwardUpgradeNoDoubleAccounting(t *testing.T) {
	fields := []TypedStorageField{
		{Name: "k", Path: "k", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "url", Path: "url", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}
	baseOpts := typedColumnAdapterOptions{
		Fields:        fields,
		SchemaVersion: 1,
		DictionaryModes: map[string]typedColumnAdapterDictionaryMode{
			"url": {ValuesByCode: true},
		},
	}
	rows := make([]typedColumnAdapterRow, 512)
	for i := range rows {
		rows[i] = typedColumnAdapterRow{
			PrimaryID: int64(i),
			Values: map[string]columnDeclaredValue{
				"k":   {Type: ColumnStoreValueInt64, Present: true, Int64: int64(i)},
				"url": {Type: ColumnStoreValueString, Present: true, String: fmt.Sprintf("https://upgrade.example/p/%04d", i%128)},
			},
		}
	}
	builtPart, err := buildTypedColumnAdapterPart(baseOpts, rows)
	if err != nil {
		t.Fatalf("buildTypedColumnAdapterPart: %v", err)
	}
	imgOpts := builtPart.imageOptions()
	imgOpts.PerColumnDictionaryBlocks = true
	img, err := typedcolumn.BuildColumnPartImage(builtPart.Part, imgOpts)
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}

	cache := newColumnBlockCache(16 << 20)
	defer cache.Close()
	pk := i5BlockCachePartKey("/tmp/w12_upgrade_acct", "ns", 1, 0)

	// 1. Decode ValuesByCode.
	parsed1, err := typedColumnAdapterParseProjectedPartMetadata(baseOpts, img.Bytes, false)
	if err != nil {
		t.Fatalf("parse1: %v", err)
	}
	if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsed1, baseOpts, cache, pk, true); err != nil {
		t.Fatalf("decode1: %v", err)
	}
	st1 := cache.Stats()
	if st1.ActiveEntries != 1 {
		t.Fatalf("after ValuesByCode ActiveEntries=%d want 1", st1.ActiveEntries)
	}

	// 2. Upgrade to ValuesByCode|Forward: superseded ValuesByCode entry must be removed.
	fwdOpts := baseOpts
	fwdOpts.DictionaryModes = map[string]typedColumnAdapterDictionaryMode{
		"url": {ValuesByCode: true, Forward: true},
	}
	parsed2, err := typedColumnAdapterParseProjectedPartMetadata(fwdOpts, img.Bytes, false)
	if err != nil {
		t.Fatalf("parse2: %v", err)
	}
	if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsed2, fwdOpts, cache, pk, true); err != nil {
		t.Fatalf("decode2: %v", err)
	}
	st2 := cache.Stats()
	if st2.ActiveEntries != 1 {
		t.Fatalf("after upgrade ActiveEntries=%d want 1 (no duplicate ValuesByCode entry)", st2.ActiveEntries)
	}
	colID, ok := cache.cols.lookup("url")
	if !ok {
		t.Fatalf("url col not interned")
	}
	if cs := cache.lookupColDictState(colID); cs == nil || cs.entries.Load() != 1 || cs.bytes.Load() != st2.UsedBytes {
		t.Fatalf("colState mismatch after upgrade: cs=%+v stats=%+v", cs, st2)
	}

	// 3. Subsequent ValuesByCode-only lookup must still hit the upgraded superset entry.
	if _, hit := cache.getDict(pk, "url", columnBlockDictModeValuesByCode); !hit {
		t.Fatalf("expected ValuesByCode lookup to hit upgraded superset entry")
	}
}

func TestColumnBlockCache_W12_PartColZeroCopyAndParity(t *testing.T) {
	fields := []TypedStorageField{
		{Name: "id", Path: "id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "score", Path: "score", ValueType: ColumnStoreValueDouble, Owner: TypedStorageOwnerColumnPart},
		{Name: "flag", Path: "flag", ValueType: ColumnStoreValueBool, Owner: TypedStorageOwnerColumnPart},
		{Name: "url", Path: "url", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "opt_int", Path: "opt_int", ValueType: ColumnStoreValueInt64, Nullable: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "opt_str", Path: "opt_str", ValueType: ColumnStoreValueString, Dictionary: true, Nullable: true, Owner: TypedStorageOwnerColumnPart},
	}
	adapterOpts := typedColumnAdapterOptions{
		Fields:         fields,
		SchemaVersion:  1,
		RowsPerGranule: 512,
		DictionaryModes: map[string]typedColumnAdapterDictionaryMode{
			"url":     {ValuesByCode: true},
			"opt_str": {ValuesByCode: true},
		},
	}
	const totalRows = 4096 // 8 granules × 512 rows
	rows := make([]typedColumnAdapterRow, totalRows)
	for i := range rows {
		vals := map[string]columnDeclaredValue{
			"id":    {Type: ColumnStoreValueInt64, Present: true, Int64: (int64(1) << 40) + int64(i*11)},
			"score": {Type: ColumnStoreValueDouble, Present: true, Double: float64(i) * 0.125},
			"flag":  {Type: ColumnStoreValueBool, Present: true, Bool: i%3 == 0},
			"url":   {Type: ColumnStoreValueString, Present: true, String: fmt.Sprintf("https://partcol.example/u/%04d", i%317)},
		}
		if i%7 != 0 {
			vals["opt_int"] = columnDeclaredValue{Type: ColumnStoreValueInt64, Present: true, Int64: int64(i + 100)}
		}
		if i%5 != 0 {
			vals["opt_str"] = columnDeclaredValue{Type: ColumnStoreValueString, Present: true, String: fmt.Sprintf("tag-%02d", i%19)}
		}
		rows[i] = typedColumnAdapterRow{PrimaryID: int64(i), Values: vals}
	}
	builtPart, err := buildTypedColumnAdapterPart(adapterOpts, rows)
	if err != nil {
		t.Fatalf("buildTypedColumnAdapterPart: %v", err)
	}
	imgOpts := builtPart.imageOptions()
	imgOpts.PerColumnDictionaryBlocks = true
	img, err := typedcolumn.BuildColumnPartImage(builtPart.Part, imgOpts)
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}

	names := []string{"id", "score", "flag", "url", "opt_int", "opt_str"}
	cache := newColumnBlockCache(32 << 20)
	defer cache.Close()
	pk := i5BlockCachePartKey("/tmp/w12_partcol", "ns", 1, 0)

	// Decode uncached reference batch.
	parsedRef, err := typedColumnAdapterParseProjectedPartMetadata(adapterOpts, img.Bytes, false)
	if err != nil {
		t.Fatalf("parseRef: %v", err)
	}
	if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsedRef, adapterOpts, cache, pk, false); err != nil {
		t.Fatalf("decodeRef dicts: %v", err)
	}
	refBatch := ProjectedColumnBatch{Rows: parsedRef.rowCount, Granules: parsedRef.granuleCount, Columns: make([]ProjectedColumnSlice, len(names))}
	if _, _, err := typedColumnAdapterDecodeProjectedBatchWithCache(parsedRef.part, names, fields, make(map[string][]int64), new([]string), nil, &refBatch, nil, pk, false, nil); err != nil {
		t.Fatalf("uncached decode: %v", err)
	}

	// Cached cold + hot full-part decode via PartCol.
	parsed, err := typedColumnAdapterParseProjectedPartMetadata(adapterOpts, img.Bytes, false)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsed, adapterOpts, cache, pk, true); err != nil {
		t.Fatalf("decode dicts: %v", err)
	}
	var scratch typedColumnProjectedBatchScratch
	scratch.skipStringDict = true
	scratch.skipDictBytes = true
	batch1 := ProjectedColumnBatch{Rows: parsed.rowCount, Granules: parsed.granuleCount, Columns: make([]ProjectedColumnSlice, len(names))}
	if _, _, err := typedColumnAdapterDecodeProjectedBatchWithCache(parsed.part, names, fields, make(map[string][]int64), new([]string), nil, &batch1, cache, pk, true, &scratch); err != nil {
		t.Fatalf("cached cold decode: %v", err)
	}
	if !scratch.batchHasBorrowedSlices {
		t.Fatalf("expected batchHasBorrowedSlices=true after PartCol decode")
	}
	idPtr1 := &batch1.Columns[0].Int64s[0]
	scorePtr1 := &batch1.Columns[1].Float64s[0]
	flagPtr1 := &batch1.Columns[2].Bools[0]
	urlPtr1 := &batch1.Columns[3].DictCodes[0]

	// Hot repeat decode must borrow the exact same backing slices with 0 misses and 0 allocs.
	beforeHot := cache.Stats()
	batch2 := ProjectedColumnBatch{Rows: parsed.rowCount, Granules: parsed.granuleCount, Columns: make([]ProjectedColumnSlice, len(names))}
	if _, _, err := typedColumnAdapterDecodeProjectedBatchWithCache(parsed.part, names, fields, make(map[string][]int64), new([]string), nil, &batch2, cache, pk, true, &scratch); err != nil {
		t.Fatalf("cached hot decode: %v", err)
	}
	afterHot := cache.Stats()
	if afterHot.GranuleMisses != beforeHot.GranuleMisses {
		t.Fatalf("hot PartCol decode had %d misses, want 0", afterHot.GranuleMisses-beforeHot.GranuleMisses)
	}
	if &batch2.Columns[0].Int64s[0] != idPtr1 || &batch2.Columns[1].Float64s[0] != scorePtr1 ||
		&batch2.Columns[2].Bools[0] != flagPtr1 || &batch2.Columns[3].DictCodes[0] != urlPtr1 {
		t.Fatalf("hot PartCol decode did not zero-copy borrow cached slices")
	}

	// Verify exact row-by-row parity against uncached reference.
	for r := 0; r < totalRows; r++ {
		if batch2.Columns[0].Int64s[r] != refBatch.Columns[0].Int64s[r] {
			t.Fatalf("row %d id mismatch", r)
		}
		if batch2.Columns[1].Float64s[r] != refBatch.Columns[1].Float64s[r] {
			t.Fatalf("row %d score mismatch", r)
		}
		if batch2.Columns[2].Bools[r] != refBatch.Columns[2].Bools[r] {
			t.Fatalf("row %d flag mismatch", r)
		}
		if batch2.Columns[3].DictCodes[r] != refBatch.Columns[3].DictCodes[r] {
			t.Fatalf("row %d url code mismatch", r)
		}
		vGot := batch2.Columns[4].Valid == nil || batch2.Columns[4].Valid[r]
		vRef := refBatch.Columns[4].Valid == nil || refBatch.Columns[4].Valid[r]
		if vGot != vRef || (vGot && batch2.Columns[4].Int64s[r] != refBatch.Columns[4].Int64s[r]) {
			t.Fatalf("row %d opt_int mismatch", r)
		}
		sGot := batch2.Columns[5].Valid == nil || batch2.Columns[5].Valid[r]
		sRef := refBatch.Columns[5].Valid == nil || refBatch.Columns[5].Valid[r]
		if sGot != sRef || (sGot && batch2.Columns[5].DictCodes[r] != refBatch.Columns[5].DictCodes[r]) {
			t.Fatalf("row %d opt_str mismatch", r)
		}
	}

	// Contiguous pruned multi-block scan (blocks 2,3,4) must zero-copy subslice PartCol.
	keepContig := []bool{false, false, true, true, true, false, false, false}
	batchContig := ProjectedColumnBatch{Rows: parsed.rowCount, Granules: parsed.granuleCount, Columns: make([]ProjectedColumnSlice, len(names))}
	if _, pruned, err := typedColumnAdapterDecodeProjectedBatchWithCache(parsed.part, names, fields, make(map[string][]int64), new([]string), keepContig, &batchContig, cache, pk, true, &scratch); err != nil || !pruned {
		t.Fatalf("contiguous pruned decode err=%v pruned=%v", err, pruned)
	}
	if batchContig.Rows != 1536 {
		t.Fatalf("contiguous pruned rows=%d want 1536", batchContig.Rows)
	}
	if &batchContig.Columns[0].Int64s[0] != &batch2.Columns[0].Int64s[1024] {
		t.Fatalf("contiguous pruned decode did not zero-copy subslice PartCol")
	}

	// Non-contiguous pruned multi-block scan (blocks 1, 5) must reuse PartCol with 0 misses and exact parity.
	beforeNonContig := cache.Stats()
	keepNonContig := []bool{false, true, false, false, false, true, false, false}
	batchNonContig := ProjectedColumnBatch{Rows: parsed.rowCount, Granules: parsed.granuleCount, Columns: make([]ProjectedColumnSlice, len(names))}
	if _, pruned, err := typedColumnAdapterDecodeProjectedBatchWithCache(parsed.part, names, fields, make(map[string][]int64), new([]string), keepNonContig, &batchNonContig, cache, pk, true, &scratch); err != nil || !pruned {
		t.Fatalf("non-contiguous pruned decode err=%v pruned=%v", err, pruned)
	}
	if after := cache.Stats(); after.GranuleMisses != beforeNonContig.GranuleMisses {
		t.Fatalf("non-contiguous pruned decode had %d misses, want 0", after.GranuleMisses-beforeNonContig.GranuleMisses)
	}
	if batchNonContig.Rows != 1024 || batchNonContig.Columns[0].Int64s[0] != refBatch.Columns[0].Int64s[512] ||
		batchNonContig.Columns[0].Int64s[512] != refBatch.Columns[0].Int64s[2560] {
		t.Fatalf("non-contiguous pruned parity mismatch")
	}

	// ZeroCopyGranules must reuse resident PartCol with 0 granule misses.
	beforeZC := cache.Stats()
	var zcBatch ProjectedColumnBatch
	var zcRows int
	zcRes, err := typedColumnAdapterScanZeroCopyGranulesWithCache(
		parsed.part, names, fields, nil, nil, nil, nil, parsed.rowCount, nil,
		ProjectedColumnBatch{Rows: parsed.rowCount, Granules: parsed.granuleCount},
		&zcBatch, cache, pk, true, &scratch, nil, 0,
		func(_ int, b *ProjectedColumnBatch) error {
			for r := 0; r < b.Rows; r++ {
				if b.Columns[0].Int64s[r] != refBatch.Columns[0].Int64s[zcRows+r] {
					return fmt.Errorf("zc row %d mismatch", zcRows+r)
				}
			}
			zcRows += b.Rows
			return nil
		},
	)
	if err != nil || !zcRes.used || zcRows != totalRows {
		t.Fatalf("ZeroCopyGranules err=%v used=%v rows=%d want %d", err, zcRes.used, zcRows, totalRows)
	}
	if after := cache.Stats(); after.GranuleMisses != beforeZC.GranuleMisses {
		t.Fatalf("ZeroCopyGranules over resident PartCol had %d misses, want 0", after.GranuleMisses-beforeZC.GranuleMisses)
	}

	// Transition from cached (borrowed) -> uncached on the same batch/scratch must
	// never corrupt cached PartCol slices.
	if _, _, err := typedColumnAdapterDecodeProjectedBatchWithCache(parsed.part, names, fields, make(map[string][]int64), new([]string), nil, &batch2, nil, pk, false, &scratch); err != nil {
		t.Fatalf("uncached transition decode: %v", err)
	}
	if scratch.batchHasBorrowedSlices {
		t.Fatalf("expected batchHasBorrowedSlices=false after uncached transition")
	}
	batch2.Columns[0].Int64s[0] = -999999
	if *idPtr1 != refBatch.Columns[0].Int64s[0] {
		t.Fatalf("uncached transition aliased/mutated cached PartCol slice!")
	}

	// Granule -> PartCol promotion must remove superseded individual granules.
	pkPromo := i5BlockCachePartKey("/tmp/w12_partcol_promo", "ns", 2, 0)
	parsedPromo, err := typedColumnAdapterParseProjectedPartMetadata(adapterOpts, img.Bytes, false)
	if err != nil {
		t.Fatalf("parsePromo: %v", err)
	}
	if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsedPromo, adapterOpts, cache, pkPromo, true); err != nil {
		t.Fatalf("decodePromo dicts: %v", err)
	}
	var promoScratch typedColumnProjectedBatchScratch
	promoBatch := ProjectedColumnBatch{Rows: parsedPromo.rowCount, Granules: parsedPromo.granuleCount, Columns: make([]ProjectedColumnSlice, len(names))}
	keepSingle := []bool{true, false, false, false, false, false, false, false}
	if _, _, err := typedColumnAdapterDecodeProjectedBatchWithCache(parsedPromo.part, names, fields, make(map[string][]int64), new([]string), keepSingle, &promoBatch, cache, pkPromo, true, &promoScratch); err != nil {
		t.Fatalf("single-granule warm: %v", err)
	}
	entriesBeforePromo := cache.Stats().ActiveEntries
	promoFull := ProjectedColumnBatch{Rows: parsedPromo.rowCount, Granules: parsedPromo.granuleCount, Columns: make([]ProjectedColumnSlice, len(names))}
	if _, _, err := typedColumnAdapterDecodeProjectedBatchWithCache(parsedPromo.part, names, fields, make(map[string][]int64), new([]string), nil, &promoFull, cache, pkPromo, true, &promoScratch); err != nil {
		t.Fatalf("full promote: %v", err)
	}
	// Promoting 6 single granules into 6 PartCols must keep ActiveEntries unchanged (not +6).
	if got := cache.Stats().ActiveEntries; got != entriesBeforePromo {
		t.Fatalf("promotion double-stored granules: before=%d after=%d", entriesBeforePromo, got)
	}

	// Concurrent race test across full + pruned + ZeroCopyGranules.
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			var ws typedColumnProjectedBatchScratch
			ws.skipStringDict = true
			ws.skipDictBytes = true
			b := ProjectedColumnBatch{Rows: parsed.rowCount, Granules: parsed.granuleCount, Columns: make([]ProjectedColumnSlice, len(names))}
			for iter := 0; iter < 10; iter++ {
				b.Rows = parsed.rowCount
				var kb []bool
				if (id+iter)%3 == 1 {
					kb = keepContig
				} else if (id+iter)%3 == 2 {
					kb = keepNonContig
				}
				if _, _, err := typedColumnAdapterDecodeProjectedBatchWithCache(parsed.part, names, fields, make(map[string][]int64), new([]string), kb, &b, cache, pk, true, &ws); err != nil {
					t.Errorf("worker %d iter %d: %v", id, iter, err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
}

func TestColumnBlockCache_W12_EvictBytesSkipDictFallback4Shards(t *testing.T) {
	// Regression test: in a 4-shard cache (1-15 MiB), when the oldest shard
	// holds only the protected skipDict entry and other shards hold evictable
	// entries, getOrBuildDictXXH3HashesCompact must evict from another shard
	// and successfully cache the computed hash table.
	const maxBytes int64 = 1 << 20 // 1 MiB -> 4 shards
	cache := newColumnBlockCache(maxBytes)
	defer cache.Close()

	// Insert the target dictionary FIRST so it has the oldest lastAccess across all 4 shards.
	vals := make([]string, 2048) // ~80 KiB dict + 16 KiB xxh3Hashes
	for i := range vals {
		vals[i] = fmt.Sprintf("https://skipdict.example/item-%05d", i)
	}
	targetDict := newColumnBlockCachedDictFromFlat(nil, nil, vals, nil, nil)
	targetPK := i5BlockCachePartKey("/tmp/w12_skipdict", "ns", 1, 0)
	if !cache.putDict(targetPK, "url", columnBlockDictModeValuesByCode, targetDict) {
		t.Fatalf("putDict target failed")
	}
	compactTarget := cache.internPartKey(targetPK)
	colID := cache.internCol("url")
	targetShard := cache.shardIndexCompact(columnBlockCompactKey{
		part:     compactTarget,
		colID:    colID,
		kind:     columnBlockCacheKindDict,
		dictMode: columnBlockDictModeValuesByCode,
	})

	// Fill the remaining budget using granules placed strictly in OTHER shards.
	fillGranule := func(idx int) *columnBlockCachedGranule {
		g := make([]int64, 4096) // 32 KiB
		g[0] = (int64(1) << 40) + int64(idx)
		return newColumnBlockCachedInt64Granule(g, nil, nil)
	}
	filled := 0
	for gIdx := 0; gIdx < 200 && cache.Stats().UsedBytes+36000 < maxBytes; gIdx++ {
		gk := columnBlockCompactKey{
			part:       compactTarget,
			colID:      cache.internCol("other"),
			granuleIdx: int32(gIdx),
			kind:       columnBlockCacheKindGranule,
		}
		if cache.shardIndexCompact(gk) == targetShard {
			continue
		}
		if !cache.putGranuleCompact(gk, fillGranule(gIdx)) {
			t.Fatalf("putGranuleCompact(%d) failed", gIdx)
		}
		filled++
	}
	if filled == 0 {
		t.Fatalf("failed to fill other shards")
	}
	// Top off remaining budget without triggering eviction so extraBytes (16 KiB)
	// strictly requires eviction from non-protected shards.
	for pad := 0; pad < 200 && cache.Stats().UsedBytes+4500 < maxBytes; pad++ {
		gk := columnBlockCompactKey{
			part:       compactTarget,
			colID:      cache.internCol("pad"),
			granuleIdx: int32(pad),
			kind:       columnBlockCacheKindGranule,
		}
		if cache.shardIndexCompact(gk) == targetShard {
			continue
		}
		vals := make([]int64, 512) // 4224 B incl. overhead
		vals[0] = int64(1) << 40
		if !cache.putGranuleCompact(gk, newColumnBlockCachedInt64Granule(vals, nil, nil)) {
			t.Fatalf("pad putGranuleCompact(%d) failed", pad)
		}
	}
	if st := cache.Stats(); st.Evictions != 0 {
		t.Fatalf("setup unexpectedly evicted entries: %+v", st)
	}
	if st := cache.Stats(); st.UsedBytes+int64(len(vals))*8 <= maxBytes {
		t.Fatalf("setup did not fill cache tightly enough to force eviction: used=%d extra=%d max=%d", st.UsedBytes, int64(len(vals))*8, maxBytes)
	}

	hashes := cache.getOrBuildDictXXH3HashesCompact(compactTarget, colID, targetDict)
	if len(hashes) != len(vals) {
		t.Fatalf("hashes len=%d want %d", len(hashes), len(vals))
	}
	if targetDict.xxh3Hashes.Load() == nil {
		t.Fatalf("expected xxh3Hashes to be cached after evicting from non-protected shards (stats=%+v)", cache.Stats())
	}
	if st := cache.Stats(); st.UsedBytes < 0 || st.UsedBytes > maxBytes {
		t.Fatalf("budget violated: stats=%+v", st)
	}
}

func TestColumnBlockCache_W12_ZeroCopyScanChecksMemoryPressure(t *testing.T) {
	// Regression test: warm numeric-only ZeroCopyGranules scans (no dict
	// lookups and no cache puts) must still invoke maybeTrimForMemoryLimit
	// and shed cold entries when GOMEMLIMIT pressure rises.
	fields := []TypedStorageField{
		{Name: "id", Path: "id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
	}
	adapterOpts := typedColumnAdapterOptions{
		Fields:         fields,
		SchemaVersion:  1,
		RowsPerGranule: 512,
	}
	rows := make([]typedColumnAdapterRow, 2048) // 4 granules
	for i := range rows {
		rows[i] = typedColumnAdapterRow{
			PrimaryID: int64(i),
			Values: map[string]columnDeclaredValue{
				"id": {Type: ColumnStoreValueInt64, Present: true, Int64: int64(i)},
			},
		}
	}
	builtPart, err := buildTypedColumnAdapterPart(adapterOpts, rows)
	if err != nil {
		t.Fatalf("buildTypedColumnAdapterPart: %v", err)
	}
	img, err := typedcolumn.BuildColumnPartImage(builtPart.Part, builtPart.imageOptions())
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}
	parsed, err := typedColumnAdapterParseProjectedPartMetadata(adapterOpts, img.Bytes, false)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}

	const maxBytes int64 = 16 << 20
	cache := newColumnBlockCache(maxBytes)
	defer cache.Close()

	var (
		simLimit   atomic.Int64
		simUsed    atomic.Int64
		simGCCycle atomic.Uint64
	)
	simLimit.Store(math.MaxInt64)
	cache.memLimitFn = func() int64 { return simLimit.Load() }
	cache.memUsageFn = func() (int64, uint64, bool) {
		return simUsed.Load(), simGCCycle.Load(), true
	}

	// Populate ~8 MiB of cold entries first.
	for i := 0; i < 64; i++ {
		cpk := i5BlockCachePartKey("/tmp/w12_zc_mem", "ns", uint32(100+i), 0)
		vals := make([]int64, 16384) // 128 KiB
		vals[0] = (int64(1) << 40) + int64(i)
		if !cache.putGranule(cpk, "cold_num", 0, newColumnBlockCachedInt64Granule(vals, nil, nil)) {
			t.Fatalf("put cold granule %d failed", i)
		}
	}

	// Warm the numeric part via ZeroCopyGranules (no pressure yet).
	hotPK := i5BlockCachePartKey("/tmp/w12_zc_mem", "ns", 1, 0)
	var scratch typedColumnProjectedBatchScratch
	var zcBatch ProjectedColumnBatch
	names := []string{"id"}
	res, err := typedColumnAdapterScanZeroCopyGranulesWithCache(
		parsed.part, names, fields, nil, nil, nil, nil, parsed.rowCount, nil,
		ProjectedColumnBatch{Rows: parsed.rowCount, Granules: parsed.granuleCount},
		&zcBatch, cache, hotPK, true, &scratch, nil, 0,
		func(_ int, _ *ProjectedColumnBatch) error { return nil },
	)
	if err != nil || !res.used {
		t.Fatalf("warm ZeroCopyGranules failed: err=%v used=%v", err, res.used)
	}
	beforeUsed := cache.Stats().UsedBytes

	// Now raise simulated memory pressure above 78% of GOMEMLIMIT and run a
	// warm numeric-only ZeroCopyGranules scan (100% cache hits, 0 puts).
	simLimit.Store(20 << 20)
	simUsed.Store(18 << 20)
	simGCCycle.Store(5)
	res, err = typedColumnAdapterScanZeroCopyGranulesWithCache(
		parsed.part, names, fields, nil, nil, nil, nil, parsed.rowCount, nil,
		ProjectedColumnBatch{Rows: parsed.rowCount, Granules: parsed.granuleCount},
		&zcBatch, cache, hotPK, true, &scratch, nil, 0,
		func(_ int, _ *ProjectedColumnBatch) error { return nil },
	)
	if err != nil || !res.used {
		t.Fatalf("hot ZeroCopyGranules failed: err=%v used=%v", err, res.used)
	}
	afterUsed := cache.Stats().UsedBytes
	if afterUsed >= beforeUsed-(3<<20) {
		t.Fatalf("expected warm ZeroCopyGranules scan to shed cold entries under GOMEMLIMIT pressure: before=%d after=%d", beforeUsed, afterUsed)
	}
}

func TestColumnBlockCache_W12_MemoryLimitFloorPreservedForLargeVictims(t *testing.T) {
	// 16 MiB cache, 64 MiB GOMEMLIMIT -> min(16/4, 64/16) = 4 MiB floor. Two 3 MiB
	// entries (6 MiB total) give a 2 MiB floor allowance; evicting either 3 MiB entry
	// would drop below the 4 MiB floor, so neither may be removed.
	const maxBytes int64 = 16 << 20
	cache := newColumnBlockCache(maxBytes)
	defer cache.Close()

	cache.memLimitFn = func() int64 { return 64 << 20 }
	cache.memUsageFn = func() (int64, uint64, bool) { return 56 << 20, 1, true }

	makeWideGranule := func(n int) *columnBlockCachedGranule {
		vals := make([]int64, n)
		if n > 0 {
			vals[0] = int64(1) << 40
		}
		return newColumnBlockCachedInt64Granule(vals, nil, nil)
	}
	for i := 0; i < 2; i++ {
		pk := i5BlockCachePartKey("/tmp/w12_floor", "ns", uint32(i+1), 0)
		if !cache.putGranule(pk, "big", 0, makeWideGranule((3<<20)/8)) {
			t.Fatalf("putGranule %d failed", i)
		}
	}
	before := cache.Stats().UsedBytes
	cache.maybeTrimForMemoryLimit()
	after := cache.Stats().UsedBytes
	if after < 4<<20 || after != before {
		t.Fatalf("expected floor 4 MiB to prevent evicting 3 MiB victim: before=%d after=%d", before, after)
	}

	// Sub-case: a cold oversized tail entry followed by a smaller cold entry in
	// the same shard (both below the cold watermark) must skip the oversized
	// tail and still evict the smaller entry.
	t.Run("skips_oversized_tail_and_evicts_smaller_cold_entry", func(t *testing.T) {
		c2 := newColumnBlockCache(1 << 20) // 4 shards
		defer c2.Close()

		pkBig := i5BlockCachePartKey("/tmp/w12_skip", "ns", 1, 0)
		if !c2.putGranule(pkBig, "c", 0, makeWideGranule((180<<10)/8)) {
			t.Fatalf("put big failed")
		}
		// Find which shard holds pkBig so pkSmall lands in the exact same shard.
		bigShard := -1
		for si := range c2.shards {
			if c2.shards[si].usedBytes > 0 {
				bigShard = si
				break
			}
		}
		if bigShard < 0 {
			t.Fatalf("failed to locate shard for pkBig")
		}
		var pkSmall columnBlockPartKey
		for cand := uint32(2); cand < 256; cand++ {
			pk := i5BlockCachePartKey("/tmp/w12_skip", "ns", cand, 0)
			cp := c2.internPartKey(pk)
			cid := c2.cols.intern("c")
			k := columnBlockCompactKey{part: cp, colID: cid, kind: columnBlockCacheKindGranule}
			if c2.shardIndexCompactWithPartHash(hashColumnBlockPartPrefix(cp), k) == bigShard {
				pkSmall = pk
				break
			}
		}
		if !c2.putGranule(pkSmall, "c", 0, makeWideGranule((30<<10)/8)) {
			t.Fatalf("put small failed")
		}
		// Populate newer oversized (> 44 KiB) entries in other shards so the
		// median tail watermark is strictly above pkSmall's lastAccess and
		// pkSmall is the ONLY entry that fits within the 44 KiB floor allowance.
		otherShardsSeen := make(map[int]bool)
		for cand := uint32(500); cand < 550 && len(otherShardsSeen) < 3; cand++ {
			pk := i5BlockCachePartKey("/tmp/w12_skip", "ns", cand, 0)
			cp := c2.internPartKey(pk)
			cid := c2.cols.intern("c")
			k := columnBlockCompactKey{part: cp, colID: cid, kind: columnBlockCacheKindGranule}
			si := c2.shardIndexCompactWithPartHash(hashColumnBlockPartPrefix(cp), k)
			if si == bigShard || otherShardsSeen[si] {
				continue
			}
			otherShardsSeen[si] = true
			if !c2.putGranule(pk, "c", 0, makeWideGranule((64<<10)/8)) {
				t.Fatalf("put other shard %d failed", si)
			}
		}
		freed := c2.evictColdBytes(44<<10, 44<<10)
		if freed < 30<<10 || freed > 44<<10 {
			t.Fatalf("expected to skip 180 KiB tail and evict 30 KiB entry, got freed=%d", freed)
		}
		if _, ok := c2.getGranule(pkBig, "c", 0); !ok {
			t.Fatalf("oversized 180 KiB tail should remain resident")
		}
		if _, ok := c2.getGranule(pkSmall, "c", 0); ok {
			t.Fatalf("smaller 30 KiB cold entry should have been evicted")
		}
	})

	// Sub-case: single-shard cache with an oversized 180 KiB tail followed by a
	// newer 30 KiB entry must advance the cold watermark past the ineligible
	// oversized tail and evict the 30 KiB entry.
	t.Run("single_shard_advances_watermark_past_oversized_tail", func(t *testing.T) {
		c3 := newColumnBlockCache(256 << 10) // 1 shard
		defer c3.Close()
		pkBig := i5BlockCachePartKey("/tmp/w12_skip1", "ns", 1, 0)
		pkSmall := i5BlockCachePartKey("/tmp/w12_skip1", "ns", 2, 0)
		if !c3.putGranule(pkBig, "c", 0, makeWideGranule((180<<10)/8)) {
			t.Fatalf("put big failed")
		}
		if !c3.putGranule(pkSmall, "c", 0, makeWideGranule((30<<10)/8)) {
			t.Fatalf("put small failed")
		}
		freed := c3.evictColdBytes(44<<10, 44<<10)
		if freed < 30<<10 || freed > 44<<10 {
			t.Fatalf("expected single-shard watermark advancement to evict 30 KiB entry, got freed=%d", freed)
		}
		if _, ok := c3.getGranule(pkBig, "c", 0); !ok {
			t.Fatalf("oversized 180 KiB tail should remain resident")
		}
		if _, ok := c3.getGranule(pkSmall, "c", 0); ok {
			t.Fatalf("newer 30 KiB entry should have been evicted after watermark advancement")
		}
	})
}

func TestColumnBlockCache_W12_PromotePartColReservesNetBytes(t *testing.T) {
	// 1 MiB cache holding ~320 KiB of granules for column "hot" + ~640 KiB of
	// older unrelated entries. Promoting "hot" to a ~320 KiB PartCol must
	// reserve only the net increase (~0 B) and must NOT evict unrelated entries.
	const maxBytes int64 = 1 << 20
	cache := newColumnBlockCache(maxBytes)
	defer cache.Close()

	makeWideGranule := func(n int) *columnBlockCachedGranule {
		vals := make([]int64, n)
		if n > 0 {
			vals[0] = int64(1) << 40
		}
		return newColumnBlockCachedInt64Granule(vals, nil, nil)
	}
	// Populate ~640 KiB of older unrelated entries (10 x 64 KiB).
	otherPKs := make([]columnBlockPartKey, 10)
	for i := range otherPKs {
		otherPKs[i] = i5BlockCachePartKey("/tmp/w12_net", "ns", uint32(100+i), 0)
		if !cache.putGranule(otherPKs[i], "other", 0, makeWideGranule((64<<10)/8)) {
			t.Fatalf("put other granule %d failed", i)
		}
	}

	// Populate 5 x 64 KiB granules (~320 KiB) for "hot" part 1.
	hotPK := i5BlockCachePartKey("/tmp/w12_net", "ns", 1, 0)
	const numGranules = 5
	for g := int32(0); g < numGranules; g++ {
		if !cache.putGranule(hotPK, "hot", g, makeWideGranule((64<<10)/8)) {
			t.Fatalf("put hot granule %d failed", g)
		}
	}

	// Promote the 5 granules to a single 320 KiB PartCol.
	compactPart := cache.internPartKey(hotPK)
	partHash := hashColumnBlockPartPrefix(compactPart)
	colID := cache.cols.intern("hot")
	partEntry := makeWideGranule((numGranules * (64 << 10)) / 8)
	if !cache.promotePartColCompact(partHash, compactPart, colID, numGranules, partEntry) {
		t.Fatalf("promotePartColCompact failed")
	}

	// All 10 unrelated entries must still be resident (zero unnecessary evictions).
	otherHits := 0
	for i, pk := range otherPKs {
		if _, ok := cache.getGranule(pk, "other", 0); ok {
			otherHits++
		} else {
			t.Errorf("unrelated entry %d was evicted during net-zero PartCol promotion", i)
		}
	}
	if otherHits != len(otherPKs) {
		t.Fatalf("unrelated hits=%d/%d, want 100%%", otherHits, len(otherPKs))
	}
	// PartCol must be resident and old granules removed.
	pcKey := columnBlockCompactKey{part: compactPart, colID: colID, kind: columnBlockCacheKindPartCol}
	if _, ok := cache.peekPartColCompactWithPartHash(partHash, pcKey); !ok {
		t.Fatalf("promoted PartCol not resident")
	}
	if rem := cache.residentGranuleBytesCompact(partHash, compactPart, colID, numGranules); rem != 0 {
		t.Fatalf("expected 0 resident granules after promotion, got %d bytes", rem)
	}
	if st := cache.Stats(); st.UsedBytes < 0 || st.UsedBytes > maxBytes {
		t.Fatalf("budget violated: used=%d max=%d", st.UsedBytes, maxBytes)
	}

	// Sub-case 2: Partial-resident promotion (entryBytes > residentBytes where
	// netNeed fits in free headroom) must still avoid evicting unrelated entries.
	t.Run("partial_resident_net_increase", func(t *testing.T) {
		c2 := newColumnBlockCache(1 << 20)
		defer c2.Close()

		other2 := make([]columnBlockPartKey, 9) // ~576 KiB
		for i := range other2 {
			other2[i] = i5BlockCachePartKey("/tmp/w12_net2", "ns", uint32(200+i), 0)
			if !c2.putGranule(other2[i], "other", 0, makeWideGranule((64<<10)/8)) {
				t.Fatalf("put other2 %d failed", i)
			}
		}
		pk2 := i5BlockCachePartKey("/tmp/w12_net2", "ns", 2, 0)
		// 4 of 5 granules resident (~256 KiB); total ~832 KiB, ~192 KiB free.
		for g := int32(0); g < 4; g++ {
			if !c2.putGranule(pk2, "hot", g, makeWideGranule((64<<10)/8)) {
				t.Fatalf("put hot2 %d failed", g)
			}
		}
		cp2 := c2.internPartKey(pk2)
		ph2 := hashColumnBlockPartPrefix(cp2)
		cid2 := c2.cols.intern("hot")
		// Promoting 5-granule (~320 KiB) PartCol needs only ~64 KiB net (< 192 KiB free).
		pe2 := makeWideGranule((5 * (64 << 10)) / 8)
		if !c2.promotePartColCompact(ph2, cp2, cid2, 5, pe2) {
			t.Fatalf("partial-resident promotePartColCompact failed")
		}
		for i, pk := range other2 {
			if _, ok := c2.getGranule(pk, "other", 0); !ok {
				t.Fatalf("unrelated entry %d evicted despite net increase fitting in free headroom", i)
			}
		}
	})

	// Sub-case 3: Failed admission (entry larger than maxBytes) must return false
	// without removing resident granules.
	t.Run("failed_admission_preserves_granules", func(t *testing.T) {
		c3 := newColumnBlockCache(512 << 10)
		defer c3.Close()

		pk3 := i5BlockCachePartKey("/tmp/w12_net3", "ns", 3, 0)
		for g := int32(0); g < 3; g++ {
			if !c3.putGranule(pk3, "hot", g, makeWideGranule((64<<10)/8)) {
				t.Fatalf("put hot3 %d failed", g)
			}
		}
		cp3 := c3.internPartKey(pk3)
		ph3 := hashColumnBlockPartPrefix(cp3)
		cid3 := c3.cols.intern("hot")
		oversized := makeWideGranule((600 << 10) / 8)
		if c3.promotePartColCompact(ph3, cp3, cid3, 3, oversized) {
			t.Fatalf("expected oversized promotePartColCompact to fail")
		}
		for g := int32(0); g < 3; g++ {
			if _, ok := c3.getGranule(pk3, "hot", g); !ok {
				t.Fatalf("resident granule %d removed after failed PartCol admission", g)
			}
		}
	})
}

func TestColumnBlockCache_W12_PartColMissingMaskNilForCleanBlocks(t *testing.T) {
	// Build a 2-block nullable int64 part where ONLY block 0 has a missing row
	// and block 1 has zero missing rows. After warming the PartCol, scanning
	// only block 1 (projected or zero-copy) must emit Missing == nil, while
	// scanning block 0 must emit non-nil Missing with row 0 marked true.
	const granuleRows = 256
	const totalRows = 2 * granuleRows
	fields := []TypedStorageField{
		{Name: "id", Path: "id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "opt", Path: "opt", ValueType: ColumnStoreValueInt64, Nullable: true, Owner: TypedStorageOwnerColumnPart},
	}
	adapterOpts := typedColumnAdapterOptions{
		Fields:         fields,
		SchemaVersion:  1,
		RowsPerGranule: granuleRows,
	}
	rows := make([]typedColumnAdapterRow, totalRows)
	for i := 0; i < totalRows; i++ {
		vals := map[string]columnDeclaredValue{
			"id": {Type: ColumnStoreValueInt64, Present: true, Int64: int64(i)},
		}
		// Row 0 is missing, row 1 is explicit null; all rows in block 1 are valid and present.
		if i == 1 {
			vals["opt"] = columnDeclaredValue{Type: ColumnStoreValueInt64, Present: true, Null: true}
		} else if i > 1 {
			vals["opt"] = columnDeclaredValue{Type: ColumnStoreValueInt64, Present: true, Int64: int64(i * 10)}
		}
		rows[i] = typedColumnAdapterRow{PrimaryID: int64(i), Values: vals}
	}
	builtPart, err := buildTypedColumnAdapterPart(adapterOpts, rows)
	if err != nil {
		t.Fatalf("buildTypedColumnAdapterPart: %v", err)
	}
	imgOpts := builtPart.imageOptions()
	imgOpts.PerColumnDictionaryBlocks = true
	img, err := typedcolumn.BuildColumnPartImage(builtPart.Part, imgOpts)
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}

	cache := newColumnBlockCache(16 << 20)
	defer cache.Close()
	pk := i5BlockCachePartKey("/tmp/w12_missing_mask", "ns", 1, 0)
	parsed, err := typedColumnAdapterParseProjectedPartMetadata(adapterOpts, img.Bytes, false)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if parsed.granuleCount != 2 {
		t.Fatalf("expected 2 blocks, got %d", parsed.granuleCount)
	}
	names := []string{"id", "opt"}
	var scratch typedColumnProjectedBatchScratch

	// 1. Full scan warms PartCol and must emit non-nil Missing with row 0 == true.
	fullBatch := ProjectedColumnBatch{Rows: parsed.rowCount, Granules: parsed.granuleCount, Columns: make([]ProjectedColumnSlice, len(names))}
	if _, _, err := typedColumnAdapterDecodeProjectedBatchWithCache(parsed.part, names, fields, make(map[string][]int64), new([]string), nil, &fullBatch, cache, pk, true, &scratch); err != nil {
		t.Fatalf("full warm scan: %v", err)
	}
	if fullBatch.Columns[1].Missing == nil || !fullBatch.Columns[1].Missing[0] {
		t.Fatalf("full scan expected non-nil Missing with Missing[0]=true, got %v", fullBatch.Columns[1].Missing)
	}

	// 2. Single-block projected scan of clean block 1 must emit Missing == nil.
	blk1Batch := ProjectedColumnBatch{Rows: parsed.rowCount, Granules: parsed.granuleCount, Columns: make([]ProjectedColumnSlice, len(names))}
	if _, _, err := typedColumnAdapterDecodeProjectedBatchWithCache(parsed.part, names, fields, make(map[string][]int64), new([]string), []bool{false, true}, &blk1Batch, cache, pk, true, &scratch); err != nil {
		t.Fatalf("block 1 scan: %v", err)
	}
	if blk1Batch.Columns[1].Missing != nil {
		t.Fatalf("clean block 1 scan expected Missing == nil, got len=%d", len(blk1Batch.Columns[1].Missing))
	}
	if blk1Batch.Columns[1].Valid != nil {
		t.Fatalf("clean block 1 scan expected Valid == nil, got len=%d", len(blk1Batch.Columns[1].Valid))
	}

	// 3. Single-block projected scan of dirty block 0 must emit non-nil Missing and Valid.
	blk0Batch := ProjectedColumnBatch{Rows: parsed.rowCount, Granules: parsed.granuleCount, Columns: make([]ProjectedColumnSlice, len(names))}
	if _, _, err := typedColumnAdapterDecodeProjectedBatchWithCache(parsed.part, names, fields, make(map[string][]int64), new([]string), []bool{true, false}, &blk0Batch, cache, pk, true, &scratch); err != nil {
		t.Fatalf("block 0 scan: %v", err)
	}
	if blk0Batch.Columns[1].Missing == nil || !blk0Batch.Columns[1].Missing[0] {
		t.Fatalf("dirty block 0 scan expected Missing[0]=true, got %v", blk0Batch.Columns[1].Missing)
	}
	if blk0Batch.Columns[1].Valid == nil || blk0Batch.Columns[1].Valid[0] || blk0Batch.Columns[1].Valid[1] || !blk0Batch.Columns[1].Valid[2] {
		t.Fatalf("dirty block 0 scan expected Valid[0]=false, Valid[1]=false, Valid[2]=true, got %v", blk0Batch.Columns[1].Valid)
	}

	// 4. Zero-copy granule visitor must emit non-nil Missing/Valid on block 0 and nil Missing/Valid on block 1.
	var zcBatch ProjectedColumnBatch
	blkIdx := 0
	res, err := typedColumnAdapterScanZeroCopyGranulesWithCache(
		parsed.part, names, fields, nil, nil, nil, nil, parsed.rowCount, nil,
		ProjectedColumnBatch{Rows: parsed.rowCount, Granules: parsed.granuleCount},
		&zcBatch, cache, pk, true, &scratch, nil, 0,
		func(_ int, b *ProjectedColumnBatch) error {
			if blkIdx == 0 {
				if b.Columns[1].Missing == nil || !b.Columns[1].Missing[0] {
					return fmt.Errorf("zc block 0 expected Missing[0]=true, got %v", b.Columns[1].Missing)
				}
				if b.Columns[1].Valid == nil || b.Columns[1].Valid[0] || b.Columns[1].Valid[1] || !b.Columns[1].Valid[2] {
					return fmt.Errorf("zc block 0 expected Valid[0]=false,Valid[1]=false,Valid[2]=true")
				}
			} else if blkIdx == 1 {
				if b.Columns[1].Missing != nil {
					return fmt.Errorf("zc block 1 expected Missing == nil, got len=%d", len(b.Columns[1].Missing))
				}
				if b.Columns[1].Valid != nil {
					return fmt.Errorf("zc block 1 expected Valid == nil, got len=%d", len(b.Columns[1].Valid))
				}
			}
			blkIdx++
			return nil
		},
	)
	if err != nil || !res.used || blkIdx != 2 {
		t.Fatalf("ZeroCopyGranules err=%v used=%v blocks=%d", err, res.used, blkIdx)
	}
}
