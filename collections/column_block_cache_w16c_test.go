package collections

import (
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"treedb.dev/internal/typedcolumn"
)

func buildFlatDictForW16CTest(entries []string, strictlyAsc bool) typedcolumn.FlatDictionary {
	total := 0
	for _, s := range entries {
		total += len(s)
	}
	arena := make([]byte, total)
	offsets := make([]uint32, len(entries)+1)
	pos := 0
	for i, s := range entries {
		offsets[i] = uint32(pos)
		copy(arena[pos:], s)
		pos += len(s)
	}
	offsets[len(entries)] = uint32(pos)
	return typedcolumn.FlatDictionary{
		Arena:             arena,
		Offsets:           offsets,
		AllASCII:          typedcolumn.BytesAllASCII(arena),
		ValidUTF8:         true,
		ValidUTF8Known:    true,
		StrictlyAscending: strictlyAsc,
	}
}

func TestW16C_ValidateFlatDictStrictlyAscendingAndCorruptionParity(t *testing.T) {
	col := typedColumnAdapterColumn{
		Field: TypedStorageField{Name: "url", ValueType: ColumnStoreValueString},
		Definition: typedcolumn.ColumnDefinition{
			Name: "url",
			Type: typedcolumn.ColumnTypeLowCardinalityCode,
		},
	}

	sortedVals := make([]string, 256)
	for i := range sortedVals {
		sortedVals[i] = fmt.Sprintf("https://example.org/path/%05d/item", i)
	}
	sort.Strings(sortedVals)

	// 1. Front-coded strictly ascending fast path skips full sweep.
	flatFast := buildFlatDictForW16CTest(sortedVals, true)
	if err := validateTypedColumnAdapterStringDictionaryFlat(col, uint32(len(sortedVals)), flatFast); err != nil {
		t.Fatalf("validateTypedColumnAdapterStringDictionaryFlat(StrictlyAscending=true): %v", err)
	}
	cachedFast := newColumnBlockCachedDictFromFlatWithState(flatFast.Arena, flatFast.Offsets, flatFast.AllASCII, columnBlockDictUTF8Valid, true, nil, nil, nil)
	if !cachedFast.sorted {
		t.Fatalf("expected cachedFast.sorted=true")
	}

	// 2. Dense (StrictlyAscending=false) valid dict validates once and caches sorted=true.
	flatDense := buildFlatDictForW16CTest(sortedVals, false)
	if err := validateTypedColumnAdapterStringDictionaryFlat(col, uint32(len(sortedVals)), flatDense); err != nil {
		t.Fatalf("validateTypedColumnAdapterStringDictionaryFlat(dense): %v", err)
	}
	cachedDense := newColumnBlockCachedDictFromFlatWithState(flatDense.Arena, flatDense.Offsets, flatDense.AllASCII, columnBlockDictUTF8Valid, true, nil, nil, nil)
	if !cachedDense.sorted {
		t.Fatalf("expected cachedDense.sorted=true")
	}

	// 3. Corrupt duplicate entry (StrictlyAscending=false) must fail identically.
	dupVals := append([]string(nil), sortedVals...)
	dupVals[100] = dupVals[99]
	flatDup := buildFlatDictForW16CTest(dupVals, false)
	if err := validateTypedColumnAdapterStringDictionaryFlat(col, uint32(len(dupVals)), flatDup); err == nil || !strings.Contains(err.Error(), "is not logical bytewise ascending") {
		t.Fatalf("expected duplicate corruption error, got %v", err)
	}

	// 4. Corrupt descending entry (StrictlyAscending=false) must fail identically.
	descVals := append([]string(nil), sortedVals...)
	descVals[150], descVals[151] = descVals[151], descVals[150]
	flatDesc := buildFlatDictForW16CTest(descVals, false)
	if err := validateTypedColumnAdapterStringDictionaryFlat(col, uint32(len(descVals)), flatDesc); err == nil || !strings.Contains(err.Error(), "is not logical bytewise ascending") {
		t.Fatalf("expected descending corruption error, got %v", err)
	}

	// 5. End-to-end cached projected dictionary decode performs ZERO descriptor re-parses.
	fields := []TypedStorageField{
		{Name: "id", Path: "id", ValueType: ColumnStoreValueInt64, Owner: TypedStorageOwnerColumnPart},
		{Name: "url", Path: "url", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
		{Name: "referer", Path: "referer", ValueType: ColumnStoreValueString, Dictionary: true, Owner: TypedStorageOwnerColumnPart},
	}
	rows := make([]typedColumnAdapterRow, 128)
	for i := range rows {
		rows[i] = typedColumnAdapterRow{
			PrimaryID: int64(i + 1),
			Values: map[string]columnDeclaredValue{
				"id":      {Type: ColumnStoreValueInt64, Present: true, Int64: int64(i + 1)},
				"url":     {Type: ColumnStoreValueString, Present: true, String: fmt.Sprintf("https://www.example.com/articles/2026/item-%04d", i)},
				"referer": {Type: ColumnStoreValueString, Present: true, String: fmt.Sprintf("https://search.example.org/q?page=%04d", i)},
			},
		}
	}
	adapterOpts := typedColumnAdapterOptions{
		SchemaVersion: 1,
		Fields:        fields,
		DictionaryModes: map[string]typedColumnAdapterDictionaryMode{
			"url": {ValuesByCode: true},
		},
	}
	builtPart, err := buildTypedColumnAdapterPart(adapterOpts, rows)
	if err != nil {
		t.Fatalf("buildTypedColumnAdapterPart: %v", err)
	}
	imgOpts := builtPart.imageOptions()
	imgOpts.SectionCompression = typedcolumn.CompressionZSTD
	imgOpts.PerColumnDictionaryBlocks = true
	img, err := typedcolumn.BuildColumnPartImage(builtPart.Part, imgOpts)
	if err != nil {
		t.Fatalf("BuildColumnPartImage: %v", err)
	}
	parsed, err := typedColumnAdapterParseProjectedPartMetadata(adapterOpts, img.Bytes, false)
	if err != nil {
		t.Fatalf("typedColumnAdapterParseProjectedPartMetadata: %v", err)
	}
	cache := newColumnBlockCache(8 << 20)
	defer cache.Close()
	partKey := i5BlockCachePartKey("/tmp/w16c_zero_reparse", "ns", 1, 0)

	beforeReparses := typedcolumn.DescriptorSectionDecodeForDictionariesCalls()
	if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsed, adapterOpts, cache, partKey, true); err != nil {
		t.Fatalf("typedColumnAdapterDecodeProjectedPartDictionariesCached: %v", err)
	}
	if delta := typedcolumn.DescriptorSectionDecodeForDictionariesCalls() - beforeReparses; delta != 0 {
		t.Fatalf("cold cached dictionary load triggered %d descriptor re-parses, want 0", delta)
	}
	cachedDict, ok := cache.getDict(partKey, "url", columnBlockDictModeValuesByCode)
	if !ok || cachedDict == nil {
		t.Fatalf("expected url dictionary cached after cold load")
	}
	if !cachedDict.sorted || cachedDict.count() != 128 {
		t.Fatalf("cachedDict sorted=%v count=%d want true, 128", cachedDict.sorted, cachedDict.count())
	}
}

func assertColumnBlockCacheInvariants(t *testing.T, cache *columnBlockCache) {
	t.Helper()
	var sumBytes int64
	for i := range cache.shards {
		s := &cache.shards[i]
		s.mu.Lock()
		var shardBytes int64
		var dictCount int32
		for k, idx := range s.entries {
			shardBytes += s.slots[idx].bytes
			if k.kind == columnBlockCacheKindDict {
				dictCount++
			}
		}
		if shardBytes != s.usedBytes {
			s.mu.Unlock()
			t.Fatalf("shard %d usedBytes=%d != sum(entries)=%d", i, s.usedBytes, shardBytes)
		}
		if gotDict := s.dictEntries.Load(); gotDict != dictCount {
			s.mu.Unlock()
			t.Fatalf("shard %d dictEntries=%d != actual dict count=%d", i, gotDict, dictCount)
		}
		if s.tail == columnBlockCacheNoIdx {
			if ta := s.tailAccess.Load(); ta != 0 {
				s.mu.Unlock()
				t.Fatalf("empty shard %d has non-zero tailAccess=%d", i, ta)
			}
		} else if ta := s.tailAccess.Load(); ta != s.slots[s.tail].lastAccess {
			s.mu.Unlock()
			t.Fatalf("shard %d tailAccess=%d != tail.lastAccess=%d", i, ta, s.slots[s.tail].lastAccess)
		}
		sumBytes += shardBytes
		s.mu.Unlock()
	}
	used := cache.usedBytes.Load()
	if used != sumBytes {
		t.Fatalf("cache usedBytes=%d != sum(shard.usedBytes)=%d", used, sumBytes)
	}
	if used < 0 || used > cache.maxBytes {
		t.Fatalf("cache usedBytes=%d outside [0, maxBytes=%d]", used, cache.maxBytes)
	}
}

func makeW16CLargeFlatDict(numEntries int, utf8Suffix string) *columnBlockCachedDict {
	// ~100 bytes/entry -> 20,000 entries ~= 2 MiB flat dictionary.
	vals := make([]string, numEntries)
	for i := 0; i < numEntries; i++ {
		vals[i] = fmt.Sprintf("https://cdn%02d.example-olap.org/v2/catalog/segment/entry-%07d-%s-padding-xxxxxxxxxxxxxxxxxxxx",
			i%16, i, utf8Suffix)
	}
	sort.Strings(vals)
	flat := buildFlatDictForW16CTest(vals, true)
	utf8State := columnBlockDictUTF8Valid
	return newColumnBlockCachedDictFromFlatWithState(flat.Arena, flat.Offsets, flat.AllASCII, utf8State, true, nil, nil, nil)
}

func TestColumnBlockCache_W16C_HighConcurrencyLargeDictAndGranuleEvictionAtCapacity(t *testing.T) {
	// 64 MiB cache -> 64 shards (identical shard count to 12 GiB production cache).
	// Pre-fill 100% with cold 16 KiB granules, then hammer concurrently with:
	// - 16 large-dict workers inserting ~2 MiB dicts + attaching runeLens metadata (skipDict != nil)
	// - 16 granule workers flooding 16 KiB granules + reads
	// Credit-based reservation must prevent small granules from stealing evicted
	// headroom out from under large dicts -> 100% large-dict admission rate and
	// exact accounting invariants under -race.
	const maxBytes int64 = 64 << 20
	cache := newColumnBlockCache(maxBytes)
	defer cache.Close()
	if len(cache.shards) != 64 {
		t.Fatalf("expected 64 shards for 64 MiB cache, got %d", len(cache.shards))
	}

	makeGranule16K := func() *columnBlockCachedGranule {
		vals := make([]int64, 2048) // 16 KiB
		vals[0] = int64(1) << 40    // keep 64-bit width
		return newColumnBlockCachedInt64Granule(vals, nil, nil)
	}
	baseGranule := makeGranule16K()

	// Pre-fill to ~100% capacity with cold small granules across many parts/columns.
	prefillCount := int(maxBytes / baseGranule.approxBytes)
	for i := 0; i < prefillCount; i++ {
		pk := i5BlockCachePartKey("/tmp/w16c_cap", "cold", uint32(1+i/64), 0)
		cache.putGranule(pk, fmt.Sprintf("gcol_%02d", i%8), int32(i%64), baseGranule)
	}
	if st := cache.Stats(); st.UsedBytes < maxBytes*95/100 {
		t.Fatalf("expected prefill >= 95%% capacity, got used=%d max=%d", st.UsedBytes, maxBytes)
	}

	// Prepare reusable immutable large dicts (~2 MiB each) across multiple columns
	// so no single column hits the 75% single-column thrash guard.
	dictTemplateASCII := makeW16CLargeFlatDict(20000, "ascii")
	dictTemplateUTF8 := makeW16CLargeFlatDict(20000, "日本語")

	const dictWorkers = 12
	const dictsPerWorker = 8
	const granuleWorkers = 12
	const granulesPerWorker = 400

	var dictAttempted atomic.Int64
	var dictAdmitted atomic.Int64
	var wg sync.WaitGroup

	for w := 0; w < dictWorkers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			colName := fmt.Sprintf("str_col_%02d", workerID%6)
			for i := 0; i < dictsPerWorker; i++ {
				pk := i5BlockCachePartKey("/tmp/w16c_cap", "hot", uint32(10000+workerID*100+i), 0)
				dictAttempted.Add(1)
				// Alternate ASCII and non-ASCII dicts; attach runeLens on non-ASCII
				// to exercise skipDict != nil eviction concurrently at capacity.
				var d *columnBlockCachedDict
				if i%2 == 0 {
					d = newColumnBlockCachedDictFromFlatWithState(
						dictTemplateASCII.dictArena, dictTemplateASCII.dictOffsets,
						dictTemplateASCII.allASCII, columnBlockDictUTF8Valid, true, nil, nil, nil,
					)
				} else {
					d = newColumnBlockCachedDictFromFlatWithState(
						dictTemplateUTF8.dictArena, dictTemplateUTF8.dictOffsets,
						dictTemplateUTF8.allASCII, columnBlockDictUTF8Valid, true, nil, nil, nil,
					)
				}
				if cache.putDict(pk, colName, columnBlockDictModeValuesByCode, d) {
					dictAdmitted.Add(1)
					if i%2 == 1 {
						cp := cache.internPartKey(pk)
						cid := cache.internCol(colName)
						lens := cache.getOrBuildDictRuneLensCompact(cp, cid, d)
						if len(lens) != d.count() {
							t.Errorf("worker %d runeLens len=%d want %d", workerID, len(lens), d.count())
						}
					}
				}
			}
		}(w)
	}

	for w := 0; w < granuleWorkers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			colName := fmt.Sprintf("num_col_%02d", workerID%8)
			for i := 0; i < granulesPerWorker; i++ {
				pk := i5BlockCachePartKey("/tmp/w16c_cap", "hot_g", uint32(50000+workerID), 0)
				cache.putGranule(pk, colName, int32(i), baseGranule)
				if i > 0 && i%4 == 0 {
					cache.getGranule(pk, colName, int32(i-1))
				}
			}
		}(w)
	}

	wg.Wait()

	// Every large dict must succeed (zero starvation under concurrent granule flood).
	if admitted, attempted := dictAdmitted.Load(), dictAttempted.Load(); admitted != attempted {
		t.Fatalf("large-dict starvation at capacity: admitted=%d/%d (thrashSkipped=%d)", admitted, attempted, cache.Stats().ThrashSkipped)
	}
	assertColumnBlockCacheInvariants(t, cache)

	cache.Clear()
	assertColumnBlockCacheInvariants(t, cache)
	if st := cache.Stats(); st.UsedBytes != 0 || st.ActiveEntries != 0 {
		t.Fatalf("expected empty cache after Clear, got used=%d entries=%d", st.UsedBytes, st.ActiveEntries)
	}
}

func TestColumnBlockCache_W16C_SkipDictMetadataEvictsColdestNotHotAdjacent(t *testing.T) {
	// 16 MiB cache -> 16 shards. Fill shards with cold entries first, then admit
	// hot dictionaries and attach runeLens (skipDict != nil). Eviction for
	// runeLens must use global approx-LRU and evict cold entries rather than
	// blindly draining the hot adjacent shard.
	const maxBytes int64 = 16 << 20
	cache := newColumnBlockCache(maxBytes)
	defer cache.Close()

	makeGranule64K := func() *columnBlockCachedGranule {
		vals := make([]int64, 8192)
		vals[0] = int64(1) << 40
		return newColumnBlockCachedInt64Granule(vals, nil, nil)
	}
	g64 := makeGranule64K()

	// Fill ~12 MiB with cold granules across all 16 shards.
	for i := 0; i < 192; i++ {
		pk := i5BlockCachePartKey("/tmp/w16c_skip", "cold", uint32(1+i), 0)
		cache.putGranule(pk, "cold_col", 0, g64)
	}

	// Insert 16 hot non-ASCII dicts (~200 KiB each = ~3.2 MiB total) so cache is
	// nearly full (~15.2 MiB / 16 MiB).
	hotDictTemplate := makeW16CLargeFlatDict(2000, "東京")
	hotPKs := make([]columnBlockPartKey, 16)
	hotDicts := make([]*columnBlockCachedDict, 16)
	for i := range hotPKs {
		hotPKs[i] = i5BlockCachePartKey("/tmp/w16c_skip", "hot", uint32(1000+i), 0)
		hotDicts[i] = newColumnBlockCachedDictFromFlatWithState(
			hotDictTemplate.dictArena, hotDictTemplate.dictOffsets,
			hotDictTemplate.allASCII, columnBlockDictUTF8Valid, true, nil, nil, nil,
		)
		if !cache.putDict(hotPKs[i], "hot_str", columnBlockDictModeValuesByCode, hotDicts[i]) {
			t.Fatalf("putDict hot %d failed", i)
		}
	}

	// Attach XXH3 hashes (~16 KiB each) + runeLens (~8 KiB each) on all 16 hot
	// dicts while cache is at capacity; all 16 hot dicts must stay resident
	// because cold granules should be evicted first.
	for i, pk := range hotPKs {
		cp := cache.internPartKey(pk)
		cid := cache.internCol("hot_str")
		_ = cache.getOrBuildDictRuneLensCompact(cp, cid, hotDicts[i])
		_ = cache.getOrBuildDictXXH3HashesCompact(cp, cid, hotDicts[i])
	}

	survived := 0
	for _, pk := range hotPKs {
		if _, ok := cache.getDict(pk, "hot_str", columnBlockDictModeValuesByCode); ok {
			survived++
		}
	}
	if survived != len(hotPKs) {
		t.Fatalf("expected all %d hot dicts to survive metadata attachment eviction, got %d", len(hotPKs), survived)
	}
	assertColumnBlockCacheInvariants(t, cache)
}

func BenchmarkW16C_ColdDictValidationAndCacheAdmit(b *testing.B) {
	const dictEntries = 200000
	vals := make([]string, dictEntries)
	for i := 0; i < dictEntries; i++ {
		vals[i] = fmt.Sprintf("https://www.example-site-%02d.com/articles/2026/05/entry-%07d?ref=home&tab=%d",
			i%16, i, i%8)
	}
	sort.Strings(vals)
	col := typedColumnAdapterColumn{
		Field: TypedStorageField{Name: "url", ValueType: ColumnStoreValueString},
		Definition: typedcolumn.ColumnDefinition{
			Name: "url",
			Type: typedcolumn.ColumnTypeLowCardinalityCode,
		},
	}
	flatUnknown := buildFlatDictForW16CTest(vals, false)
	flatKnownAsc := buildFlatDictForW16CTest(vals, true)

	b.Run("LegacyDoubleScan", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if err := validateTypedColumnAdapterStringDictionaryFlat(col, dictEntries, flatUnknown); err != nil {
				b.Fatal(err)
			}
			d := newColumnBlockCachedDictFromFlatWithUTF8State(
				flatUnknown.Arena, flatUnknown.Offsets, flatUnknown.AllASCII, columnBlockDictUTF8Valid, nil, nil, nil,
			)
			if !d.sorted {
				b.Fatal("expected sorted")
			}
		}
	})

	b.Run("DenseSingleScan", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if err := validateTypedColumnAdapterStringDictionaryFlat(col, dictEntries, flatUnknown); err != nil {
				b.Fatal(err)
			}
			d := newColumnBlockCachedDictFromFlatWithState(
				flatUnknown.Arena, flatUnknown.Offsets, flatUnknown.AllASCII, columnBlockDictUTF8Valid, true, nil, nil, nil,
			)
			if !d.sorted {
				b.Fatal("expected sorted")
			}
		}
	})

	b.Run("FrontCodedZeroExtraScan", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if err := validateTypedColumnAdapterStringDictionaryFlat(col, dictEntries, flatKnownAsc); err != nil {
				b.Fatal(err)
			}
			d := newColumnBlockCachedDictFromFlatWithState(
				flatKnownAsc.Arena, flatKnownAsc.Offsets, flatKnownAsc.AllASCII, columnBlockDictUTF8Valid, true, nil, nil, nil,
			)
			if !d.sorted {
				b.Fatal("expected sorted")
			}
		}
	})
}

func BenchmarkW16C_ColumnBlockCache_ConcurrentEvictionAtCapacity(b *testing.B) {
	// 64 MiB cache (64 shards) pre-filled to 100% with 16 KiB granules;
	// parallel workers continuously admit 2 MiB dicts + 16 KiB granules at
	// capacity, measuring throughput and contention under the eviction cliff.
	const maxBytes int64 = 64 << 20
	cache := newColumnBlockCache(maxBytes)
	defer cache.Close()

	vals16K := make([]int64, 2048)
	vals16K[0] = int64(1) << 40
	g16K := newColumnBlockCachedInt64Granule(vals16K, nil, nil)
	dict2M := makeW16CLargeFlatDict(20000, "bench")

	prefill := int(maxBytes / g16K.approxBytes)
	for i := 0; i < prefill; i++ {
		pk := i5BlockCachePartKey("/tmp/w16c_bench", "pre", uint32(1+i/64), 0)
		cache.putGranule(pk, fmt.Sprintf("col_%02d", i%8), int32(i%64), g16K)
	}

	var seq atomic.Uint64
	var dictFailed atomic.Int64
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			n := seq.Add(1)
			if n&15 == 0 {
				// 1/16 ops: large ~2 MiB dictionary admission across 8 columns
				pk := i5BlockCachePartKey("/tmp/w16c_bench", "dict", uint32(100000+n), 0)
				if !cache.putDict(pk, fmt.Sprintf("dcol_%d", (n>>4)%8), columnBlockDictModeValuesByCode, dict2M) {
					dictFailed.Add(1)
				}
			} else {
				// 15/16 ops: 16 KiB granule admission
				pk := i5BlockCachePartKey("/tmp/w16c_bench", "gran", uint32(200000+(n>>6)), 0)
				cache.putGranule(pk, fmt.Sprintf("gcol_%d", n%8), int32(n&63), g16K)
			}
		}
	})
	b.StopTimer()
	if failed := dictFailed.Load(); failed > 0 {
		b.Fatalf("unexpected large-dict admission failures under capacity eviction: %d", failed)
	}
}
