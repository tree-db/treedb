package collections

import (
	"fmt"
	"sync"
	"testing"
	"unsafe"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/memtable"
)

func w23BuildRawDocMapBlock(blockStart uint64, entryCount int) []byte {
	blockSize := textV2DefaultDocMapBlockSize
	if uint32(entryCount) > blockSize {
		blockSize = uint32(entryCount)
	}
	entries := make([]textV2DocMapEntry, entryCount)
	for i := 0; i < entryCount; i++ {
		entries[i] = textV2DocMapEntry{
			Ordinal:    blockStart + uint64(i),
			Generation: 1,
			DocumentID: []byte(fmt.Sprintf("doc-%05d", i)),
		}
	}
	return encodeTextV2DocMapBlockValue(textV2DocMapBlockValue{
		BlockStart: blockStart,
		BlockSize:  blockSize,
		Entries:    entries,
	})
}

func TestTextV2RewriteGlobalPoolSteadyStateZeroAllocAcrossFreshCaches(t *testing.T) {
	textV2RewriteGlobalEntryPool.drain()
	defer textV2RewriteGlobalEntryPool.drain()

	const n = int(textV2DefaultNormBlockSize)
	rawNorm := w20RewriteNormBuildRawBlock(1, 2, n)
	rawDocMap := w23BuildRawDocMapBlock(1, n)

	// Warm up global pool with 2 slices (1 norm, 1 docmap) via a first cache lifecycle.
	{
		var warm textV2RewriteBlockCache
		warm.maxBytes = textV2RewriteBlockCacheDefaultMaxBytes
		dNorm, err := decodeTextV2RewriteNormBlockWithAdmitPool(rawNorm, warm.reserveDecoded, warm.releaseDecoded, &warm)
		if err != nil {
			t.Fatalf("warm norm decode: %v", err)
		}
		dDoc, err := decodeTextV2RewriteDocMapBlockWithAdmitPool(rawDocMap, warm.reserveDecoded, warm.releaseDecoded, &warm)
		if err != nil {
			t.Fatalf("warm docmap decode: %v", err)
		}
		if cached, err := warm.put(textV2RewriteBlockKey{kind: textV2RewriteBlockKindNorm, blockStart: 1}, dNorm); err != nil || !cached {
			t.Fatalf("warm put norm cached=%v err=%v", cached, err)
		}
		if cached, err := warm.put(textV2RewriteBlockKey{kind: textV2RewriteBlockKindDocMap, blockStart: 1}, dDoc); err != nil || !cached {
			t.Fatalf("warm put docmap cached=%v err=%v", cached, err)
		}
		warm.close()
	}

	cnt, bytes := textV2RewriteGlobalEntryPool.stats()
	if cnt != 2 || bytes != 2*n*int(unsafe.Sizeof(textV2RewriteValidityEntry{})) {
		t.Fatalf("after warm close stats=(%d, %d) want (2, %d)", cnt, bytes, 2*n*int(unsafe.Sizeof(textV2RewriteValidityEntry{})))
	}

	// Steady-state fresh cache instances decoding both norm and docmap blocks
	// must reuse the global freelist with 0 allocs/op.
	allocs := testing.AllocsPerRun(100, func() {
		var c textV2RewriteBlockCache
		c.maxBytes = textV2RewriteBlockCacheDefaultMaxBytes
		dNorm, err := decodeTextV2RewriteNormBlockWithAdmitPool(rawNorm, c.reserveDecoded, c.releaseDecoded, &c)
		if err != nil || len(dNorm.entries) != n {
			t.Fatalf("norm decode err=%v len=%d", err, len(dNorm.entries))
		}
		dDoc, err := decodeTextV2RewriteDocMapBlockWithAdmitPool(rawDocMap, c.reserveDecoded, c.releaseDecoded, &c)
		if err != nil || len(dDoc.entries) != n {
			t.Fatalf("docmap decode err=%v len=%d", err, len(dDoc.entries))
		}
		c.recycleNormEntries(dNorm.entries, dNorm.cowBytes)
		c.recycleNormEntries(dDoc.entries, dDoc.cowBytes)
		c.close()
	})
	if allocs != 0 {
		t.Fatalf("fresh-cache steady-state norm+docmap decode allocated %.2f allocs/op, want 0", allocs)
	}
}

func TestTextV2RewriteGlobalPoolCeilingAndOversizeDrop(t *testing.T) {
	textV2RewriteGlobalEntryPool.drain()
	defer textV2RewriteGlobalEntryPool.drain()

	// Empty and oversize (> maxSliceCap) slices must be dropped.
	if textV2RewriteGlobalEntryPool.put(nil) {
		t.Fatal("expected nil slice to be rejected")
	}
	if textV2RewriteGlobalEntryPool.put(make([]textV2RewriteValidityEntry, 0, textV2RewriteGlobalPoolMaxSliceCap+1)) {
		t.Fatal("expected oversize slice (> maxSliceCap) to be rejected")
	}
	if cnt, total := textV2RewriteGlobalEntryPool.stats(); cnt != 0 || total != 0 {
		t.Fatalf("after rejected puts stats=(%d, %d) want (0, 0)", cnt, total)
	}

	// Strict 16 MiB byte ceiling enforcement.
	const bigCap = 32768 // 32768 * 24 = 786,432 bytes (~0.75 MiB)
	for i := 0; i < 40; i++ {
		if !textV2RewriteGlobalEntryPool.put(make([]textV2RewriteValidityEntry, 0, bigCap)) {
			t.Fatalf("put(%d) unexpectedly failed", i)
		}
		cnt, total := textV2RewriteGlobalEntryPool.stats()
		if total > textV2RewriteGlobalPoolMaxBytes {
			t.Fatalf("iter %d exceeded 16 MiB ceiling: total=%d max=%d", i, total, textV2RewriteGlobalPoolMaxBytes)
		}
		if cnt > textV2RewriteGlobalPoolMaxEntries {
			t.Fatalf("iter %d exceeded maxEntries: cnt=%d max=%d", i, cnt, textV2RewriteGlobalPoolMaxEntries)
		}
	}

	// Strict maxEntries (1024) ceiling enforcement with small slices.
	textV2RewriteGlobalEntryPool.drain()
	for i := 0; i < textV2RewriteGlobalPoolMaxEntries+64; i++ {
		if !textV2RewriteGlobalEntryPool.put(make([]textV2RewriteValidityEntry, 0, 16)) {
			t.Fatalf("small put(%d) failed", i)
		}
	}
	cnt, total := textV2RewriteGlobalEntryPool.stats()
	if cnt != textV2RewriteGlobalPoolMaxEntries {
		t.Fatalf("cnt=%d want %d", cnt, textV2RewriteGlobalPoolMaxEntries)
	}
	wantBytes := textV2RewriteGlobalPoolMaxEntries * 16 * int(unsafe.Sizeof(textV2RewriteValidityEntry{}))
	if total != wantBytes {
		t.Fatalf("total=%d want %d", total, wantBytes)
	}
}

func TestTextV2RewriteGlobalPoolBestFitAndHeadroomAndTightCOWFallback(t *testing.T) {
	t.Run("best_fit_prefers_exact_then_smallest", func(t *testing.T) {
		textV2RewriteGlobalEntryPool.drain()
		defer textV2RewriteGlobalEntryPool.drain()

		s150 := make([]textV2RewriteValidityEntry, 0, 150)
		s128 := make([]textV2RewriteValidityEntry, 0, 128)
		s135 := make([]textV2RewriteValidityEntry, 0, 135)
		s250 := make([]textV2RewriteValidityEntry, 0, 250)
		p150 := w20RewriteNormSlicePtr(s150)
		p128 := w20RewriteNormSlicePtr(s128)
		p135 := w20RewriteNormSlicePtr(s135)

		textV2RewriteGlobalEntryPool.put(s150)
		textV2RewriteGlobalEntryPool.put(s128)
		textV2RewriteGlobalEntryPool.put(s135)
		textV2RewriteGlobalEntryPool.put(s250)

		got1, ok := textV2RewriteGlobalEntryPool.getBestFit(128, 192)
		if !ok || w20RewriteNormSlicePtr(got1) != p128 || cap(got1) != 128 {
			t.Fatalf("getBestFit(128) want exact 128 (%p), got ok=%v ptr=%p cap=%d", p128, ok, w20RewriteNormSlicePtr(got1), cap(got1))
		}
		got2, ok := textV2RewriteGlobalEntryPool.getBestFit(128, 192)
		if !ok || w20RewriteNormSlicePtr(got2) != p135 || cap(got2) != 135 {
			t.Fatalf("getBestFit(128) 2nd want smallest near 135 (%p), got ok=%v ptr=%p cap=%d", p135, ok, w20RewriteNormSlicePtr(got2), cap(got2))
		}
		got3, ok := textV2RewriteGlobalEntryPool.getBestFit(128, 192)
		if !ok || w20RewriteNormSlicePtr(got3) != p150 || cap(got3) != 150 {
			t.Fatalf("getBestFit(128) 3rd want 150 (%p), got ok=%v ptr=%p cap=%d", p150, ok, w20RewriteNormSlicePtr(got3), cap(got3))
		}
		// Remaining slice has cap=250 > 192 (1.5x of 128): must miss.
		if _, ok := textV2RewriteGlobalEntryPool.getBestFit(128, 192); ok {
			t.Fatal("getBestFit(128, 192) unexpectedly returned cap=250 slice")
		}
	})

	t.Run("effective_max_bytes_headroom_clamp_prevents_bypass", func(t *testing.T) {
		textV2RewriteGlobalEntryPool.drain()
		defer textV2RewriteGlobalEntryPool.drain()

		const entryCount = 128
		const nearCap = 160 // within 1.5x (192), but exceeds tight cache maxBytes
		nearSlice := make([]textV2RewriteValidityEntry, 0, nearCap)
		nearPtr := w20RewriteNormSlicePtr(nearSlice)
		textV2RewriteGlobalEntryPool.put(nearSlice)

		// Cache maxBytes fits exactly 1 block of 128 entries + minIndex (not 160 entries).
		elemBytes := int(unsafe.Sizeof(textV2RewriteValidityEntry{}))
		tightMax := textV2RewriteBlockCacheMinIndexBytes() + entryCount*elemBytes
		cache, budget := w20RewriteNormNewCOWCache(t, tightMax)
		defer func() {
			cache.close()
			budget.Close()
		}()

		raw := w20RewriteNormBuildRawBlock(1, 2, entryCount)
		decoded, err := decodeTextV2RewriteNormBlockWithAdmitPool(raw, cache.reserveDecoded, cache.releaseDecoded, cache)
		if err != nil {
			t.Fatalf("decode: %v", err)
		}
		if w20RewriteNormSlicePtr(decoded.entries) == nearPtr {
			t.Fatalf("headroom clamp failed: borrowed cap=%d slice that exceeds maxBytes=%d", cap(decoded.entries), tightMax)
		}
		if cap(decoded.entries) != entryCount {
			t.Fatalf("cap=%d want %d", cap(decoded.entries), entryCount)
		}
		key := textV2RewriteBlockKey{kind: textV2RewriteBlockKindNorm, blockStart: 1}
		if cached, err := cache.put(key, decoded); err != nil || !cached {
			t.Fatalf("put cached=%v err=%v want cached=true", cached, err)
		}
	})

	t.Run("tight_cow_lease_fallback_without_leak_or_spurious_error", func(t *testing.T) {
		textV2RewriteGlobalEntryPool.drain()
		defer textV2RewriteGlobalEntryPool.drain()

		const entryCount = 128
		const nearCap = 180 // within 1.5x (192), requires larger COW charge than 128
		nearSlice := make([]textV2RewriteValidityEntry, 0, nearCap)
		nearPtr := w20RewriteNormSlicePtr(nearSlice)
		textV2RewriteGlobalEntryPool.put(nearSlice)

		baseCharge := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(textV2RewriteBlockCache{})))
		exactCow := textV2RewriteValidityEntriesCOWCharge(entryCount)
		nearCow := textV2RewriteValidityEntriesCOWCharge(nearCap)
		if nearCow <= exactCow {
			t.Fatalf("expected nearCow (%d) > exactCow (%d)", nearCow, exactCow)
		}

		// Use a 64 KiB COW budget and fill headroom on a separate lease so that
		// exactCow fits, while nearCow exceeds the remaining COW budget.
		const (
			otherBase = uint64(64)
			limit     = uint64(64 << 10)
		)
		limits := memtable.DefaultCOWLimits()
		limits.MaxTotalBytes = limit
		limits.MaxInFlightBytes = limit
		limits.MaxRetiredBytes = limit
		limits.MaxGenerationBytes = limit
		budget, err := memtable.NewCOWBudget(limits)
		if err != nil {
			t.Fatalf("NewCOWBudget: %v", err)
		}
		defer budget.Close()

		lease, err := budget.AcquireExternal(baseCharge)
		if err != nil {
			t.Fatalf("AcquireExternal: %v", err)
		}
		cache := &textV2RewriteBlockCache{
			maxBytes:     textV2RewriteBlockCacheDefaultMaxBytes,
			cowLease:     lease,
			baseCharge:   baseCharge,
			peakCowBytes: baseCharge,
		}
		otherLease, err := budget.AcquireExternal(otherBase)
		if err != nil {
			cache.close()
			t.Fatalf("AcquireExternal(other): %v", err)
		}
		defer func() {
			cache.close()
			otherLease.Close()
			if s := budget.Stats(); s.ReservedBytes != 0 || s.ExternalLeases != 0 {
				t.Fatalf("post-close budget=%+v want 0", s)
			}
		}()

		spare := limit - budget.Stats().TotalBytes
		if spare <= exactCow {
			t.Fatalf("unexpectedly small spare=%d exactCow=%d", spare, exactCow)
		}
		if err := otherLease.Resize(otherBase + spare - exactCow); err != nil {
			t.Fatalf("otherLease.Resize: %v", err)
		}

		entries, cowBytes, poolable, err := acquireTextV2RewriteEntries(entryCount, cache.reserveDecoded, cache.releaseDecoded, cache)
		if err != nil {
			t.Fatalf("acquireTextV2RewriteEntries under tight COW lease failed: %v", err)
		}
		if !poolable || cap(entries) != entryCount || cowBytes != exactCow {
			t.Fatalf("fallback mismatch: poolable=%v cap=%d/%d cow=%d/%d", poolable, cap(entries), entryCount, cowBytes, exactCow)
		}
		if w20RewriteNormSlicePtr(entries) == nearPtr {
			t.Fatalf("unexpectedly kept nearSlice under tight COW limit")
		}
		// Near slice must have been returned to the global pool.
		if cnt, _ := textV2RewriteGlobalEntryPool.stats(); cnt != 1 {
			t.Fatalf("expected nearSlice returned to global pool, got count=%d", cnt)
		}
		cache.releaseDecoded(cowBytes)
	})
}

func TestTextV2RewriteGlobalPoolZeroDoublePutAcrossEvictReclaimClose(t *testing.T) {
	textV2RewriteGlobalEntryPool.drain()
	defer textV2RewriteGlobalEntryPool.drain()

	const (
		n         = int(textV2DefaultNormBlockSize)
		numBlocks = 6
	)
	cache, budget := w20RewriteNormNewCOWCache(t, textV2RewriteBlockCacheDefaultMaxBytes)
	defer budget.Close()

	origPtrs := make(map[*textV2RewriteValidityEntry]bool, numBlocks)
	for i := 0; i < numBlocks; i++ {
		raw := w20RewriteNormBuildRawBlock(uint64(i*n+1), 2, n)
		decoded, err := decodeTextV2RewriteNormBlockWithAdmitPool(raw, cache.reserveDecoded, cache.releaseDecoded, cache)
		if err != nil {
			t.Fatalf("decode(%d): %v", i, err)
		}
		origPtrs[w20RewriteNormSlicePtr(decoded.entries)] = true
		key := textV2RewriteBlockKey{kind: textV2RewriteBlockKindNorm, blockStart: uint64(i*n + 1)}
		if cached, err := cache.put(key, decoded); err != nil || !cached {
			t.Fatalf("put(%d) cached=%v err=%v", i, cached, err)
		}
	}

	// Exercise all teardown/eviction paths in sequence:
	// 1) evictTail -> moves 1 slice to local pool
	cache.evictTail()
	// 2) evictTailNoRecycle -> returns 1 slice directly to global pool
	cache.evictTailNoRecycle()
	// 3) dropOnePooledNormSlice -> returns 1 pooled slice to global pool
	if !cache.dropOnePooledNormSlice() {
		t.Fatal("expected dropOnePooledNormSlice to return true")
	}
	// 4) reclaimAll -> evicts remaining live nodes and clears local pool to global pool
	if !cache.reclaimAll() {
		t.Fatal("expected reclaimAll to return true")
	}
	// 5) close() twice -> must not double-put anything
	cache.close()
	cache.close()

	textV2RewriteGlobalEntryPool.mu.Lock()
	defer textV2RewriteGlobalEntryPool.mu.Unlock()
	if len(textV2RewriteGlobalEntryPool.items) != numBlocks {
		t.Fatalf("global pool len=%d want %d (possible drop or double-put)", len(textV2RewriteGlobalEntryPool.items), numBlocks)
	}
	seen := make(map[*textV2RewriteValidityEntry]bool, numBlocks)
	for i, s := range textV2RewriteGlobalEntryPool.items {
		p := w20RewriteNormSlicePtr(s)
		if p == nil {
			t.Fatalf("item[%d] has nil backing pointer", i)
		}
		if seen[p] {
			t.Fatalf("double-put detected for backing pointer %p", p)
		}
		if !origPtrs[p] {
			t.Fatalf("unexpected backing pointer %p in global pool", p)
		}
		seen[p] = true
	}
}

func TestTextV2RewriteGlobalPoolConcurrentRace(t *testing.T) {
	textV2RewriteGlobalEntryPool.drain()
	defer textV2RewriteGlobalEntryPool.drain()

	const (
		blockGroups = 6
		docsPerBlk  = int(textV2DefaultNormBlockSize)
	)
	d, _ := w20RewriteNormOpenFixture(t, blockGroups, 2)
	defer func() { _ = d.Close() }()

	w20RewriteNormWithSnapshot(t, d, func(snap *backenddb.Snapshot, catalog *collectionCatalog, searchCtx *textV2SearchContext) {
		var wg sync.WaitGroup
		for g := 0; g < 8; g++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				for pass := 0; pass < 16; pass++ {
					cache, err := newTextV2RewriteBlockCacheForCatalog(catalog)
					if err != nil {
						t.Errorf("g=%d pass=%d newCache: %v", id, pass, err)
						return
					}
					for b := 0; b < blockGroups; b++ {
						ord := uint64(((id+b)%blockGroups)*docsPerBlk + 1)
						if entry, ok, err := cache.normEntry(snap, catalog, searchCtx, ord); err != nil || !ok || entry.Ordinal != ord {
							cache.close()
							t.Errorf("g=%d pass=%d normEntry(%d) ok=%v entry=%+v err=%v", id, pass, ord, ok, entry, err)
							return
						}
						if entry, ok, err := cache.docMapEntry(snap, catalog, searchCtx, ord); err != nil || !ok || entry.Ordinal != ord {
							cache.close()
							t.Errorf("g=%d pass=%d docMapEntry(%d) ok=%v entry=%+v err=%v", id, pass, ord, ok, entry, err)
							return
						}
					}
					if pass%3 == 0 {
						cache.evictTailNoRecycle()
					}
					if pass%5 == 0 {
						cache.reclaimAll()
					}
					cache.close()
				}
			}(g)
		}
		wg.Wait()
	})

	cnt, total := textV2RewriteGlobalEntryPool.stats()
	if cnt == 0 || total == 0 {
		t.Fatalf("expected non-empty global pool after concurrent passes, got cnt=%d total=%d", cnt, total)
	}
	if total > textV2RewriteGlobalPoolMaxBytes || cnt > textV2RewriteGlobalPoolMaxEntries {
		t.Fatalf("global pool exceeded bounds: cnt=%d total=%d", cnt, total)
	}
}

func BenchmarkTextV2RewriteCacheLifecycle_GlobalPool(b *testing.B) {
	const (
		blockGroups = 8
		docsPerBlk  = int(textV2DefaultNormBlockSize)
	)
	d, _ := w20RewriteNormOpenFixture(b, blockGroups, 2)
	defer func() { _ = d.Close() }()

	b.Run("fresh_cache_norm_and_docmap_8blocks", func(b *testing.B) {
		w20RewriteNormWithSnapshot(b, d, func(snap *backenddb.Snapshot, catalog *collectionCatalog, searchCtx *textV2SearchContext) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				cache, err := newTextV2RewriteBlockCacheForCatalog(catalog)
				if err != nil {
					b.Fatalf("newTextV2RewriteBlockCacheForCatalog: %v", err)
				}
				for g := 0; g < blockGroups; g++ {
					ord := uint64(g*docsPerBlk + 1)
					if _, ok, err := cache.normEntry(snap, catalog, searchCtx, ord); err != nil || !ok {
						cache.close()
						b.Fatalf("normEntry(%d) ok=%v err=%v", ord, ok, err)
					}
					if _, ok, err := cache.docMapEntry(snap, catalog, searchCtx, ord); err != nil || !ok {
						cache.close()
						b.Fatalf("docMapEntry(%d) ok=%v err=%v", ord, ok, err)
					}
				}
				cache.close()
			}
		})
	})

	b.Run("fresh_cache_decode_only_128", func(b *testing.B) {
		raw := w20RewriteNormBuildRawBlock(1, 2, docsPerBlk)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var cache textV2RewriteBlockCache
			cache.maxBytes = textV2RewriteBlockCacheDefaultMaxBytes
			decoded, err := decodeTextV2RewriteNormBlockWithAdmitPool(raw, cache.reserveDecoded, cache.releaseDecoded, &cache)
			if err != nil || len(decoded.entries) != docsPerBlk {
				b.Fatalf("decode err=%v len=%d", err, len(decoded.entries))
			}
			cache.recycleNormEntries(decoded.entries, decoded.cowBytes)
			cache.close()
		}
	})
}
