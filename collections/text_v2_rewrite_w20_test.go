package collections

import (
	"bytes"
	"fmt"
	"strings"
	"sync"
	"testing"
	"unsafe"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/memtable"
)

func w20RewriteNormBuildRawBlock(blockStart uint64, fieldCount uint32, entryCount int) []byte {
	blockSize := textV2DefaultNormBlockSize
	if uint32(entryCount) > blockSize {
		blockSize = uint32(entryCount)
	}
	entries := make([]textV2NormBlockEntry, entryCount)
	for i := 0; i < entryCount; i++ {
		lengths := make([]uint32, fieldCount)
		for f := uint32(0); f < fieldCount; f++ {
			lengths[f] = uint32((i + int(f) + 1) % 31)
		}
		entries[i] = textV2NormBlockEntry{
			Ordinal:      blockStart + uint64(i),
			Generation:   1,
			FieldLengths: lengths,
		}
	}
	return encodeTextV2NormBlockValue(textV2NormBlockValue{
		BlockStart: blockStart,
		BlockSize:  blockSize,
		FieldCount: fieldCount,
		Entries:    entries,
	})
}

func w20RewriteNormSlicePtr(entries []textV2RewriteValidityEntry) *textV2RewriteValidityEntry {
	if cap(entries) == 0 {
		return nil
	}
	return &entries[:1][0]
}

func w20RewriteNormNewCOWCache(tb testing.TB, maxBytes int) (*textV2RewriteBlockCache, *memtable.COWBudget) {
	tb.Helper()
	budget, err := memtable.NewCOWBudget(memtable.DefaultCOWLimits())
	if err != nil {
		tb.Fatalf("NewCOWBudget: %v", err)
	}
	baseCharge := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(textV2RewriteBlockCache{})))
	lease, err := budget.AdmitNativeBytes(baseCharge)
	if err != nil {
		budget.Close()
		tb.Fatalf("AdmitNativeBytes: %v", err)
	}
	cache := &textV2RewriteBlockCache{
		maxBytes:     maxBytes,
		cowLease:     lease,
		baseCharge:   baseCharge,
		peakCowBytes: baseCharge,
	}
	if err := cache.resizeCOWLease(); err != nil {
		cache.close()
		budget.Close()
		tb.Fatalf("resizeCOWLease: %v", err)
	}
	return cache, budget
}

func w20RewriteNormOpenFixture(tb testing.TB, blockGroups int, fieldCount int) (*backenddb.DB, TextIndexDefinition) {
	tb.Helper()
	d := openTextV2TestDB(tb, tb.TempDir(), false)
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{Name: "docs"}); err != nil {
		_ = d.Close()
		tb.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("docs")
	if err != nil {
		_ = d.Close()
		tb.Fatalf("OpenCollection: %v", err)
	}
	docsN := blockGroups * int(textV2DefaultNormBlockSize)
	ids := make([][]byte, docsN)
	docs := make([][]byte, docsN)
	var docJSON string
	if fieldCount == 1 {
		docJSON = `{"body":"alpha beta gamma"}`
	} else {
		docJSON = `{"title":"alpha","body":"beta gamma"}`
	}
	for i := 0; i < docsN; i++ {
		ids[i] = []byte(fmt.Sprintf("d%05d", i))
		docs[i] = []byte(docJSON)
	}
	if _, err := col.InsertBatch(ids, docs); err != nil {
		_ = d.Close()
		tb.Fatalf("InsertBatch: %v", err)
	}
	fields := []TextIndexField{{Field: "body"}}
	if fieldCount > 1 {
		fields = []TextIndexField{{Field: "title"}, {Field: "body"}}
	}
	def := TextIndexDefinition{
		Name:    "lexical",
		Version: TextIndexVersionV2,
		Fields:  fields,
	}
	if _, _, err := col.CreateTextIndex(def); err != nil {
		_ = d.Close()
		tb.Fatalf("CreateTextIndex: %v", err)
	}
	return d, def
}

func w20RewriteNormWithSnapshot(tb testing.TB, d *backenddb.DB, fn func(*backenddb.Snapshot, *collectionCatalog, *textV2SearchContext)) {
	tb.Helper()
	snap := d.AcquireSnapshot()
	if snap == nil {
		tb.Fatal("snapshot nil")
	}
	defer func() { _ = snap.Close() }()
	catalog, err := loadCollectionCatalog(snap, "docs")
	if err != nil {
		tb.Fatalf("loadCollectionCatalog: %v", err)
	}
	idxDef, ok := findTextIndex(catalog.meta.TextIndexes, "lexical")
	if !ok {
		tb.Fatal("missing lexical text index")
	}
	searchCtx, err := newTextV2SearchContext(snap, catalog, idxDef, nil)
	if err != nil {
		tb.Fatalf("newTextV2SearchContext: %v", err)
	}
	fn(snap, catalog, searchCtx)
}

func TestW20RewriteNormExactCapAndCOWParity(t *testing.T) {
	textV2RewriteGlobalEntryPool.drain()
	defer textV2RewriteGlobalEntryPool.drain()
	entryCounts := []int{0, 1, 17, 127, 128, 129, 4096}
	cache, budget := w20RewriteNormNewCOWCache(t, textV2RewriteBlockCacheDefaultMaxBytes)
	defer func() {
		cache.close()
		if s := budget.Stats(); s.ReservedBytes != 0 || s.ExternalLeases != 0 {
			t.Fatalf("post-close budget=%+v want 0 reserved / 0 leases", s)
		}
		budget.Close()
	}()

	const elemBytes = int(unsafe.Sizeof(textV2RewriteValidityEntry{}))
	for _, n := range entryCounts {
		raw := w20RewriteNormBuildRawBlock(1, 2, n)
		// First decode -> cache put -> evict (populates exact-size freelist).
		decoded1, err := decodeTextV2RewriteNormBlockWithAdmitPool(raw, cache.reserveDecoded, cache.releaseDecoded, cache)
		if err != nil {
			t.Fatalf("decode1(%d): %v", n, err)
		}
		if cap(decoded1.entries) != n || len(decoded1.entries) != n {
			t.Fatalf("decode1(%d) len=%d cap=%d want %d", n, len(decoded1.entries), cap(decoded1.entries), n)
		}
		wantBytes := n * elemBytes
		if got := textV2RewriteValidityEntriesBytes(decoded1.entries); got != wantBytes {
			t.Fatalf("decode1(%d) bytes=%d want %d", n, got, wantBytes)
		}
		wantCow := uint64(0)
		if n > 0 {
			wantCow = memtable.COWAllocationCharge(uint64(wantBytes))
		}
		if decoded1.cowBytes != wantCow {
			t.Fatalf("decode1(%d) cowBytes=%d want %d", n, decoded1.cowBytes, wantCow)
		}
		ptr1 := w20RewriteNormSlicePtr(decoded1.entries)
		key := textV2RewriteBlockKey{kind: textV2RewriteBlockKindNorm, blockStart: uint64(n*128 + 1)}
		cached, err := cache.put(key, decoded1)
		if err != nil || !cached {
			t.Fatalf("put(%d) cached=%v err=%v", n, cached, err)
		}
		_, h, ok := cache.lookup(key)
		if !ok {
			t.Fatalf("lookup(%d) missing", n)
		}
		cache.evictHandle(h)
		if cache.liveCharge != 0 {
			t.Fatalf("after evict(%d) liveCharge=%d want 0", n, cache.liveCharge)
		}

		// Second decode must reuse the exact-cap recycled slice and keep COW parity.
		decoded2, err := decodeTextV2RewriteNormBlockWithAdmitPool(raw, cache.reserveDecoded, cache.releaseDecoded, cache)
		if err != nil {
			t.Fatalf("decode2(%d): %v", n, err)
		}
		if cap(decoded2.entries) != n || len(decoded2.entries) != n {
			t.Fatalf("decode2(%d) len=%d cap=%d want %d", n, len(decoded2.entries), cap(decoded2.entries), n)
		}
		if n > 0 && w20RewriteNormSlicePtr(decoded2.entries) != ptr1 {
			t.Fatalf("decode2(%d) did not reuse exact-size slice: got=%p want=%p", n, w20RewriteNormSlicePtr(decoded2.entries), ptr1)
		}
		if decoded2.cowBytes != wantCow || textV2RewriteValidityEntriesBytes(decoded2.entries) != wantBytes {
			t.Fatalf("decode2(%d) cow=%d/%d bytes=%d/%d", n, decoded2.cowBytes, wantCow, textV2RewriteValidityEntriesBytes(decoded2.entries), wantBytes)
		}
		cache.recycleNormEntries(decoded2.entries, decoded2.cowBytes)
	}

	// Second pass via cache.normBlockAt against real blocks confirms exact cap == entryCount.
	textV2RewriteGlobalEntryPool.drain()
	d, _ := w20RewriteNormOpenFixture(t, 2, 2)
	defer func() { _ = d.Close() }()
	w20RewriteNormWithSnapshot(t, d, func(snap *backenddb.Snapshot, catalog *collectionCatalog, searchCtx *textV2SearchContext) {
		c2, err := newTextV2RewriteBlockCacheForCatalog(catalog)
		if err != nil {
			t.Fatalf("newTextV2RewriteBlockCacheForCatalog: %v", err)
		}
		defer c2.close()
		entries, cowBytes, cached, err := c2.normBlockAt(snap, catalog, searchCtx, 1)
		if err != nil || !cached {
			t.Fatalf("normBlockAt(1) cached=%v err=%v", cached, err)
		}
		if cap(entries) != int(textV2DefaultNormBlockSize) || len(entries) != int(textV2DefaultNormBlockSize) {
			t.Fatalf("normBlockAt(1) len=%d cap=%d want %d", len(entries), cap(entries), textV2DefaultNormBlockSize)
		}
		wantBytes := int(textV2DefaultNormBlockSize) * elemBytes
		if textV2RewriteValidityEntriesBytes(entries) != wantBytes {
			t.Fatalf("normBlockAt(1) entriesBytes=%d want %d", textV2RewriteValidityEntriesBytes(entries), wantBytes)
		}
		wantCow := uint64(0)
		if c2.cowLease != nil {
			wantCow = memtable.COWAllocationCharge(uint64(wantBytes))
		}
		if cowBytes != wantCow {
			t.Fatalf("normBlockAt(1) cowBytes=%d want %d (cowLease=%v)", cowBytes, wantCow, c2.cowLease != nil)
		}
	})
}

func TestW20RewriteNormUnadmittedNeverAliasesOrPools(t *testing.T) {
	raw := w20RewriteNormBuildRawBlock(1, 2, int(textV2DefaultNormBlockSize))
	first, err := decodeTextV2RewriteNormBlock(raw)
	if err != nil {
		t.Fatalf("first decode: %v", err)
	}
	origOrd := first.entries[0].Ordinal
	firstPtr := w20RewriteNormSlicePtr(first.entries)
	first.entries[0].Ordinal = 999999

	// Warm & evict an admitted cache entry so a pool holds a 128-entry slice.
	cache, budget := w20RewriteNormNewCOWCache(t, textV2RewriteBlockCacheDefaultMaxBytes)
	defer func() {
		cache.close()
		budget.Close()
	}()
	pooled, err := decodeTextV2RewriteNormBlockWithAdmitPool(raw, cache.reserveDecoded, cache.releaseDecoded, cache)
	if err != nil {
		t.Fatalf("admitted decode: %v", err)
	}
	pooledPtr := w20RewriteNormSlicePtr(pooled.entries)
	key := textV2RewriteBlockKey{kind: textV2RewriteBlockKindNorm, blockStart: 1}
	if cached, err := cache.put(key, pooled); err != nil || !cached {
		t.Fatalf("put cached=%v err=%v", cached, err)
	}
	_, h, _ := cache.lookup(key)
	cache.evictHandle(h)

	second, err := decodeTextV2RewriteNormBlock(raw)
	if err != nil {
		t.Fatalf("second decode: %v", err)
	}
	secondPtr := w20RewriteNormSlicePtr(second.entries)
	if secondPtr == firstPtr || secondPtr == pooledPtr {
		t.Fatalf("unadmitted decode aliased backing array: first=%p pooled=%p second=%p", firstPtr, pooledPtr, secondPtr)
	}
	if second.entries[0].Ordinal != origOrd {
		t.Fatalf("second ordinal=%d want %d", second.entries[0].Ordinal, origOrd)
	}
	if first.entries[0].Ordinal != 999999 {
		t.Fatalf("first slice unexpectedly mutated: %d", first.entries[0].Ordinal)
	}
}

func TestW20RewriteNormErrorEvictReplaceCloseRecycle(t *testing.T) {
	t.Run("evict_handle_recycles_on_next_norm_block_decode", func(t *testing.T) {
		d, _ := w20RewriteNormOpenFixture(t, 2, 2)
		defer func() { _ = d.Close() }()
		w20RewriteNormWithSnapshot(t, d, func(snap *backenddb.Snapshot, catalog *collectionCatalog, searchCtx *textV2SearchContext) {
			cache, err := newTextV2RewriteBlockCacheForCatalog(catalog)
			if err != nil {
				t.Fatalf("newTextV2RewriteBlockCacheForCatalog: %v", err)
			}
			defer cache.close()

			entries1, _, cached1, err := cache.normBlockAt(snap, catalog, searchCtx, 1)
			if err != nil || !cached1 {
				t.Fatalf("normBlockAt(1) cached=%v err=%v", cached1, err)
			}
			ptr1 := w20RewriteNormSlicePtr(entries1)
			_, h1, ok := cache.lookup(textV2RewriteBlockKey{kind: textV2RewriteBlockKindNorm, blockStart: 1})
			if !ok {
				t.Fatal("block 1 missing from cache")
			}
			cache.evictHandle(h1)

			entries2, _, cached2, err := cache.normBlockAt(snap, catalog, searchCtx, 129)
			if err != nil || !cached2 {
				t.Fatalf("normBlockAt(129) cached=%v err=%v", cached2, err)
			}
			ptr2 := w20RewriteNormSlicePtr(entries2)
			if ptr2 != ptr1 {
				t.Fatalf("expected evicted 128-entry slice to be recycled on next admitted norm decode: got=%p want=%p", ptr2, ptr1)
			}
			if cap(entries2) != int(textV2DefaultNormBlockSize) {
				t.Fatalf("recycled cap=%d want %d", cap(entries2), textV2DefaultNormBlockSize)
			}
		})
	})

	t.Run("put_with_admit_replacement_recycles", func(t *testing.T) {
		d, _ := w20RewriteNormOpenFixture(t, 2, 2)
		defer func() { _ = d.Close() }()
		w20RewriteNormWithSnapshot(t, d, func(snap *backenddb.Snapshot, catalog *collectionCatalog, searchCtx *textV2SearchContext) {
			cache, err := newTextV2RewriteBlockCacheForCatalog(catalog)
			if err != nil {
				t.Fatalf("newTextV2RewriteBlockCacheForCatalog: %v", err)
			}
			defer cache.close()

			entries1, _, cached1, err := cache.normBlockAt(snap, catalog, searchCtx, 1)
			if err != nil || !cached1 {
				t.Fatalf("normBlockAt(1) cached=%v err=%v", cached1, err)
			}
			ptr1 := w20RewriteNormSlicePtr(entries1)

			// Replace block 1 with a fresh exact-size slice via putWithAdmit.
			repCow, err := cache.reserveDecoded(int(textV2DefaultNormBlockSize))
			if err != nil {
				t.Fatalf("reserveDecoded: %v", err)
			}
			repEntries := make([]textV2RewriteValidityEntry, textV2DefaultNormBlockSize)
			key1 := textV2RewriteBlockKey{kind: textV2RewriteBlockKindNorm, blockStart: 1}
			if cached, err := cache.putWithAdmit(key1, textV2RewriteDecodedBlock{
				blockStart: 1,
				blockSize:  textV2DefaultNormBlockSize,
				fieldCount: 2,
				entries:    repEntries,
				cowBytes:   repCow,
			}, 0, false); err != nil || !cached {
				t.Fatalf("putWithAdmit replace cached=%v err=%v", cached, err)
			}

			entries2, _, cached2, err := cache.normBlockAt(snap, catalog, searchCtx, 129)
			if err != nil || !cached2 {
				t.Fatalf("normBlockAt(129) cached=%v err=%v", cached2, err)
			}
			if got := w20RewriteNormSlicePtr(entries2); got != ptr1 {
				t.Fatalf("expected replaced 128-entry slice to be recycled: got=%p want=%p", got, ptr1)
			}
		})
	})

	t.Run("norm_block_at_uncached_does_not_recycle", func(t *testing.T) {
		d, _ := w20RewriteNormOpenFixture(t, 2, 2)
		defer func() { _ = d.Close() }()
		w20RewriteNormWithSnapshot(t, d, func(snap *backenddb.Snapshot, catalog *collectionCatalog, searchCtx *textV2SearchContext) {
			restore := setTextV2RewriteBlockCacheTestHook(64, nil)
			cache, err := newTextV2RewriteBlockCacheForCatalog(catalog)
			restore()
			if err != nil {
				t.Fatalf("newTextV2RewriteBlockCacheForCatalog: %v", err)
			}
			defer cache.close()

			entries1, cow1, cached1, err := cache.normBlockAt(snap, catalog, searchCtx, 1)
			if err != nil || cached1 {
				t.Fatalf("normBlockAt(1) cached=%v err=%v want uncached", cached1, err)
			}
			defer cache.releaseDecoded(cow1)
			origOrd := entries1[0].Ordinal
			entries1[0].Ordinal = 777777

			entries2, cow2, cached2, err := cache.normBlockAt(snap, catalog, searchCtx, 129)
			if err != nil || cached2 {
				t.Fatalf("normBlockAt(129) cached=%v err=%v want uncached", cached2, err)
			}
			defer cache.releaseDecoded(cow2)

			if w20RewriteNormSlicePtr(entries1) == w20RewriteNormSlicePtr(entries2) {
				t.Fatalf("normBlockAt(!cached) recycled caller-owned slice and caused aliasing")
			}
			if entries1[0].Ordinal != 777777 || entries2[0].Ordinal != 129 || origOrd != 1 {
				t.Fatalf("unexpected aliasing origOrd=%d entries1[0]=%d entries2[0]=%d", origOrd, entries1[0].Ordinal, entries2[0].Ordinal)
			}
		})
	})

	t.Run("mismatch_and_decode_error_recycle", func(t *testing.T) {
		d, _ := w20RewriteNormOpenFixture(t, 2, 2)
		defer func() { _ = d.Close() }()

		var normRoot string
		w20RewriteNormWithSnapshot(t, d, func(_ *backenddb.Snapshot, _ *collectionCatalog, searchCtx *textV2SearchContext) {
			normRoot = searchCtx.normBlocksRootName
		})

		// First: key/value mismatch (1-field valid block stored under 2-field index).
		wrongField := w20RewriteNormBuildRawBlock(1, 1, int(textV2DefaultNormBlockSize))
		corruptTextRootValue(t, d, "docs", normRoot, encodeTextV2BlockKey(1), wrongField)

		w20RewriteNormWithSnapshot(t, d, func(snap *backenddb.Snapshot, catalog *collectionCatalog, searchCtx *textV2SearchContext) {
			cache, err := newTextV2RewriteBlockCacheForCatalog(catalog)
			if err != nil {
				t.Fatalf("newTextV2RewriteBlockCacheForCatalog: %v", err)
			}
			defer cache.close()

			_, _, err = cache.normEntry(snap, catalog, searchCtx, 1)
			if err == nil || !strings.Contains(err.Error(), "key/value mismatch") {
				t.Fatalf("normEntry mismatch err=%v", err)
			}
			if cache.liveCharge != 0 {
				t.Fatalf("after mismatch liveCharge=%d want 0", cache.liveCharge)
			}
			if cache.normEntryPoolEntries != int(textV2DefaultNormBlockSize) {
				t.Fatalf("after mismatch normEntryPoolEntries=%d want %d", cache.normEntryPoolEntries, textV2DefaultNormBlockSize)
			}
		})

		// Second: trailing byte decode error (error defer inside decodeTextV2RewriteNormBlockWithAdmit).
		trailing := append(bytes.Clone(w20RewriteNormBuildRawBlock(1, 2, int(textV2DefaultNormBlockSize))), 0x7f)
		corruptTextRootValue(t, d, "docs", normRoot, encodeTextV2BlockKey(1), trailing)

		w20RewriteNormWithSnapshot(t, d, func(snap *backenddb.Snapshot, catalog *collectionCatalog, searchCtx *textV2SearchContext) {
			cache, err := newTextV2RewriteBlockCacheForCatalog(catalog)
			if err != nil {
				t.Fatalf("newTextV2RewriteBlockCacheForCatalog: %v", err)
			}
			defer cache.close()

			// Warm block 129, evict it to seed the pool, then hit the trailing-byte error on block 1.
			entries129, _, cached, err := cache.normBlockAt(snap, catalog, searchCtx, 129)
			if err != nil || !cached {
				t.Fatalf("normBlockAt(129) cached=%v err=%v", cached, err)
			}
			seedPtr := w20RewriteNormSlicePtr(entries129)
			_, h, _ := cache.lookup(textV2RewriteBlockKey{kind: textV2RewriteBlockKindNorm, blockStart: 129})
			cache.evictHandle(h)

			if _, _, _, err := cache.normBlockAt(snap, catalog, searchCtx, 1); err == nil || !strings.Contains(err.Error(), "trailing bytes") {
				t.Fatalf("normBlockAt(1) trailing err=%v", err)
			}
			if cache.liveCharge != 0 {
				t.Fatalf("after decode error liveCharge=%d want 0", cache.liveCharge)
			}

			// Next admitted norm decode must still get the recycled slice (not lost on error defer).
			entriesAgain, _, cachedAgain, err := cache.normBlockAt(snap, catalog, searchCtx, 129)
			if err != nil || !cachedAgain {
				t.Fatalf("normBlockAt(129) retry cached=%v err=%v", cachedAgain, err)
			}
			if got := w20RewriteNormSlicePtr(entriesAgain); got != seedPtr {
				t.Fatalf("slice lost across decode error defer: got=%p want=%p", got, seedPtr)
			}
		})
	})

	t.Run("close_releases_cow_budget", func(t *testing.T) {
		cache, budget := w20RewriteNormNewCOWCache(t, textV2RewriteBlockCacheDefaultMaxBytes)
		defer budget.Close()
		raw := w20RewriteNormBuildRawBlock(1, 2, int(textV2DefaultNormBlockSize))
		decoded, err := decodeTextV2RewriteNormBlockWithAdmitPool(raw, cache.reserveDecoded, cache.releaseDecoded, cache)
		if err != nil {
			t.Fatalf("decode: %v", err)
		}
		key := textV2RewriteBlockKey{kind: textV2RewriteBlockKindNorm, blockStart: 1}
		if cached, err := cache.put(key, decoded); err != nil || !cached {
			t.Fatalf("put cached=%v err=%v", cached, err)
		}
		_, h, _ := cache.lookup(key)
		cache.evictHandle(h)
		if cache.normEntryPoolEntries != int(textV2DefaultNormBlockSize) || cache.normPoolCOWBytes == 0 {
			t.Fatalf("before close expected pooled slice, got entries=%d cow=%d", cache.normEntryPoolEntries, cache.normPoolCOWBytes)
		}
		cache.close()
		if cache.normEntryPoolLen != 0 || cache.normEntryPoolEntries != 0 || cache.normPoolCOWBytes != 0 || cache.normPoolRetainedBytes != 0 {
			t.Fatalf("after close pool not cleared: len=%d entries=%d cow=%d retained=%d", cache.normEntryPoolLen, cache.normEntryPoolEntries, cache.normPoolCOWBytes, cache.normPoolRetainedBytes)
		}
		if s := budget.Stats(); s.ReservedBytes != 0 || s.ExternalLeases != 0 {
			t.Fatalf("after close budget=%+v want 0", s)
		}
	})
}

func TestW20RewriteNormPoolBoundsAndClear(t *testing.T) {
	cache, budget := w20RewriteNormNewCOWCache(t, textV2RewriteBlockCacheDefaultMaxBytes)
	defer budget.Close()
	wantEmptyReserved := budget.Stats().ReservedBytes

	// Helper simulating an admitted norm decode (charges cowLease -> liveCharge).
	allocAdmitted := func(entryCount int) ([]textV2RewriteValidityEntry, uint64) {
		t.Helper()
		cow, err := cache.reserveDecoded(entryCount)
		if err != nil {
			t.Fatalf("reserveDecoded(%d): %v", entryCount, err)
		}
		return make([]textV2RewriteValidityEntry, 0, entryCount), cow
	}

	// Oversized entryCount (> 4096) must not be pooled and must refund COW charge.
	oversized, oversizedCow := allocAdmitted(textV2RewriteNormPoolMaxEntryCount + 1)
	cache.recycleNormEntries(oversized, oversizedCow)
	if cache.normEntryPoolEntries != 0 || cache.normPoolCOWBytes != 0 || cache.liveCharge != 0 {
		t.Fatalf("oversized entry not dropped: entries=%d poolCow=%d live=%d", cache.normEntryPoolEntries, cache.normPoolCOWBytes, cache.liveCharge)
	}

	// Non-exact capacity slice passed to recycle is stored under its true cap,
	// rejected when outside [entryCount, entryCount+entryCount/2], and reused
	// on near-size requests with exact COW charge transfer.
	odd, oddCow := allocAdmitted(130)
	oddCap := cap(odd)
	oddPtr := w20RewriteNormSlicePtr(odd)
	cache.recycleNormEntries(odd, oddCow)
	if cache.normEntryPoolEntries != oddCap || cache.normPoolCOWBytes != oddCow {
		t.Fatalf("odd slice accounting mismatch: entries=%d poolCow=%d want %d/%d", cache.normEntryPoolEntries, cache.normPoolCOWBytes, oddCap, oddCow)
	}
	if _, _, ok := cache.borrowNormEntries(80); ok {
		t.Fatalf("borrowNormEntries(80) unexpectedly returned cap=%d slice (>1.5x)", oddCap)
	}
	if _, _, ok := cache.borrowNormEntries(oddCap + 1); ok {
		t.Fatalf("borrowNormEntries(%d) unexpectedly returned cap=%d slice", oddCap+1, oddCap)
	}
	near, nearCow, ok := cache.borrowNormEntries(128)
	if !ok || w20RewriteNormSlicePtr(near) != oddPtr || cap(near) != oddCap || nearCow != oddCow {
		t.Fatalf("borrowNormEntries(128) near-fit mismatch: ok=%v ptr=%p/%p cap=%d/%d cow=%d/%d", ok, w20RewriteNormSlicePtr(near), oddPtr, cap(near), oddCap, nearCow, oddCow)
	}
	if cache.liveCharge != oddCow || cache.normPoolCOWBytes != 0 {
		t.Fatalf("near-fit borrow charge mismatch: live=%d poolCow=%d want %d/0", cache.liveCharge, cache.normPoolCOWBytes, oddCow)
	}
	cache.recycleNormEntries(near, nearCow)
	cache.clearNormEntryPool()
	if cache.normPoolCOWBytes != 0 || cache.normPoolRetainedBytes != 0 || cache.retainedBytes != 0 {
		t.Fatalf("clearNormEntryPool left charges: poolCow=%d poolRetained=%d retained=%d", cache.normPoolCOWBytes, cache.normPoolRetainedBytes, cache.retainedBytes)
	}

	// Pool-only cache stays charged to BOTH cowLease and retainedBytes; borrowing
	// transfers charge back to live without double-charging; reclaimOne / reclaimAll
	// genuinely restore COW headroom.
	oneCowWant := memtable.COWAllocationCharge(uint64(textV2DefaultNormBlockSize) * uint64(unsafe.Sizeof(textV2RewriteValidityEntry{})))
	s1, c1 := allocAdmitted(int(textV2DefaultNormBlockSize))
	s2, c2 := allocAdmitted(int(textV2DefaultNormBlockSize))
	s1Ptr := w20RewriteNormSlicePtr(s1)
	reservedLive := budget.Stats().ReservedBytes
	cache.recycleNormEntries(s1, c1)
	cache.recycleNormEntries(s2, c2)
	if cache.liveCharge != 0 || cache.normPoolCOWBytes != c1+c2 || cache.normPoolRetainedBytes != 2*textV2RewriteValidityEntriesBytes(s1) {
		t.Fatalf("pool-only accounting: live=%d poolCow=%d poolRetained=%d", cache.liveCharge, cache.normPoolCOWBytes, cache.normPoolRetainedBytes)
	}
	if got := budget.Stats().ReservedBytes; got != reservedLive {
		t.Fatalf("recycling refunded COW charge while retaining slices: reserved=%d want=%d", got, reservedLive)
	}
	if got := cache.retainedBytes; got != cache.normPoolRetainedBytes {
		t.Fatalf("retainedBytes=%d want %d (pool must count against retainedBytes)", got, cache.normPoolRetainedBytes)
	}
	borrowed, borrowedCow, ok := cache.borrowNormEntries(int(textV2DefaultNormBlockSize))
	if !ok || borrowedCow != oneCowWant || cap(borrowed) != int(textV2DefaultNormBlockSize) {
		t.Fatalf("borrowNormEntries ok=%v cow=%d/%d cap=%d", ok, borrowedCow, oneCowWant, cap(borrowed))
	}
	if got := budget.Stats().ReservedBytes; got != reservedLive {
		t.Fatalf("borrow double-charged COW budget: reserved=%d want=%d", got, reservedLive)
	}
	if cache.liveCharge != borrowedCow || cache.normPoolCOWBytes != oneCowWant {
		t.Fatalf("post-borrow charges: live=%d poolCow=%d want %d/%d", cache.liveCharge, cache.normPoolCOWBytes, borrowedCow, oneCowWant)
	}
	cache.recycleNormEntries(borrowed, borrowedCow)
	if got := budget.Stats().ReservedBytes; got != reservedLive {
		t.Fatalf("re-recycle changed COW budget: reserved=%d want=%d", got, reservedLive)
	}
	_ = s1Ptr

	// reclaimOne on a pool-only cache must genuinely restore COW headroom.
	if !cache.reclaimOne() {
		t.Fatal("expected reclaimOne to drop a pooled slice")
	}
	if got := budget.Stats().ReservedBytes; got != reservedLive-oneCowWant {
		t.Fatalf("reclaimOne did not restore COW headroom: reserved=%d want=%d", got, reservedLive-oneCowWant)
	}
	if !cache.reclaimAll() {
		t.Fatal("expected reclaimAll to drop remaining pooled slice")
	}
	if cache.normEntryPoolLen != 0 || cache.normEntryPoolEntries != 0 || cache.normPoolCOWBytes != 0 || cache.normPoolRetainedBytes != 0 {
		t.Fatalf("after reclaimAll pool not cleared: len=%d entries=%d cow=%d retained=%d", cache.normEntryPoolLen, cache.normEntryPoolEntries, cache.normPoolCOWBytes, cache.normPoolRetainedBytes)
	}
	if got := budget.Stats().ReservedBytes; got != wantEmptyReserved {
		t.Fatalf("after reclaimAll reserved=%d want empty reserved=%d", got, wantEmptyReserved)
	}

	// Doc-map blocks with poolable=true recycle into the shared validity-entry pool
	// while keeping COW ownership exact; poolable=false refunds COW on evict.
	docEntries, docCow := allocAdmitted(int(textV2DefaultDocMapBlockSize))
	docCap := cap(docEntries)
	docKey := textV2RewriteBlockKey{kind: textV2RewriteBlockKindDocMap, blockStart: 1}
	if cached, err := cache.put(docKey, textV2RewriteDecodedBlock{
		blockStart: 1,
		blockSize:  textV2DefaultDocMapBlockSize,
		entries:    docEntries,
		cowBytes:   docCow,
		poolable:   true,
	}); err != nil || !cached {
		t.Fatalf("docmap put cached=%v err=%v", cached, err)
	}
	_, docH, _ := cache.lookup(docKey)
	cache.evictHandle(docH)
	if cache.normEntryPoolEntries != docCap || cache.normPoolCOWBytes != docCow || cache.liveCharge != 0 {
		t.Fatalf("poolable docmap entry did not recycle cleanly: entries=%d/%d poolCow=%d/%d live=%d", cache.normEntryPoolEntries, docCap, cache.normPoolCOWBytes, docCow, cache.liveCharge)
	}
	cache.clearNormEntryPool()
	if cache.normPoolCOWBytes != 0 || cache.normPoolRetainedBytes != 0 || cache.normEntryPoolEntries != 0 {
		t.Fatalf("clearNormEntryPool after docmap left charges: entries=%d poolCow=%d poolRetained=%d", cache.normEntryPoolEntries, cache.normPoolCOWBytes, cache.normPoolRetainedBytes)
	}

	docUnpooled, docUnpooledCow := allocAdmitted(int(textV2DefaultDocMapBlockSize))
	docKey2 := textV2RewriteBlockKey{kind: textV2RewriteBlockKindDocMap, blockStart: 129}
	if cached, err := cache.put(docKey2, textV2RewriteDecodedBlock{
		blockStart: 129,
		blockSize:  textV2DefaultDocMapBlockSize,
		entries:    docUnpooled,
		cowBytes:   docUnpooledCow,
		poolable:   false,
	}); err != nil || !cached {
		t.Fatalf("unpooled docmap put cached=%v err=%v", cached, err)
	}
	_, docH2, _ := cache.lookup(docKey2)
	cache.evictHandle(docH2)
	if cache.normEntryPoolEntries != 0 || cache.normPoolCOWBytes != 0 || cache.liveCharge != 0 {
		t.Fatalf("non-poolable docmap entry entered pool: entries=%d poolCow=%d live=%d", cache.normEntryPoolEntries, cache.normPoolCOWBytes, cache.liveCharge)
	}

	// Slot cap must never exceed textV2RewriteNormPoolSlots (16).
	for i := 0; i < textV2RewriteNormPoolSlots+8; i++ {
		s, c := allocAdmitted(int(textV2DefaultNormBlockSize))
		cache.recycleNormEntries(s, c)
	}
	if cache.normEntryPoolLen != textV2RewriteNormPoolSlots {
		t.Fatalf("pool len=%d want %d", cache.normEntryPoolLen, textV2RewriteNormPoolSlots)
	}
	if cache.normEntryPoolEntries != textV2RewriteNormPoolSlots*int(textV2DefaultNormBlockSize) {
		t.Fatalf("pooled entries=%d want %d", cache.normEntryPoolEntries, textV2RewriteNormPoolSlots*int(textV2DefaultNormBlockSize))
	}
	wantSlotCapCow := uint64(textV2RewriteNormPoolSlots) * oneCowWant
	if cache.normPoolCOWBytes != wantSlotCapCow {
		t.Fatalf("normPoolCOWBytes=%d want %d", cache.normPoolCOWBytes, wantSlotCapCow)
	}
	cache.clearNormEntryPool()

	// Total pooled entries must never exceed textV2RewriteNormPoolMaxTotalEntries (65536).
	const maxBlk = textV2RewriteNormPoolMaxEntryCount
	maxBlkCow := memtable.COWAllocationCharge(uint64(maxBlk) * uint64(unsafe.Sizeof(textV2RewriteValidityEntry{})))
	for i := 0; i < textV2RewriteNormPoolSlots+2; i++ {
		s, c := allocAdmitted(maxBlk)
		cache.recycleNormEntries(s, c)
	}
	if cache.normEntryPoolEntries != textV2RewriteNormPoolMaxTotalEntries {
		t.Fatalf("pooled entries=%d want cap %d", cache.normEntryPoolEntries, textV2RewriteNormPoolMaxTotalEntries)
	}
	wantTotalCow := uint64(textV2RewriteNormPoolMaxTotalEntries/maxBlk) * maxBlkCow
	if cache.normPoolCOWBytes != wantTotalCow {
		t.Fatalf("normPoolCOWBytes=%d want %d", cache.normPoolCOWBytes, wantTotalCow)
	}
	cache.clearNormEntryPool()

	// Pool must respect effectiveMaxBytes() and drop+refund slices that would exceed maxBytes.
	prevMax := cache.maxBytes
	cache.maxBytes = cache.indexBytes() + textV2RewriteValidityEntriesBytes(make([]textV2RewriteValidityEntry, textV2DefaultNormBlockSize))
	p1, pc1 := allocAdmitted(int(textV2DefaultNormBlockSize))
	p2, pc2 := allocAdmitted(int(textV2DefaultNormBlockSize))
	cache.recycleNormEntries(p1, pc1)
	cache.recycleNormEntries(p2, pc2)
	if cache.normEntryPoolEntries != int(textV2DefaultNormBlockSize) || cache.normPoolCOWBytes != pc1 || cache.liveCharge != 0 {
		t.Fatalf("maxBytes cap not enforced on pool: entries=%d poolCow=%d live=%d", cache.normEntryPoolEntries, cache.normPoolCOWBytes, cache.liveCharge)
	}
	cache.maxBytes = prevMax
	cache.clearNormEntryPool()

	// Self-replacement via putWithAdmit must not pool the live slice.
	entries := make([]textV2RewriteValidityEntry, textV2DefaultNormBlockSize)
	cowBytes, err := cache.reserveDecoded(len(entries))
	if err != nil {
		t.Fatalf("reserveDecoded: %v", err)
	}
	key := textV2RewriteBlockKey{kind: textV2RewriteBlockKindNorm, blockStart: 1}
	decoded := textV2RewriteDecodedBlock{
		blockStart: 1,
		blockSize:  textV2DefaultNormBlockSize,
		fieldCount: 1,
		entries:    entries,
		cowBytes:   cowBytes,
		poolable:   true,
	}
	if cached, err := cache.put(key, decoded); err != nil || !cached {
		t.Fatalf("initial put cached=%v err=%v", cached, err)
	}
	cowBytes2, err := cache.reserveDecoded(len(entries))
	if err != nil {
		t.Fatalf("reserveDecoded2: %v", err)
	}
	decoded.cowBytes = cowBytes2
	if cached, err := cache.putWithAdmit(key, decoded, 0, false); err != nil || !cached {
		t.Fatalf("self replace cached=%v err=%v", cached, err)
	}
	if cache.normEntryPoolEntries != 0 || cache.normPoolCOWBytes != 0 {
		t.Fatalf("self replacement pooled live slice: entries=%d poolCow=%d", cache.normEntryPoolEntries, cache.normPoolCOWBytes)
	}

	cache.close()
	if cache.normEntryPoolLen != 0 || cache.normEntryPoolEntries != 0 || cache.normPoolCOWBytes != 0 || cache.normPoolRetainedBytes != 0 {
		t.Fatalf("after close pool not cleared: len=%d entries=%d cow=%d retained=%d", cache.normEntryPoolLen, cache.normEntryPoolEntries, cache.normPoolCOWBytes, cache.normPoolRetainedBytes)
	}
}

func TestW20RewriteNormPoolReclaimOneRestoresSeparateLease(t *testing.T) {
	baseCharge := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(textV2RewriteBlockCache{})))
	oneCow := memtable.COWAllocationCharge(uint64(textV2DefaultNormBlockSize) * uint64(unsafe.Sizeof(textV2RewriteValidityEntry{})))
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

	cacheLease, err := budget.AcquireExternal(baseCharge)
	if err != nil {
		t.Fatalf("AcquireExternal(cache): %v", err)
	}
	cache := &textV2RewriteBlockCache{
		maxBytes:     textV2RewriteBlockCacheDefaultMaxBytes,
		cowLease:     cacheLease,
		baseCharge:   baseCharge,
		peakCowBytes: baseCharge,
	}
	defer cache.close()
	if err := cache.resizeCOWLease(); err != nil {
		t.Fatalf("resizeCOWLease: %v", err)
	}

	otherLease, err := budget.AcquireExternal(otherBase)
	if err != nil {
		t.Fatalf("AcquireExternal(other): %v", err)
	}
	defer otherLease.Close()

	cow, err := cache.reserveDecoded(int(textV2DefaultNormBlockSize))
	if err != nil {
		t.Fatalf("reserveDecoded: %v", err)
	}
	cache.recycleNormEntries(make([]textV2RewriteValidityEntry, 0, textV2DefaultNormBlockSize), cow)
	if cache.normEntryPoolLen != 1 || cache.normPoolCOWBytes != cow {
		t.Fatalf("expected 1 pooled slice charging %d, got len=%d poolCow=%d", cow, cache.normEntryPoolLen, cache.normPoolCOWBytes)
	}

	// Fill all remaining shared COW budget headroom on the separate lease.
	spare := limit - budget.Stats().TotalBytes
	filledTarget := otherBase + spare
	if err := otherLease.Resize(filledTarget); err != nil {
		t.Fatalf("otherLease.Resize(fill=%d total=%d limit=%d): %v", filledTarget, budget.Stats().TotalBytes, limit, err)
	}
	if err := otherLease.Resize(filledTarget + oneCow); err != memtable.ErrCOWCapacity {
		t.Fatalf("expected ErrCOWCapacity while sole slice is pooled, got %v", err)
	}
	if !cache.reclaimOne() {
		t.Fatal("expected reclaimOne to drop the sole pooled slice")
	}
	if err := otherLease.Resize(filledTarget + oneCow); err != nil {
		t.Fatalf("separate lease could not grow immediately after reclaimOne dropped sole pooled slice: %v", err)
	}
}

func TestW20RewriteNormPoolZeroAllocBorrowRecycle(t *testing.T) {
	cache, budget := w20RewriteNormNewCOWCache(t, textV2RewriteBlockCacheDefaultMaxBytes)
	defer func() {
		cache.close()
		budget.Close()
	}()

	const n = int(textV2DefaultNormBlockSize)
	cow, err := cache.reserveDecoded(n)
	if err != nil {
		t.Fatalf("reserveDecoded(%d): %v", n, err)
	}
	s := make([]textV2RewriteValidityEntry, 0, n)
	var ok bool

	// No warmup needed: the fixed inline pool array lives inside cache baseCharge.
	allocs := testing.AllocsPerRun(100, func() {
		cache.recycleNormEntries(s, cow)
		s, cow, ok = cache.borrowNormEntries(n)
		if !ok || cap(s) != n {
			t.Fatalf("borrowNormEntries failed: ok=%v cap=%d", ok, cap(s))
		}
	})
	if allocs != 0 {
		t.Fatalf("steady-state recycle/borrow allocated %.2f allocs/op, want 0", allocs)
	}
	cache.recycleNormEntries(s, cow)
	if !cache.reclaimOne() {
		t.Fatal("expected reclaimOne to drop pooled slice")
	}
	if cache.normEntryPoolLen != 0 || cache.normEntryPoolEntries != 0 || cache.normPoolCOWBytes != 0 {
		t.Fatalf("after reclaimOne pool not cleared: len=%d entries=%d cow=%d", cache.normEntryPoolLen, cache.normEntryPoolEntries, cache.normPoolCOWBytes)
	}
}

func TestW20RewriteNormConcurrentCachesRace(t *testing.T) {
	d, _ := w20RewriteNormOpenFixture(t, 6, 2)
	defer func() { _ = d.Close() }()

	w20RewriteNormWithSnapshot(t, d, func(snap *backenddb.Snapshot, catalog *collectionCatalog, searchCtx *textV2SearchContext) {
		// Use a 3-block cap (2 live + 1 pooled) so explicit evictions keep the
		// evicted slice in each worker's pool within maxBytes for immediate reuse.
		capBytes := textV2RewriteTestCacheCapForBlocks(3, int(textV2DefaultNormBlockSize), 0)
		var wg sync.WaitGroup
		for g := 0; g < 6; g++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				cache, err := newTextV2RewriteBlockCacheForCatalog(catalog)
				if err != nil {
					t.Errorf("g=%d newTextV2RewriteBlockCacheForCatalog: %v", id, err)
					return
				}
				cache.maxBytes = capBytes
				defer cache.close()

				var prevEvictedPtr *textV2RewriteValidityEntry
				var reuses int
				for i := 0; i < 64; i++ {
					if cache.count >= 2 {
						tailKey := cache.nodes[cache.tail-1].key
						tailPtr := w20RewriteNormSlicePtr(cache.nodes[cache.tail-1].entries)
						cache.evictTail()
						if tailKey.kind == textV2RewriteBlockKindNorm {
							prevEvictedPtr = tailPtr
						}
					}
					blockIdx := (id + i) % 6
					ord := uint64(blockIdx*int(textV2DefaultNormBlockSize) + 1)
					entry, ok, err := cache.normEntry(snap, catalog, searchCtx, ord)
					if err != nil || !ok || entry.Ordinal != ord {
						t.Errorf("g=%d i=%d normEntry(%d) ok=%v entry=%+v err=%v", id, i, ord, ok, entry, err)
						return
					}
					if prevEvictedPtr != nil {
						if _, h, found := cache.lookup(textV2RewriteBlockKey{
							kind:       textV2RewriteBlockKindNorm,
							blockStart: textV2OrdinalBlockStart(ord, textV2DefaultNormBlockSize),
						}); found && w20RewriteNormSlicePtr(cache.nodes[h-1].entries) == prevEvictedPtr {
							reuses++
						}
						prevEvictedPtr = nil
					}
				}
				if cache.evictions == 0 || reuses == 0 {
					t.Errorf("g=%d expected evictions and pool reuses, got evictions=%d reuses=%d misses=%d", id, cache.evictions, reuses, cache.misses)
				}
			}(g)
		}
		wg.Wait()
	})
}

func BenchmarkW20DecodeTextV2RewriteNormBlock(b *testing.B) {
	const (
		blockGroups = 8
		docsPerBlk  = int(textV2DefaultNormBlockSize)
	)
	d, _ := w20RewriteNormOpenFixture(b, blockGroups, 2)
	defer func() { _ = d.Close() }()

	b.Run("admitted_evict_churn_128", func(b *testing.B) {
		w20RewriteNormWithSnapshot(b, d, func(snap *backenddb.Snapshot, catalog *collectionCatalog, searchCtx *textV2SearchContext) {
			capBytes := textV2RewriteTestCacheCapForBlocks(4, docsPerBlk, 0)
			restore := setTextV2RewriteBlockCacheTestHook(capBytes, nil)
			cache, err := newTextV2RewriteBlockCacheForCatalog(catalog)
			restore()
			if err != nil {
				b.Fatalf("newTextV2RewriteBlockCacheForCatalog: %v", err)
			}
			defer cache.close()

			// Pre-warm 3 blocks in a 4-block cache; each iteration evicts 1 tail
			// block (returning its exact-128 slice to the pool) and loads a fresh
			// block through the admitted cache.normEntry path so TinyLFU always
			// admits res.admit==true and hits decodeTextV2RewriteNormBlockWithAdmit.
			for i := 0; i < 3; i++ {
				ord := uint64(i*docsPerBlk + 1)
				if _, ok, err := cache.normEntry(snap, catalog, searchCtx, ord); err != nil || !ok {
					b.Fatalf("warmup normEntry(%d) ok=%v err=%v", ord, ok, err)
				}
			}
			evictionsBefore := cache.evictions
			bypassesBefore := cache.bypasses
			missesBefore := cache.misses
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if cache.count >= 4 {
					cache.evictTail()
				}
				ord := uint64(((i+3)%blockGroups)*docsPerBlk + 1)
				if _, ok, err := cache.normEntry(snap, catalog, searchCtx, ord); err != nil || !ok {
					b.Fatalf("normEntry(%d) ok=%v err=%v", ord, ok, err)
				}
			}
			b.StopTimer()
			if misses := cache.misses - missesBefore; misses != uint64(b.N) {
				b.Fatalf("misses=%d want %d", misses, b.N)
			}
			b.ReportMetric(float64(cache.evictions-evictionsBefore)/float64(b.N), "evictions/op")
			b.ReportMetric(float64(cache.bypasses-bypassesBefore)/float64(b.N), "bypasses/op")
		})
	})

	b.Run("admitted_norm_block_at_128", func(b *testing.B) {
		w20RewriteNormWithSnapshot(b, d, func(snap *backenddb.Snapshot, catalog *collectionCatalog, searchCtx *textV2SearchContext) {
			capBytes := textV2RewriteTestCacheCapForBlocks(4, docsPerBlk, 0)
			restore := setTextV2RewriteBlockCacheTestHook(capBytes, nil)
			cache, err := newTextV2RewriteBlockCacheForCatalog(catalog)
			restore()
			if err != nil {
				b.Fatalf("newTextV2RewriteBlockCacheForCatalog: %v", err)
			}
			defer cache.close()

			for i := 0; i < 3; i++ {
				blockStart := uint64(i*docsPerBlk + 1)
				if _, _, cached, err := cache.normBlockAt(snap, catalog, searchCtx, blockStart); err != nil || !cached {
					b.Fatalf("warmup normBlockAt(%d) cached=%v err=%v", blockStart, cached, err)
				}
			}
			evictionsBefore := cache.evictions
			bypassesBefore := cache.bypasses
			missesBefore := cache.misses
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if cache.count >= 4 {
					cache.evictTail()
				}
				blockStart := uint64(((i+3)%blockGroups)*docsPerBlk + 1)
				if _, _, cached, err := cache.normBlockAt(snap, catalog, searchCtx, blockStart); err != nil || !cached {
					b.Fatalf("normBlockAt(%d) cached=%v err=%v", blockStart, cached, err)
				}
			}
			b.StopTimer()
			if misses := cache.misses - missesBefore; misses != uint64(b.N) {
				b.Fatalf("misses=%d want %d", misses, b.N)
			}
			b.ReportMetric(float64(cache.evictions-evictionsBefore)/float64(b.N), "evictions/op")
			b.ReportMetric(float64(cache.bypasses-bypassesBefore)/float64(b.N), "bypasses/op")
		})
	})

	b.Run("unadmitted_decode_128", func(b *testing.B) {
		raw := w20RewriteNormBuildRawBlock(1, 2, docsPerBlk)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			decoded, err := decodeTextV2RewriteNormBlock(raw)
			if err != nil || len(decoded.entries) != docsPerBlk {
				b.Fatalf("decode err=%v len=%d", err, len(decoded.entries))
			}
		}
	})
}
