package collections

import (
	"bytes"
	"fmt"
	"strings"
	"testing"
	"unsafe"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/memtable"
)

func w21RewriteDocMapBuildRawBlock(blockStart uint64, entryCount int) []byte {
	blockSize := textV2DefaultDocMapBlockSize
	if uint32(entryCount) > blockSize {
		blockSize = uint32(entryCount)
	}
	entries := make([]textV2DocMapEntry, entryCount)
	for i := 0; i < entryCount; i++ {
		entries[i] = textV2DocMapEntry{
			Ordinal:    blockStart + uint64(i),
			Generation: 1,
			DocumentID: []byte(fmt.Sprintf("d%05d", blockStart+uint64(i)-1)),
		}
	}
	return encodeTextV2DocMapBlockValue(textV2DocMapBlockValue{
		BlockStart: blockStart,
		BlockSize:  blockSize,
		Entries:    entries,
	})
}

func TestW21RewriteDocMapPoolZeroAllocChurn(t *testing.T) {
	cache, budget := w20RewriteNormNewCOWCache(t, textV2RewriteBlockCacheDefaultMaxBytes)
	defer func() {
		cache.close()
		if s := budget.Stats(); s.ReservedBytes != 0 || s.ExternalLeases != 0 {
			t.Fatalf("post-close budget=%+v want 0 reserved / 0 leases", s)
		}
		budget.Close()
	}()

	const n = int(textV2DefaultDocMapBlockSize)
	raw := w21RewriteDocMapBuildRawBlock(1, n)
	key := textV2RewriteBlockKey{kind: textV2RewriteBlockKindDocMap, blockStart: 1}

	// Warm one decoded docmap block into cache and evict it to seed the pool.
	decoded, err := decodeTextV2RewriteDocMapBlockWithAdmitPool(raw, cache.reserveDecoded, cache.releaseDecoded, cache)
	if err != nil {
		t.Fatalf("warmup decode: %v", err)
	}
	if !decoded.poolable {
		t.Fatal("expected decoded docmap block to be poolable")
	}
	seedPtr := w20RewriteNormSlicePtr(decoded.entries)
	if cached, err := cache.put(key, decoded); err != nil || !cached {
		t.Fatalf("warmup put cached=%v err=%v", cached, err)
	}
	_, h, ok := cache.lookup(key)
	if !ok {
		t.Fatal("warmup lookup missing")
	}
	cache.evictHandle(h)
	if cache.normEntryPoolLen != 1 || cache.normEntryPoolEntries != cap(decoded.entries) || cache.liveCharge != 0 {
		t.Fatalf("post-warmup evict pool mismatch: len=%d entries=%d live=%d", cache.normEntryPoolLen, cache.normEntryPoolEntries, cache.liveCharge)
	}

	allocs := testing.AllocsPerRun(100, func() {
		d, err := decodeTextV2RewriteDocMapBlockWithAdmitPool(raw, cache.reserveDecoded, cache.releaseDecoded, cache)
		if err != nil {
			t.Fatalf("decode: %v", err)
		}
		if w20RewriteNormSlicePtr(d.entries) != seedPtr {
			t.Fatalf("docmap decode did not reuse pooled slice: got=%p want=%p", w20RewriteNormSlicePtr(d.entries), seedPtr)
		}
		cached, err := cache.put(key, d)
		if err != nil || !cached {
			t.Fatalf("put cached=%v err=%v", cached, err)
		}
		_, h, ok := cache.lookup(key)
		if !ok {
			t.Fatal("lookup missing")
		}
		cache.evictHandle(h)
	})
	if allocs != 0 {
		t.Fatalf("steady-state docmap admit/evict churn allocated %.2f allocs/op, want 0", allocs)
	}
	if cache.liveCharge != 0 || cache.normEntryPoolLen != 1 || cache.normPoolCOWBytes != decoded.cowBytes {
		t.Fatalf("post-churn accounting mismatch: live=%d len=%d poolCow=%d want 0/1/%d", cache.liveCharge, cache.normEntryPoolLen, cache.normPoolCOWBytes, decoded.cowBytes)
	}
}

func TestW21RewriteNearSizeBorrowAndCOWSafety(t *testing.T) {
	t.Run("exact_preferred_and_best_fit_within_1_5x", func(t *testing.T) {
		cache, budget := w20RewriteNormNewCOWCache(t, textV2RewriteBlockCacheDefaultMaxBytes)
		defer func() {
			cache.close()
			budget.Close()
		}()

		allocAndRecycle := func(n int) (*textV2RewriteValidityEntry, int, uint64) {
			t.Helper()
			s := make([]textV2RewriteValidityEntry, 0, n)
			actualCap := cap(s)
			cow, err := cache.reserveDecoded(actualCap)
			if err != nil {
				t.Fatalf("reserveDecoded(%d): %v", actualCap, err)
			}
			ptr := w20RewriteNormSlicePtr(s)
			cache.recycleNormEntries(s, cow)
			return ptr, actualCap, cow
		}

		// Seed near-fit slices plus an exact-fit slice: exact must win regardless of LIFO order.
		_, _, _ = allocAndRecycle(150)
		exactPtr, exactCap, exactCow := allocAndRecycle(128)
		_, _, _ = allocAndRecycle(140)
		_, _, _ = allocAndRecycle(190)

		got, gotCow, ok := cache.borrowNormEntries(128)
		if !ok || w20RewriteNormSlicePtr(got) != exactPtr || cap(got) != exactCap || gotCow != exactCow {
			t.Fatalf("expected exact 128 slice: ok=%v ptr=%p/%p cap=%d/%d cow=%d/%d", ok, w20RewriteNormSlicePtr(got), exactPtr, cap(got), exactCap, gotCow, exactCow)
		}
		cache.releaseDecoded(gotCow)

		// Without exact match, smallest cap in [entryCount, entryCount+entryCount/2] must win.
		got, gotCow, ok = cache.borrowNormEntries(128)
		if !ok || cap(got) != 140 {
			t.Fatalf("expected best-fit cap=140 slice: ok=%v cap=%d", ok, cap(got))
		}
		if cache.liveCharge != gotCow {
			t.Fatalf("liveCharge=%d want %d", cache.liveCharge, gotCow)
		}
		wantCow140 := textV2RewriteValidityEntriesCOWCharge(cap(got))
		if gotCow != wantCow140 {
			t.Fatalf("gotCow=%d want %d", gotCow, wantCow140)
		}
		cache.releaseDecoded(gotCow)
		cache.clearNormEntryPool()

		// Boundary check for 1.5x cap: for entryCount=128, maxCap=192.
		// Pick slices with exact cap==193 (or >=193) rejected and exact cap==192 accepted.
		s193 := make([]textV2RewriteValidityEntry, 0, 193)
		c193, err := cache.reserveDecoded(cap(s193))
		if err != nil {
			t.Fatalf("reserveDecoded(%d): %v", cap(s193), err)
		}
		cache.recycleNormEntries(s193, c193)
		if _, _, ok := cache.borrowNormEntries(128); ok {
			t.Fatalf("borrowNormEntries(128) unexpectedly returned cap=%d slice (>192)", cap(s193))
		}
		s192 := make([]textV2RewriteValidityEntry, 0, 192)
		if cap(s192) != 192 {
			t.Fatalf("expected Go slice cap=192 for make(...,0,192), got %d", cap(s192))
		}
		c192, err := cache.reserveDecoded(cap(s192))
		if err != nil {
			t.Fatalf("reserveDecoded(192): %v", err)
		}
		ptr192 := w20RewriteNormSlicePtr(s192)
		cache.recycleNormEntries(s192, c192)
		got, gotCow, ok = cache.borrowNormEntries(128)
		if !ok || w20RewriteNormSlicePtr(got) != ptr192 || cap(got) != 192 || gotCow != c192 {
			t.Fatalf("borrowNormEntries(128) boundary cap=192 failed: ok=%v cap=%d cow=%d/%d", ok, cap(got), gotCow, c192)
		}
		cache.releaseDecoded(gotCow)
	})

	t.Run("max_bytes_fit_checked_against_actual_cap", func(t *testing.T) {
		cache, budget := w20RewriteNormNewCOWCache(t, textV2RewriteBlockCacheDefaultMaxBytes)
		defer func() {
			cache.close()
			budget.Close()
		}()

		const elemBytes = int(unsafe.Sizeof(textV2RewriteValidityEntry{}))
		// Put a 180-entry slice in the pool while maxBytes is large.
		s180 := make([]textV2RewriteValidityEntry, 0, 180)
		c180, err := cache.reserveDecoded(cap(s180))
		if err != nil {
			t.Fatalf("reserveDecoded(%d): %v", cap(s180), err)
		}
		cache.recycleNormEntries(s180, c180)

		// Lower maxBytes so entryCount=128 would fit, but cap(s180) does NOT fit.
		cache.maxBytes = textV2RewriteBlockCacheMinIndexBytes() + 128*elemBytes
		if _, _, ok := cache.borrowNormEntries(128); ok {
			t.Fatalf("borrowNormEntries(128) returned oversized cap=%d slice exceeding maxBytes=%d", cap(s180), cache.maxBytes)
		}
		if cache.normEntryPoolLen != 1 || cache.normPoolCOWBytes != c180 || cache.liveCharge != 0 {
			t.Fatalf("rejected borrow corrupted pool accounting: len=%d poolCow=%d live=%d", cache.normEntryPoolLen, cache.normPoolCOWBytes, cache.liveCharge)
		}
		// Restore maxBytes and verify the slice can still be borrowed cleanly.
		cache.maxBytes = textV2RewriteBlockCacheDefaultMaxBytes
		got, gotCow, ok := cache.borrowNormEntries(128)
		if !ok || cap(got) != cap(s180) || gotCow != c180 {
			t.Fatalf("expected restored maxBytes borrow to succeed: ok=%v cap=%d/%d cow=%d/%d", ok, cap(got), cap(s180), gotCow, c180)
		}
		cache.releaseDecoded(gotCow)
	})

	t.Run("go_rounded_cap_reconciles_cow_and_recycles", func(t *testing.T) {
		// Find a real n in [1, textV2RewriteNormPoolMaxEntryCount] where Go rounds
		// cap(make([]T,0,n)) across a COWAllocationCharge boundary.
		foundN := 0
		foundCap := 0
		for n := 1; n <= textV2RewriteNormPoolMaxEntryCount; n++ {
			c := cap(make([]textV2RewriteValidityEntry, 0, n))
			if c > n && textV2RewriteValidityEntriesCOWCharge(c) > textV2RewriteValidityEntriesCOWCharge(n) {
				foundN = n
				foundCap = c
				break
			}
		}
		if foundN == 0 {
			t.Skipf("no Go slice-cap rounding crosses a COWAllocationCharge boundary in [1,%d]", textV2RewriteNormPoolMaxEntryCount)
		}

		cache, budget := w20RewriteNormNewCOWCache(t, textV2RewriteBlockCacheDefaultMaxBytes)
		defer func() {
			cache.close()
			if s := budget.Stats(); s.ReservedBytes != 0 || s.ExternalLeases != 0 {
				t.Fatalf("post-close budget=%+v want 0 reserved / 0 leases", s)
			}
			budget.Close()
		}()

		raw := w21RewriteDocMapBuildRawBlock(1, foundN)
		d1, err := decodeTextV2RewriteDocMapBlockWithAdmitPool(raw, cache.reserveDecoded, cache.releaseDecoded, cache)
		if err != nil {
			t.Fatalf("decode1(n=%d cap=%d): %v", foundN, foundCap, err)
		}
		wantCow := textV2RewriteValidityEntriesCOWCharge(cap(d1.entries))
		if d1.cowBytes != wantCow || cache.liveCharge != wantCow {
			t.Fatalf("reconciled COW mismatch for n=%d cap=%d: d1.cow=%d live=%d want=%d", foundN, cap(d1.entries), d1.cowBytes, cache.liveCharge, wantCow)
		}
		ptr1 := w20RewriteNormSlicePtr(d1.entries)
		cache.recycleNormEntries(d1.entries, d1.cowBytes)

		d2, err := decodeTextV2RewriteDocMapBlockWithAdmitPool(raw, cache.reserveDecoded, cache.releaseDecoded, cache)
		if err != nil {
			t.Fatalf("decode2(n=%d): %v", foundN, err)
		}
		if w20RewriteNormSlicePtr(d2.entries) != ptr1 || d2.cowBytes != wantCow {
			t.Fatalf("rounded-cap slice dropped instead of reused: ptr=%p/%p cow=%d/%d", w20RewriteNormSlicePtr(d2.entries), ptr1, d2.cowBytes, wantCow)
		}
		cache.releaseDecoded(d2.cowBytes)
	})

	t.Run("cow_mismatch_drops_cleanly", func(t *testing.T) {
		cache, budget := w20RewriteNormNewCOWCache(t, textV2RewriteBlockCacheDefaultMaxBytes)
		defer func() {
			cache.close()
			budget.Close()
		}()

		s := make([]textV2RewriteValidityEntry, 0, 128)
		badCow, err := cache.reserveDecoded(64) // intentionally under-charged
		if err != nil {
			t.Fatalf("reserveDecoded(64): %v", err)
		}
		cache.recycleNormEntries(s, badCow)
		if _, _, ok := cache.borrowNormEntries(128); ok {
			t.Fatal("borrowNormEntries unexpectedly returned slice with mismatched cowBytes")
		}
		if cache.normEntryPoolLen != 0 || cache.normPoolCOWBytes != 0 || cache.liveCharge != 0 {
			t.Fatalf("mismatch drop left stale charges: len=%d poolCow=%d live=%d", cache.normEntryPoolLen, cache.normPoolCOWBytes, cache.liveCharge)
		}
	})
}

func TestW21RewriteDocMapErrorEvictReplaceCloseRecycle(t *testing.T) {
	t.Run("evict_and_cross_kind_reuse", func(t *testing.T) {
		d, _ := w20RewriteNormOpenFixture(t, 2, 2)
		defer func() { _ = d.Close() }()
		w20RewriteNormWithSnapshot(t, d, func(snap *backenddb.Snapshot, catalog *collectionCatalog, searchCtx *textV2SearchContext) {
			cache, err := newTextV2RewriteBlockCacheForCatalog(catalog)
			if err != nil {
				t.Fatalf("newTextV2RewriteBlockCacheForCatalog: %v", err)
			}
			defer cache.close()

			doc1, _, cached1, err := cache.docMapBlockAt(snap, catalog, searchCtx, 1)
			if err != nil || !cached1 {
				t.Fatalf("docMapBlockAt(1) cached=%v err=%v", cached1, err)
			}
			docPtr := w20RewriteNormSlicePtr(doc1)
			_, h1, ok := cache.lookup(textV2RewriteBlockKey{kind: textV2RewriteBlockKindDocMap, blockStart: 1})
			if !ok {
				t.Fatal("docmap block 1 missing from cache")
			}
			cache.evictHandle(h1)

			// Next docmap block reuses evicted docmap slice.
			doc2, _, cached2, err := cache.docMapBlockAt(snap, catalog, searchCtx, 129)
			if err != nil || !cached2 {
				t.Fatalf("docMapBlockAt(129) cached=%v err=%v", cached2, err)
			}
			if got := w20RewriteNormSlicePtr(doc2); got != docPtr {
				t.Fatalf("expected docmap slice reuse: got=%p want=%p", got, docPtr)
			}
			_, h2, _ := cache.lookup(textV2RewriteBlockKey{kind: textV2RewriteBlockKindDocMap, blockStart: 129})
			cache.evictHandle(h2)

			// Norm block reuses evicted docmap slice (shared pool).
			norm1, _, normCached, err := cache.normBlockAt(snap, catalog, searchCtx, 1)
			if err != nil || !normCached {
				t.Fatalf("normBlockAt(1) cached=%v err=%v", normCached, err)
			}
			if got := w20RewriteNormSlicePtr(norm1); got != docPtr {
				t.Fatalf("expected cross-kind norm reuse of docmap slice: got=%p want=%p", got, docPtr)
			}
		})
	})

	t.Run("put_with_admit_replacement_recycles_docmap", func(t *testing.T) {
		d, _ := w20RewriteNormOpenFixture(t, 2, 2)
		defer func() { _ = d.Close() }()
		w20RewriteNormWithSnapshot(t, d, func(snap *backenddb.Snapshot, catalog *collectionCatalog, searchCtx *textV2SearchContext) {
			cache, err := newTextV2RewriteBlockCacheForCatalog(catalog)
			if err != nil {
				t.Fatalf("newTextV2RewriteBlockCacheForCatalog: %v", err)
			}
			defer cache.close()

			entries1, _, cached1, err := cache.docMapBlockAt(snap, catalog, searchCtx, 1)
			if err != nil || !cached1 {
				t.Fatalf("docMapBlockAt(1) cached=%v err=%v", cached1, err)
			}
			ptr1 := w20RewriteNormSlicePtr(entries1)

			repEntries := make([]textV2RewriteValidityEntry, textV2DefaultDocMapBlockSize)
			repCow, err := cache.reserveDecoded(cap(repEntries))
			if err != nil {
				t.Fatalf("reserveDecoded: %v", err)
			}
			key1 := textV2RewriteBlockKey{kind: textV2RewriteBlockKindDocMap, blockStart: 1}
			if cached, err := cache.putWithAdmit(key1, textV2RewriteDecodedBlock{
				blockStart: 1,
				blockSize:  textV2DefaultDocMapBlockSize,
				entries:    repEntries,
				cowBytes:   repCow,
				poolable:   true,
			}, 0, false); err != nil || !cached {
				t.Fatalf("putWithAdmit replace cached=%v err=%v", cached, err)
			}

			entries2, _, cached2, err := cache.docMapBlockAt(snap, catalog, searchCtx, 129)
			if err != nil || !cached2 {
				t.Fatalf("docMapBlockAt(129) cached=%v err=%v", cached2, err)
			}
			if got := w20RewriteNormSlicePtr(entries2); got != ptr1 {
				t.Fatalf("expected replaced docmap slice to be recycled: got=%p want=%p", got, ptr1)
			}
		})
	})

	t.Run("docmap_block_at_uncached_does_not_recycle", func(t *testing.T) {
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

			entries1, cow1, cached1, err := cache.docMapBlockAt(snap, catalog, searchCtx, 1)
			if err != nil || cached1 {
				t.Fatalf("docMapBlockAt(1) cached=%v err=%v want uncached", cached1, err)
			}
			defer cache.releaseDecoded(cow1)
			entries1[0].Ordinal = 888888

			entries2, cow2, cached2, err := cache.docMapBlockAt(snap, catalog, searchCtx, 129)
			if err != nil || cached2 {
				t.Fatalf("docMapBlockAt(129) cached=%v err=%v want uncached", cached2, err)
			}
			defer cache.releaseDecoded(cow2)

			if w20RewriteNormSlicePtr(entries1) == w20RewriteNormSlicePtr(entries2) {
				t.Fatal("docMapBlockAt(!cached) recycled caller-owned slice and caused aliasing")
			}
			if entries1[0].Ordinal != 888888 || entries2[0].Ordinal != 129 {
				t.Fatalf("unexpected aliasing entries1[0]=%d entries2[0]=%d", entries1[0].Ordinal, entries2[0].Ordinal)
			}
		})
	})

	t.Run("docmap_mismatch_and_decode_error_recycle", func(t *testing.T) {
		d, _ := w20RewriteNormOpenFixture(t, 2, 2)
		defer func() { _ = d.Close() }()

		var docMapRoot string
		w20RewriteNormWithSnapshot(t, d, func(_ *backenddb.Snapshot, _ *collectionCatalog, searchCtx *textV2SearchContext) {
			docMapRoot = searchCtx.docMapRootName
		})

		// Key/value mismatch via docMapEntry: valid block claiming blockStart=999 under key 1.
		wrongStart := w21RewriteDocMapBuildRawBlock(999, int(textV2DefaultDocMapBlockSize))
		corruptTextRootValue(t, d, "docs", docMapRoot, encodeTextV2BlockKey(1), wrongStart)

		w20RewriteNormWithSnapshot(t, d, func(snap *backenddb.Snapshot, catalog *collectionCatalog, searchCtx *textV2SearchContext) {
			cache, err := newTextV2RewriteBlockCacheForCatalog(catalog)
			if err != nil {
				t.Fatalf("newTextV2RewriteBlockCacheForCatalog: %v", err)
			}
			defer cache.close()

			if _, _, err := cache.docMapEntry(snap, catalog, searchCtx, 1); err == nil || !strings.Contains(err.Error(), "key/value mismatch") {
				t.Fatalf("docMapEntry mismatch err=%v", err)
			}
			if cache.liveCharge != 0 || cache.normEntryPoolEntries != int(textV2DefaultDocMapBlockSize) {
				t.Fatalf("after docmap mismatch live=%d pooledEntries=%d want 0/%d", cache.liveCharge, cache.normEntryPoolEntries, textV2DefaultDocMapBlockSize)
			}
		})

		// Trailing bytes decode error via docMapBlockAt.
		trailing := append(bytes.Clone(w21RewriteDocMapBuildRawBlock(1, int(textV2DefaultDocMapBlockSize))), 0x7f)
		corruptTextRootValue(t, d, "docs", docMapRoot, encodeTextV2BlockKey(1), trailing)

		w20RewriteNormWithSnapshot(t, d, func(snap *backenddb.Snapshot, catalog *collectionCatalog, searchCtx *textV2SearchContext) {
			cache, err := newTextV2RewriteBlockCacheForCatalog(catalog)
			if err != nil {
				t.Fatalf("newTextV2RewriteBlockCacheForCatalog: %v", err)
			}
			defer cache.close()

			entries129, _, cached, err := cache.docMapBlockAt(snap, catalog, searchCtx, 129)
			if err != nil || !cached {
				t.Fatalf("docMapBlockAt(129) cached=%v err=%v", cached, err)
			}
			seedPtr := w20RewriteNormSlicePtr(entries129)
			_, h, _ := cache.lookup(textV2RewriteBlockKey{kind: textV2RewriteBlockKindDocMap, blockStart: 129})
			cache.evictHandle(h)

			if _, _, _, err := cache.docMapBlockAt(snap, catalog, searchCtx, 1); err == nil || !strings.Contains(err.Error(), "trailing bytes") {
				t.Fatalf("docMapBlockAt(1) trailing err=%v", err)
			}
			if cache.liveCharge != 0 {
				t.Fatalf("after docmap decode error liveCharge=%d want 0", cache.liveCharge)
			}

			entriesAgain, _, cachedAgain, err := cache.docMapBlockAt(snap, catalog, searchCtx, 129)
			if err != nil || !cachedAgain {
				t.Fatalf("docMapBlockAt(129) retry cached=%v err=%v", cachedAgain, err)
			}
			if got := w20RewriteNormSlicePtr(entriesAgain); got != seedPtr {
				t.Fatalf("docmap slice lost across decode error defer: got=%p want=%p", got, seedPtr)
			}
		})
	})

	t.Run("docmap_entry_evict_churn_and_close", func(t *testing.T) {
		d, _ := w20RewriteNormOpenFixture(t, 4, 2)
		defer func() { _ = d.Close() }()
		w20RewriteNormWithSnapshot(t, d, func(snap *backenddb.Snapshot, catalog *collectionCatalog, searchCtx *textV2SearchContext) {
			capBytes := textV2RewriteTestCacheCapForBlocks(3, int(textV2DefaultDocMapBlockSize), 4096)
			restore := setTextV2RewriteBlockCacheTestHook(capBytes, nil)
			cache, err := newTextV2RewriteBlockCacheForCatalog(catalog)
			restore()
			if err != nil {
				t.Fatalf("newTextV2RewriteBlockCacheForCatalog: %v", err)
			}
			defer cache.close()

			var prevPtr *textV2RewriteValidityEntry
			reuses := 0
			for i := 0; i < 16; i++ {
				if cache.count >= 2 {
					prevPtr = w20RewriteNormSlicePtr(cache.nodes[cache.tail-1].entries)
					cache.evictTail()
				}
				blk := uint64((i%4)*int(textV2DefaultDocMapBlockSize) + 1)
				entry, ok, err := cache.docMapEntry(snap, catalog, searchCtx, blk)
				if err != nil || !ok || entry.Ordinal != blk {
					t.Fatalf("i=%d docMapEntry(%d) ok=%v entry=%+v err=%v", i, blk, ok, entry, err)
				}
				if prevPtr != nil {
					if _, h, found := cache.lookup(textV2RewriteBlockKey{
						kind:       textV2RewriteBlockKindDocMap,
						blockStart: blk,
					}); found && w20RewriteNormSlicePtr(cache.nodes[h-1].entries) == prevPtr {
						reuses++
					}
					prevPtr = nil
				}
			}
			if reuses == 0 {
				t.Fatalf("expected docMapEntry evict churn to reuse pooled slices, got reuses=0")
			}
		})
	})

	t.Run("docmap_unadmitted_never_aliases_or_pools", func(t *testing.T) {
		raw := w21RewriteDocMapBuildRawBlock(1, int(textV2DefaultDocMapBlockSize))
		first, err := decodeTextV2RewriteDocMapBlock(raw)
		if err != nil {
			t.Fatalf("first decode: %v", err)
		}
		origOrd := first.entries[0].Ordinal
		firstPtr := w20RewriteNormSlicePtr(first.entries)
		first.entries[0].Ordinal = 999999

		cache, budget := w20RewriteNormNewCOWCache(t, textV2RewriteBlockCacheDefaultMaxBytes)
		defer func() {
			cache.close()
			budget.Close()
		}()
		pooled, err := decodeTextV2RewriteDocMapBlockWithAdmitPool(raw, cache.reserveDecoded, cache.releaseDecoded, cache)
		if err != nil {
			t.Fatalf("admitted decode: %v", err)
		}
		pooledPtr := w20RewriteNormSlicePtr(pooled.entries)
		cache.recycleNormEntries(pooled.entries, pooled.cowBytes)

		second, err := decodeTextV2RewriteDocMapBlock(raw)
		if err != nil {
			t.Fatalf("second decode: %v", err)
		}
		secondPtr := w20RewriteNormSlicePtr(second.entries)
		if secondPtr == firstPtr || secondPtr == pooledPtr {
			t.Fatalf("unadmitted docmap decode aliased backing array: first=%p pooled=%p second=%p", firstPtr, pooledPtr, secondPtr)
		}
		if second.entries[0].Ordinal != origOrd || first.entries[0].Ordinal != 999999 {
			t.Fatalf("unexpected aliasing orig=%d first=%d second=%d", origOrd, first.entries[0].Ordinal, second.entries[0].Ordinal)
		}
	})

	t.Run("docmap_cow_budget_zero_on_close", func(t *testing.T) {
		cache, budget := w20RewriteNormNewCOWCache(t, textV2RewriteBlockCacheDefaultMaxBytes)
		defer budget.Close()
		raw := w21RewriteDocMapBuildRawBlock(1, int(textV2DefaultDocMapBlockSize))
		decoded, err := decodeTextV2RewriteDocMapBlockWithAdmitPool(raw, cache.reserveDecoded, cache.releaseDecoded, cache)
		if err != nil {
			t.Fatalf("decode: %v", err)
		}
		key := textV2RewriteBlockKey{kind: textV2RewriteBlockKindDocMap, blockStart: 1}
		if cached, err := cache.put(key, decoded); err != nil || !cached {
			t.Fatalf("put cached=%v err=%v", cached, err)
		}
		_, h, _ := cache.lookup(key)
		cache.evictHandle(h)
		if cache.normEntryPoolEntries != int(textV2DefaultDocMapBlockSize) || cache.normPoolCOWBytes == 0 {
			t.Fatalf("before close expected pooled docmap slice, got entries=%d cow=%d", cache.normEntryPoolEntries, cache.normPoolCOWBytes)
		}
		cache.close()
		if cache.normEntryPoolLen != 0 || cache.normEntryPoolEntries != 0 || cache.normPoolCOWBytes != 0 || cache.normPoolRetainedBytes != 0 {
			t.Fatalf("after close pool not cleared: len=%d entries=%d cow=%d retained=%d", cache.normEntryPoolLen, cache.normEntryPoolEntries, cache.normPoolCOWBytes, cache.normPoolRetainedBytes)
		}
		if s := budget.Stats(); s.ReservedBytes != 0 || s.ExternalLeases != 0 {
			t.Fatalf("after close budget=%+v want 0", s)
		}
	})

	t.Run("cow_capacity_error_releases_without_leak", func(t *testing.T) {
		limits := memtable.DefaultCOWLimits()
		baseCharge := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(textV2RewriteBlockCache{})))
		oneCow := textV2RewriteValidityEntriesCOWCharge(int(textV2DefaultDocMapBlockSize))
		limits.MaxTotalBytes = baseCharge + oneCow - 1
		limits.MaxInFlightBytes = limits.MaxTotalBytes
		limits.MaxRetiredBytes = limits.MaxTotalBytes
		limits.MaxGenerationBytes = limits.MaxTotalBytes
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
		defer cache.close()

		raw := w21RewriteDocMapBuildRawBlock(1, int(textV2DefaultDocMapBlockSize))
		if _, err := decodeTextV2RewriteDocMapBlockWithAdmitPool(raw, cache.reserveDecoded, cache.releaseDecoded, cache); err != memtable.ErrCOWCapacity {
			t.Fatalf("expected ErrCOWCapacity, got %v", err)
		}
		if cache.liveCharge != 0 || cache.normPoolCOWBytes != 0 {
			t.Fatalf("after ErrCOWCapacity charges leaked: live=%d poolCow=%d", cache.liveCharge, cache.normPoolCOWBytes)
		}
	})
}

func BenchmarkW21RewriteDocMapAndNormPoolChurn(b *testing.B) {
	const (
		blockGroups = 9
		docsPerBlk  = int(textV2DefaultDocMapBlockSize)
		scratchCap  = 4096
	)
	d, _ := w20RewriteNormOpenFixture(b, blockGroups, 2)
	defer func() { _ = d.Close() }()

	b.Run("docmap_entry_evict_churn_128", func(b *testing.B) {
		w20RewriteNormWithSnapshot(b, d, func(snap *backenddb.Snapshot, catalog *collectionCatalog, searchCtx *textV2SearchContext) {
			capBytes := textV2RewriteTestCacheCapForBlocks(4, docsPerBlk, scratchCap)
			restore := setTextV2RewriteBlockCacheTestHook(capBytes, nil)
			cache, err := newTextV2RewriteBlockCacheForCatalog(catalog)
			restore()
			if err != nil {
				b.Fatalf("newTextV2RewriteBlockCacheForCatalog: %v", err)
			}
			defer cache.close()

			// Pre-warm 3 docmap blocks in a 4-block cache; each iteration evicts 1 tail
			// block and loads a fresh block through the admitted cache.docMapEntry path.
			for i := 0; i < 3; i++ {
				ord := uint64(i*docsPerBlk + 1)
				if _, ok, err := cache.docMapEntry(snap, catalog, searchCtx, ord); err != nil || !ok {
					b.Fatalf("warmup docMapEntry(%d) ok=%v err=%v", ord, ok, err)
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
				if _, ok, err := cache.docMapEntry(snap, catalog, searchCtx, ord); err != nil || !ok {
					b.Fatalf("docMapEntry(%d) ok=%v err=%v", ord, ok, err)
				}
			}
			b.StopTimer()
			if misses := cache.misses - missesBefore; misses != uint64(b.N) {
				b.Fatalf("misses=%d want %d (count=%d evictions=%d bypasses=%d)", misses, b.N, cache.count, cache.evictions-evictionsBefore, cache.bypasses-bypassesBefore)
			}
			if bypasses := cache.bypasses - bypassesBefore; bypasses != 0 {
				b.Fatalf("bypasses=%d want 0", bypasses)
			}
			b.ReportMetric(float64(cache.evictions-evictionsBefore)/float64(b.N), "evictions/op")
		})
	})

	b.Run("docmap_block_at_evict_churn_128", func(b *testing.B) {
		w20RewriteNormWithSnapshot(b, d, func(snap *backenddb.Snapshot, catalog *collectionCatalog, searchCtx *textV2SearchContext) {
			capBytes := textV2RewriteTestCacheCapForBlocks(4, docsPerBlk, scratchCap)
			restore := setTextV2RewriteBlockCacheTestHook(capBytes, nil)
			cache, err := newTextV2RewriteBlockCacheForCatalog(catalog)
			restore()
			if err != nil {
				b.Fatalf("newTextV2RewriteBlockCacheForCatalog: %v", err)
			}
			defer cache.close()

			for i := 0; i < 3; i++ {
				blockStart := uint64(i*docsPerBlk + 1)
				if _, _, cached, err := cache.docMapBlockAt(snap, catalog, searchCtx, blockStart); err != nil || !cached {
					b.Fatalf("warmup docMapBlockAt(%d) cached=%v err=%v", blockStart, cached, err)
				}
			}
			evictionsBefore := cache.evictions
			missesBefore := cache.misses
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if cache.count >= 4 {
					cache.evictTail()
				}
				blockStart := uint64(((i+3)%blockGroups)*docsPerBlk + 1)
				if _, _, cached, err := cache.docMapBlockAt(snap, catalog, searchCtx, blockStart); err != nil || !cached {
					b.Fatalf("docMapBlockAt(%d) cached=%v err=%v", blockStart, cached, err)
				}
			}
			b.StopTimer()
			if misses := cache.misses - missesBefore; misses != uint64(b.N) {
				b.Fatalf("misses=%d want %d", misses, b.N)
			}
			b.ReportMetric(float64(cache.evictions-evictionsBefore)/float64(b.N), "evictions/op")
		})
	})

	b.Run("mixed_docmap_and_norm_churn_128", func(b *testing.B) {
		w20RewriteNormWithSnapshot(b, d, func(snap *backenddb.Snapshot, catalog *collectionCatalog, searchCtx *textV2SearchContext) {
			capBytes := textV2RewriteTestCacheCapForBlocks(4, docsPerBlk, scratchCap)
			restore := setTextV2RewriteBlockCacheTestHook(capBytes, nil)
			cache, err := newTextV2RewriteBlockCacheForCatalog(catalog)
			restore()
			if err != nil {
				b.Fatalf("newTextV2RewriteBlockCacheForCatalog: %v", err)
			}
			defer cache.close()

			for i := 0; i < 3; i++ {
				ord := uint64(i*docsPerBlk + 1)
				if i%2 == 0 {
					if _, ok, err := cache.docMapEntry(snap, catalog, searchCtx, ord); err != nil || !ok {
						b.Fatalf("warmup docMapEntry(%d) ok=%v err=%v", ord, ok, err)
					}
				} else {
					if _, ok, err := cache.normEntry(snap, catalog, searchCtx, ord); err != nil || !ok {
						b.Fatalf("warmup normEntry(%d) ok=%v err=%v", ord, ok, err)
					}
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
				if i%2 == 0 {
					if _, ok, err := cache.docMapEntry(snap, catalog, searchCtx, ord); err != nil || !ok {
						b.Fatalf("docMapEntry(%d) ok=%v err=%v", ord, ok, err)
					}
				} else {
					if _, ok, err := cache.normEntry(snap, catalog, searchCtx, ord); err != nil || !ok {
						b.Fatalf("normEntry(%d) ok=%v err=%v", ord, ok, err)
					}
				}
			}
			b.StopTimer()
			if misses := cache.misses - missesBefore; misses != uint64(b.N) {
				b.Fatalf("misses=%d want %d (bypasses=%d)", misses, b.N, cache.bypasses-bypassesBefore)
			}
			if bypasses := cache.bypasses - bypassesBefore; bypasses != 0 {
				b.Fatalf("bypasses=%d want 0", bypasses)
			}
			b.ReportMetric(float64(cache.evictions-evictionsBefore)/float64(b.N), "evictions/op")
		})
	})

	b.Run("mixed_size_norm_decode_churn", func(b *testing.B) {
		// Cycle through 20 distinct sizes in [96, 134] (> 16 pool slots, within 1.5x of 96)
		// to measure near-size freelist reuse when exact-size slots miss the fixed 16-slot pool.
		const numSizes = 20
		raws := make([][]byte, numSizes)
		for i := 0; i < numSizes; i++ {
			raws[i] = w20RewriteNormBuildRawBlock(1, 2, 96+2*i)
		}
		cache, budget := w20RewriteNormNewCOWCache(b, textV2RewriteBlockCacheDefaultMaxBytes)
		defer func() {
			cache.close()
			budget.Close()
		}()
		key := textV2RewriteBlockKey{kind: textV2RewriteBlockKindNorm, blockStart: 1}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			raw := raws[i%numSizes]
			decoded, err := decodeTextV2RewriteNormBlockWithAdmitPool(raw, cache.reserveDecoded, cache.releaseDecoded, cache)
			if err != nil {
				b.Fatalf("decode(%d): %v", i, err)
			}
			if cached, err := cache.put(key, decoded); err != nil || !cached {
				b.Fatalf("put cached=%v err=%v", cached, err)
			}
			_, h, ok := cache.lookup(key)
			if !ok {
				b.Fatal("lookup missing")
			}
			cache.evictHandle(h)
		}
	})

	b.Run("mixed_size_norm_decode_churn_tail", func(b *testing.B) {
		// Descending 20 distinct sizes in [96, 134]: the 16 larger slices populate
		// the pool and the 4 smaller tail sizes reuse best-fit near-size entries
		// instead of missing the exact-size freelist.
		const numSizes = 20
		raws := make([][]byte, numSizes)
		for i := 0; i < numSizes; i++ {
			raws[i] = w20RewriteNormBuildRawBlock(1, 2, 134-2*i)
		}
		cache, budget := w20RewriteNormNewCOWCache(b, textV2RewriteBlockCacheDefaultMaxBytes)
		defer func() {
			cache.close()
			budget.Close()
		}()
		key := textV2RewriteBlockKey{kind: textV2RewriteBlockKindNorm, blockStart: 1}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			raw := raws[i%numSizes]
			decoded, err := decodeTextV2RewriteNormBlockWithAdmitPool(raw, cache.reserveDecoded, cache.releaseDecoded, cache)
			if err != nil {
				b.Fatalf("decode(%d): %v", i, err)
			}
			if cached, err := cache.put(key, decoded); err != nil || !cached {
				b.Fatalf("put cached=%v err=%v", cached, err)
			}
			_, h, ok := cache.lookup(key)
			if !ok {
				b.Fatal("lookup missing")
			}
			cache.evictHandle(h)
		}
	})
}
