package db

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"treedb.dev/engine/batch"
	"treedb.dev/engine/page"
	"treedb.dev/internal/node"
	"treedb.dev/internal/pager"
	"treedb.dev/internal/valuelog"
	"treedb.dev/internal/zipper"
)

func buildValidTestOuterLeafPage(t testing.TB, keyPrefix string, leafIdx int, entries int) []byte {
	t.Helper()
	buf := make([]byte, page.PageSize)
	b := node.NewBuilder(buf, page.PageTypeLeaf)
	b.SetPageID(0)
	for e := 0; e < entries; e++ {
		k := fmt.Sprintf("%s-%04d-%03d", keyPrefix, leafIdx, e)
		v := fmt.Sprintf("val-%04d-%03d-payload-%s", leafIdx, e, strings.Repeat("x", 32))
		if err := b.AddLeafEntry([]byte(k), []byte(v), node.FlagInline, page.ValuePtr{}); err != nil {
			t.Fatalf("AddLeafEntry(leaf=%d, e=%d): %v", leafIdx, e, err)
		}
	}
	b.FinishNoNode()
	return buf
}

type recordingLeafBatchFallback struct {
	mu              sync.Mutex
	inner           *valuelog.Set
	checksumEnabled bool
	batchCalls      int
	seenPtrs        [][]page.ValuePtr
	overridePage    map[page.ValuePtr][]byte
}

func (f *recordingLeafBatchFallback) Read(ptr page.ValuePtr) ([]byte, error) {
	return f.ReadUnsafe(ptr)
}

func (f *recordingLeafBatchFallback) ReadUnsafe(ptr page.ValuePtr) ([]byte, error) {
	if f.overridePage != nil {
		if p, ok := f.overridePage[ptr]; ok {
			return append([]byte(nil), p...), nil
		}
	}
	return f.inner.ReadUnsafe(ptr)
}

func (f *recordingLeafBatchFallback) ReadChecksumEnabled() bool {
	return f.checksumEnabled
}

func (f *recordingLeafBatchFallback) ReadUnsafeAppendBatchWithWindow(ptrs []page.ValuePtr, dst [][]byte, win *valuelog.ReadAheadWindow) ([][]byte, error) {
	f.mu.Lock()
	f.batchCalls++
	copied := append([]page.ValuePtr(nil), ptrs...)
	f.seenPtrs = append(f.seenPtrs, copied)
	f.mu.Unlock()

	if f.overridePage != nil {
		if cap(dst) < len(ptrs) {
			dst = make([][]byte, len(ptrs))
		} else {
			dst = dst[:len(ptrs)]
		}
		for i, ptr := range ptrs {
			if p, ok := f.overridePage[ptr]; ok {
				dst[i] = append(dst[i][:0], p...)
				continue
			}
			val, err := f.inner.ReadUnsafeAppend(ptr, dst[i][:0])
			if err != nil {
				return nil, err
			}
			dst[i] = val
		}
		return dst, nil
	}
	return f.inner.ReadUnsafeAppendBatchWithWindow(ptrs, dst, win)
}

func writeGroupedLeafFixture(t testing.TB, dir string, numFrames, frameK int, compressed bool) (*valuelog.Manager, string, []page.LeafLogPtr, [][]byte) {
	t.Helper()
	fileID, err := valuelog.EncodeFileID(255, 1)
	if err != nil {
		t.Fatalf("EncodeFileID: %v", err)
	}
	segPath := filepath.Join(dir, "value-l255-000001.log")
	w, err := valuelog.NewWriter(segPath, fileID)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	if compressed {
		w.SetBlockCompression(valuelog.BlockCodecZSTD, true)
	}
	totalLeaves := numFrames * frameK
	ptrs := make([]page.LeafLogPtr, 0, totalLeaves)
	pages := make([][]byte, 0, totalLeaves)
	var rid uint64 = 1
	for fIdx := 0; fIdx < numFrames; fIdx++ {
		recs := make([]valuelog.Record, frameK)
		for sIdx := 0; sIdx < frameK; sIdx++ {
			leafIdx := fIdx*frameK + sIdx
			leafBytes := buildValidTestOuterLeafPage(t, "k", leafIdx, 12)
			pages = append(pages, leafBytes)
			recs[sIdx] = valuelog.Record{RID: rid, Value: leafBytes}
			rid++
		}
		gotPtrs, err := w.AppendFrame(0, nil, recs)
		if err != nil {
			t.Fatalf("AppendFrame(%d): %v", fIdx, err)
		}
		for _, vp := range gotPtrs {
			lp, err := page.LeafLogPtrFromValuePtr(vp)
			if err != nil {
				t.Fatalf("LeafLogPtrFromValuePtr: %v", err)
			}
			ptrs = append(ptrs, lp)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close writer: %v", err)
	}

	mgr, err := valuelog.NewManager(dir)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	mgr.SetGroupedFrameCacheEntries(0)
	mgr.SetDisableReadChecksum(false)
	return mgr, segPath, ptrs, pages
}

func TestCachedLeafPageReader_BatchIntegrityVerifyAndCacheMix(t *testing.T) {
	dir := t.TempDir()
	mgr, segPath, physPtrs, physPages := writeGroupedLeafFixture(t, dir, 2, 16, true)
	defer func() { _ = mgr.Close() }()

	// 1. Two-leaf sameFileNonIncreasing reverse-offset case (offset_2 < offset_1):
	// valuelog.Set.ReadUnsafeAppendBatchWithWindow skips internal sorting when
	// len(ptrs) <= 2 or sameFileNonIncreasing == true. Verify our explicit stack
	// pre-sort orders miss pointers by ascending (FileID, Offset, SubIndex) while
	// scattering decoded pages back to caller slots.
	t.Run("TwoLeafReverseOffsetPreSort", func(t *testing.T) {
		set := mgr.CurrentSetNoRefresh()
		if set == nil {
			t.Fatal("expected non-nil valuelog Set")
		}
		defer func() { _ = mgr.Release(set) }()

		rec := &recordingLeafBatchFallback{inner: set, checksumEnabled: true}
		cache := newLeafPageReadCache(64)
		reader := newCachedLeafPageReader(cache, rec)

		// Frame 1 (higher offset) followed by Frame 0 (lower offset): sameFileNonIncreasing!
		reqPtrs := []page.LeafLogPtr{physPtrs[20], physPtrs[3]}
		if reqPtrs[0].Offset <= reqPtrs[1].Offset {
			t.Fatalf("expected reverse offsets, got %d <= %d", reqPtrs[0].Offset, reqPtrs[1].Offset)
		}
		dst := [][]byte{make([]byte, 0, page.PageSize), make([]byte, 0, page.PageSize)}
		got, hits, err := reader.ReadLeafPagesBatchTo(reqPtrs, dst, nil)
		if err != nil {
			t.Fatalf("ReadLeafPagesBatchTo: %v", err)
		}
		if hits != 0 {
			t.Fatalf("hits=%d want 0", hits)
		}
		if len(got) != 2 || !bytes.Equal(got[0], physPages[20]) || !bytes.Equal(got[1], physPages[3]) {
			t.Fatalf("decoded pages did not scatter back to caller order")
		}
		if rec.batchCalls != 1 || len(rec.seenPtrs) != 1 || len(rec.seenPtrs[0]) != 2 {
			t.Fatalf("expected 1 batch call with 2 pointers, got calls=%d seen=%v", rec.batchCalls, rec.seenPtrs)
		}
		if rec.seenPtrs[0][0].Offset >= rec.seenPtrs[0][1].Offset {
			t.Fatalf("expected strictly ascending physical offsets in batch call, got %d >= %d", rec.seenPtrs[0][0].Offset, rec.seenPtrs[0][1].Offset)
		}
	})

	// 2. Shuffled 32-leaf batch across 2 K=16 grouped frames directly via
	// *cachedLeafPageReader -> *valuelog.Manager: assert 1 decode per grouped frame
	// (2 total frame reads instead of 32), mixed cache hit/miss, disabled cache,
	// and second-touch admission with RecordChecksumVerified + PageChecksumVerified.
	t.Run("Shuffled32LeavesGroupedDedupAndCacheMix", func(t *testing.T) {
		cache := newLeafPageReadCache(64)
		reader := newCachedLeafPageReader(cache, mgr)

		// Interleave frame 1 and frame 0 in reverse sub-index order (worst case).
		shuffledIdx := make([]int, 0, 32)
		for s := 15; s >= 0; s-- {
			shuffledIdx = append(shuffledIdx, 16+s, s)
		}
		reqPtrs := make([]page.LeafLogPtr, 32)
		for i, idx := range shuffledIdx {
			reqPtrs[i] = physPtrs[idx]
		}
		allocDst := func(n int) [][]byte {
			out := make([][]byte, n)
			for i := range out {
				out[i] = make([]byte, 0, page.PageSize)
			}
			return out
		}

		// Cold read #1: all 32 miss -> 2 grouped frames decoded ONCE each.
		beforeHits, _, _, _, beforeFallbacks := mgr.MmapReadStats()
		var hitFlags [32]bool
		got, cacheHits, err := reader.ReadLeafPagesBatchTo(reqPtrs, allocDst(32), hitFlags[:])
		if err != nil {
			t.Fatalf("cold batch read #1: %v", err)
		}
		afterHits, _, _, _, afterFallbacks := mgr.MmapReadStats()
		if cacheHits != 0 {
			t.Fatalf("cold batch #1 cacheHits=%d want 0", cacheHits)
		}
		for i, hit := range hitFlags {
			if hit {
				t.Fatalf("cold batch #1 hitFlags[%d]=true want false", i)
			}
		}
		frameReads := (afterHits - beforeHits) + (afterFallbacks - beforeFallbacks)
		if frameReads != 2 {
			t.Fatalf("expected exactly 2 grouped frame decodes for 32 leaves across 2 K=16 frames, got %d", frameReads)
		}
		for i, idx := range shuffledIdx {
			if !bytes.Equal(got[i], physPages[idx]) {
				t.Fatalf("page[%d] (phys %d) content mismatch", i, idx)
			}
		}

		// Warm odd indices [1, 3, 5, 7, 9, 11, 13, 15] via ReadLeafPagesBatchTo
		// so each gets a deterministic second-touch storeReadMiss admission and
		// the subsequent 32-leaf read exercises interleaved [miss, hit, miss, hit].
		for i := 1; i < 16; i += 2 {
			for touch := 0; touch < 2; touch++ {
				if _, _, err := reader.ReadLeafPagesBatchTo(reqPtrs[i:i+1], allocDst(1), nil); err != nil {
					t.Fatalf("warm touch (i=%d, touch=%d): %v", i, touch, err)
				}
			}
		}
		if marks := cache.stats().PageChecksumVerifiedMarks; marks < 8 {
			t.Fatalf("expected >= 8 PageChecksumVerifiedMarks after verified read-miss admissions, got %d", marks)
		}
		// Mixed batch read across all 32 must return 8 cache hits at exact odd positions [1,3..15].
		got, cacheHits, err = reader.ReadLeafPagesBatchTo(reqPtrs, allocDst(32), hitFlags[:])
		if err != nil {
			t.Fatalf("mixed batch read: %v", err)
		}
		if cacheHits != 8 {
			t.Fatalf("mixed batch cacheHits=%d want 8", cacheHits)
		}
		for i := 0; i < 32; i++ {
			wantHit := i < 16 && i%2 == 1
			if hitFlags[i] != wantHit {
				t.Fatalf("mixed batch hitFlags[%d]=%v want %v", i, hitFlags[i], wantHit)
			}
		}
		for i, idx := range shuffledIdx {
			if !bytes.Equal(got[i], physPages[idx]) {
				t.Fatalf("mixed page[%d] mismatch", i)
			}
		}

		// Verify cache.disabled.Load() == true bypasses cache cleanly.
		cache.disabled.Store(true)
		got, cacheHits, err = reader.ReadLeafPagesBatchTo(reqPtrs[:8], allocDst(8), hitFlags[:8])
		cache.disabled.Store(false)
		if err != nil {
			t.Fatalf("disabled-cache batch read: %v", err)
		}
		if cacheHits != 0 {
			t.Fatalf("disabled cache reported cacheHits=%d want 0", cacheHits)
		}
		for i := 0; i < 8; i++ {
			if hitFlags[i] {
				t.Fatalf("disabled cache hitFlags[%d]=true want false", i)
			}
		}
		for i := 0; i < 8; i++ {
			if !bytes.Equal(got[i], physPages[shuffledIdx[i]]) {
				t.Fatalf("disabled-cache page[%d] mismatch", i)
			}
		}
	})

	// 3. Write-origin cache entries (RecordChecksumVerified == false, such as
	// outer leaves written into an unflushed registeredLeafPageLog during a
	// multi-batch RootPublicationBuildGroup) MUST be served from memory after
	// verifying the 4 KiB leaf-page CRC (without caching page-checksum skip or
	// falling back to an unflushed disk file), while corrupt write-origin bytes
	// MUST fail closed under IntegrityVerify.
	t.Run("WriteOriginCacheEntryVerifiesPageCRCAndCorruptFailsClosed", func(t *testing.T) {
		set := mgr.CurrentSetNoRefresh()
		if set == nil {
			t.Fatal("expected non-nil valuelog Set")
		}
		defer func() { _ = mgr.Release(set) }()

		cache := newLeafPageReadCache(32)
		corruptWriteOrigin := append([]byte(nil), physPages[0]...)
		corruptWriteOrigin[page.PageSize/2] ^= 0x01 // flip 1 byte without updating page CRC
		cache.store(physPtrs[0], corruptWriteOrigin)
		cache.store(physPtrs[1], physPages[1])

		rec := &recordingLeafBatchFallback{inner: set, checksumEnabled: true}
		reader := newCachedLeafPageReader(cache, rec)

		// Valid write-origin cache entry is served from cache after page CRC check
		// without touching disk or permanently marking pageChecksumVerified.
		got, hits, err := reader.ReadLeafPagesBatchTo([]page.LeafLogPtr{physPtrs[1]}, [][]byte{make([]byte, 0, page.PageSize)}, nil)
		if err != nil {
			t.Fatalf("valid write-origin ReadLeafPagesBatchTo: %v", err)
		}
		if hits != 1 || rec.batchCalls != 0 || !bytes.Equal(got[0], physPages[1]) {
			t.Fatalf("expected valid write-origin entry served from cache without disk fallback: hits=%d calls=%d", hits, rec.batchCalls)
		}
		if marks := cache.stats().PageChecksumVerifiedMarks; marks != 0 {
			t.Fatalf("write-origin entry without record CRC must not cache page-checksum skip, got marks=%d", marks)
		}

		// Corrupt write-origin cache entry fails closed under IntegrityVerify.
		_, _, err = reader.ReadLeafPagesBatchTo([]page.LeafLogPtr{physPtrs[0]}, [][]byte{make([]byte, 0, page.PageSize)}, nil)
		if err == nil || (!errors.Is(err, valuelog.ErrCorrupt) && !strings.Contains(err.Error(), "checksum mismatch")) {
			t.Fatalf("expected corrupt write-origin entry to fail closed under IntegrityVerify, got %v", err)
		}

		// With ReadChecksumEnabled() == false, structural leaf-type check passes and
		// page CRC is skipped as requested.
		recUnchecked := &recordingLeafBatchFallback{inner: set, checksumEnabled: false}
		readerUnchecked := newCachedLeafPageReader(cache, recUnchecked)
		got3, hits3, err := readerUnchecked.ReadLeafPagesBatchTo([]page.LeafLogPtr{physPtrs[0]}, [][]byte{make([]byte, 0, page.PageSize)}, nil)
		if err != nil {
			t.Fatalf("unchecked read: %v", err)
		}
		if hits3 != 1 || recUnchecked.batchCalls != 0 || !bytes.Equal(got3[0], corruptWriteOrigin) {
			t.Fatalf("expected unchecked reader to serve cache entry: hits=%d calls=%d", hits3, recUnchecked.batchCalls)
		}
	})

	// 4. Direct valueReader.ReadLeafPagesBatchTo with *valuelog.Set + cache.
	t.Run("ValueReaderBatchIntegrityVerify", func(t *testing.T) {
		set := mgr.CurrentSetNoRefresh()
		if set == nil {
			t.Fatal("expected non-nil valuelog Set")
		}
		defer func() { _ = mgr.Release(set) }()

		cache := newLeafPageReadCache(32)
		vr := valueReader{vlogs: set, leafPageCache: cache}
		req := []page.LeafLogPtr{physPtrs[17], physPtrs[2], physPtrs[18], physPtrs[1]}
		dst := make([][]byte, len(req))
		for i := range dst {
			dst[i] = make([]byte, 0, page.PageSize)
		}
		got, hits, err := vr.ReadLeafPagesBatchTo(req, dst, nil)
		if err != nil {
			t.Fatalf("valueReader.ReadLeafPagesBatchTo: %v", err)
		}
		if hits != 0 {
			t.Fatalf("hits=%d want 0", hits)
		}
		wantIdx := []int{17, 2, 18, 1}
		for i, idx := range wantIdx {
			if !bytes.Equal(got[i], physPages[idx]) {
				t.Fatalf("valueReader page[%d] mismatch", i)
			}
		}
	})

	// 5. Leaf-page 1-byte CRC corruption & non-leaf page type fail closed and
	// never admit corrupt bytes into cache.
	t.Run("LeafPageCRCCorruptionFailsClosed", func(t *testing.T) {
		set := mgr.CurrentSetNoRefresh()
		if set == nil {
			t.Fatal("expected non-nil valuelog Set")
		}
		defer func() { _ = mgr.Release(set) }()

		corruptLeaf := append([]byte(nil), physPages[5]...)
		corruptLeaf[page.PageSize/2] ^= 0x01 // flip 1 byte without updating page CRC

		rec := &recordingLeafBatchFallback{
			inner:           set,
			checksumEnabled: true,
			overridePage: map[page.ValuePtr][]byte{
				physPtrs[5].ValuePtr(): corruptLeaf,
			},
		}
		cache := newLeafPageReadCache(32)
		reader := newCachedLeafPageReader(cache, rec)

		dst := [][]byte{make([]byte, 0, page.PageSize), make([]byte, 0, page.PageSize)}
		_, _, err := reader.ReadLeafPagesBatchTo([]page.LeafLogPtr{physPtrs[4], physPtrs[5]}, dst, nil)
		if err == nil || (!errors.Is(err, valuelog.ErrCorrupt) && !strings.Contains(err.Error(), "checksum mismatch")) {
			t.Fatalf("expected checksum mismatch / ErrCorrupt error, got %v", err)
		}
		if _, ok := cache.get(physPtrs[5]); ok {
			t.Fatalf("corrupt leaf page was admitted into read cache")
		}

		// Non-leaf page type also fails closed.
		nonLeaf := make([]byte, page.PageSize)
		binary.LittleEndian.PutUint16(nonLeaf[12:14], uint16(page.PageTypeInternal))
		page.UpdateChecksum(nonLeaf)
		rec.overridePage[physPtrs[5].ValuePtr()] = nonLeaf
		_, _, err = reader.ReadLeafPagesBatchTo([]page.LeafLogPtr{physPtrs[5]}, [][]byte{make([]byte, 0, page.PageSize)}, nil)
		if err == nil || !strings.Contains(err.Error(), "invalid type") {
			t.Fatalf("expected invalid page type error, got %v", err)
		}
	})

	// 6. Custom stub fallback implementing only ReadUnsafe falls back cleanly
	// in sorted physical order and preserves unknown-checksum unverified admission.
	t.Run("CustomUnsafeOnlyStubFallback", func(t *testing.T) {
		cache := newLeafPageReadCache(32)
		var seenOffsets []uint64
		stub := &customLeafUnsafeStub{
			pages: map[page.ValuePtr][]byte{
				physPtrs[0].ValuePtr(): physPages[0],
				physPtrs[1].ValuePtr(): physPages[1],
			},
			onRead: func(ptr page.ValuePtr) {
				seenOffsets = append(seenOffsets, ptr.Offset)
			},
		}
		reader := newCachedLeafPageReader(cache, stub)
		req := []page.LeafLogPtr{physPtrs[1], physPtrs[0]}
		got, hits, err := reader.ReadLeafPagesBatchTo(req, nil, nil)
		if err != nil {
			t.Fatalf("stub ReadLeafPagesBatchTo: %v", err)
		}
		if hits != 0 || !bytes.Equal(got[0], physPages[1]) || !bytes.Equal(got[1], physPages[0]) {
			t.Fatalf("stub batch result mismatch (hits=%d)", hits)
		}
		if len(seenOffsets) != 2 || seenOffsets[0] > seenOffsets[1] {
			t.Fatalf("expected non-decreasing physical read order on stub, got %v", seenOffsets)
		}
	})

	// 7. On-disk 1-byte record CRC corruption in a grouped frame fails closed.
	t.Run("RecordCRCCorruptionOnDiskFailsClosed", func(t *testing.T) {
		corruptDir := t.TempDir()
		cmgr, cpath, cptrs, _ := writeGroupedLeafFixture(t, corruptDir, 2, 16, true)
		_ = cmgr.Close()

		raw, err := os.ReadFile(cpath)
		if err != nil {
			t.Fatalf("ReadFile(%s): %v", cpath, err)
		}
		if len(raw) < 64 {
			t.Fatalf("unexpected tiny segment len=%d", len(raw))
		}
		// Flip 1 byte in the second half of the segment (second grouped frame).
		raw[len(raw)-32] ^= 0x01
		if err := os.WriteFile(cpath, raw, 0o644); err != nil {
			t.Fatalf("WriteFile(%s): %v", cpath, err)
		}
		_ = segPath

		cmgr2, err := valuelog.NewManager(corruptDir)
		if err != nil {
			t.Fatalf("NewManager(corrupt): %v", err)
		}
		defer func() { _ = cmgr2.Close() }()
		cmgr2.SetGroupedFrameCacheEntries(0)
		cmgr2.SetDisableReadChecksum(false)

		reader := newCachedLeafPageReader(newLeafPageReadCache(32), cmgr2)
		_, _, err = reader.ReadLeafPagesBatchTo([]page.LeafLogPtr{cptrs[0], cptrs[20]}, nil, nil)
		if err == nil || !errors.Is(err, valuelog.ErrCorrupt) {
			t.Fatalf("expected valuelog.ErrCorrupt on 1-byte record corruption, got %v", err)
		}
	})

	// 8. Preload batch view fast path (ReadLeafPageUnsafeViewForBatch) MUST serve
	// valid write-origin (RecordChecksumVerified == false) entries after checking
	// page CRC in memory (without caching page-checksum skip), MUST cache page-CRC
	// verification on record-verified entries, and MUST fail closed (releasing its
	// slot lock) on corrupt write-origin or record-verified bytes.
	t.Run("BatchViewReaderVerifiesWriteOriginPageCRCAndFailsClosedOnCorrupt", func(t *testing.T) {
		cache := newLeafPageReadCache(32)
		cache.writeAdmissionPolicy = LeafPageReadCacheWriteAdmissionAdaptive

		// Store ptr 0 valid write-origin (unverified record CRC), ptr 3 corrupt
		// write-origin, ptr 1 verified intact, and ptr 2 verified with 1-byte
		// page CRC corruption.
		cache.store(physPtrs[0], physPages[0])
		corruptWriteOrigin := append([]byte(nil), physPages[3]...)
		corruptWriteOrigin[page.PageSize/2] ^= 0x01
		cache.store(physPtrs[3], corruptWriteOrigin)
		cache.storeWithRecordChecksumState(physPtrs[1], physPages[1], true)
		corruptVerified := append([]byte(nil), physPages[2]...)
		corruptVerified[page.PageSize/2] ^= 0x01
		cache.storeWithRecordChecksumState(physPtrs[2], corruptVerified, true)

		reader := newCachedLeafPageReader(cache, mgr)

		// Valid write-origin entry hits view fast path with page CRC verified on the
		// fly, without incrementing PageChecksumVerifiedMarks.
		data0, lease0, hit0, err := reader.ReadLeafPageUnsafeViewForBatch(physPtrs[0])
		if err != nil || !hit0 || lease0 == nil || !bytes.Equal(data0, physPages[0]) {
			if lease0 != nil {
				lease0.ReleaseLeafLogPageView()
			}
			t.Fatalf("valid write-origin entry expected view hit: hit=%v err=%v", hit0, err)
		}
		lease0.ReleaseLeafLogPageView()
		if marks := cache.stats().PageChecksumVerifiedMarks; marks != 0 {
			t.Fatalf("write-origin view hit must not mark page checksum verified without record CRC, got %d", marks)
		}

		// Corrupt write-origin entry fails closed and releases its slot lock.
		if _, lease, hit, err := reader.ReadLeafPageUnsafeViewForBatch(physPtrs[3]); err == nil || hit || lease != nil {
			if lease != nil {
				lease.ReleaseLeafLogPageView()
			}
			t.Fatalf("corrupt write-origin entry must fail closed: hit=%v err=%v", hit, err)
		}

		// Verified intact entry hits view fast path and marks page CRC verified.
		data, lease, hit, err := reader.ReadLeafPageUnsafeViewForBatch(physPtrs[1])
		if err != nil || !hit || lease == nil || !bytes.Equal(data, physPages[1]) {
			if lease != nil {
				lease.ReleaseLeafLogPageView()
			}
			t.Fatalf("verified entry expected view hit: hit=%v err=%v", hit, err)
		}
		lease.ReleaseLeafLogPageView()
		if marks := cache.stats().PageChecksumVerifiedMarks; marks == 0 {
			t.Fatalf("expected verified view hit to mark page checksum verified")
		}

		// Corrupt verified entry must fail closed and release its slot lock.
		if _, lease, hit, err := reader.ReadLeafPageUnsafeViewForBatch(physPtrs[2]); err == nil || hit || lease != nil {
			if lease != nil {
				lease.ReleaseLeafLogPageView()
			}
			t.Fatalf("corrupt verified entry must fail closed: hit=%v err=%v", hit, err)
		}
		// Prove all slot locks were released by acquiring write locks across the cache.
		cache.clearAndReleaseBacking()
	})

	// 9. Regression for multi-batch RootPublicationBuildGroup with an unflushed
	// valuelog.Writer (0 bytes on disk until final WriteSync): resident write-origin
	// leafPageReadCache entries must resolve in both ReadLeafPageUnsafeViewForBatch
	// and ReadLeafPagesBatchTo without falling through to a 0-byte disk pread (EOF).
	t.Run("UnflushedBufferedWriterCacheHitDoesNotEOFUnderZipperBatchPrefetch", func(t *testing.T) {
		unflushedDir := t.TempDir()
		unflushedFileID, err := valuelog.EncodeFileID(rewriteLeafLogLaneID, 2)
		if err != nil {
			t.Fatalf("EncodeFileID: %v", err)
		}
		unflushedPath := filepath.Join(unflushedDir, fmt.Sprintf("value-l%d-000002.log", rewriteLeafLogLaneID))
		uw, err := valuelog.NewWriter(unflushedPath, unflushedFileID)
		if err != nil {
			t.Fatalf("NewWriter: %v", err)
		}
		defer func() { _ = uw.Close() }()

		leafBytes := buildValidTestOuterLeafPage(t, "unflushed", 0, 8)
		vp, err := uw.Append(0, nil, 1, leafBytes)
		if err != nil {
			t.Fatalf("Append(unflushed): %v", err)
		}
		// Confirm the buffered writer has NOT flushed bytes to the OS file yet (0 bytes).
		fi, err := os.Stat(unflushedPath)
		if err != nil {
			t.Fatalf("Stat(%s): %v", unflushedPath, err)
		}
		if fi.Size() != 0 {
			t.Fatalf("expected 0-byte unflushed segment on disk, got size=%d", fi.Size())
		}

		umgr, err := valuelog.NewManager(unflushedDir)
		if err != nil {
			t.Fatalf("NewManager(unflushed): %v", err)
		}
		defer func() { _ = umgr.Close() }()
		if err := umgr.RegisterSegment(unflushedPath, unflushedFileID); err != nil {
			t.Fatalf("RegisterSegment: %v", err)
		}
		umgr.SetDisableReadChecksum(false)

		lp, err := page.LeafLogPtrFromValuePtr(vp)
		if err != nil {
			t.Fatalf("LeafLogPtrFromValuePtr: %v", err)
		}
		cache := newLeafPageReadCache(16)
		cache.store(lp, leafBytes) // write-origin cache warming (recordChecksumVerified=false)
		reader := newCachedLeafPageReader(cache, umgr)

		// View path must hit in memory with 0 EOF.
		viewData, lease, hit, err := reader.ReadLeafPageUnsafeViewForBatch(lp)
		if err != nil || !hit || lease == nil || !bytes.Equal(viewData, leafBytes) {
			if lease != nil {
				lease.ReleaseLeafLogPageView()
			}
			t.Fatalf("unflushed view read failed: hit=%v err=%v", hit, err)
		}
		lease.ReleaseLeafLogPageView()

		// Scratch-copy batch path must also hit in memory with 0 EOF.
		got, hits, err := reader.ReadLeafPagesBatchTo([]page.LeafLogPtr{lp}, [][]byte{make([]byte, 0, page.PageSize)}, nil)
		if err != nil || hits != 1 || !bytes.Equal(got[0], leafBytes) {
			t.Fatalf("unflushed batch read failed: hits=%d err=%v", hits, err)
		}
	})
}

type customLeafUnsafeStub struct {
	pages  map[page.ValuePtr][]byte
	onRead func(ptr page.ValuePtr)
}

func (s *customLeafUnsafeStub) ReadUnsafe(ptr page.ValuePtr) ([]byte, error) {
	if s.onRead != nil {
		s.onRead(ptr)
	}
	p, ok := s.pages[ptr]
	if !ok {
		return nil, errors.New("missing test page")
	}
	return p, nil
}

// serialOnlyLeafPageReaderAdapter hides LeafPageBatchReader so BenchmarkZipperApplyColdOuterLeaves
// can compare the exact same *cachedLeafPageReader on the baseline serial single-leaf
// loadNodeRef path vs the batched (FileID, Offset) prefetch path.
type serialOnlyLeafPageReaderAdapter struct {
	inner *cachedLeafPageReader
}

func (a *serialOnlyLeafPageReaderAdapter) ReadUnsafe(ptr page.ValuePtr) ([]byte, error) {
	return a.inner.ReadUnsafe(ptr)
}

func (a *serialOnlyLeafPageReaderAdapter) ReadUnsafeTo(ptr page.ValuePtr, dst []byte) ([]byte, bool, error) {
	return a.inner.ReadUnsafeTo(ptr, dst)
}

func (a *serialOnlyLeafPageReaderAdapter) ReadUnsafeToWithCacheHit(ptr page.ValuePtr, dst []byte) ([]byte, bool, bool, error) {
	return a.inner.ReadUnsafeToWithCacheHit(ptr, dst)
}

type benchDiscardLeafPageLog struct {
	next uint64
	out  []page.LeafLogPtr
}

func (l *benchDiscardLeafPageLog) AppendLeafPage(leafPage []byte) (page.LeafLogPtr, error) {
	l.next += page.PageSize
	return page.LeafLogPtr{FileID: 99, Offset: l.next, RecordLengthHint: page.PageSize}, nil
}

func (l *benchDiscardLeafPageLog) AppendLeafPages(leafPages [][]byte) ([]page.LeafLogPtr, error) {
	if cap(l.out) < len(leafPages) {
		l.out = make([]page.LeafLogPtr, len(leafPages))
	} else {
		l.out = l.out[:len(leafPages)]
	}
	for i := range leafPages {
		l.next += page.PageSize
		l.out[i] = page.LeafLogPtr{FileID: 99, Offset: l.next, RecordLengthHint: page.PageSize}
	}
	return l.out, nil
}

type benchSimpleAllocator struct {
	p *pager.Pager
}

func (a *benchSimpleAllocator) Alloc(hint uint64) (uint64, error) {
	return a.p.Alloc(1)
}

func buildColdOuterLeafZipperFixture(b *testing.B, numFrames, frameK int) (rootID uint64, p *pager.Pager, mgr *valuelog.Manager, updateBatch *batch.Batch, cleanup func()) {
	b.Helper()
	dir := b.TempDir()
	totalLeaves := numFrames * frameK

	// Build logical leaves 0..totalLeaves-1 with strictly ascending key ranges.
	logicalLeaves := make([][]byte, totalLeaves)
	logicalFirstKeys := make([][]byte, totalLeaves)
	updateBatch = batch.New(nil, page.DefaultInlineThreshold)
	for i := 0; i < totalLeaves; i++ {
		logicalLeaves[i] = buildValidTestOuterLeafPage(b, "key", i, 16)
		logicalFirstKeys[i] = []byte(fmt.Sprintf("key-%04d-000", i))
		if err := updateBatch.Set([]byte(fmt.Sprintf("key-%04d-008", i)), []byte("updated-value-payload-for-cold-outer-leaf-benchmark")); err != nil {
			_ = updateBatch.Close()
			b.Fatalf("batch.Set(%d): %v", i, err)
		}
	}

	// Store leaves into K=32 ZSTD-compressed grouped frames in shuffled physical order
	// (deterministic stride permutation so logical leaf order diverges from physical
	// (FileID, Offset) order across every frame).
	perm := make([]int, totalLeaves)
	for i := 0; i < totalLeaves; i++ {
		perm[i] = (i*17 + 7) % totalLeaves
	}
	fileID, err := valuelog.EncodeFileID(255, 1)
	if err != nil {
		b.Fatalf("EncodeFileID: %v", err)
	}
	segPath := filepath.Join(dir, "value-l255-000001.log")
	w, err := valuelog.NewWriter(segPath, fileID)
	if err != nil {
		b.Fatalf("NewWriter: %v", err)
	}
	w.SetBlockCompression(valuelog.BlockCodecZSTD, true)

	logicalPtrs := make([]page.LeafLogPtr, totalLeaves)
	var rid uint64 = 1
	for fIdx := 0; fIdx < numFrames; fIdx++ {
		recs := make([]valuelog.Record, frameK)
		for sIdx := 0; sIdx < frameK; sIdx++ {
			logicalIdx := perm[fIdx*frameK+sIdx]
			recs[sIdx] = valuelog.Record{RID: rid, Value: logicalLeaves[logicalIdx]}
			rid++
		}
		gotPtrs, err := w.AppendFrame(0, nil, recs)
		if err != nil {
			b.Fatalf("AppendFrame(%d): %v", fIdx, err)
		}
		for sIdx := 0; sIdx < frameK; sIdx++ {
			logicalIdx := perm[fIdx*frameK+sIdx]
			lp, err := page.LeafLogPtrFromValuePtr(gotPtrs[sIdx])
			if err != nil {
				b.Fatalf("LeafLogPtrFromValuePtr: %v", err)
			}
			logicalPtrs[logicalIdx] = lp
		}
	}
	if err := w.Close(); err != nil {
		b.Fatalf("Close writer: %v", err)
	}

	mgr, err = valuelog.NewManager(dir)
	if err != nil {
		b.Fatalf("NewManager: %v", err)
	}
	mgr.SetGroupedFrameCacheEntries(0)
	mgr.SetDisableReadChecksum(false)

	p, err = pager.Open(filepath.Join(dir, "index.db"), 1<<20)
	if err != nil {
		_ = mgr.Close()
		b.Fatalf("pager.Open: %v", err)
	}
	if _, err := p.Alloc(1); err != nil {
		_ = p.Close()
		_ = mgr.Close()
		b.Fatalf("pager.Alloc(meta): %v", err)
	}
	rootID, err = p.Alloc(1)
	if err != nil {
		_ = p.Close()
		_ = mgr.Close()
		b.Fatalf("pager.Alloc: %v", err)
	}
	rootBuf, err := p.GetForWrite(rootID)
	if err != nil {
		_ = p.Close()
		_ = mgr.Close()
		b.Fatalf("pager.GetForWrite: %v", err)
	}
	ib := node.NewBuilder(rootBuf, page.PageTypeInternal)
	ib.SetPageID(rootID)
	for i := 0; i < totalLeaves; i++ {
		key := logicalFirstKeys[i]
		if i == 0 {
			key = []byte{}
		}
		if err := ib.AddInternalChildRef(key, page.LeafLogChildRef(logicalPtrs[i])); err != nil {
			_ = p.Close()
			_ = mgr.Close()
			b.Fatalf("AddInternalChildRef(%d): %v", i, err)
		}
	}
	ib.FinishNoNode()

	cleanup = func() {
		_ = updateBatch.Close()
		_ = p.Close()
		_ = mgr.Close()
	}
	return rootID, p, mgr, updateBatch, cleanup
}

// BenchmarkZipperApplyColdOuterLeaves measures uninstrumented Zipper.Apply over
// 64 logical outer leaves stored in shuffled physical offsets across K=32
// ZSTD-compressed grouped frames with IntegrityVerify enabled and a cold
// leafPageReadCache, comparing baseline serial single-leaf loadNodeRef vs
// batched (FileID, Offset) prefetching.
func BenchmarkZipperApplyColdOuterLeaves(b *testing.B) {
	const (
		numFrames = 2
		frameK    = 32
		numLeaves = numFrames * frameK
	)

	runMode := func(b *testing.B, batched bool) {
		rootID, p, mgr, updateBatch, cleanup := buildColdOuterLeafZipperFixture(b, numFrames, frameK)
		defer cleanup()

		cache := newLeafPageReadCache(128)
		cachedReader := newCachedLeafPageReader(cache, mgr)
		z := zipper.New(p, &benchSimpleAllocator{p: p})
		z.SetOuterLeavesInValueLog(true)
		z.SetLeafPageLog(&benchDiscardLeafPageLog{})
		if batched {
			z.SetLeafPageReader(cachedReader)
		} else {
			z.SetLeafPageReader(&serialOnlyLeafPageReaderAdapter{inner: cachedReader})
		}

		// Warm one untimed iteration then clear cache so pools are warm while
		// every timed iteration executes against a genuinely cold read cache.
		if _, _, _, err := z.Apply(rootID, updateBatch); err != nil {
			b.Fatalf("warmup Apply: %v", err)
		}

		b.ReportAllocs()
		b.ResetTimer()
		beforeHits, _, _, _, beforeFallbacks := mgr.MmapReadStats()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			cache.clearAndReleaseBacking()
			mgr.ClearGroupedFrameCache()
			b.StartTimer()

			if _, _, _, err := z.Apply(rootID, updateBatch); err != nil {
				b.Fatalf("Apply: %v", err)
			}
		}
		b.StopTimer()
		afterHits, _, _, _, afterFallbacks := mgr.MmapReadStats()
		totalFrameReads := (afterHits - beforeHits) + (afterFallbacks - beforeFallbacks)
		if b.N > 0 {
			b.ReportMetric(float64(totalFrameReads)/float64(b.N), "frame_reads/op")
			b.ReportMetric(float64(numLeaves)*float64(b.N)/b.Elapsed().Seconds(), "leaves/s")
		}
	}

	b.Run("mode=serial_single_leaf", func(b *testing.B) {
		runMode(b, false)
	})
	b.Run("mode=batch_prefetch", func(b *testing.B) {
		runMode(b, true)
	})
}
