package db

import (
	"errors"
	"fmt"
	"sync"

	"treedb.dev/engine/page"
	"treedb.dev/internal/node"
	"treedb.dev/internal/valuelog"
	"treedb.dev/internal/zipper"
)

const leafBatchReaderWindowMax = 32

var (
	_ zipper.LeafPageBatchReader     = (*cachedLeafPageReader)(nil)
	_ zipper.LeafPageBatchViewReader = (*cachedLeafPageReader)(nil)
	_ zipper.LeafPageBatchReader     = valueReader{}
	_ zipper.LeafPageBatchReader     = (*valueReader)(nil)
)

var leafBatchReadAheadWindowPool = sync.Pool{
	New: func() any {
		return &valuelog.ReadAheadWindow{}
	},
}

func acquireLeafBatchReadAheadWindow() *valuelog.ReadAheadWindow {
	win := leafBatchReadAheadWindowPool.Get().(*valuelog.ReadAheadWindow)
	win.Reset()
	return win
}

func releaseLeafBatchReadAheadWindow(win *valuelog.ReadAheadWindow) {
	if win == nil {
		return
	}
	win.Reset()
	leafBatchReadAheadWindowPool.Put(win)
}

// ReadLeafPageUnsafeViewForBatch borrows a zero-copy cached outer-leaf view for
// Zipper's bounded batch preloader only when ReadUnsafeView is eligible AND the
// cached entry satisfies the reader's IntegrityVerify checksum policy.
// Unverified cache entries return hit=false so the preloader falls through to
// ReadLeafPagesBatchTo record + page checksum verification.
func (r *cachedLeafPageReader) ReadLeafPageUnsafeViewForBatch(ptr page.LeafLogPtr) ([]byte, zipper.LeafPageViewLease, bool, error) {
	if r == nil || r.cache == nil || r.cache.disabled.Load() {
		return nil, nil, false, nil
	}
	data, lease, ok, err := r.ReadUnsafeView(ptr.ValuePtr())
	if err != nil || !ok {
		if lease != nil {
			lease.ReleaseLeafLogPageView()
		}
		return nil, nil, false, err
	}
	verifyChecksum := true
	if cap, ok := r.fallback.(readChecksumCapability); ok {
		verifyChecksum = cap.ReadChecksumEnabled()
	}
	slot, isSlot := lease.(*leafPageReadCacheSlot)
	if verifyChecksum {
		if !isSlot || !slot.recordChecksumVerified {
			lease.ReleaseLeafLogPageView()
			return nil, nil, false, nil
		}
		if !slot.pageChecksumVerified.Load() {
			if err := verifyLeafLogPageChecksum(ptr, data, true); err != nil {
				lease.ReleaseLeafLogPageView()
				return nil, nil, false, err
			}
			slot.MarkLeafLogPageViewChecksumVerified()
		}
	} else {
		if err := verifyLeafLogPageChecksum(ptr, data, false); err != nil {
			lease.ReleaseLeafLogPageView()
			return nil, nil, false, err
		}
	}
	return data, lease, true, nil
}

// ReadLeafPagesBatchTo resolves outer-leaf pointers in caller order while
// preserving leafPageReadCache hits (checksum-aware under IntegrityVerify) and
// pre-sorting read misses by physical (FileID, Offset, RecordLength, SubIndex)
// before delegating to the underlying batch value-log reader.
func (r *cachedLeafPageReader) ReadLeafPagesBatchTo(ptrs []page.LeafLogPtr, dst [][]byte, cacheHitsOut []bool) ([][]byte, int, error) {
	if r == nil || r.fallback == nil {
		return nil, 0, errors.New("treedb: missing value-log reader")
	}
	verifyChecksum := true
	recordVerifiedOnMiss := false
	if cap, ok := r.fallback.(readChecksumCapability); ok {
		verifyChecksum = cap.ReadChecksumEnabled()
		recordVerifiedOnMiss = verifyChecksum
	}
	return readLeafPagesBatchWithCache(r.cache, r.fallback, verifyChecksum, recordVerifiedOnMiss, ptrs, dst, cacheHitsOut)
}

// ReadLeafPagesBatchTo resolves outer-leaf pointers in caller order with full
// IntegrityVerify record + leaf-page checksum enforcement and physical-order
// miss coalescing.
func (r valueReader) ReadLeafPagesBatchTo(ptrs []page.LeafLogPtr, dst [][]byte, cacheHitsOut []bool) ([][]byte, int, error) {
	if r.vlogs == nil {
		return nil, 0, errors.New("treedb: missing value-log reader")
	}
	verifyChecksum := r.ReadChecksumEnabled()
	return readLeafPagesBatchWithCache(r.leafPageCache, r.vlogs, verifyChecksum, verifyChecksum, ptrs, dst, cacheHitsOut)
}

func readLeafPagesBatchWithCache(
	cache *leafPageReadCache,
	fallback any,
	verifyChecksum bool,
	recordVerifiedOnMiss bool,
	ptrs []page.LeafLogPtr,
	dst [][]byte,
	cacheHitsOut []bool,
) ([][]byte, int, error) {
	n := len(ptrs)
	if n == 0 {
		return dst[:0], 0, nil
	}
	if cap(dst) < n {
		dst = make([][]byte, n)
	} else {
		dst = dst[:n]
	}
	if len(cacheHitsOut) > 0 {
		clearLen := n
		if clearLen > len(cacheHitsOut) {
			clearLen = len(cacheHitsOut)
		}
		clear(cacheHitsOut[:clearLen])
	}

	totalCacheHits := 0
	for base := 0; base < n; base += leafBatchReaderWindowMax {
		end := base + leafBatchReaderWindowMax
		if end > n {
			end = n
		}
		var chunkHitsOut []bool
		if base < len(cacheHitsOut) {
			hitEnd := end
			if hitEnd > len(cacheHitsOut) {
				hitEnd = len(cacheHitsOut)
			}
			chunkHitsOut = cacheHitsOut[base:hitEnd]
		}
		hits, err := readLeafPagesBatchChunk(cache, fallback, verifyChecksum, recordVerifiedOnMiss, ptrs[base:end], dst[base:end], chunkHitsOut)
		if err != nil {
			return nil, 0, err
		}
		totalCacheHits += hits
	}
	return dst, totalCacheHits, nil
}

func readLeafPagesBatchChunk(
	cache *leafPageReadCache,
	fallback any,
	verifyChecksum bool,
	recordVerifiedOnMiss bool,
	ptrs []page.LeafLogPtr,
	dst [][]byte,
	cacheHitsOut []bool,
) (int, error) {
	m := len(ptrs)
	cacheHits := 0
	cacheEnabled := cache != nil && !cache.disabled.Load()

	var missOrder [leafBatchReaderWindowMax]uint8
	var hadUnverifiedCacheEntry [leafBatchReaderWindowMax]bool
	missCount := 0

	for i := 0; i < m; i++ {
		ptr := ptrs[i]
		if cacheEnabled {
			var target []byte
			if dst[i] != nil {
				target = dst[i][:0]
			}
			if val, _, state, ok := cache.getToWithState(ptr, target); ok {
				if !verifyChecksum || state.RecordChecksumVerified {
					if !verifyChecksum || !state.PageChecksumVerified {
						if err := verifyLeafLogPageChecksum(ptr, val, verifyChecksum); err != nil {
							return 0, err
						}
						if verifyChecksum && state.RecordChecksumVerified {
							cache.markCopiedPageChecksumVerified(ptr, val)
						}
					}
					dst[i] = val
					if i < len(cacheHitsOut) {
						cacheHitsOut[i] = true
					}
					cacheHits++
					continue
				}
				// Unverified cache entry under IntegrityVerify: treat as miss so
				// record CRC + leaf page CRC verification is never bypassed.
				hadUnverifiedCacheEntry[i] = true
			}
		}
		missOrder[missCount] = uint8(i)
		missCount++
	}

	if missCount == 0 {
		return cacheHits, nil
	}

	// Explicitly pre-sort miss pointers by (FileID, Offset, RecordLength, SubIndex)
	// via a zero-alloc stack [32]uint8 insertion sort. valuelog.Set's
	// ReadUnsafeAppendBatchWithWindow intentionally skips internal sorting when
	// len(ptrs) <= 2 or sameFileNonIncreasing == true; pre-sorting here guarantees
	// strictly non-decreasing physical I/O and 1 decode per shared grouped frame
	// for all miss sizes >= 2.
	for i := 1; i < missCount; i++ {
		keyIdx := missOrder[i]
		keyPtr := ptrs[keyIdx]
		j := i - 1
		for j >= 0 && compareLeafLogPtrPhysical(keyPtr, ptrs[missOrder[j]]) < 0 {
			missOrder[j+1] = missOrder[j]
			j--
		}
		missOrder[j+1] = keyIdx
	}

	var sortedPtrsBuf [leafBatchReaderWindowMax]page.ValuePtr
	var sortedDstBuf [leafBatchReaderWindowMax][]byte
	sortedPtrs := sortedPtrsBuf[:missCount]
	sortedDst := sortedDstBuf[:missCount]
	for i := 0; i < missCount; i++ {
		slot := missOrder[i]
		sortedPtrs[i] = ptrs[slot].ValuePtr()
		if dst[slot] != nil {
			sortedDst[i] = dst[slot][:0]
		}
	}

	sortedVals, err := readSortedLeafBatchMisses(fallback, sortedPtrs, sortedDst)
	if err != nil {
		return 0, err
	}
	if len(sortedVals) != missCount {
		return 0, fmt.Errorf("treedb: leaf batch fallback returned %d pages for %d pointers", len(sortedVals), missCount)
	}

	for i := 0; i < missCount; i++ {
		slot := missOrder[i]
		ptr := ptrs[slot]
		pageBytes := sortedVals[i]
		if err := verifyLeafLogPageChecksum(ptr, pageBytes, verifyChecksum); err != nil {
			return 0, err
		}
		dst[slot] = pageBytes
		if cacheEnabled {
			if hadUnverifiedCacheEntry[slot] {
				if recordVerifiedOnMiss && verifyChecksum {
					if cache.markRecordChecksumVerifiedWithLockPolicy(ptr, pageBytes, true) {
						cache.markCopiedPageChecksumVerified(ptr, pageBytes)
					}
				}
			} else if cache.storeReadMiss(ptr, pageBytes, recordVerifiedOnMiss) {
				if recordVerifiedOnMiss && verifyChecksum {
					cache.markCopiedPageChecksumVerified(ptr, pageBytes)
				}
			}
		}
	}

	return cacheHits, nil
}

func readSortedLeafBatchMisses(fallback any, sortedPtrs []page.ValuePtr, sortedDst [][]byte) ([][]byte, error) {
	if vr, ok := fallback.(valueReader); ok {
		if vr.vlogs == nil {
			return nil, errors.New("treedb: missing value-log reader")
		}
		fallback = vr.vlogs
	} else if vr, ok := fallback.(*valueReader); ok {
		if vr == nil || vr.vlogs == nil {
			return nil, errors.New("treedb: missing value-log reader")
		}
		fallback = vr.vlogs
	}

	if mgr, ok := fallback.(*valuelog.Manager); ok {
		if set := mgr.CurrentSetNoRefresh(); set != nil {
			allInSet := true
			var lastFileID uint32
			for i, ptr := range sortedPtrs {
				if i == 0 || ptr.FileID != lastFileID {
					if _, exists := set.Files[ptr.FileID]; !exists {
						allInSet = false
						break
					}
					lastFileID = ptr.FileID
				}
			}
			if allInSet {
				win := acquireLeafBatchReadAheadWindow()
				defer releaseLeafBatchReadAheadWindow(win)
				defer func() { _ = mgr.Release(set) }()
				return set.ReadUnsafeAppendBatchWithWindow(sortedPtrs, sortedDst, win)
			}
			_ = mgr.Release(set)
		}
		return mgr.ReadUnsafeAppendBatch(sortedPtrs, sortedDst)
	}

	if winBatcher, ok := fallback.(unsafeAppendBatchWindowReader); ok {
		win := acquireLeafBatchReadAheadWindow()
		defer releaseLeafBatchReadAheadWindow(win)
		if _, isSnap := fallback.(snapshotLogs); isSnap {
			win.EnableSnapshotFrameReuse()
		}
		return winBatcher.ReadUnsafeAppendBatchWithWindow(sortedPtrs, sortedDst, win)
	}

	if batcher, ok := fallback.(unsafeAppendBatchReader); ok {
		return batcher.ReadUnsafeAppendBatch(sortedPtrs, sortedDst)
	}

	if toReader, ok := fallback.(unsafeToReader); ok {
		for i, ptr := range sortedPtrs {
			val, usedDst, err := toReader.ReadUnsafeTo(ptr, sortedDst[i])
			if err != nil {
				return nil, err
			}
			if usedDst {
				sortedDst[i] = val
			} else if cap(sortedDst[i]) >= len(val) {
				sortedDst[i] = append(sortedDst[i][:0], val...)
			} else {
				sortedDst[i] = val
			}
		}
		return sortedDst, nil
	}

	if unsafeReader, ok := fallback.(interface {
		ReadUnsafe(ptr page.ValuePtr) ([]byte, error)
	}); ok {
		for i, ptr := range sortedPtrs {
			val, err := unsafeReader.ReadUnsafe(ptr)
			if err != nil {
				return nil, err
			}
			if cap(sortedDst[i]) >= len(val) {
				sortedDst[i] = append(sortedDst[i][:0], val...)
			} else {
				sortedDst[i] = val
			}
		}
		return sortedDst, nil
	}

	return nil, errors.New("treedb: unsupported leaf batch fallback reader")
}

func compareLeafLogPtrPhysical(a, b page.LeafLogPtr) int {
	fa, fb := a.ValueLogFileID(), b.ValueLogFileID()
	if fa != fb {
		if fa < fb {
			return -1
		}
		return 1
	}
	if a.Offset != b.Offset {
		if a.Offset < b.Offset {
			return -1
		}
		return 1
	}
	la, lb := a.RecordLength(), b.RecordLength()
	if la != lb {
		if la < lb {
			return -1
		}
		return 1
	}
	if a.SubIndex != b.SubIndex {
		if a.SubIndex < b.SubIndex {
			return -1
		}
		return 1
	}
	return 0
}

func verifyLeafLogPageChecksum(ptr page.LeafLogPtr, leafBytes []byte, verifyChecksum bool) error {
	if len(leafBytes) != page.PageSize {
		return fmt.Errorf("treedb: leaf-log page has invalid size %d ptr=(file=%d off=%d sub=%d)", len(leafBytes), ptr.FileID, ptr.Offset, ptr.SubIndex)
	}
	n := node.NewNodeView(leafBytes)
	if n.Type() != page.PageTypeLeaf {
		return fmt.Errorf("treedb: leaf-log page has invalid type %d ptr=(file=%d off=%d sub=%d)", n.Type(), ptr.FileID, ptr.Offset, ptr.SubIndex)
	}
	if verifyChecksum && !page.VerifyChecksumNonMutating(leafBytes) {
		return fmt.Errorf("treedb: checksum mismatch on leaf-log ref file=%d offset=%d sub=%d: %w", ptr.FileID, ptr.Offset, ptr.SubIndex, valuelog.ErrCorrupt)
	}
	return nil
}
