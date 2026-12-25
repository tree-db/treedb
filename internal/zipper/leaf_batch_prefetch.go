package zipper

import (
	"bytes"
	"fmt"
	"sync"

	"treedb.dev/engine/batch"
	"treedb.dev/engine/page"
	"treedb.dev/internal/node"
)

const zipperLeafPrefetchWindow = 32

// LeafPageBatchReader is an optional batch read fast path for LeafPageReader
// implementations that can resolve multiple outer-leaf pointers in a single
// physical-order-coalesced call while preserving caller pointer order.
//
// Each dst[i] may be a caller-provided 4 KiB scratch buffer (len 0,
// cap >= page.PageSize). Implementations populate pages[i] with the resolved
// 4 KiB leaf page for ptrs[i] (reusing dst[i] when possible), set
// cacheHitsOut[i] = true for each caller position satisfied from the reader's
// internal leaf-page cache when len(cacheHitsOut) >= len(ptrs), and return the
// total cacheHits count.
type LeafPageBatchReader interface {
	ReadLeafPagesBatchTo(ptrs []page.LeafLogPtr, dst [][]byte, cacheHitsOut []bool) (pages [][]byte, cacheHits int, err error)
}

// LeafPageBatchViewReader is an optional checksum-policy-aware zero-copy view
// fast path for bounded-window batch prefetching. Implementations validate the
// 4 KiB leaf-page checksum (skipping redundant re-verification only when both
// record and page checksums were already verified) while preserving resident
// write-origin cache visibility before segment flush.
type LeafPageBatchViewReader interface {
	ReadLeafPageUnsafeViewForBatch(ptr page.LeafLogPtr) (data []byte, lease LeafPageViewLease, hit bool, err error)
}

type preloadedLeafEntry struct {
	node       node.Node
	scratch    []byte
	scratchRef bool
	viewLease  LeafPageViewLease
	source     zipperNodeLoadSource
	valid      bool
}

type leafPrefetchWindow struct {
	entries    [zipperLeafPrefetchWindow]preloadedLeafEntry
	indices    [zipperLeafPrefetchWindow]int
	count      int
	nextCursor int
	scratchCtx *mergeScratch

	missSlots     [zipperLeafPrefetchWindow]int
	missPtrs      [zipperLeafPrefetchWindow]page.LeafLogPtr
	missDst       [zipperLeafPrefetchWindow][]byte
	missCacheHits [zipperLeafPrefetchWindow]bool
}

var leafPrefetchWindowPool = sync.Pool{
	New: func() any {
		return &leafPrefetchWindow{}
	},
}

func acquireLeafPrefetchWindow() *leafPrefetchWindow {
	w := leafPrefetchWindowPool.Get().(*leafPrefetchWindow)
	w.count = 0
	w.nextCursor = 0
	w.scratchCtx = nil
	return w
}

func releaseLeafPrefetchWindow(w *leafPrefetchWindow) {
	if w == nil {
		return
	}
	w.ReleaseRemaining()
	leafPrefetchWindowPool.Put(w)
}

func (z *Zipper) canBatchPrefetchLeafLog() bool {
	if z == nil || z.leafPageReader == nil || (z.outerLeavesInValueLog && z.leafRefCacheActive.Load()) {
		return false
	}
	_, ok := z.leafPageReader.(LeafPageBatchReader)
	return ok
}

// ReleaseRemaining unconditionally releases every unconsumed LeafPageViewLease
// and pooled 4 KiB scratch buffer currently held by the window. It is safe to
// call multiple times and should be paired with defer on every window consumer
// so mid-window validation or merge errors never leak leases or scratch buffers.
func (w *leafPrefetchWindow) ReleaseRemaining() {
	if w == nil {
		return
	}
	for i := 0; i < w.count; i++ {
		entry := &w.entries[i]
		if !entry.valid {
			continue
		}
		if entry.viewLease != nil {
			entry.viewLease.ReleaseLeafLogPageView()
		}
		if entry.scratchRef && entry.scratch != nil {
			releaseLeafPageScratch(w.scratchCtx, entry.scratch)
		}
		*entry = preloadedLeafEntry{}
	}
	clear(w.missDst[:])
	w.count = 0
	w.nextCursor = 0
	w.scratchCtx = nil
}

func (w *leafPrefetchWindow) empty() bool {
	return w == nil || w.nextCursor >= w.count
}

func (w *leafPrefetchWindow) preload(z *Zipper, ptrs []page.LeafLogPtr, indices []int, scratchCtx *mergeScratch) error {
	if w == nil {
		return nil
	}
	w.ReleaseRemaining()
	if len(ptrs) == 0 {
		return nil
	}
	if len(ptrs) > zipperLeafPrefetchWindow || len(ptrs) != len(indices) {
		return fmt.Errorf("zipper: invalid leaf prefetch window size ptrs=%d indices=%d", len(ptrs), len(indices))
	}
	if z == nil || z.leafPageReader == nil {
		return fmt.Errorf("zipper: missing leaf page reader")
	}
	batchReader, ok := z.leafPageReader.(LeafPageBatchReader)
	if !ok {
		return fmt.Errorf("zipper: leaf page reader does not implement LeafPageBatchReader")
	}
	batchViewReader, hasBatchViewReader := z.leafPageReader.(LeafPageBatchViewReader)
	var viewReader LeafPageUnsafeViewReader
	hasViewReader := false
	if !hasBatchViewReader {
		viewReader, hasViewReader = z.leafPageReader.(LeafPageUnsafeViewReader)
	}

	w.scratchCtx = scratchCtx
	w.count = len(ptrs)
	w.nextCursor = 0

	var leasedViewPtrs [zipperLeafPrefetchWindow]page.LeafLogPtr
	leasedViewCount := 0
	missCount := 0
	for i, ptr := range ptrs {
		w.indices[i] = indices[i]
		if hasBatchViewReader || hasViewReader {
			// Guard against acquiring a second RLock lease on the same LeafLogPtr
			// within one window (defensive corrupt-DAG hardening): fall through
			// to the scratch-copy batch path for duplicate pointers.
			dupView := false
			for k := 0; k < leasedViewCount; k++ {
				prev := leasedViewPtrs[k]
				if prev.FileID == ptr.FileID && prev.Offset == ptr.Offset && prev.SubIndex == ptr.SubIndex {
					dupView = true
					break
				}
			}
			if !dupView {
				var (
					data  []byte
					lease LeafPageViewLease
					hit   bool
					err   error
				)
				if hasBatchViewReader {
					data, lease, hit, err = batchViewReader.ReadLeafPageUnsafeViewForBatch(ptr)
				} else {
					data, lease, hit, err = viewReader.ReadUnsafeView(ptr.ValuePtr())
				}
				if err != nil {
					if lease != nil {
						lease.ReleaseLeafLogPageView()
					}
					w.ReleaseRemaining()
					return err
				}
				if hit {
					n, err := validateLoadedLeafLogNodeFrom("leaf-page reader cache", data)
					if err != nil {
						if lease != nil {
							lease.ReleaseLeafLogPageView()
						}
						w.ReleaseRemaining()
						return fmt.Errorf("%w ptr=(file=%d off=%d len=0x%08x sub=%d)", err, ptr.FileID, ptr.Offset, ptr.RecordLengthHint, ptr.SubIndex)
					}
					w.entries[i] = preloadedLeafEntry{
						node:      n,
						viewLease: lease,
						source:    zipperNodeLoadLeafLogCache,
						valid:     true,
					}
					leasedViewPtrs[leasedViewCount] = ptr
					leasedViewCount++
					continue
				}
			}
		}

		buf := acquireLeafPageScratch(scratchCtx)
		w.missSlots[missCount] = i
		w.missPtrs[missCount] = ptr
		w.missDst[missCount] = buf[:0]
		// Register ownership immediately so any later error inside preload
		// unwinds every acquired scratch buffer via ReleaseRemaining.
		w.entries[i] = preloadedLeafEntry{
			scratch:    buf,
			scratchRef: true,
			valid:      true,
		}
		missCount++
	}

	if missCount == 0 {
		return nil
	}

	clear(w.missCacheHits[:missCount])
	pages, cacheHits, err := batchReader.ReadLeafPagesBatchTo(w.missPtrs[:missCount], w.missDst[:missCount], w.missCacheHits[:missCount])
	if err != nil {
		w.ReleaseRemaining()
		return err
	}
	if len(pages) != missCount {
		w.ReleaseRemaining()
		return fmt.Errorf("zipper: leaf batch reader returned %d pages for %d pointers", len(pages), missCount)
	}
	markedHits := 0
	for j := 0; j < missCount; j++ {
		if w.missCacheHits[j] {
			markedHits++
		}
	}
	fallbackRemainingCacheHits := 0
	if markedHits == 0 && cacheHits > 0 {
		fallbackRemainingCacheHits = cacheHits
		if fallbackRemainingCacheHits > missCount {
			fallbackRemainingCacheHits = missCount
		}
	}
	for j := 0; j < missCount; j++ {
		slot := w.missSlots[j]
		ptr := w.missPtrs[j]
		data := pages[j]
		entry := &w.entries[slot]
		buf := entry.scratch
		usedScratch := len(data) > 0 && cap(buf) == page.PageSize && &data[0] == &buf[:1][0]
		isCacheHit := w.missCacheHits[j]
		if !isCacheHit && fallbackRemainingCacheHits > 0 {
			isCacheHit = true
			fallbackRemainingCacheHits--
		}
		source := zipperNodeLoadLeafLogScratch
		sourceLabel := "leaf-page reader scratch"
		if isCacheHit {
			source = zipperNodeLoadLeafLogCache
			sourceLabel = "leaf-page reader cache"
		} else if !usedScratch {
			source = zipperNodeLoadLeafLogView
			sourceLabel = "leaf-page reader view"
		}
		if !usedScratch && entry.scratchRef {
			releaseLeafPageScratch(scratchCtx, buf)
			entry.scratch = nil
			entry.scratchRef = false
		}
		n, valErr := validateLoadedLeafLogNodeFrom(sourceLabel, data)
		if valErr != nil {
			w.ReleaseRemaining()
			return fmt.Errorf("%w ptr=(file=%d off=%d len=0x%08x sub=%d)", valErr, ptr.FileID, ptr.Offset, ptr.RecordLengthHint, ptr.SubIndex)
		}
		entry.node = n
		entry.source = source
	}
	clear(w.missDst[:missCount])
	clear(w.missCacheHits[:missCount])
	return nil
}

func (w *leafPrefetchWindow) hasIndex(idx int) bool {
	if w == nil || w.nextCursor >= w.count {
		return false
	}
	return w.indices[w.nextCursor] == idx && w.entries[w.nextCursor].valid
}

func (w *leafPrefetchWindow) take(idx int) (preloadedLeafEntry, bool) {
	if !w.hasIndex(idx) {
		return preloadedLeafEntry{}, false
	}
	entry := w.entries[w.nextCursor]
	w.entries[w.nextCursor] = preloadedLeafEntry{}
	w.nextCursor++
	if w.nextCursor == w.count {
		w.count = 0
		w.nextCursor = 0
		w.scratchCtx = nil
	}
	return entry, true
}

func collectSerialInternalLeafPrefetchWindow(
	oldNode *node.Node,
	count uint16,
	copyKeys bool,
	eagerMalformedCheck bool,
	high []byte,
	ops []batch.Entry,
	ranges []batch.DeleteRange,
	curIdx uint16,
	curChild page.ChildRef,
	nextKey []byte,
	nextChild page.ChildRef,
	nextOpIdx int,
	ptrs []page.LeafLogPtr,
	indices []int,
) int {
	if len(ptrs) == 0 || len(indices) == 0 || curChild.Kind != page.ChildRefLeafLog {
		return 0
	}
	ptrs[0] = curChild.Log
	indices[0] = int(curIdx)
	collected := 1
	limit := len(ptrs)
	if len(indices) < limit {
		limit = len(indices)
	}
	if curIdx+1 >= count || limit <= 1 {
		return collected
	}

	var scanKeyStack [256]byte
	scanKey := nextKey
	scanChild := nextChild
	scanOpIdx := nextOpIdx
	hasRanges := len(ranges) > 0

	for j := curIdx + 1; j < count && collected < limit; j++ {
		if !hasRanges && scanOpIdx >= len(ops) {
			break
		}
		lowKey := scanKey
		if copyKeys && hasRanges {
			lowKey = append(scanKeyStack[:0], scanKey...)
		}

		var (
			scanEndKey    []byte
			scanNextKey   []byte
			scanNextChild page.ChildRef
		)
		if j+1 < count {
			var err error
			scanNextKey, scanNextChild, err = oldNode.GetInternalEntryRefView(j + 1)
			if err != nil {
				break
			}
			if scanNextKey == nil {
				scanNextKey = []byte{}
			}
			if len(scanNextKey) == 0 && !eagerMalformedCheck {
				break
			}
			scanEndKey = scanNextKey
		}

		startOpIdx := scanOpIdx
		for scanOpIdx < len(ops) {
			if scanEndKey == nil || bytes.Compare(ops[scanOpIdx].Key, scanEndKey) < 0 {
				scanOpIdx++
				continue
			}
			break
		}
		dirty := scanOpIdx > startOpIdx
		if !dirty && hasRanges {
			childHigh := high
			if scanEndKey != nil && (high == nil || bytes.Compare(scanEndKey, high) < 0) {
				childHigh = scanEndKey
			}
			if len(deleteRangesForSpan(ranges, lowKey, childHigh)) > 0 {
				dirty = true
			}
		}
		if dirty && scanChild.Kind == page.ChildRefLeafLog {
			ptrs[collected] = scanChild.Log
			indices[collected] = int(j)
			collected++
		}
		scanKey = scanNextKey
		scanChild = scanNextChild
	}
	return collected
}

func collectChildWorkLeafPrefetchWindow(children []childWork, start, end int, ptrs []page.LeafLogPtr, indices []int) int {
	limit := len(ptrs)
	if len(indices) < limit {
		limit = len(indices)
	}
	collected := 0
	for i := start; i < end && collected < limit; i++ {
		if len(children[i].ops) == 0 || children[i].child.Kind != page.ChildRefLeafLog {
			continue
		}
		ptrs[collected] = children[i].child.Log
		indices[collected] = i
		collected++
	}
	return collected
}

func collectSpanLeafPrefetchWindow(spans []ReadOnlyLeafSpan, start, end int, ptrs []page.LeafLogPtr, indices []int) int {
	limit := len(ptrs)
	if len(indices) < limit {
		limit = len(indices)
	}
	collected := 0
	for i := start; i < end && collected < limit; i++ {
		if spans[i].Ref.Kind != page.ChildRefLeafLog {
			continue
		}
		ptrs[collected] = spans[i].Ref.Log
		indices[collected] = i
		collected++
	}
	return collected
}

type childWorkRange struct {
	start int
	end   int
}

func buildParallelChildWorkRanges(children []childWork, activeLeafLog int, maxParallel int, out []childWorkRange) []childWorkRange {
	out = out[:0]
	if len(children) == 0 {
		return out
	}
	targetRanges := maxParallel
	if activeLeafLog >= 2 {
		// Ensure each worker range owns at least 2 dirty ChildRefLeafLog
		// children when batch prefetching so shared grouped frames are decoded
		// once per worker range instead of once per single-leaf task.
		maxBatchRanges := activeLeafLog / 2
		if maxBatchRanges < 1 {
			maxBatchRanges = 1
		}
		if targetRanges > maxBatchRanges {
			targetRanges = maxBatchRanges
		}
	}
	if targetRanges <= 1 {
		return append(out, childWorkRange{start: 0, end: len(children)})
	}

	perRange := (activeLeafLog + targetRanges - 1) / targetRanges
	if perRange < 2 {
		perRange = 2
	}
	start := 0
	leafCount := 0
	for i := 0; i < len(children); i++ {
		if len(children[i].ops) > 0 && children[i].child.Kind == page.ChildRefLeafLog {
			leafCount++
		}
		if leafCount >= perRange && len(out)+1 < targetRanges {
			out = append(out, childWorkRange{start: start, end: i + 1})
			start = i + 1
			leafCount = 0
		}
	}
	if start < len(children) {
		out = append(out, childWorkRange{start: start, end: len(children)})
	}
	return out
}
