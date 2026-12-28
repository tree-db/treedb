package db

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"

	"treedb.dev/engine/page"
	"treedb.dev/internal/node"
	"treedb.dev/internal/valuelog"
)

// leafGenerationPackCoalesceDisabled allows A/B benchmarks and regression tests
// to compare stock 1-to-1 leaf-generation packing against sparse outer-leaf
// coalescing.
var leafGenerationPackCoalesceDisabled atomic.Bool

// leafGenerationCoalesceReadBatchHook allows regression tests to observe
// exactly which LeafLogPtrs planHeight1InternalCoalescing reads.
var leafGenerationCoalesceReadBatchHook struct {
	mu sync.Mutex
	fn func(ptrs []page.LeafLogPtr)
}

func registerLeafGenerationCoalesceReadBatchHook(fn func(ptrs []page.LeafLogPtr)) func() {
	leafGenerationCoalesceReadBatchHook.mu.Lock()
	prev := leafGenerationCoalesceReadBatchHook.fn
	leafGenerationCoalesceReadBatchHook.fn = fn
	leafGenerationCoalesceReadBatchHook.mu.Unlock()
	return func() {
		leafGenerationCoalesceReadBatchHook.mu.Lock()
		leafGenerationCoalesceReadBatchHook.fn = prev
		leafGenerationCoalesceReadBatchHook.mu.Unlock()
	}
}

// SetLeafGenerationPackCoalesceDisabledForTest toggles sparse outer-leaf
// coalescing during LeafGenerationPack for A/B benchmarks and tests.
func SetLeafGenerationPackCoalesceDisabledForTest(disabled bool) func() {
	prev := leafGenerationPackCoalesceDisabled.Swap(disabled)
	return func() {
		leafGenerationPackCoalesceDisabled.Store(prev)
	}
}

const (
	// outerLeafCoalesceSparseFreeSpaceThreshold marks outer leaves strictly
	// below ~66.7% full (more than 1/3 free) as sparse candidates for coalescing,
	// so runs of 50-65%-full leaves (e.g. after 04A balanced splits + pruning)
	// pack into ~90-95%-full leaves while already-dense >=67% leaves pass
	// through with zero decode/re-encode overhead.
	outerLeafCoalesceSparseFreeSpaceThreshold = page.PageSize / 3
	// outerLeafCoalesceMergeSlackBytes is the safety margin when checking if
	// a sparse leaf and an adjacent >=67%-full leaf can fit into a single page.
	outerLeafCoalesceMergeSlackBytes = 256
)

type coalescedLeafEmit struct {
	rawPage     []byte
	profile     leafPackEncodingProfile
	passthrough bool
	pooledPage  bool
	oldPtr      page.LeafLogPtr
	targetNode  *prepackedHeight1Node
	targetSlot  int
}

type coalesceEmitPoolHookFuncs struct {
	onAcquire func(buf *[page.PageSize]byte)
	onRelease func(buf *[page.PageSize]byte)
}

var coalesceEmitPoolTestHook atomic.Pointer[coalesceEmitPoolHookFuncs]

func registerCoalesceEmitPoolTestHook(onAcquire, onRelease func(buf *[page.PageSize]byte)) func() {
	prev := coalesceEmitPoolTestHook.Swap(&coalesceEmitPoolHookFuncs{
		onAcquire: onAcquire,
		onRelease: onRelease,
	})
	return func() {
		coalesceEmitPoolTestHook.Store(prev)
	}
}

var coalesceEmitPagePool = sync.Pool{
	New: func() any {
		return new([page.PageSize]byte)
	},
}

func acquireCoalesceEmitPage(size int) ([]byte, bool) {
	if size > 0 && size <= page.PageSize {
		buf := coalesceEmitPagePool.Get().(*[page.PageSize]byte)
		if h := coalesceEmitPoolTestHook.Load(); h != nil && h.onAcquire != nil {
			h.onAcquire(buf)
		}
		return buf[:size:page.PageSize], true
	}
	return make([]byte, size), false
}

func releaseCoalescePageBuf(raw []byte, pooled bool) {
	if pooled && cap(raw) == page.PageSize {
		buf := (*[page.PageSize]byte)(raw[:page.PageSize])
		if h := coalesceEmitPoolTestHook.Load(); h != nil && h.onRelease != nil {
			h.onRelease(buf)
		}
		coalesceEmitPagePool.Put(buf)
	}
}

func releaseCoalescePageBufs(pages [][]byte, pooled []bool) {
	for i := range pages {
		isPooled := i < len(pooled) && pooled[i]
		releaseCoalescePageBuf(pages[i], isPooled)
		pages[i] = nil
	}
}

func releaseCoalesceEmit(em *coalescedLeafEmit) {
	if em == nil {
		return
	}
	raw := em.rawPage
	pooled := em.pooledPage
	em.rawPage = nil
	em.pooledPage = false
	releaseCoalescePageBuf(raw, pooled)
}

func releaseCoalesceEmitSlice(emits []coalescedLeafEmit) {
	for i := range emits {
		releaseCoalesceEmit(&emits[i])
	}
}

const (
	leafPackMaxRetainedCoalesceRunCap     = 4096
	leafPackMaxRetainedCoalesceEntriesCap = 4096
	leafPackMaxRetainedKeySlabBytes       = 256 << 10
	leafPackMaxPooledH1Nodes              = 64
)

type coalesceProbeRay struct {
	start int
	dir   int // -1 left, +1 right
	count int
}

type prepackedHeight1Node struct {
	id           uint64
	entries      []internalRewriteEntry
	keySlab      []byte
	pendingCount int
	planned      bool
	changed      bool
}

func reuseZeroSlice[T any](buf []T, n int) []T {
	if cap(buf) < n {
		return make([]T, n)
	}
	buf = buf[:n]
	clear(buf)
	return buf
}

func reuseCapSlice[T any](buf []T, n int) []T {
	if cap(buf) < n {
		return make([]T, 0, n)
	}
	return buf[:0]
}

func trimScratchSlice[T any](buf []T, maxCap int) []T {
	if cap(buf) > maxCap {
		return nil
	}
	return buf[:0]
}

func (c *leafRefRewriteCtx) acquireCoalesceKeySlab(count int) []byte {
	if n := len(c.coalesceKeySlabPool); n > 0 {
		slab := c.coalesceKeySlabPool[n-1]
		c.coalesceKeySlabPool[n-1] = nil
		c.coalesceKeySlabPool = c.coalesceKeySlabPool[:n-1]
		return slab[:0]
	}
	wantCap := count * 64
	if wantCap < page.PageSize {
		wantCap = page.PageSize
	}
	return make([]byte, 0, wantCap)
}

func (c *leafRefRewriteCtx) releaseCoalesceKeySlab(slab []byte) {
	if cap(slab) == 0 || cap(slab) > leafPackMaxRetainedKeySlabBytes || len(c.coalesceKeySlabPool) >= leafPackMaxPooledH1Nodes {
		return
	}
	c.coalesceKeySlabPool = append(c.coalesceKeySlabPool, slab[:0])
}

func (c *leafRefRewriteCtx) acquirePrepackedHeight1Node(entryCap int) *prepackedHeight1Node {
	var h1 *prepackedHeight1Node
	if n := len(c.coalesceH1Pool); n > 0 {
		h1 = c.coalesceH1Pool[n-1]
		c.coalesceH1Pool[n-1] = nil
		c.coalesceH1Pool = c.coalesceH1Pool[:n-1]
	} else {
		h1 = &prepackedHeight1Node{}
	}
	if entryCap > 0 {
		if n := len(c.coalesceEntriesPool); n > 0 {
			entries := c.coalesceEntriesPool[n-1]
			c.coalesceEntriesPool[n-1] = nil
			c.coalesceEntriesPool = c.coalesceEntriesPool[:n-1]
			if cap(entries) >= entryCap {
				h1.entries = entries[:0]
			} else {
				h1.entries = make([]internalRewriteEntry, 0, entryCap)
			}
		} else {
			h1.entries = make([]internalRewriteEntry, 0, entryCap)
		}
	}
	return h1
}

func (c *leafRefRewriteCtx) releasePrepackedHeight1Node(h1 *prepackedHeight1Node) {
	if h1 == nil {
		return
	}
	if h1.entries != nil {
		clear(h1.entries)
		if cap(h1.entries) <= leafPackMaxRetainedCoalesceEntriesCap && len(c.coalesceEntriesPool) < leafPackMaxPooledH1Nodes {
			c.coalesceEntriesPool = append(c.coalesceEntriesPool, h1.entries[:0])
		}
	}
	if h1.keySlab != nil {
		c.releaseCoalesceKeySlab(h1.keySlab)
	}
	*h1 = prepackedHeight1Node{}
	if len(c.coalesceH1Pool) < leafPackMaxPooledH1Nodes {
		c.coalesceH1Pool = append(c.coalesceH1Pool, h1)
	}
}

func leafPageUsedBytes(freeSpace int) int {
	used := page.PageSize - freeSpace
	if used < 0 {
		return 0
	}
	return used
}

// packSparseLeafGroup packs all entries from rawPages (in strictly ascending
// key order) into dense 4 KiB leaf pages using reserveBytes=0. It returns the
// packed 4 KiB page buffers and per-page separator keys (index 0 is nil so the
// caller supplies the group's original left separator).
func (c *leafRefRewriteCtx) packSparseLeafGroup(rawPages [][]byte) ([][]byte, [][]byte, error) {
	pages, _, seps, err := c.packSparseLeafGroupPages(rawPages, false)
	return pages, seps, err
}

func (c *leafRefRewriteCtx) packSparseLeafGroupPages(rawPages [][]byte, usePool bool) ([][]byte, []bool, [][]byte, error) {
	if len(rawPages) == 0 {
		return nil, nil, nil, nil
	}
	entryRevisions := false
	for _, raw := range rawPages {
		if len(raw) != page.PageSize {
			return nil, nil, nil, fmt.Errorf("leaf coalesce: invalid leaf page size %d", len(raw))
		}
		src := node.NewNodeView(raw)
		if src.Type() != page.PageTypeLeaf {
			return nil, nil, nil, fmt.Errorf("leaf coalesce: unexpected page type %d", src.Type())
		}
		if src.LeafEntryRevisionsEnabled() {
			entryRevisions = true
		}
	}

	opts := node.BuilderOptions{
		LeafPrefixCompression: c.db != nil && c.db.leafPrefixCompression,
		LeafColumnar:          c.db != nil && c.db.indexColumnarLeaves,
		PackedValuePtr:        c.db != nil && c.db.indexPackedValuePtr,
		EntryRevisions:        entryRevisions,
	}
	useShortestSep := c.db != nil && c.db.indexShortestSeparators

	var (
		outPages    [][]byte
		outPooled   []bool
		outSeps     [][]byte
		curBuf      []byte
		curPooled   bool
		curBuilder  *node.Builder
		prevLastKey []byte
		keyScratch  []byte
	)

	cleanupOnErr := func() {
		if curBuf != nil {
			releaseCoalescePageBuf(curBuf, curPooled)
			curBuf = nil
			curPooled = false
		}
		releaseCoalescePageBufs(outPages, outPooled)
	}
	startPage := func(sep []byte) {
		if usePool {
			curBuf, curPooled = acquireCoalesceEmitPage(page.PageSize)
			if curPooled {
				clear(curBuf)
			}
		} else {
			curBuf = make([]byte, page.PageSize)
			curPooled = false
		}
		curBuilder = node.NewBuilderWithOptions(curBuf, page.PageTypeLeaf, opts)
		curBuilder.SetPageID(0)
		outSeps = append(outSeps, sep)
	}
	finishPage := func() {
		if curBuilder == nil || curBuilder.Count() == 0 {
			if curBuf != nil {
				releaseCoalescePageBuf(curBuf, curPooled)
				curBuf = nil
				curPooled = false
			}
			curBuilder = nil
			return
		}
		curBuilder.FinishNoNode()
		outPages = append(outPages, curBuf)
		outPooled = append(outPooled, curPooled)
		curBuilder = nil
		curBuf = nil
		curPooled = false
	}

	for _, raw := range rawPages {
		src := node.NewNodeView(raw)
		src.SetKeyScratch(keyScratch)
		nEntries := src.Count()
		for ei := uint16(0); ei < nEntries; ei++ {
			k, v, ptr, flags, rev, err := src.GetLeafEntryViewWithRevision(ei)
			if err != nil {
				keyScratch = src.TakeKeyScratch()
				cleanupOnErr()
				return nil, nil, nil, err
			}
			if flags&node.FlagPointer != 0 {
				v = nil
			}
			if curBuilder == nil {
				startPage(nil)
			}
			err = curBuilder.TryAddLeafEntryWithRevisionReserve(k, v, flags, ptr, rev, 0)
			if errors.Is(err, node.ErrNodeFull) {
				if curBuilder.Count() == 0 {
					keyScratch = src.TakeKeyScratch()
					cleanupOnErr()
					return nil, nil, nil, fmt.Errorf("leaf coalesce: single entry exceeds empty leaf page (key_len=%d val_len=%d flags=%d)", len(k), len(v), flags)
				}
				finishPage()
				var sep []byte
				if useShortestSep && len(prevLastKey) > 0 && bytes.Compare(prevLastKey, k) < 0 {
					sep = node.ShortestSeparator(prevLastKey, k)
				} else {
					sep = append([]byte(nil), k...)
				}
				startPage(sep)
				if err := curBuilder.TryAddLeafEntryWithRevisionReserve(k, v, flags, ptr, rev, 0); err != nil {
					keyScratch = src.TakeKeyScratch()
					cleanupOnErr()
					return nil, nil, nil, fmt.Errorf("leaf coalesce: retry add on fresh leaf failed: %w", err)
				}
			} else if err != nil {
				keyScratch = src.TakeKeyScratch()
				cleanupOnErr()
				return nil, nil, nil, err
			}
			prevLastKey = append(prevLastKey[:0], k...)
		}
		keyScratch = src.TakeKeyScratch()
	}
	finishPage()
	if len(outPages) == 0 {
		outSeps = nil
	}
	return outPages, outPooled, outSeps, nil
}

// buildEmptyCoalescedLeafPage builds a valid empty checksummed 4 KiB leaf page.
func (c *leafRefRewriteCtx) buildEmptyCoalescedLeafPage() []byte {
	opts := node.BuilderOptions{
		LeafPrefixCompression: c.db != nil && c.db.leafPrefixCompression,
		LeafColumnar:          c.db != nil && c.db.indexColumnarLeaves,
		PackedValuePtr:        c.db != nil && c.db.indexPackedValuePtr,
	}
	buf := make([]byte, page.PageSize)
	b := node.NewBuilderWithOptions(buf, page.PageTypeLeaf, opts)
	b.SetPageID(0)
	b.FinishNoNode()
	return buf
}

func (c *leafRefRewriteCtx) buildEmptyCoalescedLeafEmitPage() ([]byte, bool) {
	opts := node.BuilderOptions{
		LeafPrefixCompression: c.db != nil && c.db.leafPrefixCompression,
		LeafColumnar:          c.db != nil && c.db.indexColumnarLeaves,
		PackedValuePtr:        c.db != nil && c.db.indexPackedValuePtr,
	}
	buf, pooled := acquireCoalesceEmitPage(page.PageSize)
	if pooled {
		clear(buf)
	}
	b := node.NewBuilderWithOptions(buf, page.PageTypeLeaf, opts)
	b.SetPageID(0)
	b.FinishNoNode()
	return buf, pooled
}

// effectiveLeafFrameK returns the clamped frame grouping factor k for c.
func (c *leafRefRewriteCtx) effectiveLeafFrameK() int {
	k := c.leafFrameK
	if k <= 0 {
		k = 1
	}
	if k > valuelog.MaxFrameK {
		k = valuelog.MaxFrameK
	}
	if c.writer != nil && c.writer.blockBatchMaxKLimit > 0 && k > c.writer.blockBatchMaxKLimit {
		k = c.writer.blockBatchMaxKLimit
	}
	return k
}

// buildEmitFrameRanges groups emits into full k-page frames, splitting only
// when per-source leaf encoding profiles differ.
func (c *leafRefRewriteCtx) buildEmitFrameRanges(emits []coalescedLeafEmit, k int) []leafPackFrameRange {
	if len(emits) == 0 {
		return nil
	}
	return c.buildEmitFrameRangesInto(make([]leafPackFrameRange, 0, (len(emits)+k-1)/k), emits, k)
}

func (c *leafRefRewriteCtx) buildEmitFrameRangesInto(dst []leafPackFrameRange, emits []coalescedLeafEmit, k int) []leafPackFrameRange {
	if len(emits) == 0 {
		return dst[:0]
	}
	need := (len(emits) + k - 1) / k
	if cap(dst) < need {
		dst = make([]leafPackFrameRange, 0, need)
	} else {
		dst = dst[:0]
	}
	hasPerSource := c.hasPerSourceLeafProfiles()
	for start := 0; start < len(emits); {
		end := start + k
		if end > len(emits) {
			end = len(emits)
		}
		prof := c.defaultLeafProfile
		if hasPerSource {
			prof = emits[start].profile
			if c.autoRawSinglePage && !prof.blockCompression {
				end = start + 1
			} else {
				for i := start + 1; i < end; i++ {
					if emits[i].profile != prof {
						end = i
						break
					}
				}
			}
		} else if c.autoRawSinglePage && !prof.blockCompression {
			end = start + 1
		}
		dst = append(dst, leafPackFrameRange{
			start:   start,
			end:     end,
			profile: prof,
		})
		start = end
	}
	return dst
}

const (
	coalesceInitPooledFrameBodyCap = rewriteLeafLogBatchMaxK*page.PageSize + 4096
	coalesceMaxPooledFrameBodyCap  = 256 << 10
)

type coalesceFrameBodyPoolHookFuncs struct {
	onAcquire func(bufPtr *[]byte)
	onRelease func(bufPtr *[]byte)
}

var coalesceFrameBodyPoolTestHook atomic.Pointer[coalesceFrameBodyPoolHookFuncs]

func registerCoalesceFrameBodyPoolTestHook(onAcquire, onRelease func(bufPtr *[]byte)) func() {
	prev := coalesceFrameBodyPoolTestHook.Swap(&coalesceFrameBodyPoolHookFuncs{
		onAcquire: onAcquire,
		onRelease: onRelease,
	})
	return func() {
		coalesceFrameBodyPoolTestHook.Store(prev)
	}
}

var coalesceEncodedFrameBodyPool = sync.Pool{
	New: func() any {
		buf := make([]byte, 0, coalesceInitPooledFrameBodyCap)
		return &buf
	},
}

func acquireCoalesceEncodedFrameBody() (*[]byte, []byte) {
	bufPtr := coalesceEncodedFrameBodyPool.Get().(*[]byte)
	buf := *bufPtr
	if h := coalesceFrameBodyPoolTestHook.Load(); h != nil && h.onAcquire != nil {
		h.onAcquire(bufPtr)
	}
	return bufPtr, buf[:0]
}

func releaseCoalesceEncodedFrameBody(bufPtr *[]byte) {
	if bufPtr == nil {
		return
	}
	if h := coalesceFrameBodyPoolTestHook.Load(); h != nil && h.onRelease != nil {
		h.onRelease(bufPtr)
	}
	buf := *bufPtr
	if cap(buf) == 0 || cap(buf) > coalesceMaxPooledFrameBodyCap {
		*bufPtr = nil
		return
	}
	*bufPtr = buf[:0]
	coalesceEncodedFrameBodyPool.Put(bufPtr)
}

type coalesceEncodedSubFrame struct {
	body   []byte
	bufPtr *[]byte
	start  int
	count  int
}

type coalesceEncodedFrame struct {
	body      []byte
	bufPtr    *[]byte
	start     int
	count     int
	subFrames []coalesceEncodedSubFrame
	err       error
}

// appendCoalescedLeafEmits writes emitted leaf pages to leaf_vlog in full
// k-page frames using parallel frame preparation when beneficial, and records
// all emitted LeafLogPtrs on c.
func (c *leafRefRewriteCtx) appendCoalescedLeafEmits(emits []coalescedLeafEmit) ([]page.ChildRef, error) {
	if len(emits) == 0 {
		return nil, nil
	}
	k := c.effectiveLeafFrameK()
	c.coalesceFrameRanges = c.buildEmitFrameRangesInto(c.coalesceFrameRanges, emits, k)
	frameRanges := c.coalesceFrameRanges
	numFrames := len(frameRanges)

	workers := runtime.GOMAXPROCS(0)
	maxWorkers := c.leafPackParallelMaxWorkers(16)
	if workers > maxWorkers {
		workers = maxWorkers
	}
	if workers > numFrames {
		workers = numFrames
	}
	rawCap := 0
	if c.writer != nil {
		rawCap = c.writer.blockBatchMaxRawCap
	}
	canParallel := workers > 1 &&
		c.writer != nil &&
		c.ridAlloc != nil &&
		c.writer.leafDir != "" &&
		k <= rewriteLeafLogBatchMaxK &&
		(c.maxCopiedBytes == 0 || c.copiedBytes+int64(len(emits)*page.PageSize) <= c.maxCopiedBytes)

	if canParallel {
		if c.ctx != nil {
			if err := c.ctx.Err(); err != nil {
				return nil, err
			}
		}
		startRID, err := c.ridAlloc.Reserve(len(emits))
		if err != nil {
			return nil, err
		}
		useCompact := c.writer.leafPagesUseCompactPayload()
		hasPerSource := c.hasPerSourceLeafProfiles()
		baseUseDict := c.writer.effectiveLeafBlockCompression() && c.writer.leafDictID != 0 && len(c.writer.leafDict) > 0
		leafDictID := c.writer.leafDictID
		leafDict := c.writer.leafDict
		preparers, scratches := c.ensureLeafCoalesceWorkers(workers, k, useCompact)

		if cap(c.coalesceFrames) < numFrames {
			c.coalesceFrames = make([]coalesceEncodedFrame, numFrames)
		} else {
			c.coalesceFrames = c.coalesceFrames[:numFrames]
		}
		frames := c.coalesceFrames
		for fi := range frames {
			fr := &frames[fi]
			fr.body = nil
			fr.bufPtr = nil
			fr.start = 0
			fr.count = 0
			fr.err = nil
			fr.subFrames = fr.subFrames[:0]
		}

		var wg sync.WaitGroup
		for wi := 0; wi < workers; wi++ {
			fStart := numFrames * wi / workers
			fEnd := numFrames * (wi + 1) / workers
			if fStart >= fEnd {
				continue
			}
			wg.Add(1)
			go func(workerIdx, fromFrame, toFrame int) {
				defer wg.Done()
				fp := preparers[workerIdx]
				records := scratches[workerIdx].records[:k]
				compactArena := scratches[workerIdx].compactArena[:0]
				defer func() {
					clear(records)
					scratches[workerIdx].compactArena = compactArena[:0]
				}()
				for fi := fromFrame; fi < toFrame; fi++ {
					if c.ctx != nil {
						if err := c.ctx.Err(); err != nil {
							frames[fi].err = err
							return
						}
					}
					frRange := frameRanges[fi]
					pStart := frRange.start
					pEnd := frRange.end
					frameLen := pEnd - pStart
					compactArena = compactArena[:0]
					dictID := uint64(0)
					var dict []byte
					useDict := baseUseDict
					if hasPerSource {
						applyLeafEncodingProfileToPreparer(fp, frRange.profile)
						useDict = frRange.profile.allowDict && frRange.profile.blockCompression && leafDictID != 0 && len(leafDict) > 0
					}
					if useDict {
						dictID = leafDictID
						dict = leafDict
					}
					var prepErr error
					for j := 0; j < frameLen; j++ {
						encodedLeafPage := emits[pStart+j].rawPage
						if len(encodedLeafPage) != page.PageSize {
							prepErr = fmt.Errorf("vlog-rewrite: leaf page %d has invalid size: got=%dB want=%dB", pStart+j, len(encodedLeafPage), page.PageSize)
							break
						}
						if useCompact {
							compactArena, encodedLeafPage, _, prepErr = valuelog.MaybeAppendCompactLeafLogPayloadTo(compactArena, encodedLeafPage)
							if prepErr != nil {
								break
							}
						}
						if useDict && !rewriteAllowDictForSmallPayload(encodedLeafPage) {
							useDict = false
							dictID = 0
							dict = nil
						}
						records[j] = valuelog.Record{
							RID:   startRID + uint64(pStart+j),
							Value: encodedLeafPage,
						}
					}
					if prepErr != nil {
						frames[fi].err = prepErr
						return
					}
					if rawCap > 0 && frameLen > 1 {
						firstEnd, _ := nextLeafSubBatchEnd(records[:frameLen], 0, k, rawCap)
						if firstEnd < frameLen {
							subFrames := frames[fi].subFrames[:0]
							for subStart := 0; subStart < frameLen; {
								subEnd, _ := nextLeafSubBatchEnd(records[:frameLen], subStart, k, rawCap)
								bufPtr, dst := acquireCoalesceEncodedFrameBody()
								body, _, encErr := fp.PrepareFrameInto(dst, dictID, dict, records[subStart:subEnd])
								if encErr != nil {
									releaseCoalesceEncodedFrameBody(bufPtr)
									frames[fi].subFrames = subFrames
									frames[fi].err = encErr
									return
								}
								if cap(body) <= coalesceMaxPooledFrameBodyCap {
									*bufPtr = body
								} else {
									releaseCoalesceEncodedFrameBody(bufPtr)
									bufPtr = nil
								}
								subFrames = append(subFrames, coalesceEncodedSubFrame{
									body:   body,
									bufPtr: bufPtr,
									start:  pStart + subStart,
									count:  subEnd - subStart,
								})
								subStart = subEnd
							}
							frames[fi].subFrames = subFrames
							continue
						}
					}
					bufPtr, dst := acquireCoalesceEncodedFrameBody()
					body, _, encErr := fp.PrepareFrameInto(dst, dictID, dict, records[:frameLen])
					if encErr != nil {
						releaseCoalesceEncodedFrameBody(bufPtr)
						frames[fi].err = encErr
						return
					}
					if cap(body) <= coalesceMaxPooledFrameBodyCap {
						*bufPtr = body
					} else {
						releaseCoalesceEncodedFrameBody(bufPtr)
						bufPtr = nil
					}
					fr := &frames[fi]
					fr.body = body
					fr.bufPtr = bufPtr
					fr.start = pStart
					fr.count = frameLen
				}
			}(wi, fStart, fEnd)
		}
		wg.Wait()
		defer func() {
			for fi := range frames {
				fr := &frames[fi]
				if fr.bufPtr != nil {
					releaseCoalesceEncodedFrameBody(fr.bufPtr)
					fr.bufPtr = nil
				}
				fr.body = nil
				fr.start = 0
				fr.count = 0
				fr.err = nil
				for si := range fr.subFrames {
					sub := &fr.subFrames[si]
					if sub.bufPtr != nil {
						releaseCoalesceEncodedFrameBody(sub.bufPtr)
						sub.bufPtr = nil
					}
					sub.body = nil
					sub.start = 0
					sub.count = 0
				}
				fr.subFrames = fr.subFrames[:0]
			}
		}()
		if c.ctx != nil {
			if err := c.ctx.Err(); err != nil {
				return nil, err
			}
		}
		for fi := range frames {
			if frames[fi].err != nil {
				return nil, frames[fi].err
			}
		}
		out := make([]page.ChildRef, len(emits))
		writeSub := func(body []byte, start, count int) error {
			if c.ctx != nil {
				if err := c.ctx.Err(); err != nil {
					return err
				}
			}
			newPtrs, err := c.writer.appendEncodedLeafFrame(body, count)
			if err != nil {
				return err
			}
			c.copied += count
			c.copiedBytes += int64(count * page.PageSize)
			c.leafFrames++
			if count > c.maxLeafFrameK {
				c.maxLeafFrameK = count
			}
			for i, newPtr := range newPtrs {
				ref := page.LeafLogChildRef(newPtr)
				emit := emits[start+i]
				out[start+i] = ref
				c.recordEmittedLeafPtr(newPtr)
				if emit.passthrough {
					if err := c.noteSourceLeafMoved(emit.oldPtr); err != nil {
						return err
					}
				}
			}
			return nil
		}
		for fi := range frames {
			fr := &frames[fi]
			if len(fr.subFrames) > 0 {
				for si := range fr.subFrames {
					sub := &fr.subFrames[si]
					err := writeSub(sub.body, sub.start, sub.count)
					if sub.bufPtr != nil {
						releaseCoalesceEncodedFrameBody(sub.bufPtr)
						sub.bufPtr = nil
					}
					sub.body = nil
					if err != nil {
						return nil, err
					}
				}
				fr.subFrames = fr.subFrames[:0]
				continue
			}
			err := writeSub(fr.body, fr.start, fr.count)
			if fr.bufPtr != nil {
				releaseCoalesceEncodedFrameBody(fr.bufPtr)
				fr.bufPtr = nil
			}
			fr.body = nil
			if err != nil {
				return nil, err
			}
		}
		return out, nil
	}

	hasPerSource := c.hasPerSourceLeafProfiles()
	if hasPerSource {
		defer c.writer.setRuntimeLeafEncodingProfile(c.defaultLeafProfile)
	}
	out := make([]page.ChildRef, len(emits))
	if cap(c.coalescePagesBuf) < k {
		c.coalescePagesBuf = make([][]byte, 0, k)
	}
	pagesBuf := c.coalescePagesBuf[:0]
	defer func() {
		clear(pagesBuf)
		c.coalescePagesBuf = pagesBuf[:0]
	}()
	for _, frRange := range frameRanges {
		if c.ctx != nil {
			if err := c.ctx.Err(); err != nil {
				return nil, err
			}
		}
		clear(pagesBuf)
		pagesBuf = pagesBuf[:0]
		for i := frRange.start; i < frRange.end; i++ {
			pagesBuf = append(pagesBuf, emits[i].rawPage)
		}
		var (
			newPtrs []page.LeafLogPtr
			err     error
		)
		if hasPerSource {
			c.writer.setRuntimeLeafEncodingProfile(frRange.profile)
			newPtrs, err = c.appendLeafPagesWithDictControl(pagesBuf, !frRange.profile.allowDict)
		} else {
			newPtrs, err = c.appendLeafPages(pagesBuf)
		}
		if err != nil {
			return nil, err
		}
		for i, newPtr := range newPtrs {
			ref := page.LeafLogChildRef(newPtr)
			emit := emits[frRange.start+i]
			out[frRange.start+i] = ref
			c.recordEmittedLeafPtr(newPtr)
			if emit.passthrough {
				if err := c.noteSourceLeafMoved(emit.oldPtr); err != nil {
					return nil, err
				}
			}
		}
	}
	return out, nil
}

var (
	errHeight1NeedsRewrite = errors.New("height1 needs rewrite")
	errHeight1HasPageChild = errors.New("height1 has page child")
)

// planHeight1InternalCoalescing inspects a pure ChildRefLeafLog height-1
// internal node n, coalesces any contiguous sparse outer-leaf runs (<67% full)
// into dense 4 KiB pages, and appends all emitted leaf pages to pendingEmits
// (binding each emit to its output slot on the returned prepackedHeight1Node).
// Any internal node containing ChildRefPage children returns handled=false.
func (c *leafRefRewriteCtx) planHeight1InternalCoalescing(n *node.Node, allowRecursiveChildren bool, pendingEmits *[]coalescedLeafEmit) (*prepackedHeight1Node, bool, error) {
	_ = allowRecursiveChildren
	if n == nil || n.IsTwigMetaPage() || n.HasInternalTwigMeta() {
		return nil, false, nil
	}
	count := n.Count()
	if count == 0 {
		return nil, false, nil
	}
	if !n.InternalLeafLogRefsEnabled() {
		return nil, false, nil
	}
	if !n.InternalPrefixCompressedEnabled() && n.InternalBaseDeltaEnabled() {
		return nil, false, nil
	}

	// Fast zero-alloc pre-scan: in pure ChildRefLeafLog height-1 internal nodes,
	// pass nil stack to WalkInternalChildrenBatch (passing a local *[512]uint64
	// slice escapes 4 KiB to the heap due to cross-package *stack mutation
	// summaries). Any non-leaf-log internal encoding returns ErrInvalidType and
	// short-circuits with handled=false.
	budgetExhausted := func() bool {
		return c.maxCopiedBytes > 0 && c.copiedBytes >= c.maxCopiedBytes && c.copied > 0
	}
	budgetDone := budgetExhausted()
	err := n.WalkInternalChildrenBatch(nil, func(ptrs []page.LeafLogPtr) error {
		for i := range ptrs {
			ptr := ptrs[i]
			if _, ok := c.lookupLeafPtrRemap(ptr); ok {
				return errHeight1NeedsRewrite
			}
			if budgetDone {
				continue
			}
			shouldRewrite, err := c.shouldRewriteLeafRef(ptr)
			if err != nil {
				return err
			}
			if shouldRewrite {
				return errHeight1NeedsRewrite
			}
		}
		return nil
	})
	if errors.Is(err, errHeight1HasPageChild) || errors.Is(err, node.ErrInvalidType) {
		return nil, false, nil
	}
	needsRewrite := errors.Is(err, errHeight1NeedsRewrite)
	if err != nil && !needsRewrite {
		return nil, false, err
	}
	if !needsRewrite {
		return c.acquirePrepackedHeight1Node(0), true, nil
	}

	keySlab := c.acquireCoalesceKeySlab(int(count))
	keySlabOwned := true
	var h1 *prepackedHeight1Node
	h1Owned := false
	if cap(c.coalesceOrigEntries) < int(count) {
		c.coalesceOrigEntries = make([]internalRewriteEntry, 0, int(count))
	} else {
		c.coalesceOrigEntries = c.coalesceOrigEntries[:0]
	}
	origEntries := c.coalesceOrigEntries
	defer func() {
		if h1Owned && h1 != nil && h1.pendingCount == 0 {
			c.releasePrepackedHeight1Node(h1)
		} else if keySlabOwned {
			c.releaseCoalesceKeySlab(keySlab)
		}
		clear(origEntries)
		c.coalesceOrigEntries = trimScratchSlice(origEntries, leafPackMaxRetainedCoalesceEntriesCap)
		if cap(c.coalesceWaveArena) > leafPackMaxRetainedWaveArenaBytes {
			c.coalesceWaveArena = nil
		} else {
			c.coalesceWaveArena = c.coalesceWaveArena[:0]
		}
		clear(c.coalesceRawPages)
		c.coalesceRawPages = trimScratchSlice(c.coalesceRawPages, leafPackMaxRetainedCoalesceRunCap)
		c.coalesceRunIsCrossGen = trimScratchSlice(c.coalesceRunIsCrossGen, leafPackMaxRetainedCoalesceRunCap)
		c.coalesceRunPtrs = trimScratchSlice(c.coalesceRunPtrs, leafPackMaxRetainedCoalesceRunCap)
		c.coalescePrimaryIndices = trimScratchSlice(c.coalescePrimaryIndices, leafPackMaxRetainedCoalesceRunCap)
		c.coalesceFreeSpaces = trimScratchSlice(c.coalesceFreeSpaces, leafPackMaxRetainedCoalesceRunCap)
		c.coalesceEntryCounts = trimScratchSlice(c.coalesceEntryCounts, leafPackMaxRetainedCoalesceRunCap)
		c.coalesceSparse = trimScratchSlice(c.coalesceSparse, leafPackMaxRetainedCoalesceRunCap)
		c.coalesceLoaded = trimScratchSlice(c.coalesceLoaded, leafPackMaxRetainedCoalesceRunCap)
		c.coalesceLoadPtrs = trimScratchSlice(c.coalesceLoadPtrs, leafPackMaxRetainedCoalesceRunCap)
		c.coalesceAllIdx = trimScratchSlice(c.coalesceAllIdx, leafPackMaxRetainedCoalesceRunCap)
		c.coalesceFrontier = trimScratchSlice(c.coalesceFrontier, leafPackMaxRetainedCoalesceRunCap)
		c.coalesceQueued = trimScratchSlice(c.coalesceQueued, leafPackMaxRetainedCoalesceRunCap)
		c.coalesceLeftMergeStreak = trimScratchSlice(c.coalesceLeftMergeStreak, leafPackMaxRetainedCoalesceRunCap)
		c.coalesceRightMergeStreak = trimScratchSlice(c.coalesceRightMergeStreak, leafPackMaxRetainedCoalesceRunCap)
		c.coalesceInMergeGroup = trimScratchSlice(c.coalesceInMergeGroup, leafPackMaxRetainedCoalesceRunCap)
		c.coalesceWave = trimScratchSlice(c.coalesceWave, leafPackMaxRetainedCoalesceRunCap)
		c.coalesceRays = trimScratchSlice(c.coalesceRays, leafPackMaxRetainedCoalesceRunCap)
	}()
	if err := n.ForEachInternalEntryRef(func(keyView []byte, childRef page.ChildRef) error {
		if childRef.Kind != page.ChildRefLeafLog {
			return errHeight1HasPageChild
		}
		var copiedKey []byte
		if len(keyView) > 0 {
			start := len(keySlab)
			keySlab = append(keySlab, keyView...)
			end := len(keySlab)
			copiedKey = keySlab[start:end:end]
		}
		origEntries = append(origEntries, internalRewriteEntry{
			key: copiedKey,
			ref: childRef,
		})
		return nil
	}); err != nil {
		if errors.Is(err, errHeight1HasPageChild) {
			return nil, false, nil
		}
		return nil, true, err
	}

	h1 = c.acquirePrepackedHeight1Node(int(count))
	h1.keySlab = keySlab
	keySlabOwned = false
	h1Owned = true
	var (
		carryLeftSep   bool
		carriedLeftSep []byte
	)
	appendOutEntry := func(entry internalRewriteEntry) int {
		if carryLeftSep {
			entry.key = carriedLeftSep
			carryLeftSep = false
			carriedLeftSep = nil
		}
		idx := len(h1.entries)
		h1.entries = append(h1.entries, entry)
		return idx
	}
	appendPendingEmit := func(em coalescedLeafEmit) {
		em.targetNode = h1
		*pendingEmits = append(*pendingEmits, em)
		h1.pendingCount++
	}
	allowCrossGen := !c.fencedRebase && c.sourceChunks == nil && c.maxCopiedBytes == 0 && len(c.absorbableGenByFile) > 0
	classifyLeafRef := func(ptr page.LeafLogPtr) (isPrimary bool, isCrossGen bool, err error) {
		shouldRewrite, err := c.shouldRewriteLeafRef(ptr)
		if err != nil {
			return false, false, err
		}
		if shouldRewrite {
			return true, false, nil
		}
		if allowCrossGen && c.canAbsorbCrossGenLeafRef(ptr) {
			return false, true, nil
		}
		return false, false, nil
	}

	for i := 0; i < len(origEntries); {
		ent := origEntries[i]
		if ent.ref.Kind != page.ChildRefLeafLog {
			return nil, false, nil
		}

		if mapped, ok := c.lookupLeafPtrRemap(ent.ref.Log); ok {
			h1.changed = true
			appendOutEntry(internalRewriteEntry{key: ent.key, ref: mapped})
			i++
			continue
		}

		isPrimary, isCrossGen, err := classifyLeafRef(ent.ref.Log)
		if err != nil {
			return nil, true, err
		}
		if (!isPrimary && !isCrossGen) || budgetExhausted() {
			appendOutEntry(ent)
			i++
			continue
		}

		runStart := i
		runEnd := i + 1
		hasPrimary := isPrimary
		var runIsCrossGen []bool
		if allowCrossGen {
			runIsCrossGen = append(c.coalesceRunIsCrossGen[:0], isCrossGen)
		}
		for runEnd < len(origEntries) {
			nextRef := origEntries[runEnd].ref
			if nextRef.Kind != page.ChildRefLeafLog {
				break
			}
			if _, ok := c.lookupLeafPtrRemap(nextRef.Log); ok {
				break
			}
			nextPrimary, nextCrossGen, err := classifyLeafRef(nextRef.Log)
			if err != nil {
				return nil, true, err
			}
			if !nextPrimary && !nextCrossGen {
				break
			}
			if nextPrimary {
				hasPrimary = true
			}
			if allowCrossGen {
				runIsCrossGen = append(runIsCrossGen, nextCrossGen)
			}
			runEnd++
		}
		if allowCrossGen {
			c.coalesceRunIsCrossGen = runIsCrossGen
		}
		if !hasPrimary {
			for k := runStart; k < runEnd; k++ {
				appendOutEntry(origEntries[k])
			}
			i = runEnd
			continue
		}

		runLen := runEnd - runStart
		if cap(c.coalesceWaveArena) > leafPackMaxRetainedWaveArenaBytes {
			c.coalesceWaveArena = nil
		} else {
			c.coalesceWaveArena = c.coalesceWaveArena[:0]
		}
		isCrossGenAt := func(idx int) bool {
			return allowCrossGen && runIsCrossGen[idx]
		}
		c.coalesceRunPtrs = reuseZeroSlice(c.coalesceRunPtrs, runLen)
		runPtrs := c.coalesceRunPtrs
		primaryIndices := reuseCapSlice(c.coalescePrimaryIndices, runLen)
		for j := 0; j < runLen; j++ {
			runPtrs[j] = origEntries[runStart+j].ref.Log
			if !isCrossGenAt(j) {
				primaryIndices = append(primaryIndices, j)
			}
		}
		c.coalescePrimaryIndices = primaryIndices

		c.coalesceRawPages = reuseZeroSlice(c.coalesceRawPages, runLen)
		rawPages := c.coalesceRawPages
		c.coalesceFreeSpaces = reuseZeroSlice(c.coalesceFreeSpaces, runLen)
		freeSpaces := c.coalesceFreeSpaces
		c.coalesceEntryCounts = reuseZeroSlice(c.coalesceEntryCounts, runLen)
		entryCounts := c.coalesceEntryCounts
		c.coalesceSparse = reuseZeroSlice(c.coalesceSparse, runLen)
		sparse := c.coalesceSparse
		c.coalesceLoaded = reuseZeroSlice(c.coalesceLoaded, runLen)
		loaded := c.coalesceLoaded

		loadIndices := func(indices []int, copyPages bool) error {
			if len(indices) == 0 {
				return nil
			}
			if cap(c.coalesceLoadPtrs) < len(indices) {
				c.coalesceLoadPtrs = make([]page.LeafLogPtr, len(indices))
			} else {
				c.coalesceLoadPtrs = c.coalesceLoadPtrs[:len(indices)]
			}
			ptrs := c.coalesceLoadPtrs
			for k, idx := range indices {
				ptrs[k] = runPtrs[idx]
			}
			leafGenerationCoalesceReadBatchHook.mu.Lock()
			hook := leafGenerationCoalesceReadBatchHook.fn
			leafGenerationCoalesceReadBatchHook.mu.Unlock()
			if hook != nil {
				hook(ptrs)
			}
			pages, err := c.readLeafPagesBatch(ptrs)
			if err != nil {
				return err
			}
			// readLeafPagesBatch reuses c.leafBatchArena across calls; when
			// loading a mixed run in multiple waves, copy each wave into
			// c.coalesceWaveArena so later waves never overwrite earlier
			// rawPages slices while avoiding per-wave heap allocations.
			var slab []byte
			if copyPages {
				totalBytes := 0
				for _, p := range pages {
					totalBytes += len(p)
				}
				start := len(c.coalesceWaveArena)
				if cap(c.coalesceWaveArena)-start >= totalBytes {
					c.coalesceWaveArena = c.coalesceWaveArena[:start+totalBytes]
					slab = c.coalesceWaveArena[start : start+totalBytes]
				} else {
					newCap := cap(c.coalesceWaveArena) * 2
					if need := start + totalBytes; newCap < need {
						newCap = need
					}
					fresh := make([]byte, totalBytes, newCap)
					c.coalesceWaveArena = fresh
					slab = fresh
				}
			}
			slabOff := 0
			for k, idx := range indices {
				raw := pages[k]
				leafNode := node.NewNodeView(raw)
				if leafNode.Type() != page.PageTypeLeaf {
					return fmt.Errorf("leaf coalesce: unexpected leaf page type %d", leafNode.Type())
				}
				if copyPages {
					end := slabOff + len(raw)
					copy(slab[slabOff:end], raw)
					raw = slab[slabOff:end:end]
					slabOff = end
				}
				rawPages[idx] = raw
				freeSpaces[idx] = leafNode.FreeSpace()
				entryCounts[idx] = leafNode.Count()
				sparse[idx] = freeSpaces[idx] > outerLeafCoalesceSparseFreeSpaceThreshold
				loaded[idx] = true
			}
			return nil
		}

		canPairMerge := func(a, b int) bool {
			if !loaded[a] || !loaded[b] {
				return false
			}
			if sparse[a] && sparse[b] {
				return true
			}
			if sparse[a] || sparse[b] {
				return leafPageUsedBytes(freeSpaces[a])+leafPageUsedBytes(freeSpaces[b]) <= page.PageSize-outerLeafCoalesceMergeSlackBytes
			}
			return false
		}

		if len(primaryIndices) == runLen {
			// Pure primary run: read the full run in one batch.
			if cap(c.coalesceAllIdx) < runLen {
				c.coalesceAllIdx = make([]int, runLen)
			} else {
				c.coalesceAllIdx = c.coalesceAllIdx[:runLen]
			}
			allIdx := c.coalesceAllIdx
			for j := 0; j < runLen; j++ {
				allIdx[j] = j
			}
			if err := loadIndices(allIdx, false); err != nil {
				return nil, true, err
			}
		} else {
			// Mixed primary + cross-gen run: read primary leaves first, then
			// lazily wave-expand into adjacent cross-gen neighbors only where a
			// primary leaf can actually coalesce, avoiding decompressing dense
			// distant cross-gen leaves that will pass through untouched.
			if err := loadIndices(primaryIndices, true); err != nil {
				return nil, true, err
			}
			const maxMergeableDenseUsed = page.PageSize - outerLeafCoalesceMergeSlackBytes - node.NodeHeaderSize
			const sparseCrossGenProbeChunk = 8
			frontier := reuseCapSlice(c.coalesceFrontier, len(primaryIndices))
			for _, j := range primaryIndices {
				if sparse[j] || leafPageUsedBytes(freeSpaces[j]) <= maxMergeableDenseUsed {
					frontier = append(frontier, j)
				}
			}
			c.coalesceQueued = reuseZeroSlice(c.coalesceQueued, runLen)
			queued := c.coalesceQueued
			c.coalesceLeftMergeStreak = reuseZeroSlice(c.coalesceLeftMergeStreak, runLen)
			leftMergeStreak := c.coalesceLeftMergeStreak
			c.coalesceRightMergeStreak = reuseZeroSlice(c.coalesceRightMergeStreak, runLen)
			rightMergeStreak := c.coalesceRightMergeStreak
			// inMergeGroup tracks leaves already connected into a mergeable
			// group (via pre-existing primary forward groups or inward pairwise
			// fits) so a primary pair extends into a trailing sparse sibling
			// tail while a lone dense primary stops at its first non-fitting
			// sparse neighbor.
			c.coalesceInMergeGroup = reuseZeroSlice(c.coalesceInMergeGroup, runLen)
			inMergeGroup := c.coalesceInMergeGroup
			for j := 0; j+1 < runLen; {
				if canPairMerge(j, j+1) {
					inMergeGroup[j] = true
					inMergeGroup[j+1] = true
					gEnd := j + 2
					for gEnd < runLen && loaded[gEnd] && (sparse[gEnd] || canPairMerge(gEnd-1, gEnd)) {
						inMergeGroup[gEnd] = true
						gEnd++
					}
					j = gEnd
					continue
				}
				j++
			}
			for len(frontier) > 0 {
				wave := c.coalesceWave[:0]
				rays := c.coalesceRays[:0]
				queueNeighbor := func(idx int) bool {
					if idx < 0 || idx >= runLen || !isCrossGenAt(idx) || loaded[idx] || queued[idx] {
						return false
					}
					queued[idx] = true
					wave = append(wave, idx)
					return true
				}
				for _, j := range frontier {
					// Confirmed multi-leaf mergeable cross-gen runs batch ahead
					// in bounded contiguous chunks per direction so long sparse
					// or alternating dense/sparse runs do not devolve into
					// serial 1-leaf read batches, while isolated leaves stay
					// 1-hop bounded.
					leftSpan := 1
					if leftMergeStreak[j] >= 2 {
						leftSpan = sparseCrossGenProbeChunk
					}
					leftCount := 0
					for step := 1; step <= leftSpan; step++ {
						if !queueNeighbor(j - step) {
							break
						}
						leftCount++
					}
					if leftCount > 0 {
						rays = append(rays, coalesceProbeRay{start: j, dir: -1, count: leftCount})
					}
					rightSpan := 1
					if rightMergeStreak[j] >= 2 {
						rightSpan = sparseCrossGenProbeChunk
					}
					rightCount := 0
					for step := 1; step <= rightSpan; step++ {
						if !queueNeighbor(j + step) {
							break
						}
						rightCount++
					}
					if rightCount > 0 {
						rays = append(rays, coalesceProbeRay{start: j, dir: +1, count: rightCount})
					}
				}
				c.coalesceWave = wave
				c.coalesceRays = rays
				if len(wave) == 0 {
					break
				}
				if err := loadIndices(wave, true); err != nil {
					return nil, true, err
				}
				// Update inMergeGroup across newly loaded wave leaves before
				// evaluating probe rays so a dense primary bridged into a
				// merge group from the left (e.g. A-B-C where A queued B)
				// is recognized by C's rightward ray regardless of ray order.
				for _, idx := range wave {
					if idx > 0 && canPairMerge(idx-1, idx) {
						inMergeGroup[idx-1] = true
						inMergeGroup[idx] = true
					}
					if idx+1 < runLen && canPairMerge(idx, idx+1) {
						inMergeGroup[idx] = true
						inMergeGroup[idx+1] = true
					}
					for m := idx; m+1 < runLen && loaded[m+1]; m++ {
						if canPairMerge(m, m+1) || (inMergeGroup[m] && sparse[m+1]) {
							inMergeGroup[m] = true
							inMergeGroup[m+1] = true
						} else {
							break
						}
					}
				}
				// Propagate frontier reachability strictly outward along each
				// probe ray and stop at any dense barrier so speculative chunk
				// probes never restart new waves beyond an unmergeable dense leaf.
				// queued assigns each leaf to at most one ray and each ray adds
				// at most its single endpoint, so no per-wave bitmap is needed.
				nextFrontier := frontier[:0]
				for _, ray := range rays {
					streak := rightMergeStreak
					if ray.dir == -1 {
						streak = leftMergeStreak
					}
					for step := 1; step <= ray.count; step++ {
						k := ray.start + ray.dir*step
						prev := k - ray.dir
						prevStreak := 0
						if prev >= 0 && prev < runLen {
							prevStreak = streak[prev]
						}
						pairedInward := prev >= 0 && prev < runLen && canPairMerge(min(prev, k), max(prev, k))
						if sparse[k] {
							if !pairedInward && (ray.dir == -1 || prev < 0 || prev >= runLen || !inMergeGroup[prev]) {
								// Sparse neighbor cannot join an ungrouped dense
								// predecessor (or a leftward non-fitting neighbor);
								// stop expanding.
								break
							}
							inMergeGroup[k] = true
							if prev >= 0 && prev < runLen {
								inMergeGroup[prev] = true
							}
							if prevStreak+1 > streak[k] {
								streak[k] = prevStreak + 1
							}
							if step == ray.count {
								nextFrontier = append(nextFrontier, k)
							}
							continue
						}
						// Dense cross-gen leaf: can continue past it ONLY if
						// it can pair with its inward neighbor or (when moving
						// left from a sparse right neighbor) needs a 1-hop
						// far-left probe to check [sparse cg, dense cg, sparse].
						canContinue := false
						if leafPageUsedBytes(freeSpaces[k]) <= maxMergeableDenseUsed {
							if ray.dir == -1 {
								if pairedInward ||
									(k+1 < runLen && loaded[k+1] && sparse[k+1]) ||
									(k > 0 && canPairMerge(k-1, k)) {
									canContinue = true
								}
							} else {
								if pairedInward || (k+1 < runLen && canPairMerge(k, k+1)) {
									canContinue = true
								}
							}
						}
						if !canContinue {
							// Dense barrier: stop ray here so any sparse leaves
							// speculatively loaded beyond k do NOT seed new waves.
							break
						}
						if pairedInward {
							inMergeGroup[k] = true
							inMergeGroup[prev] = true
							if prevStreak+1 > streak[k] {
								streak[k] = prevStreak + 1
							}
						}
						if step == ray.count {
							nextFrontier = append(nextFrontier, k)
							break
						}
						// Next leaf in this same speculative chunk is already
						// loaded. Moving right, an established group extends
						// over any sparse successor even without pairwise fit;
						// otherwise require a pairwise fit with nextIdx.
						nextIdx := k + ray.dir
						if ray.dir == +1 && pairedInward && sparse[nextIdx] {
							continue
						}
						if !canPairMerge(min(k, nextIdx), max(k, nextIdx)) {
							break
						}
					}
				}
				frontier = nextFrontier
			}
			c.coalesceFrontier = frontier
		}

		runHasNonEmptyPrimaryAfter := func(afterIdx int) bool {
			for m := afterIdx + 1; m < runLen; m++ {
				if !isCrossGenAt(m) && entryCounts[m] > 0 {
					return true
				}
			}
			return false
		}

		h1.changed = true
		for j := 0; j < runLen; {
			if !loaded[j] {
				appendOutEntry(origEntries[runStart+j])
				j++
				continue
			}
			if j+1 < runLen && canPairMerge(j, j+1) {
				gEnd := j + 2
				for gEnd < runLen && (sparse[gEnd] || canPairMerge(gEnd-1, gEnd)) {
					gEnd++
				}
				// Already-loaded cross-gen-only pairs between primary leaves
				// also proceed to packSparseLeafGroup so they can evacuate a
				// sibling when page count strictly drops without extra reads.
				packedPages, packedPooled, packedSeps, err := c.packSparseLeafGroupPages(rawPages[j:gEnd], true)
				if err != nil {
					return nil, true, err
				}
				canDropEmptyGroup := c.copied > 0 || len(*pendingEmits) > 0 || runHasNonEmptyPrimaryAfter(gEnd-1)
				if len(packedPages) == 0 && !canDropEmptyGroup {
					// Preserve at least one emitted leaf page in leaf_vlog so
					// packed promotion authority always has >=1 created segment
					// and pointer when rewriting roots.
					emptyPage, emptyPooled := c.buildEmptyCoalescedLeafEmitPage()
					packedPages = [][]byte{emptyPage}
					packedPooled = []bool{emptyPooled}
					packedSeps = [][]byte{nil}
				}
				if len(packedPages) < gEnd-j {
					prof := c.defaultLeafProfile
					if c.hasPerSourceLeafProfiles() {
						var counts [8]leafProfileCount
						cSlice := counts[:0]
						hasPrimaryInGroup := false
						for g := j; g < gEnd; g++ {
							if !isCrossGenAt(g) {
								hasPrimaryInGroup = true
								cSlice = addLeafProfileCount(cSlice, c.leafProfileForFile(runPtrs[g].ValueLogFileID()), 1)
							}
						}
						if hasPrimaryInGroup {
							prof = selectMajorityLeafProfile(cSlice, c.defaultLeafProfile)
						}
					}
					for g := j; g < gEnd; g++ {
						if err := c.noteSourceLeafMoved(runPtrs[g]); err != nil {
							releaseCoalescePageBufs(packedPages, packedPooled)
							return nil, true, err
						}
						if isCrossGenAt(g) {
							c.noteCrossGenSourceAbsorbed(runPtrs[g])
						}
					}
					c.coalescedSourceLeaves += gEnd - j
					c.coalescedOutputLeaves += len(packedPages)
					if len(packedPages) == 0 {
						if len(h1.entries) == 0 && !carryLeftSep {
							carryLeftSep = true
							carriedLeftSep = origEntries[runStart+j].key
						}
					} else {
						for r := range packedPages {
							sep := packedSeps[r]
							if r == 0 {
								sep = origEntries[runStart+j].key
							}
							idx := appendOutEntry(internalRewriteEntry{key: sep})
							appendPendingEmit(coalescedLeafEmit{
								rawPage:    packedPages[r],
								profile:    prof,
								pooledPage: r < len(packedPooled) && packedPooled[r],
								targetSlot: idx,
							})
						}
					}
					j = gEnd
					continue
				}
				releaseCoalescePageBufs(packedPages, packedPooled)
				for g := j; g < gEnd; g++ {
					if isCrossGenAt(g) {
						appendOutEntry(origEntries[runStart+g])
						continue
					}
					prof := c.leafProfileForFile(runPtrs[g].ValueLogFileID())
					idx := appendOutEntry(internalRewriteEntry{key: origEntries[runStart+g].key})
					rawCopy, pooled := acquireCoalesceEmitPage(len(rawPages[g]))
					copy(rawCopy, rawPages[g])
					appendPendingEmit(coalescedLeafEmit{
						rawPage:     rawCopy,
						profile:     prof,
						passthrough: true,
						pooledPage:  pooled,
						oldPtr:      runPtrs[g],
						targetSlot:  idx,
					})
				}
				j = gEnd
				continue
			}

			if entryCounts[j] == 0 &&
				(len(h1.entries) > 0 || j+1 < runLen || runEnd < len(origEntries)) &&
				(c.copied > 0 || len(*pendingEmits) > 0 || runHasNonEmptyPrimaryAfter(j)) {
				if err := c.noteSourceLeafMoved(runPtrs[j]); err != nil {
					return nil, true, err
				}
				if isCrossGenAt(j) {
					c.noteCrossGenSourceAbsorbed(runPtrs[j])
				}
				c.coalescedSourceLeaves++
				if len(h1.entries) == 0 && !carryLeftSep {
					carryLeftSep = true
					carriedLeftSep = origEntries[runStart+j].key
				}
				j++
				continue
			}

			if isCrossGenAt(j) {
				appendOutEntry(origEntries[runStart+j])
				j++
				continue
			}
			prof := c.leafProfileForFile(runPtrs[j].ValueLogFileID())
			idx := appendOutEntry(internalRewriteEntry{key: origEntries[runStart+j].key})
			rawCopy, pooled := acquireCoalesceEmitPage(len(rawPages[j]))
			copy(rawCopy, rawPages[j])
			appendPendingEmit(coalescedLeafEmit{
				rawPage:     rawCopy,
				profile:     prof,
				passthrough: true,
				pooledPage:  pooled,
				oldPtr:      runPtrs[j],
				targetSlot:  idx,
			})
			j++
		}
		i = runEnd
	}

	if h1.changed && len(h1.entries) == 0 {
		sep := origEntries[0].key
		if carryLeftSep {
			sep = carriedLeftSep
		}
		idx := appendOutEntry(internalRewriteEntry{key: sep})
		emptyPage, pooled := c.buildEmptyCoalescedLeafEmitPage()
		appendPendingEmit(coalescedLeafEmit{
			rawPage:    emptyPage,
			profile:    c.defaultLeafProfile,
			pooledPage: pooled,
			targetSlot: idx,
		})
	}
	h1Owned = false
	return h1, true, nil
}

// prepackCoalesceRootsStream walks roots in deterministic tree order, coalesces
// sparse outer leaves per height-1 internal node, and streams emitted leaf pages
// across internal-node boundaries in bounded full-k parallel chunks so memory
// stays O(1) while preserving cross-internal-page frame batching.
func (c *leafRefRewriteCtx) prepackCoalesceRootsStream(rootIDs []uint64) error {
	if c == nil || len(rootIDs) == 0 {
		return nil
	}
	k := c.effectiveLeafFrameK()
	// Flush in exact multiples of k up to 32*k pages (~4 MiB at k=32) so peak
	// buffered page memory is strictly bounded while eliminating partial frames
	// between height-1 internal nodes.
	flushThreshold := k * 32
	if flushThreshold < 64 {
		flushThreshold = 64
	}
	if flushThreshold%k != 0 {
		flushThreshold = ((flushThreshold / k) + 1) * k
	}

	finalizeHeight1 := func(h1 *prepackedHeight1Node) error {
		if h1 == nil {
			return nil
		}
		defer c.releasePrepackedHeight1Node(h1)
		entries := h1.entries
		c.internalVisited++
		if !h1.changed {
			c.storeInternalRemap(h1.id, h1.id)
			return nil
		}
		data, err := c.pager.Get(h1.id)
		if err != nil {
			return err
		}
		n := node.NewNodeView(data)
		_, _, _, err = c.buildRewrittenHeight1Node(&n, h1.id, entries)
		return err
	}

	pending := make([]coalescedLeafEmit, 0, flushThreshold+k)
	defer func() {
		releaseCoalesceEmitSlice(pending)
	}()
	flush := func(all bool) error {
		n := len(pending)
		if !all {
			n = (n / k) * k
		}
		if n == 0 {
			return nil
		}
		refs, err := c.appendCoalescedLeafEmits(pending[:n])
		if err != nil {
			return err
		}
		releaseCoalesceEmitSlice(pending[:n])
		for i := 0; i < n; i++ {
			em := &pending[i]
			h1 := em.targetNode
			h1.entries[em.targetSlot].ref = refs[i]
			em.targetNode = nil
			h1.pendingCount--
			if h1.planned && h1.pendingCount == 0 {
				if err := finalizeHeight1(h1); err != nil {
					return err
				}
			}
		}
		rem := len(pending) - n
		if rem > 0 {
			copy(pending[:rem], pending[n:])
		}
		clear(pending[rem:])
		pending = pending[:rem]
		return nil
	}

	visitedInternal := make(map[uint64]struct{})

	var walk func(id uint64) error
	walk = func(id uint64) error {
		if id == 0 {
			return nil
		}
		if c.ctx != nil {
			if err := c.ctx.Err(); err != nil {
				return err
			}
		}
		if _, ok := visitedInternal[id]; ok {
			return nil
		}
		if !c.subtreeMayContainRewriteSource(id) {
			return nil
		}
		visitedInternal[id] = struct{}{}
		data, err := c.pager.Get(id)
		if err != nil {
			return err
		}
		n := node.NewNodeView(data)
		if c.pager.VerifyOnRead() || !c.pager.IsVerified(id) {
			if !n.VerifyChecksum() {
				return fmt.Errorf("checksum mismatch on page %d", id)
			}
			if !c.pager.VerifyOnRead() {
				c.pager.MarkVerified(id)
			}
		}
		switch n.Type() {
		case page.PageTypePrimaryDirectory:
			directory, err := node.DecodePrimaryDirectory(data)
			if err != nil {
				return err
			}
			base, _ := directory.Base()
			return walk(base.Ref.Page)
		case page.PageTypeInternal:
			if n.IsTwigMetaPage() || n.HasInternalTwigMeta() {
				return nil
			}
			count := n.Count()
			if count == 0 {
				return nil
			}
			if n.InternalLeafLogRefsEnabled() {
				h1, handled, err := c.planHeight1InternalCoalescing(&n, false, &pending)
				if err != nil {
					return err
				}
				if handled {
					h1.id = id
					h1.planned = true
					if h1.pendingCount == 0 {
						if err := finalizeHeight1(h1); err != nil {
							return err
						}
					}
					if len(pending) >= flushThreshold {
						if err := flush(false); err != nil {
							return err
						}
					}
					return nil
				}
				return n.ForEachInternalEntryRef(func(_ []byte, ref page.ChildRef) error {
					if ref.Kind == page.ChildRefPage {
						return walk(ref.Page)
					}
					return nil
				})
			}
			return n.ForEachInternalChildID(walk)
		default:
			return nil
		}
	}

	baseCtx := c.ctx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	if err := baseCtx.Err(); err != nil {
		return err
	}
	for _, rootID := range rootIDs {
		if err := walk(rootID); err != nil {
			return err
		}
	}
	return flush(true)
}

// buildRewrittenHeight1Node persists a height-1 internal node from precomputed
// entries, preserving fence bounds and falling back to buildSplitInternalPages
// on overflow.
func (c *leafRefRewriteCtx) buildRewrittenHeight1Node(n *node.Node, id uint64, outEntries []internalRewriteEntry) ([]internalRewriteEntry, node.BuilderOptions, bool, error) {
	if c.alloc == nil {
		return nil, node.BuilderOptions{}, false, errors.New("vlog-rewrite: missing allocator")
	}
	builderOpts := node.BuilderOptions{
		InternalPrefixCompression: n.InternalPrefixCompressedEnabled(),
		InternalCompactChildRefs:  n.InternalCompactChildRefsEnabled(),
	}

	newID, err := c.alloc.Alloc(id)
	if err != nil {
		return nil, node.BuilderOptions{}, false, err
	}
	buf, err := c.pager.GetForWrite(newID)
	if err != nil {
		return nil, node.BuilderOptions{}, false, err
	}
	b := node.NewBuilderWithOptions(buf, page.PageTypeInternal, builderOpts)
	b.SetPageID(newID)
	if low, high, ok, err := n.InternalFenceBounds(); err != nil {
		return nil, node.BuilderOptions{}, false, err
	} else if ok {
		b.SetInternalFenceBounds(low, high)
	}
	overflowed := false
	for _, ent := range outEntries {
		if err := b.AddInternalChildRef(ent.key, ent.ref); err != nil {
			if errors.Is(err, node.ErrNodeFull) {
				overflowed = true
				break
			}
			return nil, node.BuilderOptions{}, false, err
		}
	}
	if !overflowed {
		b.FinishNoNode()
		if id != 0 {
			c.retired = append(c.retired, id)
		}
		c.storeInternalRemap(id, newID)
		return []internalRewriteEntry{{ref: page.PageChildRef(newID)}}, builderOpts, true, nil
	}

	allocPage := func(hint uint64) (uint64, []byte, error) {
		pid, err := c.alloc.Alloc(hint)
		if err != nil {
			return 0, nil, err
		}
		pbuf, err := c.pager.GetForWrite(pid)
		if err != nil {
			return 0, nil, err
		}
		return pid, pbuf, nil
	}
	outPages, err := buildSplitInternalPages(outEntries, builderOpts, id, allocPage, nil, newID, buf)
	if err != nil {
		return nil, node.BuilderOptions{}, false, err
	}
	if id != 0 {
		c.retired = append(c.retired, id)
	}
	if len(outPages) == 1 {
		outPages[0].key = nil
		c.storeInternalRemap(id, outPages[0].ref.Page)
	} else {
		for i := range outPages {
			if len(outPages[i].key) > 0 {
				outPages[i].key = append([]byte(nil), outPages[i].key...)
			} else {
				outPages[i].key = nil
			}
		}
		if c.internalSplitRemap == nil {
			c.internalSplitRemap = make(map[uint64]internalSplitRewriteResult)
		}
		c.internalSplitRemap[id] = internalSplitRewriteResult{pages: outPages, opts: builderOpts}
	}
	return outPages, builderOpts, true, nil
}

// rewriteHeight1InternalCoalescing rewrites a height-1 internal node inline
// (used when prepackCoalesceRootsStream was not run, e.g. for SystemRootPageID
// or budget-capped rewrites).
func (c *leafRefRewriteCtx) rewriteHeight1InternalCoalescing(n *node.Node, id uint64) (pages []internalRewriteEntry, opts node.BuilderOptions, changed bool, handled bool, err error) {
	var pending []coalescedLeafEmit
	defer func() {
		releaseCoalesceEmitSlice(pending)
	}()
	h1, handled, err := c.planHeight1InternalCoalescing(n, true, &pending)
	if err != nil || !handled {
		return nil, node.BuilderOptions{}, false, handled, err
	}
	defer c.releasePrepackedHeight1Node(h1)
	if !h1.changed {
		if c.maxCopiedBytes == 0 && id != 0 && id < leafGenerationPackPrivatePageIDBase {
			c.storeInternalRemap(id, id)
		}
		return []internalRewriteEntry{{ref: page.PageChildRef(id)}}, node.BuilderOptions{}, false, true, nil
	}
	if len(pending) > 0 {
		newRefs, err := c.appendCoalescedLeafEmits(pending)
		if err != nil {
			return nil, node.BuilderOptions{}, false, true, err
		}
		releaseCoalesceEmitSlice(pending)
		for i, ref := range newRefs {
			pending[i].targetNode.entries[pending[i].targetSlot].ref = ref
		}
	}
	outPages, outOpts, outChanged, err := c.buildRewrittenHeight1Node(n, id, h1.entries)
	return outPages, outOpts, outChanged, true, err
}
