package db

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"runtime"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"treedb.dev/engine/page"
	"treedb.dev/internal/iterator"
	"treedb.dev/internal/node"
	"treedb.dev/internal/tree"
	"treedb.dev/internal/valuelog"
)

const defaultValueLogRewriteChunkBytes = 16 << 20

// ValueLogRewritePlanChunk summarizes one sub-file chunk of a value-log
// segment. This is a planning primitive for future incremental rewrite work;
// it does not yet change execution.
type ValueLogRewritePlanChunk struct {
	FileID      uint32
	ChunkOffset int64
	BytesTotal  int64
	BytesLive   int64
	BytesStale  int64
	StaleRatio  float64
}

// ValueLogRewriteChunkPlan mirrors ValueLogRewritePlan, but at chunk granularity.
// It is intended for future incremental rewrite scheduling work.
type ValueLogRewriteChunkPlan struct {
	ChunkBytes int64

	SourceChunks []ValueLogRewritePlanChunk

	ChunksTotal    int
	ChunksSelected int

	BytesTotal int64
	BytesLive  int64
	BytesStale int64

	SelectedBytesTotal int64
	SelectedBytesLive  int64
	SelectedBytesStale int64

	AgeBlockedChunks          int
	AgeBlockedBytesTotal      int64
	AgeBlockedBytesLive       int64
	AgeBlockedBytesStale      int64
	AgeBlockedMinRemainingAge time.Duration

	// SegmentFallbackPossible reports that although no individual chunk met
	// chunk-level stale thresholds, segment-level planning may still select
	// work (such as >=2 small sealed rewrite-lane peers eligible for coalescing
	// or a mature non-active segment whose aggregate stale bytes meet segment
	// thresholds). Callers can skip a fallback ValueLogRewritePlan scan when
	// this is false.
	SegmentFallbackPossible bool
	// SegmentFallbackPlan carries the precomputed segment plan when segment
	// selection was already evaluated from the chunk scan's live-byte totals,
	// avoiding a second full reachability scan. It may be nil when
	// SegmentFallbackPossible is set conservatively (for example,
	// CodecUpgradeToZSTD).
	SegmentFallbackPlan *ValueLogRewritePlan
}

type valueLogChunkKey struct {
	fileID      uint32
	chunkOffset int64
}

type rewriteSourceChunk struct {
	fileID      uint32
	chunkOffset int64
	totalBytes  int64
	liveBytes   int64
	staleBytes  int64
	staleRatio  float64
}

func normalizeValueLogRewriteChunkBytes(chunkBytes int64) int64 {
	if chunkBytes <= 0 {
		return defaultValueLogRewriteChunkBytes
	}
	return chunkBytes
}

func valueLogRecordStartOffset(ptr page.ValuePtr) (int64, error) {
	if ptr.Offset < 4 {
		return 0, fmt.Errorf("vlog-rewrite: invalid pointer offset %d", ptr.Offset)
	}
	return int64(ptr.Offset - 4), nil
}

func valueLogChunkOffsetForPtr(ptr page.ValuePtr, chunkBytes int64) (int64, error) {
	chunkBytes = normalizeValueLogRewriteChunkBytes(chunkBytes)
	start, err := valueLogRecordStartOffset(ptr)
	if err != nil {
		return 0, err
	}
	return (start / chunkBytes) * chunkBytes, nil
}

func shouldCountGroupedRewriteRecord(ptr page.ValuePtr, seenGroupedRecords *map[groupedRecordKey]struct{}) (bool, error) {
	if !page.ValuePtrIsGrouped(ptr) {
		return true, nil
	}
	k, err := groupedRecordKeyForPtr(ptr)
	if err != nil {
		return false, err
	}
	seen := map[groupedRecordKey]struct{}(nil)
	if seenGroupedRecords != nil {
		seen = *seenGroupedRecords
	}
	if seen == nil {
		seen = make(map[groupedRecordKey]struct{}, 1024)
		if seenGroupedRecords != nil {
			*seenGroupedRecords = seen
		}
	}
	if _, ok := seen[k]; ok {
		return false, nil
	}
	seen[k] = struct{}{}
	return true, nil
}

func (db *DB) collectValueLogPtrLiveBytes(ptr page.ValuePtr, seenGroupedRecords *map[groupedRecordKey]struct{}, set *valuelog.Set, observe func(page.ValuePtr, uint32) error) error {
	if observe == nil {
		return nil
	}
	if !page.IsValueLogFileID(ptr.FileID) {
		return nil
	}
	count, err := shouldCountGroupedRewriteRecord(ptr, seenGroupedRecords)
	if err != nil || !count {
		return err
	}
	recordLen, err := db.valueLogRecordLengthForRewriteInSet(ptr, set)
	if err != nil {
		return err
	}
	return observe(ptr, recordLen)
}

func (db *DB) estimateValueLogLiveBytesByChunk(ctx context.Context, chunkBytes int64) (map[valueLogChunkKey]int64, error) {
	liveByChunk, _, err := db.estimateValueLogLiveAndCopyBytesByChunk(ctx, chunkBytes)
	return liveByChunk, err
}

func (db *DB) estimateValueLogLiveAndCopyBytesByChunk(ctx context.Context, chunkBytes int64) (_ map[valueLogChunkKey]int64, _ map[uint32]int64, err error) {
	return db.estimateValueLogLiveAndCopyBytesByChunkForTargets(ctx, chunkBytes, nil)
}

func (db *DB) estimateValueLogLiveAndCopyBytesByChunkForTargets(ctx context.Context, chunkBytes int64, targetFileIDs map[uint32]struct{}) (_ map[valueLogChunkKey]int64, _ map[uint32]int64, err error) {
	if db == nil {
		return nil, nil, fmt.Errorf("missing db")
	}
	chunkBytes = normalizeValueLogRewriteChunkBytes(chunkBytes)
	estimate := func() (_ map[valueLogChunkKey]int64, _ map[uint32]int64, err error) {
		if ctx == nil {
			ctx = context.Background()
		}
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}

		snap := db.AcquireSnapshot()
		if snap == nil || snap.state == nil || snap.idx == nil || snap.idx.pager == nil {
			closeRewriteSnapshot(&err, snap)
			return nil, nil, fmt.Errorf("missing snapshot state")
		}
		defer closeRewriteSnapshot(&err, snap)

		liveByChunk := make(map[valueLogChunkKey]int64)
		var copyByFile map[uint32]int64
		if targetFileIDs == nil {
			copyByFile = make(map[uint32]int64)
		}
		var seenGroupedRecords map[groupedRecordKey]struct{}

		roots, err := maintenanceRootsForSnapshotWithContext(ctx, snap)
		if err != nil {
			return nil, nil, err
		}
		roots = dedupeMaintenanceRootsByRootID(roots)
		if len(roots) == 0 {
			return liveByChunk, copyByFile, nil
		}

		if err := db.collectValueLogLiveBytesByChunkDirectForTargets(ctx, snap, roots, liveByChunk, copyByFile, &seenGroupedRecords, chunkBytes, targetFileIDs); err != nil {
			return nil, nil, err
		}
		return liveByChunk, copyByFile, nil
	}

	liveByChunk, copyByFile, err := estimate()
	if err != nil && errors.Is(err, valuelog.ErrFileNotFound) {
		if refreshErr := db.RefreshValueLogSet(); refreshErr != nil {
			return nil, nil, refreshErr
		}
		return estimate()
	}
	return liveByChunk, copyByFile, err
}

// collectValueLogLiveBytesByChunkDirect walks internal nodes and leaf pages
// directly using (*node.Node).ForEachLeafValuePtr, avoiding tree.Iterator key
// reconstruction and inline-value loading. Outer-leaf pointers are sorted in
// physical (FileID, Offset, SubIndex) order and processed in bounded waves with
// leaf-cache fast paths, SequentialReader grouped-frame reuse, and the shared
// bounded reachability extra-worker pool.
var testCollectValueLogLiveBytesByChunkDirectHook atomic.Pointer[func(*DB)]

func (db *DB) collectValueLogLiveBytesByChunkDirect(
	ctx context.Context,
	snap *Snapshot,
	roots []maintenanceRoot,
	liveByChunk map[valueLogChunkKey]int64,
	copyByFile map[uint32]int64,
	seenGroupedRecords *map[groupedRecordKey]struct{},
	chunkBytes int64,
) error {
	return db.collectValueLogLiveBytesByChunkDirectForTargets(ctx, snap, roots, liveByChunk, copyByFile, seenGroupedRecords, chunkBytes, nil)
}

func (db *DB) collectValueLogLiveBytesByChunkDirectForTargets(
	ctx context.Context,
	snap *Snapshot,
	roots []maintenanceRoot,
	liveByChunk map[valueLogChunkKey]int64,
	copyByFile map[uint32]int64,
	seenGroupedRecords *map[groupedRecordKey]struct{},
	chunkBytes int64,
	targetFileIDs map[uint32]struct{},
) error {
	if hook := testCollectValueLogLiveBytesByChunkDirectHook.Load(); hook != nil && *hook != nil {
		(*hook)(db)
	}
	set := snap.state.ValueLogSet
	observePtr := func(ptr page.ValuePtr) error {
		if targetFileIDs != nil {
			if _, ok := targetFileIDs[ptr.FileID]; !ok {
				return nil
			}
		}
		return db.collectValueLogPtrLiveBytes(ptr, seenGroupedRecords, set, func(ptr page.ValuePtr, recordLen uint32) error {
			chunkOffset, err := valueLogChunkOffsetForPtr(ptr, chunkBytes)
			if err != nil {
				return err
			}
			// Chunk/file byte budgets include the CRC preceding ptr.Offset;
			// copyByFile excludes it to match execution MaxCopiedBytes accounting.
			liveByChunk[valueLogChunkKey{fileID: ptr.FileID, chunkOffset: chunkOffset}] += int64(recordLen) + 4
			if copyByFile != nil {
				copyByFile[ptr.FileID] += int64(recordLen)
			}
			return nil
		})
	}

	verifyAlways := snap.idx.pager.VerifyOnRead()
	readChecksum := snap.reader.ReadChecksumEnabled()
	const maxPendingOuterLeaves = 4 << 20
	const maxWaveLeaves = 65536
	childStacks := make([][]uint64, 0, 8)
	var pendingOuterLeaves []pendingOuterLeaf

	flushPendingOuterLeaves := func() error {
		if len(pendingOuterLeaves) == 0 {
			return nil
		}
		defer func() { pendingOuterLeaves = pendingOuterLeaves[:0] }()
		if len(pendingOuterLeaves) > 1 {
			slices.SortFunc(pendingOuterLeaves, func(a, b pendingOuterLeaf) int {
				if a.fileID != b.fileID {
					return cmp.Compare(a.fileID, b.fileID)
				}
				if a.offset != b.offset {
					return cmp.Compare(a.offset, b.offset)
				}
				if a.groupedSubIndex() != b.groupedSubIndex() {
					return cmp.Compare(a.groupedSubIndex(), b.groupedSubIndex())
				}
				return cmp.Compare(a.pageID, b.pageID)
			})
		}

		type chunkRange struct{ start, end int }
		type workerResult struct {
			err  error
			ptrs []page.ValuePtr
		}
		maxWorkers := runtime.GOMAXPROCS(0)
		if maxCap := cap(reachabilityExtraWorkerTokens) + 1; maxWorkers > maxCap {
			maxWorkers = maxCap
		}
		if maxWorkers < 1 {
			maxWorkers = 1
		}

		processRange := func(r chunkRange) workerResult {
			var wr workerResult
			var win valuelog.ReadAheadWindow
			var seqReader *valuelog.SequentialReader
			var seqReaderTried bool
			var scratch []byte
			ensureSeqReader := func() *valuelog.SequentialReader {
				if !seqReaderTried {
					seqReaderTried = true
					if vset, ok := snap.reader.vlogs.(*valuelog.Set); ok && vset != nil {
						seqReader = vset.NewSequentialReader()
					}
				}
				return seqReader
			}
			ensureScratch := func() []byte {
				if cap(scratch) < page.PageSize {
					scratch = make([]byte, 0, page.PageSize)
				}
				return scratch[:0]
			}
			defer func() {
				if seqReader != nil {
					seqReader.Close()
				}
			}()
			var (
				missItems []pendingOuterLeaf
				missVPtrs []page.ValuePtr
				missDst   [][]byte
				missArena []byte
			)
			scanLeafBytes := func(itemPtr page.LeafLogPtr, data []byte, state tree.LeafLogPageReadState, lease tree.LeafLogPageViewLease) error {
				if len(data) != page.PageSize {
					return fmt.Errorf("vlog-rewrite: invalid outer leaf size %d for file=%d offset=%d", len(data), itemPtr.FileID, itemPtr.Offset)
				}
				n := node.NewNodeView(data)
				if readChecksum && !(state.PageChecksumVerified && state.RecordChecksumVerified) {
					if !n.VerifyChecksum() {
						return fmt.Errorf("vlog-rewrite: checksum mismatch on outer leaf file=%d offset=%d", itemPtr.FileID, itemPtr.Offset)
					}
					if state.RecordChecksumVerified && state.CacheEntryPresent {
						if marker, ok := lease.(tree.LeafLogPageViewChecksumMarker); ok {
							marker.MarkLeafLogPageViewChecksumVerified()
						} else {
							snap.reader.MarkLeafLogPageChecksumVerified(itemPtr)
						}
					}
				}
				if n.Type() != page.PageTypeLeaf {
					return fmt.Errorf("vlog-rewrite: invalid outer leaf page type %d for file=%d offset=%d", n.Type(), itemPtr.FileID, itemPtr.Offset)
				}
				return n.ForEachLeafValuePtr(func(ptr page.ValuePtr) error {
					if !page.IsValueLogFileID(ptr.FileID) {
						return nil
					}
					if targetFileIDs != nil {
						if _, ok := targetFileIDs[ptr.FileID]; !ok {
							return nil
						}
					}
					wr.ptrs = append(wr.ptrs, ptr)
					return nil
				})
			}

			var frameSummary valuelog.LeafFrameValuePtrSummary
			summaryVSet, _ := snap.reader.vlogs.(*valuelog.Set)

			nextCtxCheck := r.start
			for j := r.start; j < r.end; {
				if j >= nextCtxCheck {
					if err := ctx.Err(); err != nil {
						wr.err = err
						return wr
					}
					nextCtxCheck = j + 64
				}
				first := pendingOuterLeaves[j]
				firstPtr := first.ptr()
				runEnd := j + 1
				if firstPtr.IsGrouped() {
					for runEnd < r.end &&
						pendingOuterLeaves[runEnd].fileID == first.fileID &&
						pendingOuterLeaves[runEnd].offset == first.offset {
						runEnd++
					}
				}

				if summaryVSet != nil && firstPtr.IsGrouped() {
					firstNeed := -1
					for idx := j; idx < runEnd; idx++ {
						if !pendingOuterLeaves[idx].ptr().HasKnownNoValuePtrs() {
							firstNeed = idx
							break
						}
					}
					if firstNeed < 0 {
						j = runEnd
						continue
					}
					hasSummary, sumErr := summaryVSet.ReadLeafFrameValuePtrSummary(pendingOuterLeaves[firstNeed].ptr().ValuePtr(), readChecksum, &frameSummary)
					if sumErr != nil {
						wr.err = sumErr
						return wr
					}
					if hasSummary {
						for idx := j; idx < runEnd; idx++ {
							itemPtr := pendingOuterLeaves[idx].ptr()
							if itemPtr.HasKnownNoValuePtrs() {
								continue
							}
							for _, ptr := range frameSummary.SubIndexPtrs(itemPtr.GroupedSubIndex()) {
								if !page.IsValueLogFileID(ptr.FileID) {
									continue
								}
								if targetFileIDs != nil {
									if _, ok := targetFileIDs[ptr.FileID]; !ok {
										continue
									}
								}
								wr.ptrs = append(wr.ptrs, ptr)
							}
						}
						j = runEnd
						continue
					}
				}

				if runEnd-j == 1 {
					if firstPtr.HasKnownNoValuePtrs() {
						j = runEnd
						continue
					}
					data, lease, ok, state, err := snap.reader.ReadLeafLogPageUnsafeViewWithState(firstPtr)
					if err != nil {
						wr.err = err
						return wr
					}
					if !ok {
						if sr := ensureSeqReader(); sr != nil {
							data, err = sr.ReadAppend(firstPtr.ValuePtr(), ensureScratch())
							if err != nil {
								wr.err = err
								return wr
							}
							scratch = data[:0]
							state = tree.LeafLogPageReadState{RecordChecksumVerified: readChecksum}
						} else {
							data, _, state, err = snap.reader.ReadLeafLogPageUnsafeToWithStateAndWindow(firstPtr, ensureScratch(), &win)
							if err != nil {
								wr.err = err
								return wr
							}
						}
					}
					scanErr := scanLeafBytes(firstPtr, data, state, lease)
					if lease != nil {
						lease.ReleaseLeafLogPageView()
					}
					if scanErr != nil {
						wr.err = scanErr
						return wr
					}
					scratch = scratch[:0]
					j = runEnd
					continue
				}

				missItems = missItems[:0]
				missVPtrs = missVPtrs[:0]
				for idx := j; idx < runEnd; idx++ {
					item := pendingOuterLeaves[idx]
					itemPtr := item.ptr()
					if itemPtr.HasKnownNoValuePtrs() {
						continue
					}
					data, lease, ok, state, err := snap.reader.ReadLeafLogPageUnsafeViewWithState(itemPtr)
					if err != nil {
						wr.err = err
						return wr
					}
					if ok {
						scanErr := scanLeafBytes(itemPtr, data, state, lease)
						if lease != nil {
							lease.ReleaseLeafLogPageView()
						}
						if scanErr != nil {
							wr.err = scanErr
							return wr
						}
						continue
					}
					missItems = append(missItems, item)
					missVPtrs = append(missVPtrs, itemPtr.ValuePtr())
				}

				if len(missItems) > 0 {
					if sr := ensureSeqReader(); sr != nil {
						seqState := tree.LeafLogPageReadState{RecordChecksumVerified: readChecksum}
						for _, item := range missItems {
							itemPtr := item.ptr()
							data, err := sr.ReadAppend(itemPtr.ValuePtr(), ensureScratch())
							if err != nil {
								wr.err = err
								return wr
							}
							scratch = data[:0]
							if scanErr := scanLeafBytes(itemPtr, data, seqState, nil); scanErr != nil {
								wr.err = scanErr
								return wr
							}
						}
					} else if len(missItems) == 1 {
						itemPtr := missItems[0].ptr()
						data, _, state, err := snap.reader.ReadLeafLogPageUnsafeToWithStateAndWindow(itemPtr, ensureScratch(), &win)
						if err != nil {
							wr.err = err
							return wr
						}
						if scanErr := scanLeafBytes(itemPtr, data, state, nil); scanErr != nil {
							wr.err = scanErr
							return wr
						}
						scratch = scratch[:0]
					} else {
						needBytes := len(missItems) * page.PageSize
						if cap(missArena) < needBytes {
							missArena = make([]byte, needBytes)
						} else {
							missArena = missArena[:needBytes]
						}
						if cap(missDst) < len(missItems) {
							missDst = make([][]byte, len(missItems))
						} else {
							missDst = missDst[:len(missItems)]
						}
						for mi := range missItems {
							off := mi * page.PageSize
							missDst[mi] = missArena[off : off : off+page.PageSize]
						}
						vals, err := snap.reader.ReadUnsafeAppendBatchWithWindow(missVPtrs, missDst, &win)
						if err != nil {
							wr.err = err
							return wr
						}
						batchState := tree.LeafLogPageReadState{RecordChecksumVerified: readChecksum}
						for mi, item := range missItems {
							if scanErr := scanLeafBytes(item.ptr(), vals[mi], batchState, nil); scanErr != nil {
								wr.err = scanErr
								return wr
							}
						}
					}
				}
				j = runEnd
			}
			return wr
		}

		nTotal := len(pendingOuterLeaves)
		chunks := make([]chunkRange, 0, maxWorkers)
		for waveStart := 0; waveStart < nTotal; {
			waveEnd := waveStart + maxWaveLeaves
			if waveEnd >= nTotal {
				waveEnd = nTotal
			} else {
				for waveEnd < nTotal &&
					pendingOuterLeaves[waveEnd].fileID == pendingOuterLeaves[waveEnd-1].fileID &&
					pendingOuterLeaves[waveEnd].offset == pendingOuterLeaves[waveEnd-1].offset {
					waveEnd++
				}
			}
			waveLen := waveEnd - waveStart
			results := func() []workerResult {
				extraWorkers := 0
				if maxWorkers > 1 && waveLen >= 32 {
					extraWorkers = acquireReachabilityExtraWorkers(maxWorkers - 1)
				}
				defer releaseReachabilityExtraWorkers(extraWorkers)

				workers := 1 + extraWorkers
				chunks = chunks[:0]
				if workers <= 1 {
					chunks = append(chunks, chunkRange{start: waveStart, end: waveEnd})
				} else {
					pos := waveStart
					for w := 0; w < workers && pos < waveEnd; w++ {
						end := waveStart + waveLen*(w+1)/workers
						if end <= pos {
							end = pos + 1
						}
						for end < waveEnd &&
							pendingOuterLeaves[end].fileID == pendingOuterLeaves[end-1].fileID &&
							pendingOuterLeaves[end].offset == pendingOuterLeaves[end-1].offset {
							end++
						}
						if end > waveEnd {
							end = waveEnd
						}
						chunks = append(chunks, chunkRange{start: pos, end: end})
						pos = end
					}
				}

				res := make([]workerResult, len(chunks))
				if len(chunks) == 1 {
					res[0] = processRange(chunks[0])
					return res
				}
				var wg sync.WaitGroup
				for ci := 1; ci < len(chunks); ci++ {
					wg.Add(1)
					go func(idx int, r chunkRange) {
						defer wg.Done()
						res[idx] = processRange(r)
					}(ci, chunks[ci])
				}
				res[0] = processRange(chunks[0])
				wg.Wait()
				return res
			}()
			for i := range results {
				if results[i].err != nil {
					return results[i].err
				}
			}
			for i := range results {
				ptrs := results[i].ptrs
				for pi, ptr := range ptrs {
					if pi&255 == 0 {
						if err := ctx.Err(); err != nil {
							return err
						}
					}
					if err := observePtr(ptr); err != nil {
						return err
					}
				}
			}
			waveStart = waveEnd
		}
		return nil
	}

	var walk func(uint64, int) error
	walk = func(pageID uint64, depth int) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		data, err := snap.idx.pager.Get(pageID)
		if err != nil {
			return err
		}
		n := node.NewNodeView(data)
		if verifyAlways || !snap.idx.pager.IsVerified(pageID) {
			if !n.VerifyChecksum() {
				return fmt.Errorf("vlog-rewrite: checksum mismatch on page %d", pageID)
			}
			if !verifyAlways {
				snap.idx.pager.MarkVerified(pageID)
			}
		}

		switch n.Type() {
		case page.PageTypePrimaryDirectory:
			directory, err := node.DecodePrimaryDirectory(data)
			if err != nil {
				return err
			}
			base, _ := directory.Base()
			baseImage, err := snap.idx.pager.Get(base.Ref.Page)
			if err != nil {
				return err
			}
			if !node.VerifyPrimaryOperand(base, baseImage) {
				return fmt.Errorf("vlog-rewrite primary %d base %d: %w", pageID, base.Ref.Page, node.ErrPrimaryDirectory)
			}
			children := []uint64{base.Ref.Page}
			for i := 0; i < directory.Count(); i++ {
				component, _ := directory.Entry(i)
				if component.InlineAbsence() {
					continue
				}
				if component.Operand.Ref.Kind != page.ChildRefPage {
					return node.ErrPrimaryDirectory
				}
				image, err := snap.idx.pager.Get(component.Operand.Ref.Page)
				if err != nil {
					return err
				}
				if err = node.ValidatePrimaryComponent(component, image); err != nil {
					return fmt.Errorf("vlog-rewrite primary %d component %d key %q: %w", pageID, component.Operand.Ref.Page, component.Key, err)
				}
				children = append(children, component.Operand.Ref.Page)
			}
			for _, childID := range children {
				if err := walk(childID, depth+1); err != nil {
					return err
				}
			}
			return nil
		case page.PageTypeLeaf:
			return n.ForEachLeafValuePtr(observePtr)
		case page.PageTypeInternal:
			for len(childStacks) <= depth {
				childStacks = append(childStacks, nil)
			}
			children := childStacks[depth][:0]
			err := n.WalkInternalChildren(&children, func(ptr page.LeafLogPtr) error {
				pendingOuterLeaves = append(pendingOuterLeaves, makePendingOuterLeaf(pageID, ptr, 0))
				if len(pendingOuterLeaves) >= maxPendingOuterLeaves {
					return flushPendingOuterLeaves()
				}
				return nil
			})
			if err != nil {
				childStacks[depth] = children[:0]
				return err
			}
			if len(children) > 1 {
				slices.Sort(children)
			}
			childStacks[depth] = children
			for i := 0; i < len(children); i++ {
				if err := walk(children[i], depth+1); err != nil {
					childStacks[depth] = children[:0]
					return err
				}
			}
			childStacks[depth] = children[:0]
			return nil
		default:
			return fmt.Errorf("vlog-rewrite: invalid page type %d on page %d", n.Type(), pageID)
		}
	}

	for _, root := range roots {
		if root.rootID == 0 {
			continue
		}
		if err := walk(root.rootID, 0); err != nil {
			return err
		}
	}
	return flushPendingOuterLeaves()
}

func (db *DB) collectValueLogLiveBytesByChunk(ctx context.Context, it iterator.UnsafeIterator, liveByChunk map[valueLogChunkKey]int64, seenGroupedRecords *map[groupedRecordKey]struct{}, set *valuelog.Set, chunkBytes int64) error {
	return db.collectValueLogLiveBytesByChunkWithCopy(ctx, it, liveByChunk, nil, seenGroupedRecords, set, chunkBytes)
}

func (db *DB) collectValueLogLiveBytesByChunkWithCopy(ctx context.Context, it iterator.UnsafeIterator, liveByChunk map[valueLogChunkKey]int64, copyByFile map[uint32]int64, seenGroupedRecords *map[groupedRecordKey]struct{}, set *valuelog.Set, chunkBytes int64) error {
	for it.Valid() {
		if err := ctx.Err(); err != nil {
			return err
		}
		_, ptr, flags := it.UnsafeEntry()
		if flags&node.FlagPointer == 0 || !page.IsValueLogFileID(ptr.FileID) {
			it.Next()
			continue
		}
		if err := db.collectValueLogPtrLiveBytes(ptr, seenGroupedRecords, set, func(ptr page.ValuePtr, recordLen uint32) error {
			chunkOffset, err := valueLogChunkOffsetForPtr(ptr, chunkBytes)
			if err != nil {
				return err
			}
			// Chunk/file byte budgets include the CRC preceding ptr.Offset;
			// copyByFile excludes it to match execution MaxCopiedBytes accounting.
			liveByChunk[valueLogChunkKey{fileID: ptr.FileID, chunkOffset: chunkOffset}] += int64(recordLen) + 4
			if copyByFile != nil {
				copyByFile[ptr.FileID] += int64(recordLen)
			}
			return nil
		}); err != nil {
			return err
		}
		it.Next()
	}
	return it.Error()
}

func (db *DB) ValueLogRewriteChunkPlan(ctx context.Context, opts ValueLogRewriteOnlineOptions, chunkBytes int64) (ValueLogRewriteChunkPlan, error) {
	var plan ValueLogRewriteChunkPlan
	if db == nil {
		return plan, fmt.Errorf("missing db")
	}
	if db.valueLogManager == nil {
		return plan, fmt.Errorf("value log manager unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return plan, err
	}
	chunkBytes = normalizeValueLogRewriteChunkBytes(chunkBytes)
	plan.ChunkBytes = chunkBytes
	if err := db.publishValueLogSetNoRefresh(); err != nil {
		return plan, err
	}

	set := db.valueLogManager.CurrentSetNoRefresh()
	if set == nil || len(set.Files) == 0 {
		if set != nil {
			_ = db.valueLogManager.Release(set)
		}
		if err := db.valueLogManager.Refresh(); err != nil {
			return plan, err
		}
		set = db.valueLogManager.CurrentSetNoRefresh()
	}
	if set != nil {
		defer func() { _ = db.valueLogManager.Release(set) }()
	}
	if set == nil || len(set.Files) == 0 {
		return plan, nil
	}
	files := db.valueOnlyValueLogFiles(set.Files)
	if len(files) == 0 {
		return plan, nil
	}

	fileIDs := make([]uint32, 0, len(files))
	for id := range files {
		fileIDs = append(fileIDs, id)
	}
	sort.Slice(fileIDs, func(i, j int) bool { return fileIDs[i] < fileIDs[j] })
	for _, id := range fileIDs {
		size := fileSize(files[id])
		if size <= 0 {
			continue
		}
		plan.BytesTotal += size
		for chunkOffset := int64(0); chunkOffset < size; chunkOffset += chunkBytes {
			plan.ChunksTotal++
		}
	}

	active := currentValueLogIDs(&valuelog.Set{Files: files})
	var liveByChunk map[valueLogChunkKey]int64
	var liveByFile map[uint32]int64
	var copyByFile map[uint32]int64
	var selectedChunks []ValueLogRewritePlanChunk
	var selectionStats rewriteSourceSelectionStats
	var usedLedgerPlan bool
	var err error
	if rewritePlanNeedsLiveEstimate(opts) {
		if db.indexOuterLeavesInValueLog &&
			len(opts.SourceFileIDs) == 0 &&
			!hasExplicitRewriteChunks(opts) &&
			(!opts.CodecUpgradeToZSTD || !db.valueLogRewriteTargetCodecIsZSTDForTier(opts.compressionTier)) {
			var ledgerRes valueLogChunkPlanLedgerResult
			ledgerRes, usedLedgerPlan, err = db.tryValueLogChunkPlanFromLedger(ctx, opts, files, fileIDs, active, chunkBytes)
			if err != nil {
				return plan, err
			}
			if usedLedgerPlan {
				liveByFile = ledgerRes.liveByFile
				copyByFile = ledgerRes.copyByFile
				selectedChunks = ledgerRes.selectedChunks
				selectionStats = ledgerRes.selectionStats
				plan.BytesLive = ledgerRes.bytesLive
				plan.BytesStale = ledgerRes.bytesStale
			}
		}
		if !usedLedgerPlan {
			liveByChunk, copyByFile, err = db.estimateValueLogLiveAndCopyBytesByChunk(ctx, chunkBytes)
			if err != nil {
				return plan, err
			}
			for _, id := range fileIDs {
				size := fileSize(files[id])
				if size <= 0 {
					continue
				}
				for chunkOffset := int64(0); chunkOffset < size; chunkOffset += chunkBytes {
					chunkTotal := chunkBytes
					if remaining := size - chunkOffset; remaining < chunkTotal {
						chunkTotal = remaining
					}
					live := liveByChunk[valueLogChunkKey{fileID: id, chunkOffset: chunkOffset}]
					if live < 0 {
						live = 0
					}
					if live > chunkTotal {
						live = chunkTotal
					}
					plan.BytesLive += live
					plan.BytesStale += chunkTotal - live
				}
			}
		}
	}

	if err := ctx.Err(); err != nil {
		return plan, err
	}
	if !usedLedgerPlan {
		selectedChunks, selectionStats = selectRewriteSourceChunksWithStats(opts, files, active, liveByChunk, chunkBytes)
	}
	plan.AgeBlockedChunks = selectionStats.ageBlockedSegments
	plan.AgeBlockedBytesTotal = selectionStats.ageBlockedBytesTotal
	plan.AgeBlockedBytesLive = selectionStats.ageBlockedBytesLive
	plan.AgeBlockedBytesStale = selectionStats.ageBlockedBytesStale
	plan.AgeBlockedMinRemainingAge = selectionStats.ageBlockedMinRemainingAge
	plan.SourceChunks = selectedChunks
	plan.ChunksSelected = len(selectedChunks)
	for _, chunk := range selectedChunks {
		plan.SelectedBytesTotal += chunk.BytesTotal
		plan.SelectedBytesLive += chunk.BytesLive
		plan.SelectedBytesStale += chunk.BytesStale
	}
	if len(selectedChunks) == 0 && opts.CodecUpgradeToZSTD && db.valueLogRewriteTargetCodecIsZSTDForTier(opts.compressionTier) {
		// Codec promotion is evaluated only at segment granularity; signal
		// fallback conservatively so callers never skip eligible upgrades.
		plan.SegmentFallbackPossible = true
	} else if len(selectedChunks) == 0 && (liveByChunk != nil || liveByFile != nil) {
		if liveByFile == nil {
			// Sum raw per-chunk live counts (a single record crossing a chunk
			// boundary is attributed to its starting chunk) and clamp only the
			// final per-file total to physical file size.
			liveByFile = make(map[uint32]int64, len(fileIDs))
			for key, live := range liveByChunk {
				if live > 0 {
					liveByFile[key.fileID] += live
				}
			}
			for _, id := range fileIDs {
				size := fileSize(files[id])
				if size <= 0 {
					continue
				}
				if liveByFile[id] > size {
					liveByFile[id] = size
				}
			}
		}
		segFiles := files
		var remoteSegs int
		var remoteBytes int64
		if !opts.AllowRemoteRehydration {
			segFiles, remoteSegs, remoteBytes = splitLocalAndRemoteValueLogFiles(files)
		}
		if len(segFiles) > 0 {
			segOpts := opts
			segOpts.CodecUpgradeToZSTD = false
			segOpts.reservedRewriteLanes = db.valueLogManager.ReservedRewriteLanes()
			segOpts.coalesceWritableFileIDs = db.currentWritableFileIDSet()
			segOpts.coalesceTargetSegmentBytes = db.effectiveValueLogRewriteMaxSegmentBytes(segOpts)
			segOpts.coalesceSkipGroups, segOpts.coalesceSaturated = db.snapshotRewriteCoalesceSkipState()
			segOpts.coalesceCopyBytesByID = copyByFile
			segIDs, segStats, segErr := selectRewriteSourceSegmentsWithStatsForCodecWithSizes(ctx, segOpts, segFiles, active, liveByFile, false, nil)
			if segErr != nil {
				return plan, segErr
			}
			if len(segIDs) > 0 {
				segPlan := buildValueLogRewritePlanFromSelection(segFiles, liveByFile, segIDs, segStats)
				segPlan.RemoteImmutableSkippedSegments = remoteSegs
				segPlan.RemoteImmutableSkippedBytes = remoteBytes
				plan.SegmentFallbackPlan = &segPlan
				plan.SegmentFallbackPossible = true
			}
		}
	}
	return plan, nil
}

func buildValueLogRewritePlanFromSelection(
	files map[uint32]*valuelog.File,
	liveByID map[uint32]int64,
	sourceIDs map[uint32]struct{},
	selectionStats rewriteSourceSelectionStats,
) ValueLogRewritePlan {
	var plan ValueLogRewritePlan
	plan.SegmentsTotal = len(files)
	for id, f := range files {
		if f == nil {
			continue
		}
		size := fileSize(f)
		if size <= 0 {
			continue
		}
		plan.BytesTotal += size
		if liveByID != nil {
			live := liveByID[id]
			if live < 0 {
				live = 0
			}
			if live > size {
				live = size
			}
			plan.BytesLive += live
			plan.BytesStale += size - live
		}
	}
	plan.AgeBlockedSegments = selectionStats.ageBlockedSegments
	plan.AgeBlockedBytesTotal = selectionStats.ageBlockedBytesTotal
	plan.AgeBlockedBytesLive = selectionStats.ageBlockedBytesLive
	plan.AgeBlockedBytesStale = selectionStats.ageBlockedBytesStale
	plan.AgeBlockedMinRemainingAge = selectionStats.ageBlockedMinRemainingAge
	plan.CodecUpgradeSkippedPareto = selectionStats.codecUpgradeSkippedPareto
	plan.CodecUpgradeSkippedIncompressible = selectionStats.codecUpgradeSkippedIncompressible
	if len(sourceIDs) == 0 {
		return plan
	}
	plan.SourceFileIDs = make([]uint32, 0, len(sourceIDs))
	for id := range sourceIDs {
		plan.SourceFileIDs = append(plan.SourceFileIDs, id)
	}
	sort.Slice(plan.SourceFileIDs, func(i, j int) bool { return plan.SourceFileIDs[i] < plan.SourceFileIDs[j] })
	plan.SegmentsSelected = len(plan.SourceFileIDs)
	if liveByID != nil {
		plan.SelectedSegments = make([]ValueLogRewritePlanSegment, 0, len(plan.SourceFileIDs))
	}
	for _, id := range plan.SourceFileIDs {
		f := files[id]
		if f == nil {
			continue
		}
		size := fileSize(f)
		if size <= 0 {
			continue
		}
		plan.SelectedBytesTotal += size
		_, codecUpgradeEligible := selectionStats.codecUpgradeIDs[id]
		if codecUpgradeEligible {
			plan.CodecUpgradeSegments++
			plan.CodecUpgradeBytes += size
		}
		if liveByID == nil {
			continue
		}
		live := liveByID[id]
		if live < 0 {
			live = 0
		}
		if live > size {
			live = size
		}
		plan.SelectedBytesLive += live
		stale := size - live
		plan.SelectedBytesStale += stale
		staleRatio := float64(0)
		if size > 0 && stale > 0 {
			staleRatio = float64(stale) / float64(size)
		}
		_, coalesceOnly := selectionStats.coalesceOnlyIDs[id]
		_, coalescePeer := selectionStats.coalescePeerIDs[id]
		plan.SelectedSegments = append(plan.SelectedSegments, ValueLogRewritePlanSegment{
			FileID:               id,
			BytesTotal:           size,
			BytesLive:            live,
			BytesStale:           stale,
			StaleRatio:           staleRatio,
			CodecUpgradeEligible: codecUpgradeEligible,
			CoalesceOnly:         coalesceOnly,
			CoalescePeer:         coalescePeer,
		})
	}
	return plan
}

type valueLogChunkPlanLedgerResult struct {
	liveByFile     map[uint32]int64
	copyByFile     map[uint32]int64
	selectedChunks []ValueLogRewritePlanChunk
	selectionStats rewriteSourceSelectionStats
	bytesLive      int64
	bytesStale     int64
}

type valueLogChunkPlanLedgerEval struct {
	singleChunkCandidates []rewriteSourceChunk
	multiChunkTargets     map[uint32]struct{}
	multiChunkTargetIDs   []uint32
	youngMultiChunkIDs    []uint32
	ageBlockedStats       rewriteSourceSelectionStats
}

func appendRewriteSourceChunkCandidate(
	candidates []rewriteSourceChunk,
	fileID uint32,
	chunkOffset int64,
	chunkTotal int64,
	live int64,
	minStaleRatio float64,
	minStaleBytes int64,
	minStaleBytesCapRatio float64,
) []rewriteSourceChunk {
	if chunkTotal <= 0 {
		return candidates
	}
	if live < 0 {
		live = 0
	}
	if live > chunkTotal {
		live = chunkTotal
	}
	stale := chunkTotal - live
	if live == 0 || stale <= 0 {
		return candidates
	}
	staleRatio := float64(stale) / float64(chunkTotal)
	if minStaleRatio > 0 && staleRatio < minStaleRatio {
		return candidates
	}
	effectiveMinStaleBytes := minStaleBytes
	if effectiveMinStaleBytes > 0 && minStaleBytesCapRatio > 0 {
		capBytes := int64(math.Ceil(float64(chunkTotal) * minStaleBytesCapRatio))
		if capBytes < 1 {
			capBytes = 1
		}
		if effectiveMinStaleBytes > capBytes {
			effectiveMinStaleBytes = capBytes
		}
	}
	if effectiveMinStaleBytes > 0 && stale < effectiveMinStaleBytes {
		return candidates
	}
	return append(candidates, rewriteSourceChunk{
		fileID:      fileID,
		chunkOffset: chunkOffset,
		totalBytes:  chunkTotal,
		liveBytes:   live,
		staleBytes:  stale,
		staleRatio:  staleRatio,
	})
}

func finalizeRewriteSourceChunkSelection(opts ValueLogRewriteOnlineOptions, candidates []rewriteSourceChunk) []ValueLogRewritePlanChunk {
	if len(candidates) == 0 {
		return nil
	}
	explicitSources := len(opts.SourceFileIDs) > 0
	maxSourceSegments := opts.MaxSourceSegments
	maxSourceBytes := opts.MaxSourceBytes

	sort.SliceStable(candidates, func(i, j int) bool {
		a := candidates[i]
		b := candidates[j]
		if a.staleRatio != b.staleRatio {
			return a.staleRatio > b.staleRatio
		}
		if a.staleBytes != b.staleBytes {
			return a.staleBytes > b.staleBytes
		}
		if a.liveBytes != b.liveBytes {
			return a.liveBytes < b.liveBytes
		}
		if a.fileID != b.fileID {
			return a.fileID < b.fileID
		}
		return a.chunkOffset < b.chunkOffset
	})

	selected := make([]ValueLogRewritePlanChunk, 0, len(candidates))
	selectedBytes := int64(0)
	selectedIDs := make(map[uint32]struct{}, maxSourceSegments)
	for _, candidate := range candidates {
		if !explicitSources {
			if maxSourceBytes > 0 {
				next := selectedBytes + candidate.liveBytes
				if next > maxSourceBytes && len(selected) > 0 {
					continue
				}
			}
			if maxSourceSegments > 0 {
				if _, ok := selectedIDs[candidate.fileID]; !ok && len(selectedIDs) >= maxSourceSegments {
					continue
				}
			}
		}
		selected = append(selected, ValueLogRewritePlanChunk{
			FileID:      candidate.fileID,
			ChunkOffset: candidate.chunkOffset,
			BytesTotal:  candidate.totalBytes,
			BytesLive:   candidate.liveBytes,
			BytesStale:  candidate.staleBytes,
			StaleRatio:  candidate.staleRatio,
		})
		selectedBytes += candidate.liveBytes
		selectedIDs[candidate.fileID] = struct{}{}
	}
	return selected
}

// evaluateValueLogChunkPlanFromLedger partitions files using exact per-file
// live-byte totals from valueLogSegmentLedger:
//   - Age-blocked files (age < MinSegmentAge) are accounted directly in O(1).
//   - Mature single-chunk files (size <= chunkBytes) have only one chunk at
//     offset 0 whose exact live bytes equal the file total, so they are
//     evaluated directly without walking outer leaves.
//   - Mature multi-chunk files (size > chunkBytes) are added to
//     multiChunkTargets only when their file-level stale bytes can satisfy the
//     chunk thresholds.
func evaluateValueLogChunkPlanFromLedger(
	opts ValueLogRewriteOnlineOptions,
	files map[uint32]*valuelog.File,
	fileIDs []uint32,
	active map[uint32]struct{},
	liveByFile map[uint32]int64,
	chunkBytes int64,
	now time.Time,
) valueLogChunkPlanLedgerEval {
	var eval valueLogChunkPlanLedgerEval
	chunkBytes = normalizeValueLogRewriteChunkBytes(chunkBytes)
	minStaleRatio := normalizeStaleRatio(opts.MinSegmentStaleRatio)
	minStaleBytes := opts.MinSegmentStaleBytes
	minStaleBytesCapRatio := normalizeStaleRatio(opts.MinSegmentStaleBytesCapRatio)
	minSegmentAge := opts.MinSegmentAge
	protectedIDs := rewriteProtectedFileIDs(opts, files)

	for _, id := range fileIDs {
		f := files[id]
		if f == nil {
			continue
		}
		if !opts.AllowRemoteRehydration && f.IsRemote() {
			continue
		}
		if _, ok := active[id]; ok {
			continue
		}
		if _, ok := protectedIDs[id]; ok {
			continue
		}
		size := fileSize(f)
		if size <= 0 {
			continue
		}
		live := liveByFile[id]
		if live < 0 {
			live = 0
		}
		if live > size {
			live = size
		}
		stale := size - live

		if minSegmentAge > 0 && f.Path != "" {
			if info, err := os.Stat(f.Path); err == nil {
				if age := now.Sub(info.ModTime()); age < minSegmentAge {
					remaining := minSegmentAge - age
					if remaining < 0 {
						remaining = 0
					}
					if eval.ageBlockedStats.ageBlockedMinRemainingAge == 0 || remaining < eval.ageBlockedStats.ageBlockedMinRemainingAge {
						eval.ageBlockedStats.ageBlockedMinRemainingAge = remaining
					}
					if size <= chunkBytes || live == 0 {
						// Single-chunk and zero-live files cannot have a record
						// cross a chunk boundary, so file-level ledger totals
						// match per-chunk clamped AgeBlocked* totals exactly.
						chunks := int((size-1)/chunkBytes + 1)
						eval.ageBlockedStats.ageBlockedSegments += chunks
						eval.ageBlockedStats.ageBlockedBytesTotal += size
						eval.ageBlockedStats.ageBlockedBytesLive += live
						eval.ageBlockedStats.ageBlockedBytesStale += stale
					} else {
						// Multi-chunk young files with live records are scanned
						// via the targeted walk so per-chunk clamping matches
						// the full-scan AgeBlocked* accounting exactly.
						if eval.multiChunkTargets == nil {
							eval.multiChunkTargets = make(map[uint32]struct{})
						}
						eval.multiChunkTargets[id] = struct{}{}
						eval.youngMultiChunkIDs = append(eval.youngMultiChunkIDs, id)
					}
					continue
				}
			}
		}

		if live == 0 || stale <= 0 {
			continue
		}
		if size <= chunkBytes {
			eval.singleChunkCandidates = appendRewriteSourceChunkCandidate(
				eval.singleChunkCandidates,
				id,
				0,
				size,
				live,
				minStaleRatio,
				minStaleBytes,
				minStaleBytesCapRatio,
			)
			continue
		}

		canMeet := valueLogChunkSizeCanMeetThreshold(chunkBytes, stale, minStaleRatio, minStaleBytes, minStaleBytesCapRatio)
		if !canMeet {
			if tail := size % chunkBytes; tail > 0 {
				canMeet = valueLogChunkSizeCanMeetThreshold(tail, stale, minStaleRatio, minStaleBytes, minStaleBytesCapRatio)
			}
		}
		if canMeet {
			if eval.multiChunkTargets == nil {
				eval.multiChunkTargets = make(map[uint32]struct{})
			}
			eval.multiChunkTargets[id] = struct{}{}
			eval.multiChunkTargetIDs = append(eval.multiChunkTargetIDs, id)
		}
	}
	return eval
}

func (db *DB) tryValueLogChunkPlanFromLedger(
	ctx context.Context,
	opts ValueLogRewriteOnlineOptions,
	files map[uint32]*valuelog.File,
	fileIDs []uint32,
	active map[uint32]struct{},
	chunkBytes int64,
) (valueLogChunkPlanLedgerResult, bool, error) {
	ledger := db.valueLogSegmentLedger()
	if ledger == nil {
		return valueLogChunkPlanLedgerResult{}, false, nil
	}
	attempt := func() (_ valueLogChunkPlanLedgerResult, _ bool, err error) {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return valueLogChunkPlanLedgerResult{}, false, err
			}
		}
		snap := db.AcquireSnapshot()
		if snap == nil || snap.state == nil || snap.idx == nil || snap.idx.pager == nil {
			closeRewriteSnapshot(&err, snap)
			return valueLogChunkPlanLedgerResult{}, false, nil
		}
		defer closeRewriteSnapshot(&err, snap)

		basis, basisOK := captureValueLogSegmentLedgerBasis(snap)
		if !basisOK {
			return valueLogChunkPlanLedgerResult{}, false, nil
		}
		_, ledgerLive, ledgerCopy, ledgerSegmentVersions, ledgerSeedEpoch, ok := ledger.lookupChunkPlanTotals(db, basis, snap.state.ValueLogSet)
		if !ok {
			return valueLogChunkPlanLedgerResult{}, false, nil
		}

		var res valueLogChunkPlanLedgerResult
		res.copyByFile = ledgerCopy
		res.liveByFile = make(map[uint32]int64, len(fileIDs))
		for _, id := range fileIDs {
			size := fileSize(files[id])
			if size <= 0 {
				continue
			}
			live := ledgerLive[id]
			if live < 0 {
				live = 0
			}
			if live > size {
				live = size
			}
			res.liveByFile[id] = live
			res.bytesLive += live
			res.bytesStale += size - live
		}

		eval := evaluateValueLogChunkPlanFromLedger(opts, files, fileIDs, active, res.liveByFile, chunkBytes, time.Now())
		res.selectionStats = eval.ageBlockedStats
		candidates := eval.singleChunkCandidates

		if len(eval.multiChunkTargets) > 0 {
			targetLiveByChunk := make(map[valueLogChunkKey]int64)
			scanTargets, resolvedOK := ledger.resolveMultiChunkLiveBytes(ledgerSeedEpoch, ledgerSegmentVersions, eval.multiChunkTargets, files, chunkBytes, targetLiveByChunk)
			if !resolvedOK {
				// Ledger re-seeded or invalidated concurrently; fall back to
				// scanning all multi-chunk targets directly on snap.
				targetLiveByChunk = make(map[valueLogChunkKey]int64)
				scanTargets = eval.multiChunkTargets
			}
			if len(scanTargets) > 0 {
				roots, err := maintenanceRootsForSnapshotWithContext(ctx, snap)
				if err != nil {
					return valueLogChunkPlanLedgerResult{}, false, err
				}
				roots = dedupeMaintenanceRootsByRootID(roots)
				if len(roots) > 0 {
					var seenGroupedRecords map[groupedRecordKey]struct{}
					if err := db.collectValueLogLiveBytesByChunkDirectForTargets(ctx, snap, roots, targetLiveByChunk, nil, &seenGroupedRecords, chunkBytes, scanTargets); err != nil {
						return valueLogChunkPlanLedgerResult{}, false, err
					}
					if resolvedOK {
						ledger.storeMultiChunkCacheEntries(ledgerSeedEpoch, scanTargets, ledgerSegmentVersions, files, chunkBytes, targetLiveByChunk)
					}
				}
			}
			// Replace whole-file totals for scanned multi-chunk files with
			// exact per-chunk clamped totals to match the full-scan path.
			updateScannedTotals := func(id uint32, isYoung bool) {
				f := files[id]
				if f == nil {
					return
				}
				size := fileSize(f)
				if size <= 0 {
					return
				}
				prevLive := res.liveByFile[id]
				res.bytesLive -= prevLive
				res.bytesStale -= size - prevLive
				var fileClampedLive, fileClampedStale int64
				for chunkOffset := int64(0); chunkOffset < size; chunkOffset += chunkBytes {
					chunkTotal := chunkBytes
					if remaining := size - chunkOffset; remaining < chunkTotal {
						chunkTotal = remaining
					}
					live := targetLiveByChunk[valueLogChunkKey{fileID: id, chunkOffset: chunkOffset}]
					if live < 0 {
						live = 0
					}
					if live > chunkTotal {
						live = chunkTotal
					}
					stale := chunkTotal - live
					fileClampedLive += live
					fileClampedStale += stale
					if isYoung {
						res.selectionStats.ageBlockedSegments++
						res.selectionStats.ageBlockedBytesTotal += chunkTotal
						res.selectionStats.ageBlockedBytesLive += live
						res.selectionStats.ageBlockedBytesStale += stale
					}
				}
				res.bytesLive += fileClampedLive
				res.bytesStale += fileClampedStale
			}
			for _, id := range eval.youngMultiChunkIDs {
				updateScannedTotals(id, true)
			}
			minStaleRatio := normalizeStaleRatio(opts.MinSegmentStaleRatio)
			minStaleBytes := opts.MinSegmentStaleBytes
			minStaleBytesCapRatio := normalizeStaleRatio(opts.MinSegmentStaleBytesCapRatio)
			for _, id := range eval.multiChunkTargetIDs {
				updateScannedTotals(id, false)
				f := files[id]
				if f == nil {
					continue
				}
				size := fileSize(f)
				if size <= 0 {
					continue
				}
				for chunkOffset := int64(0); chunkOffset < size; chunkOffset += chunkBytes {
					chunkTotal := chunkBytes
					if remaining := size - chunkOffset; remaining < chunkTotal {
						chunkTotal = remaining
					}
					live := targetLiveByChunk[valueLogChunkKey{fileID: id, chunkOffset: chunkOffset}]
					candidates = appendRewriteSourceChunkCandidate(
						candidates,
						id,
						chunkOffset,
						chunkTotal,
						live,
						minStaleRatio,
						minStaleBytes,
						minStaleBytesCapRatio,
					)
				}
			}
		}

		res.selectedChunks = finalizeRewriteSourceChunkSelection(opts, candidates)
		return res, true, nil
	}

	res, used, err := attempt()
	if err != nil && errors.Is(err, valuelog.ErrFileNotFound) {
		if refreshErr := db.RefreshValueLogSet(); refreshErr != nil {
			return valueLogChunkPlanLedgerResult{}, false, refreshErr
		}
		return attempt()
	}
	return res, used, err
}

func rewriteProtectedFileIDs(opts ValueLogRewriteOnlineOptions, files map[uint32]*valuelog.File) map[uint32]struct{} {
	protectedIDs := make(map[uint32]struct{})
	if len(opts.ProtectedPaths) == 0 || len(files) == 0 {
		return protectedIDs
	}
	protectedPaths := make(map[string]struct{}, len(opts.ProtectedPaths))
	for _, path := range opts.ProtectedPaths {
		if path == "" {
			continue
		}
		protectedPaths[path] = struct{}{}
	}
	for id, f := range files {
		if f == nil || f.Path == "" {
			continue
		}
		if _, ok := protectedPaths[f.Path]; ok {
			protectedIDs[id] = struct{}{}
		}
	}
	if recent := recentValueLogIDsForProtectedPaths(&valuelog.Set{Files: files}, valueLogKeepRecentSegmentsPerLane, opts.ProtectedPaths); len(recent) > 0 {
		for id := range recent {
			protectedIDs[id] = struct{}{}
		}
	}
	return protectedIDs
}

// valueLogChunkSizeCanMeetThreshold reports whether a chunk of size chunkTotal
// belonging to a file with total stale bytes fileStale (and positive file live
// bytes) could satisfy selectRewriteSourceChunksWithStats's stale thresholds.
//
// Because selectRewriteSourceChunksWithStats requires live > 0 and stale > 0
// within the chunk, a single chunk can hold at most min(fileStale, chunkTotal-1)
// stale bytes. When MinSegmentStaleBytesCapRatio is set, minStaleBytes is
// conservatively capped using the same formula as segment selection so there
// are no false negatives even if chunk selection later applies the cap.
func valueLogChunkSizeCanMeetThreshold(chunkTotal, fileStale int64, minStaleRatio float64, minStaleBytes int64, minStaleBytesCapRatio float64) bool {
	if chunkTotal <= 1 || fileStale <= 0 {
		return false
	}
	maxChunkStale := fileStale
	if limit := chunkTotal - 1; maxChunkStale > limit {
		maxChunkStale = limit
	}
	if maxChunkStale <= 0 {
		return false
	}
	if minStaleRatio > 0 && float64(maxChunkStale)/float64(chunkTotal) < minStaleRatio {
		return false
	}
	effectiveMinStaleBytes := minStaleBytes
	if effectiveMinStaleBytes > 0 && minStaleBytesCapRatio > 0 {
		capBytes := int64(math.Ceil(float64(chunkTotal) * minStaleBytesCapRatio))
		if capBytes < 1 {
			capBytes = 1
		}
		if effectiveMinStaleBytes > capBytes {
			effectiveMinStaleBytes = capBytes
		}
	}
	if effectiveMinStaleBytes > 0 && maxChunkStale < effectiveMinStaleBytes {
		return false
	}
	return true
}

// valueLogFilesCanMeetChunkThreshold reports whether any non-active,
// non-protected file in files could contain a chunk selectable by
// selectRewriteSourceChunksWithStats (or requires a multi-chunk scan for exact
// AgeBlocked* accounting) given per-file live byte totals.
func valueLogFilesCanMeetChunkThreshold(
	opts ValueLogRewriteOnlineOptions,
	files map[uint32]*valuelog.File,
	fileIDs []uint32,
	active map[uint32]struct{},
	liveByFile map[uint32]int64,
	chunkBytes int64,
) bool {
	eval := evaluateValueLogChunkPlanFromLedger(opts, files, fileIDs, active, liveByFile, chunkBytes, time.Now())
	return len(eval.singleChunkCandidates) > 0 || len(eval.multiChunkTargets) > 0
}

func selectRewriteSourceChunksWithStats(opts ValueLogRewriteOnlineOptions, files map[uint32]*valuelog.File, active map[uint32]struct{}, liveByChunk map[valueLogChunkKey]int64, chunkBytes int64) ([]ValueLogRewritePlanChunk, rewriteSourceSelectionStats) {
	var stats rewriteSourceSelectionStats

	chunkBytes = normalizeValueLogRewriteChunkBytes(chunkBytes)
	minStaleRatio := normalizeStaleRatio(opts.MinSegmentStaleRatio)
	minStaleBytes := opts.MinSegmentStaleBytes
	minStaleBytesCapRatio := normalizeStaleRatio(opts.MinSegmentStaleBytesCapRatio)
	minSegmentAge := opts.MinSegmentAge
	now := time.Now()
	protectedIDs := rewriteProtectedFileIDs(opts, files)

	candidateFileIDs := make([]uint32, 0, len(files))
	if len(opts.SourceFileIDs) > 0 {
		seen := make(map[uint32]struct{}, len(opts.SourceFileIDs))
		for _, id := range opts.SourceFileIDs {
			if _, ok := files[id]; !ok {
				continue
			}
			if _, dup := seen[id]; dup {
				continue
			}
			seen[id] = struct{}{}
			candidateFileIDs = append(candidateFileIDs, id)
		}
	} else {
		for id := range files {
			candidateFileIDs = append(candidateFileIDs, id)
		}
	}

	explicitSources := len(opts.SourceFileIDs) > 0
	candidates := make([]rewriteSourceChunk, 0, len(candidateFileIDs))
	for _, id := range candidateFileIDs {
		f := files[id]
		if f == nil {
			continue
		}
		if !opts.AllowRemoteRehydration && f.IsRemote() {
			continue
		}
		if !explicitSources {
			if _, ok := active[id]; ok {
				continue
			}
			if _, ok := protectedIDs[id]; ok {
				continue
			}
		}
		size := fileSize(f)
		if size <= 0 {
			continue
		}

		tooYoung := false
		if minSegmentAge > 0 && f.Path != "" {
			if info, err := os.Stat(f.Path); err == nil {
				if age := now.Sub(info.ModTime()); age < minSegmentAge {
					remaining := minSegmentAge - age
					if remaining < 0 {
						remaining = 0
					}
					if stats.ageBlockedMinRemainingAge == 0 || remaining < stats.ageBlockedMinRemainingAge {
						stats.ageBlockedMinRemainingAge = remaining
					}
					tooYoung = true
				}
			}
		}

		for chunkOffset := int64(0); chunkOffset < size; chunkOffset += chunkBytes {
			chunkTotal := chunkBytes
			if remaining := size - chunkOffset; remaining < chunkTotal {
				chunkTotal = remaining
			}
			if chunkTotal <= 0 {
				continue
			}

			live := chunkTotal
			if liveByChunk != nil {
				live = liveByChunk[valueLogChunkKey{fileID: id, chunkOffset: chunkOffset}]
			}
			if live < 0 {
				live = 0
			}
			if live > chunkTotal {
				live = chunkTotal
			}
			stale := chunkTotal - live

			if tooYoung {
				stats.ageBlockedSegments++
				stats.ageBlockedBytesTotal += chunkTotal
				stats.ageBlockedBytesLive += live
				stats.ageBlockedBytesStale += stale
				continue
			}
			candidates = appendRewriteSourceChunkCandidate(
				candidates,
				id,
				chunkOffset,
				chunkTotal,
				live,
				minStaleRatio,
				minStaleBytes,
				minStaleBytesCapRatio,
			)
		}
	}

	return finalizeRewriteSourceChunkSelection(opts, candidates), stats
}

func hasExplicitRewriteChunks(opts ValueLogRewriteOnlineOptions) bool {
	return len(opts.SourceChunks) > 0
}

func buildExplicitRewriteSourceChunkSet(chunks []ValueLogRewritePlanChunk, files map[uint32]*valuelog.File, chunkBytes int64) (map[valueLogChunkKey]ValueLogRewritePlanChunk, map[uint32]struct{}, int64) {
	if len(chunks) == 0 || len(files) == 0 {
		return nil, nil, 0
	}
	chunkBytes = normalizeValueLogRewriteChunkBytes(chunkBytes)
	chunkSet := make(map[valueLogChunkKey]ValueLogRewritePlanChunk, len(chunks))
	sourceIDs := make(map[uint32]struct{}, len(chunks))
	for _, chunk := range chunks {
		if chunk.FileID == 0 {
			continue
		}
		f := files[chunk.FileID]
		if f == nil {
			continue
		}
		totalBytes := chunk.BytesTotal
		if totalBytes <= 0 {
			size := fileSize(f)
			if chunk.ChunkOffset < 0 || chunk.ChunkOffset >= size {
				continue
			}
			totalBytes = chunkBytes
			if remaining := size - chunk.ChunkOffset; remaining < totalBytes {
				totalBytes = remaining
			}
		}
		if totalBytes <= 0 {
			continue
		}
		normalized := ValueLogRewritePlanChunk{
			FileID:      chunk.FileID,
			ChunkOffset: chunk.ChunkOffset,
			BytesTotal:  totalBytes,
			BytesLive:   chunk.BytesLive,
			BytesStale:  chunk.BytesStale,
			StaleRatio:  chunk.StaleRatio,
		}
		key := valueLogChunkKey{fileID: normalized.FileID, chunkOffset: normalized.ChunkOffset}
		if _, dup := chunkSet[key]; dup {
			continue
		}
		chunkSet[key] = normalized
		sourceIDs[normalized.FileID] = struct{}{}
	}
	if len(chunkSet) == 0 {
		return nil, nil, 0
	}
	requestedBytes := int64(0)
	for id := range sourceIDs {
		f := files[id]
		if f == nil {
			continue
		}
		if size := fileSize(f); size > 0 {
			requestedBytes += size
		}
	}
	return chunkSet, sourceIDs, requestedBytes
}

func rewriteSourceChunkSelected(ptr page.ValuePtr, chunkSet map[valueLogChunkKey]ValueLogRewritePlanChunk, chunkBytes int64) (bool, error) {
	if len(chunkSet) == 0 {
		return true, nil
	}
	chunkOffset, err := valueLogChunkOffsetForPtr(ptr, chunkBytes)
	if err != nil {
		return false, err
	}
	_, ok := chunkSet[valueLogChunkKey{fileID: ptr.FileID, chunkOffset: chunkOffset}]
	return ok, nil
}
