package collections

import (
	"sync"
	"sync/atomic"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/engine/page"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
)

const (
	nativePreSpillChunkShift       = 11
	nativePreSpillChunkSize        = 1 << nativePreSpillChunkShift // 2048
	nativePreSpillChunkMask        = nativePreSpillChunkSize - 1   // 2047
	nativePreSpillMinEntries       = 4096
	nativePreSpillSubBatchMaxBytes = 2 << 20 // 2 MiB raw values per append
)

const (
	preSpillChunkUnclaimed uint32 = iota
	preSpillChunkClaimed
	preSpillChunkReady
	preSpillChunkSkipped
)

type nativePreSpillChunk struct {
	state atomic.Uint32
	done  chan struct{}
	ptrs  []page.ValuePtr
}

// nativePendingSourcePreSpill holds lazily materialized value-log pointers for
// an immutable rolled-over nativePendingSource. Each 2048-entry chunk is
// coordinated independently between the opportunistic background pre-spill
// worker and PrepareBuild via atomic state transitions + per-chunk done
// channels.
type nativePendingSourcePreSpill struct {
	chunks      []nativePreSpillChunk
	mu          sync.Mutex
	pinnedFiles []uint32
	releaseFn   func([]uint32)
}

func newNativePendingSourcePreSpill(rootLen int) *nativePendingSourcePreSpill {
	if rootLen <= 0 {
		return &nativePendingSourcePreSpill{}
	}
	numChunks := (rootLen + nativePreSpillChunkMask) >> nativePreSpillChunkShift
	chunks := make([]nativePreSpillChunk, numChunks)
	for i := range chunks {
		chunks[i].done = make(chan struct{})
	}
	return &nativePendingSourcePreSpill{chunks: chunks}
}

func (ps *nativePendingSourcePreSpill) setReleaseFn(fn func([]uint32)) {
	if ps == nil || fn == nil {
		return
	}
	ps.mu.Lock()
	ps.releaseFn = fn
	ps.mu.Unlock()
}

func (ps *nativePendingSourcePreSpill) addPinnedFiles(ids []uint32) {
	if ps == nil || len(ids) == 0 {
		return
	}
	ps.mu.Lock()
	ps.pinnedFiles = append(ps.pinnedFiles, ids...)
	ps.mu.Unlock()
}

func (ps *nativePendingSourcePreSpill) release() {
	if ps == nil {
		return
	}
	ps.mu.Lock()
	pinned := ps.pinnedFiles
	fn := ps.releaseFn
	ps.pinnedFiles = nil
	ps.releaseFn = nil
	ps.mu.Unlock()
	if len(pinned) > 0 && fn != nil {
		fn(pinned)
	}
}

func (ps *nativePendingSourcePreSpill) readyChunkCount() int {
	if ps == nil {
		return 0
	}
	n := 0
	for i := range ps.chunks {
		if ps.chunks[i].state.Load() == preSpillChunkReady {
			n++
		}
	}
	return n
}

// nativePreSpillChunkReader coordinates chunk handoff during PrepareBuild.
type nativePreSpillChunkReader struct {
	ps          *nativePendingSourcePreSpill
	curChunkIdx int
	curPtrs     []page.ValuePtr
}

func newNativePreSpillChunkReader(ps *nativePendingSourcePreSpill) nativePreSpillChunkReader {
	return nativePreSpillChunkReader{
		ps:          ps,
		curChunkIdx: -1,
	}
}

func (r *nativePreSpillChunkReader) ptrForRow(rowIdx int) (page.ValuePtr, bool) {
	if r.ps == nil || rowIdx < 0 {
		return page.ValuePtr{}, false
	}
	chunkIdx := rowIdx >> nativePreSpillChunkShift
	if chunkIdx != r.curChunkIdx {
		r.curChunkIdx = chunkIdx
		r.curPtrs = nil
		if chunkIdx < len(r.ps.chunks) {
			ch := &r.ps.chunks[chunkIdx]
			st := ch.state.Load()
			switch st {
			case preSpillChunkReady:
				r.curPtrs = ch.ptrs
			case preSpillChunkUnclaimed:
				if ch.state.CompareAndSwap(preSpillChunkUnclaimed, preSpillChunkSkipped) {
					r.curPtrs = nil
				} else {
					st = ch.state.Load()
					if st == preSpillChunkClaimed {
						<-ch.done
						st = ch.state.Load()
					}
					if st == preSpillChunkReady {
						r.curPtrs = ch.ptrs
					}
				}
			case preSpillChunkClaimed:
				<-ch.done
				if ch.state.Load() == preSpillChunkReady {
					r.curPtrs = ch.ptrs
				}
			}
		}
	}
	off := rowIdx & nativePreSpillChunkMask
	if off < len(r.curPtrs) && r.curPtrs[off].FileID != 0 {
		return r.curPtrs[off], true
	}
	return page.ValuePtr{}, false
}

var testDisableNativePreSpill atomic.Bool

func collectNativeEnginePreSpillTasks(e *nativeEngineVersion) []func(stop func() bool, backend backenddb.NativePreSpillBackend, maxWorkers int) {
	if e == nil || e.collections == nil || testDisableNativePreSpill.Load() {
		return nil
	}
	var tasks []func(stop func() bool, backend backenddb.NativePreSpillBackend, maxWorkers int)
	e.collections.Scan(func(_ uint64, c *nativeCollectionState) bool {
		if c == nil || c.domains == nil {
			return true
		}
		for _, domainName := range [...]string{"primary", "templates"} {
			d, ok := c.domains.Get(domainName)
			if !ok || d == nil || d.captured == nil {
				continue
			}
			var candidates []*nativePendingSource
			for pos := d.captured; pos != nil; pos = pos.older {
				src := pos.source
				if src == nil || src.root == nil || src.root.Len() < nativePreSpillMinEntries {
					continue
				}
				if src.preSpill.Load() != nil {
					continue
				}
				candidates = append(candidates, src)
			}
			// Process oldest captured generation first.
			for i := len(candidates) - 1; i >= 0; i-- {
				src := candidates[i]
				ps := newNativePendingSourcePreSpill(src.root.Len())
				if !src.preSpill.CompareAndSwap(nil, ps) {
					continue
				}
				src.retain()
				capturedSrc := src
				capturedPS := ps
				tasks = append(tasks, func(stop func() bool, backend backenddb.NativePreSpillBackend, maxWorkers int) {
					runNativePendingSourcePreSpill(capturedSrc, capturedPS, stop, backend, maxWorkers)
				})
			}
		}
		return true
	})
	return tasks
}

func runNativePendingSourcePreSpill(
	src *nativePendingSource,
	ps *nativePendingSourcePreSpill,
	stop func() bool,
	backend backenddb.NativePreSpillBackend,
	maxWorkers int,
) {
	defer src.release().Complete()
	if backend == nil || ps == nil || src.root == nil {
		return
	}
	ps.setReleaseFn(backend.ReleaseValueLogFilePins)
	if stop != nil && stop() {
		return
	}

	activeChunkIdx := -1
	defer func() {
		// Guarantee any Claimed chunk transitions to Skipped and closes done
		// even on panic or early exit so PrepareBuild can never deadlock.
		if activeChunkIdx >= 0 && activeChunkIdx < len(ps.chunks) {
			ch := &ps.chunks[activeChunkIdx]
			if ch.state.CompareAndSwap(preSpillChunkClaimed, preSpillChunkSkipped) {
				ch.ptrs = nil
				close(ch.done)
			}
		}
	}()

	chunkValues := make([][]byte, 0, nativePreSpillChunkSize)
	chunkOffsets := make([]int, 0, nativePreSpillChunkSize)
	chunkCount := 0
	rowIdx := 0

	flushChunk := func(chunkIdx int, count int) bool {
		ch := &ps.chunks[chunkIdx]
		if len(chunkValues) > 0 {
			ptrs := make([]page.ValuePtr, count)
			for start := 0; start < len(chunkValues); {
				if stop != nil && stop() {
					ch.ptrs = nil
					ch.state.Store(preSpillChunkSkipped)
					close(ch.done)
					activeChunkIdx = -1
					return false
				}
				end := start
				batchBytes := 0
				for end < len(chunkValues) {
					vlen := len(chunkValues[end])
					if end > start && batchBytes+vlen > nativePreSpillSubBatchMaxBytes {
						break
					}
					batchBytes += vlen
					end++
				}
				subPtrs, pinned, err := backend.AppendValueLogValuesWithFilePin(chunkValues[start:end], maxWorkers)
				if len(pinned) > 0 {
					ps.addPinnedFiles(pinned)
				}
				if err != nil || len(subPtrs) != end-start {
					ch.ptrs = nil
					ch.state.Store(preSpillChunkSkipped)
					close(ch.done)
					activeChunkIdx = -1
					return false
				}
				for j, ptr := range subPtrs {
					ptrs[chunkOffsets[start+j]] = ptr
				}
				start = end
			}
			ch.ptrs = ptrs
		}
		ch.state.Store(preSpillChunkReady)
		close(ch.done)
		activeChunkIdx = -1
		chunkValues = chunkValues[:0]
		chunkOffsets = chunkOffsets[:0]
		chunkCount = 0
		return true
	}

	stopped := false
	src.root.ScanOwned(func(row memtable.COWRecord) bool {
		chunkIdx := rowIdx >> nativePreSpillChunkShift
		offset := rowIdx & nativePreSpillChunkMask
		if offset == 0 {
			if chunkIdx >= len(ps.chunks) {
				stopped = true
				return false
			}
			if stop != nil && stop() {
				stopped = true
				return false
			}
			ch := &ps.chunks[chunkIdx]
			if !ch.state.CompareAndSwap(preSpillChunkUnclaimed, preSpillChunkClaimed) {
				stopped = true
				return false
			}
			activeChunkIdx = chunkIdx
			chunkValues = chunkValues[:0]
			chunkOffsets = chunkOffsets[:0]
			chunkCount = 0
		}
		chunkCount++
		rowIdx++
		if row.Flags&(node.FlagTombstone|node.FlagPointer) == 0 {
			key := nativeBorrowedStringBytes(row.Key)
			val := nativeBorrowedStringBytes(row.Value)
			if len(val) > backend.NativePreSpillInlineThreshold(key) {
				chunkValues = append(chunkValues, val)
				chunkOffsets = append(chunkOffsets, offset)
			}
		}
		if chunkCount == nativePreSpillChunkSize {
			if !flushChunk(chunkIdx, chunkCount) {
				stopped = true
				return false
			}
		}
		return true
	})
	if !stopped && activeChunkIdx >= 0 && chunkCount > 0 {
		flushChunk(activeChunkIdx, chunkCount)
	}
}
