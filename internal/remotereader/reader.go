// Package remotereader provides cached random reads of immutable remote bytes.
package remotereader

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"sync"
	"sync/atomic"
)

// DefaultBlockSize is the default block alignment used by Reader (128 KiB).
const DefaultBlockSize int64 = 128 << 10

// DefaultPrefetchConcurrency is the default bounded parallelism for
// PrefetchRange and multi-block ReadAt calls when PrefetchConcurrency <= 0.
const DefaultPrefetchConcurrency = 24

const (
	maxPrefetchConcurrency               = 64
	defaultPrefetchChunkBytes      int64 = 2 << 20
	defaultMaxChunkBlocks          int64 = 16
	defaultReadRangesMergeGapBytes int64 = 4 << 10
	defaultReadRangesMaxSpanBytes  int64 = 64 << 10
	defaultReadRangesMinWorkers          = 48
	defaultReadRangesMaxWorkers          = 64
)

// ErrSnapshotStale reports bytes inconsistent with the pinned object.
var ErrSnapshotStale = errors.New("remote reader: snapshot stale")

// ErrNilReader preserves the nil receiver behavior of range batch operations.
var ErrNilReader = errors.New("objstore: reader is nil")

// MemoryCache retains immutable, content-addressed blocks. Get returns
// read-only bytes valid across concurrent cache writes and evictions. Get
// and Has may run under the reader's reservation lock and must be local.
type MemoryCache interface {
	Get(BlockKey) ([]byte, bool)
	Has(BlockKey) bool
	Put(BlockKey, []byte)
	MaxBytes() int64
}

// DiskCache is an optional persistent cache. Get returns read-only bytes.
// Put errors are ignored because the origin remains authoritative.
type DiskCache interface {
	Get(BlockKey) ([]byte, bool)
	Put(BlockKey, []byte) error
}

type Options struct {
	BlockSize           int64
	PrefetchBlocks      int
	PrefetchConcurrency int
	RAMCache            MemoryCache
	DiskCache           DiskCache
	DisableDataCache    bool
	Context             context.Context
	StaleError          error

	// ReadRange returns exactly length already-verified bytes, or an error.
	// The reader never mutates them. The origin must not reuse their storage.
	ReadRange func(ctx context.Context, offset, length int64) ([]byte, error)

	// OnClose, when non-nil, is invoked once during Close after all in-flight
	// operations have drained.
	OnClose func() error
}

// Stats reports atomic counters for a Reader.
type Stats struct {
	RangeCalls      int64
	RAMHits         int64
	DiskHits        int64
	BytesRead       int64
	OriginBytesRead int64
}

type inflightBlock struct {
	done chan struct{}
	data []byte
	err  error
}

// Reader exposes a fixed-size object as an io.ReaderAt. Its origin and
// caches may be shared across readers. Close drains this reader's work only.
type Reader struct {
	readRange           func(context.Context, int64, int64) ([]byte, error)
	staleError          error
	key                 string
	sha256              string
	size                int64
	blockSize           int64
	prefetchBlocks      int
	prefetchConcurrency int
	ramCache            MemoryCache
	diskCache           DiskCache
	ctx                 context.Context

	sfMu     sync.Mutex
	inflight map[BlockKey]*inflightBlock

	// Closing marks the high bit. The low bits count accepted reads.
	lifecycle atomic.Uint64
	drained   chan struct{}

	onClose     func() error
	onCloseOnce sync.Once
	onCloseErr  error

	rangeCalls      atomic.Int64
	ramHits         atomic.Int64
	diskHits        atomic.Int64
	bytesRead       atomic.Int64
	originBytesRead atomic.Int64
}

// New constructs a reader for the validated identity and size of one object.
// Openers retain ownership of their origin and caches.
func New(key, sha256 string, size int64, opts Options) *Reader {
	blockSize := opts.BlockSize
	if blockSize <= 0 {
		blockSize = DefaultBlockSize
	}
	prefetch := opts.PrefetchBlocks
	if prefetch < 0 {
		prefetch = 0
	}
	prefetchConcurrency := opts.PrefetchConcurrency
	if prefetchConcurrency <= 0 {
		prefetchConcurrency = DefaultPrefetchConcurrency
	} else if prefetchConcurrency > maxPrefetchConcurrency {
		prefetchConcurrency = maxPrefetchConcurrency
	}
	ramCache := opts.RAMCache
	diskCache := opts.DiskCache
	if opts.DisableDataCache {
		ramCache = nil
		diskCache = nil
		prefetch = 0
	}
	ctx := opts.Context
	if ctx == nil {
		ctx = context.Background()
	}
	if opts.StaleError == nil {
		opts.StaleError = ErrSnapshotStale
	}
	return &Reader{
		readRange:           opts.ReadRange,
		staleError:          opts.StaleError,
		key:                 key,
		sha256:              sha256,
		size:                size,
		blockSize:           blockSize,
		prefetchBlocks:      prefetch,
		prefetchConcurrency: prefetchConcurrency,
		ramCache:            ramCache,
		diskCache:           diskCache,
		ctx:                 ctx,
		drained:             make(chan struct{}),
		onClose:             opts.OnClose,
		inflight:            make(map[BlockKey]*inflightBlock),
	}
}

// Size returns the immutable byte length of the remote object.
func (r *Reader) Size() int64 {
	return r.size
}

// SegmentSHA256 returns the normalized lowercase hex SHA-256 of the object.
func (r *Reader) SegmentSHA256() string {
	return r.sha256
}

// Key returns the cleaned remote object key for this reader.
func (r *Reader) Key() string {
	return r.key
}

// Stats returns an atomic snapshot of reader counters.
func (r *Reader) Stats() Stats {
	if r == nil {
		return Stats{}
	}
	return Stats{
		RangeCalls:      r.rangeCalls.Load(),
		RAMHits:         r.ramHits.Load(),
		DiskHits:        r.diskHits.Load(),
		BytesRead:       r.bytesRead.Load(),
		OriginBytesRead: r.originBytesRead.Load(),
	}
}

// ResetStats resets all atomic telemetry counters on the reader to zero.
func (r *Reader) ResetStats() {
	if r == nil {
		return
	}
	r.rangeCalls.Store(0)
	r.ramHits.Store(0)
	r.diskHits.Store(0)
	r.bytesRead.Store(0)
	r.originBytesRead.Store(0)
}

const closing = uint64(1) << 63

// begin reserves a read without holding a mutex across any I/O. A CAS that
// observes the closing bit cannot admit new work.
func (r *Reader) begin() bool {
	for {
		state := r.lifecycle.Load()
		if state&closing != 0 {
			return false
		}
		if r.lifecycle.CompareAndSwap(state, state+1) {
			return true
		}
	}
}

func (r *Reader) end() {
	if r.lifecycle.Add(^uint64(0)) == closing && r.drained != nil {
		close(r.drained)
	}
}

// Close rejects new operations and waits for accepted operations to finish.
func (r *Reader) Close() error {
	state := r.lifecycle.Or(closing)
	if r.drained != nil {
		if state == 0 {
			close(r.drained)
		}
		<-r.drained
	}
	if r.onClose != nil {
		r.onCloseOnce.Do(func() {
			r.onCloseErr = r.onClose()
		})
		return r.onCloseErr
	}
	return nil
}

// ReadAt implements io.ReaderAt.
func (r *Reader) ReadAt(p []byte, off int64) (int, error) {
	if !r.begin() {
		return 0, os.ErrClosed
	}
	defer r.end()
	if off < 0 {
		return 0, os.ErrInvalid
	}
	if len(p) == 0 {
		return 0, nil
	}
	if off >= r.size {
		return 0, io.EOF
	}

	remaining := r.size - off
	want := int64(len(p))
	hitEOF := false
	if want > remaining {
		want = remaining
		hitEOF = true
	}

	// Direct contiguous Range pass-through when both data caches are disabled:
	// bypass fixed block slicing and issue a single Range GET for [off, off+want).
	if r.ramCache == nil && r.diskCache == nil {
		raw, err := r.fetchOriginRangeCtx(r.ctx, off, want)
		if err != nil {
			return 0, err
		}
		copied := copy(p[:want], raw)
		r.bytesRead.Add(int64(copied))
		if hitEOF {
			return copied, io.EOF
		}
		return copied, nil
	}

	var copied int
	pos := off
	end := off + want
	var prefetchedThrough int64 = -1
	if r.prefetchConcurrency > 1 {
		startBlock := off / r.blockSize
		endBlock := (end - 1) / r.blockSize
		if endBlock > startBlock {
			var windowBlocks int64
			if r.ramCache != nil {
				windowBlocks = (r.ramCache.MaxBytes() / 2) / r.blockSize
			} else {
				windowBlocks = endBlock - startBlock + 1
			}
			if windowBlocks > 1 {
				winEnd := startBlock + windowBlocks - 1
				if winEnd > endBlock {
					winEnd = endBlock
				}
				if err := r.prefetchBlockRange(r.ctx, startBlock, winEnd); err != nil {
					return 0, err
				}
				prefetchedThrough = winEnd
			}
		}
	}
	for pos < end {
		blockIdx := pos / r.blockSize
		if prefetchedThrough >= 0 && blockIdx > prefetchedThrough {
			endBlock := (end - 1) / r.blockSize
			if endBlock > blockIdx && r.ramCache != nil {
				if windowBlocks := (r.ramCache.MaxBytes() / 2) / r.blockSize; windowBlocks > 1 {
					winEnd := blockIdx + windowBlocks - 1
					if winEnd > endBlock {
						winEnd = endBlock
					}
					if err := r.prefetchBlockRange(r.ctx, blockIdx, winEnd); err != nil {
						if copied > 0 {
							r.bytesRead.Add(int64(copied))
						}
						return copied, err
					}
					prefetchedThrough = winEnd
				}
			}
		}
		blk, err := r.getBlock(blockIdx)
		if err != nil {
			if copied > 0 {
				r.bytesRead.Add(int64(copied))
			}
			return copied, err
		}
		inBlock := int(pos - blockIdx*r.blockSize)
		if inBlock >= len(blk) {
			if copied > 0 {
				r.bytesRead.Add(int64(copied))
			}
			return copied, fmt.Errorf("%w: short cached block %d (len=%d off=%d)", r.staleError, blockIdx, len(blk), inBlock)
		}
		n := copy(p[copied:want], blk[inBlock:])
		copied += n
		pos += int64(n)
	}
	r.bytesRead.Add(int64(copied))
	if hitEOF {
		return copied, io.EOF
	}
	return copied, nil
}

type readRangeItem struct {
	origIdx int
	offset  int64
	length  int64
}

type readRangeSpan struct {
	start int64
	end   int64 // exclusive
	items []readRangeItem
}

// ReadRanges reads len(offsets) arbitrary byte ranges [offsets[i], offsets[i]+lengths[i])
// into dst[i][:lengths[i]]. Ranges whose covering blocks are already resident in
// the RAM cache are satisfied directly without hitting origin. Remaining misses
// are sorted by offset, coalesced across small gaps (<= 4 KiB, up to 64 KiB per
// span unless a single range is larger), and fetched concurrently using direct
// verified origin reads without 128 KiB block amplification.
func (r *Reader) ReadRanges(ctx context.Context, offsets, lengths []int64, dst [][]byte) error {
	if r == nil {
		return ErrNilReader
	}
	if !r.begin() {
		return os.ErrClosed
	}
	defer r.end()
	if len(offsets) != len(lengths) || len(offsets) != len(dst) {
		return os.ErrInvalid
	}
	if ctx == nil {
		ctx = r.ctx
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(offsets) == 0 {
		return nil
	}

	for i := range offsets {
		off := offsets[i]
		length := lengths[i]
		if off < 0 || length < 0 {
			return os.ErrInvalid
		}
		if off > r.size || length > r.size-off {
			return fmt.Errorf("%w: range [%d, +%d) exceeds object size %d", io.ErrUnexpectedEOF, off, length, r.size)
		}
		if int64(len(dst[i])) < length {
			return os.ErrInvalid
		}
	}

	var misses []readRangeItem
	for i := range offsets {
		off := offsets[i]
		length := lengths[i]
		if length == 0 {
			continue
		}
		if r.ramCache != nil {
			startBlock := off / r.blockSize
			endBlock := (off + length - 1) / r.blockSize
			if startBlock == endBlock {
				if blk, ok := r.ramCache.Get(r.blockKey(startBlock)); ok && int64(len(blk)) == r.expectedBlockLen(startBlock) {
					inBlock := int(off - startBlock*r.blockSize)
					copy(dst[i][:length], blk[inBlock:inBlock+int(length)])
					r.ramHits.Add(1)
					r.bytesRead.Add(length)
					continue
				}
			} else {
				allHit := true
				blks := make([][]byte, 0, int(endBlock-startBlock+1))
				for b := startBlock; b <= endBlock; b++ {
					blk, ok := r.ramCache.Get(r.blockKey(b))
					if !ok || int64(len(blk)) != r.expectedBlockLen(b) {
						allHit = false
						break
					}
					blks = append(blks, blk)
				}
				if allHit {
					var copied int64
					pos := off
					for idx, blk := range blks {
						b := startBlock + int64(idx)
						inBlock := int(pos - b*r.blockSize)
						n := copy(dst[i][copied:length], blk[inBlock:])
						copied += int64(n)
						pos += int64(n)
					}
					r.ramHits.Add(int64(len(blks)))
					r.bytesRead.Add(copied)
					continue
				}
			}
		}
		misses = append(misses, readRangeItem{
			origIdx: i,
			offset:  off,
			length:  length,
		})
	}
	if len(misses) == 0 {
		return nil
	}

	sort.Slice(misses, func(i, j int) bool {
		if misses[i].offset != misses[j].offset {
			return misses[i].offset < misses[j].offset
		}
		return misses[i].origIdx < misses[j].origIdx
	})

	spans := make([]readRangeSpan, 0, len(misses))
	spanStartIdx := 0
	curStart := misses[0].offset
	curEnd := misses[0].offset + misses[0].length
	for k := 1; k < len(misses); k++ {
		itemStart := misses[k].offset
		itemEnd := itemStart + misses[k].length
		mergedEnd := curEnd
		if itemEnd > mergedEnd {
			mergedEnd = itemEnd
		}
		gap := itemStart - curEnd
		if itemEnd <= curEnd || (gap <= defaultReadRangesMergeGapBytes && (mergedEnd-curStart) <= defaultReadRangesMaxSpanBytes) {
			curEnd = mergedEnd
			continue
		}
		spans = append(spans, readRangeSpan{
			start: curStart,
			end:   curEnd,
			items: misses[spanStartIdx:k],
		})
		spanStartIdx = k
		curStart = itemStart
		curEnd = itemEnd
	}
	spans = append(spans, readRangeSpan{
		start: curStart,
		end:   curEnd,
		items: misses[spanStartIdx:],
	})

	workers := r.prefetchConcurrency
	if workers != 1 {
		workers *= 2
		if workers < defaultReadRangesMinWorkers {
			workers = defaultReadRangesMinWorkers
		}
		if workers > defaultReadRangesMaxWorkers {
			workers = defaultReadRangesMaxWorkers
		}
	}
	if workers > len(spans) {
		workers = len(spans)
	}

	fetchSpan := func(fetchCtx context.Context, sp readRangeSpan) error {
		if err := fetchCtx.Err(); err != nil {
			return err
		}
		raw, err := r.fetchOriginRangeCtx(fetchCtx, sp.start, sp.end-sp.start)
		if err != nil {
			return err
		}
		var spanCopied int64
		for _, item := range sp.items {
			rel := item.offset - sp.start
			copy(dst[item.origIdx][:item.length], raw[rel:rel+item.length])
			spanCopied += item.length
		}
		r.bytesRead.Add(spanCopied)
		return nil
	}

	if workers == 1 {
		for _, sp := range spans {
			if err := fetchSpan(ctx, sp); err != nil {
				return err
			}
		}
		return nil
	}

	fetchCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		wg       sync.WaitGroup
		errMu    sync.Mutex
		firstErr error
		nextIdx  atomic.Int64
	)
	recordErr := func(err error) {
		if err == nil {
			return
		}
		errMu.Lock()
		if firstErr == nil {
			firstErr = err
			cancel()
		} else if isCancellation(firstErr) && !isCancellation(err) {
			firstErr = err
		}
		errMu.Unlock()
	}

	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer wg.Done()
			for {
				if fetchCtx.Err() != nil {
					return
				}
				i := int(nextIdx.Add(1) - 1)
				if i >= len(spans) {
					return
				}
				if err := fetchSpan(fetchCtx, spans[i]); err != nil {
					recordErr(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return firstErr
	}
	return ctx.Err()
}

func (r *Reader) blockKey(blockIdx int64) BlockKey {
	return BlockKey{
		SegmentSHA256: r.sha256,
		BlockSize:     r.blockSize,
		BlockIdx:      blockIdx,
	}
}

func (r *Reader) prefetchChunkBlocks() int64 {
	blocks := defaultPrefetchChunkBytes / r.blockSize
	if blocks < 1 {
		blocks = 1
	}
	if blocks > defaultMaxChunkBlocks {
		blocks = defaultMaxChunkBlocks
	}
	if pref := int64(r.prefetchBlocks) + 1; pref > blocks {
		blocks = pref
	}
	return blocks
}

// PrefetchRange warms the RAM and/or persistent disk block caches for the byte
// range [offset, offset+length) using bounded parallel coalesced origin reads (up to PrefetchConcurrency concurrent workers), preserving singleflight
// deduplication, and cache validation.
func (r *Reader) PrefetchRange(ctx context.Context, offset, length int64) error {
	if r == nil {
		return ErrNilReader
	}
	if !r.begin() {
		return os.ErrClosed
	}
	defer r.end()
	if offset < 0 || length < 0 {
		return os.ErrInvalid
	}
	if ctx == nil {
		ctx = r.ctx
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if length == 0 || r.size == 0 || offset >= r.size {
		return nil
	}
	if r.ramCache == nil && r.diskCache == nil {
		return nil
	}
	end := offset + length
	if end < offset || end > r.size {
		end = r.size
	}
	startBlock := offset / r.blockSize
	endBlock := (end - 1) / r.blockSize
	if r.diskCache == nil && r.ramCache != nil {
		// Avoid eager prefetching when no disk cache is configured and the
		// requested block range cannot fit in the RAM cache: fetching the whole
		// range upfront would evict earlier blocks before ReadAt consumes them,
		// causing double origin traffic instead of letting ReadAt's windowed
		// parallel prefetch stream the range once.
		maxBlocks := r.ramCache.MaxBytes() / r.blockSize
		if maxBlocks <= 0 || (endBlock-startBlock+1) > maxBlocks {
			return nil
		}
	}
	return r.prefetchBlockRange(ctx, startBlock, endBlock)
}

type blockChunk struct {
	start int64
	end   int64 // inclusive
}

func (r *Reader) prefetchBlockRange(ctx context.Context, startBlock, endBlock int64) error {
	if r.size == 0 || startBlock < 0 || endBlock < startBlock {
		return nil
	}
	lastBlock := (r.size - 1) / r.blockSize
	if startBlock > lastBlock {
		return nil
	}
	if endBlock > lastBlock {
		endBlock = lastBlock
	}
	if ctx == nil {
		ctx = r.ctx
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	maxChunk := r.prefetchChunkBlocks()
	var chunks []blockChunk
	for idx := startBlock; idx <= endBlock; {
		if r.ramCache != nil && r.ramCache.Has(r.blockKey(idx)) {
			idx++
			continue
		}
		chunkStart := idx
		chunkEnd := idx
		for chunkEnd+1 <= endBlock && (chunkEnd-chunkStart+1) < maxChunk {
			if r.ramCache != nil && r.ramCache.Has(r.blockKey(chunkEnd+1)) {
				break
			}
			chunkEnd++
		}
		chunks = append(chunks, blockChunk{start: chunkStart, end: chunkEnd})
		idx = chunkEnd + 1
	}
	if len(chunks) == 0 {
		return nil
	}

	workers := r.prefetchConcurrency
	if workers < 1 {
		workers = 1
	}
	if workers > len(chunks) {
		workers = len(chunks)
	}
	if workers == 1 {
		for _, ch := range chunks {
			if err := r.fetchBlockChunk(ctx, ch.start, ch.end); err != nil {
				return err
			}
		}
		return nil
	}

	fetchCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		wg       sync.WaitGroup
		errMu    sync.Mutex
		firstErr error
		nextIdx  atomic.Int64
	)
	recordErr := func(err error) {
		if err == nil {
			return
		}
		errMu.Lock()
		if firstErr == nil {
			firstErr = err
			cancel()
		}
		errMu.Unlock()
	}

	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer wg.Done()
			for {
				if fetchCtx.Err() != nil {
					return
				}
				i := int(nextIdx.Add(1) - 1)
				if i >= len(chunks) {
					return
				}
				ch := chunks[i]
				if err := r.fetchBlockChunk(fetchCtx, ch.start, ch.end); err != nil {
					recordErr(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return firstErr
	}
	return ctx.Err()
}

// fetchBlockChunk reserves missing blocks before reading the origin.
func (r *Reader) fetchBlockChunk(ctx context.Context, startBlock, endBlock int64) (retErr error) {
	if err := ctx.Err(); err != nil {
		return err
	}

	type ownedBlock struct {
		idx  int64
		key  BlockKey
		call *inflightBlock
		done bool
	}

	type waitBlock struct {
		idx  int64
		call *inflightBlock
	}
	var (
		owned     []ownedBlock
		waitCalls []waitBlock
	)

	r.sfMu.Lock()
	for idx := startBlock; idx <= endBlock; idx++ {
		key := r.blockKey(idx)
		if r.ramCache != nil && r.ramCache.Has(key) {
			continue
		}
		if call, ok := r.inflight[key]; ok {
			waitCalls = append(waitCalls, waitBlock{idx: idx, call: call})
			continue
		}
		call := &inflightBlock{done: make(chan struct{})}
		r.inflight[key] = call
		owned = append(owned, ownedBlock{idx: idx, key: key, call: call})
	}
	r.sfMu.Unlock()

	finishOwned := func(i int, data []byte, err error) {
		ob := &owned[i]
		ob.done = true
		r.finishBlock(ob.key, ob.call, data, err)
	}
	defer func() {
		for i := range owned {
			if !owned[i].done {
				err := retErr
				if err == nil {
					err = errors.New("objstore: aborted block fetch")
				}
				finishOwned(i, nil, err)
			}
		}
	}()

	var needOrigin []int
	for i := range owned {
		ob := owned[i]
		if blk := r.loadDiskBlock(ob.key); blk != nil {
			finishOwned(i, blk, nil)
			continue
		}
		needOrigin = append(needOrigin, i)
	}

	for runPos := 0; runPos < len(needOrigin); {
		if err := ctx.Err(); err != nil {
			return err
		}
		runEndPos := runPos
		for runEndPos+1 < len(needOrigin) && owned[needOrigin[runEndPos+1]].idx == owned[needOrigin[runEndPos]].idx+1 {
			runEndPos++
		}
		firstIdx := owned[needOrigin[runPos]].idx
		lastIdx := owned[needOrigin[runEndPos]].idx
		startOff := firstIdx * r.blockSize
		endOff := lastIdx*r.blockSize + r.expectedBlockLen(lastIdx)
		fetchLen := endOff - startOff
		raw, err := r.fetchOriginRangeCtx(ctx, startOff, fetchLen)
		if err != nil {
			return err
		}
		var pos int64
		for k := runPos; k <= runEndPos; k++ {
			oi := needOrigin[k]
			ob := owned[oi]
			bLen := r.expectedBlockLen(ob.idx)
			chunk := raw[pos : pos+bLen]
			pos += bLen
			if r.ramCache != nil {
				r.ramCache.Put(ob.key, chunk)
			}
			if r.diskCache != nil {
				// Best-effort disk cache write after all verifications have passed.
				_ = r.diskCache.Put(ob.key, chunk)
			}
			finishOwned(oi, chunk, nil)
		}
		runPos = runEndPos + 1
	}

	for _, wb := range waitCalls {
		_, err := waitForBlock(ctx, wb.call)
		if err != nil {
			if isCancellation(err) && ctx.Err() == nil {
				// A caller with a live context can retry another caller's
				// cancelled flight.
				if err := r.fetchBlockChunk(ctx, wb.idx, wb.idx); err != nil {
					return err
				}
				continue
			}
			return err
		}
	}
	return nil
}

func isCancellation(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

func waitForBlock(ctx context.Context, call *inflightBlock) ([]byte, error) {
	select {
	case <-call.done:
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return call.data, call.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Publication and removal share the reservation lock so a retry never sees
// the same completed flight. Neither disk nor origin I/O takes this lock.
func (r *Reader) finishBlock(key BlockKey, call *inflightBlock, data []byte, err error) {
	r.sfMu.Lock()
	call.data = data
	call.err = err
	delete(r.inflight, key)
	close(call.done)
	r.sfMu.Unlock()
}

func (r *Reader) getBlock(blockIdx int64) ([]byte, error) {
	key := BlockKey{
		SegmentSHA256: r.sha256,
		BlockSize:     r.blockSize,
		BlockIdx:      blockIdx,
	}
	for {
		// Fast path: zero-allocation RAM cache hit.
		if r.ramCache != nil {
			if blk, ok := r.ramCache.Get(key); ok {
				r.ramHits.Add(1)
				return blk, nil
			}
		}

		// Singleflight deduplication for concurrent misses on the same (sha256, blockSize, blockIdx).
		r.sfMu.Lock()
		if call, ok := r.inflight[key]; ok {
			r.sfMu.Unlock()
			data, err := waitForBlock(r.ctx, call)
			if isCancellation(err) && r.ctx.Err() == nil {
				continue
			}
			return data, err
		}
		call := &inflightBlock{done: make(chan struct{})}
		r.inflight[key] = call
		r.sfMu.Unlock()

		data, err := r.loadBlockMiss(blockIdx, key)
		r.finishBlock(key, call, data, err)

		return data, err
	}
}

func (r *Reader) loadBlockMiss(blockIdx int64, key BlockKey) ([]byte, error) {
	// Re-check RAM cache in case a peer just finished populating it.
	if r.ramCache != nil {
		if blk, ok := r.ramCache.Get(key); ok {
			r.ramHits.Add(1)
			return blk, nil
		}
	}

	if blk := r.loadDiskBlock(key); blk != nil {
		return blk, nil
	}

	return r.fetchDemandBlocks(blockIdx)
}

func (r *Reader) loadDiskBlock(key BlockKey) []byte {
	if r.diskCache == nil {
		return nil
	}
	blk, ok := r.diskCache.Get(key)
	if !ok || int64(len(blk)) != r.expectedBlockLen(key.BlockIdx) {
		return nil
	}
	r.diskHits.Add(1)
	if r.ramCache != nil {
		r.ramCache.Put(key, blk)
	}
	return blk
}

func (r *Reader) expectedBlockLen(blockIdx int64) int64 {
	start := blockIdx * r.blockSize
	if start >= r.size {
		return 0
	}
	rem := r.size - start
	if rem > r.blockSize {
		return r.blockSize
	}
	return rem
}

// reserveReadAhead claims a contiguous run of adjacent misses. A cached or
// already reserved block ends the run. Publish disk hits before starting
// the origin read so their waiters can finish independently.
func (r *Reader) reserveReadAhead(firstBlock, lastBlock int64) []*inflightBlock {
	var readAhead []*inflightBlock
	r.sfMu.Lock()
	for idx := firstBlock; idx <= lastBlock; idx++ {
		key := r.blockKey(idx)
		if r.inflight[key] != nil {
			break
		}
		if r.ramCache != nil {
			if _, ok := r.ramCache.Get(key); ok {
				break
			}
		}
		call := &inflightBlock{done: make(chan struct{})}
		r.inflight[key] = call
		if r.diskCache != nil {
			r.sfMu.Unlock()
			if blk := r.loadDiskBlock(key); blk != nil {
				r.finishBlock(key, call, blk, nil)
				return readAhead
			}
			r.sfMu.Lock()
		}
		readAhead = append(readAhead, call)
	}
	r.sfMu.Unlock()
	return readAhead
}

// fetchDemandBlocks extends the first block's reservation, which the caller
// already owns, before issuing the contiguous origin read.
func (r *Reader) fetchDemandBlocks(blockIdx int64) ([]byte, error) {
	lastBlock := (r.size - 1) / r.blockSize
	maxEnd := blockIdx + min(int64(r.prefetchBlocks), lastBlock-blockIdx)
	var readAhead []*inflightBlock
	if maxEnd > blockIdx {
		readAhead = r.reserveReadAhead(blockIdx+1, maxEnd)
	}
	startOff := blockIdx * r.blockSize
	endBlock := blockIdx + int64(len(readAhead))
	endOff := endBlock*r.blockSize + r.expectedBlockLen(endBlock)
	raw, err := r.fetchOriginRangeCtx(r.ctx, startOff, endOff-startOff)
	if err != nil {
		for j, call := range readAhead {
			r.finishBlock(r.blockKey(blockIdx+1+int64(j)), call, nil, err)
		}
		return nil, err
	}

	var pos int64
	for idx := blockIdx; idx <= endBlock; idx++ {
		length := r.expectedBlockLen(idx)
		chunk := raw[pos : pos+length]
		pos += length
		key := r.blockKey(idx)
		if r.ramCache != nil {
			r.ramCache.Put(key, chunk)
		}
		if r.diskCache != nil {
			_ = r.diskCache.Put(key, chunk)
		}
		if idx > blockIdx {
			r.finishBlock(key, readAhead[idx-blockIdx-1], chunk, nil)
		}
	}
	return raw[:r.expectedBlockLen(blockIdx)], nil
}

func (r *Reader) fetchOriginRangeCtx(ctx context.Context, offset, length int64) ([]byte, error) {
	r.rangeCalls.Add(1)
	raw, err := r.readRange(ctx, offset, length)
	if len(raw) != 0 {
		r.originBytesRead.Add(int64(len(raw)))
	}
	if err != nil {
		return nil, err
	}
	if int64(len(raw)) != length {
		return nil, fmt.Errorf("%w: remote range length %d != expected %d for %q", r.staleError, len(raw), length, r.key)
	}
	return raw, nil
}
