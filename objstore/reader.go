package objstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"treedb.dev/internal/remotereader"
)

// DefaultBlockSize is the default block alignment used by CachedRangeReaderAt (128 KiB).
const DefaultBlockSize = remotereader.DefaultBlockSize

// DefaultPrefetchConcurrency is the default bounded parallelism for
// PrefetchRange and multi-block ReadAt calls when PrefetchConcurrency <= 0.
const DefaultPrefetchConcurrency = remotereader.DefaultPrefetchConcurrency

// RangeReaderStats reports atomic counters for a CachedRangeReaderAt.
type RangeReaderStats struct {
	RangeCalls      int64
	RAMHits         int64
	DiskHits        int64
	BytesRead       int64
	OriginBytesRead int64
}

// Add accumulates other into s.
func (s *RangeReaderStats) Add(other RangeReaderStats) {
	if s == nil {
		return
	}
	s.RangeCalls += other.RangeCalls
	s.RAMHits += other.RAMHits
	s.DiskHits += other.DiskHits
	s.BytesRead += other.BytesRead
	s.OriginBytesRead += other.OriginBytesRead
}

// RangeReaderOptions configures CachedRangeReaderAt.
type RangeReaderOptions struct {
	BlockSize                     int64
	PrefetchBlocks                int
	PrefetchConcurrency           int
	RAMCache                      *SharedRangeBlockCache
	DiskCache                     *DiskRangeBlockCache
	DisableDataCache              bool
	AllowRepeatedFullObjectVerify bool
	ETag                          string
	Context                       context.Context
}

// CachedRangeReaderAt adapts an object-storage Backend into a block-cached
// io.ReaderAt + io.Closer with singleflight miss deduplication, sequential
// coalesced prefetch, parallel multi-block Range prefetching, ETag/size
// verification, and content-addressed (SegmentSHA256, BlockIdx) RAM and
// optional CRC32C disk caching.
type CachedRangeReaderAt remotereader.Reader

// NewCachedRangeReaderAt creates a new block-cached io.ReaderAt for the remote
// object at key with immutable content hash segmentSHA256 and exact byte length
// size.
func NewCachedRangeReaderAt(backend Backend, key, segmentSHA256 string, size int64, opts RangeReaderOptions) (*CachedRangeReaderAt, error) {
	return newCachedRangeReaderAtWithReplicaPin(backend, key, segmentSHA256, size, opts, "")
}

func newCachedRangeReaderAtWithReplicaPin(backend Backend, key, segmentSHA256 string, size int64, opts RangeReaderOptions, initialPinReplica string) (*CachedRangeReaderAt, error) {
	if backend == nil {
		return nil, errors.New("objstore: backend is nil")
	}
	cleanedKey, err := cleanObjectKey(key)
	if err != nil {
		return nil, err
	}
	sha, err := normalizeSHA256Hex(segmentSHA256)
	if err != nil {
		return nil, err
	}
	if size < 0 {
		return nil, fmt.Errorf("objstore: negative remote object size %d", size)
	}
	var (
		rvr RoutedVerifiedRangeBackend
		vr  VerifiedRangeBackend
	)
	if v, ok := backend.(RoutedVerifiedRangeBackend); ok {
		rvr = v
	}
	vr, _ = unroutedVerifiedRangeBackend(backend)
	hasVerifier := backendSupportsVerifiedRangeForReader(backend, !primaryOnlyReads(opts.Context), nil, 0)
	fo, meters := transparentFailoverBackendWithMeters(backend)
	isFailover := isFailoverThroughTransparent(backend)
	rejectedPromotedVerifier := !isFailover && !hasVerifier && implementsVerifiedRangeThroughTransparent(backend)
	if !hasVerifier {
		rvr = nil
		vr = nil
	}
	var replicaPins map[string]string
	var weakETag string
	initialPinned := opts.ETag != ""
	if opts.ETag != "" {
		normETag := normalizeETag(opts.ETag)
		if isStrongETag(normETag) {
			if fo != nil {
				pinKey := initialPinReplica
				if pinKey == "" {
					pinKey = defaultPrimaryReplicaPath(fo)
				}
				replicaPins = map[string]string{pinKey: opts.ETag}
			} else {
				replicaPins = map[string]string{"": opts.ETag}
			}
		} else {
			// Weak manifest ETags (e.g. from MirrorSnapshot destination Stat)
			// are never placed in the strong-pin map; on failover paths they
			// fall through to per-replica digest verification, and on direct
			// verified-range paths they are tracked separately in weakETag for
			// validator-change detection alongside full SHA-256 verification.
			if fo != nil {
				initialPinned = false
			} else {
				weakETag = normETag
			}
		}
	}
	blockSize := opts.BlockSize
	if blockSize <= 0 {
		blockSize = DefaultBlockSize
	}
	var (
		ramCache  *SharedRangeBlockCache
		diskCache *DiskRangeBlockCache
	)
	if !opts.DisableDataCache {
		ramCache = opts.RAMCache
		diskCache = opts.DiskCache
	}
	source := &rangeSource{
		backend:                  backend,
		failover:                 fo,
		failoverMeters:           meters,
		routedVerified:           rvr,
		verified:                 vr,
		hasVerifier:              hasVerifier,
		isFailover:               isFailover,
		rejectedPromotedVerifier: rejectedPromotedVerifier,
		initialPinned:            initialPinned,
		key:                      cleanedKey,
		sha:                      sha,
		size:                     size,
		blockSize:                blockSize,
		ramCache:                 ramCache,
		diskCache:                diskCache,
		disableDataCache:         opts.DisableDataCache,
		allowRepeatedFullVerify:  opts.AllowRepeatedFullObjectVerify,
		replicaPins:              replicaPins,
		weakETag:                 weakETag,
	}
	cfg := remotereader.Options{
		BlockSize:           opts.BlockSize,
		PrefetchBlocks:      opts.PrefetchBlocks,
		PrefetchConcurrency: opts.PrefetchConcurrency,
		DisableDataCache:    opts.DisableDataCache,
		Context:             opts.Context,
		StaleError:          ErrRemoteSnapshotStale,
		ReadRange:           source.read,
		OnClose:             source.close,
	}
	if opts.RAMCache != nil {
		cfg.RAMCache = opts.RAMCache
	}
	if opts.DiskCache != nil {
		cfg.DiskCache = opts.DiskCache
	}
	return (*CachedRangeReaderAt)(remotereader.New(cleanedKey, sha, size, cfg)), nil
}

// Size returns the immutable byte length of the remote object.
func (r *CachedRangeReaderAt) Size() int64 {
	return (*remotereader.Reader)(r).Size()
}

// SegmentSHA256 returns the normalized lowercase hex SHA-256 of the object.
func (r *CachedRangeReaderAt) SegmentSHA256() string {
	return (*remotereader.Reader)(r).SegmentSHA256()
}

// Key returns the cleaned remote object key for this reader.
func (r *CachedRangeReaderAt) Key() string {
	return (*remotereader.Reader)(r).Key()
}

// Stats returns an atomic snapshot of reader counters.
func (r *CachedRangeReaderAt) Stats() RangeReaderStats {
	return RangeReaderStats((*remotereader.Reader)(r).Stats())
}

// ResetStats resets all atomic telemetry counters on the reader to zero.
func (r *CachedRangeReaderAt) ResetStats() {
	(*remotereader.Reader)(r).ResetStats()
}

// Close rejects new reads and waits for accepted reads to finish.
func (r *CachedRangeReaderAt) Close() error {
	return (*remotereader.Reader)(r).Close()
}

// ReadAt implements io.ReaderAt.
func (r *CachedRangeReaderAt) ReadAt(p []byte, off int64) (int, error) {
	return (*remotereader.Reader)(r).ReadAt(p, off)
}

// ReadRanges reads arbitrary byte ranges into caller-owned destinations.
// RAM hits are copied directly. Remaining misses are coalesced and fetched
// concurrently as exact spans.
func (r *CachedRangeReaderAt) ReadRanges(ctx context.Context, offsets, lengths []int64, dst [][]byte) error {
	return (*remotereader.Reader)(r).ReadRanges(ctx, offsets, lengths, dst)
}

// PrefetchRange warms the configured block caches with bounded parallel reads.
func (r *CachedRangeReaderAt) PrefetchRange(ctx context.Context, offset, length int64) error {
	return (*remotereader.Reader)(r).PrefetchRange(ctx, offset, length)
}

// backendSupportsVerifiedRangeForReader reports whether b exposes a usable
// routing-safe verified-range capability for CachedRangeReaderAt. Unlike
// staging checks, a *FailoverBackend counts as having a verifier when either
// primary or (unless primaryOnlyReads is set) fallback supports verified range
// reads; a base-only failover backend returns false so legacy GetRange reads
// continue to work even with a nonempty manifest ETag.
func backendSupportsVerifiedRangeForReader(b Backend, allowFallback bool, seenFailover map[*FailoverBackend]struct{}, transparentDepth int) bool {
	if b == nil {
		return false
	}
	if fb, ok := b.(*FailoverBackend); ok {
		if fb == nil {
			return false
		}
		if seenFailover == nil {
			seenFailover = make(map[*FailoverBackend]struct{})
		}
		if _, dup := seenFailover[fb]; dup {
			return false
		}
		seenFailover[fb] = struct{}{}
		if backendSupportsVerifiedRangeForReader(fb.primary, allowFallback, seenFailover, 0) {
			return true
		}
		if allowFallback && fb.fallbackOnNotFound && fb.fallback != nil && backendSupportsVerifiedRangeForReader(fb.fallback, allowFallback, seenFailover, 0) {
			return true
		}
		return false
	}
	if sv, ok := b.(SelfVerifyingRangeBackend); ok && sv.SelfVerifiesRange() {
		_, hasVR := b.(VerifiedRangeBackend)
		return hasVR
	}
	if uw, ok := b.(transparentBackendUnwrapper); ok {
		if transparentDepth >= maxBackendUnwrapDepth {
			return false
		}
		if fwd, ok := b.(interface{ ForwardsVerifiedRange() bool }); ok && fwd.ForwardsVerifiedRange() {
			next := uw.UnwrapTransparentBackend()
			if next == nil {
				return false
			}
			return backendSupportsVerifiedRangeForReader(next, allowFallback, seenFailover, transparentDepth+1)
		}
	}
	if leafSupportsRoutingSafeVerifiedRange(b) {
		return true
	}
	return primarySupportsVerifiedRangeThroughTransparent(b)
}

// TransparentRangeMeter is optionally implemented by transparent wrappers
// (such as meter.WrapBackend) so CachedRangeReaderAt keeps recording telemetry
// when dispatching directly through an inner *FailoverBackend.
type TransparentRangeMeter interface {
	RecordTransparentRangeRead(verified bool, bytesOut uint64, elapsed time.Duration, err error)
	RecordTransparentVerificationIO(statCalls, rangeCalls, bytesDown, creditedCalls, creditedBytes int64)
}

func transparentFailoverBackend(b Backend) *FailoverBackend {
	fb, _ := transparentFailoverBackendWithMeters(b)
	return fb
}

func wrapperOwnsVerifiedRange(b Backend) bool {
	if sv, ok := b.(SelfVerifyingRangeBackend); ok && sv.SelfVerifiesRange() {
		_, hasVR := b.(VerifiedRangeBackend)
		return hasVR
	}
	if fwd, ok := b.(interface{ ForwardsVerifiedRange() bool }); ok && fwd.ForwardsVerifiedRange() {
		return false
	}
	if _, hasRVR := b.(RoutedVerifiedRangeBackend); hasRVR {
		return true
	}
	vr, ok := unroutedVerifiedRangeBackend(b)
	return ok && vr != nil
}

func transparentFailoverBackendWithMeters(b Backend) (*FailoverBackend, []TransparentRangeMeter) {
	var meters []TransparentRangeMeter
	cur := b
	for depth := 0; depth < maxBackendUnwrapDepth; depth++ {
		if cur == nil {
			return nil, nil
		}
		if fb, ok := cur.(*FailoverBackend); ok {
			return fb, meters
		}
		if wrapperOwnsVerifiedRange(cur) {
			return nil, nil
		}
		uw, ok := cur.(transparentBackendUnwrapper)
		if !ok {
			return nil, nil
		}
		if m, ok := cur.(TransparentRangeMeter); ok {
			meters = append(meters, m)
		}
		next := uw.UnwrapTransparentBackend()
		if next == nil {
			return nil, nil
		}
		cur = next
	}
	fb, ok := cur.(*FailoverBackend)
	if !ok {
		return nil, nil
	}
	return fb, meters
}

func isFailoverThroughTransparent(b Backend) bool {
	cur := b
	for depth := 0; depth < maxBackendUnwrapDepth; depth++ {
		if cur == nil {
			return false
		}
		if _, ok := cur.(*FailoverBackend); ok {
			return true
		}
		if embeddedFailoverBackend(cur) != nil {
			return true
		}
		uw, ok := cur.(transparentBackendUnwrapper)
		if !ok {
			return false
		}
		next := uw.UnwrapTransparentBackend()
		if next == nil {
			return false
		}
		cur = next
	}
	if _, ok := cur.(*FailoverBackend); ok {
		return true
	}
	return embeddedFailoverBackend(cur) != nil
}

func implementsVerifiedRangeThroughTransparent(b Backend) bool {
	cur := b
	for depth := 0; depth < maxBackendUnwrapDepth; depth++ {
		if cur == nil {
			return false
		}
		if _, ok := cur.(VerifiedRangeBackend); ok {
			return true
		}
		uw, ok := cur.(transparentBackendUnwrapper)
		if !ok {
			return false
		}
		next := uw.UnwrapTransparentBackend()
		if next == nil {
			return false
		}
		cur = next
	}
	_, ok := cur.(VerifiedRangeBackend)
	return ok
}

type rangeReadMode uint8

const (
	rangeModeUnset rangeReadMode = iota
	rangeModeVerified
	rangeModeRaw
)

var (
	maxBaseVerifySpoolObjectBytes int64 = 64 << 20  // 64 MiB per object
	maxBaseVerifySpoolGlobalBytes int64 = 256 << 20 // 256 MiB process-wide
	baseVerifySpoolUsedBytes      atomic.Int64
)

func reserveBaseVerifySpoolBudget(size int64) bool {
	if size <= 0 || size > maxBaseVerifySpoolObjectBytes {
		return false
	}
	for {
		cur := baseVerifySpoolUsedBytes.Load()
		if cur+size > maxBaseVerifySpoolGlobalBytes {
			return false
		}
		if baseVerifySpoolUsedBytes.CompareAndSwap(cur, cur+size) {
			return true
		}
	}
}

func releaseBaseVerifySpoolBudget(size int64) {
	if size <= 0 {
		return
	}
	for {
		cur := baseVerifySpoolUsedBytes.Load()
		next := cur - size
		if next < 0 {
			next = 0
		}
		if baseVerifySpoolUsedBytes.CompareAndSwap(cur, next) {
			return
		}
	}
}

type verifiedSpool struct {
	mem       []byte
	file      *os.File
	path      string
	size      int64
	reserved  int64
	failed    bool
	closeOnce sync.Once
}

func (s *verifiedSpool) appendChunk(chunk []byte) bool {
	if s == nil || s.failed {
		return false
	}
	if s.mem != nil {
		s.mem = append(s.mem, chunk...)
		return true
	}
	if s.file != nil {
		if _, err := s.file.Write(chunk); err != nil {
			s.failed = true
			return false
		}
		return true
	}
	return false
}

func (s *verifiedSpool) valid() bool {
	if s == nil || s.failed {
		return false
	}
	if s.mem != nil {
		return int64(len(s.mem)) == s.size
	}
	return s.file != nil
}

func (s *verifiedSpool) readAt(p []byte, off int64) (int, error) {
	if s == nil || s.failed {
		return 0, os.ErrClosed
	}
	if s.mem != nil {
		if off < 0 || off >= int64(len(s.mem)) {
			return 0, io.EOF
		}
		n := copy(p, s.mem[off:])
		if n < len(p) {
			return n, io.EOF
		}
		return n, nil
	}
	if s.file != nil {
		return s.file.ReadAt(p, off)
	}
	return 0, os.ErrClosed
}

func (s *verifiedSpool) release() {
	if s == nil {
		return
	}
	s.closeOnce.Do(func() {
		s.failed = true
		if s.file != nil {
			_ = s.file.Close()
			s.file = nil
		}
		if s.path != "" {
			_ = os.Remove(s.path)
			s.path = ""
		}
		s.mem = nil
		if s.reserved > 0 {
			releaseBaseVerifySpoolBudget(s.reserved)
			s.reserved = 0
		}
	})
}

// rangeSource verifies object-storage identity. Its ETag mutex is never held
// across a backend read.
type rangeSource struct {
	backend                  Backend
	failover                 *FailoverBackend
	failoverMeters           []TransparentRangeMeter
	routedVerified           RoutedVerifiedRangeBackend
	verified                 VerifiedRangeBackend
	hasVerifier              bool
	isFailover               bool
	rejectedPromotedVerifier bool
	initialPinned            bool
	key                      string
	sha                      string
	size                     int64
	blockSize                int64
	ramCache                 *SharedRangeBlockCache
	diskCache                *DiskRangeBlockCache
	disableDataCache         bool
	allowRepeatedFullVerify  bool

	etagMu      sync.Mutex
	replicaPins map[string]string
	weakETag    string
	mode        rangeReadMode

	baseVerifyMu         sync.Mutex
	baseVerifyFlights    map[string]*baseVerifyFlight
	unretainedFullVerify map[string]bool

	spoolMu       sync.RWMutex
	closed        bool
	verifiedSpool *verifiedSpool
	spoolCleanup  runtime.Cleanup
}

func (r *rangeSource) close() error {
	r.spoolMu.Lock()
	r.closed = true
	sp := r.verifiedSpool
	r.verifiedSpool = nil
	r.spoolCleanup.Stop()
	r.spoolMu.Unlock()
	if sp != nil {
		sp.release()
	}
	return nil
}

func (r *rangeSource) canRetain() bool {
	return !r.disableDataCache && r.blockSize > 0
}

var errRepeatedFullVerifyUnsupported = fmt.Errorf("objstore: repeated full-object verification requires AllowRepeatedFullObjectVerify: %w", errors.ErrUnsupported)

func (r *rangeSource) checkRepeatedFullVerify(replicaPath string) error {
	if r.allowRepeatedFullVerify {
		return nil
	}
	r.baseVerifyMu.Lock()
	blocked := r.unretainedFullVerify[replicaPath]
	r.baseVerifyMu.Unlock()
	if blocked {
		return fmt.Errorf("%w (key=%q replica=%q)", errRepeatedFullVerifyUnsupported, r.key, replicaPath)
	}
	return nil
}

func (r *rangeSource) markUnretainedFullVerify(replicaPath string) {
	r.baseVerifyMu.Lock()
	if r.unretainedFullVerify == nil {
		r.unretainedFullVerify = make(map[string]bool, 2)
	}
	r.unretainedFullVerify[replicaPath] = true
	r.baseVerifyMu.Unlock()
}

func (r *rangeSource) acquire(replicaPath string) (*baseVerifyFlight, bool) {
	r.baseVerifyMu.Lock()
	defer r.baseVerifyMu.Unlock()
	if fl, ok := r.baseVerifyFlights[replicaPath]; ok && fl != nil {
		return fl, false
	}
	if r.baseVerifyFlights == nil {
		r.baseVerifyFlights = make(map[string]*baseVerifyFlight, 2)
	}
	fl := &baseVerifyFlight{done: make(chan struct{})}
	r.baseVerifyFlights[replicaPath] = fl
	return fl, true
}

func (r *rangeSource) finish(replicaPath string, fl *baseVerifyFlight, err error, callerCanceled bool, strongETag string) {
	normETag := ""
	if err == nil && strongETag != "" && isStrongETag(strongETag) {
		normETag = normalizeETag(strongETag)
		r.etagMu.Lock()
		if r.mode == rangeModeRaw && r.failover == nil {
			err = errors.ErrUnsupported
			normETag = ""
		} else if r.failover == nil && r.weakETag != "" {
			err = fmt.Errorf("%w: weak ETag %q replaced by %q for %q", ErrRemoteSnapshotStale, r.weakETag, normETag, r.key)
			normETag = ""
		} else {
			pinned := r.replicaPins[replicaPath]
			if pinned == "" {
				if r.replicaPins == nil {
					r.replicaPins = make(map[string]string, 2)
				}
				r.replicaPins[replicaPath] = normETag
				r.mode = rangeModeVerified
			} else if !etagsMatch(normETag, pinned) {
				err = fmt.Errorf("%w: ETag drifted from %q to %q for %q", ErrRemoteSnapshotStale, pinned, normETag, r.key)
				normETag = ""
			} else {
				r.mode = rangeModeVerified
			}
		}
		r.etagMu.Unlock()
	}
	r.baseVerifyMu.Lock()
	fl.err = err
	fl.callerCanceled = callerCanceled
	fl.strongETag = normETag
	if r.baseVerifyFlights[replicaPath] == fl {
		delete(r.baseVerifyFlights, replicaPath)
	}
	close(fl.done)
	r.baseVerifyMu.Unlock()
}

func (r *rangeSource) prepareSpool(totalSize int64) *verifiedSpool {
	if !r.canRetain() || totalSize <= 0 {
		return nil
	}
	r.spoolMu.RLock()
	skip := r.closed || r.verifiedSpool != nil
	r.spoolMu.RUnlock()
	if skip {
		return nil
	}
	if !reserveBaseVerifySpoolBudget(totalSize) {
		return nil
	}
	if totalSize <= maxInMemoryVerifyBufferBytes {
		return &verifiedSpool{
			mem:      make([]byte, 0, totalSize),
			size:     totalSize,
			reserved: totalSize,
		}
	}
	f, err := os.CreateTemp("", "treedb-objstore-verify-*")
	if err != nil {
		releaseBaseVerifySpoolBudget(totalSize)
		return nil
	}
	return &verifiedSpool{
		file:     f,
		path:     f.Name(),
		size:     totalSize,
		reserved: totalSize,
	}
}

func (r *rangeSource) onVerified(spool *verifiedSpool) bool {
	if spool == nil {
		return false
	}
	if !r.canRetain() || !spool.valid() {
		spool.release()
		return false
	}
	// If the entire object fits in RAMCache without self-eviction, populate
	// RAMCache for cross-reader sharing (keeping DiskRangeBlockCache strictly
	// demand-driven) while also retaining the budgeted reader-owned spool
	// until Close() so eviction from the shared LRU never breaks subsequent
	// reads on this reader when AllowRepeatedFullObjectVerify is false.
	if r.ramCache != nil && spool.size <= r.ramCache.MaxBytes() {
		for blkIdx, off := int64(0), int64(0); off < spool.size; blkIdx, off = blkIdx+1, off+r.blockSize {
			blkLen := min(r.blockSize, spool.size-off)
			buf := make([]byte, blkLen)
			n, err := spool.readAt(buf, off)
			if (err != nil && !errors.Is(err, io.EOF)) || int64(n) != blkLen {
				break
			}
			r.ramCache.Put(remotereader.BlockKey{
				SegmentSHA256: r.sha,
				BlockSize:     r.blockSize,
				BlockIdx:      blkIdx,
			}, buf)
		}
	}
	r.spoolMu.Lock()
	if r.closed {
		r.spoolMu.Unlock()
		spool.release()
		return false
	}
	if r.verifiedSpool != nil {
		r.spoolMu.Unlock()
		spool.release()
		return true
	}
	r.verifiedSpool = spool
	r.spoolCleanup = runtime.AddCleanup(r, func(sp *verifiedSpool) { sp.release() }, spool)
	r.spoolMu.Unlock()
	return true
}

func (r *rangeSource) tryCache(offset, length int64) ([]byte, bool) {
	if !r.canRetain() || offset < 0 || length < 0 || offset > r.size {
		return nil, false
	}
	wantEnd := min(offset+length, r.size)
	if wantEnd == offset {
		return []byte{}, true
	}

	r.spoolMu.RLock()
	sp := r.verifiedSpool
	if sp != nil && !r.closed {
		out := make([]byte, wantEnd-offset)
		n, err := sp.readAt(out, offset)
		r.spoolMu.RUnlock()
		if (err == nil || errors.Is(err, io.EOF)) && int64(n) == wantEnd-offset {
			return out, true
		}
	} else {
		r.spoolMu.RUnlock()
	}

	if r.ramCache == nil && r.diskCache == nil {
		return nil, false
	}

	firstBlk := offset / r.blockSize
	lastBlk := (wantEnd - 1) / r.blockSize
	blocks := make([][]byte, 0, int(lastBlk-firstBlk+1))
	for blkIdx := firstBlk; blkIdx <= lastBlk; blkIdx++ {
		blkStart := blkIdx * r.blockSize
		blkEnd := min(blkStart+r.blockSize, r.size)
		wantLen := blkEnd - blkStart
		blkKey := remotereader.BlockKey{
			SegmentSHA256: r.sha,
			BlockSize:     r.blockSize,
			BlockIdx:      blkIdx,
		}
		var (
			blk []byte
			ok  bool
		)
		if r.ramCache != nil {
			blk, ok = r.ramCache.Get(blkKey)
			if ok && int64(len(blk)) != wantLen {
				return nil, false
			}
		}
		if !ok && r.diskCache != nil {
			blk, ok = r.diskCache.Get(blkKey)
			if ok {
				if int64(len(blk)) != wantLen {
					return nil, false
				}
				if r.ramCache != nil {
					r.ramCache.Put(blkKey, blk)
				}
			}
		}
		if !ok {
			return nil, false
		}
		blocks = append(blocks, blk)
	}

	out := make([]byte, wantEnd-offset)
	for i, blk := range blocks {
		blkIdx := firstBlk + int64(i)
		blkStart := blkIdx * r.blockSize
		blkEnd := min(blkStart+r.blockSize, r.size)
		ovStart := max(offset, blkStart)
		ovEnd := min(wantEnd, blkEnd)
		copy(out[ovStart-offset:ovEnd-offset], blk[ovStart-blkStart:ovEnd-blkStart])
	}
	return out, true
}

func (r *rangeSource) pinForReplica(replicaPath string) string {
	r.etagMu.Lock()
	pin := r.replicaPins[replicaPath]
	r.etagMu.Unlock()
	return pin
}

func (r *rangeSource) readDirectBaseDigestVerified(ctx context.Context, startOff, fetchLen int64) ([]byte, error) {
	const replicaPath = ""
	var (
		flight *baseVerifyFlight
		spool  *verifiedSpool
	)
	for {
		if r.canRetain() {
			if cached, ok := r.tryCache(startOff, fetchLen); ok {
				return cached, nil
			}
		}
		if err := r.checkRepeatedFullVerify(replicaPath); err != nil {
			return nil, err
		}
		fl, isLeader := r.acquire(replicaPath)
		if isLeader {
			if r.canRetain() {
				if cached, ok := r.tryCache(startOff, fetchLen); ok {
					r.finish(replicaPath, fl, nil, false, "")
					return cached, nil
				}
			}
			if err := r.checkRepeatedFullVerify(replicaPath); err != nil {
				r.finish(replicaPath, fl, err, false, "")
				return nil, err
			}
			flight = fl
			if r.canRetain() {
				spool = r.prepareSpool(r.size)
			}
			break
		}
		select {
		case <-fl.done:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		if fl.err == nil {
			if r.canRetain() {
				if cached, ok := r.tryCache(startOff, fetchLen); ok {
					return cached, nil
				}
			}
			continue
		}
		if fl.callerCanceled {
			continue
		}
		return nil, fl.err
	}

	// Verify metadata through the wrapper's own Stat (never invoking a rejected
	// promoted GetRangeVerified) before streaming the full object via GetRange.
	meta, err := r.backend.Stat(ctx, r.key)
	if err != nil {
		if spool != nil {
			spool.release()
		}
		r.finish(replicaPath, flight, err, ctx.Err() != nil, "")
		return nil, err
	}
	if r.size >= 0 && meta.Size >= 0 && meta.Size != r.size {
		staleErr := fmt.Errorf("%w: size mismatch for %q (got %d, want %d)", ErrRemoteSnapshotStale, r.key, meta.Size, r.size)
		if spool != nil {
			spool.release()
		}
		r.finish(replicaPath, flight, staleErr, false, "")
		return nil, staleErr
	}
	r.etagMu.Lock()
	pinnedETag := r.replicaPins[""]
	expectedWeak := r.weakETag
	r.etagMu.Unlock()
	if pinnedETag != "" {
		metaETag := normalizeETag(meta.ETag)
		if metaETag == "" || !etagsMatch(metaETag, pinnedETag) {
			staleErr := fmt.Errorf("%w: ETag mismatch for %q (got %q, want %q)", ErrRemoteSnapshotStale, r.key, metaETag, pinnedETag)
			if spool != nil {
				spool.release()
			}
			r.finish(replicaPath, flight, staleErr, false, "")
			return nil, staleErr
		}
	}
	if expectedWeak != "" && normalizeETag(meta.ETag) != expectedWeak {
		staleErr := fmt.Errorf("%w: weak ETag mismatch for %q (got %q, want %q)", ErrRemoteSnapshotStale, r.key, meta.ETag, expectedWeak)
		if spool != nil {
			spool.release()
		}
		r.finish(replicaPath, flight, staleErr, false, "")
		return nil, staleErr
	}

	data, _, _, _, verr := verifyCandidateRangeBySHA256(ctx, r.backend, r.key, startOff, fetchLen, r.size, r.sha, false, "", 0, nil, spool)
	if verr != nil {
		if spool != nil {
			spool.release()
		}
		r.finish(replicaPath, flight, verr, ctx.Err() != nil, "")
		return nil, verr
	}
	retained := false
	if spool != nil {
		if spool.valid() {
			retained = r.onVerified(spool)
		} else {
			spool.release()
		}
	}
	if !retained {
		r.markUnretainedFullVerify(replicaPath)
	}
	r.finish(replicaPath, flight, nil, false, "")
	return data, nil
}

func (r *rangeSource) readDirectDigestVerified(ctx context.Context, startOff, fetchLen int64, expectedWeakETag string) ([]byte, error) {
	const replicaPath = ""
	var (
		flight *baseVerifyFlight
		spool  *verifiedSpool
	)
	checkValidatorConflict := func() bool {
		r.etagMu.Lock()
		defer r.etagMu.Unlock()
		if expectedWeakETag != "" {
			return r.replicaPins[""] != "" || (r.weakETag != "" && r.weakETag != expectedWeakETag)
		}
		return r.weakETag != ""
	}
	for {
		if checkValidatorConflict() {
			return nil, fmt.Errorf("%w: weak ETag mismatch for %q", ErrRemoteSnapshotStale, r.key)
		}
		if expectedWeakETag == "" {
			if pinned := r.pinForReplica(replicaPath); isStrongETag(pinned) {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				resp, rerr := readRangeVerifiedBackend(ctx, r.backend, r.key, startOff, fetchLen, r.size, pinned)
				if rerr != nil {
					return nil, rerr
				}
				return resp.Data, nil
			}
		}
		if r.canRetain() {
			if cached, ok := r.tryCache(startOff, fetchLen); ok {
				return cached, nil
			}
		}
		if err := r.checkRepeatedFullVerify(replicaPath); err != nil {
			return nil, err
		}
		fl, isLeader := r.acquire(replicaPath)
		if isLeader {
			if checkValidatorConflict() {
				r.finish(replicaPath, fl, nil, false, "")
				return nil, fmt.Errorf("%w: weak ETag mismatch for %q", ErrRemoteSnapshotStale, r.key)
			}
			if expectedWeakETag == "" {
				if pinned := r.pinForReplica(replicaPath); isStrongETag(pinned) {
					r.finish(replicaPath, fl, nil, false, "")
					if err := ctx.Err(); err != nil {
						return nil, err
					}
					resp, rerr := readRangeVerifiedBackend(ctx, r.backend, r.key, startOff, fetchLen, r.size, pinned)
					if rerr != nil {
						return nil, rerr
					}
					return resp.Data, nil
				}
			}
			if r.canRetain() {
				if cached, ok := r.tryCache(startOff, fetchLen); ok {
					r.finish(replicaPath, fl, nil, false, "")
					return cached, nil
				}
			}
			if err := r.checkRepeatedFullVerify(replicaPath); err != nil {
				r.finish(replicaPath, fl, err, false, "")
				return nil, err
			}
			flight = fl
			if r.canRetain() {
				spool = r.prepareSpool(r.size)
			}
			break
		}
		select {
		case <-fl.done:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		if fl.err == nil {
			if checkValidatorConflict() {
				return nil, fmt.Errorf("%w: weak ETag mismatch for %q", ErrRemoteSnapshotStale, r.key)
			}
			if r.canRetain() {
				if cached, ok := r.tryCache(startOff, fetchLen); ok {
					return cached, nil
				}
			}
			if expectedWeakETag == "" && fl.strongETag != "" {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				resp, rerr := readRangeVerifiedBackend(ctx, r.backend, r.key, startOff, fetchLen, r.size, fl.strongETag)
				if rerr != nil {
					return nil, rerr
				}
				return resp.Data, nil
			}
			continue
		}
		if fl.callerCanceled {
			continue
		}
		return nil, fl.err
	}
	var (
		retErr         error
		callerCanceled bool
		retStrongETag  string
	)
	if flight != nil {
		defer func() {
			r.finish(replicaPath, flight, retErr, callerCanceled, retStrongETag)
		}()
	}
	if spool != nil {
		defer func() {
			if spool != nil {
				spool.release()
			}
		}()
	}

	data, strongETag, _, _, err := verifyCandidateRangeBySHA256(ctx, r.backend, r.key, startOff, fetchLen, r.size, r.sha, true, expectedWeakETag, 0, nil, spool)
	retErr = err
	if err != nil {
		callerCanceled = ctx.Err() != nil
		return nil, err
	}
	r.etagMu.Lock()
	if r.mode == rangeModeRaw {
		r.etagMu.Unlock()
		retErr = errors.ErrUnsupported
		return nil, retErr
	}
	if expectedWeakETag != "" {
		if r.replicaPins[""] != "" {
			pinned := r.replicaPins[""]
			r.etagMu.Unlock()
			retErr = fmt.Errorf("%w: weak ETag %q conflicts with strong pin %q for %q", ErrRemoteSnapshotStale, expectedWeakETag, pinned, r.key)
			return nil, retErr
		}
		if r.weakETag != "" && r.weakETag != expectedWeakETag {
			prev := r.weakETag
			r.etagMu.Unlock()
			retErr = fmt.Errorf("%w: weak ETag drifted from %q to %q for %q", ErrRemoteSnapshotStale, prev, expectedWeakETag, r.key)
			return nil, retErr
		}
		r.weakETag = expectedWeakETag
	} else {
		if r.weakETag != "" {
			prev := r.weakETag
			r.etagMu.Unlock()
			retErr = fmt.Errorf("%w: weak ETag %q replaced by %q for %q", ErrRemoteSnapshotStale, prev, strongETag, r.key)
			return nil, retErr
		}
		if strongETag != "" {
			pinned := r.replicaPins[""]
			if pinned == "" {
				if r.replicaPins == nil {
					r.replicaPins = make(map[string]string, 2)
				}
				r.replicaPins[""] = strongETag
			} else if !etagsMatch(strongETag, pinned) {
				r.etagMu.Unlock()
				retErr = fmt.Errorf("%w: ETag drifted from %q to %q for %q", ErrRemoteSnapshotStale, pinned, strongETag, r.key)
				return nil, retErr
			}
			retStrongETag = strongETag
		}
	}
	r.mode = rangeModeVerified
	r.etagMu.Unlock()

	if retStrongETag == "" {
		retained := false
		if spool != nil && spool.valid() && r.canRetain() {
			retained = r.onVerified(spool)
			spool = nil
		}
		if !retained {
			r.markUnretainedFullVerify(replicaPath)
		}
	}
	return data, nil
}

// readDirectUnpinnedFullSpan coordinates concurrent full-span origin reads on
// an unpinned direct verified-range reader before it is known whether the
// server returns a strong, empty, or weak ETag. This prevents concurrent
// full-object reads from bypassing the verification flight and repeat guard
// when the server returns a weak or empty validator, and hashes the returned
// full-object bytes before caching or returning them.
// When handled is false and err is nil, the caller re-reads ETag state and
// continues normal dispatch (skipping direct verifiers if routedErr != nil).
func (r *rangeSource) readDirectUnpinnedFullSpan(ctx context.Context, startOff, fetchLen int64) ([]byte, bool, error, error) {
	const replicaPath = ""
	for {
		r.etagMu.Lock()
		hasStrong := r.replicaPins[""] != ""
		weakETag := r.weakETag
		r.etagMu.Unlock()
		if hasStrong || weakETag != "" {
			return nil, false, nil, nil
		}
		if r.canRetain() {
			if cached, ok := r.tryCache(startOff, fetchLen); ok {
				return cached, true, nil, nil
			}
		}
		if err := r.checkRepeatedFullVerify(replicaPath); err != nil {
			return nil, true, nil, err
		}
		fl, isLeader := r.acquire(replicaPath)
		if !isLeader {
			select {
			case <-fl.done:
			case <-ctx.Done():
				return nil, true, nil, ctx.Err()
			}
			if fl.err != nil && !fl.callerCanceled {
				return nil, true, nil, fl.err
			}
			continue
		}

		r.etagMu.Lock()
		hasStrong = r.replicaPins[""] != ""
		weakETag = r.weakETag
		r.etagMu.Unlock()
		if hasStrong || weakETag != "" {
			r.finish(replicaPath, fl, nil, false, "")
			return nil, false, nil, nil
		}
		if r.canRetain() {
			if cached, ok := r.tryCache(startOff, fetchLen); ok {
				r.finish(replicaPath, fl, nil, false, "")
				return cached, true, nil, nil
			}
		}
		if err := r.checkRepeatedFullVerify(replicaPath); err != nil {
			r.finish(replicaPath, fl, err, false, "")
			return nil, true, nil, err
		}

		var (
			res       RangeResponse
			verr      error
			routedErr error
			gotResp   bool
		)
		if r.routedVerified != nil {
			res, verr = r.routedVerified.GetRangeVerifiedRouted(ctx, r.key, startOff, fetchLen, r.size, "")
			if !errors.Is(verr, errors.ErrUnsupported) {
				gotResp = true
			} else {
				routedErr = verr
			}
		}
		if !gotResp && r.verified != nil {
			res, verr = r.verified.GetRangeVerified(ctx, r.key, startOff, fetchLen, r.size, "")
			if !errors.Is(verr, errors.ErrUnsupported) {
				gotResp = true
			} else if routedErr == nil {
				routedErr = verr
			}
		}
		if !gotResp {
			r.finish(replicaPath, fl, nil, false, "")
			return nil, false, routedErr, nil
		}
		if verr != nil {
			r.finish(replicaPath, fl, verr, ctx.Err() != nil, "")
			return nil, true, routedErr, verr
		}

		raw := res.Data
		normRespETag := normalizeETag(res.ETag)
		// Always verify full-object SHA-256 before adopting the first ETag
		// (strong, weak, or empty), populating caches, or returning bytes.
		if int64(len(raw)) != r.size || sha256HexBytes(raw) != r.sha {
			staleErr := fmt.Errorf("%w: direct unpinned sha256 mismatch for %q", ErrRemoteSnapshotStale, r.key)
			r.finish(replicaPath, fl, staleErr, false, "")
			return nil, true, routedErr, staleErr
		}
		if !isStrongETag(normRespETag) {
			r.etagMu.Lock()
			if r.mode == rangeModeRaw {
				r.etagMu.Unlock()
				r.finish(replicaPath, fl, errors.ErrUnsupported, false, "")
				return nil, true, routedErr, errors.ErrUnsupported
			}
			if r.replicaPins[""] != "" {
				pinned := r.replicaPins[""]
				r.etagMu.Unlock()
				staleErr := fmt.Errorf("%w: ETag %q conflicts with strong pin %q for %q", ErrRemoteSnapshotStale, normRespETag, pinned, r.key)
				r.finish(replicaPath, fl, staleErr, false, "")
				return nil, true, routedErr, staleErr
			}
			if r.weakETag != "" && r.weakETag != normRespETag {
				prev := r.weakETag
				r.etagMu.Unlock()
				staleErr := fmt.Errorf("%w: weak ETag drifted from %q to %q for %q", ErrRemoteSnapshotStale, prev, normRespETag, r.key)
				r.finish(replicaPath, fl, staleErr, false, "")
				return nil, true, routedErr, staleErr
			}
			if normRespETag != "" {
				r.weakETag = normRespETag
			}
			r.mode = rangeModeVerified
			r.etagMu.Unlock()

			retained := false
			if r.canRetain() {
				if sp := r.prepareSpool(r.size); sp != nil {
					if sp.appendChunk(raw) && sp.valid() {
						retained = r.onVerified(sp)
					} else {
						sp.release()
					}
				}
			}
			if !retained {
				r.markUnretainedFullVerify(replicaPath)
			}
			r.finish(replicaPath, fl, nil, false, "")
			return raw, true, routedErr, nil
		}

		// Strong ETag on full-span read (digest already verified above).
		if int64(len(raw)) == fetchLen {
			r.etagMu.Lock()
			if r.mode == rangeModeRaw {
				r.etagMu.Unlock()
				r.finish(replicaPath, fl, errors.ErrUnsupported, false, "")
				return nil, true, routedErr, errors.ErrUnsupported
			}
			if r.weakETag != "" {
				prev := r.weakETag
				r.etagMu.Unlock()
				staleErr := fmt.Errorf("%w: weak ETag %q replaced by %q for %q", ErrRemoteSnapshotStale, prev, normRespETag, r.key)
				r.finish(replicaPath, fl, staleErr, false, "")
				return nil, true, routedErr, staleErr
			}
			pinned := r.replicaPins[""]
			if pinned == "" {
				if r.replicaPins == nil {
					r.replicaPins = make(map[string]string, 2)
				}
				r.replicaPins[""] = normRespETag
			} else if !etagsMatch(normRespETag, pinned) {
				r.etagMu.Unlock()
				staleErr := fmt.Errorf("%w: ETag drifted from %q to %q for %q", ErrRemoteSnapshotStale, pinned, normRespETag, r.key)
				r.finish(replicaPath, fl, staleErr, false, "")
				return nil, true, routedErr, staleErr
			}
			r.mode = rangeModeVerified
			r.etagMu.Unlock()
		}
		r.finish(replicaPath, fl, nil, false, normRespETag)
		return raw, true, routedErr, nil
	}
}

func (r *rangeSource) read(ctx context.Context, startOff, fetchLen int64) ([]byte, error) {
	r.etagMu.Lock()
	expectedETag := r.replicaPins[""]
	expectedWeakETag := r.weakETag
	verifiedModeLatched := r.mode == rangeModeVerified
	// When a failover reader has verified-range capability (e.g. a verified
	// mirror with FallbackOnNotFound: true) and was explicitly pinned at open
	// time, disallow raw primary results so the read routes through the
	// verified mirror. Retaining a raw primary ETag on an unpinned reader does
	// not disable raw primary reads.
	allowRaw := !verifiedModeLatched && !(r.hasVerifier && r.initialPinned)
	r.etagMu.Unlock()

	var (
		raw           []byte
		respETag      string
		servedReplica string
		err           error
		routedErr     error
		handled       bool
		verifiedOK    bool
	)
	if r.failover != nil {
		// Validate metadata (verified range when supported, or non-atomic
		// Stat+GetRange on base-only candidates) strictly on the exact
		// candidate backend that serves the range bytes. This also keeps a
		// verified mirror available when a base-only primary's circuit opens.
		var ioCounter *verifyIOCounter
		if len(r.failoverMeters) > 0 {
			ioCounter = &verifyIOCounter{}
		}
		req := cachedFailoverReadReq{
			key:                 r.key,
			offset:              startOff,
			length:              fetchLen,
			expectedSize:        r.size,
			expectedSHA:         r.sha,
			allowRaw:            allowRaw,
			verifiedModeLatched: verifiedModeLatched,
			pinLookup:           r.pinForReplica,
			ioCounter:           ioCounter,
			baseVerify:          r,
		}
		start := time.Now()
		fres, ferr := r.failover.readRangeForCachedReader(ctx, req)
		elapsed := time.Since(start)
		recordFailoverMeters(r.failoverMeters, ioCounter, fres, elapsed, ferr)
		if ferr != nil {
			return nil, ferr
		}
		raw = fres.data
		respETag = fres.etag
		servedReplica = fres.servedRP
		handled = true
		verifiedOK = fres.verified
	}
	skipDirectVerify := false
	if !handled && r.failover == nil && (r.routedVerified != nil || r.verified != nil) {
		if r.canRetain() {
			if cached, ok := r.tryCache(startOff, fetchLen); ok {
				return cached, nil
			}
		}
		if expectedETag == "" && expectedWeakETag == "" {
			if err := r.checkRepeatedFullVerify(""); err != nil {
				return nil, err
			}
			if startOff == 0 && fetchLen == r.size {
				data, done, rErr, verr := r.readDirectUnpinnedFullSpan(ctx, startOff, fetchLen)
				if done {
					return data, verr
				}
				if rErr != nil {
					routedErr = rErr
					skipDirectVerify = true
				}
				r.etagMu.Lock()
				expectedETag = r.replicaPins[""]
				expectedWeakETag = r.weakETag
				r.etagMu.Unlock()
			}
		}
	}
	if !handled && !skipDirectVerify && expectedETag == "" && expectedWeakETag != "" && (r.routedVerified != nil || r.verified != nil) {
		data, verr := r.readDirectDigestVerified(ctx, startOff, fetchLen, expectedWeakETag)
		if !errors.Is(verr, errors.ErrUnsupported) || errors.Is(verr, errRepeatedFullVerifyUnsupported) {
			if verr != nil {
				return nil, verr
			}
			return data, nil
		}
		routedErr = verr
		skipDirectVerify = true
	}
	if !handled && !skipDirectVerify && r.routedVerified != nil {
		res, verr := r.routedVerified.GetRangeVerifiedRouted(ctx, r.key, startOff, fetchLen, r.size, expectedETag)
		if !errors.Is(verr, errors.ErrUnsupported) {
			if verr != nil {
				// Never populate RAM or Disk cache on verification failure.
				return nil, verr
			}
			raw = res.Data
			respETag = res.ETag
			handled = true
			verifiedOK = true
		} else {
			routedErr = verr
		}
	}
	if !handled && !skipDirectVerify && r.verified != nil {
		res, verr := r.verified.GetRangeVerified(ctx, r.key, startOff, fetchLen, r.size, expectedETag)
		if !errors.Is(verr, errors.ErrUnsupported) {
			if verr != nil {
				// Never populate RAM or Disk cache on verification failure.
				return nil, verr
			}
			raw = res.Data
			respETag = res.ETag
			handled = true
			verifiedOK = true
		} else if routedErr == nil {
			routedErr = verr
		}
	}
	if handled && verifiedOK && r.failover == nil {
		normRespETag := normalizeETag(respETag)
		if expectedETag == "" || (normRespETag != "" && !isStrongETag(normRespETag)) {
			// Unpinned direct read (strong, weak, or missing ETag) or weak
			// response validator: verify full-object SHA-256 before adopting
			// any ETag pin, populating caches, or returning bytes.
			r.etagMu.Lock()
			if r.mode == rangeModeRaw {
				r.etagMu.Unlock()
				return nil, errors.ErrUnsupported
			}
			if r.replicaPins[""] != "" {
				pinned := r.replicaPins[""]
				if !isStrongETag(normRespETag) || !etagsMatch(normRespETag, pinned) {
					r.etagMu.Unlock()
					return nil, fmt.Errorf("%w: ETag %q conflicts with strong pin %q for %q", ErrRemoteSnapshotStale, normRespETag, pinned, r.key)
				}
			}
			if r.weakETag != "" && r.weakETag != normRespETag {
				prev := r.weakETag
				r.etagMu.Unlock()
				return nil, fmt.Errorf("%w: weak ETag drifted from %q to %q for %q", ErrRemoteSnapshotStale, prev, normRespETag, r.key)
			}
			r.etagMu.Unlock()

			if startOff == 0 && int64(len(raw)) == r.size {
				if sha256HexBytes(raw) != r.sha {
					return nil, fmt.Errorf("%w: direct unpinned sha256 mismatch for %q", ErrRemoteSnapshotStale, r.key)
				}
				r.etagMu.Lock()
				if r.mode == rangeModeRaw {
					r.etagMu.Unlock()
					return nil, errors.ErrUnsupported
				}
				if isStrongETag(normRespETag) {
					if r.weakETag != "" {
						prev := r.weakETag
						r.etagMu.Unlock()
						return nil, fmt.Errorf("%w: weak ETag %q replaced by %q for %q", ErrRemoteSnapshotStale, prev, normRespETag, r.key)
					}
					pinned := r.replicaPins[""]
					if pinned == "" {
						if r.replicaPins == nil {
							r.replicaPins = make(map[string]string, 2)
						}
						r.replicaPins[""] = normRespETag
					} else if !etagsMatch(normRespETag, pinned) {
						r.etagMu.Unlock()
						return nil, fmt.Errorf("%w: ETag drifted from %q to %q for %q", ErrRemoteSnapshotStale, pinned, normRespETag, r.key)
					}
					r.mode = rangeModeVerified
					r.etagMu.Unlock()
					return raw, nil
				}
				if r.replicaPins[""] != "" {
					pinned := r.replicaPins[""]
					r.etagMu.Unlock()
					return nil, fmt.Errorf("%w: ETag %q conflicts with strong pin %q for %q", ErrRemoteSnapshotStale, normRespETag, pinned, r.key)
				}
				if r.weakETag != "" && r.weakETag != normRespETag {
					prev := r.weakETag
					r.etagMu.Unlock()
					return nil, fmt.Errorf("%w: weak ETag drifted from %q to %q for %q", ErrRemoteSnapshotStale, prev, normRespETag, r.key)
				}
				if normRespETag != "" {
					r.weakETag = normRespETag
				}
				r.mode = rangeModeVerified
				r.etagMu.Unlock()

				retained := false
				if r.canRetain() {
					if sp := r.prepareSpool(r.size); sp != nil {
						if sp.appendChunk(raw) && sp.valid() {
							retained = r.onVerified(sp)
						} else {
							sp.release()
						}
					}
				}
				if !retained {
					r.markUnretainedFullVerify("")
				}
				return raw, nil
			}
			expectedWeak := ""
			if normRespETag != "" && !isStrongETag(normRespETag) {
				expectedWeak = normRespETag
			}
			return r.readDirectDigestVerified(ctx, startOff, fetchLen, expectedWeak)
		}
	}
	if !handled && r.rejectedPromotedVerifier {
		return r.readDirectBaseDigestVerified(ctx, startOff, fetchLen)
	}
	if !handled {
		// Never downgrade to raw GetRange after verified mode is latched, when
		// a snapshot with a verified-range capability is pinned by ETag, or
		// for an opaque wrapper embedding *FailoverBackend without a
		// routing-safe verifier (cannot guarantee Stat and GetRange hit the
		// same replica). Plain non-failover backends preserve legacy GetRange
		// reads even with a nonempty manifest ETag.
		r.etagMu.Lock()
		disallowRaw := r.mode == rangeModeVerified || ((r.hasVerifier || r.isFailover) && (r.initialPinned || r.replicaPins[""] != "" || r.weakETag != "" || expectedETag != ""))
		r.etagMu.Unlock()
		if disallowRaw {
			if routedErr != nil {
				return nil, routedErr
			}
			return nil, errors.ErrUnsupported
		}
		raw, err = r.backend.GetRange(ctx, r.key, startOff, fetchLen)
		if err != nil {
			return nil, err
		}
	}

	if int64(len(raw)) == fetchLen {
		r.etagMu.Lock()
		if verifiedOK {
			// Non-failover readers never switch raw -> verified. On a failover
			// reader, a base-only primary may serve raw bytes initially and
			// later fail over to a verified mirror, upgrading mode to verified.
			if r.mode == rangeModeRaw && r.failover == nil {
				r.etagMu.Unlock()
				return nil, errors.ErrUnsupported
			}
			if r.failover == nil && r.weakETag != "" {
				prev := r.weakETag
				r.etagMu.Unlock()
				return nil, fmt.Errorf("%w: weak ETag %q replaced by %q for %q", ErrRemoteSnapshotStale, prev, normalizeETag(respETag), r.key)
			}
			if respETag != "" {
				pinned := r.replicaPins[servedReplica]
				if pinned == "" {
					if isStrongETag(respETag) {
						if r.replicaPins == nil {
							r.replicaPins = make(map[string]string, 2)
						}
						r.replicaPins[servedReplica] = normalizeETag(respETag)
					}
				} else if !etagsMatch(respETag, pinned) {
					r.etagMu.Unlock()
					return nil, fmt.Errorf("%w: ETag drifted from %q to %q for %q", ErrRemoteSnapshotStale, pinned, respETag, r.key)
				}
			}
			r.mode = rangeModeVerified
		} else if r.failover != nil {
			// Digest-verified base-only failover result (exact size + full
			// SHA-256 verified): accept without downgrading an already-latched
			// verified mode or weakening pinned verified-primary routing.
			if r.mode != rangeModeVerified && !(r.hasVerifier && r.initialPinned) {
				r.mode = rangeModeRaw
			}
		} else {
			if r.mode == rangeModeVerified || (r.hasVerifier && r.initialPinned) {
				r.etagMu.Unlock()
				if routedErr != nil {
					return nil, routedErr
				}
				return nil, errors.ErrUnsupported
			}
			r.mode = rangeModeRaw
		}
		r.etagMu.Unlock()
	}

	return raw, nil
}
