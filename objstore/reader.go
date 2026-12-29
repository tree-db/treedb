package objstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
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
	BlockSize           int64
	PrefetchBlocks      int
	PrefetchConcurrency int
	RAMCache            *SharedRangeBlockCache
	DiskCache           *DiskRangeBlockCache
	DisableDataCache    bool
	ETag                string
	Context             context.Context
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
	if !hasVerifier {
		rvr = nil
		vr = nil
	}
	var replicaPins map[string]string
	if opts.ETag != "" {
		pinKey := ""
		if fo != nil {
			pinKey = initialPinReplica
			if pinKey == "" {
				pinKey = defaultPrimaryReplicaPath(fo)
			}
		}
		replicaPins = map[string]string{pinKey: opts.ETag}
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
	source := rangeSource{
		backend:          backend,
		failover:         fo,
		failoverMeters:   meters,
		routedVerified:   rvr,
		verified:         vr,
		hasVerifier:      hasVerifier,
		isFailover:       isFailover,
		initialPinned:    opts.ETag != "",
		key:              cleanedKey,
		sha:              sha,
		size:             size,
		blockSize:        blockSize,
		ramCache:         ramCache,
		diskCache:        diskCache,
		disableDataCache: opts.DisableDataCache,
		replicaPins:      replicaPins,
	}
	cfg := remotereader.Options{
		BlockSize:           opts.BlockSize,
		PrefetchBlocks:      opts.PrefetchBlocks,
		PrefetchConcurrency: opts.PrefetchConcurrency,
		DisableDataCache:    opts.DisableDataCache,
		Context:             opts.Context,
		StaleError:          ErrRemoteSnapshotStale,
		ReadRange:           source.read,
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
	if _, hasRVR := b.(RoutedVerifiedRangeBackend); hasRVR {
		return true
	}
	if vr, ok := unroutedVerifiedRangeBackend(b); ok && vr != nil {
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

type rangeReadMode uint8

const (
	rangeModeUnset rangeReadMode = iota
	rangeModeVerified
	rangeModeRaw
)

// rangeSource verifies object-storage identity. Its ETag mutex is never held
// across a backend read.
type rangeSource struct {
	backend          Backend
	failover         *FailoverBackend
	failoverMeters   []TransparentRangeMeter
	routedVerified   RoutedVerifiedRangeBackend
	verified         VerifiedRangeBackend
	hasVerifier      bool
	isFailover       bool
	initialPinned    bool
	key              string
	sha              string
	size             int64
	blockSize        int64
	ramCache         *SharedRangeBlockCache
	diskCache        *DiskRangeBlockCache
	disableDataCache bool

	etagMu      sync.Mutex
	replicaPins map[string]string
	mode        rangeReadMode

	baseVerifyMu     sync.Mutex
	baseVerifyFlight *baseVerifyFlight
}

func (r *rangeSource) canCacheVerifiedBlocks() bool {
	return !r.disableDataCache && (r.ramCache != nil || r.diskCache != nil) && r.blockSize > 0
}

func (r *rangeSource) acquire() (*baseVerifyFlight, bool) {
	r.baseVerifyMu.Lock()
	defer r.baseVerifyMu.Unlock()
	if r.baseVerifyFlight != nil {
		return r.baseVerifyFlight, false
	}
	fl := &baseVerifyFlight{done: make(chan struct{})}
	r.baseVerifyFlight = fl
	return fl, true
}

func (r *rangeSource) finish(fl *baseVerifyFlight, err error) {
	r.baseVerifyMu.Lock()
	fl.err = err
	if r.baseVerifyFlight == fl {
		r.baseVerifyFlight = nil
	}
	close(fl.done)
	r.baseVerifyMu.Unlock()
}

func (r *rangeSource) tryCache(offset, length int64) ([]byte, bool) {
	if !r.canCacheVerifiedBlocks() || offset < 0 || length < 0 || offset > r.size {
		return nil, false
	}
	wantEnd := min(offset+length, r.size)
	if wantEnd == offset {
		return []byte{}, true
	}
	out := make([]byte, wantEnd-offset)
	firstBlk := offset / r.blockSize
	lastBlk := (wantEnd - 1) / r.blockSize
	for blkIdx := firstBlk; blkIdx <= lastBlk; blkIdx++ {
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
		}
		if !ok && r.diskCache != nil {
			blk, ok = r.diskCache.Get(blkKey)
			if ok && r.ramCache != nil {
				r.ramCache.Put(blkKey, blk)
			}
		}
		if !ok {
			return nil, false
		}
		blkStart := blkIdx * r.blockSize
		blkEnd := min(blkStart+r.blockSize, r.size)
		if int64(len(blk)) != blkEnd-blkStart {
			return nil, false
		}
		ovStart := max(offset, blkStart)
		ovEnd := min(wantEnd, blkEnd)
		copy(out[ovStart-offset:ovEnd-offset], blk[ovStart-blkStart:ovEnd-blkStart])
	}
	return out, true
}

func (r *rangeSource) populateCache(src io.ReaderAt, totalSize int64) {
	if !r.canCacheVerifiedBlocks() || src == nil || totalSize <= 0 {
		return
	}
	for blkIdx, off := int64(0), int64(0); off < totalSize; blkIdx, off = blkIdx+1, off+r.blockSize {
		blkLen := min(r.blockSize, totalSize-off)
		buf := make([]byte, blkLen)
		if _, err := src.ReadAt(buf, off); err != nil && !errors.Is(err, io.EOF) {
			return
		}
		blkKey := remotereader.BlockKey{
			SegmentSHA256: r.sha,
			BlockSize:     r.blockSize,
			BlockIdx:      blkIdx,
		}
		if r.diskCache != nil {
			_ = r.diskCache.Put(blkKey, buf)
		}
		if r.ramCache != nil {
			r.ramCache.Put(blkKey, buf)
		}
	}
}

func (r *rangeSource) pinForReplica(replicaPath string) string {
	r.etagMu.Lock()
	pin := r.replicaPins[replicaPath]
	r.etagMu.Unlock()
	return pin
}

func (r *rangeSource) read(ctx context.Context, startOff, fetchLen int64) ([]byte, error) {
	r.etagMu.Lock()
	expectedETag := r.replicaPins[""]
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
		var (
			ioCounter *verifyIOCounter
			coord     baseVerifyCoordinator
		)
		if len(r.failoverMeters) > 0 {
			ioCounter = &verifyIOCounter{}
		}
		if r.canCacheVerifiedBlocks() {
			coord = r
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
			baseVerify:          coord,
		}
		start := time.Now()
		data, etag, rp, verified, ferr := r.failover.readRangeForCachedReader(ctx, req)
		elapsed := time.Since(start)
		for _, m := range r.failoverMeters {
			m.RecordTransparentRangeRead(verified, uint64(len(data)), elapsed, ferr)
			if ioCounter != nil && (ioCounter.statCalls > 0 || ioCounter.rangeCalls > 0 || ioCounter.bytesDown > 0) {
				m.RecordTransparentVerificationIO(ioCounter.statCalls, ioCounter.rangeCalls, ioCounter.bytesDown, 1, int64(len(data)))
			}
		}
		if ferr != nil {
			return nil, ferr
		}
		raw = data
		respETag = etag
		servedReplica = rp
		handled = true
		verifiedOK = verified
	}
	if !handled && r.routedVerified != nil {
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
	if !handled && r.verified != nil {
		res, verr := r.verified.GetRangeVerified(ctx, r.key, startOff, fetchLen, r.size, expectedETag)
		if verr != nil {
			// Never populate RAM or Disk cache on verification failure.
			return nil, verr
		}
		raw = res.Data
		respETag = res.ETag
		handled = true
		verifiedOK = true
	}
	if !handled {
		// Never downgrade to raw GetRange after verified mode is latched, when
		// a snapshot with a verified-range capability is pinned by ETag, or
		// for an opaque wrapper embedding *FailoverBackend without a
		// routing-safe verifier (cannot guarantee Stat and GetRange hit the
		// same replica). Plain non-failover backends preserve legacy GetRange
		// reads even with a nonempty manifest ETag.
		r.etagMu.Lock()
		disallowRaw := r.mode == rangeModeVerified || ((r.hasVerifier || r.isFailover) && (r.initialPinned || r.replicaPins[""] != "" || expectedETag != ""))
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
