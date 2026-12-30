package objstore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"treedb.dev/internal/rangehttp"
)

const (
	defaultFailoverCooldown         = 15 * time.Second
	defaultFailoverFailureThreshold = 1
)

// FailoverOptions configures a FailoverBackend wrapping a low-latency primary
// backend (such as S3 Express One Zone) and a durable fallback backend (such as
// a mirrored multi-AZ S3 Standard bucket).
type FailoverOptions struct {
	// Cooldown is how long reads bypass the primary backend after the circuit
	// trips before a single half-open probe checks whether primary has recovered.
	// Defaults to 15s when <= 0.
	Cooldown time.Duration

	// FailureThreshold is the number of consecutive primary read failures
	// required to trip the circuit. Defaults to 1 when <= 0.
	FailureThreshold int

	// PrimaryTimeout optionally bounds each individual primary read call so a
	// degraded or stalled primary AZ fails over promptly without blocking the
	// caller for the full outer context deadline. Zero disables per-call timeout.
	PrimaryTimeout time.Duration

	// FallbackOnNotFound, when true, falls back to the secondary backend when
	// primary returns ErrNotFound (without tripping the circuit). For
	// GetRangeVerified, it also allows an unsupported base-only primary to
	// route to a verified-range mirror. Defaults to false so genuine missing
	// keys return ErrNotFound immediately.
	FallbackOnNotFound bool

	// Now overrides time.Now for deterministic tests.
	Now func() time.Time
}

// FailoverStats snapshots read routing and circuit-breaker counters for a
// FailoverBackend.
type FailoverStats struct {
	PrimaryReads  int64
	FallbackReads int64
	PrimaryErrors int64
	CircuitTrips  int64
	CircuitOpen   bool
}

// FailoverBackend implements Backend and VerifiedRangeBackend by serving reads
// from a fast primary backend (e.g. S3 Express One Zone) and transparently
// failing over to a mirrored fallback backend (e.g. S3 Standard) on transient
// errors, timeouts, or AZ outages.
//
// Writes (Put) are forwarded to primary; multi-AZ replication is handled
// asynchronously via MirrorSnapshot.
type FailoverBackend struct {
	primary  Backend
	fallback Backend

	cooldown           time.Duration
	failureThreshold   int64
	primaryTimeout     time.Duration
	fallbackOnNotFound bool
	nowFn              func() time.Time

	mu                  sync.Mutex
	consecutiveFailures int64
	openUntil           time.Time
	probeInFlight       bool

	primaryReads  atomic.Int64
	fallbackReads atomic.Int64
	primaryErrors atomic.Int64
	circuitTrips  atomic.Int64
}

var (
	_ Backend                        = (*FailoverBackend)(nil)
	_ VerifiedRangeBackend           = (*FailoverBackend)(nil)
	_ GetWithETagBackend             = (*FailoverBackend)(nil)
	_ ConditionalBackend             = (*FailoverBackend)(nil)
	_ DeleteBackend                  = (*FailoverBackend)(nil)
	_ StreamingPutBackend            = (*FailoverBackend)(nil)
	_ ConditionalStreamingPutBackend = (*FailoverBackend)(nil)
	_ ListBackend                    = (*FailoverBackend)(nil)
)

// PrimarySupportsVerifiedRange reports whether the underlying primary backend
// (walking any nested *FailoverBackend and transparent wrappers with cycle
// detection matching unwrapAuthoritativeBackend) implements
// VerifiedRangeBackend. It is intentionally exported so wrappers embedding
// *FailoverBackend expose effective range-verification capability without
// leaking the raw primary or bypassing wrapper routing.
func (f *FailoverBackend) PrimarySupportsVerifiedRange() bool {
	return primarySupportsVerifiedRangeThroughTransparent(f)
}

// NewFailoverBackend constructs a FailoverBackend routing reads to primary and
// transparently failing over to fallback on primary errors.
func NewFailoverBackend(primary, fallback Backend, opts FailoverOptions) (*FailoverBackend, error) {
	if primary == nil {
		return nil, errors.New("objstore: failover primary backend is nil")
	}
	if fallback == nil {
		return nil, errors.New("objstore: failover fallback backend is nil")
	}
	cooldown := opts.Cooldown
	if cooldown <= 0 {
		cooldown = defaultFailoverCooldown
	}
	threshold := int64(opts.FailureThreshold)
	if threshold <= 0 {
		threshold = defaultFailoverFailureThreshold
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	return &FailoverBackend{
		primary:            primary,
		fallback:           fallback,
		cooldown:           cooldown,
		failureThreshold:   threshold,
		primaryTimeout:     opts.PrimaryTimeout,
		fallbackOnNotFound: opts.FallbackOnNotFound,
		nowFn:              nowFn,
	}, nil
}

// Stats returns a point-in-time snapshot of failover routing counters.
func (f *FailoverBackend) Stats() FailoverStats {
	f.mu.Lock()
	open := !f.openUntil.IsZero() && f.nowFn().Before(f.openUntil)
	f.mu.Unlock()
	return FailoverStats{
		PrimaryReads:  f.primaryReads.Load(),
		FallbackReads: f.fallbackReads.Load(),
		PrimaryErrors: f.primaryErrors.Load(),
		CircuitTrips:  f.circuitTrips.Load(),
		CircuitOpen:   open,
	}
}

// Put forwards writes to the primary backend.
func (f *FailoverBackend) Put(ctx context.Context, key string, data []byte, contentType string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	return f.primary.Put(ctx, key, data, contentType)
}

// PutIfAbsent forwards conditional create writes to the primary backend.
func (f *FailoverBackend) PutIfAbsent(ctx context.Context, key string, data []byte, contentType string) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	cb, ok := f.primary.(ConditionalBackend)
	if !ok {
		return "", fmt.Errorf("objstore: failover primary backend does not support ConditionalBackend: %w", errors.ErrUnsupported)
	}
	return cb.PutIfAbsent(ctx, key, data, contentType)
}

// PutIfMatch forwards conditional CAS writes to the primary backend.
func (f *FailoverBackend) PutIfMatch(ctx context.Context, key string, data []byte, contentType, expectedETag string) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	cb, ok := f.primary.(ConditionalBackend)
	if !ok {
		return "", fmt.Errorf("objstore: failover primary backend does not support ConditionalBackend: %w", errors.ErrUnsupported)
	}
	return cb.PutIfMatch(ctx, key, data, contentType, expectedETag)
}

// Delete forwards object deletion to the primary backend.
func (f *FailoverBackend) Delete(ctx context.Context, key string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	db, ok := f.primary.(DeleteBackend)
	if !ok {
		return fmt.Errorf("objstore: failover primary backend does not support DeleteBackend: %w", errors.ErrUnsupported)
	}
	return db.Delete(ctx, key)
}

// PutReader forwards streaming uploads to the primary backend.
func (f *FailoverBackend) PutReader(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	sb, ok := f.primary.(StreamingPutBackend)
	if !ok || !canUseUnroutedOptionalMethod(f.primary, streamPutBackendType) {
		return "", fmt.Errorf("objstore: failover primary backend does not support StreamingPutBackend: %w", errors.ErrUnsupported)
	}
	return sb.PutReader(ctx, key, r, size, contentType)
}

// PutReaderIfAbsent forwards conditional streaming create writes to the primary
// backend (never failing over to fallback).
func (f *FailoverBackend) PutReaderIfAbsent(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if rcsb, ok := f.primary.(RoutedConditionalStreamingPutBackend); ok {
		etag, err := rcsb.PutReaderIfAbsentRouted(ctx, key, r, size, contentType)
		if !errors.Is(err, errors.ErrUnsupported) {
			return etag, err
		}
	}
	csb, ok := f.primary.(ConditionalStreamingPutBackend)
	if !ok || !canUseUnroutedOptionalMethod(f.primary, condStreamPutBackendType) {
		return "", fmt.Errorf("objstore: failover primary backend does not support ConditionalStreamingPutBackend: %w", errors.ErrUnsupported)
	}
	return csb.PutReaderIfAbsent(ctx, key, r, size, contentType)
}

// List forwards prefix listing to the primary backend.
func (f *FailoverBackend) List(ctx context.Context, prefix, cursor string, maxKeys int) (ListPage, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	lb, ok := f.primary.(ListBackend)
	if !ok {
		return ListPage{}, fmt.Errorf("objstore: failover primary backend does not support ListBackend: %w", errors.ErrUnsupported)
	}
	return lb.List(ctx, prefix, cursor, maxKeys)
}

// GetWithETag forwards coherent bytes+ETag reads directly to the authoritative
// primary backend (never failing over to a potentially stale fallback).
func (f *FailoverBackend) GetWithETag(ctx context.Context, key string) ([]byte, string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if rgwe, ok := f.primary.(RoutedGetWithETagBackend); ok {
		data, etag, err := rgwe.GetWithETagRouted(ctx, key)
		if !errors.Is(err, errors.ErrUnsupported) {
			return data, etag, err
		}
	}
	gwe, ok := f.primary.(GetWithETagBackend)
	if !ok || !canUseUnroutedOptionalMethod(f.primary, getWithETagBackendType) {
		return nil, "", fmt.Errorf("objstore: failover primary backend does not support GetWithETagBackend: %w", errors.ErrUnsupported)
	}
	return gwe.GetWithETag(ctx, key)
}

func (f *FailoverBackend) acquirePrimaryAttempt() (tryPrimary bool, isProbe bool) {
	now := f.nowFn()
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.openUntil.IsZero() {
		return true, false
	}
	if now.Before(f.openUntil) {
		return false, false
	}
	if f.probeInFlight {
		return false, false
	}
	f.probeInFlight = true
	return true, true
}

func (f *FailoverBackend) recordPrimarySuccess(isProbe bool) {
	f.mu.Lock()
	f.consecutiveFailures = 0
	f.openUntil = time.Time{}
	if isProbe {
		f.probeInFlight = false
	}
	f.mu.Unlock()
}

func (f *FailoverBackend) recordPrimaryFailure(isProbe bool) {
	f.primaryErrors.Add(1)
	now := f.nowFn()
	f.mu.Lock()
	if isProbe {
		f.probeInFlight = false
		f.consecutiveFailures = f.failureThreshold
		f.openUntil = now.Add(f.cooldown)
		f.circuitTrips.Add(1)
		f.mu.Unlock()
		return
	}
	f.consecutiveFailures++
	if f.consecutiveFailures >= f.failureThreshold {
		if f.openUntil.IsZero() || !now.Before(f.openUntil) {
			f.circuitTrips.Add(1)
		}
		f.openUntil = now.Add(f.cooldown)
	}
	f.mu.Unlock()
}

func (f *FailoverBackend) releaseProbe(isProbe bool) {
	if !isProbe {
		return
	}
	f.mu.Lock()
	f.probeInFlight = false
	f.mu.Unlock()
}

func (f *FailoverBackend) primaryContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if f.primaryTimeout <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, f.primaryTimeout)
}

func (f *FailoverBackend) shouldFallback(outerCtx context.Context, err error, isProbe bool) (useFallback bool, returnErr error) {
	if err == nil {
		f.recordPrimarySuccess(isProbe)
		return false, nil
	}
	// If the caller's own context was canceled/expired, do not trip the circuit
	// or mask cancellation with a fallback attempt.
	if outerCtx.Err() != nil {
		f.releaseProbe(isProbe)
		return false, outerCtx.Err()
	}
	if errors.Is(err, ErrNotFound) {
		f.releaseProbe(isProbe)
		if f.fallbackOnNotFound {
			return true, nil
		}
		return false, err
	}
	f.recordPrimaryFailure(isProbe)
	return true, nil
}

type primaryOnlyReadsContextKey struct{}

func withPrimaryOnlyReads(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if primaryOnlyReads(ctx) {
		return ctx
	}
	return context.WithValue(ctx, primaryOnlyReadsContextKey{}, true)
}

func primaryOnlyReads(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(primaryOnlyReadsContextKey{}).(bool)
	return v
}

type replicaPathRecorderKey struct{}

type replicaPathRecorder struct {
	path string
}

func withReplicaPathRecorder(ctx context.Context, rec *replicaPathRecorder) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, replicaPathRecorderKey{}, rec)
}

func joinReplicaPath(prefix, branch string) string {
	if prefix == "" {
		return branch
	}
	return prefix + "." + branch
}

func defaultPrimaryReplicaPath(f *FailoverBackend) string {
	if f == nil {
		return ""
	}
	seen := map[*FailoverBackend]struct{}{f: {}}
	path := "p"
	cur := f.primary
	for {
		nf := transparentFailoverBackend(cur)
		if nf == nil {
			return path
		}
		if _, dup := seen[nf]; dup {
			return path
		}
		seen[nf] = struct{}{}
		path += ".p"
		cur = nf.primary
	}
}

// Get reads the full object from primary, failing over to fallback on primary
// transient/AZ errors unless ctx requires primary-only reads (e.g. staging).
func (f *FailoverBackend) Get(ctx context.Context, key string) ([]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	parentRec, _ := ctx.Value(replicaPathRecorderKey{}).(*replicaPathRecorder)
	recordBranch := func(branch string, childRec *replicaPathRecorder) {
		if parentRec == nil {
			return
		}
		if childRec != nil && childRec.path != "" {
			parentRec.path = branch + "." + childRec.path
		} else {
			parentRec.path = branch
		}
	}
	if primaryOnlyReads(ctx) {
		pctx, cancel := f.primaryContext(ctx)
		defer cancel()
		var childRec *replicaPathRecorder
		if parentRec != nil {
			childRec = &replicaPathRecorder{}
			pctx = withReplicaPathRecorder(pctx, childRec)
		}
		data, err := f.primary.Get(pctx, key)
		if err == nil {
			f.primaryReads.Add(1)
			recordBranch("p", childRec)
		}
		return data, err
	}
	tryPrimary, isProbe := f.acquirePrimaryAttempt()
	if tryPrimary {
		var childRec *replicaPathRecorder
		callCtx := ctx
		if parentRec != nil {
			childRec = &replicaPathRecorder{}
			callCtx = withReplicaPathRecorder(ctx, childRec)
		}
		data, useFallback, retErr := f.tryPrimaryGet(callCtx, key, isProbe)
		if !useFallback {
			if retErr == nil {
				f.primaryReads.Add(1)
				recordBranch("p", childRec)
			}
			return data, retErr
		}
	}
	f.fallbackReads.Add(1)
	fctx := ctx
	var childRec *replicaPathRecorder
	if parentRec != nil {
		childRec = &replicaPathRecorder{}
		fctx = withReplicaPathRecorder(ctx, childRec)
	}
	data, err := f.fallback.Get(fctx, key)
	if err == nil {
		recordBranch("f", childRec)
	}
	return data, err
}

func (f *FailoverBackend) tryPrimaryGet(ctx context.Context, key string, isProbe bool) ([]byte, bool, error) {
	pctx, cancel := f.primaryContext(ctx)
	defer cancel()
	probeHandled := false
	defer func() {
		if isProbe && !probeHandled {
			f.releaseProbe(true)
		}
	}()
	data, err := f.primary.Get(pctx, key)
	useFallback, retErr := f.shouldFallback(ctx, err, isProbe)
	probeHandled = true
	return data, useFallback, retErr
}

// GetRange reads a byte range from primary, failing over to fallback on primary
// transient/AZ errors unless ctx requires primary-only reads (e.g. staging).
func (f *FailoverBackend) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if primaryOnlyReads(ctx) {
		pctx, cancel := f.primaryContext(ctx)
		defer cancel()
		data, err := f.primary.GetRange(pctx, key, offset, length)
		if err == nil {
			f.primaryReads.Add(1)
		}
		return data, err
	}
	tryPrimary, isProbe := f.acquirePrimaryAttempt()
	if tryPrimary {
		data, useFallback, retErr := f.tryPrimaryGetRange(ctx, key, offset, length, isProbe)
		if !useFallback {
			if retErr == nil {
				f.primaryReads.Add(1)
			}
			return data, retErr
		}
	}
	f.fallbackReads.Add(1)
	return f.fallback.GetRange(ctx, key, offset, length)
}

func (f *FailoverBackend) tryPrimaryGetRange(ctx context.Context, key string, offset, length int64, isProbe bool) ([]byte, bool, error) {
	pctx, cancel := f.primaryContext(ctx)
	defer cancel()
	probeHandled := false
	defer func() {
		if isProbe && !probeHandled {
			f.releaseProbe(true)
		}
	}()
	data, err := f.primary.GetRange(pctx, key, offset, length)
	useFallback, retErr := f.shouldFallback(ctx, err, isProbe)
	probeHandled = true
	return data, useFallback, retErr
}

// GetRangeVerified reads a verified byte range from primary, failing over to
// fallback on primary transient/AZ errors unless ctx requires primary-only
// reads (e.g. staging). It requires a routing-safe VerifiedRangeBackend on the
// selected route and returns errors.ErrUnsupported for base-only replicas
// (non-atomic Stat+GetRange fallback is disabled). When FallbackOnNotFound is
// enabled, an unsupported primary routes to a verified mirror. Callers needing
// verified reads over base-only replicas should migrate to a routing-safe
// verifier or use CachedRangeReaderAt, which validates bytes via full SHA-256
// digest verification. On failover, expectedSize is still strictly verified
// while expectedETag and the returned fallback ETag are cleared because
// mirrored objects in S3 Express and S3 Standard may carry distinct ETags for
// identical content-addressed bytes.
func (f *FailoverBackend) GetRangeVerified(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (RangeResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if primaryOnlyReads(ctx) {
		pctx, cancel := f.primaryContext(ctx)
		defer cancel()
		resp, err := readRangeVerifiedBackend(pctx, f.primary, key, offset, length, expectedSize, expectedETag)
		if err == nil {
			f.primaryReads.Add(1)
		}
		return resp, err
	}
	tryPrimary, isProbe := f.acquirePrimaryAttempt()
	if tryPrimary {
		resp, useFallback, retErr := f.tryPrimaryGetRangeVerified(ctx, key, offset, length, expectedSize, expectedETag, isProbe)
		if !useFallback {
			if retErr == nil {
				f.primaryReads.Add(1)
			}
			return resp, retErr
		}
	}
	f.fallbackReads.Add(1)
	resp, err := readRangeVerifiedBackend(ctx, f.fallback, key, offset, length, expectedSize, "")
	if err != nil {
		return RangeResponse{}, err
	}
	// Never return fallback's ETag so CachedRangeReaderAt does not latch a
	// fallback ETag that differs from primary (or reject failover after latching
	// primary's ETag).
	resp.ETag = ""
	return resp, nil
}

func (f *FailoverBackend) tryPrimaryGetRangeVerified(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string, isProbe bool) (RangeResponse, bool, error) {
	pctx, cancel := f.primaryContext(ctx)
	defer cancel()
	probeHandled := false
	defer func() {
		if isProbe && !probeHandled {
			f.releaseProbe(true)
		}
	}()
	resp, err := readRangeVerifiedBackend(pctx, f.primary, key, offset, length, expectedSize, expectedETag)
	if isRangeCapabilityStaleErr(err) {
		f.releaseProbe(isProbe)
		probeHandled = true
		return RangeResponse{}, f.fallback != nil, err
	}
	if errors.Is(err, errors.ErrUnsupported) {
		f.releaseProbe(isProbe)
		probeHandled = true
		return RangeResponse{}, f.fallbackOnNotFound, err
	}
	if errors.Is(err, ErrRemoteSnapshotStale) && !errors.Is(err, ErrNotFound) {
		f.releaseProbe(isProbe)
		probeHandled = true
		return RangeResponse{}, false, err
	}
	useFallback, retErr := f.shouldFallback(ctx, err, isProbe)
	probeHandled = true
	return resp, useFallback, retErr
}

var (
	errFailoverTryMirror       = errors.New("objstore: failover retry on mirror")
	errPrimaryDeferredToMirror = fmt.Errorf("objstore: base-only primary deferred to verified mirror: %w", errors.ErrUnsupported)
)

func isRangeCapabilityStaleErr(err error) bool {
	return errors.Is(err, rangehttp.ErrRangeIgnored) ||
		errors.Is(err, rangehttp.ErrMissingETag) ||
		errors.Is(err, rangehttp.ErrContentEncoding)
}

func isGenuineStaleErr(err error) bool {
	return errors.Is(err, ErrRemoteSnapshotStale) &&
		!errors.Is(err, ErrNotFound) &&
		!isRangeCapabilityStaleErr(err)
}

type cachedFailoverReadResult struct {
	data            []byte
	etag            string
	servedRP        string
	verified        bool
	attempted       bool
	servedFromCache bool
}

func recordFailoverMeters(meters []TransparentRangeMeter, ioCounter *verifyIOCounter, res cachedFailoverReadResult, elapsed time.Duration, err error) {
	if len(meters) == 0 || (!res.attempted && err == nil) {
		return
	}
	bytesOut := int64(len(res.data))
	if err != nil || res.servedFromCache {
		bytesOut = 0
	}
	hasExtraVerifyIO := ioCounter != nil && (ioCounter.statCalls > 0 ||
		ioCounter.rangeCalls > 1 ||
		ioCounter.bytesDown > bytesOut ||
		(err != nil && (ioCounter.statCalls > 0 || ioCounter.rangeCalls > 0 || ioCounter.bytesDown > 0)) ||
		(res.servedFromCache && (ioCounter.statCalls > 0 || ioCounter.rangeCalls > 0 || ioCounter.bytesDown > 0)))
	for _, m := range meters {
		m.RecordTransparentRangeRead(res.verified, uint64(bytesOut), elapsed, err)
		if hasExtraVerifyIO {
			m.RecordTransparentVerificationIO(ioCounter.statCalls, ioCounter.rangeCalls, ioCounter.bytesDown, 1, bytesOut)
		}
	}
}

var maxInMemoryVerifyBufferBytes int64 = 4 << 20 // 4 MiB

type verifyIOCounter struct {
	statCalls  int64
	rangeCalls int64
	bytesDown  int64
}

func (c *verifyIOCounter) add(statCalls, rangeCalls, bytesDown int64) {
	if c == nil {
		return
	}
	c.statCalls += statCalls
	c.rangeCalls += rangeCalls
	c.bytesDown += bytesDown
}

func (c *verifyIOCounter) addFrom(other *verifyIOCounter) {
	if c == nil || other == nil {
		return
	}
	c.statCalls += other.statCalls
	c.rangeCalls += other.rangeCalls
	c.bytesDown += other.bytesDown
}

type baseVerifyCoordinator interface {
	canRetain() bool
	checkRepeatedFullVerify(replicaPath string) error
	markUnretainedFullVerify(replicaPath string)
	acquire(replicaPath string) (flight *baseVerifyFlight, isLeader bool)
	finish(replicaPath string, flight *baseVerifyFlight, err error, callerCanceled bool, strongETag string)
	tryCache(offset, length int64) ([]byte, bool)
	prepareSpool(totalSize int64) *verifiedSpool
	onVerified(spool *verifiedSpool) bool
}

type baseVerifyFlight struct {
	done           chan struct{}
	err            error
	callerCanceled bool
	strongETag     string
}

type cachedFailoverReadReq struct {
	key                 string
	offset              int64
	length              int64
	expectedSize        int64
	expectedSHA         string
	allowRaw            bool
	verifiedModeLatched bool
	opTimeout           time.Duration
	pinLookup           func(replicaPath string) string
	ioCounter           *verifyIOCounter
	baseVerify          baseVerifyCoordinator
}

func minPositiveDuration(a, b time.Duration) time.Duration {
	switch {
	case a <= 0:
		return b
	case b <= 0:
		return a
	case a < b:
		return a
	default:
		return b
	}
}

func withPerOpTimeout(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if timeout <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, timeout)
}

// verifyCandidateRangeBySHA256 streams the full candidate object once in
// verifyObjectChunkBytes chunks, verifies SHA-256 == expectedSHA and total
// length == expectedSize, and captures only the overlap [offset, offset+length)
// directly from the verified pass without re-reading. When useVerifiedRange is
// true, it enforces any strong ETag observed during the pass and returns a
// strong ETag from chunk 0 (if present) for replica-local pinning without
// rejecting unpinned replicas that omit ETags. When spool is non-nil, chunks
// are captured into spool during the pass; callers must only publish spool
// after verifyCandidateRangeBySHA256 returns err == nil.
func verifyCandidateRangeBySHA256(
	ctx context.Context,
	b Backend,
	key string,
	offset, length, expectedSize int64,
	expectedSHA string,
	useVerifiedRange bool,
	expectedWeakETag string,
	opTimeout time.Duration,
	ioCounter *verifyIOCounter,
	spool *verifiedSpool,
) ([]byte, string, bool, bool, error) {
	if expectedSize < 0 || expectedSHA == "" || offset < 0 || length < 0 || offset > expectedSize {
		return nil, "", useVerifiedRange, false, fmt.Errorf("%w: invalid failover verification parameters for %q", ErrRemoteSnapshotStale, key)
	}
	wantEnd := min(offset+length, expectedSize)
	rangeBytes := make([]byte, wantEnd-offset)
	if expectedSize == 0 {
		if sha256HexBytes(nil) != expectedSHA {
			return nil, "", useVerifiedRange, false, fmt.Errorf("%w: failover candidate sha256 mismatch for %q", ErrRemoteSnapshotStale, key)
		}
		if !useVerifiedRange {
			if err := ctx.Err(); err != nil {
				return nil, "", false, false, err
			}
			opCtx, cancel := withPerOpTimeout(ctx, opTimeout)
			data, err := b.Get(opCtx, key)
			cancel()
			ioCounter.add(0, 1, int64(len(data)))
			if err != nil {
				return nil, "", false, true, err
			}
			if len(data) != 0 {
				return nil, "", false, true, fmt.Errorf("%w: failover candidate expected empty object for %q (got %d bytes)", ErrRemoteSnapshotStale, key, len(data))
			}
			return rangeBytes, "", false, true, nil
		}
		return rangeBytes, "", useVerifiedRange, false, nil
	}

	h := sha256.New()
	var (
		strongETag       string
		canLatchPin      bool
		backendAttempted bool
	)
	for off := int64(0); off < expectedSize; {
		if err := ctx.Err(); err != nil {
			return nil, "", useVerifiedRange, backendAttempted, err
		}
		chunkLen := min(verifyObjectChunkBytes, expectedSize-off)
		var chunkData []byte
		if useVerifiedRange {
			opCtx, cancel := withPerOpTimeout(ctx, opTimeout)
			resp, err := readRangeVerifiedBackend(opCtx, b, key, off, chunkLen, expectedSize, strongETag)
			cancel()
			if !errors.Is(err, errors.ErrUnsupported) {
				backendAttempted = true
				ioCounter.add(0, 1, int64(len(resp.Data)))
			}
			if err != nil {
				return nil, "", true, backendAttempted, err
			}
			chunkData = resp.Data
			gotETag := normalizeETag(resp.ETag)
			if expectedWeakETag != "" {
				if gotETag != expectedWeakETag {
					return nil, "", true, backendAttempted, fmt.Errorf("%w: verified range weak ETag mismatch for %q (got %q, want %q)", ErrRemoteSnapshotStale, key, gotETag, expectedWeakETag)
				}
			} else if strongETag == "" {
				if isStrongETag(gotETag) {
					strongETag = gotETag
					if off == 0 {
						canLatchPin = true
					}
				}
			} else if !etagsMatch(gotETag, strongETag) {
				return nil, "", true, backendAttempted, fmt.Errorf("%w: verified failover replica ETag drifted across chunks for %q (%q vs %q)", ErrRemoteSnapshotStale, key, gotETag, strongETag)
			}
		} else {
			reqLen := chunkLen
			if off+chunkLen == expectedSize && off <= math.MaxInt64-chunkLen-1 {
				// Request one byte past expectedSize on the final chunk so an
				// oversized replacement sharing the exact prefix returns
				// chunkLen+1 bytes and fails exact-length validation.
				reqLen = chunkLen + 1
			}
			opCtx, cancel := withPerOpTimeout(ctx, opTimeout)
			var err error
			chunkData, err = b.GetRange(opCtx, key, off, reqLen)
			cancel()
			backendAttempted = true
			ioCounter.add(0, 1, int64(len(chunkData)))
			if err != nil {
				return nil, "", false, backendAttempted, err
			}
		}
		if int64(len(chunkData)) != chunkLen {
			return nil, "", useVerifiedRange, backendAttempted, fmt.Errorf("%w: failover candidate unexpected range length during sha256 verification for %q (got %d, want %d)", ErrRemoteSnapshotStale, key, len(chunkData), chunkLen)
		}
		_, _ = h.Write(chunkData)
		chunkEnd := off + chunkLen
		ovStart := max(offset, off)
		ovEnd := min(wantEnd, chunkEnd)
		if ovStart < ovEnd {
			copy(rangeBytes[ovStart-offset:ovEnd-offset], chunkData[ovStart-off:ovEnd-off])
		}
		if spool != nil {
			if !spool.appendChunk(chunkData) {
				spool.release()
				spool = nil
			}
		}
		off += chunkLen
	}
	gotSHA := hex.EncodeToString(h.Sum(nil))
	if gotSHA != expectedSHA {
		return nil, "", useVerifiedRange, backendAttempted, fmt.Errorf("%w: failover candidate sha256 mismatch for %q (got %s, want %s)", ErrRemoteSnapshotStale, key, gotSHA, expectedSHA)
	}
	if !useVerifiedRange {
		return rangeBytes, "", false, backendAttempted, nil
	}
	if !canLatchPin {
		strongETag = ""
	}
	return rangeBytes, strongETag, true, backendAttempted, nil
}

func readCandidateRangeForCachedReader(ctx context.Context, b Backend, req cachedFailoverReadReq, replicaPath string, inFallback bool, seen map[*FailoverBackend]struct{}) (cachedFailoverReadResult, error) {
	if nf, meters := transparentFailoverBackendWithMeters(b); nf != nil {
		nestedReq := req
		var nestedIO *verifyIOCounter
		if len(meters) > 0 {
			nestedIO = &verifyIOCounter{}
			nestedReq.ioCounter = nestedIO
		}
		start := time.Now()
		res, err := nf.readRangeForCachedReaderWithSeen(ctx, nestedReq, replicaPath, inFallback, seen)
		elapsed := time.Since(start)
		if nestedIO != nil {
			req.ioCounter.addFrom(nestedIO)
		}
		recordFailoverMeters(meters, nestedIO, res, elapsed, err)
		return res, err
	}
	pinnedETag := ""
	if req.pinLookup != nil {
		pinnedETag = req.pinLookup(replicaPath)
	}
	// Weak manifest ETags (e.g. copied by MirrorSnapshot from destination Stat)
	// cannot satisfy strong ETag validation; treat them as absent so the
	// digest-verified path validates exact size and SHA-256 instead of falsely
	// rejecting an unchanged object.
	if !isStrongETag(pinnedETag) {
		pinnedETag = ""
	}
	_, hasRVR := b.(RoutedVerifiedRangeBackend)
	_, hasVR := unroutedVerifiedRangeBackend(b)
	if (hasRVR || hasVR) && backendSupportsVerifiedRangeForReader(b, false, nil, 0) {
		if pinnedETag != "" {
			if err := ctx.Err(); err != nil {
				return cachedFailoverReadResult{servedRP: replicaPath, verified: true}, err
			}
			opCtx, cancel := withPerOpTimeout(ctx, req.opTimeout)
			resp, err := readRangeVerifiedBackend(opCtx, b, req.key, req.offset, req.length, req.expectedSize, pinnedETag)
			cancel()
			if !errors.Is(err, errors.ErrUnsupported) {
				req.ioCounter.add(0, 1, int64(len(resp.Data)))
				return cachedFailoverReadResult{
					data:      resp.Data,
					etag:      resp.ETag,
					servedRP:  replicaPath,
					verified:  true,
					attempted: true,
				}, err
			}
		} else {
			res, err := tryUnpinnedVerifiedCandidate(ctx, b, req, replicaPath)
			if !errors.Is(err, errors.ErrUnsupported) || errors.Is(err, errRepeatedFullVerifyUnsupported) {
				res.servedRP = replicaPath
				res.verified = true
				return res, err
			}
		}
	}
	if isFailoverThroughTransparent(b) {
		return cachedFailoverReadResult{servedRP: replicaPath}, errors.ErrUnsupported
	}
	if !req.allowRaw && !(inFallback && req.expectedSHA != "") {
		if !inFallback && req.expectedSHA != "" {
			return cachedFailoverReadResult{servedRP: replicaPath}, errPrimaryDeferredToMirror
		}
		return cachedFailoverReadResult{servedRP: replicaPath}, errors.ErrUnsupported
	}

	// Always coordinate concurrent base-only verification passes per replica
	// path so unretained/cache-disabled spans serialize and enforce
	// AllowRepeatedFullObjectVerify without launching duplicate full downloads.
	// Spool allocation and cache lookups remain conditional on canRetain().
	var (
		flight *baseVerifyFlight
		spool  *verifiedSpool
	)
	if req.baseVerify != nil {
		for {
			if req.baseVerify.canRetain() {
				if cached, ok := req.baseVerify.tryCache(req.offset, req.length); ok {
					return cachedFailoverReadResult{data: cached, servedRP: replicaPath, servedFromCache: true}, nil
				}
			}
			if err := req.baseVerify.checkRepeatedFullVerify(replicaPath); err != nil {
				return cachedFailoverReadResult{servedRP: replicaPath}, err
			}
			fl, isLeader := req.baseVerify.acquire(replicaPath)
			if isLeader {
				if req.baseVerify.canRetain() {
					if cached, ok := req.baseVerify.tryCache(req.offset, req.length); ok {
						req.baseVerify.finish(replicaPath, fl, nil, false, "")
						return cachedFailoverReadResult{data: cached, servedRP: replicaPath, servedFromCache: true}, nil
					}
				}
				if err := req.baseVerify.checkRepeatedFullVerify(replicaPath); err != nil {
					req.baseVerify.finish(replicaPath, fl, err, false, "")
					return cachedFailoverReadResult{servedRP: replicaPath}, err
				}
				flight = fl
				if req.baseVerify.canRetain() {
					spool = req.baseVerify.prepareSpool(req.expectedSize)
				}
				break
			}
			select {
			case <-fl.done:
			case <-ctx.Done():
				return cachedFailoverReadResult{servedRP: replicaPath}, ctx.Err()
			}
			if fl.err == nil {
				if req.baseVerify.canRetain() {
					if cached, ok := req.baseVerify.tryCache(req.offset, req.length); ok {
						return cachedFailoverReadResult{data: cached, servedRP: replicaPath, servedFromCache: true}, nil
					}
				}
				// Object was not retained in cache/spool (e.g. DisableDataCache
				// or over spool budget); loop back to re-check policy/acquire.
				continue
			}
			if fl.callerCanceled {
				continue
			}
			return cachedFailoverReadResult{servedRP: replicaPath}, fl.err
		}
	}
	var (
		retErr         error
		callerCanceled bool
	)
	if flight != nil {
		defer func() {
			req.baseVerify.finish(replicaPath, flight, retErr, callerCanceled, "")
		}()
	}
	if spool != nil {
		defer func() {
			if spool != nil {
				spool.release()
			}
		}()
	}
	if req.baseVerify != nil {
		if err := req.baseVerify.checkRepeatedFullVerify(replicaPath); err != nil {
			retErr = err
			return cachedFailoverReadResult{servedRP: replicaPath}, err
		}
	}

	attempted := false
	// Pre-flight Stat fails fast on size mismatch or explicit replica-pin
	// mismatch before streaming, while the bytes served are always bound to a
	// full digest-verified pass (never relying on non-atomic Stat+GetRange or
	// rejecting weak/missing ETags on unpinned base-only replicas).
	if req.expectedSize >= 0 || pinnedETag != "" {
		if err := ctx.Err(); err != nil {
			retErr = err
			callerCanceled = true
			return cachedFailoverReadResult{servedRP: replicaPath}, err
		}
		opCtx, cancel := withPerOpTimeout(ctx, req.opTimeout)
		meta, err := b.Stat(opCtx, req.key)
		cancel()
		attempted = true
		req.ioCounter.add(1, 0, 0)
		if err != nil {
			retErr = err
			callerCanceled = ctx.Err() != nil
			return cachedFailoverReadResult{servedRP: replicaPath, attempted: true}, err
		}
		if req.expectedSize >= 0 && meta.Size >= 0 && meta.Size != req.expectedSize {
			retErr = fmt.Errorf("%w: base-only failover size mismatch for %q (got %d, want %d)", ErrRemoteSnapshotStale, req.key, meta.Size, req.expectedSize)
			return cachedFailoverReadResult{servedRP: replicaPath, attempted: true}, retErr
		}
		if pinnedETag != "" {
			metaETag := normalizeETag(meta.ETag)
			if metaETag == "" || !etagsMatch(metaETag, pinnedETag) {
				retErr = fmt.Errorf("%w: base-only failover etag mismatch for %q (got %q, want %q)", ErrRemoteSnapshotStale, req.key, metaETag, pinnedETag)
				return cachedFailoverReadResult{servedRP: replicaPath, attempted: true}, retErr
			}
		}
	}
	data, _, _, verifyAttempted, err := verifyCandidateRangeBySHA256(ctx, b, req.key, req.offset, req.length, req.expectedSize, req.expectedSHA, false, "", req.opTimeout, req.ioCounter, spool)
	attempted = attempted || verifyAttempted
	retErr = err
	if err != nil {
		callerCanceled = ctx.Err() != nil
		return cachedFailoverReadResult{servedRP: replicaPath, attempted: attempted}, err
	}
	retained := false
	if spool != nil && spool.valid() && req.baseVerify != nil && req.baseVerify.canRetain() {
		retained = req.baseVerify.onVerified(spool)
		spool = nil
	}
	if !retained && req.baseVerify != nil {
		req.baseVerify.markUnretainedFullVerify(replicaPath)
	}
	return cachedFailoverReadResult{data: data, servedRP: replicaPath, attempted: attempted}, nil
}

func tryUnpinnedVerifiedCandidate(ctx context.Context, b Backend, req cachedFailoverReadReq, replicaPath string) (cachedFailoverReadResult, error) {
	var (
		flight *baseVerifyFlight
		spool  *verifiedSpool
	)
	if req.baseVerify != nil {
		for {
			if req.pinLookup != nil {
				if pinned := req.pinLookup(replicaPath); isStrongETag(pinned) {
					if err := ctx.Err(); err != nil {
						return cachedFailoverReadResult{}, err
					}
					opCtx, cancel := withPerOpTimeout(ctx, req.opTimeout)
					resp, rerr := readRangeVerifiedBackend(opCtx, b, req.key, req.offset, req.length, req.expectedSize, pinned)
					cancel()
					if !errors.Is(rerr, errors.ErrUnsupported) {
						req.ioCounter.add(0, 1, int64(len(resp.Data)))
						return cachedFailoverReadResult{data: resp.Data, etag: resp.ETag, attempted: true}, rerr
					}
					return cachedFailoverReadResult{}, rerr
				}
			}
			if req.baseVerify.canRetain() {
				if cached, ok := req.baseVerify.tryCache(req.offset, req.length); ok {
					return cachedFailoverReadResult{data: cached, servedFromCache: true}, nil
				}
			}
			if err := req.baseVerify.checkRepeatedFullVerify(replicaPath); err != nil {
				return cachedFailoverReadResult{}, err
			}
			fl, isLeader := req.baseVerify.acquire(replicaPath)
			if isLeader {
				if req.pinLookup != nil {
					if pinned := req.pinLookup(replicaPath); isStrongETag(pinned) {
						req.baseVerify.finish(replicaPath, fl, nil, false, "")
						if err := ctx.Err(); err != nil {
							return cachedFailoverReadResult{}, err
						}
						opCtx, cancel := withPerOpTimeout(ctx, req.opTimeout)
						resp, rerr := readRangeVerifiedBackend(opCtx, b, req.key, req.offset, req.length, req.expectedSize, pinned)
						cancel()
						if !errors.Is(rerr, errors.ErrUnsupported) {
							req.ioCounter.add(0, 1, int64(len(resp.Data)))
							return cachedFailoverReadResult{data: resp.Data, etag: resp.ETag, attempted: true}, rerr
						}
						return cachedFailoverReadResult{}, rerr
					}
				}
				if req.baseVerify.canRetain() {
					if cached, ok := req.baseVerify.tryCache(req.offset, req.length); ok {
						req.baseVerify.finish(replicaPath, fl, nil, false, "")
						return cachedFailoverReadResult{data: cached, servedFromCache: true}, nil
					}
				}
				if err := req.baseVerify.checkRepeatedFullVerify(replicaPath); err != nil {
					req.baseVerify.finish(replicaPath, fl, err, false, "")
					return cachedFailoverReadResult{}, err
				}
				flight = fl
				if req.baseVerify.canRetain() {
					spool = req.baseVerify.prepareSpool(req.expectedSize)
				}
				break
			}
			select {
			case <-fl.done:
			case <-ctx.Done():
				return cachedFailoverReadResult{}, ctx.Err()
			}
			if fl.err == nil {
				if req.baseVerify.canRetain() {
					if cached, ok := req.baseVerify.tryCache(req.offset, req.length); ok {
						return cachedFailoverReadResult{data: cached, etag: fl.strongETag, servedFromCache: true}, nil
					}
				}
				if fl.strongETag != "" {
					if err := ctx.Err(); err != nil {
						return cachedFailoverReadResult{}, err
					}
					opCtx, cancel := withPerOpTimeout(ctx, req.opTimeout)
					resp, rerr := readRangeVerifiedBackend(opCtx, b, req.key, req.offset, req.length, req.expectedSize, fl.strongETag)
					cancel()
					if !errors.Is(rerr, errors.ErrUnsupported) {
						req.ioCounter.add(0, 1, int64(len(resp.Data)))
						return cachedFailoverReadResult{data: resp.Data, etag: resp.ETag, attempted: true}, rerr
					}
					return cachedFailoverReadResult{}, rerr
				}
				// Object was not retained in cache/spool (e.g. DisableDataCache
				// or over spool budget); loop back to re-check policy/acquire.
				continue
			}
			if fl.callerCanceled {
				continue
			}
			return cachedFailoverReadResult{}, fl.err
		}
	}
	var (
		retErr         error
		callerCanceled bool
		retETag        string
	)
	if flight != nil {
		defer func() {
			req.baseVerify.finish(replicaPath, flight, retErr, callerCanceled, retETag)
		}()
	}
	if spool != nil {
		defer func() {
			if spool != nil {
				spool.release()
			}
		}()
	}
	if req.baseVerify != nil {
		if err := req.baseVerify.checkRepeatedFullVerify(replicaPath); err != nil {
			retErr = err
			return cachedFailoverReadResult{}, err
		}
	}

	data, strongETag, _, attempted, err := verifyCandidateRangeBySHA256(ctx, b, req.key, req.offset, req.length, req.expectedSize, req.expectedSHA, true, "", req.opTimeout, req.ioCounter, spool)
	retErr = err
	if err != nil {
		callerCanceled = ctx.Err() != nil
		return cachedFailoverReadResult{attempted: attempted}, err
	}
	retETag = strongETag
	if strongETag == "" {
		retained := false
		if spool != nil && spool.valid() && req.baseVerify != nil && req.baseVerify.canRetain() {
			// Retain/populate verified bytes when the replica omitted a strong ETag
			// so subsequent uncached blocks do not repeat the full-object download.
			retained = req.baseVerify.onVerified(spool)
			spool = nil
		}
		if !retained && req.baseVerify != nil {
			req.baseVerify.markUnretainedFullVerify(replicaPath)
		}
	}
	return cachedFailoverReadResult{data: data, etag: strongETag, attempted: attempted}, nil
}

// readRangeForCachedReader serves CachedRangeReaderAt reads by validating
// metadata (via GetRangeVerified when supported, or digest-verified passes on
// base-only candidates when allowRaw or fallback is enabled) strictly on the
// exact candidate backend that serves the range bytes. Never runs Stat on
// primary followed by GetRange on fallback.
func (f *FailoverBackend) readRangeForCachedReader(ctx context.Context, req cachedFailoverReadReq) (cachedFailoverReadResult, error) {
	return f.readRangeForCachedReaderWithSeen(ctx, req, "", false, nil)
}

func (f *FailoverBackend) readRangeForCachedReaderWithSeen(ctx context.Context, req cachedFailoverReadReq, replicaPrefix string, inFallback bool, seen map[*FailoverBackend]struct{}) (cachedFailoverReadResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if seen == nil {
		seen = make(map[*FailoverBackend]struct{})
	}
	if _, dup := seen[f]; dup {
		return cachedFailoverReadResult{servedRP: replicaPrefix}, errors.ErrUnsupported
	}
	seen[f] = struct{}{}
	defer delete(seen, f)

	primaryRP := joinReplicaPath(replicaPrefix, "p")
	fallbackRP := joinReplicaPath(replicaPrefix, "f")

	primaryReq := req
	primaryReq.opTimeout = minPositiveDuration(req.opTimeout, f.primaryTimeout)

	if primaryOnlyReads(ctx) {
		res, err := readCandidateRangeForCachedReader(ctx, f.primary, primaryReq, primaryRP, inFallback, seen)
		if err == nil && res.attempted {
			f.primaryReads.Add(1)
		}
		return res, err
	}
	runPrimaryAttempt := func(pReq cachedFailoverReadReq, isProbe bool) (cachedFailoverReadResult, error) {
		probeHandled := false
		defer func() {
			if isProbe && !probeHandled {
				f.releaseProbe(true)
			}
		}()
		res, rerr := readCandidateRangeForCachedReader(ctx, f.primary, pReq, primaryRP, inFallback, seen)
		if !res.attempted {
			f.releaseProbe(isProbe)
			probeHandled = true
			if rerr == nil {
				return res, nil
			}
			if ctx.Err() != nil {
				return cachedFailoverReadResult{servedRP: res.servedRP, verified: res.verified}, ctx.Err()
			}
			if errors.Is(rerr, ErrNotFound) {
				if f.fallbackOnNotFound && f.fallback != nil {
					return cachedFailoverReadResult{servedRP: res.servedRP}, errFailoverTryMirror
				}
				return cachedFailoverReadResult{servedRP: res.servedRP, verified: res.verified}, rerr
			}
			if errors.Is(rerr, errors.ErrUnsupported) || errors.Is(rerr, ErrRemoteSnapshotStale) {
				return cachedFailoverReadResult{servedRP: res.servedRP, verified: res.verified}, rerr
			}
			if f.fallback != nil {
				return cachedFailoverReadResult{servedRP: res.servedRP}, errFailoverTryMirror
			}
			return cachedFailoverReadResult{servedRP: res.servedRP, verified: res.verified}, rerr
		}
		if errors.Is(rerr, ErrNotFound) {
			f.releaseProbe(isProbe)
			probeHandled = true
			if f.fallbackOnNotFound && f.fallback != nil {
				return cachedFailoverReadResult{servedRP: res.servedRP, attempted: true}, errFailoverTryMirror
			}
			return cachedFailoverReadResult{servedRP: res.servedRP, verified: res.verified, attempted: true}, rerr
		}
		if errors.Is(rerr, errors.ErrUnsupported) || errors.Is(rerr, ErrRemoteSnapshotStale) {
			f.releaseProbe(isProbe)
			probeHandled = true
			return cachedFailoverReadResult{servedRP: res.servedRP, verified: res.verified, attempted: true}, rerr
		}
		useFallback, retErr := f.shouldFallback(ctx, rerr, isProbe)
		probeHandled = true
		if !useFallback {
			return res, retErr
		}
		return cachedFailoverReadResult{servedRP: res.servedRP, attempted: true}, errFailoverTryMirror
	}

	primaryAttempted := false
	primaryDeferredToMirror := false
	var primaryRepeatedVerifyErr error
	tryPrimary, isProbe := f.acquirePrimaryAttempt()
	if tryPrimary {
		res, err := runPrimaryAttempt(primaryReq, isProbe)
		primaryAttempted = res.attempted
		if !errors.Is(err, errFailoverTryMirror) {
			allowMirrorOnUnsupported := errors.Is(err, errRepeatedFullVerifyUnsupported) ||
				errors.Is(err, errPrimaryDeferredToMirror) ||
				isRangeCapabilityStaleErr(err) ||
				(errors.Is(err, errors.ErrUnsupported) && (f.fallbackOnNotFound || req.verifiedModeLatched))
			if !(allowMirrorOnUnsupported && f.fallback != nil) {
				if err == nil && res.attempted {
					f.primaryReads.Add(1)
				}
				return res, err
			}
			if errors.Is(err, errRepeatedFullVerifyUnsupported) {
				primaryRepeatedVerifyErr = err
			}
			if errors.Is(err, errPrimaryDeferredToMirror) {
				primaryDeferredToMirror = true
			}
		}
	}
	if f.fallback == nil {
		return cachedFailoverReadResult{servedRP: fallbackRP, attempted: primaryAttempted}, errors.ErrUnsupported
	}
	// Pass req unchanged so any inherited outer PrimaryTimeout still bounds a
	// nested fallback without applying f.primaryTimeout to f.fallback.
	res, err := readCandidateRangeForCachedReader(ctx, f.fallback, req, fallbackRP, true, seen)
	if res.attempted {
		f.fallbackReads.Add(1)
	}
	res.attempted = primaryAttempted || res.attempted
	if err != nil && primaryDeferredToMirror && ctx.Err() == nil {
		// Preferred verified mirror is unavailable or returned stale bytes;
		// fall back to the base-only primary's full SHA-256 digest verification
		// path (preserving replica-local ETag pin checks and
		// repeated-verification policy).
		if tryDigestPrimary, digestProbe := f.acquirePrimaryAttempt(); tryDigestPrimary {
			digestReq := primaryReq
			digestReq.allowRaw = true
			pRes, pErr := runPrimaryAttempt(digestReq, digestProbe)
			pRes.attempted = res.attempted || pRes.attempted
			if pErr == nil {
				if pRes.attempted && !pRes.servedFromCache {
					f.primaryReads.Add(1)
				}
				return pRes, nil
			}
			if ctx.Err() != nil {
				return pRes, ctx.Err()
			}
			if errors.Is(pErr, errRepeatedFullVerifyUnsupported) || isGenuineStaleErr(pErr) {
				return pRes, pErr
			}
			res.attempted = pRes.attempted
		}
	}
	if err != nil && primaryRepeatedVerifyErr != nil && (errors.Is(err, ErrNotFound) || errors.Is(err, errors.ErrUnsupported)) {
		return cachedFailoverReadResult{servedRP: res.servedRP, attempted: res.attempted}, primaryRepeatedVerifyErr
	}
	return res, err
}

func readRangeVerifiedBackend(ctx context.Context, b Backend, key string, offset, length, expectedSize int64, expectedETag string) (RangeResponse, error) {
	if rvr, ok := b.(RoutedVerifiedRangeBackend); ok {
		resp, err := rvr.GetRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
		if !errors.Is(err, errors.ErrUnsupported) {
			return resp, err
		}
	}
	if vb, ok := unroutedVerifiedRangeBackend(b); ok {
		return vb.GetRangeVerified(ctx, key, offset, length, expectedSize, expectedETag)
	}
	return RangeResponse{}, errors.ErrUnsupported
}

// Stat retrieves object metadata from primary, failing over to fallback on
// primary transient/AZ errors unless ctx requires primary-only reads (e.g.
// staging).
func (f *FailoverBackend) Stat(ctx context.Context, key string) (ObjectMeta, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if primaryOnlyReads(ctx) {
		pctx, cancel := f.primaryContext(ctx)
		defer cancel()
		meta, err := f.primary.Stat(pctx, key)
		if err == nil {
			f.primaryReads.Add(1)
		}
		return meta, err
	}
	tryPrimary, isProbe := f.acquirePrimaryAttempt()
	if tryPrimary {
		meta, useFallback, retErr := f.tryPrimaryStat(ctx, key, isProbe)
		if !useFallback {
			if retErr == nil {
				f.primaryReads.Add(1)
			}
			return meta, retErr
		}
	}
	f.fallbackReads.Add(1)
	return f.fallback.Stat(ctx, key)
}

func (f *FailoverBackend) tryPrimaryStat(ctx context.Context, key string, isProbe bool) (ObjectMeta, bool, error) {
	pctx, cancel := f.primaryContext(ctx)
	defer cancel()
	probeHandled := false
	defer func() {
		if isProbe && !probeHandled {
			f.releaseProbe(true)
		}
	}()
	meta, err := f.primary.Stat(pctx, key)
	useFallback, retErr := f.shouldFallback(ctx, err, isProbe)
	probeHandled = true
	return meta, useFallback, retErr
}
