package objstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"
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
	// primary returns ErrNotFound (without tripping the circuit). Defaults to
	// false so genuine missing keys return ErrNotFound immediately.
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
	if !ok {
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
	csb, ok := f.primary.(ConditionalStreamingPutBackend)
	if !ok {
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
	gwe, ok := f.primary.(GetWithETagBackend)
	if !ok {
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

// Get reads the full object from primary, failing over to fallback on primary
// transient/AZ errors unless ctx requires primary-only reads (e.g. staging).
func (f *FailoverBackend) Get(ctx context.Context, key string) ([]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if primaryOnlyReads(ctx) {
		pctx, cancel := f.primaryContext(ctx)
		defer cancel()
		data, err := f.primary.Get(pctx, key)
		if err == nil {
			f.primaryReads.Add(1)
		}
		return data, err
	}
	tryPrimary, isProbe := f.acquirePrimaryAttempt()
	if tryPrimary {
		data, useFallback, retErr := f.tryPrimaryGet(ctx, key, isProbe)
		if !useFallback {
			if retErr == nil {
				f.primaryReads.Add(1)
			}
			return data, retErr
		}
	}
	f.fallbackReads.Add(1)
	return f.fallback.Get(ctx, key)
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
// reads (e.g. staging). On failover, expectedSize is still strictly verified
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

var errFailoverTryMirror = errors.New("objstore: failover retry on mirror")

func readCandidateRangeForCachedReader(ctx context.Context, b Backend, key string, offset, length, expectedSize int64, expectedETag string, allowRaw, verifiedModeLatched, isFallback bool, seen map[*FailoverBackend]struct{}) ([]byte, string, bool, error) {
	if nf, meters := transparentFailoverBackendWithMeters(b); nf != nil {
		start := time.Now()
		data, etag, verified, err := nf.readRangeForCachedReaderWithSeen(ctx, key, offset, length, expectedSize, expectedETag, allowRaw, verifiedModeLatched, isFallback, seen)
		elapsed := time.Since(start)
		for _, m := range meters {
			m.RecordTransparentRangeRead(verified, uint64(len(data)), elapsed, err)
		}
		return data, etag, verified, err
	}
	verifiedETag := expectedETag
	if isFallback {
		// Mirror AZs may hold distinct ETags for the same immutable object;
		// verified mirror reads still enforce expectedSize and internal mirror
		// coherence without rejecting valid cross-AZ ETag formats.
		verifiedETag = ""
	}
	if rvr, ok := b.(RoutedVerifiedRangeBackend); ok {
		resp, err := rvr.GetRangeVerifiedRouted(ctx, key, offset, length, expectedSize, verifiedETag)
		if !errors.Is(err, errors.ErrUnsupported) {
			return resp.Data, resp.ETag, true, err
		}
	}
	if vb, ok := unroutedVerifiedRangeBackend(b); ok {
		resp, err := vb.GetRangeVerified(ctx, key, offset, length, expectedSize, verifiedETag)
		if !errors.Is(err, errors.ErrUnsupported) {
			return resp.Data, resp.ETag, true, err
		}
	}
	if !allowRaw || isFailoverThroughTransparent(b) {
		return nil, "", false, errors.ErrUnsupported
	}
	if expectedSize >= 0 || expectedETag != "" {
		meta, err := b.Stat(ctx, key)
		if err != nil {
			return nil, "", false, err
		}
		if expectedSize >= 0 && meta.Size != expectedSize {
			return nil, "", false, fmt.Errorf("%w: base-only failover size mismatch for %q (got %d, want %d)", ErrRemoteSnapshotStale, key, meta.Size, expectedSize)
		}
		if expectedETag != "" {
			metaETag := normalizeETag(meta.ETag)
			if metaETag == "" || !etagsMatch(metaETag, expectedETag) {
				return nil, "", false, fmt.Errorf("%w: base-only failover etag mismatch for %q (got %q, want %q)", ErrRemoteSnapshotStale, key, metaETag, expectedETag)
			}
		}
	}
	data, err := b.GetRange(ctx, key, offset, length)
	return data, "", false, err
}

// readRangeForCachedReader serves CachedRangeReaderAt reads by validating
// metadata (via GetRangeVerified when supported, or non-atomic Stat+GetRange
// on a base-only candidate when allowRaw is true) strictly on the exact
// candidate backend that serves the range bytes. Never runs Stat on primary
// followed by GetRange on fallback.
func (f *FailoverBackend) readRangeForCachedReader(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string, allowRaw, verifiedModeLatched bool) ([]byte, string, bool, error) {
	return f.readRangeForCachedReaderWithSeen(ctx, key, offset, length, expectedSize, expectedETag, allowRaw, verifiedModeLatched, false, nil)
}

func (f *FailoverBackend) readRangeForCachedReaderWithSeen(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string, allowRaw, verifiedModeLatched, inFallback bool, seen map[*FailoverBackend]struct{}) ([]byte, string, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if seen == nil {
		seen = make(map[*FailoverBackend]struct{})
	}
	if _, dup := seen[f]; dup {
		return nil, "", false, errors.ErrUnsupported
	}
	seen[f] = struct{}{}
	defer delete(seen, f)

	if primaryOnlyReads(ctx) {
		pctx, cancel := f.primaryContext(ctx)
		defer cancel()
		data, etag, verified, err := readCandidateRangeForCachedReader(pctx, f.primary, key, offset, length, expectedSize, expectedETag, allowRaw, verifiedModeLatched, inFallback, seen)
		if err == nil {
			f.primaryReads.Add(1)
			if inFallback {
				etag = ""
			}
		}
		return data, etag, verified, err
	}
	tryPrimary, isProbe := f.acquirePrimaryAttempt()
	if tryPrimary {
		pctx, cancel := f.primaryContext(ctx)
		probeHandled := false
		data, etag, verified, err := func() ([]byte, string, bool, error) {
			defer cancel()
			defer func() {
				if isProbe && !probeHandled {
					f.releaseProbe(true)
				}
			}()
			d, e, v, rerr := readCandidateRangeForCachedReader(pctx, f.primary, key, offset, length, expectedSize, expectedETag, allowRaw, verifiedModeLatched, inFallback, seen)
			if errors.Is(rerr, ErrNotFound) {
				f.releaseProbe(isProbe)
				probeHandled = true
				if f.fallbackOnNotFound && f.fallback != nil {
					return nil, "", false, errFailoverTryMirror
				}
				return nil, "", v, rerr
			}
			if errors.Is(rerr, errors.ErrUnsupported) || errors.Is(rerr, ErrRemoteSnapshotStale) {
				f.releaseProbe(isProbe)
				probeHandled = true
				return nil, "", v, rerr
			}
			useFallback, retErr := f.shouldFallback(ctx, rerr, isProbe)
			probeHandled = true
			if !useFallback {
				return d, e, v, retErr
			}
			return nil, "", false, errFailoverTryMirror
		}()
		if !errors.Is(err, errFailoverTryMirror) {
			if !(errors.Is(err, errors.ErrUnsupported) && (f.fallbackOnNotFound || verifiedModeLatched) && f.fallback != nil) {
				if err == nil {
					f.primaryReads.Add(1)
					if inFallback {
						etag = ""
					}
				}
				return data, etag, verified, err
			}
		}
	}
	if f.fallback == nil {
		return nil, "", false, errors.ErrUnsupported
	}
	f.fallbackReads.Add(1)
	data, _, verified, err := readCandidateRangeForCachedReader(ctx, f.fallback, key, offset, length, expectedSize, expectedETag, allowRaw, verifiedModeLatched, true, seen)
	if err != nil {
		return nil, "", verified, err
	}
	// Never return fallback's ETag so CachedRangeReaderAt does not latch a
	// fallback ETag that differs from primary.
	return data, "", verified, nil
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
