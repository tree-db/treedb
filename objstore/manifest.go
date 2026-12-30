package objstore

import (
	"archive/tar"
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"path"
	"path/filepath"
	"reflect"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tree-db/compress/zstd"
	treedb "treedb.dev"
	"treedb.dev/engine/db"
	"treedb.dev/internal/rangehttp"
	"treedb.dev/internal/snapshotmeta"
)

const (
	// SnapshotManifestSchemaVersion is the current SnapshotManifest schema version.
	SnapshotManifestSchemaVersion = 1

	// DefaultManifestFileName is the pointer manifest filename published at <prefix>/manifest.json.
	DefaultManifestFileName = "manifest.json"

	// DefaultPublishConcurrency is the default number of concurrent immutable
	// segment/column-asset uploads performed by StageIncrementalSnapshot when
	// PublishOptions.Concurrency <= 0.
	DefaultPublishConcurrency = 4

	maxPublishConcurrency = 32

	// validityMarkerFileName is written inside localIndexDir ONLY after
	// treedb.Open succeeds so a stale or corrupt archive can never wedge future opens.
	validityMarkerFileName = ".objstore_valid.json"

	defaultMaxUnpackedMetaBytes int64 = 8 << 30 // 8 GiB safety cap
)

// RemoteObjectRef describes one immutable content-addressed remote segment or
// column asset referenced by a SnapshotManifest.
type RemoteObjectRef struct {
	Path            string `json:"path"`
	ObjectKey       string `json:"object_key"`
	Bytes           int64  `json:"bytes"`
	SHA256          string `json:"sha256"`
	ETag            string `json:"etag,omitempty"`
	ModTimeUnixNano int64  `json:"mod_time_unix_nano,omitempty"`

	// localInfo captures the os.FileInfo observed when this ref was published
	// in-process so same-process incremental publishes can verify os.SameFile.
	localInfo fs.FileInfo `json:"-"`
}

func remoteObjectRefMatchesLocal(prevRef RemoteObjectRef, info fs.FileInfo) bool {
	if info == nil || prevRef.Bytes != info.Size() {
		return false
	}
	if prevRef.ModTimeUnixNano == 0 || info.ModTime().UnixNano() != prevRef.ModTimeUnixNano {
		return false
	}
	if prevRef.localInfo != nil && !os.SameFile(prevRef.localInfo, info) {
		return false
	}
	return true
}

const (
	verifyObjectChunkBytes        int64 = 1 << 20 // 1 MiB
	maxConditionalConflictRetries       = 3
)

func isKnownConcurrencySafeBackend(b Backend) bool {
	switch b.(type) {
	case *HTTPBackend, *FSBackend, *MemoryBackend:
		return true
	default:
		return false
	}
}

func publishConcurrency(opts PublishOptions, authBackend Backend) int {
	c := opts.Concurrency
	if c <= 0 {
		if isKnownConcurrencySafeBackend(authBackend) {
			return DefaultPublishConcurrency
		}
		return 1
	}
	if c > maxPublishConcurrency {
		return maxPublishConcurrency
	}
	return c
}

func readAllWithSizeHint(r io.Reader, sizeHint int64) ([]byte, error) {
	if sizeHint <= 0 || sizeHint > int64(math.MaxInt) {
		return io.ReadAll(r)
	}
	const maxReadChunk = 1 << 20
	buf := make([]byte, int(sizeHint))
	n := 0
	for n < len(buf) {
		end := n + maxReadChunk
		if end > len(buf) {
			end = len(buf)
		}
		rn, err := r.Read(buf[n:end])
		n += rn
		if err != nil {
			if err == io.EOF {
				return buf[:n], nil
			}
			return nil, err
		}
	}
	var probe [512]byte
	for {
		pn, err := r.Read(probe[:])
		if pn > 0 {
			buf = append(buf, probe[:pn]...)
		}
		if err != nil {
			if err == io.EOF {
				return buf, nil
			}
			return nil, err
		}
	}
}

func readRegularFileInRootWithCtx(ctx context.Context, srcRoot *os.Root, relSlash string) ([]byte, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	f, info, err := openSourceRegularInRootNoFollow(srcRoot, relSlash)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	var sizeHint int64
	if info != nil {
		sizeHint = info.Size()
	}
	return readAllWithSizeHint(newCtxReader(ctx, f), sizeHint)
}

func statSourceRegularInRoot(srcRoot *os.Root, relSlash string) (fs.FileInfo, error) {
	info, err := srcRoot.Lstat(filepath.FromSlash(relSlash))
	if err != nil {
		return nil, err
	}
	if info.Mode()&fs.ModeSymlink != 0 {
		return nil, fmt.Errorf("%w: %q", errSnapshotSymlink, relSlash)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("objstore: snapshot source %q is not a regular file", relSlash)
	}
	return info, nil
}

func readFileWithCtx(ctx context.Context, absPath string) ([]byte, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	f, err := os.Open(absPath)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	var sizeHint int64
	if info, statErr := f.Stat(); statErr == nil {
		sizeHint = info.Size()
	}
	return readAllWithSizeHint(newCtxReader(ctx, f), sizeHint)
}

func sleepConditionalConflictBackoff(ctx context.Context, attempt int) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	delay := time.Duration(10<<attempt) * time.Millisecond
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func putIfAbsentWithConflictRetry(ctx context.Context, cond ConditionalBackend, key string, data []byte, contentType string) (string, error) {
	var lastErr error
	for attempt := 0; attempt <= maxConditionalConflictRetries; attempt++ {
		if attempt > 0 {
			if err := sleepConditionalConflictBackoff(ctx, attempt-1); err != nil {
				return "", err
			}
		}
		etag, err := cond.PutIfAbsent(ctx, key, data, contentType)
		if err == nil || !errors.Is(err, ErrConditionalRequestConflict) {
			return etag, err
		}
		lastErr = err
	}
	return "", lastErr
}

func unwrapPrimaryForVerify(b Backend) (Backend, bool, error) {
	cur := b
	didUnwrap := false
	for depth := 0; depth < 16; depth++ {
		if cur == nil {
			return nil, false, errors.New("objstore: backend is nil")
		}
		fb, ok := cur.(*FailoverBackend)
		if !ok {
			return cur, didUnwrap, nil
		}
		if fb == nil || fb.primary == nil {
			return nil, false, errors.New("objstore: failover primary backend is nil")
		}
		cur = fb.primary
		didUnwrap = true
	}
	return nil, false, errors.New("objstore: failover wrapper nesting limit exceeded")
}

var testKnownVerifiedRangeBackend func(Backend) (VerifiedRangeBackend, bool)

func isKnownGetWithETagBackend(b Backend) (GetWithETagBackend, bool) {
	switch v := b.(type) {
	case *HTTPBackend:
		return v, true
	case *FSBackend:
		return v, true
	case *MemoryBackend:
		return v, true
	default:
		return nil, false
	}
}

// RoutedGetWithETagBackend is optionally implemented by wrapper backends whose
// ETag-aware read is explicitly known to apply the same key routing and
// coherence rules as Stat and Get. It uses a distinct method name so embedding
// built-in backends (*HTTPBackend, *FSBackend, *MemoryBackend, or
// *FailoverBackend) never accidentally promotes it to an outer key-rewriting
// wrapper.
type RoutedGetWithETagBackend interface {
	GetWithETagRouted(ctx context.Context, key string) (data []byte, etag string, err error)
}

// RoutedStreamGetWithETagBackend is optionally implemented by wrapper backends
// whose streaming read applies the same key routing and coherence rules as
// Stat and Get and returns the response ETag from the same object version
// (empty if the server omits one). It uses a distinct method name so embedding
// built-in backends never accidentally promotes it to an outer key-rewriting
// wrapper.
type RoutedStreamGetWithETagBackend interface {
	OpenGetWithETagRouted(ctx context.Context, key string) (body io.ReadCloser, etag string, err error)
}

type (
	inventoryBoundedVerifyKey struct{}
	skipRangeRetryKey         struct{}
)

func withInventoryBoundedVerify(ctx context.Context, bounded bool) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, inventoryBoundedVerifyKey{}, bounded)
}

func isInventoryBoundedVerify(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(inventoryBoundedVerifyKey{}).(bool)
	return v
}

func withSkipRangeRetry(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, skipRangeRetryKey{}, true)
}

func shouldSkipRangeRetry(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(skipRangeRetryKey{}).(bool)
	return v
}

// errRangeValidatorUnavailable marks a strict strong-ETag range verification
// failure caused solely by an unavailable validator (ErrMissingETag,
// ErrRangeIgnored, empty, or weak response ETag), as distinct from a genuine
// validator, size, or digest mismatch.
var errRangeValidatorUnavailable = errors.New("objstore: range response missing strong ETag")

// RoutedVerifiedRangeBackend is optionally implemented by wrapper backends
// whose verified range read is explicitly known to apply the same key routing
// and coherence rules as Stat and Get. It uses a distinct method name so
// embedding built-in backends never accidentally promotes it to an outer
// key-rewriting wrapper.
type RoutedVerifiedRangeBackend interface {
	GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (RangeResponse, error)
}

func verifyExistingObjectWithStrictStrongRangeSHA256(ctx context.Context, fullKey string, expectedSize int64, expectedSHA string, rangeFn func(ctx context.Context, offset, length, expectedSize int64, expectedETag string) (RangeResponse, error)) (string, error) {
	var verifiedETag string
	h := sha256.New()
	for off := int64(0); off < expectedSize; {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return "", err
			}
		}
		chunkLen := verifyObjectChunkBytes
		if rem := expectedSize - off; rem < chunkLen {
			chunkLen = rem
		}
		resp, vrErr := rangeFn(ctx, off, chunkLen, expectedSize, verifiedETag)
		if vrErr != nil {
			if errors.Is(vrErr, rangehttp.ErrMissingETag) || errors.Is(vrErr, rangehttp.ErrRangeIgnored) {
				return "", fmt.Errorf("objstore: immutable object %q range verification failed: %v: %w: %w", fullKey, vrErr, errRangeValidatorUnavailable, ErrPreconditionFailed)
			}
			if errors.Is(vrErr, ErrRemoteSnapshotStale) {
				return "", fmt.Errorf("objstore: immutable object %q range verification failed: %v: %w", fullKey, vrErr, ErrPreconditionFailed)
			}
			return "", vrErr
		}
		if resp.TotalSize != expectedSize {
			return "", fmt.Errorf("objstore: immutable object %q changed during verification (size %d != %d): %w", fullKey, resp.TotalSize, expectedSize, ErrPreconditionFailed)
		}
		respETag := normalizeETag(resp.ETag)
		if !isStrongETag(respETag) {
			return "", fmt.Errorf("objstore: immutable object %q range response missing strong ETag (got %q): %w: %w", fullKey, respETag, errRangeValidatorUnavailable, ErrPreconditionFailed)
		}
		if verifiedETag == "" {
			verifiedETag = respETag
		} else if !etagsMatch(respETag, verifiedETag) {
			return "", fmt.Errorf("objstore: immutable object %q changed during verification (etag mismatch %q != %q): %w", fullKey, respETag, verifiedETag, ErrPreconditionFailed)
		}
		if int64(len(resp.Data)) != chunkLen {
			return "", fmt.Errorf("objstore: immutable object %q short range read at offset %d (got %d, want %d): %w", fullKey, off, len(resp.Data), chunkLen, ErrPreconditionFailed)
		}
		_, _ = h.Write(resp.Data)
		off += chunkLen
	}
	if !strings.EqualFold(hex.EncodeToString(h.Sum(nil)), expectedSHA) {
		return "", fmt.Errorf("objstore: immutable object %q already exists with different content: %w", fullKey, ErrPreconditionFailed)
	}
	return verifiedETag, nil
}

// retryVerifiedRangeIfMissingStrongETag keeps full GET as the fast path. Only
// when requireETag is true for a nonempty object and the full GET verified the
// exact bytes without returning a strong ETag, it retries with bounded verified
// ranges through the same authoritative backend and key routing. Strong-ETag
// responses intentionally skip a per-object Range probe to avoid an extra
// billable GET and RTT on S3/R2/GCS; remote-mount range support is verified at
// mount time (or belongs in an explicit opt-in option if ever needed).
func retryVerifiedRangeIfMissingStrongETag(ctx context.Context, b Backend, fullKey string, expectedSize int64, expectedSHA, etag string, requireETag bool) (string, error) {
	etag = normalizeETag(etag)
	if !requireETag || expectedSize <= 0 || isStrongETag(etag) || shouldSkipRangeRetry(ctx) {
		return etag, nil
	}
	if hb, ok := b.(*HTTPBackend); ok {
		return verifyExistingObjectWithStrictStrongRangeSHA256(ctx, fullKey, expectedSize, expectedSHA, func(c context.Context, off, n, total int64, wantETag string) (RangeResponse, error) {
			return hb.GetRangeVerified(c, fullKey, off, n, total, wantETag)
		})
	}
	if rvr, ok := b.(RoutedVerifiedRangeBackend); ok {
		rETag, rErr := verifyExistingObjectWithStrictStrongRangeSHA256(ctx, fullKey, expectedSize, expectedSHA, func(c context.Context, off, n, total int64, wantETag string) (RangeResponse, error) {
			return rvr.GetRangeVerifiedRouted(c, fullKey, off, n, total, wantETag)
		})
		if !errors.Is(rErr, errors.ErrUnsupported) {
			return rETag, rErr
		}
	}
	if sv, ok := b.(SelfVerifyingRangeBackend); ok && sv.SelfVerifiesRange() {
		if vr, ok := b.(VerifiedRangeBackend); ok {
			return verifyExistingObjectWithStrictStrongRangeSHA256(ctx, fullKey, expectedSize, expectedSHA, func(c context.Context, off, n, total int64, wantETag string) (RangeResponse, error) {
				return vr.GetRangeVerified(c, fullKey, off, n, total, wantETag)
			})
		}
	}
	return etag, nil
}

func verifyObjectSHA256BoundedStream(ctx context.Context, fullKey string, rc io.ReadCloser, etag string, expectedSize int64, expectedSHA string) (string, error) {
	if rc == nil {
		return "", errors.New("objstore: streaming verification reader is nil")
	}
	defer func() {
		_ = rc.Close()
	}()
	h := sha256.New()
	n, copyErr := io.Copy(h, newCtxReader(ctx, io.LimitReader(rc, expectedSize+1)))
	if copyErr != nil {
		return "", copyErr
	}
	if n != expectedSize || !strings.EqualFold(hex.EncodeToString(h.Sum(nil)), expectedSHA) {
		return "", fmt.Errorf("objstore: immutable object %q already exists with different content: %w", fullKey, ErrPreconditionFailed)
	}
	return normalizeETag(etag), nil
}

// RoutedConditionalStreamingPutBackend is optionally implemented by wrapper
// backends whose streaming conditional create applies the same key routing as
// Stat, Get, and PutIfAbsent. It uses a distinct method name so embedding a
// built-in backend never accidentally promotes it to an outer key-rewriting
// wrapper.
type RoutedConditionalStreamingPutBackend interface {
	PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error)
}

// RoutedSinglePassVerifier is optionally implemented by wrapper backends whose
// single-pass verifier applies the same key routing and coherence rules as
// Stat and Get. It uses a distinct method name so embedding *FSBackend never
// accidentally promotes FSBackend.VerifyObjectSHA256 to an outer key-rewriting
// wrapper.
type RoutedSinglePassVerifier interface {
	VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (etag string, bytesRead int64, err error)
}

func verifyExistingStreamOrFullRead(ctx context.Context, b Backend, fullKey string, expectedSize int64, expectedSHA string, requireETag bool) (string, error) {
	ctx = withPrimaryOnlyReads(ctx)
	if fsb, ok := b.(*FSBackend); ok {
		etag, _, err := fsb.VerifyObjectSHA256(ctx, fullKey, expectedSize, expectedSHA)
		return etag, err
	}
	if mb, ok := b.(*MemoryBackend); ok && expectedSize == 0 {
		rc, readETag, streamErr := mb.OpenGetWithETag(ctx, fullKey)
		if streamErr != nil {
			return "", streamErr
		}
		return verifyObjectSHA256BoundedStream(ctx, fullKey, rc, readETag, expectedSize, expectedSHA)
	}
	if rspv, ok := b.(RoutedSinglePassVerifier); ok {
		etag, _, err := rspv.VerifyObjectSHA256Routed(ctx, fullKey, expectedSize, expectedSHA)
		if err == nil {
			return retryVerifiedRangeIfMissingStrongETag(ctx, b, fullKey, expectedSize, expectedSHA, etag, requireETag)
		}
		if !errors.Is(err, errors.ErrUnsupported) {
			return "", err
		}
	}
	if rs, ok := b.(RoutedStreamGetWithETagBackend); ok {
		rc, readETag, streamErr := rs.OpenGetWithETagRouted(ctx, fullKey)
		if streamErr == nil {
			etag, err := verifyObjectSHA256BoundedStream(ctx, fullKey, rc, readETag, expectedSize, expectedSHA)
			if err != nil {
				return "", err
			}
			return retryVerifiedRangeIfMissingStrongETag(ctx, b, fullKey, expectedSize, expectedSHA, etag, requireETag)
		}
		if !errors.Is(streamErr, errors.ErrUnsupported) {
			return "", streamErr
		}
	}
	if expectedSize > 0 {
		if vr, hasVR := isVerifiedRangeBackendForVerify(b); hasVR {
			if rETag, rErr := verifyExistingObjectWithRangeSHA256(ctx, b, vr, fullKey, expectedSize, expectedSHA, ObjectMeta{}, requireETag); !errors.Is(rErr, errors.ErrUnsupported) {
				return rETag, rErr
			}
		}
		if rETag, handled, rErr := tryRoutedVerifiedRangeFallback(ctx, b, fullKey, expectedSize, expectedSHA, ObjectMeta{}, requireETag); handled {
			return rETag, rErr
		}
	}
	return verifyExistingFullRead(ctx, b, fullKey, expectedSize, expectedSHA, requireETag)
}

func verifyExistingFullRead(ctx context.Context, b Backend, fullKey string, expectedSize int64, expectedSHA string, requireETag bool) (string, error) {
	ctx = withPrimaryOnlyReads(ctx)
	if isInventoryBoundedVerify(ctx) {
		return "", fmt.Errorf("objstore: inventory verification for %q requires a bounded streaming or verified range verifier (buffered full reads cannot bound response allocation): %w", fullKey, errors.ErrUnsupported)
	}
	_, isBuiltin := isKnownGetWithETagBackend(b)
	if rgwe, ok := b.(RoutedGetWithETagBackend); ok {
		existing, readETag, gweErr := rgwe.GetWithETagRouted(ctx, fullKey)
		if gweErr == nil {
			if int64(len(existing)) != expectedSize || !strings.EqualFold(sha256HexBytes(existing), expectedSHA) {
				return "", fmt.Errorf("objstore: immutable object %q already exists with different content: %w", fullKey, ErrPreconditionFailed)
			}
			return retryVerifiedRangeIfMissingStrongETag(ctx, b, fullKey, expectedSize, expectedSHA, readETag, requireETag)
		}
		if !errors.Is(gweErr, errors.ErrUnsupported) {
			return "", gweErr
		}
	} else if gwe, ok := isKnownGetWithETagBackend(b); ok {
		existing, readETag, gweErr := gwe.GetWithETag(ctx, fullKey)
		if gweErr == nil {
			if int64(len(existing)) != expectedSize || !strings.EqualFold(sha256HexBytes(existing), expectedSHA) {
				return "", fmt.Errorf("objstore: immutable object %q already exists with different content: %w", fullKey, ErrPreconditionFailed)
			}
			return retryVerifiedRangeIfMissingStrongETag(ctx, b, fullKey, expectedSize, expectedSHA, readETag, requireETag)
		}
		if !errors.Is(gweErr, errors.ErrUnsupported) {
			return "", gweErr
		}
	}
	if requireETag && !isBuiltin {
		if _, hasVR := b.(VerifiedRangeBackend); hasVR {
			return "", fmt.Errorf("objstore: verified staging for %q on a VerifiedRangeBackend wrapper requires RoutedGetWithETagBackend or RoutedStreamGetWithETagBackend to preserve the object version ETag: %w", fullKey, errors.ErrUnsupported)
		}
	}
	existing, getErr := b.Get(ctx, fullKey)
	if getErr != nil {
		return "", getErr
	}
	if int64(len(existing)) != expectedSize || !strings.EqualFold(sha256HexBytes(existing), expectedSHA) {
		return "", fmt.Errorf("objstore: immutable object %q already exists with different content: %w", fullKey, ErrPreconditionFailed)
	}
	return "", nil
}

// SelfVerifyingRangeBackend is optionally implemented by wrapper backends that
// supply their own GetRangeVerified verification independently of any embedded
// *FailoverBackend or wrapped inner backend.
type SelfVerifyingRangeBackend interface {
	SelfVerifiesRange() bool
}

func embeddedFailoverBackend(b Backend) *FailoverBackend {
	return embeddedFailoverBackendSeen(b, nil)
}

func embeddedFailoverBackendSeen(b Backend, seenPtrs map[uintptr]struct{}) *FailoverBackend {
	if b == nil {
		return nil
	}
	v := reflect.ValueOf(b)
	for v.Kind() == reflect.Pointer || v.Kind() == reflect.Interface {
		if v.IsNil() {
			return nil
		}
		if v.Kind() == reflect.Pointer {
			ptr := v.Pointer()
			if seenPtrs == nil {
				seenPtrs = make(map[uintptr]struct{})
			}
			if _, dup := seenPtrs[ptr]; dup {
				return nil
			}
			seenPtrs[ptr] = struct{}{}
		}
		v = v.Elem()
	}
	if v.Kind() != reflect.Struct {
		return nil
	}
	t := v.Type()
	fbType := reflect.TypeOf((*FailoverBackend)(nil))
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		if !f.Anonymous {
			continue
		}
		fv := v.Field(i)
		if !fv.CanInterface() {
			continue
		}
		if f.Type == fbType && !fv.IsNil() {
			if fb, ok := fv.Interface().(*FailoverBackend); ok {
				return fb
			}
		}
		if f.Type.Kind() == reflect.Interface && !fv.IsNil() {
			elem := fv.Elem()
			if elem.IsValid() && elem.Type() == fbType && !elem.IsNil() {
				if fb, ok := elem.Interface().(*FailoverBackend); ok {
					return fb
				}
			}
			if inner, ok := fv.Interface().(Backend); ok {
				if fb := embeddedFailoverBackendSeen(inner, seenPtrs); fb != nil {
					return fb
				}
			}
		}
		if f.Type.Kind() == reflect.Struct || (f.Type.Kind() == reflect.Pointer && !fv.IsNil()) {
			if inner, ok := fv.Interface().(Backend); ok {
				if fb := embeddedFailoverBackendSeen(inner, seenPtrs); fb != nil {
					return fb
				}
			}
		}
	}
	return nil
}

func isValueComparable(v reflect.Value) bool {
	if !v.IsValid() {
		return false
	}
	switch v.Kind() {
	case reflect.Bool, reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr,
		reflect.Float32, reflect.Float64, reflect.Complex64, reflect.Complex128,
		reflect.String, reflect.Pointer, reflect.Chan, reflect.UnsafePointer:
		return true
	case reflect.Interface:
		if v.IsNil() {
			return true
		}
		return isValueComparable(v.Elem())
	case reflect.Array:
		for i := 0; i < v.Len(); i++ {
			if !isValueComparable(v.Index(i)) {
				return false
			}
		}
		return true
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			if !isValueComparable(v.Field(i)) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func primarySupportsVerifiedRangeThroughTransparent(b Backend) bool {
	return primarySupportsVerifiedRangeWithSeen(b, nil, nil, 0)
}

func hasPrimarySupportsVerifiedRangeThroughTransparent(b Backend) bool {
	cur := b
	for depth := 0; depth < maxBackendUnwrapDepth; depth++ {
		if cur == nil {
			return false
		}
		if _, ok := cur.(interface{ PrimarySupportsVerifiedRange() bool }); ok {
			return true
		}
		uw, ok := cur.(transparentBackendUnwrapper)
		if !ok {
			return false
		}
		cur = uw.UnwrapTransparentBackend()
	}
	if cur == nil {
		return false
	}
	_, ok := cur.(interface{ PrimarySupportsVerifiedRange() bool })
	return ok
}

// leafSupportsRoutingSafeVerifiedRange reports whether b itself exposes a
// routing-safe verified-range capability (via SelfVerifyingRangeBackend,
// RoutedVerifiedRangeBackend, or a non-promoted VerifiedRangeBackend).
func leafSupportsRoutingSafeVerifiedRange(b Backend) bool {
	if b == nil {
		return false
	}
	if sv, ok := b.(SelfVerifyingRangeBackend); ok && sv.SelfVerifiesRange() {
		_, hasVR := b.(VerifiedRangeBackend)
		return hasVR
	}
	if _, hasRVR := b.(RoutedVerifiedRangeBackend); hasRVR {
		return true
	}
	vr, ok := unroutedVerifiedRangeBackend(b)
	return ok && vr != nil
}

func primarySupportsVerifiedRangeWithSeen(cur Backend, seenFailover map[*FailoverBackend]struct{}, seenWrappers map[any]struct{}, transparentDepth int) bool {
	if cur == nil {
		return false
	}
	// 1. Concrete *FailoverBackend: cycle-check and recurse on primary.
	if fb, ok := cur.(*FailoverBackend); ok {
		if fb == nil || fb.primary == nil {
			return false
		}
		if seenFailover == nil {
			seenFailover = make(map[*FailoverBackend]struct{})
		}
		if _, dup := seenFailover[fb]; dup {
			return false
		}
		seenFailover[fb] = struct{}{}
		return primarySupportsVerifiedRangeWithSeen(fb.primary, seenFailover, seenWrappers, 0)
	}
	// 2. Explicit opt-in self-verifying wrapper: honor before consulting any
	// promoted PrimarySupportsVerifiedRange or unwrapping.
	if sv, ok := cur.(SelfVerifyingRangeBackend); ok && sv.SelfVerifiesRange() {
		_, hasVR := cur.(VerifiedRangeBackend)
		return hasVR
	}
	// 3. Transparent wrapper.
	if uw, ok := cur.(transparentBackendUnwrapper); ok {
		if transparentDepth >= maxBackendUnwrapDepth {
			return false
		}
		if fwd, ok := cur.(interface{ ForwardsVerifiedRange() bool }); ok && fwd.ForwardsVerifiedRange() {
			next := uw.UnwrapTransparentBackend()
			if next == nil {
				return false
			}
			return primarySupportsVerifiedRangeWithSeen(next, seenFailover, seenWrappers, transparentDepth+1)
		}
		// Do not blindly treat a promoted FailoverBackend.GetRangeVerified as
		// self-verifying on a transparent wrapper that embeds *FailoverBackend.
		if fb := embeddedFailoverBackend(cur); fb != nil {
			return primarySupportsVerifiedRangeWithSeen(fb, seenFailover, seenWrappers, 0)
		}
		return leafSupportsRoutingSafeVerifiedRange(cur)
	}
	// 4. Opaque wrapper exposing PrimarySupportsVerifiedRange().
	if pvr, ok := cur.(interface{ PrimarySupportsVerifiedRange() bool }); ok {
		if _, hasRVR := cur.(RoutedVerifiedRangeBackend); hasRVR {
			return true
		}
		if fb := embeddedFailoverBackend(cur); fb != nil {
			return primarySupportsVerifiedRangeWithSeen(fb, seenFailover, seenWrappers, 0)
		}
		if rv := reflect.ValueOf(cur); rv.IsValid() && isValueComparable(rv) {
			if seenWrappers == nil {
				seenWrappers = make(map[any]struct{})
			}
			if _, dup := seenWrappers[cur]; dup {
				return false
			}
			seenWrappers[cur] = struct{}{}
		}
		return pvr.PrimarySupportsVerifiedRange()
	}
	// 5. Leaf backend: only accept routing-safe verified-range implementations
	// (never promoted VerifiedRangeBackend methods on opaque embedded wrappers).
	return leafSupportsRoutingSafeVerifiedRange(cur)
}

// unroutedVerifiedRangeBackend returns b as a VerifiedRangeBackend when
// calling b.GetRangeVerified directly is safe: either b explicitly opts in via
// SelfVerifyingRangeBackend or b does not inherit VerifiedRangeBackend through
// an opaque embedded struct.
func unroutedVerifiedRangeBackend(b Backend) (VerifiedRangeBackend, bool) {
	return unroutedVerifiedRangeBackendWithDepth(b, 0)
}

func unroutedVerifiedRangeBackendWithDepth(b Backend, depth int) (VerifiedRangeBackend, bool) {
	if b == nil {
		return nil, false
	}
	if sv, ok := b.(SelfVerifyingRangeBackend); ok && sv.SelfVerifiesRange() {
		vr, hasVR := b.(VerifiedRangeBackend)
		return vr, hasVR
	}
	if uw, ok := b.(transparentBackendUnwrapper); ok {
		if depth >= maxBackendUnwrapDepth {
			return nil, false
		}
		if fwd, ok := b.(interface{ ForwardsVerifiedRange() bool }); ok && fwd.ForwardsVerifiedRange() {
			vr, hasVR := b.(VerifiedRangeBackend)
			if !hasVR {
				return nil, false
			}
			if _, innerOK := unroutedVerifiedRangeBackendWithDepth(uw.UnwrapTransparentBackend(), depth+1); innerOK {
				return vr, true
			}
			return nil, false
		}
	}
	if canUseUnroutedOptionalMethod(b, verifiedRangeBackendType) {
		vr, hasVR := b.(VerifiedRangeBackend)
		return vr, hasVR
	}
	return nil, false
}

func isKnownVerifiedRangeBackend(b Backend) (VerifiedRangeBackend, bool) {
	if testKnownVerifiedRangeBackend != nil {
		if vr, ok := testKnownVerifiedRangeBackend(b); ok {
			return vr, true
		}
	}
	switch v := b.(type) {
	case *FSBackend:
		return v, true
	case *MemoryBackend:
		return v, true
	default:
		return nil, false
	}
}

// verifyExistingObjectWithRangeSHA256 verifies expectedSize bytes and SHA-256
// using bounded 1 MiB VerifiedRangeBackend.GetRangeVerified chunks. If any
// range response omits its ETag (including rangehttp.ErrMissingETag when HEAD
// returned one) or reports HTTP 200 (ignored Range), partial verification is
// discarded and the object is verified with verifyExistingFullRead instead.
// Genuine validator mismatches are rejected with ErrPreconditionFailed.
func isVerifiedRangeBackendForVerify(b Backend) (VerifiedRangeBackend, bool) {
	if vr, ok := isKnownVerifiedRangeBackend(b); ok {
		return vr, true
	}
	return unroutedVerifiedRangeBackend(b)
}

func verifyExistingObjectWithRangeSHA256(ctx context.Context, b Backend, vr VerifiedRangeBackend, fullKey string, expectedSize int64, expectedSHA string, meta ObjectMeta, requireETag bool) (string, error) {
	var verifiedETag string
	anyNonStrongETag := false
	if isStrongETag(meta.ETag) {
		verifiedETag = normalizeETag(meta.ETag)
	}
	h := sha256.New()
	singleChunk := expectedSize <= verifyObjectChunkBytes
	for off := int64(0); off < expectedSize; {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return "", err
			}
		}
		chunkLen := verifyObjectChunkBytes
		if rem := expectedSize - off; rem < chunkLen {
			chunkLen = rem
		}
		resp, vrErr := vr.GetRangeVerified(ctx, fullKey, off, chunkLen, expectedSize, verifiedETag)
		if !requireETag && singleChunk && verifiedETag != "" && errors.Is(vrErr, rangehttp.ErrMissingETag) {
			// Single-chunk digest-only verification: retry once without a
			// validator so a coherent single-response untagged 206 still
			// verifies exact size and SHA-256. Multi-chunk reads must not
			// stitch untagged chunks across versions.
			verifiedETag = ""
			anyNonStrongETag = true
			resp, vrErr = vr.GetRangeVerified(ctx, fullKey, off, chunkLen, expectedSize, "")
		}
		if vrErr != nil {
			if errors.Is(vrErr, rangehttp.ErrMissingETag) {
				if !requireETag && !singleChunk {
					if etag, fErr := verifyExistingFullRead(withSkipRangeRetry(ctx), b, fullKey, expectedSize, expectedSHA, false); !errors.Is(fErr, errors.ErrUnsupported) {
						return etag, fErr
					}
					return "", fmt.Errorf("objstore: immutable object %q multi-chunk verification missing strong ETag: %w: %w", fullKey, errRangeValidatorUnavailable, ErrPreconditionFailed)
				}
				return verifyExistingFullRead(withSkipRangeRetry(ctx), b, fullKey, expectedSize, expectedSHA, requireETag)
			}
			if !requireETag && (errors.Is(vrErr, errors.ErrUnsupported) || errors.Is(vrErr, rangehttp.ErrContentEncoding)) {
				return verifyExistingFullRead(withSkipRangeRetry(ctx), b, fullKey, expectedSize, expectedSHA, false)
			}
			if errors.Is(vrErr, ErrRemoteSnapshotStale) {
				if errors.Is(vrErr, rangehttp.ErrRangeIgnored) {
					return verifyExistingFullRead(withSkipRangeRetry(ctx), b, fullKey, expectedSize, expectedSHA, requireETag)
				}
				return "", fmt.Errorf("objstore: immutable object %q changed during verification: %w", fullKey, ErrPreconditionFailed)
			}
			return "", vrErr
		}
		if resp.TotalSize != expectedSize {
			return "", fmt.Errorf("objstore: immutable object %q changed during verification (size %d != %d): %w", fullKey, resp.TotalSize, expectedSize, ErrPreconditionFailed)
		}
		respETag := normalizeETag(resp.ETag)
		if !isStrongETag(respETag) {
			if requireETag || !singleChunk {
				if !requireETag {
					if etag, fErr := verifyExistingFullRead(withSkipRangeRetry(ctx), b, fullKey, expectedSize, expectedSHA, false); !errors.Is(fErr, errors.ErrUnsupported) {
						return etag, fErr
					}
					return "", fmt.Errorf("objstore: immutable object %q multi-chunk verification missing strong ETag: %w: %w", fullKey, errRangeValidatorUnavailable, ErrPreconditionFailed)
				}
				return verifyExistingFullRead(withSkipRangeRetry(ctx), b, fullKey, expectedSize, expectedSHA, true)
			}
			// Single-chunk digest-only metadata verification (requireETag == false):
			// one coherent response supplied all bytes, so hash without requiring
			// a strong ETag while keeping total-size and final SHA-256 checks.
			anyNonStrongETag = true
		} else if !anyNonStrongETag {
			if verifiedETag == "" {
				verifiedETag = respETag
			} else if !etagsMatch(respETag, verifiedETag) {
				return "", fmt.Errorf("objstore: immutable object %q changed during verification (etag mismatch): %w", fullKey, ErrPreconditionFailed)
			}
		}
		if int64(len(resp.Data)) != chunkLen {
			return "", fmt.Errorf("objstore: immutable object %q short range read at offset %d (got %d, want %d): %w", fullKey, off, len(resp.Data), chunkLen, ErrPreconditionFailed)
		}
		_, _ = h.Write(resp.Data)
		off += chunkLen
	}
	if !strings.EqualFold(hex.EncodeToString(h.Sum(nil)), expectedSHA) {
		return "", fmt.Errorf("objstore: immutable object %q already exists with different content: %w", fullKey, ErrPreconditionFailed)
	}
	if anyNonStrongETag {
		return "", nil
	}
	return verifiedETag, nil
}

// verifyExistingObjectSHA256 verifies that the existing object at fullKey has
// exact byte length expectedSize and SHA-256 digest expectedSHA, using Stat
// first to reject known size mismatches before downloading bytes (treating
// negative sizes as unknown, such as HTTP HEAD responses without
// Content-Length). Concrete *FailoverBackend wrappers are unwrapped so
// verification never reads from a fallback mirror.
//
//   - On *HTTPBackend (or wrappers implementing RoutedStreamGetWithETagBackend),
//     uses a single bounded streaming GET (accepting HTTP 200 without requiring
//     HTTP 206 Range support) and binds the GET response ETag.
//   - On concrete *FSBackend and *MemoryBackend for expectedSize > 0, uses
//     bounded 1 MiB GetRangeVerified chunks (never blindly invoking promoted
//     GetRangeVerified methods on custom wrappers that may rewrite keys).
//     If a range response omits its ETag or ignores Range with HTTP 200,
//     falls back to a single full read and binds only that read's ETag.
//   - On unknown/custom wrappers (or when Stat fails on conflict verification,
//     or for expectedSize == 0), performs a single complete read via
//     RoutedGetWithETagBackend (when implemented) or GetWithETag on built-in
//     backends (falling back to Get returning "" only when the wrapper does not
//     implement VerifiedRangeBackend; VerifiedRangeBackend wrappers must opt
//     into RoutedGetWithETagBackend or RoutedStreamGetWithETagBackend so an
//     empty ETag cannot allow a subsequent range read to latch a replacement).
//     Full-read fallback is intentionally retained for non-streaming custom
//     Backend wrappers on non-inventory / metadata paths to preserve
//     objstore.Backend compatibility; built-in backends (*HTTPBackend,
//     *FSBackend, *MemoryBackend) and meter.WrapBackend always verify via
//     bounded streaming or single-pass reads (<= expectedSize+1 bytes).
func verifyExistingObjectSHA256(ctx context.Context, b Backend, fullKey string, expectedSize int64, expectedSHA string, meta ObjectMeta, hasMeta bool) (string, error) {
	return verifyExistingObjectSHA256Mode(ctx, b, fullKey, expectedSize, expectedSHA, meta, hasMeta, true)
}

type routedRangeAdapter struct {
	rvr RoutedVerifiedRangeBackend
}

func (a routedRangeAdapter) Put(context.Context, string, []byte, string) error {
	return errors.ErrUnsupported
}
func (a routedRangeAdapter) Get(context.Context, string) ([]byte, error) {
	return nil, errors.ErrUnsupported
}
func (a routedRangeAdapter) GetRange(context.Context, string, int64, int64) ([]byte, error) {
	return nil, errors.ErrUnsupported
}
func (a routedRangeAdapter) Stat(context.Context, string) (ObjectMeta, error) {
	return ObjectMeta{}, errors.ErrUnsupported
}
func (a routedRangeAdapter) GetRangeVerified(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (RangeResponse, error) {
	return a.rvr.GetRangeVerifiedRouted(ctx, key, offset, length, expectedSize, expectedETag)
}

func tryRoutedVerifiedRangeFallback(ctx context.Context, b Backend, fullKey string, expectedSize int64, expectedSHA string, meta ObjectMeta, requireETag bool) (string, bool, error) {
	if expectedSize <= 0 {
		return "", false, nil
	}
	rvr, ok := b.(RoutedVerifiedRangeBackend)
	if !ok {
		return "", false, nil
	}
	var (
		etag string
		err  error
	)
	if requireETag {
		etag, err = verifyExistingObjectWithStrictStrongRangeSHA256(ctx, fullKey, expectedSize, expectedSHA, func(c context.Context, off, n, total int64, wantETag string) (RangeResponse, error) {
			return rvr.GetRangeVerifiedRouted(c, fullKey, off, n, total, wantETag)
		})
	} else {
		etag, err = verifyExistingObjectWithRangeSHA256(ctx, b, routedRangeAdapter{rvr: rvr}, fullKey, expectedSize, expectedSHA, meta, false)
	}
	if errors.Is(err, errors.ErrUnsupported) {
		return "", false, nil
	}
	if requireETag && errors.Is(err, errRangeValidatorUnavailable) {
		if _, hasRGWE := b.(RoutedGetWithETagBackend); hasRGWE {
			fullETag, fullErr := verifyExistingFullRead(withSkipRangeRetry(ctx), b, fullKey, expectedSize, expectedSHA, requireETag)
			if fullErr == nil && isStrongETag(normalizeETag(fullETag)) {
				return fullETag, true, nil
			}
			if fullErr != nil && !errors.Is(fullErr, errors.ErrUnsupported) {
				return "", true, fullErr
			}
		}
	}
	return etag, true, err
}

func verifyExistingObjectSHA256Mode(ctx context.Context, b Backend, fullKey string, expectedSize int64, expectedSHA string, meta ObjectMeta, hasMeta, requireETag bool) (string, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return "", err
		}
	}
	ctx = withPrimaryOnlyReads(ctx)
	ctx = withRawNonIdentityEncoding(ctx, !requireETag)
	primary, didUnwrap, err := unwrapPrimaryForVerify(b)
	if err != nil {
		return "", err
	}
	if didUnwrap {
		// Never trust Stat metadata that may have come from a failover mirror.
		hasMeta = false
		meta = ObjectMeta{}
		b = primary
	}
	if hasMeta && meta.Size >= 0 && meta.Size != expectedSize {
		return "", fmt.Errorf("objstore: immutable object %q size mismatch (got %d, want %d): %w", fullKey, meta.Size, expectedSize, ErrPreconditionFailed)
	}
	if hb, ok := b.(*HTTPBackend); ok {
		etag, err := hb.verifyObjectSHA256BoundedGet(ctx, fullKey, expectedSize, expectedSHA)
		if err != nil {
			return "", err
		}
		return retryVerifiedRangeIfMissingStrongETag(ctx, b, fullKey, expectedSize, expectedSHA, etag, requireETag)
	}
	if fsb, ok := b.(*FSBackend); ok {
		etag, _, err := fsb.VerifyObjectSHA256(ctx, fullKey, expectedSize, expectedSHA)
		return etag, err
	}
	if rspv, ok := b.(RoutedSinglePassVerifier); ok {
		etag, _, spvErr := rspv.VerifyObjectSHA256Routed(ctx, fullKey, expectedSize, expectedSHA)
		if spvErr == nil {
			return retryVerifiedRangeIfMissingStrongETag(ctx, b, fullKey, expectedSize, expectedSHA, etag, requireETag)
		}
		if !errors.Is(spvErr, errors.ErrUnsupported) {
			return "", spvErr
		}
	}
	if rs, ok := b.(RoutedStreamGetWithETagBackend); ok {
		rc, readETag, streamErr := rs.OpenGetWithETagRouted(ctx, fullKey)
		if streamErr == nil {
			etag, err := verifyObjectSHA256BoundedStream(ctx, fullKey, rc, readETag, expectedSize, expectedSHA)
			if err != nil {
				return "", err
			}
			return retryVerifiedRangeIfMissingStrongETag(ctx, b, fullKey, expectedSize, expectedSHA, etag, requireETag)
		}
		if !errors.Is(streamErr, errors.ErrUnsupported) {
			return "", streamErr
		}
	}
	if !hasMeta {
		meta, err = b.Stat(ctx, fullKey)
		if err != nil {
			if ctx != nil && ctx.Err() != nil {
				return "", ctx.Err()
			}
			// After a conditional create conflict, fall through to a streaming
			// or full read even if Stat returns ErrNotFound (e.g. HEAD returns
			// 404 while GET serves the object). If GET also returns ErrNotFound,
			// propagate it. When a self-verifying or built-in range backend
			// lacks a routed full read, fall back to verified ranges.
			etag, streamErr := verifyExistingStreamOrFullRead(ctx, b, fullKey, expectedSize, expectedSHA, requireETag)
			if errors.Is(streamErr, errors.ErrUnsupported) && expectedSize > 0 {
				if vr, hasVR := isVerifiedRangeBackendForVerify(b); hasVR {
					return verifyExistingObjectWithRangeSHA256(ctx, b, vr, fullKey, expectedSize, expectedSHA, ObjectMeta{}, requireETag)
				}
				if rETag, handled, rErr := tryRoutedVerifiedRangeFallback(ctx, b, fullKey, expectedSize, expectedSHA, ObjectMeta{}, requireETag); handled {
					return rETag, rErr
				}
			}
			return etag, streamErr
		}
		if meta.Size >= 0 && meta.Size != expectedSize {
			return "", fmt.Errorf("objstore: immutable object %q size mismatch (got %d, want %d): %w", fullKey, meta.Size, expectedSize, ErrPreconditionFailed)
		}
	}

	vr, hasVR := isVerifiedRangeBackendForVerify(b)
	if expectedSize > 0 && hasVR {
		if rETag, rErr := verifyExistingObjectWithRangeSHA256(ctx, b, vr, fullKey, expectedSize, expectedSHA, meta, requireETag); !errors.Is(rErr, errors.ErrUnsupported) {
			return rETag, rErr
		}
	}
	if mb, ok := b.(*MemoryBackend); ok && expectedSize == 0 {
		rc, readETag, streamErr := mb.OpenGetWithETag(ctx, fullKey)
		if streamErr != nil {
			return "", streamErr
		}
		return verifyObjectSHA256BoundedStream(ctx, fullKey, rc, readETag, expectedSize, expectedSHA)
	}
	if rETag, handled, rErr := tryRoutedVerifiedRangeFallback(ctx, b, fullKey, expectedSize, expectedSHA, meta, requireETag); handled {
		return rETag, rErr
	}
	return verifyExistingFullRead(ctx, b, fullKey, expectedSize, expectedSHA, requireETag)
}

func isStrongETag(etag string) bool {
	trimmed := normalizeETag(etag)
	return trimmed != "" && trimmed != "*" && !isWeakETag(trimmed)
}

// verifyExistingRemoteObjectSHA256 verifies a range-backed object reference
// (segment or column asset) via verifyExistingObjectSHA256Mode. When
// requireETag is true (the original un-unwrapped serving backend implements
// VerifiedRangeBackend), a strong nonempty ETag from the verifying read is
// required, preventing an unpinned or weak RemoteObjectRef from letting a
// later range reader accept a same-size replacement. Metadata archive
// verification calls verifyExistingObjectSHA256Mode directly with
// requireETag=false.
func verifyExistingRemoteObjectSHA256(ctx context.Context, b Backend, fullKey string, expectedSize int64, expectedSHA string, meta ObjectMeta, hasMeta, requireETag bool) (string, error) {
	verifiedETag, err := verifyExistingObjectSHA256Mode(ctx, b, fullKey, expectedSize, expectedSHA, meta, hasMeta, requireETag)
	if err != nil {
		return "", err
	}
	verifiedETag = normalizeETag(verifiedETag)
	if requireETag && !isStrongETag(verifiedETag) {
		return "", fmt.Errorf("objstore: verified staging for range-backed object %q requires a strong nonempty ETag from the verifying read (got %q): %w", fullKey, verifiedETag, ErrPreconditionFailed)
	}
	return verifiedETag, nil
}

// hashLocalFileOnly streams absPath directly into a SHA-256 hasher without
// creating any temporary file (checking ctx cancellation between chunks). It
// checks pre/post stat consistency against initialInfo, retrying once on
// concurrent modification.
func hashLocalFileOnly(ctx context.Context, absPath string, initialInfo fs.FileInfo) (size int64, sha string, info fs.FileInfo, stableRef bool, err error) {
	opened, size, sha, info, stableRef, err := hashLocalFileOnlyKeepOpen(ctx, absPath, initialInfo)
	if opened != nil {
		_ = opened.Close()
	}
	return size, sha, info, stableRef, err
}

func hashLocalFileInRootKeepOpen(ctx context.Context, srcRoot *os.Root, relSlash string, initialInfo fs.FileInfo) (srcFile *os.File, size int64, sha string, info fs.FileInfo, stableRef bool, err error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, 0, "", nil, false, err
		}
	}
	info = initialInfo
	for readAttempt := 0; readAttempt < 2; readAttempt++ {
		if readAttempt > 0 {
			info, err = statSourceRegularInRoot(srcRoot, relSlash)
			if err != nil {
				return nil, 0, "", nil, false, err
			}
		}
		opened, openInfo, openErr := openSourceRegularInRootNoFollow(srcRoot, relSlash)
		if openErr != nil {
			return nil, 0, "", nil, false, openErr
		}
		h := sha256.New()
		n, copyErr := io.Copy(h, newCtxReader(ctx, opened))
		fdPostInfo, fdStatErr := opened.Stat()
		if copyErr != nil {
			_ = opened.Close()
			return nil, 0, "", nil, false, copyErr
		}
		postInfo, statPostErr := statSourceRegularInRoot(srcRoot, relSlash)
		isStable := statPostErr == nil &&
			fdStatErr == nil &&
			n == info.Size() &&
			openInfo.Size() == info.Size() &&
			fdPostInfo.Size() == info.Size() &&
			postInfo.Size() == info.Size() &&
			postInfo.ModTime().Equal(info.ModTime()) &&
			fdPostInfo.ModTime().Equal(info.ModTime()) &&
			os.SameFile(info, openInfo) &&
			os.SameFile(info, postInfo) &&
			os.SameFile(info, fdPostInfo)
		if isStable || readAttempt == 1 {
			return opened, n, hex.EncodeToString(h.Sum(nil)), info, isStable, nil
		}
		_ = opened.Close()
	}
	return nil, 0, "", nil, false, errors.New("objstore: unreachable streaming hash retry")
}

func hashLocalFileOnlyKeepOpen(ctx context.Context, absPath string, initialInfo fs.FileInfo) (srcFile *os.File, size int64, sha string, info fs.FileInfo, stableRef bool, err error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, 0, "", nil, false, err
		}
	}
	info = initialInfo
	for readAttempt := 0; readAttempt < 2; readAttempt++ {
		if readAttempt > 0 {
			info, err = os.Stat(absPath)
			if err != nil {
				return nil, 0, "", nil, false, err
			}
		}
		opened, openErr := os.Open(absPath)
		if openErr != nil {
			return nil, 0, "", nil, false, openErr
		}
		openInfo, openStatErr := opened.Stat()
		h := sha256.New()
		n, copyErr := io.Copy(h, newCtxReader(ctx, opened))
		fdPostInfo, fdStatErr := opened.Stat()
		if copyErr != nil {
			_ = opened.Close()
			return nil, 0, "", nil, false, copyErr
		}
		postInfo, statPostErr := os.Stat(absPath)
		isStable := openStatErr == nil &&
			statPostErr == nil &&
			fdStatErr == nil &&
			n == info.Size() &&
			openInfo.Size() == info.Size() &&
			fdPostInfo.Size() == info.Size() &&
			postInfo.Size() == info.Size() &&
			postInfo.ModTime().Equal(info.ModTime()) &&
			fdPostInfo.ModTime().Equal(info.ModTime()) &&
			os.SameFile(info, openInfo) &&
			os.SameFile(info, postInfo) &&
			os.SameFile(info, fdPostInfo)
		if isStable || readAttempt == 1 {
			return opened, n, hex.EncodeToString(h.Sum(nil)), info, isStable, nil
		}
		_ = opened.Close()
	}
	return nil, 0, "", nil, false, errors.New("objstore: unreachable streaming hash retry")
}

func copyAndHashToTemp(ctx context.Context, r io.Reader, tempDir string) (tmp *os.File, cleanup func(), size int64, sha string, err error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, nil, 0, "", err
		}
	}
	tmp, err = os.CreateTemp(tempDir, ".objstore-stage-*.tmp")
	if err != nil {
		return nil, nil, 0, "", err
	}
	tmpPath := tmp.Name()
	discardTmp := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
	}
	h := sha256.New()
	n, copyErr := io.Copy(io.MultiWriter(tmp, h), newCtxReader(ctx, r))
	if copyErr != nil {
		discardTmp()
		return nil, nil, 0, "", copyErr
	}
	var once sync.Once
	clean := func() {
		once.Do(discardTmp)
	}
	return tmp, clean, n, hex.EncodeToString(h.Sum(nil)), nil
}

// spoolImmutableCopy copies up to expectedSize bytes from absPath into an
// immutable temporary file under tempDir (or os.TempDir() when empty) while
// recomputing its SHA-256 digest (checking ctx cancellation between chunks).
// It verifies the spooled prefix matches expectedSize and expectedSHA so
// concurrent in-place mutations between the dedup hash pass and upload can
// never commit mismatched bytes under the content-addressed key; if absPath
// grew past expectedSize (append), staging still succeeds with stableRef=false
// so the ref cannot be reused as a whole-file match. Callers must invoke
// cleanup to close and remove the temp file.
func spoolImmutableCopy(ctx context.Context, absPath string, expectedSize int64, expectedSHA string, initialInfo fs.FileInfo, tempDir string) (f *os.File, cleanup func(), info fs.FileInfo, stableRef bool, err error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, nil, nil, false, err
		}
	}
	opened, openErr := os.Open(absPath)
	if openErr != nil {
		return nil, nil, nil, false, openErr
	}
	defer func() { _ = opened.Close() }()
	return spoolImmutableCopyFromFile(ctx, opened, absPath, expectedSize, expectedSHA, initialInfo, tempDir)
}

func spoolImmutableCopyFromFileInRoot(ctx context.Context, opened *os.File, srcRoot *os.Root, relSlash string, expectedSize int64, expectedSHA string, initialInfo fs.FileInfo, tempDir string) (f *os.File, cleanup func(), info fs.FileInfo, stableRef bool, err error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, nil, nil, false, err
		}
	}
	info = initialInfo
	if _, seekErr := opened.Seek(0, io.SeekStart); seekErr != nil {
		return nil, nil, nil, false, seekErr
	}
	openInfo, openStatErr := opened.Stat()
	tmp, clean, n, gotSHA, copyErr := copyAndHashToTemp(ctx, io.LimitReader(opened, expectedSize), tempDir)
	fdPostInfo, fdStatErr := opened.Stat()
	if copyErr != nil {
		return nil, nil, nil, false, copyErr
	}
	if n != expectedSize || !strings.EqualFold(gotSHA, expectedSHA) {
		clean()
		return nil, nil, nil, false, fmt.Errorf("objstore: local file %q changed before upload (size %d->%d, sha256 mismatch): %w", relSlash, expectedSize, n, ErrPreconditionFailed)
	}
	postInfo, statPostErr := statSourceRegularInRoot(srcRoot, relSlash)
	isStable := openStatErr == nil &&
		statPostErr == nil &&
		fdStatErr == nil &&
		n == info.Size() &&
		openInfo.Size() == info.Size() &&
		fdPostInfo.Size() == info.Size() &&
		postInfo.Size() == info.Size() &&
		postInfo.ModTime().Equal(info.ModTime()) &&
		fdPostInfo.ModTime().Equal(info.ModTime()) &&
		os.SameFile(info, openInfo) &&
		os.SameFile(info, postInfo) &&
		os.SameFile(info, fdPostInfo)
	if _, seekErr := tmp.Seek(0, io.SeekStart); seekErr != nil {
		clean()
		return nil, nil, nil, false, seekErr
	}
	return tmp, clean, info, isStable, nil
}

func spoolImmutableCopyFromFile(ctx context.Context, opened *os.File, absPath string, expectedSize int64, expectedSHA string, initialInfo fs.FileInfo, tempDir string) (f *os.File, cleanup func(), info fs.FileInfo, stableRef bool, err error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, nil, nil, false, err
		}
	}
	info = initialInfo
	if _, seekErr := opened.Seek(0, io.SeekStart); seekErr != nil {
		return nil, nil, nil, false, seekErr
	}
	openInfo, openStatErr := opened.Stat()
	tmp, clean, n, gotSHA, copyErr := copyAndHashToTemp(ctx, io.LimitReader(opened, expectedSize), tempDir)
	fdPostInfo, fdStatErr := opened.Stat()
	if copyErr != nil {
		return nil, nil, nil, false, copyErr
	}
	if n != expectedSize || !strings.EqualFold(gotSHA, expectedSHA) {
		clean()
		return nil, nil, nil, false, fmt.Errorf("objstore: local file %q changed before upload (size %d->%d, sha256 mismatch): %w", absPath, expectedSize, n, ErrPreconditionFailed)
	}
	postInfo, statPostErr := os.Stat(absPath)
	isStable := openStatErr == nil &&
		statPostErr == nil &&
		fdStatErr == nil &&
		n == info.Size() &&
		openInfo.Size() == info.Size() &&
		fdPostInfo.Size() == info.Size() &&
		postInfo.Size() == info.Size() &&
		postInfo.ModTime().Equal(info.ModTime()) &&
		fdPostInfo.ModTime().Equal(info.ModTime()) &&
		os.SameFile(info, openInfo) &&
		os.SameFile(info, postInfo) &&
		os.SameFile(info, fdPostInfo)
	if _, seekErr := tmp.Seek(0, io.SeekStart); seekErr != nil {
		clean()
		return nil, nil, nil, false, seekErr
	}
	return tmp, clean, info, isStable, nil
}

// SnapshotManifest is the atomic manifest published for a quiesced TreeDB
// snapshot. Its JSON fields are additive and compatible with TreeDB/readonly
// release/manifest.json conventions.
type SnapshotManifest struct {
	SchemaVersion       int               `json:"schema_version"`
	SnapshotID          string            `json:"snapshot_id"`
	ParentSnapshotID    string            `json:"parent_snapshot_id,omitempty"`
	CreatedAtUTC        string            `json:"created_at_utc"`
	MetaFile            string            `json:"meta_file"`
	MetaSHA256          string            `json:"meta_sha256"`
	MetaBytes           int64             `json:"meta_bytes"`
	BlockSize           int64             `json:"block_size"`
	RemoteSegments      []RemoteObjectRef `json:"remote_segments,omitempty"`
	RemoteColumnAssets  []RemoteObjectRef `json:"remote_column_assets,omitempty"`
	PartitionID         string            `json:"partition_id,omitempty"`
	ConsensusEpoch      uint64            `json:"consensus_epoch,omitempty"`
	ConsensusTerm       uint64            `json:"consensus_term,omitempty"`
	ConsensusIndex      uint64            `json:"consensus_index,omitempty"`
	GCGeneration        uint64            `json:"gc_generation,omitempty"`
	GCLeaseID           string            `json:"gc_lease_id,omitempty"`
	GCLeaseExpiresAtUTC string            `json:"gc_lease_expires_at_utc,omitempty"`
}

// PublishOptions configures PublishSnapshot.
type PublishOptions struct {
	// Inventory requires exact file membership and hashes for a closed local
	// snapshot. This disables metadata-only reuse and checks destination bytes.
	Inventory *SnapshotInventory
	// SnapshotID overrides the generated snapshot identifier. When empty, a
	// deterministic UTC timestamp + metadata-hash suffix is generated.
	SnapshotID string
	// ParentSnapshotID optionally records the immediately preceding committed
	// snapshot identifier observed on the authoritative pointer manifest before
	// staging. GarbageCollectRemote prioritizes snapshots reachable along the
	// live/rollback ParentSnapshotID ancestry chain ahead of unlinked or
	// abandoned manifests when filling KeepRecentSnapshots slots.
	ParentSnapshotID string
	// BlockSize records the recommended Range block size in the manifest.
	// Defaults to DefaultBlockSize (128 KiB).
	BlockSize int64
	// VerifyPriorObjects forces PublishIncrementalSnapshot to Stat each reused
	// object key on the destination backend before skipping upload. Leave false
	// for zero-call O(delta) reuse when the destination guarantees retention of
	// objects referenced by prev's versioned manifest.
	VerifyPriorObjects bool
	// Concurrency bounds the number of concurrent immutable segment and column
	// asset uploads (and associated Stat probes) performed by
	// StageIncrementalSnapshot. When <= 0, built-in concurrency-safe backends
	// (*HTTPBackend, *FSBackend, *MemoryBackend, optionally wrapped by
	// *FailoverBackend) default to DefaultPublishConcurrency (4), while
	// unknown/custom backends default to 1 (serial). Setting Concurrency > 1
	// explicitly opts a custom backend into parallel calls; values are capped
	// at 32. Setting Concurrency == 1 executes sequentially.
	Concurrency int
	// TempDir optionally selects the scratch directory used when spooling
	// immutable copies of local segment and column asset files for streaming
	// upload. When empty, os.TempDir() is used.
	TempDir string
	// StagedSourceIdentities optionally carries verified source-file identities
	// produced by StageSnapshotDir (via StageDirOptions.OnSourceIdentities).
	// When bound to localDir and matching the unmodified staged file,
	// StageIncrementalSnapshot uses the source file's os.SameFile identity for
	// O(delta) RemoteObjectRef reuse across staged copies.
	StagedSourceIdentities *StagedSourceIdentities
	// PartitionID optionally records the partition identifier for consensus-backed
	// snapshots. Omitted from JSON when empty.
	PartitionID string
	// ConsensusEpoch optionally records the consensus reconfiguration/fencing epoch.
	// Omitted from JSON when zero.
	ConsensusEpoch uint64
	// ConsensusTerm optionally records the consensus term of the published cut.
	// Omitted from JSON when zero.
	ConsensusTerm uint64
	// ConsensusIndex optionally records the committed log index of the published cut.
	// Omitted from JSON when zero.
	ConsensusIndex uint64
}

// OpenOptions configures OpenRemoteSnapshot, OpenHybridSnapshot, and OpenRemoteBackend.
type OpenOptions struct {
	// ManifestKey overrides the manifest key relative to prefix (default "manifest.json").
	ManifestKey string
	// RAMCache is an optional shared in-memory LRU cache. When nil, a new
	// SharedRangeBlockCache sized by RAMCacheBytes (or DefaultRAMCacheBytes) is created.
	RAMCache *SharedRangeBlockCache
	// RAMCacheBytes sets the RAM cache size when RAMCache is nil.
	RAMCacheBytes int64
	// DiskCache is an optional persistent CRC32C disk block cache.
	DiskCache *DiskRangeBlockCache
	// MetaCacheDir is an optional local directory used as a content-addressed
	// cache for verified snapshot metadata archives (<MetaCacheDir>/archives/<sha256>.tar.zst).
	// When empty, no persistent metadata archive cache files are written outside
	// localIndexDir. Must not equal, contain, or be nested inside localIndexDir.
	MetaCacheDir string
	// DisableDataCache disables both RAMCache and DiskCache (and suppresses
	// allocating a default SharedRangeBlockCache), enabling direct contiguous
	// Range GET pass-through on remote segments and column assets while keeping
	// local metadata (meta.tar.zst / split footers) hydrated.
	DisableDataCache bool
	// AllowRepeatedFullObjectVerify allows mounted remote readers to repeat
	// full-object SHA-256 verification passes when an unpinned replica lacks a
	// strong ETag and verified bytes cannot be retained locally (e.g.
	// DisableDataCache is true or the object exceeds the verified spool budget).
	// By default (false), subsequent uncached misses fail closed with
	// errors.ErrUnsupported after one unretained full-object verification pass.
	AllowRepeatedFullObjectVerify bool
	// BlockSize overrides manifest.BlockSize when > 0.
	BlockSize int64
	// PrefetchBlocks configures sequential coalesced prefetching on misses.
	PrefetchBlocks int
	// PrefetchConcurrency bounds the number of concurrent HTTP Range GETs
	// issued by PrefetchRange and multi-block ReadAt calls on mounted remote
	// readers. Defaults to DefaultPrefetchConcurrency (8) when <= 0.
	PrefetchConcurrency int
	// DBOptions provides optional base treedb.Options. Dir, ReadOnly,
	// ValueLog.AllowHybridRemoteReadWrite, ValueLog.RemoteSegments, and
	// RemoteColumnAssets are always set by objstore.
	DBOptions *treedb.Options
}

// RemoteHandle owns an open read-only or hybrid read-write *treedb.DB backed
// by remote object storage.
type RemoteHandle struct {
	DB        *treedb.DB
	Manifest  *SnapshotManifest
	RAMCache  *SharedRangeBlockCache
	DiskCache *DiskRangeBlockCache
	Readers   []*CachedRangeReaderAt
	LocalDir  string

	readersMu          sync.RWMutex
	columnAssetReaders map[string]*CachedRangeReaderAt
	backend            Backend
	prefix             string
	readerOpts         RangeReaderOptions
	manifestReplica    string
}

// Close closes the underlying TreeDB instance and all remote readers.
func (h *RemoteHandle) Close() error {
	if h == nil {
		return nil
	}
	var err error
	if h.DB != nil {
		err = h.DB.Close()
		h.DB = nil
	}
	h.readersMu.Lock()
	readers := h.Readers
	h.readersMu.Unlock()
	for _, r := range readers {
		if r != nil {
			err = errors.Join(err, r.Close())
		}
	}
	return err
}

// Stats returns aggregated RangeReaderStats across all attached remote readers.
func (h *RemoteHandle) Stats() RangeReaderStats {
	if h == nil {
		return RangeReaderStats{}
	}
	h.readersMu.RLock()
	defer h.readersMu.RUnlock()
	return aggregateReaderStats(h.Readers)
}

// ResetStats resets RangeReaderStats counters on all attached remote readers.
func (h *RemoteHandle) ResetStats() {
	if h == nil {
		return
	}
	h.readersMu.RLock()
	defer h.readersMu.RUnlock()
	resetReaderStats(h.Readers)
}

// ColumnAssetReader returns the mounted CachedRangeReaderAt for a remote column
// asset relative path (for example "column_assets/orders/000001.tca").
func (h *RemoteHandle) ColumnAssetReader(relPath string) (*CachedRangeReaderAt, bool) {
	if h == nil {
		return nil, false
	}
	cleanRel, err := validateSafeRelPath(strings.TrimPrefix(strings.TrimSpace(relPath), "/"))
	if err != nil {
		return nil, false
	}
	h.readersMu.RLock()
	rd, ok := h.columnAssetReaders[cleanRel]
	h.readersMu.RUnlock()
	return rd, ok
}

func remoteObjectRefMatches(a, b RemoteObjectRef) bool {
	aKey, aErr := cleanObjectKey(a.ObjectKey)
	bKey, bErr := cleanObjectKey(b.ObjectKey)
	if aErr != nil || bErr != nil || aKey != bKey {
		return false
	}
	return a.Bytes == b.Bytes &&
		strings.EqualFold(strings.TrimSpace(a.SHA256), strings.TrimSpace(b.SHA256)) &&
		normalizeETag(a.ETag) == normalizeETag(b.ETag)
}

func snapshotManifestContainsRef(m *SnapshotManifest, ref RemoteObjectRef) bool {
	if m == nil {
		return false
	}
	for _, seg := range m.RemoteSegments {
		if remoteObjectRefMatches(seg, ref) {
			return true
		}
	}
	for _, asset := range m.RemoteColumnAssets {
		if remoteObjectRefMatches(asset, ref) {
			return true
		}
	}
	return false
}

// OpenRemoteAssetReader opens a CachedRangeReaderAt for ref using this handle's
// backend, prefix, cache, and DisableDataCache configuration, registering it so
// Stats, ResetStats, and Close include it.
func (h *RemoteHandle) OpenRemoteAssetReader(ref RemoteObjectRef) (*CachedRangeReaderAt, error) {
	if h == nil {
		return nil, errors.New("objstore: RemoteHandle is nil")
	}
	pinReplica := ""
	if snapshotManifestContainsRef(h.Manifest, ref) {
		pinReplica = h.manifestReplica
	}
	rd, err := openRemoteAssetReaderWithReplicaPin(h.backend, h.prefix, ref, h.readerOpts, pinReplica)
	if err != nil {
		return nil, err
	}
	h.readersMu.Lock()
	h.Readers = append(h.Readers, rd)
	if cleanRel, relErr := validateSafeRelPath(strings.TrimPrefix(strings.TrimSpace(ref.Path), "/")); relErr == nil {
		if h.columnAssetReaders == nil {
			h.columnAssetReaders = make(map[string]*CachedRangeReaderAt)
		}
		if _, exists := h.columnAssetReaders[cleanRel]; !exists {
			h.columnAssetReaders[cleanRel] = rd
		}
	}
	h.readersMu.Unlock()
	return rd, nil
}

// RemoteBackendHandle owns an open read-only *db.DB backend (for direct
// TreeDB/collections consumers) backed by remote object storage.
type RemoteBackendHandle struct {
	Backend   *db.DB
	Manifest  *SnapshotManifest
	RAMCache  *SharedRangeBlockCache
	DiskCache *DiskRangeBlockCache
	Readers   []*CachedRangeReaderAt
	LocalDir  string
	closeFn   func() error

	readersMu          sync.RWMutex
	columnAssetReaders map[string]*CachedRangeReaderAt
	storageBackend     Backend
	prefix             string
	readerOpts         RangeReaderOptions
	manifestReplica    string
}

// Close closes the underlying backend DB and all remote readers.
func (h *RemoteBackendHandle) Close() error {
	if h == nil {
		return nil
	}
	var err error
	if h.closeFn != nil {
		err = h.closeFn()
		h.closeFn = nil
		h.Backend = nil
	} else if h.Backend != nil {
		err = h.Backend.Close()
		h.Backend = nil
	}
	h.readersMu.Lock()
	readers := h.Readers
	h.readersMu.Unlock()
	for _, r := range readers {
		if r != nil {
			err = errors.Join(err, r.Close())
		}
	}
	return err
}

// Stats returns aggregated RangeReaderStats across all attached remote readers.
func (h *RemoteBackendHandle) Stats() RangeReaderStats {
	if h == nil {
		return RangeReaderStats{}
	}
	h.readersMu.RLock()
	defer h.readersMu.RUnlock()
	return aggregateReaderStats(h.Readers)
}

// ResetStats resets RangeReaderStats counters on all attached remote readers.
func (h *RemoteBackendHandle) ResetStats() {
	if h == nil {
		return
	}
	h.readersMu.RLock()
	defer h.readersMu.RUnlock()
	resetReaderStats(h.Readers)
}

// ColumnAssetReader returns the mounted CachedRangeReaderAt for a remote column
// asset relative path.
func (h *RemoteBackendHandle) ColumnAssetReader(relPath string) (*CachedRangeReaderAt, bool) {
	if h == nil {
		return nil, false
	}
	cleanRel, err := validateSafeRelPath(strings.TrimPrefix(strings.TrimSpace(relPath), "/"))
	if err != nil {
		return nil, false
	}
	h.readersMu.RLock()
	rd, ok := h.columnAssetReaders[cleanRel]
	h.readersMu.RUnlock()
	return rd, ok
}

// OpenRemoteAssetReader opens a CachedRangeReaderAt for ref using this handle's
// backend, prefix, cache, and DisableDataCache configuration, registering it so
// Stats, ResetStats, and Close include it.
func (h *RemoteBackendHandle) OpenRemoteAssetReader(ref RemoteObjectRef) (*CachedRangeReaderAt, error) {
	if h == nil {
		return nil, errors.New("objstore: RemoteBackendHandle is nil")
	}
	pinReplica := ""
	if snapshotManifestContainsRef(h.Manifest, ref) {
		pinReplica = h.manifestReplica
	}
	rd, err := openRemoteAssetReaderWithReplicaPin(h.storageBackend, h.prefix, ref, h.readerOpts, pinReplica)
	if err != nil {
		return nil, err
	}
	h.readersMu.Lock()
	h.Readers = append(h.Readers, rd)
	if cleanRel, relErr := validateSafeRelPath(strings.TrimPrefix(strings.TrimSpace(ref.Path), "/")); relErr == nil {
		if h.columnAssetReaders == nil {
			h.columnAssetReaders = make(map[string]*CachedRangeReaderAt)
		}
		if _, exists := h.columnAssetReaders[cleanRel]; !exists {
			h.columnAssetReaders[cleanRel] = rd
		}
	}
	h.readersMu.Unlock()
	return rd, nil
}

// OpenRemoteAssetReader creates a CachedRangeReaderAt for ref under prefix
// using backend and opts, sharing the same DisableDataCache, telemetry, and
// ETag/Content-Range verification path as mounted snapshot segments.
func OpenRemoteAssetReader(backend Backend, prefix string, ref RemoteObjectRef, opts RangeReaderOptions) (*CachedRangeReaderAt, error) {
	return openRemoteAssetReaderWithReplicaPin(backend, prefix, ref, opts, "")
}

func openRemoteAssetReaderWithReplicaPin(backend Backend, prefix string, ref RemoteObjectRef, opts RangeReaderOptions, initialPinReplica string) (*CachedRangeReaderAt, error) {
	if backend == nil {
		return nil, errors.New("objstore: backend is nil")
	}
	if _, err := cleanObjectKey(ref.ObjectKey); err != nil {
		return nil, fmt.Errorf("objstore: invalid remote asset object_key %q: %w", ref.ObjectKey, err)
	}
	if opts.ETag == "" {
		opts.ETag = ref.ETag
	}
	return newCachedRangeReaderAtWithReplicaPin(backend, joinPrefixKey(prefix, ref.ObjectKey), ref.SHA256, ref.Bytes, opts, initialPinReplica)
}

func aggregateReaderStats(readers []*CachedRangeReaderAt) RangeReaderStats {
	var total RangeReaderStats
	for _, r := range readers {
		if r == nil {
			continue
		}
		total.Add(r.Stats())
	}
	return total
}

func resetReaderStats(readers []*CachedRangeReaderAt) {
	for _, r := range readers {
		if r != nil {
			r.ResetStats()
		}
	}
}

type localValidityMarker struct {
	SnapshotID         string            `json:"snapshot_id"`
	MetaSHA256         string            `json:"meta_sha256"`
	ManifestSHA256     string            `json:"manifest_sha256"`
	RemoteBacked       bool              `json:"remote_backed,omitempty"`
	Hybrid             bool              `json:"hybrid,omitempty"`
	RemoteSegments     []RemoteObjectRef `json:"remote_segments,omitempty"`
	RemoteColumnAssets []RemoteObjectRef `json:"remote_column_assets,omitempty"`
}

func isValidityMarkerRemoteBacked(marker localValidityMarker) bool {
	return marker.RemoteBacked ||
		marker.Hybrid ||
		len(marker.RemoteSegments) > 0 ||
		len(marker.RemoteColumnAssets) > 0 ||
		strings.TrimSpace(marker.MetaSHA256) != "" ||
		strings.TrimSpace(marker.ManifestSHA256) != ""
}

func decodePublishRemoteObjectRefArray(dec *json.Decoder, field string) ([]RemoteObjectRef, error) {
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	if tok == nil {
		return nil, nil
	}
	if tok != json.Delim('[') {
		return nil, fmt.Errorf("expected JSON array or null for %s, got %v", field, tok)
	}
	var refs []RemoteObjectRef
	for dec.More() {
		var raw json.RawMessage
		if err := dec.Decode(&raw); err != nil {
			return nil, fmt.Errorf("invalid %s element: %w", field, err)
		}
		trimmed := bytes.TrimSpace(raw)
		if len(trimmed) == 0 || trimmed[0] != '{' {
			return nil, fmt.Errorf("expected JSON object element in %s", field)
		}
		var ref RemoteObjectRef
		subDec := json.NewDecoder(bytes.NewReader(trimmed))
		subDec.DisallowUnknownFields()
		if err := subDec.Decode(&ref); err != nil {
			return nil, fmt.Errorf("decode %s element: %w", field, err)
		}
		if trailing, err := subDec.Token(); err != io.EOF {
			if err != nil {
				return nil, fmt.Errorf("decode %s element: %w", field, err)
			}
			return nil, fmt.Errorf("unexpected trailing token %v in %s element", trailing, field)
		}
		refs = append(refs, ref)
	}
	end, err := dec.Token()
	if err != nil {
		return nil, err
	}
	if end != json.Delim(']') {
		return nil, fmt.Errorf("unexpected JSON token %v, want ]", end)
	}
	return refs, nil
}

// readValidatedPublishValidityMarker opens .objstore_valid.json strictly inside
// dir via *os.Root (no-follow, regular file, FIFO-safe) and streams its JSON
// payload without the 64 MiB staging cap so large valid OpenHybridSnapshot
// markers are accepted while rejecting duplicate/conflicting keys, wrong field
// types, malformed RemoteObjectRef elements, deep nesting, or trailing garbage.
func readValidatedPublishValidityMarker(dir string) (marker localValidityMarker, exists bool, remoteBacked bool, err error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return localValidityMarker{}, false, false, err
	}
	defer root.Close()
	return readValidatedPublishValidityMarkerInRoot(root)
}

func readValidatedPublishValidityMarkerInRoot(root *os.Root) (marker localValidityMarker, exists bool, remoteBacked bool, err error) {
	if root == nil {
		return localValidityMarker{}, false, false, errors.New("objstore: nil root handle")
	}
	f, exists, err := openOptionalRegularFileInRoot(root, validityMarkerFileName)
	if err != nil || !exists {
		return localValidityMarker{}, exists, false, err
	}
	defer f.Close()

	dec := json.NewDecoder(bufio.NewReaderSize(f, 64<<10))
	tok, err := dec.Token()
	if err != nil {
		return localValidityMarker{}, true, false, err
	}
	if tok != json.Delim('{') {
		return localValidityMarker{}, true, false, fmt.Errorf("expected JSON object, got %v", tok)
	}

	seen := make(map[string]struct{}, 8)
	sawRemoteBacked := false
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return localValidityMarker{}, true, false, err
		}
		key, ok := keyTok.(string)
		if !ok {
			return localValidityMarker{}, true, false, fmt.Errorf("expected JSON object key, got %T", keyTok)
		}
		lower := strings.ToLower(key)
		switch lower {
		case "snapshot_id", "meta_sha256", "manifest_sha256":
			if _, dup := seen[lower]; dup {
				return localValidityMarker{}, true, false, fmt.Errorf("duplicate key %q in validity marker", key)
			}
			seen[lower] = struct{}{}
			valTok, err := dec.Token()
			if err != nil {
				return localValidityMarker{}, true, false, err
			}
			var s string
			if valTok != nil {
				strVal, ok := valTok.(string)
				if !ok {
					return localValidityMarker{}, true, false, fmt.Errorf("expected string for %s, got %T", key, valTok)
				}
				s = strVal
			}
			switch lower {
			case "snapshot_id":
				marker.SnapshotID = s
			case "meta_sha256":
				marker.MetaSHA256 = s
			case "manifest_sha256":
				marker.ManifestSHA256 = s
			}
		case "remote_backed":
			if _, dup := seen[lower]; dup {
				return localValidityMarker{}, true, false, fmt.Errorf("duplicate key %q in validity marker", key)
			}
			seen[lower] = struct{}{}
			valTok, err := dec.Token()
			if err != nil {
				return localValidityMarker{}, true, false, err
			}
			if valTok != nil {
				b, ok := valTok.(bool)
				if !ok {
					return localValidityMarker{}, true, false, fmt.Errorf("expected bool for remote_backed, got %T", valTok)
				}
				sawRemoteBacked = true
				marker.RemoteBacked = b
			}
		case "hybrid":
			if _, dup := seen[lower]; dup {
				return localValidityMarker{}, true, false, fmt.Errorf("duplicate key %q in validity marker", key)
			}
			seen[lower] = struct{}{}
			valTok, err := dec.Token()
			if err != nil {
				return localValidityMarker{}, true, false, err
			}
			if valTok != nil {
				b, ok := valTok.(bool)
				if !ok {
					return localValidityMarker{}, true, false, fmt.Errorf("expected bool for hybrid, got %T", valTok)
				}
				marker.Hybrid = b
			}
		case "remote_segments":
			if _, dup := seen[lower]; dup {
				return localValidityMarker{}, true, false, fmt.Errorf("duplicate key %q in validity marker", key)
			}
			seen[lower] = struct{}{}
			refs, err := decodePublishRemoteObjectRefArray(dec, key)
			if err != nil {
				return localValidityMarker{}, true, false, err
			}
			marker.RemoteSegments = refs
		case "remote_column_assets":
			if _, dup := seen[lower]; dup {
				return localValidityMarker{}, true, false, fmt.Errorf("duplicate key %q in validity marker", key)
			}
			seen[lower] = struct{}{}
			refs, err := decodePublishRemoteObjectRefArray(dec, key)
			if err != nil {
				return localValidityMarker{}, true, false, err
			}
			marker.RemoteColumnAssets = refs
		default:
			if err := skipJSONValue(dec, 1); err != nil {
				return localValidityMarker{}, true, false, err
			}
		}
	}
	end, err := dec.Token()
	if err != nil {
		return localValidityMarker{}, true, false, err
	}
	if end != json.Delim('}') {
		return localValidityMarker{}, true, false, fmt.Errorf("expected }, got %v", end)
	}
	if trailing, err := dec.Token(); err != io.EOF {
		if err != nil {
			return localValidityMarker{}, true, false, err
		}
		return localValidityMarker{}, true, false, fmt.Errorf("unexpected trailing JSON token %v", trailing)
	}

	remoteBacked = marker.RemoteBacked ||
		marker.Hybrid ||
		len(marker.RemoteSegments) > 0 ||
		len(marker.RemoteColumnAssets) > 0 ||
		(!sawRemoteBacked && (strings.TrimSpace(marker.MetaSHA256) != "" || strings.TrimSpace(marker.ManifestSHA256) != ""))
	return marker, true, remoteBacked, nil
}

func joinPrefixKey(prefix string, parts ...string) string {
	cleanParts := make([]string, 0, len(parts)+1)
	p := strings.Trim(strings.ReplaceAll(strings.TrimSpace(prefix), "\\", "/"), "/")
	if p != "" {
		cleanParts = append(cleanParts, p)
	}
	for _, part := range parts {
		cp := strings.Trim(strings.ReplaceAll(strings.TrimSpace(part), "\\", "/"), "/")
		if cp != "" {
			cleanParts = append(cleanParts, cp)
		}
	}
	return path.Join(cleanParts...)
}

func sha256HexBytes(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func isRemoteSegmentRelPath(relSlash string) bool {
	if !strings.HasSuffix(relSlash, ".log") {
		return false
	}
	if !strings.HasPrefix(relSlash, "value_vlog/") && !strings.HasPrefix(relSlash, "leaf_vlog/") {
		return false
	}
	_, ok := treedb.ParseValueLogSegmentFileID(relSlash)
	return ok
}

func isRemoteColumnAssetRelPath(relSlash string) bool {
	return strings.HasPrefix(relSlash, "column_assets/") && strings.HasSuffix(relSlash, ".tca")
}

func validateSafeRelPath(rel string) (string, error) {
	trimmed := strings.TrimSpace(strings.ReplaceAll(rel, "\\", "/"))
	if trimmed == "" || strings.HasPrefix(trimmed, "/") {
		return "", fmt.Errorf("objstore: unsafe relative path %q", rel)
	}
	cleaned := path.Clean(trimmed)
	if cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, "../") || strings.Contains(cleaned, "/../") || strings.HasPrefix(cleaned, "/") {
		return "", fmt.Errorf("objstore: unsafe relative path %q", rel)
	}
	return cleaned, nil
}

// SealedSegmentDelta describes the O(delta) diff of immutable remote segments
// and column assets in localDir relative to a previous SnapshotManifest.
type SealedSegmentDelta struct {
	// UnchangedSegments are segments whose relative path and exact byte length
	// match prev.RemoteSegments and can be reused without re-hashing or re-uploading.
	UnchangedSegments []RemoteObjectRef
	// NewSegments are DB-relative slash paths of newly sealed or grown .log segments.
	NewSegments []string
	// UnchangedColumnAssets are .tca assets whose relative path and exact byte
	// length match prev.RemoteColumnAssets and can be reused directly.
	UnchangedColumnAssets []RemoteObjectRef
	// NewColumnAssets are DB-relative slash paths of newly sealed or grown .tca assets.
	NewColumnAssets []string
}

// SealedSegmentsSince inspects localDir using filesystem metadata only (no file
// reads or SHA-256 hashing) and partitions remote .log and .tca files into
// unchanged entries from prev versus newly sealed/grown paths that require
// hashing and upload.
func SealedSegmentsSince(localDir string, prev *SnapshotManifest) (SealedSegmentDelta, error) {
	if strings.TrimSpace(localDir) == "" {
		return SealedSegmentDelta{}, errors.New("objstore: localDir is empty")
	}
	prevSegByPath := make(map[string]RemoteObjectRef)
	prevAssetByPath := make(map[string]RemoteObjectRef)
	if prev != nil {
		for _, ref := range prev.RemoteSegments {
			if isValidSHA256Hex(ref.SHA256) && ref.ObjectKey != "" {
				prevSegByPath[ref.Path] = ref
			}
		}
		for _, ref := range prev.RemoteColumnAssets {
			if isValidSHA256Hex(ref.SHA256) && ref.ObjectKey != "" {
				prevAssetByPath[ref.Path] = ref
			}
		}
	}

	var delta SealedSegmentDelta
	err := filepath.WalkDir(localDir, func(absPath string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if absPath == localDir {
			return nil
		}
		rel, err := filepath.Rel(localDir, absPath)
		if err != nil {
			return err
		}
		relSlash := filepath.ToSlash(rel)
		base := path.Base(relSlash)
		if entry.IsDir() {
			if relSlash == "wal" || strings.HasPrefix(relSlash, "wal/") || isReservedLeafPackCopyDirRelPath(relSlash) {
				return filepath.SkipDir
			}
			return nil
		}
		if base == "LOCK" || base == "INIT.LOCK" || base == validityMarkerFileName || strings.HasSuffix(base, ".tmp") {
			return nil
		}
		if !entry.Type().IsRegular() {
			return nil
		}

		switch {
		case isRemoteSegmentRelPath(relSlash):
			info, err := entry.Info()
			if err != nil {
				return err
			}
			if prevRef, ok := prevSegByPath[relSlash]; ok && remoteObjectRefMatchesLocal(prevRef, info) {
				delta.UnchangedSegments = append(delta.UnchangedSegments, prevRef)
			} else {
				delta.NewSegments = append(delta.NewSegments, relSlash)
			}
		case isRemoteColumnAssetRelPath(relSlash):
			info, err := entry.Info()
			if err != nil {
				return err
			}
			if prevRef, ok := prevAssetByPath[relSlash]; ok && remoteObjectRefMatchesLocal(prevRef, info) {
				delta.UnchangedColumnAssets = append(delta.UnchangedColumnAssets, prevRef)
			} else {
				delta.NewColumnAssets = append(delta.NewColumnAssets, relSlash)
			}
		}
		return nil
	})
	if err != nil {
		return SealedSegmentDelta{}, fmt.Errorf("objstore: scan sealed segments in %q: %w", localDir, err)
	}

	sort.Slice(delta.UnchangedSegments, func(i, j int) bool { return delta.UnchangedSegments[i].Path < delta.UnchangedSegments[j].Path })
	sort.Strings(delta.NewSegments)
	sort.Slice(delta.UnchangedColumnAssets, func(i, j int) bool { return delta.UnchangedColumnAssets[i].Path < delta.UnchangedColumnAssets[j].Path })
	sort.Strings(delta.NewColumnAssets)
	return delta, nil
}

// StageSnapshot checkpoints d (when non-nil), packages the full non-.log /
// non-.tca metadata tree of localDir into a deterministic .tar.zst archive,
// and uploads immutable value_vlog/*.log, leaf_vlog/*.log, and
// column_assets/**/*.tca files plus snapshots/<snapID>/meta.tar.zst WITHOUT
// writing snapshots/<snapID>/manifest.json or <prefix>/manifest.json.
//
// Callers may stamp consensus watermarks or publish the returned manifest via
// PublishManifestConditional (CAS-fenced) or PublishManifest (unconditional).
func StageSnapshot(ctx context.Context, d *treedb.DB, localDir string, backend Backend, prefix string, opts PublishOptions) (*SnapshotManifest, error) {
	return StageIncrementalSnapshot(ctx, d, localDir, backend, prefix, nil, opts)
}

var stageIncrementalAfterCheckpointHook func()

func verifyDBDirMatches(d *treedb.DB, localDir string) error {
	if d == nil {
		return nil
	}
	cleanLocalDir := filepath.Clean(localDir)
	localInfo, err := os.Stat(cleanLocalDir)
	if err != nil {
		return fmt.Errorf("objstore: stat localDir %q: %w", cleanLocalDir, err)
	}
	return verifyDBDirMatchesInfo(d, cleanLocalDir, localInfo)
}

func verifyDBDirMatchesInfo(d *treedb.DB, localDir string, localInfo os.FileInfo) error {
	if d == nil {
		return nil
	}
	dbDir := strings.TrimSpace(d.Dir())
	if dbDir == "" {
		return errors.New("objstore: open DB has empty directory")
	}
	cleanDBDir := filepath.Clean(dbDir)
	cleanLocalDir := filepath.Clean(localDir)
	dbInfo := d.DirInfo()
	if dbInfo == nil || !dbInfo.IsDir() {
		return fmt.Errorf("objstore: open DB %q has no open-time directory identity", cleanDBDir)
	}
	if localInfo == nil || !localInfo.IsDir() {
		return fmt.Errorf("objstore: localDir %q is not a directory", cleanLocalDir)
	}
	if !os.SameFile(dbInfo, localInfo) {
		return fmt.Errorf("objstore: localDir %q does not match open DB directory %q", cleanLocalDir, cleanDBDir)
	}
	return nil
}

// StageIncrementalSnapshot runs d.Checkpoint() (when d is non-nil), diffs
// localDir against prev for O(delta) immutable segment/asset reuse, uploads
// new content-addressed segments/assets and snapshots/<snapID>/meta.tar.zst,
// and returns the populated SnapshotManifest WITHOUT writing
// snapshots/<snapID>/manifest.json or <prefix>/manifest.json.
//
// Pass *FailoverBackend directly for authoritative primary-only verification;
// custom structs embedding *FailoverBackend cannot safely be unwrapped without
// risking bypassing overridden key-routing methods.
//
// Inventory-backed retries (opts.Inventory != nil) never fall back to
// buffered full reads (Get or GetWithETagRouted) for segments, column assets,
// or meta.tar.zst because buffered reads cannot bound response allocation
// before length checking. Custom wrappers used with inventory-backed retries
// must provide one of:
//   - RoutedStreamGetWithETagBackend (streaming bounded GET),
//   - RoutedSinglePassVerifier (single-pass bounded SHA-256 verification), or
//   - RoutedVerifiedRangeBackend / SelfVerifyingRangeBackend (with
//     VerifiedRangeBackend) for nonempty objects.
//
// Built-in *HTTPBackend, *FSBackend, *MemoryBackend, and meter.WrapBackend
// around them satisfy these bounded paths natively. A buffered ETag-aware read
// (RoutedGetWithETagBackend) alone is insufficient for inventory-backed
// retries, though it remains supported for non-inventory conditional-create
// conflict verification on key-rewriting VerifiedRangeBackend wrappers so
// strong ETags are preserved.
func StageIncrementalSnapshot(ctx context.Context, d *treedb.DB, localDir string, backend Backend, prefix string, prev *SnapshotManifest, opts PublishOptions) (*SnapshotManifest, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	ctx = withPrimaryOnlyReads(ctx)
	if strings.TrimSpace(localDir) == "" {
		return nil, errors.New("objstore: localDir is empty")
	}
	if backend == nil {
		return nil, errors.New("objstore: backend is nil")
	}
	var expected inventoryCheck
	if opts.Inventory != nil {
		if d != nil {
			return nil, errors.New("objstore: inventory requires a closed snapshot")
		}
		if err := opts.Inventory.CheckLimits(0, 0); err != nil {
			return nil, err
		}
		expected = make(inventoryCheck, len(opts.Inventory.Files))
		for _, file := range opts.Inventory.Files {
			expected[file.Path] = file
		}
		prev = nil
	}
	authBackend, err := unwrapAuthoritativeBackend(backend)
	if err != nil {
		return nil, err
	}
	conflictRequireETag := primarySupportsVerifiedRangeThroughTransparent(backend) ||
		primarySupportsVerifiedRangeThroughTransparent(authBackend)
	requireRangeETag := expected != nil && conflictRequireETag
	authCond, hasAuthCond := authBackend.(ConditionalBackend)
	authCondStream, hasAuthCondStream := authBackend.(ConditionalStreamingPutBackend)
	authCondStreamRouted, hasAuthCondStreamRouted := authBackend.(RoutedConditionalStreamingPutBackend)
	authStream, hasAuthStream := authBackend.(StreamingPutBackend)
	if hasAuthCondStreamRouted && !supportsConditionalStreamingPutThroughTransparent(authBackend) {
		// Transparent wrappers such as meter.WrapBackend advertise
		// RoutedConditionalStreamingPutBackend uniformly; inspect the inner
		// backend before creating a spool temp file for byte-only backends.
		authCondStreamRouted = nil
		hasAuthCondStreamRouted = false
	}
	if hasAuthCondStream && !canUseUnroutedOptionalMethod(authBackend, condStreamPutBackendType) {
		// An opaque wrapper embedding a backend that implements
		// ConditionalStreamingPutBackend can inherit PutReaderIfAbsent while
		// overriding PutIfAbsent for key routing; never stream through a
		// promoted optional method.
		authCondStream = nil
		hasAuthCondStream = false
	}
	if hasAuthStream && !canUseUnroutedOptionalMethod(authBackend, streamPutBackendType) {
		authStream = nil
		hasAuthStream = false
	}
	useStream := (hasAuthCond && (hasAuthCondStreamRouted || hasAuthCondStream)) || (!hasAuthCond && hasAuthStream)
	resolvedLocalDir, err := filepath.EvalSymlinks(filepath.Clean(localDir))
	if err != nil {
		return nil, fmt.Errorf("objstore: resolve localDir %q: %w", localDir, err)
	}
	localDir = resolvedLocalDir
	srcRoot, srcDirInfo, err := openBoundSourceRoot(localDir)
	if err != nil {
		return nil, err
	}
	defer srcRoot.Close()
	if d != nil {
		if err := verifyDBDirMatchesInfo(d, localDir, srcDirInfo); err != nil {
			return nil, err
		}
	}
	publishMarker, hasPublishMarker, publishRemoteBacked, markerErr := readValidatedPublishValidityMarkerInRoot(srcRoot)
	if markerErr != nil {
		return nil, fmt.Errorf("objstore: read validity marker in %q: %w", localDir, markerErr)
	}
	if opts.Inventory != nil && hasPublishMarker && publishRemoteBacked {
		return nil, errors.New("objstore: inventory requires a fully local snapshot")
	}
	if hasPublishMarker && publishRemoteBacked && !publishMarker.Hybrid {
		return nil, fmt.Errorf("objstore: read-only remote-backed snapshot source %q cannot be published directly; materialize locally via RestoreSnapshot first", localDir)
	}
	if d != nil {
		if err := checkpointLiveDB(ctx, d); err != nil {
			return nil, fmt.Errorf("objstore: checkpoint before publish: %w", err)
		}
		if stageIncrementalAfterCheckpointHook != nil {
			stageIncrementalAfterCheckpointHook()
		}
	}

	blockSize := opts.BlockSize
	if blockSize <= 0 {
		blockSize = DefaultBlockSize
	}

	prevSegByPath := make(map[string]RemoteObjectRef)
	prevAssetByPath := make(map[string]RemoteObjectRef)
	if prev != nil && strings.TrimSpace(prev.SnapshotID) != "" {
		// Prove destination provenance: only reuse object refs from prev when
		// prev's versioned manifest exists at this exact backend + prefix AND
		// its contents (SnapshotID, MetaSHA256, and matching RemoteObjectRefs)
		// agree with prev. Fall back to normal hashing/uploading otherwise.
		prevVersionedKey := joinPrefixKey(prefix, "snapshots", prev.SnapshotID, DefaultManifestFileName)
		rawPrev, getErr := authBackend.Get(ctx, prevVersionedKey)
		if getErr == nil {
			var dstPrev SnapshotManifest
			if json.Unmarshal(rawPrev, &dstPrev) == nil &&
				dstPrev.SnapshotID == prev.SnapshotID &&
				dstPrev.MetaSHA256 == prev.MetaSHA256 {
				dstSegs := make(map[string]RemoteObjectRef, len(dstPrev.RemoteSegments))
				for _, ref := range dstPrev.RemoteSegments {
					dstSegs[ref.Path] = ref
				}
				dstAssets := make(map[string]RemoteObjectRef, len(dstPrev.RemoteColumnAssets))
				for _, ref := range dstPrev.RemoteColumnAssets {
					dstAssets[ref.Path] = ref
				}
				for _, ref := range prev.RemoteSegments {
					if dstRef, ok := dstSegs[ref.Path]; ok &&
						isValidSHA256Hex(ref.SHA256) && ref.ObjectKey != "" &&
						dstRef.ObjectKey == ref.ObjectKey && dstRef.SHA256 == ref.SHA256 && dstRef.Bytes == ref.Bytes {
						reused := ref
						reused.ETag = dstRef.ETag
						prevSegByPath[ref.Path] = reused
					}
				}
				for _, ref := range prev.RemoteColumnAssets {
					if dstRef, ok := dstAssets[ref.Path]; ok &&
						isValidSHA256Hex(ref.SHA256) && ref.ObjectKey != "" &&
						dstRef.ObjectKey == ref.ObjectKey && dstRef.SHA256 == ref.SHA256 && dstRef.Bytes == ref.Bytes {
						reused := ref
						reused.ETag = dstRef.ETag
						prevAssetByPath[ref.Path] = reused
					}
				}
			}
		} else if !errors.Is(getErr, ErrNotFound) {
			return nil, fmt.Errorf("objstore: verify prior snapshot %q: %w", prevVersionedKey, getErr)
		}
	}

	type walkedFile struct {
		relSlash string
	}
	var (
		segmentFiles  []walkedFile
		colAssetFiles []walkedFile
		metaBytes     []byte
	)

	// Walk srcRoot and capture meta.tar.zst atomically. Because all reads stay
	// bound to srcRoot (validated against d.DirInfo() before checkpoint), a
	// directory swap at localDir cannot substitute another DB's files. If
	// background pruning removes a leaf_vlog/ or value_vlog/ metadata file
	// between walk and read, retry the walk + archive capture so we never
	// publish a metadata archive missing a generation manifest referenced by
	// index.db.
	const maxMetaCaptureAttempts = 3
	for attempt := 0; attempt < maxMetaCaptureAttempts; attempt++ {
		var metaFiles []walkedFile
		segmentFiles = nil
		colAssetFiles = nil

		err := walkRootEntries(ctx, srcRoot, "", func(relSlash string, entry fs.DirEntry) error {
			if err := ctx.Err(); err != nil {
				return err
			}

			if entry.IsDir() {
				if (expected != nil && skipSnapshotPath(relSlash)) || relSlash == "wal" || strings.HasPrefix(relSlash, "wal/") || isReservedLeafPackCopyDirRelPath(relSlash) {
					return fs.SkipDir
				}
				return nil
			}
			if !entry.Type().IsRegular() {
				if expected != nil {
					return fmt.Errorf("objstore: nonregular snapshot file %q", relSlash)
				}
				return nil
			}
			if expected != nil && skipSnapshotPath(relSlash) {
				return nil
			}
			base := path.Base(relSlash)
			if base == "LOCK" || base == "INIT.LOCK" || base == validityMarkerFileName || strings.HasSuffix(base, ".tmp") {
				return nil
			}

			wf := walkedFile{relSlash: relSlash}
			switch {
			case isRemoteSegmentRelPath(relSlash):
				segmentFiles = append(segmentFiles, wf)
			case isRemoteColumnAssetRelPath(relSlash):
				colAssetFiles = append(colAssetFiles, wf)
			default:
				metaFiles = append(metaFiles, wf)
			}
			return nil
		})
		if err != nil {
			return nil, fmt.Errorf("objstore: walk localDir %q: %w", localDir, err)
		}

		sort.Slice(metaFiles, func(i, j int) bool { return metaFiles[i].relSlash < metaFiles[j].relSlash })
		sort.Slice(segmentFiles, func(i, j int) bool { return segmentFiles[i].relSlash < segmentFiles[j].relSlash })
		sort.Slice(colAssetFiles, func(i, j int) bool { return colAssetFiles[i].relSlash < colAssetFiles[j].relSlash })

		// Build deterministic .tar.zst of all metadata files.
		var metaBuf bytes.Buffer
		zw, err := zstd.NewWriter(&metaBuf, zstd.WithEncoderLevel(zstd.SpeedDefault), zstd.WithEncoderConcurrency(1))
		if err != nil {
			return nil, fmt.Errorf("objstore: create zstd writer: %w", err)
		}
		tw := tar.NewWriter(zw)
		retryCapture := false
		for _, mf := range metaFiles {
			if err := ctx.Err(); err != nil {
				_ = tw.Close()
				_ = zw.Close()
				return nil, err
			}
			raw, err := readRegularFileInRootWithCtx(ctx, srcRoot, mf.relSlash)
			if err != nil {
				_ = tw.Close()
				_ = zw.Close()
				if expected == nil && errors.Is(err, os.ErrNotExist) &&
					(strings.HasPrefix(mf.relSlash, "leaf_vlog/") || strings.HasPrefix(mf.relSlash, "value_vlog/")) &&
					attempt+1 < maxMetaCaptureAttempts {
					retryCapture = true
					break
				}
				return nil, fmt.Errorf("objstore: read metadata file %q: %w", mf.relSlash, err)
			}
			if expected != nil {
				if err := expected.check(mf.relSlash, int64(len(raw)), sha256HexBytes(raw)); err != nil {
					_ = tw.Close()
					_ = zw.Close()
					return nil, err
				}
			}
			hdr := &tar.Header{
				Typeflag: tar.TypeReg,
				Name:     mf.relSlash,
				Size:     int64(len(raw)),
				Mode:     0o644,
				ModTime:  time.Time{},
				Format:   tar.FormatPAX,
			}
			if err := tw.WriteHeader(hdr); err != nil {
				_ = tw.Close()
				_ = zw.Close()
				return nil, fmt.Errorf("objstore: tar header %q: %w", mf.relSlash, err)
			}
			if _, err := tw.Write(raw); err != nil {
				_ = tw.Close()
				_ = zw.Close()
				return nil, fmt.Errorf("objstore: tar write %q: %w", mf.relSlash, err)
			}
		}
		if retryCapture {
			continue
		}
		if err := tw.Close(); err != nil {
			_ = zw.Close()
			return nil, fmt.Errorf("objstore: close tar writer: %w", err)
		}
		if err := zw.Close(); err != nil {
			return nil, fmt.Errorf("objstore: close zstd writer: %w", err)
		}
		metaBytes = metaBuf.Bytes()
		break
	}
	if expected != nil && (len(segmentFiles) > 0 || len(colAssetFiles) > 0) {
		if !supportsInventoryBoundedVerifyThroughTransparent(backend) && !supportsInventoryBoundedVerifyThroughTransparent(authBackend) {
			return nil, fmt.Errorf("objstore: inventory-backed staging requires a bounded streaming or verified range verifier: %w", errors.ErrUnsupported)
		}
		if isFailoverThroughTransparent(backend) || hasPrimarySupportsVerifiedRangeThroughTransparent(backend) {
			if !primarySupportsVerifiedRangeThroughTransparent(backend) {
				return nil, fmt.Errorf("objstore: inventory-backed staging requires failover primary backend to implement VerifiedRangeBackend: %w", errors.ErrUnsupported)
			}
		}
	}
	metaSHA := sha256HexBytes(metaBytes)

	nowUTC := time.Now().UTC()
	snapID := opts.SnapshotID
	if snapID == "" {
		snapID = fmt.Sprintf("%s-%s", nowUTC.Format("20060102T150405Z"), metaSHA[:12])
	}
	if err := validateSnapshotID(snapID); err != nil {
		return nil, err
	}
	parentSnapID := strings.TrimSpace(opts.ParentSnapshotID)
	if parentSnapID != "" {
		if err := validateSnapshotID(parentSnapID); err != nil {
			return nil, fmt.Errorf("objstore: invalid parent_snapshot_id: %w", err)
		}
		if parentSnapID == snapID {
			return nil, fmt.Errorf("objstore: parent_snapshot_id %q cannot equal snapshot_id", parentSnapID)
		}
	}

	var expectedMu sync.Mutex
	checkExpected := func(rel string, n int64, sha string) error {
		if expected == nil {
			return nil
		}
		expectedMu.Lock()
		err := expected.check(rel, n, sha)
		expectedMu.Unlock()
		return err
	}

	validStagedIDs := opts.StagedSourceIdentities != nil &&
		opts.StagedSourceIdentities.stageDirInfo != nil &&
		srcDirInfo != nil &&
		os.SameFile(opts.StagedSourceIdentities.stageDirInfo, srcDirInfo)
	resolveIdentity := func(relSlash string, stagedInfo fs.FileInfo) fs.FileInfo {
		if !validStagedIDs || stagedInfo == nil {
			return stagedInfo
		}
		id, ok := opts.StagedSourceIdentities.files[relSlash]
		if !ok || id.src == nil || id.staged == nil {
			return stagedInfo
		}
		if os.SameFile(id.staged, stagedInfo) &&
			id.staged.Size() == stagedInfo.Size() &&
			id.staged.ModTime().Equal(stagedInfo.ModTime()) {
			return id.src
		}
		return stagedInfo
	}

	uploadOne := func(workCtx context.Context, wf walkedFile, prevRef RemoteObjectRef, hasPrev bool) (RemoteObjectRef, error) {
		if err := workCtx.Err(); err != nil {
			return RemoteObjectRef{}, err
		}
		if expected != nil {
			workCtx = withInventoryBoundedVerify(workCtx, true)
		}
		// Stat AFTER meta.tar.zst capture so any append-only growth
		// referenced by the captured metadata is guaranteed to be reflected
		// in info.Size() and info.ModTime().
		info, err := statSourceRegularInRoot(srcRoot, wf.relSlash)
		if err != nil {
			return RemoteObjectRef{}, fmt.Errorf("objstore: stat remote object %q: %w", wf.relSlash, err)
		}
		matchInfo := resolveIdentity(wf.relSlash, info)
		// O(delta) fast path: unchanged immutable segment/asset matches prev
		// path + exact byte length + file identity -> reuse prev ref with 0
		// file reads, 0 hashing, and (unless VerifyPriorObjects is set) 0
		// object-key network calls.
		if hasPrev && remoteObjectRefMatchesLocal(prevRef, matchInfo) {
			canReuse := true
			if opts.VerifyPriorObjects {
				fullPrevKey := joinPrefixKey(prefix, prevRef.ObjectKey)
				meta, statErr := authBackend.Stat(workCtx, fullPrevKey)
				if statErr == nil && meta.Size == prevRef.Bytes {
					if conflictRequireETag && !isStrongETag(meta.ETag) {
						verifiedETag, verifyErr := verifyExistingRemoteObjectSHA256(workCtx, authBackend, fullPrevKey, prevRef.Bytes, prevRef.SHA256, meta, true, true)
						if verifyErr != nil {
							return RemoteObjectRef{}, verifyErr
						}
						prevRef.ETag = verifiedETag
					} else {
						prevRef.ETag = meta.ETag
					}
				} else if statErr != nil && !errors.Is(statErr, ErrNotFound) {
					return RemoteObjectRef{}, fmt.Errorf("objstore: verify prior object %q: %w", fullPrevKey, statErr)
				} else {
					canReuse = false
				}
			}
			if canReuse {
				return prevRef, nil
			}
		}

		if useStream {
			srcFile, size, sha, stableInfo, stableRef, hashErr := hashLocalFileInRootKeepOpen(workCtx, srcRoot, wf.relSlash, info)
			if hashErr != nil {
				return RemoteObjectRef{}, fmt.Errorf("objstore: read remote object %q: %w", wf.relSlash, hashErr)
			}
			defer func() {
				if srcFile != nil {
					_ = srcFile.Close()
				}
			}()
			if err := checkExpected(wf.relSlash, size, sha); err != nil {
				return RemoteObjectRef{}, err
			}
			base := path.Base(wf.relSlash)
			objRelKey := fmt.Sprintf("objects/%s/%s/%s", sha[:2], sha, base)
			fullKey := joinPrefixKey(prefix, objRelKey)

			// Content-addressed + size deduplication: skip spooling and upload when already present.
			// For inventory-backed single-pass verifiers (*FSBackend or opt-in
			// RoutedSinglePassVerifier), verify directly before calling Stat so
			// dedup hits are hashed once and size mismatches read zero bytes.
			var (
				etag            string
				needUpload      bool
				alreadyVerified bool
			)
			if expected != nil {
				var (
					vETag string
					vErr  error
					tried bool
				)
				if fsb, ok := authBackend.(*FSBackend); ok {
					tried = true
					vETag, _, vErr = fsb.VerifyObjectSHA256(workCtx, fullKey, size, sha)
				} else if rspv, ok := authBackend.(RoutedSinglePassVerifier); ok {
					vETag, _, vErr = rspv.VerifyObjectSHA256Routed(workCtx, fullKey, size, sha)
					if !errors.Is(vErr, errors.ErrUnsupported) {
						tried = true
					}
				}
				if tried {
					if vErr == nil {
						vETag, vErr = retryVerifiedRangeIfMissingStrongETag(workCtx, authBackend, fullKey, size, sha, vETag, requireRangeETag)
						if vErr != nil {
							return RemoteObjectRef{}, vErr
						}
						vETag = normalizeETag(vETag)
						if requireRangeETag && !isStrongETag(vETag) {
							return RemoteObjectRef{}, fmt.Errorf("objstore: verified staging for range-backed object %q requires a strong nonempty ETag from the verifying read (got %q): %w", fullKey, vETag, ErrPreconditionFailed)
						}
						etag = vETag
						alreadyVerified = true
					} else if errors.Is(vErr, ErrNotFound) {
						needUpload = true
					} else if !errors.Is(vErr, ErrPreconditionFailed) &&
						!errors.Is(vErr, ErrRemoteSnapshotStale) &&
						!errors.Is(vErr, context.Canceled) &&
						!errors.Is(vErr, context.DeadlineExceeded) &&
						workCtx.Err() == nil {
						// Some endpoints return a non-404 error on GET (e.g. 403)
						// while HEAD reports 404 and conditional PUT succeeds.
						// Fall back to Stat strictly for existence probing; if Stat
						// does not report ErrNotFound, preserve the original error.
						if _, statErr := authBackend.Stat(workCtx, fullKey); errors.Is(statErr, ErrNotFound) {
							needUpload = true
						} else {
							return RemoteObjectRef{}, vErr
						}
					} else {
						return RemoteObjectRef{}, vErr
					}
				}
			}
			if !alreadyVerified && !needUpload {
				meta, statErr := authBackend.Stat(workCtx, fullKey)
				if statErr == nil && expected != nil {
					verifiedETag, verifyErr := verifyExistingRemoteObjectSHA256(workCtx, authBackend, fullKey, size, sha, meta, true, requireRangeETag)
					if verifyErr != nil {
						return RemoteObjectRef{}, verifyErr
					}
					etag = verifiedETag
					alreadyVerified = true
				} else if statErr == nil && meta.Size == size {
					if conflictRequireETag && !isStrongETag(meta.ETag) {
						verifiedETag, verifyErr := verifyExistingRemoteObjectSHA256(workCtx, authBackend, fullKey, size, sha, meta, true, false)
						if verifyErr != nil {
							return RemoteObjectRef{}, verifyErr
						}
						// Non-inventory dedup accepts an exact size + SHA-256
						// match even when the backend omits ETags (subsequent
						// unpinned reads rely on retained verified bytes or
						// AllowRepeatedFullObjectVerify).
						etag = verifiedETag
					} else {
						etag = meta.ETag
					}
					alreadyVerified = true
				} else if statErr != nil && !errors.Is(statErr, ErrNotFound) {
					return RemoteObjectRef{}, fmt.Errorf("objstore: stat %q: %w", fullKey, statErr)
				} else {
					needUpload = true
				}
			}
			if needUpload {
				f, cleanup, spoolInfo, spoolStable, spoolErr := spoolImmutableCopyFromFileInRoot(workCtx, srcFile, srcRoot, wf.relSlash, size, sha, stableInfo, opts.TempDir)
				_ = srcFile.Close()
				srcFile = nil
				if spoolErr != nil {
					return RemoteObjectRef{}, fmt.Errorf("objstore: spool remote object %q: %w", wf.relSlash, spoolErr)
				}
				defer cleanup()
				stableInfo = spoolInfo
				stableRef = stableRef && spoolStable
				uploadCtx := withPrecomputedSHA256(workCtx, f, 0, size, sha)

				if hasAuthCond {
					runCondStream := func(fn func(context.Context, string, io.Reader, int64, string) (string, error)) (string, error) {
						var (
							etag string
							err  error
						)
						for attempt := 0; attempt <= maxConditionalConflictRetries; attempt++ {
							if attempt > 0 {
								if err := sleepConditionalConflictBackoff(workCtx, attempt-1); err != nil {
									return "", err
								}
								if _, seekErr := f.Seek(0, io.SeekStart); seekErr != nil {
									return "", fmt.Errorf("objstore: rewind staged object %q: %w", fullKey, seekErr)
								}
							}
							etag, err = fn(uploadCtx, fullKey, f, size, "application/octet-stream")
							if err == nil || !errors.Is(err, ErrConditionalRequestConflict) {
								break
							}
						}
						return etag, err
					}
					var (
						putETag string
						putErr  error
					)
					if hasAuthCondStreamRouted {
						putETag, putErr = runCondStream(authCondStreamRouted.PutReaderIfAbsentRouted)
						if errors.Is(putErr, errors.ErrUnsupported) && hasAuthCondStream {
							if _, seekErr := f.Seek(0, io.SeekStart); seekErr != nil {
								return RemoteObjectRef{}, fmt.Errorf("objstore: rewind staged object %q: %w", fullKey, seekErr)
							}
							putETag, putErr = runCondStream(authCondStream.PutReaderIfAbsent)
						}
					} else {
						putETag, putErr = runCondStream(authCondStream.PutReaderIfAbsent)
					}
					if putErr == nil || errors.Is(putErr, ErrConditionalPutMissingETag) {
						putETag = normalizeETag(putETag)
						missingETag := errors.Is(putErr, ErrConditionalPutMissingETag)
						if missingETag || (expected != nil && requireRangeETag && !isStrongETag(putETag)) {
							verifiedETag, verifyErr := verifyExistingRemoteObjectSHA256(workCtx, authBackend, fullKey, size, sha, ObjectMeta{}, false, conflictRequireETag)
							if verifyErr != nil {
								return RemoteObjectRef{}, fmt.Errorf("objstore: verify uploaded object %q after missing/weak ETag: %w", fullKey, verifyErr)
							}
							etag = verifiedETag
						} else {
							etag = putETag
						}
					} else if errors.Is(putErr, errors.ErrUnsupported) {
						if _, seekErr := f.Seek(0, io.SeekStart); seekErr != nil {
							return RemoteObjectRef{}, fmt.Errorf("objstore: rewind staged object %q: %w", fullKey, seekErr)
						}
						raw, readErr := readAllWithSizeHint(newCtxReader(workCtx, f), size)
						if readErr != nil {
							return RemoteObjectRef{}, fmt.Errorf("objstore: read staged object %q: %w", fullKey, readErr)
						}
						fbETag, fbErr := putIfAbsentWithConflictRetry(workCtx, authCond, fullKey, raw, "application/octet-stream")
						if fbErr == nil || errors.Is(fbErr, ErrConditionalPutMissingETag) {
							fbETag = normalizeETag(fbETag)
							missingETag := errors.Is(fbErr, ErrConditionalPutMissingETag)
							if missingETag || (expected != nil && requireRangeETag && !isStrongETag(fbETag)) {
								verifiedETag, verifyErr := verifyExistingRemoteObjectSHA256(workCtx, authBackend, fullKey, size, sha, ObjectMeta{}, false, conflictRequireETag)
								if verifyErr != nil {
									return RemoteObjectRef{}, fmt.Errorf("objstore: verify uploaded object %q after missing/weak ETag: %w", fullKey, verifyErr)
								}
								etag = verifiedETag
							} else {
								etag = fbETag
							}
						} else if errors.Is(fbErr, ErrPreconditionFailed) && !errors.Is(fbErr, ErrConditionalRequestConflict) {
							verifiedETag, verifyErr := verifyExistingRemoteObjectSHA256(workCtx, authBackend, fullKey, size, sha, ObjectMeta{}, false, conflictRequireETag)
							if verifyErr != nil {
								return RemoteObjectRef{}, fmt.Errorf("objstore: verify existing object %q after conflict: %w", fullKey, verifyErr)
							}
							etag = verifiedETag
						} else {
							return RemoteObjectRef{}, fmt.Errorf("objstore: upload %q: %w", fullKey, fbErr)
						}
					} else if errors.Is(putErr, ErrPreconditionFailed) && !errors.Is(putErr, ErrConditionalRequestConflict) {
						verifiedETag, verifyErr := verifyExistingRemoteObjectSHA256(workCtx, authBackend, fullKey, size, sha, ObjectMeta{}, false, conflictRequireETag)
						if verifyErr != nil {
							return RemoteObjectRef{}, fmt.Errorf("objstore: verify existing object %q after conflict: %w", fullKey, verifyErr)
						}
						etag = verifiedETag
					} else {
						return RemoteObjectRef{}, fmt.Errorf("objstore: upload %q: %w", fullKey, putErr)
					}
				} else {
					putETag, putErr := authStream.PutReader(uploadCtx, fullKey, f, size, "application/octet-stream")
					if putErr != nil {
						return RemoteObjectRef{}, fmt.Errorf("objstore: upload %q: %w", fullKey, putErr)
					}
					if expected != nil && requireRangeETag {
						verifiedETag, verifyErr := verifyExistingRemoteObjectSHA256(workCtx, authBackend, fullKey, size, sha, ObjectMeta{}, false, true)
						if verifyErr != nil {
							return RemoteObjectRef{}, fmt.Errorf("objstore: verify uploaded object %q: %w", fullKey, verifyErr)
						}
						etag = verifiedETag
					} else if putETag != "" {
						etag = putETag
					} else if postMeta, err := authBackend.Stat(workCtx, fullKey); err == nil {
						etag = postMeta.ETag
					}
				}
			}

			ref := RemoteObjectRef{
				Path:      wf.relSlash,
				ObjectKey: objRelKey,
				Bytes:     size,
				SHA256:    sha,
				ETag:      etag,
			}
			if stableRef {
				refInfo := resolveIdentity(wf.relSlash, stableInfo)
				ref.ModTimeUnixNano = refInfo.ModTime().UnixNano()
				ref.localInfo = refInfo
			}
			return ref, nil
		}

		// Non-streaming fallback for custom backends implementing neither
		// ConditionalStreamingPutBackend (when hasAuthCond) nor
		// StreamingPutBackend (when !hasAuthCond).
		var (
			raw       []byte
			stableRef bool
		)
		for readAttempt := 0; readAttempt < 2; readAttempt++ {
			if readAttempt > 0 {
				info, err = statSourceRegularInRoot(srcRoot, wf.relSlash)
				if err != nil {
					return RemoteObjectRef{}, fmt.Errorf("objstore: stat remote object %q: %w", wf.relSlash, err)
				}
			}
			raw, err = readRegularFileInRootWithCtx(workCtx, srcRoot, wf.relSlash)
			if err != nil {
				return RemoteObjectRef{}, fmt.Errorf("objstore: read remote object %q: %w", wf.relSlash, err)
			}
			postInfo, statPostErr := statSourceRegularInRoot(srcRoot, wf.relSlash)
			if statPostErr == nil &&
				int64(len(raw)) == info.Size() &&
				postInfo.Size() == info.Size() &&
				postInfo.ModTime().Equal(info.ModTime()) &&
				os.SameFile(info, postInfo) {
				stableRef = true
				break
			}
		}
		sha := sha256HexBytes(raw)
		if err := checkExpected(wf.relSlash, int64(len(raw)), sha); err != nil {
			return RemoteObjectRef{}, err
		}
		base := path.Base(wf.relSlash)
		objRelKey := fmt.Sprintf("objects/%s/%s/%s", sha[:2], sha, base)
		fullKey := joinPrefixKey(prefix, objRelKey)

		// Content-addressed + size deduplication: skip upload when already present.
		var etag string
		meta, statErr := authBackend.Stat(workCtx, fullKey)
		if statErr == nil && expected != nil {
			verifiedETag, verifyErr := verifyExistingRemoteObjectSHA256(workCtx, authBackend, fullKey, int64(len(raw)), sha, meta, true, requireRangeETag)
			if verifyErr != nil {
				return RemoteObjectRef{}, verifyErr
			}
			etag = verifiedETag
		} else if statErr == nil && meta.Size == int64(len(raw)) {
			if conflictRequireETag && !isStrongETag(meta.ETag) {
				verifiedETag, verifyErr := verifyExistingRemoteObjectSHA256(workCtx, authBackend, fullKey, int64(len(raw)), sha, meta, true, false)
				if verifyErr != nil {
					return RemoteObjectRef{}, verifyErr
				}
				// Non-inventory dedup accepts an exact size + SHA-256 match
				// even when the backend omits ETags (subsequent unpinned reads
				// rely on retained verified bytes or AllowRepeatedFullObjectVerify).
				etag = verifiedETag
			} else {
				etag = meta.ETag
			}
		} else if statErr != nil && !errors.Is(statErr, ErrNotFound) {
			return RemoteObjectRef{}, fmt.Errorf("objstore: stat %q: %w", fullKey, statErr)
		} else if hasAuthCond {
			putETag, putErr := putIfAbsentWithConflictRetry(workCtx, authCond, fullKey, raw, "application/octet-stream")
			if putErr == nil || errors.Is(putErr, ErrConditionalPutMissingETag) {
				putETag = normalizeETag(putETag)
				missingETag := errors.Is(putErr, ErrConditionalPutMissingETag)
				if missingETag || (expected != nil && requireRangeETag && !isStrongETag(putETag)) {
					verifiedETag, verifyErr := verifyExistingRemoteObjectSHA256(workCtx, authBackend, fullKey, int64(len(raw)), sha, ObjectMeta{}, false, conflictRequireETag)
					if verifyErr != nil {
						return RemoteObjectRef{}, fmt.Errorf("objstore: verify uploaded object %q after missing/weak ETag: %w", fullKey, verifyErr)
					}
					etag = verifiedETag
				} else {
					etag = putETag
				}
			} else if errors.Is(putErr, ErrPreconditionFailed) && !errors.Is(putErr, ErrConditionalRequestConflict) {
				verifiedETag, verifyErr := verifyExistingRemoteObjectSHA256(workCtx, authBackend, fullKey, int64(len(raw)), sha, ObjectMeta{}, false, conflictRequireETag)
				if verifyErr != nil {
					return RemoteObjectRef{}, fmt.Errorf("objstore: verify existing object %q after conflict: %w", fullKey, verifyErr)
				}
				etag = verifiedETag
			} else {
				return RemoteObjectRef{}, fmt.Errorf("objstore: upload %q: %w", fullKey, putErr)
			}
		} else {
			if err := authBackend.Put(workCtx, fullKey, raw, "application/octet-stream"); err != nil {
				return RemoteObjectRef{}, fmt.Errorf("objstore: upload %q: %w", fullKey, err)
			}
			if expected != nil && requireRangeETag {
				verifiedETag, verifyErr := verifyExistingRemoteObjectSHA256(workCtx, authBackend, fullKey, int64(len(raw)), sha, ObjectMeta{}, false, true)
				if verifyErr != nil {
					return RemoteObjectRef{}, fmt.Errorf("objstore: verify uploaded object %q: %w", fullKey, verifyErr)
				}
				etag = verifiedETag
			} else if postMeta, err := authBackend.Stat(workCtx, fullKey); err == nil {
				etag = postMeta.ETag
			}
		}

		ref := RemoteObjectRef{
			Path:      wf.relSlash,
			ObjectKey: objRelKey,
			Bytes:     int64(len(raw)),
			SHA256:    sha,
			ETag:      etag,
		}
		if stableRef {
			refInfo := resolveIdentity(wf.relSlash, info)
			ref.ModTimeUnixNano = refInfo.ModTime().UnixNano()
			ref.localInfo = refInfo
		}
		return ref, nil
	}

	type uploadJob struct {
		isAsset bool
		idx     int
		wf      walkedFile
		prevRef RemoteObjectRef
		hasPrev bool
	}
	remoteSegments := make([]RemoteObjectRef, len(segmentFiles))
	remoteColAssets := make([]RemoteObjectRef, len(colAssetFiles))
	jobs := make([]uploadJob, 0, len(segmentFiles)+len(colAssetFiles))
	for i, wf := range segmentFiles {
		prevRef, hasPrev := prevSegByPath[wf.relSlash]
		jobs = append(jobs, uploadJob{isAsset: false, idx: i, wf: wf, prevRef: prevRef, hasPrev: hasPrev})
	}
	for i, wf := range colAssetFiles {
		prevRef, hasPrev := prevAssetByPath[wf.relSlash]
		jobs = append(jobs, uploadJob{isAsset: true, idx: i, wf: wf, prevRef: prevRef, hasPrev: hasPrev})
	}

	if len(jobs) > 0 {
		runUploadOneRecovered := func(workCtx context.Context, job uploadJob) (ref RemoteObjectRef, err error) {
			defer func() {
				if r := recover(); r != nil {
					err = fmt.Errorf("objstore: upload worker panic: %v", r)
				}
			}()
			return uploadOne(workCtx, job.wf, job.prevRef, job.hasPrev)
		}
		workers := publishConcurrency(opts, authBackend)
		if workers > len(jobs) {
			workers = len(jobs)
		}
		if workers == 1 {
			for _, job := range jobs {
				ref, err := runUploadOneRecovered(ctx, job)
				if err != nil {
					return nil, err
				}
				if job.isAsset {
					remoteColAssets[job.idx] = ref
				} else {
					remoteSegments[job.idx] = ref
				}
			}
		} else {
			workCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			var (
				firstErr error
				errOnce  sync.Once
				nextIdx  atomic.Int64
				wg       sync.WaitGroup
			)
			setErr := func(err error) {
				errOnce.Do(func() {
					firstErr = err
					cancel()
				})
			}
			wg.Add(workers)
			for w := 0; w < workers; w++ {
				go func() {
					defer wg.Done()
					for {
						if workCtx.Err() != nil {
							return
						}
						j := int(nextIdx.Add(1) - 1)
						if j >= len(jobs) {
							return
						}
						job := jobs[j]
						ref, err := runUploadOneRecovered(workCtx, job)
						if err != nil {
							setErr(err)
							return
						}
						if job.isAsset {
							remoteColAssets[job.idx] = ref
						} else {
							remoteSegments[job.idx] = ref
						}
					}
				}()
			}
			wg.Wait()
			if firstErr != nil {
				return nil, firstErr
			}
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
	}

	for rel := range expected {
		return nil, fmt.Errorf("objstore: missing snapshot file %q", rel)
	}
	// If localDir was hydrated via OpenHybridSnapshot, carry forward its mounted
	// immutable remote segments and column assets from the proven prev manifest
	// (they do not exist as local files on disk in localDir). Every carried
	// reference MUST match the mounted base snapshot's exact object identity
	// (ObjectKey, Bytes, and SHA256) so an unrelated prev manifest with matching
	// segment filenames can never substitute different object contents.
	if hasPublishMarker && publishMarker.Hybrid {
		marker := publishMarker
		carryForward := func(mountedRefs []RemoteObjectRef, localRefs []RemoteObjectRef, prevByPath map[string]RemoteObjectRef, kind string) ([]RemoteObjectRef, error) {
			if len(mountedRefs) == 0 {
				return localRefs, nil
			}
			present := make(map[string]struct{}, len(localRefs))
			for _, ref := range localRefs {
				present[ref.Path] = struct{}{}
			}
			for _, mountedRef := range mountedRefs {
				if _, ok := present[mountedRef.Path]; ok {
					continue
				}
				prevRef, ok := prevByPath[mountedRef.Path]
				if !ok {
					return nil, fmt.Errorf("objstore: hybrid publish requires prev manifest containing mounted remote %s %q", kind, mountedRef.Path)
				}
				if !strings.EqualFold(prevRef.SHA256, mountedRef.SHA256) ||
					prevRef.Bytes != mountedRef.Bytes ||
					prevRef.ObjectKey != mountedRef.ObjectKey {
					return nil, fmt.Errorf("objstore: hybrid publish prev manifest %s %q does not match mounted remote identity (prev sha256=%s bytes=%d key=%q; mounted sha256=%s bytes=%d key=%q)",
						kind, mountedRef.Path,
						prevRef.SHA256, prevRef.Bytes, prevRef.ObjectKey,
						mountedRef.SHA256, mountedRef.Bytes, mountedRef.ObjectKey)
				}
				if opts.VerifyPriorObjects {
					fullPrevKey := joinPrefixKey(prefix, prevRef.ObjectKey)
					meta, statErr := authBackend.Stat(ctx, fullPrevKey)
					if statErr != nil {
						return nil, fmt.Errorf("objstore: verify hybrid remote %s %q: %w", kind, fullPrevKey, statErr)
					}
					if meta.Size != prevRef.Bytes {
						return nil, fmt.Errorf("objstore: hybrid remote %s %q size mismatch: got %d want %d", kind, fullPrevKey, meta.Size, prevRef.Bytes)
					}
					if conflictRequireETag && !isStrongETag(meta.ETag) {
						verifyCtx := ctx
						if expected != nil {
							verifyCtx = withInventoryBoundedVerify(ctx, true)
						}
						verifiedETag, verifyErr := verifyExistingRemoteObjectSHA256(verifyCtx, authBackend, fullPrevKey, prevRef.Bytes, prevRef.SHA256, meta, true, true)
						if verifyErr != nil {
							return nil, fmt.Errorf("objstore: verify hybrid remote %s %q: %w", kind, fullPrevKey, verifyErr)
						}
						prevRef.ETag = verifiedETag
					} else {
						prevRef.ETag = meta.ETag
					}
				}
				localRefs = append(localRefs, prevRef)
			}
			sort.Slice(localRefs, func(i, j int) bool { return localRefs[i].Path < localRefs[j].Path })
			return localRefs, nil
		}
		remoteSegments, err = carryForward(marker.RemoteSegments, remoteSegments, prevSegByPath, "segment")
		if err != nil {
			return nil, err
		}
		remoteColAssets, err = carryForward(marker.RemoteColumnAssets, remoteColAssets, prevAssetByPath, "column asset")
		if err != nil {
			return nil, err
		}
	}

	metaRelKey := path.Join("snapshots", snapID, "meta.tar.zst")
	metaFullKey := joinPrefixKey(prefix, metaRelKey)
	metaVerifyCtx := ctx
	if expected != nil {
		metaVerifyCtx = withInventoryBoundedVerify(ctx, true)
	}
	if hasAuthCond {
		if _, putErr := putIfAbsentWithConflictRetry(ctx, authCond, metaFullKey, metaBytes, "application/zstd"); putErr != nil {
			isConflict := errors.Is(putErr, ErrPreconditionFailed) && !errors.Is(putErr, ErrConditionalRequestConflict)
			if !isConflict && !errors.Is(putErr, ErrConditionalPutMissingETag) {
				return nil, fmt.Errorf("objstore: upload metadata archive %q: %w", metaFullKey, putErr)
			}
			if _, verifyErr := verifyExistingObjectSHA256Mode(metaVerifyCtx, authBackend, metaFullKey, int64(len(metaBytes)), metaSHA, ObjectMeta{}, false, false); verifyErr != nil {
				return nil, fmt.Errorf("objstore: verify existing metadata archive %q after conflict: %w", metaFullKey, verifyErr)
			}
		}
	} else {
		meta, statErr := authBackend.Stat(ctx, metaFullKey)
		if statErr == nil {
			if _, verifyErr := verifyExistingObjectSHA256Mode(metaVerifyCtx, authBackend, metaFullKey, int64(len(metaBytes)), metaSHA, meta, true, false); verifyErr != nil {
				return nil, fmt.Errorf("objstore: verify existing metadata archive %q: %w", metaFullKey, verifyErr)
			}
		} else if !errors.Is(statErr, ErrNotFound) {
			return nil, fmt.Errorf("objstore: stat metadata archive %q: %w", metaFullKey, statErr)
		} else {
			if err := authBackend.Put(ctx, metaFullKey, metaBytes, "application/zstd"); err != nil {
				return nil, fmt.Errorf("objstore: upload metadata archive %q: %w", metaFullKey, err)
			}
		}
	}

	manifest := &SnapshotManifest{
		SchemaVersion:      SnapshotManifestSchemaVersion,
		SnapshotID:         snapID,
		ParentSnapshotID:   parentSnapID,
		CreatedAtUTC:       nowUTC.Format(time.RFC3339),
		MetaFile:           metaRelKey,
		MetaSHA256:         metaSHA,
		MetaBytes:          int64(len(metaBytes)),
		BlockSize:          blockSize,
		RemoteSegments:     remoteSegments,
		RemoteColumnAssets: remoteColAssets,
		PartitionID:        strings.TrimSpace(opts.PartitionID),
		ConsensusEpoch:     opts.ConsensusEpoch,
		ConsensusTerm:      opts.ConsensusTerm,
		ConsensusIndex:     opts.ConsensusIndex,
	}

	if opts.Inventory != nil {
		if err := validateManifest(manifest); err != nil {
			return nil, err
		}
	}
	return manifest, nil
}

// PublishManifest validates manifest and unconditionally publishes
// snapshots/<snapID>/manifest.json followed by the pointer <prefix>/manifest.json.
// For CAS-fenced publication on a ConditionalBackend, use PublishManifestConditional.
func PublishManifest(ctx context.Context, backend Backend, prefix string, manifest *SnapshotManifest) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if backend == nil {
		return errors.New("objstore: backend is nil")
	}
	if err := validateManifest(manifest); err != nil {
		return err
	}
	if err := validateSnapshotID(manifest.SnapshotID); err != nil {
		return err
	}

	manifestJSON, err := marshalManifestJSON(manifest)
	if err != nil {
		return err
	}

	// Publish versioned snapshot manifest BEFORE updating the mutable pointer manifest.json.
	versionedKey := joinPrefixKey(prefix, "snapshots", manifest.SnapshotID, DefaultManifestFileName)
	if err := backend.Put(ctx, versionedKey, manifestJSON, "application/json"); err != nil {
		return fmt.Errorf("objstore: upload versioned manifest %q: %w", versionedKey, err)
	}
	pointerKey := joinPrefixKey(prefix, DefaultManifestFileName)
	if err := backend.Put(ctx, pointerKey, manifestJSON, "application/json"); err != nil {
		return fmt.Errorf("objstore: upload pointer manifest %q: %w", pointerKey, err)
	}
	return nil
}

// PublishSnapshot checkpoints d (when non-nil), packages the full non-.log /
// non-.tca metadata tree of localDir into a deterministic .tar.zst archive,
// uploads immutable value_vlog/*.log, leaf_vlog/*.log, and column_assets/**/*.tca
// files under content-addressed object keys with Stat+size deduplication, and
// atomically publishes snapshots/<snapID>/manifest.json followed by manifest.json.
func PublishSnapshot(ctx context.Context, d *treedb.DB, localDir string, backend Backend, prefix string, opts PublishOptions) (*SnapshotManifest, error) {
	return PublishIncrementalSnapshot(ctx, d, localDir, backend, prefix, nil, opts)
}

// PublishIncrementalSnapshot runs d.Checkpoint() (when d is non-nil) and then,
// strictly outside Checkpoint()'s critical section, diffs localDir against prev
// so unchanged immutable .log/.tca files (matching path, byte size, mtime, and
// in-process file identity) reuse prev's recorded SHA-256 and ObjectKey without
// re-hashing or re-uploading. Unchecked reuse assumes the destination retains
// all objects referenced by prev's versioned manifest; callers targeting
// destinations that may prune referenced objects independently should pass
// prev == nil (or PublishSnapshot) or set opts.VerifyPriorObjects = true.
// Only newly sealed or grown segments/assets are hashed and uploaded (O(delta)),
// followed by the new metadata archive and manifests.
func PublishIncrementalSnapshot(ctx context.Context, d *treedb.DB, localDir string, backend Backend, prefix string, prev *SnapshotManifest, opts PublishOptions) (*SnapshotManifest, error) {
	manifest, err := StageIncrementalSnapshot(ctx, d, localDir, backend, prefix, prev, opts)
	if err != nil {
		return nil, err
	}
	if err := PublishManifest(ctx, backend, prefix, manifest); err != nil {
		return nil, err
	}
	return manifest, nil
}

func validateSnapshotID(id string) error {
	if id == "" || strings.TrimSpace(id) != id {
		return fmt.Errorf("objstore: invalid snapshot_id %q", id)
	}
	if id == "." || id == ".." || strings.ContainsAny(id, `/\`) {
		return fmt.Errorf("objstore: invalid snapshot_id %q", id)
	}
	cleaned, err := validateSafeRelPath(id)
	if err != nil || cleaned != id || strings.Contains(cleaned, "/") {
		return fmt.Errorf("objstore: invalid snapshot_id %q", id)
	}
	return nil
}

func checkActiveGCLease(m *SnapshotManifest, now time.Time) error {
	if m == nil {
		return nil
	}
	leaseID := strings.TrimSpace(m.GCLeaseID)
	rawExp := strings.TrimSpace(m.GCLeaseExpiresAtUTC)
	if leaseID == "" && rawExp == "" {
		return nil
	}
	if rawExp == "" {
		return fmt.Errorf("objstore: garbage collection lease %q active (missing expiry): %w", leaseID, ErrPreconditionFailed)
	}
	exp, err := time.Parse(time.RFC3339Nano, rawExp)
	if err != nil {
		return fmt.Errorf("objstore: invalid garbage collection lease expiry %q: %w", rawExp, ErrPreconditionFailed)
	}
	if now.UTC().Before(exp.UTC()) {
		return fmt.Errorf("objstore: garbage collection lease %q active until %s: %w", leaseID, exp.UTC().Format(time.RFC3339Nano), ErrPreconditionFailed)
	}
	return nil
}

func marshalManifestJSON(m *SnapshotManifest) ([]byte, error) {
	raw, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("objstore: marshal manifest: %w", err)
	}
	return append(raw, '\n'), nil
}

const defaultPublishLeaseTTL = 30 * time.Second

// PublishManifestConditional atomically publishes a validated SnapshotManifest
// using conditional object-store writes for leader/writer fencing.
//
// It first checks that manifest does not carry GC/publish lease fields.
//
// When expectedETag != "", it reads, parses, and validates the current pointer
// manifest on the authoritative backend, verifies that no active lease is held
// and that the ETag matches expectedETag, and strictly increments GCGeneration
// on the pointer manifest (keeping immutable versioned manifest bytes untouched
// for idempotency):
//   - Fast path (existing versioned manifest): if
//     <prefix>/snapshots/<snapshot_id>/manifest.json already exists with
//     identical bytes, PublishManifestConditional skips PutIfAbsent on the
//     versioned key and atomically commits <prefix>/manifest.json via PutIfMatch.
//     If GC ran concurrently, PutIfMatch fails closed without recreating any
//     deleted versioned manifest.
//   - Fenced creation path (new versioned manifest): if the versioned manifest
//     does not yet exist, PublishManifestConditional first acquires a short CAS
//     publish lease on <prefix>/manifest.json via PutIfMatch(expectedETag)
//     (blocking concurrent GC and writers), verifies the lease has not expired,
//     creates <prefix>/snapshots/<snapshot_id>/manifest.json via PutIfAbsent
//     bounded by the publish lease deadline, and atomically commits the new
//     pointer manifest while clearing the lease in a single PutIfMatch. If any
//     step fails after acquiring the publish lease, a deferred PutIfMatch clears
//     the lease using an independent bounded cleanup context.
//
// When expectedETag == "", it verifies (when Get is available) that
// <prefix>/manifest.json does not already exist, writes the immutable versioned
// manifest via PutIfAbsent, and atomically creates <prefix>/manifest.json via
// PutIfAbsent.
func PublishManifestConditional(ctx context.Context, backend ConditionalBackend, prefix string, manifest *SnapshotManifest, expectedETag string) (newETag string, retErr error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if backend == nil {
		return "", errors.New("objstore: backend is nil")
	}
	ctx = withPrimaryOnlyReads(ctx)
	if err := validateManifest(manifest); err != nil {
		return "", err
	}
	if err := validateSnapshotID(manifest.SnapshotID); err != nil {
		return "", err
	}
	if strings.TrimSpace(manifest.GCLeaseID) != "" || strings.TrimSpace(manifest.GCLeaseExpiresAtUTC) != "" {
		return "", errors.New("objstore: PublishManifestConditional manifest must not set gc_lease_id or gc_lease_expires_at_utc")
	}

	// Resolve authoritative getter when backend is a FailoverBackend so lease
	// checks and idempotency verification never read stale fallback state.
	var authAny any = backend
	if b, ok := backend.(Backend); ok {
		unwrapped, unwrapErr := unwrapAuthoritativeBackend(b)
		if unwrapErr != nil {
			return "", unwrapErr
		}
		authAny = unwrapped
	}
	authBackend, _ := authAny.(Backend)
	authGWE, hasAuthGWE := authAny.(GetWithETagBackend)
	if hasAuthGWE && !canUseUnroutedFallbackGetter(authGWE) {
		// Never call a GetWithETag method promoted from an embedded Backend,
		// which may bypass an opaque wrapper's key routing.
		authGWE = nil
		hasAuthGWE = false
	}
	_ = hasAuthGWE
	if _, ok := authAny.(ConditionalBackend); !ok {
		return "", fmt.Errorf("objstore: authoritative primary backend does not support ConditionalBackend: %w", errors.ErrUnsupported)
	}
	getter, hasGetter := authAny.(interface {
		Get(context.Context, string) ([]byte, error)
	})

	pointerKey := joinPrefixKey(prefix, DefaultManifestFileName)
	versionedKey := joinPrefixKey(prefix, "snapshots", manifest.SnapshotID, DefaultManifestFileName)
	expected := strings.TrimSpace(expectedETag)

	versionedJSON, err := marshalManifestJSON(manifest)
	if err != nil {
		return "", err
	}

	if expected == "" {
		if hasGetter {
			if _, getErr := getter.Get(ctx, pointerKey); getErr == nil {
				return "", fmt.Errorf("objstore: pointer manifest %q already exists: %w", pointerKey, ErrPreconditionFailed)
			} else if !errors.Is(getErr, ErrNotFound) {
				return "", fmt.Errorf("objstore: check existing pointer manifest %q: %w", pointerKey, getErr)
			}
		}
		if _, err := putIfAbsentWithConflictRetry(ctx, backend, versionedKey, versionedJSON, "application/json"); err != nil {
			missingETag := errors.Is(err, ErrConditionalPutMissingETag)
			if (!errors.Is(err, ErrPreconditionFailed) || errors.Is(err, ErrConditionalRequestConflict)) && !missingETag {
				return "", fmt.Errorf("objstore: upload versioned manifest %q: %w", versionedKey, err)
			}
			if !hasGetter {
				if !missingETag {
					return "", fmt.Errorf("objstore: versioned manifest %q already exists and backend does not support Get verification: %w", versionedKey, err)
				}
			} else {
				existing, getErr := getter.Get(ctx, versionedKey)
				if getErr != nil {
					return "", fmt.Errorf("objstore: verify existing versioned manifest %q: %w", versionedKey, getErr)
				}
				if !bytes.Equal(existing, versionedJSON) {
					return "", fmt.Errorf("%w: versioned manifest %q already exists with different content", ErrPreconditionFailed, versionedKey)
				}
			}
		}
		newETag, err = backend.PutIfAbsent(ctx, pointerKey, versionedJSON, "application/json")
		if errors.Is(err, ErrConditionalPutMissingETag) {
			var recErr error
			newETag, recErr = recoverCommittedPointerETagWithGetter(ctx, authBackend, authGWE, pointerKey, versionedJSON)
			if recErr != nil {
				return "", fmt.Errorf("objstore: publish pointer manifest %q: %w: recover committed pointer ETag: %w", pointerKey, ErrConditionalPutMissingETag, recErr)
			}
			return newETag, nil
		}
		if err != nil {
			return "", fmt.Errorf("objstore: publish pointer manifest %q: %w", pointerKey, err)
		}
		return newETag, nil
	}

	if !hasGetter {
		return "", fmt.Errorf("objstore: PublishManifestConditional with expectedETag requires Get on authoritative backend for GC lease verification: %w", errors.ErrUnsupported)
	}
	var (
		curRaw  []byte
		curETag string
		getErr  error
	)
	curRaw, curETag, getErr = readAuthoritativeBytesWithETag(ctx, authBackend, authGWE, pointerKey, -1)
	if errors.Is(getErr, errors.ErrUnsupported) {
		curRaw, getErr = getter.Get(ctx, pointerKey)
		curETag = ""
	}
	if getErr != nil {
		if errors.Is(getErr, ErrNotFound) {
			return "", fmt.Errorf("objstore: pointer manifest %q does not exist: %w", pointerKey, ErrPreconditionFailed)
		}
		return "", fmt.Errorf("objstore: check pointer manifest %q GC lease: %w", pointerKey, getErr)
	}
	var curManifest SnapshotManifest
	if err := json.Unmarshal(curRaw, &curManifest); err != nil {
		return "", fmt.Errorf("objstore: parse pointer manifest %q: %w", pointerKey, err)
	}
	if err := validateManifest(&curManifest); err != nil {
		return "", fmt.Errorf("objstore: validate pointer manifest %q: %w", pointerKey, err)
	}
	now := time.Now().UTC()
	if leaseErr := checkActiveGCLease(&curManifest, now); leaseErr != nil {
		return "", leaseErr
	}
	if curETag != "" && !etagsMatch(curETag, expected) {
		return "", fmt.Errorf("objstore: pointer manifest %q ETag %s != expected %s: %w", pointerKey, curETag, expected, ErrPreconditionFailed)
	}

	baseGen := curManifest.GCGeneration
	if manifest.GCGeneration > baseGen {
		baseGen = manifest.GCGeneration
	}
	if baseGen == math.MaxUint64 {
		return "", errors.New("objstore: manifest gc_generation overflow")
	}
	nextGen := baseGen + 1
	ptrManifest := *manifest
	ptrManifest.GCGeneration = nextGen
	pointerJSON, err := marshalManifestJSON(&ptrManifest)
	if err != nil {
		return "", err
	}

	// Check whether the immutable versioned manifest already exists.
	existing, verGetErr := getter.Get(ctx, versionedKey)
	if verGetErr == nil {
		if !bytes.Equal(existing, versionedJSON) {
			return "", fmt.Errorf("%w: versioned manifest %q already exists with different content", ErrPreconditionFailed, versionedKey)
		}
		// Fast path: versioned manifest already exists with identical bytes.
		// Commit pointerKey directly via PutIfMatch without calling
		// PutIfAbsent(versionedKey), so any intervening GC fails this CAS cleanly.
		newETag, err = backend.PutIfMatch(ctx, pointerKey, pointerJSON, "application/json", expected)
		if errors.Is(err, ErrConditionalPutMissingETag) {
			var recErr error
			newETag, recErr = recoverCommittedPointerETagWithGetter(ctx, authBackend, authGWE, pointerKey, pointerJSON)
			if recErr != nil {
				return "", fmt.Errorf("objstore: publish pointer manifest %q: %w: recover committed pointer ETag: %w", pointerKey, ErrConditionalPutMissingETag, recErr)
			}
			return newETag, nil
		}
		if err != nil {
			return "", fmt.Errorf("objstore: publish pointer manifest %q: %w", pointerKey, err)
		}
		return newETag, nil
	}
	if !errors.Is(verGetErr, ErrNotFound) {
		return "", fmt.Errorf("objstore: check existing versioned manifest %q: %w", versionedKey, verGetErr)
	}

	// Fenced creation path: acquire a short CAS publish lease on pointerKey
	// BEFORE creating versionedKey so a publisher paused after the read-only
	// precheck can never recreate a GC-deleted manifest and concurrent GC is
	// blocked while the new versioned manifest is uploaded.
	leaseNow := time.Now().UTC()
	pubLeaseExpires := leaseNow.Add(defaultPublishLeaseTTL)
	if dl, hasDeadline := ctx.Deadline(); hasDeadline {
		if !dl.After(leaseNow) {
			if cerr := ctx.Err(); cerr != nil {
				return "", cerr
			}
			return "", context.DeadlineExceeded
		}
		if dl.Before(pubLeaseExpires) {
			pubLeaseExpires = dl.UTC()
		}
	}
	pubLeaseID := newPublishLeaseID(leaseNow)

	fencedCur := curManifest
	fencedCur.GCGeneration = nextGen
	fencedCur.GCLeaseID = pubLeaseID
	fencedCur.GCLeaseExpiresAtUTC = pubLeaseExpires.UTC().Format(time.RFC3339Nano)
	fencedCurJSON, err := marshalManifestJSON(&fencedCur)
	if err != nil {
		return "", err
	}

	unfencedCur := curManifest
	unfencedCur.GCGeneration = nextGen
	unfencedCur.GCLeaseID = ""
	unfencedCur.GCLeaseExpiresAtUTC = ""
	unfencedCurJSON, err := marshalManifestJSON(&unfencedCur)
	if err != nil {
		return "", err
	}

	pubFenceETag, err := backend.PutIfMatch(ctx, pointerKey, fencedCurJSON, "application/json", expected)
	if errors.Is(err, ErrConditionalPutMissingETag) {
		pubFenceETag, err = recoverCommittedPointerETagWithGetter(ctx, authBackend, authGWE, pointerKey, fencedCurJSON)
		if err != nil {
			cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			cleanupCommittedLease(cleanupCtx, backend, authBackend, authGWE, pointerKey, fencedCurJSON, unfencedCurJSON)
			cancel()
		}
	}
	if err != nil {
		return "", fmt.Errorf("objstore: acquire publish lease on %q: %w", pointerKey, err)
	}
	pubFenceETag = normalizeETag(pubFenceETag)
	if pubFenceETag == "" {
		return "", fmt.Errorf("objstore: acquire publish lease on %q returned empty ETag", pointerKey)
	}

	committed := false
	defer func() {
		if committed {
			return
		}
		releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		if _, relErr := backend.PutIfMatch(releaseCtx, pointerKey, unfencedCurJSON, "application/json", pubFenceETag); relErr != nil && !errors.Is(relErr, ErrConditionalPutMissingETag) && retErr == nil {
			retErr = fmt.Errorf("objstore: release publish lease on %q: %w", pointerKey, relErr)
		}
	}()

	if !time.Now().UTC().Before(pubLeaseExpires) {
		return "", fmt.Errorf("objstore: publish lease %q expired at %s before creating %q: %w", pubLeaseID, pubLeaseExpires.Format(time.RFC3339Nano), versionedKey, ErrPreconditionFailed)
	}
	putCtx, putCancel := context.WithDeadline(ctx, pubLeaseExpires)
	defer putCancel()
	if _, err := putIfAbsentWithConflictRetry(putCtx, backend, versionedKey, versionedJSON, "application/json"); err != nil {
		if (!errors.Is(err, ErrPreconditionFailed) || errors.Is(err, ErrConditionalRequestConflict)) && !errors.Is(err, ErrConditionalPutMissingETag) {
			return "", fmt.Errorf("objstore: upload versioned manifest %q: %w", versionedKey, err)
		}
		existing, getErr := getter.Get(putCtx, versionedKey)
		if getErr != nil {
			return "", fmt.Errorf("objstore: verify existing versioned manifest %q: %w", versionedKey, getErr)
		}
		if !bytes.Equal(existing, versionedJSON) {
			return "", fmt.Errorf("%w: versioned manifest %q already exists with different content", ErrPreconditionFailed, versionedKey)
		}
	}

	if !time.Now().UTC().Before(pubLeaseExpires) {
		return "", fmt.Errorf("objstore: publish lease %q expired at %s before committing %q: %w", pubLeaseID, pubLeaseExpires.Format(time.RFC3339Nano), pointerKey, ErrPreconditionFailed)
	}
	newETag, err = backend.PutIfMatch(ctx, pointerKey, pointerJSON, "application/json", pubFenceETag)
	if errors.Is(err, ErrConditionalPutMissingETag) {
		committed = true
		var recErr error
		newETag, recErr = recoverCommittedPointerETagWithGetter(ctx, authBackend, authGWE, pointerKey, pointerJSON)
		if recErr != nil {
			return "", fmt.Errorf("objstore: publish pointer manifest %q: %w: recover committed pointer ETag: %w", pointerKey, ErrConditionalPutMissingETag, recErr)
		}
		return newETag, nil
	}
	if err != nil {
		return "", fmt.Errorf("objstore: publish pointer manifest %q: %w", pointerKey, err)
	}
	committed = true
	return newETag, nil
}

// cleanupCommittedLease performs a bounded detached release of a lease whose
// acquiring CAS committed without returning an ETag when ETag recovery failed.
// It verifies exact fenced bytes and a strong ETag before issuing the unfenced
// CAS write.
func cleanupCommittedLease(cleanupCtx context.Context, cb ConditionalBackend, authBackend Backend, authGWE GetWithETagBackend, key string, fencedJSON, unfencedJSON []byte) {
	fenceETag, recErr := recoverCommittedPointerETagWithGetter(cleanupCtx, authBackend, authGWE, key, fencedJSON)
	if recErr != nil {
		return
	}
	_, _ = cb.PutIfMatch(cleanupCtx, key, unfencedJSON, "application/json", fenceETag)
}

var (
	getWithETagBackendType   = reflect.TypeOf((*GetWithETagBackend)(nil)).Elem()
	streamPutBackendType     = reflect.TypeOf((*StreamingPutBackend)(nil)).Elem()
	condStreamPutBackendType = reflect.TypeOf((*ConditionalStreamingPutBackend)(nil)).Elem()
	verifiedRangeBackendType = reflect.TypeOf((*VerifiedRangeBackend)(nil)).Elem()
)

// canUseUnroutedOptionalMethod reports whether the optional method set
// identified by ifaceType is safe to call directly on b without bypassing an
// opaque wrapper's overridden base key routing. It unwraps explicit
// transparent wrappers (such as meter.WrapBackend), allows built-in concrete
// backends, and otherwise returns false only when b anonymously embeds a field
// (directly or through nested anonymous structs) that implements ifaceType.
// Embedding base Backend alone cannot promote optional methods, so wrappers
// embedding base Backend and implementing ifaceType explicitly are allowed.
// Wrappers that embed a backend implementing ifaceType must opt into the
// corresponding explicit Routed* interface (or UnwrapTransparentBackend) even
// if they override the unrouted method, because Go reflection provides no
// spec-guaranteed way to distinguish explicit overrides from promoted methods.
func canUseUnroutedOptionalMethod(b Backend, ifaceType reflect.Type) bool {
	if b == nil {
		return false
	}
	cur := b
	for depth := 0; depth < maxBackendUnwrapDepth; depth++ {
		if cur == nil {
			return false
		}
		if t, isTransparent := cur.(interface{ UnwrapTransparentBackend() Backend }); isTransparent {
			next := t.UnwrapTransparentBackend()
			if next == nil {
				return false
			}
			cur = next
			continue
		}
		break
	}
	if _, stillTransparent := cur.(interface{ UnwrapTransparentBackend() Backend }); stillTransparent {
		return false
	}
	switch cur.(type) {
	case *HTTPBackend, *FSBackend, *MemoryBackend, *FailoverBackend:
		return true
	}
	v := reflect.ValueOf(cur)
	for v.Kind() == reflect.Pointer || v.Kind() == reflect.Interface {
		if v.IsNil() {
			return false
		}
		v = v.Elem()
	}
	if v.Kind() != reflect.Struct {
		return true
	}
	return !hasEmbeddedMethod(v.Type(), ifaceType, nil)
}

// supportsInventoryBoundedVerifyThroughTransparent reports whether b (after
// unwrapping any transparent forwarding wrappers such as meter.WrapBackend or
// authoritative failover primaries, without unwrapping opaque key-routing
// wrappers) exposes a routing-safe bounded verification capability accepted by
// verifyExistingObjectSHA256Mode.
func supportsInventoryBoundedVerifyThroughTransparent(b Backend) bool {
	return supportsInventoryBoundedVerifyWithSeen(b, nil, 0)
}

func supportsInventoryBoundedVerifyWithSeen(b Backend, seenFailover map[*FailoverBackend]struct{}, transparentDepth int) bool {
	if b == nil {
		return false
	}
	if fb, ok := b.(*FailoverBackend); ok {
		if fb == nil || fb.primary == nil {
			return false
		}
		if seenFailover == nil {
			seenFailover = make(map[*FailoverBackend]struct{})
		}
		if _, dup := seenFailover[fb]; dup {
			return false
		}
		seenFailover[fb] = struct{}{}
		return supportsInventoryBoundedVerifyWithSeen(fb.primary, seenFailover, 0)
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
			return supportsInventoryBoundedVerifyWithSeen(next, seenFailover, transparentDepth+1)
		}
		if leafSupportsInventoryBoundedVerify(b) {
			return true
		}
		next := uw.UnwrapTransparentBackend()
		if next == nil {
			return false
		}
		return supportsInventoryBoundedVerifyWithSeen(next, seenFailover, transparentDepth+1)
	}
	if leafSupportsInventoryBoundedVerify(b) {
		return true
	}
	if fb := embeddedFailoverBackend(b); fb != nil {
		return supportsInventoryBoundedVerifyWithSeen(fb, seenFailover, 0)
	}
	return false
}

func leafSupportsInventoryBoundedVerify(b Backend) bool {
	switch b.(type) {
	case *HTTPBackend, *FSBackend, *MemoryBackend:
		return true
	}
	if _, ok := b.(RoutedSinglePassVerifier); ok {
		return true
	}
	if _, ok := b.(RoutedStreamGetWithETagBackend); ok {
		return true
	}
	if _, ok := b.(RoutedVerifiedRangeBackend); ok {
		return true
	}
	if _, ok := isVerifiedRangeBackendForVerify(b); ok {
		return true
	}
	return false
}

func supportsConditionalStreamingPutThroughTransparent(b Backend) bool {
	cur := b
	for depth := 0; depth < maxBackendUnwrapDepth; depth++ {
		if cur == nil {
			return false
		}
		uw, ok := cur.(transparentBackendUnwrapper)
		if !ok {
			break
		}
		next := uw.UnwrapTransparentBackend()
		if next == nil {
			return false
		}
		cur = next
	}
	if _, stillTransparent := cur.(transparentBackendUnwrapper); stillTransparent {
		return false
	}
	if _, ok := cur.(RoutedConditionalStreamingPutBackend); ok {
		return true
	}
	if _, ok := cur.(ConditionalStreamingPutBackend); ok && canUseUnroutedOptionalMethod(cur, condStreamPutBackendType) {
		return true
	}
	return false
}

func canUseUnroutedFallbackGetter(g GetWithETagBackend) bool {
	if g == nil {
		return false
	}
	if b, ok := g.(Backend); ok {
		return canUseUnroutedOptionalMethod(b, getWithETagBackendType)
	}
	return true
}

func hasEmbeddedMethod(t reflect.Type, ifaceType reflect.Type, seen map[reflect.Type]struct{}) bool {
	if t.Kind() != reflect.Struct {
		return false
	}
	if seen == nil {
		seen = make(map[reflect.Type]struct{})
	}
	if _, dup := seen[t]; dup {
		return false
	}
	seen[t] = struct{}{}
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		if !f.Anonymous {
			continue
		}
		ft := f.Type
		if ft.Implements(ifaceType) || reflect.PointerTo(ft).Implements(ifaceType) {
			return true
		}
		for ft.Kind() == reflect.Pointer {
			ft = ft.Elem()
		}
		if ft.Kind() == reflect.Struct && hasEmbeddedMethod(ft, ifaceType, seen) {
			return true
		}
	}
	return false
}

// AuthoritativeETagCapabilityBackend may be implemented by transparent
// wrappers (such as objstore/meter) that expose routed ETag methods whose
// runtime support depends on their wrapped backend.
type AuthoritativeETagCapabilityBackend interface {
	SupportsAuthoritativeETagReads() bool
}

// canReadAuthoritativeWithETag reports whether b itself supports a route-safe
// authoritative bytes+ETag read, matching the exact dispatch of
// readAuthoritativeBytesWithETag on b.
func canReadAuthoritativeWithETag(b Backend) bool {
	if b == nil {
		return false
	}
	if capCheck, ok := b.(AuthoritativeETagCapabilityBackend); ok {
		return capCheck.SupportsAuthoritativeETagReads()
	}
	if _, ok := b.(RoutedGetWithETagBackend); ok {
		return true
	}
	if _, ok := b.(RoutedStreamGetWithETagBackend); ok {
		return true
	}
	if canUseUnroutedOptionalMethod(b, getWithETagBackendType) {
		_, ok := b.(GetWithETagBackend)
		return ok
	}
	return false
}

// readAuthoritativeBytesWithETag reads bytes and ETag from the authoritative
// primary backend while keeping opaque wrappers on their explicit routed
// methods. When maxBytes >= 0, bounded streaming reads are preferred over
// buffered reads and stop at maxBytes+1 bytes.
func readAuthoritativeBytesWithETag(ctx context.Context, b Backend, fallbackGetter GetWithETagBackend, key string, maxBytes int64) ([]byte, string, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, "", err
		}
	}
	ctx = withPrimaryOnlyReads(ctx)
	readStream := func(rc io.ReadCloser) ([]byte, error) {
		defer func() { _ = rc.Close() }()
		if maxBytes >= 0 {
			return readAllWithSizeHint(io.LimitReader(newCtxReader(ctx, rc), maxBytes+1), maxBytes)
		}
		return io.ReadAll(newCtxReader(ctx, rc))
	}
	if b == nil {
		if canUseUnroutedFallbackGetter(fallbackGetter) {
			return fallbackGetter.GetWithETag(ctx, key)
		}
		return nil, "", errors.ErrUnsupported
	}
	primary, didUnwrap, err := unwrapPrimaryForVerify(b)
	if err != nil {
		return nil, "", err
	}
	if didUnwrap {
		b = primary
	}
	tryStream := func() ([]byte, string, bool, error) {
		if rs, ok := b.(RoutedStreamGetWithETagBackend); ok {
			rc, etag, streamErr := rs.OpenGetWithETagRouted(ctx, key)
			if streamErr == nil {
				data, readErr := readStream(rc)
				return data, etag, true, readErr
			}
			if !errors.Is(streamErr, errors.ErrUnsupported) {
				return nil, "", true, streamErr
			}
		}
		if hb, ok := b.(*HTTPBackend); ok && maxBytes >= 0 {
			rc, etag, streamErr := hb.OpenGetWithETag(ctx, key)
			if streamErr != nil {
				return nil, "", true, streamErr
			}
			data, readErr := readStream(rc)
			return data, etag, true, readErr
		}
		return nil, "", false, nil
	}
	tryBuffered := func() ([]byte, string, bool, error) {
		if rgwe, ok := b.(RoutedGetWithETagBackend); ok {
			data, etag, readErr := rgwe.GetWithETagRouted(ctx, key)
			if !errors.Is(readErr, errors.ErrUnsupported) {
				return data, etag, true, readErr
			}
		}
		return nil, "", false, nil
	}
	if maxBytes >= 0 {
		if data, etag, handled, readErr := tryStream(); handled {
			return data, etag, readErr
		}
		if data, etag, handled, readErr := tryBuffered(); handled {
			return data, etag, readErr
		}
	} else {
		if data, etag, handled, readErr := tryBuffered(); handled {
			return data, etag, readErr
		}
		if data, etag, handled, readErr := tryStream(); handled {
			return data, etag, readErr
		}
	}
	if canUseUnroutedOptionalMethod(b, getWithETagBackendType) {
		if gwe, ok := b.(GetWithETagBackend); ok {
			return gwe.GetWithETag(ctx, key)
		}
	}
	if canUseUnroutedFallbackGetter(fallbackGetter) {
		return fallbackGetter.GetWithETag(ctx, key)
	}
	return nil, "", errors.ErrUnsupported
}

// recoverCommittedPointerETagWithGetter recovers a strong ETag after a
// conditional PUT committed (2xx) without returning an ETag header. It always
// reads from the authoritative primary backend (never a failover mirror),
// verifies exact byte equality against expectedBytes, and requires a strong
// ETag. When b lacks a built-in or routed ETag-bearing read interface,
// fallbackGetter (if route-safe) is used.
func recoverCommittedPointerETagWithGetter(ctx context.Context, b Backend, fallbackGetter GetWithETagBackend, key string, expectedBytes []byte) (string, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return "", err
		}
	}
	got, etag, readErr := readAuthoritativeBytesWithETag(ctx, b, fallbackGetter, key, int64(len(expectedBytes)))
	if readErr != nil {
		if errors.Is(readErr, errors.ErrUnsupported) {
			return "", fmt.Errorf("objstore: recover ETag for %q requires an authoritative ETag-bearing read: %w", key, ErrConditionalPutMissingETag)
		}
		return "", fmt.Errorf("objstore: recover ETag for %q: %w", key, readErr)
	}
	if !bytes.Equal(got, expectedBytes) {
		return "", fmt.Errorf("objstore: committed object %q changed before ETag recovery: %w", key, ErrPreconditionFailed)
	}
	etag = normalizeETag(etag)
	if !isStrongETag(etag) {
		return "", fmt.Errorf("objstore: recover ETag for %q returned non-strong ETag %q: %w", key, etag, ErrConditionalPutMissingETag)
	}
	return etag, nil
}

func validateManifest(m *SnapshotManifest) error {
	if m == nil {
		return errors.New("objstore: manifest is nil")
	}
	if m.SchemaVersion != SnapshotManifestSchemaVersion {
		return fmt.Errorf("objstore: unsupported manifest schema_version %d (want %d)", m.SchemaVersion, SnapshotManifestSchemaVersion)
	}
	if err := validateSnapshotID(m.SnapshotID); err != nil {
		return fmt.Errorf("objstore: manifest %w", err)
	}
	if m.ParentSnapshotID != "" {
		if err := validateSnapshotID(m.ParentSnapshotID); err != nil {
			return fmt.Errorf("objstore: manifest parent %w", err)
		}
		if m.ParentSnapshotID == m.SnapshotID {
			return fmt.Errorf("objstore: manifest parent_snapshot_id %q cannot equal snapshot_id", m.ParentSnapshotID)
		}
	}
	if _, err := validateSafeRelPath(m.MetaFile); err != nil {
		return fmt.Errorf("objstore: invalid manifest meta_file: %w", err)
	}
	if !isValidSHA256Hex(m.MetaSHA256) {
		return fmt.Errorf("objstore: invalid manifest meta_sha256 %q", m.MetaSHA256)
	}
	if m.MetaBytes <= 0 {
		return fmt.Errorf("objstore: invalid manifest meta_bytes %d", m.MetaBytes)
	}

	seenSeg := make(map[string]struct{}, len(m.RemoteSegments))
	for _, seg := range m.RemoteSegments {
		cleanRel, err := validateSafeRelPath(seg.Path)
		if err != nil || !isRemoteSegmentRelPath(cleanRel) {
			return fmt.Errorf("objstore: invalid remote segment path %q", seg.Path)
		}
		if _, dup := seenSeg[cleanRel]; dup {
			return fmt.Errorf("objstore: duplicate remote segment path %q", cleanRel)
		}
		seenSeg[cleanRel] = struct{}{}
		if _, err := cleanObjectKey(seg.ObjectKey); err != nil {
			return fmt.Errorf("objstore: invalid remote segment object_key %q: %w", seg.ObjectKey, err)
		}
		if seg.Bytes < 0 {
			return fmt.Errorf("objstore: negative remote segment size %d for %q", seg.Bytes, seg.Path)
		}
		if !isValidSHA256Hex(seg.SHA256) {
			return fmt.Errorf("objstore: invalid remote segment sha256 %q for %q", seg.SHA256, seg.Path)
		}
	}

	seenAsset := make(map[string]struct{}, len(m.RemoteColumnAssets))
	for _, asset := range m.RemoteColumnAssets {
		cleanRel, err := validateSafeRelPath(asset.Path)
		if err != nil || !strings.HasPrefix(cleanRel, "column_assets/") {
			return fmt.Errorf("objstore: invalid remote column asset path %q", asset.Path)
		}
		if _, dup := seenAsset[cleanRel]; dup {
			return fmt.Errorf("objstore: duplicate remote column asset path %q", cleanRel)
		}
		seenAsset[cleanRel] = struct{}{}
		if _, err := cleanObjectKey(asset.ObjectKey); err != nil {
			return fmt.Errorf("objstore: invalid remote column asset object_key %q: %w", asset.ObjectKey, err)
		}
		if asset.Bytes < 0 {
			return fmt.Errorf("objstore: negative remote column asset size %d for %q", asset.Bytes, asset.Path)
		}
		if !isValidSHA256Hex(asset.SHA256) {
			return fmt.Errorf("objstore: invalid remote column asset sha256 %q for %q", asset.SHA256, asset.Path)
		}
	}
	return nil
}

func readValidityMarker(dir string) (localValidityMarker, bool) {
	raw, err := os.ReadFile(filepath.Join(dir, validityMarkerFileName))
	if err != nil {
		return localValidityMarker{}, false
	}
	var marker localValidityMarker
	if err := json.Unmarshal(raw, &marker); err != nil {
		return localValidityMarker{}, false
	}
	return marker, true
}

func writeValidityMarker(dir string, marker localValidityMarker) error {
	raw, err := json.MarshalIndent(marker, "", "  ")
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	tmp, err := os.CreateTemp(dir, ".objstore-valid-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, filepath.Join(dir, validityMarkerFileName)); err != nil {
		return err
	}
	cleanup = false
	return nil
}

func unpackMetaTarZst(metaArchive []byte, dstDir string) error {
	return unpackMetaTarZstContext(context.Background(), metaArchive, dstDir)
}

func unpackMetaTarZstContext(ctx context.Context, metaArchive []byte, dstDir string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	return snapshotmeta.Unpack(ctx, metaArchive, dstDir, false, defaultMaxUnpackedMetaBytes, validateSafeRelPath)
}

func pathsOverlap(a, b string) bool {
	a = filepath.Clean(a)
	b = filepath.Clean(b)
	if a == b {
		return true
	}
	if rel, err := filepath.Rel(a, b); err == nil {
		if rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))) {
			return true
		}
	}
	if rel, err := filepath.Rel(b, a); err == nil {
		if rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))) {
			return true
		}
	}
	return false
}

func resolveExistingSymlinks(absPath string) string {
	return resolveExistingSymlinksDepth(absPath, 0)
}

func resolveExistingSymlinksDepth(absPath string, depth int) string {
	if depth > 16 {
		return filepath.Clean(absPath)
	}
	cur := filepath.Clean(absPath)
	var suffix []string
	for {
		if resolved, err := filepath.EvalSymlinks(cur); err == nil {
			for i := len(suffix) - 1; i >= 0; i-- {
				resolved = filepath.Join(resolved, suffix[i])
			}
			return filepath.Clean(resolved)
		}
		if linfo, lerr := os.Lstat(cur); lerr == nil && linfo.Mode()&os.ModeSymlink != 0 {
			if target, rerr := os.Readlink(cur); rerr == nil {
				if !filepath.IsAbs(target) {
					target = filepath.Join(filepath.Dir(cur), target)
				}
				for i := len(suffix) - 1; i >= 0; i-- {
					target = filepath.Join(target, suffix[i])
				}
				return resolveExistingSymlinksDepth(target, depth+1)
			}
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return filepath.Clean(absPath)
		}
		suffix = append(suffix, filepath.Base(cur))
		cur = parent
	}
}

func splitExistingPrefix(absPath string) (string, os.FileInfo, []string) {
	cur := filepath.Clean(absPath)
	var rev []string
	for {
		if info, err := os.Stat(cur); err == nil {
			rem := make([]string, len(rev))
			for i := range rev {
				rem[i] = rev[len(rev)-1-i]
			}
			return cur, info, rem
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return cur, nil, nil
		}
		rev = append(rev, filepath.Base(cur))
		cur = parent
	}
}

func toggleASCIICase(s string) (string, bool) {
	b := []byte(s)
	changed := false
	for i, c := range b {
		switch {
		case c >= 'a' && c <= 'z':
			b[i] = c - ('a' - 'A')
			changed = true
		case c >= 'A' && c <= 'Z':
			b[i] = c + ('a' - 'A')
			changed = true
		}
	}
	return string(b), changed
}

func isDirCaseInsensitive(dir string, info os.FileInfo) bool {
	if runtime.GOOS == "windows" {
		return true
	}
	cleanDir := filepath.Clean(dir)
	cur := cleanDir
	for {
		base := filepath.Base(cur)
		parent := filepath.Dir(cur)
		if parent == cur {
			break
		}
		if toggled, ok := toggleASCIICase(base); ok {
			curInfo := info
			if cur != cleanDir || curInfo == nil {
				var err error
				curInfo, err = os.Stat(cur)
				if err != nil {
					cur = parent
					continue
				}
			}
			toggledInfo, err := os.Stat(filepath.Join(parent, toggled))
			if err == nil && os.SameFile(curInfo, toggledInfo) {
				return true
			}
			return false
		}
		cur = parent
	}
	return runtime.GOOS == "darwin"
}

func hasSameFileAncestor(path string, targetInfo os.FileInfo) bool {
	if targetInfo == nil {
		return false
	}
	cur := filepath.Clean(path)
	for {
		if info, err := os.Stat(cur); err == nil && os.SameFile(info, targetInfo) {
			return true
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return false
		}
		cur = parent
	}
}

func pathComponentsPrefixOverlap(a, b []string, caseInsensitive bool) bool {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	for i := 0; i < n; i++ {
		if caseInsensitive {
			if !strings.EqualFold(a[i], b[i]) {
				return false
			}
		} else if a[i] != b[i] {
			return false
		}
	}
	return true
}

func pathsOverlapOnFS(a, b string) bool {
	if pathsOverlap(a, b) {
		return true
	}
	ancA, infoA, remA := splitExistingPrefix(a)
	ancB, infoB, remB := splitExistingPrefix(b)
	if infoA == nil || infoB == nil {
		return false
	}
	if len(remA) == 0 && hasSameFileAncestor(ancB, infoA) {
		return true
	}
	if len(remB) == 0 && hasSameFileAncestor(ancA, infoB) {
		return true
	}
	if os.SameFile(infoA, infoB) {
		return pathComponentsPrefixOverlap(remA, remB, isDirCaseInsensitive(ancA, infoA))
	}
	return false
}

func validateMetaCacheDirNonOverlap(cleanLocalDir, cleanMetaCacheDir string) error {
	absLocal, err := filepath.Abs(cleanLocalDir)
	if err != nil {
		return fmt.Errorf("objstore: resolve localIndexDir %q: %w", cleanLocalDir, err)
	}
	absMeta, err := filepath.Abs(cleanMetaCacheDir)
	if err != nil {
		return fmt.Errorf("objstore: resolve MetaCacheDir %q: %w", cleanMetaCacheDir, err)
	}
	absArchives := filepath.Join(absMeta, "archives")
	resolvedLocal := resolveExistingSymlinks(absLocal)
	resolvedMeta := resolveExistingSymlinks(absMeta)
	resolvedArchives := resolveExistingSymlinks(absArchives)
	if pathsOverlapOnFS(absLocal, absMeta) ||
		pathsOverlapOnFS(resolvedLocal, resolvedMeta) ||
		pathsOverlapOnFS(absLocal, absArchives) ||
		pathsOverlapOnFS(resolvedLocal, resolvedArchives) {
		return fmt.Errorf("objstore: MetaCacheDir %q must not overlap localIndexDir %q", cleanMetaCacheDir, cleanLocalDir)
	}
	return nil
}

func maxMetaCacheArchiveBytesForMaxInt(maxInt int64) int64 {
	if maxInt <= 1 {
		return 0
	}
	limit := defaultMaxUnpackedMetaBytes
	if nativeLimit := maxInt - 1; nativeLimit < limit {
		limit = nativeLimit
	}
	return limit
}

func maxMetaCacheArchiveBytes() int64 {
	return maxMetaCacheArchiveBytesForMaxInt(int64(math.MaxInt))
}

func parseSHA256Hex(s string) ([32]byte, bool) {
	var out [32]byte
	if !isValidSHA256Hex(s) {
		return out, false
	}
	n, err := hex.Decode(out[:], []byte(s))
	if err != nil || n != len(out) {
		return out, false
	}
	return out, true
}

func readVerifiedMetaCacheEntry(cachePath string, wantSHA [32]byte, wantBytes int64) ([]byte, bool) {
	if wantBytes < 0 || wantBytes > maxMetaCacheArchiveBytes() {
		return nil, false
	}
	f, info, err := openRegularNoBlock(cachePath)
	if err != nil {
		return nil, false
	}
	defer func() { _ = f.Close() }()

	if info == nil || !info.Mode().IsRegular() || info.Size() != wantBytes {
		return nil, false
	}

	// Read at most wantBytes+1 bytes so concurrent growth past wantBytes is
	// rejected without unbounded memory allocation.
	buf := make([]byte, int(wantBytes)+1)
	n, err := io.ReadFull(io.LimitReader(f, wantBytes+1), buf)
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return nil, false
	}
	if int64(n) != wantBytes {
		return nil, false
	}
	raw := buf[:n:n]
	if sha256.Sum256(raw) != wantSHA {
		return nil, false
	}
	return raw, true
}

func loadOrFetchMetaArchive(ctx context.Context, backend Backend, metaFullKey string, wantMetaBytes int64, wantMetaSHA, cleanMetaCacheDir string) ([]byte, error) {
	maxArchiveBytes := maxMetaCacheArchiveBytes()
	if wantMetaBytes <= 0 || wantMetaBytes > maxArchiveBytes {
		return nil, fmt.Errorf("objstore: metadata archive size %d exceeds supported limit %d", wantMetaBytes, maxArchiveBytes)
	}
	var (
		archivesDir string
		cachePath   string
		wantSHA     [32]byte
	)
	if cleanMetaCacheDir != "" {
		var ok bool
		wantSHA, ok = parseSHA256Hex(wantMetaSHA)
		if !ok {
			return nil, fmt.Errorf("objstore: invalid metadata archive sha256 %q", wantMetaSHA)
		}
		archivesDir = filepath.Join(cleanMetaCacheDir, "archives")
		cachePath = filepath.Join(archivesDir, wantMetaSHA+".tar.zst")

		if raw, hit := readVerifiedMetaCacheEntry(cachePath, wantSHA, wantMetaBytes); hit {
			return raw, nil
		}
	}

	metaRaw, err := backend.Get(ctx, metaFullKey)
	if err != nil {
		return nil, fmt.Errorf("objstore: fetch metadata archive %q: %w", metaFullKey, err)
	}
	if int64(len(metaRaw)) != wantMetaBytes {
		return nil, fmt.Errorf("objstore: metadata archive size mismatch: got %d want %d", len(metaRaw), wantMetaBytes)
	}
	gotMetaSHA := sha256HexBytes(metaRaw)
	if gotMetaSHA != wantMetaSHA {
		return nil, fmt.Errorf("objstore: metadata archive sha256 mismatch: got %s want %s", gotMetaSHA, wantMetaSHA)
	}

	if cachePath != "" {
		if err := storeVerifiedMetaArchive(archivesDir, cachePath, metaRaw, wantMetaBytes, wantSHA); err != nil {
			return nil, err
		}
	}
	return metaRaw, nil
}

func storeVerifiedMetaArchive(archivesDir, cachePath string, metaRaw []byte, wantMetaBytes int64, wantSHA [32]byte) error {
	if err := os.MkdirAll(archivesDir, 0o700); err != nil {
		return fmt.Errorf("objstore: ensure meta cache archives dir %q: %w", archivesDir, err)
	}
	tmp, err := os.CreateTemp(archivesDir, ".meta-stage-*")
	if err != nil {
		return fmt.Errorf("objstore: create meta cache temp file in %q: %w", archivesDir, err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := tmp.Write(metaRaw); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("objstore: write meta cache temp file %q: %w", tmpPath, err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("objstore: close meta cache temp file %q: %w", tmpPath, err)
	}
	if err := replaceFSObject(tmpPath, cachePath); err != nil {
		if _, ok := readVerifiedMetaCacheEntry(cachePath, wantSHA, wantMetaBytes); ok {
			return nil
		}
		return fmt.Errorf("objstore: install meta cache file %q: %w", cachePath, err)
	}
	cleanup = false
	return nil
}

type preparedRemoteOpen struct {
	cleanDir           string
	manifest           *SnapshotManifest
	marker             localValidityMarker
	needsMarker        bool
	ramCache           *SharedRangeBlockCache
	diskCache          *DiskRangeBlockCache
	readers            []*CachedRangeReaderAt
	columnAssetReaders map[string]*CachedRangeReaderAt
	backend            Backend
	prefix             string
	readerOpts         RangeReaderOptions
	manifestReplica    string
	dbOpts             treedb.Options
}

func (p *preparedRemoteOpen) closeReaders() {
	for _, r := range p.readers {
		if r != nil {
			_ = r.Close()
		}
	}
}

func prepareRemoteSnapshot(ctx context.Context, localIndexDir string, backend Backend, prefix string, opts OpenOptions, hybrid bool) (*preparedRemoteOpen, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(localIndexDir) == "" {
		return nil, errors.New("objstore: localIndexDir is empty")
	}
	if backend == nil {
		return nil, errors.New("objstore: backend is nil")
	}

	cleanLocalDir := filepath.Clean(localIndexDir)
	cleanMetaCacheDir := ""
	if strings.TrimSpace(opts.MetaCacheDir) != "" {
		cleanMetaCacheDir = filepath.Clean(opts.MetaCacheDir)
		if err := validateMetaCacheDirNonOverlap(cleanLocalDir, cleanMetaCacheDir); err != nil {
			return nil, err
		}
	}
	manifestRelKey := strings.TrimSpace(opts.ManifestKey)
	if manifestRelKey == "" {
		manifestRelKey = DefaultManifestFileName
	}
	manifestFullKey := joinPrefixKey(prefix, manifestRelKey)
	manifestRec := &replicaPathRecorder{}
	manifestRaw, err := backend.Get(withReplicaPathRecorder(ctx, manifestRec), manifestFullKey)
	if err != nil {
		return nil, fmt.Errorf("objstore: fetch manifest %q: %w", manifestFullKey, err)
	}
	manifestSHA := sha256HexBytes(manifestRaw)

	var manifest SnapshotManifest
	if err := json.Unmarshal(manifestRaw, &manifest); err != nil {
		return nil, fmt.Errorf("objstore: parse manifest %q: %w", manifestFullKey, err)
	}
	if err := validateManifest(&manifest); err != nil {
		return nil, err
	}
	wantMetaSHA := strings.ToLower(strings.TrimSpace(manifest.MetaSHA256))
	wantMarker := localValidityMarker{
		SnapshotID:     manifest.SnapshotID,
		MetaSHA256:     wantMetaSHA,
		ManifestSHA256: manifestSHA,
		RemoteBacked:   true,
		Hybrid:         hybrid,
	}
	if hybrid {
		if len(manifest.RemoteSegments) > 0 {
			wantMarker.RemoteSegments = make([]RemoteObjectRef, 0, len(manifest.RemoteSegments))
			for _, seg := range manifest.RemoteSegments {
				wantMarker.RemoteSegments = append(wantMarker.RemoteSegments, RemoteObjectRef{
					Path:      seg.Path,
					ObjectKey: seg.ObjectKey,
					Bytes:     seg.Bytes,
					SHA256:    strings.ToLower(strings.TrimSpace(seg.SHA256)),
				})
			}
			sort.Slice(wantMarker.RemoteSegments, func(i, j int) bool {
				return wantMarker.RemoteSegments[i].Path < wantMarker.RemoteSegments[j].Path
			})
		}
		if len(manifest.RemoteColumnAssets) > 0 {
			wantMarker.RemoteColumnAssets = make([]RemoteObjectRef, 0, len(manifest.RemoteColumnAssets))
			for _, asset := range manifest.RemoteColumnAssets {
				wantMarker.RemoteColumnAssets = append(wantMarker.RemoteColumnAssets, RemoteObjectRef{
					Path:      asset.Path,
					ObjectKey: asset.ObjectKey,
					Bytes:     asset.Bytes,
					SHA256:    strings.ToLower(strings.TrimSpace(asset.SHA256)),
				})
			}
			sort.Slice(wantMarker.RemoteColumnAssets, func(i, j int) bool {
				return wantMarker.RemoteColumnAssets[i].Path < wantMarker.RemoteColumnAssets[j].Path
			})
		}
	}

	reusable := false
	needsMarker := true
	if existing, ok := readValidityMarker(cleanLocalDir); ok {
		sameSnapshot := existing.SnapshotID == wantMarker.SnapshotID &&
			strings.EqualFold(existing.MetaSHA256, wantMarker.MetaSHA256) &&
			strings.EqualFold(existing.ManifestSHA256, wantMarker.ManifestSHA256)
		if hybrid {
			if existing.Hybrid {
				if !sameSnapshot {
					return nil, fmt.Errorf("objstore: hybrid localDir %q already initialized for snapshot %q (cannot overwrite with %q)", cleanLocalDir, existing.SnapshotID, wantMarker.SnapshotID)
				}
				reusable = true
				needsMarker = !existing.RemoteBacked
			} else if sameSnapshot {
				// Upgrade an already-hydrated read-only snapshot directory to hybrid mode.
				reusable = true
				needsMarker = true
			}
		} else {
			if existing.Hybrid {
				return nil, fmt.Errorf("objstore: localIndexDir %q contains hybrid read-write state for snapshot %q (cannot open read-only in place)", cleanLocalDir, existing.SnapshotID)
			}
			if sameSnapshot {
				reusable = true
				needsMarker = !existing.RemoteBacked
			}
		}
	}

	if !reusable {
		// Remove any stale validity marker before staging new metadata.
		_ = os.Remove(filepath.Join(cleanLocalDir, validityMarkerFileName))

		metaFullKey := joinPrefixKey(prefix, manifest.MetaFile)
		metaRaw, err := loadOrFetchMetaArchive(ctx, backend, metaFullKey, manifest.MetaBytes, wantMetaSHA, cleanMetaCacheDir)
		if err != nil {
			return nil, err
		}

		parentDir := filepath.Dir(cleanLocalDir)
		if err := os.MkdirAll(parentDir, 0o755); err != nil {
			return nil, fmt.Errorf("objstore: ensure parent dir %q: %w", parentDir, err)
		}
		stageDir, err := os.MkdirTemp(parentDir, ".objstore-stage-*")
		if err != nil {
			return nil, fmt.Errorf("objstore: create staging dir: %w", err)
		}
		cleanupStage := true
		defer func() {
			if cleanupStage {
				_ = os.RemoveAll(stageDir)
			}
		}()

		if err := unpackMetaTarZstContext(ctx, metaRaw, stageDir); err != nil {
			return nil, err
		}

		remotePathSet := make(map[string]struct{}, len(manifest.RemoteSegments)+len(manifest.RemoteColumnAssets))
		for _, seg := range manifest.RemoteSegments {
			remotePathSet[seg.Path] = struct{}{}
		}
		for _, asset := range manifest.RemoteColumnAssets {
			remotePathSet[asset.Path] = struct{}{}
		}
		if err := db.RebindDurableRootSnapshotLayoutWithRemotePathsV1(ctx, stageDir, "", remotePathSet); err != nil {
			return nil, fmt.Errorf("objstore: rebind durable-root snapshot layout: %w", err)
		}

		// Replace cleanLocalDir with staged directory (validity marker is NOT written yet).
		if err := os.RemoveAll(cleanLocalDir); err != nil {
			return nil, fmt.Errorf("objstore: remove stale localIndexDir %q: %w", cleanLocalDir, err)
		}
		if err := os.Rename(stageDir, cleanLocalDir); err != nil {
			return nil, fmt.Errorf("objstore: install staged index dir %q: %w", cleanLocalDir, err)
		}
		cleanupStage = false
	}

	var (
		ramCache  *SharedRangeBlockCache
		diskCache *DiskRangeBlockCache
	)
	if !opts.DisableDataCache {
		ramCache = opts.RAMCache
		if ramCache == nil {
			ramCache = NewSharedRangeBlockCache(opts.RAMCacheBytes)
		}
		diskCache = opts.DiskCache
	}
	blockSize := opts.BlockSize
	if blockSize <= 0 {
		blockSize = manifest.BlockSize
	}
	if blockSize <= 0 {
		blockSize = DefaultBlockSize
	}

	baseReaderOpts := RangeReaderOptions{
		BlockSize:                     blockSize,
		PrefetchBlocks:                opts.PrefetchBlocks,
		PrefetchConcurrency:           opts.PrefetchConcurrency,
		RAMCache:                      ramCache,
		DiskCache:                     diskCache,
		DisableDataCache:              opts.DisableDataCache,
		AllowRepeatedFullObjectVerify: opts.AllowRepeatedFullObjectVerify,
	}

	readers := make([]*CachedRangeReaderAt, 0, len(manifest.RemoteSegments)+len(manifest.RemoteColumnAssets))
	columnAssetReaders := make(map[string]*CachedRangeReaderAt, len(manifest.RemoteColumnAssets))
	remoteSegs := make([]treedb.RemoteValueLogSegment, 0, len(manifest.RemoteSegments))
	remoteColAssets := make([]treedb.RemoteColumnAsset, 0, len(manifest.RemoteColumnAssets))

	closeAll := func() {
		for _, r := range readers {
			if r != nil {
				_ = r.Close()
			}
		}
	}

	for _, seg := range manifest.RemoteSegments {
		segOpts := baseReaderOpts
		segOpts.ETag = seg.ETag
		rd, err := newCachedRangeReaderAtWithReplicaPin(backend, joinPrefixKey(prefix, seg.ObjectKey), seg.SHA256, seg.Bytes, segOpts, manifestRec.path)
		if err != nil {
			closeAll()
			return nil, fmt.Errorf("objstore: create reader for segment %q: %w", seg.Path, err)
		}
		readers = append(readers, rd)
		remoteSegs = append(remoteSegs, treedb.RemoteValueLogSegment{
			Path:   seg.Path,
			Size:   seg.Bytes,
			Reader: rd,
			Closer: rd,
		})
	}

	for _, asset := range manifest.RemoteColumnAssets {
		assetOpts := baseReaderOpts
		assetOpts.ETag = asset.ETag
		rd, err := newCachedRangeReaderAtWithReplicaPin(backend, joinPrefixKey(prefix, asset.ObjectKey), asset.SHA256, asset.Bytes, assetOpts, manifestRec.path)
		if err != nil {
			closeAll()
			return nil, fmt.Errorf("objstore: create reader for column asset %q: %w", asset.Path, err)
		}
		readers = append(readers, rd)
		if cleanRel, relErr := validateSafeRelPath(asset.Path); relErr == nil {
			columnAssetReaders[cleanRel] = rd
		}
		remoteColAssets = append(remoteColAssets, treedb.RemoteColumnAsset{
			Path:   asset.Path,
			Size:   asset.Bytes,
			Reader: rd,
			Closer: rd,
		})
	}

	var dbOpts treedb.Options
	if opts.DBOptions != nil {
		dbOpts = *opts.DBOptions
	}
	dbOpts.Dir = cleanLocalDir
	if hybrid {
		dbOpts.ReadOnly = false
		dbOpts.ValueLog.AllowHybridRemoteReadWrite = true
	} else {
		dbOpts.ReadOnly = true
	}
	dbOpts.ValueLog.RemoteSegments = remoteSegs
	dbOpts.RemoteColumnAssets = remoteColAssets

	return &preparedRemoteOpen{
		cleanDir:           cleanLocalDir,
		manifest:           &manifest,
		marker:             wantMarker,
		needsMarker:        needsMarker,
		ramCache:           ramCache,
		diskCache:          diskCache,
		readers:            readers,
		columnAssetReaders: columnAssetReaders,
		backend:            backend,
		prefix:             prefix,
		readerOpts:         baseReaderOpts,
		manifestReplica:    manifestRec.path,
		dbOpts:             dbOpts,
	}, nil
}

// OpenRemoteSnapshot downloads and verifies the snapshot metadata archive,
// rebinds durable-root identities with remote paths, wires both
// Options.ValueLog.RemoteSegments and Options.RemoteColumnAssets into
// treedb.Open(dbOpts), and writes the local validity marker ONLY after
// treedb.Open succeeds.
func OpenRemoteSnapshot(ctx context.Context, localIndexDir string, backend Backend, prefix string, opts OpenOptions) (*RemoteHandle, error) {
	prep, err := prepareRemoteSnapshot(ctx, localIndexDir, backend, prefix, opts, false)
	if err != nil {
		return nil, err
	}

	openedDB, err := treedb.Open(prep.dbOpts)
	if err != nil {
		prep.closeReaders()
		_ = os.Remove(filepath.Join(prep.cleanDir, validityMarkerFileName))
		return nil, fmt.Errorf("objstore: open remote snapshot: %w", err)
	}

	if prep.needsMarker {
		if err := writeValidityMarker(prep.cleanDir, prep.marker); err != nil {
			_ = openedDB.Close()
			prep.closeReaders()
			return nil, fmt.Errorf("objstore: write local validity marker: %w", err)
		}
	}

	return &RemoteHandle{
		DB:                 openedDB,
		Manifest:           prep.manifest,
		RAMCache:           prep.ramCache,
		DiskCache:          prep.diskCache,
		Readers:            prep.readers,
		LocalDir:           prep.cleanDir,
		columnAssetReaders: prep.columnAssetReaders,
		backend:            prep.backend,
		prefix:             prep.prefix,
		readerOpts:         prep.readerOpts,
		manifestReplica:    prep.manifestReplica,
	}, nil
}

// OpenHybridSnapshot hydrates manifest/root snapshot metadata into localDir,
// mounts remote immutable .log and .tca assets read-only via the shared RAM and
// optional disk range caches, and opens TreeDB in hybrid read-write mode
// (ReadOnly=false, ValueLog.AllowHybridRemoteReadWrite=true) so hot local writes
// persist in localDir while cold reads stream from object storage. Reopening
// localDir against the same snapshot preserves all local hot writes and WAL
// state; attempting to open a different snapshot into an already-initialized
// hybrid localDir fails closed without overwriting local data.
func OpenHybridSnapshot(ctx context.Context, localDir string, backend Backend, prefix string, opts OpenOptions) (*RemoteHandle, error) {
	prep, err := prepareRemoteSnapshot(ctx, localDir, backend, prefix, opts, true)
	if err != nil {
		return nil, err
	}

	openedDB, err := treedb.Open(prep.dbOpts)
	if err != nil {
		prep.closeReaders()
		if prep.needsMarker {
			_ = os.Remove(filepath.Join(prep.cleanDir, validityMarkerFileName))
		}
		return nil, fmt.Errorf("objstore: open hybrid snapshot: %w", err)
	}

	if prep.needsMarker {
		if err := writeValidityMarker(prep.cleanDir, prep.marker); err != nil {
			_ = openedDB.Close()
			prep.closeReaders()
			return nil, fmt.Errorf("objstore: write local validity marker: %w", err)
		}
	}

	return &RemoteHandle{
		DB:                 openedDB,
		Manifest:           prep.manifest,
		RAMCache:           prep.ramCache,
		DiskCache:          prep.diskCache,
		Readers:            prep.readers,
		LocalDir:           prep.cleanDir,
		columnAssetReaders: prep.columnAssetReaders,
		backend:            prep.backend,
		prefix:             prep.prefix,
		readerOpts:         prep.readerOpts,
		manifestReplica:    prep.manifestReplica,
	}, nil
}

// OpenRemoteBackend opens a read-only *db.DB backend (for direct
// TreeDB/collections consumers such as collections.NewCollectionManager) using
// the exact same manifest verification, durable-root rebind, RemoteSegments +
// RemoteColumnAssets wiring, and post-Open validity marker logic as
// OpenRemoteSnapshot.
func OpenRemoteBackend(ctx context.Context, localIndexDir string, backend Backend, prefix string, opts OpenOptions) (*RemoteBackendHandle, error) {
	prep, err := prepareRemoteSnapshot(ctx, localIndexDir, backend, prefix, opts, false)
	if err != nil {
		return nil, err
	}

	openedBackend, closeFn, err := treedb.OpenBackend(prep.dbOpts)
	if err != nil {
		prep.closeReaders()
		_ = os.Remove(filepath.Join(prep.cleanDir, validityMarkerFileName))
		return nil, fmt.Errorf("objstore: open remote backend snapshot: %w", err)
	}

	if prep.needsMarker {
		if err := writeValidityMarker(prep.cleanDir, prep.marker); err != nil {
			_ = closeFn()
			prep.closeReaders()
			return nil, fmt.Errorf("objstore: write local validity marker: %w", err)
		}
	}

	return &RemoteBackendHandle{
		Backend:            openedBackend,
		Manifest:           prep.manifest,
		RAMCache:           prep.ramCache,
		DiskCache:          prep.diskCache,
		Readers:            prep.readers,
		LocalDir:           prep.cleanDir,
		closeFn:            closeFn,
		columnAssetReaders: prep.columnAssetReaders,
		storageBackend:     prep.backend,
		prefix:             prep.prefix,
		readerOpts:         prep.readerOpts,
		manifestReplica:    prep.manifestReplica,
	}, nil
}
