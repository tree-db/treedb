// Package objstore provides zero-dependency object-storage backends,
// content-addressed HTTP 206 Range block caching, and atomic SnapshotManifest
// publish/open helpers for read-only remote TreeDB snapshots.
package objstore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"

	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"

	"strings"
	"sync"

	"treedb.dev/internal/rangehttp"
)

var (
	// ErrNotFound is returned when an object key does not exist in the backend.
	ErrNotFound = errors.New("objstore: object not found")
	// ErrRemoteSnapshotStale is returned when a remote range read observes a
	// mutated, truncated, missing, or mismatched remote object (e.g. HTTP 404,
	// HTTP 416, Content-Range total-size mismatch, or ETag drift).
	ErrRemoteSnapshotStale = rangehttp.ErrStale
	// ErrRangeUnavailable identifies repeated server failures.
	ErrRangeUnavailable = rangehttp.ErrUnavailable
)

// ObjectMeta describes metadata returned by Backend.Stat.
type ObjectMeta struct {
	Size int64
	ETag string
}

// RangeResponse carries verified byte-range data and metadata returned by
// VerifiedRangeBackend.GetRangeVerified.
type RangeResponse struct {
	Data      []byte
	TotalSize int64
	ETag      string
}

// Backend is a minimal object-storage interface implemented without external
// cloud SDK dependencies.
type Backend interface {
	// Put durably stores data at key. Returning nil guarantees the object is
	// committed and immediately readable via Get, GetRange, and Stat; async or
	// queued responses (such as HTTP 202 Accepted) must return an error.
	Put(ctx context.Context, key string, data []byte, contentType string) error
	Get(ctx context.Context, key string) ([]byte, error)
	// GetRange returns up to length bytes starting at offset. If offset+length
	// extends past EOF, implementations clamp the returned slice to EOF
	// (matching HTTP Range, FSBackend, and MemoryBackend semantics).
	GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error)
	Stat(ctx context.Context, key string) (ObjectMeta, error)
}

// VerifiedRangeBackend is an optional Backend extension that verifies total
// object size and ETag consistency before returning range bytes.
type VerifiedRangeBackend interface {
	GetRangeVerified(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (RangeResponse, error)
}

func cleanObjectKey(key string) (string, error) {
	trimmed := strings.TrimSpace(strings.ReplaceAll(key, "\\", "/"))
	trimmed = strings.TrimPrefix(trimmed, "/")
	if trimmed == "" {
		return "", errors.New("objstore: empty object key")
	}
	cleaned := path.Clean(trimmed)
	if cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, "../") || strings.Contains(cleaned, "/../") || strings.HasPrefix(cleaned, "/") {
		return "", fmt.Errorf("objstore: invalid object key %q", key)
	}
	return cleaned, nil
}

// HTTPBackend implements Backend and VerifiedRangeBackend over plain HTTP/1.1
// or HTTP/2 using net/http. Callers can supply authentication headers (such as
// Bearer tokens or SigV4 middleware via a custom http.RoundTripper) without
// pulling external cloud SDKs into go.mod.
type HTTPBackend struct {
	BaseURL string
	Client  *http.Client
	Headers map[string]string
}

// NewHTTPBackend constructs an HTTPBackend rooted at baseURL.
func NewHTTPBackend(baseURL string, client *http.Client, headers map[string]string) *HTTPBackend {
	if client == nil {
		client = http.DefaultClient
	}
	var hdrCopy map[string]string
	if len(headers) > 0 {
		hdrCopy = make(map[string]string, len(headers))
		for k, v := range headers {
			hdrCopy[k] = v
		}
	}
	return &HTTPBackend{
		BaseURL: strings.TrimRight(strings.TrimSpace(baseURL), "/"),
		Client:  client,
		Headers: hdrCopy,
	}
}

func (b *HTTPBackend) httpClient() *http.Client {
	base := http.DefaultClient
	if b != nil && b.Client != nil {
		base = b.Client
	}
	if b == nil || len(b.Headers) == 0 || strings.TrimSpace(b.BaseURL) == "" {
		return base
	}
	cloned := *base
	checkRedirect, err := sameOriginRedirectCheck(b.BaseURL, cloned.CheckRedirect)
	if err != nil {
		cloned.CheckRedirect = func(*http.Request, []*http.Request) error {
			return err
		}
		return &cloned
	}
	cloned.CheckRedirect = checkRedirect
	return &cloned
}

func (b *HTTPBackend) resolveURL(key string) (string, error) {
	if b == nil || strings.TrimSpace(b.BaseURL) == "" {
		return "", errors.New("objstore: HTTPBackend BaseURL is empty")
	}
	cleaned, err := cleanObjectKey(key)
	if err != nil {
		return "", err
	}
	parts := strings.Split(cleaned, "/")
	for i, part := range parts {
		parts[i] = url.PathEscape(part)
	}
	return strings.TrimRight(b.BaseURL, "/") + "/" + strings.Join(parts, "/"), nil
}

func (b *HTTPBackend) applyHeaders(req *http.Request) {
	for k, v := range b.Headers {
		req.Header.Set(k, v)
	}
}

// Put uploads data to key using HTTP PUT.
func (b *HTTPBackend) Put(ctx context.Context, key string, data []byte, contentType string) error {
	_, err := b.putBytes(ctx, key, data, contentType, "", "")
	return err
}

// Delete removes key from the HTTP backend using HTTP DELETE. HTTP 200, 204,
// and 404 are treated as success for idempotent garbage-collection cleanup.
func (b *HTTPBackend) Delete(ctx context.Context, key string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	u, err := b.resolveURL(key)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, u, nil)
	if err != nil {
		return err
	}
	b.applyHeaders(req)
	resp, err := b.mutationHTTPClient(http.MethodDelete).Do(req)
	if err != nil {
		return err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()
	if resp.Request != nil && resp.Request.Method != http.MethodDelete {
		return fmt.Errorf("objstore: DELETE %q unexpectedly redirected to %s (status %d)", key, resp.Request.Method, resp.StatusCode)
	}
	if resp.StatusCode == http.StatusNotFound || (resp.StatusCode >= 200 && resp.StatusCode < 300) {
		return nil
	}
	return fmt.Errorf("objstore: DELETE %q failed with status %d", key, resp.StatusCode)
}

// GetWithETagBackend is an optional Backend extension implemented by backends
// that return an object's bytes and ETag coherently from a single read
// operation, eliminating Stat -> Get -> Stat ABA windows.
type GetWithETagBackend interface {
	GetWithETag(ctx context.Context, key string) (data []byte, etag string, err error)
}

// Get downloads the full object at key.
func (b *HTTPBackend) Get(ctx context.Context, key string) ([]byte, error) {
	data, _, err := b.GetWithETag(ctx, key)
	return data, err
}

// GetWithETag downloads key and returns its bytes together with the normalized
// ETag header from the same HTTP GET response.
func (b *HTTPBackend) GetWithETag(ctx context.Context, key string) ([]byte, string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	u, err := b.resolveURL(key)
	if err != nil {
		return nil, "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, "", err
	}
	b.applyHeaders(req)
	req.Header.Set("Accept-Encoding", "identity")
	resp, err := b.httpClient().Do(req)
	if err != nil {
		return nil, "", err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()
	if resp.StatusCode == http.StatusNotFound {
		return nil, "", fmt.Errorf("%w: %s", ErrNotFound, key)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, "", fmt.Errorf("objstore: GET %q failed with status %d", key, resp.StatusCode)
	}
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, "", err
	}
	return data, normalizeETag(resp.Header.Get("ETag")), nil
}

type rawNonIdentityContextKey struct{}

func withRawNonIdentityEncoding(ctx context.Context, allow bool) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, rawNonIdentityContextKey{}, allow)
}

func rawNonIdentityEncodingAllowed(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	allow, _ := ctx.Value(rawNonIdentityContextKey{}).(bool)
	return allow
}

func (b *HTTPBackend) openGetHTTP(ctx context.Context, key string) (*http.Response, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	u, err := b.resolveURL(key)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	b.applyHeaders(req)
	req.Header.Set("Accept-Encoding", "identity")
	resp, err := b.httpClient().Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode == http.StatusNotFound {
		_ = resp.Body.Close()
		return nil, fmt.Errorf("%w: %s", ErrNotFound, key)
	}
	if resp.StatusCode != http.StatusOK {
		_ = resp.Body.Close()
		return nil, fmt.Errorf("objstore: GET %q failed with status %d", key, resp.StatusCode)
	}
	enc := strings.ToLower(strings.TrimSpace(resp.Header.Get("Content-Encoding")))
	if resp.Uncompressed || (!rawNonIdentityEncodingAllowed(ctx) && enc != "" && enc != "identity") {
		_ = resp.Body.Close()
		return nil, fmt.Errorf("%w: unexpected Content-Encoding %q (uncompressed=%v) for %q", ErrRemoteSnapshotStale, enc, resp.Uncompressed, key)
	}
	return resp, nil
}

// OpenGetWithETag issues a streaming HTTP GET with Accept-Encoding: identity
// and returns the unread response body together with the normalized ETag from
// that same response (empty if omitted). Callers must close body.
func (b *HTTPBackend) OpenGetWithETag(ctx context.Context, key string) (io.ReadCloser, string, error) {
	resp, err := b.openGetHTTP(ctx, key)
	if err != nil {
		return nil, "", err
	}
	return resp.Body, normalizeETag(resp.Header.Get("ETag")), nil
}

// VerifyObjectSHA256 performs a plain HTTP GET (accepting HTTP 200 even when
// an endpoint ignores Range), rejects a declared Content-Length mismatch
// before reading the body, and streams at most expectedSize+1 bytes to verify
// exact length and SHA-256 without buffering the full body in heap. It returns
// the normalized ETag from that same response and the exact number of body
// bytes read (0 on Content-Length mismatch).
func (b *HTTPBackend) VerifyObjectSHA256(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	resp, err := b.openGetHTTP(ctx, key)
	if err != nil {
		return "", 0, err
	}
	defer func() {
		_ = resp.Body.Close()
	}()
	if resp.ContentLength >= 0 && resp.ContentLength != expectedSize {
		return "", 0, fmt.Errorf("objstore: immutable object %q size mismatch (got %d, want %d): %w", key, resp.ContentLength, expectedSize, ErrPreconditionFailed)
	}
	h := sha256.New()
	n, copyErr := io.Copy(h, newCtxReader(ctx, io.LimitReader(resp.Body, expectedSize+1)))
	if copyErr != nil {
		return "", n, copyErr
	}
	if n != expectedSize || !strings.EqualFold(hex.EncodeToString(h.Sum(nil)), expectedSHA) {
		return "", n, fmt.Errorf("objstore: immutable object %q already exists with different content: %w", key, ErrPreconditionFailed)
	}
	return normalizeETag(resp.Header.Get("ETag")), n, nil
}

// verifyObjectSHA256BoundedGet performs a plain HTTP GET (accepting HTTP 200
// even when an endpoint ignores Range) and streams at most expectedSize+1 bytes
// to verify exact length and SHA-256 without buffering the full body in heap.
func (b *HTTPBackend) verifyObjectSHA256BoundedGet(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, error) {
	etag, _, err := b.VerifyObjectSHA256(ctx, key, expectedSize, expectedSHA)
	return etag, err
}

// Stat queries object size and ETag via HTTP HEAD.
func (b *HTTPBackend) Stat(ctx context.Context, key string) (ObjectMeta, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	u, err := b.resolveURL(key)
	if err != nil {
		return ObjectMeta{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, u, nil)
	if err != nil {
		return ObjectMeta{}, err
	}
	b.applyHeaders(req)
	req.Header.Set("Accept-Encoding", "identity")
	resp, err := b.httpClient().Do(req)
	if err != nil {
		return ObjectMeta{}, err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()
	if resp.StatusCode == http.StatusNotFound {
		return ObjectMeta{}, fmt.Errorf("%w: %s", ErrNotFound, key)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return ObjectMeta{}, fmt.Errorf("objstore: HEAD %q failed with status %d", key, resp.StatusCode)
	}
	return ObjectMeta{
		Size: resp.ContentLength,
		ETag: normalizeETag(resp.Header.Get("ETag")),
	}, nil
}

// GetRange downloads [offset, offset+length) using HTTP 206 Partial Content.
func (b *HTTPBackend) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	res, err := b.GetRangeVerified(ctx, key, offset, length, -1, "")
	if err != nil {
		return nil, err
	}
	return res.Data, nil
}

// GetRangeVerified downloads [offset, offset+length) with Accept-Encoding:
// identity, verifies HTTP 206 Partial Content, validates Content-Range total
// size against expectedSize (when >= 0) and ETag against expectedETag (when
// non-empty), and returns ErrRemoteSnapshotStale on mismatch, HTTP 416, or
// HTTP 404.
func (b *HTTPBackend) GetRangeVerified(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (RangeResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	u, err := b.resolveURL(key)
	if err != nil {
		return RangeResponse{}, err
	}
	result, err := rangehttp.Read(ctx, offset, length, expectedSize, expectedETag, func(ctx context.Context, span string, fresh bool) (*http.Response, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
		if err != nil {
			return nil, err
		}
		b.applyHeaders(req)
		req.Header.Set("Accept-Encoding", "identity")
		req.Header.Set("Range", span)
		if fresh {
			req.Header.Set("Cache-Control", "no-cache, no-store")
		}
		return b.httpClient().Do(req)
	})
	if err != nil {
		if errors.Is(err, rangehttp.ErrNotFound) {
			return RangeResponse{}, fmt.Errorf("objstore: range %q: %w: %w", key, err, ErrNotFound)
		}
		return RangeResponse{}, fmt.Errorf("objstore: range %q: %w", key, err)
	}
	return RangeResponse{Data: result.Data, TotalSize: result.TotalSize, ETag: result.ETag}, nil
}

// FSBackend implements Backend, VerifiedRangeBackend, GetWithETagBackend,
// ConditionalBackend, DeleteBackend, ListBackend, and StreamingPutBackend
// backed by a local filesystem directory (useful for tests, staging, and local
// mirrors). FSBackend targets local POSIX and Windows filesystems (using OS
// kernel locks for cross-process CAS serialization on Unix and Windows, and
// in-process-only serialization on other targets); it is not intended for
// multi-client NFS or network mounts where kernel locks are local to a single
// host.
//
// FSBackend publishes all writes via atomic os.Rename (new dev:ino per write).
// Its identity-keyed ETag cache assumes exclusive atomic-rename publication and
// does not defend against out-of-band same-size in-place mutations occurring
// within a single coarse filesystem timestamp tick.
type FSBackend struct {
	publicFiles bool // Only for explicitly public static exports.
	Root        string

	mu        sync.Mutex
	etagCache map[string]fsETagCacheEntry
}

type fsETagCacheEntry struct {
	info  os.FileInfo
	id    fsFileIdentity
	hasID bool
	etag  string
}

const maxFSETagCacheEntries = 65536

var errFSNonRegular = errors.New("objstore: non-regular file")

type fsRootLockEntry struct {
	sem  chan struct{}
	refs int
}

var (
	fsRootLocksMu sync.Mutex
	fsRootLocks   = make(map[string]*fsRootLockEntry)
)

func canonicalFSRoot(root string) string {
	cleaned := filepath.Clean(root)
	if abs, err := filepath.Abs(cleaned); err == nil {
		cleaned = abs
	}
	if resolved, err := filepath.EvalSymlinks(cleaned); err == nil {
		cleaned = resolved
	}
	return cleaned
}

func acquireFSRootLock(ctx context.Context, canonRoot string) (func(), error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	fsRootLocksMu.Lock()
	entry := fsRootLocks[canonRoot]
	if entry == nil {
		entry = &fsRootLockEntry{sem: make(chan struct{}, 1)}
		fsRootLocks[canonRoot] = entry
	}
	entry.refs++
	fsRootLocksMu.Unlock()

	releaseRef := func() {
		fsRootLocksMu.Lock()
		entry.refs--
		if entry.refs == 0 && fsRootLocks[canonRoot] == entry {
			delete(fsRootLocks, canonRoot)
		}
		fsRootLocksMu.Unlock()
	}

	if ctx == nil {
		entry.sem <- struct{}{}
	} else {
		select {
		case entry.sem <- struct{}{}:
		case <-ctx.Done():
			releaseRef()
			return nil, ctx.Err()
		}
	}
	return func() {
		<-entry.sem
		releaseRef()
	}, nil
}

// lockRootForMutation serializes all FSBackend mutations sharing the same
// canonical root both in-process (context-aware across independent FSBackend
// instances via fsRootLocks) and cross-process via acquireFSProcessLock (OS
// kernel flock(2) on the root directory descriptor on Unix, OS kernel
// LockFileEx on a sibling lockfile on Windows, and in-process-only on other
// targets). Callers must invoke the returned unlock function via defer.
func (b *FSBackend) lockRootForMutation(ctx context.Context) (func(), error) {
	if b == nil || strings.TrimSpace(b.Root) == "" {
		return nil, errors.New("objstore: FSBackend root is empty")
	}
	root := filepath.Clean(b.Root)
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, err
	}
	canonRoot := canonicalFSRoot(root)
	unlockMem, err := acquireFSRootLock(ctx, canonRoot)
	if err != nil {
		return nil, err
	}

	unlockProc, err := acquireFSProcessLock(ctx, canonRoot)
	if err != nil {
		unlockMem()
		return nil, err
	}
	return func() {
		unlockProc()
		unlockMem()
	}, nil
}

// NewFSBackend creates a filesystem-backed Backend rooted at root.
func NewFSBackend(root string) (*FSBackend, error) {
	if strings.TrimSpace(root) == "" {
		return nil, errors.New("objstore: FSBackend root directory is empty")
	}
	cleaned := filepath.Clean(root)
	if cleaned == "" || cleaned == "." {
		return nil, errors.New("objstore: FSBackend root directory is empty")
	}
	if err := os.MkdirAll(cleaned, 0o755); err != nil {
		return nil, err
	}
	return &FSBackend{Root: cleaned}, nil
}

func (b *FSBackend) resolveKeyAndPath(key string) (string, string, error) {
	if b == nil || strings.TrimSpace(b.Root) == "" {
		return "", "", errors.New("objstore: FSBackend root is empty")
	}
	cleaned, err := cleanObjectKey(key)
	if err != nil {
		return "", "", err
	}
	root := filepath.Clean(b.Root)
	full := filepath.Join(root, filepath.FromSlash(cleaned))
	rel, err := filepath.Rel(root, full)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", "", fmt.Errorf("objstore: object key %q escapes root", key)
	}
	return cleaned, full, nil
}

func (b *FSBackend) resolvePath(key string) (string, error) {
	_, full, err := b.resolveKeyAndPath(key)
	return full, err
}

func (b *FSBackend) getCachedETagIDLocked(cleanKey string, curID fsFileIdentity, hasID bool) (string, bool) {
	if !fsETagCacheIdentityReliable || b.etagCache == nil || !hasID {
		return "", false
	}
	entry, ok := b.etagCache[cleanKey]
	if !ok || !entry.hasID || entry.id != curID {
		return "", false
	}
	return entry.etag, true
}

func (b *FSBackend) getCachedETagLocked(cleanKey string, info os.FileInfo) (string, bool) {
	if info == nil {
		return "", false
	}
	curID, ok := fsFileIdentityOf(info)
	return b.getCachedETagIDLocked(cleanKey, curID, ok)
}

func (b *FSBackend) putCachedETagIDLocked(cleanKey string, info os.FileInfo, id fsFileIdentity, hasID bool, etag string) {
	if !fsETagCacheIdentityReliable || info == nil || etag == "" || !hasID {
		return
	}
	if b.etagCache == nil {
		b.etagCache = make(map[string]fsETagCacheEntry)
	} else if len(b.etagCache) >= maxFSETagCacheEntries {
		if _, exists := b.etagCache[cleanKey]; !exists {
			clear(b.etagCache)
		}
	}
	b.etagCache[cleanKey] = fsETagCacheEntry{
		info:  info,
		id:    id,
		hasID: true,
		etag:  etag,
	}
}

func (b *FSBackend) putCachedETagLocked(cleanKey string, info os.FileInfo, etag string) {
	id, hasID := fsFileIdentityOf(info)
	b.putCachedETagIDLocked(cleanKey, info, id, hasID, etag)
}

type ctxReader struct {
	ctx context.Context
	r   io.Reader
}

func newCtxReader(ctx context.Context, r io.Reader) io.Reader {
	if ctx == nil || r == nil {
		return r
	}
	return &ctxReader{ctx: ctx, r: r}
}

func (cr *ctxReader) Read(p []byte) (int, error) {
	if err := cr.ctx.Err(); err != nil {
		return 0, err
	}
	return cr.r.Read(p)
}

func hashReaderSHA256ETagCtx(ctx context.Context, r io.Reader) (string, int64, error) {
	h := sha256.New()
	n, err := io.Copy(h, newCtxReader(ctx, r))
	if err != nil {
		return "", n, err
	}
	return `"` + hex.EncodeToString(h.Sum(nil)) + `"`, n, nil
}

func hashOpenFileETagCtx(ctx context.Context, f *os.File) (string, error) {
	etag, _, err := hashReaderSHA256ETagCtx(ctx, f)
	return etag, err
}

func (b *FSBackend) objectETagFromFile(cleanKey string, f *os.File, info os.FileInfo) (string, error) {
	return b.objectETagFromFileCtx(context.Background(), cleanKey, f, info)
}

func (b *FSBackend) objectETagFromFileCtx(ctx context.Context, cleanKey string, f *os.File, info os.FileInfo) (string, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return "", err
		}
	}
	size := info.Size()
	var (
		preID fsFileIdentity
		okPre bool
	)
	if !testDisableFSFileIdentity {
		preID, okPre = fsFileIdentityOfFile(f, info)
	}
	preSize, hasPreSize := int64(0), false
	if okPre {
		preSize, hasPreSize = preID.fileSize()
		if hasPreSize && preSize != size {
			return "", fmt.Errorf("%w: size changed (%d != %d) for %q", ErrRemoteSnapshotStale, preSize, size, cleanKey)
		}
	}
	b.mu.Lock()
	etag, ok := b.getCachedETagIDLocked(cleanKey, preID, okPre)
	b.mu.Unlock()
	if ok {
		return etag, nil
	}
	sr := io.NewSectionReader(f, 0, size)
	etag, hashedBytes, err := hashReaderSHA256ETagCtx(ctx, sr)
	if err != nil {
		return "", err
	}
	if testFSAfterETagHashHook != nil {
		testFSAfterETagHashHook()
	}
	if hashedBytes != size || (hasPreSize && hashedBytes != preSize) {
		return "", fmt.Errorf("%w: size changed during ETag hash for %q (hashed %d, want %d)", ErrRemoteSnapshotStale, cleanKey, hashedBytes, size)
	}
	postInfo, statErr := f.Stat()
	if statErr != nil {
		return "", fmt.Errorf("%w: stat failed after ETag hash for %q: %v", ErrRemoteSnapshotStale, cleanKey, statErr)
	}
	if postInfo.Size() != size {
		return "", fmt.Errorf("%w: size changed during ETag hash for %q (%d -> %d)", ErrRemoteSnapshotStale, cleanKey, size, postInfo.Size())
	}
	if okPre {
		if postID, okPost := fsFileIdentityOfFile(f, postInfo); okPost {
			if postSize, hasPostSize := postID.fileSize(); hasPostSize && postSize != size {
				return "", fmt.Errorf("%w: size changed during ETag hash for %q (%d -> %d)", ErrRemoteSnapshotStale, cleanKey, size, postSize)
			}
			if postID != preID {
				return "", fmt.Errorf("%w: file identity changed for %q", ErrRemoteSnapshotStale, cleanKey)
			}
			b.mu.Lock()
			b.putCachedETagIDLocked(cleanKey, postInfo, postID, true, etag)
			b.mu.Unlock()
		}
	}
	return etag, nil
}

var (
	testFSGetRangeHashHook       func()
	testFSAfterETagHashHook      func()
	testFSAfterVerifyHashHook    func()
	testFSAfterRangeHashHook     func(pass int)
	testFSAfterRangeReadBackHook func()
	testDisableFSFileIdentity    bool
	testFSGetRangeSpoolErr       error
)

type fsTempPublication struct {
	path  string
	file  *os.File // kept open across os.Rename when fsKeepTempOpenAcrossRename is true
	preID fsFileIdentity
	okPre bool
	size  int64
	etag  string
}

func (p *fsTempPublication) cleanup() {
	if p.file != nil {
		_ = p.file.Close()
		p.file = nil
	}
	if p.path != "" {
		_ = os.Remove(p.path)
		p.path = ""
	}
}

func (p *fsTempPublication) finish(b *FSBackend, cleanKey string, allowSeed bool) {
	var (
		postInfo os.FileInfo
		postID   fsFileIdentity
		okPost   bool
	)
	if p.file != nil {
		if allowSeed {
			if st, err := p.file.Stat(); err == nil {
				postInfo = st
				postID, okPost = fsFileIdentityOfFile(p.file, st)
			}
		}
		_ = p.file.Close()
		p.file = nil
	}
	p.path = ""
	b.cachePublishedETagVerified(cleanKey, postInfo, p.preID, p.okPre, postID, okPost, p.size, p.etag, allowSeed)
}

// cachePublishedETagVerified seeds etagCache only when allowSeed is true and
// the exact inode, size, mtime, and ctime survived os.Rename unchanged. In all
// other cases (os.Link, identity change, or handles closed before rename) it
// invalidates cleanKey so the first read hashes lazily.
func (b *FSBackend) cachePublishedETagVerified(cleanKey string, postInfo os.FileInfo, preID fsFileIdentity, okPre bool, postID fsFileIdentity, okPost bool, size int64, etag string, allowSeed bool) {
	b.mu.Lock()
	if allowSeed && postInfo != nil && etag != "" && okPre && okPost && preID == postID {
		if preSize, hasPreSize := preID.fileSize(); hasPreSize && preSize == size {
			b.putCachedETagIDLocked(cleanKey, postInfo, postID, true, etag)
			b.mu.Unlock()
			return
		}
	}
	delete(b.etagCache, cleanKey)
	b.mu.Unlock()
}

func (b *FSBackend) writeTempFileBytes(dir string, data []byte) (fsTempPublication, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fsTempPublication{}, err
	}
	tmp, err := os.CreateTemp(dir, ".objstore-*.tmp")
	if err != nil {
		return fsTempPublication{}, err
	}
	tmpName := tmp.Name()
	keep := false
	defer func() {
		if !keep {
			_ = os.Remove(tmpName)
		}
	}()
	sum := sha256.Sum256(data)
	if len(data) > 0 {
		if _, err := tmp.Write(data); err != nil {
			_ = tmp.Close()
			return fsTempPublication{}, err
		}
	}
	if b.publicFiles {
		if err := tmp.Chmod(0644); err != nil {
			_ = tmp.Close()
			return fsTempPublication{}, err
		}
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fsTempPublication{}, err
	}
	// Capture identity while the private temp file is still unexposed. On Unix,
	// keep the handle open across os.Rename so finish() can confirm the exact
	// same inode, size, mtime, and ctime survived publication.
	var (
		preID fsFileIdentity
		okPre bool
	)
	if info, statErr := tmp.Stat(); statErr == nil {
		preID, okPre = fsFileIdentityOfFile(tmp, info)
	}
	pub := fsTempPublication{
		path:  tmpName,
		preID: preID,
		okPre: okPre,
		size:  int64(len(data)),
		etag:  formatSHA256ETag(sum),
	}
	if fsKeepTempOpenAcrossRename {
		pub.file = tmp
	} else {
		if err := tmp.Close(); err != nil {
			return fsTempPublication{}, err
		}
	}
	keep = true
	return pub, nil
}

// Put atomically writes data to key using a temporary file and rename.
func (b *FSBackend) Put(ctx context.Context, key string, data []byte, _ string) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	cleanKey, full, err := b.resolveKeyAndPath(key)
	if err != nil {
		return err
	}
	pub, err := b.writeTempFileBytes(filepath.Dir(full), data)
	if err != nil {
		return err
	}
	defer pub.cleanup()

	unlock, err := b.lockRootForMutation(ctx)
	if err != nil {
		return err
	}
	defer unlock()

	if err := replaceFSObject(pub.path, full); err != nil {
		return err
	}
	pub.finish(b, cleanKey, true)
	return nil
}

// Get reads the full object at key, mapping os.ErrNotExist to ErrNotFound.
func (b *FSBackend) Get(ctx context.Context, key string) ([]byte, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	full, err := b.resolvePath(key)
	if err != nil {
		return nil, err
	}
	f, _, err := openRegularNoBlock(full)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, errFSNonRegular) {
			return nil, fmt.Errorf("%w: %s", ErrNotFound, key)
		}
		return nil, err
	}
	defer func() { _ = f.Close() }()
	return io.ReadAll(f)
}

// GetWithETag reads key and computes its quoted SHA-256 ETag from the same
// open regular file descriptor.
func (b *FSBackend) GetWithETag(ctx context.Context, key string) ([]byte, string, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, "", err
		}
	}
	cleanKey, full, err := b.resolveKeyAndPath(key)
	if err != nil {
		return nil, "", err
	}
	f, info, err := openRegularNoBlock(full)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, errFSNonRegular) {
			return nil, "", fmt.Errorf("%w: %s", ErrNotFound, key)
		}
		return nil, "", err
	}
	defer func() { _ = f.Close() }()
	var (
		preID fsFileIdentity
		okPre bool
	)
	if !testDisableFSFileIdentity {
		preID, okPre = fsFileIdentityOfFile(f, info)
	}
	preSize, hasPreSize := int64(0), false
	if okPre {
		preSize, hasPreSize = preID.fileSize()
		if hasPreSize && preSize != info.Size() {
			okPre = false
		}
	}
	data, err := io.ReadAll(f)
	if err != nil {
		return nil, "", err
	}
	etag := formatSHA256ETag(sha256.Sum256(data))
	if okPre && (!hasPreSize || int64(len(data)) == preSize) {
		if postInfo, statErr := f.Stat(); statErr == nil {
			if postID, okPost := fsFileIdentityOfFile(f, postInfo); okPost && postID == preID {
				b.mu.Lock()
				b.putCachedETagIDLocked(cleanKey, postInfo, postID, true, etag)
				b.mu.Unlock()
			}
		}
	}
	return data, etag, nil
}

type tempFileReadCloser struct {
	*os.File
	path string
	once sync.Once
}

func (r *tempFileReadCloser) Close() error {
	var err error
	r.once.Do(func() {
		err = r.File.Close()
		_ = os.Remove(r.path)
	})
	return err
}

// OpenGetWithETag copies key into a private temporary spool file while
// computing its freshly hashed strong SHA-256 ETag, ensuring subsequent reads
// from body always match the returned ETag even if the source file is mutated
// afterward. Callers must close body to remove the temporary file.
func (b *FSBackend) OpenGetWithETag(ctx context.Context, key string) (io.ReadCloser, string, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, "", err
		}
	}
	cleanKey, full, err := b.resolveKeyAndPath(key)
	if err != nil {
		return nil, "", err
	}
	f, info, err := openRegularNoBlock(full)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, errFSNonRegular) {
			return nil, "", fmt.Errorf("%w: %s", ErrNotFound, key)
		}
		return nil, "", err
	}
	defer func() { _ = f.Close() }()

	tmp, err := os.CreateTemp("", ".objstore-fsget-*.tmp")
	if err != nil {
		return nil, "", err
	}
	tmpPath := tmp.Name()
	cleanupTmp := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
	}
	// Capture file identity before reading so Windows live-handle queries
	// compare pre-hash and post-hash identities rather than two post-hash snapshots.
	var (
		preID fsFileIdentity
		okPre bool
	)
	if !testDisableFSFileIdentity {
		preID, okPre = fsFileIdentityOfFile(f, info)
	}
	preSize, hasPreSize := int64(0), false
	if okPre {
		preSize, hasPreSize = preID.fileSize()
		if hasPreSize && preSize != info.Size() {
			okPre = false
		}
	}
	h := sha256.New()
	written, err := io.Copy(io.MultiWriter(tmp, h), newCtxReader(ctx, f))
	if err != nil {
		cleanupTmp()
		return nil, "", err
	}
	if _, err := tmp.Seek(0, io.SeekStart); err != nil {
		cleanupTmp()
		return nil, "", err
	}
	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	etag := formatSHA256ETag(sum)
	if okPre && (!hasPreSize || written == preSize) {
		if postInfo, statErr := f.Stat(); statErr == nil {
			if postID, okPost := fsFileIdentityOfFile(f, postInfo); okPost && preID == postID {
				b.mu.Lock()
				b.putCachedETagIDLocked(cleanKey, postInfo, postID, true, etag)
				b.mu.Unlock()
			}
		}
	}
	return &tempFileReadCloser{File: tmp, path: tmpPath}, etag, nil
}

// VerifyObjectSHA256 verifies that key contains exactly expectedSize bytes
// matching expectedSHA in a single bounded pass over one open file descriptor
// and returns the quoted strong SHA-256 ETag derived from those exact bytes
// along with the number of bytes read. Size mismatches from f.Stat() fail with
// 0 bytes read.
func (b *FSBackend) VerifyObjectSHA256(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return "", 0, err
		}
	}
	cleanKey, full, err := b.resolveKeyAndPath(key)
	if err != nil {
		return "", 0, err
	}
	f, info, err := openRegularNoBlock(full)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, errFSNonRegular) {
			return "", 0, fmt.Errorf("%w: %s", ErrNotFound, key)
		}
		return "", 0, err
	}
	defer func() { _ = f.Close() }()
	if info.Size() != expectedSize {
		return "", 0, fmt.Errorf("objstore: immutable object %q size mismatch (got %d, want %d): %w", key, info.Size(), expectedSize, ErrPreconditionFailed)
	}
	// Capture file identity before reading so Windows live-handle queries
	// compare pre-hash and post-hash identities rather than two post-hash snapshots.
	var (
		preID fsFileIdentity
		okPre bool
	)
	if !testDisableFSFileIdentity {
		preID, okPre = fsFileIdentityOfFile(f, info)
	}
	preSize, hasPreSize := int64(0), false
	if okPre {
		preSize, hasPreSize = preID.fileSize()
		if hasPreSize && preSize != expectedSize {
			okPre = false
		}
	}
	h := sha256.New()
	n, copyErr := io.Copy(h, newCtxReader(ctx, io.LimitReader(f, expectedSize+1)))
	if copyErr != nil {
		return "", n, copyErr
	}
	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	if n != expectedSize || !strings.EqualFold(hex.EncodeToString(sum[:]), expectedSHA) {
		return "", n, fmt.Errorf("objstore: immutable object %q already exists with different content: %w", key, ErrPreconditionFailed)
	}
	if testFSAfterVerifyHashHook != nil {
		testFSAfterVerifyHashHook()
	}
	postInfo, statErr := f.Stat()
	if statErr != nil {
		return "", n, statErr
	}
	if postInfo.Size() != expectedSize {
		return "", n, fmt.Errorf("objstore: immutable object %q size changed during verification (%d -> %d): %w", key, expectedSize, postInfo.Size(), ErrPreconditionFailed)
	}
	etag := formatSHA256ETag(sum)
	okPost := false
	if okPre && (!hasPreSize || n == preSize) {
		if postID, ok := fsFileIdentityOfFile(f, postInfo); ok {
			okPost = true
			if postID != preID {
				return "", n, fmt.Errorf("objstore: immutable object %q changed during verification: %w", key, ErrPreconditionFailed)
			}
			b.mu.Lock()
			b.putCachedETagIDLocked(cleanKey, postInfo, postID, true, etag)
			b.mu.Unlock()
		}
	}
	if !(okPre && okPost) && !postInfo.ModTime().Equal(info.ModTime()) {
		return "", n, fmt.Errorf("objstore: immutable object %q mtime changed during verification: %w", key, ErrPreconditionFailed)
	}
	return etag, n, nil
}

// Stat returns size and ETag metadata for key, mapping os.ErrNotExist to ErrNotFound.
// Both size and ETag are derived from the same open file descriptor so concurrent
// updates cannot mix metadata and content hash across versions. If a concurrent
// atomic rename or mutation changes the open inode's identity (e.g. st_nlink
// decrement bumping st_ctime on unlink), Stat retries a bounded number of times
// so readers observe a coherent (size, ETag) pair for the replacement version.
func (b *FSBackend) Stat(ctx context.Context, key string) (ObjectMeta, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return ObjectMeta{}, err
		}
	}
	cleanKey, full, err := b.resolveKeyAndPath(key)
	if err != nil {
		return ObjectMeta{}, err
	}
	const maxFSStatAttempts = 8
	var lastErr error
	for attempt := 0; attempt < maxFSStatAttempts; attempt++ {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return ObjectMeta{}, err
			}
		}
		f, info, openErr := openRegularNoBlock(full)
		if openErr != nil {
			if errors.Is(openErr, os.ErrNotExist) || errors.Is(openErr, errFSNonRegular) {
				return ObjectMeta{}, fmt.Errorf("%w: %s", ErrNotFound, key)
			}
			return ObjectMeta{}, openErr
		}
		etag, etagErr := b.objectETagFromFileCtx(ctx, cleanKey, f, info)
		_ = f.Close()
		if etagErr == nil {
			return ObjectMeta{
				Size: info.Size(),
				ETag: etag,
			}, nil
		}
		if !errors.Is(etagErr, ErrRemoteSnapshotStale) {
			return ObjectMeta{}, etagErr
		}
		lastErr = etagErr
	}
	return ObjectMeta{}, lastErr
}

// GetRange reads [offset, offset+length) directly from key without computing
// a full-file SHA-256 ETag hash.
func (b *FSBackend) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	if offset < 0 || length <= 0 {
		return nil, fmt.Errorf("objstore: invalid range offset=%d length=%d", offset, length)
	}
	full, err := b.resolvePath(key)
	if err != nil {
		return nil, err
	}
	f, info, err := openRegularNoBlock(full)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, errFSNonRegular) {
			return nil, fmt.Errorf("%w: %s", ErrNotFound, key)
		}
		return nil, err
	}
	defer func() { _ = f.Close() }()
	size := info.Size()
	if offset >= size {
		return nil, fmt.Errorf("%w: offset %d >= size %d for %q", ErrRemoteSnapshotStale, offset, size, key)
	}
	avail := size - offset
	want := length
	if want > avail {
		want = avail
	}
	buf := make([]byte, want)
	n, err := f.ReadAt(buf, offset)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	if int64(n) != want {
		return nil, fmt.Errorf("%w: short read %d != %d for %q", ErrRemoteSnapshotStale, n, want, key)
	}
	return buf, nil
}

// Delete removes key from the local filesystem backend. Missing objects are
// ignored for idempotent garbage-collection cleanup.
func (b *FSBackend) Delete(ctx context.Context, key string) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	cleanKey, full, err := b.resolveKeyAndPath(key)
	if err != nil {
		return err
	}
	unlock, err := b.lockRootForMutation(ctx)
	if err != nil {
		return err
	}
	defer unlock()

	if err := os.Remove(full); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	b.mu.Lock()
	delete(b.etagCache, cleanKey)
	b.mu.Unlock()
	return nil
}

func readAtChunksCtx(ctx context.Context, f *os.File, buf []byte, offset int64) error {
	const readChunkBytes = int64(1 << 20)
	want := int64(len(buf))
	for off := int64(0); off < want; {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		chunk := readChunkBytes
		if rem := want - off; rem < chunk {
			chunk = rem
		}
		n, rerr := f.ReadAt(buf[off:off+chunk], offset+off)
		if rerr != nil && !errors.Is(rerr, io.EOF) {
			return rerr
		}
		if int64(n) != chunk {
			return fmt.Errorf("%w: short read %d != %d", ErrRemoteSnapshotStale, n, chunk)
		}
		off += chunk
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	return nil
}

var errFSObjectReplaced = errors.New("objstore: filesystem object replaced")

func staleOrReplacedError(full string, info os.FileInfo, key, msg string, allowReplaceRetry bool) error {
	if allowReplaceRetry {
		if pathInfo, pathErr := os.Stat(full); pathErr == nil && !os.SameFile(info, pathInfo) {
			return errFSObjectReplaced
		}
	}
	return fmt.Errorf("%w: %s for %q", ErrRemoteSnapshotStale, msg, key)
}

// GetRangeVerified reads [offset, offset+length) from key and verifies size
// and ETag consistency before returning. If a concurrent atomic rename replaces
// the directory entry with a different inode during verification, it retries
// once from a fresh descriptor using the original expectedSize and expectedETag.
func (b *FSBackend) GetRangeVerified(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (RangeResponse, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return RangeResponse{}, err
		}
	}
	if offset < 0 || length <= 0 {
		return RangeResponse{}, fmt.Errorf("objstore: invalid range offset=%d length=%d", offset, length)
	}
	cleanKey, full, err := b.resolveKeyAndPath(key)
	if err != nil {
		return RangeResponse{}, err
	}
	for attempt := 0; attempt < 2; attempt++ {
		resp, verr := b.getRangeVerifiedOnce(ctx, key, cleanKey, full, offset, length, expectedSize, expectedETag, attempt == 0)
		if errors.Is(verr, errFSObjectReplaced) && attempt == 0 {
			if ctx != nil {
				if cerr := ctx.Err(); cerr != nil {
					return RangeResponse{}, cerr
				}
			}
			continue
		}
		return resp, verr
	}
	return RangeResponse{}, fmt.Errorf("%w: file identity changed for %q", ErrRemoteSnapshotStale, key)
}

func (b *FSBackend) getRangeVerifiedOnce(ctx context.Context, key, cleanKey, full string, offset, length, expectedSize int64, expectedETag string, allowReplaceRetry bool) (RangeResponse, error) {
	f, info, err := openRegularNoBlock(full)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, errFSNonRegular) {
			if expectedSize >= 0 || expectedETag != "" {
				return RangeResponse{}, fmt.Errorf("%w: %w: %s", ErrRemoteSnapshotStale, ErrNotFound, key)
			}
			return RangeResponse{}, fmt.Errorf("%w: %s", ErrNotFound, key)
		}
		return RangeResponse{}, err
	}
	defer func() { _ = f.Close() }()
	size := info.Size()
	if expectedSize >= 0 && size != expectedSize {
		return RangeResponse{}, fmt.Errorf("%w: size %d != expected %d for %q", ErrRemoteSnapshotStale, size, expectedSize, key)
	}
	if offset >= size {
		return RangeResponse{}, fmt.Errorf("%w: offset %d >= size %d for %q", ErrRemoteSnapshotStale, offset, size, key)
	}
	avail := size - offset
	want := length
	if want > avail {
		want = avail
	}

	// Fast path: when file identity (including ctime / ChangeTime) hits the
	// cache and stays identical across ReadAt, serve O(range) without
	// re-hashing the whole file. Capture preID once before any read so Windows
	// live-handle queries compare pre-hash and post-hash identities. Defer
	// allocating buf until after the ETag check passes so stale requests do
	// not allocate a large range buffer.
	var (
		preID fsFileIdentity
		okPre bool
	)
	if !testDisableFSFileIdentity {
		preID, okPre = fsFileIdentityOfFile(f, info)
	}
	preSize, hasPreSize := int64(0), false
	if okPre {
		preSize, hasPreSize = preID.fileSize()
		if hasPreSize && preSize != size {
			return RangeResponse{}, fmt.Errorf("%w: size changed (%d != %d) for %q", ErrRemoteSnapshotStale, preSize, size, key)
		}
	}
	if okPre {
		b.mu.Lock()
		cachedETag, hit := b.getCachedETagIDLocked(cleanKey, preID, true)
		b.mu.Unlock()
		if hit {
			if expectedETag != "" && !etagsMatch(cachedETag, expectedETag) {
				return RangeResponse{}, fmt.Errorf("%w: ETag %q != expected %q for %q", ErrRemoteSnapshotStale, cachedETag, expectedETag, key)
			}
			if ctx != nil {
				if err := ctx.Err(); err != nil {
					return RangeResponse{}, err
				}
			}
			buf := make([]byte, want)
			rerr := readAtChunksCtx(ctx, f, buf, offset)
			if rerr != nil {
				if errors.Is(rerr, context.Canceled) || errors.Is(rerr, context.DeadlineExceeded) {
					return RangeResponse{}, rerr
				}
				if !errors.Is(rerr, ErrRemoteSnapshotStale) {
					return RangeResponse{}, rerr
				}
			} else if postInfo, serr := f.Stat(); serr == nil {
				if postID, okPost := fsFileIdentityOfFile(f, postInfo); okPost && postID == preID {
					return RangeResponse{
						Data:      buf,
						TotalSize: size,
						ETag:      cachedETag,
					}, nil
				}
			}
		}
	}

	// Single-pass hash + range capture: hash [0, size) and copy the requested
	// [offset, offset+want) slice during the exact same streaming pass so a
	// concurrent overwrite can never split validator and bytes. For cold-cache
	// reads >1 MiB with an expectedETag, spool captured bytes to a temp file
	// and allocate the returned buffer only after the ETag matches. If creating
	// or writing the spool file fails, finish the hash pass with zero range
	// allocation, validate expectedETag first, then either ReadAt guarded by
	// reliable pre/post file identity or re-read with a combined pass-2
	// hash+capture when reliable file identity is unavailable.
	const spoolRangeThreshold = 1 << 20
	var (
		buf      []byte
		spool    *os.File
		spoolFn  func()
		readBack bool
		spoolErr error
	)
	if expectedETag != "" && want > spoolRangeThreshold {
		if okPre && fsETagCacheIdentityReliable {
			// Reliable file identity is available: hash first with zero disk
			// scratch write and zero range heap allocation, validate
			// expectedETag, then ReadAt guarded by pre/post file identity.
			readBack = true
		} else if testFSGetRangeSpoolErr != nil {
			spoolErr = testFSGetRangeSpoolErr
			readBack = true
		} else if tmpFile, err := os.CreateTemp("", ".objstore-fsrng-*.tmp"); err == nil {
			tmpPath := tmpFile.Name()
			spool = tmpFile
			spoolFn = func() {
				_ = tmpFile.Close()
				_ = os.Remove(tmpPath)
			}
			defer spoolFn()
		} else {
			spoolErr = err
			readBack = true
		}
	} else {
		buf = make([]byte, want)
	}
	if testFSGetRangeHashHook != nil {
		testFSGetRangeHashHook()
	}
	h := sha256.New()
	sr := newCtxReader(ctx, io.NewSectionReader(f, 0, size))
	tmp := make([]byte, 32<<10)
	var pos int64
	rangeEnd := offset + want
	for {
		n, rerr := sr.Read(tmp)
		if n > 0 {
			_, _ = h.Write(tmp[:n])
			if !readBack {
				chunkStart := pos
				chunkEnd := pos + int64(n)
				if chunkEnd > offset && chunkStart < rangeEnd {
					srcStart := int64(0)
					if offset > chunkStart {
						srcStart = offset - chunkStart
					}
					srcEnd := int64(n)
					if rangeEnd < chunkEnd {
						srcEnd = rangeEnd - chunkStart
					}
					if spool != nil {
						if _, werr := spool.Write(tmp[srcStart:srcEnd]); werr != nil {
							// Drop spool and fall back to post-ETag identity-guarded ReadAt
							// without allocating a large range buffer before ETag check.
							spoolErr = werr
							spool = nil
							readBack = true
						}
					} else {
						dstStart := (chunkStart + srcStart) - offset
						copy(buf[dstStart:], tmp[srcStart:srcEnd])
					}
				}
			}
			pos = pos + int64(n)
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			return RangeResponse{}, rerr
		}
	}
	if testFSAfterRangeHashHook != nil {
		testFSAfterRangeHashHook(1)
	}
	if pos != size {
		return RangeResponse{}, fmt.Errorf("%w: short read %d != %d for %q", ErrRemoteSnapshotStale, pos, size, key)
	}
	postInfo, serr := f.Stat()
	if serr != nil {
		return RangeResponse{}, fmt.Errorf("%w: stat failed after verification for %q: %v", ErrRemoteSnapshotStale, key, serr)
	}
	if postInfo.Size() != size {
		return RangeResponse{}, fmt.Errorf("%w: size changed %d -> %d for %q", ErrRemoteSnapshotStale, size, postInfo.Size(), key)
	}
	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	etag := formatSHA256ETag(sum)
	identityStable := false
	identityAvailable := false
	if okPre && (!hasPreSize || pos == preSize) {
		if postID, okPost := fsFileIdentityOfFile(f, postInfo); okPost {
			identityAvailable = true
			if postSize, hasPostSize := postID.fileSize(); hasPostSize && postSize != size {
				return RangeResponse{}, fmt.Errorf("%w: size changed %d -> %d for %q", ErrRemoteSnapshotStale, size, postSize, key)
			}
			if postID == preID {
				identityStable = true
				b.mu.Lock()
				b.putCachedETagIDLocked(cleanKey, postInfo, postID, true, etag)
				b.mu.Unlock()
			}
		}
	}
	if okPre && identityAvailable && !identityStable {
		return RangeResponse{}, staleOrReplacedError(full, info, key, "file identity changed", allowReplaceRetry)
	}
	if expectedETag != "" && !etagsMatch(etag, expectedETag) {
		return RangeResponse{}, fmt.Errorf("%w: ETag %q != expected %q for %q", ErrRemoteSnapshotStale, etag, expectedETag, key)
	}
	const readChunkBytes = int64(1 << 20)
	if spool != nil {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return RangeResponse{}, err
			}
		}
		if _, err := spool.Seek(0, io.SeekStart); err != nil {
			return RangeResponse{}, err
		}
		buf = make([]byte, want)
		for off := int64(0); off < want; {
			if ctx != nil {
				if err := ctx.Err(); err != nil {
					return RangeResponse{}, err
				}
			}
			chunk := readChunkBytes
			if rem := want - off; rem < chunk {
				chunk = rem
			}
			if _, err := io.ReadFull(spool, buf[off:off+chunk]); err != nil {
				return RangeResponse{}, err
			}
			off += chunk
		}
	} else if readBack {
		if (!okPre || !fsETagCacheIdentityReliable) && spoolErr != nil {
			// Reliable file identity is unavailable and temp spooling failed:
			// pass 1 already validated expectedETag with zero range heap
			// allocation. Re-read the file from offset 0 in a single pass that
			// computes SHA-256 and captures [offset, offset+want) together,
			// returning buf only if pass 2 matches expectedSize and expectedETag.
			if ctx != nil {
				if err := ctx.Err(); err != nil {
					return RangeResponse{}, err
				}
			}
			buf = make([]byte, want)
			h2 := sha256.New()
			sr2 := newCtxReader(ctx, io.NewSectionReader(f, 0, size))
			var pos2 int64
			for {
				n, rerr := sr2.Read(tmp)
				if n > 0 {
					_, _ = h2.Write(tmp[:n])
					chunkStart := pos2
					chunkEnd := pos2 + int64(n)
					if chunkEnd > offset && chunkStart < rangeEnd {
						srcStart := int64(0)
						if offset > chunkStart {
							srcStart = offset - chunkStart
						}
						srcEnd := int64(n)
						if rangeEnd < chunkEnd {
							srcEnd = rangeEnd - chunkStart
						}
						dstStart := (chunkStart + srcStart) - offset
						copy(buf[dstStart:], tmp[srcStart:srcEnd])
					}
					pos2 += int64(n)
				}
				if rerr == io.EOF {
					break
				}
				if rerr != nil {
					return RangeResponse{}, rerr
				}
			}
			if testFSAfterRangeHashHook != nil {
				testFSAfterRangeHashHook(2)
			}
			if pos2 != size {
				return RangeResponse{}, fmt.Errorf("%w: short read %d != %d for %q", ErrRemoteSnapshotStale, pos2, size, key)
			}
			postInfo2, serr2 := f.Stat()
			if serr2 != nil {
				return RangeResponse{}, fmt.Errorf("%w: stat failed after pass-2 verification for %q: %v", ErrRemoteSnapshotStale, key, serr2)
			}
			if postInfo2.Size() != size {
				return RangeResponse{}, fmt.Errorf("%w: size changed %d -> %d for %q", ErrRemoteSnapshotStale, size, postInfo2.Size(), key)
			}
			var sum2 [sha256.Size]byte
			h2.Sum(sum2[:0])
			pass2ETag := formatSHA256ETag(sum2)
			if expectedETag != "" && !etagsMatch(pass2ETag, expectedETag) {
				return RangeResponse{}, fmt.Errorf("%w: ETag %q != expected %q for %q", ErrRemoteSnapshotStale, pass2ETag, expectedETag, key)
			}
			if ctx != nil {
				if err := ctx.Err(); err != nil {
					return RangeResponse{}, err
				}
			}
			return RangeResponse{
				Data:      buf,
				TotalSize: size,
				ETag:      pass2ETag,
			}, nil
		}
		if !identityStable {
			if !identityAvailable && spoolErr != nil {
				return RangeResponse{}, spoolErr
			}
			return RangeResponse{}, fmt.Errorf("%w: file changed during verification for %q", ErrRemoteSnapshotStale, key)
		}
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return RangeResponse{}, err
			}
		}
		buf = make([]byte, want)
		if rerr := readAtChunksCtx(ctx, f, buf, offset); rerr != nil {
			if errors.Is(rerr, ErrRemoteSnapshotStale) {
				return RangeResponse{}, fmt.Errorf("%w for %q", rerr, key)
			}
			return RangeResponse{}, rerr
		}
		if testFSAfterRangeReadBackHook != nil {
			testFSAfterRangeReadBackHook()
		}
		afterInfo, serr := f.Stat()
		if serr != nil {
			return RangeResponse{}, fmt.Errorf("%w: stat failed after read for %q: %v", ErrRemoteSnapshotStale, key, serr)
		}
		if afterID, okAfter := fsFileIdentityOfFile(f, afterInfo); !okAfter || afterID != preID {
			if okAfter {
				return RangeResponse{}, staleOrReplacedError(full, info, key, "file changed during range read", allowReplaceRetry)
			}
			return RangeResponse{}, fmt.Errorf("%w: file changed during range read for %q", ErrRemoteSnapshotStale, key)
		}
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return RangeResponse{}, err
		}
	}
	return RangeResponse{
		Data:      buf,
		TotalSize: size,
		ETag:      etag,
	}, nil
}
