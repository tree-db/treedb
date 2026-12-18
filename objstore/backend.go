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
	"math"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
)

var (
	// ErrNotFound is returned when an object key does not exist in the backend.
	ErrNotFound = errors.New("objstore: object not found")
	// ErrRemoteSnapshotStale is returned when a remote range read observes a
	// mutated, truncated, missing, or mismatched remote object (e.g. HTTP 404,
	// HTTP 416, Content-Range total-size mismatch, or ETag drift).
	ErrRemoteSnapshotStale = errors.New("objstore: remote snapshot stale")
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
	if offset < 0 || length <= 0 {
		return RangeResponse{}, fmt.Errorf("objstore: invalid range offset=%d length=%d", offset, length)
	}
	u, err := b.resolveURL(key)
	if err != nil {
		return RangeResponse{}, err
	}
	if length-1 > math.MaxInt64-offset {
		return RangeResponse{}, fmt.Errorf("objstore: range overflow offset=%d length=%d", offset, length)
	}
	end := offset + length - 1
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return RangeResponse{}, err
	}
	b.applyHeaders(req)
	// Always force identity transfer encoding on Range GETs so compressed
	// transport encodings cannot invalidate byte-range offsets.
	req.Header.Set("Accept-Encoding", "identity")
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", offset, end))

	resp, err := b.httpClient().Do(req)
	if err != nil {
		return RangeResponse{}, err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()

	if resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusRequestedRangeNotSatisfiable {
		return RangeResponse{}, fmt.Errorf("%w: HTTP %d for %q range %d-%d", ErrRemoteSnapshotStale, resp.StatusCode, key, offset, end)
	}
	if resp.StatusCode != http.StatusPartialContent {
		return RangeResponse{}, fmt.Errorf("%w: expected HTTP 206 for %q, got %d", ErrRemoteSnapshotStale, key, resp.StatusCode)
	}
	if ce := strings.TrimSpace(resp.Header.Get("Content-Encoding")); ce != "" && !strings.EqualFold(ce, "identity") {
		return RangeResponse{}, fmt.Errorf("%w: unexpected Content-Encoding %q for %q", ErrRemoteSnapshotStale, ce, key)
	}

	crStart, crEnd, crTotal, err := parseContentRange(resp.Header.Get("Content-Range"))
	if err != nil {
		return RangeResponse{}, fmt.Errorf("%w: %v", ErrRemoteSnapshotStale, err)
	}
	if crStart != offset || crEnd < crStart {
		return RangeResponse{}, fmt.Errorf("%w: Content-Range %d-%d/%d does not match requested offset %d", ErrRemoteSnapshotStale, crStart, crEnd, crTotal, offset)
	}
	if expectedSize >= 0 && crTotal != expectedSize {
		return RangeResponse{}, fmt.Errorf("%w: Content-Range total %d != expected %d for %q", ErrRemoteSnapshotStale, crTotal, expectedSize, key)
	}

	respETag := normalizeETag(resp.Header.Get("ETag"))
	if expectedETag != "" && respETag != expectedETag {
		return RangeResponse{}, fmt.Errorf("%w: ETag %q != expected %q for %q", ErrRemoteSnapshotStale, respETag, expectedETag, key)
	}

	wantLen := crEnd - crStart + 1
	if wantLen > length {
		return RangeResponse{}, fmt.Errorf("%w: Content-Range span %d exceeds requested length %d for %q", ErrRemoteSnapshotStale, wantLen, length, key)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, wantLen+1))
	if err != nil {
		return RangeResponse{}, err
	}
	if int64(len(data)) != wantLen {
		return RangeResponse{}, fmt.Errorf("%w: range body length %d != Content-Range span %d for %q", ErrRemoteSnapshotStale, len(data), wantLen, key)
	}
	return RangeResponse{
		Data:      data,
		TotalSize: crTotal,
		ETag:      respETag,
	}, nil
}

// parseContentRange parses "bytes <start>-<end>/<total>" where total is a
// non-negative integer.
func parseContentRange(header string) (start, end, total int64, err error) {
	h := strings.TrimSpace(header)
	if !strings.HasPrefix(h, "bytes ") {
		return 0, 0, 0, fmt.Errorf("invalid Content-Range %q", header)
	}
	rest := strings.TrimSpace(strings.TrimPrefix(h, "bytes "))
	slash := strings.IndexByte(rest, '/')
	if slash <= 0 || slash == len(rest)-1 {
		return 0, 0, 0, fmt.Errorf("invalid Content-Range %q", header)
	}
	rangePart := rest[:slash]
	totalPart := rest[slash+1:]
	dash := strings.IndexByte(rangePart, '-')
	if dash <= 0 || dash == len(rangePart)-1 {
		return 0, 0, 0, fmt.Errorf("invalid Content-Range %q", header)
	}
	start, err = strconv.ParseInt(rangePart[:dash], 10, 64)
	if err != nil || start < 0 {
		return 0, 0, 0, fmt.Errorf("invalid Content-Range start in %q", header)
	}
	end, err = strconv.ParseInt(rangePart[dash+1:], 10, 64)
	if err != nil || end < start {
		return 0, 0, 0, fmt.Errorf("invalid Content-Range end in %q", header)
	}
	total, err = strconv.ParseInt(totalPart, 10, 64)
	if err != nil || total <= 0 || end >= total {
		return 0, 0, 0, fmt.Errorf("invalid Content-Range total in %q", header)
	}
	return start, end, total, nil
}

// FSBackend implements Backend, VerifiedRangeBackend, GetWithETagBackend,
// ConditionalBackend, DeleteBackend, ListBackend, and StreamingPutBackend
// backed by a local filesystem directory (useful for tests, staging, and local
// mirrors). FSBackend targets local POSIX and Windows filesystems (using OS
// kernel locks for cross-process CAS serialization on Unix and Windows, and
// in-process-only serialization on other targets); it is not intended for
// multi-client NFS or network mounts where kernel locks are local to a single
// host.
type FSBackend struct {
	publicFiles bool // Only for explicitly public static exports.
	Root        string

	mu        sync.Mutex
	etagCache map[string]fsETagCacheEntry
}

type fsETagCacheEntry struct {
	info os.FileInfo
	etag string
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

func (b *FSBackend) getCachedETagLocked(cleanKey string, info os.FileInfo) (string, bool) {
	if b.etagCache == nil || info == nil {
		return "", false
	}
	entry, ok := b.etagCache[cleanKey]
	if !ok || entry.info == nil {
		return "", false
	}
	if entry.info.Size() == info.Size() &&
		entry.info.ModTime().Equal(info.ModTime()) &&
		os.SameFile(entry.info, info) {
		return entry.etag, true
	}
	return "", false
}

func (b *FSBackend) putCachedETagLocked(cleanKey string, info os.FileInfo, etag string) {
	if info == nil || etag == "" {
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
		info: info,
		etag: etag,
	}
}

func hashReaderSHA256ETag(r io.Reader) (string, int64, error) {
	h := sha256.New()
	n, err := io.Copy(h, r)
	if err != nil {
		return "", n, err
	}
	return `"` + hex.EncodeToString(h.Sum(nil)) + `"`, n, nil
}

func hashOpenFileETag(f *os.File) (string, error) {
	etag, _, err := hashReaderSHA256ETag(f)
	return etag, err
}

func (b *FSBackend) objectETagFromFile(cleanKey string, f *os.File, info os.FileInfo) (string, error) {
	b.mu.Lock()
	etag, ok := b.getCachedETagLocked(cleanKey, info)
	b.mu.Unlock()
	if ok {
		return etag, nil
	}
	sr := io.NewSectionReader(f, 0, info.Size())
	etag, _, err := hashReaderSHA256ETag(sr)
	if err != nil {
		return "", err
	}
	b.mu.Lock()
	b.putCachedETagLocked(cleanKey, info, etag)
	b.mu.Unlock()
	return etag, nil
}

func (b *FSBackend) writeTempFileBytes(dir string, data []byte) (string, string, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", "", err
	}
	tmp, err := os.CreateTemp(dir, ".objstore-*.tmp")
	if err != nil {
		return "", "", err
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
			return "", "", err
		}
	}
	if b.publicFiles {
		if err := tmp.Chmod(0644); err != nil {
			_ = tmp.Close()
			return "", "", err
		}
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return "", "", err
	}
	if err := tmp.Close(); err != nil {
		return "", "", err
	}
	keep = true
	return tmpName, formatSHA256ETag(sum), nil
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
	tmpPath, etag, err := b.writeTempFileBytes(filepath.Dir(full), data)
	if err != nil {
		return err
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	unlock, err := b.lockRootForMutation(ctx)
	if err != nil {
		return err
	}
	defer unlock()

	if err := os.Rename(tmpPath, full); err != nil {
		return err
	}
	cleanup = false
	info, statErr := os.Stat(full)
	b.mu.Lock()
	if statErr == nil {
		b.putCachedETagLocked(cleanKey, info, etag)
	} else {
		delete(b.etagCache, cleanKey)
	}
	b.mu.Unlock()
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
	data, err := io.ReadAll(f)
	if err != nil {
		return nil, "", err
	}
	etag := formatSHA256ETag(sha256.Sum256(data))
	b.mu.Lock()
	b.putCachedETagLocked(cleanKey, info, etag)
	b.mu.Unlock()
	return data, etag, nil
}

// Stat returns size and ETag metadata for key, mapping os.ErrNotExist to ErrNotFound.
// Both size and ETag are derived from the same open file descriptor so concurrent
// updates cannot mix metadata and content hash across versions.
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
	f, info, err := openRegularNoBlock(full)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, errFSNonRegular) {
			return ObjectMeta{}, fmt.Errorf("%w: %s", ErrNotFound, key)
		}
		return ObjectMeta{}, err
	}
	defer func() { _ = f.Close() }()

	etag, err := b.objectETagFromFile(cleanKey, f, info)
	if err != nil {
		return ObjectMeta{}, err
	}
	return ObjectMeta{
		Size: info.Size(),
		ETag: etag,
	}, nil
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

// GetRangeVerified reads [offset, offset+length) from key and verifies size
// and ETag consistency before returning.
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
	f, info, err := openRegularNoBlock(full)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, errFSNonRegular) {
			if expectedSize >= 0 || expectedETag != "" {
				return RangeResponse{}, fmt.Errorf("%w: %s", ErrRemoteSnapshotStale, key)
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
	etag, err := b.objectETagFromFile(cleanKey, f, info)
	if err != nil {
		return RangeResponse{}, err
	}
	if expectedETag != "" && !etagsMatch(etag, expectedETag) {
		return RangeResponse{}, fmt.Errorf("%w: ETag %q != expected %q for %q", ErrRemoteSnapshotStale, etag, expectedETag, key)
	}
	avail := size - offset
	want := length
	if want > avail {
		want = avail
	}
	buf := make([]byte, want)
	n, err := f.ReadAt(buf, offset)
	if err != nil && !errors.Is(err, io.EOF) {
		return RangeResponse{}, err
	}
	if int64(n) != want {
		return RangeResponse{}, fmt.Errorf("%w: short read %d != %d for %q", ErrRemoteSnapshotStale, n, want, key)
	}
	return RangeResponse{
		Data:      buf,
		TotalSize: size,
		ETag:      etag,
	}, nil
}
