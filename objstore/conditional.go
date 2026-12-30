package objstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
)

const (
	unsignedPayloadSHA256 = "UNSIGNED-PAYLOAD"

	// maxStreamingSeekHashBytes bounds the size of seekable PutReader inputs
	// pre-hashed for strict SigV4 payload signatures before falling back to
	// UNSIGNED-PAYLOAD streaming.
	maxStreamingSeekHashBytes int64 = 16 << 20 // 16 MiB
)

// ErrPreconditionFailed is returned when a conditional object-store write
// (PutIfAbsent or PutIfMatch) fails because the target object already exists
// or its ETag does not match expectedETag.
var ErrPreconditionFailed = errors.New("objstore: precondition failed")

// ErrConditionalRequestConflict is returned when an S3-compatible server
// responds with HTTP 409 ConditionalRequestConflict during a conditional PUT.
// It wraps ErrPreconditionFailed for backwards compatibility with callers that
// check errors.Is(err, ErrPreconditionFailed), while allowing callers such as
// StageIncrementalSnapshot to retry concurrent-write conflicts rather than
// assuming the target object already exists.
var ErrConditionalRequestConflict = fmt.Errorf("%w: conditional request conflict", ErrPreconditionFailed)

// ErrConditionalPutMissingETag is returned when an HTTP conditional PUT
// (If-None-Match or If-Match) commits with a 2xx response that omits ETag.
var ErrConditionalPutMissingETag = errors.New("objstore: conditional put committed without ETag")

type precomputedSHA256ContextKey struct{}

type precomputedSHA256Hint struct {
	reader *os.File
	offset int64
	size   int64
	sha256 string
}

func withPrecomputedSHA256(ctx context.Context, r *os.File, offset, size int64, sha string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if r == nil || size <= 0 || offset < 0 || !isValidSHA256Hex(sha) {
		return ctx
	}
	return context.WithValue(ctx, precomputedSHA256ContextKey{}, precomputedSHA256Hint{
		reader: r,
		offset: offset,
		size:   size,
		sha256: strings.ToLower(sha),
	})
}

// bytePreservingReaderUnwrapper is optionally implemented by unexported or
// instrumentation reader wrappers (such as objstore/meter's
// countingReadAtSeeker) that forward every Read/ReadAt/Seek byte-for-byte
// without altering content or position.
type bytePreservingReaderUnwrapper interface {
	UnwrapBytePreservingReader() (io.Reader, bool)
}

func precomputedSHA256FromContext(ctx context.Context, r io.Reader, offset, size int64) string {
	if ctx == nil || r == nil {
		return ""
	}
	cur := r
	var f *os.File
	for depth := 0; depth <= maxBackendUnwrapDepth; depth++ {
		if file, ok := cur.(*os.File); ok {
			f = file
			break
		}
		if depth == maxBackendUnwrapDepth {
			return ""
		}
		uw, ok := cur.(bytePreservingReaderUnwrapper)
		if !ok {
			return ""
		}
		next, ok := uw.UnwrapBytePreservingReader()
		if !ok || next == nil {
			return ""
		}
		cur = next
	}
	if f == nil {
		return ""
	}
	hint, ok := ctx.Value(precomputedSHA256ContextKey{}).(precomputedSHA256Hint)
	if !ok || hint.reader != f || hint.offset != offset || hint.size != size || !isValidSHA256Hex(hint.sha256) {
		return ""
	}
	return hint.sha256
}

// ConditionalBackend is an optional Backend extension providing atomic
// compare-and-swap (CAS) object writes using S3/HTTP conditional headers
// (If-None-Match: * and If-Match: <etag>) or local atomic primitives.
type ConditionalBackend interface {
	// PutIfAbsent creates key only if it does not already exist, returning the
	// committed normalized ETag on success or ErrPreconditionFailed if key
	// already exists.
	PutIfAbsent(ctx context.Context, key string, data []byte, contentType string) (etag string, err error)

	// PutIfMatch replaces key only if its current ETag matches expectedETag,
	// returning the new committed normalized ETag on success or
	// ErrPreconditionFailed if key does not exist or its ETag differs.
	PutIfMatch(ctx context.Context, key string, data []byte, contentType, expectedETag string) (etag string, err error)
}

// DeleteBackend is an optional Backend extension for idempotent object removal.
type DeleteBackend interface {
	// Delete removes key from the backend. Deleting a non-existent key succeeds
	// idempotently.
	Delete(ctx context.Context, key string) error
}

// StreamingPutBackend is an optional Backend extension that streams uploads
// from an io.Reader without buffering the entire payload in Go heap when size
// is known (size >= 0).
type StreamingPutBackend interface {
	// PutReader uploads payload bytes from r to key. When size >= 0, exactly
	// size bytes are read and streamed without buffering the full payload in
	// heap. Returns the committed normalized ETag when provided by the backend.
	PutReader(ctx context.Context, key string, r io.Reader, size int64, contentType string) (etag string, err error)
}

// ConditionalStreamingPutBackend is an optional Backend extension that streams
// conditional create uploads from an io.Reader without buffering the entire
// payload in Go heap when size is known (size >= 0).
type ConditionalStreamingPutBackend interface {
	// PutReaderIfAbsent creates key only if it does not already exist,
	// streaming payload bytes from r without buffering the full payload in
	// heap when size >= 0. Returns the committed normalized ETag on success or
	// ErrPreconditionFailed if key already exists.
	PutReaderIfAbsent(ctx context.Context, key string, r io.Reader, size int64, contentType string) (etag string, err error)
}

var (
	_ Backend                        = (*HTTPBackend)(nil)
	_ VerifiedRangeBackend           = (*HTTPBackend)(nil)
	_ GetWithETagBackend             = (*HTTPBackend)(nil)
	_ ConditionalBackend             = (*HTTPBackend)(nil)
	_ DeleteBackend                  = (*HTTPBackend)(nil)
	_ StreamingPutBackend            = (*HTTPBackend)(nil)
	_ ConditionalStreamingPutBackend = (*HTTPBackend)(nil)
	_ ListBackend                    = (*HTTPBackend)(nil)

	_ Backend                        = (*FSBackend)(nil)
	_ VerifiedRangeBackend           = (*FSBackend)(nil)
	_ GetWithETagBackend             = (*FSBackend)(nil)
	_ ConditionalBackend             = (*FSBackend)(nil)
	_ DeleteBackend                  = (*FSBackend)(nil)
	_ StreamingPutBackend            = (*FSBackend)(nil)
	_ ConditionalStreamingPutBackend = (*FSBackend)(nil)
	_ ListBackend                    = (*FSBackend)(nil)
)

func normalizeETag(etag string) string {
	return strings.TrimSpace(etag)
}

func formatSHA256ETag(sum [sha256.Size]byte) string {
	return `"` + hex.EncodeToString(sum[:]) + `"`
}

func isWeakETag(etag string) bool {
	return strings.HasPrefix(etag, "W/") || strings.HasPrefix(etag, "w/")
}

// etagsMatch performs strong ETag equality matching RFC 7232 quoted ETags and
// accepting unquoted strong equivalents (e.g. "abc" == abc), while rejecting
// weak ETags (W/"...") for strong CAS comparisons.
func etagsMatch(actual, expected string) bool {
	a := strings.TrimSpace(actual)
	e := strings.TrimSpace(expected)
	if a == "" || e == "" {
		return false
	}
	if isWeakETag(a) || isWeakETag(e) {
		return false
	}
	if a == e {
		return true
	}
	return strings.Trim(a, `"`) == strings.Trim(e, `"`)
}

type s3ErrorResponseXML struct {
	XMLName xml.Name `xml:"Error"`
	Code    string   `xml:"Code"`
}

func isS3ConditionalConflictBody(body []byte) bool {
	if len(body) == 0 {
		return false
	}
	var parsed s3ErrorResponseXML
	if err := xml.Unmarshal(body, &parsed); err != nil {
		return false
	}
	return strings.TrimSpace(parsed.Code) == "ConditionalRequestConflict"
}

func validateExpectedETag(expectedETag string) (string, error) {
	trimmed := strings.TrimSpace(expectedETag)
	if trimmed == "" {
		return "", errors.New("objstore: PutIfMatch requires non-empty expectedETag")
	}
	if trimmed == "*" {
		return "", errors.New(`objstore: PutIfMatch expectedETag must not be wildcard "*"`)
	}
	return trimmed, nil
}

type exactSizeReader struct {
	r         io.Reader
	remaining int64
}

func (e *exactSizeReader) Read(p []byte) (int, error) {
	if e.remaining <= 0 {
		return 0, io.EOF
	}
	if int64(len(p)) > e.remaining {
		p = p[:e.remaining]
	}
	n, err := e.r.Read(p)
	e.remaining -= int64(n)
	if errors.Is(err, io.EOF) && e.remaining > 0 {
		return n, io.ErrUnexpectedEOF
	}
	return n, err
}

func (b *HTTPBackend) mutationHTTPClient(expectedMethod string) *http.Client {
	base := b.httpClient()
	cloned := *base
	prev := cloned.CheckRedirect
	var originCheck func(*http.Request, []*http.Request) error
	var originErr error
	if b != nil && strings.TrimSpace(b.BaseURL) != "" {
		originCheck, originErr = sameOriginRedirectCheck(b.BaseURL, prev)
	}
	cloned.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		if req == nil || req.Method != expectedMethod {
			method := ""
			if req != nil {
				method = req.Method
			}
			return fmt.Errorf("objstore: refused method-changing redirect from %s to %s", expectedMethod, method)
		}
		if originErr != nil {
			return originErr
		}
		if originCheck != nil {
			return originCheck(req, via)
		}
		if prev != nil {
			return prev(req, via)
		}
		if len(via) >= 10 {
			return errors.New("stopped after 10 redirects")
		}
		return nil
	}
	return &cloned
}

func (b *HTTPBackend) putBytes(ctx context.Context, key string, data []byte, contentType, condHeader, condValue string) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	u, err := b.resolveURL(key)
	if err != nil {
		return "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, u, bytes.NewReader(data))
	if err != nil {
		return "", err
	}
	req.ContentLength = int64(len(data))
	b.applyHeaders(req)
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	if condHeader != "" {
		req.Header.Del("If-Match")
		req.Header.Del("If-None-Match")
		req.Header.Set(condHeader, condValue)
	}

	resp, err := b.mutationHTTPClient(http.MethodPut).Do(req)
	if err != nil {
		return "", err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()
	if resp.Request != nil && resp.Request.Method != http.MethodPut {
		return "", fmt.Errorf("objstore: PUT %q unexpectedly redirected to %s (status %d)", key, resp.Request.Method, resp.StatusCode)
	}

	switch resp.StatusCode {
	case http.StatusOK, http.StatusCreated, http.StatusNoContent:
		etag := normalizeETag(resp.Header.Get("ETag"))
		if condHeader != "" && !isStrongETag(etag) {
			return "", fmt.Errorf("objstore: conditional PUT %q (%s: %s) committed (status %d) without returning a strong ETag (got %q): %w", key, condHeader, condValue, resp.StatusCode, etag, ErrConditionalPutMissingETag)
		}
		return etag, nil
	case http.StatusPreconditionFailed:
		if condHeader != "" {
			return "", fmt.Errorf("%w: PUT %q (%s: %s) status %d", ErrPreconditionFailed, key, condHeader, condValue, resp.StatusCode)
		}
	case http.StatusConflict:
		if condHeader != "" {
			errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
			if isS3ConditionalConflictBody(errBody) {
				return "", fmt.Errorf("%w: PUT %q (%s: %s) status %d", ErrConditionalRequestConflict, key, condHeader, condValue, resp.StatusCode)
			}
		}
	case http.StatusNotFound:
		if condHeader == "If-Match" {
			return "", fmt.Errorf("%w: PUT %q (%s: %s) status %d", ErrPreconditionFailed, key, condHeader, condValue, resp.StatusCode)
		}
	}
	return "", fmt.Errorf("objstore: PUT %q failed with status %d", key, resp.StatusCode)
}

// PutIfAbsent creates key using HTTP PUT with If-None-Match: *. HTTP 412 and
// S3 ConditionalRequestConflict HTTP 409 responses are mapped to
// ErrPreconditionFailed.
func (b *HTTPBackend) PutIfAbsent(ctx context.Context, key string, data []byte, contentType string) (string, error) {
	return b.putBytes(ctx, key, data, contentType, "If-None-Match", "*")
}

// PutIfMatch updates key using HTTP PUT with If-Match: <expectedETag>. HTTP
// 412, HTTP 404, and S3 ConditionalRequestConflict HTTP 409 responses are
// mapped to ErrPreconditionFailed.
func (b *HTTPBackend) PutIfMatch(ctx context.Context, key string, data []byte, contentType, expectedETag string) (string, error) {
	expected, err := validateExpectedETag(expectedETag)
	if err != nil {
		return "", err
	}
	return b.putBytes(ctx, key, data, contentType, "If-Match", expected)
}

// PutReader streams data from r to key using HTTP PUT without buffering the
// full payload in heap. size must be >= 0 (S3 rejects unknown Content-Length
// with HTTP 411). When size == 0, r may be nil and http.NoBody is sent. When
// the caller did not pre-set X-Amz-Content-Sha256, seekable readers with
// size <= 16 MiB are pre-hashed for strict SigV4 payload verification, while
// non-seekable or >16 MiB readers use X-Amz-Content-Sha256: UNSIGNED-PAYLOAD.
func (b *HTTPBackend) PutReader(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return b.putReader(ctx, key, r, size, contentType, "", "")
}

// PutReaderIfAbsent creates key using HTTP PUT with If-None-Match: *,
// streaming payload bytes from r without buffering the full payload in heap.
// HTTP 412 and S3 ConditionalRequestConflict HTTP 409 responses are mapped to
// ErrPreconditionFailed.
func (b *HTTPBackend) PutReaderIfAbsent(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return b.putReader(ctx, key, r, size, contentType, "If-None-Match", "*")
}

func (b *HTTPBackend) putReader(ctx context.Context, key string, r io.Reader, size int64, contentType, condHeader, condValue string) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if size < 0 {
		return "", fmt.Errorf("objstore: PutReader requires non-negative size (got %d)", size)
	}
	if r == nil && size > 0 {
		return "", errors.New("objstore: PutReader reader is nil for non-zero size")
	}
	u, err := b.resolveURL(key)
	if err != nil {
		return "", err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPut, u, nil)
	if err != nil {
		return "", err
	}
	b.applyHeaders(req)
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	if condHeader != "" {
		req.Header.Del("If-Match")
		req.Header.Del("If-None-Match")
		req.Header.Set(condHeader, condValue)
	}
	presetHash := strings.TrimSpace(req.Header.Get("X-Amz-Content-Sha256"))

	var (
		advanceSeeker io.Seeker
		advanceTo     int64
	)
	if size == 0 {
		req.Body = http.NoBody
		req.ContentLength = 0
		req.GetBody = func() (io.ReadCloser, error) {
			return http.NoBody, nil
		}
	} else {
		configured := false
		// When r supports BOTH io.ReaderAt and io.Seeker (e.g. *os.File on a
		// regular file, *bytes.Reader, *strings.Reader, *io.SectionReader),
		// build independent SectionReaders per attempt so concurrent retries
		// (such as S3 Express 403 session refresh) never race with an in-flight
		// transport read loop, and advance the seeker cursor to baseOff+size on
		// success so consecutive PutReader calls match FSBackend/MemoryBackend.
		if ra, okRA := r.(io.ReaderAt); okRA {
			if s, okSeek := r.(io.Seeker); okSeek {
				if baseOff, seekErr := s.Seek(0, io.SeekCurrent); seekErr == nil {
					effectiveHash := presetHash
					if (effectiveHash == "" || strings.EqualFold(effectiveHash, unsignedPayloadSHA256)) && size > 0 {
						if ctxSHA := precomputedSHA256FromContext(ctx, r, baseOff, size); ctxSHA != "" {
							effectiveHash = ctxSHA
							req.Header.Set("X-Amz-Content-Sha256", ctxSHA)
						}
					}
					if effectiveHash == "" {
						if size <= maxStreamingSeekHashBytes {
							h := sha256.New()
							n, copyErr := io.Copy(h, io.NewSectionReader(ra, baseOff, size))
							if copyErr != nil {
								return "", copyErr
							}
							if n != size {
								return "", fmt.Errorf("objstore: PutReader short read for %q: got %d bytes, want %d", key, n, size)
							}
							req.Header.Set("X-Amz-Content-Sha256", hex.EncodeToString(h.Sum(nil)))
						} else {
							req.Header.Set("X-Amz-Content-Sha256", unsignedPayloadSHA256)
						}
					}
					newSectionBody := func() io.ReadCloser {
						return io.NopCloser(&exactSizeReader{
							r:         io.NewSectionReader(ra, baseOff, size),
							remaining: size,
						})
					}
					req.Body = newSectionBody()
					req.ContentLength = size
					req.GetBody = func() (io.ReadCloser, error) {
						return newSectionBody(), nil
					}
					advanceSeeker = s
					advanceTo = baseOff + size
					configured = true
				}
			}
		}
		if !configured {
			if rs, ok := r.(io.ReadSeeker); ok {
				if startPos, seekErr := rs.Seek(0, io.SeekCurrent); seekErr == nil {
					if presetHash == "" {
						if size <= maxStreamingSeekHashBytes {
							h := sha256.New()
							n, copyErr := io.Copy(h, io.LimitReader(rs, size))
							if copyErr != nil {
								return "", copyErr
							}
							if n != size {
								return "", fmt.Errorf("objstore: PutReader short read for %q: got %d bytes, want %d", key, n, size)
							}
							if _, rewindErr := rs.Seek(startPos, io.SeekStart); rewindErr != nil {
								return "", rewindErr
							}
							req.Header.Set("X-Amz-Content-Sha256", hex.EncodeToString(h.Sum(nil)))
						} else {
							req.Header.Set("X-Amz-Content-Sha256", unsignedPayloadSHA256)
						}
					}
					// Do not install an unsynchronized rewinding GetBody when r
					// lacks io.ReaderAt, avoiding data races with an in-flight
					// transport read loop on early retries.
					req.Body = io.NopCloser(&exactSizeReader{r: rs, remaining: size})
					req.ContentLength = size
					req.GetBody = nil
					configured = true
				}
			}
		}
		if !configured {
			if presetHash == "" {
				req.Header.Set("X-Amz-Content-Sha256", unsignedPayloadSHA256)
			}
			req.Body = io.NopCloser(&exactSizeReader{r: r, remaining: size})
			req.ContentLength = size
			req.GetBody = nil
		}
	}

	resp, err := b.mutationHTTPClient(http.MethodPut).Do(req)
	if err != nil {
		return "", err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()
	if resp.Request != nil && resp.Request.Method != http.MethodPut {
		return "", fmt.Errorf("objstore: PUT %q unexpectedly redirected to %s (status %d)", key, resp.Request.Method, resp.StatusCode)
	}
	switch resp.StatusCode {
	case http.StatusOK, http.StatusCreated, http.StatusNoContent:
		etag := normalizeETag(resp.Header.Get("ETag"))
		if condHeader != "" && !isStrongETag(etag) {
			missingErr := fmt.Errorf("objstore: conditional PUT %q (%s: %s) committed (status %d) without returning a strong ETag (got %q): %w", key, condHeader, condValue, resp.StatusCode, etag, ErrConditionalPutMissingETag)
			if advanceSeeker != nil {
				if _, seekErr := advanceSeeker.Seek(advanceTo, io.SeekStart); seekErr != nil {
					return "", errors.Join(missingErr, fmt.Errorf("objstore: advance PutReader cursor for %q: %w", key, seekErr))
				}
			}
			return "", missingErr
		}
		if advanceSeeker != nil {
			if _, seekErr := advanceSeeker.Seek(advanceTo, io.SeekStart); seekErr != nil {
				return "", fmt.Errorf("objstore: advance PutReader cursor for %q: %w", key, seekErr)
			}
		}
		return etag, nil
	case http.StatusPreconditionFailed:
		if condHeader != "" {
			return "", fmt.Errorf("%w: PUT %q (%s: %s) status %d", ErrPreconditionFailed, key, condHeader, condValue, resp.StatusCode)
		}
	case http.StatusConflict:
		if condHeader != "" {
			errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
			if isS3ConditionalConflictBody(errBody) {
				return "", fmt.Errorf("%w: PUT %q (%s: %s) status %d", ErrConditionalRequestConflict, key, condHeader, condValue, resp.StatusCode)
			}
		}
	case http.StatusNotFound:
		if condHeader == "If-Match" {
			return "", fmt.Errorf("%w: PUT %q (%s: %s) status %d", ErrPreconditionFailed, key, condHeader, condValue, resp.StatusCode)
		}
	}
	return "", fmt.Errorf("objstore: PUT %q failed with status %d", key, resp.StatusCode)
}

func (b *FSBackend) linkTempFileIfAbsentLocked(key, cleanKey, full string, pub *fsTempPublication) error {
	if _, statErr := os.Stat(full); statErr == nil {
		return fmt.Errorf("%w: key %q already exists", ErrPreconditionFailed, key)
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return statErr
	}

	usedLink := true
	if linkErr := os.Link(pub.path, full); linkErr != nil {
		if errors.Is(linkErr, os.ErrExist) {
			return fmt.Errorf("%w: key %q already exists", ErrPreconditionFailed, key)
		}
		// Fallback for filesystems without hard-link support (e.g. some Windows
		// or FUSE mounts): root lock serializes writers and os.Rename publishes
		// complete synced bytes atomically.
		if _, statErr := os.Stat(full); statErr == nil {
			return fmt.Errorf("%w: key %q already exists", ErrPreconditionFailed, key)
		} else if !errors.Is(statErr, os.ErrNotExist) {
			return statErr
		}
		if renameErr := os.Rename(pub.path, full); renameErr != nil {
			return renameErr
		}
		usedLink = false
	} else {
		_ = os.Remove(pub.path)
	}

	// Hard-link publication bumps ctime (and unlinking bumps it again), which
	// can fall in the same coarse filesystem timestamp tick. Only allow verified
	// cache seeding on the direct os.Rename path.
	pub.finish(b, cleanKey, !usedLink)
	return nil
}

func (b *FSBackend) writeTempFileReader(ctx context.Context, dir, key string, r io.Reader, size int64) (fsTempPublication, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fsTempPublication{}, err
	}
	tmp, err := os.CreateTemp(dir, ".objstore-*.tmp")
	if err != nil {
		return fsTempPublication{}, err
	}
	tmpPath := tmp.Name()
	keep := false
	defer func() {
		if !keep {
			if tmp != nil {
				_ = tmp.Close()
				tmp = nil
			}
			_ = os.Remove(tmpPath)
		}
	}()

	h := sha256.New()
	if size > 0 {
		n, copyErr := io.Copy(io.MultiWriter(tmp, h), newCtxReader(ctx, &exactSizeReader{r: r, remaining: size}))
		if copyErr != nil {
			return fsTempPublication{}, copyErr
		}
		if n != size {
			return fsTempPublication{}, fmt.Errorf("objstore: PutReader short read for %q: got %d bytes, want %d", key, n, size)
		}
	}
	if b.publicFiles {
		if err := tmp.Chmod(0644); err != nil {
			return fsTempPublication{}, err
		}
	}
	if err := tmp.Sync(); err != nil {
		return fsTempPublication{}, err
	}
	var (
		preID fsFileIdentity
		okPre bool
	)
	if info, statErr := tmp.Stat(); statErr == nil {
		preID, okPre = fsFileIdentityOfFile(tmp, info)
	}
	pub := fsTempPublication{
		path:  tmpPath,
		preID: preID,
		okPre: okPre,
		size:  size,
		etag:  `"` + hex.EncodeToString(h.Sum(nil)) + `"`,
	}
	if fsKeepTempOpenAcrossRename {
		pub.file = tmp
		tmp = nil
	} else {
		closeErr := tmp.Close()
		tmp = nil
		if closeErr != nil {
			return fsTempPublication{}, closeErr
		}
	}
	keep = true
	return pub, nil
}

// PutIfAbsent atomically creates key on the local filesystem only if it does
// not already exist, returning its quoted SHA-256 ETag or ErrPreconditionFailed.
func (b *FSBackend) PutIfAbsent(ctx context.Context, key string, data []byte, _ string) (string, error) {
	if !fsSupportsCrossProcessCAS {
		return "", fmt.Errorf("objstore: FSBackend conditional CAS requires OS cross-process file locking: %w", errors.ErrUnsupported)
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return "", err
		}
	}
	cleanKey, full, err := b.resolveKeyAndPath(key)
	if err != nil {
		return "", err
	}
	pub, err := b.writeTempFileBytes(filepath.Dir(full), data)
	if err != nil {
		return "", err
	}
	defer pub.cleanup()

	unlock, err := b.lockRootForMutation(ctx)
	if err != nil {
		return "", err
	}
	defer unlock()

	if err := b.linkTempFileIfAbsentLocked(key, cleanKey, full, &pub); err != nil {
		return "", err
	}
	return pub.etag, nil
}

// PutIfMatch atomically replaces key on the local filesystem only if key exists
// and its current ETag equals expectedETag.
func (b *FSBackend) PutIfMatch(ctx context.Context, key string, data []byte, _, expectedETag string) (string, error) {
	if !fsSupportsCrossProcessCAS {
		return "", fmt.Errorf("objstore: FSBackend conditional CAS requires OS cross-process file locking: %w", errors.ErrUnsupported)
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return "", err
		}
	}
	expected, err := validateExpectedETag(expectedETag)
	if err != nil {
		return "", err
	}
	cleanKey, full, err := b.resolveKeyAndPath(key)
	if err != nil {
		return "", err
	}
	pub, err := b.writeTempFileBytes(filepath.Dir(full), data)
	if err != nil {
		return "", err
	}
	defer pub.cleanup()

	unlock, err := b.lockRootForMutation(ctx)
	if err != nil {
		return "", err
	}
	defer unlock()

	curFile, _, openErr := openRegularNoBlock(full)
	if openErr != nil {
		if errors.Is(openErr, os.ErrNotExist) || errors.Is(openErr, errFSNonRegular) {
			return "", fmt.Errorf("%w: key %q does not exist", ErrPreconditionFailed, key)
		}
		return "", openErr
	}
	// Hash the open regular file directly under the root mutation lock rather
	// than trusting the (inode, size, mtime) ETag cache, so an external
	// in-place overwrite with preserved/restored mtime can never pass CAS.
	curETag, etagErr := hashOpenFileETagCtx(ctx, curFile)
	_ = curFile.Close()
	if etagErr != nil {
		return "", etagErr
	}
	if !etagsMatch(curETag, expected) {
		return "", fmt.Errorf("%w: key %q etag %s != expected %s", ErrPreconditionFailed, key, curETag, expected)
	}
	if err := replaceFSObject(pub.path, full); err != nil {
		return "", err
	}
	pub.finish(b, cleanKey, true)
	return pub.etag, nil
}

// PutReader streams payload bytes from r into a temporary file on disk and
// atomically renames it into place without buffering the payload in Go heap.
// size must be >= 0; when size == 0, r may be nil.
func (b *FSBackend) PutReader(ctx context.Context, key string, r io.Reader, size int64, _ string) (string, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return "", err
		}
	}
	if size < 0 {
		return "", fmt.Errorf("objstore: PutReader requires non-negative size (got %d)", size)
	}
	if r == nil && size > 0 {
		return "", errors.New("objstore: PutReader reader is nil for non-zero size")
	}
	cleanKey, full, err := b.resolveKeyAndPath(key)
	if err != nil {
		return "", err
	}
	pub, err := b.writeTempFileReader(ctx, filepath.Dir(full), key, r, size)
	if err != nil {
		return "", err
	}
	defer pub.cleanup()

	unlock, err := b.lockRootForMutation(ctx)
	if err != nil {
		return "", err
	}
	defer unlock()

	if err := replaceFSObject(pub.path, full); err != nil {
		return "", err
	}
	pub.finish(b, cleanKey, true)
	return pub.etag, nil
}

// PutReaderIfAbsent streams payload bytes from r into a temporary file on disk
// and atomically creates key only if it does not already exist, returning its
// quoted SHA-256 ETag or ErrPreconditionFailed without buffering in Go heap.
// size must be >= 0; when size == 0, r may be nil.
func (b *FSBackend) PutReaderIfAbsent(ctx context.Context, key string, r io.Reader, size int64, _ string) (string, error) {
	if !fsSupportsCrossProcessCAS {
		return "", fmt.Errorf("objstore: FSBackend conditional CAS requires OS cross-process file locking: %w", errors.ErrUnsupported)
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return "", err
		}
	}
	if size < 0 {
		return "", fmt.Errorf("objstore: PutReader requires non-negative size (got %d)", size)
	}
	if r == nil && size > 0 {
		return "", errors.New("objstore: PutReader reader is nil for non-zero size")
	}
	cleanKey, full, err := b.resolveKeyAndPath(key)
	if err != nil {
		return "", err
	}
	pub, err := b.writeTempFileReader(ctx, filepath.Dir(full), key, r, size)
	if err != nil {
		return "", err
	}
	defer pub.cleanup()

	unlock, err := b.lockRootForMutation(ctx)
	if err != nil {
		return "", err
	}
	defer unlock()

	if err := b.linkTempFileIfAbsentLocked(key, cleanKey, full, &pub); err != nil {
		return "", err
	}
	return pub.etag, nil
}
