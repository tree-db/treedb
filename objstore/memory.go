package objstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"
	"time"
)

type memoryObject struct {
	data         []byte
	contentType  string
	etag         string
	lastModified time.Time
}

// MemoryBackend is a thread-safe in-memory object-storage backend implementing
// Backend, VerifiedRangeBackend, GetWithETagBackend, ConditionalBackend,
// DeleteBackend, ListBackend, and StreamingPutBackend. All stored and returned
// byte slices are defensively copied so callers cannot mutate internal state.
type MemoryBackend struct {
	mu      sync.RWMutex
	objects map[string]memoryObject
	nowFn   func() time.Time
}

var (
	_ Backend              = (*MemoryBackend)(nil)
	_ VerifiedRangeBackend = (*MemoryBackend)(nil)
	_ GetWithETagBackend   = (*MemoryBackend)(nil)
	_ ConditionalBackend   = (*MemoryBackend)(nil)
	_ DeleteBackend        = (*MemoryBackend)(nil)
	_ ListBackend          = (*MemoryBackend)(nil)
	_ StreamingPutBackend  = (*MemoryBackend)(nil)
)

// NewMemoryBackend constructs an empty thread-safe MemoryBackend.
func NewMemoryBackend() *MemoryBackend {
	return &MemoryBackend{
		objects: make(map[string]memoryObject),
	}
}

// SetNow overrides the clock used to stamp object LastModified timestamps.
// Passing nil restores time.Now. Safe for concurrent use.
func (b *MemoryBackend) SetNow(fn func() time.Time) {
	b.mu.Lock()
	b.nowFn = fn
	b.mu.Unlock()
}

func (b *MemoryBackend) nowUTCLocked() time.Time {
	if b.nowFn != nil {
		return b.nowFn().UTC()
	}
	return time.Now().UTC()
}

func cloneBytes(src []byte) []byte {
	dst := make([]byte, len(src))
	copy(dst, src)
	return dst
}

// Put stores a defensive copy of data at key.
func (b *MemoryBackend) Put(ctx context.Context, key string, data []byte, contentType string) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	cleanKey, err := cleanObjectKey(key)
	if err != nil {
		return err
	}
	cp := cloneBytes(data)
	etag := formatSHA256ETag(sha256.Sum256(cp))

	b.mu.Lock()
	if b.objects == nil {
		b.objects = make(map[string]memoryObject)
	}
	b.objects[cleanKey] = memoryObject{
		data:         cp,
		contentType:  contentType,
		etag:         etag,
		lastModified: b.nowUTCLocked(),
	}
	b.mu.Unlock()
	return nil
}

// PutIfAbsent creates key only if it does not already exist, returning its
// quoted SHA-256 ETag or ErrPreconditionFailed.
func (b *MemoryBackend) PutIfAbsent(ctx context.Context, key string, data []byte, contentType string) (string, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return "", err
		}
	}
	cleanKey, err := cleanObjectKey(key)
	if err != nil {
		return "", err
	}
	cp := cloneBytes(data)
	etag := formatSHA256ETag(sha256.Sum256(cp))

	b.mu.Lock()
	defer b.mu.Unlock()
	if b.objects == nil {
		b.objects = make(map[string]memoryObject)
	}
	if _, exists := b.objects[cleanKey]; exists {
		return "", fmt.Errorf("%w: key %q already exists", ErrPreconditionFailed, key)
	}
	b.objects[cleanKey] = memoryObject{
		data:         cp,
		contentType:  contentType,
		etag:         etag,
		lastModified: b.nowUTCLocked(),
	}
	return etag, nil
}

// PutIfMatch updates key only if it exists and its current ETag matches
// expectedETag, returning the new quoted SHA-256 ETag or ErrPreconditionFailed.
func (b *MemoryBackend) PutIfMatch(ctx context.Context, key string, data []byte, contentType, expectedETag string) (string, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return "", err
		}
	}
	expected, err := validateExpectedETag(expectedETag)
	if err != nil {
		return "", err
	}
	cleanKey, err := cleanObjectKey(key)
	if err != nil {
		return "", err
	}
	cp := cloneBytes(data)
	etag := formatSHA256ETag(sha256.Sum256(cp))

	b.mu.Lock()
	defer b.mu.Unlock()
	existing, exists := b.objects[cleanKey]
	if !exists {
		return "", fmt.Errorf("%w: key %q does not exist", ErrPreconditionFailed, key)
	}
	if !etagsMatch(existing.etag, expected) {
		return "", fmt.Errorf("%w: key %q etag %s != expected %s", ErrPreconditionFailed, key, existing.etag, expected)
	}
	b.objects[cleanKey] = memoryObject{
		data:         cp,
		contentType:  contentType,
		etag:         etag,
		lastModified: b.nowUTCLocked(),
	}
	return etag, nil
}

// PutReader reads exactly size payload bytes from r and stores them at key,
// returning the quoted SHA-256 ETag. size must be >= 0; when size == 0, r may
// be nil.
func (b *MemoryBackend) PutReader(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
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
	cleanKey, err := cleanObjectKey(key)
	if err != nil {
		return "", err
	}
	data := make([]byte, size)
	if size > 0 {
		if _, err := io.ReadFull(r, data); err != nil {
			return "", err
		}
	}
	etag := formatSHA256ETag(sha256.Sum256(data))

	b.mu.Lock()
	if b.objects == nil {
		b.objects = make(map[string]memoryObject)
	}
	b.objects[cleanKey] = memoryObject{
		data:         data,
		contentType:  contentType,
		etag:         etag,
		lastModified: b.nowUTCLocked(),
	}
	b.mu.Unlock()
	return etag, nil
}

// Get returns a defensive copy of the object stored at key.
func (b *MemoryBackend) Get(ctx context.Context, key string) ([]byte, error) {
	data, _, err := b.GetWithETag(ctx, key)
	return data, err
}

// GetWithETag returns a defensive copy of the object stored at key together
// with its ETag atomically under a single read lock.
func (b *MemoryBackend) GetWithETag(ctx context.Context, key string) ([]byte, string, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, "", err
		}
	}
	cleanKey, err := cleanObjectKey(key)
	if err != nil {
		return nil, "", err
	}
	b.mu.RLock()
	obj, exists := b.objects[cleanKey]
	if !exists {
		b.mu.RUnlock()
		return nil, "", fmt.Errorf("%w: %s", ErrNotFound, key)
	}
	cp := cloneBytes(obj.data)
	etag := obj.etag
	b.mu.RUnlock()
	return cp, etag, nil
}

// OpenGetWithETag returns a streaming reader over the immutable stored bytes
// together with its ETag atomically under a single read lock (without cloning
// the full payload). Callers must close body.
func (b *MemoryBackend) OpenGetWithETag(ctx context.Context, key string) (io.ReadCloser, string, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, "", err
		}
	}
	cleanKey, err := cleanObjectKey(key)
	if err != nil {
		return nil, "", err
	}
	b.mu.RLock()
	obj, exists := b.objects[cleanKey]
	if !exists {
		b.mu.RUnlock()
		return nil, "", fmt.Errorf("%w: %s", ErrNotFound, key)
	}
	data := obj.data
	etag := obj.etag
	b.mu.RUnlock()
	return io.NopCloser(bytes.NewReader(data)), etag, nil
}

// Stat returns size and ETag metadata for key.
func (b *MemoryBackend) Stat(ctx context.Context, key string) (ObjectMeta, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return ObjectMeta{}, err
		}
	}
	cleanKey, err := cleanObjectKey(key)
	if err != nil {
		return ObjectMeta{}, err
	}
	b.mu.RLock()
	obj, exists := b.objects[cleanKey]
	b.mu.RUnlock()
	if !exists {
		return ObjectMeta{}, fmt.Errorf("%w: %s", ErrNotFound, key)
	}
	return ObjectMeta{
		Size: int64(len(obj.data)),
		ETag: obj.etag,
	}, nil
}

// GetRange reads [offset, offset+length) from key.
func (b *MemoryBackend) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	res, err := b.GetRangeVerified(ctx, key, offset, length, -1, "")
	if err != nil {
		return nil, err
	}
	return res.Data, nil
}

// GetRangeVerified reads [offset, offset+length) from key and verifies size
// and ETag consistency before returning a defensive copy of the range bytes.
func (b *MemoryBackend) GetRangeVerified(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (RangeResponse, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return RangeResponse{}, err
		}
	}
	if offset < 0 || length <= 0 {
		return RangeResponse{}, fmt.Errorf("objstore: invalid range offset=%d length=%d", offset, length)
	}
	cleanKey, err := cleanObjectKey(key)
	if err != nil {
		return RangeResponse{}, err
	}
	b.mu.RLock()
	obj, exists := b.objects[cleanKey]
	if !exists {
		b.mu.RUnlock()
		if expectedSize >= 0 || expectedETag != "" {
			return RangeResponse{}, fmt.Errorf("%w: %w: %s", ErrRemoteSnapshotStale, ErrNotFound, key)
		}
		return RangeResponse{}, fmt.Errorf("%w: %s", ErrNotFound, key)
	}
	size := int64(len(obj.data))
	etag := obj.etag
	if expectedSize >= 0 && size != expectedSize {
		b.mu.RUnlock()
		return RangeResponse{}, fmt.Errorf("%w: size %d != expected %d for %q", ErrRemoteSnapshotStale, size, expectedSize, key)
	}
	if expectedETag != "" && !etagsMatch(etag, expectedETag) {
		b.mu.RUnlock()
		return RangeResponse{}, fmt.Errorf("%w: ETag %q != expected %q for %q", ErrRemoteSnapshotStale, etag, expectedETag, key)
	}
	if offset >= size {
		b.mu.RUnlock()
		return RangeResponse{}, fmt.Errorf("%w: offset %d >= size %d for %q", ErrRemoteSnapshotStale, offset, size, key)
	}
	avail := size - offset
	want := length
	if want > avail {
		want = avail
	}
	cp := cloneBytes(obj.data[offset : offset+want])
	b.mu.RUnlock()
	return RangeResponse{
		Data:      cp,
		TotalSize: size,
		ETag:      etag,
	}, nil
}

// Delete removes key idempotently.
func (b *MemoryBackend) Delete(ctx context.Context, key string) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	cleanKey, err := cleanObjectKey(key)
	if err != nil {
		return err
	}
	b.mu.Lock()
	delete(b.objects, cleanKey)
	b.mu.Unlock()
	return nil
}

// List returns sorted ObjectEntry pages matching prefix with cursor pagination.
func (b *MemoryBackend) List(ctx context.Context, prefix, cursor string, maxKeys int) (ListPage, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return ListPage{}, err
		}
	}
	cleanPrefix, err := cleanListPrefix(prefix)
	if err != nil {
		return ListPage{}, err
	}
	if maxKeys <= 0 {
		maxKeys = defaultListMaxKeys
	}

	b.mu.RLock()
	entries := make([]ObjectEntry, 0, len(b.objects))
	for k, obj := range b.objects {
		if cleanPrefix != "" && !strings.HasPrefix(k, cleanPrefix) {
			continue
		}
		entries = append(entries, ObjectEntry{
			Key:          k,
			Size:         int64(len(obj.data)),
			ETag:         obj.etag,
			LastModified: obj.lastModified,
		})
	}
	b.mu.RUnlock()

	sort.Slice(entries, func(i, j int) bool {
		return entries[i].Key < entries[j].Key
	})
	return paginateObjectEntries(entries, cursor, maxKeys), nil
}
