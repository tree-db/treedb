package objstore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"treedb.dev/readonly/remote"
)

func TestLightweightManifestProjection(t *testing.T) {
	sha := strings.Repeat("a", 64)
	m := SnapshotManifest{SchemaVersion: SnapshotManifestSchemaVersion, SnapshotID: "v1", MetaFile: "snapshots/v1/meta.tar.zst", MetaSHA256: sha, MetaBytes: 20, BlockSize: 128 << 20, RemoteSegments: []RemoteObjectRef{{Path: "leaf_vlog/value-l255-000004.log", ObjectKey: "objects/aa/" + sha + "/value-l255-000004.log", Bytes: 17, SHA256: sha, ETag: "tag"}}}
	data, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	const prefix = "https://example.com/bucket/"
	r, err := remote.ParseManifest(prefix+"manifest.json", data)
	if err != nil {
		t.Fatal(err)
	}
	if r.BlockSize != 64<<20 || r.SnapshotID != m.SnapshotID || r.Metadata.URL != prefix+m.MetaFile || len(r.Segments) != 1 || r.Segments[0].URL != prefix+m.RemoteSegments[0].ObjectKey || r.Segments[0].ETag != "tag" {
		t.Fatal(r)
	}
}

func makeStageTestDir(t *testing.T, segs map[string][]byte) string {
	t.Helper()
	dir := t.TempDir()
	segDir := filepath.Join(dir, "leaf_vlog")
	if err := os.MkdirAll(segDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "index.db"), []byte("idx-bytes"), 0o644); err != nil {
		t.Fatalf("WriteFile index: %v", err)
	}
	for name, body := range segs {
		if err := os.WriteFile(filepath.Join(segDir, name), body, 0o644); err != nil {
			t.Fatalf("WriteFile %s: %v", name, err)
		}
	}
	return dir
}

type mutateOnStatStreamBackend struct {
	*MemoryBackend
	onStatOnce sync.Once
	mutateFn   func()
}

func (b *mutateOnStatStreamBackend) Stat(ctx context.Context, key string) (ObjectMeta, error) {
	if strings.Contains(key, "value-l255-000001.log") {
		b.onStatOnce.Do(func() {
			if b.mutateFn != nil {
				b.mutateFn()
			}
		})
	}
	return b.MemoryBackend.Stat(ctx, key)
}

func (b *mutateOnStatStreamBackend) PutReaderIfAbsent(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	data, err := io.ReadAll(r)
	if err != nil {
		return "", err
	}
	if int64(len(data)) != size {
		return "", errors.New("short read")
	}
	return b.MemoryBackend.PutIfAbsent(ctx, key, data, contentType)
}

func TestStageIncrementalSnapshot_SameLengthMutationMatchesKey(t *testing.T) {
	// Item 1 (#1860): an in-place same-length overwrite of the local segment
	// after hashLocalFileStreaming must NOT cause mismatched bytes to be
	// uploaded under the original SHA-256 key.
	orig := bytes.Repeat([]byte("A"), 4096)
	mutated := bytes.Repeat([]byte("B"), 4096)
	localDir := makeStageTestDir(t, map[string][]byte{"value-l255-000001.log": orig})
	segPath := filepath.Join(localDir, "leaf_vlog", "value-l255-000001.log")

	b := &mutateOnStatStreamBackend{
		MemoryBackend: NewMemoryBackend(),
		mutateFn: func() {
			_ = os.WriteFile(segPath, mutated, 0o644)
		},
	}

	manifest, err := StageIncrementalSnapshot(context.Background(), nil, localDir, b, "pfx", nil, PublishOptions{
		SnapshotID:  "snap-immutable",
		Concurrency: 1,
	})
	if err != nil {
		t.Fatalf("StageIncrementalSnapshot: %v", err)
	}
	if len(manifest.RemoteSegments) != 1 {
		t.Fatalf("RemoteSegments len=%d, want 1", len(manifest.RemoteSegments))
	}
	ref := manifest.RemoteSegments[0]
	uploaded, err := b.Get(context.Background(), joinPrefixKey("pfx", ref.ObjectKey))
	if err != nil {
		t.Fatalf("Get uploaded object: %v", err)
	}
	if gotSHA := sha256HexBytes(uploaded); gotSHA != ref.SHA256 {
		t.Fatalf("uploaded bytes SHA=%s != manifest SHA=%s", gotSHA, ref.SHA256)
	}
	if !bytes.Equal(uploaded, orig) {
		t.Fatal("uploaded bytes did not match original hashed snapshot bytes")
	}
}

type panicOnStatBackend struct {
	*MemoryBackend
	panicked atomic.Bool
}

func (b *panicOnStatBackend) Stat(ctx context.Context, key string) (ObjectMeta, error) {
	if strings.Contains(key, "value-l255-000002.log") && b.panicked.CompareAndSwap(false, true) {
		panic("boom-worker-panic")
	}
	return b.MemoryBackend.Stat(ctx, key)
}

func TestStageIncrementalSnapshot_WorkerPanicReturnsError(t *testing.T) {
	// Item 2 (#1860): worker panics in StageIncrementalSnapshot must be
	// recovered and returned cleanly as errors.
	localDir := makeStageTestDir(t, map[string][]byte{
		"value-l255-000001.log": []byte("seg-1"),
		"value-l255-000002.log": []byte("seg-2"),
		"value-l255-000003.log": []byte("seg-3"),
	})
	b := &panicOnStatBackend{MemoryBackend: NewMemoryBackend()}
	_, err := StageIncrementalSnapshot(context.Background(), nil, localDir, b, "pfx", nil, PublishOptions{
		SnapshotID:  "snap-panic",
		Concurrency: 2,
	})
	if err == nil || !strings.Contains(err.Error(), "boom-worker-panic") {
		t.Fatalf("err=%v, want recovered worker panic error", err)
	}
}

type embeddedFailoverWrapper struct {
	*FailoverBackend
}

func TestStageIncrementalSnapshot_EmbeddedFailoverMemoryPrimary(t *testing.T) {
	// Item 4 (#1860): a custom struct embedding *FailoverBackend over a
	// MemoryBackend primary (which lacks ConditionalStreamingPutBackend) must
	// stage cleanly via PutIfAbsent instead of failing with ErrUnsupported.
	primary := NewMemoryBackend()
	fallback := NewMemoryBackend()
	fb, err := NewFailoverBackend(primary, fallback, FailoverOptions{})
	if err != nil {
		t.Fatalf("NewFailoverBackend: %v", err)
	}
	wrapped := embeddedFailoverWrapper{FailoverBackend: fb}
	localDir := makeStageTestDir(t, map[string][]byte{
		"value-l255-000001.log": []byte("embedded-failover-payload"),
	})
	manifest, err := StageIncrementalSnapshot(context.Background(), nil, localDir, wrapped, "pfx", nil, PublishOptions{
		SnapshotID: "snap-embedded-fb",
	})
	if err != nil {
		t.Fatalf("StageIncrementalSnapshot: %v", err)
	}
	if len(manifest.RemoteSegments) != 1 {
		t.Fatalf("RemoteSegments len=%d, want 1", len(manifest.RemoteSegments))
	}
	got, err := primary.Get(context.Background(), joinPrefixKey("pfx", manifest.RemoteSegments[0].ObjectKey))
	if err != nil || string(got) != "embedded-failover-payload" {
		t.Fatalf("primary.Get = (%q, %v), want embedded-failover-payload", got, err)
	}
}

type spyVerifyBackend struct {
	*MemoryBackend
	mu               sync.Mutex
	getCalls         int
	getRangeCalls    int
	maxRangeLen      int64
	force412         bool
	statSizeOverride int64
}

func (b *spyVerifyBackend) Stat(ctx context.Context, key string) (ObjectMeta, error) {
	meta, err := b.MemoryBackend.Stat(ctx, key)
	if err == nil && strings.Contains(key, "value-l255-000001.log") {
		b.mu.Lock()
		ov := b.statSizeOverride
		b.mu.Unlock()
		if ov > 0 {
			meta.Size = ov
		}
	}
	return meta, err
}

func (b *spyVerifyBackend) Get(ctx context.Context, key string) ([]byte, error) {
	if strings.Contains(key, "value-l255-000001.log") {
		b.mu.Lock()
		b.getCalls++
		b.mu.Unlock()
	}
	return b.MemoryBackend.Get(ctx, key)
}

func (b *spyVerifyBackend) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	if strings.Contains(key, "value-l255-000001.log") {
		b.mu.Lock()
		b.getRangeCalls++
		if length > b.maxRangeLen {
			b.maxRangeLen = length
		}
		b.mu.Unlock()
	}
	return b.MemoryBackend.GetRange(ctx, key, offset, length)
}

func (b *spyVerifyBackend) GetRangeVerified(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (RangeResponse, error) {
	if strings.Contains(key, "value-l255-000001.log") {
		b.mu.Lock()
		b.getRangeCalls++
		if length > b.maxRangeLen {
			b.maxRangeLen = length
		}
		b.mu.Unlock()
	}
	return b.MemoryBackend.GetRangeVerified(ctx, key, offset, length, expectedSize, expectedETag)
}

func (b *spyVerifyBackend) PutIfAbsent(ctx context.Context, key string, data []byte, contentType string) (string, error) {
	if strings.Contains(key, "value-l255-000001.log") {
		b.mu.Lock()
		f412 := b.force412
		b.mu.Unlock()
		if f412 {
			return "", ErrPreconditionFailed
		}
	}
	return b.MemoryBackend.PutIfAbsent(ctx, key, data, contentType)
}

func TestStageIncrementalSnapshot_BoundedVerifyExistingObjects(t *testing.T) {
	// Item 5 (#1860): verifying existing >1 MiB objects rejects Stat size
	// mismatches before downloading bytes and uses bounded <=1 MiB GetRange
	// chunks (zero full-object Get calls) for both inventory and 412 paths.
	const segSize = (2 << 20) + 512
	segData := bytes.Repeat([]byte("V"), segSize)
	sha := sha256HexBytes(segData)
	fullKey := joinPrefixKey("pfx", "objects/"+sha[:2]+"/"+sha+"/value-l255-000001.log")
	localDir := makeStageTestDir(t, map[string][]byte{"value-l255-000001.log": segData})

	// (a) Inventory verify-after-Stat branch: matching object uses chunked GetRange.
	b := &spyVerifyBackend{MemoryBackend: NewMemoryBackend()}
	if err := b.Put(context.Background(), fullKey, segData, "application/octet-stream"); err != nil {
		t.Fatalf("seed object: %v", err)
	}
	inv := &SnapshotInventory{
		SchemaVersion: SnapshotManifestSchemaVersion,
		Files: []SnapshotFile{
			{Path: "index.db", Bytes: int64(len("idx-bytes")), SHA256: sha256HexBytes([]byte("idx-bytes"))},
			{Path: "leaf_vlog/value-l255-000001.log", Bytes: segSize, SHA256: sha},
		},
	}
	if _, err := StageIncrementalSnapshot(context.Background(), nil, localDir, b, "pfx", nil, PublishOptions{
		SnapshotID: "snap-inv-range",
		Inventory:  inv,
	}); err != nil {
		t.Fatalf("inventory StageIncrementalSnapshot: %v", err)
	}
	if b.getCalls != 0 || b.getRangeCalls != 3 || b.maxRangeLen > verifyObjectChunkBytes {
		t.Fatalf("inventory verify calls: get=%d getRange=%d maxRangeLen=%d", b.getCalls, b.getRangeCalls, b.maxRangeLen)
	}

	// (b) Inventory verify-after-Stat with size mismatch rejects with 0 downloads.
	bMismatch := &spyVerifyBackend{MemoryBackend: NewMemoryBackend(), statSizeOverride: segSize + 1}
	if err := bMismatch.Put(context.Background(), fullKey, segData, "application/octet-stream"); err != nil {
		t.Fatalf("seed mismatch: %v", err)
	}
	if _, err := StageIncrementalSnapshot(context.Background(), nil, localDir, bMismatch, "pfx", nil, PublishOptions{
		SnapshotID: "snap-inv-mismatch",
		Inventory:  inv,
	}); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("size mismatch err=%v, want ErrPreconditionFailed", err)
	}
	if bMismatch.getCalls != 0 || bMismatch.getRangeCalls != 0 {
		t.Fatalf("size mismatch must not download bytes: get=%d getRange=%d", bMismatch.getCalls, bMismatch.getRangeCalls)
	}

	// (c) 412 conflict verify branch: verifyExistingObjectSHA256 with hasMeta=false
	// uses Stat + bounded GetRange chunks (0 full-object Get calls).
	b412 := &spyVerifyBackend{MemoryBackend: NewMemoryBackend(), force412: true}
	if err := b412.Put(context.Background(), fullKey, segData, "application/octet-stream"); err != nil {
		t.Fatalf("seed 412: %v", err)
	}
	if _, err := verifyExistingObjectSHA256(context.Background(), b412, fullKey, segSize, sha, ObjectMeta{}, false); err != nil {
		t.Fatalf("verifyExistingObjectSHA256 (412 path): %v", err)
	}
	if b412.getCalls != 0 || b412.getRangeCalls != 3 || b412.maxRangeLen > verifyObjectChunkBytes {
		t.Fatalf("412 verify calls: get=%d getRange=%d maxRangeLen=%d", b412.getCalls, b412.getRangeCalls, b412.maxRangeLen)
	}
}

type growDuringVerifyVRBackend struct {
	*MemoryBackend
	once   sync.Once
	growTo []byte
	key    string
}

func (b *growDuringVerifyVRBackend) GetRangeVerified(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (RangeResponse, error) {
	if key == b.key {
		b.once.Do(func() {
			_ = b.MemoryBackend.Put(ctx, key, b.growTo, "application/octet-stream")
		})
	}
	return b.MemoryBackend.GetRangeVerified(ctx, key, offset, length, expectedSize, expectedETag)
}

type growDuringVerifyPlainBackend struct {
	inner     *MemoryBackend
	once      sync.Once
	growTo    []byte
	targetKey string
}

func (b *growDuringVerifyPlainBackend) Put(ctx context.Context, key string, data []byte, contentType string) error {
	return b.inner.Put(ctx, key, data, contentType)
}

func (b *growDuringVerifyPlainBackend) Get(ctx context.Context, key string) ([]byte, error) {
	return b.inner.Get(ctx, key)
}

func (b *growDuringVerifyPlainBackend) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	if key == b.targetKey {
		b.once.Do(func() {
			_ = b.inner.Put(ctx, key, b.growTo, "application/octet-stream")
		})
	}
	return b.inner.GetRange(ctx, key, offset, length)
}

func (b *growDuringVerifyPlainBackend) Stat(ctx context.Context, key string) (ObjectMeta, error) {
	return b.inner.Stat(ctx, key)
}

func TestVerifyExistingObjectSHA256_RejectsMidVerifyGrowth(t *testing.T) {
	// P2 (#1861): if a >1 MiB object grows (expected prefix + extra bytes)
	// between Stat and chunked range reads, verification MUST reject it for
	// both VerifiedRangeBackend and plain Backend (via post-read Stat).
	const segSize = (2 << 20) + 512
	orig := bytes.Repeat([]byte("V"), segSize)
	grown := append(append([]byte(nil), orig...), []byte("EXTRA")...)
	sha := sha256HexBytes(orig)
	fullKey := joinPrefixKey("pfx", "objects/"+sha[:2]+"/"+sha+"/value-l255-000001.log")

	// (a) VerifiedRangeBackend path: GetRangeVerified detects growth immediately.
	vr := &growDuringVerifyVRBackend{
		MemoryBackend: NewMemoryBackend(),
		growTo:        grown,
		key:           fullKey,
	}
	if err := vr.Put(context.Background(), fullKey, orig, "application/octet-stream"); err != nil {
		t.Fatalf("seed vr: %v", err)
	}
	if _, err := verifyExistingObjectSHA256(context.Background(), vr, fullKey, segSize, sha, ObjectMeta{}, false); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("VerifiedRangeBackend mid-verify growth err=%v, want ErrPreconditionFailed", err)
	}

	// (b) Plain Backend path (no VerifiedRangeBackend): post-read Stat detects growth.
	plain := &growDuringVerifyPlainBackend{
		inner:     NewMemoryBackend(),
		growTo:    grown,
		targetKey: fullKey,
	}
	if err := plain.Put(context.Background(), fullKey, orig, "application/octet-stream"); err != nil {
		t.Fatalf("seed plain: %v", err)
	}
	if _, err := verifyExistingObjectSHA256(context.Background(), plain, fullKey, segSize, sha, ObjectMeta{}, false); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("plain Backend mid-verify growth err=%v, want ErrPreconditionFailed", err)
	}
}

type concurrencySpyWrapper struct {
	*MemoryBackend
	inFlight    atomic.Int64
	maxInFlight atomic.Int64
}

func (b *concurrencySpyWrapper) PutIfAbsent(ctx context.Context, key string, data []byte, contentType string) (string, error) {
	cur := b.inFlight.Add(1)
	for {
		prev := b.maxInFlight.Load()
		if cur <= prev || b.maxInFlight.CompareAndSwap(prev, cur) {
			break
		}
	}
	defer b.inFlight.Add(-1)
	return b.MemoryBackend.PutIfAbsent(ctx, key, data, contentType)
}

func TestStageIncrementalSnapshot_CustomBackendDefaultsSerial(t *testing.T) {
	// Item 6 (#1860): unknown/custom backends default to Concurrency: 1 when
	// opts.Concurrency <= 0.
	segs := map[string][]byte{
		"value-l255-000001.log": []byte("s1"),
		"value-l255-000002.log": []byte("s2"),
		"value-l255-000003.log": []byte("s3"),
		"value-l255-000004.log": []byte("s4"),
	}
	localDir := makeStageTestDir(t, segs)
	b := &concurrencySpyWrapper{MemoryBackend: NewMemoryBackend()}
	if got := publishConcurrency(PublishOptions{}, b); got != 1 {
		t.Fatalf("publishConcurrency(custom) = %d, want 1", got)
	}
	if got := publishConcurrency(PublishOptions{Concurrency: 3}, b); got != 3 {
		t.Fatalf("publishConcurrency(explicit=3) = %d, want 3", got)
	}
	if got := publishConcurrency(PublishOptions{}, NewMemoryBackend()); got != DefaultPublishConcurrency {
		t.Fatalf("publishConcurrency(MemoryBackend) = %d, want %d", got, DefaultPublishConcurrency)
	}
	if _, err := StageIncrementalSnapshot(context.Background(), nil, localDir, b, "pfx", nil, PublishOptions{
		SnapshotID: "snap-serial-default",
	}); err != nil {
		t.Fatalf("StageIncrementalSnapshot: %v", err)
	}
	if b.maxInFlight.Load() != 1 {
		t.Fatalf("custom backend maxInFlight=%d, want 1", b.maxInFlight.Load())
	}
}

func TestHashLocalFileStreaming_RespectsContextCancel(t *testing.T) {
	// Item 7 (#1860): hashLocalFileStreaming honors canceled ctx and cleans up
	// temp files.
	tmpRoot := t.TempDir()
	t.Setenv("TMPDIR", tmpRoot)
	src := filepath.Join(t.TempDir(), "seg.log")
	if err := os.WriteFile(src, bytes.Repeat([]byte("z"), 128<<10), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	info, err := os.Stat(src)
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if f, _, _, _, _, _, err := hashLocalFileStreaming(ctx, src, info); !errors.Is(err, context.Canceled) || f != nil {
		t.Fatalf("hashLocalFileStreaming(canceled) = (%v, %v), want (nil, context.Canceled)", f, err)
	}
	entries, err := os.ReadDir(tmpRoot)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("leaked temp files after cancel: %v", entries)
	}
}

type retry409StreamBackend struct {
	*MemoryBackend
	mu           sync.Mutex
	attemptsLeft int
	putCalls     int
	getCalls     int
}

func (b *retry409StreamBackend) Get(ctx context.Context, key string) ([]byte, error) {
	if strings.Contains(key, "value-l255-000001.log") {
		b.mu.Lock()
		b.getCalls++
		b.mu.Unlock()
	}
	return b.MemoryBackend.Get(ctx, key)
}

func (b *retry409StreamBackend) PutReaderIfAbsent(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	data, err := io.ReadAll(r)
	if err != nil {
		return "", err
	}
	if int64(len(data)) != size {
		return "", errors.New("short read on retry")
	}
	if strings.Contains(key, "value-l255-000001.log") {
		b.mu.Lock()
		b.putCalls++
		if b.attemptsLeft > 0 {
			b.attemptsLeft--
			b.mu.Unlock()
			return "", ErrConditionalRequestConflict
		}
		b.mu.Unlock()
	}
	return b.MemoryBackend.PutIfAbsent(ctx, key, data, contentType)
}

func TestStageIncrementalSnapshot_RetriesConditionalRequestConflict(t *testing.T) {
	// Item 8 (#1860): retryable 409 ConditionalRequestConflict retries with a
	// fresh rewound reader over the immutable temp file and never calls Get on
	// the missing object.
	payload := []byte("retry-409-immutable-segment-payload")
	localDir := makeStageTestDir(t, map[string][]byte{"value-l255-000001.log": payload})
	b := &retry409StreamBackend{
		MemoryBackend: NewMemoryBackend(),
		attemptsLeft:  2,
	}
	manifest, err := StageIncrementalSnapshot(context.Background(), nil, localDir, b, "pfx", nil, PublishOptions{
		SnapshotID:  "snap-retry-409",
		Concurrency: 1,
	})
	if err != nil {
		t.Fatalf("StageIncrementalSnapshot: %v", err)
	}
	if b.putCalls != 3 || b.getCalls != 0 {
		t.Fatalf("retry calls: put=%d get=%d, want put=3 get=0", b.putCalls, b.getCalls)
	}
	got, err := b.Get(context.Background(), joinPrefixKey("pfx", manifest.RemoteSegments[0].ObjectKey))
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("uploaded object = (%q, %v), want %q", got, err, payload)
	}
}
