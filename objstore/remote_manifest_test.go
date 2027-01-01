package objstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/engine/db"
	"treedb.dev/engine/page"
	"treedb.dev/internal/leafrefscan"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
	"treedb.dev/internal/pager"
	"treedb.dev/internal/rangehttp"
	"treedb.dev/internal/remotereader"
	"treedb.dev/internal/valuelog"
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

func (b *mutateOnStatStreamBackend) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return b.PutReaderIfAbsent(ctx, key, r, size, contentType)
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
	// between hashLocalFileOnly and spoolImmutableCopy must fail cleanly
	// instead of committing mismatched bytes under the original SHA-256 key.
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

	if _, err := StageIncrementalSnapshot(context.Background(), nil, localDir, b, "pfx", nil, PublishOptions{
		SnapshotID:  "snap-immutable",
		Concurrency: 1,
	}); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("StageIncrementalSnapshot err=%v, want ErrPreconditionFailed", err)
	}
	if _, err := b.Stat(context.Background(), joinPrefixKey("pfx", "objects/"+sha256HexBytes(orig)[:2]+"/"+sha256HexBytes(orig)+"/value-l255-000001.log")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("mismatched object must not have been uploaded, Stat err=%v", err)
	}
}

func TestStageIncrementalSnapshot_AppendBetweenHashAndSpoolSucceedsUnstable(t *testing.T) {
	// Item 1 / #5074287511: if bytes are appended between hashLocalFileOnly and
	// spoolImmutableCopy while the hashed prefix is unchanged, staging uploads
	// the exact hashed prefix and marks the ref unstable (cannot be reused as a
	// whole-file match later).
	orig := bytes.Repeat([]byte("A"), 4096)
	appended := append(append([]byte(nil), orig...), []byte("APPENDED-TAIL")...)
	localDir := makeStageTestDir(t, map[string][]byte{"value-l255-000001.log": orig})
	segPath := filepath.Join(localDir, "leaf_vlog", "value-l255-000001.log")

	b := &mutateOnStatStreamBackend{
		MemoryBackend: NewMemoryBackend(),
		mutateFn: func() {
			_ = os.WriteFile(segPath, appended, 0o644)
		},
	}

	manifest, err := StageIncrementalSnapshot(context.Background(), nil, localDir, b, "pfx", nil, PublishOptions{
		SnapshotID:  "snap-append-prefix",
		Concurrency: 1,
	})
	if err != nil {
		t.Fatalf("StageIncrementalSnapshot: %v", err)
	}
	if len(manifest.RemoteSegments) != 1 {
		t.Fatalf("RemoteSegments len=%d, want 1", len(manifest.RemoteSegments))
	}
	ref := manifest.RemoteSegments[0]
	if ref.Bytes != int64(len(orig)) || ref.SHA256 != sha256HexBytes(orig) {
		t.Fatalf("ref mismatch: %+v", ref)
	}
	if ref.ModTimeUnixNano != 0 || ref.localInfo != nil {
		t.Fatalf("appended file ref must be marked unstable: modTime=%d localInfo=%v", ref.ModTimeUnixNano, ref.localInfo)
	}
	uploaded, err := b.Get(context.Background(), joinPrefixKey("pfx", ref.ObjectKey))
	if err != nil || !bytes.Equal(uploaded, orig) {
		t.Fatalf("uploaded = (len=%d, err=%v), want exact orig prefix len=%d", len(uploaded), err, len(orig))
	}
}

func TestStageIncrementalSnapshot_MutationAfterSpoolStillUploadsOriginal(t *testing.T) {
	// Item 1 (#1860): once spoolImmutableCopy has captured the immutable temp
	// file, mutating the source file in-place during PutReaderIfAbsent cannot
	// affect the uploaded bytes.
	orig := bytes.Repeat([]byte("C"), 4096)
	mutated := bytes.Repeat([]byte("D"), 4096)
	localDir := makeStageTestDir(t, map[string][]byte{"value-l255-000001.log": orig})
	segPath := filepath.Join(localDir, "leaf_vlog", "value-l255-000001.log")

	var once sync.Once
	b := &mutateOnStatStreamBackend{
		MemoryBackend: NewMemoryBackend(),
	}
	// Mutate inside PutReaderIfAbsent (after spooling).
	inner := &mutateOnPutStreamBackend{
		MemoryBackend: b.MemoryBackend,
		onPut: func() {
			once.Do(func() {
				_ = os.WriteFile(segPath, mutated, 0o644)
			})
		},
	}
	manifest, err := StageIncrementalSnapshot(context.Background(), nil, localDir, inner, "pfx", nil, PublishOptions{
		SnapshotID:  "snap-immutable-post-spool",
		Concurrency: 1,
	})
	if err != nil {
		t.Fatalf("StageIncrementalSnapshot: %v", err)
	}
	ref := manifest.RemoteSegments[0]
	uploaded, err := inner.Get(context.Background(), joinPrefixKey("pfx", ref.ObjectKey))
	if err != nil {
		t.Fatalf("Get uploaded object: %v", err)
	}
	if !bytes.Equal(uploaded, orig) || sha256HexBytes(uploaded) != ref.SHA256 {
		t.Fatalf("uploaded bytes did not match original spooled snapshot bytes")
	}
}

type mutateOnPutStreamBackend struct {
	*MemoryBackend
	onPut func()
}

func (b *mutateOnPutStreamBackend) PutReaderIfAbsent(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	if b.onPut != nil && strings.Contains(key, "value-l255-000001.log") {
		b.onPut()
	}
	data, err := io.ReadAll(r)
	if err != nil {
		return "", err
	}
	if int64(len(data)) != size {
		return "", errors.New("short read")
	}
	return b.MemoryBackend.PutIfAbsent(ctx, key, data, contentType)
}

func TestStageIncrementalSnapshot_DedupHitDoesNotSpoolTempFile(t *testing.T) {
	// P2 (#1861): deduplication hits must NOT spool a temporary copy in TMPDIR.
	tmpRoot := t.TempDir()
	t.Setenv("TMPDIR", tmpRoot)

	orig := bytes.Repeat([]byte("Z"), 64<<10)
	sha := sha256HexBytes(orig)
	localDir := makeStageTestDir(t, map[string][]byte{"value-l255-000001.log": orig})
	b := NewMemoryBackend()
	fullKey := joinPrefixKey("pfx", "objects/"+sha[:2]+"/"+sha+"/value-l255-000001.log")
	if err := b.Put(context.Background(), fullKey, orig, "application/octet-stream"); err != nil {
		t.Fatalf("seed object: %v", err)
	}
	if _, err := StageIncrementalSnapshot(context.Background(), nil, localDir, b, "pfx", nil, PublishOptions{
		SnapshotID:  "snap-dedup-no-spool",
		Concurrency: 1,
		TempDir:     filepath.Join(tmpRoot, "missing"),
	}); err != nil {
		t.Fatalf("StageIncrementalSnapshot: %v", err)
	}
	entries, err := os.ReadDir(tmpRoot)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("dedup hit created temp files: %v", entries)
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
	// recovered and returned cleanly as errors on both parallel and serial paths.
	localDir := makeStageTestDir(t, map[string][]byte{
		"value-l255-000001.log": []byte("seg-1"),
		"value-l255-000002.log": []byte("seg-2"),
		"value-l255-000003.log": []byte("seg-3"),
	})
	t.Run("parallel", func(t *testing.T) {
		b := &panicOnStatBackend{MemoryBackend: NewMemoryBackend()}
		_, err := StageIncrementalSnapshot(context.Background(), nil, localDir, b, "pfx", nil, PublishOptions{
			SnapshotID:  "snap-panic-parallel",
			Concurrency: 2,
		})
		if err == nil || !strings.Contains(err.Error(), "boom-worker-panic") {
			t.Fatalf("parallel err=%v, want recovered worker panic error", err)
		}
	})
	t.Run("serial_default", func(t *testing.T) {
		b := &panicOnStatBackend{MemoryBackend: NewMemoryBackend()}
		_, err := StageIncrementalSnapshot(context.Background(), nil, localDir, b, "pfx", nil, PublishOptions{
			SnapshotID: "snap-panic-serial",
		})
		if err == nil || !strings.Contains(err.Error(), "boom-worker-panic") {
			t.Fatalf("serial err=%v, want recovered worker panic error", err)
		}
	})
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
	conflictCalls    int
	statMissingOnce  bool
	seedOn412        []byte
	statSizeOverride int64
}

func (b *spyVerifyBackend) Stat(ctx context.Context, key string) (ObjectMeta, error) {
	if strings.Contains(key, "value-l255-000001.log") {
		b.mu.Lock()
		if b.statMissingOnce {
			b.statMissingOnce = false
			b.mu.Unlock()
			return ObjectMeta{}, ErrNotFound
		}
		b.mu.Unlock()
	}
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
		if f412 {
			b.conflictCalls++
			seed := b.seedOn412
			b.mu.Unlock()
			if seed != nil {
				_ = b.MemoryBackend.Put(ctx, key, seed, contentType)
			}
			return "", ErrPreconditionFailed
		}
		b.mu.Unlock()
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

	// (a) Direct range verification uses bounded <= 1 MiB GetRangeVerified chunks (0 Get calls).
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
	seedMeta, err := b.Stat(context.Background(), fullKey)
	if err != nil {
		t.Fatalf("Stat seed: %v", err)
	}
	if _, err := verifyExistingObjectWithRangeSHA256(context.Background(), b, b, fullKey, segSize, sha, seedMeta, true); err != nil {
		t.Fatalf("verifyExistingObjectWithRangeSHA256: %v", err)
	}
	if b.getCalls != 0 || b.getRangeCalls != 3 || b.maxRangeLen > verifyObjectChunkBytes {
		t.Fatalf("range verify calls: get=%d getRange=%d maxRangeLen=%d", b.getCalls, b.getRangeCalls, b.maxRangeLen)
	}

	// (a2) Concrete *MemoryBackend through StageIncrementalSnapshot succeeds via inventory verify.
	mem := NewMemoryBackend()
	if err := mem.Put(context.Background(), fullKey, segData, "application/octet-stream"); err != nil {
		t.Fatalf("seed mem: %v", err)
	}
	if _, err := StageIncrementalSnapshot(context.Background(), nil, localDir, mem, "pfx", nil, PublishOptions{
		SnapshotID: "snap-inv-range-mem",
		Inventory:  inv,
	}); err != nil {
		t.Fatalf("inventory StageIncrementalSnapshot (MemoryBackend): %v", err)
	}

	// (b) Inventory verify-after-Stat with size mismatch rejects with 0 downloads.
	bMismatch := &spyVerifyBackend{MemoryBackend: NewMemoryBackend(), statSizeOverride: segSize + 1}
	if err := bMismatch.Put(context.Background(), fullKey, segData, "application/octet-stream"); err != nil {
		t.Fatalf("seed mismatch: %v", err)
	}
	prevHookMismatch := testKnownVerifiedRangeBackend
	testKnownVerifiedRangeBackend = func(b Backend) (VerifiedRangeBackend, bool) {
		if b == bMismatch {
			return bMismatch, true
		}
		return nil, false
	}
	if _, err := StageIncrementalSnapshot(context.Background(), nil, localDir, bMismatch, "pfx", nil, PublishOptions{
		SnapshotID: "snap-inv-mismatch",
		Inventory:  inv,
	}); !errors.Is(err, ErrPreconditionFailed) {
		testKnownVerifiedRangeBackend = prevHookMismatch
		t.Fatalf("size mismatch err=%v, want ErrPreconditionFailed", err)
	}
	testKnownVerifiedRangeBackend = prevHookMismatch
	if bMismatch.getCalls != 0 || bMismatch.getRangeCalls != 0 {
		t.Fatalf("size mismatch must not download bytes: get=%d getRange=%d", bMismatch.getCalls, bMismatch.getRangeCalls)
	}

	// (c) End-to-end 412 conflict verify through StageIncrementalSnapshot:
	// initial Stat reports ErrNotFound, PutIfAbsent seeds the object and returns
	// ErrPreconditionFailed, and staging verifies via bounded range chunks with
	// zero full-object Get calls.
	b412 := &spyVerifyBackend{
		MemoryBackend:   NewMemoryBackend(),
		force412:        true,
		statMissingOnce: true,
		seedOn412:       segData,
	}
	prevHook := testKnownVerifiedRangeBackend
	testKnownVerifiedRangeBackend = func(b Backend) (VerifiedRangeBackend, bool) {
		if b == b412 {
			return b412, true
		}
		return nil, false
	}
	t.Cleanup(func() { testKnownVerifiedRangeBackend = prevHook })
	if _, err := StageIncrementalSnapshot(context.Background(), nil, localDir, b412, "pfx", nil, PublishOptions{
		SnapshotID:  "snap-412-conflict",
		Concurrency: 1,
	}); err != nil {
		t.Fatalf("StageIncrementalSnapshot (412 conflict): %v", err)
	}
	if b412.conflictCalls != 1 || b412.getCalls != 0 || b412.getRangeCalls != 3 || b412.maxRangeLen > verifyObjectChunkBytes {
		t.Fatalf("412 verify calls: conflicts=%d get=%d getRange=%d maxRangeLen=%d",
			b412.conflictCalls, b412.getCalls, b412.getRangeCalls, b412.maxRangeLen)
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
	if key == b.targetKey {
		b.once.Do(func() {
			_ = b.inner.Put(ctx, key, b.growTo, "application/octet-stream")
		})
	}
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
	vrMeta, err := vr.Stat(context.Background(), fullKey)
	if err != nil {
		t.Fatalf("Stat vr: %v", err)
	}
	if _, err := verifyExistingObjectWithRangeSHA256(context.Background(), vr, vr, fullKey, segSize, sha, vrMeta, true); !errors.Is(err, ErrPreconditionFailed) {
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

type customVerifyVRBackend struct {
	*MemoryBackend
	getCalls        int
	vrCalls         int
	lastExpectedETs []string
	vrHook          func(offset int64, resp RangeResponse) RangeResponse
	statMeta        ObjectMeta
	hasStatMeta     bool
}

func (b *customVerifyVRBackend) Stat(ctx context.Context, key string) (ObjectMeta, error) {
	if b.hasStatMeta {
		return b.statMeta, nil
	}
	return b.MemoryBackend.Stat(ctx, key)
}

func (b *customVerifyVRBackend) Get(ctx context.Context, key string) ([]byte, error) {
	b.getCalls++
	return b.MemoryBackend.Get(ctx, key)
}

func (b *customVerifyVRBackend) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	b.getCalls++
	return b.MemoryBackend.GetWithETag(ctx, key)
}

func (b *customVerifyVRBackend) GetRangeVerified(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (RangeResponse, error) {
	b.vrCalls++
	b.lastExpectedETs = append(b.lastExpectedETs, expectedETag)
	resp, err := b.MemoryBackend.GetRangeVerified(ctx, key, offset, length, expectedSize, expectedETag)
	if err != nil {
		return RangeResponse{}, err
	}
	if b.vrHook != nil {
		resp = b.vrHook(offset, resp)
	}
	return resp, nil
}

type emptyETagPlainBackend struct {
	inner *MemoryBackend
}

func (b *emptyETagPlainBackend) Put(ctx context.Context, key string, data []byte, contentType string) error {
	return b.inner.Put(ctx, key, data, contentType)
}
func (b *emptyETagPlainBackend) Get(ctx context.Context, key string) ([]byte, error) {
	return b.inner.Get(ctx, key)
}
func (b *emptyETagPlainBackend) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	return b.inner.GetRange(ctx, key, offset, length)
}
func (b *emptyETagPlainBackend) Stat(ctx context.Context, key string) (ObjectMeta, error) {
	meta, err := b.inner.Stat(ctx, key)
	return meta, err
}

func TestVerifyExistingObjectSHA256_EdgeCases(t *testing.T) {
	ctx := context.Background()

	// (a) meta.Size == -1 (unknown Content-Length) succeeds when GetRangeVerified reports exact TotalSize.
	t.Run("unknown_size_verified_range", func(t *testing.T) {
		data := []byte("unknown-size-body")
		sha := sha256HexBytes(data)
		b := &customVerifyVRBackend{
			MemoryBackend: NewMemoryBackend(),
			hasStatMeta:   true,
			statMeta:      ObjectMeta{Size: -1, ETag: ""},
		}
		if err := b.Put(ctx, "k", data, "application/octet-stream"); err != nil {
			t.Fatalf("Put: %v", err)
		}
		gotETag, err := verifyExistingObjectWithRangeSHA256(ctx, b, b, "k", int64(len(data)), sha, b.statMeta, true)
		if err != nil {
			t.Fatalf("verifyExistingObjectWithRangeSHA256: %v", err)
		}
		if b.getCalls != 0 || b.vrCalls != 1 {
			t.Fatalf("calls: get=%d vr=%d, want get=0 vr=1", b.getCalls, b.vrCalls)
		}
		if gotETag == "" {
			t.Fatal("expected ETag bound from GetRangeVerified response")
		}
	})

	// (b) Small object <= 1 MiB on VerifiedRangeBackend uses GetRangeVerified (0 Get calls)
	// and adopts the read's ETag rather than Stat's ETag.
	t.Run("small_object_binds_read_etag", func(t *testing.T) {
		data := []byte("small-verified-body")
		sha := sha256HexBytes(data)
		b := &customVerifyVRBackend{
			MemoryBackend: NewMemoryBackend(),
			hasStatMeta:   true,
			statMeta:      ObjectMeta{Size: int64(len(data)), ETag: `"stale-stat-etag"`},
			vrHook: func(_ int64, resp RangeResponse) RangeResponse {
				resp.ETag = `"read-etag"`
				return resp
			},
		}
		if err := b.Put(ctx, "k", data, "application/octet-stream"); err != nil {
			t.Fatalf("Put: %v", err)
		}
		// Pass empty meta.ETag so GetRangeVerified accepts the read's ETag without mismatching Stat's stale ETag.
		gotETag, err := verifyExistingObjectWithRangeSHA256(ctx, b, b, "k", int64(len(data)), sha, ObjectMeta{Size: int64(len(data)), ETag: ""}, true)
		if err != nil {
			t.Fatalf("verifyExistingObjectWithRangeSHA256: %v", err)
		}
		if b.getCalls != 0 || b.vrCalls != 1 {
			t.Fatalf("calls: get=%d vr=%d, want get=0 vr=1", b.getCalls, b.vrCalls)
		}
		if gotETag != `"read-etag"` {
			t.Fatalf("gotETag=%q, want %q", gotETag, `"read-etag"`)
		}
	})

	// (c) Empty Stat ETag still calls GetRangeVerified with expectedSize and pins chunk-0 ETag.
	t.Run("empty_stat_etag_pins_chunk0", func(t *testing.T) {
		data := bytes.Repeat([]byte("P"), (1<<20)+128)
		sha := sha256HexBytes(data)
		b := &customVerifyVRBackend{
			MemoryBackend: NewMemoryBackend(),
			hasStatMeta:   true,
			statMeta:      ObjectMeta{Size: int64(len(data)), ETag: ""},
		}
		if err := b.Put(ctx, "k", data, "application/octet-stream"); err != nil {
			t.Fatalf("Put: %v", err)
		}
		gotETag, err := verifyExistingObjectWithRangeSHA256(ctx, b, b, "k", int64(len(data)), sha, b.statMeta, true)
		if err != nil {
			t.Fatalf("verifyExistingObjectWithRangeSHA256: %v", err)
		}
		if b.vrCalls != 2 || len(b.lastExpectedETs) != 2 {
			t.Fatalf("vrCalls=%d expectedETs=%v, want 2 calls", b.vrCalls, b.lastExpectedETs)
		}
		if b.lastExpectedETs[0] != "" || b.lastExpectedETs[1] != gotETag || gotETag == "" {
			t.Fatalf("chunk ETag pinning mismatch: expectedETs=%v gotETag=%q", b.lastExpectedETs, gotETag)
		}

		// Mismatched TotalSize on chunk 0 is rejected even with empty Stat ETag.
		bBad := &customVerifyVRBackend{
			MemoryBackend: NewMemoryBackend(),
			hasStatMeta:   true,
			statMeta:      ObjectMeta{Size: int64(len(data)), ETag: ""},
			vrHook: func(_ int64, resp RangeResponse) RangeResponse {
				resp.TotalSize = int64(len(data)) + 1
				return resp
			},
		}
		if err := bBad.Put(ctx, "k", data, "application/octet-stream"); err != nil {
			t.Fatalf("Put bad: %v", err)
		}
		if _, err := verifyExistingObjectWithRangeSHA256(ctx, bBad, bBad, "k", int64(len(data)), sha, bBad.statMeta, true); !errors.Is(err, ErrPreconditionFailed) {
			t.Fatalf("bad TotalSize err=%v, want ErrPreconditionFailed", err)
		}
	})

	// (d) Non-VerifiedRangeBackend fallback verifies with a single full-object
	// read at any size (both <= 1 MiB and > 1 MiB) and returns empty ETag for plain Get.
	t.Run("plain_fallback_returns_empty_etag", func(t *testing.T) {
		single := bytes.Repeat([]byte("F"), 64<<10)
		singleSHA := sha256HexBytes(single)
		p := &emptyETagPlainBackend{inner: NewMemoryBackend()}
		if err := p.Put(ctx, "k-single", single, "application/octet-stream"); err != nil {
			t.Fatalf("Put single: %v", err)
		}
		gotETag, err := verifyExistingObjectSHA256(ctx, p, "k-single", int64(len(single)), singleSHA, ObjectMeta{}, false)
		if err != nil {
			t.Fatalf("verifyExistingObjectSHA256(single): %v", err)
		}
		if gotETag != "" {
			t.Fatalf("single-chunk plain fallback returned ETag %q, want empty", gotETag)
		}

		multi := bytes.Repeat([]byte("M"), (1<<20)+64)
		multiSHA := sha256HexBytes(multi)
		if err := p.Put(ctx, "k-multi", multi, "application/octet-stream"); err != nil {
			t.Fatalf("Put multi: %v", err)
		}
		gotMultiETag, err := verifyExistingObjectSHA256(ctx, p, "k-multi", int64(len(multi)), multiSHA, ObjectMeta{}, false)
		if err != nil {
			t.Fatalf("verifyExistingObjectSHA256(multi plain): %v", err)
		}
		if gotMultiETag != "" {
			t.Fatalf("multi-chunk plain fallback returned ETag %q, want empty", gotMultiETag)
		}
	})

	// (e) expectedSize == 0 on GetWithETagBackend binds ETag from GetWithETag (not Stat).
	t.Run("zero_size_get_with_etag", func(t *testing.T) {
		sha := sha256HexBytes(nil)
		mem := NewMemoryBackend()
		if err := mem.Put(ctx, "empty", nil, "application/octet-stream"); err != nil {
			t.Fatalf("Put: %v", err)
		}
		wantMeta, err := mem.Stat(ctx, "empty")
		if err != nil {
			t.Fatalf("Stat: %v", err)
		}
		// Pass a stale Stat ETag; GetWithETag must return the actual read's ETag.
		gotETag, err := verifyExistingObjectSHA256(ctx, mem, "empty", 0, sha, ObjectMeta{Size: 0, ETag: `"stale-stat"`}, true)
		if err != nil {
			t.Fatalf("verifyExistingObjectSHA256: %v", err)
		}
		if gotETag != wantMeta.ETag {
			t.Fatalf("gotETag=%q, want %q", gotETag, wantMeta.ETag)
		}
	})

	// (f) Concrete *FailoverBackend: verify against primary ONLY, never fallback mirror.
	t.Run("concrete_failover_primary_only", func(t *testing.T) {
		data := []byte("primary-vs-mirror-payload")
		sha := sha256HexBytes(data)
		primary := NewMemoryBackend()
		mirror := NewMemoryBackend()
		if err := primary.Put(ctx, "k", []byte("corrupted-different-bytes"), "application/octet-stream"); err != nil {
			t.Fatalf("seed primary: %v", err)
		}
		if err := mirror.Put(ctx, "k", data, "application/octet-stream"); err != nil {
			t.Fatalf("seed mirror: %v", err)
		}
		fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		// Pass mirror's matching meta as if Stat had succeeded before primary changed.
		mirrorMeta, _ := mirror.Stat(ctx, "k")
		if _, err := verifyExistingObjectSHA256(ctx, fb, "k", int64(len(data)), sha, mirrorMeta, true); !errors.Is(err, ErrPreconditionFailed) {
			t.Fatalf("concrete failover verify err=%v, want ErrPreconditionFailed", err)
		}
		if st := fb.Stats(); st.FallbackReads != 0 {
			t.Fatalf("verification must never read fallback mirror: fallbackReads=%d", st.FallbackReads)
		}
	})

	// (i) Non-comparable value-receiver backend struct containing a slice must not panic.
	t.Run("non_comparable_backend_no_panic", func(t *testing.T) {
		type nonComparableBackend struct {
			*MemoryBackend
			tags []string // makes struct non-comparable
		}
		data := []byte("non-comparable-payload")
		sha := sha256HexBytes(data)
		b := nonComparableBackend{MemoryBackend: NewMemoryBackend(), tags: []string{"a"}}
		if err := b.Put(ctx, "k", data, "application/octet-stream"); err != nil {
			t.Fatalf("Put: %v", err)
		}
		if _, err := verifyExistingObjectSHA256(ctx, b, "k", int64(len(data)), sha, ObjectMeta{}, false); !errors.Is(err, errors.ErrUnsupported) {
			t.Fatalf("verifyExistingObjectSHA256(non-comparable VerifiedRangeBackend wrapper) err=%v, want errors.ErrUnsupported", err)
		}
	})

	// (j) Key-rewriting wrapper embedding *FailoverBackend preserves outer overrides.
	t.Run("key_rewriting_wrapper_preserves_overrides", func(t *testing.T) {
		data := []byte("translated-key-payload")
		sha := sha256HexBytes(data)
		primary := NewMemoryBackend()
		mirror := NewMemoryBackend()
		fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		w := keyRewriteFailoverWrapper{FailoverBackend: fb, prefix: "ns/"}
		if _, err := w.PutIfAbsent(ctx, "k", data, "application/octet-stream"); err != nil {
			t.Fatalf("PutIfAbsent: %v", err)
		}
		wantMeta, err := primary.Stat(ctx, "ns/k")
		if err != nil {
			t.Fatalf("primary.Stat(ns/k): %v", err)
		}
		gotETag, err := verifyExistingObjectSHA256(ctx, w, "k", int64(len(data)), sha, ObjectMeta{}, false)
		if err != nil {
			t.Fatalf("verifyExistingObjectSHA256(key-rewrite wrapper): %v", err)
		}
		if gotETag != wantMeta.ETag {
			t.Fatalf("gotETag=%q, want %q", gotETag, wantMeta.ETag)
		}
		// Empty object stored only at the rewritten key must verify via GetWithETagRouted.
		emptySHA := sha256HexBytes(nil)
		if _, err := w.PutIfAbsent(ctx, "empty", nil, "application/octet-stream"); err != nil {
			t.Fatalf("PutIfAbsent empty: %v", err)
		}
		emptyMeta, err := primary.Stat(ctx, "ns/empty")
		if err != nil {
			t.Fatalf("primary.Stat(ns/empty): %v", err)
		}
		gotETag, err = verifyExistingObjectSHA256(ctx, w, "empty", 0, emptySHA, ObjectMeta{}, false)
		if err != nil {
			t.Fatalf("verifyExistingObjectSHA256(empty key-rewrite wrapper): %v", err)
		}
		if gotETag != emptyMeta.ETag {
			t.Fatalf("gotETag=%q, want %q", gotETag, emptyMeta.ETag)
		}
	})

	// (g) Multi-chunk or single-chunk range response omitting ETag falls back
	// to a single authoritative full read returning the full read's ETag;
	// genuine ETag mismatch is still rejected.
	t.Run("missing_range_etag_falls_back_to_full_read", func(t *testing.T) {
		multi := bytes.Repeat([]byte("S"), (1<<20)+128)
		multiSHA := sha256HexBytes(multi)
		b := &customVerifyVRBackend{
			MemoryBackend: NewMemoryBackend(),
			hasStatMeta:   true,
			statMeta:      ObjectMeta{Size: int64(len(multi)), ETag: ""},
			vrHook: func(offset int64, resp RangeResponse) RangeResponse {
				if offset == 0 {
					resp.ETag = ""
				}
				return resp
			},
		}
		if err := b.Put(ctx, "k-multi", multi, "application/octet-stream"); err != nil {
			t.Fatalf("Put multi: %v", err)
		}
		wantMeta, _ := b.MemoryBackend.Stat(ctx, "k-multi")
		gotETag, err := verifyExistingObjectWithRangeSHA256(ctx, b, b, "k-multi", int64(len(multi)), multiSHA, b.statMeta, true)
		if err != nil {
			t.Fatalf("multi-chunk missing ETag fallback err=%v", err)
		}
		if gotETag != wantMeta.ETag {
			t.Fatalf("multi-chunk fallback gotETag=%q, want %q", gotETag, wantMeta.ETag)
		}

		// Actual non-empty ETag mismatch must still fail with ErrPreconditionFailed.
		bMismatch := &customVerifyVRBackend{
			MemoryBackend: NewMemoryBackend(),
			hasStatMeta:   true,
			statMeta:      ObjectMeta{Size: int64(len(multi)), ETag: `"expected"`},
			vrHook: func(_ int64, resp RangeResponse) RangeResponse {
				resp.ETag = `"different"`
				return resp
			},
		}
		if err := bMismatch.Put(ctx, "k-multi", multi, "application/octet-stream"); err != nil {
			t.Fatalf("Put mismatch: %v", err)
		}
		if _, err := verifyExistingObjectWithRangeSHA256(ctx, bMismatch, bMismatch, "k-multi", int64(len(multi)), multiSHA, bMismatch.statMeta, true); !errors.Is(err, ErrPreconditionFailed) {
			t.Fatalf("mismatched ETag err=%v, want ErrPreconditionFailed", err)
		}
		// HEAD returned ETag, 206 omitted ETag (rangehttp.ErrMissingETag) -> fallback to full read.
		bMissingErr := &errOnRangeVRBackend{
			MemoryBackend: NewMemoryBackend(),
			rangeErr:      fmt.Errorf("%w: expected \"head-etag\"", rangehttp.ErrMissingETag),
		}
		if err := bMissingErr.Put(ctx, "k-missing-err", multi, "application/octet-stream"); err != nil {
			t.Fatalf("Put missing err: %v", err)
		}
		wantMissingMeta, _ := bMissingErr.MemoryBackend.Stat(ctx, "k-missing-err")
		gotMissingETag, err := verifyExistingObjectWithRangeSHA256(ctx, bMissingErr, bMissingErr, "k-missing-err", int64(len(multi)), multiSHA, ObjectMeta{Size: int64(len(multi)), ETag: `"head-etag"`}, true)
		if err != nil {
			t.Fatalf("ErrMissingETag fallback err=%v", err)
		}
		if gotMissingETag != wantMissingMeta.ETag {
			t.Fatalf("ErrMissingETag fallback gotETag=%q, want %q", gotMissingETag, wantMissingMeta.ETag)
		}
	})

	// (k) Wrapper inheriting promoted GetRangeVerified without opting into
	// routed ETag reads fails clearly instead of bypassing key routing or
	// returning an empty ETag that lets a future range read latch a replacement.
	t.Run("embedded_wrapper_inherits_range_preserves_key_routing", func(t *testing.T) {
		data := bytes.Repeat([]byte("R"), (1<<20)+64)
		sha := sha256HexBytes(data)
		inner := NewMemoryBackend()
		w := keyRewriteNoRangeOverride{MemoryBackend: inner, prefix: "ns/"}
		if _, err := w.PutIfAbsent(ctx, "k", data, "application/octet-stream"); err != nil {
			t.Fatalf("PutIfAbsent: %v", err)
		}
		if _, err := verifyExistingObjectSHA256(ctx, w, "k", int64(len(data)), sha, ObjectMeta{}, false); !errors.Is(err, errors.ErrUnsupported) {
			t.Fatalf("verifyExistingObjectSHA256(inherited range wrapper) err=%v, want errors.ErrUnsupported", err)
		}
	})

	// (l) Wrapper embedding *MemoryBackend that rewrites Stat/Get (and PutIfAbsent)
	// while inheriting promoted GetWithETag fails closed rather than bypassing
	// key translation or returning an empty ETag, whereas a wrapper explicitly
	// implementing RoutedGetWithETagBackend preserves its verified ETag.
	t.Run("embedded_wrapper_inherits_get_with_etag_preserves_key_routing", func(t *testing.T) {
		data := []byte("rewritten-get-only")
		sha := sha256HexBytes(data)
		inner := NewMemoryBackend()
		w := keyRewriteNoGWEOverride{MemoryBackend: inner, prefix: "ns/"}
		if _, err := w.PutIfAbsent(ctx, "k", data, "application/octet-stream"); err != nil {
			t.Fatalf("PutIfAbsent: %v", err)
		}
		// Seed a decoy object with different bytes at the untranslated key.
		if err := inner.Put(ctx, "k", []byte("wrong-untranslated"), "application/octet-stream"); err != nil {
			t.Fatalf("seed decoy: %v", err)
		}
		if _, err := verifyExistingObjectSHA256(ctx, w, "k", int64(len(data)), sha, ObjectMeta{}, false); !errors.Is(err, errors.ErrUnsupported) {
			t.Fatalf("verifyExistingObjectSHA256(inherited GetWithETag) err=%v, want errors.ErrUnsupported", err)
		}

		// Wrapper opting into RoutedGetWithETagBackend preserves the exact verified ETag.
		wantMeta, err := inner.Stat(ctx, "ns/k")
		if err != nil || wantMeta.ETag == "" {
			t.Fatalf("inner.Stat(ns/k) = (%+v, %v), want non-empty ETag", wantMeta, err)
		}
		routed := routedGWEWrapper{keyRewriteNoGWEOverride: w}
		gotETag, err := verifyExistingObjectSHA256(ctx, routed, "k", int64(len(data)), sha, ObjectMeta{}, false)
		if err != nil {
			t.Fatalf("verifyExistingObjectSHA256(RoutedGetWithETagBackend): %v", err)
		}
		if gotETag != wantMeta.ETag {
			t.Fatalf("gotETag=%q, want %q", gotETag, wantMeta.ETag)
		}
	})

	// (o) Wrapper opting into RoutedStreamGetWithETagBackend verifies with
	// bounded streaming reads (zero full Get), binds the exact ETag, and
	// rejects oversized bodies without unbounded draining.
	t.Run("routed_stream_get_with_etag_bounded_verify", func(t *testing.T) {
		data := bytes.Repeat([]byte("Q"), (1<<20)+256)
		sha := sha256HexBytes(data)
		inner := NewMemoryBackend()
		w := &routedStreamGWEWrapper{
			MemoryBackend: inner,
			prefix:        "ns/",
		}
		if _, err := inner.PutIfAbsent(ctx, "ns/k", data, "application/octet-stream"); err != nil {
			t.Fatalf("seed ns/k: %v", err)
		}
		wantMeta, err := inner.Stat(ctx, "ns/k")
		if err != nil || wantMeta.ETag == "" {
			t.Fatalf("inner.Stat(ns/k) = (%+v, %v), want non-empty ETag", wantMeta, err)
		}
		gotETag, err := verifyExistingObjectSHA256(ctx, w, "k", int64(len(data)), sha, ObjectMeta{}, false)
		if err != nil {
			t.Fatalf("verifyExistingObjectSHA256(RoutedStreamGetWithETagBackend): %v", err)
		}
		if gotETag != wantMeta.ETag {
			t.Fatalf("gotETag=%q, want %q", gotETag, wantMeta.ETag)
		}
		if w.streamCalls != 1 || w.getCalls != 0 {
			t.Fatalf("calls: stream=%d get=%d, want stream=1 get=0", w.streamCalls, w.getCalls)
		}

		// Oversized body must fail closed without draining past expectedSize+1.
		trk := &countingCloseReader{data: make([]byte, len(data)+64)}
		wOver := &routedStreamGWEWrapper{
			MemoryBackend: inner,
			prefix:        "ns/",
			overrideRC:    trk,
			overrideETag:  `"oversized"`,
		}
		if _, err := verifyExistingObjectSHA256(ctx, wOver, "k", int64(len(data)), sha, ObjectMeta{Size: -1}, true); !errors.Is(err, ErrPreconditionFailed) {
			t.Fatalf("oversized stream err=%v, want ErrPreconditionFailed", err)
		}
		if !trk.closed {
			t.Fatalf("expected oversized stream reader to be closed")
		}
		if trk.readBytes > int64(len(data))+1 {
			t.Fatalf("oversized stream drained %d bytes, want <= %d", trk.readBytes, int64(len(data))+1)
		}
	})

	// (n) Conflict verification (hasMeta=false) must fall through to a full
	// read even when Stat returns ErrNotFound (e.g. HTTP HEAD 404 while GET
	// serves the object), and propagate ErrNotFound if GET also misses.
	t.Run("conflict_verify_stat_not_found_falls_back_to_get", func(t *testing.T) {
		data := []byte("head-404-get-200-object")
		sha := sha256HexBytes(data)
		inner := NewMemoryBackend()
		if err := inner.Put(ctx, "k", data, "application/octet-stream"); err != nil {
			t.Fatalf("Put: %v", err)
		}
		w := statNotFoundWrapper{inner: inner}
		gotETag, err := verifyExistingObjectSHA256(ctx, w, "k", int64(len(data)), sha, ObjectMeta{}, false)
		if err != nil {
			t.Fatalf("verifyExistingObjectSHA256(stat ErrNotFound, get 200): %v", err)
		}
		if gotETag != "" {
			t.Fatalf("gotETag=%q, want empty for wrapper Get fallback", gotETag)
		}
		if _, err := verifyExistingObjectSHA256(ctx, w, "missing", int64(len(data)), sha, ObjectMeta{}, false); !errors.Is(err, ErrNotFound) {
			t.Fatalf("verifyExistingObjectSHA256(stat ErrNotFound, get ErrNotFound) err=%v, want ErrNotFound", err)
		}
	})

	// (m) Embedded *FailoverBackend with FallbackOnNotFound=true whose primary
	// lacks GetWithETag must NOT verify an inventory segment against the mirror.
	t.Run("embedded_failover_mirror_only_segment_not_reused", func(t *testing.T) {
		segData := []byte("mirror-only-segment-bytes")
		segSHA := sha256HexBytes(segData)
		idxData := []byte("idx-bytes")
		localDir := makeStageTestDir(t, map[string][]byte{"value-l255-000001.log": segData})
		objKey := joinPrefixKey("pfx", "objects/"+segSHA[:2]+"/"+segSHA+"/value-l255-000001.log")

		primary := &condNoGWEPlainBackend{inner: NewMemoryBackend()}
		mirror := NewMemoryBackend()
		if err := mirror.Put(ctx, objKey, segData, "application/octet-stream"); err != nil {
			t.Fatalf("seed mirror: %v", err)
		}
		fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{FallbackOnNotFound: true})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		wrapped := embeddedFailoverWrapper{FailoverBackend: fb}
		inv := &SnapshotInventory{
			SchemaVersion: SnapshotManifestSchemaVersion,
			Files: []SnapshotFile{
				{Path: "index.db", Bytes: int64(len(idxData)), SHA256: sha256HexBytes(idxData)},
				{Path: "leaf_vlog/value-l255-000001.log", Bytes: int64(len(segData)), SHA256: segSHA},
			},
		}
		if _, err := StageIncrementalSnapshot(ctx, nil, localDir, wrapped, "pfx", nil, PublishOptions{
			SnapshotID: "snap-no-mirror-verify",
			Inventory:  inv,
		}); err != nil {
			t.Fatalf("StageIncrementalSnapshot: %v", err)
		}
		if st := fb.Stats(); st.FallbackReads != 0 {
			t.Fatalf("staging must never read from failover mirror: fallbackReads=%d", st.FallbackReads)
		}
		gotPrimary, err := primary.Get(ctx, objKey)
		if err != nil || !bytes.Equal(gotPrimary, segData) {
			t.Fatalf("expected segment uploaded to primary, got err=%v len=%d", err, len(gotPrimary))
		}
	})

	// (h) Zero-byte verification on embedded *FailoverBackend whose primary lacks GetWithETag.
	t.Run("zero_size_embedded_failover_without_get_with_etag", func(t *testing.T) {
		sha := sha256HexBytes(nil)
		primary := &emptyETagPlainBackend{inner: NewMemoryBackend()}
		if err := primary.Put(ctx, "empty", nil, "application/octet-stream"); err != nil {
			t.Fatalf("seed primary: %v", err)
		}
		mirror := NewMemoryBackend()
		fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		wrapped := embeddedFailoverWrapper{FailoverBackend: fb}
		if _, err := verifyExistingObjectSHA256(ctx, wrapped, "empty", 0, sha, ObjectMeta{Size: 0}, true); !errors.Is(err, errors.ErrUnsupported) {
			t.Fatalf("verifyExistingObjectSHA256(empty embedded failover without routed ETag) err=%v, want errors.ErrUnsupported", err)
		}
	})
}

type errOnRangeVRBackend struct {
	*MemoryBackend
	rangeErr error
}

func (b *errOnRangeVRBackend) GetRangeVerified(context.Context, string, int64, int64, int64, string) (RangeResponse, error) {
	return RangeResponse{}, b.rangeErr
}

func (b *errOnRangeVRBackend) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return b.MemoryBackend.GetWithETag(ctx, key)
}

type condNoGWEPlainBackend struct {
	inner *MemoryBackend
}

func (b *condNoGWEPlainBackend) Put(ctx context.Context, key string, data []byte, contentType string) error {
	return b.inner.Put(ctx, key, data, contentType)
}
func (b *condNoGWEPlainBackend) PutIfAbsent(ctx context.Context, key string, data []byte, contentType string) (string, error) {
	return b.inner.PutIfAbsent(ctx, key, data, contentType)
}
func (b *condNoGWEPlainBackend) PutIfMatch(ctx context.Context, key string, data []byte, contentType, expectedETag string) (string, error) {
	return b.inner.PutIfMatch(ctx, key, data, contentType, expectedETag)
}
func (b *condNoGWEPlainBackend) Get(ctx context.Context, key string) ([]byte, error) {
	return b.inner.Get(ctx, key)
}
func (b *condNoGWEPlainBackend) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	return b.inner.GetRange(ctx, key, offset, length)
}
func (b *condNoGWEPlainBackend) GetRangeVerified(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (RangeResponse, error) {
	return b.inner.GetRangeVerified(ctx, key, offset, length, expectedSize, expectedETag)
}
func (b *condNoGWEPlainBackend) Stat(ctx context.Context, key string) (ObjectMeta, error) {
	return b.inner.Stat(ctx, key)
}

type keyRewriteNoGWEOverride struct {
	*MemoryBackend
	prefix string
}

func (w keyRewriteNoGWEOverride) PutIfAbsent(ctx context.Context, key string, data []byte, contentType string) (string, error) {
	return w.MemoryBackend.PutIfAbsent(ctx, w.prefix+key, data, contentType)
}
func (w keyRewriteNoGWEOverride) Stat(ctx context.Context, key string) (ObjectMeta, error) {
	return w.MemoryBackend.Stat(ctx, w.prefix+key)
}
func (w keyRewriteNoGWEOverride) Get(ctx context.Context, key string) ([]byte, error) {
	return w.MemoryBackend.Get(ctx, w.prefix+key)
}

type routedGWEWrapper struct {
	keyRewriteNoGWEOverride
}

func (w routedGWEWrapper) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.MemoryBackend.GetWithETag(ctx, w.prefix+key)
}

type statNotFoundWrapper struct {
	inner *MemoryBackend
}

func (w statNotFoundWrapper) Put(ctx context.Context, key string, data []byte, contentType string) error {
	return w.inner.Put(ctx, key, data, contentType)
}
func (w statNotFoundWrapper) Get(ctx context.Context, key string) ([]byte, error) {
	return w.inner.Get(ctx, key)
}
func (w statNotFoundWrapper) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	return w.inner.GetRange(ctx, key, offset, length)
}
func (w statNotFoundWrapper) Stat(context.Context, string) (ObjectMeta, error) {
	return ObjectMeta{}, ErrNotFound
}

type countingCloseReader struct {
	data      []byte
	off       int
	readBytes int64
	closed    bool
}

func (r *countingCloseReader) Read(p []byte) (int, error) {
	if r.off >= len(r.data) {
		return 0, io.EOF
	}
	n := copy(p, r.data[r.off:])
	r.off += n
	r.readBytes += int64(n)
	return n, nil
}

func (r *countingCloseReader) Close() error {
	r.closed = true
	return nil
}

type routedStreamGWEWrapper struct {
	*MemoryBackend
	prefix       string
	streamCalls  int
	getCalls     int
	overrideRC   io.ReadCloser
	overrideETag string
}

func (w *routedStreamGWEWrapper) Stat(ctx context.Context, key string) (ObjectMeta, error) {
	return w.MemoryBackend.Stat(ctx, w.prefix+key)
}
func (w *routedStreamGWEWrapper) Get(ctx context.Context, key string) ([]byte, error) {
	w.getCalls++
	return w.MemoryBackend.Get(ctx, w.prefix+key)
}
func (w *routedStreamGWEWrapper) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	w.streamCalls++
	if w.overrideRC != nil {
		return w.overrideRC, w.overrideETag, nil
	}
	data, etag, err := w.MemoryBackend.GetWithETag(ctx, w.prefix+key)
	if err != nil {
		return nil, "", err
	}
	return io.NopCloser(bytes.NewReader(data)), etag, nil
}

type keyRewriteNoRangeOverride struct {
	*MemoryBackend
	prefix string
}

func (w keyRewriteNoRangeOverride) PutIfAbsent(ctx context.Context, key string, data []byte, contentType string) (string, error) {
	return w.MemoryBackend.PutIfAbsent(ctx, w.prefix+key, data, contentType)
}
func (w keyRewriteNoRangeOverride) Stat(ctx context.Context, key string) (ObjectMeta, error) {
	return w.MemoryBackend.Stat(ctx, w.prefix+key)
}
func (w keyRewriteNoRangeOverride) Get(ctx context.Context, key string) ([]byte, error) {
	return w.MemoryBackend.Get(ctx, w.prefix+key)
}
func (w keyRewriteNoRangeOverride) GetWithETag(ctx context.Context, key string) ([]byte, string, error) {
	return w.MemoryBackend.GetWithETag(ctx, w.prefix+key)
}

type keyRewriteFailoverWrapper struct {
	*FailoverBackend
	prefix string
}

func (w keyRewriteFailoverWrapper) PutIfAbsent(ctx context.Context, key string, data []byte, contentType string) (string, error) {
	return w.FailoverBackend.PutIfAbsent(ctx, w.prefix+key, data, contentType)
}
func (w keyRewriteFailoverWrapper) Stat(ctx context.Context, key string) (ObjectMeta, error) {
	return w.FailoverBackend.Stat(ctx, w.prefix+key)
}
func (w keyRewriteFailoverWrapper) Get(ctx context.Context, key string) ([]byte, error) {
	return w.FailoverBackend.Get(ctx, w.prefix+key)
}
func (w keyRewriteFailoverWrapper) GetWithETag(ctx context.Context, key string) ([]byte, string, error) {
	return w.FailoverBackend.GetWithETag(ctx, w.prefix+key)
}
func (w keyRewriteFailoverWrapper) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.FailoverBackend.GetWithETag(ctx, w.prefix+key)
}
func (w keyRewriteFailoverWrapper) GetRangeVerified(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (RangeResponse, error) {
	return w.FailoverBackend.GetRangeVerified(ctx, w.prefix+key, offset, length, expectedSize, expectedETag)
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

type cancelOnSecondRead struct {
	cancel context.CancelFunc
	reads  int
}

func (r *cancelOnSecondRead) Read(p []byte) (int, error) {
	if r.reads == 1 {
		r.cancel()
	}
	r.reads++
	for i := range p {
		p[i] = byte(i)
	}
	return len(p), nil
}

func TestHashLocalFileStreaming_RespectsContextCancel(t *testing.T) {
	// Item 7 (#1860): hashLocalFileOnly and spoolImmutableCopy honor canceled
	// ctx and clean up temp files both on pre-cancellation and mid-copy cancel.
	tmpRoot := t.TempDir()
	t.Setenv("TMPDIR", tmpRoot)
	data := bytes.Repeat([]byte("z"), 128<<10)
	sha := sha256HexBytes(data)
	src := filepath.Join(t.TempDir(), "seg.log")
	if err := os.WriteFile(src, data, 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	info, err := os.Stat(src)
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, _, _, err := hashLocalFileOnly(ctx, src, info); !errors.Is(err, context.Canceled) {
		t.Fatalf("hashLocalFileOnly(canceled) err=%v, want context.Canceled", err)
	}
	if f, _, _, _, err := spoolImmutableCopy(ctx, src, int64(len(data)), sha, info, ""); !errors.Is(err, context.Canceled) || f != nil {
		t.Fatalf("spoolImmutableCopy(canceled) = (%v, %v), want (nil, context.Canceled)", f, err)
	}

	// Deterministic mid-copy cancel after temp file creation must clean up temp file.
	midCtx, midCancel := context.WithCancel(context.Background())
	defer midCancel()
	if f, _, _, _, err := copyAndHashToTemp(midCtx, &cancelOnSecondRead{cancel: midCancel}, ""); !errors.Is(err, context.Canceled) || f != nil {
		t.Fatalf("copyAndHashToTemp(mid-cancel) = (%v, %v), want (nil, context.Canceled)", f, err)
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

func (b *retry409StreamBackend) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return b.PutReaderIfAbsent(ctx, key, r, size, contentType)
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

type tempDirSpyStreamBackend struct {
	*MemoryBackend
	scratchDir   string
	sawTempInDir bool
}

func (b *tempDirSpyStreamBackend) PutReaderIfAbsentRouted(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	return b.PutReaderIfAbsent(ctx, key, r, size, contentType)
}

func (b *tempDirSpyStreamBackend) PutReaderIfAbsent(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	if f, ok := r.(*os.File); ok {
		if filepath.Dir(f.Name()) == filepath.Clean(b.scratchDir) {
			b.sawTempInDir = true
		}
	}
	data, err := io.ReadAll(r)
	if err != nil {
		return "", err
	}
	return b.MemoryBackend.PutIfAbsent(ctx, key, data, contentType)
}

func TestStageIncrementalSnapshot_RespectsPublishOptionsTempDir(t *testing.T) {
	// Finding 3 (#1861 / PRRT_kwDOWSOVKs7Jo7U6): PublishOptions.TempDir selects
	// the scratch directory for streaming immutable spools and is cleaned up.
	payload := []byte("scratch-tempdir-segment-payload")
	localDir := makeStageTestDir(t, map[string][]byte{"value-l255-000001.log": payload})
	scratchDir := t.TempDir()
	b := &tempDirSpyStreamBackend{
		MemoryBackend: NewMemoryBackend(),
		scratchDir:    scratchDir,
	}
	if _, err := StageIncrementalSnapshot(context.Background(), nil, localDir, b, "pfx", nil, PublishOptions{
		SnapshotID:  "snap-custom-tmpdir",
		Concurrency: 1,
		TempDir:     scratchDir,
	}); err != nil {
		t.Fatalf("StageIncrementalSnapshot: %v", err)
	}
	if !b.sawTempInDir {
		t.Fatalf("expected spool file created under PublishOptions.TempDir %q", scratchDir)
	}
	entries, err := os.ReadDir(scratchDir)
	if err != nil {
		t.Fatalf("ReadDir(%q): %v", scratchDir, err)
	}
	if len(entries) != 0 {
		t.Fatalf("leaked temp files in %q: %v", scratchDir, entries)
	}
}

func TestFSBackend_PublishETagCacheSeedingAndInvalidation(t *testing.T) {
	// PRRT_kwDOWSOVKs7JxP-S: on Unix, os.Rename keeps the temp file handle open
	// across publication and seeds etagCache when pre/post fsFileIdentity match
	// exactly, so the first small GetRangeVerified hits the cache without hashing.
	// Hard-link publication (PutIfAbsent) always invalidates etagCache, and an
	// in-place overwrite with restored mtime never inherits the cached ETag.
	root := t.TempDir()
	b, err := NewFSBackend(root)
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	ctx := context.Background()

	var hashPasses int
	prevHook := testFSGetRangeHashHook
	testFSGetRangeHashHook = func() { hashPasses++ }
	t.Cleanup(func() { testFSGetRangeHashHook = prevHook })

	payload := []byte("0123456789abcdef-put-seeded")
	sum := sha256.Sum256(payload)
	wantETag := formatSHA256ETag(sum)

	// (a) Put uses os.Rename and seeds etagCache ONLY when pre/post
	// fsFileIdentity (including ctime) match exactly. On filesystems where
	// rename(2) bumps ctime (e.g. Linux 7.0 multigrain ext4/tmpfs) or where
	// handles close before rename (Windows/other), Put invalidates etagCache
	// and the first GetRangeVerified hashes lazily rather than trusting an
	// unverified post-publication ctime.
	if err := b.Put(ctx, "put-obj", payload, ""); err != nil {
		t.Fatalf("Put: %v", err)
	}
	b.mu.Lock()
	_, putSeeded := b.etagCache["put-obj"]
	b.mu.Unlock()
	hashPasses = 0
	rr, err := b.GetRangeVerified(ctx, "put-obj", 0, int64(len(payload)), int64(len(payload)), wantETag)
	if err != nil {
		t.Fatalf("GetRangeVerified after Put: %v", err)
	}
	if string(rr.Data) != string(payload) || rr.ETag != wantETag {
		t.Fatalf("GetRangeVerified mismatch: data=%q etag=%q", rr.Data, rr.ETag)
	}
	if putSeeded {
		if hashPasses != 0 {
			t.Fatalf("expected cache hit (0 hash passes) when Put seeded etagCache, got %d", hashPasses)
		}
	} else {
		if hashPasses != 1 {
			t.Fatalf("expected 1 lazy hash pass when Put invalidated etagCache, got %d", hashPasses)
		}
	}

	// Deterministic check of cachePublishedETagVerified: matching pre/post
	// identity seeds the cache (0 hash passes on GetRangeVerified), while a
	// changed post-publication identity invalidates any existing entry.
	full, err := b.resolvePath("put-obj")
	if err != nil {
		t.Fatalf("resolvePath: %v", err)
	}
	if f, openErr := os.Open(full); openErr == nil {
		if st, statErr := f.Stat(); statErr == nil {
			if id, okID := fsFileIdentityOfFile(f, st); okID {
				b.cachePublishedETagVerified("put-obj", st, id, true, id, true, int64(len(payload)), wantETag, true)
				hashPasses = 0
				if _, err := b.GetRangeVerified(ctx, "put-obj", 0, int64(len(payload)), int64(len(payload)), wantETag); err != nil {
					_ = f.Close()
					t.Fatalf("GetRangeVerified(seeded): %v", err)
				}
				if fsETagCacheIdentityReliable {
					if hashPasses != 0 {
						_ = f.Close()
						t.Fatalf("expected 0 hash passes after verified seed, got %d", hashPasses)
					}
				} else {
					if hashPasses != 1 {
						_ = f.Close()
						t.Fatalf("expected 1 hash pass when etagCache identity is unreliable, got %d", hashPasses)
					}
				}
				// Simulated identity change (e.g. rename/overwrite bumped ctime)
				// must invalidate the existing cached entry.
				b.cachePublishedETagVerified("put-obj", st, fsFileIdentity{}, true, id, true, int64(len(payload)), wantETag, true)
				b.mu.Lock()
				_, stillCached := b.etagCache["put-obj"]
				b.mu.Unlock()
				if stillCached {
					_ = f.Close()
					t.Fatalf("expected mismatched pre/post identity to invalidate etagCache")
				}
			}
		}
		_ = f.Close()
	}

	// Re-warm the cache before testing restored-mtime overwrite.
	if _, err := b.GetRangeVerified(ctx, "put-obj", 0, int64(len(payload)), int64(len(payload)), wantETag); err != nil {
		t.Fatalf("GetRangeVerified(rewarm): %v", err)
	}

	// (b) Same-size in-place overwrite with restored mtime must NOT inherit the
	// cached ETag (ctime changes on Unix / handle identity changes on Windows).
	// Wait past coarse filesystem timestamp ticks so ctime reliably advances.
	time.Sleep(15 * time.Millisecond)
	origInfo, err := os.Stat(full)
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	mutated := []byte("FEDCBA9876543210-put-seeded")
	if len(mutated) != len(payload) {
		t.Fatalf("length mismatch in fixture")
	}
	f, err := os.OpenFile(full, os.O_WRONLY, 0)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	if _, err := f.WriteAt(mutated, 0); err != nil {
		_ = f.Close()
		t.Fatalf("WriteAt: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := os.Chtimes(full, origInfo.ModTime(), origInfo.ModTime()); err != nil {
		t.Fatalf("Chtimes: %v", err)
	}
	if _, err := b.GetRangeVerified(ctx, "put-obj", 0, int64(len(mutated)), int64(len(mutated)), wantETag); !errors.Is(err, ErrRemoteSnapshotStale) {
		t.Fatalf("GetRangeVerified after restored-mtime overwrite err=%v, want ErrRemoteSnapshotStale", err)
	}
	mutSum := sha256.Sum256(mutated)
	wantMutETag := formatSHA256ETag(mutSum)
	rrMut, err := b.GetRangeVerified(ctx, "put-obj", 0, int64(len(mutated)), int64(len(mutated)), wantMutETag)
	if err != nil {
		t.Fatalf("GetRangeVerified(mutated): %v", err)
	}
	if string(rrMut.Data) != string(mutated) || rrMut.ETag != wantMutETag {
		t.Fatalf("mutated mismatch: data=%q etag=%q", rrMut.Data, rrMut.ETag)
	}
	// Repeated Stat + GetRangeVerified on the unchanged file must reuse the
	// cached ETag without rehashing.
	hashPasses = 0
	if meta, err := b.Stat(ctx, "put-obj"); err != nil || meta.ETag != wantMutETag {
		t.Fatalf("repeated Stat = (%+v, %v), want ETag %q", meta, err, wantMutETag)
	}
	if rrHit, err := b.GetRangeVerified(ctx, "put-obj", 0, int64(len(mutated)), int64(len(mutated)), wantMutETag); err != nil || string(rrHit.Data) != string(mutated) {
		t.Fatalf("repeated GetRangeVerified = (%q, %v), want %q", rrHit.Data, err, mutated)
	}
	if fsKeepTempOpenAcrossRename && hashPasses != 0 {
		t.Fatalf("expected 0 hash passes on repeated GetRangeVerified cache hit, got %d", hashPasses)
	}

	// (c) PutIfAbsent uses os.Link on Unix and invalidates etagCache rather
	// than trusting coarse-tick ctime across link+unlink, so the first read hashes.
	if fsSupportsCrossProcessCAS {
		iaPayload := []byte("put-if-absent-invalidates-cache")
		iaETag, err := b.PutIfAbsent(ctx, "ia-obj", iaPayload, "")
		if err != nil {
			t.Fatalf("PutIfAbsent: %v", err)
		}
		hashPasses = 0
		rrIA, err := b.GetRangeVerified(ctx, "ia-obj", 0, int64(len(iaPayload)), int64(len(iaPayload)), iaETag)
		if err != nil {
			t.Fatalf("GetRangeVerified after PutIfAbsent: %v", err)
		}
		if string(rrIA.Data) != string(iaPayload) || rrIA.ETag != iaETag {
			t.Fatalf("PutIfAbsent range mismatch: data=%q etag=%q", rrIA.Data, rrIA.ETag)
		}
		if hashPasses != 1 {
			t.Fatalf("expected 1 hash pass after PutIfAbsent (hard-link invalidates cache), got %d", hashPasses)
		}
	}
}

func TestFSBackend_GetRangeVerified_NoIdentityAndSpoolFailRehashes(t *testing.T) {
	// PRRT_kwDOWSOVKs7Jx1Xe: when fsFileIdentity is unavailable (!okPre) and
	// temp spool creation fails on a cold-cache >1 MiB read with expectedETag,
	// GetRangeVerified validates expectedETag in pass 1 (zero range alloc) and
	// on match runs a single pass-2 hash+capture read, returning buf only if
	// pass 2 still matches expectedETag.
	prevDisable := testDisableFSFileIdentity
	testDisableFSFileIdentity = true
	t.Cleanup(func() { testDisableFSFileIdentity = prevDisable })
	prevSpoolErr := testFSGetRangeSpoolErr
	testFSGetRangeSpoolErr = errors.New("injected spool failure")
	t.Cleanup(func() { testFSGetRangeSpoolErr = prevSpoolErr })

	var pass2Ran int
	prevHook := testFSAfterRangeHashHook
	testFSAfterRangeHashHook = func(pass int) {
		if pass == 2 {
			pass2Ran++
		}
	}
	t.Cleanup(func() { testFSAfterRangeHashHook = prevHook })

	root := t.TempDir()
	data := bytes.Repeat([]byte("R"), (1<<20)+4096)
	sum := sha256.Sum256(data)
	wantETag := formatSHA256ETag(sum)
	if err := os.WriteFile(filepath.Join(root, "big.bin"), data, 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	b, err := NewFSBackend(root)
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	if resp, err := b.GetRangeVerified(context.Background(), "big.bin", 0, int64(len(data)), int64(len(data)), `"wrong"`); !errors.Is(err, ErrRemoteSnapshotStale) || len(resp.Data) != 0 {
		t.Fatalf("mismatch got (len=%d, err=%v), want (0, ErrRemoteSnapshotStale)", len(resp.Data), err)
	}
	if pass2Ran != 0 {
		t.Fatalf("expected pass 2 skipped on ETag mismatch, ran %d times", pass2Ran)
	}
	resp, err := b.GetRangeVerified(context.Background(), "big.bin", 0, int64(len(data)), int64(len(data)), wantETag)
	if err != nil {
		t.Fatalf("match err=%v", err)
	}
	if pass2Ran != 1 {
		t.Fatalf("expected pass 2 to run exactly once on matching read, got %d", pass2Ran)
	}
	if resp.ETag != wantETag || resp.TotalSize != int64(len(data)) || !bytes.Equal(resp.Data, data) {
		t.Fatalf("match unexpected response: len=%d total=%d etag=%q", len(resp.Data), resp.TotalSize, resp.ETag)
	}
}

func TestFSBackend_GetRangeVerified_UnreliableIdentityAndSpoolFailRehashes(t *testing.T) {
	if fsETagCacheIdentityReliable {
		t.Skip("platform has reliable file identity (fsETagCacheIdentityReliable=true)")
	}
	prevSpoolErr := testFSGetRangeSpoolErr
	testFSGetRangeSpoolErr = errors.New("injected spool failure")
	t.Cleanup(func() { testFSGetRangeSpoolErr = prevSpoolErr })

	var pass2Ran int
	prevHook := testFSAfterRangeHashHook
	testFSAfterRangeHashHook = func(pass int) {
		if pass == 2 {
			pass2Ran++
		}
	}
	t.Cleanup(func() { testFSAfterRangeHashHook = prevHook })

	root := t.TempDir()
	data := bytes.Repeat([]byte("W"), (1<<20)+4096)
	sum := sha256.Sum256(data)
	wantETag := formatSHA256ETag(sum)
	if err := os.WriteFile(filepath.Join(root, "big.bin"), data, 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	b, err := NewFSBackend(root)
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	if resp, err := b.GetRangeVerified(context.Background(), "big.bin", 0, int64(len(data)), int64(len(data)), `"wrong"`); !errors.Is(err, ErrRemoteSnapshotStale) || len(resp.Data) != 0 {
		t.Fatalf("mismatch got (len=%d, err=%v), want (0, ErrRemoteSnapshotStale)", len(resp.Data), err)
	}
	if pass2Ran != 0 {
		t.Fatalf("expected pass 2 skipped on ETag mismatch, ran %d times", pass2Ran)
	}
	resp, err := b.GetRangeVerified(context.Background(), "big.bin", 0, int64(len(data)), int64(len(data)), wantETag)
	if err != nil {
		t.Fatalf("match err=%v", err)
	}
	if pass2Ran != 1 {
		t.Fatalf("expected pass 2 to run exactly once on matching read, got %d", pass2Ran)
	}
	if resp.ETag != wantETag || resp.TotalSize != int64(len(data)) || !bytes.Equal(resp.Data, data) {
		t.Fatalf("match unexpected response: len=%d total=%d etag=%q", len(resp.Data), resp.TotalSize, resp.ETag)
	}
}

func TestStageIncrementalSnapshot_ReplacedPathnameAfterHashUsesOriginalFD(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows forbids atomically replacing an open file pathname")
	}
	// PRRT_kwDOWSOVKs7JyN4f: when the pathname is replaced (unlinked/renamed to
	// a new inode) between hashing and spool preparation, StageIncrementalSnapshot
	// rewinds the already-open file descriptor from the hash pass and stages
	// the exact original bytes cleanly (marked unstable because the pathname
	// changed).
	orig := bytes.Repeat([]byte("O"), 4096)
	replacement := bytes.Repeat([]byte("N"), 4096)
	localDir := makeStageTestDir(t, map[string][]byte{"value-l255-000001.log": orig})
	segPath := filepath.Join(localDir, "leaf_vlog", "value-l255-000001.log")
	newPath := filepath.Join(localDir, "leaf_vlog", "replacement.tmp")

	var mutateErr error
	b := &mutateOnStatStreamBackend{
		MemoryBackend: NewMemoryBackend(),
		mutateFn: func() {
			if err := os.WriteFile(newPath, replacement, 0o644); err != nil {
				mutateErr = err
				return
			}
			mutateErr = os.Rename(newPath, segPath)
		},
	}

	manifest, err := StageIncrementalSnapshot(context.Background(), nil, localDir, b, "pfx", nil, PublishOptions{
		SnapshotID:  "snap-replaced-pathname",
		Concurrency: 1,
	})
	if mutateErr != nil {
		t.Fatalf("mutate pathname: %v", mutateErr)
	}
	if err != nil {
		t.Fatalf("StageIncrementalSnapshot: %v", err)
	}
	if len(manifest.RemoteSegments) != 1 {
		t.Fatalf("RemoteSegments len=%d, want 1", len(manifest.RemoteSegments))
	}
	ref := manifest.RemoteSegments[0]
	if ref.Bytes != int64(len(orig)) || ref.SHA256 != sha256HexBytes(orig) {
		t.Fatalf("ref mismatch: %+v", ref)
	}
	if ref.ModTimeUnixNano != 0 || ref.localInfo != nil {
		t.Fatalf("replaced pathname ref must be marked unstable: modTime=%d localInfo=%v", ref.ModTimeUnixNano, ref.localInfo)
	}
	uploaded, err := b.Get(context.Background(), joinPrefixKey("pfx", ref.ObjectKey))
	if err != nil || !bytes.Equal(uploaded, orig) {
		t.Fatalf("uploaded = (len=%d, err=%v), want exact orig bytes", len(uploaded), err)
	}
}

func TestReadAllWithSizeHint(t *testing.T) {
	// PRRT_kwDOWSOVKs7Jyt-i: exact size hint must allocate once with zero
	// doubling copy, while still handling shorter, longer, and zero hints.
	exact := bytes.Repeat([]byte("E"), 4096)
	got, err := readAllWithSizeHint(bytes.NewReader(exact), int64(len(exact)))
	if err != nil || !bytes.Equal(got, exact) {
		t.Fatalf("exact: len=%d err=%v", len(got), err)
	}
	if cap(got) != len(exact) {
		t.Fatalf("exact: cap(got)=%d, want %d (no doubling)", cap(got), len(exact))
	}

	shorter := []byte("short")
	got, err = readAllWithSizeHint(bytes.NewReader(shorter), 1024)
	if err != nil || !bytes.Equal(got, shorter) {
		t.Fatalf("shorter: got=%q err=%v", got, err)
	}

	longer := bytes.Repeat([]byte("L"), 2048)
	got, err = readAllWithSizeHint(bytes.NewReader(longer), 100)
	if err != nil || !bytes.Equal(got, longer) {
		t.Fatalf("longer: len=%d err=%v", len(got), err)
	}

	zero := []byte("zero-hint")
	got, err = readAllWithSizeHint(bytes.NewReader(zero), 0)
	if err != nil || !bytes.Equal(got, zero) {
		t.Fatalf("zero: got=%q err=%v", got, err)
	}

	// PRRT_kwDOWSOVKs7JzSOw: large hinted reads must be bounded per Read call
	// so ctxReader checks cancellation promptly between chunks.
	var (
		maxRead int
		reads   int
	)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	const largeHint = (2 << 20) + 123
	chunkR := &cancelAfterReadReader{
		remaining: largeHint,
		onRead: func(n int) {
			reads++
			if n > maxRead {
				maxRead = n
			}
			if reads == 1 {
				cancel()
			}
		},
	}
	if _, err := readAllWithSizeHint(newCtxReader(ctx, chunkR), largeHint); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled large read err=%v, want context.Canceled", err)
	}
	if maxRead > 1<<20 {
		t.Fatalf("maxRead=%d, want <= %d", maxRead, 1<<20)
	}
}

type cancelAfterReadReader struct {
	remaining int
	onRead    func(n int)
}

func (r *cancelAfterReadReader) Read(p []byte) (int, error) {
	if r.onRead != nil {
		r.onRead(len(p))
	}
	if r.remaining <= 0 {
		return 0, io.EOF
	}
	n := len(p)
	if n > r.remaining {
		n = r.remaining
	}
	r.remaining -= n
	return n, nil
}

type weakETagRoutedRangeBackend struct {
	*MemoryBackend
	returnETag  string
	rangeETag   string
	rangeCalled int
}

func (b *weakETagRoutedRangeBackend) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	data, _, err := b.MemoryBackend.GetWithETag(ctx, key)
	return data, b.returnETag, err
}

func (b *weakETagRoutedRangeBackend) VerifyObjectSHA256Routed(ctx context.Context, key string, expectedSize int64, expectedSHA string) (string, int64, error) {
	data, err := b.MemoryBackend.Get(ctx, key)
	if err != nil {
		return "", 0, err
	}
	if int64(len(data)) != expectedSize || !strings.EqualFold(sha256HexBytes(data), expectedSHA) {
		return "", int64(len(data)), ErrPreconditionFailed
	}
	return b.returnETag, int64(len(data)), nil
}

func (b *weakETagRoutedRangeBackend) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (RangeResponse, error) {
	b.rangeCalled++
	rr, err := b.MemoryBackend.GetRangeVerified(ctx, key, offset, length, expectedSize, "")
	if err != nil {
		return RangeResponse{}, err
	}
	rr.ETag = b.rangeETag
	return rr, nil
}

func TestVerifyExisting_WeakETagFallsBackToRoutedVerifiedRange(t *testing.T) {
	// PRRT_kwDOWSOVKs7JzSOu / PRRT_kwDOWSOVKs7JzSO4: buffered GetWithETagRouted
	// and single-pass VerifyObjectSHA256Routed returning an empty or weak ETag
	// retry via GetRangeVerifiedRouted when requireETag is true.
	ctx := context.Background()
	segData := []byte("weak-etag-routed-range-fallback")
	segSHA := sha256HexBytes(segData)

	// (a) verifyExistingFullRead -> GetWithETagRouted returning weak ETag.
	bFull := &weakETagRoutedRangeBackend{
		MemoryBackend: NewMemoryBackend(),
		returnETag:    `W/"weak"`,
		rangeETag:     `"strong-full"`,
	}
	if err := bFull.Put(ctx, "pfx/obj", segData, ""); err != nil {
		t.Fatalf("Put: %v", err)
	}
	gotETag, err := verifyExistingFullRead(ctx, bFull, "pfx/obj", int64(len(segData)), segSHA, true)
	if err != nil || gotETag != `"strong-full"` || bFull.rangeCalled != 1 {
		t.Fatalf("verifyExistingFullRead = (%q, %v) rangeCalled=%d, want (\"strong-full\", nil, 1)", gotETag, err, bFull.rangeCalled)
	}

	// (b) StageIncrementalSnapshot inventory-backed fast path -> VerifyObjectSHA256Routed returning empty ETag.
	bStage := &weakETagRoutedRangeBackend{
		MemoryBackend: NewMemoryBackend(),
		returnETag:    "",
		rangeETag:     `"strong-stage"`,
	}
	localDir := makeStageTestDir(t, map[string][]byte{"value-l255-000001.log": segData})
	idxData, err := os.ReadFile(filepath.Join(localDir, "index.db"))
	if err != nil {
		t.Fatalf("ReadFile index.db: %v", err)
	}
	segKey := "pfx/objects/" + segSHA[:2] + "/" + segSHA + "/value-l255-000001.log"
	if err := bStage.Put(ctx, segKey, segData, ""); err != nil {
		t.Fatalf("seed seg: %v", err)
	}
	inv := &SnapshotInventory{
		SchemaVersion: SnapshotManifestSchemaVersion,
		Files: []SnapshotFile{
			{Path: "index.db", Bytes: int64(len(idxData)), SHA256: sha256HexBytes(idxData)},
			{Path: "leaf_vlog/value-l255-000001.log", Bytes: int64(len(segData)), SHA256: segSHA},
		},
	}
	m, err := StageIncrementalSnapshot(ctx, nil, localDir, bStage, "pfx", nil, PublishOptions{
		SnapshotID:  "snap-weak-spv-range-fb",
		Inventory:   inv,
		Concurrency: 1,
	})
	if err != nil {
		t.Fatalf("StageIncrementalSnapshot: %v", err)
	}
	if len(m.RemoteSegments) != 1 || m.RemoteSegments[0].ETag != `"strong-stage"` || bStage.rangeCalled != 1 {
		t.Fatalf("RemoteSegments=%+v rangeCalled=%d, want ETag \"strong-stage\" and rangeCalled=1", m.RemoteSegments, bStage.rangeCalled)
	}
}

type selfVerifyingNoRoutedFull struct {
	inner      *MemoryBackend
	rangeCalls int
	rangeETag  string
}

func (b *selfVerifyingNoRoutedFull) Put(ctx context.Context, key string, data []byte, contentType string) error {
	return b.inner.Put(ctx, key, data, contentType)
}
func (b *selfVerifyingNoRoutedFull) Get(ctx context.Context, key string) ([]byte, error) {
	return b.inner.Get(ctx, key)
}
func (b *selfVerifyingNoRoutedFull) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	return b.inner.GetRange(ctx, key, offset, length)
}
func (b *selfVerifyingNoRoutedFull) Stat(ctx context.Context, key string) (ObjectMeta, error) {
	return b.inner.Stat(ctx, key)
}
func (b *selfVerifyingNoRoutedFull) SelfVerifiesRange() bool { return true }
func (b *selfVerifyingNoRoutedFull) GetRangeVerified(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (RangeResponse, error) {
	b.rangeCalls++
	rr, err := b.inner.GetRangeVerified(ctx, key, offset, length, expectedSize, expectedETag)
	if err == nil && b.rangeETag != "" {
		rr.ETag = b.rangeETag
	}
	return rr, err
}

type selfVerifyingWeakRoutedFull struct {
	selfVerifyingNoRoutedFull
}

func (b *selfVerifyingWeakRoutedFull) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	data, _, err := b.inner.GetWithETag(ctx, key)
	return data, `W/"weak"`, err
}

type selfRefEmbedBackend struct {
	Backend
}

type nonCompSliceBackend struct {
	inner *MemoryBackend
	tags  []string
}

func (b nonCompSliceBackend) Put(ctx context.Context, key string, data []byte, contentType string) error {
	return b.inner.Put(ctx, key, data, contentType)
}
func (b nonCompSliceBackend) Get(ctx context.Context, key string) ([]byte, error) {
	return b.inner.Get(ctx, key)
}
func (b nonCompSliceBackend) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	return b.inner.GetRange(ctx, key, offset, length)
}
func (b nonCompSliceBackend) Stat(ctx context.Context, key string) (ObjectMeta, error) {
	return b.inner.Stat(ctx, key)
}

type nonCompPVRValueWrapper struct {
	Backend
}

func (nonCompPVRValueWrapper) PrimarySupportsVerifiedRange() bool { return false }

func TestVerifiedRange_SelfVerifyingAndCycleGuards(t *testing.T) {
	// PRRT_kwDOWSOVKs7J0qDN / PRRT_kwDOWSOVKs7J0qDQ / PRRT_kwDOWSOVKs7J0qDT
	ctx := context.Background()
	data := []byte("self-verifying-shared-selector")
	sha := sha256HexBytes(data)

	// (a) Self-verifying wrapper with no routed full read uses GetRangeVerified.
	svNoFull := &selfVerifyingNoRoutedFull{inner: NewMemoryBackend(), rangeETag: `"strong-sv-nofull"`}
	if err := svNoFull.Put(ctx, "pfx/obj", data, ""); err != nil {
		t.Fatalf("Put: %v", err)
	}
	meta, err := svNoFull.Stat(ctx, "pfx/obj")
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	meta.ETag = ""
	gotETag, err := verifyExistingObjectSHA256Mode(ctx, svNoFull, "pfx/obj", int64(len(data)), sha, meta, true, true)
	if err != nil || gotETag != `"strong-sv-nofull"` || svNoFull.rangeCalls != 1 {
		t.Fatalf("svNoFull = (%q, %v) rangeCalls=%d, want (\"strong-sv-nofull\", nil, 1)", gotETag, err, svNoFull.rangeCalls)
	}

	// (b) Self-verifying wrapper whose routed full read returns a weak ETag
	// retries via GetRangeVerified through retryVerifiedRangeIfMissingStrongETag.
	svWeakFull := &selfVerifyingWeakRoutedFull{
		selfVerifyingNoRoutedFull: selfVerifyingNoRoutedFull{inner: NewMemoryBackend(), rangeETag: `"strong-sv-weak"`},
	}
	if err := svWeakFull.Put(ctx, "pfx/obj", data, ""); err != nil {
		t.Fatalf("Put: %v", err)
	}
	gotETag, err = verifyExistingFullRead(ctx, svWeakFull, "pfx/obj", int64(len(data)), sha, true)
	if err != nil || gotETag != `"strong-sv-weak"` || svWeakFull.rangeCalls != 1 {
		t.Fatalf("svWeakFull = (%q, %v) rangeCalls=%d, want (\"strong-sv-weak\", nil, 1)", gotETag, err, svWeakFull.rangeCalls)
	}

	// (c) Self-referential embedded backend pointer must not overflow stack.
	selfRef := &selfRefEmbedBackend{}
	selfRef.Backend = selfRef
	if fb := embeddedFailoverBackend(selfRef); fb != nil {
		t.Fatalf("embeddedFailoverBackend(selfRef) = %v, want nil", fb)
	}

	// (d) Value wrapper struct whose Backend interface holds a non-comparable
	// slice-backed implementation must not panic in seenWrappers lookup.
	nonComp := nonCompPVRValueWrapper{Backend: nonCompSliceBackend{inner: NewMemoryBackend(), tags: []string{"x"}}}
	if primarySupportsVerifiedRangeThroughTransparent(nonComp) {
		t.Fatalf("expected false for nonCompPVRValueWrapper")
	}

	// (e) PRRT_kwDOWSOVKs7J07Xi: metadata verification (requireETag=false) on a
	// self-verifying wrapper whose range response lacks an ETag falls back to
	// plain Get and succeeds with empty ETag.
	svNoETag := &selfVerifyingNoETagRange{inner: NewMemoryBackend()}
	if err := svNoETag.Put(ctx, "pfx/meta", data, ""); err != nil {
		t.Fatalf("Put: %v", err)
	}
	metaNoETag, err := svNoETag.Stat(ctx, "pfx/meta")
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	metaNoETag.ETag = ""
	if got, err := verifyExistingObjectSHA256Mode(ctx, svNoETag, "pfx/meta", int64(len(data)), sha, metaNoETag, true, false); err != nil || got != "" {
		t.Fatalf("svNoETag metadata verify = (%q, %v), want (\"\", nil)", got, err)
	}

	// (f) PRRT_kwDOWSOVKs7J07Xn: create conflict + Stat returning ErrNotFound +
	// no routed full read + GetRangeVerified returning expected bytes and
	// strong ETag succeeds.
	svStat404 := &selfVerifyingStatNotFound{
		selfVerifyingNoRoutedFull: selfVerifyingNoRoutedFull{inner: NewMemoryBackend(), rangeETag: `"strong-stat404"`},
	}
	if err := svStat404.Put(ctx, "pfx/conflict", data, ""); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if got, err := verifyExistingObjectSHA256Mode(ctx, svStat404, "pfx/conflict", int64(len(data)), sha, ObjectMeta{}, false, true); err != nil || got != `"strong-stat404"` || svStat404.rangeCalls != 1 {
		t.Fatalf("svStat404 = (%q, %v) rangeCalls=%d, want (\"strong-stat404\", nil, 1)", got, err, svStat404.rangeCalls)
	}

	// (g) PRRT_kwDOWSOVKs7J07Xk: VerifyObjectSHA256 with native identity
	// unavailable must reject a same-size overwrite with bumped mtime.
	root := t.TempDir()
	path := filepath.Join(root, "mtime.bin")
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	fsb, err := NewFSBackend(root)
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	prevDisable := testDisableFSFileIdentity
	testDisableFSFileIdentity = true
	t.Cleanup(func() { testDisableFSFileIdentity = prevDisable })
	prevHook := testFSAfterVerifyHashHook
	testFSAfterVerifyHashHook = func() {
		info, serr := os.Stat(path)
		if serr != nil {
			return
		}
		mutated := bytes.Repeat([]byte("M"), len(data))
		_ = os.WriteFile(path, mutated, 0o644)
		bumped := info.ModTime().Add(2 * time.Second)
		_ = os.Chtimes(path, bumped, bumped)
	}
	t.Cleanup(func() { testFSAfterVerifyHashHook = prevHook })
	if _, _, err := fsb.VerifyObjectSHA256(ctx, "mtime.bin", int64(len(data)), sha); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("VerifyObjectSHA256(no-id mtime bump) err=%v, want ErrPreconditionFailed", err)
	}
}

type selfVerifyingNoETagRange struct {
	inner *MemoryBackend
}

func (b *selfVerifyingNoETagRange) Put(ctx context.Context, key string, data []byte, contentType string) error {
	return b.inner.Put(ctx, key, data, contentType)
}
func (b *selfVerifyingNoETagRange) Get(ctx context.Context, key string) ([]byte, error) {
	return b.inner.Get(ctx, key)
}
func (b *selfVerifyingNoETagRange) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	return b.inner.GetRange(ctx, key, offset, length)
}
func (b *selfVerifyingNoETagRange) Stat(ctx context.Context, key string) (ObjectMeta, error) {
	return b.inner.Stat(ctx, key)
}
func (b *selfVerifyingNoETagRange) SelfVerifiesRange() bool { return true }
func (b *selfVerifyingNoETagRange) GetRangeVerified(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (RangeResponse, error) {
	rr, err := b.inner.GetRangeVerified(ctx, key, offset, length, expectedSize, expectedETag)
	rr.ETag = ""
	return rr, err
}

type selfVerifyingStatNotFound struct {
	selfVerifyingNoRoutedFull
}

func (b *selfVerifyingStatNotFound) Stat(context.Context, string) (ObjectMeta, error) {
	return ObjectMeta{}, ErrNotFound
}

type routedRangeOnlyBackend struct {
	inner      *MemoryBackend
	statNotFnd bool
	rangeCalls int
	rangeETag  string
}

func (b *routedRangeOnlyBackend) Put(ctx context.Context, key string, data []byte, contentType string) error {
	return b.inner.Put(ctx, key, data, contentType)
}
func (b *routedRangeOnlyBackend) Get(context.Context, string) ([]byte, error) {
	return nil, errors.ErrUnsupported
}
func (b *routedRangeOnlyBackend) GetRange(context.Context, string, int64, int64) ([]byte, error) {
	return nil, errors.ErrUnsupported
}
func (b *routedRangeOnlyBackend) Stat(ctx context.Context, key string) (ObjectMeta, error) {
	if b.statNotFnd {
		return ObjectMeta{}, ErrNotFound
	}
	meta, err := b.inner.Stat(ctx, key)
	meta.ETag = ""
	return meta, err
}
func (b *routedRangeOnlyBackend) GetWithETagRouted(context.Context, string) ([]byte, string, error) {
	return nil, "", errors.ErrUnsupported
}
func (b *routedRangeOnlyBackend) OpenGetWithETagRouted(context.Context, string) (io.ReadCloser, string, error) {
	return nil, "", errors.ErrUnsupported
}
func (b *routedRangeOnlyBackend) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (RangeResponse, error) {
	b.rangeCalls++
	rr, err := b.inner.GetRangeVerified(ctx, key, offset, length, expectedSize, expectedETag)
	if err == nil && b.rangeETag != "" {
		rr.ETag = b.rangeETag
	}
	return rr, err
}

func TestVerifyExisting_RoutedVerifiedRangeFallbackWhenFullReadUnsupported(t *testing.T) {
	// PRRT_kwDOWSOVKs7J1Tpy: when full reads return ErrUnsupported on a
	// RoutedVerifiedRangeBackend, both the normal path (Stat succeeds) and the
	// Stat-error conflict fallback verify via GetRangeVerifiedRouted.
	ctx := context.Background()
	data := []byte("routed-range-only-fallback-payload")
	sha := sha256HexBytes(data)

	for _, stat404 := range []bool{false, true} {
		name := "stat_ok"
		if stat404 {
			name = "stat_not_found"
		}
		t.Run(name, func(t *testing.T) {
			b := &routedRangeOnlyBackend{
				inner:      NewMemoryBackend(),
				statNotFnd: stat404,
				rangeETag:  `"strong-routed-range"`,
			}
			if err := b.Put(ctx, "pfx/obj", data, ""); err != nil {
				t.Fatalf("Put: %v", err)
			}
			gotETag, err := verifyExistingObjectSHA256Mode(ctx, b, "pfx/obj", int64(len(data)), sha, ObjectMeta{}, false, true)
			if err != nil || gotETag != `"strong-routed-range"` || b.rangeCalls != 1 {
				t.Fatalf("got (%q, %v) rangeCalls=%d, want (\"strong-routed-range\", nil, 1)", gotETag, err, b.rangeCalls)
			}
		})
	}
}

func TestFSBackend_GetRangeVerified_RetriesOnceOnIdenticalAtomicPut(t *testing.T) {
	// PRRT_kwDOWSOVKs7J12HL: publishing identical bytes via atomic Put between
	// hashing and post-read stat bumps the old unlinked inode's ctime;
	// GetRangeVerified retries once from a fresh descriptor and succeeds.
	ctx := context.Background()
	root := t.TempDir()
	b, err := NewFSBackend(root)
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	if runtime.GOOS == "windows" {
		t.Skip("Windows forbids atomically replacing an open file pathname")
	}
	data := bytes.Repeat([]byte("R"), 4096)
	wantETag := formatSHA256ETag(sha256.Sum256(data))
	if err := b.Put(ctx, "obj.bin", data, ""); err != nil {
		t.Fatalf("initial Put: %v", err)
	}
	var (
		hookCalls int
		hookErr   error
	)
	prevHook := testFSAfterRangeHashHook
	testFSAfterRangeHashHook = func(pass int) {
		if pass == 1 {
			hookCalls++
			if hookCalls == 1 {
				time.Sleep(15 * time.Millisecond)
				hookErr = b.Put(ctx, "obj.bin", data, "")
			}
		}
	}
	t.Cleanup(func() { testFSAfterRangeHashHook = prevHook })

	rr, err := b.GetRangeVerified(ctx, "obj.bin", 0, int64(len(data)), int64(len(data)), wantETag)
	if hookErr != nil {
		t.Fatalf("hook Put: %v", hookErr)
	}
	if err != nil {
		t.Fatalf("GetRangeVerified after identical atomic Put: %v", err)
	}
	if !bytes.Equal(rr.Data, data) || rr.ETag != wantETag || rr.TotalSize != int64(len(data)) {
		t.Fatalf("unexpected response: len=%d total=%d etag=%q", len(rr.Data), rr.TotalSize, rr.ETag)
	}
	if hookCalls != 2 {
		t.Fatalf("expected 1 retry (2 hash passes), got %d", hookCalls)
	}
}

func TestFSBackend_GetRangeVerified_RetriesOnceOnReadBackAtomicPut(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows forbids atomically replacing an open file pathname")
	}
	// PRRT_kwDOWSOVKs7J2TrX: replacing a >1 MiB cold-cache file with identical
	// bytes via atomic Put after the post-hash check (during read-back) retries
	// once from a fresh descriptor and succeeds.
	ctx := context.Background()
	root := t.TempDir()
	b, err := NewFSBackend(root)
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	data := bytes.Repeat([]byte("Q"), (1<<20)+4096)
	wantETag := formatSHA256ETag(sha256.Sum256(data))
	if err := b.Put(ctx, "big-rb.bin", data, ""); err != nil {
		t.Fatalf("initial Put: %v", err)
	}
	var (
		readBackHookCalls int
		hookErr           error
	)
	prevRB := testFSAfterRangeReadBackHook
	testFSAfterRangeReadBackHook = func() {
		readBackHookCalls++
		if readBackHookCalls == 1 {
			time.Sleep(15 * time.Millisecond)
			hookErr = b.Put(ctx, "big-rb.bin", data, "")
		}
	}
	t.Cleanup(func() { testFSAfterRangeReadBackHook = prevRB })
	var hashPasses int
	prevHash := testFSGetRangeHashHook
	testFSGetRangeHashHook = func() { hashPasses++ }
	t.Cleanup(func() { testFSGetRangeHashHook = prevHash })

	rr, err := b.GetRangeVerified(ctx, "big-rb.bin", 0, int64(len(data)), int64(len(data)), wantETag)
	if hookErr != nil {
		t.Fatalf("hook Put: %v", hookErr)
	}
	if err != nil {
		t.Fatalf("GetRangeVerified after read-back identical atomic Put: %v", err)
	}
	if !bytes.Equal(rr.Data, data) || rr.ETag != wantETag || rr.TotalSize != int64(len(data)) {
		t.Fatalf("unexpected response: len=%d total=%d etag=%q", len(rr.Data), rr.TotalSize, rr.ETag)
	}
	if readBackHookCalls != 2 || hashPasses != 2 {
		t.Fatalf("expected 1 retry (readBackHookCalls=2, hashPasses=2), got readBack=%d hash=%d", readBackHookCalls, hashPasses)
	}
}

type weakHeadRangeBackend struct {
	inner     *MemoryBackend
	seenWant  string
	rangeETag string
	rangeErr  error
}

func (b *weakHeadRangeBackend) Put(ctx context.Context, key string, data []byte, contentType string) error {
	return b.inner.Put(ctx, key, data, contentType)
}
func (b *weakHeadRangeBackend) Get(ctx context.Context, key string) ([]byte, error) {
	return b.inner.Get(ctx, key)
}
func (b *weakHeadRangeBackend) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	return b.inner.GetRange(ctx, key, offset, length)
}
func (b *weakHeadRangeBackend) Stat(ctx context.Context, key string) (ObjectMeta, error) {
	return b.inner.Stat(ctx, key)
}
func (b *weakHeadRangeBackend) SelfVerifiesRange() bool { return true }
func (b *weakHeadRangeBackend) GetRangeVerified(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (RangeResponse, error) {
	b.seenWant = expectedETag
	if b.rangeErr != nil {
		return RangeResponse{}, b.rangeErr
	}
	rr, err := b.inner.GetRangeVerified(ctx, key, offset, length, expectedSize, expectedETag)
	if err == nil {
		rr.ETag = b.rangeETag
	}
	return rr, err
}

type anonIfaceEmbedWrapper struct {
	Backend
}

func TestVerifyExisting_Review6539604026EdgeCases(t *testing.T) {
	// PRRT_kwDOWSOVKs7J2w23 / w25 / w29 / w3D / w3K
	ctx := context.Background()
	data := []byte("review-6539604026-payload")
	sha := sha256HexBytes(data)

	// (a) Weak HEAD ETag must not pin range verification; binds first strong range ETag.
	bWeakHead := &weakHeadRangeBackend{inner: NewMemoryBackend(), rangeETag: `"strong-from-range"`}
	if err := bWeakHead.Put(ctx, "k", data, ""); err != nil {
		t.Fatalf("Put: %v", err)
	}
	got, err := verifyExistingObjectWithRangeSHA256(ctx, bWeakHead, bWeakHead, "k", int64(len(data)), sha, ObjectMeta{Size: int64(len(data)), ETag: `W/"weak-head"`}, true)
	if err != nil || got != `"strong-from-range"` || bWeakHead.seenWant != "" {
		t.Fatalf("weak HEAD got=(%q, %v) seenWant=%q, want (\"strong-from-range\", nil, \"\")", got, err, bWeakHead.seenWant)
	}

	// (b) !requireETag + range ErrUnsupported falls back to plain Get.
	bUnsup := &weakHeadRangeBackend{inner: NewMemoryBackend(), rangeErr: errors.ErrUnsupported}
	if err := bUnsup.Put(ctx, "k", data, ""); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if got, err := verifyExistingObjectWithRangeSHA256(ctx, bUnsup, bUnsup, "k", int64(len(data)), sha, ObjectMeta{Size: int64(len(data))}, false); err != nil || got != "" {
		t.Fatalf("range ErrUnsupported metadata got=(%q, %v), want (\"\", nil)", got, err)
	}

	// (c) Weak range response ETag discards partial verification and falls back to full read.
	bWeakResp := &weakHeadRangeBackend{inner: NewMemoryBackend(), rangeETag: `W/"weak-range"`}
	if err := bWeakResp.Put(ctx, "k", data, ""); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if got, err := verifyExistingObjectWithRangeSHA256(ctx, bWeakResp, bWeakResp, "k", int64(len(data)), sha, ObjectMeta{Size: int64(len(data))}, false); err != nil || got != "" {
		t.Fatalf("weak range ETag metadata got=(%q, %v), want (\"\", nil)", got, err)
	}

	// (d) Encoded 206 falls back to full read for !requireETag, rejected for requireETag.
	bEnc := &weakHeadRangeBackend{inner: NewMemoryBackend(), rangeErr: fmt.Errorf("%w: \"zstd\"", rangehttp.ErrContentEncoding)}
	if err := bEnc.Put(ctx, "k", data, ""); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if got, err := verifyExistingObjectWithRangeSHA256(ctx, bEnc, bEnc, "k", int64(len(data)), sha, ObjectMeta{Size: int64(len(data))}, false); err != nil || got != "" {
		t.Fatalf("encoded 206 metadata got=(%q, %v), want (\"\", nil)", got, err)
	}
	if _, err := verifyExistingObjectWithRangeSHA256(ctx, bEnc, bEnc, "k", int64(len(data)), sha, ObjectMeta{Size: int64(len(data))}, true); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("encoded 206 requireETag err=%v, want ErrPreconditionFailed", err)
	}

	// (e) Anonymous interface field wrapping a cyclic *FailoverBackend is inspected safely.
	cyc := anonIfaceEmbedWrapper{}
	cycFB, err := NewFailoverBackend(&cyc, NewMemoryBackend(), FailoverOptions{})
	if err != nil {
		t.Fatalf("NewFailoverBackend: %v", err)
	}
	cyc.Backend = cycFB
	if fb := embeddedFailoverBackend(&cyc); fb != cycFB {
		t.Fatalf("embeddedFailoverBackend(anonIface) = %v, want %v", fb, cycFB)
	}
	if cycFB.PrimarySupportsVerifiedRange() {
		t.Fatalf("expected PrimarySupportsVerifiedRange() == false on anonymous interface cycle")
	}
}

type staleStatRoutedStreamBackend struct {
	inner     *MemoryBackend
	statCalls int
	data      []byte
	etag      string
}

func (b *staleStatRoutedStreamBackend) Put(ctx context.Context, key string, data []byte, ct string) error {
	return b.inner.Put(ctx, key, data, ct)
}
func (b *staleStatRoutedStreamBackend) Get(ctx context.Context, key string) ([]byte, error) {
	return b.inner.Get(ctx, key)
}
func (b *staleStatRoutedStreamBackend) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	return b.inner.GetRange(ctx, key, off, n)
}
func (b *staleStatRoutedStreamBackend) Stat(context.Context, string) (ObjectMeta, error) {
	b.statCalls++
	return ObjectMeta{Size: int64(len(b.data)) + 999, ETag: `"stale-head"`}, nil
}
func (b *staleStatRoutedStreamBackend) OpenGetWithETagRouted(context.Context, string) (io.ReadCloser, string, error) {
	return io.NopCloser(bytes.NewReader(b.data)), b.etag, nil
}

type missingETagCondBackend struct {
	inner           *MemoryBackend
	missingKeyMatch func(key string) bool
	putSeq          int
}

func (b *missingETagCondBackend) Put(ctx context.Context, key string, data []byte, ct string) error {
	return b.inner.Put(ctx, key, data, ct)
}
func (b *missingETagCondBackend) Get(ctx context.Context, key string) ([]byte, error) {
	return b.inner.Get(ctx, key)
}
func (b *missingETagCondBackend) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	return b.inner.GetRange(ctx, key, off, n)
}
func (b *missingETagCondBackend) Stat(ctx context.Context, key string) (ObjectMeta, error) {
	return b.inner.Stat(ctx, key)
}
func (b *missingETagCondBackend) PutIfAbsent(ctx context.Context, key string, data []byte, ct string) (string, error) {
	etag, err := b.inner.PutIfAbsent(ctx, key, data, ct)
	if err != nil {
		return "", err
	}
	b.putSeq++
	if b.missingKeyMatch != nil && b.missingKeyMatch(key) {
		return "", ErrConditionalPutMissingETag
	}
	return etag, nil
}
func (b *missingETagCondBackend) PutIfMatch(ctx context.Context, key string, data []byte, ct, expectedETag string) (string, error) {
	return b.inner.PutIfMatch(ctx, key, data, ct, expectedETag)
}

func TestVerifyExisting_RoutedStreamTriedBeforeStaleStat(t *testing.T) {
	// PRRT_kwDOWSOVKs7J3PSl: RoutedStreamGetWithETagBackend runs before Stat so
	// stale HEAD metadata never aborts verification.
	ctx := context.Background()
	data := []byte("routed-stream-before-stale-stat")
	sha := sha256HexBytes(data)
	b := &staleStatRoutedStreamBackend{
		inner: NewMemoryBackend(),
		data:  data,
		etag:  `"strong-stream"`,
	}
	got, err := verifyExistingObjectSHA256Mode(ctx, b, "k", int64(len(data)), sha, ObjectMeta{}, false, true)
	if err != nil || got != `"strong-stream"` || b.statCalls != 0 {
		t.Fatalf("got=(%q, %v) statCalls=%d, want (\"strong-stream\", nil, 0)", got, err, b.statCalls)
	}
}

func TestPublishSnapshot_OrdinaryRecoversFromConditionalPutMissingETag(t *testing.T) {
	// PRRT_kwDOWSOVKs7J3PSq: ordinary StageIncrementalSnapshot (Inventory == nil)
	// recovers when a segment PutIfAbsent commits without returning an ETag.
	ctx := context.Background()
	localDir := t.TempDir()
	vlogDir := filepath.Join(localDir, "value_vlog")
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(localDir, "index.db"), []byte("idx-ordinary-missing-etag"), 0o644); err != nil {
		t.Fatalf("WriteFile index.db: %v", err)
	}
	segData := []byte("seg-ordinary-missing-etag")
	if err := os.WriteFile(filepath.Join(vlogDir, "value-l255-000001.log"), segData, 0o644); err != nil {
		t.Fatalf("WriteFile seg: %v", err)
	}
	b := &missingETagCondBackend{
		inner: NewMemoryBackend(),
		missingKeyMatch: func(key string) bool {
			return strings.Contains(key, "value-l255-000001.log")
		},
	}
	m, err := StageIncrementalSnapshot(ctx, nil, localDir, b, "pfx", nil, PublishOptions{
		SnapshotID:  "snap-ord-missing-etag",
		Concurrency: 1,
	})
	if err != nil {
		t.Fatalf("StageIncrementalSnapshot: %v", err)
	}
	if len(m.RemoteSegments) != 1 || m.RemoteSegments[0].Bytes != int64(len(segData)) {
		t.Fatalf("RemoteSegments=%+v, want 1 segment of %d bytes", m.RemoteSegments, len(segData))
	}
}

func TestPublishManifestConditional_VersionedMissingETagRecovers(t *testing.T) {
	// Cross-file manifest.go:2606-2620 & 2760-2771: immutable versioned manifest
	// PUT returning ErrConditionalPutMissingETag recovers by verifying stored
	// bytes while pointer/lease ETag checks stay strict.
	ctx := context.Background()
	b := &missingETagCondBackend{
		inner: NewMemoryBackend(),
		missingKeyMatch: func(key string) bool {
			return strings.Contains(key, "/snapshots/")
		},
	}
	m1 := &SnapshotManifest{
		SchemaVersion: SnapshotManifestSchemaVersion,
		SnapshotID:    "snap-ver-missing-1",
		MetaFile:      "snapshots/snap-ver-missing-1/meta.tar.zst",
		MetaSHA256:    sha256HexBytes([]byte("meta-1")),
		MetaBytes:     int64(len("meta-1")),
	}
	etag1, err := PublishManifestConditional(ctx, b, "pfx", m1, "")
	if err != nil || !isStrongETag(etag1) {
		t.Fatalf("initial PublishManifestConditional got=(%q, %v), want strong ETag", etag1, err)
	}
	m2 := &SnapshotManifest{
		SchemaVersion: SnapshotManifestSchemaVersion,
		SnapshotID:    "snap-ver-missing-2",
		MetaFile:      "snapshots/snap-ver-missing-2/meta.tar.zst",
		MetaSHA256:    sha256HexBytes([]byte("meta-2")),
		MetaBytes:     int64(len("meta-2")),
	}
	etag2, err := PublishManifestConditional(ctx, b, "pfx", m2, etag1)
	if err != nil || !isStrongETag(etag2) {
		t.Fatalf("fenced PublishManifestConditional got=(%q, %v), want strong ETag", etag2, err)
	}
}

type missingETagVRBackend struct {
	inner           *MemoryBackend
	returnWeakETag  bool
	returnEmptyETag bool
	missingPutMatch func(op, key string) bool
	putIfMatchCount int
}

func (b *missingETagVRBackend) Put(ctx context.Context, key string, data []byte, ct string) error {
	return b.inner.Put(ctx, key, data, ct)
}
func (b *missingETagVRBackend) Get(ctx context.Context, key string) ([]byte, error) {
	return b.inner.Get(ctx, key)
}
func (b *missingETagVRBackend) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	return b.inner.GetRange(ctx, key, off, n)
}
func (b *missingETagVRBackend) Stat(ctx context.Context, key string) (ObjectMeta, error) {
	meta, err := b.inner.Stat(ctx, key)
	if err == nil {
		if b.returnEmptyETag {
			meta.ETag = ""
		} else if b.returnWeakETag {
			meta.ETag = `W/"weak-etag"`
		}
	}
	return meta, err
}
func (b *missingETagVRBackend) List(ctx context.Context, prefix, cursor string, limit int) (ListPage, error) {
	return b.inner.List(ctx, prefix, cursor, limit)
}
func (b *missingETagVRBackend) Delete(ctx context.Context, key string) error {
	return b.inner.Delete(ctx, key)
}
func (b *missingETagVRBackend) PutIfAbsent(ctx context.Context, key string, data []byte, ct string) (string, error) {
	etag, err := b.inner.PutIfAbsent(ctx, key, data, ct)
	if err != nil {
		return "", err
	}
	if b.missingPutMatch != nil && b.missingPutMatch("PutIfAbsent", key) {
		return "", ErrConditionalPutMissingETag
	}
	return etag, nil
}
func (b *missingETagVRBackend) PutIfMatch(ctx context.Context, key string, data []byte, ct, expectedETag string) (string, error) {
	etag, err := b.inner.PutIfMatch(ctx, key, data, ct, expectedETag)
	if err != nil {
		return "", err
	}
	b.putIfMatchCount++
	if b.missingPutMatch != nil && b.missingPutMatch("PutIfMatch", key) {
		return "", ErrConditionalPutMissingETag
	}
	return etag, nil
}
func (b *missingETagVRBackend) SelfVerifiesRange() bool { return true }
func (b *missingETagVRBackend) GetRangeVerified(ctx context.Context, key string, off, n, expectedSize int64, expectedETag string) (RangeResponse, error) {
	rr, err := b.inner.GetRangeVerified(ctx, key, off, n, expectedSize, expectedETag)
	if err == nil {
		if b.returnEmptyETag {
			rr.ETag = ""
		} else if b.returnWeakETag {
			rr.ETag = `W/"weak-etag"`
		}
	}
	return rr, err
}
func (b *missingETagVRBackend) GetWithETag(ctx context.Context, key string) ([]byte, string, error) {
	return b.GetWithETagRouted(ctx, key)
}
func (b *missingETagVRBackend) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	data, etag, err := b.inner.GetWithETag(ctx, key)
	if err == nil {
		if b.returnEmptyETag {
			etag = ""
		} else if b.returnWeakETag {
			etag = `W/"weak-etag"`
		}
	}
	return data, etag, err
}

func TestPublishSnapshot_OrdinaryMissingETagVRRequiresStrongETag(t *testing.T) {
	// PRRT_kwDOWSOVKs7J35i6: ordinary staging on a VerifiedRangeBackend after
	// ErrConditionalPutMissingETag rejects empty/weak recovery ETags and
	// accepts a strong recovery ETag.
	ctx := context.Background()
	localDir := t.TempDir()
	vlogDir := filepath.Join(localDir, "value_vlog")
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(localDir, "index.db"), []byte("idx-vr-missing"), 0o644); err != nil {
		t.Fatalf("WriteFile index.db: %v", err)
	}
	if err := os.WriteFile(filepath.Join(vlogDir, "value-l255-000001.log"), []byte("seg-vr-missing"), 0o644); err != nil {
		t.Fatalf("WriteFile seg: %v", err)
	}
	missingSeg := func(op, key string) bool {
		return op == "PutIfAbsent" && strings.Contains(key, "value-l255-000001.log")
	}
	for _, tc := range []struct {
		name      string
		weak      bool
		empty     bool
		wantError bool
	}{
		{name: "empty_fails", empty: true, wantError: true},
		{name: "weak_fails", weak: true, wantError: true},
		{name: "strong_succeeds", wantError: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := &missingETagVRBackend{
				inner:           NewMemoryBackend(),
				returnWeakETag:  tc.weak,
				returnEmptyETag: tc.empty,
				missingPutMatch: missingSeg,
			}
			m, err := StageIncrementalSnapshot(ctx, nil, localDir, b, "pfx", nil, PublishOptions{
				SnapshotID:  "snap-vr-missing-" + tc.name,
				Concurrency: 1,
			})
			if tc.wantError {
				if err == nil || !errors.Is(err, ErrPreconditionFailed) {
					t.Fatalf("err=%v, want ErrPreconditionFailed", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("StageIncrementalSnapshot: %v", err)
			}
			if len(m.RemoteSegments) != 1 || !isStrongETag(m.RemoteSegments[0].ETag) {
				t.Fatalf("RemoteSegments=%+v, want 1 segment with strong ETag", m.RemoteSegments)
			}
		})
	}
}

func TestPublishManifestConditional_PointerAndLeaseMissingETagRecovers(t *testing.T) {
	// Cross-file manifest.go:2629/2695/2741/2776: recover strong ETag on
	// initial pointer PutIfAbsent, fenced lease acquire PutIfMatch, and final
	// pointer PutIfMatch without triggering deferred lease rollback.
	ctx := context.Background()
	b := &missingETagVRBackend{
		inner: NewMemoryBackend(),
		missingPutMatch: func(op, key string) bool {
			return strings.HasSuffix(key, "/"+DefaultManifestFileName)
		},
	}
	m1 := &SnapshotManifest{
		SchemaVersion: SnapshotManifestSchemaVersion,
		SnapshotID:    "snap-ptr-missing-1",
		MetaFile:      "snapshots/snap-ptr-missing-1/meta.tar.zst",
		MetaSHA256:    sha256HexBytes([]byte("meta-ptr-1")),
		MetaBytes:     int64(len("meta-ptr-1")),
	}
	etag1, err := PublishManifestConditional(ctx, b, "pfx", m1, "")
	if err != nil || !isStrongETag(etag1) {
		t.Fatalf("initial PublishManifestConditional got=(%q, %v), want strong ETag", etag1, err)
	}
	m2 := &SnapshotManifest{
		SchemaVersion: SnapshotManifestSchemaVersion,
		SnapshotID:    "snap-ptr-missing-2",
		MetaFile:      "snapshots/snap-ptr-missing-2/meta.tar.zst",
		MetaSHA256:    sha256HexBytes([]byte("meta-ptr-2")),
		MetaBytes:     int64(len("meta-ptr-2")),
	}
	etag2, err := PublishManifestConditional(ctx, b, "pfx", m2, etag1)
	if err != nil || !isStrongETag(etag2) {
		t.Fatalf("fenced PublishManifestConditional got=(%q, %v), want strong ETag", etag2, err)
	}
	// Exactly 2 PutIfMatch calls: lease acquire + final commit (NO rollback!).
	if b.putIfMatchCount != 2 {
		t.Fatalf("putIfMatchCount=%d, want 2 (lease acquire + final commit, no rollback)", b.putIfMatchCount)
	}
}

func TestGarbageCollectRemote_LeaseAcquireAndReleaseMissingETagRecovers(t *testing.T) {
	// Cross-file gc.go:627-644: GC lease acquire recovers strong ETag via
	// recoverCommittedPointerETag and release treats ErrConditionalPutMissingETag
	// as committed success.
	ctx := context.Background()
	b := &missingETagVRBackend{
		inner: NewMemoryBackend(),
		missingPutMatch: func(op, key string) bool {
			return op == "PutIfMatch" && strings.HasSuffix(key, "/"+DefaultManifestFileName)
		},
	}
	m := &SnapshotManifest{
		SchemaVersion: SnapshotManifestSchemaVersion,
		SnapshotID:    "snap-gc-missing-1",
		MetaFile:      "snapshots/snap-gc-missing-1/meta.tar.zst",
		MetaSHA256:    sha256HexBytes([]byte("meta-gc-1")),
		MetaBytes:     int64(len("meta-gc-1")),
	}
	if _, err := PublishManifestConditional(ctx, b, "pfx", m, ""); err != nil {
		t.Fatalf("PublishManifestConditional: %v", err)
	}
	if _, err := GarbageCollectRemote(ctx, b, "pfx", GCOptions{KeepRecentSnapshots: 1}); err != nil {
		t.Fatalf("GarbageCollectRemote: %v", err)
	}
	if b.putIfMatchCount != 2 {
		t.Fatalf("putIfMatchCount=%d, want 2 (acquire + release)", b.putIfMatchCount)
	}
}

func TestFSBackend_ObjectETagFromFileCtx_RejectsSizeChanges(t *testing.T) {
	root := t.TempDir()
	b, err := NewFSBackend(root)
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	path := filepath.Join(root, "obj.bin")
	orig := bytes.Repeat([]byte("A"), 1024)
	if err := os.WriteFile(path, orig, 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	// Truncation after initial Stat must fail with ErrRemoteSnapshotStale.
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		t.Fatalf("Stat: %v", err)
	}
	if err := os.Truncate(path, 512); err != nil {
		_ = f.Close()
		t.Fatalf("Truncate: %v", err)
	}
	if _, err := b.objectETagFromFileCtx(context.Background(), "obj.bin", f, info); !errors.Is(err, ErrRemoteSnapshotStale) {
		_ = f.Close()
		t.Fatalf("truncated objectETagFromFileCtx err=%v, want ErrRemoteSnapshotStale", err)
	}
	_ = f.Close()

	// Growth right after hashing (before post-hash Stat) must fail too.
	if err := os.WriteFile(path, orig, 0o644); err != nil {
		t.Fatalf("WriteFile(grow): %v", err)
	}
	prevHook := testFSAfterETagHashHook
	testFSAfterETagHashHook = func() {
		fGrow, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
		if err == nil {
			_, _ = fGrow.Write([]byte("extra"))
			_ = fGrow.Close()
		}
	}
	t.Cleanup(func() { testFSAfterETagHashHook = prevHook })
	if _, err := b.Stat(context.Background(), "obj.bin"); !errors.Is(err, ErrRemoteSnapshotStale) {
		t.Fatalf("growth Stat err=%v, want ErrRemoteSnapshotStale", err)
	}
}

func TestFSBackend_GetRangeVerified_RejectsGrowth(t *testing.T) {
	// PRRT_kwDOWSOVKs7Jyt-q: growth after initial Stat must be rejected with
	// ErrRemoteSnapshotStale both with identity enabled and with identity
	// disabled (pass 1 and pass 2).
	for _, disableID := range []bool{false, true} {
		name := "identity_enabled"
		if disableID {
			name = "identity_disabled"
		}
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			path := filepath.Join(root, "grow.bin")
			data := bytes.Repeat([]byte("G"), 4096)
			if err := os.WriteFile(path, data, 0o644); err != nil {
				t.Fatalf("WriteFile: %v", err)
			}
			b, err := NewFSBackend(root)
			if err != nil {
				t.Fatalf("NewFSBackend: %v", err)
			}
			prevDisable := testDisableFSFileIdentity
			testDisableFSFileIdentity = disableID
			t.Cleanup(func() { testDisableFSFileIdentity = prevDisable })
			prevHook := testFSAfterRangeHashHook
			testFSAfterRangeHashHook = func(pass int) {
				if pass == 1 {
					if fGrow, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0); err == nil {
						_, _ = fGrow.Write([]byte("TAIL"))
						_ = fGrow.Close()
					}
				}
			}
			t.Cleanup(func() { testFSAfterRangeHashHook = prevHook })
			wantETag := formatSHA256ETag(sha256.Sum256(data))
			if _, err := b.GetRangeVerified(context.Background(), "grow.bin", 0, int64(len(data)), int64(len(data)), wantETag); !errors.Is(err, ErrRemoteSnapshotStale) {
				t.Fatalf("GetRangeVerified(growth) err=%v, want ErrRemoteSnapshotStale", err)
			}
		})
	}
	t.Run("identity_disabled_pass2", func(t *testing.T) {
		root := t.TempDir()
		path := filepath.Join(root, "grow2.bin")
		data := bytes.Repeat([]byte("H"), (1<<20)+4096)
		if err := os.WriteFile(path, data, 0o644); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		b, err := NewFSBackend(root)
		if err != nil {
			t.Fatalf("NewFSBackend: %v", err)
		}
		prevSpoolErr := testFSGetRangeSpoolErr
		testFSGetRangeSpoolErr = errors.New("injected spool failure")
		t.Cleanup(func() { testFSGetRangeSpoolErr = prevSpoolErr })
		prevDisable := testDisableFSFileIdentity
		testDisableFSFileIdentity = true
		t.Cleanup(func() { testDisableFSFileIdentity = prevDisable })
		var pass2GrowthFired bool
		prevHook := testFSAfterRangeHashHook
		testFSAfterRangeHashHook = func(pass int) {
			if pass == 2 {
				pass2GrowthFired = true
				if fGrow, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0); err == nil {
					_, _ = fGrow.Write([]byte("TAIL"))
					_ = fGrow.Close()
				}
			}
		}
		t.Cleanup(func() { testFSAfterRangeHashHook = prevHook })
		wantETag := formatSHA256ETag(sha256.Sum256(data))
		if _, err := b.GetRangeVerified(context.Background(), "grow2.bin", 0, int64(len(data)), int64(len(data)), wantETag); !errors.Is(err, ErrRemoteSnapshotStale) {
			t.Fatalf("GetRangeVerified(pass2 growth) err=%v, want ErrRemoteSnapshotStale", err)
		}
		if !pass2GrowthFired {
			t.Fatalf("expected pass-2 growth hook to fire")
		}
	})
}

func TestFSBackend_SameSizeIdentityChangeRejected(t *testing.T) {
	// PRRT_kwDOWSOVKs7JzoHH / PRRT_kwDOWSOVKs7JzoHM: same-size overwrite with
	// restored mtime during hashing (changing ctime / ChangeTime) must be
	// rejected with ErrRemoteSnapshotStale in both objectETagFromFileCtx and
	// unpinned GetRangeVerified via CachedRangeReaderAt, without caching or
	// latching an ETag.
	if !fsKeepTempOpenAcrossRename {
		t.Skip("requires Unix ctime identity")
	}
	orig := bytes.Repeat([]byte("A"), 4096)
	mutated := bytes.Repeat([]byte("B"), 4096)
	origSHA := sha256HexBytes(orig)
	overwriteSameSize := func(path string) {
		info, err := os.Stat(path)
		if err != nil {
			return
		}
		time.Sleep(15 * time.Millisecond)
		if f, err := os.OpenFile(path, os.O_WRONLY, 0); err == nil {
			_, _ = f.WriteAt(mutated, 0)
			_ = f.Close()
		}
		_ = os.Chtimes(path, info.ModTime(), info.ModTime())
	}

	t.Run("objectETagFromFileCtx", func(t *testing.T) {
		root := t.TempDir()
		path := filepath.Join(root, "same.bin")
		if err := os.WriteFile(path, orig, 0o644); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		b, err := NewFSBackend(root)
		if err != nil {
			t.Fatalf("NewFSBackend: %v", err)
		}
		prevHook := testFSAfterETagHashHook
		testFSAfterETagHashHook = func() { overwriteSameSize(path) }
		t.Cleanup(func() { testFSAfterETagHashHook = prevHook })
		if _, err := b.Stat(context.Background(), "same.bin"); !errors.Is(err, ErrRemoteSnapshotStale) {
			t.Fatalf("Stat err=%v, want ErrRemoteSnapshotStale", err)
		}
		b.mu.Lock()
		_, cached := b.etagCache["same.bin"]
		b.mu.Unlock()
		if cached {
			t.Fatalf("stale identity change must not populate etagCache")
		}
	})

	t.Run("unpinned_CachedRangeReaderAt", func(t *testing.T) {
		root := t.TempDir()
		path := filepath.Join(root, "same-range.bin")
		if err := os.WriteFile(path, orig, 0o644); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		b, err := NewFSBackend(root)
		if err != nil {
			t.Fatalf("NewFSBackend: %v", err)
		}
		reader, err := NewCachedRangeReaderAt(b, "same-range.bin", origSHA, int64(len(orig)), RangeReaderOptions{
			DisableDataCache: true,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt: %v", err)
		}
		defer func() { _ = reader.Close() }()
		prevHook := testFSAfterRangeHashHook
		testFSAfterRangeHashHook = func(pass int) {
			if pass == 1 {
				overwriteSameSize(path)
			}
		}
		t.Cleanup(func() { testFSAfterRangeHashHook = prevHook })
		buf := make([]byte, 128)
		if _, err := reader.ReadAt(buf, 0); !errors.Is(err, ErrRemoteSnapshotStale) {
			t.Fatalf("ReadAt err=%v, want ErrRemoteSnapshotStale", err)
		}
		b.mu.Lock()
		_, cached := b.etagCache["same-range.bin"]
		b.mu.Unlock()
		if cached {
			t.Fatalf("stale identity change must not populate etagCache")
		}
	})

	t.Run("VerifyObjectSHA256_same_size_and_growth", func(t *testing.T) {
		root := t.TempDir()
		path := filepath.Join(root, "verify.bin")
		if err := os.WriteFile(path, orig, 0o644); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		b, err := NewFSBackend(root)
		if err != nil {
			t.Fatalf("NewFSBackend: %v", err)
		}
		prevHook := testFSAfterVerifyHashHook
		testFSAfterVerifyHashHook = func() { overwriteSameSize(path) }
		t.Cleanup(func() { testFSAfterVerifyHashHook = prevHook })
		if _, _, err := b.VerifyObjectSHA256(context.Background(), "verify.bin", int64(len(orig)), origSHA); !errors.Is(err, ErrPreconditionFailed) {
			t.Fatalf("VerifyObjectSHA256(same-size overwrite) err=%v, want ErrPreconditionFailed", err)
		}
		b.mu.Lock()
		_, cached := b.etagCache["verify.bin"]
		b.mu.Unlock()
		if cached {
			t.Fatalf("stale identity change must not populate etagCache")
		}

		if err := os.WriteFile(path, orig, 0o644); err != nil {
			t.Fatalf("WriteFile(grow): %v", err)
		}
		testFSAfterVerifyHashHook = func() {
			if fGrow, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0); err == nil {
				_, _ = fGrow.Write([]byte("TAIL"))
				_ = fGrow.Close()
			}
		}
		if _, _, err := b.VerifyObjectSHA256(context.Background(), "verify.bin", int64(len(orig)), origSHA); !errors.Is(err, ErrPreconditionFailed) {
			t.Fatalf("VerifyObjectSHA256(growth) err=%v, want ErrPreconditionFailed", err)
		}
	})
}

type gcGetWithETagOnlyMissingETagBackend struct {
	inner           *MemoryBackend
	putIfMatchCount int
}

func (b *gcGetWithETagOnlyMissingETagBackend) Put(ctx context.Context, key string, data []byte, ct string) error {
	return b.inner.Put(ctx, key, data, ct)
}
func (b *gcGetWithETagOnlyMissingETagBackend) Get(ctx context.Context, key string) ([]byte, error) {
	return b.inner.Get(ctx, key)
}
func (b *gcGetWithETagOnlyMissingETagBackend) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	return b.inner.GetRange(ctx, key, off, n)
}
func (b *gcGetWithETagOnlyMissingETagBackend) Stat(ctx context.Context, key string) (ObjectMeta, error) {
	return b.inner.Stat(ctx, key)
}
func (b *gcGetWithETagOnlyMissingETagBackend) List(ctx context.Context, prefix, cursor string, limit int) (ListPage, error) {
	return b.inner.List(ctx, prefix, cursor, limit)
}
func (b *gcGetWithETagOnlyMissingETagBackend) Delete(ctx context.Context, key string) error {
	return b.inner.Delete(ctx, key)
}
func (b *gcGetWithETagOnlyMissingETagBackend) GetWithETag(ctx context.Context, key string) ([]byte, string, error) {
	return b.inner.GetWithETag(ctx, key)
}
func (b *gcGetWithETagOnlyMissingETagBackend) PutIfAbsent(ctx context.Context, key string, data []byte, ct string) (string, error) {
	etag, err := b.inner.PutIfAbsent(ctx, key, data, ct)
	if err != nil {
		return "", err
	}
	if strings.HasSuffix(key, "/"+DefaultManifestFileName) {
		return "", ErrConditionalPutMissingETag
	}
	return etag, nil
}
func (b *gcGetWithETagOnlyMissingETagBackend) PutIfMatch(ctx context.Context, key string, data []byte, ct, expectedETag string) (string, error) {
	if _, err := b.inner.PutIfMatch(ctx, key, data, ct, expectedETag); err != nil {
		return "", err
	}
	b.putIfMatchCount++
	return "", ErrConditionalPutMissingETag
}

func TestGarbageCollectRemote_CustomGetWithETagNoRoutedMissingETagRecovers(t *testing.T) {
	// Cross-file gc.go:627-632 & manifest.go:2585-2800: custom backend
	// implementing GetWithETagBackend (no routed read interface) recovers
	// initial pointer PutIfAbsent, fenced publish lease acquire + final
	// pointer PutIfMatch, and GC lease acquire/release on
	// ErrConditionalPutMissingETag.
	ctx := context.Background()
	b := &gcGetWithETagOnlyMissingETagBackend{inner: NewMemoryBackend()}
	m1 := &SnapshotManifest{
		SchemaVersion: SnapshotManifestSchemaVersion,
		SnapshotID:    "snap-gc-gwe-only-1",
		MetaFile:      "snapshots/snap-gc-gwe-only-1/meta.tar.zst",
		MetaSHA256:    sha256HexBytes([]byte("meta-gc-gwe-only-1")),
		MetaBytes:     int64(len("meta-gc-gwe-only-1")),
	}
	etag1, err := PublishManifestConditional(ctx, b, "pfx", m1, "")
	if err != nil || !isStrongETag(etag1) {
		t.Fatalf("initial PublishManifestConditional got=(%q, %v), want strong ETag", etag1, err)
	}
	m2 := &SnapshotManifest{
		SchemaVersion: SnapshotManifestSchemaVersion,
		SnapshotID:    "snap-gc-gwe-only-2",
		MetaFile:      "snapshots/snap-gc-gwe-only-2/meta.tar.zst",
		MetaSHA256:    sha256HexBytes([]byte("meta-gc-gwe-only-2")),
		MetaBytes:     int64(len("meta-gc-gwe-only-2")),
	}
	etag2, err := PublishManifestConditional(ctx, b, "pfx", m2, etag1)
	if err != nil || !isStrongETag(etag2) {
		t.Fatalf("fenced PublishManifestConditional got=(%q, %v), want strong ETag", etag2, err)
	}
	if _, err := GarbageCollectRemote(ctx, b, "pfx", GCOptions{KeepRecentSnapshots: 1}); err != nil {
		t.Fatalf("GarbageCollectRemote: %v", err)
	}
	// 2 from fenced publish (lease acquire + final commit, no rollback) + 2 from GC (acquire + release).
	if b.putIfMatchCount != 4 {
		t.Fatalf("putIfMatchCount=%d, want 4", b.putIfMatchCount)
	}
}

type cancelOnLeaseRecoverBackend struct {
	*gcGetWithETagOnlyMissingETagBackend
	cancel        context.CancelFunc
	canceledOnce  bool
	onLeaseCommit func()
}

func (b *cancelOnLeaseRecoverBackend) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return b.GetWithETag(ctx, key)
}

func (b *cancelOnLeaseRecoverBackend) PutIfMatch(ctx context.Context, key string, data []byte, ct, expectedETag string) (string, error) {
	if _, err := b.inner.PutIfMatch(ctx, key, data, ct, expectedETag); err != nil {
		return "", err
	}
	b.putIfMatchCount++
	if !b.canceledOnce {
		b.canceledOnce = true
		if b.onLeaseCommit != nil {
			b.onLeaseCommit()
		}
		if b.cancel != nil {
			b.cancel()
		}
		return "", ErrConditionalPutMissingETag
	}
	return `"released-after-cancel"`, nil
}

type versionedConflictBackend struct {
	*MemoryBackend
	conflictBudget int
	versionedPuts  int
}

func (b *versionedConflictBackend) PutIfAbsent(ctx context.Context, key string, data []byte, ct string) (string, error) {
	if strings.Contains(key, "/snapshots/") {
		b.versionedPuts++
		if b.conflictBudget > 0 {
			b.conflictBudget--
			return "", ErrConditionalRequestConflict
		}
	}
	return b.MemoryBackend.PutIfAbsent(ctx, key, data, ct)
}

func TestReview6541938893_EdgeCases(t *testing.T) {
	// 1. PRRT_kwDOWSOVKs7J7Qhj: recoverCommittedPointerETagWithGetter accepts b==nil with fallbackGetter.
	t.Run("nil_backend_uses_fallback_getter", func(t *testing.T) {
		ctx := context.Background()
		mem := NewMemoryBackend()
		want := []byte("fallback-getter-payload")
		wantETag, err := mem.PutIfAbsent(ctx, "ptr.json", want, "application/json")
		if err != nil {
			t.Fatalf("PutIfAbsent: %v", err)
		}
		got, err := recoverCommittedPointerETagWithGetter(ctx, nil, mem, "ptr.json", want)
		if err != nil || got != wantETag {
			t.Fatalf("got=(%q, %v), want (%q, nil)", got, err, wantETag)
		}
	})

	// 2. Cross-file conditional.go: weak response ETag on HTTP conditional PUT returns ErrConditionalPutMissingETag (no replay).
	t.Run("http_weak_etag_returns_missing_etag", func(t *testing.T) {
		ctx := context.Background()
		var puts int
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPut {
				puts++
				w.Header().Set("ETag", `W/"weak-put"`)
				w.WriteHeader(http.StatusCreated)
				return
			}
			w.WriteHeader(http.StatusMethodNotAllowed)
		}))
		defer srv.Close()
		hb := NewHTTPBackend(srv.URL, srv.Client(), nil)
		if _, err := hb.PutIfAbsent(ctx, "a", []byte("x"), "application/octet-stream"); !errors.Is(err, ErrConditionalPutMissingETag) {
			t.Fatalf("PutIfAbsent weak ETag err=%v, want ErrConditionalPutMissingETag", err)
		}
		if _, err := hb.PutReaderIfAbsent(ctx, "b", strings.NewReader("y"), 1, "application/octet-stream"); !errors.Is(err, ErrConditionalPutMissingETag) {
			t.Fatalf("PutReaderIfAbsent weak ETag err=%v, want ErrConditionalPutMissingETag", err)
		}
		if _, err := hb.PutIfMatch(ctx, "c", []byte("z"), "application/octet-stream", `"prev"`); !errors.Is(err, ErrConditionalPutMissingETag) {
			t.Fatalf("PutIfMatch weak ETag err=%v, want ErrConditionalPutMissingETag", err)
		}
		if puts != 3 {
			t.Fatalf("puts=%d, want 3 (no replay)", puts)
		}
	})

	// 3. PRRT_kwDOWSOVKs7J7Qhe: range-backed ordinary dedup hit with weak Stat ETag recovers strong ETag.
	t.Run("vr_dedup_weak_stat_recovers_strong_etag", func(t *testing.T) {
		ctx := context.Background()
		localDir := t.TempDir()
		vlogDir := filepath.Join(localDir, "value_vlog")
		if err := os.MkdirAll(vlogDir, 0o755); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		if err := os.WriteFile(filepath.Join(localDir, "index.db"), []byte("idx-dedup-weak"), 0o644); err != nil {
			t.Fatalf("WriteFile index.db: %v", err)
		}
		segData := []byte("seg-dedup-weak-stat-payload")
		if err := os.WriteFile(filepath.Join(vlogDir, "value-l255-000001.log"), segData, 0o644); err != nil {
			t.Fatalf("WriteFile seg: %v", err)
		}
		segSHA := sha256HexBytes(segData)
		segKey := "pfx/objects/" + segSHA[:2] + "/" + segSHA + "/value-l255-000001.log"
		mem := NewMemoryBackend()
		strongETag, err := mem.PutIfAbsent(ctx, segKey, segData, "application/octet-stream")
		if err != nil {
			t.Fatalf("seed seg: %v", err)
		}
		b := &missingETagVRBackend{inner: mem}
		// Override Stat to return weak ETag while GetRangeVerified returns strong ETag.
		weakStat := &weakStatVRBackend{missingETagVRBackend: b}
		m, err := StageIncrementalSnapshot(ctx, nil, localDir, weakStat, "pfx", nil, PublishOptions{
			SnapshotID:  "snap-dedup-weak-stat",
			Concurrency: 1,
		})
		if err != nil {
			t.Fatalf("StageIncrementalSnapshot: %v", err)
		}
		if len(m.RemoteSegments) != 1 || m.RemoteSegments[0].ETag != strongETag {
			t.Fatalf("RemoteSegments=%+v, want strong ETag %q", m.RemoteSegments, strongETag)
		}
	})

	// 4. Cross-file gc.go + manifest.go: canceled lease ETag recovery triggers detached cleanup.
	t.Run("canceled_lease_recovery_cleans_up_publish_and_gc", func(t *testing.T) {
		seed := &SnapshotManifest{
			SchemaVersion: SnapshotManifestSchemaVersion,
			SnapshotID:    "snap-cancel-seed",
			MetaFile:      "snapshots/snap-cancel-seed/meta.tar.zst",
			MetaSHA256:    sha256HexBytes([]byte("seed")),
			MetaBytes:     int64(len("seed")),
		}
		for _, mode := range []string{"publish", "gc"} {
			t.Run(mode, func(t *testing.T) {
				bg := context.Background()
				base := &gcGetWithETagOnlyMissingETagBackend{inner: NewMemoryBackend()}
				etag, err := PublishManifestConditional(bg, base, "pfx", seed, "")
				if err != nil {
					t.Fatalf("seed PublishManifestConditional: %v", err)
				}
				ctx, cancel := context.WithCancel(bg)
				defer cancel()
				cb := &cancelOnLeaseRecoverBackend{gcGetWithETagOnlyMissingETagBackend: base, cancel: cancel}
				if mode == "publish" {
					m2 := &SnapshotManifest{
						SchemaVersion: SnapshotManifestSchemaVersion,
						SnapshotID:    "snap-cancel-2",
						MetaFile:      "snapshots/snap-cancel-2/meta.tar.zst",
						MetaSHA256:    sha256HexBytes([]byte("m2")),
						MetaBytes:     int64(len("m2")),
					}
					if _, err := PublishManifestConditional(ctx, cb, "pfx", m2, etag); err == nil {
						t.Fatalf("expected cancellation error")
					}
				} else {
					if _, err := GarbageCollectRemote(ctx, cb, "pfx", GCOptions{KeepRecentSnapshots: 1}); err == nil {
						t.Fatalf("expected cancellation error")
					}
				}
				raw, err := base.inner.Get(bg, "pfx/"+DefaultManifestFileName)
				if err != nil {
					t.Fatalf("Get pointer: %v", err)
				}
				var got SnapshotManifest
				if err := json.Unmarshal(raw, &got); err != nil {
					t.Fatalf("Unmarshal pointer: %v", err)
				}
				if got.GCLeaseID != "" {
					t.Fatalf("expected detached cleanup to release lease, got GCLeaseID=%q", got.GCLeaseID)
				}
				if cb.putIfMatchCount != 2 {
					t.Fatalf("putIfMatchCount=%d, want 2 (acquire + detached cleanup)", cb.putIfMatchCount)
				}
			})
		}
	})

	// 5. Cross-file manifest.go: transient 409 retries on versioned manifest PUT; exhausted preserves ErrConditionalRequestConflict.
	t.Run("versioned_manifest_transient_409_retry_and_exhaust", func(t *testing.T) {
		ctx := context.Background()
		b := &versionedConflictBackend{MemoryBackend: NewMemoryBackend(), conflictBudget: 1}
		m1 := &SnapshotManifest{
			SchemaVersion: SnapshotManifestSchemaVersion,
			SnapshotID:    "snap-409-1",
			MetaFile:      "snapshots/snap-409-1/meta.tar.zst",
			MetaSHA256:    sha256HexBytes([]byte("409-1")),
			MetaBytes:     int64(len("409-1")),
		}
		etag1, err := PublishManifestConditional(ctx, b, "pfx", m1, "")
		if err != nil {
			t.Fatalf("initial transient 409 should retry and succeed: %v", err)
		}
		if b.versionedPuts != 2 {
			t.Fatalf("versionedPuts=%d, want 2", b.versionedPuts)
		}
		b.conflictBudget = maxConditionalConflictRetries + 5
		m2 := &SnapshotManifest{
			SchemaVersion: SnapshotManifestSchemaVersion,
			SnapshotID:    "snap-409-2",
			MetaFile:      "snapshots/snap-409-2/meta.tar.zst",
			MetaSHA256:    sha256HexBytes([]byte("409-2")),
			MetaBytes:     int64(len("409-2")),
		}
		if _, err := PublishManifestConditional(ctx, b, "pfx", m2, etag1); !errors.Is(err, ErrConditionalRequestConflict) {
			t.Fatalf("exhausted 409 err=%v, want ErrConditionalRequestConflict", err)
		}
	})
}

type weakStatVRBackend struct {
	*missingETagVRBackend
}

func (b *weakStatVRBackend) Stat(ctx context.Context, key string) (ObjectMeta, error) {
	meta, err := b.inner.Stat(ctx, key)
	if err == nil {
		meta.ETag = `W/"weak-stat"`
	}
	return meta, err
}

type routedUnsupSVRangeBackend struct {
	*MemoryBackend
	svCalls int
}

func (b *routedUnsupSVRangeBackend) GetRangeVerifiedRouted(context.Context, string, int64, int64, int64, string) (RangeResponse, error) {
	return RangeResponse{}, errors.ErrUnsupported
}
func (b *routedUnsupSVRangeBackend) SelfVerifiesRange() bool { return true }
func (b *routedUnsupSVRangeBackend) GetRangeVerified(ctx context.Context, key string, off, n, expectedSize int64, expectedETag string) (RangeResponse, error) {
	b.svCalls++
	return b.MemoryBackend.GetRangeVerified(ctx, key, off, n, expectedSize, expectedETag)
}

func TestReview6543182144_EdgeCases(t *testing.T) {
	// 1. PRRT_kwDOWSOVKs7J9lmz: retryVerifiedRangeIfMissingStrongETag falls through
	// from routed ErrUnsupported to SelfVerifyingRangeBackend + VerifiedRangeBackend.
	t.Run("retry_range_routed_unsup_falls_through_to_sv", func(t *testing.T) {
		ctx := context.Background()
		data := []byte("retry-routed-unsup-sv")
		sha := sha256HexBytes(data)
		b := &routedUnsupSVRangeBackend{MemoryBackend: NewMemoryBackend()}
		wantETag, err := b.PutIfAbsent(ctx, "seg", data, "application/octet-stream")
		if err != nil {
			t.Fatalf("PutIfAbsent: %v", err)
		}
		got, err := retryVerifiedRangeIfMissingStrongETag(ctx, b, "seg", int64(len(data)), sha, "", true)
		if err != nil || got != wantETag || b.svCalls != 1 {
			t.Fatalf("got=(%q, %v) svCalls=%d, want (%q, nil, 1)", got, err, b.svCalls, wantETag)
		}
	})

	// 2. PRRT_kwDOWSOVKs7J9lm7 + cross-file gc.go: transient recovery error with
	// active caller ctx still triggers detached lease cleanup in publish and GC.
	t.Run("transient_lease_recovery_error_cleans_up", func(t *testing.T) {
		seed := &SnapshotManifest{
			SchemaVersion: SnapshotManifestSchemaVersion,
			SnapshotID:    "snap-trans-seed",
			MetaFile:      "snapshots/snap-trans-seed/meta.tar.zst",
			MetaSHA256:    sha256HexBytes([]byte("tseed")),
			MetaBytes:     int64(len("tseed")),
		}
		transient := errors.New("transient GET 503")
		for _, mode := range []string{"publish", "gc"} {
			t.Run(mode, func(t *testing.T) {
				ctx := context.Background()
				base := &gcGetWithETagOnlyMissingETagBackend{inner: NewMemoryBackend()}
				etag, err := PublishManifestConditional(ctx, base, "pfx", seed, "")
				if err != nil {
					t.Fatalf("seed PublishManifestConditional: %v", err)
				}
				hooked := &hookBeforeLeaseRecoverBackend{gcGetWithETagOnlyMissingETagBackend: base, getErr: transient}
				if mode == "publish" {
					m2 := &SnapshotManifest{
						SchemaVersion: SnapshotManifestSchemaVersion,
						SnapshotID:    "snap-trans-2",
						MetaFile:      "snapshots/snap-trans-2/meta.tar.zst",
						MetaSHA256:    sha256HexBytes([]byte("tm2")),
						MetaBytes:     int64(len("tm2")),
					}
					if _, err := PublishManifestConditional(ctx, hooked, "pfx", m2, etag); !errors.Is(err, transient) {
						t.Fatalf("err=%v, want transient error %v", err, transient)
					}
				} else {
					if _, err := GarbageCollectRemote(ctx, hooked, "pfx", GCOptions{KeepRecentSnapshots: 1}); !errors.Is(err, transient) {
						t.Fatalf("err=%v, want transient error %v", err, transient)
					}
				}
				if hooked.putIfMatchCount != 2 {
					t.Fatalf("putIfMatchCount=%d, want 2 (acquire + detached cleanup)", hooked.putIfMatchCount)
				}
				raw, err := base.inner.Get(ctx, "pfx/"+DefaultManifestFileName)
				if err != nil {
					t.Fatalf("Get pointer: %v", err)
				}
				var got SnapshotManifest
				if err := json.Unmarshal(raw, &got); err != nil {
					t.Fatalf("Unmarshal pointer: %v", err)
				}
				if got.GCLeaseID != "" {
					t.Fatalf("expected detached cleanup to release lease, got GCLeaseID=%q", got.GCLeaseID)
				}
			})
		}
	})

	// 3. Cross-file manifest.go: all 3 final-pointer paths preserve
	// errors.Is(err, ErrConditionalPutMissingETag) on recovery failure.
	t.Run("final_pointer_recovery_failure_preserves_missing_etag_sentinel", func(t *testing.T) {
		ctx := context.Background()
		transient := errors.New("transient recovery failure")

		// (a) Initial pointer PutIfAbsent
		base1 := &gcGetWithETagOnlyMissingETagBackend{inner: NewMemoryBackend()}
		b1 := &hookBeforePtrRecoverBackend{gcGetWithETagOnlyMissingETagBackend: base1, failOn: "PutIfAbsent", getErr: transient}
		m1 := &SnapshotManifest{
			SchemaVersion: SnapshotManifestSchemaVersion,
			SnapshotID:    "snap-ptr-err-1",
			MetaFile:      "snapshots/snap-ptr-err-1/meta.tar.zst",
			MetaSHA256:    sha256HexBytes([]byte("pe1")),
			MetaBytes:     int64(len("pe1")),
		}
		if _, err := PublishManifestConditional(ctx, b1, "pfx", m1, ""); !errors.Is(err, ErrConditionalPutMissingETag) || !errors.Is(err, transient) {
			t.Fatalf("initial pointer err=%v, want both ErrConditionalPutMissingETag and transient", err)
		}

		// (b) Existing-version fast-path PutIfMatch
		base2 := &gcGetWithETagOnlyMissingETagBackend{inner: NewMemoryBackend()}
		etag2, err := PublishManifestConditional(ctx, base2, "pfx", m1, "")
		if err != nil {
			t.Fatalf("seed fast-path: %v", err)
		}
		b2 := &hookBeforePtrRecoverBackend{gcGetWithETagOnlyMissingETagBackend: base2, failOn: "PutIfMatch", failCount: 1, getErr: transient}
		if _, err := PublishManifestConditional(ctx, b2, "pfx", m1, etag2); !errors.Is(err, ErrConditionalPutMissingETag) || !errors.Is(err, transient) {
			t.Fatalf("fast-path pointer err=%v, want both ErrConditionalPutMissingETag and transient", err)
		}

		// (c) Fenced final pointer PutIfMatch (lease acquire recovers; final commit recovery fails)
		base3 := &gcGetWithETagOnlyMissingETagBackend{inner: NewMemoryBackend()}
		etag3, err := PublishManifestConditional(ctx, base3, "pfx", m1, "")
		if err != nil {
			t.Fatalf("seed fenced: %v", err)
		}
		m2 := &SnapshotManifest{
			SchemaVersion: SnapshotManifestSchemaVersion,
			SnapshotID:    "snap-ptr-err-2",
			MetaFile:      "snapshots/snap-ptr-err-2/meta.tar.zst",
			MetaSHA256:    sha256HexBytes([]byte("pe2")),
			MetaBytes:     int64(len("pe2")),
		}
		b3 := &hookBeforePtrRecoverBackend{gcGetWithETagOnlyMissingETagBackend: base3, failOn: "PutIfMatch", failAtMatch: 2, getErr: transient}
		if _, err := PublishManifestConditional(ctx, b3, "pfx", m2, etag3); !errors.Is(err, ErrConditionalPutMissingETag) || !errors.Is(err, transient) {
			t.Fatalf("fenced final pointer err=%v, want both ErrConditionalPutMissingETag and transient", err)
		}
	})
}

type hookBeforeLeaseRecoverBackend struct {
	*gcGetWithETagOnlyMissingETagBackend
	failOnce atomic.Bool
	getErr   error
}

func (b *hookBeforeLeaseRecoverBackend) PutIfMatch(ctx context.Context, key string, data []byte, ct, expectedETag string) (string, error) {
	if _, err := b.inner.PutIfMatch(ctx, key, data, ct, expectedETag); err != nil {
		return "", err
	}
	b.putIfMatchCount++
	if b.putIfMatchCount == 1 {
		b.failOnce.Store(true)
	}
	return "", ErrConditionalPutMissingETag
}

func (b *hookBeforeLeaseRecoverBackend) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return b.GetWithETag(ctx, key)
}

func (b *hookBeforeLeaseRecoverBackend) GetWithETag(ctx context.Context, key string) ([]byte, string, error) {
	if strings.HasSuffix(key, "/"+DefaultManifestFileName) && b.failOnce.CompareAndSwap(true, false) {
		return nil, "", b.getErr
	}
	return b.gcGetWithETagOnlyMissingETagBackend.GetWithETag(ctx, key)
}

type hookBeforePtrRecoverBackend struct {
	*gcGetWithETagOnlyMissingETagBackend
	failOn      string
	failCount   int
	failAtMatch int
	matchesSeen int
	failNext    atomic.Bool
	getErr      error
}

func (b *hookBeforePtrRecoverBackend) PutIfAbsent(ctx context.Context, key string, data []byte, ct string) (string, error) {
	etag, err := b.inner.PutIfAbsent(ctx, key, data, ct)
	if err != nil {
		return "", err
	}
	if strings.HasSuffix(key, "/"+DefaultManifestFileName) {
		if b.failOn == "PutIfAbsent" {
			b.failNext.Store(true)
		}
		return "", ErrConditionalPutMissingETag
	}
	return etag, nil
}

func (b *hookBeforePtrRecoverBackend) PutIfMatch(ctx context.Context, key string, data []byte, ct, expectedETag string) (string, error) {
	if _, err := b.inner.PutIfMatch(ctx, key, data, ct, expectedETag); err != nil {
		return "", err
	}
	b.matchesSeen++
	if b.failOn == "PutIfMatch" {
		if (b.failCount > 0 && b.matchesSeen == b.failCount) || (b.failAtMatch > 0 && b.matchesSeen == b.failAtMatch) {
			b.failNext.Store(true)
		}
	}
	return "", ErrConditionalPutMissingETag
}

func (b *hookBeforePtrRecoverBackend) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return b.GetWithETag(ctx, key)
}

func (b *hookBeforePtrRecoverBackend) GetWithETag(ctx context.Context, key string) ([]byte, string, error) {
	if strings.HasSuffix(key, "/"+DefaultManifestFileName) && b.failNext.CompareAndSwap(true, false) {
		return nil, "", b.getErr
	}
	return b.gcGetWithETagOnlyMissingETagBackend.GetWithETag(ctx, key)
}

func TestPublishManifestConditional_WildcardLeaseETagRecoversAndReleases(t *testing.T) {
	// PRRT_kwDOWSOVKs7J_IyH: bare "*" is not a strong ETag, so an HTTP endpoint
	// returning ETag: * on lease acquisition triggers ETag recovery via GET and
	// lets both the final commit and any deferred lease release succeed.
	if isStrongETag("*") || isStrongETag(" * ") {
		t.Fatalf("isStrongETag must reject wildcard '*'")
	}

	ctx := context.Background()
	var mu sync.Mutex
	objs := map[string][]byte{}
	etags := map[string]string{}
	seq := 0
	var leasePutReturnedWildcard bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/")
		switch r.Method {
		case http.MethodPut:
			body, err := io.ReadAll(r.Body)
			if err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			mu.Lock()
			defer mu.Unlock()
			if r.Header.Get("If-None-Match") == "*" {
				if _, exists := objs[key]; exists {
					w.WriteHeader(http.StatusPreconditionFailed)
					return
				}
			}
			if want := r.Header.Get("If-Match"); want != "" {
				if want == "*" {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				if cur, exists := etags[key]; !exists || cur != want {
					w.WriteHeader(http.StatusPreconditionFailed)
					return
				}
			}
			seq++
			objs[key] = body
			realETag := fmt.Sprintf(`"ver-%d"`, seq)
			etags[key] = realETag
			if strings.HasSuffix(key, "/"+DefaultManifestFileName) && r.Header.Get("If-Match") != "" && !leasePutReturnedWildcard {
				leasePutReturnedWildcard = true
				w.Header().Set("ETag", "*")
				w.WriteHeader(http.StatusOK)
				return
			}
			w.Header().Set("ETag", realETag)
			w.WriteHeader(http.StatusCreated)
		case http.MethodGet:
			mu.Lock()
			data, exists := objs[key]
			etag := etags[key]
			mu.Unlock()
			if !exists {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(data)))
			w.Header().Set("ETag", etag)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	hb := NewHTTPBackend(srv.URL, srv.Client(), nil)
	m1 := &SnapshotManifest{
		SchemaVersion: SnapshotManifestSchemaVersion,
		SnapshotID:    "snap-wild-1",
		MetaFile:      "snapshots/snap-wild-1/meta.tar.zst",
		MetaSHA256:    sha256HexBytes([]byte("wild-1")),
		MetaBytes:     int64(len("wild-1")),
	}
	etag1, err := PublishManifestConditional(ctx, hb, "pfx", m1, "")
	if err != nil || !isStrongETag(etag1) {
		t.Fatalf("initial PublishManifestConditional got=(%q, %v), want strong ETag", etag1, err)
	}
	m2 := &SnapshotManifest{
		SchemaVersion: SnapshotManifestSchemaVersion,
		SnapshotID:    "snap-wild-2",
		MetaFile:      "snapshots/snap-wild-2/meta.tar.zst",
		MetaSHA256:    sha256HexBytes([]byte("wild-2")),
		MetaBytes:     int64(len("wild-2")),
	}
	etag2, err := PublishManifestConditional(ctx, hb, "pfx", m2, etag1)
	if err != nil || !isStrongETag(etag2) {
		t.Fatalf("fenced PublishManifestConditional got=(%q, %v), want strong ETag", etag2, err)
	}
	if !leasePutReturnedWildcard {
		t.Fatalf("expected lease PUT to return wildcard ETag")
	}
	mu.Lock()
	ptrRaw := objs["pfx/"+DefaultManifestFileName]
	mu.Unlock()
	var got SnapshotManifest
	if err := json.Unmarshal(ptrRaw, &got); err != nil {
		t.Fatalf("Unmarshal pointer: %v", err)
	}
	if got.SnapshotID != "snap-wild-2" || got.GCLeaseID != "" {
		t.Fatalf("pointer=%+v, want SnapshotID=snap-wild-2 and empty GCLeaseID", got)
	}
}

type routedRangePreferredBackend struct {
	inner      *MemoryBackend
	statErr    error
	rangeCalls int
	fullCalls  int
}

func (b *routedRangePreferredBackend) Put(ctx context.Context, key string, data []byte, ct string) error {
	return b.inner.Put(ctx, key, data, ct)
}
func (b *routedRangePreferredBackend) Get(ctx context.Context, key string) ([]byte, error) {
	b.fullCalls++
	return b.inner.Get(ctx, key)
}
func (b *routedRangePreferredBackend) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	return b.inner.GetRange(ctx, key, off, n)
}
func (b *routedRangePreferredBackend) Stat(ctx context.Context, key string) (ObjectMeta, error) {
	if b.statErr != nil {
		return ObjectMeta{}, b.statErr
	}
	return b.inner.Stat(ctx, key)
}
func (b *routedRangePreferredBackend) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	b.fullCalls++
	return b.inner.GetWithETag(ctx, key)
}
func (b *routedRangePreferredBackend) GetRangeVerifiedRouted(ctx context.Context, key string, off, n, expectedSize int64, expectedETag string) (RangeResponse, error) {
	b.rangeCalls++
	return b.inner.GetRangeVerified(ctx, key, off, n, expectedSize, expectedETag)
}

func TestVerifyExisting_RoutedRangePreferredOverFullRead(t *testing.T) {
	// PRRT_kwDOWSOVKs7KAs8T: a wrapper implementing GetRangeVerifiedRouted
	// (without self-verifying/built-in qualification or streaming verifier)
	// uses routed range reads before buffering a full GET in both the main
	// branch and the Stat-error conflict path.
	ctx := context.Background()
	data := []byte("routed-range-preferred-over-full-read")
	sha := sha256HexBytes(data)

	for _, tc := range []struct {
		name    string
		statErr error
	}{
		{name: "main_branch"},
		{name: "stat_error_conflict_path", statErr: ErrNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := NewMemoryBackend()
			wantETag, err := mem.PutIfAbsent(ctx, "seg", data, "application/octet-stream")
			if err != nil {
				t.Fatalf("PutIfAbsent: %v", err)
			}
			b := &routedRangePreferredBackend{inner: mem, statErr: tc.statErr}
			got, err := verifyExistingObjectSHA256Mode(ctx, b, "seg", int64(len(data)), sha, ObjectMeta{}, false, true)
			if err != nil || got != wantETag {
				t.Fatalf("got=(%q, %v), want (%q, nil)", got, err, wantETag)
			}
			if b.rangeCalls != 1 || b.fullCalls != 0 {
				t.Fatalf("rangeCalls=%d fullCalls=%d, want (1, 0)", b.rangeCalls, b.fullCalls)
			}
		})
	}
}

type review6545460978Backend struct {
	inner            *MemoryBackend
	getCalls         int
	routedFullCalls  int
	svRangeCalls     int
	routedRangeCalls int
	svRangeErr       error
	routedRangeErr   error
	routedRangeETag  string
	routedFullETag   string
}

func (b *review6545460978Backend) Put(ctx context.Context, key string, data []byte, ct string) error {
	return b.inner.Put(ctx, key, data, ct)
}
func (b *review6545460978Backend) Get(ctx context.Context, key string) ([]byte, error) {
	b.getCalls++
	return b.inner.Get(ctx, key)
}
func (b *review6545460978Backend) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	return b.inner.GetRange(ctx, key, off, n)
}
func (b *review6545460978Backend) Stat(ctx context.Context, key string) (ObjectMeta, error) {
	return b.inner.Stat(ctx, key)
}
func (b *review6545460978Backend) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	b.routedFullCalls++
	data, etag, err := b.inner.GetWithETag(ctx, key)
	if err == nil && b.routedFullETag != "" {
		etag = b.routedFullETag
	}
	return data, etag, err
}
func (b *review6545460978Backend) GetRangeVerifiedRouted(ctx context.Context, key string, off, n, expectedSize int64, expectedETag string) (RangeResponse, error) {
	b.routedRangeCalls++
	if b.routedRangeErr != nil {
		return RangeResponse{}, b.routedRangeErr
	}
	rr, err := b.inner.GetRangeVerified(ctx, key, off, n, expectedSize, expectedETag)
	if err == nil && b.routedRangeETag != "" {
		rr.ETag = b.routedRangeETag
	}
	return rr, err
}

type svUnsupRoutedRangeBackend struct {
	*review6545460978Backend
}

func (b *svUnsupRoutedRangeBackend) SelfVerifiesRange() bool { return true }
func (b *svUnsupRoutedRangeBackend) GetRangeVerified(ctx context.Context, key string, off, n, expectedSize int64, expectedETag string) (RangeResponse, error) {
	b.svRangeCalls++
	if b.svRangeErr != nil {
		return RangeResponse{}, b.svRangeErr
	}
	return b.inner.GetRangeVerified(ctx, key, off, n, expectedSize, expectedETag)
}

type plainUnboundedBackend struct {
	inner           *MemoryBackend
	getCalls        int
	routedFullCalls int
}

func (b *plainUnboundedBackend) Put(ctx context.Context, key string, data []byte, ct string) error {
	return b.inner.Put(ctx, key, data, ct)
}
func (b *plainUnboundedBackend) Get(ctx context.Context, key string) ([]byte, error) {
	b.getCalls++
	return b.inner.Get(ctx, key)
}
func (b *plainUnboundedBackend) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	return b.inner.GetRange(ctx, key, off, n)
}
func (b *plainUnboundedBackend) Stat(ctx context.Context, key string) (ObjectMeta, error) {
	return b.inner.Stat(ctx, key)
}
func (b *plainUnboundedBackend) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	b.routedFullCalls++
	return b.inner.GetWithETag(ctx, key)
}

func TestReview6545460978_EdgeCases(t *testing.T) {
	ctx := context.Background()
	data := []byte("review-6545460978-payload-bytes")
	sha := sha256HexBytes(data)

	// 1. PRRT_kwDOWSOVKs7KBz4D / PRRT_kwDOWSOVKs7KDY--: inventory verification
	// rejects buffered-only backends even for small expectedSize without calling
	// Get or GetWithETagRouted; non-inventory callers stay allowed.
	t.Run("inventory_buffered_cap_rejects_without_full_read", func(t *testing.T) {
		mem := NewMemoryBackend()
		if err := mem.Put(ctx, "seg", data, "application/octet-stream"); err != nil {
			t.Fatalf("Put: %v", err)
		}
		b := &plainUnboundedBackend{inner: mem}
		if _, err := verifyExistingObjectSHA256Mode(withInventoryBoundedVerify(ctx, true), b, "seg", int64(len(data)), sha, ObjectMeta{Size: int64(len(data))}, true, false); !errors.Is(err, errors.ErrUnsupported) {
			t.Fatalf("err=%v, want ErrUnsupported", err)
		}
		if b.getCalls != 0 || b.routedFullCalls != 0 {
			t.Fatalf("expected 0 buffered reads, got getCalls=%d routedFullCalls=%d", b.getCalls, b.routedFullCalls)
		}
		if _, err := verifyExistingObjectSHA256Mode(ctx, b, "seg", int64(len(data)), sha, ObjectMeta{Size: int64(len(data))}, true, false); err != nil {
			t.Fatalf("non-inventory verify should succeed: %v", err)
		}
		if b.routedFullCalls != 1 {
			t.Fatalf("expected 1 non-inventory routed full read, got %d", b.routedFullCalls)
		}
	})

	// 2. PRRT_kwDOWSOVKs7KBz4M: weak/empty/ErrMissingETag from routed range
	// falls through to GetWithETagRouted with a strong ETag; genuine mismatch
	// fails closed without calling GetWithETagRouted; weak full read does NOT
	// loop back to range.
	t.Run("routed_range_missing_validator_falls_through_to_routed_full_read", func(t *testing.T) {
		for _, tc := range []struct {
			name        string
			rangeErr    error
			rangeETag   string
			fullETag    string
			wantErr     error
			wantFull    int
			wantRange   int
			wantSuccess bool
		}{
			{name: "weak_range_recovers_full", rangeETag: `W/"weak"`, fullETag: `"strong-full"`, wantFull: 1, wantRange: 1, wantSuccess: true},
			{name: "missing_etag_err_recovers_full", rangeErr: rangehttp.ErrMissingETag, fullETag: `"strong-full"`, wantFull: 1, wantRange: 1, wantSuccess: true},
			{name: "weak_full_does_not_retry_range", rangeETag: `W/"weak"`, fullETag: `W/"weak-full"`, wantErr: ErrPreconditionFailed, wantFull: 1, wantRange: 1},
			{name: "stale_mismatch_does_not_call_full", rangeErr: ErrRemoteSnapshotStale, wantErr: ErrPreconditionFailed, wantFull: 0, wantRange: 1},
		} {
			t.Run(tc.name, func(t *testing.T) {
				mem := NewMemoryBackend()
				if err := mem.Put(ctx, "seg", data, "application/octet-stream"); err != nil {
					t.Fatalf("Put: %v", err)
				}
				b := &review6545460978Backend{
					inner:           mem,
					routedRangeErr:  tc.rangeErr,
					routedRangeETag: tc.rangeETag,
					routedFullETag:  tc.fullETag,
				}
				got, err := verifyExistingObjectSHA256Mode(ctx, b, "seg", int64(len(data)), sha, ObjectMeta{Size: int64(len(data))}, true, true)
				if tc.wantSuccess {
					if err != nil || got != tc.fullETag {
						t.Fatalf("got=(%q, %v), want (%q, nil)", got, err, tc.fullETag)
					}
				} else if !errors.Is(err, tc.wantErr) {
					t.Fatalf("err=%v, want %v", err, tc.wantErr)
				}
				if b.routedFullCalls != tc.wantFull || b.routedRangeCalls != tc.wantRange {
					t.Fatalf("fullCalls=%d rangeCalls=%d, want (%d, %d)", b.routedFullCalls, b.routedRangeCalls, tc.wantFull, tc.wantRange)
				}
			})
		}
	})

	// 3. PRRT_kwDOWSOVKs7KBz4P: self-verifying GetRangeVerified returning
	// ErrUnsupported after successful Stat falls through to GetRangeVerifiedRouted.
	t.Run("sv_range_unsupported_after_stat_falls_through_to_routed_range", func(t *testing.T) {
		mem := NewMemoryBackend()
		wantETag, err := mem.PutIfAbsent(ctx, "seg", data, "application/octet-stream")
		if err != nil {
			t.Fatalf("PutIfAbsent: %v", err)
		}
		b := &svUnsupRoutedRangeBackend{
			review6545460978Backend: &review6545460978Backend{
				inner:      mem,
				svRangeErr: errors.ErrUnsupported,
			},
		}
		got, err := verifyExistingObjectSHA256Mode(ctx, b, "seg", int64(len(data)), sha, ObjectMeta{}, false, true)
		if err != nil || got != wantETag {
			t.Fatalf("got=(%q, %v), want (%q, nil)", got, err, wantETag)
		}
		if b.svRangeCalls != 1 || b.routedRangeCalls != 1 || b.routedFullCalls != 0 {
			t.Fatalf("sv=%d routedRange=%d routedFull=%d, want (1, 1, 0)", b.svRangeCalls, b.routedRangeCalls, b.routedFullCalls)
		}
	})
}

func TestReview6546309586_RangeIgnoredTypedError(t *testing.T) {
	// PRRT_kwDOWSOVKs7KDY-2: rangehttp.ErrRangeIgnored matches ErrStale and
	// drives routed full-read fallback in both strict and non-strict modes,
	// while a genuine ErrStale whose message happens to contain "got 200"
	// fails closed without calling GetWithETagRouted.
	if !errors.Is(rangehttp.ErrRangeIgnored, rangehttp.ErrStale) {
		t.Fatalf("ErrRangeIgnored must match ErrStale")
	}
	if !strings.Contains(rangehttp.ErrRangeIgnored.Error(), "expected HTTP 206, got 200") {
		t.Fatalf("ErrRangeIgnored=%q, want substring %q", rangehttp.ErrRangeIgnored.Error(), "expected HTTP 206, got 200")
	}

	ctx := context.Background()
	data := []byte("review-6546309586-range-ignored")
	sha := sha256HexBytes(data)

	t.Run("http_backend_returns_ErrRangeIgnored_on_200", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(data)))
			w.Header().Set("ETag", `"ignored-range"`)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)
		}))
		defer srv.Close()
		hb := NewHTTPBackend(srv.URL, srv.Client(), nil)
		_, err := hb.GetRangeVerified(ctx, "seg", 0, int64(len(data)), int64(len(data)), `"ignored-range"`)
		if !errors.Is(err, rangehttp.ErrRangeIgnored) || !errors.Is(err, ErrRemoteSnapshotStale) {
			t.Fatalf("err=%v, want both ErrRangeIgnored and ErrRemoteSnapshotStale", err)
		}
	})

	for _, tc := range []struct {
		name        string
		requireETag bool
		rangeErr    error
		fullETag    string
		wantSuccess bool
		wantFull    int
	}{
		{name: "strict_range_ignored_falls_back_once", requireETag: true, rangeErr: rangehttp.ErrRangeIgnored, fullETag: `"strong-full"`, wantSuccess: true, wantFull: 1},
		{name: "nonstrict_range_ignored_falls_back_once", requireETag: false, rangeErr: rangehttp.ErrRangeIgnored, fullETag: `"strong-full"`, wantSuccess: true, wantFull: 1},
		{name: "strict_stale_text_got200_does_not_fall_back", requireETag: true, rangeErr: fmt.Errorf("%w: header value got 200", ErrRemoteSnapshotStale), fullETag: `"strong-full"`, wantFull: 0},
		{name: "nonstrict_stale_text_got200_does_not_fall_back", requireETag: false, rangeErr: fmt.Errorf("%w: header value got 200", ErrRemoteSnapshotStale), fullETag: `"strong-full"`, wantFull: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := NewMemoryBackend()
			if err := mem.Put(ctx, "seg", data, "application/octet-stream"); err != nil {
				t.Fatalf("Put: %v", err)
			}
			b := &review6545460978Backend{
				inner:          mem,
				routedRangeErr: tc.rangeErr,
				routedFullETag: tc.fullETag,
			}
			got, err := verifyExistingObjectSHA256Mode(ctx, b, "seg", int64(len(data)), sha, ObjectMeta{Size: int64(len(data))}, true, tc.requireETag)
			if tc.wantSuccess {
				if err != nil || got != tc.fullETag {
					t.Fatalf("got=(%q, %v), want (%q, nil)", got, err, tc.fullETag)
				}
			} else if !errors.Is(err, ErrPreconditionFailed) {
				t.Fatalf("err=%v, want ErrPreconditionFailed", err)
			}
			if b.routedFullCalls != tc.wantFull {
				t.Fatalf("routedFullCalls=%d, want %d", b.routedFullCalls, tc.wantFull)
			}
		})
	}
}

func TestStageIncrementalSnapshot_MemoryBackendExistingEmptyObject(t *testing.T) {
	// PRRT_kwDOWSOVKs7KEvIW: inventory-backed staging deduplicates an existing
	// zero-byte object on concrete *MemoryBackend using OpenGetWithETag with
	// the bounded stream verifier instead of failing in verifyExistingFullRead.
	ctx := context.Background()
	idxData := []byte("idx-empty-seg-mem")
	emptySHA := sha256HexBytes(nil)
	segKey := "pfx/objects/" + emptySHA[:2] + "/" + emptySHA + "/value-l255-000001.log"

	localDir := t.TempDir()
	vlogDir := filepath.Join(localDir, "value_vlog")
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(localDir, "index.db"), idxData, 0o644); err != nil {
		t.Fatalf("WriteFile index.db: %v", err)
	}
	if err := os.WriteFile(filepath.Join(vlogDir, "value-l255-000001.log"), nil, 0o644); err != nil {
		t.Fatalf("WriteFile empty seg: %v", err)
	}

	mem := NewMemoryBackend()
	wantETag, err := mem.PutIfAbsent(ctx, segKey, nil, "application/octet-stream")
	if err != nil {
		t.Fatalf("seed empty object: %v", err)
	}
	inv := &SnapshotInventory{
		SchemaVersion: SnapshotManifestSchemaVersion,
		Files: []SnapshotFile{
			{Path: "index.db", Bytes: int64(len(idxData)), SHA256: sha256HexBytes(idxData)},
			{Path: "value_vlog/value-l255-000001.log", Bytes: 0, SHA256: emptySHA},
		},
	}
	m, err := StageIncrementalSnapshot(ctx, nil, localDir, mem, "pfx", nil, PublishOptions{
		SnapshotID:  "snap-empty-mem",
		Inventory:   inv,
		Concurrency: 1,
	})
	if err != nil {
		t.Fatalf("StageIncrementalSnapshot: %v", err)
	}
	if len(m.RemoteSegments) != 1 || m.RemoteSegments[0].Bytes != 0 || m.RemoteSegments[0].ETag != wantETag {
		t.Fatalf("RemoteSegments=%+v, want 0-byte segment with ETag %q", m.RemoteSegments, wantETag)
	}
}

type plainUnboundedCondBackend struct {
	*plainUnboundedBackend
}

func (b *plainUnboundedCondBackend) PutIfAbsent(ctx context.Context, key string, data []byte, ct string) (string, error) {
	return b.inner.PutIfAbsent(ctx, key, data, ct)
}
func (b *plainUnboundedCondBackend) PutIfMatch(ctx context.Context, key string, data []byte, ct, expectedETag string) (string, error) {
	return b.inner.PutIfMatch(ctx, key, data, ct, expectedETag)
}

func TestStageIncrementalSnapshot_InventoryMetaArchiveRejectsBufferedOnly(t *testing.T) {
	// PRRT_kwDOWSOVKs7KFb1H: inventory-backed retries reject buffered-only
	// backends on meta.tar.zst verification (both conditional-create conflict
	// and non-conditional Stat hit) without calling Get or GetWithETagRouted.
	ctx := context.Background()
	idxData := []byte("idx-meta-inv-bounded")
	localDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(localDir, "index.db"), idxData, 0o644); err != nil {
		t.Fatalf("WriteFile index.db: %v", err)
	}
	inv := &SnapshotInventory{
		SchemaVersion: SnapshotManifestSchemaVersion,
		Files: []SnapshotFile{
			{Path: "index.db", Bytes: int64(len(idxData)), SHA256: sha256HexBytes(idxData)},
		},
	}

	// Seed meta.tar.zst using a plain MemoryBackend first.
	mem := NewMemoryBackend()
	if _, err := StageIncrementalSnapshot(ctx, nil, localDir, mem, "pfx", nil, PublishOptions{
		SnapshotID:  "snap-meta-inv-bounded",
		Inventory:   inv,
		Concurrency: 1,
	}); err != nil {
		t.Fatalf("seed StageIncrementalSnapshot: %v", err)
	}

	// (a) Conditional conflict path.
	condB := &plainUnboundedCondBackend{plainUnboundedBackend: &plainUnboundedBackend{inner: mem}}
	if _, err := StageIncrementalSnapshot(ctx, nil, localDir, condB, "pfx", nil, PublishOptions{
		SnapshotID:  "snap-meta-inv-bounded",
		Inventory:   inv,
		Concurrency: 1,
	}); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("conditional retry err=%v, want ErrUnsupported", err)
	}
	if condB.getCalls != 0 || condB.routedFullCalls != 0 {
		t.Fatalf("conditional retry buffered calls get=%d routed=%d, want (0, 0)", condB.getCalls, condB.routedFullCalls)
	}

	// (b) Non-conditional Stat hit path.
	nonCondB := &plainUnboundedBackend{inner: mem}
	if _, err := StageIncrementalSnapshot(ctx, nil, localDir, nonCondB, "pfx", nil, PublishOptions{
		SnapshotID:  "snap-meta-inv-bounded",
		Inventory:   inv,
		Concurrency: 1,
	}); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("non-conditional retry err=%v, want ErrUnsupported", err)
	}
	if nonCondB.getCalls != 0 || nonCondB.routedFullCalls != 0 {
		t.Fatalf("non-conditional retry buffered calls get=%d routed=%d, want (0, 0)", nonCondB.getCalls, nonCondB.routedFullCalls)
	}
}

type krFailover6547792485 struct {
	*FailoverBackend
	prefix          string
	putIfAbsentHits int
	routedGWEHits   int
}

func (w *krFailover6547792485) List(ctx context.Context, prefix, cursor string, limit int) (ListPage, error) {
	page, err := w.FailoverBackend.List(ctx, w.prefix+prefix, cursor, limit)
	if err != nil {
		return ListPage{}, err
	}
	for i := range page.Objects {
		page.Objects[i].Key = strings.TrimPrefix(page.Objects[i].Key, w.prefix)
	}
	return page, nil
}
func (w *krFailover6547792485) Delete(ctx context.Context, key string) error {
	return w.FailoverBackend.Delete(ctx, w.prefix+key)
}

func (w *krFailover6547792485) PutIfAbsent(ctx context.Context, key string, data []byte, ct string) (string, error) {
	w.putIfAbsentHits++
	return w.FailoverBackend.PutIfAbsent(ctx, w.prefix+key, data, ct)
}
func (w *krFailover6547792485) PutIfMatch(ctx context.Context, key string, data []byte, ct, expectedETag string) (string, error) {
	return w.FailoverBackend.PutIfMatch(ctx, w.prefix+key, data, ct, expectedETag)
}
func (w *krFailover6547792485) Put(ctx context.Context, key string, data []byte, ct string) error {
	return w.FailoverBackend.Put(ctx, w.prefix+key, data, ct)
}
func (w *krFailover6547792485) Get(ctx context.Context, key string) ([]byte, error) {
	return w.FailoverBackend.Get(ctx, w.prefix+key)
}
func (w *krFailover6547792485) Stat(ctx context.Context, key string) (ObjectMeta, error) {
	return w.FailoverBackend.Stat(ctx, w.prefix+key)
}

type krFailoverRoutedGWE6547792485 struct {
	*krFailover6547792485
}

func (w *krFailoverRoutedGWE6547792485) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	w.routedGWEHits++
	return w.FailoverBackend.GetWithETag(ctx, w.prefix+key)
}

type errOnGetPrimaryBackend struct {
	*MemoryBackend
	failKey string
	failErr error
}

func (b *errOnGetPrimaryBackend) Get(ctx context.Context, key string) ([]byte, error) {
	if key == b.failKey && b.failErr != nil {
		return nil, b.failErr
	}
	return b.MemoryBackend.Get(ctx, key)
}

func TestReview6547792485_EmbeddedFailoverAndPrimaryOnly(t *testing.T) {
	ctx := context.Background()

	// 1. PRRT_kwDOWSOVKs7KGIwq: key-rewriting wrapper embedding *FailoverBackend
	// over a streaming-capable primary must NOT stream through promoted
	// PutReaderIfAbsent; it must use its overridden PutIfAbsent.
	t.Run("no_promoted_failover_streaming_put", func(t *testing.T) {
		primary := NewMemoryBackend()
		mirror := NewMemoryBackend()
		fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		w := &krFailover6547792485{FailoverBackend: fb, prefix: "ns/"}

		segData := []byte("seg-no-promoted-stream")
		idxData := []byte("idx-no-promoted-stream")
		localDir := t.TempDir()
		vlogDir := filepath.Join(localDir, "value_vlog")
		if err := os.MkdirAll(vlogDir, 0o755); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		if err := os.WriteFile(filepath.Join(localDir, "index.db"), idxData, 0o644); err != nil {
			t.Fatalf("WriteFile index.db: %v", err)
		}
		if err := os.WriteFile(filepath.Join(vlogDir, "value-l255-000001.log"), segData, 0o644); err != nil {
			t.Fatalf("WriteFile seg: %v", err)
		}
		m, err := StageIncrementalSnapshot(ctx, nil, localDir, w, "pfx", nil, PublishOptions{
			SnapshotID:  "snap-no-promoted-stream",
			Concurrency: 1,
		})
		if err != nil {
			t.Fatalf("StageIncrementalSnapshot: %v", err)
		}
		if w.putIfAbsentHits == 0 {
			t.Fatalf("expected overridden PutIfAbsent to be called instead of promoted PutReaderIfAbsent")
		}
		segKey := "ns/pfx/" + m.RemoteSegments[0].ObjectKey
		if _, err := primary.Get(ctx, segKey); err != nil {
			t.Fatalf("expected segment at translated key %q: %v", segKey, err)
		}
		untranslated := "pfx/" + m.RemoteSegments[0].ObjectKey
		if _, err := primary.Get(ctx, untranslated); !errors.Is(err, ErrNotFound) {
			t.Fatalf("expected untranslated key %q to be absent, got err=%v", untranslated, err)
		}
	})

	// 2 & 3. PRRT_kwDOWSOVKs7KGIwz + PRRT_kwDOWSOVKs7KGIw4:
	// - Without GetWithETagRouted, recoverCommittedPointerETagWithGetter rejects
	//   promoted FailoverBackend.GetWithETag.
	// - With GetWithETagRouted, both lease preflight and ETag recovery route
	//   through GetWithETagRouted instead of promoted FailoverBackend.GetWithETag.
	t.Run("routed_pointer_etag_and_lease_preflight", func(t *testing.T) {
		primary := NewMemoryBackend()
		mirror := NewMemoryBackend()
		fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		wNoRouted := &krFailover6547792485{FailoverBackend: fb, prefix: "ns/"}
		seedBytes := []byte("pointer-bytes-ns")
		// Seed at translated key ONLY; leave untranslated key absent/different.
		wantETag, err := primary.PutIfAbsent(ctx, "ns/pfx/"+DefaultManifestFileName, seedBytes, "application/json")
		if err != nil {
			t.Fatalf("seed translated: %v", err)
		}
		if err := primary.Put(ctx, "pfx/"+DefaultManifestFileName, []byte("wrong-untranslated"), "application/json"); err != nil {
			t.Fatalf("seed untranslated: %v", err)
		}
		if _, err := recoverCommittedPointerETagWithGetter(ctx, wNoRouted, wNoRouted, "pfx/"+DefaultManifestFileName, seedBytes); !errors.Is(err, ErrConditionalPutMissingETag) {
			t.Fatalf("no-routed wrapper err=%v, want ErrConditionalPutMissingETag (must not call promoted GetWithETag)", err)
		}

		wRouted := &krFailoverRoutedGWE6547792485{krFailover6547792485: &krFailover6547792485{FailoverBackend: fb, prefix: "ns/"}}
		gotETag, err := recoverCommittedPointerETagWithGetter(ctx, wRouted, wRouted, "pfx/"+DefaultManifestFileName, seedBytes)
		if err != nil || gotETag != wantETag || wRouted.routedGWEHits != 1 {
			t.Fatalf("routed recovery got=(%q, %v) hits=%d, want (%q, nil, 1)", gotETag, err, wRouted.routedGWEHits, wantETag)
		}

		// Lease preflight in PublishManifestConditional uses GetWithETagRouted.
		m1 := &SnapshotManifest{
			SchemaVersion: SnapshotManifestSchemaVersion,
			SnapshotID:    "snap-routed-lease-1",
			MetaFile:      "snapshots/snap-routed-lease-1/meta.tar.zst",
			MetaSHA256:    sha256HexBytes([]byte("rl1")),
			MetaBytes:     int64(len("rl1")),
		}
		p2 := NewMemoryBackend()
		fb2, err := NewFailoverBackend(p2, NewMemoryBackend(), FailoverOptions{})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		w2 := &krFailoverRoutedGWE6547792485{krFailover6547792485: &krFailover6547792485{FailoverBackend: fb2, prefix: "ns/"}}
		e1, err := PublishManifestConditional(ctx, w2, "pfx", m1, "")
		if err != nil {
			t.Fatalf("initial PublishManifestConditional: %v", err)
		}
		m2 := &SnapshotManifest{
			SchemaVersion: SnapshotManifestSchemaVersion,
			SnapshotID:    "snap-routed-lease-2",
			MetaFile:      "snapshots/snap-routed-lease-2/meta.tar.zst",
			MetaSHA256:    sha256HexBytes([]byte("rl2")),
			MetaBytes:     int64(len("rl2")),
		}
		before := w2.routedGWEHits
		if _, err := PublishManifestConditional(ctx, w2, "pfx", m2, e1); err != nil {
			t.Fatalf("fenced PublishManifestConditional: %v", err)
		}
		if w2.routedGWEHits <= before {
			t.Fatalf("expected lease preflight to call GetWithETagRouted (before=%d after=%d)", before, w2.routedGWEHits)
		}
	})

	// 4. Cross-file manifest.go: opaque wrapper embedding *FailoverBackend must
	// not treat a mirror-only versioned manifest as existing on the primary.
	t.Run("publish_rejects_mirror_only_versioned_manifest", func(t *testing.T) {
		primaryErr := errors.New("primary unavailable")
		primary := &errOnGetPrimaryBackend{MemoryBackend: NewMemoryBackend(), failKey: "ns/pfx/snapshots/snap-mirror-only/manifest.json", failErr: primaryErr}
		mirror := NewMemoryBackend()
		fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		w := &krFailover6547792485{FailoverBackend: fb, prefix: "ns/"}
		m1 := &SnapshotManifest{
			SchemaVersion: SnapshotManifestSchemaVersion,
			SnapshotID:    "snap-base",
			MetaFile:      "snapshots/snap-base/meta.tar.zst",
			MetaSHA256:    sha256HexBytes([]byte("base")),
			MetaBytes:     int64(len("base")),
		}
		e1, err := PublishManifestConditional(ctx, w, "pfx", m1, "")
		if err != nil {
			t.Fatalf("seed m1: %v", err)
		}
		mMirror := &SnapshotManifest{
			SchemaVersion: SnapshotManifestSchemaVersion,
			SnapshotID:    "snap-mirror-only",
			MetaFile:      "snapshots/snap-mirror-only/meta.tar.zst",
			MetaSHA256:    sha256HexBytes([]byte("mirror")),
			MetaBytes:     int64(len("mirror")),
		}
		verJSON, err := marshalManifestJSON(mMirror)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		if err := mirror.Put(ctx, "ns/pfx/snapshots/snap-mirror-only/manifest.json", verJSON, "application/json"); err != nil {
			t.Fatalf("seed mirror: %v", err)
		}
		if _, err := PublishManifestConditional(ctx, w, "pfx", mMirror, e1); !errors.Is(err, primaryErr) {
			t.Fatalf("err=%v, want primary error %v (must not read versioned manifest from mirror)", err, primaryErr)
		}
	})

	// 5. Cross-file gc.go: rollback-pointer reads require primary-only reads
	// even through an opaque wrapper embedding *FailoverBackend, failing closed
	// on primary error instead of falling over to mirror.
	t.Run("gc_rollback_pointer_primary_only_fails_closed", func(t *testing.T) {
		rbErr := errors.New("primary rollback read failed")
		primary := &errOnGetPrimaryBackend{MemoryBackend: NewMemoryBackend(), failKey: "ns/pfx/rollback.json", failErr: rbErr}
		mirror := NewMemoryBackend()
		fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		w := &krFailover6547792485{FailoverBackend: fb, prefix: "ns/"}
		m1 := &SnapshotManifest{
			SchemaVersion: SnapshotManifestSchemaVersion,
			SnapshotID:    "snap-gc-rb-1",
			MetaFile:      "snapshots/snap-gc-rb-1/meta.tar.zst",
			MetaSHA256:    sha256HexBytes([]byte("rb1")),
			MetaBytes:     int64(len("rb1")),
		}
		if _, err := PublishManifestConditional(ctx, w, "pfx", m1, ""); err != nil {
			t.Fatalf("seed manifest: %v", err)
		}
		// Even though mirror lacks rollback.json (returns ErrNotFound), GC must fail closed on primary error.
		if _, err := GarbageCollectRemote(ctx, w, "pfx", GCOptions{
			KeepRecentSnapshots: 1,
			RollbackPointerKey:  "rollback.json",
			DryRun:              true,
		}); !errors.Is(err, rbErr) {
			t.Fatalf("GC err=%v, want primary rollback error %v", err, rbErr)
		}
	})
}

type krHTTP6548249471 struct {
	*HTTPBackend
	prefix          string
	putIfAbsentHits int
}

func (w *krHTTP6548249471) Put(ctx context.Context, key string, data []byte, ct string) error {
	return w.HTTPBackend.Put(ctx, w.prefix+key, data, ct)
}
func (w *krHTTP6548249471) PutIfAbsent(ctx context.Context, key string, data []byte, ct string) (string, error) {
	w.putIfAbsentHits++
	return w.HTTPBackend.PutIfAbsent(ctx, w.prefix+key, data, ct)
}
func (w *krHTTP6548249471) PutIfMatch(ctx context.Context, key string, data []byte, ct, expectedETag string) (string, error) {
	return w.HTTPBackend.PutIfMatch(ctx, w.prefix+key, data, ct, expectedETag)
}
func (w *krHTTP6548249471) Get(ctx context.Context, key string) ([]byte, error) {
	return w.HTTPBackend.Get(ctx, w.prefix+key)
}
func (w *krHTTP6548249471) Stat(ctx context.Context, key string) (ObjectMeta, error) {
	return w.HTTPBackend.Stat(ctx, w.prefix+key)
}

type routedRangeOnlyWeakMetaBackend struct {
	inner      *MemoryBackend
	rangeCalls int
	fullCalls  int
}

func (b *routedRangeOnlyWeakMetaBackend) Put(ctx context.Context, key string, data []byte, ct string) error {
	return b.inner.Put(ctx, key, data, ct)
}
func (b *routedRangeOnlyWeakMetaBackend) Get(context.Context, string) ([]byte, error) {
	b.fullCalls++
	return nil, errors.ErrUnsupported
}
func (b *routedRangeOnlyWeakMetaBackend) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	return b.inner.GetRange(ctx, key, off, n)
}
func (b *routedRangeOnlyWeakMetaBackend) Stat(ctx context.Context, key string) (ObjectMeta, error) {
	meta, err := b.inner.Stat(ctx, key)
	if err == nil {
		meta.ETag = `W/"weak-head"`
	}
	return meta, err
}
func (b *routedRangeOnlyWeakMetaBackend) GetRangeVerifiedRouted(ctx context.Context, key string, off, n, expectedSize int64, expectedETag string) (RangeResponse, error) {
	b.rangeCalls++
	rr, err := b.inner.GetRangeVerified(ctx, key, off, n, expectedSize, expectedETag)
	if err == nil {
		rr.ETag = `W/"weak-range"`
	}
	return rr, err
}

func TestReview6548249471_UnifiedRoutingAndDigestOnly(t *testing.T) {
	ctx := context.Background()

	// 1. PRRT_kwDOWSOVKs7KG_67 + cross-file manifest.go:1734: opaque wrapper
	// embedding *HTTPBackend never uses promoted GetWithETag or
	// PutReaderIfAbsent.
	t.Run("embedded_http_skips_promoted_get_with_etag_and_streaming_put", func(t *testing.T) {
		var mu sync.Mutex
		objs := map[string][]byte{}
		etags := map[string]string{}
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			key := strings.TrimPrefix(r.URL.Path, "/")
			mu.Lock()
			defer mu.Unlock()
			switch r.Method {
			case http.MethodPut:
				body, _ := io.ReadAll(r.Body)
				objs[key] = body
				etags[key] = `"etag-` + sha256HexBytes(body)[:8] + `"`
				w.Header().Set("ETag", etags[key])
				w.WriteHeader(http.StatusCreated)
			case http.MethodHead:
				b, ok := objs[key]
				if !ok {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				w.Header().Set("Content-Length", fmt.Sprintf("%d", len(b)))
				w.Header().Set("ETag", etags[key])
				w.WriteHeader(http.StatusOK)
			case http.MethodGet:
				b, ok := objs[key]
				if !ok {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				w.Header().Set("Content-Length", fmt.Sprintf("%d", len(b)))
				w.Header().Set("ETag", etags[key])
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(b)
			default:
				w.WriteHeader(http.StatusMethodNotAllowed)
			}
		}))
		defer srv.Close()

		hb := NewHTTPBackend(srv.URL, srv.Client(), nil)
		w := &krHTTP6548249471{HTTPBackend: hb, prefix: "ns/"}
		if canUseUnroutedOptionalMethod(w, getWithETagBackendType) {
			t.Fatalf("expected canUseUnroutedOptionalMethod(krHTTP6548249471) == false")
		}
		if !canUseUnroutedOptionalMethod(hb, getWithETagBackendType) {
			t.Fatalf("expected canUseUnroutedOptionalMethod(*HTTPBackend) == true")
		}
		// Seed translated key and verify promoted HTTPBackend.GetWithETag is NOT called.
		ptrBytes := []byte("http-ns-ptr")
		if err := hb.Put(ctx, "ns/pfx/"+DefaultManifestFileName, ptrBytes, "application/json"); err != nil {
			t.Fatalf("seed translated: %v", err)
		}
		if err := hb.Put(ctx, "pfx/"+DefaultManifestFileName, []byte("wrong-untranslated"), "application/json"); err != nil {
			t.Fatalf("seed untranslated: %v", err)
		}
		if _, err := recoverCommittedPointerETagWithGetter(ctx, w, w, "pfx/"+DefaultManifestFileName, ptrBytes); !errors.Is(err, ErrConditionalPutMissingETag) {
			t.Fatalf("recover err=%v, want ErrConditionalPutMissingETag", err)
		}

		// StageIncrementalSnapshot must use overridden PutIfAbsent, not promoted PutReaderIfAbsent.
		localDir := t.TempDir()
		vlogDir := filepath.Join(localDir, "value_vlog")
		if err := os.MkdirAll(vlogDir, 0o755); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		if err := os.WriteFile(filepath.Join(localDir, "index.db"), []byte("idx-kr-http"), 0o644); err != nil {
			t.Fatalf("WriteFile index.db: %v", err)
		}
		if err := os.WriteFile(filepath.Join(vlogDir, "value-l255-000001.log"), []byte("seg-kr-http"), 0o644); err != nil {
			t.Fatalf("WriteFile seg: %v", err)
		}
		m, err := StageIncrementalSnapshot(ctx, nil, localDir, w, "pfx", nil, PublishOptions{
			SnapshotID:  "snap-kr-http",
			Concurrency: 1,
		})
		if err != nil {
			t.Fatalf("StageIncrementalSnapshot: %v", err)
		}
		if w.putIfAbsentHits == 0 {
			t.Fatalf("expected overridden PutIfAbsent to be called instead of promoted PutReaderIfAbsent")
		}
		mu.Lock()
		_, hasTranslated := objs["ns/pfx/"+m.RemoteSegments[0].ObjectKey]
		_, hasUntranslated := objs["pfx/"+m.RemoteSegments[0].ObjectKey]
		mu.Unlock()
		if !hasTranslated || hasUntranslated {
			t.Fatalf("hasTranslated=%v hasUntranslated=%v, want (true, false)", hasTranslated, hasUntranslated)
		}
	})

	// 2. Cross-file gc.go:763: every snapshot manifest read in GC uses
	// primary-only context and aborts with 0 deletions if primary fails even
	// when the mirror has a valid manifest for the same snapshot ID.
	t.Run("gc_snapshot_manifest_primary_only_aborts_zero_deletions", func(t *testing.T) {
		snapErr := errors.New("primary snapshot manifest unavailable")
		snapKey := "ns/pfx/snapshots/snap-old/manifest.json"
		primary := &errOnGetPrimaryBackend{MemoryBackend: NewMemoryBackend(), failKey: snapKey, failErr: snapErr}
		mirror := NewMemoryBackend()
		fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		w := &krFailoverRoutedGWE6547792485{krFailover6547792485: &krFailover6547792485{FailoverBackend: fb, prefix: "ns/"}}

		mOld := &SnapshotManifest{
			SchemaVersion: SnapshotManifestSchemaVersion,
			SnapshotID:    "snap-old",
			CreatedAtUTC:  time.Now().UTC().Add(-24 * time.Hour).Format(time.RFC3339),
			MetaFile:      "snapshots/snap-old/meta.tar.zst",
			MetaSHA256:    sha256HexBytes([]byte("old")),
			MetaBytes:     int64(len("old")),
		}
		mOldJSON, err := marshalManifestJSON(mOld)
		if err != nil {
			t.Fatalf("marshal mOld: %v", err)
		}
		// Seed old manifest on both primary (so List finds it) and mirror (valid).
		if err := primary.Put(ctx, snapKey, mOldJSON, "application/json"); err != nil {
			t.Fatalf("seed primary snap-old: %v", err)
		}
		if err := mirror.Put(ctx, snapKey, mOldJSON, "application/json"); err != nil {
			t.Fatalf("seed mirror snap-old: %v", err)
		}
		mLive := &SnapshotManifest{
			SchemaVersion: SnapshotManifestSchemaVersion,
			SnapshotID:    "snap-live",
			CreatedAtUTC:  time.Now().UTC().Format(time.RFC3339),
			MetaFile:      "snapshots/snap-live/meta.tar.zst",
			MetaSHA256:    sha256HexBytes([]byte("live")),
			MetaBytes:     int64(len("live")),
		}
		if _, err := PublishManifestConditional(ctx, w, "pfx", mLive, ""); err != nil {
			t.Fatalf("seed live: %v", err)
		}
		stats, err := GarbageCollectRemote(ctx, w, "pfx", GCOptions{
			KeepRecentSnapshots: 1,
			DryRun:              true,
		})
		if !errors.Is(err, snapErr) {
			t.Fatalf("GC err=%v, want primary snapshot manifest error %v", err, snapErr)
		}
		if stats.UnreferencedObjectsDeleted != 0 || stats.ExpiredManifestsDeleted != 0 {
			t.Fatalf("expected 0 deletions, got %+v", stats)
		}
	})

	// 3. PRRT_kwDOWSOVKs7KG_7D: digest-only metadata verification
	// (requireETag == false) succeeds via bounded routed range with a weak
	// ETag when no full-read capability is available.
	t.Run("digest_only_routed_range_allows_weak_etag", func(t *testing.T) {
		data := []byte("metadata-archive-digest-only-weak-range")
		sha := sha256HexBytes(data)
		mem := NewMemoryBackend()
		if err := mem.Put(ctx, "meta.tar.zst", data, "application/zstd"); err != nil {
			t.Fatalf("Put: %v", err)
		}
		b := &routedRangeOnlyWeakMetaBackend{inner: mem}
		gotETag, err := verifyExistingObjectSHA256Mode(withInventoryBoundedVerify(ctx, true), b, "meta.tar.zst", int64(len(data)), sha, ObjectMeta{}, false, false)
		if err != nil {
			t.Fatalf("digest-only metadata verify failed: %v", err)
		}
		if gotETag != "" || b.rangeCalls != 1 || b.fullCalls != 0 {
			t.Fatalf("gotETag=%q rangeCalls=%d fullCalls=%d, want (\"\", 1, 0)", gotETag, b.rangeCalls, b.fullCalls)
		}
	})
}

type baseEmbeddedExplicitGWEBackend struct {
	Backend
	inner          *MemoryBackend
	prefix         string
	omitPutETag    atomic.Bool
	getWithETagHit atomic.Int64
	putIfMatchHit  atomic.Int64
}

func (b *baseEmbeddedExplicitGWEBackend) k(key string) string { return b.prefix + key }

func (b *baseEmbeddedExplicitGWEBackend) Get(ctx context.Context, key string) ([]byte, error) {
	return b.inner.Get(ctx, b.k(key))
}

func (b *baseEmbeddedExplicitGWEBackend) Stat(ctx context.Context, key string) (ObjectMeta, error) {
	return b.inner.Stat(ctx, b.k(key))
}

func (b *baseEmbeddedExplicitGWEBackend) Put(ctx context.Context, key string, data []byte, contentType string) error {
	return b.inner.Put(ctx, b.k(key), data, contentType)
}

func (b *baseEmbeddedExplicitGWEBackend) Delete(ctx context.Context, key string) error {
	return b.inner.Delete(ctx, b.k(key))
}

func (b *baseEmbeddedExplicitGWEBackend) List(ctx context.Context, prefix, cursor string, limit int) (ListPage, error) {
	page, err := b.inner.List(ctx, b.k(prefix), cursor, limit)
	if err != nil {
		return ListPage{}, err
	}
	for i := range page.Objects {
		page.Objects[i].Key = strings.TrimPrefix(page.Objects[i].Key, b.prefix)
	}
	return page, nil
}

func (b *baseEmbeddedExplicitGWEBackend) GetWithETag(ctx context.Context, key string) ([]byte, string, error) {
	b.getWithETagHit.Add(1)
	return b.inner.GetWithETag(ctx, b.k(key))
}

func (b *baseEmbeddedExplicitGWEBackend) PutIfAbsent(ctx context.Context, key string, data []byte, contentType string) (string, error) {
	etag, err := b.inner.PutIfAbsent(ctx, b.k(key), data, contentType)
	if err == nil && b.omitPutETag.Load() {
		return "", ErrConditionalPutMissingETag
	}
	return etag, err
}

func (b *baseEmbeddedExplicitGWEBackend) PutIfMatch(ctx context.Context, key string, data []byte, contentType, expectedETag string) (string, error) {
	b.putIfMatchHit.Add(1)
	etag, err := b.inner.PutIfMatch(ctx, b.k(key), data, contentType, expectedETag)
	if err == nil && b.omitPutETag.Load() {
		return "", ErrConditionalPutMissingETag
	}
	return etag, err
}

func TestCanUseUnroutedOptionalMethod_BaseBackendEmbedding(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryBackend()
	w := &baseEmbeddedExplicitGWEBackend{
		Backend: mem,
		inner:   mem,
		prefix:  "ns/",
	}
	if !canUseUnroutedOptionalMethod(w, getWithETagBackendType) {
		t.Fatalf("expected wrapper embedding base Backend with explicit GetWithETag to be allowed")
	}

	m := &SnapshotManifest{
		SchemaVersion: SnapshotManifestSchemaVersion,
		SnapshotID:    "snap-base-embed",
		CreatedAtUTC:  time.Now().UTC().Format(time.RFC3339),
		MetaFile:      "snapshots/snap-base-embed/meta.tar.zst",
		MetaSHA256:    sha256HexBytes([]byte("meta")),
		MetaBytes:     int64(len("meta")),
	}
	// Seed a missing-ETag conditional put so PublishManifestConditional must
	// recover the committed ETag via w.GetWithETag at the translated key.
	w.omitPutETag.Store(true)
	gotETag, err := PublishManifestConditional(ctx, w, "pfx", m, "")
	if err != nil {
		t.Fatalf("PublishManifestConditional: %v", err)
	}
	if gotETag == "" {
		t.Fatalf("expected recovered strong ETag")
	}
	if w.getWithETagHit.Load() == 0 {
		t.Fatalf("expected explicit GetWithETag to be invoked")
	}
	w.omitPutETag.Store(false)

	// Fenced GC must also succeed using w's explicit GetWithETag and PutIfMatch.
	if _, err := GarbageCollectRemote(ctx, w, "pfx", GCOptions{
		KeepRecentSnapshots: 1,
		DryRun:              false,
	}); err != nil {
		t.Fatalf("GarbageCollectRemote fenced: %v", err)
	}
	if w.putIfMatchHit.Load() == 0 {
		t.Fatalf("expected fenced GC to invoke PutIfMatch")
	}
}

type digestOnlyMissingETagVRBackend struct {
	*MemoryBackend
	data          []byte
	errOnTagged   error
	fullReadCalls int
	rangeCalls    int
	seenETags     []string
}

func (b *digestOnlyMissingETagVRBackend) Get(_ context.Context, _ string) ([]byte, error) {
	b.fullReadCalls++
	return append([]byte(nil), b.data...), nil
}

func (b *digestOnlyMissingETagVRBackend) GetWithETag(_ context.Context, _ string) ([]byte, string, error) {
	b.fullReadCalls++
	return append([]byte(nil), b.data...), `"full-strong"`, nil
}

func (b *digestOnlyMissingETagVRBackend) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return b.GetWithETag(ctx, key)
}

func (b *digestOnlyMissingETagVRBackend) GetRangeVerified(_ context.Context, _ string, offset, length, expectedSize int64, expectedETag string) (RangeResponse, error) {
	b.rangeCalls++
	b.seenETags = append(b.seenETags, expectedETag)
	if offset == 0 && expectedETag != "" && b.errOnTagged != nil {
		return RangeResponse{}, b.errOnTagged
	}
	end := offset + length
	if end > int64(len(b.data)) {
		end = int64(len(b.data))
	}
	return RangeResponse{
		Data:      append([]byte(nil), b.data[offset:end]...),
		TotalSize: int64(len(b.data)),
		ETag:      "",
	}, nil
}

func TestVerifyExistingObjectWithRangeSHA256_DigestOnlyMissingETagRetry(t *testing.T) {
	ctx := context.Background()
	data := bytes.Repeat([]byte("m"), int(verifyObjectChunkBytes)+16)
	sha := sha256HexBytes(data)

	t.Run("single_chunk_digest_only_retries_untagged", func(t *testing.T) {
		small := bytes.Repeat([]byte("s"), 64)
		smallSHA := sha256HexBytes(small)
		b := &digestOnlyMissingETagVRBackend{
			MemoryBackend: NewMemoryBackend(),
			data:          small,
			errOnTagged:   rangehttp.ErrMissingETag,
		}
		gotETag, err := verifyExistingObjectWithRangeSHA256(ctx, b, b, "meta.tar.zst", int64(len(small)), smallSHA, ObjectMeta{
			Size: int64(len(small)),
			ETag: `"head-strong"`,
		}, false)
		if err != nil {
			t.Fatalf("verify failed: %v", err)
		}
		if gotETag != "" {
			t.Fatalf("gotETag=%q, want empty after untagged retry", gotETag)
		}
		if b.fullReadCalls != 0 {
			t.Fatalf("fullReadCalls=%d, want 0", b.fullReadCalls)
		}
		wantSeen := []string{`"head-strong"`, ""}
		if len(b.seenETags) != len(wantSeen) || b.seenETags[0] != wantSeen[0] || b.seenETags[1] != wantSeen[1] {
			t.Fatalf("seenETags=%v, want %v", b.seenETags, wantSeen)
		}
	})

	t.Run("multi_chunk_digest_only_does_not_stitch_untagged", func(t *testing.T) {
		b := &digestOnlyMissingETagVRBackend{
			MemoryBackend: NewMemoryBackend(),
			data:          data,
			errOnTagged:   rangehttp.ErrMissingETag,
		}
		gotETag, err := verifyExistingObjectWithRangeSHA256(ctx, b, b, "meta.tar.zst", int64(len(data)), sha, ObjectMeta{
			Size: int64(len(data)),
			ETag: `"head-strong"`,
		}, false)
		if err != nil {
			t.Fatalf("verify multi-chunk fallback failed: %v", err)
		}
		if gotETag != `"full-strong"` || b.fullReadCalls != 1 || b.rangeCalls != 1 {
			t.Fatalf("gotETag=%q fullReadCalls=%d rangeCalls=%d, want (\"full-strong\", 1, 1)", gotETag, b.fullReadCalls, b.rangeCalls)
		}
	})

	t.Run("genuine_stale_mismatch_not_retried", func(t *testing.T) {
		b := &digestOnlyMissingETagVRBackend{
			MemoryBackend: NewMemoryBackend(),
			data:          data,
			errOnTagged:   ErrRemoteSnapshotStale,
		}
		if _, err := verifyExistingObjectWithRangeSHA256(ctx, b, b, "meta.tar.zst", int64(len(data)), sha, ObjectMeta{
			Size: int64(len(data)),
			ETag: `"head-strong"`,
		}, false); !errors.Is(err, ErrPreconditionFailed) {
			t.Fatalf("err=%v, want ErrPreconditionFailed", err)
		}
		if b.rangeCalls != 1 {
			t.Fatalf("rangeCalls=%d, want 1 (must not retry genuine validator mismatch)", b.rangeCalls)
		}
	})

	t.Run("require_etag_falls_back_to_full_read", func(t *testing.T) {
		b := &digestOnlyMissingETagVRBackend{
			MemoryBackend: NewMemoryBackend(),
			data:          data,
			errOnTagged:   rangehttp.ErrMissingETag,
		}
		gotETag, err := verifyExistingObjectWithRangeSHA256(ctx, b, b, "seg.log", int64(len(data)), sha, ObjectMeta{
			Size: int64(len(data)),
			ETag: `"head-strong"`,
		}, true)
		if err != nil {
			t.Fatalf("verify requireETag failed: %v", err)
		}
		if gotETag != `"full-strong"` || b.fullReadCalls != 1 || b.rangeCalls != 1 {
			t.Fatalf("gotETag=%q fullReadCalls=%d rangeCalls=%d, want (\"full-strong\", 1, 1)", gotETag, b.fullReadCalls, b.rangeCalls)
		}
	})
}

type krHTTPRoutedVRWrapper struct {
	*HTTPBackend
	prefix      string
	routedCalls atomic.Int64
	getRngCalls atomic.Int64
}

func (w *krHTTPRoutedVRWrapper) k(key string) string { return w.prefix + key }

func (w *krHTTPRoutedVRWrapper) Get(ctx context.Context, key string) ([]byte, error) {
	return w.HTTPBackend.Get(ctx, w.k(key))
}

func (w *krHTTPRoutedVRWrapper) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	w.getRngCalls.Add(1)
	return w.HTTPBackend.GetRange(ctx, w.k(key), offset, length)
}

func (w *krHTTPRoutedVRWrapper) Stat(ctx context.Context, key string) (ObjectMeta, error) {
	return w.HTTPBackend.Stat(ctx, w.k(key))
}

func (w *krHTTPRoutedVRWrapper) Put(ctx context.Context, key string, data []byte, contentType string) error {
	return w.HTTPBackend.Put(ctx, w.k(key), data, contentType)
}

func (w *krHTTPRoutedVRWrapper) PutIfAbsent(ctx context.Context, key string, data []byte, contentType string) (string, error) {
	return w.HTTPBackend.PutIfAbsent(ctx, w.k(key), data, contentType)
}

type krHTTPRoutedVROnly struct {
	*krHTTPRoutedVRWrapper
}

func (w *krHTTPRoutedVROnly) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (RangeResponse, error) {
	w.routedCalls.Add(1)
	return w.HTTPBackend.GetRangeVerified(ctx, w.k(key), offset, length, expectedSize, expectedETag)
}

func TestCachedRangeReaderAt_RoutedVerifiedRangeEmbeddingHTTP(t *testing.T) {
	ctx := context.Background()
	var (
		mu   sync.Mutex
		objs = map[string][]byte{}
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/")
		switch r.Method {
		case http.MethodPut:
			b, err := io.ReadAll(r.Body)
			if err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			mu.Lock()
			objs[key] = b
			mu.Unlock()
			w.Header().Set("ETag", `"`+sha256HexBytes(b)+`"`)
			w.WriteHeader(http.StatusCreated)
		case http.MethodHead:
			mu.Lock()
			b, ok := objs[key]
			mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("ETag", `"`+sha256HexBytes(b)+`"`)
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(b)))
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			mu.Lock()
			b, ok := objs[key]
			mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("ETag", `"`+sha256HexBytes(b)+`"`)
			if rng := r.Header.Get("Range"); strings.HasPrefix(rng, "bytes=") {
				var start, end int64
				if _, err := fmt.Sscanf(rng, "bytes=%d-%d", &start, &end); err == nil && start >= 0 && end >= start && start < int64(len(b)) {
					if end >= int64(len(b)) {
						end = int64(len(b)) - 1
					}
					slice := b[start : end+1]
					w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(b)))
					w.Header().Set("Content-Length", fmt.Sprintf("%d", len(slice)))
					w.WriteHeader(http.StatusPartialContent)
					_, _ = w.Write(slice)
					return
				}
			}
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(b)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(b)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	hb := NewHTTPBackend(srv.URL, srv.Client(), nil)
	baseWrap := &krHTTPRoutedVRWrapper{HTTPBackend: hb, prefix: "ns/"}
	routedWrap := &krHTTPRoutedVROnly{krHTTPRoutedVRWrapper: baseWrap}

	segData := []byte("translated-routed-range-segment-data")
	segSHA := sha256HexBytes(segData)
	localDir := t.TempDir()
	vlogDir := filepath.Join(localDir, "value_vlog")
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(localDir, "index.db"), []byte("idx-rr"), 0o644); err != nil {
		t.Fatalf("WriteFile index.db: %v", err)
	}
	if err := os.WriteFile(filepath.Join(vlogDir, "value-l255-000001.log"), segData, 0o644); err != nil {
		t.Fatalf("WriteFile seg: %v", err)
	}

	m, err := StageIncrementalSnapshot(ctx, nil, localDir, routedWrap, "pfx", nil, PublishOptions{
		SnapshotID:  "snap-rr-http",
		Concurrency: 1,
	})
	if err != nil {
		t.Fatalf("StageIncrementalSnapshot: %v", err)
	}
	objKey := "pfx/" + m.RemoteSegments[0].ObjectKey
	// Plant different data at the untranslated key so any routing bypass fails loudly.
	mu.Lock()
	objs[objKey] = bytes.Repeat([]byte("Z"), len(segData))
	mu.Unlock()

	reader, err := NewCachedRangeReaderAt(routedWrap, objKey, segSHA, int64(len(segData)), RangeReaderOptions{
		ETag:    m.RemoteSegments[0].ETag,
		Context: ctx,
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt routed: %v", err)
	}
	got := make([]byte, len(segData))
	if _, err := reader.ReadAt(got, 0); err != nil {
		t.Fatalf("ReadAt routed: %v", err)
	}
	_ = reader.Close()
	if !bytes.Equal(got, segData) {
		t.Fatalf("routed ReadAt=%q, want %q", got, segData)
	}
	if routedWrap.routedCalls.Load() == 0 {
		t.Fatalf("expected GetRangeVerifiedRouted to be invoked")
	}

	// Opaque wrapper embedding *HTTPBackend without GetRangeVerifiedRouted does
	// not expose a routing-safe verified-range method, so it must fall back to
	// overridden GetRange (never promoted HTTPBackend.GetRangeVerified) even
	// when opened with a manifest ETag.
	pinnedFallbackReader, err := NewCachedRangeReaderAt(baseWrap, objKey, segSHA, int64(len(segData)), RangeReaderOptions{
		ETag:    m.RemoteSegments[0].ETag,
		Context: ctx,
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt pinned fallback: %v", err)
	}
	gotPinnedFB := make([]byte, len(segData))
	if _, err := pinnedFallbackReader.ReadAt(gotPinnedFB, 0); err != nil {
		t.Fatalf("pinned fallback ReadAt: %v", err)
	}
	_ = pinnedFallbackReader.Close()
	if !bytes.Equal(gotPinnedFB, segData) {
		t.Fatalf("pinned fallback ReadAt=%q, want %q", gotPinnedFB, segData)
	}
	if baseWrap.getRngCalls.Load() == 0 {
		t.Fatalf("expected overridden GetRange fallback to be invoked for pinned opaque wrapper")
	}

	// Without a pinned ETag, the unverified wrapper also falls back to
	// overridden GetRange (never promoted HTTPBackend.GetRangeVerified).
	prevGetRng := baseWrap.getRngCalls.Load()
	fallbackReader, err := NewCachedRangeReaderAt(baseWrap, objKey, segSHA, int64(len(segData)), RangeReaderOptions{
		Context: ctx,
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt fallback: %v", err)
	}
	gotFB := make([]byte, len(segData))
	if _, err := fallbackReader.ReadAt(gotFB, 0); err != nil {
		t.Fatalf("ReadAt fallback: %v", err)
	}
	_ = fallbackReader.Close()
	if !bytes.Equal(gotFB, segData) {
		t.Fatalf("fallback ReadAt=%q, want %q", gotFB, segData)
	}
	if baseWrap.getRngCalls.Load() <= prevGetRng {
		t.Fatalf("expected overridden GetRange fallback to be invoked")
	}
}

type selfVerifyingEmbeddedMemWrapper struct {
	*MemoryBackend
	prefix    string
	gvCalls   atomic.Int64
	staleOnce bool
}

func (w *selfVerifyingEmbeddedMemWrapper) SelfVerifiesRange() bool { return true }

func (w *selfVerifyingEmbeddedMemWrapper) GetRangeVerified(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (RangeResponse, error) {
	w.gvCalls.Add(1)
	if w.staleOnce && expectedETag != "" {
		return RangeResponse{}, fmt.Errorf("%w: etag mismatch", ErrRemoteSnapshotStale)
	}
	return w.MemoryBackend.GetRangeVerified(ctx, w.prefix+key, offset, length, expectedSize, expectedETag)
}

func TestCachedRangeReaderAt_SelfVerifyingRejectsStaleETag(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryBackend()
	data := []byte("self-verifying-stale-etag-payload")
	sha := sha256HexBytes(data)
	if err := mem.Put(ctx, "ns/obj.bin", data, "application/octet-stream"); err != nil {
		t.Fatalf("Put translated: %v", err)
	}
	if err := mem.Put(ctx, "obj.bin", bytes.Repeat([]byte("X"), len(data)), "application/octet-stream"); err != nil {
		t.Fatalf("Put untranslated: %v", err)
	}
	w := &selfVerifyingEmbeddedMemWrapper{MemoryBackend: mem, prefix: "ns/", staleOnce: true}
	r, err := NewCachedRangeReaderAt(w, "obj.bin", sha, int64(len(data)), RangeReaderOptions{
		ETag:    `"stale-etag"`,
		Context: ctx,
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt: %v", err)
	}
	defer func() { _ = r.Close() }()
	buf := make([]byte, len(data))
	if _, err := r.ReadAt(buf, 0); !errors.Is(err, ErrRemoteSnapshotStale) {
		t.Fatalf("ReadAt err=%v, want ErrRemoteSnapshotStale", err)
	}
	if w.gvCalls.Load() != 1 {
		t.Fatalf("gvCalls=%d, want 1", w.gvCalls.Load())
	}
}

type routedVerifiedThenUnsupportedBackend struct {
	data           []byte
	failOffset     int64
	getRangeCalls  atomic.Int64
	routedVRCcalls atomic.Int64
}

func (b *routedVerifiedThenUnsupportedBackend) Put(context.Context, string, []byte, string) error {
	return errors.ErrUnsupported
}
func (b *routedVerifiedThenUnsupportedBackend) Get(_ context.Context, _ string) ([]byte, error) {
	return append([]byte(nil), b.data...), nil
}
func (b *routedVerifiedThenUnsupportedBackend) Stat(_ context.Context, _ string) (ObjectMeta, error) {
	return ObjectMeta{Size: int64(len(b.data)), ETag: `"v1"`}, nil
}
func (b *routedVerifiedThenUnsupportedBackend) GetRange(_ context.Context, _ string, offset, length int64) ([]byte, error) {
	b.getRangeCalls.Add(1)
	return append([]byte(nil), b.data[offset:offset+length]...), nil
}
func (b *routedVerifiedThenUnsupportedBackend) GetRangeVerifiedRouted(_ context.Context, _ string, offset, length, expectedSize int64, _ string) (RangeResponse, error) {
	b.routedVRCcalls.Add(1)
	if offset >= b.failOffset {
		return RangeResponse{}, errors.ErrUnsupported
	}
	return RangeResponse{
		Data:      append([]byte(nil), b.data[offset:offset+length]...),
		TotalSize: expectedSize,
		ETag:      `"v1"`,
	}, nil
}

func TestCachedRangeReaderAt_NoUnverifiedFallbackAfterVerifiedRead(t *testing.T) {
	ctx := context.Background()
	const blockSize = 64 << 10
	data := make([]byte, 2*blockSize)
	copy(data[:blockSize], bytes.Repeat([]byte("A"), blockSize))
	copy(data[blockSize:], bytes.Repeat([]byte("B"), blockSize))
	sha := sha256HexBytes(data)

	b := &routedVerifiedThenUnsupportedBackend{data: data, failOffset: blockSize}
	r, err := NewCachedRangeReaderAt(b, "seg.log", sha, int64(len(data)), RangeReaderOptions{
		BlockSize: blockSize,
		Context:   ctx,
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt: %v", err)
	}
	defer func() { _ = r.Close() }()

	// Block 0 succeeds via routed verified read and sets hasVerifiedRead = true.
	buf0 := make([]byte, 16)
	if _, err := r.ReadAt(buf0, 0); err != nil {
		t.Fatalf("ReadAt block 0: %v", err)
	}
	// Block 1 returns ErrUnsupported from routed verified read: must NOT fall
	// back to unverified GetRange and must NOT cache an unverified block.
	buf1 := make([]byte, 16)
	if _, err := r.ReadAt(buf1, blockSize); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("ReadAt block 1 err=%v, want ErrUnsupported", err)
	}
	if _, err := r.ReadAt(buf1, blockSize); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("repeat ReadAt block 1 err=%v, want ErrUnsupported (must not have cached unverified block)", err)
	}
	if b.getRangeCalls.Load() != 0 {
		t.Fatalf("getRangeCalls=%d, want 0", b.getRangeCalls.Load())
	}
}

type foKeyRewriteMem struct {
	*MemoryBackend
	prefix      string
	statCalls   atomic.Int64
	getRngCalls atomic.Int64
}

func (w *foKeyRewriteMem) Get(ctx context.Context, key string) ([]byte, error) {
	return w.MemoryBackend.Get(ctx, w.prefix+key)
}
func (w *foKeyRewriteMem) Stat(ctx context.Context, key string) (ObjectMeta, error) {
	w.statCalls.Add(1)
	return w.MemoryBackend.Stat(ctx, w.prefix+key)
}
func (w *foKeyRewriteMem) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	w.getRngCalls.Add(1)
	return w.MemoryBackend.GetRange(ctx, w.prefix+key, offset, length)
}

type foKeyRewriteMemRouted struct {
	*foKeyRewriteMem
	routedCalls atomic.Int64
}

func (w *foKeyRewriteMemRouted) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (RangeResponse, error) {
	w.routedCalls.Add(1)
	return w.MemoryBackend.GetRangeVerified(ctx, w.prefix+key, offset, length, expectedSize, expectedETag)
}

func TestFailoverBackend_ReadRangeVerifiedPreservesKeyRouting(t *testing.T) {
	ctx := context.Background()
	want := []byte("translated-failover-bytes")
	wrong := []byte("UNTRANSLATED-WRONG-BYTES!")

	seed := func(t *testing.T) (*MemoryBackend, *MemoryBackend) {
		t.Helper()
		mem := NewMemoryBackend()
		if err := mem.Put(ctx, "ns/obj.bin", want, "application/octet-stream"); err != nil {
			t.Fatalf("seed translated: %v", err)
		}
		if err := mem.Put(ctx, "obj.bin", wrong, "application/octet-stream"); err != nil {
			t.Fatalf("seed untranslated: %v", err)
		}
		return mem, NewMemoryBackend()
	}

	t.Run("routed_verified_preferred", func(t *testing.T) {
		mem, mirror := seed(t)
		primary := &foKeyRewriteMemRouted{foKeyRewriteMem: &foKeyRewriteMem{MemoryBackend: mem, prefix: "ns/"}}
		fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		resp, err := fb.GetRangeVerified(ctx, "obj.bin", 0, int64(len(want)), int64(len(want)), "")
		if err != nil {
			t.Fatalf("GetRangeVerified: %v", err)
		}
		if !bytes.Equal(resp.Data, want) || primary.routedCalls.Load() != 1 {
			t.Fatalf("data=%q routedCalls=%d, want (%q, 1)", resp.Data, primary.routedCalls.Load(), want)
		}
	})

	t.Run("opaque_wrapper_returns_unsupported_no_stat_getrange_downgrade", func(t *testing.T) {
		mem, _ := seed(t)
		nonVRMirror := &plainNoVRFOBackend{inner: NewMemoryBackend()}
		primary := &foKeyRewriteMem{MemoryBackend: mem, prefix: "ns/"}
		fb, err := NewFailoverBackend(primary, nonVRMirror, FailoverOptions{})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		if _, err := fb.GetRangeVerified(ctx, "obj.bin", 0, int64(len(want)), int64(len(want)), `"v1"`); !errors.Is(err, errors.ErrUnsupported) {
			t.Fatalf("GetRangeVerified err=%v, want ErrUnsupported", err)
		}
		if primary.statCalls.Load() != 0 || primary.getRngCalls.Load() != 0 {
			t.Fatalf("statCalls=%d getRngCalls=%d, want (0, 0)", primary.statCalls.Load(), primary.getRngCalls.Load())
		}
	})

	t.Run("plain_primary_uses_verified_mirror", func(t *testing.T) {
		mirrorBytes := []byte("verified-mirror-bytes-ok!")
		mirror := NewMemoryBackend()
		if err := mirror.Put(ctx, "obj.bin", mirrorBytes, "application/octet-stream"); err != nil {
			t.Fatalf("seed mirror: %v", err)
		}
		plainPrimary := &plainNoVRFOBackend{inner: NewMemoryBackend()}
		fb, err := NewFailoverBackend(plainPrimary, mirror, FailoverOptions{FallbackOnNotFound: true})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		// Normal read with FallbackOnNotFound falls back to verified mirror
		// without stripping safety, returns empty ETag, and does not trip the
		// circuit breaker.
		resp, err := fb.GetRangeVerified(ctx, "obj.bin", 0, int64(len(mirrorBytes)), int64(len(mirrorBytes)), `"v1"`)
		if err != nil {
			t.Fatalf("GetRangeVerified via verified mirror: %v", err)
		}
		if !bytes.Equal(resp.Data, mirrorBytes) || resp.ETag != "" {
			t.Fatalf("resp=(%q, %q), want (%q, \"\")", resp.Data, resp.ETag, mirrorBytes)
		}
		if got := fb.Stats().FallbackReads; got != 1 || fb.consecutiveFailures != 0 {
			t.Fatalf("FallbackReads=%d consecutiveFailures=%d, want (1, 0)", got, fb.consecutiveFailures)
		}
		// Primary-only read must still return ErrUnsupported without hitting mirror.
		if _, err := fb.GetRangeVerified(withPrimaryOnlyReads(ctx), "obj.bin", 0, int64(len(mirrorBytes)), int64(len(mirrorBytes)), `"v1"`); !errors.Is(err, errors.ErrUnsupported) {
			t.Fatalf("primary-only GetRangeVerified err=%v, want ErrUnsupported", err)
		}
	})

	t.Run("plain_primary_respects_no_fallback_on_not_found", func(t *testing.T) {
		mirrorBytes := []byte("mirror-only-object-bytes!")
		mirror := NewMemoryBackend()
		if err := mirror.Put(ctx, "mirror-only.bin", mirrorBytes, "application/octet-stream"); err != nil {
			t.Fatalf("seed mirror: %v", err)
		}
		plainPrimary := &plainNoVRFOBackend{inner: NewMemoryBackend()}
		fb, err := NewFailoverBackend(plainPrimary, mirror, FailoverOptions{FallbackOnNotFound: false})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		if _, err := fb.GetRangeVerified(ctx, "mirror-only.bin", 0, int64(len(mirrorBytes)), int64(len(mirrorBytes)), `"v1"`); !errors.Is(err, errors.ErrUnsupported) {
			t.Fatalf("GetRangeVerified err=%v, want ErrUnsupported", err)
		}
		if got := fb.Stats().FallbackReads; got != 0 || fb.consecutiveFailures != 0 {
			t.Fatalf("FallbackReads=%d consecutiveFailures=%d, want (0, 0)", got, fb.consecutiveFailures)
		}
	})

	t.Run("self_verifying_wrapper_allowed", func(t *testing.T) {
		mem, mirror := seed(t)
		primary := &selfVerifyingEmbeddedMemWrapper{MemoryBackend: mem, prefix: "ns/"}
		fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		resp, err := fb.GetRangeVerified(ctx, "obj.bin", 0, int64(len(want)), int64(len(want)), "")
		if err != nil {
			t.Fatalf("GetRangeVerified: %v", err)
		}
		if !bytes.Equal(resp.Data, want) || primary.gvCalls.Load() != 1 {
			t.Fatalf("data=%q gvCalls=%d, want (%q, 1)", resp.Data, primary.gvCalls.Load(), want)
		}
	})
}

func TestCachedRangeReaderAt_PinnedETagRejectsRawFallback(t *testing.T) {
	ctx := context.Background()
	data := bytes.Repeat([]byte("P"), 64<<10)
	b := &routedVerifiedThenUnsupportedBackend{data: data, failOffset: 0}
	r, err := NewCachedRangeReaderAt(b, "seg.log", sha256HexBytes(data), int64(len(data)), RangeReaderOptions{
		ETag:    `"pinned-v1"`,
		Context: ctx,
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt: %v", err)
	}
	defer func() { _ = r.Close() }()
	if _, err := r.ReadAt(make([]byte, 16), 0); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("ReadAt err=%v, want ErrUnsupported", err)
	}
	if b.getRangeCalls.Load() != 0 {
		t.Fatalf("getRangeCalls=%d, want 0 for pinned snapshot", b.getRangeCalls.Load())
	}
}

type racingRawVerifiedBackend struct {
	data         []byte
	rawEntered   chan struct{}
	releaseRaw   chan struct{}
	rawOnce      sync.Once
	getRangeHits atomic.Int64
}

func (b *racingRawVerifiedBackend) Put(context.Context, string, []byte, string) error {
	return errors.ErrUnsupported
}
func (b *racingRawVerifiedBackend) Get(_ context.Context, _ string) ([]byte, error) {
	return append([]byte(nil), b.data...), nil
}
func (b *racingRawVerifiedBackend) Stat(_ context.Context, _ string) (ObjectMeta, error) {
	return ObjectMeta{Size: int64(len(b.data))}, nil
}
func (b *racingRawVerifiedBackend) GetRange(_ context.Context, _ string, offset, length int64) ([]byte, error) {
	b.getRangeHits.Add(1)
	b.rawOnce.Do(func() { close(b.rawEntered) })
	<-b.releaseRaw
	// Return poisoned bytes that must never reach the cache or caller buffer.
	return bytes.Repeat([]byte("Z"), int(length)), nil
}
func (b *racingRawVerifiedBackend) GetRangeVerifiedRouted(_ context.Context, _ string, offset, length, expectedSize int64, _ string) (RangeResponse, error) {
	if offset > 0 {
		return RangeResponse{}, errors.ErrUnsupported
	}
	// Wait until the raw span is already in flight before establishing verification.
	<-b.rawEntered
	return RangeResponse{
		Data:      append([]byte(nil), b.data[offset:offset+length]...),
		TotalSize: expectedSize,
		ETag:      `"v1"`,
	}, nil
}

func TestCachedRangeReaderAt_ConcurrentRawBlockedByVerifiedRead(t *testing.T) {
	ctx := context.Background()
	const blockSize = 64 << 10
	data := make([]byte, 2*blockSize)
	copy(data[:blockSize], bytes.Repeat([]byte("A"), blockSize))
	copy(data[blockSize:], bytes.Repeat([]byte("B"), blockSize))

	b := &racingRawVerifiedBackend{
		data:       data,
		rawEntered: make(chan struct{}),
		releaseRaw: make(chan struct{}),
	}
	r, err := NewCachedRangeReaderAt(b, "seg.log", sha256HexBytes(data), int64(len(data)), RangeReaderOptions{
		BlockSize:           blockSize,
		PrefetchConcurrency: 2,
		Context:             ctx,
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt: %v", err)
	}
	defer func() { _ = r.Close() }()

	dst0 := make([]byte, 16)
	dst1 := make([]byte, 16)
	errCh := make(chan error, 1)
	go func() {
		errCh <- r.ReadRanges(ctx, []int64{0, blockSize}, []int64{16, 16}, [][]byte{dst0, dst1})
	}()

	// Wait until span 1 is inside raw GetRange, let span 0 return verified
	// bytes and latch hasVerifiedRead/etag, then release span 1.
	<-b.rawEntered
	time.Sleep(50 * time.Millisecond)
	close(b.releaseRaw)

	if err := <-errCh; !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("ReadRanges err=%v, want ErrUnsupported", err)
	}
	if bytes.Contains(dst1, []byte("Z")) {
		t.Fatalf("poisoned unverified bytes leaked into caller buffer: %q", dst1)
	}
	// Repeating ReadAt on block 1 must also fail (no poisoned block cached).
	retry := make([]byte, 16)
	if _, err := r.ReadAt(retry, blockSize); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("repeat ReadAt block 1 err=%v, want ErrUnsupported", err)
	}
	if bytes.Contains(retry, []byte("Z")) {
		t.Fatalf("poisoned unverified bytes leaked into cache: %q", retry)
	}
}

type plainNoVRFOBackend struct {
	inner *MemoryBackend
}

func (b *plainNoVRFOBackend) Put(ctx context.Context, key string, data []byte, contentType string) error {
	return b.inner.Put(ctx, key, data, contentType)
}
func (b *plainNoVRFOBackend) Get(ctx context.Context, key string) ([]byte, error) {
	return b.inner.Get(ctx, key)
}
func (b *plainNoVRFOBackend) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	return b.inner.GetRange(ctx, key, offset, length)
}
func (b *plainNoVRFOBackend) Stat(ctx context.Context, key string) (ObjectMeta, error) {
	return b.inner.Stat(ctx, key)
}

func TestCachedRangeReaderAt_PlainBackendWithPinnedETag(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryBackend()
	data := []byte("plain-backend-with-manifest-etag")
	if err := mem.Put(ctx, "seg.log", data, "application/octet-stream"); err != nil {
		t.Fatalf("Put: %v", err)
	}
	plain := &plainNoVRFOBackend{inner: mem}
	r, err := NewCachedRangeReaderAt(plain, "seg.log", sha256HexBytes(data), int64(len(data)), RangeReaderOptions{
		ETag:    `"manifest-etag"`,
		Context: ctx,
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt: %v", err)
	}
	defer func() { _ = r.Close() }()
	got := make([]byte, len(data))
	if _, err := r.ReadAt(got, 0); err != nil {
		t.Fatalf("ReadAt plain backend with manifest ETag: %v", err)
	}
	if !bytes.Equal(got, data) {
		t.Fatalf("got=%q, want %q", got, data)
	}
}

type rawThenVerifiedBackend struct {
	data []byte
}

func (b *rawThenVerifiedBackend) Put(context.Context, string, []byte, string) error {
	return errors.ErrUnsupported
}
func (b *rawThenVerifiedBackend) Get(_ context.Context, _ string) ([]byte, error) {
	return append([]byte(nil), b.data...), nil
}
func (b *rawThenVerifiedBackend) Stat(_ context.Context, _ string) (ObjectMeta, error) {
	return ObjectMeta{Size: int64(len(b.data))}, nil
}
func (b *rawThenVerifiedBackend) GetRange(_ context.Context, _ string, offset, length int64) ([]byte, error) {
	return append([]byte(nil), b.data[offset:offset+length]...), nil
}
func (b *rawThenVerifiedBackend) GetRangeVerifiedRouted(_ context.Context, _ string, offset, length, expectedSize int64, _ string) (RangeResponse, error) {
	if offset == 0 {
		return RangeResponse{}, errors.ErrUnsupported
	}
	return RangeResponse{
		Data:      append([]byte(nil), b.data[offset:offset+length]...),
		TotalSize: expectedSize,
		ETag:      `"v1"`,
	}, nil
}

func TestCachedRangeReaderAt_SequentialRawToVerifiedRejected(t *testing.T) {
	ctx := context.Background()
	const blockSize = 64 << 10
	data := make([]byte, 2*blockSize)
	copy(data[:blockSize], bytes.Repeat([]byte("A"), blockSize))
	copy(data[blockSize:], bytes.Repeat([]byte("B"), blockSize))

	b := &rawThenVerifiedBackend{data: data}
	r, err := NewCachedRangeReaderAt(b, "seg.log", sha256HexBytes(data), int64(len(data)), RangeReaderOptions{
		BlockSize: blockSize,
		Context:   ctx,
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt: %v", err)
	}
	defer func() { _ = r.Close() }()

	// Block 0 declines verified read and latches rangeModeRaw via GetRange.
	if _, err := r.ReadAt(make([]byte, 16), 0); err != nil {
		t.Fatalf("ReadAt block 0 raw: %v", err)
	}
	// Block 1 returns a verified response: must reject raw->verified transition.
	if _, err := r.ReadAt(make([]byte, 16), blockSize); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("ReadAt block 1 err=%v, want ErrUnsupported (no raw->verified switch)", err)
	}
}

type plainNoVRWithCondFO struct {
	*plainNoVRFOBackend
	getRngCalls atomic.Int64
}

func (b *plainNoVRWithCondFO) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	b.getRngCalls.Add(1)
	return b.plainNoVRFOBackend.GetRange(ctx, key, offset, length)
}
func (b *plainNoVRWithCondFO) PutIfAbsent(ctx context.Context, key string, data []byte, contentType string) (string, error) {
	return b.inner.PutIfAbsent(ctx, key, data, contentType)
}
func (b *plainNoVRWithCondFO) PutIfMatch(ctx context.Context, key string, data []byte, contentType, expectedETag string) (string, error) {
	return b.inner.PutIfMatch(ctx, key, data, contentType, expectedETag)
}

type explicitRoutedVROverBaseFailover struct {
	*FailoverBackend
	mem         *MemoryBackend
	routedCalls atomic.Int64
}

func (w *explicitRoutedVROverBaseFailover) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (RangeResponse, error) {
	w.routedCalls.Add(1)
	return w.mem.GetRangeVerified(ctx, key, offset, length, expectedSize, expectedETag)
}

func (w *explicitRoutedVROverBaseFailover) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.mem.GetWithETag(ctx, key)
}

func TestExplicitRoutedVROverBaseFailover_ReaderAndInventoryStaging(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryBackend()
	plainPrimary := &plainNoVRWithCondFO{plainNoVRFOBackend: &plainNoVRFOBackend{inner: mem}}
	plainMirror := &plainNoVRWithCondFO{plainNoVRFOBackend: &plainNoVRFOBackend{inner: NewMemoryBackend()}}
	fb, err := NewFailoverBackend(plainPrimary, plainMirror, FailoverOptions{})
	if err != nil {
		t.Fatalf("NewFailoverBackend: %v", err)
	}
	w := &explicitRoutedVROverBaseFailover{FailoverBackend: fb, mem: mem}

	idxData := []byte("idx-explicit-rvr-fo")
	idxSHA := sha256HexBytes(idxData)
	segData := []byte("explicit-routed-vr-over-base-failover-segment")
	segSHA := sha256HexBytes(segData)

	localDir := t.TempDir()
	vlogDir := filepath.Join(localDir, "value_vlog")
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(localDir, "index.db"), idxData, 0o644); err != nil {
		t.Fatalf("WriteFile index.db: %v", err)
	}
	if err := os.WriteFile(filepath.Join(vlogDir, "value-l255-000001.log"), segData, 0o644); err != nil {
		t.Fatalf("WriteFile seg: %v", err)
	}
	inv := &SnapshotInventory{
		SchemaVersion: SnapshotManifestSchemaVersion,
		Files: []SnapshotFile{
			{Path: "index.db", Bytes: int64(len(idxData)), SHA256: idxSHA},
			{Path: "value_vlog/value-l255-000001.log", Bytes: int64(len(segData)), SHA256: segSHA},
		},
	}

	// Inventory-backed staging must honor the explicit RoutedVerifiedRangeBackend
	// instead of rejecting via the embedded base-only *FailoverBackend.
	m, err := StageIncrementalSnapshot(ctx, nil, localDir, w, "pfx", nil, PublishOptions{
		SnapshotID:  "snap-explicit-rvr-fo",
		Inventory:   inv,
		Concurrency: 1,
	})
	if err != nil {
		t.Fatalf("StageIncrementalSnapshot: %v", err)
	}
	if len(m.RemoteSegments) != 1 || m.RemoteSegments[0].ETag == "" {
		t.Fatalf("RemoteSegments=%+v, want pinned ETag", m.RemoteSegments)
	}

	// Pinned CachedRangeReaderAt must invoke GetRangeVerifiedRouted and never raw GetRange.
	objKey := "pfx/" + m.RemoteSegments[0].ObjectKey
	r, err := NewCachedRangeReaderAt(w, objKey, segSHA, int64(len(segData)), RangeReaderOptions{
		ETag:    m.RemoteSegments[0].ETag,
		Context: ctx,
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt: %v", err)
	}
	defer func() { _ = r.Close() }()
	got := make([]byte, len(segData))
	if _, err := r.ReadAt(got, 0); err != nil {
		t.Fatalf("ReadAt: %v", err)
	}
	if !bytes.Equal(got, segData) {
		t.Fatalf("got=%q, want %q", got, segData)
	}
	if w.routedCalls.Load() == 0 {
		t.Fatalf("expected GetRangeVerifiedRouted to be invoked")
	}
	if plainPrimary.getRngCalls.Load() != 0 || plainMirror.getRngCalls.Load() != 0 {
		t.Fatalf("raw GetRange called: primary=%d mirror=%d, want (0, 0)", plainPrimary.getRngCalls.Load(), plainMirror.getRngCalls.Load())
	}
}

type failGetRangePlainBackend struct {
	data          []byte
	etag          string
	rangeErr      error
	statCalls     atomic.Int64
	getRangeCalls atomic.Int64
}

func (b *failGetRangePlainBackend) Put(context.Context, string, []byte, string) error {
	return errors.ErrUnsupported
}
func (b *failGetRangePlainBackend) Get(_ context.Context, _ string) ([]byte, error) {
	return append([]byte(nil), b.data...), nil
}
func (b *failGetRangePlainBackend) Stat(_ context.Context, _ string) (ObjectMeta, error) {
	b.statCalls.Add(1)
	return ObjectMeta{Size: int64(len(b.data)), ETag: b.etag}, nil
}
func (b *failGetRangePlainBackend) GetRange(_ context.Context, _ string, offset, length int64) ([]byte, error) {
	b.getRangeCalls.Add(1)
	if b.rangeErr != nil {
		return nil, b.rangeErr
	}
	if offset < 0 || length <= 0 || offset >= int64(len(b.data)) {
		return nil, ErrRemoteSnapshotStale
	}
	end := min(offset+length, int64(len(b.data)))
	return append([]byte(nil), b.data[offset:end]...), nil
}

type opaqueEmbeddedBaseFailover struct {
	*FailoverBackend
}

func (w *opaqueEmbeddedBaseFailover) Get(ctx context.Context, key string) ([]byte, error) {
	return w.FailoverBackend.Get(ctx, key)
}

func TestCachedRangeReaderAt_FailoverPerCandidateValidation(t *testing.T) {
	ctx := context.Background()
	want := []byte("candidate-validated-segment-data")
	wrong := bytes.Repeat([]byte("W"), len(want))
	sha := sha256HexBytes(want)

	t.Run("primary_stat_match_then_timeout_checks_fallback_etag", func(t *testing.T) {
		primary := &failGetRangePlainBackend{
			data:     want,
			etag:     `"primary-etag"`,
			rangeErr: context.DeadlineExceeded,
		}
		fallback := &failGetRangePlainBackend{
			data: wrong,
			etag: `"fallback-different-etag"`,
		}
		fb, err := NewFailoverBackend(primary, fallback, FailoverOptions{})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		r, err := NewCachedRangeReaderAt(fb, "seg.log", sha, int64(len(want)), RangeReaderOptions{
			ETag:    `"primary-etag"`,
			Context: ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt: %v", err)
		}
		defer func() { _ = r.Close() }()
		if _, err := r.ReadAt(make([]byte, len(want)), 0); !errors.Is(err, ErrRemoteSnapshotStale) {
			t.Fatalf("ReadAt err=%v, want ErrRemoteSnapshotStale", err)
		}
		if fallback.statCalls.Load() != 1 || r.Stats().RAMHits != 0 {
			t.Fatalf("fallback stat=%d ramHits=%d, want (1, 0)", fallback.statCalls.Load(), r.Stats().RAMHits)
		}
	})

	t.Run("open_circuit_no_fallback_on_not_found_uses_verified_mirror_size_check", func(t *testing.T) {
		primary := &failGetRangePlainBackend{
			data:     want,
			rangeErr: errors.New("primary down"),
		}
		// Seed an oversized object on the verified mirror.
		mirror := NewMemoryBackend()
		oversized := append(append([]byte(nil), want...), []byte("EXTRA")...)
		if err := mirror.Put(ctx, "seg.log", oversized, "application/octet-stream"); err != nil {
			t.Fatalf("seed mirror: %v", err)
		}
		fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{
			FailureThreshold:   1,
			FallbackOnNotFound: false,
		})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		// Trip the circuit breaker on primary via an unpinned Get failure.
		if _, err := fb.Get(ctx, "seg.log"); err == nil {
			// mirror has oversized bytes so Get succeeded after tripping primary failure.
		}
		// Force open circuit explicitly to test open-circuit mirror dispatch deterministically.
		fb.mu.Lock()
		fb.consecutiveFailures = fb.failureThreshold
		fb.openUntil = time.Now().Add(time.Minute)
		fb.mu.Unlock()

		r, err := NewCachedRangeReaderAt(fb, "seg.log", sha, int64(len(want)), RangeReaderOptions{
			Context: ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt: %v", err)
		}
		defer func() { _ = r.Close() }()
		if _, err := r.ReadAt(make([]byte, len(want)), 0); !errors.Is(err, ErrRemoteSnapshotStale) {
			t.Fatalf("ReadAt oversized verified mirror err=%v, want ErrRemoteSnapshotStale", err)
		}
	})

	t.Run("opaque_embedded_base_failover_pinned_fails_closed", func(t *testing.T) {
		primary := &failGetRangePlainBackend{data: want, etag: `"mismatched-etag"`}
		fallback := &failGetRangePlainBackend{data: wrong, etag: `"other-etag"`}
		fb, err := NewFailoverBackend(primary, fallback, FailoverOptions{})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		w := &opaqueEmbeddedBaseFailover{FailoverBackend: fb}
		r, err := NewCachedRangeReaderAt(w, "seg.log", sha, int64(len(want)), RangeReaderOptions{
			ETag:    `"manifest-etag"`,
			Context: ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt: %v", err)
		}
		defer func() { _ = r.Close() }()
		if _, err := r.ReadAt(make([]byte, len(want)), 0); !errors.Is(err, errors.ErrUnsupported) {
			t.Fatalf("ReadAt pinned opaque embedded failover err=%v, want ErrUnsupported", err)
		}
		if primary.getRangeCalls.Load() != 0 || fallback.getRangeCalls.Load() != 0 {
			t.Fatalf("unexpected raw GetRange calls: primary=%d fallback=%d", primary.getRangeCalls.Load(), fallback.getRangeCalls.Load())
		}
	})
}

func TestFailoverBackend_VerifiedRangeNotFoundPolicy(t *testing.T) {
	ctx := context.Background()
	want := []byte("verified-not-found-mirror-payload")

	// FSBackend missing object with expectedSize >= 0 must preserve both
	// ErrRemoteSnapshotStale and ErrNotFound.
	fsb, err := NewFSBackend(t.TempDir())
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	if _, err := fsb.GetRangeVerified(ctx, "missing.bin", 0, 4, int64(len(want)), ""); !errors.Is(err, ErrNotFound) || !errors.Is(err, ErrRemoteSnapshotStale) {
		t.Fatalf("FSBackend missing err=%v, want ErrNotFound + ErrRemoteSnapshotStale", err)
	}

	primary := NewMemoryBackend() // missing object
	mirror := NewMemoryBackend()
	if err := mirror.Put(ctx, "seg.log", want, "application/octet-stream"); err != nil {
		t.Fatalf("seed mirror: %v", err)
	}

	// FallbackOnNotFound=false: returns ErrNotFound without hitting mirror or
	// tripping circuit breaker.
	fbNo, err := NewFailoverBackend(primary, mirror, FailoverOptions{FallbackOnNotFound: false})
	if err != nil {
		t.Fatalf("NewFailoverBackend no-fallback: %v", err)
	}
	if _, err := fbNo.GetRangeVerified(ctx, "seg.log", 0, int64(len(want)), int64(len(want)), ""); !errors.Is(err, ErrNotFound) || !errors.Is(err, ErrRemoteSnapshotStale) {
		t.Fatalf("FallbackOnNotFound=false err=%v, want ErrNotFound + ErrRemoteSnapshotStale", err)
	}
	if fbNo.Stats().FallbackReads != 0 || fbNo.consecutiveFailures != 0 {
		t.Fatalf("FallbackReads=%d consecutiveFailures=%d, want (0, 0)", fbNo.Stats().FallbackReads, fbNo.consecutiveFailures)
	}

	// FallbackOnNotFound=true: serves verified mirror without tripping circuit.
	fbYes, err := NewFailoverBackend(primary, mirror, FailoverOptions{FallbackOnNotFound: true})
	if err != nil {
		t.Fatalf("NewFailoverBackend fallback: %v", err)
	}
	rr, err := fbYes.GetRangeVerified(ctx, "seg.log", 0, int64(len(want)), int64(len(want)), "")
	if err != nil {
		t.Fatalf("FallbackOnNotFound=true GetRangeVerified: %v", err)
	}
	if !bytes.Equal(rr.Data, want) || fbYes.Stats().FallbackReads != 1 || fbYes.consecutiveFailures != 0 {
		t.Fatalf("data=%q FallbackReads=%d consecutiveFailures=%d", rr.Data, fbYes.Stats().FallbackReads, fbYes.consecutiveFailures)
	}

	// CachedRangeReaderAt must obey the same FallbackOnNotFound policy.
	sha := sha256HexBytes(want)
	rNo, err := NewCachedRangeReaderAt(fbNo, "seg.log", sha, int64(len(want)), RangeReaderOptions{Context: ctx})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt no-fallback: %v", err)
	}
	defer func() { _ = rNo.Close() }()
	if _, err := rNo.ReadAt(make([]byte, len(want)), 0); !errors.Is(err, ErrNotFound) || !errors.Is(err, ErrRemoteSnapshotStale) {
		t.Fatalf("cached FallbackOnNotFound=false err=%v, want ErrNotFound + ErrRemoteSnapshotStale", err)
	}
	if fbNo.Stats().FallbackReads != 0 || fbNo.consecutiveFailures != 0 {
		t.Fatalf("cached FallbackOnNotFound=false FallbackReads=%d consecutiveFailures=%d, want (0, 0)", fbNo.Stats().FallbackReads, fbNo.consecutiveFailures)
	}

	rYes, err := NewCachedRangeReaderAt(fbYes, "seg.log", sha, int64(len(want)), RangeReaderOptions{Context: ctx})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt fallback: %v", err)
	}
	defer func() { _ = rYes.Close() }()
	got := make([]byte, len(want))
	if _, err := rYes.ReadAt(got, 0); err != nil {
		t.Fatalf("cached FallbackOnNotFound=true ReadAt: %v", err)
	}
	if !bytes.Equal(got, want) || fbYes.Stats().FallbackReads != 2 || fbYes.consecutiveFailures != 0 {
		t.Fatalf("cached got=%q FallbackReads=%d consecutiveFailures=%d", got, fbYes.Stats().FallbackReads, fbYes.consecutiveFailures)
	}
}

func TestCachedRangeReaderAt_BaseOnlyFailoverSizeMismatch(t *testing.T) {
	ctx := context.Background()
	data := []byte("base-only-size-check-payload")
	primary := &failGetRangePlainBackend{data: append(append([]byte(nil), data...), 'X')}
	mirror := &failGetRangePlainBackend{data: data}
	fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{})
	if err != nil {
		t.Fatalf("NewFailoverBackend: %v", err)
	}
	r, err := NewCachedRangeReaderAt(fb, "seg.log", sha256HexBytes(data), int64(len(data)), RangeReaderOptions{
		Context: ctx,
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt: %v", err)
	}
	defer func() { _ = r.Close() }()
	if _, err := r.ReadAt(make([]byte, len(data)), 0); !errors.Is(err, ErrRemoteSnapshotStale) {
		t.Fatalf("ReadAt size mismatch err=%v, want ErrRemoteSnapshotStale", err)
	}
	if primary.statCalls.Load() != 1 || primary.getRangeCalls.Load() != 0 {
		t.Fatalf("primary stat=%d getRange=%d, want (1, 0)", primary.statCalls.Load(), primary.getRangeCalls.Load())
	}
}

func TestCachedRangeReaderAt_FailoverRawThenVerifiedMirrorAllowed(t *testing.T) {
	ctx := context.Background()
	const blockSize = 64 << 10
	data := make([]byte, 2*blockSize)
	copy(data[:blockSize], bytes.Repeat([]byte("A"), blockSize))
	copy(data[blockSize:], bytes.Repeat([]byte("B"), blockSize))

	primary := &failGetRangePlainBackend{data: data}
	mirror := NewMemoryBackend()
	if err := mirror.Put(ctx, "seg.log", data, "application/octet-stream"); err != nil {
		t.Fatalf("seed mirror: %v", err)
	}
	fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{FallbackOnNotFound: true})
	if err != nil {
		t.Fatalf("NewFailoverBackend: %v", err)
	}
	r, err := NewCachedRangeReaderAt(fb, "seg.log", sha256HexBytes(data), int64(len(data)), RangeReaderOptions{
		BlockSize:                     blockSize,
		DisableDataCache:              true,
		AllowRepeatedFullObjectVerify: true,
		Context:                       ctx,
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt: %v", err)
	}
	defer func() { _ = r.Close() }()

	// Block 0 served raw from base-only primary.
	buf0 := make([]byte, 16)
	if _, err := r.ReadAt(buf0, 0); err != nil {
		t.Fatalf("ReadAt block 0 raw: %v", err)
	}
	// Primary fails; block 1 fails over to verified mirror and must succeed.
	primary.rangeErr = context.DeadlineExceeded
	buf1 := make([]byte, 16)
	if _, err := r.ReadAt(buf1, blockSize); err != nil {
		t.Fatalf("ReadAt block 1 verified mirror after raw primary: %v", err)
	}
	if !bytes.Equal(buf1, bytes.Repeat([]byte("B"), 16)) {
		t.Fatalf("buf1=%q, want BBB...", buf1)
	}
}

func TestCachedRangeReaderAt_NestedFailoverAndEmbeddedRejection(t *testing.T) {
	ctx := context.Background()
	want := []byte("nested-failover-segment-data")
	wrong := bytes.Repeat([]byte("Z"), len(want))
	sha := sha256HexBytes(want)

	t.Run("nested_failover_validates_serving_replica", func(t *testing.T) {
		innerPrimary := &failGetRangePlainBackend{data: want, etag: `"ok"`, rangeErr: context.DeadlineExceeded}
		innerFallback := &failGetRangePlainBackend{data: wrong, etag: `"wrong"`}
		innerFB, err := NewFailoverBackend(innerPrimary, innerFallback, FailoverOptions{})
		if err != nil {
			t.Fatalf("inner NewFailoverBackend: %v", err)
		}
		outerFB, err := NewFailoverBackend(innerFB, NewMemoryBackend(), FailoverOptions{})
		if err != nil {
			t.Fatalf("outer NewFailoverBackend: %v", err)
		}
		r, err := NewCachedRangeReaderAt(outerFB, "seg.log", sha, int64(len(want)), RangeReaderOptions{
			ETag:    `"ok"`,
			Context: ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt: %v", err)
		}
		defer func() { _ = r.Close() }()
		if _, err := r.ReadAt(make([]byte, len(want)), 0); !errors.Is(err, ErrRemoteSnapshotStale) {
			t.Fatalf("nested failover err=%v, want ErrRemoteSnapshotStale", err)
		}
		if innerFallback.statCalls.Load() != 1 || r.Stats().RAMHits != 0 {
			t.Fatalf("innerFallback stat=%d ramHits=%d, want (1, 0)", innerFallback.statCalls.Load(), r.Stats().RAMHits)
		}
	})

	t.Run("embedded_failover_candidate_rejected", func(t *testing.T) {
		innerFB, err := NewFailoverBackend(&failGetRangePlainBackend{data: want}, &failGetRangePlainBackend{data: wrong}, FailoverOptions{})
		if err != nil {
			t.Fatalf("inner NewFailoverBackend: %v", err)
		}
		opaque := &opaqueEmbeddedBaseFailover{FailoverBackend: innerFB}
		outerFB, err := NewFailoverBackend(opaque, &failGetRangePlainBackend{data: wrong}, FailoverOptions{})
		if err != nil {
			t.Fatalf("outer NewFailoverBackend: %v", err)
		}
		r, err := NewCachedRangeReaderAt(outerFB, "seg.log", sha, int64(len(want)), RangeReaderOptions{
			Context: ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt: %v", err)
		}
		defer func() { _ = r.Close() }()
		if _, err := r.ReadAt(make([]byte, len(want)), 0); !errors.Is(err, errors.ErrUnsupported) {
			t.Fatalf("embedded failover candidate err=%v, want ErrUnsupported", err)
		}
	})
}

func TestCachedRangeReaderAt_PinnedBasePrimaryRoutesToVerifiedMirror(t *testing.T) {
	ctx := context.Background()
	want := []byte("verified-mirror-wins-when-pinned")
	primary := &failGetRangePlainBackend{data: bytes.Repeat([]byte("P"), len(want)), etag: `"p"`}
	mirror := NewMemoryBackend()
	if err := mirror.Put(ctx, "seg.log", want, "application/octet-stream"); err != nil {
		t.Fatalf("seed mirror: %v", err)
	}
	fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{FallbackOnNotFound: true})
	if err != nil {
		t.Fatalf("NewFailoverBackend: %v", err)
	}
	r, err := NewCachedRangeReaderAt(fb, "seg.log", sha256HexBytes(want), int64(len(want)), RangeReaderOptions{
		ETag:    `"manifest-etag"`,
		Context: ctx,
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt: %v", err)
	}
	defer func() { _ = r.Close() }()
	got := make([]byte, len(want))
	if _, err := r.ReadAt(got, 0); err != nil {
		t.Fatalf("ReadAt pinned base primary + verified mirror: %v", err)
	}
	if !bytes.Equal(got, want) || primary.getRangeCalls.Load() != 0 {
		t.Fatalf("got=%q primaryGetRange=%d, want mirror bytes with 0 raw primary reads", got, primary.getRangeCalls.Load())
	}
}

type customETagVerifiedBackend struct {
	mu               sync.Mutex
	data             []byte
	etag             string
	rangeErr         error
	verifiedCalls    atomic.Int64
	lastExpectedETag string
}

func (b *customETagVerifiedBackend) Put(context.Context, string, []byte, string) error {
	return errors.ErrUnsupported
}
func (b *customETagVerifiedBackend) Get(context.Context, string) ([]byte, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]byte(nil), b.data...), nil
}
func (b *customETagVerifiedBackend) GetRange(_ context.Context, _ string, offset, length int64) ([]byte, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	end := min(offset+length, int64(len(b.data)))
	return append([]byte(nil), b.data[offset:end]...), nil
}
func (b *customETagVerifiedBackend) Stat(context.Context, string) (ObjectMeta, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return ObjectMeta{Size: int64(len(b.data)), ETag: b.etag}, nil
}
func (b *customETagVerifiedBackend) GetRangeVerified(_ context.Context, _ string, offset, length, expectedSize int64, expectedETag string) (RangeResponse, error) {
	b.verifiedCalls.Add(1)
	b.mu.Lock()
	b.lastExpectedETag = expectedETag
	rangeErr := b.rangeErr
	data := b.data
	etag := b.etag
	b.mu.Unlock()
	if rangeErr != nil {
		return RangeResponse{}, rangeErr
	}
	if expectedSize >= 0 && int64(len(data)) != expectedSize {
		return RangeResponse{}, fmt.Errorf("%w: size mismatch", ErrRemoteSnapshotStale)
	}
	if expectedETag != "" && !etagsMatch(normalizeETag(etag), expectedETag) {
		return RangeResponse{}, fmt.Errorf("%w: etag mismatch (%q != %q)", ErrRemoteSnapshotStale, etag, expectedETag)
	}
	end := min(offset+length, int64(len(data)))
	return RangeResponse{Data: append([]byte(nil), data[offset:end]...), TotalSize: int64(len(data)), ETag: etag}, nil
}

func TestCachedRangeReaderAt_NestedMirrorSuppressesOuterPrimaryETag(t *testing.T) {
	ctx := context.Background()
	want := []byte("nested-mirror-identical-bytes-distinct-etag")
	sha := sha256HexBytes(want)

	outerPrimary := &customETagVerifiedBackend{data: want, etag: `"outer-primary-etag"`, rangeErr: context.DeadlineExceeded}
	nestedMirrorPrimary := &customETagVerifiedBackend{data: want, etag: `"nested-mirror-az-etag"`}
	nestedMirrorFallback := NewMemoryBackend()
	innerFB, err := NewFailoverBackend(nestedMirrorPrimary, nestedMirrorFallback, FailoverOptions{})
	if err != nil {
		t.Fatalf("inner NewFailoverBackend: %v", err)
	}
	outerFB, err := NewFailoverBackend(outerPrimary, innerFB, FailoverOptions{})
	if err != nil {
		t.Fatalf("outer NewFailoverBackend: %v", err)
	}
	r, err := NewCachedRangeReaderAt(outerFB, "seg.log", sha, int64(len(want)), RangeReaderOptions{
		ETag:    `"outer-primary-etag"`,
		Context: ctx,
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt: %v", err)
	}
	defer func() { _ = r.Close() }()

	got := make([]byte, len(want))
	if _, err := r.ReadAt(got, 0); err != nil {
		t.Fatalf("ReadAt nested mirror with distinct ETag failed: %v", err)
	}
	if !bytes.Equal(got, want) || nestedMirrorPrimary.verifiedCalls.Load() != 1 || nestedMirrorPrimary.lastExpectedETag != "" {
		t.Fatalf("got=%q calls=%d lastExpectedETag=%q, want mirror bytes with cleared expectedETag", got, nestedMirrorPrimary.verifiedCalls.Load(), nestedMirrorPrimary.lastExpectedETag)
	}

	// Size mismatch inside nested mirror must still fail closed with ErrRemoteSnapshotStale.
	badMirrorPrimary := &customETagVerifiedBackend{data: append(append([]byte(nil), want...), 'X'), etag: `"nested-mirror-az-etag"`}
	badInnerFB, err := NewFailoverBackend(badMirrorPrimary, nestedMirrorFallback, FailoverOptions{})
	if err != nil {
		t.Fatalf("bad inner NewFailoverBackend: %v", err)
	}
	badOuterFB, err := NewFailoverBackend(outerPrimary, badInnerFB, FailoverOptions{})
	if err != nil {
		t.Fatalf("bad outer NewFailoverBackend: %v", err)
	}
	rBad, err := NewCachedRangeReaderAt(badOuterFB, "seg.log", sha, int64(len(want)), RangeReaderOptions{
		ETag:    `"outer-primary-etag"`,
		Context: ctx,
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt bad size: %v", err)
	}
	defer func() { _ = rBad.Close() }()
	if _, err := rBad.ReadAt(make([]byte, len(want)), 0); !errors.Is(err, ErrRemoteSnapshotStale) {
		t.Fatalf("nested mirror wrong size err=%v, want ErrRemoteSnapshotStale", err)
	}
}

func TestCachedRangeReaderAt_FailoverStaysOnVerifiedMirrorAfterPrimaryCooldown(t *testing.T) {
	ctx := context.Background()
	const blockSize = 64 << 10
	data := make([]byte, 2*blockSize)
	copy(data[:blockSize], bytes.Repeat([]byte("A"), blockSize))
	copy(data[blockSize:], bytes.Repeat([]byte("B"), blockSize))

	now := time.Unix(1_700_000_000, 0)
	primary := &failGetRangePlainBackend{data: data, rangeErr: context.DeadlineExceeded}
	mirror := NewMemoryBackend()
	if err := mirror.Put(ctx, "seg.log", data, "application/octet-stream"); err != nil {
		t.Fatalf("seed mirror: %v", err)
	}
	fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{
		FallbackOnNotFound: false,
		Cooldown:           10 * time.Second,
		Now:                func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewFailoverBackend: %v", err)
	}
	r, err := NewCachedRangeReaderAt(fb, "seg.log", sha256HexBytes(data), int64(len(data)), RangeReaderOptions{
		BlockSize:                     blockSize,
		DisableDataCache:              true,
		AllowRepeatedFullObjectVerify: true,
		Context:                       ctx,
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt: %v", err)
	}
	defer func() { _ = r.Close() }()

	// Block 0: primary times out -> verified mirror serves and latches verified mode.
	buf0 := make([]byte, 16)
	if _, err := r.ReadAt(buf0, 0); err != nil {
		t.Fatalf("ReadAt block 0: %v", err)
	}
	if !bytes.Equal(buf0, bytes.Repeat([]byte("A"), 16)) {
		t.Fatalf("buf0=%q, want AAA...", buf0)
	}
	statsAfterTrip := fb.Stats()
	rawCallsAfterTrip := primary.getRangeCalls.Load()

	// Cooldown expires and base-only primary recovers.
	now = now.Add(15 * time.Second)
	primary.rangeErr = nil

	// Block 1 (uncached): primary cannot verify so verified mirror must continue serving
	// without ErrUnsupported, without raw reads, and without tripping the circuit again.
	buf1 := make([]byte, 16)
	if _, err := r.ReadAt(buf1, blockSize); err != nil {
		t.Fatalf("ReadAt block 1 after cooldown: %v", err)
	}
	if !bytes.Equal(buf1, bytes.Repeat([]byte("B"), 16)) {
		t.Fatalf("buf1=%q, want BBB...", buf1)
	}
	if primary.getRangeCalls.Load() != rawCallsAfterTrip {
		t.Fatalf("primary raw GetRange calls changed after verified mode latched: got %d, want %d", primary.getRangeCalls.Load(), rawCallsAfterTrip)
	}
	statsAfterRecover := fb.Stats()
	if statsAfterRecover.CircuitTrips != statsAfterTrip.CircuitTrips || statsAfterRecover.PrimaryErrors != statsAfterTrip.PrimaryErrors {
		t.Fatalf("post-cooldown verified mirror fallback tripped circuit: before=%+v after=%+v", statsAfterTrip, statsAfterRecover)
	}
	if statsAfterRecover.FallbackReads != statsAfterTrip.FallbackReads+1 {
		t.Fatalf("FallbackReads=%d, want %d", statsAfterRecover.FallbackReads, statsAfterTrip.FallbackReads+1)
	}
}

type transparentSelfVerifyingFailoverWrapper struct {
	inner Backend
	data  []byte
	etag  string
	calls atomic.Int64
}

func (w *transparentSelfVerifyingFailoverWrapper) Put(ctx context.Context, key string, data []byte, contentType string) error {
	return w.inner.Put(ctx, key, data, contentType)
}
func (w *transparentSelfVerifyingFailoverWrapper) Get(ctx context.Context, key string) ([]byte, error) {
	return w.inner.Get(ctx, key)
}
func (w *transparentSelfVerifyingFailoverWrapper) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	return w.inner.GetRange(ctx, key, offset, length)
}
func (w *transparentSelfVerifyingFailoverWrapper) Stat(ctx context.Context, key string) (ObjectMeta, error) {
	return w.inner.Stat(ctx, key)
}
func (w *transparentSelfVerifyingFailoverWrapper) UnwrapTransparentBackend() Backend {
	return w.inner
}
func (w *transparentSelfVerifyingFailoverWrapper) SelfVerifiesRange() bool { return true }
func (w *transparentSelfVerifyingFailoverWrapper) GetRangeVerified(_ context.Context, _ string, offset, length, expectedSize int64, expectedETag string) (RangeResponse, error) {
	w.calls.Add(1)
	if expectedSize >= 0 && int64(len(w.data)) != expectedSize {
		return RangeResponse{}, ErrRemoteSnapshotStale
	}
	if expectedETag != "" && !etagsMatch(normalizeETag(w.etag), expectedETag) {
		return RangeResponse{}, ErrRemoteSnapshotStale
	}
	end := min(offset+length, int64(len(w.data)))
	return RangeResponse{Data: append([]byte(nil), w.data[offset:end]...), TotalSize: int64(len(w.data)), ETag: w.etag}, nil
}

type transparentRoutedVerifyingFailoverWrapper struct {
	inner Backend
	data  []byte
	etag  string
	calls atomic.Int64
}

func (w *transparentRoutedVerifyingFailoverWrapper) Put(ctx context.Context, key string, data []byte, contentType string) error {
	return w.inner.Put(ctx, key, data, contentType)
}
func (w *transparentRoutedVerifyingFailoverWrapper) Get(ctx context.Context, key string) ([]byte, error) {
	return w.inner.Get(ctx, key)
}
func (w *transparentRoutedVerifyingFailoverWrapper) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	return w.inner.GetRange(ctx, key, offset, length)
}
func (w *transparentRoutedVerifyingFailoverWrapper) Stat(ctx context.Context, key string) (ObjectMeta, error) {
	return w.inner.Stat(ctx, key)
}
func (w *transparentRoutedVerifyingFailoverWrapper) UnwrapTransparentBackend() Backend {
	return w.inner
}
func (w *transparentRoutedVerifyingFailoverWrapper) GetRangeVerifiedRouted(_ context.Context, _ string, offset, length, expectedSize int64, expectedETag string) (RangeResponse, error) {
	w.calls.Add(1)
	if expectedSize >= 0 && int64(len(w.data)) != expectedSize {
		return RangeResponse{}, ErrRemoteSnapshotStale
	}
	if expectedETag != "" && !etagsMatch(normalizeETag(w.etag), expectedETag) {
		return RangeResponse{}, ErrRemoteSnapshotStale
	}
	end := min(offset+length, int64(len(w.data)))
	return RangeResponse{Data: append([]byte(nil), w.data[offset:end]...), TotalSize: int64(len(w.data)), ETag: w.etag}, nil
}

func TestCachedRangeReaderAt_WrapperOwnedVerificationNotBypassed(t *testing.T) {
	ctx := context.Background()
	want := []byte("wrapper-owned-verifier-bytes")
	sha := sha256HexBytes(want)

	t.Run("self_verifying_wrapper_top_level_and_nested", func(t *testing.T) {
		basePrimary := &failGetRangePlainBackend{data: bytes.Repeat([]byte("X"), len(want)), etag: `"wrong"`}
		baseFallback := &failGetRangePlainBackend{data: bytes.Repeat([]byte("Y"), len(want)), etag: `"wrong"`}
		innerFB, err := NewFailoverBackend(basePrimary, baseFallback, FailoverOptions{})
		if err != nil {
			t.Fatalf("inner NewFailoverBackend: %v", err)
		}
		wrapper := &transparentSelfVerifyingFailoverWrapper{inner: innerFB, data: want, etag: `"wrapper-etag"`}

		// Top-level reader must use wrapper's SelfVerifyingRangeBackend instead of unwrapping.
		rTop, err := NewCachedRangeReaderAt(wrapper, "seg.log", sha, int64(len(want)), RangeReaderOptions{
			ETag:    `"wrapper-etag"`,
			Context: ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt top: %v", err)
		}
		defer func() { _ = rTop.Close() }()
		got := make([]byte, len(want))
		if _, err := rTop.ReadAt(got, 0); err != nil {
			t.Fatalf("ReadAt top: %v", err)
		}
		if !bytes.Equal(got, want) || wrapper.calls.Load() != 1 {
			t.Fatalf("top got=%q wrapperCalls=%d, want (%q, 1)", got, wrapper.calls.Load(), want)
		}

		// Nested as outer failover primary must also honor wrapper's verifier.
		outerFB, err := NewFailoverBackend(wrapper, NewMemoryBackend(), FailoverOptions{})
		if err != nil {
			t.Fatalf("outer NewFailoverBackend: %v", err)
		}
		rNested, err := NewCachedRangeReaderAt(outerFB, "seg.log", sha, int64(len(want)), RangeReaderOptions{
			ETag:    `"wrapper-etag"`,
			Context: ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt nested: %v", err)
		}
		defer func() { _ = rNested.Close() }()
		got2 := make([]byte, len(want))
		if _, err := rNested.ReadAt(got2, 0); err != nil {
			t.Fatalf("ReadAt nested: %v", err)
		}
		if !bytes.Equal(got2, want) || wrapper.calls.Load() != 2 {
			t.Fatalf("nested got=%q wrapperCalls=%d, want (%q, 2)", got2, wrapper.calls.Load(), want)
		}
	})

	t.Run("routed_verified_wrapper_top_level_and_nested", func(t *testing.T) {
		innerMem := NewMemoryBackend()
		if err := innerMem.Put(ctx, "seg.log", bytes.Repeat([]byte("Z"), len(want)), "application/octet-stream"); err != nil {
			t.Fatalf("seed innerMem: %v", err)
		}
		innerFB, err := NewFailoverBackend(innerMem, NewMemoryBackend(), FailoverOptions{})
		if err != nil {
			t.Fatalf("inner NewFailoverBackend: %v", err)
		}
		wrapper := &transparentRoutedVerifyingFailoverWrapper{inner: innerFB, data: want, etag: `"routed-etag"`}

		rTop, err := NewCachedRangeReaderAt(wrapper, "seg.log", sha, int64(len(want)), RangeReaderOptions{
			ETag:    `"routed-etag"`,
			Context: ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt routed top: %v", err)
		}
		defer func() { _ = rTop.Close() }()
		got := make([]byte, len(want))
		if _, err := rTop.ReadAt(got, 0); err != nil {
			t.Fatalf("ReadAt routed top: %v", err)
		}
		if !bytes.Equal(got, want) || wrapper.calls.Load() != 1 {
			t.Fatalf("routed top got=%q calls=%d, want (%q, 1)", got, wrapper.calls.Load(), want)
		}

		outerFB, err := NewFailoverBackend(wrapper, NewMemoryBackend(), FailoverOptions{})
		if err != nil {
			t.Fatalf("outer NewFailoverBackend routed: %v", err)
		}
		rNested, err := NewCachedRangeReaderAt(outerFB, "seg.log", sha, int64(len(want)), RangeReaderOptions{
			ETag:    `"routed-etag"`,
			Context: ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt routed nested: %v", err)
		}
		defer func() { _ = rNested.Close() }()
		got2 := make([]byte, len(want))
		if _, err := rNested.ReadAt(got2, 0); err != nil {
			t.Fatalf("ReadAt routed nested: %v", err)
		}
		if !bytes.Equal(got2, want) || wrapper.calls.Load() != 2 {
			t.Fatalf("routed nested got=%q calls=%d, want (%q, 2)", got2, wrapper.calls.Load(), want)
		}
	})
}

func TestFailoverBackend_GetRangeVerified_SnapshotMismatchDoesNotFailoverOrTripCircuit(t *testing.T) {
	ctx := context.Background()
	want := []byte("verified-snapshot-mismatch-payload")

	primary := NewMemoryBackend()
	mirror := NewMemoryBackend()
	if err := primary.Put(ctx, "seg.log", want, "application/octet-stream"); err != nil {
		t.Fatalf("seed primary: %v", err)
	}
	if err := mirror.Put(ctx, "seg.log", want, "application/octet-stream"); err != nil {
		t.Fatalf("seed mirror: %v", err)
	}
	fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{FallbackOnNotFound: true})
	if err != nil {
		t.Fatalf("NewFailoverBackend: %v", err)
	}

	// Size mismatch must return ErrRemoteSnapshotStale directly without hitting mirror or tripping circuit.
	if _, err := fb.GetRangeVerified(ctx, "seg.log", 0, 4, int64(len(want))+1, ""); !errors.Is(err, ErrRemoteSnapshotStale) || errors.Is(err, ErrNotFound) {
		t.Fatalf("size mismatch err=%v, want ErrRemoteSnapshotStale (not ErrNotFound)", err)
	}
	// ETag mismatch must also return ErrRemoteSnapshotStale directly without hitting mirror or tripping circuit.
	if _, err := fb.GetRangeVerified(ctx, "seg.log", 0, 4, int64(len(want)), `"wrong-etag"`); !errors.Is(err, ErrRemoteSnapshotStale) || errors.Is(err, ErrNotFound) {
		t.Fatalf("etag mismatch err=%v, want ErrRemoteSnapshotStale (not ErrNotFound)", err)
	}
	st := fb.Stats()
	if st.FallbackReads != 0 || st.PrimaryErrors != 0 || st.CircuitTrips != 0 || st.CircuitOpen || fb.consecutiveFailures != 0 {
		t.Fatalf("unexpected failover stats after snapshot mismatch: stats=%+v consecutiveFailures=%d", st, fb.consecutiveFailures)
	}
}

type raceMirrorVerifiedBackend struct {
	mu      sync.Mutex
	data    []byte
	etag0   string
	etag1   string
	calls   atomic.Int64
	entered chan struct{}
	release chan struct{}
}

func (b *raceMirrorVerifiedBackend) Put(context.Context, string, []byte, string) error {
	return errors.ErrUnsupported
}
func (b *raceMirrorVerifiedBackend) Get(context.Context, string) ([]byte, error) {
	return nil, errors.ErrUnsupported
}
func (b *raceMirrorVerifiedBackend) GetRange(context.Context, string, int64, int64) ([]byte, error) {
	return nil, errors.ErrUnsupported
}
func (b *raceMirrorVerifiedBackend) Stat(context.Context, string) (ObjectMeta, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return ObjectMeta{Size: int64(len(b.data)), ETag: b.etag0}, nil
}
func (b *raceMirrorVerifiedBackend) GetRangeVerified(_ context.Context, _ string, offset, length, expectedSize int64, expectedETag string) (RangeResponse, error) {
	callNum := b.calls.Add(1)
	b.entered <- struct{}{}
	<-b.release
	b.mu.Lock()
	defer b.mu.Unlock()
	etag := b.etag0
	if callNum%2 == 0 {
		etag = b.etag1
	}
	if expectedSize >= 0 && int64(len(b.data)) != expectedSize {
		return RangeResponse{}, ErrRemoteSnapshotStale
	}
	if expectedETag != "" && !etagsMatch(normalizeETag(etag), expectedETag) {
		return RangeResponse{}, ErrRemoteSnapshotStale
	}
	end := min(offset+length, int64(len(b.data)))
	return RangeResponse{Data: append([]byte(nil), b.data[offset:end]...), TotalSize: int64(len(b.data)), ETag: etag}, nil
}

func TestCachedRangeReaderAt_MirrorETagPinnedAcrossReads(t *testing.T) {
	ctx := context.Background()
	const blockSize = 64 << 10
	dataV1 := make([]byte, 2*blockSize)
	copy(dataV1[:blockSize], bytes.Repeat([]byte("A"), blockSize))
	copy(dataV1[blockSize:], bytes.Repeat([]byte("B"), blockSize))
	dataV2 := make([]byte, 2*blockSize)
	copy(dataV2[:blockSize], bytes.Repeat([]byte("A"), blockSize))
	copy(dataV2[blockSize:], bytes.Repeat([]byte("C"), blockSize))

	t.Run("sequential_mirror_replacement_rejected", func(t *testing.T) {
		primary := &customETagVerifiedBackend{data: dataV1, etag: `"primary-v1"`, rangeErr: context.DeadlineExceeded}
		mirror := &customETagVerifiedBackend{data: dataV1, etag: `"mirror-v1"`}
		fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		r, err := NewCachedRangeReaderAt(fb, "seg.log", sha256HexBytes(dataV1), int64(len(dataV1)), RangeReaderOptions{
			BlockSize: blockSize,
			ETag:      `"primary-v1"`,
			Context:   ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt: %v", err)
		}
		defer func() { _ = r.Close() }()

		// Block 0 served from mirror under "mirror-v1" and latches mirror's ETag pin.
		buf0 := make([]byte, 16)
		if _, err := r.ReadAt(buf0, 0); err != nil {
			t.Fatalf("ReadAt block 0: %v", err)
		}
		if !bytes.Equal(buf0, bytes.Repeat([]byte("A"), 16)) {
			t.Fatalf("buf0=%q, want AAA...", buf0)
		}

		// Replace mirror object with same-size different bytes and new ETag.
		mirror.data = dataV2
		mirror.etag = `"mirror-v2"`

		// Block 1 must fail with ErrRemoteSnapshotStale rather than caching v2 bytes.
		if _, err := r.ReadAt(make([]byte, 16), blockSize); !errors.Is(err, ErrRemoteSnapshotStale) {
			t.Fatalf("ReadAt block 1 after mirror replacement err=%v, want ErrRemoteSnapshotStale", err)
		}
	})

	t.Run("concurrent_first_reads_with_drifting_mirror_etag", func(t *testing.T) {
		primary := &customETagVerifiedBackend{data: dataV1, etag: `"primary-v1"`, rangeErr: context.DeadlineExceeded}
		mirror := &raceMirrorVerifiedBackend{
			data:    append([]byte(nil), dataV1...),
			etag0:   `"mirror-v1"`,
			etag1:   `"mirror-v2"`,
			entered: make(chan struct{}, 2),
			release: make(chan struct{}),
		}
		fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		r, err := NewCachedRangeReaderAt(fb, "seg.log", sha256HexBytes(dataV1), int64(len(dataV1)), RangeReaderOptions{
			BlockSize:        blockSize,
			DisableDataCache: true,
			Context:          ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt: %v", err)
		}
		defer func() { _ = r.Close() }()

		errs := make(chan error, 2)
		go func() {
			_, rerr := r.ReadAt(make([]byte, 16), 0)
			errs <- rerr
		}()
		go func() {
			_, rerr := r.ReadAt(make([]byte, 16), blockSize)
			errs <- rerr
		}()
		<-mirror.entered
		close(mirror.release)

		e1, e2 := <-errs, <-errs
		okCount, staleCount := 0, 0
		for _, e := range []error{e1, e2} {
			if e == nil {
				okCount++
			} else if errors.Is(e, ErrRemoteSnapshotStale) {
				staleCount++
			} else {
				t.Fatalf("unexpected concurrent read err: %v", e)
			}
		}
		if okCount != 1 || staleCount != 1 {
			t.Fatalf("concurrent mirror drift outcomes: ok=%d stale=%d (errs=%v, %v), want (1, 1)", okCount, staleCount, e1, e2)
		}
	})
}

func TestCachedRangeReaderAt_EquivalentUnquotedAndQuotedETags(t *testing.T) {
	ctx := context.Background()
	want := []byte("equivalent-etag-check-payload")
	sha := sha256HexBytes(want)

	// Unquoted pin matches quoted response ETag on both direct and failover verified backends.
	b := &customETagVerifiedBackend{data: want, etag: `"abc123"`}
	fb, err := NewFailoverBackend(b, NewMemoryBackend(), FailoverOptions{})
	if err != nil {
		t.Fatalf("NewFailoverBackend: %v", err)
	}
	for _, tc := range []struct {
		name    string
		backend Backend
	}{
		{"direct", b},
		{"failover", fb},
	} {
		t.Run(tc.name+"_unquoted_pin_matches_quoted_etag", func(t *testing.T) {
			r, err := NewCachedRangeReaderAt(tc.backend, "seg.log", sha, int64(len(want)), RangeReaderOptions{
				ETag:    `abc123`,
				Context: ctx,
			})
			if err != nil {
				t.Fatalf("NewCachedRangeReaderAt: %v", err)
			}
			defer func() { _ = r.Close() }()
			got := make([]byte, len(want))
			if _, err := r.ReadAt(got, 0); err != nil {
				t.Fatalf("ReadAt unquoted pin vs quoted response: %v", err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("got=%q, want %q", got, want)
			}
		})
		t.Run(tc.name+"_different_etag_rejected", func(t *testing.T) {
			r, err := NewCachedRangeReaderAt(tc.backend, "seg.log", sha, int64(len(want)), RangeReaderOptions{
				ETag:    `different999`,
				Context: ctx,
			})
			if err != nil {
				t.Fatalf("NewCachedRangeReaderAt: %v", err)
			}
			defer func() { _ = r.Close() }()
			if _, err := r.ReadAt(make([]byte, len(want)), 0); !errors.Is(err, ErrRemoteSnapshotStale) {
				t.Fatalf("ReadAt mismatched ETag err=%v, want ErrRemoteSnapshotStale", err)
			}
		})
	}
}

func TestCachedRangeReaderAt_BaseOnlyPrimaryRetainsFirstObservedETag(t *testing.T) {
	ctx := context.Background()
	const blockSize = 64 << 10
	dataV1 := make([]byte, 3*blockSize)
	copy(dataV1[:blockSize], bytes.Repeat([]byte("A"), blockSize))
	copy(dataV1[blockSize:2*blockSize], bytes.Repeat([]byte("B"), blockSize))
	copy(dataV1[2*blockSize:], bytes.Repeat([]byte("C"), blockSize))
	dataV2 := make([]byte, 3*blockSize)
	copy(dataV2, dataV1)
	copy(dataV2[2*blockSize:], bytes.Repeat([]byte("Z"), blockSize))

	primary := &failGetRangePlainBackend{data: dataV1, etag: `"base-v1"`}
	mirror := NewMemoryBackend()
	if err := mirror.Put(ctx, "seg.log", dataV1, "application/octet-stream"); err != nil {
		t.Fatalf("seed mirror: %v", err)
	}
	// FallbackOnNotFound: true makes hasVerifier==true; retaining the raw
	// primary ETag on block 0 must NOT disable raw primary reads on block 1.
	fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{FallbackOnNotFound: true})
	if err != nil {
		t.Fatalf("NewFailoverBackend: %v", err)
	}
	r, err := NewCachedRangeReaderAt(fb, "seg.log", sha256HexBytes(dataV1), int64(len(dataV1)), RangeReaderOptions{
		BlockSize:                     blockSize,
		DisableDataCache:              true,
		AllowRepeatedFullObjectVerify: true,
		Context:                       ctx,
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt: %v", err)
	}
	defer func() { _ = r.Close() }()

	// Block 0 served raw from primary and retains "base-v1".
	buf0 := make([]byte, 16)
	if _, err := r.ReadAt(buf0, 0); err != nil {
		t.Fatalf("ReadAt block 0: %v", err)
	}
	// Block 1 still served raw from primary (verified mirror not forced).
	buf1 := make([]byte, 16)
	if _, err := r.ReadAt(buf1, blockSize); err != nil {
		t.Fatalf("ReadAt block 1: %v", err)
	}
	if !bytes.Equal(buf1, bytes.Repeat([]byte("B"), 16)) || fb.Stats().FallbackReads != 0 || primary.getRangeCalls.Load() != 2 {
		t.Fatalf("block 1 unexpected routing: buf1=%q fallbackReads=%d primaryGetRange=%d", buf1, fb.Stats().FallbackReads, primary.getRangeCalls.Load())
	}

	// Replace primary object with same-size different bytes under a new ETag.
	primary.data = dataV2
	primary.etag = `"base-v2"`
	if _, err := r.ReadAt(make([]byte, 16), 2*blockSize); !errors.Is(err, ErrRemoteSnapshotStale) {
		t.Fatalf("ReadAt block 2 after base-only primary replacement err=%v, want ErrRemoteSnapshotStale", err)
	}
}

func TestCachedRangeReaderAt_BaseOnlyFallbackVerifiedBySHA256(t *testing.T) {
	ctx := context.Background()
	const blockSize = 64 << 10
	want := make([]byte, 2*blockSize)
	copy(want[:blockSize], bytes.Repeat([]byte("A"), blockSize))
	copy(want[blockSize:], bytes.Repeat([]byte("B"), blockSize))
	sha := sha256HexBytes(want)

	t.Run("identical_bytes_different_etag_succeeds_and_latches", func(t *testing.T) {
		primary := &failGetRangePlainBackend{data: want, etag: `"primary-etag"`, rangeErr: context.DeadlineExceeded}
		fallback := &failGetRangePlainBackend{data: append([]byte(nil), want...), etag: `"mirror-etag-1"`}
		fb, err := NewFailoverBackend(primary, fallback, FailoverOptions{})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		r, err := NewCachedRangeReaderAt(fb, "seg.log", sha, int64(len(want)), RangeReaderOptions{
			BlockSize: blockSize,
			ETag:      `"primary-etag"`,
			Context:   ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt: %v", err)
		}
		defer func() { _ = r.Close() }()

		// Block 0 fails over to base-only fallback with different ETag -> SHA-256 verifies and latches "mirror-etag-1".
		buf0 := make([]byte, 16)
		if _, err := r.ReadAt(buf0, 0); err != nil {
			t.Fatalf("ReadAt block 0 via base-only fallback: %v", err)
		}
		if !bytes.Equal(buf0, bytes.Repeat([]byte("A"), 16)) {
			t.Fatalf("buf0=%q, want AAA...", buf0)
		}
		statsBeforeB1 := fallback.statCalls.Load()
		rangesBeforeB1 := fallback.getRangeCalls.Load()

		// Block 1 reuses the bounded retained verified spool (zero extra Stat/GetRange).
		buf1 := make([]byte, 16)
		if _, err := r.ReadAt(buf1, blockSize); err != nil {
			t.Fatalf("ReadAt block 1 via retained base-only spool: %v", err)
		}
		if !bytes.Equal(buf1, bytes.Repeat([]byte("B"), 16)) {
			t.Fatalf("buf1=%q, want BBB...", buf1)
		}
		if fallback.statCalls.Load()-statsBeforeB1 != 0 || fallback.getRangeCalls.Load()-rangesBeforeB1 != 0 {
			t.Fatalf("block 1 delta stat=%d range=%d, want (0, 0) via retained verified spool", fallback.statCalls.Load()-statsBeforeB1, fallback.getRangeCalls.Load()-rangesBeforeB1)
		}
	})

	t.Run("same_length_different_bytes_rejected", func(t *testing.T) {
		primary := &failGetRangePlainBackend{data: want, etag: `"primary-etag"`, rangeErr: context.DeadlineExceeded}
		wrong := bytes.Repeat([]byte("W"), len(want))
		fallback := &failGetRangePlainBackend{data: wrong, etag: `"mirror-etag-wrong"`}
		fb, err := NewFailoverBackend(primary, fallback, FailoverOptions{})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		r, err := NewCachedRangeReaderAt(fb, "seg.log", sha, int64(len(want)), RangeReaderOptions{
			BlockSize: blockSize,
			ETag:      `"primary-etag"`,
			Context:   ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt: %v", err)
		}
		defer func() { _ = r.Close() }()
		if _, err := r.ReadAt(make([]byte, 16), 0); !errors.Is(err, ErrRemoteSnapshotStale) {
			t.Fatalf("ReadAt corrupt base-only fallback err=%v, want ErrRemoteSnapshotStale", err)
		}
	})
}

type prefixedETagFaultBackend struct {
	inner      *faultBackend
	etagPrefix string
}

func newPrefixedETagFaultBackend(etagPrefix string) *prefixedETagFaultBackend {
	return &prefixedETagFaultBackend{
		inner:      newFaultBackend(),
		etagPrefix: etagPrefix,
	}
}

func (b *prefixedETagFaultBackend) Put(ctx context.Context, key string, data []byte, contentType string) error {
	if err := b.inner.Put(ctx, key, data, contentType); err != nil {
		return err
	}
	b.inner.mu.Lock()
	b.inner.etags[key] = fmt.Sprintf(`"%s-%s"`, b.etagPrefix, sha256HexBytes(data)[:16])
	b.inner.mu.Unlock()
	return nil
}
func (b *prefixedETagFaultBackend) Get(ctx context.Context, key string) ([]byte, error) {
	return b.inner.Get(ctx, key)
}
func (b *prefixedETagFaultBackend) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	return b.inner.GetRange(ctx, key, offset, length)
}
func (b *prefixedETagFaultBackend) Stat(ctx context.Context, key string) (ObjectMeta, error) {
	return b.inner.Stat(ctx, key)
}
func (b *prefixedETagFaultBackend) GetRangeVerified(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (RangeResponse, error) {
	return b.inner.GetRangeVerified(ctx, key, offset, length, expectedSize, expectedETag)
}

func TestOpenRemoteSnapshot_FailoverManifestReplicaScopesETagPins(t *testing.T) {
	ctx := context.Background()
	srcDir := t.TempDir()
	dbInst, err := treedb.Open(treedb.Options{Dir: srcDir})
	if err != nil {
		t.Fatalf("treedb.Open src: %v", err)
	}
	batch := dbInst.NewBatch()
	// Write incompressible values so the value-log segment spans > 3 4KiB blocks.
	for i := 0; i < 64; i++ {
		k := fmt.Sprintf("k-%04d", i)
		v := make([]byte, 512)
		for off := 0; off < len(v); off += sha256.Size {
			sum := sha256.Sum256([]byte(fmt.Sprintf("incompressible-%d-%d", i, off)))
			copy(v[off:], sum[:])
		}
		if err := batch.Set([]byte(k), v); err != nil {
			_ = batch.Close()
			_ = dbInst.Close()
			t.Fatalf("batch.Set: %v", err)
		}
	}
	if err := batch.WriteSync(); err != nil {
		_ = batch.Close()
		_ = dbInst.Close()
		t.Fatalf("batch.WriteSync: %v", err)
	}
	_ = batch.Close()

	primary := newPrefixedETagFaultBackend("primary")
	mirror := newPrefixedETagFaultBackend("mirror")
	const prefix = "replica-pin/test"
	manifest, err := PublishSnapshot(ctx, dbInst, srcDir, primary, prefix, PublishOptions{
		SnapshotID: "snap-replica-pin",
		BlockSize:  4 << 10,
	})
	_ = dbInst.Close()
	if err != nil {
		t.Fatalf("PublishSnapshot: %v", err)
	}
	if len(manifest.RemoteSegments) == 0 {
		t.Fatalf("expected at least 1 remote segment in manifest")
	}
	if _, _, err := MirrorSnapshot(ctx, primary, mirror, prefix, MirrorOptions{}); err != nil {
		t.Fatalf("MirrorSnapshot: %v", err)
	}

	var clockMu sync.Mutex
	now := time.Unix(1_700_000_000, 0)
	nowFn := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		now = now.Add(d)
		clockMu.Unlock()
	}

	fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{
		Cooldown:         5 * time.Second,
		FailureThreshold: 1,
		Now:              nowFn,
	})
	if err != nil {
		t.Fatalf("NewFailoverBackend: %v", err)
	}

	// Open remote snapshot while primary is offline so manifest is served by mirror ("f")
	// with mirror's distinct ETags.
	primary.inner.setFail(errors.New("primary AZ outage"))
	handle, err := OpenRemoteSnapshot(ctx, filepath.Join(t.TempDir(), "mount"), fb, prefix, OpenOptions{
		BlockSize: 4 << 10,
	})
	if err != nil {
		t.Fatalf("OpenRemoteSnapshot during primary outage: %v", err)
	}
	defer func() { _ = handle.Close() }()

	if len(handle.Readers) == 0 {
		t.Fatalf("expected mounted remote segment readers")
	}
	segReader := handle.Readers[0]

	// First block read while primary is down -> served from mirror ("f") matching mirror manifest ETag.
	buf0 := make([]byte, 32)
	if _, err := segReader.ReadAt(buf0, 0); err != nil {
		t.Fatalf("ReadAt block 0 from mirror: %v", err)
	}

	// Primary recovers and cooldown expires.
	primary.inner.setFail(nil)
	advance(10 * time.Second)
	primaryRangesBefore := primary.inner.ranges.Load()

	// Next uncached block must succeed on recovered primary ("p") despite primary's
	// ETag differing from the mirror manifest ETag!
	if segReader.Size() <= 4<<10 {
		t.Fatalf("expected segment > 4KiB to test second uncached block, got %d", segReader.Size())
	}
	buf1 := make([]byte, 32)
	if _, err := segReader.ReadAt(buf1, 4<<10); err != nil {
		t.Fatalf("ReadAt block 1 from recovered primary failed: %v", err)
	}
	if primary.inner.ranges.Load() <= primaryRangesBefore {
		t.Fatalf("expected recovered primary to serve block 1: before=%d after=%d", primaryRangesBefore, primary.inner.ranges.Load())
	}

	// Confirm primary latched its own ETag on block 1: mutating primary's ETag
	// must fail block 2 with ErrRemoteSnapshotStale.
	if segReader.Size() > 8<<10 {
		primary.inner.mu.Lock()
		primary.inner.etags[segReader.Key()] = `"primary-mutated-etag"`
		primary.inner.mu.Unlock()
		if _, err := segReader.ReadAt(make([]byte, 32), 8<<10); !errors.Is(err, ErrRemoteSnapshotStale) {
			t.Fatalf("ReadAt block 2 after primary ETag mutation err=%v, want ErrRemoteSnapshotStale", err)
		}
	}
}

func TestCachedRangeReaderAt_UnpinnedVerifiedMirrorCorruptBytesRejectedBeforePinning(t *testing.T) {
	ctx := context.Background()
	want := []byte("expected-verified-segment-content")
	corrupt := bytes.Repeat([]byte("X"), len(want))
	sha := sha256HexBytes(want)

	primary := &customETagVerifiedBackend{data: want, etag: `"primary-etag"`, rangeErr: context.DeadlineExceeded}
	mirror := &customETagVerifiedBackend{data: corrupt, etag: `"corrupt-mirror-strong-etag"`}
	fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{})
	if err != nil {
		t.Fatalf("NewFailoverBackend: %v", err)
	}
	r, err := NewCachedRangeReaderAt(fb, "seg.log", sha, int64(len(want)), RangeReaderOptions{
		ETag:    `"primary-etag"`,
		Context: ctx,
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt: %v", err)
	}
	defer func() { _ = r.Close() }()

	if _, err := r.ReadAt(make([]byte, len(want)), 0); !errors.Is(err, ErrRemoteSnapshotStale) {
		t.Fatalf("unpinned corrupt verified mirror err=%v, want ErrRemoteSnapshotStale", err)
	}
	// Fix mirror to valid bytes under a different strong ETag: must succeed now
	// (proving corrupt mirror's ETag was NOT pinned!).
	mirror.mu.Lock()
	mirror.data = append([]byte(nil), want...)
	mirror.etag = `"valid-mirror-strong-etag"`
	mirror.mu.Unlock()
	got := make([]byte, len(want))
	if _, err := r.ReadAt(got, 0); err != nil {
		t.Fatalf("ReadAt after mirror healed failed (corrupt ETag may have been pinned): %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("got=%q, want %q", got, want)
	}
}

func TestCachedRangeReaderAt_BaseOnlyMultiChunkServedFromSingleHashPass(t *testing.T) {
	ctx := context.Background()
	const objSize = verifyObjectChunkBytes + (512 << 10) // 1.5 MiB -> exactly 2 verification chunks
	want := make([]byte, objSize)
	for i := range want {
		want[i] = byte((i*31 + 17) & 0xff)
	}
	sha := sha256HexBytes(want)

	primary := &failGetRangePlainBackend{data: want, etag: `"primary-etag"`, rangeErr: context.DeadlineExceeded}
	mirror := &failGetRangePlainBackend{data: want, etag: `"mirror-etag"`}
	fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{})
	if err != nil {
		t.Fatalf("NewFailoverBackend: %v", err)
	}
	r, err := NewCachedRangeReaderAt(fb, "big.log", sha, int64(len(want)), RangeReaderOptions{
		BlockSize: 64 << 10,
		ETag:      `"primary-etag"`,
		Context:   ctx,
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt: %v", err)
	}
	defer func() { _ = r.Close() }()

	// Read a range inside chunk 2 (offset > 1 MiB).
	const readOff = verifyObjectChunkBytes + (128 << 10)
	got := make([]byte, 4096)
	if _, err := r.ReadAt(got, readOff); err != nil {
		t.Fatalf("ReadAt chunk 2: %v", err)
	}
	if !bytes.Equal(got, want[readOff:readOff+int64(len(got))]) {
		t.Fatalf("chunk 2 bytes mismatch")
	}
	// Must have issued exactly 2 GetRange calls (the 2 chunks of the single hash pass)
	// and ZERO post-hash re-reads.
	if calls := mirror.getRangeCalls.Load(); calls != 2 {
		t.Fatalf("mirror.getRangeCalls=%d, want 2 (no post-hash re-read)", calls)
	}
}

func TestCachedRangeReaderAt_BaseOnlyMirrorWeakETagAcceptedAfterDigestMatch(t *testing.T) {
	ctx := context.Background()
	want := []byte("weak-etag-base-only-mirror-payload")
	sha := sha256HexBytes(want)

	primary := &failGetRangePlainBackend{data: want, etag: `"primary-strong"`, rangeErr: context.DeadlineExceeded}
	mirror := &failGetRangePlainBackend{data: want, etag: `W/"weak-mirror-etag"`}
	fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{})
	if err != nil {
		t.Fatalf("NewFailoverBackend: %v", err)
	}
	r, err := NewCachedRangeReaderAt(fb, "seg.log", sha, int64(len(want)), RangeReaderOptions{
		ETag:    `"primary-strong"`,
		Context: ctx,
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt: %v", err)
	}
	defer func() { _ = r.Close() }()

	got := make([]byte, len(want))
	if _, err := r.ReadAt(got, 0); err != nil {
		t.Fatalf("ReadAt weak-ETag base-only mirror failed: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("got=%q, want %q", got, want)
	}
}

type mutateAfterStatBaseBackend struct {
	statData  []byte
	rangeData []byte
	etag      string
}

func (b *mutateAfterStatBaseBackend) Put(context.Context, string, []byte, string) error {
	return errors.ErrUnsupported
}
func (b *mutateAfterStatBaseBackend) Get(context.Context, string) ([]byte, error) {
	return append([]byte(nil), b.rangeData...), nil
}
func (b *mutateAfterStatBaseBackend) Stat(context.Context, string) (ObjectMeta, error) {
	return ObjectMeta{Size: int64(len(b.statData)), ETag: b.etag}, nil
}
func (b *mutateAfterStatBaseBackend) GetRange(_ context.Context, _ string, offset, length int64) ([]byte, error) {
	end := min(offset+length, int64(len(b.rangeData)))
	return append([]byte(nil), b.rangeData[offset:end]...), nil
}

func TestCachedRangeReaderAt_BaseOnlyUnpinnedEmptyETagCorruptMirrorAndTOCTOURejected(t *testing.T) {
	ctx := context.Background()
	want := []byte("unpinned-base-only-digest-verified")
	corrupt := bytes.Repeat([]byte("Q"), len(want))
	sha := sha256HexBytes(want)

	t.Run("unpinned_empty_etag_corrupt_mirror_rejected", func(t *testing.T) {
		primary := &failGetRangePlainBackend{data: want, etag: "", rangeErr: context.DeadlineExceeded}
		mirror := &failGetRangePlainBackend{data: corrupt, etag: ""}
		fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		r, err := NewCachedRangeReaderAt(fb, "seg.log", sha, int64(len(want)), RangeReaderOptions{
			Context: ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt: %v", err)
		}
		defer func() { _ = r.Close() }()
		if _, err := r.ReadAt(make([]byte, len(want)), 0); !errors.Is(err, ErrRemoteSnapshotStale) {
			t.Fatalf("unpinned empty-ETag corrupt mirror err=%v, want ErrRemoteSnapshotStale", err)
		}
	})

	t.Run("pinned_base_only_mutation_after_stat_rejected", func(t *testing.T) {
		primary := &mutateAfterStatBaseBackend{statData: want, rangeData: corrupt, etag: `"pinned-etag"`}
		mirror := &failGetRangePlainBackend{data: want, etag: `"mirror-etag"`}
		fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		r, err := NewCachedRangeReaderAt(fb, "seg.log", sha, int64(len(want)), RangeReaderOptions{
			ETag:    `"pinned-etag"`,
			Context: ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt: %v", err)
		}
		defer func() { _ = r.Close() }()
		if _, err := r.ReadAt(make([]byte, len(want)), 0); !errors.Is(err, ErrRemoteSnapshotStale) {
			t.Fatalf("pinned base-only Stat->GetRange TOCTOU err=%v, want ErrRemoteSnapshotStale", err)
		}
	})
}

func TestOpenSplitSet_FailoverManifestReplicaScopesAssetETagPins(t *testing.T) {
	ctx := context.Background()
	const blockSize = 4 << 10
	assetData := make([]byte, 3*blockSize)
	for i := range assetData {
		assetData[i] = byte((i*29 + 13) & 0xff)
	}
	assetSHA := sha256HexBytes(assetData)

	primary := newPrefixedETagFaultBackend("primary")
	mirror := newPrefixedETagFaultBackend("mirror")
	const prefix = "splitset-pin/test"
	const splitPrefix = "splits/s1"
	const assetKey = "objects/aa/postings.tca"
	fullAssetKey := joinPrefixKey(joinPrefixKey(prefix, splitPrefix), assetKey)

	if err := primary.Put(ctx, fullAssetKey, assetData, "application/octet-stream"); err != nil {
		t.Fatalf("seed primary asset: %v", err)
	}
	if err := mirror.Put(ctx, fullAssetKey, assetData, "application/octet-stream"); err != nil {
		t.Fatalf("seed mirror asset: %v", err)
	}
	primaryMeta, err := primary.Stat(ctx, fullAssetKey)
	if err != nil {
		t.Fatalf("stat primary asset: %v", err)
	}
	mirrorMeta, err := mirror.Stat(ctx, fullAssetKey)
	if err != nil {
		t.Fatalf("stat mirror asset: %v", err)
	}
	if primaryMeta.ETag == mirrorMeta.ETag {
		t.Fatalf("expected distinct primary and mirror ETags, both %q", primaryMeta.ETag)
	}

	writeManifest := func(b Backend, etag string) {
		m := SplitSetManifest{
			SchemaVersion: SplitSetManifestSchemaVersion,
			SetID:         "ss-replica-pin",
			Splits: []SplitDescriptor{{
				SplitID: "s1",
				Prefix:  splitPrefix,
				Assets: []RemoteObjectRef{{
					Path:      "postings.tca",
					ObjectKey: assetKey,
					Bytes:     int64(len(assetData)),
					SHA256:    assetSHA,
					ETag:      etag,
				}},
			}},
		}
		raw, err := json.Marshal(m)
		if err != nil {
			t.Fatalf("marshal splitset: %v", err)
		}
		if err := b.Put(ctx, joinPrefixKey(prefix, DefaultSplitSetFileName), raw, "application/json"); err != nil {
			t.Fatalf("put splitset manifest: %v", err)
		}
	}
	writeManifest(primary, primaryMeta.ETag)
	writeManifest(mirror, mirrorMeta.ETag)

	var clockMu sync.Mutex
	now := time.Unix(1_700_000_000, 0)
	nowFn := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		now = now.Add(d)
		clockMu.Unlock()
	}

	fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{
		Cooldown:         5 * time.Second,
		FailureThreshold: 1,
		Now:              nowFn,
	})
	if err != nil {
		t.Fatalf("NewFailoverBackend: %v", err)
	}

	// Open split-set while primary is down so splitset.json is served from mirror ("f")
	// carrying mirror's asset ETag.
	primary.inner.setFail(errors.New("primary outage"))
	ss, err := OpenSplitSet(ctx, t.TempDir(), fb, prefix, SplitSetOpenOptions{
		OpenSplits: true,
		OpenOptions: OpenOptions{
			BlockSize: blockSize,
		},
	})
	if err != nil {
		t.Fatalf("OpenSplitSet during primary outage: %v", err)
	}
	defer func() { _ = ss.Close() }()

	split, ok := ss.SplitByID("s1")
	if !ok {
		t.Fatalf("missing split s1")
	}
	rd, ok := split.AssetReader("postings.tca")
	if !ok {
		t.Fatalf("missing asset reader postings.tca")
	}

	// Block 0 served from mirror ("f") matching mirror manifest ETag.
	buf0 := make([]byte, 32)
	if _, err := rd.ReadAt(buf0, 0); err != nil {
		t.Fatalf("ReadAt block 0 from mirror: %v", err)
	}
	if !bytes.Equal(buf0, assetData[:32]) {
		t.Fatalf("block 0 mismatch")
	}

	// Primary recovers and cooldown expires.
	primary.inner.setFail(nil)
	advance(10 * time.Second)
	primaryRangesBefore := primary.inner.ranges.Load()

	// Block 1 must succeed on recovered primary ("p") with distinct primary ETag!
	buf1 := make([]byte, 32)
	if _, err := rd.ReadAt(buf1, blockSize); err != nil {
		t.Fatalf("ReadAt block 1 from recovered primary failed: %v", err)
	}
	if !bytes.Equal(buf1, assetData[blockSize:blockSize+32]) {
		t.Fatalf("block 1 mismatch")
	}
	if primary.inner.ranges.Load() <= primaryRangesBefore {
		t.Fatalf("expected recovered primary to serve block 1: before=%d after=%d", primaryRangesBefore, primary.inner.ranges.Load())
	}
}

type delayedChunkVerifiedBackend struct {
	data        []byte
	etag        string
	perOpDelay  time.Duration
	rangeCalls  atomic.Int64
	bytesServed atomic.Int64
}

func (b *delayedChunkVerifiedBackend) Put(context.Context, string, []byte, string) error {
	return errors.ErrUnsupported
}
func (b *delayedChunkVerifiedBackend) Get(context.Context, string) ([]byte, error) {
	return append([]byte(nil), b.data...), nil
}
func (b *delayedChunkVerifiedBackend) GetRange(context.Context, string, int64, int64) ([]byte, error) {
	return nil, errors.ErrUnsupported
}
func (b *delayedChunkVerifiedBackend) Stat(context.Context, string) (ObjectMeta, error) {
	return ObjectMeta{Size: int64(len(b.data)), ETag: b.etag}, nil
}
func (b *delayedChunkVerifiedBackend) GetRangeVerified(ctx context.Context, _ string, offset, length, expectedSize int64, expectedETag string) (RangeResponse, error) {
	b.rangeCalls.Add(1)
	if b.perOpDelay > 0 {
		select {
		case <-time.After(b.perOpDelay):
		case <-ctx.Done():
			return RangeResponse{}, ctx.Err()
		}
	}
	if expectedSize >= 0 && int64(len(b.data)) != expectedSize {
		return RangeResponse{}, ErrRemoteSnapshotStale
	}
	if expectedETag != "" && !etagsMatch(normalizeETag(b.etag), expectedETag) {
		return RangeResponse{}, ErrRemoteSnapshotStale
	}
	end := min(offset+length, int64(len(b.data)))
	out := append([]byte(nil), b.data[offset:end]...)
	b.bytesServed.Add(int64(len(out)))
	return RangeResponse{Data: out, TotalSize: int64(len(b.data)), ETag: b.etag}, nil
}

func TestCachedRangeReaderAt_PrimaryTimeoutAppliedPerOpAcrossMultiChunkVerify(t *testing.T) {
	ctx := context.Background()
	// 2.5 MiB -> 3 verification chunks (1 MiB + 1 MiB + 0.5 MiB).
	// Each chunk takes 25ms (< 60ms PrimaryTimeout), while total is ~75ms (> 60ms).
	const objSize = 2*verifyObjectChunkBytes + (512 << 10)
	want := make([]byte, objSize)
	for i := range want {
		want[i] = byte((i*17 + 5) & 0xff)
	}
	sha := sha256HexBytes(want)

	primary := &delayedChunkVerifiedBackend{
		data:       want,
		etag:       `"primary-multichunk"`,
		perOpDelay: 25 * time.Millisecond,
	}
	mirror := NewMemoryBackend()
	fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{
		PrimaryTimeout:   60 * time.Millisecond,
		FailureThreshold: 1,
	})
	if err != nil {
		t.Fatalf("NewFailoverBackend: %v", err)
	}
	r, err := NewCachedRangeReaderAt(fb, "multichunk.log", sha, int64(len(want)), RangeReaderOptions{
		BlockSize: 64 << 10,
		Context:   ctx,
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt: %v", err)
	}
	defer func() { _ = r.Close() }()

	got := make([]byte, 4096)
	const off = 2*verifyObjectChunkBytes + (64 << 10)
	if _, err := r.ReadAt(got, off); err != nil {
		t.Fatalf("multi-chunk ReadAt failed despite each op < PrimaryTimeout: %v", err)
	}
	if !bytes.Equal(got, want[off:off+int64(len(got))]) {
		t.Fatalf("chunk 3 bytes mismatch")
	}
	st := fb.Stats()
	if st.CircuitOpen || st.CircuitTrips != 0 || st.FallbackReads != 0 || st.PrimaryReads != 1 {
		t.Fatalf("unexpected failover stats: %+v", st)
	}
	if primary.rangeCalls.Load() != 3 {
		t.Fatalf("primary.rangeCalls=%d, want 3", primary.rangeCalls.Load())
	}
}

func TestCachedRangeReaderAt_UnpinnedMultiChunkVerifiedReplicaWithoutETag(t *testing.T) {
	ctx := context.Background()
	const objSize = verifyObjectChunkBytes + (256 << 10) // 1.25 MiB -> 2 chunks
	want := make([]byte, objSize)
	for i := range want {
		want[i] = byte((i*41 + 9) & 0xff)
	}
	sha := sha256HexBytes(want)

	t.Run("valid_bytes_without_etag_succeeds_without_pin", func(t *testing.T) {
		primary := &delayedChunkVerifiedBackend{data: want, etag: ""}
		mirror := NewMemoryBackend()
		fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		r, err := NewCachedRangeReaderAt(fb, "noetag.log", sha, int64(len(want)), RangeReaderOptions{
			BlockSize: 64 << 10,
			Context:   ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt: %v", err)
		}
		defer func() { _ = r.Close() }()

		got := make([]byte, 4096)
		const off = verifyObjectChunkBytes + (32 << 10)
		if _, err := r.ReadAt(got, off); err != nil {
			t.Fatalf("ReadAt unpinned multi-chunk verified replica without ETag failed: %v", err)
		}
		if !bytes.Equal(got, want[off:off+int64(len(got))]) {
			t.Fatalf("bytes mismatch")
		}
		if fb.Stats().FallbackReads != 0 {
			t.Fatalf("unexpected fallback reads: %+v", fb.Stats())
		}
	})

	t.Run("corrupt_bytes_without_etag_rejected", func(t *testing.T) {
		corrupt := append([]byte(nil), want...)
		corrupt[len(corrupt)-1] ^= 0xff
		primary := &delayedChunkVerifiedBackend{data: corrupt, etag: ""}
		fb, err := NewFailoverBackend(primary, NewMemoryBackend(), FailoverOptions{})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		r, err := NewCachedRangeReaderAt(fb, "noetag.log", sha, int64(len(want)), RangeReaderOptions{
			BlockSize: 64 << 10,
			Context:   ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt: %v", err)
		}
		defer func() { _ = r.Close() }()
		if _, err := r.ReadAt(make([]byte, 4096), 0); !errors.Is(err, ErrRemoteSnapshotStale) {
			t.Fatalf("corrupt multi-chunk without ETag err=%v, want ErrRemoteSnapshotStale", err)
		}
	})
}

type countingGatedBaseBackend struct {
	data          []byte
	etag          string
	statCalls     atomic.Int64
	rangeCalls    atomic.Int64
	bytesServed   atomic.Int64
	firstRangeHit chan struct{}
	releaseRange  chan struct{}
	once          sync.Once
}

func (b *countingGatedBaseBackend) Put(context.Context, string, []byte, string) error {
	return errors.ErrUnsupported
}
func (b *countingGatedBaseBackend) Get(context.Context, string) ([]byte, error) {
	return append([]byte(nil), b.data...), nil
}
func (b *countingGatedBaseBackend) Stat(context.Context, string) (ObjectMeta, error) {
	b.statCalls.Add(1)
	return ObjectMeta{Size: int64(len(b.data)), ETag: b.etag}, nil
}
func (b *countingGatedBaseBackend) GetRange(ctx context.Context, _ string, offset, length int64) ([]byte, error) {
	b.rangeCalls.Add(1)
	if b.firstRangeHit != nil {
		b.once.Do(func() { close(b.firstRangeHit) })
	}
	if b.releaseRange != nil {
		select {
		case <-b.releaseRange:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	end := min(offset+length, int64(len(b.data)))
	out := append([]byte(nil), b.data[offset:end]...)
	b.bytesServed.Add(int64(len(out)))
	return out, nil
}

func TestCachedRangeReaderAt_BaseOnlyFailoverCoalescingAndBlockCaching(t *testing.T) {
	ctx := context.Background()
	const blockSize = 64 << 10
	const numBlocks = 4
	want := make([]byte, numBlocks*blockSize)
	for i := range want {
		want[i] = byte((i*53 + 11) & 0xff)
	}
	sha := sha256HexBytes(want)

	t.Run("sequential_disjoint_blocks_download_once", func(t *testing.T) {
		primary := &countingGatedBaseBackend{data: want, etag: `"base-seq"`}
		mirror := &countingGatedBaseBackend{data: want, etag: `"mirror-seq"`}
		fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		ramCache := NewSharedRangeBlockCache(4 << 20)
		r, err := NewCachedRangeReaderAt(fb, "seg.log", sha, int64(len(want)), RangeReaderOptions{
			BlockSize: blockSize,
			RAMCache:  ramCache,
			Context:   ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt: %v", err)
		}
		defer func() { _ = r.Close() }()

		for blk := 0; blk < numBlocks; blk++ {
			off := int64(blk) * blockSize
			got := make([]byte, 32)
			if _, err := r.ReadAt(got, off); err != nil {
				t.Fatalf("ReadAt block %d: %v", blk, err)
			}
			if !bytes.Equal(got, want[off:off+32]) {
				t.Fatalf("block %d mismatch", blk)
			}
		}
		if primary.rangeCalls.Load() != 1 || primary.bytesServed.Load() != int64(len(want)) {
			t.Fatalf("sequential base-only downloads: calls=%d bytes=%d, want (1, %d)", primary.rangeCalls.Load(), primary.bytesServed.Load(), len(want))
		}
	})

	t.Run("concurrent_disjoint_blocks_coalesce_to_single_download", func(t *testing.T) {
		primary := &countingGatedBaseBackend{
			data:          want,
			etag:          `"base-conc"`,
			firstRangeHit: make(chan struct{}),
			releaseRange:  make(chan struct{}),
		}
		mirror := &countingGatedBaseBackend{data: want, etag: `"mirror-conc"`}
		fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		ramCache := NewSharedRangeBlockCache(4 << 20)
		r, err := NewCachedRangeReaderAt(fb, "seg.log", sha, int64(len(want)), RangeReaderOptions{
			BlockSize: blockSize,
			RAMCache:  ramCache,
			Context:   ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt: %v", err)
		}
		defer func() { _ = r.Close() }()

		errs := make(chan error, numBlocks)
		for blk := 0; blk < numBlocks; blk++ {
			off := int64(blk) * blockSize
			go func(off int64) {
				got := make([]byte, 32)
				if _, err := r.ReadAt(got, off); err != nil {
					errs <- err
					return
				}
				if !bytes.Equal(got, want[off:off+32]) {
					errs <- fmt.Errorf("mismatch at off %d", off)
					return
				}
				errs <- nil
			}(off)
		}
		<-primary.firstRangeHit
		// Give sibling goroutines time to queue on the in-flight verification pass.
		time.Sleep(15 * time.Millisecond)
		close(primary.releaseRange)

		for i := 0; i < numBlocks; i++ {
			if err := <-errs; err != nil {
				t.Fatalf("concurrent ReadAt err: %v", err)
			}
		}
		if primary.rangeCalls.Load() != 1 || primary.bytesServed.Load() != int64(len(want)) {
			t.Fatalf("concurrent base-only downloads: calls=%d bytes=%d, want (1, %d)", primary.rangeCalls.Load(), primary.bytesServed.Load(), len(want))
		}
	})

	t.Run("disable_data_cache_does_not_populate_cache", func(t *testing.T) {
		primary := &countingGatedBaseBackend{data: want, etag: `"base-nocache"`}
		mirror := &countingGatedBaseBackend{data: want, etag: `"mirror-nocache"`}
		fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		ramCache := NewSharedRangeBlockCache(4 << 20)

		// Default (AllowRepeatedFullObjectVerify=false): each unpinned base-only
		// replica allows at most one unretained pass (block 0 on primary, block 1
		// on mirror) without populating RAMCache; block 2 fails closed with
		// ErrUnsupported and zero additional backend downloads.
		rFailClosed, err := NewCachedRangeReaderAt(fb, "seg.log", sha, int64(len(want)), RangeReaderOptions{
			BlockSize:        blockSize,
			RAMCache:         ramCache,
			DisableDataCache: true,
			Context:          ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt fail-closed: %v", err)
		}
		defer func() { _ = rFailClosed.Close() }()
		if _, err := rFailClosed.ReadAt(make([]byte, 32), 0); err != nil {
			t.Fatalf("ReadAt block 0: %v", err)
		}
		if _, err := rFailClosed.ReadAt(make([]byte, 32), blockSize); err != nil {
			t.Fatalf("ReadAt block 1 (mirror pass): %v", err)
		}
		if _, err := rFailClosed.ReadAt(make([]byte, 32), 2*blockSize); !errors.Is(err, errors.ErrUnsupported) {
			t.Fatalf("ReadAt block 2 default DisableDataCache err=%v, want ErrUnsupported", err)
		}
		if ramCache.Len() != 0 || primary.rangeCalls.Load() != 1 || mirror.rangeCalls.Load() != 1 {
			t.Fatalf("fail-closed DisableDataCache: ramLen=%d primaryCalls=%d mirrorCalls=%d, want (0, 1, 1)", ramCache.Len(), primary.rangeCalls.Load(), mirror.rangeCalls.Load())
		}

		// Opt-in (AllowRepeatedFullObjectVerify=true): allows repeated digest-verified passes.
		rOptIn, err := NewCachedRangeReaderAt(fb, "seg.log", sha, int64(len(want)), RangeReaderOptions{
			BlockSize:                     blockSize,
			RAMCache:                      ramCache,
			DisableDataCache:              true,
			AllowRepeatedFullObjectVerify: true,
			Context:                       ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt opt-in: %v", err)
		}
		defer func() { _ = rOptIn.Close() }()
		for blk := 0; blk < 2; blk++ {
			off := int64(blk) * blockSize
			got := make([]byte, 32)
			if _, err := rOptIn.ReadAt(got, off); err != nil {
				t.Fatalf("ReadAt opt-in block %d: %v", blk, err)
			}
		}
		if ramCache.Len() != 0 {
			t.Fatalf("expected RAMCache untouched with DisableDataCache=true, got %d entries", ramCache.Len())
		}
		if primary.rangeCalls.Load() != 3 {
			t.Fatalf("DisableDataCache opt-in total rangeCalls=%d, want 3", primary.rangeCalls.Load())
		}
	})
}

type gatedFaultBaseBackend struct {
	mu           sync.Mutex
	data         []byte
	etag         string
	statErr      error
	rangeErr     error
	delay        time.Duration
	statCalls    atomic.Int64
	rangeCalls   atomic.Int64
	bytesServed  atomic.Int64
	onFirstRange chan struct{}
	releaseRange chan struct{}
	once         sync.Once
}

func (b *gatedFaultBaseBackend) Put(context.Context, string, []byte, string) error {
	return errors.ErrUnsupported
}
func (b *gatedFaultBaseBackend) Get(context.Context, string) ([]byte, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]byte(nil), b.data...), nil
}
func (b *gatedFaultBaseBackend) Stat(ctx context.Context, _ string) (ObjectMeta, error) {
	b.statCalls.Add(1)
	b.mu.Lock()
	err := b.statErr
	size := int64(len(b.data))
	etag := b.etag
	b.mu.Unlock()
	if err != nil {
		return ObjectMeta{}, err
	}
	return ObjectMeta{Size: size, ETag: etag}, nil
}
func (b *gatedFaultBaseBackend) GetRange(ctx context.Context, _ string, offset, length int64) ([]byte, error) {
	b.rangeCalls.Add(1)
	if b.onFirstRange != nil {
		b.once.Do(func() { close(b.onFirstRange) })
	}
	if b.releaseRange != nil {
		select {
		case <-b.releaseRange:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	b.mu.Lock()
	d := b.delay
	err := b.rangeErr
	data := b.data
	b.mu.Unlock()
	if d > 0 {
		select {
		case <-time.After(d):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if err != nil {
		return nil, err
	}
	end := min(offset+length, int64(len(data)))
	out := append([]byte(nil), data[offset:end]...)
	b.bytesServed.Add(int64(len(out)))
	return out, nil
}

func TestCachedRangeReaderAt_PerReplicaFlightIsolation(t *testing.T) {
	ctx := context.Background()
	const blockSize = 64 << 10
	want := make([]byte, 2*blockSize)
	for i := range want {
		want[i] = byte((i*13 + 7) & 0xff)
	}
	corrupt := bytes.Repeat([]byte("X"), len(want))
	sha := sha256HexBytes(want)

	var clockMu sync.Mutex
	now := time.Unix(1_700_000_000, 0)
	nowFn := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		now = now.Add(d)
		clockMu.Unlock()
	}

	primary := &gatedFaultBaseBackend{data: want, etag: `"p-ok"`}
	mirror := &gatedFaultBaseBackend{
		data:         corrupt,
		etag:         `"m-corrupt"`,
		onFirstRange: make(chan struct{}),
		releaseRange: make(chan struct{}),
	}
	fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{
		Cooldown:         5 * time.Second,
		FailureThreshold: 1,
		Now:              nowFn,
	})
	if err != nil {
		t.Fatalf("NewFailoverBackend: %v", err)
	}
	// Open circuit so goroutine 1 routes directly to mirror ("f").
	fb.mu.Lock()
	fb.consecutiveFailures = 1
	fb.openUntil = now.Add(5 * time.Second)
	fb.mu.Unlock()

	r, err := NewCachedRangeReaderAt(fb, "seg.log", sha, int64(len(want)), RangeReaderOptions{
		BlockSize: blockSize,
		RAMCache:  NewSharedRangeBlockCache(4 << 20),
		Context:   ctx,
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt: %v", err)
	}
	defer func() { _ = r.Close() }()

	// Goroutine 1 starts a mirror ("f") flight that will fail with ErrRemoteSnapshotStale.
	mirrorErrCh := make(chan error, 1)
	go func() {
		_, rerr := r.ReadAt(make([]byte, 32), 0)
		mirrorErrCh <- rerr
	}()
	<-mirror.onFirstRange

	// Advance clock past cooldown so goroutine 2 becomes a half-open primary ("p") probe.
	advance(10 * time.Second)
	got := make([]byte, 32)
	if _, err := r.ReadAt(got, blockSize); err != nil {
		close(mirror.releaseRange)
		t.Fatalf("half-open primary probe blocked/failed by mirror flight: %v", err)
	}
	if !bytes.Equal(got, want[blockSize:blockSize+32]) {
		close(mirror.releaseRange)
		t.Fatalf("primary probe bytes mismatch")
	}

	close(mirror.releaseRange)
	if merr := <-mirrorErrCh; !errors.Is(merr, ErrRemoteSnapshotStale) {
		t.Fatalf("mirror flight err=%v, want ErrRemoteSnapshotStale", merr)
	}
}

func TestCachedRangeReaderAt_CoalescedPrimaryFailureCountedOnceInCircuitBreaker(t *testing.T) {
	ctx := context.Background()
	const blockSize = 64 << 10
	const workers = 4
	want := make([]byte, workers*blockSize)
	for i := range want {
		want[i] = byte((i*23 + 3) & 0xff)
	}
	sha := sha256HexBytes(want)

	for _, tc := range []struct {
		name           string
		primaryTimeout time.Duration
		primaryDelay   time.Duration
		primaryErr     error
	}{
		{
			name:       "transient_error_counted_once",
			primaryErr: errors.New("primary 503"),
		},
		{
			name:           "primary_timeout_counted_once",
			primaryTimeout: 25 * time.Millisecond,
			primaryDelay:   80 * time.Millisecond,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			primary := &gatedFaultBaseBackend{
				data:         want,
				etag:         `"p-fail"`,
				rangeErr:     tc.primaryErr,
				delay:        tc.primaryDelay,
				onFirstRange: make(chan struct{}),
				releaseRange: make(chan struct{}),
			}
			mirror := &gatedFaultBaseBackend{data: want, etag: `"m-ok"`}
			fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{
				FailureThreshold: 2,
				PrimaryTimeout:   tc.primaryTimeout,
				Cooldown:         time.Minute,
			})
			if err != nil {
				t.Fatalf("NewFailoverBackend: %v", err)
			}
			r, err := NewCachedRangeReaderAt(fb, "seg.log", sha, int64(len(want)), RangeReaderOptions{
				BlockSize: blockSize,
				RAMCache:  NewSharedRangeBlockCache(4 << 20),
				Context:   ctx,
			})
			if err != nil {
				t.Fatalf("NewCachedRangeReaderAt: %v", err)
			}
			defer func() { _ = r.Close() }()

			errs := make(chan error, workers)
			for i := 0; i < workers; i++ {
				off := int64(i) * blockSize
				go func(off int64) {
					got := make([]byte, 32)
					if _, err := r.ReadAt(got, off); err != nil {
						errs <- err
						return
					}
					if !bytes.Equal(got, want[off:off+32]) {
						errs <- fmt.Errorf("bytes mismatch at %d", off)
						return
					}
					errs <- nil
				}(off)
			}
			<-primary.onFirstRange
			time.Sleep(15 * time.Millisecond)
			close(primary.releaseRange)

			for i := 0; i < workers; i++ {
				if err := <-errs; err != nil {
					t.Fatalf("worker err: %v", err)
				}
			}
			st := fb.Stats()
			if st.PrimaryErrors != 1 || st.CircuitTrips != 0 || st.CircuitOpen || fb.consecutiveFailures != 1 {
				t.Fatalf("coalesced failure overcounted in circuit breaker: stats=%+v consecutiveFailures=%d, want PrimaryErrors=1 CircuitTrips=0 CircuitOpen=false consecutiveFailures=1", st, fb.consecutiveFailures)
			}
			if primary.rangeCalls.Load() != 1 {
				t.Fatalf("primary.rangeCalls=%d, want 1", primary.rangeCalls.Load())
			}
		})
	}
}

func TestCachedRangeReaderAt_HalfOpenProbeCacheHitDoesNotCloseCircuit(t *testing.T) {
	ctx := context.Background()
	const blockSize = 64 << 10
	want := make([]byte, 2*blockSize)
	for i := range want {
		want[i] = byte((i*37 + 5) & 0xff)
	}
	sha := sha256HexBytes(want)

	var clockMu sync.Mutex
	now := time.Unix(1_700_000_000, 0)
	nowFn := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		now = now.Add(d)
		clockMu.Unlock()
	}

	primary := &gatedFaultBaseBackend{data: want, etag: `"p-down"`, statErr: errors.New("primary still down")}
	mirror := &gatedFaultBaseBackend{data: want, etag: `"m-ok"`}
	fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{
		Cooldown:         5 * time.Second,
		FailureThreshold: 1,
		Now:              nowFn,
	})
	if err != nil {
		t.Fatalf("NewFailoverBackend: %v", err)
	}
	// Open circuit initially.
	fb.mu.Lock()
	fb.consecutiveFailures = 1
	fb.openUntil = now.Add(5 * time.Second)
	fb.mu.Unlock()

	// Use DiskCache only (RAMCache=nil) so block 0 read via mirror retains the verified
	// spool on reader r while block 1 is NOT in remotereader's RAMCache/DiskCache.
	diskCache, err := NewDiskRangeBlockCache(t.TempDir())
	if err != nil {
		t.Fatalf("NewDiskRangeBlockCache: %v", err)
	}
	r, err := NewCachedRangeReaderAt(fb, "seg.log", sha, int64(len(want)), RangeReaderOptions{
		BlockSize: blockSize,
		DiskCache: diskCache,
		Context:   ctx,
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt: %v", err)
	}
	defer func() { _ = r.Close() }()

	// Block 0 reads from mirror (circuit open) and installs the verified spool on r.
	if _, err := r.ReadAt(make([]byte, 32), 0); err != nil {
		t.Fatalf("ReadAt block 0 from mirror: %v", err)
	}

	// Cooldown expires; block 1 misses remotereader's DiskCache, enters rangeSource.read
	// as a half-open primary probe, and hits r's retained verified spool without contacting primary.
	advance(10 * time.Second)
	got1 := make([]byte, 32)
	if _, err := r.ReadAt(got1, blockSize); err != nil {
		t.Fatalf("ReadAt block 1 from spool during half-open probe: %v", err)
	}
	if !bytes.Equal(got1, want[blockSize:blockSize+32]) {
		t.Fatalf("block 1 bytes mismatch")
	}
	if primary.statCalls.Load() != 0 || fb.Stats().PrimaryReads != 0 {
		t.Fatalf("spool hit unexpectedly contacted primary: statCalls=%d stats=%+v", primary.statCalls.Load(), fb.Stats())
	}
	fb.mu.Lock()
	consec := fb.consecutiveFailures
	openUntilZero := fb.openUntil.IsZero()
	probeInFlight := fb.probeInFlight
	fb.mu.Unlock()
	if consec != 1 || openUntilZero || probeInFlight {
		t.Fatalf("half-open probe spool hit closed/corrupted circuit: consec=%d openUntilZero=%v probeInFlight=%v", consec, openUntilZero, probeInFlight)
	}
}

func TestCachedRangeReaderAt_BaseOnlyLargerThanRAMCacheRetainsBoundedSpoolAndCleansUpOnClose(t *testing.T) {
	ctx := context.Background()
	const blockSize = 64 << 10
	const numBlocks = 4
	want := make([]byte, numBlocks*blockSize) // 256 KiB
	for i := range want {
		want[i] = byte((i*43 + 19) & 0xff)
	}
	sha := sha256HexBytes(want)

	t.Run("larger_than_ram_cache_downloads_once_and_cleans_up_spool_on_close", func(t *testing.T) {
		origMemCap := maxInMemoryVerifyBufferBytes
		maxInMemoryVerifyBufferBytes = 64 << 10 // force disk temp spool for 256 KiB object
		t.Cleanup(func() { maxInMemoryVerifyBufferBytes = origMemCap })

		spoolDir := t.TempDir()
		t.Setenv("TMPDIR", spoolDir)
		t.Setenv("TMP", spoolDir)
		t.Setenv("TEMP", spoolDir)

		usedBefore := baseVerifySpoolUsedBytes.Load()
		primary := &countingGatedBaseBackend{data: want, etag: `"p-big"`}
		mirror := &countingGatedBaseBackend{data: want, etag: `"m-big"`}
		fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		// RAMCache is strictly smaller (128 KiB) than the 256 KiB object.
		ramCache := NewSharedRangeBlockCache(2 * blockSize)
		r, err := NewCachedRangeReaderAt(fb, "seg.log", sha, int64(len(want)), RangeReaderOptions{
			BlockSize: blockSize,
			RAMCache:  ramCache,
			Context:   ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt: %v", err)
		}

		// Read all 4 blocks sequentially twice (evicting earlier blocks from 2-block RAMCache).
		for pass := 0; pass < 2; pass++ {
			for blk := 0; blk < numBlocks; blk++ {
				off := int64(blk) * blockSize
				got := make([]byte, 32)
				if _, err := r.ReadAt(got, off); err != nil {
					_ = r.Close()
					t.Fatalf("pass %d block %d ReadAt: %v", pass, blk, err)
				}
				if !bytes.Equal(got, want[off:off+32]) {
					_ = r.Close()
					t.Fatalf("pass %d block %d bytes mismatch", pass, blk)
				}
			}
		}
		if primary.rangeCalls.Load() != 1 || primary.bytesServed.Load() != int64(len(want)) {
			_ = r.Close()
			t.Fatalf("expected single download via retained spool: calls=%d bytes=%d, want (1, %d)", primary.rangeCalls.Load(), primary.bytesServed.Load(), len(want))
		}
		if gotUsed := baseVerifySpoolUsedBytes.Load() - usedBefore; gotUsed != int64(len(want)) {
			_ = r.Close()
			t.Fatalf("reserved spool budget delta=%d, want %d", gotUsed, len(want))
		}
		entriesBefore, err := os.ReadDir(spoolDir)
		if err != nil || len(entriesBefore) != 1 {
			_ = r.Close()
			t.Fatalf("expected 1 spool file before Close, got entries=%d err=%v", len(entriesBefore), err)
		}

		// Verify spool file is removed and budget released on Close.
		if err := r.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if gotUsed := baseVerifySpoolUsedBytes.Load() - usedBefore; gotUsed != 0 {
			t.Fatalf("spool budget not released on Close: delta=%d, want 0", gotUsed)
		}
		entriesAfter, err := os.ReadDir(spoolDir)
		if err != nil || len(entriesAfter) != 0 {
			t.Fatalf("expected 0 spool files after Close, got entries=%d err=%v", len(entriesAfter), err)
		}
	})

	t.Run("over_budget_object_does_not_exceed_spool_budget", func(t *testing.T) {
		origObjCap := maxBaseVerifySpoolObjectBytes
		maxBaseVerifySpoolObjectBytes = 64 << 10 // smaller than 256 KiB object
		t.Cleanup(func() { maxBaseVerifySpoolObjectBytes = origObjCap })

		usedBefore := baseVerifySpoolUsedBytes.Load()
		primary := &countingGatedBaseBackend{data: want, etag: `"p-over"`}
		mirror := &countingGatedBaseBackend{data: want, etag: `"m-over"`}
		fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		ramCache := NewSharedRangeBlockCache(2 * blockSize)
		r, err := NewCachedRangeReaderAt(fb, "seg.log", sha, int64(len(want)), RangeReaderOptions{
			BlockSize: blockSize,
			RAMCache:  ramCache,
			Context:   ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt: %v", err)
		}
		defer func() { _ = r.Close() }()

		got := make([]byte, 32)
		if _, err := r.ReadAt(got, 0); err != nil {
			t.Fatalf("over-budget ReadAt failed: %v", err)
		}
		if !bytes.Equal(got, want[:32]) {
			t.Fatalf("over-budget bytes mismatch")
		}
		if gotUsed := baseVerifySpoolUsedBytes.Load() - usedBefore; gotUsed != 0 {
			t.Fatalf("over-budget object reserved spool bytes: delta=%d, want 0", gotUsed)
		}
	})
}

func TestCachedRangeReaderAt_DiskCacheSparseReadRemainsDemandDriven(t *testing.T) {
	ctx := context.Background()
	const blockSize = 64 << 10
	const numBlocks = 4
	want := make([]byte, numBlocks*blockSize)
	for i := range want {
		want[i] = byte((i*59 + 29) & 0xff)
	}
	sha := sha256HexBytes(want)

	primary := &countingGatedBaseBackend{data: want, etag: `"p-disk"`}
	mirror := &countingGatedBaseBackend{data: want, etag: `"m-disk"`}
	fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{})
	if err != nil {
		t.Fatalf("NewFailoverBackend: %v", err)
	}
	diskCache, err := NewDiskRangeBlockCache(t.TempDir())
	if err != nil {
		t.Fatalf("NewDiskRangeBlockCache: %v", err)
	}
	r, err := NewCachedRangeReaderAt(fb, "seg.log", sha, int64(len(want)), RangeReaderOptions{
		BlockSize: blockSize,
		DiskCache: diskCache,
		Context:   ctx,
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt: %v", err)
	}
	defer func() { _ = r.Close() }()

	// Read ONLY block 2.
	const blk2Off = 2 * blockSize
	got2 := make([]byte, 32)
	if _, err := r.ReadAt(got2, blk2Off); err != nil {
		t.Fatalf("ReadAt block 2: %v", err)
	}
	if !bytes.Equal(got2, want[blk2Off:blk2Off+32]) {
		t.Fatalf("block 2 bytes mismatch")
	}

	// Persistent DiskRangeBlockCache must contain ONLY block 2 (not blocks 0, 1, 3).
	for blk := int64(0); blk < numBlocks; blk++ {
		_, present := diskCache.Get(BlockKey{
			SegmentSHA256: sha,
			BlockSize:     blockSize,
			BlockIdx:      blk,
		})
		wantPresent := blk == 2
		if present != wantPresent {
			t.Fatalf("diskCache block %d present=%v, want %v", blk, present, wantPresent)
		}
	}

	// Reading block 0 next serves from the retained verified spool (no second backend download)
	// and persists ONLY block 0 in DiskCache (blocks 1 and 3 remain absent).
	got0 := make([]byte, 32)
	if _, err := r.ReadAt(got0, 0); err != nil {
		t.Fatalf("ReadAt block 0: %v", err)
	}
	if !bytes.Equal(got0, want[:32]) {
		t.Fatalf("block 0 bytes mismatch")
	}
	if primary.rangeCalls.Load() != 1 || primary.bytesServed.Load() != int64(len(want)) {
		t.Fatalf("expected single download for sparse reads: calls=%d bytes=%d", primary.rangeCalls.Load(), primary.bytesServed.Load())
	}
	for blk := int64(0); blk < numBlocks; blk++ {
		_, present := diskCache.Get(BlockKey{
			SegmentSHA256: sha,
			BlockSize:     blockSize,
			BlockIdx:      blk,
		})
		wantPresent := blk == 0 || blk == 2
		if present != wantPresent {
			t.Fatalf("after block 0 read, diskCache block %d present=%v, want %v", blk, present, wantPresent)
		}
	}
}

func TestCachedRangeReaderAt_NestedFallbackInheritsOuterPrimaryTimeout(t *testing.T) {
	ctx := context.Background()
	want := []byte("outer-fallback-wins-when-nested-fallback-stalls")
	sha := sha256HexBytes(want)

	innerPrimary := &gatedFaultBaseBackend{data: want, etag: `"ip"`, rangeErr: errors.New("inner primary down")}
	innerFallback := &gatedFaultBaseBackend{data: want, etag: `"if"`, delay: 2 * time.Second}
	innerFB, err := NewFailoverBackend(innerPrimary, innerFallback, FailoverOptions{
		FailureThreshold: 1,
		Cooldown:         time.Minute,
	})
	if err != nil {
		t.Fatalf("inner NewFailoverBackend: %v", err)
	}
	// Open inner circuit so inner immediately routes to its stalled fallback.
	innerFB.mu.Lock()
	innerFB.consecutiveFailures = 1
	innerFB.openUntil = time.Now().Add(time.Minute)
	innerFB.mu.Unlock()

	outerFallback := NewMemoryBackend()
	if err := outerFallback.Put(ctx, "seg.log", want, "application/octet-stream"); err != nil {
		t.Fatalf("seed outerFallback: %v", err)
	}
	outerFB, err := NewFailoverBackend(innerFB, outerFallback, FailoverOptions{
		PrimaryTimeout:   40 * time.Millisecond,
		FailureThreshold: 1,
		Cooldown:         time.Minute,
	})
	if err != nil {
		t.Fatalf("outer NewFailoverBackend: %v", err)
	}
	r, err := NewCachedRangeReaderAt(outerFB, "seg.log", sha, int64(len(want)), RangeReaderOptions{
		Context: ctx,
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt: %v", err)
	}
	defer func() { _ = r.Close() }()

	start := time.Now()
	got := make([]byte, len(want))
	if _, err := r.ReadAt(got, 0); err != nil {
		t.Fatalf("ReadAt nested stalled fallback failed: %v", err)
	}
	elapsed := time.Since(start)
	if !bytes.Equal(got, want) {
		t.Fatalf("got=%q, want %q", got, want)
	}
	if elapsed >= 500*time.Millisecond {
		t.Fatalf("outer PrimaryTimeout was not enforced on nested fallback: elapsed=%v", elapsed)
	}
	if outerFB.Stats().FallbackReads != 1 {
		t.Fatalf("expected outer fallback to serve read, stats=%+v", outerFB.Stats())
	}
}

type weakStatBaseBackend struct {
	mu      sync.Mutex
	objects map[string][]byte
	etag    string
}

func newWeakStatBaseBackend(etag string) *weakStatBaseBackend {
	return &weakStatBaseBackend{
		objects: make(map[string][]byte),
		etag:    etag,
	}
}

func (b *weakStatBaseBackend) Put(_ context.Context, key string, data []byte, _ string) error {
	b.mu.Lock()
	b.objects[key] = append([]byte(nil), data...)
	b.mu.Unlock()
	return nil
}
func (b *weakStatBaseBackend) Get(_ context.Context, key string) ([]byte, error) {
	b.mu.Lock()
	data, ok := b.objects[key]
	b.mu.Unlock()
	if !ok {
		return nil, ErrNotFound
	}
	return append([]byte(nil), data...), nil
}
func (b *weakStatBaseBackend) GetRange(_ context.Context, key string, offset, length int64) ([]byte, error) {
	b.mu.Lock()
	data, ok := b.objects[key]
	b.mu.Unlock()
	if !ok {
		return nil, ErrNotFound
	}
	end := min(offset+length, int64(len(data)))
	return append([]byte(nil), data[offset:end]...), nil
}
func (b *weakStatBaseBackend) Stat(_ context.Context, key string) (ObjectMeta, error) {
	b.mu.Lock()
	data, ok := b.objects[key]
	etag := b.etag
	b.mu.Unlock()
	if !ok {
		return ObjectMeta{}, ErrNotFound
	}
	return ObjectMeta{Size: int64(len(data)), ETag: etag}, nil
}

func TestMirrorSnapshot_WeakDestinationETagReadsThroughBaseOnlyFailover(t *testing.T) {
	ctx := context.Background()
	srcDir := t.TempDir()
	dbInst, err := treedb.Open(treedb.Options{Dir: srcDir})
	if err != nil {
		t.Fatalf("treedb.Open src: %v", err)
	}
	batch := dbInst.NewBatch()
	wantVal := bytes.Repeat([]byte("weak-mirror-value-"), 16)
	if err := batch.Set([]byte("k-weak"), wantVal); err != nil {
		_ = batch.Close()
		_ = dbInst.Close()
		t.Fatalf("batch.Set: %v", err)
	}
	if err := batch.WriteSync(); err != nil {
		_ = batch.Close()
		_ = dbInst.Close()
		t.Fatalf("batch.WriteSync: %v", err)
	}
	_ = batch.Close()

	src := NewMemoryBackend()
	const prefix = "weak-mirror/test"
	if _, err := PublishSnapshot(ctx, dbInst, srcDir, src, prefix, PublishOptions{
		SnapshotID: "snap-weak-mirror",
		BlockSize:  4 << 10,
	}); err != nil {
		_ = dbInst.Close()
		t.Fatalf("PublishSnapshot: %v", err)
	}
	_ = dbInst.Close()

	dstPrimary := newWeakStatBaseBackend(`W/"weak-etag-1"`)
	dstMirror := newWeakStatBaseBackend(`W/"weak-etag-2"`)
	mirroredManifest, _, err := MirrorSnapshot(ctx, src, dstPrimary, prefix, MirrorOptions{})
	if err != nil {
		t.Fatalf("MirrorSnapshot: %v", err)
	}
	if len(mirroredManifest.RemoteSegments) == 0 || mirroredManifest.RemoteSegments[0].ETag != `W/"weak-etag-1"` {
		t.Fatalf("expected weak ETag in mirrored manifest, got %+v", mirroredManifest.RemoteSegments)
	}

	fb, err := NewFailoverBackend(dstPrimary, dstMirror, FailoverOptions{})
	if err != nil {
		t.Fatalf("NewFailoverBackend: %v", err)
	}
	handle, err := OpenRemoteSnapshot(ctx, filepath.Join(t.TempDir(), "mount"), fb, prefix, OpenOptions{
		BlockSize: 4 << 10,
	})
	if err != nil {
		t.Fatalf("OpenRemoteSnapshot with weak destination ETag: %v", err)
	}
	defer func() { _ = handle.Close() }()

	got, err := handle.DB.Get([]byte("k-weak"))
	if err != nil {
		t.Fatalf("DB.Get from base-only failover with weak manifest ETag failed: %v", err)
	}
	if !bytes.Equal(got, wantVal) {
		t.Fatalf("DB.Get mismatch: got len %d, want len %d", len(got), len(wantVal))
	}
}

func TestCachedRangeReaderAt_UnpinnedVerifiedReplicaWithoutETagReusesVerifiedBytes(t *testing.T) {
	ctx := context.Background()
	const blockSize = 64 << 10
	const numBlocks = 4
	want := make([]byte, numBlocks*blockSize)
	for i := range want {
		want[i] = byte((i*61 + 7) & 0xff)
	}
	sha := sha256HexBytes(want)

	for _, tc := range []struct {
		name     string
		ramCache bool
	}{
		{"ram_cache", true},
		{"disk_cache_retained_spool", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			primary := &delayedChunkVerifiedBackend{data: want, etag: ""}
			mirror := NewMemoryBackend()
			fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{})
			if err != nil {
				t.Fatalf("NewFailoverBackend: %v", err)
			}
			opts := RangeReaderOptions{
				BlockSize: blockSize,
				Context:   ctx,
			}
			if tc.ramCache {
				opts.RAMCache = NewSharedRangeBlockCache(4 << 20)
			} else {
				dc, err := NewDiskRangeBlockCache(t.TempDir())
				if err != nil {
					t.Fatalf("NewDiskRangeBlockCache: %v", err)
				}
				opts.DiskCache = dc
			}
			r, err := NewCachedRangeReaderAt(fb, "seg.log", sha, int64(len(want)), opts)
			if err != nil {
				t.Fatalf("NewCachedRangeReaderAt: %v", err)
			}
			defer func() { _ = r.Close() }()

			for blk := 0; blk < numBlocks; blk++ {
				off := int64(blk) * blockSize
				got := make([]byte, 32)
				if _, err := r.ReadAt(got, off); err != nil {
					t.Fatalf("ReadAt block %d: %v", blk, err)
				}
				if !bytes.Equal(got, want[off:off+32]) {
					t.Fatalf("block %d mismatch", blk)
				}
			}
			if primary.rangeCalls.Load() != 1 || primary.bytesServed.Load() != int64(len(want)) {
				t.Fatalf("expected single full download without ETag: calls=%d bytes=%d, want (1, %d)",
					primary.rangeCalls.Load(), primary.bytesServed.Load(), len(want))
			}
		})
	}
}

func TestCachedRangeReaderAt_VerifiedPrimaryFailsOverToBaseOnlyMirror(t *testing.T) {
	ctx := context.Background()
	const blockSize = 64 << 10
	want := make([]byte, 2*blockSize)
	copy(want[:blockSize], bytes.Repeat([]byte("A"), blockSize))
	copy(want[blockSize:], bytes.Repeat([]byte("B"), blockSize))
	sha := sha256HexBytes(want)

	t.Run("first_miss_with_initial_manifest_etag", func(t *testing.T) {
		primary := &customETagVerifiedBackend{data: want, etag: `"primary-etag"`, rangeErr: context.DeadlineExceeded}
		mirror := &countingGatedBaseBackend{data: want, etag: `"mirror-base-etag"`}
		fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		r, err := NewCachedRangeReaderAt(fb, "seg.log", sha, int64(len(want)), RangeReaderOptions{
			BlockSize: blockSize,
			ETag:      `"primary-etag"`,
			Context:   ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt: %v", err)
		}
		defer func() { _ = r.Close() }()

		got := make([]byte, 32)
		if _, err := r.ReadAt(got, 0); err != nil {
			t.Fatalf("ReadAt verified primary -> base-only mirror (initial pin): %v", err)
		}
		if !bytes.Equal(got, want[:32]) || mirror.rangeCalls.Load() != 1 {
			t.Fatalf("got=%q mirrorCalls=%d, want valid bytes from base-only mirror", got, mirror.rangeCalls.Load())
		}
	})

	t.Run("after_latching_verified_mode_on_primary", func(t *testing.T) {
		primary := &customETagVerifiedBackend{data: want, etag: `"primary-etag"`}
		mirror := &countingGatedBaseBackend{data: want, etag: `"mirror-base-etag"`}
		fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		r, err := NewCachedRangeReaderAt(fb, "seg.log", sha, int64(len(want)), RangeReaderOptions{
			BlockSize: blockSize,
			Context:   ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt: %v", err)
		}
		defer func() { _ = r.Close() }()

		// Block 0 served by verified primary -> latches verified mode and primary ETag.
		buf0 := make([]byte, 32)
		if _, err := r.ReadAt(buf0, 0); err != nil {
			t.Fatalf("ReadAt block 0 on primary: %v", err)
		}
		if !bytes.Equal(buf0, bytes.Repeat([]byte("A"), 32)) {
			t.Fatalf("block 0 mismatch")
		}

		// Primary fails on block 1 -> base-only mirror must serve via full digest verification.
		primary.mu.Lock()
		primary.rangeErr = context.DeadlineExceeded
		primary.mu.Unlock()
		buf1 := make([]byte, 32)
		if _, err := r.ReadAt(buf1, blockSize); err != nil {
			t.Fatalf("ReadAt block 1 after verified primary outage: %v", err)
		}
		if !bytes.Equal(buf1, bytes.Repeat([]byte("B"), 32)) || mirror.rangeCalls.Load() != 1 {
			t.Fatalf("block 1 got=%q mirrorCalls=%d", buf1, mirror.rangeCalls.Load())
		}
	})

	t.Run("corrupt_base_only_mirror_fails_closed", func(t *testing.T) {
		primary := &customETagVerifiedBackend{data: want, etag: `"primary-etag"`, rangeErr: context.DeadlineExceeded}
		corrupt := bytes.Repeat([]byte("Z"), len(want))
		mirror := &countingGatedBaseBackend{data: corrupt, etag: `"mirror-corrupt"`}
		fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		r, err := NewCachedRangeReaderAt(fb, "seg.log", sha, int64(len(want)), RangeReaderOptions{
			BlockSize: blockSize,
			ETag:      `"primary-etag"`,
			Context:   ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt: %v", err)
		}
		defer func() { _ = r.Close() }()
		if _, err := r.ReadAt(make([]byte, 32), 0); !errors.Is(err, ErrRemoteSnapshotStale) {
			t.Fatalf("corrupt base-only mirror err=%v, want ErrRemoteSnapshotStale", err)
		}
	})
}

func TestOpenRemoteAssetReader_ArbitraryCallerRefDoesNotInheritFallbackManifestReplica(t *testing.T) {
	ctx := context.Background()
	srcDir := t.TempDir()
	dbInst, err := treedb.Open(treedb.Options{Dir: srcDir})
	if err != nil {
		t.Fatalf("treedb.Open src: %v", err)
	}
	batch := dbInst.NewBatch()
	if err := batch.Set([]byte("k1"), bytes.Repeat([]byte("manifest-val-"), 16)); err != nil {
		_ = batch.Close()
		_ = dbInst.Close()
		t.Fatalf("batch.Set: %v", err)
	}
	if err := batch.WriteSync(); err != nil {
		_ = batch.Close()
		_ = dbInst.Close()
		t.Fatalf("batch.WriteSync: %v", err)
	}
	_ = batch.Close()

	primary := newPrefixedETagFaultBackend("primary")
	mirror := newPrefixedETagFaultBackend("mirror")
	const prefix = "arb-ref/test"
	if _, err := PublishSnapshot(ctx, dbInst, srcDir, primary, prefix, PublishOptions{
		SnapshotID: "snap-arb-ref",
		BlockSize:  4 << 10,
	}); err != nil {
		_ = dbInst.Close()
		t.Fatalf("PublishSnapshot: %v", err)
	}
	_ = dbInst.Close()
	if _, _, err := MirrorSnapshot(ctx, primary, mirror, prefix, MirrorOptions{}); err != nil {
		t.Fatalf("MirrorSnapshot: %v", err)
	}

	// Seed an arbitrary standalone asset NOT present in the manifest with distinct primary vs mirror ETags.
	extraData := []byte("arbitrary-caller-supplied-asset-payload")
	extraSHA := sha256HexBytes(extraData)
	const extraObjKey = "objects/ex/extra.tca"
	fullExtraKey := joinPrefixKey(prefix, extraObjKey)
	if err := primary.Put(ctx, fullExtraKey, extraData, "application/octet-stream"); err != nil {
		t.Fatalf("put primary extra: %v", err)
	}
	if err := mirror.Put(ctx, fullExtraKey, extraData, "application/octet-stream"); err != nil {
		t.Fatalf("put mirror extra: %v", err)
	}
	primaryExtraMeta, err := primary.Stat(ctx, fullExtraKey)
	if err != nil {
		t.Fatalf("stat primary extra: %v", err)
	}
	callerRef := RemoteObjectRef{
		Path:      "column_assets/extra.tca",
		ObjectKey: extraObjKey,
		Bytes:     int64(len(extraData)),
		SHA256:    extraSHA,
		ETag:      primaryExtraMeta.ETag, // primary-side ETag, NOT from fallback manifest!
	}

	fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{Cooldown: time.Minute, FailureThreshold: 1})
	if err != nil {
		t.Fatalf("NewFailoverBackend: %v", err)
	}
	// Keep primary down so manifests are served from fallback ("f") AND reads hit fallback ("f").
	primary.inner.setFail(errors.New("primary offline"))

	// 1. RemoteHandle.OpenRemoteAssetReader
	rh, err := OpenRemoteSnapshot(ctx, filepath.Join(t.TempDir(), "rh"), fb, prefix, OpenOptions{BlockSize: 4 << 10})
	if err != nil {
		t.Fatalf("OpenRemoteSnapshot: %v", err)
	}
	defer func() { _ = rh.Close() }()
	rd1, err := rh.OpenRemoteAssetReader(callerRef)
	if err != nil {
		t.Fatalf("RemoteHandle.OpenRemoteAssetReader: %v", err)
	}
	got1 := make([]byte, len(extraData))
	if _, err := rd1.ReadAt(got1, 0); err != nil || !bytes.Equal(got1, extraData) {
		t.Fatalf("RemoteHandle arbitrary ref ReadAt: got=%q err=%v", got1, err)
	}

	// 2. RemoteBackendHandle.OpenRemoteAssetReader
	bh, err := OpenRemoteBackend(ctx, filepath.Join(t.TempDir(), "bh"), fb, prefix, OpenOptions{BlockSize: 4 << 10})
	if err != nil {
		t.Fatalf("OpenRemoteBackend: %v", err)
	}
	defer func() { _ = bh.Close() }()
	rd2, err := bh.OpenRemoteAssetReader(callerRef)
	if err != nil {
		t.Fatalf("RemoteBackendHandle.OpenRemoteAssetReader: %v", err)
	}
	got2 := make([]byte, len(extraData))
	if _, err := rd2.ReadAt(got2, 0); err != nil || !bytes.Equal(got2, extraData) {
		t.Fatalf("RemoteBackendHandle arbitrary ref ReadAt: got=%q err=%v", got2, err)
	}

	// 3. SplitEntry.OpenAssetReader
	ssManifest := SplitSetManifest{
		SchemaVersion: SplitSetManifestSchemaVersion,
		SetID:         "ss-arb-ref",
		Splits: []SplitDescriptor{{
			SplitID: "s1",
			Prefix:  "",
			Assets:  []RemoteObjectRef{},
		}},
	}
	rawSS, err := json.Marshal(ssManifest)
	if err != nil {
		t.Fatalf("marshal splitset: %v", err)
	}
	if err := mirror.Put(ctx, joinPrefixKey(prefix, DefaultSplitSetFileName), rawSS, "application/json"); err != nil {
		t.Fatalf("put mirror splitset: %v", err)
	}
	ss, err := OpenSplitSet(ctx, t.TempDir(), fb, prefix, SplitSetOpenOptions{OpenSplits: false})
	if err != nil {
		t.Fatalf("OpenSplitSet: %v", err)
	}
	defer func() { _ = ss.Close() }()
	split, ok := ss.SplitByID("s1")
	if !ok {
		t.Fatalf("missing split s1")
	}
	rd3, err := split.OpenAssetReader(callerRef)
	if err != nil {
		t.Fatalf("SplitEntry.OpenAssetReader: %v", err)
	}
	got3 := make([]byte, len(extraData))
	if _, err := rd3.ReadAt(got3, 0); err != nil || !bytes.Equal(got3, extraData) {
		t.Fatalf("SplitEntry arbitrary ref ReadAt: got=%q err=%v", got3, err)
	}
}

type opaqueKeyPrefixEmbeddedFSBackend struct {
	*FSBackend
	prefix string
}

func (w *opaqueKeyPrefixEmbeddedFSBackend) Put(ctx context.Context, key string, data []byte, contentType string) error {
	return w.FSBackend.Put(ctx, joinPrefixKey(w.prefix, key), data, contentType)
}
func (w *opaqueKeyPrefixEmbeddedFSBackend) Get(ctx context.Context, key string) ([]byte, error) {
	return w.FSBackend.Get(ctx, joinPrefixKey(w.prefix, key))
}
func (w *opaqueKeyPrefixEmbeddedFSBackend) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	return w.FSBackend.GetRange(ctx, joinPrefixKey(w.prefix, key), offset, length)
}
func (w *opaqueKeyPrefixEmbeddedFSBackend) Stat(ctx context.Context, key string) (ObjectMeta, error) {
	return w.FSBackend.Stat(ctx, joinPrefixKey(w.prefix, key))
}

func TestCachedRangeReaderAt_OpaquePrefixWrapperEmbeddingFSBackendWithManifestETag(t *testing.T) {
	ctx := context.Background()
	fsb, err := NewFSBackend(t.TempDir())
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	w := &opaqueKeyPrefixEmbeddedFSBackend{FSBackend: fsb, prefix: "tenant-a"}
	want := []byte("opaque-prefix-wrapper-embedding-fsbackend-bytes")
	if err := w.Put(ctx, "seg.log", want, "application/octet-stream"); err != nil {
		t.Fatalf("Put: %v", err)
	}
	meta, err := w.Stat(ctx, "seg.log")
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	if primarySupportsVerifiedRangeThroughTransparent(w) {
		t.Fatalf("opaque wrapper inheriting GetRangeVerified must not count as routing-safe verified-range capable")
	}
	r, err := NewCachedRangeReaderAt(w, "seg.log", sha256HexBytes(want), int64(len(want)), RangeReaderOptions{
		ETag:    meta.ETag,
		Context: ctx,
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt: %v", err)
	}
	defer func() { _ = r.Close() }()

	got := make([]byte, len(want))
	if _, err := r.ReadAt(got, 0); err != nil {
		t.Fatalf("ReadAt opaque key-prefix wrapper with manifest ETag failed: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("got=%q, want %q", got, want)
	}

	// Same-size mutated bytes behind the opaque wrapper must be rejected with
	// ErrRemoteSnapshotStale (never served unchecked via raw GetRange).
	mutated := append([]byte(nil), want...)
	mutated[0] ^= 0xff
	if err := w.Put(ctx, "seg.log", mutated, "application/octet-stream"); err != nil {
		t.Fatalf("Put mutated: %v", err)
	}
	mutMeta, err := w.Stat(ctx, "seg.log")
	if err != nil {
		t.Fatalf("Stat mutated: %v", err)
	}
	// Reject both when ETag differs (stale manifest pin) and when ETag matches
	// the mutated file (caught by full SHA-256 verification).
	for _, tc := range []struct {
		name string
		etag string
	}{
		{name: "stale_etag", etag: meta.ETag},
		{name: "matching_etag_corrupt_bytes", etag: mutMeta.ETag},
		{name: "unpinned_corrupt_bytes", etag: ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rMut, err := NewCachedRangeReaderAt(w, "seg.log", sha256HexBytes(want), int64(len(want)), RangeReaderOptions{
				ETag:    tc.etag,
				Context: ctx,
			})
			if err != nil {
				t.Fatalf("NewCachedRangeReaderAt: %v", err)
			}
			defer func() { _ = rMut.Close() }()
			if _, err := rMut.ReadAt(make([]byte, len(want)), 0); !errors.Is(err, ErrRemoteSnapshotStale) {
				t.Fatalf("ReadAt mutated opaque wrapper (%s) err=%v, want ErrRemoteSnapshotStale", tc.name, err)
			}
		})
	}
}

func TestFailoverBackend_OpaquePrimaryRejectsPromotedOptionalForwards(t *testing.T) {
	ctx := context.Background()
	fsb, err := NewFSBackend(t.TempDir())
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	primary := &opaqueKeyPrefixEmbeddedFSBackend{FSBackend: fsb, prefix: "tenant-a"}
	fb, err := NewFailoverBackend(primary, NewMemoryBackend(), FailoverOptions{})
	if err != nil {
		t.Fatalf("NewFailoverBackend: %v", err)
	}

	payload := []byte("should-not-be-consumed")
	br := bytes.NewReader(payload)
	if _, err := fb.PutReaderIfAbsent(ctx, "k1", br, int64(len(payload)), "application/octet-stream"); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("PutReaderIfAbsent err=%v, want ErrUnsupported", err)
	}
	if br.Len() != len(payload) {
		t.Fatalf("PutReaderIfAbsent consumed reader: remaining=%d, want %d", br.Len(), len(payload))
	}
	if _, err := fsb.Stat(ctx, "k1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("untranslated key k1 unexpectedly written: err=%v", err)
	}

	br2 := bytes.NewReader(payload)
	if _, err := fb.PutReader(ctx, "k2", br2, int64(len(payload)), "application/octet-stream"); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("PutReader err=%v, want ErrUnsupported", err)
	}
	if br2.Len() != len(payload) {
		t.Fatalf("PutReader consumed reader: remaining=%d, want %d", br2.Len(), len(payload))
	}
	if _, err := fsb.Stat(ctx, "k2"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("untranslated key k2 unexpectedly written: err=%v", err)
	}
	if _, _, err := fb.GetWithETag(ctx, "k3"); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("GetWithETag err=%v, want ErrUnsupported", err)
	}
}

type configurableStatBaseBackend struct {
	statSize int64
	statETag string
	data     []byte
}

func (b *configurableStatBaseBackend) Put(context.Context, string, []byte, string) error {
	return errors.ErrUnsupported
}
func (b *configurableStatBaseBackend) Get(context.Context, string) ([]byte, error) {
	return append([]byte(nil), b.data...), nil
}
func (b *configurableStatBaseBackend) Stat(context.Context, string) (ObjectMeta, error) {
	return ObjectMeta{Size: b.statSize, ETag: b.statETag}, nil
}
func (b *configurableStatBaseBackend) GetRange(_ context.Context, _ string, offset, length int64) ([]byte, error) {
	if offset < 0 || length <= 0 || offset >= int64(len(b.data)) {
		return nil, ErrRemoteSnapshotStale
	}
	end := min(offset+length, int64(len(b.data)))
	return append([]byte(nil), b.data[offset:end]...), nil
}

type configurableOpaquePromotedVRBackend struct {
	*FSBackend
	statSize int64
	statETag string
	data     []byte
}

func (w *configurableOpaquePromotedVRBackend) Put(context.Context, string, []byte, string) error {
	return errors.ErrUnsupported
}
func (w *configurableOpaquePromotedVRBackend) Get(context.Context, string) ([]byte, error) {
	return append([]byte(nil), w.data...), nil
}
func (w *configurableOpaquePromotedVRBackend) Stat(context.Context, string) (ObjectMeta, error) {
	return ObjectMeta{Size: w.statSize, ETag: w.statETag}, nil
}
func (w *configurableOpaquePromotedVRBackend) GetRange(_ context.Context, _ string, offset, length int64) ([]byte, error) {
	if offset < 0 || length <= 0 || offset >= int64(len(w.data)) {
		return nil, ErrRemoteSnapshotStale
	}
	end := min(offset+length, int64(len(w.data)))
	return append([]byte(nil), w.data[offset:end]...), nil
}

func TestReview6555120572_BaseVerifySizeAndETagEdgeCases(t *testing.T) {
	ctx := context.Background()
	want := bytes.Repeat([]byte("review-6555120572-payload-"), 64)
	wantSHA := sha256HexBytes(want)
	oversized := append(append([]byte(nil), want...), '!')

	fsb, err := NewFSBackend(t.TempDir())
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}

	t.Run("failover_unknown_head_size_succeeds_and_oversized_prefix_rejected", func(t *testing.T) {
		primary := &configurableStatBaseBackend{statSize: -1, statETag: `"pin-v1"`, data: want}
		fb, err := NewFailoverBackend(primary, &configurableStatBaseBackend{statSize: -1, statETag: `"pin-v1"`, data: want}, FailoverOptions{})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		r, err := NewCachedRangeReaderAt(fb, "seg.log", wantSHA, int64(len(want)), RangeReaderOptions{
			ETag:    `"pin-v1"`,
			Context: ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt: %v", err)
		}
		defer func() { _ = r.Close() }()
		got := make([]byte, len(want))
		if _, err := r.ReadAt(got, 0); err != nil {
			t.Fatalf("ReadAt with unknown HEAD size (-1) failed: %v", err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("payload mismatch")
		}

		// Oversized replacement sharing the exact expectedSize prefix must be
		// rejected even when Stat returned old expectedSize or unknown -1.
		for _, statSize := range []int64{int64(len(want)), -1} {
			pOver := &configurableStatBaseBackend{statSize: statSize, statETag: `"pin-v1"`, data: oversized}
			fbOver, err := NewFailoverBackend(pOver, &configurableStatBaseBackend{statSize: statSize, statETag: `"pin-v1"`, data: oversized}, FailoverOptions{})
			if err != nil {
				t.Fatalf("NewFailoverBackend: %v", err)
			}
			rOver, err := NewCachedRangeReaderAt(fbOver, "seg.log", wantSHA, int64(len(want)), RangeReaderOptions{
				ETag:    `"pin-v1"`,
				Context: ctx,
			})
			if err != nil {
				t.Fatalf("NewCachedRangeReaderAt: %v", err)
			}
			if _, err := rOver.ReadAt(make([]byte, 32), 0); !errors.Is(err, ErrRemoteSnapshotStale) {
				_ = rOver.Close()
				t.Fatalf("oversized prefix (statSize=%d) err=%v, want ErrRemoteSnapshotStale", statSize, err)
			}
			_ = rOver.Close()
		}
	})

	t.Run("direct_opaque_wrapper_unknown_head_size_oversized_and_missing_etag", func(t *testing.T) {
		// 1. Unknown HEAD size (-1) with matching strong ETag and valid bytes succeeds.
		wOK := &configurableOpaquePromotedVRBackend{FSBackend: fsb, statSize: -1, statETag: `"pin-v1"`, data: want}
		rOK, err := NewCachedRangeReaderAt(wOK, "seg.log", wantSHA, int64(len(want)), RangeReaderOptions{
			ETag:    `"pin-v1"`,
			Context: ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt: %v", err)
		}
		got := make([]byte, len(want))
		if _, err := rOK.ReadAt(got, 0); err != nil {
			_ = rOK.Close()
			t.Fatalf("direct opaque wrapper unknown HEAD size (-1) failed: %v", err)
		}
		_ = rOK.Close()
		if !bytes.Equal(got, want) {
			t.Fatalf("payload mismatch")
		}

		// 2. Oversized replacement sharing exact prefix is rejected with ErrRemoteSnapshotStale.
		wOver := &configurableOpaquePromotedVRBackend{FSBackend: fsb, statSize: int64(len(want)), statETag: `"pin-v1"`, data: oversized}
		rOver, err := NewCachedRangeReaderAt(wOver, "seg.log", wantSHA, int64(len(want)), RangeReaderOptions{
			ETag:    `"pin-v1"`,
			Context: ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt: %v", err)
		}
		if _, err := rOver.ReadAt(make([]byte, 32), 0); !errors.Is(err, ErrRemoteSnapshotStale) {
			_ = rOver.Close()
			t.Fatalf("direct opaque wrapper oversized prefix err=%v, want ErrRemoteSnapshotStale", err)
		}
		_ = rOver.Close()

		// 3. Stat returning expected size with empty ETag against strong pin is rejected.
		wNoETag := &configurableOpaquePromotedVRBackend{FSBackend: fsb, statSize: int64(len(want)), statETag: "", data: want}
		rNoETag, err := NewCachedRangeReaderAt(wNoETag, "seg.log", wantSHA, int64(len(want)), RangeReaderOptions{
			ETag:    `"pin-v1"`,
			Context: ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt: %v", err)
		}
		if _, err := rNoETag.ReadAt(make([]byte, 32), 0); !errors.Is(err, ErrRemoteSnapshotStale) {
			_ = rNoETag.Close()
			t.Fatalf("direct opaque wrapper missing Stat ETag against strong pin err=%v, want ErrRemoteSnapshotStale", err)
		}
		_ = rNoETag.Close()
	})
}

func TestCachedRangeReaderAt_RepeatedFullObjectVerifyFailClosedAndOptIn(t *testing.T) {
	ctx := context.Background()
	const blockSize = 64 << 10
	const numBlocks = 4
	want := make([]byte, numBlocks*blockSize) // 256 KiB
	for i := range want {
		want[i] = byte((i*71 + 13) & 0xff)
	}
	sha := sha256HexBytes(want)

	t.Run("over_spool_budget_default_fails_closed_second_read", func(t *testing.T) {
		origObjCap := maxBaseVerifySpoolObjectBytes
		maxBaseVerifySpoolObjectBytes = 64 << 10
		t.Cleanup(func() { maxBaseVerifySpoolObjectBytes = origObjCap })

		primary := &delayedChunkVerifiedBackend{data: want, etag: ""}
		fb, err := NewFailoverBackend(primary, NewMemoryBackend(), FailoverOptions{})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		r, err := NewCachedRangeReaderAt(fb, "big.log", sha, int64(len(want)), RangeReaderOptions{
			BlockSize: blockSize,
			Context:   ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt: %v", err)
		}
		defer func() { _ = r.Close() }()

		got0 := make([]byte, 32)
		if _, err := r.ReadAt(got0, 0); err != nil {
			t.Fatalf("ReadAt block 0: %v", err)
		}
		if !bytes.Equal(got0, want[:32]) {
			t.Fatalf("block 0 mismatch")
		}
		callsAfterFirst := primary.rangeCalls.Load()
		if _, err := r.ReadAt(make([]byte, 32), blockSize); !errors.Is(err, errors.ErrUnsupported) {
			t.Fatalf("ReadAt block 1 over spool budget err=%v, want ErrUnsupported", err)
		}
		if primary.rangeCalls.Load() != callsAfterFirst {
			t.Fatalf("repeated full download occurred despite default fail-closed: before=%d after=%d", callsAfterFirst, primary.rangeCalls.Load())
		}
	})

	t.Run("over_spool_budget_opt_in_allows_repeated_verify", func(t *testing.T) {
		origObjCap := maxBaseVerifySpoolObjectBytes
		maxBaseVerifySpoolObjectBytes = 64 << 10
		t.Cleanup(func() { maxBaseVerifySpoolObjectBytes = origObjCap })

		primary := &delayedChunkVerifiedBackend{data: want, etag: ""}
		fb, err := NewFailoverBackend(primary, NewMemoryBackend(), FailoverOptions{})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		r, err := NewCachedRangeReaderAt(fb, "big.log", sha, int64(len(want)), RangeReaderOptions{
			BlockSize:                     blockSize,
			AllowRepeatedFullObjectVerify: true,
			Context:                       ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt: %v", err)
		}
		defer func() { _ = r.Close() }()

		for blk := 0; blk < 2; blk++ {
			off := int64(blk) * blockSize
			got := make([]byte, 32)
			if _, err := r.ReadAt(got, off); err != nil {
				t.Fatalf("opt-in ReadAt block %d: %v", blk, err)
			}
			if !bytes.Equal(got, want[off:off+32]) {
				t.Fatalf("block %d mismatch", blk)
			}
		}
		if primary.rangeCalls.Load() != 2 {
			t.Fatalf("opt-in rangeCalls=%d, want 2", primary.rangeCalls.Load())
		}
	})

	t.Run("over_spool_budget_with_strong_etag_uses_fast_pinned_path", func(t *testing.T) {
		origObjCap := maxBaseVerifySpoolObjectBytes
		maxBaseVerifySpoolObjectBytes = 64 << 10
		t.Cleanup(func() { maxBaseVerifySpoolObjectBytes = origObjCap })

		primary := &delayedChunkVerifiedBackend{data: want, etag: `"strong-v1"`}
		fb, err := NewFailoverBackend(primary, NewMemoryBackend(), FailoverOptions{})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		r, err := NewCachedRangeReaderAt(fb, "big.log", sha, int64(len(want)), RangeReaderOptions{
			BlockSize: blockSize,
			Context:   ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt: %v", err)
		}
		defer func() { _ = r.Close() }()

		// Block 0 verifies full object and latches strong ETag pin.
		if _, err := r.ReadAt(make([]byte, 32), 0); err != nil {
			t.Fatalf("ReadAt block 0: %v", err)
		}
		bytesAfterB0 := primary.bytesServed.Load()
		// Block 1 must succeed on the fast 1-request pinned path (only the requested span served, not the full object!).
		got1 := make([]byte, 32)
		if _, err := r.ReadAt(got1, blockSize); err != nil {
			t.Fatalf("ReadAt block 1 pinned fast path: %v", err)
		}
		if !bytes.Equal(got1, want[blockSize:blockSize+32]) {
			t.Fatalf("block 1 mismatch")
		}
		if delta := primary.bytesServed.Load() - bytesAfterB0; delta != int64(len(got1)) {
			t.Fatalf("block 1 pinned delta bytes=%d, want %d (single-range fast read)", delta, len(got1))
		}
	})

	t.Run("no_ram_or_disk_cache_still_retains_bounded_spool", func(t *testing.T) {
		usedBefore := baseVerifySpoolUsedBytes.Load()
		primary := &countingGatedBaseBackend{data: want, etag: `"p-noblkcache"`}
		mirror := &countingGatedBaseBackend{data: want, etag: `"m-noblkcache"`}
		fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		r, err := NewCachedRangeReaderAt(fb, "seg.log", sha, int64(len(want)), RangeReaderOptions{
			BlockSize: blockSize,
			Context:   ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt: %v", err)
		}

		for blk := 0; blk < numBlocks; blk++ {
			off := int64(blk) * blockSize
			got := make([]byte, 32)
			if _, err := r.ReadAt(got, off); err != nil {
				_ = r.Close()
				t.Fatalf("ReadAt block %d: %v", blk, err)
			}
			if !bytes.Equal(got, want[off:off+32]) {
				_ = r.Close()
				t.Fatalf("block %d mismatch", blk)
			}
		}
		if primary.rangeCalls.Load() != 1 || primary.bytesServed.Load() != int64(len(want)) {
			_ = r.Close()
			t.Fatalf("expected 1 download with retained spool (no RAM/Disk cache): calls=%d bytes=%d", primary.rangeCalls.Load(), primary.bytesServed.Load())
		}
		if err := r.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if gotUsed := baseVerifySpoolUsedBytes.Load() - usedBefore; gotUsed != 0 {
			t.Fatalf("spool budget not released on Close: delta=%d", gotUsed)
		}
	})
}

func TestOpenOptions_AllowRepeatedFullObjectVerifyPropagation(t *testing.T) {
	ctx := context.Background()
	const blockSize = 4 << 10
	assetData := make([]byte, 2*blockSize)
	for i := range assetData {
		assetData[i] = byte((i*31 + 11) & 0xff)
	}

	// Build a real local snapshot with a multi-block value-log segment + column asset.
	localDir := t.TempDir()
	dbInst, err := treedb.Open(treedb.Options{Dir: localDir})
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	batch := dbInst.NewBatch()
	for i := 0; i < 64; i++ {
		val := make([]byte, 1024)
		for off := 0; off < len(val); off += 32 {
			sum := sha256.Sum256([]byte(fmt.Sprintf("opt-prop-%d-%d", i, off)))
			copy(val[off:], sum[:])
		}
		if err := batch.Set([]byte(fmt.Sprintf("k-%03d", i)), val); err != nil {
			_ = batch.Close()
			_ = dbInst.Close()
			t.Fatalf("batch.Set: %v", err)
		}
	}
	if err := batch.WriteSync(); err != nil {
		_ = batch.Close()
		_ = dbInst.Close()
		t.Fatalf("batch.WriteSync: %v", err)
	}
	_ = batch.Close()
	if err := dbInst.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	colDir := filepath.Join(localDir, "column_assets", "col1")
	if err := os.MkdirAll(colDir, 0o755); err != nil {
		t.Fatalf("MkdirAll col: %v", err)
	}
	if err := os.WriteFile(filepath.Join(colDir, "postings.tca"), assetData, 0o644); err != nil {
		t.Fatalf("WriteFile asset: %v", err)
	}

	mem := NewMemoryBackend()
	const prefix = "optprop"
	m, err := PublishSnapshot(ctx, nil, localDir, mem, prefix, PublishOptions{
		SnapshotID: "snap-opt-prop",
		BlockSize:  blockSize,
	})
	if err != nil {
		t.Fatalf("PublishSnapshot: %v", err)
	}

	// Also seed a split-set manifest with one standalone asset.
	assetObjKey := "splits/s1/postings.tca"
	if err := mem.Put(ctx, joinPrefixKey(prefix, assetObjKey), assetData, "application/octet-stream"); err != nil {
		t.Fatalf("put split asset: %v", err)
	}
	ssManifest := SplitSetManifest{
		SchemaVersion: SplitSetManifestSchemaVersion,
		SetID:         "ss-opt-prop",
		Splits: []SplitDescriptor{{
			SplitID: "s1",
			Prefix:  "",
			Assets: []RemoteObjectRef{{
				Path:      "postings.tca",
				ObjectKey: assetObjKey,
				Bytes:     int64(len(assetData)),
				SHA256:    sha256HexBytes(assetData),
			}},
		}},
	}
	rawSS, err := json.Marshal(ssManifest)
	if err != nil {
		t.Fatalf("marshal splitset: %v", err)
	}
	if err := mem.Put(ctx, joinPrefixKey(prefix, DefaultSplitSetFileName), rawSS, "application/json"); err != nil {
		t.Fatalf("put splitset: %v", err)
	}

	// Base-only failover backend (primary serves data, fallback empty) so repeated
	// uncached reads on DisableDataCache require AllowRepeatedFullObjectVerify.
	makeFailover := func() *FailoverBackend {
		primary := &plainNoVRFOBackend{inner: mem}
		fb, err := NewFailoverBackend(primary, &plainNoVRFOBackend{inner: NewMemoryBackend()}, FailoverOptions{})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		return fb
	}

	// 1. OpenRemoteBackend (prepareRemoteSnapshot) + OpenRemoteAssetReader:
	//    default (false) fails closed on 2nd uncached block; true allows it.
	for _, allow := range []bool{false, true} {
		t.Run(fmt.Sprintf("remote_backend_allow_%v", allow), func(t *testing.T) {
			h, err := OpenRemoteBackend(ctx, t.TempDir(), makeFailover(), prefix, OpenOptions{
				BlockSize:                     blockSize,
				DisableDataCache:              true,
				AllowRepeatedFullObjectVerify: allow,
			})
			if err != nil {
				t.Fatalf("OpenRemoteBackend: %v", err)
			}
			defer func() { _ = h.Close() }()
			var segRd *CachedRangeReaderAt
			for _, rd := range h.Readers {
				if rd.Size() > blockSize {
					segRd = rd
					break
				}
			}
			if segRd == nil {
				t.Fatalf("expected multi-block segment reader (>%d bytes) among %d readers", blockSize, len(h.Readers))
			}
			// Segment reader: block 0 succeeds, block 1 obeys allow.
			if _, err := segRd.ReadAt(make([]byte, 32), 0); err != nil {
				t.Fatalf("segment block 0: %v", err)
			}
			_, err = segRd.ReadAt(make([]byte, 32), blockSize)
			if allow && err != nil {
				t.Fatalf("segment block 1 with allow=true err=%v", err)
			}
			if !allow && !errors.Is(err, errors.ErrUnsupported) {
				t.Fatalf("segment block 1 with allow=false err=%v, want ErrUnsupported", err)
			}
			// OpenRemoteAssetReader also inherits AllowRepeatedFullObjectVerify.
			assetRef := m.RemoteColumnAssets[0]
			assetRd, err := h.OpenRemoteAssetReader(assetRef)
			if err != nil {
				t.Fatalf("OpenRemoteAssetReader: %v", err)
			}
			defer func() { _ = assetRd.Close() }()
			if _, err := assetRd.ReadAt(make([]byte, 32), 0); err != nil {
				t.Fatalf("asset block 0: %v", err)
			}
			_, err = assetRd.ReadAt(make([]byte, 32), blockSize)
			if allow && err != nil {
				t.Fatalf("asset block 1 with allow=true err=%v", err)
			}
			if !allow && !errors.Is(err, errors.ErrUnsupported) {
				t.Fatalf("asset block 1 with allow=false err=%v, want ErrUnsupported", err)
			}
		})
	}

	// 2. OpenSplitSet -> SplitEntry.OpenAssetReader / baseReaderOptions:
	for _, allow := range []bool{false, true} {
		t.Run(fmt.Sprintf("splitset_allow_%v", allow), func(t *testing.T) {
			ss, err := OpenSplitSet(ctx, t.TempDir(), makeFailover(), prefix, SplitSetOpenOptions{
				OpenSplits: true,
				OpenOptions: OpenOptions{
					BlockSize:                     blockSize,
					DisableDataCache:              true,
					AllowRepeatedFullObjectVerify: allow,
				},
			})
			if err != nil {
				t.Fatalf("OpenSplitSet: %v", err)
			}
			defer func() { _ = ss.Close() }()
			split, ok := ss.SplitByID("s1")
			if !ok {
				t.Fatalf("missing split s1")
			}
			rd, ok := split.AssetReader("postings.tca")
			if !ok {
				t.Fatalf("missing postings.tca reader")
			}
			if _, err := rd.ReadAt(make([]byte, 32), 0); err != nil {
				t.Fatalf("split asset block 0: %v", err)
			}
			_, err = rd.ReadAt(make([]byte, 32), blockSize)
			if allow && err != nil {
				t.Fatalf("split asset block 1 with allow=true err=%v", err)
			}
			if !allow && !errors.Is(err, errors.ErrUnsupported) {
				t.Fatalf("split asset block 1 with allow=false err=%v, want ErrUnsupported", err)
			}
		})
	}
}

func TestCachedRangeReaderAt_PrimaryRepeatedVerifyFallsBackToHealthyMirror(t *testing.T) {
	ctx := context.Background()
	const blockSize = 64 << 10
	want := make([]byte, 4*blockSize)
	for i := range want {
		want[i] = byte((i*29 + 7) & 0xff)
	}
	sha := sha256HexBytes(want)

	t.Run("base_only_primary_over_budget_routes_second_read_to_verified_mirror", func(t *testing.T) {
		origObjCap := maxBaseVerifySpoolObjectBytes
		maxBaseVerifySpoolObjectBytes = 64 << 10
		t.Cleanup(func() { maxBaseVerifySpoolObjectBytes = origObjCap })

		primary := &countingGatedBaseBackend{data: want, etag: ""}
		mirror := &delayedChunkVerifiedBackend{data: want, etag: `"mirror-strong-v1"`}
		fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{
			FallbackOnNotFound: false,
			FailureThreshold:   1,
		})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		r, err := NewCachedRangeReaderAt(fb, "seg.log", sha, int64(len(want)), RangeReaderOptions{
			BlockSize: blockSize,
			Context:   ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt: %v", err)
		}
		defer func() { _ = r.Close() }()

		// Read 1: served via base-only primary full digest pass (unretained because > spool cap).
		got0 := make([]byte, 32)
		if _, err := r.ReadAt(got0, 0); err != nil {
			t.Fatalf("ReadAt block 0: %v", err)
		}
		if !bytes.Equal(got0, want[:32]) {
			t.Fatalf("block 0 mismatch")
		}
		primaryCallsAfterFirst := primary.rangeCalls.Load()
		if primaryCallsAfterFirst == 0 || mirror.rangeCalls.Load() != 0 {
			t.Fatalf("expected read 1 on primary only: primary=%d mirror=%d", primaryCallsAfterFirst, mirror.rangeCalls.Load())
		}

		// Read 2: primary refuses repeated full verify (0 extra primary I/O, circuit untouched)
		// and routes to healthy verified mirror, which verifies & latches strong ETag!
		got1 := make([]byte, 32)
		if _, err := r.ReadAt(got1, blockSize); err != nil {
			t.Fatalf("ReadAt block 1 via mirror: %v", err)
		}
		if !bytes.Equal(got1, want[blockSize:blockSize+32]) {
			t.Fatalf("block 1 mismatch")
		}
		if primary.rangeCalls.Load() != primaryCallsAfterFirst {
			t.Fatalf("primary must not repeat full download: before=%d after=%d", primaryCallsAfterFirst, primary.rangeCalls.Load())
		}
		if st := fb.Stats(); st.CircuitOpen || st.PrimaryErrors != 0 {
			t.Fatalf("primary repeated-verify refusal must not trip circuit: stats=%+v", st)
		}

		// Read 3: mirror uses its latched strong ETag (fast single-range read).
		mirrorBytesBefore := mirror.bytesServed.Load()
		got2 := make([]byte, 32)
		if _, err := r.ReadAt(got2, 2*blockSize); err != nil {
			t.Fatalf("ReadAt block 2 via mirror fast path: %v", err)
		}
		if !bytes.Equal(got2, want[2*blockSize:2*blockSize+32]) {
			t.Fatalf("block 2 mismatch")
		}
		if delta := mirror.bytesServed.Load() - mirrorBytesBefore; delta != int64(len(got2)) {
			t.Fatalf("mirror fast path delta=%d, want %d", delta, len(got2))
		}
	})

	t.Run("primary_only_reads_stays_fail_closed", func(t *testing.T) {
		origObjCap := maxBaseVerifySpoolObjectBytes
		maxBaseVerifySpoolObjectBytes = 64 << 10
		t.Cleanup(func() { maxBaseVerifySpoolObjectBytes = origObjCap })

		primary := &countingGatedBaseBackend{data: want, etag: ""}
		mirror := &delayedChunkVerifiedBackend{data: want, etag: `"mirror-strong-v1"`}
		fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		r, err := NewCachedRangeReaderAt(fb, "seg.log", sha, int64(len(want)), RangeReaderOptions{
			BlockSize: blockSize,
			Context:   withPrimaryOnlyReads(ctx),
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt: %v", err)
		}
		defer func() { _ = r.Close() }()

		if _, err := r.ReadAt(make([]byte, 32), 0); err != nil {
			t.Fatalf("ReadAt block 0: %v", err)
		}
		if _, err := r.ReadAt(make([]byte, 32), blockSize); !errors.Is(err, errors.ErrUnsupported) {
			t.Fatalf("primaryOnly block 1 err=%v, want ErrUnsupported", err)
		}
		if mirror.rangeCalls.Load() != 0 {
			t.Fatalf("primaryOnly must not touch mirror: calls=%d", mirror.rangeCalls.Load())
		}
	})

	t.Run("both_base_only_over_budget_fail_closed_independently", func(t *testing.T) {
		origObjCap := maxBaseVerifySpoolObjectBytes
		maxBaseVerifySpoolObjectBytes = 64 << 10
		t.Cleanup(func() { maxBaseVerifySpoolObjectBytes = origObjCap })

		primary := &countingGatedBaseBackend{data: want, etag: ""}
		mirror := &countingGatedBaseBackend{data: want, etag: ""}
		fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		r, err := NewCachedRangeReaderAt(fb, "seg.log", sha, int64(len(want)), RangeReaderOptions{
			BlockSize: blockSize,
			Context:   ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt: %v", err)
		}
		defer func() { _ = r.Close() }()

		// Read 1 on primary, Read 2 on mirror (each gets 1 unretained pass), Read 3 fails closed.
		if _, err := r.ReadAt(make([]byte, 32), 0); err != nil {
			t.Fatalf("ReadAt block 0 (primary): %v", err)
		}
		if _, err := r.ReadAt(make([]byte, 32), blockSize); err != nil {
			t.Fatalf("ReadAt block 1 (mirror): %v", err)
		}
		pCalls, mCalls := primary.rangeCalls.Load(), mirror.rangeCalls.Load()
		if _, err := r.ReadAt(make([]byte, 32), 2*blockSize); !errors.Is(err, errors.ErrUnsupported) {
			t.Fatalf("ReadAt block 2 err=%v, want ErrUnsupported", err)
		}
		if primary.rangeCalls.Load() != pCalls || mirror.rangeCalls.Load() != mCalls {
			t.Fatalf("unexpected repeated downloads on read 3: primary %d->%d mirror %d->%d", pCalls, primary.rangeCalls.Load(), mCalls, mirror.rangeCalls.Load())
		}
	})
}

func TestCachedRangeReaderAt_ConcurrentCacheDisabledEnforcesRepeatedVerifyLimit(t *testing.T) {
	ctx := context.Background()
	const blockSize = 64 << 10
	want := make([]byte, 4*blockSize)
	for i := range want {
		want[i] = byte((i*41 + 3) & 0xff)
	}
	sha := sha256HexBytes(want)

	t.Run("base_only_concurrent_read_ranges", func(t *testing.T) {
		primary := &countingGatedBaseBackend{
			data:          want,
			etag:          "",
			firstRangeHit: make(chan struct{}),
			releaseRange:  make(chan struct{}),
		}
		fb, err := NewFailoverBackend(primary, &plainNoVRFOBackend{inner: NewMemoryBackend()}, FailoverOptions{})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		r, err := NewCachedRangeReaderAt(fb, "seg.log", sha, int64(len(want)), RangeReaderOptions{
			BlockSize:           blockSize,
			PrefetchConcurrency: 4,
			DisableDataCache:    true,
			Context:             ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt: %v", err)
		}
		defer func() { _ = r.Close() }()

		offsets := []int64{0, blockSize, 2 * blockSize, 3 * blockSize}
		lengths := []int64{32, 32, 32, 32}
		dst := make([][]byte, 4)
		for i := range dst {
			dst[i] = make([]byte, 32)
		}
		errCh := make(chan error, 1)
		go func() {
			errCh <- r.ReadRanges(ctx, offsets, lengths, dst)
		}()
		<-primary.firstRangeHit
		time.Sleep(25 * time.Millisecond)
		close(primary.releaseRange)
		err = <-errCh
		if !errors.Is(err, errors.ErrUnsupported) {
			t.Fatalf("ReadRanges DisableDataCache concurrent err=%v, want ErrUnsupported", err)
		}
		// Only 1 full-object download may have run (zero parallel duplicate downloads).
		if primary.rangeCalls.Load() != 1 || primary.bytesServed.Load() != int64(len(want)) {
			t.Fatalf("expected exactly 1 full-object download, got calls=%d bytes=%d", primary.rangeCalls.Load(), primary.bytesServed.Load())
		}
	})

	t.Run("unpinned_verified_etagless_concurrent_read_ranges", func(t *testing.T) {
		primary := &delayedChunkVerifiedBackend{
			data:       want,
			etag:       "",
			perOpDelay: 30 * time.Millisecond,
		}
		fb, err := NewFailoverBackend(primary, NewMemoryBackend(), FailoverOptions{})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		r, err := NewCachedRangeReaderAt(fb, "seg.log", sha, int64(len(want)), RangeReaderOptions{
			BlockSize:           blockSize,
			PrefetchConcurrency: 4,
			DisableDataCache:    true,
			Context:             ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt: %v", err)
		}
		defer func() { _ = r.Close() }()

		offsets := []int64{0, blockSize, 2 * blockSize, 3 * blockSize}
		lengths := []int64{32, 32, 32, 32}
		dst := make([][]byte, 4)
		for i := range dst {
			dst[i] = make([]byte, 32)
		}
		err = r.ReadRanges(ctx, offsets, lengths, dst)
		if !errors.Is(err, errors.ErrUnsupported) {
			t.Fatalf("ReadRanges unpinned verified DisableDataCache err=%v, want ErrUnsupported", err)
		}
		if primary.rangeCalls.Load() != 1 || primary.bytesServed.Load() != int64(len(want)) {
			t.Fatalf("expected exactly 1 full-object download, got calls=%d bytes=%d", primary.rangeCalls.Load(), primary.bytesServed.Load())
		}
	})
}

func TestCachedRangeReaderAt_DirectMountWithWeakManifestETag(t *testing.T) {
	ctx := context.Background()
	const blockSize = 4 << 10

	localDir := t.TempDir()
	dbInst, err := treedb.Open(treedb.Options{Dir: localDir})
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	batch := dbInst.NewBatch()
	for i := 0; i < 64; i++ {
		val := make([]byte, 1024)
		for off := 0; off < len(val); off += 32 {
			sum := sha256.Sum256([]byte(fmt.Sprintf("direct-weak-%d-%d", i, off)))
			copy(val[off:], sum[:])
		}
		if err := batch.Set([]byte(fmt.Sprintf("weak-k-%03d", i)), val); err != nil {
			_ = batch.Close()
			_ = dbInst.Close()
			t.Fatalf("batch.Set: %v", err)
		}
	}
	if err := batch.WriteSync(); err != nil {
		_ = batch.Close()
		_ = dbInst.Close()
		t.Fatalf("batch.WriteSync: %v", err)
	}
	_ = batch.Close()
	if err := dbInst.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	src := NewMemoryBackend()
	const prefix = "direct-weak-mirror"
	if _, err := PublishSnapshot(ctx, nil, localDir, src, prefix, PublishOptions{
		SnapshotID: "snap-direct-weak",
		BlockSize:  blockSize,
	}); err != nil {
		t.Fatalf("PublishSnapshot: %v", err)
	}

	// Destination HTTP server returning the same weak ETag on HEAD/Stat and Range GET.
	var (
		mu   sync.Mutex
		objs = map[string][]byte{}
	)
	const weakTag = `W/"mirror-weak-1"`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/")
		mu.Lock()
		defer mu.Unlock()
		switch r.Method {
		case http.MethodPut:
			b, err := io.ReadAll(r.Body)
			if err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			objs[key] = b
			w.Header().Set("ETag", weakTag)
			w.WriteHeader(http.StatusCreated)
		case http.MethodHead:
			b, ok := objs[key]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("ETag", weakTag)
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(b)))
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			b, ok := objs[key]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("ETag", weakTag)
			if rng := r.Header.Get("Range"); strings.HasPrefix(rng, "bytes=") {
				var start, end int64
				if _, err := fmt.Sscanf(rng, "bytes=%d-%d", &start, &end); err == nil && start >= 0 && end >= start && start < int64(len(b)) {
					if end >= int64(len(b)) {
						end = int64(len(b)) - 1
					}
					slice := b[start : end+1]
					w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(b)))
					w.Header().Set("Content-Length", fmt.Sprintf("%d", len(slice)))
					w.WriteHeader(http.StatusPartialContent)
					_, _ = w.Write(slice)
					return
				}
			}
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(b)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(b)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	dstHTTP := NewHTTPBackend(srv.URL, srv.Client(), nil)
	mirroredManifest, _, err := MirrorSnapshot(ctx, src, dstHTTP, prefix, MirrorOptions{})
	if err != nil {
		t.Fatalf("MirrorSnapshot: %v", err)
	}
	if len(mirroredManifest.RemoteSegments) == 0 {
		t.Fatalf("expected mirrored remote segments")
	}
	for _, seg := range mirroredManifest.RemoteSegments {
		if seg.ETag != weakTag {
			t.Fatalf("mirrored segment %q ETag=%q, want %q", seg.Path, seg.ETag, weakTag)
		}
	}

	// Mount directly against dstHTTP (non-failover): unchanged mirrored segment with weak manifest ETag must succeed!
	h, err := OpenRemoteBackend(ctx, t.TempDir(), dstHTTP, prefix, OpenOptions{
		BlockSize: blockSize,
	})
	if err != nil {
		t.Fatalf("OpenRemoteBackend direct weak ETag: %v", err)
	}
	defer func() { _ = h.Close() }()
	var segRd *CachedRangeReaderAt
	for _, rd := range h.Readers {
		if rd.Size() > blockSize {
			segRd = rd
			break
		}
	}
	if segRd == nil {
		t.Fatalf("expected multi-block segment reader (>%d bytes) among %d readers", blockSize, len(h.Readers))
	}
	for blk := 0; blk < 2; blk++ {
		off := int64(blk) * blockSize
		got := make([]byte, 32)
		if _, err := segRd.ReadAt(got, off); err != nil {
			t.Fatalf("direct weak-ETag ReadAt block %d: %v", blk, err)
		}
	}
}

func TestCachedRangeReaderAt_DirectWeakETagDriftAndRemovalRejected(t *testing.T) {
	ctx := context.Background()
	const blockSize = 64 << 10
	dataV1 := make([]byte, 2*blockSize)
	for i := range dataV1 {
		dataV1[i] = byte((i*19 + 3) & 0xff)
	}
	dataV2 := make([]byte, len(dataV1))
	copy(dataV2, dataV1)
	dataV2[blockSize] ^= 0xff // same size, different bytes in block 1
	shaV1 := sha256HexBytes(dataV1)

	cases := []struct {
		name     string
		nextData []byte
		nextETag string
	}{
		{name: "changed_weak_etag_same_bytes", nextData: dataV1, nextETag: `W/"weak-2"`},
		{name: "changed_weak_etag_mutated_bytes", nextData: dataV2, nextETag: `W/"weak-2"`},
		{name: "missing_etag_after_weak_etag", nextData: dataV1, nextETag: ""},
		{name: "same_weak_etag_mutated_bytes_rejected_by_digest", nextData: dataV2, nextETag: `W/"weak-1"`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var (
				mu      sync.Mutex
				curData = append([]byte(nil), dataV1...)
				curETag = `W/"weak-1"`
			)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				b := curData
				et := curETag
				mu.Unlock()
				if et != "" {
					w.Header().Set("ETag", et)
				}
				if rng := r.Header.Get("Range"); strings.HasPrefix(rng, "bytes=") {
					var start, end int64
					if _, err := fmt.Sscanf(rng, "bytes=%d-%d", &start, &end); err == nil && start >= 0 && end >= start && start < int64(len(b)) {
						if end >= int64(len(b)) {
							end = int64(len(b)) - 1
						}
						slice := b[start : end+1]
						w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(b)))
						w.Header().Set("Content-Length", fmt.Sprintf("%d", len(slice)))
						w.WriteHeader(http.StatusPartialContent)
						_, _ = w.Write(slice)
						return
					}
				}
				w.WriteHeader(http.StatusBadRequest)
			}))
			defer srv.Close()

			hb := NewHTTPBackend(srv.URL, srv.Client(), nil)
			r, err := NewCachedRangeReaderAt(hb, "seg.log", shaV1, int64(len(dataV1)), RangeReaderOptions{
				BlockSize:                     blockSize,
				DisableDataCache:              true,
				AllowRepeatedFullObjectVerify: true,
				Context:                       ctx,
			})
			if err != nil {
				t.Fatalf("NewCachedRangeReaderAt: %v", err)
			}
			defer func() { _ = r.Close() }()

			// Read 1: unpinned direct HTTP read observes W/"weak-1", verifies SHA-256, and records weakETag.
			got0 := make([]byte, 32)
			if _, err := r.ReadAt(got0, 0); err != nil {
				t.Fatalf("ReadAt block 0: %v", err)
			}
			if !bytes.Equal(got0, dataV1[:32]) {
				t.Fatalf("block 0 mismatch")
			}

			// Mutate server state before read 2.
			mu.Lock()
			curData = append([]byte(nil), tc.nextData...)
			curETag = tc.nextETag
			mu.Unlock()

			// Read 2 must fail with ErrRemoteSnapshotStale before caching!
			if _, err := r.ReadAt(make([]byte, 32), blockSize); !errors.Is(err, ErrRemoteSnapshotStale) {
				t.Fatalf("ReadAt block 1 (%s) err=%v, want ErrRemoteSnapshotStale", tc.name, err)
			}
		})
	}
}

func TestCachedRangeReaderAt_SharedRAMCacheEvictionRespectsRepeatGuard(t *testing.T) {
	ctx := context.Background()
	const blockSize = 64 << 10
	dataA := make([]byte, 2*blockSize)
	dataB := make([]byte, 2*blockSize)
	for i := range dataA {
		dataA[i] = byte((i*17 + 1) & 0xff)
		dataB[i] = byte((i*29 + 5) & 0xff)
	}
	shaA := sha256HexBytes(dataA)
	shaB := sha256HexBytes(dataB)

	evictWithReaderB := func(t *testing.T, sharedRAM *SharedRangeBlockCache) {
		t.Helper()
		memB := NewMemoryBackend()
		if err := memB.Put(ctx, "b.log", dataB, "application/octet-stream"); err != nil {
			t.Fatalf("Put B: %v", err)
		}
		rB, err := NewCachedRangeReaderAt(memB, "b.log", shaB, int64(len(dataB)), RangeReaderOptions{
			BlockSize: blockSize,
			RAMCache:  sharedRAM,
			Context:   ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt B: %v", err)
		}
		defer func() { _ = rB.Close() }()
		if _, err := rB.ReadAt(make([]byte, 32), 0); err != nil {
			t.Fatalf("rB ReadAt block 0: %v", err)
		}
		if _, err := rB.ReadAt(make([]byte, 32), blockSize); err != nil {
			t.Fatalf("rB ReadAt block 1: %v", err)
		}
	}

	// Case 1: spool budget is available -> reader A retains its budgeted
	// reader-owned spool alongside shared RAMCache population, so reader B
	// evicting shared RAMCache never causes ErrUnsupported or re-downloads;
	// Close() releases the spool budget.
	t.Run("with_spool_budget_stays_readable_after_eviction", func(t *testing.T) {
		usedBefore := baseVerifySpoolUsedBytes.Load()
		sharedRAM := NewSharedRangeBlockCache(2 * blockSize)
		primaryA := &countingGatedBaseBackend{data: dataA, etag: ""}
		fbA, err := NewFailoverBackend(primaryA, &plainNoVRFOBackend{inner: NewMemoryBackend()}, FailoverOptions{})
		if err != nil {
			t.Fatalf("NewFailoverBackend A: %v", err)
		}
		rA, err := NewCachedRangeReaderAt(fbA, "a.log", shaA, int64(len(dataA)), RangeReaderOptions{
			BlockSize: blockSize,
			RAMCache:  sharedRAM,
			Context:   ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt A: %v", err)
		}

		gotA0 := make([]byte, 32)
		if _, err := rA.ReadAt(gotA0, 0); err != nil {
			_ = rA.Close()
			t.Fatalf("rA ReadAt block 0: %v", err)
		}
		if !bytes.Equal(gotA0, dataA[:32]) {
			_ = rA.Close()
			t.Fatalf("rA block 0 mismatch")
		}
		if gotUsed := baseVerifySpoolUsedBytes.Load() - usedBefore; gotUsed != int64(len(dataA)) {
			_ = rA.Close()
			t.Fatalf("expected budgeted spool reservation=%d, got delta=%d", len(dataA), gotUsed)
		}

		evictWithReaderB(t, sharedRAM)

		// Even after sharedRAM eviction, reader A serves block 1 from its
		// budgeted spool with zero re-downloads and zero ErrUnsupported!
		gotAfter := make([]byte, 32)
		if _, err := rA.ReadAt(gotAfter, blockSize); err != nil {
			_ = rA.Close()
			t.Fatalf("rA post-eviction ReadAt with spool budget err=%v", err)
		}
		if !bytes.Equal(gotAfter, dataA[blockSize:blockSize+32]) {
			_ = rA.Close()
			t.Fatalf("rA post-eviction bytes mismatch")
		}
		if primaryA.rangeCalls.Load() != 1 {
			_ = rA.Close()
			t.Fatalf("expected 1 total download with budgeted spool, got %d", primaryA.rangeCalls.Load())
		}
		if err := rA.Close(); err != nil {
			t.Fatalf("rA Close: %v", err)
		}
		if gotUsed := baseVerifySpoolUsedBytes.Load() - usedBefore; gotUsed != 0 {
			t.Fatalf("spool budget not released on Close: delta=%d", gotUsed)
		}
	})

	// Case 2: spool budget is unavailable (object exceeds per-object spool cap)
	// -> no reader-owned spool can be retained, so after shared RAMCache
	// eviction the repeat guard fails closed unless AllowRepeatedFullObjectVerify is true.
	for _, allow := range []bool{false, true} {
		t.Run(fmt.Sprintf("without_spool_budget_allow_repeated_%v", allow), func(t *testing.T) {
			origObjCap := maxBaseVerifySpoolObjectBytes
			maxBaseVerifySpoolObjectBytes = blockSize
			t.Cleanup(func() { maxBaseVerifySpoolObjectBytes = origObjCap })

			sharedRAM := NewSharedRangeBlockCache(2 * blockSize)
			primaryA := &countingGatedBaseBackend{data: dataA, etag: ""}
			fbA, err := NewFailoverBackend(primaryA, &plainNoVRFOBackend{inner: NewMemoryBackend()}, FailoverOptions{})
			if err != nil {
				t.Fatalf("NewFailoverBackend A: %v", err)
			}
			rA, err := NewCachedRangeReaderAt(fbA, "a.log", shaA, int64(len(dataA)), RangeReaderOptions{
				BlockSize:                     blockSize,
				RAMCache:                      sharedRAM,
				AllowRepeatedFullObjectVerify: allow,
				Context:                       ctx,
			})
			if err != nil {
				t.Fatalf("NewCachedRangeReaderAt A: %v", err)
			}
			defer func() { _ = rA.Close() }()

			gotA0 := make([]byte, 32)
			if _, err := rA.ReadAt(gotA0, 0); err != nil {
				t.Fatalf("rA ReadAt block 0: %v", err)
			}
			if !bytes.Equal(gotA0, dataA[:32]) {
				t.Fatalf("rA block 0 mismatch")
			}

			evictWithReaderB(t, sharedRAM)

			gotAfter := make([]byte, 32)
			_, err = rA.ReadAt(gotAfter, 0)
			if !allow {
				if !errors.Is(err, errors.ErrUnsupported) {
					t.Fatalf("rA post-eviction ReadAt err=%v, want ErrUnsupported", err)
				}
				if primaryA.rangeCalls.Load() != 1 {
					t.Fatalf("eviction bypassed repeat guard: rangeCalls=%d, want 1", primaryA.rangeCalls.Load())
				}
			} else {
				if err != nil {
					t.Fatalf("rA post-eviction ReadAt allow=true err=%v", err)
				}
				if !bytes.Equal(gotAfter, dataA[:32]) {
					t.Fatalf("rA post-eviction bytes mismatch")
				}
				if primaryA.rangeCalls.Load() != 2 {
					t.Fatalf("expected 2 downloads with allow=true, got %d", primaryA.rangeCalls.Load())
				}
			}
		})
	}
}

func TestCachedRangeReaderAt_DirectWeakETagConcurrentFullSpanSerialized(t *testing.T) {
	ctx := context.Background()
	const blockSize = 64 << 10
	want := make([]byte, 2*blockSize)
	for i := range want {
		want[i] = byte((i*37 + 13) & 0xff)
	}
	sha := sha256HexBytes(want)

	var (
		rangeCalls  atomic.Int64
		bytesServed atomic.Int64
		firstHit    = make(chan struct{})
		release     = make(chan struct{})
		hitOnce     sync.Once
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rangeCalls.Add(1)
		hitOnce.Do(func() { close(firstHit) })
		<-release
		w.Header().Set("ETag", `W/"weak-concurrent-1"`)
		if rng := r.Header.Get("Range"); strings.HasPrefix(rng, "bytes=") {
			var start, end int64
			if _, err := fmt.Sscanf(rng, "bytes=%d-%d", &start, &end); err == nil && start >= 0 && end >= start && start < int64(len(want)) {
				if end >= int64(len(want)) {
					end = int64(len(want)) - 1
				}
				slice := want[start : end+1]
				bytesServed.Add(int64(len(slice)))
				w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(want)))
				w.Header().Set("Content-Length", fmt.Sprintf("%d", len(slice)))
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(slice)
				return
			}
		}
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer srv.Close()

	hb := NewHTTPBackend(srv.URL, srv.Client(), nil)
	r, err := NewCachedRangeReaderAt(hb, "seg.log", sha, int64(len(want)), RangeReaderOptions{
		BlockSize:        blockSize,
		DisableDataCache: true,
		Context:          ctx,
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt: %v", err)
	}
	defer func() { _ = r.Close() }()

	const workers = 4
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		go func() {
			buf := make([]byte, len(want))
			_, rerr := r.ReadAt(buf, 0)
			if rerr == nil && !bytes.Equal(buf, want) {
				rerr = errors.New("payload mismatch")
			}
			errs <- rerr
		}()
	}

	<-firstHit
	time.Sleep(25 * time.Millisecond)
	close(release)

	okCount, unsupCount := 0, 0
	for i := 0; i < workers; i++ {
		e := <-errs
		switch {
		case e == nil:
			okCount++
		case errors.Is(e, errors.ErrUnsupported):
			unsupCount++
		default:
			t.Fatalf("unexpected concurrent direct weak-ETag err: %v", e)
		}
	}
	if okCount != 1 || unsupCount != workers-1 {
		t.Fatalf("outcomes: ok=%d unsup=%d, want (1, %d)", okCount, unsupCount, workers-1)
	}
	if rangeCalls.Load() != 1 || bytesServed.Load() != int64(len(want)) {
		t.Fatalf("expected exactly 1 full-object download, got calls=%d bytes=%d", rangeCalls.Load(), bytesServed.Load())
	}
}

type routedDeclinesDirectSelfVerifyingBackend struct {
	inner       *MemoryBackend
	routedCalls atomic.Int64
	directCalls atomic.Int64
}

func (b *routedDeclinesDirectSelfVerifyingBackend) Put(ctx context.Context, key string, data []byte, ct string) error {
	return b.inner.Put(ctx, key, data, ct)
}
func (b *routedDeclinesDirectSelfVerifyingBackend) Get(ctx context.Context, key string) ([]byte, error) {
	return b.inner.Get(ctx, key)
}
func (b *routedDeclinesDirectSelfVerifyingBackend) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	return b.inner.GetRange(ctx, key, off, n)
}
func (b *routedDeclinesDirectSelfVerifyingBackend) Stat(ctx context.Context, key string) (ObjectMeta, error) {
	return b.inner.Stat(ctx, key)
}
func (b *routedDeclinesDirectSelfVerifyingBackend) SelfVerifiesRange() bool { return true }
func (b *routedDeclinesDirectSelfVerifyingBackend) GetRangeVerifiedRouted(context.Context, string, int64, int64, int64, string) (RangeResponse, error) {
	b.routedCalls.Add(1)
	return RangeResponse{}, errors.ErrUnsupported
}
func (b *routedDeclinesDirectSelfVerifyingBackend) GetRangeVerified(ctx context.Context, key string, off, n, expectedSize int64, expectedETag string) (RangeResponse, error) {
	b.directCalls.Add(1)
	return b.inner.GetRangeVerified(ctx, key, off, n, expectedSize, expectedETag)
}

func TestCachedRangeReaderAt_RoutedUnsupportedFallsThroughToSafeDirectVerifier(t *testing.T) {
	ctx := context.Background()
	const blockSize = 64 << 10
	want := make([]byte, 2*blockSize)
	for i := range want {
		want[i] = byte((i*19 + 7) & 0xff)
	}
	mem := NewMemoryBackend()
	if err := mem.Put(ctx, "seg.log", want, "application/octet-stream"); err != nil {
		t.Fatalf("Put: %v", err)
	}
	meta, err := mem.Stat(ctx, "seg.log")
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	b := &routedDeclinesDirectSelfVerifyingBackend{inner: mem}
	r, err := NewCachedRangeReaderAt(b, "seg.log", sha256HexBytes(want), int64(len(want)), RangeReaderOptions{
		BlockSize:        blockSize,
		ETag:             meta.ETag,
		DisableDataCache: true,
		Context:          ctx,
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt: %v", err)
	}
	defer func() { _ = r.Close() }()

	for blk := 0; blk < 2; blk++ {
		off := int64(blk) * blockSize
		got := make([]byte, 32)
		if _, err := r.ReadAt(got, off); err != nil {
			t.Fatalf("ReadAt block %d: %v", blk, err)
		}
		if !bytes.Equal(got, want[off:off+32]) {
			t.Fatalf("block %d mismatch", blk)
		}
	}
	if b.routedCalls.Load() != 2 || b.directCalls.Load() != 2 {
		t.Fatalf("calls: routed=%d direct=%d, want (2, 2)", b.routedCalls.Load(), b.directCalls.Load())
	}
}

func TestFailoverBackend_HTTPPrimaryRangeIgnoredRoutesToVerifiedMirror(t *testing.T) {
	ctx := context.Background()
	const blockSize = 64 << 10
	want := make([]byte, 2*blockSize)
	for i := range want {
		want[i] = byte((i*23 + 3) & 0xff)
	}
	sha := sha256HexBytes(want)

	// Primary HTTP server ignores Range header and returns HTTP 200 (ErrRangeIgnored).
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("ETag", `"primary-200-etag"`)
		w.Header().Set("Content-Length", fmt.Sprintf("%d", len(want)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(want)
	}))
	defer srv.Close()

	primary := NewHTTPBackend(srv.URL, srv.Client(), nil)
	mirror := NewMemoryBackend()
	if err := mirror.Put(ctx, "seg.log", want, "application/octet-stream"); err != nil {
		t.Fatalf("Put mirror: %v", err)
	}

	fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{
		FallbackOnNotFound: true,
		FailureThreshold:   1,
	})
	if err != nil {
		t.Fatalf("NewFailoverBackend: %v", err)
	}

	// CachedRangeReaderAt: primary returns ErrRangeIgnored -> falls back to verified mirror without tripping circuit.
	r, err := NewCachedRangeReaderAt(fb, "seg.log", sha, int64(len(want)), RangeReaderOptions{
		BlockSize: blockSize,
		ETag:      `"primary-200-etag"`,
		Context:   ctx,
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt: %v", err)
	}
	defer func() { _ = r.Close() }()

	got := make([]byte, 32)
	if _, err := r.ReadAt(got, 0); err != nil {
		t.Fatalf("ReadAt with Range-ignoring primary: %v", err)
	}
	if !bytes.Equal(got, want[:32]) {
		t.Fatalf("payload mismatch")
	}
	if st := fb.Stats(); st.CircuitOpen || st.PrimaryErrors != 0 || st.FallbackReads == 0 {
		t.Fatalf("unexpected failover stats: %+v", st)
	}

	// Direct FailoverBackend.GetRangeVerified also routes to verified mirror when FallbackOnNotFound is true.
	resp, err := fb.GetRangeVerified(ctx, "seg.log", 0, 32, int64(len(want)), `"primary-200-etag"`)
	if err != nil {
		t.Fatalf("GetRangeVerified: %v", err)
	}
	if !bytes.Equal(resp.Data, want[:32]) {
		t.Fatalf("GetRangeVerified payload mismatch")
	}

	// primaryOnlyReads must still fail with ErrRangeIgnored without touching mirror.
	prevFallback := fb.Stats().FallbackReads
	if _, err := fb.GetRangeVerified(withPrimaryOnlyReads(ctx), "seg.log", 0, 32, int64(len(want)), `"primary-200-etag"`); !errors.Is(err, rangehttp.ErrRangeIgnored) {
		t.Fatalf("primaryOnly GetRangeVerified err=%v, want ErrRangeIgnored", err)
	}
	rPrimaryOnly, err := NewCachedRangeReaderAt(fb, "seg.log", sha, int64(len(want)), RangeReaderOptions{
		BlockSize: blockSize,
		ETag:      `"primary-200-etag"`,
		Context:   withPrimaryOnlyReads(ctx),
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt primaryOnly: %v", err)
	}
	defer func() { _ = rPrimaryOnly.Close() }()
	if _, err := rPrimaryOnly.ReadAt(make([]byte, 32), 0); !errors.Is(err, rangehttp.ErrRangeIgnored) {
		t.Fatalf("primaryOnly ReadAt err=%v, want ErrRangeIgnored", err)
	}
	if fb.Stats().FallbackReads != prevFallback {
		t.Fatalf("primaryOnly touched mirror: before=%d after=%d", prevFallback, fb.Stats().FallbackReads)
	}

	// Even with FallbackOnNotFound: false on a fresh (unlatched) reader, HTTP 200
	// ErrRangeIgnored routes to the verified mirror without tripping primary's circuit.
	fbDefault, err := NewFailoverBackend(primary, mirror, FailoverOptions{
		FallbackOnNotFound: false,
		FailureThreshold:   1,
	})
	if err != nil {
		t.Fatalf("NewFailoverBackend default: %v", err)
	}
	rDefault, err := NewCachedRangeReaderAt(fbDefault, "seg.log", sha, int64(len(want)), RangeReaderOptions{
		BlockSize: blockSize,
		ETag:      `"primary-200-etag"`,
		Context:   ctx,
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt default: %v", err)
	}
	defer func() { _ = rDefault.Close() }()
	gotDef := make([]byte, 32)
	if _, err := rDefault.ReadAt(gotDef, 0); err != nil {
		t.Fatalf("fresh reader FallbackOnNotFound=false ErrRangeIgnored ReadAt: %v", err)
	}
	if !bytes.Equal(gotDef, want[:32]) {
		t.Fatalf("fresh reader payload mismatch")
	}
	if st := fbDefault.Stats(); st.CircuitOpen || st.PrimaryErrors != 0 || st.FallbackReads == 0 {
		t.Fatalf("unexpected default failover stats: %+v", st)
	}
	respDef, err := fbDefault.GetRangeVerified(ctx, "seg.log", 0, 32, int64(len(want)), `"primary-200-etag"`)
	if err != nil {
		t.Fatalf("GetRangeVerified FallbackOnNotFound=false ErrRangeIgnored: %v", err)
	}
	if !bytes.Equal(respDef.Data, want[:32]) {
		t.Fatalf("GetRangeVerified default payload mismatch")
	}
}

func TestCachedRangeReaderAt_DirectUnpinnedMissingETagVerifiesSHA256(t *testing.T) {
	ctx := context.Background()
	const blockSize = 64 << 10
	dataV1 := make([]byte, 2*blockSize)
	for i := range dataV1 {
		dataV1[i] = byte((i*31 + 11) & 0xff)
	}
	dataCorrupt := make([]byte, len(dataV1))
	copy(dataCorrupt, dataV1)
	dataCorrupt[blockSize+7] ^= 0xff // same size, corrupted byte in block 1
	shaV1 := sha256HexBytes(dataV1)

	newNoETagServer := func(payload []byte) (*httptest.Server, *atomic.Int64) {
		var calls atomic.Int64
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			// Intentionally omit ETag header on HTTP 206 responses.
			if rng := r.Header.Get("Range"); strings.HasPrefix(rng, "bytes=") {
				var start, end int64
				if _, err := fmt.Sscanf(rng, "bytes=%d-%d", &start, &end); err == nil && start >= 0 && end >= start && start < int64(len(payload)) {
					if end >= int64(len(payload)) {
						end = int64(len(payload)) - 1
					}
					slice := payload[start : end+1]
					w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(payload)))
					w.Header().Set("Content-Length", fmt.Sprintf("%d", len(slice)))
					w.WriteHeader(http.StatusPartialContent)
					_, _ = w.Write(slice)
					return
				}
			}
			w.WriteHeader(http.StatusBadRequest)
		}))
		return srv, &calls
	}

	t.Run("full_object_valid_and_corrupt", func(t *testing.T) {
		srvOK, _ := newNoETagServer(dataV1)
		defer srvOK.Close()
		rOK, err := NewCachedRangeReaderAt(NewHTTPBackend(srvOK.URL, srvOK.Client(), nil), "seg.log", shaV1, int64(len(dataV1)), RangeReaderOptions{
			BlockSize:        blockSize,
			DisableDataCache: true,
			Context:          ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt OK: %v", err)
		}
		defer func() { _ = rOK.Close() }()
		got := make([]byte, len(dataV1))
		if _, err := rOK.ReadAt(got, 0); err != nil {
			t.Fatalf("full ReadAt OK: %v", err)
		}
		if !bytes.Equal(got, dataV1) {
			t.Fatalf("full ReadAt OK mismatch")
		}

		srvBad, _ := newNoETagServer(dataCorrupt)
		defer srvBad.Close()
		ramCache := NewSharedRangeBlockCache(4 << 20)
		rBad, err := NewCachedRangeReaderAt(NewHTTPBackend(srvBad.URL, srvBad.Client(), nil), "seg.log", shaV1, int64(len(dataV1)), RangeReaderOptions{
			BlockSize: blockSize,
			RAMCache:  ramCache,
			Context:   ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt bad: %v", err)
		}
		defer func() { _ = rBad.Close() }()
		if _, err := rBad.ReadAt(make([]byte, len(dataV1)), 0); !errors.Is(err, ErrRemoteSnapshotStale) {
			t.Fatalf("full ReadAt corrupt err=%v, want ErrRemoteSnapshotStale", err)
		}
		if ramCache.Len() != 0 {
			t.Fatalf("corrupt bytes must not be cached: ramLen=%d", ramCache.Len())
		}
	})

	t.Run("partial_valid_retains_and_corrupt_rejected_before_caching", func(t *testing.T) {
		srvOK, callsOK := newNoETagServer(dataV1)
		defer srvOK.Close()
		ramCache := NewSharedRangeBlockCache(4 << 20)
		rOK, err := NewCachedRangeReaderAt(NewHTTPBackend(srvOK.URL, srvOK.Client(), nil), "seg.log", shaV1, int64(len(dataV1)), RangeReaderOptions{
			BlockSize: blockSize,
			RAMCache:  ramCache,
			Context:   ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt partial OK: %v", err)
		}
		defer func() { _ = rOK.Close() }()
		got0 := make([]byte, 32)
		if _, err := rOK.ReadAt(got0, 0); err != nil {
			t.Fatalf("partial ReadAt block 0: %v", err)
		}
		if !bytes.Equal(got0, dataV1[:32]) {
			t.Fatalf("partial block 0 mismatch")
		}
		callsAfterFirst := callsOK.Load()
		got1 := make([]byte, 32)
		if _, err := rOK.ReadAt(got1, blockSize); err != nil {
			t.Fatalf("partial ReadAt block 1: %v", err)
		}
		if !bytes.Equal(got1, dataV1[blockSize:blockSize+32]) {
			t.Fatalf("partial block 1 mismatch")
		}
		if callsOK.Load() != callsAfterFirst {
			t.Fatalf("block 1 should be served from verified cache: before=%d after=%d", callsAfterFirst, callsOK.Load())
		}

		srvBad, _ := newNoETagServer(dataCorrupt)
		defer srvBad.Close()
		badCache := NewSharedRangeBlockCache(4 << 20)
		rBad, err := NewCachedRangeReaderAt(NewHTTPBackend(srvBad.URL, srvBad.Client(), nil), "seg.log", shaV1, int64(len(dataV1)), RangeReaderOptions{
			BlockSize: blockSize,
			RAMCache:  badCache,
			Context:   ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt partial bad: %v", err)
		}
		defer func() { _ = rBad.Close() }()
		// Reading block 0 (even though corruption is in block 1!) must fail with ErrRemoteSnapshotStale and cache nothing!
		if _, err := rBad.ReadAt(make([]byte, 32), 0); !errors.Is(err, ErrRemoteSnapshotStale) {
			t.Fatalf("partial ReadAt corrupt err=%v, want ErrRemoteSnapshotStale", err)
		}
		if badCache.Len() != 0 {
			t.Fatalf("corrupt bytes must not be cached: ramLen=%d", badCache.Len())
		}
	})
}

func TestCachedRangeReaderAt_RAMFitVerifyRespectsGlobalSpoolBudget(t *testing.T) {
	ctx := context.Background()
	const blockSize = 64 << 10
	const objSize = 2 * blockSize
	usedBefore := baseVerifySpoolUsedBytes.Load()

	origGlobalCap := maxBaseVerifySpoolGlobalBytes
	// Allow only ONE 128 KiB verification buffer/spool globally at a time even
	// though RAMCache is large enough to fit multiple objects.
	maxBaseVerifySpoolGlobalBytes = usedBefore + objSize
	t.Cleanup(func() { maxBaseVerifySpoolGlobalBytes = origGlobalCap })

	sharedRAM := NewSharedRangeBlockCache(4 << 20)
	makeData := func(seed byte) []byte {
		b := make([]byte, objSize)
		for i := range b {
			b[i] = byte((int(seed)*31 + i*17) & 0xff)
		}
		return b
	}
	data1 := makeData(1)
	data2 := makeData(2)

	p1 := &countingGatedBaseBackend{data: data1, etag: ""}
	fb1, err := NewFailoverBackend(p1, &plainNoVRFOBackend{inner: NewMemoryBackend()}, FailoverOptions{})
	if err != nil {
		t.Fatalf("NewFailoverBackend 1: %v", err)
	}
	r1, err := NewCachedRangeReaderAt(fb1, "obj1.log", sha256HexBytes(data1), objSize, RangeReaderOptions{
		BlockSize: blockSize,
		RAMCache:  sharedRAM,
		Context:   ctx,
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt 1: %v", err)
	}

	p2 := &countingGatedBaseBackend{data: data2, etag: ""}
	fb2, err := NewFailoverBackend(p2, &plainNoVRFOBackend{inner: NewMemoryBackend()}, FailoverOptions{})
	if err != nil {
		t.Fatalf("NewFailoverBackend 2: %v", err)
	}
	r2, err := NewCachedRangeReaderAt(fb2, "obj2.log", sha256HexBytes(data2), objSize, RangeReaderOptions{
		BlockSize: blockSize,
		RAMCache:  sharedRAM,
		Context:   ctx,
	})
	if err != nil {
		_ = r1.Close()
		t.Fatalf("NewCachedRangeReaderAt 2: %v", err)
	}

	// Reader 1 reserves the entire global spool budget (objSize).
	if _, err := r1.ReadAt(make([]byte, 32), 0); err != nil {
		_ = r1.Close()
		_ = r2.Close()
		t.Fatalf("r1 ReadAt block 0: %v", err)
	}
	if cur := baseVerifySpoolUsedBytes.Load(); cur != usedBefore+objSize {
		_ = r1.Close()
		_ = r2.Close()
		t.Fatalf("expected spool used=%d, got %d", usedBefore+objSize, cur)
	}

	// Reader 2 also fits in sharedRAM (4 MiB), yet must NOT exceed the global
	// spool budget: block 0 succeeds via unretained full digest verify, spool
	// usage stays capped at usedBefore+objSize, and block 1 fails closed.
	if _, err := r2.ReadAt(make([]byte, 32), 0); err != nil {
		_ = r1.Close()
		_ = r2.Close()
		t.Fatalf("r2 ReadAt block 0: %v", err)
	}
	if cur := baseVerifySpoolUsedBytes.Load(); cur > maxBaseVerifySpoolGlobalBytes {
		_ = r1.Close()
		_ = r2.Close()
		t.Fatalf("RAM-fit verification exceeded global spool budget: used=%d cap=%d", cur, maxBaseVerifySpoolGlobalBytes)
	}
	if _, err := r2.ReadAt(make([]byte, 32), blockSize); !errors.Is(err, errors.ErrUnsupported) {
		_ = r1.Close()
		_ = r2.Close()
		t.Fatalf("r2 unbudgeted block 1 err=%v, want ErrUnsupported", err)
	}

	_ = r1.Close()
	_ = r2.Close()
	if cur := baseVerifySpoolUsedBytes.Load(); cur != usedBefore {
		t.Fatalf("spool budget not restored after Close: used=%d want=%d", cur, usedBefore)
	}
}

func TestCachedRangeReaderAt_TryCacheWrongLengthDiskBlockDoesNotPoisonRAMCache(t *testing.T) {
	ctx := context.Background()
	const blockSize = 64 << 10
	want := make([]byte, 2*blockSize)
	for i := range want {
		want[i] = byte((i*43 + 9) & 0xff)
	}
	sha := sha256HexBytes(want)

	ramCache := NewSharedRangeBlockCache(4 << 20)
	diskCache, err := NewDiskRangeBlockCache(t.TempDir())
	if err != nil {
		t.Fatalf("NewDiskRangeBlockCache: %v", err)
	}

	// Seed a CRC-valid but wrong-length entry for block 0 in DiskRangeBlockCache.
	blk0Key := remotereader.BlockKey{
		SegmentSHA256: sha,
		BlockSize:     blockSize,
		BlockIdx:      0,
	}
	wrongLenPayload := []byte("short-crc-valid-wrong-length-block")
	diskCache.Put(blk0Key, wrongLenPayload)

	// Verify tryCache rejects the wrong-length disk block WITHOUT promoting it into RAMCache!
	primary := &countingGatedBaseBackend{data: want, etag: ""}
	fb, err := NewFailoverBackend(primary, &plainNoVRFOBackend{inner: NewMemoryBackend()}, FailoverOptions{})
	if err != nil {
		t.Fatalf("NewFailoverBackend: %v", err)
	}
	src := &rangeSource{
		backend:   fb,
		failover:  fb,
		key:       "seg.log",
		sha:       sha,
		size:      int64(len(want)),
		blockSize: blockSize,
		ramCache:  ramCache,
		diskCache: diskCache,
	}
	if _, ok := src.tryCache(0, blockSize); ok {
		t.Fatalf("tryCache unexpectedly accepted wrong-length disk block")
	}
	if gotRAM, ok := ramCache.Get(blk0Key); ok {
		t.Fatalf("tryCache poisoned RAMCache with wrong-length disk block (len=%d)", len(gotRAM))
	}

	// End-to-end ReadRanges + subsequent ReadAt must fetch valid bytes and never
	// serve the wrong-length disk entry from RAMCache.
	r, err := NewCachedRangeReaderAt(fb, "seg.log", sha, int64(len(want)), RangeReaderOptions{
		BlockSize: blockSize,
		RAMCache:  ramCache,
		DiskCache: diskCache,
		Context:   ctx,
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt: %v", err)
	}
	defer func() { _ = r.Close() }()

	dst := [][]byte{make([]byte, 32)}
	if err := r.ReadRanges(ctx, []int64{0}, []int64{32}, dst); err != nil {
		t.Fatalf("ReadRanges: %v", err)
	}
	if !bytes.Equal(dst[0], want[:32]) {
		t.Fatalf("ReadRanges mismatch")
	}
	gotAt := make([]byte, 32)
	if _, err := r.ReadAt(gotAt, 0); err != nil {
		t.Fatalf("ReadAt after ReadRanges: %v", err)
	}
	if !bytes.Equal(gotAt, want[:32]) {
		t.Fatalf("ReadAt mismatch after ReadRanges")
	}
	if gotRAM, ok := ramCache.Get(blk0Key); ok && int64(len(gotRAM)) != blockSize {
		t.Fatalf("RAMCache contains wrong-length entry after reads: len=%d want=%d", len(gotRAM), blockSize)
	}
}

func TestCachedRangeReaderAt_DirectUnpinnedStrongETagVerifiesSHA256BeforeAdoption(t *testing.T) {
	ctx := context.Background()
	const blockSize = 64 << 10
	want := make([]byte, 2*blockSize)
	for i := range want {
		want[i] = byte((i*13 + 7) & 0xff)
	}
	replaced := make([]byte, len(want))
	copy(replaced, want)
	replaced[blockSize+11] ^= 0xff // same size, different bytes in block 1
	wantSHA := sha256HexBytes(want)

	newStrongETagServer := func(payload []byte, etag string) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("ETag", etag)
			if rng := r.Header.Get("Range"); strings.HasPrefix(rng, "bytes=") {
				var start, end int64
				if _, err := fmt.Sscanf(rng, "bytes=%d-%d", &start, &end); err == nil && start >= 0 && end >= start && start < int64(len(payload)) {
					if end >= int64(len(payload)) {
						end = int64(len(payload)) - 1
					}
					slice := payload[start : end+1]
					w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(payload)))
					w.Header().Set("Content-Length", fmt.Sprintf("%d", len(slice)))
					w.WriteHeader(http.StatusPartialContent)
					_, _ = w.Write(slice)
					return
				}
			}
			w.WriteHeader(http.StatusBadRequest)
		}))
	}

	// 1. Same-size replacement with a strong ETag MUST be rejected on BOTH
	//    full-span and partial reads without adopting the ETag or poisoning RAM/Disk caches.
	for _, fullSpan := range []bool{true, false} {
		name := "partial_read"
		if fullSpan {
			name = "full_span_read"
		}
		t.Run("corrupt_strong_etag_"+name, func(t *testing.T) {
			srv := newStrongETagServer(replaced, `"strong-replaced-v2"`)
			defer srv.Close()

			ramCache := NewSharedRangeBlockCache(4 << 20)
			diskCache, err := NewDiskRangeBlockCache(t.TempDir())
			if err != nil {
				t.Fatalf("NewDiskRangeBlockCache: %v", err)
			}
			opts := RangeReaderOptions{
				BlockSize: blockSize,
				RAMCache:  ramCache,
				DiskCache: diskCache,
				Context:   ctx,
			}
			if fullSpan {
				// DisableDataCache so ReadAt(len(want), 0) issues a direct full-span origin read.
				opts.DisableDataCache = true
			}
			r, err := NewCachedRangeReaderAt(NewHTTPBackend(srv.URL, srv.Client(), nil), "seg.log", wantSHA, int64(len(want)), opts)
			if err != nil {
				t.Fatalf("NewCachedRangeReaderAt: %v", err)
			}
			defer func() { _ = r.Close() }()

			readLen := 32
			if fullSpan {
				readLen = len(want)
			}
			if _, err := r.ReadAt(make([]byte, readLen), 0); !errors.Is(err, ErrRemoteSnapshotStale) {
				t.Fatalf("%s corrupt strong-ETag err=%v, want ErrRemoteSnapshotStale", name, err)
			}
			if ramCache.Len() != 0 {
				t.Fatalf("corrupt bytes poisoned RAMCache: len=%d", ramCache.Len())
			}
			for blk := int64(0); blk < 2; blk++ {
				if _, ok := diskCache.Get(remotereader.BlockKey{SegmentSHA256: wantSHA, BlockSize: blockSize, BlockIdx: blk}); ok {
					t.Fatalf("corrupt bytes poisoned DiskCache block %d", blk)
				}
			}
		})
	}

	// 2. Unchanged object with strong ETag verifies digest once on first unpinned
	//    partial read, latches the strong pin, and serves subsequent misses on the
	//    fast 1-request pinned path.
	t.Run("valid_strong_etag_latches_after_digest_verify", func(t *testing.T) {
		var bytesServed atomic.Int64
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("ETag", `"strong-valid-v1"`)
			if rng := r.Header.Get("Range"); strings.HasPrefix(rng, "bytes=") {
				var start, end int64
				if _, err := fmt.Sscanf(rng, "bytes=%d-%d", &start, &end); err == nil && start >= 0 && end >= start && start < int64(len(want)) {
					if end >= int64(len(want)) {
						end = int64(len(want)) - 1
					}
					slice := want[start : end+1]
					bytesServed.Add(int64(len(slice)))
					w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(want)))
					w.Header().Set("Content-Length", fmt.Sprintf("%d", len(slice)))
					w.WriteHeader(http.StatusPartialContent)
					_, _ = w.Write(slice)
					return
				}
			}
			w.WriteHeader(http.StatusBadRequest)
		}))
		defer srv.Close()

		r, err := NewCachedRangeReaderAt(NewHTTPBackend(srv.URL, srv.Client(), nil), "seg.log", wantSHA, int64(len(want)), RangeReaderOptions{
			BlockSize:        blockSize,
			DisableDataCache: true,
			Context:          ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt: %v", err)
		}
		defer func() { _ = r.Close() }()

		got0 := make([]byte, 32)
		if _, err := r.ReadAt(got0, 0); err != nil {
			t.Fatalf("ReadAt block 0: %v", err)
		}
		if !bytes.Equal(got0, want[:32]) {
			t.Fatalf("block 0 mismatch")
		}
		afterFirst := bytesServed.Load()

		// Block 1 uses the latched strong pin (downloads only the requested 32 bytes, not full object).
		got1 := make([]byte, 32)
		if _, err := r.ReadAt(got1, blockSize); err != nil {
			t.Fatalf("ReadAt block 1 pinned fast path: %v", err)
		}
		if !bytes.Equal(got1, want[blockSize:blockSize+32]) {
			t.Fatalf("block 1 mismatch")
		}
		if delta := bytesServed.Load() - afterFirst; delta != 32 {
			t.Fatalf("block 1 pinned delta=%d, want 32", delta)
		}
	})
}

// explicitUnmarkedCondVRBackend implements ConditionalBackend and an explicit,
// non-promoted VerifiedRangeBackend.GetRangeVerified without implementing
// SelfVerifyingRangeBackend, GetWithETagBackend, or streaming helpers.
type explicitUnmarkedCondVRBackend struct {
	inner            *MemoryBackend
	force412Once     atomic.Bool
	getRangeVerCalls atomic.Int64
}

func (b *explicitUnmarkedCondVRBackend) Put(ctx context.Context, key string, data []byte, ct string) error {
	return b.inner.Put(ctx, key, data, ct)
}
func (b *explicitUnmarkedCondVRBackend) Get(ctx context.Context, key string) ([]byte, error) {
	return b.inner.Get(ctx, key)
}
func (b *explicitUnmarkedCondVRBackend) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	return b.inner.GetRange(ctx, key, off, n)
}
func (b *explicitUnmarkedCondVRBackend) Stat(ctx context.Context, key string) (ObjectMeta, error) {
	return b.inner.Stat(ctx, key)
}
func (b *explicitUnmarkedCondVRBackend) PutIfAbsent(ctx context.Context, key string, data []byte, ct string) (string, error) {
	if strings.Contains(key, "value-l255-000001.log") && b.force412Once.CompareAndSwap(true, false) {
		// Simulate a concurrent winner having just written identical bytes.
		if err := b.inner.Put(ctx, key, data, ct); err != nil {
			return "", err
		}
		return "", ErrPreconditionFailed
	}
	return b.inner.PutIfAbsent(ctx, key, data, ct)
}
func (b *explicitUnmarkedCondVRBackend) PutIfMatch(ctx context.Context, key string, data []byte, ct, expectedETag string) (string, error) {
	return b.inner.PutIfMatch(ctx, key, data, ct, expectedETag)
}
func (b *explicitUnmarkedCondVRBackend) GetRangeVerified(ctx context.Context, key string, off, n, expectedSize int64, expectedETag string) (RangeResponse, error) {
	b.getRangeVerCalls.Add(1)
	return b.inner.GetRangeVerified(ctx, key, off, n, expectedSize, expectedETag)
}

func TestStageIncrementalSnapshot_ExplicitUnmarkedVerifiedRangeBackend(t *testing.T) {
	ctx := context.Background()
	segData := make([]byte, 128<<10)
	for i := range segData {
		segData[i] = byte((i*17 + 5) & 0xff)
	}
	segSHA := sha256HexBytes(segData)
	idxData := []byte("idx-unmarked-vr")
	idxSHA := sha256HexBytes(idxData)

	localDir := t.TempDir()
	vlogDir := filepath.Join(localDir, "value_vlog")
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(localDir, "index.db"), idxData, 0o644); err != nil {
		t.Fatalf("WriteFile index.db: %v", err)
	}
	if err := os.WriteFile(filepath.Join(vlogDir, "value-l255-000001.log"), segData, 0o644); err != nil {
		t.Fatalf("WriteFile seg: %v", err)
	}

	inv := &SnapshotInventory{
		SchemaVersion: SnapshotManifestSchemaVersion,
		Files: []SnapshotFile{
			{Path: "index.db", Bytes: int64(len(idxData)), SHA256: idxSHA},
			{Path: "value_vlog/value-l255-000001.log", Bytes: int64(len(segData)), SHA256: segSHA},
		},
	}

	// 1. 412 race during StageIncrementalSnapshot verifies winning identical object via explicit GetRangeVerified.
	t.Run("412_race_uses_explicit_get_range_verified", func(t *testing.T) {
		b := &explicitUnmarkedCondVRBackend{inner: NewMemoryBackend()}
		b.force412Once.Store(true)
		m, err := StageIncrementalSnapshot(ctx, nil, localDir, b, "pfx", nil, PublishOptions{
			SnapshotID:  "snap-unmarked-412",
			Inventory:   inv,
			Concurrency: 1,
		})
		if err != nil {
			t.Fatalf("StageIncrementalSnapshot 412 race: %v", err)
		}
		if len(m.RemoteSegments) != 1 || !isStrongETag(m.RemoteSegments[0].ETag) {
			t.Fatalf("unexpected RemoteSegments: %+v", m.RemoteSegments)
		}
		if b.getRangeVerCalls.Load() == 0 {
			t.Fatalf("expected explicit GetRangeVerified to be used for 412 verification")
		}
	})

	// 2. Inventory dedup hit (object already exists before Stat) uses bounded explicit GetRangeVerified.
	t.Run("inventory_dedup_hit_uses_explicit_get_range_verified", func(t *testing.T) {
		mem := NewMemoryBackend()
		objKey := fmt.Sprintf("pfx/objects/%s/%s/value-l255-000001.log", segSHA[:2], segSHA)
		if err := mem.Put(ctx, objKey, segData, "application/octet-stream"); err != nil {
			t.Fatalf("seed existing object: %v", err)
		}
		b := &explicitUnmarkedCondVRBackend{inner: mem}
		m, err := StageIncrementalSnapshot(ctx, nil, localDir, b, "pfx", nil, PublishOptions{
			SnapshotID:  "snap-unmarked-dedup",
			Inventory:   inv,
			Concurrency: 1,
		})
		if err != nil {
			t.Fatalf("StageIncrementalSnapshot inventory dedup hit: %v", err)
		}
		if len(m.RemoteSegments) != 1 || !isStrongETag(m.RemoteSegments[0].ETag) {
			t.Fatalf("unexpected RemoteSegments: %+v", m.RemoteSegments)
		}
		if b.getRangeVerCalls.Load() == 0 {
			t.Fatalf("expected explicit GetRangeVerified to be used for inventory dedup verification")
		}
	})
}

type stagedTwoSpanDirectVRBackend struct {
	data             []byte
	etag             string
	span2ProbeHit    chan struct{}
	releaseSpan2     chan struct{}
	span2Once        sync.Once
	fullObjReadCount atomic.Int64
	shortReadCount   atomic.Int64
}

func (b *stagedTwoSpanDirectVRBackend) Put(context.Context, string, []byte, string) error {
	return errors.ErrUnsupported
}
func (b *stagedTwoSpanDirectVRBackend) Get(context.Context, string) ([]byte, error) {
	return nil, errors.ErrUnsupported
}
func (b *stagedTwoSpanDirectVRBackend) GetRange(context.Context, string, int64, int64) ([]byte, error) {
	return nil, errors.ErrUnsupported
}
func (b *stagedTwoSpanDirectVRBackend) Stat(context.Context, string) (ObjectMeta, error) {
	return ObjectMeta{Size: int64(len(b.data)), ETag: b.etag}, nil
}
func (b *stagedTwoSpanDirectVRBackend) GetRangeVerified(_ context.Context, _ string, offset, length, expectedSize int64, expectedETag string) (RangeResponse, error) {
	// Pause span 2's initial unpinned probe (offset > 0, expectedETag == "") until
	// span 1 has completed full-object verification and pinned b.etag!
	if offset > 0 && expectedETag == "" {
		b.span2Once.Do(func() { close(b.span2ProbeHit) })
		<-b.releaseSpan2
	}
	if offset == 0 && length == int64(len(b.data)) {
		b.fullObjReadCount.Add(1)
	} else if expectedETag != "" {
		b.shortReadCount.Add(1)
	}
	if expectedSize >= 0 && int64(len(b.data)) != expectedSize {
		return RangeResponse{}, ErrRemoteSnapshotStale
	}
	if expectedETag != "" && !etagsMatch(b.etag, expectedETag) {
		return RangeResponse{}, ErrRemoteSnapshotStale
	}
	end := min(offset+length, int64(len(b.data)))
	return RangeResponse{
		Data:      append([]byte(nil), b.data[offset:end]...),
		TotalSize: int64(len(b.data)),
		ETag:      b.etag,
	}, nil
}

func TestCachedRangeReaderAt_DirectBatchedSpanReusesStrongPinWithoutSecondFullDownload(t *testing.T) {
	ctx := context.Background()
	const blockSize = 64 << 10
	want := make([]byte, 2*blockSize)
	for i := range want {
		want[i] = byte((i*23 + 3) & 0xff)
	}
	sha := sha256HexBytes(want)

	b := &stagedTwoSpanDirectVRBackend{
		data:          want,
		etag:          `"direct-strong-v1"`,
		span2ProbeHit: make(chan struct{}),
		releaseSpan2:  make(chan struct{}),
	}
	r, err := NewCachedRangeReaderAt(b, "seg.log", sha, int64(len(want)), RangeReaderOptions{
		BlockSize:           blockSize,
		PrefetchConcurrency: 2,
		DisableDataCache:    true,
		Context:             ctx,
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt: %v", err)
	}
	defer func() { _ = r.Close() }()

	dst0 := make([]byte, 32)
	dst1 := make([]byte, 32)
	span2ErrCh := make(chan error, 1)
	go func() {
		_, rerr := r.ReadAt(dst1, blockSize)
		span2ErrCh <- rerr
	}()

	// Deterministically wait until span 2 is paused inside its initial unpinned
	// probe (offset > 0, expectedETag == "") before launching span 1.
	<-b.span2ProbeHit

	// Run span 1 to completion so it finishes full-object verification, latches
	// the strong ETag pin, and retires its verification flight before span 2
	// reaches readDirectDigestVerified.
	if _, err := r.ReadAt(dst0, 0); err != nil {
		close(b.releaseSpan2)
		t.Fatalf("ReadAt span 1: %v", err)
	}
	close(b.releaseSpan2)

	if err := <-span2ErrCh; err != nil {
		t.Fatalf("ReadAt span 2: %v", err)
	}
	if !bytes.Equal(dst0, want[:32]) || !bytes.Equal(dst1, want[blockSize:blockSize+32]) {
		t.Fatalf("ReadAt payload mismatch")
	}
	if b.fullObjReadCount.Load() != 1 {
		t.Fatalf("expected exactly 1 full-object download, got %d", b.fullObjReadCount.Load())
	}
	if b.shortReadCount.Load() != 1 {
		t.Fatalf("expected span 2 to reuse strong pin via 1 short pinned read, got %d", b.shortReadCount.Load())
	}
}

type pausingTransparentMeterWrapper struct {
	*FailoverBackend
	onMeterHit chan struct{}
	release    chan struct{}
	paused     atomic.Bool
}

func (w *pausingTransparentMeterWrapper) UnwrapTransparentBackend() Backend {
	return w.FailoverBackend
}
func (w *pausingTransparentMeterWrapper) ForwardsVerifiedRange() bool { return true }
func (w *pausingTransparentMeterWrapper) RecordTransparentRangeRead(bool, uint64, time.Duration, error) {
	if w.paused.CompareAndSwap(false, true) {
		close(w.onMeterHit)
		<-w.release
	}
}
func (w *pausingTransparentMeterWrapper) RecordTransparentVerificationIO(int64, int64, int64, int64, int64) {
}

func TestCachedRangeReaderAt_FailoverPublishesStrongPinBeforeRetiringFlight(t *testing.T) {
	ctx := context.Background()
	const blockSize = 64 << 10
	want := make([]byte, 2*blockSize)
	for i := range want {
		want[i] = byte((i*37 + 11) & 0xff)
	}
	sha := sha256HexBytes(want)

	primary := &stagedTwoSpanDirectVRBackend{
		data:          want,
		etag:          `"failover-strong-v1"`,
		span2ProbeHit: make(chan struct{}),
		releaseSpan2:  make(chan struct{}),
	}
	// Release span2Probe gate unused here (failover does not do an unpinned offset>0 probe).
	close(primary.releaseSpan2)

	fb, err := NewFailoverBackend(primary, NewMemoryBackend(), FailoverOptions{})
	if err != nil {
		t.Fatalf("NewFailoverBackend: %v", err)
	}
	wrapped := &pausingTransparentMeterWrapper{
		FailoverBackend: fb,
		onMeterHit:      make(chan struct{}),
		release:         make(chan struct{}),
	}
	r, err := NewCachedRangeReaderAt(wrapped, "seg.log", sha, int64(len(want)), RangeReaderOptions{
		BlockSize:        blockSize,
		DisableDataCache: true,
		Context:          ctx,
	})
	if err != nil {
		t.Fatalf("NewCachedRangeReaderAt: %v", err)
	}
	defer func() { _ = r.Close() }()

	// Miss 1 completes full-object verification, retires flight, and pauses inside
	// RecordTransparentRangeRead BEFORE rangeSource.read reaches its post-read etagMu block.
	err1 := make(chan error, 1)
	go func() {
		buf0 := make([]byte, 32)
		_, rerr := r.ReadAt(buf0, 0)
		if rerr == nil && !bytes.Equal(buf0, want[:32]) {
			rerr = errors.New("block 0 mismatch")
		}
		err1 <- rerr
	}()

	<-wrapped.onMeterHit

	// While Miss 1 is paused after flight retirement, Miss 2 arrives on block 1.
	// Because finish() published the strong replica pin BEFORE retiring the flight,
	// Miss 2 must take the fast 1-request pinned path with ZERO second full download!
	buf1 := make([]byte, 32)
	if _, err := r.ReadAt(buf1, blockSize); err != nil {
		close(wrapped.release)
		t.Fatalf("Miss 2 ReadAt while Miss 1 paused in metering: %v", err)
	}
	if !bytes.Equal(buf1, want[blockSize:blockSize+32]) {
		close(wrapped.release)
		t.Fatalf("block 1 mismatch")
	}
	close(wrapped.release)

	if err := <-err1; err != nil {
		t.Fatalf("Miss 1 ReadAt: %v", err)
	}
	if primary.fullObjReadCount.Load() != 1 {
		t.Fatalf("expected exactly 1 full-object download, got %d", primary.fullObjReadCount.Load())
	}
	if primary.shortReadCount.Load() != 1 {
		t.Fatalf("expected Miss 2 to use published strong pin via 1 short read, got %d", primary.shortReadCount.Load())
	}
}

func TestCachedRangeReaderAt_BaseOnlyPrimaryDigestFallbackWhenVerifiedMirrorUnavailable(t *testing.T) {
	ctx := context.Background()
	const blockSize = 64 << 10
	want := make([]byte, 2*blockSize)
	for i := range want {
		want[i] = byte((i*41 + 9) & 0xff)
	}
	sha := sha256HexBytes(want)

	t.Run("pinned_initial_read_tries_mirror_first_then_digest_verifies_base_primary", func(t *testing.T) {
		primary := &countingGatedBaseBackend{data: want, etag: `"primary-base-v1"`}
		mirror := &customETagVerifiedBackend{
			data:     want,
			etag:     `"mirror-v1"`,
			rangeErr: context.DeadlineExceeded,
		}
		fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{
			FallbackOnNotFound: true,
		})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		r, err := NewCachedRangeReaderAt(fb, "seg.log", sha, int64(len(want)), RangeReaderOptions{
			BlockSize: blockSize,
			ETag:      `"primary-base-v1"`,
			Context:   ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt: %v", err)
		}
		defer func() { _ = r.Close() }()

		got0 := make([]byte, 32)
		if _, err := r.ReadAt(got0, 0); err != nil {
			t.Fatalf("ReadAt with unavailable verified mirror: %v", err)
		}
		if !bytes.Equal(got0, want[:32]) {
			t.Fatalf("block 0 mismatch")
		}
		if mirror.verifiedCalls.Load() != 1 {
			t.Fatalf("expected verified mirror to be preferred first (calls=%d, want 1)", mirror.verifiedCalls.Load())
		}
		if primary.rangeCalls.Load() != 1 {
			t.Fatalf("expected base-only primary digest verification after mirror failed (calls=%d, want 1)", primary.rangeCalls.Load())
		}
		// Standalone GetRangeVerified contract remains unchanged (still fails when mirror fails, never raw base primary).
		if _, err := fb.GetRangeVerified(ctx, "seg.log", 0, 32, int64(len(want)), `"primary-base-v1"`); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("standalone GetRangeVerified err=%v, want DeadlineExceeded", err)
		}
	})

	t.Run("latched_verified_mode_falls_back_to_base_primary_and_preserves_repeat_guard", func(t *testing.T) {
		primary := &countingGatedBaseBackend{data: want, etag: `"primary-base-v1"`}
		mirror := &customETagVerifiedBackend{
			data: want,
			etag: `"mirror-v1"`,
		}
		fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{
			FallbackOnNotFound: true,
		})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		r, err := NewCachedRangeReaderAt(fb, "seg.log", sha, int64(len(want)), RangeReaderOptions{
			BlockSize:        blockSize,
			ETag:             `"primary-base-v1"`,
			DisableDataCache: true,
			Context:          ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt: %v", err)
		}
		defer func() { _ = r.Close() }()

		// Read 0: healthy verified mirror serves and latches verified mode.
		if _, err := r.ReadAt(make([]byte, 32), 0); err != nil {
			t.Fatalf("ReadAt block 0 via healthy mirror: %v", err)
		}
		if primary.rangeCalls.Load() != 0 {
			t.Fatalf("healthy mirror should be preferred over base primary: primaryCalls=%d", primary.rangeCalls.Load())
		}

		// Mirror goes down: Read 1 falls back to base-only primary's full-digest path (with replica-local ETag check).
		mirror.rangeErr = errors.New("mirror outage")
		got1 := make([]byte, 32)
		if _, err := r.ReadAt(got1, blockSize); err != nil {
			t.Fatalf("ReadAt block 1 after mirror outage: %v", err)
		}
		if !bytes.Equal(got1, want[blockSize:blockSize+32]) {
			t.Fatalf("block 1 mismatch")
		}
		if primary.rangeCalls.Load() != 1 {
			t.Fatalf("expected 1 base-primary digest pass, got %d", primary.rangeCalls.Load())
		}

		// Read 2 with DisableDataCache=true and AllowRepeatedFullObjectVerify=false must still
		// obey the repeat guard on the base-only primary (zero 2nd full download!).
		if _, err := r.ReadAt(make([]byte, 32), 0); !errors.Is(err, errors.ErrUnsupported) {
			t.Fatalf("ReadAt block 0 repeat-guard err=%v, want ErrUnsupported", err)
		}
		if primary.rangeCalls.Load() != 1 {
			t.Fatalf("repeat guard bypassed on base primary fallback: calls=%d, want 1", primary.rangeCalls.Load())
		}
	})

	t.Run("replica_local_etag_mismatch_and_primary_only_preserved", func(t *testing.T) {
		primary := &countingGatedBaseBackend{data: want, etag: `"different-primary-etag"`}
		mirror := &customETagVerifiedBackend{
			data:     want,
			etag:     `"mirror-v1"`,
			rangeErr: errors.New("mirror outage"),
		}
		fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{
			FallbackOnNotFound: true,
		})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		r, err := NewCachedRangeReaderAt(fb, "seg.log", sha, int64(len(want)), RangeReaderOptions{
			BlockSize: blockSize,
			ETag:      `"expected-primary-etag"`,
			Context:   ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt: %v", err)
		}
		defer func() { _ = r.Close() }()

		// Base-only primary's replica-local ETag check rejects mismatch with ErrRemoteSnapshotStale!
		if _, err := r.ReadAt(make([]byte, 32), 0); !errors.Is(err, ErrRemoteSnapshotStale) {
			t.Fatalf("mismatched primary ETag err=%v, want ErrRemoteSnapshotStale", err)
		}

		// primaryOnlyReads stays strictly on primary (never touches mirror):
		// mismatched ETag returns ErrRemoteSnapshotStale, matching ETag succeeds on primary,
		// and standalone GetRangeVerified returns ErrUnsupported.
		prevMirrorCalls := mirror.verifiedCalls.Load()
		rPO, err := NewCachedRangeReaderAt(fb, "seg.log", sha, int64(len(want)), RangeReaderOptions{
			BlockSize: blockSize,
			ETag:      `"expected-primary-etag"`,
			Context:   withPrimaryOnlyReads(ctx),
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt primaryOnly: %v", err)
		}
		defer func() { _ = rPO.Close() }()
		if _, err := rPO.ReadAt(make([]byte, 32), 0); !errors.Is(err, ErrRemoteSnapshotStale) {
			t.Fatalf("primaryOnly mismatched ETag ReadAt err=%v, want ErrRemoteSnapshotStale", err)
		}
		if _, err := fb.GetRangeVerified(withPrimaryOnlyReads(ctx), "seg.log", 0, 32, int64(len(want)), `"expected-primary-etag"`); !errors.Is(err, errors.ErrUnsupported) {
			t.Fatalf("primaryOnly GetRangeVerified err=%v, want ErrUnsupported", err)
		}
		if mirror.verifiedCalls.Load() != prevMirrorCalls {
			t.Fatalf("primaryOnly touched mirror: before=%d after=%d", prevMirrorCalls, mirror.verifiedCalls.Load())
		}
	})
}

func TestMirrorSnapshot_FailoverDestinationUsesPrimaryOnlyProvenance(t *testing.T) {
	ctx := context.Background()
	srcDir := t.TempDir()
	dbInst, err := treedb.Open(treedb.Options{Dir: srcDir})
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	batch := dbInst.NewBatch()
	for i := 0; i < 32; i++ {
		val := make([]byte, 1024)
		for off := 0; off < len(val); off += 32 {
			sum := sha256.Sum256([]byte(fmt.Sprintf("mirror-prov-%d-%d", i, off)))
			copy(val[off:], sum[:])
		}
		if err := batch.Set([]byte(fmt.Sprintf("mp-%03d", i)), val); err != nil {
			_ = batch.Close()
			_ = dbInst.Close()
			t.Fatalf("batch.Set: %v", err)
		}
	}
	if err := batch.WriteSync(); err != nil {
		_ = batch.Close()
		_ = dbInst.Close()
		t.Fatalf("batch.WriteSync: %v", err)
	}
	_ = batch.Close()

	src := newPrefixedETagFaultBackend("src")
	const prefix = "mirror-prov"
	srcManifest, err := PublishSnapshot(ctx, dbInst, srcDir, src, prefix, PublishOptions{
		SnapshotID: "snap-mirror-prov",
		BlockSize:  4 << 10,
	})
	if err != nil {
		_ = dbInst.Close()
		t.Fatalf("PublishSnapshot: %v", err)
	}
	_ = dbInst.Close()

	// Seed dst.fallback with the objects (under "fallback-" ETags) while dst.primary
	// is EMPTY, with FallbackOnNotFound: true. MirrorSnapshot MUST check dst.primary
	// only (withPrimaryOnlyReads), copy objects into dst.primary, and record
	// "primary-" ETags in the destination manifest!
	dstPrimary := newPrefixedETagFaultBackend("primary")
	dstFallback := newPrefixedETagFaultBackend("fallback")
	if _, _, err := MirrorSnapshot(ctx, src, dstFallback, prefix, MirrorOptions{}); err != nil {
		t.Fatalf("seed dstFallback: %v", err)
	}
	dstFB, err := NewFailoverBackend(dstPrimary, dstFallback, FailoverOptions{
		FallbackOnNotFound: true,
	})
	if err != nil {
		t.Fatalf("NewFailoverBackend: %v", err)
	}

	mirroredManifest, stats, err := MirrorSnapshot(ctx, src, dstFB, prefix, MirrorOptions{
		VerifyDestination: true,
	})
	if err != nil {
		t.Fatalf("MirrorSnapshot into failover dst: %v", err)
	}
	if stats.ObjectsCopied == 0 {
		t.Fatalf("expected objects to be copied to empty dst.primary (not skipped via dst.fallback): stats=%+v", stats)
	}
	if len(mirroredManifest.RemoteSegments) != len(srcManifest.RemoteSegments) || len(mirroredManifest.RemoteSegments) == 0 {
		t.Fatalf("unexpected RemoteSegments: %+v", mirroredManifest.RemoteSegments)
	}
	for _, seg := range mirroredManifest.RemoteSegments {
		if !strings.Contains(seg.ETag, "primary-") {
			t.Fatalf("segment %q ETag=%q does not have dst.primary provenance", seg.Path, seg.ETag)
		}
	}

	// Opening the mirrored snapshot against dstFB reads cleanly from dst.primary!
	h, err := OpenRemoteBackend(ctx, t.TempDir(), dstFB, prefix, OpenOptions{BlockSize: 4 << 10})
	if err != nil {
		t.Fatalf("OpenRemoteBackend after MirrorSnapshot: %v", err)
	}
	defer func() { _ = h.Close() }()
	for _, rd := range h.Readers {
		if _, err := rd.ReadAt(make([]byte, min(int64(32), rd.Size())), 0); err != nil {
			t.Fatalf("ReadAt %q: %v", rd.Key(), err)
		}
	}
}

func TestFailoverBackend_Review6554455269EdgeCases(t *testing.T) {
	ctx := context.Background()
	const blockSize = 64 << 10
	want := make([]byte, 2*blockSize)
	for i := range want {
		want[i] = byte((i*29 + 5) & 0xff)
	}
	sha := sha256HexBytes(want)

	// 1. PRRT_kwDOWSOVKs7KSis-: pinned HTTP primary omits ETag (rangehttp.ErrMissingETag) ->
	//    routes to verified mirror without tripping primary's circuit or reusing primary's pin.
	t.Run("missing_etag_on_pinned_primary_routes_to_mirror", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			// Return HTTP 206 with valid Content-Range but omit ETag header.
			if rng := r.Header.Get("Range"); strings.HasPrefix(rng, "bytes=") {
				var start, end int64
				if _, err := fmt.Sscanf(rng, "bytes=%d-%d", &start, &end); err == nil && start >= 0 && end >= start && start < int64(len(want)) {
					if end >= int64(len(want)) {
						end = int64(len(want)) - 1
					}
					slice := want[start : end+1]
					w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(want)))
					w.Header().Set("Content-Length", fmt.Sprintf("%d", len(slice)))
					w.WriteHeader(http.StatusPartialContent)
					_, _ = w.Write(slice)
					return
				}
			}
			w.WriteHeader(http.StatusBadRequest)
		}))
		defer srv.Close()

		primary := NewHTTPBackend(srv.URL, srv.Client(), nil)
		mirror := &customETagVerifiedBackend{data: want, etag: `"mirror-strong-v1"`}
		fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{
			FallbackOnNotFound: false,
			FailureThreshold:   1,
		})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		r, err := NewCachedRangeReaderAt(fb, "seg.log", sha, int64(len(want)), RangeReaderOptions{
			BlockSize: blockSize,
			ETag:      `"primary-pinned-v1"`,
			Context:   ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt: %v", err)
		}
		defer func() { _ = r.Close() }()

		got := make([]byte, 32)
		if _, err := r.ReadAt(got, 0); err != nil {
			t.Fatalf("ReadAt with missing-ETag primary: %v", err)
		}
		if !bytes.Equal(got, want[:32]) {
			t.Fatalf("payload mismatch")
		}
		if st := fb.Stats(); st.CircuitOpen || st.PrimaryErrors != 0 || st.FallbackReads == 0 {
			t.Fatalf("unexpected failover stats: %+v", st)
		}
		resp, err := fb.GetRangeVerified(ctx, "seg.log", 0, 32, int64(len(want)), `"primary-pinned-v1"`)
		if err != nil || !bytes.Equal(resp.Data, want[:32]) {
			t.Fatalf("GetRangeVerified missing-ETag primary: data=%d err=%v", len(resp.Data), err)
		}
	})

	// 2. PRRT_kwDOWSOVKs7KSitI: explicit errPrimaryDeferredToMirror routes to mirror even
	//    with FallbackOnNotFound: false on a fresh unlatched pinned reader!
	t.Run("deferred_primary_routes_to_mirror_when_fallback_on_not_found_false", func(t *testing.T) {
		// Primary advertises RoutedVerifiedRangeBackend (so hasVerifier=true and allowRaw=false
		// on a pinned reader) but declines with ErrUnsupported -> returns errPrimaryDeferredToMirror!
		primary := &routedVerifiedThenUnsupportedBackend{data: want, failOffset: 0}
		mirror := &customETagVerifiedBackend{data: want, etag: `"mirror-strong-v1"`}
		fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{
			FallbackOnNotFound: false,
		})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		r, err := NewCachedRangeReaderAt(fb, "seg.log", sha, int64(len(want)), RangeReaderOptions{
			BlockSize: blockSize,
			ETag:      `"pinned-v1"`,
			Context:   ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt: %v", err)
		}
		defer func() { _ = r.Close() }()

		got := make([]byte, 32)
		if _, err := r.ReadAt(got, 0); err != nil {
			t.Fatalf("ReadAt deferred primary FallbackOnNotFound=false: %v", err)
		}
		if !bytes.Equal(got, want[:32]) {
			t.Fatalf("payload mismatch")
		}
		if mirror.verifiedCalls.Load() == 0 {
			t.Fatalf("expected mirror to serve deferred primary read")
		}
	})

	// 3. PRRT_kwDOWSOVKs7KSitO: base-only primary defers to HTTP mirror that ignores Range
	//    (HTTP 200 -> ErrRangeIgnored) -> retries deferred primary's full SHA-256 digest path!
	t.Run("deferred_primary_retries_when_mirror_returns_range_ignored", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("ETag", `"mirror-200"`)
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(want)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(want)
		}))
		defer srv.Close()

		primary := &countingGatedBaseBackend{data: want, etag: `"primary-base-v1"`}
		mirror := NewHTTPBackend(srv.URL, srv.Client(), nil)
		fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{
			FallbackOnNotFound: true,
		})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		r, err := NewCachedRangeReaderAt(fb, "seg.log", sha, int64(len(want)), RangeReaderOptions{
			BlockSize: blockSize,
			ETag:      `"primary-base-v1"`,
			Context:   ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt: %v", err)
		}
		defer func() { _ = r.Close() }()

		got := make([]byte, 32)
		if _, err := r.ReadAt(got, 0); err != nil {
			t.Fatalf("ReadAt with Range-ignoring mirror: %v", err)
		}
		if !bytes.Equal(got, want[:32]) {
			t.Fatalf("payload mismatch")
		}
		if primary.rangeCalls.Load() != 1 {
			t.Fatalf("expected deferred primary digest retry (calls=%d, want 1)", primary.rangeCalls.Load())
		}
	})

	// 4. PRRT_kwDOWSOVKs7KSitT: canceling caller ctx during deferred primary digest retry
	//    returns context.Canceled instead of masking it with the earlier mirror error!
	t.Run("caller_cancel_during_deferred_primary_retry_returns_canceled", func(t *testing.T) {
		primary := &countingGatedBaseBackend{
			data:          want,
			etag:          `"primary-base-v1"`,
			firstRangeHit: make(chan struct{}),
			releaseRange:  make(chan struct{}),
		}
		mirror := &customETagVerifiedBackend{
			data:     want,
			etag:     `"mirror-v1"`,
			rangeErr: errors.New("mirror outage"),
		}
		fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{
			FallbackOnNotFound: true,
		})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		readCtx, cancel := context.WithCancel(ctx)
		r, err := NewCachedRangeReaderAt(fb, "seg.log", sha, int64(len(want)), RangeReaderOptions{
			BlockSize: blockSize,
			ETag:      `"primary-base-v1"`,
			Context:   readCtx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt: %v", err)
		}
		defer func() { _ = r.Close() }()

		errCh := make(chan error, 1)
		go func() {
			_, rerr := r.ReadAt(make([]byte, 32), 0)
			errCh <- rerr
		}()

		<-primary.firstRangeHit
		defer close(primary.releaseRange)
		cancel()

		select {
		case err := <-errCh:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("canceled deferred primary retry err=%v, want context.Canceled", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for canceled deferred primary retry")
		}
	})

	// 5. PRRT_kwDOWSOVKs7KSxCa: HTTP 206 with non-identity Content-Encoding (ErrContentEncoding)
	//    routes to healthy mirror when primary returns encoded 206, retries deferred base-only
	//    primary when mirror returns encoded 206, and keeps primaryOnlyReads terminal!
	t.Run("content_encoding_primary_routes_to_mirror_and_primary_only_terminal", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if rng := r.Header.Get("Range"); strings.HasPrefix(rng, "bytes=") {
				var start, end int64
				if _, err := fmt.Sscanf(rng, "bytes=%d-%d", &start, &end); err == nil && start >= 0 && end >= start && start < int64(len(want)) {
					if end >= int64(len(want)) {
						end = int64(len(want)) - 1
					}
					slice := want[start : end+1]
					w.Header().Set("ETag", `"primary-encoded-v1"`)
					w.Header().Set("Content-Encoding", "gzip")
					w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(want)))
					w.Header().Set("Content-Length", fmt.Sprintf("%d", len(slice)))
					w.WriteHeader(http.StatusPartialContent)
					_, _ = w.Write(slice)
					return
				}
			}
			w.WriteHeader(http.StatusBadRequest)
		}))
		defer srv.Close()

		primary := NewHTTPBackend(srv.URL, srv.Client(), nil)
		mirror := &customETagVerifiedBackend{data: want, etag: `"mirror-strong-v1"`}
		fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{
			FallbackOnNotFound: false,
			FailureThreshold:   1,
		})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		r, err := NewCachedRangeReaderAt(fb, "seg.log", sha, int64(len(want)), RangeReaderOptions{
			BlockSize: blockSize,
			ETag:      `"primary-encoded-v1"`,
			Context:   ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt: %v", err)
		}
		defer func() { _ = r.Close() }()

		got := make([]byte, 32)
		if _, err := r.ReadAt(got, 0); err != nil {
			t.Fatalf("ReadAt with Content-Encoding primary: %v", err)
		}
		if !bytes.Equal(got, want[:32]) {
			t.Fatalf("payload mismatch")
		}
		if st := fb.Stats(); st.CircuitOpen || st.PrimaryErrors != 0 || st.FallbackReads == 0 {
			t.Fatalf("unexpected failover stats: %+v", st)
		}
		// Standalone GetRangeVerified also routes to healthy mirror on ErrContentEncoding.
		resp, err := fb.GetRangeVerified(ctx, "seg.log", 0, 32, int64(len(want)), `"primary-encoded-v1"`)
		if err != nil || !bytes.Equal(resp.Data, want[:32]) {
			t.Fatalf("GetRangeVerified Content-Encoding primary: data=%d err=%v", len(resp.Data), err)
		}
		// primaryOnlyReads stays terminal with ErrContentEncoding without touching mirror.
		prevMirror := mirror.verifiedCalls.Load()
		if _, err := fb.GetRangeVerified(withPrimaryOnlyReads(ctx), "seg.log", 0, 32, int64(len(want)), `"primary-encoded-v1"`); !errors.Is(err, rangehttp.ErrContentEncoding) {
			t.Fatalf("primaryOnly GetRangeVerified err=%v, want ErrContentEncoding", err)
		}
		if mirror.verifiedCalls.Load() != prevMirror {
			t.Fatalf("primaryOnly touched mirror: before=%d after=%d", prevMirror, mirror.verifiedCalls.Load())
		}
	})

	t.Run("deferred_primary_retries_when_mirror_returns_content_encoding", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if rng := r.Header.Get("Range"); strings.HasPrefix(rng, "bytes=") {
				var start, end int64
				if _, err := fmt.Sscanf(rng, "bytes=%d-%d", &start, &end); err == nil && start >= 0 && end >= start && start < int64(len(want)) {
					if end >= int64(len(want)) {
						end = int64(len(want)) - 1
					}
					slice := want[start : end+1]
					w.Header().Set("ETag", `"mirror-encoded-v1"`)
					w.Header().Set("Content-Encoding", "gzip")
					w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(want)))
					w.Header().Set("Content-Length", fmt.Sprintf("%d", len(slice)))
					w.WriteHeader(http.StatusPartialContent)
					_, _ = w.Write(slice)
					return
				}
			}
			w.WriteHeader(http.StatusBadRequest)
		}))
		defer srv.Close()

		primary := &countingGatedBaseBackend{data: want, etag: `"primary-base-v1"`}
		mirror := NewHTTPBackend(srv.URL, srv.Client(), nil)
		fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{
			FallbackOnNotFound: true,
		})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		r, err := NewCachedRangeReaderAt(fb, "seg.log", sha, int64(len(want)), RangeReaderOptions{
			BlockSize: blockSize,
			ETag:      `"primary-base-v1"`,
			Context:   ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt: %v", err)
		}
		defer func() { _ = r.Close() }()

		got := make([]byte, 32)
		if _, err := r.ReadAt(got, 0); err != nil {
			t.Fatalf("ReadAt with Content-Encoding mirror: %v", err)
		}
		if !bytes.Equal(got, want[:32]) {
			t.Fatalf("payload mismatch")
		}
		if primary.rangeCalls.Load() != 1 {
			t.Fatalf("expected deferred primary digest retry (calls=%d, want 1)", primary.rangeCalls.Load())
		}
	})

	// 6. PRRT_kwDOWSOVKs7KTB7J: valid base-only primary defers to verified mirror;
	//    mirror holds stale/different same-size bytes -> primary recovers cleanly
	//    via its full SHA-256 digest verification path.
	t.Run("deferred_primary_retries_when_mirror_returns_stale_bytes", func(t *testing.T) {
		staleBytes := append([]byte(nil), want...)
		staleBytes[0] ^= 0xff
		primary := &countingGatedBaseBackend{data: want, etag: `"primary-base-v1"`}
		mirror := &customETagVerifiedBackend{data: staleBytes, etag: `"mirror-stale-v1"`}
		fb, err := NewFailoverBackend(primary, mirror, FailoverOptions{
			FallbackOnNotFound: true,
		})
		if err != nil {
			t.Fatalf("NewFailoverBackend: %v", err)
		}
		r, err := NewCachedRangeReaderAt(fb, "seg.log", sha, int64(len(want)), RangeReaderOptions{
			BlockSize: blockSize,
			ETag:      `"primary-base-v1"`,
			Context:   ctx,
		})
		if err != nil {
			t.Fatalf("NewCachedRangeReaderAt: %v", err)
		}
		defer func() { _ = r.Close() }()

		got := make([]byte, 32)
		if _, err := r.ReadAt(got, 0); err != nil {
			t.Fatalf("ReadAt with stale mirror and valid deferred primary: %v", err)
		}
		if !bytes.Equal(got, want[:32]) {
			t.Fatalf("payload mismatch")
		}
		if mirror.verifiedCalls.Load() == 0 {
			t.Fatalf("expected verified mirror to be attempted first")
		}
		if primary.rangeCalls.Load() != 1 {
			t.Fatalf("expected deferred primary digest retry (calls=%d, want 1)", primary.rangeCalls.Load())
		}
	})
}

type countingBufferedOnlyBackend struct {
	inner    *MemoryBackend
	putCalls atomic.Int64
}

func (b *countingBufferedOnlyBackend) Put(ctx context.Context, key string, data []byte, ct string) error {
	b.putCalls.Add(1)
	return b.inner.Put(ctx, key, data, ct)
}
func (b *countingBufferedOnlyBackend) Get(ctx context.Context, key string) ([]byte, error) {
	return b.inner.Get(ctx, key)
}
func (b *countingBufferedOnlyBackend) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	return b.inner.GetRange(ctx, key, off, n)
}
func (b *countingBufferedOnlyBackend) Stat(ctx context.Context, key string) (ObjectMeta, error) {
	return b.inner.Stat(ctx, key)
}

type opaqueEmbeddedFSNoRoutedBackend struct {
	*FSBackend
	prefix   string
	putCalls atomic.Int64
}

func (w *opaqueEmbeddedFSNoRoutedBackend) Put(ctx context.Context, key string, data []byte, ct string) error {
	w.putCalls.Add(1)
	return w.FSBackend.Put(ctx, w.prefix+key, data, ct)
}
func (w *opaqueEmbeddedFSNoRoutedBackend) Get(ctx context.Context, key string) ([]byte, error) {
	return w.FSBackend.Get(ctx, w.prefix+key)
}
func (w *opaqueEmbeddedFSNoRoutedBackend) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	return w.FSBackend.GetRange(ctx, w.prefix+key, off, n)
}
func (w *opaqueEmbeddedFSNoRoutedBackend) Stat(ctx context.Context, key string) (ObjectMeta, error) {
	return w.FSBackend.Stat(ctx, w.prefix+key)
}

func TestStageIncrementalSnapshot_InventoryRejectsUnsupportedBackendBeforeUploads(t *testing.T) {
	ctx := context.Background()
	idxData := []byte("idx-inv-upfront")
	segData := []byte("seg-inv-upfront-payload")
	localDir := t.TempDir()
	vlogDir := filepath.Join(localDir, "value_vlog")
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(localDir, "index.db"), idxData, 0o644); err != nil {
		t.Fatalf("WriteFile index.db: %v", err)
	}
	if err := os.WriteFile(filepath.Join(vlogDir, "value-l255-000001.log"), segData, 0o644); err != nil {
		t.Fatalf("WriteFile seg: %v", err)
	}
	inv := &SnapshotInventory{
		SchemaVersion: SnapshotManifestSchemaVersion,
		Files: []SnapshotFile{
			{Path: "index.db", Bytes: int64(len(idxData)), SHA256: sha256HexBytes(idxData)},
			{Path: "value_vlog/value-l255-000001.log", Bytes: int64(len(segData)), SHA256: sha256HexBytes(segData)},
		},
	}

	t.Run("buffered_only_backend_uploads_zero_objects", func(t *testing.T) {
		b := &countingBufferedOnlyBackend{inner: NewMemoryBackend()}
		if _, err := StageIncrementalSnapshot(ctx, nil, localDir, b, "pfx", nil, PublishOptions{
			SnapshotID:  "snap-inv-upfront-buf",
			Inventory:   inv,
			Concurrency: 1,
		}); !errors.Is(err, errors.ErrUnsupported) {
			t.Fatalf("StageIncrementalSnapshot err=%v, want ErrUnsupported", err)
		}
		if b.putCalls.Load() != 0 {
			t.Fatalf("expected 0 Put calls before rejection, got %d", b.putCalls.Load())
		}
	})

	t.Run("opaque_key_routing_wrapper_over_fs_is_not_unwrapped", func(t *testing.T) {
		fsb, err := NewFSBackend(t.TempDir())
		if err != nil {
			t.Fatalf("NewFSBackend: %v", err)
		}
		w := &opaqueEmbeddedFSNoRoutedBackend{FSBackend: fsb, prefix: "ns/"}
		if _, err := StageIncrementalSnapshot(ctx, nil, localDir, w, "pfx", nil, PublishOptions{
			SnapshotID:  "snap-inv-upfront-opaque",
			Inventory:   inv,
			Concurrency: 1,
		}); !errors.Is(err, errors.ErrUnsupported) {
			t.Fatalf("StageIncrementalSnapshot opaque wrapper err=%v, want ErrUnsupported", err)
		}
		if w.putCalls.Load() != 0 {
			t.Fatalf("expected 0 Put calls before rejection, got %d", w.putCalls.Load())
		}
	})
}

type etagLessBufferedVRBackend struct {
	mu       sync.Mutex
	objs     map[string][]byte
	putCalls atomic.Int64
}

func (b *etagLessBufferedVRBackend) Put(_ context.Context, key string, data []byte, _ string) error {
	b.putCalls.Add(1)
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.objs == nil {
		b.objs = make(map[string][]byte)
	}
	b.objs[key] = append([]byte(nil), data...)
	return nil
}

func (b *etagLessBufferedVRBackend) Get(_ context.Context, key string) ([]byte, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	data, ok := b.objs[key]
	if !ok {
		return nil, ErrNotFound
	}
	return append([]byte(nil), data...), nil
}

func (b *etagLessBufferedVRBackend) OpenGetWithETagRouted(_ context.Context, key string) (io.ReadCloser, string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	data, ok := b.objs[key]
	if !ok {
		return nil, "", ErrNotFound
	}
	return io.NopCloser(bytes.NewReader(append([]byte(nil), data...))), "", nil
}

func (b *etagLessBufferedVRBackend) GetRange(_ context.Context, key string, offset, length int64) ([]byte, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	data, ok := b.objs[key]
	if !ok {
		return nil, ErrNotFound
	}
	if offset < 0 || length < 0 || offset+length > int64(len(data)) {
		return nil, ErrRemoteSnapshotStale
	}
	return append([]byte(nil), data[offset:offset+length]...), nil
}

func (b *etagLessBufferedVRBackend) Stat(_ context.Context, key string) (ObjectMeta, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	data, ok := b.objs[key]
	if !ok {
		return ObjectMeta{}, ErrNotFound
	}
	return ObjectMeta{Size: int64(len(data)), ETag: ""}, nil
}

func (b *etagLessBufferedVRBackend) GetRangeVerified(_ context.Context, key string, offset, length, expectedSize int64, expectedETag string) (RangeResponse, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	data, ok := b.objs[key]
	if !ok {
		return RangeResponse{}, ErrNotFound
	}
	if expectedSize >= 0 && int64(len(data)) != expectedSize {
		return RangeResponse{}, ErrRemoteSnapshotStale
	}
	if expectedETag != "" {
		return RangeResponse{}, rangehttp.ErrMissingETag
	}
	if offset < 0 || length < 0 || offset+length > int64(len(data)) {
		return RangeResponse{}, ErrRemoteSnapshotStale
	}
	return RangeResponse{
		Data:      append([]byte(nil), data[offset:offset+length]...),
		TotalSize: int64(len(data)),
		ETag:      "",
	}, nil
}

func TestStageIncrementalSnapshot_NonInventoryETagLessDedupAfterSHA256(t *testing.T) {
	ctx := context.Background()
	idxData := []byte("idx-etagless-dedup")
	segData := bytes.Repeat([]byte("etagless-segment-payload-"), 128)
	segSHA := sha256HexBytes(segData)
	segKey := fmt.Sprintf("pfx/objects/%s/%s/value-l255-000001.log", segSHA[:2], segSHA)

	localDir := t.TempDir()
	vlogDir := filepath.Join(localDir, "value_vlog")
	if err := os.MkdirAll(vlogDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(localDir, "index.db"), idxData, 0o644); err != nil {
		t.Fatalf("WriteFile index.db: %v", err)
	}
	if err := os.WriteFile(filepath.Join(vlogDir, "value-l255-000001.log"), segData, 0o644); err != nil {
		t.Fatalf("WriteFile seg: %v", err)
	}
	inv := &SnapshotInventory{
		SchemaVersion: SnapshotManifestSchemaVersion,
		Files: []SnapshotFile{
			{Path: "index.db", Bytes: int64(len(idxData)), SHA256: sha256HexBytes(idxData)},
			{Path: "value_vlog/value-l255-000001.log", Bytes: int64(len(segData)), SHA256: segSHA},
		},
	}

	t.Run("streaming_http_non_inventory_dedup_succeeds_without_etag", func(t *testing.T) {
		var mu sync.Mutex
		objs := map[string][]byte{segKey: append([]byte(nil), segData...)}
		var segPuts atomic.Int64
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			key := strings.TrimPrefix(r.URL.Path, "/")
			switch r.Method {
			case http.MethodPut:
				body, _ := io.ReadAll(r.Body)
				mu.Lock()
				objs[key] = body
				mu.Unlock()
				if key == segKey {
					segPuts.Add(1)
				}
				w.WriteHeader(http.StatusOK)
			case http.MethodHead:
				mu.Lock()
				data, ok := objs[key]
				mu.Unlock()
				if !ok {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				w.Header().Set("Content-Length", fmt.Sprintf("%d", len(data)))
				w.WriteHeader(http.StatusOK)
			case http.MethodGet:
				mu.Lock()
				data, ok := objs[key]
				mu.Unlock()
				if !ok {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				if rng := r.Header.Get("Range"); strings.HasPrefix(rng, "bytes=") {
					var start, end int64
					if _, err := fmt.Sscanf(rng, "bytes=%d-%d", &start, &end); err == nil && start >= 0 && end >= start && start < int64(len(data)) {
						if end >= int64(len(data)) {
							end = int64(len(data)) - 1
						}
						slice := data[start : end+1]
						w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
						w.Header().Set("Content-Length", fmt.Sprintf("%d", len(slice)))
						w.WriteHeader(http.StatusPartialContent)
						_, _ = w.Write(slice)
						return
					}
				}
				w.Header().Set("Content-Length", fmt.Sprintf("%d", len(data)))
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(data)
			default:
				w.WriteHeader(http.StatusMethodNotAllowed)
			}
		}))
		defer srv.Close()

		hb := NewHTTPBackend(srv.URL, srv.Client(), nil)
		m, err := StageIncrementalSnapshot(ctx, nil, localDir, hb, "pfx", nil, PublishOptions{
			SnapshotID:  "snap-http-etagless-noninv",
			Concurrency: 1,
		})
		if err != nil {
			t.Fatalf("non-inventory StageIncrementalSnapshot on ETag-less HTTPBackend: %v", err)
		}
		if len(m.RemoteSegments) != 1 || m.RemoteSegments[0].ETag != "" {
			t.Fatalf("RemoteSegments=%+v, want 1 segment with empty ETag", m.RemoteSegments)
		}
		if segPuts.Load() != 0 {
			t.Fatalf("expected 0 segment PUTs on dedup hit, got %d", segPuts.Load())
		}

		// Inventory-backed staging still enforces strong ETag on the same ETag-less HTTPBackend.
		if _, err := StageIncrementalSnapshot(ctx, nil, localDir, hb, "pfx", nil, PublishOptions{
			SnapshotID:  "snap-http-etagless-inv",
			Inventory:   inv,
			Concurrency: 1,
		}); !errors.Is(err, ErrPreconditionFailed) {
			t.Fatalf("inventory StageIncrementalSnapshot on ETag-less HTTPBackend err=%v, want ErrPreconditionFailed", err)
		}

		// Same-size corrupt remote bytes are still rejected on non-inventory dedup.
		corrupt := append([]byte(nil), segData...)
		corrupt[0] ^= 0xff
		mu.Lock()
		objs[segKey] = corrupt
		mu.Unlock()
		if _, err := StageIncrementalSnapshot(ctx, nil, localDir, hb, "pfx", nil, PublishOptions{
			SnapshotID:  "snap-http-etagless-corrupt",
			Concurrency: 1,
		}); !errors.Is(err, ErrPreconditionFailed) {
			t.Fatalf("corrupt non-inventory dedup err=%v, want ErrPreconditionFailed", err)
		}
	})

	t.Run("buffered_vr_non_inventory_dedup_succeeds_without_etag", func(t *testing.T) {
		b := &etagLessBufferedVRBackend{
			objs: map[string][]byte{segKey: append([]byte(nil), segData...)},
		}
		m, err := StageIncrementalSnapshot(ctx, nil, localDir, b, "pfx", nil, PublishOptions{
			SnapshotID:  "snap-buf-etagless-noninv",
			Concurrency: 1,
		})
		if err != nil {
			t.Fatalf("non-inventory StageIncrementalSnapshot on ETag-less buffered VR backend: %v", err)
		}
		if len(m.RemoteSegments) != 1 || m.RemoteSegments[0].ETag != "" {
			t.Fatalf("RemoteSegments=%+v, want 1 segment with empty ETag", m.RemoteSegments)
		}
		// Only meta.tar.zst was uploaded (segment was deduplicated).
		if b.putCalls.Load() != 1 {
			t.Fatalf("expected 1 Put (meta only, segment deduped), got %d", b.putCalls.Load())
		}

		// Inventory-backed staging still enforces strong ETag on the same buffered VR backend.
		if _, err := StageIncrementalSnapshot(ctx, nil, localDir, b, "pfx", nil, PublishOptions{
			SnapshotID:  "snap-buf-etagless-inv",
			Inventory:   inv,
			Concurrency: 1,
		}); !errors.Is(err, ErrPreconditionFailed) {
			t.Fatalf("inventory StageIncrementalSnapshot on ETag-less buffered VR backend err=%v, want ErrPreconditionFailed", err)
		}

		// Same-size corrupt remote bytes are still rejected on buffered non-inventory dedup.
		corrupt := append([]byte(nil), segData...)
		corrupt[0] ^= 0xff
		b.mu.Lock()
		b.objs[segKey] = corrupt
		b.mu.Unlock()
		if _, err := StageIncrementalSnapshot(ctx, nil, localDir, b, "pfx", nil, PublishOptions{
			SnapshotID:  "snap-buf-etagless-corrupt",
			Concurrency: 1,
		}); !errors.Is(err, ErrPreconditionFailed) {
			t.Fatalf("corrupt buffered non-inventory dedup err=%v, want ErrPreconditionFailed", err)
		}
	})
}

type tracingRangeFSBackend struct {
	*FSBackend
	mu           sync.Mutex
	rangeCalls   int
	rangeBytes   int64
	callsByKey   map[string]int
	uniqueStacks map[string]int
}

func (b *tracingRangeFSBackend) recordRange(op, key string, off, length int64) {
	var buf [8192]byte
	n := runtime.Stack(buf[:], false)
	stack := string(buf[:n])
	b.mu.Lock()
	b.rangeCalls++
	b.rangeBytes += length
	if b.callsByKey == nil {
		b.callsByKey = make(map[string]int)
	}
	b.callsByKey[key]++
	if b.uniqueStacks == nil {
		b.uniqueStacks = make(map[string]int)
	}
	b.uniqueStacks[op+" "+key+"\n"+stack]++
	b.mu.Unlock()
}

func (b *tracingRangeFSBackend) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	b.recordRange("GetRange", key, offset, length)
	return b.FSBackend.GetRange(ctx, key, offset, length)
}

func (b *tracingRangeFSBackend) GetRangeVerifiedRouted(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (RangeResponse, error) {
	b.recordRange("GetRangeVerifiedRouted", key, offset, length)
	return b.FSBackend.GetRangeVerified(ctx, key, offset, length, expectedSize, expectedETag)
}

func TestOpenHybridSnapshot_ColdOpenAvoidsRemoteSegmentScans(t *testing.T) {
	ctx := context.Background()
	val := bytes.Repeat([]byte("hybrid-cold-open-payload-0123456789-"), 8)

	runCase := func(t *testing.T, liveStage bool) {
		srcDir := t.TempDir()
		opts := treedb.OptionsForEmbedded(treedb.ProfileCommandWALDurable, srcDir)
		opts.ValueLog.PointerThreshold = 64
		d, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("treedb.Open(src): %v", err)
		}
		closedSrc := false
		defer func() {
			if !closedSrc {
				_ = d.Close()
			}
		}()
		for i := 0; i < 600; i++ {
			k := fmt.Sprintf("key/%06d", i)
			if err := d.Set([]byte(k), val); err != nil {
				t.Fatalf("Set(%d): %v", i, err)
			}
			if i%150 == 149 {
				if err := d.Checkpoint(); err != nil {
					t.Fatalf("Checkpoint: %v", err)
				}
			}
		}
		if err := d.Checkpoint(); err != nil {
			t.Fatalf("final Checkpoint: %v", err)
		}

		fsb, err := NewFSBackend(t.TempDir())
		if err != nil {
			t.Fatalf("NewFSBackend: %v", err)
		}
		var manifest *SnapshotManifest
		if liveStage {
			stageDir, cleanup, err := StageSnapshotDir(ctx, srcDir, StageDirOptions{
				LiveDB:      d,
				StagingRoot: t.TempDir(),
			})
			if err != nil {
				t.Fatalf("StageSnapshotDir(live): %v", err)
			}
			defer cleanup()
			manifest, err = PublishIncrementalSnapshot(ctx, nil, stageDir, fsb, "hybrid-cold", nil, PublishOptions{
				SnapshotID: "snap-hybrid-cold-live-1",
			})
			if err != nil {
				t.Fatalf("PublishIncrementalSnapshot(live): %v", err)
			}
		} else {
			if err := d.Close(); err != nil {
				t.Fatalf("Close(src): %v", err)
			}
			closedSrc = true
			manifest, err = PublishIncrementalSnapshot(ctx, nil, srcDir, fsb, "hybrid-cold", nil, PublishOptions{
				SnapshotID: "snap-hybrid-cold-closed-1",
			})
			if err != nil {
				t.Fatalf("PublishIncrementalSnapshot(closed): %v", err)
			}
		}
		t.Logf("published snapshot (live=%v): segments=%d metaBytes=%d", liveStage, len(manifest.RemoteSegments), manifest.MetaBytes)
		if len(manifest.RemoteSegments) < 2 {
			t.Fatalf("expected multi-segment snapshot, got %d segments", len(manifest.RemoteSegments))
		}

		traced := &tracingRangeFSBackend{FSBackend: fsb}

		// Control: OpenRemoteSnapshot (ReadOnly=true) does 0 range calls.
		roDir := t.TempDir()
		roHandle, err := OpenRemoteSnapshot(ctx, roDir, traced, "hybrid-cold", OpenOptions{})
		if err != nil {
			t.Fatalf("OpenRemoteSnapshot: %v", err)
		}
		_ = roHandle.Close()
		traced.mu.Lock()
		roCalls := traced.rangeCalls
		traced.rangeCalls = 0
		traced.rangeBytes = 0
		traced.uniqueStacks = nil
		traced.mu.Unlock()
		if roCalls != 0 {
			t.Fatalf("OpenRemoteSnapshot issued %d range calls, want 0", roCalls)
		}

		// Cold OpenHybridSnapshot must issue 0 remote segment range calls.
		hybridDir := t.TempDir()
		h, err := OpenHybridSnapshot(ctx, hybridDir, traced, "hybrid-cold", OpenOptions{})
		if err != nil {
			t.Fatalf("OpenHybridSnapshot(cold): %v", err)
		}

		traced.mu.Lock()
		coldCalls := traced.rangeCalls
		coldBytes := traced.rangeBytes
		stacks := traced.uniqueStacks
		traced.mu.Unlock()

		t.Logf("OpenHybridSnapshot(cold, live=%v) rangeCalls=%d rangeBytes=%d", liveStage, coldCalls, coldBytes)
		if coldCalls > 0 {
			_ = h.Close()
			printed := 0
			for st, cnt := range stacks {
				if printed < 5 {
					t.Logf("=== STACK (count=%d) ===\n%s", cnt, st)
					printed++
				}
			}
			t.Fatalf("cold OpenHybridSnapshot issued %d remote range calls (%d bytes), want 0", coldCalls, coldBytes)
		}

		// Verify cold read of a published key works.
		got, err := h.DB.Get([]byte("key/000042"))
		if err != nil || !bytes.Equal(got, val) {
			_ = h.Close()
			t.Fatalf("cold Get(key/000042): err=%v match=%v", err, bytes.Equal(got, val))
		}

		// Perform hot local writes: insert, overwrite cold key, delete cold key, Checkpoint.
		hotVal := bytes.Repeat([]byte("hot-local-write-payload-"), 8)
		overwrittenVal := bytes.Repeat([]byte("overwritten-cold-payload-"), 8)
		if err := h.DB.Set([]byte("hot/000001"), hotVal); err != nil {
			_ = h.Close()
			t.Fatalf("Set(hot/000001): %v", err)
		}
		if err := h.DB.Set([]byte("key/000010"), overwrittenVal); err != nil {
			_ = h.Close()
			t.Fatalf("Set(key/000010): %v", err)
		}
		if err := h.DB.Delete([]byte("key/000020")); err != nil {
			_ = h.Close()
			t.Fatalf("Delete(key/000020): %v", err)
		}
		if err := h.DB.Checkpoint(); err != nil {
			_ = h.Close()
			t.Fatalf("Checkpoint: %v", err)
		}
		if err := h.Close(); err != nil {
			t.Fatalf("Close(hybrid #1): %v", err)
		}

		// Reopen the same hybridDir; reopen must also issue 0 remote range calls.
		traced.mu.Lock()
		traced.rangeCalls = 0
		traced.rangeBytes = 0
		traced.uniqueStacks = nil
		traced.mu.Unlock()

		h2, err := OpenHybridSnapshot(ctx, hybridDir, traced, "hybrid-cold", OpenOptions{})
		if err != nil {
			t.Fatalf("OpenHybridSnapshot(reopen): %v", err)
		}
		defer func() { _ = h2.Close() }()

		traced.mu.Lock()
		reopenCalls, reopenBytes := traced.rangeCalls, traced.rangeBytes
		traced.mu.Unlock()
		if reopenCalls != 0 {
			t.Fatalf("reopen OpenHybridSnapshot issued %d remote range calls (%d bytes), want 0", reopenCalls, reopenBytes)
		}

		// Verify hot insert, overwritten cold key, deleted cold key, and unmodified cold key.
		if got, err := h2.DB.Get([]byte("hot/000001")); err != nil || !bytes.Equal(got, hotVal) {
			t.Fatalf("reopen Get(hot/000001): err=%v match=%v", err, bytes.Equal(got, hotVal))
		}
		if got, err := h2.DB.Get([]byte("key/000010")); err != nil || !bytes.Equal(got, overwrittenVal) {
			t.Fatalf("reopen Get(key/000010): err=%v match=%v", err, bytes.Equal(got, overwrittenVal))
		}
		if got, err := h2.DB.Get([]byte("key/000020")); err != nil || got != nil {
			t.Fatalf("reopen Get(key/000020): err=%v got=%q, want nil", err, got)
		}
		if got, err := h2.DB.Get([]byte("key/000599")); err != nil || !bytes.Equal(got, val) {
			t.Fatalf("reopen Get(key/000599): err=%v match=%v", err, bytes.Equal(got, val))
		}

		// Run ValueLogGC on hybrid DB and verify data + subsequent reopen remain clean.
		if _, err := h2.DB.ValueLogGC(ctx, treedb.ValueLogGCOptions{}); err != nil {
			t.Fatalf("ValueLogGC(hybrid): %v", err)
		}
		if err := h2.Close(); err != nil {
			t.Fatalf("Close(hybrid #2): %v", err)
		}

		traced.mu.Lock()
		traced.rangeCalls = 0
		traced.rangeBytes = 0
		traced.uniqueStacks = nil
		traced.mu.Unlock()

		h3, err := OpenHybridSnapshot(ctx, hybridDir, traced, "hybrid-cold", OpenOptions{})
		if err != nil {
			t.Fatalf("OpenHybridSnapshot(post-GC reopen): %v", err)
		}
		defer func() { _ = h3.Close() }()

		traced.mu.Lock()
		postGCCalls := traced.rangeCalls
		traced.mu.Unlock()
		if postGCCalls != 0 {
			t.Fatalf("post-GC reopen OpenHybridSnapshot issued %d remote range calls, want 0", postGCCalls)
		}
		if got, err := h3.DB.Get([]byte("key/000042")); err != nil || !bytes.Equal(got, val) {
			t.Fatalf("post-GC Get(key/000042): err=%v match=%v", err, bytes.Equal(got, val))
		}
		if got, err := h3.DB.Get([]byte("hot/000001")); err != nil || !bytes.Equal(got, hotVal) {
			t.Fatalf("post-GC Get(hot/000001): err=%v match=%v", err, bytes.Equal(got, hotVal))
		}
	}

	t.Run("ClosedSnapshot", func(t *testing.T) { runCase(t, false) })
	t.Run("LiveStagedSnapshot", func(t *testing.T) { runCase(t, true) })
}

func TestOpenHybridSnapshot_LocalWriteCloseSkipsUntouchedRemoteOuterLeaves(t *testing.T) {
	ctx := context.Background()
	srcDir := t.TempDir()
	coldVal := bytes.Repeat([]byte("cold-outer-leaf-value-payload-0123456789-"), 8)

	// Write three distinct key ranges across separate open/close cycles so
	// multiple remote leaf_vlog segments exist, with the earliest segments
	// holding keys disjoint from the hot write range ("zzz-hot/...").
	prefixes := []string{"aaa-cold", "mmm-cold", "ttt-cold"}
	for _, pfx := range prefixes {
		opts := treedb.OptionsForEmbedded(treedb.ProfileCommandWALDurable, srcDir)
		opts.ValueLog.PointerThreshold = 64
		d, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("treedb.Open(src %s): %v", pfx, err)
		}
		for i := 0; i < 300; i++ {
			k := fmt.Sprintf("%s/%06d", pfx, i)
			if err := d.Set([]byte(k), coldVal); err != nil {
				_ = d.Close()
				t.Fatalf("Set(%s): %v", k, err)
			}
		}
		if err := d.Checkpoint(); err != nil {
			_ = d.Close()
			t.Fatalf("Checkpoint(%s): %v", pfx, err)
		}
		if err := d.Close(); err != nil {
			t.Fatalf("Close(%s): %v", pfx, err)
		}
	}

	fsb, err := NewFSBackend(t.TempDir())
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	const remotePrefix = "hybrid-write-close"
	manifest, err := PublishIncrementalSnapshot(ctx, nil, srcDir, fsb, remotePrefix, nil, PublishOptions{
		SnapshotID: "snap-hybrid-write-close-1",
	})
	if err != nil {
		t.Fatalf("PublishIncrementalSnapshot: %v", err)
	}
	var remoteLeafObjKeys []string
	for _, seg := range manifest.RemoteSegments {
		if strings.HasPrefix(seg.Path, "leaf_vlog/") {
			remoteLeafObjKeys = append(remoteLeafObjKeys, joinPrefixKey(remotePrefix, seg.ObjectKey))
		}
	}
	t.Logf("published snapshot: totalSegments=%d remoteLeafSegments=%d", len(manifest.RemoteSegments), len(remoteLeafObjKeys))
	if len(remoteLeafObjKeys) < 2 {
		t.Fatalf("expected at least 2 remote leaf_vlog segments, got %d", len(remoteLeafObjKeys))
	}

	traced := &tracingRangeFSBackend{FSBackend: fsb}
	hybridDir := t.TempDir()
	h, err := OpenHybridSnapshot(ctx, hybridDir, traced, remotePrefix, OpenOptions{
		BlockSize:      4096,
		PrefetchBlocks: 0,
	})
	if err != nil {
		t.Fatalf("OpenHybridSnapshot(cold): %v", err)
	}

	traced.mu.Lock()
	coldOpenCalls := traced.rangeCalls
	traced.rangeCalls = 0
	traced.rangeBytes = 0
	traced.callsByKey = nil
	traced.uniqueStacks = nil
	traced.mu.Unlock()
	if coldOpenCalls != 0 {
		_ = h.Close()
		t.Fatalf("cold OpenHybridSnapshot issued %d range calls, want 0", coldOpenCalls)
	}

	// Write both small inline values and large value_vlog-backed values in a
	// disjoint hot key range ("zzz-hot/..."), then Close() without calling
	// ValueLogGC so durable-root capture runs during flush/close.
	hotInlineVal := []byte("inline-hot-v1")
	hotLargeVal := bytes.Repeat([]byte("hot-large-vlog-value-payload-9876543210-"), 16)
	for i := 0; i < 5; i++ {
		if err := h.DB.Set([]byte(fmt.Sprintf("zzz-hot/inline/%02d", i)), hotInlineVal); err != nil {
			_ = h.Close()
			t.Fatalf("Set(inline %d): %v", i, err)
		}
		if err := h.DB.Set([]byte(fmt.Sprintf("zzz-hot/large/%02d", i)), hotLargeVal); err != nil {
			_ = h.Close()
			t.Fatalf("Set(large %d): %v", i, err)
		}
	}
	if err := h.Close(); err != nil {
		t.Fatalf("Close(hybrid after hot writes): %v", err)
	}

	traced.mu.Lock()
	writeCloseCalls := traced.rangeCalls
	writeCloseBytes := traced.rangeBytes
	byKey := make(map[string]int, len(traced.callsByKey))
	for k, v := range traced.callsByKey {
		byKey[k] = v
	}
	stacks := traced.uniqueStacks
	traced.rangeCalls = 0
	traced.rangeBytes = 0
	traced.callsByKey = nil
	traced.uniqueStacks = nil
	traced.mu.Unlock()

	touchedLeafSegments := 0
	for _, leafKey := range remoteLeafObjKeys {
		if cnt := byKey[leafKey]; cnt > 0 {
			touchedLeafSegments++
			t.Logf("remote leaf segment %s: rangeCalls=%d", leafKey, cnt)
		}
	}
	t.Logf("hot write + Close: totalRangeCalls=%d totalBytes=%d touchedLeafSegments=%d/%d",
		writeCloseCalls, writeCloseBytes, touchedLeafSegments, len(remoteLeafObjKeys))
	// Only the leaf segment adjacent to "zzz-hot/..." (at most 1 segment for
	// COW merge) may be read; all earlier untouched remote leaf_vlog segments
	// must see 0 GetRangeVerified calls.
	if touchedLeafSegments > 1 {
		for st, cnt := range stacks {
			t.Logf("=== STACK (count=%d) ===\n%s", cnt, st)
			break
		}
		t.Fatalf("hot write + Close touched %d/%d remote leaf_vlog segments (calls=%d bytes=%d), want <= 1 (0 untouched segments)",
			touchedLeafSegments, len(remoteLeafObjKeys), writeCloseCalls, writeCloseBytes)
	}
	// Also verify no stack trace entered maintenanceReachabilityScan during write+Close.
	for st := range stacks {
		if strings.Contains(st, "maintenanceReachabilityScan") {
			t.Fatalf("hot write + Close triggered remote outer-leaf read inside maintenanceReachabilityScan:\n%s", st)
		}
	}

	// Reopen hybridDir: 0 range calls on reopen, and all hot inline, hot large,
	// and cold remote keys must survive intact.
	h2, err := OpenHybridSnapshot(ctx, hybridDir, traced, remotePrefix, OpenOptions{
		BlockSize:      4096,
		PrefetchBlocks: 0,
	})
	if err != nil {
		t.Fatalf("OpenHybridSnapshot(reopen): %v", err)
	}
	defer func() { _ = h2.Close() }()

	traced.mu.Lock()
	reopenCalls := traced.rangeCalls
	traced.mu.Unlock()
	if reopenCalls != 0 {
		t.Fatalf("reopen OpenHybridSnapshot issued %d range calls, want 0", reopenCalls)
	}

	for i := 0; i < 5; i++ {
		if got, err := h2.DB.Get([]byte(fmt.Sprintf("zzz-hot/inline/%02d", i))); err != nil || !bytes.Equal(got, hotInlineVal) {
			t.Fatalf("reopen Get(inline %d): err=%v match=%v", i, err, bytes.Equal(got, hotInlineVal))
		}
		if got, err := h2.DB.Get([]byte(fmt.Sprintf("zzz-hot/large/%02d", i))); err != nil || !bytes.Equal(got, hotLargeVal) {
			t.Fatalf("reopen Get(large %d): err=%v match=%v", i, err, bytes.Equal(got, hotLargeVal))
		}
	}
	for _, pfx := range prefixes {
		for _, idx := range []int{0, 150, 299} {
			k := fmt.Sprintf("%s/%06d", pfx, idx)
			if got, err := h2.DB.Get([]byte(k)); err != nil || !bytes.Equal(got, coldVal) {
				t.Fatalf("reopen Get(%s): err=%v match=%v", k, err, bytes.Equal(got, coldVal))
			}
		}
	}
}

func TestOpenHybridSnapshot_CollectionsSystemLeafVlogWriteCloseSkipsUntouchedRemoteLeaves(t *testing.T) {
	ctx := context.Background()
	srcDir := t.TempDir()
	coldVal := bytes.Repeat([]byte("cold-collections-payload-0123456789-"), 8)

	// 1. Seed user keys with outer leaves in leaf_vlog and FreshSystemPagerLeaves=false
	// (so SystemRootPageID stores its leaves in leaf_vlog too).
	seedOpts := db.Options{
		Dir:                        srcDir,
		ResolvedProfile:            db.ProfileNoWALFast,
		Durability:                 db.DurabilityWALOffRelaxed,
		DisableBackgroundPrune:     true,
		IndexOuterLeavesInValueLog: true,
		FreshSystemPagerLeaves:     false,
	}
	d1, err := db.Open(seedOpts)
	if err != nil {
		t.Fatalf("db.Open(user seed): %v", err)
	}
	leafLog0, err := db.NewStandaloneLeafPageLog(srcDir, db.StandaloneLeafPageLogOptions{
		MaxSegmentBytes: 64 << 10,
	})
	if err != nil {
		_ = d1.Close()
		t.Fatalf("NewStandaloneLeafPageLog(0): %v", err)
	}
	d1.SetLeafPageLog(leafLog0)
	b1 := d1.NewBatch()
	for i := 0; i < 200; i++ {
		if err := b1.Set([]byte(fmt.Sprintf("aaa-user/%06d", i)), coldVal); err != nil {
			_ = b1.Close()
			_ = d1.Close()
			_ = leafLog0.Close()
			t.Fatalf("Set(user %d): %v", i, err)
		}
	}
	if err := b1.WriteSync(); err != nil {
		_ = b1.Close()
		_ = d1.Close()
		_ = leafLog0.Close()
		t.Fatalf("WriteSync(user): %v", err)
	}
	_ = b1.Close()
	if err := d1.Close(); err != nil {
		_ = leafLog0.Close()
		t.Fatalf("Close(user): %v", err)
	}
	if err := leafLog0.Close(); err != nil {
		t.Fatalf("leafLog0.Close: %v", err)
	}

	// 2. Reopen backend directly to publish two collection B+Trees in a dedicated
	// leaf_vlog segment, then rotate once more for SystemRootPageID descriptors
	// so collection remote leaf_vlog segments are disjoint from system leaves.
	be1, err := db.Open(seedOpts)
	if err != nil {
		t.Fatalf("db.Open(col seed): %v", err)
	}
	colLeafLog1, err := db.NewStandaloneLeafPageLog(srcDir, db.StandaloneLeafPageLogOptions{
		MaxSegmentBytes: 64 << 10,
		MinLeafSeq:      1,
	})
	if err != nil {
		_ = be1.Close()
		t.Fatalf("NewStandaloneLeafPageLog(1): %v", err)
	}
	be1.SetLeafPageLog(colLeafLog1)
	// Write a dedicated value_vlog segment referenced by the collection roots
	// so collection outer leaves carry FlagPointer entries
	// (!ptr.HasKnownNoValuePtrs()) and exercise lazy collection completion +
	// shouldSkipRemoteOuterLeaf rather than the KnownNoValuePtrs fast path.
	colValDir := filepath.Join(srcDir, "value_vlog")
	if err := os.MkdirAll(colValDir, 0o755); err != nil {
		_ = be1.Close()
		_ = colLeafLog1.Close()
		t.Fatalf("MkdirAll(value_vlog): %v", err)
	}
	colValFileID, err := valuelog.EncodeFileID(0, 1)
	if err != nil {
		_ = be1.Close()
		_ = colLeafLog1.Close()
		t.Fatalf("EncodeFileID(0,1): %v", err)
	}
	colValPath := filepath.Join(colValDir, "value-l0-000001.log")
	colValWriter, err := valuelog.NewWriter(colValPath, colValFileID)
	if err != nil {
		_ = be1.Close()
		_ = colLeafLog1.Close()
		t.Fatalf("valuelog.NewWriter: %v", err)
	}
	colValPtrs := make([]page.ValuePtr, 0, 16)
	for i := 0; i < 16; i++ {
		ptr, err := colValWriter.Append(0, nil, 900_000+uint64(i), coldVal)
		if err != nil {
			_ = colValWriter.Close()
			_ = be1.Close()
			_ = colLeafLog1.Close()
			t.Fatalf("colValWriter.Append(%d): %v", i, err)
		}
		colValPtrs = append(colValPtrs, ptr)
	}
	if err := colValWriter.Close(); err != nil {
		_ = be1.Close()
		_ = colLeafLog1.Close()
		t.Fatalf("colValWriter.Close: %v", err)
	}
	if err := be1.RegisterValueLogSegment(colValPath, colValFileID); err != nil {
		_ = be1.Close()
		_ = colLeafLog1.Close()
		t.Fatalf("RegisterValueLogSegment: %v", err)
	}
	if err := be1.RefreshValueLogSet(); err != nil {
		_ = be1.Close()
		_ = colLeafLog1.Close()
		t.Fatalf("RefreshValueLogSet: %v", err)
	}
	colRootIDs := make([]uint64, 0, 2)
	colOps := make([]db.SystemKVOp, 0, 2)
	for c := 0; c < 2; c++ {
		mt := memtable.NewWithCapacity(0)
		for i := 0; i < 128; i++ {
			mt.SetEntry([]byte(fmt.Sprintf("c%02d/row/%06d", c, i)), nil, colValPtrs[i%len(colValPtrs)], node.FlagPointer)
		}
		mt.Freeze()
		colRoot, err := be1.PublishOrderedRootIterator(0, mt.NewIterator(nil, nil))
		if err != nil {
			_ = be1.Close()
			_ = colLeafLog1.Close()
			t.Fatalf("PublishOrderedRootIterator(%d): %v", c, err)
		}
		colRootIDs = append(colRootIDs, colRoot)
		var rootBuf [8]byte
		rootBuf[0] = byte(colRoot >> 56)
		rootBuf[1] = byte(colRoot >> 48)
		rootBuf[2] = byte(colRoot >> 40)
		rootBuf[3] = byte(colRoot >> 32)
		rootBuf[4] = byte(colRoot >> 24)
		rootBuf[5] = byte(colRoot >> 16)
		rootBuf[6] = byte(colRoot >> 8)
		rootBuf[7] = byte(colRoot)
		colOps = append(colOps, db.SystemKVOp{
			Key:   []byte(fmt.Sprintf("collections/root/col_remote_%02d", c)),
			Value: rootBuf[:],
		})
	}
	if err := be1.ApplySystemOps(colOps, true); err != nil {
		_ = be1.Close()
		_ = colLeafLog1.Close()
		t.Fatalf("ApplySystemOps(col seed): %v", err)
	}
	if err := be1.Close(); err != nil {
		_ = colLeafLog1.Close()
		t.Fatalf("be1.Close: %v", err)
	}
	if err := colLeafLog1.Close(); err != nil {
		t.Fatalf("colLeafLog1.Close: %v", err)
	}

	be2, err := db.Open(seedOpts)
	if err != nil {
		t.Fatalf("db.Open(sys seed): %v", err)
	}
	colLeafLog2, err := db.NewStandaloneLeafPageLog(srcDir, db.StandaloneLeafPageLogOptions{
		MaxSegmentBytes: 64 << 10,
		MinLeafSeq:      2,
	})
	if err != nil {
		_ = be2.Close()
		t.Fatalf("NewStandaloneLeafPageLog(2): %v", err)
	}
	be2.SetLeafPageLog(colLeafLog2)
	if err := be2.ApplySystemOps(colOps, true); err != nil {
		_ = be2.Close()
		_ = colLeafLog2.Close()
		t.Fatalf("ApplySystemOps(sys rotate): %v", err)
	}
	if err := be2.Close(); err != nil {
		_ = colLeafLog2.Close()
		t.Fatalf("be2.Close: %v", err)
	}
	if err := colLeafLog2.Close(); err != nil {
		t.Fatalf("colLeafLog2.Close: %v", err)
	}

	// Confirm collection roots carry at least one pointer-bearing outer leaf
	// (!HasKnownNoValuePtrs) before publishing so the hybrid write+Close path
	// genuinely relies on lazy collection-root completion + shouldSkipRemoteOuterLeaf.
	roPager, err := pager.OpenReadOnly(filepath.Join(srcDir, "index.db"), 256*1024)
	if err != nil {
		t.Fatalf("pager.OpenReadOnly(index.db): %v", err)
	}
	nonKnownNoValPtrs := 0
	if err := leafrefscan.WalkRoots(ctx, colRootIDs, roPager.Get, nil, func(ptr page.LeafLogPtr) error {
		if ptr.FileID != 0 && !ptr.HasKnownNoValuePtrs() {
			nonKnownNoValPtrs++
		}
		return nil
	}); err != nil {
		_ = roPager.Close()
		t.Fatalf("leafrefscan.WalkRoots(colRootIDs): %v", err)
	}
	_ = roPager.Close()
	if nonKnownNoValPtrs == 0 {
		t.Fatal("expected at least one collection LeafLogPtr with HasKnownNoValuePtrs()==false")
	}

	fsb, err := NewFSBackend(t.TempDir())
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	const remotePrefix = "hybrid-collections-write-close"
	manifest, err := PublishIncrementalSnapshot(ctx, nil, srcDir, fsb, remotePrefix, nil, PublishOptions{
		SnapshotID: "snap-hybrid-col-1",
	})
	if err != nil {
		t.Fatalf("PublishIncrementalSnapshot: %v", err)
	}
	var remoteLeafObjKeys []string
	var colLeafObjKey string
	for _, seg := range manifest.RemoteSegments {
		if strings.HasPrefix(seg.Path, "leaf_vlog/") {
			objKey := joinPrefixKey(remotePrefix, seg.ObjectKey)
			remoteLeafObjKeys = append(remoteLeafObjKeys, objKey)
			if strings.HasSuffix(seg.Path, "value-l255-000002.log") {
				colLeafObjKey = objKey
			}
		}
	}
	t.Logf("published collections snapshot: totalSegments=%d remoteLeafSegments=%d colLeaf=%s", len(manifest.RemoteSegments), len(remoteLeafObjKeys), colLeafObjKey)
	if len(remoteLeafObjKeys) < 3 || colLeafObjKey == "" {
		t.Fatalf("expected at least 3 remote leaf_vlog segments (user, collection, system) including value-l255-000002.log, got %d (colLeaf=%q)", len(remoteLeafObjKeys), colLeafObjKey)
	}

	// 3. Cold OpenHybridSnapshot must not scan user or collection remote leaf
	// segments (at most the system leaf segment may be probed once by
	// hasSystemTemplateDefs under FreshSystemPagerLeaves=false).
	traced := &tracingRangeFSBackend{FSBackend: fsb}
	hybridDir := t.TempDir()
	hybridDBOpts := treedb.OptionsForEmbedded(treedb.ProfileFast, "")
	hybridDBOpts.IndexOuterLeavesInValueLog = true
	hybridDBOpts.FreshSystemPagerLeaves = false
	hybridOpenOpts := OpenOptions{
		BlockSize:      4096,
		PrefetchBlocks: 0,
		DBOptions:      &hybridDBOpts,
	}
	h, err := OpenHybridSnapshot(ctx, hybridDir, traced, remotePrefix, hybridOpenOpts)
	if err != nil {
		t.Fatalf("OpenHybridSnapshot(cold collections): %v", err)
	}
	traced.mu.Lock()
	coldOpenTouched := 0
	coldColCalls := traced.callsByKey[colLeafObjKey]
	for _, leafKey := range remoteLeafObjKeys {
		if traced.callsByKey[leafKey] > 0 {
			coldOpenTouched++
		}
	}
	traced.rangeCalls = 0
	traced.rangeBytes = 0
	traced.callsByKey = nil
	traced.uniqueStacks = nil
	traced.mu.Unlock()
	if coldColCalls != 0 {
		_ = h.Close()
		t.Fatalf("cold OpenHybridSnapshot(collections) read untouched collection leaf segment %s %d times, want 0", colLeafObjKey, coldColCalls)
	}
	if coldOpenTouched > 1 {
		_ = h.Close()
		t.Fatalf("cold OpenHybridSnapshot(collections) touched %d/%d remote leaf segments, want <= 1 (system probe only)", coldOpenTouched, len(remoteLeafObjKeys))
	}

	// 4. Perform hot local writes + Close(): at most the user leaf segment (for
	// COW merge) and system leaf segment (for descriptor discovery) may be read;
	// the untouched collection remote leaf_vlog segment must see 0 reads!
	hotLargeVal := bytes.Repeat([]byte("hot-col-large-payload-9876543210-"), 16)
	for i := 0; i < 5; i++ {
		if err := h.DB.Set([]byte(fmt.Sprintf("zzz-hot/large/%02d", i)), hotLargeVal); err != nil {
			_ = h.Close()
			t.Fatalf("Set(hot %d): %v", i, err)
		}
	}
	if err := h.Close(); err != nil {
		t.Fatalf("Close(hybrid collections): %v", err)
	}

	traced.mu.Lock()
	byKey := make(map[string]int, len(traced.callsByKey))
	for k, v := range traced.callsByKey {
		byKey[k] = v
	}
	stacks := traced.uniqueStacks
	traced.rangeCalls = 0
	traced.rangeBytes = 0
	traced.callsByKey = nil
	traced.uniqueStacks = nil
	traced.mu.Unlock()

	touchedLeafSegments := 0
	for _, leafKey := range remoteLeafObjKeys {
		if cnt := byKey[leafKey]; cnt > 0 {
			touchedLeafSegments++
			t.Logf("collections remote leaf segment %s: rangeCalls=%d", leafKey, cnt)
		}
	}
	if colCalls := byKey[colLeafObjKey]; colCalls != 0 {
		t.Fatalf("collections hot write + Close read untouched collection remote leaf_vlog segment %s %d times, want 0", colLeafObjKey, colCalls)
	}
	if touchedLeafSegments >= len(remoteLeafObjKeys) {
		t.Fatalf("collections hot write + Close touched ALL %d/%d remote leaf_vlog segments (collection segment was not skipped!)", touchedLeafSegments, len(remoteLeafObjKeys))
	}
	for st := range stacks {
		if strings.Contains(st, "maintenanceReachabilityScan") && !strings.Contains(st, "maintenanceReachabilityRoots") {
			t.Fatalf("collections hot write + Close read remote outer leaf inside maintenanceReachabilityScan:\n%s", st)
		}
	}

	// 5. Reopen must not scan user or collection remote leaf segments (at most
	// the system leaf segment probed by hasSystemTemplateDefs) and preserve hot
	// + cold data.
	h2, err := OpenHybridSnapshot(ctx, hybridDir, traced, remotePrefix, hybridOpenOpts)
	if err != nil {
		t.Fatalf("OpenHybridSnapshot(reopen collections): %v", err)
	}
	defer func() { _ = h2.Close() }()
	traced.mu.Lock()
	reopenTouched := 0
	reopenColCalls := traced.callsByKey[colLeafObjKey]
	for _, leafKey := range remoteLeafObjKeys {
		if traced.callsByKey[leafKey] > 0 {
			reopenTouched++
		}
	}
	traced.mu.Unlock()
	if reopenColCalls != 0 {
		t.Fatalf("reopen OpenHybridSnapshot(collections) read untouched collection leaf segment %s %d times, want 0", colLeafObjKey, reopenColCalls)
	}
	if reopenTouched > 1 {
		t.Fatalf("reopen OpenHybridSnapshot(collections) touched %d/%d remote leaf segments, want <= 1", reopenTouched, len(remoteLeafObjKeys))
	}
	if got, err := h2.DB.Get([]byte("zzz-hot/large/00")); err != nil || !bytes.Equal(got, hotLargeVal) {
		t.Fatalf("reopen Get(zzz-hot/large/00): err=%v match=%v", err, bytes.Equal(got, hotLargeVal))
	}
	if got, err := h2.DB.Get([]byte("aaa-user/000000")); err != nil || !bytes.Equal(got, coldVal) {
		t.Fatalf("reopen Get(aaa-user/000000): err=%v match=%v", err, bytes.Equal(got, coldVal))
	}
}
