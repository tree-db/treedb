package objstore_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/objstore"
)

func openTestStandaloneDB(t *testing.T, dir string) *treedb.DB {
	t.Helper()
	opts := treedb.OptionsForEmbedded(treedb.ProfileCommandWALDurable, dir)
	opts.ValueLog.PointerThreshold = 64
	d, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open(%q): %v", dir, err)
	}
	return d
}

func TestStageSnapshotDoesNotPublishManifest(t *testing.T) {
	ctx := context.Background()
	srcDir := filepath.Join(t.TempDir(), "src")
	d := openTestStandaloneDB(t, srcDir)
	defer func() { _ = d.Close() }()

	largeVal := bytes.Repeat([]byte("staged-payload-"), 128)
	if err := d.SetSync([]byte("k1"), largeVal); err != nil {
		t.Fatalf("SetSync: %v", err)
	}

	backend := objstore.NewMemoryBackend()
	const prefix = "tenant/p1"
	manifest, err := objstore.StageSnapshot(ctx, d, srcDir, backend, prefix, objstore.PublishOptions{
		SnapshotID:     "snap-stage-1",
		PartitionID:    "p1",
		ConsensusEpoch: 1,
		ConsensusTerm:  2,
		ConsensusIndex: 3,
	})
	if err != nil {
		t.Fatalf("StageSnapshot: %v", err)
	}
	if manifest.SnapshotID != "snap-stage-1" {
		t.Fatalf("SnapshotID = %q, want snap-stage-1", manifest.SnapshotID)
	}

	// Pointer manifest and versioned manifest MUST NOT exist after staging.
	if _, err := backend.Get(ctx, prefix+"/"+objstore.DefaultManifestFileName); !errors.Is(err, objstore.ErrNotFound) {
		t.Fatalf("pointer manifest after StageSnapshot: err=%v, want ErrNotFound", err)
	}
	versionedKey := prefix + "/snapshots/" + manifest.SnapshotID + "/" + objstore.DefaultManifestFileName
	if _, err := backend.Get(ctx, versionedKey); !errors.Is(err, objstore.ErrNotFound) {
		t.Fatalf("versioned manifest after StageSnapshot: err=%v, want ErrNotFound", err)
	}

	// Metadata archive and remote segments MUST exist after staging.
	if _, err := backend.Stat(ctx, prefix+"/"+manifest.MetaFile); err != nil {
		t.Fatalf("staged meta.tar.zst missing: %v", err)
	}
	for _, seg := range manifest.RemoteSegments {
		if _, err := backend.Stat(ctx, prefix+"/"+seg.ObjectKey); err != nil {
			t.Fatalf("staged segment %q missing: %v", seg.ObjectKey, err)
		}
	}

	// Publishing via PublishManifestConditional commits both versioned and pointer manifests.
	etag, err := objstore.PublishManifestConditional(ctx, backend, prefix, manifest, "")
	if err != nil {
		t.Fatalf("PublishManifestConditional(initial): %v", err)
	}
	if etag == "" {
		t.Fatal("expected non-empty ETag from PublishManifestConditional")
	}
	if _, err := backend.Get(ctx, prefix+"/"+objstore.DefaultManifestFileName); err != nil {
		t.Fatalf("pointer manifest missing after publish: %v", err)
	}
	if _, err := backend.Get(ctx, versionedKey); err != nil {
		t.Fatalf("versioned manifest missing after publish: %v", err)
	}
}

func TestStageSnapshotAndConditionalFencing(t *testing.T) {
	ctx := context.Background()
	srcDir := filepath.Join(t.TempDir(), "src")
	d := openTestStandaloneDB(t, srcDir)
	defer func() { _ = d.Close() }()

	if err := d.SetSync([]byte("k1"), bytes.Repeat([]byte("v1-"), 64)); err != nil {
		t.Fatalf("SetSync v1: %v", err)
	}

	backend := objstore.NewMemoryBackend()
	const prefix = "tenant/fenced"

	m1, err := objstore.StageSnapshot(ctx, d, srcDir, backend, prefix, objstore.PublishOptions{
		SnapshotID:     "snap-1",
		PartitionID:    "p1",
		ConsensusEpoch: 1,
		ConsensusTerm:  1,
		ConsensusIndex: 10,
	})
	if err != nil {
		t.Fatalf("StageSnapshot m1: %v", err)
	}
	etag1, err := objstore.PublishManifestConditional(ctx, backend, prefix, m1, "")
	if err != nil {
		t.Fatalf("PublishManifestConditional m1: %v", err)
	}

	// Advance state and publish m2 with etag1.
	if err := d.SetSync([]byte("k2"), bytes.Repeat([]byte("v2-"), 64)); err != nil {
		t.Fatalf("SetSync v2: %v", err)
	}
	m2, err := objstore.StageIncrementalSnapshot(ctx, d, srcDir, backend, prefix, m1, objstore.PublishOptions{
		SnapshotID:     "snap-2",
		PartitionID:    "p1",
		ConsensusEpoch: 1,
		ConsensusTerm:  1,
		ConsensusIndex: 20,
	})
	if err != nil {
		t.Fatalf("StageIncrementalSnapshot m2: %v", err)
	}
	etag2, err := objstore.PublishManifestConditional(ctx, backend, prefix, m2, etag1)
	if err != nil {
		t.Fatalf("PublishManifestConditional m2: %v", err)
	}
	if etag2 == "" || etag2 == etag1 {
		t.Fatalf("expected distinct etag2, got etag1=%q etag2=%q", etag1, etag2)
	}

	// Stale writer stages m3 and tries to publish with stale etag1 -> MUST fail with ErrPreconditionFailed
	// AND MUST NOT clobber the live pointer manifest (which stays at snap-2 / etag2).
	if err := d.SetSync([]byte("k3"), bytes.Repeat([]byte("v3-"), 64)); err != nil {
		t.Fatalf("SetSync v3: %v", err)
	}
	m3, err := objstore.StageIncrementalSnapshot(ctx, d, srcDir, backend, prefix, m2, objstore.PublishOptions{
		SnapshotID:     "snap-3-stale",
		PartitionID:    "p1",
		ConsensusEpoch: 1,
		ConsensusTerm:  1,
		ConsensusIndex: 30,
	})
	if err != nil {
		t.Fatalf("StageIncrementalSnapshot m3: %v", err)
	}
	if _, err := objstore.PublishManifestConditional(ctx, backend, prefix, m3, etag1); !errors.Is(err, objstore.ErrPreconditionFailed) {
		t.Fatalf("stale PublishManifestConditional: err=%v, want ErrPreconditionFailed", err)
	}

	// Verify live pointer is still snap-2 with exact etag2.
	restoredDir := filepath.Join(t.TempDir(), "verify-live")
	gotManifest, gotETag, err := objstore.RestoreSnapshot(ctx, backend, prefix, restoredDir)
	if err != nil {
		t.Fatalf("RestoreSnapshot: %v", err)
	}
	if gotManifest.SnapshotID != "snap-2" {
		t.Fatalf("live SnapshotID = %q, want snap-2", gotManifest.SnapshotID)
	}
	if gotETag != etag2 {
		t.Fatalf("live ETag = %q, want %q", gotETag, etag2)
	}
}

func TestRestoreSnapshotStandaloneWritableAndNextCASPublish(t *testing.T) {
	ctx := context.Background()
	srcDir := filepath.Join(t.TempDir(), "src")
	srcDB := openTestStandaloneDB(t, srcDir)

	want := make(map[string][]byte)
	for i := 0; i < 32; i++ {
		k := fmt.Sprintf("key-%03d", i)
		v := bytes.Repeat([]byte(fmt.Sprintf("val-%03d-", i)), 32)
		if err := srcDB.SetSync([]byte(k), v); err != nil {
			_ = srcDB.Close()
			t.Fatalf("SetSync(%s): %v", k, err)
		}
		want[k] = v
	}

	backend := objstore.NewMemoryBackend()
	const prefix = "tenant/restore"
	m1, err := objstore.StageSnapshot(ctx, srcDB, srcDir, backend, prefix, objstore.PublishOptions{
		SnapshotID:     "snap-restore-1",
		PartitionID:    "part-restore",
		ConsensusEpoch: 2,
		ConsensusTerm:  4,
		ConsensusIndex: 99,
	})
	if err != nil {
		_ = srcDB.Close()
		t.Fatalf("StageSnapshot: %v", err)
	}
	etag1, err := objstore.PublishManifestConditional(ctx, backend, prefix, m1, "")
	if err != nil {
		_ = srcDB.Close()
		t.Fatalf("PublishManifestConditional: %v", err)
	}
	if err := srcDB.Close(); err != nil {
		t.Fatalf("srcDB.Close: %v", err)
	}

	// Restore into a fresh standalone directory.
	dstDir := filepath.Join(t.TempDir(), "restored")
	restoredManifest, restoredETag, err := objstore.RestoreSnapshot(ctx, backend, prefix, dstDir)
	if err != nil {
		t.Fatalf("RestoreSnapshot: %v", err)
	}
	if restoredETag != etag1 {
		t.Fatalf("restoredETag = %q, want %q", restoredETag, etag1)
	}
	if restoredManifest.PartitionID != "part-restore" || restoredManifest.ConsensusEpoch != 2 || restoredManifest.ConsensusTerm != 4 || restoredManifest.ConsensusIndex != 99 {
		t.Fatalf("restored watermark mismatch: %+v", restoredManifest)
	}

	// Open restored dir as a standalone writable TreeDB and verify all keys.
	restoredDB := openTestStandaloneDB(t, dstDir)
	for k, wantVal := range want {
		gotVal, err := restoredDB.Get([]byte(k))
		if err != nil {
			_ = restoredDB.Close()
			t.Fatalf("Get(%s): %v", k, err)
		}
		if !bytes.Equal(gotVal, wantVal) {
			_ = restoredDB.Close()
			t.Fatalf("Get(%s) mismatch: got %d bytes want %d bytes", k, len(gotVal), len(wantVal))
		}
	}

	// Mutate the standalone restored DB and publish the next snapshot using restoredETag.
	newVal := bytes.Repeat([]byte("after-restore-"), 40)
	if err := restoredDB.SetSync([]byte("key-new"), newVal); err != nil {
		_ = restoredDB.Close()
		t.Fatalf("SetSync(key-new): %v", err)
	}
	m2, err := objstore.StageSnapshot(ctx, restoredDB, dstDir, backend, prefix, objstore.PublishOptions{
		SnapshotID:     "snap-restore-2",
		PartitionID:    "part-restore",
		ConsensusEpoch: 2,
		ConsensusTerm:  4,
		ConsensusIndex: 100,
	})
	if err != nil {
		_ = restoredDB.Close()
		t.Fatalf("StageSnapshot m2: %v", err)
	}
	etag2, err := objstore.PublishManifestConditional(ctx, backend, prefix, m2, restoredETag)
	if err != nil {
		_ = restoredDB.Close()
		t.Fatalf("PublishManifestConditional m2 with restoredETag: %v", err)
	}
	if etag2 == "" || etag2 == restoredETag {
		_ = restoredDB.Close()
		t.Fatalf("expected new ETag after second publish, got %q", etag2)
	}
	if err := restoredDB.Close(); err != nil {
		t.Fatalf("restoredDB.Close: %v", err)
	}

	// Restore m2 into a third directory and confirm the post-restore write survived.
	dstDir2 := filepath.Join(t.TempDir(), "restored-2")
	_, etag3, err := objstore.RestoreSnapshot(ctx, backend, prefix, dstDir2)
	if err != nil {
		t.Fatalf("RestoreSnapshot m2: %v", err)
	}
	if etag3 != etag2 {
		t.Fatalf("etag3 = %q, want %q", etag3, etag2)
	}
	db3 := openTestStandaloneDB(t, dstDir2)
	defer func() { _ = db3.Close() }()
	gotNew, err := db3.Get([]byte("key-new"))
	if err != nil {
		t.Fatalf("Get(key-new): %v", err)
	}
	if !bytes.Equal(gotNew, newVal) {
		t.Fatalf("key-new mismatch after second restore")
	}
}

func TestRestoreSnapshotFailsOnNonEmptyDstAndCleansStagingOnError(t *testing.T) {
	ctx := context.Background()
	srcDir := filepath.Join(t.TempDir(), "src")
	srcDB := openTestStandaloneDB(t, srcDir)
	if err := srcDB.SetSync([]byte("k"), bytes.Repeat([]byte("v"), 128)); err != nil {
		_ = srcDB.Close()
		t.Fatalf("SetSync: %v", err)
	}
	backend := objstore.NewMemoryBackend()
	const prefix = "tenant/errors"
	manifest, err := objstore.PublishSnapshot(ctx, srcDB, srcDir, backend, prefix, objstore.PublishOptions{
		SnapshotID: "snap-err-1",
	})
	if err != nil {
		_ = srcDB.Close()
		t.Fatalf("PublishSnapshot: %v", err)
	}
	_ = srcDB.Close()

	// 1. Non-empty dstDir must fail without clobbering existing content.
	nonEmptyDir := filepath.Join(t.TempDir(), "existing")
	if err := os.MkdirAll(nonEmptyDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	sentinel := filepath.Join(nonEmptyDir, "keep.txt")
	if err := os.WriteFile(sentinel, []byte("precious"), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if _, _, err := objstore.RestoreSnapshot(ctx, backend, prefix, nonEmptyDir); err == nil {
		t.Fatal("expected RestoreSnapshot to fail on non-empty dstDir")
	}
	got, err := os.ReadFile(sentinel)
	if err != nil || string(got) != "precious" {
		t.Fatalf("existing file was damaged: got=%q err=%v", got, err)
	}

	// 2. Corrupt remote segment fails verification and cleans up temp staging dir.
	if len(manifest.RemoteSegments) > 0 {
		segKey := prefix + "/" + manifest.RemoteSegments[0].ObjectKey
		rawSeg, err := backend.Get(ctx, segKey)
		if err != nil {
			t.Fatalf("backend.Get(seg): %v", err)
		}
		corrupt := append([]byte(nil), rawSeg...)
		corrupt[0] ^= 0xff
		if err := backend.Put(ctx, segKey, corrupt, "application/octet-stream"); err != nil {
			t.Fatalf("corrupt segment put: %v", err)
		}

		parent := t.TempDir()
		target := filepath.Join(parent, "corrupt-target")
		if _, _, err := objstore.RestoreSnapshot(ctx, backend, prefix, target); err == nil {
			t.Fatal("expected RestoreSnapshot to fail on corrupt remote segment")
		}
		if _, err := os.Stat(target); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("target dir should not exist after failed restore: err=%v", err)
		}
		entries, err := os.ReadDir(parent)
		if err != nil {
			t.Fatalf("ReadDir(parent): %v", err)
		}
		for _, e := range entries {
			if strings.HasPrefix(e.Name(), ".objstore-restore-") {
				t.Fatalf("leaked staging directory %q after failed restore", e.Name())
			}
		}
	}
}

type conditionalNoGetWithETagBackend struct {
	inner *objstore.MemoryBackend
}

var _ objstore.ConditionalBackend = (*conditionalNoGetWithETagBackend)(nil)

func (b *conditionalNoGetWithETagBackend) Put(ctx context.Context, key string, data []byte, contentType string) error {
	return b.inner.Put(ctx, key, data, contentType)
}

func (b *conditionalNoGetWithETagBackend) Get(ctx context.Context, key string) ([]byte, error) {
	return b.inner.Get(ctx, key)
}

func (b *conditionalNoGetWithETagBackend) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	return b.inner.GetRange(ctx, key, offset, length)
}

func (b *conditionalNoGetWithETagBackend) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	return b.inner.Stat(ctx, key)
}

func (b *conditionalNoGetWithETagBackend) PutIfMatch(ctx context.Context, key string, data []byte, contentType string, expectedETag string) (string, error) {
	return b.inner.PutIfMatch(ctx, key, data, contentType, expectedETag)
}

func (b *conditionalNoGetWithETagBackend) PutIfAbsent(ctx context.Context, key string, data []byte, contentType string) (string, error) {
	return b.inner.PutIfAbsent(ctx, key, data, contentType)
}

type nonConditionalNoGetWithETagBackend struct {
	inner *objstore.MemoryBackend
}

func (b *nonConditionalNoGetWithETagBackend) Put(ctx context.Context, key string, data []byte, contentType string) error {
	return b.inner.Put(ctx, key, data, contentType)
}

func (b *nonConditionalNoGetWithETagBackend) Get(ctx context.Context, key string) ([]byte, error) {
	return b.inner.Get(ctx, key)
}

func (b *nonConditionalNoGetWithETagBackend) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	return b.inner.GetRange(ctx, key, offset, length)
}

func (b *nonConditionalNoGetWithETagBackend) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	return b.inner.Stat(ctx, key)
}

func TestRestoreSnapshotConditionalWithoutGetWithETagFailsClosed(t *testing.T) {
	ctx := context.Background()
	srcDir := filepath.Join(t.TempDir(), "src")
	srcDB := openTestStandaloneDB(t, srcDir)
	if err := srcDB.SetSync([]byte("k1"), []byte("v1")); err != nil {
		_ = srcDB.Close()
		t.Fatalf("SetSync: %v", err)
	}
	mem := objstore.NewMemoryBackend()
	const prefix = "tenant/cond-nogwe"
	if _, err := objstore.PublishSnapshot(ctx, srcDB, srcDir, mem, prefix, objstore.PublishOptions{
		SnapshotID: "snap-1",
	}); err != nil {
		_ = srcDB.Close()
		t.Fatalf("PublishSnapshot: %v", err)
	}
	_ = srcDB.Close()

	// ConditionalBackend without GetWithETagBackend MUST fail closed.
	condNoGWE := &conditionalNoGetWithETagBackend{inner: mem}
	dstFail := filepath.Join(t.TempDir(), "dst-fail")
	_, _, err := objstore.RestoreSnapshot(ctx, condNoGWE, prefix, dstFail)
	if err == nil || !strings.Contains(err.Error(), "GetWithETagBackend") {
		t.Fatalf("RestoreSnapshot(conditional without GetWithETagBackend) err=%v, want GetWithETagBackend error", err)
	}
	if _, statErr := os.Stat(dstFail); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("dstFail should not exist after fail-closed error: statErr=%v", statErr)
	}

	// Non-conditional backend without GetWithETagBackend succeeds with empty ETag (no racy Stat fallback).
	plainNoGWE := &nonConditionalNoGetWithETagBackend{inner: mem}
	dstPlain := filepath.Join(t.TempDir(), "dst-plain")
	gotManifest, gotETag, err := objstore.RestoreSnapshot(ctx, plainNoGWE, prefix, dstPlain)
	if err != nil {
		t.Fatalf("RestoreSnapshot(plain without GetWithETagBackend): %v", err)
	}
	if gotManifest.SnapshotID != "snap-1" {
		t.Fatalf("SnapshotID = %q, want snap-1", gotManifest.SnapshotID)
	}
	if gotETag != "" {
		t.Fatalf("expected empty ETag for non-conditional backend without GetWithETagBackend, got %q", gotETag)
	}
}

func TestRestoreSnapshotWithValidatorRejectsBeforeTouchingDstDir(t *testing.T) {
	ctx := context.Background()
	srcDir := filepath.Join(t.TempDir(), "src")
	srcDB := openTestStandaloneDB(t, srcDir)
	if err := srcDB.SetSync([]byte("k1"), []byte("v1")); err != nil {
		_ = srcDB.Close()
		t.Fatalf("SetSync: %v", err)
	}
	mem := objstore.NewMemoryBackend()
	const prefix = "tenant/validate"
	if _, err := objstore.PublishSnapshot(ctx, srcDB, srcDir, mem, prefix, objstore.PublishOptions{
		SnapshotID: "snap-val-1",
	}); err != nil {
		_ = srcDB.Close()
		t.Fatalf("PublishSnapshot: %v", err)
	}
	_ = srcDB.Close()

	wantErr := errors.New("rejected manifest")
	parent := t.TempDir()
	missingDst := filepath.Join(parent, "missing")
	if _, _, err := objstore.RestoreSnapshotWithValidator(ctx, mem, prefix, missingDst, func(*objstore.SnapshotManifest) error {
		return wantErr
	}); !errors.Is(err, wantErr) {
		t.Fatalf("RestoreSnapshotWithValidator(missing) err=%v, want %v", err, wantErr)
	}
	if _, statErr := os.Stat(missingDst); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("missingDst should not exist after validator rejection: statErr=%v", statErr)
	}
	entries, err := os.ReadDir(parent)
	if err != nil {
		t.Fatalf("ReadDir(parent): %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("expected zero entries in parent dir after early validator rejection, got %d", len(entries))
	}

	// Pre-existing empty dstDir must remain intact (neither removed nor populated).
	existingEmpty := filepath.Join(t.TempDir(), "empty-existing")
	if err := os.MkdirAll(existingEmpty, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if _, _, err := objstore.RestoreSnapshotWithValidator(ctx, mem, prefix, existingEmpty, func(*objstore.SnapshotManifest) error {
		return wantErr
	}); !errors.Is(err, wantErr) {
		t.Fatalf("RestoreSnapshotWithValidator(empty) err=%v, want %v", err, wantErr)
	}
	info, statErr := os.Stat(existingEmpty)
	if statErr != nil || !info.IsDir() {
		t.Fatalf("pre-existing empty dstDir should remain untouched: info=%v err=%v", info, statErr)
	}
}

func TestStageIncrementalSnapshotRejectsMismatchedDBDir(t *testing.T) {
	ctx := context.Background()
	dir1 := filepath.Join(t.TempDir(), "db1")
	dir2 := filepath.Join(t.TempDir(), "db2")
	db1 := openTestStandaloneDB(t, dir1)
	defer func() { _ = db1.Close() }()
	db2 := openTestStandaloneDB(t, dir2)
	defer func() { _ = db2.Close() }()

	mem := objstore.NewMemoryBackend()
	_, err := objstore.StageIncrementalSnapshot(ctx, db1, dir2, mem, "tenant/mismatch", nil, objstore.PublishOptions{
		SnapshotID: "snap-mismatch",
	})
	if err == nil || !strings.Contains(err.Error(), "does not match open DB directory") {
		t.Fatalf("StageIncrementalSnapshot(db1, dir2) err=%v, want directory mismatch error", err)
	}
}

func TestStageSnapshotImmutableMetaArchiveIdempotentRetryAndConflictRejection(t *testing.T) {
	ctx := context.Background()
	srcDir := filepath.Join(t.TempDir(), "src")
	srcDB := openTestStandaloneDB(t, srcDir)
	defer func() { _ = srcDB.Close() }()

	if err := srcDB.SetSync([]byte("k1"), []byte("v1")); err != nil {
		t.Fatalf("SetSync(k1): %v", err)
	}
	backend := objstore.NewMemoryBackend()
	const prefix = "tenant/immutable-meta"
	opts := objstore.PublishOptions{SnapshotID: "snap-immut-1"}

	// First stage writes snapshots/snap-immut-1/meta.tar.zst.
	m1, err := objstore.StageSnapshot(ctx, srcDB, srcDir, backend, prefix, opts)
	if err != nil {
		t.Fatalf("StageSnapshot(1): %v", err)
	}
	metaKey := prefix + "/" + m1.MetaFile
	origMeta, err := backend.Get(ctx, metaKey)
	if err != nil {
		t.Fatalf("Get(origMeta): %v", err)
	}

	// Idempotent retry on unchanged quiesced state (same meta.tar.zst bytes) succeeds.
	mRetry, err := objstore.StageSnapshot(ctx, srcDB, srcDir, backend, prefix, opts)
	if err != nil {
		t.Fatalf("StageSnapshot(idempotent retry): %v", err)
	}
	if mRetry.MetaSHA256 != m1.MetaSHA256 {
		t.Fatalf("retry MetaSHA256=%s != %s", mRetry.MetaSHA256, m1.MetaSHA256)
	}

	// Mutate DB so meta.tar.zst bytes differ, then reuse the same SnapshotID -> MUST fail
	// with ErrPreconditionFailed and MUST NOT overwrite the original archive.
	if err := srcDB.SetSync([]byte("k2"), []byte("v2-changes-index")); err != nil {
		t.Fatalf("SetSync(k2): %v", err)
	}
	if _, err := objstore.StageSnapshot(ctx, srcDB, srcDir, backend, prefix, opts); !errors.Is(err, objstore.ErrPreconditionFailed) {
		t.Fatalf("StageSnapshot(conflicting reuse) err=%v, want ErrPreconditionFailed", err)
	}
	afterMeta, err := backend.Get(ctx, metaKey)
	if err != nil {
		t.Fatalf("Get(afterMeta): %v", err)
	}
	if !bytes.Equal(afterMeta, origMeta) {
		t.Fatal("conflicting StageSnapshot overwrote existing meta.tar.zst!")
	}
}

func TestStageSnapshotFailoverNonConditionalPrimaryAndAuthoritativeConflictCheck(t *testing.T) {
	ctx := context.Background()

	// 1. FailoverBackend wrapping a non-conditional primary must still support
	// PublishSnapshot and preserve existing meta.tar.zst on conflicting reuse.
	srcDir := filepath.Join(t.TempDir(), "src-noncond")
	srcDB := openTestStandaloneDB(t, srcDir)
	defer func() { _ = srcDB.Close() }()
	if err := srcDB.SetSync([]byte("k1"), []byte("v1")); err != nil {
		t.Fatalf("SetSync(k1): %v", err)
	}

	primaryMem := objstore.NewMemoryBackend()
	fallbackMem := objstore.NewMemoryBackend()
	failoverNonCond, err := objstore.NewFailoverBackend(
		&nonConditionalNoGetWithETagBackend{inner: primaryMem},
		fallbackMem,
		objstore.FailoverOptions{},
	)
	if err != nil {
		t.Fatalf("NewFailoverBackend(non-cond): %v", err)
	}
	const nonCondPrefix = "tenant/failover-noncond"
	m1, err := objstore.PublishSnapshot(ctx, srcDB, srcDir, failoverNonCond, nonCondPrefix, objstore.PublishOptions{
		SnapshotID: "snap-noncond-1",
	})
	if err != nil {
		t.Fatalf("PublishSnapshot(FailoverBackend wrapping non-conditional primary): %v", err)
	}
	metaKey := nonCondPrefix + "/" + m1.MetaFile
	origMeta, err := primaryMem.Get(ctx, metaKey)
	if err != nil {
		t.Fatalf("primaryMem.Get(origMeta): %v", err)
	}

	if err := srcDB.SetSync([]byte("k2"), []byte("v2-mutate")); err != nil {
		t.Fatalf("SetSync(k2): %v", err)
	}
	if _, err := objstore.StageSnapshot(ctx, srcDB, srcDir, failoverNonCond, nonCondPrefix, objstore.PublishOptions{
		SnapshotID: "snap-noncond-1",
	}); !errors.Is(err, objstore.ErrPreconditionFailed) {
		t.Fatalf("StageSnapshot(conflicting non-cond reuse) err=%v, want ErrPreconditionFailed", err)
	}
	afterMeta, err := primaryMem.Get(ctx, metaKey)
	if err != nil {
		t.Fatalf("primaryMem.Get(afterMeta): %v", err)
	}
	if !bytes.Equal(afterMeta, origMeta) {
		t.Fatal("non-conditional staging overwrote existing meta.tar.zst!")
	}

	// 2. FailoverBackend with a conditional primary must verify PutIfAbsent conflicts
	// against the authoritative primary, never matching stale/different fallback bytes
	// even when the failover circuit is open.
	src2Dir := filepath.Join(t.TempDir(), "src-cond-failover")
	src2DB := openTestStandaloneDB(t, src2Dir)
	defer func() { _ = src2DB.Close() }()
	if err := src2DB.SetSync([]byte("a"), []byte("1")); err != nil {
		t.Fatalf("SetSync(a): %v", err)
	}
	condPrimary := objstore.NewMemoryBackend()
	condFallback := objstore.NewMemoryBackend()
	const condPrefix = "tenant/failover-auth-conflict"
	// Stage directly into fallback so fallback holds the EXACT bytes for snap-auth-1.
	mFallback, err := objstore.StageSnapshot(ctx, src2DB, src2Dir, condFallback, condPrefix, objstore.PublishOptions{
		SnapshotID: "snap-auth-1",
	})
	if err != nil {
		t.Fatalf("StageSnapshot(fallback): %v", err)
	}
	authMetaKey := condPrefix + "/" + mFallback.MetaFile
	// Seed primary with DIFFERENT bytes at the exact same meta archive key.
	if err := condPrimary.Put(ctx, authMetaKey, []byte("corrupt-or-different-primary-archive"), "application/zstd"); err != nil {
		t.Fatalf("condPrimary.Put(different): %v", err)
	}
	failoverCond, err := objstore.NewFailoverBackend(condPrimary, condFallback, objstore.FailoverOptions{
		FailureThreshold: 1,
		Cooldown:         time.Hour,
	})
	if err != nil {
		t.Fatalf("NewFailoverBackend(cond): %v", err)
	}
	// StageSnapshot via failoverCond must detect conflict on primary and compare
	// against primary (failing with ErrPreconditionFailed), never accepting fallback.
	if _, err := objstore.StageSnapshot(ctx, src2DB, src2Dir, failoverCond, condPrefix, objstore.PublishOptions{
		SnapshotID: "snap-auth-1",
	}); !errors.Is(err, objstore.ErrPreconditionFailed) {
		t.Fatalf("StageSnapshot(failover primary mismatch) err=%v, want ErrPreconditionFailed", err)
	}
}

type stageCondStreamSpyBackend struct {
	inner             *objstore.MemoryBackend
	putIfAbsentCalls  atomic.Int64
	putReaderIfAbsent atomic.Int64
	inFlight          atomic.Int64
	maxInFlight       atomic.Int64
	delay             time.Duration
	discardPayload    bool
	hook              func(ctx context.Context, key string, r io.Reader, size int64) (string, bool, error)
}

func (b *stageCondStreamSpyBackend) Put(ctx context.Context, key string, data []byte, contentType string) error {
	return b.inner.Put(ctx, key, data, contentType)
}

func (b *stageCondStreamSpyBackend) Get(ctx context.Context, key string) ([]byte, error) {
	return b.inner.Get(ctx, key)
}

func (b *stageCondStreamSpyBackend) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	return b.inner.GetRange(ctx, key, offset, length)
}

func (b *stageCondStreamSpyBackend) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	return b.inner.Stat(ctx, key)
}

func (b *stageCondStreamSpyBackend) GetWithETag(ctx context.Context, key string) ([]byte, string, error) {
	return b.inner.GetWithETag(ctx, key)
}

func (b *stageCondStreamSpyBackend) PutIfAbsent(ctx context.Context, key string, data []byte, contentType string) (string, error) {
	b.putIfAbsentCalls.Add(1)
	return b.inner.PutIfAbsent(ctx, key, data, contentType)
}

func (b *stageCondStreamSpyBackend) PutIfMatch(ctx context.Context, key string, data []byte, contentType, expectedETag string) (string, error) {
	return b.inner.PutIfMatch(ctx, key, data, contentType, expectedETag)
}

func (b *stageCondStreamSpyBackend) PutReaderIfAbsent(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	b.putReaderIfAbsent.Add(1)
	cur := b.inFlight.Add(1)
	for {
		prev := b.maxInFlight.Load()
		if cur <= prev || b.maxInFlight.CompareAndSwap(prev, cur) {
			break
		}
	}
	defer b.inFlight.Add(-1)

	if b.hook != nil {
		if etag, handled, err := b.hook(ctx, key, r, size); handled {
			return etag, err
		}
	}
	if b.delay > 0 {
		select {
		case <-time.After(b.delay):
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	if b.discardPayload {
		h := sha256.New()
		if size > 0 && r != nil {
			if _, err := io.CopyN(h, r, size); err != nil {
				return "", err
			}
		}
		return `"` + hex.EncodeToString(h.Sum(nil)) + `"`, nil
	}
	data := make([]byte, size)
	if size > 0 && r != nil {
		if _, err := io.ReadFull(r, data); err != nil {
			return "", err
		}
	}
	return b.inner.PutIfAbsent(ctx, key, data, contentType)
}

type stageNonCondStreamSpyBackend struct {
	inner          *objstore.MemoryBackend
	putCalls       atomic.Int64
	putReaderCalls atomic.Int64
}

func (b *stageNonCondStreamSpyBackend) Put(ctx context.Context, key string, data []byte, contentType string) error {
	b.putCalls.Add(1)
	return b.inner.Put(ctx, key, data, contentType)
}

func (b *stageNonCondStreamSpyBackend) Get(ctx context.Context, key string) ([]byte, error) {
	return b.inner.Get(ctx, key)
}

func (b *stageNonCondStreamSpyBackend) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	return b.inner.GetRange(ctx, key, offset, length)
}

func (b *stageNonCondStreamSpyBackend) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	return b.inner.Stat(ctx, key)
}

func (b *stageNonCondStreamSpyBackend) PutReader(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	b.putReaderCalls.Add(1)
	return b.inner.PutReader(ctx, key, r, size, contentType)
}

func createStageTestLayout(t *testing.T, segCount, assetCount, fileSize int) (string, []string, []string) {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "index.db"), []byte("idx"), 0o644); err != nil {
		t.Fatalf("write index.db: %v", err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "value_vlog"), 0o755); err != nil {
		t.Fatalf("mkdir value_vlog: %v", err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "column_assets", "tbl"), 0o755); err != nil {
		t.Fatalf("mkdir column_assets: %v", err)
	}
	wantSegs := make([]string, 0, segCount)
	for i := 0; i < segCount; i++ {
		rel := fmt.Sprintf("value_vlog/value-l0-%06d.log", i+1)
		data := bytes.Repeat([]byte{byte('A' + i)}, fileSize)
		if err := os.WriteFile(filepath.Join(dir, filepath.FromSlash(rel)), data, 0o644); err != nil {
			t.Fatalf("write %s: %v", rel, err)
		}
		wantSegs = append(wantSegs, rel)
	}
	wantAssets := make([]string, 0, assetCount)
	for i := 0; i < assetCount; i++ {
		rel := fmt.Sprintf("column_assets/tbl/%06d.tca", i+1)
		data := bytes.Repeat([]byte{byte('a' + i)}, fileSize)
		if err := os.WriteFile(filepath.Join(dir, filepath.FromSlash(rel)), data, 0o644); err != nil {
			t.Fatalf("write %s: %v", rel, err)
		}
		wantAssets = append(wantAssets, rel)
	}
	return dir, wantSegs, wantAssets
}

func TestStageIncrementalSnapshot_StreamingParallelAndCancellation(t *testing.T) {
	ctx := context.Background()
	srcDir, wantSegs, wantAssets := createStageTestLayout(t, 4, 2, 16<<10)

	// 1. Concurrency: 4 uses PutReaderIfAbsent (never PutIfAbsent for segments/assets),
	//    runs in parallel (maxInFlight > 1), and preserves deterministic sorted order.
	spy := &stageCondStreamSpyBackend{
		inner: objstore.NewMemoryBackend(),
		delay: 40 * time.Millisecond,
	}
	m, err := objstore.StageIncrementalSnapshot(ctx, nil, srcDir, spy, "tenant/stream-par", nil, objstore.PublishOptions{
		SnapshotID:  "snap-par-1",
		Concurrency: 4,
	})
	if err != nil {
		t.Fatalf("StageIncrementalSnapshot parallel: %v", err)
	}
	if got := spy.putReaderIfAbsent.Load(); got != int64(len(wantSegs)+len(wantAssets)) {
		t.Fatalf("PutReaderIfAbsent calls=%d, want %d", got, len(wantSegs)+len(wantAssets))
	}
	// Only meta.tar.zst should use PutIfAbsent.
	if got := spy.putIfAbsentCalls.Load(); got != 1 {
		t.Fatalf("PutIfAbsent calls=%d, want 1 (meta.tar.zst only)", got)
	}
	if got := spy.maxInFlight.Load(); got < 2 {
		t.Fatalf("expected parallel uploads (maxInFlight >= 2), got %d", got)
	}
	for i, seg := range m.RemoteSegments {
		if seg.Path != wantSegs[i] {
			t.Fatalf("RemoteSegments[%d].Path=%q, want %q", i, seg.Path, wantSegs[i])
		}
	}
	for i, asset := range m.RemoteColumnAssets {
		if asset.Path != wantAssets[i] {
			t.Fatalf("RemoteColumnAssets[%d].Path=%q, want %q", i, asset.Path, wantAssets[i])
		}
	}

	// 2. Concurrency: 1 runs strictly sequentially.
	spySeq := &stageCondStreamSpyBackend{
		inner: objstore.NewMemoryBackend(),
		delay: 10 * time.Millisecond,
	}
	if _, err := objstore.StageIncrementalSnapshot(ctx, nil, srcDir, spySeq, "tenant/stream-seq", nil, objstore.PublishOptions{
		SnapshotID:  "snap-seq-1",
		Concurrency: 1,
	}); err != nil {
		t.Fatalf("StageIncrementalSnapshot sequential: %v", err)
	}
	if got := spySeq.maxInFlight.Load(); got != 1 {
		t.Fatalf("expected sequential uploads (maxInFlight == 1), got %d", got)
	}

	// 3. Conflict with mismatched remote bytes MUST fail with ErrPreconditionFailed.
	conflictInner := objstore.NewMemoryBackend()
	conflictSpy := &stageCondStreamSpyBackend{
		inner: conflictInner,
		hook: func(ctx context.Context, key string, r io.Reader, size int64) (string, bool, error) {
			if strings.Contains(key, "value-l0-000001.log") {
				_ = conflictInner.Put(ctx, key, []byte("corrupted-remote-bytes"), "application/octet-stream")
				return "", true, objstore.ErrPreconditionFailed
			}
			return "", false, nil
		},
	}
	if _, err := objstore.StageIncrementalSnapshot(ctx, nil, srcDir, conflictSpy, "tenant/stream-conflict", nil, objstore.PublishOptions{
		SnapshotID:  "snap-conflict-1",
		Concurrency: 4,
	}); !errors.Is(err, objstore.ErrPreconditionFailed) {
		t.Fatalf("conflict mismatch err=%v, want ErrPreconditionFailed", err)
	}

	// 4. Conflict with identical remote bytes succeeds idempotently.
	idemInner := objstore.NewMemoryBackend()
	idemSpy := &stageCondStreamSpyBackend{
		inner: idemInner,
		hook: func(ctx context.Context, key string, r io.Reader, size int64) (string, bool, error) {
			if strings.Contains(key, "value-l0-000001.log") {
				raw, err := io.ReadAll(r)
				if err != nil {
					return "", true, err
				}
				_ = idemInner.Put(ctx, key, raw, "application/octet-stream")
				return "", true, objstore.ErrPreconditionFailed
			}
			return "", false, nil
		},
	}
	if _, err := objstore.StageIncrementalSnapshot(ctx, nil, srcDir, idemSpy, "tenant/stream-idem", nil, objstore.PublishOptions{
		SnapshotID:  "snap-idem-1",
		Concurrency: 4,
	}); err != nil {
		t.Fatalf("idempotent conflict err=%v, want nil", err)
	}

	// 5. Error cancels sibling workers and waits for all workers before returning.
	var (
		workersExited atomic.Int64
		siblingSawCtx atomic.Bool
		boomErr       = errors.New("boom upload failure")
	)
	cancelSpy := &stageCondStreamSpyBackend{
		inner: objstore.NewMemoryBackend(),
		hook: func(workCtx context.Context, key string, r io.Reader, size int64) (string, bool, error) {
			defer workersExited.Add(1)
			if strings.Contains(key, "value-l0-000001.log") {
				time.Sleep(15 * time.Millisecond)
				return "", true, boomErr
			}
			select {
			case <-workCtx.Done():
				siblingSawCtx.Store(true)
				return "", true, workCtx.Err()
			case <-time.After(5 * time.Second):
				return "", true, errors.New("sibling context was not canceled")
			}
		},
	}
	_, err = objstore.StageIncrementalSnapshot(ctx, nil, srcDir, cancelSpy, "tenant/stream-cancel", nil, objstore.PublishOptions{
		SnapshotID:  "snap-cancel-1",
		Concurrency: 4,
	})
	if !errors.Is(err, boomErr) {
		t.Fatalf("cancel err=%v, want %v", err, boomErr)
	}
	if !siblingSawCtx.Load() {
		t.Fatal("expected sibling worker context to be canceled on first error")
	}
	if gotEntered, gotExited := cancelSpy.putReaderIfAbsent.Load(), workersExited.Load(); gotExited != gotEntered {
		t.Fatalf("returned before all workers exited: entered=%d exited=%d", gotEntered, gotExited)
	}

	// 6. Non-conditional backend implementing StreamingPutBackend uses PutReader.
	nonCondSpy := &stageNonCondStreamSpyBackend{inner: objstore.NewMemoryBackend()}
	if _, err := objstore.StageIncrementalSnapshot(ctx, nil, srcDir, nonCondSpy, "tenant/noncond-stream", nil, objstore.PublishOptions{
		SnapshotID:  "snap-noncond-stream-1",
		Concurrency: 4,
	}); err != nil {
		t.Fatalf("StageIncrementalSnapshot non-cond streaming: %v", err)
	}
	if got := nonCondSpy.putReaderCalls.Load(); got != int64(len(wantSegs)+len(wantAssets)) {
		t.Fatalf("PutReader calls=%d, want %d", got, len(wantSegs)+len(wantAssets))
	}
	if got := nonCondSpy.putCalls.Load(); got != 1 {
		t.Fatalf("Put calls=%d, want 1 (meta.tar.zst only)", got)
	}
}

type stageCondOnlySpyBackend struct {
	inner            *objstore.MemoryBackend
	putIfAbsentCalls atomic.Int64
	discardPayload   bool
}

func (b *stageCondOnlySpyBackend) Put(ctx context.Context, key string, data []byte, contentType string) error {
	return b.inner.Put(ctx, key, data, contentType)
}

func (b *stageCondOnlySpyBackend) Get(ctx context.Context, key string) ([]byte, error) {
	return b.inner.Get(ctx, key)
}

func (b *stageCondOnlySpyBackend) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	return b.inner.GetRange(ctx, key, offset, length)
}

func (b *stageCondOnlySpyBackend) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	return b.inner.Stat(ctx, key)
}

func (b *stageCondOnlySpyBackend) PutIfAbsent(ctx context.Context, key string, data []byte, contentType string) (string, error) {
	b.putIfAbsentCalls.Add(1)
	if b.discardPayload {
		sum := sha256.Sum256(data)
		return `"` + hex.EncodeToString(sum[:]) + `"`, nil
	}
	return b.inner.PutIfAbsent(ctx, key, data, contentType)
}

func (b *stageCondOnlySpyBackend) PutIfMatch(ctx context.Context, key string, data []byte, contentType, expectedETag string) (string, error) {
	return b.inner.PutIfMatch(ctx, key, data, contentType, expectedETag)
}

func TestStageIncrementalSnapshot_StreamingHeapAlloc(t *testing.T) {
	const (
		segCount = 4
		segSize  = 4 << 20 // 4 MiB each -> 16 MiB total
	)
	srcDir, _, _ := createStageTestLayout(t, segCount, 0, segSize)

	// Baseline: ConditionalBackend without ConditionalStreamingPutBackend uses os.ReadFile.
	nonStream := &stageCondOnlySpyBackend{
		inner:          objstore.NewMemoryBackend(),
		discardPayload: true,
	}
	runtime.GC()
	var nsBefore, nsAfter runtime.MemStats
	runtime.ReadMemStats(&nsBefore)
	if _, err := objstore.StageIncrementalSnapshot(context.Background(), nil, srcDir, nonStream, "tenant/alloc-base", nil, objstore.PublishOptions{
		SnapshotID:  "snap-alloc-base",
		Concurrency: 4,
	}); err != nil {
		t.Fatalf("StageIncrementalSnapshot non-streaming baseline: %v", err)
	}
	runtime.ReadMemStats(&nsAfter)
	baseAlloc := nsAfter.TotalAlloc - nsBefore.TotalAlloc

	// Streaming: ConditionalStreamingPutBackend streams via PutReaderIfAbsent.
	stream := &stageCondStreamSpyBackend{
		inner:          objstore.NewMemoryBackend(),
		discardPayload: true,
	}
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	if _, err := objstore.StageIncrementalSnapshot(context.Background(), nil, srcDir, stream, "tenant/alloc-stream", nil, objstore.PublishOptions{
		SnapshotID:  "snap-alloc-stream",
		Concurrency: 4,
	}); err != nil {
		t.Fatalf("StageIncrementalSnapshot streaming alloc check: %v", err)
	}
	runtime.ReadMemStats(&after)
	streamAlloc := after.TotalAlloc - before.TotalAlloc

	t.Logf("StageIncrementalSnapshot 4x4MiB (16 MiB total): non-streaming TotalAlloc=%d bytes (%.2f MiB), streaming TotalAlloc=%d bytes (%.2f KiB)",
		baseAlloc, float64(baseAlloc)/(1<<20), streamAlloc, float64(streamAlloc)/1024)
	if baseAlloc < segCount*segSize {
		t.Fatalf("expected non-streaming baseline TotalAlloc >= %d bytes, got %d bytes", segCount*segSize, baseAlloc)
	}
	// Must allocate well under a single 4 MiB segment (no full-file []byte buffer per segment).
	if streamAlloc >= segSize {
		t.Fatalf("expected streaming TotalAlloc delta < %d bytes (1 segment), got %d bytes", segSize, streamAlloc)
	}
}

func TestStageIncrementalSnapshotRejectsReplacedDBDirAtSamePath(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("renaming open database directory is not supported on Windows")
	}
	ctx := context.Background()
	base := t.TempDir()
	dir1 := filepath.Join(base, "db1")
	dir2 := filepath.Join(base, "db2")
	moved1 := filepath.Join(base, "db1-moved")

	db1 := openTestStandaloneDB(t, dir1)
	defer func() {
		_ = db1.Close()
		_ = os.RemoveAll(moved1)
	}()
	if err := db1.SetSync([]byte("k1"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	if err := db1.Checkpoint(); err != nil {
		t.Fatal(err)
	}

	db2 := openTestStandaloneDB(t, dir2)
	if err := db2.SetSync([]byte("k2"), []byte("v2")); err != nil {
		_ = db2.Close()
		t.Fatal(err)
	}
	if err := db2.Checkpoint(); err != nil {
		_ = db2.Close()
		t.Fatal(err)
	}
	if err := db2.Close(); err != nil {
		t.Fatal(err)
	}

	if err := os.Rename(dir1, moved1); err != nil {
		t.Fatalf("rename dir1 aside: %v", err)
	}
	if err := os.Rename(dir2, dir1); err != nil {
		t.Fatalf("rename dir2 into dir1: %v", err)
	}

	backend := objstore.NewMemoryBackend()
	_, err := objstore.StageIncrementalSnapshot(ctx, db1, dir1, backend, "tenant/replaced", nil, objstore.PublishOptions{
		SnapshotID: "snap-replaced",
	})
	if err == nil {
		t.Fatal("expected StageIncrementalSnapshot to reject replaced DB directory at same path")
	}
	if !strings.Contains(err.Error(), "does not match open DB directory") {
		t.Fatalf("unexpected error: %v", err)
	}
	page, listErr := backend.List(ctx, "", "", 0)
	if listErr != nil {
		t.Fatalf("backend.List: %v", listErr)
	}
	if len(page.Objects) != 0 {
		t.Fatalf("expected 0 uploaded objects on rejected DB directory mismatch, got %v", page.Objects)
	}
}

type restoreOpaqueMemWrapper struct {
	*objstore.MemoryBackend
	prefix string
}

func (w *restoreOpaqueMemWrapper) k(key string) string { return w.prefix + key }

func (w *restoreOpaqueMemWrapper) Get(ctx context.Context, key string) ([]byte, error) {
	return w.MemoryBackend.Get(ctx, w.k(key))
}

func (w *restoreOpaqueMemWrapper) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	return w.MemoryBackend.Stat(ctx, w.k(key))
}

func (w *restoreOpaqueMemWrapper) Put(ctx context.Context, key string, data []byte, contentType string) error {
	return w.MemoryBackend.Put(ctx, w.k(key), data, contentType)
}

func (w *restoreOpaqueMemWrapper) Delete(ctx context.Context, key string) error {
	return w.MemoryBackend.Delete(ctx, w.k(key))
}

func (w *restoreOpaqueMemWrapper) PutIfAbsent(ctx context.Context, key string, data []byte, contentType string) (string, error) {
	return w.MemoryBackend.PutIfAbsent(ctx, w.k(key), data, contentType)
}

func (w *restoreOpaqueMemWrapper) PutIfMatch(ctx context.Context, key string, data []byte, contentType, expectedETag string) (string, error) {
	return w.MemoryBackend.PutIfMatch(ctx, w.k(key), data, contentType, expectedETag)
}

type restoreRoutedMemWrapper struct {
	*restoreOpaqueMemWrapper
	routedHits int
}

func (w *restoreRoutedMemWrapper) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	w.routedHits++
	return w.MemoryBackend.GetWithETag(ctx, w.k(key))
}

func TestRestoreSnapshotWithOptions_RoutedManifestRead(t *testing.T) {
	ctx := context.Background()
	srcDir := t.TempDir()
	srcDB, err := treedb.Open(treedb.Options{Dir: srcDir})
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	if err := srcDB.Set([]byte("k"), []byte("v")); err != nil {
		_ = srcDB.Close()
		t.Fatalf("Set: %v", err)
	}
	mem := objstore.NewMemoryBackend()
	if _, err := objstore.PublishSnapshot(ctx, srcDB, srcDir, mem, "pfx", objstore.PublishOptions{
		SnapshotID: "snap-untranslated",
	}); err != nil {
		_ = srcDB.Close()
		t.Fatalf("PublishSnapshot untranslated: %v", err)
	}
	if _, err := objstore.PublishSnapshot(ctx, srcDB, srcDir, mem, "ns/pfx", objstore.PublishOptions{
		SnapshotID: "snap-translated",
	}); err != nil {
		_ = srcDB.Close()
		t.Fatalf("PublishSnapshot translated: %v", err)
	}
	_ = srcDB.Close()

	_, wantETag, err := mem.GetWithETag(ctx, "ns/pfx/"+objstore.DefaultManifestFileName)
	if err != nil {
		t.Fatalf("GetWithETag translated manifest: %v", err)
	}

	// Opaque wrapper embedding *MemoryBackend without routed ETag read must fail closed.
	opaque := &restoreOpaqueMemWrapper{MemoryBackend: mem, prefix: "ns/"}
	dstOpaque := filepath.Join(t.TempDir(), "dst-opaque")
	if _, _, err := objstore.RestoreSnapshotWithOptions(ctx, opaque, "pfx", dstOpaque, objstore.RestoreOptions{}); err == nil || !strings.Contains(err.Error(), "GetWithETagBackend") {
		t.Fatalf("opaque RestoreSnapshotWithOptions err=%v, want GetWithETagBackend fail-closed error", err)
	}

	// Wrapper opting into GetWithETagRouted must read the translated manifest and ETag.
	routed := &restoreRoutedMemWrapper{restoreOpaqueMemWrapper: opaque}
	dstRouted := filepath.Join(t.TempDir(), "dst-routed")
	gotManifest, gotETag, err := objstore.RestoreSnapshotWithOptions(ctx, routed, "pfx", dstRouted, objstore.RestoreOptions{})
	if err != nil {
		t.Fatalf("routed RestoreSnapshotWithOptions: %v", err)
	}
	if routed.routedHits != 1 {
		t.Fatalf("routedHits=%d, want 1", routed.routedHits)
	}
	if gotManifest.SnapshotID != "snap-translated" {
		t.Fatalf("SnapshotID=%q, want snap-translated", gotManifest.SnapshotID)
	}
	if gotETag != wantETag {
		t.Fatalf("ETag=%q, want %q", gotETag, wantETag)
	}
}

type putCountingBackend struct {
	*objstore.MemoryBackend
	puts atomic.Int64
}

func (b *putCountingBackend) Put(ctx context.Context, key string, data []byte, contentType string) error {
	b.puts.Add(1)
	return b.MemoryBackend.Put(ctx, key, data, contentType)
}

func (b *putCountingBackend) PutIfAbsent(ctx context.Context, key string, data []byte, contentType string) (string, error) {
	b.puts.Add(1)
	return b.MemoryBackend.PutIfAbsent(ctx, key, data, contentType)
}

func (b *putCountingBackend) PutIfMatch(ctx context.Context, key string, data []byte, contentType, expectedETag string) (string, error) {
	b.puts.Add(1)
	return b.MemoryBackend.PutIfMatch(ctx, key, data, contentType, expectedETag)
}

func (b *putCountingBackend) PutReader(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	b.puts.Add(1)
	return b.MemoryBackend.PutReader(ctx, key, r, size, contentType)
}

func TestStageIncrementalSnapshot_RejectsReadOnlyRemoteBackedBeforeUploadAndAllowsHybrid(t *testing.T) {
	ctx := context.Background()
	srcDir := filepath.Join(t.TempDir(), "src")
	d := openTestStandaloneDB(t, srcDir)
	largeVal := bytes.Repeat([]byte("stage-inc-remote-payload-"), 128)
	if err := d.SetSync([]byte("k-large"), largeVal); err != nil {
		_ = d.Close()
		t.Fatal(err)
	}
	if err := d.Checkpoint(); err != nil {
		_ = d.Close()
		t.Fatal(err)
	}

	mem := objstore.NewMemoryBackend()
	prevManifest, err := objstore.PublishSnapshot(ctx, d, srcDir, mem, "tenant/inc", objstore.PublishOptions{
		SnapshotID: "snap-base-1",
	})
	if err != nil {
		_ = d.Close()
		t.Fatalf("PublishSnapshot: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}

	// 1. OpenRemoteSnapshot directory must be rejected BEFORE any Put.
	roSnapDir := filepath.Join(t.TempDir(), "ro-snap")
	roHandle, err := objstore.OpenRemoteSnapshot(ctx, roSnapDir, mem, "tenant/inc", objstore.OpenOptions{})
	if err != nil {
		t.Fatalf("OpenRemoteSnapshot: %v", err)
	}
	if err := roHandle.Close(); err != nil {
		t.Fatal(err)
	}
	spy1 := &putCountingBackend{MemoryBackend: objstore.NewMemoryBackend()}
	if _, err := objstore.StageIncrementalSnapshot(ctx, nil, roSnapDir, spy1, "tenant/out", nil, objstore.PublishOptions{
		SnapshotID: "snap-should-fail-1",
	}); err == nil || !strings.Contains(err.Error(), "RestoreSnapshot") {
		t.Fatalf("expected RestoreSnapshot error for OpenRemoteSnapshot dir, got %v", err)
	}
	if spy1.puts.Load() != 0 {
		t.Fatalf("expected 0 backend Put calls for rejected OpenRemoteSnapshot dir, got %d", spy1.puts.Load())
	}

	// 2. OpenRemoteBackend directory must be rejected BEFORE any Put.
	roBackendDir := filepath.Join(t.TempDir(), "ro-backend")
	rbHandle, err := objstore.OpenRemoteBackend(ctx, roBackendDir, mem, "tenant/inc", objstore.OpenOptions{})
	if err != nil {
		t.Fatalf("OpenRemoteBackend: %v", err)
	}
	if err := rbHandle.Close(); err != nil {
		t.Fatal(err)
	}
	spy2 := &putCountingBackend{MemoryBackend: objstore.NewMemoryBackend()}
	if _, err := objstore.StageIncrementalSnapshot(ctx, nil, roBackendDir, spy2, "tenant/out", nil, objstore.PublishOptions{
		SnapshotID: "snap-should-fail-2",
	}); err == nil || !strings.Contains(err.Error(), "RestoreSnapshot") {
		t.Fatalf("expected RestoreSnapshot error for OpenRemoteBackend dir, got %v", err)
	}
	if spy2.puts.Load() != 0 {
		t.Fatalf("expected 0 backend Put calls for rejected OpenRemoteBackend dir, got %d", spy2.puts.Load())
	}

	// 3. Legacy read-only remote marker (without remote_backed field) must be rejected BEFORE any Put.
	legacyDir := filepath.Join(t.TempDir(), "legacy-remote")
	if err := os.MkdirAll(legacyDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(legacyDir, "index.db"), []byte("meta"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(legacyDir, ".objstore_valid.json"), []byte(`{"snapshot_id":"s1","meta_sha256":"abc","manifest_sha256":"def"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	spy3 := &putCountingBackend{MemoryBackend: objstore.NewMemoryBackend()}
	if _, err := objstore.StageIncrementalSnapshot(ctx, nil, legacyDir, spy3, "tenant/out", nil, objstore.PublishOptions{
		SnapshotID: "snap-should-fail-3",
	}); err == nil || !strings.Contains(err.Error(), "RestoreSnapshot") {
		t.Fatalf("expected RestoreSnapshot error for legacy remote marker dir, got %v", err)
	}
	if spy3.puts.Load() != 0 {
		t.Fatalf("expected 0 backend Put calls for rejected legacy remote marker dir, got %d", spy3.puts.Load())
	}

	// 4. OpenHybridSnapshot carry-forward publish must continue to succeed.
	hybridDir := filepath.Join(t.TempDir(), "hybrid")
	hHandle, err := objstore.OpenHybridSnapshot(ctx, hybridDir, mem, "tenant/inc", objstore.OpenOptions{})
	if err != nil {
		t.Fatalf("OpenHybridSnapshot: %v", err)
	}
	if err := hHandle.DB.SetSync([]byte("k-hybrid-new"), []byte("hybrid-value")); err != nil {
		_ = hHandle.Close()
		t.Fatal(err)
	}
	stagedHybrid, err := objstore.StageIncrementalSnapshot(ctx, hHandle.DB, hybridDir, mem, "tenant/inc", prevManifest, objstore.PublishOptions{
		SnapshotID: "snap-hybrid-2",
	})
	_ = hHandle.Close()
	if err != nil {
		t.Fatalf("expected hybrid StageIncrementalSnapshot carry-forward to succeed, got %v", err)
	}
	if stagedHybrid == nil || stagedHybrid.SnapshotID != "snap-hybrid-2" {
		t.Fatalf("unexpected hybrid manifest: %+v", stagedHybrid)
	}
}

func TestStageIncrementalSnapshot_LargeHybridMarkerAndStrictMarkerValidation(t *testing.T) {
	ctx := context.Background()
	srcDir := filepath.Join(t.TempDir(), "src")
	d := openTestStandaloneDB(t, srcDir)
	largeVal := bytes.Repeat([]byte("large-hybrid-marker-payload-"), 128)
	if err := d.SetSync([]byte("k-large"), largeVal); err != nil {
		_ = d.Close()
		t.Fatal(err)
	}
	if err := d.Checkpoint(); err != nil {
		_ = d.Close()
		t.Fatal(err)
	}

	mem := objstore.NewMemoryBackend()
	prevManifest, err := objstore.PublishSnapshot(ctx, d, srcDir, mem, "tenant/large-marker", objstore.PublishOptions{
		SnapshotID: "snap-base-large",
	})
	if err != nil {
		_ = d.Close()
		t.Fatalf("PublishSnapshot: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}

	// 1. Valid hybrid marker strictly > 64 MiB must stream cleanly through
	// StageIncrementalSnapshot preflight AND carry-forward.
	hybridDir := filepath.Join(t.TempDir(), "hybrid-large-marker")
	hHandle, err := objstore.OpenHybridSnapshot(ctx, hybridDir, mem, "tenant/large-marker", objstore.OpenOptions{})
	if err != nil {
		t.Fatalf("OpenHybridSnapshot: %v", err)
	}
	if err := hHandle.DB.SetSync([]byte("k-new"), []byte("v-new")); err != nil {
		_ = hHandle.Close()
		t.Fatal(err)
	}
	markerPath := filepath.Join(hybridDir, ".objstore_valid.json")
	origMarker, err := os.ReadFile(markerPath)
	if err != nil {
		_ = hHandle.Close()
		t.Fatal(err)
	}
	trimmed := bytes.TrimSpace(origMarker)
	if len(trimmed) < 2 || trimmed[len(trimmed)-1] != '}' {
		_ = hHandle.Close()
		t.Fatalf("unexpected marker shape: %q", string(trimmed))
	}
	// Stream >64 MiB of valid JSON whitespace before the closing '}' without
	// allocating a single 65 MiB slice in the test.
	f, err := os.OpenFile(markerPath, os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		_ = hHandle.Close()
		t.Fatal(err)
	}
	if _, err := f.Write(trimmed[:len(trimmed)-1]); err != nil {
		_ = f.Close()
		_ = hHandle.Close()
		t.Fatal(err)
	}
	padChunk := bytes.Repeat([]byte(" "), 1<<20) // 1 MiB chunk
	for i := 0; i < 65; i++ {                    // 65 MiB > 64 MiB maxValidityMarkerBytes
		if _, err := f.Write(padChunk); err != nil {
			_ = f.Close()
			_ = hHandle.Close()
			t.Fatal(err)
		}
	}
	if _, err := f.Write([]byte("}\n")); err != nil {
		_ = f.Close()
		_ = hHandle.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		_ = hHandle.Close()
		t.Fatal(err)
	}
	info, err := os.Stat(markerPath)
	if err != nil || info.Size() <= 64<<20 {
		_ = hHandle.Close()
		t.Fatalf("expected hybrid marker > 64 MiB, stat=(%v, %v)", info, err)
	}

	staged, err := objstore.StageIncrementalSnapshot(ctx, hHandle.DB, hybridDir, mem, "tenant/large-marker", prevManifest, objstore.PublishOptions{
		SnapshotID: "snap-hybrid-large-marker",
	})
	_ = hHandle.Close()
	if err != nil {
		t.Fatalf("expected >64 MiB valid hybrid marker to succeed in StageIncrementalSnapshot, got %v", err)
	}
	if len(staged.RemoteSegments) == 0 {
		t.Fatalf("expected carried-forward remote segments in staged manifest, got %+v", staged)
	}

	// 2. Duplicate hybrid keys and malformed remote_segments elements MUST be
	// rejected at preflight BEFORE any backend Put calls.
	for _, tc := range []struct {
		name string
		body string
	}{
		{
			name: "duplicate_hybrid_keys",
			body: `{"snapshot_id":"s1","hybrid":true,"hybrid":false,"remote_backed":true}`,
		},
		{
			name: "duplicate_remote_backed_keys",
			body: `{"snapshot_id":"s1","remote_backed":true,"remote_backed":false}`,
		},
		{
			name: "malformed_remote_segments_element",
			body: `{"snapshot_id":"s1","hybrid":true,"remote_backed":true,"remote_segments":[123]}`,
		},
		{
			name: "null_remote_segments_element",
			body: `{"snapshot_id":"s1","hybrid":true,"remote_backed":true,"remote_segments":[null]}`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			badDir := filepath.Join(t.TempDir(), tc.name)
			if err := os.MkdirAll(badDir, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(badDir, "index.db"), []byte("meta"), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(badDir, ".objstore_valid.json"), []byte(tc.body), 0o600); err != nil {
				t.Fatal(err)
			}
			spy := &putCountingBackend{MemoryBackend: objstore.NewMemoryBackend()}
			if _, err := objstore.StageIncrementalSnapshot(ctx, nil, badDir, spy, "tenant/bad", nil, objstore.PublishOptions{
				SnapshotID: "snap-bad",
			}); err == nil {
				t.Fatalf("expected %s marker to be rejected at preflight", tc.name)
			}
			if spy.puts.Load() != 0 {
				t.Fatalf("expected 0 backend Put calls for rejected %s marker, got %d", tc.name, spy.puts.Load())
			}
		})
	}
}
