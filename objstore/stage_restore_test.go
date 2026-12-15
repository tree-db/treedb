package objstore_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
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
