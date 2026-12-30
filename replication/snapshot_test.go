package replication_test

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"

	treedb "treedb.dev"
	"treedb.dev/objstore"
	"treedb.dev/replication"
)

type hookConditionalBackend struct {
	*objstore.MemoryBackend
	onPut func(ctx context.Context, key string)
}

func (b *hookConditionalBackend) Put(ctx context.Context, key string, data []byte, contentType string) error {
	if b.onPut != nil {
		b.onPut(ctx, key)
	}
	return b.MemoryBackend.Put(ctx, key, data, contentType)
}

func (b *hookConditionalBackend) PutIfAbsent(ctx context.Context, key string, data []byte, contentType string) (string, error) {
	if b.onPut != nil {
		b.onPut(ctx, key)
	}
	return b.MemoryBackend.PutIfAbsent(ctx, key, data, contentType)
}

func (b *hookConditionalBackend) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return b.MemoryBackend.GetWithETag(ctx, key)
}

type plainNonConditionalBackend struct {
	inner *objstore.MemoryBackend
}

func (b *plainNonConditionalBackend) Put(ctx context.Context, key string, data []byte, contentType string) error {
	return b.inner.Put(ctx, key, data, contentType)
}

func (b *plainNonConditionalBackend) Get(ctx context.Context, key string) ([]byte, error) {
	return b.inner.Get(ctx, key)
}

func (b *plainNonConditionalBackend) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	return b.inner.GetRange(ctx, key, offset, length)
}

func (b *plainNonConditionalBackend) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	return b.inner.Stat(ctx, key)
}

func TestExportAndInstallSnapshotCutRoundTripAndCASFencing(t *testing.T) {
	ctx := context.Background()
	srcDir := filepath.Join(t.TempDir(), "src")
	srcDB := openTestDB(t, srcDir)

	applier, err := replication.NewStateApplier(srcDB, replication.Options{Sync: true})
	if err != nil {
		_ = srcDB.Close()
		t.Fatalf("NewStateApplier: %v", err)
	}

	wm1 := replication.Watermark{PartitionID: "part-42", Epoch: 1, Term: 2, Index: 10}
	payload1 := bytes.Repeat([]byte("snap-cut-v1-"), 32)
	_, err = applier.Apply(ctx, replication.CommandEnvelope{
		Version:        replication.EnvelopeVersionV1,
		Watermark:      wm1,
		IdempotencyKey: "cmd-10",
		Payload:        payload1,
	}, func(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
		return []byte("resp-10"), batch.Set([]byte("user/k1"), env.Payload)
	})
	if err != nil {
		_ = srcDB.Close()
		t.Fatalf("Apply wm1: %v", err)
	}

	backend := objstore.NewMemoryBackend()
	const prefix = "cluster/part-42"

	// 1. Mismatched watermark MUST fail closed with ErrWatermarkMismatch and not publish manifest.
	wrongWM := replication.Watermark{PartitionID: "part-42", Epoch: 1, Term: 2, Index: 11}
	if _, _, err := replication.ExportSnapshotCut(ctx, srcDB, srcDir, backend, prefix, wrongWM, replication.SnapshotCutOptions{
		Applier: applier,
	}); !errors.Is(err, replication.ErrWatermarkMismatch) {
		_ = srcDB.Close()
		t.Fatalf("ExportSnapshotCut(wrongWM): err=%v, want ErrWatermarkMismatch", err)
	}
	if _, err := backend.Get(ctx, prefix+"/"+objstore.DefaultManifestFileName); !errors.Is(err, objstore.ErrNotFound) {
		_ = srcDB.Close()
		t.Fatalf("manifest published despite ErrWatermarkMismatch: err=%v", err)
	}

	// 2. Valid ExportSnapshotCut publishes initial manifest and returns exact ETag.
	m1, etag1, err := replication.ExportSnapshotCut(ctx, srcDB, srcDir, backend, prefix, wm1, replication.SnapshotCutOptions{
		PublishOpts: objstore.PublishOptions{SnapshotID: "cut-1"},
		Applier:     applier,
	})
	if err != nil {
		_ = srcDB.Close()
		t.Fatalf("ExportSnapshotCut(wm1): %v", err)
	}
	if etag1 == "" || m1.PartitionID != wm1.PartitionID || m1.ConsensusEpoch != wm1.Epoch || m1.ConsensusTerm != wm1.Term || m1.ConsensusIndex != wm1.Index {
		_ = srcDB.Close()
		t.Fatalf("unexpected exported manifest=%+v etag=%q", m1, etag1)
	}

	// 3. Stale ExpectedETag MUST fail with objstore.ErrPreconditionFailed without clobbering pointer.
	if _, _, err := replication.ExportSnapshotCut(ctx, srcDB, srcDir, backend, prefix, wm1, replication.SnapshotCutOptions{
		ExpectedETag: `"stale-etag"`,
		PublishOpts:  objstore.PublishOptions{SnapshotID: "cut-stale"},
		Applier:      applier,
	}); !errors.Is(err, objstore.ErrPreconditionFailed) {
		_ = srcDB.Close()
		t.Fatalf("stale ExpectedETag: err=%v, want ErrPreconditionFailed", err)
	}

	if err := srcDB.Close(); err != nil {
		t.Fatalf("srcDB.Close: %v", err)
	}

	// 4. InstallSnapshotCut restores standalone DB and returns exact Watermark + ETag.
	dstDir := filepath.Join(t.TempDir(), "installed")
	instManifest, instWM, instETag, err := replication.InstallSnapshotCut(ctx, backend, prefix, dstDir)
	if err != nil {
		t.Fatalf("InstallSnapshotCut: %v", err)
	}
	if instWM != wm1 {
		t.Fatalf("instWM=%+v, want %+v", instWM, wm1)
	}
	if instETag != etag1 {
		t.Fatalf("instETag=%q, want %q", instETag, etag1)
	}
	if instManifest.SnapshotID != "cut-1" {
		t.Fatalf("instManifest.SnapshotID=%q, want cut-1", instManifest.SnapshotID)
	}

	// 5. Open restored DB, verify user data + watermark + idempotency, apply Epoch+1 command,
	// and publish next CAS-fenced cut using instETag directly (zero TOCTOU re-read).
	dstDB := openTestDB(t, dstDir)
	defer func() { _ = dstDB.Close() }()

	gotVal, err := dstDB.Get([]byte("user/k1"))
	if err != nil || !bytes.Equal(gotVal, payload1) {
		t.Fatalf("restored user/k1 mismatch: len=%d err=%v", len(gotVal), err)
	}
	dstApplier, err := replication.NewStateApplier(dstDB, replication.Options{Sync: true})
	if err != nil {
		t.Fatalf("NewStateApplier(dst): %v", err)
	}
	gotWM, err := dstApplier.AppliedWatermark("part-42")
	if err != nil || gotWM != wm1 {
		t.Fatalf("restored AppliedWatermark = %+v, err=%v", gotWM, err)
	}
	found, resp, err := dstApplier.LookupIdempotency("part-42", "cmd-10")
	if err != nil || !found || string(resp) != "resp-10" {
		t.Fatalf("restored LookupIdempotency = (%v, %q, %v)", found, resp, err)
	}

	wm2 := replication.Watermark{PartitionID: "part-42", Epoch: 2, Term: 1, Index: 1}
	_, err = dstApplier.Apply(ctx, replication.CommandEnvelope{
		Version:        replication.EnvelopeVersionV1,
		Watermark:      wm2,
		IdempotencyKey: "cmd-e2-1",
		Payload:        []byte("after-install"),
	}, func(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
		return []byte("resp-e2-1"), batch.Set([]byte("user/k2"), env.Payload)
	})
	if err != nil {
		t.Fatalf("Apply wm2 on restored DB: %v", err)
	}

	m2, etag2, err := replication.ExportSnapshotCut(ctx, dstDB, dstDir, backend, prefix, wm2, replication.SnapshotCutOptions{
		ExpectedETag: instETag,
		PublishOpts:  objstore.PublishOptions{SnapshotID: "cut-2"},
		Applier:      dstApplier,
	})
	if err != nil {
		t.Fatalf("ExportSnapshotCut(wm2) with instETag: %v", err)
	}
	if etag2 == "" || etag2 == instETag || m2.ConsensusEpoch != 2 || m2.ConsensusIndex != 1 {
		t.Fatalf("unexpected cut-2 manifest=%+v etag=%q", m2, etag2)
	}
}

func TestExportSnapshotCutSerializesAgainstConcurrentApply(t *testing.T) {
	ctx := context.Background()
	srcDir := filepath.Join(t.TempDir(), "src")
	srcDB := openTestDB(t, srcDir)
	defer func() { _ = srcDB.Close() }()

	applier, err := replication.NewStateApplier(srcDB, replication.Options{Sync: true})
	if err != nil {
		t.Fatalf("NewStateApplier: %v", err)
	}

	wm1 := replication.Watermark{PartitionID: "p-serial", Epoch: 1, Term: 1, Index: 1}
	if _, err := applier.Apply(ctx, replication.CommandEnvelope{
		Version:   replication.EnvelopeVersionV1,
		Watermark: wm1,
	}, func(batch treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
		return nil, batch.Set([]byte("k1"), []byte("v1"))
	}); err != nil {
		t.Fatalf("Apply wm1: %v", err)
	}

	var once sync.Once
	applyDone := make(chan error, 1)
	backend := &hookConditionalBackend{
		MemoryBackend: objstore.NewMemoryBackend(),
		onPut: func(_ context.Context, key string) {
			if strings.HasSuffix(key, "meta.tar.zst") {
				once.Do(func() {
					go func() {
						_, applyErr := applier.Apply(ctx, replication.CommandEnvelope{
							Version:   replication.EnvelopeVersionV1,
							Watermark: replication.Watermark{PartitionID: "p-serial", Epoch: 1, Term: 1, Index: 2},
						}, func(batch treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
							return nil, batch.Set([]byte("k2-must-not-leak"), []byte("v2"))
						})
						applyDone <- applyErr
					}()
				})
			}
		},
	}

	if _, _, err := replication.ExportSnapshotCut(ctx, srcDB, srcDir, backend, "serial/p", wm1, replication.SnapshotCutOptions{
		PublishOpts: objstore.PublishOptions{SnapshotID: "cut-serial"},
		Applier:     applier,
	}); err != nil {
		t.Fatalf("ExportSnapshotCut: %v", err)
	}
	if err := <-applyDone; err != nil {
		t.Fatalf("concurrent Apply failed: %v", err)
	}

	// Verify restored snapshot contains k1 and DOES NOT contain k2-must-not-leak.
	dstDir := filepath.Join(t.TempDir(), "restored")
	_, wm, _, err := replication.InstallSnapshotCut(ctx, backend, "serial/p", dstDir)
	if err != nil {
		t.Fatalf("InstallSnapshotCut: %v", err)
	}
	if wm != wm1 {
		t.Fatalf("restored wm=%+v, want %+v", wm, wm1)
	}
	dstDB := openTestDB(t, dstDir)
	defer func() { _ = dstDB.Close() }()
	if val, err := dstDB.Get([]byte("k1")); err != nil || string(val) != "v1" {
		t.Fatalf("k1=%q err=%v", val, err)
	}
	if val, err := dstDB.Get([]byte("k2-must-not-leak")); err != nil || len(val) != 0 {
		t.Fatalf("index 2 leaked into snapshot cut at index 1: val=%q err=%v", val, err)
	}
}

func TestExportSnapshotCutNonConditionalFallbackAndUnwatermarkedInstallRejection(t *testing.T) {
	ctx := context.Background()
	srcDir := filepath.Join(t.TempDir(), "src")
	srcDB := openTestDB(t, srcDir)
	defer func() { _ = srcDB.Close() }()

	applier, err := replication.NewStateApplier(srcDB, replication.Options{Sync: true})
	if err != nil {
		t.Fatalf("NewStateApplier: %v", err)
	}

	wm := replication.Watermark{PartitionID: "p-plain", Epoch: 1, Term: 1, Index: 1}
	if _, err := applier.Apply(ctx, replication.CommandEnvelope{
		Version:   replication.EnvelopeVersionV1,
		Watermark: wm,
	}, func(batch treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
		return nil, batch.Set([]byte("k"), []byte("v"))
	}); err != nil {
		t.Fatalf("Apply: %v", err)
	}

	plain := &plainNonConditionalBackend{inner: objstore.NewMemoryBackend()}

	// ExpectedETag on non-conditional backend must fail closed.
	if _, _, err := replication.ExportSnapshotCut(ctx, srcDB, srcDir, plain, "plain/p", wm, replication.SnapshotCutOptions{
		ExpectedETag: `"etag-1"`,
		Applier:      applier,
	}); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("non-conditional with ExpectedETag: err=%v, want ErrUnsupported", err)
	}

	// Empty ExpectedETag falls back to objstore.PublishManifest cleanly.
	m, etag, err := replication.ExportSnapshotCut(ctx, srcDB, srcDir, plain, "plain/p", wm, replication.SnapshotCutOptions{
		PublishOpts: objstore.PublishOptions{SnapshotID: "plain-1"},
		Applier:     applier,
	})
	if err != nil {
		t.Fatalf("non-conditional ExportSnapshotCut: %v", err)
	}
	if m.SnapshotID != "plain-1" || etag == "" {
		t.Fatalf("unexpected non-conditional result: m=%+v etag=%q", m, etag)
	}

	// Unwatermarked plain objstore snapshot must be rejected by InstallSnapshotCut
	// BEFORE staging or touching dstDir.
	unwmBackend := objstore.NewMemoryBackend()
	if _, err := objstore.PublishSnapshot(ctx, srcDB, srcDir, unwmBackend, "unwm/p", objstore.PublishOptions{
		SnapshotID: "no-wm",
	}); err != nil {
		t.Fatalf("PublishSnapshot: %v", err)
	}
	unwmParent := t.TempDir()
	dstDir := filepath.Join(unwmParent, "unwm-dst")
	if _, _, _, err := replication.InstallSnapshotCut(ctx, unwmBackend, "unwm/p", dstDir); !errors.Is(err, replication.ErrInvalidWatermark) {
		t.Fatalf("InstallSnapshotCut(unwatermarked): err=%v, want ErrInvalidWatermark", err)
	}
	if _, statErr := os.Stat(dstDir); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("dstDir should not exist after rejected InstallSnapshotCut: statErr=%v", statErr)
	}
	if entries, err := os.ReadDir(unwmParent); err != nil || len(entries) != 0 {
		t.Fatalf("expected zero leftover entries in parent dir, got len=%d err=%v", len(entries), err)
	}

	// Pre-existing empty dstDir must remain untouched (not removed!) on invalid manifest.
	preExistingEmpty := filepath.Join(t.TempDir(), "preexisting-empty")
	if err := os.MkdirAll(preExistingEmpty, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if _, _, _, err := replication.InstallSnapshotCut(ctx, unwmBackend, "unwm/p", preExistingEmpty); !errors.Is(err, replication.ErrInvalidWatermark) {
		t.Fatalf("InstallSnapshotCut(preexisting empty): err=%v, want ErrInvalidWatermark", err)
	}
	if info, statErr := os.Stat(preExistingEmpty); statErr != nil || !info.IsDir() {
		t.Fatalf("pre-existing empty dstDir must remain intact after rejected InstallSnapshotCut: info=%v err=%v", info, statErr)
	}
}

func TestExportSnapshotCutRejectsMismatchedDBDir(t *testing.T) {
	ctx := context.Background()
	dir1 := filepath.Join(t.TempDir(), "db1")
	dir2 := filepath.Join(t.TempDir(), "db2")
	db1 := openTestDB(t, dir1)
	defer func() { _ = db1.Close() }()
	db2 := openTestDB(t, dir2)
	defer func() { _ = db2.Close() }()

	applier1, err := replication.NewStateApplier(db1, replication.Options{Sync: true})
	if err != nil {
		t.Fatalf("NewStateApplier: %v", err)
	}
	wm := replication.Watermark{PartitionID: "p-mismatch", Epoch: 1, Term: 1, Index: 1}
	if _, err := applier1.Apply(ctx, replication.CommandEnvelope{
		Version:   replication.EnvelopeVersionV1,
		Watermark: wm,
	}, func(batch treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
		return nil, batch.Set([]byte("k1"), []byte("v1"))
	}); err != nil {
		t.Fatalf("Apply: %v", err)
	}

	backend := objstore.NewMemoryBackend()
	_, _, err = replication.ExportSnapshotCut(ctx, db1, dir2, backend, "mismatch/p", wm, replication.SnapshotCutOptions{
		PublishOpts: objstore.PublishOptions{SnapshotID: "cut-mismatch"},
		Applier:     applier1,
	})
	if err == nil || !strings.Contains(err.Error(), "does not match open DB directory") {
		t.Fatalf("ExportSnapshotCut(db1, dir2) err=%v, want directory mismatch error", err)
	}
	if _, getErr := backend.Get(ctx, "mismatch/p/"+objstore.DefaultManifestFileName); !errors.Is(getErr, objstore.ErrNotFound) {
		t.Fatalf("manifest should not be published on dbDir mismatch: getErr=%v", getErr)
	}
}

func TestExportSnapshotCutWithoutApplierDetectsConcurrentWatermarkAdvance(t *testing.T) {
	ctx := context.Background()
	srcDir := filepath.Join(t.TempDir(), "src")
	srcDB := openTestDB(t, srcDir)
	defer func() { _ = srcDB.Close() }()

	applier, err := replication.NewStateApplier(srcDB, replication.Options{Sync: true})
	if err != nil {
		t.Fatalf("NewStateApplier: %v", err)
	}

	wm1 := replication.Watermark{PartitionID: "p-race", Epoch: 1, Term: 1, Index: 1}
	if _, err := applier.Apply(ctx, replication.CommandEnvelope{
		Version:   replication.EnvelopeVersionV1,
		Watermark: wm1,
	}, func(batch treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
		return nil, batch.Set([]byte("k1"), []byte("v1"))
	}); err != nil {
		t.Fatalf("Apply(wm1): %v", err)
	}

	var once sync.Once
	var applyErr error
	backend := &hookConditionalBackend{
		MemoryBackend: objstore.NewMemoryBackend(),
		onPut: func(_ context.Context, key string) {
			if strings.HasSuffix(key, "meta.tar.zst") {
				once.Do(func() {
					_, applyErr = applier.Apply(ctx, replication.CommandEnvelope{
						Version:   replication.EnvelopeVersionV1,
						Watermark: replication.Watermark{PartitionID: "p-race", Epoch: 1, Term: 1, Index: 2},
					}, func(batch treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
						return nil, batch.Set([]byte("k2"), []byte("v2"))
					})
				})
			}
		},
	}

	// opts.Applier is nil, so staging is not serialized against Apply; the post-stage
	// watermark re-check MUST fail closed with ErrWatermarkMismatch and NOT publish manifest.json.
	_, _, err = replication.ExportSnapshotCut(ctx, srcDB, srcDir, backend, "race/p", wm1, replication.SnapshotCutOptions{
		PublishOpts: objstore.PublishOptions{SnapshotID: "cut-race"},
	})
	if applyErr != nil {
		t.Fatalf("concurrent Apply during staging failed: %v", applyErr)
	}
	if !errors.Is(err, replication.ErrWatermarkMismatch) {
		t.Fatalf("ExportSnapshotCut(Applier=nil with concurrent advance) err=%v, want ErrWatermarkMismatch", err)
	}
	if _, getErr := backend.Get(ctx, "race/p/"+objstore.DefaultManifestFileName); !errors.Is(getErr, objstore.ErrNotFound) {
		t.Fatalf("pointer manifest published despite concurrent watermark advance: getErr=%v", getErr)
	}
}

func TestExportSnapshotCutReusedSnapshotIDWithStaleETagPreservesOriginalArchive(t *testing.T) {
	ctx := context.Background()
	srcDir := filepath.Join(t.TempDir(), "src")
	srcDB := openTestDB(t, srcDir)
	defer func() { _ = srcDB.Close() }()

	applier, err := replication.NewStateApplier(srcDB, replication.Options{Sync: true})
	if err != nil {
		t.Fatalf("NewStateApplier: %v", err)
	}

	wm1 := replication.Watermark{PartitionID: "p-reuse", Epoch: 1, Term: 1, Index: 1}
	payload1 := bytes.Repeat([]byte("orig-cut-1-"), 32)
	if _, err := applier.Apply(ctx, replication.CommandEnvelope{
		Version:        replication.EnvelopeVersionV1,
		Watermark:      wm1,
		IdempotencyKey: "cmd-1",
		Payload:        payload1,
	}, func(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
		return []byte("resp-1"), batch.Set([]byte("user/k1"), env.Payload)
	}); err != nil {
		t.Fatalf("Apply wm1: %v", err)
	}

	backend := objstore.NewMemoryBackend()
	const prefix = "cluster/reuse"
	_, etag1, err := replication.ExportSnapshotCut(ctx, srcDB, srcDir, backend, prefix, wm1, replication.SnapshotCutOptions{
		PublishOpts: objstore.PublishOptions{SnapshotID: "cut-1"},
		Applier:     applier,
	})
	if err != nil {
		t.Fatalf("ExportSnapshotCut(cut-1): %v", err)
	}

	// Advance DB to wm2 and attempt to export reusing SnapshotID "cut-1" with a stale ETag.
	wm2 := replication.Watermark{PartitionID: "p-reuse", Epoch: 1, Term: 1, Index: 2}
	if _, err := applier.Apply(ctx, replication.CommandEnvelope{
		Version:   replication.EnvelopeVersionV1,
		Watermark: wm2,
	}, func(batch treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
		return nil, batch.Set([]byte("user/k2"), []byte("newer-must-not-corrupt-cut-1"))
	}); err != nil {
		t.Fatalf("Apply wm2: %v", err)
	}

	_, _, err = replication.ExportSnapshotCut(ctx, srcDB, srcDir, backend, prefix, wm2, replication.SnapshotCutOptions{
		ExpectedETag: `"stale-etag"`,
		PublishOpts:  objstore.PublishOptions{SnapshotID: "cut-1"},
		Applier:      applier,
	})
	if !errors.Is(err, objstore.ErrPreconditionFailed) {
		t.Fatalf("reused SnapshotID with different archive err=%v, want ErrPreconditionFailed", err)
	}

	// Original cut-1 archive and manifest MUST remain intact and restorable.
	dstDir := filepath.Join(t.TempDir(), "restored-orig")
	gotManifest, gotWM, gotETag, err := replication.InstallSnapshotCut(ctx, backend, prefix, dstDir)
	if err != nil {
		t.Fatalf("InstallSnapshotCut after rejected reuse: %v", err)
	}
	if gotManifest.SnapshotID != "cut-1" || gotWM != wm1 || gotETag != etag1 {
		t.Fatalf("restored mismatch: snap=%q wm=%+v etag=%q (want cut-1, %+v, %q)", gotManifest.SnapshotID, gotWM, gotETag, wm1, etag1)
	}
	dstDB := openTestDB(t, dstDir)
	defer func() { _ = dstDB.Close() }()
	if got1, err := dstDB.Get([]byte("user/k1")); err != nil || !bytes.Equal(got1, payload1) {
		t.Fatalf("user/k1 mismatch: len=%d err=%v", len(got1), err)
	}
	if got2, err := dstDB.Get([]byte("user/k2")); err != nil || len(got2) != 0 {
		t.Fatalf("user/k2 unexpectedly present in original cut-1: val=%q err=%v", got2, err)
	}
}

func TestExportAndInstallSnapshotCutViaSymlinkDBDir(t *testing.T) {
	ctx := context.Background()
	base := t.TempDir()
	realDir := filepath.Join(base, "real-db")
	linkDir := filepath.Join(base, "link-db")

	srcDB := openTestDB(t, realDir)
	defer func() { _ = srcDB.Close() }()

	if err := os.Symlink(realDir, linkDir); err != nil {
		t.Fatalf("os.Symlink(%q -> %q): %v", linkDir, realDir, err)
	}

	applier, err := replication.NewStateApplier(srcDB, replication.Options{Sync: true})
	if err != nil {
		t.Fatalf("NewStateApplier: %v", err)
	}
	wm := replication.Watermark{PartitionID: "p-symlink", Epoch: 1, Term: 2, Index: 5}
	payload := bytes.Repeat([]byte("symlink-data-"), 32)
	if _, err := applier.Apply(ctx, replication.CommandEnvelope{
		Version:        replication.EnvelopeVersionV1,
		Watermark:      wm,
		IdempotencyKey: "sym-5",
		Payload:        payload,
	}, func(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
		return []byte("sym-resp"), batch.Set([]byte("user/sym"), env.Payload)
	}); err != nil {
		t.Fatalf("Apply: %v", err)
	}

	backend := objstore.NewMemoryBackend()
	const prefix = "cluster/symlink"
	m, etag, err := replication.ExportSnapshotCut(ctx, srcDB, linkDir, backend, prefix, wm, replication.SnapshotCutOptions{
		PublishOpts: objstore.PublishOptions{SnapshotID: "cut-symlink-1"},
		Applier:     applier,
	})
	if err != nil {
		t.Fatalf("ExportSnapshotCut via symlink: %v", err)
	}
	if m.MetaBytes == 0 || etag == "" {
		t.Fatalf("unexpected symlink export manifest=%+v etag=%q", m, etag)
	}

	dstDir := filepath.Join(t.TempDir(), "restored-symlink")
	_, gotWM, gotETag, err := replication.InstallSnapshotCut(ctx, backend, prefix, dstDir)
	if err != nil {
		t.Fatalf("InstallSnapshotCut(symlink export): %v", err)
	}
	if gotWM != wm || gotETag != etag {
		t.Fatalf("restored mismatch: wm=%+v etag=%q (want %+v, %q)", gotWM, gotETag, wm, etag)
	}
	dstDB := openTestDB(t, dstDir)
	defer func() { _ = dstDB.Close() }()
	if gotVal, err := dstDB.Get([]byte("user/sym")); err != nil || !bytes.Equal(gotVal, payload) {
		t.Fatalf("restored user/sym mismatch: len=%d err=%v", len(gotVal), err)
	}
}

func TestInstallSnapshotCutRejectsForgedManifestWatermark(t *testing.T) {
	ctx := context.Background()
	srcDir := filepath.Join(t.TempDir(), "src")
	srcDB := openTestDB(t, srcDir)
	defer func() { _ = srcDB.Close() }()

	applier, err := replication.NewStateApplier(srcDB, replication.Options{Sync: true})
	if err != nil {
		t.Fatalf("NewStateApplier: %v", err)
	}

	// Real DB state is at Index 10.
	realWM := replication.Watermark{PartitionID: "p-forged", Epoch: 1, Term: 2, Index: 10}
	if _, err := applier.Apply(ctx, replication.CommandEnvelope{
		Version:   replication.EnvelopeVersionV1,
		Watermark: realWM,
	}, func(batch treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
		return nil, batch.Set([]byte("user/k"), []byte("v10"))
	}); err != nil {
		t.Fatalf("Apply(realWM): %v", err)
	}

	// Publish a forged manifest claiming ConsensusIndex = 20 for the Index 10 DB.
	backend := objstore.NewMemoryBackend()
	const prefix = "cluster/forged"
	forgedManifest, err := objstore.StageSnapshot(ctx, srcDB, srcDir, backend, prefix, objstore.PublishOptions{
		SnapshotID:     "cut-forged",
		PartitionID:    realWM.PartitionID,
		ConsensusEpoch: realWM.Epoch,
		ConsensusTerm:  realWM.Term,
		ConsensusIndex: 20, // forged!
	})
	if err != nil {
		t.Fatalf("StageSnapshot(forged): %v", err)
	}
	if _, err := objstore.PublishManifestConditional(ctx, backend, prefix, forgedManifest, ""); err != nil {
		t.Fatalf("PublishManifestConditional(forged): %v", err)
	}

	// 1. Missing dstDir must fail with ErrWatermarkMismatch, leave dstDir absent, and leak zero staging dirs.
	parent := t.TempDir()
	dstDir := filepath.Join(parent, "forged-dst")
	if _, _, _, err := replication.InstallSnapshotCut(ctx, backend, prefix, dstDir); !errors.Is(err, replication.ErrWatermarkMismatch) {
		t.Fatalf("InstallSnapshotCut(forged) err=%v, want ErrWatermarkMismatch", err)
	}
	if _, statErr := os.Stat(dstDir); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("dstDir should not exist after forged manifest rejection: statErr=%v", statErr)
	}
	if entries, err := os.ReadDir(parent); err != nil || len(entries) != 0 {
		t.Fatalf("expected zero leaked staging entries in parent, got len=%d err=%v", len(entries), err)
	}

	// 2. Pre-existing empty dstDir must remain untouched.
	preExisting := filepath.Join(t.TempDir(), "forged-empty")
	if err := os.MkdirAll(preExisting, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if _, _, _, err := replication.InstallSnapshotCut(ctx, backend, prefix, preExisting); !errors.Is(err, replication.ErrWatermarkMismatch) {
		t.Fatalf("InstallSnapshotCut(forged, preExisting) err=%v, want ErrWatermarkMismatch", err)
	}
	if info, statErr := os.Stat(preExisting); statErr != nil || !info.IsDir() {
		t.Fatalf("pre-existing empty dstDir should remain untouched: info=%v err=%v", info, statErr)
	}

	// 3. Custom KeyPrefix round-trip via InstallSnapshotCutWithPrefix succeeds when prefix matches
	// and rejects with ErrWatermarkMismatch under default InstallSnapshotCut.
	customPrefix := "custom_repl/"
	customApplier, err := replication.NewStateApplier(srcDB, replication.Options{KeyPrefix: customPrefix, Sync: true})
	if err != nil {
		t.Fatalf("NewStateApplier(custom): %v", err)
	}
	customWM := replication.Watermark{PartitionID: "p-custom", Epoch: 1, Term: 1, Index: 3}
	if _, err := customApplier.Apply(ctx, replication.CommandEnvelope{
		Version:   replication.EnvelopeVersionV1,
		Watermark: customWM,
	}, func(batch treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
		return nil, batch.Set([]byte("user/custom"), []byte("ok"))
	}); err != nil {
		t.Fatalf("Apply(custom): %v", err)
	}
	const customObjPrefix = "cluster/custom-prefix"
	if _, _, err := replication.ExportSnapshotCut(ctx, srcDB, srcDir, backend, customObjPrefix, customWM, replication.SnapshotCutOptions{
		PublishOpts: objstore.PublishOptions{SnapshotID: "cut-custom"},
		Applier:     customApplier,
	}); err != nil {
		t.Fatalf("ExportSnapshotCut(custom): %v", err)
	}
	if _, _, _, err := replication.InstallSnapshotCut(ctx, backend, customObjPrefix, filepath.Join(t.TempDir(), "wrong-prefix")); !errors.Is(err, replication.ErrWatermarkMismatch) {
		t.Fatalf("InstallSnapshotCut(default prefix on custom-prefix cut) err=%v, want ErrWatermarkMismatch", err)
	}
	customDst := filepath.Join(t.TempDir(), "custom-dst")
	_, gotCustomWM, _, err := replication.InstallSnapshotCutWithPrefix(ctx, backend, customObjPrefix, customDst, customPrefix)
	if err != nil || gotCustomWM != customWM {
		t.Fatalf("InstallSnapshotCutWithPrefix: wm=%+v err=%v, want %+v", gotCustomWM, err, customWM)
	}
}

func TestExportSnapshotCutNonConditionalExpectedETagFailsBeforeStagingAndPreservesArchive(t *testing.T) {
	ctx := context.Background()
	srcDir := filepath.Join(t.TempDir(), "src")
	srcDB := openTestDB(t, srcDir)
	defer func() { _ = srcDB.Close() }()

	applier, err := replication.NewStateApplier(srcDB, replication.Options{Sync: true})
	if err != nil {
		t.Fatalf("NewStateApplier: %v", err)
	}
	wm1 := replication.Watermark{PartitionID: "p-noncond", Epoch: 1, Term: 1, Index: 1}
	if _, err := applier.Apply(ctx, replication.CommandEnvelope{
		Version:   replication.EnvelopeVersionV1,
		Watermark: wm1,
	}, func(batch treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
		return nil, batch.Set([]byte("user/k1"), []byte("v1"))
	}); err != nil {
		t.Fatalf("Apply(wm1): %v", err)
	}

	mem := objstore.NewMemoryBackend()
	plain := &plainNonConditionalBackend{inner: mem}
	const prefix = "cluster/noncond-etag"

	if _, _, err := replication.ExportSnapshotCut(ctx, srcDB, srcDir, plain, prefix, wm1, replication.SnapshotCutOptions{
		PublishOpts: objstore.PublishOptions{SnapshotID: "cut-1"},
		Applier:     applier,
	}); err != nil {
		t.Fatalf("ExportSnapshotCut(1): %v", err)
	}

	wm2 := replication.Watermark{PartitionID: "p-noncond", Epoch: 1, Term: 1, Index: 2}
	if _, err := applier.Apply(ctx, replication.CommandEnvelope{
		Version:   replication.EnvelopeVersionV1,
		Watermark: wm2,
	}, func(batch treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
		return nil, batch.Set([]byte("user/k2"), []byte("v2"))
	}); err != nil {
		t.Fatalf("Apply(wm2): %v", err)
	}

	// Reusing cut-1 with ExpectedETag on a non-conditional backend must fail fast
	// with ErrUnsupported BEFORE staging and preserve the published archive.
	_, _, err = replication.ExportSnapshotCut(ctx, srcDB, srcDir, plain, prefix, wm2, replication.SnapshotCutOptions{
		PublishOpts:  objstore.PublishOptions{SnapshotID: "cut-1"},
		ExpectedETag: "etag-1",
		Applier:      applier,
	})
	if !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("ExportSnapshotCut(non-cond with ExpectedETag) err=%v, want ErrUnsupported", err)
	}

	// Original published cut-1 must still restore cleanly with exact wm1.
	dstDir := filepath.Join(t.TempDir(), "dst")
	_, gotWM, _, err := replication.InstallSnapshotCut(ctx, plain, prefix, dstDir)
	if err != nil {
		t.Fatalf("InstallSnapshotCut(after rejected ExpectedETag retry): %v", err)
	}
	if gotWM != wm1 {
		t.Fatalf("restored watermark = %+v, want %+v", gotWM, wm1)
	}

	// FailoverBackend wrapping a non-conditional primary must also support
	// repeated unfenced ExportSnapshotCut calls AND InstallSnapshotCut, while
	// still rejecting ExpectedETag before staging.
	failoverMem := objstore.NewMemoryBackend()
	failoverFallback := objstore.NewMemoryBackend()
	failoverNonCond, err := objstore.NewFailoverBackend(
		&plainNonConditionalBackend{inner: failoverMem},
		failoverFallback,
		objstore.FailoverOptions{},
	)
	if err != nil {
		t.Fatalf("NewFailoverBackend: %v", err)
	}
	const foPrefix = "cluster/failover-noncond"
	if _, _, err := replication.ExportSnapshotCut(ctx, srcDB, srcDir, failoverNonCond, foPrefix, wm2, replication.SnapshotCutOptions{
		PublishOpts: objstore.PublishOptions{SnapshotID: "fo-cut-1"},
		Applier:     applier,
	}); err != nil {
		t.Fatalf("ExportSnapshotCut(failover non-cond #1): %v", err)
	}
	wm3 := replication.Watermark{PartitionID: "p-noncond", Epoch: 1, Term: 1, Index: 3}
	if _, err := applier.Apply(ctx, replication.CommandEnvelope{
		Version:   replication.EnvelopeVersionV1,
		Watermark: wm3,
	}, func(batch treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
		return nil, batch.Set([]byte("user/k3"), []byte("v3"))
	}); err != nil {
		t.Fatalf("Apply(wm3): %v", err)
	}
	if _, _, err := replication.ExportSnapshotCut(ctx, srcDB, srcDir, failoverNonCond, foPrefix, wm3, replication.SnapshotCutOptions{
		PublishOpts: objstore.PublishOptions{SnapshotID: "fo-cut-2"},
		Applier:     applier,
	}); err != nil {
		t.Fatalf("ExportSnapshotCut(failover non-cond #2): %v", err)
	}
	if _, _, err := replication.ExportSnapshotCut(ctx, srcDB, srcDir, failoverNonCond, foPrefix, wm3, replication.SnapshotCutOptions{
		PublishOpts:  objstore.PublishOptions{SnapshotID: "fo-cut-3"},
		ExpectedETag: "etag-unsupported",
		Applier:      applier,
	}); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("ExportSnapshotCut(failover non-cond with ExpectedETag) err=%v, want ErrUnsupported", err)
	}
	foDst := filepath.Join(t.TempDir(), "fo-dst")
	_, gotFOWM, gotFOETag, err := replication.InstallSnapshotCut(ctx, failoverNonCond, foPrefix, foDst)
	if err != nil {
		t.Fatalf("InstallSnapshotCut(failover non-cond): %v", err)
	}
	if gotFOWM != wm3 || gotFOETag != "" {
		t.Fatalf("InstallSnapshotCut(failover non-cond) wm=%+v etag=%q, want wm=%+v etag=\"\"", gotFOWM, gotFOETag, wm3)
	}
}

func TestExportSnapshotCut_CanceledReleasesPartitionLock(t *testing.T) {
	ctx := context.Background()
	srcDir := t.TempDir()
	opts := treedb.OptionsForEmbedded(treedb.ProfileCommandWALDurable, srcDir)
	srcDB, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	defer func() { _ = srcDB.Close() }()
	applier, err := replication.NewStateApplier(srcDB, replication.Options{Sync: true})
	if err != nil {
		t.Fatalf("NewStateApplier: %v", err)
	}
	wm := replication.Watermark{PartitionID: "p-cancel", Epoch: 1, Term: 1, Index: 1}
	if _, err := applier.Apply(ctx, replication.CommandEnvelope{
		Version:   replication.EnvelopeVersionV1,
		Watermark: wm,
	}, func(batch treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
		return nil, batch.Set([]byte("user/k1"), []byte("v1"))
	}); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	backend := objstore.NewMemoryBackend()
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, _, err := replication.ExportSnapshotCut(canceledCtx, srcDB, srcDir, backend, "p-cancel", wm, replication.SnapshotCutOptions{
		Applier: applier,
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	// Partition lock MUST be released so a subsequent export succeeds immediately.
	if _, _, err := replication.ExportSnapshotCut(ctx, srcDB, srcDir, backend, "p-cancel", wm, replication.SnapshotCutOptions{
		PublishOpts: objstore.PublishOptions{SnapshotID: "after-cancel"},
		Applier:     applier,
	}); err != nil {
		t.Fatalf("expected subsequent ExportSnapshotCut to succeed after canceled call released lock, got %v", err)
	}
}

func TestExportSnapshotCutRejectsReplacedDBDirAtSamePath(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("renaming open database directory is not supported on Windows")
	}
	ctx := context.Background()
	base := t.TempDir()
	dir1 := filepath.Join(base, "db1")
	dir2 := filepath.Join(base, "db2")
	moved1 := filepath.Join(base, "db1-moved")

	db1, err := treedb.Open(treedb.OptionsForEmbedded(treedb.ProfileCommandWALDurable, dir1))
	if err != nil {
		t.Fatalf("treedb.Open(dir1): %v", err)
	}
	defer func() {
		_ = db1.Close()
		_ = os.RemoveAll(moved1)
	}()
	applier, err := replication.NewStateApplier(db1, replication.Options{Sync: true})
	if err != nil {
		t.Fatalf("NewStateApplier: %v", err)
	}
	wm := replication.Watermark{PartitionID: "p-replaced", Epoch: 1, Term: 1, Index: 1}
	if _, err := applier.Apply(ctx, replication.CommandEnvelope{
		Version:   replication.EnvelopeVersionV1,
		Watermark: wm,
	}, func(batch treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
		return nil, batch.Set([]byte("user/k1"), []byte("v1"))
	}); err != nil {
		t.Fatalf("Apply: %v", err)
	}

	db2, err := treedb.Open(treedb.OptionsForEmbedded(treedb.ProfileCommandWALDurable, dir2))
	if err != nil {
		t.Fatalf("treedb.Open(dir2): %v", err)
	}
	if err := db2.SetSync([]byte("user/k2"), []byte("v2")); err != nil {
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
	_, _, err = replication.ExportSnapshotCut(ctx, db1, dir1, backend, "p-replaced", wm, replication.SnapshotCutOptions{
		PublishOpts: objstore.PublishOptions{SnapshotID: "cut-replaced"},
		Applier:     applier,
	})
	if err == nil {
		t.Fatal("expected ExportSnapshotCut to reject replaced DB directory at same path")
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

type transparentHideConditionalBackend struct {
	inner objstore.Backend
}

func (w *transparentHideConditionalBackend) UnwrapTransparentBackend() objstore.Backend {
	return w.inner
}
func (w *transparentHideConditionalBackend) Put(ctx context.Context, key string, data []byte, contentType string) error {
	return w.inner.Put(ctx, key, data, contentType)
}
func (w *transparentHideConditionalBackend) Get(ctx context.Context, key string) ([]byte, error) {
	return w.inner.Get(ctx, key)
}
func (w *transparentHideConditionalBackend) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	return w.inner.GetRange(ctx, key, offset, length)
}
func (w *transparentHideConditionalBackend) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	return w.inner.Stat(ctx, key)
}

func TestExportSnapshotCut_TransparentWrapperHidingConditionalFailsClosed(t *testing.T) {
	ctx := context.Background()
	srcDir := t.TempDir()
	srcDB, err := treedb.Open(treedb.OptionsForEmbedded(treedb.ProfileCommandWALDurable, srcDir))
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	defer func() { _ = srcDB.Close() }()
	applier, err := replication.NewStateApplier(srcDB, replication.Options{Sync: true})
	if err != nil {
		t.Fatalf("NewStateApplier: %v", err)
	}

	wm1 := replication.Watermark{PartitionID: "p-hide-cond", Epoch: 1, Term: 1, Index: 1}
	if _, err := applier.Apply(ctx, replication.CommandEnvelope{
		Version:   replication.EnvelopeVersionV1,
		Watermark: wm1,
	}, func(batch treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
		return nil, batch.Set([]byte("user/k1"), []byte("v1"))
	}); err != nil {
		t.Fatalf("Apply(wm1): %v", err)
	}

	mem := objstore.NewMemoryBackend()
	prefix := "p-hide-cond"
	if _, _, err := replication.ExportSnapshotCut(ctx, srcDB, srcDir, mem, prefix, wm1, replication.SnapshotCutOptions{
		PublishOpts: objstore.PublishOptions{SnapshotID: "cut-seed"},
		Applier:     applier,
	}); err != nil {
		t.Fatalf("seed ExportSnapshotCut: %v", err)
	}
	beforePtr, err := mem.Get(ctx, prefix+"/"+objstore.DefaultManifestFileName)
	if err != nil {
		t.Fatalf("Get seed pointer: %v", err)
	}
	beforePage, err := mem.List(ctx, "", "", 0)
	if err != nil {
		t.Fatalf("List before: %v", err)
	}

	wm2 := replication.Watermark{PartitionID: "p-hide-cond", Epoch: 1, Term: 1, Index: 2}
	if _, err := applier.Apply(ctx, replication.CommandEnvelope{
		Version:   replication.EnvelopeVersionV1,
		Watermark: wm2,
	}, func(batch treedb.Batch, _ replication.CommandEnvelope) ([]byte, error) {
		return nil, batch.Set([]byte("user/k2"), []byte("v2"))
	}); err != nil {
		t.Fatalf("Apply(wm2): %v", err)
	}

	hidden := &transparentHideConditionalBackend{inner: mem}
	if objstore.SupportsConditional(hidden) {
		t.Fatalf("expected SupportsConditional(hidden) == false")
	}
	if !objstore.SupportsConditionalThroughTransparent(hidden) {
		t.Fatalf("expected SupportsConditionalThroughTransparent(hidden) == true")
	}
	// Even with empty ExpectedETag, ExportSnapshotCut must fail closed before
	// staging when a transparent wrapper hides ConditionalBackend over a
	// conditional store.
	if _, _, err := replication.ExportSnapshotCut(ctx, srcDB, srcDir, hidden, prefix, wm2, replication.SnapshotCutOptions{
		PublishOpts: objstore.PublishOptions{SnapshotID: "cut-hidden-should-fail"},
		Applier:     applier,
	}); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("ExportSnapshotCut(hidden conditional) err=%v, want errors.ErrUnsupported", err)
	}

	afterPtr, err := mem.Get(ctx, prefix+"/"+objstore.DefaultManifestFileName)
	if err != nil {
		t.Fatalf("Get after pointer: %v", err)
	}
	if string(afterPtr) != string(beforePtr) {
		t.Fatalf("pointer manifest changed after failed ExportSnapshotCut")
	}
	afterPage, err := mem.List(ctx, "", "", 0)
	if err != nil {
		t.Fatalf("List after: %v", err)
	}
	if len(afterPage.Objects) != len(beforePage.Objects) {
		t.Fatalf("expected 0 newly staged objects on fail-closed ExportSnapshotCut, before=%d after=%d", len(beforePage.Objects), len(afterPage.Objects))
	}
}
