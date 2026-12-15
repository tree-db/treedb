package replication_test

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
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

	// Unwatermarked plain objstore snapshot must be rejected by InstallSnapshotCut.
	unwmBackend := objstore.NewMemoryBackend()
	if _, err := objstore.PublishSnapshot(ctx, srcDB, srcDir, unwmBackend, "unwm/p", objstore.PublishOptions{
		SnapshotID: "no-wm",
	}); err != nil {
		t.Fatalf("PublishSnapshot: %v", err)
	}
	dstDir := filepath.Join(t.TempDir(), "unwm-dst")
	if _, _, _, err := replication.InstallSnapshotCut(ctx, unwmBackend, "unwm/p", dstDir); !errors.Is(err, replication.ErrInvalidWatermark) {
		t.Fatalf("InstallSnapshotCut(unwatermarked): err=%v, want ErrInvalidWatermark", err)
	}
}
