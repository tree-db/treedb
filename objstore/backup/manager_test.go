package backup

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/objstore"
	"treedb.dev/objstore/meter"
)

type uploadTracker struct {
	mu       sync.Mutex
	putKeys  []string
	failOnce atomic.Bool
	failErr  error
}

func (u *uploadTracker) reset() {
	u.mu.Lock()
	u.putKeys = nil
	u.mu.Unlock()
}

func (u *uploadTracker) record(key string) {
	u.mu.Lock()
	u.putKeys = append(u.putKeys, key)
	u.mu.Unlock()
}

func (u *uploadTracker) segmentUploads() []string {
	u.mu.Lock()
	defer u.mu.Unlock()
	var out []string
	for _, k := range u.putKeys {
		if strings.Contains(k, "/objects/") || strings.HasPrefix(k, "objects/") {
			out = append(out, k)
		}
	}
	return out
}

func (u *uploadTracker) maybeFail() error {
	if u.failOnce.CompareAndSwap(true, false) {
		return u.failErr
	}
	return nil
}

type trackingFullBackend struct {
	inner   *objstore.FSBackend
	tracker *uploadTracker
}

var (
	_ objstore.Backend              = (*trackingFullBackend)(nil)
	_ objstore.VerifiedRangeBackend = (*trackingFullBackend)(nil)
	_ objstore.GetWithETagBackend   = (*trackingFullBackend)(nil)
	_ objstore.ListBackend          = (*trackingFullBackend)(nil)
	_ objstore.DeleteBackend        = (*trackingFullBackend)(nil)
	_ objstore.ConditionalBackend   = (*trackingFullBackend)(nil)
	_ objstore.StreamingPutBackend  = (*trackingFullBackend)(nil)
)

func (b *trackingFullBackend) Put(ctx context.Context, key string, data []byte, contentType string) error {
	if err := b.tracker.maybeFail(); err != nil {
		return err
	}
	b.tracker.record(key)
	return b.inner.Put(ctx, key, data, contentType)
}
func (b *trackingFullBackend) Get(ctx context.Context, key string) ([]byte, error) {
	return b.inner.Get(ctx, key)
}
func (b *trackingFullBackend) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	return b.inner.GetRange(ctx, key, offset, length)
}
func (b *trackingFullBackend) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	return b.inner.Stat(ctx, key)
}
func (b *trackingFullBackend) GetRangeVerified(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	return b.inner.GetRangeVerified(ctx, key, offset, length, expectedSize, expectedETag)
}
func (b *trackingFullBackend) GetWithETag(ctx context.Context, key string) ([]byte, string, error) {
	return b.inner.GetWithETag(ctx, key)
}
func (b *trackingFullBackend) List(ctx context.Context, prefix, cursor string, maxKeys int) (objstore.ListPage, error) {
	return b.inner.List(ctx, prefix, cursor, maxKeys)
}
func (b *trackingFullBackend) Delete(ctx context.Context, key string) error {
	return b.inner.Delete(ctx, key)
}
func (b *trackingFullBackend) PutIfAbsent(ctx context.Context, key string, data []byte, contentType string) (string, error) {
	if err := b.tracker.maybeFail(); err != nil {
		return "", err
	}
	etag, err := b.inner.PutIfAbsent(ctx, key, data, contentType)
	if err == nil {
		b.tracker.record(key)
	}
	return etag, err
}
func (b *trackingFullBackend) PutIfMatch(ctx context.Context, key string, data []byte, contentType, expectedETag string) (string, error) {
	if err := b.tracker.maybeFail(); err != nil {
		return "", err
	}
	etag, err := b.inner.PutIfMatch(ctx, key, data, contentType, expectedETag)
	if err == nil {
		b.tracker.record(key)
	}
	return etag, err
}
func (b *trackingFullBackend) PutReader(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	if err := b.tracker.maybeFail(); err != nil {
		return "", err
	}
	etag, err := b.inner.PutReader(ctx, key, r, size, contentType)
	if err == nil {
		b.tracker.record(key)
	}
	return etag, err
}

// noCondBackend omits ConditionalBackend so supportsGC returns false.
type noCondBackend struct {
	inner *objstore.FSBackend
}

func (b *noCondBackend) Put(ctx context.Context, key string, data []byte, contentType string) error {
	return b.inner.Put(ctx, key, data, contentType)
}
func (b *noCondBackend) Get(ctx context.Context, key string) ([]byte, error) {
	return b.inner.Get(ctx, key)
}
func (b *noCondBackend) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	return b.inner.GetRange(ctx, key, offset, length)
}
func (b *noCondBackend) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	return b.inner.Stat(ctx, key)
}
func (b *noCondBackend) List(ctx context.Context, prefix, cursor string, maxKeys int) (objstore.ListPage, error) {
	return b.inner.List(ctx, prefix, cursor, maxKeys)
}
func (b *noCondBackend) Delete(ctx context.Context, key string) error {
	return b.inner.Delete(ctx, key)
}
func (b *noCondBackend) GetWithETag(ctx context.Context, key string) ([]byte, string, error) {
	return b.inner.GetWithETag(ctx, key)
}

func openTestDB(t *testing.T) (*treedb.DB, string) {
	t.Helper()
	dbDir := t.TempDir()
	opts := treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, dbDir)
	d, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open: %v", err)
	}
	t.Cleanup(func() { _ = d.Close() })
	return d, dbDir
}

func writeWaveAndCheckpoint(t *testing.T, d *treedb.DB, wave string, count int) {
	t.Helper()
	batch := d.NewBatch()
	defer func() { _ = batch.Close() }()
	val := bytes.Repeat([]byte(wave+"-"), 128)
	for i := 0; i < count; i++ {
		key := fmt.Sprintf("k/%s/%05d", wave, i)
		if err := batch.Set([]byte(key), val); err != nil {
			t.Fatalf("batch.Set: %v", err)
		}
	}
	if err := batch.WriteSync(); err != nil {
		t.Fatalf("batch.WriteSync: %v", err)
	}
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("d.Checkpoint: %v", err)
	}
}

func newMeteredFS(t *testing.T) (objstore.Backend, *meter.MeteredBackend, *uploadTracker, *objstore.FSBackend) {
	t.Helper()
	fs, err := objstore.NewFSBackend(t.TempDir())
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	tracker := &uploadTracker{}
	wrapped, mb := meter.WrapBackend(&trackingFullBackend{inner: fs, tracker: tracker}, meter.Meta{
		Provider: ProviderS3,
		Region:   DefaultS3Region,
		Bucket:   "test-bucket",
	})
	return wrapped, mb, tracker, fs
}

func TestNewManager_Validation(t *testing.T) {
	mem := objstore.NewMemoryBackend()
	if _, err := NewManager(Options{}); err == nil {
		t.Fatalf("expected error for nil backend")
	}
	if _, err := NewManager(Options{Backend: mem, BasePrefix: "/abs"}); err == nil {
		t.Fatalf("expected error for leading slash base prefix")
	}
	if _, err := NewManager(Options{Backend: mem, BasePrefix: "a/../b"}); err == nil {
		t.Fatalf("expected error for '..' base prefix")
	}
	if _, err := NewManager(Options{Backend: mem, BasePrefix: `a\b`}); err == nil {
		t.Fatalf("expected error for backslash base prefix")
	}
	if _, err := NewManager(Options{Backend: mem, KeepRecentSnapshots: -1}); err == nil {
		t.Fatalf("expected error for negative KeepRecentSnapshots")
	}
	if _, err := NewManager(Options{Backend: mem, MinObjectAge: -time.Second}); err == nil {
		t.Fatalf("expected error for negative MinObjectAge")
	}
	if _, err := NewManager(Options{Backend: mem, MaxTargetsPerRun: -1}); err == nil {
		t.Fatalf("expected error for negative MaxTargetsPerRun")
	}
	if _, err := NewManager(Options{Backend: mem, UploadConcurrency: -1}); err == nil {
		t.Fatalf("expected error for negative UploadConcurrency")
	}
	if _, err := NewManager(Options{Backend: mem, StagingMaxBytes: -1}); err == nil {
		t.Fatalf("expected error for negative StagingMaxBytes")
	}
}

func TestManager_TargetValidation(t *testing.T) {
	ctx := context.Background()
	mem := objstore.NewMemoryBackend()

	cases := []struct {
		name    string
		targets []Target
	}{
		{
			name:    "empty_target_name",
			targets: []Target{{Name: "", Prefix: "t1", LocalDir: t.TempDir()}},
		},
		{
			name:    "whitespace_target_name",
			targets: []Target{{Name: "   ", Prefix: "t1", LocalDir: t.TempDir()}},
		},
		{
			name: "duplicate_target_name",
			targets: []Target{
				{Name: "db-a", Prefix: "a", LocalDir: t.TempDir()},
				{Name: " db-a ", Prefix: "b", LocalDir: t.TempDir()},
			},
		},
		{
			name:    "invalid_target_prefix_dotdot",
			targets: []Target{{Name: "db-a", Prefix: "../evil", LocalDir: t.TempDir()}},
		},
		{
			name:    "invalid_target_prefix_leading_slash",
			targets: []Target{{Name: "db-a", Prefix: "/abs", LocalDir: t.TempDir()}},
		},
		{
			name: "colliding_resolved_prefix",
			targets: []Target{
				{Name: "db-a", Prefix: "team/app/", LocalDir: t.TempDir()},
				{Name: "db-b", Prefix: "team/./app", LocalDir: t.TempDir()},
			},
		},
		{
			name: "overlapping_snapshots_namespace",
			targets: []Target{
				{Name: "parent", Prefix: "team", LocalDir: t.TempDir()},
				{Name: "child", Prefix: "team/snapshots/sub", LocalDir: t.TempDir()},
			},
		},
		{
			name: "overlapping_objects_namespace",
			targets: []Target{
				{Name: "parent", Prefix: "team", LocalDir: t.TempDir()},
				{Name: "child", Prefix: "team/objects", LocalDir: t.TempDir()},
			},
		},
		{
			name: "overlapping_objects_sha_namespace",
			targets: []Target{
				{Name: "parent", Prefix: "team", LocalDir: t.TempDir()},
				{Name: "child", Prefix: "team/objects/ab/ab" + strings.Repeat("0", 62), LocalDir: t.TempDir()},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mgr, err := NewManager(Options{
				Backend:    mem,
				BasePrefix: "cluster",
				TargetsFn:  func() []Target { return tc.targets },
			})
			if err != nil {
				t.Fatalf("NewManager: %v", err)
			}
			if _, err := mgr.RunOnce(ctx, ""); err == nil {
				t.Fatalf("RunOnce(%s): expected validation error, got nil", tc.name)
			}
		})
	}
}

func TestManager_LifecycleConcurrencyAndStopCleanup(t *testing.T) {
	ctx := context.Background()
	mem := objstore.NewMemoryBackend()
	_, dbDir := openTestDB(t)

	entered := make(chan struct{})
	release := make(chan struct{})
	var cleaned atomic.Bool

	mgr, err := NewManager(Options{
		Backend:    mem,
		BasePrefix: "cluster",
		Interval:   time.Hour,
		TargetsFn: func() []Target {
			return []Target{{
				Name:     "db-1",
				Prefix:   "db-1",
				LocalDir: dbDir,
				StageDir: func(sctx context.Context) (string, func(), error) {
					close(entered)
					select {
					case <-release:
					case <-sctx.Done():
						return "", func() { cleaned.Store(true) }, sctx.Err()
					}
					return dbDir, func() { cleaned.Store(true) }, nil
				},
			}}
		},
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	// Start is idempotent.
	mgr.Start(ctx)
	mgr.Start(ctx)

	firstDone := make(chan error, 1)
	go func() {
		_, rerr := mgr.RunOnce(ctx, "")
		firstDone <- rerr
	}()

	<-entered

	// Overlapping RunOnce returns ErrRunInProgress without blocking.
	if _, err := mgr.RunOnce(ctx, ""); !errors.Is(err, ErrRunInProgress) {
		t.Fatalf("overlapping RunOnce err=%v, want ErrRunInProgress", err)
	}

	// Stop cancels the in-flight run and waits for it to finish cleanly.
	mgr.Stop()
	// Stop is idempotent.
	mgr.Stop()

	if err := <-firstDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("first RunOnce after Stop err=%v, want context.Canceled", err)
	}
	if !cleaned.Load() {
		t.Fatalf("expected StageDir cleanup to run on cancellation")
	}

	// RunOnce after Stop returns ErrManagerStopped.
	if _, err := mgr.RunOnce(ctx, ""); !errors.Is(err, ErrManagerStopped) {
		t.Fatalf("RunOnce after Stop err=%v, want ErrManagerStopped", err)
	}

	// ErrTargetNotFound on unmatched filter.
	mgr2, err := NewManager(Options{
		Backend: mem,
		TargetsFn: func() []Target {
			return []Target{{Name: "alpha", Prefix: "alpha", LocalDir: dbDir}}
		},
	})
	if err != nil {
		t.Fatalf("NewManager mgr2: %v", err)
	}
	if _, err := mgr2.RunOnce(ctx, "does-not-exist"); !errors.Is(err, ErrTargetNotFound) {
		t.Fatalf("unmatched target filter err=%v, want ErrTargetNotFound", err)
	}
}

func TestManager_IncrementalBackupGCAndMeterStatus(t *testing.T) {
	ctx := context.Background()
	d, dbDir := openTestDB(t)
	writeWaveAndCheckpoint(t, d, "wave1", 30)

	backend, mb, tracker, _ := newMeteredFS(t)
	mgr, err := NewManager(Options{
		Backend:             backend,
		Meter:               mb,
		BasePrefix:          "prod",
		KeepRecentSnapshots: 1,
		MinObjectAge:        0,
		UploadConcurrency:   2,
		TargetsFn: func() []Target {
			return []Target{{
				Name:     "primary",
				Prefix:   "primary",
				LocalDir: dbDir,
			}}
		},
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	sum1, err := mgr.RunOnce(ctx, "")
	if err != nil {
		t.Fatalf("RunOnce wave1: %v", err)
	}
	if sum1.TargetsRun != 1 || sum1.TargetsOK != 1 || sum1.TargetsFailed != 0 {
		t.Fatalf("unexpected wave1 summary: %+v", sum1)
	}

	// Second run with more data reuses unchanged segments and runs GC cleanly.
	tracker.reset()
	writeWaveAndCheckpoint(t, d, "wave2", 30)
	time.Sleep(1100 * time.Millisecond) // ensure distinct UTC second SnapshotID

	sum2, err := mgr.RunOnce(ctx, "")
	if err != nil {
		t.Fatalf("RunOnce wave2: %v", err)
	}
	if sum2.TargetsOK != 1 || sum2.GCErrors != 0 {
		t.Fatalf("unexpected wave2 summary: %+v", sum2)
	}
	if sum2.Results[0].RunsOK != 2 {
		t.Fatalf("RunsOK=%d, want 2", sum2.Results[0].RunsOK)
	}

	// Status returns deep-copied targets, meter snapshot, and estimated cost.
	st := mgr.Status()
	if !st.Enabled || st.Running || st.BasePrefix != "prod" {
		t.Fatalf("unexpected Status header: %+v", st)
	}
	if len(st.Targets) != 1 || st.Targets[0].Name != "primary" || st.TotalStoredBytes <= 0 {
		t.Fatalf("unexpected Status targets: %+v total=%d", st.Targets, st.TotalStoredBytes)
	}
	if st.Meter == nil || st.EstimatedCost == nil {
		t.Fatalf("expected Meter and EstimatedCost in Status, got meter=%v cost=%v", st.Meter, st.EstimatedCost)
	}
	// Mutating returned Status must not affect Manager internal state.
	st.Targets[0].Name = "mutated"
	st2 := mgr.Status()
	if st2.Targets[0].Name != "primary" {
		t.Fatalf("Status did not deep-copy Targets slice: got %q", st2.Targets[0].Name)
	}

	// Non-GC backend skips GC gracefully without failing backup.
	fs2, err := objstore.NewFSBackend(t.TempDir())
	if err != nil {
		t.Fatalf("NewFSBackend: %v", err)
	}
	var logLines []string
	mgrNoGC, err := NewManager(Options{
		Backend:             &noCondBackend{inner: fs2},
		KeepRecentSnapshots: 1,
		TargetsFn: func() []Target {
			return []Target{{Name: "primary", Prefix: "primary", LocalDir: dbDir}}
		},
		Logf: func(format string, args ...any) {
			logLines = append(logLines, fmt.Sprintf(format, args...))
		},
	})
	if err != nil {
		t.Fatalf("NewManager mgrNoGC: %v", err)
	}
	sumNoGC, err := mgrNoGC.RunOnce(ctx, "")
	if err != nil || sumNoGC.TargetsOK != 1 || sumNoGC.GCErrors != 0 {
		t.Fatalf("non-GC RunOnce: sum=%+v err=%v", sumNoGC, err)
	}
	if len(logLines) != 1 || !strings.Contains(logLines[0], "skipping remote GC") {
		t.Fatalf("expected one GC skip log line, got %v", logLines)
	}
}

func TestManager_LiveDBAutomaticStagingAndSweep(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("live snapshot staging lock sweep tests target unix platforms")
	}
	ctx := context.Background()
	d, dbDir := openTestDB(t)
	writeWaveAndCheckpoint(t, d, "live-wave", 10)

	stagingRoot := filepath.Join(t.TempDir(), "staging")
	if err := os.MkdirAll(stagingRoot, 0o700); err != nil {
		t.Fatalf("MkdirAll stagingRoot: %v", err)
	}

	backend, mb, _, _ := newMeteredFS(t)
	var verifiedDir atomic.Value
	mgr, err := NewManager(Options{
		Backend:     backend,
		Meter:       mb,
		BasePrefix:  "live",
		StagingRoot: stagingRoot,
		TargetsFn: func() []Target {
			return []Target{{
				Name:     "live-db",
				Prefix:   "live-db",
				LocalDir: dbDir,
				LiveDB:   d,
				VerifySnapshot: func(_ context.Context, stagedDir string) error {
					verifiedDir.Store(stagedDir)
					return nil
				},
			}}
		},
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	// Start runs best-effort SweepStaleSnapshotStageDirs even when Interval <= 0.
	mgr.Start(ctx)
	defer mgr.Stop()

	sum, err := mgr.RunOnce(ctx, "")
	if err != nil {
		t.Fatalf("RunOnce live staging: %v", err)
	}
	if sum.TargetsOK != 1 || sum.TargetsFailed != 0 {
		t.Fatalf("unexpected live staging summary: %+v", sum)
	}
	gotDir, _ := verifiedDir.Load().(string)
	if gotDir == "" || !strings.HasPrefix(gotDir, stagingRoot) {
		t.Fatalf("expected VerifySnapshot to run on dir under %q, got %q", stagingRoot, gotDir)
	}
	// Staged directory must be cleaned up after RunOnce returns.
	if _, statErr := os.Stat(gotDir); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("staged dir %q was not cleaned up (stat err=%v)", gotDir, statErr)
	}

	// Exceeding StagingMaxBytes fails closed cleanly without leaking staged dirs.
	mgrTight, err := NewManager(Options{
		Backend:         backend,
		BasePrefix:      "live-tight",
		StagingRoot:     stagingRoot,
		StagingMaxBytes: 1, // 1 byte budget forces ErrStagingBudgetExceeded
		TargetsFn: func() []Target {
			return []Target{{
				Name:     "live-db",
				Prefix:   "live-db",
				LocalDir: dbDir,
				LiveDB:   d,
			}}
		},
	})
	if err != nil {
		t.Fatalf("NewManager mgrTight: %v", err)
	}
	sumTight, err := mgrTight.RunOnce(ctx, "")
	if err != nil {
		t.Fatalf("RunOnce tight budget returned run-level err: %v", err)
	}
	if sumTight.TargetsFailed != 1 || !strings.Contains(sumTight.Results[0].LastError, "max bytes budget") {
		t.Fatalf("expected staging budget failure, got %+v", sumTight)
	}
}

type casRaceBackend struct {
	*objstore.MemoryBackend
	injectConflictOnce atomic.Bool
	conflictKey        string
	putIfMatchCalls    atomic.Int64
}

func (b *casRaceBackend) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return b.MemoryBackend.GetWithETag(ctx, key)
}

func (b *casRaceBackend) PutIfMatch(ctx context.Context, key string, data []byte, contentType, expectedETag string) (string, error) {
	b.putIfMatchCalls.Add(1)
	if key == b.conflictKey && b.injectConflictOnce.CompareAndSwap(true, false) {
		// Simulate a concurrent publisher updating the pointer manifest just
		// before our CAS commit.
		return "", fmt.Errorf("injected concurrent pointer update: %w", objstore.ErrPreconditionFailed)
	}
	return b.MemoryBackend.PutIfMatch(ctx, key, data, contentType, expectedETag)
}

func TestManager_PublishCASRetryAndActiveGCLease(t *testing.T) {
	ctx := context.Background()
	d, dbDir := openTestDB(t)
	writeWaveAndCheckpoint(t, d, "cas-wave", 5)

	t.Run("retries_pointer_cas_conflict_and_succeeds", func(t *testing.T) {
		mem := objstore.NewMemoryBackend()
		rb := &casRaceBackend{
			MemoryBackend: mem,
			conflictKey:   "cluster/db1/" + objstore.DefaultManifestFileName,
		}
		mgr, err := NewManager(Options{
			Backend:    rb,
			BasePrefix: "cluster",
			TargetsFn: func() []Target {
				return []Target{{Name: "db1", Prefix: "db1", LocalDir: dbDir}}
			},
		})
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		// First publish creates the initial pointer manifest.
		if sum, err := mgr.RunOnce(ctx, ""); err != nil || sum.TargetsOK != 1 {
			t.Fatalf("initial RunOnce: sum=%+v err=%v", sum, err)
		}
		// Second publish hits an injected CAS conflict once and recovers on retry.
		rb.injectConflictOnce.Store(true)
		rb.putIfMatchCalls.Store(0)
		if sum, err := mgr.RunOnce(ctx, ""); err != nil || sum.TargetsOK != 1 {
			t.Fatalf("CAS-retry RunOnce: sum=%+v err=%v", sum, err)
		}
		if rb.putIfMatchCalls.Load() < 2 {
			t.Fatalf("expected >= 2 PutIfMatch attempts after CAS conflict, got %d", rb.putIfMatchCalls.Load())
		}
	})

	t.Run("active_remote_gc_lease_fails_fast_before_staging", func(t *testing.T) {
		mem := objstore.NewMemoryBackend()
		ptrKey := "cluster/db-leased/" + objstore.DefaultManifestFileName
		leased := objstore.SnapshotManifest{
			SchemaVersion:       objstore.SnapshotManifestSchemaVersion,
			SnapshotID:          "snap-existing",
			MetaFile:            "snapshots/snap-existing/meta.tar.zst",
			MetaSHA256:          strings.Repeat("a", 64),
			MetaBytes:           10,
			GCLeaseID:           "gc-active-1",
			GCLeaseExpiresAtUTC: time.Now().UTC().Add(5 * time.Minute).Format(time.RFC3339Nano),
		}
		raw, err := json.Marshal(&leased)
		if err != nil {
			t.Fatalf("Marshal: %v", err)
		}
		if err := mem.Put(ctx, ptrKey, raw, "application/json"); err != nil {
			t.Fatalf("seed leased manifest: %v", err)
		}

		var stageCalls atomic.Int64
		mgr, err := NewManager(Options{
			Backend:    mem,
			BasePrefix: "cluster",
			TargetsFn: func() []Target {
				return []Target{{
					Name:     "db-leased",
					Prefix:   "db-leased",
					LocalDir: dbDir,
					StageDir: func(context.Context) (string, func(), error) {
						stageCalls.Add(1)
						return dbDir, nil, nil
					},
				}}
			},
		})
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		sum, err := mgr.RunOnce(ctx, "")
		if err != nil {
			t.Fatalf("RunOnce err=%v", err)
		}
		if sum.TargetsFailed != 1 || !strings.Contains(sum.Results[0].LastError, "garbage collection lease") {
			t.Fatalf("expected active GC lease error, got %+v", sum)
		}
		if stageCalls.Load() != 0 {
			t.Fatalf("expected 0 StageDir calls when active GC lease is held, got %d", stageCalls.Load())
		}
	})
}

func TestManager_MaxTargetsRotationPanicRecoveryAndPrefixLockCleanup(t *testing.T) {
	ctx := context.Background()
	_, db1 := openTestDB(t)
	_, db2 := openTestDB(t)
	_, db3 := openTestDB(t)

	mem := objstore.NewMemoryBackend()
	mgr, err := NewManager(Options{
		Backend:          mem,
		BasePrefix:       "rot",
		MaxTargetsPerRun: 1,
		TargetsFn: func() []Target {
			return []Target{
				{Name: "t1", Prefix: "t1", LocalDir: db1},
				{Name: "t2", Prefix: "t2", LocalDir: db2},
				{Name: "t3", Prefix: "t3", LocalDir: db3},
			}
		},
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	seen := make([]string, 0, 3)
	for i := 0; i < 3; i++ {
		sum, err := mgr.RunOnce(ctx, "")
		if err != nil || sum.TargetsRun != 1 || sum.TargetsOK != 1 {
			t.Fatalf("rotation run %d: sum=%+v err=%v", i, sum, err)
		}
		seen = append(seen, sum.Results[0].Name)
	}
	if strings.Join(seen, ",") != "t1,t2,t3" {
		t.Fatalf("rotation order = %v, want [t1 t2 t3]", seen)
	}

	// Verify per-manager prefixLocks map releases all entries after completion.
	mgr.prefixLocksMu.Lock()
	leaked := len(mgr.prefixLocks)
	mgr.prefixLocksMu.Unlock()
	if leaked != 0 {
		t.Fatalf("expected 0 retained prefixLocks entries, got %d", leaked)
	}

	// Panic inside StageDir is recovered cleanly and increments RunsFailed.
	mgrPanic, err := NewManager(Options{
		Backend: mem,
		TargetsFn: func() []Target {
			return []Target{{
				Name:     "panicker",
				Prefix:   "panicker",
				LocalDir: db1,
				StageDir: func(context.Context) (string, func(), error) {
					panic("boom")
				},
			}}
		},
	})
	if err != nil {
		t.Fatalf("NewManager mgrPanic: %v", err)
	}
	sumP, err := mgrPanic.RunOnce(ctx, "")
	if err != nil {
		t.Fatalf("RunOnce panic returned run-level err: %v", err)
	}
	if sumP.TargetsFailed != 1 || !strings.Contains(sumP.Results[0].LastError, "panic: boom") {
		t.Fatalf("expected recovered panic status, got %+v", sumP)
	}
}

type routedGetWithETagOnlyBackend struct {
	inner       *objstore.MemoryBackend
	routedReads atomic.Int64
	putIfMatch  atomic.Int64
	deletes     atomic.Int64
}

var (
	_ objstore.Backend                  = (*routedGetWithETagOnlyBackend)(nil)
	_ objstore.ConditionalBackend       = (*routedGetWithETagOnlyBackend)(nil)
	_ objstore.ListBackend              = (*routedGetWithETagOnlyBackend)(nil)
	_ objstore.DeleteBackend            = (*routedGetWithETagOnlyBackend)(nil)
	_ objstore.RoutedGetWithETagBackend = (*routedGetWithETagOnlyBackend)(nil)
)

func (b *routedGetWithETagOnlyBackend) Put(ctx context.Context, key string, data []byte, ct string) error {
	return b.inner.Put(ctx, key, data, ct)
}
func (b *routedGetWithETagOnlyBackend) Get(ctx context.Context, key string) ([]byte, error) {
	return b.inner.Get(ctx, key)
}
func (b *routedGetWithETagOnlyBackend) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	return b.inner.GetRange(ctx, key, off, n)
}
func (b *routedGetWithETagOnlyBackend) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	return b.inner.Stat(ctx, key)
}
func (b *routedGetWithETagOnlyBackend) List(ctx context.Context, prefix, cursor string, maxKeys int) (objstore.ListPage, error) {
	return b.inner.List(ctx, prefix, cursor, maxKeys)
}
func (b *routedGetWithETagOnlyBackend) Delete(ctx context.Context, key string) error {
	b.deletes.Add(1)
	return b.inner.Delete(ctx, key)
}
func (b *routedGetWithETagOnlyBackend) PutIfAbsent(ctx context.Context, key string, data []byte, ct string) (string, error) {
	return b.inner.PutIfAbsent(ctx, key, data, ct)
}
func (b *routedGetWithETagOnlyBackend) PutIfMatch(ctx context.Context, key string, data []byte, ct, expectedETag string) (string, error) {
	b.putIfMatch.Add(1)
	return b.inner.PutIfMatch(ctx, key, data, ct, expectedETag)
}
func (b *routedGetWithETagOnlyBackend) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	b.routedReads.Add(1)
	return b.inner.GetWithETag(ctx, key)
}

type routedStreamGetWithETagOnlyBackend struct {
	inner       *objstore.MemoryBackend
	streamReads atomic.Int64
	putIfMatch  atomic.Int64
	deletes     atomic.Int64
}

var (
	_ objstore.Backend                        = (*routedStreamGetWithETagOnlyBackend)(nil)
	_ objstore.ConditionalBackend             = (*routedStreamGetWithETagOnlyBackend)(nil)
	_ objstore.ListBackend                    = (*routedStreamGetWithETagOnlyBackend)(nil)
	_ objstore.DeleteBackend                  = (*routedStreamGetWithETagOnlyBackend)(nil)
	_ objstore.RoutedStreamGetWithETagBackend = (*routedStreamGetWithETagOnlyBackend)(nil)
)

func (b *routedStreamGetWithETagOnlyBackend) Put(ctx context.Context, key string, data []byte, ct string) error {
	return b.inner.Put(ctx, key, data, ct)
}
func (b *routedStreamGetWithETagOnlyBackend) Get(ctx context.Context, key string) ([]byte, error) {
	return b.inner.Get(ctx, key)
}
func (b *routedStreamGetWithETagOnlyBackend) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	return b.inner.GetRange(ctx, key, off, n)
}
func (b *routedStreamGetWithETagOnlyBackend) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	return b.inner.Stat(ctx, key)
}
func (b *routedStreamGetWithETagOnlyBackend) List(ctx context.Context, prefix, cursor string, maxKeys int) (objstore.ListPage, error) {
	return b.inner.List(ctx, prefix, cursor, maxKeys)
}
func (b *routedStreamGetWithETagOnlyBackend) Delete(ctx context.Context, key string) error {
	b.deletes.Add(1)
	return b.inner.Delete(ctx, key)
}
func (b *routedStreamGetWithETagOnlyBackend) PutIfAbsent(ctx context.Context, key string, data []byte, ct string) (string, error) {
	return b.inner.PutIfAbsent(ctx, key, data, ct)
}
func (b *routedStreamGetWithETagOnlyBackend) PutIfMatch(ctx context.Context, key string, data []byte, ct, expectedETag string) (string, error) {
	b.putIfMatch.Add(1)
	return b.inner.PutIfMatch(ctx, key, data, ct, expectedETag)
}
func (b *routedStreamGetWithETagOnlyBackend) OpenGetWithETagRouted(ctx context.Context, key string) (io.ReadCloser, string, error) {
	b.streamReads.Add(1)
	data, etag, err := b.inner.GetWithETag(ctx, key)
	if err != nil {
		return nil, "", err
	}
	return io.NopCloser(bytes.NewReader(data)), etag, nil
}

func TestManager_RoutedETagBackendsSupportCASPublishAndGC(t *testing.T) {
	ctx := context.Background()

	runSuite := func(t *testing.T, b objstore.Backend, getReads func() int64, getPutIfMatch func() int64, getDeletes func() int64) {
		t.Helper()
		d, dbDir := openTestDB(t)
		writeWaveAndCheckpoint(t, d, "r1", 10)

		mgr, err := NewManager(Options{
			Backend:             b,
			BasePrefix:          "routed",
			KeepRecentSnapshots: 1,
			MinObjectAge:        0,
			TargetsFn: func() []Target {
				return []Target{{Name: "db", Prefix: "db", LocalDir: dbDir}}
			},
		})
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		if sum, err := mgr.RunOnce(ctx, ""); err != nil || sum.TargetsOK != 1 || sum.GCErrors != 0 {
			t.Fatalf("run 1: sum=%+v err=%v", sum, err)
		}
		writeWaveAndCheckpoint(t, d, "r2", 10)
		time.Sleep(1100 * time.Millisecond)
		sum2, err := mgr.RunOnce(ctx, "")
		if err != nil || sum2.TargetsOK != 1 || sum2.GCErrors != 0 {
			t.Fatalf("run 2: sum=%+v err=%v", sum2, err)
		}
		if getReads() == 0 {
			t.Fatalf("expected routed ETag reads to be used")
		}
		if getPutIfMatch() == 0 {
			t.Fatalf("expected fenced CAS PutIfMatch to be used")
		}
		if getDeletes() == 0 || sum2.GCDeleted == 0 {
			t.Fatalf("expected scheduled GC to delete expired snapshot (deletes=%d, gcDeleted=%d)", getDeletes(), sum2.GCDeleted)
		}
	}

	t.Run("routed_get_with_etag_only", func(t *testing.T) {
		b := &routedGetWithETagOnlyBackend{inner: objstore.NewMemoryBackend()}
		runSuite(t, b, b.routedReads.Load, b.putIfMatch.Load, b.deletes.Load)
	})

	t.Run("routed_stream_get_with_etag_only", func(t *testing.T) {
		b := &routedStreamGetWithETagOnlyBackend{inner: objstore.NewMemoryBackend()}
		runSuite(t, b, b.streamReads.Load, b.putIfMatch.Load, b.deletes.Load)
	})
}

func TestManager_StalePrevManifestAfterExternalWriterAndGC(t *testing.T) {
	ctx := context.Background()
	mem := objstore.NewMemoryBackend()

	// DB A (owned by Manager) and DB B (external writer).
	dbA, dirA := openTestDB(t)
	writeWaveAndCheckpoint(t, dbA, "writer-a-wave1", 20)

	dbB, dirB := openTestDB(t)
	writeWaveAndCheckpoint(t, dbB, "writer-b-wave1", 20)

	mgr, err := NewManager(Options{
		Backend:            mem,
		BasePrefix:         "shared",
		VerifyPriorObjects: false, // relies on prevManifest validation when pointer changes
		TargetsFn: func() []Target {
			return []Target{{Name: "db", Prefix: "db", LocalDir: dirA}}
		},
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	// Step 1: Manager publishes S1 from DB A (caching S1 in prevManifest).
	sum1, err := mgr.RunOnce(ctx, "")
	if err != nil || sum1.TargetsOK != 1 {
		t.Fatalf("Manager S1: sum=%+v err=%v", sum1, err)
	}

	// Step 2: External writer publishes S2 from DB B and runs GC keeping only S2,
	// deleting S1's manifest and S1-only segment objects.
	time.Sleep(1100 * time.Millisecond)
	const fullPrefix = "shared/db"
	_, ptrETag, err := mem.GetWithETag(ctx, fullPrefix+"/"+objstore.DefaultManifestFileName)
	if err != nil {
		t.Fatalf("GetWithETag before S2: %v", err)
	}
	m2, err := objstore.StageIncrementalSnapshot(ctx, nil, dirB, mem, fullPrefix, nil, objstore.PublishOptions{})
	if err != nil {
		t.Fatalf("StageIncrementalSnapshot S2: %v", err)
	}
	if _, err := objstore.PublishManifestConditional(ctx, mem, fullPrefix, m2, ptrETag); err != nil {
		t.Fatalf("PublishManifestConditional S2: %v", err)
	}
	gcStats, err := objstore.GarbageCollectRemote(ctx, mem, fullPrefix, objstore.GCOptions{
		KeepRecentSnapshots: 1,
		MinObjectAge:        0,
	})
	if err != nil {
		t.Fatalf("GarbageCollectRemote after S2: %v", err)
	}
	if gcStats.ExpiredManifestsDeleted == 0 {
		t.Fatalf("expected GC to delete S1 manifest, got %+v", gcStats)
	}

	// Step 3: Manager publishes S3 from DB A (unchanged local files since S1).
	// Manager must detect the remote pointer no longer matches cached S1 and
	// re-upload any GC-deleted segments instead of leaving dangling refs.
	time.Sleep(1100 * time.Millisecond)
	sum3, err := mgr.RunOnce(ctx, "")
	if err != nil || sum3.TargetsOK != 1 {
		t.Fatalf("Manager S3: sum=%+v err=%v", sum3, err)
	}

	// Step 4: Restore S3 into a fresh directory and verify all DB A keys exist.
	restoreDir := filepath.Join(t.TempDir(), "restored")
	if _, _, err := objstore.RestoreSnapshot(ctx, mem, fullPrefix, restoreDir); err != nil {
		t.Fatalf("RestoreSnapshot S3: %v", err)
	}
	restoredDB, err := treedb.Open(treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, restoreDir))
	if err != nil {
		t.Fatalf("treedb.Open restored: %v", err)
	}
	defer func() { _ = restoredDB.Close() }()
	for i := 0; i < 20; i++ {
		key := fmt.Sprintf("k/writer-a-wave1/%05d", i)
		val, err := restoredDB.Get([]byte(key))
		if err != nil || len(val) == 0 {
			t.Fatalf("restoredDB.Get(%q) = (%d bytes, %v), want non-empty value", key, len(val), err)
		}
	}
}

func TestManager_ConcurrentStopWaitsForShutdown(t *testing.T) {
	ctx := context.Background()
	mem := objstore.NewMemoryBackend()
	_, dbDir := openTestDB(t)

	inRun := make(chan struct{})
	exitGate := make(chan struct{})
	var exited atomic.Bool

	mgr, err := NewManager(Options{
		Backend:  mem,
		Interval: 5 * time.Millisecond,
		TargetsFn: func() []Target {
			return []Target{{
				Name:     "slow",
				Prefix:   "slow",
				LocalDir: dbDir,
				StageDir: func(sctx context.Context) (string, func(), error) {
					select {
					case <-inRun:
					default:
						close(inRun)
					}
					<-sctx.Done()
					<-exitGate
					exited.Store(true)
					return "", nil, sctx.Err()
				},
			}}
		},
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	mgr.Start(ctx)
	<-inRun

	stop1Done := make(chan struct{})
	stop2Done := make(chan struct{})
	go func() {
		mgr.Stop()
		close(stop1Done)
	}()
	go func() {
		mgr.Stop()
		close(stop2Done)
	}()

	// Neither Stop() caller may return before the scheduler & run have exited.
	select {
	case <-stop1Done:
		t.Fatalf("Stop caller 1 returned before shutdown completed (exited=%v)", exited.Load())
	case <-stop2Done:
		t.Fatalf("Stop caller 2 returned before shutdown completed (exited=%v)", exited.Load())
	case <-time.After(30 * time.Millisecond):
	}

	close(exitGate)
	<-stop1Done
	<-stop2Done
	if !exited.Load() {
		t.Fatalf("expected run to have exited before Stop callers returned")
	}
}
