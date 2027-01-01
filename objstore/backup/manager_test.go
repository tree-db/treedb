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
		{
			name: "overlapping_manifest_exact",
			targets: []Target{
				{Name: "parent", Prefix: "team", LocalDir: t.TempDir()},
				{Name: "child", Prefix: "team/" + objstore.DefaultManifestFileName, LocalDir: t.TempDir()},
			},
		},
		{
			name: "overlapping_manifest_descendant",
			targets: []Target{
				{Name: "parent", Prefix: "team", LocalDir: t.TempDir()},
				{Name: "child", Prefix: "team/" + objstore.DefaultManifestFileName + "/child", LocalDir: t.TempDir()},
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
	wantRoot := stagingRoot
	if resolved, rerr := filepath.EvalSymlinks(stagingRoot); rerr == nil {
		wantRoot = resolved
	}
	if gotDir == "" || !strings.HasPrefix(gotDir, wantRoot+string(os.PathSeparator)) {
		t.Fatalf("expected VerifySnapshot to run on dir under %q, got %q", wantRoot, gotDir)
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

type routedETagRuntimeUnsupportedBackend struct {
	inner    *objstore.MemoryBackend
	putCalls atomic.Int64
}

var (
	_ objstore.Backend                  = (*routedETagRuntimeUnsupportedBackend)(nil)
	_ objstore.ConditionalBackend       = (*routedETagRuntimeUnsupportedBackend)(nil)
	_ objstore.RoutedGetWithETagBackend = (*routedETagRuntimeUnsupportedBackend)(nil)
)

func (b *routedETagRuntimeUnsupportedBackend) Put(ctx context.Context, key string, data []byte, ct string) error {
	b.putCalls.Add(1)
	return b.inner.Put(ctx, key, data, ct)
}
func (b *routedETagRuntimeUnsupportedBackend) Get(ctx context.Context, key string) ([]byte, error) {
	return b.inner.Get(ctx, key)
}
func (b *routedETagRuntimeUnsupportedBackend) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	return b.inner.GetRange(ctx, key, off, n)
}
func (b *routedETagRuntimeUnsupportedBackend) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	return b.inner.Stat(ctx, key)
}
func (b *routedETagRuntimeUnsupportedBackend) PutIfAbsent(ctx context.Context, key string, data []byte, ct string) (string, error) {
	return b.inner.PutIfAbsent(ctx, key, data, ct)
}
func (b *routedETagRuntimeUnsupportedBackend) PutIfMatch(ctx context.Context, key string, data []byte, ct, expectedETag string) (string, error) {
	return b.inner.PutIfMatch(ctx, key, data, ct, expectedETag)
}
func (b *routedETagRuntimeUnsupportedBackend) GetWithETagRouted(context.Context, string) ([]byte, string, error) {
	return nil, "", errors.ErrUnsupported
}

func TestManager_RoutedETagUnsupportedFailsClosedWithoutUnconditionalPut(t *testing.T) {
	ctx := context.Background()
	_, dbDir := openTestDB(t)
	b := &routedETagRuntimeUnsupportedBackend{inner: objstore.NewMemoryBackend()}

	mgr, err := NewManager(Options{
		Backend:    b,
		BasePrefix: "failclosed",
		TargetsFn: func() []Target {
			return []Target{{Name: "db", Prefix: "db", LocalDir: dbDir}}
		},
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	sum, err := mgr.RunOnce(ctx, "")
	if err != nil {
		t.Fatalf("RunOnce returned unexpected run-level error: %v", err)
	}
	if sum.TargetsFailed != 1 {
		t.Fatalf("expected target failure when RoutedGetWithETag returns ErrUnsupported, got %+v", sum)
	}
	if b.putCalls.Load() != 0 {
		t.Fatalf("expected 0 unconditional Put calls, got %d", b.putCalls.Load())
	}
}

type transparentHideConditionalWrapper struct {
	inner    objstore.Backend
	putCalls atomic.Int64
}

func (w *transparentHideConditionalWrapper) UnwrapTransparentBackend() objstore.Backend {
	return w.inner
}
func (w *transparentHideConditionalWrapper) Put(ctx context.Context, key string, data []byte, ct string) error {
	w.putCalls.Add(1)
	return w.inner.Put(ctx, key, data, ct)
}
func (w *transparentHideConditionalWrapper) Get(ctx context.Context, key string) ([]byte, error) {
	return w.inner.Get(ctx, key)
}
func (w *transparentHideConditionalWrapper) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	return w.inner.GetRange(ctx, key, off, n)
}
func (w *transparentHideConditionalWrapper) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	return w.inner.Stat(ctx, key)
}

func TestManager_TransparentWrapperHidingConditionalFailsClosed(t *testing.T) {
	ctx := context.Background()
	_, dbDir := openTestDB(t)
	mem := objstore.NewMemoryBackend()
	fb, err := objstore.NewFailoverBackend(mem, objstore.NewMemoryBackend(), objstore.FailoverOptions{})
	if err != nil {
		t.Fatalf("NewFailoverBackend: %v", err)
	}
	w := &transparentHideConditionalWrapper{inner: fb}

	if !objstore.SupportsFencedGC(w) {
		t.Fatalf("expected transparent wrapper over FailoverBackend(MemoryBackend) to report SupportsFencedGC == true")
	}
	mgr, err := NewManager(Options{
		Backend:    w,
		BasePrefix: "fenced",
		TargetsFn: func() []Target {
			return []Target{{Name: "db", Prefix: "db", LocalDir: dbDir}}
		},
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	sum, err := mgr.RunOnce(ctx, "")
	if err != nil {
		t.Fatalf("RunOnce run-level err: %v", err)
	}
	if sum.TargetsFailed != 1 || !strings.Contains(sum.Results[0].LastError, "ConditionalBackend") {
		t.Fatalf("expected fail-closed ConditionalBackend error, got %+v", sum)
	}
	if w.putCalls.Load() != 0 {
		t.Fatalf("expected 0 unconditional Put calls, got %d", w.putCalls.Load())
	}
	if _, err := mem.Stat(ctx, "fenced/db/"+objstore.DefaultManifestFileName); !errors.Is(err, objstore.ErrNotFound) {
		t.Fatalf("pointer manifest unexpectedly created: err=%v", err)
	}
}

func TestManager_ConcurrentStartDuringStopCannotReopenAdmission(t *testing.T) {
	ctx := context.Background()
	mem := objstore.NewMemoryBackend()
	_, dbDir := openTestDB(t)

	inRun := make(chan struct{})
	exitGate := make(chan struct{})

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

	// Repeatedly call Start and RunOnce while Stop is in progress.
	time.Sleep(15 * time.Millisecond)
	mgr.Start(ctx)
	if _, err := mgr.RunOnce(ctx, ""); !errors.Is(err, ErrManagerStopped) {
		t.Fatalf("RunOnce during Stop err=%v, want ErrManagerStopped", err)
	}

	close(exitGate)
	<-stop1Done
	<-stop2Done

	// Start after Stop must remain a terminal no-op and never reopen RunOnce.
	mgr.Start(ctx)
	if _, err := mgr.RunOnce(ctx, ""); !errors.Is(err, ErrManagerStopped) {
		t.Fatalf("RunOnce after Stop+Start err=%v, want ErrManagerStopped", err)
	}
}

func TestManager_TargetReconciliationPrunesRemovedAndResetsReplaced(t *testing.T) {
	ctx := context.Background()
	mem := objstore.NewMemoryBackend()
	d1, dir1 := openTestDB(t)
	writeWaveAndCheckpoint(t, d1, "rec1", 5)
	d2, dir2 := openTestDB(t)
	writeWaveAndCheckpoint(t, d2, "rec2", 5)
	d3, dir3 := openTestDB(t)
	writeWaveAndCheckpoint(t, d3, "rec3", 5)

	var (
		mu      sync.Mutex
		targets = []Target{
			{Name: "t1", Prefix: "t1", LocalDir: dir1},
			{Name: "t2", Prefix: "t2", LocalDir: dir2},
		}
	)
	mgr, err := NewManager(Options{
		Backend:    mem,
		BasePrefix: "reconcile",
		TargetsFn: func() []Target {
			mu.Lock()
			defer mu.Unlock()
			out := make([]Target, len(targets))
			copy(out, targets)
			return out
		},
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	if sum, err := mgr.RunOnce(ctx, ""); err != nil || sum.TargetsOK != 2 {
		t.Fatalf("initial RunOnce: sum=%+v err=%v", sum, err)
	}
	st1 := mgr.Status()
	if len(st1.Targets) != 2 {
		t.Fatalf("want 2 targets in Status, got %d", len(st1.Targets))
	}
	totalBoth := st1.TotalStoredBytes

	// Remove t2 and replace t1 with dir3: t2 must be pruned from Status and
	// TotalStoredBytes, and t1 must reset its telemetry counters.
	mu.Lock()
	targets = []Target{
		{Name: "t1", Prefix: "t1-v2", LocalDir: dir3},
	}
	mu.Unlock()

	sum2, err := mgr.RunOnce(ctx, "")
	if err != nil || sum2.TargetsOK != 1 {
		t.Fatalf("reconciled RunOnce: sum=%+v err=%v", sum2, err)
	}
	st2 := mgr.Status()
	if len(st2.Targets) != 1 || st2.Targets[0].Name != "t1" {
		t.Fatalf("expected only t1 after pruning t2, got %+v", st2.Targets)
	}
	if st2.Targets[0].RunsOK != 1 {
		t.Fatalf("expected replaced target t1 RunsOK to reset to 1, got %d", st2.Targets[0].RunsOK)
	}
	if st2.TotalStoredBytes >= totalBoth {
		t.Fatalf("expected TotalStoredBytes to drop after removing t2: before=%d after=%d", totalBoth, st2.TotalStoredBytes)
	}
}

func TestManager_SameSecondIdenticalMetaDifferentSegments(t *testing.T) {
	ctx := context.Background()
	mem := objstore.NewMemoryBackend()

	// Create two snapshot dirs with byte-identical index.db (same meta.tar.zst
	// digest) and different segment payloads, then publish both back-to-back in
	// the same UTC second.
	makeCut := func(segPayload []byte) string {
		dir := t.TempDir()
		vlog := filepath.Join(dir, "value_vlog")
		if err := os.MkdirAll(vlog, 0o755); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		if err := os.WriteFile(filepath.Join(dir, "index.db"), []byte("identical-index-meta"), 0o644); err != nil {
			t.Fatalf("WriteFile index.db: %v", err)
		}
		if err := os.WriteFile(filepath.Join(vlog, "value-l255-000001.log"), segPayload, 0o644); err != nil {
			t.Fatalf("WriteFile seg: %v", err)
		}
		return dir
	}
	dir1 := makeCut([]byte("segment-payload-version-one"))
	dir2 := makeCut([]byte("segment-payload-version-two"))

	curDir := dir1
	mgr, err := NewManager(Options{
		Backend:    mem,
		BasePrefix: "samesec",
		TargetsFn: func() []Target {
			return []Target{{Name: "db", Prefix: "db", LocalDir: curDir}}
		},
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	sum1, err := mgr.RunOnce(ctx, "")
	if err != nil || sum1.TargetsOK != 1 {
		t.Fatalf("first same-second RunOnce: sum=%+v err=%v", sum1, err)
	}
	curDir = dir2
	sum2, err := mgr.RunOnce(ctx, "")
	if err != nil || sum2.TargetsOK != 1 {
		t.Fatalf("second same-second RunOnce: sum=%+v err=%v", sum2, err)
	}
	if sum1.Results[0].LastSnapshotID == sum2.Results[0].LastSnapshotID {
		t.Fatalf("expected distinct SnapshotIDs in same UTC second, both were %q", sum1.Results[0].LastSnapshotID)
	}

	ptrRaw, _, err := mem.GetWithETag(ctx, "samesec/db/"+objstore.DefaultManifestFileName)
	if err != nil {
		t.Fatalf("GetWithETag pointer: %v", err)
	}
	var ptrManifest objstore.SnapshotManifest
	if err := json.Unmarshal(ptrRaw, &ptrManifest); err != nil {
		t.Fatalf("Unmarshal pointer manifest: %v", err)
	}
	if ptrManifest.SnapshotID != sum2.Results[0].LastSnapshotID || len(ptrManifest.RemoteSegments) != 1 {
		t.Fatalf("unexpected pointer manifest: %+v", ptrManifest)
	}
	gotSeg, err := mem.Get(ctx, "samesec/db/"+ptrManifest.RemoteSegments[0].ObjectKey)
	if err != nil {
		t.Fatalf("Get published segment: %v", err)
	}
	if string(gotSeg) != "segment-payload-version-two" {
		t.Fatalf("published segment = %q, want %q", gotSeg, "segment-payload-version-two")
	}
}

type finalPointerCASRaceBackend struct {
	*objstore.MemoryBackend
	pointerKey     string
	prefix         string
	competingID    string
	failFinalOnce  atomic.Bool
	sawSecondSnap  atomic.Bool
	seenSnapIDsMu  sync.Mutex
	seenSnapIDs    map[string]struct{}
	putIfMatchHits atomic.Int64
}

func (b *finalPointerCASRaceBackend) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return b.MemoryBackend.GetWithETag(ctx, key)
}

func (b *finalPointerCASRaceBackend) PutIfAbsent(ctx context.Context, key string, data []byte, ct string) (string, error) {
	if strings.Contains(key, "/snapshots/") && strings.HasSuffix(key, "/"+objstore.DefaultManifestFileName) {
		var m objstore.SnapshotManifest
		if json.Unmarshal(data, &m) == nil && m.SnapshotID != "" {
			b.seenSnapIDsMu.Lock()
			if b.seenSnapIDs == nil {
				b.seenSnapIDs = make(map[string]struct{})
			}
			b.seenSnapIDs[m.SnapshotID] = struct{}{}
			if len(b.seenSnapIDs) >= 2 {
				b.sawSecondSnap.Store(true)
			}
			b.seenSnapIDsMu.Unlock()
		}
	}
	return b.MemoryBackend.PutIfAbsent(ctx, key, data, ct)
}

func (b *finalPointerCASRaceBackend) PutIfMatch(ctx context.Context, key string, data []byte, ct, expectedETag string) (string, error) {
	b.putIfMatchHits.Add(1)
	if key == b.pointerKey {
		var m objstore.SnapshotManifest
		// Fail ONLY the final unfenced pointer commit (after the versioned
		// manifest was already written) by simulating a competing writer
		// committing a distinct snapshot to pointerKey across a UTC second.
		if json.Unmarshal(data, &m) == nil && m.GCLeaseID == "" && b.failFinalOnce.CompareAndSwap(true, false) {
			time.Sleep(1100 * time.Millisecond)
			compID := b.competingID
			if compID == "" {
				compID = "20260101T000050Z-competing"
			}
			comp := m
			comp.SnapshotID = compID
			comp.MetaFile = "snapshots/" + compID + "/meta.tar.zst"
			comp.GCLeaseID = ""
			comp.GCLeaseExpiresAtUTC = ""
			comp.GCGeneration++
			if metaBytes, mErr := b.MemoryBackend.Get(ctx, b.prefix+"/"+m.MetaFile); mErr == nil {
				_ = b.MemoryBackend.Put(ctx, b.prefix+"/"+comp.MetaFile, metaBytes, "application/zstd")
			}
			if compJSON, jErr := json.Marshal(&comp); jErr == nil {
				_ = b.MemoryBackend.Put(ctx, b.prefix+"/snapshots/"+compID+"/"+objstore.DefaultManifestFileName, compJSON, "application/json")
				_ = b.MemoryBackend.Put(ctx, b.pointerKey, compJSON, "application/json")
			}
			return "", fmt.Errorf("final pointer CAS lost: %w", objstore.ErrPreconditionFailed)
		}
	}
	return b.MemoryBackend.PutIfMatch(ctx, key, data, ct, expectedETag)
}

func TestManager_CASRetryAtFinalPointerWriteGeneratesFreshSnapshotID(t *testing.T) {
	ctx := context.Background()
	d, dbDir := openTestDB(t)
	writeWaveAndCheckpoint(t, d, "final-cas", 5)

	rb := &finalPointerCASRaceBackend{
		MemoryBackend: objstore.NewMemoryBackend(),
		prefix:        "finalcas/db",
		pointerKey:    "finalcas/db/" + objstore.DefaultManifestFileName,
	}
	mgr, err := NewManager(Options{
		Backend:    rb,
		BasePrefix: "finalcas",
		TargetsFn: func() []Target {
			return []Target{{Name: "db", Prefix: "db", LocalDir: dbDir}}
		},
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	if sum, err := mgr.RunOnce(ctx, ""); err != nil || sum.TargetsOK != 1 {
		t.Fatalf("seed RunOnce: sum=%+v err=%v", sum, err)
	}
	rb.seenSnapIDsMu.Lock()
	rb.seenSnapIDs = make(map[string]struct{})
	rb.seenSnapIDsMu.Unlock()
	rb.sawSecondSnap.Store(false)
	rb.failFinalOnce.Store(true)

	sum2, err := mgr.RunOnce(ctx, "")
	if err != nil || sum2.TargetsOK != 1 {
		t.Fatalf("retry RunOnce after final pointer CAS failure: sum=%+v err=%v", sum2, err)
	}
	if !rb.sawSecondSnap.Load() {
		t.Fatalf("expected retry after final pointer CAS conflict to generate a fresh SnapshotID")
	}
}

type noETagFullBackend struct {
	inner    *objstore.MemoryBackend
	putCalls atomic.Int64
}

var (
	_ objstore.Backend            = (*noETagFullBackend)(nil)
	_ objstore.ConditionalBackend = (*noETagFullBackend)(nil)
	_ objstore.ListBackend        = (*noETagFullBackend)(nil)
	_ objstore.DeleteBackend      = (*noETagFullBackend)(nil)
)

func (b *noETagFullBackend) Put(ctx context.Context, key string, data []byte, ct string) error {
	b.putCalls.Add(1)
	return b.inner.Put(ctx, key, data, ct)
}
func (b *noETagFullBackend) Get(ctx context.Context, key string) ([]byte, error) {
	return b.inner.Get(ctx, key)
}
func (b *noETagFullBackend) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	return b.inner.GetRange(ctx, key, off, n)
}
func (b *noETagFullBackend) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	return b.inner.Stat(ctx, key)
}
func (b *noETagFullBackend) List(ctx context.Context, prefix, cursor string, maxKeys int) (objstore.ListPage, error) {
	return b.inner.List(ctx, prefix, cursor, maxKeys)
}
func (b *noETagFullBackend) Delete(ctx context.Context, key string) error {
	return b.inner.Delete(ctx, key)
}
func (b *noETagFullBackend) PutIfAbsent(ctx context.Context, key string, data []byte, ct string) (string, error) {
	return b.inner.PutIfAbsent(ctx, key, data, ct)
}
func (b *noETagFullBackend) PutIfMatch(ctx context.Context, key string, data []byte, ct, expectedETag string) (string, error) {
	return b.inner.PutIfMatch(ctx, key, data, ct, expectedETag)
}

type noETagNonCondBackend struct {
	inner *objstore.MemoryBackend
}

var (
	_ objstore.Backend       = (*noETagNonCondBackend)(nil)
	_ objstore.ListBackend   = (*noETagNonCondBackend)(nil)
	_ objstore.DeleteBackend = (*noETagNonCondBackend)(nil)
)

func (b *noETagNonCondBackend) Put(ctx context.Context, key string, data []byte, ct string) error {
	return b.inner.Put(ctx, key, data, ct)
}
func (b *noETagNonCondBackend) Get(ctx context.Context, key string) ([]byte, error) {
	return b.inner.Get(ctx, key)
}
func (b *noETagNonCondBackend) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	return b.inner.GetRange(ctx, key, off, n)
}
func (b *noETagNonCondBackend) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	return b.inner.Stat(ctx, key)
}
func (b *noETagNonCondBackend) List(ctx context.Context, prefix, cursor string, maxKeys int) (objstore.ListPage, error) {
	return b.inner.List(ctx, prefix, cursor, maxKeys)
}
func (b *noETagNonCondBackend) Delete(ctx context.Context, key string) error {
	return b.inner.Delete(ctx, key)
}

func TestManager_MeteredNonETagBackendSkipsGCAndDirectHiddenConditionalFailsClosed(t *testing.T) {
	ctx := context.Background()
	_, dbDir := openTestDB(t)

	t.Run("metered_non_conditional_non_etag_backend_skips_gc_cleanly", func(t *testing.T) {
		raw := &noETagNonCondBackend{inner: objstore.NewMemoryBackend()}
		wrapped, mb := meter.WrapBackend(raw, meter.Meta{Provider: ProviderCustom, Bucket: "bkt"})
		if objstore.SupportsAuthoritativeETagReads(wrapped) {
			t.Fatalf("expected SupportsAuthoritativeETagReads(meter.WrapBackend(noETagNonCond)) == false")
		}
		if objstore.SupportsFencedGC(wrapped) {
			t.Fatalf("expected SupportsFencedGC(meter.WrapBackend(noETagNonCond)) == false")
		}
		mgr, err := NewManager(Options{
			Backend:             wrapped,
			Meter:               mb,
			BasePrefix:          "noetag",
			KeepRecentSnapshots: 1,
			TargetsFn: func() []Target {
				return []Target{{Name: "db", Prefix: "db", LocalDir: dbDir}}
			},
		})
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		sum, err := mgr.RunOnce(ctx, "")
		if err != nil || sum.TargetsOK != 1 || sum.GCErrors != 0 || sum.Results[0].LastGCError != "" {
			t.Fatalf("unexpected RunOnce result: sum=%+v err=%v", sum, err)
		}
	})

	t.Run("conditional_backend_missing_etag_reads_fails_closed", func(t *testing.T) {
		for _, metered := range []bool{false, true} {
			name := "direct"
			if metered {
				name = "metered"
			}
			t.Run(name, func(t *testing.T) {
				raw := &noETagFullBackend{inner: objstore.NewMemoryBackend()}
				var backend objstore.Backend = raw
				if metered {
					backend, _ = meter.WrapBackend(raw, meter.Meta{Provider: ProviderCustom, Bucket: "bkt"})
				}
				mgr, err := NewManager(Options{
					Backend:    backend,
					BasePrefix: "cond-no-etag",
					TargetsFn: func() []Target {
						return []Target{{Name: "db", Prefix: "db", LocalDir: dbDir}}
					},
				})
				if err != nil {
					t.Fatalf("NewManager: %v", err)
				}
				sum, err := mgr.RunOnce(ctx, "")
				if err != nil {
					t.Fatalf("RunOnce run-level err: %v", err)
				}
				if sum.TargetsFailed != 1 || !strings.Contains(sum.Results[0].LastError, errors.ErrUnsupported.Error()) {
					t.Fatalf("expected fail-closed ErrUnsupported, got %+v", sum)
				}
				if raw.putCalls.Load() != 0 {
					t.Fatalf("expected 0 unconditional Put calls, got %d", raw.putCalls.Load())
				}
			})
		}
	})

	t.Run("direct_transparent_wrapper_hiding_conditional_fails_closed", func(t *testing.T) {
		mem := objstore.NewMemoryBackend()
		w := &transparentHideConditionalWrapper{inner: mem}
		if objstore.SupportsConditional(w) {
			t.Fatalf("expected SupportsConditional(transparent wrapper hiding ConditionalBackend) == false")
		}
		if !objstore.SupportsConditionalThroughTransparent(w) {
			t.Fatalf("expected SupportsConditionalThroughTransparent(transparent wrapper over MemoryBackend) == true")
		}
		mgr, err := NewManager(Options{
			Backend:    w,
			BasePrefix: "directwrap",
			TargetsFn: func() []Target {
				return []Target{{Name: "db", Prefix: "db", LocalDir: dbDir}}
			},
		})
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		sum, err := mgr.RunOnce(ctx, "")
		if err != nil {
			t.Fatalf("RunOnce run-level err: %v", err)
		}
		if sum.TargetsFailed != 1 || !strings.Contains(sum.Results[0].LastError, "ConditionalBackend") {
			t.Fatalf("expected fail-closed ConditionalBackend error, got %+v", sum)
		}
		if w.putCalls.Load() != 0 {
			t.Fatalf("expected 0 unconditional Put calls, got %d", w.putCalls.Load())
		}
	})
}

func TestManager_ReservedNamespaceComponentsRejectedIndependently(t *testing.T) {
	ctx := context.Background()
	mem := objstore.NewMemoryBackend()
	dir := t.TempDir()

	for _, badPrefix := range []string{
		"db/snapshots/archive",
		"snapshots",
		"db/objects/ab/ab" + strings.Repeat("0", 62),
		"objects",
		"db/" + objstore.DefaultManifestFileName + "/child",
		objstore.DefaultManifestFileName,
	} {
		t.Run(badPrefix, func(t *testing.T) {
			mgr, err := NewManager(Options{
				Backend:    mem,
				BasePrefix: "ns",
				TargetsFn: func() []Target {
					return []Target{{Name: "solo", Prefix: badPrefix, LocalDir: dir}}
				},
			})
			if err != nil {
				t.Fatalf("NewManager: %v", err)
			}
			if _, err := mgr.RunOnce(ctx, ""); err == nil {
				t.Fatalf("expected reserved target prefix %q to be rejected", badPrefix)
			}
		})
	}
}

func TestManager_StopCalledFromStartupSweepLogfDoesNotDeadlock(t *testing.T) {
	if runtime.GOOS != "linux" && runtime.GOOS != "darwin" {
		t.Skip("SweepStaleSnapshotStageDirs is only supported on linux and darwin")
	}
	ctx := context.Background()
	mem := objstore.NewMemoryBackend()

	// Point StagingRoot at a regular file so SweepStaleSnapshotStageDirs fails
	// and invokes Logf in the background startup sweep worker.
	notADir := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(notADir, []byte("file"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	var mgr *Manager
	stopRequested := make(chan struct{})
	var stopCalled atomic.Bool
	var err error
	mgr, err = NewManager(Options{
		Backend:     mem,
		Interval:    10 * time.Millisecond,
		StagingRoot: notADir,
		Logf: func(string, ...any) {
			if stopCalled.CompareAndSwap(false, true) {
				mgr.RequestStop()
				close(stopRequested)
			}
		},
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	mgr.Start(ctx)
	select {
	case <-stopRequested:
	case <-time.After(3 * time.Second):
		t.Fatalf("expected startup sweep Logf to invoke RequestStop")
	}
	stopDone := make(chan struct{})
	go func() {
		mgr.Stop()
		close(stopDone)
	}()
	select {
	case <-stopDone:
	case <-time.After(3 * time.Second):
		t.Fatalf("Stop deadlocked after startup sweep Logf called RequestStop")
	}
	if _, err := mgr.RunOnce(ctx, ""); !errors.Is(err, ErrManagerStopped) {
		t.Fatalf("RunOnce after Start->Logf->RequestStop->Stop err=%v, want ErrManagerStopped", err)
	}
}

func TestManager_TargetsFnPanicRecoveredAndSchedulerKeepsTicking(t *testing.T) {
	ctx := context.Background()
	mem := objstore.NewMemoryBackend()
	_, dbDir := openTestDB(t)

	var calls atomic.Int64
	secondSucceeded := make(chan struct{})

	mgr, err := NewManager(Options{
		Backend:  mem,
		Interval: 10 * time.Millisecond,
		TargetsFn: func() []Target {
			n := calls.Add(1)
			if n == 1 {
				panic("transient targets inventory panic")
			}
			return []Target{{
				Name:     "db",
				Prefix:   "db",
				LocalDir: dbDir,
				Checkpoint: func(context.Context) error {
					select {
					case <-secondSucceeded:
					default:
						close(secondSucceeded)
					}
					return nil
				},
			}}
		},
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	mgr.Start(ctx)
	defer mgr.Stop()

	select {
	case <-secondSucceeded:
	case <-time.After(3 * time.Second):
		t.Fatalf("scheduler did not continue ticking after TargetsFn panic (calls=%d)", calls.Load())
	}
}

type transparentRoutedETagCondWrapper struct {
	inner      *noETagFullBackend
	etagSource *objstore.MemoryBackend
	casCalls   atomic.Int64
}

func (w *transparentRoutedETagCondWrapper) UnwrapTransparentBackend() objstore.Backend {
	return w.inner
}
func (w *transparentRoutedETagCondWrapper) Put(ctx context.Context, key string, data []byte, ct string) error {
	return w.inner.Put(ctx, key, data, ct)
}
func (w *transparentRoutedETagCondWrapper) Get(ctx context.Context, key string) ([]byte, error) {
	return w.inner.Get(ctx, key)
}
func (w *transparentRoutedETagCondWrapper) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	return w.inner.GetRange(ctx, key, off, n)
}
func (w *transparentRoutedETagCondWrapper) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	return w.inner.Stat(ctx, key)
}
func (w *transparentRoutedETagCondWrapper) PutIfAbsent(ctx context.Context, key string, data []byte, ct string) (string, error) {
	w.casCalls.Add(1)
	return w.inner.PutIfAbsent(ctx, key, data, ct)
}
func (w *transparentRoutedETagCondWrapper) PutIfMatch(ctx context.Context, key string, data []byte, ct, expectedETag string) (string, error) {
	w.casCalls.Add(1)
	return w.inner.PutIfMatch(ctx, key, data, ct, expectedETag)
}
func (w *transparentRoutedETagCondWrapper) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return w.etagSource.GetWithETag(ctx, key)
}

func TestManager_TransparentWrapperSupplyingRoutedETagOverNonETagLeafUsesCAS(t *testing.T) {
	ctx := context.Background()
	_, dbDir := openTestDB(t)
	mem := objstore.NewMemoryBackend()
	leaf := &noETagFullBackend{inner: mem}
	wrapper := &transparentRoutedETagCondWrapper{inner: leaf, etagSource: mem}

	if objstore.SupportsAuthoritativeETagReads(leaf) {
		t.Fatalf("expected SupportsAuthoritativeETagReads(leaf) == false")
	}
	if !objstore.SupportsAuthoritativeETagReads(wrapper) {
		t.Fatalf("expected SupportsAuthoritativeETagReads(wrapper) == true")
	}
	mgr, err := NewManager(Options{
		Backend:    wrapper,
		BasePrefix: "routedwrap",
		TargetsFn: func() []Target {
			return []Target{{Name: "db", Prefix: "db", LocalDir: dbDir}}
		},
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	sum, err := mgr.RunOnce(ctx, "")
	if err != nil || sum.TargetsOK != 1 {
		t.Fatalf("RunOnce: sum=%+v err=%v", sum, err)
	}
	if wrapper.casCalls.Load() == 0 {
		t.Fatalf("expected wrapper to publish via CAS (PutIfAbsent/PutIfMatch), got 0 CAS calls")
	}
}

func TestManager_RequestStopFromTargetsFnManualAndScheduled(t *testing.T) {
	t.Run("manual_runonce", func(t *testing.T) {
		ctx := context.Background()
		mem := objstore.NewMemoryBackend()
		_, dbDir := openTestDB(t)

		var mgr *Manager
		var err error
		mgr, err = NewManager(Options{
			Backend:    mem,
			BasePrefix: "reqstop-manual",
			TargetsFn: func() []Target {
				mgr.RequestStop()
				return []Target{{Name: "db", Prefix: "db", LocalDir: dbDir}}
			},
		})
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}

		done := make(chan error, 1)
		go func() {
			_, rerr := mgr.RunOnce(ctx, "")
			done <- rerr
		}()
		select {
		case rerr := <-done:
			if rerr != nil && !errors.Is(rerr, context.Canceled) {
				t.Fatalf("unexpected RunOnce err=%v", rerr)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("RunOnce deadlocked when TargetsFn called RequestStop")
		}

		stopDone := make(chan struct{})
		go func() {
			mgr.Stop()
			close(stopDone)
		}()
		select {
		case <-stopDone:
		case <-time.After(3 * time.Second):
			t.Fatalf("Stop deadlocked after RequestStop")
		}
		if _, err := mgr.RunOnce(ctx, ""); !errors.Is(err, ErrManagerStopped) {
			t.Fatalf("RunOnce after RequestStop+Stop err=%v, want ErrManagerStopped", err)
		}
	})

	t.Run("scheduled_loop_and_concurrent_stop", func(t *testing.T) {
		ctx := context.Background()
		mem := objstore.NewMemoryBackend()
		_, dbDir := openTestDB(t)

		var mgr *Manager
		requested := make(chan struct{})
		releaseCallback := make(chan struct{})
		var once sync.Once
		var err error
		mgr, err = NewManager(Options{
			Backend:    mem,
			BasePrefix: "reqstop-sched",
			Interval:   10 * time.Millisecond,
			TargetsFn: func() []Target {
				once.Do(func() {
					mgr.RequestStop()
					close(requested)
					<-releaseCallback
				})
				return []Target{{Name: "db", Prefix: "db", LocalDir: dbDir}}
			},
		})
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		mgr.Start(ctx)

		select {
		case <-requested:
		case <-time.After(3 * time.Second):
			t.Fatalf("scheduled TargetsFn did not invoke RequestStop")
		}

		// External Stop() called after RequestStop() must still wait until
		// the active callback/runLoop drains.
		stopDone := make(chan struct{})
		go func() {
			mgr.Stop()
			close(stopDone)
		}()
		select {
		case <-stopDone:
			t.Fatalf("Stop returned before scheduled callback exited")
		case <-time.After(50 * time.Millisecond):
		}

		close(releaseCallback)
		select {
		case <-stopDone:
		case <-time.After(3 * time.Second):
			t.Fatalf("Stop did not finish after callback released")
		}
		if _, err := mgr.RunOnce(ctx, ""); !errors.Is(err, ErrManagerStopped) {
			t.Fatalf("RunOnce after scheduled RequestStop+Stop err=%v, want ErrManagerStopped", err)
		}
	})
}

func TestManager_PanickingLogfDuringPanicRecoveryDoesNotDeadlockStop(t *testing.T) {
	ctx := context.Background()
	mem := objstore.NewMemoryBackend()

	panicLogged := make(chan struct{})
	var once sync.Once
	mgr, err := NewManager(Options{
		Backend:  mem,
		Interval: 10 * time.Millisecond,
		Logf: func(string, ...any) {
			once.Do(func() { close(panicLogged) })
			panic("logf itself panicked")
		},
		TargetsFn: func() []Target {
			panic("targets panicked")
		},
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	mgr.Start(ctx)

	select {
	case <-panicLogged:
	case <-time.After(3 * time.Second):
		t.Fatalf("expected Logf to be invoked during panic recovery")
	}

	stopDone := make(chan struct{})
	go func() {
		mgr.Stop()
		close(stopDone)
	}()
	select {
	case <-stopDone:
	case <-time.After(3 * time.Second):
		t.Fatalf("Stop deadlocked after panicking Logf inside panic recovery")
	}
}

func TestManager_AbandonedFinalPointerCASDoesNotDisplaceGCCommittedSnapshots(t *testing.T) {
	ctx := context.Background()
	d, dbDir := openTestDB(t)

	compID := "20260101T000080Z-competing"
	rb := &finalPointerCASRaceBackend{
		MemoryBackend: objstore.NewMemoryBackend(),
		prefix:        "abandonedgc/db",
		pointerKey:    "abandonedgc/db/" + objstore.DefaultManifestFileName,
		competingID:   compID,
	}
	mgr, err := NewManager(Options{
		Backend:             rb,
		BasePrefix:          "abandonedgc",
		KeepRecentSnapshots: 3,
		MinObjectAge:        0,
		TargetsFn: func() []Target {
			return []Target{{Name: "db", Prefix: "db", LocalDir: dbDir}}
		},
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	// Commit S1 and S2 cleanly.
	writeWaveAndCheckpoint(t, d, "wave1", 3)
	sum1, err := mgr.RunOnce(ctx, "")
	if err != nil || sum1.TargetsOK != 1 {
		t.Fatalf("S1 RunOnce: sum=%+v err=%v", sum1, err)
	}
	s1ID := sum1.Results[0].LastSnapshotID

	writeWaveAndCheckpoint(t, d, "wave2", 3)
	sum2, err := mgr.RunOnce(ctx, "")
	if err != nil || sum2.TargetsOK != 1 {
		t.Fatalf("S2 RunOnce: sum=%+v err=%v", sum2, err)
	}
	s2ID := sum2.Results[0].LastSnapshotID

	// Inject a final-pointer CAS conflict on S3: attempt 0 writes an abandoned
	// versioned manifest forked from S2 while a competing writer commits compID
	// (also parented on S2), and attempt 1 recaptures and commits S3(parent=compID).
	rb.seenSnapIDsMu.Lock()
	rb.seenSnapIDs = make(map[string]struct{})
	rb.seenSnapIDsMu.Unlock()
	rb.sawSecondSnap.Store(false)
	rb.failFinalOnce.Store(true)

	writeWaveAndCheckpoint(t, d, "wave3", 3)
	sum3, err := mgr.RunOnce(ctx, "")
	if err != nil || sum3.TargetsOK != 1 || sum3.GCErrors != 0 {
		t.Fatalf("S3 RunOnce: sum=%+v err=%v", sum3, err)
	}
	s3ID := sum3.Results[0].LastSnapshotID
	if !rb.sawSecondSnap.Load() {
		t.Fatalf("expected CAS conflict retry to create a second snapshot ID")
	}

	var abandonedID string
	rb.seenSnapIDsMu.Lock()
	for id := range rb.seenSnapIDs {
		if id != s3ID {
			abandonedID = id
		}
	}
	rb.seenSnapIDsMu.Unlock()
	if abandonedID == "" {
		t.Fatalf("could not identify abandoned snapshot ID (seen=%v s3=%q)", rb.seenSnapIDs, s3ID)
	}

	// Abandoned versioned manifest must be swept by GC (never displacing S2 or
	// compID from KeepRecentSnapshots=3), while S3 chains back to compID -> S2.
	rawPtr, _, err := rb.GetWithETag(ctx, "abandonedgc/db/"+objstore.DefaultManifestFileName)
	if err != nil {
		t.Fatalf("GetWithETag live pointer: %v", err)
	}
	var livePtr objstore.SnapshotManifest
	if err := json.Unmarshal(rawPtr, &livePtr); err != nil {
		t.Fatalf("Unmarshal live pointer: %v", err)
	}
	if livePtr.SnapshotID != s3ID || livePtr.ParentSnapshotID != compID {
		t.Fatalf("live pointer = (id=%q, parent=%q), want (id=%q, parent=%q)", livePtr.SnapshotID, livePtr.ParentSnapshotID, s3ID, compID)
	}
	if _, err := rb.Stat(ctx, "abandonedgc/db/snapshots/"+abandonedID+"/"+objstore.DefaultManifestFileName); !errors.Is(err, objstore.ErrNotFound) {
		t.Fatalf("expected abandoned snapshot manifest %q swept by GC, Stat err=%v", abandonedID, err)
	}
	for _, keep := range []string{s2ID, compID, s3ID} {
		if _, err := rb.Stat(ctx, "abandonedgc/db/snapshots/"+keep+"/"+objstore.DefaultManifestFileName); err != nil {
			t.Fatalf("expected committed snapshot %q retained under KeepRecentSnapshots=3, Stat err=%v", keep, err)
		}
	}
	if _, err := rb.Stat(ctx, "abandonedgc/db/snapshots/"+s1ID+"/"+objstore.DefaultManifestFileName); !errors.Is(err, objstore.ErrNotFound) {
		t.Fatalf("expected oldest snapshot S1 (%q) pruned by KeepRecentSnapshots=3, Stat err=%v", s1ID, err)
	}
}

type committedMissingETagBackend struct {
	*objstore.MemoryBackend
	pointerKey     string
	pointerCommits atomic.Int64
	stagedIDsMu    sync.Mutex
	stagedIDs      []string
}

func (b *committedMissingETagBackend) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return b.MemoryBackend.GetWithETag(ctx, key)
}

func (b *committedMissingETagBackend) PutIfAbsent(ctx context.Context, key string, data []byte, ct string) (string, error) {
	if strings.Contains(key, "/snapshots/") && strings.HasSuffix(key, "/"+objstore.DefaultManifestFileName) {
		var m objstore.SnapshotManifest
		if json.Unmarshal(data, &m) == nil && m.SnapshotID != "" {
			b.stagedIDsMu.Lock()
			b.stagedIDs = append(b.stagedIDs, m.SnapshotID)
			b.stagedIDsMu.Unlock()
		}
	}
	if key == b.pointerKey {
		b.pointerCommits.Add(1)
		// Commit the pointer, then simulate a concurrent writer immediately
		// superseding the pointer before PublishManifestConditional's ETag
		// recovery reads it back (so PublishManifestConditional returns an
		// error wrapping BOTH ErrConditionalPutMissingETag and
		// ErrPreconditionFailed).
		if _, err := b.MemoryBackend.PutIfAbsent(ctx, key, data, ct); err != nil {
			return "", err
		}
		if err := b.MemoryBackend.Put(ctx, key, []byte(`{"superseded":true}`), ct); err != nil {
			return "", err
		}
		return "", objstore.ErrConditionalPutMissingETag
	}
	return b.MemoryBackend.PutIfAbsent(ctx, key, data, ct)
}

func TestManager_CommittedPutMissingETagDoesNotRetryOrDeleteSnapshot(t *testing.T) {
	ctx := context.Background()
	_, dbDir := openTestDB(t)

	cb := &committedMissingETagBackend{
		MemoryBackend: objstore.NewMemoryBackend(),
		pointerKey:    "missingetag/db/" + objstore.DefaultManifestFileName,
	}
	mgr, err := NewManager(Options{
		Backend:    cb,
		BasePrefix: "missingetag",
		TargetsFn: func() []Target {
			return []Target{{Name: "db", Prefix: "db", LocalDir: dbDir}}
		},
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	sum, err := mgr.RunOnce(ctx, "")
	if err != nil {
		t.Fatalf("RunOnce run-level err: %v", err)
	}
	if sum.TargetsFailed != 1 {
		t.Fatalf("expected target error on missing ETag recovery, got %+v", sum)
	}
	if cb.pointerCommits.Load() != 1 {
		t.Fatalf("expected exactly 1 pointer commit attempt (no retry on ErrConditionalPutMissingETag), got %d", cb.pointerCommits.Load())
	}
	cb.stagedIDsMu.Lock()
	staged := append([]string(nil), cb.stagedIDs...)
	cb.stagedIDsMu.Unlock()
	if len(staged) != 1 {
		t.Fatalf("expected exactly 1 staged snapshot ID (no retry), got %v", staged)
	}
	snapID := staged[0]
	if _, err := cb.Stat(ctx, "missingetag/db/snapshots/"+snapID+"/"+objstore.DefaultManifestFileName); err != nil {
		t.Fatalf("committed snapshot manifest %q must remain intact, Stat err=%v", snapID, err)
	}
	if _, err := cb.Stat(ctx, "missingetag/db/snapshots/"+snapID+"/meta.tar.zst"); err != nil {
		t.Fatalf("committed snapshot metadata %q must remain intact, Stat err=%v", snapID, err)
	}
}

func TestManager_PreCapturePointerBindingAndRecapture(t *testing.T) {
	ctx := context.Background()

	t.Run("competing_writer_during_staging_triggers_conflict_and_recapture", func(t *testing.T) {
		mem := objstore.NewMemoryBackend()
		prefix := "prebind/db"
		d, dbDir := openTestDB(t)
		writeWaveAndCheckpoint(t, d, "seed", 3)

		mgrSeed, err := NewManager(Options{
			Backend:    mem,
			BasePrefix: "prebind",
			TargetsFn: func() []Target {
				return []Target{{Name: "db", Prefix: "db", LocalDir: dbDir}}
			},
		})
		if err != nil {
			t.Fatalf("NewManager(seed): %v", err)
		}
		if sum, err := mgrSeed.RunOnce(ctx, ""); err != nil || sum.TargetsOK != 1 {
			t.Fatalf("seed RunOnce: sum=%+v err=%v", sum, err)
		}

		var stageCalls atomic.Int64
		var competingID string
		mgr, err := NewManager(Options{
			Backend:    mem,
			BasePrefix: "prebind",
			TargetsFn: func() []Target {
				return []Target{{
					Name:     "db",
					Prefix:   "db",
					LocalDir: dbDir,
					StageDir: func(sctx context.Context) (string, func(), error) {
						call := stageCalls.Add(1)
						if call == 1 {
							// Simulate a competing writer committing AFTER our
							// pre-capture read and during local staging!
							writeWaveAndCheckpoint(t, d, "competing", 3)
							comp, cerr := objstore.PublishIncrementalSnapshot(sctx, nil, dbDir, mem, prefix, nil, objstore.PublishOptions{
								SnapshotID: "20260101T000099Z-competing",
							})
							if cerr != nil {
								return "", nil, cerr
							}
							competingID = comp.SnapshotID
							// Local DB advances further before recapture.
							writeWaveAndCheckpoint(t, d, "recapture", 3)
						}
						return dbDir, nil, nil
					},
				}}
			},
		})
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		sum, err := mgr.RunOnce(ctx, "")
		if err != nil || sum.TargetsOK != 1 {
			t.Fatalf("RunOnce: sum=%+v err=%v", sum, err)
		}
		if stageCalls.Load() != 2 {
			t.Fatalf("stageCalls = %d, want 2 (initial capture + recapture after competing commit)", stageCalls.Load())
		}
		rawPtr, _, err := mem.GetWithETag(ctx, prefix+"/"+objstore.DefaultManifestFileName)
		if err != nil {
			t.Fatalf("GetWithETag: %v", err)
		}
		var ptr objstore.SnapshotManifest
		if err := json.Unmarshal(rawPtr, &ptr); err != nil {
			t.Fatalf("Unmarshal: %v", err)
		}
		if ptr.ParentSnapshotID != competingID {
			t.Fatalf("final pointer ParentSnapshotID = %q, want competingID %q", ptr.ParentSnapshotID, competingID)
		}
	})

	t.Run("competing_writer_during_cas_retry_recaptures_fresh_state", func(t *testing.T) {
		mem := objstore.NewMemoryBackend()
		prefix := "casrecap/db"
		d, dbDir := openTestDB(t)
		writeWaveAndCheckpoint(t, d, "seed", 3)

		mgrSeed, err := NewManager(Options{
			Backend:    mem,
			BasePrefix: "casrecap",
			TargetsFn: func() []Target {
				return []Target{{Name: "db", Prefix: "db", LocalDir: dbDir}}
			},
		})
		if err != nil {
			t.Fatalf("NewManager(seed): %v", err)
		}
		if sum, err := mgrSeed.RunOnce(ctx, ""); err != nil || sum.TargetsOK != 1 {
			t.Fatalf("seed RunOnce: sum=%+v err=%v", sum, err)
		}

		var (
			stageCalls  atomic.Int64
			injectOnce  atomic.Bool
			competingID string
		)
		injectOnce.Store(true)
		pointerKey := prefix + "/" + objstore.DefaultManifestFileName
		racingBackend := &casHookBackend{
			MemoryBackend: mem,
			pointerKey:    pointerKey,
			onPutIfMatch: func(hctx context.Context, key string, data []byte) error {
				var m objstore.SnapshotManifest
				if key == pointerKey && json.Unmarshal(data, &m) == nil && m.GCLeaseID == "" && injectOnce.CompareAndSwap(true, false) {
					// Competing writer commits on top of the current pointer right
					// before our final pointer CAS so our CAS loses with a new
					// committed SnapshotID.
					writeWaveAndCheckpoint(t, d, "competing-cas", 3)
					comp, cerr := objstore.PublishIncrementalSnapshot(hctx, nil, dbDir, mem, prefix, nil, objstore.PublishOptions{
						SnapshotID: "20260101T000105Z-competing-cas",
					})
					if cerr != nil {
						return cerr
					}
					competingID = comp.SnapshotID
					writeWaveAndCheckpoint(t, d, "recapture-cas", 3)
					return objstore.ErrPreconditionFailed
				}
				return nil
			},
		}
		mgr, err := NewManager(Options{
			Backend:    racingBackend,
			BasePrefix: "casrecap",
			TargetsFn: func() []Target {
				return []Target{{
					Name:     "db",
					Prefix:   "db",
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
		if err != nil || sum.TargetsOK != 1 {
			t.Fatalf("RunOnce: sum=%+v err=%v", sum, err)
		}
		if stageCalls.Load() != 2 {
			t.Fatalf("stageCalls = %d, want 2 (recapture on competing CAS conflict)", stageCalls.Load())
		}
		rawPtr, _, err := mem.GetWithETag(ctx, pointerKey)
		if err != nil {
			t.Fatalf("GetWithETag: %v", err)
		}
		var ptr objstore.SnapshotManifest
		if err := json.Unmarshal(rawPtr, &ptr); err != nil {
			t.Fatalf("Unmarshal: %v", err)
		}
		if ptr.ParentSnapshotID != competingID {
			t.Fatalf("ParentSnapshotID = %q, want %q", ptr.ParentSnapshotID, competingID)
		}
	})

	t.Run("gc_with_zero_min_age_during_publish_restages_and_restores_cleanly", func(t *testing.T) {
		mem := objstore.NewMemoryBackend()
		prefix := "gcmin0/db"
		d, dbDir := openTestDB(t)
		writeWaveAndCheckpoint(t, d, "seed", 5)

		mgrSeed, err := NewManager(Options{
			Backend:    mem,
			BasePrefix: "gcmin0",
			TargetsFn: func() []Target {
				return []Target{{Name: "db", Prefix: "db", LocalDir: dbDir}}
			},
		})
		if err != nil {
			t.Fatalf("NewManager(seed): %v", err)
		}
		sumSeed, err := mgrSeed.RunOnce(ctx, "")
		if err != nil || sumSeed.TargetsOK != 1 {
			t.Fatalf("seed RunOnce: sum=%+v err=%v", sumSeed, err)
		}
		seedID := sumSeed.Results[0].LastSnapshotID

		// Advance DB with new data so attempt 0 stages new unreferenced objects.
		writeWaveAndCheckpoint(t, d, "postgc", 10)

		var (
			stageCalls atomic.Int64
			runGCOnce  atomic.Bool
		)
		runGCOnce.Store(true)
		pointerKey := prefix + "/" + objstore.DefaultManifestFileName
		gcRacingBackend := &casHookBackend{
			MemoryBackend: mem,
			pointerKey:    pointerKey,
			onPutIfMatch: func(hctx context.Context, key string, data []byte) error {
				// Trigger GarbageCollectRemote(MinObjectAge: 0) right AFTER
				// attempt 0 finished StageIncrementalSnapshot and BEFORE its
				// PublishManifestConditional acquires the publish lease!
				// This deletes the newly uploaded unreferenced meta.tar.zst and
				// segments while leaving SnapshotID unchanged and advancing the
				// pointer ETag.
				if key == pointerKey && runGCOnce.CompareAndSwap(true, false) {
					if _, gcErr := objstore.GarbageCollectRemote(hctx, mem, prefix, objstore.GCOptions{
						KeepRecentSnapshots: 2,
						MinObjectAge:        0,
					}); gcErr != nil {
						return gcErr
					}
				}
				return nil
			},
		}

		mgr, err := NewManager(Options{
			Backend:    gcRacingBackend,
			BasePrefix: "gcmin0",
			TargetsFn: func() []Target {
				return []Target{{
					Name:     "db",
					Prefix:   "db",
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
		if err != nil || sum.TargetsOK != 1 {
			t.Fatalf("RunOnce: sum=%+v err=%v", sum, err)
		}
		if stageCalls.Load() != 2 {
			t.Fatalf("stageCalls = %d, want 2 (must recapture and restage after intervening GC ETag change)", stageCalls.Load())
		}
		rawPtr, _, err := mem.GetWithETag(ctx, pointerKey)
		if err != nil {
			t.Fatalf("GetWithETag: %v", err)
		}
		var ptr objstore.SnapshotManifest
		if err := json.Unmarshal(rawPtr, &ptr); err != nil {
			t.Fatalf("Unmarshal: %v", err)
		}
		if ptr.ParentSnapshotID != seedID {
			t.Fatalf("ParentSnapshotID = %q, want %q", ptr.ParentSnapshotID, seedID)
		}
		// Committed snapshot MUST restore 100% cleanly (proving restage re-uploaded
		// all objects swept by the intervening MinObjectAge=0 GC).
		restoreDir := t.TempDir()
		if _, _, err := objstore.RestoreSnapshot(ctx, mem, prefix, restoreDir); err != nil {
			t.Fatalf("RestoreSnapshot after intervening MinObjectAge=0 GC failed: %v", err)
		}
	})
}

type casHookBackend struct {
	*objstore.MemoryBackend
	pointerKey   string
	onPutIfMatch func(ctx context.Context, key string, data []byte) error
}

func (b *casHookBackend) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return b.MemoryBackend.GetWithETag(ctx, key)
}

func (b *casHookBackend) PutIfMatch(ctx context.Context, key string, data []byte, ct, expectedETag string) (string, error) {
	if b.onPutIfMatch != nil {
		if err := b.onPutIfMatch(ctx, key, data); err != nil {
			return "", err
		}
	}
	return b.MemoryBackend.PutIfMatch(ctx, key, data, ct, expectedETag)
}

type countingObjectOpsBackend struct {
	*objstore.MemoryBackend
	objectStatCalls atomic.Int64
	objectPutCalls  atomic.Int64
}

func (b *countingObjectOpsBackend) GetWithETagRouted(ctx context.Context, key string) ([]byte, string, error) {
	return b.MemoryBackend.GetWithETag(ctx, key)
}

func (b *countingObjectOpsBackend) Stat(ctx context.Context, key string) (objstore.ObjectMeta, error) {
	if strings.Contains(key, "/objects/") {
		b.objectStatCalls.Add(1)
	}
	return b.MemoryBackend.Stat(ctx, key)
}

func (b *countingObjectOpsBackend) PutIfAbsent(ctx context.Context, key string, data []byte, ct string) (string, error) {
	if strings.Contains(key, "/objects/") {
		b.objectPutCalls.Add(1)
	}
	return b.MemoryBackend.PutIfAbsent(ctx, key, data, ct)
}

func TestManager_LiveDBStagedSourceIdentitiesReuseAndInodeReplace(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("inode replacement test uses Unix rename semantics")
	}
	ctx := context.Background()
	d, dbDir := openTestDB(t)
	writeWaveAndCheckpoint(t, d, "segwave", 25)

	cb := &countingObjectOpsBackend{MemoryBackend: objstore.NewMemoryBackend()}
	mgr, err := NewManager(Options{
		Backend:     cb,
		BasePrefix:  "srcids",
		StagingRoot: t.TempDir(),
		TargetsFn: func() []Target {
			return []Target{{
				Name:     "db",
				Prefix:   "db",
				LocalDir: dbDir,
				LiveDB:   d,
			}}
		},
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	// Run 1: uploads initial segments and records source-file identities.
	sum1, err := mgr.RunOnce(ctx, "")
	if err != nil || sum1.TargetsOK != 1 {
		t.Fatalf("Run 1: sum=%+v err=%v", sum1, err)
	}
	if sum1.Results[0].LastSegments == 0 {
		t.Fatalf("expected at least 1 remote segment in test DB")
	}

	// Run 2 (no writes): StagedSourceIdentities must allow O(delta) reuse with
	// ZERO object Stat/Put calls even though StageSnapshotDir created a fresh copy.
	cb.objectStatCalls.Store(0)
	cb.objectPutCalls.Store(0)
	sum2, err := mgr.RunOnce(ctx, "")
	if err != nil || sum2.TargetsOK != 1 {
		t.Fatalf("Run 2: sum=%+v err=%v", sum2, err)
	}
	if cb.objectStatCalls.Load() != 0 || cb.objectPutCalls.Load() != 0 {
		t.Fatalf("expected 0 object Stat/Put calls on unchanged LiveDB Run 2 via StagedSourceIdentities, got stat=%d put=%d",
			cb.objectStatCalls.Load(), cb.objectPutCalls.Load())
	}

	// Now close DB and replace a segment file in-place with the EXACT same size
	// and mtime but a different inode + different byte content. StageSnapshotDir
	// with PrivateClosed + OnSourceIdentities must reject reuse via os.SameFile!
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	rawPtr, _, err := cb.GetWithETag(ctx, "srcids/db/"+objstore.DefaultManifestFileName)
	if err != nil {
		t.Fatalf("GetWithETag: %v", err)
	}
	var prevManifest objstore.SnapshotManifest
	if err := json.Unmarshal(rawPtr, &prevManifest); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	// Restore the in-process manifest that holds localInfo from Run 2.
	mgr.mu.Lock()
	cachedPrev := mgr.targets["db"].prevManifest
	mgr.mu.Unlock()
	if cachedPrev == nil || len(cachedPrev.RemoteSegments) == 0 {
		t.Fatalf("expected cached prevManifest with segments")
	}
	segRel := cachedPrev.RemoteSegments[0].Path
	segPath := filepath.Join(dbDir, filepath.FromSlash(segRel))
	origInfo, err := os.Stat(segPath)
	if err != nil {
		t.Fatalf("Stat(%s): %v", segPath, err)
	}
	origBytes, err := os.ReadFile(segPath)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", segPath, err)
	}
	// Replace with different bytes of the exact same length and mtime on a new inode.
	replaced := make([]byte, len(origBytes))
	copy(replaced, origBytes)
	replaced[0] ^= 0xff
	tmpPath := segPath + ".replace-inode"
	if err := os.WriteFile(tmpPath, replaced, 0o600); err != nil {
		t.Fatalf("WriteFile replacement: %v", err)
	}
	if err := os.Chtimes(tmpPath, origInfo.ModTime(), origInfo.ModTime()); err != nil {
		t.Fatalf("Chtimes replacement: %v", err)
	}
	if err := os.Rename(tmpPath, segPath); err != nil {
		t.Fatalf("Rename replacement: %v", err)
	}
	_ = os.Remove(filepath.Join(dbDir, "LOCK"))
	_ = os.RemoveAll(filepath.Join(dbDir, "wal"))

	var ids3 *objstore.StagedSourceIdentities
	stageDir3, cleanup3, err := objstore.StageSnapshotDir(ctx, dbDir, objstore.StageDirOptions{
		StagingRoot:   t.TempDir(),
		PrivateClosed: true,
		VerifySnapshot: func(context.Context, string) error {
			return nil
		},
		OnSourceIdentities: func(ids *objstore.StagedSourceIdentities) {
			ids3 = ids
		},
	})
	if cleanup3 != nil {
		defer cleanup3()
	}
	if err != nil {
		t.Fatalf("StageSnapshotDir(replaced inode): %v", err)
	}
	cb.objectPutCalls.Store(0)
	m3, err := objstore.StageIncrementalSnapshot(ctx, nil, stageDir3, cb, "srcids/db", cachedPrev, objstore.PublishOptions{
		SnapshotID:             "20260101T000200Z-replaced",
		StagedSourceIdentities: ids3,
	})
	if err != nil {
		t.Fatalf("StageIncrementalSnapshot(replaced inode): %v", err)
	}
	if cb.objectPutCalls.Load() == 0 {
		t.Fatalf("expected replaced-inode segment with identical size+mtime to reject reuse and upload new bytes")
	}
	if m3.RemoteSegments[0].SHA256 == cachedPrev.RemoteSegments[0].SHA256 {
		t.Fatalf("expected new SHA256 after same-size same-mtime inode replacement, got unchanged %s", m3.RemoteSegments[0].SHA256)
	}
}

func TestManager_FailedLockedStageCleanupLogsReleasesLockAndSweeps(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX chmod-based transient cleanup failure test is skipped on Windows")
	}
	if os.Geteuid() == 0 {
		t.Skip("root bypasses chmod 0500 permission restrictions")
	}
	ctx := context.Background()
	mem := objstore.NewMemoryBackend()
	d, dbDir := openTestDB(t)
	writeWaveAndCheckpoint(t, d, "cleanup-sweep", 5)

	stagingRoot := t.TempDir()
	var (
		logMu      sync.Mutex
		logs       []string
		wrapperMu  sync.Mutex
		lockedWrap string
		breakOnce  atomic.Bool
	)
	breakOnce.Store(true)

	mgr, err := NewManager(Options{
		Backend:     mem,
		BasePrefix:  "sweepfail",
		StagingRoot: stagingRoot,
		Logf: func(format string, args ...any) {
			logMu.Lock()
			logs = append(logs, fmt.Sprintf(format, args...))
			logMu.Unlock()
		},
		TargetsFn: func() []Target {
			return []Target{{
				Name:     "db",
				Prefix:   "db",
				LocalDir: dbDir,
				LiveDB:   d,
				VerifySnapshot: func(_ context.Context, stageDir string) error {
					if breakOnce.CompareAndSwap(true, false) {
						// Make the stage wrapper dir read-only so cleanup() fails
						// transiently when attempting to delete its children.
						wrapDir := filepath.Dir(stageDir)
						wrapperMu.Lock()
						lockedWrap = wrapDir
						wrapperMu.Unlock()
						return os.Chmod(wrapDir, 0o500)
					}
					return nil
				},
			}}
		},
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer func() {
		wrapperMu.Lock()
		w := lockedWrap
		wrapperMu.Unlock()
		if w != "" {
			_ = os.Chmod(w, 0o700)
		}
	}()

	sum, err := mgr.RunOnce(ctx, "")
	if err != nil || sum.TargetsOK != 1 {
		t.Fatalf("RunOnce: sum=%+v err=%v", sum, err)
	}

	// (a) Verify OnCleanupError logged the transient cleanup error.
	logMu.Lock()
	joinedLogs := strings.Join(logs, "\n")
	logMu.Unlock()
	if !strings.Contains(joinedLogs, "stage cleanup error") {
		t.Fatalf("expected stage cleanup error to be logged, got logs:\n%s", joinedLogs)
	}

	// Restore permissions on the leftover stage wrapper directory.
	wrapperMu.Lock()
	wrapDir := lockedWrap
	wrapperMu.Unlock()
	if wrapDir == "" {
		t.Fatalf("expected VerifySnapshot to capture wrapper dir")
	}
	if err := os.Chmod(wrapDir, 0o700); err != nil {
		t.Fatalf("restore chmod 0700 on %q: %v", wrapDir, err)
	}

	// (b) & (c) Verify owner lock was released (not held forever) and follow-up
	// sweep during Stop() reclaims the leftover stage directory cleanly.
	mgr.Stop()

	entries, err := os.ReadDir(stagingRoot)
	if err != nil {
		t.Fatalf("ReadDir(%q): %v", stagingRoot, err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), "treedb-snap-") {
			t.Fatalf("expected stale stage artifact %q to be reclaimed after lock release and sweep, remaining=%v", entry.Name(), entries)
		}
	}
}

func requireSnapshotStagingSupported(t testing.TB) {
	t.Helper()
	switch runtime.GOOS {
	case "linux", "darwin", "windows":
		return
	default:
		t.Skipf("snapshot staging unsupported on %s", runtime.GOOS)
	}
}

func TestManager_LiveEncryptedTargetWithEncryptionKeyRing(t *testing.T) {
	ctx := context.Background()
	goodKey := bytes.Repeat([]byte{0x42}, 32)
	wrongKey := bytes.Repeat([]byte{0x99}, 32)
	goodKR, err := treedb.NewSingleKeyRing(1, goodKey)
	if err != nil {
		t.Fatalf("NewSingleKeyRing(good): %v", err)
	}
	wrongKR, err := treedb.NewSingleKeyRing(1, wrongKey)
	if err != nil {
		t.Fatalf("NewSingleKeyRing(wrong): %v", err)
	}

	encDir := filepath.Join(t.TempDir(), "enc-db")
	encOpts := treedb.OptionsForEmbedded(treedb.ProfileCommandWALDurable, encDir)
	encOpts.EncryptionKeyRing = goodKR
	encOpts.ValueLog.PointerThreshold = 64
	d, err := treedb.Open(encOpts)
	if err != nil {
		t.Fatalf("treedb.Open(encrypted): %v", err)
	}
	defer func() { _ = d.Close() }()
	wantVal := bytes.Repeat([]byte("backup-encrypted-secret-"), 24)
	if err := d.SetSync([]byte("enc-k1"), wantVal); err != nil {
		t.Fatalf("SetSync: %v", err)
	}

	t.Run("valid_keyring_publishes_cleanly_without_lock", func(t *testing.T) {
		requireSnapshotStagingSupported(t)
		mem := objstore.NewMemoryBackend()
		mgr, err := NewManager(Options{
			Backend:     mem,
			BasePrefix:  "encok",
			StagingRoot: t.TempDir(),
			TargetsFn: func() []Target {
				return []Target{{
					Name:              "enc",
					Prefix:            "enc",
					LocalDir:          encDir,
					LiveDB:            d,
					EncryptionKeyRing: goodKR,
				}}
			},
		})
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		sum, err := mgr.RunOnce(ctx, "")
		if err != nil || sum.TargetsOK != 1 {
			t.Fatalf("RunOnce(valid EncryptionKeyRing): sum=%+v err=%v", sum, err)
		}

		restoreDir := t.TempDir()
		if _, _, err := objstore.RestoreSnapshot(ctx, mem, "encok/enc", restoreDir); err != nil {
			t.Fatalf("RestoreSnapshot: %v", err)
		}
		if _, err := os.Lstat(filepath.Join(restoreDir, "LOCK")); !os.IsNotExist(err) {
			t.Fatalf("expected zero LOCK file in restored encrypted snapshot, stat err=%v", err)
		}
		roOpts := treedb.OptionsForEmbedded(treedb.ProfileCommandWALDurable, restoreDir)
		roOpts.ReadOnly = true
		roOpts.EncryptionKeyRing = goodKR
		ro, err := treedb.Open(roOpts)
		if err != nil {
			t.Fatalf("open restored encrypted snapshot: %v", err)
		}
		defer func() { _ = ro.Close() }()
		got, err := ro.Get([]byte("enc-k1"))
		if err != nil {
			t.Fatalf("Get restored key: %v", err)
		}
		if !bytes.Equal(got, wantVal) {
			t.Fatalf("restored value mismatch: got %d bytes, want %d bytes", len(got), len(wantVal))
		}
	})

	t.Run("wrong_keyring_fails_closed_and_uploads_nothing", func(t *testing.T) {
		requireSnapshotStagingSupported(t)
		mem := objstore.NewMemoryBackend()
		mgr, err := NewManager(Options{
			Backend:     mem,
			BasePrefix:  "encbad",
			StagingRoot: t.TempDir(),
			TargetsFn: func() []Target {
				return []Target{{
					Name:              "enc",
					Prefix:            "enc",
					LocalDir:          encDir,
					LiveDB:            d,
					EncryptionKeyRing: wrongKR,
				}}
			},
		})
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		sum, err := mgr.RunOnce(ctx, "")
		if err != nil {
			t.Fatalf("RunOnce run-level err: %v", err)
		}
		if sum.TargetsFailed != 1 || sum.TargetsOK != 0 {
			t.Fatalf("expected target failure with wrong keyring, got %+v", sum)
		}
		if !strings.Contains(sum.Results[0].LastError, "authentication failed") {
			t.Fatalf("expected encryption authentication failure in LastError, got %q", sum.Results[0].LastError)
		}
		page, err := mem.List(ctx, "", "", 0)
		if err != nil {
			t.Fatalf("List: %v", err)
		}
		if len(page.Objects) != 0 {
			t.Fatalf("expected 0 uploaded objects on wrong EncryptionKeyRing, got %v", page.Objects)
		}
	})

	t.Run("keyring_without_live_db_or_with_custom_stagedir_fails_closed", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			target Target
		}{
			{
				name: "no_live_db",
				target: Target{
					Name:              "enc",
					Prefix:            "enc",
					LocalDir:          encDir,
					EncryptionKeyRing: goodKR,
				},
			},
			{
				name: "custom_stagedir",
				target: Target{
					Name:              "enc",
					Prefix:            "enc",
					LocalDir:          encDir,
					LiveDB:            d,
					EncryptionKeyRing: goodKR,
					StageDir: func(context.Context) (string, func(), error) {
						return encDir, nil, nil
					},
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				mem := objstore.NewMemoryBackend()
				mgr, err := NewManager(Options{
					Backend:    mem,
					BasePrefix: "encunsupported",
					TargetsFn: func() []Target {
						return []Target{tc.target}
					},
				})
				if err != nil {
					t.Fatalf("NewManager: %v", err)
				}
				sum, err := mgr.RunOnce(ctx, "")
				if err != nil {
					t.Fatalf("RunOnce run-level err: %v", err)
				}
				if sum.TargetsFailed != 1 || !strings.Contains(sum.Results[0].LastError, errors.ErrUnsupported.Error()) {
					t.Fatalf("expected fail-closed ErrUnsupported, got %+v", sum)
				}
				page, err := mem.List(ctx, "", "", 0)
				if err != nil {
					t.Fatalf("List: %v", err)
				}
				if len(page.Objects) != 0 {
					t.Fatalf("expected 0 uploaded objects, got %v", page.Objects)
				}
			})
		}
	})
}

func TestManager_StopDrainsPendingCleanupsAfterRequestStopAlreadyExited(t *testing.T) {
	mem := objstore.NewMemoryBackend()
	mgr, err := NewManager(Options{Backend: mem})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	var drained atomic.Int64
	mgr.cleanupMu.Lock()
	mgr.pendingCleanups = append(mgr.pendingCleanups, func() bool {
		drained.Add(1)
		return true
	})
	mgr.cleanupMu.Unlock()

	// Simulate RequestStop() called when no loop or RunOnce is active (or
	// after both already exited): the first external Stop() must still run
	// drainPendingStageCleanups().
	mgr.RequestStop()
	if drained.Load() != 0 {
		t.Fatalf("RequestStop must not synchronously drain cleanups, got %d", drained.Load())
	}

	mgr.Stop()
	if drained.Load() != 1 {
		t.Fatalf("first Stop() after RequestStop() drained = %d, want 1", drained.Load())
	}
	// Second Stop() is a no-op.
	mgr.Stop()
	if drained.Load() != 1 {
		t.Fatalf("second Stop() drained = %d, want 1", drained.Load())
	}
}

func TestManager_StartStartupSweepRunsAsyncAndStopWaits(t *testing.T) {
	if runtime.GOOS != "linux" && runtime.GOOS != "darwin" {
		t.Skip("SweepStaleSnapshotStageDirs is only supported on linux and darwin")
	}
	ctx := context.Background()
	mem := objstore.NewMemoryBackend()

	for _, interval := range []time.Duration{0, time.Hour} {
		name := "manual_only"
		if interval > 0 {
			name = "periodic"
		}
		t.Run(name, func(t *testing.T) {
			notADir := filepath.Join(t.TempDir(), "not-a-dir")
			if err := os.WriteFile(notADir, []byte("file"), 0o600); err != nil {
				t.Fatalf("WriteFile: %v", err)
			}

			logEntered := make(chan struct{})
			releaseLog := make(chan struct{})
			var logOnce sync.Once
			mgr, err := NewManager(Options{
				Backend:     mem,
				Interval:    interval,
				StagingRoot: notADir,
				Logf: func(string, ...any) {
					logOnce.Do(func() {
						close(logEntered)
						<-releaseLog
					})
				},
			})
			if err != nil {
				t.Fatalf("NewManager: %v", err)
			}

			// Start() must return immediately without blocking on the startup sweep.
			startDone := make(chan struct{})
			go func() {
				mgr.Start(ctx)
				close(startDone)
			}()
			select {
			case <-startDone:
			case <-time.After(2 * time.Second):
				t.Fatalf("Start(%s) blocked waiting for startup staging sweep", name)
			}

			select {
			case <-logEntered:
			case <-time.After(3 * time.Second):
				t.Fatalf("background startup sweep did not execute")
			}

			// Stop() must wait until the background startup sweep finishes.
			stopDone := make(chan struct{})
			go func() {
				mgr.Stop()
				close(stopDone)
			}()
			select {
			case <-stopDone:
				t.Fatalf("Stop() returned before background startup sweep exited")
			case <-time.After(50 * time.Millisecond):
			}

			close(releaseLog)
			select {
			case <-stopDone:
			case <-time.After(3 * time.Second):
				t.Fatalf("Stop() did not finish after background startup sweep exited")
			}
		})
	}
}

func TestManager_LocklessCleanupBacklogFullDefersWithoutEvicting(t *testing.T) {
	requireSnapshotStagingSupported(t)
	ctx := context.Background()
	mem := objstore.NewMemoryBackend()
	d, dbDir := openTestDB(t)
	writeWaveAndCheckpoint(t, d, "backlog", 3)

	mgr, err := NewManager(Options{
		Backend:    mem,
		BasePrefix: "backlog",
		TargetsFn: func() []Target {
			return []Target{{
				Name:     "db",
				Prefix:   "db",
				LocalDir: dbDir,
				LiveDB:   d,
			}}
		},
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	var allowReclaim atomic.Bool
	var oldestReclaimed atomic.Bool
	var reclaimedCount atomic.Int64
	mgr.cleanupMu.Lock()
	for i := 0; i < maxPendingLocklessCleanups; i++ {
		idx := i
		mgr.pendingCleanups = append(mgr.pendingCleanups, func() bool {
			if !allowReclaim.Load() {
				return false
			}
			if idx == 0 {
				oldestReclaimed.Store(true)
			}
			reclaimedCount.Add(1)
			return true
		})
	}
	mgr.cleanupMu.Unlock()

	// While all 16 pending cleanups remain stuck, RunOnce must drain first,
	// refuse to create another lockless stage with ErrCleanupBacklogFull, and
	// preserve every existing entry (never evicting entry 0).
	sum1, err := mgr.RunOnce(ctx, "")
	if err != nil {
		t.Fatalf("RunOnce run-level err: %v", err)
	}
	if sum1.TargetsFailed != 1 || !strings.Contains(sum1.Results[0].LastError, ErrCleanupBacklogFull.Error()) {
		t.Fatalf("expected ErrCleanupBacklogFull, got %+v", sum1)
	}
	mgr.cleanupMu.Lock()
	gotPending := len(mgr.pendingCleanups)
	gotReserved := mgr.pendingCleanupsReserved
	mgr.cleanupMu.Unlock()
	if gotPending != maxPendingLocklessCleanups || gotReserved != 0 {
		t.Fatalf("pending=%d reserved=%d, want %d and 0", gotPending, gotReserved, maxPendingLocklessCleanups)
	}

	// Once transient failures clear, the next RunOnce drains all 16 pending
	// retries (including oldest entry 0) and succeeds.
	allowReclaim.Store(true)
	sum2, err := mgr.RunOnce(ctx, "")
	if err != nil || sum2.TargetsOK != 1 {
		t.Fatalf("RunOnce after backlog cleared: sum=%+v err=%v", sum2, err)
	}
	if !oldestReclaimed.Load() || reclaimedCount.Load() != maxPendingLocklessCleanups {
		t.Fatalf("oldestReclaimed=%v reclaimedCount=%d, want true and %d", oldestReclaimed.Load(), reclaimedCount.Load(), maxPendingLocklessCleanups)
	}
}

func TestManager_SafeLogfSerializedAcrossStartupSweepAndRunOnce(t *testing.T) {
	if runtime.GOOS != "linux" && runtime.GOOS != "darwin" {
		t.Skip("SweepStaleSnapshotStageDirs is only supported on linux and darwin")
	}
	ctx := context.Background()
	mem := objstore.NewMemoryBackend()

	// Point StagingRoot at a regular file so the background startup sweep logs
	// an error while RunOnce concurrently logs a target failure into the same
	// unsynchronized bytes.Buffer logger.
	notADir := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(notADir, []byte("file"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	var buf bytes.Buffer // intentionally unsynchronized to prove Manager serializes Logf
	mgr, err := NewManager(Options{
		Backend:     mem,
		StagingRoot: notADir,
		Logf: func(format string, args ...any) {
			fmt.Fprintf(&buf, format+"\n", args...)
		},
		TargetsFn: func() []Target {
			return []Target{{
				Name:     "missing",
				Prefix:   "missing",
				LocalDir: filepath.Join(t.TempDir(), "does-not-exist"),
			}}
		},
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	mgr.Start(ctx)
	_, _ = mgr.RunOnce(ctx, "")
	mgr.Stop()

	out := buf.String()
	if !strings.Contains(out, "stale staging sweep") {
		t.Fatalf("expected startup sweep log in output, got:\n%s", out)
	}
	if !strings.Contains(out, "backup failed") {
		t.Fatalf("expected RunOnce target failure log in output, got:\n%s", out)
	}
}

func TestManager_ReentrantLogfCallingRunOnceDoesNotDeadlock(t *testing.T) {
	ctx := context.Background()
	mem := objstore.NewMemoryBackend()
	notADir := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(notADir, []byte("x"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	var (
		mgr       *Manager
		reentered atomic.Bool
		inLogf    atomic.Int32
		overlap   atomic.Bool
		logMu     sync.Mutex
		logs      []string
		doneCh    = make(chan struct{})
	)
	var err error
	mgr, err = NewManager(Options{
		Backend:     mem,
		StagingRoot: notADir,
		Logf: func(format string, args ...any) {
			if inLogf.Add(1) > 1 {
				overlap.Store(true)
			}
			defer inLogf.Add(-1)
			logMu.Lock()
			logs = append(logs, fmt.Sprintf(format, args...))
			logMu.Unlock()
			if reentered.CompareAndSwap(false, true) {
				// Synchronously re-enter RunOnce (which also logs via safeLogf).
				_, _ = mgr.RunOnce(ctx, "")
				close(doneCh)
			}
		},
		TargetsFn: func() []Target {
			return []Target{{
				Name:     "missing",
				Prefix:   "missing",
				LocalDir: filepath.Join(t.TempDir(), "does-not-exist"),
			}}
		},
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	mgr.Start(ctx)
	select {
	case <-doneCh:
	case <-time.After(5 * time.Second):
		mgr.Stop()
		t.Fatal("re-entrant RunOnce from Logf deadlocked")
	}
	mgr.Stop()

	if overlap.Load() {
		t.Fatal("expected concurrent Logf invocations to remain serialized")
	}
	logMu.Lock()
	joined := strings.Join(logs, "\n")
	logMu.Unlock()
	if !strings.Contains(joined, "stale staging sweep") {
		t.Fatalf("expected startup sweep log, got:\n%s", joined)
	}
	if !strings.Contains(joined, "backup failed") {
		t.Fatalf("expected re-entrant RunOnce failure log, got:\n%s", joined)
	}
}

type panickingStringer struct{}

func (panickingStringer) String() string {
	panic("formatter boom")
}

func TestManager_PanickingQueuedLogArgDoesNotDeadlockSafeLogf(t *testing.T) {
	var (
		mgr     *Manager
		mu      sync.Mutex
		logs    []string
		entered atomic.Bool
	)
	mgr, err := NewManager(Options{
		Backend: objstore.NewMemoryBackend(),
		Logf: func(format string, args ...any) {
			if entered.CompareAndSwap(false, true) {
				// While logActive==true, enqueue a log whose String() panics
				// and a valid follow-up log.
				mgr.safeLogf("panic arg: %s", panickingStringer{})
				mgr.safeLogf("queued ok")
			}
			mu.Lock()
			logs = append(logs, fmt.Sprintf(format, args...))
			mu.Unlock()
		},
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	done := make(chan struct{})
	go func() {
		mgr.safeLogf("outer")
		mgr.safeLogf("after")
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("safeLogf deadlocked after panicking queued formatter")
	}

	mu.Lock()
	joined := strings.Join(logs, "\n")
	mu.Unlock()
	for _, want := range []string{"outer", "queued ok", "after"} {
		if !strings.Contains(joined, want) {
			t.Fatalf("missing %q in logs:\n%s", want, joined)
		}
	}
}
