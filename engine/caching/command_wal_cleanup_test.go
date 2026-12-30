package caching

import (
	"bytes"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	backenddb "treedb.dev/engine/db"
)

type checkpointBoundaryBackend struct {
	BackendDB
	err                error
	calls              int
	maintenanceErr     error
	maintenanceCalls   int
	prefixCloseErr     error
	prefixClosePending bool
	prefixCloseCalls   int
	cleanupComplete    bool
	cleanupErr         error
	cleanupCalls       int
	cleanupStarted     chan struct{}
	cleanupRelease     <-chan struct{}
	cleanupStartedOnce sync.Once
	checkpointStarted  chan struct{}
	checkpointRelease  <-chan struct{}
}

func (b *checkpointBoundaryBackend) Checkpoint() error {
	b.calls++
	if b.checkpointStarted != nil {
		close(b.checkpointStarted)
	}
	if b.checkpointRelease != nil {
		<-b.checkpointRelease
	}
	return b.err
}

func (b *checkpointBoundaryBackend) MaintainCommandWALCoveredPrefix() error {
	b.maintenanceCalls++
	return b.maintenanceErr
}

func (b *checkpointBoundaryBackend) PrepareCommandWALCoveredPrefixCleanup() (bool, error) {
	b.prefixCloseCalls++
	return b.prefixClosePending, b.prefixCloseErr
}

func (b *checkpointBoundaryBackend) CleanupCommandWALCoveredPrefix() (bool, error) {
	b.cleanupCalls++
	if b.cleanupStarted != nil {
		b.cleanupStartedOnce.Do(func() { close(b.cleanupStarted) })
	}
	if b.cleanupRelease != nil {
		<-b.cleanupRelease
	}
	return b.cleanupComplete, b.cleanupErr
}

func TestBackendSyncBoundaryTreatsStaleCleanupProofAsRetryable(t *testing.T) {
	backend := &checkpointBoundaryBackend{
		err: errors.Join(
			backenddb.ErrDurableWALCleanupProofStale,
			errors.New("command WAL cleanup snapshot stale"),
		),
	}

	if err := backendSyncBoundary(backend); err != nil {
		t.Fatalf("backendSyncBoundary error=%v, want durable checkpoint success with cleanup retained", err)
	}
	if backend.calls != 1 {
		t.Fatalf("checkpoint calls=%d, want 1", backend.calls)
	}
}

func TestBackendSyncBoundaryPropagatesUnexpectedCheckpointError(t *testing.T) {
	want := errors.New("checkpoint failed")
	backend := &checkpointBoundaryBackend{err: want}

	if err := backendSyncBoundary(backend); !errors.Is(err, want) {
		t.Fatalf("backendSyncBoundary error=%v, want %v", err, want)
	}
}

func TestBackendAutomaticMaintenanceBoundaryDoesNotForceCheckpoint(t *testing.T) {
	release := make(chan struct{})
	backend := &checkpointBoundaryBackend{
		checkpointStarted: make(chan struct{}),
	}

	if err := backendAutomaticMaintenanceBoundary(backend); err != nil {
		t.Fatalf("backendAutomaticMaintenanceBoundary: %v", err)
	}
	if backend.maintenanceCalls != 1 {
		t.Fatalf("covered-prefix calls=%d, want 1", backend.maintenanceCalls)
	}
	if backend.calls != 0 {
		t.Fatalf("checkpoint calls=%d, want 0", backend.calls)
	}

	backend.checkpointRelease = release
	explicitDone := make(chan error, 1)
	go func() { explicitDone <- backendSyncBoundary(backend) }()
	select {
	case <-backend.checkpointStarted:
	case <-time.After(withRaceTimeout(time.Second)):
		t.Fatal("explicit checkpoint did not reach held visible frontier")
	}
	select {
	case err := <-explicitDone:
		t.Fatalf("explicit checkpoint returned early: %v", err)
	default:
	}
	close(release)
	if err := <-explicitDone; err != nil {
		t.Fatalf("explicit checkpoint: %v", err)
	}
}

func TestCachingDBBackendCheckpointBoundaryUsesCoveredPrefixOnlyForExternalCommandWAL(t *testing.T) {
	for _, tc := range []struct {
		name               string
		automatic          bool
		externalCommandWAL bool
		wantCheckpoints    int
		wantPrefixCloseOps int
	}{
		{name: "automatic legacy", automatic: true, wantCheckpoints: 1},
		{name: "automatic external command WAL", automatic: true, externalCommandWAL: true, wantPrefixCloseOps: 1},
		{name: "explicit external command WAL", externalCommandWAL: true, wantCheckpoints: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backend := &checkpointBoundaryBackend{}
			db := &DB{backend: backend, externalCommandWAL: tc.externalCommandWAL}
			if err := db.backendCheckpointBoundary(tc.automatic); err != nil {
				t.Fatalf("backendCheckpointBoundary: %v", err)
			}
			if got := backend.calls; got != tc.wantCheckpoints {
				t.Fatalf("checkpoint calls=%d want %d", got, tc.wantCheckpoints)
			}
			if got := backend.prefixCloseCalls; got != tc.wantPrefixCloseOps {
				t.Fatalf("covered-prefix close calls=%d want %d", got, tc.wantPrefixCloseOps)
			}
		})
	}
}

func TestAutoCheckpointCoveredPrefixCleanupRunsAfterWriterAdmissionRelease(t *testing.T) {
	releaseCleanup := make(chan struct{})
	backend := &checkpointBoundaryBackend{
		BackendDB:          NewMockBackend(),
		prefixClosePending: true,
		cleanupComplete:    true,
		cleanupStarted:     make(chan struct{}),
		cleanupRelease:     releaseCleanup,
	}
	database, err := Open(t.TempDir(), backend, Options{
		ExternalCommandWAL: true,
		FlushThreshold:     1 << 30,
		JournalLanes:       1,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = database.Close() }()
	database.SetCommandWALCheckpointCutoverHook(func() {})
	database.SetAutoCheckpointWALBytesHook(func() int64 { return 1 })
	writePoint := func(key string) error {
		return database.SetAfterCommandWALAppend([]byte(key), []byte("value"), func() error { return nil })
	}
	if err := writePoint("pre-cut"); err != nil {
		t.Fatalf("seed write: %v", err)
	}

	// Hold flushMu until the automatic checkpoint reaches its pre-admission
	// wait. This wall belongs to the whole worker pass, not to writer admission.
	database.flushMu.Lock()
	flushMuHeld := true
	defer func() {
		if flushMuHeld {
			database.flushMu.Unlock()
		}
	}()
	done := make(chan struct{})
	go func() {
		database.maybeAutoCheckpoint(0, autoCheckpointModeForce)
		close(done)
	}()
	deadline := time.After(withRaceTimeout(2 * time.Second))
	for database.checkpointFlushPreemptRequests.Load() == 0 {
		select {
		case <-deadline:
			t.Fatal("automatic checkpoint did not reach pre-admission flush wait")
		default:
			runtimeGosched()
		}
	}
	preAdmissionHoldStart := time.Now()
	time.Sleep(25 * time.Millisecond)
	preAdmissionHold := time.Since(preAdmissionHoldStart)
	database.flushMu.Unlock()
	flushMuHeld = false
	select {
	case <-backend.cleanupStarted:
	case <-time.After(withRaceTimeout(2 * time.Second)):
		t.Fatal("post-release cleanup did not start")
	}
	if database.checkpointing.Load() {
		t.Fatal("post-release cleanup still owns cache checkpoint admission")
	}
	postReleaseHoldStart := time.Now()
	time.Sleep(25 * time.Millisecond)

	writeDone := make(chan error, 1)
	go func() { writeDone <- writePoint("post-cut") }()
	select {
	case err := <-writeDone:
		if err != nil {
			t.Fatalf("post-cut write: %v", err)
		}
	case <-time.After(withRaceTimeout(2 * time.Second)):
		t.Fatal("post-cut write blocked behind cleanup")
	}
	// Automatic requests that arrive while cleanup is active coalesce into one
	// later debt bit; the completing pass must not clear it.
	database.requestCommandWALCleanup()
	database.requestCommandWALCleanup()
	postReleaseHold := time.Since(postReleaseHoldStart)
	close(releaseCleanup)
	select {
	case <-done:
	case <-time.After(withRaceTimeout(2 * time.Second)):
		t.Fatal("automatic checkpoint did not finish after cleanup release")
	}
	total, critical := database.autoCheckpointLastDurNanos.Load(), int64(database.checkpointStageAutoCriticalSection.maxNs.Load())
	wantExcluded := preAdmissionHold + postReleaseHold - 5*time.Millisecond
	if excluded := time.Duration(total - critical); excluded < wantExcluded {
		t.Fatalf("automatic checkpoint duration=%d critical section=%d excluded=%s want at least held pre-admission+post-release wall %s", total, critical, excluded, wantExcluded)
	}
	if !database.commandWALCleanupPending.Load() {
		t.Fatal("cleanup completion dropped debt requested while the pass was active")
	}
	database.runPendingCommandWALCleanup()
	if got := backend.cleanupCalls; got != 2 {
		t.Fatalf("cleanup calls=%d want one active pass plus one coalesced later pass", got)
	}
	if database.commandWALCleanupPending.Load() {
		t.Fatal("cleanup debt remained after later pass")
	}
	if got := database.commandWALCleanupCoalesced.Load(); got != 1 {
		t.Fatalf("requests coalesced while cleanup active=%d want 1", got)
	}
}

func TestAutoCheckpointCoveredPrefixCleanupCoalescesAndRetries(t *testing.T) {
	backend := &checkpointBoundaryBackend{cleanupComplete: false}
	database := &DB{backend: backend}
	baseNow := time.Now()
	var offsetNanos atomic.Int64
	nowFn := func() time.Time {
		return baseNow.Add(time.Duration(offsetNanos.Load()))
	}
	database.commandWALCleanupNow.Store(&nowFn)

	database.requestCommandWALCleanup()
	database.requestCommandWALCleanup()
	database.requestCommandWALCleanup()

	database.runPendingCommandWALCleanup()
	if got := backend.cleanupCalls; got != 1 {
		t.Fatalf("cleanup calls after coalesced request=%d want 1", got)
	}
	if !database.commandWALCleanupPending.Load() {
		t.Fatal("retryable cleanup outcome dropped debt")
	}
	if got := database.commandWALCleanupCoalesced.Load(); got != 2 {
		t.Fatalf("coalesced requests=%d want 2", got)
	}

	// Before the backoff deadline expires, an immediate retry must be skipped.
	backend.cleanupComplete = true
	database.runPendingCommandWALCleanup()
	if got := backend.cleanupCalls; got != 1 {
		t.Fatalf("cleanup calls before backoff deadline=%d want 1", got)
	}

	// Advance past the 250ms initial backoff deadline and verify retry succeeds.
	offsetNanos.Store(int64(defaultCommandWALCleanupBackoffMin + time.Millisecond))
	database.runPendingCommandWALCleanup()
	if got := backend.cleanupCalls; got != 2 {
		t.Fatalf("cleanup calls after backoff expiry=%d want 2", got)
	}
	if database.commandWALCleanupPending.Load() {
		t.Fatal("cleanup debt remained after retry succeeded")
	}

	// Rising WAL pressure (>= maxWAL/2) during backoff allows ONE early retry,
	// while a second wake under sustained pressure still respects backoff.
	backend.cleanupComplete = false
	database.autoCheckpointWorkerMaxWALBytes.Store(1000)
	var walBytes atomic.Int64
	walBytes.Store(100)
	database.SetAutoCheckpointWALBytesHook(func() int64 { return walBytes.Load() })
	database.requestCommandWALCleanup()
	database.runPendingCommandWALCleanup() // fails, enters backoff
	if got := backend.cleanupCalls; got != 3 {
		t.Fatalf("cleanup calls after failure=%d want 3", got)
	}
	// Still below half-budget during backoff -> skipped.
	database.runPendingCommandWALCleanup()
	if got := backend.cleanupCalls; got != 3 {
		t.Fatalf("cleanup calls below half-budget during backoff=%d want 3", got)
	}
	// Cross half-budget -> triggers ONE early retry.
	walBytes.Store(600)
	database.runPendingCommandWALCleanup()
	if got := backend.cleanupCalls; got != 4 {
		t.Fatalf("cleanup calls after crossing half-budget during backoff=%d want 4", got)
	}
	// Subsequent wake while still in backoff and under sustained pressure must
	// respect backoff rather than busy-spinning on every write wake.
	database.runPendingCommandWALCleanup()
	if got := backend.cleanupCalls; got != 4 {
		t.Fatalf("cleanup calls on second sustained-pressure wake during backoff=%d want 4", got)
	}
	// Once backoff expires and blocker clears, retry succeeds and resets pressure gate.
	backend.cleanupComplete = true
	offsetNanos.Add(int64(defaultCommandWALCleanupBackoffMax + time.Millisecond))
	database.runPendingCommandWALCleanup()
	if got := backend.cleanupCalls; got != 5 {
		t.Fatalf("cleanup calls after sustained-pressure backoff expiry=%d want 5", got)
	}
	if database.commandWALCleanupPending.Load() {
		t.Fatal("cleanup debt remained after final retry succeeded")
	}
	if got := database.commandWALCleanupCompletions.Load(); got != 2 {
		t.Fatalf("cleanup completions=%d want 2", got)
	}
	if got := database.commandWALCleanupBackoffUntil.Load(); got != nil {
		t.Fatalf("backoff deadline=%v want nil after success", *got)
	}
}

func TestAutoCheckpointCoveredPrefixCleanupFailureRetainsDebtAndReports(t *testing.T) {
	want := errors.New("namespace sync failed")
	backend := &checkpointBoundaryBackend{cleanupErr: want}
	database := &DB{backend: backend}
	database.requestCommandWALCleanup()
	database.runPendingCommandWALCleanup()

	if !database.commandWALCleanupPending.Load() {
		t.Fatal("unexpected cleanup failure dropped debt")
	}
	if err := database.backgroundError(); !errors.Is(err, want) {
		t.Fatalf("background error=%v want %v", err, want)
	}
}

func TestBackendAutomaticMaintenanceBoundaryRetainsStaleCleanupProof(t *testing.T) {
	backend := &checkpointBoundaryBackend{maintenanceErr: backenddb.ErrDurableWALCleanupProofStale}

	if err := backendAutomaticMaintenanceBoundary(backend); err != nil {
		t.Fatalf("backendAutomaticMaintenanceBoundary error=%v, want stale proof retained for retry", err)
	}
}

func TestCachingDBCheckpointCleanupTreatsStaleProofAsRetryable(t *testing.T) {
	database := &DB{}
	calls := 0
	database.SetCommandWALCheckpointCleanupHook(func(bool) error {
		calls++
		return backenddb.ErrDurableWALCleanupProofStale
	})

	if err := database.cleanupCommandWALCheckpoint(true); err != nil {
		t.Fatalf("cleanupCommandWALCheckpoint error=%v, want stale proof retained for retry", err)
	}
	if calls != 1 {
		t.Fatalf("cleanup hook calls=%d, want 1", calls)
	}
}

func TestCachingDBCheckpointCleanupPropagatesUnexpectedError(t *testing.T) {
	want := errors.New("cleanup failed")
	database := &DB{}
	database.SetCommandWALCheckpointCleanupHook(func(bool) error { return want })

	if err := database.cleanupCommandWALCheckpoint(true); !errors.Is(err, want) {
		t.Fatalf("cleanupCommandWALCheckpoint error=%v, want %v", err, want)
	}
}

func TestAutoCheckpointLoop_IdleOnlySmallWritesAndTimerlessCommandWALCleanup(t *testing.T) {
	t.Run("idle-only-small-writes-below-1mib-coalescing-threshold", func(t *testing.T) {
		dir := t.TempDir()
		backend := NewMockBackend()
		db, err := Open(dir, backend, Options{
			FlushThreshold:           16 << 20,
			ValueLogPointerThreshold: 16 << 20,
			JournalLanes:             1,
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = db.Close() }()
		db.testSkipVlogCheckpointKick = true

		var fakeWALBytes atomic.Int64
		db.SetAutoCheckpointWALBytesHook(func() int64 {
			return fakeWALBytes.Load()
		})
		// interval=0, maxWALBytes=0, idleInterval=40ms (idle-only mode).
		db.StartAutoCheckpoint(0, 0, 40*time.Millisecond)

		db.autoCheckpointMu.Lock()
		initiallyRunning := db.autoCheckpointWorkerRunning
		db.autoCheckpointMu.Unlock()
		if initiallyRunning {
			t.Fatal("expected autoCheckpointLoop parked at 0 Hz when clean")
		}

		// Simulate a write whose WAL byte growth is >= minIdleCheckpointWALBytes (1 MiB)
		// for idle eligibility, OR test small incremental writes: first set hook to
		// minIdleCheckpointWALBytes + 4 KiB, but pre-seed autoCheckpointLastWALBytes
		// so noteAutoCheckpointWALGrowth does NOT send on autoCheckpointWriteCh!
		targetBytes := db.minIdleCheckpointWALBytes() + (4 << 10)
		db.autoCheckpointLastWALBytes.Store(targetBytes)
		fakeWALBytes.Store(targetBytes)
		db.SetAutoCheckpointWALBytesHook(func() int64 {
			// Clear fake WAL bytes once Checkpoint runs.
			if db.checkpointRuns.Load() > 0 {
				return 0
			}
			return targetBytes
		})

		if err := db.Set([]byte("idle-only-k"), []byte("small-val")); err != nil {
			t.Fatalf("Set: %v", err)
		}

		deadline := time.Now().Add(withRaceTimeout(2 * time.Second))
		for db.autoCheckpointCount.Load() == 0 || autoCheckpointReasonString(db.autoCheckpointLastReason.Load()) != "idle" {
			if time.Now().After(deadline) {
				t.Fatalf("idle-only autoCheckpointLoop never completed idle pass without autoCheckpointWriteCh (count=%d reason=%q timersArmed=%t)",
					db.autoCheckpointCount.Load(), autoCheckpointReasonString(db.autoCheckpointLastReason.Load()), db.autoCheckpointTimersArmed.Load())
			}
			time.Sleep(10 * time.Millisecond)
		}
		if got := autoCheckpointReasonString(db.autoCheckpointLastReason.Load()); got != "idle" {
			t.Fatalf("autoCheckpointLastReason=%q want idle", got)
		}

		// After WAL bytes drop to 0, worker must return to 0-Hz parked state.
		deadline = time.Now().Add(withRaceTimeout(2 * time.Second))
		for {
			db.autoCheckpointMu.Lock()
			running := db.autoCheckpointWorkerRunning
			db.autoCheckpointMu.Unlock()
			if !running && !db.autoCheckpointTimersArmed.Load() {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("expected autoCheckpointLoop to park at 0 Hz after clean idle checkpoint (running=%t timersArmed=%t)", running, db.autoCheckpointTimersArmed.Load())
			}
			time.Sleep(10 * time.Millisecond)
		}
	})

	t.Run("timerless-size-only-worker-drains-and-retries-command-wal-cleanup", func(t *testing.T) {
		backend := newRetryOnceCleanupBackend()
		db, err := Open(t.TempDir(), backend, Options{
			ExternalCommandWAL: true,
			FlushThreshold:     16 << 20,
			JournalLanes:       1,
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = db.Close() }()

		// Size-only auto-checkpoint worker (interval == 0 && idleInterval == 0) with 0 WAL bytes.
		db.SetAutoCheckpointWALBytesHook(func() int64 { return 0 })
		db.StartAutoCheckpoint(0, 1<<30, 0)

		db.requestCommandWALCleanup()

		deadline := time.Now().Add(withRaceTimeout(3 * time.Second))
		for db.commandWALCleanupCompletions.Load() == 0 {
			if time.Now().After(deadline) {
				t.Fatalf("timerless autoCheckpointLoop stranded commandWALCleanupPending=%t calls=%d retries=%d",
					db.commandWALCleanupPending.Load(), backend.calls.Load(), db.commandWALCleanupRetries.Load())
			}
			time.Sleep(15 * time.Millisecond)
		}
		if got := backend.calls.Load(); got < 2 {
			t.Fatalf("expected initial incomplete attempt + bounded retry (>=2 calls), got %d", got)
		}
		if db.commandWALCleanupPending.Load() {
			t.Fatal("expected commandWALCleanupPending cleared after retry completion")
		}

		// Once cleanup completes and WAL bytes == 0, worker parks at 0 Hz again.
		deadline = time.Now().Add(withRaceTimeout(2 * time.Second))
		for {
			db.autoCheckpointMu.Lock()
			running := db.autoCheckpointWorkerRunning
			db.autoCheckpointMu.Unlock()
			if !running && !db.autoCheckpointTimersArmed.Load() {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("expected timerless worker to park after cleanup completion (running=%t timersArmed=%t)", running, db.autoCheckpointTimersArmed.Load())
			}
			time.Sleep(10 * time.Millisecond)
		}
	})

	t.Run("trigger-auto-checkpoint-enqueues-under-worker-mutex", func(t *testing.T) {
		dir := t.TempDir()
		backend := NewMockBackend()
		db, err := Open(dir, backend, Options{
			FlushThreshold:           16 << 20,
			ValueLogPointerThreshold: 16 << 20,
			JournalLanes:             1,
		})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = db.Close() }()
		db.testSkipVlogCheckpointKick = true

		// Size-only mode (interval=0, idleInterval=0) so worker parks immediately after draining.
		db.StartAutoCheckpoint(0, 1<<30, 0)
		if err := db.Set([]byte("force-k"), bytes.Repeat([]byte("f"), 64<<10)); err != nil {
			t.Fatalf("Set: %v", err)
		}
		db.TriggerAutoCheckpoint()

		deadline := time.Now().Add(withRaceTimeout(2 * time.Second))
		for db.autoCheckpointCount.Load() == 0 || autoCheckpointReasonString(db.autoCheckpointLastReason.Load()) != "force" {
			if time.Now().After(deadline) {
				t.Fatalf("TriggerAutoCheckpoint did not run force pass (count=%d reason=%q)",
					db.autoCheckpointCount.Load(), autoCheckpointReasonString(db.autoCheckpointLastReason.Load()))
			}
			time.Sleep(10 * time.Millisecond)
		}
	})
}

type retryOnceCleanupBackend struct {
	BackendDB
	calls atomic.Int32
}

func newRetryOnceCleanupBackend() *retryOnceCleanupBackend {
	return &retryOnceCleanupBackend{BackendDB: NewMockBackend()}
}

func (b *retryOnceCleanupBackend) PrepareCommandWALCoveredPrefixCleanup() (bool, error) {
	return true, nil
}

func (b *retryOnceCleanupBackend) CleanupCommandWALCoveredPrefix() (bool, error) {
	return b.calls.Add(1) >= 2, nil
}
