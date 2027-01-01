package backup

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"treedb.dev/objstore"
	"treedb.dev/objstore/meter"
)

// Default scheduler settings exported for callers constructing Options.
// NewManager preserves explicit zero values so callers can disable periodic
// ticking (Interval <= 0), disable GC (KeepRecentSnapshots == 0), or disable
// object-age grace windows (MinObjectAge == 0).
const (
	DefaultInterval = time.Hour

	maxPublishCASRetries = 3
)

// ErrRunInProgress is returned by RunOnce when another backup cycle is already
// executing so callers (such as HTTP handlers) can respond without blocking.
var ErrRunInProgress = errors.New("backup: backup run already in progress")

// ErrManagerStopped is returned by RunOnce when Stop has been called on the
// manager so shutdown can never race with newly admitted backup cycles.
var ErrManagerStopped = errors.New("backup: manager stopped")

// ErrTargetNotFound is returned by RunOnce when a non-empty target filter
// matches no target in the validated inventory.
var ErrTargetNotFound = errors.New("backup: target not found")

// ErrCleanupBacklogFull is returned when pending lockless stage-directory
// cleanup retries are at capacity and cannot be drained, deferring new staging
// rather than dropping an existing cleanup retry.
var ErrCleanupBacklogFull = errors.New("backup: pending stage cleanup backlog full")

// Target describes a single local TreeDB database directory to back up.
type Target struct {
	// Name uniquely identifies the target. Required (empty/whitespace names
	// are rejected).
	Name string

	// Prefix is joined under Options.BasePrefix for this target's remote keys.
	// Must be a safe relative path without leading '/', '\', or '..'.
	Prefix string

	// LocalDir is the exact physical TreeDB DBDir (not a parent directory).
	LocalDir string

	// LiveDB optionally supplies the live TreeDB handle bound to LocalDir.
	// When non-nil and StageDir is nil, Manager automatically captures an
	// isolated physical snapshot copy via objstore.StageSnapshotDir (using
	// Options.StagingRoot, Options.StagingMaxBytes, and VerifySnapshot).
	LiveDB objstore.StageLiveDB

	// VerifySnapshot optionally verifies the isolated staged snapshot copy
	// (threaded into objstore.StageDirOptions.VerifySnapshot).
	VerifySnapshot func(ctx context.Context, stagedDir string) error

	// EncryptionKeyRing optionally supplies the TreeDB encryption key ring for
	// built-in encrypted snapshot verification via objstore.StageSnapshotDir
	// (threaded into objstore.StageDirOptions.EncryptionKeyRing when LiveDB is
	// non-nil and StageDir is nil). Setting EncryptionKeyRing when StageDir is
	// set or LiveDB is nil fails closed with errors.ErrUnsupported so the key
	// ring is never silently ignored.
	EncryptionKeyRing objstore.EncryptionKeyRing

	// Checkpoint is an optional fallback barrier used when neither StageDir nor
	// LiveDB is provided.
	Checkpoint func(ctx context.Context) error

	// StageDir optionally overrides snapshot staging completely. When set,
	// StageDir supersedes LiveDB and Checkpoint.
	StageDir func(ctx context.Context) (dir string, cleanup func(), err error)
}

// Options configures a Manager.
type Options struct {
	// Backend is the capability-exact objstore.Backend (typically returned by
	// meter.WrapBackend, meter.NewProviderMeteredBackend, or Config.OpenBackend).
	// Required.
	Backend objstore.Backend

	// Meter is optional. When non-nil, Status includes Meter.Snapshot() and
	// EstimatedCost computed against TotalStoredBytes.
	Meter *meter.MeteredBackend

	// BasePrefix is prepended to each Target.Prefix.
	BasePrefix string

	// Interval sets the periodic backup cadence. Values <= 0 disable the
	// background ticker (manual RunOnce calls remain enabled).
	Interval time.Duration

	// KeepRecentSnapshots controls remote GC retention. 0 disables GC.
	KeepRecentSnapshots int

	// DisableGC explicitly disables remote GC (forcing KeepRecentSnapshots to 0
	// even when Config.NewManager would otherwise apply Config defaults).
	DisableGC bool

	// MinObjectAge skips deleting GC candidates younger than MinObjectAge.
	MinObjectAge time.Duration

	// VerifyPriorObjects forces StageIncrementalSnapshot to Stat reused
	// objects before skipping upload.
	VerifyPriorObjects bool

	// MaxTargetsPerRun caps the number of targets processed per RunOnce call.
	// 0 processes all matching targets.
	MaxTargetsPerRun int

	// UploadConcurrency bounds concurrent segment/asset uploads during staging.
	// 0 uses objstore's backend default.
	UploadConcurrency int

	// StagingRoot is an optional dedicated directory under which
	// objstore.StageSnapshotDir creates temporary treedb-snap-* copies. When
	// non-empty, Start performs a best-effort objstore.SweepStaleSnapshotStageDirs.
	StagingRoot string

	// StagingMaxBytes optionally bounds bytes copied by objstore.StageSnapshotDir.
	// 0 means unbounded.
	StagingMaxBytes int64

	// TempDir optionally overrides the scratch directory used by
	// objstore.StageIncrementalSnapshot when spooling immutable upload copies.
	TempDir string

	// TargetsFn is evaluated on each RunOnce so dynamically mounted targets
	// are discovered without recreating Manager.
	TargetsFn func() []Target

	// Logf optionally receives informational and error log messages.
	// Concurrent calls are serialized per Manager; re-entrant calls back into
	// Manager (such as RunOnce) from within Logf will not deadlock.
	Logf func(format string, args ...any)
}

// TargetStatus holds the latest recorded backup and GC state for one target.
type TargetStatus struct {
	Name           string    `json:"name"`
	Prefix         string    `json:"prefix"`
	LocalDir       string    `json:"local_dir"`
	LastAttemptAt  time.Time `json:"last_attempt_at,omitempty"`
	LastSuccessAt  time.Time `json:"last_success_at,omitempty"`
	LastDurationMs int64     `json:"last_duration_ms"`
	LastSnapshotID string    `json:"last_snapshot_id,omitempty"`
	// LastTotalBytes is the logical size of the latest snapshot
	// (manifest.MetaBytes + sum(RemoteSegments[].Bytes) + sum(RemoteColumnAssets[].Bytes)),
	// not the deduplicated total across retained snapshots in the bucket.
	LastTotalBytes int64  `json:"last_total_bytes"`
	LastMetaBytes  int64  `json:"last_meta_bytes"`
	LastSegments   int    `json:"last_segments"`
	LastGCDeleted  int    `json:"last_gc_deleted"`
	LastGCError    string `json:"last_gc_error,omitempty"`
	LastError      string `json:"last_error,omitempty"`
	RunsOK         uint64 `json:"runs_ok"`
	RunsFailed     uint64 `json:"runs_failed"`
}

// RunSummary summarizes a single RunOnce execution.
type RunSummary struct {
	StartedAt     time.Time      `json:"started_at"`
	CompletedAt   time.Time      `json:"completed_at"`
	DurationMs    int64          `json:"duration_ms"`
	TargetsRun    int            `json:"targets_run"`
	TargetsOK     int            `json:"targets_ok"`
	TargetsFailed int            `json:"targets_failed"`
	GCDeleted     int            `json:"gc_deleted"`
	GCErrors      int            `json:"gc_errors"`
	Results       []TargetStatus `json:"results"`
}

// Status is a lock-safe deep-copy snapshot of Manager state and telemetry.
type Status struct {
	Enabled             bool                `json:"enabled"`
	Running             bool                `json:"running"`
	BasePrefix          string              `json:"base_prefix,omitempty"`
	IntervalSec         float64             `json:"interval_sec"`
	KeepRecentSnapshots int                 `json:"keep_recent_snapshots"`
	LastRunAt           time.Time           `json:"last_run_at,omitempty"`
	NextRunAt           time.Time           `json:"next_run_at,omitempty"`
	Targets             []TargetStatus      `json:"targets"`
	Meter               *meter.Snapshot     `json:"meter,omitempty"`
	EstimatedCost       *meter.CostEstimate `json:"estimated_cost,omitempty"`
	// TotalStoredBytes is the sum of each target's LastTotalBytes (latest
	// snapshot logical bytes per target, not deduplicated bucket total).
	TotalStoredBytes int64 `json:"total_stored_bytes"`
}

type targetState struct {
	status         TargetStatus
	prevManifest   *objstore.SnapshotManifest
	fullPrefix     string
	localDir       string
	lastAttemptSeq uint64
}

type prefixLockEntry struct {
	mu   sync.Mutex
	refs int
}

// Manager runs periodic and on-demand incremental object-storage snapshot
// backups and garbage collection. Staging, publication, and GC are serialized
// per canonical prefix via bounded ref-counted per-manager locks and, when the
// backend implements ConditionalBackend and GetWithETagBackend, published via
// StageIncrementalSnapshot + PublishManifestConditional with CAS retries and
// remote GC lease coordination.
type Manager struct {
	opts       Options
	basePrefix string

	runMu sync.Mutex // non-blocking TryLock serializes RunOnce cycles

	prefixLocksMu sync.Mutex
	prefixLocks   map[string]*prefixLockEntry

	lifeMu           sync.Mutex
	started          bool
	stopping         bool
	stopped          bool
	shutdownComplete bool
	swept            bool
	loopGen          uint64
	cancel           context.CancelFunc
	loopDone         chan struct{}
	sweepDone        chan struct{}
	activeRunCancel  context.CancelFunc
	activeRunDone    chan struct{}
	stopDone         chan struct{}

	mu           sync.Mutex
	running      bool
	lastRunAt    time.Time
	nextRunAt    time.Time
	gcSkipLogged bool
	attemptSeq   uint64
	targets      map[string]*targetState

	cleanupMu               sync.Mutex
	needsSweep              bool
	pendingCleanups         []func() bool
	pendingCleanupsReserved int

	logMu     sync.Mutex
	logActive bool
	logQueue  []queuedLog
}

type queuedLog struct {
	format string
	args   []any
}

const maxPendingLocklessCleanups = 16

// NewManager validates opts and constructs a Manager without starting any
// background goroutine.
func NewManager(opts Options) (*Manager, error) {
	if opts.Backend == nil {
		return nil, errors.New("backup: backend is required")
	}
	basePrefix, err := validateAndNormalizePrefix(opts.BasePrefix)
	if err != nil {
		return nil, fmt.Errorf("backup: invalid base prefix: %w", err)
	}
	if opts.KeepRecentSnapshots < 0 {
		return nil, fmt.Errorf("backup: keep_recent_snapshots must be >= 0 (got %d)", opts.KeepRecentSnapshots)
	}
	if opts.DisableGC {
		opts.KeepRecentSnapshots = 0
	}
	if opts.MinObjectAge < 0 {
		return nil, fmt.Errorf("backup: min_object_age must be >= 0 (got %s)", opts.MinObjectAge)
	}
	if opts.MaxTargetsPerRun < 0 {
		return nil, fmt.Errorf("backup: max_targets_per_run must be >= 0 (got %d)", opts.MaxTargetsPerRun)
	}
	if opts.UploadConcurrency < 0 {
		return nil, fmt.Errorf("backup: upload_concurrency must be >= 0 (got %d)", opts.UploadConcurrency)
	}
	if opts.StagingMaxBytes < 0 {
		return nil, fmt.Errorf("backup: staging_max_bytes must be >= 0 (got %d)", opts.StagingMaxBytes)
	}
	opts.StagingRoot = strings.TrimSpace(opts.StagingRoot)
	opts.TempDir = strings.TrimSpace(opts.TempDir)
	return &Manager{
		opts:        opts,
		basePrefix:  basePrefix,
		prefixLocks: make(map[string]*prefixLockEntry),
		targets:     make(map[string]*targetState),
	}, nil
}

func (m *Manager) lockPrefix(fullPrefix string) func() {
	m.prefixLocksMu.Lock()
	entry, ok := m.prefixLocks[fullPrefix]
	if !ok {
		entry = &prefixLockEntry{}
		m.prefixLocks[fullPrefix] = entry
	}
	entry.refs++
	m.prefixLocksMu.Unlock()

	entry.mu.Lock()
	var once sync.Once
	return func() {
		once.Do(func() {
			entry.mu.Unlock()
			m.prefixLocksMu.Lock()
			entry.refs--
			if entry.refs == 0 && m.prefixLocks[fullPrefix] == entry {
				delete(m.prefixLocks, fullPrefix)
			}
			m.prefixLocksMu.Unlock()
		})
	}
}

// Start launches the optional background stale staging directory sweep (when
// StagingRoot is configured) and the single bounded background backup goroutine
// without blocking daemon startup. Calling Start while active, stopping, or
// after Stop is a no-op. If Options.Interval <= 0, no ticker goroutine is
// started (manual RunOnce calls remain enabled), while any initial stale
// staging sweep still runs in a lifecycle-managed background worker tracked by
// Stop. The first periodic run waits one full Interval so startup is never
// blocked.
func (m *Manager) Start(ctx context.Context) {
	if m == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}

	m.lifeMu.Lock()
	if m.started || m.stopping || m.stopped {
		m.lifeMu.Unlock()
		return
	}
	var sweepDone chan struct{}
	if m.opts.StagingRoot != "" && !m.swept {
		m.swept = true
		sweepDone = make(chan struct{})
		m.sweepDone = sweepDone
	}

	var (
		runCtx   context.Context
		loopDone chan struct{}
		gen      uint64
	)
	if m.opts.Interval > 0 {
		var cancel context.CancelFunc
		runCtx, cancel = context.WithCancel(ctx)
		loopDone = make(chan struct{})
		m.loopGen++
		gen = m.loopGen
		m.started = true
		m.cancel = cancel
		m.loopDone = loopDone

		m.mu.Lock()
		m.nextRunAt = time.Now().UTC().Add(m.opts.Interval)
		m.mu.Unlock()
	}
	m.lifeMu.Unlock()

	if sweepDone != nil {
		go m.runStartupSweep(sweepDone)
	}
	if loopDone != nil {
		go m.runLoop(runCtx, loopDone, gen)
	}
}

func (m *Manager) runStartupSweep(done chan struct{}) {
	defer func() {
		m.lifeMu.Lock()
		if m.sweepDone == done {
			m.sweepDone = nil
		}
		close(done)
		m.lifeMu.Unlock()
	}()
	defer func() {
		if r := recover(); r != nil {
			m.safeLogf("backup: startup staging sweep recovered from panic: %v", r)
		}
	}()
	m.sweepStaleStagingDirs()
}

func (m *Manager) sweepStaleStagingDirs() {
	removed, busy, err := objstore.SweepStaleSnapshotStageDirsStatus(m.opts.StagingRoot)
	if err != nil {
		m.logf("backup: stale staging sweep for %q failed (continuing): %v", m.opts.StagingRoot, err)
		m.cleanupMu.Lock()
		m.needsSweep = true
		m.cleanupMu.Unlock()
		return
	}
	if busy {
		m.cleanupMu.Lock()
		m.needsSweep = true
		m.cleanupMu.Unlock()
		return
	}
	if removed > 0 {
		m.logf("backup: swept %d stale snapshot stage dir(s) under %q", removed, m.opts.StagingRoot)
	}
}

// RequestStop marks the manager terminally stopped and cancels any active
// scheduler loop and in-flight RunOnce cycle without waiting for them to exit.
// Callbacks invoked by Manager (TargetsFn, Logf, Checkpoint, StageDir,
// VerifySnapshot) must call RequestStop rather than Stop to avoid
// self-deadlock; external callers should call Stop to block until drained.
func (m *Manager) RequestStop() {
	if m == nil {
		return
	}
	m.lifeMu.Lock()
	m.stopped = true
	m.started = false
	cancel := m.cancel
	runCancel := m.activeRunCancel
	m.cancel = nil
	m.lifeMu.Unlock()

	if cancel != nil {
		cancel()
	}
	if runCancel != nil {
		runCancel()
	}
}

// Stop terminally cancels the active scheduler generation and any in-flight
// RunOnce cycle, waits for the scheduler loop, any background startup sweep,
// and any active RunOnce to exit, and drains pending stage cleanups. Stop is
// idempotent and concurrent Stop callers all wait on the same shutdown signal
// until exit. External callers should call Stop; callbacks invoked by Manager
// (TargetsFn, Logf, Checkpoint, StageDir, VerifySnapshot) must call
// RequestStop instead to avoid self-deadlock.
func (m *Manager) Stop() {
	if m == nil {
		return
	}
	m.lifeMu.Lock()
	if m.stopping {
		sd := m.stopDone
		m.lifeMu.Unlock()
		if sd != nil {
			<-sd
		}
		return
	}
	if m.shutdownComplete && m.loopDone == nil && m.sweepDone == nil && m.activeRunDone == nil {
		m.lifeMu.Unlock()
		return
	}
	m.stopping = true
	m.stopped = true
	m.started = false
	cancel := m.cancel
	loopDone := m.loopDone
	sweepDone := m.sweepDone
	runCancel := m.activeRunCancel
	runDone := m.activeRunDone
	m.cancel = nil
	sd := make(chan struct{})
	m.stopDone = sd
	m.lifeMu.Unlock()

	if cancel != nil {
		cancel()
	}
	if runCancel != nil {
		runCancel()
	}
	if loopDone != nil {
		<-loopDone
	}
	if sweepDone != nil {
		<-sweepDone
	}
	if runDone != nil {
		<-runDone
	}
	m.drainPendingStageCleanups()

	m.lifeMu.Lock()
	m.stopping = false
	m.shutdownComplete = true
	m.stopDone = nil
	close(sd)
	m.lifeMu.Unlock()
}

func (m *Manager) reservePendingCleanupSlot() error {
	m.cleanupMu.Lock()
	full := len(m.pendingCleanups)+m.pendingCleanupsReserved >= maxPendingLocklessCleanups
	if !full {
		m.pendingCleanupsReserved++
		m.cleanupMu.Unlock()
		return nil
	}
	m.cleanupMu.Unlock()

	// Attempt to drain pending retries before rejecting new staging.
	m.drainPendingStageCleanups()

	m.cleanupMu.Lock()
	defer m.cleanupMu.Unlock()
	if len(m.pendingCleanups)+m.pendingCleanupsReserved >= maxPendingLocklessCleanups {
		return fmt.Errorf("%w (%d/%d pending)", ErrCleanupBacklogFull, len(m.pendingCleanups), maxPendingLocklessCleanups)
	}
	m.pendingCleanupsReserved++
	return nil
}

func (m *Manager) finishReservedCleanupSlot(retryFn func() bool) {
	m.cleanupMu.Lock()
	if m.pendingCleanupsReserved > 0 {
		m.pendingCleanupsReserved--
	}
	if retryFn != nil {
		m.pendingCleanups = append(m.pendingCleanups, retryFn)
	}
	m.cleanupMu.Unlock()
}

func (m *Manager) drainPendingStageCleanups() {
	if m.opts.StagingRoot != "" {
		m.cleanupMu.Lock()
		need := m.needsSweep
		m.needsSweep = false
		m.cleanupMu.Unlock()
		if need {
			if _, busy, err := objstore.SweepStaleSnapshotStageDirsStatus(m.opts.StagingRoot); err != nil {
				m.logf("backup: sweep stale staging dirs in %q: %v", m.opts.StagingRoot, err)
				m.cleanupMu.Lock()
				m.needsSweep = true
				m.cleanupMu.Unlock()
			} else if busy {
				m.cleanupMu.Lock()
				m.needsSweep = true
				m.cleanupMu.Unlock()
			}
		}
	}
	m.cleanupMu.Lock()
	pending := m.pendingCleanups
	m.pendingCleanups = nil
	m.cleanupMu.Unlock()
	if len(pending) == 0 {
		return
	}
	var stillPending []func() bool
	for _, fn := range pending {
		if !fn() {
			stillPending = append(stillPending, fn)
		}
	}
	if len(stillPending) > 0 {
		m.cleanupMu.Lock()
		m.pendingCleanups = append(stillPending, m.pendingCleanups...)
		m.cleanupMu.Unlock()
	}
}

func (m *Manager) runLoop(ctx context.Context, done chan struct{}, gen uint64) {
	defer func() {
		m.lifeMu.Lock()
		if m.loopGen == gen {
			m.started = false
			m.cancel = nil
			m.loopDone = nil
			m.mu.Lock()
			m.nextRunAt = time.Time{}
			m.mu.Unlock()
		}
		close(done)
		m.lifeMu.Unlock()
	}()
	defer func() {
		if r := recover(); r != nil {
			m.safeLogf("backup: scheduler loop recovered from panic: %v", r)
		}
	}()

	timer := time.NewTimer(m.opts.Interval)
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			if ctx.Err() != nil {
				return
			}
			if _, err := m.RunOnce(ctx, ""); err != nil && !errors.Is(err, ErrRunInProgress) && !errors.Is(err, ErrManagerStopped) && ctx.Err() == nil {
				m.logf("backup: periodic run error: %v", err)
			}
			if ctx.Err() != nil {
				return
			}
			m.mu.Lock()
			m.nextRunAt = time.Now().UTC().Add(m.opts.Interval)
			m.mu.Unlock()
			timer.Reset(m.opts.Interval)
		}
	}
}

// RunOnce executes one incremental backup (and optional GC) cycle across
// selected targets. Overlapping calls return ErrRunInProgress immediately;
// calls after Stop return ErrManagerStopped.
func (m *Manager) RunOnce(ctx context.Context, onlyTarget string) (summary RunSummary, runErr error) {
	if m == nil {
		return RunSummary{}, errors.New("backup: manager is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return RunSummary{}, err
	}
	m.lifeMu.Lock()
	if m.stopping || m.stopped {
		m.lifeMu.Unlock()
		return RunSummary{}, ErrManagerStopped
	}
	if !m.runMu.TryLock() {
		m.lifeMu.Unlock()
		return RunSummary{}, ErrRunInProgress
	}
	runCtx, runCancel := context.WithCancel(ctx)
	runDone := make(chan struct{})
	m.activeRunCancel = runCancel
	m.activeRunDone = runDone
	m.lifeMu.Unlock()
	defer func() {
		runCancel()
		m.lifeMu.Lock()
		m.activeRunCancel = nil
		m.activeRunDone = nil
		m.runMu.Unlock()
		close(runDone)
		m.lifeMu.Unlock()
	}()

	startedAt := time.Now().UTC()
	m.mu.Lock()
	m.running = true
	m.mu.Unlock()

	summary.StartedAt = startedAt
	defer func() {
		completedAt := time.Now().UTC()
		summary.CompletedAt = completedAt
		summary.DurationMs = completedAt.Sub(startedAt).Milliseconds()
		m.mu.Lock()
		m.running = false
		m.lastRunAt = completedAt
		m.mu.Unlock()
	}()
	defer func() {
		if r := recover(); r != nil {
			runErr = fmt.Errorf("backup: panic during run: %v", r)
			m.logf("backup: RunOnce recovered from panic: %v", r)
		}
	}()

	var allTargets []Target
	if m.opts.TargetsFn != nil {
		allTargets = m.opts.TargetsFn()
	}
	if err := validateTargetInventory(m.basePrefix, allTargets); err != nil {
		return summary, err
	}
	m.reconcileTargetStates(allTargets)
	m.drainPendingStageCleanups()

	targets := m.selectTargets(allTargets, onlyTarget)
	if filter := strings.TrimSpace(onlyTarget); filter != "" && len(targets) == 0 {
		return summary, fmt.Errorf("%w: %q", ErrTargetNotFound, filter)
	}
	summary.Results = make([]TargetStatus, 0, len(targets))

	for _, target := range targets {
		if err := runCtx.Err(); err != nil {
			runErr = err
			break
		}
		st, backupOK, gcDeleted, gcFailed := m.runTarget(runCtx, target)
		summary.TargetsRun++
		summary.Results = append(summary.Results, st)
		if backupOK {
			summary.TargetsOK++
		} else {
			summary.TargetsFailed++
		}
		summary.GCDeleted += gcDeleted
		if gcFailed {
			summary.GCErrors++
		}
	}
	if runErr == nil && runCtx.Err() != nil {
		runErr = runCtx.Err()
	}
	return summary, runErr
}

func validateTargetInventory(basePrefix string, targets []Target) error {
	seenNames := make(map[string]struct{}, len(targets))
	seenPrefixes := make(map[string]string, len(targets))
	type validPrefix struct {
		name   string
		prefix string
	}
	validPrefixes := make([]validPrefix, 0, len(targets))

	for idx, t := range targets {
		name := strings.TrimSpace(t.Name)
		if name == "" {
			return fmt.Errorf("backup: target at index %d has empty name", idx)
		}
		if _, dup := seenNames[name]; dup {
			return fmt.Errorf("backup: duplicate target name %q", name)
		}
		seenNames[name] = struct{}{}

		normPrefix, err := validateTargetPrefix(t.Prefix)
		if err != nil {
			return fmt.Errorf("backup: target %q invalid prefix: %w", name, err)
		}
		fullPrefix := joinPrefix(basePrefix, normPrefix)
		if prevName, dup := seenPrefixes[fullPrefix]; dup {
			return fmt.Errorf("backup: duplicate resolved prefix %q for targets %q and %q", fullPrefix, prevName, name)
		}
		seenPrefixes[fullPrefix] = name
		validPrefixes = append(validPrefixes, validPrefix{name: name, prefix: fullPrefix})
	}

	for i := 0; i < len(validPrefixes); i++ {
		for j := i + 1; j < len(validPrefixes); j++ {
			a, b := validPrefixes[i], validPrefixes[j]
			if ns, ok := prefixInManagedNamespace(a.prefix, b.prefix); ok {
				return fmt.Errorf("backup: target %q prefix %q overlaps target %q %s namespace", b.name, b.prefix, a.name, ns)
			}
			if ns, ok := prefixInManagedNamespace(b.prefix, a.prefix); ok {
				return fmt.Errorf("backup: target %q prefix %q overlaps target %q %s namespace", a.name, a.prefix, b.name, ns)
			}
		}
	}
	return nil
}

func prefixInManagedNamespace(parent, child string) (string, bool) {
	if parent == child {
		return "", false
	}
	for _, ns := range []string{"snapshots", "objects", objstore.DefaultManifestFileName} {
		managed := ns
		if parent != "" {
			managed = parent + "/" + ns
		}
		if child == managed || strings.HasPrefix(child, managed+"/") {
			return ns, true
		}
	}
	return "", false
}

func (m *Manager) reconcileTargetStates(allTargets []Target) {
	type resolvedTarget struct {
		fullPrefix string
		localDir   string
	}
	active := make(map[string]resolvedTarget, len(allTargets))
	for _, t := range allTargets {
		name := strings.TrimSpace(t.Name)
		normPrefix, err := validateTargetPrefix(t.Prefix)
		if err != nil {
			continue
		}
		cleanDir := ""
		if d := strings.TrimSpace(t.LocalDir); d != "" {
			cleanDir = filepath.Clean(d)
		}
		active[name] = resolvedTarget{
			fullPrefix: joinPrefix(m.basePrefix, normPrefix),
			localDir:   cleanDir,
		}
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	for name, ts := range m.targets {
		cur, ok := active[name]
		if !ok {
			delete(m.targets, name)
			continue
		}
		if ts.fullPrefix != cur.fullPrefix || ts.localDir != cur.localDir {
			m.targets[name] = &targetState{
				fullPrefix: cur.fullPrefix,
				localDir:   cur.localDir,
			}
		}
	}
}

func (m *Manager) selectTargets(all []Target, onlyTarget string) []Target {
	if len(all) == 0 {
		return nil
	}
	filter := strings.TrimSpace(onlyTarget)
	selected := make([]Target, 0, len(all))
	for _, t := range all {
		if filter != "" && strings.TrimSpace(t.Name) != filter {
			continue
		}
		selected = append(selected, t)
	}
	if m.opts.MaxTargetsPerRun <= 0 || len(selected) <= m.opts.MaxTargetsPerRun {
		return selected
	}

	type candidate struct {
		target Target
		seq    uint64
	}
	ranked := make([]candidate, len(selected))
	m.mu.Lock()
	for i, t := range selected {
		var seq uint64
		if ts, ok := m.targets[strings.TrimSpace(t.Name)]; ok {
			seq = ts.lastAttemptSeq
		}
		ranked[i] = candidate{target: t, seq: seq}
	}
	m.mu.Unlock()

	sort.SliceStable(ranked, func(i, j int) bool {
		return ranked[i].seq < ranked[j].seq
	})
	capped := make([]Target, m.opts.MaxTargetsPerRun)
	for i := range capped {
		capped[i] = ranked[i].target
	}
	return capped
}

func (m *Manager) runTarget(ctx context.Context, target Target) (result TargetStatus, backupOK bool, gcDeleted int, gcFailed bool) {
	started := time.Now().UTC()
	name := strings.TrimSpace(target.Name)

	var prevManifest *objstore.SnapshotManifest
	var prevStatus TargetStatus
	if name != "" {
		m.mu.Lock()
		m.attemptSeq++
		ts := m.ensureTargetStateLocked(name)
		ts.lastAttemptSeq = m.attemptSeq
		prevStatus = ts.status
		prevManifest = ts.prevManifest
		m.mu.Unlock()
	}

	st := prevStatus
	st.Name = name
	st.LocalDir = target.LocalDir
	st.LastAttemptAt = started
	st.LastError = ""
	st.LastGCError = ""
	st.LastGCDeleted = 0
	published := false

	defer func() {
		if r := recover(); r != nil {
			msg := fmt.Sprintf("panic: %v", r)
			st.LastDurationMs = time.Since(started).Milliseconds()
			if published {
				st.LastGCError = msg
				backupOK = true
				gcDeleted = 0
				gcFailed = true
				m.logf("backup: target %q GC recovered from %s (backup succeeded)", name, msg)
			} else {
				st.LastError = msg
				st.RunsFailed++
				backupOK = false
				gcDeleted = 0
				gcFailed = false
				m.logf("backup: target %q backup recovered from %s", name, msg)
			}
			result = st
			if name != "" {
				m.mu.Lock()
				ts := m.ensureTargetStateLocked(name)
				ts.status = st
				m.mu.Unlock()
			}
		}
	}()

	fail := func(err error) (TargetStatus, bool, int, bool) {
		st.LastDurationMs = time.Since(started).Milliseconds()
		st.LastError = err.Error()
		st.RunsFailed++
		m.logf("backup: target %q backup failed: %v", name, err)
		if name != "" {
			m.mu.Lock()
			ts := m.ensureTargetStateLocked(name)
			ts.status = st
			m.mu.Unlock()
		}
		return st, false, 0, false
	}

	if name == "" {
		return fail(errors.New("backup: target name is empty"))
	}
	if strings.TrimSpace(target.LocalDir) == "" {
		return fail(errors.New("backup: target local_dir is empty"))
	}
	normPrefix, err := validateTargetPrefix(target.Prefix)
	if err != nil {
		st.Prefix = target.Prefix
		return fail(fmt.Errorf("backup: invalid target prefix: %w", err))
	}
	fullPrefix := joinPrefix(m.basePrefix, normPrefix)
	st.Prefix = fullPrefix
	cleanLocalDir := filepath.Clean(strings.TrimSpace(target.LocalDir))

	// Reset cached prevManifest if the target moved to a different prefix or DB directory.
	m.mu.Lock()
	resetTS := m.ensureTargetStateLocked(name)
	if resetTS.fullPrefix != fullPrefix || resetTS.localDir != cleanLocalDir {
		prevManifest = nil
		resetTS.prevManifest = nil
		resetTS.fullPrefix = fullPrefix
		resetTS.localDir = cleanLocalDir
	}
	m.mu.Unlock()

	unlockPrefix := m.lockPrefix(fullPrefix)
	defer unlockPrefix()

	pubOpts := objstore.PublishOptions{
		VerifyPriorObjects: m.opts.VerifyPriorObjects,
		Concurrency:        m.opts.UploadConcurrency,
		TempDir:            m.opts.TempDir,
	}
	manifest, err := m.captureAndPublishTarget(ctx, name, target, fullPrefix, prevManifest, pubOpts)
	if err != nil {
		if errors.Is(err, objstore.ErrNotFound) || errors.Is(err, objstore.ErrPreconditionFailed) {
			m.mu.Lock()
			if cur, ok := m.targets[name]; ok {
				cur.prevManifest = nil
			}
			m.mu.Unlock()
		}
		return fail(err)
	}

	published = true
	totalBytes := snapshotLogicalBytes(manifest)
	st.LastSuccessAt = time.Now().UTC()
	st.LastSnapshotID = manifest.SnapshotID
	st.LastTotalBytes = totalBytes
	st.LastMetaBytes = manifest.MetaBytes
	st.LastSegments = len(manifest.RemoteSegments)
	st.LastError = ""
	st.RunsOK++

	m.mu.Lock()
	ts := m.ensureTargetStateLocked(name)
	ts.prevManifest = manifest
	ts.fullPrefix = fullPrefix
	ts.localDir = cleanLocalDir
	ts.status = st
	m.mu.Unlock()

	if m.opts.KeepRecentSnapshots > 0 {
		if supportsGC(m.opts.Backend) {
			gcStats, gcErr := objstore.GarbageCollectRemote(ctx, m.opts.Backend, fullPrefix, objstore.GCOptions{
				KeepRecentSnapshots: m.opts.KeepRecentSnapshots,
				MinObjectAge:        m.opts.MinObjectAge,
			})
			if gcErr != nil {
				gcFailed = true
				st.LastGCError = gcErr.Error()
				m.logf("backup: target %q GC error (backup succeeded): %v", name, gcErr)
			} else {
				gcDeleted = gcStats.ExpiredManifestsDeleted + gcStats.UnreferencedObjectsDeleted
				st.LastGCDeleted = gcDeleted
				st.LastGCError = ""
			}
		} else {
			m.logGCSkipOnce()
		}
	}

	st.LastDurationMs = time.Since(started).Milliseconds()
	m.mu.Lock()
	ts = m.ensureTargetStateLocked(name)
	ts.status = st
	m.mu.Unlock()

	return st, true, gcDeleted, gcFailed
}

// Status returns a lock-safe deep copy of the scheduler state and telemetry.
func (m *Manager) Status() Status {
	if m == nil {
		return Status{}
	}

	m.mu.Lock()
	intervalSec := 0.0
	if m.opts.Interval > 0 {
		intervalSec = m.opts.Interval.Seconds()
	}
	targets := make([]TargetStatus, 0, len(m.targets))
	var totalStored int64
	for _, ts := range m.targets {
		targets = append(targets, ts.status)
		totalStored += ts.status.LastTotalBytes
	}
	st := Status{
		Enabled:             m.opts.Backend != nil,
		Running:             m.running,
		BasePrefix:          m.basePrefix,
		IntervalSec:         intervalSec,
		KeepRecentSnapshots: m.opts.KeepRecentSnapshots,
		LastRunAt:           m.lastRunAt,
		NextRunAt:           m.nextRunAt,
		Targets:             targets,
		TotalStoredBytes:    totalStored,
	}
	m.mu.Unlock()

	sort.Slice(st.Targets, func(i, j int) bool {
		return st.Targets[i].Name < st.Targets[j].Name
	})

	if m.opts.Meter != nil {
		snap := m.opts.Meter.Snapshot()
		cost := meter.EstimateCostUSD(snap, st.TotalStoredBytes)
		st.Meter = &snap
		st.EstimatedCost = &cost
	}
	return st
}

func (m *Manager) ensureTargetStateLocked(name string) *targetState {
	ts, ok := m.targets[name]
	if !ok {
		ts = &targetState{}
		m.targets[name] = ts
	}
	return ts
}

func (m *Manager) logGCSkipOnce() {
	m.mu.Lock()
	shouldLog := !m.gcSkipLogged
	if shouldLog {
		m.gcSkipLogged = true
	}
	m.mu.Unlock()
	if shouldLog {
		m.logf("backup: skipping remote GC because authoritative backend does not support ListBackend, DeleteBackend, ConditionalBackend, and routing-safe ETag reads")
	}
}

func (m *Manager) logf(format string, args ...any) {
	m.safeLogf(format, args...)
}

func formatLogMessageSafe(format string, args ...any) (msg string, ok bool) {
	defer func() {
		if recover() != nil {
			msg = ""
			ok = false
		}
	}()
	return fmt.Sprintf(format, args...), true
}

func (m *Manager) safeLogf(format string, args ...any) {
	if m.opts.Logf == nil {
		return
	}
	m.logMu.Lock()
	active := m.logActive
	if !active {
		m.logActive = true
	}
	m.logMu.Unlock()

	msg := queuedLog{format: format, args: args}
	if active {
		// Format outside m.logMu with recover() so a panicking or re-entrant
		// String()/Error() argument cannot wedge m.logMu or m.logActive, while
		// ensuring queued entries remain immutable if callers mutate args.
		formatted, ok := formatLogMessageSafe(format, args...)
		if !ok {
			return
		}
		msg = queuedLog{
			format: "%s",
			args:   []any{formatted},
		}
		m.logMu.Lock()
		if m.logActive {
			m.logQueue = append(m.logQueue, msg)
			m.logMu.Unlock()
			return
		}
		m.logActive = true
		m.logMu.Unlock()
	}

	for {
		func() {
			defer func() { _ = recover() }()
			m.opts.Logf(msg.format, msg.args...)
		}()
		m.logMu.Lock()
		if len(m.logQueue) == 0 {
			m.logActive = false
			m.logMu.Unlock()
			return
		}
		msg = m.logQueue[0]
		m.logQueue[0] = queuedLog{}
		m.logQueue = m.logQueue[1:]
		if len(m.logQueue) == 0 {
			m.logQueue = m.logQueue[:0]
		}
		m.logMu.Unlock()
	}
}

func snapshotLogicalBytes(manifest *objstore.SnapshotManifest) int64 {
	if manifest == nil {
		return 0
	}
	total := manifest.MetaBytes
	for _, seg := range manifest.RemoteSegments {
		total += seg.Bytes
	}
	for _, asset := range manifest.RemoteColumnAssets {
		total += asset.Bytes
	}
	return total
}

func supportsGC(b objstore.Backend) bool {
	return objstore.SupportsFencedGC(b)
}

func newUniqueSnapshotID(now time.Time) (string, error) {
	var rnd [8]byte
	if _, err := rand.Read(rnd[:]); err != nil {
		return "", fmt.Errorf("backup: generate snapshot id: %w", err)
	}
	return fmt.Sprintf("%s-%s", now.UTC().Format("20060102T150405Z"), hex.EncodeToString(rnd[:])), nil
}

func (m *Manager) publishMode() (objstore.ConditionalBackend, bool, error) {
	cb, okCond := m.opts.Backend.(objstore.ConditionalBackend)
	authCond := objstore.SupportsConditional(m.opts.Backend)
	authETag := objstore.SupportsAuthoritativeETagReads(m.opts.Backend)
	hasAnyCond := authCond || objstore.SupportsConditionalThroughTransparent(m.opts.Backend) || objstore.SupportsFencedGC(m.opts.Backend)
	if !hasAnyCond {
		return nil, false, nil
	}
	if !okCond {
		return nil, false, fmt.Errorf("backup: backend wraps a conditional/fenced-GC primary without exposing objstore.ConditionalBackend (refusing unconditional pointer write): %w", errors.ErrUnsupported)
	}
	if !authCond || !authETag {
		return nil, false, fmt.Errorf("backup: conditional backend requires both ConditionalBackend and authoritative ETag reads: %w", errors.ErrUnsupported)
	}
	return cb, true, nil
}

func prevManifestMatchesRemotePointer(raw []byte, prev *objstore.SnapshotManifest) bool {
	if prev == nil || len(raw) == 0 {
		return false
	}
	var cur objstore.SnapshotManifest
	if err := json.Unmarshal(raw, &cur); err != nil {
		return false
	}
	return cur.SnapshotID != "" &&
		cur.SnapshotID == prev.SnapshotID &&
		cur.MetaFile == prev.MetaFile &&
		cur.MetaSHA256 == prev.MetaSHA256
}

func checkActiveRemoteGCLease(raw []byte, now time.Time) error {
	var cur objstore.SnapshotManifest
	if err := json.Unmarshal(raw, &cur); err != nil {
		return nil
	}
	leaseID := strings.TrimSpace(cur.GCLeaseID)
	rawExp := strings.TrimSpace(cur.GCLeaseExpiresAtUTC)
	if leaseID == "" && rawExp == "" {
		return nil
	}
	if rawExp == "" {
		return fmt.Errorf("backup: remote garbage collection lease %q active (missing expiry): %w", leaseID, objstore.ErrPreconditionFailed)
	}
	exp, err := time.Parse(time.RFC3339Nano, rawExp)
	if err != nil {
		return fmt.Errorf("backup: invalid remote garbage collection lease expiry %q: %w", rawExp, objstore.ErrPreconditionFailed)
	}
	if now.UTC().Before(exp.UTC()) {
		return fmt.Errorf("backup: remote garbage collection lease %q active until %s: %w", leaseID, exp.UTC().Format(time.RFC3339Nano), objstore.ErrPreconditionFailed)
	}
	return nil
}

func (m *Manager) readRemotePointerForCAS(ctx context.Context, fullPrefix string) (snapID string, etag string, exists bool, raw []byte, err error) {
	pointerKey := joinPrefix(fullPrefix, objstore.DefaultManifestFileName)
	raw, etag, err = objstore.ReadAuthoritativeWithETag(ctx, m.opts.Backend, pointerKey)
	if err != nil {
		if errors.Is(err, objstore.ErrNotFound) {
			return "", "", false, nil, nil
		}
		return "", "", false, nil, fmt.Errorf("read current manifest %q: %w", pointerKey, err)
	}
	if leaseErr := checkActiveRemoteGCLease(raw, time.Now().UTC()); leaseErr != nil {
		return "", "", true, raw, leaseErr
	}
	var cur objstore.SnapshotManifest
	if json.Unmarshal(raw, &cur) == nil {
		snapID = strings.TrimSpace(cur.SnapshotID)
	}
	return snapID, etag, true, raw, nil
}

func (m *Manager) captureLocalTarget(ctx context.Context, name string, target Target) (sourceDir string, stagedIDs *objstore.StagedSourceIdentities, cleanup func(), err error) {
	sourceDir = target.LocalDir
	if target.EncryptionKeyRing != nil && (target.StageDir != nil || target.LiveDB == nil) {
		return "", nil, nil, fmt.Errorf("stage snapshot: Target.EncryptionKeyRing requires LiveDB without custom StageDir: %w", errors.ErrUnsupported)
	}
	if target.StageDir != nil {
		stagedDir, cl, stageErr := target.StageDir(ctx)
		if stageErr != nil {
			if cl != nil {
				cl()
			}
			return "", nil, nil, fmt.Errorf("stage snapshot: %w", stageErr)
		}
		if strings.TrimSpace(stagedDir) == "" {
			if cl != nil {
				cl()
			}
			return "", nil, nil, errors.New("stage snapshot: returned empty directory")
		}
		return stagedDir, nil, cl, nil
	}
	if target.LiveDB != nil {
		if err := m.reservePendingCleanupSlot(); err != nil {
			return "", nil, nil, fmt.Errorf("stage snapshot: %w", err)
		}
		var (
			cleanupFailed atomic.Bool
			slotOnce      sync.Once
			slotHandedOff bool
		)
		releaseSlot := func(retryFn func() bool) {
			slotOnce.Do(func() {
				m.finishReservedCleanupSlot(retryFn)
			})
		}
		defer func() {
			if !slotHandedOff {
				releaseSlot(nil)
			}
		}()
		stagedDir, cl, stageErr := objstore.StageSnapshotDir(ctx, target.LocalDir, objstore.StageDirOptions{
			StagingRoot:               m.opts.StagingRoot,
			MaxBytes:                  m.opts.StagingMaxBytes,
			LiveDB:                    target.LiveDB,
			VerifySnapshot:            target.VerifySnapshot,
			EncryptionKeyRing:         target.EncryptionKeyRing,
			ReleaseLockOnCleanupError: m.opts.StagingRoot != "",
			OnSourceIdentities: func(ids *objstore.StagedSourceIdentities) {
				stagedIDs = ids
			},
			OnCleanupError: func(err error) {
				cleanupFailed.Store(true)
				m.logf("backup: target %q stage cleanup error: %v", name, err)
				if m.opts.StagingRoot != "" {
					m.cleanupMu.Lock()
					m.needsSweep = true
					m.cleanupMu.Unlock()
				}
			},
		})
		if cl != nil {
			rawCleanup := cl
			cl = func() {
				cleanupFailed.Store(false)
				rawCleanup()
				if cleanupFailed.Load() {
					releaseSlot(func() bool {
						cleanupFailed.Store(false)
						rawCleanup()
						return !cleanupFailed.Load()
					})
				} else {
					releaseSlot(nil)
				}
			}
		} else {
			releaseSlot(nil)
		}
		if stageErr != nil {
			if cl != nil {
				cl()
			}
			return "", nil, nil, fmt.Errorf("stage snapshot: %w", stageErr)
		}
		if cl != nil {
			slotHandedOff = true
		}
		return stagedDir, stagedIDs, cl, nil
	}
	if target.Checkpoint != nil {
		if err := target.Checkpoint(ctx); err != nil {
			return "", nil, nil, fmt.Errorf("checkpoint: %w", err)
		}
	}
	return sourceDir, nil, nil, nil
}

func (m *Manager) captureAndPublishTarget(ctx context.Context, name string, target Target, fullPrefix string, prev *objstore.SnapshotManifest, opts objstore.PublishOptions) (*objstore.SnapshotManifest, error) {
	pointerKey := joinPrefix(fullPrefix, objstore.DefaultManifestFileName)
	cb, useCAS, err := m.publishMode()
	if err != nil {
		return nil, fmt.Errorf("publish snapshot: %w", err)
	}
	if !useCAS {
		sourceDir, stagedIDs, cleanup, capErr := m.captureLocalTarget(ctx, name, target)
		if cleanup != nil {
			defer cleanup()
		}
		if capErr != nil {
			return nil, capErr
		}
		uncondOpts := opts
		uncondOpts.StagedSourceIdentities = stagedIDs
		manifest, pubErr := m.publishUnconditional(ctx, sourceDir, fullPrefix, pointerKey, prev, uncondOpts)
		if pubErr != nil {
			return nil, fmt.Errorf("publish snapshot: %w", pubErr)
		}
		return manifest, nil
	}

	var lastErr error
	for attempt := 0; attempt < maxPublishCASRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("publish snapshot: %w", err)
		}
		// Read the authoritative remote pointer BEFORE local snapshot capture
		// so we fail fast on an active remote GC lease and bind the local
		// snapshot cut strictly to the pre-capture pointer identity/ETag.
		preSnapID, preETag, preExists, preRaw, ptrErr := m.readRemotePointerForCAS(ctx, fullPrefix)
		if ptrErr != nil {
			return nil, fmt.Errorf("publish snapshot: %w", ptrErr)
		}

		manifest, retryOuter, attemptErr := func() (*objstore.SnapshotManifest, bool, error) {
			sourceDir, stagedIDs, cleanup, capErr := m.captureLocalTarget(ctx, name, target)
			if cleanup != nil {
				defer cleanup()
			}
			if capErr != nil {
				return nil, false, capErr
			}

			attemptPrev := prev
			attemptOpts := opts
			attemptOpts.ParentSnapshotID = ""
			attemptOpts.StagedSourceIdentities = stagedIDs
			if attempt > 0 {
				attemptPrev = nil
				attemptOpts.VerifyPriorObjects = true
			} else if !preExists || (attemptPrev != nil && !prevManifestMatchesRemotePointer(preRaw, attemptPrev)) {
				// Remote pointer missing or changed (e.g. external writer + GC);
				// discard cached prevManifest so deleted objects are never reused.
				attemptPrev = nil
			}

			snapID, idErr := newUniqueSnapshotID(time.Now().UTC())
			if idErr != nil {
				return nil, false, fmt.Errorf("publish snapshot: %w", idErr)
			}
			attemptOpts.SnapshotID = snapID
			if preExists && preSnapID != "" && preSnapID != snapID {
				attemptOpts.ParentSnapshotID = preSnapID
			}

			stagedManifest, stageErr := objstore.StageIncrementalSnapshot(ctx, nil, sourceDir, m.opts.Backend, fullPrefix, attemptPrev, attemptOpts)
			if stageErr != nil {
				return nil, false, fmt.Errorf("publish snapshot: %w", stageErr)
			}

			if _, pubErr := objstore.PublishManifestConditional(ctx, cb, fullPrefix, stagedManifest, preETag); pubErr != nil {
				if errors.Is(pubErr, objstore.ErrConditionalPutMissingETag) {
					// The conditional pointer PUT committed, but ETag recovery
					// failed (e.g. another writer superseded the pointer). Never
					// treat this as a rejected CAS or retry with a new snapshot.
					return nil, false, fmt.Errorf("publish snapshot: %w", pubErr)
				}
				if errors.Is(pubErr, objstore.ErrPreconditionFailed) {
					// Fail fast if a remote GC lease is currently active; otherwise
					// always exit to the outer retry loop so local state is
					// recaptured and restaged with VerifyPriorObjects=true (an
					// intervening GC with MinObjectAge=0 may have deleted newly
					// staged unreferenced objects even if SnapshotID did not change).
					if _, _, _, _, rErr := m.readRemotePointerForCAS(ctx, fullPrefix); rErr != nil {
						return nil, false, fmt.Errorf("publish snapshot: %w", rErr)
					}
					return nil, true, fmt.Errorf("publish snapshot: %w", pubErr)
				}
				return nil, false, fmt.Errorf("publish snapshot: %w", pubErr)
			}
			return stagedManifest, false, nil
		}()
		if attemptErr == nil {
			return manifest, nil
		}
		if !retryOuter || attempt+1 >= maxPublishCASRetries {
			return nil, attemptErr
		}
		lastErr = attemptErr
	}
	return nil, lastErr
}

func (m *Manager) publishUnconditional(ctx context.Context, localDir, fullPrefix, pointerKey string, prev *objstore.SnapshotManifest, opts objstore.PublishOptions) (*objstore.SnapshotManifest, error) {
	if opts.SnapshotID == "" {
		snapID, err := newUniqueSnapshotID(time.Now().UTC())
		if err != nil {
			return nil, err
		}
		opts.SnapshotID = snapID
	}
	if prev != nil {
		raw, err := m.opts.Backend.Get(ctx, pointerKey)
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			prev = nil
		} else if !prevManifestMatchesRemotePointer(raw, prev) {
			prev = nil
		}
	}
	return objstore.PublishIncrementalSnapshot(ctx, nil, localDir, m.opts.Backend, fullPrefix, prev, opts)
}

func validateTargetPrefix(raw string) (string, error) {
	norm, err := validateAndNormalizePrefix(raw)
	if err != nil {
		return "", err
	}
	if norm == "" {
		return "", nil
	}
	for _, seg := range strings.Split(norm, "/") {
		switch seg {
		case "snapshots", "objects", objstore.DefaultManifestFileName:
			return "", fmt.Errorf("prefix %q must not contain reserved TreeDB namespace component %q", raw, seg)
		}
	}
	return norm, nil
}

func validateAndNormalizePrefix(raw string) (string, error) {
	if strings.ContainsRune(raw, 0) {
		return "", fmt.Errorf("prefix %q must not contain NUL byte", raw)
	}
	if strings.Contains(raw, "\\") {
		return "", fmt.Errorf("prefix %q must not contain backslash", raw)
	}
	trimmed := strings.TrimSpace(raw)
	if strings.HasPrefix(raw, "/") || strings.HasPrefix(trimmed, "/") {
		return "", fmt.Errorf("prefix %q must not start with '/'", raw)
	}
	if trimmed == "" {
		return "", nil
	}
	rawParts := strings.Split(trimmed, "/")
	parts := make([]string, 0, len(rawParts))
	for _, seg := range rawParts {
		seg = strings.TrimSpace(seg)
		if seg == ".." {
			return "", fmt.Errorf("prefix %q must not contain '..'", raw)
		}
		if seg == "" || seg == "." {
			continue
		}
		parts = append(parts, seg)
	}
	return strings.Join(parts, "/"), nil
}

func joinPrefix(base, rel string) string {
	switch {
	case base == "":
		return rel
	case rel == "":
		return base
	default:
		return base + "/" + rel
	}
}
