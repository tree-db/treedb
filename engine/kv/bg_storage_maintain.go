package kv

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"math"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	treedbdb "treedb.dev/engine/db"
	"treedb.dev/engine/page"
	"treedb.dev/internal/rootpublication"
)

const (
	defaultBackgroundStorageCompactionInterval = 10 * time.Minute
	defaultBgCompactPassTimeout                = 10 * time.Minute
	envDisableBackgroundStorageCompaction      = "TREEDB_DISABLE_BACKGROUND_STORAGE_COMPACTION"

	defaultBgCompactBand1Ratio                              = 1.08
	defaultBgCompactBand1RatioMinBytes                      = 4 << 20
	defaultBgCompactBand1MinBytes                           = 16 << 20
	defaultBgCompactBand2Ratio                              = 1.25
	defaultBgCompactBand2MinBytes                           = 128 << 20
	defaultBgCompactBand1LeafGenCount                       = 12
	defaultBgCompactBand2LeafGenCount                       = 24
	defaultBgCompactMaxBacklogDeferrals                     = 3
	defaultBgCompactMaxBacklogDeferAge                      = 2 * time.Minute
	defaultBgCompactBacklogRetryInterval                    = 30 * time.Second
	defaultBgCompactWriteKickBytes                          = 32 << 20
	defaultBgCompactWriteKickMaxBytes                       = 256 << 20
	defaultBgCompactWriteQuietWindow                        = 5 * time.Second
	defaultBgCompactWriteKickMaxWait                        = 30 * time.Second
	defaultBgCompactBackoffBase                             = 10 * time.Minute
	defaultBgCompactBackoffMax                              = 4 * time.Hour
	defaultBgCompactBackoffResetWriteBytes                  = 64 << 20
	defaultBgCompactBackoffResetMaxWriteBytes               = 512 << 20
	defaultBgCompactMinProgressFloorBytes                   = 64 << 10
	defaultBgCompactMinProgressBytes                        = 2 << 20
	defaultBgCompactAutonomousLeafPackMaxPasses             = 4
	defaultBgCompactAutonomousValueLogRewriteMaxCopiedBytes = 256 << 20
	defaultBgCompactAutonomousMinProgressCapBytes           = 16 << 20
)

func autonomousCompactStorageOptions(mode CompactStorageMode) CompactStorageOptions {
	// Keep LeafPackMaxBytesToCopyPerPass at zero so both Quick and Full modes
	// use their bounded 256 MiB default, while capping multi-pass count and
	// value-log rewrite bytes.
	opts := CompactStorageOptions{
		Mode:                          mode,
		AllowStaleAuditSnapshot:       true,
		AllowOrdinaryLeafRelocation:   true,
		ValueLogRewriteMaxCopiedBytes: defaultBgCompactAutonomousValueLogRewriteMaxCopiedBytes,
	}
	if mode != CompactStorageQuick {
		opts.LeafPackMaxPasses = defaultBgCompactAutonomousLeafPackMaxPasses
	}
	return opts
}

type bgStorageBand int

const (
	bgStorageBandConverged bgStorageBand = 0
	bgStorageBandModerate  bgStorageBand = 1
	bgStorageBandBloated   bgStorageBand = 2
)

type bgStaleAuditAction uint8

const (
	bgStaleAuditFallbackFull bgStaleAuditAction = iota
	bgStaleAuditSurfaceErr
	bgStaleAuditSuppressTransient
)

// decideBgStaleAuditAction classifies the scheduler action when planning fails
// with ErrCompactStorageAuditStale. Autonomous passes always fall back to
// CompactStorageFull regardless of queue backlog (preventing #318 backend-mode
// compaction starvation when backlog == 0); manual passes suppress the first
// transient failure (streak < 2) and surface repeated failures (streak >= 2).
func decideBgStaleAuditAction(autonomous bool, backlog int64, streak int64) bgStaleAuditAction {
	_ = backlog
	if autonomous {
		return bgStaleAuditFallbackFull
	}
	if streak >= 2 {
		return bgStaleAuditSurfaceErr
	}
	return bgStaleAuditSuppressTransient
}

type bgStorageDebtAssessment struct {
	band                  bgStorageBand
	totalBytes            int64
	reclaimableBytes      int64
	coreReclaimableBytes  int64
	actionableLeafGens    int
	bloatRatio            float64
	indexVacuumActionable bool
	coreActionable        bool
	collectionActionable  bool
}

// bgStorageMaintainSched bounds concurrent process-wide automatic background
// storage maintenance passes (coordinator hooks, planning, CompactStorage, and
// inline vacuum) across all DBs in a multi-repo daemon using a fair reactive
// priority + FIFO queue (Band 2 ahead of Band 0/1) with zero retry-spin timers.
var bgStorageMaintainSched = newMaintScheduler(1)

func isBackgroundStorageCompactionDisabledByEnv() bool {
	v := strings.TrimSpace(os.Getenv(envDisableBackgroundStorageCompaction))
	return v == "1" || strings.EqualFold(v, "true")
}

// initialBgStorageAuditDelay staggers the first post-open autonomous audit
// across [interval/2, 3*interval/2) using a deterministic hash of dir so dozens
// of repositories opening together do not fire synchronized periodic bursts.
func initialBgStorageAuditDelay(dir string, interval time.Duration) time.Duration {
	if interval <= 0 {
		return 0
	}
	if dir == "" || interval < 4*time.Millisecond {
		return interval
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(dir))
	jitter := time.Duration(h.Sum64() % uint64(interval))
	return interval/2 + jitter
}

type bgStorageMaintainWorker struct {
	enabled  atomic.Bool
	closed   atomic.Bool
	interval time.Duration

	stopChOnce     sync.Once
	stopCh         chan struct{}
	stopOnce       sync.Once
	doneCh         chan struct{}
	kickCh         chan struct{}
	rearmCh        chan struct{}
	cancel         context.CancelFunc
	clearObservers func()

	runSemOnce                  sync.Once
	runSem                      chan struct{}
	ownerDB                     atomic.Pointer[DB]
	inMaintenance               atomic.Bool
	inHookMaintenance           atomic.Bool
	bulkIngestDeferred          atomic.Bool
	deferredVectorBuildDeferred atomic.Bool
	hasLeafSettlePending        atomic.Bool
	foregroundWriteBytes        atomic.Uint64

	stateMu              sync.Mutex
	stopped              bool
	timerParked          bool
	debounceTimer        *time.Timer
	debounceFirstArmedAt time.Time
	backlogRetryTimer    *time.Timer
	lastWriteKickFgBytes uint64
	hasCleanLatch        bool
	lastCleanCommitSeq   uint64
	lastCleanWriteBytes  uint64
	lastCleanFgBytes     uint64
	lastCleanCoordEpoch  uint64
	backlogDeferCount    int
	backlogDeferSince    time.Time
	noProgressStreak     uint64
	backoffUntil         time.Time
	backoffStartFgBytes  uint64

	collectionPlanRetried       bool
	coreDebtSupersessionRetried bool
	leafRetryArmed              bool
	leafRetryCommitSeq          uint64
	leafRetryQuietSince         time.Time

	// Guarded by runSem. A core pass can release the last pins only
	// after its final GC. Allow one quiet whole-generation sweep.
	leafSettleAfter   time.Time
	leafSettleSeq     uint64
	leafSettleFgBytes uint64

	// Injectable test seams (guarded by stateMu; nil/zero uses production defaults).
	nowFn                   func() time.Time
	passTimeout             time.Duration
	writeKickThresholdBytes uint64
	writeQuietWindow        time.Duration
	writeKickMaxWait        time.Duration
	backlogRetryInterval    time.Duration
	maxBacklogDeferrals     int
	maxBacklogDeferAge      time.Duration
	planCoreFn              func(ctx context.Context, db *DB, opts CompactStorageOptions) (CompactStorageStats, error)
	compactCoreFn           func(ctx context.Context, db *DB, opts CompactStorageOptions) (CompactStorageStats, error)
	queueBacklogFn          func(db *DB) int64

	runs                   atomic.Uint64
	startedRuns            atomic.Uint64
	inFlight               atomic.Bool
	activeSinceUnix        atomic.Int64
	compactions            atomic.Uint64
	bulkIngestSkips        atomic.Uint64
	gateWaits              atomic.Uint64
	gateSkips              atomic.Uint64
	lastRunUnix            atomic.Int64
	lastCompactUnix        atomic.Int64
	lastErr                atomic.Value // string
	lastBand               atomic.Int32
	noProgressStreakAtomic atomic.Uint64
	backoffUntilUnix       atomic.Int64
	lastBloatRatioMilli    atomic.Uint64
	lastReclaimableBytes   atomic.Int64
	lastTotalBytes         atomic.Int64
	staleAuditStreak       atomic.Uint64
}

func (w *bgStorageMaintainWorker) effectiveWriteKickBytes() uint64 {
	thresh := uint64(defaultBgCompactWriteKickBytes)
	if w != nil {
		if total := w.lastTotalBytes.Load(); total > 0 {
			if scaled := uint64(total) / 64; scaled > thresh {
				thresh = scaled
			}
		}
	}
	if thresh > defaultBgCompactWriteKickMaxBytes {
		thresh = defaultBgCompactWriteKickMaxBytes
	}
	return thresh
}

func (w *bgStorageMaintainWorker) effectiveBackoffResetWriteBytes() uint64 {
	thresh := uint64(defaultBgCompactBackoffResetWriteBytes)
	if w != nil {
		if total := w.lastTotalBytes.Load(); total > 0 {
			if scaled := uint64(total) / 32; scaled > thresh {
				thresh = scaled
			}
		}
	}
	if thresh > defaultBgCompactBackoffResetMaxWriteBytes {
		thresh = defaultBgCompactBackoffResetMaxWriteBytes
	}
	return thresh
}

func saturatingAddInt64(a, b int64) int64 {
	if b > 0 && a > math.MaxInt64-b {
		return math.MaxInt64
	}
	if b < 0 && a < math.MinInt64-b {
		return math.MinInt64
	}
	return a + b
}

func (w *bgStorageMaintainWorker) ensureStopCh() chan struct{} {
	w.stopChOnce.Do(func() {
		w.stopCh = make(chan struct{})
	})
	return w.stopCh
}

func (w *bgStorageMaintainWorker) now() time.Time {
	if w == nil {
		return time.Now()
	}
	w.stateMu.Lock()
	fn := w.nowFn
	w.stateMu.Unlock()
	if fn != nil {
		return fn()
	}
	return time.Now()
}

func (w *bgStorageMaintainWorker) autonomousPassTimeout() time.Duration {
	if w != nil {
		w.stateMu.Lock()
		d := w.passTimeout
		w.stateMu.Unlock()
		if d > 0 {
			return d
		}
	}
	return defaultBgCompactPassTimeout
}

func (w *bgStorageMaintainWorker) readCommitSeq(db *DB) uint64 {
	if db == nil || db.backend == nil {
		return 0
	}
	if st := db.backend.State(); st != nil {
		return st.CommitSeq
	}
	return 0
}

func (w *bgStorageMaintainWorker) readWriteBytes(db *DB) uint64 {
	if db == nil {
		return 0
	}
	var total uint64
	if db.backend != nil {
		total += db.backend.PublishedWriteBytes()
	}
	if db.cached != nil {
		total += db.cached.ForegroundFlushedBytes()
	}
	return total
}

func (w *bgStorageMaintainWorker) readQueueBacklogBytes(db *DB) int64 {
	if w != nil {
		w.stateMu.Lock()
		fn := w.queueBacklogFn
		w.stateMu.Unlock()
		if fn != nil {
			return fn(db)
		}
	}
	if db != nil && db.cached != nil {
		return db.cached.QueueBacklogBytes()
	}
	return 0
}

func (w *bgStorageMaintainWorker) planCore(ctx context.Context, db *DB, opts CompactStorageOptions) (CompactStorageStats, error) {
	if w != nil {
		w.stateMu.Lock()
		fn := w.planCoreFn
		w.stateMu.Unlock()
		if fn != nil {
			return fn(ctx, db, opts)
		}
	}
	return db.CompactStoragePlan(ctx, opts)
}

func (w *bgStorageMaintainWorker) compactCore(ctx context.Context, db *DB, opts CompactStorageOptions, autonomous bool) (CompactStorageStats, error) {
	if w != nil {
		w.stateMu.Lock()
		fn := w.compactCoreFn
		w.stateMu.Unlock()
		if fn != nil {
			return fn(ctx, db, opts)
		}
	}
	return db.compactStorage(ctx, opts, autonomous)
}

// Start launches the adaptive bloat-driven background storage compaction loop.
func (w *bgStorageMaintainWorker) Start(db *DB, interval time.Duration) {
	if interval <= 0 || db == nil {
		w.enabled.Store(false)
		return
	}
	if isBackgroundStorageCompactionDisabledByEnv() {
		w.enabled.Store(false)
		return
	}

	ctx, cancel := context.WithCancel(context.Background())
	stopCh := w.ensureStopCh()
	w.closed.Store(false)
	w.stateMu.Lock()
	w.stopped = false
	w.timerParked = false
	w.lastWriteKickFgBytes = w.foregroundWriteBytes.Load()
	w.stateMu.Unlock()

	w.enabled.Store(true)
	w.ownerDB.Store(db)
	w.interval = interval
	w.doneCh = make(chan struct{})
	w.kickCh = make(chan struct{}, 1)
	w.rearmCh = make(chan struct{}, 1)
	w.cancel = cancel
	w.lastErr.Store("")
	w.lastBloatRatioMilli.Store(1000)

	// Capture stable backend/cached pointers so observers and cleanup never
	// race with DB.Close() nil-ing db.backend / db.cached.
	// Cached flushes are always foreground writes (never maintenance), so they
	// remain accounted even while maintenance is in progress.
	backend := db.backend
	cached := db.cached
	backendObserver := func(deltaBytes int64) {
		w.noteWriteActivity(deltaBytes, false, backend)
	}
	cachedObserver := func(deltaBytes int64) {
		w.noteWriteActivity(deltaBytes, true, backend)
	}
	if backend != nil {
		backend.SetWriteVolumeObserver(backendObserver)
		backend.SetStorageMaintenanceWakeObserver(w.wakeFromCleanLatch)
		backend.SetBulkIngestEndObserver(func() {
			if w.closed.Load() || !w.Enabled() {
				return
			}
			if w.bulkIngestDeferred.Swap(false) {
				w.Kick()
			}
		})
	}
	if cached != nil {
		cached.SetWriteVolumeObserver(cachedObserver)
		cached.SetForegroundWriteWake(w.wakeFromCleanLatch)
	}
	w.clearObservers = func() {
		if backend != nil {
			backend.SetWriteVolumeObserver(nil)
			backend.SetStorageMaintenanceWakeObserver(nil)
			backend.SetBulkIngestEndObserver(nil)
		}
		if cached != nil {
			cached.SetWriteVolumeObserver(nil)
			cached.SetForegroundWriteWake(nil)
		}
	}

	initialDelay := initialBgStorageAuditDelay(db.Dir(), interval)
	go func() {
		defer close(w.doneCh)
		timer := time.NewTimer(initialDelay)
		timerActive := true
		stopTimer := func() {
			if !timerActive {
				return
			}
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timerActive = false
		}
		resetTimer := func(d time.Duration) {
			stopTimer()
			timer.Reset(d)
			timerActive = true
		}
		defer stopTimer()

		for {
			var timerC <-chan time.Time
			if timerActive {
				timerC = timer.C
			}
			select {
			case <-stopCh:
				return
			case <-w.rearmCh:
				if !timerActive {
					resetTimer(interval)
				}
				continue
			case <-w.kickCh:
			case <-timerC:
				timerActive = false
			}
			passCtx, passCancel := context.WithTimeout(ctx, w.autonomousPassTimeout())
			_, _ = w.runOnceMode(passCtx, db, true)
			passCancel()

			if w.shouldParkIdleTimer(db) {
				stopTimer()
				// Dekker re-check: if wakeFromCleanLatch / noteWriteActivity
				// cleared timerParked concurrently after shouldParkIdleTimer,
				// drain rearmCh and re-arm the periodic timer immediately.
				w.stateMu.Lock()
				stillParked := w.timerParked && !w.stopped
				w.stateMu.Unlock()
				if !stillParked {
					select {
					case <-w.rearmCh:
					default:
					}
					resetTimer(interval)
				}
			} else {
				resetTimer(interval)
			}
		}
	}()
}

func (w *bgStorageMaintainWorker) wakeFromCleanLatch() {
	if w == nil || w.closed.Load() || !w.Enabled() {
		return
	}
	w.stateMu.Lock()
	if w.stopped {
		w.stateMu.Unlock()
		return
	}
	needRearm := w.hasCleanLatch || w.timerParked
	w.hasCleanLatch = false
	w.timerParked = false
	w.stateMu.Unlock()
	if needRearm && w.rearmCh != nil {
		select {
		case w.rearmCh <- struct{}{}:
		default:
		}
	}
}

func (w *bgStorageMaintainWorker) shouldParkIdleTimer(db *DB) bool {
	if w == nil || db == nil || w.closed.Load() || db.backend == nil {
		return false
	}
	if w.hasLeafSettlePending.Load() {
		return false
	}
	if db.backend.HasLegacyStorageMaintenanceHooks() || db.backend.HasDirtyStorageMaintenanceCoordinatorHooks() {
		return false
	}
	if db.cached != nil {
		db.cached.ArmForegroundWriteWake()
		if db.cached.QueueBacklogBytes() > 0 || db.cached.MutableBytes() > 0 {
			return false
		}
	}
	commitSeq := w.readCommitSeq(db)
	writeBytes := w.readWriteBytes(db)
	fgBytes := w.foregroundWriteBytes.Load()
	coordEpoch := db.backend.StorageMaintenanceCoordinatorEpoch()

	w.stateMu.Lock()
	defer w.stateMu.Unlock()
	if w.stopped || !w.hasCleanLatch || !w.backoffUntil.IsZero() {
		w.timerParked = false
		return false
	}
	if commitSeq != w.lastCleanCommitSeq ||
		writeBytes != w.lastCleanWriteBytes ||
		fgBytes != w.lastCleanFgBytes ||
		coordEpoch != w.lastCleanCoordEpoch {
		w.hasCleanLatch = false
		w.timerParked = false
		return false
	}
	w.timerParked = true
	return true
}

func (w *bgStorageMaintainWorker) noteWriteActivity(deltaBytes int64, alwaysForeground bool, backend *treedbdb.DB) {
	if w == nil || deltaBytes <= 0 || w.closed.Load() || !w.Enabled() {
		return
	}
	// Core engine maintenance publications (explicit maintenanceCommit or
	// privateCOWRewrite) are filtered out by engine/db before invoking the
	// write-volume observer, so concurrent backend foreground writes during
	// compactCore are counted here. Higher-layer hooks (CollectionManager
	// overlay folds / legacy hooks) issue normal backend commits, so suppress
	// non-cached notifications while inHookMaintenance.
	if !alwaysForeground && w.inHookMaintenance.Load() {
		return
	}
	curFgBytes := w.foregroundWriteBytes.Add(uint64(deltaBytes))
	if w.inMaintenance.Load() {
		// Record concurrent foreground bytes for active-write dilution and
		// backoff-reset accounting, but do not arm a kick while a maintenance
		// pass is already running.
		return
	}
	now := w.now()
	owner := w.ownerDB.Load()
	deferredVecActive := owner != nil && owner.bgVac.deferredVectorBuildActive(now, owner)

	shouldKickNow := false
	needRearm := false
	w.stateMu.Lock()
	if w.stopped {
		w.stateMu.Unlock()
		return
	}
	if w.hasCleanLatch || w.timerParked {
		w.hasCleanLatch = false
		w.timerParked = false
		needRearm = true
	}
	if !w.backoffUntil.IsZero() && now.Before(w.backoffUntil) {
		if curFgBytes >= w.backoffStartFgBytes && curFgBytes-w.backoffStartFgBytes >= w.effectiveBackoffResetWriteBytes() {
			w.noProgressStreak = 0
			w.backoffUntil = time.Time{}
			w.noProgressStreakAtomic.Store(0)
			w.backoffUntilUnix.Store(0)
		} else {
			w.stateMu.Unlock()
			return
		}
	}
	thresh := w.writeKickThresholdBytes
	if thresh == 0 {
		thresh = w.effectiveWriteKickBytes()
	}
	if curFgBytes >= w.lastWriteKickFgBytes && curFgBytes-w.lastWriteKickFgBytes >= thresh {
		if backend != nil && backend.BulkIngestActive() {
			if w.debounceTimer != nil {
				w.debounceTimer.Stop()
				w.debounceTimer = nil
			}
			w.debounceFirstArmedAt = time.Time{}
			w.bulkIngestDeferred.Store(true)
			w.stateMu.Unlock()
			if needRearm && w.rearmCh != nil {
				select {
				case w.rearmCh <- struct{}{}:
				default:
				}
			}
			// Dekker re-check: if the final BeginBulkIngest scope ended
			// concurrently before bulkIngestDeferred was stored, kick now so
			// the deferred maintenance check is never lost.
			if !backend.BulkIngestActive() && w.bulkIngestDeferred.Swap(false) {
				w.Kick()
			}
			return
		}
		if deferredVecActive {
			if w.debounceTimer != nil {
				w.debounceTimer.Stop()
				w.debounceTimer = nil
			}
			w.debounceFirstArmedAt = time.Time{}
			w.deferredVectorBuildDeferred.Store(true)
			owner.bgVac.deferredVectorBuildDebt.Store(true)
			w.stateMu.Unlock()
			if needRearm && w.rearmCh != nil {
				select {
				case w.rearmCh <- struct{}{}:
				default:
				}
			}
			if !owner.bgVac.deferredVectorBuildActive(now, owner) && w.deferredVectorBuildDeferred.Swap(false) {
				w.Kick()
			}
			return
		}
		quiet := w.writeQuietWindow
		if quiet <= 0 {
			quiet = defaultBgCompactWriteQuietWindow
		}
		maxWait := w.writeKickMaxWait
		if maxWait <= 0 {
			maxWait = defaultBgCompactWriteKickMaxWait
		}
		if w.debounceFirstArmedAt.IsZero() {
			w.debounceFirstArmedAt = now
		}
		remaining := maxWait - now.Sub(w.debounceFirstArmedAt)
		if remaining <= 0 {
			if w.debounceTimer != nil {
				w.debounceTimer.Stop()
				w.debounceTimer = nil
			}
			w.debounceFirstArmedAt = time.Time{}
			shouldKickNow = true
		} else {
			delay := quiet
			if remaining < delay {
				delay = remaining
			}
			if w.debounceTimer != nil {
				w.debounceTimer.Stop()
			}
			w.debounceTimer = time.AfterFunc(delay, func() {
				w.stateMu.Lock()
				w.debounceFirstArmedAt = time.Time{}
				stopped := w.stopped
				w.stateMu.Unlock()
				if !stopped {
					w.Kick()
				}
			})
		}
	}
	w.stateMu.Unlock()

	if needRearm && w.rearmCh != nil {
		select {
		case w.rearmCh <- struct{}{}:
		default:
		}
	}
	if shouldKickNow {
		w.Kick()
	}
}

func (w *bgStorageMaintainWorker) armBacklogRetryLocked(now time.Time, maxAge time.Duration) {
	if w.stopped || !w.Enabled() || w.backlogRetryTimer != nil {
		return
	}
	retry := w.backlogRetryInterval
	if retry <= 0 {
		retry = defaultBgCompactBacklogRetryInterval
	}
	// Never clamp an expired deadline to 1ms; only shorten the retry interval
	// when a positive remaining time until maxAge is shorter than retry.
	if !w.backlogDeferSince.IsZero() && maxAge > 0 {
		remaining := maxAge - now.Sub(w.backlogDeferSince)
		if remaining > 0 && remaining < retry {
			retry = remaining
		}
	}
	w.backlogRetryTimer = time.AfterFunc(retry, func() {
		w.stateMu.Lock()
		w.backlogRetryTimer = nil
		stopped := w.stopped
		w.stateMu.Unlock()
		if !stopped {
			w.Kick()
		}
	})
}

func (w *bgStorageMaintainWorker) clearBacklogRetryLocked() {
	if w.backlogRetryTimer != nil {
		w.backlogRetryTimer.Stop()
		w.backlogRetryTimer = nil
	}
}

// A stalled leaf pass can be overtaken by many small publications without
// reaching the byte threshold for resetting backoff. Observe a newer stable
// root on ordinary worker ticks before allowing one fresh assessment. There
// is no extra timer, I/O or maintenance while commits keep arriving.
func (w *bgStorageMaintainWorker) leafRetryReadyLocked(now time.Time, seq uint64) bool {
	if !w.leafRetryArmed {
		return false
	}
	if seq != w.leafRetryCommitSeq {
		w.leafRetryCommitSeq = seq
		w.leafRetryQuietSince = now
		return false
	}
	return !w.leafRetryQuietSince.IsZero() && now.Sub(w.leafRetryQuietSince) >= defaultBgCompactWriteQuietWindow
}

// Caller holds runSem. Only a successful compaction with residual whole
// generations can earn a sweep. The sweep itself never calls this helper.
func (w *bgStorageMaintainWorker) armLeafSettle(db *DB, stats CompactStorageStats) {
	if stats.LeafGenerationGC.GenerationsRetiring == 0 && stats.RemainingDebt.LeafGCGenerations == 0 {
		return
	}
	w.leafSettleAfter = w.now().Add(defaultBgCompactWriteQuietWindow)
	w.leafSettleSeq, w.leafSettleFgBytes = w.readCommitSeq(db), w.foregroundWriteBytes.Load()
	w.hasLeafSettlePending.Store(true)
}

func (w *bgStorageMaintainWorker) recordAutonomousBackoffLocked(now time.Time, beforeFgBytes, afterFgBytes uint64) {
	w.collectionPlanRetried = false
	w.coreDebtSupersessionRetried = false
	w.leafRetryArmed = false
	// If enough foreground writes arrived concurrently during this pass,
	// preserve beforeFgBytes as the baseline so the burst is not swallowed.
	if afterFgBytes >= beforeFgBytes && afterFgBytes-beforeFgBytes >= w.effectiveBackoffResetWriteBytes() {
		w.lastWriteKickFgBytes = beforeFgBytes
		w.noProgressStreak = 0
		w.backoffUntil = time.Time{}
		w.noProgressStreakAtomic.Store(0)
		w.backoffUntilUnix.Store(0)
		w.hasCleanLatch = false
		return
	}
	shift := w.noProgressStreak
	if shift > 6 {
		shift = 6
	}
	delay := defaultBgCompactBackoffBase << shift
	if delay > defaultBgCompactBackoffMax {
		delay = defaultBgCompactBackoffMax
	}
	w.noProgressStreak++
	w.backoffUntil = now.Add(delay)
	w.backoffStartFgBytes = afterFgBytes
	w.lastWriteKickFgBytes = afterFgBytes
	w.noProgressStreakAtomic.Store(w.noProgressStreak)
	w.backoffUntilUnix.Store(w.backoffUntil.Unix())
	w.hasCleanLatch = false
}

func (w *bgStorageMaintainWorker) Enabled() bool {
	return w.enabled.Load()
}

func (w *bgStorageMaintainWorker) Kick() {
	if w.closed.Load() || !w.Enabled() || w.kickCh == nil {
		return
	}
	select {
	case w.kickCh <- struct{}{}:
	default:
	}
}

// Stop shuts down the background worker (if enabled), cancels any in-flight
// synchronous RunBackgroundStorageCompactionOnce call via stopCh, stops all
// timers, and drains w.runSem so DB.Close() never races or deadlocks.
func (w *bgStorageMaintainWorker) Stop() {
	w.closed.Store(true)
	w.stopOnce.Do(func() {
		if w.clearObservers != nil {
			w.clearObservers()
			w.clearObservers = nil
		}
		w.ownerDB.Store(nil)
		w.stateMu.Lock()
		w.stopped = true
		w.debounceFirstArmedAt = time.Time{}
		if w.debounceTimer != nil {
			w.debounceTimer.Stop()
			w.debounceTimer = nil
		}
		w.clearBacklogRetryLocked()
		w.stateMu.Unlock()

		if w.cancel != nil {
			w.cancel()
		}
		close(w.ensureStopCh())
		if w.doneCh != nil {
			<-w.doneCh
		}
		w.enabled.Store(false)

		// Drain any in-flight RunBackgroundStorageCompactionOnce before DB.Close()
		// tears down db.cached / db.backend. Closing stopCh above cancels its
		// derived context so this acquire cannot deadlock.
		if err := w.acquireRunLock(context.Background()); err == nil {
			<-w.runSem
		}
	})
}

func (w *bgStorageMaintainWorker) acquireRunLock(ctx context.Context) error {
	w.runSemOnce.Do(func() {
		w.runSem = make(chan struct{}, 1)
	})
	select {
	case w.runSem <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// WaitIdle blocks until any currently in-flight background storage maintenance
// cycle completes, respecting ctx cancellation and worker shutdown. Callers
// already executing inside a background storage maintenance hook return
// immediately so nested collection maintenance cannot self-deadlock.
func (w *bgStorageMaintainWorker) WaitIdle(ctx context.Context) error {
	if w == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if treedbdb.IsBackgroundStorageMaintenanceContext(ctx) {
		return nil
	}
	if w.closed.Load() {
		return ErrClosed
	}
	w.runSemOnce.Do(func() {
		w.runSem = make(chan struct{}, 1)
	})
	stopCh := w.ensureStopCh()
	select {
	case w.runSem <- struct{}{}:
		<-w.runSem
		if w.closed.Load() {
			return ErrClosed
		}
		return nil
	case <-stopCh:
		return ErrClosed
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (w *bgStorageMaintainWorker) runOnce(ctx context.Context, db *DB) (bool, error) {
	return w.runOnceMode(ctx, db, false)
}

func (w *bgStorageMaintainWorker) runOnceMode(ctx context.Context, db *DB, autonomous bool) (bool, error) {
	if db == nil {
		return false, nil
	}
	if w.closed.Load() {
		if autonomous {
			return false, nil
		}
		return false, ErrClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}

	// Derive a stop-aware context for synchronous callers so Close()/Stop()
	// immediately cancels an in-flight RunBackgroundStorageCompactionOnce and
	// cannot deadlock waiting on w.runSem.
	runCtx := ctx
	if !autonomous {
		stopCh := w.ensureStopCh()
		var cancel context.CancelFunc
		runCtx, cancel = context.WithCancel(ctx)
		stopWatchDone := make(chan struct{})
		go func() {
			select {
			case <-stopCh:
				cancel()
			case <-runCtx.Done():
			}
			close(stopWatchDone)
		}()
		defer func() {
			cancel()
			<-stopWatchDone
		}()
	}

	if autonomous {
		proceed, reqBand, preErr := w.precheckAutonomousAdmission(runCtx, db)
		if !proceed || preErr != nil {
			return false, preErr
		}
		ticket := bgStorageMaintainSched.Acquire(reqBand)
		waitedForSched := ticket.Waited()
		if waitedForSched {
			stopCh := w.ensureStopCh()
			select {
			case <-ticket.Ready():
				w.gateWaits.Add(1)
			case <-stopCh:
				ticket.Cancel()
				w.gateSkips.Add(1)
				return false, nil
			case <-runCtx.Done():
				ticket.Cancel()
				w.gateSkips.Add(1)
				return false, runCtx.Err()
			}
		}
		defer ticket.Release()

		if err := w.acquireRunLock(runCtx); err != nil {
			return false, err
		}
		defer func() { <-w.runSem }()
		if waitedForSched && w.kickCh != nil {
			// Coalesce any duplicate kick token that arrived while waiting for
			// admission; we are about to sample fresh DB state right below.
			select {
			case <-w.kickCh:
			default:
			}
		}
		return w.runOnceUnderLocks(runCtx, db, true, waitedForSched)
	}

	if err := w.acquireRunLock(runCtx); err != nil {
		if w.closed.Load() && !autonomous {
			return false, ErrClosed
		}
		return false, err
	}
	defer func() { <-w.runSem }()
	return w.runOnceUnderLocks(runCtx, db, false, false)
}

// precheckAutonomousAdmission performs fast, zero-I/O DB-local gates under a
// brief runSem hold before touching the process-wide scheduler so clean-latched,
// backed-off, bulk-ingesting, or backlog-deferring DBs never contend on the
// global maintenance queue.
func (w *bgStorageMaintainWorker) precheckAutonomousAdmission(runCtx context.Context, db *DB) (bool, maintBand, error) {
	if err := w.acquireRunLock(runCtx); err != nil {
		return false, 0, err
	}
	defer func() { <-w.runSem }()

	if w.closed.Load() || db.backend == nil || db.backend.IsClosing() {
		return false, 0, nil
	}
	now := w.now()
	if db.backend.BulkIngestActive() {
		w.bulkIngestDeferred.Store(true)
		if !db.backend.BulkIngestActive() && w.bulkIngestDeferred.Swap(false) {
			w.Kick()
		}
		w.bulkIngestSkips.Add(1)
		w.startedRuns.Add(1)
		w.runs.Add(1)
		w.lastRunUnix.Store(now.Unix())
		return false, 0, nil
	}
	if db.bgVac.deferredVectorBuildActive(now, db) {
		w.deferredVectorBuildDeferred.Store(true)
		if !db.bgVac.deferredVectorBuildActive(now, db) && w.deferredVectorBuildDeferred.Swap(false) {
			w.Kick()
		}
		db.bgVac.deferredVectorBuildDebt.Store(true)
		db.bgVac.deferredVectorBuildSkips.Add(1)
		w.startedRuns.Add(1)
		w.runs.Add(1)
		w.lastRunUnix.Store(now.Unix())
		return false, 0, nil
	}

	beforeCommitSeq := w.readCommitSeq(db)
	beforeWriteBytes := w.readWriteBytes(db)
	beforeFgBytes := w.foregroundWriteBytes.Load()
	beforeCoordEpoch := db.backend.StorageMaintenanceCoordinatorEpoch()
	hasLegacyHooks := db.backend.HasLegacyStorageMaintenanceHooks()

	leafSettleReady := false
	if !w.leafSettleAfter.IsZero() {
		if w.leafSettleSeq != beforeCommitSeq || w.leafSettleFgBytes != beforeFgBytes {
			w.leafSettleAfter = now.Add(defaultBgCompactWriteQuietWindow)
			w.leafSettleSeq, w.leafSettleFgBytes = beforeCommitSeq, beforeFgBytes
			w.hasLeafSettlePending.Store(true)
		}
		leafSettleReady = !now.Before(w.leafSettleAfter)
	}

	w.stateMu.Lock()
	if !w.backoffUntil.IsZero() && now.Before(w.backoffUntil) {
		if beforeFgBytes >= w.backoffStartFgBytes && beforeFgBytes-w.backoffStartFgBytes >= w.effectiveBackoffResetWriteBytes() {
			w.noProgressStreak = 0
			w.backoffUntil = time.Time{}
			w.noProgressStreakAtomic.Store(0)
			w.backoffUntilUnix.Store(0)
		} else if w.leafRetryReadyLocked(now, beforeCommitSeq) {
			w.leafRetryArmed = false
			w.backoffUntil = time.Time{}
			w.backoffUntilUnix.Store(0)
		} else {
			w.stateMu.Unlock()
			w.startedRuns.Add(1)
			w.runs.Add(1)
			w.lastRunUnix.Store(now.Unix())
			return false, 0, nil
		}
	}
	cleanLatched := !hasLegacyHooks &&
		w.hasCleanLatch &&
		beforeCommitSeq == w.lastCleanCommitSeq &&
		beforeWriteBytes == w.lastCleanWriteBytes &&
		beforeCoordEpoch == w.lastCleanCoordEpoch
	w.stateMu.Unlock()

	if cleanLatched && !leafSettleReady && !db.backend.HasDirtyStorageMaintenanceCoordinatorHooks() {
		w.startedRuns.Add(1)
		w.runs.Add(1)
		w.lastRunUnix.Store(now.Unix())
		return false, 0, nil
	}

	backlog := w.readQueueBacklogBytes(db)
	if backlog > 0 {
		w.stateMu.Lock()
		maxDefers := w.maxBacklogDeferrals
		if maxDefers <= 0 {
			maxDefers = defaultBgCompactMaxBacklogDeferrals
		}
		maxAge := w.maxBacklogDeferAge
		if maxAge <= 0 {
			maxAge = defaultBgCompactMaxBacklogDeferAge
		}
		bypassAllowed := w.backlogDeferCount >= maxDefers ||
			(!w.backlogDeferSince.IsZero() && now.Sub(w.backlogDeferSince) >= maxAge)
		if !bypassAllowed {
			if w.backlogDeferCount == 0 {
				w.backlogDeferSince = now
			}
			w.backlogDeferCount++
			w.armBacklogRetryLocked(now, maxAge)
			w.stateMu.Unlock()
			w.startedRuns.Add(1)
			w.runs.Add(1)
			w.lastRunUnix.Store(now.Unix())
			return false, 0, nil
		}
		w.stateMu.Unlock()
	}

	reqBand := maintBand(w.lastBand.Load())
	if reqBand < maintBandBloated && db.bgVac.priorityDebtPending(db) {
		reqBand = maintBandBloated
	}
	return true, reqBand, nil
}

func (w *bgStorageMaintainWorker) runOnceUnderLocks(runCtx context.Context, db *DB, autonomous bool, waitedForSched bool) (bool, error) {
	if w.closed.Load() {
		if autonomous {
			return false, nil
		}
		return false, ErrClosed
	}

	// Safe to read db.backend / db.cached only after acquiring runSem and
	// verifying !w.closed.Load() (Stop() drains runSem before DB.Close() nils them).
	now := w.now()
	if db.backend == nil || db.backend.IsClosing() {
		return false, nil
	}
	if autonomous && db.backend.BulkIngestActive() {
		w.bulkIngestDeferred.Store(true)
		if !db.backend.BulkIngestActive() && w.bulkIngestDeferred.Swap(false) {
			w.Kick()
		}
		w.bulkIngestSkips.Add(1)
		w.startedRuns.Add(1)
		w.runs.Add(1)
		w.lastRunUnix.Store(now.Unix())
		return false, nil
	}
	if db.bgVac.deferredVectorBuildActive(now, db) {
		if autonomous {
			w.deferredVectorBuildDeferred.Store(true)
			if !db.bgVac.deferredVectorBuildActive(now, db) && w.deferredVectorBuildDeferred.Swap(false) {
				w.Kick()
			}
			db.bgVac.deferredVectorBuildDebt.Store(true)
			db.bgVac.deferredVectorBuildSkips.Add(1)
		}
		w.startedRuns.Add(1)
		w.runs.Add(1)
		w.lastRunUnix.Store(now.Unix())
		return false, nil
	}

	beforeCommitSeq := w.readCommitSeq(db)
	beforeWriteBytes := w.readWriteBytes(db)
	beforeFgBytes := w.foregroundWriteBytes.Load()
	beforeCoordEpoch := db.backend.StorageMaintenanceCoordinatorEpoch()
	hasLegacyHooks := db.backend.HasLegacyStorageMaintenanceHooks()

	leafSettleReady := false
	if autonomous && !w.leafSettleAfter.IsZero() {
		if w.leafSettleSeq != beforeCommitSeq || w.leafSettleFgBytes != beforeFgBytes {
			w.leafSettleAfter = now.Add(defaultBgCompactWriteQuietWindow)
			w.leafSettleSeq, w.leafSettleFgBytes = beforeCommitSeq, beforeFgBytes
			w.hasLeafSettlePending.Store(true)
		}
		leafSettleReady = !now.Before(w.leafSettleAfter)
	}

	// Re-evaluate pre-plan gates if state changed while waiting for admission.
	if autonomous {
		w.stateMu.Lock()
		if !w.backoffUntil.IsZero() && now.Before(w.backoffUntil) {
			if beforeFgBytes >= w.backoffStartFgBytes && beforeFgBytes-w.backoffStartFgBytes >= w.effectiveBackoffResetWriteBytes() {
				w.noProgressStreak = 0
				w.backoffUntil = time.Time{}
				w.noProgressStreakAtomic.Store(0)
				w.backoffUntilUnix.Store(0)
			} else if w.leafRetryReadyLocked(now, beforeCommitSeq) {
				w.leafRetryArmed = false
				w.backoffUntil = time.Time{}
				w.backoffUntilUnix.Store(0)
			} else {
				w.stateMu.Unlock()
				w.startedRuns.Add(1)
				w.runs.Add(1)
				w.lastRunUnix.Store(now.Unix())
				return false, nil
			}
		}
		cleanLatched := !hasLegacyHooks &&
			w.hasCleanLatch &&
			beforeCommitSeq == w.lastCleanCommitSeq &&
			beforeWriteBytes == w.lastCleanWriteBytes &&
			beforeCoordEpoch == w.lastCleanCoordEpoch
		w.stateMu.Unlock()

		if cleanLatched && !leafSettleReady && !db.backend.HasDirtyStorageMaintenanceCoordinatorHooks() {
			if !waitedForSched {
				w.startedRuns.Add(1)
				w.runs.Add(1)
				w.lastRunUnix.Store(now.Unix())
			}
			return false, nil
		}
	}

	w.deferredVectorBuildDeferred.Store(false)
	w.startedRuns.Add(1)
	w.inFlight.Store(true)
	w.activeSinceUnix.Store(now.Unix())
	defer func() {
		w.inFlight.Store(false)
		w.activeSinceUnix.Store(0)
	}()

	backlog := w.readQueueBacklogBytes(db)
	if backlog > 0 {
		if !autonomous {
			w.runs.Add(1)
			w.lastRunUnix.Store(now.Unix())
			return false, nil
		}
		w.stateMu.Lock()
		maxDefers := w.maxBacklogDeferrals
		if maxDefers <= 0 {
			maxDefers = defaultBgCompactMaxBacklogDeferrals
		}
		maxAge := w.maxBacklogDeferAge
		if maxAge <= 0 {
			maxAge = defaultBgCompactMaxBacklogDeferAge
		}
		bypassAllowed := w.backlogDeferCount >= maxDefers ||
			(!w.backlogDeferSince.IsZero() && now.Sub(w.backlogDeferSince) >= maxAge)
		if !bypassAllowed {
			if w.backlogDeferCount == 0 {
				w.backlogDeferSince = now
			}
			w.backlogDeferCount++
			w.armBacklogRetryLocked(now, maxAge)
			w.stateMu.Unlock()
			w.runs.Add(1)
			w.lastRunUnix.Store(now.Unix())
			return false, nil
		}
		w.clearBacklogRetryLocked()
		w.stateMu.Unlock()
	} else {
		w.stateMu.Lock()
		w.backlogDeferCount = 0
		w.backlogDeferSince = time.Time{}
		w.clearBacklogRetryLocked()
		w.stateMu.Unlock()
	}

	// Legacy opaque hooks (kept for backwards compatibility with callers/tests).
	hookCtx := treedbdb.WithBackgroundStorageMaintenanceContext(runCtx)
	if hasLegacyHooks {
		w.inMaintenance.Store(true)
		w.inHookMaintenance.Store(true)
		hookCompacted, hookErr := func() (bool, error) {
			defer w.inHookMaintenance.Store(false)
			defer w.inMaintenance.Store(false)
			return db.backend.RunStorageMaintenanceHooks(hookCtx)
		}()
		if hookErr != nil {
			w.runs.Add(1)
			w.lastRunUnix.Store(now.Unix())
			if !errors.Is(hookErr, context.Canceled) && !errors.Is(hookErr, context.DeadlineExceeded) && !errors.Is(hookErr, ErrClosed) {
				w.lastErr.Store(hookErr.Error())
			}
			return hookCompacted, hookErr
		}
		if hookCompacted {
			w.compactions.Add(1)
			w.runs.Add(1)
			w.lastRunUnix.Store(now.Unix())
			w.lastCompactUnix.Store(now.Unix())
			w.lastErr.Store("")
			return true, nil
		}
	}

	// Phase 1: Plan higher-layer coordinator hooks (e.g. CollectionManager) and
	// core TreeDB storage debt in one unified assessment.
	collectionPlanCommitSeq := w.readCommitSeq(db)
	hookPlan, hookPlanErr := db.backend.PlanStorageMaintenanceCoordinatorHooks(hookCtx)
	if hookPlanErr != nil {
		w.runs.Add(1)
		w.lastRunUnix.Store(now.Unix())
		if autonomous {
			afterFgBytes := w.foregroundWriteBytes.Load()
			w.stateMu.Lock()
			w.recordAutonomousBackoffLocked(now, beforeFgBytes, afterFgBytes)
			w.stateMu.Unlock()
		}
		if isBenignBackgroundStorageCompactionError(hookPlanErr) {
			w.lastErr.Store("")
			return false, nil
		}
		w.lastErr.Store(hookPlanErr.Error())
		return false, hookPlanErr
	}

	var corePlan CompactStorageStats
	var err error
	const maxStalePlanAttempts = 2
	for attempt := 0; attempt < maxStalePlanAttempts; attempt++ {
		corePlan, err = w.planCore(runCtx, db, CompactStorageOptions{
			Mode:                    CompactStorageDefault,
			AllowStaleAuditSnapshot: true,
		})
		if err == nil || !isTransientStaleStorageCompactionError(err) {
			break
		}
	}
	if err != nil {
		// Under continuous writes (in either cached mode with backlog > 0 or
		// backend mode with backlog == 0), planning audits can still fail with
		// ErrCompactStorageAuditStale or ErrRecoverableRootSetStale (e.g.
		// protected-basis or root-set drift). Rather than starving compaction
		// forever, fall back directly to CompactStorageFull (which owns
		// internal fencing and revalidation).
		if isTransientStaleStorageCompactionError(err) {
			streak := w.staleAuditStreak.Add(1)
			var streakI64 int64
			if streak > math.MaxInt64 {
				streakI64 = math.MaxInt64
			} else {
				streakI64 = int64(streak)
			}
			switch decideBgStaleAuditAction(autonomous, backlog, streakI64) {
			case bgStaleAuditFallbackFull:
				return w.runFallbackFullCompactionOnStalePlan(runCtx, db, now, beforeFgBytes)
			case bgStaleAuditSurfaceErr:
				w.runs.Add(1)
				w.lastRunUnix.Store(now.Unix())
				w.lastErr.Store(err.Error())
				return false, nil
			default: // bgStaleAuditSuppressTransient
				w.runs.Add(1)
				w.lastRunUnix.Store(now.Unix())
				w.lastErr.Store("")
				return false, nil
			}
		}
		w.runs.Add(1)
		w.lastRunUnix.Store(now.Unix())
		if autonomous {
			afterFgBytes := w.foregroundWriteBytes.Load()
			w.stateMu.Lock()
			w.recordAutonomousBackoffLocked(now, beforeFgBytes, afterFgBytes)
			w.stateMu.Unlock()
		}
		if isBenignBackgroundStorageCompactionError(err) {
			w.lastErr.Store("")
			return false, nil
		}
		w.lastErr.Store(err.Error())
		return false, err
	}

	assessment := assessBgStorageDebt(corePlan, hookPlan)
	if assessment.totalBytes > 0 {
		w.lastTotalBytes.Store(assessment.totalBytes)
	}
	w.lastBand.Store(int32(assessment.band))
	w.lastBloatRatioMilli.Store(uint64(math.Round(assessment.bloatRatio * 1000)))
	w.lastReclaimableBytes.Store(assessment.reclaimableBytes)

	// A fresh plan is only an admission hint. The GC executor revalidates
	// current roots, recoverable slots, active writers and snapshot pins.
	// Consume the opportunity before applying, even on error or no progress.
	settleOnly := false
	if autonomous {
		if assessment.band == bgStorageBandConverged && !w.leafSettleAfter.IsZero() {
			eligible := corePlan.RemainingDebt.LeafGCGenerations > 0
			if leafSettleReady || (!eligible && corePlan.LeafGenerationGC.GenerationsRetiring == 0) {
				w.leafSettleAfter = time.Time{}
				w.hasLeafSettlePending.Store(false)
			}
			settleOnly = leafSettleReady && eligible && backlog == 0 &&
				!assessment.collectionActionable && !hookPlan.IncompleteScan && !hookPlan.PlanTimedOut &&
				beforeCommitSeq == w.readCommitSeq(db) && beforeFgBytes == w.foregroundWriteBytes.Load()
		}
		if assessment.band == bgStorageBandConverged && !settleOnly {
			afterFgBytes := w.foregroundWriteBytes.Load()
			afterCommitSeq := w.readCommitSeq(db)
			afterWriteBytes := w.readWriteBytes(db)
			afterCoordEpoch := db.backend.StorageMaintenanceCoordinatorEpoch()
			unchangedDuringPlan := afterFgBytes == beforeFgBytes &&
				afterCommitSeq == beforeCommitSeq &&
				afterWriteBytes == beforeWriteBytes &&
				afterCoordEpoch == beforeCoordEpoch
			canLatch := unchangedDuringPlan &&
				!w.planHasHiddenPinnedDebtForDB(db, corePlan) &&
				!hookPlan.HasHiddenPinnedDebt &&
				!hookPlan.IncompleteScan &&
				!hookPlan.PlanTimedOut &&
				!db.backend.HasDirtyStorageMaintenanceCoordinatorHooks()
			w.stateMu.Lock()
			w.hasCleanLatch = canLatch
			if canLatch {
				w.lastCleanCommitSeq = beforeCommitSeq
				w.lastCleanWriteBytes = beforeWriteBytes
				w.lastCleanFgBytes = beforeFgBytes
				w.lastCleanCoordEpoch = beforeCoordEpoch
			} else {
				w.timerParked = false
			}
			w.backlogDeferCount = 0
			w.backlogDeferSince = time.Time{}
			w.clearBacklogRetryLocked()
			if hookPlan.PlanTimedOut {
				// Apply bounded exponential backoff when collection planning
				// timed out with no actionable debt so persistently slow scans
				// do not spin the worker every tick.
				w.recordAutonomousBackoffLocked(now, beforeFgBytes, afterFgBytes)
			} else if !hookPlan.IncompleteScan {
				w.collectionPlanRetried = false
				w.coreDebtSupersessionRetried = false
				w.lastWriteKickFgBytes = beforeFgBytes
				w.noProgressStreak = 0
				w.backoffUntil = time.Time{}
				w.noProgressStreakAtomic.Store(0)
				w.backoffUntilUnix.Store(0)
			} else {
				w.lastWriteKickFgBytes = beforeFgBytes
			}
			w.stateMu.Unlock()

			w.runs.Add(1)
			w.lastRunUnix.Store(now.Unix())
			w.staleAuditStreak.Store(0)
			w.lastErr.Store("")
			return false, nil
		}
		// Band 1 stays polite while foreground write backlog is non-zero;
		// only Band 2 bypasses backlog deferral once the ceiling is reached.
		if assessment.band == bgStorageBandModerate && backlog > 0 {
			w.stateMu.Lock()
			maxAge := w.maxBacklogDeferAge
			if maxAge <= 0 {
				maxAge = defaultBgCompactMaxBacklogDeferAge
			}
			// Reset deferral start so repeated Band 1 deferrals use the normal
			// retry interval instead of spinning on an expired deadline.
			w.backlogDeferSince = now
			w.backlogDeferCount++
			w.armBacklogRetryLocked(now, maxAge)
			w.stateMu.Unlock()

			w.runs.Add(1)
			w.lastRunUnix.Store(now.Unix())
			w.lastErr.Store("")
			return false, nil
		}
	} else {
		if !assessment.coreActionable && !assessment.collectionActionable {
			w.runs.Add(1)
			w.lastRunUnix.Store(now.Unix())
			w.staleAuditStreak.Store(0)
			w.lastErr.Store("")
			return false, nil
		}
	}

	// Phase 2: Execute collection-layer maintenance (if needed) followed by
	// outer (*treedb.DB).CompactStorage as the single core executor.
	// When actionable sealed leaf_vlog generation count reaches the Band-1 floor,
	// use CompactStorageFull so small-generation consolidation (Full-mode policy)
	// can actually pack live small generations instead of no-oping in Quick mode.
	mode := CompactStorageQuick
	if assessment.band == bgStorageBandBloated || !autonomous || assessment.actionableLeafGens >= defaultBgCompactBand1LeafGenCount {
		mode = CompactStorageFull
	}

	w.inMaintenance.Store(true)
	defer w.inMaintenance.Store(false)

	var (
		hookDidWork       bool
		hookBudgetYielded bool
		coreDidWork       bool
		coreRan           bool
		coreOpts          CompactStorageOptions
		coreStats         CompactStorageStats
	)

	var collectionPlanStale bool
	if assessment.collectionActionable {
		hookDidWork, err = func() (bool, error) {
			w.inHookMaintenance.Store(true)
			defer w.inHookMaintenance.Store(false)
			return db.backend.RunStorageMaintenanceCoordinatorHooks(hookCtx)
		}()
		if err != nil {
			if isStorageMaintenanceBudgetYieldError(err) {
				hookBudgetYielded = true
				err = nil
			} else {
				w.runs.Add(1)
				w.lastRunUnix.Store(now.Unix())
				if autonomous {
					afterFgBytes := w.foregroundWriteBytes.Load()
					w.stateMu.Lock()
					w.backlogDeferCount = 0
					w.backlogDeferSince = time.Time{}
					w.clearBacklogRetryLocked()
					w.recordAutonomousBackoffLocked(now, beforeFgBytes, afterFgBytes)
					w.stateMu.Unlock()
				}
				if isBenignBackgroundStorageCompactionError(err) {
					w.lastErr.Store("")
					return false, nil
				}
				w.lastErr.Store(err.Error())
				return false, err
			}
		}
		collectionPlanStale = autonomous && !hookDidWork && !hookBudgetYielded &&
			w.readCommitSeq(db) != collectionPlanCommitSeq
	}

	if assessment.coreActionable || hookDidWork {
		coreOpts = CompactStorageOptions{
			Mode:                    mode,
			AllowStaleAuditSnapshot: true,
		}
		if autonomous {
			coreOpts = autonomousCompactStorageOptions(mode)
		}
		if settleOnly {
			var gc LeafGenerationGCStats
			gc, err = db.leafGenerationGC(runCtx, LeafGenerationGCOptions{}, true)
			coreStats.LeafGenerationGC.GenerationsDeleted = gc.GenerationsDeleted
			coreStats.LeafGenerationGC.FilesDeleted = gc.FilesDeleted
		} else {
			w.leafSettleAfter = time.Time{}
			w.hasLeafSettlePending.Store(false)
			coreStats, err = w.compactCore(runCtx, db, coreOpts, autonomous)
		}
		if err != nil {
			partialCoreWork := compactStorageDidWork(coreStats)
			anyWork := hookDidWork || partialCoreWork
			if autonomous && errors.Is(err, errCompactStorageDeferredVectorBuildActive) {
				w.deferredVectorBuildDeferred.Store(true)
				if !db.bgVac.deferredVectorBuildActive(w.now(), db) && w.deferredVectorBuildDeferred.Swap(false) {
					w.Kick()
				}
				db.bgVac.deferredVectorBuildDebt.Store(true)
				db.bgVac.deferredVectorBuildSkips.Add(1)
				w.runs.Add(1)
				w.lastRunUnix.Store(now.Unix())
				if anyWork {
					w.compactions.Add(1)
					w.lastCompactUnix.Store(now.Unix())
				}
				w.lastErr.Store("")
				return anyWork, nil
			}
			w.runs.Add(1)
			w.lastRunUnix.Store(now.Unix())
			if anyWork {
				w.compactions.Add(1)
				w.lastCompactUnix.Store(now.Unix())
			}
			var staleStreak uint64
			isTransientStale := isTransientStaleStorageCompactionError(err)
			if isTransientStale {
				staleStreak = w.staleAuditStreak.Add(1)
			}
			if autonomous {
				afterFgBytes := w.foregroundWriteBytes.Load()
				w.stateMu.Lock()
				w.backlogDeferCount = 0
				w.backlogDeferSince = time.Time{}
				w.clearBacklogRetryLocked()
				// Transient concurrent-write stale errors (ErrCompactStorageAuditStale,
				// ErrRecoverableRootSetStale) during Phase 2 execution are retryable on
				// the next tick on first occurrence or while concurrent foreground writes
				// are actively advancing; only engage exponential backoff when quiescent
				// stale failures repeat (staleStreak >= 2 && afterFgBytes <= beforeFgBytes)
				// or on other errors.
				if !isTransientStale || (staleStreak >= 2 && afterFgBytes <= beforeFgBytes) {
					w.recordAutonomousBackoffLocked(now, beforeFgBytes, afterFgBytes)
				}
				w.stateMu.Unlock()
			}
			if isTransientStale && staleStreak >= 2 {
				w.lastErr.Store(err.Error())
				return anyWork, nil
			}
			if isBenignBackgroundStorageCompactionError(err) {
				w.lastErr.Store("")
				return anyWork, nil
			}
			w.lastErr.Store(err.Error())
			return anyWork, err
		}
		coreRan = true
		coreDidWork = compactStorageDidWork(coreStats)
		if autonomous && !settleOnly && coreDidWork {
			w.armLeafSettle(db, coreStats)
		}
	}

	didWork := hookDidWork || coreDidWork
	w.runs.Add(1)
	w.lastRunUnix.Store(now.Unix())
	w.staleAuditStreak.Store(0)
	w.lastErr.Store("")
	if didWork {
		w.compactions.Add(1)
		w.lastCompactUnix.Store(now.Unix())
	}

	afterFgBytes := w.foregroundWriteBytes.Load()
	w.stateMu.Lock()
	w.backlogDeferCount = 0
	w.backlogDeferSince = time.Time{}
	w.clearBacklogRetryLocked()
	w.hasCleanLatch = false
	if autonomous {
		// Track collection/structural progress and core progress independently:
		// - Structural-only debt returning hookDidWork=false must NOT count as progress.
		// - Folding one overlay must NOT mask unrelated irreducible core debt.
		// - If pending overlays were already folded by a concurrent foreground
		//   commit between Phase 1 and Phase 2 (no remaining dirty hook state),
		//   do not treat the benign no-op as a stall.
		overlayClearedConcurrently := hookPlan.HasPendingOverlays &&
			hookPlan.ReclaimableBytes <= 0 &&
			(afterFgBytes > beforeFgBytes || w.readCommitSeq(db) != beforeCommitSeq) &&
			!db.backend.HasDirtyStorageMaintenanceCoordinatorHooks()
		collectionYieldedOnly := assessment.collectionActionable && !hookDidWork && !overlayClearedConcurrently && hookBudgetYielded
		collectionMadeProgress := !assessment.collectionActionable || hookDidWork || overlayClearedConcurrently
		coreMadeProgress := true
		coreDebtClearedConcurrently := false
		if assessment.coreActionable {
			if !coreRan {
				coreMadeProgress = false
			} else {
				afterIndexVacuumUnsupported := compactStoragePhaseUnsupported(coreStats.Phases, "index-vacuum")
				afterCoreReclaimable := corePlanReclaimableBytes(coreStats)
				beforeCoreReclaimable := assessment.coreReclaimableBytes
				// If planning counted actionable index freelist pages but
				// execution reported index-vacuum Unsupported, exclude the
				// planned freelist estimate from the progress delta so an
				// unshrunk unsupported vacuum cannot masquerade as reclaimed
				// storage and suppress no-progress backoff.
				if afterIndexVacuumUnsupported && assessment.indexVacuumActionable {
					indexPlannedBytes := corePlanIndexVacuumReclaimableBytes(corePlan)
					if beforeCoreReclaimable > indexPlannedBytes {
						beforeCoreReclaimable -= indexPlannedBytes
					} else {
						beforeCoreReclaimable = 0
					}
				}
				var reclaimedBytes int64
				if beforeCoreReclaimable > afterCoreReclaimable {
					reclaimedBytes = beforeCoreReclaimable - afterCoreReclaimable
				}
				directReclaimed := saturatingAddInt64(
					saturatingAddInt64(coreStats.ValueLogGC.BytesDeleted, coreStats.LeafGenerationGC.BytesDeleted),
					coreStats.ValueLogRewrite.SourceBytesReclaimed,
				)
				if indexShrink := usageDomainBytes(coreStats.Before, "index") - usageDomainBytes(coreStats.After, "index"); indexShrink > 0 {
					directReclaimed = saturatingAddInt64(directReclaimed, indexShrink)
				}
				if directReclaimed > reclaimedBytes {
					reclaimedBytes = directReclaimed
				}
				afterIndexVacuumActionable := coreStats.RemainingDebt.IndexVacuumRequired &&
					runtime.GOOS != "windows" &&
					!afterIndexVacuumUnsupported
				afterCoreStats := CompactStorageStats{
					Before:              coreStats.After,
					Phases:              coreStats.Phases,
					RemainingDebt:       coreStats.RemainingDebt,
					ValueLogRewritePlan: coreStats.ValueLogRewritePlan,
					LeafGenerationPlan:  coreStats.LeafGenerationPlan,
				}
				afterLeafPackGens, _ := actionableCoreLeafPackDebt(afterCoreStats)
				afterActionableLeafGens := afterLeafPackGens + coreStats.RemainingDebt.LeafGCGenerations
				beforeRewriteSegs, beforeRewriteBytes := actionableCoreValueLogRewriteDebt(corePlan)
				afterRewriteSegs, _ := actionableCoreValueLogRewriteDebt(afterCoreStats)
				beforeLeafPackGens, _ := actionableCoreLeafPackDebt(corePlan)
				beforeGCSegs := corePlan.RemainingDebt.ValueLogGCSegments
				afterGCSegs := coreStats.RemainingDebt.ValueLogGCSegments
				beforeLeafGCGens := corePlan.RemainingDebt.LeafGCGenerations
				afterLeafGCGens := coreStats.RemainingDebt.LeafGCGenerations
				afterCoreDebtRemains := afterCoreReclaimable > 0 || afterIndexVacuumActionable || afterActionableLeafGens >= defaultBgCompactBand1LeafGenCount
				// If compaction reclaimed bytes and drove core storage back into Band 0
				// (e.g., reclaiming < 2 MiB on a small DB while a few KiB of unsupported
				// leaf-pack debt remain below Band 1), treat it as progress so the next
				// autonomous pass can observe Band 0 and arm the clean latch instead of
				// entering exponential backoff.
				afterCoreConverged := (coreDidWork || reclaimedBytes > 0) &&
					coreStorageBytes(afterCoreStats) > 0 &&
					assessBgStorageDebt(afterCoreStats, treedbdb.CollectionMaintenancePlan{}).band == bgStorageBandConverged
				vacuumRan := assessment.indexVacuumActionable &&
					compactStoragePhaseSucceeded(coreStats.Phases, "index-vacuum")
				vacuumSucceeded := vacuumRan && !afterIndexVacuumActionable

				// Scale minimum progress proportionally to planned reclaimable debt
				// (10% of coreReclaimableBytes, floored at 64 KiB) so small/medium DBs
				// making meaningful multi-pass progress (e.g., 20-35% of 4-10 MiB debt)
				// are not frozen in exponential backoff mid-convergence, while 0-byte
				// or tiny irreducible debt still engages backoff cleanly. Quick mode
				// caps the bar at defaultBgCompactMinProgressBytes (2 MiB); Full mode
				// scales up with 10% of large debt.
				minProgress := assessment.coreReclaimableBytes / 10
				if minProgress < defaultBgCompactMinProgressFloorBytes {
					minProgress = defaultBgCompactMinProgressFloorBytes
				}
				if mode == CompactStorageQuick && minProgress > defaultBgCompactMinProgressBytes {
					minProgress = defaultBgCompactMinProgressBytes
				} else if autonomous && minProgress > defaultBgCompactAutonomousMinProgressCapBytes {
					minProgress = defaultBgCompactAutonomousMinProgressCapBytes
				}
				// If index-vacuum was planned as actionable but execution reported
				// Unsupported (e.g. private-COW / nativeSemanticActive) with no other
				// progress, treat as non-progress so backoff engages instead of spinning.
				unsupportedVacuumOnly := assessment.indexVacuumActionable &&
					afterIndexVacuumUnsupported &&
					reclaimedBytes < minProgress &&
					!coreDidWork
				// Transient phase deferral under concurrent foreground writes (such as
				// leaf-generation-pack publish-basis contention) is active write
				// contention, not static irreducible debt; do not engage a 10-minute
				// exponential backoff that would starve compaction under steady writes.
				deferredOnContention := compactStorageHasDeferredPhase(coreStats.Phases) &&
					(coreDidWork || reclaimedBytes > 0 || afterFgBytes > beforeFgBytes || w.readCommitSeq(db) != beforeCommitSeq)
				// Active-write dilution: when core compaction did real work
				// (rewrote/packed/GC'd segments) while concurrent foreground writes
				// arrived during the pass, newly appended write debt can mask the
				// pass's net debt reduction below minProgress. Credit it as progress
				// so continuous writers do not stall in 10m backoff mid-convergence,
				// while quiescent or zero-work irreducible debt still backs off.
				// However, if a planned value-log rewrite aborted for segment-count
				// reduction with zero copied records and did not shrink rewrite
				// segments, do not let an unrelated tiny pack/GC + concurrent write
				// reset backoff forever for the stuck rewrite.
				stuckRewriteAborted := coreStats.ValueLogRewrite.SegmentCountReductionAborted &&
					coreStats.ValueLogRewrite.RecordsCopied == 0 &&
					beforeRewriteSegs > 0 &&
					afterRewriteSegs >= beforeRewriteSegs
				activeWriteDilution := coreDidWork && afterFgBytes > beforeFgBytes && !stuckRewriteAborted
				// Concurrent debt supersession: if core execution legitimately
				// skipped (coreDidWork=false) because every planned actionable
				// debt category cleared completely (== 0) while foreground writes
				// or commits advanced (e.g., ValueLogRewriteSegments 1->0 replaced
				// by fresh ValueLogGCSegments from concurrent writes), allow one
				// backoff-neutral retry on the next tick instead of immediately
				// arming a 10m backoff. Guard against planCore(Default/Full) vs
				// compactCore(Quick) mode skew on Band 1 so Full-only small-segment
				// or zero-dead consolidation debt never suppresses backoff.
				writesAdvanced := afterFgBytes > beforeFgBytes || w.readCommitSeq(db) != beforeCommitSeq
				rewriteModeSkewSafe := mode != CompactStorageQuick ||
					(beforeRewriteBytes > 0 && rewritePlanIsQuickEligible(corePlan))
				leafPackModeSkewSafe := mode != CompactStorageQuick
				plannedRewriteCleared := beforeRewriteSegs > 0 && afterRewriteSegs == 0 && rewriteModeSkewSafe
				plannedGCCleared := beforeGCSegs > 0 && afterGCSegs == 0
				plannedLeafPackCleared := beforeLeafPackGens > 0 && afterLeafPackGens == 0 && leafPackModeSkewSafe
				plannedLeafGCCleared := beforeLeafGCGens > 0 && afterLeafGCGens == 0
				plannedIndexVacCleared := assessment.indexVacuumActionable && !afterIndexVacuumActionable
				anyPlannedDebtCleared := plannedRewriteCleared || plannedGCCleared || plannedLeafPackCleared || plannedLeafGCCleared || plannedIndexVacCleared
				coreDebtClearedConcurrently = !unsupportedVacuumOnly &&
					!coreDidWork &&
					writesAdvanced &&
					anyPlannedDebtCleared &&
					(beforeRewriteSegs == 0 || plannedRewriteCleared) &&
					(beforeGCSegs == 0 || plannedGCCleared) &&
					(beforeLeafPackGens == 0 || plannedLeafPackCleared) &&
					(beforeLeafGCGens == 0 || plannedLeafGCCleared) &&
					(!assessment.indexVacuumActionable || plannedIndexVacCleared)
				// A budget-capped value-log rewrite slice can migrate live
				// pointers out of a large (>256 MiB) segment without
				// unreferencing the source segment until a subsequent slice
				// completes. Credit that bounded migration as incremental
				// progress so multi-slice evacuation does not stall in backoff.
				boundedRewriteSliceProgress := coreOpts.ValueLogRewriteMaxCopiedBytes > 0 &&
					coreStats.ValueLogRewrite.RecordsCopied > 0 &&
					coreStats.ValueLogRewrite.SourceBytesProcessed >= minProgress
				leafGensReduced := assessment.actionableLeafGens >= defaultBgCompactBand1LeafGenCount &&
					afterActionableLeafGens < assessment.actionableLeafGens
				// A successful vacuum can retire the last actionable leaf generations
				// while the final plan still calls for another vacuum. Credit the
				// retired generations even if their original count was below Band 1.
				vacuumRetiredLeafDebt := vacuumRan && assessment.actionableLeafGens > 0 && afterActionableLeafGens == 0
				coreMadeProgress = !unsupportedVacuumOnly && (!afterCoreDebtRemains || afterCoreConverged || vacuumSucceeded || reclaimedBytes >= minProgress || boundedRewriteSliceProgress || leafGensReduced || vacuumRetiredLeafDebt || deferredOnContention || activeWriteDilution)
			}
		}

		if collectionMadeProgress && coreMadeProgress {
			w.collectionPlanRetried = false
			w.coreDebtSupersessionRetried = false
			w.lastWriteKickFgBytes = afterFgBytes
			w.noProgressStreak = 0
			w.backoffUntil = time.Time{}
			w.noProgressStreakAtomic.Store(0)
			w.backoffUntilUnix.Store(0)
		} else if collectionPlanStale && coreMadeProgress && !w.collectionPlanRetried {
			// A commit between collection planning and execution may invalidate
			// the observed debt. Give the newer state one fresh pass before
			// applying no-progress backoff.
			w.collectionPlanRetried = true
			w.Kick()
		} else if coreDebtClearedConcurrently && collectionMadeProgress && !w.coreDebtSupersessionRetried {
			// Keep backoff accounting neutral (neither reset noProgressStreak nor
			// clear backoffUntil) and allow at most one consecutive zero-work
			// retry so trickle writes cannot suppress backoff indefinitely.
			w.coreDebtSupersessionRetried = true
			w.lastWriteKickFgBytes = afterFgBytes
			w.Kick()
		} else if collectionYieldedOnly && coreMadeProgress {
			// A partial GC rotation yielded on pass budget without deleting any
			// segments yet: keep backoff accounting neutral (neither reset an
			// existing streak nor increment backoff) until the rotation either
			// makes real progress or completes unsuccessfully.
			w.lastWriteKickFgBytes = afterFgBytes
		} else {
			w.recordAutonomousBackoffLocked(now, beforeFgBytes, afterFgBytes)
			// Only a successful first stall with leaf work can earn a
			// retry. Baseline after maintenance so its own publications
			// cannot reawaken an unchanged, irreducible database.
			remainingPacks, _ := actionableCoreLeafPackDebt(coreStats)
			if w.noProgressStreak == 1 && coreRan && (assessment.actionableLeafGens > 0 ||
				coreStats.RemainingDebt.LeafGCGenerations > 0 || remainingPacks > 0) {
				w.leafRetryArmed = true
				w.leafRetryCommitSeq = w.readCommitSeq(db)
				w.leafRetryQuietSince = time.Time{}
			}
		}
	} else {
		w.lastWriteKickFgBytes = afterFgBytes
	}
	w.stateMu.Unlock()

	return didWork, nil
}

func (w *bgStorageMaintainWorker) runFallbackFullCompactionOnStalePlan(ctx context.Context, db *DB, now time.Time, beforeFgBytes uint64) (bool, error) {
	w.inMaintenance.Store(true)
	w.leafSettleAfter = time.Time{}
	w.hasLeafSettlePending.Store(false)
	coreStats, err := w.compactCore(ctx, db, autonomousCompactStorageOptions(CompactStorageFull), true)
	w.inMaintenance.Store(false)

	w.runs.Add(1)
	w.lastRunUnix.Store(now.Unix())
	afterFgBytes := w.foregroundWriteBytes.Load()

	if err != nil {
		if errors.Is(err, errCompactStorageDeferredVectorBuildActive) {
			w.deferredVectorBuildDeferred.Store(true)
			if !db.bgVac.deferredVectorBuildActive(w.now(), db) && w.deferredVectorBuildDeferred.Swap(false) {
				w.Kick()
			}
			db.bgVac.deferredVectorBuildDebt.Store(true)
			db.bgVac.deferredVectorBuildSkips.Add(1)
			w.lastErr.Store("")
			return false, nil
		}
		w.stateMu.Lock()
		w.backlogDeferCount = 0
		w.backlogDeferSince = time.Time{}
		w.clearBacklogRetryLocked()
		w.recordAutonomousBackoffLocked(now, beforeFgBytes, afterFgBytes)
		w.stateMu.Unlock()
		if isTransientStaleStorageCompactionError(err) && w.staleAuditStreak.Load() >= 2 {
			w.lastErr.Store(err.Error())
			return false, nil
		}
		if isBenignBackgroundStorageCompactionError(err) {
			w.lastErr.Store("")
			return false, nil
		}
		w.lastErr.Store(err.Error())
		return false, err
	}

	didWork := compactStorageDidWork(coreStats)
	w.staleAuditStreak.Store(0)
	w.lastErr.Store("")
	if didWork {
		w.armLeafSettle(db, coreStats)
		w.compactions.Add(1)
		w.lastCompactUnix.Store(now.Unix())
	}

	w.stateMu.Lock()
	w.backlogDeferCount = 0
	w.backlogDeferSince = time.Time{}
	w.clearBacklogRetryLocked()
	w.hasCleanLatch = false
	if didWork {
		w.lastWriteKickFgBytes = afterFgBytes
		w.noProgressStreak = 0
		w.backoffUntil = time.Time{}
		w.noProgressStreakAtomic.Store(0)
		w.backoffUntilUnix.Store(0)
	} else {
		w.recordAutonomousBackoffLocked(now, beforeFgBytes, afterFgBytes)
	}
	w.stateMu.Unlock()
	return didWork, nil
}

func planHasHiddenPinnedDebt(plan CompactStorageStats) bool {
	return plan.ValueLogGC.SegmentsProtectedRetained > 0 ||
		plan.ValueLogGC.SegmentsProtectedOther > 0 ||
		plan.ValueLogGC.ObservedSourceSegmentsProtected > 0 ||
		plan.LeafGenerationGC.GenerationsRetiring > 0
}

// planHasHiddenPinnedDebtForDB checks hidden pinned storage debt while
// excluding open active caching.DB writer segments (ActiveValueLogWriterPaths)
// from SegmentsProtectedOther so converged stores with open active writer lanes
// outside valueLogKeepRecentSegmentsPerLane latch clean after their first audit.
func (w *bgStorageMaintainWorker) planHasHiddenPinnedDebtForDB(db *DB, plan CompactStorageStats) bool {
	if plan.ValueLogGC.SegmentsProtectedRetained > 0 ||
		plan.ValueLogGC.ObservedSourceSegmentsProtected > 0 ||
		plan.LeafGenerationGC.GenerationsRetiring > 0 {
		return true
	}
	if plan.ValueLogGC.SegmentsProtectedOther <= 0 {
		return false
	}
	if db == nil || db.cached == nil || db.backend == nil {
		return true
	}
	activeWriters := db.cached.ActiveValueLogWriterPaths()
	if len(activeWriters) == 0 {
		return true
	}
	activeSet := make(map[string]struct{}, len(activeWriters))
	for _, p := range activeWriters {
		if p != "" {
			activeSet[p] = struct{}{}
		}
	}
	var protected []string
	if db.cached.COWMode() {
		protected = db.cached.ValueLogProtectedPaths()
	} else {
		protected = db.cached.ValueLogInUsePaths()
	}
	for _, p := range protected {
		if p == "" {
			continue
		}
		if _, isActive := activeSet[p]; isActive {
			continue
		}
		if _, err := os.Stat(p); err == nil || !os.IsNotExist(err) {
			return true
		}
	}
	return false
}

func usageDomainBytes(usages []CompactStorageUsage, name string) int64 {
	for _, u := range usages {
		if u.Name == name && u.Bytes > 0 {
			return u.Bytes
		}
	}
	return 0
}

func coreStorageBytes(stats CompactStorageStats) int64 {
	usages := stats.Before
	if len(usages) == 0 {
		usages = stats.After
	}
	var total int64
	for _, u := range usages {
		switch u.Name {
		case "index", "leaf_vlog", "value_vlog":
			if u.Bytes > 0 {
				total = saturatingAddInt64(total, u.Bytes)
			}
		}
	}
	return total
}

// actionableCoreValueLogRewriteDebt computes the non-pure-codec-upgrade
// value-log rewrite segment count and stale reclaimable bytes from corePlan.
// Pure 0%-stale MinLZ codec-upgrade segments are excluded so background
// storage compaction does not trigger coarse Band-2 stalls during active
// workloads, while real stale bloat in stale MinLZ segments or coexisting
// stale ZSTD segments is always preserved.
// rewritePlanIsQuickEligible reports whether every actionable planned value-log
// rewrite segment (excluding pure zero-stale codec-upgrade segments, matching
// actionableCoreValueLogRewriteDebt) satisfies CompactStorageQuick's default
// policy (stale ratio >= 0.30, non-coalesce-only, positive stale bytes), ruling
// out Full-only small-segment consolidation skew when planCore(Default/Full)
// feeds compactCore(Quick).
func rewritePlanIsQuickEligible(corePlan CompactStorageStats) bool {
	plan := corePlan.ValueLogRewritePlan
	actionable := 0
	for _, seg := range plan.SelectedSegments {
		if seg.BytesStale <= 0 && seg.CodecUpgradeEligible {
			continue
		}
		if seg.CoalesceOnly || seg.BytesTotal <= 0 || seg.BytesStale <= 0 {
			return false
		}
		if float64(seg.BytesStale)/float64(seg.BytesTotal) < 0.30 {
			return false
		}
		actionable++
	}
	return actionable > 0
}

func actionableCoreValueLogRewriteDebt(corePlan CompactStorageStats) (segments int, bytes int64) {
	plan := corePlan.ValueLogRewritePlan
	if plan.SegmentsSelected > 0 || len(plan.SelectedSegments) > 0 {
		realStaleBytes := plan.SelectedBytesStale
		if realStaleBytes < 0 {
			realStaleBytes = 0
		}
		if realStaleBytes == 0 && plan.CodecUpgradeSegments > 0 && plan.SegmentsSelected == plan.CodecUpgradeSegments {
			return 0, 0
		}
		if len(plan.SelectedSegments) > 0 {
			for _, seg := range plan.SelectedSegments {
				if seg.BytesStale > 0 || !seg.CodecUpgradeEligible {
					segments++
				}
			}
		} else {
			segments = plan.SegmentsSelected
			if realStaleBytes == 0 && plan.CodecUpgradeSegments > 0 {
				segments -= plan.CodecUpgradeSegments
				if segments < 0 {
					segments = 0
				}
			}
		}
		return segments, realStaleBytes
	}
	d := corePlan.RemainingDebt
	if d.ValueLogCodecUpgradeSegments > 0 &&
		d.ValueLogRewriteSegments == d.ValueLogCodecUpgradeSegments &&
		(d.ValueLogRewriteBytes == 0 || d.ValueLogRewriteBytes == d.ValueLogCodecUpgradeBytes) {
		return 0, 0
	}
	return d.ValueLogRewriteSegments, d.ValueLogRewriteBytes
}

// actionableCoreLeafPackDebt computes the non-pure-codec-upgrade leaf-pack
// generation count and dead reclaimable bytes from corePlan. Pure 0%-dead
// fast-codec (LZ4/MinLZ) leaf-generation codec-upgrade candidates are excluded
// so background storage compaction does not trigger coarse Band-1/Band-2 stalls
// during active workloads, while real dead-byte leaf bloat and small-generation
// consolidation candidates are always preserved.
func actionableCoreLeafPackDebt(corePlan CompactStorageStats) (generations int, bytes int64) {
	d := corePlan.RemainingDebt
	plan := corePlan.LeafGenerationPlan
	if len(plan.Candidates) > 0 || plan.CodecUpgradeCandidates > 0 {
		realDeadBytes := d.LeafPackBytes
		if realDeadBytes < 0 {
			realDeadBytes = 0
		}
		if realDeadBytes == 0 && plan.ConsolidationCandidates == 0 && plan.CodecUpgradeCandidates > 0 && len(plan.Candidates) == plan.CodecUpgradeCandidates {
			return 0, 0
		}
		if len(plan.Candidates) > 0 {
			for _, gen := range plan.Candidates {
				if gen.BytesDead > 0 || gen.ConsolidationEligible || !gen.CodecUpgradeEligible {
					generations++
				}
			}
			if d.LeafPackGenerations >= 0 && generations > d.LeafPackGenerations {
				generations = d.LeafPackGenerations
			}
			return generations, realDeadBytes
		}
		generations = d.LeafPackGenerations
		if realDeadBytes == 0 && plan.ConsolidationCandidates == 0 && plan.CodecUpgradeCandidates > 0 {
			generations -= plan.CodecUpgradeCandidates
			if generations < 0 {
				generations = 0
			}
		}
		return generations, realDeadBytes
	}
	return d.LeafPackGenerations, d.LeafPackBytes
}

func corePlanIndexVacuumReclaimableBytes(corePlan CompactStorageStats) int64 {
	d := corePlan.RemainingDebt
	if !d.IndexVacuumRequired ||
		runtime.GOOS == "windows" ||
		compactStoragePhaseUnsupported(corePlan.Phases, "index-vacuum") ||
		d.IndexVacuumFreelistReclaimablePages == 0 {
		return 0
	}
	if d.IndexVacuumFreelistReclaimablePages > uint64(math.MaxInt64/page.PageSize) {
		return math.MaxInt64
	}
	return int64(d.IndexVacuumFreelistReclaimablePages) * page.PageSize
}

func corePlanReclaimableBytes(corePlan CompactStorageStats) int64 {
	var total int64
	_, vlogRewriteBytes := actionableCoreValueLogRewriteDebt(corePlan)
	if vlogRewriteBytes > 0 {
		total = saturatingAddInt64(total, vlogRewriteBytes)
	}
	d := corePlan.RemainingDebt
	if d.ValueLogGCBytes > 0 {
		total = saturatingAddInt64(total, d.ValueLogGCBytes)
	}
	_, leafPackBytes := actionableCoreLeafPackDebt(corePlan)
	if leafPackBytes > 0 {
		total = saturatingAddInt64(total, leafPackBytes)
	}
	if d.LeafGCBytes > 0 {
		total = saturatingAddInt64(total, d.LeafGCBytes)
	}
	if indexReclaimBytes := corePlanIndexVacuumReclaimableBytes(corePlan); indexReclaimBytes > 0 {
		total = saturatingAddInt64(total, indexReclaimBytes)
	}
	return total
}

func coreDebtReclaimableBytes(d CompactStorageDebt) int64 {
	return corePlanReclaimableBytes(CompactStorageStats{RemainingDebt: d})
}

func compactStoragePhaseUnsupported(phases []treedbdb.CompactStoragePhaseStats, name string) bool {
	for _, p := range phases {
		if p.Name == name && p.Status == CompactStoragePhaseStatusUnsupported {
			return true
		}
	}
	return false
}

func compactStoragePhaseSucceeded(phases []treedbdb.CompactStoragePhaseStats, name string) bool {
	for _, p := range phases {
		if p.Name == name && p.Status == CompactStoragePhaseStatusSucceeded {
			return true
		}
	}
	return false
}

func compactStorageHasDeferredPhase(phases []treedbdb.CompactStoragePhaseStats) bool {
	for _, p := range phases {
		if p.Status == CompactStoragePhaseStatusDeferred {
			return true
		}
	}
	return false
}

func assessBgStorageDebt(corePlan CompactStorageStats, hookPlan treedbdb.CollectionMaintenancePlan) bgStorageDebtAssessment {
	coreBytes := coreStorageBytes(corePlan)
	totalBytes := coreBytes
	if hookPlan.ColumnAssetsTotalBytes > 0 {
		totalBytes = saturatingAddInt64(totalBytes, hookPlan.ColumnAssetsTotalBytes)
	}

	indexVacuumActionable := corePlan.RemainingDebt.IndexVacuumRequired &&
		runtime.GOOS != "windows" &&
		!compactStoragePhaseUnsupported(corePlan.Phases, "index-vacuum")

	coreReclaimable := corePlanReclaimableBytes(corePlan)
	hookReclaimable := hookPlan.ReclaimableBytes
	if hookReclaimable < 0 {
		hookReclaimable = 0
	}
	reclaimable := saturatingAddInt64(coreReclaimable, hookReclaimable)

	bloatRatio := 1.0
	if !hookPlan.IncompleteScan && totalBytes > 0 && reclaimable > 0 {
		denom := totalBytes - reclaimable
		if denom < 1 {
			denom = 1
		}
		bloatRatio = float64(totalBytes) / float64(denom)
	}
	// When collection planning is incomplete (due to pass budget exhaustion
	// under commit churn or a per-collection timeout), defer collection-layer
	// ratio triggers (whose totals are incomplete) but still evaluate core-only
	// ratio debt so incomplete collection rotations can never starve
	// independently actionable core storage maintenance.
	coreOnlyRatio := 1.0
	if hookPlan.IncompleteScan && coreBytes > 0 && coreReclaimable > 0 {
		denom := coreBytes - coreReclaimable
		if denom < 1 {
			denom = 1
		}
		coreOnlyRatio = float64(coreBytes) / float64(denom)
		bloatRatio = coreOnlyRatio
	}

	nonCodecVlogRewriteSegments, nonCodecVlogRewriteBytes := actionableCoreValueLogRewriteDebt(corePlan)
	nonCodecLeafPackGenerations, nonCodecLeafPackBytes := actionableCoreLeafPackDebt(corePlan)
	actionableLeafGens := nonCodecLeafPackGenerations + corePlan.RemainingDebt.LeafGCGenerations
	coreActionable := hasActionableBackgroundStorageDebtForPlan(corePlan) &&
		(!corePlan.RemainingDebt.IndexVacuumRequired || indexVacuumActionable ||
			nonCodecVlogRewriteSegments > 0 ||
			nonCodecVlogRewriteBytes > 0 ||
			corePlan.RemainingDebt.ValueLogGCSegments > 0 ||
			corePlan.RemainingDebt.ValueLogGCBytes > 0 ||
			nonCodecLeafPackGenerations > 0 ||
			nonCodecLeafPackBytes > 0 ||
			corePlan.RemainingDebt.LeafGCGenerations > 0 ||
			corePlan.RemainingDebt.LeafGCBytes > 0)

	band1MinBytes := int64(defaultBgCompactBand1MinBytes)
	band2MinBytes := int64(defaultBgCompactBand2MinBytes)
	if totalBytes > 0 {
		if scaled := totalBytes / 32; scaled > band1MinBytes {
			band1MinBytes = scaled
		}
		if scaled := totalBytes / 16; scaled > band2MinBytes {
			band2MinBytes = scaled
		}
	}

	collectionActionable := hookPlan.HasPendingOverlays || hookPlan.StructuralDebt ||
		(!hookPlan.IncompleteScan && hookReclaimable > 0) ||
		(hookPlan.IncompleteScan && hookReclaimable >= band1MinBytes)

	band := bgStorageBandConverged
	switch {
	case (!hookPlan.IncompleteScan && bloatRatio >= defaultBgCompactBand2Ratio) ||
		(hookPlan.IncompleteScan && coreOnlyRatio >= defaultBgCompactBand2Ratio) ||
		reclaimable >= band2MinBytes ||
		actionableLeafGens >= defaultBgCompactBand2LeafGenCount ||
		indexVacuumActionable:
		band = bgStorageBandBloated
	case (!hookPlan.IncompleteScan && bloatRatio >= defaultBgCompactBand1Ratio && reclaimable >= defaultBgCompactBand1RatioMinBytes) ||
		(hookPlan.IncompleteScan && coreOnlyRatio >= defaultBgCompactBand1Ratio && coreReclaimable >= defaultBgCompactBand1RatioMinBytes) ||
		reclaimable >= band1MinBytes ||
		actionableLeafGens >= defaultBgCompactBand1LeafGenCount ||
		hookPlan.StructuralDebt ||
		hookPlan.HasPendingOverlays:
		band = bgStorageBandModerate
	}

	return bgStorageDebtAssessment{
		band:                  band,
		totalBytes:            totalBytes,
		reclaimableBytes:      reclaimable,
		coreReclaimableBytes:  coreReclaimable,
		actionableLeafGens:    actionableLeafGens,
		bloatRatio:            bloatRatio,
		indexVacuumActionable: indexVacuumActionable,
		coreActionable:        coreActionable,
		collectionActionable:  collectionActionable,
	}
}

func bgStorageMaintainStatsInto(out map[string]string, w *bgStorageMaintainWorker) {
	if out == nil || w == nil {
		return
	}
	out["treedb.bg_storage_compact.enabled"] = fmt.Sprintf("%t", w.Enabled())
	out["treedb.bg_storage_compact.interval_ms"] = fmt.Sprintf("%d", w.interval.Milliseconds())
	out["treedb.bg_storage_compact.runs"] = fmt.Sprintf("%d", w.runs.Load())
	out["treedb.bg_storage_compact.started_runs"] = fmt.Sprintf("%d", w.startedRuns.Load())
	out["treedb.bg_storage_compact.in_flight"] = fmt.Sprintf("%t", w.inFlight.Load())
	out["treedb.bg_storage_compact.active_since_unix"] = fmt.Sprintf("%d", w.activeSinceUnix.Load())
	out["treedb.bg_storage_compact.compactions"] = fmt.Sprintf("%d", w.compactions.Load())
	out["treedb.bg_storage_compact.bulk_ingest_skips_total"] = fmt.Sprintf("%d", w.bulkIngestSkips.Load())
	gateWaits := fmt.Sprintf("%d", w.gateWaits.Load())
	gateSkips := fmt.Sprintf("%d", w.gateSkips.Load())
	out["treedb.bg_storage_compact.gate_waits"] = gateWaits
	out["treedb.bg_storage_compact.gate_waits_total"] = gateWaits
	out["treedb.bg_storage_compact.gate_skips"] = gateSkips
	out["treedb.bg_storage_compact.gate_skips_total"] = gateSkips
	out["treedb.bg_storage_compact.last_run_unix"] = fmt.Sprintf("%d", w.lastRunUnix.Load())
	out["treedb.bg_storage_compact.last_compact_unix"] = fmt.Sprintf("%d", w.lastCompactUnix.Load())
	out["treedb.bg_storage_compact.band"] = fmt.Sprintf("%d", w.lastBand.Load())
	out["treedb.bg_storage_compact.no_progress_streak"] = fmt.Sprintf("%d", w.noProgressStreakAtomic.Load())
	out["treedb.bg_storage_compact.backoff_until_unix"] = fmt.Sprintf("%d", w.backoffUntilUnix.Load())
	ratioMilli := w.lastBloatRatioMilli.Load()
	if ratioMilli == 0 {
		ratioMilli = 1000
	}
	out["treedb.bg_storage_compact.last_bloat_ratio_milli"] = fmt.Sprintf("%d", ratioMilli)
	out["treedb.bg_storage_compact.last_reclaimable_bytes"] = fmt.Sprintf("%d", w.lastReclaimableBytes.Load())
	out["treedb.bg_storage_compact.stale_audit_streak"] = fmt.Sprintf("%d", w.staleAuditStreak.Load())
	w.stateMu.Lock()
	cleanLatch := w.hasCleanLatch
	cleanLatchCoordEpoch := w.lastCleanCoordEpoch
	w.stateMu.Unlock()
	out["treedb.bg_storage_compact.clean_latch"] = fmt.Sprintf("%t", cleanLatch)
	out["treedb.bg_storage_compact.clean_latch_coord_epoch"] = fmt.Sprintf("%d", cleanLatchCoordEpoch)
	if v := w.lastErr.Load(); v != nil {
		if s, ok := v.(string); ok && s != "" {
			out["treedb.bg_storage_compact.last_err"] = s
		}
	}
}

// KickBackgroundStorageCompaction requests an immediate asynchronous
// debt-gated storage compaction pass if background storage compaction is enabled.
func (db *DB) KickBackgroundStorageCompaction() {
	if db == nil {
		return
	}
	db.bgStorageMaintain.Kick()
}

// RunBackgroundStorageCompactionOnce runs one synchronous debt-gated storage
// compaction pass (invoking registered CollectionManager hooks and core
// CompactStoragePlan/CompactStorage when debt exists).
func (db *DB) RunBackgroundStorageCompactionOnce(ctx context.Context) (bool, error) {
	if err := db.ensureOpen(); err != nil {
		return false, err
	}
	return db.bgStorageMaintain.runOnce(ctx, db)
}

func isStorageMaintenanceBudgetYieldError(err error) bool {
	if err == nil {
		return false
	}
	if multi, ok := err.(interface{ Unwrap() []error }); ok {
		errs := multi.Unwrap()
		if len(errs) == 0 {
			return false
		}
		hasNonNil := false
		for _, sub := range errs {
			if sub == nil {
				continue
			}
			hasNonNil = true
			if !isStorageMaintenanceBudgetYieldError(sub) {
				return false
			}
		}
		return hasNonNil
	}
	if y, ok := err.(interface{ StorageMaintenanceBudgetYield() bool }); ok && y.StorageMaintenanceBudgetYield() {
		return true
	}
	if wrapped := errors.Unwrap(err); wrapped != nil {
		return isStorageMaintenanceBudgetYieldError(wrapped)
	}
	return false
}

func isTransientStaleStorageCompactionError(err error) bool {
	if err == nil {
		return false
	}
	hasStale := errors.Is(err, ErrCompactStorageAuditStale) ||
		errors.Is(err, treedbdb.ErrRecoverableRootSetStale)
	if !hasStale {
		return false
	}
	return isTransientStaleStorageCompactionErrorWithContext(err, true)
}

func containsJoinedError(err error) bool {
	for err != nil {
		if _, ok := err.(interface{ Unwrap() []error }); ok {
			return true
		}
		err = errors.Unwrap(err)
	}
	return false
}

func isTransientStaleStorageCompactionErrorWithContext(err error, allowInvalidCandidate bool) bool {
	if err == nil {
		return false
	}
	if multi, ok := err.(interface{ Unwrap() []error }); ok {
		errs := multi.Unwrap()
		if len(errs) == 0 {
			return false
		}
		hasNonNil := false
		for _, sub := range errs {
			if sub == nil {
				continue
			}
			hasNonNil = true
			if !isTransientStaleStorageCompactionErrorWithContext(sub, allowInvalidCandidate) {
				return false
			}
		}
		return hasNonNil
	}
	if wrapped := errors.Unwrap(err); wrapped != nil && containsJoinedError(wrapped) {
		return isTransientStaleStorageCompactionErrorWithContext(wrapped, allowInvalidCandidate)
	}
	if allowInvalidCandidate && errors.Is(err, rootpublication.ErrInvalidCandidate) {
		return true
	}
	return errors.Is(err, ErrCompactStorageAuditStale) ||
		errors.Is(err, treedbdb.ErrRecoverableRootSetStale)
}

func isBenignBackgroundStorageCompactionError(err error) bool {
	if err == nil {
		return true
	}
	hasStale := errors.Is(err, ErrCompactStorageAuditStale) ||
		errors.Is(err, treedbdb.ErrRecoverableRootSetStale)
	return isBenignBackgroundStorageCompactionErrorWithContext(err, hasStale)
}

func isBenignBackgroundStorageCompactionErrorWithContext(err error, allowInvalidCandidate bool) bool {
	if err == nil {
		return true
	}
	if multi, ok := err.(interface{ Unwrap() []error }); ok {
		errs := multi.Unwrap()
		if len(errs) == 0 {
			return false
		}
		hasNonNil := false
		for _, sub := range errs {
			if sub == nil {
				continue
			}
			hasNonNil = true
			if !isBenignBackgroundStorageCompactionErrorWithContext(sub, allowInvalidCandidate) {
				return false
			}
		}
		return hasNonNil
	}
	if wrapped := errors.Unwrap(err); wrapped != nil && containsJoinedError(wrapped) {
		return isBenignBackgroundStorageCompactionErrorWithContext(wrapped, allowInvalidCandidate)
	}
	if allowInvalidCandidate && errors.Is(err, rootpublication.ErrInvalidCandidate) {
		return true
	}
	if !backgroundIndexVacuumShouldReport(err) ||
		errors.Is(err, ErrClosed) ||
		errors.Is(err, treedbdb.ErrNativeSemanticUnsupported) ||
		isTransientStaleStorageCompactionErrorWithContext(err, allowInvalidCandidate) {
		return true
	}
	return strings.Contains(err.Error(), "requires two recoverable durable slots")
}

func hasActionableBackgroundStorageDebtForPlan(corePlan CompactStorageStats) bool {
	d := corePlan.RemainingDebt
	nonCodecVlogRewriteSegments, nonCodecVlogRewriteBytes := actionableCoreValueLogRewriteDebt(corePlan)
	nonCodecLeafPackGenerations, nonCodecLeafPackBytes := actionableCoreLeafPackDebt(corePlan)
	if nonCodecVlogRewriteSegments > 0 ||
		nonCodecVlogRewriteBytes > 0 ||
		d.ValueLogGCSegments > 0 ||
		d.ValueLogGCBytes > 0 ||
		nonCodecLeafPackGenerations > 0 ||
		nonCodecLeafPackBytes > 0 ||
		d.LeafGCGenerations > 0 ||
		d.LeafGCBytes > 0 {
		return true
	}
	// Online index vacuum is unsupported on Windows; avoid invoking
	// CompactStorage in a no-op loop when only index vacuum debt is present.
	return d.IndexVacuumRequired && runtime.GOOS != "windows"
}

func hasActionableBackgroundStorageDebt(d CompactStorageDebt) bool {
	return hasActionableBackgroundStorageDebtForPlan(CompactStorageStats{RemainingDebt: d})
}

func compactStorageDidWork(stats CompactStorageStats) bool {
	if stats.ValueLogRewrite.RecordsCopied > 0 ||
		stats.ValueLogRewrite.ValueRecordsCopied > 0 ||
		stats.ValueLogGC.SegmentsDeleted > 0 ||
		stats.LeafGenerationGC.GenerationsDeleted > 0 ||
		stats.LeafGenerationGC.FilesDeleted > 0 ||
		stats.SystemMetadataGC.OpsCommitted > 0 ||
		stats.ZeroByteValueLogFilesDeleted > 0 {
		return true
	}
	for _, pack := range stats.LeafGenerationPacks {
		if pack.Ran {
			return true
		}
	}
	for _, phase := range stats.Phases {
		if phase.Status == CompactStoragePhaseStatusSucceeded {
			return true
		}
	}
	return false
}
