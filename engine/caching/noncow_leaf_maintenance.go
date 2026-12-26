package caching

import (
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"weak"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/rootpublication"
)

const (
	nonCOWLeafPackInterval                 = 30 * time.Second
	nonCOWLeafPackDebtInterval             = 3 * time.Second
	nonCOWLeafPackDebtGenerations          = 6
	nonCOWLeafPackDebtBytes                = 64 << 20
	nonCOWLeafPackEmergencyDebtGenerations = 64
	nonCOWLeafPackEmergencyDebtBytes       = 256 << 20
	nonCOWLeafPackGenerations              = 2
	nonCOWLeafPackDebtGenerationsBatch     = 6
	nonCOWLeafPackCopyBytes                = 32 << 20
	nonCOWLeafPackDebtCopyBytes            = 64 << 20
	nonCOWLeafPackMinGenerations           = 1
	nonCOWLeafPackMinCopyBytes             = 8 << 20
	nonCOWLeafPackMaxTimeoutShift          = 3
	nonCOWLeafPackTimeout                  = 5 * time.Second
	nonCOWLeafGCTimeout                    = 15 * time.Second
	nonCOWLeafGCEmergencyTimeout           = 60 * time.Second
	nonCOWLeafGCMinInterval                = 30 * time.Second
	nonCOWLeafGCTimeoutLogMinInterval      = time.Minute
	nonCOWLeafBackoffBase                  = 30 * time.Second
	nonCOWLeafBackoffMax                   = 5 * time.Minute
	nonCOWLeafPackWriteBurstGrace          = 2 * time.Second
)

type nonCOWLeafMaintenanceState struct {
	lastPackAttemptNS        atomic.Int64
	lastPackErrored          atomic.Bool
	lastPackNoCandidates     atomic.Bool
	lastPackFastRetry        atomic.Bool
	lastEmergencyNegProbeNS  atomic.Int64
	lastGCAttemptNS          atomic.Int64
	lastGCTimeoutLogNS       atomic.Int64
	actionableReclaimBytes   atomic.Int64
	packTimeoutStreak        atomic.Uint64
	packBackoffUntilNS       atomic.Int64
	gcTimeoutStreak          atomic.Uint64
	gcBackoffUntilNS         atomic.Int64
	gcSoftCooldownUntilNS    atomic.Int64
	gcResumePending          atomic.Bool
	timeoutShift             atomic.Int32
	timeoutShiftUpdatedNS    atomic.Int64
	backendMaintenanceActive atomic.Int64
}

type backendMaintenanceActiveReader interface {
	MaintenanceActive() bool
}

type backendLeafGenerationGCTryRunner interface {
	TryLeafGenerationGC(context.Context, backenddb.LeafGenerationGCOptions) (backenddb.LeafGenerationGCStats, error)
}

type backendLeafGenerationPackTryRunner interface {
	TryLeafGenerationPackRunOnce(context.Context, backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error)
}

type backendLeafGenerationDeletedTryPruner interface {
	TryPruneDeletedLeafGenerations() (generationsDeleted int, filesDeleted int, err error)
}

func (db *DB) runPeriodicNonCOWLeafGC(ctx context.Context) (stats backenddb.LeafGenerationGCStats, busy bool, err error) {
	if !db.indexOuterLeavesInValueLog {
		return backenddb.LeafGenerationGCStats{}, false, nil
	}
	start := time.Now()
	if tryRunner, ok := db.backend.(backendLeafGenerationGCTryRunner); ok {
		stats, err = tryRunner.TryLeafGenerationGC(ctx, db.leafGenerationGCOptions())
		if errors.Is(err, backenddb.ErrMaintenanceBusy) {
			return backenddb.LeafGenerationGCStats{}, true, nil
		}
	} else {
		runner, ok := db.backend.(backendLeafGenerationGCRunner)
		if !ok {
			return backenddb.LeafGenerationGCStats{}, false, nil
		}
		stats, err = runner.LeafGenerationGC(ctx, db.leafGenerationGCOptions())
	}
	db.vlogGenerationLeafGCExecNanos.Add(uint64(time.Since(start)))
	db.vlogGenerationLeafGCRuns.Add(1)
	if stats.GenerationsDeleted > 0 {
		db.vlogGenerationLeafGCDeletedGenerations.Add(uint64(stats.GenerationsDeleted))
	}
	if stats.FilesDeleted > 0 {
		db.vlogGenerationLeafGCDeletedFiles.Add(uint64(stats.FilesDeleted))
	}
	if stats.BytesDeleted > 0 {
		db.vlogGenerationLeafGCDeletedBytes.Add(uint64(stats.BytesDeleted))
	}
	if stats.ManifestRevisionsDeleted > 0 {
		db.vlogGenerationLeafGCDeletedManifestRevisions.Add(uint64(stats.ManifestRevisionsDeleted))
	}
	if stats.ManifestRevisionBytesDeleted > 0 {
		db.vlogGenerationLeafGCDeletedManifestBytes.Add(uint64(stats.ManifestRevisionBytesDeleted))
	}
	if err != nil && !(errors.Is(err, backenddb.ErrLeafGenerationScanIncomplete) && stats.PartialProgress && !errors.Is(err, context.Canceled)) {
		db.vlogGenerationLeafGCErrors.Add(1)
	}
	return stats, false, err
}

func (db *DB) tryPruneDeletedLeafGenerationsForPeriodic() error {
	pruner, ok := db.backend.(backendLeafGenerationDeletedTryPruner)
	if !ok {
		return nil
	}
	_, _, err := pruner.TryPruneDeletedLeafGenerations()
	if errors.Is(err, backenddb.ErrMaintenanceBusy) {
		return nil
	}
	return err
}

// BeginNonCOWBackendMaintenance marks a direct non-COW backend maintenance
// operation (such as CompactStorage or VacuumIndexOnline) as active so
// automatic periodic non-COW leaf GC/pack skips cleanly instead of waiting on
// backend.maintenanceMu until its scan deadline expires.
func (db *DB) BeginNonCOWBackendMaintenance() func() {
	if db == nil {
		return func() {}
	}
	st := db.ensureNonCOWLeafMaintenanceState()
	st.backendMaintenanceActive.Add(1)
	var once sync.Once
	return func() {
		once.Do(func() {
			st.backendMaintenanceActive.Add(-1)
		})
	}
}

func (db *DB) nonCOWBackendMaintenanceBusy(st *nonCOWLeafMaintenanceState) bool {
	if st != nil && st.backendMaintenanceActive.Load() > 0 {
		return true
	}
	if db == nil {
		return false
	}
	if reader, ok := db.backend.(backendMaintenanceActiveReader); ok {
		return reader.MaintenanceActive()
	}
	return false
}

// NonCOWBackendMaintenanceActive reports whether a non-COW backend maintenance
// call (or backend.maintenanceMu lock) is currently active.
func (db *DB) NonCOWBackendMaintenanceActive() bool {
	if db == nil {
		return false
	}
	return db.nonCOWBackendMaintenanceBusy(db.ensureNonCOWLeafMaintenanceState())
}

func nonCOWLeafBackoffDuration(streak uint64) time.Duration {
	if streak <= 1 {
		return nonCOWLeafBackoffBase
	}
	shift := streak - 1
	if shift > 4 {
		shift = 4
	}
	d := nonCOWLeafBackoffBase << shift
	if d > nonCOWLeafBackoffMax {
		return nonCOWLeafBackoffMax
	}
	return d
}

func advanceAtomicInt64Max(target *atomic.Int64, val int64) {
	if target == nil {
		return
	}
	for {
		cur := target.Load()
		if val <= cur {
			return
		}
		if target.CompareAndSwap(cur, val) {
			return
		}
	}
}

func (st *nonCOWLeafMaintenanceState) packBackoffActive(now time.Time) bool {
	if st == nil {
		return false
	}
	until := st.packBackoffUntilNS.Load()
	return until != 0 && now.UnixNano() < until
}

func (st *nonCOWLeafMaintenanceState) gcBackoffActive(now time.Time) bool {
	if st == nil {
		return false
	}
	until := st.gcBackoffUntilNS.Load()
	return until != 0 && now.UnixNano() < until
}

func (st *nonCOWLeafMaintenanceState) gcCooldownActive(now time.Time) bool {
	if st == nil {
		return false
	}
	if st.gcBackoffActive(now) {
		return true
	}
	softUntil := st.gcSoftCooldownUntilNS.Load()
	return softUntil != 0 && now.UnixNano() < softUntil
}

func isNonCOWLeafTimeoutError(err error) bool {
	return errors.Is(err, context.DeadlineExceeded) || errors.Is(err, backenddb.ErrLeafGenerationMaintenanceLimit)
}

var nonCOWLeafMaintenanceStates sync.Map // map[weak.Pointer[DB]]*nonCOWLeafMaintenanceState

// nonCOWLeafMaintenanceGate bounds concurrent process-wide non-COW leaf
// maintenance passes (pack and GC) across all DBs in a multi-repo daemon so
// dozens of repositories sharing one NVMe cannot stampede it with simultaneous
// fsync storms.
var nonCOWLeafMaintenanceGate = make(chan struct{}, 1)

func tryAcquireNonCOWLeafMaintenanceGate() bool {
	select {
	case nonCOWLeafMaintenanceGate <- struct{}{}:
		return true
	default:
		return false
	}
}

func releaseNonCOWLeafMaintenanceGate() {
	<-nonCOWLeafMaintenanceGate
}

func (db *DB) ensureNonCOWLeafMaintenanceState() *nonCOWLeafMaintenanceState {
	if db == nil {
		return nil
	}
	key := weak.Make(db)
	if v, ok := nonCOWLeafMaintenanceStates.Load(key); ok {
		return v.(*nonCOWLeafMaintenanceState)
	}
	st := &nonCOWLeafMaintenanceState{}
	v, existed := nonCOWLeafMaintenanceStates.LoadOrStore(key, st)
	if !existed {
		runtime.AddCleanup(db, func(k weak.Pointer[DB]) {
			nonCOWLeafMaintenanceStates.Delete(k)
		}, key)
	}
	return v.(*nonCOWLeafMaintenanceState)
}

func (db *DB) nonCOWLeafMaintenanceEnabled() bool {
	if db == nil || db.cow != nil || db.externalStorageMaintenanceOwner || db.disablePrivateCOWLeafPack || !db.indexOuterLeavesInValueLog ||
		db.valueLogGenerationPolicy != uint8(backenddb.ValueLogGenerationHotWarmCold) ||
		envBool(envDisableVlogGenerationLoop) {
		return false
	}
	if _, ok := db.backend.(backendLeafGenerationGCRunner); ok {
		return true
	}
	_, ok := db.backend.(backendLeafGenerationPackRunner)
	return ok
}

func (db *DB) nonCOWLeafGCEnabled() bool {
	if !db.nonCOWLeafMaintenanceEnabled() || envBool(envDisableVlogGenerationGC) {
		return false
	}
	_, ok := db.backend.(backendLeafGenerationGCRunner)
	return ok
}

func (db *DB) nonCOWLeafPackEnabled() bool {
	if !db.nonCOWLeafMaintenanceEnabled() {
		return false
	}
	if _, set := os.LookupEnv(envEnableLeafGenerationPackMaintenance); set && !envBool(envEnableLeafGenerationPackMaintenance) {
		return false
	}
	_, ok := db.backend.(backendLeafGenerationPackRunner)
	return ok
}

func (db *DB) nonCOWLeafSealedDebt() (generations int, bytes int64, ok bool) {
	if db == nil {
		return 0, 0, false
	}
	reader, ok := db.backend.(backendLeafGenerationSealedDebtReader)
	if !ok {
		return 0, 0, false
	}
	gens, b := reader.LeafGenerationSealedDebt()
	return gens, b, true
}

func (db *DB) nonCOWLeafSealedCount() (generations int, ok bool) {
	if db == nil {
		return 0, false
	}
	if reader, ok := db.backend.(backendLeafGenerationSealedCountReader); ok {
		return reader.LeafGenerationSealedCount(), true
	}
	gens, _, ok := db.nonCOWLeafSealedDebt()
	return gens, ok
}

func (db *DB) nonCOWLeafEmergencyDebtForSealedGenerations(st *nonCOWLeafMaintenanceState, gens int, ok bool) bool {
	if db == nil {
		return false
	}
	if st != nil && st.actionableReclaimBytes.Load() >= nonCOWLeafPackEmergencyDebtBytes {
		return true
	}
	return ok && gens >= nonCOWLeafPackEmergencyDebtGenerations
}

func (db *DB) nonCOWLeafGCTimeoutDuration(st *nonCOWLeafMaintenanceState, sealedGens int, debtOK bool) time.Duration {
	if db.nonCOWLeafEmergencyDebtForSealedGenerations(st, sealedGens, debtOK) {
		return nonCOWLeafGCEmergencyTimeout
	}
	return nonCOWLeafGCTimeout
}

func (db *DB) nonCOWLeafEmergencyDebtActive(now time.Time, st *nonCOWLeafMaintenanceState, rateLimitNegative bool) bool {
	if db == nil {
		return false
	}
	if st != nil && st.actionableReclaimBytes.Load() >= nonCOWLeafPackEmergencyDebtBytes {
		st.lastEmergencyNegProbeNS.Store(0)
		return true
	}
	if rateLimitNegative && st != nil {
		if last := st.lastEmergencyNegProbeNS.Load(); last != 0 && now.Sub(time.Unix(0, last)) < nonCOWLeafPackDebtInterval {
			return false
		}
	}
	gens, ok := db.nonCOWLeafSealedCount()
	if !ok {
		return false
	}
	if gens >= nonCOWLeafPackEmergencyDebtGenerations {
		if st != nil {
			st.lastEmergencyNegProbeNS.Store(0)
		}
		return true
	}
	if rateLimitNegative && st != nil {
		st.lastEmergencyNegProbeNS.Store(now.UnixNano())
	}
	return false
}

func (db *DB) nonCOWLeafPackKnownMinCooldown(st *nonCOWLeafMaintenanceState, indexVacuumPriority bool) time.Duration {
	if st == nil {
		return nonCOWLeafPackDebtInterval
	}
	if st.lastPackErrored.Load() {
		return nonCOWLeafPackInterval
	}
	if db.vlogGenerationLeafPackGCLastDeletedGenerations.Load() == 0 {
		if st.lastPackFastRetry.Load() {
			return nonCOWLeafPackDebtInterval
		}
		if indexVacuumPriority && st.lastPackNoCandidates.Load() {
			return nonCOWLeafPackInterval
		}
		if st.lastPackNoCandidates.Load() {
			return nonCOWLeafPackInterval
		}
	}
	return nonCOWLeafPackDebtInterval
}

func (db *DB) nonCOWLeafPackPolicy(now time.Time, st *nonCOWLeafMaintenanceState, gens int, bytes int64, debtOK bool, indexVacuumPriority bool) (interval time.Duration, maxGens int, maxCopyBytes int64, inDebt bool) {
	inDebt = debtOK && (gens >= nonCOWLeafPackDebtGenerations || bytes >= nonCOWLeafPackDebtBytes)
	maxGens = nonCOWLeafPackGenerations
	maxCopyBytes = nonCOWLeafPackCopyBytes
	interval = nonCOWLeafPackInterval
	if inDebt {
		interval = nonCOWLeafPackDebtInterval
		maxGens = nonCOWLeafPackDebtGenerationsBatch
		maxCopyBytes = nonCOWLeafPackDebtCopyBytes
	}
	if st != nil {
		if shift := int(st.timeoutShift.Load()); shift > 0 && inDebt {
			maxGens >>= shift
			if maxGens < nonCOWLeafPackMinGenerations {
				maxGens = nonCOWLeafPackMinGenerations
			}
			maxCopyBytes >>= shift
			if maxCopyBytes < nonCOWLeafPackMinCopyBytes {
				maxCopyBytes = nonCOWLeafPackMinCopyBytes
			}
		}
		if st.lastPackErrored.Load() {
			interval = nonCOWLeafPackInterval
		} else if db.vlogGenerationLeafPackGCLastDeletedGenerations.Load() == 0 && st.lastPackNoCandidates.Load() {
			interval = nonCOWLeafPackInterval
		} else if indexVacuumPriority && !inDebt {
			interval = nonCOWLeafPackInterval
		}
	}
	_ = now
	return interval, maxGens, maxCopyBytes, inDebt
}

func (db *DB) shouldRunPeriodicNonCOWLeafPack(now time.Time, st *nonCOWLeafMaintenanceState) (bool, string) {
	if st != nil && st.packBackoffActive(now) {
		return false, "timeout_backoff"
	}
	var admission leafGenerationPackMaintenanceAdmission
	indexVacuumPriority := db != nil && db.indexVacuumPriorityActive()
	if indexVacuumPriority {
		admission = leafGenerationPackMaintenanceAdmission{reason: "index_vacuum_priority"}
	} else {
		admission = db.foregroundLeafPackAdmission(now)
		if admission.allowed && db != nil {
			if grace := nonCOWLeafPackWriteBurstGrace; grace > 0 && !db.foregroundWriteQuietFor(now, grace) {
				admission = leafGenerationPackMaintenanceAdmission{reason: "write_burst"}
			} else if db.checkpointing.Load() {
				admission = leafGenerationPackMaintenanceAdmission{reason: "queue_pressure"}
			}
		}
	}
	if admission.allowed {
		return true, ""
	}
	if st != nil {
		if last := st.lastPackAttemptNS.Load(); last != 0 {
			minWait := db.nonCOWLeafPackKnownMinCooldown(st, indexVacuumPriority)
			if now.Sub(time.Unix(0, last)) < minWait {
				return false, admission.reason
			}
		}
		if db.nonCOWLeafEmergencyDebtActive(now, st, indexVacuumPriority) {
			return true, ""
		}
	}
	return false, admission.reason
}

func (db *DB) reportNonCOWLeafGCTimeout(st *nonCOWLeafMaintenanceState, phase string, timeout time.Duration, streak uint64, backoff time.Duration, sealedGens int, sealedBytes int64, err error) {
	if db == nil || db.notifyError == nil || err == nil || st == nil {
		return
	}
	nowNS := time.Now().UnixNano()
	for {
		prev := st.lastGCTimeoutLogNS.Load()
		if prev != 0 && nowNS-prev < int64(nonCOWLeafGCTimeoutLogMinInterval) {
			return
		}
		if st.lastGCTimeoutLogNS.CompareAndSwap(prev, nowNS) {
			break
		}
	}
	notify := db.notifyError
	wrapped := fmt.Errorf("cachingdb: non-COW leaf %s timed out/limited after %s (streak=%d backoff=%s sealed_gens=%d sealed_bytes=%d): %w", phase, timeout, streak, backoff, sealedGens, sealedBytes, err)
	go notify(wrapped)
}

func (db *DB) recordNonCOWLeafGCOutcome(st *nonCOWLeafMaintenanceState, phase string, timeout time.Duration, sealedGens int, sealedBytes int64, end time.Time, err error) error {
	return db.recordNonCOWLeafGCOutcomeWithProgress(st, phase, timeout, sealedGens, sealedBytes, end, false, err)
}

func (db *DB) recordNonCOWLeafGCOutcomeWithProgress(st *nonCOWLeafMaintenanceState, phase string, timeout time.Duration, sealedGens int, sealedBytes int64, end time.Time, partialProgress bool, err error) error {
	if st == nil {
		return err
	}
	st.lastGCAttemptNS.Store(end.UnixNano())
	if err == nil {
		st.gcTimeoutStreak.Store(0)
		st.gcBackoffUntilNS.Store(0)
		st.gcSoftCooldownUntilNS.Store(0)
		st.gcResumePending.Store(false)
		return nil
	}
	if errors.Is(err, backenddb.ErrLeafGenerationScanIncomplete) && partialProgress && !errors.Is(err, context.Canceled) {
		// Bounded slice made forward cursor progress into the pin-free resume
		// session: clear error backoff and schedule a prompt follow-up slice
		// without escalating timeout streaks or spamming notifyError.
		st.gcTimeoutStreak.Store(0)
		st.gcBackoffUntilNS.Store(0)
		st.gcSoftCooldownUntilNS.Store(0)
		st.gcResumePending.Store(true)
		return nil
	}
	st.gcResumePending.Store(false)
	if backenddb.IsCompactStorageOnlyStaleRootError(err) {
		// Concurrent root advances during capture/revalidation are benign; apply
		// a soft completion-based cooldown to both standalone and follow-up GC
		// without escalating timeout streak or spamming notifyError.
		advanceAtomicInt64Max(&st.gcSoftCooldownUntilNS, end.Add(nonCOWLeafGCMinInterval).UnixNano())
		return nil
	}
	streak := st.gcTimeoutStreak.Add(1)
	backoff := nonCOWLeafBackoffDuration(streak)
	advanceAtomicInt64Max(&st.gcBackoffUntilNS, end.Add(backoff).UnixNano())
	if isNonCOWLeafTimeoutError(err) {
		db.reportNonCOWLeafGCTimeout(st, phase, timeout, streak, backoff, sealedGens, sealedBytes, err)
		return nil
	}
	return err
}

func (db *DB) releaseVlogGenerationMaintenanceActive() {
	if db == nil {
		return
	}
	db.vlogGenerationMaintenanceActive.Store(false)
	if db.checkpointCond != nil {
		db.checkpointMu.Lock()
		db.checkpointCond.Broadcast()
		db.checkpointMu.Unlock()
	}
}

// maybeRunPeriodicNonCOWLeafMaintenance runs bounded automatic periodic
// LeafGenerationGC and (when enabled) LeafGenerationPackRunOnce on non-COW
// caching.DB stores (such as OpenBackendWithCachedLeafLog / backendOnly=true).
// It mirrors #960's vacuum-priority yield and emergency-debt escape hatch
// without touching engine/db or requiring app-level opt-ins.
func (db *DB) maybeRunPeriodicNonCOWLeafMaintenance(now time.Time, runGC bool) bool {
	if !db.nonCOWLeafMaintenanceEnabled() || db.closing.Load() || db.maintenanceActive.Load() ||
		db.suppressBackgroundVlogGenerationForMaintenancePhase() || db.coalesceDeferredVectorBuildVlogMaintenance() {
		return false
	}
	if paused, _ := vlogGenerationMaintenancePausedByFile(); paused {
		db.vlogGenerationMaintenanceSkipPauseFile.Add(1)
		return false
	}
	st := db.ensureNonCOWLeafMaintenanceState()
	if db.nonCOWBackendMaintenanceBusy(st) {
		return false
	}
	if runGC || !db.nonCOWLeafPackEnabled() {
		return db.maybeRunPeriodicNonCOWLeafGC(now, st)
	}
	if st != nil && st.packBackoffActive(now) {
		db.observeVlogGenerationLeafPackAdmissionSkip("timeout_backoff")
		return db.maybeRunPeriodicNonCOWLeafGC(now, st)
	}
	ok, reason := db.shouldRunPeriodicNonCOWLeafPack(now, st)
	if !ok {
		db.observeVlogGenerationLeafPackAdmissionSkip(reason)
		// Do not starve dead whole-generation reclamation when packing yields
		// or is blocked on admission (for example under index_vacuum_priority).
		return db.maybeRunPeriodicNonCOWLeafGC(now, st)
	}
	if !db.vlogGenerationMaintenanceActive.CompareAndSwap(false, true) {
		return false
	}
	defer db.releaseVlogGenerationMaintenanceActive()
	if db.closing.Load() || db.maintenanceActive.Load() || db.nonCOWBackendMaintenanceBusy(st) ||
		db.suppressBackgroundVlogGenerationForMaintenancePhase() || db.coalesceDeferredVectorBuildVlogMaintenance() {
		return false
	}
	if !tryAcquireNonCOWLeafMaintenanceGate() {
		db.observeVlogGenerationLeafPackAdmissionSkip("process_concurrency_gate")
		return false
	}
	defer releaseNonCOWLeafMaintenanceGate()
	attempted, err := db.runNonCOWLeafPackSliceLocked(now, st)
	if err != nil && db.notifyError != nil && !backenddb.IsCompactStorageOnlyStaleRootError(err) {
		notify := db.notifyError
		wrapped := fmt.Errorf("cachingdb: non-COW leaf maintenance: %w", err)
		go notify(wrapped)
	}
	return attempted
}

func (db *DB) maybeRunPeriodicNonCOWLeafGC(now time.Time, st *nonCOWLeafMaintenanceState) bool {
	if !db.nonCOWLeafGCEnabled() || st == nil || db.nonCOWBackendMaintenanceBusy(st) {
		return false
	}
	if st.gcCooldownActive(now) {
		return false
	}
	if !st.gcResumePending.Load() {
		if last := st.lastGCAttemptNS.Load(); last != 0 && now.Sub(time.Unix(0, last)) < nonCOWLeafGCMinInterval {
			return false
		}
	}
	if !db.shouldRunAutomaticPeriodicLeafGC() {
		return false
	}
	quiet := db.foregroundActivityQuietFor(now, vlogGenerationMaintenanceQuietWindow, vlogForegroundReadQuietWindow)
	if !quiet {
		hasRev := false
		if reader, ok := db.backend.(backendLeafGenerationGCCandidateReader); ok {
			_, hasRev, _, _, _, _ = reader.LeafGenerationHasGCCandidates()
		}
		if !hasRev && !db.nonCOWLeafEmergencyDebtActive(now, st, db.indexVacuumPriorityActive()) {
			return false
		}
	}
	if !db.vlogGenerationMaintenanceActive.CompareAndSwap(false, true) {
		return false
	}
	defer db.releaseVlogGenerationMaintenanceActive()
	if db.closing.Load() || db.maintenanceActive.Load() || db.nonCOWBackendMaintenanceBusy(st) ||
		db.suppressBackgroundVlogGenerationForMaintenancePhase() || db.coalesceDeferredVectorBuildVlogMaintenance() {
		return false
	}
	if !tryAcquireNonCOWLeafMaintenanceGate() {
		return false
	}
	defer releaseNonCOWLeafMaintenanceGate()
	db.vlogGenerationSchedulerState.Store(vlogGenerationSchedulerRunning)
	db.vlogGenerationLastReason.Store(vlogGenerationReasonPeriodicGC)
	defer db.vlogGenerationSchedulerState.Store(vlogGenerationSchedulerIdle)

	sealedGens, sealedBytes, debtOK := db.nonCOWLeafSealedDebt()
	timeout := db.nonCOWLeafGCTimeoutDuration(st, sealedGens, debtOK)
	var (
		gcCallbackDone bool
		gcCallbackErr  error
		gcCallbackHit  bool
		gcSkippedBusy  bool
	)
	err := db.runWithBackendMaintenanceOptions(backendMaintenanceOptions{
		skipCheckpoint:        true,
		skipRetainedPruneWait: true,
		skipIfBusy:            func() bool { return db.nonCOWBackendMaintenanceBusy(st) },
	}, func() error {
		defer func() { gcCallbackDone = true }()
		if db.nonCOWBackendMaintenanceBusy(st) {
			gcSkippedBusy = true
			return errBackendMaintenanceSkippedBusy
		}
		ctx, cancel := db.leafGenerationPackMaintenanceContext(timeout)
		defer cancel()
		preStateVersion, prePinnedCount := db.leafGenerationGCPrePassState()
		leafStats, busy, gcErr := db.runPeriodicNonCOWLeafGC(ctx)
		if busy {
			gcSkippedBusy = true
			return errBackendMaintenanceSkippedBusy
		}
		st.gcResumePending.Store(false)
		st.lastGCAttemptNS.Store(now.UnixNano())
		leafProgress := leafStats.GenerationsDeleted > 0 || leafStats.ManifestRevisionsDeleted > 0 || leafStats.FilesDeleted > 0
		db.recordAutomaticPeriodicLeafGCOutcome(preStateVersion, prePinnedCount, leafProgress, gcErr)
		if gcErr != nil {
			gcCallbackHit = true
			gcCallbackErr = db.recordNonCOWLeafGCOutcomeWithProgress(st, "GC", timeout, sealedGens, sealedBytes, time.Now(), leafStats.PartialProgress, gcErr)
			return gcCallbackErr
		}
		if ctx.Err() == nil && !db.nonCOWBackendMaintenanceBusy(st) {
			if pruneErr := db.tryPruneDeletedLeafGenerationsForPeriodic(); pruneErr != nil {
				gcCallbackHit = true
				gcCallbackErr = db.recordNonCOWLeafGCOutcome(st, "GC prune", timeout, sealedGens, sealedBytes, time.Now(), pruneErr)
				return gcCallbackErr
			}
		}
		return nil
	})
	if errors.Is(err, errBackendMaintenanceSkippedBusy) || (gcSkippedBusy && err == nil) {
		return false
	}
	if !gcCallbackDone {
		// Pre-callback RefreshValueLogSet failure.
		err = db.recordNonCOWLeafGCOutcome(st, "GC refresh", timeout, sealedGens, sealedBytes, time.Now(), err)
	} else if !gcCallbackHit {
		// Finalize GC streak/backoff after post-callback reconciliation completes.
		phase := "GC"
		if err != nil {
			phase = "GC reconcile"
		}
		err = db.recordNonCOWLeafGCOutcome(st, phase, timeout, sealedGens, sealedBytes, time.Now(), err)
	}
	if err != nil && db.notifyError != nil && !backenddb.IsCompactStorageOnlyStaleRootError(err) {
		notify := db.notifyError
		wrapped := fmt.Errorf("cachingdb: non-COW leaf GC: %w", err)
		go notify(wrapped)
	}
	return true
}

func (db *DB) runNonCOWLeafPackSliceLocked(now time.Time, st *nonCOWLeafMaintenanceState) (attempted bool, retErr error) {
	if db.closing.Load() || db.maintenanceActive.Load() || db.nonCOWBackendMaintenanceBusy(st) {
		return false, nil
	}
	if st != nil && st.packBackoffActive(now) {
		db.vlogGenerationLeafPackSkipMinInterval.Add(1)
		return false, nil
	}
	indexVacuumPriority := db.indexVacuumPriorityActive()
	if last := st.lastPackAttemptNS.Load(); last != 0 && now.Sub(time.Unix(0, last)) < nonCOWLeafPackDebtInterval {
		db.vlogGenerationLeafPackSkipMinInterval.Add(1)
		return false, nil
	}
	sealedGens, sealedBytes, debtOK := db.nonCOWLeafSealedDebt()
	if indexVacuumPriority && !db.nonCOWLeafEmergencyDebtActive(now, st, true) {
		db.observeVlogGenerationLeafPackAdmissionSkip("index_vacuum_priority")
		return false, nil
	}
	interval, maxGens, maxCopyBytes, inDebt := db.nonCOWLeafPackPolicy(now, st, sealedGens, sealedBytes, debtOK, indexVacuumPriority)
	if last := st.lastPackAttemptNS.Load(); last != 0 && now.Sub(time.Unix(0, last)) < interval {
		db.vlogGenerationLeafPackSkipMinInterval.Add(1)
		return false, nil
	}
	runner, ok := db.backend.(backendLeafGenerationPackRunner)
	if !ok {
		return false, nil
	}
	st.lastEmergencyNegProbeNS.Store(0)
	db.vlogGenerationSchedulerState.Store(vlogGenerationSchedulerRunning)
	db.vlogGenerationLastReason.Store(vlogGenerationReasonLeafPack)
	started := time.Now()
	var (
		packStats         backenddb.LeafGenerationPackRunOnceStats
		packErr           error
		packTimedOut      bool
		packSoftCooldown  bool
		packSucceeded     bool
		packSkippedBusy   bool
		packBackoff       time.Duration
		packSliceErr      error
		packCallbackDone  bool
		followUpGCRan     bool
		followUpGCFailed  bool
		followUpGCTimeout time.Duration
	)
	defer func() {
		db.vlogGenerationSchedulerState.Store(vlogGenerationSchedulerIdle)
		if packSkippedBusy && packSliceErr == nil {
			return
		}
		end := time.Now()
		db.vlogGenerationLeafPackLastWallNanos.Store(uint64(end.Sub(started)))
		st.lastPackAttemptNS.Store(end.UnixNano())
		if packTimedOut {
			advanceAtomicInt64Max(&st.packBackoffUntilNS, end.Add(packBackoff).UnixNano())
		} else if packSoftCooldown {
			advanceAtomicInt64Max(&st.packBackoffUntilNS, end.Add(nonCOWLeafPackInterval).UnixNano())
		}
		if packSliceErr != nil {
			st.lastPackErrored.Store(true)
			db.vlogGenerationLeafPackErrors.Add(1)
			db.storeVlogGenerationLeafPackLastSkipReason(packSliceErr.Error())
		} else {
			st.lastPackErrored.Store(false)
		}
	}()

	minReclaimPPM := leafGenerationPackMaintenanceMinReclaimPerByteCopiedPPM()
	fnErr, reconcileErr := db.runWithBackendMaintenanceOptionsSplit(backendMaintenanceOptions{
		skipCheckpoint:        true,
		skipRetainedPruneWait: true,
		skipIfBusy:            func() bool { return db.nonCOWBackendMaintenanceBusy(st) },
	}, func() error {
		defer func() { packCallbackDone = true }()
		if db.nonCOWBackendMaintenanceBusy(st) {
			packSkippedBusy = true
			return errBackendMaintenanceSkippedBusy
		}
		ctx, cancel := db.leafGenerationPackMaintenanceContext(nonCOWLeafPackTimeout)
		protectedRootIDs, protectedSystemRootIDs := db.publishedLeafGenerationProtectionIDs()
		packOpts := backenddb.LeafGenerationPackFromPlanOptions{
			Sync:                       true,
			MinReclaimPerByteCopiedPPM: minReclaimPPM,
			MaxGenerations:             maxGens,
			MaxBytesToCopy:             maxCopyBytes,
			ReserveRIDs:                db.ReserveValueLogRIDs,
			ProtectedRootIDs:           protectedRootIDs,
			ProtectedSystemRootIDs:     protectedSystemRootIDs,
		}
		if tryRunner, ok := db.backend.(backendLeafGenerationPackTryRunner); ok {
			packStats, packErr = tryRunner.TryLeafGenerationPackRunOnce(ctx, packOpts)
		} else {
			packStats, packErr = runner.LeafGenerationPackRunOnce(ctx, packOpts)
		}
		cancel()
		if errors.Is(packErr, backenddb.ErrMaintenanceBusy) {
			packSkippedBusy = true
			packErr = nil
			return errBackendMaintenanceSkippedBusy
		}
		db.vlogGenerationLeafPackAttempts.Add(1)
		db.vlogGenerationLeafPackAdmitted.Add(1)
		db.vlogGenerationLeafPackGCLastEligibleGenerations.Store(0)
		db.vlogGenerationLeafPackGCLastDeletedGenerations.Store(0)
		db.vlogGenerationLeafPackGCLastDeletedFiles.Store(0)
		db.vlogGenerationLeafPackGCLastDeletedBytes.Store(0)
		db.vlogGenerationLeafPackLastReclaimedBytes.Store(0)

		db.vlogGenerationLeafPackLastPlanReclaimBytes.Store(packStats.Plan.ExpectedReclaimBytes)
		if errors.Is(packErr, rootpublication.ErrNamespacePersistenceUnsupported) {
			// Still run whole-generation LeafGenerationGC below to reclaim dead gens.
			st.actionableReclaimBytes.Store(0)
			db.vlogGenerationLeafPackSkips.Add(1)
			db.storeVlogGenerationLeafPackLastSkipReason(packErr.Error())
			st.lastPackNoCandidates.Store(true)
			st.lastPackFastRetry.Store(false)
			packErr = nil
		} else if backenddb.IsCompactStorageOnlyStaleRootError(packErr) {
			// Benign concurrent root advance; back off gently without calling
			// notifyError or chaining GC onto the same churning window.
			packSoftCooldown = true
			db.vlogGenerationLeafPackSkips.Add(1)
			db.storeVlogGenerationLeafPackLastSkipReason(packErr.Error())
			st.lastPackNoCandidates.Store(false)
			st.lastPackFastRetry.Store(false)
			return nil
		} else if errors.Is(packErr, backenddb.ErrLeafGenerationScanIncomplete) && packStats.PartialProgress && !errors.Is(packErr, context.Canceled) {
			// Bounded plan scan made forward progress into the pin-free resume
			// session: schedule a prompt follow-up without escalating pack
			// timeout backoff or chaining GC onto an incomplete plan slice.
			db.vlogGenerationLeafPackSkips.Add(1)
			db.storeVlogGenerationLeafPackLastSkipReason(packErr.Error())
			st.lastPackNoCandidates.Store(false)
			st.lastPackFastRetry.Store(true)
			return nil
		} else if isNonCOWLeafTimeoutError(packErr) || errors.Is(packErr, backenddb.ErrLeafGenerationScanIncomplete) {
			packTimedOut = true
			streak := st.packTimeoutStreak.Add(1)
			packBackoff = nonCOWLeafBackoffDuration(streak)
			if inDebt {
				prev := int(st.timeoutShift.Load())
				if prev < nonCOWLeafPackMaxTimeoutShift {
					st.timeoutShift.Store(int32(prev + 1))
				}
				st.timeoutShiftUpdatedNS.Store(time.Now().UnixNano())
			}
			db.vlogGenerationLeafPackSkips.Add(1)
			db.storeVlogGenerationLeafPackLastSkipReason(packErr.Error())
			st.lastPackNoCandidates.Store(false)
			st.lastPackFastRetry.Store(false)
			packErr = nil
		} else if packErr != nil {
			packTimedOut = true
			streak := st.packTimeoutStreak.Add(1)
			packBackoff = nonCOWLeafBackoffDuration(streak)
			packSliceErr = packErr
			st.lastPackNoCandidates.Store(false)
			st.lastPackFastRetry.Store(false)
			return packErr
		} else if packStats.Ran && packStats.Pack.ByteGuardRejected {
			// Fast-auto non-inflation byte guard aborted publication before modifying
			// live state: clear actionable pack reclaim debt, arm soft cooldown so
			// periodic non-COW maintenance does not repeatedly copy and abort the
			// same non-shrinking generation, and fall through to whole-generation GC.
			st.actionableReclaimBytes.Store(0)
			packSoftCooldown = true
			st.lastPackNoCandidates.Store(false)
			st.lastPackFastRetry.Store(false)
			db.vlogGenerationLeafPackSkips.Add(1)
			db.storeVlogGenerationLeafPackLastSkipReason("byte_guard_rejected")
		} else if packStats.Ran {
			remainingReclaim := packStats.Plan.ExpectedReclaimBytes - packStats.Selection.ExpectedReclaimBytes
			if remainingReclaim < 0 {
				remainingReclaim = 0
			}
			st.actionableReclaimBytes.Store(remainingReclaim)
			packSucceeded = true
			st.lastPackNoCandidates.Store(false)
			st.lastPackFastRetry.Store(false)
			db.vlogGenerationLeafPackRuns.Add(1)
			if packStats.Pack.BytesCopied > 0 {
				db.vlogGenerationLeafPackBytesCopied.Add(uint64(packStats.Pack.BytesCopied))
			}
			db.vlogGenerationLeafPackLastUnixNano.Store(time.Now().UnixNano())
			db.storeVlogGenerationLeafPackLastSkipReason("")
		} else {
			// Admission/selection rejected this plan; do not keep raw rejected
			// ExpectedReclaimBytes active as emergency debt or 60s GC budget.
			st.actionableReclaimBytes.Store(0)
			db.vlogGenerationLeafPackSkips.Add(1)
			db.storeVlogGenerationLeafPackLastSkipReason(packStats.SkipReason)
			st.lastPackNoCandidates.Store(packStats.SkipReason == "plan_admission:no_candidates" || packStats.SkipReason == "plan_admission:too_few_generations")
			fastRetry := false
			if !st.lastPackNoCandidates.Load() && inDebt && strings.HasPrefix(packStats.SkipReason, "selection:") {
				if shift := st.timeoutShift.Load(); shift > 0 {
					nowNS := time.Now().UnixNano()
					lastUpdated := st.timeoutShiftUpdatedNS.Load()
					if lastUpdated == 0 || nowNS-lastUpdated >= int64(nonCOWLeafBackoffMax) {
						st.timeoutShift.Store(shift - 1)
						st.timeoutShiftUpdatedNS.Store(nowNS)
						fastRetry = true
					}
				}
			}
			st.lastPackFastRetry.Store(fastRetry)
		}

		// Follow up with bounded LeafGenerationGC so newly-dead and previously-dead
		// sealed generations and obsolete manifests are reclaimed, while respecting
		// GC backoff/stale cooldown and skipping redundant GC immediately after a timed-out pack.
		gcNow := time.Now()
		if st.gcCooldownActive(gcNow) {
			return nil
		}
		if packTimedOut {
			if lastGC := st.lastGCAttemptNS.Load(); lastGC != 0 && gcNow.Sub(time.Unix(0, lastGC)) < nonCOWLeafGCMinInterval {
				return nil
			}
		}
		if _, ok := db.backend.(backendLeafGenerationGCRunner); ok && !envBool(envDisableVlogGenerationGC) && !db.closing.Load() && !db.nonCOWBackendMaintenanceBusy(st) {
			gcTimeout := db.nonCOWLeafGCTimeoutDuration(st, sealedGens, debtOK)
			followUpGCTimeout = gcTimeout
			gcCtx, gcCancel := db.leafGenerationPackMaintenanceContext(gcTimeout)
			defer gcCancel()
			preStateVersion, prePinnedCount := db.leafGenerationGCPrePassState()
			gcStats, gcBusy, gcErr := db.runPeriodicNonCOWLeafGC(gcCtx)
			if gcBusy {
				return nil
			}
			followUpGCRan = true
			st.lastGCAttemptNS.Store(gcNow.UnixNano())
			db.vlogGenerationLeafPackGCRuns.Add(1)
			if gcStats.GenerationsEligible > 0 {
				db.vlogGenerationLeafPackGCEligibleGenerations.Add(uint64(gcStats.GenerationsEligible))
			}
			if gcStats.GenerationsDeleted > 0 {
				db.vlogGenerationLeafPackGCDeletedGenerations.Add(uint64(gcStats.GenerationsDeleted))
			}
			if gcStats.FilesDeleted > 0 {
				db.vlogGenerationLeafPackGCDeletedFiles.Add(uint64(gcStats.FilesDeleted))
			}
			if gcStats.BytesDeleted > 0 {
				db.vlogGenerationLeafPackGCDeletedBytes.Add(uint64(gcStats.BytesDeleted))
			}
			db.vlogGenerationLeafPackGCLastEligibleGenerations.Store(int64(gcStats.GenerationsEligible))
			db.vlogGenerationLeafPackGCLastDeletedGenerations.Store(int64(gcStats.GenerationsDeleted))
			db.vlogGenerationLeafPackGCLastDeletedFiles.Store(int64(gcStats.FilesDeleted))
			db.vlogGenerationLeafPackGCLastDeletedBytes.Store(gcStats.BytesDeleted)
			leafProgress := gcStats.GenerationsDeleted > 0 || gcStats.ManifestRevisionsDeleted > 0 || gcStats.FilesDeleted > 0
			db.recordAutomaticPeriodicLeafGCOutcome(preStateVersion, prePinnedCount, leafProgress, gcErr)
			if gcErr != nil {
				followUpGCFailed = true
				return db.recordNonCOWLeafGCOutcomeWithProgress(st, "GC", gcTimeout, sealedGens, sealedBytes, time.Now(), gcStats.PartialProgress, gcErr)
			}
			if gcCtx.Err() == nil && !db.nonCOWBackendMaintenanceBusy(st) {
				if pruneErr := db.tryPruneDeletedLeafGenerationsForPeriodic(); pruneErr != nil {
					followUpGCFailed = true
					return db.recordNonCOWLeafGCOutcome(st, "GC prune", gcTimeout, sealedGens, sealedBytes, time.Now(), pruneErr)
				}
			}
			return nil
		}
		return nil
	})
	if errors.Is(fnErr, errBackendMaintenanceSkippedBusy) {
		packSkippedBusy = true
		return false, nil
	}
	if !packCallbackDone {
		// Pre-callback RefreshValueLogSet failure.
		if fnErr != nil {
			if backenddb.IsCompactStorageOnlyStaleRootError(fnErr) {
				packSoftCooldown = true
			} else {
				packSliceErr = fnErr
				if !packTimedOut {
					packTimedOut = true
					streak := st.packTimeoutStreak.Add(1)
					packBackoff = nonCOWLeafBackoffDuration(streak)
				}
			}
		}
	} else if reconcileErr != nil {
		// Post-callback reconciliation failure: handle independently of any
		// follow-up GC failure so simultaneous GC+reconcile failures record
		// both subsystems accurately without double-counting either.
		if packSliceErr == nil {
			if backenddb.IsCompactStorageOnlyStaleRootError(reconcileErr) {
				packSoftCooldown = true
			} else {
				packSliceErr = reconcileErr
				if !packTimedOut {
					packTimedOut = true
					streak := st.packTimeoutStreak.Add(1)
					packBackoff = nonCOWLeafBackoffDuration(streak)
				}
			}
		}
		if followUpGCRan && !followUpGCFailed {
			reconcileErr = db.recordNonCOWLeafGCOutcome(st, "GC reconcile", followUpGCTimeout, sealedGens, sealedBytes, time.Now(), reconcileErr)
		}
	} else {
		if packSucceeded {
			st.timeoutShift.Store(0)
			st.timeoutShiftUpdatedNS.Store(0)
			st.packTimeoutStreak.Store(0)
			st.packBackoffUntilNS.Store(0)
		}
		if followUpGCRan && !followUpGCFailed {
			_ = db.recordNonCOWLeafGCOutcome(st, "GC", followUpGCTimeout, sealedGens, sealedBytes, time.Now(), nil)
		}
	}
	if packSkippedBusy && fnErr == nil && reconcileErr == nil {
		return false, nil
	}
	var err error
	if fnErr != nil {
		if reconcileErr != nil {
			err = errors.Join(fnErr, reconcileErr)
		} else {
			err = fnErr
		}
	} else {
		err = reconcileErr
	}
	return true, err
}
