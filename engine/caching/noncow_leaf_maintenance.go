package caching

import (
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"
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
	nonCOWLeafPackWriteBurstGrace          = 2 * time.Second
)

type nonCOWLeafMaintenanceState struct {
	lastPackAttemptNS       atomic.Int64
	lastPackErrored         atomic.Bool
	lastPackNoCandidates    atomic.Bool
	lastPackFastRetry       atomic.Bool
	lastEmergencyNegProbeNS atomic.Int64
	lastGCAttemptNS         atomic.Int64
	timeoutShift            atomic.Int32
}

var nonCOWLeafMaintenanceStates sync.Map // map[weak.Pointer[DB]]*nonCOWLeafMaintenanceState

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
	if db == nil || db.cow != nil || db.disablePrivateCOWLeafPack || !db.indexOuterLeavesInValueLog ||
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

func (db *DB) nonCOWLeafEmergencyDebtActive(now time.Time, st *nonCOWLeafMaintenanceState, rateLimitNegative bool) bool {
	if db == nil {
		return false
	}
	if db.vlogGenerationLeafPackLastPlanReclaimBytes.Load() >= nonCOWLeafPackEmergencyDebtBytes {
		if st != nil {
			st.lastEmergencyNegProbeNS.Store(0)
		}
		return true
	}
	if rateLimitNegative && st != nil {
		if last := st.lastEmergencyNegProbeNS.Load(); last != 0 && now.Sub(time.Unix(0, last)) < nonCOWLeafPackDebtInterval {
			return false
		}
	}
	gens, bytes, ok := db.nonCOWLeafSealedDebt()
	if !ok {
		return false
	}
	if gens >= nonCOWLeafPackEmergencyDebtGenerations || bytes >= nonCOWLeafPackEmergencyDebtBytes {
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
	if runGC || !db.nonCOWLeafPackEnabled() {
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
	defer db.vlogGenerationMaintenanceActive.Store(false)
	attempted, err := db.runNonCOWLeafPackSliceLocked(now, st)
	if err != nil && db.notifyError != nil {
		notify := db.notifyError
		wrapped := fmt.Errorf("cachingdb: non-COW leaf maintenance: %w", err)
		go notify(wrapped)
	}
	return attempted
}

func (db *DB) maybeRunPeriodicNonCOWLeafGC(now time.Time, st *nonCOWLeafMaintenanceState) bool {
	if !db.nonCOWLeafGCEnabled() || st == nil {
		return false
	}
	if last := st.lastGCAttemptNS.Load(); last != 0 && now.Sub(time.Unix(0, last)) < nonCOWLeafGCMinInterval {
		return false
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
	defer db.vlogGenerationMaintenanceActive.Store(false)
	st.lastGCAttemptNS.Store(now.UnixNano())
	db.vlogGenerationSchedulerState.Store(vlogGenerationSchedulerRunning)
	db.vlogGenerationLastReason.Store(vlogGenerationReasonPeriodicGC)
	defer db.vlogGenerationSchedulerState.Store(vlogGenerationSchedulerIdle)

	timeout := nonCOWLeafGCTimeout
	if _, sealedBytes, ok := db.nonCOWLeafSealedDebt(); ok && sealedBytes >= nonCOWLeafPackEmergencyDebtBytes {
		timeout = nonCOWLeafGCEmergencyTimeout
	}
	err := db.runWithBackendMaintenanceOptions(backendMaintenanceOptions{
		skipCheckpoint:        true,
		skipRetainedPruneWait: true,
	}, func() error {
		ctx, cancel := db.leafGenerationPackMaintenanceContext(timeout)
		defer cancel()
		preStateVersion, prePinnedCount := db.leafGenerationGCPrePassState()
		leafStats, _, gcErr := db.runVlogGenerationLeafGC(ctx)
		leafProgress := leafStats.GenerationsDeleted > 0 || leafStats.ManifestRevisionsDeleted > 0 || leafStats.FilesDeleted > 0
		db.recordAutomaticPeriodicLeafGCOutcome(preStateVersion, prePinnedCount, leafProgress, gcErr)
		if gcErr != nil {
			return gcErr
		}
		if pruner, ok := db.backend.(backendLeafGenerationDeletedPruner); ok && ctx.Err() == nil {
			if _, _, pruneErr := pruner.PruneDeletedLeafGenerations(); pruneErr != nil {
				return pruneErr
			}
		}
		return nil
	})
	if err != nil && db.notifyError != nil {
		notify := db.notifyError
		wrapped := fmt.Errorf("cachingdb: non-COW leaf GC: %w", err)
		go notify(wrapped)
	}
	return true
}

func (db *DB) runNonCOWLeafPackSliceLocked(now time.Time, st *nonCOWLeafMaintenanceState) (attempted bool, retErr error) {
	if db.closing.Load() || db.maintenanceActive.Load() {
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
	db.vlogGenerationLeafPackAttempts.Add(1)
	db.vlogGenerationLeafPackAdmitted.Add(1)
	db.vlogGenerationLeafPackGCLastEligibleGenerations.Store(0)
	db.vlogGenerationLeafPackGCLastDeletedGenerations.Store(0)
	db.vlogGenerationLeafPackGCLastDeletedFiles.Store(0)
	db.vlogGenerationLeafPackGCLastDeletedBytes.Store(0)
	db.vlogGenerationLeafPackLastReclaimedBytes.Store(0)
	db.vlogGenerationSchedulerState.Store(vlogGenerationSchedulerRunning)
	db.vlogGenerationLastReason.Store(vlogGenerationReasonLeafPack)
	started := time.Now()
	defer func() {
		db.vlogGenerationLeafPackLastWallNanos.Store(uint64(time.Since(started)))
		db.vlogGenerationSchedulerState.Store(vlogGenerationSchedulerIdle)
		st.lastPackAttemptNS.Store(time.Now().UnixNano())
		if retErr != nil {
			st.lastPackErrored.Store(true)
			db.vlogGenerationLeafPackErrors.Add(1)
			db.storeVlogGenerationLeafPackLastSkipReason(retErr.Error())
		} else {
			st.lastPackErrored.Store(false)
		}
	}()

	minReclaimPPM := leafGenerationPackMaintenanceMinReclaimPerByteCopiedPPM()
	var (
		packStats backenddb.LeafGenerationPackRunOnceStats
		packErr   error
		timedOut  bool
		fastRetry bool
	)
	err := db.runWithBackendMaintenanceOptions(backendMaintenanceOptions{
		skipCheckpoint:        true,
		skipRetainedPruneWait: true,
	}, func() error {
		ctx, cancel := db.leafGenerationPackMaintenanceContext(nonCOWLeafPackTimeout)
		protectedRootIDs, protectedSystemRootIDs := db.publishedLeafGenerationProtectionIDs()
		packStats, packErr = runner.LeafGenerationPackRunOnce(ctx, backenddb.LeafGenerationPackFromPlanOptions{
			Sync:                       true,
			MinReclaimPerByteCopiedPPM: minReclaimPPM,
			MaxGenerations:             maxGens,
			MaxBytesToCopy:             maxCopyBytes,
			ReserveRIDs:                db.ReserveValueLogRIDs,
			ProtectedRootIDs:           protectedRootIDs,
			ProtectedSystemRootIDs:     protectedSystemRootIDs,
		})
		cancel()

		db.vlogGenerationLeafPackLastPlanReclaimBytes.Store(packStats.Plan.ExpectedReclaimBytes)
		if errors.Is(packErr, rootpublication.ErrNamespacePersistenceUnsupported) {
			// Still run whole-generation LeafGenerationGC below to reclaim dead gens.
			db.vlogGenerationLeafPackSkips.Add(1)
			db.storeVlogGenerationLeafPackLastSkipReason(packErr.Error())
			st.lastPackNoCandidates.Store(true)
			st.lastPackFastRetry.Store(false)
			packErr = nil
		} else if errors.Is(packErr, context.DeadlineExceeded) || errors.Is(packErr, backenddb.ErrLeafGenerationMaintenanceLimit) {
			timedOut = true
			if inDebt {
				prev := int(st.timeoutShift.Load())
				if prev < nonCOWLeafPackMaxTimeoutShift {
					st.timeoutShift.Store(int32(prev + 1))
					fastRetry = true
				}
			}
			db.vlogGenerationLeafPackSkips.Add(1)
			db.storeVlogGenerationLeafPackLastSkipReason(packErr.Error())
			st.lastPackNoCandidates.Store(false)
			st.lastPackFastRetry.Store(fastRetry)
			packErr = nil
		} else if packErr != nil {
			st.lastPackNoCandidates.Store(false)
			st.lastPackFastRetry.Store(false)
			return packErr
		} else if packStats.Ran {
			st.timeoutShift.Store(0)
			st.lastPackNoCandidates.Store(false)
			st.lastPackFastRetry.Store(false)
			db.vlogGenerationLeafPackRuns.Add(1)
			if packStats.Pack.BytesCopied > 0 {
				db.vlogGenerationLeafPackBytesCopied.Add(uint64(packStats.Pack.BytesCopied))
			}
			db.vlogGenerationLeafPackLastUnixNano.Store(time.Now().UnixNano())
			db.storeVlogGenerationLeafPackLastSkipReason("")
		} else {
			db.vlogGenerationLeafPackSkips.Add(1)
			db.storeVlogGenerationLeafPackLastSkipReason(packStats.SkipReason)
			st.lastPackNoCandidates.Store(packStats.SkipReason == "plan_admission:no_candidates" || packStats.SkipReason == "plan_admission:too_few_generations")
			st.lastPackFastRetry.Store(false)
		}

		// Always follow up with bounded LeafGenerationGC so both newly-dead and
		// previously-dead sealed generations and obsolete manifests are reclaimed.
		if gc, ok := db.backend.(backendLeafGenerationGCRunner); ok && !envBool(envDisableVlogGenerationGC) && !db.closing.Load() {
			gcTimeout := nonCOWLeafGCTimeout
			if sealedBytes >= nonCOWLeafPackEmergencyDebtBytes {
				gcTimeout = nonCOWLeafGCEmergencyTimeout
			}
			gcCtx, gcCancel := db.leafGenerationPackMaintenanceContext(gcTimeout)
			defer gcCancel()
			st.lastGCAttemptNS.Store(time.Now().UnixNano())
			preStateVersion, prePinnedCount := db.leafGenerationGCPrePassState()
			gcStats, gcErr := gc.LeafGenerationGC(gcCtx, db.leafGenerationGCOptions())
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
				return gcErr
			}
			if pruner, ok := db.backend.(backendLeafGenerationDeletedPruner); ok && gcCtx.Err() == nil {
				if _, _, pruneErr := pruner.PruneDeletedLeafGenerations(); pruneErr != nil {
					return pruneErr
				}
			}
		}
		_ = timedOut
		return nil
	})
	return true, err
}
