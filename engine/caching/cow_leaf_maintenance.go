package caching

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"weak"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/rootpublication"
	"treedb.dev/internal/transactionowner"
)

// A slice does not own cache write admission. flushMu prevents a checkpoint,
// backend handoff, or Close from replacing/discarding its exact physical basis.
// Normal private COW writers continue; writers requiring a flush and explicit
// checkpoints can wait for this cooperative timeout, including native I/O.
const (
	privateCOWLeafPackCopyBytes                  = 32 << 20
	privateCOWLeafPackGenerations                = 2
	privateCOWLeafPackInterval                   = 30 * time.Second
	privateCOWLeafPackDebtGenerations            = 6
	privateCOWLeafPackDebtBytes                  = 64 << 20
	privateCOWLeafPackEmergencyDebtBytes         = 256 << 20
	privateCOWLeafPackEmergencyDebtGenerations   = 64
	privateCOWLeafPackDebtInterval               = 3 * time.Second
	privateCOWLeafPackDebtGenerationsBatch       = 6
	privateCOWLeafPackDebtCopyBytes              = 64 << 20
	privateCOWLeafPackDebtMinGenerations         = 1
	privateCOWLeafPackDebtMinCopyBytes           = 8 << 20
	privateCOWLeafPackMaxTimeoutShift            = 3 // 64 MiB >> 3 == 8 MiB
	privateCOWLeafPackCopyBudgetSkipSubstring    = "no candidate generations fit max-bytes-to-copy="
	privateCOWLeafPackCodecUpgradeMinCopyBytes   = privateCOWLeafPackDebtCopyBytes
	privateCOWLeafPackCodecUpgradeOvershootBytes = 4 << 20
	privateCOWLeafPackCodecUpgradeMaxCopyBytes   = 256 << 20
	privateCOWLeafPackTimeout                    = 5 * time.Second
	privateCOWLeafPackDefaultWriteBurstGrace     = 2 * time.Second
	privateCOWCheckpointLeafPackTimeout          = 30 * time.Second
	privateCOWCheckpointLeafPackCopyBytes        = 256 << 20
	privateCOWCheckpointLeafPackDebtGenerations  = 2
	privateCOWCheckpointLeafPackDebtBytes        = 32 << 20
	privateCOWCheckpointDirtyLeafPackDebtBytes   = 96 << 20
	privateCOWCheckpointLeafPackMaxGenerations   = 12
	privateCOWCheckpointLeafPackMaxPasses        = 8
	privateCOWLeafGCFallbackTimeout              = 15 * time.Second
	privateCOWLeafGCEmergencyFallbackTimeout     = 60 * time.Second
	privateCOWLeafGCTimeoutLogMinInterval        = time.Minute
)

func privateCOWLeafPackWriteBurstGrace() time.Duration {
	if _, set := os.LookupEnv(envLeafGenerationPackMaintenanceWriteBurstGraceMillis); set {
		return leafGenerationPackMaintenanceWriteBurstGrace()
	}
	return privateCOWLeafPackDefaultWriteBurstGrace
}

func (db *DB) cowHasPendingFrozenCut() bool {
	if db == nil || db.cow == nil {
		return false
	}
	cut := db.cow.retainCut()
	if cut == nil {
		return false
	}
	hasFrozen := len(cut.frozen) > 0
	_ = db.cow.releaseCut(cut)
	return hasFrozen
}

type backendPrivateCOWLeafPackRunner interface {
	LeafGenerationPackRunOnceForPrivateCOW(*transactionowner.Owner, context.Context, backenddb.LeafGenerationPackFromPlanOptions) (backenddb.LeafGenerationPackRunOnceStats, error)
}

type backendLeafGenerationSealedDebtReader interface {
	LeafGenerationSealedDebt() (generations int, bytes int64)
}

type backendLeafGenerationSealedCountReader interface {
	LeafGenerationSealedCount() int
}

type backendLeafGenerationDeletedPruner interface {
	PruneDeletedLeafGenerations() (generationsDeleted int, filesDeleted int, err error)
}

const (
	privateCOWLeafPackOutcomeUnknown      int32 = 0
	privateCOWLeafPackOutcomeProductive   int32 = 1
	privateCOWLeafPackOutcomeNoCandidates int32 = 2
	privateCOWLeafPackOutcomeBackoff      int32 = 3
	privateCOWLeafPackOutcomeFastRetry    int32 = 4
)

type privateCOWLeafPackBackoffState struct {
	timeoutShift                atomic.Int32
	singleGenCap                atomic.Bool
	codecUpgradeDeferred        atomic.Bool
	lastAttemptOutcome          atomic.Int32
	lastEmergencyDebtNegProbeNS atomic.Int64
	deferredSealedGens          atomic.Int64
	deferredSealedBytes         atomic.Int64
	lastGCTimeoutLogNS          atomic.Int64
}

var privateCOWLeafPackBackoffs sync.Map // map[weak.Pointer[DB]]*privateCOWLeafPackBackoffState

func (db *DB) privateCOWLeafPackBackoffState() *privateCOWLeafPackBackoffState {
	if db == nil {
		return nil
	}
	if v, ok := privateCOWLeafPackBackoffs.Load(weak.Make(db)); ok {
		return v.(*privateCOWLeafPackBackoffState)
	}
	return nil
}

func (db *DB) privateCOWLeafGCFallbackTimeoutDuration() time.Duration {
	if _, sealedBytes, ok := db.privateCOWLeafPackSealedDebt(); ok && sealedBytes >= privateCOWLeafPackEmergencyDebtBytes {
		return privateCOWLeafGCEmergencyFallbackTimeout
	}
	return privateCOWLeafGCFallbackTimeout
}

func (db *DB) reportPrivateCOWLeafGCTimeout(phase string, timeout time.Duration, err error) {
	if db == nil || db.notifyError == nil || err == nil {
		return
	}
	if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, backenddb.ErrLeafGenerationMaintenanceLimit) {
		return
	}
	nowNS := time.Now().UnixNano()
	st := db.ensurePrivateCOWLeafPackBackoffState()
	for {
		prev := st.lastGCTimeoutLogNS.Load()
		if prev != 0 && nowNS-prev < int64(privateCOWLeafGCTimeoutLogMinInterval) {
			return
		}
		if st.lastGCTimeoutLogNS.CompareAndSwap(prev, nowNS) {
			break
		}
	}
	sealedGens, sealedBytes, _ := db.privateCOWLeafPackSealedDebt()
	notify := db.notifyError
	wrapped := fmt.Errorf("cachingdb: private COW leaf GC %s timed out/limited after %s (sealed_gens=%d sealed_bytes=%d): %w", phase, timeout, sealedGens, sealedBytes, err)
	go notify(wrapped)
}

func (db *DB) privateCOWLeafPackBackoff() (timeoutShift int, singleGenCap bool) {
	st := db.privateCOWLeafPackBackoffState()
	if st == nil {
		return 0, false
	}
	return int(st.timeoutShift.Load()), st.singleGenCap.Load()
}

func (db *DB) privateCOWLeafPackCodecUpgradeDeferred() bool {
	st := db.privateCOWLeafPackBackoffState()
	return st != nil && st.codecUpgradeDeferred.Load()
}

func (db *DB) privateCOWLeafPackCodecUpgradeDeferredActive(now time.Time, sealedGens int, sealedBytes int64) bool {
	st := db.privateCOWLeafPackBackoffState()
	if st == nil || !st.codecUpgradeDeferred.Load() {
		return false
	}
	belowNumericDebt := sealedGens < privateCOWLeafPackDebtGenerations && sealedBytes < privateCOWLeafPackDebtBytes
	if !belowNumericDebt ||
		int64(sealedGens) != st.deferredSealedGens.Load() ||
		sealedBytes != st.deferredSealedBytes.Load() ||
		db.privateCOWLeafPackAllowCodecUpgrade(now) {
		st.codecUpgradeDeferred.Store(false)
		st.deferredSealedGens.Store(0)
		st.deferredSealedBytes.Store(0)
		if lastSkip := atomicValueString(&db.vlogGenerationLeafPackLastSkipReason); strings.HasPrefix(lastSkip, "selection:") && !strings.Contains(lastSkip, privateCOWLeafPackCopyBudgetSkipSubstring) {
			db.storeVlogGenerationLeafPackLastSkipReason("")
		}
		return false
	}
	return true
}

func (db *DB) ensurePrivateCOWLeafPackBackoffState() *privateCOWLeafPackBackoffState {
	if db == nil {
		return nil
	}
	key := weak.Make(db)
	if v, ok := privateCOWLeafPackBackoffs.Load(key); ok {
		return v.(*privateCOWLeafPackBackoffState)
	}
	st := &privateCOWLeafPackBackoffState{}
	v, existed := privateCOWLeafPackBackoffs.LoadOrStore(key, st)
	if !existed {
		runtime.AddCleanup(db, func(k weak.Pointer[DB]) {
			privateCOWLeafPackBackoffs.Delete(k)
		}, key)
	}
	return v.(*privateCOWLeafPackBackoffState)
}

func (db *DB) setPrivateCOWLeafPackCodecUpgradeDeferred(deferred bool, sealedGens int, sealedBytes int64) {
	if deferred {
		if st := db.ensurePrivateCOWLeafPackBackoffState(); st != nil {
			st.deferredSealedGens.Store(int64(sealedGens))
			st.deferredSealedBytes.Store(sealedBytes)
			st.codecUpgradeDeferred.Store(true)
		}
		return
	}
	if st := db.privateCOWLeafPackBackoffState(); st != nil {
		st.codecUpgradeDeferred.Store(false)
		st.deferredSealedGens.Store(0)
		st.deferredSealedBytes.Store(0)
	}
}

func (db *DB) privateCOWLeafPackTimeoutShift() int {
	shift, _ := db.privateCOWLeafPackBackoff()
	return shift
}

func (db *DB) recordPrivateCOWLeafPackDebtTimeout() (alreadyAtFloor bool) {
	st := db.ensurePrivateCOWLeafPackBackoffState()
	if st == nil {
		return false
	}
	st.codecUpgradeDeferred.Store(false)
	st.deferredSealedGens.Store(0)
	st.deferredSealedBytes.Store(0)
	if st.singleGenCap.Load() {
		return true
	}
	for {
		cur := st.timeoutShift.Load()
		if cur >= privateCOWLeafPackMaxTimeoutShift {
			return true
		}
		if st.timeoutShift.CompareAndSwap(cur, cur+1) {
			return false
		}
	}
}

func (db *DB) resetPrivateCOWLeafPackDebtTimeout() {
	if st := db.privateCOWLeafPackBackoffState(); st != nil {
		st.timeoutShift.Store(0)
		st.singleGenCap.Store(false)
		st.codecUpgradeDeferred.Store(false)
		st.deferredSealedGens.Store(0)
		st.deferredSealedBytes.Store(0)
	}
}

func (db *DB) stepDownPrivateCOWLeafPackDebtTimeout() bool {
	if db == nil {
		return false
	}
	v, ok := privateCOWLeafPackBackoffs.Load(weak.Make(db))
	if !ok {
		return false
	}
	st := v.(*privateCOWLeafPackBackoffState)
	for {
		cur := st.timeoutShift.Load()
		if cur <= 0 {
			return false
		}
		if st.timeoutShift.CompareAndSwap(cur, cur-1) {
			st.singleGenCap.Store(true)
			return true
		}
	}
}

func (db *DB) privateCOWLeafPackSealedDebt() (generations int, bytes int64, ok bool) {
	if db == nil {
		return 0, 0, false
	}
	reader, ok := db.backend.(backendLeafGenerationSealedDebtReader)
	if !ok {
		return 0, 0, false
	}
	generations, bytes = reader.LeafGenerationSealedDebt()
	return generations, bytes, true
}

func (db *DB) privateCOWLeafPackInDebtMode() bool {
	sealedGenerations, sealedBytes, ok := db.privateCOWLeafPackSealedDebt()
	if !ok {
		return false
	}
	return db.vlogCodecUpgrade.leafPackDrainPending.Load() ||
		sealedGenerations >= privateCOWLeafPackDebtGenerations ||
		sealedBytes >= privateCOWLeafPackDebtBytes
}

func (db *DB) setPrivateCOWLeafPackLastAttemptOutcome(outcome int32) {
	if outcome != privateCOWLeafPackOutcomeUnknown {
		if st := db.ensurePrivateCOWLeafPackBackoffState(); st != nil {
			st.lastAttemptOutcome.Store(outcome)
		}
		return
	}
	if st := db.privateCOWLeafPackBackoffState(); st != nil {
		st.lastAttemptOutcome.Store(privateCOWLeafPackOutcomeUnknown)
	}
}

func (db *DB) privateCOWLeafPackLastAttemptOutcome() int32 {
	st := db.privateCOWLeafPackBackoffState()
	if st == nil {
		return privateCOWLeafPackOutcomeUnknown
	}
	return st.lastAttemptOutcome.Load()
}

func isPrivateCOWLeafPackAdmissionSkipReason(reason string) bool {
	switch reason {
	case "index_vacuum_priority", "write_burst", "foreground_iterators", "queue_pressure":
		return true
	default:
		return false
	}
}

func (db *DB) clearPrivateCOWLeafPackEmergencyDebtNegProbe() {
	if st := db.privateCOWLeafPackBackoffState(); st != nil {
		st.lastEmergencyDebtNegProbeNS.Store(0)
	}
}

func (db *DB) privateCOWLeafPackPolicy() (interval time.Duration, maxGenerations int, maxCopyBytes int64) {
	sealedGenerations, sealedBytes, ok := db.privateCOWLeafPackSealedDebt()
	return db.privateCOWLeafPackPolicyForDebt(sealedGenerations, sealedBytes, ok)
}

func (db *DB) privateCOWLeafPackPolicyForDebt(sealedGenerations int, sealedBytes int64, ok bool) (interval time.Duration, maxGenerations int, maxCopyBytes int64) {
	return db.privateCOWLeafPackPolicyForDebtMode(sealedGenerations, sealedBytes, ok, true)
}

func (db *DB) privateCOWLeafPackPolicyForDebtMode(sealedGenerations int, sealedBytes int64, ok bool, allowReset bool) (interval time.Duration, maxGenerations int, maxCopyBytes int64) {
	interval = privateCOWLeafPackInterval
	maxGenerations = privateCOWLeafPackGenerations
	maxCopyBytes = privateCOWLeafPackCopyBytes
	if !ok || (!db.vlogCodecUpgrade.leafPackDrainPending.Load() &&
		sealedGenerations < privateCOWLeafPackDebtGenerations &&
		sealedBytes < privateCOWLeafPackDebtBytes) {
		if allowReset {
			db.resetPrivateCOWLeafPackDebtTimeout()
			db.setPrivateCOWLeafPackLastAttemptOutcome(privateCOWLeafPackOutcomeUnknown)
			db.clearPrivateCOWLeafPackEmergencyDebtNegProbe()
		}
		return interval, maxGenerations, maxCopyBytes
	}
	maxGenerations = privateCOWLeafPackDebtGenerationsBatch
	maxCopyBytes = privateCOWLeafPackDebtCopyBytes
	timeoutShift, singleGenCap := db.privateCOWLeafPackBackoff()
	if timeoutShift > 0 {
		maxGenerations = max(privateCOWLeafPackDebtMinGenerations, maxGenerations>>timeoutShift)
		maxCopyBytes = max(privateCOWLeafPackDebtMinCopyBytes, maxCopyBytes>>timeoutShift)
	}
	if singleGenCap {
		maxGenerations = privateCOWLeafPackDebtMinGenerations
	}
	var codecUpgradeDeferred bool
	clearSelectionSkipReason := false
	if allowReset {
		codecUpgradeDeferred = db.privateCOWLeafPackCodecUpgradeDeferredActive(time.Now(), sealedGenerations, sealedBytes)
	} else if st := db.privateCOWLeafPackBackoffState(); st != nil && st.codecUpgradeDeferred.Load() {
		codecUpgradeDeferred = sealedGenerations < privateCOWLeafPackDebtGenerations &&
			sealedBytes < privateCOWLeafPackDebtBytes &&
			int64(sealedGenerations) == st.deferredSealedGens.Load() &&
			sealedBytes == st.deferredSealedBytes.Load() &&
			!db.privateCOWLeafPackAllowCodecUpgrade(time.Now())
		clearSelectionSkipReason = !codecUpgradeDeferred
	}
	// Preserve existing backoff after no-progress selection skips, hard errors,
	// or deferred codec-upgrade-only skips while reads stay active, while
	// keeping the tighter debt cadence when draining active debt, recovering
	// from a debt-mode slice deadline timeout (with shrunk AIMD limits), or
	// transitioning out of an idle/no-candidate state.
	lastAttempt := db.vlogGenerationPrivateCOWPackLastAttemptNS.Load()
	lastSkipReason := atomicValueString(&db.vlogGenerationLeafPackLastSkipReason)
	if clearSelectionSkipReason &&
		strings.HasPrefix(lastSkipReason, "selection:") &&
		!strings.Contains(lastSkipReason, privateCOWLeafPackCopyBudgetSkipSubstring) {
		lastSkipReason = ""
	}
	lastDeleted := db.vlogGenerationLeafPackGCLastDeletedGenerations.Load()
	indexVacuumPriority := db.indexVacuumPriorityActive()
	outcome := db.privateCOWLeafPackLastAttemptOutcome()
	useDebtInterval := false
	if !db.vlogGenerationLeafPackLastAttemptErrored.Load() && !codecUpgradeDeferred {
		switch {
		case lastAttempt == 0 || lastDeleted > 0 || outcome == privateCOWLeafPackOutcomeProductive:
			// Do not let admission/cooldown telemetry written between slices
			// slow down a productive debt-mode pack from 3s to 30s.
			useDebtInterval = true
		case outcome == privateCOWLeafPackOutcomeFastRetry && timeoutShift > 0:
			useDebtInterval = true
		case outcome == privateCOWLeafPackOutcomeBackoff && isPrivateCOWLeafPackAdmissionSkipReason(lastSkipReason):
			useDebtInterval = false
		case outcome == privateCOWLeafPackOutcomeNoCandidates:
			useDebtInterval = !indexVacuumPriority
		default:
			useDebtInterval = lastSkipReason == "" ||
				(!indexVacuumPriority &&
					(lastSkipReason == "plan_admission:no_candidates" ||
						lastSkipReason == "plan_admission:too_few_generations")) ||
				isPrivateCOWLeafPackAdmissionSkipReason(lastSkipReason) ||
				(timeoutShift > 0 && strings.Contains(lastSkipReason, context.DeadlineExceeded.Error()))
		}
	}
	if useDebtInterval {
		interval = privateCOWLeafPackDebtInterval
	}
	return interval, maxGenerations, maxCopyBytes
}

// SetIndexVacuumPriorityCheck registers an O(1) predicate indicating that an
// enabled background index vacuum has high freelist reclaim debt (>= 50%) and
// periodic private-COW leaf-pack slices should yield until vacuum clears it.
func (db *DB) SetIndexVacuumPriorityCheck(fn func() bool) {
	if db == nil {
		return
	}
	if fn == nil {
		db.indexVacuumPriorityCheck.Store(nil)
		return
	}
	db.indexVacuumPriorityCheck.Store(&fn)
}

func (db *DB) indexVacuumPriorityActive() bool {
	if db == nil {
		return false
	}
	ptr := db.indexVacuumPriorityCheck.Load()
	if ptr == nil || *ptr == nil {
		return false
	}
	return (*ptr)()
}

func (db *DB) privateCOWLeafPackEmergencyDebtForSealedGenerations(sealedGens int, ok bool) bool {
	if db == nil {
		return false
	}
	if db.vlogGenerationLeafPackLastPlanReclaimBytes.Load() >= privateCOWLeafPackEmergencyDebtBytes {
		return true
	}
	return ok && sealedGens >= privateCOWLeafPackEmergencyDebtGenerations
}

func (db *DB) privateCOWLeafPackEmergencyDebtActiveForProbe(now time.Time, rateLimitNegative bool) bool {
	if db == nil {
		return false
	}
	if db.vlogGenerationLeafPackLastPlanReclaimBytes.Load() >= privateCOWLeafPackEmergencyDebtBytes {
		return true
	}
	if rateLimitNegative {
		if st := db.privateCOWLeafPackBackoffState(); st != nil {
			if negProbe := st.lastEmergencyDebtNegProbeNS.Load(); negProbe != 0 && now.Sub(time.Unix(0, negProbe)) < privateCOWLeafPackDebtInterval {
				return false
			}
		}
	}
	var (
		sealedGens int
		haveCount  bool
	)
	if reader, ok := db.backend.(backendLeafGenerationSealedCountReader); ok {
		sealedGens = reader.LeafGenerationSealedCount()
		haveCount = true
	} else if reader, ok := db.backend.(backendLeafGenerationSealedDebtReader); ok {
		sealedGens, _ = reader.LeafGenerationSealedDebt()
		haveCount = true
	}
	if haveCount {
		if sealedGens >= privateCOWLeafPackEmergencyDebtGenerations {
			db.clearPrivateCOWLeafPackEmergencyDebtNegProbe()
			return true
		}
		if rateLimitNegative {
			if st := db.ensurePrivateCOWLeafPackBackoffState(); st != nil {
				st.lastEmergencyDebtNegProbeNS.Store(now.UnixNano())
			}
		}
	}
	return false
}

func (db *DB) privateCOWLeafPackKnownMinCooldown(indexVacuumPriority bool) time.Duration {
	if db == nil {
		return privateCOWLeafPackDebtInterval
	}
	if db.vlogGenerationLeafPackLastAttemptErrored.Load() {
		return privateCOWLeafPackInterval
	}
	if db.vlogGenerationLeafPackGCLastDeletedGenerations.Load() == 0 {
		outcome := db.privateCOWLeafPackLastAttemptOutcome()
		if indexVacuumPriority && outcome == privateCOWLeafPackOutcomeNoCandidates {
			return privateCOWLeafPackInterval
		}
		if outcome == privateCOWLeafPackOutcomeBackoff {
			lastSkipReason := atomicValueString(&db.vlogGenerationLeafPackLastSkipReason)
			if isPrivateCOWLeafPackAdmissionSkipReason(lastSkipReason) ||
				(lastSkipReason != "" &&
					lastSkipReason != "plan_admission:no_candidates" &&
					lastSkipReason != "plan_admission:too_few_generations") {
				return privateCOWLeafPackInterval
			}
		}
	}
	return privateCOWLeafPackDebtInterval
}

func (db *DB) shouldRunPeriodicPrivateCOWLeafPack(now time.Time) (bool, string) {
	var admission leafGenerationPackMaintenanceAdmission
	if db != nil && db.indexVacuumPriorityActive() {
		admission = leafGenerationPackMaintenanceAdmission{reason: "index_vacuum_priority"}
	} else {
		admission = db.foregroundLeafPackAdmission(now)
		if admission.allowed && db != nil {
			if grace := privateCOWLeafPackWriteBurstGrace(); grace > 0 && !db.foregroundWriteQuietFor(now, grace) {
				admission = leafGenerationPackMaintenanceAdmission{reason: "write_burst"}
			} else if db.checkpointing.Load() || db.cowHasPendingFrozenCut() {
				admission = leafGenerationPackMaintenanceAdmission{reason: "queue_pressure"}
			}
		}
	}
	if admission.allowed {
		return true, ""
	}
	if db != nil {
		// Avoid calling LeafGenerationSealedDebt (which clones the manifest and
		// may stat segment files) on ticks that are still inside the retry
		// backoff window. An O(1) manifest-published sealed-generation counter
		// belongs in engine/db as a follow-up outside this engine/caching fix.
		if last := db.vlogGenerationPrivateCOWPackLastAttemptNS.Load(); last != 0 {
			minWait := db.privateCOWLeafPackKnownMinCooldown(admission.reason == "index_vacuum_priority")
			if now.Sub(time.Unix(0, last)) < minWait {
				return false, admission.reason
			}
		}
		if db.privateCOWLeafPackEmergencyDebtActiveForProbe(now, admission.reason == "index_vacuum_priority") {
			return true, ""
		}
	}
	return false, admission.reason
}

// Initial WAL-on scheduler state is not an opt-out. Explicit disables, unlike
// that initial state, remain authoritative. All private-COW stores with
// outer-leaf generational storage (both command-WAL and NoWALFast) use this
// bounded path; non-COW stores remain unchanged.
func (db *DB) privateCOWLeafPackEnabled() bool {
	if db == nil || db.cow == nil || db.cow.txnOwner == nil || db.disablePrivateCOWLeafPack || !db.indexOuterLeavesInValueLog ||
		db.valueLogGenerationPolicy != uint8(backenddb.ValueLogGenerationHotWarmCold) || envBool(envDisableVlogGenerationLoop) {
		return false
	}
	if _, set := os.LookupEnv(envEnableLeafGenerationPackMaintenance); set && !envBool(envEnableLeafGenerationPackMaintenance) {
		return false
	}
	_, ok := db.backend.(backendPrivateCOWLeafPackRunner)
	return ok
}

// Creating a writable leaf file can advance only the physical manifest view
// before its references enter a backend root. Compare every logical operand;
// the captured snapshot itself retains its exact older file/view capabilities.
func samePrivateCOWLeafLogicalBasis(a, b backenddb.StateToken) bool {
	return a.CommitSeq == b.CommitSeq && a.RootPageID == b.RootPageID &&
		a.SystemRootPageID == b.SystemRootPageID && a.AppliedCommandLSN == b.AppliedCommandLSN && a.MaxEntryRevision == b.MaxEntryRevision
}

// privateCOWLeafPackTargetCodecIsZSTD mirrors backenddb.DB.leafGenerationPackTargetCodecIsZSTD
// via compresspolicy so quiet codec-upgrade admission and enlarged copy budgets
// only activate when leaf-generation packing actually repacks to ZSTD.
func (db *DB) privateCOWLeafPackTargetCodecIsZSTD() bool {
	if db == nil || !db.indexOuterLeavesInValueLog {
		return false
	}
	intent := db.compressPolicyIntent(compresspolicy.TierGen1WarmRewrite, db.valueLogBlockCodec)
	intent.Stream = compresspolicy.StreamLeafVLog
	return compresspolicy.TargetCodecIsZSTD(intent)
}

func (db *DB) privateCOWLeafPackAllowCodecUpgrade(now time.Time) bool {
	if !db.privateCOWLeafPackTargetCodecIsZSTD() {
		return false
	}
	if db.checkpointing.Load() || db.cowHasPendingFrozenCut() || db.activeForegroundIterators.Load() > 0 {
		return false
	}
	if bulk, ok := db.backend.(backendBulkIngestStatus); ok && bulk.BulkIngestActive() {
		return false
	}
	if grace := privateCOWLeafPackWriteBurstGrace(); grace > 0 && !db.foregroundWriteQuietFor(now, grace) {
		return false
	}
	if readQuiet := privateCOWVlogCodecUpgradeReadQuiet(); readQuiet > 0 && !db.foregroundReadQuietFor(now, readQuiet) {
		return false
	}
	if reader, ok := db.backend.(backendStateTokenReader); ok {
		if tok, live := reader.StateToken(); live && db.isLeafCodecUpgradeConverged(tok.CommitSeq) {
			return false
		}
	}
	return true
}

// privateCOWLeafPackCodecUpgradeCopyBytes ensures a quiet codec-upgrade slice
// can fit at least one full 100%-live default-sized (or configured-target)
// sealed leaf_vlog generation plus rotation overshoot. Without this headroom,
// a single rolled 32 MiB + overshoot MinLZ generation (below the 64 MiB debt
// watermark) exceeds the 32 MiB dead-byte copy cap and cannot upgrade.
func (db *DB) privateCOWLeafPackCodecUpgradeCopyBytes(baseCopyBytes int64) int64 {
	limit := baseCopyBytes
	if limit < privateCOWLeafPackCodecUpgradeMinCopyBytes {
		limit = privateCOWLeafPackCodecUpgradeMinCopyBytes
	}
	if db != nil && db.valueLogGenerationLeafTarget > 0 {
		var targetWithOvershoot int64
		if db.valueLogGenerationLeafTarget > math.MaxInt64-privateCOWLeafPackCodecUpgradeOvershootBytes {
			targetWithOvershoot = privateCOWLeafPackCodecUpgradeMaxCopyBytes
		} else {
			targetWithOvershoot = db.valueLogGenerationLeafTarget + privateCOWLeafPackCodecUpgradeOvershootBytes
		}
		if targetWithOvershoot > privateCOWLeafPackCodecUpgradeMaxCopyBytes {
			targetWithOvershoot = privateCOWLeafPackCodecUpgradeMaxCopyBytes
		}
		if targetWithOvershoot > limit {
			limit = targetWithOvershoot
		}
	}
	return limit
}

// runPrivateCOWLeafPackSlice performs one planner/selection/pack pass and at most
// one ensuing GC. It never drains a plan to completion, waits for quiet traffic,
// or retries until useful work appears. Both no-progress and failures back off.
func (db *DB) runPrivateCOWLeafPackSlice() (attempted bool, retErr error) {
	if !db.privateCOWLeafPackEnabled() || db.closing.Load() || db.suppressBackgroundVlogGenerationForMaintenancePhase() ||
		db.coalesceDeferredVectorBuildVlogMaintenance() || db.maintenanceActive.Load() {
		return false, nil
	}
	if paused, _ := vlogGenerationMaintenancePausedByFile(); paused {
		db.vlogGenerationMaintenanceSkipPauseFile.Add(1)
		return false, nil
	}
	// Reject known 3s/30s cooldowns from atomic retry state before acquiring
	// vlogGenerationMaintenanceActive or flushMu so foreground flushes and
	// checkpoints never contend with a slice that will immediately back off.
	indexVacuumPriority := db.indexVacuumPriorityActive()
	last := db.vlogGenerationPrivateCOWPackLastAttemptNS.Load()
	if last != 0 {
		elapsed := time.Since(time.Unix(0, last))
		if elapsed < db.privateCOWLeafPackKnownMinCooldown(indexVacuumPriority) {
			return false, nil
		}
		// Between 3s and 30s, run a read-only debt/policy preflight outside
		// flushMu so low-debt or non-emergency ticks never hold flushMu during
		// LeafGenerationSealedDebt manifest cloning or stat calls.
		if elapsed < privateCOWLeafPackInterval {
			sealedGenerations, sealedBytes, hasSealedDebt := db.privateCOWLeafPackSealedDebt()
			interval, _, _ := db.privateCOWLeafPackPolicyForDebtMode(sealedGenerations, sealedBytes, hasSealedDebt, false)
			if elapsed < interval {
				return false, nil
			}
			if indexVacuumPriority && !db.privateCOWLeafPackEmergencyDebtForSealedGenerations(sealedGenerations, hasSealedDebt) {
				return false, nil
			}
		}
	}
	if !db.vlogGenerationMaintenanceActive.CompareAndSwap(false, true) {
		return false, nil
	}
	defer db.vlogGenerationMaintenanceActive.Store(false)
	// Do not queue this background slice behind a pending foreground owner.
	if !db.flushMu.TryLock() {
		return false, nil
	}
	defer db.flushMu.Unlock()
	if db.closing.Load() || db.maintenanceActive.Load() || db.suppressBackgroundVlogGenerationForMaintenancePhase() {
		return false, nil
	}
	// Reload last-attempt timestamp, sealed debt, and vacuum priority under both
	// guards so a concurrent checkpoint completing between the unlocked fast-path
	// check and lock acquisition cannot bypass the retry cooldown.
	last = db.vlogGenerationPrivateCOWPackLastAttemptNS.Load()
	if last != 0 && time.Since(time.Unix(0, last)) < privateCOWLeafPackDebtInterval {
		return false, nil
	}
	sealedGenerations, sealedBytes, hasSealedDebt := db.privateCOWLeafPackSealedDebt()
	interval, maxGenerations, maxCopyBytes := db.privateCOWLeafPackPolicyForDebt(sealedGenerations, sealedBytes, hasSealedDebt)
	if last != 0 && time.Since(time.Unix(0, last)) < interval {
		return false, nil
	}
	if db.indexVacuumPriorityActive() && !db.privateCOWLeafPackEmergencyDebtForSealedGenerations(sealedGenerations, hasSealedDebt) {
		return false, nil
	}
	inDebt := hasSealedDebt && (db.vlogCodecUpgrade.leafPackDrainPending.Load() ||
		sealedGenerations >= privateCOWLeafPackDebtGenerations ||
		sealedBytes >= privateCOWLeafPackDebtBytes)
	if !inDebt {
		db.resetPrivateCOWLeafPackDebtTimeout()
	}
	allowCodecUpgrade := db.privateCOWLeafPackAllowCodecUpgrade(time.Now())
	if allowCodecUpgrade && (!inDebt || db.privateCOWLeafPackTimeoutShift() == 0) {
		maxCopyBytes = db.privateCOWLeafPackCodecUpgradeCopyBytes(maxCopyBytes)
	}
	return db.runPrivateCOWLeafPackLocked(context.Background(), maxGenerations, maxCopyBytes, allowCodecUpgrade)
}

// maybeRunPrivateCOWLeafPackAtCheckpointLocked reclaims dead sealed leaf-log
// generations at explicit Checkpoint() boundaries when sealed debt is elevated.
// Clean-load checkpoints have zero or one sealed generation and return in O(1)
// without scanning the index or issuing I/O. Dirty checkpoints (which flushed
// pending writes) run only cheap zero-copy whole-generation LeafGenerationGC
// once sealed bytes reach the dirty debt threshold and skip synchronous
// copy-packing (.leaf-pack-copy) so post-burst drains stay fast, while
// idle/clean explicit checkpoints run both zero-copy GC and synchronous
// copy-packing once sealed debt exceeds the lower settle threshold. Caller
// holds flushMu.
func (db *DB) maybeRunPrivateCOWLeafPackAtCheckpointLocked(parentCtx context.Context, flushedDirty bool) error {
	if !db.privateCOWLeafPackEnabled() || db.closing.Load() || db.suppressBackgroundVlogGenerationForMaintenancePhase() ||
		db.coalesceDeferredVectorBuildVlogMaintenance() || db.maintenanceActive.Load() {
		return nil
	}
	if paused, _ := vlogGenerationMaintenancePausedByFile(); paused {
		db.vlogGenerationMaintenanceSkipPauseFile.Add(1)
		return nil
	}
	reader, ok := db.backend.(backendLeafGenerationSealedDebtReader)
	if !ok {
		return nil
	}
	sealedGenerations, sealedBytes := reader.LeafGenerationSealedDebt()
	debtBytes := int64(privateCOWCheckpointLeafPackDebtBytes)
	if flushedDirty {
		debtBytes = privateCOWCheckpointDirtyLeafPackDebtBytes
	}
	shouldPack := func(gens int, bytes int64) bool {
		if flushedDirty {
			return bytes >= debtBytes
		}
		return gens >= privateCOWCheckpointLeafPackDebtGenerations || bytes >= debtBytes
	}
	if !shouldPack(sealedGenerations, sealedBytes) {
		return nil
	}
	if !db.vlogGenerationMaintenanceActive.CompareAndSwap(false, true) {
		return nil
	}
	defer db.vlogGenerationMaintenanceActive.Store(false)
	var (
		cumDeletedGens  int64
		cumDeletedFiles int64
		cumDeletedBytes int64
		passesRan       int
	)
	// First reclaim any already-100%-dead sealed leaf generations via zero-copy
	// LeafGenerationGC before committing to synchronous copy-packing.
	if gcGens, gcFiles, gcBytes, err := db.runPrivateCOWLeafGCOnlyLocked(parentCtx); err != nil {
		return err
	} else if gcGens > 0 || gcFiles > 0 || gcBytes > 0 {
		cumDeletedGens += gcGens
		cumDeletedFiles += gcFiles
		cumDeletedBytes += gcBytes
		sealedGenerations, sealedBytes = reader.LeafGenerationSealedDebt()
		if !shouldPack(sealedGenerations, sealedBytes) {
			return nil
		}
	}
	// Dirty checkpoints (post-write-burst flushes) stop after zero-copy
	// whole-generation GC and skip synchronous copy-packing (.leaf-pack-copy)
	// so burst checkpoints are not stalled by copying live sealed leaves.
	// Routine copy-packing runs on clean/idle Checkpoint(), periodic background
	// maintenance, or explicit CompactStorageFull.
	if flushedDirty {
		return nil
	}
	for pass := 0; pass < privateCOWCheckpointLeafPackMaxPasses; pass++ {
		if db.closing.Load() || db.maintenanceActive.Load() || db.suppressBackgroundVlogGenerationForMaintenancePhase() {
			break
		}
		if parentCtx != nil && parentCtx.Err() != nil {
			break
		}
		if pass > 0 {
			sealedGenerations, sealedBytes = reader.LeafGenerationSealedDebt()
			if !shouldPack(sealedGenerations, sealedBytes) {
				break
			}
		}
		maxGenerations := max(privateCOWLeafPackDebtGenerationsBatch, min(sealedGenerations, privateCOWCheckpointLeafPackMaxGenerations))
		_, hitSliceCap, err := db.runPrivateCOWLeafPackWithTimeoutLocked(parentCtx, privateCOWCheckpointLeafPackTimeout, maxGenerations, privateCOWCheckpointLeafPackCopyBytes, false, false)
		passesRan++
		cumDeletedGens += db.vlogGenerationLeafPackGCLastDeletedGenerations.Load()
		cumDeletedFiles += db.vlogGenerationLeafPackGCLastDeletedFiles.Load()
		cumDeletedBytes += db.vlogGenerationLeafPackGCLastDeletedBytes.Load()
		if err != nil {
			if passesRan > 1 || cumDeletedGens > 0 || cumDeletedFiles > 0 || cumDeletedBytes > 0 {
				db.vlogGenerationLeafPackGCLastDeletedGenerations.Store(cumDeletedGens)
				db.vlogGenerationLeafPackGCLastDeletedFiles.Store(cumDeletedFiles)
				db.vlogGenerationLeafPackGCLastDeletedBytes.Store(cumDeletedBytes)
			}
			if errors.Is(err, rootpublication.ErrNamespacePersistenceUnsupported) && !db.cow.refreshRequired.Load() {
				return nil
			}
			return err
		}
		if !hitSliceCap {
			break
		}
	}
	if passesRan > 1 || (passesRan > 0 && (cumDeletedGens > 0 || cumDeletedFiles > 0 || cumDeletedBytes > 0)) {
		db.vlogGenerationLeafPackGCLastDeletedGenerations.Store(cumDeletedGens)
		db.vlogGenerationLeafPackGCLastDeletedFiles.Store(cumDeletedFiles)
		db.vlogGenerationLeafPackGCLastDeletedBytes.Store(cumDeletedBytes)
	}
	return nil
}

// runPrivateCOWLeafGCOnlyLocked performs a zero-copy whole-generation leaf GC
// pass under flushMu (plus NoWAL fallback-slot convergence and deleted-record
// pruning) so already-100%-dead sealed generations are reclaimed before deciding
// whether synchronous copy-packing is needed.
func (db *DB) runPrivateCOWLeafGCOnlyLocked(parentCtx context.Context) (deletedGens int64, deletedFiles int64, deletedBytes int64, retErr error) {
	if envBool(envDisableVlogGenerationGC) || db.closing.Load() || db.cow.refreshRequired.Load() {
		return 0, 0, 0, nil
	}
	gc, ok := db.backend.(backendLeafGenerationGCRunner)
	if !ok {
		return 0, 0, 0, nil
	}
	if err := db.completeCOWHandoff(); err != nil {
		return 0, 0, 0, err
	}
	reader, ok := db.backend.(backendStateTokenReader)
	if !ok {
		return 0, 0, 0, ErrCOWUnsupported
	}
	cut := db.cow.retainCut()
	if cut == nil {
		return 0, 0, 0, backenddb.ErrClosed
	}
	original, live := cut.basis.snapshot.StateToken()
	through := rootpublication.SealedPrefix{LogicalSequence: cut.basis.logicalSeq, CanonicalLSN: original.AppliedCommandLSN}
	if err := db.cow.releaseCut(cut); err != nil {
		return 0, 0, 0, err
	}
	actual, available := reader.StateToken()
	if !live || !available || !samePrivateCOWLeafLogicalBasis(original, actual) {
		err := backenddb.ErrRootPublicationBasisMismatch
		db.cow.refreshRequired.Store(true)
		db.poisonNativeHandoff(err)
		return 0, 0, 0, err
	}
	gcTimeout := db.privateCOWLeafGCFallbackTimeoutDuration()
	gcCtx, gcCancel := db.leafGenerationPackMaintenanceContext(gcTimeout)
	defer gcCancel()
	if parentCtx != nil && parentCtx.Done() != nil {
		stopGC := context.AfterFunc(parentCtx, gcCancel)
		defer stopGC()
	}
	prevMaintOwner := db.maintenanceOwnerGID.Swap(currentMaintenanceGoroutineID())
	defer db.maintenanceOwnerGID.Store(prevMaintOwner)
	runGCOnce := func() (backenddb.LeafGenerationGCStats, error) {
		gcStats, gcErr := gc.LeafGenerationGC(gcCtx, db.leafGenerationGCOptions())
		db.vlogGenerationLeafPackGCRuns.Add(1)
		if gcStats.GenerationsEligible > 0 {
			db.vlogGenerationLeafPackGCEligibleGenerations.Add(uint64(gcStats.GenerationsEligible))
		}
		db.vlogGenerationLeafPackGCLastEligibleGenerations.Store(int64(gcStats.GenerationsEligible))
		if gcStats.GenerationsDeleted > 0 {
			db.vlogGenerationLeafPackGCDeletedGenerations.Add(uint64(gcStats.GenerationsDeleted))
		}
		if gcStats.FilesDeleted > 0 {
			db.vlogGenerationLeafPackGCDeletedFiles.Add(uint64(gcStats.FilesDeleted))
		}
		if gcStats.BytesDeleted > 0 {
			db.vlogGenerationLeafPackGCDeletedBytes.Add(uint64(gcStats.BytesDeleted))
		}
		db.vlogGenerationLeafPackGCLastDeletedGenerations.Store(int64(gcStats.GenerationsDeleted))
		db.vlogGenerationLeafPackGCLastDeletedFiles.Store(int64(gcStats.FilesDeleted))
		db.vlogGenerationLeafPackGCLastDeletedBytes.Store(gcStats.BytesDeleted)
		return gcStats, gcErr
	}
	gcStats, gcErr := runGCOnce()
	if err := db.adoptPrivateCOWLeafBasis(original); err != nil {
		return int64(gcStats.GenerationsDeleted), int64(gcStats.FilesDeleted), gcStats.BytesDeleted, errors.Join(gcErr, err)
	}
	deletedGens = int64(gcStats.GenerationsDeleted)
	deletedFiles = int64(gcStats.FilesDeleted)
	deletedBytes = gcStats.BytesDeleted
	if !db.externalCommandWAL && gcErr == nil && gcStats.GenerationsRetiring > 0 && gcCtx.Err() == nil && !db.closing.Load() {
		converged, fbErr := db.refreshNoWALPrivateCOWLeafPackFallback(gcCtx, through, false)
		if fbErr != nil {
			fbErr = db.privateCOWLeafMaintenanceError(fbErr)
			if db.cow.refreshRequired.Load() {
				return deletedGens, deletedFiles, deletedBytes, fbErr
			}
			if errors.Is(fbErr, context.Canceled) || errors.Is(fbErr, context.DeadlineExceeded) || errors.Is(fbErr, backenddb.ErrLeafGenerationMaintenanceLimit) {
				return deletedGens, deletedFiles, deletedBytes, nil
			}
			return deletedGens, deletedFiles, deletedBytes, fbErr
		}
		if converged && gcCtx.Err() == nil && !db.closing.Load() {
			gcStats2, gcErr2 := runGCOnce()
			deletedGens += int64(gcStats2.GenerationsDeleted)
			deletedFiles += int64(gcStats2.FilesDeleted)
			deletedBytes += gcStats2.BytesDeleted
			db.vlogGenerationLeafPackGCLastDeletedGenerations.Store(deletedGens)
			db.vlogGenerationLeafPackGCLastDeletedFiles.Store(deletedFiles)
			db.vlogGenerationLeafPackGCLastDeletedBytes.Store(deletedBytes)
			gcStats, gcErr = gcStats2, gcErr2
			if err := db.adoptPrivateCOWLeafBasis(original); err != nil {
				return deletedGens, deletedFiles, deletedBytes, errors.Join(gcErr, err)
			}
		}
	}
	if gcErr == nil && (gcStats.GenerationsEligible > 0 || deletedBytes > 0) && gcCtx.Err() == nil && !db.closing.Load() {
		if pruner, ok := db.backend.(backendLeafGenerationDeletedPruner); ok {
			prunedGens, prunedFiles, pruneErr := pruner.PruneDeletedLeafGenerations()
			if prunedGens > 0 {
				db.vlogGenerationLeafPackGCDeletedGenerations.Add(uint64(prunedGens))
				deletedGens += int64(prunedGens)
				db.vlogGenerationLeafPackGCLastDeletedGenerations.Store(deletedGens)
			}
			if prunedFiles > 0 {
				db.vlogGenerationLeafPackGCDeletedFiles.Add(uint64(prunedFiles))
				deletedFiles += int64(prunedFiles)
				db.vlogGenerationLeafPackGCLastDeletedFiles.Store(deletedFiles)
			}
			if prunedGens > 0 || prunedFiles > 0 || pruneErr != nil {
				if err := db.adoptPrivateCOWLeafBasis(original); err != nil {
					return deletedGens, deletedFiles, deletedBytes, errors.Join(pruneErr, err)
				}
			}
			if pruneErr != nil {
				gcErr = pruneErr
			}
		}
	}
	if gcErr != nil {
		gcErr = db.privateCOWLeafMaintenanceError(gcErr)
		if db.cow.refreshRequired.Load() {
			return deletedGens, deletedFiles, deletedBytes, gcErr
		}
		if errors.Is(gcErr, context.Canceled) || errors.Is(gcErr, context.DeadlineExceeded) || errors.Is(gcErr, backenddb.ErrLeafGenerationMaintenanceLimit) {
			db.reportPrivateCOWLeafGCTimeout("gc_only", gcTimeout, gcErr)
			return deletedGens, deletedFiles, deletedBytes, nil
		}
		return deletedGens, deletedFiles, deletedBytes, gcErr
	}
	return deletedGens, deletedFiles, deletedBytes, nil
}

func (db *DB) runPrivateCOWLeafPackLocked(parentCtx context.Context, maxGenerations int, maxCopyBytes int64, allowCodecUpgrade bool) (attempted bool, retErr error) {
	attempted, _, retErr = db.runPrivateCOWLeafPackWithTimeoutLocked(parentCtx, privateCOWLeafPackTimeout, maxGenerations, maxCopyBytes, allowCodecUpgrade, true)
	return attempted, retErr
}

func (db *DB) runPrivateCOWLeafPackWithTimeoutLocked(parentCtx context.Context, timeout time.Duration, maxGenerations int, maxCopyBytes int64, allowCodecUpgrade bool, adaptiveDebtBackoff bool) (attempted bool, hitSliceCap bool, retErr error) {
	// A failed accepted handoff must not be retried at every scheduler tick.
	// Explicit checkpoints (!adaptiveDebtBackoff) only advance the periodic
	// timestamp when they make pack/GC progress or hit an error, so repeated
	// no-op checkpoints cannot keep postponing periodic emergency work.
	madeProgress := false
	handledFailure := false
	if adaptiveDebtBackoff {
		db.vlogGenerationPrivateCOWPackLastAttemptNS.Store(time.Now().UnixNano())
	}
	packDebtDeadline := false
	stampDebtTimeoutCompletion := false
	defer func() {
		if stampDebtTimeoutCompletion {
			// Measure the debt-timeout retry delay from slice completion (not
			// start) so a full 5s timeout does not already expire its retry
			// interval and retry back-to-back.
			db.vlogGenerationPrivateCOWPackLastAttemptNS.Store(time.Now().UnixNano())
		} else if !adaptiveDebtBackoff && (madeProgress || handledFailure || retErr != nil) {
			db.vlogGenerationPrivateCOWPackLastAttemptNS.Store(time.Now().UnixNano())
		}
		if retErr != nil {
			db.vlogGenerationLeafPackLastAttemptErrored.Store(true)
		}
	}()
	if err := db.completeCOWHandoff(); err != nil {
		return true, false, err
	}
	if db.cow.refreshRequired.Load() {
		return false, false, backenddb.ErrRecoveryRequired
	}
	reader, ok := db.backend.(backendStateTokenReader)
	if !ok {
		return false, false, ErrCOWUnsupported
	}
	cut := db.cow.retainCut()
	if cut == nil {
		return false, false, backenddb.ErrClosed
	}
	original, live := cut.basis.snapshot.StateToken()
	through := rootpublication.SealedPrefix{LogicalSequence: cut.basis.logicalSeq, CanonicalLSN: original.AppliedCommandLSN}
	releaseErr := db.cow.releaseCut(cut)
	if releaseErr != nil {
		return false, false, releaseErr
	}
	actual, available := reader.StateToken()
	if !live || !available || !samePrivateCOWLeafLogicalBasis(original, actual) {
		err := backenddb.ErrRootPublicationBasisMismatch
		db.cow.refreshRequired.Store(true)
		db.poisonNativeHandoff(err)
		return false, false, err
	}
	if adaptiveDebtBackoff {
		db.vlogGenerationPrivateCOWPackLastAttemptNS.Store(time.Now().UnixNano())
	}
	db.vlogGenerationLeafPackAttempts.Add(1)
	db.vlogGenerationLeafPackAdmitted.Add(1)
	db.vlogGenerationLeafPackGCLastEligibleGenerations.Store(0)
	db.vlogGenerationLeafPackGCLastDeletedGenerations.Store(0)
	db.vlogGenerationLeafPackGCLastDeletedFiles.Store(0)
	db.vlogGenerationLeafPackGCLastDeletedBytes.Store(0)
	db.vlogGenerationLeafPackLastReclaimedBytes.Store(0) // no inferred physical reclaim credit
	db.vlogGenerationSchedulerState.Store(vlogGenerationSchedulerRunning)
	db.vlogGenerationLastReason.Store(vlogGenerationReasonLeafPack)
	started := time.Now()
	defer func() {
		db.vlogGenerationLeafPackLastWallNanos.Store(uint64(time.Since(started)))
		db.vlogGenerationSchedulerState.Store(vlogGenerationSchedulerIdle)
		if retErr != nil {
			db.vlogGenerationLeafPackErrors.Add(1)
			db.storeVlogGenerationLeafPackLastSkipReason(retErr.Error())
		}
	}()
	if timeout <= 0 {
		timeout = privateCOWLeafPackTimeout
	}
	ctx, cancel := db.leafGenerationPackMaintenanceContext(timeout)
	defer cancel()
	if parentCtx != nil && parentCtx.Done() != nil {
		stop := context.AfterFunc(parentCtx, cancel)
		defer stop()
	}
	prevMaintOwner := db.maintenanceOwnerGID.Swap(currentMaintenanceGoroutineID())
	defer db.maintenanceOwnerGID.Store(prevMaintOwner)
	roots, systemRoots := db.publishedLeafGenerationProtectionIDs()
	stats, packErr := db.backend.(backendPrivateCOWLeafPackRunner).LeafGenerationPackRunOnceForPrivateCOW(db.cow.txnOwner, ctx, backenddb.LeafGenerationPackFromPlanOptions{
		Sync: true, MinPublishedAgeCommits: 1, MinCandidateGenerations: 1,
		MinReclaimPerByteCopiedPPM: leafGenerationPackMaintenanceDefaultMinReclaimPerByteCopiedPPM,
		MaxGenerations:             maxGenerations, MaxBytesToCopy: maxCopyBytes,
		RepackCodecUpgradeToZSTD: allowCodecUpgrade,
		ReserveRIDs:              db.ReserveValueLogRIDs, ProtectedRootIDs: roots, ProtectedSystemRootIDs: systemRoots,
		OnAfterDictPrepare: func() error {
			return db.adoptPrivateCOWLeafBasis(original)
		},
	})
	// Observation only: an already accepted pack must still reach the original
	// basis adopter even if this nil-by-default test observer returns an error.
	// Join, rather than replace, the original backend error and keep stats.Ran.
	if db.testAfterPrivateCOWLeafPack != nil && stats.Ran {
		packErr = errors.Join(packErr, db.testAfterPrivateCOWLeafPack(ctx, stats))
	}
	db.vlogGenerationLeafPackLastSelectionGenerations.Store(int64(len(stats.Selection.GenerationIDs)))
	db.vlogGenerationLeafPackLastSelectionBytesToCopy.Store(stats.Selection.BytesToCopy)
	db.vlogGenerationLeafPackLastSelectionBytesDead.Store(stats.Selection.BytesDead)
	db.vlogGenerationLeafPackLastExpectedReclaimPerByteCopiedPPM.Store(int64(stats.Selection.ExpectedReclaimPerByteCopiedPPM))
	if stats.Selection.BytesToCopy > 0 {
		db.vlogGenerationLeafPackSelectionBytesToCopy.Add(uint64(stats.Selection.BytesToCopy))
	}
	if stats.Selection.BytesDead > 0 {
		db.vlogGenerationLeafPackSelectionBytesDead.Add(uint64(stats.Selection.BytesDead))
	}
	if len(stats.Selection.GenerationIDs) > 0 {
		db.vlogGenerationLeafPackSelectionGenerations.Add(uint64(len(stats.Selection.GenerationIDs)))
	}
	if stats.Selection.ExpectedReclaimPerByteCopiedPPM > 0 {
		db.vlogGenerationLeafPackExpectedReclaimPerByteCopiedPPM.Add(uint64(stats.Selection.ExpectedReclaimPerByteCopiedPPM))
	}
	db.vlogGenerationLeafPackLastExpectedReclaimBytes.Store(stats.Selection.ExpectedReclaimBytes)
	if stats.Selection.ExpectedReclaimBytes > 0 {
		db.vlogGenerationLeafPackExpectedReclaimBytes.Add(uint64(stats.Selection.ExpectedReclaimBytes))
	}
	if stats.Pack.BytesCopied > 0 {
		db.vlogGenerationLeafPackBytesCopied.Add(uint64(stats.Pack.BytesCopied))
	}
	db.vlogGenerationLeafPackLastBytesCopied.Store(stats.Pack.BytesCopied)
	packPublished := stats.Ran && !stats.Pack.ByteGuardRejected
	if packPublished {
		db.vlogGenerationLeafPackRuns.Add(1)
		db.vlogGenerationLeafPackLastUnixNano.Store(time.Now().UnixNano())
	}
	// A failed finalizer can already have accepted a replacement. Reconcile on
	// every error as well; a declined plan with no error made no publication.
	if stats.Ran || packErr != nil {
		if err := db.adoptPrivateCOWLeafBasisWithTransition(original, stats.Transition); err != nil {
			return true, packPublished, errors.Join(packErr, err)
		}
	}
	packTimedOut := false
	if packErr != nil {
		packErr = db.privateCOWLeafMaintenanceError(packErr)
		if db.cow.refreshRequired.Load() {
			return true, packPublished, packErr
		}
		if !stats.Ran && errors.Is(packErr, rootpublication.ErrNamespacePersistenceUnsupported) {
			// Platforms without relative-namespace pack promotion still support
			// whole-generation LeafGenerationGC. Record the pack skip and fall
			// through so already-dead sealed generations are reclaimed.
			db.vlogGenerationLeafPackSkips.Add(1)
			db.storeVlogGenerationLeafPackLastSkipReason(packErr.Error())
			packErr = nil
		} else if errors.Is(packErr, context.Canceled) || errors.Is(packErr, context.DeadlineExceeded) || errors.Is(packErr, backenddb.ErrLeafGenerationMaintenanceLimit) {
			debtDeadline := adaptiveDebtBackoff &&
				(parentCtx == nil || parentCtx.Err() == nil) &&
				!errors.Is(packErr, context.Canceled) &&
				!errors.Is(packErr, backenddb.ErrLeafGenerationMaintenanceLimit) &&
				errors.Is(packErr, context.DeadlineExceeded) &&
				db.privateCOWLeafPackInDebtMode()
			alreadyAtFloor := false
			if debtDeadline {
				alreadyAtFloor = db.recordPrivateCOWLeafPackDebtTimeout()
			}
			// Keep fast 3s debt cadence while actively shrinking toward the
			// minimum batch size. Once already at floor and another deadline
			// expires (e.g. planning itself exceeds 5s), fall back to the
			// slower 30s cadence until a slice succeeds or debt clears.
			fastDebtRetry := debtDeadline && !alreadyAtFloor
			if !fastDebtRetry {
				handledFailure = true
				db.vlogGenerationLeafPackLastAttemptErrored.Store(true)
			}
			db.vlogGenerationLeafPackSkips.Add(1)
			db.storeVlogGenerationLeafPackLastSkipReason(packErr.Error())
			if parentCtx != nil && parentCtx.Err() != nil {
				return true, stats.Ran, nil
			}
			// Pack exceeded its slice budget/timeout; still fall through to
			// whole-generation LeafGenerationGC with a fresh bounded context so
			// already-100%-dead sealed generations are reclaimed immediately.
			packTimedOut = true
			packDebtDeadline = fastDebtRetry
			stampDebtTimeoutCompletion = debtDeadline
			packErr = nil
		} else {
			return true, stats.Ran, packErr
		}
	}
	if stats.Plan.CodecUpgradeSkippedPareto > 0 {
		db.vlogCodecUpgrade.leafSkippedPareto.Add(uint64(stats.Plan.CodecUpgradeSkippedPareto))
	}
	if stats.Plan.CodecUpgradeSkippedIncompressible > 0 {
		db.vlogCodecUpgrade.leafSkippedIncompressible.Add(uint64(stats.Plan.CodecUpgradeSkippedIncompressible))
	}
	if stats.Plan.Admission == "eligible" {
		if packPublished {
			rem := stats.Plan.ExpectedReclaimBytes - stats.Selection.ExpectedReclaimBytes
			if rem < 0 {
				rem = 0
			}
			db.vlogGenerationLeafPackLastPlanReclaimBytes.Store(rem)
		} else if !packTimedOut && adaptiveDebtBackoff {
			// Selection or non-inflation byte guard rejected the plan (e.g.
			// oversized candidate, below threshold, or fast-auto non-shrinking);
			// clear the emergency pack override so unselectable debt cannot
			// permanently bypass foreground admission. Only periodic slices clear
			// this estimate because clean checkpoints disable codec-upgrade planning.
			db.vlogGenerationLeafPackLastPlanReclaimBytes.Store(0)
		}
	} else if !packTimedOut && adaptiveDebtBackoff {
		db.vlogGenerationLeafPackLastPlanReclaimBytes.Store(0)
	}
	if !packPublished {
		if !packTimedOut {
			skipReason := stats.SkipReason
			if stats.Pack.ByteGuardRejected && skipReason == "" {
				skipReason = "byte_guard_rejected"
			}
			if allowCodecUpgrade &&
				stats.Plan.CodecUpgradeCandidates == 0 &&
				(stats.Plan.CodecUpgradeSkippedPareto > 0 || stats.Plan.CodecUpgradeSkippedIncompressible > 0) {
				db.latchLeafCodecUpgradeConverged(original.CommitSeq)
				if skipReason == "plan_admission:no_candidates" {
					if stats.Plan.CodecUpgradeSkippedIncompressible > 0 {
						skipReason = "plan_admission:codec_upgrade_converged_incompressible"
					} else {
						skipReason = "plan_admission:codec_upgrade_converged_pareto"
					}
				}
			}
			steppedDown := false
			isOversizeSelectionSkip := strings.Contains(skipReason, privateCOWLeafPackCopyBudgetSkipSubstring)
			isNoCandidatePlanSkip := skipReason == "plan_admission:no_candidates" || skipReason == "plan_admission:too_few_generations"
			if atomicValueString(&db.vlogGenerationLeafPackLastSkipReason) == "" || skipReason != "" {
				db.vlogGenerationLeafPackSkips.Add(1)
				// Explicit checkpoints disable codec-upgrade planning and use
				// checkpoint-specific budgets, so keep their no-op skip reasons
				// and outcomes out of periodic retry state.
				if adaptiveDebtBackoff {
					db.storeVlogGenerationLeafPackLastSkipReason(skipReason)
				}
			}
			isCodecHiddenSkip := isNoCandidatePlanSkip || (strings.HasPrefix(skipReason, "selection:") && !isOversizeSelectionSkip)
			sealedGenerations, sealedBytes, hasSealedDebt := db.privateCOWLeafPackSealedDebt()
			preserveCodecUpgradeDrain := isCodecHiddenSkip &&
				!allowCodecUpgrade && db.privateCOWLeafPackTargetCodecIsZSTD() &&
				hasSealedDebt && sealedGenerations > 0
			belowNumericDebt := sealedGenerations < privateCOWLeafPackDebtGenerations && sealedBytes < privateCOWLeafPackDebtBytes
			if adaptiveDebtBackoff {
				if isNoCandidatePlanSkip {
					db.setPrivateCOWLeafPackLastAttemptOutcome(privateCOWLeafPackOutcomeNoCandidates)
				} else if preserveCodecUpgradeDrain {
					db.setPrivateCOWLeafPackLastAttemptOutcome(privateCOWLeafPackOutcomeUnknown)
				} else {
					db.setPrivateCOWLeafPackLastAttemptOutcome(privateCOWLeafPackOutcomeBackoff)
				}
			}
			db.clearPrivateCOWLeafPackEmergencyDebtNegProbe()
			if adaptiveDebtBackoff {
				db.setPrivateCOWLeafPackCodecUpgradeDeferred(preserveCodecUpgradeDrain && belowNumericDebt, sealedGenerations, sealedBytes)
			} else if preserveCodecUpgradeDrain && belowNumericDebt {
				db.setPrivateCOWLeafPackCodecUpgradeDeferred(true, sealedGenerations, sealedBytes)
			}
			if adaptiveDebtBackoff {
				if isOversizeSelectionSkip {
					steppedDown = db.stepDownPrivateCOWLeafPackDebtTimeout()
				} else if isNoCandidatePlanSkip && !preserveCodecUpgradeDrain {
					db.resetPrivateCOWLeafPackDebtTimeout()
				}
			}
			if !steppedDown && !preserveCodecUpgradeDrain {
				db.vlogCodecUpgrade.leafPackDrainPending.Store(false)
			}
		} else {
			if packDebtDeadline {
				db.setPrivateCOWLeafPackLastAttemptOutcome(privateCOWLeafPackOutcomeFastRetry)
			} else {
				db.setPrivateCOWLeafPackLastAttemptOutcome(privateCOWLeafPackOutcomeUnknown)
			}
			db.clearPrivateCOWLeafPackEmergencyDebtNegProbe()
		}
	} else {
		madeProgress = true
		db.setPrivateCOWLeafPackLastAttemptOutcome(privateCOWLeafPackOutcomeProductive)
		db.clearPrivateCOWLeafPackEmergencyDebtNegProbe()
		if adaptiveDebtBackoff && !packTimedOut {
			db.resetPrivateCOWLeafPackDebtTimeout()
		}
		db.resetLeafCodecUpgradeConverged()
		db.storeVlogGenerationLeafPackLastSkipReason("")
		db.vlogCodecUpgrade.leafPackDrainPending.Store(len(stats.Plan.Candidates) > len(stats.Selection.GenerationIDs))
	}
	gcCtx := ctx
	gcFallbackTimeout := timeout
	var gcCancel context.CancelFunc
	if packTimedOut || ctx.Err() != nil {
		if parentCtx == nil || parentCtx.Err() == nil {
			gcFallbackTimeout = db.privateCOWLeafGCFallbackTimeoutDuration()
			gcCtx, gcCancel = db.leafGenerationPackMaintenanceContext(gcFallbackTimeout)
			defer gcCancel()
			if parentCtx != nil && parentCtx.Done() != nil {
				stopGC := context.AfterFunc(parentCtx, gcCancel)
				defer stopGC()
			}
		}
	}
	// A previous slice may have adopted an accepted pack and then timed out or
	// returned a finalization error before converging its recovery slot. Retry
	// that lawful work even if this plan is a no-op, using the existing backend
	// predicate and this slice's captured applied endpoint. No extra timeout,
	// pending owner or logical coverage is created. Mutable suffixes survive;
	// newer frozen suffixes defer to their own checkpoint as before.
	if db.externalCommandWAL {
		if err := db.refreshCOWAutomaticCheckpointFallback(gcCtx, through); err != nil {
			return true, packPublished, db.privateCOWLeafMaintenanceError(err)
		}
	} else if packPublished {
		if _, err := db.refreshNoWALPrivateCOWLeafPackFallback(gcCtx, through, true); err != nil {
			return true, packPublished, db.privateCOWLeafMaintenanceError(err)
		}
	}
	// Even a no-op pack plan reaches GC: a later checkpoint may have released
	// the fallback/pin that prevented an earlier retirement.
	// No forced reclaim: both recoverable roots and historical reader pins still
	// govern deletion. BytesDeleted is logical retirement, not proved unlink.
	if gc, ok := db.backend.(backendLeafGenerationGCRunner); ok && !envBool(envDisableVlogGenerationGC) && gcCtx.Err() == nil && !db.closing.Load() {
		runGCOnce := func() (backenddb.LeafGenerationGCStats, error) {
			gcStats, gcErr := gc.LeafGenerationGC(gcCtx, db.leafGenerationGCOptions())
			db.vlogGenerationLeafPackGCRuns.Add(1)
			if gcStats.GenerationsEligible > 0 {
				db.vlogGenerationLeafPackGCEligibleGenerations.Add(uint64(gcStats.GenerationsEligible))
			}
			db.vlogGenerationLeafPackGCLastEligibleGenerations.Store(int64(gcStats.GenerationsEligible))
			if gcStats.GenerationsDeleted > 0 {
				madeProgress = true
				db.vlogGenerationLeafPackGCDeletedGenerations.Add(uint64(gcStats.GenerationsDeleted))
			}
			if gcStats.FilesDeleted > 0 {
				db.vlogGenerationLeafPackGCDeletedFiles.Add(uint64(gcStats.FilesDeleted))
			}
			if gcStats.BytesDeleted > 0 {
				db.vlogGenerationLeafPackGCDeletedBytes.Add(uint64(gcStats.BytesDeleted))
			}
			db.vlogGenerationLeafPackGCLastDeletedGenerations.Store(int64(gcStats.GenerationsDeleted))
			db.vlogGenerationLeafPackGCLastDeletedFiles.Store(int64(gcStats.FilesDeleted))
			db.vlogGenerationLeafPackGCLastDeletedBytes.Store(gcStats.BytesDeleted)
			return gcStats, gcErr
		}
		gcStats, gcErr := runGCOnce()
		// GC can publish a manifest view even when it returns a later error.
		if err := db.adoptPrivateCOWLeafBasis(original); err != nil {
			return true, packPublished, errors.Join(gcErr, err)
		}
		// In NoWAL private-COW mode, a no-op pack pass (e.g. 100%-dead sealed
		// generations awaiting whole-generation GC) can leave generations
		// retiring solely behind the alternate durable meta slot. Converge that
		// fallback slot once per distinct root pair and re-run GC so dead
		// generations reclaim immediately without waiting for another write.
		totalDeletedGens := gcStats.GenerationsDeleted
		totalDeletedFiles := gcStats.FilesDeleted
		totalDeletedBytes := gcStats.BytesDeleted
		if !db.externalCommandWAL && !packPublished && gcErr == nil && gcStats.GenerationsRetiring > 0 && gcCtx.Err() == nil && !db.closing.Load() {
			converged, fbErr := db.refreshNoWALPrivateCOWLeafPackFallback(gcCtx, through, false)
			if fbErr != nil {
				return true, packPublished || totalDeletedGens > 0, db.privateCOWLeafMaintenanceError(fbErr)
			}
			if converged && gcCtx.Err() == nil && !db.closing.Load() {
				gcStats2, gcErr2 := runGCOnce()
				totalDeletedGens += gcStats2.GenerationsDeleted
				totalDeletedFiles += gcStats2.FilesDeleted
				totalDeletedBytes += gcStats2.BytesDeleted
				db.vlogGenerationLeafPackGCLastDeletedGenerations.Store(int64(totalDeletedGens))
				db.vlogGenerationLeafPackGCLastDeletedFiles.Store(int64(totalDeletedFiles))
				db.vlogGenerationLeafPackGCLastDeletedBytes.Store(totalDeletedBytes)
				gcStats, gcErr = gcStats2, gcErr2
				if err := db.adoptPrivateCOWLeafBasis(original); err != nil {
					return true, packPublished || totalDeletedGens > 0, errors.Join(gcErr, err)
				}
			}
		}
		// Adopting the post-GC basis releases the previous COW basis snapshot
		// and synchronously unlinks newly unpinned zombie segments. Prune any
		// already-Deleted manifest records whose files are now gone from disk
		// without re-running a full index reachability scan.
		if gcErr == nil && (gcStats.GenerationsEligible > 0 || gcStats.BytesDeleted > 0) && gcCtx.Err() == nil && !db.closing.Load() {
			if pruner, ok := db.backend.(backendLeafGenerationDeletedPruner); ok {
				prunedGens, prunedFiles, pruneErr := pruner.PruneDeletedLeafGenerations()
				if prunedGens > 0 {
					madeProgress = true
					db.vlogGenerationLeafPackGCDeletedGenerations.Add(uint64(prunedGens))
					db.vlogGenerationLeafPackGCLastDeletedGenerations.Store(int64(totalDeletedGens + prunedGens))
					totalDeletedGens += prunedGens
				}
				if prunedFiles > 0 {
					db.vlogGenerationLeafPackGCDeletedFiles.Add(uint64(prunedFiles))
					db.vlogGenerationLeafPackGCLastDeletedFiles.Store(int64(totalDeletedFiles + prunedFiles))
					totalDeletedFiles += prunedFiles
				}
				if prunedGens > 0 || prunedFiles > 0 || pruneErr != nil {
					if err := db.adoptPrivateCOWLeafBasis(original); err != nil {
						return true, packPublished || totalDeletedGens > 0 || totalDeletedFiles > 0, errors.Join(pruneErr, err)
					}
				}
				if pruneErr != nil {
					gcErr = pruneErr
				}
			}
		}
		sliceCapped := packTimedOut || (packPublished && (len(stats.Selection.GenerationIDs) >= maxGenerations || stats.Selection.BytesToCopy >= maxCopyBytes/2))
		gcErr = db.privateCOWLeafMaintenanceError(gcErr)
		if db.cow.refreshRequired.Load() {
			db.vlogGenerationLeafPackLastAttemptErrored.Store(true)
			return true, sliceCapped, gcErr
		}
		if errors.Is(gcErr, context.Canceled) || errors.Is(gcErr, context.DeadlineExceeded) || errors.Is(gcErr, backenddb.ErrLeafGenerationMaintenanceLimit) {
			db.reportPrivateCOWLeafGCTimeout("pack_followup", gcFallbackTimeout, gcErr)
			handledFailure = true
			db.vlogGenerationLeafPackLastAttemptErrored.Store(true)
			return true, sliceCapped, nil
		}
		if gcErr != nil {
			return true, sliceCapped, gcErr
		}
		if adaptiveDebtBackoff || madeProgress || (packTimedOut && !packDebtDeadline) {
			db.vlogGenerationLeafPackLastAttemptErrored.Store(packTimedOut && !packDebtDeadline)
		}
		return true, sliceCapped, nil
	}
	sliceCapped := packTimedOut || (packPublished && (len(stats.Selection.GenerationIDs) >= maxGenerations || stats.Selection.BytesToCopy >= maxCopyBytes/2))
	if gcCtx.Err() != nil {
		handledFailure = true
		db.vlogGenerationLeafPackLastAttemptErrored.Store(true)
		return true, sliceCapped, nil
	}
	if adaptiveDebtBackoff || madeProgress || (packTimedOut && !packDebtDeadline) {
		db.vlogGenerationLeafPackLastAttemptErrored.Store(packTimedOut && !packDebtDeadline)
	}
	return true, sliceCapped, nil
}

// Caller holds flushMu, not maintenanceActive or writerMu. The actual snapshot
// and its admitted resources come from the original backend. Nil coverage is
// essential: this physical maintenance cannot consume any logical COW source.
func (db *DB) adoptPrivateCOWLeafBasis(original backenddb.StateToken) error {
	return db.adoptPrivateCOWLeafBasisWithTransition(original, backenddb.LeafGenerationPackTransition{})
}

func (db *DB) adoptPrivateCOWLeafBasisWithTransition(original backenddb.StateToken, transition backenddb.LeafGenerationPackTransition) error {
	// A declined/failed pre-publication operation needs no new cut or credit.
	current, live := db.backend.(backendStateTokenReader).StateToken()
	cut := db.cow.retainCut()
	if cut == nil {
		return backenddb.ErrClosed
	}
	prior, priorLive := cut.basis.snapshot.StateToken()
	releaseErr := db.cow.releaseCut(cut)
	if releaseErr != nil {
		db.cow.refreshRequired.Store(true)
		db.poisonNativeHandoff(releaseErr)
		return releaseErr
	}
	if live && priorLive && current == prior {
		return nil
	}
	basis, err := db.cow.captureBackendBasis(db.backend.(backendSnapshotProvider))
	if err == nil {
		defer db.releaseCOWBasisOnUnwind(&basis)
		next, ok := basis.snapshot.StateToken()
		if !ok || next.AppliedCommandLSN != original.AppliedCommandLSN || next.MaxEntryRevision != original.MaxEntryRevision {
			err = fmt.Errorf("private COW leaf maintenance changed logical frontier: %w", backenddb.ErrRootPublicationBasisMismatch)
		}
		if err == nil {
			var old *cowReadCut
			old, err = db.installCOWBasisWithLeafPack(basis, transition, db.cow.budget.Limits().MaxSources, false)
			if old != nil {
				err = joinCOWCleanupError(err, old.drain())
			}
		}
		err = joinCOWCleanupError(err, basis.release())
		basis = nil
	}
	if err == nil && db.valueLogReader != nil {
		err = db.valueLogReader.Refresh()
	}
	if err != nil {
		db.cow.refreshRequired.Store(true)
		db.poisonNativeHandoff(err)
		return backendMaintenanceError("private COW leaf basis adoption", err)
	}
	db.cow.refreshRequired.Store(false)
	return nil
}

// refreshNoWALPrivateCOWLeafPackFallback converges the alternate durable meta
// slot for NoWAL private-COW stores after leaf-generation pack or when dead
// generations are retiring behind the fallback slot. Like
// refreshCOWAutomaticCheckpointFallback, it runs under flushMu while mutable
// suffixes remain admitted and untouched.
func (db *DB) refreshNoWALPrivateCOWLeafPackFallback(ctx context.Context, through rootpublication.SealedPrefix, forceAfterPack bool) (converged bool, retErr error) {
	c := db.cow
	cut := c.retainCut()
	defer func() { retErr = joinCOWCleanupError(retErr, c.releaseCut(cut)) }()
	if cut == nil || c.prefix == nil {
		return false, backenddb.ErrClosed
	}
	basis, live := cut.basis.snapshot.StateToken()
	if !live {
		return false, backenddb.ErrClosed
	}
	if len(cut.frozen) != 0 ||
		cut.basis.logicalSeq != through.LogicalSequence || basis.AppliedCommandLSN != 0 ||
		cut.frozenCommandLSN != 0 ||
		(!forceAfterPack && cut.frozenLogicalSeq != through.LogicalSequence) ||
		(forceAfterPack && cut.frozenLogicalSeq > through.LogicalSequence) {
		return false, nil
	}
	if !forceAfterPack &&
		basis.RootPageID == db.vlogGenerationNoWALFallbackConvergedRootPageID.Load() &&
		basis.SystemRootPageID == db.vlogGenerationNoWALFallbackConvergedSystemRootPageID.Load() {
		return false, nil
	}
	if err := c.prefix.WaitAccepted(ctx, through); err != nil {
		return false, err
	}
	if c.prefix.LogicalFrontiers().S != through {
		return false, nil
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	err := db.flushCOWFrozenCutForFallback(true, nil, cut, true)
	cut = nil // flushCOWFrozenCutForFallback consumes this exact retained cut
	if err != nil {
		return false, err
	}
	db.vlogGenerationNoWALFallbackConvergedRootPageID.Store(basis.RootPageID)
	db.vlogGenerationNoWALFallbackConvergedSystemRootPageID.Store(basis.SystemRootPageID)
	return true, nil
}

// A late backend publication error may already have poisoned its original
// owner. Do not clear that uncertainty merely because a snapshot could be read.
func (db *DB) privateCOWLeafMaintenanceError(err error) error {
	if err == nil {
		return nil
	}
	if ready, ok := db.backend.(interface{ CheckStorageMaintenanceReady() error }); ok {
		if cause := ready.CheckStorageMaintenanceReady(); cause != nil {
			db.cow.refreshRequired.Store(true)
			db.poisonNativeHandoff(cause)
			return errors.Join(err, cause)
		}
	}
	return err
}
