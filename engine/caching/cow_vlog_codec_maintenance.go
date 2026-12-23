package caching

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/compresspolicy"
	"treedb.dev/internal/rootpublication"
	"treedb.dev/internal/transactionowner"
)

const (
	envVlogCodecUpgradeIntervalMillis   = "TREEDB_VLOG_CODEC_UPGRADE_INTERVAL_MS"
	envVlogCodecUpgradeWriteQuietMillis = "TREEDB_VLOG_CODEC_UPGRADE_WRITE_QUIET_MS"
	envVlogCodecUpgradeReadQuietMillis  = "TREEDB_VLOG_CODEC_UPGRADE_READ_QUIET_MS"
	envVlogCodecUpgradeMinActiveBytes   = "TREEDB_VLOG_CODEC_UPGRADE_MIN_ACTIVE_BYTES"

	privateCOWVlogCodecUpgradeDefaultInterval       = 2 * time.Second
	privateCOWVlogCodecUpgradeMaxBackoff            = 30 * time.Second
	privateCOWVlogCodecUpgradeDefaultWriteQuiet     = 2 * time.Second
	privateCOWVlogCodecUpgradeDefaultReadQuiet      = 500 * time.Millisecond
	privateCOWVlogCodecUpgradeDefaultMinActiveBytes = 1 << 20
	privateCOWVlogCodecUpgradeSliceTimeout          = 5 * time.Second
	privateCOWVlogCodecUpgradeMaxCopiedBytes        = 16 << 20
	privateCOWVlogCodecUpgradeBatchSize             = 256
	privateCOWVlogCodecUpgradePollInterval          = 3 * time.Millisecond
)

type vlogCodecUpgradeState struct {
	mu                      sync.Mutex
	lastAttemptAt           time.Time
	backoffUntil            time.Time
	backoffStreak           uint64
	lastAttemptCommitSeq    uint64
	lastConvergedCommitSeq  uint64
	hasConvergedLatch       bool
	fallbackConvergePending bool
	gcPending               bool

	attempts                      atomic.Uint64
	runs                          atomic.Uint64
	canceledFGResume              atomic.Uint64
	segmentsSealed                atomic.Uint64
	segmentsUpgraded              atomic.Uint64
	segmentsSkippedPareto         atomic.Uint64
	segmentsSkippedIncompressible atomic.Uint64
	leafSkippedPareto             atomic.Uint64
	leafSkippedIncompressible     atomic.Uint64
	bytesCopied                   atomic.Uint64
	bytesReclaimed                atomic.Uint64
	gcSegmentsDeleted             atomic.Uint64
	backoffStreakAtom             atomic.Uint64
	lastSkipReason                atomic.Value // string (scheduler diagnostics, unbounded)
	lastDecision                  atomic.Value // *compresspolicy.BoundedDecisionCounters (atomic snapshot)

	leafCodecConvergedMu        sync.Mutex
	leafCodecConvergedCommitSeq uint64
	leafCodecConvergedLatch     bool
	leafPackDrainPending        atomic.Bool
}

type backendPrivateCOWValueLogRewriter interface {
	ValueLogRewriteOnlineForPrivateCOW(*transactionowner.Owner, context.Context, backenddb.ValueLogRewriteOnlineOptions) (backenddb.ValueLogRewriteStats, error)
}

type backendBulkIngestStatus interface {
	BulkIngestActive() bool
}

func envDurationMillisWithZeroDefault(key string, fallback time.Duration) time.Duration {
	raw, ok := os.LookupEnv(key)
	if !ok {
		return fallback
	}
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return fallback
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || v < 0 {
		return fallback
	}
	return time.Duration(v) * time.Millisecond
}

func envInt64WithZeroDefault(key string, fallback int64) int64 {
	raw, ok := os.LookupEnv(key)
	if !ok {
		return fallback
	}
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return fallback
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || v < 0 {
		return fallback
	}
	return v
}

func privateCOWVlogCodecUpgradeInterval() time.Duration {
	return envDurationMillisWithZeroDefault(envVlogCodecUpgradeIntervalMillis, privateCOWVlogCodecUpgradeDefaultInterval)
}

func privateCOWVlogCodecUpgradeWriteQuiet() time.Duration {
	return envDurationMillisWithZeroDefault(envVlogCodecUpgradeWriteQuietMillis, privateCOWVlogCodecUpgradeDefaultWriteQuiet)
}

func privateCOWVlogCodecUpgradeReadQuiet() time.Duration {
	return envDurationMillisWithZeroDefault(envVlogCodecUpgradeReadQuietMillis, privateCOWVlogCodecUpgradeDefaultReadQuiet)
}

func privateCOWVlogCodecUpgradeMinActiveBytes() int64 {
	return envInt64WithZeroDefault(envVlogCodecUpgradeMinActiveBytes, privateCOWVlogCodecUpgradeDefaultMinActiveBytes)
}

// HotBlockCodecMinLZEnabled reports whether tiered hot MinLZ -> ZSTD value-log
// compression is active for this cached DB.
func (db *DB) HotBlockCodecMinLZEnabled() bool {
	if db == nil {
		return false
	}
	intent := db.compressPolicyIntent(compresspolicy.TierGen0HotValue, db.valueLogBlockCodec)
	return compresspolicy.AllowsGen1CodecUpgrade(intent)
}

func (db *DB) privateCOWValueLogCodecUpgradeEnabled() bool {
	if db == nil || db.cow == nil || db.cow.txnOwner == nil ||
		!db.HotBlockCodecMinLZEnabled() ||
		db.disablePrivateCOWLeafPack ||
		envBool(envDisableVlogGenerationLoop) ||
		envBool(envDisableVlogGenerationRewrite) {
		return false
	}
	if _, ok := db.backend.(backendValueLogRewritePlanner); !ok {
		return false
	}
	if _, ok := db.backend.(backendPrivateCOWValueLogRewriter); !ok {
		return false
	}
	if _, ok := db.backend.(backendValueLogGCer); !ok {
		return false
	}
	if _, ok := db.backend.(backendStateTokenReader); !ok {
		return false
	}
	if _, ok := db.backend.(valueLogSetRefresher); !ok {
		return false
	}
	return true
}

func (db *DB) observeVlogCodecUpgradeSkip(reason string) {
	if db == nil {
		return
	}
	db.vlogCodecUpgrade.lastSkipReason.Store(reason)
}

func rewriteEffectiveIntentLabel(intent compresspolicy.Intent) string {
	switch intent.Goal {
	case compresspolicy.GoalReadLatency:
		return "value_vlog:throughput_hot"
	case compresspolicy.GoalWriteSpeed:
		if intent.Tier == compresspolicy.TierGen0HotValue || intent.Tier == compresspolicy.TierGen0HotLeaf || intent.Override.DisableGenerational {
			return "value_vlog:throughput_hot"
		}
		return "value_vlog:balanced"
	case compresspolicy.GoalStorageDense:
		return "value_vlog:net_bytes_cold"
	default:
		switch intent.Tier {
		case compresspolicy.TierColdCompact, compresspolicy.TierGen1WarmRewrite:
			return "value_vlog:net_bytes_cold"
		default:
			return "value_vlog:balanced"
		}
	}
}

func (db *DB) recordVlogCodecUpgradeDecisionCounters(c compresspolicy.BoundedDecisionCounters) {
	if db == nil {
		return
	}
	snap := c
	if snap.RequestedIntent == "" {
		snap.RequestedIntent = db.compressPolicyIntent(compresspolicy.TierGen1WarmRewrite, db.valueLogBlockCodec).Goal.String()
	}
	if snap.EffectiveIntent == "" {
		snap.EffectiveIntent = rewriteEffectiveIntentLabel(db.compressPolicyIntent(compresspolicy.TierGen1WarmRewrite, db.valueLogBlockCodec))
	}
	if snap.WinnerCodec == "" {
		snap.WinnerCodec = "raw"
	}
	if snap.SkipReason == "" {
		snap.SkipReason = "none"
	}
	db.vlogCodecUpgrade.lastDecision.Store(&snap)
}

func (db *DB) recordVlogCodecUpgradeBackoff(now time.Time, commitSeq uint64, reason string) {
	if db == nil {
		return
	}
	base := privateCOWVlogCodecUpgradeInterval()
	if base <= 0 {
		base = privateCOWVlogCodecUpgradeDefaultInterval
	}
	db.vlogCodecUpgrade.mu.Lock()
	db.vlogCodecUpgrade.lastAttemptAt = now
	db.vlogCodecUpgrade.lastAttemptCommitSeq = commitSeq
	db.vlogCodecUpgrade.hasConvergedLatch = false
	streak := db.vlogCodecUpgrade.backoffStreak + 1
	db.vlogCodecUpgrade.backoffStreak = streak
	shift := streak
	if shift > 5 {
		shift = 5
	}
	delay := base << shift
	if delay > privateCOWVlogCodecUpgradeMaxBackoff {
		delay = privateCOWVlogCodecUpgradeMaxBackoff
	}
	db.vlogCodecUpgrade.backoffUntil = now.Add(delay)
	db.vlogCodecUpgrade.mu.Unlock()
	db.vlogCodecUpgrade.backoffStreakAtom.Store(streak)
	db.observeVlogCodecUpgradeSkip(reason)
}

func (db *DB) resetVlogCodecUpgradeBackoff(now time.Time, commitSeq uint64) {
	if db == nil {
		return
	}
	db.vlogCodecUpgrade.mu.Lock()
	db.vlogCodecUpgrade.lastAttemptAt = now
	db.vlogCodecUpgrade.lastAttemptCommitSeq = commitSeq
	db.vlogCodecUpgrade.backoffStreak = 0
	db.vlogCodecUpgrade.backoffUntil = time.Time{}
	db.vlogCodecUpgrade.hasConvergedLatch = false
	db.vlogCodecUpgrade.mu.Unlock()
	db.vlogCodecUpgrade.backoffStreakAtom.Store(0)
	db.observeVlogCodecUpgradeSkip("")
}

func (db *DB) latchVlogCodecUpgradeConverged(now time.Time, commitSeq uint64) {
	if db == nil {
		return
	}
	db.vlogCodecUpgrade.mu.Lock()
	db.vlogCodecUpgrade.lastAttemptAt = now
	db.vlogCodecUpgrade.lastAttemptCommitSeq = commitSeq
	db.vlogCodecUpgrade.lastConvergedCommitSeq = commitSeq
	db.vlogCodecUpgrade.hasConvergedLatch = true
	db.vlogCodecUpgrade.backoffStreak = 0
	db.vlogCodecUpgrade.backoffUntil = time.Time{}
	db.vlogCodecUpgrade.mu.Unlock()
	db.vlogCodecUpgrade.backoffStreakAtom.Store(0)
	db.observeVlogCodecUpgradeSkip("converged")
}

func (db *DB) isLeafCodecUpgradeConverged(commitSeq uint64) bool {
	if db == nil {
		return false
	}
	db.vlogCodecUpgrade.leafCodecConvergedMu.Lock()
	defer db.vlogCodecUpgrade.leafCodecConvergedMu.Unlock()
	if !db.vlogCodecUpgrade.leafCodecConvergedLatch {
		return false
	}
	if commitSeq != db.vlogCodecUpgrade.leafCodecConvergedCommitSeq {
		db.vlogCodecUpgrade.leafCodecConvergedLatch = false
		return false
	}
	return true
}

func (db *DB) latchLeafCodecUpgradeConverged(commitSeq uint64) {
	if db == nil {
		return
	}
	db.vlogCodecUpgrade.leafCodecConvergedMu.Lock()
	db.vlogCodecUpgrade.leafCodecConvergedCommitSeq = commitSeq
	db.vlogCodecUpgrade.leafCodecConvergedLatch = true
	db.vlogCodecUpgrade.leafCodecConvergedMu.Unlock()
}

func (db *DB) resetLeafCodecUpgradeConverged() {
	if db == nil {
		return
	}
	db.vlogCodecUpgrade.leafCodecConvergedMu.Lock()
	db.vlogCodecUpgrade.leafCodecConvergedLatch = false
	db.vlogCodecUpgrade.leafCodecConvergedMu.Unlock()
}

func (db *DB) shouldRunPeriodicPrivateCOWValueLogCodecUpgrade(now time.Time) (bool, string) {
	if !db.privateCOWValueLogCodecUpgradeEnabled() {
		return false, "disabled"
	}
	if db.closing.Load() {
		return false, "closing"
	}
	if db.maintenanceActive.Load() {
		return false, "maintenance_active"
	}
	if db.checkpointing.Load() {
		return false, "checkpointing"
	}
	if db.cowHasPendingFrozenCut() {
		return false, "pending_frozen_cut"
	}
	if db.suppressBackgroundVlogGenerationForMaintenancePhase() {
		return false, "maintenance_phase"
	}
	if db.coalesceDeferredVectorBuildVlogMaintenance() {
		return false, "deferred_vector_build"
	}
	if db.vlogGenerationMaintenanceActive.Load() {
		return false, "vlog_maintenance_active"
	}
	if paused, _ := vlogGenerationMaintenancePausedByFile(); paused {
		db.vlogGenerationMaintenanceSkipPauseFile.Add(1)
		return false, "pause_file"
	}
	if bulk, ok := db.backend.(backendBulkIngestStatus); ok && bulk.BulkIngestActive() {
		return false, "bulk_ingest"
	}
	if db.activeForegroundIterators.Load() > 0 {
		return false, "foreground_iterators"
	}
	if writeQuiet := privateCOWVlogCodecUpgradeWriteQuiet(); writeQuiet > 0 && !db.foregroundWriteQuietFor(now, writeQuiet) {
		return false, "write_burst"
	}
	if readQuiet := privateCOWVlogCodecUpgradeReadQuiet(); readQuiet > 0 && !db.foregroundReadQuietFor(now, readQuiet) {
		return false, "read_burst"
	}

	current, live := db.backend.(backendStateTokenReader).StateToken()
	db.vlogCodecUpgrade.mu.Lock()
	if live && db.vlogCodecUpgrade.hasConvergedLatch &&
		!db.vlogCodecUpgrade.fallbackConvergePending &&
		!db.vlogCodecUpgrade.gcPending {
		if current.CommitSeq == db.vlogCodecUpgrade.lastConvergedCommitSeq {
			db.vlogCodecUpgrade.mu.Unlock()
			return false, "converged"
		}
		db.vlogCodecUpgrade.hasConvergedLatch = false
		db.vlogCodecUpgrade.backoffStreak = 0
		db.vlogCodecUpgrade.backoffUntil = time.Time{}
		db.vlogCodecUpgrade.backoffStreakAtom.Store(0)
	}
	if live && db.vlogCodecUpgrade.backoffStreak > 0 && current.CommitSeq != db.vlogCodecUpgrade.lastAttemptCommitSeq {
		db.vlogCodecUpgrade.backoffStreak = 0
		db.vlogCodecUpgrade.backoffUntil = time.Time{}
		db.vlogCodecUpgrade.backoffStreakAtom.Store(0)
	}
	if !db.vlogCodecUpgrade.backoffUntil.IsZero() && now.Before(db.vlogCodecUpgrade.backoffUntil) {
		db.vlogCodecUpgrade.mu.Unlock()
		return false, "backoff"
	}
	if interval := privateCOWVlogCodecUpgradeInterval(); interval > 0 &&
		!db.vlogCodecUpgrade.lastAttemptAt.IsZero() &&
		now.Sub(db.vlogCodecUpgrade.lastAttemptAt) < interval {
		db.vlogCodecUpgrade.mu.Unlock()
		return false, "min_interval"
	}
	db.vlogCodecUpgrade.mu.Unlock()

	if db.vlogGenerationRewriteBudgetEnabled() {
		db.vlogGenerationAccrueRewriteBudget(now)
		if db.vlogGenerationRewriteBudgetTokensBytes.Load() <= 0 {
			return false, "rewrite_budget"
		}
	}
	return true, ""
}

func (db *DB) foregroundActivityResumeContext(lastActivity int64, timeout time.Duration) (context.Context, context.CancelFunc, *atomic.Bool) {
	var (
		ctx    context.Context
		cancel context.CancelFunc
	)
	if timeout > 0 {
		ctx, cancel = context.WithTimeout(context.Background(), timeout)
	} else {
		ctx, cancel = context.WithCancel(context.Background())
	}
	resumed := &atomic.Bool{}
	if db == nil {
		return ctx, cancel, resumed
	}
	if db.closing.Load() {
		cancel()
		return ctx, cancel, resumed
	}
	if db.foregroundActivityResumedSince(lastActivity) {
		resumed.Store(true)
		cancel()
		return ctx, cancel, resumed
	}
	go func() {
		ticker := time.NewTicker(privateCOWVlogCodecUpgradePollInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-db.closeCh:
				cancel()
				return
			case <-ticker.C:
				if db.foregroundActivityResumedSince(lastActivity) {
					resumed.Store(true)
					cancel()
					return
				}
			}
		}
	}()
	return ctx, cancel, resumed
}

func (db *DB) consumeVlogGenerationRewriteBudget(bytes int64) {
	if db == nil || bytes <= 0 || !db.vlogGenerationRewriteBudgetEnabled() {
		return
	}
	for {
		cur := db.vlogGenerationRewriteBudgetTokensBytes.Load()
		next := cur - bytes
		if next < 0 {
			next = 0
		}
		if db.vlogGenerationRewriteBudgetTokensBytes.CompareAndSwap(cur, next) {
			return
		}
	}
}

func firstCodecUpgradeSegment(plan backenddb.ValueLogRewritePlan) (uint32, bool) {
	for _, seg := range plan.SelectedSegments {
		if seg.CodecUpgradeEligible && seg.FileID != 0 {
			return seg.FileID, true
		}
	}
	if plan.CodecUpgradeSegments > 0 && len(plan.SourceFileIDs) > 0 {
		return plan.SourceFileIDs[0], true
	}
	return 0, false
}

// findOneActiveSuboptimalValueLogLaneOffLock scans active and unopened reopened
// ordinary value-log lanes off-lock (never holding l.vlogMu across disk reads)
// and returns at most one candidate whose segment size >= minActiveBytes
// contains non-dict frames encoded with a codec suboptimal for intent AND
// currently rewritable by engine/db's ValueLogRewritePlan (currently MinLZ;
// #1187 CP9a tracks wiring LZ4/Snappy into ValueLogRewritePlan).
func (db *DB) findOneActiveSuboptimalValueLogLaneOffLock(ctx context.Context, minActiveBytes int64, intent compresspolicy.Intent) (minLZLaneCandidate, bool, error) {
	if db == nil || db.cow == nil {
		return minLZLaneCandidate{}, false, nil
	}
	targets := rewritableCodecUpgradeCodecs(suboptimalGen0CodecsForIntent(intent))
	if len(targets) == 0 {
		return minLZLaneCandidate{}, false, nil
	}
	for i := range db.lanes {
		cand, _, found, err := db.inspectLaneForBlockCodecsOffLock(ctx, &db.lanes[i], false, minActiveBytes, targets)
		if err != nil {
			return minLZLaneCandidate{}, false, err
		}
		if found {
			return cand, true, nil
		}
	}
	for _, l := range db.nativeRootValueLogAppendAuxLanesSnapshot() {
		cand, _, found, err := db.inspectLaneForBlockCodecsOffLock(ctx, l, true, minActiveBytes, targets)
		if err != nil {
			return minLZLaneCandidate{}, false, err
		}
		if found {
			return cand, true, nil
		}
	}
	return minLZLaneCandidate{}, false, nil
}

// sealCandidateActiveMinLZValueLogLaneFenced rotates one previously identified
// active or unopened reopened MinLZ lane under the COW maintenance writer fence
// (RunBackendMaintenanceIfCOWIdle), verifying cowHasNoUnflushedWritesLocked()
// and l.vlogPath == cand.expectedPath && l.vlogSeq == cand.expectedSeq before
// rotating +2 and dropping retain.
func (db *DB) sealCandidateActiveMinLZValueLogLaneFenced(ctx context.Context, cand minLZLaneCandidate) (sealed bool, clean bool, err error) {
	if db == nil || cand.l == nil || ctx.Err() != nil {
		return false, false, ctx.Err()
	}
	l := cand.l
	clean, err = db.RunBackendMaintenanceIfCOWIdle(func() error {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		if db.closing.Load() {
			return backenddb.ErrClosed
		}
		l.vlogMu.Lock()
		if l.vlogPath != cand.expectedPath || l.vlogSeq != cand.expectedSeq ||
			(cand.isSharedUnopened && !db.nativeRootValueLogSeqWrapped.Load() && uint32(l.vlogSeq) < db.nativeRootValueLogAppendSeq.Load()) {
			l.vlogMu.Unlock()
			return nil
		}
		if cand.expectedPath != "" && l.vlogRetainedPath == cand.expectedPath {
			l.vlogRetainedPath = ""
		}
		rotErr := db.rotateValueLogForCodecUpgradeMuHeld(l)
		l.vlogMu.Unlock()
		if rotErr != nil {
			return rotErr
		}
		if cand.inspectPath != "" && (cand.expectedPath == "" || cand.inspectPath == cand.expectedPath) {
			db.forgetValueLogRetain(cand.inspectPath)
		}
		sealed = true
		return nil
	})
	return sealed, clean, err
}

// runPrivateCOWValueLogCodecUpgradeSlice executes at most one bounded,
// foreground-preemptible MinLZ -> ZSTD value-log upgrade slice in three
// lock-order-safe phases (checkpointMu -> flushMu -> writeMu -> vlogMu):
//
//   - Phase A (microsecond seal, only when no sealed MinLZ segment exists):
//     off-lock scan for 1 active MinLZ lane + brief RunBackendMaintenanceIfCOWIdle
//     writer-fenced +2 rotation and retain drop.
//   - Phase B (~40-70ms bounded rewrite, NO maintenanceActive stall):
//     flushMu.TryLock() + ValueLogRewriteOnlineForPrivateCOW (1 segment, <=16 MiB)
//   - COW basis adoption + durable fallback slot convergence.
//   - Phase C (microsecond GC, only when Phase B rewrote/unreferenced a source):
//     outside flushMu, PruneRetainedValueLogsForMaintenanceContext + writer-fenced
//     RunBackendMaintenanceIfCOWIdle(ValueLogGC) + basis refresh so zombie MinLZ
//     files unlink immediately without TOCTOU risk against concurrent COW writers.
func (db *DB) runPrivateCOWValueLogCodecUpgradeSlice() (attempted bool, retErr error) {
	if !db.privateCOWValueLogCodecUpgradeEnabled() || db.closing.Load() || db.maintenanceActive.Load() ||
		db.suppressBackgroundVlogGenerationForMaintenancePhase() || db.coalesceDeferredVectorBuildVlogMaintenance() {
		return false, nil
	}
	if paused, _ := vlogGenerationMaintenancePausedByFile(); paused {
		db.vlogGenerationMaintenanceSkipPauseFile.Add(1)
		return false, nil
	}
	if !db.vlogGenerationMaintenanceActive.CompareAndSwap(false, true) {
		return false, nil
	}
	defer func() {
		db.vlogGenerationMaintenanceActive.Store(false)
		if db.checkpointCond != nil {
			db.checkpointMu.Lock()
			db.checkpointCond.Broadcast()
			db.checkpointMu.Unlock()
		}
	}()

	if db.closing.Load() || db.maintenanceActive.Load() || db.checkpointing.Load() ||
		db.suppressBackgroundVlogGenerationForMaintenancePhase() || db.cowHasPendingFrozenCut() {
		return false, nil
	}
	if bulk, ok := db.backend.(backendBulkIngestStatus); ok && bulk.BulkIngestActive() {
		db.observeVlogCodecUpgradeSkip("bulk_ingest")
		return false, nil
	}
	if db.activeForegroundIterators.Load() > 0 {
		db.observeVlogCodecUpgradeSkip("foreground_iterators")
		return false, nil
	}
	now := time.Now()
	if writeQuiet := privateCOWVlogCodecUpgradeWriteQuiet(); writeQuiet > 0 && !db.foregroundWriteQuietFor(now, writeQuiet) {
		db.observeVlogCodecUpgradeSkip("write_burst")
		return false, nil
	}
	if readQuiet := privateCOWVlogCodecUpgradeReadQuiet(); readQuiet > 0 && !db.foregroundReadQuietFor(now, readQuiet) {
		db.observeVlogCodecUpgradeSkip("read_burst")
		return false, nil
	}

	stateReader := db.backend.(backendStateTokenReader)
	initialToken, initialOK := stateReader.StateToken()
	if !initialOK {
		return false, backenddb.ErrClosed
	}

	db.vlogCodecUpgrade.attempts.Add(1)
	db.vlogCodecUpgrade.mu.Lock()
	db.vlogCodecUpgrade.lastAttemptAt = now
	db.vlogCodecUpgrade.lastAttemptCommitSeq = initialToken.CommitSeq
	db.vlogCodecUpgrade.mu.Unlock()

	lastActivity := db.lastForegroundActivityUnixNano()
	ctx, cancel, fgResumed := db.foregroundActivityResumeContext(lastActivity, privateCOWVlogCodecUpgradeSliceTimeout)
	defer cancel()

	planner := db.backend.(backendValueLogRewritePlanner)
	rewriter := db.backend.(backendPrivateCOWValueLogRewriter)
	gcer := db.backend.(backendValueLogGCer)
	refresher := db.backend.(valueLogSetRefresher)

	// If a prior slice rewrote pointers and was preempted before durable
	// fallback convergence or Phase C GC completed, finish those pending steps
	// first before planning new work.
	db.vlogCodecUpgrade.mu.Lock()
	pendingFallback := db.vlogCodecUpgrade.fallbackConvergePending
	pendingGC := db.vlogCodecUpgrade.gcPending
	db.vlogCodecUpgrade.mu.Unlock()
	if pendingFallback && ctx.Err() == nil && !db.closing.Load() {
		if !db.flushMu.TryLock() {
			db.observeVlogCodecUpgradeSkip("flush_mu_busy")
			return false, nil
		}
		var fbErr error
		ranFallback := false
		if !db.closing.Load() && !db.maintenanceActive.Load() && !db.checkpointing.Load() && !db.cowHasPendingFrozenCut() && ctx.Err() == nil {
			if err := db.completeCOWHandoff(); err != nil {
				fbErr = err
			} else if db.cow.refreshRequired.Load() {
				fbErr = backenddb.ErrRecoveryRequired
			} else {
				ranFallback = true
				fbErr = db.convergePrivateCOWVlogCodecFallbackLocked(ctx)
			}
		} else if ctx.Err() != nil {
			fbErr = ctx.Err()
		}
		db.flushMu.Unlock()
		if fbErr != nil {
			if fgResumed.Load() {
				db.vlogCodecUpgrade.canceledFGResume.Add(1)
				db.observeVlogCodecUpgradeSkip("fg_resume")
				return true, nil
			}
			if errors.Is(fbErr, context.Canceled) || errors.Is(fbErr, context.DeadlineExceeded) {
				db.recordVlogCodecUpgradeBackoff(time.Now(), initialToken.CommitSeq, fbErr.Error())
				return true, nil
			}
			db.recordVlogCodecUpgradeBackoff(time.Now(), initialToken.CommitSeq, fbErr.Error())
			return true, fbErr
		}
		if !ranFallback {
			return false, nil
		}
		if ctx.Err() == nil && !db.closing.Load() {
			db.vlogCodecUpgrade.mu.Lock()
			db.vlogCodecUpgrade.fallbackConvergePending = false
			db.vlogCodecUpgrade.mu.Unlock()
			pendingFallback = false
		}
	}
	if !pendingFallback && pendingGC && ctx.Err() == nil && !db.closing.Load() {
		_ = db.PruneRetainedValueLogsForMaintenanceContext(ctx)
		var gcStats backenddb.ValueLogGCStats
		var ranGC bool
		var gcErr error
		if ctx.Err() == nil && !db.closing.Load() {
			ranGC, gcErr = db.RunBackendMaintenanceIfCOWIdle(func() error {
				if ctxErr := ctx.Err(); ctxErr != nil {
					return ctxErr
				}
				var err error
				gcStats, err = gcer.ValueLogGC(ctx, backenddb.ValueLogGCOptions{
					ProtectedPaths: db.valueLogProtectedPaths(),
				})
				return err
			})
		}
		if gcStats.SegmentsDeleted > 0 {
			db.vlogCodecUpgrade.gcSegmentsDeleted.Add(uint64(gcStats.SegmentsDeleted))
		}
		if gcStats.BytesDeleted > 0 {
			db.vlogCodecUpgrade.bytesReclaimed.Add(uint64(gcStats.BytesDeleted))
		}
		if gcErr != nil {
			if fgResumed.Load() {
				db.vlogCodecUpgrade.canceledFGResume.Add(1)
				db.observeVlogCodecUpgradeSkip("fg_resume")
				return true, nil
			}
			if errors.Is(gcErr, context.Canceled) || errors.Is(gcErr, context.DeadlineExceeded) {
				db.recordVlogCodecUpgradeBackoff(time.Now(), initialToken.CommitSeq, gcErr.Error())
				return true, nil
			}
			db.recordVlogCodecUpgradeBackoff(time.Now(), initialToken.CommitSeq, gcErr.Error())
			return true, gcErr
		}
		if ranGC && ctx.Err() == nil {
			db.vlogCodecUpgrade.mu.Lock()
			db.vlogCodecUpgrade.gcPending = false
			db.vlogCodecUpgrade.mu.Unlock()
		}
		if fgResumed.Load() {
			db.vlogCodecUpgrade.canceledFGResume.Add(1)
			db.observeVlogCodecUpgradeSkip("fg_resume")
			return true, nil
		}
	}

	// Plan with MaxSourceSegments: 0 so higher-ranked stale ZSTD segments can
	// never hide a live MinLZ codec-upgrade candidate and cause a premature
	// convergence latch. Only apply RewriteMinSegmentAge when the caller
	// explicitly configured it (the 30s default is for churn-rewrite during
	// sustained ingest, whereas codec upgrade already gates on quiet windows).
	minSegmentAge := time.Duration(0)
	if db.valueLogRewriteMinSegmentAgeExplicit {
		minSegmentAge = db.valueLogRewriteMinSegmentAge
	}
	planOpts := func() backenddb.ValueLogRewriteOnlineOptions {
		return backenddb.ValueLogRewriteOnlineOptions{
			CodecUpgradeToZSTD: true,
			MaxSourceSegments:  0,
			MinSegmentAge:      minSegmentAge,
			ProtectedPaths:     db.valueLogInUsePaths(),
		}
	}

	plan, planErr := planner.ValueLogRewritePlan(ctx, planOpts())
	targetFileID, foundTarget := uint32(0), false
	if planErr == nil {
		targetFileID, foundTarget = firstCodecUpgradeSegment(plan)
	}

	// Phase A: if no sealed suboptimal segment exists yet, scan off-lock for at most
	// one active or unopened reopened lane with suboptimal Gen0 frames (MinLZ, LZ4,
	// Snappy) and seal it under a brief writer-fenced COW-idle check.
	warmIntent := db.compressPolicyIntent(compresspolicy.TierGen1WarmRewrite, db.valueLogBlockCodec)
	sealSkippedUnflushed := false
	sealSkippedLaneChanged := false
	sealedLane := false
	if planErr == nil && !foundTarget && ctx.Err() == nil {
		cand, foundCand, scanErr := db.findOneActiveSuboptimalValueLogLaneOffLock(ctx, privateCOWVlogCodecUpgradeMinActiveBytes(), warmIntent)
		if scanErr != nil {
			planErr = scanErr
		} else if foundCand && ctx.Err() == nil {
			sealed, clean, sealErr := db.sealCandidateActiveMinLZValueLogLaneFenced(ctx, cand)
			if sealErr != nil {
				planErr = sealErr
			} else if !clean {
				sealSkippedUnflushed = true
			} else if !sealed {
				sealSkippedLaneChanged = true
			} else {
				sealedLane = true
				db.vlogCodecUpgrade.segmentsSealed.Add(1)
				if refErr := refresher.RefreshValueLogSet(); refErr != nil {
					planErr = refErr
				} else if ctx.Err() == nil {
					plan, planErr = planner.ValueLogRewritePlan(ctx, planOpts())
					if planErr == nil {
						targetFileID, foundTarget = firstCodecUpgradeSegment(plan)
					}
				}
			}
		}
	}
	if planErr != nil {
		if fgResumed.Load() {
			db.vlogCodecUpgrade.canceledFGResume.Add(1)
			db.observeVlogCodecUpgradeSkip("fg_resume")
			return true, nil
		}
		if errors.Is(planErr, context.Canceled) || errors.Is(planErr, context.DeadlineExceeded) {
			db.recordVlogCodecUpgradeBackoff(time.Now(), initialToken.CommitSeq, planErr.Error())
			return true, nil
		}
		db.recordVlogCodecUpgradeBackoff(time.Now(), initialToken.CommitSeq, planErr.Error())
		return true, planErr
	}

	if !foundTarget {
		if fgResumed.Load() {
			db.vlogCodecUpgrade.canceledFGResume.Add(1)
			db.observeVlogCodecUpgradeSkip("fg_resume")
			return true, nil
		}
		if ctx.Err() == nil && !db.closing.Load() {
			if plan.CodecUpgradeSkippedPareto > 0 {
				db.vlogCodecUpgrade.segmentsSkippedPareto.Add(uint64(plan.CodecUpgradeSkippedPareto))
				warmIntent := db.compressPolicyIntent(compresspolicy.TierGen1WarmRewrite, db.valueLogBlockCodec)
				db.recordVlogCodecUpgradeDecisionCounters(compresspolicy.BoundedDecisionCounters{
					RequestedIntent: warmIntent.Goal.String(),
					EffectiveIntent: rewriteEffectiveIntentLabel(warmIntent),
					WinnerCodec:     "minlz",
					SkipReason:      "pareto_optimal",
					HoldoffActive:   false,
				})
			}
			if plan.CodecUpgradeSkippedIncompressible > 0 {
				db.vlogCodecUpgrade.segmentsSkippedIncompressible.Add(uint64(plan.CodecUpgradeSkippedIncompressible))
				warmIntent := db.compressPolicyIntent(compresspolicy.TierGen1WarmRewrite, db.valueLogBlockCodec)
				db.recordVlogCodecUpgradeDecisionCounters(compresspolicy.BoundedDecisionCounters{
					RequestedIntent: warmIntent.Goal.String(),
					EffectiveIntent: rewriteEffectiveIntentLabel(warmIntent),
					WinnerCodec:     "raw",
					SkipReason:      "incompressible",
					HoldoffActive:   true,
				})
			}
			if sealSkippedUnflushed {
				db.observeVlogCodecUpgradeSkip("unflushed_writes")
				return true, nil
			}
			if sealSkippedLaneChanged {
				db.observeVlogCodecUpgradeSkip("lane_changed")
				return true, nil
			}
			if plan.AgeBlockedSegments > 0 {
				db.observeVlogCodecUpgradeSkip("min_segment_age")
				return true, nil
			}
			db.vlogCodecUpgrade.mu.Lock()
			stillPending := db.vlogCodecUpgrade.fallbackConvergePending || db.vlogCodecUpgrade.gcPending
			db.vlogCodecUpgrade.mu.Unlock()
			if stillPending {
				db.observeVlogCodecUpgradeSkip("gc_pending")
				return true, nil
			}
			if sealedLane {
				// If the newly sealed segment was probe-skipped (Pareto-optimal
				// in MinLZ or incompressible) and no other active MinLZ lane
				// remains, converge immediately rather than spinning another slice.
				if plan.CodecUpgradeSkippedPareto > 0 || plan.CodecUpgradeSkippedIncompressible > 0 {
					_, hasMoreActive, scanErr := db.findOneActiveSuboptimalValueLogLaneOffLock(ctx, privateCOWVlogCodecUpgradeMinActiveBytes(), warmIntent)
					if scanErr == nil && !hasMoreActive && ctx.Err() == nil {
						db.latchVlogCodecUpgradeConverged(time.Now(), initialToken.CommitSeq)
						return true, nil
					}
				}
				db.observeVlogCodecUpgradeSkip("sealed_no_target")
				return true, nil
			}
			// Latch using the pre-scan CommitSeq so any concurrent checkpoint
			// publishing a new hot MinLZ segment during the scan invalidates the latch.
			db.latchVlogCodecUpgradeConverged(time.Now(), initialToken.CommitSeq)
		}
		return true, nil
	}

	maxCopiedBytes := int64(privateCOWVlogCodecUpgradeMaxCopiedBytes)
	if db.vlogGenerationRewriteBudgetEnabled() {
		db.vlogGenerationAccrueRewriteBudget(time.Now())
		tokens := db.vlogGenerationRewriteBudgetTokensBytes.Load()
		if tokens <= 0 {
			db.observeVlogCodecUpgradeSkip("rewrite_budget")
			return true, nil
		}
		if tokens < maxCopiedBytes {
			maxCopiedBytes = tokens
		}
	}

	// Phase B: bounded 1-segment rewrite under flushMu.TryLock() WITHOUT
	// maintenanceActive = true so foreground COW memtable writes never stall.
	var (
		stats       backenddb.ValueLogRewriteStats
		rwErr       error
		fbErr       error
		adoptErr    error
		phaseBReady bool
		original    backenddb.StateToken
	)
	phaseBReady, rwErr, fbErr, adoptErr = func() (bool, error, error, error) {
		if !db.flushMu.TryLock() {
			db.observeVlogCodecUpgradeSkip("flush_mu_busy")
			return false, nil, nil, nil
		}
		defer db.flushMu.Unlock()

		if db.closing.Load() || db.maintenanceActive.Load() || db.checkpointing.Load() ||
			db.suppressBackgroundVlogGenerationForMaintenancePhase() || db.cowHasPendingFrozenCut() {
			return false, nil, nil, nil
		}
		if ctx.Err() != nil {
			return false, ctx.Err(), nil, nil
		}
		if err := db.completeCOWHandoff(); err != nil {
			return true, err, nil, nil
		}
		if db.cow.refreshRequired.Load() {
			return false, backenddb.ErrRecoveryRequired, nil, nil
		}
		cut := db.cow.retainCut()
		if cut == nil {
			return false, backenddb.ErrClosed, nil, nil
		}
		var live bool
		original, live = cut.basis.snapshot.StateToken()
		through := rootpublication.SealedPrefix{LogicalSequence: cut.basis.logicalSeq, CanonicalLSN: original.AppliedCommandLSN}
		if releaseErr := db.cow.releaseCut(cut); releaseErr != nil {
			return false, releaseErr, nil, nil
		}
		actual, available := stateReader.StateToken()
		if !live || !available || !samePrivateCOWLeafLogicalBasis(original, actual) {
			err := backenddb.ErrRootPublicationBasisMismatch
			db.cow.refreshRequired.Store(true)
			db.poisonNativeHandoff(err)
			return false, err, nil, nil
		}

		prevMaintOwner := db.maintenanceOwnerGID.Swap(currentMaintenanceGoroutineID())
		defer db.maintenanceOwnerGID.Store(prevMaintOwner)

		batchSize := db.valueLogRewriteBatchSize()
		if batchSize <= 0 || batchSize > privateCOWVlogCodecUpgradeBatchSize {
			batchSize = privateCOWVlogCodecUpgradeBatchSize
		}
		roots, systemRoots := db.publishedLeafGenerationProtectionIDs()
		rwOpts := backenddb.ValueLogRewriteOnlineOptions{
			SourceFileIDs:                        []uint32{targetFileID},
			MaxCopiedBytes:                       maxCopiedBytes,
			BatchSize:                            batchSize,
			MinSegmentAge:                        minSegmentAge,
			LocalityPolicy:                       backenddb.ValueLogRewriteLocalityGrouped,
			SyncEachBatch:                        false,
			ProtectedPaths:                       db.valueLogProtectedPaths(),
			LeafGenerationProtectedRootIDs:       roots,
			LeafGenerationProtectedSystemRootIDs: systemRoots,
			ReserveRIDs:                          db.ReserveValueLogRIDs,
		}

		// Locks held: flushMu (via TryLock) and maintenanceOwnerGID set to this
		// goroutine; vlogCodecUpgrade.mu is never held across backend calls.
		var localRWErr error
		stats, localRWErr = rewriter.ValueLogRewriteOnlineForPrivateCOW(db.cow.txnOwner, ctx, rwOpts)
		if stats.CompressionCounters.RequestedIntent != "" || stats.CompressionCounters.WinnerCodec != "" {
			db.recordVlogCodecUpgradeDecisionCounters(stats.CompressionCounters)
		}
		if stats.SourceSegmentsUnreferenced > 0 {
			_ = db.ReconcileRetiredValueLogReader()
			_ = refresher.RefreshValueLogSet()
		}
		if localAdoptErr := db.adoptPrivateCOWValueLogBasis(original, stats.SourceSegmentsUnreferenced > 0); localAdoptErr != nil {
			return true, localRWErr, nil, localAdoptErr
		}

		// If rewrite adopted rewritten pointers, converge durable fallback
		// slots using the foreground-preemptible ctx when still quiet; if
		// foreground activity already canceled ctx, defer fallback convergence
		// (and GC) to the next quiet slice rather than running an unpreemptible
		// flush.
		var localFBErr error
		if (stats.SourceSegmentsUnreferenced > 0 || stats.ValueRecordsCopied > 0 || stats.RecordsCopied > 0) && !db.closing.Load() {
			if ctx.Err() != nil {
				db.vlogCodecUpgrade.mu.Lock()
				db.vlogCodecUpgrade.fallbackConvergePending = true
				if stats.SourceSegmentsUnreferenced > 0 {
					db.vlogCodecUpgrade.gcPending = true
				}
				db.vlogCodecUpgrade.mu.Unlock()
			} else {
				if db.externalCommandWAL {
					localFBErr = db.refreshCOWAutomaticCheckpointFallback(ctx, through)
				} else {
					_, localFBErr = db.refreshNoWALPrivateCOWLeafPackFallback(ctx, through, true)
				}
				if localFBErr != nil {
					db.vlogCodecUpgrade.mu.Lock()
					db.vlogCodecUpgrade.fallbackConvergePending = true
					if stats.SourceSegmentsUnreferenced > 0 {
						db.vlogCodecUpgrade.gcPending = true
					}
					db.vlogCodecUpgrade.mu.Unlock()
				}
			}
		}
		if localRWErr != nil {
			return true, localRWErr, localFBErr, nil
		}
		return true, nil, localFBErr, nil
	}()

	if !phaseBReady {
		if fgResumed.Load() {
			db.vlogCodecUpgrade.canceledFGResume.Add(1)
			db.observeVlogCodecUpgradeSkip("fg_resume")
			return true, nil
		}
		if rwErr != nil {
			if errors.Is(rwErr, context.Canceled) || errors.Is(rwErr, context.DeadlineExceeded) {
				db.recordVlogCodecUpgradeBackoff(time.Now(), initialToken.CommitSeq, rwErr.Error())
				return true, nil
			}
			return false, rwErr
		}
		return false, nil
	}
	if adoptErr != nil {
		db.recordVlogCodecUpgradeBackoff(time.Now(), original.CommitSeq, adoptErr.Error())
		return true, errors.Join(rwErr, adoptErr)
	}

	if stats.ValueRecordsCopied > 0 || stats.RecordsCopied > 0 || stats.SourceSegmentsUnreferenced > 0 {
		db.vlogCodecUpgrade.runs.Add(1)
	}
	copiedBytes := stats.ValueBytesCopied
	if copiedBytes <= 0 {
		copiedBytes = stats.SourceBytesProcessed
	}
	if copiedBytes > 0 {
		db.vlogCodecUpgrade.bytesCopied.Add(uint64(copiedBytes))
		db.consumeVlogGenerationRewriteBudget(copiedBytes)
	}
	if stats.SourceSegmentsUnreferenced > 0 {
		db.vlogCodecUpgrade.segmentsUpgraded.Add(uint64(stats.SourceSegmentsUnreferenced))
	}

	if rwErr != nil {
		if stats.SourceSegmentsUnreferenced > 0 {
			db.vlogCodecUpgrade.mu.Lock()
			db.vlogCodecUpgrade.gcPending = true
			db.vlogCodecUpgrade.mu.Unlock()
		}
		if fgResumed.Load() {
			db.vlogCodecUpgrade.canceledFGResume.Add(1)
			db.observeVlogCodecUpgradeSkip("fg_resume")
			return true, nil
		}
		if errors.Is(rwErr, context.Canceled) || errors.Is(rwErr, context.DeadlineExceeded) {
			db.recordVlogCodecUpgradeBackoff(time.Now(), original.CommitSeq, rwErr.Error())
			return true, nil
		}
		db.recordVlogCodecUpgradeBackoff(time.Now(), original.CommitSeq, rwErr.Error())
		return true, rwErr
	}
	if fbErr != nil {
		if stats.SourceSegmentsUnreferenced > 0 {
			db.vlogCodecUpgrade.mu.Lock()
			db.vlogCodecUpgrade.gcPending = true
			db.vlogCodecUpgrade.mu.Unlock()
		}
		if fgResumed.Load() {
			db.vlogCodecUpgrade.canceledFGResume.Add(1)
			db.observeVlogCodecUpgradeSkip("fg_resume")
			return true, nil
		}
		if errors.Is(fbErr, context.Canceled) || errors.Is(fbErr, context.DeadlineExceeded) {
			db.recordVlogCodecUpgradeBackoff(time.Now(), original.CommitSeq, fbErr.Error())
			return true, nil
		}
		db.recordVlogCodecUpgradeBackoff(time.Now(), original.CommitSeq, fbErr.Error())
		return true, fbErr
	}

	// Phase C: outside flushMu, run retained prune + writer-fenced ValueLogGC
	// under RunBackendMaintenanceIfCOWIdle (matching engine/kv/public.go:2938-2945)
	// using the foreground-preemptible ctx directly so unflushed COW writes can
	// never race with segment deletion and zombie files unlink immediately.
	gcDeleted := 0
	gcPinned := false
	needPhaseC := stats.SourceSegmentsUnreferenced > 0 || stats.ValueRecordsCopied > 0 || stats.RecordsCopied > 0
	if needPhaseC && !db.closing.Load() {
		db.vlogCodecUpgrade.mu.Lock()
		fallbackStillPending := db.vlogCodecUpgrade.fallbackConvergePending
		db.vlogCodecUpgrade.mu.Unlock()
		if fallbackStillPending || ctx.Err() != nil {
			if stats.SourceSegmentsUnreferenced > 0 {
				db.vlogCodecUpgrade.mu.Lock()
				db.vlogCodecUpgrade.gcPending = true
				db.vlogCodecUpgrade.mu.Unlock()
			}
		} else {
			_ = db.PruneRetainedValueLogsForMaintenanceContext(ctx)
			var gcStats backenddb.ValueLogGCStats
			var ranGC bool
			var gcErr error
			if ctx.Err() == nil && !db.closing.Load() {
				ranGC, gcErr = db.RunBackendMaintenanceIfCOWIdle(func() error {
					if ctxErr := ctx.Err(); ctxErr != nil {
						return ctxErr
					}
					var err error
					gcStats, err = gcer.ValueLogGC(ctx, backenddb.ValueLogGCOptions{
						ProtectedPaths: db.valueLogProtectedPaths(),
					})
					return err
				})
			} else if stats.SourceSegmentsUnreferenced > 0 {
				db.vlogCodecUpgrade.mu.Lock()
				db.vlogCodecUpgrade.gcPending = true
				db.vlogCodecUpgrade.mu.Unlock()
			}
			if gcStats.SegmentsDeleted > 0 {
				gcDeleted = gcStats.SegmentsDeleted
				db.vlogCodecUpgrade.gcSegmentsDeleted.Add(uint64(gcStats.SegmentsDeleted))
			}
			if gcStats.BytesDeleted > 0 {
				db.vlogCodecUpgrade.bytesReclaimed.Add(uint64(gcStats.BytesDeleted))
			}
			if ranGC && gcErr == nil && (gcStats.SegmentsPending > 0 || gcStats.SegmentsProtectedOther > 0) {
				gcPinned = true
			}
			if !gcPinned && ranGC && gcErr == nil && targetFileID != 0 {
				if zombieChecker, ok := db.backend.(interface{ IsValueLogSegmentTrackedZombie(uint32) bool }); ok && zombieChecker.IsValueLogSegmentTrackedZombie(targetFileID) {
					gcPinned = true
				}
			}
			if gcErr != nil {
				if stats.SourceSegmentsUnreferenced > 0 {
					db.vlogCodecUpgrade.mu.Lock()
					db.vlogCodecUpgrade.gcPending = true
					db.vlogCodecUpgrade.mu.Unlock()
				}
				if fgResumed.Load() {
					db.vlogCodecUpgrade.canceledFGResume.Add(1)
					db.observeVlogCodecUpgradeSkip("fg_resume")
					return true, nil
				}
				if errors.Is(gcErr, context.Canceled) || errors.Is(gcErr, context.DeadlineExceeded) {
					db.recordVlogCodecUpgradeBackoff(time.Now(), original.CommitSeq, gcErr.Error())
					return true, nil
				}
				db.recordVlogCodecUpgradeBackoff(time.Now(), original.CommitSeq, gcErr.Error())
				return true, gcErr
			}
			if !ranGC && stats.SourceSegmentsUnreferenced > 0 {
				db.vlogCodecUpgrade.mu.Lock()
				db.vlogCodecUpgrade.gcPending = true
				db.vlogCodecUpgrade.mu.Unlock()
			}
		}
	}

	curToken, curOK := stateReader.StateToken()
	curCommitSeq := original.CommitSeq
	if curOK {
		curCommitSeq = curToken.CommitSeq
	}
	if fgResumed.Load() {
		db.vlogCodecUpgrade.canceledFGResume.Add(1)
		db.observeVlogCodecUpgradeSkip("fg_resume")
		return true, nil
	}
	if gcPinned {
		db.recordVlogCodecUpgradeBackoff(time.Now(), curCommitSeq, "gc_pinned")
	} else if stats.ValueRecordsCopied > 0 || stats.RecordsCopied > 0 || stats.SourceSegmentsUnreferenced > 0 || gcDeleted > 0 {
		db.resetVlogCodecUpgradeBackoff(time.Now(), curCommitSeq)
	} else {
		db.recordVlogCodecUpgradeBackoff(time.Now(), curCommitSeq, "no_progress")
	}
	return true, nil
}

func (db *DB) convergePrivateCOWVlogCodecFallbackLocked(ctx context.Context) error {
	cut := db.cow.retainCut()
	if cut == nil {
		return backenddb.ErrClosed
	}
	original, live := cut.basis.snapshot.StateToken()
	through := rootpublication.SealedPrefix{LogicalSequence: cut.basis.logicalSeq, CanonicalLSN: original.AppliedCommandLSN}
	if releaseErr := db.cow.releaseCut(cut); releaseErr != nil {
		return releaseErr
	}
	if !live {
		return backenddb.ErrClosed
	}
	if db.externalCommandWAL {
		return db.refreshCOWAutomaticCheckpointFallback(ctx, through)
	}
	_, err := db.refreshNoWALPrivateCOWLeafPackFallback(ctx, through, true)
	return err
}

func (db *DB) adoptPrivateCOWValueLogBasis(original backenddb.StateToken, forceRefresh bool) error {
	if !forceRefresh {
		return db.adoptPrivateCOWLeafBasis(original)
	}
	basis, err := db.cow.captureBackendBasis(db.backend.(backendSnapshotProvider))
	if err == nil {
		defer db.releaseCOWBasisOnUnwind(&basis)
		next, ok := basis.snapshot.StateToken()
		if !ok || next.AppliedCommandLSN != original.AppliedCommandLSN || next.MaxEntryRevision != original.MaxEntryRevision {
			err = fmt.Errorf("private COW value-log codec maintenance changed logical frontier: %w", backenddb.ErrRootPublicationBasisMismatch)
		}
		if err == nil {
			var old *cowReadCut
			old, err = db.installCOWBasisWithLeafPack(basis, backenddb.LeafGenerationPackTransition{}, db.cow.budget.Limits().MaxSources, false)
			if old != nil {
				err = joinCOWCleanupError(err, old.drain())
			}
		}
		err = joinCOWCleanupError(err, basis.release())
		basis = nil
	}
	if err == nil && db.valueLogReader != nil {
		err = db.valueLogReader.Refresh()
		if err == nil {
			err = db.ReconcileRetiredValueLogReader()
		}
	}
	if err != nil {
		db.cow.refreshRequired.Store(true)
		db.poisonNativeHandoff(err)
		return backendMaintenanceError("private COW value-log basis adoption", err)
	}
	db.cow.refreshRequired.Store(false)
	return nil
}

func (db *DB) appendVlogCodecUpgradeStats(stats map[string]string) {
	if db == nil || stats == nil {
		return
	}
	stats["treedb.cache.vlog_generation.codec_upgrade.enabled"] = strconv.FormatBool(db.privateCOWValueLogCodecUpgradeEnabled())
	stats["treedb.cache.vlog_generation.codec_upgrade.attempts"] = fmt.Sprintf("%d", db.vlogCodecUpgrade.attempts.Load())
	stats["treedb.cache.vlog_generation.codec_upgrade.runs"] = fmt.Sprintf("%d", db.vlogCodecUpgrade.runs.Load())
	stats["treedb.cache.vlog_generation.codec_upgrade.canceled_fg_resume"] = fmt.Sprintf("%d", db.vlogCodecUpgrade.canceledFGResume.Load())
	stats["treedb.cache.vlog_generation.codec_upgrade.segments_sealed"] = fmt.Sprintf("%d", db.vlogCodecUpgrade.segmentsSealed.Load())
	stats["treedb.cache.vlog_generation.codec_upgrade.segments_upgraded"] = fmt.Sprintf("%d", db.vlogCodecUpgrade.segmentsUpgraded.Load())
	stats["treedb.cache.vlog_generation.codec_upgrade.segments_skipped_pareto"] = fmt.Sprintf("%d", db.vlogCodecUpgrade.segmentsSkippedPareto.Load())
	stats["treedb.cache.vlog_generation.codec_upgrade.segments_skipped_incompressible"] = fmt.Sprintf("%d", db.vlogCodecUpgrade.segmentsSkippedIncompressible.Load())
	stats["treedb.cache.vlog_generation.leaf_pack.codec_upgrade_skipped_pareto"] = fmt.Sprintf("%d", db.vlogCodecUpgrade.leafSkippedPareto.Load())
	stats["treedb.cache.vlog_generation.leaf_pack.codec_upgrade_skipped_incompressible"] = fmt.Sprintf("%d", db.vlogCodecUpgrade.leafSkippedIncompressible.Load())
	stats["treedb.cache.vlog_generation.codec_upgrade.bytes_copied"] = fmt.Sprintf("%d", db.vlogCodecUpgrade.bytesCopied.Load())
	stats["treedb.cache.vlog_generation.codec_upgrade.bytes_reclaimed"] = fmt.Sprintf("%d", db.vlogCodecUpgrade.bytesReclaimed.Load())
	stats["treedb.cache.vlog_generation.codec_upgrade.gc_segments_deleted"] = fmt.Sprintf("%d", db.vlogCodecUpgrade.gcSegmentsDeleted.Load())
	stats["treedb.cache.vlog_generation.codec_upgrade.last_skip_reason"] = atomicValueString(&db.vlogCodecUpgrade.lastSkipReason)
	stats["treedb.cache.vlog_generation.codec_upgrade.backoff_streak"] = fmt.Sprintf("%d", db.vlogCodecUpgrade.backoffStreakAtom.Load())

	// Shared 5-key bounded decision counters (#658/#666/#670). Read one
	// atomically published snapshot so scheduler status (last_skip_reason:
	// converged, backoff reset, arbitrary error strings) never contaminates
	// the bounded compression decision fields.
	var snap compresspolicy.BoundedDecisionCounters
	if v, ok := db.vlogCodecUpgrade.lastDecision.Load().(*compresspolicy.BoundedDecisionCounters); ok && v != nil {
		snap = *v
	}
	if snap.RequestedIntent == "" {
		warmIntent := db.compressPolicyIntent(compresspolicy.TierGen1WarmRewrite, db.valueLogBlockCodec)
		snap.RequestedIntent = warmIntent.Goal.String()
		if snap.EffectiveIntent == "" {
			snap.EffectiveIntent = rewriteEffectiveIntentLabel(warmIntent)
		}
	}
	if snap.EffectiveIntent == "" {
		snap.EffectiveIntent = rewriteEffectiveIntentLabel(db.compressPolicyIntent(compresspolicy.TierGen1WarmRewrite, db.valueLogBlockCodec))
	}
	if snap.WinnerCodec == "" {
		snap.WinnerCodec = "raw"
	}
	if snap.SkipReason == "" {
		if !db.privateCOWValueLogCodecUpgradeEnabled() {
			snap.SkipReason = "disabled"
		} else {
			snap.SkipReason = "none"
		}
	}
	stats["treedb.cache.vlog_generation.codec_upgrade.requested_intent"] = snap.RequestedIntent
	stats["treedb.cache.vlog_generation.codec_upgrade.effective_intent"] = snap.EffectiveIntent
	stats["treedb.cache.vlog_generation.codec_upgrade.winner_codec"] = snap.WinnerCodec
	stats["treedb.cache.vlog_generation.codec_upgrade.skip_reason"] = snap.SkipReason
	stats["treedb.cache.vlog_generation.codec_upgrade.holdoff_active"] = strconv.FormatBool(snap.HoldoffActive)
}
