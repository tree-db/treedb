package db

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"treedb.dev/engine/page"
	"treedb.dev/internal/durabilitycut"
	"treedb.dev/internal/transactionowner"
	"treedb.dev/internal/valuelog"
)

type LeafGenerationGCOptions struct {
	MaintenanceLimits LeafGenerationMaintenanceLimits
	DryRun            bool
	// ConvergeFallback, when true on a destructive writable non-native-semantic
	// LeafGenerationGC call, converges the alternate durable fallback root slot
	// onto the current root (and refreshes conservative outer-leaf durable slot
	// pins if deleted records remain unpruned) when unpinned dead generations
	// are retained solely by an older recoverable fallback root, then runs a
	// settle pass to reclaim them. Ordinary GC (false) retains existing
	// fallback roots.
	ConvergeFallback bool

	// ProtectedRootIDs are additional ordinary root page IDs whose leaf-log
	// children must be treated as live even when they are not reachable from the
	// backend meta roots. Cached named roots use this during online maintenance.
	ProtectedRootIDs []uint64
	// ProtectedSystemRootIDs are system-root page IDs whose collection root
	// descriptors should be expanded into additional protected roots.
	ProtectedSystemRootIDs []uint64

	// DetachSealedCurrentWriters, when true on a destructive LeafGenerationGC
	// call, flushes, syncs (unless relaxed sync is active), and detaches any
	// multi-lane leaf-page-log writer lanes still parked on already-sealed
	// generations before evaluating retention. Ordinary/background GC keeps this
	// false so unrelated current append writers retain their own files;
	// CompactStorage enables it so dead sealed generations pinned only by idle
	// worker lanes can be reclaimed without allocating empty replacement files.
	DetachSealedCurrentWriters bool

	// maxStaleRetries allows internal maintenance callers (such as
	// CompactStorage) to retry destructive leaf-generation GC from a fresh
	// RecoverableRootSet capture when a concurrent foreground write advances
	// CommitSeq during the unlocked internal-page scan. Zero preserves single-
	// attempt semantics for direct LeafGenerationGC callers.
	maxStaleRetries int
	// scanPageBudget bounds the number of index.db page reads performed per
	// attempt before yielding ErrLeafGenerationScanIncomplete with completed
	// depth<=2 subtree summaries saved in the pin-free resume session.
	scanPageBudget int
}

type LeafGenerationGCStats struct {
	GenerationsTotal    int
	GenerationsWritable int
	GenerationsLive     int
	GenerationsRetiring int
	GenerationsEligible int
	GenerationsDeleted  int
	FilesDeleted        int
	BytesEligible       int64
	BytesDeleted        int64
	// PartialProgress reports that this bounded slice saved forward subtree
	// cursor progress before returning ErrLeafGenerationScanIncomplete.
	PartialProgress bool

	// Immutable manifest revisions are accounted separately from leaf segments.
	ManifestRevisionGCUnsupported     bool
	ManifestRevisionsTotal            int
	ManifestRevisionsProtected        int
	ManifestRevisionsEligible         int
	ManifestRevisionsDeleted          int
	ManifestRevisionBytesEligible     int64
	ManifestRevisionBytesDeleted      int64
	RemoteImmutableSkippedGenerations int
	RemoteImmutableSkippedBytes       int64
}

func (db *DB) leafGenerationHasRemoteSegment(set *valuelog.Set, gen leafGenerationRecord) bool {
	if db == nil {
		return false
	}
	for _, rawID := range gen.FileIDs {
		if rawID == 0 {
			continue
		}
		fileID := page.ValueLogFileID(rawID)
		if set != nil {
			if f := set.Files[fileID]; f != nil && f.IsRemote() {
				return true
			}
		}
		if db.valueLogManager != nil && db.valueLogManager.HasRemoteSegment(fileID) {
			return true
		}
	}
	return false
}

func (db *DB) leafGenerationRemoteBytes(set *valuelog.Set, gen leafGenerationRecord) int64 {
	var releaseSet *valuelog.Set
	if set == nil && db != nil && db.valueLogManager != nil {
		releaseSet = db.valueLogManager.CurrentSetNoRefresh()
		set = releaseSet
		defer func() {
			if releaseSet != nil {
				_ = db.valueLogManager.Release(releaseSet)
			}
		}()
	}
	var total int64
	for _, rawID := range gen.FileIDs {
		if rawID == 0 {
			continue
		}
		total += leafGenerationRawFilePhysicalSize(db.dir, set, rawID)
	}
	return total
}

type leafGenerationGCAttemptOutcome struct {
	stats                   LeafGenerationGCStats
	retiringRecoverableOnly bool
	hasUnprunedDeleted      bool
}

func mergeLeafGenerationGCStats(prior, next LeafGenerationGCStats) LeafGenerationGCStats {
	next.GenerationsEligible += prior.GenerationsEligible
	next.GenerationsDeleted += prior.GenerationsDeleted
	next.FilesDeleted += prior.FilesDeleted
	next.BytesEligible += prior.BytesEligible
	next.BytesDeleted += prior.BytesDeleted
	next.ManifestRevisionsEligible += prior.ManifestRevisionsEligible
	next.ManifestRevisionsDeleted += prior.ManifestRevisionsDeleted
	next.ManifestRevisionBytesEligible += prior.ManifestRevisionBytesEligible
	next.ManifestRevisionBytesDeleted += prior.ManifestRevisionBytesDeleted
	return next
}

func manifestHasDeletedLeafGenerationRecord(manifest *leafGenerationManifest) bool {
	if manifest == nil {
		return false
	}
	for _, gen := range manifest.Generations {
		if gen.State == leafGenerationStateDeleted {
			return true
		}
	}
	return false
}

func (db *DB) LeafGenerationGC(ctx context.Context, opts LeafGenerationGCOptions) (LeafGenerationGCStats, error) {
	return db.leafGenerationGCWithOwnerAndTryLock(ctx, opts, nil, false)
}

// TryLeafGenerationGC attempts one leaf-generation GC pass without waiting for
// the backend maintenance lock. If another operation already holds
// maintenanceMu, it returns ErrMaintenanceBusy immediately.
func (db *DB) TryLeafGenerationGC(ctx context.Context, opts LeafGenerationGCOptions) (LeafGenerationGCStats, error) {
	return db.leafGenerationGCWithOwnerAndTryLock(ctx, opts, nil, true)
}

func (db *DB) leafGenerationGCWithOwner(ctx context.Context, opts LeafGenerationGCOptions, owner *transactionowner.Owner) (LeafGenerationGCStats, error) {
	return db.leafGenerationGCWithOwnerAndTryLock(ctx, opts, owner, false)
}

func (db *DB) leafGenerationGCWithOwnerAndTryLock(ctx context.Context, opts LeafGenerationGCOptions, owner *transactionowner.Owner, tryLock bool) (LeafGenerationGCStats, error) {
	if db == nil {
		return LeafGenerationGCStats{}, fmt.Errorf("missing db")
	}
	if db.readOnly && !opts.DryRun {
		return LeafGenerationGCStats{}, ErrReadOnly
	}
	if !db.indexOuterLeavesInValueLog {
		return LeafGenerationGCStats{}, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	if tryLock {
		if !db.maintenanceMu.TryLock() {
			return LeafGenerationGCStats{}, ErrMaintenanceBusy
		}
	} else {
		if err := db.lockMaintenanceContext(ctx); err != nil {
			return LeafGenerationGCStats{}, err
		}
	}
	defer db.maintenanceMu.Unlock()

	outcome, err := db.leafGenerationGCWithOutcome(ctx, opts, false)
	if err != nil || opts.DryRun || !opts.ConvergeFallback || (db.nativeSemanticActive.Load() && owner != db.privateCOWOwner) {
		return outcome.stats, err
	}
	stats := outcome.stats
	if outcome.retiringRecoverableOnly && !db.closing.Load() {
		// Unpinned dead generations were retained solely because the alternate
		// durable root slot still points to a pre-pack / older root. Converge
		// both durable slots to the current root while holding maintenanceMu
		// (matching CompactStorage's lock order) so Close cannot tear down the
		// publication runtime between passes and recovery remains valid on
		// either slot.
		if err := db.refreshDurableRootFallbackWithOwner(owner); err != nil {
			return stats, err
		}
		if err := ctx.Err(); err != nil {
			return stats, err
		}
		outcome, err = db.leafGenerationGCWithOutcome(ctx, opts, false)
		stats = mergeLeafGenerationGCStats(stats, outcome.stats)
		if err != nil {
			return stats, err
		}
	}
	if outcome.hasUnprunedDeleted && !db.closing.Load() {
		refreshed, err := db.refreshDurableRootSlotsForDeletedOuterLeafFiles(owner)
		if err != nil {
			return stats, err
		}
		if refreshed {
			if err := ctx.Err(); err != nil {
				return stats, err
			}
			outcome, err = db.leafGenerationGCWithOutcome(ctx, opts, false)
			stats = mergeLeafGenerationGCStats(stats, outcome.stats)
			if err != nil {
				return stats, err
			}
		}
	}
	return stats, nil
}

func (db *DB) leafGenerationGC(ctx context.Context, opts LeafGenerationGCOptions, lockMaintenance bool) (LeafGenerationGCStats, error) {
	outcome, err := db.leafGenerationGCWithOutcome(ctx, opts, lockMaintenance)
	return outcome.stats, err
}

func (db *DB) leafGenerationGCWithOutcome(ctx context.Context, opts LeafGenerationGCOptions, lockMaintenance bool) (leafGenerationGCAttemptOutcome, error) {
	var outcome leafGenerationGCAttemptOutcome
	if db == nil {
		return outcome, fmt.Errorf("missing db")
	}
	if db.readOnly && !opts.DryRun {
		return outcome, ErrReadOnly
	}
	if !db.indexOuterLeavesInValueLog {
		return outcome, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	if lockMaintenance {
		if err := db.lockMaintenanceContext(ctx); err != nil {
			return outcome, err
		}
		defer db.maintenanceMu.Unlock()
	}
	if !opts.DryRun {
		if err := db.CheckStorageMaintenanceReady(); err != nil {
			return outcome, err
		}
	}

	attempts := 1
	if opts.DryRun {
		attempts++
	} else if opts.maxStaleRetries > 0 {
		attempts += opts.maxStaleRetries
	}
	for attempt := 0; attempt < attempts; attempt++ {
		outcome, stale, err := db.leafGenerationGCAttempt(ctx, opts)
		if err != nil {
			if !opts.DryRun && opts.maxStaleRetries > 0 && compactStorageOnlyStaleRootError(err) && attempt+1 < attempts {
				if ctxErr := ctx.Err(); ctxErr != nil {
					return leafGenerationGCAttemptOutcome{}, ctxErr
				}
				continue
			}
			return outcome, err
		}
		if !stale {
			revAttempts := 1
			if !opts.DryRun && opts.maxStaleRetries > 0 {
				revAttempts += opts.maxStaleRetries
			}
			var revErr error
			for revAttempt := 0; revAttempt < revAttempts; revAttempt++ {
				revErr = db.gcLeafManifestRevisions(ctx, opts, &outcome.stats)
				if revErr == nil {
					return outcome, nil
				}
				// Inspection has the same bounded stale-authority retry contract
				// in both phases. Apply failures remain errors, never deletion permission.
				if !compactStorageOnlyStaleRootError(revErr) {
					return outcome, revErr
				}
				if opts.DryRun {
					break
				}
				if revAttempt+1 < revAttempts {
					if ctxErr := ctx.Err(); ctxErr != nil {
						return outcome, ctxErr
					}
					continue
				}
				return outcome, revErr
			}
			if !opts.DryRun {
				return outcome, revErr
			}
		} else if !opts.DryRun && opts.maxStaleRetries == 0 {
			return outcome, ErrRecoverableRootSetStale
		}
		if err := ctx.Err(); err != nil {
			return leafGenerationGCAttemptOutcome{}, err
		}
	}
	if opts.DryRun {
		return leafGenerationGCAttemptOutcome{}, ErrLeafGenerationGCStaleScan
	}
	return leafGenerationGCAttemptOutcome{}, ErrRecoverableRootSetStale
}

func (db *DB) leafGenerationGCAttempt(ctx context.Context, opts LeafGenerationGCOptions) (leafGenerationGCAttemptOutcome, bool, error) {
	var outcome leafGenerationGCAttemptOutcome

	// Refresh, snapshot acquisition, and the live scan intentionally run outside
	// writeMu. Pin their backing resources against Close without joining the lock
	// used by checkpoints and foreground publishes.
	db.teardownMu.RLock()
	teardownHeld := true
	releaseTeardown := func() {
		if teardownHeld {
			db.teardownMu.RUnlock()
			teardownHeld = false
		}
	}
	defer releaseTeardown()
	if db.closing.Load() {
		return outcome, false, nil
	}

	stats, prepared, err := db.prepareLeafGenerationGCScan(ctx, opts.MaintenanceLimits, opts.DryRun, opts.DetachSealedCurrentWriters)
	outcome.stats = stats
	if err != nil || !prepared {
		return outcome, false, err
	}
	var recoverableRoots *RecoverableRootSet
	if opts.DryRun {
		recoverableRoots, err = db.captureRecoverableRootSetForInspectionWithMaintenanceLockHeld(ctx)
	} else {
		recoverableRoots, err = db.captureRecoverableRootSetWithMaintenanceLockHeld(ctx)
	}
	if err != nil {
		return outcome, false, err
	}
	defer recoverableRoots.Release()
	if err := ctx.Err(); err != nil {
		return outcome, false, fmt.Errorf("leaf generation gc: capture recoverable roots: %w", err)
	}

	snap := db.AcquireSnapshot()
	if snap == nil {
		return outcome, false, ErrClosed
	}
	if len(snap.leafGenerationIDs) > 0 {
		snap.releaseLeafGenerationPins()
	}
	if snap.state == nil || snap.state.LeafGenerations == nil {
		_ = snap.Close()
		return outcome, false, nil
	}
	if err := opts.MaintenanceLimits.admitSnapshot(ctx, snap); err != nil {
		_ = snap.Close()
		return outcome, false, err
	}
	if err := ctx.Err(); err != nil {
		_ = snap.Close()
		return outcome, false, fmt.Errorf("leaf generation gc: acquire snapshot: %w", err)
	}

	basis, ok, err := db.captureLeafGenerationGCScanBasis(snap, opts.MaintenanceLimits)
	if err != nil {
		_ = snap.Close()
		return outcome, false, err
	}
	if !ok {
		_ = snap.Close()
		return outcome, opts.DryRun || opts.maxStaleRetries > 0, nil
	}
	if recoverableRoots != nil && recoverableRoots.visible.CommitSeq != basis.commitSeq {
		_ = snap.Close()
		return outcome, true, nil
	}
	if err := ctx.Err(); err != nil {
		_ = snap.Close()
		return outcome, false, fmt.Errorf("leaf generation gc: capture scan basis: %w", err)
	}

	ledger := db.leafGenerationLedger()
	var (
		ledgerBasis       leafGenerationLedgerBasis
		haveLedgerBasis   bool
		ledgerFastPath    bool
		liveGenerations   map[uint64]struct{}
		recoverableLive   map[uint64]struct{}
		baseFileIDs       map[uint32]struct{}
		visitedPages      uint64
		savedSubtrees     int
		hasProtectedRoots = len(opts.ProtectedRootIDs) > 0 || len(opts.ProtectedSystemRootIDs) > 0
	)
	if ledger != nil {
		ledgerBasis, haveLedgerBasis = captureLeafGenerationLedgerBasis(snap, basis.manifest)
	}
	if haveLedgerBasis && recoverableRoots != nil {
		allMatchVisible := recoverableRootsMatchSnapshotVisible(recoverableRoots, snap.state)
		var minRecSeq uint64
		if !allMatchVisible {
			for _, r := range recoverableRoots.Roots() {
				if r.CommitSeq == 0 {
					minRecSeq = 0
					break
				}
				if minRecSeq == 0 || r.CommitSeq < minRecSeq {
					minRecSeq = r.CommitSeq
				}
			}
		}
		if lg, rec, ok := ledger.lookupGCLiveAndRecoverable(db, ledgerBasis, snap.state.LeafGenerations, minRecSeq, allMatchVisible, opts.DryRun); ok {
			liveGenerations = lg
			recoverableLive = rec
			ledgerFastPath = true
			if hasProtectedRoots {
				protLive, protErr := db.collectProtectedOnlyLeafGenerationIDs(ctx, snap, opts.ProtectedRootIDs, opts.ProtectedSystemRootIDs)
				if protErr != nil {
					_ = snap.Close()
					return outcome, false, protErr
				}
				for genID := range protLive {
					liveGenerations[genID] = struct{}{}
					recoverableLive[genID] = struct{}{}
				}
			}
		}
	}
	if !ledgerFastPath {
		session := db.leafGenerationResumeSession()
		if haveLedgerBasis && !hasProtectedRoots && opts.scanPageBudget == 0 {
			// Single L5 scan seeds both live generation totals and the ledger so
			// subsequent GC and Plan calls resolve on the O(generations) fast path.
			var seededTotals map[uint64]leafGenerationLiveTotals
			liveGenerations, baseFileIDs, seededTotals, visitedPages, savedSubtrees, err = collectLiveLeafGenerationIDsBaseFilesAndTotals(ctx, snap, session)
			if err == nil && ledger != nil && seededTotals != nil {
				ledger.seed(ledgerBasis, seededTotals)
				if !db.readOnly {
					db.persistLeafGenerationLedger()
				}
			}
		} else {
			liveGenerations, _, baseFileIDs, visitedPages, savedSubtrees, err = collectLiveLeafGenerationIDsAndBaseFilesWithBudget(ctx, snap, opts.ProtectedRootIDs, opts.ProtectedSystemRootIDs, session, opts.scanPageBudget)
		}
		if err != nil {
			if savedSubtrees > 0 && errors.Is(err, ErrLeafGenerationScanIncomplete) {
				outcome.stats.PartialProgress = true
			}
			_ = snap.Close()
			return outcome, false, err
		}
		if recoverableRoots != nil {
			if recoverableRootsMatchSnapshotVisible(recoverableRoots, snap.state) {
				recoverableLive, err = recoverableRoots.leafGenerationIDsForFiles(baseFileIDs, snap.state.LeafGenerations)
			} else {
				remainingBudget := 0
				if opts.scanPageBudget > 0 {
					if visitedPages >= uint64(opts.scanPageBudget) {
						if savedSubtrees > 0 {
							outcome.stats.PartialProgress = true
						}
						_ = snap.Close()
						return outcome, false, makeLeafGenerationScanBudgetError(savedSubtrees, 0, opts.scanPageBudget, nil)
					}
					remainingBudget = opts.scanPageBudget - int(visitedPages)
				}
				var recSaved int
				recoverableLive, recSaved, err = db.collectRecoverableLeafGenerationIDsWithVisibleBasisBudget(ctx, recoverableRoots, snap.state, baseFileIDs, opts.MaintenanceLimits, session, remainingBudget)
				savedSubtrees += recSaved
			}
			if err != nil {
				var partial bool
				err, partial = classifyLeafGenerationGCScanError(savedSubtrees, opts.scanPageBudget, err)
				if partial {
					outcome.stats.PartialProgress = true
				}
				_ = snap.Close()
				if (opts.DryRun || opts.maxStaleRetries > 0) && compactStorageOnlyStaleRootError(err) {
					return outcome, true, nil
				}
				return outcome, false, err
			}
		}
	}
	if err := snap.Close(); err != nil {
		return outcome, false, err
	}
	snap = nil
	releaseTeardown()
	if err := ctx.Err(); err != nil {
		return outcome, false, err
	}

	if opts.DryRun {
		dryStats, stale, err := db.leafGenerationGCDryRunFromScan(basis, liveGenerations, recoverableLive, recoverableRoots)
		outcome.stats = dryStats
		return outcome, stale, err
	}
	outcome, err = db.leafGenerationGCApplyScan(basis, liveGenerations, recoverableLive, recoverableRoots)
	return outcome, false, err
}

type leafGenerationGCScanBasis struct {
	commitSeq                  uint64
	leafGenerationStateVersion uint64
	manifest                   *leafGenerationManifest
}

type leafGenerationGCDecision struct {
	stats                   LeafGenerationGCStats
	intermediateChanged     bool
	retiringRecoverableOnly bool
	zombieFileIDs           map[uint32]struct{}
}

func (db *DB) prepareLeafGenerationGCScan(ctx context.Context, limits LeafGenerationMaintenanceLimits, dryRun bool, detachSealedCurrentWriters bool) (LeafGenerationGCStats, bool, error) {
	var stats LeafGenerationGCStats
	if err := ctx.Err(); err != nil {
		return stats, false, err
	}
	if db.closing.Load() {
		return stats, false, nil
	}
	if err := db.admitLeafGenerationMaintenance(ctx, limits); err != nil {
		return stats, false, err
	}
	db.mu.RLock()
	if db.leafGenerationManifest == nil || db.valueLogManager == nil {
		db.mu.RUnlock()
		return stats, false, nil
	}
	valueLogManager := db.valueLogManager
	db.mu.RUnlock()

	// The caller's teardown read lock keeps Close from clearing or closing this
	// manager. Manager synchronization handles concurrent normal DB activity.
	if err := valueLogManager.Refresh(); err != nil {
		return stats, false, err
	}

	db.writeMu.Lock()
	runLeafGenerationGCExclusivePhaseHook(true)
	defer func() {
		runLeafGenerationGCExclusivePhaseHook(false)
		db.writeMu.Unlock()
	}()
	db.durablePublishMu.Lock()
	defer db.durablePublishMu.Unlock()

	if db.closing.Load() {
		return stats, false, nil
	}
	db.mu.RLock()
	manifest := db.leafGenerationManifest
	vlm := db.valueLogManager
	manifestErr := limits.admitManifest(manifest)
	db.mu.RUnlock()
	if manifest == nil || vlm == nil {
		return stats, false, nil
	}
	if manifestErr != nil {
		return stats, false, manifestErr
	}
	commitSeq := uint64(1)
	if state, ok := db.StateToken(); ok && state.CommitSeq != 0 {
		commitSeq = state.CommitSeq
	}
	if _, err := db.reconcileLeafGenerationManifestWithDirLocked(commitSeq); err != nil {
		return stats, false, err
	}
	var currentFileIDs map[uint32]struct{}
	haveCurrentFileIDs := false
	var detachedSealedRawFileIDs map[uint32]struct{}
	reportsCurrent, canFilterDetach := leafPageLogCanFilterSealedDetach(db.leafPageLog)
	var legacyBefore map[uint32]struct{}
	var legacyBeforeOK bool
	if !dryRun {
		if err := db.flushDeferredLeafGenerationManifestLocked(); err != nil {
			return stats, false, err
		}
		db.syncLeafGenerationLedgerManifestRevision()
		if detachSealedCurrentWriters && db.leafPageLog != nil {
			db.mu.RLock()
			hasDetachDebt := manifestHasSealedOrRetiringLeafFiles(db.leafGenerationManifest)
			db.mu.RUnlock()
			if !hasDetachDebt {
				// No sealed or retiring generations have files to detach; skip
				// created-segment inventory while still sampling current writers below.
			} else if !canFilterDetach {
				if !reportsCurrent && leafPageLogReportsLegacyCurrentSegment(db.leafPageLog) {
					if observed, err := db.currentLeafPageLogRawFileIDSet(); err == nil && len(observed) > 0 {
						legacyBefore = observed
						legacyBeforeOK = true
					}
				}
				db.mu.RLock()
				detachedSealedRawFileIDs = collectAllSealedLeafRawFileIDs(db.leafGenerationManifest)
				db.mu.RUnlock()
			} else {
				var err error
				currentFileIDs, err = db.currentLeafPageLogRawFileIDSet()
				if err != nil {
					// Pre-detach snapshot only narrows the candidate set; fall
					// back to all sealed/retiring IDs and require a fresh
					// post-detach snapshot below before demoting or continuing.
					db.mu.RLock()
					detachedSealedRawFileIDs = collectAllSealedLeafRawFileIDs(db.leafGenerationManifest)
					db.mu.RUnlock()
				} else {
					haveCurrentFileIDs = true
					detachCandidates, err := db.leafPageLogCreatedAndCurrentRawFileIDSet(currentFileIDs)
					if err != nil {
						// Fall back to all sealed/retiring IDs when the created-segment
						// inventory fails rather than aborting GC detachment.
						db.mu.RLock()
						detachedSealedRawFileIDs = collectAllSealedLeafRawFileIDs(db.leafGenerationManifest)
						db.mu.RUnlock()
					} else if len(detachCandidates) > 0 {
						db.mu.RLock()
						detachedSealedRawFileIDs = collectActiveSealedLeafRawFileIDs(db.leafGenerationManifest, detachCandidates)
						db.mu.RUnlock()
					}
				}
			}
			if len(detachedSealedRawFileIDs) > 0 {
				if err := detachSealedLeafPageLogSegments(db.leafPageLog, detachedSealedRawFileIDs); err != nil {
					return stats, false, err
				}
				haveCurrentFileIDs = false
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return stats, false, err
	}
	if !haveCurrentFileIDs {
		var err error
		currentFileIDs, err = db.currentLeafPageLogRawFileIDSet()
		if err != nil {
			return stats, false, err
		}
	}
	if len(detachedSealedRawFileIDs) > 0 {
		if reportsCurrent {
			db.demoteSealedLeafLogCurrentWritable(detachedSealedRawFileIDs, currentFileIDs)
		} else if legacyBeforeOK {
			db.demoteDisappearedObservedLeafWriters(legacyBefore, currentFileIDs, detachedSealedRawFileIDs)
		}
	}
	if !dryRun && detachSealedCurrentWriters && reportsCurrent {
		db.reconcileSealedLeafLogCurrentWritable(currentFileIDs)
	}
	// Optimistic root publishers also replace the manifest under db.mu.
	db.mu.RLock()
	// These are the decision builder's unconditional retention cases. They
	// cannot retire or normalize any segment, regardless of root reachability
	// or pins. Inspect the reconciled manifest under the same writer exclusion;
	// do not cache this negative result across producer changes. A rotation
	// after this sample can only defer reclamation until the next pass.
	for _, gen := range db.leafGenerationManifest.Generations {
		if db.leafGenerationHasRemoteSegment(nil, gen) {
			stats.RemoteImmutableSkippedGenerations++
			stats.RemoteImmutableSkippedBytes += db.leafGenerationRemoteBytes(nil, gen)
			continue
		}
		stats.GenerationsTotal++
		switch {
		case gen.State == leafGenerationStateWritable:
			stats.GenerationsWritable++
		case gen.State == leafGenerationStateSealed && leafGenerationRecordIntersectsFileIDSet(gen, currentFileIDs):
			stats.GenerationsLive++
		default:
			db.mu.RUnlock()
			return LeafGenerationGCStats{}, true, nil
		}
	}
	manifestClone := db.leafGenerationManifest.clone()
	db.mu.RUnlock()
	if !dryRun {
		if err := db.sweepOrphanedLeafGenerationRecordLengthIndexes(manifestClone, currentFileIDs); err != nil {
			return stats, false, err
		}
	}
	// The caller still runs immutable manifest revision GC with its own fresh
	// recoverable-root capture. All-current producers do not prove old revision
	// debt absent, and this segment-only shortcut never authorizes a deletion.
	return stats, false, nil
}

func (db *DB) captureLeafGenerationGCScanBasis(snap *Snapshot, limits LeafGenerationMaintenanceLimits) (leafGenerationGCScanBasis, bool, error) {
	var basis leafGenerationGCScanBasis
	if snap == nil || snap.state == nil || snap.state.LeafGenerations == nil {
		return basis, false, nil
	}

	// Optimistic publishers swap the state and manifest under db.mu, so capture
	// the pair under that lock. The teardown read lock protects backing resources
	// from Close; snapshot references handle normal index-generation cutovers.
	db.mu.RLock()
	if err := limits.admitManifest(db.leafGenerationManifest); err != nil {
		db.mu.RUnlock()
		return basis, false, err
	}
	current := db.state.Load()
	var manifest *leafGenerationManifest
	if db.leafGenerationManifest != nil {
		manifest = db.leafGenerationManifest.clone()
	}
	db.mu.RUnlock()

	if current == nil || current.CommitSeq != snap.state.CommitSeq || current.LeafGenerationStateVersion != snap.state.LeafGenerationStateVersion {
		return basis, false, nil
	}
	if manifest == nil {
		return basis, false, nil
	}
	basis.commitSeq = snap.state.CommitSeq
	basis.leafGenerationStateVersion = snap.state.LeafGenerationStateVersion
	basis.manifest = manifest
	return basis, true, nil
}

func (db *DB) leafGenerationGCValidatedManifestClone(basis leafGenerationGCScanBasis) (*leafGenerationManifest, bool) {
	// See captureLeafGenerationGCScanBasis: db.mu serializes manifest swaps from
	// optimistic publishers that share writeMu.RLock with this maintenance path.
	db.mu.RLock()
	defer db.mu.RUnlock()

	current := db.state.Load()
	if current == nil || current.CommitSeq != basis.commitSeq || current.LeafGenerationStateVersion != basis.leafGenerationStateVersion {
		return nil, false
	}
	if !leafGenerationManifestsEqualForGC(basis.manifest, db.leafGenerationManifest) {
		return nil, false
	}
	manifest := db.leafGenerationManifest.clone()
	if manifest == nil {
		return nil, false
	}
	return manifest, true
}

func (db *DB) leafGenerationGCDryRunFromScan(basis leafGenerationGCScanBasis, liveGenerations, recoverableGenerations map[uint64]struct{}, recoverableRoots *RecoverableRootSet) (LeafGenerationGCStats, bool, error) {
	var stats LeafGenerationGCStats

	db.writeMu.Lock()
	runLeafGenerationGCExclusivePhaseHook(true)
	if db.closing.Load() {
		runLeafGenerationGCExclusivePhaseHook(false)
		db.writeMu.Unlock()
		return stats, false, nil
	}
	manifest, ok := db.leafGenerationGCValidatedManifestClone(basis)
	if !ok {
		runLeafGenerationGCExclusivePhaseHook(false)
		db.writeMu.Unlock()
		return stats, true, nil
	}
	currentLeafLogRawFileIDs, currentInventoryComplete, err := db.currentLeafPageLogRawFileIDSetWithCompleteness()
	if err != nil {
		runLeafGenerationGCExclusivePhaseHook(false)
		db.writeMu.Unlock()
		return stats, false, err
	}
	filePaths := db.leafGenerationFilePaths(manifest)
	if err := recoverableRoots.Revalidate(); err != nil {
		runLeafGenerationGCExclusivePhaseHook(false)
		db.writeMu.Unlock()
		if errors.Is(err, ErrRecoverableRootSetStale) {
			return stats, true, nil
		}
		return stats, false, err
	}
	recoverableRoots.Release()
	runLeafGenerationGCExclusivePhaseHook(false)
	db.writeMu.Unlock()

	decision := db.buildLeafGenerationGCDecision(manifest, filePaths, currentLeafLogRawFileIDs, currentInventoryComplete, liveGenerations, recoverableGenerations, basis.commitSeq, true)
	return decision.stats, false, nil
}

func (db *DB) leafGenerationGCApplyScan(basis leafGenerationGCScanBasis, liveGenerations, recoverableGenerations map[uint64]struct{}, recoverableRoots *RecoverableRootSet) (leafGenerationGCAttemptOutcome, error) {
	var outcome leafGenerationGCAttemptOutcome

	db.writeMu.Lock()
	runLeafGenerationGCExclusivePhaseHook(true)
	defer func() {
		runLeafGenerationGCExclusivePhaseHook(false)
		db.writeMu.Unlock()
	}()
	db.durablePublishMu.Lock()
	defer db.durablePublishMu.Unlock()
	if db.closing.Load() {
		return outcome, nil
	}

	manifest, ok := db.leafGenerationGCValidatedManifestClone(basis)
	if !ok {
		return outcome, ErrRecoverableRootSetStale
	}
	currentLeafLogRawFileIDs, currentInventoryComplete, err := db.currentLeafPageLogRawFileIDSetWithCompleteness()
	if err != nil {
		return outcome, err
	}
	if err := recoverableRoots.revalidateWithDurablePublishLockHeld(); err != nil {
		return outcome, err
	}
	filePaths := db.leafGenerationFilePaths(manifest)
	decision := db.buildLeafGenerationGCDecision(manifest, filePaths, currentLeafLogRawFileIDs, currentInventoryComplete, liveGenerations, recoverableGenerations, basis.commitSeq, false)
	outcome.stats = decision.stats
	outcome.retiringRecoverableOnly = decision.retiringRecoverableOnly
	recoverableRoots.Release()

	if len(decision.zombieFileIDs) > 0 {
		for fileID := range decision.zombieFileIDs {
			if err := db.valueLogManager.MarkZombie(fileID); err != nil && !errors.Is(err, valuelog.ErrFileNotFound) {
				return outcome, err
			}
			// A maintenance refresh can discover a previously deleted segment
			// that was never part of a published ValueLogSet. Such a file has no
			// Set release to trigger zombie deletion, so attempt the unpinned
			// removal directly. Snapshot- or identity-pinned files remain marked
			// zombie and are retried by the manager when their final pin releases.
			removed, err := db.valueLogManager.RemoveSegmentIfUnpinned(fileID)
			if err != nil && !errors.Is(err, valuelog.ErrFileNotFound) {
				return outcome, err
			}
			if removed {
				if err := db.removeLeafGenerationRecordLengthIndexBestEffort(page.ValueLogSegmentID(fileID), filePaths); err != nil {
					return outcome, err
				}
			}
		}
		db.evictLeafPageReadCacheFileIDs(decision.zombieFileIDs)
	}

	if decision.intermediateChanged {
		if err := db.replaceLeafGenerationManifest(manifest); err != nil {
			return outcome, err
		}
		db.mu.Lock()
		db.setLeafGenerationManifestLocked(manifest)
		db.mu.Unlock()
	}
	if decision.intermediateChanged || len(decision.zombieFileIDs) > 0 {
		if err := db.publishLeafGenerationState(len(decision.zombieFileIDs) > 0); err != nil {
			return outcome, err
		}
	}
	if len(decision.zombieFileIDs) > 0 && db.valueLogManager != nil {
		// Await any bounded in-flight deletion workers and unlink newly-unpinned
		// zombie segments released by publishLeafGenerationState above so
		// pruneDeletedLeafGenerationRecords observes the completed unlink on disk.
		if err := db.valueLogManager.RemoveUnpinnedZombies(); err != nil {
			return outcome, err
		}
		for fileID := range decision.zombieFileIDs {
			rawFileID := page.ValueLogSegmentID(fileID)
			path := filePaths[rawFileID]
			if path == "" {
				path = leafGenerationFallbackPath(db.dir, rawFileID)
			}
			if path == "" {
				continue
			}
			if _, statErr := os.Stat(path); os.IsNotExist(statErr) {
				if err := db.removeLeafGenerationRecordLengthIndexBestEffort(rawFileID, filePaths); err != nil {
					return outcome, err
				}
			}
		}
	}

	prePrune := manifest.clone()
	manifest, pruned, filesDeleted, err := db.pruneDeletedLeafGenerationRecords(manifest, filePaths)
	if err != nil {
		return outcome, fmt.Errorf("leaf generation gc: prune deleted generation records: %w", err)
	}
	outcome.hasUnprunedDeleted = manifestHasDeletedLeafGenerationRecord(manifest)
	if err := db.sweepOrphanedLeafGenerationRecordLengthIndexes(manifest, currentLeafLogRawFileIDs); err != nil {
		return outcome, err
	}
	if !pruned {
		return outcome, nil
	}
	outcome.stats.GenerationsDeleted = countPrunedLeafGenerations(prePrune, manifest)
	outcome.stats.FilesDeleted = filesDeleted
	if err := db.replaceLeafGenerationManifest(manifest); err != nil {
		return outcome, err
	}
	db.mu.Lock()
	db.setLeafGenerationManifestLocked(manifest)
	db.mu.Unlock()
	return outcome, db.publishLeafGenerationState(false)
}

// PruneDeletedLeafGenerations prunes already-Deleted leaf-generation manifest
// records whose segment files are no longer present on disk and removes their
// auxiliary record-length index files. It performs no index reachability scan
// and never marks live or sealed generations deleted.
func (db *DB) PruneDeletedLeafGenerations() (generationsDeleted int, filesDeleted int, err error) {
	return db.pruneDeletedLeafGenerations(true)
}

// TryPruneDeletedLeafGenerations prunes already-Deleted leaf-generation
// manifest records without waiting for the backend maintenance lock. If another
// operation already holds maintenanceMu, it returns ErrMaintenanceBusy
// immediately.
func (db *DB) TryPruneDeletedLeafGenerations() (generationsDeleted int, filesDeleted int, err error) {
	if db == nil || db.readOnly || !db.indexOuterLeavesInValueLog {
		return 0, 0, nil
	}
	if !db.maintenanceMu.TryLock() {
		return 0, 0, ErrMaintenanceBusy
	}
	defer db.maintenanceMu.Unlock()
	return db.pruneDeletedLeafGenerations(false)
}

func (db *DB) pruneDeletedLeafGenerations(lockMaintenance bool) (generationsDeleted int, filesDeleted int, err error) {
	if db == nil || db.readOnly || !db.indexOuterLeavesInValueLog {
		return 0, 0, nil
	}
	if lockMaintenance {
		db.maintenanceMu.Lock()
		defer db.maintenanceMu.Unlock()
	}
	if err := db.CheckStorageMaintenanceReady(); err != nil {
		return 0, 0, err
	}
	db.teardownMu.RLock()
	if db.closing.Load() {
		db.teardownMu.RUnlock()
		return 0, 0, nil
	}
	db.mu.RLock()
	hasDeleted := manifestHasDeletedLeafGenerationRecord(db.leafGenerationManifest)
	valueLogManager := db.valueLogManager
	db.mu.RUnlock()
	if !hasDeleted {
		db.teardownMu.RUnlock()
		return 0, 0, nil
	}
	if valueLogManager != nil {
		if err := valueLogManager.RemoveUnpinnedZombies(); err != nil {
			db.teardownMu.RUnlock()
			return 0, 0, err
		}
	}
	db.teardownMu.RUnlock()

	db.writeMu.Lock()
	defer db.writeMu.Unlock()
	db.durablePublishMu.Lock()
	defer db.durablePublishMu.Unlock()
	if db.closing.Load() {
		return 0, 0, nil
	}
	db.mu.RLock()
	hasDeleted = manifestHasDeletedLeafGenerationRecord(db.leafGenerationManifest)
	var manifest *leafGenerationManifest
	if hasDeleted {
		manifest = db.leafGenerationManifest.clone()
	}
	db.mu.RUnlock()
	if !hasDeleted || manifest == nil {
		return 0, 0, nil
	}
	filePaths := db.leafGenerationFilePaths(manifest)
	prePrune := manifest.clone()
	prunedManifest, pruned, prunedFiles, err := db.pruneDeletedLeafGenerationRecords(manifest, filePaths)
	if err != nil {
		return 0, 0, fmt.Errorf("leaf generation gc: prune deleted generation records: %w", err)
	}
	if !pruned {
		return 0, 0, nil
	}
	prunedGens := countPrunedLeafGenerations(prePrune, prunedManifest)
	if err := db.replaceLeafGenerationManifest(prunedManifest); err != nil {
		return 0, 0, err
	}
	db.mu.Lock()
	db.setLeafGenerationManifestLocked(prunedManifest)
	db.mu.Unlock()
	if err := db.publishLeafGenerationState(false); err != nil {
		return 0, 0, err
	}
	return prunedGens, prunedFiles, nil
}

func (db *DB) collectRecoverableLeafGenerationIDs(ctx context.Context, roots *RecoverableRootSet, current *leafGenerationView, limits LeafGenerationMaintenanceLimits) (map[uint64]struct{}, error) {
	return db.collectRecoverableLeafGenerationIDsWithVisibleBasis(ctx, roots, nil, nil, limits, current)
}

func (db *DB) collectRecoverableLeafGenerationIDsWithVisibleBasis(ctx context.Context, roots *RecoverableRootSet, visibleState *DBState, visibleBaseFileIDs map[uint32]struct{}, limits LeafGenerationMaintenanceLimits, fallbackCurrent ...*leafGenerationView) (map[uint64]struct{}, error) {
	live, _, err := db.collectRecoverableLeafGenerationIDsWithVisibleBasisBudget(ctx, roots, visibleState, visibleBaseFileIDs, limits, nil, 0, fallbackCurrent...)
	return live, err
}

func (db *DB) collectRecoverableLeafGenerationIDsWithVisibleBasisBudget(ctx context.Context, roots *RecoverableRootSet, visibleState *DBState, visibleBaseFileIDs map[uint32]struct{}, limits LeafGenerationMaintenanceLimits, session *leafGenerationResumeSession, pageBudget int, fallbackCurrent ...*leafGenerationView) (map[uint64]struct{}, int, error) {
	captured := roots.Roots()
	if len(captured) == 0 {
		return nil, 0, ErrRecoverableRootSetStale
	}
	current := (*leafGenerationView)(nil)
	if visibleState != nil {
		current = visibleState.LeafGenerations
	} else if len(fallbackCurrent) > 0 {
		current = fallbackCurrent[0]
	}
	if visibleState == nil {
		return db.collectRecoverableLeafGenerationIDsFromRootsBudget(ctx, roots, captured, current, nil, limits, false, 0, 0, session, pageBudget)
	}
	var uncovered []RecoverableRoot
	for _, root := range captured {
		if root.UserRootPageID == visibleState.RootPageID && root.SystemRootPageID == visibleState.SystemRootPageID {
			continue
		}
		uncovered = append(uncovered, root)
	}
	if len(uncovered) == 0 {
		live, err := roots.leafGenerationIDsForFiles(visibleBaseFileIDs, current)
		return live, 0, err
	}
	return db.collectRecoverableLeafGenerationIDsFromRootsBudget(ctx, roots, uncovered, current, visibleBaseFileIDs, limits, true, visibleState.RootPageID, visibleState.SystemRootPageID, session, pageBudget)
}

func (db *DB) collectRecoverableLeafGenerationIDsFromRoots(ctx context.Context, roots *RecoverableRootSet, targetRoots []RecoverableRoot, current *leafGenerationView, seedFileIDs map[uint32]struct{}, limits LeafGenerationMaintenanceLimits, skipVisible bool, skipUserRootID, skipSystemRootID uint64) (map[uint64]struct{}, error) {
	live, _, err := db.collectRecoverableLeafGenerationIDsFromRootsBudget(ctx, roots, targetRoots, current, seedFileIDs, limits, skipVisible, skipUserRootID, skipSystemRootID, nil, 0)
	return live, err
}

func (db *DB) collectRecoverableLeafGenerationIDsFromRootsBudget(ctx context.Context, roots *RecoverableRootSet, targetRoots []RecoverableRoot, current *leafGenerationView, seedFileIDs map[uint32]struct{}, limits LeafGenerationMaintenanceLimits, skipVisible bool, skipUserRootID, skipSystemRootID uint64, session *leafGenerationResumeSession, pageBudget int) (map[uint64]struct{}, int, error) {
	if len(targetRoots) == 0 {
		live, err := roots.leafGenerationIDsForFiles(seedFileIDs, current)
		return live, 0, err
	}
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	primary := targetRoots[0]
	if skipVisible && skipSystemRootID != 0 {
		for _, root := range targetRoots {
			if root.SystemRootPageID != skipSystemRootID {
				primary = root
				break
			}
		}
	}
	snap := roots.AcquireSnapshotForRoot(primary)
	if snap == nil {
		return nil, 0, ErrRecoverableRootSetStale
	}
	if err := limits.admitSnapshot(ctx, snap); err != nil {
		_ = snap.Close()
		return nil, 0, err
	}
	scanOpts := maintenanceReachabilityScanOptions{
		Collectors:       maintenanceReachabilityLeafFileIDs,
		resumeSession:    session,
		resumePageBudget: pageBudget,
	}
	if skipVisible {
		// Build the exact uncovered root frontier explicitly so default root
		// discovery never re-walks an already-covered visible user or system
		// root while still expanding collection descriptors under each changed
		// system root.
		seen := make(map[uint64]struct{}, len(targetRoots)*2)
		seenSystemRoots := make(map[uint64]struct{}, len(targetRoots))
		explicit := make([]uint64, 0, len(targetRoots)*2)
		addRoot := func(id uint64) {
			if id == 0 || id == skipUserRootID || id == skipSystemRootID {
				return
			}
			if _, ok := seen[id]; ok {
				return
			}
			seen[id] = struct{}{}
			explicit = append(explicit, id)
		}
		for _, root := range targetRoots {
			addRoot(root.UserRootPageID)
			sysID := root.SystemRootPageID
			if sysID == 0 || sysID == skipSystemRootID {
				continue
			}
			if _, ok := seenSystemRoots[sysID]; ok {
				continue
			}
			seenSystemRoots[sysID] = struct{}{}
			expanded, err := collectMaintenanceRootsForSystemRootWithContext(ctx, snap.idx.pager, &snap.reader, sysID)
			if err != nil {
				_ = snap.Close()
				return nil, 0, err
			}
			for _, mroot := range expanded {
				addRoot(mroot.rootID)
			}
		}
		if len(explicit) == 0 {
			if closeErr := snap.Close(); closeErr != nil {
				return nil, 0, closeErr
			}
			live, err := roots.leafGenerationIDsForFiles(seedFileIDs, current)
			return live, 0, err
		}
		scanOpts.ExplicitRootIDs = explicit
	} else {
		protectedRootIDs := make([]uint64, 0, len(targetRoots))
		protectedSystemRootIDs := make([]uint64, 0, len(targetRoots))
		for _, root := range targetRoots {
			protectedRootIDs = append(protectedRootIDs, root.UserRootPageID)
			protectedSystemRootIDs = append(protectedSystemRootIDs, root.SystemRootPageID)
		}
		scanOpts.ProtectedRootIDs = protectedRootIDs
		scanOpts.ProtectedSystemRootIDs = protectedSystemRootIDs
	}
	scan, err := db.maintenanceReachabilityScan(ctx, snap, scanOpts)
	closeErr := snap.Close()
	if err != nil {
		return nil, scan.resumeStored, err
	}
	if closeErr != nil {
		return nil, scan.resumeStored, closeErr
	}
	fileIDs := scan.leafFileIDs
	if len(seedFileIDs) > 0 {
		merged := make(map[uint32]struct{}, len(seedFileIDs)+len(scan.leafFileIDs))
		for fileID := range seedFileIDs {
			if fileID != 0 {
				merged[fileID] = struct{}{}
			}
		}
		for fileID := range scan.leafFileIDs {
			if fileID != 0 {
				merged[fileID] = struct{}{}
			}
		}
		fileIDs = merged
	}
	live, err := roots.leafGenerationIDsForFiles(fileIDs, current)
	return live, scan.resumeStored, err
}

func (db *DB) buildLeafGenerationGCDecision(manifest *leafGenerationManifest, filePaths map[uint32]string, currentLeafLogRawFileIDs map[uint32]struct{}, currentInventoryComplete bool, liveGenerations, recoverableGenerations map[uint64]struct{}, currentCommitSeq uint64, dryRun bool) leafGenerationGCDecision {
	decision := leafGenerationGCDecision{zombieFileIDs: make(map[uint32]struct{})}
	activeFileRefs := leafGenerationActiveFileRefCounts(manifest)
	for i := range manifest.Generations {
		gen := &manifest.Generations[i]
		if db.leafGenerationHasRemoteSegment(nil, *gen) {
			decision.stats.RemoteImmutableSkippedGenerations++
			decision.stats.RemoteImmutableSkippedBytes += db.leafGenerationRemoteBytes(nil, *gen)
			continue
		}
		genBytes := int64(0)
		genBytesKnown := false
		loadGenBytes := func() int64 {
			if !genBytesKnown {
				genBytes = leafGenerationRecordBytesTotal(*gen, filePaths, db.reportError)
				genBytesKnown = true
			}
			return genBytes
		}
		decision.stats.GenerationsTotal++
		if gen.State == leafGenerationStateDeleted {
			// Zombie state is in-memory only. After a reopen, deleted manifest records
			// whose files are still present must be marked zombie again so deletion is
			// retried, unless another active generation has legitimately reused the ID
			// or the installed leaf-page log cannot prove it holds no open writer.
			if !currentInventoryComplete {
				continue
			}
			seenFiles := make(map[uint32]struct{}, len(gen.FileIDs))
			for _, fileID := range gen.FileIDs {
				if fileID == 0 {
					continue
				}
				if _, seen := seenFiles[fileID]; seen {
					continue
				}
				seenFiles[fileID] = struct{}{}
				if activeFileRefs[fileID] > 0 {
					continue
				}
				if _, current := currentLeafLogRawFileIDs[fileID]; current {
					continue
				}
				decision.zombieFileIDs[page.ValueLogFileID(fileID)] = struct{}{}
			}
			continue
		}
		if gen.State == leafGenerationStateWritable {
			decision.stats.GenerationsWritable++
			continue
		}
		// Multiple physical leaf-log append writers can be current at once while
		// the generation manifest still records one file per generation. A sealed
		// generation that owns an active current writer must not be zombied just
		// because the current root no longer references its older pages; future
		// appends may still land in that file until the lane rotates or closes.
		if leafGenerationRecordIntersectsFileIDSet(*gen, currentLeafLogRawFileIDs) {
			decision.stats.GenerationsLive++
			if gen.State != leafGenerationStateSealed {
				gen.State = leafGenerationStateSealed
				decision.intermediateChanged = true
			}
			continue
		}
		if _, ok := liveGenerations[gen.GenerationID]; ok {
			decision.stats.GenerationsLive++
			if gen.State != leafGenerationStateSealed {
				gen.State = leafGenerationStateSealed
				decision.intermediateChanged = true
			}
			continue
		}
		// A generation referenced only by an independently recoverable root is
		// retained debt, not part of the currently visible tree. Keep it retiring
		// so a later pass can reclaim it after every durable fallback advances.
		if _, ok := recoverableGenerations[gen.GenerationID]; ok {
			decision.stats.GenerationsRetiring++
			if currentInventoryComplete && db.leafGenerationPins.count(gen.GenerationID) == 0 {
				decision.retiringRecoverableOnly = true
			}
			if currentInventoryComplete && gen.State != leafGenerationStateRetiring {
				gen.State = leafGenerationStateRetiring
				if currentCommitSeq > gen.RetiredCommitSeq {
					gen.RetiredCommitSeq = currentCommitSeq
				}
				decision.intermediateChanged = true
			}
			continue
		}
		if db.leafGenerationPins.count(gen.GenerationID) > 0 {
			decision.stats.GenerationsRetiring++
			if currentInventoryComplete && gen.State != leafGenerationStateRetiring {
				gen.State = leafGenerationStateRetiring
				if currentCommitSeq > gen.RetiredCommitSeq {
					gen.RetiredCommitSeq = currentCommitSeq
				}
				decision.intermediateChanged = true
			}
			continue
		}
		// When the installed leaf-page log cannot report a complete current-segment
		// inventory (for example, a legacy CurrentValueLogSegment-only reporter, a
		// non-reporting log, or a lane group containing a non-reporting lane), an
		// unreported writer may still append to this generation. Defer deletion and
		// preserve its current state rather than unlinking an open segment.
		if !currentInventoryComplete {
			if gen.State == leafGenerationStateRetiring {
				decision.stats.GenerationsRetiring++
			} else {
				decision.stats.GenerationsLive++
			}
			continue
		}
		decision.stats.GenerationsEligible++
		if bytes := loadGenBytes(); bytes > 0 {
			decision.stats.BytesEligible += bytes
		}
		if dryRun {
			continue
		}
		if gen.State != leafGenerationStateDeleted {
			gen.State = leafGenerationStateDeleted
			if currentCommitSeq > gen.DeletedCommitSeq {
				gen.DeletedCommitSeq = currentCommitSeq
			}
			if bytes := loadGenBytes(); bytes > 0 {
				decision.stats.BytesDeleted += bytes
			}
			seenFiles := make(map[uint32]struct{}, len(gen.FileIDs))
			for _, fileID := range gen.FileIDs {
				if fileID == 0 {
					continue
				}
				if _, seen := seenFiles[fileID]; seen {
					continue
				}
				seenFiles[fileID] = struct{}{}
				// Malformed legacy manifests may mention a physical leaf segment in
				// more than one active generation. Deleting this generation must not
				// unlink a segment another active generation still references, but it
				// should still reclaim the file when this pass deletes the final active
				// reference.
				if activeFileRefs[fileID] > 0 {
					activeFileRefs[fileID]--
				}
				if activeFileRefs[fileID] > 0 {
					continue
				}
				decision.zombieFileIDs[page.ValueLogFileID(fileID)] = struct{}{}
			}
			decision.intermediateChanged = true
		}
	}
	return decision
}

func leafGenerationManifestsEqualForGC(a, b *leafGenerationManifest) bool {
	if a == nil || b == nil {
		return a == b
	}
	if a.Version != b.Version || a.CurrentGenerationID != b.CurrentGenerationID || a.NextGenerationID != b.NextGenerationID || len(a.Generations) != len(b.Generations) {
		return false
	}
	for i := range a.Generations {
		ag, bg := a.Generations[i], b.Generations[i]
		if ag.GenerationID != bg.GenerationID || ag.State != bg.State || ag.CreatedCommitSeq != bg.CreatedCommitSeq || ag.SealedCommitSeq != bg.SealedCommitSeq || ag.RetiredCommitSeq != bg.RetiredCommitSeq || ag.DeletedCommitSeq != bg.DeletedCommitSeq || ag.PublishedCommitSeq != bg.PublishedCommitSeq {
			return false
		}
		if !leafGenerationFileIDsEqualForGC(ag.FileIDs, bg.FileIDs) {
			return false
		}
	}
	return true
}

func leafGenerationFileIDsEqualForGC(a, b []uint32) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func (db *DB) currentLeafPageLogRawFileIDSetWithCompleteness() (map[uint32]struct{}, bool, error) {
	if db == nil || db.leafPageLog == nil {
		return nil, true, nil
	}
	complete := leafPageLogReportsCurrentSegments(db.leafPageLog)
	current, err := db.currentLeafPageLogRawFileIDSet()
	if err != nil {
		return nil, false, err
	}
	return current, complete, nil
}

func (db *DB) currentLeafPageLogRawFileIDSet() (map[uint32]struct{}, error) {
	if db == nil || db.leafPageLog == nil {
		return nil, nil
	}
	segments, err := leafPageLogCurrentSegments(db.leafPageLog)
	if err != nil {
		return nil, err
	}
	if len(segments) == 0 {
		return nil, nil
	}
	out := make(map[uint32]struct{}, len(segments))
	for _, seg := range segments {
		rawFileID, ok := rawLeafGenerationFileID(seg.FileID)
		if !ok {
			continue
		}
		out[rawFileID] = struct{}{}
	}
	if len(out) == 0 {
		return nil, nil
	}
	return out, nil
}

func leafGenerationRecordIntersectsFileIDSet(gen leafGenerationRecord, fileIDs map[uint32]struct{}) bool {
	if len(fileIDs) == 0 || len(gen.FileIDs) == 0 {
		return false
	}
	for _, fileID := range gen.FileIDs {
		if _, ok := fileIDs[fileID]; ok {
			return true
		}
	}
	return false
}

func leafGenerationActiveFileRefCounts(manifest *leafGenerationManifest) map[uint32]int {
	counts := make(map[uint32]int)
	if manifest == nil {
		return counts
	}
	for _, gen := range manifest.Generations {
		if gen.State == leafGenerationStateDeleted {
			continue
		}
		seen := make(map[uint32]struct{}, len(gen.FileIDs))
		for _, fileID := range gen.FileIDs {
			if fileID == 0 {
				continue
			}
			if _, ok := seen[fileID]; ok {
				continue
			}
			seen[fileID] = struct{}{}
			counts[fileID]++
		}
	}
	return counts
}

func recoverableRootsMatchSnapshotVisible(roots *RecoverableRootSet, state *DBState) bool {
	if roots == nil || state == nil {
		return false
	}
	captured := roots.Roots()
	if len(captured) == 0 {
		return false
	}
	for _, root := range captured {
		if root.UserRootPageID != state.RootPageID || root.SystemRootPageID != state.SystemRootPageID {
			return false
		}
	}
	return true
}

func collectLiveLeafGenerationIDs(ctx context.Context, snap *Snapshot, protectedRootIDs, protectedSystemRootIDs []uint64) (map[uint64]struct{}, error) {
	live, _, err := collectLiveLeafGenerationIDsAndFiles(ctx, snap, protectedRootIDs, protectedSystemRootIDs)
	return live, err
}

func collectLiveLeafGenerationIDsAndFiles(ctx context.Context, snap *Snapshot, protectedRootIDs, protectedSystemRootIDs []uint64) (map[uint64]struct{}, map[uint32]struct{}, error) {
	live, files, _, err := collectLiveLeafGenerationIDsAndBaseFiles(ctx, snap, protectedRootIDs, protectedSystemRootIDs)
	return live, files, err
}

func collectLiveLeafGenerationIDsAndBaseFiles(ctx context.Context, snap *Snapshot, protectedRootIDs, protectedSystemRootIDs []uint64) (map[uint64]struct{}, map[uint32]struct{}, map[uint32]struct{}, error) {
	live, files, baseFiles, _, _, err := collectLiveLeafGenerationIDsAndBaseFilesWithBudget(ctx, snap, protectedRootIDs, protectedSystemRootIDs, nil, 0)
	return live, files, baseFiles, err
}

func collectLiveLeafGenerationIDsAndBaseFilesWithBudget(ctx context.Context, snap *Snapshot, protectedRootIDs, protectedSystemRootIDs []uint64, session *leafGenerationResumeSession, pageBudget int) (map[uint64]struct{}, map[uint32]struct{}, map[uint32]struct{}, uint64, int, error) {
	live := make(map[uint64]struct{})
	if snap == nil || snap.db == nil || snap.state == nil || snap.state.LeafGenerations == nil || snap.idx == nil || snap.idx.pager == nil {
		return live, nil, nil, 0, 0, nil
	}
	// GC deletion must not trust the non-reallocation-safe subtree cache. Walk
	// only internal index pages (zero leaf_vlog reads/decryptions) using the
	// optional bounded, SetOnReusePage-invalidated resume session so bounded
	// slices converge monotonically across CommitSeq advances.
	runLeafGenerationLiveScanHook()
	scan, err := snap.db.maintenanceReachabilityScan(ctx, snap, maintenanceReachabilityScanOptions{
		Collectors:              maintenanceReachabilityLeafFileIDs,
		ProtectedRootIDs:        protectedRootIDs,
		ProtectedSystemRootIDs:  protectedSystemRootIDs,
		DisableLeafSubtreeCache: true,
		resumeSession:           session,
		resumePageBudget:        pageBudget,
	})
	if err != nil {
		return nil, nil, nil, scan.counters.PagesVisited, scan.resumeStored, err
	}
	view := snap.state.LeafGenerations
	unresolved := make(map[uint32]struct{}, len(scan.leafFileIDs))
	for fileID := range scan.leafFileIDs {
		if fileID != 0 {
			unresolved[fileID] = struct{}{}
		}
	}
	if view.sourceManifest != nil {
		for _, gen := range view.sourceManifest.Generations {
			for _, fid := range gen.FileIDs {
				if _, ok := scan.leafFileIDs[fid]; !ok {
					continue
				}
				live[gen.GenerationID] = struct{}{}
				delete(unresolved, fid)
			}
		}
	}
	for fileID := range unresolved {
		if genID, ok := view.FileToGeneration[fileID]; ok && genID != 0 {
			live[genID] = struct{}{}
			delete(unresolved, fileID)
		}
	}
	if len(unresolved) > 0 {
		for fileID := range unresolved {
			return nil, nil, nil, scan.counters.PagesVisited, scan.resumeStored, fmt.Errorf("leaf generation gc: missing generation for live leaf file %d", fileID)
		}
	}
	return live, scan.leafFileIDs, scan.baseLeafFileIDs, scan.counters.PagesVisited, scan.resumeStored, nil
}

func (db *DB) leafGenerationFilePaths(manifest *leafGenerationManifest) map[uint32]string {
	paths := make(map[uint32]string)
	if db == nil || manifest == nil || db.valueLogManager == nil {
		return paths
	}
	set := db.valueLogManager.CurrentSetNoRefresh()
	if set == nil {
		return paths
	}
	defer func() { _ = db.valueLogManager.Release(set) }()
	for _, gen := range manifest.Generations {
		for _, fileID := range gen.FileIDs {
			if fileID == 0 {
				continue
			}
			if f := set.Files[page.ValueLogFileID(fileID)]; f != nil && f.Path != "" {
				paths[fileID] = f.Path
				continue
			}
			paths[fileID] = leafGenerationFallbackPath(db.dir, fileID)
		}
	}
	return paths
}

func leafGenerationFallbackPath(rootDir string, fileID uint32) string {
	if rootDir == "" || fileID == 0 {
		return ""
	}
	lane, seq := valuelog.DecodeFileID(fileID)
	return filepath.Join(LeafLogDirPath(rootDir), fmt.Sprintf("value-l%d-%06d.log", lane, seq))
}

func leafGenerationRecordBytesTotal(gen leafGenerationRecord, filePaths map[uint32]string, report func(error)) int64 {
	var total int64
	for _, fileID := range gen.FileIDs {
		if fileID == 0 {
			continue
		}
		path := filePaths[fileID]
		if path == "" {
			continue
		}
		info, err := os.Stat(path)
		if err != nil {
			if report != nil && !os.IsNotExist(err) {
				report(fmt.Errorf("treedb: stat leaf generation file %d (%s): %w", fileID, path, err))
			}
			continue
		}
		total += info.Size()
	}
	return total
}

func (db *DB) pruneDeletedLeafGenerationRecords(manifest *leafGenerationManifest, filePaths map[uint32]string) (*leafGenerationManifest, bool, int, error) {
	if manifest == nil {
		return nil, false, 0, nil
	}
	pruned := false
	filesDeleted := 0
	var prunedFileIDs []uint32
	for _, gen := range manifest.Generations {
		if gen.State != leafGenerationStateDeleted || !leafGenerationFilesMissing(gen.FileIDs, filePaths) {
			continue
		}
		pruned = true
		filesDeleted += len(gen.FileIDs)
		prunedFileIDs = append(prunedFileIDs, gen.FileIDs...)
	}
	if !pruned {
		return manifest, false, 0, nil
	}
	if err := db.removeLeafGenerationRecordLengthIndexes(prunedFileIDs); err != nil {
		return manifest, false, 0, err
	}
	// The input may already back a published view. Pruning must not mutate it.
	next := manifest.clone()
	kept := next.Generations[:0]
	for _, gen := range next.Generations {
		if gen.State == leafGenerationStateDeleted && leafGenerationFilesMissing(gen.FileIDs, filePaths) {
			continue
		}
		kept = append(kept, gen)
	}
	next.Generations = kept
	return next, true, filesDeleted, nil
}

func (db *DB) removeLeafGenerationRecordLengthIndexes(fileIDs []uint32) error {
	if db == nil || len(fileIDs) == 0 {
		return nil
	}
	var errs []error
	for _, fileID := range fileIDs {
		if fileID == 0 {
			continue
		}
		path := leafGenerationRecordLengthIndexPath(db.dir, fileID)
		_, err := removePersistentFile(filepath.Dir(path), path, durabilitycut.ResourceAuxiliary)
		if err != nil {
			errs = append(errs, fmt.Errorf("remove leaf generation record-length index %d (%s): %w", fileID, path, err))
			continue
		}
		db.leafGenerationRecordLengthMu.Lock()
		delete(db.leafGenerationRecordLengthByFile, fileID)
		db.leafGenerationRecordLengthMu.Unlock()
	}
	return errors.Join(errs...)
}

func (db *DB) removeLeafGenerationRecordLengthIndexBestEffort(rawFileID uint32, filePaths map[uint32]string) error {
	if db == nil || rawFileID == 0 {
		return nil
	}
	var sidecarPath string
	if path := filePaths[rawFileID]; path != "" {
		sidecarPath = path + leafGenerationRecordLengthIndexSuffix
	} else {
		sidecarPath = leafGenerationRecordLengthIndexPath(db.dir, rawFileID)
	}
	if sidecarPath == "" {
		return nil
	}
	if err := removePersistentFileBestEffort(filepath.Dir(sidecarPath), sidecarPath, durabilitycut.ResourceAuxiliary); err != nil {
		return err
	}
	db.leafGenerationRecordLengthMu.Lock()
	delete(db.leafGenerationRecordLengthByFile, rawFileID)
	db.leafGenerationRecordLengthMu.Unlock()
	return nil
}

func (db *DB) sweepOrphanedLeafGenerationRecordLengthIndexes(manifest *leafGenerationManifest, currentLeafLogRawFileIDs map[uint32]struct{}) error {
	if db == nil || db.readOnly || db.dir == "" {
		return nil
	}
	leafDir := LeafLogDirPath(db.dir)
	entries, err := os.ReadDir(leafDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return nil
	}
	existingLogs := make(map[string]struct{}, len(entries))
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if strings.HasSuffix(name, ".log") {
			existingLogs[name] = struct{}{}
		}
	}
	var manifestFileIDs map[uint32]struct{}
	if manifest != nil {
		manifestFileIDs = make(map[uint32]struct{}, len(manifest.Generations))
		for _, gen := range manifest.Generations {
			for _, fid := range gen.FileIDs {
				if fid != 0 {
					manifestFileIDs[fid] = struct{}{}
				}
			}
		}
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if !strings.HasSuffix(name, leafGenerationRecordLengthIndexSuffix) {
			continue
		}
		logName := strings.TrimSuffix(name, leafGenerationRecordLengthIndexSuffix)
		lane, seq, ok := parseLeafGenerationBootstrapFileName(logName)
		if !ok {
			continue
		}
		if _, exists := existingLogs[logName]; exists {
			continue
		}
		rawFileID, err := valuelog.EncodeSegmentID(lane, seq)
		if err != nil || rawFileID == 0 {
			continue
		}
		if _, inManifest := manifestFileIDs[rawFileID]; inManifest {
			continue
		}
		if _, isCurrent := currentLeafLogRawFileIDs[rawFileID]; isCurrent {
			continue
		}
		if db.valueLogManager != nil && db.valueLogManager.HasRemoteSegment(page.ValueLogFileID(rawFileID)) {
			continue
		}
		logPath := filepath.Join(leafDir, logName)
		if _, statErr := os.Stat(logPath); !os.IsNotExist(statErr) {
			continue
		}
		sidecarPath := filepath.Join(leafDir, name)
		if err := removePersistentFileBestEffort(leafDir, sidecarPath, durabilitycut.ResourceAuxiliary); err != nil {
			return err
		}
		db.leafGenerationRecordLengthMu.Lock()
		delete(db.leafGenerationRecordLengthByFile, rawFileID)
		db.leafGenerationRecordLengthMu.Unlock()
	}
	return nil
}

func leafGenerationFilesMissing(fileIDs []uint32, filePaths map[uint32]string) bool {
	if len(fileIDs) == 0 {
		return true
	}
	for _, fileID := range fileIDs {
		path := filePaths[fileID]
		if path == "" {
			return false
		}
		if _, err := os.Stat(path); err == nil {
			return false
		} else if !os.IsNotExist(err) {
			return false
		}
	}
	return true
}

func countPrunedLeafGenerations(before, after *leafGenerationManifest) int {
	if before == nil {
		return 0
	}
	afterSet := make(map[uint64]struct{})
	if after != nil {
		for _, gen := range after.Generations {
			afterSet[gen.GenerationID] = struct{}{}
		}
	}
	count := 0
	for _, gen := range before.Generations {
		if gen.State != leafGenerationStateDeleted {
			continue
		}
		if _, ok := afterSet[gen.GenerationID]; ok {
			continue
		}
		count++
	}
	return count
}

func (db *DB) publishLeafGenerationState(refreshValueLogSet bool) error {
	if db == nil {
		return nil
	}
	db.rootReuseMu.Lock()
	defer db.rootReuseMu.Unlock()
	db.mu.Lock()
	defer db.mu.Unlock()
	oldState := db.state.Load()
	if oldState == nil {
		return nil
	}

	var valueLogSet = oldState.ValueLogSet
	if refreshValueLogSet {
		if db.valueLogManager != nil {
			if err := db.valueLogManager.Refresh(); err != nil {
				return err
			}
			valueLogSet = db.valueLogManager.CurrentSetNoRefresh()
		}
	} else if valueLogSet != nil && db.valueLogManager != nil {
		db.valueLogManager.Acquire(valueLogSet)
	}

	// Keep atomic counters aligned even for tests that assign
	// db.leafGenerationManifest directly before calling publishLeafGenerationState.
	db.setLeafGenerationManifestLocked(db.leafGenerationManifest)
	newState := &DBState{
		primaryRoot:       oldState.primaryRoot,
		CommitSeq:         oldState.CommitSeq,
		RootPageID:        oldState.RootPageID,
		SystemRootPageID:  oldState.SystemRootPageID,
		AppliedCommandLSN: oldState.AppliedCommandLSN,
		MaxEntryRevision:  oldState.MaxEntryRevision,
		ValueLogSet:       valueLogSet,
		LeafGenerations:   db.currentLeafGenerationView(),
	}
	if newState.LeafGenerations != nil {
		db.leafGenerationStateVersion++
		newState.LeafGenerationStateVersion = db.leafGenerationStateVersion
	} else {
		newState.LeafGenerationStateVersion = oldState.LeafGenerationStateVersion
	}
	db.state.Store(newState)
	db.publishSnapshotView(db.idx.Load(), newState, db.valueLogManager, nil)
	db.advanceLeafGenerationLedgerManifestPublish(oldState, newState, db.leafGenerationManifest)
	if oldState.ValueLogSet != nil && db.valueLogManager != nil {
		return db.valueLogManager.Release(oldState.ValueLogSet)
	}
	return nil
}
