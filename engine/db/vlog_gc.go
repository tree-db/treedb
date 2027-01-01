package db

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"

	"treedb.dev/internal/valuelog"
)

// valueLogKeepRecentSegmentsPerLane bounds how aggressively GC/rewrite may mark
// segments zombie while writers are online. In cached mode, new value-log
// segments can be created/rotated after a protected-path snapshot is taken but
// before reachability is re-evaluated; keeping a small recent window prevents
// deleting freshly rotated segments that may still back in-memory pointers.
const valueLogKeepRecentSegmentsPerLane = 2

// ErrValueLogZombieDeferred reports that MarkValueLogZombie retained the
// requested segment because it is still reachable or otherwise protected.
// Callers should keep their cleanup record and retry after recovery roots or
// other lifecycle pins advance.
var ErrValueLogZombieDeferred = errors.New("treedb: value-log zombie marking deferred")

// valueLogGCPostRefreshCurrentSetNoRefresh is a narrow test seam for the
// no-refresh inventory read following Refresh.
var valueLogGCPostRefreshCurrentSetNoRefresh = func(vm *valuelog.Manager) *valuelog.Set {
	return vm.CurrentSetNoRefresh()
}

var valueLogGCPostScanHook struct {
	mu sync.Mutex
	fn func()
}

func registerValueLogGCPostScanHook(hook func()) func() {
	valueLogGCPostScanHook.mu.Lock()
	prev := valueLogGCPostScanHook.fn
	valueLogGCPostScanHook.fn = hook
	valueLogGCPostScanHook.mu.Unlock()
	return func() {
		valueLogGCPostScanHook.mu.Lock()
		valueLogGCPostScanHook.fn = prev
		valueLogGCPostScanHook.mu.Unlock()
	}
}

func hasValueLogGCPostScanHook() bool {
	valueLogGCPostScanHook.mu.Lock()
	set := valueLogGCPostScanHook.fn != nil
	valueLogGCPostScanHook.mu.Unlock()
	return set
}

func runValueLogGCPostScanHook() {
	valueLogGCPostScanHook.mu.Lock()
	hook := valueLogGCPostScanHook.fn
	valueLogGCPostScanHook.mu.Unlock()
	if hook != nil {
		hook()
	}
}

// ValueLogGCOptions controls value-log garbage collection.
type ValueLogGCOptions struct {
	DryRun bool
	// ProtectedPaths preserves legacy callers that provide a single merged set
	// of protected paths. Prefer the specific ProtectedInUsePaths and
	// ProtectedRetainedPaths fields for blocker classification.
	ProtectedPaths []string
	// ProtectedInUsePaths are paths that may still be referenced by mutable
	// in-memory state during online maintenance.
	ProtectedInUsePaths []string
	// ProtectedRetainedPaths are paths pinned by pointer lifecycle retention.
	ProtectedRetainedPaths []string
	// ObservedSourceFileIDs enables per-classification probe counters for a
	// caller-provided subset of segment IDs (for example, rewrite-selected
	// source segments). IDs not present in the current set are ignored.
	ObservedSourceFileIDs []uint32
	// When non-nil with DryRun, ValueLogGC records referenced and local
	// unreferenced observed source file IDs from the single scan.
	ObservedSourceReferencedOut   *[]uint32
	ObservedSourceUnreferencedOut *[]uint32
	// ObservedSourceAssumeUnreferenced indicates ObservedSourceFileIDs are
	// already known to be unreferenced. When true, ValueLogGC skips the
	// reachability scan and only classifies (and, if !DryRun, zombifies) the
	// observed IDs; it does not attempt to reclaim other segments.
	ObservedSourceAssumeUnreferenced bool
	// ObservedSourceReclaimActive permits observed-only GC to reclaim an
	// otherwise-active segment. Callers must first prove the source is
	// unreferenced and fence cached writers past the source.
	ObservedSourceReclaimActive bool
	// observedSourceMissingIsError preserves MarkValueLogZombie's historical
	// missing-manager signal without changing rewrite cleanup's documented
	// best-effort treatment of already-retired observed IDs.
	observedSourceMissingIsError bool
	// observedSourceOutcomeOut optionally records per-ID status for
	// observed-only MarkValueLogZombies calls (nil = eligible/marked,
	// ErrFileNotFound = missing from manager, ErrValueLogZombieDeferred =
	// referenced/active/protected/remote).
	observedSourceOutcomeOut map[uint32]error
	// maxStaleRetries allows internal maintenance callers (such as
	// CompactStorage) to configure the retry budget when concurrent foreground
	// writes advance CommitSeq during GC. Zero preserves the default 1 retry
	// (2 attempts total) for direct ValueLogGC callers.
	maxStaleRetries int
}

// ValueLogGCStats summarizes value-log GC work.
type ValueLogGCStats struct {
	SegmentsTotal                           int
	SegmentsReferenced                      int
	SegmentsActive                          int
	SegmentsProtected                       int
	SegmentsProtectedInUse                  int
	SegmentsProtectedRetained               int
	SegmentsProtectedOverlap                int
	SegmentsProtectedOther                  int
	SegmentsEligible                        int
	SegmentsDeleted                         int
	SegmentsPending                         int
	BytesTotal                              int64
	BytesReferenced                         int64
	BytesActive                             int64
	BytesProtected                          int64
	BytesProtectedInUse                     int64
	BytesProtectedRetained                  int64
	BytesProtectedOverlap                   int64
	BytesProtectedOther                     int64
	BytesEligible                           int64
	BytesDeleted                            int64
	BytesPending                            int64
	ObservedSourceSegments                  int
	ObservedSourceSegmentsReferenced        int
	ObservedSourceSegmentsActive            int
	ObservedSourceSegmentsProtected         int
	ObservedSourceSegmentsProtectedInUse    int
	ObservedSourceSegmentsProtectedRetained int
	ObservedSourceSegmentsProtectedOverlap  int
	ObservedSourceSegmentsProtectedOther    int
	ObservedSourceSegmentsEligible          int
	ObservedSourceSegmentsDeleted           int
	ObservedSourceSegmentsPending           int
	ObservedSourceBytes                     int64
	ObservedSourceBytesReferenced           int64
	ObservedSourceBytesActive               int64
	ObservedSourceBytesProtected            int64
	ObservedSourceBytesProtectedInUse       int64
	ObservedSourceBytesProtectedRetained    int64
	ObservedSourceBytesProtectedOverlap     int64
	ObservedSourceBytesProtectedOther       int64
	ObservedSourceBytesEligible             int64
	ObservedSourceBytesDeleted              int64
	ObservedSourceBytesPending              int64
	RemoteImmutableSkippedSegments          int
	RemoteImmutableSkippedBytes             int64
	// AbortedStaleScan reports that ValueLogGC exited without deleting any
	// segments because concurrent commits invalidated every bounded scan
	// attempt. Callers should not treat this as a clean zero-debt no-op.
	AbortedStaleScan bool
}

// ValueLogGC deletes fully-unreferenced value-log segments from value_vlog.
//
// It scans the user + system trees for value-log pointers, computes referenced
// value_vlog segments, and removes segments that are:
//   - not referenced,
//   - not the currently-active segment per lane,
//   - and not pinned by active snapshots.
func (db *DB) ValueLogGC(ctx context.Context, opts ValueLogGCOptions) (ValueLogGCStats, error) {
	return db.valueLogGC(ctx, opts, true)
}

func (db *DB) valueLogGC(ctx context.Context, opts ValueLogGCOptions, lockMaintenance bool) (ValueLogGCStats, error) {
	var stats ValueLogGCStats
	if db == nil {
		return stats, fmt.Errorf("missing db")
	}
	if db.readOnly && !opts.DryRun {
		return stats, ErrReadOnly
	}
	if !opts.DryRun {
		if err := db.commandWALPoisonedError(); err != nil {
			return stats, err
		}
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if lockMaintenance {
		if hook := db.testStorageMaintenanceBeforeLockHook; hook != nil {
			hook("value-log-gc")
		}
		if err := db.lockMaintenanceContext(ctx); err != nil {
			return stats, err
		}
		defer db.maintenanceMu.Unlock()
	}
	if !opts.DryRun {
		if err := db.CheckStorageMaintenanceReady(); err != nil {
			return stats, err
		}
		if hook := db.testStorageMaintenanceAfterLockHook; hook != nil {
			if err := hook("value-log-gc"); err != nil {
				return stats, err
			}
		}
	}
	observedOnly := len(opts.ObservedSourceFileIDs) > 0 && opts.ObservedSourceAssumeUnreferenced
	staleRetriesRemaining := 1
	if opts.maxStaleRetries > 0 {
		staleRetriesRemaining = opts.maxStaleRetries
	}
	allowFinalDriftRetry := !observedOnly && !opts.DryRun && opts.maxStaleRetries > 0
	for {
		attemptStats, err := db.valueLogGCAttempt(ctx, opts, &staleRetriesRemaining)
		if errors.Is(err, errValueLogGCFinalRootDrifted) {
			if allowFinalDriftRetry && staleRetriesRemaining > 0 {
				staleRetriesRemaining--
				continue
			}
			return attemptStats, ErrRecoverableRootSetStale
		}
		return attemptStats, err
	}
}

// errValueLogGCFinalRootDrifted marks ordinary root/commit drift during
// revalidation (as distinct from private-build deferral) so ordinary GC with a
// configured retry budget can restart capture and classification instead of
// deferring after a single overlapping commit.
var errValueLogGCFinalRootDrifted = fmt.Errorf("%w: root drifted during GC revalidation", ErrRecoverableRootSetStale)

// revalidateRecoverableRootsForValueLogGC validates recoverableRoots under
// publishPrepareMu (acquiring it if not already held). When durablePublishMu is
// contended by a non-private publisher, it waits outside publishPrepareMu for
// its FIFO durable turn and revalidates directly while holding that turn and a
// non-blocking publishPrepareMu.TryLock(), avoiding wasted turns and redundant
// reachability rescans.
//
// On nil error, publishPrepareMu is held by the caller, droppedPrepareGate
// reports whether publishPrepareMu was released and reacquired while waiting on
// durablePublishMu contention, and durableHeld reports whether durablePublishMu
// was retained across the return (only possible when keepDurableOnDrop is true
// and droppedPrepareGate is true, allowing callers to reclassify candidate pins
// without surrendering their granted FIFO durable turn).
// On non-nil error, neither publishPrepareMu nor durablePublishMu is held.
func (db *DB) revalidateRecoverableRootsForValueLogGC(
	ctx context.Context,
	recoverableRoots *RecoverableRootSet,
	publishPrepareHeld bool,
	checkCommitSeq bool,
	expectedCommitSeq uint64,
	keepDurableOnDrop bool,
	revalContentionRetries *int,
) (bool, bool, error) {
	held := publishPrepareHeld
	releaseHeld := func() {
		if held {
			db.publishPrepareMu.Unlock()
			held = false
		}
	}
	if !held {
		if err := db.publishPrepareMu.LockContext(ctx); err != nil {
			return false, false, err
		}
		held = true
	}
	if checkCommitSeq && db.currentCommitSeq() != expectedCommitSeq {
		releaseHeld()
		return false, false, errValueLogGCFinalRootDrifted
	}
	revalErr := recoverableRoots.revalidateWithPublishPrepareLockHeldDistinguishingContention()
	if revalErr == nil {
		return false, false, nil
	}
	if !errors.Is(revalErr, errRecoverableRootSetPublishContended) {
		releaseHeld()
		if IsCompactStorageOnlyStaleRootError(revalErr) {
			return false, false, errValueLogGCFinalRootDrifted
		}
		return false, false, revalErr
	}
	// Atomically downgrade exclusive prepare ownership to a writerWaiting
	// reservation so fresh top-level RLock callers cannot barge in while GC
	// waits on its FIFO durable turn, while existing publishers drain freely
	// via RLockNested.
	db.publishPrepareMu.UnlockToWriterReservation()
	held = false
	prepareReserved := true
	releaseReservation := func() {
		if prepareReserved {
			db.publishPrepareMu.EndWriterReservation()
			prepareReserved = false
		}
	}
	defer releaseReservation()
	for {
		*revalContentionRetries++
		if *revalContentionRetries > recoverableRootSetContentionAttempts {
			return false, false, ErrRecoverableRootSetStale
		}
		if !db.lockDurablePublishContextDeferOnPrivateBuild(ctx) {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return false, false, ctxErr
			}
			return false, false, ErrRecoverableRootSetStale
		}
		acquiredPrepare := false
		if prepareReserved {
			acquiredPrepare = db.publishPrepareMu.TryLockFromWriterReservation()
			if acquiredPrepare {
				prepareReserved = false
			}
		} else {
			acquiredPrepare = db.publishPrepareMu.TryLock()
		}
		if !acquiredPrepare {
			db.durablePublishMu.Unlock()
			// Wait for in-flight prepare readers to drain before trying again
			// so a single long-lived prepare reader cannot burn the retry budget.
			var lockErr error
			if prepareReserved {
				prepareReserved = false
				lockErr = db.publishPrepareMu.LockContextFromWriterReservation(ctx)
			} else {
				lockErr = db.publishPrepareMu.LockContext(ctx)
			}
			if lockErr != nil {
				return false, false, lockErr
			}
			if checkCommitSeq && db.currentCommitSeq() != expectedCommitSeq {
				db.publishPrepareMu.Unlock()
				return false, false, errValueLogGCFinalRootDrifted
			}
			if keepDurableOnDrop {
				if db.durablePublishMu.TryLock() {
					revalErr = recoverableRoots.revalidateWithDurablePublishLockHeld()
					if revalErr == nil {
						return true, true, nil
					}
					db.durablePublishMu.Unlock()
					db.publishPrepareMu.Unlock()
					if IsCompactStorageOnlyStaleRootError(revalErr) {
						return false, false, errValueLogGCFinalRootDrifted
					}
					return false, false, revalErr
				}
				db.publishPrepareMu.UnlockToWriterReservation()
				prepareReserved = true
				continue
			}
			revalErr = recoverableRoots.revalidateWithPublishPrepareLockHeldDistinguishingContention()
			if revalErr == nil {
				return true, false, nil
			}
			if !errors.Is(revalErr, errRecoverableRootSetPublishContended) {
				db.publishPrepareMu.Unlock()
				if IsCompactStorageOnlyStaleRootError(revalErr) {
					return false, false, errValueLogGCFinalRootDrifted
				}
				return false, false, revalErr
			}
			db.publishPrepareMu.UnlockToWriterReservation()
			prepareReserved = true
			continue
		}
		if checkCommitSeq && db.currentCommitSeq() != expectedCommitSeq {
			db.durablePublishMu.Unlock()
			db.publishPrepareMu.Unlock()
			return false, false, errValueLogGCFinalRootDrifted
		}
		revalErr = recoverableRoots.revalidateWithDurablePublishLockHeld()
		if revalErr == nil {
			if keepDurableOnDrop {
				return true, true, nil
			}
			db.durablePublishMu.Unlock()
			return true, false, nil
		}
		db.durablePublishMu.Unlock()
		db.publishPrepareMu.Unlock()
		if IsCompactStorageOnlyStaleRootError(revalErr) {
			return false, false, errValueLogGCFinalRootDrifted
		}
		return false, false, revalErr
	}
}

func (db *DB) valueLogGCAttempt(ctx context.Context, opts ValueLogGCOptions, staleRetriesRemaining *int) (stats ValueLogGCStats, retErr error) {
	vm := db.valueLogManager
	if vm == nil {
		return stats, fmt.Errorf("value log manager unavailable")
	}
	observedOnly := len(opts.ObservedSourceFileIDs) > 0 && opts.ObservedSourceAssumeUnreferenced
	missingObservedSourceError := func() error {
		if !observedOnly || !opts.observedSourceMissingIsError {
			return nil
		}
		for _, id := range opts.ObservedSourceFileIDs {
			if id != 0 {
				return fmt.Errorf("%w: file_id=%d", valuelog.ErrFileNotFound, id)
			}
		}
		return nil
	}
	var publishPrepareLocked bool
	unlockPublishPrepare := func() {
		if publishPrepareLocked {
			db.publishPrepareMu.Unlock()
			publishPrepareLocked = false
		}
	}
	defer unlockPublishPrepare()

	var finalDurableHeld bool
	releaseFinalDurable := func() {
		if finalDurableHeld {
			db.durablePublishMu.Unlock()
			finalDurableHeld = false
		}
	}
	defer releaseFinalDurable()

	runPostValueLogGCHook := func() error {
		if opts.DryRun {
			return nil
		}
		// Release publishPrepareMu strictly before invoking the post-GC hook so
		// secondary managers (e.g. cached.valueLogReader) reconcile retired handles
		// outside publishPrepareMu and valueLogPublicationMu.
		unlockPublishPrepare()
		if hook := db.postValueLogGCHookSnapshot(); hook != nil {
			return hook()
		}
		return nil
	}

	finishEmptyInventory := func() error {
		if err := missingObservedSourceError(); err != nil {
			return err
		}
		if !opts.DryRun && !db.readOnly {
			db.persistValueLogRefTrackerBestEffort()
		}
		return runPostValueLogGCHook()
	}
	if !observedOnly {
		if err := ctx.Err(); err != nil {
			return stats, err
		}
		if opts.DryRun {
			if db.closing.Load() {
				return stats, ErrClosed
			}
			if err := db.publicationPoisonedError(); err != nil {
				return stats, err
			}
		}

		hasOrdinaryFiles := func(set *valuelog.Set) bool {
			if set == nil {
				return false
			}
			defer vm.Release(set)
			for id, file := range set.Files {
				if file != nil && !db.isLeafLogValueFile(id, file) {
					return true
				}
			}
			return false
		}
		// The registered inventory can omit on-disk siblings. A refreshed
		// inventory without ordinary value files needs no root walk or GC
		// deletion. With ordinary files, the destructive phase still refreshes
		// under the publication fence after the walks.
		if !hasOrdinaryFiles(vm.CurrentSetNoRefresh()) {
			if err := ctx.Err(); err != nil {
				return stats, err
			}
			if err := vm.Refresh(); err != nil {
				return stats, err
			}
			hasRefreshedOrdinaryFiles := hasOrdinaryFiles(valueLogGCPostRefreshCurrentSetNoRefresh(vm))
			if err := ctx.Err(); err != nil {
				return stats, err
			}
			if !hasRefreshedOrdinaryFiles {
				if opts.DryRun {
					return stats, db.publicationPoisonedError()
				}
				if err := db.CheckStorageMaintenanceReady(); err != nil {
					return stats, err
				}
				return stats, finishEmptyInventory()
			}
		}
	}
	var referenced map[uint32]struct{}
	var scannedSeq uint64
	var recoverableRoots *RecoverableRootSet
	revalContentionRetries := 0
	didDirectoryRefresh := false
	var stagedFileSizes map[uint32]int64
	defer func() {
		if recoverableRoots != nil {
			recoverableRoots.Release()
		}
	}()
	if !observedOnly {
		// A full scan is O(N), so it must never run while publishPrepareMu is
		// exclusively held. Safety invariant: GC never zombifies a segment from a
		// referenced set older than the root visible while the exclusive lock is
		// held. A post-scan root can first-reference an old segment, so a changed
		// commit sequence is retried outside the lock and then conservatively
		// aborts this GC pass. Both scan-stage staleness and final-validation
		// drift draw from one shared staleRetriesRemaining budget per GC phase.
		consumeStaleRetry := func() bool {
			if staleRetriesRemaining == nil || *staleRetriesRemaining <= 0 {
				return false
			}
			*staleRetriesRemaining--
			return true
		}
		repairTracker := db.valueLogRefTracker != nil
		useTracker := repairTracker
		refreshedForMissingFile := false
		for {
			var err error
			if useTracker {
				// Fast path for outer-leaf DBs with a valid value_vlog segment
				// ledger covering the full recoverable horizon (O(segments),
				// 0 B+Tree or leaf_vlog reads).
				if ledger := db.valueLogSegmentLedger(); ledger != nil {
					ledger.ensureLoadedForDB(db)
					if ledger.isValid() {
						// When running destructive GC without a test post-scan hook
						// and the ledger is already valid, capture the recoverable
						// root set while acquiring publishPrepareMu so the ~50us
						// O(segments) lookup cannot be starved by continuous
						// foreground writes.
						lockedFastPath := !opts.DryRun && !hasValueLogGCPostScanHook()
						var (
							preBasisIdx   *indexGen
							preBasisInc   valueLogRefIncarnation
							preBasisValid bool
						)
						if lockedFastPath {
							if !didDirectoryRefresh {
								// Stage directory discovery and os.Stat size
								// accounting outside durablePublishMu and
								// publishPrepareMu so the warm-ledger critical
								// section performs only in-memory checks.
								if err := vm.Refresh(); err != nil {
									return stats, err
								}
								didDirectoryRefresh = true
								if preSet := valueLogGCPostRefreshCurrentSetNoRefresh(vm); preSet != nil {
									preFiles := db.valueOnlyValueLogFiles(preSet.Files)
									stagedFileSizes = make(map[uint32]int64, len(preFiles))
									for id, f := range preFiles {
										stagedFileSizes[id] = fileSize(f)
									}
									_ = vm.Release(preSet)
								}
							}
							// Pre-resolve the current index incarnation outside
							// both publication gates so the locked warm-ledger
							// lookup never calls fstat under durablePublishMu.
							if preSnap := db.AcquireSnapshot(); preSnap != nil {
								if b, ok := captureValueLogSegmentLedgerBasis(preSnap); ok {
									preBasisIdx = preSnap.idx
									preBasisInc = b.incarnation
									preBasisValid = true
								}
								_ = preSnap.Close()
							}
						}
						fastPathDurableHeld := false
						if lockedFastPath {
							recoverableRoots, fastPathDurableHeld, err = db.captureRecoverableRootSetLockingPublishPrepareWithDurable(ctx)
						} else if opts.DryRun {
							recoverableRoots, err = db.captureRecoverableRootSetForInspectionWithMaintenanceLockHeld(ctx)
						} else {
							recoverableRoots, err = db.captureRecoverableRootSetWithMaintenanceLockHeld(ctx)
						}
						releaseFastPathDurable := func() {
							if fastPathDurableHeld {
								db.durablePublishMu.Unlock()
								fastPathDurableHeld = false
							}
						}
						if err != nil {
							releaseFastPathDurable()
							if !opts.DryRun && IsCompactStorageOnlyStaleRootError(err) {
								if !consumeStaleRetry() {
									stats.AbortedStaleScan = true
									return stats, nil
								}
								continue
							}
							return stats, err
						}
						if snap := db.AcquireSnapshot(); snap != nil {
							var (
								ledgerBasis valueLogSegmentLedgerBasis
								haveBasis   bool
							)
							if lockedFastPath {
								if preBasisValid && snap.idx == preBasisIdx && snap.state != nil {
									ledgerBasis = valueLogSegmentLedgerBasis{
										commitSeq:        snap.state.CommitSeq,
										userRootPageID:   snap.state.RootPageID,
										systemRootPageID: snap.state.SystemRootPageID,
										incarnation:      preBasisInc,
									}
									haveBasis = true
								}
							} else {
								ledgerBasis, haveBasis = captureValueLogSegmentLedgerBasis(snap)
							}
							vlogSet := (*valuelog.Set)(nil)
							if snap.state != nil {
								vlogSet = snap.state.ValueLogSet
							}
							allMatchVisible := haveBasis && recoverableRootsMatchSnapshotVisible(recoverableRoots, snap.state)
							var minRecSeq uint64
							if haveBasis && !allMatchVisible {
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
							var (
								rec map[uint32]struct{}
								ok  bool
							)
							if haveBasis {
								_, rec, ok = ledger.lookupGCLiveAndRecoverable(db, ledgerBasis, vlogSet, minRecSeq, allMatchVisible, opts.DryRun)
							}
							_ = snap.Close()
							if ok {
								referenced = rec
								scannedSeq = ledgerBasis.commitSeq
								if !lockedFastPath {
									runValueLogGCPostScanHook()
								}
								if opts.DryRun {
									releaseFastPathDurable()
									break
								}
								if fastPathDurableHeld {
									var revalErr error
									if db.currentCommitSeq() == scannedSeq {
										revalErr = recoverableRoots.revalidateWithDurablePublishLockHeld()
									} else {
										revalErr = ErrRecoverableRootSetStale
									}
									if revalErr == nil {
										// Transfer the granted durable turn directly to
										// candidate classification and final validation so a
										// queued publisher cannot slip in before MarkZombie.
										fastPathDurableHeld = false
										finalDurableHeld = true
										publishPrepareLocked = true
										break
									}
									releaseFastPathDurable()
									db.publishPrepareMu.Unlock()
									recoverableRoots.Release()
									recoverableRoots = nil
									if !IsCompactStorageOnlyStaleRootError(revalErr) {
										return stats, revalErr
									}
									if !consumeStaleRetry() {
										stats.AbortedStaleScan = true
										return stats, nil
									}
									continue
								}
								_, _, revalErr := db.revalidateRecoverableRootsForValueLogGC(ctx, recoverableRoots, lockedFastPath, true, scannedSeq, false, &revalContentionRetries)
								if revalErr == nil {
									publishPrepareLocked = true
									break
								}
								recoverableRoots.Release()
								recoverableRoots = nil
								if !IsCompactStorageOnlyStaleRootError(revalErr) {
									return stats, revalErr
								}
								if revalContentionRetries > recoverableRootSetContentionAttempts || !consumeStaleRetry() {
									stats.AbortedStaleScan = true
									return stats, nil
								}
								continue
							}
						}
						releaseFastPathDurable()
						if lockedFastPath {
							db.publishPrepareMu.Unlock()
						}
						recoverableRoots.Release()
						recoverableRoots = nil
					}
				}
				if !db.indexOuterLeavesInValueLog {
					seq, gen := db.currentValueLogRefView()
					if refs, ok := db.valueLogRefTracker.referencedSetGeneration(seq, gen); ok {
						if opts.DryRun {
							recoverableRoots, err = db.captureRecoverableRootSetForInspectionWithMaintenanceLockHeld(ctx)
						} else {
							recoverableRoots, err = db.captureRecoverableRootSetWithMaintenanceLockHeld(ctx)
						}
						if err != nil {
							return stats, err
						}
						recoverableReferenced, err := db.referencedValueLogSegmentsForRecoverableRootSet(ctx, recoverableRoots)
						if err != nil {
							recoverableRoots.Release()
							recoverableRoots = nil
							if !opts.DryRun && IsCompactStorageOnlyStaleRootError(err) {
								if !consumeStaleRetry() {
									stats.AbortedStaleScan = true
									return stats, nil
								}
								continue
							}
							return stats, err
						}
						referenced = refs
						for fileID := range recoverableReferenced {
							referenced[fileID] = struct{}{}
						}
						scannedSeq = seq
						runValueLogGCPostScanHook()
						if opts.DryRun {
							break
						}
						_, _, revalErr := db.revalidateRecoverableRootsForValueLogGC(ctx, recoverableRoots, false, true, scannedSeq, false, &revalContentionRetries)
						if revalErr == nil {
							publishPrepareLocked = true
							break
						}
						recoverableRoots.Release()
						recoverableRoots = nil
						if !IsCompactStorageOnlyStaleRootError(revalErr) {
							return stats, revalErr
						}
						if revalContentionRetries > recoverableRootSetContentionAttempts || !consumeStaleRetry() {
							stats.AbortedStaleScan = true
							return stats, nil
						}
						continue
					}
				}
			}
			// Non-tracker path (including indexOuterLeavesInValueLog): capture
			// the recoverable root set first and run ONE combined reachability
			// scan covering both the current root and any alternate recoverable
			// roots. This avoids scanning the full tree twice back-to-back and
			// keeps publishPrepareMu held directly once the scan matches.
			var vlogSeedScan *valueLogSeedScanHandle
			if repairTracker && db.indexOuterLeavesInValueLog {
				if ledger := db.valueLogSegmentLedger(); ledger != nil {
					vlogSeedScan = ledger.beginSeedScanTracker()
				}
			}
			releaseSeedScan := func() {
				if vlogSeedScan != nil {
					vlogSeedScan.release()
					vlogSeedScan = nil
				}
			}
			var pinnedSnap *Snapshot
			var captured []RecoverableRoot
			if opts.DryRun {
				recoverableRoots, err = db.captureRecoverableRootSetForInspectionWithMaintenanceLockHeld(ctx)
				if err != nil {
					releaseSeedScan()
					return stats, err
				}
				captured = recoverableRoots.Roots()
				if len(captured) == 0 {
					releaseSeedScan()
					recoverableRoots.Release()
					recoverableRoots = nil
					return stats, ErrRecoverableRootSetStale
				}
			} else {
				// Capture the recoverable root set and acquire its pinned MVCC
				// snapshot while holding publishPrepareMu for ~50us, then
				// immediately release publishPrepareMu BEFORE running the long
				// reachability scan. This guarantees continuous foreground
				// writes cannot stale-abort AcquireSnapshotForRoot before the
				// cold scan even begins.
				var coldDurableHeld bool
				recoverableRoots, coldDurableHeld, err = db.captureRecoverableRootSetLockingPublishPrepareWithDurable(ctx)
				if err != nil {
					releaseSeedScan()
					if IsCompactStorageOnlyStaleRootError(err) {
						if !consumeStaleRetry() {
							stats.AbortedStaleScan = true
							return stats, nil
						}
						continue
					}
					return stats, err
				}
				captured = recoverableRoots.Roots()
				if len(captured) == 0 {
					if coldDurableHeld {
						db.durablePublishMu.Unlock()
					}
					db.publishPrepareMu.Unlock()
					releaseSeedScan()
					recoverableRoots.Release()
					recoverableRoots = nil
					return stats, ErrRecoverableRootSetStale
				}
				baseRoot := captured[0]
				for _, r := range captured[1:] {
					if r.Visible && (!baseRoot.Visible || r.CommitSeq > baseRoot.CommitSeq) {
						baseRoot = r
					}
				}
				scannedSeq = baseRoot.CommitSeq
				if vlogSeedScan != nil && recoverableRoots.idx != nil {
					vlogSeedScan.pinBasis(recoverableRoots.idx.id, scannedSeq)
				}
				var snapErr error
				if coldDurableHeld {
					pinnedSnap = recoverableRoots.acquireSnapshotForRootWithDurablePublishLockHeld(baseRoot)
					db.durablePublishMu.Unlock()
					if pinnedSnap == nil {
						snapErr = ErrRecoverableRootSetStale
					}
				} else {
					pinnedSnap, snapErr = recoverableRoots.acquireSnapshotForRootWithPublishPrepareLockHeld(baseRoot)
				}
				db.publishPrepareMu.Unlock()
				if snapErr != nil {
					releaseSeedScan()
					recoverableRoots.Release()
					recoverableRoots = nil
					if IsCompactStorageOnlyStaleRootError(snapErr) || errors.Is(snapErr, errRecoverableRootSetPublishContended) {
						if !consumeStaleRetry() {
							stats.AbortedStaleScan = true
							return stats, nil
						}
						continue
					}
					return stats, snapErr
				}
			}
			if opts.DryRun {
				visibleSeq := captured[0].CommitSeq
				hasVisible := false
				for _, r := range captured {
					if r.Visible && (!hasVisible || r.CommitSeq > visibleSeq) {
						visibleSeq = r.CommitSeq
						hasVisible = true
					}
				}
				scannedSeq = visibleSeq
				if vlogSeedScan != nil && recoverableRoots != nil && recoverableRoots.idx != nil {
					vlogSeedScan.pinBasis(recoverableRoots.idx.id, scannedSeq)
				}
			}
			var trackerRevisionBeforeScan uint64
			if repairTracker {
				trackerRevisionBeforeScan = db.valueLogRefTracker.revisionSnapshot()
			}
			runScanValueLogRefCountsHook()
			var visibleCounts valueLogRefCounts
			var scanBasis valueLogRefScanBasis
			if pinnedSnap != nil {
				referenced, visibleCounts, scanBasis, err = db.referencedValueLogSegmentsAndVisibleCountsForPinnedSnapshot(ctx, recoverableRoots, pinnedSnap, repairTracker)
			} else {
				referenced, visibleCounts, scanBasis, err = db.referencedValueLogSegmentsAndVisibleCountsForRecoverableRootSet(ctx, recoverableRoots, repairTracker)
			}
			if err != nil {
				releaseSeedScan()
				visibleCounts.close()
				recoverableRoots.Release()
				recoverableRoots = nil
				if !refreshedForMissingFile && errors.Is(err, valuelog.ErrFileNotFound) {
					refreshedForMissingFile = true
					if refreshErr := db.RefreshValueLogSet(); refreshErr != nil {
						return stats, refreshErr
					}
					continue
				}
				if !opts.DryRun && IsCompactStorageOnlyStaleRootError(err) {
					if !consumeStaleRetry() {
						stats.AbortedStaleScan = true
						return stats, nil
					}
					continue
				}
				return stats, err
			}
			if repairTracker {
				var ledgerTotals map[uint32]valueLogSegmentTotals
				var minRecSeq uint64
				var recoverableOnly []uint32
				if db.indexOuterLeavesInValueLog {
					ledgerTotals = make(map[uint32]valueLogSegmentTotals, visibleCounts.used)
					for _, slot := range visibleCounts.slots {
						if slot.fileID != 0 && slot.count > 0 && isOrdinaryValueLogFileID(slot.fileID) {
							ledgerTotals[slot.fileID] = valueLogSegmentTotals{liveRefs: slot.count}
						}
					}
					for _, r := range captured {
						if r.CommitSeq == 0 {
							minRecSeq = 0
							break
						}
						if minRecSeq == 0 || r.CommitSeq < minRecSeq {
							minRecSeq = r.CommitSeq
						}
					}
					if minRecSeq > 0 && minRecSeq < scanBasis.commitSeq {
						for fid := range referenced {
							if fid == 0 || !isOrdinaryValueLogFileID(fid) {
								continue
							}
							if _, liveNow := ledgerTotals[fid]; !liveNow {
								recoverableOnly = append(recoverableOnly, fid)
							}
						}
					}
				}
				if db.lockDurablePublishContextDeferOnPrivateBuild(ctx) {
					seededLedger := false
					view := db.snapshotViewRO.Load()
					if view != nil && view.state != nil && view.idx != nil {
						if view.idx.id == scanBasis.incarnation.indexID &&
							view.state.CommitSeq == scanBasis.commitSeq &&
							view.state.RootPageID == scanBasis.userRootID &&
							view.state.SystemRootPageID == scanBasis.systemRootID {
							db.valueLogRefTracker.replaceUnlessAdvancedOwnedWithBasis(&visibleCounts, scanBasis.commitSeq, scanBasis.incarnation, true, trackerRevisionBeforeScan, &scanBasis)
						}
						if db.indexOuterLeavesInValueLog {
							if ledger := db.valueLogSegmentLedger(); ledger != nil {
								seededLedger = ledger.seedAndCatchUpWithRecoverable(
									valueLogSegmentLedgerBasis{
										commitSeq:        scanBasis.commitSeq,
										userRootPageID:   scanBasis.userRootID,
										systemRootPageID: scanBasis.systemRootID,
										incarnation:      scanBasis.incarnation,
									},
									ledgerTotals,
									false,
									minRecSeq,
									recoverableOnly,
									view.idx,
									view.state.CommitSeq,
									view.state.RootPageID,
									view.state.SystemRootPageID,
								)
							}
						}
					}
					db.durablePublishMu.Unlock()
					if seededLedger && (ctx == nil || ctx.Err() == nil) && !db.readOnly && !db.publicationPoisoned.Load() {
						db.persistValueLogSegmentLedger()
					}
				}
				visibleCounts.close()
			}
			releaseSeedScan()
			if err := ctx.Err(); err != nil {
				recoverableRoots.Release()
				recoverableRoots = nil
				return stats, err
			}
			runValueLogGCPostScanHook()
			if opts.DryRun {
				break
			}

			_, _, revalErr := db.revalidateRecoverableRootsForValueLogGC(ctx, recoverableRoots, false, true, scannedSeq, false, &revalContentionRetries)
			if revalErr == nil {
				publishPrepareLocked = true
				break
			}
			recoverableRoots.Release()
			recoverableRoots = nil
			if !IsCompactStorageOnlyStaleRootError(revalErr) {
				return stats, revalErr
			}
			if revalContentionRetries > recoverableRootSetContentionAttempts || !consumeStaleRetry() {
				stats.AbortedStaleScan = true
				return stats, nil
			}
		}
	}
	if recoverableRoots == nil {
		var err error
		if opts.DryRun {
			recoverableRoots, err = db.captureRecoverableRootSetForInspectionWithMaintenanceLockHeld(ctx)
		} else {
			recoverableRoots, err = db.captureRecoverableRootSetWithMaintenanceLockHeld(ctx)
		}
		if err != nil {
			return stats, err
		}
		var recoverableReferenced map[uint32]struct{}
		if observedOnly {
			recoverableReferenced, err = db.referencedValueLogSegmentsForObservedGC(ctx, recoverableRoots)
		} else {
			recoverableReferenced, err = db.referencedValueLogSegmentsForRecoverableRootSet(ctx, recoverableRoots)
		}
		if err != nil {
			return stats, err
		}
		if referenced == nil {
			referenced = make(map[uint32]struct{}, len(recoverableReferenced))
		}
		for fileID := range recoverableReferenced {
			referenced[fileID] = struct{}{}
		}

		if !opts.DryRun {
			if lockErr := db.publishPrepareMu.LockContext(ctx); lockErr != nil {
				return stats, lockErr
			}
			publishPrepareLocked = true
			if !observedOnly && db.currentCommitSeq() != scannedSeq {
				return stats, ErrRecoverableRootSetStale
			}
		}
	}

	// Commit-sequence equality fences published roots, not prepared output. The
	// current/recent and pending-append keep sets below are therefore computed
	// from the value-log topology while publish preparation remains excluded.
	// A full GC pass is already a directory-wide maintenance operation, so it
	// must refresh even when publication registered a non-empty reachable
	// subset: externally created unreferenced siblings are precisely what GC is
	// expected to discover. Observed-source reclamation remains bounded to the
	// caller's already-registered identities and avoids that scan.
	type candidate struct {
		path     string
		size     int64
		observed bool
	}
	protectedPaths := make(map[string]struct{}, len(opts.ProtectedPaths))
	for _, path := range opts.ProtectedPaths {
		if path == "" {
			continue
		}
		protectedPaths[path] = struct{}{}
	}
	protectedInUsePaths := make(map[string]struct{}, len(opts.ProtectedInUsePaths))
	for _, path := range opts.ProtectedInUsePaths {
		if path == "" {
			continue
		}
		protectedInUsePaths[path] = struct{}{}
	}
	protectedRetainedPaths := make(map[string]struct{}, len(opts.ProtectedRetainedPaths))
	for _, path := range opts.ProtectedRetainedPaths {
		if path == "" {
			continue
		}
		protectedRetainedPaths[path] = struct{}{}
	}
	observedSourceIDs := make(map[uint32]struct{}, len(opts.ObservedSourceFileIDs))
	for _, id := range opts.ObservedSourceFileIDs {
		if id == 0 {
			continue
		}
		observedSourceIDs[id] = struct{}{}
	}

	var set *valuelog.Set
	defer func() {
		if set != nil {
			_ = vm.Release(set)
		}
	}()
	var candidates map[uint32]candidate
	protectedAll := mergeUniqueNonEmptyPaths(opts.ProtectedPaths, opts.ProtectedInUsePaths, opts.ProtectedRetainedPaths)
	lookupFileSize := func(id uint32, f *valuelog.File) int64 {
		if sz, ok := stagedFileSizes[id]; ok {
			return sz
		}
		if finalDurableHeld {
			if f == nil {
				return 0
			}
			if f.IsRemote() {
				return f.RemoteSize()
			}
			return f.SizeNoStat()
		}
		sz := fileSize(f)
		if stagedFileSizes == nil {
			stagedFileSizes = make(map[uint32]int64)
		}
		stagedFileSizes[id] = sz
		return sz
	}

	// Re-run candidate classification if final durable-root revalidation had to
	// release and reacquire publishPrepareMu due to durable contention. We keep
	// the granted FIFO durable turn held across the in-memory reclassification
	// so MarkZombie only mutates segments classified (including pending-append
	// and pre-spill file pins) within the same uninterrupted publishPrepareMu
	// critical section without surrendering the durable turn.
	for {
		stats = ValueLogGCStats{}
		if opts.observedSourceOutcomeOut != nil {
			clear(opts.observedSourceOutcomeOut)
		}
		if set != nil {
			_ = vm.Release(set)
			set = nil
		}
		if observedOnly || didDirectoryRefresh {
			set = vm.CurrentSetNoRefresh()
		} else {
			if err := vm.Refresh(); err != nil {
				return stats, err
			}
			didDirectoryRefresh = true
			set = valueLogGCPostRefreshCurrentSetNoRefresh(vm)
		}
		if observedOnly && !didDirectoryRefresh && (set == nil || len(set.Files) == 0) {
			if set != nil {
				_ = vm.Release(set)
				set = nil
			}
			if err := vm.Refresh(); err != nil {
				return stats, err
			}
			didDirectoryRefresh = true
			set = valueLogGCPostRefreshCurrentSetNoRefresh(vm)
		}
		var files map[uint32]*valuelog.File
		if set != nil {
			files = db.valueOnlyValueLogFiles(set.Files)
		}
		if len(files) == 0 {
			if set != nil {
				_ = vm.Release(set)
				set = nil
			}
			releaseFinalDurable()
			return stats, finishEmptyInventory()
		}
		localFiles, remoteSegs, remoteBytes := splitLocalAndRemoteValueLogFiles(files)
		if !observedOnly {
			stats.RemoteImmutableSkippedSegments = remoteSegs
			stats.RemoteImmutableSkippedBytes = remoteBytes
			if len(localFiles) == 0 {
				_ = vm.Release(set)
				set = nil
				releaseFinalDurable()
				return stats, finishEmptyInventory()
			}
		}
		valueSet := &valuelog.Set{Files: localFiles}
		keptIDs := currentValueLogIDs(valueSet)
		if len(protectedAll) > 0 {
			if recent := recentValueLogIDsForProtectedPaths(valueSet, valueLogKeepRecentSegmentsPerLane, protectedAll); len(recent) > 0 {
				// Protected-path mode should keep a narrow recent window only for the
				// protected lanes so historical rewrite lanes remain eligible. Keep the
				// current primary-lane segment as a safety guard for live writes.
				keptIDs = recent
				for id := range currentValueLogIDs(valueSet) {
					lane, _ := valuelog.DecodeFileID(id)
					if lane == 0 {
						keptIDs[id] = struct{}{}
					}
				}
			}
		}
		pendingAppendIDs := db.pendingValueLogAppendFileIDs()
		for id := range pendingAppendIDs {
			keptIDs[id] = struct{}{}
		}
		candidates = make(map[uint32]candidate)

		if observedOnly {
			for id := range observedSourceIDs {
				if err := ctx.Err(); err != nil {
					return stats, err
				}
				f, ok := files[id]
				if !ok {
					if opts.observedSourceMissingIsError {
						// MarkValueLogZombie historically delegated directly to the
						// manager, whose missing-ID result is part of the caching backend
						// contract: callers use ErrFileNotFound to remove an orphaned
						// retained path that the manager no longer tracks.
						return stats, fmt.Errorf("%w: file_id=%d", valuelog.ErrFileNotFound, id)
					}
					if opts.observedSourceOutcomeOut != nil {
						opts.observedSourceOutcomeOut[id] = fmt.Errorf("%w: file_id=%d", valuelog.ErrFileNotFound, id)
					}
					continue
				}
				if f != nil && f.IsRemote() {
					stats.RemoteImmutableSkippedSegments++
					stats.RemoteImmutableSkippedBytes += lookupFileSize(id, f)
					if opts.observedSourceOutcomeOut != nil {
						opts.observedSourceOutcomeOut[id] = fmt.Errorf("%w: file_id=%d remote=1", ErrValueLogZombieDeferred, id)
					}
					continue
				}
				size := lookupFileSize(id, f)
				stats.ObservedSourceSegments++
				stats.ObservedSourceBytes += size
				stats.SegmentsTotal++
				stats.BytesTotal += size

				if _, ok := referenced[id]; ok {
					stats.SegmentsReferenced++
					stats.BytesReferenced += size
					stats.ObservedSourceSegmentsReferenced++
					stats.ObservedSourceBytesReferenced += size
					if opts.DryRun && opts.ObservedSourceReferencedOut != nil {
						*opts.ObservedSourceReferencedOut = append(*opts.ObservedSourceReferencedOut, id)
					}
					if opts.observedSourceOutcomeOut != nil {
						opts.observedSourceOutcomeOut[id] = fmt.Errorf("%w: file_id=%d referenced=1 active=0 protected=0", ErrValueLogZombieDeferred, id)
					}
					continue
				}
				if opts.DryRun && opts.ObservedSourceUnreferencedOut != nil {
					*opts.ObservedSourceUnreferencedOut = append(*opts.ObservedSourceUnreferencedOut, id)
				}

				if _, ok := pendingAppendIDs[id]; ok {
					stats.SegmentsProtected++
					stats.BytesProtected += size
					stats.SegmentsProtectedOther++
					stats.BytesProtectedOther += size
					stats.ObservedSourceSegmentsProtected++
					stats.ObservedSourceBytesProtected += size
					stats.ObservedSourceSegmentsProtectedOther++
					stats.ObservedSourceBytesProtectedOther += size
					if opts.observedSourceOutcomeOut != nil {
						opts.observedSourceOutcomeOut[id] = fmt.Errorf("%w: file_id=%d referenced=0 active=0 protected=1", ErrValueLogZombieDeferred, id)
					}
					continue
				}
				if _, ok := keptIDs[id]; ok && !opts.ObservedSourceReclaimActive {
					stats.SegmentsActive++
					stats.BytesActive += size
					stats.ObservedSourceSegmentsActive++
					stats.ObservedSourceBytesActive += size
					if opts.observedSourceOutcomeOut != nil {
						opts.observedSourceOutcomeOut[id] = fmt.Errorf("%w: file_id=%d referenced=0 active=1 protected=0", ErrValueLogZombieDeferred, id)
					}
					continue
				}
				_, inUseProtected := protectedInUsePaths[f.Path]
				_, retainedProtected := protectedRetainedPaths[f.Path]
				if inUseProtected || retainedProtected {
					stats.SegmentsProtected++
					stats.BytesProtected += size
					stats.ObservedSourceSegmentsProtected++
					stats.ObservedSourceBytesProtected += size
					switch {
					case inUseProtected && retainedProtected:
						stats.SegmentsProtectedOverlap++
						stats.BytesProtectedOverlap += size
						stats.ObservedSourceSegmentsProtectedOverlap++
						stats.ObservedSourceBytesProtectedOverlap += size
					case inUseProtected:
						stats.SegmentsProtectedInUse++
						stats.BytesProtectedInUse += size
						stats.ObservedSourceSegmentsProtectedInUse++
						stats.ObservedSourceBytesProtectedInUse += size
					default:
						stats.SegmentsProtectedRetained++
						stats.BytesProtectedRetained += size
						stats.ObservedSourceSegmentsProtectedRetained++
						stats.ObservedSourceBytesProtectedRetained += size
					}
					if opts.observedSourceOutcomeOut != nil {
						opts.observedSourceOutcomeOut[id] = fmt.Errorf("%w: file_id=%d referenced=0 active=0 protected=1", ErrValueLogZombieDeferred, id)
					}
					continue
				}
				if _, ok := protectedPaths[f.Path]; ok {
					stats.SegmentsProtected++
					stats.BytesProtected += size
					stats.SegmentsProtectedOther++
					stats.BytesProtectedOther += size
					stats.ObservedSourceSegmentsProtected++
					stats.ObservedSourceBytesProtected += size
					stats.ObservedSourceSegmentsProtectedOther++
					stats.ObservedSourceBytesProtectedOther += size
					if opts.observedSourceOutcomeOut != nil {
						opts.observedSourceOutcomeOut[id] = fmt.Errorf("%w: file_id=%d referenced=0 active=0 protected=1", ErrValueLogZombieDeferred, id)
					}
					continue
				}

				stats.SegmentsEligible++
				stats.BytesEligible += size
				stats.ObservedSourceSegmentsEligible++
				stats.ObservedSourceBytesEligible += size

				if opts.DryRun {
					stats.SegmentsPending++
					stats.BytesPending += size
					stats.ObservedSourceSegmentsPending++
					stats.ObservedSourceBytesPending += size
					continue
				}
				candidates[id] = candidate{path: f.Path, size: size, observed: true}
			}
		} else {
			for id, f := range localFiles {
				if err := ctx.Err(); err != nil {
					return stats, err
				}
				size := lookupFileSize(id, f)
				observed := false
				if _, ok := observedSourceIDs[id]; ok {
					observed = true
					stats.ObservedSourceSegments++
					stats.ObservedSourceBytes += size
				}
				stats.SegmentsTotal++
				stats.BytesTotal += size

				if _, ok := referenced[id]; ok {
					stats.SegmentsReferenced++
					stats.BytesReferenced += size
					if observed {
						stats.ObservedSourceSegmentsReferenced++
						stats.ObservedSourceBytesReferenced += size
						if opts.DryRun && opts.ObservedSourceReferencedOut != nil {
							*opts.ObservedSourceReferencedOut = append(*opts.ObservedSourceReferencedOut, id)
						}
					}
					continue
				}
				if observed && opts.DryRun && opts.ObservedSourceUnreferencedOut != nil {
					*opts.ObservedSourceUnreferencedOut = append(*opts.ObservedSourceUnreferencedOut, id)
				}
				if _, ok := keptIDs[id]; ok {
					stats.SegmentsActive++
					stats.BytesActive += size
					if observed {
						stats.ObservedSourceSegmentsActive++
						stats.ObservedSourceBytesActive += size
					}
					continue
				}
				_, inUseProtected := protectedInUsePaths[f.Path]
				_, retainedProtected := protectedRetainedPaths[f.Path]
				if inUseProtected || retainedProtected {
					stats.SegmentsProtected++
					stats.BytesProtected += size
					if observed {
						stats.ObservedSourceSegmentsProtected++
						stats.ObservedSourceBytesProtected += size
					}
					switch {
					case inUseProtected && retainedProtected:
						stats.SegmentsProtectedOverlap++
						stats.BytesProtectedOverlap += size
						if observed {
							stats.ObservedSourceSegmentsProtectedOverlap++
							stats.ObservedSourceBytesProtectedOverlap += size
						}
					case inUseProtected:
						stats.SegmentsProtectedInUse++
						stats.BytesProtectedInUse += size
						if observed {
							stats.ObservedSourceSegmentsProtectedInUse++
							stats.ObservedSourceBytesProtectedInUse += size
						}
					default:
						stats.SegmentsProtectedRetained++
						stats.BytesProtectedRetained += size
						if observed {
							stats.ObservedSourceSegmentsProtectedRetained++
							stats.ObservedSourceBytesProtectedRetained += size
						}
					}
					continue
				}
				if _, ok := protectedPaths[f.Path]; ok {
					stats.SegmentsProtected++
					stats.BytesProtected += size
					stats.SegmentsProtectedOther++
					stats.BytesProtectedOther += size
					if observed {
						stats.ObservedSourceSegmentsProtected++
						stats.ObservedSourceBytesProtected += size
						stats.ObservedSourceSegmentsProtectedOther++
						stats.ObservedSourceBytesProtectedOther += size
					}
					continue
				}

				stats.SegmentsEligible++
				stats.BytesEligible += size
				if observed {
					stats.ObservedSourceSegmentsEligible++
					stats.ObservedSourceBytesEligible += size
				}

				if opts.DryRun {
					stats.SegmentsPending++
					stats.BytesPending += size
					if observed {
						stats.ObservedSourceSegmentsPending++
						stats.ObservedSourceBytesPending += size
					}
					continue
				}
				candidates[id] = candidate{path: f.Path, size: size, observed: observed}
			}
		}

		if opts.DryRun {
			if set != nil {
				_ = vm.Release(set)
				set = nil
			}
			return stats, nil
		}
		if len(candidates) == 0 {
			releaseFinalDurable()
			break
		}
		if hook := db.testValueLogGCBeforeRevalidateHook; hook != nil {
			hook()
		}
		if finalDurableHeld {
			// We already hold both publishPrepareMu and our granted FIFO
			// durablePublishMu turn across classification; validate directly
			// and release the durable turn before MarkZombie.
			if !observedOnly && scannedSeq != 0 && db.currentCommitSeq() != scannedSeq {
				releaseFinalDurable()
				return stats, errValueLogGCFinalRootDrifted
			}
			if err := recoverableRoots.revalidateWithDurablePublishLockHeld(); err != nil {
				releaseFinalDurable()
				if IsCompactStorageOnlyStaleRootError(err) {
					return stats, errValueLogGCFinalRootDrifted
				}
				return stats, err
			}
			releaseFinalDurable()
			break
		}
		// Consume the exact recovery authority only after classification is
		// complete. publishPrepareMu remains held, so no new visible root can make
		// one of these segments reachable between the final validation and zombie
		// mutation. Segments selected by an older recoverable root were excluded
		// during classification; eligible rewritten sources leave the current
		// ValueLogSet here, while snapshot/resource pins retain their exact physical
		// identities until every remaining reader releases them.
		wasPublishPrepareLocked := publishPrepareLocked
		publishPrepareLocked = false
		droppedPrepareGate, heldDurable, err := db.revalidateRecoverableRootsForValueLogGC(ctx, recoverableRoots, wasPublishPrepareLocked, !observedOnly && scannedSeq != 0, scannedSeq, true, &revalContentionRetries)
		if err != nil {
			return stats, err
		}
		publishPrepareLocked = true
		finalDurableHeld = heldDurable
		if droppedPrepareGate {
			// Re-run candidate classification under the freshly-acquired
			// publishPrepareMu (keeping the granted FIFO durable turn held) so
			// any pending-append or pre-spill file pin added while the gate was
			// released is observed before MarkZombie without surrendering the turn.
			continue
		}
		releaseFinalDurable()
		break
	}
	if len(candidates) > 0 {
		zombieFileIDs := make(map[uint32]struct{}, len(candidates))
		for id := range candidates {
			var retireErr error
			if hook := db.testValueLogGCMarkZombieHook; hook != nil {
				retireErr = hook(id)
			}
			if retireErr == nil {
				retireErr = db.closeSystemValueLogWriterIfFileID(id)
			}
			if retireErr == nil {
				retireErr = vm.MarkZombie(id)
			}
			if retireErr != nil {
				if opts.observedSourceOutcomeOut != nil {
					opts.observedSourceOutcomeOut[id] = retireErr
					delete(candidates, id)
					continue
				}
				return stats, retireErr
			}
			if opts.observedSourceOutcomeOut != nil {
				opts.observedSourceOutcomeOut[id] = nil
			}
			zombieFileIDs[id] = struct{}{}
		}
		if len(zombieFileIDs) > 0 {
			db.evictLeafPageReadCacheFileIDs(zombieFileIDs)
			if err := db.publishValueLogSetNoRefresh(); err != nil {
				return stats, err
			}
			// The new current topology no longer selects these files. Persistent
			// durable-root resource tokens and snapshot ValueLogSets now own any
			// required physical retention, so the capability's cloned pins can drop
			// before releasing this operation's local manager set.
			recoverableRoots.Release()
		}
	}

	if set != nil {
		_ = vm.Release(set)
		set = nil
	}

	if len(candidates) == 0 {
		if err := db.publishValueLogSetNoRefresh(); err != nil {
			return stats, err
		}
	}

	var deletedIDs []uint32
	for id, info := range candidates {
		if info.path == "" {
			continue
		}
		if _, err := os.Stat(info.path); err != nil {
			if os.IsNotExist(err) {
				stats.SegmentsDeleted++
				stats.BytesDeleted += info.size
				deletedIDs = append(deletedIDs, id)
				if info.observed {
					stats.ObservedSourceSegmentsDeleted++
					stats.ObservedSourceBytesDeleted += info.size
				}
			} else {
				return stats, err
			}
		}
	}
	if stats.SegmentsEligible > stats.SegmentsDeleted {
		stats.SegmentsPending = stats.SegmentsEligible - stats.SegmentsDeleted
	}
	if stats.BytesEligible > stats.BytesDeleted {
		stats.BytesPending = stats.BytesEligible - stats.BytesDeleted
	}
	if stats.ObservedSourceSegmentsEligible > stats.ObservedSourceSegmentsDeleted {
		stats.ObservedSourceSegmentsPending = stats.ObservedSourceSegmentsEligible - stats.ObservedSourceSegmentsDeleted
	}
	if stats.ObservedSourceBytesEligible > stats.ObservedSourceBytesDeleted {
		stats.ObservedSourceBytesPending = stats.ObservedSourceBytesEligible - stats.ObservedSourceBytesDeleted
	}

	if !observedOnly {
		currentSet := vm.CurrentSetNoRefresh()
		if currentSet != nil {
			if err := updateValueLogHealthAfterGC(db.dir, &valuelog.Set{Files: db.valueOnlyValueLogFiles(currentSet.Files)}, referenced); err != nil {
				if db.notifyError != nil {
					db.notifyError(fmt.Errorf("value-log health update after gc: %w", err))
				}
			}
			_ = vm.Release(currentSet)
		}
	}

	if !opts.DryRun && !db.readOnly {
		db.persistValueLogRefTrackerBestEffort()
		if len(deletedIDs) > 0 {
			valuelog.PruneRIDWatermarkFileIDs(db.dir, deletedIDs)
		}
	}
	if err := runPostValueLogGCHook(); err != nil {
		return stats, err
	}
	// On cached backends, PostValueLogGCHook reconciles/detaches retired
	// segments from the layered valueLogReader (releasing its stable pins and
	// shared read handles on Windows). Retry unpinned zombie removal right
	// afterward so reclaimed segments do not sit waiting on async backoff.
	if !opts.DryRun && len(candidates) > 0 && stats.SegmentsPending > 0 {
		// Even when RemoveUnpinnedZombies reports an error on one segment,
		// other candidates may have been unlinked (partial success); rescan
		// so counters and RID watermark pruning reflect confirmed absent paths.
		_ = vm.RemoveUnpinnedZombies()
		alreadyDeleted := make(map[uint32]struct{}, len(deletedIDs))
		for _, id := range deletedIDs {
			alreadyDeleted[id] = struct{}{}
		}
		var newlyDeleted []uint32
		for id, info := range candidates {
			if info.path == "" {
				continue
			}
			if _, seen := alreadyDeleted[id]; seen {
				continue
			}
			if _, statErr := os.Stat(info.path); statErr != nil && os.IsNotExist(statErr) {
				stats.SegmentsDeleted++
				stats.BytesDeleted += info.size
				newlyDeleted = append(newlyDeleted, id)
				if info.observed {
					stats.ObservedSourceSegmentsDeleted++
					stats.ObservedSourceBytesDeleted += info.size
				}
			}
		}
		if len(newlyDeleted) > 0 {
			if stats.SegmentsEligible >= stats.SegmentsDeleted {
				stats.SegmentsPending = stats.SegmentsEligible - stats.SegmentsDeleted
			} else {
				stats.SegmentsPending = 0
			}
			if stats.BytesEligible >= stats.BytesDeleted {
				stats.BytesPending = stats.BytesEligible - stats.BytesDeleted
			} else {
				stats.BytesPending = 0
			}
			if stats.ObservedSourceSegmentsEligible >= stats.ObservedSourceSegmentsDeleted {
				stats.ObservedSourceSegmentsPending = stats.ObservedSourceSegmentsEligible - stats.ObservedSourceSegmentsDeleted
			} else {
				stats.ObservedSourceSegmentsPending = 0
			}
			if stats.ObservedSourceBytesEligible >= stats.ObservedSourceBytesDeleted {
				stats.ObservedSourceBytesPending = stats.ObservedSourceBytesEligible - stats.ObservedSourceBytesDeleted
			} else {
				stats.ObservedSourceBytesPending = 0
			}
			if !db.readOnly {
				valuelog.PruneRIDWatermarkFileIDs(db.dir, newlyDeleted)
			}
		}
	}
	return stats, nil
}

func currentValueLogIDs(set *valuelog.Set) map[uint32]struct{} {
	active := make(map[uint32]struct{})
	if set == nil || len(set.Files) == 0 {
		return active
	}
	maxByLane := make(map[uint32]uint32)
	for id, f := range set.Files {
		if f == nil || f.IsRemote() {
			continue
		}
		lane, seq := valuelog.DecodeFileID(id)
		if cur, ok := maxByLane[lane]; !ok || seq > cur {
			maxByLane[lane] = seq
		}
	}
	for id, f := range set.Files {
		if f == nil || f.IsRemote() {
			continue
		}
		lane, seq := valuelog.DecodeFileID(id)
		if maxByLane[lane] == seq || f.IsCurrentWritable() {
			active[id] = struct{}{}
		}
	}
	return active
}

func mergeUniqueNonEmptyPaths(pathSets ...[]string) []string {
	seen := make(map[string]struct{})
	var out []string
	for _, paths := range pathSets {
		for _, path := range paths {
			if path == "" {
				continue
			}
			if _, ok := seen[path]; ok {
				continue
			}
			seen[path] = struct{}{}
			out = append(out, path)
		}
	}
	return out
}

func recentValueLogIDs(set *valuelog.Set, keepPerLane int) map[uint32]struct{} {
	if keepPerLane <= 1 {
		return currentValueLogIDs(set)
	}
	if set == nil || len(set.Files) == 0 {
		return nil
	}
	kept := make(map[uint32]struct{})
	maxByLane := make(map[uint32]uint32)
	for id := range set.Files {
		lane, seq := valuelog.DecodeFileID(id)
		if cur, ok := maxByLane[lane]; !ok || seq > cur {
			maxByLane[lane] = seq
		}
	}
	for id := range set.Files {
		lane, seq := valuelog.DecodeFileID(id)
		maxSeq := maxByLane[lane]
		if maxSeq <= seq || int64(maxSeq)-int64(seq) < int64(keepPerLane) {
			kept[id] = struct{}{}
		}
	}
	return kept
}

// IsValueLogSegmentTrackedZombie reports whether id is currently tracked as a
// retired zombie waiting on pinned readers/snapshots to drain before unlink.
func (db *DB) IsValueLogSegmentTrackedZombie(id uint32) bool {
	if db == nil || db.valueLogManager == nil {
		return false
	}
	return db.valueLogManager.IsTrackedZombie(id)
}

func recentValueLogIDsForProtectedPaths(set *valuelog.Set, keepPerLane int, protectedPaths []string) map[uint32]struct{} {
	if keepPerLane <= 1 || set == nil || len(set.Files) == 0 {
		return nil
	}
	if len(protectedPaths) == 0 {
		return nil
	}
	protected := make(map[string]struct{}, len(protectedPaths))
	for _, path := range protectedPaths {
		if path == "" {
			continue
		}
		protected[path] = struct{}{}
	}
	if len(protected) == 0 {
		return nil
	}
	protectedLanes := make(map[uint32]struct{})
	for id, f := range set.Files {
		if f == nil || f.Path == "" {
			continue
		}
		if _, ok := protected[f.Path]; !ok {
			continue
		}
		lane, _ := valuelog.DecodeFileID(id)
		protectedLanes[lane] = struct{}{}
	}
	if len(protectedLanes) == 0 {
		return nil
	}
	kept := make(map[uint32]struct{})
	maxByLane := make(map[uint32]uint32)
	for id := range set.Files {
		lane, seq := valuelog.DecodeFileID(id)
		if _, ok := protectedLanes[lane]; !ok {
			continue
		}
		if cur, ok := maxByLane[lane]; !ok || seq > cur {
			maxByLane[lane] = seq
		}
	}
	for id := range set.Files {
		lane, seq := valuelog.DecodeFileID(id)
		if _, ok := protectedLanes[lane]; !ok {
			continue
		}
		maxSeq := maxByLane[lane]
		if maxSeq <= seq {
			kept[id] = struct{}{}
			continue
		}
		delta := int64(maxSeq) - int64(seq)
		if delta < int64(keepPerLane) {
			kept[id] = struct{}{}
		}
	}
	return kept
}

func splitLocalAndRemoteValueLogFiles(files map[uint32]*valuelog.File) (local map[uint32]*valuelog.File, remoteSegments int, remoteBytes int64) {
	if len(files) == 0 {
		return nil, 0, 0
	}
	hasRemote := false
	for _, f := range files {
		if f != nil && f.IsRemote() {
			hasRemote = true
			break
		}
	}
	if !hasRemote {
		return files, 0, 0
	}
	local = make(map[uint32]*valuelog.File, len(files))
	for id, f := range files {
		if f != nil && f.IsRemote() {
			remoteSegments++
			remoteBytes += fileSize(f)
			continue
		}
		local[id] = f
	}
	return local, remoteSegments, remoteBytes
}

var fileSizeHook struct {
	mu sync.Mutex
	fn func(id uint32)
}

func registerFileSizeHook(hook func(id uint32)) func() {
	fileSizeHook.mu.Lock()
	prev := fileSizeHook.fn
	fileSizeHook.fn = hook
	fileSizeHook.mu.Unlock()
	return func() {
		fileSizeHook.mu.Lock()
		fileSizeHook.fn = prev
		fileSizeHook.mu.Unlock()
	}
}

func fileSize(f *valuelog.File) int64 {
	if f == nil {
		return 0
	}
	fileSizeHook.mu.Lock()
	hook := fileSizeHook.fn
	fileSizeHook.mu.Unlock()
	if hook != nil {
		hook(f.ID)
	}
	if f.IsRemote() {
		return f.RemoteSize()
	}
	if f.Path != "" {
		if info, err := os.Stat(f.Path); err == nil {
			return info.Size()
		}
	}
	return f.SizeBestEffort()
}
