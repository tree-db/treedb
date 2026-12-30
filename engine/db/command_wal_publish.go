package db

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"
	"treedb.dev/internal/mvccadmission"

	batchpkg "treedb.dev/engine/batch"
	"treedb.dev/engine/page"
	"treedb.dev/internal/adaptive"
	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/crypto"
	"treedb.dev/internal/durabilitycut"
	"treedb.dev/internal/freelist"
	"treedb.dev/internal/rootpublication"
	"treedb.dev/internal/transactionowner"
)

var (
	ErrCommandWALSplitPublish         = errors.New("treedb: command wal roots changed without advancing applied lsn")
	ErrCommandWALAppliedLSNRegression = errors.New("treedb: command wal applied lsn regression")
	ErrCommandWALAppliedLSNNonContig  = errors.New("treedb: command wal applied lsn non-contiguous")
)

type CommandWALLSNRange struct {
	First uint64
	Last  uint64
}

type conditionalCommitMutation struct {
	physicalOnly bool
	admission    mvccadmission.Summary
	entries      []batchpkg.Entry
	ranges       []batchpkg.DeleteRange
}

func (mutation conditionalCommitMutation) record(db *DB, commitSeq uint64) {
	if mutation.physicalOnly {
		return
	}
	db.conditionalRecordCommittedEntries(mutation.entries, mutation.ranges, commitSeq)
}

// privateCOWRewriteFinalization keeps maintenance-only inputs and outputs in one
// borrowed envelope so ordinary commits do not copy an extra output pointer in
// every finalizeCommitOptions value. Its lifetime ends when finalization returns;
// it must never be retained in queued publication state.
type privateCOWRewriteFinalization struct {
	// owner authorizes an ordinary physical candidate, never a canonical append,
	// accepted cut, logical install, or frontier advancement.
	owner *transactionowner.Owner
	// acceptedStateToken is filled from this installation after acceptance and
	// before any accepted-error wait, rather than by resampling the current root.
	acceptedStateToken *StateToken
}

func newPrivateCOWRewriteFinalization(owner *transactionowner.Owner, out *StateToken) *privateCOWRewriteFinalization {
	if owner == nil && out == nil {
		return nil
	}
	return &privateCOWRewriteFinalization{owner: owner, acceptedStateToken: out}
}

func (rewrite *privateCOWRewriteFinalization) rewriteOwner() *transactionowner.Owner {
	if rewrite == nil {
		return nil
	}
	return rewrite.owner
}

func (rewrite *privateCOWRewriteFinalization) captureAcceptedState(state *DBState) {
	if rewrite == nil || rewrite.acceptedStateToken == nil {
		return
	}
	out := rewrite.acceptedStateToken
	if state == nil {
		*out = StateToken{}
		return
	}
	// Copy directly into the borrowed output. Returning a StateToken first can
	// reserve its 48-byte temporary in every ordinary finalizer's stack frame.
	out.CommitSeq = state.CommitSeq
	out.RootPageID = state.RootPageID
	out.SystemRootPageID = state.SystemRootPageID
	out.AppliedCommandLSN = state.AppliedCommandLSN
	out.MaxEntryRevision = state.MaxEntryRevision
	out.LeafGenerationStateVersion = state.LeafGenerationStateVersion
}

type finalizeCommitOptions struct {
	privateCOWRewrite    *privateCOWRewriteFinalization
	physicalRootRewrites map[uint64]uint64
	commandWALSeal       *commandWALSealReceipt
	commandWALSealGroup  []*CommandWALIntent
	negativeCoverage     *negativeRootCoverage
	// prepareSnapshotReceipt runs with candidate/teardown custody and rootReuseMu
	abortSnapshotReceipt func() error
	// before EnqueueBuilt. Failure is preaccept; original cleanup remains owned.
	prepareSnapshotReceipt func(*rootPublicationVisibleInstallV1) error
	preparedLimits         *PreparedRootPublicationLimits
	commandWALPublish      bool
	poisonUnacceptedRawWAL bool
	appliedCommandLSN      uint64
	appliedRanges          []CommandWALLSNRange
	skipPrePublishFlush    bool
	// publishPrepareGuard transfers a caller-owned publishPrepareMu.RLock lease
	// when skipPrePublishFlush is true so queued publication releases it before
	// waiting on Coordinator admission or durability barriers.
	publishPrepareGuard         *finalizeCommitPrepareGuard
	syncMetaPageOnly            bool
	skipConditionalRootConflict bool
	// maintenanceCommit marks internal storage-maintenance publications (value-log
	// rewrite swaps, leaf-generation pack rewrites, index compaction) regardless of
	// whether a private-COW owner is present. These commits still advance
	// PublishedWriteBytes for clean-latch invalidation, but must not notify the
	// foreground write-volume observer.
	maintenanceCommit    bool
	refreshDeletedLeaves bool
	maxEntryRevision     page.EntryRevision
	durablePublishLocked bool
	// durablePublishRelease transfers a caller-owned durablePublishMu lease to
	// the finalizer and clears the caller's ownership flag exactly once. It is
	// required whenever durablePublishLocked is true.
	durablePublishRelease func()
	// onAccepted runs once right after the new root state is installed in memory
	// and durablePublishMu is released, before waiting for physical root
	// publication or dispatching post-commit durability callbacks.
	onAccepted func()
	// rootPublicationBuilder is an admitted builder lease acquired before any
	// caller-owned durable publication lock. The finalizer consumes its final
	// handle atomically with the visible candidate handoff.
	rootPublicationBuilder *rootpublication.BuilderToken
	acceptedPrefixCut      *rootpublication.AcceptedCut
	// closeTeardownPinned proves the caller acquired teardownMu for reading
	// before Close could revoke write admission and will retain that lease
	// through commit post-work. It permits an already-admitted publication to
	// finish capturing its stable index identity after Close has set closing.
	closeTeardownPinned bool
	// durableIndex is the exact index generation against which the caller built
	// its roots. Root-releasing callers capture it before dropping construction
	// serialization so an online vacuum cannot redirect publication to a
	// replacement file with coincident page IDs.
	durableIndex *indexGen
	// expectedBaseCommitSeq binds a constructed root to the visible generation
	// it was derived from. Page IDs alone are ABA-unsafe once COW reuse begins.
	expectedBaseCommitSeq    uint64
	hasExpectedBaseCommitSeq bool
	// releaseRootSerialization releases the caller's root-construction locks
	// once the private roots and exact dependencies needed by the next phase
	// are captured. The durable publication gate continues to order visibility.
	releaseRootSerialization func()
	// recordVacuumMutation transfers a successful primary-tree mutation into the
	// online-vacuum tail before durablePublishMu can pass to cutover. Cutover
	// acquires that same fence before stopping and draining the recorder, so a
	// visible old-generation commit cannot fall between publication and capture.
	recordVacuumMutation func()
	// conditionalMutation installs exact conflict evidence after root swap,
	// outside the view latch and before durablePublishMu permits the next
	// builder/validator to proceed. New snapshots already include this sequence.
	conditionalMutation conditionalCommitMutation
	// durableResources transfers producer-owned exact external handles into the
	// candidate root's dependency manifest. The finalizer consumes the set.
	durableResources *rootpublication.StableResourceSet
	// leafManifestAlreadyPersistent marks an exact immutable manifest revision
	// already carried by durableResources. Post-work may build rebuildable
	// record-length indexes, but must not create a second manifest revision after
	// the meta has selected the producer's exact one.
	leafManifestAlreadyPersistent bool
	ordinaryLeafManifestBound     bool
	packedRootPublication         *packedRootPublication
	// durableResourceRequirements scopes exact logical obligations for external
	// resources whose physical files can outlive several root generations.
	durableResourceRequirements rootpublication.StableLogicalObligationRequirements
	// durableResourceMutation is exact root-local addition/removal evidence used
	// to derive inherited resource pins without replaying retained history.
	durableResourceMutation rootpublication.StableLogicalObligationMutation
	// durableResourceAppendMutation is collections-owned root-validated append
	// evidence whose exact requirement oracle remains lazy until capture cannot
	// certify it against the visible base and producer commitments.
	durableResourceAppendMutation       rootpublication.StableLogicalObligationMutation
	durableResourceRequirementWork      rootpublication.StableResourceClosureWork
	durableResourceRequirementsFallback func() (rootpublication.StableLogicalObligationRequirements, rootpublication.StableResourceClosureWork, error)
	// valueLogPublicationLocked proves the caller already owns the exclusive
	// valueLogPublicationMu lease. Candidate dependency capture must reuse that
	// lease instead of recursively acquiring its read side.
	valueLogPublicationLocked bool
	// publishTiming is optional request-scoped diagnostics owned by the
	// higher-level command-WAL publisher. It subdivides queued root
	// finalization without affecting publication ordering or durability.
	publishTiming *CommandWALPublishTiming
}

func (opts *finalizeCommitOptions) releaseRootConstruction() {
	if release := opts.releaseRootSerialization; release != nil {
		opts.releaseRootSerialization = nil
		release()
	}
}

func (db *DB) publishCommandWALRoots(newRootID uint64, sysRootID uint64, appliedLSN uint64, covered []CommandWALLSNRange, sync bool) error {
	return db.publishCommandWALRootsWithMode(newRootID, sysRootID, appliedLSN, covered, sync, false, false, false, false, nil)
}

func (db *DB) publishCurrentCommandWALRoots(appliedLSN uint64, covered []CommandWALLSNRange, sync bool) error {
	return db.publishCommandWALRootsWithMode(0, 0, appliedLSN, covered, sync, true, false, false, false, nil)
}

func (db *DB) publishCurrentCommandWALRootsTeardownPinned(appliedLSN uint64, covered []CommandWALLSNRange, sync bool) error {
	return db.publishCommandWALRootsWithMode(0, 0, appliedLSN, covered, sync, true, true, false, false, nil)
}

func (db *DB) publishCurrentCommandWALRootsExactTeardownPinned(appliedLSN uint64, covered []CommandWALLSNRange, sync bool, owner *transactionowner.Owner, requireConvergedSlots bool) error {
	return db.publishCommandWALRootsWithConvergence(0, 0, appliedLSN, covered, sync, true, true, true, true, owner, requireConvergedSlots)
}

func (db *DB) publishCommandWALRootsWithMode(newRootID uint64, sysRootID uint64, appliedLSN uint64, covered []CommandWALLSNRange, sync bool, currentRoots bool, teardownPinned bool, forceExactDependencyScan bool, maintenanceCommit bool, owner *transactionowner.Owner) error {
	return db.publishCommandWALRootsWithConvergence(newRootID, sysRootID, appliedLSN, covered, sync, currentRoots, teardownPinned, forceExactDependencyScan, maintenanceCommit, owner, false)
}

func (db *DB) publishCommandWALRootsWithConvergence(newRootID uint64, sysRootID uint64, appliedLSN uint64, covered []CommandWALLSNRange, sync bool, currentRoots bool, teardownPinned bool, forceExactDependencyScan bool, maintenanceCommit bool, owner *transactionowner.Owner, requireConvergedSlots bool) error {
	return db.publishCommandWALRootsWithConvergenceContext(context.Background(), newRootID, sysRootID, appliedLSN, covered, sync, currentRoots, teardownPinned, forceExactDependencyScan, maintenanceCommit, owner, requireConvergedSlots)
}

func (db *DB) publishCommandWALRootsWithConvergenceContext(ctx context.Context, newRootID uint64, sysRootID uint64, appliedLSN uint64, covered []CommandWALLSNRange, sync bool, currentRoots bool, teardownPinned bool, forceExactDependencyScan bool, maintenanceCommit bool, owner *transactionowner.Owner, requireConvergedSlots bool) error {
	if db == nil {
		return ErrClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if !teardownPinned {
		if err := rlockRWMutexContext(ctx, &db.teardownMu); err != nil {
			return err
		}
		defer db.teardownMu.RUnlock()
	}
	if !maintenanceCommit {
		if err := db.publishPrepareMu.WaitWhileWriterWaitingContext(ctx); err != nil {
			return err
		}
	}
	builder, err := db.acquireCommandWALPublicationBuilderContextV1(ctx)
	if err != nil {
		return err
	}
	if builder != nil {
		defer builder.Release()
	}
	writeLocked := true
	unlockWrite := func() {
		if writeLocked {
			writeLocked = false
			db.writeMu.Unlock()
		}
	}
	defer unlockWrite()
	durablePublishLocked := false
	releaseDurablePublish := func() {
		if durablePublishLocked {
			db.durablePublishMu.Unlock()
			durablePublishLocked = false
		}
	}
	defer releaseDurablePublish()
	var (
		baseSeq          uint64
		rootsUnchanged   bool
		negativeCoverage *negativeRootCoverage
	)
	if !currentRoots {
		db.mu.RLock()
		baseSeq = db.meta.CommitSeq
		rootsUnchanged = newRootID == db.meta.UserRootPageID && sysRootID == db.meta.SystemRootPageID
		db.mu.RUnlock()
	}
	if hook := db.testCommandWALBeforeDurablePublishLockHook; hook != nil {
		hook()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// Acquire publishPrepareMu.RLockNested before durablePublishMu.Lock so
	// holding writeMu never blocks behind a waiting GC writer and never inverts
	// against optimistic/rewrite publishers.
	publishPrepareGuard, err := db.acquireFinalizeCommitPrepareGuardNestedContext(ctx)
	if err != nil {
		return err
	}
	defer publishPrepareGuard.Release()
	if !db.durablePublishMu.LockContext(ctx) {
		if err := ctx.Err(); err != nil {
			return err
		}
		return context.Canceled
	}
	durablePublishLocked = true
	if err := ctx.Err(); err != nil {
		return err
	}
	idx := db.idx.Load()
	if currentRoots {
		// Applied-LSN-only publications carry no constructed root candidate.
		// Bind them to the latest roots only after entering the durable publish
		// gate so a maintenance/manual publication that won the gate cannot be
		// overwritten by roots captured before the wait.
		db.mu.RLock()
		baseSeq = db.meta.CommitSeq
		metaAppliedLSN := db.meta.AppliedCommandLSN
		newRootID = db.meta.UserRootPageID
		sysRootID = db.meta.SystemRootPageID
		db.mu.RUnlock()
		if requireConvergedSlots &&
			((owner == nil && appliedLSN != metaAppliedLSN) ||
				!db.durableRootSlotsConvergedLocked(baseSeq, metaAppliedLSN)) {
			return errDurableRootSlotsNotConverged
		}
		rootsUnchanged = true
		// This path binds the existing user root, rather than accepting a
		// constructed candidate. Transfer only coverage of this exact base.
		negativeCoverage = db.prepareNegativeCoverage(idx, baseSeq, newRootID, newRootID, nil)
	} else {
		if requireConvergedSlots {
			db.mu.RLock()
			metaAppliedLSN := db.meta.AppliedCommandLSN
			db.mu.RUnlock()
			if (owner == nil && appliedLSN != metaAppliedLSN) ||
				!db.durableRootSlotsConvergedLocked(baseSeq, metaAppliedLSN) {
				return errDurableRootSlotsNotConverged
			}
		}
		if rootsUnchanged {
			// Re-verify under durablePublishMu so rawIndexID matches idx.id at
			// publish time and concurrent commits/cutovers cannot alias a stale base.
			db.mu.RLock()
			rootsUnchanged = db.meta.CommitSeq == baseSeq && newRootID == db.meta.UserRootPageID && sysRootID == db.meta.SystemRootPageID
			db.mu.RUnlock()
		}
	}
	var vlogRefDelta *valueLogRefDelta
	if rootsUnchanged && !forceExactDependencyScan {
		vlogRefDelta = db.newNoopValueLogRefDeltaForRootsIfTrackable(idx, baseSeq, newRootID)
	}
	unlockWrite()
	if err := db.flushFlushApplyPrepareGuard(publishPrepareGuard, sync); err != nil {
		if vlogRefDelta != nil {
			releaseValueLogRefDelta(vlogRefDelta)
		}
		return err
	}

	finalizeOpts := finalizeCommitOptions{
		negativeCoverage:         negativeCoverage,
		commandWALPublish:        owner == nil,
		appliedCommandLSN:        appliedLSN,
		appliedRanges:            covered,
		skipPrePublishFlush:      true,
		publishPrepareGuard:      publishPrepareGuard,
		maintenanceCommit:        maintenanceCommit,
		refreshDeletedLeaves:     forceExactDependencyScan,
		durablePublishLocked:     true,
		durablePublishRelease:    releaseDurablePublish,
		rootPublicationBuilder:   builder,
		closeTeardownPinned:      true,
		releaseRootSerialization: func() {},
		expectedBaseCommitSeq:    baseSeq,
		hasExpectedBaseCommitSeq: true,
	}
	if owner != nil {
		finalizeOpts.privateCOWRewrite = newPrivateCOWRewriteFinalization(owner, nil)
		finalizeOpts.appliedCommandLSN = 0
		finalizeOpts.appliedRanges = nil
	}
	post, err := db.finalizeCommitLockedWithOptions(
		newRootID,
		sysRootID,
		nil,
		sync,
		adaptive.Metrics{},
		nil,
		false,
		vlogRefDelta,
		nil,
		nil,
		finalizeOpts,
	)
	if err != nil {
		if vlogRefDelta != nil {
			releaseValueLogRefDelta(vlogRefDelta)
		}
		return err
	}
	db.finalizeCommitPostWork(post)
	return nil
}

// PublishCommandWALAppliedLSN publishes the current roots with an advanced
// AppliedCommandLSN. Callers must only pass ranges for command frames already
// reflected in the current roots.
func (db *DB) PublishCommandWALAppliedLSN(appliedLSN uint64, covered []CommandWALLSNRange, sync bool) error {
	if db == nil {
		return ErrClosed
	}
	unlockCommandWALPublish := db.lockCommandWALRawPublishWithTeardown()
	defer unlockCommandWALPublish()
	return db.publishCurrentCommandWALRootsTeardownPinned(appliedLSN, covered, sync)
}

func commandWALCheckpointFallbackNeedsRefresh(appliedLSN uint64, selected, fallback rootpublication.DurableRootRecordV1) bool {
	return appliedLSN != 0 && selected.AppliedCommandLSN == appliedLSN &&
		(fallback.AppliedCommandLSN < selected.AppliedCommandLSN ||
			fallback.UserRootPageID != selected.UserRootPageID ||
			fallback.SystemRootPageID != selected.SystemRootPageID)
}

// commandWALCheckpointRootsEqualLocked compares the actual selected recovery
// operands under durablePublishMu. V6 gives each complete directory a distinct
// fixed-slot address; only that address and its checksum are physical labels.
// Every other directory byte, the arena identity and system authority must match.
func (db *DB) commandWALCheckpointRootsEqualLocked(selected, fallback rootpublication.DurableRootRecordV1) bool {
	if selected.SystemRootPageID != fallback.SystemRootPageID {
		return false
	}
	primary := db.durableRoot.primary
	if primary == nil || db.idx.Load() == nil || db.idx.Load().primary == nil || !db.idx.Load().primary.CapsuleFormatV6() {
		return selected.UserRootPageID == fallback.UserRootPageID
	}
	slot := db.durableRoot.slot
	if slot > 1 {
		return false
	}
	current, previous := primary.capsuleViews[slot], primary.capsuleViews[slot^1]
	if current.Slot() != slot || previous.Slot() != slot^1 || current.Current().Record != selected || previous.Current().Record != fallback || len(current.Image()) != rootpublication.PrimaryCapsuleSizeV6 || len(previous.Image()) != rootpublication.PrimaryCapsuleSizeV6 || len(primary.capsuleImages[slot]) != rootpublication.PrimaryCapsuleSizeV6 || len(primary.capsuleImages[slot^1]) != rootpublication.PrimaryCapsuleSizeV6 {
		return false
	}
	if !bytes.Equal(primary.capsuleImages[slot], current.Image()) || !bytes.Equal(primary.capsuleImages[slot^1], previous.Image()) {
		return false
	}
	cp, fp := current.Current().Primary, previous.Current().Primary
	if cp.ArenaUUID != db.idx.Load().primary.UUID() || cp.ArenaUUID != fp.ArenaUUID || cp.SystemDigest == ([32]byte{}) || cp.SystemDigest != fp.SystemDigest {
		return false
	}
	a, b := current.Directory(), previous.Directory()
	if len(a) != page.PageSize || len(b) != page.PageSize || page.DecodeHeader(a).PageID != selected.UserRootPageID || page.DecodeHeader(b).PageID != fallback.UserRootPageID || !page.VerifyChecksumNonMutating(a) || !page.VerifyChecksumNonMutating(b) || sha256.Sum256(a) != cp.DirectoryDigest || sha256.Sum256(b) != fp.DirectoryDigest {
		return false
	}
	// [0,8) is PageID; [8,12) is checksum. Retain flags/count [12,16)
	// and the entire canonical directory, including all reserved/padding bytes.
	return bytes.Equal(a[12:], b[12:])
}

func (db *DB) commandWALCheckpointFallbackNeedsRefreshLocked(appliedLSN uint64, selected, fallback rootpublication.DurableRootRecordV1) bool {
	idx := db.idx.Load()
	if idx == nil || idx.primary == nil || !idx.primary.CapsuleFormatV6() {
		return commandWALCheckpointFallbackNeedsRefresh(appliedLSN, selected, fallback)
	}
	return appliedLSN != 0 && selected.AppliedCommandLSN == appliedLSN && (fallback.AppliedCommandLSN != selected.AppliedCommandLSN || !db.commandWALCheckpointRootsEqualLocked(selected, fallback))
}

// RefreshCommandWALCheckpointFallback republishes the current durable root when
// the recovery fallback slot names older command coverage or different roots.
// It does not append a command frame or advance the LSN.
//
// Checkpoints and root-changing maintenance share this seam. The backend
// raw-publish lock excludes new command frames while it decides and refreshes.
func (db *DB) RefreshCommandWALCheckpointFallback() error {
	return db.RefreshCommandWALCheckpointFallbackContext(context.Background())
}

// RefreshCommandWALCheckpointFallbackContext is RefreshCommandWALCheckpointFallback
// with cooperative cancellation while waiting for locks and durable root
// publication.
func (db *DB) RefreshCommandWALCheckpointFallbackContext(ctx context.Context) error {
	if db == nil || !db.commandWAL {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return db.refreshDurableRootFallbackContext(ctx)
}

var (
	errDurableRootFallbackDidNotConverge = errors.New("command WAL checkpoint fallback refresh did not converge")
	errDurableRootSlotsNotConverged      = errors.New("treedb: durable root slots not converged")
)

func (db *DB) durableRootSlotsConvergedLocked(expectedCommitSeq, expectedAppliedLSN uint64) bool {
	if db.durableRoot.pending != nil || len(db.durableRoot.ambiguous) != 0 || db.durableRoot.slot > 1 {
		return false
	}
	selected := db.durableRoot.slotRecord[db.durableRoot.slot]
	fallback := db.durableRoot.slotRecord[db.durableRoot.slot^1]
	return selected.CommitSeq > 0 &&
		selected.CommitSeq == expectedCommitSeq &&
		selected.AppliedCommandLSN == expectedAppliedLSN &&
		(fallback.CommitSeq == 0 ||
			(fallback.AppliedCommandLSN == selected.AppliedCommandLSN &&
				db.commandWALCheckpointRootsEqualLocked(selected, fallback)))
}

// checkpointFallbackMinRetiredPages triggers same-CommitSeq two-slot fallback
// convergence at the end of Checkpoint() when the lagging alternate slot pins
// at least this many retired index pages (4 MiB), or >= 10% of highWater once
// at least checkpointFallbackMinRatioRetiredPages (256 KiB) are retired.
const (
	checkpointFallbackMinRetiredPages      uint64 = 1024
	checkpointFallbackMinRatioRetiredPages uint64 = 64
)

// testConvergeFallbackWriteHook is a test-only fault-injection hook invoked
// immediately before writing the converged durable fallback meta slot.
var testConvergeFallbackWriteHook func(fallback uint64) error

// convergeDurableRootFallbackIfHighRetiredDebt writes the already-durable
// selected DurableMetaV1 to the lagging alternate slot when retired index page
// debt is material, without advancing CommitSeq or DurableSeq. Caller must hold
// teardownMu.RLock. Obeys global lock order:
// teardownMu.RLock -> commandWALRawPublishMu -> writeMu -> durablePublishMu -> runtime.mu.
func (db *DB) convergeDurableRootFallbackIfHighRetiredDebt(writeLocked, rawPublishHeld bool) error {
	return db.convergeDurableRootFallbackIfHighRetiredDebtContext(context.Background(), writeLocked, rawPublishHeld)
}

func (db *DB) convergeDurableRootFallbackIfHighRetiredDebtContext(ctx context.Context, writeLocked, rawPublishHeld bool) error {
	if db == nil || db.closing.Load() || db.readOnly || db.publicationPoisoned.Load() || db.privateCOWOwner != nil || db.nativeSemanticActive.Load() {
		return nil
	}
	if ctx != nil && ctx.Err() != nil {
		return nil
	}
	if !rawPublishHeld && !writeLocked && db.commandWAL {
		if !db.commandWALRawPublishMu.TryLock() {
			return nil
		}
		defer db.commandWALRawPublishMu.Unlock()
	}
	if !writeLocked {
		if ctx != nil && ctx.Done() != nil {
			if !db.writeMu.TryLock() {
				return nil
			}
		} else {
			db.writeMu.Lock()
		}
		defer db.writeMu.Unlock()
	}
	if db.vacuumCutoverInProgress.Load() {
		// Online vacuum holds durablePublishMu across its final replacement sync
		// and will reacquire writeMu to install a fresh index. Skip opportunistic
		// fallback convergence here so we never invert writeMu -> durablePublishMu
		// against vacuum's durablePublishMu -> writeMu reacquisition.
		return nil
	}
	if db.closing.Load() || db.readOnly || db.publicationPoisoned.Load() {
		return nil
	}
	idx := db.idx.Load()
	if idx == nil || idx.pager == nil || idx.allocator == nil || idx.primary != nil {
		return nil
	}
	if idx.allocator.COWGenerationV1() == nil {
		return nil
	}
	rf := idx.allocator.ReuseFloorStats()
	if !rf.Valid || (rf.RetiredIDs < checkpointFallbackMinRetiredPages &&
		(rf.RetiredIDs < checkpointFallbackMinRatioRetiredPages || rf.HighWater == 0 || rf.RetiredIDs*10 < rf.HighWater)) {
		return nil
	}
	db.mu.RLock()
	runtime := db.rootPublication
	db.mu.RUnlock()

	if ctx != nil && ctx.Done() != nil {
		if !db.durablePublishMu.TryLock() {
			return nil
		}
	} else {
		db.durablePublishMu.Lock()
	}
	if db.durableRoot.pending != nil || len(db.durableRoot.ambiguous) != 0 || db.durableRoot.primary != nil || db.durableRoot.slot > 1 || db.activeSealPin.Load() != nil {
		db.durablePublishMu.Unlock()
		return nil
	}
	slot := db.durableRoot.slot
	fallback := slot ^ 1
	selectedCommit := db.durableRoot.slotCommit[slot]
	fallbackCommit := db.durableRoot.slotCommit[fallback]
	if selectedCommit == 0 || fallbackCommit == 0 || fallbackCommit >= selectedCommit {
		db.durablePublishMu.Unlock()
		return nil
	}
	selectedMeta := db.durableRoot.slotMeta[slot]
	selectedRecord := db.durableRoot.slotRecord[slot]
	if selectedMeta.CommitSeq != selectedCommit || selectedRecord.CommitSeq != selectedCommit {
		db.durablePublishMu.Unlock()
		return nil
	}
	var runtimeLocked bool
	if runtime != nil {
		runtime.mu.Lock()
		runtimeLocked = true
		if runtime.activeSeal != nil || runtime.poison != nil || len(runtime.seals) != 0 || len(runtime.debt) != 0 || len(runtime.visibleMembers) != 0 {
			runtime.mu.Unlock()
			db.durablePublishMu.Unlock()
			return nil
		}
	}
	unlockAll := func() {
		if runtimeLocked {
			runtime.mu.Unlock()
			runtimeLocked = false
		}
		db.durablePublishMu.Unlock()
	}
	displacedMeta := db.durableRoot.slotMeta[fallback]
	displacedRecord := db.durableRoot.slotRecord[fallback]
	var retirementStorage [2]freelist.COWRetirementV1
	displacedRetirements, err := appendDurableRootSlotRetirementsV1(retirementStorage[:0], displacedMeta, displacedRecord, selectedRecord)
	if err != nil {
		unlockAll()
		return err
	}
	selectedResources := db.durableRoot.slotResources[slot]
	var clonedResources *rootpublication.StableResourceSet
	if selectedResources != nil {
		clonedResources, err = rootpublication.CloneStableResourceSetExcludingKinds(selectedResources)
		if err != nil {
			unlockAll()
			return err
		}
	}
	if ctx != nil && ctx.Err() != nil {
		unlockAll()
		return nil
	}
	writeFallback := func() error {
		if testConvergeFallbackWriteHook != nil {
			if err := testConvergeFallbackWriteHook(fallback); err != nil {
				return err
			}
		}
		return writeDurableMetaSlotV1(durablePagerSinkV1{pager: idx.pager}, fallback, selectedMeta)
	}
	if err := writeFallback(); err != nil {
		poisonErr := errors.Join(err, ErrRecoveryRequired)
		db.publicationPoisoned.Store(true)
		if runtime != nil && runtime.poison == nil {
			runtime.poison = poisonErr
		}
		unlockAll()
		return poisonErr
	}
	if err := idx.pager.Sync(); err != nil {
		poisonErr := errors.Join(err, ErrRecoveryRequired)
		db.publicationPoisoned.Store(true)
		if runtime != nil && runtime.poison == nil {
			runtime.poison = poisonErr
		}
		unlockAll()
		return poisonErr
	}
	previousResources := db.durableRoot.slotResources[fallback]
	db.durableRoot.slotCommit[fallback] = selectedCommit
	db.durableRoot.slotMeta[fallback] = selectedMeta
	db.durableRoot.slotRecord[fallback] = selectedRecord
	db.durableRoot.slotResources[fallback] = clonedResources
	// Retire displaced fallback manifest pages (at displacedMeta.CommitSeq) and
	// root record (at selectedRecord.CommitSeq when selectedRecord links it as
	// ParentRecordPageID) so lineage stays intact while preventing metadata leaks.
	var retireErr error
	for _, r := range displacedRetirements {
		if len(r.PageIDs) == 0 {
			continue
		}
		if err := idx.allocator.RetireCOWV1(r.PageIDs, r.LastReachableCommitSeq); err != nil {
			retireErr = err
			break
		}
	}
	if retireErr == nil {
		if plan, err := db.durableRootReusePlanForPublishV1(db.durableRoot); err == nil {
			if plan.useInterval {
				idx.allocator.PruneCOWWithIntervalV1(plan.interval)
			} else {
				idx.allocator.PruneCOWV1(plan.single)
			}
		}
	}
	unlockAll()
	if previousResources != nil {
		if err := db.retainResourceCleanupError(previousResources.ReleaseWithError()); err != nil {
			return errors.Join(retireErr, err)
		}
	}
	return retireErr
}

// Maintenance may also converge an unjournaled fallback after rebuilding the
// index. Both slots then retain the already-durable current closure; independent
// readers and prepared members keep their own old resources pinned through GC.
func (db *DB) refreshDurableRootFallback() error {
	return db.refreshDurableRootFallbackWithOwnerAndHookContext(context.Background(), nil, nil)
}

func (db *DB) refreshDurableRootFallbackContext(ctx context.Context) error {
	return db.refreshDurableRootFallbackWithOwnerAndHookContext(ctx, nil, nil)
}

func (db *DB) refreshDurableRootFallbackWithOwner(owner *transactionowner.Owner) error {
	return db.refreshDurableRootFallbackWithOwnerAndHookContext(context.Background(), owner, nil)
}

func durableRootFallbackForwardAdvanceAction(commandWAL, hasOwner bool, want uint64, selected, fallback rootpublication.DurableRootRecordV1, rootsEqual bool) (alreadyConverged, shouldRetry bool) {
	if !commandWAL || hasOwner || selected.AppliedCommandLSN <= want || fallback.AppliedCommandLSN < want {
		return false, false
	}
	if fallback.AppliedCommandLSN == selected.AppliedCommandLSN && rootsEqual {
		return true, false
	}
	return false, true
}

func (db *DB) refreshDurableRootFallbackWithOwnerAndHook(owner *transactionowner.Owner, afterPublish func()) error {
	return db.refreshDurableRootFallbackWithOwnerAndHookContext(context.Background(), owner, afterPublish)
}

func (db *DB) refreshDurableRootFallbackWithOwnerAndHookContext(ctx context.Context, owner *transactionowner.Owner, afterPublish func()) error {
	if db == nil {
		return ErrClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if db.nativeSemanticActive.Load() && owner != db.privateCOWOwner {
		return nil
	}
	// Keep the predicate and same-LSN publication in the raw-publish domain.
	// The public cached owner holds its operation gate as well, but backend
	// command-WAL publishers do not use that gate. Holding this existing
	// backend serialization prevents new command frames from being appended
	// while the fallback is refreshed; already-appended relaxed intents may
	// still publish a strictly forward AppliedCommandLSN across the inner
	// durablePublishMu release window.
	var unlockCommandWALPublish func()
	var lockErr error
	if db.commandWAL && owner == nil {
		unlockCommandWALPublish, lockErr = db.lockCommandWALRawPublishWithTeardownContext(ctx)
		if lockErr != nil {
			return lockErr
		}
	} else {
		// The command-WAL raw-publish guard is either inactive in this profile
		// or the authenticated private COW owner already holds its writer fence.
		// The inner current-root publisher still requires original teardown custody.
		if lockErr = rlockRWMutexContext(ctx, &db.teardownMu); lockErr != nil {
			return lockErr
		}
		unlockCommandWALPublish = db.teardownMu.RUnlock
	}
	defer unlockCommandWALPublish()
	const maxAttempts = 2
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		// Vacuum replaces the publication runtime while holding writeMu and db.mu.
		// Keep its cutover out through the matching durable-slot sample.
		if err := rlockRWMutexContext(ctx, &db.writeMu); err != nil {
			return err
		}
		if err := db.waitForVacuumCutoverReadLockedContext(ctx); err != nil {
			return err
		}
		db.mu.RLock()
		runtime := db.rootPublication
		visible := db.state.Load()
		db.mu.RUnlock()
		if visible == nil {
			db.writeMu.RUnlock()
			return ErrClosed
		}
		if runtime != nil && runtime.coordinator != nil {
			if err := runtime.coordinator.WaitThrough(ctx, visible.CommitSeq); err != nil {
				db.writeMu.RUnlock()
				if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
					return err
				}
				return publicRootPublicationErrorV1(err)
			}
		}
		if !db.durablePublishMu.LockContext(ctx) {
			db.writeMu.RUnlock()
			if err := ctx.Err(); err != nil {
				return err
			}
			return context.Canceled
		}
		if db.durableRoot.slot > 1 {
			db.durablePublishMu.Unlock()
			db.writeMu.RUnlock()
			return fmt.Errorf("command WAL checkpoint fallback: invalid selected root slot %d", db.durableRoot.slot)
		}
		selected := db.durableRoot.slotRecord[db.durableRoot.slot]
		fallback := db.durableRoot.slotRecord[db.durableRoot.slot^1]
		state := db.state.Load()
		needsRefresh := state != nil && db.commandWALCheckpointFallbackNeedsRefreshLocked(state.AppliedCommandLSN, selected, fallback)
		if !db.commandWAL {
			needsRefresh = state != nil && selected.AppliedCommandLSN == state.AppliedCommandLSN &&
				(fallback.AppliedCommandLSN != selected.AppliedCommandLSN || !db.commandWALCheckpointRootsEqualLocked(selected, fallback))
		}
		db.durablePublishMu.Unlock()
		db.writeMu.RUnlock()
		if !needsRefresh {
			return nil
		}
		want := state.AppliedCommandLSN
		// Call the inner publisher while retaining the raw-publish guard above;
		// PublishCommandWALAppliedLSN would otherwise reacquire it. This remains a
		// same-root, same-LSN metadata publication and cannot append a WAL frame.
		if err := db.publishCommandWALRootsWithConvergenceContext(ctx, 0, 0, want, nil, true, true, true, false, true, owner, false); err != nil {
			return err
		}
		if afterPublish != nil {
			afterPublish()
		}
		if err := rlockRWMutexContext(ctx, &db.writeMu); err != nil {
			return err
		}
		if err := db.waitForVacuumCutoverReadLockedContext(ctx); err != nil {
			return err
		}
		db.mu.RLock()
		runtime = db.rootPublication
		refreshed := db.state.Load()
		db.mu.RUnlock()
		if refreshed == nil {
			db.writeMu.RUnlock()
			return ErrClosed
		}
		if runtime != nil && runtime.coordinator != nil {
			if err := runtime.coordinator.WaitThrough(ctx, refreshed.CommitSeq); err != nil {
				db.writeMu.RUnlock()
				if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
					return err
				}
				return publicRootPublicationErrorV1(err)
			}
		}
		if !db.durablePublishMu.LockContext(ctx) {
			db.writeMu.RUnlock()
			if err := ctx.Err(); err != nil {
				return err
			}
			return context.Canceled
		}
		if db.durableRoot.slot > 1 {
			slot := db.durableRoot.slot
			db.durablePublishMu.Unlock()
			db.writeMu.RUnlock()
			return fmt.Errorf("command WAL checkpoint fallback: invalid refreshed root slot %d", slot)
		}
		selected = db.durableRoot.slotRecord[db.durableRoot.slot]
		fallback = db.durableRoot.slotRecord[db.durableRoot.slot^1]
		rootsEqual := db.commandWALCheckpointRootsEqualLocked(selected, fallback)
		if selected.AppliedCommandLSN == want && fallback.AppliedCommandLSN == want && rootsEqual {
			db.durablePublishMu.Unlock()
			db.writeMu.RUnlock()
			return nil
		}
		alreadyConverged, shouldRetry := durableRootFallbackForwardAdvanceAction(db.commandWAL, owner != nil, want, selected, fallback, rootsEqual)
		if alreadyConverged {
			db.durablePublishMu.Unlock()
			db.writeMu.RUnlock()
			return nil
		}
		if shouldRetry && attempt+1 < maxAttempts {
			db.durablePublishMu.Unlock()
			db.writeMu.RUnlock()
			continue
		}
		db.durablePublishMu.Unlock()
		db.writeMu.RUnlock()
		return fmt.Errorf("%w: selected_lsn=%d fallback_lsn=%d want_lsn=%d selected_roots=%d/%d fallback_roots=%d/%d", errDurableRootFallbackDidNotConverge, selected.AppliedCommandLSN, fallback.AppliedCommandLSN, want, selected.UserRootPageID, selected.SystemRootPageID, fallback.UserRootPageID, fallback.SystemRootPageID)
	}
	return errDurableRootFallbackDidNotConverge
}

// refreshDurableRootSlotsForDeletedOuterLeafFiles converges durable meta slots
// whose on-disk dependency closures still conservatively pin raw or packed outer-leaf
// segments that LeafGenerationGC has already proved unreachable from both live
// and recoverable roots (State == deleted). Each refresh is a same-root,
// same-LSN metadata publication using an exact dependency scan so both durable
// slots drop those dead leaf identity pins safely on disk before GC unlinks
// the files. When allowConvergeFallback is false, refresh only proceeds when
// both durable root slots are already converged onto the current visible root
// so ordinary GC never overwrites a distinct older fallback slot.
func (db *DB) refreshDurableRootSlotsForDeletedOuterLeafFiles(owner *transactionowner.Owner) (bool, error) {
	return db.refreshDurableRootSlotsForDeletedOuterLeafFilesWithMode(owner, true)
}

func (db *DB) refreshDurableRootSlotsForDeletedOuterLeafFilesWithMode(owner *transactionowner.Owner, allowConvergeFallback bool) (bool, error) {
	if db == nil || db.readOnly || !db.indexOuterLeavesInValueLog {
		return false, nil
	}
	if db.nativeSemanticActive.Load() && owner != db.privateCOWOwner {
		return false, nil
	}
	var unlockCommandWALPublish func()
	if db.commandWAL && owner == nil {
		unlockCommandWALPublish = db.lockCommandWALRawPublishWithTeardown()
	} else {
		db.teardownMu.RLock()
		unlockCommandWALPublish = db.teardownMu.RUnlock
	}
	defer unlockCommandWALPublish()

	refreshedAny := false
	for pass := 0; pass < 2; pass++ {
		db.writeMu.RLock()
		db.waitForVacuumCutoverReadLocked()
		db.mu.RLock()
		runtime := db.rootPublication
		visible := db.state.Load()
		manifest := db.leafGenerationManifest
		db.mu.RUnlock()
		if visible == nil {
			db.writeMu.RUnlock()
			return refreshedAny, ErrClosed
		}
		if manifest == nil {
			db.writeMu.RUnlock()
			return refreshedAny, nil
		}
		activeFileRefs := leafGenerationActiveFileRefCounts(manifest)
		deletedRaw := make(map[uint32]struct{})
		for _, gen := range manifest.Generations {
			if gen.State != leafGenerationStateDeleted {
				continue
			}
			for _, rawFileID := range gen.FileIDs {
				if rawFileID == 0 || activeFileRefs[rawFileID] > 0 {
					continue
				}
				deletedRaw[rawFileID] = struct{}{}
			}
		}
		if len(deletedRaw) == 0 {
			db.writeMu.RUnlock()
			return refreshedAny, nil
		}
		if runtime != nil && runtime.coordinator != nil {
			if err := runtime.coordinator.WaitThrough(context.Background(), visible.CommitSeq); err != nil {
				db.writeMu.RUnlock()
				return refreshedAny, publicRootPublicationErrorV1(err)
			}
		}

		needsRefresh := false
		checkSet := func(resources *rootpublication.StableResourceSet) {
			if needsRefresh || resources == nil {
				return
			}
			kinds := [...]rootpublication.ResourceKind{rootpublication.ResourceOuterLeafLog, rootpublication.ResourceOuterLeafPack}
			_ = resources.WalkPhysicalResourceIdentities(kinds[:], func(_ rootpublication.ResourceKind, generation uint64, _ rootpublication.StableIdentity, _ [32]byte) error {
				if generation == 0 || generation > uint64(^uint32(0)) {
					return nil
				}
				if rawFileID, ok := rawLeafGenerationFileID(uint32(generation)); ok {
					if _, deleted := deletedRaw[rawFileID]; deleted {
						needsRefresh = true
					}
				}
				return nil
			})
		}
		db.durablePublishMu.Lock()
		canRefreshSlots := allowConvergeFallback
		if !canRefreshSlots {
			canRefreshSlots = db.durableRootSlotsConvergedLocked(visible.CommitSeq, visible.AppliedCommandLSN)
		}
		if canRefreshSlots {
			checkSet(db.durableRoot.slotResources[0])
			checkSet(db.durableRoot.slotResources[1])
		}
		db.durablePublishMu.Unlock()
		if canRefreshSlots && !needsRefresh && runtime != nil {
			runtime.mu.Lock()
			if runtime.poison == nil {
				checkSet(runtime.visibleResources)
			}
			runtime.mu.Unlock()
		}
		appliedLSN := visible.AppliedCommandLSN
		db.writeMu.RUnlock()
		if !needsRefresh {
			return refreshedAny, nil
		}

		if err := db.publishCurrentCommandWALRootsExactTeardownPinned(appliedLSN, nil, true, owner, !allowConvergeFallback); err != nil {
			if errors.Is(err, errDurableRootSlotsNotConverged) {
				return refreshedAny, nil
			}
			return refreshedAny, err
		}
		refreshedAny = true

		// Wait for the refreshed root to complete durable activation so the
		// superseded slot's StableResourceSet (and its identity pins) are
		// released before checking the remaining slot or returning to GC.
		db.writeMu.RLock()
		db.waitForVacuumCutoverReadLocked()
		db.mu.RLock()
		runtime = db.rootPublication
		after := db.state.Load()
		db.mu.RUnlock()
		if after != nil && runtime != nil && runtime.coordinator != nil {
			if err := runtime.coordinator.WaitThrough(context.Background(), after.CommitSeq); err != nil {
				db.writeMu.RUnlock()
				return refreshedAny, publicRootPublicationErrorV1(err)
			}
		}
		db.writeMu.RUnlock()
	}
	return refreshedAny, nil
}

func validateCommandWALPublishLocked(current page.MetaPageBody, newRootID uint64, sysRootID uint64, opts finalizeCommitOptions) error {
	if !opts.commandWALPublish {
		return nil
	}
	rootsChanged := newRootID != current.UserRootPageID || sysRootID != current.SystemRootPageID
	if rootsChanged && opts.appliedCommandLSN == current.AppliedCommandLSN {
		return ErrCommandWALSplitPublish
	}
	return validateContiguousAppliedCommandLSN(current.AppliedCommandLSN, opts.appliedCommandLSN, opts.appliedRanges)
}

// validateContiguousAppliedCommandLSN verifies that covered spans advance the
// applied LSN without gaps. It never mutates the caller-owned covered slice.
func validateContiguousAppliedCommandLSN(current, next uint64, covered []CommandWALLSNRange) error {
	if next < current {
		return fmt.Errorf("%w: current=%d next=%d", ErrCommandWALAppliedLSNRegression, current, next)
	}
	if next == current {
		if len(covered) != 0 {
			return fmt.Errorf("%w: no-op publish with stale coverage ranges", ErrCommandWALAppliedLSNNonContig)
		}
		return nil
	}
	if current == ^uint64(0) {
		return fmt.Errorf("%w: current lsn exhausted", ErrCommandWALAppliedLSNNonContig)
	}
	if len(covered) == 0 {
		return fmt.Errorf("%w: missing coverage for [%d,%d]", ErrCommandWALAppliedLSNNonContig, current+1, next)
	}
	ranges := covered
	sorted := true
	for i := 1; i < len(ranges); i++ {
		prev, cur := ranges[i-1], ranges[i]
		if prev.First > cur.First || (prev.First == cur.First && prev.Last > cur.Last) {
			sorted = false
			break
		}
	}
	if !sorted {
		ranges = append([]CommandWALLSNRange(nil), covered...)
		sort.Slice(ranges, func(i, j int) bool {
			if ranges[i].First != ranges[j].First {
				return ranges[i].First < ranges[j].First
			}
			return ranges[i].Last < ranges[j].Last
		})
	}
	cursor := current + 1
	for _, r := range ranges {
		if r.First == 0 || r.Last < r.First {
			return fmt.Errorf("%w: invalid coverage range [%d,%d]", ErrCommandWALAppliedLSNNonContig, r.First, r.Last)
		}
		if r.Last < cursor {
			continue
		}
		if r.First > cursor {
			return fmt.Errorf("%w: gap before %d", ErrCommandWALAppliedLSNNonContig, cursor)
		}
		if r.Last >= next {
			return nil
		}
		if r.Last == ^uint64(0) {
			return fmt.Errorf("%w: lsn range exhausted", ErrCommandWALAppliedLSNNonContig)
		}
		nextCursor := r.Last + 1
		if nextCursor <= r.Last {
			return fmt.Errorf("%w: lsn range exhausted", ErrCommandWALAppliedLSNNonContig)
		}
		cursor = nextCursor
	}
	return fmt.Errorf("%w: gap before %d", ErrCommandWALAppliedLSNNonContig, cursor)
}

type commandWALSegmentCleanupDecision struct {
	Path               string
	Size               int64 // Physical file footprint, including initialized reserve.
	LogicalSize        int64 // Command-stream debt charged to commandWALClosedBytes.
	ScannedBytes       int64
	Frames             uint64
	MinLSN             uint64
	MaxLSN             uint64
	Active             bool
	Covered            bool
	Removed            bool
	namespaceMutated   bool
	journalNameRemoved bool
	deletionSynced     bool
	Pinned             bool
	Error              string
	identity           rootpublication.StableIdentity
	file               *os.File
	lane               int
	seq                uint64
	generationKnown    bool
}

type commandWALSegmentScanResult struct {
	maxLSN       uint64
	minLSN       uint64
	scannedBytes int64
	frames       uint64
	typed        bool
	terminalTail bool
	emptyFixed   bool // Positive whole-container validation, never inferred from EOF/LSN.
}

type commandWALSegmentScanOptions struct {
	seenLSNs          *commandWALSeenLSNSet
	seenLSNAppliedLSN uint64
	seenLSNMax        uint64
	maxWorkers        int
	cipher            *crypto.FrameCipher
	laneID            uint32
	segmentID         uint32
}

func requireNoUnappliedCommandWALFrames(dir string, appliedLSN uint64, maxSegmentBytes int64, fc *crypto.FrameCipher) error {
	segments, err := listWALSegments(dir)
	if err != nil {
		return err
	}
	activeByLane := commandWALActiveSeqByLane(segments)
	var seenLSNs commandWALSeenLSNSet
	for _, seg := range segments {
		if seg.valueLog || seg.size == 0 {
			continue
		}
		if !isCommandWALLaneSegment(seg) {
			continue
		}
		scan, err := scanCommandWALSegmentWithOptions(seg.path, maxSegmentBytes, seg.seq == activeByLane[seg.lane], commandWALSegmentScanOptions{
			seenLSNs:          &seenLSNs,
			seenLSNAppliedLSN: appliedLSN,
			cipher:            fc,
		})
		if err != nil {
			return err
		}
		if scan.typed && scan.maxLSN > appliedLSN {
			return fmt.Errorf("%w: command WAL segment %s max LSN %d exceeds applied LSN %d", ErrRecoveryRequired, filepath.Base(seg.path), scan.maxLSN, appliedLSN)
		}
	}
	return nil
}

func commandWALActiveSeqByLane(segments []logSegment) map[int]uint64 {
	activeByLane := make(map[int]uint64)
	for _, seg := range segments {
		if seg.valueLog {
			continue
		}
		if !isCommandWALLaneSegment(seg) {
			continue
		}
		if seg.seq > activeByLane[seg.lane] {
			activeByLane[seg.lane] = seg.seq
		}
	}
	return activeByLane
}

func isCommandWALLaneSegment(seg logSegment) bool {
	return commitlog.IsCommandSegmentName(filepath.Base(seg.path))
}

func commandWALSegmentMaxLSN(path string, maxSegmentBytes int64, allowTerminalTail bool) (maxLSN uint64, typed bool, err error) {
	scan, err := scanCommandWALSegment(path, maxSegmentBytes, allowTerminalTail)
	return scan.maxLSN, scan.typed, err
}

func scanCommandWALSegment(path string, maxSegmentBytes int64, allowTerminalTail bool) (commandWALSegmentScanResult, error) {
	return scanCommandWALSegmentWithOptions(path, maxSegmentBytes, allowTerminalTail, commandWALSegmentScanOptions{})
}

func scanCommandWALSegmentWithSeen(path string, maxSegmentBytes int64, allowTerminalTail bool, seenLSNs *commandWALSeenLSNSet, appliedLSN uint64) (commandWALSegmentScanResult, error) {
	return scanCommandWALSegmentWithOptions(path, maxSegmentBytes, allowTerminalTail, commandWALSegmentScanOptions{seenLSNs: seenLSNs, seenLSNAppliedLSN: appliedLSN})
}

func scanCommandWALSegmentWithOptions(path string, maxSegmentBytes int64, allowTerminalTail bool, opts commandWALSegmentScanOptions) (commandWALSegmentScanResult, error) {
	// PR2 has no durable per-segment max-LSN catalog yet, so open/cleanup
	// paths derive classification by streaming the segment without retaining
	// payloads. TODO(command-wal): cache validated per-segment min/max LSN
	// summaries once the cleanup manifest/catalog is introduced so restart
	// does not rescan old covered typed bytes.
	readOpts := commitlog.Options{
		MaxSegmentSize: commitlog.EffectiveMaxFrameSize(maxSegmentBytes),
		Cipher:         opts.cipher,
	}
	if opts.cipher != nil {
		if lane, seq, isVLog, ok := parseLogSeq(filepath.Base(path)); ok && !isVLog {
			readOpts.LaneID = uint32(lane)
			readOpts.SegmentID = uint32(seq)
		}
	}
	r, err := commitlog.NewReaderWithOptions(path, readOpts)
	if err != nil {
		return commandWALSegmentScanResult{}, err
	}
	defer r.Close()
	return scanCommandWALSegmentReader(r, allowTerminalTail, opts)
}

func scanCommandWALSegmentFileWithOptions(file *os.File, maxSegmentBytes int64, allowTerminalTail bool, opts commandWALSegmentScanOptions) (commandWALSegmentScanResult, error) {
	readOpts := commitlog.Options{
		MaxSegmentSize: commitlog.EffectiveMaxFrameSize(maxSegmentBytes),
		Cipher:         opts.cipher,
		LaneID:         opts.laneID,
		SegmentID:      opts.segmentID,
	}
	if readOpts.Cipher != nil && readOpts.LaneID == 0 && readOpts.SegmentID == 0 && file != nil {
		if lane, seq, isVLog, ok := parseLogSeq(filepath.Base(file.Name())); ok && !isVLog {
			readOpts.LaneID = uint32(lane)
			readOpts.SegmentID = uint32(seq)
		}
	}
	r, err := commitlog.NewReaderFromFileWithOptions(file, readOpts)
	if err != nil {
		return commandWALSegmentScanResult{}, err
	}
	defer r.Close()
	return scanCommandWALSegmentReader(r, allowTerminalTail, opts)
}

func scanCommandWALSegmentReader(r *commitlog.Reader, allowTerminalTail bool, opts commandWALSegmentScanOptions) (commandWALSegmentScanResult, error) {
	var lastLSN uint64
	var runFirst, runLast uint64
	var localSeen commandWALSeenLSNSet
	targetSeen := opts.seenLSNs
	mergeLocalAtEnd := false
	if opts.seenLSNs != nil && opts.seenLSNs.len() > 0 {
		targetSeen = &localSeen
		mergeLocalAtEnd = true
	}
	scan := commandWALSegmentScanResult{emptyFixed: r.IsEmptyFixedContainer()}
	flushRun := func() error {
		if runFirst == 0 || targetSeen == nil {
			return nil
		}
		first, last := runFirst, runLast
		runFirst, runLast = 0, 0
		if _, ok := targetSeen.addRange(first, last); !ok {
			scan.typed = true
			return commitlog.ErrCommandWALDuplicateLSN
		}
		return nil
	}
	finishSeen := func() error {
		if err := flushRun(); err != nil {
			return err
		}
		if mergeLocalAtEnd && localSeen.len() > 0 {
			if _, ok := opts.seenLSNs.mergeFiltered(&localSeen, 0, 0); !ok {
				scan.typed = true
				return commitlog.ErrCommandWALDuplicateLSN
			}
		}
		return nil
	}
	workers := opts.maxWorkers
	if workers <= 0 {
		workers = min(runtime.GOMAXPROCS(0), 8)
	}
	err := r.ScanValidatedCommandFrameLSNs(workers, func(lsn uint64, scannedBytes int64) error {
		scan.scannedBytes = scannedBytes
		if lastLSN != 0 && lsn <= lastLSN {
			scan.typed = true
			return commitlog.ErrCommandWALDuplicateLSN
		}
		if targetSeen != nil &&
			(opts.seenLSNAppliedLSN == 0 || lsn > opts.seenLSNAppliedLSN) &&
			(opts.seenLSNMax == 0 || lsn <= opts.seenLSNMax) {
			if runFirst == 0 {
				runFirst, runLast = lsn, lsn
			} else if runLast < math.MaxUint64 && lsn == runLast+1 {
				runLast = lsn
			} else {
				if dupErr := flushRun(); dupErr != nil {
					return dupErr
				}
				runFirst, runLast = lsn, lsn
			}
		}
		lastLSN = lsn
		scan.typed = true
		scan.frames++
		if scan.minLSN == 0 || lsn < scan.minLSN {
			scan.minLSN = lsn
		}
		if lsn > scan.maxLSN {
			scan.maxLSN = lsn
		}
		return nil
	})
	if err != nil {
		if errors.Is(err, io.EOF) {
			if dupErr := finishSeen(); dupErr != nil {
				return scan, dupErr
			}
			return scan, nil
		}
		var partial *commitlog.CommandWALIncompleteFrame
		if errors.As(err, &partial) && partial.Envelope.DurabilityClass == commitlog.CommandDurabilityDurable {
			return scan, fmt.Errorf("%w: incomplete durable command frame lsn=%d", commitlog.ErrCorrupt, partial.Envelope.LSN)
		}
		if errors.Is(err, commitlog.ErrCommandWALTerminalTail) {
			scan.terminalTail = true
			if allowTerminalTail {
				if dupErr := finishSeen(); dupErr != nil {
					return scan, dupErr
				}
				return scan, nil
			}
			return scan, err
		}
		if errors.Is(err, commitlog.ErrCommandWALLegacyPayload) && !scan.typed {
			return commandWALSegmentScanResult{}, nil
		}
		return scan, err
	}
	if dupErr := finishSeen(); dupErr != nil {
		return scan, dupErr
	}
	return scan, nil
}

func filterCommandWALSegmentsForLegacyReplay(segments []logSegment, appliedLSN uint64, maxSegmentBytes int64) ([]logSegment, error) {
	return filterCommandWALSegmentsForLegacyReplayWithCipher(segments, appliedLSN, maxSegmentBytes, nil)
}

func filterCommandWALSegmentsForLegacyReplayWithCipher(segments []logSegment, appliedLSN uint64, maxSegmentBytes int64, fc *crypto.FrameCipher) ([]logSegment, error) {
	var filtered []logSegment
	skipped := false
	activeByLane := commandWALActiveSeqByLane(segments)
	var seenLSNs commandWALSeenLSNSet
	for i, seg := range segments {
		if seg.valueLog || seg.size == 0 {
			if skipped {
				filtered = append(filtered, seg)
			}
			continue
		}
		if !isCommandWALLaneSegment(seg) {
			if skipped {
				filtered = append(filtered, seg)
			}
			continue
		}
		active := seg.seq == activeByLane[seg.lane]
		scan, err := scanCommandWALSegmentWithOptions(seg.path, maxSegmentBytes, active, commandWALSegmentScanOptions{
			seenLSNs:          &seenLSNs,
			seenLSNAppliedLSN: appliedLSN,
			cipher:            fc,
		})
		if err != nil {
			return nil, err
		}
		if !scan.typed {
			if skipped {
				filtered = append(filtered, seg)
			}
			continue
		}
		// Covered typed segments are skipped by the maxLSN check below. This
		// branch is only the crossing case where part of the segment is already
		// published and part would still need command replay. With appliedLSN=0
		// no command frame can be partly covered, so the first typed frame falls
		// through to the fully-unapplied branch below.
		if scan.maxLSN > appliedLSN && scan.minLSN <= appliedLSN {
			return nil, fmt.Errorf("%w: command WAL segment %s partially applied range [%d,%d] over applied LSN %d", ErrRecoveryRequired, filepath.Base(seg.path), scan.minLSN, scan.maxLSN, appliedLSN)
		}
		if scan.maxLSN <= appliedLSN {
			if !skipped {
				filtered = make([]logSegment, 0, len(segments)-1)
				filtered = append(filtered, segments[:i]...)
			}
			skipped = true
			continue
		}
		// scan.typed && scan.maxLSN > appliedLSN: the entire segment is
		// unapplied (partial-application and covered cases handled above).
		return nil, fmt.Errorf("%w: command WAL frame LSN %d exceeds applied LSN %d", ErrRecoveryRequired, scan.maxLSN, appliedLSN)
	}
	if !skipped {
		return segments, nil
	}
	return filtered, nil
}

func scanCommandWALSegmentsCoveredByAppliedLSN(dir string, appliedLSN uint64, maxSegmentBytes int64) ([]commandWALSegmentCleanupDecision, error) {
	return scanCommandWALSegmentsForCleanupProof(dir, appliedLSN, appliedLSN, maxSegmentBytes)
}

func scanCommandWALSegmentsForCleanupProof(dir string, cleanupThrough uint64, durableWALLSN uint64, maxSegmentBytes int64) ([]commandWALSegmentCleanupDecision, error) {
	if durableWALLSN < cleanupThrough {
		return nil, validateCommandWALCleanupReplayLineage(nil, cleanupThrough, durableWALLSN)
	}
	scan := newCommandWALCleanupScan(cleanupThrough, durableWALLSN, maxSegmentBytes, nil, nil)
	return scan.finish(scan.scanLockedDirectory(dir))
}

type commandWALCleanupScan struct {
	capturedJournal     *commitlog.CommandJournalCleanupSnapshot
	options             commandWALSegmentScanOptions
	maxSegmentBytes     int64
	cipher              *crypto.FrameCipher
	beforeSegment       func(string)
	lookupSealedSummary func(lane int, seq uint64, identity rootpublication.StableIdentity, fileSize int64) (commitlog.SealedCommandWALSegmentSummary, bool)
	cachedSummaryHits   uint64
	decisions           []commandWALSegmentCleanupDecision
	lineageErr          error
	hardErr             error
	closedStreamBuffer  *commitlog.CleanupReadBuffer
}

func newCommandWALCleanupScan(cleanupThrough, durableWALLSN uint64, maxSegmentBytes int64, beforeSegment func(string), captured *commitlog.CommandJournalCleanupSnapshot) *commandWALCleanupScan {
	return &commandWALCleanupScan{
		capturedJournal: captured,
		options: commandWALSegmentScanOptions{
			seenLSNs: new(commandWALSeenLSNSet), seenLSNAppliedLSN: cleanupThrough, seenLSNMax: durableWALLSN,
		},
		maxSegmentBytes: maxSegmentBytes,
		beforeSegment:   beforeSegment,
	}
}

func (s *commandWALCleanupScan) scanLockedDirectory(dir string) error {
	segments, err := listSegments(resolveStorageLayout(dir).walDir, true)
	if err != nil {
		return err
	}
	activeByLane := commandWALActiveSeqByLane(segments)
	cmdSegments := make([]logSegment, 0, len(segments))
	for _, seg := range segments {
		if !seg.valueLog && isCommandWALLaneSegment(seg) {
			cmdSegments = append(cmdSegments, seg)
		}
	}
	s.decisions = make([]commandWALSegmentCleanupDecision, 0, len(cmdSegments))
	workers := runtime.GOMAXPROCS(0)
	if s.beforeSegment != nil || len(cmdSegments) < 2 || workers <= 1 {
		for _, seg := range cmdSegments {
			if err := s.scanSegment(seg, seg.seq == activeByLane[seg.lane], nil); err != nil {
				s.hardErr = errors.Join(s.hardErr, err)
			}
		}
		return nil
	}
	if workers > len(cmdSegments) {
		workers = len(cmdSegments)
	}
	type segResult struct {
		decision          commandWALSegmentCleanupDecision
		hasDecision       bool
		cachedSummaryHits uint64
		hardErr           error
		lineageErr        error
		seenLSNs          *commandWALSeenLSNSet
	}
	results := make([]segResult, len(cmdSegments))
	var wg sync.WaitGroup
	var nextIdx atomic.Int64
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var workerBuf *commitlog.CleanupReadBuffer
			if s.closedStreamBuffer != nil {
				workerBuf = new(commitlog.CleanupReadBuffer)
			}
			for {
				idx := int(nextIdx.Add(1) - 1)
				if idx >= len(cmdSegments) {
					return
				}
				seg := cmdSegments[idx]
				active := seg.seq == activeByLane[seg.lane]
				local := commandWALCleanupScan{
					maxSegmentBytes:     s.maxSegmentBytes,
					options:             s.options,
					capturedJournal:     s.capturedJournal,
					closedStreamBuffer:  workerBuf,
					cipher:              s.cipher,
					lookupSealedSummary: s.lookupSealedSummary,
				}
				if s.options.seenLSNs != nil {
					local.options.seenLSNs = new(commandWALSeenLSNSet)
				}
				if err := local.scanSegment(seg, active, nil); err != nil {
					local.hardErr = errors.Join(local.hardErr, err)
				}
				res := segResult{
					cachedSummaryHits: local.cachedSummaryHits,
					hardErr:           local.hardErr,
					lineageErr:        local.lineageErr,
					seenLSNs:          local.options.seenLSNs,
				}
				if len(local.decisions) == 1 {
					res.decision = local.decisions[0]
					res.hasDecision = true
				}
				results[idx] = res
			}
		}()
	}
	wg.Wait()
	for i := range results {
		res := &results[i]
		if res.hasDecision {
			s.decisions = append(s.decisions, res.decision)
		}
		s.cachedSummaryHits += res.cachedSummaryHits
		if res.hardErr != nil {
			s.hardErr = errors.Join(s.hardErr, res.hardErr)
		}
		if res.lineageErr != nil {
			s.lineageErr = errors.Join(s.lineageErr, res.lineageErr)
		}
		if s.options.seenLSNs != nil && res.seenLSNs.len() > 0 {
			if dupLSN, ok := s.options.seenLSNs.mergeFiltered(res.seenLSNs, 0, 0); !ok {
				s.lineageErr = errors.Join(s.lineageErr, fmt.Errorf("scan command WAL segment %s: %w: lsn %d", filepath.Base(cmdSegments[i].path), commitlog.ErrCommandWALDuplicateLSN, dupLSN))
			}
		}
	}
	return nil
}

// scanSegment returns only the descriptor acquisition error. Validation and
// close failures are recorded on the scan independently.
func (s *commandWALCleanupScan) scanSegment(seg logSegment, active bool, expected *rootpublication.StableIdentity) error {
	file, err := os.Open(seg.path)
	if err != nil {
		return fmt.Errorf("open command WAL segment %s: %w", filepath.Base(seg.path), err)
	}
	if !s.scanFile(seg, file, active, expected) {
		s.hardErr = errors.Join(s.hardErr, file.Close())
	}
	return nil
}

// scanFile scans this exact descriptor and reports whether it has transferred
// the handle into a deletion decision. The caller owns all other handles.
func (s *commandWALCleanupScan) scanFile(seg logSegment, file *os.File, active bool, expected *rootpublication.StableIdentity) bool {
	if s.beforeSegment != nil {
		s.beforeSegment(seg.path)
	}
	identity, identityErr := rootpublication.StableIdentityFromFile(file)
	info, statErr := file.Stat()
	if err := errors.Join(identityErr, statErr); err != nil {
		s.hardErr = errors.Join(s.hardErr, fmt.Errorf("identify command WAL segment %s: %w", filepath.Base(seg.path), err))
		return false
	}
	if expected != nil && !rootpublication.SamePhysicalIdentity(identity, *expected) {
		s.hardErr = errors.Join(s.hardErr, fmt.Errorf("%w: active command WAL segment identity changed: %s", ErrRecoveryRequired, filepath.Base(seg.path)))
		return false
	}
	if !active && s.lookupSealedSummary != nil && s.cipher == nil && s.beforeSegment == nil {
		if summary, ok := s.lookupSealedSummary(seg.lane, seg.seq, identity, info.Size()); ok &&
			summary.ContiguousLSNs && (summary.Fixed || summary.ModTime.IsZero() || info.ModTime().Equal(summary.ModTime)) {
			return s.applyCachedSummary(seg, file, info, identity, summary)
		}
	}
	readBuffer := s.closedStreamBuffer
	if active {
		readBuffer = nil
	}
	r, err := readBuffer.Open(file, commitlog.Options{
		MaxSegmentSize: commitlog.EffectiveMaxFrameSize(s.maxSegmentBytes),
		Cipher:         s.cipher,
		LaneID:         uint32(seg.lane),
		SegmentID:      uint32(seg.seq),
	})
	if err != nil {
		s.hardErr = errors.Join(s.hardErr, fmt.Errorf("open reader for command WAL segment %s: %w", filepath.Base(seg.path), err))
		return false
	}
	defer r.Close()
	logicalSize, fixed := r.FixedLogicalSize()
	if !fixed {
		logicalSize = info.Size()
	}
	scan, err := scanCommandWALSegmentReader(r, active, s.options)
	decision := commandWALSegmentCleanupDecision{
		Path: seg.path, Size: info.Size(), LogicalSize: logicalSize,
		ScannedBytes: scan.scannedBytes, Frames: scan.frames, MinLSN: scan.minLSN, MaxLSN: scan.maxLSN,
		Active: active, identity: identity, lane: seg.lane, seq: seg.seq, generationKnown: true,
	}
	if err != nil {
		decision.Error = err.Error()
		s.decisions = append(s.decisions, decision)
		wrapped := fmt.Errorf("scan command WAL segment %s: %w", filepath.Base(seg.path), err)
		if errors.Is(err, commitlog.ErrCommandWALDuplicateLSN) {
			s.lineageErr = errors.Join(s.lineageErr, wrapped)
		} else {
			s.hardErr = errors.Join(s.hardErr, wrapped)
		}
		return false
	}
	// Only positive whole-container validation can admit an empty fixed
	// segment. Empty streams and legacy/unrecognized files stay retained.
	if !scan.typed && !scan.emptyFixed {
		return false
	}
	decision.Covered = scan.maxLSN <= s.options.seenLSNAppliedLSN
	if decision.Covered && !decision.Active {
		// A rotation since proof capture can leave a sealed, covered file in
		// the protected suffix. Validate it as sealed, then release its reader.
		if s.capturedJournal != nil && decision.protectedByCapture(s.capturedJournal) {
			decision.Active = true
		} else {
			decision.file = file
		}
	}
	s.decisions = append(s.decisions, decision)
	return decision.file != nil
}

func (s *commandWALCleanupScan) applyCachedSummary(
	seg logSegment,
	file *os.File,
	info os.FileInfo,
	identity rootpublication.StableIdentity,
	summary commitlog.SealedCommandWALSegmentSummary,
) bool {
	s.cachedSummaryHits++
	if s.options.seenLSNs != nil && summary.Frames > 0 && summary.MinLSN > 0 && summary.MaxLSN >= summary.MinLSN {
		first := summary.MinLSN
		last := summary.MaxLSN
		if s.options.seenLSNAppliedLSN != 0 && first <= s.options.seenLSNAppliedLSN {
			first = s.options.seenLSNAppliedLSN + 1
		}
		if s.options.seenLSNMax != 0 && last > s.options.seenLSNMax {
			last = s.options.seenLSNMax
		}
		if first <= last {
			if _, ok := s.options.seenLSNs.addRange(first, last); !ok {
				s.lineageErr = errors.Join(s.lineageErr, fmt.Errorf("scan command WAL segment %s: %w", filepath.Base(seg.path), commitlog.ErrCommandWALDuplicateLSN))
			}
		}
	}
	if !summary.Typed && !summary.EmptyFixed {
		return false
	}
	decision := commandWALSegmentCleanupDecision{
		Path: seg.path, Size: info.Size(), LogicalSize: summary.LogicalSize,
		ScannedBytes: 0, Frames: summary.Frames, MinLSN: summary.MinLSN, MaxLSN: summary.MaxLSN,
		Active: false, identity: identity, lane: seg.lane, seq: seg.seq, generationKnown: true,
	}
	decision.Covered = summary.MaxLSN <= s.options.seenLSNAppliedLSN
	if decision.Covered {
		if s.capturedJournal != nil && decision.protectedByCapture(s.capturedJournal) {
			decision.Active = true
		} else {
			decision.file = file
		}
	}
	s.decisions = append(s.decisions, decision)
	return decision.file != nil
}

func (s *commandWALCleanupScan) finish(err error) ([]commandWALSegmentCleanupDecision, error) {
	if err == nil {
		s.lineageErr = errors.Join(s.lineageErr, validateCommandWALCleanupReplayLineage(s.options.seenLSNs, s.options.seenLSNAppliedLSN, s.options.seenLSNMax))
	}
	if err == nil && s.hardErr == nil && s.lineageErr == nil {
		return s.decisions, nil
	}
	s.hardErr = errors.Join(s.hardErr, closeCommandWALCleanupDecisions(s.decisions))
	hardErr := commandWALCleanupWithHardError(err, s.hardErr)
	if hardErr == nil {
		return s.decisions, errors.Join(errDurableWALCleanupProofUnavailable, s.lineageErr)
	}
	// A missing or duplicate frame is an unavailable proof, but must
	// never hide an unrelated I/O, namespace, or corruption error.
	return s.decisions, errors.Join(hardErr, s.lineageErr)
}

// validateCommandWALCleanupReplayLineage proves that every LSN which the
// oldest recoverable root may need is still present exactly once. Frames at
// or below cleanupThrough are already represented by every durable root and
// may legitimately be sparse after earlier multi-lane cleanup batches.
func validateCommandWALCleanupReplayLineage(seenLSNs *commandWALSeenLSNSet, cleanupThrough uint64, durableWALLSN uint64) error {
	if durableWALLSN < cleanupThrough {
		return fmt.Errorf("%w: durable WAL LSN %d is behind cleanup frontier %d", ErrCommandWALAppliedLSNNonContig, durableWALLSN, cleanupThrough)
	}
	if durableWALLSN == cleanupThrough {
		return nil
	}
	want := durableWALLSN - cleanupThrough
	have := seenLSNs.len()
	if have != want {
		return fmt.Errorf("%w: retained replay range [%d,%d] has %d complete frames, want %d", ErrCommandWALAppliedLSNNonContig, cleanupThrough+1, durableWALLSN, have, want)
	}
	return nil
}

func removeCoveredCommandWALSegments(decisions []commandWALSegmentCleanupDecision) ([]commandWALSegmentCleanupDecision, error) {
	return removeCoveredCommandWALSegmentsWithRegistry(decisions, nil)
}

func removeCoveredCommandWALSegmentsWithRegistry(decisions []commandWALSegmentCleanupDecision, registry *rootpublication.IdentityPinRegistry) ([]commandWALSegmentCleanupDecision, error) {
	if registry == nil {
		return removeCoveredCommandWALSegmentsWithRegistries(decisions, nil)
	}
	return removeCoveredCommandWALSegmentsWithRegistries(decisions, []*rootpublication.IdentityPinRegistry{registry})
}

func removeCoveredCommandWALSegmentsWithRegistries(decisions []commandWALSegmentCleanupDecision, registries []*rootpublication.IdentityPinRegistry) (_ []commandWALSegmentCleanupDecision, retErr error) {
	return removeCoveredCommandWALSegmentsWithRegistriesAndPreSync(decisions, registries, nil, nil)
}

func removeCoveredCommandWALSegmentsWithRegistriesAndPreSync(decisions []commandWALSegmentCleanupDecision, registries []*rootpublication.IdentityPinRegistry, flushPriorDeletionDebt func() error, syncBarrierDir func(string) error) (_ []commandWALSegmentCleanupDecision, retErr error) {
	defer func() {
		if closeErr := closeCommandWALCleanupDecisions(decisions); closeErr != nil {
			retErr = errors.Join(retErr, closeErr)
		}
	}()
	type cleanupLease struct {
		decision int
		leases   []*rootpublication.IdentityDeleteLease
	}
	leases := make([]cleanupLease, 0, len(decisions))
	abortEntry := func(entry cleanupLease) {
		for _, l := range entry.leases {
			if l != nil {
				l.Abort()
			}
		}
	}
	abortLeases := func() {
		for i := range leases {
			abortEntry(leases[i])
		}
	}
	for i := range decisions {
		decision := &decisions[i]
		if !decision.Covered || decision.Active {
			continue
		}
		current, err := os.Open(decision.Path)
		if err != nil {
			decision.Error = err.Error()
			abortLeases()
			return decisions, errors.Join(ErrRecoveryRequired, fmt.Errorf("reopen command WAL cleanup target %s: %w", filepath.Base(decision.Path), err))
		}
		currentIdentity, identityErr := rootpublication.StableIdentityFromFile(current)
		closeErr := current.Close()
		if identityErr != nil {
			decision.Error = identityErr.Error()
			abortLeases()
			return decisions, identityErr
		}
		if closeErr != nil {
			decision.Error = closeErr.Error()
			abortLeases()
			return decisions, closeErr
		}
		if decision.file == nil || !rootpublication.SamePhysicalIdentity(decision.identity, currentIdentity) {
			err := errors.Join(ErrRecoveryRequired, fmt.Errorf("command WAL cleanup target identity changed: %s", filepath.Base(decision.Path)))
			decision.Error = err.Error()
			abortLeases()
			return decisions, err
		}
		var entryLeases []*rootpublication.IdentityDeleteLease
		for _, registry := range registries {
			if registry == nil {
				continue
			}
			lease, err := registry.BeginDeleteAt(decision.identity, filepath.Clean(decision.Path))
			if err != nil {
				for _, acquired := range entryLeases {
					acquired.Abort()
				}
				decision.Pinned = errors.Is(err, rootpublication.ErrResourcePinned)
				decision.Error = err.Error()
				abortLeases()
				return decisions, err
			}
			entryLeases = append(entryLeases, lease)
		}
		leases = append(leases, cleanupLease{decision: i, leases: entryLeases})
	}
	// The scan handles keep the discovered physical objects alive while every
	// deletion lease is acquired. Close those handles before the final pathname
	// revalidation and unlink: Windows forbids removing an otherwise-closed WAL
	// segment while our own scan handle remains open. Closing the handle here is
	// safe because the next loop reopens the pathname and compares its physical
	// identity immediately before each namespace mutation.
	for _, entry := range leases {
		decision := &decisions[entry.decision]
		file := decision.file
		decision.file = nil
		if file == nil {
			err := errors.Join(ErrRecoveryRequired, fmt.Errorf("command WAL cleanup target lost scan handle: %s", filepath.Base(decision.Path)))
			decision.Error = err.Error()
			abortLeases()
			return decisions, err
		}
		if err := file.Close(); err != nil {
			decision.Error = err.Error()
			abortLeases()
			return decisions, err
		}
	}
	if len(leases) > 0 && flushPriorDeletionDebt != nil {
		// Flush any prior deletion-directory sync debt AFTER pin/handle
		// validation and BEFORE unlinking any segment (such as a lone
		// remaining recovery anchor on retry after a failed inter-wave sync).
		if err := flushPriorDeletionDebt(); err != nil {
			abortLeases()
			return decisions, err
		}
	}
	allowRecycle := !durabilitycut.Enabled() && commitlog.FixedWALCreationSupported() && isDefaultCommandWALSegmentRemoveFn()
	unlinkWave := func(wave []cleanupLease) error {
		if len(wave) == 0 {
			return nil
		}
		if len(wave) > 1 && !durabilitycut.Enabled() {
			type unlinkResult struct {
				err                error
				removed            bool
				deletionSynced     bool
				namespaceMutated   bool
				journalNameRemoved bool
				staged             *commitlog.RecycledFixedWALStage
			}
			results := make([]unlinkResult, len(wave))
			wCount := min(len(wave), 4)
			if allowRecycle {
				// Preflight reopened one pathname while holding all the scan
				// handles. Budget from that descriptor plus the handles just
				// closed. A recycle worker can hold the parent, the child and
				// a second child handle for exact-link validation at once.
				const recycleWorkerDescriptors = 3
				wCount = min(wCount, (len(leases)+1)/recycleWorkerDescriptors)
			}
			if wCount < 1 {
				wCount = 1
			}
			var nextIdx atomic.Int64
			var wg sync.WaitGroup
			wg.Add(wCount)
			for w := 0; w < wCount; w++ {
				go func() {
					defer wg.Done()
					for {
						leaseIndex := int(nextIdx.Add(1) - 1)
						if leaseIndex >= len(wave) {
							return
						}
						decision := &decisions[wave[leaseIndex].decision]
						current, openErr := os.Open(decision.Path)
						if openErr != nil {
							results[leaseIndex].err = errors.Join(ErrRecoveryRequired, fmt.Errorf("revalidate command WAL cleanup target %s: %w", filepath.Base(decision.Path), openErr))
							continue
						}
						currentIdentity, identityErr := rootpublication.StableIdentityFromFile(current)
						currentInfo, statErr := current.Stat()
						closeErr := current.Close()
						if identityErr != nil || closeErr != nil || !rootpublication.SamePhysicalIdentity(decision.identity, currentIdentity) {
							revalidateErr := errors.Join(identityErr, closeErr)
							if revalidateErr == nil {
								revalidateErr = fmt.Errorf("command WAL cleanup target identity changed: %s", filepath.Base(decision.Path))
							}
							results[leaseIndex].err = errors.Join(ErrRecoveryRequired, revalidateErr)
							continue
						}
						if allowRecycle && statErr == nil && currentInfo.Mode().IsRegular() {
							staged, ok, stageErr := stageRecycledFixedWALSegmentFn(decision.Path, decision.identity, currentInfo.Size())
							if stageErr != nil {
								if errors.Is(stageErr, rootpublication.ErrResourceConflict) {
									results[leaseIndex].err = errors.Join(ErrRecoveryRequired, stageErr)
								} else {
									// Non-conflict error from StageRecycledFixedWALSegment occurs after
									// RenameStableChildFile succeeded and SyncStableNamespace failed.
									results[leaseIndex].namespaceMutated = true
									results[leaseIndex].journalNameRemoved = true
									results[leaseIndex].err = errors.Join(ErrRecoveryRequired, stageErr)
								}
								continue
							}
							if ok {
								results[leaseIndex].staged = staged
								results[leaseIndex].removed = true
								// StageRecycledFixedWALSegment syncs the parent
								// directory before returning success.
								results[leaseIndex].deletionSynced = true
								continue
							}
						}
						removeErr := removeCommandWALSegmentWithRetry(decision.Path)
						if removeErr != nil && !os.IsNotExist(removeErr) {
							results[leaseIndex].err = removeErr
							continue
						}
						results[leaseIndex].removed = true
					}
				}()
			}
			wg.Wait()
			var firstErr error
			var recoveryErr error
			for leaseIndex := range wave {
				entry := &wave[leaseIndex]
				decision := &decisions[entry.decision]
				res := results[leaseIndex]
				if res.err != nil {
					res.staged.Discard()
					if res.namespaceMutated {
						decision.namespaceMutated = true
					}
					if res.journalNameRemoved {
						decision.journalNameRemoved = true
					}
					decision.Error = res.err.Error()
					abortEntry(*entry)
					entry.leases = nil
					if firstErr == nil {
						firstErr = res.err
					} else if recoveryErr == nil && !errors.Is(firstErr, ErrRecoveryRequired) && errors.Is(res.err, ErrRecoveryRequired) {
						recoveryErr = res.err
					}
					continue
				}
				for _, l := range entry.leases {
					if l != nil {
						l.CommitDeleted()
					}
				}
				entry.leases = nil
				if res.staged != nil {
					if canPublishRecycledCommandWALIdentity(registries, decision.identity) {
						res.staged.Publish()
					} else {
						res.staged.Discard()
					}
				}
				decision.Removed = res.removed
				if res.deletionSynced {
					decision.deletionSynced = true
				}
			}
			if recoveryErr != nil {
				firstErr = errors.Join(firstErr, recoveryErr)
			}
			return firstErr
		}
		for leaseIndex := range wave {
			entry := &wave[leaseIndex]
			decision := &decisions[entry.decision]
			if err := durabilitycut.EmitPath(durabilitycut.BeforeWALOrAssetUnlink, durabilitycut.ResourceCommandWAL, "", decision.Path); err != nil {
				decision.Error = err.Error()
				for i := leaseIndex; i < len(wave); i++ {
					abortEntry(wave[i])
					wave[i].leases = nil
				}
				return err
			}
			current, openErr := os.Open(decision.Path)
			if openErr != nil {
				decision.Error = openErr.Error()
				for i := leaseIndex; i < len(wave); i++ {
					abortEntry(wave[i])
					wave[i].leases = nil
				}
				return errors.Join(ErrRecoveryRequired, fmt.Errorf("revalidate command WAL cleanup target %s: %w", filepath.Base(decision.Path), openErr))
			}
			currentIdentity, identityErr := rootpublication.StableIdentityFromFile(current)
			currentInfo, statErr := current.Stat()
			closeErr := current.Close()
			if identityErr != nil || closeErr != nil || !rootpublication.SamePhysicalIdentity(decision.identity, currentIdentity) {
				revalidateErr := errors.Join(identityErr, closeErr)
				if revalidateErr == nil {
					revalidateErr = fmt.Errorf("command WAL cleanup target identity changed: %s", filepath.Base(decision.Path))
				}
				decision.Error = revalidateErr.Error()
				for i := leaseIndex; i < len(wave); i++ {
					abortEntry(wave[i])
					wave[i].leases = nil
				}
				return errors.Join(ErrRecoveryRequired, revalidateErr)
			}
			var staged *commitlog.RecycledFixedWALStage
			var removeErr error
			recycled := false
			if allowRecycle && statErr == nil && currentInfo.Mode().IsRegular() {
				var stageErr error
				staged, recycled, stageErr = stageRecycledFixedWALSegmentFn(decision.Path, decision.identity, currentInfo.Size())
				if stageErr != nil {
					if errors.Is(stageErr, rootpublication.ErrResourceConflict) {
						stageErr = errors.Join(ErrRecoveryRequired, stageErr)
					} else {
						// Non-conflict error from StageRecycledFixedWALSegment occurs after
						// RenameStableChildFile succeeded and SyncStableNamespace failed.
						decision.namespaceMutated = true
						decision.journalNameRemoved = true
						stageErr = errors.Join(ErrRecoveryRequired, stageErr)
					}
					decision.Error = stageErr.Error()
					for i := leaseIndex; i < len(wave); i++ {
						abortEntry(wave[i])
						wave[i].leases = nil
					}
					return stageErr
				}
			}
			if !recycled {
				removeErr = removeCommandWALSegmentWithRetry(decision.Path)
				if removeErr != nil && !os.IsNotExist(removeErr) {
					decision.Error = removeErr.Error()
					for i := leaseIndex; i < len(wave); i++ {
						abortEntry(wave[i])
						wave[i].leases = nil
					}
					return removeErr
				}
			}
			for _, l := range entry.leases {
				if l != nil {
					l.CommitDeleted()
				}
			}
			entry.leases = nil
			if staged != nil {
				if canPublishRecycledCommandWALIdentity(registries, decision.identity) {
					staged.Publish()
				} else {
					staged.Discard()
				}
			}
			after := durabilitycut.Event{
				Point:    durabilitycut.AfterWALOrAssetUnlink,
				Resource: durabilitycut.ResourceCommandWAL,
				Path:     decision.Path,
			}
			if removeErr == nil {
				after.Namespace = durabilitycut.NamespaceUnlink
				after.OldPath = decision.Path
			}
			// Preserve the completed namespace mutation in the returned decisions
			// even when the post-unlink observer reports a simulated crash cut.
			decision.Removed = true
			if recycled {
				// StageRecycledFixedWALSegment already synced the parent
				// directory before returning success.
				decision.deletionSynced = true
			}
			if err := durabilitycut.Emit(after); err != nil {
				decision.Error = err.Error()
				for i := leaseIndex + 1; i < len(wave); i++ {
					abortEntry(wave[i])
					wave[i].leases = nil
				}
				if removeErr == nil {
					return errors.Join(err, ErrRecoveryRequired)
				}
				return err
			}
		}
		return nil
	}

	// Partition per-lane removable segments so older covered segments are
	// unlinked and their WAL directory synced BEFORE removing the newest
	// frame-bearing covered segment (the synced same-lane recovery anchor) in
	// that lane. Empty fixed segments (Frames == 0) cannot serve as a recovery
	// anchor (recovery requires a decoded first frame) and stay in Wave 1 so a
	// trailing empty segment never shifts the real frame-bearing anchor ahead
	// of the directory-sync barrier.
	type laneSpan struct {
		maxFrameSeq   uint64
		maxFrameLease int
		hasAnchor     bool
		hasEarlier    bool
	}
	lanes := make(map[int]laneSpan)
	for idx, entry := range leases {
		d := &decisions[entry.decision]
		if !d.generationKnown || d.lane < 0 || d.Frames == 0 {
			continue
		}
		span, ok := lanes[d.lane]
		if !ok {
			lanes[d.lane] = laneSpan{maxFrameSeq: d.seq, maxFrameLease: idx, hasAnchor: true}
			continue
		}
		if d.seq > span.maxFrameSeq {
			span.maxFrameSeq = d.seq
			span.maxFrameLease = idx
			span.hasEarlier = true
			lanes[d.lane] = span
		} else if d.seq < span.maxFrameSeq {
			span.hasEarlier = true
			lanes[d.lane] = span
		}
	}
	for _, entry := range leases {
		d := &decisions[entry.decision]
		if !d.generationKnown || d.lane < 0 {
			continue
		}
		if span, ok := lanes[d.lane]; ok && span.hasAnchor && d.seq < span.maxFrameSeq {
			span.hasEarlier = true
			lanes[d.lane] = span
		}
	}
	var earlierWave []cleanupLease
	var anchorWave []cleanupLease
	for idx, entry := range leases {
		d := &decisions[entry.decision]
		if d.generationKnown && d.lane >= 0 {
			if span, ok := lanes[d.lane]; ok && span.hasAnchor && span.hasEarlier && idx == span.maxFrameLease {
				anchorWave = append(anchorWave, entry)
				continue
			}
		}
		earlierWave = append(earlierWave, entry)
	}

	if len(anchorWave) == 0 {
		return decisions, unlinkWave(earlierWave)
	}
	if err := unlinkWave(earlierWave); err != nil {
		for i := range anchorWave {
			abortEntry(anchorWave[i])
			anchorWave[i].leases = nil
		}
		return decisions, err
	}
	// Sync every WAL directory with unsynced Wave 1 mutations before unlinking
	// Wave 2 per-lane recovery anchors. Recycled segments already synced their
	// parent directory inside StageRecycledFixedWALSegment.
	dirSet := make(map[string]struct{}, 1)
	for _, entry := range earlierWave {
		d := &decisions[entry.decision]
		if (d.Removed || d.namespaceMutated) && !d.deletionSynced {
			dirSet[filepath.Dir(d.Path)] = struct{}{}
		}
	}
	if len(dirSet) > 0 {
		dirs := make([]string, 0, len(dirSet))
		for dir := range dirSet {
			dirs = append(dirs, dir)
		}
		sort.Strings(dirs)
		for _, dir := range dirs {
			var syncErr error
			if syncBarrierDir != nil {
				syncErr = syncBarrierDir(dir)
			} else {
				syncErr = syncDeletionNamespaceDirectory(dir, durabilitycut.ResourceCommandWAL)
			}
			if syncErr != nil {
				for i := range anchorWave {
					abortEntry(anchorWave[i])
					anchorWave[i].leases = nil
				}
				return decisions, syncErr
			}
		}
		// Every Wave 1 mutation has now crossed the inter-wave directory sync
		// barrier; mark them synced so a Wave 2 failure that does not mutate
		// the namespace does not escalate to ErrRecoveryRequired.
		for _, entry := range earlierWave {
			d := &decisions[entry.decision]
			if d.Removed || d.namespaceMutated {
				d.deletionSynced = true
			}
		}
	}
	return decisions, unlinkWave(anchorWave)
}

func canPublishRecycledCommandWALIdentity(registries []*rootpublication.IdentityPinRegistry, identity rootpublication.StableIdentity) bool {
	for _, registry := range registries {
		if registry != nil && registry.IsRetired(identity) {
			return false
		}
	}
	return true
}

func isDefaultCommandWALSegmentRemoveFn() bool {
	return commandWALSegmentRemoveFn != nil &&
		reflect.ValueOf(commandWALSegmentRemoveFn).Pointer() == reflect.ValueOf(os.Remove).Pointer()
}

func closeCommandWALCleanupDecisions(decisions []commandWALSegmentCleanupDecision) error {
	var err error
	for i := range decisions {
		if decisions[i].file != nil {
			err = errors.Join(err, decisions[i].file.Close())
			decisions[i].file = nil
		}
	}
	return err
}

var commandWALSegmentRemoveFn = os.Remove
var stageRecycledFixedWALSegmentFn = commitlog.StageRecycledFixedWALSegment

const (
	commandWALSegmentRemoveWindowsAttempts = 40
	commandWALSegmentRemoveWindowsBackoff  = 25 * time.Millisecond
)

func removeCommandWALSegmentWithRetry(path string) error {
	return removeCommandWALSegmentWithRetryPolicy(
		path,
		runtime.GOOS == "windows",
		commandWALSegmentRemoveWindowsAttempts,
		commandWALSegmentRemoveWindowsBackoff,
		commandWALSegmentRemoveFn,
		time.Sleep,
	)
}

func removeCommandWALSegmentWithRetryPolicy(
	path string,
	retryTransient bool,
	maxAttempts int,
	backoff time.Duration,
	removeFn func(string) error,
	sleepFn func(time.Duration),
) error {
	if removeFn == nil {
		removeFn = os.Remove
	}
	if !retryTransient || maxAttempts <= 1 {
		return removeFn(path)
	}
	var err error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		err = removeFn(path)
		if err == nil || os.IsNotExist(err) {
			return err
		}
		if attempt+1 < maxAttempts && sleepFn != nil && backoff > 0 {
			sleepFn(backoff)
		}
	}
	return err
}
