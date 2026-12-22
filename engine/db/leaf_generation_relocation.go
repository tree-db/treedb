package db

import (
	"context"
	"errors"
	"fmt"
	"runtime"

	"treedb.dev/engine/page"
	"treedb.dev/internal/adaptive"
	"treedb.dev/internal/rootpublication"
)

// Ordinary relocation uses a cached append owner and the normal durable
// root publisher. It has no authority to install or remove packed files.
func (db *DB) canRelocateOrdinaryLeaves(opts CompactStorageOptions) bool {
	if !opts.AllowOrdinaryLeafRelocation || opts.Mode == CompactStorageExhaustive || runtime.GOOS != "windows" || !rootpublication.StableNamespaceCreationSupported() {
		return false
	}
	db.writeMu.RLock()
	defer db.writeMu.RUnlock()
	idx := db.idx.Load()
	return idx != nil && idx.primary == nil && db.privateCOWOwner == nil && db.leafGenerationManifestStore != nil &&
		db.leafGenerationManifestStore.mode == leafGenerationManifestCompatibility &&
		compactStorageLeafPageLogOwnerClass(db.leafPageLog) == CompactStorageLeafPageLogOwnerCachedWrapper
}

// Limit the amount of physical work under the root construction fence. The
// selector uses the plan's live-page estimates, and the pinned scan checks
// the exact count before any log append.
const ordinaryLeafRelocationMaxLeaves = leafGenerationPackMaxFencedRebaseLeaves

// A descriptor update can rewrite its SYSTEM leaf and split it. Reserve
// both pages before selecting sources for the exact pinned catalog.
func ordinaryLeafRelocationCopyLimit(outerSystemLeaves bool, descriptors int) int {
	if !outerSystemLeaves {
		return ordinaryLeafRelocationMaxLeaves
	}
	return ordinaryLeafRelocationMaxLeaves - 2*min(descriptors, ordinaryLeafRelocationMaxLeaves/2)
}

func ordinaryLeafRelocationPlan(plan LeafGenerationPlan, pagesRemaining int) LeafGenerationPlan {
	ids := make([]uint64, 0, len(plan.Candidates))
	for _, candidate := range plan.Candidates {
		if candidate.LivePages <= 0 || candidate.LivePages > pagesRemaining || candidate.BytesDead <= 0 {
			continue
		}
		ids = append(ids, candidate.GenerationID)
		pagesRemaining -= candidate.LivePages
	}
	plan = shrinkLeafGenerationPackSelectedPlan(plan, ids)
	plan.ConsolidationCandidates = 0
	plan.CodecUpgradeCandidates = 0
	return plan
}

type ordinaryLeafRelocationAppender struct {
	ctx       context.Context
	db        *DB
	log       LeafPageStableBatchLog
	resources *rootpublication.StableResourceSetBuilder
	sources   map[uint32]struct{}
	remaining int
}

func (a *ordinaryLeafRelocationAppender) AppendLeafPage(leaf []byte) (page.LeafLogPtr, error) {
	ptrs, err := a.AppendLeafPages([][]byte{leaf})
	if err != nil {
		return page.LeafLogPtr{}, err
	}
	return ptrs[0], nil
}

func (a *ordinaryLeafRelocationAppender) AppendLeafPages(leaves [][]byte) (_ []page.LeafLogPtr, retErr error) {
	if err := a.ctx.Err(); err != nil {
		return nil, err
	}
	if len(leaves) == 0 {
		return nil, nil
	}
	if len(leaves) > a.remaining {
		return nil, errLeafGenerationPackPublishConflict
	}
	ptrs, resources, err := a.log.AppendLeafPagesWithStableResources(leaves)
	if err != nil {
		return nil, err
	}
	defer func() { retErr = errors.Join(retErr, a.db.retainResourceCleanupError(resources.ReleaseWithError())) }()
	if len(ptrs) != len(leaves) {
		return nil, fmt.Errorf("%w: ordinary leaf relocation returned %d pointers for %d pages", rootpublication.ErrUnresolvedResource, len(ptrs), len(leaves))
	}
	if err := validateLeafPageStableResources(ptrs, resources); err != nil {
		return nil, err
	}
	for _, ptr := range ptrs {
		if _, source := a.sources[ptr.ValueLogFileID()]; source {
			return nil, errLeafGenerationPackPublishConflict
		}
	}
	if err := a.resources.Merge(resources); err != nil {
		return nil, err
	}
	a.remaining -= len(leaves)
	return ptrs, nil
}

func (db *DB) relocateOrdinaryLeafGenerations(ctx context.Context, plan LeafGenerationPlan, selectOpts LeafGenerationPackSelectOptions, limits LeafGenerationMaintenanceLimits, lockMaintenance bool) (run LeafGenerationPackRunOnceStats, retErr error) {
	run.Plan = plan
	var stats LeafGenerationPackStats
	if lockMaintenance {
		if err := db.lockMaintenanceContext(ctx); err != nil {
			return run, err
		}
		defer db.maintenanceMu.Unlock()
	}
	if err := db.CheckStorageMaintenanceReady(); err != nil {
		return run, err
	}
	if err := db.admitLeafGenerationMaintenance(ctx, limits); err != nil {
		return run, err
	}
	db.teardownMu.RLock()
	defer db.teardownMu.RUnlock()
	snap := db.AcquireSnapshot()
	if snap == nil || snap.state == nil || snap.idx == nil {
		closeRewriteSnapshot(&retErr, snap)
		return run, errors.Join(ErrClosed, retErr)
	}
	defer closeRewriteSnapshot(&retErr, snap)
	if snap.idx.primary != nil {
		return run, rootpublication.ErrNamespacePersistenceUnsupported
	}
	if err := limits.admitSnapshot(ctx, snap); err != nil {
		return run, err
	}
	view := snap.state.LeafGenerations
	if view == nil {
		return run, errLeafGenerationPackPublishConflict
	}
	idx := snap.idx
	descriptors, err := vacuumCollectCollectionRootDescriptorsWithContext(ctx, idx.pager, &snap.reader, snap.state.SystemRootPageID)
	if err != nil {
		return run, err
	}
	copyLimit := ordinaryLeafRelocationCopyLimit(db.systemRootUsesOuterLeaves(), len(descriptors))
	selectOpts.allowZeroDeadConsolidation = false
	selectOpts.allowCodecUpgradeRepack = false
	selected, err := SelectLeafGenerationPackCandidatesWithContext(ctx, ordinaryLeafRelocationPlan(plan, copyLimit), selectOpts)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return run, err
		}
		run.SkipReason = "selection:" + err.Error()
		return run, nil
	}
	run.Selection = selected
	sources := make(map[uint32]struct{})
	for _, candidate := range selected.Generations {
		gen, ok := view.Generations[candidate.GenerationID]
		if !ok || gen.State != leafGenerationStateSealed || !equalLeafGenerationPackFileIDs(gen.FileIDs, candidate.FileIDs) {
			return run, errLeafGenerationPackPublishConflict
		}
		for _, rawID := range gen.FileIDs {
			sources[page.ValueLogFileID(rawID)] = struct{}{}
			stats.SourceFileIDs = append(stats.SourceFileIDs, rawID)
		}
	}
	basis := captureLeafGenerationPackCopyBasis(snap, sources, 0, false)
	rootIDs := []uint64{basis.rootPageID, basis.systemRootPageID}
	for _, descriptor := range descriptors {
		rootIDs = append(rootIDs, descriptor.rootID)
	}
	rewrite := &leafRefRewriteCtx{
		ctx: ctx, db: db, pager: idx.pager, leafReader: &snap.reader,
		sourceIDs: sources, fencedRebase: true,
	}
	seen := make(map[page.LeafLogPtr]struct{})
	visited := make(map[uint64]struct{})
	var pointers []page.LeafLogPtr
	for _, root := range rootIDs {
		if err := rewrite.collectLeafRefsToRewrite(root, &pointers, seen, visited); err != nil {
			return run, err
		}
		if len(pointers) > copyLimit {
			return run, errLeafGenerationPackPublishConflict
		}
	}
	if len(pointers) == 0 {
		run.SkipReason = "no selected leaves reachable from the current roots"
		return run, nil
	}
	post, err := db.publishOrdinaryLeafRelocation(ctx, snap, basis, rewrite, descriptors, rootIDs, pointers)
	if err == nil {
		db.finalizeCommitPostWork(post)
	}
	if post.accepted || err == nil {
		db.clearLeafGenerationReachabilityCaches()
	}
	if err != nil {
		return run, err
	}
	stats.GenerationsRequested = len(selected.GenerationIDs)
	stats.GenerationsMatched = len(selected.GenerationIDs)
	stats.SourceGenerationIDs = append([]uint64(nil), selected.GenerationIDs...)
	stats.SourceFilesRequested = len(stats.SourceFileIDs)
	stats.SourceBytesTotal = selected.BytesTotal
	stats.SourceBytesLive = selected.BytesLive
	stats.SourceBytesDead = selected.BytesDead
	stats.SourceBytesToCopy = selected.BytesToCopy
	stats.ExpectedReclaimBytes = selected.ExpectedReclaimBytes
	stats.ExpectedReclaimRatioPPM = selected.ExpectedReclaimRatioPPM
	stats.ExpectedReclaimPerByteCopiedPPM = selected.ExpectedReclaimPerByteCopiedPPM
	stats.LeafPagesCopied = len(pointers)
	stats.BytesCopied = int64(len(pointers)) * page.PageSize
	stats.InternalPagesVisited = rewrite.internalVisited
	stats.CopyAttempts = 1
	run.Ran = true
	run.Pack = stats
	return run, nil
}

func (db *DB) publishOrdinaryLeafRelocation(ctx context.Context, snap *Snapshot, basis leafGenerationPackCopyBasis, rewrite *leafRefRewriteCtx, descriptors []vacuumCollectionRootDescriptor, rootIDs []uint64, pointers []page.LeafLogPtr) (post finalizeCommitPost, retErr error) {
	db.writeMu.Lock()
	// Acquire the builder token before publishPrepareMu.RLock so we never
	// hold publishPrepareMu across Coordinator.AcquireBuilder waits.
	var builder *rootpublication.BuilderToken
	if db.rootPublication != nil {
		var err error
		builder, err = db.rootPublication.coordinator.AcquireBuilder(ctx)
		if err != nil {
			db.writeMu.Unlock()
			return post, publicRootPublicationErrorV1(err)
		}
		defer builder.Release()
	}
	// writeMu is already held; use nested read admission so a waiting GC writer
	// cannot deadlock with an optimistic reader waiting for writeMu.RLock.
	db.publishPrepareMu.RLockNested()
	buildReleased := false
	releaseBuild := func() {
		if !buildReleased {
			buildReleased = true
			db.publishPrepareMu.RUnlock()
			db.writeMu.Unlock()
		}
	}
	defer releaseBuild()
	db.durablePublishMu.Lock()
	durableReleased := false
	retryCandidateRetained := false
	releaseDurable := func() {
		if !durableReleased {
			durableReleased = true
			retryCandidateRetained = db.durableRoot.pending != nil
			db.durablePublishMu.Unlock()
		}
	}
	defer releaseDurable()
	if err := db.commandWALPoisonedError(); err != nil {
		return post, err
	}
	if db.closing.Load() {
		return post, ErrClosed
	}
	if !db.leafGenerationPackCopyBasisMatches(basis) || db.durableRoot.pending != nil {
		return post, errLeafGenerationPackPublishConflict
	}
	log := db.leafPageLog
	stable, ok := log.(LeafPageStableBatchLog)
	if !ok || compactStorageLeafPageLogOwnerClass(log) != CompactStorageLeafPageLogOwnerCachedWrapper {
		return post, rootpublication.ErrNamespacePersistenceUnsupported
	}
	for _, id := range db.valueLogManager.CurrentWritableFileIDs() {
		if _, source := rewrite.sourceIDs[id]; source {
			return post, errLeafGenerationPackPublishConflict
		}
	}
	resources, err := rootpublication.NewStableResourceSetBuilderWithMetadata(db.valueLogIdentityPins.MetadataOwner())
	if err != nil {
		return post, err
	}
	defer func() { retErr = errors.Join(retErr, db.retainResourceCleanupError(resources.AbandonWithError())) }()
	appender := &ordinaryLeafRelocationAppender{
		ctx: ctx, db: db, log: stable, resources: resources,
		sources: rewrite.sourceIDs, remaining: ordinaryLeafRelocationMaxLeaves,
	}
	for start := 0; start < len(pointers); start += leafGenerationPackDefaultLeafFrameK {
		batch := pointers[start:min(len(pointers), start+leafGenerationPackDefaultLeafFrameK)]
		pages, err := rewrite.readLeafPagesBatch(batch)
		if err != nil {
			return post, err
		}
		next, err := appender.AppendLeafPages(pages)
		if err != nil {
			return post, err
		}
		for i, ptr := range batch {
			rewrite.storeLeafPtrRemap(ptr, page.LeafLogChildRef(next[i]))
		}
	}
	if err := log.Flush(); err != nil {
		return post, err
	}

	// Reuse eligible COW pages just like the ordinary SYSTEM writer.
	// Abandoned build pages return through generation retirement.
	alloc := newAllocTracker(snap.idx.allocator)
	rewrite.alloc = alloc
	handedOff := false
	defer func() {
		if !handedOff || (!post.accepted && !retryCandidateRetained && finalizeCommitErrorAllowsCreatedSegmentCleanup(retErr)) {
			retErr = errors.Join(retErr, snap.idx.allocator.RetireCOWV1(alloc.Pages(), basis.commitSeq))
		}
	}()
	rootRelocations := make(map[uint64]uint64, len(descriptors))
	replacements, err := vacuumRewriteCollectionRootDescriptors(descriptors, func(descriptor vacuumCollectionRootDescriptor) (uint64, error) {
		id, _, err := rewrite.rewriteNode(descriptor.rootID)
		rootRelocations[descriptor.rootID] = id
		return id, err
	}, "ordinary leaf relocation: collection root")
	if err != nil {
		return post, err
	}
	userRoot, _, err := rewrite.rewriteNode(basis.rootPageID)
	if err != nil {
		return post, err
	}
	systemRoot, _, err := rewrite.rewriteNode(basis.systemRootPageID)
	if err != nil {
		return post, err
	}
	retired := rewrite.collectRewrittenCommittedRetired(rootIDs)
	finishRelocation := func(bool) {}
	relocationFinished := false
	defer func() {
		if !relocationFinished {
			finishRelocation(post.accepted)
		}
	}()
	if len(replacements) > 0 {
		if _, err := db.registerLeafPageLogSegmentsForPublish(); err != nil {
			return post, err
		}
		// The ordinary cached appender emits SYSTEM pages without a leaf
		// dictionary, preserving the dictionary lookup's acyclic bootstrap.
		system := &leafRefRewriteCtx{
			ctx: ctx, db: db, pager: snap.idx.pager, leafReader: db.valueLogManager, alloc: alloc,
		}
		system.initSystemZipper(snap.idx.zipper, db.valueLogManager, appender)
		systemRoot, _, err = system.applySystemRootCollectionRootReplacements(systemRoot, replacements)
		if err != nil {
			return post, err
		}
		retired = append(retired, system.retired...)
		if err := log.Flush(); err != nil {
			return post, err
		}
		finish, err := db.prepareCollectionRelocation(snap, snap.idx.pager, rootRelocations)
		if err != nil {
			if err == rootpublication.ErrResourcePinned {
				err = leafGenerationPackRelocationPinnedError{err: err}
			}
			return post, err
		}
		finishRelocation = finish
	}
	if err := ctx.Err(); err != nil {
		return post, err
	}
	exact, err := resources.Freeze()
	if err != nil {
		return post, err
	}
	// Ordinary publication syncs the exact append prefix and any ordinary
	// child creation before a durable meta can select the relocated roots.
	// An abandoned or ambiguous candidate leaves only ordinary append tails.
	// The existing slot/reader/set protections govern all source retirement.
	handedOff = true
	post, retErr = db.finalizeCommitLockedWithOptions(userRoot, systemRoot, retired, true, adaptive.Metrics{}, nil, true, nil, nil, nil, finalizeCommitOptions{
		maintenanceCommit:        true,
		physicalRootRewrites:     rootRelocations,
		skipPrePublishFlush:      true,
		syncMetaPageOnly:         true,
		closeTeardownPinned:      true,
		durableIndex:             snap.idx,
		expectedBaseCommitSeq:    basis.commitSeq,
		hasExpectedBaseCommitSeq: true,
		durablePublishLocked:     true,
		durablePublishRelease:    releaseDurable,
		rootPublicationBuilder:   builder,
		releaseRootSerialization: releaseBuild,
		durableResources:         exact,
		onAccepted: func() {
			finishRelocation(true)
			relocationFinished = true
		},
	})
	if retErr == nil || post.accepted {
		db.invalidateLeafGenerationSubtreeStats(alloc.Pages())
	}
	return post, retErr
}
