package db

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"treedb.dev/engine/page"
	"treedb.dev/internal/lifecycle"
	"treedb.dev/internal/node"
)

// hasAnyDirtyTwigFast reports whether the active user root currently has any
// dirty height-1 twig deltas (O(1) on clean trees via the root dirty hint).
// Pins baseSeq in idx.registry under rootReuseMu + db.mu before scanning so
// concurrent commits cannot reuse pages out from under HasAnyDirtyTwig.
func (db *DB) hasAnyDirtyTwigFast() (bool, error) {
	if db == nil || !db.indexOuterLeavesInValueLog {
		return false, nil
	}
	db.rootReuseMu.RLock()
	db.mu.RLock()
	idx := db.idx.Load()
	if idx == nil || idx.zipper == nil || db.meta.UserRootPageID == 0 {
		db.mu.RUnlock()
		db.rootReuseMu.RUnlock()
		return false, nil
	}
	rootID := db.meta.UserRootPageID
	baseSeq := db.meta.CommitSeq
	var (
		regID       int64
		registerErr error
		registered  bool
	)
	if idx.registry != nil {
		regID, registerErr = idx.registry.RegisterWithOwner(baseSeq, lifecycle.PinOwnerSnapshot)
		registered = registerErr == nil
	}
	db.mu.RUnlock()
	db.rootReuseMu.RUnlock()
	if registerErr != nil {
		return false, registerErr
	}
	if registered {
		defer idx.registry.Unregister(regID)
	}
	return idx.zipper.HasAnyDirtyTwig(rootID)
}

// warmTwigMetaCacheOnOpen preloads pinned [TwigMeta, TwigBloom] page pairs in
// ascending index.db pageID order when rootID carries dirty twigs. On clean
// databases (!rootNode.HasTwigSubtreeDirty()), it returns immediately after
// inspecting the root page (zero extra reads). Touches zero leaf_vlog bytes.
func warmTwigMetaCacheOnOpen(gen *indexGen, rootID uint64) {
	if gen == nil || gen.pager == nil || gen.twigMetaCache == nil || rootID == 0 {
		return
	}
	maxEntries := gen.twigMetaCache.MaxEntries()
	if maxEntries <= 0 {
		return
	}
	rootData, err := gen.pager.Get(rootID)
	if err != nil {
		return
	}
	rootNode := node.NewNodeView(rootData)
	if rootNode.Type() != page.PageTypeInternal || !rootNode.HasTwigSubtreeDirty() {
		return
	}

	// Collect dirty twig metaPageIDs via level-order traversal sorted by
	// ascending pageID so index.db reads stay sequential.
	var metaIDs []uint64
	if rootNode.InternalLeafLogRefsEnabled() {
		if rootNode.HasInternalTwigMeta() {
			if mid := rootNode.InternalTwigMetaPageID(); mid != 0 {
				metaIDs = append(metaIDs, mid)
			}
		}
	} else {
		var curLevel []uint64
		if err := rootNode.WalkInternalChildren(&curLevel, nil); err != nil {
			return
		}
		var nextLevel []uint64
		for len(curLevel) > 0 && len(metaIDs) < maxEntries {
			slices.Sort(curLevel)
			nextLevel = nextLevel[:0]
			for _, pid := range curLevel {
				data, gErr := gen.pager.Get(pid)
				if gErr != nil {
					continue
				}
				n := node.NewNodeView(data)
				if n.Type() != page.PageTypeInternal || n.IsTwigMetaPage() {
					continue
				}
				if n.InternalLeafLogRefsEnabled() {
					if n.HasInternalTwigMeta() {
						if mid := n.InternalTwigMetaPageID(); mid != 0 {
							metaIDs = append(metaIDs, mid)
							if len(metaIDs) >= maxEntries {
								break
							}
						}
					}
					continue
				}
				_ = n.WalkInternalChildren(&nextLevel, nil)
			}
			curLevel, nextLevel = nextLevel, curLevel
		}
	}
	if len(metaIDs) == 0 {
		return
	}

	// Pass 1: read TwigMeta descriptor pages in ascending pageID order.
	slices.Sort(metaIDs)
	type metaBloomPair struct {
		metaID   uint64
		bloomID  uint64
		metaData []byte
	}
	pairs := make([]metaBloomPair, 0, len(metaIDs))
	for _, mid := range metaIDs {
		mData, gErr := gen.pager.Get(mid)
		if gErr != nil {
			continue
		}
		if !gen.pager.IsVerified(mid) {
			if !page.VerifyChecksumNonMutating(mData) {
				continue
			}
			gen.pager.MarkVerified(mid)
		}
		v, pErr := node.ParseTwigMetaView(mData)
		if pErr != nil || v.BloomPageID() == 0 {
			continue
		}
		pairs = append(pairs, metaBloomPair{
			metaID:   mid,
			bloomID:  v.BloomPageID(),
			metaData: mData,
		})
	}
	if len(pairs) == 0 {
		return
	}

	// Pass 2: read TwigBloom pages in ascending pageID order and pin both pages.
	slices.SortFunc(pairs, func(a, b metaBloomPair) int {
		if a.bloomID < b.bloomID {
			return -1
		}
		if a.bloomID > b.bloomID {
			return 1
		}
		return 0
	})
	for i := range pairs {
		bData, gErr := gen.pager.Get(pairs[i].bloomID)
		if gErr != nil {
			continue
		}
		if !gen.pager.IsVerified(pairs[i].bloomID) {
			if !page.VerifyChecksumNonMutating(bData) {
				continue
			}
			gen.pager.MarkVerified(pairs[i].bloomID)
		}
		if kind, kErr := node.TwigMetaPageKind(bData); kErr != nil || kind != node.TwigMetaKindBloom {
			continue
		}
		gen.twigMetaCache.Put(pairs[i].metaID, pairs[i].bloomID, pairs[i].metaData, bData)
	}
}

// drainAllTwigDeltasLocked drains every dirty height-1 twig
// (HasInternalTwigMeta() == true) in the active user root into clean base
// leaves and publishes the resulting clean root atomically.
//
// Callers must hold db.maintenanceMu (or otherwise serialize maintenance).
// When no dirty twigs exist, it returns nil immediately with zero writes.
func (db *DB) drainAllTwigDeltasLocked(ctx context.Context) (retErr error) {
	if db == nil || db.readOnly || !db.indexOuterLeavesInValueLog {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	// Fast read-only precheck without taking writeMu or durablePublishMu.
	hasDirty, err := db.hasAnyDirtyTwigFast()
	if err != nil {
		return err
	}
	if !hasDirty {
		return nil
	}

	// If no leaf page log is currently installed (e.g. standalone caller
	// detached external leaf log before LeafGenerationPack/VacuumIndexOnline),
	// install a transient maintenance leaf page log for the drain commit.
	var transientLeafHandoff *compactStorageLeafPageLogHandoff
	if db.leafPageLog == nil {
		_, handoff, installErr := db.installCompactStorageLeafPageLogContext(ctx, CompactStorageOptions{Mode: CompactStorageExhaustive})
		if installErr != nil {
			return installErr
		}
		transientLeafHandoff = handoff
		defer func() {
			if transientLeafHandoff != nil {
				retErr = errors.Join(retErr, transientLeafHandoff.cleanup())
			}
		}()
	}

	// Pin teardown so Close cannot race with index/leaf-log publication.
	db.teardownMu.RLock()
	defer db.teardownMu.RUnlock()
	if db.closing.Load() {
		return ErrClosed
	}

	rootRuntime, builder, err := db.acquireRootPublicationBuilderForRuntimeV1()
	if err != nil {
		return err
	}
	if builder != nil {
		defer builder.Release()
	}

	durablePublishLocked := false
	releaseDurablePublish := func() {
		if durablePublishLocked {
			db.durablePublishMu.Unlock()
			durablePublishLocked = false
		}
	}
	defer releaseDurablePublish()

	db.publishPrepareMu.WaitWhileWriterWaiting()
	db.writeMu.Lock()
	rootLocksReleased := false
	defer func() {
		if !rootLocksReleased {
			db.writeMu.Unlock()
		}
	}()
	if err := db.checkWriteAdmissionLocked(); err != nil {
		return err
	}
	if db.rootPublication != rootRuntime {
		if builder != nil {
			builder.Release()
		}
		rootRuntime, builder, err = db.acquireRootPublicationBuilderForRuntimeV1()
		if err != nil {
			return err
		}
		if builder != nil {
			defer builder.Release()
		}
	}

	db.durablePublishMu.Lock()
	durablePublishLocked = true

	idx := db.idx.Load()
	if idx == nil || idx.zipper == nil {
		return fmt.Errorf("missing index")
	}

	db.rootReuseMu.RLock()
	db.mu.RLock()
	rootID := db.meta.UserRootPageID
	sysRoot := db.meta.SystemRootPageID
	baseSeq := db.meta.CommitSeq
	regID, registerErr := idx.registry.RegisterWithOwner(baseSeq, lifecycle.PinOwnerOptimisticWrite)
	db.mu.RUnlock()
	db.rootReuseMu.RUnlock()
	if registerErr != nil {
		return registerErr
	}
	defer idx.registry.Unregister(regID)

	collectOldPtrs := db.shouldCollectValueLogRefDelta(baseSeq)
	applyResult, changed, err := idx.zipper.DrainAllTwigDeltas(ctx, rootID, collectOldPtrs)
	if err != nil {
		return err
	}
	if !changed || applyResult.RootID == rootID {
		return nil
	}

	newRoot := applyResult.RootID
	retired := applyResult.PendingRetiredPages
	metrics := applyResult.Metrics

	vlogRefDelta, err := db.buildValueLogRefDeltaForApply(idx, rootID, newRoot, baseSeq, nil, nil, &applyResult)
	if err != nil {
		return err
	}
	defer func() {
		if vlogRefDelta != nil {
			releaseValueLogRefDelta(vlogRefDelta)
		}
	}()

	db.writeMu.Unlock()
	rootLocksReleased = true

	publishPrepareGuard, err := db.prepareFlushApplyPublishNested(false)
	if err != nil {
		return err
	}
	defer publishPrepareGuard.Release()

	finalizeOpts := finalizeCommitOptions{
		skipPrePublishFlush:         true,
		publishPrepareGuard:         publishPrepareGuard,
		skipConditionalRootConflict: true,
		durablePublishLocked:        true,
		durablePublishRelease:       releaseDurablePublish,
		rootPublicationBuilder:      builder,
		closeTeardownPinned:         true,
		expectedBaseCommitSeq:       baseSeq,
		hasExpectedBaseCommitSeq:    true,
		releaseRootSerialization:    func() {},
		privateCOWRewrite:           newPrivateCOWRewriteFinalization(db.privateCOWOwner, nil),
	}

	post, err := db.finalizeCommitLockedWithOptions(newRoot, sysRoot, retired, false, metrics, nil, db.indexOuterLeavesInValueLog, vlogRefDelta, nil, nil, finalizeOpts)
	if err != nil {
		return err
	}
	// Ownership of vlogRefDelta transferred to post; finalizeCommitPostWork releases it.
	vlogRefDelta = nil
	db.finalizeCommitPostWork(post)
	db.retireLeafPageReadCachePtrs(applyResult.RetiredOuterLeafPtrs())
	db.clearLeafGenerationReachabilityCaches()
	return nil
}

// DrainAllTwigDeltas drains any dirty height-1 twig deltas in the active user
// root into clean base leaves. Primarily useful for maintenance and tests.
func (db *DB) DrainAllTwigDeltas(ctx context.Context) error {
	if db == nil {
		return fmt.Errorf("missing db")
	}
	if db.readOnly {
		return ErrReadOnly
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := db.lockMaintenanceContext(ctx); err != nil {
		return err
	}
	defer db.maintenanceMu.Unlock()
	return db.drainAllTwigDeltasLocked(ctx)
}
