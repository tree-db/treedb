package db

import (
	"bytes"
	"errors"
	"fmt"
	"sort"

	"treedb.dev/engine/page"
	"treedb.dev/internal/bulk"
	"treedb.dev/internal/node"
	"treedb.dev/internal/pager"
	"treedb.dev/internal/primaryarena"
)

// clearOlderSourceMappings invalidates all source-root reuse mappings owned by
// the superseded olderReplacement before its roots and snapshot pins are released.
func (s *vacuumSharedCollectionRoots) clearOlderSourceMappings() {
	if s == nil || len(s.olderBySource) == 0 {
		return
	}
	clear(s.olderBySource)
}

func (s *vacuumSharedCollectionRoots) liveStreamedAnchor(sourcePager *pager.Pager, colKey vacuumStreamedCollectionKey) *vacuumStreamedCollectionAnchor {
	if s == nil || sourcePager == nil || len(s.streamedAnchors) == 0 {
		return nil
	}
	a := s.streamedAnchors[colKey]
	if a == nil || a.sourcePager != sourcePager || a.destNode == nil || a.destNode.refCount <= 0 || s.dagByDest[a.destRootID] != a.destNode {
		if a != nil {
			delete(s.streamedAnchors, colKey)
		}
		return nil
	}
	return a
}

func (s *vacuumSharedCollectionRoots) streamedPatchBudgets(anchor *vacuumStreamedCollectionAnchor) (maxDiffPages uint64, maxDeltaOps int) {
	maxDiffPages = anchor.destPageCount
	if maxDiffPages < vacuumStreamedPatchMinDiffPages {
		maxDiffPages = vacuumStreamedPatchMinDiffPages
	}
	if maxDiffPages > vacuumStreamedPatchMaxDiffPages {
		maxDiffPages = vacuumStreamedPatchMaxDiffPages
	}
	maxDeltaOps = vacuumStreamedPatchMaxDeltaOps
	if anchor.destPageCount >= 64 {
		scaled := anchor.destPageCount * 4
		if scaled < uint64(maxDeltaOps) {
			maxDeltaOps = int(scaled)
		}
	}
	return maxDiffPages, maxDeltaOps
}

// syncBasisStreamedAnchors ensures every (descriptorKey, rootIndex) in next
// backed by a live streamed destination (including aliased descriptors
// deduplicated by reconcileCollectionBasisEntriesWithKey) has a live streamed
// anchor on sourcePager.
func (s *vacuumSharedCollectionRoots) syncBasisStreamedAnchors(sourcePager *pager.Pager, next *collectionBasis) {
	if s == nil || sourcePager == nil || next == nil || len(s.streamedAnchors) == 0 {
		return
	}
	byDest := make(map[uint64]*vacuumStreamedCollectionAnchor, len(s.streamedAnchors))
	for _, a := range s.streamedAnchors {
		if a == nil || a.sourcePager != sourcePager || a.destNode == nil || a.destNode.refCount <= 0 || s.dagByDest[a.destRootID] != a.destNode {
			continue
		}
		if _, exists := byDest[a.destRootID]; !exists {
			byDest[a.destRootID] = a
		}
	}
	if len(byDest) == 0 {
		return
	}
	for _, entry := range next.entries {
		descKey := string(entry.key)
		for rootIndex, sourceRootID := range entry.sourceRootIDs {
			if sourceRootID == 0 || rootIndex >= len(entry.clonedRootIDs) {
				continue
			}
			destRootID := entry.clonedRootIDs[rootIndex]
			if destRootID == 0 {
				continue
			}
			colKey := vacuumStreamedCollectionKey{
				sourcePager:   sourcePager,
				descriptorKey: descKey,
				rootIndex:     rootIndex,
			}
			if s.liveStreamedAnchor(sourcePager, colKey) != nil {
				continue
			}
			tpl := byDest[destRootID]
			if tpl == nil {
				continue
			}
			copied := *tpl
			copied.sourceRootID = sourceRootID
			s.streamedAnchors[colKey] = &copied
		}
	}
}

// pruneUnprotectedBasisMappings removes any dagBySource and streamedAnchors
// entries whose source root IDs belonged to old (on old.snapshot's pager) and
// are no longer protected by next. This must run before old.snapshot is closed
// so a later recycled source page ID can never hit a destination node that
// remains alive via another descriptor or alias.
func (s *vacuumSharedCollectionRoots) pruneUnprotectedBasisMappings(oldPager *pager.Pager, old, next *collectionBasis) {
	if s == nil || old == nil || oldPager == nil {
		return
	}
	for sourceRootID := range old.sourceToDest {
		if next != nil && next.sourceToDest != nil {
			if _, stillProtected := next.sourceToDest[sourceRootID]; stillProtected {
				continue
			}
		}
		key := vacuumSharedCollectionRootKey{sourcePager: oldPager, sourceRootID: sourceRootID}
		if n := s.dagBySource[key]; n != nil {
			delete(s.dagBySource, key)
			if n.hasSourceKey && n.sourceKey == key {
				n.hasSourceKey = false
			}
		}
	}
	for colKey, anchor := range s.streamedAnchors {
		if anchor == nil || anchor.sourcePager != oldPager {
			continue
		}
		stillProtected := false
		if next != nil && next.sourceToDest != nil {
			if _, ok := next.sourceToDest[anchor.sourceRootID]; ok {
				if idx, hasKey := next.byKey[colKey.descriptorKey]; hasKey && idx >= 0 && idx < len(next.entries) {
					entry := next.entries[idx]
					if colKey.rootIndex >= 0 && colKey.rootIndex < len(entry.sourceRootIDs) && entry.sourceRootIDs[colKey.rootIndex] == anchor.sourceRootID {
						stillProtected = true
					}
				}
			}
		}
		if !stillProtected {
			delete(s.streamedAnchors, colKey)
		}
	}
}

func (s *vacuumSharedCollectionRoots) estimateStreamedPatchCost(
	sourcePager *pager.Pager,
	colKey vacuumStreamedCollectionKey,
	sourceRootID uint64,
	limit uint64,
) (estNewPages uint64, estRetiredPages uint64, anchorDestID uint64, canPatch bool, err error) {
	if s == nil || sourcePager == nil || sourceRootID == 0 || primaryarena.IsPage(sourceRootID) {
		return 0, 0, 0, false, nil
	}
	anchor := s.liveStreamedAnchor(sourcePager, colKey)
	if anchor == nil {
		return 0, 0, 0, false, nil
	}
	if anchor.sourceRootID == sourceRootID {
		return 0, 0, anchor.destRootID, true, nil
	}
	normalDiffBudget, maxDeltaOps := s.streamedPatchBudgets(anchor)
	maxDiffPages := normalDiffBudget
	cappedByLimit := false
	if limit > 0 {
		capPages := limit * 4
		if capPages < 16 {
			capPages = 16
		}
		if maxDiffPages > capPages {
			maxDiffPages = capPages
			cappedByLimit = true
		}
	}
	ops, diffPagesA, diffPagesB, diffErr := diffOuterLeafTreesBounded(sourcePager, anchor.sourceRootID, sourceRootID, maxDiffPages, maxDeltaOps, nil)
	if diffErr != nil {
		if errors.Is(diffErr, errVacuumDiffBudgetExceeded) {
			if limit == 0 {
				return 0, 0, 0, false, nil
			}
			// If we hit the limit-scaled cap before exhausting the normal patch
			// budget, fail closed because acquireStreamedOrPatch would retry up
			// to normalDiffBudget under writeMu.
			if cappedByLimit {
				return limit + 1, 0, anchor.destRootID, true, nil
			}
			// Normal patch budget exhausted: acquireStreamedOrPatch will also
			// hit the same budget and fall back to a full streamed rebuild.
			// Charge both the attempted diff and a bounded full-tree count,
			// leaving anchorDestID=0 so retirement of the old anchor is counted.
			attemptedDiff := diffPagesA + diffPagesB
			if attemptedDiff >= limit {
				return limit + 1, 0, 0, true, nil
			}
			fullPages, exceeded, countErr := vacuumCountPagerTreePagesBounded(sourcePager, sourceRootID, limit-attemptedDiff)
			if countErr != nil {
				return 0, 0, 0, false, countErr
			}
			if exceeded {
				return limit + 1, 0, 0, true, nil
			}
			return attemptedDiff + fullPages, 0, 0, true, nil
		}
		if errors.Is(diffErr, errVacuumSubtreeNotAllLeafRefs) {
			return 0, 0, 0, false, nil
		}
		return 0, 0, 0, false, diffErr
	}
	if len(ops) == 0 {
		// Charge the diff traversal work (both trees) even when the roots turn
		// out to be logically equivalent, so catalogs with many physically
		// rewritten equivalent roots cannot bypass the aggregate fenced budget.
		estDiffWork := diffPagesA + diffPagesB
		if estDiffWork == 0 {
			estDiffWork = 1
		}
		return estDiffWork, 0, anchor.destRootID, true, nil
	}
	var putOps uint64
	for _, op := range ops {
		if !op.delete {
			putOps++
		}
	}
	// Do not clamp estNewPages to anchor.destPageCount: a small anchor can grow
	// into a much larger tree within the diff budget. Include both sides of the
	// diff traversal (diffPagesA + diffPagesB) plus put/split work so deletion-
	// heavy older-slot patches cannot bypass vacuumEstimateFencedRootPages. For
	// retirement, bound by both differing anchor pages and deleted/modified
	// leaf-ref paths (clamped to anchor.destPageCount).
	estNewPages = diffPagesA + diffPagesB + putOps + 2
	estRetiredPages = diffPagesA
	if opBound := uint64(len(ops)) * 2; opBound > estRetiredPages {
		estRetiredPages = opBound
	}
	estRetiredPages += 2
	if anchor.destPageCount > 0 && estRetiredPages > anchor.destPageCount {
		estRetiredPages = anchor.destPageCount
	}
	return estNewPages, estRetiredPages, anchor.destRootID, true, nil
}

// acquireStreamedOrPatch rebuilds an all-leafref (IndexOuterLeavesInValueLog)
// collection root with VacuumIndexOffline's 99%-dense bottom-up streaming
// builder on the initial pass, and applies O(delta) COW patches onto that
// packed tree for derived roots (superseded durable slot and fenced final
// cutover hot mutations). Non-all-leafref roots return handled=false, err=nil
// with zero leaked allocations so callers fall back cleanly.
func (s *vacuumSharedCollectionRoots) acquireStreamedOrPatch(
	sourcePager *pager.Pager,
	colKey vacuumStreamedCollectionKey,
	sourceRootID uint64,
	newPager *pager.Pager,
	buildOpts bulk.BuildOptions,
	visitSourcePage func(uint64),
	updateAnchor bool,
) (destRootID uint64, newlyAllocated uint64, handled bool, err error) {
	if s == nil || sourcePager == nil || newPager == nil || sourceRootID == 0 || primaryarena.IsPage(sourceRootID) || buildOpts != s.buildOpts {
		return 0, 0, false, nil
	}
	key := vacuumSharedCollectionRootKey{sourcePager: sourcePager, sourceRootID: sourceRootID}
	if existing := s.dagBySource[key]; existing != nil && existing.refCount > 0 {
		existing.refCount++
		return existing.destPageID, 0, true, nil
	}
	if existing := s.olderBySource[key]; existing != nil && existing.refCount > 0 && s.dagByDest[existing.destPageID] == existing {
		existing.refCount++
		if updateAnchor {
			if !existing.hasSourceKey {
				existing.sourceKey = key
				existing.hasSourceKey = true
				s.dagBySource[key] = existing
			}
			if anchor := s.liveStreamedAnchor(sourcePager, colKey); anchor != nil {
				s.streamedAnchors[colKey] = &vacuumStreamedCollectionAnchor{
					sourcePager:      sourcePager,
					sourceRootID:     sourceRootID,
					destRootID:       existing.destPageID,
					destNode:         existing,
					destPager:        newPager,
					baseDelta:        anchor.baseDelta,
					prefixComp:       anchor.prefixComp,
					compactChildRefs: anchor.compactChildRefs,
					destPageCount:    anchor.destPageCount,
				}
			}
		}
		return existing.destPageID, 0, true, nil
	}
	if entry := s.bySource[key]; entry != nil && entry.refCount > 0 {
		return 0, 0, false, nil
	}

	if anchor := s.liveStreamedAnchor(sourcePager, colKey); anchor != nil && anchor.destPager == newPager {
		if anchor.sourceRootID == sourceRootID {
			anchor.destNode.refCount++
			return anchor.destRootID, 0, true, nil
		}
		maxDiffPages, maxDeltaOps := s.streamedPatchBudgets(anchor)
		ops, _, _, diffErr := diffOuterLeafTreesBounded(sourcePager, anchor.sourceRootID, sourceRootID, maxDiffPages, maxDeltaOps, visitSourcePage)
		if diffErr == nil {
			if len(ops) == 0 {
				anchor.destNode.refCount++
				if updateAnchor {
					// Invalidate the previous source-root mapping before
					// advancing the anchor so a recycled old source page ID
					// cannot later hit this reused destination node after the
					// previous basis snapshot closes.
					if anchor.destNode.hasSourceKey {
						if cur := s.dagBySource[anchor.destNode.sourceKey]; cur == anchor.destNode {
							delete(s.dagBySource, anchor.destNode.sourceKey)
						}
					}
					anchor.destNode.sourceKey = key
					anchor.destNode.hasSourceKey = true
					s.dagBySource[key] = anchor.destNode
					anchor.sourceRootID = sourceRootID
				}
				return anchor.destRootID, 0, true, nil
			}
			patchOpts := node.BuilderOptions{
				InternalBaseDelta:         anchor.baseDelta,
				InternalPrefixCompression: anchor.prefixComp,
				InternalCompactChildRefs:  anchor.compactChildRefs,
			}
			patchedRootID, newlyAlloc, patchErr := s.cowPatchInternalTree(newPager, anchor.destRootID, ops, patchOpts)
			if patchErr == nil && patchedRootID != 0 {
				rootNode := s.dagByDest[patchedRootID]
				if updateAnchor && rootNode != nil {
					if !rootNode.hasSourceKey {
						rootNode.sourceKey = key
						rootNode.hasSourceKey = true
						s.dagBySource[key] = rootNode
					}
					s.streamedAnchors[colKey] = &vacuumStreamedCollectionAnchor{
						sourcePager:      sourcePager,
						sourceRootID:     sourceRootID,
						destRootID:       patchedRootID,
						destNode:         rootNode,
						destPager:        newPager,
						baseDelta:        anchor.baseDelta,
						prefixComp:       anchor.prefixComp,
						compactChildRefs: anchor.compactChildRefs,
						destPageCount:    anchor.destPageCount + newlyAlloc,
					}
				} else if rootNode != nil {
					s.olderBySource[key] = rootNode
				}
				return patchedRootID, newlyAlloc, true, nil
			}
			if patchErr != nil && !errors.Is(patchErr, errVacuumDiffBudgetExceeded) && !errors.Is(patchErr, errVacuumSubtreeNotAllLeafRefs) {
				return 0, 0, true, patchErr
			}
		} else if errors.Is(diffErr, errVacuumSubtreeNotAllLeafRefs) {
			return 0, 0, false, nil
		} else if !errors.Is(diffErr, errVacuumDiffBudgetExceeded) {
			return 0, 0, true, diffErr
		}
	}

	return s.streamRebuildOuterLeafRoot(sourcePager, colKey, sourceRootID, newPager, buildOpts, visitSourcePage, updateAnchor)
}

func leftmostLeafIsLeafLog(p *pager.Pager, rootID uint64) (bool, error) {
	id := rootID
	seen := make(map[uint64]struct{}, 8)
	for depth := 0; depth < 64; depth++ {
		if _, dup := seen[id]; dup {
			return false, fmt.Errorf("vacuum: cycle detected at page %d", id)
		}
		seen[id] = struct{}{}
		data, err := p.Get(id)
		if err != nil {
			return false, err
		}
		n := node.NewNodeView(data)
		switch n.Type() {
		case page.PageTypeLeaf, page.PageTypePrimaryDirectory:
			return false, nil
		case page.PageTypeInternal:
			if n.Count() == 0 {
				return false, nil
			}
			_, ref, err := n.GetInternalEntryRefView(0)
			if err != nil {
				return false, err
			}
			switch ref.Kind {
			case page.ChildRefLeafLog:
				return true, nil
			case page.ChildRefPage:
				id = ref.Page
			default:
				return false, fmt.Errorf("vacuum: unexpected child ref kind %d at page %d", ref.Kind, id)
			}
		default:
			return false, fmt.Errorf("vacuum: unexpected page type %d at page %d", n.Type(), id)
		}
	}
	return false, fmt.Errorf("vacuum: tree depth exceeded while checking root %d", rootID)
}

func (s *vacuumSharedCollectionRoots) streamRebuildOuterLeafRoot(
	sourcePager *pager.Pager,
	colKey vacuumStreamedCollectionKey,
	sourceRootID uint64,
	newPager *pager.Pager,
	buildOpts bulk.BuildOptions,
	visitSourcePage func(uint64),
	updateAnchor bool,
) (uint64, uint64, bool, error) {
	isLeafLog, err := leftmostLeafIsLeafLog(sourcePager, sourceRootID)
	if err != nil {
		return 0, 0, true, err
	}
	if !isLeafLog {
		return 0, 0, false, nil
	}

	recAlloc := newVacuumRecordingAllocator(s.baseAlloc)
	var written []vacuumWrittenInternalPage
	onWrite := func(pid uint64, children []uint64) {
		var copied []uint64
		if len(children) > 0 {
			copied = append([]uint64(nil), children...)
		}
		written = append(written, vacuumWrittenInternalPage{
			pid:      pid,
			children: copied,
		})
	}
	destRootID, outBaseDelta, outPrefixComp, outCompactCR, buildErr := vacuumBuildInternalTreeFromLeafRefsCore(
		sourcePager,
		sourceRootID,
		newPager,
		recAlloc,
		buildOpts.InternalBaseDelta,
		buildOpts.InternalPrefixCompression,
		buildOpts.InternalCompactChildRefs,
		visitSourcePage,
		onWrite,
	)
	if buildErr != nil {
		freeErr := s.freePages(recAlloc.pages)
		if errors.Is(buildErr, errVacuumSubtreeNotAllLeafRefs) {
			return 0, 0, false, freeErr
		}
		return 0, 0, true, errors.Join(buildErr, freeErr)
	}
	if destRootID == 0 || len(written) == 0 {
		return 0, 0, false, s.freePages(recAlloc.pages)
	}

	for _, wp := range written {
		s.dagByDest[wp.pid] = &vacuumSharedPageNode{
			destPageID: wp.pid,
			children:   wp.children,
			refCount:   1,
		}
	}
	key := vacuumSharedCollectionRootKey{sourcePager: sourcePager, sourceRootID: sourceRootID}
	rootNode := s.dagByDest[destRootID]
	if updateAnchor && rootNode != nil {
		rootNode.sourceKey = key
		rootNode.hasSourceKey = true
		s.dagBySource[key] = rootNode
		s.streamedAnchors[colKey] = &vacuumStreamedCollectionAnchor{
			sourcePager:      sourcePager,
			sourceRootID:     sourceRootID,
			destRootID:       destRootID,
			destNode:         rootNode,
			destPager:        newPager,
			baseDelta:        outBaseDelta,
			prefixComp:       outPrefixComp,
			compactChildRefs: outCompactCR,
			destPageCount:    uint64(len(written)),
		}
	} else if rootNode != nil {
		s.olderBySource[key] = rootNode
	}
	return destRootID, uint64(len(written)), true, nil
}

type vacuumDiffStackItem struct {
	key []byte
	ref page.ChildRef
}

// diffOuterLeafTreesBounded computes the ordered list of leaf-ref mutations
// required to transform rootA into rootB in p, skipping any identical
// (key, pageID) subtrees in O(1). It fails fast with
// errVacuumDiffBudgetExceeded when visited pages or delta ops exceed their
// bounds, or errVacuumSubtreeNotAllLeafRefs if a non-internal page is reached.
func diffOuterLeafTreesBounded(
	p *pager.Pager,
	rootA, rootB uint64,
	maxDiffPages uint64,
	maxDeltaOps int,
	visitB func(uint64),
) ([]vacuumLeafRefDeltaOp, uint64, uint64, error) {
	if p == nil || rootA == 0 || rootB == 0 {
		return nil, 0, 0, errors.New("vacuum: invalid diff inputs")
	}
	if rootA == rootB {
		return nil, 0, 0, nil
	}

	stackA := []vacuumDiffStackItem{{ref: page.PageChildRef(rootA)}}
	stackB := []vacuumDiffStackItem{{ref: page.PageChildRef(rootB)}}
	var ops []vacuumLeafRefDeltaOp
	var visitedPages uint64
	var visitedPagesA uint64
	var visitedPagesB uint64

	expand := func(stack *[]vacuumDiffStackItem, isB bool) error {
		s := *stack
		item := s[len(s)-1]
		s = s[:len(s)-1]
		*stack = s

		if maxDiffPages > 0 && visitedPages >= maxDiffPages {
			return errVacuumDiffBudgetExceeded
		}
		visitedPages++
		if isB {
			visitedPagesB++
			if visitB != nil {
				visitB(item.ref.Page)
			}
		} else {
			visitedPagesA++
		}
		data, err := p.Get(item.ref.Page)
		if err != nil {
			return err
		}
		n := node.NewNode(data)
		switch n.Type() {
		case page.PageTypeLeaf, page.PageTypePrimaryDirectory:
			return errVacuumSubtreeNotAllLeafRefs
		case page.PageTypeInternal:
		default:
			return fmt.Errorf("vacuum: unexpected page type %d at page %d", n.Type(), item.ref.Page)
		}
		count := int(n.Count())
		if len(stackA)+len(stackB)+count > vacuumStreamedPatchMaxStack {
			return errVacuumDiffBudgetExceeded
		}
		for i := count - 1; i >= 0; i-- {
			kv, ref, err := n.GetInternalEntryRefView(uint16(i))
			if err != nil {
				return err
			}
			if ref.Kind != page.ChildRefPage && ref.Kind != page.ChildRefLeafLog {
				return fmt.Errorf("vacuum: unexpected child ref kind %d at page %d", ref.Kind, item.ref.Page)
			}
			var ck []byte
			if i == 0 && len(item.key) > 0 {
				ck = item.key
			} else if len(kv) > 0 {
				ck = append([]byte(nil), kv...)
			}
			*stack = append(*stack, vacuumDiffStackItem{key: ck, ref: ref})
		}
		return nil
	}

	emitOp := func(op vacuumLeafRefDeltaOp) error {
		if maxDeltaOps > 0 && len(ops) >= maxDeltaOps {
			return errVacuumDiffBudgetExceeded
		}
		ops = append(ops, op)
		return nil
	}

	for len(stackA) > 0 || len(stackB) > 0 {
		if len(stackA) == 0 {
			topB := stackB[len(stackB)-1]
			if topB.ref.Kind == page.ChildRefPage {
				if err := expand(&stackB, true); err != nil {
					return nil, visitedPagesA, visitedPagesB, err
				}
				continue
			}
			stackB = stackB[:len(stackB)-1]
			if err := emitOp(vacuumLeafRefDeltaOp{key: topB.key, childRef: topB.ref}); err != nil {
				return nil, visitedPagesA, visitedPagesB, err
			}
			continue
		}
		if len(stackB) == 0 {
			topA := stackA[len(stackA)-1]
			if topA.ref.Kind == page.ChildRefPage {
				if err := expand(&stackA, false); err != nil {
					return nil, visitedPagesA, visitedPagesB, err
				}
				continue
			}
			stackA = stackA[:len(stackA)-1]
			if err := emitOp(vacuumLeafRefDeltaOp{key: topA.key, delete: true}); err != nil {
				return nil, visitedPagesA, visitedPagesB, err
			}
			continue
		}

		topA := stackA[len(stackA)-1]
		topB := stackB[len(stackB)-1]
		if topA.ref == topB.ref && bytes.Equal(topA.key, topB.key) {
			stackA = stackA[:len(stackA)-1]
			stackB = stackB[:len(stackB)-1]
			continue
		}

		if topA.ref.Kind == page.ChildRefPage && topB.ref.Kind == page.ChildRefPage {
			cmp := bytes.Compare(topA.key, topB.key)
			if cmp < 0 {
				if err := expand(&stackA, false); err != nil {
					return nil, visitedPagesA, visitedPagesB, err
				}
			} else if cmp > 0 {
				if err := expand(&stackB, true); err != nil {
					return nil, visitedPagesA, visitedPagesB, err
				}
			} else {
				if err := expand(&stackA, false); err != nil {
					return nil, visitedPagesA, visitedPagesB, err
				}
				if err := expand(&stackB, true); err != nil {
					return nil, visitedPagesA, visitedPagesB, err
				}
			}
			continue
		}

		if topA.ref.Kind == page.ChildRefPage {
			if err := expand(&stackA, false); err != nil {
				return nil, visitedPagesA, visitedPagesB, err
			}
			continue
		}
		if topB.ref.Kind == page.ChildRefPage {
			if err := expand(&stackB, true); err != nil {
				return nil, visitedPagesA, visitedPagesB, err
			}
			continue
		}

		// Both topA and topB are ChildRefLeafLog.
		cmp := bytes.Compare(topA.key, topB.key)
		if cmp < 0 {
			stackA = stackA[:len(stackA)-1]
			if err := emitOp(vacuumLeafRefDeltaOp{key: topA.key, delete: true}); err != nil {
				return nil, visitedPagesA, visitedPagesB, err
			}
		} else if cmp > 0 {
			stackB = stackB[:len(stackB)-1]
			if err := emitOp(vacuumLeafRefDeltaOp{key: topB.key, childRef: topB.ref}); err != nil {
				return nil, visitedPagesA, visitedPagesB, err
			}
		} else {
			stackA = stackA[:len(stackA)-1]
			stackB = stackB[:len(stackB)-1]
			if err := emitOp(vacuumLeafRefDeltaOp{key: topB.key, childRef: topB.ref}); err != nil {
				return nil, visitedPagesA, visitedPagesB, err
			}
		}
	}

	return ops, visitedPagesA, visitedPagesB, nil
}

func (s *vacuumSharedCollectionRoots) cowPatchInternalTree(
	newPager *pager.Pager,
	rootID uint64,
	ops []vacuumLeafRefDeltaOp,
	opts node.BuilderOptions,
) (uint64, uint64, error) {
	if s == nil || newPager == nil || rootID == 0 {
		return 0, 0, errors.New("vacuum: invalid COW patch inputs")
	}
	if len(ops) == 0 {
		if rootNode := s.dagByDest[rootID]; rootNode != nil && rootNode.refCount > 0 {
			rootNode.refCount++
			return rootID, 0, nil
		}
		return 0, 0, errors.New("vacuum: missing DAG root for empty COW patch")
	}

	var newlyAllocated uint64
	var patchNode func(pageID uint64, inheritedKey []byte, nodeOps []vacuumLeafRefDeltaOp, isRoot bool) ([]internalRewriteEntry, error)
	patchNode = func(pageID uint64, inheritedKey []byte, nodeOps []vacuumLeafRefDeltaOp, isRoot bool) ([]internalRewriteEntry, error) {
		if len(nodeOps) == 0 {
			dn := s.dagByDest[pageID]
			if dn == nil || dn.refCount <= 0 {
				return nil, fmt.Errorf("vacuum: missing DAG node for shared page %d", pageID)
			}
			dn.refCount++
			return []internalRewriteEntry{{key: inheritedKey, ref: page.PageChildRef(pageID)}}, nil
		}

		data, err := newPager.Get(pageID)
		if err != nil {
			return nil, err
		}
		n := node.NewNode(data)
		if n.Type() != page.PageTypeInternal || n.Count() == 0 {
			return nil, errVacuumSubtreeNotAllLeafRefs
		}
		_, firstRef, err := n.GetInternalEntryRefView(0)
		if err != nil {
			return nil, err
		}

		if firstRef.Kind == page.ChildRefLeafLog {
			count := int(n.Count())
			merged := make([]internalRewriteEntry, 0, count+len(nodeOps))
			ei, oi := 0, 0
			for ei < count && oi < len(nodeOps) {
				kv, ref, getErr := n.GetInternalEntryRefView(uint16(ei))
				if getErr != nil {
					return nil, getErr
				}
				if ref.Kind != page.ChildRefLeafLog {
					return nil, errVacuumSubtreeNotAllLeafRefs
				}
				ek := kv
				if ei == 0 && len(ek) == 0 && len(inheritedKey) > 0 {
					ek = inheritedKey
				}
				cmp := bytes.Compare(ek, nodeOps[oi].key)
				if cmp < 0 {
					merged = append(merged, internalRewriteEntry{key: append([]byte(nil), ek...), ref: ref})
					ei++
				} else if cmp > 0 {
					if !nodeOps[oi].delete {
						merged = append(merged, internalRewriteEntry{key: append([]byte(nil), nodeOps[oi].key...), ref: nodeOps[oi].childRef})
					}
					oi++
				} else {
					if !nodeOps[oi].delete {
						merged = append(merged, internalRewriteEntry{key: append([]byte(nil), nodeOps[oi].key...), ref: nodeOps[oi].childRef})
					}
					ei++
					oi++
				}
			}
			for ei < count {
				kv, ref, getErr := n.GetInternalEntryRefView(uint16(ei))
				if getErr != nil {
					return nil, getErr
				}
				if ref.Kind != page.ChildRefLeafLog {
					return nil, errVacuumSubtreeNotAllLeafRefs
				}
				ek := kv
				if ei == 0 && len(ek) == 0 && len(inheritedKey) > 0 {
					ek = inheritedKey
				}
				merged = append(merged, internalRewriteEntry{key: append([]byte(nil), ek...), ref: ref})
				ei++
			}
			for oi < len(nodeOps) {
				if !nodeOps[oi].delete {
					merged = append(merged, internalRewriteEntry{key: append([]byte(nil), nodeOps[oi].key...), ref: nodeOps[oi].childRef})
				}
				oi++
			}
			if len(merged) == 0 {
				return nil, nil
			}
			return s.writePatchedInternalPages(newPager, merged, nil, opts, pageID, len(inheritedKey) > 0, &newlyAllocated)
		}

		if firstRef.Kind != page.ChildRefPage {
			return nil, fmt.Errorf("vacuum: unexpected child ref kind %d at page %d", firstRef.Kind, pageID)
		}

		count := int(n.Count())
		type childSlot struct {
			key    []byte
			pageID uint64
		}
		children := make([]childSlot, count)
		for i := 0; i < count; i++ {
			kv, ref, getErr := n.GetInternalEntryRefView(uint16(i))
			if getErr != nil {
				return nil, getErr
			}
			if ref.Kind != page.ChildRefPage {
				return nil, errVacuumSubtreeNotAllLeafRefs
			}
			var ck []byte
			if i == 0 && len(kv) == 0 && len(inheritedKey) > 0 {
				ck = inheritedKey
			} else if len(kv) > 0 {
				ck = append([]byte(nil), kv...)
			}
			children[i] = childSlot{key: ck, pageID: ref.Page}
		}

		newEntries := make([]internalRewriteEntry, 0, count)
		acquiredChildren := make([]uint64, 0, count)
		opIdx := 0
		for i := 0; i < count; i++ {
			endIdx := len(nodeOps)
			if i+1 < count {
				sep := children[i+1].key
				rel := sort.Search(len(nodeOps)-opIdx, func(j int) bool {
					return bytes.Compare(nodeOps[opIdx+j].key, sep) >= 0
				})
				endIdx = opIdx + rel
			}
			childOps := nodeOps[opIdx:endIdx]
			opIdx = endIdx

			subPages, subErr := patchNode(children[i].pageID, children[i].key, childOps, false)
			if subErr != nil {
				return nil, errors.Join(subErr, s.releaseRoots(acquiredChildren))
			}
			for _, sp := range subPages {
				newEntries = append(newEntries, sp)
				acquiredChildren = append(acquiredChildren, sp.ref.Page)
			}
		}

		if len(newEntries) == 0 {
			return nil, nil
		}
		if isRoot && len(newEntries) == 1 && newEntries[0].ref.Kind == page.ChildRefPage {
			return newEntries, nil
		}
		if len(inheritedKey) == 0 && len(newEntries) > 1 {
			newEntries[0].key = nil
		}
		return s.writePatchedInternalPages(newPager, newEntries, acquiredChildren, opts, pageID, true, &newlyAllocated)
	}

	rootPages, err := patchNode(rootID, nil, ops, true)
	if err != nil {
		return 0, 0, err
	}
	if len(rootPages) == 0 {
		return 0, 0, errVacuumDiffBudgetExceeded
	}
	if len(rootPages) == 1 {
		return rootPages[0].ref.Page, newlyAllocated, nil
	}

	var allocIDs []uint64
	var written []vacuumWrittenInternalPage
	allocPage := func(hint uint64) (uint64, []byte, error) {
		pid, allocErr := s.baseAlloc.Alloc(hint)
		if allocErr != nil {
			return 0, nil, allocErr
		}
		allocIDs = append(allocIDs, pid)
		return pid, make([]byte, page.PageSize), nil
	}
	writePage := func(pid uint64, data []byte) error {
		children, extErr := extractInternalChildPageIDs(data)
		if extErr != nil {
			return extErr
		}
		if wErr := newPager.Write(pid, data); wErr != nil {
			return wErr
		}
		written = append(written, vacuumWrittenInternalPage{pid: pid, children: children})
		return nil
	}
	newRoot, wrapErr := wrapSplitPatchedInternalRoot(rootPages, opts, rootID, allocPage, writePage)
	if wrapErr != nil && (errors.Is(wrapErr, errSplitInternalRootNonConverging) || errors.Is(wrapErr, node.ErrNodeFull)) && (opts.InternalPrefixCompression || opts.InternalBaseDelta) {
		if freeErr := s.freePages(allocIDs); freeErr != nil {
			var childIDs []uint64
			for _, p := range rootPages {
				childIDs = append(childIDs, p.ref.Page)
			}
			return 0, 0, errors.Join(wrapErr, freeErr, s.releaseRoots(childIDs))
		}
		allocIDs = nil
		written = nil
		newRoot, wrapErr = wrapSplitPatchedInternalRoot(rootPages, node.BuilderOptions{}, rootID, allocPage, writePage)
	}
	if wrapErr != nil {
		var childIDs []uint64
		for _, p := range rootPages {
			childIDs = append(childIDs, p.ref.Page)
		}
		return 0, 0, errors.Join(wrapErr, s.freePages(allocIDs), s.releaseRoots(childIDs))
	}
	for _, wp := range written {
		s.dagByDest[wp.pid] = &vacuumSharedPageNode{
			destPageID: wp.pid,
			children:   wp.children,
			refCount:   1,
		}
	}
	newlyAllocated += uint64(len(written))
	return newRoot, newlyAllocated, nil
}

// buildSplitPatchedInternalPages splits entries across internal pages while
// preserving each page's full lower-bound separator in the returned slice for
// parent propagation and encoding an empty first key on every non-leftmost
// page (and on all pages when clearFirstKeyAll is true). This keeps fanout >= 2
// even for uncompressed separators wider than PageSize/2.
func buildSplitPatchedInternalPages(
	entries []internalRewriteEntry,
	opts node.BuilderOptions,
	allocHint uint64,
	allocPage func(hint uint64) (uint64, []byte, error),
	writePage func(id uint64, data []byte) error,
	clearFirstKeyAll bool,
) ([]internalRewriteEntry, error) {
	if len(entries) == 0 {
		return nil, errors.New("internal rewrite: empty entries")
	}
	var out []internalRewriteEntry
	var (
		curID  uint64
		curBuf []byte
		b      *node.Builder
		firstK []byte
	)
	startPage := func() error {
		var err error
		curID, curBuf, err = allocPage(allocHint)
		if err != nil {
			return err
		}
		b = node.NewBuilderWithOptions(curBuf, page.PageTypeInternal, opts)
		b.SetPageID(curID)
		firstK = nil
		return nil
	}
	finishPage := func() error {
		b.FinishNoNode()
		if writePage != nil {
			if err := writePage(curID, curBuf); err != nil {
				return err
			}
		}
		out = append(out, internalRewriteEntry{
			key: firstK,
			ref: page.PageChildRef(curID),
		})
		return nil
	}

	if err := startPage(); err != nil {
		return nil, err
	}
	for _, e := range entries {
		entryKey := e.key
		if b.Count() == 0 {
			firstK = e.key
			if clearFirstKeyAll || len(out) > 0 {
				entryKey = []byte{}
			}
		}
		err := b.AddInternalChildRef(entryKey, e.ref)
		if errors.Is(err, node.ErrNodeFull) {
			if b.Count() == 0 {
				b.ReleaseScratch()
				return nil, err
			}
			if err := finishPage(); err != nil {
				return nil, err
			}
			if err := startPage(); err != nil {
				return nil, err
			}
			firstK = e.key
			entryKey = e.key
			if clearFirstKeyAll || len(out) > 0 {
				entryKey = []byte{}
			}
			if err := b.AddInternalChildRef(entryKey, e.ref); err != nil {
				b.ReleaseScratch()
				return nil, err
			}
			continue
		}
		if err != nil {
			b.ReleaseScratch()
			return nil, err
		}
	}
	if err := finishPage(); err != nil {
		return nil, err
	}
	return out, nil
}

func wrapSplitPatchedInternalRoot(
	pages []internalRewriteEntry,
	opts node.BuilderOptions,
	allocHint uint64,
	allocPage func(hint uint64) (uint64, []byte, error),
	writePage func(id uint64, data []byte) error,
) (uint64, error) {
	if len(pages) == 0 {
		return 0, errors.New("internal rewrite: empty split root")
	}
	current := pages
	for len(current) > 1 {
		next, err := buildSplitPatchedInternalPages(current, opts, allocHint, allocPage, writePage, true)
		if err != nil {
			return 0, err
		}
		if len(next) >= len(current) {
			return 0, errSplitInternalRootNonConverging
		}
		current = next
	}
	return current[0].ref.Page, nil
}

func (s *vacuumSharedCollectionRoots) writePatchedInternalPages(
	newPager *pager.Pager,
	entries []internalRewriteEntry,
	acquiredChildren []uint64,
	opts node.BuilderOptions,
	allocHint uint64,
	clearFirstKeyAll bool,
	newlyAllocated *uint64,
) ([]internalRewriteEntry, error) {
	var allocIDs []uint64
	var written []vacuumWrittenInternalPage
	allocPage := func(hint uint64) (uint64, []byte, error) {
		pid, allocErr := s.baseAlloc.Alloc(hint)
		if allocErr != nil {
			return 0, nil, allocErr
		}
		allocIDs = append(allocIDs, pid)
		return pid, make([]byte, page.PageSize), nil
	}
	writePage := func(pid uint64, pageData []byte) error {
		children, extErr := extractInternalChildPageIDs(pageData)
		if extErr != nil {
			return extErr
		}
		if wErr := newPager.Write(pid, pageData); wErr != nil {
			return wErr
		}
		written = append(written, vacuumWrittenInternalPage{pid: pid, children: children})
		return nil
	}

	outPages, err := buildSplitPatchedInternalPages(entries, opts, allocHint, allocPage, writePage, clearFirstKeyAll)
	if err != nil && errors.Is(err, node.ErrNodeFull) && (opts.InternalPrefixCompression || opts.InternalBaseDelta) {
		if freeErr := s.freePages(allocIDs); freeErr != nil {
			return nil, errors.Join(err, freeErr, s.releaseRoots(acquiredChildren))
		}
		allocIDs = nil
		written = nil
		outPages, err = buildSplitPatchedInternalPages(entries, node.BuilderOptions{}, allocHint, allocPage, writePage, clearFirstKeyAll)
	}
	if err != nil {
		return nil, errors.Join(err, s.freePages(allocIDs), s.releaseRoots(acquiredChildren))
	}
	for _, wp := range written {
		s.dagByDest[wp.pid] = &vacuumSharedPageNode{
			destPageID: wp.pid,
			children:   wp.children,
			refCount:   1,
		}
	}
	*newlyAllocated += uint64(len(written))
	return outPages, nil
}
