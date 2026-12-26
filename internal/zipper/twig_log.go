package zipper

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"treedb.dev/engine/batch"
	"treedb.dev/engine/page"
	"treedb.dev/internal/adaptive"
	"treedb.dev/internal/node"
)

const (
	twigMinChildren        = 16
	twigDirectBypassLambda = 3 // clean twig with ops >= 3 * touchedChildren bypasses Twig-Log
	twigDrainLambda        = 8 // drain when totalKeys >= max(twigMinDrainKeys, 8 * childCount) or run0 > 132 pages
	twigMinDrainKeys       = 1600
)

func (z *Zipper) twigLogEligibleForBatch(rootID uint64, rootNode node.Node, b *batch.Batch, opts ApplyOptions) bool {
	if z == nil || !z.twigLogEnabled || !z.outerLeavesInValueLog || z.primaryDirectory {
		return false
	}
	if rootID == 0 || b == nil || rootNode.Type() != page.PageTypeInternal {
		return false
	}
	if opts.ReadOnlyPrepare.CountTouchedOldEntries || opts.ReadOnlyPrepare.LeafSpanCallback != nil {
		return false
	}
	if b.HasDeleteRanges() || b.HasValueLogPointers() {
		return false
	}
	// Preserve SpanNativeApply (including per-worker leaf-log lanes) on dense
	// full-tree overwrites of height-1/height-2 trees where every twig would
	// bypass Twig-Log anyway.
	if opts.SpanNativeApply && z.pager != nil {
		opCount := b.Len()
		var estMaxLeaves int
		if rootNode.InternalLeafLogRefsEnabled() {
			estMaxLeaves = int(rootNode.Count())
		} else if rootNode.Count() > 0 {
			if child0, err := rootNode.GetInternalChildRef(0); err == nil && child0.Kind == page.ChildRefPage {
				if cData, err := z.pager.Get(child0.Page); err == nil {
					cn := node.NewNodeView(cData)
					if cn.Type() == page.PageTypeInternal && cn.InternalLeafLogRefsEnabled() {
						estMaxLeaves = int(rootNode.Count()) * 250
					}
				}
			}
		}
		if estMaxLeaves > 0 && opCount >= twigDirectBypassLambda*estMaxLeaves {
			if dirty, err := z.HasAnyDirtyTwig(rootID); err == nil && !dirty {
				return false
			}
		}
	}
	return true
}

func twigDrainThreshold(childCount uint16) int {
	t := twigDrainLambda * int(childCount)
	if t < twigMinDrainKeys {
		return twigMinDrainKeys
	}
	return t
}

func twigOpsEligible(ops []batch.Entry, ranges []batch.DeleteRange) bool {
	if len(ranges) > 0 || len(ops) == 0 {
		return false
	}
	for i := range ops {
		op := &ops[i]
		if op.Type == batch.OpPut {
			if op.IsPtr {
				return false
			}
		} else if op.Type != batch.OpDelete {
			return false
		}
	}
	return true
}

func recordRawLeafAdded(e *rawLeafEvidence, ptr page.LeafLogPtr) error {
	if e == nil {
		return nil
	}
	e.addedPtrs = append(e.addedPtrs, ptr)
	return checkedRawCount(&e.next, ptr.ValueLogFileID(), 1)
}

func recordRawLeafRetired(e *rawLeafEvidence, ptr page.LeafLogPtr) error {
	if e == nil {
		return nil
	}
	e.retiredPtrs = append(e.retiredPtrs, ptr)
	return checkedRawCount(&e.old, ptr.ValueLogFileID(), 1)
}

// inspectCleanTwigForOps performs a single zero-allocation linear pass over
// oldNode's internal entries to check:
//   - all children are ChildRefLeafLog with HasKnownNoValuePtrs() == true
//   - no malformed empty non-first separators
//   - ops[0].Key >= sep[0] (when sep[0] is non-empty)
//   - exact count of base children touched by ops
func inspectCleanTwigForOps(oldNode *node.Node, ops []batch.Entry) (eligible bool, touchedChildren int, err error) {
	if oldNode.Count() < twigMinChildren {
		return false, 0, nil
	}
	opIdx := 0
	nOps := len(ops)
	idx := 0
	allOK := true
	err = oldNode.ForEachInternalEntryRef(func(sep []byte, ref page.ChildRef) error {
		if !allOK {
			return nil
		}
		if ref.Kind != page.ChildRefLeafLog || !ref.Log.HasKnownNoValuePtrs() {
			allOK = false
			return nil
		}
		if idx == 0 {
			if len(sep) > 0 && nOps > 0 && bytes.Compare(ops[0].Key, sep) < 0 {
				allOK = false
				return nil
			}
		} else {
			if len(sep) == 0 {
				allOK = false
				return nil
			}
			// Advance opIdx through ops belonging to child idx-1 (keys < sep).
			start := opIdx
			for opIdx < nOps && bytes.Compare(ops[opIdx].Key, sep) < 0 {
				opIdx++
			}
			if opIdx > start {
				touchedChildren++
			}
		}
		idx++
		return nil
	})
	if err != nil {
		return false, 0, err
	}
	if !allOK {
		return false, 0, nil
	}
	if opIdx < nOps {
		touchedChildren++
	}
	return true, touchedChildren, nil
}

// checkDirtyTwigLeftmostSafe returns true if ops do not insert before a
// non-empty first separator of oldNode.
func checkDirtyTwigLeftmostSafe(oldNode *node.Node, ops []batch.Entry) (bool, error) {
	if len(ops) == 0 || oldNode.Count() == 0 {
		return true, nil
	}
	firstKey, _, err := oldNode.GetInternalEntryRefView(0)
	if err != nil {
		return false, err
	}
	if len(firstKey) > 0 && bytes.Compare(ops[0].Key, firstKey) < 0 {
		return false, nil
	}
	return true, nil
}

// tryHandleHeight1Twig executes the adaptive lambda-gated Twig-Log state
// machine for a height-1 outer-leaf internal node.
//
// Return values:
//   - handled == false, err == nil: caller falls through to standard mergeInternal
//     (used for clean twigs that are ineligible or high-density direct bypass).
//   - handled == true, err == nil: newData is fully finalized (either fast-copied
//     with updated TwigMeta page ID, or cleanly drained via mergeInternal).
func (z *Zipper) tryHandleHeight1Twig(
	oldNode *node.Node,
	newData []byte,
	newPageID uint64,
	ops []batch.Entry,
	ranges []batch.DeleteRange,
	maintenance bool,
	budget *maintenanceBudget,
	metrics *adaptive.Metrics,
	retired *[]uint64,
	low, high []byte,
	scratch *mergeScratch,
	cfg applyRunConfig,
) (handled bool, newRef page.ChildRef, splits []Split, err error) {
	isDirty := oldNode.HasInternalTwigMeta()
	opsEligible := z.twigLogEnabled && z.outerLeavesInValueLog && !z.primaryDirectory && twigOpsEligible(ops, ranges)

	if !isDirty {
		if !opsEligible {
			return false, page.ChildRef{}, nil, nil
		}
		cleanEligible, touchedChildren, inspectErr := inspectCleanTwigForOps(oldNode, ops)
		if inspectErr != nil {
			return false, page.ChildRef{}, nil, inspectErr
		}
		if !cleanEligible {
			return false, page.ChildRef{}, nil, nil
		}
		// High-density direct bypass (lambda_batch >= 3.0): direct leaf apply
		// already amortizes leaf rewrites cleanly with m = 0 read overhead.
		if touchedChildren > 0 && len(ops) >= twigDirectBypassLambda*touchedChildren {
			return false, page.ChildRef{}, nil, nil
		}
		// If clean->dirty COW copy cannot fit the 8-byte twigMetaPageID footer
		// without rebuilding/splitting, fall back cleanly to direct mergeInternal.
		if !oldNode.InternalPrefixCompressedEnabled() {
			return false, page.ChildRef{}, nil, nil
		}
		if oldNode.FreeSpace() < 8 {
			return false, page.ChildRef{}, nil, nil
		}
		// Clean twig -> minor blind append into run[1] (if it fits in <= 8 pages
		// and below drain threshold).
		drainThresh := twigDrainThreshold(oldNode.Count())
		if len(ops) >= drainThresh {
			return false, page.ChildRef{}, nil, nil
		}
		var meta node.TwigMetaData
		ok, err := z.appendTwigDeltaRun(oldNode, &meta, 1, ops, node.TwigMaxMinorPages, metrics, scratch, cfg)
		if err != nil {
			return false, page.ChildRef{}, nil, err
		}
		if !ok {
			// Batch too large for a single minor run on a clean twig -> direct apply.
			return false, page.ChildRef{}, nil, nil
		}
		nr, err := z.commitDirtyTwigPage(oldNode, newData, newPageID, &meta, 0, 0, metrics, retired, scratch, cfg)
		if err != nil {
			return false, page.ChildRef{}, nil, err
		}
		return true, nr, nil, nil
	}

	// oldNode is already dirty (has TwigMeta).
	oldMetaID := oldNode.InternalTwigMetaPageID()
	oldMetaView, err := z.loadTwigMetaWithBloom(oldMetaID)
	if err != nil {
		return false, page.ChildRef{}, nil, err
	}
	oldBloomID := oldMetaView.BloomPageID()

	// Check if leftmost key < sep[0] forces drain on this dirty twig.
	if opsEligible {
		leftSafe, lErr := checkDirtyTwigLeftmostSafe(oldNode, ops)
		if lErr != nil {
			return false, page.ChildRef{}, nil, lErr
		}
		if !leftSafe {
			opsEligible = false
		}
	}

	if !opsEligible {
		nr, sp, drainErr := z.drainDirtyTwigIntoInternal(oldNode, oldMetaID, oldMetaView, newData, newPageID, ops, ranges, maintenance, budget, metrics, retired, low, high, scratch, cfg)
		return true, nr, sp, drainErr
	}

	drainThresh := twigDrainThreshold(oldNode.Count())
	totalProjectedKeys := int(oldMetaView.TotalKeys()) + len(ops)

	// Path A: Minor blind append (0 reads!) if below drain threshold and a minor
	// slot r in {1, 2, 3} strictly above all currently occupied minor slots is free.
	if totalProjectedKeys < drainThresh {
		minorSlot := nextEmptyMinorRunSlot(oldMetaView)
		if minorSlot > 0 {
			var nextMeta node.TwigMetaData
			if err := nextMeta.LoadFromView(oldMetaView); err != nil {
				return false, page.ChildRef{}, nil, err
			}
			ok, appErr := z.appendTwigDeltaRun(oldNode, &nextMeta, minorSlot, ops, node.TwigMaxMinorPages, metrics, scratch, cfg)
			if appErr != nil {
				return false, page.ChildRef{}, nil, appErr
			}
			if ok {
				nr, cErr := z.commitDirtyTwigPage(oldNode, newData, newPageID, &nextMeta, oldMetaID, oldBloomID, metrics, retired, scratch, cfg)
				if cErr != nil {
					return false, page.ChildRef{}, nil, cErr
				}
				return true, nr, nil, nil
			}
		}

		// Path A2: Tiered minor-only fold (0 run[0] reads/rewrites, 0 base reads!)
		// Fold a contiguous suffix [fromRun..3] + ops into run[fromRun] when it
		// fits within TwigMaxMinorPages (16), avoiding quadratic rewrites of run[0].
		for _, fromRun := range [2]int{2, 1} {
			suffixPages := 0
			for r := fromRun; r < node.TwigMetaRunCount; r++ {
				suffixPages += oldMetaView.RunPages(r)
			}
			if suffixPages == 0 || suffixPages >= node.TwigMaxMinorPages {
				continue
			}
			mergedSub, subArena, subErr := z.loadAndMergeTwigRunsRange(oldMetaView, fromRun, ops, nil, metrics, scratch)
			if subErr != nil {
				return false, page.ChildRef{}, nil, subErr
			}
			_ = subArena
			var subMeta node.TwigMetaData
			if err := subMeta.LoadFromView(oldMetaView); err != nil {
				return false, page.ChildRef{}, nil, err
			}
			for r := fromRun; r < node.TwigMetaRunCount; r++ {
				subMeta.ClearRun(r)
			}
			ok, appErr := z.appendTwigDeltaRun(oldNode, &subMeta, fromRun, mergedSub, node.TwigMaxMinorPages, metrics, scratch, cfg)
			if appErr != nil {
				return false, page.ChildRef{}, nil, appErr
			}
			if ok {
				if rErr := retireTwigMetaLeafPtrsRange(oldMetaView, fromRun, cfg.rawLeaves, cfg.oldEntriesRemoved); rErr != nil {
					return false, page.ChildRef{}, nil, rErr
				}
				nr, cErr := z.commitDirtyTwigPage(oldNode, newData, newPageID, &subMeta, oldMetaID, oldBloomID, metrics, retired, scratch, cfg)
				if cErr != nil {
					return false, page.ChildRef{}, nil, cErr
				}
				return true, nr, nil, nil
			}
		}
	}

	// Load and merge run[0..3] + ops (precedence: ops > run3 > run2 > run1 > run0).
	mergedOps, mergedArena, err := z.loadAndMergeTwigRuns(oldMetaView, ops, nil, metrics, scratch)
	if err != nil {
		return false, page.ChildRef{}, nil, err
	}
	_ = mergedArena

	// Path B: Minor-to-Major Fold (0 cold base-leaf reads!) if deduplicated
	// merged key count < drainThresh and fits in <= MaxRun0Pages (132).
	if len(mergedOps) < drainThresh {
		var foldedMeta node.TwigMetaData
		ok, appErr := z.appendTwigDeltaRun(oldNode, &foldedMeta, 0, mergedOps, node.TwigMaxRun0Pages, metrics, scratch, cfg)
		if appErr != nil {
			return false, page.ChildRef{}, nil, appErr
		}
		if ok {
			// Retire all old run[0..3] leaf_vlog pointers now that new run[0] is persisted.
			if rErr := retireTwigMetaLeafPtrs(oldMetaView, cfg.rawLeaves, cfg.oldEntriesRemoved); rErr != nil {
				return false, page.ChildRef{}, nil, rErr
			}
			nr, cErr := z.commitDirtyTwigPage(oldNode, newData, newPageID, &foldedMeta, oldMetaID, oldBloomID, metrics, retired, scratch, cfg)
			if cErr != nil {
				return false, page.ChildRef{}, nil, cErr
			}
			return true, nr, nil, nil
		}
		// Fold exceeded MaxRun0Pages -> fall through to Twig Drain using mergedOps!
	}

	// Path C: Twig Drain (base + mergedOps -> clean base leaves, internalTwigDeltaFlag = 0).
	nr, sp, drainErr := z.drainDirtyTwigWithMergedOps(oldNode, oldMetaID, oldMetaView, mergedOps, nil, newData, newPageID, maintenance, budget, metrics, retired, low, high, scratch, cfg)
	return true, nr, sp, drainErr
}

// nextEmptyMinorRunSlot returns the next minor run index (1, 2, or 3) strictly
// higher than all currently occupied minor runs, or 0 if run[3] is occupied.
func nextEmptyMinorRunSlot(v node.TwigMetaView) int {
	if v.RunPages(3) > 0 {
		return 0
	}
	if v.RunPages(2) > 0 {
		return 3
	}
	if v.RunPages(1) > 0 {
		return 2
	}
	return 1
}

// loadTwigMetaWithBloom loads both the TwigMeta descriptor page and its paired
// TwigBloom page, checking z.twigMetaCache first.
func (z *Zipper) loadTwigMetaWithBloom(metaPageID uint64) (node.TwigMetaView, error) {
	if z.twigMetaCache != nil {
		if entry, ok := z.twigMetaCache.Get(metaPageID); ok {
			return node.ParseTwigMetaWithBloomView(entry.Meta[:], entry.Bloom[:])
		}
	}
	metaData, err := z.pager.Get(metaPageID)
	if err != nil {
		return node.TwigMetaView{}, fmt.Errorf("twig load meta page=%d: %w", metaPageID, err)
	}
	v, err := node.ParseTwigMetaView(metaData)
	if err != nil {
		return node.TwigMetaView{}, fmt.Errorf("twig parse meta page=%d: %w", metaPageID, err)
	}
	bloomID := v.BloomPageID()
	if bloomID == 0 {
		return node.TwigMetaView{}, fmt.Errorf("twig meta page=%d missing bloom page id: %w", metaPageID, node.ErrCorruptedNode)
	}
	bloomData, err := z.pager.Get(bloomID)
	if err != nil {
		return node.TwigMetaView{}, fmt.Errorf("twig load bloom page=%d: %w", bloomID, err)
	}
	if err := v.AttachBloom(bloomData); err != nil {
		return node.TwigMetaView{}, fmt.Errorf("twig parse bloom page=%d: %w", bloomID, err)
	}
	return v, nil
}

// commitDirtyTwigPage allocates a paired [TwigMeta, TwigBloom] 8 KiB page pair,
// encodes meta, retires oldMetaID/oldBloomID (if non-zero), updates
// z.twigMetaCache, marks cfg.twigDirtyCreated, and fast-copies oldNode into
// newData with the new TwigMeta page ID.
func (z *Zipper) commitDirtyTwigPage(
	oldNode *node.Node,
	newData []byte,
	newPageID uint64,
	meta *node.TwigMetaData,
	oldMetaID uint64,
	oldBloomID uint64,
	metrics *adaptive.Metrics,
	retired *[]uint64,
	scratch *mergeScratch,
	cfg applyRunConfig,
) (page.ChildRef, error) {
	metaPageID, err := z.allocator.Alloc(newPageID)
	if err != nil {
		return page.ChildRef{}, err
	}
	if scratch != nil && scratch.trackAttemptAllocs {
		scratch.attemptAllocs = append(scratch.attemptAllocs, metaPageID)
	}
	bloomPageID, err := z.allocator.Alloc(metaPageID)
	if err != nil {
		return page.ChildRef{}, err
	}
	if scratch != nil && scratch.trackAttemptAllocs {
		scratch.attemptAllocs = append(scratch.attemptAllocs, bloomPageID)
	}
	metaBuf, err := z.pager.GetForWrite(metaPageID)
	if err != nil {
		return page.ChildRef{}, err
	}
	bloomBuf, err := z.pager.GetForWrite(bloomPageID)
	if err != nil {
		return page.ChildRef{}, err
	}
	if err := meta.EncodeInto(metaBuf, metaPageID, bloomBuf, bloomPageID); err != nil {
		return page.ChildRef{}, err
	}
	if metrics != nil {
		metrics.IndexWriteBytes += 2 * page.PageSize
		recordZipperInternalPageWrite(metrics)
		recordZipperInternalPageWrite(metrics)
	}
	if retired != nil {
		if oldMetaID != 0 {
			*retired = append(*retired, oldMetaID)
		}
		if oldBloomID != 0 {
			*retired = append(*retired, oldBloomID)
		}
	}
	ok, err := node.CopyInternalWithTwigMeta(newData, oldNode, newPageID, metaPageID)
	if err != nil {
		return page.ChildRef{}, err
	}
	if !ok {
		return page.ChildRef{}, errors.New("zipper: unexpected CopyInternalWithTwigMeta slack failure")
	}
	if z.twigMetaCache != nil {
		if oldMetaID != 0 {
			z.twigMetaCache.Delete(oldMetaID)
		}
		z.twigMetaCache.Put(metaPageID, bloomPageID, metaBuf, bloomBuf)
	}
	if cfg.twigDirtyCreated != nil {
		cfg.twigDirtyCreated.Store(true)
	}
	return page.PageChildRef(newPageID), nil
}

type builtTwigDeltaPage struct {
	pooled     *outerLeafBuildPage
	firstChild uint16
	lastChild  uint16
}

// appendTwigDeltaRun packs sorted deduplicated entries into up to maxPages
// standard 4 KiB PageTypeLeaf pages, persists them in one batch to leaf_vlog,
// populates meta's descriptors and Bloom filter for runIdx, and records the
// new leaf_vlog pointers in cfg.rawLeaves.
//
// If entries do not fit in maxPages pages, it releases all temporary buffers
// without writing to leaf_vlog and returns (false, nil).
func (z *Zipper) appendTwigDeltaRun(
	oldNode *node.Node,
	meta *node.TwigMetaData,
	runIdx int,
	entries []batch.Entry,
	maxPages int,
	metrics *adaptive.Metrics,
	scratch *mergeScratch,
	cfg applyRunConfig,
) (bool, error) {
	if len(entries) == 0 {
		return true, nil
	}
	useRevisions := false
	for i := range entries {
		if entries[i].Revision != page.LegacyEntryRevision {
			useRevisions = true
			break
		}
	}

	built := make([]builtTwigDeltaPage, 0, min(maxPages, 8))
	releaseBuilt := func() {
		for i := range built {
			scratch.releaseOuterLeafBuildPage(built[i].pooled)
			built[i].pooled = nil
		}
	}
	defer releaseBuilt()

	var (
		curPooled  *outerLeafBuildPage
		curBuilder *node.Builder
		pageStart  int
	)
	defer func() {
		releasePooledBuilder(curBuilder)
		if curPooled != nil {
			scratch.releaseOuterLeafBuildPage(curPooled)
		}
	}()

	startPage := func(startIdx int) bool {
		if len(built) >= maxPages {
			return false
		}
		curPooled = scratch.acquireOuterLeafBuildPage()
		if curBuilder == nil {
			curBuilder = z.newPooledLeafBuilderWithEntryRevisions(curPooled.buf[:], entries[startIdx:], useRevisions)
		} else {
			curBuilder.ResetWithOptions(curPooled.buf[:], page.PageTypeLeaf, z.leafBuilderOptionsWithEntryRevisions(entries[startIdx:], useRevisions))
		}
		curBuilder.SetPageID(0)
		pageStart = startIdx
		return true
	}

	finishPage := func(endIdx int) {
		curBuilder.FinishNoNode()
		firstChild, _ := oldNode.SearchInternal(entries[pageStart].Key)
		lastChild, _ := oldNode.SearchInternal(entries[endIdx-1].Key)
		built = append(built, builtTwigDeltaPage{
			pooled:     curPooled,
			firstChild: firstChild,
			lastChild:  lastChild,
		})
		curPooled = nil
	}

	if !startPage(0) {
		return false, nil
	}

	for i := range entries {
		op := &entries[i]
		var (
			val   []byte
			flags byte
		)
		if op.Type == batch.OpDelete {
			flags = node.FlagTombstone
		} else {
			flags = node.FlagInline
			val = op.Value
		}
		err := curBuilder.AddLeafEntryWithRevision(op.Key, val, flags, page.ValuePtr{}, op.Revision)
		if err == node.ErrNodeFull {
			if curBuilder.Count() == 0 {
				// Single entry cannot fit in a 4 KiB delta page.
				return false, nil
			}
			finishPage(i)
			if !startPage(i) {
				return false, nil
			}
			if err := curBuilder.AddLeafEntryWithRevision(op.Key, val, flags, page.ValuePtr{}, op.Revision); err != nil {
				return false, nil
			}
		} else if err != nil {
			return false, err
		}
	}
	if curBuilder.Count() > 0 {
		finishPage(len(entries))
	}

	// Persist all built delta pages in one batch.
	pageSlices := make([][]byte, len(built))
	for i := range built {
		pageSlices[i] = built[i].pooled.buf[:]
	}
	refsBuf := make([]page.ChildRef, 0, len(built))
	refs, err := z.persistLeafPageBatchDataToWithConfig(pageSlices, refsBuf, metrics, cfg)
	if err != nil {
		return false, err
	}
	if len(refs) != len(built) {
		return false, fmt.Errorf("zipper: twig delta persist ref mismatch got=%d want=%d", len(refs), len(built))
	}

	meta.ClearRun(runIdx)
	meta.RunKeys[runIdx] = uint32(len(entries))
	for i := range built {
		if refs[i].Kind != page.ChildRefLeafLog {
			return false, fmt.Errorf("zipper: twig delta ref %d is not leaf-log", i)
		}
		ptr := refs[i].Log
		if err := meta.AddRunDesc(runIdx, node.TwigDeltaPageDesc{
			Ptr:        ptr,
			FirstChild: built[i].firstChild,
			LastChild:  built[i].lastChild,
		}); err != nil {
			return false, err
		}
		if err := recordRawLeafAdded(cfg.rawLeaves, ptr); err != nil {
			return false, err
		}
	}
	for i := range entries {
		meta.AddBloomHash(runIdx, node.TwigBloomHash(entries[i].Key))
	}
	return true, nil
}

func retireTwigMetaLeafPtrs(v node.TwigMetaView, rawLeaves *rawLeafEvidence, oldEntriesRemoved *uint64) error {
	return retireTwigMetaLeafPtrsRange(v, 0, rawLeaves, oldEntriesRemoved)
}

func retireTwigMetaLeafPtrsRange(v node.TwigMetaView, fromRun int, rawLeaves *rawLeafEvidence, oldEntriesRemoved *uint64) error {
	var retiredCount uint64
	for r := fromRun; r < node.TwigMetaRunCount; r++ {
		cnt := v.RunPages(r)
		for i := 0; i < cnt; i++ {
			if err := recordRawLeafRetired(rawLeaves, v.Desc(r, i).Ptr); err != nil {
				return err
			}
			retiredCount++
		}
	}
	if oldEntriesRemoved != nil && retiredCount > 0 {
		*oldEntriesRemoved += retiredCount
	}
	return nil
}

type twigLoadedRunPage struct {
	node       node.Node
	pooled     *outerLeafBuildPage
	scratch    []byte
	scratchRef bool
	lease      LeafPageViewLease
}

type twigMergeRunCursor struct {
	pages    []twigLoadedRunPage
	pageIdx  int
	entryIdx int
	valid    bool
	key      []byte
	val      []byte
	flags    byte
	rev      page.EntryRevision
}

func (c *twigMergeRunCursor) init(pages []twigLoadedRunPage) error {
	c.pages = pages
	c.pageIdx = 0
	c.entryIdx = 0
	c.valid = false
	return c.loadCurrent()
}

func (c *twigMergeRunCursor) loadCurrent() error {
	for c.pageIdx < len(c.pages) {
		n := &c.pages[c.pageIdx].node
		if c.entryIdx < int(n.Count()) {
			k, v, _, f, rev, err := n.GetLeafEntryViewWithRevision(uint16(c.entryIdx))
			if err != nil {
				return err
			}
			c.key = k
			c.val = v
			c.flags = f
			c.rev = rev
			c.valid = true
			return nil
		}
		c.pageIdx++
		c.entryIdx = 0
	}
	c.valid = false
	c.key = nil
	c.val = nil
	return nil
}

func (c *twigMergeRunCursor) next() error {
	c.entryIdx++
	return c.loadCurrent()
}

func (z *Zipper) loadAndMergeTwigRuns(
	meta node.TwigMetaView,
	ops []batch.Entry,
	ranges []batch.DeleteRange,
	metrics *adaptive.Metrics,
	scratch *mergeScratch,
) ([]batch.Entry, []byte, error) {
	return z.loadAndMergeTwigRunsRange(meta, 0, ops, ranges, metrics, scratch)
}

// loadAndMergeTwigRunsRange loads all delta pages across run[fromRun..3]
// (batch-prefetched when supported) and k-way merges them with incoming ops
// (precedence: ops > run[3] > ... > run[fromRun]). Any run entry covered by
// ranges (and not superseded by ops) is dropped.
func (z *Zipper) loadAndMergeTwigRunsRange(
	meta node.TwigMetaView,
	fromRun int,
	ops []batch.Entry,
	ranges []batch.DeleteRange,
	metrics *adaptive.Metrics,
	scratch *mergeScratch,
) ([]batch.Entry, []byte, error) {
	totalPages := 0
	var estKeys uint32
	for r := fromRun; r < node.TwigMetaRunCount; r++ {
		totalPages += meta.RunPages(r)
		estKeys += meta.RunKeys(r)
	}
	if totalPages == 0 {
		return ops, nil, nil
	}

	var runOffsets [node.TwigMetaRunCount + 1]int
	allPtrs := make([]page.LeafLogPtr, 0, totalPages)
	for r := 0; r < node.TwigMetaRunCount; r++ {
		runOffsets[r] = len(allPtrs)
		if r < fromRun {
			continue
		}
		cnt := meta.RunPages(r)
		for i := 0; i < cnt; i++ {
			allPtrs = append(allPtrs, meta.Desc(r, i).Ptr)
		}
	}
	runOffsets[node.TwigMetaRunCount] = len(allPtrs)

	loaded := make([]twigLoadedRunPage, len(allPtrs))
	releaseLoaded := func() {
		for i := range loaded {
			if loaded[i].lease != nil {
				loaded[i].lease.ReleaseLeafLogPageView()
			}
			if loaded[i].scratchRef && loaded[i].scratch != nil {
				releaseLeafPageScratch(scratch, loaded[i].scratch)
			}
			if loaded[i].pooled != nil {
				scratch.releaseOuterLeafBuildPage(loaded[i].pooled)
			}
			loaded[i] = twigLoadedRunPage{}
		}
	}
	defer releaseLoaded()

	if z.canBatchPrefetchLeafLog() && len(allPtrs) >= 2 {
		batchReader := z.leafPageReader.(LeafPageBatchReader)
		dsts := make([][]byte, len(allPtrs))
		hits := make([]bool, len(allPtrs))
		for i := range allPtrs {
			p := scratch.acquireOuterLeafBuildPage()
			loaded[i].pooled = p
			dsts[i] = p.buf[:0]
		}
		pages, _, err := batchReader.ReadLeafPagesBatchTo(allPtrs, dsts, hits)
		if err != nil {
			return nil, nil, err
		}
		if len(pages) != len(allPtrs) {
			return nil, nil, fmt.Errorf("zipper: twig batch read returned %d pages, want %d", len(pages), len(allPtrs))
		}
		for i, data := range pages {
			n, err := validateLoadedLeafLogNodeFrom("twig delta batch read", data)
			if err != nil {
				return nil, nil, err
			}
			loaded[i].node = n
		}
	} else {
		for i, ptr := range allPtrs {
			ref := page.LeafLogChildRef(ptr)
			n, _, leafScr, leafScrRef, lease, loadSrc, err := z.loadNodeRefView(ref, scratch)
			if err != nil {
				return nil, nil, err
			}
			recordZipperNodeLoad(metrics, ref, n, loadSrc)
			loaded[i] = twigLoadedRunPage{
				node:       n,
				scratch:    leafScr,
				scratchRef: leafScrRef,
				lease:      lease,
			}
		}
	}

	var cursors [node.TwigMetaRunCount]twigMergeRunCursor
	for r := 0; r < node.TwigMetaRunCount; r++ {
		if err := cursors[r].init(loaded[runOffsets[r]:runOffsets[r+1]]); err != nil {
			return nil, nil, err
		}
	}

	estEntries := int(estKeys) + len(ops)
	merged := make([]batch.Entry, 0, estEntries)
	arena := make([]byte, 0, totalPages*page.PageSize)
	cloneToArena := func(src []byte) []byte {
		if len(src) == 0 {
			return nil
		}
		start := len(arena)
		arena = append(arena, src...)
		return arena[start : start+len(src) : start+len(src)]
	}

	opIdx := 0
	for {
		// Find minimum key across sources 0..3 (runs) and 4 (ops).
		var minKey []byte
		winner := -1
		var tiedMask uint8

		for r := 0; r < node.TwigMetaRunCount; r++ {
			if !cursors[r].valid {
				continue
			}
			if winner < 0 {
				minKey = cursors[r].key
				winner = r
				tiedMask = 1 << uint(r)
			} else {
				cmp := bytes.Compare(cursors[r].key, minKey)
				if cmp < 0 {
					minKey = cursors[r].key
					winner = r
					tiedMask = 1 << uint(r)
				} else if cmp == 0 {
					// Higher run index r has higher precedence.
					winner = r
					tiedMask |= 1 << uint(r)
				}
			}
		}
		if opIdx < len(ops) {
			k := ops[opIdx].Key
			if winner < 0 {
				minKey = k
				winner = 4
				tiedMask = 1 << 4
			} else {
				cmp := bytes.Compare(k, minKey)
				if cmp < 0 {
					minKey = k
					winner = 4
					tiedMask = 1 << 4
				} else if cmp == 0 {
					// ops (source 4) always beats runs 0..3.
					winner = 4
					tiedMask |= 1 << 4
				}
			}
		}
		if winner < 0 {
			break
		}

		if winner == 4 {
			merged = append(merged, ops[opIdx])
		} else {
			c := &cursors[winner]
			if len(ranges) == 0 || !batch.DeleteRangesContainKey(ranges, c.key) {
				kCopy := cloneToArena(c.key)
				if c.flags&node.FlagTombstone != 0 {
					merged = append(merged, batch.Entry{
						Type:     batch.OpDelete,
						Key:      kCopy,
						Revision: c.rev,
					})
				} else {
					vCopy := cloneToArena(c.val)
					merged = append(merged, batch.Entry{
						Type:     batch.OpPut,
						Key:      kCopy,
						Value:    vCopy,
						Revision: c.rev,
					})
				}
			}
		}

		// Advance every source that tied at minKey.
		for r := 0; r < node.TwigMetaRunCount; r++ {
			if tiedMask&(1<<uint(r)) != 0 {
				if err := cursors[r].next(); err != nil {
					return nil, nil, err
				}
			}
		}
		if tiedMask&(1<<4) != 0 {
			opIdx++
		}
	}

	return merged, arena, nil
}

func (z *Zipper) drainDirtyTwigIntoInternal(
	oldNode *node.Node,
	oldMetaID uint64,
	oldMetaView node.TwigMetaView,
	newData []byte,
	newPageID uint64,
	ops []batch.Entry,
	ranges []batch.DeleteRange,
	maintenance bool,
	budget *maintenanceBudget,
	metrics *adaptive.Metrics,
	retired *[]uint64,
	low, high []byte,
	scratch *mergeScratch,
	cfg applyRunConfig,
) (page.ChildRef, []Split, error) {
	mergedOps, mergedArena, err := z.loadAndMergeTwigRuns(oldMetaView, ops, ranges, metrics, scratch)
	if err != nil {
		return page.ChildRef{}, nil, err
	}
	_ = mergedArena
	return z.drainDirtyTwigWithMergedOps(oldNode, oldMetaID, oldMetaView, mergedOps, ranges, newData, newPageID, maintenance, budget, metrics, retired, low, high, scratch, cfg)
}

func (z *Zipper) drainDirtyTwigWithMergedOps(
	oldNode *node.Node,
	oldMetaID uint64,
	oldMetaView node.TwigMetaView,
	mergedOps []batch.Entry,
	ranges []batch.DeleteRange,
	newData []byte,
	newPageID uint64,
	maintenance bool,
	budget *maintenanceBudget,
	metrics *adaptive.Metrics,
	retired *[]uint64,
	low, high []byte,
	scratch *mergeScratch,
	cfg applyRunConfig,
) (page.ChildRef, []Split, error) {
	// Retire old TwigMeta + TwigBloom pager pages and all old run[0..3] leaf_vlog pointers.
	if retired != nil {
		if oldMetaID != 0 {
			*retired = append(*retired, oldMetaID)
		}
		if oldBloomID := oldMetaView.BloomPageID(); oldBloomID != 0 {
			*retired = append(*retired, oldBloomID)
		}
	}
	if z.twigMetaCache != nil && oldMetaID != 0 {
		z.twigMetaCache.Delete(oldMetaID)
	}
	if err := retireTwigMetaLeafPtrs(oldMetaView, cfg.rawLeaves, cfg.oldEntriesRemoved); err != nil {
		return page.ChildRef{}, nil, err
	}

	builder := z.newPooledBuilderForType(newData, page.PageTypeInternal, mergedOps)
	defer releasePooledBuilder(builder)
	builder.SetPageID(newPageID)
	builder.SetInternalFenceBoundsBorrowed(low, high)
	// Build clean base leaves (internalTwigDeltaFlag = 0) by applying mergedOps
	// + ranges directly against oldNode's base children. Untouched base leaves
	// are copied by ChildRef with zero reads and zero rewrites.
	drainCfg := cfg
	drainCfg.maxParallelWorkers = 1
	drainCfg.workerPool = nil
	nr, splits, err := z.mergeInternal(oldNode, builder, mergedOps, ranges, maintenance, budget, metrics, retired, low, high, scratch, drainCfg)
	if errors.Is(err, errMalformedEmptyInternalKeyLocal) && !drainCfg.eagerMalformedInternalCheck {
		nr, splits, _, err = z.mergeInternalLocalRebuild(oldNode, newData, newPageID, mergedOps, ranges, maintenance, budget, metrics, retired, low, high, scratch, drainCfg)
		return nr, splits, err
	}
	if err != nil {
		return page.ChildRef{}, nil, err
	}
	builder.FinishNoNode()
	return nr, splits, nil
}

// HasAnyDirtyTwig scans internal pages reachable from rootID and reports
// whether any height-1 outer-leaf twig carries an active TwigMeta page.
// Uses the O(1) root subtree-dirty hint on clean trees.
func (z *Zipper) HasAnyDirtyTwig(rootID uint64) (bool, error) {
	if z == nil || z.pager == nil || rootID == 0 || !z.outerLeavesInValueLog {
		return false, nil
	}
	rootData, err := z.pager.Get(rootID)
	if err != nil {
		return false, err
	}
	rootNode := node.NewNodeView(rootData)
	if rootNode.Type() != page.PageTypeInternal {
		return false, nil
	}
	if !rootNode.HasTwigSubtreeDirty() {
		return false, nil
	}
	if rootNode.InternalLeafLogRefsEnabled() {
		return rootNode.HasInternalTwigMeta(), nil
	}
	stack := make([]uint64, 0, 64)
	if err := rootNode.WalkInternalChildren(&stack, nil); err != nil {
		return false, err
	}
	for len(stack) > 0 {
		pid := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		data, err := z.pager.Get(pid)
		if err != nil {
			return false, err
		}
		n := node.NewNodeView(data)
		if n.Type() != page.PageTypeInternal {
			continue
		}
		if n.IsTwigMetaPage() {
			return true, nil
		}
		if n.InternalLeafLogRefsEnabled() {
			if n.HasInternalTwigMeta() {
				return true, nil
			}
			continue
		}
		if err := n.WalkInternalChildren(&stack, nil); err != nil {
			return false, err
		}
	}
	return false, nil
}

type drainTrackingAllocator struct {
	base      PageAllocator
	allocated []uint64
}

func (a *drainTrackingAllocator) Alloc(hint uint64) (uint64, error) {
	pid, err := a.base.Alloc(hint)
	if err == nil && pid != 0 {
		a.allocated = append(a.allocated, pid)
	}
	return pid, err
}

// DrainAllTwigDeltas walks the tree rooted at rootID, draining every dirty
// height-1 twig (HasInternalTwigMeta() == true) into clean base leaves while
// leaving clean twigs and untouched base leaves untouched.
//
// Returns changed=false when rootID has zero dirty twigs.
func (z *Zipper) DrainAllTwigDeltas(ctx context.Context, rootID uint64, collectOldPointerRefs bool) (result ApplyResult, changed bool, err error) {
	result.RootID = rootID
	if z == nil || z.pager == nil || rootID == 0 || !z.outerLeavesInValueLog {
		return result, false, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	hasDirty, err := z.HasAnyDirtyTwig(rootID)
	if err != nil || !hasDirty {
		return result, false, err
	}

	tracker := &drainTrackingAllocator{base: z.allocator}
	drainZ := z.CloneWithAllocator(tracker)
	defer func() {
		if err == nil || len(tracker.allocated) == 0 {
			return
		}
		if freer, ok := z.allocator.(interface{ Free(uint64) error }); ok {
			for i := len(tracker.allocated) - 1; i >= 0; i-- {
				if freeErr := freer.Free(tracker.allocated[i]); freeErr != nil {
					err = errors.Join(err, freeErr)
				}
			}
		}
	}()

	scratch := drainZ.acquireApplyScratch()
	defer drainZ.releaseApplyScratch(scratch)

	var (
		metrics    adaptive.Metrics
		retired    []uint64
		oldPtrs    PointerRefCounts
		oldRemoved uint64
		rawLeaves  rawLeafEvidence
	)
	cfg := applyRunConfig{
		maxParallelWorkers: 1,
	}
	if collectOldPointerRefs {
		cfg.oldPointerRefs = &oldPtrs
		cfg.oldEntriesRemoved = &oldRemoved
		cfg.rawLeaves = &rawLeaves
	}

	newRootRef, splits, didChange, err := drainZ.drainTwigRecursive(ctx, page.PageChildRef(rootID), nil, nil, &metrics, &retired, scratch, cfg, 0)
	if err != nil {
		return result, false, err
	}
	if !didChange {
		return result, false, nil
	}

	var newRoot uint64
	if len(splits) > 0 {
		currentLevelNodes := make([]Split, 0, 1+len(splits))
		currentLevelNodes = append(currentLevelNodes, Split{Key: []byte{}, Ref: newRootRef})
		currentLevelNodes = append(currentLevelNodes, splits...)
		for len(currentLevelNodes) > 1 {
			var nextLevelNodes []Split
			var curBuilder *node.Builder
			var curStartKey []byte
			finishCur := func() {
				if curBuilder == nil {
					return
				}
				curBuilder.FinishNoNode()
				metrics.IndexWriteBytes += page.PageSize
				recordZipperInternalPageWrite(&metrics)
				nextLevelNodes = append(nextLevelNodes, Split{Key: curStartKey, Ref: page.PageChildRef(curBuilder.PageID())})
				releasePooledBuilder(curBuilder)
				curBuilder = nil
			}
			for _, child := range currentLevelNodes {
				if curBuilder == nil {
					allocHint := uint64(0)
					if child.Ref.Kind == page.ChildRefPage {
						allocHint = child.Ref.Page
					}
					pid, aErr := drainZ.allocator.Alloc(allocHint)
					if aErr != nil {
						return result, false, aErr
					}
					data, gErr := drainZ.pager.GetForWrite(pid)
					if gErr != nil {
						return result, false, gErr
					}
					curBuilder = drainZ.newPooledBuilderForType(data, page.PageTypeInternal, nil)
					curBuilder.SetPageID(pid)
					curStartKey = child.Key
					curBuilder.SetInternalFenceBoundsBorrowed(curStartKey, nil)
				}
				ck := child.Key
				if ck == nil {
					ck = []byte{}
				}
				addErr := curBuilder.AddInternalChildRef(ck, child.Ref)
				if addErr == node.ErrNodeFull {
					prevID := curBuilder.PageID()
					finishCur()
					pid, aErr := drainZ.allocator.Alloc(prevID)
					if aErr != nil {
						return result, false, aErr
					}
					data, gErr := drainZ.pager.GetForWrite(pid)
					if gErr != nil {
						return result, false, gErr
					}
					curBuilder = drainZ.newPooledBuilderForType(data, page.PageTypeInternal, nil)
					curBuilder.SetPageID(pid)
					curStartKey = child.Key
					curBuilder.SetInternalFenceBoundsBorrowed(curStartKey, nil)
					if err := curBuilder.AddInternalChildRef(ck, child.Ref); err != nil {
						releasePooledBuilder(curBuilder)
						return result, false, err
					}
				} else if addErr != nil {
					releasePooledBuilder(curBuilder)
					return result, false, addErr
				}
				recordZipperInternalChildRef(&metrics, child.Ref)
			}
			finishCur()
			currentLevelNodes = nextLevelNodes
		}
		newRoot, err = drainZ.ensureRootPage(currentLevelNodes[0].Key, currentLevelNodes[0].Ref, &metrics)
		if err != nil {
			return result, false, err
		}
	} else {
		newRoot, err = drainZ.ensureRootPage([]byte{}, newRootRef, &metrics)
		if err != nil {
			return result, false, err
		}
	}

	result.RootID = newRoot
	result.PendingRetiredPages = retired
	result.Metrics = metrics
	if collectOldPointerRefs {
		rawLeaves.pager, rawLeaves.input, rawLeaves.output = z.pager, rootID, newRoot
		result.rawLeaves = rawLeaves
		result.OldPointerRefs = oldPtrs
		result.OldEntriesRemoved = oldRemoved
		result.OldPointerRefsCollected = true
	}
	return result, true, nil
}

func (z *Zipper) drainTwigRecursive(
	ctx context.Context,
	ref page.ChildRef,
	low, high []byte,
	metrics *adaptive.Metrics,
	retired *[]uint64,
	scratch *mergeScratch,
	cfg applyRunConfig,
	depth int,
) (page.ChildRef, []Split, bool, error) {
	if depth > maxWriteRecursiveDepth {
		return page.ChildRef{}, nil, false, fmt.Errorf("zipper: twig drain depth exceeded %d", depth)
	}
	if err := ctx.Err(); err != nil {
		return page.ChildRef{}, nil, false, err
	}
	if ref.Kind != page.ChildRefPage || ref.Page == 0 {
		return ref, nil, false, nil
	}
	data, err := z.pager.Get(ref.Page)
	if err != nil {
		return page.ChildRef{}, nil, false, err
	}
	oldNode := node.NewNodeView(data)
	if oldNode.Type() != page.PageTypeInternal || oldNode.IsTwigMetaPage() {
		return ref, nil, false, nil
	}

	// Height-1 outer-leaf twig.
	if oldNode.InternalLeafLogRefsEnabled() {
		if !oldNode.HasInternalTwigMeta() {
			return ref, nil, false, nil
		}
		oldMetaID := oldNode.InternalTwigMetaPageID()
		metaData, err := z.pager.Get(oldMetaID)
		if err != nil {
			return page.ChildRef{}, nil, false, fmt.Errorf("twig drain load meta page=%d: %w", oldMetaID, err)
		}
		oldMetaView, err := node.ParseTwigMetaView(metaData)
		if err != nil {
			return page.ChildRef{}, nil, false, fmt.Errorf("twig drain parse meta page=%d: %w", oldMetaID, err)
		}
		newPageID, err := z.allocator.Alloc(ref.Page)
		if err != nil {
			return page.ChildRef{}, nil, false, err
		}
		newData, err := z.pager.GetForWrite(newPageID)
		if err != nil {
			return page.ChildRef{}, nil, false, err
		}
		if retired != nil {
			*retired = append(*retired, ref.Page)
		}
		nr, sp, err := z.drainDirtyTwigIntoInternal(&oldNode, oldMetaID, oldMetaView, newData, newPageID, nil, nil, false, nil, metrics, retired, low, high, scratch, cfg)
		if err != nil {
			return page.ChildRef{}, nil, false, err
		}
		metrics.IndexWriteBytes += page.PageSize
		recordZipperInternalPageWrite(metrics)
		return nr, sp, true, nil
	}

	// Upper internal node (ChildRefPage children): recurse and rebuild only if any child changed.
	count := oldNode.Count()
	type drainChild struct {
		key      []byte
		ref      page.ChildRef
		newRef   page.ChildRef
		splits   []Split
		modified bool
	}
	children := make([]drainChild, count)
	for i := uint16(0); i < count; i++ {
		k, childRef, err := oldNode.GetInternalEntryRefView(i)
		if err != nil {
			return page.ChildRef{}, nil, false, err
		}
		var kCopy []byte
		if len(k) > 0 {
			kCopy = scratch.cloneInternalKey(k)
		} else {
			kCopy = []byte{}
		}
		children[i] = drainChild{key: kCopy, ref: childRef, newRef: childRef}
	}

	anyChanged := false
	for i := range children {
		childLow := low
		if len(children[i].key) > 0 {
			childLow = tightestLowerBound(low, children[i].key)
		}
		childHigh := high
		if i+1 < len(children) && (high == nil || bytes.Compare(children[i+1].key, high) < 0) {
			childHigh = children[i+1].key
		}
		nr, sp, mod, err := z.drainTwigRecursive(ctx, children[i].ref, childLow, childHigh, metrics, retired, scratch, cfg, depth+1)
		if err != nil {
			return page.ChildRef{}, nil, false, err
		}
		if mod {
			anyChanged = true
			children[i].newRef = nr
			children[i].splits = sp
			children[i].modified = true
		}
	}
	if !anyChanged {
		return ref, nil, false, nil
	}

	newPageID, err := z.allocator.Alloc(ref.Page)
	if err != nil {
		return page.ChildRef{}, nil, false, err
	}
	newData, err := z.pager.GetForWrite(newPageID)
	if err != nil {
		return page.ChildRef{}, nil, false, err
	}
	if retired != nil {
		*retired = append(*retired, ref.Page)
	}
	builder := z.newPooledBuilderForType(newData, page.PageTypeInternal, nil)
	defer releasePooledBuilder(builder)
	builder.SetPageID(newPageID)
	builder.SetInternalFenceBoundsBorrowed(low, high)

	target := builder
	defer func() {
		if target != nil && target != builder {
			releasePooledBuilder(target)
		}
	}()
	var splits []Split
	appendEntry := func(key []byte, childRef page.ChildRef, first bool) error {
		if first && key == nil {
			key = []byte{}
		}
		err := target.AddInternalChildRef(key, childRef)
		if err == node.ErrNodeFull {
			target, err = z.createNewSplitInternal(target, builder, &splits, key, childRef, metrics, scratch)
			return err
		}
		if err == nil {
			recordZipperInternalChildRef(metrics, childRef)
		}
		return err
	}

	firstEntry := true
	for i := range children {
		if err := appendEntry(children[i].key, children[i].newRef, firstEntry); err != nil {
			return page.ChildRef{}, nil, false, err
		}
		firstEntry = false
		for _, s := range children[i].splits {
			if err := appendEntry(s.Key, s.Ref, firstEntry); err != nil {
				return page.ChildRef{}, nil, false, err
			}
			firstEntry = false
		}
	}
	if target != builder {
		target.FinishNoNode()
		metrics.IndexWriteBytes += page.PageSize
		recordZipperInternalPageWrite(metrics)
	}
	builder.FinishNoNode()
	metrics.IndexWriteBytes += page.PageSize
	recordZipperInternalPageWrite(metrics)
	return page.PageChildRef(newPageID), splits, true, nil
}
