package query

import (
	"bytes"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"treedb.dev/collections"
)

// ============================================================================
// Cheap-Predicate-First + Lazy 3-State Dict-LIKE Evaluation
// ============================================================================
//
// When a columnar fast filter combines cheap predicate(s) (integer comparisons,
// non-LIKE dictionary comparisons such as `SearchPhrase <> ''` or `col = 'x'`)
// with expensive substring dictionary `LIKE` / `NOT LIKE` predicate(s) on
// high-cardinality dictionaries (`dictLen >= lazyDictLikeMinDictLen`), eagerly
// scanning 100% of every part's dictionary wastes gigabytes of string scans on
// dictionary entries that never appear in any row surviving the cheap filter.
//
// Instead, `columnarLazyDictLikeCache` maintains a per-worker, per-part 3-state
// lookup table per LIKE predicate:
//
//   0 = untested, 1 = false, 2 = true
//
// Execution on each granule:
//   1. Evaluate all active cheap predicates first into `matched []int`.
//      If `len(matched) == 0`, return immediately with zero LIKE work.
//   2. Order active expensive dict-LIKE predicates with positive `LIKE` ahead
//      of negated `NOT LIKE` so selective positive predicates prune `matched`
//      before testing less-selective negated predicates.
//   3. For each active expensive dict-LIKE predicate:
//      - If `dictLen >= lazyDictLikeMinDictLen`, `len(matched)*4 < dictLen`,
//        and cumulative lazy tests in this part are `<= dictLen/2`:
//        test ONLY `codes[r]` for `r ∈ matched`, caching each verdict in the
//        per-part 3-state LUT so every touched dict code is tested at most
//        once per part.
//      - Otherwise (small dict, high-selectivity granule, or cumulative lazy
//        tests exceeding `dictLen/2`), seamlessly promote to eager full-dict
//        evaluation (`buildDictPredLUT`) so high-selectivity queries never
//        regress.

const (
	lazyDictLikeMinDictLen = 2048
	lazyDictLUTPoolMaxCap  = 4 << 20 // 4 MiB max pooled LUT capacity

	lazyDictStateUntested uint8 = 0
	lazyDictStateFalse    uint8 = 1
	lazyDictStateTrue     uint8 = 2
)

var (
	// Internal test/benchmark hooks (unexported).
	lazyDictLikeForceDisable   atomic.Bool
	lazyDictLikeLazyHits       atomic.Int64
	lazyDictLikeEagerFallbacks atomic.Int64
	lazyDictLikeCodesTested    atomic.Int64
)

type lazyDictLUTBuf struct {
	b []uint8
}

var lazyDictLUTPool sync.Pool

func acquireLazyDictLUT(n int, zero bool) []uint8 {
	if p := lazyDictLUTPool.Get(); p != nil {
		holder := p.(*lazyDictLUTBuf)
		if cap(holder.b) >= n {
			b := holder.b[:n]
			if zero {
				clear(b)
			}
			return b
		}
	}
	return make([]uint8, n)
}

func releaseLazyDictLUT(b []uint8) {
	if cap(b) == 0 || cap(b) > lazyDictLUTPoolMaxCap {
		return
	}
	lazyDictLUTPool.Put(&lazyDictLUTBuf{b: b[:0]})
}

// isExpensiveDictLikePred reports whether p is a dictionary LIKE / NOT LIKE /
// multi-LIKE predicate that scans dictionary string contents.
func isExpensiveDictLikePred(p *columnarFastPred) bool {
	if p.kind == colPredDictMultiLike {
		return true
	}
	if p.kind == colPredDictLike {
		return p.likeFast != likeFastMatchAll || p.caseInsensitive
	}
	return false
}

// fastFilterHasCheapAndExpensiveDictLike reports whether preds contains at
// least one cheap (non-LIKE) predicate AND at least one expensive dict-LIKE
// predicate.
func fastFilterHasCheapAndExpensiveDictLike(preds []columnarFastPred) bool {
	if len(preds) < 2 {
		return false
	}
	hasCheap := false
	hasLike := false
	for i := range preds {
		if isExpensiveDictLikePred(&preds[i]) {
			hasLike = true
		} else {
			hasCheap = true
		}
		if hasCheap && hasLike {
			return true
		}
	}
	return false
}

type lazyDictPredSlot struct {
	partIdx    int
	gen        uint64
	partID     uint64
	dictLen    int
	valid      bool
	eager      bool
	impossible bool
	evaluated  int
	lut        []uint8
	accounted  int64
}

func (s *lazyDictPredSlot) matchesPart(canCache bool, batch *collections.ProjectedColumnBatch, dLen int) bool {
	return canCache && s.valid &&
		s.partIdx == batch.PartIdx &&
		s.gen == batch.Generation &&
		s.partID == batch.PartID &&
		s.dictLen == dLen
}

// columnarLazyDictLikeCache holds per-worker, per-part cached LUTs (eager 0/1
// for cheap dict predicates and 3-state lazy or promoted eager 0/1 for
// expensive dict LIKE predicates) reused across granules of the same part.
type columnarLazyDictLikeCache struct {
	slots      []lazyDictPredSlot
	cheapLUTs  [][]uint8
	cheapOrder []int
	likeOrder  []int
	orderer    columnarConjunctOrderer
	curMem     *atomic.Int64
	peakMem    *atomic.Int64
	maxMem     int64
	budgetErr  error
}

func (c *columnarLazyDictLikeCache) setMemoryBudget(cur, peak *atomic.Int64, maxMem int64) {
	c.curMem = cur
	c.peakMem = peak
	c.maxMem = maxMem
}

func (c *columnarLazyDictLikeCache) takeBudgetErr() error {
	err := c.budgetErr
	c.budgetErr = nil
	return err
}

func (c *columnarLazyDictLikeCache) ensureSlotLUT(slot *lazyDictPredSlot, dLen int, zero bool) ([]uint8, error) {
	if cap(slot.lut) >= dLen {
		slot.lut = slot.lut[:dLen]
		if zero {
			clear(slot.lut)
		}
		return slot.lut, nil
	}
	if cap(slot.lut) > 0 {
		old := slot.lut
		for j := range c.cheapLUTs {
			if len(c.cheapLUTs[j]) > 0 && &c.cheapLUTs[j][0] == &old[0] {
				c.cheapLUTs[j] = nil
			}
		}
		slot.lut = nil
		releaseLazyDictLUT(old)
	}
	if slot.accounted > 0 && c.curMem != nil {
		c.curMem.Add(-slot.accounted)
		slot.accounted = 0
	}
	need := int64(dLen)
	if c.maxMem > 0 && c.curMem != nil && !tryReserveAtomicMem(c.curMem, c.peakMem, need, c.maxMem) {
		return nil, ErrMemoryLimitExceeded
	}
	b := acquireLazyDictLUT(dLen, zero)
	if c.maxMem > 0 && c.curMem != nil {
		if extra := int64(cap(b)) - need; extra > 0 {
			if !tryReserveAtomicMem(c.curMem, c.peakMem, extra, c.maxMem) {
				releaseLazyDictLUT(b)
				b = make([]uint8, dLen)
			}
		}
		slot.accounted = int64(cap(b))
	}
	slot.lut = b
	return b, nil
}

func (c *columnarLazyDictLikeCache) setAdaptiveReorder(enabled bool) {
	c.orderer.setEnabled(enabled)
}

func (c *columnarLazyDictLikeCache) reset() {
	for i := range c.slots {
		c.slots[i].valid = false
		c.slots[i].eager = false
		c.slots[i].impossible = false
		c.slots[i].evaluated = 0
		c.slots[i].dictLen = 0
	}
	c.orderer.reset()
}

func (c *columnarLazyDictLikeCache) release() {
	clear(c.cheapLUTs)
	c.cheapLUTs = c.cheapLUTs[:0]
	c.cheapOrder = c.cheapOrder[:0]
	c.likeOrder = c.likeOrder[:0]
	for i := range c.slots {
		acc := c.slots[i].accounted
		old := c.slots[i].lut
		c.slots[i] = lazyDictPredSlot{}
		if cap(old) > 0 {
			releaseLazyDictLUT(old)
		}
		if acc > 0 && c.curMem != nil {
			c.curMem.Add(-acc)
		}
	}
	c.slots = c.slots[:0]
	c.budgetErr = nil
	c.orderer.release()
}

// seedCachedLUTs copies PREWHERE-built per-predicate dictionary LUTs (mapped
// through preToFull when non-nil; otherwise indexed 1:1 with preds) into
// c.slots when part identity and dictionary length match, leaving unevaluated
// predicates lazy.
func (c *columnarLazyDictLikeCache) seedCachedLUTs(
	batch *collections.ProjectedColumnBatch,
	preds []columnarFastPred,
	cachedLUTs [][]uint8,
	preToFull []int,
) {
	if len(cachedLUTs) == 0 || (batch.Generation == 0 && batch.PartID == 0) {
		return
	}
	if len(preToFull) > 0 && len(preToFull) != len(cachedLUTs) {
		return
	}
	if len(preToFull) == 0 && len(cachedLUTs) != len(preds) {
		return
	}
	c.ensurePredCapacity(len(preds))
	for k, lut := range cachedLUTs {
		fullIdx := k
		if len(preToFull) > 0 {
			fullIdx = preToFull[k]
		}
		if fullIdx < 0 || fullIdx >= len(preds) {
			continue
		}
		if len(lut) == 0 || !isExpensiveDictLikePred(&preds[fullIdx]) || preds[fullIdx].slotIdx < 0 || preds[fullIdx].slotIdx >= len(batch.Columns) {
			continue
		}
		dLen := dictColumnLen(&batch.Columns[preds[fullIdx].slotIdx])
		if len(lut) != dLen {
			continue
		}
		slot := &c.slots[fullIdx]
		if slot.valid && slot.eager && slot.gen == batch.Generation && slot.partID == batch.PartID && slot.partIdx == batch.PartIdx && slot.dictLen == dLen {
			continue
		}
		dst, err := c.ensureSlotLUT(slot, dLen, false)
		if err != nil {
			// Leave slot unseeded so evalFilter propagates the budget error cleanly.
			continue
		}
		copy(dst, lut)
		slot.partIdx = batch.PartIdx
		slot.gen = batch.Generation
		slot.partID = batch.PartID
		slot.dictLen = dLen
		slot.valid = true
		slot.eager = true
		slot.impossible = false
		slot.evaluated = dLen
	}
}

func (c *columnarLazyDictLikeCache) ensurePredCapacity(n int) {
	if len(c.slots) < n {
		next := make([]lazyDictPredSlot, n)
		copy(next, c.slots)
		c.slots = next
	}
	if cap(c.cheapLUTs) < n {
		c.cheapLUTs = make([][]uint8, n)
	} else {
		c.cheapLUTs = c.cheapLUTs[:n]
	}
}

// evalPartDictLikePrefilter evaluates positive dict-LIKE predicates at the
// scanner's dictionary stage, caching built SIMD LUTs in c.slots so surviving
// parts reuse them without rescanning DictArena. Returns false to prune a
// zero-hit part before row-code or payload decoding while keeping negated
// NOT LIKE predicates lazy.
func (c *columnarLazyDictLikeCache) evalPartDictLikePrefilter(
	colNames []string,
	preFilterCols []string,
	preds []columnarFastPred,
	gen, partID uint64,
	partIdx int,
	lookup func(colName string) (collections.ProjectedColumnSlice, bool),
) bool {
	canCache := gen != 0 || partID != 0
	c.ensurePredCapacity(len(preds))
	for i := range preds {
		p := &preds[i]
		if !isExpensiveDictLikePred(p) || p.negated {
			continue
		}
		if p.slotIdx < 0 || p.slotIdx >= len(colNames) {
			continue
		}
		colName := colNames[p.slotIdx]
		skipForPreFilter := false
		for _, pc := range preFilterCols {
			if pc == colName {
				skipForPreFilter = true
				break
			}
		}
		if skipForPreFilter {
			continue
		}
		col, ok := lookup(colName)
		if !ok {
			continue
		}
		dLen := dictColumnLen(&col)
		if dLen == 0 {
			return false
		}
		slot := &c.slots[i]
		if canCache && slot.valid && slot.eager && slot.gen == gen && slot.partID == partID && slot.partIdx == partIdx && slot.dictLen == dLen {
			if slot.impossible {
				return false
			}
			continue
		}
		lut, err := c.ensureSlotLUT(slot, dLen, false)
		if err != nil {
			// Fail open: do not prune part; evalFilter will propagate ErrMemoryLimitExceeded.
			return true
		}
		hits := buildDictPredLUTWithBudget(&col, p, lut, c.curMem, c.maxMem)
		slot.partIdx = partIdx
		slot.gen = gen
		slot.partID = partID
		slot.dictLen = dLen
		slot.valid = canCache
		slot.eager = true
		slot.impossible = hits == 0
		slot.evaluated = dLen
		if hits == 0 {
			return false
		}
	}
	return true
}

// granuleMatchesCachedDictLike checks whether any visible non-null row in col
// matches every prebuilt eager positive dict-LIKE LUT cached in c.slots for
// col.Name on (gen, partID, partIdx). Returns true when no cached LUT applies
// so unevaluated or nullable/missing-safe fallbacks remain sound.
func (c *columnarLazyDictLikeCache) granuleMatchesCachedDictLike(
	colNames []string,
	preds []columnarFastPred,
	gen, partID uint64,
	partIdx int,
	col *collections.ProjectedColumnSlice,
	visible []bool,
) bool {
	if col == nil || (gen == 0 && partID == 0) {
		return true
	}
	dLen := dictColumnLen(col)
	if dLen == 0 {
		return true
	}
	nRows := len(col.DictCodesU32)
	useU32 := nRows > 0
	if !useU32 {
		nRows = len(col.DictCodes)
	}
	if nRows == 0 {
		return true
	}
	nullable := col.Valid != nil || col.Missing != nil
	for i := range preds {
		if i >= len(c.slots) {
			break
		}
		p := &preds[i]
		if !isExpensiveDictLikePred(p) || p.negated || p.slotIdx < 0 || p.slotIdx >= len(colNames) || colNames[p.slotIdx] != col.Name {
			continue
		}
		slot := &c.slots[i]
		if !slot.valid || !slot.eager || slot.gen != gen || slot.partID != partID || slot.partIdx != partIdx || slot.dictLen != dLen || len(slot.lut) != dLen {
			continue
		}
		if slot.impossible {
			return false
		}
		lut := slot.lut
		matched := false
		if useU32 {
			codes := col.DictCodesU32
			uDLen := uint32(dLen)
			for r := 0; r < nRows; r++ {
				if (visible != nil && r < len(visible) && !visible[r]) || (nullable && columnarRowIsNullOrMissing(col, r)) {
					continue
				}
				if code := codes[r]; code < uDLen && lut[code] != 0 {
					matched = true
					break
				}
			}
		} else {
			codes := col.DictCodes
			uDLen := uint64(dLen)
			for r := 0; r < nRows; r++ {
				if (visible != nil && r < len(visible) && !visible[r]) || (nullable && columnarRowIsNullOrMissing(col, r)) {
					continue
				}
				if code := codes[r]; uint64(code) < uDLen && lut[code] != 0 {
					matched = true
					break
				}
			}
		}
		if !matched {
			return false
		}
	}
	return true
}

// evalFilter evaluates preds on batch using cheap-predicate-first filtering and
// per-part 3-state lazy dict-LIKE evaluation on surviving rows. Returns
// (matched, true) on success, or (nil, false) when batch fails fast-filter
// validation so the caller can fall back to general expression evaluation.
func (c *columnarLazyDictLikeCache) evalFilter(
	batch *collections.ProjectedColumnBatch,
	preds []columnarFastPred,
	dstRows []int,
	semantics NullSemantics,
) ([]int, bool) {
	c.budgetErr = nil
	if batch.Rows == 0 {
		return dstRows[:0], true
	}
	if !validateDictFilterBatch(batch, preds, semantics) {
		return nil, false
	}

	c.ensurePredCapacity(len(preds))
	c.cheapOrder = c.cheapOrder[:0]
	c.likeOrder = c.likeOrder[:0]

	hasZoneMask := batch.AlwaysTrueZoneMask != 0 || len(batch.AlwaysTrueZonePreds) > 0
	for i := range preds {
		p := &preds[i]
		if hasZoneMask && fastPredAlwaysTrue(batch, p, semantics) {
			continue
		}
		col := &batch.Columns[p.slotIdx]
		if isLightDictEmptyPred(col, p) {
			if p.kind == colPredDictEq && col.DictEmptyCode < 0 {
				return dstRows[:0], true
			}
			if p.kind == colPredDictNeq && col.DictEmptyCode < 0 && col.Valid == nil && col.Missing == nil {
				continue
			}
		}
		if isExpensiveDictLikePred(p) {
			c.likeOrder = append(c.likeOrder, i)
		} else {
			c.cheapOrder = append(c.cheapOrder, i)
		}
	}

	if len(c.cheapOrder) == 0 && len(c.likeOrder) == 0 {
		return fillAllVisibleRowIndices(batch, dstRows), true
	}

	reorderEnabled := c.orderer.isEnabled()
	if reorderEnabled {
		c.orderer.ensurePreds(len(preds))
	}
	sampleCheap := reorderEnabled && len(c.cheapOrder) > 1 && c.orderer.shouldSample()
	sampleLike := reorderEnabled && len(c.likeOrder) > 1 && c.orderer.shouldSample()

	canCachePart := batch.Generation != 0 || batch.PartID != 0

	// If zone maps proved all cheap predicates always-true on this granule,
	// evaluate the remaining LIKE predicates eagerly (still reusing per-part LUTs).
	if len(c.cheapOrder) == 0 {
		for _, pi := range c.likeOrder {
			p := &preds[pi]
			col := &batch.Columns[p.slotIdx]
			dLen := dictColumnLen(col)
			if dLen == 0 {
				return dstRows[:0], true
			}
			slot := &c.slots[pi]
			if !slot.matchesPart(canCachePart, batch, dLen) || !slot.eager {
				lut, err := c.ensureSlotLUT(slot, dLen, false)
				if err != nil {
					c.budgetErr = err
					return nil, false
				}
				hits := buildDictPredLUTWithBudget(col, p, lut, c.curMem, c.maxMem)
				slot.partIdx = batch.PartIdx
				slot.gen = batch.Generation
				slot.partID = batch.PartID
				slot.dictLen = dLen
				slot.valid = canCachePart
				slot.eager = true
				slot.impossible = hits == 0
				slot.evaluated = dLen
				lazyDictLikeEagerFallbacks.Add(1)
			}
			if slot.impossible {
				return dstRows[:0], true
			}
			c.cheapLUTs[pi] = slot.lut
		}
		if reorderEnabled && c.orderer.likeReordered {
			c.orderer.applyOrder(c.likeOrder)
		}
		if sampleLike {
			matched := c.evalOrderSampled(batch, preds, c.likeOrder, dstRows[:0])
			c.orderer.finishGranule(nil, c.likeOrder)
			return matched, true
		}
		return evalColumnarDictFilterMaskWithLUTs(batch, preds, c.cheapLUTs, c.likeOrder, dstRows[:0]), true
	}

	// Step 1: Build/reuse eager LUTs for cheap dictionary predicates and select
	// the most selective cheap predicate first (until Hellerstein reordering
	// takes over after checkpoint 0).
	bestCheapDictPos := -1
	bestCheapDictRatio := 2.0
	for oi, pi := range c.cheapOrder {
		p := &preds[pi]
		if !isDictPredKind(p.kind) {
			continue
		}
		col := &batch.Columns[p.slotIdx]
		if isLightDictEmptyPred(col, p) {
			c.cheapLUTs[pi] = nil
			continue
		}
		dLen := dictColumnLen(col)
		if dLen == 0 {
			return dstRows[:0], true
		}
		slot := &c.slots[pi]
		if !slot.matchesPart(canCachePart, batch, dLen) || !slot.eager {
			lut, err := c.ensureSlotLUT(slot, dLen, false)
			if err != nil {
				c.budgetErr = err
				return nil, false
			}
			hits := buildDictPredLUTWithBudget(col, p, lut, c.curMem, c.maxMem)
			slot.partIdx = batch.PartIdx
			slot.gen = batch.Generation
			slot.partID = batch.PartID
			slot.dictLen = dLen
			slot.valid = canCachePart
			slot.eager = true
			slot.impossible = hits == 0
			slot.evaluated = hits
		}
		if slot.impossible {
			return dstRows[:0], true
		}
		c.cheapLUTs[pi] = slot.lut
		if len(c.cheapOrder) > 1 {
			ratio := float64(slot.evaluated) / float64(dLen)
			if ratio < bestCheapDictRatio {
				bestCheapDictRatio = ratio
				bestCheapDictPos = oi
			}
		}
	}
	if len(c.cheapOrder) > 1 {
		if reorderEnabled && c.orderer.cheapReordered {
			c.orderer.applyOrder(c.cheapOrder)
		} else if bestCheapDictPos > 0 {
			if isDictPredKind(preds[c.cheapOrder[0]].kind) || bestCheapDictRatio <= 0.25 {
				c.cheapOrder[0], c.cheapOrder[bestCheapDictPos] = c.cheapOrder[bestCheapDictPos], c.cheapOrder[0]
			}
		}
	}

	// Evaluate all cheap predicates first into matched.
	var matched []int
	if sampleCheap {
		matched = c.evalOrderSampled(batch, preds, c.cheapOrder, dstRows[:0])
	} else {
		matched = evalColumnarDictFilterMaskWithLUTs(batch, preds, c.cheapLUTs, c.cheapOrder, dstRows[:0])
	}
	if len(matched) == 0 || len(c.likeOrder) == 0 {
		if sampleCheap || sampleLike {
			c.orderer.finishGranule(c.cheapOrder, nil)
		}
		return matched, true
	}

	// Step 2: Order expensive dict-LIKE predicates within likeOrder. Before
	// Hellerstein checkpoint 0, keep positive LIKE ahead of negated NOT LIKE so
	// selective positive predicates prune `matched` first (e.g., Q22:
	// `Title LIKE '%Google%'` before `URL NOT LIKE '%.google.%'`). After
	// checkpoint 0, apply the checkpointed Hellerstein order strictly within
	// likeOrder (never hoisting dict-LIKE ahead of cheap predicates).
	if len(c.likeOrder) > 1 {
		if reorderEnabled && c.orderer.likeReordered {
			c.orderer.applyOrder(c.likeOrder)
		} else {
			pos := 0
			for i := 0; i < len(c.likeOrder); i++ {
				if !preds[c.likeOrder[i]].negated {
					if i != pos {
						c.likeOrder[pos], c.likeOrder[i] = c.likeOrder[i], c.likeOrder[pos]
					}
					pos++
				}
			}
		}
	}

	// Step 3: Refine `matched` in-place through each expensive dict-LIKE
	// predicate using per-part 3-state lazy evaluation with seamless eager
	// fallback.
	for _, pi := range c.likeOrder {
		if len(matched) == 0 {
			break
		}
		var seen int
		var t0 time.Time
		if sampleLike {
			seen = len(matched)
			t0 = time.Now()
		}
		p := &preds[pi]
		col := &batch.Columns[p.slotIdx]
		dLen := dictColumnLen(col)
		if dLen == 0 {
			matched = matched[:0]
			if sampleLike {
				c.orderer.record(pi, seen, 0, time.Since(t0).Nanoseconds())
			}
			break
		}
		slot := &c.slots[pi]
		samePart := slot.matchesPart(canCachePart, batch, dLen)

		if samePart && slot.eager {
			if slot.impossible {
				matched = matched[:0]
				if sampleLike {
					c.orderer.record(pi, seen, 0, time.Since(t0).Nanoseconds())
				}
				break
			}
			matched = filterMatchedByEagerDictLUT(col, slot.lut, matched)
			if sampleLike {
				c.orderer.record(pi, seen, len(matched), time.Since(t0).Nanoseconds())
			}
			continue
		}

		// Decide whether to stay/start in lazy 3-state mode or use/promote to
		// eager full-dict evaluation.
		wantLazy := dLen >= lazyDictLikeMinDictLen && len(matched)*4 < dLen
		if samePart && slot.evaluated > dLen/2 {
			wantLazy = false
		}

		if !wantLazy {
			lut, err := c.ensureSlotLUT(slot, dLen, false)
			if err != nil {
				c.budgetErr = err
				return nil, false
			}
			hits := buildDictPredLUTWithBudget(col, p, lut, c.curMem, c.maxMem)
			slot.partIdx = batch.PartIdx
			slot.gen = batch.Generation
			slot.partID = batch.PartID
			slot.dictLen = dLen
			slot.valid = canCachePart
			slot.eager = true
			slot.impossible = hits == 0
			slot.evaluated = dLen
			lazyDictLikeEagerFallbacks.Add(1)
			if hits == 0 {
				matched = matched[:0]
				if sampleLike {
					c.orderer.record(pi, seen, 0, time.Since(t0).Nanoseconds())
				}
				break
			}
			matched = filterMatchedByEagerDictLUT(col, lut, matched)
			if sampleLike {
				c.orderer.record(pi, seen, len(matched), time.Since(t0).Nanoseconds())
			}
			continue
		}

		var lut []uint8
		if !samePart {
			var err error
			lut, err = c.ensureSlotLUT(slot, dLen, true)
			if err != nil {
				c.budgetErr = err
				return nil, false
			}
			slot.partIdx = batch.PartIdx
			slot.gen = batch.Generation
			slot.partID = batch.PartID
			slot.dictLen = dLen
			slot.valid = canCachePart
			slot.eager = false
			slot.impossible = false
			slot.evaluated = 0
		} else {
			lut = slot.lut
		}

		var newlyTested int
		matched, newlyTested = filterMatchedByLazyDictLike(col, p, lut, matched)
		slot.evaluated += newlyTested
		lazyDictLikeLazyHits.Add(1)
		if newlyTested > 0 {
			lazyDictLikeCodesTested.Add(int64(newlyTested))
		}
		if sampleLike {
			c.orderer.record(pi, seen, len(matched), time.Since(t0).Nanoseconds())
		}
	}

	if sampleCheap || sampleLike {
		c.orderer.finishGranule(c.cheapOrder, c.likeOrder)
	}
	return matched, true
}

// evalOrderSampled evaluates each conjunct in order sequentially while
// recording per-conjunct (seenRows, keptRows, costNs) into c.orderer. Only
// called during the first adaptiveConjunctSampleGranules granules per worker.
func (c *columnarLazyDictLikeCache) evalOrderSampled(
	batch *collections.ProjectedColumnBatch,
	preds []columnarFastPred,
	order []int,
	dstRows []int,
) []int {
	if len(order) == 0 {
		return dstRows[:0]
	}
	seen0 := batch.Rows
	if batch.Visible != nil {
		seen0 = int(columnarBatchVisibleRows(batch))
	}
	single := [1]int{order[0]}
	t0 := time.Now()
	matched := evalColumnarDictFilterMaskWithLUTs(batch, preds, c.cheapLUTs, single[:], dstRows[:0])
	c.orderer.record(order[0], seen0, len(matched), time.Since(t0).Nanoseconds())

	for oi := 1; oi < len(order) && len(matched) > 0; oi++ {
		pi := order[oi]
		seen := len(matched)
		t := time.Now()
		matched = refineMatchedByFastPred(batch, &preds[pi], c.cheapLUTs[pi], matched)
		c.orderer.record(pi, seen, len(matched), time.Since(t).Nanoseconds())
	}
	return matched
}

// refineMatchedByFastPred mirrors the refinement loop of
// evalColumnarDictFilterMaskWithLUTs for a single predicate so per-conjunct
// cost/selectivity sampling during the first 8 granules preserves identical
// three-valued NULL/missing semantics and inner-loop performance.
func refineMatchedByFastPred(
	batch *collections.ProjectedColumnBatch,
	p *columnarFastPred,
	lut []uint8,
	out []int,
) []int {
	n := batch.Rows
	col := &batch.Columns[p.slotIdx]
	nullable := col.Valid != nil || col.Missing != nil
	w := 0
	switch p.kind {
	case colPredIsNull, colPredIsNotNull:
		isNotNull := p.kind == colPredIsNotNull
		if columnarColumnHasNoNulls(col, n) {
			if isNotNull {
				w = len(out)
			}
			break
		}
		fullCheck := columnarColumnNeedsFullNullCheck(col, n)
		for _, r := range out {
			if columnarNullPredRowMatches(col, r, isNotNull, fullCheck) {
				out[w] = r
				w++
			}
		}
	case colPredIntEq:
		v, vals := p.intVal, col.Int64s
		for _, r := range out {
			if (!nullable || !columnarRowIsNullOrMissing(col, r)) && vals[r] == v {
				out[w] = r
				w++
			}
		}
	case colPredIntNeq:
		v, vals := p.intVal, col.Int64s
		for _, r := range out {
			if (!nullable || !columnarRowIsNullOrMissing(col, r)) && vals[r] != v {
				out[w] = r
				w++
			}
		}
	case colPredIntLt:
		v, vals := p.intVal, col.Int64s
		for _, r := range out {
			if (!nullable || !columnarRowIsNullOrMissing(col, r)) && vals[r] < v {
				out[w] = r
				w++
			}
		}
	case colPredIntLte:
		v, vals := p.intVal, col.Int64s
		for _, r := range out {
			if (!nullable || !columnarRowIsNullOrMissing(col, r)) && vals[r] <= v {
				out[w] = r
				w++
			}
		}
	case colPredIntGt:
		v, vals := p.intVal, col.Int64s
		for _, r := range out {
			if (!nullable || !columnarRowIsNullOrMissing(col, r)) && vals[r] > v {
				out[w] = r
				w++
			}
		}
	case colPredIntGte:
		v, vals := p.intVal, col.Int64s
		for _, r := range out {
			if (!nullable || !columnarRowIsNullOrMissing(col, r)) && vals[r] >= v {
				out[w] = r
				w++
			}
		}
	case colPredIntIn:
		set, neg, vals := p.intSet, p.negated, col.Int64s
		for _, r := range out {
			if nullable && columnarRowIsNullOrMissing(col, r) {
				continue
			}
			_, ok := set[vals[r]]
			if ok != neg {
				out[w] = r
				w++
			}
		}
	case colPredDictLike, colPredDictMultiLike, colPredDictEq, colPredDictNeq, colPredDictLt, colPredDictLte, colPredDictGt, colPredDictGte, colPredDictIn:
		if lut == nil && isLightDictEmptyPred(col, p) {
			isEq := p.kind == colPredDictEq
			if codesU32 := col.DictCodesU32; len(codesU32) > 0 {
				w = evalDictEmptyPredRefine(codesU32, col, isEq, nullable, out)
			} else {
				w = evalDictEmptyPredRefine(col.DictCodes, col, isEq, nullable, out)
			}
			break
		}
		if codesU32 := col.DictCodesU32; len(codesU32) > 0 {
			w = evalDictPredRefine(codesU32, col, lut, nullable, out)
		} else {
			w = evalDictPredRefine(col.DictCodes, col, lut, nullable, out)
		}
	}
	return out[:w]
}

func filterMatchedByEagerDictLUT(col *collections.ProjectedColumnSlice, lut []uint8, matched []int) []int {
	uLutLen := uint64(len(lut))
	nullable := col.Valid != nil || col.Missing != nil
	w := 0
	if codesU32 := col.DictCodesU32; len(codesU32) > 0 {
		uLutLen32 := uint32(len(lut))
		if !nullable {
			for _, r := range matched {
				c := codesU32[r]
				if c < uLutLen32 && lut[c] != 0 {
					matched[w] = r
					w++
				}
			}
		} else {
			for _, r := range matched {
				if columnarRowIsNullOrMissing(col, r) {
					continue
				}
				c := codesU32[r]
				if c < uLutLen32 && lut[c] != 0 {
					matched[w] = r
					w++
				}
			}
		}
		return matched[:w]
	}
	codes := col.DictCodes
	if !nullable {
		for _, r := range matched {
			c := codes[r]
			if uint64(c) < uLutLen && lut[c] != 0 {
				matched[w] = r
				w++
			}
		}
	} else {
		for _, r := range matched {
			if columnarRowIsNullOrMissing(col, r) {
				continue
			}
			c := codes[r]
			if uint64(c) < uLutLen && lut[c] != 0 {
				matched[w] = r
				w++
			}
		}
	}
	return matched[:w]
}

// filterMatchedByLazyDictLike filters `matched` in-place against dict LIKE or
// MultiLike predicate p, caching per-code verdicts in the 3-state LUT
// (0=untested, 1=false, 2=true). Returns the compacted `matched` slice and the
// count of newly evaluated dictionary entries.
func filterMatchedByLazyDictLike(
	col *collections.ProjectedColumnSlice,
	p *columnarFastPred,
	lut []uint8,
	matched []int,
) ([]int, int) {
	if codesU32 := col.DictCodesU32; len(codesU32) > 0 {
		return filterMatchedByLazyDictLikeU32(col, codesU32, p, lut, matched)
	}
	codes := col.DictCodes
	dLen := len(lut)
	uLen := uint64(dLen)
	nullable := col.Valid != nil || col.Missing != nil
	w := 0
	tested := 0

	// Hottest fast path: contiguous DictArena+DictOffsets with case-sensitive
	// substring LIKE '%needle%' or NOT LIKE '%needle%' on non-nullable column.
	if p.kind == colPredDictLike && !p.caseInsensitive && p.likeFast == likeFastContains && len(col.DictOffsets) == dLen+1 {
		arena := col.DictArena
		offs := col.DictOffsets
		needle := p.likeNeedle
		neg := p.negated
		if !nullable {
			for _, r := range matched {
				c := codes[r]
				if uint64(c) >= uLen {
					continue
				}
				st := lut[c]
				if st == lazyDictStateUntested {
					m := bytes.Contains(arena[offs[c]:offs[c+1]], needle)
					if neg {
						m = !m
					}
					tested++
					if m {
						lut[c] = lazyDictStateTrue
						matched[w] = r
						w++
					} else {
						lut[c] = lazyDictStateFalse
					}
				} else if st == lazyDictStateTrue {
					matched[w] = r
					w++
				}
			}
			return matched[:w], tested
		}
		for _, r := range matched {
			if columnarRowIsNullOrMissing(col, r) {
				continue
			}
			c := codes[r]
			if uint64(c) >= uLen {
				continue
			}
			st := lut[c]
			if st == lazyDictStateUntested {
				m := bytes.Contains(arena[offs[c]:offs[c+1]], needle)
				if neg {
					m = !m
				}
				tested++
				if m {
					lut[c] = lazyDictStateTrue
					matched[w] = r
					w++
				} else {
					lut[c] = lazyDictStateFalse
				}
			} else if st == lazyDictStateTrue {
				matched[w] = r
				w++
			}
		}
		return matched[:w], tested
	}

	// General lazy path: supports DictOffsets, DictBytes, Dict ([]string),
	// ILIKE, general LIKE patterns, prefix/suffix/exact, and colPredDictMultiLike.
	hasOffsets := len(col.DictOffsets) == dLen+1
	hasDictBytes := col.DictBytes != nil
	arena := col.DictArena
	offs := col.DictOffsets
	dictBytes := col.DictBytes
	dictStrs := col.Dict

	for _, r := range matched {
		if nullable && columnarRowIsNullOrMissing(col, r) {
			continue
		}
		c := codes[r]
		if uint64(c) >= uLen {
			continue
		}
		st := lut[c]
		if st == lazyDictStateUntested {
			var b []byte
			if hasOffsets {
				b = arena[offs[c]:offs[c+1]]
			} else if hasDictBytes {
				b = dictBytes[c]
			} else {
				s := dictStrs[c]
				if len(s) > 0 {
					b = unsafe.Slice(unsafe.StringData(s), len(s))
				}
			}
			var m bool
			if p.kind == colPredDictMultiLike {
				if p.ac != nil && len(p.ac.nodes) > 0 {
					nodes := p.ac.nodes
					state := int32(0)
					m = nodes[0].match
					for i := 0; i < len(b) && !m; i++ {
						state = nodes[state].next[b[i]]
						if nodes[state].match {
							m = true
						}
					}
				} else {
					for _, needle := range p.acNeedles {
						if bytes.Contains(b, needle) {
							m = true
							break
						}
					}
				}
				if p.negated {
					m = !m
				}
			} else {
				m = evalDictLikeEntry(b, p)
			}
			tested++
			if m {
				lut[c] = lazyDictStateTrue
				matched[w] = r
				w++
			} else {
				lut[c] = lazyDictStateFalse
			}
		} else if st == lazyDictStateTrue {
			matched[w] = r
			w++
		}
	}
	return matched[:w], tested
}

func filterMatchedByLazyDictLikeU32(
	col *collections.ProjectedColumnSlice,
	codes []uint32,
	p *columnarFastPred,
	lut []uint8,
	matched []int,
) ([]int, int) {
	dLen := len(lut)
	uLen := uint32(dLen)
	nullable := col.Valid != nil || col.Missing != nil
	w := 0
	tested := 0

	if p.kind == colPredDictLike && !p.caseInsensitive && p.likeFast == likeFastContains && len(col.DictOffsets) == dLen+1 {
		arena := col.DictArena
		offs := col.DictOffsets
		needle := p.likeNeedle
		neg := p.negated
		if !nullable {
			for _, r := range matched {
				c := codes[r]
				if c >= uLen {
					continue
				}
				st := lut[c]
				if st == lazyDictStateUntested {
					m := bytes.Contains(arena[offs[c]:offs[c+1]], needle)
					if neg {
						m = !m
					}
					tested++
					if m {
						lut[c] = lazyDictStateTrue
						matched[w] = r
						w++
					} else {
						lut[c] = lazyDictStateFalse
					}
				} else if st == lazyDictStateTrue {
					matched[w] = r
					w++
				}
			}
			return matched[:w], tested
		}
		for _, r := range matched {
			if columnarRowIsNullOrMissing(col, r) {
				continue
			}
			c := codes[r]
			if c >= uLen {
				continue
			}
			st := lut[c]
			if st == lazyDictStateUntested {
				m := bytes.Contains(arena[offs[c]:offs[c+1]], needle)
				if neg {
					m = !m
				}
				tested++
				if m {
					lut[c] = lazyDictStateTrue
					matched[w] = r
					w++
				} else {
					lut[c] = lazyDictStateFalse
				}
			} else if st == lazyDictStateTrue {
				matched[w] = r
				w++
			}
		}
		return matched[:w], tested
	}

	hasOffsets := len(col.DictOffsets) == dLen+1
	hasDictBytes := col.DictBytes != nil
	arena := col.DictArena
	offs := col.DictOffsets
	dictBytes := col.DictBytes
	dictStrs := col.Dict

	for _, r := range matched {
		if nullable && columnarRowIsNullOrMissing(col, r) {
			continue
		}
		c := codes[r]
		if c >= uLen {
			continue
		}
		st := lut[c]
		if st == lazyDictStateUntested {
			var b []byte
			if hasOffsets {
				b = arena[offs[c]:offs[c+1]]
			} else if hasDictBytes {
				b = dictBytes[c]
			} else {
				s := dictStrs[c]
				if len(s) > 0 {
					b = unsafe.Slice(unsafe.StringData(s), len(s))
				}
			}
			var m bool
			if p.kind == colPredDictMultiLike {
				if p.ac != nil && len(p.ac.nodes) > 0 {
					nodes := p.ac.nodes
					state := int32(0)
					m = nodes[0].match
					for i := 0; i < len(b) && !m; i++ {
						state = nodes[state].next[b[i]]
						if nodes[state].match {
							m = true
						}
					}
				} else {
					for _, needle := range p.acNeedles {
						if bytes.Contains(b, needle) {
							m = true
							break
						}
					}
				}
				if p.negated {
					m = !m
				}
			} else {
				m = evalDictLikeEntry(b, p)
			}
			tested++
			if m {
				lut[c] = lazyDictStateTrue
				matched[w] = r
				w++
			} else {
				lut[c] = lazyDictStateFalse
			}
		} else if st == lazyDictStateTrue {
			matched[w] = r
			w++
		}
	}
	return matched[:w], tested
}
