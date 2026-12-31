package query

import (
	"bytes"
	"math/bits"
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
	lazyDictLikeMinDictLen     = 2048
	lazyDictLikeSIMDPromoteDiv = 8 // 12.5%: promote contiguous SIMD-eligible LIKE before scalar probes exceed full SIMD scan cost
	lazyDictLUTPoolMinShift    = 12
	lazyDictLUTPoolMinCap      = 1 << lazyDictLUTPoolMinShift // 4 KiB
	lazyDictLUTPoolMaxShift    = 22
	lazyDictLUTPoolMaxCap      = 1 << lazyDictLUTPoolMaxShift // 4 MiB max pooled LUT capacity
	lazyDictLUTPoolBuckets     = lazyDictLUTPoolMaxShift - lazyDictLUTPoolMinShift + 1

	lazyDictStateUntested uint8 = 0
	lazyDictStateFalse    uint8 = 1
	lazyDictStateTrue     uint8 = 2
)

var (
	// Internal test/benchmark hooks (unexported).
	lazyDictLikeForceDisable       atomic.Bool
	lazyDictLikePromoteDivOverride atomic.Int64 // 0 => default (lazyDictLikeSIMDPromoteDiv for SIMD, 2 for non-SIMD)
	lazyDictLikeLazyHits           atomic.Int64
	lazyDictLikeEagerFallbacks     atomic.Int64
	lazyDictLikeCodesTested        atomic.Int64
)

type lazyDictLUTBuf struct {
	b []uint8
}

var lazyDictLUTPools [lazyDictLUTPoolBuckets]sync.Pool

func lazyDictLUTBucketIndex(n int) (idx int, bucketCap int) {
	if n <= 0 || n > lazyDictLUTPoolMaxCap {
		return -1, n
	}
	if n <= lazyDictLUTPoolMinCap {
		return 0, lazyDictLUTPoolMinCap
	}
	shift := bits.Len(uint(n - 1))
	return shift - lazyDictLUTPoolMinShift, 1 << shift
}

func acquireLazyDictLUTBuf(n int, zero bool) *lazyDictLUTBuf {
	idx, bucketCap := lazyDictLUTBucketIndex(n)
	if idx >= 0 {
		if p := lazyDictLUTPools[idx].Get(); p != nil {
			holder := p.(*lazyDictLUTBuf)
			if cap(holder.b) >= n {
				b := holder.b[:n]
				if zero {
					clear(b)
				}
				holder.b = b
				return holder
			}
		}
		return &lazyDictLUTBuf{b: make([]uint8, n, bucketCap)}
	}
	return &lazyDictLUTBuf{b: make([]uint8, n)}
}

func releaseLazyDictLUTBuf(holder *lazyDictLUTBuf) {
	if holder == nil {
		return
	}
	c := cap(holder.b)
	if c < lazyDictLUTPoolMinCap || c > lazyDictLUTPoolMaxCap || c&(c-1) != 0 {
		return
	}
	idx := bits.TrailingZeros(uint(c)) - lazyDictLUTPoolMinShift
	if idx < 0 || idx >= lazyDictLUTPoolBuckets {
		return
	}
	holder.b = holder.b[:0]
	lazyDictLUTPools[idx].Put(holder)
}

// resolveSortedDictEmptyCode returns the exact dictionary code of "" (-1 if ""
// is absent) in O(1) for sorted dictionaries without allocating or scanning a
// full-dictionary LUT. Returns (0, false) if col is unsorted, lacks dict codes
// for rows, has invalid offsets, or contains duplicate "" entries.
func resolveSortedDictEmptyCode(col *collections.ProjectedColumnSlice, rows int) (int32, bool) {
	if col == nil || col.Kind != collections.ProjectedColumnString {
		return 0, false
	}
	if col.HasDictEmptyCode {
		return col.DictEmptyCode, true
	}
	if !col.DictSorted {
		return 0, false
	}
	if rows > 0 && len(col.DictCodesU32) != rows && len(col.DictCodes) != rows {
		return 0, false
	}
	dLen := dictColumnLen(col)
	if dLen <= 0 {
		return 0, false
	}
	switch {
	case len(col.DictOffsets) == dLen+1:
		o0, o1 := col.DictOffsets[0], col.DictOffsets[1]
		if o0 > o1 || int(o1) > len(col.DictArena) {
			return 0, false
		}
		if o1-o0 > 0 {
			return -1, true
		}
		if dLen == 1 {
			return 0, true
		}
		o2 := col.DictOffsets[2]
		if o1 > o2 || int(o2) > len(col.DictArena) {
			return 0, false
		}
		if o2-o1 > 0 {
			return 0, true
		}
		return 0, false
	case col.DictBytes != nil:
		if len(col.DictBytes[0]) > 0 {
			return -1, true
		}
		if dLen == 1 || len(col.DictBytes[1]) > 0 {
			return 0, true
		}
		return 0, false
	case col.Dict != nil:
		if len(col.Dict[0]) > 0 {
			return -1, true
		}
		if dLen == 1 || len(col.Dict[1]) > 0 {
			return 0, true
		}
		return 0, false
	default:
		return 0, false
	}
}

// enrichBatchSortedDictEmptyCodes returns batch unchanged when no active
// col = ” / col <> ” predicate needs sorted-dict O(1) emptyCode metadata;
// otherwise reuses caller-owned scratch (*colBuf, batchBuf) to return a
// shallow copy with HasDictEmptyCode and DictEmptyCode populated so downstream
// LUT builders and evaluators skip allocating and scanning full-dictionary
// LUTs with zero per-granule heap allocations and without mutating batch.
func enrichBatchSortedDictEmptyCodes(
	batch *collections.ProjectedColumnBatch,
	preds []columnarFastPred,
	colBuf *[]collections.ProjectedColumnSlice,
	batchBuf *collections.ProjectedColumnBatch,
) *collections.ProjectedColumnBatch {
	if batch == nil || len(preds) == 0 || len(batch.Columns) == 0 {
		return batch
	}
	var dstCols []collections.ProjectedColumnSlice
	for i := range preds {
		p := &preds[i]
		if !isDictEmptyFilterPred(p) || p.slotIdx < 0 || p.slotIdx >= len(batch.Columns) {
			continue
		}
		col := &batch.Columns[p.slotIdx]
		if col.HasDictEmptyCode || !col.DictSorted {
			continue
		}
		ec, ok := resolveSortedDictEmptyCode(col, batch.Rows)
		if !ok {
			continue
		}
		if dstCols == nil {
			n := len(batch.Columns)
			if cap(*colBuf) < n {
				*colBuf = make([]collections.ProjectedColumnSlice, n)
			} else {
				*colBuf = (*colBuf)[:n]
			}
			dstCols = *colBuf
			copy(dstCols, batch.Columns)
		}
		dstCols[p.slotIdx].HasDictEmptyCode = true
		dstCols[p.slotIdx].DictEmptyCode = ec
	}
	if dstCols == nil {
		return batch
	}
	*batchBuf = *batch
	batchBuf.Columns = dstCols
	return batchBuf
}

// sampleMatchedDistinctDictCodes estimates code diversity across matched rows
// by probing up to 16 evenly-spaced positions in O(1) with zero allocations.
func sampleMatchedDistinctDictCodes(col *collections.ProjectedColumnSlice, matched []int) int {
	const maxSamples = 16
	n := len(matched)
	if n == 0 {
		return 0
	}
	var seen [maxSamples]uint64
	distinct := 0
	if codesU32 := col.DictCodesU32; len(codesU32) > 0 {
		for i := 0; i < maxSamples; i++ {
			idx := (i * n) / maxSamples
			if idx >= n {
				break
			}
			c := uint64(codesU32[matched[idx]])
			dup := false
			for j := 0; j < distinct; j++ {
				if seen[j] == c {
					dup = true
					break
				}
			}
			if !dup {
				seen[distinct] = c
				distinct++
			}
		}
		return distinct
	}
	codes := col.DictCodes
	if len(codes) == 0 {
		return 0
	}
	for i := 0; i < maxSamples; i++ {
		idx := (i * n) / maxSamples
		if idx >= n {
			break
		}
		c := uint64(codes[matched[idx]])
		dup := false
		for j := 0; j < distinct; j++ {
			if seen[j] == c {
				dup = true
				break
			}
		}
		if !dup {
			seen[distinct] = c
			distinct++
		}
	}
	return distinct
}

// isSIMDEagerDictLikePred reports whether eager buildDictPredLUTWithBudget
// uses contiguous-arena SIMD scanning (evalDictContainsContiguous or
// vectorized evalDictMultiLikeContiguous) for (col, p).
func isSIMDEagerDictLikePred(col *collections.ProjectedColumnSlice, p *columnarFastPred, dLen int) bool {
	if len(col.DictOffsets) != dLen+1 {
		return false
	}
	if p.kind == colPredDictMultiLike {
		// evalDictMultiLikeContiguous uses scalar Aho-Corasick when ac != nil
		// and len(acNeedles) >= 16; keep that branch on the non-SIMD path so
		// lazy verdicts are preserved via in-place promotion.
		return len(p.acNeedles) < 16 || p.ac == nil
	}
	if p.kind == colPredDictLike && !p.caseInsensitive {
		return p.likeFast == likeFastContains || dictLikeBytePrefilterSound(col, p)
	}
	return false
}

// promoteLazyDictLUTInPlace finishes a partially-populated 3-state lazy LUT
// (0=untested, 1=false, 2=true) in-place into an eager 0/1 LUT without
// re-evaluating already-tested entries. Used for non-SIMD predicates so prior
// lazy work is never discarded on promotion.
func promoteLazyDictLUTInPlace(col *collections.ProjectedColumnSlice, p *columnarFastPred, lut []uint8) int {
	dLen := len(lut)
	hasOffsets := len(col.DictOffsets) == dLen+1
	hasDictBytes := col.DictBytes != nil
	arena := col.DictArena
	offs := col.DictOffsets
	dictBytes := col.DictBytes
	dictStrs := col.Dict
	hits := 0
	for code := 0; code < dLen; code++ {
		switch lut[code] {
		case lazyDictStateTrue:
			lut[code] = 1
			hits++
		case lazyDictStateFalse:
			lut[code] = 0
		default:
			var b []byte
			if hasOffsets {
				b = arena[offs[code]:offs[code+1]]
			} else if hasDictBytes {
				b = dictBytes[code]
			} else {
				s := dictStrs[code]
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
			if m {
				lut[code] = 1
				hits++
			} else {
				lut[code] = 0
			}
		}
	}
	return hits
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
	lutBuf     *lazyDictLUTBuf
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
	slots       []lazyDictPredSlot
	cheapLUTs   [][]uint8
	cheapOrder  []int
	likeOrder   []int
	sortedCols  []collections.ProjectedColumnSlice
	sortedBatch collections.ProjectedColumnBatch
	orderer     columnarConjunctOrderer
	curMem      *atomic.Int64
	peakMem     *atomic.Int64
	maxMem      int64
	budgetErr   error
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

func (c *columnarLazyDictLikeCache) reclaimSlotLUTPadding(exclude *lazyDictPredSlot) {
	if c.curMem == nil {
		return
	}
	for i := range c.slots {
		s := &c.slots[i]
		if s == exclude || s.accounted <= 0 {
			continue
		}
		inCheapLUTs := false
		if len(s.lut) > 0 {
			for j := range c.cheapLUTs {
				if len(c.cheapLUTs[j]) > 0 && &c.cheapLUTs[j][0] == &s.lut[0] {
					inCheapLUTs = true
					break
				}
			}
		}
		if len(s.lut) == 0 || (!s.valid && !inCheapLUTs) {
			oldBuf := s.lutBuf
			s.lut = nil
			s.lutBuf = nil
			releaseLazyDictLUTBuf(oldBuf)
			c.curMem.Add(-s.accounted)
			s.accounted = 0
			continue
		}
		exact := int64(len(s.lut))
		if s.accounted <= exact {
			continue
		}
		if c.maxMem > 0 && !tryReserveAtomicMem(c.curMem, c.peakMem, exact, c.maxMem) {
			continue
		}
		old := s.lut
		oldBuf := s.lutBuf
		trimmed := make([]uint8, len(old))
		copy(trimmed, old)
		if inCheapLUTs {
			for j := range c.cheapLUTs {
				if len(c.cheapLUTs[j]) > 0 && &c.cheapLUTs[j][0] == &old[0] {
					c.cheapLUTs[j] = trimmed
				}
			}
		}
		oldAccounted := s.accounted
		s.lut = trimmed
		s.lutBuf = nil
		releaseLazyDictLUTBuf(oldBuf)
		if c.maxMem > 0 {
			c.curMem.Add(-oldAccounted)
		} else {
			c.curMem.Add(-(oldAccounted - exact))
		}
		s.accounted = exact
	}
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
		oldBuf := slot.lutBuf
		for j := range c.cheapLUTs {
			if len(c.cheapLUTs[j]) > 0 && &c.cheapLUTs[j][0] == &old[0] {
				c.cheapLUTs[j] = nil
			}
		}
		slot.lut = nil
		slot.lutBuf = nil
		releaseLazyDictLUTBuf(oldBuf)
	}
	if slot.accounted > 0 && c.curMem != nil {
		c.curMem.Add(-slot.accounted)
		slot.accounted = 0
	}
	need := int64(dLen)
	if c.maxMem > 0 && c.curMem != nil && !tryReserveAtomicMem(c.curMem, c.peakMem, need, c.maxMem) {
		c.reclaimSlotLUTPadding(slot)
		if !tryReserveAtomicMem(c.curMem, c.peakMem, need, c.maxMem) {
			return nil, ErrMemoryLimitExceeded
		}
	}
	var holder *lazyDictLUTBuf
	if c.maxMem > 0 && c.curMem != nil {
		idx, bucketCap := lazyDictLUTBucketIndex(dLen)
		if idx >= 0 {
			extra := int64(bucketCap) - need
			headroom := c.maxMem - c.curMem.Load()
			if extra <= 0 || (headroom >= int64(bucketCap)*2 && tryReserveAtomicMem(c.curMem, c.peakMem, extra, c.maxMem)) {
				holder = acquireLazyDictLUTBuf(dLen, zero)
			} else {
				holder = &lazyDictLUTBuf{b: make([]uint8, dLen)}
			}
		} else {
			holder = &lazyDictLUTBuf{b: make([]uint8, dLen)}
		}
		slot.accounted = int64(cap(holder.b))
	} else {
		holder = acquireLazyDictLUTBuf(dLen, zero)
	}
	slot.lutBuf = holder
	slot.lut = holder.b
	return holder.b, nil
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
	clear(c.sortedCols)
	c.sortedCols = c.sortedCols[:0]
	c.sortedBatch = collections.ProjectedColumnBatch{}
	for i := range c.slots {
		acc := c.slots[i].accounted
		oldBuf := c.slots[i].lutBuf
		c.slots[i] = lazyDictPredSlot{}
		if oldBuf != nil {
			releaseLazyDictLUTBuf(oldBuf)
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
	if cap(c.slots) < n {
		next := make([]lazyDictPredSlot, n)
		copy(next, c.slots)
		c.slots = next
	} else if len(c.slots) < n {
		prev := len(c.slots)
		c.slots = c.slots[:n]
		clear(c.slots[prev:])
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
	batch = enrichBatchSortedDictEmptyCodes(batch, preds, &c.sortedCols, &c.sortedBatch)
	if !validateDictFilterBatch(batch, preds, semantics) {
		return nil, false
	}

	c.ensurePredCapacity(len(preds))
	clear(c.cheapLUTs)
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
		// eager full-dict evaluation. When eager evaluation uses contiguous
		// AVX2/NEON SIMD (evalDictContainsContiguous / evalDictMultiLikeContiguous),
		// linear SIMD scanning of DictArena costs ~10x less per entry than
		// random scalar bytes.Contains probes:
		//  - On multi-granule high-cardinality parts (dLen >= batch.Rows*2 and
		//    batch.Rows >= 1024), if granule-level cheap-filter selectivity is
		//    already >= 1/promoteDiv (default 12.5%, e.g. ClickBench Q22's ~13%
		//    SearchPhrase <> ''), promote immediately to SIMD on Granule 0 so
		//    zero scalar probes are wasted before promotion.
		//  - Otherwise stay lazy for sparse/single-granule batches (< 25% of
		//    dLen) and promote once cumulative lazy tests exceed dLen/promoteDiv
		//    (12.5% instead of 50%).
		// For non-SIMD predicates, preserve prior lazy verdicts via in-place
		// promotion so already-evaluated codes are never rescanned.
		simdEager := isSIMDEagerDictLikePred(col, p, dLen)
		promoteDiv := 2
		checkMultiGranuleSel := false
		if simdEager {
			if ov := int(lazyDictLikePromoteDivOverride.Load()); ov > 0 {
				promoteDiv = ov
				checkMultiGranuleSel = ov > 2
			} else {
				promoteDiv = lazyDictLikeSIMDPromoteDiv
				checkMultiGranuleSel = true
			}
		}
		wantLazy := dLen >= lazyDictLikeMinDictLen && len(matched)*4 < dLen
		if wantLazy && checkMultiGranuleSel && batch.Rows >= 1024 && dLen >= batch.Rows*2 && len(matched)*promoteDiv >= batch.Rows {
			// Verify survivors span diverse dictionary codes before promoting;
			// skewed granules (e.g. all survivors sharing 1 code) stay lazy.
			distinctSamples := sampleMatchedDistinctDictCodes(col, matched)
			if len(matched)*distinctSamples*promoteDiv >= batch.Rows*16 {
				wantLazy = false
			}
		}
		if samePart && slot.evaluated > dLen/promoteDiv {
			wantLazy = false
		}

		if !wantLazy {
			var lut []uint8
			var hits int
			if !simdEager && samePart && !slot.eager && slot.evaluated > 0 && len(slot.lut) == dLen {
				lut = slot.lut
				hits = promoteLazyDictLUTInPlace(col, p, lut)
			} else {
				var err error
				lut, err = c.ensureSlotLUT(slot, dLen, false)
				if err != nil {
					c.budgetErr = err
					return nil, false
				}
				hits = buildDictPredLUTWithBudget(col, p, lut, c.curMem, c.maxMem)
			}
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
		if dLen > 0 {
			_ = lut[dLen-1]
			_ = offs[dLen]
		}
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
		if dLen > 0 {
			_ = lut[dLen-1]
			_ = offs[dLen]
		}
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
