package query

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"treedb.dev/collections"
)

// columnarLateTopNMaxK caps Offset+Limit for 2-phase pure-columnar
// late-materialized Top-N execution so Phase 2 targeted row fetches remain
// strictly bounded and granule-selective.
const columnarLateTopNMaxK = 4096

// dictStringTopKDisableW14 is a test/benchmark-only toggle that reverts
// tryExecColumnarDictStringTopK to its pre-W14 behavior (ZeroCopyGranules,
// no per-part candidate cache, and full LUT allocation for single col <> lit)
// for BEFORE/AFTER A/B microbenchmarks and parity checks.
var dictStringTopKDisableW14 atomic.Bool

// dictStringTopKDisableSortedDict is a test/benchmark-only toggle that disables
// the W14B DictSorted binary-search cutoff narrowing, sorted single-neq
// exclusion, and extreme-window first-part bound establishment in
// tryExecColumnarDictStringTopK for BEFORE/AFTER A/B microbenchmarks and parity
// checks.
var dictStringTopKDisableSortedDict atomic.Bool

// lateTopNOrderFirstDisable is a test/benchmark-only toggle that disables the
// W14 order-key-first TopKBound prefilter + lazy per-row LIKE evaluation in
// execColumnarLateTopN for BEFORE/AFTER A/B microbenchmarks and parity checks.
var lateTopNOrderFirstDisable atomic.Bool

// lateTopNProgressiveSeedDisable is a test/benchmark-only toggle that disables
// W15A-2 progressive order-key-first Top-K seeding and SeedTopKBound in
// execColumnarLateTopN for BEFORE/AFTER A/B microbenchmarks and parity checks.
var lateTopNProgressiveSeedDisable atomic.Bool

// lateTopNWave2Disable is a test/benchmark-only toggle that disables Wave-2
// Late Top-N optimizations (EmptyOnly 2-phase planning + order-first EmptyOnly
// trigger, DictSorted integer cutoffCode binary search + flat progressive
// seeding, pooled lazy dict memos, lazy per-worker state, and in-place heap
// key/id reuse) for BEFORE/AFTER A/B microbenchmarks and parity checks.
var lateTopNWave2Disable atomic.Bool

const (
	topKLazyDictMemoSize       = 1024 // power of 2
	topKLazyDictMemoMask       = topKLazyDictMemoSize - 1
	topKLazyMaxSurviving       = 4096
	topKLazyMaxPartMisses      = 4096
	topKProgressiveMinDictLen  = 2048
	topKProgressiveStage2Width = 1024
)

type topKSeedIntCand struct {
	val int64
	row int32
}

type topKProgressiveSeedScratch struct {
	intHeap  []topKSeedIntCand
	heapRows []int
	visited  []uint64
}

type topKLazyDictMemoEntry struct {
	stamp uint32
	code  int32
	res   uint8 // 1 = false, 2 = true
}

var topKLazyDictMemoPool = sync.Pool{
	New: func() any {
		return new([topKLazyDictMemoSize]topKLazyDictMemoEntry)
	},
}

// topKLazyDictPredMemo is a tiny L1-resident direct-mapped memo table for
// lazy per-row dictionary predicate evaluation on surviving Top-K rows.
type topKLazyDictPredMemo struct {
	partIdx int
	gen     uint64
	partID  uint64
	dictLen int
	stamp   uint32
	misses  int
	buf     *[topKLazyDictMemoSize]topKLazyDictMemoEntry
	entries []topKLazyDictMemoEntry
}

func (m *topKLazyDictPredMemo) release() {
	if m.buf != nil {
		clear(m.buf[:])
		topKLazyDictMemoPool.Put(m.buf)
		m.buf = nil
		m.entries = nil
	} else if m.entries != nil {
		m.entries = nil
	}
	m.stamp = 0
	m.misses = 0
}

func releaseTopKLazyDictMemos(memos []topKLazyDictPredMemo) {
	for i := range memos {
		memos[i].release()
	}
}

func (m *topKLazyDictPredMemo) resetIfNeeded(batch *collections.ProjectedColumnBatch, dictLen int) {
	if m.partIdx == batch.PartIdx && m.gen == batch.Generation && m.partID == batch.PartID && m.dictLen == dictLen && m.stamp != 0 {
		return
	}
	m.partIdx = batch.PartIdx
	m.gen = batch.Generation
	m.partID = batch.PartID
	m.dictLen = dictLen
	m.misses = 0
	m.stamp++
	if m.stamp == 0 {
		m.stamp = 1
		clear(m.entries)
	}
}

func (m *topKLazyDictPredMemo) eval(
	batch *collections.ProjectedColumnBatch,
	col *collections.ProjectedColumnSlice,
	p *columnarFastPred,
	code int64,
	dictLen int,
) bool {
	if code < 0 || int(code) >= dictLen {
		return false
	}
	if code > math.MaxInt32 {
		return matchDictPredBytes(dictColumnBytesAt(col, int(code)), p)
	}
	m.resetIfNeeded(batch, dictLen)
	if len(m.entries) == 0 {
		if !lateTopNWave2Disable.Load() {
			m.buf = topKLazyDictMemoPool.Get().(*[topKLazyDictMemoSize]topKLazyDictMemoEntry)
			m.entries = m.buf[:]
		} else {
			m.entries = make([]topKLazyDictMemoEntry, topKLazyDictMemoSize)
		}
	}
	c32 := int32(code)
	slot := (uint32(c32) * 2654435761) & topKLazyDictMemoMask
	e := &m.entries[slot]
	if e.stamp == m.stamp && e.code == c32 {
		return e.res == 2
	}
	matched := matchDictPredBytes(dictColumnBytesAt(col, int(code)), p)
	e.stamp = m.stamp
	e.code = c32
	if matched {
		e.res = 2
	} else {
		e.res = 1
	}
	m.misses++
	return matched
}

func matchIntPredVal(v int64, p *columnarFastPred) bool {
	switch p.kind {
	case colPredIntEq:
		return v == p.intVal
	case colPredIntNeq:
		return v != p.intVal
	case colPredIntLt:
		return v < p.intVal
	case colPredIntLte:
		return v <= p.intVal
	case colPredIntGt:
		return v > p.intVal
	case colPredIntGte:
		return v >= p.intVal
	case colPredIntIn:
		_, ok := p.intSet[v]
		return ok != p.negated
	default:
		return false
	}
}

func matchDictPredBytes(b []byte, p *columnarFastPred) bool {
	switch p.kind {
	case colPredDictEq:
		return bytes.Equal(b, p.strVal)
	case colPredDictNeq:
		return !bytes.Equal(b, p.strVal)
	case colPredDictLt:
		return bytes.Compare(b, p.strVal) < 0
	case colPredDictLte:
		return bytes.Compare(b, p.strVal) <= 0
	case colPredDictGt:
		return bytes.Compare(b, p.strVal) > 0
	case colPredDictGte:
		return bytes.Compare(b, p.strVal) >= 0
	case colPredDictIn:
		_, m := p.strSet[string(b)]
		if p.negated {
			return !m
		}
		return m
	case colPredDictMultiLike:
		var m bool
		for _, needle := range p.acNeedles {
			if bytes.Contains(b, needle) {
				m = true
				break
			}
		}
		if p.negated {
			return !m
		}
		return m
	case colPredDictLike:
		return evalDictLikeEntry(b, p)
	default:
		return false
	}
}

func fastFilterHasExpensiveDictLikeOnOtherCol(
	phase1Cols []string,
	preds []columnarFastPred,
	topKBoundSlot int,
	topKBoundCol string,
) bool {
	hasOtherDictLike := false
	for i := range preds {
		p := &preds[i]
		// If a selective int64 equality / positive IN or null predicate
		// co-exists with LIKE, prefer standard filter-first PREWHERE so
		// conjunctions that match 0 rows in a granule still prune before
		// decoding payload columns and null predicates use the null-aware path.
		if p.kind == colPredIntEq || (p.kind == colPredIntIn && !p.negated) || isNullPredKind(p.kind) {
			return false
		}
		if p.kind == colPredDictLike {
			// Exact/prefix/match-all LIKE patterns are cheap or zone-friendly;
			// keep them on the filter-first path and trigger order-key-first
			// prefiltering only for substring/suffix/general/case-insensitive LIKE.
			if !p.caseInsensitive && (p.likeFast == likeFastExact || p.likeFast == likeFastPrefix || p.likeFast == likeFastMatchAll) {
				continue
			}
		} else if p.kind != colPredDictMultiLike {
			continue
		}
		if p.slotIdx < 0 || p.slotIdx >= len(phase1Cols) {
			continue
		}
		if p.slotIdx != topKBoundSlot && phase1Cols[p.slotIdx] != topKBoundCol {
			hasOtherDictLike = true
		}
	}
	return hasOtherDictLike
}

func fastFilterHasLightEmptyDictOnOtherCol(
	phase1Cols []string,
	preds []columnarFastPred,
	dictReqs map[string]collections.ProjectedDictRequirement,
	topKBoundSlot int,
	topKBoundCol string,
) bool {
	if len(dictReqs) == 0 {
		return false
	}
	hasOtherEmptyDict := false
	for i := range preds {
		p := &preds[i]
		// Preserve filter-first PREWHERE when a selective int64 equality /
		// positive IN or null predicate co-exists with empty-string filtering.
		if p.kind == colPredIntEq || (p.kind == colPredIntIn && !p.negated) || isNullPredKind(p.kind) {
			return false
		}
		if !isDictEmptyFilterPred(p) {
			continue
		}
		if p.slotIdx < 0 || p.slotIdx >= len(phase1Cols) {
			continue
		}
		colName := phase1Cols[p.slotIdx]
		if p.slotIdx != topKBoundSlot && colName != topKBoundCol {
			if req, ok := dictReqs[colName]; ok &&
				(req == collections.ProjectedDictEmptyOnly || req == collections.ProjectedDictLengthsOnly) {
				hasOtherEmptyDict = true
			}
		}
	}
	return hasOtherEmptyDict
}

func isValidSortedFlatDict(col *collections.ProjectedColumnSlice, dictLen int) bool {
	return col != nil && col.DictSorted && dictLen > 0 &&
		len(col.DictOffsets) == dictLen+1 &&
		uint64(col.DictOffsets[dictLen]) <= uint64(len(col.DictArena))
}

// sortedDictCutoffCode returns the boundary dictionary code for strCutoff on a
// lexicographically sorted flat dictionary:
//   - ASC (!desc): returns ub = first code with dict[code] > strCutoff;
//     valid codes < ub survive (<= strCutoff), valid codes >= ub are strictly worse.
//   - DESC (desc): returns lb = first code with dict[code] >= strCutoff;
//     valid codes >= lb survive (>= strCutoff), valid codes < lb are strictly worse.
func sortedDictCutoffCode(arena []byte, offsets []uint32, dictLen int, strCutoff string, desc bool) int64 {
	if desc {
		return int64(sortedDictLowerBoundString(arena, offsets, dictLen, strCutoff))
	}
	return int64(sortedDictUpperBoundString(arena, offsets, dictLen, strCutoff))
}

type topKOrderFirstWorkerState struct {
	valid           bool
	partIdx         int
	gen             uint64
	partID          uint64
	rows            int
	hasPhysFirst    bool
	physFirst       int
	usedBound       bool
	preIntEvaluated bool
	survivingRows   []int
	activePreInt    []int

	cutoffValid   bool
	cutoffPartIdx int
	cutoffGen     uint64
	cutoffPartID  uint64
	cutoffDictLen int
	cutoffStr     string
	cutoffCode    int64
}

// topKOrderFirstPreFilter implements order-key-first granule prefiltering for
// execColumnarLateTopN when phase1FastFilter contains an expensive dictionary
// substring predicate (LIKE / multi-LIKE) or an EmptyOnly dictionary predicate
// on a column other than topKBoundCol. Only topKBoundCol (plus any cheap int64
// filter columns) is placed in PreFilterColumns so granules failing the active
// Top-K cutoff skip decoding the payload column's dictionary and codes completely.
type topKOrderFirstPreFilter struct {
	preCols     []string
	preIntPreds []columnarFastPred
	topKBound   *collections.ColumnTopKBound
	desc        bool
	nullsLast   bool
	isString    bool
	semantics   NullSemantics
	workers     []topKOrderFirstWorkerState
	lazyWorkers []*topKOrderFirstWorkerState
}

func (pf *topKOrderFirstPreFilter) workerState(workerID int, create bool) *topKOrderFirstWorkerState {
	if pf == nil || workerID < 0 {
		return nil
	}
	if len(pf.lazyWorkers) > 0 {
		if workerID >= len(pf.lazyWorkers) {
			return nil
		}
		ws := pf.lazyWorkers[workerID]
		if ws == nil && create {
			ws = &topKOrderFirstWorkerState{}
			pf.lazyWorkers[workerID] = ws
		}
		return ws
	}
	if workerID >= len(pf.workers) {
		return nil
	}
	return &pf.workers[workerID]
}

func buildTopKOrderFirstPreFilter(
	phase1Cols []string,
	phase1FastFilter []columnarFastPred,
	topKBound *collections.ColumnTopKBound,
	topKBoundCol string,
	topKBoundSlot int,
	desc bool,
	nullsLast bool,
	isString bool,
	semantics NullSemantics,
	workers int,
) *topKOrderFirstPreFilter {
	if topKBound == nil || topKBoundCol == "" || topKBoundSlot < 0 || topKBoundSlot >= len(phase1Cols) {
		return nil
	}
	preCols := make([]string, 1, 1+len(phase1FastFilter))
	preCols[0] = topKBoundCol
	colToPreIdx := make(map[string]int, 1+len(phase1FastFilter))
	colToPreIdx[topKBoundCol] = 0

	var preIntPreds []columnarFastPred
	for i := range phase1FastFilter {
		p := phase1FastFilter[i]
		if isNullPredKind(p.kind) {
			return nil
		}
		if isDictPredKind(p.kind) {
			continue
		}
		if p.slotIdx < 0 || p.slotIdx >= len(phase1Cols) {
			return nil
		}
		colName := phase1Cols[p.slotIdx]
		preIdx, exists := colToPreIdx[colName]
		if !exists {
			preIdx = len(preCols)
			colToPreIdx[colName] = preIdx
			preCols = append(preCols, colName)
		}
		p.slotIdx = preIdx
		preIntPreds = append(preIntPreds, p)
	}

	// Ensure at least one Phase-1 column remains in payload so PreFilterColumns
	// actually defers decoding the expensive LIKE column.
	hasPayload := false
	for _, colName := range phase1Cols {
		if _, inPre := colToPreIdx[colName]; !inPre {
			hasPayload = true
			break
		}
	}
	if !hasPayload {
		return nil
	}
	if workers < 1 {
		workers = 1
	}
	pf := &topKOrderFirstPreFilter{
		preCols:     preCols,
		preIntPreds: preIntPreds,
		topKBound:   topKBound,
		desc:        desc,
		nullsLast:   nullsLast,
		isString:    isString,
		semantics:   semantics,
	}
	if lateTopNWave2Disable.Load() {
		pf.workers = make([]topKOrderFirstWorkerState, workers)
	} else {
		pf.lazyWorkers = make([]*topKOrderFirstWorkerState, workers)
	}
	return pf
}

func (pf *topKOrderFirstPreFilter) preFilterColumns() []string {
	if pf == nil {
		return nil
	}
	return pf.preCols
}

func (pf *topKOrderFirstPreFilter) makePreFilterGranuleFn(
	ctx context.Context,
	scanCount *atomic.Int64,
	maxScan int64,
	onErr func(error) error,
) func(workerID int, batch *collections.ProjectedColumnBatch) (bool, error) {
	if pf == nil {
		return nil
	}
	return func(workerID int, batch *collections.ProjectedColumnBatch) (bool, error) {
		if err := ctx.Err(); err != nil {
			if onErr != nil {
				return false, onErr(err)
			}
			return false, err
		}
		visCount := columnarBatchVisibleRows(batch)
		if scanCount != nil {
			if n := scanCount.Add(visCount); maxScan > 0 && n > maxScan {
				if onErr != nil {
					return false, onErr(ErrScanLimitExceeded)
				}
				return false, ErrScanLimitExceeded
			}
		}
		ws := pf.workerState(workerID, true)
		if ws != nil {
			// Always invalidate any previously saved survivor state BEFORE
			// reusing ws.survivingRows so a subsequent granule (e.g., when
			// block cache is disabled and PreFilterGranule runs across all
			// granules of a part before fn runs once) can never leave an
			// earlier granule's metadata pointing at an overwritten or cleared
			// survivor buffer.
			ws.valid = false
		}
		if batch.Rows == 0 || visCount == 0 {
			return false, nil
		}

		// Determine whether topKBound has an active cutoff.
		var (
			boundActive       bool
			intCutoff         int64
			strCutoff         string
			strCutoffFirst    byte
			strCutoffHasFirst bool
		)
		if !pf.isString {
			intCutoff, boundActive = pf.topKBound.Current()
		} else {
			strCutoff, boundActive = pf.topKBound.StringCutoff()
			if boundActive && len(strCutoff) > 0 {
				strCutoffHasFirst = true
				strCutoffFirst = strCutoff[0]
			}
		}

		// Collect active cheap int64 predicates (skipping always-true zone preds)
		// and validate their column types/nullability.
		canEvalPreInt := len(pf.preIntPreds) > 0
		var activePreInt []int
		if canEvalPreInt {
			if ws != nil {
				activePreInt = ws.activePreInt[:0]
			} else {
				activePreInt = make([]int, 0, len(pf.preIntPreds))
			}
			for i := range pf.preIntPreds {
				p := &pf.preIntPreds[i]
				if fastPredAlwaysTrue(batch, p, pf.semantics) {
					continue
				}
				if p.slotIdx < 0 || p.slotIdx >= len(batch.Columns) {
					canEvalPreInt = false
					break
				}
				col := &batch.Columns[p.slotIdx]
				if (col.Valid != nil || col.Missing != nil) && pf.semantics != NullSemanticsSQL {
					canEvalPreInt = false
					break
				}
				if col.Kind != collections.ProjectedColumnInt64 || len(col.Int64s) != batch.Rows {
					canEvalPreInt = false
					break
				}
				activePreInt = append(activePreInt, i)
			}
			if ws != nil {
				ws.activePreInt = activePreInt
			}
			if !canEvalPreInt {
				activePreInt = nil
			}
		}

		// Before topKBound activates (e.g. Part 0): if there are no active cheap
		// int64 predicates to prune with, pass through immediately so fn establishes
		// topKBound via the fast part-cached dict-LUT path.
		if !boundActive && len(activePreInt) == 0 {
			if ws != nil {
				ws.valid = false
			}
			return true, nil
		}

		vis := batch.Visible
		checkPreInt := func(r int) bool {
			for _, pi := range activePreInt {
				p := &pf.preIntPreds[pi]
				col := &batch.Columns[p.slotIdx]
				if (col.Valid != nil || col.Missing != nil) && columnarRowIsNullOrMissing(col, r) {
					return false
				}
				if !matchIntPredVal(col.Int64s[r], p) {
					return false
				}
			}
			return true
		}

		var surviving []int
		if ws != nil {
			surviving = ws.survivingRows[:0]
		}
		earlyKeepFull := func() bool {
			if len(surviving) >= topKLazyMaxSurviving {
				if ws != nil {
					ws.survivingRows = surviving[:0]
					ws.valid = false
				}
				return true
			}
			return false
		}
		if !boundActive {
			// Active cheap int64 pre-predicates only (topKBound not active yet).
			for r := 0; r < batch.Rows; r++ {
				if vis != nil && !vis[r] {
					continue
				}
				if checkPreInt(r) {
					surviving = append(surviving, r)
					if earlyKeepFull() {
						return true, nil
					}
				}
			}
		} else {
			if len(batch.Columns) == 0 {
				if ws != nil {
					ws.valid = false
				}
				return true, nil
			}
			sortCol := &batch.Columns[0]
			sortNullable := sortCol.Valid != nil || sortCol.Missing != nil
			if !pf.isString {
				if sortCol.Kind != collections.ProjectedColumnInt64 || len(sortCol.Int64s) != batch.Rows {
					if ws != nil {
						ws.valid = false
					}
					return true, nil
				}
				vals := sortCol.Int64s
				if vis == nil && !sortNullable && len(activePreInt) == 0 {
					if pf.desc {
						for r, v := range vals {
							if v >= intCutoff {
								surviving = append(surviving, r)
								if earlyKeepFull() {
									return true, nil
								}
							}
						}
					} else {
						for r, v := range vals {
							if v <= intCutoff {
								surviving = append(surviving, r)
								if earlyKeepFull() {
									return true, nil
								}
							}
						}
					}
				} else {
					for r, v := range vals {
						if vis != nil && !vis[r] {
							continue
						}
						if sortNullable && columnarRowIsNullOrMissing(sortCol, r) {
							if pf.nullsLast {
								continue
							}
						} else if pf.desc {
							if v < intCutoff {
								continue
							}
						} else if v > intCutoff {
							continue
						}
						if len(activePreInt) > 0 && !checkPreInt(r) {
							continue
						}
						surviving = append(surviving, r)
						if earlyKeepFull() {
							return true, nil
						}
					}
				}
			} else {
				if !isDictStringColumn(sortCol, batch.Rows) {
					if ws != nil {
						ws.valid = false
					}
					return true, nil
				}
				dictLen := int64(dictColumnLen(sortCol))
				var earlyFull bool
				if !lateTopNWave2Disable.Load() && isValidSortedFlatDict(sortCol, int(dictLen)) {
					canCachePart := batch.Generation != 0 || batch.PartID != 0
					var cutoffCode int64
					if ws != nil && canCachePart && ws.cutoffValid &&
						ws.cutoffPartIdx == batch.PartIdx && ws.cutoffGen == batch.Generation &&
						ws.cutoffPartID == batch.PartID && ws.cutoffDictLen == int(dictLen) &&
						ws.cutoffStr == strCutoff {
						cutoffCode = ws.cutoffCode
					} else {
						cutoffCode = sortedDictCutoffCode(sortCol.DictArena, sortCol.DictOffsets, int(dictLen), strCutoff, pf.desc)
						if ws != nil && canCachePart {
							ws.cutoffPartIdx = batch.PartIdx
							ws.cutoffGen = batch.Generation
							ws.cutoffPartID = batch.PartID
							ws.cutoffDictLen = int(dictLen)
							ws.cutoffStr = strCutoff
							ws.cutoffCode = cutoffCode
							ws.cutoffValid = true
						}
					}
					// Fast O(1) whole-granule reject when NULLS LAST and no valid
					// dictionary code in this part can meet or beat strCutoff.
					if pf.nullsLast && ((!pf.desc && cutoffCode == 0) || (pf.desc && cutoffCode >= dictLen)) {
						if ws != nil {
							ws.survivingRows = surviving[:0]
						}
						return false, nil
					}
					if codesU32 := sortCol.DictCodesU32; len(codesU32) == batch.Rows {
						surviving, earlyFull = topKOrderFirstFilterSortedDictCodes(
							codesU32, sortCol, vis, sortNullable, activePreInt, checkPreInt,
							dictLen, cutoffCode, pf.desc, pf.nullsLast,
							surviving, topKLazyMaxSurviving,
						)
					} else {
						surviving, earlyFull = topKOrderFirstFilterSortedDictCodes(
							sortCol.DictCodes, sortCol, vis, sortNullable, activePreInt, checkPreInt,
							dictLen, cutoffCode, pf.desc, pf.nullsLast,
							surviving, topKLazyMaxSurviving,
						)
					}
				} else if codesU32 := sortCol.DictCodesU32; len(codesU32) == batch.Rows {
					surviving, earlyFull = topKOrderFirstFilterDictCodes(
						codesU32, sortCol, vis, sortNullable, activePreInt, checkPreInt,
						dictLen, strCutoff, strCutoffFirst, strCutoffHasFirst, pf.desc, pf.nullsLast,
						surviving, topKLazyMaxSurviving,
					)
				} else {
					surviving, earlyFull = topKOrderFirstFilterDictCodes(
						sortCol.DictCodes, sortCol, vis, sortNullable, activePreInt, checkPreInt,
						dictLen, strCutoff, strCutoffFirst, strCutoffHasFirst, pf.desc, pf.nullsLast,
						surviving, topKLazyMaxSurviving,
					)
				}
				if earlyFull {
					if ws != nil {
						ws.survivingRows = surviving[:0]
						ws.valid = false
					}
					return true, nil
				}
			}
		}

		if len(surviving) == 0 {
			if ws != nil {
				ws.survivingRows = surviving[:0]
			}
			return false, nil
		}
		if ws != nil {
			ws.survivingRows = surviving
			ws.partIdx = batch.PartIdx
			ws.gen = batch.Generation
			ws.partID = batch.PartID
			ws.rows = batch.Rows
			ws.hasPhysFirst = len(batch.GranulePhysicalFirstRows) == 1
			if ws.hasPhysFirst {
				ws.physFirst = batch.GranulePhysicalFirstRows[0]
			} else {
				ws.physFirst = 0
			}
			ws.usedBound = boundActive
			ws.preIntEvaluated = canEvalPreInt
			ws.valid = true
		}
		return true, nil
	}
}

func (pf *topKOrderFirstPreFilter) consumeSurvivingRows(
	workerID int,
	batch *collections.ProjectedColumnBatch,
) (rows []int, preIntEvaluated bool, ok bool) {
	ws := pf.workerState(workerID, false)
	if ws == nil || !ws.valid || ws.partIdx != batch.PartIdx || ws.gen != batch.Generation || ws.partID != batch.PartID || ws.rows != batch.Rows {
		return nil, false, false
	}
	hasPhys := len(batch.GranulePhysicalFirstRows) == 1
	if ws.hasPhysFirst != hasPhys {
		return nil, false, false
	}
	if hasPhys && ws.physFirst != batch.GranulePhysicalFirstRows[0] {
		return nil, false, false
	}
	ws.valid = false
	return ws.survivingRows, ws.preIntEvaluated, true
}

type columnarLateTopNSpec struct {
	topKCap int

	// Phase 1: minimal filter + ORDER BY columns.
	phase1Cols           []string
	phase1FullSlots      []int
	phase1Filter         *CompiledExpr
	phase1FastFilter     []columnarFastPred
	phase1ResidualFilter []*CompiledExpr
	hasPhase1FastFilter  bool
	phase1OrderBy        []compiledOrderBy

	// Direct-field ORDER BY keys already captured in Phase 1 heap entries
	// (value is full-tuple slot index, or -1 if order key is a non-field expr).
	orderKeyToFullSlot []int
	// When all ORDER BY keys are direct field references, phase1OrderSlots[i]
	// holds the Phase-1 column index for phase1OrderBy[i], enabling direct typed
	// extraction without calling Eval or filling unused Phase-1 filter columns.
	phase1OrderSlots []int

	// Phase 2: remaining output columns decoded only for the <= Limit winning rows.
	phase2Cols      []string
	phase2FullSlots []int

	// Optional shared int64/string Top-K bound for part- and granule-level zone pruning in Phase 1.
	topKBoundCol       string
	topKBoundSlot      int
	topKBoundDesc      bool
	topKBoundNullsLast bool
	topKBoundIsString  bool
	topKBoundSafe      bool
}

func (cp *CompiledPlan) tryPlanColumnarLateTopN(meta collections.CollectionMeta) bool {
	plan := cp.plan
	if cp.hasGroupBy || plan.GroupBy != nil || plan.Distinct || plan.Unnest != nil || plan.Lookup != nil || len(plan.PreProject) > 0 || cp.havingExpr != nil {
		return false
	}
	if len(plan.OrderBy) == 0 || plan.Limit <= 0 || plan.Offset < 0 || plan.Offset > math.MaxInt-plan.Limit {
		return false
	}
	topKCap := plan.Offset + plan.Limit
	if topKCap <= 0 || topKCap > columnarLateTopNMaxK {
		return false
	}
	if len(cp.columnarFields) <= 1 || len(cp.columnarFields) != len(cp.projectedFields) {
		return false
	}

	postProjectRawExpr := make(map[string]*Expr, len(plan.PostProject))
	for i, p := range cp.postProject {
		if i < len(plan.PostProject) {
			postProjectRawExpr[p.name] = plan.PostProject[i].Expr
		}
	}

	orderRawExprs := make([]*Expr, len(plan.OrderBy))
	for i, ob := range plan.OrderBy {
		if ob.Expr != nil {
			orderRawExprs[i] = ob.Expr
			continue
		}
		if ob.Field == "" {
			return false
		}
		if rawExpr, isAlias := postProjectRawExpr[ob.Field]; isAlias {
			if rawExpr == nil {
				return false
			}
			orderRawExprs[i] = rawExpr
		} else {
			orderRawExprs[i] = Field(ob.Field)
		}
	}

	// Collect full-tuple slot indices referenced by Filter and OrderBy.
	phase1SlotSet := make(map[int]struct{}, len(plan.OrderBy)+4)
	var collectRawSlots func(e *Expr) bool
	collectRawSlots = func(e *Expr) bool {
		if e == nil {
			return true
		}
		switch e.Kind {
		case ExprFieldRef:
			if isMetadataField(e.Path) {
				return false
			}
			slot, ok := cp.slotIndex[e.Path]
			if !ok || slot < 0 || slot >= len(cp.columnarFields) {
				return false
			}
			phase1SlotSet[slot] = struct{}{}
			return true
		case ExprBinary:
			return collectRawSlots(e.Left) && collectRawSlots(e.Right)
		case ExprUnary, ExprInList, ExprLike, ExprRegex:
			return collectRawSlots(e.Child)
		case ExprFunc:
			for _, a := range e.Args {
				if !collectRawSlots(a) {
					return false
				}
			}
			return true
		case ExprLiteral, ExprParamRef:
			return true
		default:
			return false
		}
	}
	if !collectRawSlots(plan.Filter) {
		return false
	}
	for _, oe := range orderRawExprs {
		if !collectRawSlots(oe) {
			return false
		}
	}

	// Must have at least 1 Phase-1 column. Normally Phase 1 must touch strictly
	// fewer columns than the full projected set so late materialization elides
	// columns; when all columns appear in Phase 1, still allow 2-phase execution
	// if at least one Phase-2 output column is a dictionary-encoded string column
	// whose Phase-1 predicate is satisfied by ProjectedDictEmptyOnly (e.g.
	// `SELECT SearchPhrase FROM hits WHERE SearchPhrase <> '' ORDER BY EventTime LIMIT 10`),
	// avoiding full dictionary decode across all parts in Phase 1.
	if len(phase1SlotSet) == 0 || len(phase1SlotSet) > len(cp.columnarFields) {
		return false
	}
	allColsInPhase1 := len(phase1SlotSet) == len(cp.columnarFields)
	if allColsInPhase1 && (lateTopNWave2Disable.Load() || cp.opts.NullSemantics != NullSemanticsSQL) {
		return false
	}

	phase1FullSlots := make([]int, 0, len(phase1SlotSet))
	for s := range phase1SlotSet {
		phase1FullSlots = append(phase1FullSlots, s)
	}
	sort.Ints(phase1FullSlots)

	phase1Cols := make([]string, len(phase1FullSlots))
	fullToPhase1 := make(map[int]int, len(phase1FullSlots))
	for i, fullSlot := range phase1FullSlots {
		phase1Cols[i] = cp.columnarFields[fullSlot]
		fullToPhase1[fullSlot] = i
	}

	resolvePhase1Slot := func(path string) int {
		if fullSlot, ok := cp.slotIndex[path]; ok {
			if p1Slot, ok2 := fullToPhase1[fullSlot]; ok2 {
				return p1Slot
			}
		}
		return -100
	}

	var phase1Filter *CompiledExpr
	if plan.Filter != nil {
		var err error
		phase1Filter, err = CompileExpr(plan.Filter, resolvePhase1Slot, cp.opts.Params)
		if err != nil {
			return false
		}
	}

	phase1OrderBy := make([]compiledOrderBy, len(plan.OrderBy))
	orderKeyToFullSlot := make([]int, len(plan.OrderBy))
	capturedInOrderKey := make(map[int]bool, len(plan.OrderBy))
	for i, ob := range plan.OrderBy {
		ce, err := CompileExpr(orderRawExprs[i], resolvePhase1Slot, cp.opts.Params)
		if err != nil {
			return false
		}
		phase1OrderBy[i] = compiledOrderBy{
			expr:      ce,
			desc:      ob.Desc,
			nullsLast: ob.NullsLast,
		}
		orderKeyToFullSlot[i] = -1
		if p1Slot := directFieldSlot(ce); p1Slot >= 0 && p1Slot < len(phase1FullSlots) {
			fullSlot := phase1FullSlots[p1Slot]
			orderKeyToFullSlot[i] = fullSlot
			capturedInOrderKey[fullSlot] = true
		}
	}

	// Determine which full-tuple slots are needed for final output materialization.
	var neededOutSlots map[int]bool
	if len(cp.postProject) > 0 {
		neededOutSlots = make(map[int]bool, len(cp.columnarFields))
		for _, pp := range cp.postProject {
			collectCompiledExprSlots(pp.expr, neededOutSlots)
		}
	}

	phase2Cols := make([]string, 0, len(cp.columnarFields))
	phase2FullSlots := make([]int, 0, len(cp.columnarFields))
	for fullSlot, colName := range cp.columnarFields {
		if capturedInOrderKey[fullSlot] {
			continue
		}
		if neededOutSlots != nil && !neededOutSlots[fullSlot] {
			continue
		}
		phase2Cols = append(phase2Cols, colName)
		phase2FullSlots = append(phase2FullSlots, fullSlot)
	}

	fastPreds, residualPreds := compileColumnarFastFilterSplit(phase1Filter)
	if columnarMixedFilterHasFallibleResidual(fastPreds, residualPreds) {
		fastPreds = nil
		residualPreds = []*CompiledExpr{phase1Filter}
	}
	hasFast := len(fastPreds) > 0 && len(residualPreds) == 0

	if allColsInPhase1 {
		if !hasFast || len(phase2Cols) == 0 {
			return false
		}
		levels := make([]dictReqLevel, len(phase1Cols))
		collectFastFilterDictReq(fastPreds, levels)
		for _, ob := range phase1OrderBy {
			collectExprDictReq(ob.expr, levels, false)
		}
		phase1Fields := make([]string, len(phase1FullSlots))
		for i, fullSlot := range phase1FullSlots {
			if fullSlot >= 0 && fullSlot < len(cp.projectedFields) {
				phase1Fields[i] = cp.projectedFields[fullSlot]
			}
		}
		p1DictReqs := buildColumnarDictRequirements(meta, phase1Fields, phase1Cols, levels, cp.opts.NullSemantics)
		elidesFullDict := false
		for _, colName := range phase2Cols {
			if req, ok := p1DictReqs[colName]; ok &&
				(req == collections.ProjectedDictEmptyOnly || req == collections.ProjectedDictLengthsOnly) {
				elidesFullDict = true
				break
			}
		}
		if !elidesFullDict {
			return false
		}
	}

	spec := &columnarLateTopNSpec{
		topKCap:              topKCap,
		phase1Cols:           phase1Cols,
		phase1FullSlots:      phase1FullSlots,
		phase1Filter:         phase1Filter,
		phase1FastFilter:     fastPreds,
		phase1ResidualFilter: residualPreds,
		hasPhase1FastFilter:  hasFast,
		phase1OrderBy:        phase1OrderBy,
		orderKeyToFullSlot:   orderKeyToFullSlot,
		phase2Cols:           phase2Cols,
		phase2FullSlots:      phase2FullSlots,
		topKBoundSlot:        -1,
	}

	// Enable shared int64/string Top-K part- and granule-level zone pruning and
	// min/max-first part ordering whenever every ORDER BY key is a direct field
	// reference, the primary key supports zone-map ordering, and the Phase-1
	// filter is guaranteed infallible. This guarantees that skipping
	// parts/granules/rows beyond the cutoff can never suppress evaluation errors
	// (e.g. division by zero) from either computed secondary sort expressions or
	// fallible filter expressions.
	allDirectOrderBy := len(phase1OrderBy) >= 1 && isInfallibleTopNExpr(phase1Filter)
	var directOrderSlots []int
	if len(phase1OrderBy) >= 1 {
		directOrderSlots = make([]int, len(phase1OrderBy))
		for i, ob := range phase1OrderBy {
			slot := directFieldSlot(ob.expr)
			if slot < 0 || slot >= len(phase1Cols) {
				directOrderSlots = nil
				allDirectOrderBy = false
				break
			}
			directOrderSlots[i] = slot
		}
	}
	spec.phase1OrderSlots = directOrderSlots
	if allDirectOrderBy {
		if p1Slot := directFieldSlot(phase1OrderBy[0].expr); p1Slot >= 0 && p1Slot < len(phase1Cols) {
			fullSlot := phase1FullSlots[p1Slot]
			if supported, isStr := columnarZoneOrderFieldKind(meta, cp.projectedFields, cp.columnarFields, fullSlot); supported {
				spec.topKBoundCol = phase1Cols[p1Slot]
				spec.topKBoundSlot = p1Slot
				spec.topKBoundDesc = phase1OrderBy[0].desc
				spec.topKBoundNullsLast = phase1OrderBy[0].nullsLast
				spec.topKBoundIsString = isStr
				spec.topKBoundSafe = true
			}
		}
	}

	cp.colTopN = spec
	cp.explain.Notes = append(cp.explain.Notes, fmt.Sprintf(
		"2-phase columnar late-materialized Top-N (phase1Cols=%d, phase2Cols=%d, topK=%d)",
		len(phase1Cols), len(phase2Cols), topKCap,
	))
	return true
}

func columnarZoneOrderFieldKind(meta collections.CollectionMeta, projectedFields, columnarFields []string, slot int) (supported bool, isString bool) {
	if slot < 0 || slot >= len(columnarFields) {
		return false, false
	}
	layout, err := collections.ResolveTypedStorageLayout(meta)
	if err != nil || !layout.Enabled {
		return false, false
	}
	var fieldPath string
	if slot < len(projectedFields) {
		fieldPath = projectedFields[slot]
	}
	colName := columnarFields[slot]
	for _, f := range layout.Fields {
		key := f.Path
		if key == "" {
			key = f.Name
		}
		if (fieldPath != "" && (key == fieldPath || f.Name == fieldPath)) || f.Name == colName || (f.Path != "" && f.Path == colName) {
			if collections.ColumnarZoneOrderSupportsField(f) {
				return true, f.ValueType == collections.ColumnStoreValueString
			}
			return false, false
		}
	}
	return false, false
}

// topKBoundRejectsValue reports whether cand is strictly worse than b's active
// cutoff. Strict < / > preserves exact tie-breaking (secondary sort keys and
// DocID order) and NULL/Missing rows are never rejected.
func topKBoundRejectsValue(b *collections.ColumnTopKBound, cand Value) bool {
	if b == nil {
		return false
	}
	if b.IsString {
		if cand.Kind != KindString {
			return false
		}
		if cutoff, active := b.StringCutoff(); active {
			s := cand.AsStringUnsafe()
			if b.Desc {
				return s < cutoff
			}
			return s > cutoff
		}
		return false
	}
	if cand.Kind != KindInt64 {
		return false
	}
	if cutoff, active := b.Current(); active {
		if b.Desc {
			return cand.I64 < cutoff
		}
		return cand.I64 > cutoff
	}
	return false
}

// topKBoundUpdateFromWorst monotonically tightens b from a full Top-K heap's
// worst primary key when that key is non-null and matches b's type.
func topKBoundUpdateFromWorst(b *collections.ColumnTopKBound, worst Value) {
	if b == nil {
		return
	}
	if b.IsString {
		if worst.Kind == KindString {
			// UpdateString clones its argument before publishing.
			b.UpdateString(worst.AsStringUnsafe())
		}
		return
	}
	if worst.Kind == KindInt64 {
		b.Update(worst.I64)
	}
}

func isColumnarStringField(meta collections.CollectionMeta, projectedFields, columnarFields []string, slot int) bool {
	if slot < 0 || slot >= len(columnarFields) {
		return false
	}
	layout, err := collections.ResolveTypedStorageLayout(meta)
	if err != nil || !layout.Enabled {
		return false
	}
	var fieldPath string
	if slot < len(projectedFields) {
		fieldPath = projectedFields[slot]
	}
	colName := columnarFields[slot]
	for _, f := range layout.Fields {
		key := f.Path
		if key == "" {
			key = f.Name
		}
		if (fieldPath != "" && (key == fieldPath || f.Name == fieldPath)) || f.Name == colName || (f.Path != "" && f.Path == colName) {
			return f.ValueType == collections.ColumnStoreValueString
		}
	}
	return false
}

func isInfallibleTopNExpr(e *CompiledExpr) bool {
	if e == nil {
		return true
	}
	switch e.kind {
	case ExprFieldRef, ExprLiteral, ExprParamRef:
		return true
	case ExprUnary:
		switch e.unOp {
		case OpNot, OpIsNull, OpIsNotNull, OpExists:
			return isInfallibleTopNExpr(e.child)
		default:
			return false
		}
	case ExprBinary:
		switch e.binOp {
		case OpAnd, OpOr, OpEq, OpNeq, OpLt, OpLte, OpGt, OpGte, OpIsDistinctFrom, OpIsNotDistinctFrom:
			return isInfallibleTopNExpr(e.left) && isInfallibleTopNExpr(e.right)
		default:
			return false
		}
	case ExprInList, ExprLike:
		return isInfallibleTopNExpr(e.child)
	default:
		return false
	}
}

func collectCompiledExprSlots(e *CompiledExpr, out map[int]bool) {
	if e == nil {
		return
	}
	if e.kind == ExprFieldRef && e.slotIdx >= 0 {
		out[e.slotIdx] = true
	}
	collectCompiledExprSlots(e.left, out)
	collectCompiledExprSlots(e.right, out)
	collectCompiledExprSlots(e.child, out)
	for _, a := range e.args {
		collectCompiledExprSlots(a, out)
	}
}

type colLateTopNCoord struct {
	partIdx    int
	generation uint64
	partID     uint64
	rowIdx     int
}

type colLateTopNEntry struct {
	coord colLateTopNCoord
	id    []byte
	keys  []Value
	bytes int64
}

type colLateTopNHeap struct {
	limit        int
	orderBy      []compiledOrderBy
	semantics    NullSemantics
	tieBreakByID bool
	entries      []colLateTopNEntry
}

func (h *colLateTopNHeap) cmp(a, b colLateTopNEntry) int {
	for i, ob := range h.orderBy {
		var av, bv Value
		if i < len(a.keys) {
			av = a.keys[i]
		}
		if i < len(b.keys) {
			bv = b.keys[i]
		}
		if c := CompareForSort(av, bv, h.semantics, ob.desc, ob.nullsLast); c != 0 {
			return c
		}
	}
	if h.tieBreakByID {
		if c := bytes.Compare(a.id, b.id); c != 0 {
			return c
		}
	}
	if a.coord.partIdx != b.coord.partIdx {
		if a.coord.partIdx < b.coord.partIdx {
			return -1
		}
		return 1
	}
	if a.coord.generation != b.coord.generation {
		if a.coord.generation < b.coord.generation {
			return -1
		}
		return 1
	}
	if a.coord.partID != b.coord.partID {
		if a.coord.partID < b.coord.partID {
			return -1
		}
		return 1
	}
	if a.coord.rowIdx < b.coord.rowIdx {
		return -1
	}
	if a.coord.rowIdx > b.coord.rowIdx {
		return 1
	}
	return 0
}

func (h *colLateTopNHeap) push(e colLateTopNEntry) {
	if h.limit <= 0 {
		return
	}
	if len(h.entries) < h.limit {
		h.entries = append(h.entries, e)
		h.siftUp(len(h.entries) - 1)
		return
	}
	if h.cmp(e, h.entries[0]) >= 0 {
		return
	}
	h.entries[0] = e
	h.siftDown(0)
}

func (h *colLateTopNHeap) siftUp(idx int) {
	for idx > 0 {
		parent := (idx - 1) / 2
		if h.cmp(h.entries[parent], h.entries[idx]) >= 0 {
			break
		}
		h.entries[parent], h.entries[idx] = h.entries[idx], h.entries[parent]
		idx = parent
	}
}

func (h *colLateTopNHeap) siftDown(idx int) {
	n := len(h.entries)
	for {
		left := 2*idx + 1
		if left >= n {
			break
		}
		best := left
		right := left + 1
		if right < n && h.cmp(h.entries[right], h.entries[left]) > 0 {
			best = right
		}
		if h.cmp(h.entries[idx], h.entries[best]) >= 0 {
			break
		}
		h.entries[idx], h.entries[best] = h.entries[best], h.entries[idx]
		idx = best
	}
}

func fillSingleValueFromProjectedColumn(col *collections.ProjectedColumnSlice, rowIdx int) Value {
	if col.Missing != nil && col.Missing[rowIdx] {
		return MissingValue()
	}
	if col.Valid != nil && !col.Valid[rowIdx] {
		return NullValue()
	}
	switch col.Kind {
	case collections.ProjectedColumnInt64:
		return Int64Value(col.Int64s[rowIdx])
	case collections.ProjectedColumnFloat64:
		return Float64Value(col.Float64s[rowIdx])
	case collections.ProjectedColumnBool:
		return BoolValue(col.Bools[rowIdx])
	case collections.ProjectedColumnString:
		if col.DictBytes != nil {
			code, ok := colDictCodeAt(col, rowIdx)
			if ok && code >= 0 && int(code) < len(col.DictBytes) {
				return StringBytesValue(col.DictBytes[code])
			}
			return NullValue()
		}
		if len(col.DictOffsets) > 1 {
			code, ok := colDictCodeAt(col, rowIdx)
			if ok && code >= 0 && int(code)+1 < len(col.DictOffsets) {
				return StringBytesValue(col.DictArena[col.DictOffsets[code]:col.DictOffsets[code+1]])
			}
			return NullValue()
		}
		if col.Dict != nil {
			code, ok := colDictCodeAt(col, rowIdx)
			if ok && code >= 0 && int(code) < len(col.Dict) {
				return StringValue(col.Dict[code])
			}
			return NullValue()
		}
		return StringValue(col.Strings[rowIdx])
	case collections.ProjectedColumnBytes:
		return BytesValue(col.Bytes[rowIdx])
	default:
		return NullValue()
	}
}

// execColumnarLateTopN executes a 2-phase pure-columnar late-materialized Top-N:
//   - Phase 1 scans ONLY filter + ORDER BY columns via ScanProjectedColumnsParallel,
//     maintaining bounded per-worker Top-(Offset+Limit) heaps of (orderKeys, partRef, rowIdx).
//   - Phase 2 groups the <= Limit winning (partRef, rowIdx) coordinates by partRef and
//     decodes ONLY the remaining output columns for those specific rows (granule-targeted)
//     via Collection.FetchProjectedColumnRows.
func (cp *CompiledPlan) execColumnarLateTopN(
	ctx context.Context,
	workers int,
	maxMem int64,
	maxScan int64,
	stats *ExecutionStats,
) ([]Row, error) {
	spec := cp.colTopN
	topKCap := spec.topKCap
	numPhase1 := len(spec.phase1Cols)
	includeDocIDs := !cp.opts.OmitRowID || !cp.opts.SkipOrderByDocIDTieBreak

	var (
		topKBound            *collections.ColumnTopKBound
		orderByZoneCol       string
		orderByZoneDesc      bool
		orderByZoneNullsLast bool
	)
	if spec.topKBoundSafe && spec.topKBoundSlot >= 0 {
		topKBound = &collections.ColumnTopKBound{
			Column:   spec.topKBoundCol,
			Desc:     spec.topKBoundDesc,
			IsString: spec.topKBoundIsString,
		}
		orderByZoneCol = spec.topKBoundCol
		orderByZoneDesc = spec.topKBoundDesc
		orderByZoneNullsLast = spec.topKBoundNullsLast
	}

	var (
		scanCount         atomic.Int64
		totalMem          atomic.Int64
		fatalErr          atomic.Pointer[error]
		workerHeaps       = make([]*colLateTopNHeap, workers)
		workerScrat       = make([]*ExecutorScratch, workers)
		workerKeys        = make([][]Value, workers)
		workerMatch       = make([][]int, workers)
		workerLUT         = make([][]uint8, workers)
		workerPartLUTs    = make([]columnarPartLUTCache, workers)
		workerLazyMemos   [][]topKLazyDictPredMemo
		workerSeedScratch []*topKProgressiveSeedScratch
	)
	for i := range workerPartLUTs {
		workerPartLUTs[i].setMemoryBudget(&totalMem, maxMem)
	}
	defer func() {
		for i := range workerPartLUTs {
			workerPartLUTs[i].release()
		}
		for i := range workerLazyMemos {
			releaseTopKLazyDictMemos(workerLazyMemos[i])
			workerLazyMemos[i] = nil
		}
		for _, s := range workerScrat {
			if s != nil {
				s.Release()
			}
		}
	}()

	recordFatal := func(e error) error {
		if e != nil {
			fatalErr.CompareAndSwap(nil, &e)
		}
		return e
	}

	emptyMeta := RowMeta{}

	var zonePreds []collections.ColumnZonePredicate
	if isInfallibleTopNExpr(spec.phase1Filter) {
		zonePreds = cp.extractColumnarZonePredicates()
	}

	var phase1FastFilter []columnarFastPred
	hasResidualFilter := len(spec.phase1ResidualFilter) > 0
	if len(spec.phase1FastFilter) > 0 {
		phase1FastFilter = make([]columnarFastPred, len(spec.phase1FastFilter))
		copy(phase1FastFilter, spec.phase1FastFilter)
	}

	phase1Fields := make([]string, len(spec.phase1FullSlots))
	for i, fullSlot := range spec.phase1FullSlots {
		if fullSlot >= 0 && fullSlot < len(cp.projectedFields) {
			phase1Fields[i] = cp.projectedFields[fullSlot]
		}
	}
	var dictReqs map[string]collections.ProjectedDictRequirement
	if len(phase1FastFilter) > 0 {
		dictReqs = cp.computeRowScanDictRequirements(phase1Fields, spec.phase1Cols, spec.phase1Filter, phase1FastFilter, spec.phase1ResidualFilter, spec.phase1OrderBy, false)
	}

	// Order-key-first TopKBound prefilter + lazy per-row LIKE / EmptyOnly activation:
	// when phase1FastFilter contains an expensive dictionary substring predicate
	// (LIKE / multi-LIKE) OR a light EmptyOnly dictionary predicate (`col <> ''` /
	// `col = ''`) on a column other than spec.topKBoundCol, put ONLY
	// spec.topKBoundCol (plus cheap int64 filter cols) in PreFilterColumns so
	// granules pruned by topKBound skip decoding the payload column's dictionary
	// and codes completely (and for EmptyOnly columns, Phase 1 uses DLEN
	// DictEmptyCode with zero full dictionary decode).
	wave2Enabled := !lateTopNWave2Disable.Load()
	orderFirstHasLike := fastFilterHasExpensiveDictLikeOnOtherCol(spec.phase1Cols, phase1FastFilter, spec.topKBoundSlot, spec.topKBoundCol)
	orderFirstHasEmptyOnly := wave2Enabled && !orderFirstHasLike &&
		fastFilterHasLightEmptyDictOnOtherCol(spec.phase1Cols, phase1FastFilter, dictReqs, spec.topKBoundSlot, spec.topKBoundCol)
	useOrderFirstPF := !columnarPreFilterForceDisable.Load() &&
		!lateTopNOrderFirstDisable.Load() &&
		maxScan <= 0 &&
		topKBound != nil &&
		!includeDocIDs &&
		!hasResidualFilter &&
		len(phase1FastFilter) > 0 &&
		isInfallibleTopNExpr(spec.phase1Filter) &&
		(orderFirstHasLike || orderFirstHasEmptyOnly)
	if useOrderFirstPF {
		if len(zonePreds) > 0 {
			filteredZone := make([]collections.ColumnZonePredicate, 0, len(zonePreds))
			for _, zp := range zonePreds {
				if zp.IsString && (zp.Op == collections.ColumnZoneOpLike || zp.Column != spec.topKBoundCol) {
					continue
				}
				filteredZone = append(filteredZone, zp)
			}
			zonePreds = filteredZone
		}
		if orderFirstHasLike && !wave2Enabled {
			dictReqs = nil
		} else if len(dictReqs) > 0 {
			zonePreds, dictReqs = stripLightDictZonePreds(zonePreds, dictReqs, maxScan)
		}
	} else if len(phase1FastFilter) > 0 {
		zonePreds, dictReqs = stripLightDictZonePreds(zonePreds, dictReqs, maxScan)
	}
	if len(phase1FastFilter) > 0 {
		bindColumnarFastPredsToZone(phase1FastFilter, spec.phase1Cols, zonePreds)
	}
	var filterOnlyCols []bool
	if len(phase1FastFilter) > 0 && len(zonePreds) > 0 {
		nonFilterSlots := make(map[int]bool, len(spec.phase1Cols))
		for _, re := range spec.phase1ResidualFilter {
			collectCompiledExprSlots(re, nonFilterSlots)
		}
		for _, ob := range spec.phase1OrderBy {
			collectCompiledExprSlots(ob.expr, nonFilterSlots)
		}
		filterOnlyCols = computeColumnarFilterOnlyColumns(cp.col.MetaView(), phase1Fields, spec.phase1Cols, phase1FastFilter, zonePreds, cp.opts.NullSemantics, nonFilterSlots)
	}

	var orderFirstPF *topKOrderFirstPreFilter
	var preFilter *columnarPreFilterSpec
	if useOrderFirstPF {
		orderFirstPF = buildTopKOrderFirstPreFilter(
			spec.phase1Cols,
			phase1FastFilter,
			topKBound,
			spec.topKBoundCol,
			spec.topKBoundSlot,
			spec.topKBoundDesc,
			spec.topKBoundNullsLast,
			spec.topKBoundIsString,
			cp.opts.NullSemantics,
			workers,
		)
	}
	if orderFirstPF != nil {
		workerLazyMemos = make([][]topKLazyDictPredMemo, workers)
		workerSeedScratch = make([]*topKProgressiveSeedScratch, workers)
	} else if len(phase1FastFilter) > 0 {
		preFilter = buildColumnarPreFilterSpec(spec.phase1Cols, spec.phase1Filter, phase1FastFilter, cp.opts.NullSemantics, workers, true)
		preFilter.setMemoryBudget(&totalMem, maxMem)
		defer preFilter.release()
	}

	// Enable granule-level Top-K and zone pruning in Phase 1. Whenever granules
	// are pruned, ScanProjectedColumnsParallel populates both
	// batch.GranuleRowOffsets and batch.GranulePhysicalFirstRows so Phase-2
	// FetchProjectedColumnRows always receives exact physical part row indices.
	hasAnyPreFilter := orderFirstPF != nil || preFilter != nil
	usePreFilterGranule := preFilter != nil && !includeDocIDs
	useZeroCopyGranules := !hasAnyPreFilter && !includeDocIDs
	var preFilterCols []string
	if orderFirstPF != nil {
		preFilterCols = orderFirstPF.preFilterColumns()
	} else {
		preFilterCols = preFilter.preFilterColumns()
	}
	scanOpts := collections.ColumnarBatchScanOptions{
		EnforceRLS:                    true,
		Workers:                       workers,
		ReadIntegrity:                 collections.ColumnAssetReadIntegrityCachedVerify,
		IncludeDocIDs:                 includeDocIDs,
		ZonePredicates:                zonePreds,
		FilterOnlyColumns:             filterOnlyCols,
		TopKBound:                     topKBound,
		EnableTopKGranulePruning:      topKBound != nil,
		OrderByZoneColumn:             orderByZoneCol,
		OrderByZoneDesc:               orderByZoneDesc,
		OrderByZoneNullsLast:          orderByZoneNullsLast,
		SeedTopKBound:                 orderFirstPF != nil && topKBound != nil && orderByZoneCol != "" && !lateTopNProgressiveSeedDisable.Load(),
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
		DictRequirements:              dictReqs,
		ZeroCopyGranules:              useZeroCopyGranules,
		AcceptDictCodesU32:            wantAcceptDictCodesU32(),
		PreFilterColumns:              preFilterCols,
	}
	if orderFirstPF != nil {
		scanOpts.PreFilterGranule = orderFirstPF.makePreFilterGranuleFn(ctx, &scanCount, maxScan, recordFatal)
	} else if usePreFilterGranule {
		scanOpts.PreFilterGranule = preFilter.makePreFilterGranuleFn(ctx, &scanCount, maxScan, recordFatal)
	} else {
		scanOpts.PreFilter = preFilter.makePreFilterFn(ctx, &scanCount, maxScan, recordFatal)
	}
	scanStats, err := cp.col.ScanProjectedColumnsParallel(ctx, spec.phase1Cols, scanOpts, func(workerID int, batch *collections.ProjectedColumnBatch) error {
		if workerID < 0 || workerID >= len(workerHeaps) {
			return recordFatal(collections.ErrColumnQueryPlanUnsupported)
		}
		if batch.Rows == 0 {
			return nil
		}

		scratch := workerScrat[workerID]
		if scratch == nil {
			scratch = AcquireExecutorScratch(maxMem)
			scratch.EnsureTuple(numPhase1)
			workerScrat[workerID] = scratch
		}
		localHeap := workerHeaps[workerID]
		if localHeap == nil {
			localHeap = &colLateTopNHeap{
				limit:        topKCap,
				orderBy:      spec.phase1OrderBy,
				semantics:    cp.opts.NullSemantics,
				tieBreakByID: includeDocIDs,
			}
			workerHeaps[workerID] = localHeap
		}
		keyBuf := workerKeys[workerID]
		if keyBuf == nil {
			keyBuf = make([]Value, len(spec.phase1OrderBy))
			workerKeys[workerID] = keyBuf
		}

		physStarts := batch.GranulePhysicalFirstRows
		if len(physStarts) == 0 {
			physStarts = preFilter.physGranuleStarts(workerID, batch)
		}
		granuleOffs := batch.GranuleRowOffsets
		gIdx := 0
		physRowFor := func(r int) int {
			if len(physStarts) == 0 || len(granuleOffs) != len(physStarts)+1 {
				return r
			}
			if r < granuleOffs[gIdx] {
				gIdx = 0
			}
			for gIdx+1 < len(physStarts) && r >= granuleOffs[gIdx+1] {
				gIdx++
			}
			return physStarts[gIdx] + (r - granuleOffs[gIdx])
		}

		// Worker-local cached Top-K cutoff for zero-atomic-load direct row pruning
		// before fillTupleFromColumnBatch / Eval.
		var (
			hasIntCutoff        bool
			intCutoff           int64
			hasStrCutoff        bool
			strCutoff           string
			strCutoffFirst      byte
			strCutoffHasFirst   bool
			sortCol             *collections.ProjectedColumnSlice
			sortColInt64        bool
			sortColDictStr      bool
			sortColDictSorted   bool
			sortColDictLen      int64
			sortColNullable     bool
			sortColDesc         = spec.topKBoundDesc
			hasSortedCutoffCode bool
			sortedCutoffCode    int64
		)
		if topKBound != nil && spec.topKBoundSlot >= 0 && spec.topKBoundSlot < len(batch.Columns) {
			sortCol = &batch.Columns[spec.topKBoundSlot]
			sortColNullable = sortCol.Valid != nil || sortCol.Missing != nil
			if !spec.topKBoundIsString && sortCol.Kind == collections.ProjectedColumnInt64 && len(sortCol.Int64s) == batch.Rows {
				sortColInt64 = true
			} else if spec.topKBoundIsString && isDictStringColumn(sortCol, batch.Rows) {
				sortColDictStr = true
				sortColDictLen = int64(dictColumnLen(sortCol))
				sortColDictSorted = wave2Enabled && isValidSortedFlatDict(sortCol, int(sortColDictLen))
			}
		}
		// Keep strCutoff in a worker-local owned buffer or heap string so
		// subsequent in-place heap replacements (cloneValueOwnedReuse) can never
		// mutate strCutoff's backing bytes while strCutoff is live.
		updateStrCutoff := func(c string, alreadyOwned bool) {
			if !hasStrCutoff || (sortColDesc && c > strCutoff) || (!sortColDesc && c < strCutoff) {
				hasStrCutoff = true
				if alreadyOwned || !wave2Enabled {
					strCutoff = c
				} else {
					strCutoff = strings.Clone(c)
				}
				strCutoffHasFirst = len(strCutoff) > 0
				if strCutoffHasFirst {
					strCutoffFirst = strCutoff[0]
				}
				if sortColDictSorted {
					sortedCutoffCode = sortedDictCutoffCode(sortCol.DictArena, sortCol.DictOffsets, int(sortColDictLen), strCutoff, sortColDesc)
					hasSortedCutoffCode = true
				}
			}
		}
		refreshLocalBound := func() {
			if topKBound == nil {
				return
			}
			if !spec.topKBoundIsString {
				if c, active := topKBound.Current(); active {
					if !hasIntCutoff || (sortColDesc && c > intCutoff) || (!sortColDesc && c < intCutoff) {
						hasIntCutoff = true
						intCutoff = c
					}
				}
				return
			}
			if c, active := topKBound.StringCutoff(); active {
				updateStrCutoff(c, true)
			}
		}
		refreshLocalBound()

		directBoundRejectsRow := func(r int) bool {
			if sortColInt64 {
				if !hasIntCutoff {
					return false
				}
				if sortColNullable && columnarRowIsNullOrMissing(sortCol, r) {
					return spec.topKBoundNullsLast
				}
				v := sortCol.Int64s[r]
				if sortColDesc {
					return v < intCutoff
				}
				return v > intCutoff
			}
			if sortColDictStr {
				if !hasStrCutoff {
					return false
				}
				if sortColNullable && columnarRowIsNullOrMissing(sortCol, r) {
					return spec.topKBoundNullsLast
				}
				c, ok := colDictCodeAt(sortCol, r)
				if !ok || c < 0 || c >= sortColDictLen {
					return spec.topKBoundNullsLast
				}
				if hasSortedCutoffCode {
					if sortColDesc {
						return c < sortedCutoffCode
					}
					return c >= sortedCutoffCode
				}
				return dictStringBytesStrictlyWorseThanCutoff(
					dictColumnBytesAt(sortCol, int(c)),
					strCutoff, strCutoffFirst, strCutoffHasFirst, sortColDesc,
				)
			}
			return false
		}

		directOrderSlots := spec.phase1OrderSlots
		pushCandidate := func(r, physRow int) error {
			var idSlice []byte
			if includeDocIDs && r < len(batch.DocIDs) && len(batch.DocIDs[r]) > 0 {
				idSlice = batch.DocIDs[r]
			}
			coord := colLateTopNCoord{
				partIdx:    batch.PartIdx,
				generation: batch.Generation,
				partID:     batch.PartID,
				rowIdx:     physRow,
			}

			// Zero-allocation rejection check when the heap is already full.
			heapFull := len(localHeap.entries) >= localHeap.limit
			if heapFull {
				probe := colLateTopNEntry{coord: coord, id: idSlice, keys: keyBuf}
				if localHeap.cmp(probe, localHeap.entries[0]) >= 0 {
					return nil
				}
			}

			// Recheck live shared Top-K bound before allocating or charging memory
			// so rows excluded by concurrent peer tightening never trigger spurious
			// ErrMemoryLimitExceeded.
			if topKBound != nil && len(keyBuf) > 0 && topKBoundRejectsValue(topKBound, keyBuf[0]) {
				refreshLocalBound()
				return nil
			}

			if wave2Enabled && heapFull && len(localHeap.entries[0].keys) == len(keyBuf) {
				// Compute incoming entry byte cost before mutating entries[0] so a
				// memory-limit error leaves the existing heap entry untouched. Use
				// the exact same reuse predicate as the copy below so retained
				// buffer capacity is always charged to totalMem; if retained slack
				// would exceed maxMem, retry with compact copies before failing.
				dst := &localHeap.entries[0]
				reuseBuffers := true
				entryBytes := int64(64) + int64(len(keyBuf))*valueElemSize
				for oi := range keyBuf {
					entryBytes += cloneValueOwnedReuseApproxBytes(dst.keys[oi], keyBuf[oi])
				}
				reuseID := len(idSlice) > 0 && canReuseByteBuf(dst.id, len(idSlice))
				if reuseID {
					entryBytes += int64(cap(dst.id))
				} else if len(idSlice) > 0 {
					entryBytes += int64(len(idSlice))
				}
				deltaBytes := entryBytes - dst.bytes
				if maxMem > 0 && totalMem.Add(deltaBytes) > maxMem {
					totalMem.Add(-deltaBytes)
					compactBytes := int64(64) + int64(len(keyBuf))*valueElemSize
					for oi := range keyBuf {
						compactBytes += ValueApproxBytes(keyBuf[oi])
					}
					if len(idSlice) > 0 {
						compactBytes += int64(len(idSlice))
					}
					compactDelta := compactBytes - dst.bytes
					if totalMem.Add(compactDelta) > maxMem {
						totalMem.Add(-compactDelta)
						return recordFatal(ErrMemoryLimitExceeded)
					}
					entryBytes = compactBytes
					reuseBuffers = false
					reuseID = false
				}
				dst.coord = coord
				dst.bytes = entryBytes
				if len(idSlice) > 0 {
					if reuseID {
						dst.id = append(dst.id[:0], idSlice...)
					} else {
						dst.id = append([]byte(nil), idSlice...)
					}
				} else {
					dst.id = nil
				}
				if reuseBuffers {
					// Preserve existing cap(prev.Bytes) only when the replacement
					// fits within the bounded reuse window.
					for oi := range keyBuf {
						dst.keys[oi] = cloneValueOwnedReuse(dst.keys[oi], keyBuf[oi])
					}
				} else {
					for oi := range keyBuf {
						dst.keys[oi] = CloneValueOwned(keyBuf[oi])
					}
				}
				localHeap.siftDown(0)
			} else {
				keysCopy := make([]Value, len(keyBuf))
				entryBytes := int64(64) + int64(len(keysCopy))*valueElemSize
				for oi := range keyBuf {
					keysCopy[oi] = CloneValueOwned(keyBuf[oi])
					entryBytes += ValueApproxBytes(keysCopy[oi])
				}
				var idCopy []byte
				if len(idSlice) > 0 {
					idCopy = append([]byte(nil), idSlice...)
					entryBytes += int64(len(idCopy))
				}

				deltaBytes := entryBytes
				if heapFull {
					deltaBytes -= localHeap.entries[0].bytes
				}
				if maxMem > 0 && totalMem.Add(deltaBytes) > maxMem {
					totalMem.Add(-deltaBytes)
					return recordFatal(ErrMemoryLimitExceeded)
				}

				localHeap.push(colLateTopNEntry{
					coord: coord,
					id:    idCopy,
					keys:  keysCopy,
					bytes: entryBytes,
				})
			}
			if topKBound != nil && len(localHeap.entries) >= topKCap && len(localHeap.entries[0].keys) > 0 {
				worst := localHeap.entries[0].keys[0]
				topKBoundUpdateFromWorst(topKBound, worst)
				if !spec.topKBoundIsString && worst.Kind == KindInt64 {
					if !hasIntCutoff || (sortColDesc && worst.I64 > intCutoff) || (!sortColDesc && worst.I64 < intCutoff) {
						hasIntCutoff = true
						intCutoff = worst.I64
					}
				} else if spec.topKBoundIsString && worst.Kind == KindString {
					updateStrCutoff(worst.AsStringUnsafe(), false)
				}
			}
			return nil
		}

		considerDirectRow := func(r, physRow int) error {
			for oi, slot := range directOrderSlots {
				keyBuf[oi] = fillSingleValueFromProjectedColumn(&batch.Columns[slot], r)
			}
			return pushCandidate(r, physRow)
		}

		considerRow := func(r, physRow int) error {
			// Fast pre-check against shared int64/string Top-K bound before evaluating all keys.
			if topKBound != nil && spec.topKBoundSlot >= 0 && topKBoundRejectsValue(topKBound, scratch.Tuple[spec.topKBoundSlot]) {
				scratch.RowArena.Reset()
				return nil
			}

			if len(directOrderSlots) == len(spec.phase1OrderBy) {
				for oi, slot := range directOrderSlots {
					keyBuf[oi] = scratch.Tuple[slot]
				}
			} else {
				for oi, ob := range spec.phase1OrderBy {
					kv, eErr := ob.expr.Eval(scratch.Tuple[:numPhase1], emptyMeta, &scratch.RowArena, cp.opts.NullSemantics)
					if eErr != nil {
						return recordFatal(eErr)
					}
					keyBuf[oi] = kv
				}
			}

			err := pushCandidate(r, physRow)
			scratch.RowArena.Reset()
			return err
		}

		// Fast path: compressed-domain / contiguous dictionary filter.
		if len(phase1FastFilter) > 0 {
			allPredsTrue := allColumnarFastPredsAlwaysTrue(batch, phase1FastFilter, cp.opts.NullSemantics)

			// Order-key-first lazy per-row LIKE path: when topKBoundPreFilterGranule
			// (or an active cutoff on a multi-granule fallback batch) yields a small
			// surviving row set, evaluate LIKE / remaining predicates ONLY on those
			// rows instead of running buildDictPredLUT across the full dictionary.
			if !allPredsTrue && orderFirstPF != nil {
				surviving, preIntEval, hasSurviving := orderFirstPF.consumeSurvivingRows(workerID, batch)
				if !hasSurviving && ((sortColInt64 && hasIntCutoff) || (sortColDictStr && hasStrCutoff)) {
					buf := workerMatch[workerID][:0]
					vis := batch.Visible
					for r := 0; r < batch.Rows; r++ {
						if vis != nil && !vis[r] {
							continue
						}
						if !directBoundRejectsRow(r) {
							buf = append(buf, r)
						}
					}
					workerMatch[workerID] = buf[:0]
					surviving = buf
					preIntEval = false
					hasSurviving = true
				}
				if hasSurviving && len(surviving) == 0 {
					return nil
				}
				// Progressive order-key-first candidate seeding when topKBound is not
				// yet active on a batch with an expensive dictionary predicate
				// (dictLen >= 2048): select the top W = max(64, 4*topKCap) rows by
				// topKBoundCol, lazily evaluate dict predicates on ONLY those rows via
				// topKLazyDictPredMemo, and publish topKBound as soon as topKCap rows
				// match; expand W -> 1024 -> full fallback cleanly if < topKCap match
				// or ties remain at the window boundary.
				if !lateTopNProgressiveSeedDisable.Load() &&
					!hasIntCutoff && !hasStrCutoff &&
					(sortColInt64 || sortColDictStr) &&
					validateDictFilterBatch(batch, phase1FastFilter, cp.opts.NullSemantics) {
					pl := &workerPartLUTs[workerID]
					samePartLUT := pl.valid && (batch.Generation != 0 || batch.PartID != 0) &&
						pl.partIdx == batch.PartIdx && pl.gen == batch.Generation && pl.partID == batch.PartID
					if samePartLUT && pl.impossible {
						return nil
					}
					allDictLUTsCached := samePartLUT && len(pl.luts) == len(phase1FastFilter)
					maxDictLen := 0
					hasLightEmptyPred := false
					var activeIntIdxs [8]int
					nActiveInt := 0
					var activeDictIdxs [8]int
					nActiveDict := 0
					var overflowInt []int
					var overflowDict []int
					for pi := range phase1FastFilter {
						p := &phase1FastFilter[pi]
						if fastPredAlwaysTrue(batch, p, cp.opts.NullSemantics) {
							continue
						}
						if isDictPredKind(p.kind) {
							col := &batch.Columns[p.slotIdx]
							if isLightDictEmptyPred(col, p) {
								if p.kind == colPredDictEq && col.DictEmptyCode < 0 {
									return nil
								}
								if p.kind == colPredDictNeq && col.DictEmptyCode < 0 && col.Valid == nil && col.Missing == nil {
									continue
								}
								hasLightEmptyPred = true
							} else {
								dLen := dictColumnLen(col)
								if dLen > maxDictLen {
									maxDictLen = dLen
								}
								if allDictLUTsCached && len(pl.luts[pi]) != dLen {
									allDictLUTsCached = false
								}
							}
							if nActiveDict < len(activeDictIdxs) {
								activeDictIdxs[nActiveDict] = pi
								nActiveDict++
							} else {
								overflowDict = append(overflowDict, pi)
							}
						} else if !preIntEval {
							if nActiveInt < len(activeIntIdxs) {
								activeIntIdxs[nActiveInt] = pi
								nActiveInt++
							} else {
								overflowInt = append(overflowInt, pi)
							}
						}
					}

					if !allDictLUTsCached && (maxDictLen >= topKProgressiveMinDictLen || (wave2Enabled && hasLightEmptyPred)) && (nActiveDict > 0 || len(overflowDict) > 0) {
						var memos []topKLazyDictPredMemo
						if maxDictLen > 0 {
							memos = workerLazyMemos[workerID]
							if len(memos) < len(phase1FastFilter) {
								memos = make([]topKLazyDictPredMemo, len(phase1FastFilter))
								workerLazyMemos[workerID] = memos
							}
						}
						seedScratch := workerSeedScratch[workerID]
						if seedScratch == nil {
							seedScratch = &topKProgressiveSeedScratch{}
							workerSeedScratch[workerID] = seedScratch
						}
						vis := batch.Visible
						hasDirectOrder := len(directOrderSlots) == len(spec.phase1OrderBy)

						// rowWorse(a, b) reports whether row a is strictly worse than row b
						// under topKBoundCol ordering (breaking ties deterministically by row index).
						rowWorse := func(a, b int) bool {
							if sortColInt64 {
								if sortColNullable {
									aNull := columnarRowIsNullOrMissing(sortCol, a)
									bNull := columnarRowIsNullOrMissing(sortCol, b)
									if aNull != bNull {
										if spec.topKBoundNullsLast {
											return aNull
										}
										return bNull
									}
									if aNull {
										return a > b
									}
								}
								av, bv := sortCol.Int64s[a], sortCol.Int64s[b]
								if av != bv {
									if sortColDesc {
										return av < bv
									}
									return av > bv
								}
								return a > b
							}
							aCode, aOK := colDictCodeAt(sortCol, a)
							bCode, bOK := colDictCodeAt(sortCol, b)
							aNull := !aOK || (sortColNullable && columnarRowIsNullOrMissing(sortCol, a)) || aCode < 0 || aCode >= sortColDictLen
							bNull := !bOK || (sortColNullable && columnarRowIsNullOrMissing(sortCol, b)) || bCode < 0 || bCode >= sortColDictLen
							if aNull != bNull {
								if spec.topKBoundNullsLast {
									return aNull
								}
								return bNull
							}
							if aNull {
								return a > b
							}
							if aCode != bCode {
								if sortCol.DictSorted {
									if sortColDesc {
										return aCode < bCode
									}
									return aCode > bCode
								}
								cmp := bytes.Compare(dictColumnBytesAt(sortCol, int(aCode)), dictColumnBytesAt(sortCol, int(bCode)))
								if cmp != 0 {
									if sortColDesc {
										return cmp < 0
									}
									return cmp > 0
								}
							}
							return a > b
						}

						evalLazyRow := func(r int) error {
							for j := 0; j < nActiveInt; j++ {
								p := &phase1FastFilter[activeIntIdxs[j]]
								col := &batch.Columns[p.slotIdx]
								if (col.Valid != nil || col.Missing != nil) && columnarRowIsNullOrMissing(col, r) {
									return nil
								}
								if !matchIntPredVal(col.Int64s[r], p) {
									return nil
								}
							}
							if len(overflowInt) > 0 {
								for _, pi := range overflowInt {
									p := &phase1FastFilter[pi]
									col := &batch.Columns[p.slotIdx]
									if (col.Valid != nil || col.Missing != nil) && columnarRowIsNullOrMissing(col, r) {
										return nil
									}
									if !matchIntPredVal(col.Int64s[r], p) {
										return nil
									}
								}
							}
							for j := 0; j < nActiveDict; j++ {
								pi := activeDictIdxs[j]
								p := &phase1FastFilter[pi]
								col := &batch.Columns[p.slotIdx]
								if (col.Valid != nil || col.Missing != nil) && columnarRowIsNullOrMissing(col, r) {
									return nil
								}
								if isLightDictEmptyPred(col, p) {
									if !rowMatchesDictEmptyPred(col, p.kind == colPredDictEq, r) {
										return nil
									}
									continue
								}
								dLen := dictColumnLen(col)
								c, ok := colDictCodeAt(col, r)
								if !ok || !memos[pi].eval(batch, col, p, c, dLen) {
									return nil
								}
							}
							if len(overflowDict) > 0 {
								for _, pi := range overflowDict {
									p := &phase1FastFilter[pi]
									col := &batch.Columns[p.slotIdx]
									if (col.Valid != nil || col.Missing != nil) && columnarRowIsNullOrMissing(col, r) {
										return nil
									}
									if isLightDictEmptyPred(col, p) {
										if !rowMatchesDictEmptyPred(col, p.kind == colPredDictEq, r) {
											return nil
										}
										continue
									}
									dLen := dictColumnLen(col)
									c, ok := colDictCodeAt(col, r)
									if !ok || !memos[pi].eval(batch, col, p, c, dLen) {
										return nil
									}
								}
							}
							if hasDirectOrder {
								return considerDirectRow(r, physRowFor(r))
							}
							fillTupleFromColumnBatch(scratch.Tuple[:numPhase1], batch.Columns, r)
							return considerRow(r, physRowFor(r))
						}

						heapPush := func(h []int, r, maxW int) []int {
							if len(h) < maxW {
								h = append(h, r)
								idx := len(h) - 1
								for idx > 0 {
									parent := (idx - 1) >> 1
									if !rowWorse(h[idx], h[parent]) {
										break
									}
									h[parent], h[idx] = h[idx], h[parent]
									idx = parent
								}
								return h
							}
							if !rowWorse(h[0], r) {
								return h
							}
							h[0] = r
							n := len(h)
							idx := 0
							for {
								left := (idx << 1) + 1
								if left >= n {
									break
								}
								worst := left
								right := left + 1
								if right < n && rowWorse(h[right], h[left]) {
									worst = right
								}
								if !rowWorse(h[worst], h[idx]) {
									break
								}
								h[idx], h[worst] = h[worst], h[idx]
								idx = worst
							}
							return h
						}

						w1 := 4 * topKCap
						if w1 < 64 {
							w1 = 64
						}
						var stages [2]int
						nStages := 1
						stages[0] = w1
						if w1 < topKProgressiveStage2Width {
							stages[1] = topKProgressiveStage2Width
							nStages = 2
						}

						visitedReady := false
						var visited []uint64
						ensureVisited := func() {
							if visitedReady {
								return
							}
							words := (batch.Rows + 63) >> 6
							if cap(seedScratch.visited) < words {
								seedScratch.visited = make([]uint64, words)
							} else {
								seedScratch.visited = seedScratch.visited[:words]
								clear(seedScratch.visited)
							}
							visited = seedScratch.visited
							visitedReady = true
						}

						for st := 0; st < nStages; st++ {
							w := stages[st]
							var windowWorstRow int
							var exhausted bool
							var selectedRows []int

							// Fast path for non-nullable int64 or DictSorted string sort
							// columns: store (int64 key / sorted dict code, row) inline in
							// a flat slice with zero closure calls and L1-local sifts.
							canUseFlatSortedDict := sortColDictSorted && !sortColNullable && (len(sortCol.DictCodesU32) == batch.Rows || len(sortCol.DictCodes) == batch.Rows)
							if (sortColInt64 && !sortColNullable) || canUseFlatSortedDict {
								ih := seedScratch.intHeap[:0]
								totalUnvisited := 0
								pushIntCand := func(v int64, r int) {
									if len(ih) < w {
										ih = append(ih, topKSeedIntCand{val: v, row: int32(r)})
										idx := len(ih) - 1
										if sortColDesc {
											for idx > 0 {
												p := (idx - 1) >> 1
												if ih[idx].val > ih[p].val || (ih[idx].val == ih[p].val && ih[idx].row <= ih[p].row) {
													break
												}
												ih[p], ih[idx] = ih[idx], ih[p]
												idx = p
											}
										} else {
											for idx > 0 {
												p := (idx - 1) >> 1
												if ih[idx].val < ih[p].val || (ih[idx].val == ih[p].val && ih[idx].row <= ih[p].row) {
													break
												}
												ih[p], ih[idx] = ih[idx], ih[p]
												idx = p
											}
										}
										return
									}
									top := ih[0]
									if sortColDesc {
										if v < top.val || (v == top.val && int32(r) >= top.row) {
											return
										}
										ih[0] = topKSeedIntCand{val: v, row: int32(r)}
										n := len(ih)
										idx := 0
										for {
											l := (idx << 1) + 1
											if l >= n {
												break
											}
											worst := l
											if rt := l + 1; rt < n && (ih[rt].val < ih[l].val || (ih[rt].val == ih[l].val && ih[rt].row > ih[l].row)) {
												worst = rt
											}
											if ih[worst].val > ih[idx].val || (ih[worst].val == ih[idx].val && ih[worst].row <= ih[idx].row) {
												break
											}
											ih[idx], ih[worst] = ih[worst], ih[idx]
											idx = worst
										}
									} else {
										if v > top.val || (v == top.val && int32(r) >= top.row) {
											return
										}
										ih[0] = topKSeedIntCand{val: v, row: int32(r)}
										n := len(ih)
										idx := 0
										for {
											l := (idx << 1) + 1
											if l >= n {
												break
											}
											worst := l
											if rt := l + 1; rt < n && (ih[rt].val > ih[l].val || (ih[rt].val == ih[l].val && ih[rt].row > ih[l].row)) {
												worst = rt
											}
											if ih[worst].val < ih[idx].val || (ih[worst].val == ih[idx].val && ih[worst].row <= ih[idx].row) {
												break
											}
											ih[idx], ih[worst] = ih[worst], ih[idx]
											idx = worst
										}
									}
								}
								if sortColInt64 {
									vals := sortCol.Int64s
									if hasSurviving {
										for _, r := range surviving {
											if visitedReady && (visited[r>>6]&(uint64(1)<<uint(r&63))) != 0 {
												continue
											}
											if hasIntCutoff && ((sortColDesc && vals[r] < intCutoff) || (!sortColDesc && vals[r] > intCutoff)) {
												continue
											}
											totalUnvisited++
											pushIntCand(vals[r], r)
										}
									} else {
										for r := 0; r < batch.Rows; r++ {
											if vis != nil && !vis[r] {
												continue
											}
											if visitedReady && (visited[r>>6]&(uint64(1)<<uint(r&63))) != 0 {
												continue
											}
											if hasIntCutoff && ((sortColDesc && vals[r] < intCutoff) || (!sortColDesc && vals[r] > intCutoff)) {
												continue
											}
											totalUnvisited++
											pushIntCand(vals[r], r)
										}
									}
								} else {
									// DictSorted codes preserve exact lexical order. Out-of-range
									// codes behave as NULL: map to sentinel extreme so NULLS FIRST
									// keeps them best and NULLS LAST keeps them worst.
									nullSentinel := int64(math.MinInt64)
									if sortColDesc != spec.topKBoundNullsLast {
										nullSentinel = math.MaxInt64
									}
									uDictLen := uint64(sortColDictLen)
									if codesU32 := sortCol.DictCodesU32; len(codesU32) == batch.Rows {
										if hasSurviving {
											for _, r := range surviving {
												if visitedReady && (visited[r>>6]&(uint64(1)<<uint(r&63))) != 0 {
													continue
												}
												c64 := int64(codesU32[r])
												if uint64(c64) >= uDictLen {
													if hasSortedCutoffCode && spec.topKBoundNullsLast {
														continue
													}
													c64 = nullSentinel
												} else if hasSortedCutoffCode {
													if sortColDesc {
														if c64 < sortedCutoffCode {
															continue
														}
													} else if c64 >= sortedCutoffCode {
														continue
													}
												}
												totalUnvisited++
												pushIntCand(c64, r)
											}
										} else {
											for r := 0; r < batch.Rows; r++ {
												if vis != nil && !vis[r] {
													continue
												}
												if visitedReady && (visited[r>>6]&(uint64(1)<<uint(r&63))) != 0 {
													continue
												}
												c64 := int64(codesU32[r])
												if uint64(c64) >= uDictLen {
													if hasSortedCutoffCode && spec.topKBoundNullsLast {
														continue
													}
													c64 = nullSentinel
												} else if hasSortedCutoffCode {
													if sortColDesc {
														if c64 < sortedCutoffCode {
															continue
														}
													} else if c64 >= sortedCutoffCode {
														continue
													}
												}
												totalUnvisited++
												pushIntCand(c64, r)
											}
										}
									} else {
										codes64 := sortCol.DictCodes
										if hasSurviving {
											for _, r := range surviving {
												if visitedReady && (visited[r>>6]&(uint64(1)<<uint(r&63))) != 0 {
													continue
												}
												c64 := codes64[r]
												if c64 < 0 || uint64(c64) >= uDictLen {
													if hasSortedCutoffCode && spec.topKBoundNullsLast {
														continue
													}
													c64 = nullSentinel
												} else if hasSortedCutoffCode {
													if sortColDesc {
														if c64 < sortedCutoffCode {
															continue
														}
													} else if c64 >= sortedCutoffCode {
														continue
													}
												}
												totalUnvisited++
												pushIntCand(c64, r)
											}
										} else {
											for r := 0; r < batch.Rows; r++ {
												if vis != nil && !vis[r] {
													continue
												}
												if visitedReady && (visited[r>>6]&(uint64(1)<<uint(r&63))) != 0 {
													continue
												}
												c64 := codes64[r]
												if c64 < 0 || uint64(c64) >= uDictLen {
													if hasSortedCutoffCode && spec.topKBoundNullsLast {
														continue
													}
													c64 = nullSentinel
												} else if hasSortedCutoffCode {
													if sortColDesc {
														if c64 < sortedCutoffCode {
															continue
														}
													} else if c64 >= sortedCutoffCode {
														continue
													}
												}
												totalUnvisited++
												pushIntCand(c64, r)
											}
										}
									}
								}
								seedScratch.intHeap = ih
								if len(ih) == 0 {
									return nil
								}
								windowWorstRow = int(ih[0].row)
								exhausted = totalUnvisited <= w

								// Sort best-first in place (heapsort extraction: pop worst to end).
								n := len(ih)
								for end := n - 1; end > 0; end-- {
									ih[0], ih[end] = ih[end], ih[0]
									idx := 0
									if sortColDesc {
										for {
											l := (idx << 1) + 1
											if l >= end {
												break
											}
											worst := l
											if rt := l + 1; rt < end && (ih[rt].val < ih[l].val || (ih[rt].val == ih[l].val && ih[rt].row > ih[l].row)) {
												worst = rt
											}
											if ih[worst].val > ih[idx].val || (ih[worst].val == ih[idx].val && ih[worst].row <= ih[idx].row) {
												break
											}
											ih[idx], ih[worst] = ih[worst], ih[idx]
											idx = worst
										}
									} else {
										for {
											l := (idx << 1) + 1
											if l >= end {
												break
											}
											worst := l
											if rt := l + 1; rt < end && (ih[rt].val > ih[l].val || (ih[rt].val == ih[l].val && ih[rt].row > ih[l].row)) {
												worst = rt
											}
											if ih[worst].val < ih[idx].val || (ih[worst].val == ih[idx].val && ih[worst].row <= ih[idx].row) {
												break
											}
											ih[idx], ih[worst] = ih[worst], ih[idx]
											idx = worst
										}
									}
								}
								if !exhausted {
									ensureVisited()
								}
								for i := range ih {
									r := int(ih[i].row)
									if i&255 == 0 {
										if err := ctx.Err(); err != nil {
											return recordFatal(err)
										}
										refreshLocalBound()
									}
									if !exhausted {
										visited[r>>6] |= uint64(1) << uint(r&63)
									}
									if directBoundRejectsRow(r) {
										break
									}
									if err := evalLazyRow(r); err != nil {
										return err
									}
								}
							} else {
								h := seedScratch.heapRows[:0]
								totalUnvisited := 0
								if hasSurviving {
									for _, r := range surviving {
										if visitedReady && (visited[r>>6]&(uint64(1)<<uint(r&63))) != 0 {
											continue
										}
										if directBoundRejectsRow(r) {
											continue
										}
										totalUnvisited++
										h = heapPush(h, r, w)
									}
								} else {
									for r := 0; r < batch.Rows; r++ {
										if vis != nil && !vis[r] {
											continue
										}
										if visitedReady && (visited[r>>6]&(uint64(1)<<uint(r&63))) != 0 {
											continue
										}
										if directBoundRejectsRow(r) {
											continue
										}
										totalUnvisited++
										h = heapPush(h, r, w)
									}
								}
								seedScratch.heapRows = h
								if len(h) == 0 {
									return nil
								}
								windowWorstRow = h[0]
								exhausted = totalUnvisited <= w
								selectedRows = h

								// Sort selected window best-first so localHeap fills with the
								// tightest cutoff immediately.
								sort.Slice(selectedRows, func(i, j int) bool {
									return rowWorse(selectedRows[j], selectedRows[i])
								})
								if !exhausted {
									ensureVisited()
								}
								for i, r := range selectedRows {
									if i&255 == 0 {
										if err := ctx.Err(); err != nil {
											return recordFatal(err)
										}
										refreshLocalBound()
									}
									if !exhausted {
										visited[r>>6] |= uint64(1) << uint(r&63)
									}
									if directBoundRejectsRow(r) {
										break
									}
									if err := evalLazyRow(r); err != nil {
										return err
									}
								}
							}
							if exhausted {
								return nil
							}
							refreshLocalBound()
							if (hasIntCutoff || hasStrCutoff) && directBoundRejectsRow(windowWorstRow) {
								// Every unselected row in batch is >= windowWorstRow (ASC) or
								// <= windowWorstRow (DESC), hence strictly worse than the active cutoff.
								return nil
							}
						}

						// Stage 3 fallback: if topKBound is now active, evaluate only the
						// remaining unvisited rows not rejected by directBoundRejectsRow.
						if hasIntCutoff || hasStrCutoff {
							rem := workerMatch[workerID][:0]
							if hasSurviving {
								for _, r := range surviving {
									if visitedReady && (visited[r>>6]&(uint64(1)<<uint(r&63))) != 0 {
										continue
									}
									if !directBoundRejectsRow(r) {
										rem = append(rem, r)
									}
								}
							} else {
								for r := 0; r < batch.Rows; r++ {
									if vis != nil && !vis[r] {
										continue
									}
									if visitedReady && (visited[r>>6]&(uint64(1)<<uint(r&63))) != 0 {
										continue
									}
									if !directBoundRejectsRow(r) {
										rem = append(rem, r)
									}
								}
							}
							workerMatch[workerID] = rem[:0]
							if len(rem) == 0 {
								return nil
							}
							if len(rem) < topKLazyMaxSurviving && (len(rem) < maxDictLen/16 || len(rem) <= 64) {
								for i, r := range rem {
									if i&255 == 0 {
										if err := ctx.Err(); err != nil {
											return recordFatal(err)
										}
										refreshLocalBound()
									}
									if directBoundRejectsRow(r) {
										continue
									}
									if err := evalLazyRow(r); err != nil {
										return err
									}
								}
								return nil
							}
						}

						// Full fallback: build/reuse part-cached LUT and scan unvisited rows.
						luts, order, allTrue, impossible, valid := workerPartLUTs[workerID].evalActiveLUTs(batch, phase1FastFilter, cp.opts.NullSemantics)
						if err := workerPartLUTs[workerID].takeBudgetErr(); err != nil {
							return recordFatal(err)
						}
						if valid {
							if impossible {
								return nil
							}
							if allTrue {
								for r := 0; r < batch.Rows; r++ {
									if r&1023 == 0 {
										if err := ctx.Err(); err != nil {
											return recordFatal(err)
										}
										refreshLocalBound()
									}
									if vis != nil && !vis[r] {
										continue
									}
									if visitedReady && (visited[r>>6]&(uint64(1)<<uint(r&63))) != 0 {
										continue
									}
									if directBoundRejectsRow(r) {
										continue
									}
									if hasDirectOrder {
										if err := considerDirectRow(r, physRowFor(r)); err != nil {
											return err
										}
									} else {
										fillTupleFromColumnBatch(scratch.Tuple[:numPhase1], batch.Columns, r)
										if err := considerRow(r, physRowFor(r)); err != nil {
											return err
										}
									}
								}
								return nil
							}
							matched := evalColumnarDictFilterMaskWithLUTs(batch, phase1FastFilter, luts, order, workerMatch[workerID][:0])
							workerMatch[workerID] = matched[:0]
							for i, r := range matched {
								if i&1023 == 0 {
									if err := ctx.Err(); err != nil {
										return recordFatal(err)
									}
									refreshLocalBound()
								}
								if visitedReady && (visited[r>>6]&(uint64(1)<<uint(r&63))) != 0 {
									continue
								}
								if directBoundRejectsRow(r) {
									continue
								}
								if hasDirectOrder {
									if err := considerDirectRow(r, physRowFor(r)); err != nil {
										return err
									}
								} else {
									fillTupleFromColumnBatch(scratch.Tuple[:numPhase1], batch.Columns, r)
									if err := considerRow(r, physRowFor(r)); err != nil {
										return err
									}
								}
							}
							return nil
						}
					}
				}
				if hasSurviving && validateDictFilterBatch(batch, phase1FastFilter, cp.opts.NullSemantics) {
					pl := &workerPartLUTs[workerID]
					samePartLUT := pl.valid && (batch.Generation != 0 || batch.PartID != 0) &&
						pl.partIdx == batch.PartIdx && pl.gen == batch.Generation && pl.partID == batch.PartID
					if samePartLUT && pl.impossible {
						return nil
					}
					allDictLUTsCached := samePartLUT && len(pl.luts) == len(phase1FastFilter)
					maxDictLen := 0
					hasLightEmptyPred := false
					var activeIntIdxs [8]int
					nActiveInt := 0
					var activeDictIdxs [8]int
					nActiveDict := 0
					var overflowInt []int
					var overflowDict []int
					for pi := range phase1FastFilter {
						p := &phase1FastFilter[pi]
						if fastPredAlwaysTrue(batch, p, cp.opts.NullSemantics) {
							continue
						}
						if isDictPredKind(p.kind) {
							col := &batch.Columns[p.slotIdx]
							if isLightDictEmptyPred(col, p) {
								if p.kind == colPredDictEq && col.DictEmptyCode < 0 {
									return nil
								}
								if p.kind == colPredDictNeq && col.DictEmptyCode < 0 && col.Valid == nil && col.Missing == nil {
									continue
								}
								hasLightEmptyPred = true
							} else {
								dLen := dictColumnLen(col)
								if dLen > maxDictLen {
									maxDictLen = dLen
								}
								if allDictLUTsCached && len(pl.luts[pi]) != dLen {
									allDictLUTsCached = false
								}
							}
							if nActiveDict < len(activeDictIdxs) {
								activeDictIdxs[nActiveDict] = pi
								nActiveDict++
							} else {
								overflowDict = append(overflowDict, pi)
							}
						} else if !preIntEval {
							if nActiveInt < len(activeIntIdxs) {
								activeIntIdxs[nActiveInt] = pi
								nActiveInt++
							} else {
								overflowInt = append(overflowInt, pi)
							}
						}
					}

					if allDictLUTsCached {
						hasDirectOrder := len(directOrderSlots) == len(spec.phase1OrderBy)
						for i, r := range surviving {
							if i&255 == 0 {
								if err := ctx.Err(); err != nil {
									return recordFatal(err)
								}
								refreshLocalBound()
							}
							if directBoundRejectsRow(r) {
								continue
							}
							pass := true
							for j := 0; j < nActiveInt; j++ {
								p := &phase1FastFilter[activeIntIdxs[j]]
								col := &batch.Columns[p.slotIdx]
								if (col.Valid != nil || col.Missing != nil) && columnarRowIsNullOrMissing(col, r) {
									pass = false
									break
								}
								if !matchIntPredVal(col.Int64s[r], p) {
									pass = false
									break
								}
							}
							if pass && len(overflowInt) > 0 {
								for _, pi := range overflowInt {
									p := &phase1FastFilter[pi]
									col := &batch.Columns[p.slotIdx]
									if (col.Valid != nil || col.Missing != nil) && columnarRowIsNullOrMissing(col, r) {
										pass = false
										break
									}
									if !matchIntPredVal(col.Int64s[r], p) {
										pass = false
										break
									}
								}
							}
							if !pass {
								continue
							}
							for j := 0; j < nActiveDict; j++ {
								pi := activeDictIdxs[j]
								p := &phase1FastFilter[pi]
								col := &batch.Columns[p.slotIdx]
								if (col.Valid != nil || col.Missing != nil) && columnarRowIsNullOrMissing(col, r) {
									pass = false
									break
								}
								if isLightDictEmptyPred(col, p) {
									if !rowMatchesDictEmptyPred(col, p.kind == colPredDictEq, r) {
										pass = false
										break
									}
									continue
								}
								c, ok := colDictCodeAt(col, r)
								lut := pl.luts[pi]
								if !ok || c < 0 || int(c) >= len(lut) || lut[c] == 0 {
									pass = false
									break
								}
							}
							if pass && len(overflowDict) > 0 {
								for _, pi := range overflowDict {
									p := &phase1FastFilter[pi]
									col := &batch.Columns[p.slotIdx]
									if (col.Valid != nil || col.Missing != nil) && columnarRowIsNullOrMissing(col, r) {
										pass = false
										break
									}
									if isLightDictEmptyPred(col, p) {
										if !rowMatchesDictEmptyPred(col, p.kind == colPredDictEq, r) {
											pass = false
											break
										}
										continue
									}
									c, ok := colDictCodeAt(col, r)
									lut := pl.luts[pi]
									if !ok || c < 0 || int(c) >= len(lut) || lut[c] == 0 {
										pass = false
										break
									}
								}
							}
							if !pass {
								continue
							}
							if hasDirectOrder {
								if err := considerDirectRow(r, physRowFor(r)); err != nil {
									return err
								}
							} else {
								fillTupleFromColumnBatch(scratch.Tuple[:numPhase1], batch.Columns, r)
								if err := considerRow(r, physRowFor(r)); err != nil {
									return err
								}
							}
						}
						return nil
					}

					// Check total lazy dict evaluations already done on this part so we
					// automatically switch to a cached SIMD part LUT if many granules
					// of the same part each emit lots of surviving rows.
					memos := workerLazyMemos[workerID]
					partLazyMisses := 0
					if len(memos) == len(phase1FastFilter) {
						for j := 0; j < nActiveDict; j++ {
							m := &memos[activeDictIdxs[j]]
							if m.partIdx == batch.PartIdx && m.gen == batch.Generation && m.partID == batch.PartID && m.stamp != 0 {
								partLazyMisses += m.misses
							}
						}
						for _, pi := range overflowDict {
							m := &memos[pi]
							if m.partIdx == batch.PartIdx && m.gen == batch.Generation && m.partID == batch.PartID && m.stamp != 0 {
								partLazyMisses += m.misses
							}
						}
					}

					useLazy := len(surviving) < topKLazyMaxSurviving &&
						partLazyMisses < topKLazyMaxPartMisses &&
						(maxDictLen == 0 || len(surviving) < maxDictLen/16 || len(surviving) <= 64 || (hasLightEmptyPred && maxDictLen == 0))
					if useLazy {
						if maxDictLen > 0 && len(memos) < len(phase1FastFilter) {
							memos = make([]topKLazyDictPredMemo, len(phase1FastFilter))
							workerLazyMemos[workerID] = memos
						}
						hasDirectOrder := len(directOrderSlots) == len(spec.phase1OrderBy)
						for i, r := range surviving {
							if i&255 == 0 {
								if err := ctx.Err(); err != nil {
									return recordFatal(err)
								}
								refreshLocalBound()
							}
							if directBoundRejectsRow(r) {
								continue
							}
							pass := true
							for j := 0; j < nActiveInt; j++ {
								p := &phase1FastFilter[activeIntIdxs[j]]
								col := &batch.Columns[p.slotIdx]
								if (col.Valid != nil || col.Missing != nil) && columnarRowIsNullOrMissing(col, r) {
									pass = false
									break
								}
								if !matchIntPredVal(col.Int64s[r], p) {
									pass = false
									break
								}
							}
							if pass && len(overflowInt) > 0 {
								for _, pi := range overflowInt {
									p := &phase1FastFilter[pi]
									col := &batch.Columns[p.slotIdx]
									if (col.Valid != nil || col.Missing != nil) && columnarRowIsNullOrMissing(col, r) {
										pass = false
										break
									}
									if !matchIntPredVal(col.Int64s[r], p) {
										pass = false
										break
									}
								}
							}
							if !pass {
								continue
							}
							for j := 0; j < nActiveDict; j++ {
								pi := activeDictIdxs[j]
								p := &phase1FastFilter[pi]
								col := &batch.Columns[p.slotIdx]
								if (col.Valid != nil || col.Missing != nil) && columnarRowIsNullOrMissing(col, r) {
									pass = false
									break
								}
								if isLightDictEmptyPred(col, p) {
									if !rowMatchesDictEmptyPred(col, p.kind == colPredDictEq, r) {
										pass = false
										break
									}
									continue
								}
								dLen := dictColumnLen(col)
								c, ok := colDictCodeAt(col, r)
								if !ok || !memos[pi].eval(batch, col, p, c, dLen) {
									pass = false
									break
								}
							}
							if pass && len(overflowDict) > 0 {
								for _, pi := range overflowDict {
									p := &phase1FastFilter[pi]
									col := &batch.Columns[p.slotIdx]
									if (col.Valid != nil || col.Missing != nil) && columnarRowIsNullOrMissing(col, r) {
										pass = false
										break
									}
									if isLightDictEmptyPred(col, p) {
										if !rowMatchesDictEmptyPred(col, p.kind == colPredDictEq, r) {
											pass = false
											break
										}
										continue
									}
									dLen := dictColumnLen(col)
									c, ok := colDictCodeAt(col, r)
									if !ok || !memos[pi].eval(batch, col, p, c, dLen) {
										pass = false
										break
									}
								}
							}
							if !pass {
								continue
							}
							if hasDirectOrder {
								if err := considerDirectRow(r, physRowFor(r)); err != nil {
									return err
								}
							} else {
								fillTupleFromColumnBatch(scratch.Tuple[:numPhase1], batch.Columns, r)
								if err := considerRow(r, physRowFor(r)); err != nil {
									return err
								}
							}
						}
						return nil
					}
				}
			}

			var matched []int
			var ok bool
			useAllRows := false
			if allPredsTrue {
				if batch.Visible == nil {
					useAllRows = true
				} else {
					matched = fillAllVisibleRowIndices(batch, workerMatch[workerID][:0])
				}
				ok = true
			} else if luts, order, cached := preFilter.consumeCachedActiveLUTs(workerID, batch); cached {
				matched = evalColumnarDictFilterMaskWithLUTs(batch, phase1FastFilter, luts, order, workerMatch[workerID][:0])
				ok = true
			} else if fastFilterHasDictPred(phase1FastFilter) {
				luts, order, allTrue, impossible, valid := workerPartLUTs[workerID].evalActiveLUTs(batch, phase1FastFilter, cp.opts.NullSemantics)
				if err := workerPartLUTs[workerID].takeBudgetErr(); err != nil {
					return recordFatal(err)
				}
				if valid {
					if allTrue {
						if batch.Visible == nil {
							useAllRows = true
						} else {
							matched = fillAllVisibleRowIndices(batch, workerMatch[workerID][:0])
						}
					} else if impossible {
						matched = workerMatch[workerID][:0]
					} else {
						matched = evalColumnarDictFilterMaskWithLUTs(batch, phase1FastFilter, luts, order, workerMatch[workerID][:0])
					}
					ok = true
				}
			} else {
				matched, ok = evalColumnarDictFilterMask(batch, phase1FastFilter, workerMatch[workerID][:0], &workerLUT[workerID], cp.opts.NullSemantics)
			}
			if ok {
				if !useAllRows {
					workerMatch[workerID] = matched[:0]
				}
				if !hasAnyPreFilter {
					visCount := columnarBatchVisibleRows(batch)
					if n := scanCount.Add(visCount); maxScan > 0 && n > maxScan {
						return recordFatal(ErrScanLimitExceeded)
					}
				}
				hasDirectOrder := len(directOrderSlots) == len(spec.phase1OrderBy) && !hasResidualFilter
				if useAllRows {
					for r := 0; r < batch.Rows; r++ {
						if r&1023 == 0 {
							if err := ctx.Err(); err != nil {
								return recordFatal(err)
							}
							refreshLocalBound()
						}
						if directBoundRejectsRow(r) {
							continue
						}
						if hasDirectOrder {
							if err := considerDirectRow(r, physRowFor(r)); err != nil {
								return err
							}
						} else {
							fillTupleFromColumnBatch(scratch.Tuple[:numPhase1], batch.Columns, r)
							if hasResidualFilter {
								pass, rErr := evalResidualExprs(spec.phase1ResidualFilter, scratch.Tuple[:numPhase1], emptyMeta, &scratch.RowArena, cp.opts.NullSemantics)
								if rErr != nil {
									return recordFatal(rErr)
								}
								if !pass {
									scratch.RowArena.Reset()
									continue
								}
							}
							if err := considerRow(r, physRowFor(r)); err != nil {
								return err
							}
						}
					}
				} else {
					for i, r := range matched {
						if i&1023 == 0 {
							if err := ctx.Err(); err != nil {
								return recordFatal(err)
							}
							refreshLocalBound()
						}
						if directBoundRejectsRow(r) {
							continue
						}
						if hasDirectOrder {
							if err := considerDirectRow(r, physRowFor(r)); err != nil {
								return err
							}
						} else {
							fillTupleFromColumnBatch(scratch.Tuple[:numPhase1], batch.Columns, r)
							if hasResidualFilter {
								pass, rErr := evalResidualExprs(spec.phase1ResidualFilter, scratch.Tuple[:numPhase1], emptyMeta, &scratch.RowArena, cp.opts.NullSemantics)
								if rErr != nil {
									return recordFatal(rErr)
								}
								if !pass {
									scratch.RowArena.Reset()
									continue
								}
							}
							if err := considerRow(r, physRowFor(r)); err != nil {
								return err
							}
						}
					}
				}
				return nil
			}
		}

		// General Phase-1 columnar scan loop.
		hasDirectOrder := len(directOrderSlots) == len(spec.phase1OrderBy)
		var localScanned int64
		for r := 0; r < batch.Rows; r++ {
			if r&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return recordFatal(err)
				}
				refreshLocalBound()
			}
			if batch.Visible != nil && !batch.Visible[r] {
				continue
			}
			if !hasAnyPreFilter {
				localScanned++
				if maxScan > 0 && scanCount.Add(1) > maxScan {
					return recordFatal(ErrScanLimitExceeded)
				}
			}
			if directBoundRejectsRow(r) {
				continue
			}
			if spec.phase1Filter == nil && hasDirectOrder {
				if err := considerDirectRow(r, physRowFor(r)); err != nil {
					return err
				}
				continue
			}
			if spec.phase1Filter != nil && batchHasLightDictOnlyColumn(batch) {
				return recordFatal(collections.ErrColumnQueryPlanUnsupported)
			}
			fillTupleFromColumnBatch(scratch.Tuple[:numPhase1], batch.Columns, r)
			if spec.phase1Filter != nil {
				ok, fErr := spec.phase1Filter.EvalBool(scratch.Tuple[:numPhase1], emptyMeta, &scratch.RowArena, cp.opts.NullSemantics)
				if fErr != nil {
					return recordFatal(fErr)
				}
				if !ok {
					scratch.RowArena.Reset()
					continue
				}
			}
			if err := considerRow(r, physRowFor(r)); err != nil {
				return err
			}
		}
		if !hasAnyPreFilter && maxScan <= 0 {
			scanCount.Add(localScanned)
		}
		return nil
	})
	if fe := fatalErr.Load(); fe != nil {
		err = *fe
	}
	if err != nil {
		if errors.Is(err, collections.ErrColumnQueryPlanUnsupported) {
			meta := cp.col.MetaView()
			if meta.Options.ColumnStore != nil && meta.Options.ColumnStore.OmitPrimaryKeyIndex &&
				strings.Contains(err.Error(), "requires active column manifest") {
				stats.PrimaryDocsRead = 0
				stats.FullDocsMaterialized = 0
				return nil, nil
			}
			stats.Route = RouteParallelProjectedScan
			return cp.execParallelProjectedScan(ctx, stats)
		}
		return nil, err
	}

	// Merge per-worker Top-(Offset+Limit) heaps into a global Top-(Offset+Limit) heap.
	merged := &colLateTopNHeap{
		limit:        topKCap,
		orderBy:      spec.phase1OrderBy,
		semantics:    cp.opts.NullSemantics,
		tieBreakByID: includeDocIDs,
	}
	for _, lh := range workerHeaps {
		if lh == nil {
			continue
		}
		for i := range lh.entries {
			merged.push(lh.entries[i])
		}
	}

	winners := merged.entries
	sort.Slice(winners, func(i, j int) bool {
		return merged.cmp(winners[i], winners[j]) < 0
	})

	phase1Mem := totalMem.Load()
	if cp.plan.Offset >= len(winners) {
		stats.RowsExamined = scanCount.Load()
		stats.PrimaryDocsRead = 0
		stats.FullDocsMaterialized = 0
		if phase1Mem > stats.MemoryBytesUsed {
			stats.MemoryBytesUsed = phase1Mem
		}
		recordColumnarScanStats(stats, scanStats)
		notifyColumnarPreFilterStatsHook(scanStats)
		return nil, nil
	}
	winners = winners[cp.plan.Offset:]
	if len(winners) > cp.plan.Limit {
		winners = winners[:cp.plan.Limit]
	}
	if len(winners) == 0 {
		stats.RowsExamined = scanCount.Load()
		stats.PrimaryDocsRead = 0
		stats.FullDocsMaterialized = 0
		if phase1Mem > stats.MemoryBytesUsed {
			stats.MemoryBytesUsed = phase1Mem
		}
		recordColumnarScanStats(stats, scanStats)
		notifyColumnarPreFilterStatsHook(scanStats)
		return nil, nil
	}

	// Copy surviving winners into a compact slice and release the merged heap
	// backing array + per-worker heaps so OFFSET-discarded keys/IDs become
	// immediately GC-eligible before Phase 2 budgeting and fetching.
	surviving := make([]colLateTopNEntry, len(winners))
	copy(surviving, winners)
	clear(merged.entries)
	merged.entries = nil
	winners = surviving
	workerHeaps = nil
	preFilter.release()
	for i := range workerPartLUTs {
		workerPartLUTs[i].release()
	}

	// Phase 2: Group winning (Generation, PartID, rowIdx) coordinates by part
	// and fetch ONLY the remaining output columns for those specific rows.
	type partKey struct {
		generation uint64
		partID     uint64
	}
	type partWinnerRef struct {
		rowIdx    int
		winnerIdx int
	}
	partIndex := make(map[partKey]int, len(winners))
	var partOrder []partKey
	var partGroups [][]partWinnerRef
	for wi, w := range winners {
		pk := partKey{generation: w.coord.generation, partID: w.coord.partID}
		idx, ok := partIndex[pk]
		if !ok {
			idx = len(partOrder)
			partIndex[pk] = idx
			partOrder = append(partOrder, pk)
			partGroups = append(partGroups, nil)
		}
		partGroups[idx] = append(partGroups[idx], partWinnerRef{rowIdx: w.coord.rowIdx, winnerIdx: wi})
	}

	winnerReqIdx := make([]int, len(winners))
	winnerPosInReq := make([]int, len(winners))
	partReqs := make([]collections.ColumnarPartRowRequest, len(partOrder))
	for gi, pk := range partOrder {
		grp := partGroups[gi]
		sort.Slice(grp, func(i, j int) bool {
			return grp[i].rowIdx < grp[j].rowIdx
		})
		rows := make([]int, len(grp))
		for pos, ref := range grp {
			rows[pos] = ref.rowIdx
			winnerReqIdx[ref.winnerIdx] = gi
			winnerPosInReq[ref.winnerIdx] = pos
		}
		partReqs[gi] = collections.ColumnarPartRowRequest{
			Generation: pk.generation,
			PartID:     pk.partID,
			Rows:       rows,
		}
	}

	var winnersMem int64
	for i := range winners {
		if maxMem > 0 {
			compactWinnerEntry(&winners[i])
		}
		winnersMem += winners[i].bytes
	}
	if maxMem > 0 && winnersMem > maxMem {
		return nil, ErrMemoryLimitExceeded
	}

	var fetchedBatches []collections.ColumnarPartRowBatch
	var fetchBytes int64
	if len(spec.phase2Cols) > 0 {
		var fetchMaxMem int64
		if maxMem > 0 {
			fetchMaxMem = maxMem - winnersMem
			if fetchMaxMem <= 0 {
				return nil, ErrMemoryLimitExceeded
			}
		}
		var fetchStats collections.ColumnarRowFetchStats
		var fErr error
		fetchOpts := collections.ColumnarRowFetchOptions{
			ReadIntegrity:  collections.ColumnAssetReadIntegrityCachedVerify,
			MaxMemoryBytes: fetchMaxMem,
			Workers:        workers,
		}
		if lateTopNProgressiveSeedDisable.Load() {
			fetchOpts.ReadIntegrity = collections.ColumnAssetReadIntegrityVerify
			fetchOpts.Workers = 1
		}
		fetchedBatches, fetchStats, fErr = cp.col.FetchProjectedColumnRows(ctx, spec.phase2Cols, partReqs, fetchOpts)
		if fErr != nil {
			if errors.Is(fErr, collections.ErrColumnRowFetchMemoryLimitExceeded) {
				return nil, ErrMemoryLimitExceeded
			}
			if errors.Is(fErr, collections.ErrColumnPartNotFound) || errors.Is(fErr, collections.ErrColumnQueryPlanUnsupported) {
				// Concurrent compaction replaced a part between Phase 1 and Phase 2;
				// fall back fail-closed to single-phase execColumnarRows.
				return cp.execColumnarRows(ctx, workers, maxMem, maxScan, stats)
			}
			return nil, fErr
		}
		fetchBytes = fetchStats.BytesAllocated
	}

	outScratch := AcquireExecutorScratch(maxMem)
	defer outScratch.Release()
	outScratch.EnsureTuple(cp.totalRowSlots)

	rows := make([]Row, 0, len(winners))
	outMem := winnersMem + fetchBytes
	if maxMem > 0 && outMem > maxMem {
		return nil, ErrMemoryLimitExceeded
	}
	for wi, w := range winners {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		clear(outScratch.Tuple[:cp.totalRowSlots])

		// Populate direct-field ORDER BY slots already captured in Phase 1.
		for oi, fullSlot := range spec.orderKeyToFullSlot {
			if fullSlot >= 0 && fullSlot < cp.totalRowSlots && oi < len(w.keys) {
				outScratch.Tuple[fullSlot] = w.keys[oi]
			}
		}

		// Populate remaining output columns fetched in Phase 2.
		if len(spec.phase2Cols) > 0 {
			b := &fetchedBatches[winnerReqIdx[wi]]
			pos := winnerPosInReq[wi]
			for p2Idx, fullSlot := range spec.phase2FullSlots {
				outScratch.Tuple[fullSlot] = fillSingleValueFromProjectedColumn(&b.Columns[p2Idx], pos)
			}
		}

		var outVals []Value
		var rowBytes int64
		var rowID []byte
		if !cp.opts.OmitRowID && len(w.id) > 0 {
			rowID = w.id
			rowBytes += int64(len(rowID))
		}
		if len(cp.postProject) > 0 {
			outVals = make([]Value, len(cp.postProject))
			rowBytes += int64(len(outVals)) * valueElemSize
			for pi, pp := range cp.postProject {
				v, pErr := pp.expr.Eval(outScratch.Tuple, emptyMeta, &outScratch.RowArena, cp.opts.NullSemantics)
				if pErr != nil {
					return nil, pErr
				}
				outVals[pi] = CloneValueOwned(v)
				rowBytes += ValueApproxBytes(outVals[pi])
			}
		} else {
			outVals = make([]Value, len(cp.projectedFields))
			rowBytes += int64(len(outVals)) * valueElemSize
			for pi := range cp.projectedFields {
				outVals[pi] = CloneValueOwned(outScratch.Tuple[pi])
				rowBytes += ValueApproxBytes(outVals[pi])
			}
		}
		outMem += rowBytes
		if maxMem > 0 && outMem > maxMem {
			return nil, ErrMemoryLimitExceeded
		}
		rows = append(rows, Row{
			ID:      rowID,
			Columns: cp.outputCols,
			Values:  outVals,
		})
		outScratch.RowArena.Reset()
	}

	stats.RowsExamined = scanCount.Load()
	stats.PrimaryDocsRead = 0
	stats.FullDocsMaterialized = 0
	if phase1Mem > stats.MemoryBytesUsed {
		stats.MemoryBytesUsed = phase1Mem
	}
	if outMem > stats.MemoryBytesUsed {
		stats.MemoryBytesUsed = outMem
	}
	recordColumnarScanStats(stats, scanStats)
	notifyColumnarPreFilterStatsHook(scanStats)
	return rows, nil
}

type dictStringTopKEntry struct {
	val   string
	count int64
	bytes int64
}

// dictStringTopKHeap maintains a bounded weighted max-heap (worst-first in sort
// order) covering at least limit rows with exact multiplicity.
type dictStringTopKHeap struct {
	limit      int64
	desc       bool
	totalCount int64
	entries    []dictStringTopKEntry
	// valIdx maps retained string values to their index in entries once
	// len(entries) exceeds dictStringTopKLinearCoalesceMax, keeping duplicate
	// coalescing O(1) for large LIMIT/OFFSET without allocating a map for small K.
	valIdx map[string]int
}

const dictStringTopKLinearCoalesceMax = 32

func (h *dictStringTopKHeap) worseThan(a, b string) bool {
	if h.desc {
		return a < b
	}
	return a > b
}

func dictStringBytesRejectedByCutoff(cand []byte, cutoff string, cutoffFirst byte, cutoffHasFirst bool, desc bool) bool {
	if !desc {
		// ASC: keep smallest; reject cand >= cutoff.
		if !cutoffHasFirst {
			return true
		}
		if len(cand) == 0 {
			return false
		}
		if cand[0] > cutoffFirst {
			return true
		}
		if cand[0] < cutoffFirst {
			return false
		}
		return string(cand) >= cutoff
	}
	// DESC: keep largest; reject cand <= cutoff.
	if len(cand) == 0 {
		return true
	}
	if !cutoffHasFirst {
		return false
	}
	if cand[0] < cutoffFirst {
		return true
	}
	if cand[0] > cutoffFirst {
		return false
	}
	return string(cand) <= cutoff
}

// dictStringBytesStrictlyWorseThanCutoff reports whether cand is strictly worse
// than cutoff in sort order (cand < cutoff for DESC, cand > cutoff for ASC).
// Strict inequality preserves exact tie-breaking on secondary sort keys and
// DocID for multi-column Top-N.
func dictStringBytesStrictlyWorseThanCutoff(cand []byte, cutoff string, cutoffFirst byte, cutoffHasFirst bool, desc bool) bool {
	if !desc {
		// ASC: keep smallest; reject cand > cutoff.
		if !cutoffHasFirst {
			return len(cand) > 0
		}
		if len(cand) == 0 {
			return false
		}
		if cand[0] > cutoffFirst {
			return true
		}
		if cand[0] < cutoffFirst {
			return false
		}
		return string(cand) > cutoff
	}
	// DESC: keep largest; reject cand < cutoff.
	if !cutoffHasFirst {
		return false
	}
	if len(cand) == 0 {
		return true
	}
	if cand[0] < cutoffFirst {
		return true
	}
	if cand[0] > cutoffFirst {
		return false
	}
	return string(cand) < cutoff
}

func (h *dictStringTopKHeap) canRejectBytes(cand []byte) bool {
	if h.totalCount < h.limit || len(h.entries) == 0 {
		return false
	}
	worst := h.entries[0].val
	var first byte
	hasFirst := len(worst) > 0
	if hasFirst {
		first = worst[0]
	}
	return dictStringBytesRejectedByCutoff(cand, worst, first, hasFirst, h.desc)
}

func (h *dictStringTopKHeap) canRejectString(cand string) bool {
	if h.totalCount < h.limit || len(h.entries) == 0 {
		return false
	}
	worst := h.entries[0].val
	if h.desc {
		return cand <= worst
	}
	return cand >= worst
}

func (h *dictStringTopKHeap) push(
	val string,
	count int64,
	maxMem int64,
	totalMem *atomic.Int64,
	peakMem *atomic.Int64,
) (tightened bool, worst string, err error) {
	if h.limit <= 0 || count <= 0 {
		return false, "", nil
	}
	if count > h.limit {
		count = h.limit
	}
	if h.canRejectString(val) {
		return false, "", nil
	}
	prevFull := h.totalCount >= h.limit && len(h.entries) > 0
	var prevWorst string
	if prevFull {
		prevWorst = h.entries[0].val
	}
	// Coalesce repeated values (e.g. across ZeroCopyGranules of the same part)
	// before charging memory so identical strings share one heap entry.
	// Uses O(1) indexed lookup once the heap exceeds dictStringTopKLinearCoalesceMax.
	existingIdx := -1
	if h.valIdx != nil {
		if idx, ok := h.valIdx[val]; ok {
			existingIdx = idx
		}
	} else {
		for i := range h.entries {
			if h.entries[i].val == val {
				existingIdx = i
				break
			}
		}
	}
	if existingIdx >= 0 {
		add := count
		if h.entries[existingIdx].count+add > h.limit {
			add = h.limit - h.entries[existingIdx].count
		}
		if add > 0 {
			h.entries[existingIdx].count += add
			h.totalCount += add
		}
		for len(h.entries) > 0 && h.totalCount-h.entries[0].count >= h.limit {
			evicted := h.popRoot()
			h.totalCount -= evicted.count
			if totalMem != nil && evicted.bytes > 0 {
				totalMem.Add(-evicted.bytes)
			}
		}
		if h.totalCount >= h.limit && len(h.entries) > 0 {
			curWorst := h.entries[0].val
			if !prevFull || curWorst != prevWorst {
				return true, curWorst, nil
			}
		}
		return false, "", nil
	}
	entryBytes := int64(len(val)) + 48
	if totalMem != nil {
		cur := totalMem.Add(entryBytes)
		if maxMem > 0 && cur > maxMem {
			// Check whether immediate eviction of worst entries keeps totalMem within maxMem.
			evictBytes := int64(0)
			if len(h.entries) > 0 && h.totalCount+count-h.entries[0].count >= h.limit {
				evictBytes = h.entries[0].bytes
			}
			if cur-evictBytes > maxMem {
				totalMem.Add(-entryBytes)
				return false, "", ErrMemoryLimitExceeded
			}
		}
		if peakMem != nil {
			globalIntDistinctRecordPeak(peakMem, cur)
		}
	}
	if h.valIdx == nil && len(h.entries) >= dictStringTopKLinearCoalesceMax {
		h.valIdx = make(map[string]int, len(h.entries)*2)
		for i, e := range h.entries {
			h.valIdx[e.val] = i
		}
	}
	newIdx := len(h.entries)
	h.entries = append(h.entries, dictStringTopKEntry{val: val, count: count, bytes: entryBytes})
	if h.valIdx != nil {
		h.valIdx[val] = newIdx
	}
	h.totalCount += count
	h.siftUp(newIdx)
	for len(h.entries) > 0 && h.totalCount-h.entries[0].count >= h.limit {
		evicted := h.popRoot()
		h.totalCount -= evicted.count
		if totalMem != nil && evicted.bytes > 0 {
			totalMem.Add(-evicted.bytes)
		}
	}
	if h.totalCount >= h.limit && len(h.entries) > 0 {
		curWorst := h.entries[0].val
		if !prevFull || curWorst != prevWorst {
			return true, curWorst, nil
		}
	}
	return false, "", nil
}

func (h *dictStringTopKHeap) popRoot() dictStringTopKEntry {
	root := h.entries[0]
	if h.valIdx != nil {
		delete(h.valIdx, root.val)
	}
	last := len(h.entries) - 1
	h.entries[0] = h.entries[last]
	h.entries[last] = dictStringTopKEntry{}
	h.entries = h.entries[:last]
	if len(h.entries) > 0 {
		if h.valIdx != nil {
			h.valIdx[h.entries[0].val] = 0
		}
		h.siftDown(0)
	}
	return root
}

func (h *dictStringTopKHeap) siftUp(idx int) {
	for idx > 0 {
		parent := (idx - 1) / 2
		if !h.worseThan(h.entries[idx].val, h.entries[parent].val) {
			break
		}
		h.entries[parent], h.entries[idx] = h.entries[idx], h.entries[parent]
		if h.valIdx != nil {
			h.valIdx[h.entries[parent].val] = parent
			h.valIdx[h.entries[idx].val] = idx
		}
		idx = parent
	}
}

func (h *dictStringTopKHeap) siftDown(idx int) {
	n := len(h.entries)
	for {
		left := 2*idx + 1
		if left >= n {
			break
		}
		worst := left
		right := left + 1
		if right < n && h.worseThan(h.entries[right].val, h.entries[left].val) {
			worst = right
		}
		if !h.worseThan(h.entries[worst].val, h.entries[idx].val) {
			break
		}
		h.entries[idx], h.entries[worst] = h.entries[worst], h.entries[idx]
		if h.valIdx != nil {
			h.valIdx[h.entries[idx].val] = idx
			h.valIdx[h.entries[worst].val] = worst
		}
		idx = worst
	}
}

type dictStringBoundVal struct {
	s        string
	first    byte
	hasFirst bool
}

type dictStringSharedBound struct {
	desc bool
	mu   sync.Mutex
	cur  atomic.Pointer[dictStringBoundVal]
}

func (b *dictStringSharedBound) update(s string) {
	if cur := b.cur.Load(); cur != nil {
		if (b.desc && s <= cur.s) || (!b.desc && s >= cur.s) {
			return
		}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if cur := b.cur.Load(); cur != nil {
		if (b.desc && s <= cur.s) || (!b.desc && s >= cur.s) {
			return
		}
	}
	v := &dictStringBoundVal{s: s, hasFirst: len(s) > 0}
	if v.hasFirst {
		v.first = s[0]
	}
	b.cur.Store(v)
}

func (b *dictStringSharedBound) rejectsBytes(cand []byte) bool {
	cur := b.cur.Load()
	if cur == nil {
		return false
	}
	return dictStringBytesRejectedByCutoff(cand, cur.s, cur.first, cur.hasFirst, b.desc)
}

// sortedDictLowerBoundString returns the smallest index i in [0, n] such that
// dict[i] >= target (or n if all entries are < target).
// Requires len(offsets) >= n+1 and dict entries in [0, n) sorted non-decreasing.
func sortedDictLowerBoundString(arena []byte, offsets []uint32, n int, target string) int {
	lo, hi := 0, n
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if string(arena[offsets[mid]:offsets[mid+1]]) < target {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

// sortedDictUpperBoundString returns the smallest index i in [0, n] such that
// dict[i] > target (or n if all entries are <= target).
// Requires len(offsets) >= n+1 and dict entries in [0, n) sorted non-decreasing.
func sortedDictUpperBoundString(arena []byte, offsets []uint32, n int, target string) int {
	lo, hi := 0, n
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if string(arena[offsets[mid]:offsets[mid+1]]) <= target {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

// sortedDictEqualRangeBytes returns the contiguous subrange [eqLo, eqHi) inside
// [lo, hi) of all dictionary entries equal to target. Returns (lo, lo) if
// target does not appear in [lo, hi).
// Requires 0 <= lo <= hi <= len(offsets)-1 and dict entries in [lo, hi) sorted non-decreasing.
func sortedDictEqualRangeBytes(arena []byte, offsets []uint32, lo, hi int, target []byte) (int, int) {
	if lo >= hi {
		return lo, lo
	}
	if bytes.Compare(target, arena[offsets[lo]:offsets[lo+1]]) < 0 ||
		bytes.Compare(target, arena[offsets[hi-1]:offsets[hi]]) > 0 {
		return lo, lo
	}
	l, r := lo, hi
	for l < r {
		mid := int(uint(l+r) >> 1)
		if bytes.Compare(arena[offsets[mid]:offsets[mid+1]], target) < 0 {
			l = mid + 1
		} else {
			r = mid
		}
	}
	eqLo := l
	if eqLo >= hi || !bytes.Equal(arena[offsets[eqLo]:offsets[eqLo+1]], target) {
		return lo, lo
	}
	l, r = eqLo+1, hi
	for l < r {
		mid := int(uint(l+r) >> 1)
		if bytes.Compare(arena[offsets[mid]:offsets[mid+1]], target) <= 0 {
			l = mid + 1
		} else {
			r = mid
		}
	}
	return eqLo, l
}

// sortedDictSelectExtremeWindow selects up to window extreme matching codes
// from the sorted code set [rangeLo, skipLo) U [skipHi, rangeHi) (smallest
// first for ASC, largest first for DESC). Returns two disjoint ranges
// [aStart, aEnd) <= [bStart, bEnd) and coversAll=true when every matching code
// in [rangeLo, skipLo) U [skipHi, rangeHi) is included in the returned window.
func sortedDictSelectExtremeWindow(
	rangeLo, rangeHi, skipLo, skipHi, window int,
	desc bool,
) (aStart, aEnd, bStart, bEnd int, coversAll bool) {
	matchCount := (skipLo - rangeLo) + (rangeHi - skipHi)
	if matchCount <= 0 || window <= 0 {
		return 0, 0, 0, 0, matchCount <= 0
	}
	if window >= matchCount {
		return rangeLo, skipLo, skipHi, rangeHi, true
	}
	if desc {
		lenB := rangeHi - skipHi
		if lenB >= window {
			return 0, 0, rangeHi - window, rangeHi, false
		}
		bStart, bEnd = skipHi, rangeHi
		rem := window - lenB
		aEnd = skipLo
		aStart = skipLo - rem
		if aStart < rangeLo {
			aStart = rangeLo
		}
		return aStart, aEnd, bStart, bEnd, false
	}
	lenA := skipLo - rangeLo
	if lenA >= window {
		return rangeLo, rangeLo + window, 0, 0, false
	}
	aStart, aEnd = rangeLo, skipLo
	rem := window - lenA
	bStart = skipHi
	bEnd = skipHi + rem
	if bEnd > rangeHi {
		bEnd = rangeHi
	}
	return aStart, aEnd, bStart, bEnd, false
}

// countSortedDictExtremeWindow counts occurrences of codes inside the sorted
// extreme window [aStart, aEnd) U [bStart, bEnd) into winCounts (length
// (aEnd-aStart)+(bEnd-bStart)) and returns the total matched row count.
func countSortedDictExtremeWindow[C ~int64 | ~uint32](
	codes []C,
	aStart, aEnd, bStart, bEnd int,
	winCounts []uint32,
) int64 {
	aLen := aEnd - aStart
	bLen := bEnd - bStart
	var winTotal int64
	if aLen == 0 || bLen == 0 {
		var base int64
		var span uint64
		if bLen > 0 {
			base, span = int64(bStart), uint64(bLen)
		} else {
			base, span = int64(aStart), uint64(aLen)
		}
		n := len(codes)
		i := 0
		for ; i+3 < n; i += 4 {
			if u := uint64(int64(codes[i]) - base); u < span {
				winCounts[u]++
				winTotal++
			}
			if u := uint64(int64(codes[i+1]) - base); u < span {
				winCounts[u]++
				winTotal++
			}
			if u := uint64(int64(codes[i+2]) - base); u < span {
				winCounts[u]++
				winTotal++
			}
			if u := uint64(int64(codes[i+3]) - base); u < span {
				winCounts[u]++
				winTotal++
			}
		}
		for ; i < n; i++ {
			if u := uint64(int64(codes[i]) - base); u < span {
				winCounts[u]++
				winTotal++
			}
		}
		return winTotal
	}
	aBase, aSpan := int64(aStart), uint64(aLen)
	bBase, bSpan := int64(bStart), uint64(bLen)
	uALen := uint64(aLen)
	for _, c := range codes {
		if u := uint64(int64(c) - bBase); u < bSpan {
			winCounts[uALen+u]++
			winTotal++
		} else if u := uint64(int64(c) - aBase); u < aSpan {
			winCounts[u]++
			winTotal++
		}
	}
	return winTotal
}

// withSortedDictExtremeWindowStack invokes fn with a stack-allocated zeroed
// []uint32 buffer of length winLen (<= 1026), avoiding heap allocation and
// keeping the common winLen <= 64 path on a small 256B stack frame.
//
//go:noinline
func withSortedDictExtremeWindowLargeStack(winLen int, fn func(winCounts []uint32) error) error {
	var largeWin [1026]uint32
	return fn(largeWin[:winLen])
}

func exprContainsVolatileFunc(e *CompiledExpr) bool {
	if e == nil {
		return false
	}
	if e.kind == ExprFunc && e.fn == fnGenRandomUUID {
		return true
	}
	if exprContainsVolatileFunc(e.left) || exprContainsVolatileFunc(e.right) || exprContainsVolatileFunc(e.child) {
		return true
	}
	for _, a := range e.args {
		if exprContainsVolatileFunc(a) {
			return true
		}
	}
	return false
}

// tryExecColumnarDictStringTopK executes single-string-column
// `ORDER BY str_col [ASC|DESC] [NULLS FIRST|LAST] LIMIT K [OFFSET M]` directly
// over per-part dictionaries: evaluates any single-column filter once per
// dictionary entry, counts active row multiplicity per dictionary code (zero
// string copies in the row loop, and skips row code scans entirely on parts
// where no dictionary entry beats the shared Top-K cutoff), and emits the exact
// Top-K rows preserving multiplicity, OFFSET, NULLS FIRST/LAST, and Visible.
func (cp *CompiledPlan) tryExecColumnarDictStringTopK(
	ctx context.Context,
	workers int,
	maxMem int64,
	maxScan int64,
	stats *ExecutionStats,
) ([]Row, bool, error) {
	if cp.hasGroupBy || cp.plan.Distinct || cp.havingExpr != nil || len(cp.preProject) > 0 {
		return nil, false, nil
	}
	if len(cp.columnarFields) != 1 || len(cp.orderBy) != 1 {
		return nil, false, nil
	}
	if directFieldSlot(cp.orderBy[0].expr) != 0 {
		return nil, false, nil
	}
	if cp.plan.Limit <= 0 || cp.plan.Offset < 0 {
		return nil, false, nil
	}
	off64 := int64(cp.plan.Offset)
	lim64 := int64(cp.plan.Limit)
	if lim64 > math.MaxInt64-off64 || off64+lim64 > 100000 {
		return nil, false, nil
	}
	if !cp.opts.OmitRowID {
		return nil, false, nil
	}
	if exprContainsVolatileFunc(cp.filterExpr) {
		return nil, false, nil
	}
	if !isColumnarStringField(cp.col.MetaView(), cp.projectedFields, cp.columnarFields, 0) {
		return nil, false, nil
	}

	if workers < 1 {
		workers = 1
	}
	topKCap := off64 + lim64
	desc := cp.orderBy[0].desc
	nullsLast := cp.orderBy[0].nullsLast
	infallibleFilter := isInfallibleTopNExpr(cp.filterExpr)
	fastFilter, hasFastFilter := compileColumnarFastFilter(cp.filterExpr)
	var zonePreds []collections.ColumnZonePredicate
	if infallibleFilter {
		zonePreds = cp.extractColumnarZonePredicates()
	}

	// Pre-evaluate NULL / Missing filter match once when the filter is infallible.
	emptyMeta := RowMeta{}
	nullPassesFilter := true
	missingPassesFilter := true
	if cp.filterExpr != nil && infallibleFilter {
		probeScratch := AcquireExecutorScratch(maxMem)
		probeScratch.EnsureTuple(1)
		probeScratch.Tuple[0] = NullValue()
		if ok, fErr := cp.filterExpr.EvalBool(probeScratch.Tuple[:1], emptyMeta, &probeScratch.RowArena, cp.opts.NullSemantics); fErr != nil {
			probeScratch.Release()
			infallibleFilter = false
		} else {
			nullPassesFilter = ok
			probeScratch.RowArena.Reset()
			probeScratch.Tuple[0] = MissingValue()
			if ok2, fErr2 := cp.filterExpr.EvalBool(probeScratch.Tuple[:1], emptyMeta, &probeScratch.RowArena, cp.opts.NullSemantics); fErr2 != nil {
				probeScratch.Release()
				infallibleFilter = false
			} else {
				missingPassesFilter = ok2
				probeScratch.Release()
			}
		}
	}

	type dictTopKPartLUT struct {
		valid       bool
		generation  uint64
		partID      uint64
		dictLen     int
		impossible  bool
		usedFastLUT bool
		lut         []uint8
	}
	type dictTopKPartCands struct {
		valid      bool
		generation uint64
		partID     uint64
		dictLen    int
		cands      []int64
	}

	disableW14 := dictStringTopKDisableW14.Load()
	disableSortedDict := disableW14 || dictStringTopKDisableSortedDict.Load()
	isSingleDictNeq := !disableW14 && hasFastFilter && len(fastFilter) == 1 && fastFilter[0].kind == colPredDictNeq
	var singleDictNeqVal []byte
	if isSingleDictNeq {
		singleDictNeqVal = fastFilter[0].strVal
	}

	var (
		scanCount       atomic.Int64
		totalMem        atomic.Int64
		peakMem         atomic.Int64
		totalNulls      atomic.Int64
		totalMissings   atomic.Int64
		fallbackNeeded  atomic.Bool
		fatalErr        atomic.Pointer[error]
		sharedBound     = dictStringSharedBound{desc: desc}
		workerHeaps     = make([]*dictStringTopKHeap, workers)
		workerCounts    = make([][]uint32, workers)
		workerCountMem  = make([]int64, workers)
		workerLUT       = make([][]uint8, workers)
		workerPartLUT   = make([]dictTopKPartLUT, workers)
		workerPartCands = make([]dictTopKPartCands, workers)
		workerScrat     = make([]*ExecutorScratch, workers)
	)
	defer func() {
		for i, s := range workerScrat {
			if s != nil {
				s.Release()
				workerScrat[i] = nil
			}
		}
		for i := range workerCountMem {
			if workerCountMem[i] > 0 {
				totalMem.Add(-workerCountMem[i])
				workerCountMem[i] = 0
			}
		}
	}()

	recordFatal := func(e error) error {
		if e != nil {
			fatalErr.CompareAndSwap(nil, &e)
		}
		return e
	}

	var (
		topKBound            *collections.ColumnTopKBound
		orderByZoneCol       string
		orderByZoneDesc      bool
		orderByZoneNullsLast bool
	)
	if infallibleFilter {
		if supported, isStr := columnarZoneOrderFieldKind(cp.col.MetaView(), cp.projectedFields, cp.columnarFields, 0); supported && isStr {
			topKBound = &collections.ColumnTopKBound{
				Column:   cp.columnarFields[0],
				Desc:     desc,
				IsString: true,
			}
			orderByZoneCol = cp.columnarFields[0]
			orderByZoneDesc = desc
			orderByZoneNullsLast = nullsLast
		}
	}

	scanStats, err := cp.col.ScanProjectedColumnsParallel(ctx, cp.columnarFields, collections.ColumnarBatchScanOptions{
		EnforceRLS:                    true,
		Workers:                       workers,
		ReadIntegrity:                 collections.ColumnAssetReadIntegrityCachedVerify,
		IncludeDocIDs:                 false,
		ZonePredicates:                zonePreds,
		TopKBound:                     topKBound,
		EnableTopKGranulePruning:      topKBound != nil,
		OrderByZoneColumn:             orderByZoneCol,
		OrderByZoneDesc:               orderByZoneDesc,
		OrderByZoneNullsLast:          orderByZoneNullsLast,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
		ZeroCopyGranules:              infallibleFilter && disableW14,
		AcceptDictCodesU32:            wantAcceptDictCodesU32(),
	}, func(workerID int, batch *collections.ProjectedColumnBatch) error {
		if fallbackNeeded.Load() {
			return collections.ErrColumnQueryPlanUnsupported
		}
		if err := ctx.Err(); err != nil {
			return recordFatal(err)
		}
		if workerID < 0 || workerID >= workers {
			fallbackNeeded.Store(true)
			return collections.ErrColumnQueryPlanUnsupported
		}
		if len(batch.Columns) != 1 || !isDictStringColumn(&batch.Columns[0], batch.Rows) {
			fallbackNeeded.Store(true)
			return collections.ErrColumnQueryPlanUnsupported
		}

		vis := batch.Visible
		visCount := int64(batch.Rows)
		if vis != nil {
			visCount = 0
			for _, v := range vis {
				if v {
					visCount++
				}
			}
		}
		if n := scanCount.Add(visCount); maxScan > 0 && n > maxScan {
			return recordFatal(ErrScanLimitExceeded)
		}
		if batch.Rows == 0 {
			return nil
		}

		col := &batch.Columns[0]
		dictLen := dictColumnLen(col)
		valid := col.Valid
		missing := col.Missing
		useSortedDict := !disableSortedDict && col.DictSorted &&
			dictLen > 0 && len(col.DictOffsets) == dictLen+1 &&
			uint64(col.DictOffsets[dictLen]) <= uint64(len(col.DictArena))

		localHeap := workerHeaps[workerID]
		if localHeap == nil {
			localHeap = &dictStringTopKHeap{limit: topKCap, desc: desc}
			workerHeaps[workerID] = localHeap
		}
		getScratch := func() *ExecutorScratch {
			sc := workerScrat[workerID]
			if sc == nil {
				sc = AcquireExecutorScratch(maxMem)
				sc.EnsureTuple(1)
				workerScrat[workerID] = sc
			}
			return sc
		}

		countNullsWhenNoCands := func(boundActive bool) {
			if (!boundActive || !nullsLast) && (nullPassesFilter || missingPassesFilter) && (valid != nil || missing != nil) {
				var bNulls, bMissings int64
				for r := 0; r < batch.Rows; r++ {
					if vis != nil && !vis[r] {
						continue
					}
					if missing != nil && missing[r] {
						bMissings++
					} else if valid != nil && !valid[r] {
						bNulls++
					}
				}
				if bNulls > 0 && nullPassesFilter {
					totalNulls.Add(bNulls)
				}
				if bMissings > 0 && missingPassesFilter {
					totalMissings.Add(bMissings)
				}
			}
		}

		// Ultra-fast counting for 1..4 candidate codes without touching a dictLen counts slice.
		countSmallCandsAndPush := func(cands []int64, boundActive bool) error {
			var smallCnt [4]int64
			var bNulls, bMissings int64
			trackNulls := (!boundActive || !nullsLast) && (nullPassesFilter || missingPassesFilter)
			if codesU32 := col.DictCodesU32; len(codesU32) == batch.Rows {
				bNulls, bMissings = countDictTopKSmallCands(codesU32, cands, batch.Rows, vis, valid, missing, trackNulls, &smallCnt)
			} else {
				bNulls, bMissings = countDictTopKSmallCands(col.DictCodes, cands, batch.Rows, vis, valid, missing, trackNulls, &smallCnt)
			}
			if bNulls > 0 && nullPassesFilter {
				totalNulls.Add(bNulls)
			}
			if bMissings > 0 && missingPassesFilter {
				totalMissings.Add(bMissings)
			}
			for j, code := range cands {
				if smallCnt[j] <= 0 {
					continue
				}
				b := dictColumnBytesAt(col, int(code))
				if sharedBound.rejectsBytes(b) || localHeap.canRejectBytes(b) {
					if useSortedDict {
						break
					}
					continue
				}
				tightened, worst, pErr := localHeap.push(string(b), smallCnt[j], maxMem, &totalMem, &peakMem)
				if pErr != nil {
					if errors.Is(pErr, ErrMemoryLimitExceeded) && infallibleFilter && sharedBound.rejectsBytes(b) {
						if useSortedDict {
							break
						}
						continue
					}
					return recordFatal(pErr)
				}
				if tightened {
					sharedBound.update(worst)
					topKBound.UpdateString(worst)
				}
			}
			return nil
		}

		// Validate fast dictionary filter before choosing sorted-dict / LUT paths.
		// Single `col <> lit` predicates never allocate a dictLen LUT.
		fastFilterValid := hasFastFilter && validateDictFilterBatch(batch, fastFilter, cp.opts.NullSemantics)
		var lut []uint8
		usedFastLUT := false
		skipSingleDictNeq := false
		inlineFastFilter := false
		if fastFilterValid && isSingleDictNeq {
			if dictLen == 0 {
				return nil
			}
			usedFastLUT = true
			skipSingleDictNeq = true
		}

		dictScanLo, dictScanHi := 0, dictLen
		dictSkipLo, dictSkipHi := 0, 0
		var boundCur *dictStringBoundVal
		if infallibleFilter {
			boundCur = sharedBound.cur.Load()
		}

		// Sorted-dictionary fast paths (O(log dictLen) cutoff narrowing, sorted
		// `col <> lit` range exclusion, and extreme-window bound establishment
		// without allocating/zeroing a dictLen counts slice).
		if useSortedDict && infallibleFilter {
			arena := col.DictArena
			offs := col.DictOffsets

			if boundCur != nil {
				effCutoff := boundCur.s
				if localHeap.totalCount >= localHeap.limit && len(localHeap.entries) > 0 {
					lStr := localHeap.entries[0].val
					if (desc && lStr > effCutoff) || (!desc && lStr < effCutoff) {
						effCutoff = lStr
					}
				}
				if desc {
					dictScanLo = sortedDictUpperBoundString(arena, offs, dictLen, effCutoff)
					dictScanHi = dictLen
				} else {
					dictScanLo = 0
					dictScanHi = sortedDictLowerBoundString(arena, offs, dictLen, effCutoff)
				}
				if dictScanLo >= dictScanHi {
					countNullsWhenNoCands(true)
					return nil
				}
			}

			if skipSingleDictNeq {
				dictSkipLo, dictSkipHi = sortedDictEqualRangeBytes(arena, offs, dictScanLo, dictScanHi, singleDictNeqVal)
				if dictSkipLo == dictScanLo && dictSkipHi == dictScanHi {
					countNullsWhenNoCands(boundCur != nil)
					return nil
				}
			} else {
				dictSkipLo, dictSkipHi = dictScanLo, dictScanLo
			}

			if cp.filterExpr == nil || skipSingleDictNeq {
				matchCount := (dictSkipLo - dictScanLo) + (dictScanHi - dictSkipHi)
				if matchCount == 0 {
					countNullsWhenNoCands(boundCur != nil)
					return nil
				}
				if matchCount <= 4 {
					var smallCands [4]int64
					n := 0
					if desc {
						for c := dictScanHi - 1; c >= dictSkipHi; c-- {
							smallCands[n] = int64(c)
							n++
						}
						for c := dictSkipLo - 1; c >= dictScanLo; c-- {
							smallCands[n] = int64(c)
							n++
						}
					} else {
						for c := dictScanLo; c < dictSkipLo; c++ {
							smallCands[n] = int64(c)
							n++
						}
						for c := dictSkipHi; c < dictScanHi; c++ {
							smallCands[n] = int64(c)
							n++
						}
					}
					return countSmallCandsAndPush(smallCands[:n], boundCur != nil)
				}
				if valid == nil && missing == nil && vis == nil && topKCap <= 1024 {
					window := int(topKCap) + 2
					aStart, aEnd, bStart, bEnd, coversAll := sortedDictSelectExtremeWindow(
						dictScanLo, dictScanHi, dictSkipLo, dictSkipHi, window, desc,
					)
					aLen := aEnd - aStart
					bLen := bEnd - bStart
					winLen := aLen + bLen

					handledExtreme := false
					runExtremeWindow := func(winCounts []uint32) error {
						var winTotal int64
						if codesU32 := col.DictCodesU32; len(codesU32) == batch.Rows {
							winTotal = countSortedDictExtremeWindow(codesU32, aStart, aEnd, bStart, bEnd, winCounts)
						} else {
							winTotal = countSortedDictExtremeWindow(col.DictCodes, aStart, aEnd, bStart, bEnd, winCounts)
						}
						if winTotal < topKCap && !coversAll {
							return nil
						}
						handledExtreme = true
						bCur := sharedBound.cur.Load()
						lFull := localHeap.totalCount >= localHeap.limit && len(localHeap.entries) > 0
						var lStr string
						var lFirst byte
						var lHasFirst bool
						refreshLocal := func() {
							lFull = localHeap.totalCount >= localHeap.limit && len(localHeap.entries) > 0
							if lFull {
								lStr = localHeap.entries[0].val
								lHasFirst = len(lStr) > 0
								if lHasFirst {
									lFirst = lStr[0]
								}
							}
						}
						refreshLocal()

						pushWinCode := func(code int, cnt int64) (stop bool, err error) {
							if cnt <= 0 {
								return false, nil
							}
							b := arena[offs[code]:offs[code+1]]
							if bCur != nil && dictStringBytesRejectedByCutoff(b, bCur.s, bCur.first, bCur.hasFirst, desc) {
								return true, nil
							}
							if lFull && dictStringBytesRejectedByCutoff(b, lStr, lFirst, lHasFirst, desc) {
								return true, nil
							}
							tightened, worst, pErr := localHeap.push(string(b), cnt, maxMem, &totalMem, &peakMem)
							if pErr != nil {
								if errors.Is(pErr, ErrMemoryLimitExceeded) {
									bCur = sharedBound.cur.Load()
									if bCur != nil && dictStringBytesRejectedByCutoff(b, bCur.s, bCur.first, bCur.hasFirst, desc) {
										return true, nil
									}
								}
								return true, recordFatal(pErr)
							}
							if tightened {
								refreshLocal()
								sharedBound.update(worst)
								topKBound.UpdateString(worst)
								bCur = sharedBound.cur.Load()
							}
							return false, nil
						}

						if desc {
							stopped := false
							for code := bEnd - 1; code >= bStart; code-- {
								cnt := int64(winCounts[aLen+(code-bStart)])
								var pErr error
								stopped, pErr = pushWinCode(code, cnt)
								if pErr != nil {
									return pErr
								}
								if stopped {
									break
								}
							}
							if !stopped {
								for code := aEnd - 1; code >= aStart; code-- {
									cnt := int64(winCounts[code-aStart])
									var pErr error
									stopped, pErr = pushWinCode(code, cnt)
									if pErr != nil {
										return pErr
									}
									if stopped {
										break
									}
								}
							}
						} else {
							stopped := false
							for code := aStart; code < aEnd; code++ {
								cnt := int64(winCounts[code-aStart])
								var pErr error
								stopped, pErr = pushWinCode(code, cnt)
								if pErr != nil {
									return pErr
								}
								if stopped {
									break
								}
							}
							if !stopped {
								for code := bStart; code < bEnd; code++ {
									cnt := int64(winCounts[aLen+(code-bStart)])
									var pErr error
									stopped, pErr = pushWinCode(code, cnt)
									if pErr != nil {
										return pErr
									}
									if stopped {
										break
									}
								}
							}
						}
						return nil
					}

					var winErr error
					if winLen <= 64 {
						var stackWin [64]uint32
						winErr = runExtremeWindow(stackWin[:winLen])
					} else {
						winErr = withSortedDictExtremeWindowLargeStack(winLen, runExtremeWindow)
					}
					if winErr != nil {
						return winErr
					}
					if handledExtreme {
						return nil
					}
				}
			}
		}

		// Build (or reuse per-part cached) dictionary-level LUT for non-single-neq
		// fast filters (LIKE / = / IN / multi-LIKE). When DictSorted narrowed the
		// active cutoff range to <= 1024 entries and no part LUT is cached yet,
		// evaluate fastFilter inline on just those entries instead of building a
		// full dictLen LUT.
		if fastFilterValid && !isSingleDictNeq {
			pc := &workerPartLUT[workerID]
			if pc.valid && pc.generation == batch.Generation && pc.partID == batch.PartID && pc.dictLen == dictLen {
				if pc.impossible {
					return nil
				}
				lut = pc.lut
				usedFastLUT = pc.usedFastLUT
			} else if useSortedDict && boundCur != nil && (dictScanHi-dictScanLo) <= 1024 {
				usedFastLUT = true
				inlineFastFilter = true
			} else {
				luts, _, impossible := buildAllDictPredLUTs(batch, fastFilter, &workerLUT[workerID])
				if impossible {
					// validateDictFilterBatch guarantees NullSemanticsSQL when nullable,
					// so NULL/Missing rows cannot match fastFilter either.
					*pc = dictTopKPartLUT{
						valid:       true,
						generation:  batch.Generation,
						partID:      batch.PartID,
						dictLen:     dictLen,
						impossible:  true,
						usedFastLUT: true,
					}
					return nil
				}
				lut = luts[0]
				for i := 1; i < len(luts); i++ {
					li := luts[i]
					if li == nil {
						continue
					}
					for c := range lut {
						lut[c] &= li[c]
					}
				}
				usedFastLUT = true
				*pc = dictTopKPartLUT{
					valid:       true,
					generation:  batch.Generation,
					partID:      batch.PartID,
					dictLen:     dictLen,
					impossible:  false,
					usedFastLUT: true,
					lut:         lut,
				}
			}
		}

		// Bound-guided fast path: once sharedBound is active and filter is
		// infallible, scan ONLY the dictionary entries in [dictScanLo, dictScanHi)
		// (at most once per part via workerPartCands if granules ever split) to
		// find the tiny set of codes that can beat the shared Top-K cutoff.
		// Parts/granules with 0 candidate codes skip scanning col.DictCodes completely!
		var precomputedCands []int64
		if boundCur != nil && !(useSortedDict && (cp.filterExpr == nil || skipSingleDictNeq)) {
			bStr, bFirst, bHasFirst := boundCur.s, boundCur.first, boundCur.hasFirst
			localFull := localHeap.totalCount >= localHeap.limit && len(localHeap.entries) > 0
			var lStr string
			var lFirst byte
			var lHasFirst bool
			if localFull {
				lStr = localHeap.entries[0].val
				lHasFirst = len(lStr) > 0
				if lHasFirst {
					lFirst = lStr[0]
				}
			}

			canCachePart := !disableW14 && (batch.Generation != 0 || batch.PartID != 0)
			pcCands := &workerPartCands[workerID]
			var cands []int64
			if canCachePart && pcCands.valid && pcCands.generation == batch.Generation && pcCands.partID == batch.PartID && pcCands.dictLen == dictLen {
				// Reuse per-part candidate list if granules split; prune in-place
				// against any monotonically tightened bound in O(|cands|).
				w := 0
				for _, code64 := range pcCands.cands {
					b := dictColumnBytesAt(col, int(code64))
					if dictStringBytesRejectedByCutoff(b, bStr, bFirst, bHasFirst, desc) {
						if useSortedDict {
							break
						}
						continue
					}
					if localFull && dictStringBytesRejectedByCutoff(b, lStr, lFirst, lHasFirst, desc) {
						if useSortedDict {
							break
						}
						continue
					}
					pcCands.cands[w] = code64
					w++
				}
				pcCands.cands = pcCands.cands[:w]
				cands = pcCands.cands
			} else {
				cands = pcCands.cands[:0]
				start, end, step := dictScanLo, dictScanHi, 1
				if desc {
					start, end, step = dictScanHi-1, dictScanLo-1, -1
				}
				for code := start; code != end; code += step {
					if lut != nil && lut[code] == 0 {
						continue
					}
					b := dictColumnBytesAt(col, code)
					if !useSortedDict {
						if skipSingleDictNeq && bytes.Equal(b, singleDictNeqVal) {
							continue
						}
						if dictStringBytesRejectedByCutoff(b, bStr, bFirst, bHasFirst, desc) {
							continue
						}
						if localFull && dictStringBytesRejectedByCutoff(b, lStr, lFirst, lHasFirst, desc) {
							continue
						}
					}
					if inlineFastFilter {
						matched := true
						for i := range fastFilter {
							p := &fastFilter[i]
							if fastPredAlwaysTrue(batch, p, cp.opts.NullSemantics) {
								continue
							}
							if !matchDictPredBytes(b, p) {
								matched = false
								break
							}
						}
						if !matched {
							continue
						}
					} else if !usedFastLUT && cp.filterExpr != nil {
						sc := getScratch()
						sc.Tuple[0] = StringBytesValue(b)
						ok, fErr := cp.filterExpr.EvalBool(sc.Tuple[:1], emptyMeta, &sc.RowArena, cp.opts.NullSemantics)
						sc.RowArena.Reset()
						if fErr != nil {
							return recordFatal(fErr)
						}
						if !ok {
							continue
						}
					}
					cands = append(cands, int64(code))
				}
				pcCands.cands = cands
				pcCands.valid = canCachePart
				pcCands.generation = batch.Generation
				pcCands.partID = batch.PartID
				pcCands.dictLen = dictLen
			}
			if len(cands) == 0 {
				countNullsWhenNoCands(true)
				return nil
			}
			precomputedCands = cands

			if len(cands) <= 4 {
				return countSmallCandsAndPush(cands, true)
			}
		}

		// Full dictionary-code count pass (zero string decode/copy in row loop).
		needCountBytes := int64(dictLen) * 4
		if maxMem > 0 && needCountBytes > maxMem/2 {
			fallbackNeeded.Store(true)
			return collections.ErrColumnQueryPlanUnsupported
		}
		counts := workerCounts[workerID]
		if cap(counts) < dictLen {
			delta := needCountBytes - workerCountMem[workerID]
			if !globalIntDistinctChargeMem(&totalMem, &peakMem, maxMem, delta) {
				fallbackNeeded.Store(true)
				return collections.ErrColumnQueryPlanUnsupported
			}
			counts = make([]uint32, dictLen)
			workerCounts[workerID] = counts
			workerCountMem[workerID] = needCountBytes
		} else {
			counts = counts[:dictLen]
			clear(counts)
		}

		var batchNulls, batchMissings int64
		if codesU32 := col.DictCodesU32; len(codesU32) == batch.Rows {
			batchNulls, batchMissings = countDictTopKAllCodes(codesU32, batch.Rows, vis, valid, missing, counts)
		} else {
			batchNulls, batchMissings = countDictTopKAllCodes(col.DictCodes, batch.Rows, vis, valid, missing, counts)
		}

		// Account for NULL and Missing rows passing the filter.
		if batchNulls > 0 {
			if cp.filterExpr == nil {
				totalNulls.Add(batchNulls)
			} else if !usedFastLUT {
				sc := getScratch()
				sc.Tuple[0] = NullValue()
				ok, fErr := cp.filterExpr.EvalBool(sc.Tuple[:1], emptyMeta, &sc.RowArena, cp.opts.NullSemantics)
				sc.RowArena.Reset()
				if fErr != nil {
					return recordFatal(fErr)
				}
				if ok {
					totalNulls.Add(batchNulls)
				}
			}
		}
		if batchMissings > 0 {
			if cp.filterExpr == nil {
				totalMissings.Add(batchMissings)
			} else if !usedFastLUT {
				sc := getScratch()
				sc.Tuple[0] = MissingValue()
				ok, fErr := cp.filterExpr.EvalBool(sc.Tuple[:1], emptyMeta, &sc.RowArena, cp.opts.NullSemantics)
				sc.RowArena.Reset()
				if fErr != nil {
					return recordFatal(fErr)
				}
				if ok {
					totalMissings.Add(batchMissings)
				}
			}
		}

		// Evaluate filter once per active dictionary entry and select Top-K.
		// Hoist sharedBound and localHeap cutoffs out of the inner loop to avoid
		// per-entry atomic loads.
		var (
			localFull = localHeap.totalCount >= localHeap.limit && len(localHeap.entries) > 0
			lStr      string
			lFirst    byte
			lHasFirst bool
		)
		if infallibleFilter {
			boundCur = sharedBound.cur.Load()
		}
		refreshLocalWorst := func() {
			localFull = localHeap.totalCount >= localHeap.limit && len(localHeap.entries) > 0
			if localFull {
				lStr = localHeap.entries[0].val
				lHasFirst = len(lStr) > 0
				if lHasFirst {
					lFirst = lStr[0]
				}
			}
		}
		refreshLocalWorst()

		if len(precomputedCands) > 0 {
			// precomputedCands already passed filter (LUT or EvalBool) and are
			// ordered in DESC/ASC traversal order.
			for _, code64 := range precomputedCands {
				code := int(code64)
				cnt := int64(counts[code])
				if cnt == 0 {
					continue
				}
				b := dictColumnBytesAt(col, code)
				if boundCur != nil && dictStringBytesRejectedByCutoff(b, boundCur.s, boundCur.first, boundCur.hasFirst, desc) {
					if useSortedDict {
						break
					}
					continue
				}
				if localFull && dictStringBytesRejectedByCutoff(b, lStr, lFirst, lHasFirst, desc) {
					if useSortedDict {
						break
					}
					continue
				}
				tightened, worst, pErr := localHeap.push(string(b), cnt, maxMem, &totalMem, &peakMem)
				if pErr != nil {
					if errors.Is(pErr, ErrMemoryLimitExceeded) {
						boundCur = sharedBound.cur.Load()
						if boundCur != nil && dictStringBytesRejectedByCutoff(b, boundCur.s, boundCur.first, boundCur.hasFirst, desc) {
							if useSortedDict {
								break
							}
							continue
						}
					}
					return recordFatal(pErr)
				}
				if tightened {
					refreshLocalWorst()
					sharedBound.update(worst)
					topKBound.UpdateString(worst)
					boundCur = sharedBound.cur.Load()
				}
			}
			return nil
		}

		// Traverse dictionary in reverse for DESC so sorted dictionaries fill
		// the Top-K heap immediately instead of churning every ascending entry.
		start, end, step := dictScanLo, dictScanHi, 1
		if desc {
			start, end, step = dictScanHi-1, dictScanLo-1, -1
		}
		hasSkipRange := useSortedDict && dictSkipLo < dictSkipHi
		iterCount := 0
		for code := start; code != end; code += step {
			if hasSkipRange {
				if !desc && code == dictSkipLo {
					code = dictSkipHi - 1
					continue
				}
				if desc && code == dictSkipHi-1 {
					code = dictSkipLo
					continue
				}
			}
			cnt := int64(counts[code])
			if cnt == 0 {
				continue
			}
			if lut != nil && lut[code] == 0 {
				continue
			}
			iterCount++
			if infallibleFilter && iterCount&1023 == 0 {
				boundCur = sharedBound.cur.Load()
			}
			b := dictColumnBytesAt(col, code)
			if !hasSkipRange && skipSingleDictNeq && bytes.Equal(b, singleDictNeqVal) {
				continue
			}
			if infallibleFilter {
				if boundCur != nil && dictStringBytesRejectedByCutoff(b, boundCur.s, boundCur.first, boundCur.hasFirst, desc) {
					if useSortedDict {
						break
					}
					continue
				}
				if localFull && dictStringBytesRejectedByCutoff(b, lStr, lFirst, lHasFirst, desc) {
					if useSortedDict {
						break
					}
					continue
				}
			}
			if !usedFastLUT && cp.filterExpr != nil {
				sc := getScratch()
				sc.Tuple[0] = StringBytesValue(b)
				ok, fErr := cp.filterExpr.EvalBool(sc.Tuple[:1], emptyMeta, &sc.RowArena, cp.opts.NullSemantics)
				sc.RowArena.Reset()
				if fErr != nil {
					return recordFatal(fErr)
				}
				if !ok {
					continue
				}
			}
			if !infallibleFilter && localFull && dictStringBytesRejectedByCutoff(b, lStr, lFirst, lHasFirst, desc) {
				continue
			}
			tightened, worst, pErr := localHeap.push(string(b), cnt, maxMem, &totalMem, &peakMem)
			if pErr != nil {
				if errors.Is(pErr, ErrMemoryLimitExceeded) && infallibleFilter {
					boundCur = sharedBound.cur.Load()
					if boundCur != nil && dictStringBytesRejectedByCutoff(b, boundCur.s, boundCur.first, boundCur.hasFirst, desc) {
						if useSortedDict {
							break
						}
						continue
					}
				}
				return recordFatal(pErr)
			}
			if tightened {
				refreshLocalWorst()
				if infallibleFilter {
					sharedBound.update(worst)
					topKBound.UpdateString(worst)
					boundCur = sharedBound.cur.Load()
				}
			}
		}
		return nil
	})
	if fe := fatalErr.Load(); fe != nil {
		err = *fe
	}
	if err != nil {
		if errors.Is(err, collections.ErrColumnQueryPlanUnsupported) || fallbackNeeded.Load() {
			return nil, false, nil
		}
		return nil, true, err
	}

	// If both NULL and Missing rows matched and caller expects DocID tie-breaking
	// between tied NULL/Missing values, fall back to execColumnarRows.
	nullCnt := totalNulls.Load()
	missingCnt := totalMissings.Load()
	if nullCnt > 0 && missingCnt > 0 && !cp.opts.SkipOrderByDocIDTieBreak {
		return nil, false, nil
	}

	// Merge per-worker weighted Top-K heaps into one global Top-(Offset+Limit) heap.
	merged := &dictStringTopKHeap{limit: topKCap, desc: desc}
	for _, lh := range workerHeaps {
		if lh == nil {
			continue
		}
		for _, e := range lh.entries {
			if _, _, pErr := merged.push(e.val, e.count, 0, nil, nil); pErr != nil {
				return nil, true, pErr
			}
		}
	}
	winners := merged.entries
	sort.Slice(winners, func(i, j int) bool {
		if desc {
			return winners[i].val > winners[j].val
		}
		return winners[i].val < winners[j].val
	})

	type valueSeg struct {
		val   Value
		count int64
	}
	segs := make([]valueSeg, 0, len(winners)+2)
	appendNullSegs := func() {
		if nullCnt > 0 {
			segs = append(segs, valueSeg{val: NullValue(), count: nullCnt})
		}
		if missingCnt > 0 {
			segs = append(segs, valueSeg{val: MissingValue(), count: missingCnt})
		}
	}
	if !nullsLast {
		appendNullSegs()
	}
	for _, w := range winners {
		segs = append(segs, valueSeg{val: StringValue(w.val), count: w.count})
	}
	if nullsLast {
		appendNullSegs()
	}

	// Materialize final rows for [Offset, Offset+Limit) with exact multiplicity.
	remOffset := off64
	remLimit := lim64
	var rows []Row
	var outScratch *ExecutorScratch
	if len(cp.postProject) > 0 {
		outScratch = AcquireExecutorScratch(maxMem)
		defer outScratch.Release()
		outScratch.EnsureTuple(cp.totalRowSlots)
	}
	var outMem int64
	for _, seg := range segs {
		if remLimit <= 0 {
			break
		}
		if remOffset >= seg.count {
			remOffset -= seg.count
			continue
		}
		avail := seg.count - remOffset
		remOffset = 0
		take := avail
		if take > remLimit {
			take = remLimit
		}
		remLimit -= take

		if rows == nil {
			rows = make([]Row, 0, min(lim64, topKCap))
		}
		for i := int64(0); i < take; i++ {
			if err := ctx.Err(); err != nil {
				return nil, true, err
			}
			var vals []Value
			var rowBytes int64
			if len(cp.postProject) > 0 {
				clear(outScratch.Tuple[:cp.totalRowSlots])
				outScratch.Tuple[0] = seg.val
				vals = make([]Value, len(cp.postProject))
				rowBytes = int64(len(vals)) * valueElemSize
				for pi, pp := range cp.postProject {
					v, pErr := pp.expr.Eval(outScratch.Tuple, emptyMeta, &outScratch.RowArena, cp.opts.NullSemantics)
					if pErr != nil {
						return nil, true, pErr
					}
					vals[pi] = CloneValueOwned(v)
					rowBytes += ValueApproxBytes(vals[pi])
				}
				outScratch.RowArena.Reset()
			} else {
				vals = []Value{seg.val}
				rowBytes = valueElemSize + ValueApproxBytes(seg.val)
			}
			outMem += rowBytes
			if maxMem > 0 && outMem > maxMem {
				return nil, true, ErrMemoryLimitExceeded
			}
			rows = append(rows, Row{
				Columns: cp.outputCols,
				Values:  vals,
			})
		}
	}

	stats.RowsExamined = scanCount.Load()
	stats.PrimaryDocsRead = 0
	stats.FullDocsMaterialized = 0
	if pm := peakMem.Load(); pm > stats.MemoryBytesUsed {
		stats.MemoryBytesUsed = pm
	}
	if outMem > stats.MemoryBytesUsed {
		stats.MemoryBytesUsed = outMem
	}
	recordColumnarScanStats(stats, scanStats)
	notifyColumnarPreFilterStatsHook(scanStats)
	return rows, true, nil
}

func compactWinnerEntry(e *colLateTopNEntry) {
	if e == nil {
		return
	}
	recomputed := int64(64) + int64(len(e.keys))*valueElemSize
	for i := range e.keys {
		v := e.keys[i]
		switch v.Kind {
		case KindString, KindBytes, KindObjectID:
			if cap(v.Bytes) > len(v.Bytes) {
				v = CloneValueOwned(v)
				e.keys[i] = v
			}
		}
		recomputed += ValueApproxBytes(e.keys[i])
	}
	if len(e.id) > 0 {
		if cap(e.id) > len(e.id) {
			cp := make([]byte, len(e.id))
			copy(cp, e.id)
			e.id = cp
		}
		recomputed += int64(len(e.id))
	} else {
		e.id = nil
	}
	e.bytes = recomputed
}

func canReuseByteBuf(prev []byte, need int) bool {
	return need > 0 && cap(prev) >= need && cap(prev) <= max(256, need*4)
}

func cloneValueOwnedReuseApproxBytes(prev, src Value) int64 {
	switch src.Kind {
	case KindString, KindBytes, KindObjectID:
		if len(src.Bytes) == 0 {
			return valueElemSize
		}
		if (prev.Kind == KindString || prev.Kind == KindBytes || prev.Kind == KindObjectID) &&
			canReuseByteBuf(prev.Bytes, len(src.Bytes)) {
			return valueElemSize + int64(cap(prev.Bytes))
		}
		return valueElemSize + int64(len(src.Bytes))
	default:
		return ValueApproxBytes(src)
	}
}

func cloneValueOwnedReuse(prev, src Value) Value {
	switch src.Kind {
	case KindString, KindBytes, KindObjectID:
		if len(src.Bytes) == 0 {
			return Value{Kind: src.Kind, I64: src.I64}
		}
		if (prev.Kind == KindString || prev.Kind == KindBytes || prev.Kind == KindObjectID) &&
			canReuseByteBuf(prev.Bytes, len(src.Bytes)) {
			buf := prev.Bytes[:len(src.Bytes)]
			copy(buf, src.Bytes)
			return Value{Kind: src.Kind, I64: src.I64, Bytes: buf}
		}
		return CloneValueOwned(src)
	case KindArray, KindObject:
		return CloneValueOwned(src)
	default:
		return src
	}
}

func topKOrderFirstFilterSortedDictCodes[C ~int64 | ~uint32](
	codes []C,
	sortCol *collections.ProjectedColumnSlice,
	vis []bool,
	sortNullable bool,
	activePreInt []int,
	checkPreInt func(int) bool,
	dictLen int64,
	cutoffCode int64,
	desc bool,
	nullsLast bool,
	surviving []int,
	maxSurviving int,
) ([]int, bool) {
	uDictLen := uint64(dictLen)
	if vis == nil && !sortNullable && len(activePreInt) == 0 {
		if nullsLast {
			if desc {
				// DESC: valid codes >= cutoffCode survive; out-of-range codes are rejected.
				uLo := uint64(cutoffCode)
				for r, c := range codes {
					u := uint64(int64(c))
					if u >= uLo && u < uDictLen {
						surviving = append(surviving, r)
						if len(surviving) >= maxSurviving {
							return surviving, true
						}
					}
				}
			} else {
				// ASC: valid codes < cutoffCode survive; out-of-range codes are rejected.
				uHi := uint64(cutoffCode)
				for r, c := range codes {
					if uint64(int64(c)) < uHi {
						surviving = append(surviving, r)
						if len(surviving) >= maxSurviving {
							return surviving, true
						}
					}
				}
			}
			return surviving, false
		}
		if desc {
			uLo := uint64(cutoffCode)
			for r, c := range codes {
				u := uint64(int64(c))
				if u >= uLo || u >= uDictLen {
					surviving = append(surviving, r)
					if len(surviving) >= maxSurviving {
						return surviving, true
					}
				}
			}
		} else {
			uHi := uint64(cutoffCode)
			for r, c := range codes {
				u := uint64(int64(c))
				if u < uHi || u >= uDictLen {
					surviving = append(surviving, r)
					if len(surviving) >= maxSurviving {
						return surviving, true
					}
				}
			}
		}
		return surviving, false
	}
	for r, c := range codes {
		if vis != nil && !vis[r] {
			continue
		}
		c64 := int64(c)
		if sortNullable && columnarRowIsNullOrMissing(sortCol, r) {
			if nullsLast {
				continue
			}
		} else if c64 < 0 || uint64(c64) >= uDictLen {
			if nullsLast {
				continue
			}
		} else if desc {
			if c64 < cutoffCode {
				continue
			}
		} else if c64 >= cutoffCode {
			continue
		}
		if len(activePreInt) > 0 && !checkPreInt(r) {
			continue
		}
		surviving = append(surviving, r)
		if len(surviving) >= maxSurviving {
			return surviving, true
		}
	}
	return surviving, false
}

func topKOrderFirstFilterDictCodes[C ~int64 | ~uint32](
	codes []C,
	sortCol *collections.ProjectedColumnSlice,
	vis []bool,
	sortNullable bool,
	activePreInt []int,
	checkPreInt func(int) bool,
	dictLen int64,
	strCutoff string,
	strCutoffFirst byte,
	strCutoffHasFirst bool,
	desc bool,
	nullsLast bool,
	surviving []int,
	maxSurviving int,
) ([]int, bool) {
	if vis == nil && !sortNullable && len(activePreInt) == 0 && len(sortCol.DictOffsets) == int(dictLen)+1 {
		arena := sortCol.DictArena
		offs := sortCol.DictOffsets
		for r, c := range codes {
			c64 := int64(c)
			if c64 < 0 || c64 >= dictLen {
				if !nullsLast {
					surviving = append(surviving, r)
					if len(surviving) >= maxSurviving {
						return surviving, true
					}
				}
				continue
			}
			b := arena[offs[c64]:offs[c64+1]]
			if !dictStringBytesStrictlyWorseThanCutoff(b, strCutoff, strCutoffFirst, strCutoffHasFirst, desc) {
				surviving = append(surviving, r)
				if len(surviving) >= maxSurviving {
					return surviving, true
				}
			}
		}
		return surviving, false
	}
	for r, c := range codes {
		if vis != nil && !vis[r] {
			continue
		}
		c64 := int64(c)
		if sortNullable && columnarRowIsNullOrMissing(sortCol, r) {
			if nullsLast {
				continue
			}
		} else if c64 < 0 || c64 >= dictLen {
			if nullsLast {
				continue
			}
		} else if dictStringBytesStrictlyWorseThanCutoff(
			dictColumnBytesAt(sortCol, int(c64)),
			strCutoff, strCutoffFirst, strCutoffHasFirst, desc,
		) {
			continue
		}
		if len(activePreInt) > 0 && !checkPreInt(r) {
			continue
		}
		surviving = append(surviving, r)
		if len(surviving) >= maxSurviving {
			return surviving, true
		}
	}
	return surviving, false
}

func countDictTopKSmallCands[C ~int64 | ~uint32](
	codes []C,
	cands []int64,
	batchRows int,
	vis []bool,
	valid []bool,
	missing []bool,
	trackNulls bool,
	smallCnt *[4]int64,
) (bNulls, bMissings int64) {
	if vis == nil && valid == nil && missing == nil {
		switch len(cands) {
		case 1:
			c0 := cands[0]
			var n0 int64
			for _, c := range codes {
				if int64(c) == c0 {
					n0++
				}
			}
			smallCnt[0] = n0
		case 2:
			c0, c1 := cands[0], cands[1]
			var n0, n1 int64
			for _, c := range codes {
				c64 := int64(c)
				if c64 == c0 {
					n0++
				} else if c64 == c1 {
					n1++
				}
			}
			smallCnt[0], smallCnt[1] = n0, n1
		case 3:
			c0, c1, c2 := cands[0], cands[1], cands[2]
			var n0, n1, n2 int64
			for _, c := range codes {
				c64 := int64(c)
				if c64 == c0 {
					n0++
				} else if c64 == c1 {
					n1++
				} else if c64 == c2 {
					n2++
				}
			}
			smallCnt[0], smallCnt[1], smallCnt[2] = n0, n1, n2
		default:
			c0, c1, c2, c3 := cands[0], cands[1], cands[2], cands[3]
			var n0, n1, n2, n3 int64
			for _, c := range codes {
				c64 := int64(c)
				if c64 == c0 {
					n0++
				} else if c64 == c1 {
					n1++
				} else if c64 == c2 {
					n2++
				} else if c64 == c3 {
					n3++
				}
			}
			smallCnt[0], smallCnt[1], smallCnt[2], smallCnt[3] = n0, n1, n2, n3
		}
		return 0, 0
	}
	for r := 0; r < batchRows; r++ {
		if vis != nil && !vis[r] {
			continue
		}
		if missing != nil && missing[r] {
			if trackNulls {
				bMissings++
			}
			continue
		}
		if valid != nil && !valid[r] {
			if trackNulls {
				bNulls++
			}
			continue
		}
		c64 := int64(codes[r])
		for j, target := range cands {
			if c64 == target {
				smallCnt[j]++
				break
			}
		}
	}
	return bNulls, bMissings
}

func countDictTopKAllCodes[C ~int64 | ~uint32](
	codes []C,
	batchRows int,
	vis []bool,
	valid []bool,
	missing []bool,
	counts []uint32,
) (batchNulls, batchMissings int64) {
	uDictLen := uint64(len(counts))
	if vis == nil && valid == nil && missing == nil {
		n := len(codes)
		i := 0
		for ; i+3 < n; i += 4 {
			c0 := uint64(codes[i])
			c1 := uint64(codes[i+1])
			c2 := uint64(codes[i+2])
			c3 := uint64(codes[i+3])
			if c0 < uDictLen {
				counts[c0]++
			} else {
				batchNulls++
			}
			if c1 < uDictLen {
				counts[c1]++
			} else {
				batchNulls++
			}
			if c2 < uDictLen {
				counts[c2]++
			} else {
				batchNulls++
			}
			if c3 < uDictLen {
				counts[c3]++
			} else {
				batchNulls++
			}
		}
		for ; i < n; i++ {
			c := uint64(codes[i])
			if c < uDictLen {
				counts[c]++
			} else {
				batchNulls++
			}
		}
		return batchNulls, 0
	}
	for r := 0; r < batchRows; r++ {
		if vis != nil && !vis[r] {
			continue
		}
		if missing != nil && missing[r] {
			batchMissings++
			continue
		}
		if valid != nil && !valid[r] {
			batchNulls++
			continue
		}
		c := uint64(codes[r])
		if c < uDictLen {
			counts[c]++
		} else {
			batchNulls++
		}
	}
	return batchNulls, batchMissings
}
