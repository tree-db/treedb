package query

import (
	"context"
	"errors"
	"math"
	"math/bits"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"

	"treedb.dev/collections"
)

// execColumnarScan executes a compiled query directly over typedcolumn parts
// via Collection.ScanProjectedColumnsParallel (PrimaryDocsRead == 0), falling
// back fail-closed to execParallelProjectedScan if columnar parts are absent
// or unsupported.
func (cp *CompiledPlan) execColumnarScan(ctx context.Context, stats *ExecutionStats) ([]Row, error) {
	maxMem := cp.opts.effectiveMaxMemoryBytes()
	maxScan := cp.opts.MaxScanDocs

	if cp.hasGroupBy {
		// Preserve O(1) zero-payload COUNT(*) fast path ahead of metadata aggregation.
		if cp.canUseFastCountStar() {
			return cp.execFastCountStar(ctx, stats)
		}
		// When a displaced secondary index is available, run the bounded rare-value
		// probe (<= 65 keys) before speculative metadata aggregation so an
		// ultra-selective tenant (<= 64 rows) never inspects metadata across many
		// disjoint parts before taking its indexed seek, while broad tenants (> 64
		// rows) stop at key 65 and proceed to O(parts) metadata aggregation.
		if rarePred, ok := cp.findRareGroupByIndexPredicate(ctx); ok {
			residual := cp.fallbackIndexResidual || len(cp.fallbackIndexPreds) > 1
			if stats != nil {
				stats.Route = RouteIndexedRowScan
			}
			return cp.execIndexedRowScanCoreWithPreds(
				ctx,
				stats,
				nil,
				[]collections.IndexedScalarPredicate{rarePred},
				collections.IndexedPredicateAnd,
				residual,
			)
		}
		// Metadata-direct fast path for unfiltered (and bound single-tenant RLS)
		// global aggregates (COUNT/SUM/SUM(col +/-/* const)/AVG/MIN/MAX -> GranulesDecoded == 0).
		if rows, ok, err := cp.tryExecColumnarMetadataAggs(ctx, maxScan, stats); ok || err != nil {
			return rows, err
		}
	}

	workers := cp.opts.Workers
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
		if workers < 1 {
			workers = 1
		}
	}

	if cp.hasGroupBy {
		return cp.execColumnarGroupBy(ctx, workers, maxMem, maxScan, stats)
	}
	if cp.colTopN != nil {
		return cp.execColumnarLateTopN(ctx, workers, maxMem, maxScan, stats)
	}
	return cp.execColumnarRows(ctx, workers, maxMem, maxScan, stats)
}

func (cp *CompiledPlan) extractColumnarZonePredicates() []collections.ColumnZonePredicate {
	return cp.extractColumnarZonePredicatesFor(cp.projectedFields, cp.columnarFields)
}

func (cp *CompiledPlan) extractColumnarZonePredicatesFor(fields, cols []string) []collections.ColumnZonePredicate {
	return cp.extractColumnarZonePredicatesFromExpr(cp.plan.Filter, fields, cols)
}

// extractLeadingSafeZonePredicates retains only leading infallible AND
// conjuncts strictly before the first fallible conjunct, marking each predicate
// with RequireNoNullsToPrune so zone pruning skips a part/granule only when
// metadata proves the leading conjunct evaluates to FALSE (never NULL) for
// every skipped row under SQL left-to-right AND short-circuiting.
func (cp *CompiledPlan) extractLeadingSafeZonePredicates() []collections.ColumnZonePredicate {
	return cp.extractLeadingSafeZonePredicatesFor(cp.projectedFields, cp.columnarFields, cp.filterExpr)
}

func (cp *CompiledPlan) extractLeadingSafeZonePredicatesFor(fields, cols []string, compiledFilter *CompiledExpr) []collections.ColumnZonePredicate {
	if cp.plan.Filter == nil || compiledFilter == nil || cp.opts.NullSemantics != NullSemanticsSQL {
		return nil
	}
	var out []collections.ColumnZonePredicate
	var walk func(planE *Expr, compE *CompiledExpr) bool
	walk = func(planE *Expr, compE *CompiledExpr) bool {
		if planE == nil || compE == nil {
			return true
		}
		if planE.Kind == ExprBinary && planE.BinOp == OpAnd && compE.kind == ExprBinary && compE.binOp == OpAnd {
			if !walk(planE.Left, compE.left) {
				return false
			}
			return walk(planE.Right, compE.right)
		}
		if !isInfallibleRadixExpr(compE) {
			return false
		}
		preds := cp.extractColumnarZonePredicatesFromExpr(planE, fields, cols)
		for i := range preds {
			preds[i].RequireNoNullsToPrune = true
		}
		out = append(out, preds...)
		return true
	}
	walk(cp.plan.Filter, compiledFilter)
	return out
}

func (cp *CompiledPlan) extractColumnarZonePredicatesFromExpr(root *Expr, fields, cols []string) []collections.ColumnZonePredicate {
	if root == nil {
		return nil
	}
	sqlSemantics := cp.opts.NullSemantics == NullSemanticsSQL
	colByPath := make(map[string]string, len(fields))
	for i, p := range fields {
		if i < len(cols) {
			colByPath[p] = cols[i]
		}
	}
	var out []collections.ColumnZonePredicate
	var walk func(e *Expr)
	walk = func(e *Expr) {
		if e == nil {
			return
		}
		if e.Kind == ExprBinary && e.BinOp == OpAnd {
			walk(e.Left)
			walk(e.Right)
			return
		}
		if e.Kind == ExprLike && e.Child != nil && e.Child.Kind == ExprFieldRef {
			if e.Negated && !sqlSemantics {
				return
			}
			if e.CaseInsensitive && !sqlSemantics {
				return
			}
			if col, ok := colByPath[e.Child.Path]; ok {
				out = append(out, collections.ColumnZonePredicate{
					Column:          col,
					Op:              collections.ColumnZoneOpLike,
					IsString:        true,
					StrVal:          e.Pattern,
					CaseInsensitive: e.CaseInsensitive,
					Negated:         e.Negated,
				})
			}
			return
		}
		if e.Kind == ExprInList && e.Child != nil && e.Child.Kind == ExprFieldRef && len(e.List) > 0 {
			if (e.Negated || e.MatchArrayElem || e.MongoTypeBracket) && !sqlSemantics {
				return
			}
			col, ok := colByPath[e.Child.Path]
			if !ok {
				return
			}
			if e.List[0].Kind == KindInt64 {
				set := make([]int64, 0, len(e.List))
				allInt := true
				for _, v := range e.List {
					if v.Kind != KindInt64 {
						allInt = false
						break
					}
					set = append(set, v.I64)
				}
				if allInt {
					out = append(out, collections.ColumnZonePredicate{
						Column:  col,
						Op:      collections.ColumnZoneOpIn,
						IntSet:  set,
						Negated: e.Negated,
					})
				}
			} else if e.List[0].Kind == KindString {
				set := make([]string, 0, len(e.List))
				allStr := true
				for _, v := range e.List {
					if v.Kind != KindString {
						allStr = false
						break
					}
					set = append(set, v.AsString())
				}
				if allStr {
					out = append(out, collections.ColumnZonePredicate{
						Column:   col,
						Op:       collections.ColumnZoneOpIn,
						IsString: true,
						StrSet:   set,
						Negated:  e.Negated,
					})
				}
			}
			return
		}
		if e.Kind == ExprBinary && e.Left != nil && e.Right != nil {
			if (e.MatchArrayElem || e.MongoTypeBracket) && !sqlSemantics {
				return
			}
			var fieldPath string
			var lit Value
			var op BinaryOp
			if e.Left.Kind == ExprFieldRef && (e.Right.Kind == ExprLiteral || e.Right.Kind == ExprParamRef) {
				fieldPath = e.Left.Path
				lit = resolveZoneLit(e.Right, cp.opts.Params)
				op = e.BinOp
			} else if e.Right.Kind == ExprFieldRef && (e.Left.Kind == ExprLiteral || e.Left.Kind == ExprParamRef) {
				fieldPath = e.Right.Path
				lit = resolveZoneLit(e.Left, cp.opts.Params)
				op = flipZoneBinOp(e.BinOp)
			} else {
				return
			}
			col, ok := colByPath[fieldPath]
			if !ok {
				return
			}
			var zop collections.ColumnZoneOp
			switch op {
			case OpEq:
				zop = collections.ColumnZoneOpEq
			case OpNeq:
				if !sqlSemantics {
					return
				}
				zop = collections.ColumnZoneOpNeq
			case OpLt:
				if !sqlSemantics {
					return
				}
				zop = collections.ColumnZoneOpLt
			case OpLte:
				if !sqlSemantics {
					return
				}
				zop = collections.ColumnZoneOpLte
			case OpGt:
				zop = collections.ColumnZoneOpGt
			case OpGte:
				zop = collections.ColumnZoneOpGte
			default:
				return
			}
			switch lit.Kind {
			case KindInt64:
				out = append(out, collections.ColumnZonePredicate{
					Column: col,
					Op:     zop,
					IntVal: lit.I64,
				})
			case KindString:
				out = append(out, collections.ColumnZonePredicate{
					Column:   col,
					Op:       zop,
					IsString: true,
					StrVal:   lit.AsString(),
				})
			}
		}
	}
	walk(root)
	return out
}

func resolveZoneLit(e *Expr, params []Value) Value {
	if e == nil {
		return NullValue()
	}
	if e.Kind == ExprLiteral {
		return e.Lit
	}
	if e.Kind == ExprParamRef && e.ParamIndex >= 0 && e.ParamIndex < len(params) {
		return params[e.ParamIndex]
	}
	return NullValue()
}

func flipZoneBinOp(op BinaryOp) BinaryOp {
	switch op {
	case OpLt:
		return OpGt
	case OpLte:
		return OpGte
	case OpGt:
		return OpLt
	case OpGte:
		return OpLte
	default:
		return op
	}
}

// columnarPreFilterForceDisable is a test-only toggle allowing parity tests
// and microbenchmarks to compare identical queries with PREWHERE enabled vs disabled.
var columnarPreFilterForceDisable atomic.Bool

// columnarDictHashesForceDisable is a test-only toggle allowing parity tests
// and A/B benchmarks to compare cached PopulateDictHashes against the uncached
// xxh3 fallback path.
var columnarDictHashesForceDisable atomic.Bool

func wantPopulateDictHashes(cond bool) bool {
	return cond && !columnarDictHashesForceDisable.Load()
}

// columnarDictCodesU32ForceDisable is a test-only toggle allowing parity tests
// and A/B benchmarks to compare zero-copy DictCodesU32 against widened int64
// DictCodes on identical compiled queries.
var columnarDictCodesU32ForceDisable atomic.Bool

func wantAcceptDictCodesU32() bool {
	return !columnarDictCodesU32ForceDisable.Load()
}

// columnarPreFilterStatsHook is an optional test-only observer invoked once
// per completed columnar scan so unit tests can assert PREWHERE part/granule
// pruning counts directly without adding overhead to production execution.
var columnarPreFilterStatsHook atomic.Pointer[func(collections.ColumnarBatchScanStats)]

func notifyColumnarPreFilterStatsHook(stats collections.ColumnarBatchScanStats) {
	if h := columnarPreFilterStatsHook.Load(); h != nil && *h != nil {
		(*h)(stats)
	}
}

func fastFilterHasDictPred(preds []columnarFastPred) bool {
	for i := range preds {
		if isDictPredKind(preds[i].kind) {
			return true
		}
	}
	return false
}

func columnarBatchVisibleRows(batch *collections.ProjectedColumnBatch) int64 {
	if batch.Visible == nil {
		return int64(batch.Rows)
	}
	var visCount int64
	for _, v := range batch.Visible {
		if v {
			visCount++
		}
	}
	return visCount
}

type columnarPreFilterWorkerState struct {
	lutScratch                []uint8
	lutBufs                   [][]uint8
	lutBufAcc                 []int64
	luts                      [][]uint8
	lutHits                   []int // cached buildDictPredLUT hit counts aligned with luts; <0 means unset
	order                     []int
	fnOrder                   []int // rebuilt per batch in consumeCachedActiveLUTs so fallback combined batches never omit active predicates
	physStarts                []int // physical start row offset for each kept granule when trackPhysGranules is true
	matchedRows               []int // per-granule surviving row indices handed off from PreFilterGranule -> fn
	matchedRowsAcc            int64 // bytes accounted to pf.curMem for cap(matchedRows)*8
	matchedPartIdx            int
	matchedGen                uint64
	matchedPartID             uint64
	matchedPhysFirstRow       int
	matchedBatchRows          int
	matchedAlwaysTrueMask     uint64
	matchedHasAlwaysTrueSlice bool
	matchedVisPtr             *bool
	matchedVisLen             int
	matchedValid              bool
	partIdx                   int
	gen                       uint64
	partID                    uint64
	valid                     bool
	granuleMode               bool
	impossible                bool
	fallbackPartIdx           int
	fallbackGen               uint64
	fallbackPartID            uint64
	fallbackMasks             []uint64
	lastFailedBytes           int64
	physPartIdx               int
	physGen                   uint64
	physPartID                uint64
}

func (ws *columnarPreFilterWorkerState) hasFallbackMask(partIdx int, gen, partID uint64, mask uint64) bool {
	if mask == 0 || len(ws.fallbackMasks) == 0 ||
		ws.fallbackPartIdx != partIdx || ws.fallbackGen != gen || ws.fallbackPartID != partID {
		return false
	}
	for _, fm := range ws.fallbackMasks {
		if (mask & fm) == fm {
			return true
		}
	}
	return false
}

func (ws *columnarPreFilterWorkerState) recordFallbackMask(partIdx int, gen, partID uint64, mask uint64) {
	if mask == 0 {
		return
	}
	if ws.fallbackPartIdx != partIdx || ws.fallbackGen != gen || ws.fallbackPartID != partID {
		ws.fallbackPartIdx = partIdx
		ws.fallbackGen = gen
		ws.fallbackPartID = partID
		ws.fallbackMasks = ws.fallbackMasks[:0]
	}
	for _, fm := range ws.fallbackMasks {
		if (mask & fm) == fm {
			return
		}
	}
	ws.fallbackMasks = append(ws.fallbackMasks, mask)
}

// columnarPartLUTCache caches per-part dictionary LUTs per worker across
// zero-copy granules when PREWHERE is not active (e.g. single-column dict
// filters such as COUNT(*) WHERE URL LIKE '%google%').
type columnarPartLUTCache struct {
	lutBufs          [][]uint8
	luts             [][]uint8
	lutHits          []int
	accounted        []int64
	order            []int
	partIdx          int
	gen              uint64
	partID           uint64
	valid            bool
	impossible       bool
	noFitPartIdx     int
	noFitGen         uint64
	noFitPartID      uint64
	noFitMasks       []uint64
	lastFailedBytes  int64
	curMem           *atomic.Int64
	maxMem           int64
	failOpenOnBudget bool
	disableLUT       bool
	budgetErr        error
}

func (c *columnarPartLUTCache) hasNoFitMask(partIdx int, gen, partID uint64, mask uint64) bool {
	if mask == 0 || len(c.noFitMasks) == 0 ||
		c.noFitPartIdx != partIdx || c.noFitGen != gen || c.noFitPartID != partID {
		return false
	}
	for _, fm := range c.noFitMasks {
		if (mask & fm) == fm {
			return true
		}
	}
	return false
}

func (c *columnarPartLUTCache) recordNoFitMask(partIdx int, gen, partID uint64, mask uint64) {
	if mask == 0 {
		return
	}
	if c.noFitPartIdx != partIdx || c.noFitGen != gen || c.noFitPartID != partID {
		c.noFitPartIdx = partIdx
		c.noFitGen = gen
		c.noFitPartID = partID
		c.noFitMasks = c.noFitMasks[:0]
	}
	for _, fm := range c.noFitMasks {
		if (mask & fm) == fm {
			return
		}
	}
	c.noFitMasks = append(c.noFitMasks, mask)
}

func (c *columnarPartLUTCache) totalAccounted() int64 {
	var total int64
	for _, acc := range c.accounted {
		total += acc
	}
	return total
}

func (c *columnarPartLUTCache) releaseSlot(i int) {
	if i < 0 {
		return
	}
	if i < len(c.luts) {
		c.luts[i] = nil
	}
	if i < len(c.lutHits) {
		c.lutHits[i] = 0
	}
	var oldBuf []uint8
	if i < len(c.lutBufs) {
		oldBuf = c.lutBufs[i]
		c.lutBufs[i] = nil
	}
	if i < len(c.accounted) && c.accounted[i] > 0 {
		if c.curMem != nil {
			c.curMem.Add(-c.accounted[i])
		}
		c.accounted[i] = 0
	}
	releaseColumnarLUT(oldBuf)
}

func (c *columnarPartLUTCache) setMemoryBudget(cur *atomic.Int64, maxMem int64) {
	c.curMem = cur
	c.maxMem = maxMem
	c.noFitMasks = c.noFitMasks[:0]
}

func (c *columnarPartLUTCache) setFailOpenOnBudget(failOpen bool) {
	c.failOpenOnBudget = failOpen
}

func (c *columnarPartLUTCache) setDisableLUT(disable bool) {
	c.disableLUT = disable
	if disable {
		c.releaseBuffers()
	}
}

func (c *columnarPartLUTCache) takeBudgetErr() error {
	err := c.budgetErr
	c.budgetErr = nil
	return err
}

func (c *columnarPartLUTCache) ensureLUTBuf(i, dLen int) ([]uint8, error) {
	return c.ensureLUTBufWithReserve(i, dLen, 0)
}

func (c *columnarPartLUTCache) ensureLUTBufWithReserve(i, dLen int, reserveRem int64) ([]uint8, error) {
	if i >= len(c.lutBufs) {
		next := make([][]uint8, i+1)
		copy(next, c.lutBufs)
		c.lutBufs = next
	}
	if len(c.accounted) < len(c.lutBufs) {
		next := make([]int64, len(c.lutBufs))
		copy(next, c.accounted)
		c.accounted = next
	}
	if cap(c.lutBufs[i]) >= dLen {
		return c.lutBufs[i][:dLen], nil
	}
	// Detach references BEFORE refunding and releasing the previous capacity.
	if i < len(c.luts) {
		c.luts[i] = nil
	}
	oldBuf := c.lutBufs[i]
	c.lutBufs[i] = nil
	if c.accounted[i] > 0 && c.curMem != nil {
		c.curMem.Add(-c.accounted[i])
		c.accounted[i] = 0
	}
	releaseColumnarLUT(oldBuf)
	need := int64(dLen)
	c.lastFailedBytes = 0
	var maxCap int64
	if c.maxMem > 0 && c.curMem != nil {
		if !tryReserveAtomicMem(c.curMem, nil, need, c.maxMem) {
			c.lastFailedBytes = need
			return nil, ErrMemoryLimitExceeded
		}
		if reserveRem < 0 {
			reserveRem = 0
		}
		if padHeadroom := c.maxMem - c.curMem.Load() - reserveRem; padHeadroom > 0 {
			maxCap = need + padHeadroom
		} else {
			maxCap = need
		}
	}
	buf := acquireColumnarLUT(dLen, maxCap)
	if c.maxMem > 0 && c.curMem != nil {
		if extra := int64(cap(buf)) - need; extra > 0 {
			if !tryReserveAtomicMem(c.curMem, nil, extra, c.maxMem) {
				// Concurrent worker consumed headroom after maxCap snapshot;
				// return pooled bucket buffer and retry exact-size allocation.
				releaseColumnarLUT(buf)
				buf = make([]uint8, dLen)
				if exactExtra := int64(cap(buf)) - need; exactExtra > 0 && !tryReserveAtomicMem(c.curMem, nil, exactExtra, c.maxMem) {
					c.curMem.Add(-need)
					c.lastFailedBytes = int64(cap(buf))
					return nil, ErrMemoryLimitExceeded
				}
			}
		}
		c.accounted[i] = int64(cap(buf))
	} else if c.curMem != nil {
		c.curMem.Add(int64(cap(buf)))
		c.accounted[i] = int64(cap(buf))
	}
	c.lutBufs[i] = buf
	return buf, nil
}

func (c *columnarPartLUTCache) releaseBuffers() {
	clear(c.luts)
	for i := range c.lutBufs {
		if old := c.lutBufs[i]; old != nil {
			c.lutBufs[i] = nil
			releaseColumnarLUT(old)
		}
	}
	c.lutBufs = c.lutBufs[:0]
	c.luts = c.luts[:0]
	c.lutHits = c.lutHits[:0]
	c.order = c.order[:0]
	c.valid = false
	c.impossible = false
	if c.curMem != nil {
		for i := range c.accounted {
			if c.accounted[i] > 0 {
				c.curMem.Add(-c.accounted[i])
				c.accounted[i] = 0
			}
		}
	}
	c.accounted = c.accounted[:0]
}

func (c *columnarPartLUTCache) release() {
	c.releaseBuffers()
	c.budgetErr = nil
	c.lastFailedBytes = 0
	c.noFitMasks = c.noFitMasks[:0]
	c.noFitPartIdx = 0
	c.noFitGen = 0
	c.noFitPartID = 0
}

// isCheapPositiveDictLikePred reports whether p is a positive case-sensitive
// exact, prefix, or match-all LIKE predicate that is cheaper to keep in the
// zone-predicate phase than to defer to PartDictFilter.
func isCheapPositiveDictLikePred(p *columnarFastPred) bool {
	return !p.negated && p.kind == colPredDictLike && !p.caseInsensitive &&
		(p.likeFast == likeFastExact || p.likeFast == likeFastPrefix || p.likeFast == likeFastMatchAll)
}

// allowsRawDictFilterCallbacks reports whether ScanProjectedColumnsParallel
// will honor PartDictFilter / GranuleDictColFilter for ctx. Non-bypass RLS
// scans disable both callbacks centrally, so callers must retain LIKE zone
// predicates and non-deferred PREWHERE when this returns false.
func (cp *CompiledPlan) allowsRawDictFilterCallbacks(ctx context.Context) bool {
	if cp == nil || cp.col == nil || !cp.col.RLSEnabled() {
		return true
	}
	resolved, err := cp.col.ResolveRLSRead(ctx)
	return err == nil && resolved.Bypass
}

func isCheapPositiveLikeZonePred(zp collections.ColumnZonePredicate) bool {
	if zp.Op != collections.ColumnZoneOpLike || zp.Negated || zp.CaseInsensitive {
		return false
	}
	kind, _ := classifyLikePattern([]byte(zp.StrVal), false)
	return kind == likeFastExact || kind == likeFastPrefix || kind == likeFastMatchAll
}

// evalPartDictLikePrefilter evaluates deferred expensive positive dict-LIKE
// predicates first at the scanner's dictionary stage, and only evaluates
// negated NOT LIKE predicates once all positive checks pass, caching built
// SIMD LUTs and hit counts on c so surviving parts reuse them without
// rescanning DictArena. Cheap positive LIKE predicates (exact/prefix/match-all)
// stay in the zone phase and are skipped here.
// Returns false to prune a zero-hit part before row-code or payload decoding.
func (c *columnarPartLUTCache) evalPartDictLikePrefilter(
	colNames []string,
	preds []columnarFastPred,
	gen, partID uint64,
	partIdx int,
	semantics NullSemantics,
	lookup func(colName string) (collections.ProjectedColumnSlice, bool),
) bool {
	canCache := gen != 0 || partID != 0
	initialized := false
	evalOne := func(i int, p *columnarFastPred) (keep bool, handled bool) {
		if p.slotIdx < 0 || p.slotIdx >= len(colNames) {
			return true, false
		}
		col, ok := lookup(colNames[p.slotIdx])
		if !ok {
			return true, false
		}
		dLen := dictColumnLen(&col)
		if dLen == 0 {
			return false, true
		}
		if !initialized {
			c.valid = false
			c.impossible = false
			if cap(c.luts) < len(preds) {
				c.luts = make([][]uint8, len(preds))
			} else {
				c.luts = c.luts[:len(preds)]
				clear(c.luts)
			}
			if cap(c.lutHits) < len(preds) {
				c.lutHits = make([]int, len(preds))
			} else {
				c.lutHits = c.lutHits[:len(preds)]
				clear(c.lutHits)
			}
			if len(c.lutBufs) < len(preds) {
				next := make([][]uint8, len(preds))
				copy(next, c.lutBufs)
				c.lutBufs = next
			}
			initialized = true
		}
		buf, err := c.ensureLUTBufWithReserve(i, dLen, 0)
		if err != nil {
			// Fail open: do not prune part; evalActiveLUTs will propagate ErrMemoryLimitExceeded.
			return true, false
		}
		hits := buildDictPredLUTWithBudget(&col, p, buf, c.curMem, c.maxMem)
		if hits == 0 {
			c.valid = canCache
			c.impossible = true
			c.partIdx = partIdx
			c.gen = gen
			c.partID = partID
			return false, true
		}
		c.luts[i] = buf
		c.lutHits[i] = hits
		return true, true
	}
	// Stage 1: deferred expensive positive LIKE checks (reject zero-hit parts
	// before touching any negated NOT LIKE dictionary).
	for i := range preds {
		p := &preds[i]
		if (p.kind != colPredDictLike && p.kind != colPredDictMultiLike) || p.negated || isCheapPositiveDictLikePred(p) {
			continue
		}
		if keep, _ := evalOne(i, p); !keep {
			return false
		}
	}
	// Stage 2: negated NOT LIKE checks only after all positive LIKE checks pass.
	// Restrict dictionary-only negated LIKE pruning to SQL null semantics: under
	// non-SQL semantics (e.g. NullSemanticsMongo), NULL/missing rows evaluate to
	// true for negated LIKE and must be kept until validateDictFilterBatch runs.
	if semantics == NullSemanticsSQL {
		for i := range preds {
			p := &preds[i]
			if (p.kind != colPredDictLike && p.kind != colPredDictMultiLike) || !p.negated {
				continue
			}
			if keep, _ := evalOne(i, p); !keep {
				return false
			}
		}
	}
	if initialized {
		c.valid = canCache
		c.impossible = false
		c.partIdx = partIdx
		c.gen = gen
		c.partID = partID
	}
	return true
}

func (c *columnarPartLUTCache) evalActiveLUTs(
	batch *collections.ProjectedColumnBatch,
	preds []columnarFastPred,
	semantics NullSemantics,
) (luts [][]uint8, order []int, allAlwaysTrue bool, impossible bool, ok bool) {
	c.budgetErr = nil
	if c.disableLUT {
		return nil, nil, false, false, false
	}
	if !validateDictFilterBatch(batch, preds, semantics) {
		return nil, nil, false, false, false
	}
	canCachePart := batch.Generation != 0 || batch.PartID != 0
	samePart := c.valid && canCachePart &&
		c.partIdx == batch.PartIdx && c.gen == batch.Generation && c.partID == batch.PartID
	if samePart && c.impossible {
		return nil, nil, false, true, true
	}

	// Pre-scan active dictionary predicates so a predicate set that cannot fit
	// in c.maxMem on its own fails fast before building any partial LUTs (and
	// without evicting valid cached LUTs built for a smaller active subset).
	var activeMask uint64
	var minActiveBytes int64
	trackMask := len(preds) <= 64
	for i := range preds {
		p := &preds[i]
		if fastPredAlwaysTrue(batch, p, semantics) || !isDictPredKind(p.kind) {
			continue
		}
		col := &batch.Columns[p.slotIdx]
		if isLightDictEmptyPred(col, p) {
			if p.kind == colPredDictEq && col.DictEmptyCode < 0 {
				c.valid = canCachePart
				c.impossible = true
				c.partIdx = batch.PartIdx
				c.gen = batch.Generation
				c.partID = batch.PartID
				return nil, nil, false, true, true
			}
			continue
		}
		dLen := dictColumnLen(col)
		if dLen == 0 {
			c.valid = canCachePart
			c.impossible = true
			c.partIdx = batch.PartIdx
			c.gen = batch.Generation
			c.partID = batch.PartID
			return nil, nil, false, true, true
		}
		if trackMask {
			activeMask |= uint64(1) << uint(i)
		}
		minActiveBytes += int64(dLen)
	}
	if c.maxMem > 0 && c.curMem != nil {
		if (c.failOpenOnBudget && minActiveBytes > c.maxMem) || (canCachePart && trackMask && activeMask != 0 && c.hasNoFitMask(batch.PartIdx, batch.Generation, batch.PartID, activeMask)) {
			if !samePart {
				c.releaseBuffers()
			}
			c.budgetErr = ErrMemoryLimitExceeded
			return nil, nil, false, false, false
		}
	}

	prepareSlices := func() {
		c.valid = false
		c.impossible = false
		if cap(c.luts) < len(preds) {
			c.luts = make([][]uint8, len(preds))
		} else {
			c.luts = c.luts[:len(preds)]
			clear(c.luts)
		}
		if cap(c.lutHits) < len(preds) {
			c.lutHits = make([]int, len(preds))
		} else {
			c.lutHits = c.lutHits[:len(preds)]
			clear(c.lutHits)
		}
		if len(c.lutBufs) < len(preds) {
			next := make([][]uint8, len(preds))
			copy(next, c.lutBufs)
			c.lutBufs = next
		}
	}

	hadHeldBufs := c.totalAccounted() > 0
	if !samePart {
		prepareSlices()
	}

	var scoresStack [16]int
	var scores []int
	if len(preds) <= len(scoresStack) {
		scores = scoresStack[:0]
	} else {
		scores = make([]int, 0, len(preds))
	}
	for attempt := 0; attempt < 2; attempt++ {
		c.order = c.order[:0]
		scores = scores[:0]
		var newlyBuiltSlots [16]int
		newlyBuilt := newlyBuiltSlots[:0]
		retryFresh := false
		for i := range preds {
			p := &preds[i]
			if fastPredAlwaysTrue(batch, p, semantics) {
				continue
			}
			col := &batch.Columns[p.slotIdx]
			if isLightDictEmptyPred(col, p) {
				if p.kind == colPredDictEq && col.DictEmptyCode < 0 {
					c.valid = canCachePart
					c.impossible = true
					c.partIdx = batch.PartIdx
					c.gen = batch.Generation
					c.partID = batch.PartID
					return nil, nil, false, true, true
				}
				if p.kind == colPredDictNeq && col.DictEmptyCode < 0 && col.Valid == nil && col.Missing == nil {
					continue
				}
				c.order = append(c.order, i)
				scores = append(scores, columnarPredSelectivityScore(p, 0, 0, true))
				continue
			}
			if !isDictPredKind(p.kind) {
				c.order = append(c.order, i)
				scores = append(scores, columnarPredSelectivityScore(p, 0, 0, false))
				continue
			}
			dLen := dictColumnLen(col)
			if dLen == 0 {
				c.valid = canCachePart
				c.impossible = true
				c.partIdx = batch.PartIdx
				c.gen = batch.Generation
				c.partID = batch.PartID
				return nil, nil, false, true, true
			}
			lut := c.luts[i]
			if lut == nil || len(lut) != dLen {
				var remUnbuilt int64
				if c.maxMem > 0 && c.curMem != nil {
					for j := i + 1; j < len(preds); j++ {
						pj := &preds[j]
						if fastPredAlwaysTrue(batch, pj, semantics) || !isDictPredKind(pj.kind) {
							continue
						}
						colj := &batch.Columns[pj.slotIdx]
						if isLightDictEmptyPred(colj, pj) {
							continue
						}
						dj := dictColumnLen(colj)
						if dj > 0 && (j >= len(c.luts) || c.luts[j] == nil || len(c.luts[j]) != dj) && (j >= len(c.lutBufs) || cap(c.lutBufs[j]) < dj) {
							remUnbuilt += int64(dj)
						}
					}
				}
				buf, err := c.ensureLUTBufWithReserve(i, dLen, remUnbuilt)
				if err != nil {
					if attempt == 0 && hadHeldBufs && errors.Is(err, ErrMemoryLimitExceeded) {
						c.releaseBuffers()
						samePart = false
						prepareSlices()
						retryFresh = true
						break
					}
					if errors.Is(err, ErrMemoryLimitExceeded) && c.maxMem > 0 {
						failedBytes := c.lastFailedBytes
						if failedBytes <= 0 {
							failedBytes = int64(dLen)
						}
						if c.totalAccounted()+failedBytes > c.maxMem && canCachePart && trackMask && activeMask != 0 {
							c.recordNoFitMask(batch.PartIdx, batch.Generation, batch.PartID, activeMask)
						}
					}
					if !samePart {
						c.releaseBuffers()
					} else {
						for _, idx := range newlyBuilt {
							c.releaseSlot(idx)
						}
					}
					c.budgetErr = err
					return nil, nil, false, false, false
				}
				newlyBuilt = append(newlyBuilt, i)
				hits := buildDictPredLUTWithBudget(col, p, buf, c.curMem, c.maxMem)
				if hits == 0 {
					c.valid = canCachePart
					c.impossible = true
					c.partIdx = batch.PartIdx
					c.gen = batch.Generation
					c.partID = batch.PartID
					return nil, nil, false, true, true
				}
				c.luts[i] = buf
				if len(c.lutHits) <= i {
					next := make([]int, len(preds))
					copy(next, c.lutHits)
					c.lutHits = next
				}
				c.lutHits[i] = hits
			}
			hits := -1
			if i < len(c.lutHits) {
				hits = c.lutHits[i]
			}
			c.order = append(c.order, i)
			scores = append(scores, columnarPredSelectivityScore(p, hits, dLen, false))
		}
		if retryFresh {
			continue
		}
		break
	}
	if len(c.order) == 0 {
		return nil, nil, true, false, true
	}
	if len(c.order) > 1 {
		sortColumnarPredOrder(c.order, scores)
	}
	c.valid = canCachePart
	c.impossible = false
	c.partIdx = batch.PartIdx
	c.gen = batch.Generation
	c.partID = batch.PartID
	return c.luts, c.order, false, false, true
}

// computeColumnarFilterOnlyColumns returns a []bool aligned with scanCols
// marking columns used strictly for fast-filter evaluation (never read by
// nonFilterSlots), only when every predicate in fastFilter is schema-guaranteed
// not to trigger EvalBool fallback and every predicate on a candidate column
// has a bound ZonePredicate.
func computeColumnarFilterOnlyColumns(
	meta collections.CollectionMeta,
	scanFields []string,
	scanCols []string,
	fastFilter []columnarFastPred,
	zonePreds []collections.ColumnZonePredicate,
	semantics NullSemantics,
	nonFilterSlots map[int]bool,
) []bool {
	if semantics != NullSemanticsSQL || len(scanCols) == 0 || len(fastFilter) == 0 || len(zonePreds) == 0 {
		return nil
	}
	layout, err := collections.ResolveTypedStorageLayout(meta)
	if err != nil || !layout.Enabled {
		return nil
	}
	fieldByName := make(map[string]collections.TypedStorageField, len(layout.Fields)*2)
	for _, f := range layout.Fields {
		if f.Name != "" {
			fieldByName[f.Name] = f
		}
		if f.Path != "" {
			fieldByName[f.Path] = f
		}
	}
	// Layer 1 schema guarantee: every fastFilter predicate must match a column
	// type guaranteed to pass validateDictFilterBatch without EvalBool fallback.
	for i := range fastFilter {
		p := &fastFilter[i]
		if p.slotIdx < 0 || p.slotIdx >= len(scanCols) {
			return nil
		}
		f, ok := fieldByName[scanCols[p.slotIdx]]
		if !ok && p.slotIdx < len(scanFields) {
			f, ok = fieldByName[scanFields[p.slotIdx]]
		}
		if !ok {
			return nil
		}
		if isNullPredKind(p.kind) {
			continue
		}
		if isDictPredKind(p.kind) {
			if f.ValueType != collections.ColumnStoreValueString || !f.Dictionary || f.Nullable {
				return nil
			}
		} else {
			switch f.ValueType {
			case collections.ColumnStoreValueInt64,
				collections.ColumnStoreValueInt32,
				collections.ColumnStoreValueInt16,
				collections.ColumnStoreValueInt8,
				collections.ColumnStoreValueUint32,
				collections.ColumnStoreValueUint16,
				collections.ColumnStoreValueUint8:
			default:
				return nil
			}
		}
	}

	out := make([]bool, len(scanCols))
	any := false
	for s := range scanCols {
		if nonFilterSlots[s] {
			continue
		}
		seenPred := false
		allBound := true
		for i := range fastFilter {
			if fastFilter[i].slotIdx != s {
				continue
			}
			seenPred = true
			if fastFilter[i].zonePredIdx <= 0 {
				allBound = false
				break
			}
		}
		if seenPred && allBound {
			out[s] = true
			any = true
		}
	}
	if !any {
		return nil
	}
	return out
}

func countColumnarDictFilterMatchesWithLUTs(
	batch *collections.ProjectedColumnBatch,
	preds []columnarFastPred,
	luts [][]uint8,
	order []int,
	selScratch *[]int,
) int64 {
	if batch.Rows == 0 {
		return 0
	}
	if len(order) == 0 {
		if allColumnarFastPredsAlwaysTrue(batch, preds, NullSemanticsSQL) {
			return columnarBatchVisibleRows(batch)
		}
		return 0
	}
	if len(order) == 1 {
		pi := order[0]
		p0 := &preds[pi]
		if isDictPredKind(p0.kind) && !fastPredAlwaysTrue(batch, p0, NullSemanticsSQL) {
			col0 := &batch.Columns[p0.slotIdx]
			lut := luts[pi]
			nullable0 := col0.Valid != nil || col0.Missing != nil
			vis := batch.Visible
			if lut == nil && isLightDictEmptyPred(col0, p0) {
				isEq := p0.kind == colPredDictEq
				if codesU32 := col0.DictCodesU32; len(codesU32) == batch.Rows {
					return countDictEmptyPredSingle(codesU32, col0, isEq, vis, nullable0, batch.Rows)
				}
				return countDictEmptyPredSingle(col0.DictCodes, col0, isEq, vis, nullable0, batch.Rows)
			}
			var cnt int64
			if codesU32 := col0.DictCodesU32; len(codesU32) == batch.Rows {
				uLutLen32 := uint32(len(lut))
				if !nullable0 && vis == nil {
					for _, c := range codesU32 {
						if c < uLutLen32 {
							cnt += int64(lut[c])
						}
					}
					return cnt
				}
				for r := 0; r < batch.Rows; r++ {
					if (vis != nil && !vis[r]) || (nullable0 && columnarRowIsNullOrMissing(col0, r)) {
						continue
					}
					if c := codesU32[r]; c < uLutLen32 {
						cnt += int64(lut[c])
					}
				}
				return cnt
			}
			codes := col0.DictCodes
			uLutLen := uint64(len(lut))
			if !nullable0 && vis == nil {
				for _, c := range codes {
					if uint64(c) < uLutLen {
						cnt += int64(lut[c])
					}
				}
				return cnt
			}
			for r := 0; r < batch.Rows; r++ {
				if (vis != nil && !vis[r]) || (nullable0 && columnarRowIsNullOrMissing(col0, r)) {
					continue
				}
				if c := codes[r]; uint64(c) < uLutLen {
					cnt += int64(lut[c])
				}
			}
			return cnt
		}
	}
	var buf []int
	if selScratch != nil {
		buf = (*selScratch)[:0]
	}
	matched := evalColumnarDictFilterMaskWithLUTs(batch, preds, luts, order, buf)
	if selScratch != nil {
		*selScratch = matched[:0]
	}
	return int64(len(matched))
}

// columnarPreFilterSpec encapsulates PREWHERE filter-first column decoding for
// ScanProjectedColumnsParallel when an infallible fast filter references a
// strict subset of the scan's projected columns.
type columnarPreFilterSpec struct {
	preCols           []string
	prePreds          []columnarFastPred
	preToFull         []int // maps prePreds[k] -> original fullPreds index when len(prePreds) < len(fullPreds)
	fullPreds         []columnarFastPred
	semantics         NullSemantics
	trackPhysGranules bool
	collectSurvivors  bool // when true (and len(preToFull)==0), PreFilterGranule collects exact surviving row indices for fn
	workers           []columnarPreFilterWorkerState
	curMem            *atomic.Int64
	maxMem            int64
	failOpenOnBudget  bool
	disableLUT        bool
}

// setCollectSurvivors enables exact per-granule surviving-row handoff from
// PreFilterGranule to fn when prePreds covers 100% of fullPreds, avoiding
// redundant re-evaluation of identical predicates on surviving granules.
func (pf *columnarPreFilterSpec) setCollectSurvivors(enable bool) {
	if pf == nil {
		return
	}
	pf.collectSurvivors = enable && len(pf.preToFull) == 0
}

func (pf *columnarPreFilterSpec) setMemoryBudget(cur *atomic.Int64, maxMem int64) {
	if pf == nil {
		return
	}
	pf.curMem = cur
	pf.maxMem = maxMem
	for wi := range pf.workers {
		pf.workers[wi].fallbackMasks = pf.workers[wi].fallbackMasks[:0]
	}
}

// setFailOpenOnBudget configures PREWHERE to fail open (keeping all granules
// for downstream row-wise evaluation without allocating an oversized LUT) when
// a dictionary LUT exceeds a fixed sub-budget smaller than the query's maxMem.
func (pf *columnarPreFilterSpec) setFailOpenOnBudget(failOpen bool) {
	if pf == nil {
		return
	}
	pf.failOpenOnBudget = failOpen
}

func (pf *columnarPreFilterSpec) setDisableLUT(disable bool) {
	if pf == nil {
		return
	}
	pf.disableLUT = disable
	if disable {
		pf.release()
	}
}

func (pf *columnarPreFilterSpec) release() {
	if pf == nil {
		return
	}
	for wi := range pf.workers {
		ws := &pf.workers[wi]
		pf.releaseWorkerState(ws)
		ws.fnOrder = ws.fnOrder[:0]
		ws.fallbackMasks = ws.fallbackMasks[:0]
		ws.lastFailedBytes = 0
		ws.physStarts = ws.physStarts[:0]
	}
}

// reclaimWorkerLUTBufs frees unused prior-part LUT buffers and shrinks
// oversized active LUT buffers on ws (excluding excludeIdx) so swapped
// per-predicate dictionary sizes across parts do not spuriously fail under a
// tight memory budget. Returns true if any charged bytes were reclaimed.
func (pf *columnarPreFilterSpec) reclaimWorkerLUTBufs(ws *columnarPreFilterWorkerState, excludeIdx int) bool {
	if pf == nil || ws == nil || pf.curMem == nil {
		return false
	}
	reclaimed := false
	// Pass 1: free any buffer not referenced by the current part (ws.luts[j] == nil).
	for j := range ws.lutBufs {
		if j == excludeIdx {
			continue
		}
		if j < len(ws.luts) && ws.luts[j] != nil {
			continue
		}
		var oldBuf []uint8
		if ws.lutBufs[j] != nil {
			oldBuf = ws.lutBufs[j]
			ws.lutBufs[j] = nil
		}
		if j < len(ws.lutBufAcc) && ws.lutBufAcc[j] > 0 {
			pf.curMem.Add(-ws.lutBufAcc[j])
			ws.lutBufAcc[j] = 0
			reclaimed = true
		}
		releaseColumnarLUT(oldBuf)
	}
	// Pass 2: shrink oversized active buffers retained from a larger prior part.
	for j := range ws.lutBufs {
		if j == excludeIdx || j >= len(ws.luts) || ws.luts[j] == nil || j >= len(ws.lutBufAcc) {
			continue
		}
		active := ws.luts[j]
		oldBuf := ws.lutBufs[j]
		oldAcc := ws.lutBufAcc[j]
		need := int64(len(active))
		if oldAcc <= need {
			continue
		}
		// Reserve the replacement's full size BEFORE allocating it so live LUT
		// bytes never exceed pf.maxMem while old and new slices coexist; refund
		// oldAcc only after replacing both references.
		if pf.maxMem > 0 && !tryReserveAtomicMem(pf.curMem, nil, need, pf.maxMem) {
			continue
		}
		shrunk := make([]uint8, len(active))
		newAcc := int64(cap(shrunk))
		if pf.maxMem > 0 {
			if extra := newAcc - need; extra > 0 {
				if !tryReserveAtomicMem(pf.curMem, nil, extra, pf.maxMem) {
					pf.curMem.Add(-need)
					continue
				}
			}
		} else {
			pf.curMem.Add(newAcc)
		}
		if newAcc >= oldAcc {
			pf.curMem.Add(-newAcc)
			continue
		}
		copy(shrunk, active)
		ws.luts[j] = shrunk
		ws.lutBufs[j] = shrunk
		pf.curMem.Add(-oldAcc)
		ws.lutBufAcc[j] = newAcc
		releaseColumnarLUT(oldBuf)
		reclaimed = true
	}
	return reclaimed
}

func (pf *columnarPreFilterSpec) ensureWorkerLUTBuf(ws *columnarPreFilterWorkerState, i, dLen int) ([]uint8, error) {
	return pf.ensureWorkerLUTBufWithReserve(ws, i, dLen, 0)
}

func (pf *columnarPreFilterSpec) ensureWorkerLUTBufWithReserve(ws *columnarPreFilterWorkerState, i, dLen int, reserveRem int64) ([]uint8, error) {
	if len(ws.lutBufAcc) < len(ws.lutBufs) {
		next := make([]int64, len(ws.lutBufs))
		copy(next, ws.lutBufAcc)
		ws.lutBufAcc = next
	}
	if cap(ws.lutBufs[i]) >= dLen {
		return ws.lutBufs[i][:dLen], nil
	}
	// Detach references BEFORE refunding and returning previous capacity.
	if i < len(ws.luts) {
		ws.luts[i] = nil
	}
	if i < len(ws.lutHits) {
		ws.lutHits[i] = -1
	}
	oldBuf := ws.lutBufs[i]
	ws.lutBufs[i] = nil
	if ws.lutBufAcc[i] > 0 && pf.curMem != nil {
		pf.curMem.Add(-ws.lutBufAcc[i])
		ws.lutBufAcc[i] = 0
	}
	releaseColumnarLUT(oldBuf)
	need := int64(dLen)
	ws.lastFailedBytes = 0
	reclaimed := false
	var maxCap int64
	if pf.maxMem > 0 && pf.curMem != nil {
		if !tryReserveAtomicMem(pf.curMem, nil, need, pf.maxMem) {
			reclaimed = pf.reclaimWorkerLUTBufs(ws, i)
			if !reclaimed || !tryReserveAtomicMem(pf.curMem, nil, need, pf.maxMem) {
				ws.lastFailedBytes = need
				return nil, ErrMemoryLimitExceeded
			}
		}
		if reserveRem < 0 {
			reserveRem = 0
		}
		if padHeadroom := pf.maxMem - pf.curMem.Load() - reserveRem; padHeadroom > 0 {
			maxCap = need + padHeadroom
		} else {
			maxCap = need
		}
	}
	buf := acquireColumnarLUT(dLen, maxCap)
	if pf.maxMem > 0 && pf.curMem != nil {
		if extra := int64(cap(buf)) - need; extra > 0 {
			if !tryReserveAtomicMem(pf.curMem, nil, extra, pf.maxMem) {
				if !reclaimed && pf.reclaimWorkerLUTBufs(ws, i) && tryReserveAtomicMem(pf.curMem, nil, extra, pf.maxMem) {
					// Reclaiming oversized buffers freed enough headroom for bucket cap.
				} else {
					// Return pooled bucket buffer and retry exact-size allocation.
					releaseColumnarLUT(buf)
					buf = make([]uint8, dLen)
					if exactExtra := int64(cap(buf)) - need; exactExtra > 0 {
						if !tryReserveAtomicMem(pf.curMem, nil, exactExtra, pf.maxMem) {
							if !reclaimed && pf.reclaimWorkerLUTBufs(ws, i) && tryReserveAtomicMem(pf.curMem, nil, exactExtra, pf.maxMem) {
								// Reclaimed headroom covers exact slice cap.
							} else {
								pf.curMem.Add(-need)
								ws.lastFailedBytes = int64(cap(buf))
								return nil, ErrMemoryLimitExceeded
							}
						}
					}
				}
			}
		}
		ws.lutBufAcc[i] = int64(cap(buf))
	} else if pf.curMem != nil {
		pf.curMem.Add(int64(cap(buf)))
		ws.lutBufAcc[i] = int64(cap(buf))
	}
	ws.lutBufs[i] = buf
	return buf, nil
}

func (pf *columnarPreFilterSpec) workerAccountedBytes(ws *columnarPreFilterWorkerState) int64 {
	if ws == nil {
		return 0
	}
	var total int64
	for _, acc := range ws.lutBufAcc {
		total += acc
	}
	return total
}

func (pf *columnarPreFilterSpec) releaseWorkerSlot(ws *columnarPreFilterWorkerState, i int) {
	if ws == nil || i < 0 {
		return
	}
	if i < len(ws.luts) {
		ws.luts[i] = nil
	}
	if i < len(ws.lutHits) {
		ws.lutHits[i] = -1
	}
	var oldBuf []uint8
	if i < len(ws.lutBufs) {
		oldBuf = ws.lutBufs[i]
		ws.lutBufs[i] = nil
	}
	if i < len(ws.lutBufAcc) && ws.lutBufAcc[i] > 0 {
		if pf.curMem != nil {
			pf.curMem.Add(-ws.lutBufAcc[i])
		}
		ws.lutBufAcc[i] = 0
	}
	releaseColumnarLUT(oldBuf)
}

func (pf *columnarPreFilterSpec) releaseWorkerState(ws *columnarPreFilterWorkerState) {
	if pf == nil || ws == nil {
		return
	}
	clear(ws.luts)
	for i := range ws.lutBufs {
		if old := ws.lutBufs[i]; old != nil {
			ws.lutBufs[i] = nil
			releaseColumnarLUT(old)
		}
	}
	if ws.lutScratch != nil {
		old := ws.lutScratch
		ws.lutScratch = nil
		releaseColumnarLUT(old)
	}
	ws.luts = ws.luts[:0]
	ws.lutHits = ws.lutHits[:0]
	ws.lutBufs = ws.lutBufs[:0]
	ws.order = ws.order[:0]
	ws.matchedRows = nil
	if ws.matchedRowsAcc > 0 && pf.curMem != nil {
		pf.curMem.Add(-ws.matchedRowsAcc)
	}
	ws.matchedRowsAcc = 0
	ws.matchedValid = false
	ws.matchedVisPtr = nil
	ws.matchedVisLen = 0
	ws.valid = false
	ws.impossible = false
	if pf.curMem != nil {
		for i := range ws.lutBufAcc {
			if ws.lutBufAcc[i] > 0 {
				pf.curMem.Add(-ws.lutBufAcc[i])
				ws.lutBufAcc[i] = 0
			}
		}
	}
	ws.lutBufAcc = ws.lutBufAcc[:0]
}

func (pf *columnarPreFilterSpec) prepareWorkerLUTSlices(ws *columnarPreFilterWorkerState) {
	n := len(pf.prePreds)
	if cap(ws.luts) < n {
		ws.luts = make([][]uint8, n)
	} else {
		ws.luts = ws.luts[:n]
		clear(ws.luts)
	}
	if cap(ws.lutHits) < n {
		ws.lutHits = make([]int, n)
	} else {
		ws.lutHits = ws.lutHits[:n]
	}
	for i := range ws.lutHits {
		ws.lutHits[i] = -1
	}
	if len(ws.lutBufs) < n {
		next := make([][]uint8, n)
		copy(next, ws.lutBufs)
		ws.lutBufs = next
	}
	if len(ws.lutBufAcc) < n {
		next := make([]int64, n)
		copy(next, ws.lutBufAcc)
		ws.lutBufAcc = next
	}
}

// buildColumnarPreFilterSpec extracts filter-only columns and remapped fast
// predicates whenever fastFilter is infallible and references a strict subset
// of scanCols so non-matching parts and granules skip decoding remaining
// payload columns and their dictionaries.
func buildColumnarPreFilterSpec(
	scanCols []string,
	filterExpr *CompiledExpr,
	fastFilter []columnarFastPred,
	semantics NullSemantics,
	workers int,
	trackPhysGranules bool,
) *columnarPreFilterSpec {
	return buildColumnarPreFilterSpecWithOptions(scanCols, filterExpr, fastFilter, semantics, workers, trackPhysGranules, false)
}

// buildColumnarPreFilterSpecWithLazyLike is the lazy-dict-LIKE-aware variant
// of buildColumnarPreFilterSpec for executors that evaluate deferred
// other-column dict LIKE/NOT LIKE predicates via columnarLazyDictLikeCache.
func buildColumnarPreFilterSpecWithLazyLike(
	scanCols []string,
	filterExpr *CompiledExpr,
	fastFilter []columnarFastPred,
	semantics NullSemantics,
	workers int,
	trackPhysGranules bool,
) *columnarPreFilterSpec {
	return buildColumnarPreFilterSpecWithOptions(scanCols, filterExpr, fastFilter, semantics, workers, trackPhysGranules, true)
}

func buildColumnarPreFilterSpecWithOptions(
	scanCols []string,
	filterExpr *CompiledExpr,
	fastFilter []columnarFastPred,
	semantics NullSemantics,
	workers int,
	trackPhysGranules bool,
	deferOtherColDictLike bool,
) *columnarPreFilterSpec {
	if columnarPreFilterForceDisable.Load() || len(scanCols) <= 1 || len(fastFilter) == 0 || !isInfallibleTopNExpr(filterExpr) {
		return nil
	}
	for i := range fastFilter {
		if fastFilter[i].slotIdx < 0 || fastFilter[i].slotIdx >= len(scanCols) {
			return nil
		}
	}

	// When a lazy-dict-LIKE-enabled executor combines cheap non-LIKE
	// predicate(s) with expensive dict LIKE/NOT LIKE predicate(s) on *other*
	// columns, omit those other-column LIKE predicates from PREWHERE so
	// granules with 0 cheap matches skip decoding the LIKE columns completely,
	// and surviving granules evaluate dict LIKE lazily on surviving rows. Keep
	// any LIKE predicate whose column is already decoded by a cheap predicate
	// so PREWHERE still prunes payload columns.
	preSource := fastFilter
	var preToFull []int
	if deferOtherColDictLike && !lazyDictLikeForceDisable.Load() && fastFilterHasCheapAndExpensiveDictLike(fastFilter) {
		cheapCols := make(map[string]struct{}, len(fastFilter))
		for i := range fastFilter {
			if !isExpensiveDictLikePred(&fastFilter[i]) {
				cheapCols[scanCols[fastFilter[i].slotIdx]] = struct{}{}
			}
		}
		kept := make([]columnarFastPred, 0, len(fastFilter))
		preToFull = make([]int, 0, len(fastFilter))
		for i := range fastFilter {
			if !isExpensiveDictLikePred(&fastFilter[i]) {
				kept = append(kept, fastFilter[i])
				preToFull = append(preToFull, i)
			} else if _, sameCol := cheapCols[scanCols[fastFilter[i].slotIdx]]; sameCol {
				kept = append(kept, fastFilter[i])
				preToFull = append(preToFull, i)
			}
		}
		preSource = kept
	}

	slots := make([]int, 0, len(preSource))
	for i := range preSource {
		slots = append(slots, preSource[i].slotIdx)
	}
	sort.Ints(slots)

	colToPreIdx := make(map[string]int, len(slots))
	preCols := make([]string, 0, len(slots))
	for _, s := range slots {
		name := scanCols[s]
		if _, exists := colToPreIdx[name]; !exists {
			colToPreIdx[name] = len(preCols)
			preCols = append(preCols, name)
		}
	}
	if len(preCols) == 0 {
		return nil
	}
	hasPayloadCol := false
	for _, name := range scanCols {
		if _, inPre := colToPreIdx[name]; !inPre {
			hasPayloadCol = true
			break
		}
	}
	if !hasPayloadCol {
		return nil
	}

	prePreds := make([]columnarFastPred, len(preSource))
	for i := range preSource {
		prePreds[i] = preSource[i]
		prePreds[i].slotIdx = colToPreIdx[scanCols[preSource[i].slotIdx]]
	}
	if workers < 1 {
		workers = 1
	}
	return &columnarPreFilterSpec{
		preCols:           preCols,
		prePreds:          prePreds,
		preToFull:         preToFull,
		fullPreds:         fastFilter,
		semantics:         semantics,
		trackPhysGranules: trackPhysGranules,
		workers:           make([]columnarPreFilterWorkerState, workers),
	}
}

func (pf *columnarPreFilterSpec) preFilterColumns() []string {
	if pf == nil {
		return nil
	}
	return pf.preCols
}

func (pf *columnarPreFilterSpec) makePreFilterFn(
	ctx context.Context,
	scanCount *atomic.Int64,
	maxScan int64,
	onErr func(error) error,
) func(workerID int, batch *collections.ProjectedColumnBatch, keepGranules []bool) (bool, error) {
	if pf == nil {
		return nil
	}
	return func(workerID int, batch *collections.ProjectedColumnBatch, keepGranules []bool) (bool, error) {
		if err := ctx.Err(); err != nil {
			if onErr != nil {
				return false, onErr(err)
			}
			return false, err
		}
		var ws *columnarPreFilterWorkerState
		if workerID >= 0 && workerID < len(pf.workers) {
			ws = &pf.workers[workerID]
			ws.valid = false
			ws.granuleMode = false
			ws.impossible = false
			ws.matchedValid = false
			ws.physStarts = ws.physStarts[:0]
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
		if batch.Rows == 0 || visCount == 0 {
			return false, nil
		}
		if allColumnarFastPredsAlwaysTrue(batch, pf.prePreds, pf.semantics) {
			if len(keepGranules) > 0 && len(batch.GranuleRowOffsets) == len(keepGranules)+1 {
				offs := batch.GranuleRowOffsets
				anyMatch := false
				for g := 0; g < len(keepGranules); g++ {
					hasVis := batch.Visible == nil
					if !hasVis {
						for r := offs[g]; r < offs[g+1]; r++ {
							if batch.Visible[r] {
								hasVis = true
								break
							}
						}
					}
					keepGranules[g] = hasVis
					if hasVis {
						anyMatch = true
						if pf.trackPhysGranules && ws != nil {
							physStart := offs[g]
							if len(batch.GranulePhysicalFirstRows) == len(keepGranules) {
								physStart = batch.GranulePhysicalFirstRows[g]
							}
							ws.physStarts = append(ws.physStarts, physStart)
						}
					}
				}
				if pf.trackPhysGranules && ws != nil && len(ws.physStarts) > 0 {
					ws.physPartIdx = batch.PartIdx
					ws.physGen = batch.Generation
					ws.physPartID = batch.PartID
				}
				return anyMatch, nil
			}
			return true, nil
		}
		if !validateDictFilterBatch(batch, pf.prePreds, pf.semantics) {
			// Fail open: keep all granules so fn falls back to general EvalBool.
			return true, nil
		}
		var tmpWS columnarPreFilterWorkerState
		activeWS := ws
		if activeWS == nil {
			activeWS = &tmpWS
			defer pf.releaseWorkerState(activeWS)
		}
		hadHeldBufs := pf.workerAccountedBytes(activeWS) > 0
		pf.prepareWorkerLUTSlices(activeWS)
		var scoresStack [16]int
		var scores []int
		if len(pf.prePreds) <= len(scoresStack) {
			scores = scoresStack[:0]
		} else {
			scores = make([]int, 0, len(pf.prePreds))
		}
		for attempt := 0; attempt < 2; attempt++ {
			activeWS.order = activeWS.order[:0]
			scores = scores[:0]
			retryFresh := false
			for i := range pf.prePreds {
				p := &pf.prePreds[i]
				if fastPredAlwaysTrue(batch, p, pf.semantics) {
					continue
				}
				col := &batch.Columns[p.slotIdx]
				if isLightDictEmptyPred(col, p) {
					if p.kind == colPredDictEq && col.DictEmptyCode < 0 {
						return false, nil
					}
					if p.kind == colPredDictNeq && col.DictEmptyCode < 0 && col.Valid == nil && col.Missing == nil {
						continue
					}
					activeWS.order = append(activeWS.order, i)
					scores = append(scores, columnarPredSelectivityScore(p, 0, 0, true))
					continue
				}
				if !isDictPredKind(p.kind) {
					activeWS.order = append(activeWS.order, i)
					scores = append(scores, columnarPredSelectivityScore(p, 0, 0, false))
					continue
				}
				dLen := dictColumnLen(col)
				if dLen == 0 {
					return false, nil
				}
				if pf.disableLUT {
					pf.releaseWorkerState(activeWS)
					for g := range keepGranules {
						keepGranules[g] = true
					}
					return true, nil
				}
				var remUnbuilt int64
				if pf.maxMem > 0 && pf.curMem != nil {
					for j := i + 1; j < len(pf.prePreds); j++ {
						pj := &pf.prePreds[j]
						if fastPredAlwaysTrue(batch, pj, pf.semantics) || !isDictPredKind(pj.kind) {
							continue
						}
						colj := &batch.Columns[pj.slotIdx]
						if isLightDictEmptyPred(colj, pj) {
							continue
						}
						dj := dictColumnLen(colj)
						if dj > 0 && (j >= len(activeWS.lutBufs) || cap(activeWS.lutBufs[j]) < dj) {
							remUnbuilt += int64(dj)
						}
					}
				}
				buf, err := pf.ensureWorkerLUTBufWithReserve(activeWS, i, dLen, remUnbuilt)
				if err != nil {
					if attempt == 0 && hadHeldBufs && errors.Is(err, ErrMemoryLimitExceeded) {
						pf.releaseWorkerState(activeWS)
						pf.prepareWorkerLUTSlices(activeWS)
						retryFresh = true
						break
					}
					pf.releaseWorkerState(activeWS)
					if pf.failOpenOnBudget && errors.Is(err, ErrMemoryLimitExceeded) {
						for g := range keepGranules {
							keepGranules[g] = true
						}
						return true, nil
					}
					if onErr != nil {
						return false, onErr(err)
					}
					return false, err
				}
				hits := buildDictPredLUTWithBudget(col, p, buf, pf.curMem, pf.maxMem)
				if hits == 0 {
					return false, nil
				}
				activeWS.luts[i] = buf
				if i < len(activeWS.lutHits) {
					activeWS.lutHits[i] = hits
				}
				activeWS.order = append(activeWS.order, i)
				scores = append(scores, columnarPredSelectivityScore(p, hits, dLen, false))
			}
			if retryFresh {
				continue
			}
			break
		}
		if len(activeWS.order) == 0 {
			return true, nil
		}
		if len(activeWS.order) > 1 {
			sortColumnarPredOrder(activeWS.order, scores)
		}
		luts := activeWS.luts
		order := activeWS.order

		anyMatch := false
		if len(keepGranules) > 0 && len(batch.GranuleRowOffsets) == len(keepGranules)+1 {
			offs := batch.GranuleRowOffsets
			for g := 0; g < len(keepGranules); g++ {
				if rangeHasColumnarDictFilterMatch(batch, pf.prePreds, luts, order, offs[g], offs[g+1]) {
					keepGranules[g] = true
					anyMatch = true
					if pf.trackPhysGranules && ws != nil {
						physStart := offs[g]
						if len(batch.GranulePhysicalFirstRows) == len(keepGranules) {
							physStart = batch.GranulePhysicalFirstRows[g]
						}
						ws.physStarts = append(ws.physStarts, physStart)
					}
				} else {
					keepGranules[g] = false
				}
			}
			if pf.trackPhysGranules && ws != nil && len(ws.physStarts) > 0 {
				ws.physPartIdx = batch.PartIdx
				ws.physGen = batch.Generation
				ws.physPartID = batch.PartID
			}
		} else {
			anyMatch = rangeHasColumnarDictFilterMatch(batch, pf.prePreds, luts, order, 0, batch.Rows)
		}
		if !anyMatch {
			return false, nil
		}
		if ws != nil {
			ws.partIdx = batch.PartIdx
			ws.gen = batch.Generation
			ws.partID = batch.PartID
			ws.valid = true
			ws.granuleMode = false
		}
		return true, nil
	}
}

// makePreFilterGranuleFn returns a zero-copy per-granule PREWHERE callback for
// ColumnarBatchScanOptions.PreFilterGranule. Dictionary LUTs are built at most
// once per (workerID, PartIdx, Generation, PartID) and reused across all
// granules of the part (and by fn via consumeCachedActiveLUTs).
func (pf *columnarPreFilterSpec) makePreFilterGranuleFn(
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
		var ws *columnarPreFilterWorkerState
		if workerID >= 0 && workerID < len(pf.workers) {
			ws = &pf.workers[workerID]
			ws.matchedValid = false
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
		if batch.Rows == 0 || visCount == 0 {
			return false, nil
		}
		if allColumnarFastPredsAlwaysTrue(batch, pf.prePreds, pf.semantics) {
			return true, nil
		}
		canCachePart := ws != nil && (batch.Generation != 0 || batch.PartID != 0)
		samePart := canCachePart && ws.valid && ws.granuleMode &&
			ws.partIdx == batch.PartIdx && ws.gen == batch.Generation && ws.partID == batch.PartID
		if samePart && ws.impossible {
			return false, nil
		}
		if !validateDictFilterBatch(batch, pf.prePreds, pf.semantics) {
			// Fail open: keep granule so fn falls back to general EvalBool.
			return true, nil
		}

		// Pre-scan active dict predicates so non-fitting active sets fail open
		// without building partial LUTs or discarding cached smaller subsets.
		var activeMask uint64
		var minActiveBytes int64
		trackMask := len(pf.prePreds) <= 64
		for i := range pf.prePreds {
			p := &pf.prePreds[i]
			if fastPredAlwaysTrue(batch, p, pf.semantics) || !isDictPredKind(p.kind) {
				continue
			}
			col := &batch.Columns[p.slotIdx]
			if isLightDictEmptyPred(col, p) {
				if p.kind == colPredDictEq && col.DictEmptyCode < 0 {
					if ws != nil {
						ws.partIdx = batch.PartIdx
						ws.gen = batch.Generation
						ws.partID = batch.PartID
						ws.valid = canCachePart
						ws.granuleMode = true
						ws.impossible = true
					}
					return false, nil
				}
				continue
			}
			dLen := dictColumnLen(col)
			if dLen == 0 {
				if ws != nil {
					ws.partIdx = batch.PartIdx
					ws.gen = batch.Generation
					ws.partID = batch.PartID
					ws.valid = canCachePart
					ws.granuleMode = true
					ws.impossible = true
				}
				return false, nil
			}
			if trackMask {
				activeMask |= uint64(1) << uint(i)
			}
			minActiveBytes += int64(dLen)
		}
		if pf.disableLUT && minActiveBytes > 0 {
			return true, nil
		}
		if pf.failOpenOnBudget && pf.maxMem > 0 && pf.curMem != nil {
			if minActiveBytes > pf.maxMem || (canCachePart && trackMask && activeMask != 0 && ws.hasFallbackMask(batch.PartIdx, batch.Generation, batch.PartID, activeMask)) {
				if !samePart && ws != nil {
					pf.releaseWorkerState(ws)
				}
				return true, nil
			}
		}

		var tmpWS columnarPreFilterWorkerState
		activeWS := ws
		if activeWS == nil {
			activeWS = &tmpWS
			defer pf.releaseWorkerState(activeWS)
			samePart = false
			canCachePart = false
		}

		hadHeldBufs := pf.workerAccountedBytes(activeWS) > 0
		if !samePart {
			activeWS.valid = false
			activeWS.granuleMode = true
			activeWS.impossible = false
			pf.prepareWorkerLUTSlices(activeWS)
		}

		var scoresStack [16]int
		var scores []int
		if len(pf.prePreds) <= len(scoresStack) {
			scores = scoresStack[:0]
		} else {
			scores = make([]int, 0, len(pf.prePreds))
		}
		for attempt := 0; attempt < 2; attempt++ {
			activeWS.order = activeWS.order[:0]
			scores = scores[:0]
			var newlyBuiltSlots [16]int
			newlyBuilt := newlyBuiltSlots[:0]
			retryFresh := false
			for i := range pf.prePreds {
				p := &pf.prePreds[i]
				if fastPredAlwaysTrue(batch, p, pf.semantics) {
					continue
				}
				col := &batch.Columns[p.slotIdx]
				if isLightDictEmptyPred(col, p) {
					if p.kind == colPredDictEq && col.DictEmptyCode < 0 {
						activeWS.partIdx = batch.PartIdx
						activeWS.gen = batch.Generation
						activeWS.partID = batch.PartID
						activeWS.valid = canCachePart
						activeWS.granuleMode = true
						activeWS.impossible = true
						return false, nil
					}
					if p.kind == colPredDictNeq && col.DictEmptyCode < 0 && col.Valid == nil && col.Missing == nil {
						continue
					}
					activeWS.order = append(activeWS.order, i)
					scores = append(scores, columnarPredSelectivityScore(p, 0, 0, true))
					continue
				}
				if !isDictPredKind(p.kind) {
					activeWS.order = append(activeWS.order, i)
					scores = append(scores, columnarPredSelectivityScore(p, 0, 0, false))
					continue
				}
				dLen := dictColumnLen(col)
				if dLen == 0 {
					activeWS.partIdx = batch.PartIdx
					activeWS.gen = batch.Generation
					activeWS.partID = batch.PartID
					activeWS.valid = canCachePart
					activeWS.granuleMode = true
					activeWS.impossible = true
					return false, nil
				}
				lut := activeWS.luts[i]
				if lut == nil || len(lut) != dLen {
					var remUnbuilt int64
					if pf.maxMem > 0 && pf.curMem != nil {
						for j := i + 1; j < len(pf.prePreds); j++ {
							pj := &pf.prePreds[j]
							if fastPredAlwaysTrue(batch, pj, pf.semantics) || !isDictPredKind(pj.kind) {
								continue
							}
							colj := &batch.Columns[pj.slotIdx]
							if isLightDictEmptyPred(colj, pj) {
								continue
							}
							dj := dictColumnLen(colj)
							if dj > 0 && (j >= len(activeWS.luts) || activeWS.luts[j] == nil || len(activeWS.luts[j]) != dj) && (j >= len(activeWS.lutBufs) || cap(activeWS.lutBufs[j]) < dj) {
								remUnbuilt += int64(dj)
							}
						}
					}
					buf, err := pf.ensureWorkerLUTBufWithReserve(activeWS, i, dLen, remUnbuilt)
					if err != nil {
						if attempt == 0 && hadHeldBufs && errors.Is(err, ErrMemoryLimitExceeded) {
							pf.releaseWorkerState(activeWS)
							samePart = false
							activeWS.granuleMode = true
							pf.prepareWorkerLUTSlices(activeWS)
							retryFresh = true
							break
						}
						if pf.failOpenOnBudget && errors.Is(err, ErrMemoryLimitExceeded) {
							failedBytes := activeWS.lastFailedBytes
							if failedBytes <= 0 {
								failedBytes = int64(dLen)
							}
							if pf.maxMem > 0 && pf.workerAccountedBytes(activeWS)+failedBytes > pf.maxMem && canCachePart && trackMask && activeMask != 0 {
								activeWS.recordFallbackMask(batch.PartIdx, batch.Generation, batch.PartID, activeMask)
							}
							if !samePart {
								pf.releaseWorkerState(activeWS)
							} else {
								for _, idx := range newlyBuilt {
									pf.releaseWorkerSlot(activeWS, idx)
								}
							}
							return true, nil
						}
						pf.releaseWorkerState(activeWS)
						if onErr != nil {
							return false, onErr(err)
						}
						return false, err
					}
					newlyBuilt = append(newlyBuilt, i)
					hits := buildDictPredLUTWithBudget(col, p, buf, pf.curMem, pf.maxMem)
					if hits == 0 {
						activeWS.partIdx = batch.PartIdx
						activeWS.gen = batch.Generation
						activeWS.partID = batch.PartID
						activeWS.valid = canCachePart
						activeWS.granuleMode = true
						activeWS.impossible = true
						return false, nil
					}
					activeWS.luts[i] = buf
					if i < len(activeWS.lutHits) {
						activeWS.lutHits[i] = hits
					}
				}
				hits := -1
				if i < len(activeWS.lutHits) {
					hits = activeWS.lutHits[i]
				}
				activeWS.order = append(activeWS.order, i)
				scores = append(scores, columnarPredSelectivityScore(p, hits, dLen, false))
			}
			if retryFresh {
				continue
			}
			break
		}
		if len(activeWS.order) == 0 {
			return true, nil
		}
		if len(activeWS.order) > 1 {
			sortColumnarPredOrder(activeWS.order, scores)
		}
		activeWS.partIdx = batch.PartIdx
		activeWS.gen = batch.Generation
		activeWS.partID = batch.PartID
		activeWS.valid = canCachePart
		activeWS.granuleMode = true
		activeWS.impossible = false

		if pf.collectSurvivors && ws != nil && len(pf.preToFull) == 0 && len(batch.GranulePhysicalFirstRows) == 1 && len(batch.AlwaysTrueZonePreds) == 0 {
			// Evaluate in bounded stack chunks so rejected granules (where the
			// leading predicate matches rows that later conjuncts reject) never
			// allocate or retain ws.matchedRows, and reserve any survivor buffer
			// growth against pf.curMem/pf.maxMem.
			const survivorChunkRows = 256
			var chunkBuf [survivorChunkRows]int
			out := ws.matchedRows[:0]
			budgetBlocked := false
			for start := 0; start < batch.Rows; start += survivorChunkRows {
				end := start + survivorChunkRows
				if end > batch.Rows {
					end = batch.Rows
				}
				chunk := evalColumnarDictFilterMaskWithLUTsRangePrepared(batch, pf.prePreds, activeWS.luts, activeWS.order, start, end, pf.semantics, chunkBuf[:0])
				if len(chunk) == 0 {
					continue
				}
				needLen := len(out) + len(chunk)
				if needLen > cap(out) {
					newCap := cap(out) * 2
					if newCap < needLen {
						newCap = needLen
					}
					if newCap > batch.Rows {
						newCap = batch.Rows
					}
					newBytes := int64(newCap) * 8
					delta := newBytes - ws.matchedRowsAcc
					if delta > 0 && pf.curMem != nil {
						if pf.maxMem > 0 {
							if !tryReserveAtomicMem(pf.curMem, nil, delta, pf.maxMem) {
								// We already observed >= 1 matching row in chunk; keep
								// the granule without handoff so fn evaluates it cleanly.
								budgetBlocked = true
								break
							}
						} else {
							pf.curMem.Add(delta)
						}
					}
					grown := make([]int, len(out), newCap)
					actualBytes := int64(cap(grown)) * 8
					if pf.curMem != nil && actualBytes > newBytes {
						if pf.maxMem > 0 {
							if !tryReserveAtomicMem(pf.curMem, nil, actualBytes-newBytes, pf.maxMem) {
								if delta > 0 {
									pf.curMem.Add(-delta)
								}
								budgetBlocked = true
								break
							}
						} else {
							pf.curMem.Add(actualBytes - newBytes)
						}
					}
					copy(grown, out)
					out = grown
					ws.matchedRows = grown
					if pf.curMem != nil {
						if actualBytes > newBytes {
							ws.matchedRowsAcc = actualBytes
						} else if delta > 0 {
							ws.matchedRowsAcc = newBytes
						}
					}
				}
				out = append(out, chunk...)
			}
			if budgetBlocked {
				ws.matchedValid = false
				return true, nil
			}
			ws.matchedRows = out
			if len(out) == 0 {
				return false, nil
			}
			ws.matchedValid = true
			ws.matchedPartIdx = batch.PartIdx
			ws.matchedGen = batch.Generation
			ws.matchedPartID = batch.PartID
			ws.matchedPhysFirstRow = batch.GranulePhysicalFirstRows[0]
			ws.matchedBatchRows = batch.Rows
			ws.matchedAlwaysTrueMask = batch.AlwaysTrueZoneMask
			ws.matchedHasAlwaysTrueSlice = false
			if len(batch.Visible) > 0 {
				ws.matchedVisPtr = &batch.Visible[0]
				ws.matchedVisLen = len(batch.Visible)
			} else {
				ws.matchedVisPtr = nil
				ws.matchedVisLen = 0
			}
			return true, nil
		}

		return rangeHasColumnarDictFilterMatch(batch, pf.prePreds, activeWS.luts, activeWS.order, 0, batch.Rows), nil
	}
}

// consumePreFilteredRows returns the exact surviving row indices already
// computed by PreFilterGranule for this exact granule on workerID when
// collectSurvivors is enabled and prePreds covers 100% of fullPreds, avoiding
// redundant re-evaluation of the filter in fn. Callers must treat the returned
// slice as read-only for the current batch callback and must not alias it into
// per-worker reusable selection buffers.
func (pf *columnarPreFilterSpec) consumePreFilteredRows(
	workerID int,
	batch *collections.ProjectedColumnBatch,
) ([]int, bool) {
	if pf == nil || !pf.collectSurvivors || len(pf.preToFull) != 0 || workerID < 0 || workerID >= len(pf.workers) {
		return nil, false
	}
	ws := &pf.workers[workerID]
	if !ws.matchedValid {
		return nil, false
	}
	ws.matchedValid = false
	if ws.matchedPartIdx != batch.PartIdx ||
		ws.matchedGen != batch.Generation ||
		ws.matchedPartID != batch.PartID ||
		ws.matchedBatchRows != batch.Rows ||
		len(batch.GranulePhysicalFirstRows) != 1 ||
		batch.GranulePhysicalFirstRows[0] != ws.matchedPhysFirstRow ||
		ws.matchedAlwaysTrueMask != batch.AlwaysTrueZoneMask ||
		ws.matchedHasAlwaysTrueSlice ||
		len(batch.AlwaysTrueZonePreds) != 0 {
		return nil, false
	}
	if len(batch.Visible) != ws.matchedVisLen || (batch.Visible == nil) != (ws.matchedVisPtr == nil) {
		return nil, false
	}
	if ws.matchedVisLen > 0 && &batch.Visible[0] != ws.matchedVisPtr {
		return nil, false
	}
	return ws.matchedRows, true
}

// consumeCachedActiveLUTs returns cached per-part dictionary LUTs and an active
// evaluation order covering every predicate in pf.fullPreds not guaranteed
// always-true for batch. Unlike consumeCachedLUTs, it tolerates skipped
// always-true predicates and preserves cached LUTs across multiple surviving
// granules of the same part (and when PreFilterGranule falls back to a combined
// part-level batch whose AlwaysTrueZoneMask is narrower than the last granule's).
func (pf *columnarPreFilterSpec) consumeCachedActiveLUTs(
	workerID int,
	batch *collections.ProjectedColumnBatch,
) (luts [][]uint8, order []int, ok bool) {
	if pf == nil || workerID < 0 || workerID >= len(pf.workers) {
		return nil, nil, false
	}
	ws := &pf.workers[workerID]
	if !ws.valid || ws.impossible || ws.partIdx != batch.PartIdx || ws.gen != batch.Generation || ws.partID != batch.PartID {
		return nil, nil, false
	}
	if !ws.granuleMode {
		ws.valid = false
	}
	if len(ws.luts) != len(pf.fullPreds) {
		return nil, nil, false
	}
	if !validateDictFilterBatch(batch, pf.fullPreds, pf.semantics) {
		return nil, nil, false
	}
	// Rebuild active predicate order against batch's own AlwaysTrueZoneMask so
	// no predicate omitted on a more restrictive granule (e.g. during
	// PreFilterGranule -> part-level fallback) can ever be dropped, preserving
	// selectivity ordering across all active predicates.
	ws.fnOrder = ws.fnOrder[:0]
	var scoresStack [16]int
	var scores []int
	if len(pf.fullPreds) <= len(scoresStack) {
		scores = scoresStack[:0]
	} else {
		scores = make([]int, 0, len(pf.fullPreds))
	}
	for i := range pf.fullPreds {
		p := &pf.fullPreds[i]
		if fastPredAlwaysTrue(batch, p, pf.semantics) {
			continue
		}
		col := &batch.Columns[p.slotIdx]
		if isLightDictEmptyPred(col, p) {
			if p.kind == colPredDictEq && col.DictEmptyCode < 0 {
				return nil, nil, false
			}
			if p.kind == colPredDictNeq && col.DictEmptyCode < 0 && col.Valid == nil && col.Missing == nil {
				continue
			}
			ws.fnOrder = append(ws.fnOrder, i)
			scores = append(scores, columnarPredSelectivityScore(p, 0, 0, true))
			continue
		}
		if isDictPredKind(p.kind) {
			dLen := dictColumnLen(col)
			if len(ws.luts[i]) != dLen {
				return nil, nil, false
			}
			hits := -1
			if i < len(ws.lutHits) {
				hits = ws.lutHits[i]
			}
			ws.fnOrder = append(ws.fnOrder, i)
			scores = append(scores, columnarPredSelectivityScore(p, hits, dLen, false))
			continue
		}
		ws.fnOrder = append(ws.fnOrder, i)
		scores = append(scores, columnarPredSelectivityScore(p, 0, 0, false))
	}
	if len(ws.fnOrder) == 0 {
		return nil, nil, false
	}
	if len(ws.fnOrder) > 1 {
		sortColumnarPredOrder(ws.fnOrder, scores)
	}
	return ws.luts, ws.fnOrder, true
}

// cachedLUTHits returns the precomputed buildDictPredLUT hit count for predIdx
// on workerID when valid for the current part, avoiding per-granule rescans of
// borrowed PREWHERE LUTs.
func (pf *columnarPreFilterSpec) cachedLUTHits(workerID, predIdx int) (int, bool) {
	if pf == nil || workerID < 0 || workerID >= len(pf.workers) || predIdx < 0 {
		return 0, false
	}
	ws := &pf.workers[workerID]
	if predIdx >= len(ws.lutHits) || ws.lutHits[predIdx] < 0 {
		return 0, false
	}
	return ws.lutHits[predIdx], true
}

// cachedLUTsForPart returns PREWHERE's already-built per-predicate dictionary
// LUTs and the optional preToFull index map (mapping luts[k] -> original
// fast-filter predicate index; nil means identity) for the same part.
// Callers must verify len(lut) == dictColumnLen(col) before reusing an entry
// and copy if retaining across parts.
func (pf *columnarPreFilterSpec) cachedLUTsForPart(
	workerID int,
	batch *collections.ProjectedColumnBatch,
) ([][]uint8, []int) {
	if pf == nil || workerID < 0 || workerID >= len(pf.workers) {
		return nil, nil
	}
	ws := &pf.workers[workerID]
	if !ws.valid || ws.impossible || ws.partIdx != batch.PartIdx || ws.gen != batch.Generation || ws.partID != batch.PartID {
		return nil, nil
	}
	if len(ws.luts) != len(pf.prePreds) {
		return nil, nil
	}
	return ws.luts, pf.preToFull
}

// consumeCachedLUTs returns the per-part dictionary LUTs and selectivity order
// computed during PreFilter for (workerID, batch), avoiding redundant O(dict)
// string predicate scans in fn on surviving parts.
func (pf *columnarPreFilterSpec) consumeCachedLUTs(
	workerID int,
	batch *collections.ProjectedColumnBatch,
) (luts [][]uint8, order []int, ok bool) {
	if pf == nil || workerID < 0 || workerID >= len(pf.workers) {
		return nil, nil, false
	}
	ws := &pf.workers[workerID]
	if !ws.valid || ws.partIdx != batch.PartIdx || ws.gen != batch.Generation || ws.partID != batch.PartID {
		return nil, nil, false
	}
	ws.valid = false
	if len(ws.luts) != len(pf.fullPreds) || len(ws.order) != len(pf.fullPreds) {
		return nil, nil, false
	}
	if !validateDictFilterBatch(batch, pf.fullPreds, pf.semantics) {
		return nil, nil, false
	}
	for i := range pf.fullPreds {
		if isDictPredKind(pf.fullPreds[i].kind) {
			if len(ws.luts[i]) != dictColumnLen(&batch.Columns[pf.fullPreds[i].slotIdx]) {
				return nil, nil, false
			}
		}
	}
	return ws.luts, ws.order, true
}

// physGranuleStarts returns the physical part start row offset of each kept
// granule in batch when sub-part PREWHERE pruning ran with trackPhysGranules.
func (pf *columnarPreFilterSpec) physGranuleStarts(workerID int, batch *collections.ProjectedColumnBatch) []int {
	if pf == nil || !pf.trackPhysGranules || workerID < 0 || workerID >= len(pf.workers) {
		return nil
	}
	ws := &pf.workers[workerID]
	if len(ws.physStarts) == 0 ||
		ws.physPartIdx != batch.PartIdx ||
		ws.physGen != batch.Generation ||
		ws.physPartID != batch.PartID ||
		len(batch.GranuleRowOffsets) != len(ws.physStarts)+1 {
		return nil
	}
	return ws.physStarts
}

func fillTupleFromColumnBatch(dst []Value, cols []collections.ProjectedColumnSlice, rowIdx int) {
	for ci := range cols {
		col := &cols[ci]
		if col.Missing != nil && col.Missing[rowIdx] {
			dst[ci] = MissingValue()
			continue
		}
		if col.Valid != nil && !col.Valid[rowIdx] {
			dst[ci] = NullValue()
			continue
		}
		switch col.Kind {
		case collections.ProjectedColumnInt64:
			if rowIdx < len(col.Int64s) {
				dst[ci] = Int64Value(col.Int64s[rowIdx])
			} else {
				dst[ci] = NullValue()
			}
		case collections.ProjectedColumnFloat64:
			if rowIdx < len(col.Float64s) {
				dst[ci] = Float64Value(col.Float64s[rowIdx])
			} else {
				dst[ci] = NullValue()
			}
		case collections.ProjectedColumnBool:
			if rowIdx < len(col.Bools) {
				dst[ci] = BoolValue(col.Bools[rowIdx])
			} else {
				dst[ci] = NullValue()
			}
		case collections.ProjectedColumnString:
			if col.DictBytes != nil {
				if code, ok := colDictCodeAt(col, rowIdx); ok && code >= 0 && int(code) < len(col.DictBytes) {
					dst[ci] = StringBytesValue(col.DictBytes[code])
				} else {
					dst[ci] = NullValue()
				}
			} else if len(col.DictOffsets) > 1 {
				if code, ok := colDictCodeAt(col, rowIdx); ok && code >= 0 && int(code)+1 < len(col.DictOffsets) {
					dst[ci] = StringBytesValue(col.DictArena[col.DictOffsets[code]:col.DictOffsets[code+1]])
				} else {
					dst[ci] = NullValue()
				}
			} else if col.Dict != nil {
				if code, ok := colDictCodeAt(col, rowIdx); ok && code >= 0 && int(code) < len(col.Dict) {
					dst[ci] = StringValue(col.Dict[code])
				} else {
					dst[ci] = NullValue()
				}
			} else if rowIdx < len(col.Strings) {
				dst[ci] = StringValue(col.Strings[rowIdx])
			} else {
				dst[ci] = NullValue()
			}
		case collections.ProjectedColumnBytes:
			if rowIdx < len(col.Bytes) {
				dst[ci] = BytesValue(col.Bytes[rowIdx])
			} else {
				dst[ci] = NullValue()
			}
		default:
			dst[ci] = NullValue()
		}
	}
}

// rareIndexedGroupByLimit bounds how many matching secondary-index entries keep
// an analytical GROUP BY on RouteIndexedRowScan before switching to
// RouteColumnarScan. Probing via CoveringIndexQueryCount with Limit = limit+1
// touches zero primary documents and caps work at ~65 index keys.
const rareIndexedGroupByLimit = 64

func (cp *CompiledPlan) findRareGroupByIndexPredicate(ctx context.Context) (collections.IndexedScalarPredicate, bool) {
	if cp.col == nil || len(cp.fallbackIndexPreds) == 0 || cp.fallbackIndexCombinator != collections.IndexedPredicateAnd {
		return collections.IndexedScalarPredicate{}, false
	}
	if cp.plan.Unnest != nil || cp.needsFullDoc || cp.scanNeedsRawDoc {
		return collections.IndexedScalarPredicate{}, false
	}
	for _, ip := range cp.fallbackIndexPreds {
		switch ip.Op {
		case collections.IndexedPredicateEq:
			if ip.Value == nil {
				continue
			}
			b := collections.IndexRangeBound{Value: ip.Value, Inclusive: true}
			res, err := cp.col.RunCoveringIndexQuery(ctx, collections.CoveringIndexQueryRequest{
				IndexName: ip.IndexName,
				Kind:      collections.CoveringIndexQueryCount,
				Prefix:    ip.Prefix,
				Lower:     b,
				Upper:     b,
				Limit:     rareIndexedGroupByLimit + 1,
			})
			if err == nil && res.Count <= rareIndexedGroupByLimit {
				return ip, true
			}
		case collections.IndexedPredicateIn:
			if len(ip.Values) == 0 || len(ip.Values) > rareIndexedGroupByLimit {
				continue
			}
			var total int64
			allOK := true
			for _, v := range ip.Values {
				if v == nil {
					allOK = false
					break
				}
				remaining := int(int64(rareIndexedGroupByLimit+1) - total)
				if remaining <= 0 {
					allOK = false
					break
				}
				b := collections.IndexRangeBound{Value: v, Inclusive: true}
				res, err := cp.col.RunCoveringIndexQuery(ctx, collections.CoveringIndexQueryRequest{
					IndexName: ip.IndexName,
					Kind:      collections.CoveringIndexQueryCount,
					Prefix:    ip.Prefix,
					Lower:     b,
					Upper:     b,
					Limit:     remaining,
				})
				if err != nil {
					allOK = false
					break
				}
				total += res.Count
				if total > rareIndexedGroupByLimit {
					allOK = false
					break
				}
			}
			if allOK && total <= rareIndexedGroupByLimit {
				return ip, true
			}
		}
	}
	return collections.IndexedScalarPredicate{}, false
}

// execColumnarFallback falls back from columnar GROUP BY execution when
// columnar parts are unsupported or unavailable, preferring displaced
// secondary-index predicates when eligible before falling back to a full
// parallel projected scan.
func (cp *CompiledPlan) execColumnarFallback(ctx context.Context, stats *ExecutionStats) ([]Row, error) {
	if len(cp.fallbackIndexPreds) > 0 && cp.plan.Unnest == nil && !cp.needsFullDoc && !cp.scanNeedsRawDoc {
		if stats != nil {
			stats.Route = RouteIndexedRowScan
		}
		return cp.execIndexedRowScanCoreWithPreds(ctx, stats, nil, cp.fallbackIndexPreds, cp.fallbackIndexCombinator, cp.fallbackIndexResidual)
	}
	if stats != nil {
		stats.Route = RouteParallelProjectedScan
	}
	return cp.execParallelProjectedScan(ctx, stats)
}

func (cp *CompiledPlan) execColumnarFallbackWithPriorScan(ctx context.Context, stats *ExecutionStats, priorScanned int64) ([]Row, error) {
	if priorScanned <= 0 {
		return cp.execColumnarFallback(ctx, stats)
	}
	maxScan := cp.opts.MaxScanDocs
	if maxScan > 0 && priorScanned > maxScan {
		return nil, ErrScanLimitExceeded
	}
	cpCopy := *cp
	if maxScan > 0 {
		if priorScanned == maxScan {
			// Any row examined in the fallback executor exceeds maxScan;
			// pass MaxScanDocs=1 so the scan aborts on the first row, then
			// verify combined total below.
			cpCopy.opts.MaxScanDocs = 1
		} else {
			cpCopy.opts.MaxScanDocs = maxScan - priorScanned
		}
	}
	rows, err := cpCopy.execColumnarFallback(ctx, stats)
	if err != nil {
		return nil, err
	}
	if stats != nil {
		stats.RowsExamined += priorScanned
		if maxScan > 0 && stats.RowsExamined > maxScan {
			return nil, ErrScanLimitExceeded
		}
	}
	return rows, nil
}

func (cp *CompiledPlan) execColumnarGroupBy(
	ctx context.Context,
	workers int,
	maxMem int64,
	maxScan int64,
	stats *ExecutionStats,
) ([]Row, error) {
	if rows, handled, err := cp.tryExecColumnarGroupByFoldedOrEarlyExit(ctx, workers, maxMem, maxScan, stats); handled || err != nil {
		return rows, err
	}
	if len(cp.groupKeys) == 0 && len(cp.preProject) == 0 && cp.filterExpr == nil && len(cp.groupAggs) == 1 && cp.groupAggs[0].op == AggCountDistinct && cp.groupAggs[0].fastKind == aggFastField && cp.groupAggs[0].fastSlot >= 0 && cp.groupAggs[0].fastSlot < len(cp.columnarFields) {
		rows, used, err := cp.execColumnarGlobalInt64CountDistinct(ctx, cp.groupAggs[0].fastSlot, workers, maxMem, maxScan, stats)
		if err != nil || used {
			return rows, err
		}
	}
	if rows, used, err := cp.tryExecColumnarGlobalStringCountDistinct(ctx, workers, maxMem, maxScan, stats); err != nil || used {
		return rows, err
	}
	var roaringScanCount atomic.Int64
	cb1b14Attempted := false
	{
		var roaringSinkInvoked atomic.Bool
		roaringCP := cp
		if cp.opts.GroupRowSink != nil {
			origSink := cp.opts.GroupRowSink
			cpCopy := *cp
			cpCopy.opts.GroupRowSink = func(r Row) error {
				roaringSinkInvoked.Store(true)
				return origSink(r)
			}
			roaringCP = &cpCopy
		}
		var roaringStats ExecutionStats
		if stats != nil {
			roaringStats = *stats
		}
		if rows, used, err := roaringCP.tryExecColumnarRoaringCountDistinct(ctx, workers, maxMem, maxScan, &roaringScanCount, &roaringStats); err != nil || used {
			if err != nil && roaringSinkInvoked.Load() {
				if stats != nil {
					*stats = roaringStats
				}
				return rows, err
			}
			if errors.Is(err, collections.ErrColumnQueryPlanUnsupported) {
				return cp.execColumnarFallbackWithPriorScan(ctx, stats, roaringScanCount.Load())
			}
			if errors.Is(err, ErrMemoryLimitExceeded) && maxMem >= cb1b2MinSpillBudgetBytes && maxScan <= 0 {
				// Spill multi-column / wide-int64 COUNT(DISTINCT) natively via queryspill.Store (q095)
				// before falling back to generic tuple-level arenaGroupTable.
				var spillStats ExecutionStats
				if stats != nil {
					spillStats = *stats
				}
				cb1b14Attempted = true
				if sRows, sUsed, sErr := roaringCP.tryExecColumnarCB1B14PartitionedGroupBy(ctx, workers, maxMem, 0, true, &spillStats); sErr != nil || sUsed {
					if !roaringSinkInvoked.Load() && errors.Is(sErr, collections.ErrColumnQueryPlanUnsupported) {
						return cp.execColumnarFallback(ctx, stats)
					}
					if !(errors.Is(sErr, ErrMemoryLimitExceeded) && !roaringSinkInvoked.Load()) {
						if stats != nil && (sErr == nil || roaringSinkInvoked.Load()) {
							*stats = spillStats
						}
						return sRows, sErr
					}
				}
			}
			if !(errors.Is(err, ErrMemoryLimitExceeded) && maxMem >= cb1b2MinSpillBudgetBytes && maxScan <= 0) {
				if stats != nil {
					*stats = roaringStats
				}
				return rows, err
			}
		}
	}
	roaringPriorScanned := roaringScanCount.Load()
	if maxScan > 0 && roaringPriorScanned > 0 {
		if roaringPriorScanned > maxScan {
			return nil, ErrScanLimitExceeded
		}
		return cp.execColumnarFallbackWithPriorScan(ctx, stats, roaringPriorScanned)
	}
	var phPriorScanned int64
	if cp.canEvalColumnarDictRangePreds(true) {
		if phPlan, ok := cp.compilePairHashCountDistinct(); ok {
			var phSinkInvoked atomic.Bool
			phCP := cp
			if cp.opts.GroupRowSink != nil {
				origSink := cp.opts.GroupRowSink
				cpCopy := *cp
				cpCopy.opts.GroupRowSink = func(r Row) error {
					phSinkInvoked.Store(true)
					return origSink(r)
				}
				phCP = &cpCopy
			}
			var phStats ExecutionStats
			if stats != nil {
				phStats = *stats
			}
			rows, used, err := phCP.execColumnarPairHashCountDistinct(ctx, phPlan, workers, maxMem, maxScan, &phStats)
			if err != nil {
				if !phSinkInvoked.Load() && errors.Is(err, collections.ErrColumnQueryPlanUnsupported) {
					if maxScan > 0 && phStats.RowsExamined > 0 {
						if phStats.RowsExamined > maxScan {
							return nil, ErrScanLimitExceeded
						}
						return cp.execColumnarFallbackWithPriorScan(ctx, stats, phStats.RowsExamined)
					}
					return cp.execColumnarFallback(ctx, stats)
				}
				if stats != nil && phSinkInvoked.Load() {
					*stats = phStats
				}
				return nil, err
			}
			if used {
				if stats != nil {
					*stats = phStats
				}
				return rows, nil
			}
			phPriorScanned = phStats.RowsExamined
		}
	}
	if maxScan > 0 && phPriorScanned > 0 {
		if phPriorScanned > maxScan {
			return nil, ErrScanLimitExceeded
		}
		return cp.execColumnarFallbackWithPriorScan(ctx, stats, phPriorScanned)
	}
	if rows, used, err := cp.tryExecColumnarDictTopKFreq(ctx, workers, maxMem, maxScan, stats); err != nil || used {
		return rows, err
	}
	var scanCount atomic.Int64
	skipFastPaths := false
	var sinkInvoked atomic.Bool
	attemptCP := cp
	if cp.opts.GroupRowSink != nil {
		origSink := cp.opts.GroupRowSink
		cpCopy := *cp
		cpCopy.opts.GroupRowSink = func(r Row) error {
			sinkInvoked.Store(true)
			return origSink(r)
		}
		attemptCP = &cpCopy
	}
	var radixStats ExecutionStats
	if stats != nil {
		radixStats = *stats
	}
	if rows, used, err := attemptCP.tryExecColumnarRadixGroupByWithScanCount(ctx, workers, maxMem, maxScan, &scanCount, &radixStats); err != nil || used {
		if err != nil && sinkInvoked.Load() {
			if stats != nil {
				*stats = radixStats
			}
			return rows, err
		}
		if errors.Is(err, collections.ErrColumnQueryPlanUnsupported) {
			return cp.execColumnarFallbackWithPriorScan(ctx, stats, scanCount.Load())
		}
		if errors.Is(err, ErrMemoryLimitExceeded) && maxMem >= cb1b2MinSpillBudgetBytes {
			skipFastPaths = true
		} else {
			if stats != nil {
				*stats = radixStats
			}
			return rows, err
		}
	}
	priorScanned := scanCount.Load()
	if maxScan > 0 && priorScanned > maxScan {
		return nil, ErrScanLimitExceeded
	}
	remMaxScan := maxScan
	if maxScan > 0 && priorScanned > 0 {
		remMaxScan = maxScan - priorScanned
	}
	if !skipFastPaths && (priorScanned == 0 || maxScan == 0 || remMaxScan > 0) {
		skipMultiKey := false
		postMKSpillNeeded := false
		var fastStats ExecutionStats
		if stats != nil {
			fastStats = *stats
		}
		if rows, used, err := attemptCP.tryExecColumnarDictEvalPartitioned(ctx, workers, maxMem, remMaxScan, &fastStats); err != nil || used {
			if err != nil && sinkInvoked.Load() {
				if stats != nil {
					*stats = fastStats
				}
				return rows, err
			}
			if errors.Is(err, collections.ErrColumnQueryPlanUnsupported) {
				return cp.execColumnarFallbackWithPriorScan(ctx, stats, priorScanned)
			}
			if errors.Is(err, ErrMemoryLimitExceeded) && maxMem >= cb1b2MinSpillBudgetBytes && maxScan <= 0 {
				skipMultiKey = true
				postMKSpillNeeded = true
			} else {
				if stats != nil {
					*stats = fastStats
					if err == nil && priorScanned > 0 {
						stats.RowsExamined += priorScanned
					}
				}
				return rows, err
			}
		}
		if !skipMultiKey {
			fastStats = ExecutionStats{}
			if stats != nil {
				fastStats = *stats
			}
			if rows, used, err := attemptCP.tryExecColumnarMultiKeyGroupBy(ctx, workers, maxMem, remMaxScan, &fastStats); err != nil || used {
				if err != nil && sinkInvoked.Load() {
					if stats != nil {
						*stats = fastStats
					}
					return rows, err
				}
				if errors.Is(err, collections.ErrColumnQueryPlanUnsupported) {
					return cp.execColumnarFallbackWithPriorScan(ctx, stats, priorScanned+fastStats.RowsExamined)
				}
				if errors.Is(err, ErrMemoryLimitExceeded) && maxMem >= cb1b2MinSpillBudgetBytes && maxScan <= 0 {
					postMKSpillNeeded = true
				} else {
					if stats != nil {
						*stats = fastStats
						if err == nil && priorScanned > 0 {
							stats.RowsExamined += priorScanned
						}
					}
					return rows, err
				}
			}
		}
		// Spill high-cardinality GROUP BY with string/date MIN/MAX (q064) or multi-column
		// COUNT(DISTINCT) (q095) natively via queryspill.Store when MultiKey declines / exceeds RAM.
		if !cb1b14Attempted && !sinkInvoked.Load() && (priorScanned == 0 || maxScan == 0) {
			fastStats = ExecutionStats{}
			if stats != nil {
				fastStats = *stats
			}
			if rows, used, err := attemptCP.tryExecColumnarCB1B14PartitionedGroupBy(ctx, workers, maxMem, remMaxScan, postMKSpillNeeded, &fastStats); err != nil || used {
				if err != nil && sinkInvoked.Load() {
					if stats != nil {
						*stats = fastStats
					}
					return rows, err
				}
				if errors.Is(err, collections.ErrColumnQueryPlanUnsupported) {
					return cp.execColumnarFallbackWithPriorScan(ctx, stats, priorScanned+fastStats.RowsExamined)
				}
				if !(errors.Is(err, ErrMemoryLimitExceeded) && maxMem >= cb1b2MinSpillBudgetBytes && maxScan <= 0) {
					if stats != nil {
						*stats = fastStats
						if err == nil && priorScanned > 0 {
							stats.RowsExamined += priorScanned
						}
					}
					return rows, err
				}
			}
		}
		if len(cp.groupKeys) == 0 {
			var globalScanCount atomic.Int64
			fastStats = ExecutionStats{}
			if stats != nil {
				fastStats = *stats
			}
			if rows, used, err := attemptCP.tryExecColumnarGlobalFastAggs(ctx, workers, maxMem, remMaxScan, &globalScanCount, &fastStats); err != nil || used {
				if err != nil && sinkInvoked.Load() {
					if stats != nil {
						*stats = fastStats
					}
					return rows, err
				}
				if errors.Is(err, collections.ErrColumnQueryPlanUnsupported) {
					return cp.execColumnarFallbackWithPriorScan(ctx, stats, priorScanned+globalScanCount.Load())
				}
				if !(errors.Is(err, ErrMemoryLimitExceeded) && maxMem >= cb1b2MinSpillBudgetBytes && maxScan <= 0) {
					if stats != nil {
						*stats = fastStats
						if err == nil && priorScanned > 0 {
							stats.RowsExamined += priorScanned
						}
					}
					return rows, err
				}
			}
		}
	}

	var (
		totalMem         atomic.Int64
		workerTbl        = make([]*arenaGroupTable, workers)
		workerScr        = make([]*ExecutorScratch, workers)
		workerSelRows    = make([][]int, workers)
		workerLutScratch = make([][]uint8, workers)
		workerPartLUTs   = make([]columnarPartLUTCache, workers)
		workerRollback   = make([]cb1b2RowRollbackScratch, workers)
		spiller          = newCB1B2GroupBySpiller(workers, maxMem, &totalMem)
	)
	for i := range workerPartLUTs {
		workerPartLUTs[i].setMemoryBudget(&totalMem, maxMem)
	}
	defer func() {
		if spiller != nil {
			spiller.close()
		}
		for i := range workerPartLUTs {
			workerPartLUTs[i].release()
		}
		for i := range workerLutScratch {
			if workerLutScratch[i] != nil {
				releaseColumnarLUT(workerLutScratch[i])
				workerLutScratch[i] = nil
			}
		}
		for i, t := range workerTbl {
			if t != nil {
				t.releaseMemory()
				workerTbl[i] = nil
			}
		}
		for i, s := range workerScr {
			if s != nil {
				s.Release()
				workerScr[i] = nil
			}
		}
	}()

	getWorkerState := func(workerID int) (*arenaGroupTable, *ExecutorScratch, error) {
		if workerID < 0 || workerID >= len(workerTbl) {
			return nil, nil, collections.ErrColumnQueryPlanUnsupported
		}
		if workerTbl[workerID] != nil {
			return workerTbl[workerID], workerScr[workerID], nil
		}
		scratch := AcquireExecutorScratch(maxMem)
		if spiller != nil && maxMem <= 4<<20 {
			// Bound per-worker arena chunk caps under tight spillable budgets so
			// ValueArena's 320 KiB / ByteArena's 64 KiB default first chunks cannot
			// immediately exhaust maxMem on row 1.
			scratch.Bytes.SetMaxBytes(max(maxMem/4, 16<<10))
			scratch.Values.SetMaxBytes(max(maxMem/8, 8<<10))
		}
		scratch.EnsureTuple(cp.totalRowSlots)
		if cap(scratch.GroupKeys) < len(cp.groupKeys) {
			scratch.GroupKeys = make([]Value, len(cp.groupKeys))
		} else {
			scratch.GroupKeys = scratch.GroupKeys[:len(cp.groupKeys)]
		}
		tbl, err := newArenaGroupTable(len(cp.groupKeys), cp.groupAggs, cp.opts.NullSemantics, &scratch.Bytes, &scratch.Values, maxMem, &totalMem)
		if err != nil {
			scratch.Release()
			return nil, nil, err
		}
		tbl.exactIntSumString = cp.opts.ExactIntSumString
		// Each worker owns its exclusive slot workerID in [0, workers).
		workerTbl[workerID] = tbl
		workerScr[workerID] = scratch
		return tbl, scratch, nil
	}

	zonePreds := cp.extractColumnarZonePredicates()
	fastFilter, residualFilter := compileColumnarFastFilterSplit(cp.filterExpr)
	if columnarMixedFilterHasFallibleResidual(fastFilter, residualFilter) {
		zonePreds = cp.extractLeadingSafeZonePredicates()
		fastFilter = nil
		residualFilter = nil
	}
	hasPushedFilter := len(fastFilter) > 0
	hasResidualFilter := len(residualFilter) > 0
	hasFastFilter := hasPushedFilter && !hasResidualFilter
	isCountOnlyFastPath := len(cp.groupKeys) == 0 && len(cp.preProject) == 0 && len(cp.groupAggs) == 1 && cp.groupAggs[0].op == AggCountStar && hasFastFilter
	allowRawDictCallbacks := isCountOnlyFastPath && maxScan <= 0 && cp.allowsRawDictFilterCallbacks(ctx)
	if isCountOnlyFastPath && len(zonePreds) > 0 {
		// Stage cheap zone predicates (non-LIKE and exact/prefix/match-all
		// positive LIKE) ahead of expensive LIKE checks. When PartDictFilter is
		// active, defer both expensive positive LIKE and negated NOT LIKE into
		// its staged callback so zero-hit positive LIKE rejects before scanning
		// wide NOT LIKE dictionaries; otherwise keep all LIKE checks in zone
		// order [cheap, expensive positive LIKE, negated NOT LIKE].
		dropExpensiveLike := allowRawDictCallbacks && fastFilterHasDictPred(fastFilter)
		cheapZone := make([]collections.ColumnZonePredicate, 0, len(zonePreds))
		var posLikeZone, negLikeZone []collections.ColumnZonePredicate
		for _, zp := range zonePreds {
			if zp.Op != collections.ColumnZoneOpLike || isCheapPositiveLikeZonePred(zp) {
				cheapZone = append(cheapZone, zp)
				continue
			}
			if dropExpensiveLike {
				continue
			}
			if zp.Negated {
				negLikeZone = append(negLikeZone, zp)
			} else {
				posLikeZone = append(posLikeZone, zp)
			}
		}
		cheapZone = append(cheapZone, posLikeZone...)
		cheapZone = append(cheapZone, negLikeZone...)
		zonePreds = cheapZone
	}
	fastKeySlot, fastAggs, hasFastSingleKey := cp.compileFastSingleKeyGroupBy()
	dictEvalPlan, hasDictEvalPlan := cp.compileColumnarDictEvalPlan()
	allowLenAggs := maxScan <= 0 &&
		hasDictEvalPlan &&
		(cp.filterExpr == nil || hasFastFilter) &&
		cp.dictEvalPlanSupportsLengthsOnly(dictEvalPlan)
	dictReqs := cp.computeGroupByDictRequirements(fastFilter, residualFilter, allowLenAggs)
	zonePreds, dictReqs = stripLightDictZonePreds(zonePreds, dictReqs, maxScan)
	hasLightDictLengths := false
	for _, req := range dictReqs {
		if req == collections.ProjectedDictLengthsOnly {
			hasLightDictLengths = true
			break
		}
	}
	if hasPushedFilter {
		bindColumnarFastPredsToZone(fastFilter, cp.columnarFields, zonePreds)
	}
	var filterOnlyCols []bool
	if hasPushedFilter && len(zonePreds) > 0 {
		nonFilterSlots := make(map[int]bool, len(cp.columnarFields))
		for _, re := range residualFilter {
			collectCompiledExprSlots(re, nonFilterSlots)
		}
		for _, pp := range cp.preProject {
			collectCompiledExprSlots(pp.expr, nonFilterSlots)
		}
		for _, gk := range cp.groupKeys {
			collectCompiledExprSlots(gk.expr, nonFilterSlots)
		}
		for _, a := range cp.groupAggs {
			collectCompiledExprSlots(a.expr, nonFilterSlots)
		}
		filterOnlyCols = computeColumnarFilterOnlyColumns(cp.col.MetaView(), cp.projectedFields, cp.columnarFields, fastFilter, zonePreds, cp.opts.NullSemantics, nonFilterSlots)
	}
	var preFilter *columnarPreFilterSpec
	if hasPushedFilter {
		preFilter = buildColumnarPreFilterSpec(cp.columnarFields, cp.filterExpr, fastFilter, cp.opts.NullSemantics, workers, false)
		preFilter.setMemoryBudget(&totalMem, maxMem)
		defer preFilter.release()
	}
	emptyMeta := RowMeta{}
	fastSingleStrKey := hasFastSingleKey && isColumnarStringField(cp.col.MetaView(), cp.projectedFields, cp.columnarFields, fastKeySlot)
	dictEvalRawStrKey := hasDictEvalPlan && dictEvalPlan.keyKind == dictEvalKeyField &&
		isColumnarStringField(cp.col.MetaView(), cp.projectedFields, cp.columnarFields, dictEvalPlan.keySlot)
	partDictBeneficial := hasDictEvalPlan || fastSingleStrKey
	usePreFilterGranule := preFilter != nil && !partDictBeneficial
	useZeroCopyGranules := preFilter == nil && !partDictBeneficial
	populateDictHashes := wantPopulateDictHashes((fastSingleStrKey || dictEvalRawStrKey) && len(dictReqs) == 0)
	scanOpts := collections.ColumnarBatchScanOptions{
		EnforceRLS:                    true,
		Workers:                       workers,
		ZonePredicates:                zonePreds,
		FilterOnlyColumns:             filterOnlyCols,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
		PopulateDictRuneLens:          hasDictEvalPlan && dictEvalNeedsPopulateRuneLens(dictEvalPlan, cp.columnarFields, dictReqs),
		PopulateDictHashes:            populateDictHashes,
		DictRequirements:              dictReqs,
		AcceptDictCodesU32:            isCountOnlyFastPath && wantAcceptDictCodesU32(),
		ZeroCopyGranules:              useZeroCopyGranules,
		PreFilterColumns:              preFilter.preFilterColumns(),
	}
	if usePreFilterGranule {
		if !isCountOnlyFastPath {
			preFilter.setCollectSurvivors(true)
		}
		scanOpts.PreFilterGranule = preFilter.makePreFilterGranuleFn(ctx, &scanCount, maxScan, nil)
	} else {
		scanOpts.PreFilter = preFilter.makePreFilterFn(ctx, &scanCount, maxScan, nil)
	}
	useCountOnlyPartDictFilter := isCountOnlyFastPath && maxScan <= 0 && allowRawDictCallbacks && fastFilterHasNonEmptyDictPred(fastFilter, cp.columnarFields, dictReqs)
	if useCountOnlyPartDictFilter {
		scanOpts.PartDictFilter = func(workerID int, gen, partID uint64, partIdx int, lookup func(colName string) (collections.ProjectedColumnSlice, bool)) bool {
			return workerPartLUTs[workerID].evalPartDictLikePrefilter(cp.columnarFields, fastFilter, gen, partID, partIdx, cp.opts.NullSemantics, lookup)
		}
	}
	errCB1B2RestartSpill := errors.New("cb1b2: restart scan in single-worker spill mode")
	var (
		scanStats collections.ColumnarBatchScanStats
		err       error
	)
	for attempt := 0; attempt < 2; attempt++ {
		forceSpillRowLoop := attempt > 0
		if forceSpillRowLoop {
			if spiller != nil {
				spiller.close()
			}
			for i := range workerPartLUTs {
				workerPartLUTs[i].release()
				workerPartLUTs[i].setFailOpenOnBudget(true)
			}
			for i, t := range workerTbl {
				if t != nil {
					t.releaseMemory()
					workerTbl[i] = nil
				}
			}
			for i, s := range workerScr {
				if s != nil {
					s.Release()
					workerScr[i] = nil
				}
			}
			spiller = newCB1B2GroupBySpiller(1, maxMem, &totalMem)
			scanOpts.Workers = 1
			if hasLightDictLengths {
				hasLightDictLengths = false
				dictReqs = cp.computeGroupByDictRequirements(fastFilter, residualFilter, false)
				scanOpts.DictRequirements = dictReqs
			}
			if preFilter != nil {
				preFilter.release()
				preFilter = buildColumnarPreFilterSpec(cp.columnarFields, cp.filterExpr, fastFilter, cp.opts.NullSemantics, 1, false)
				preFilter.setMemoryBudget(&totalMem, maxMem)
				preFilter.setFailOpenOnBudget(true)
				if usePreFilterGranule {
					if !isCountOnlyFastPath {
						preFilter.setCollectSurvivors(true)
					}
					scanOpts.PreFilterGranule = preFilter.makePreFilterGranuleFn(ctx, &scanCount, maxScan, nil)
				} else {
					scanOpts.PreFilter = preFilter.makePreFilterFn(ctx, &scanCount, maxScan, nil)
				}
			}
		}
		updateRowSpillSafe := func(workerID int, tbl *arenaGroupTable, scratch *ExecutorScratch) error {
			if spiller == nil {
				return tbl.UpdateRow(scratch.Tuple, emptyMeta, cp.groupKeys, scratch.GroupKeys, &scratch.RowArena)
			}
			if spiller.shouldFlush(tbl) {
				if fErr := spiller.flushTable(ctx, tbl, forceSpillRowLoop); fErr != nil {
					return fErr
				}
			}
			uErr := tbl.cb1b2UpdateRowAtomic(scratch.Tuple, emptyMeta, cp.groupKeys, scratch.GroupKeys, &scratch.RowArena, &workerRollback[workerID])
			if uErr == nil {
				return nil
			}
			if !errors.Is(uErr, ErrMemoryLimitExceeded) {
				return uErr
			}
			if len(tbl.entries) > 0 {
				if fErr := spiller.flushTable(ctx, tbl, true); fErr != nil {
					return fErr
				}
			} else {
				tbl.cb1b2ResetForSpill(true)
				// Allow a single large group key/value up to maxMem if the soft initial
				// arena chunk cap (maxMem/4 or maxMem/8) rejected row 1.
				if tbl.byteArena != nil && tbl.byteArena.maxBytes < maxMem {
					tbl.byteArena.SetMaxBytes(maxMem)
				} else if tbl.valArena != nil && tbl.valArena.maxBytes < maxMem {
					tbl.valArena.SetMaxBytes(maxMem)
				}
			}
			if rErr := tbl.cb1b2UpdateRowAtomic(scratch.Tuple, emptyMeta, cp.groupKeys, scratch.GroupKeys, &scratch.RowArena, &workerRollback[workerID]); rErr != nil {
				if errors.Is(rErr, ErrMemoryLimitExceeded) && !forceSpillRowLoop {
					return errCB1B2RestartSpill
				}
				return rErr
			}
			return nil
		}
		scanStats, err = cp.col.ScanProjectedColumnsParallel(ctx, cp.columnarFields, scanOpts, func(workerID int, batch *collections.ProjectedColumnBatch) error {
			tbl, scratch, err := getWorkerState(workerID)
			if err != nil {
				if errors.Is(err, ErrMemoryLimitExceeded) && spiller != nil && !forceSpillRowLoop {
					return errCB1B2RestartSpill
				}
				return err
			}
			if preFilter == nil {
				visCount := columnarBatchVisibleRows(batch)
				if n := scanCount.Add(visCount); maxScan > 0 && n > maxScan {
					return ErrScanLimitExceeded
				}
			}
			allowPerPartFast := !forceSpillRowLoop && (spiller == nil || (!spiller.isActive() && totalMem.Load() < spiller.spillTrigger))
			allPredsTrue := hasFastFilter && allColumnarFastPredsAlwaysTrue(batch, fastFilter, cp.opts.NullSemantics)
			if allowPerPartFast && (cp.filterExpr == nil || (allPredsTrue && batch.Visible == nil)) && hasFastSingleKey {
				if handled, err := accumulateDictKeyPart(batch, fastKeySlot, fastAggs, false, nil, tbl, scratch); handled {
					if errors.Is(err, ErrMemoryLimitExceeded) && spiller != nil {
						return errCB1B2RestartSpill
					}
					return err
				}
				if handled, err := accumulateInt64KeyPart(batch, fastKeySlot, fastAggs, false, nil, tbl, scratch); handled {
					if errors.Is(err, ErrMemoryLimitExceeded) && spiller != nil {
						return errCB1B2RestartSpill
					}
					return err
				}
			}
			if allowPerPartFast && (cp.filterExpr == nil || (allPredsTrue && batch.Visible == nil)) && hasDictEvalPlan {
				if handled, err := accumulateColumnarDictEvalPart(ctx, batch, dictEvalPlan, false, nil, tbl, scratch); handled {
					if errors.Is(err, ErrMemoryLimitExceeded) && spiller != nil {
						return errCB1B2RestartSpill
					}
					return err
				}
			}
			if hasFastFilter {
				// Ultra-fast COUNT(*) with no group keys and no preProject: no row-index staging or tuple materialization.
				if len(cp.groupKeys) == 0 && len(cp.preProject) == 0 && len(cp.groupAggs) == 1 && cp.groupAggs[0].op == AggCountStar {
					var cnt int64
					var ok bool
					if allPredsTrue {
						cnt, ok = columnarBatchVisibleRows(batch), true
					} else if preMatched, preOK := preFilter.consumePreFilteredRows(workerID, batch); preOK {
						cnt, ok = int64(len(preMatched)), true
					} else if luts, order, cached := preFilter.consumeCachedActiveLUTs(workerID, batch); cached {
						cnt, ok = countColumnarDictFilterMatchesWithLUTs(batch, fastFilter, luts, order, &workerSelRows[workerID]), true
					} else if (useZeroCopyGranules || useCountOnlyPartDictFilter) && fastFilterHasDictPred(fastFilter) {
						luts, order, allTrue, impossible, valid := workerPartLUTs[workerID].evalActiveLUTs(batch, fastFilter, cp.opts.NullSemantics)
						if err := workerPartLUTs[workerID].takeBudgetErr(); err != nil {
							if errors.Is(err, ErrMemoryLimitExceeded) && spiller != nil && !forceSpillRowLoop {
								return errCB1B2RestartSpill
							}
							return err
						}
						if valid {
							if allTrue {
								cnt = columnarBatchVisibleRows(batch)
							} else if !impossible {
								cnt = countColumnarDictFilterMatchesWithLUTs(batch, fastFilter, luts, order, &workerSelRows[workerID])
							}
							ok = true
						}
					} else {
						cnt, ok = countColumnarDictFilterMatches(batch, fastFilter, &workerSelRows[workerID], &workerLutScratch[workerID], cp.opts.NullSemantics)
					}
					if ok {
						if cnt > 0 {
							idx, err := tbl.findOrCreateGroupWithHash(0, nil)
							if err != nil {
								return err
							}
							tbl.aggs[idx*len(tbl.aggSpecs)].count += cnt
						}
						return nil
					}
				}
				var matched []int
				var ok bool
				var fromPreFilter bool
				if allPredsTrue {
					matched = fillAllVisibleRowIndices(batch, workerSelRows[workerID][:0])
					ok = true
				} else if preMatched, preOK := preFilter.consumePreFilteredRows(workerID, batch); preOK {
					matched = preMatched
					ok = true
					fromPreFilter = true
				} else if luts, order, cached := preFilter.consumeCachedActiveLUTs(workerID, batch); cached {
					if allowPerPartFast && hasDictEvalPlan {
						if handled, err := tryAccumulateColumnarDictEvalFusedNeqPart(ctx, batch, dictEvalPlan, fastFilter, luts, order, cp.opts.NullSemantics, tbl, scratch); handled {
							if errors.Is(err, ErrMemoryLimitExceeded) && spiller != nil {
								return errCB1B2RestartSpill
							}
							return err
						}
					}
					matched = evalColumnarDictFilterMaskWithLUTs(batch, fastFilter, luts, order, workerSelRows[workerID][:0])
					ok = true
				} else {
					if allowPerPartFast && hasDictEvalPlan {
						if handled, err := tryAccumulateColumnarDictEvalFusedNeqPart(ctx, batch, dictEvalPlan, fastFilter, nil, nil, cp.opts.NullSemantics, tbl, scratch); handled {
							if errors.Is(err, ErrMemoryLimitExceeded) && spiller != nil {
								return errCB1B2RestartSpill
							}
							return err
						}
					}
					if fastFilterHasDictPred(fastFilter) {
						luts, order, allTrue, impossible, valid := workerPartLUTs[workerID].evalActiveLUTs(batch, fastFilter, cp.opts.NullSemantics)
						if err := workerPartLUTs[workerID].takeBudgetErr(); err != nil {
							if errors.Is(err, ErrMemoryLimitExceeded) && spiller != nil && !forceSpillRowLoop {
								return errCB1B2RestartSpill
							}
							return err
						}
						if valid {
							if allTrue {
								matched = fillAllVisibleRowIndices(batch, workerSelRows[workerID][:0])
							} else if impossible {
								matched = workerSelRows[workerID][:0]
							} else {
								matched = evalColumnarDictFilterMaskWithLUTs(batch, fastFilter, luts, order, workerSelRows[workerID][:0])
							}
							ok = true
						}
					} else {
						matched, ok = evalColumnarDictFilterMask(batch, fastFilter, workerSelRows[workerID][:0], &workerLutScratch[workerID], cp.opts.NullSemantics)
					}
				}
				if ok {
					if !fromPreFilter {
						workerSelRows[workerID] = matched[:0]
					}
					if allowPerPartFast && hasFastSingleKey {
						if handled, err := accumulateDictKeyPart(batch, fastKeySlot, fastAggs, true, matched, tbl, scratch); handled {
							if errors.Is(err, ErrMemoryLimitExceeded) && spiller != nil {
								return errCB1B2RestartSpill
							}
							return err
						}
						if handled, err := accumulateInt64KeyPart(batch, fastKeySlot, fastAggs, true, matched, tbl, scratch); handled {
							if errors.Is(err, ErrMemoryLimitExceeded) && spiller != nil {
								return errCB1B2RestartSpill
							}
							return err
						}
					}
					if allowPerPartFast && hasDictEvalPlan {
						if handled, err := accumulateColumnarDictEvalPart(ctx, batch, dictEvalPlan, true, matched, tbl, scratch); handled {
							if errors.Is(err, ErrMemoryLimitExceeded) && spiller != nil {
								return errCB1B2RestartSpill
							}
							return err
						}
					}
					if hasLightDictLengths && batchHasLightDictOnlyColumn(batch) {
						return collections.ErrColumnQueryPlanUnsupported
					}
					for _, r := range matched {
						fillTupleFromColumnBatch(scratch.Tuple, batch.Columns, r)
						for _, pp := range cp.preProject {
							v, err := pp.expr.Eval(scratch.Tuple, emptyMeta, &scratch.RowArena, cp.opts.NullSemantics)
							if err != nil {
								return err
							}
							scratch.Tuple[pp.slotIdx] = v
						}
						if err := updateRowSpillSafe(workerID, tbl, scratch); err != nil {
							return err
						}
						scratch.RowArena.Reset()
					}
					return nil
				}
			}
			if hasPushedFilter && hasResidualFilter {
				var matched []int
				var ok bool
				var fromPreFilter bool
				if allColumnarFastPredsAlwaysTrue(batch, fastFilter, cp.opts.NullSemantics) {
					matched = fillAllVisibleRowIndices(batch, workerSelRows[workerID][:0])
					ok = true
				} else if preMatched, preOK := preFilter.consumePreFilteredRows(workerID, batch); preOK {
					matched = preMatched
					ok = true
					fromPreFilter = true
				} else if luts, order, cached := preFilter.consumeCachedActiveLUTs(workerID, batch); cached {
					matched = evalColumnarDictFilterMaskWithLUTs(batch, fastFilter, luts, order, workerSelRows[workerID][:0])
					ok = true
				} else if fastFilterHasDictPred(fastFilter) {
					luts, order, allTrue, impossible, valid := workerPartLUTs[workerID].evalActiveLUTs(batch, fastFilter, cp.opts.NullSemantics)
					if err := workerPartLUTs[workerID].takeBudgetErr(); err != nil {
						if errors.Is(err, ErrMemoryLimitExceeded) && spiller != nil && !forceSpillRowLoop {
							return errCB1B2RestartSpill
						}
						return err
					}
					if valid {
						if allTrue {
							matched = fillAllVisibleRowIndices(batch, workerSelRows[workerID][:0])
						} else if impossible {
							matched = workerSelRows[workerID][:0]
						} else {
							matched = evalColumnarDictFilterMaskWithLUTs(batch, fastFilter, luts, order, workerSelRows[workerID][:0])
						}
						ok = true
					}
				} else {
					matched, ok = evalColumnarDictFilterMask(batch, fastFilter, workerSelRows[workerID][:0], &workerLutScratch[workerID], cp.opts.NullSemantics)
				}
				if ok {
					if !fromPreFilter {
						workerSelRows[workerID] = matched[:0]
					}
					for i, r := range matched {
						if i&1023 == 0 {
							if err := ctx.Err(); err != nil {
								return err
							}
						}
						fillTupleFromColumnBatch(scratch.Tuple, batch.Columns, r)
						pass, err := evalResidualExprs(residualFilter, scratch.Tuple, emptyMeta, &scratch.RowArena, cp.opts.NullSemantics)
						if err != nil {
							return err
						}
						if !pass {
							scratch.RowArena.Reset()
							continue
						}
						for _, pp := range cp.preProject {
							v, err := pp.expr.Eval(scratch.Tuple, emptyMeta, &scratch.RowArena, cp.opts.NullSemantics)
							if err != nil {
								return err
							}
							scratch.Tuple[pp.slotIdx] = v
						}
						if err := updateRowSpillSafe(workerID, tbl, scratch); err != nil {
							return err
						}
						scratch.RowArena.Reset()
					}
					return nil
				}
			}
			if batchHasLightDictOnlyColumn(batch) {
				return collections.ErrColumnQueryPlanUnsupported
			}
			for r := 0; r < batch.Rows; r++ {
				if r&1023 == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				if batch.Visible != nil && !batch.Visible[r] {
					continue
				}
				fillTupleFromColumnBatch(scratch.Tuple, batch.Columns, r)
				if cp.filterExpr != nil {
					ok, err := cp.filterExpr.EvalBool(scratch.Tuple, emptyMeta, &scratch.RowArena, cp.opts.NullSemantics)
					if err != nil {
						return err
					}
					if !ok {
						scratch.RowArena.Reset()
						continue
					}
				}
				for _, pp := range cp.preProject {
					v, err := pp.expr.Eval(scratch.Tuple, emptyMeta, &scratch.RowArena, cp.opts.NullSemantics)
					if err != nil {
						return err
					}
					scratch.Tuple[pp.slotIdx] = v
				}
				if err := updateRowSpillSafe(workerID, tbl, scratch); err != nil {
					return err
				}
				scratch.RowArena.Reset()
			}
			return nil
		})
		if (errors.Is(err, errCB1B2RestartSpill) || (spiller != nil && errors.Is(err, ErrMemoryLimitExceeded))) && attempt == 0 {
			continue
		}
		break
	}
	preFilter.release()
	for i := range workerPartLUTs {
		workerPartLUTs[i].release()
	}
	if err != nil {
		if errors.Is(err, collections.ErrColumnQueryPlanUnsupported) {
			return cp.execColumnarFallbackWithPriorScan(ctx, stats, scanCount.Load())
		}
		return nil, err
	}

	stats.RowsExamined = scanCount.Load()
	stats.PrimaryDocsRead = 0
	stats.FullDocsMaterialized = 0
	recordColumnarScanStats(stats, scanStats)
	notifyColumnarPreFilterStatsHook(scanStats)

	if spiller.isActive() {
		return spiller.flushAllAndReduce(ctx, cp, workerTbl, workerScr, stats)
	}

	var nonEmpty []*arenaGroupTable
	var nonEmptyIdx []int
	for i, t := range workerTbl {
		if t != nil && len(t.entries) > 0 {
			nonEmpty = append(nonEmpty, t)
			nonEmptyIdx = append(nonEmptyIdx, i)
		}
	}

	if len(nonEmpty) == 0 {
		stats.MemoryBytesUsed = totalMem.Load()
		if len(cp.groupKeys) == 0 {
			emptyTbl := arenaGroupTable{
				keyCount:          0,
				aggSpecs:          cp.groupAggs,
				semantics:         cp.opts.NullSemantics,
				exactIntSumString: cp.opts.ExactIntSumString,
			}
			stats.GroupsCreated = 1
			return cp.finalizeGroupedTuples(ctx, emptyTbl.Finalize(), stats)
		}
		return nil, nil
	}

	type mergeItem struct {
		tbl    *arenaGroupTable
		scrIdx int
	}
	items := make([]mergeItem, len(nonEmpty))
	for i := range nonEmpty {
		items[i] = mergeItem{tbl: nonEmpty[i], scrIdx: nonEmptyIdx[i]}
	}
	for len(items) > 1 {
		if spiller != nil {
			curTotal := totalMem.Load()
			if curTotal >= spiller.spillTrigger {
				return spiller.flushAllAndReduce(ctx, cp, workerTbl, workerScr, stats)
			}
			hasDynamicMergeState := false
			for i := range cp.groupAggs {
				if cb1b2AggIsSliceOp(cp.groupAggs[i].op) {
					hasDynamicMergeState = true
					break
				}
			}
			if !hasDynamicMergeState {
				for i := range items {
					it := items[i].tbl
					if it.byteArena.AllocatedBytes() > 0 || len(it.aggExtras) > 0 {
						hasDynamicMergeState = true
						break
					}
				}
			}
			var estExtra int64
			for p := 0; p < len(items)/2; p++ {
				src := items[2*p+1].tbl
				if len(items[2*p+1].tbl.entries) > len(items[2*p].tbl.entries) {
					src = items[2*p].tbl
				}
				if hasDynamicMergeState {
					estExtra += src.memoryUsed()
				} else {
					estExtra += src.memoryUsed() / 2
				}
			}
			if curTotal+estExtra >= maxMem {
				return spiller.flushAllAndReduce(ctx, cp, workerTbl, workerScr, stats)
			}
		}
		pairCount := len(items) / 2
		nextLen := pairCount + (len(items) % 2)
		// Pre-reserve merge capacity across all pairs before mutating any dst
		// table so ErrMemoryLimitExceeded can spill all untouched items cleanly.
		if spiller != nil {
			needSpill := false
			for p := 0; p < pairCount; p++ {
				a := items[2*p]
				b := items[2*p+1]
				if len(b.tbl.entries) > len(a.tbl.entries) {
					a, b = b, a
				}
				if err := a.tbl.reserveForMergeChecked(len(b.tbl.entries)); err != nil {
					if errors.Is(err, ErrMemoryLimitExceeded) {
						needSpill = true
						break
					}
					return nil, err
				}
			}
			if needSpill {
				return spiller.flushAllAndReduce(ctx, cp, workerTbl, workerScr, stats)
			}
		}
		nextItems := make([]mergeItem, nextLen)
		var mergeErr error
		var errOnce sync.Once
		var wg sync.WaitGroup
		for p := 0; p < pairCount; p++ {
			a := items[2*p]
			b := items[2*p+1]
			if len(b.tbl.entries) > len(a.tbl.entries) {
				a, b = b, a
			}
			wg.Add(1)
			go func(outIdx int, dst, src mergeItem) {
				defer wg.Done()
				if err := dst.tbl.reserveForMergeChecked(len(src.tbl.entries)); err != nil {
					errOnce.Do(func() { mergeErr = err })
					return
				}
				if err := dst.tbl.Merge(src.tbl); err != nil {
					errOnce.Do(func() { mergeErr = err })
					return
				}
				if err := dst.tbl.commitMemory(); err != nil {
					errOnce.Do(func() { mergeErr = err })
					return
				}
				src.tbl.releaseMemory()
				workerTbl[src.scrIdx] = nil
				if workerScr[src.scrIdx] != nil {
					workerScr[src.scrIdx].Release()
					workerScr[src.scrIdx] = nil
				}
				nextItems[outIdx] = dst
			}(p, a, b)
		}
		if len(items)%2 == 1 {
			nextItems[nextLen-1] = items[len(items)-1]
		}
		wg.Wait()
		if mergeErr != nil {
			return nil, mergeErr
		}
		items = nextItems
	}
	merged := items[0].tbl
	stats.GroupsCreated = int64(len(merged.entries))
	stats.MemoryBytesUsed = totalMem.Load()
	return cp.finalizeGroupedTable(ctx, merged, stats)
}

func (cp *CompiledPlan) execColumnarRows(
	ctx context.Context,
	workers int,
	maxMem int64,
	maxScan int64,
	stats *ExecutionStats,
) ([]Row, error) {
	if rows, used, err := cp.tryExecColumnarDictStringTopK(ctx, workers, maxMem, maxScan, stats); err != nil || used {
		return rows, err
	}

	canEarlyStop := !cp.plan.Distinct && len(cp.plan.OrderBy) == 0 && cp.plan.Limit > 0
	var earlyStopTarget int64
	if canEarlyStop {
		off64 := int64(cp.plan.Offset)
		lim64 := int64(cp.plan.Limit)
		if lim64 > math.MaxInt64-off64 {
			canEarlyStop = false
		} else {
			earlyStopTarget = off64 + lim64
		}
	}

	if canEarlyStop && maxScan > 0 && workers > 1 {
		workers = 1
	}

	var (
		scanCount        atomic.Int64
		emitCount        atomic.Int64
		totalMem         atomic.Int64
		fatalErr         atomic.Pointer[error]
		workerRows       = make([][]stagedRow, workers)
		workerHeaps      = make([]*columnarTopKHeap, workers)
		workerScr        = make([]*ExecutorScratch, workers)
		workerKeyBuf     = make([][]Value, workers)
		workerSelRows    = make([][]int, workers)
		workerLutScratch = make([][]uint8, workers)
		workerPartLUTs   = make([]columnarPartLUTCache, workers)
	)
	for i := range workerPartLUTs {
		workerPartLUTs[i].setMemoryBudget(&totalMem, maxMem)
	}
	defer func() {
		for i := range workerPartLUTs {
			workerPartLUTs[i].release()
		}
		for i := range workerLutScratch {
			if workerLutScratch[i] != nil {
				releaseColumnarLUT(workerLutScratch[i])
				workerLutScratch[i] = nil
			}
		}
		for i, s := range workerScr {
			if s != nil {
				s.Release()
				workerScr[i] = nil
			}
		}
	}()
	recordFatal := func(e error) error {
		if e != nil && !errors.Is(e, errUnnestEarlyStop) {
			fatalErr.CompareAndSwap(nil, &e)
		}
		return e
	}
	zonePreds := cp.extractColumnarZonePredicates()
	var (
		topKBound            *collections.ColumnTopKBound
		orderByZoneCol       string
		orderByZoneDesc      bool
		orderByZoneNullsLast bool
	)
	topKOrderSlot := -1
	useBoundedTopK := !cp.plan.Distinct && len(cp.orderBy) > 0 && cp.plan.Limit > 0 && cp.havingExpr == nil
	var topKCap int
	if useBoundedTopK {
		off64 := int64(cp.plan.Offset)
		lim64 := int64(cp.plan.Limit)
		if lim64 > math.MaxInt64-off64 || off64+lim64 > int64(math.MaxInt) || off64+lim64 > 100000 {
			useBoundedTopK = false
		} else {
			topKCap = int(off64 + lim64)
			if len(cp.preProject) == 0 && len(cp.orderBy) >= 1 && isInfallibleTopNExpr(cp.filterExpr) {
				allInfallibleOrderBy := true
				for _, ob := range cp.orderBy {
					if !isInfallibleTopNExpr(ob.expr) {
						allInfallibleOrderBy = false
						break
					}
				}
				if allInfallibleOrderBy {
					if slot := directFieldSlot(cp.orderBy[0].expr); slot >= 0 && slot < len(cp.columnarFields) {
						if supported, isStr := columnarZoneOrderFieldKind(cp.col.MetaView(), cp.projectedFields, cp.columnarFields, slot); supported {
							topKOrderSlot = slot
							topKBound = &collections.ColumnTopKBound{
								Column:   cp.columnarFields[slot],
								Desc:     cp.orderBy[0].desc,
								IsString: isStr,
							}
							orderByZoneCol = cp.columnarFields[slot]
							orderByZoneDesc = cp.orderBy[0].desc
							orderByZoneNullsLast = cp.orderBy[0].nullsLast
						}
					}
				}
			}
		}
	}

	emptyMeta := RowMeta{}
	fastFilter, residualFilter := compileColumnarFastFilterSplit(cp.filterExpr)
	if columnarMixedFilterHasFallibleResidual(fastFilter, residualFilter) {
		zonePreds = cp.extractLeadingSafeZonePredicates()
		fastFilter = nil
		residualFilter = nil
	}
	hasPushedFilter := len(fastFilter) > 0
	hasResidualFilter := len(residualFilter) > 0
	var dictReqs map[string]collections.ProjectedDictRequirement
	if hasPushedFilter && (maxScan <= 0 || !canEarlyStop) {
		dictReqs = cp.computeRowScanDictRequirements(cp.projectedFields, cp.columnarFields, cp.filterExpr, fastFilter, residualFilter, cp.orderBy, true)
		zonePreds, dictReqs = stripLightDictZonePreds(zonePreds, dictReqs, maxScan)
	}
	if hasPushedFilter {
		bindColumnarFastPredsToZone(fastFilter, cp.columnarFields, zonePreds)
	}
	var filterOnlyCols []bool
	if hasPushedFilter && len(zonePreds) > 0 && (maxScan <= 0 || !canEarlyStop) && len(cp.postProject) > 0 {
		nonFilterSlots := make(map[int]bool, len(cp.columnarFields))
		for _, re := range residualFilter {
			collectCompiledExprSlots(re, nonFilterSlots)
		}
		for _, pp := range cp.preProject {
			collectCompiledExprSlots(pp.expr, nonFilterSlots)
		}
		for _, pp := range cp.postProject {
			collectCompiledExprSlots(pp.expr, nonFilterSlots)
		}
		for _, ob := range cp.orderBy {
			collectCompiledExprSlots(ob.expr, nonFilterSlots)
		}
		collectCompiledExprSlots(cp.havingExpr, nonFilterSlots)
		filterOnlyCols = computeColumnarFilterOnlyColumns(cp.col.MetaView(), cp.projectedFields, cp.columnarFields, fastFilter, zonePreds, cp.opts.NullSemantics, nonFilterSlots)
	}
	var preFilter *columnarPreFilterSpec
	if hasPushedFilter && (maxScan <= 0 || !canEarlyStop) {
		preFilter = buildColumnarPreFilterSpec(cp.columnarFields, cp.filterExpr, fastFilter, cp.opts.NullSemantics, workers, false)
		preFilter.setMemoryBudget(&totalMem, maxMem)
		defer preFilter.release()
	}
	includeDocIDs := !cp.opts.OmitRowID || (len(cp.orderBy) > 0 && !cp.opts.SkipOrderByDocIDTieBreak)
	usePreFilterGranule := preFilter != nil && !includeDocIDs
	useZeroCopyGranules := preFilter == nil && !includeDocIDs
	rowScanOpts := collections.ColumnarBatchScanOptions{
		EnforceRLS:                    true,
		Workers:                       workers,
		IncludeDocIDs:                 includeDocIDs,
		ZonePredicates:                zonePreds,
		FilterOnlyColumns:             filterOnlyCols,
		TopKBound:                     topKBound,
		EnableTopKGranulePruning:      topKBound != nil,
		OrderByZoneColumn:             orderByZoneCol,
		OrderByZoneDesc:               orderByZoneDesc,
		OrderByZoneNullsLast:          orderByZoneNullsLast,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
		DictRequirements:              dictReqs,
		ZeroCopyGranules:              useZeroCopyGranules,
		PreFilterColumns:              preFilter.preFilterColumns(),
	}
	if usePreFilterGranule {
		preFilter.setCollectSurvivors(true)
		rowScanOpts.PreFilterGranule = preFilter.makePreFilterGranuleFn(ctx, &scanCount, maxScan, recordFatal)
	} else {
		rowScanOpts.PreFilter = preFilter.makePreFilterFn(ctx, &scanCount, maxScan, recordFatal)
	}
	scanStats, err := cp.col.ScanProjectedColumnsParallel(ctx, cp.columnarFields, rowScanOpts, func(workerID int, batch *collections.ProjectedColumnBatch) error {
		if workerID < 0 || workerID >= workers {
			return recordFatal(collections.ErrColumnQueryPlanUnsupported)
		}
		scratch := workerScr[workerID]
		if scratch == nil {
			scratch = AcquireExecutorScratch(maxMem)
			scratch.EnsureTuple(cp.totalRowSlots)
			workerScr[workerID] = scratch
		}

		var local []stagedRow
		var localHeap *columnarTopKHeap
		var keyBuf []Value
		if useBoundedTopK {
			localHeap = workerHeaps[workerID]
			if localHeap == nil {
				localHeap = &columnarTopKHeap{
					limit:     topKCap,
					orderBy:   cp.orderBy,
					semantics: cp.opts.NullSemantics,
				}
				workerHeaps[workerID] = localHeap
			}
			keyBuf = workerKeyBuf[workerID]
			if keyBuf == nil {
				keyBuf = make([]Value, len(cp.orderBy))
				workerKeyBuf[workerID] = keyBuf
			}
		}
		var localScanned int64
		flushLocal := func() error {
			if maxScan <= 0 {
				scanCount.Add(localScanned)
			}
			if len(local) > 0 {
				if workerID < 0 || workerID >= len(workerRows) {
					return collections.ErrColumnQueryPlanUnsupported
				}
				workerRows[workerID] = append(workerRows[workerID], local...)
			}
			return nil
		}
		stageMatchedRow := func(r int) error {
			if canEarlyStop && emitCount.Add(1) > earlyStopTarget {
				if err := flushLocal(); err != nil {
					return recordFatal(err)
				}
				return errUnnestEarlyStop
			}
			for _, pp := range cp.preProject {
				v, err := pp.expr.Eval(scratch.Tuple, emptyMeta, &scratch.RowArena, cp.opts.NullSemantics)
				if err != nil {
					return recordFatal(err)
				}
				scratch.Tuple[pp.slotIdx] = v
			}
			if localHeap != nil {
				// Fast pre-check against shared int64/string Top-K bound before evaluating secondary keys or cloning tuple.
				if topKOrderSlot >= 0 && topKBound != nil && topKBoundRejectsValue(topKBound, scratch.Tuple[topKOrderSlot]) {
					scratch.RowArena.Reset()
					return nil
				}
				for oi, ob := range cp.orderBy {
					kv, err := ob.expr.Eval(scratch.Tuple, emptyMeta, &scratch.RowArena, cp.opts.NullSemantics)
					if err != nil {
						return recordFatal(err)
					}
					keyBuf[oi] = kv
				}
				var idSlice []byte
				if r < len(batch.DocIDs) && len(batch.DocIDs[r]) > 0 {
					idSlice = batch.DocIDs[r]
				}
				if len(localHeap.entries) >= localHeap.limit {
					probe := columnarTopKEntry{id: idSlice, keys: keyBuf}
					if localHeap.cmp(probe, localHeap.entries[0]) >= 0 {
						scratch.RowArena.Reset()
						return nil
					}
				}
				keys := make([]Value, len(keyBuf))
				entryBytes := int64(len(keyBuf)+cp.totalRowSlots) * valueElemSize
				for oi := range keyBuf {
					keys[oi] = CloneValueOwned(keyBuf[oi])
					entryBytes += ValueApproxBytes(keys[oi])
				}
				var idCopy []byte
				if len(idSlice) > 0 {
					idCopy = append([]byte(nil), idSlice...)
					entryBytes += int64(len(idCopy))
				}
				tup := make([]Value, cp.totalRowSlots)
				for ti := range tup {
					tup[ti] = CloneValueOwned(scratch.Tuple[ti])
					entryBytes += ValueApproxBytes(tup[ti])
				}
				candEntry := columnarTopKEntry{id: idCopy, keys: keys, tuple: tup, bytes: entryBytes}
				deltaBytes := entryBytes
				if len(localHeap.entries) >= localHeap.limit {
					deltaBytes -= localHeap.entries[0].bytes
				}
				if totalMem.Add(deltaBytes) > maxMem {
					totalMem.Add(-deltaBytes)
					return recordFatal(ErrMemoryLimitExceeded)
				}
				localHeap.push(candEntry)
				if topKBound != nil && len(localHeap.entries) >= topKCap && len(localHeap.entries[0].keys) > 0 {
					topKBoundUpdateFromWorst(topKBound, localHeap.entries[0].keys[0])
				}
				scratch.RowArena.Reset()
				return nil
			}
			tup := make([]Value, cp.totalRowSlots)
			rowBytes := int64(cp.totalRowSlots) * valueElemSize
			for ti := range tup {
				tup[ti] = CloneValueOwned(scratch.Tuple[ti])
				rowBytes += ValueApproxBytes(tup[ti])
			}
			var idCopy []byte
			if r < len(batch.DocIDs) && len(batch.DocIDs[r]) > 0 {
				idCopy = append([]byte(nil), batch.DocIDs[r]...)
				rowBytes += int64(len(idCopy))
			}
			if totalMem.Add(rowBytes) > maxMem {
				return recordFatal(ErrMemoryLimitExceeded)
			}
			local = append(local, stagedRow{id: idCopy, tuple: tup})
			scratch.RowArena.Reset()
			if canEarlyStop && emitCount.Load() >= earlyStopTarget {
				if err := flushLocal(); err != nil {
					return recordFatal(err)
				}
				return errUnnestEarlyStop
			}
			return nil
		}

		if hasPushedFilter && (maxScan <= 0 || !canEarlyStop) {
			allPredsTrue := allColumnarFastPredsAlwaysTrue(batch, fastFilter, cp.opts.NullSemantics)
			var matched []int
			var ok bool
			useAllRows := false
			fromPreFilter := false
			if allPredsTrue {
				if batch.Visible == nil {
					useAllRows = true
				} else {
					matched = fillAllVisibleRowIndices(batch, workerSelRows[workerID][:0])
				}
				ok = true
			} else if preMatched, preOK := preFilter.consumePreFilteredRows(workerID, batch); preOK {
				matched = preMatched
				ok = true
				fromPreFilter = true
			} else if luts, order, cached := preFilter.consumeCachedActiveLUTs(workerID, batch); cached {
				matched = evalColumnarDictFilterMaskWithLUTs(batch, fastFilter, luts, order, workerSelRows[workerID][:0])
				ok = true
			} else if fastFilterHasDictPred(fastFilter) {
				luts, order, allTrue, impossible, valid := workerPartLUTs[workerID].evalActiveLUTs(batch, fastFilter, cp.opts.NullSemantics)
				if err := workerPartLUTs[workerID].takeBudgetErr(); err != nil {
					return recordFatal(err)
				}
				if valid {
					if allTrue {
						if batch.Visible == nil {
							useAllRows = true
						} else {
							matched = fillAllVisibleRowIndices(batch, workerSelRows[workerID][:0])
						}
					} else if impossible {
						matched = workerSelRows[workerID][:0]
					} else {
						matched = evalColumnarDictFilterMaskWithLUTs(batch, fastFilter, luts, order, workerSelRows[workerID][:0])
					}
					ok = true
				}
			} else {
				matched, ok = evalColumnarDictFilterMask(batch, fastFilter, workerSelRows[workerID][:0], &workerLutScratch[workerID], cp.opts.NullSemantics)
			}
			if ok {
				if !useAllRows && !fromPreFilter {
					workerSelRows[workerID] = matched[:0]
				}
				if preFilter == nil {
					visCount := columnarBatchVisibleRows(batch)
					if n := scanCount.Add(visCount); maxScan > 0 && n > maxScan {
						return recordFatal(ErrScanLimitExceeded)
					}
				}
				var boundCol *collections.ProjectedColumnSlice
				if topKBound != nil && topKOrderSlot >= 0 && topKOrderSlot < len(batch.Columns) {
					c := &batch.Columns[topKOrderSlot]
					if (!topKBound.IsString && c.Kind == collections.ProjectedColumnInt64) ||
						(topKBound.IsString && c.Kind == collections.ProjectedColumnString) {
						boundCol = c
					}
				}
				processRow := func(i, r int) error {
					if i&1023 == 0 {
						if err := ctx.Err(); err != nil {
							return recordFatal(err)
						}
					}
					if canEarlyStop && emitCount.Load() >= earlyStopTarget {
						if err := flushLocal(); err != nil {
							return recordFatal(err)
						}
						return errUnnestEarlyStop
					}
					if boundCol != nil && (boundCol.Valid == nil || boundCol.Valid[r]) && (boundCol.Missing == nil || !boundCol.Missing[r]) {
						if !topKBound.IsString {
							if bVal, active := topKBound.Current(); active {
								v := boundCol.Int64s[r]
								if (topKBound.Desc && v < bVal) || (!topKBound.Desc && v > bVal) {
									return nil
								}
							}
						} else if bStr, active := topKBound.StringCutoff(); active {
							var rejected bool
							if boundCol.DictBytes != nil {
								if code, ok := colDictCodeAt(boundCol, r); ok && code >= 0 && int(code) < len(boundCol.DictBytes) {
									b := boundCol.DictBytes[code]
									rejected = (topKBound.Desc && string(b) < bStr) || (!topKBound.Desc && string(b) > bStr)
								}
							} else if len(boundCol.DictOffsets) > 1 {
								if code, ok := colDictCodeAt(boundCol, r); ok && code >= 0 && int(code)+1 < len(boundCol.DictOffsets) {
									b := boundCol.DictArena[boundCol.DictOffsets[code]:boundCol.DictOffsets[code+1]]
									rejected = (topKBound.Desc && string(b) < bStr) || (!topKBound.Desc && string(b) > bStr)
								}
							} else if boundCol.Dict != nil {
								if code, ok := colDictCodeAt(boundCol, r); ok && code >= 0 && int(code) < len(boundCol.Dict) {
									sv := boundCol.Dict[code]
									rejected = (topKBound.Desc && sv < bStr) || (!topKBound.Desc && sv > bStr)
								}
							} else if r < len(boundCol.Strings) {
								sv := boundCol.Strings[r]
								rejected = (topKBound.Desc && sv < bStr) || (!topKBound.Desc && sv > bStr)
							}
							if rejected {
								return nil
							}
						}
					}
					fillTupleFromColumnBatch(scratch.Tuple, batch.Columns, r)
					if hasResidualFilter {
						pass, err := evalResidualExprs(residualFilter, scratch.Tuple, emptyMeta, &scratch.RowArena, cp.opts.NullSemantics)
						if err != nil {
							return recordFatal(err)
						}
						if !pass {
							scratch.RowArena.Reset()
							return nil
						}
					}
					return stageMatchedRow(r)
				}
				if useAllRows {
					for r := 0; r < batch.Rows; r++ {
						if err := processRow(r, r); err != nil {
							return err
						}
					}
				} else {
					for i, r := range matched {
						if err := processRow(i, r); err != nil {
							return err
						}
					}
				}
				return recordFatal(flushLocal())
			}
		}

		if batchHasLightDictOnlyColumn(batch) {
			return recordFatal(collections.ErrColumnQueryPlanUnsupported)
		}
		for r := 0; r < batch.Rows; r++ {
			if r&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return recordFatal(err)
				}
			}
			if batch.Visible != nil && !batch.Visible[r] {
				continue
			}
			if canEarlyStop && emitCount.Load() >= earlyStopTarget {
				if err := flushLocal(); err != nil {
					return recordFatal(err)
				}
				return errUnnestEarlyStop
			}
			if preFilter == nil {
				localScanned++
				if maxScan > 0 && scanCount.Add(1) > maxScan {
					return recordFatal(ErrScanLimitExceeded)
				}
			}
			fillTupleFromColumnBatch(scratch.Tuple, batch.Columns, r)
			if cp.filterExpr != nil {
				ok, err := cp.filterExpr.EvalBool(scratch.Tuple, emptyMeta, &scratch.RowArena, cp.opts.NullSemantics)
				if err != nil {
					return recordFatal(err)
				}
				if !ok {
					scratch.RowArena.Reset()
					continue
				}
			}
			if err := stageMatchedRow(r); err != nil {
				return err
			}
		}
		return recordFatal(flushLocal())
	})
	preFilter.release()
	for i := range workerPartLUTs {
		workerPartLUTs[i].release()
	}
	if fe := fatalErr.Load(); fe != nil {
		err = *fe
	}
	if err != nil && !errors.Is(err, errUnnestEarlyStop) {
		if errors.Is(err, collections.ErrColumnQueryPlanUnsupported) {
			stats.Route = RouteParallelProjectedScan
			return cp.execParallelProjectedScan(ctx, stats)
		}
		return nil, err
	}

	stats.RowsExamined = scanCount.Load()
	stats.PrimaryDocsRead = 0
	stats.FullDocsMaterialized = 0
	stats.MemoryBytesUsed = totalMem.Load()
	recordColumnarScanStats(stats, scanStats)
	notifyColumnarPreFilterStatsHook(scanStats)

	var totalStaged int
	for _, lr := range workerRows {
		totalStaged += len(lr)
	}
	for _, h := range workerHeaps {
		if h != nil {
			totalStaged += len(h.entries)
		}
	}
	staged := make([]stagedRow, 0, totalStaged)
	for _, lr := range workerRows {
		staged = append(staged, lr...)
	}
	for _, h := range workerHeaps {
		if h != nil {
			for _, e := range h.entries {
				staged = append(staged, stagedRow{id: e.id, tuple: e.tuple})
			}
		}
	}
	return cp.finishStagedPipeline(ctx, staged, stats)
}

type columnarTopKEntry struct {
	id    []byte
	keys  []Value
	tuple []Value
	bytes int64
}

type columnarTopKHeap struct {
	limit     int
	orderBy   []compiledOrderBy
	semantics NullSemantics
	entries   []columnarTopKEntry
}

func (h *columnarTopKHeap) cmp(a, b columnarTopKEntry) int {
	return compareQueryTopK(a.keys, a.id, b.keys, b.id, h.orderBy, h.semantics)
}

func (h *columnarTopKHeap) push(e columnarTopKEntry) {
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

func (h *columnarTopKHeap) siftUp(idx int) {
	for idx > 0 {
		parent := (idx - 1) / 2
		if h.cmp(h.entries[parent], h.entries[idx]) >= 0 {
			break
		}
		h.entries[parent], h.entries[idx] = h.entries[idx], h.entries[parent]
		idx = parent
	}
}

func (h *columnarTopKHeap) siftDown(idx int) {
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

// execLateMaterializedTopNColumnar executes Phase 1 of RouteLateMaterializedTopN
// (e.g. ClickBench Q23: SELECT * FROM hits WHERE URL LIKE '%google%' ORDER BY
// EventTime LIMIT 10) directly over typed_column_part columns (PrimaryDocsRead == 0)
// using compressed-domain / grep-style contiguous dictionary filtering, returning
// only the winning <= topKLimit document IDs for Phase 2 full-document fetch.
func (cp *CompiledPlan) execLateMaterializedTopNColumnar(
	ctx context.Context,
	stats *ExecutionStats,
	topKLimit int,
	maxMem int64,
	workers int,
) ([]queryTopKEntry, bool, error) {
	var (
		scanCount   atomic.Int64
		heapMem     atomic.Int64
		workerHeaps = make([]*queryTopKHeap, workers)
		workerScrat = make([]*ExecutorScratch, workers)
		workerMatch = make([][]int, workers)
		workerLUT   = make([][]uint8, workers)
	)
	defer func() {
		for i := range workerLUT {
			if workerLUT[i] != nil {
				releaseColumnarLUT(workerLUT[i])
				workerLUT[i] = nil
			}
		}
		for _, s := range workerScrat {
			if s != nil {
				s.Release()
			}
		}
	}()

	var (
		fastPreds     []columnarFastPred
		residualPreds []*CompiledExpr
	)
	if len(cp.lateMatColumnarFastFilter) > 0 {
		fastPreds = make([]columnarFastPred, len(cp.lateMatColumnarFastFilter))
		copy(fastPreds, cp.lateMatColumnarFastFilter)
	} else if cp.lateMatFilter != nil {
		fastPreds, residualPreds = compileColumnarFastFilterSplit(cp.lateMatFilter)
	}
	if columnarMixedFilterHasFallibleResidual(fastPreds, residualPreds) {
		// Preserve left-to-right filter evaluation order when any residual
		// conjunct can return a runtime error (e.g., x * x > 0 AND tag = 'keep').
		fastPreds = nil
		residualPreds = nil
	}
	hasResidualFilter := len(residualPreds) > 0
	infallibleFilter := isInfallibleTopNExpr(cp.lateMatFilter)
	numFields := len(cp.lateMatScanFields)
	var (
		zonePreds            []collections.ColumnZonePredicate
		topKBound            *collections.ColumnTopKBound
		orderByZoneCol       string
		orderByZoneDesc      bool
		orderByZoneNullsLast bool
		topKOrderSlot        = -1
	)
	if infallibleFilter {
		zonePreds = cp.extractColumnarZonePredicatesFor(cp.lateMatScanFields, cp.lateMatColumnarCols)
		if topKLimit > 0 && len(cp.lateMatOrderBy) >= 1 {
			allInfallibleOrderBy := true
			for _, ob := range cp.lateMatOrderBy {
				if !isInfallibleTopNExpr(ob.expr) {
					allInfallibleOrderBy = false
					break
				}
			}
			if allInfallibleOrderBy {
				if slot := directFieldSlot(cp.lateMatOrderBy[0].expr); slot >= 0 && slot < len(cp.lateMatColumnarCols) {
					if supported, isStr := columnarZoneOrderFieldKind(cp.col.MetaView(), cp.lateMatScanFields, cp.lateMatColumnarCols, slot); supported {
						topKOrderSlot = slot
						topKBound = &collections.ColumnTopKBound{
							Column:   cp.lateMatColumnarCols[slot],
							Desc:     cp.lateMatOrderBy[0].desc,
							IsString: isStr,
						}
						orderByZoneCol = cp.lateMatColumnarCols[slot]
						orderByZoneDesc = cp.lateMatOrderBy[0].desc
						orderByZoneNullsLast = cp.lateMatOrderBy[0].nullsLast
					}
				}
			}
		}
	} else if cp.lateMatFilter != nil {
		zonePreds = cp.extractLeadingSafeZonePredicatesFor(cp.lateMatScanFields, cp.lateMatColumnarCols, cp.lateMatFilter)
	}
	if len(fastPreds) > 0 {
		bindColumnarFastPredsToZone(fastPreds, cp.lateMatColumnarCols, zonePreds)
	}
	var filterOnlyCols []bool
	if infallibleFilter && len(fastPreds) > 0 && len(zonePreds) > 0 {
		nonFilterSlots := make(map[int]bool, len(cp.lateMatColumnarCols))
		for _, re := range residualPreds {
			collectCompiledExprSlots(re, nonFilterSlots)
		}
		for _, ob := range cp.lateMatOrderBy {
			collectCompiledExprSlots(ob.expr, nonFilterSlots)
		}
		filterOnlyCols = computeColumnarFilterOnlyColumns(cp.col.MetaView(), cp.lateMatScanFields, cp.lateMatColumnarCols, fastPreds, zonePreds, cp.opts.NullSemantics, nonFilterSlots)
	}
	var preFilter *columnarPreFilterSpec
	if infallibleFilter && len(fastPreds) > 0 {
		preFilter = buildColumnarPreFilterSpec(cp.lateMatColumnarCols, cp.lateMatFilter, fastPreds, cp.opts.NullSemantics, workers, false)
		preFilter.setMemoryBudget(&heapMem, maxMem)
		defer preFilter.release()
	}
	workerPartLUTs := make([]columnarPartLUTCache, workers)
	for i := range workerPartLUTs {
		workerPartLUTs[i].setMemoryBudget(&heapMem, maxMem)
	}
	defer func() {
		for i := range workerPartLUTs {
			workerPartLUTs[i].release()
		}
	}()

	scanStats, err := cp.col.ScanProjectedColumnsParallel(ctx, cp.lateMatColumnarCols, collections.ColumnarBatchScanOptions{
		EnforceRLS:                    true,
		Workers:                       workers,
		ReadIntegrity:                 collections.ColumnAssetReadIntegrityCachedVerify,
		IncludeDocIDs:                 true,
		ZonePredicates:                zonePreds,
		FilterOnlyColumns:             filterOnlyCols,
		TopKBound:                     topKBound,
		EnableTopKGranulePruning:      topKBound != nil,
		OrderByZoneColumn:             orderByZoneCol,
		OrderByZoneDesc:               orderByZoneDesc,
		OrderByZoneNullsLast:          orderByZoneNullsLast,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
		PreFilterColumns:              preFilter.preFilterColumns(),
		PreFilter:                     preFilter.makePreFilterFn(ctx, &scanCount, cp.opts.MaxScanDocs, nil),
	}, func(workerID int, batch *collections.ProjectedColumnBatch) error {
		if workerID < 0 || workerID >= len(workerHeaps) {
			return errors.New("query: late-mat columnar workerID out of range")
		}
		scratch := workerScrat[workerID]
		if scratch == nil {
			scratch = AcquireExecutorScratch(maxMem)
			scratch.EnsureTuple(numFields)
			workerScrat[workerID] = scratch
		}
		localHeap := workerHeaps[workerID]
		if localHeap == nil {
			localHeap = newQueryTopKHeap(cp.lateMatOrderBy, cp.opts.NullSemantics, topKLimit, maxMem, &heapMem)
			workerHeaps[workerID] = localHeap
		}
		keyBuf := make([]Value, len(cp.lateMatOrderBy))

		if batch.Rows == 0 {
			return nil
		}
		vis := batch.Visible
		if preFilter == nil {
			visCount := columnarBatchVisibleRows(batch)
			if cp.opts.MaxScanDocs > 0 && scanCount.Add(visCount) > cp.opts.MaxScanDocs {
				return ErrScanLimitExceeded
			}
		}

		// Fast path: compressed-domain + grep-style contiguous dictionary filter.
		if len(fastPreds) > 0 {
			var matched []int
			var ok bool
			if allColumnarFastPredsAlwaysTrue(batch, fastPreds, cp.opts.NullSemantics) {
				matched = fillAllVisibleRowIndices(batch, workerMatch[workerID][:0])
				ok = true
			} else if luts, order, cached := preFilter.consumeCachedActiveLUTs(workerID, batch); cached {
				matched = evalColumnarDictFilterMaskWithLUTs(batch, fastPreds, luts, order, workerMatch[workerID][:0])
				ok = true
			} else if fastFilterHasDictPred(fastPreds) {
				luts, order, allTrue, impossible, valid := workerPartLUTs[workerID].evalActiveLUTs(batch, fastPreds, cp.opts.NullSemantics)
				if err := workerPartLUTs[workerID].takeBudgetErr(); err != nil {
					return err
				}
				if valid {
					if allTrue {
						matched = fillAllVisibleRowIndices(batch, workerMatch[workerID][:0])
					} else if impossible {
						matched = workerMatch[workerID][:0]
					} else {
						matched = evalColumnarDictFilterMaskWithLUTs(batch, fastPreds, luts, order, workerMatch[workerID][:0])
					}
					ok = true
				}
			} else {
				matched, ok = evalColumnarDictFilterMask(batch, fastPreds, workerMatch[workerID][:0], &workerLUT[workerID], cp.opts.NullSemantics)
			}
			if ok {
				workerMatch[workerID] = matched
				for i, r := range matched {
					if i&1023 == 0 {
						if err := ctx.Err(); err != nil {
							return err
						}
					}
					if r < 0 || r >= len(batch.DocIDs) || len(batch.DocIDs[r]) == 0 {
						continue
					}
					fillTupleFromColumnBatch(scratch.Tuple[:numFields], batch.Columns, r)
					meta := RowMeta{ID: batch.DocIDs[r]}
					if hasResidualFilter {
						pass, rErr := evalResidualExprs(residualPreds, scratch.Tuple[:numFields], meta, &scratch.RowArena, cp.opts.NullSemantics)
						if rErr != nil {
							return rErr
						}
						if !pass {
							scratch.RowArena.Reset()
							continue
						}
					}
					if topKBound != nil && topKOrderSlot >= 0 && topKBoundRejectsValue(topKBound, scratch.Tuple[topKOrderSlot]) {
						scratch.RowArena.Reset()
						continue
					}
					for oi, ob := range cp.lateMatOrderBy {
						v, eErr := ob.expr.Eval(scratch.Tuple, meta, &scratch.RowArena, cp.opts.NullSemantics)
						if eErr != nil {
							return eErr
						}
						keyBuf[oi] = v
					}
					if err := localHeap.consider(batch.DocIDs[r], keyBuf); err != nil {
						return err
					}
					if topKBound != nil && len(localHeap.entries) >= topKLimit && len(localHeap.entries[0].keys) > 0 {
						topKBoundUpdateFromWorst(topKBound, localHeap.entries[0].keys[0])
					}
					scratch.RowArena.Reset()
				}
				return nil
			}
		}

		// General columnar filter fallback (still zero primary document reads).
		for r := 0; r < batch.Rows; r++ {
			if vis != nil && !vis[r] {
				continue
			}
			if r&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			if r >= len(batch.DocIDs) || len(batch.DocIDs[r]) == 0 {
				continue
			}
			fillTupleFromColumnBatch(scratch.Tuple[:numFields], batch.Columns, r)
			meta := RowMeta{ID: batch.DocIDs[r]}
			if cp.lateMatFilter != nil {
				ok, fErr := cp.lateMatFilter.EvalBool(scratch.Tuple, meta, &scratch.RowArena, cp.opts.NullSemantics)
				if fErr != nil {
					return fErr
				}
				if !ok {
					scratch.RowArena.Reset()
					continue
				}
			}
			if topKBound != nil && topKOrderSlot >= 0 && topKBoundRejectsValue(topKBound, scratch.Tuple[topKOrderSlot]) {
				scratch.RowArena.Reset()
				continue
			}
			for oi, ob := range cp.lateMatOrderBy {
				v, eErr := ob.expr.Eval(scratch.Tuple, meta, &scratch.RowArena, cp.opts.NullSemantics)
				if eErr != nil {
					return eErr
				}
				keyBuf[oi] = v
			}
			if err := localHeap.consider(batch.DocIDs[r], keyBuf); err != nil {
				return err
			}
			if topKBound != nil && len(localHeap.entries) >= topKLimit && len(localHeap.entries[0].keys) > 0 {
				topKBoundUpdateFromWorst(topKBound, localHeap.entries[0].keys[0])
			}
			scratch.RowArena.Reset()
		}
		return nil
	})
	preFilter.release()
	for i := range workerPartLUTs {
		workerPartLUTs[i].release()
	}
	if err != nil {
		if errors.Is(err, collections.ErrColumnQueryPlanUnsupported) {
			return nil, false, nil
		}
		return nil, false, err
	}

	if preFilter != nil {
		stats.RowsExamined += scanCount.Load()
	} else {
		stats.RowsExamined += scanStats.VisibleRows
	}
	recordColumnarScanStats(stats, scanStats)
	notifyColumnarPreFilterStatsHook(scanStats)
	if used := heapMem.Load(); used > stats.MemoryBytesUsed {
		stats.MemoryBytesUsed = used
	}

	merged := newQueryTopKHeap(cp.lateMatOrderBy, cp.opts.NullSemantics, topKLimit, maxMem, &heapMem)
	for _, lh := range workerHeaps {
		if lh == nil {
			continue
		}
		for _, e := range lh.entries {
			if err := merged.consider(e.id, e.keys); err != nil {
				return nil, false, err
			}
		}
	}
	return merged.sortedEntries(), true, nil
}

const (
	globalIntDistinctParts          = 512
	globalIntDistinctPartShift      = 55 // top 9 bits of fmix64 -> partition [0, 511]
	globalIntDistinctDefaultStage   = 64 // 512 * 64 * 8B = 256 KiB per worker (64 4KiB pages -> L1 dTLB resident)
	globalIntDistinctDefaultChunk   = 4096
	globalIntDistinctMaxInitTable   = 65536 // 512 KiB L2-resident initial Phase-2 table per worker
	globalIntDistinctMinPartitioned = 4 << 20
)

type globalIntDistinctChunk struct {
	vals []int64
	next *globalIntDistinctChunk
}

var (
	globalIntDistinctStagePool = sync.Pool{
		New: func() any {
			s := make([]int64, globalIntDistinctParts*globalIntDistinctDefaultStage)
			return &s
		},
	}
	globalIntDistinctChunk4KPool = sync.Pool{
		New: func() any {
			return &globalIntDistinctChunk{
				vals: make([]int64, 0, globalIntDistinctDefaultChunk),
			}
		},
	}
	globalIntDistinctTablePool = sync.Pool{}
)

func globalIntDistinctNextPow2(n int) int {
	if n <= 16 {
		return 16
	}
	return 1 << bits.Len(uint(n-1))
}

func globalIntDistinctRecordPeak(peak *atomic.Int64, cur int64) {
	for {
		prev := peak.Load()
		if cur <= prev {
			return
		}
		if peak.CompareAndSwap(prev, cur) {
			return
		}
	}
}

func globalIntDistinctChargeMem(mem, peak *atomic.Int64, maxMem, delta int64) bool {
	if delta <= 0 {
		return true
	}
	cur := mem.Add(delta)
	if maxMem > 0 && cur > maxMem {
		mem.Add(-delta)
		return false
	}
	globalIntDistinctRecordPeak(peak, cur)
	return true
}

// globalInt64FlatSet is a flat, pointer-free open-addressed uint64 hash set using 0
// as the empty sentinel plus a dedicated hasZero flag.
type globalInt64FlatSet struct {
	table   []uint64
	mask    uint64
	used    int
	growAt  int
	hasZero bool
}

func (s *globalInt64FlatSet) resetFor(initCap int, maxMem int64, mem, peak *atomic.Int64, heldBytes *int64) error {
	size := globalIntDistinctNextPow2(initCap)
	if cap(s.table) >= size {
		s.table = s.table[:size]
		clear(s.table)
	} else {
		newBytes := int64(size) * 8
		delta := newBytes - *heldBytes
		if !globalIntDistinctChargeMem(mem, peak, maxMem, delta) {
			return ErrMemoryLimitExceeded
		}
		s.table = make([]uint64, size)
		*heldBytes = newBytes
	}
	s.mask = uint64(size - 1)
	s.used = 0
	s.growAt = (size >> 1) + (size >> 3) // 62.5% load factor
	s.hasZero = false
	return nil
}

func (s *globalInt64FlatSet) grow(maxMem int64, mem, peak *atomic.Int64, heldBytes *int64) error {
	oldTbl := s.table
	newCap := len(oldTbl) * 2
	if newCap < 16 {
		newCap = 16
	}
	newBytes := int64(newCap) * 8
	delta := newBytes - *heldBytes
	if delta > 0 && !globalIntDistinctChargeMem(mem, peak, maxMem, delta) {
		return ErrMemoryLimitExceeded
	}
	newTbl := make([]uint64, newCap)
	newMask := uint64(newCap - 1)
	for _, u := range oldTbl {
		if u == 0 {
			continue
		}
		idx := fmix64(u) & newMask
		for newTbl[idx] != 0 {
			idx = (idx + 1) & newMask
		}
		newTbl[idx] = u
	}
	s.table = newTbl
	s.mask = newMask
	s.growAt = (newCap >> 1) + (newCap >> 3)
	*heldBytes = newBytes
	if delta < 0 && mem != nil {
		mem.Add(delta)
	}
	return nil
}

func (s *globalInt64FlatSet) insertSlice(vals []int64, maxMem int64, mem, peak *atomic.Int64, heldBytes *int64) error {
	if len(s.table) == 0 {
		if err := s.resetFor(16, maxMem, mem, peak, heldBytes); err != nil {
			return err
		}
	}
	tbl := s.table
	mask := s.mask
	used := s.used
	growAt := s.growAt
	hasZero := s.hasZero
	for _, v := range vals {
		u := uint64(v)
		if u == 0 {
			hasZero = true
			continue
		}
		idx := fmix64(u) & mask
		for {
			cur := tbl[idx]
			if cur == u {
				break
			}
			if cur == 0 {
				tbl[idx] = u
				used++
				if used >= growAt {
					s.used = used
					s.hasZero = hasZero
					if err := s.grow(maxMem, mem, peak, heldBytes); err != nil {
						return err
					}
					tbl = s.table
					mask = s.mask
					growAt = s.growAt
				}
				break
			}
			idx = (idx + 1) & mask
		}
	}
	s.used = used
	s.hasZero = hasZero
	return nil
}

func (s *globalInt64FlatSet) count() int64 {
	c := int64(s.used)
	if s.hasZero {
		c++
	}
	return c
}

type globalIntDistinctWorkerState struct {
	stagePoolPtr     *[]int64
	stage            []int64
	stageLen         [globalIntDistinctParts]uint16
	stageBytes       int64
	heads            [globalIntDistinctParts]*globalIntDistinctChunk
	cur              [globalIntDistinctParts]*globalIntDistinctChunk
	partCounts       [globalIntDistinctParts]int
	uncompactedBytes int64
	compactor        globalInt64FlatSet
	compactorMem     int64
}

func acquireGlobalIntDistinctChunk(chunkCap int) *globalIntDistinctChunk {
	if chunkCap == globalIntDistinctDefaultChunk {
		c := globalIntDistinctChunk4KPool.Get().(*globalIntDistinctChunk)
		c.vals = c.vals[:0]
		c.next = nil
		return c
	}
	return &globalIntDistinctChunk{
		vals: make([]int64, 0, chunkCap),
	}
}

func releaseGlobalIntDistinctChunk(c *globalIntDistinctChunk) {
	if c == nil {
		return
	}
	c.next = nil
	if cap(c.vals) == globalIntDistinctDefaultChunk {
		c.vals = c.vals[:0]
		globalIntDistinctChunk4KPool.Put(c)
	}
}

// globalIntDistinctDisableCoalesce is an internal test/benchmark-only toggle
// used by A/B microbenchmarks to disable 2-slot recent-value coalescing in
// execColumnarGlobalInt64CountDistinct.
var globalIntDistinctDisableCoalesce atomic.Bool

func (cp *CompiledPlan) execColumnarGlobalInt64CountDistinctTightMem(
	ctx context.Context,
	colSlot int,
	workers int,
	maxMem int64,
	maxScan int64,
	stats *ExecutionStats,
) ([]Row, bool, error) {
	numShards := 1
	if maxMem >= 64<<10 {
		numShards = 16
	}
	var (
		scanCount   atomic.Int64
		distinctMem atomic.Int64
		peakMem     atomic.Int64
		nonInt64    atomic.Bool
		shardMu     = make([]sync.Mutex, numShards)
		shards      = make([]globalInt64FlatSet, numShards)
		shardHeld   = make([]int64, numShards)
	)
	shardMask := uint64(numShards - 1)
	coalesce := !globalIntDistinctDisableCoalesce.Load()
	scanStats, err := cp.col.ScanProjectedColumnsParallel(ctx, cp.columnarFields, collections.ColumnarBatchScanOptions{
		EnforceRLS:                    true,
		Workers:                       workers,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
		ZeroCopyGranules:              true,
	}, func(_ int, batch *collections.ProjectedColumnBatch) error {
		if nonInt64.Load() {
			return collections.ErrColumnQueryPlanUnsupported
		}
		if colSlot >= len(batch.Columns) || batch.Columns[colSlot].Kind != collections.ProjectedColumnInt64 {
			nonInt64.Store(true)
			return collections.ErrColumnQueryPlanUnsupported
		}
		col := batch.Columns[colSlot]
		vals := col.Int64s
		if len(vals) != batch.Rows {
			nonInt64.Store(true)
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
			return ErrScanLimitExceeded
		}
		valid := col.Valid
		missing := col.Missing
		var single [1]int64
		hasPrev := false
		var prev0, prev1 int64
		for r := 0; r < batch.Rows; r++ {
			if vis != nil && !vis[r] {
				continue
			}
			if (valid != nil && !valid[r]) || (missing != nil && missing[r]) {
				continue
			}
			v := vals[r]
			if coalesce {
				if hasPrev {
					if v == prev0 || v == prev1 {
						continue
					}
					prev1 = prev0
					prev0 = v
				} else {
					prev0 = v
					prev1 = v
					hasPrev = true
				}
			}
			s := (fmix64(uint64(v)) >> 56) & shardMask
			single[0] = v
			shardMu[s].Lock()
			err := shards[s].insertSlice(single[:], maxMem, &distinctMem, &peakMem, &shardHeld[s])
			shardMu[s].Unlock()
			if err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		if errors.Is(err, collections.ErrColumnQueryPlanUnsupported) || nonInt64.Load() {
			return nil, false, nil
		}
		return nil, true, err
	}
	var total int64
	for i := range shards {
		total += shards[i].count()
	}
	stats.RowsExamined = scanCount.Load()
	stats.PrimaryDocsRead = 0
	stats.FullDocsMaterialized = 0
	stats.GroupsCreated = 1
	stats.MemoryBytesUsed = peakMem.Load()
	recordColumnarScanStats(stats, scanStats)
	rows, err := cp.finalizeGroupedTuples(ctx, [][]Value{{Int64Value(total)}}, stats)
	return rows, true, err
}

func (cp *CompiledPlan) execColumnarGlobalInt64CountDistinct(
	ctx context.Context,
	colSlot int,
	workers int,
	maxMem int64,
	maxScan int64,
	stats *ExecutionStats,
) ([]Row, bool, error) {
	if workers < 1 {
		workers = 1
	}
	minPartitionedMem := max(int64(globalIntDistinctMinPartitioned), int64(workers)*globalIntDistinctParts*8*8*4)
	if maxMem > 0 && maxMem < minPartitionedMem {
		return cp.execColumnarGlobalInt64CountDistinctTightMem(ctx, colSlot, workers, maxMem, maxScan, stats)
	}

	// Choose power-of-two L1 staging capacity and pooled chunk capacity so worst-case
	// active staging stays bounded well within maxMem.
	stageCap := globalIntDistinctDefaultStage
	chunkCap := globalIntDistinctDefaultChunk
	if maxMem > 0 {
		stageBudget := maxMem / 4
		for stageCap > 8 && int64(workers)*globalIntDistinctParts*int64(stageCap)*8 > stageBudget {
			stageCap >>= 1
		}
		chunkBudget := maxMem / 2
		for chunkCap > stageCap && int64(workers)*globalIntDistinctParts*int64(chunkCap)*8 > chunkBudget {
			chunkCap >>= 1
		}
		if chunkCap < stageCap {
			chunkCap = stageCap
		}
	}
	stageShift := uint(bits.TrailingZeros(uint(stageCap)))

	var (
		scanCount    atomic.Int64
		distinctMem  atomic.Int64
		peakMem      atomic.Int64
		nonInt64     atomic.Bool
		workerStates = make([]globalIntDistinctWorkerState, workers)
		overflowMu   sync.Mutex
		overflowWS   globalIntDistinctWorkerState
	)

	// Always release all pooled staging buffers and int64 chunks on return (normal or error).
	releaseWorkerStage := func(ws *globalIntDistinctWorkerState) {
		if ws.stagePoolPtr != nil {
			globalIntDistinctStagePool.Put(ws.stagePoolPtr)
			ws.stagePoolPtr = nil
		}
		ws.stage = nil
		if ws.stageBytes > 0 {
			distinctMem.Add(-ws.stageBytes)
			ws.stageBytes = 0
		}
	}
	releaseWorkerAll := func(ws *globalIntDistinctWorkerState) {
		releaseWorkerStage(ws)
		if ws.compactorMem > 0 {
			distinctMem.Add(-ws.compactorMem)
			ws.compactorMem = 0
			ws.compactor.table = nil
		}
		for p := 0; p < globalIntDistinctParts; p++ {
			for ch := ws.heads[p]; ch != nil; {
				next := ch.next
				distinctMem.Add(-int64(cap(ch.vals)) * 8)
				releaseGlobalIntDistinctChunk(ch)
				ch = next
			}
			ws.heads[p] = nil
			if ws.cur[p] != nil {
				distinctMem.Add(-int64(cap(ws.cur[p].vals)) * 8)
				releaseGlobalIntDistinctChunk(ws.cur[p])
				ws.cur[p] = nil
			}
		}
	}
	defer func() {
		for w := range workerStates {
			releaseWorkerAll(&workerStates[w])
		}
		releaseWorkerAll(&overflowWS)
	}()

	ensureWorkerStage := func(ws *globalIntDistinctWorkerState) error {
		if ws.stage != nil {
			return nil
		}
		needBytes := int64(globalIntDistinctParts*stageCap) * 8
		if !globalIntDistinctChargeMem(&distinctMem, &peakMem, maxMem, needBytes) {
			return ErrMemoryLimitExceeded
		}
		if stageCap == globalIntDistinctDefaultStage {
			ptr := globalIntDistinctStagePool.Get().(*[]int64)
			ws.stagePoolPtr = ptr
			ws.stage = *ptr
		} else {
			ws.stage = make([]int64, globalIntDistinctParts*stageCap)
		}
		ws.stageBytes = needBytes
		return nil
	}

	// compactWorker deduplicates a worker's own buffered chunks per partition in
	// place when raw buffered memory approaches maxMem (e.g., duplicate-heavy
	// streams under tight budgets), keeping Phase 1 completely lock-free.
	compactWorker := func(ws *globalIntDistinctWorkerState) error {
		for p := 0; p < globalIntDistinctParts; p++ {
			total := ws.partCounts[p]
			if total <= 1 {
				continue
			}
			initCap := globalIntDistinctNextPow2(min(total*2, globalIntDistinctMaxInitTable))
			if maxMem > 0 {
				avail := maxMem - distinctMem.Load()
				if avail < 128 {
					initCap = 16
				} else if int64(initCap)*8 > avail/2 {
					initCap = max(16, globalIntDistinctNextPow2(int(avail/16)))
				}
			}
			if err := ws.compactor.resetFor(initCap, maxMem, &distinctMem, &peakMem, &ws.compactorMem); err != nil {
				return err
			}
			for ch := ws.heads[p]; ch != nil; ch = ch.next {
				if err := ws.compactor.insertSlice(ch.vals, maxMem, &distinctMem, &peakMem, &ws.compactorMem); err != nil {
					return err
				}
			}
			if ws.cur[p] != nil && len(ws.cur[p].vals) > 0 {
				if err := ws.compactor.insertSlice(ws.cur[p].vals, maxMem, &distinctMem, &peakMem, &ws.compactorMem); err != nil {
					return err
				}
			}
			// Collect unique values back into the minimum number of existing chunks.
			availList := ws.heads[p]
			if ws.cur[p] != nil {
				ws.cur[p].next = availList
				availList = ws.cur[p]
			}
			ws.heads[p] = nil
			ws.cur[p] = nil
			uniqCount := int(ws.compactor.count())
			ws.partCounts[p] = uniqCount

			dst := availList
			availList = dst.next
			dst.next = nil
			dst.vals = dst.vals[:0]
			emit := func(v int64) {
				if len(dst.vals) == cap(dst.vals) {
					dst.next = ws.heads[p]
					ws.heads[p] = dst
					dst = availList
					availList = dst.next
					dst.next = nil
					dst.vals = dst.vals[:0]
				}
				dst.vals = append(dst.vals, v)
			}
			if ws.compactor.hasZero {
				emit(0)
			}
			for _, u := range ws.compactor.table {
				if u != 0 {
					emit(int64(u))
				}
			}
			if len(dst.vals) < cap(dst.vals) {
				ws.cur[p] = dst
			} else {
				dst.next = ws.heads[p]
				ws.heads[p] = dst
			}
			for ch := availList; ch != nil; {
				next := ch.next
				distinctMem.Add(-int64(cap(ch.vals)) * 8)
				releaseGlobalIntDistinctChunk(ch)
				ch = next
			}
		}
		if ws.compactorMem > 0 {
			distinctMem.Add(-ws.compactorMem)
			ws.compactorMem = 0
			ws.compactor.table = nil
		}
		ws.uncompactedBytes = 0
		return nil
	}

	compactTrigger := int64(0)
	workerCompactThreshold := int64(0)
	if maxMem > 0 {
		compactTrigger = maxMem / 2
		workerCompactThreshold = max(int64(chunkCap)*8*2, maxMem/(int64(workers)*4))
	}

	flushStageToChunk := func(ws *globalIntDistinctWorkerState, p uint64, src []int64) error {
		if len(src) == 0 {
			return nil
		}
		cur := ws.cur[p]
		for len(src) > 0 {
			if cur == nil {
				needBytes := int64(chunkCap) * 8
				if maxMem > 0 && ws.uncompactedBytes >= workerCompactThreshold && distinctMem.Load()+needBytes > compactTrigger {
					if err := compactWorker(ws); err != nil {
						return err
					}
					cur = ws.cur[p]
					if cur != nil && len(cur.vals) < cap(cur.vals) {
						continue
					}
				}
				if !globalIntDistinctChargeMem(&distinctMem, &peakMem, maxMem, needBytes) {
					if maxMem > 0 && ws.uncompactedBytes > 0 {
						if err := compactWorker(ws); err != nil {
							return err
						}
						cur = ws.cur[p]
						if cur != nil && len(cur.vals) < cap(cur.vals) {
							continue
						}
						if !globalIntDistinctChargeMem(&distinctMem, &peakMem, maxMem, needBytes) {
							return ErrMemoryLimitExceeded
						}
					} else {
						return ErrMemoryLimitExceeded
					}
				}
				cur = acquireGlobalIntDistinctChunk(chunkCap)
				ws.cur[p] = cur
				ws.uncompactedBytes += needBytes
			}
			avail := cap(cur.vals) - len(cur.vals)
			take := len(src)
			if take > avail {
				take = avail
			}
			cur.vals = append(cur.vals, src[:take]...)
			ws.partCounts[p] += take
			src = src[take:]
			if len(cur.vals) == cap(cur.vals) {
				cur.next = ws.heads[p]
				ws.heads[p] = cur
				ws.cur[p] = nil
				cur = nil
			}
		}
		return nil
	}

	// Phase 1: Parallel lock-free scan & radix scatter into 512 partitions via
	// per-worker L1/TLB-resident staging buffers and pooled []int64 chunks.
	coalesce := !globalIntDistinctDisableCoalesce.Load()
	scanStats, err := cp.col.ScanProjectedColumnsParallel(ctx, cp.columnarFields, collections.ColumnarBatchScanOptions{
		EnforceRLS:                    true,
		Workers:                       workers,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
		ZeroCopyGranules:              true,
	}, func(workerID int, batch *collections.ProjectedColumnBatch) error {
		if nonInt64.Load() {
			return collections.ErrColumnQueryPlanUnsupported
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if colSlot >= len(batch.Columns) || batch.Columns[colSlot].Kind != collections.ProjectedColumnInt64 {
			nonInt64.Store(true)
			return collections.ErrColumnQueryPlanUnsupported
		}
		col := batch.Columns[colSlot]
		vals := col.Int64s
		if len(vals) != batch.Rows {
			nonInt64.Store(true)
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
			return ErrScanLimitExceeded
		}
		if batch.Rows == 0 {
			return nil
		}

		var ws *globalIntDistinctWorkerState
		if workerID >= 0 && workerID < len(workerStates) {
			ws = &workerStates[workerID]
		} else {
			overflowMu.Lock()
			defer overflowMu.Unlock()
			ws = &overflowWS
		}
		if err := ensureWorkerStage(ws); err != nil {
			return err
		}
		stage := ws.stage
		stageLen := &ws.stageLen
		valid := col.Valid
		missing := col.Missing

		if vis == nil && valid == nil && missing == nil {
			if coalesce {
				v0 := vals[0]
				prev0, prev1 := v0, v0
				{
					p := fmix64(uint64(v0)) >> globalIntDistinctPartShift
					n := stageLen[p]
					base := int(p) << stageShift
					stage[base+int(n)] = v0
					n++
					if int(n) == stageCap {
						if err := flushStageToChunk(ws, p, stage[base:base+stageCap]); err != nil {
							return err
						}
						n = 0
					}
					stageLen[p] = n
				}
				for _, v := range vals[1:] {
					if v == prev0 || v == prev1 {
						continue
					}
					prev1 = prev0
					prev0 = v
					p := fmix64(uint64(v)) >> globalIntDistinctPartShift
					n := stageLen[p]
					base := int(p) << stageShift
					stage[base+int(n)] = v
					n++
					if int(n) == stageCap {
						if err := flushStageToChunk(ws, p, stage[base:base+stageCap]); err != nil {
							return err
						}
						n = 0
					}
					stageLen[p] = n
				}
			} else {
				for _, v := range vals {
					p := fmix64(uint64(v)) >> globalIntDistinctPartShift
					n := stageLen[p]
					base := int(p) << stageShift
					stage[base+int(n)] = v
					n++
					if int(n) == stageCap {
						if err := flushStageToChunk(ws, p, stage[base:base+stageCap]); err != nil {
							return err
						}
						n = 0
					}
					stageLen[p] = n
				}
			}
		} else {
			if coalesce {
				hasPrev := false
				var prev0, prev1 int64
				for r := 0; r < batch.Rows; r++ {
					if vis != nil && !vis[r] {
						continue
					}
					if (valid != nil && !valid[r]) || (missing != nil && missing[r]) {
						continue
					}
					v := vals[r]
					if hasPrev {
						if v == prev0 || v == prev1 {
							continue
						}
						prev1 = prev0
						prev0 = v
					} else {
						prev0 = v
						prev1 = v
						hasPrev = true
					}
					p := fmix64(uint64(v)) >> globalIntDistinctPartShift
					n := stageLen[p]
					base := int(p) << stageShift
					stage[base+int(n)] = v
					n++
					if int(n) == stageCap {
						if err := flushStageToChunk(ws, p, stage[base:base+stageCap]); err != nil {
							return err
						}
						n = 0
					}
					stageLen[p] = n
				}
			} else {
				for r := 0; r < batch.Rows; r++ {
					if vis != nil && !vis[r] {
						continue
					}
					if (valid != nil && !valid[r]) || (missing != nil && missing[r]) {
						continue
					}
					v := vals[r]
					p := fmix64(uint64(v)) >> globalIntDistinctPartShift
					n := stageLen[p]
					base := int(p) << stageShift
					stage[base+int(n)] = v
					n++
					if int(n) == stageCap {
						if err := flushStageToChunk(ws, p, stage[base:base+stageCap]); err != nil {
							return err
						}
						n = 0
					}
					stageLen[p] = n
				}
			}
		}
		return nil
	})
	if err != nil {
		if errors.Is(err, collections.ErrColumnQueryPlanUnsupported) || nonInt64.Load() {
			return nil, false, nil
		}
		return nil, true, err
	}

	// Flush remaining L1 staging buffers and release staging memory before Phase 2.
	var partTotals [globalIntDistinctParts]int
	var totalItems int64
	flushRemaining := func(ws *globalIntDistinctWorkerState) error {
		if ws.stage != nil {
			for p := uint64(0); p < globalIntDistinctParts; p++ {
				if n := int(ws.stageLen[p]); n > 0 {
					base := int(p) << stageShift
					if err := flushStageToChunk(ws, p, ws.stage[base:base+n]); err != nil {
						return err
					}
					ws.stageLen[p] = 0
				}
			}
			releaseWorkerStage(ws)
		}
		for p := 0; p < globalIntDistinctParts; p++ {
			if ws.cur[p] != nil && len(ws.cur[p].vals) > 0 {
				ws.cur[p].next = ws.heads[p]
				ws.heads[p] = ws.cur[p]
				ws.cur[p] = nil
			} else if ws.cur[p] != nil {
				distinctMem.Add(-int64(cap(ws.cur[p].vals)) * 8)
				releaseGlobalIntDistinctChunk(ws.cur[p])
				ws.cur[p] = nil
			}
			partTotals[p] += ws.partCounts[p]
			totalItems += int64(ws.partCounts[p])
		}
		return nil
	}
	for w := range workerStates {
		if err := flushRemaining(&workerStates[w]); err != nil {
			return nil, true, err
		}
	}
	if err := flushRemaining(&overflowWS); err != nil {
		return nil, true, err
	}

	var totalDistinct atomic.Int64
	if totalItems > 0 {
		// Phase 2: Workers claim partitions via atomic.Int64 and deduplicate each
		// partition independently in L2 cache with a reusable flat []uint64 table.
		phase2Workers := workers
		if phase2Workers > globalIntDistinctParts {
			phase2Workers = globalIntDistinctParts
		}
		var (
			nextPart  atomic.Int64
			phase2Err atomic.Pointer[error]
			wg        sync.WaitGroup
		)
		recordP2Err := func(e error) {
			if e != nil {
				phase2Err.CompareAndSwap(nil, &e)
			}
		}
		releasePartChunks := func(p int) {
			for w := range workerStates {
				for workerStates[w].heads[p] != nil {
					ch := workerStates[w].heads[p]
					workerStates[w].heads[p] = ch.next
					ch.next = nil
					distinctMem.Add(-int64(cap(ch.vals)) * 8)
					releaseGlobalIntDistinctChunk(ch)
				}
			}
			for overflowWS.heads[p] != nil {
				ch := overflowWS.heads[p]
				overflowWS.heads[p] = ch.next
				ch.next = nil
				distinctMem.Add(-int64(cap(ch.vals)) * 8)
				releaseGlobalIntDistinctChunk(ch)
			}
		}

		for w := 0; w < phase2Workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				var set globalInt64FlatSet
				var heldBytes int64
				if pooled := globalIntDistinctTablePool.Get(); pooled != nil {
					tbl := *pooled.(*[]uint64)
					tblBytes := int64(cap(tbl)) * 8
					if globalIntDistinctChargeMem(&distinctMem, &peakMem, maxMem, tblBytes) {
						set.table = tbl
						heldBytes = tblBytes
					} else {
						globalIntDistinctTablePool.Put(pooled)
					}
				}
				defer func() {
					if heldBytes > 0 {
						distinctMem.Add(-heldBytes)
					}
					if cap(set.table) >= 16 && cap(set.table) <= 262144 {
						t := set.table[:0]
						globalIntDistinctTablePool.Put(&t)
					}
				}()
				for {
					if phase2Err.Load() != nil {
						return
					}
					if err := ctx.Err(); err != nil {
						recordP2Err(err)
						return
					}
					p := int(nextPart.Add(1) - 1)
					if p >= globalIntDistinctParts {
						return
					}
					n := partTotals[p]
					if n == 0 {
						continue
					}
					if n == 1 {
						totalDistinct.Add(1)
						releasePartChunks(p)
						continue
					}
					initCap := globalIntDistinctNextPow2(min(n*2, globalIntDistinctMaxInitTable))
					if maxMem > 0 {
						avail := maxMem - distinctMem.Load() + heldBytes
						if avail < 128 {
							initCap = 16
						} else if int64(initCap)*8 > avail/2 {
							initCap = max(16, globalIntDistinctNextPow2(int(avail/16)))
						}
					}
					if err := set.resetFor(initCap, maxMem, &distinctMem, &peakMem, &heldBytes); err != nil {
						recordP2Err(err)
						return
					}
					for wi := range workerStates {
						for workerStates[wi].heads[p] != nil {
							ch := workerStates[wi].heads[p]
							workerStates[wi].heads[p] = ch.next
							ch.next = nil
							err := set.insertSlice(ch.vals, maxMem, &distinctMem, &peakMem, &heldBytes)
							distinctMem.Add(-int64(cap(ch.vals)) * 8)
							releaseGlobalIntDistinctChunk(ch)
							if err != nil {
								recordP2Err(err)
								return
							}
						}
					}
					for overflowWS.heads[p] != nil {
						ch := overflowWS.heads[p]
						overflowWS.heads[p] = ch.next
						ch.next = nil
						err := set.insertSlice(ch.vals, maxMem, &distinctMem, &peakMem, &heldBytes)
						distinctMem.Add(-int64(cap(ch.vals)) * 8)
						releaseGlobalIntDistinctChunk(ch)
						if err != nil {
							recordP2Err(err)
							return
						}
					}
					totalDistinct.Add(set.count())
				}
			}()
		}
		wg.Wait()
		if ep := phase2Err.Load(); ep != nil {
			return nil, true, *ep
		}
	}

	stats.RowsExamined = scanCount.Load()
	stats.PrimaryDocsRead = 0
	stats.FullDocsMaterialized = 0
	stats.GroupsCreated = 1
	stats.MemoryBytesUsed = peakMem.Load()
	recordColumnarScanStats(stats, scanStats)
	rows, err := cp.finalizeGroupedTuples(ctx, [][]Value{{Int64Value(totalDistinct.Load())}}, stats)
	return rows, true, err
}
