package query

import (
	"context"
	"errors"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/zeebo/xxh3"
	"treedb.dev/collections"
	"treedb.dev/internal/ordinalset"
)

const (
	// roaringMaxDynamicIntSpan bounds the inclusive [min, max] integer domain
	// accepted dynamically on unbounded 64-bit integer COUNT(DISTINCT) columns
	// before bailing out cleanly to the generic hash/spill GROUP BY executor
	// (Guardrail 1: prevents high-entropy 64-bit hashes from creating thousands
	// of sparse Roaring containers).
	roaringMaxDynamicIntSpan uint64 = 1 << 28

	// roaringInlineDistinctCap is the zero-allocation inline capacity per
	// (worker, group, distinctCol) accumulator for low-cardinality groups.
	roaringInlineDistinctCap = 8

	// roaringAccumFlushCap is the per-accumulator staging threshold at which
	// unsorted uint32 ordinals are sorted, deduplicated, and bulk-merged into
	// the group's adaptive *ordinalset.Set via ordinalset.FromSortedU32 + Or.
	roaringAccumFlushCap = 2048

	// roaringDictUnresolved marks an untranslated local dictionary code in a
	// per-part partToGlobal []uint32 LUT.
	roaringDictUnresolved = uint32(math.MaxUint32)

	// roaringGlobalDictShardCount partitions cross-part dictionary string -> uint32
	// unification across independent mutex shards while assigning dense global
	// ordinals 0, 1, 2, ... from a shared atomic counter.
	roaringGlobalDictShardCount = 16
	roaringGlobalDictShardMask  = roaringGlobalDictShardCount - 1
)

var (
	// roaringCountDistinctForceDisable is a test/benchmark toggle used for A/B
	// parity and speedup comparisons against the baseline fallback path.
	roaringCountDistinctForceDisable atomic.Bool

	// roaringCountDistinctExecHits counts completed executions of
	// execColumnarRoaringCountDistinct.
	roaringCountDistinctExecHits atomic.Int64

	// roaringCountDistinctGuardrail1Bailouts counts dynamic > (1<<28) integer
	// span bailouts that cleanly fell back before publication.
	roaringCountDistinctGuardrail1Bailouts atomic.Int64
)

type roaringDistinctColKind uint8

const (
	roaringDistinctColInt roaringDistinctColKind = iota + 1
	roaringDistinctColString
	roaringDistinctColWideInt64
)

type roaringDistinctColSpec struct {
	colSlot         int
	aggIdxs         []int
	kind            roaringDistinctColKind
	signBit         uint64 // 1<<63 for signed/positive-int64-stored integers, 0 for uint64
	hasStaticWindow bool
	staticWinLo     uint64
	staticWinWidth  uint64
}

type roaringCountDistinctPlan struct {
	keySlots      []int
	distinctCols  []roaringDistinctColSpec
	siblingAggs   []distinctSiblingAggSpec
	zonePreds     []collections.ColumnZonePredicate
	fastFilter    []columnarFastPred
	residualExprs []*CompiledExpr
	residualConds []*cb1b11CondNode
	virtualCols   []cb1b11VColSpec
	hasFilter     bool
}

func isRoaringNarrowIntType(vt collections.ColumnStoreValueType) bool {
	switch vt {
	case collections.ColumnStoreValueInt8,
		collections.ColumnStoreValueUint8,
		collections.ColumnStoreValueInt16,
		collections.ColumnStoreValueUint16,
		collections.ColumnStoreValueInt32,
		collections.ColumnStoreValueUint32:
		return true
	default:
		return false
	}
}

func isRoaringAnyIntType(vt collections.ColumnStoreValueType) bool {
	return isRoaringNarrowIntType(vt) ||
		vt == collections.ColumnStoreValueInt64 ||
		vt == collections.ColumnStoreValueUint64
}

// extractRoaringZoneIntBounds intersects infallible top-level AND zone
// predicates on colName with [initLo, initHi] under SQL null semantics.
func extractRoaringZoneIntBounds(
	zonePreds []collections.ColumnZonePredicate,
	colName string,
	initLo, initHi int64,
) (lo, hi int64, narrowed bool) {
	lo, hi = initLo, initHi
	for i := range zonePreds {
		zp := &zonePreds[i]
		if zp.IsString || zp.Negated || zp.Column != colName {
			continue
		}
		switch zp.Op {
		case collections.ColumnZoneOpEq:
			if zp.IntVal > lo {
				lo = zp.IntVal
			}
			if zp.IntVal < hi {
				hi = zp.IntVal
			}
			narrowed = true
		case collections.ColumnZoneOpGte:
			if zp.IntVal > lo {
				lo = zp.IntVal
			}
			narrowed = true
		case collections.ColumnZoneOpGt:
			if zp.IntVal == math.MaxInt64 {
				return 1, 0, true
			}
			if zp.IntVal+1 > lo {
				lo = zp.IntVal + 1
			}
			narrowed = true
		case collections.ColumnZoneOpLte:
			if zp.IntVal < hi {
				hi = zp.IntVal
			}
			narrowed = true
		case collections.ColumnZoneOpLt:
			if zp.IntVal == math.MinInt64 {
				return 1, 0, true
			}
			if zp.IntVal-1 < hi {
				hi = zp.IntVal - 1
			}
			narrowed = true
		case collections.ColumnZoneOpIn:
			if len(zp.IntSet) == 0 {
				continue
			}
			minV, maxV := zp.IntSet[0], zp.IntSet[0]
			for _, v := range zp.IntSet[1:] {
				if v < minV {
					minV = v
				}
				if v > maxV {
					maxV = v
				}
			}
			if minV > lo {
				lo = minV
			}
			if maxV < hi {
				hi = maxV
			}
			narrowed = true
		}
	}
	return lo, hi, narrowed
}

func (cp *CompiledPlan) compileRoaringCountDistinctPlan() (roaringCountDistinctPlan, bool) {
	if roaringCountDistinctForceDisable.Load() {
		return roaringCountDistinctPlan{}, false
	}
	if !cp.hasGroupBy || cp.col == nil || len(cp.columnarFields) == 0 || len(cp.groupAggs) == 0 {
		return roaringCountDistinctPlan{}, false
	}
	allowCB1B11 := !cb1b11ForceDisable.Load() && cp.opts.NullSemantics == NullSemanticsSQL
	if len(cp.preProject) != 0 {
		return roaringCountDistinctPlan{}, false
	}
	if len(cp.groupKeys) > 8 {
		return roaringCountDistinctPlan{}, false
	}
	if compiledExprHasDictRangePred(cp.filterExpr) {
		return roaringCountDistinctPlan{}, false
	}
	// Yield grouped small-domain (< 64) computed COUNT(DISTINCT expr) (e.g. q086)
	// to the 64-way L2-partitioned MultiKey bitmask64 executor.
	if allowCB1B11 && canCompileCB1B11BitmaskDistinct64(cp) {
		return roaringCountDistinctPlan{}, false
	}

	cachedLayout, err := cp.col.CachedTypedStorageLayout()
	if err != nil || cachedLayout == nil || !cachedLayout.Layout.Enabled || len(cachedLayout.Layout.Fields) == 0 {
		return roaringCountDistinctPlan{}, false
	}

	numPhys := len(cp.columnarFields)
	hasUint64Col := false
	for slot := 0; slot < numPhys; slot++ {
		cf, ok := cachedLayout.FieldByNameOrPath(cp.columnarFields[slot])
		if !ok && slot < len(cp.projectedFields) {
			cf, ok = cachedLayout.FieldByNameOrPath(cp.projectedFields[slot])
		}
		if !ok || cf.Owner != collections.TypedStorageOwnerColumnPart {
			return roaringCountDistinctPlan{}, false
		}
		if cf.ValueType == collections.ColumnStoreValueUint64 {
			hasUint64Col = true
		}
	}

	var sc *cb1b11SchemaCtx
	if allowCB1B11 {
		var sok bool
		sc, sok = newCB1B11SchemaCtx(cp)
		if !sok {
			allowCB1B11 = false
		}
	}
	needsCB1B11 := false
	var virtualCols []cb1b11VColSpec
	addVCol := func(sp cb1b11VColSpec) int {
		needsCB1B11 = true
		vSlot := numPhys + len(virtualCols)
		virtualCols = append(virtualCols, sp)
		return vSlot
	}

	var (
		fastFilter    []columnarFastPred
		residualExprs []*CompiledExpr
		residualConds []*cb1b11CondNode
		hasFilter     bool
		zonePreds     []collections.ColumnZonePredicate
	)
	if cp.filterExpr != nil {
		var ok bool
		fastFilter, ok = compileColumnarFastFilter(cp.filterExpr)
		zonePreds = cp.extractColumnarZonePredicates()
		if ok && cp.opts.MaxScanDocs > 0 && allowCB1B11 && sc != nil {
			for i := range fastFilter {
				if !sc.fastPredMatchesSchema(&fastFilter[i]) {
					ok = false
					break
				}
			}
		}
		if !ok {
			if !allowCB1B11 || sc == nil {
				return roaringCountDistinctPlan{}, false
			}
			var hasFallible bool
			var fok bool
			fastFilter, residualExprs, residualConds, hasFallible, fok = sc.splitSchemaValidatedFilter(cp.filterExpr)
			if !fok {
				return roaringCountDistinctPlan{}, false
			}
			zonePreds = sc.extractValidatedZonePreds(cp, hasFallible)
			needsCB1B11 = true
		}
		hasFilter = len(fastFilter) > 0
	}

	keySlots := make([]int, len(cp.groupKeys))
	for i, gk := range cp.groupKeys {
		ke := gk.expr
		if allowCB1B11 {
			var rok bool
			ke, rok = sc.resolveExpr(ke, 0)
			if !rok {
				return roaringCountDistinctPlan{}, false
			}
		}
		if ke != nil && ke.kind == ExprFieldRef && ke.slotIdx >= 0 && ke.slotIdx < numPhys && len(ke.subPath) == 0 {
			kf, ok := cachedLayout.FieldByNameOrPath(cp.columnarFields[ke.slotIdx])
			if !ok && ke.slotIdx < len(cp.projectedFields) {
				kf, ok = cachedLayout.FieldByNameOrPath(cp.projectedFields[ke.slotIdx])
			}
			if !ok || kf.Owner != collections.TypedStorageOwnerColumnPart {
				return roaringCountDistinctPlan{}, false
			}
			if !isRoaringAnyIntType(kf.ValueType) &&
				kf.ValueType != collections.ColumnStoreValueString &&
				kf.ValueType != collections.ColumnStoreValueBool {
				return roaringCountDistinctPlan{}, false
			}
			keySlots[i] = ke.slotIdx
			continue
		}
		if !allowCB1B11 {
			return roaringCountDistinctPlan{}, false
		}
		if ts, tok := sc.matchTrimExpr(ke); tok {
			keySlots[i] = addVCol(cb1b11VColSpec{kind: cb1b11VColTrimString, trimSpec: ts})
			continue
		}
		if ie, iok := sc.compileIntExpr(ke, 0); iok {
			keySlots[i] = addVCol(cb1b11VColSpec{kind: cb1b11VColIntExpr, intExpr: ie})
			continue
		}
		return roaringCountDistinctPlan{}, false
	}

	plan := roaringCountDistinctPlan{
		keySlots:      keySlots,
		zonePreds:     zonePreds,
		fastFilter:    fastFilter,
		residualExprs: residualExprs,
		residualConds: residualConds,
		hasFilter:     hasFilter,
	}
	distinctBySlot := make(map[int]int, 4)
	hasFloatSumAvg := false

	for i, a := range cp.groupAggs {
		switch a.op {
		case AggCountStar:
			plan.siblingAggs = append(plan.siblingAggs, distinctSiblingAggSpec{
				aggIdx:  i,
				op:      AggCountStar,
				colSlot: -1,
			})
		case AggCount, AggSum, AggAvg, AggMin, AggMax:
			ae := a.expr
			if allowCB1B11 {
				var rok bool
				ae, rok = sc.resolveExpr(ae, 0)
				if !rok {
					return roaringCountDistinctPlan{}, false
				}
			}
			if ae != nil && ae.kind == ExprFieldRef && ae.slotIdx >= 0 && ae.slotIdx < numPhys && len(ae.subPath) == 0 {
				sSlot := ae.slotIdx
				sf, ok := cachedLayout.FieldByNameOrPath(cp.columnarFields[sSlot])
				if !ok && sSlot < len(cp.projectedFields) {
					sf, ok = cachedLayout.FieldByNameOrPath(cp.projectedFields[sSlot])
				}
				if !ok || sf.Owner != collections.TypedStorageOwnerColumnPart {
					return roaringCountDistinctPlan{}, false
				}
				if a.op != AggCount {
					isInt := isRoaringAnyIntType(sf.ValueType)
					isFlt := isRadixFloatColumnType(sf.ValueType)
					switch a.op {
					case AggSum, AggAvg:
						if !isInt && !isFlt {
							return roaringCountDistinctPlan{}, false
						}
						if isFlt {
							hasFloatSumAvg = true
						}
					case AggMin, AggMax:
						if !isInt && !isFlt && sf.ValueType != collections.ColumnStoreValueString {
							return roaringCountDistinctPlan{}, false
						}
					}
				}
				plan.siblingAggs = append(plan.siblingAggs, distinctSiblingAggSpec{
					aggIdx:  i,
					op:      a.op,
					colSlot: sSlot,
				})
				continue
			}
			if !allowCB1B11 || ae == nil {
				if ae != nil {
					colTypeAt := func(slot int) (collections.ColumnStoreValueType, bool) {
						if slot < 0 || slot >= numPhys {
							return "", false
						}
						sf, ok := cachedLayout.FieldByNameOrPath(cp.columnarFields[slot])
						if !ok && slot < len(cp.projectedFields) {
							sf, ok = cachedLayout.FieldByNameOrPath(cp.projectedFields[slot])
						}
						if !ok || sf.Owner != collections.TypedStorageOwnerColumnPart {
							return "", false
						}
						return sf.ValueType, true
					}
					if cSlot, cMode, isFltOut, cok := unwrapCB1B14NumericAggCast(ae, numPhys, colTypeAt, cp.opts.NullSemantics); cok {
						if isFltOut && (a.op == AggSum || a.op == AggAvg) {
							hasFloatSumAvg = true
						}
						plan.siblingAggs = append(plan.siblingAggs, distinctSiblingAggSpec{
							aggIdx:   i,
							op:       a.op,
							colSlot:  cSlot,
							castMode: cMode,
						})
						continue
					}
				}
				return roaringCountDistinctPlan{}, false
			}
			colTypeAt := func(slot int) (collections.ColumnStoreValueType, bool) {
				if slot < 0 || slot >= numPhys {
					return "", false
				}
				sf, ok := cachedLayout.FieldByNameOrPath(cp.columnarFields[slot])
				if !ok && slot < len(cp.projectedFields) {
					sf, ok = cachedLayout.FieldByNameOrPath(cp.projectedFields[slot])
				}
				if !ok || sf.Owner != collections.TypedStorageOwnerColumnPart {
					return "", false
				}
				return sf.ValueType, true
			}
			if cSlot, cMode, isFltOut, cok := unwrapCB1B14NumericAggCast(ae, numPhys, colTypeAt, cp.opts.NullSemantics); cok {
				if isFltOut && (a.op == AggSum || a.op == AggAvg) {
					hasFloatSumAvg = true
				}
				plan.siblingAggs = append(plan.siblingAggs, distinctSiblingAggSpec{
					aggIdx:   i,
					op:       a.op,
					colSlot:  cSlot,
					castMode: cMode,
				})
				continue
			}
			if a.op == AggCount || a.op == AggMin || a.op == AggMax {
				if target, fCond, hasF, uok := sc.unwrapFilteredDistinct(ae); uok && hasF {
					if ts, tok := sc.matchStrOperand(target); tok {
						vSlot := addVCol(cb1b11VColSpec{kind: cb1b11VColTrimString, trimSpec: ts, filterCond: fCond})
						plan.siblingAggs = append(plan.siblingAggs, distinctSiblingAggSpec{aggIdx: i, op: a.op, colSlot: vSlot})
						continue
					}
					if a.op == AggCount {
						if ie, iok := sc.compileIntExpr(target, 0); iok {
							vSlot := addVCol(cb1b11VColSpec{kind: cb1b11VColIntExpr, intExpr: ie, filterCond: fCond})
							plan.siblingAggs = append(plan.siblingAggs, distinctSiblingAggSpec{aggIdx: i, op: a.op, colSlot: vSlot})
							continue
						}
					}
				}
			}
			if (a.op == AggCount || a.op == AggMin || a.op == AggMax) && sc != nil {
				if ts, tok := sc.matchTrimExpr(ae); tok {
					vSlot := addVCol(cb1b11VColSpec{kind: cb1b11VColTrimString, trimSpec: ts})
					plan.siblingAggs = append(plan.siblingAggs, distinctSiblingAggSpec{aggIdx: i, op: a.op, colSlot: vSlot})
					continue
				}
			}
			if ie, iok := sc.compileIntExpr(ae, 0); iok {
				vSlot := addVCol(cb1b11VColSpec{kind: cb1b11VColIntExpr, intExpr: ie})
				plan.siblingAggs = append(plan.siblingAggs, distinctSiblingAggSpec{aggIdx: i, op: a.op, colSlot: vSlot})
				continue
			}
			return roaringCountDistinctPlan{}, false

		case AggCountDistinct:
			ae := a.expr
			var fCond *cb1b11CondNode
			var hasDistFilter bool
			if allowCB1B11 {
				var uok bool
				ae, fCond, hasDistFilter, uok = sc.unwrapFilteredDistinct(ae)
				if !uok || ae == nil {
					return roaringCountDistinctPlan{}, false
				}
			} else if ae == nil {
				return roaringCountDistinctPlan{}, false
			}

			if !hasDistFilter && ae.kind == ExprFieldRef && ae.slotIdx >= 0 && ae.slotIdx < numPhys && len(ae.subPath) == 0 {
				slot := ae.slotIdx
				if di, exists := distinctBySlot[slot]; exists {
					plan.distinctCols[di].aggIdxs = append(plan.distinctCols[di].aggIdxs, i)
					continue
				}
				f, ok := cachedLayout.FieldByNameOrPath(cp.columnarFields[slot])
				if !ok && slot < len(cp.projectedFields) {
					f, ok = cachedLayout.FieldByNameOrPath(cp.projectedFields[slot])
				}
				if !ok || f.Owner != collections.TypedStorageOwnerColumnPart {
					return roaringCountDistinctPlan{}, false
				}

				var spec roaringDistinctColSpec
				spec.colSlot = slot
				spec.aggIdxs = []int{i}

				switch {
				case isRoaringAnyIntType(f.ValueType):
					spec.kind = roaringDistinctColInt
					if f.ValueType != collections.ColumnStoreValueUint64 {
						spec.signBit = uint64(1) << 63
					}
					if isRoaringNarrowIntType(f.ValueType) {
						lo, hi := radixIntColumnBounds(f.ValueType)
						if hasFilter && cp.opts.NullSemantics == NullSemanticsSQL {
							lo, hi, _ = extractRoaringZoneIntBounds(zonePreds, cp.columnarFields[slot], lo, hi)
						}
						spec.hasStaticWindow = true
						if lo > hi {
							spec.staticWinLo = uint64(lo) ^ spec.signBit
							spec.staticWinWidth = 0
						} else {
							loU := uint64(lo) ^ spec.signBit
							hiU := uint64(hi) ^ spec.signBit
							spec.staticWinLo = loU
							spec.staticWinWidth = hiU - loU
						}
					} else if f.ValueType == collections.ColumnStoreValueInt64 && hasFilter && cp.opts.NullSemantics == NullSemanticsSQL {
						lo, hi, narrowed := extractRoaringZoneIntBounds(zonePreds, cp.columnarFields[slot], math.MinInt64, math.MaxInt64)
						if narrowed {
							if lo > hi {
								spec.hasStaticWindow = true
								spec.staticWinLo = uint64(lo) ^ spec.signBit
								spec.staticWinWidth = 0
							} else {
								loU := uint64(lo) ^ spec.signBit
								hiU := uint64(hi) ^ spec.signBit
								if hiU-loU <= roaringMaxDynamicIntSpan {
									spec.hasStaticWindow = true
									spec.staticWinLo = loU
									spec.staticWinWidth = hiU - loU
								}
							}
						}
					}
					if allowCB1B11 && !spec.hasStaticWindow {
						spec.kind = roaringDistinctColWideInt64
					}
				case f.ValueType == collections.ColumnStoreValueString:
					spec.kind = roaringDistinctColString
				default:
					return roaringCountDistinctPlan{}, false
				}

				distinctBySlot[slot] = len(plan.distinctCols)
				plan.distinctCols = append(plan.distinctCols, spec)
				continue
			}

			if !allowCB1B11 {
				return roaringCountDistinctPlan{}, false
			}
			if ts, tok := sc.matchStrOperand(ae); tok && (hasDistFilter || ts.mode != cb1b11TrimNone) {
				vSlot := addVCol(cb1b11VColSpec{
					kind:       cb1b11VColTrimString,
					trimSpec:   ts,
					filterCond: fCond,
				})
				plan.distinctCols = append(plan.distinctCols, roaringDistinctColSpec{
					colSlot: vSlot,
					aggIdxs: []int{i},
					kind:    roaringDistinctColString,
				})
				continue
			}
			if ie, iok := sc.compileIntExpr(ae, 0); iok {
				vSlot := addVCol(cb1b11VColSpec{
					kind:       cb1b11VColIntExpr,
					intExpr:    ie,
					filterCond: fCond,
				})
				spec := roaringDistinctColSpec{
					colSlot: vSlot,
					aggIdxs: []int{i},
					signBit: uint64(1) << 63,
				}
				if ie.allNull {
					spec.kind = roaringDistinctColInt
					spec.hasStaticWindow = true
					spec.staticWinLo = 0
					spec.staticWinWidth = 0
				} else {
					loU := uint64(ie.minVal) ^ spec.signBit
					hiU := uint64(ie.maxVal) ^ spec.signBit
					if hiU >= loU && hiU-loU <= roaringMaxDynamicIntSpan {
						spec.kind = roaringDistinctColInt
						spec.hasStaticWindow = true
						spec.staticWinLo = loU
						spec.staticWinWidth = hiU - loU
					} else {
						spec.kind = roaringDistinctColWideInt64
					}
				}
				plan.distinctCols = append(plan.distinctCols, spec)
				continue
			}
			return roaringCountDistinctPlan{}, false

		default:
			return roaringCountDistinctPlan{}, false
		}
	}

	if len(plan.distinctCols) == 0 {
		return roaringCountDistinctPlan{}, false
	}
	plan.virtualCols = virtualCols

	// Non-regression split boundary for plain single-column COUNT(DISTINCT):
	// When keys, filters, and aggs are plain ExprFieldRefs (!needsCB1B11),
	// keep arbitrary 64-bit int64 (ClickBench Q9/Q13/Q22 UserID) and single-string
	// COUNT(DISTINCT) on PairHashCountDistinct / DictKeyPartitionedCountDistinct.
	if len(plan.distinctCols) == 1 && !needsCB1B11 {
		d0 := &plan.distinctCols[0]
		if d0.kind != roaringDistinctColInt || !d0.hasStaticWindow {
			return roaringCountDistinctPlan{}, false
		}
	}

	// Under MaxScanDocs > 0, decline plans that can bail out mid-scan (speculative
	// dynamic-span 64-bit integer columns, uint64 filter/key/agg columns whose values
	// > math.MaxInt64 fail signed projected-column decoding, fallible float SUM/AVG
	// overflow/NaN guards, or non-SQL null semantics) so fallback never rescans rows
	// against the caller's scan-doc budget.
	if cp.opts.MaxScanDocs > 0 {
		if hasFloatSumAvg || hasUint64Col || cp.opts.NullSemantics != NullSemanticsSQL {
			return roaringCountDistinctPlan{}, false
		}
		for i := range plan.distinctCols {
			if plan.distinctCols[i].kind == roaringDistinctColInt && !plan.distinctCols[i].hasStaticWindow {
				return roaringCountDistinctPlan{}, false
			}
		}
	}

	return plan, true
}

// roaringDynamicIntAnchor coordinates a shared order-independent [winLo, winLo+winWidth]
// uint32 ordinal window across parallel Phase-1 workers for an unbounded 64-bit
// integer COUNT(DISTINCT) column.
type roaringDynamicIntAnchor struct {
	state    atomic.Uint32 // 0 = unset, 2 = ready
	mu       sync.Mutex
	winLo    uint64
	winWidth uint64
}

func (a *roaringDynamicIntAnchor) getOrInit(u0 uint64) (winLo, winWidth uint64) {
	if a.state.Load() == 2 {
		return a.winLo, a.winWidth
	}
	a.mu.Lock()
	if a.state.Load() != 2 {
		if u0 <= roaringMaxDynamicIntSpan {
			a.winLo = 0
			a.winWidth = u0 + roaringMaxDynamicIntSpan
		} else if u0 >= math.MaxUint64-roaringMaxDynamicIntSpan {
			a.winLo = u0 - roaringMaxDynamicIntSpan
			a.winWidth = math.MaxUint64 - a.winLo
		} else {
			a.winLo = u0 - roaringMaxDynamicIntSpan
			a.winWidth = 2 * roaringMaxDynamicIntSpan
		}
		a.state.Store(2)
	}
	lo, width := a.winLo, a.winWidth
	a.mu.Unlock()
	return lo, width
}

// roaringGlobalDictShard is one of 16 mutex-guarded open-addressed string -> uint32
// shards inside roaringGlobalDictUnifier.
type roaringGlobalDictShard struct {
	mu        sync.Mutex
	tags      []uint8
	slotIdx   []int32
	hashes    []uint64
	spans     []uint64 // low 32 = arena offset, high 32 = byte length
	ids       []uint32
	arena     []byte
	limit     int
	accounted int64
}

func (s *roaringGlobalDictShard) approxBytes() int64 {
	return int64(len(s.tags))*5 +
		int64(cap(s.hashes))*8 +
		int64(cap(s.spans))*8 +
		int64(cap(s.ids))*4 +
		int64(cap(s.arena))
}

func (s *roaringGlobalDictShard) projectedBytesAfterInsertLocked(addLen int) int64 {
	tagsLen := int64(len(s.tags))
	if len(s.hashes) >= s.limit {
		tagsLen = max(tagsLen*2, 64)
	}
	hashesCap := int64(cap(s.hashes))
	if len(s.hashes)+1 > cap(s.hashes) {
		hashesCap = max(hashesCap*2, max(int64(len(s.hashes)+1), 8))
	}
	spansCap := int64(cap(s.spans))
	if len(s.spans)+1 > cap(s.spans) {
		spansCap = max(spansCap*2, max(int64(len(s.spans)+1), 8))
	}
	idsCap := int64(cap(s.ids))
	if len(s.ids)+1 > cap(s.ids) {
		idsCap = max(idsCap*2, max(int64(len(s.ids)+1), 8))
	}
	arenaCap := int64(cap(s.arena))
	if addLen > 0 && len(s.arena)+addLen > cap(s.arena) {
		arenaCap = max(arenaCap*2, max(int64(len(s.arena)+addLen), 64))
	}
	return tagsLen*5 + hashesCap*8 + spansCap*8 + idsCap*4 + arenaCap
}

func (s *roaringGlobalDictShard) initLocked() {
	const initCap = 64
	s.tags = make([]uint8, initCap)
	s.slotIdx = make([]int32, initCap)
	s.limit = (initCap * 7) / 10
}

func (s *roaringGlobalDictShard) growLocked() {
	newCap := len(s.tags) * 2
	if newCap < 64 {
		newCap = 64
	}
	newTags := make([]uint8, newCap)
	newSlot := make([]int32, newCap)
	mask := uint64(newCap - 1)
	for i, h := range s.hashes {
		tag := bytesKeyTag(h)
		pos := h & mask
		for newTags[pos] != 0 {
			pos = (pos + 1) & mask
		}
		newTags[pos] = tag
		newSlot[pos] = int32(i)
	}
	s.tags = newTags
	s.slotIdx = newSlot
	s.limit = (newCap * 7) / 10
}

type roaringGlobalDictUnifier struct {
	nextID atomic.Uint64
	shards [roaringGlobalDictShardCount]roaringGlobalDictShard
}

func (u *roaringGlobalDictUnifier) resolveWithHash(
	b []byte,
	h uint64,
	usedMem, peakMem *atomic.Int64,
	maxMem int64,
) (id uint32, ok bool, err error) {
	sh := &u.shards[(h>>60)&roaringGlobalDictShardMask]
	tag := bytesKeyTag(h)
	blen := uint32(len(b))

	sh.mu.Lock()
	if len(sh.tags) == 0 {
		sh.initLocked()
		nb := sh.approxBytes()
		if !pairHashChargeMem(usedMem, peakMem, maxMem, nb) {
			sh.tags = nil
			sh.slotIdx = nil
			sh.limit = 0
			sh.mu.Unlock()
			return 0, false, ErrMemoryLimitExceeded
		}
		sh.accounted = nb
	}

	tags := sh.tags
	slotIdx := sh.slotIdx
	spans := sh.spans
	arena := sh.arena
	mask := uint64(len(tags) - 1)
	pos := h & mask
	for {
		tg := tags[pos]
		if tg == 0 {
			if uint64(len(b)) >= uint64(bytesKeyNullSentinel) || uint64(len(arena))+uint64(len(b)) > math.MaxUint32 {
				sh.mu.Unlock()
				return 0, false, nil
			}
			var reserved int64
			if proj := sh.projectedBytesAfterInsertLocked(len(b)); proj > sh.accounted {
				reserved = proj - sh.accounted
				if !pairHashChargeMem(usedMem, peakMem, maxMem, reserved) {
					sh.mu.Unlock()
					return 0, false, ErrMemoryLimitExceeded
				}
				sh.accounted = proj
			}
			rawID := u.nextID.Add(1) - 1
			if rawID >= uint64(roaringDictUnresolved) {
				if reserved > 0 && usedMem != nil {
					usedMem.Add(-reserved)
					sh.accounted -= reserved
				}
				sh.mu.Unlock()
				return 0, false, nil
			}
			if len(sh.hashes) >= sh.limit {
				sh.growLocked()
				tags = sh.tags
				slotIdx = sh.slotIdx
				mask = uint64(len(tags) - 1)
				pos = h & mask
				for tags[pos] != 0 {
					pos = (pos + 1) & mask
				}
			}
			idx := len(sh.hashes)
			tags[pos] = tag
			slotIdx[pos] = int32(idx)
			sh.hashes = append(sh.hashes, h)
			off := uint32(len(arena))
			sh.arena = append(arena, b...)
			sh.spans = append(spans, uint64(off)|(uint64(blen)<<32))
			uid := uint32(rawID)
			sh.ids = append(sh.ids, uid)
			actual := sh.approxBytes()
			if diff := actual - sh.accounted; diff != 0 {
				if usedMem != nil {
					cur := usedMem.Add(diff)
					if diff > 0 && peakMem != nil {
						updateAtomicMax(peakMem, cur)
					}
					if maxMem > 0 && cur > maxMem {
						sh.accounted = actual
						sh.mu.Unlock()
						return 0, false, ErrMemoryLimitExceeded
					}
				}
				sh.accounted = actual
			}
			sh.mu.Unlock()
			return uid, true, nil
		}
		if tg == tag {
			idx := int(slotIdx[pos])
			sp := spans[idx]
			if uint32(sp>>32) == blen {
				off := uint32(sp)
				if fastBytesEqualSameLen(arena[off:off+blen], b) {
					uid := sh.ids[idx]
					sh.mu.Unlock()
					return uid, true, nil
				}
			}
		}
		pos = (pos + 1) & mask
	}
}

func (u *roaringGlobalDictUnifier) releaseAll(usedMem *atomic.Int64) {
	for i := range u.shards {
		sh := &u.shards[i]
		if sh.accounted > 0 && usedMem != nil {
			usedMem.Add(-sh.accounted)
			sh.accounted = 0
		}
		sh.tags = nil
		sh.slotIdx = nil
		sh.hashes = nil
		sh.spans = nil
		sh.ids = nil
		sh.arena = nil
	}
}

// roaringPartDictCache caches a per-part localCode -> globalID []uint32 LUT
// across all zero-copy granules of the same part on a worker.
type roaringPartDictCache struct {
	valid     bool
	allReady  bool
	gen       uint64
	partID    uint64
	partIdx   int
	dictLen   int
	lut       []uint32
	accounted int64
}

func (c *roaringPartDictCache) preparePart(
	batch *collections.ProjectedColumnBatch,
	col *collections.ProjectedColumnSlice,
	dictLen int,
	eagerResolve bool,
	unifier *roaringGlobalDictUnifier,
	usedMem, peakMem *atomic.Int64,
	maxMem int64,
) (ok bool, err error) {
	canCache := batch.Generation != 0 || batch.PartID != 0
	samePart := c.valid && canCache &&
		c.gen == batch.Generation &&
		c.partID == batch.PartID &&
		c.partIdx == batch.PartIdx &&
		c.dictLen == dictLen

	if !samePart {
		if cap(c.lut) < dictLen {
			newCap := max(dictLen, cap(c.lut)*2)
			needBytes := int64(newCap) * 4
			delta := needBytes - c.accounted
			if delta > 0 && !pairHashChargeMem(usedMem, peakMem, maxMem, delta) {
				return false, ErrMemoryLimitExceeded
			}
			c.lut = make([]uint32, dictLen, newCap)
			c.accounted = int64(cap(c.lut)) * 4
		} else {
			c.lut = c.lut[:dictLen]
		}
		for i := range c.lut {
			c.lut[i] = roaringDictUnresolved
		}
		c.valid = canCache
		c.allReady = false
		c.gen = batch.Generation
		c.partID = batch.PartID
		c.partIdx = batch.PartIdx
		c.dictLen = dictLen
	}

	if eagerResolve && !c.allReady {
		preHashes := col.DictHashes
		hasPreHashes := len(preHashes) >= dictLen
		lut := c.lut
		for ci := 0; ci < dictLen; ci++ {
			if lut[ci] != roaringDictUnresolved {
				continue
			}
			b := dictColumnBytesAt(col, ci)
			var h uint64
			if hasPreHashes {
				h = preHashes[ci]
			} else {
				h = xxh3.Hash(b)
			}
			gid, fits, rerr := unifier.resolveWithHash(b, h, usedMem, peakMem, maxMem)
			if rerr != nil || !fits {
				return fits, rerr
			}
			lut[ci] = gid
		}
		c.allReady = true
	}
	return true, nil
}

func (c *roaringPartDictCache) resolveCode(
	col *collections.ProjectedColumnSlice,
	code int,
	unifier *roaringGlobalDictUnifier,
	usedMem, peakMem *atomic.Int64,
	maxMem int64,
) (uint32, bool, error) {
	if gid := c.lut[code]; gid != roaringDictUnresolved {
		return gid, true, nil
	}
	b := dictColumnBytesAt(col, code)
	var h uint64
	if code < len(col.DictHashes) {
		h = col.DictHashes[code]
	} else {
		h = xxh3.Hash(b)
	}
	gid, fits, err := unifier.resolveWithHash(b, h, usedMem, peakMem, maxMem)
	if err != nil || !fits {
		return 0, fits, err
	}
	c.lut[code] = gid
	return gid, true, nil
}

func (c *roaringPartDictCache) release(usedMem *atomic.Int64) {
	if c.accounted > 0 && usedMem != nil {
		usedMem.Add(-c.accounted)
		c.accounted = 0
	}
	c.lut = nil
	c.valid = false
	c.allReady = false
}

// roaringKeyCodeCache caches per-part dictionary key code -> worker localGID
// mappings across granules of the same part so single-string dictionary GROUP BY
// keys avoid per-row xxh3 hashing and byte comparisons.
type roaringKeyCodeCache struct {
	valid     bool
	gen       uint64
	partID    uint64
	partIdx   int
	dictLen   int
	codeToGID []int32
	accounted int64
}

func (c *roaringKeyCodeCache) preparePart(
	batch *collections.ProjectedColumnBatch,
	dictLen int,
	usedMem, peakMem *atomic.Int64,
	maxMem int64,
) error {
	canCache := batch.Generation != 0 || batch.PartID != 0
	if c.valid && canCache &&
		c.gen == batch.Generation &&
		c.partID == batch.PartID &&
		c.partIdx == batch.PartIdx &&
		c.dictLen == dictLen {
		return nil
	}
	if cap(c.codeToGID) < dictLen {
		newCap := max(dictLen, cap(c.codeToGID)*2)
		needBytes := int64(newCap) * 4
		delta := needBytes - c.accounted
		if delta > 0 && !pairHashChargeMem(usedMem, peakMem, maxMem, delta) {
			return ErrMemoryLimitExceeded
		}
		c.codeToGID = make([]int32, dictLen, newCap)
		c.accounted = int64(cap(c.codeToGID)) * 4
	} else {
		c.codeToGID = c.codeToGID[:dictLen]
	}
	for i := range c.codeToGID {
		c.codeToGID[i] = -1
	}
	c.valid = canCache
	c.gen = batch.Generation
	c.partID = batch.PartID
	c.partIdx = batch.PartIdx
	c.dictLen = dictLen
	return nil
}

func (c *roaringKeyCodeCache) release(usedMem *atomic.Int64) {
	if c.accounted > 0 && usedMem != nil {
		usedMem.Add(-c.accounted)
		c.accounted = 0
	}
	c.codeToGID = nil
	c.valid = false
}

// roaringColAccum is an adaptive per-(worker, group, distinctCol) distinct
// ordinal accumulator:
//   - 0..8 distinct ordinals stay inline in [8]uint32 with zero heap allocations.
//   - >8 distinct ordinals batch into buf (up to 2,048 ordinals) and bulk-flush
//     via ordinalset.FromSortedU32 + ordinalset.Or into an adaptive *ordinalset.Set
//     (KindSmallSorted <= 64, KindRoaring32 > 64), filtering repeats via O(1)
//     1-slot MRU and set.ContainsU32.
const roaringMidFoldThreshold = 16

type roaringColAccum struct {
	last       uint32
	hasLast    bool
	nInline    uint8
	midFlushes uint8
	inline     [roaringInlineDistinctCap]uint32
	buf        []uint32
	mid        *ordinalset.Set
	set        *ordinalset.Set
	wide       *roaringWideU64Set
	bufMem     int64
	midMem     int64
	setMem     int64
}

const roaringInlineWideU64Cap = roaringInlineDistinctCap / 2 // 4 inline uint64s

func (a *roaringColAccum) inlineU64At(k int) uint64 {
	return uint64(a.inline[2*k]) | (uint64(a.inline[2*k+1]) << 32)
}

func (a *roaringColAccum) setInlineU64At(k int, u uint64) {
	a.inline[2*k] = uint32(u)
	a.inline[2*k+1] = uint32(u >> 32)
}

func (a *roaringColAccum) addWideU64(u uint64, usedMem, peakMem *atomic.Int64, maxMem int64) error {
	if a.wide != nil {
		return a.wide.insertCharged(u, usedMem, peakMem, maxMem)
	}
	n := int(a.nInline)
	for i := 0; i < n; i++ {
		if a.inlineU64At(i) == u {
			return nil
		}
	}
	if n < roaringInlineWideU64Cap {
		a.setInlineU64At(n, u)
		a.nInline = uint8(n + 1)
		return nil
	}
	ws, err := newRoaringWideU64SetCharged(16, usedMem, peakMem, maxMem)
	if err != nil {
		return err
	}
	for i := 0; i < n; i++ {
		if ierr := ws.insertCharged(a.inlineU64At(i), usedMem, peakMem, maxMem); ierr != nil {
			ws.release(usedMem)
			return ierr
		}
	}
	if ierr := ws.insertCharged(u, usedMem, peakMem, maxMem); ierr != nil {
		ws.release(usedMem)
		return ierr
	}
	a.wide = ws
	a.nInline = 0
	return nil
}

func (a *roaringColAccum) countWideSingleAndRelease(usedMem *atomic.Int64) int64 {
	if a.wide == nil {
		c := int64(a.nInline)
		a.nInline = 0
		return c
	}
	c := int64(a.wide.count)
	a.releaseAll(usedMem)
	return c
}

func dedupSortedU32InPlace(vals []uint32) []uint32 {
	if len(vals) <= 1 {
		return vals
	}
	slices.Sort(vals)
	w := 1
	for i := 1; i < len(vals); i++ {
		if vals[i] != vals[i-1] {
			vals[w] = vals[i]
			w++
		}
	}
	return vals[:w]
}

func safeOrdinalSetOr(dst, a, b *ordinalset.Set) (out *ordinalset.Set, err error) {
	defer func() {
		if r := recover(); r != nil {
			if rerr, ok := r.(error); ok {
				err = rerr
			} else {
				panic(r)
			}
		}
	}()
	return ordinalset.Or(dst, a, b), nil
}

// buildSortedU32Charged reserves transient construction memory against maxMem
// before calling ordinalset.FromSortedU32 and reconciles usedMem to s.MemBytes().
func buildSortedU32Charged(
	unique []uint32,
	usedMem, peakMem *atomic.Int64,
	maxMem int64,
) (*ordinalset.Set, int64, error) {
	estBytes := int64(len(unique))*8 + 64
	if !pairHashChargeMem(usedMem, peakMem, maxMem, estBytes) {
		return nil, 0, ErrMemoryLimitExceeded
	}
	s, err := ordinalset.FromSortedU32(unique)
	if err != nil {
		if usedMem != nil {
			usedMem.Add(-estBytes)
		}
		if errors.Is(err, ordinalset.ErrOrdinalSetMemoryLimit) {
			return nil, 0, ErrMemoryLimitExceeded
		}
		return nil, 0, err
	}
	actual := int64(s.MemBytes())
	if actual > estBytes {
		if !pairHashChargeMem(usedMem, peakMem, maxMem, actual-estBytes) {
			ordinalset.ReleaseSet(s)
			if usedMem != nil {
				usedMem.Add(-estBytes)
			}
			return nil, 0, ErrMemoryLimitExceeded
		}
	} else if actual < estBytes && usedMem != nil {
		usedMem.Add(actual - estBytes)
	}
	return s, actual, nil
}

// unionSetsChargedTake reserves transient output bitmap memory while both
// already-charged inputs remain live, takes ownership of lhs and rhs (releasing
// both on all paths), and reconciles usedMem to merged.MemBytes().
func unionSetsChargedTake(
	lhs *ordinalset.Set,
	lhsMem int64,
	rhs *ordinalset.Set,
	rhsMem int64,
	usedMem, peakMem *atomic.Int64,
	maxMem int64,
) (*ordinalset.Set, int64, error) {
	estOut := max(lhsMem+rhsMem, 64)
	if !pairHashChargeMem(usedMem, peakMem, maxMem, estOut) {
		ordinalset.ReleaseSet(lhs)
		ordinalset.ReleaseSet(rhs)
		if usedMem != nil && lhsMem+rhsMem > 0 {
			usedMem.Add(-(lhsMem + rhsMem))
		}
		return nil, 0, ErrMemoryLimitExceeded
	}
	merged, oerr := safeOrdinalSetOr(nil, lhs, rhs)
	ordinalset.ReleaseSet(lhs)
	ordinalset.ReleaseSet(rhs)
	priorCharged := lhsMem + rhsMem + estOut
	if oerr != nil {
		if usedMem != nil {
			usedMem.Add(-priorCharged)
		}
		if errors.Is(oerr, ordinalset.ErrOrdinalSetMemoryLimit) {
			return nil, 0, ErrMemoryLimitExceeded
		}
		return nil, 0, oerr
	}
	newMem := int64(merged.MemBytes())
	if newMem > priorCharged {
		if !pairHashChargeMem(usedMem, peakMem, maxMem, newMem-priorCharged) {
			ordinalset.ReleaseSet(merged)
			if usedMem != nil {
				usedMem.Add(-priorCharged)
			}
			return nil, 0, ErrMemoryLimitExceeded
		}
	} else if newMem < priorCharged && usedMem != nil {
		usedMem.Add(newMem - priorCharged)
	}
	return merged, newMem, nil
}

func (a *roaringColAccum) add(ord uint32, usedMem, peakMem *atomic.Int64, maxMem int64) error {
	if a.hasLast && a.last == ord {
		return nil
	}
	a.last = ord
	a.hasLast = true

	if a.set == nil && a.mid == nil && a.buf == nil {
		n := int(a.nInline)
		for i := 0; i < n; i++ {
			if a.inline[i] == ord {
				return nil
			}
		}
		if n < roaringInlineDistinctCap {
			a.inline[n] = ord
			a.nInline = uint8(n + 1)
			return nil
		}
		const initBufCap = 32
		const initBufBytes = int64(initBufCap * 4)
		if !pairHashChargeMem(usedMem, peakMem, maxMem, initBufBytes) {
			return ErrMemoryLimitExceeded
		}
		a.buf = make([]uint32, roaringInlineDistinctCap+1, initBufCap)
		copy(a.buf, a.inline[:roaringInlineDistinctCap])
		a.buf[roaringInlineDistinctCap] = ord
		a.bufMem = initBufBytes
		a.nInline = 0
		return nil
	}

	if (a.set != nil && a.set.ContainsU32(ord)) || (a.mid != nil && a.mid.ContainsU32(ord)) {
		return nil
	}

	if len(a.buf) == cap(a.buf) {
		if cap(a.buf) >= roaringAccumFlushCap {
			if err := a.flushBuf(usedMem, peakMem, maxMem); err != nil {
				return err
			}
		} else {
			newCap := max(cap(a.buf)*2, 32)
			if newCap > roaringAccumFlushCap {
				newCap = roaringAccumFlushCap
			}
			newBytes := int64(newCap) * 4
			delta := newBytes - a.bufMem
			if delta > 0 && !pairHashChargeMem(usedMem, peakMem, maxMem, delta) {
				return ErrMemoryLimitExceeded
			}
			grown := make([]uint32, len(a.buf), newCap)
			copy(grown, a.buf)
			a.buf = grown
			a.bufMem = newBytes
		}
	}
	a.buf = append(a.buf, ord)
	if len(a.buf) >= roaringAccumFlushCap {
		return a.flushBuf(usedMem, peakMem, maxMem)
	}
	return nil
}

func (a *roaringColAccum) foldMidIntoSet(usedMem, peakMem *atomic.Int64, maxMem int64) error {
	if a.mid == nil {
		return nil
	}
	if a.set == nil {
		a.set = a.mid
		a.setMem = a.midMem
		a.mid = nil
		a.midMem = 0
		a.midFlushes = 0
		return nil
	}
	lhs, lhsMem := a.set, a.setMem
	rhs, rhsMem := a.mid, a.midMem
	a.set, a.setMem = nil, 0
	a.mid, a.midMem, a.midFlushes = nil, 0, 0
	merged, mMem, err := unionSetsChargedTake(lhs, lhsMem, rhs, rhsMem, usedMem, peakMem, maxMem)
	if err != nil {
		return err
	}
	a.set = merged
	a.setMem = mMem
	return nil
}

func (a *roaringColAccum) flushBuf(usedMem, peakMem *atomic.Int64, maxMem int64) error {
	if len(a.buf) == 0 {
		return nil
	}
	unique := dedupSortedU32InPlace(a.buf)
	a.buf = a.buf[:0]
	batchSet, batchMem, err := buildSortedU32Charged(unique, usedMem, peakMem, maxMem)
	if err != nil {
		return err
	}
	if a.set == nil && a.mid == nil {
		a.set = batchSet
		a.setMem = batchMem
		return nil
	}
	if a.mid == nil {
		a.mid = batchSet
		a.midMem = batchMem
		a.midFlushes = 1
		return nil
	}
	lhs, lhsMem := a.mid, a.midMem
	a.mid, a.midMem = nil, 0
	mergedMid, midMem, err := unionSetsChargedTake(lhs, lhsMem, batchSet, batchMem, usedMem, peakMem, maxMem)
	if err != nil {
		return err
	}
	a.mid = mergedMid
	a.midMem = midMem
	a.midFlushes++
	if a.midFlushes >= roaringMidFoldThreshold {
		return a.foldMidIntoSet(usedMem, peakMem, maxMem)
	}
	return nil
}

func (a *roaringColAccum) dropBuf(usedMem *atomic.Int64) {
	if a.bufMem > 0 && usedMem != nil {
		usedMem.Add(-a.bufMem)
		a.bufMem = 0
	}
	a.buf = nil
}

func (a *roaringColAccum) releaseAll(usedMem *atomic.Int64) {
	a.dropBuf(usedMem)
	if a.mid != nil {
		ordinalset.ReleaseSet(a.mid)
		a.mid = nil
	}
	if a.midMem > 0 && usedMem != nil {
		usedMem.Add(-a.midMem)
		a.midMem = 0
	}
	a.midFlushes = 0
	if a.set != nil {
		ordinalset.ReleaseSet(a.set)
		a.set = nil
	}
	if a.setMem > 0 && usedMem != nil {
		usedMem.Add(-a.setMem)
		a.setMem = 0
	}
	if a.wide != nil {
		a.wide.release(usedMem)
		a.wide = nil
	}
	a.nInline = 0
	a.hasLast = false
}

func (a *roaringColAccum) countSingleAndRelease(usedMem, peakMem *atomic.Int64, maxMem int64) (int64, error) {
	if a.set == nil && a.mid == nil {
		if len(a.buf) == 0 {
			c := int64(a.nInline)
			a.nInline = 0
			return c, nil
		}
		unique := dedupSortedU32InPlace(a.buf)
		c := int64(len(unique))
		a.dropBuf(usedMem)
		return c, nil
	}
	if len(a.buf) > 0 {
		if err := a.flushBuf(usedMem, peakMem, maxMem); err != nil {
			a.releaseAll(usedMem)
			return 0, err
		}
	}
	if a.mid != nil {
		if err := a.foldMidIntoSet(usedMem, peakMem, maxMem); err != nil {
			a.releaseAll(usedMem)
			return 0, err
		}
	}
	c := int64(a.set.Count())
	a.releaseAll(usedMem)
	return c, nil
}

func (a *roaringColAccum) materializeSet(usedMem, peakMem *atomic.Int64, maxMem int64) (*ordinalset.Set, error) {
	if a.set == nil && a.mid == nil && len(a.buf) == 0 {
		if a.nInline == 0 {
			return nil, nil
		}
		var tmp [roaringInlineDistinctCap]uint32
		n := int(a.nInline)
		copy(tmp[:n], a.inline[:n])
		unique := dedupSortedU32InPlace(tmp[:n])
		s, sm, err := buildSortedU32Charged(unique, usedMem, peakMem, maxMem)
		if err != nil {
			return nil, err
		}
		a.set = s
		a.setMem = sm
		a.nInline = 0
		return a.set, nil
	}
	if len(a.buf) > 0 {
		if err := a.flushBuf(usedMem, peakMem, maxMem); err != nil {
			return nil, err
		}
	}
	if a.mid != nil {
		if err := a.foldMidIntoSet(usedMem, peakMem, maxMem); err != nil {
			return nil, err
		}
	}
	a.dropBuf(usedMem)
	return a.set, nil
}

const roaringColAccumSize = int64(unsafe.Sizeof(roaringColAccum{}))

func classifyRoaringBatchSchema(
	batch *collections.ProjectedColumnBatch,
	p roaringCountDistinctPlan,
	sem NullSemantics,
) (keyKinds []collections.ProjectedColumnKind, sibKinds []siblingAggKind, int64SingleMode bool, ok bool) {
	n := batch.Rows
	for _, dc := range p.distinctCols {
		if dc.colSlot >= len(batch.Columns) {
			return nil, nil, false, false
		}
		vc := &batch.Columns[dc.colSlot]
		switch dc.kind {
		case roaringDistinctColInt, roaringDistinctColWideInt64:
			if vc.Kind != collections.ProjectedColumnInt64 || len(vc.Int64s) != n {
				return nil, nil, false, false
			}
		case roaringDistinctColString:
			if vc.Kind != collections.ProjectedColumnString {
				return nil, nil, false, false
			}
			if vc.DictBytes != nil || len(vc.DictOffsets) > 1 || vc.Dict != nil {
				if len(vc.DictCodes) != n && len(vc.DictCodesU32) != n {
					return nil, nil, false, false
				}
			} else if len(vc.Strings) != n {
				return nil, nil, false, false
			}
		default:
			return nil, nil, false, false
		}
	}

	keyKinds = make([]collections.ProjectedColumnKind, len(p.keySlots))
	for ki, slot := range p.keySlots {
		if slot >= len(batch.Columns) {
			return nil, nil, false, false
		}
		kc := &batch.Columns[slot]
		if kc.Missing != nil && sem != NullSemanticsSQL {
			return nil, nil, false, false
		}
		switch kc.Kind {
		case collections.ProjectedColumnInt64:
			if len(kc.Int64s) != n {
				return nil, nil, false, false
			}
		case collections.ProjectedColumnString:
			if kc.DictBytes != nil || len(kc.DictOffsets) > 1 || kc.Dict != nil {
				if len(kc.DictCodes) != n && len(kc.DictCodesU32) != n {
					return nil, nil, false, false
				}
			} else if len(kc.Strings) != n {
				return nil, nil, false, false
			}
		case collections.ProjectedColumnBool:
			if len(kc.Bools) != n {
				return nil, nil, false, false
			}
		default:
			return nil, nil, false, false
		}
		keyKinds[ki] = kc.Kind
	}

	sibKinds = make([]siblingAggKind, len(p.siblingAggs))
	for si, sp := range p.siblingAggs {
		if sp.op == AggCountStar {
			sibKinds[si] = sibKindCountOnly
			continue
		}
		if sp.colSlot >= len(batch.Columns) {
			return nil, nil, false, false
		}
		sc := &batch.Columns[sp.colSlot]
		if sp.op == AggCount {
			sibKinds[si] = sibKindCountOnly
			continue
		}
		if sp.castMode != cb1b14AggCastIdentity {
			if sc.Kind != collections.ProjectedColumnInt64 || len(sc.Int64s) != n {
				return nil, nil, false, false
			}
			sibKinds[si] = sibKindFloat64
			continue
		}
		switch sc.Kind {
		case collections.ProjectedColumnInt64:
			if len(sc.Int64s) != n {
				return nil, nil, false, false
			}
			sibKinds[si] = sibKindInt64
		case collections.ProjectedColumnFloat64:
			if len(sc.Float64s) != n {
				return nil, nil, false, false
			}
			sibKinds[si] = sibKindFloat64
		case collections.ProjectedColumnString:
			if sp.op != AggMin && sp.op != AggMax {
				return nil, nil, false, false
			}
			if sc.DictBytes != nil || len(sc.DictOffsets) > 1 || sc.Dict != nil {
				if len(sc.DictCodes) != n && len(sc.DictCodesU32) != n {
					return nil, nil, false, false
				}
			} else if len(sc.Strings) != n {
				return nil, nil, false, false
			}
			sibKinds[si] = sibKindString
		default:
			return nil, nil, false, false
		}
	}

	int64SingleMode = len(p.keySlots) == 1 && keyKinds[0] == collections.ProjectedColumnInt64
	return keyKinds, sibKinds, int64SingleMode, true
}

func validateRoaringBatchSchema(
	batch *collections.ProjectedColumnBatch,
	p roaringCountDistinctPlan,
	keyKinds []collections.ProjectedColumnKind,
	sibKinds []siblingAggKind,
	sem NullSemantics,
) bool {
	n := batch.Rows
	for _, dc := range p.distinctCols {
		if dc.colSlot >= len(batch.Columns) {
			return false
		}
		vc := &batch.Columns[dc.colSlot]
		switch dc.kind {
		case roaringDistinctColInt, roaringDistinctColWideInt64:
			if vc.Kind != collections.ProjectedColumnInt64 || len(vc.Int64s) != n {
				return false
			}
		case roaringDistinctColString:
			if vc.Kind != collections.ProjectedColumnString {
				return false
			}
			if vc.DictBytes != nil || len(vc.DictOffsets) > 1 || vc.Dict != nil {
				if len(vc.DictCodes) != n && len(vc.DictCodesU32) != n {
					return false
				}
			} else if len(vc.Strings) != n {
				return false
			}
		default:
			return false
		}
	}
	for ki, slot := range p.keySlots {
		if slot >= len(batch.Columns) {
			return false
		}
		kc := &batch.Columns[slot]
		if kc.Kind != keyKinds[ki] || (kc.Missing != nil && sem != NullSemanticsSQL) {
			return false
		}
		switch kc.Kind {
		case collections.ProjectedColumnInt64:
			if len(kc.Int64s) != n {
				return false
			}
		case collections.ProjectedColumnString:
			if kc.DictBytes != nil || len(kc.DictOffsets) > 1 || kc.Dict != nil {
				if len(kc.DictCodes) != n && len(kc.DictCodesU32) != n {
					return false
				}
			} else if len(kc.Strings) != n {
				return false
			}
		case collections.ProjectedColumnBool:
			if len(kc.Bools) != n {
				return false
			}
		default:
			return false
		}
	}
	for si, sp := range p.siblingAggs {
		if sp.op == AggCountStar {
			continue
		}
		if sp.colSlot >= len(batch.Columns) {
			return false
		}
		sc := &batch.Columns[sp.colSlot]
		switch sibKinds[si] {
		case sibKindCountOnly:
		case sibKindInt64:
			if sc.Kind != collections.ProjectedColumnInt64 || len(sc.Int64s) != n {
				return false
			}
		case sibKindFloat64:
			if sp.castMode != cb1b14AggCastIdentity {
				if sc.Kind != collections.ProjectedColumnInt64 || len(sc.Int64s) != n {
					return false
				}
			} else if sc.Kind != collections.ProjectedColumnFloat64 || len(sc.Float64s) != n {
				return false
			}
		case sibKindString:
			if sc.Kind != collections.ProjectedColumnString {
				return false
			}
			if sc.DictBytes != nil || len(sc.DictOffsets) > 1 || sc.Dict != nil {
				if len(sc.DictCodes) != n && len(sc.DictCodesU32) != n {
					return false
				}
			} else if len(sc.Strings) != n {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func computeRoaringFilterOnlyColumns(
	cp *CompiledPlan,
	p roaringCountDistinctPlan,
	fastFilter []columnarFastPred,
	zonePreds []collections.ColumnZonePredicate,
) []bool {
	if len(fastFilter) == 0 || len(zonePreds) == 0 {
		return nil
	}
	nonFilterSlots := make(map[int]bool, len(cp.columnarFields))
	for _, re := range p.residualExprs {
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
	for _, ks := range p.keySlots {
		if ks < len(cp.columnarFields) {
			nonFilterSlots[ks] = true
		}
	}
	for _, dc := range p.distinctCols {
		if dc.colSlot < len(cp.columnarFields) {
			nonFilterSlots[dc.colSlot] = true
		}
	}
	for _, sa := range p.siblingAggs {
		if sa.colSlot >= 0 && sa.colSlot < len(cp.columnarFields) {
			nonFilterSlots[sa.colSlot] = true
		}
	}
	return computeColumnarFilterOnlyColumns(
		cp.col.MetaView(),
		cp.projectedFields,
		cp.columnarFields,
		fastFilter,
		zonePreds,
		cp.opts.NullSemantics,
		nonFilterSlots,
	)
}

func (cp *CompiledPlan) tryExecColumnarRoaringCountDistinct(
	ctx context.Context,
	workers int,
	maxMem int64,
	maxScan int64,
	scanCountOut *atomic.Int64,
	stats *ExecutionStats,
) ([]Row, bool, error) {
	plan, ok := cp.compileRoaringCountDistinctPlan()
	if !ok {
		return nil, false, nil
	}
	return cp.execColumnarRoaringCountDistinct(ctx, plan, workers, maxMem, maxScan, scanCountOut, stats)
}

func (cp *CompiledPlan) execColumnarRoaringCountDistinct(
	ctx context.Context,
	p roaringCountDistinctPlan,
	workers int,
	maxMem int64,
	maxScan int64,
	scanCountOut *atomic.Int64,
	stats *ExecutionStats,
) ([]Row, bool, error) {
	if workers < 1 {
		workers = 1
	}
	phase1Workers := phase1ScatterWorkers(workers)
	sem := cp.opts.NullSemantics
	numKeys := len(p.keySlots)
	numDist := len(p.distinctCols)
	numSib := len(p.siblingAggs)

	zonePreds := p.zonePreds
	fastFilter := p.fastFilter
	hasFastFilter := p.hasFilter
	var dictReqs map[string]collections.ProjectedDictRequirement
	if hasFastFilter || len(p.residualExprs) > 0 {
		dictReqs = cp.computeGroupByDictRequirements(fastFilter, p.residualExprs, false)
		zonePreds, dictReqs = stripLightDictZonePreds(zonePreds, dictReqs, maxScan)
		if hasFastFilter {
			bindColumnarFastPredsToZone(fastFilter, cp.columnarFields, zonePreds)
		}
	}

	var localScanCount atomic.Int64
	scanCount := scanCountOut
	if scanCount == nil {
		scanCount = &localScanCount
	}
	var (
		usedMem          atomic.Int64
		peakMem          atomic.Int64
		fallbackHit      atomic.Bool
		guardrailBailout atomic.Bool
		schemaReady      atomic.Bool
		schemaMu         sync.Mutex

		lockedKeyKinds  []collections.ProjectedColumnKind
		lockedSibKinds  []siblingAggKind
		int64SingleMode bool
	)

	dynAnchors := make([]roaringDynamicIntAnchor, numDist)
	globalDicts := make([]roaringGlobalDictUnifier, numDist)
	defer func() {
		for i := range globalDicts {
			globalDicts[i].releaseAll(&usedMem)
		}
	}()

	const nullIntLocalRef = int32(-1)

	type roaringWorkerState struct {
		// Mode 0 (numKeys == 0): 1 implicit global group (gid 0).
		hasGlobalRows  bool
		globalSibAggs  []typedAggAccum
		globalSibMem   int64
		globalStrArena []byte

		// Mode 1 (numKeys == 1 && keyKind == ProjectedColumnInt64):
		intTable         *int64TypedGroupTable
		intTableBytes    int64
		hasNullIntKey    bool
		nullIntAccums    []roaringColAccum
		nullIntAccumsMem int64
		nullIntSibAggs   []typedAggAccum
		nullIntStrArena  []byte

		// Mode 2/3 (string or multi-column group key):
		keys             *bytesKeyTypedGroupTable
		keysBytes        int64
		keyCodeCache     roaringKeyCodeCache
		multiKeyBuf      []byte
		multiKeyBufBytes int64

		// Flat per-group distinct accumulators: group gid owns colAccums[gid*numDist : (gid+1)*numDist].
		colAccums     []roaringColAccum
		colAccumsMem  int64
		partDictCache []roaringPartDictCache

		// Per-column observed dynamic integer offset bounds [minOff, maxOff] for Guardrail 1.
		dynHasObs []bool
		dynMinOff []uint64
		dynMaxOff []uint64

		selRows []int
	}

	workerVCols := make([]cb1b11VColWorkerState, phase1Workers)
	defer func() {
		for i := range workerVCols {
			workerVCols[i].release(&usedMem)
		}
	}()

	workerStates := make([]*roaringWorkerState, phase1Workers)
	releaseWorker := func(ws *roaringWorkerState) {
		if ws == nil {
			return
		}
		for i := range ws.colAccums {
			ws.colAccums[i].releaseAll(&usedMem)
		}
		ws.colAccums = nil
		if ws.colAccumsMem > 0 {
			usedMem.Add(-ws.colAccumsMem)
			ws.colAccumsMem = 0
		}
		for i := range ws.nullIntAccums {
			ws.nullIntAccums[i].releaseAll(&usedMem)
		}
		ws.nullIntAccums = nil
		if ws.nullIntAccumsMem > 0 {
			usedMem.Add(-ws.nullIntAccumsMem)
			ws.nullIntAccumsMem = 0
		}
		if ws.globalSibMem > 0 {
			usedMem.Add(-ws.globalSibMem)
			ws.globalSibMem = 0
		}
		for i := range ws.partDictCache {
			ws.partDictCache[i].release(&usedMem)
		}
		ws.keyCodeCache.release(&usedMem)
		if ws.intTable != nil {
			if ws.intTableBytes > 0 {
				usedMem.Add(-ws.intTableBytes)
				ws.intTableBytes = 0
			}
			if strCap := int64(cap(ws.intTable.strArena)); strCap > 0 {
				usedMem.Add(-strCap)
			}
			releaseInt64TypedGroupTable(ws.intTable)
			ws.intTable = nil
		}
		if strCap := int64(cap(ws.nullIntStrArena)); strCap > 0 {
			usedMem.Add(-strCap)
			ws.nullIntStrArena = nil
		}
		if strCap := int64(cap(ws.globalStrArena)); strCap > 0 {
			usedMem.Add(-strCap)
			ws.globalStrArena = nil
		}
		if ws.keys != nil {
			if ws.keysBytes > 0 {
				usedMem.Add(-ws.keysBytes)
				ws.keysBytes = 0
			}
			if strCap := int64(cap(ws.keys.aggStrArena)); strCap > 0 {
				usedMem.Add(-strCap)
			}
			releaseBytesKeyTypedGroupTable(ws.keys)
			ws.keys = nil
		}
		if ws.multiKeyBufBytes > 0 {
			usedMem.Add(-ws.multiKeyBufBytes)
			ws.multiKeyBufBytes = 0
			ws.multiKeyBuf = nil
		}
		if ws.selRows != nil {
			releaseSelRowsSlab(ws.selRows)
			ws.selRows = nil
		}
	}
	defer func() {
		for i, ws := range workerStates {
			releaseWorker(ws)
			workerStates[i] = nil
		}
	}()

	ensureGroupAccums := func(ws *roaringWorkerState, gid int) error {
		need := (gid + 1) * numDist
		if need <= len(ws.colAccums) {
			return nil
		}
		if need <= cap(ws.colAccums) {
			ws.colAccums = ws.colAccums[:need]
			return nil
		}
		newCap := max(cap(ws.colAccums)*2, 64*numDist)
		if newCap < need {
			newCap = need
		}
		if maxMem > 0 {
			avail := maxMem - usedMem.Load() + ws.colAccumsMem
			if maxFit := int(avail / roaringColAccumSize); newCap > need && maxFit >= need && maxFit < newCap {
				newCap = maxFit
			}
		}
		newBytes := int64(newCap) * roaringColAccumSize
		delta := newBytes - ws.colAccumsMem
		if delta > 0 && !pairHashChargeMem(&usedMem, &peakMem, maxMem, delta) {
			return ErrMemoryLimitExceeded
		}
		grown := make([]roaringColAccum, need, newCap)
		copy(grown, ws.colAccums)
		ws.colAccums = grown
		ws.colAccumsMem = newBytes
		return nil
	}

	var filterOnlyCols []bool
	if hasFastFilter && len(zonePreds) > 0 {
		filterOnlyCols = computeRoaringFilterOnlyColumns(cp, p, fastFilter, zonePreds)
	}
	var preFilter *columnarPreFilterSpec
	if hasFastFilter {
		preFilter = buildColumnarPreFilterSpec(cp.columnarFields, cp.filterExpr, fastFilter, sem, phase1Workers, false)
		preFilter.setMemoryBudget(&usedMem, maxMem)
		defer preFilter.release()
	}
	var (
		workerPartLUTs []columnarPartLUTCache
		workerSelRows  [][]int
		selRowsBudget  int64
	)
	tinyBudget := maxMem > 0 && maxMem < 1<<20
	if maxMem > 0 {
		selRowsBudget = max(maxMem/int64(phase1Workers*8), 4096)
	}
	if hasFastFilter {
		workerPartLUTs = make([]columnarPartLUTCache, phase1Workers)
		for i := range workerPartLUTs {
			workerPartLUTs[i].setMemoryBudget(&usedMem, maxMem)
		}
		defer func() {
			for i := range workerPartLUTs {
				workerPartLUTs[i].release()
			}
		}()
		workerSelRows = make([][]int, phase1Workers)
		defer func() {
			for i := range workerSelRows {
				if workerSelRows[i] != nil {
					releaseSelRowsSlab(workerSelRows[i])
					workerSelRows[i] = nil
				}
			}
		}()
	}

	wantHashes := len(p.keySlots) == 1 && p.keySlots[0] < len(cp.columnarFields) && isColumnarStringField(cp.col.MetaView(), cp.projectedFields, cp.columnarFields, p.keySlots[0])
	if !wantHashes {
		for _, dc := range p.distinctCols {
			if dc.kind == roaringDistinctColString {
				wantHashes = true
				break
			}
		}
	}
	usePreFilterGranule := preFilter != nil
	useZeroCopyGranules := preFilter == nil
	scanOpts := collections.ColumnarBatchScanOptions{
		EnforceRLS:                    true,
		Workers:                       phase1Workers,
		ZonePredicates:                zonePreds,
		FilterOnlyColumns:             filterOnlyCols,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
		PopulateDictHashes:            wantPopulateDictHashes(wantHashes && len(dictReqs) == 0),
		DictRequirements:              dictReqs,
		AcceptDictCodesU32:            wantAcceptDictCodesU32(),
		ZeroCopyGranules:              useZeroCopyGranules,
		PreFilterColumns:              preFilter.preFilterColumns(),
	}
	if usePreFilterGranule {
		scanOpts.PreFilterGranule = preFilter.makePreFilterGranuleFn(ctx, scanCount, maxScan, nil)
	}

	type batchDistinctReader struct {
		col       *collections.ProjectedColumnSlice
		nullable  bool
		isDictStr bool
		eagerLUT  []uint32
		codesU32  []uint32
		codesI64  []int64
		dictLen   int
		ints      []int64
		hasStatic bool
		winLo     uint64
		winWidth  uint64
		signBit   uint64
	}

	scanStats, err := cp.col.ScanProjectedColumnsParallel(ctx, cp.columnarFields, scanOpts, func(workerID int, batch *collections.ProjectedColumnBatch) error {
		if fallbackHit.Load() || guardrailBailout.Load() {
			return errUnnestEarlyStop
		}
		if workerID < 0 || workerID >= phase1Workers {
			return collections.ErrColumnQueryPlanUnsupported
		}
		if batch.Rows == 0 {
			return nil
		}

		if preFilter == nil {
			visCount := columnarBatchVisibleRows(batch)
			if n := scanCount.Add(visCount); maxScan > 0 && n > maxScan {
				return ErrScanLimitExceeded
			}
		}

		ws := workerStates[workerID]
		var (
			matched        []int
			batchHasFilter bool
		)
		if hasFastFilter && !allColumnarFastPredsAlwaysTrue(batch, fastFilter, sem) {
			batchHasFilter = true
			var selRows []int
			if ws != nil {
				if ws.selRows == nil && !tinyBudget {
					ws.selRows = acquireSelRowsSlab(selRowsBudget)
				}
				selRows = ws.selRows[:0]
			} else if workerSelRows != nil {
				if workerSelRows[workerID] == nil && !tinyBudget {
					workerSelRows[workerID] = acquireSelRowsSlab(selRowsBudget)
				}
				selRows = workerSelRows[workerID][:0]
			}
			var activeLUTs [][]uint8
			var activeOrder []int
			if cachedLUTs, cachedOrder, cached := preFilter.consumeCachedActiveLUTs(workerID, batch); cached {
				activeLUTs = cachedLUTs
				activeOrder = cachedOrder
			} else {
				luts, order, allTrue, impossible, ok := workerPartLUTs[workerID].evalActiveLUTs(batch, fastFilter, sem)
				if berr := workerPartLUTs[workerID].takeBudgetErr(); berr != nil {
					return berr
				}
				if !ok {
					fallbackHit.Store(true)
					return errUnnestEarlyStop
				}
				if impossible {
					return nil
				}
				if allTrue {
					batchHasFilter = false
				} else {
					activeLUTs = luts
					activeOrder = order
				}
			}
			if batchHasFilter {
				matched = evalColumnarDictFilterMaskWithLUTs(batch, fastFilter, activeLUTs, activeOrder, selRows)
				if ws != nil {
					ws.selRows = matched[:0]
				} else if workerSelRows != nil {
					workerSelRows[workerID] = matched[:0]
				}
			}
		}

		if len(p.residualConds) > 0 && (!batchHasFilter || len(matched) > 0) {
			if batchHasFilter {
				w := 0
				for _, r := range matched {
					keep := true
					for _, rc := range p.residualConds {
						tri, cerr := workerVCols[workerID].eval.evalCondTriRow(batch, rc, r, maxMem, &usedMem, &peakMem)
						if cerr != nil {
							return cerr
						}
						if tri != 1 {
							keep = false
							break
						}
					}
					if keep {
						matched[w] = r
						w++
					}
				}
				matched = matched[:w]
			} else {
				dst, serr := workerVCols[workerID].eval.ensureSelRows(batch.Rows, maxMem, &usedMem, &peakMem)
				if serr != nil {
					return serr
				}
				vis := batch.Visible
				for r := 0; r < batch.Rows; r++ {
					if vis != nil && !vis[r] {
						continue
					}
					keep := true
					for _, rc := range p.residualConds {
						tri, cerr := workerVCols[workerID].eval.evalCondTriRow(batch, rc, r, maxMem, &usedMem, &peakMem)
						if cerr != nil {
							return cerr
						}
						if tri != 1 {
							keep = false
							break
						}
					}
					if keep {
						dst = append(dst, r)
					}
				}
				matched = dst
				batchHasFilter = true
			}
		}

		var evalBatch collections.ProjectedColumnBatch
		if len(p.virtualCols) > 0 {
			vCols, verr := workerVCols[workerID].prepareBatch(
				batch, len(cp.columnarFields), p.virtualCols, batchHasFilter, matched, maxMem, &usedMem, &peakMem,
			)
			if verr != nil {
				return verr
			}
			evalBatch = *batch
			evalBatch.Columns = vCols
			batch = &evalBatch
		}

		if !schemaReady.Load() {
			schemaMu.Lock()
			if !schemaReady.Load() && !fallbackHit.Load() {
				kk, sk, singleI64, ok := classifyRoaringBatchSchema(batch, p, sem)
				if !ok {
					fallbackHit.Store(true)
					schemaMu.Unlock()
					return errUnnestEarlyStop
				}
				lockedKeyKinds = kk
				lockedSibKinds = sk
				int64SingleMode = singleI64
				schemaReady.Store(true)
			}
			schemaMu.Unlock()
			if fallbackHit.Load() {
				return errUnnestEarlyStop
			}
		}

		if !validateRoaringBatchSchema(batch, p, lockedKeyKinds, lockedSibKinds, sem) {
			fallbackHit.Store(true)
			return errUnnestEarlyStop
		}

		if batchHasFilter && len(matched) == 0 {
			return nil
		}

		if ws == nil {
			ws = &roaringWorkerState{
				partDictCache: make([]roaringPartDictCache, numDist),
				dynHasObs:     make([]bool, numDist),
				dynMinOff:     make([]uint64, numDist),
				dynMaxOff:     make([]uint64, numDist),
			}
			if matched != nil {
				ws.selRows = matched[:0]
				if workerSelRows != nil {
					workerSelRows[workerID] = nil
				}
			}
			workerStates[workerID] = ws

			switch {
			case numKeys == 0:
				if numSib > 0 {
					sibBytes := int64(numSib) * int64(unsafe.Sizeof(typedAggAccum{}))
					if !pairHashChargeMem(&usedMem, &peakMem, maxMem, sibBytes) {
						return ErrMemoryLimitExceeded
					}
					ws.globalSibAggs = make([]typedAggAccum, numSib)
					ws.globalSibMem = sibBytes
				}
				if err := ensureGroupAccums(ws, 0); err != nil {
					return err
				}
			case int64SingleMode:
				var tblBudget int64
				if maxMem > 0 {
					avail := maxMem - usedMem.Load()
					if avail < 1 {
						avail = 1
					}
					tblBudget = max(avail/int64(max(phase1Workers*4, 4)), 1)
				}
				ws.intTable = acquireInt64TypedGroupTable(64, numSib, tblBudget)
				ws.intTableBytes = ws.intTable.approxBytes()
				if !pairHashChargeMem(&usedMem, &peakMem, maxMem, ws.intTableBytes) {
					releaseInt64TypedGroupTable(ws.intTable)
					ws.intTable = nil
					ws.intTableBytes = 0
					return ErrMemoryLimitExceeded
				}
			default:
				var keyBudget int64
				if maxMem > 0 {
					avail := maxMem - usedMem.Load()
					if avail < 1 {
						avail = 1
					}
					keyBudget = max(avail/int64(max(phase1Workers*4, 4)), 1)
				}
				ws.keys = acquireBytesKeyTypedGroupTable(64, numSib, keyBudget)
				// Drop any retained pooled aggStrArena capacity so appendArenaStr
				// delta accounting always starts from cap == 0.
				ws.keys.aggStrArena = nil
				ws.keysBytes = ws.keys.approxBytes()
				if !pairHashChargeMem(&usedMem, &peakMem, maxMem, ws.keysBytes) {
					releaseBytesKeyTypedGroupTable(ws.keys)
					ws.keys = nil
					ws.keysBytes = 0
					return ErrMemoryLimitExceeded
				}
			}
		}

		survivingEst := batch.Rows
		if batchHasFilter {
			survivingEst = len(matched)
		}

		var readersStack [4]batchDistinctReader
		var readers []batchDistinctReader
		if numDist <= len(readersStack) {
			readers = readersStack[:numDist]
		} else {
			readers = make([]batchDistinctReader, numDist)
		}
		for di := range p.distinctCols {
			dc := &p.distinctCols[di]
			vc := &batch.Columns[dc.colSlot]
			rd := batchDistinctReader{
				col:      vc,
				nullable: vc.Valid != nil || vc.Missing != nil,
			}
			if dc.kind == roaringDistinctColWideInt64 {
				rd.ints = vc.Int64s
			} else if dc.kind == roaringDistinctColInt {
				rd.ints = vc.Int64s
				rd.signBit = dc.signBit
				if dc.hasStaticWindow {
					rd.hasStatic = true
					rd.winLo = dc.staticWinLo
					rd.winWidth = dc.staticWinWidth
				} else if dynAnchors[di].state.Load() == 2 {
					rd.hasStatic = true
					rd.winLo = dynAnchors[di].winLo
					rd.winWidth = dynAnchors[di].winWidth
				}
			} else if isDictStringColumn(vc, batch.Rows) {
				dLen := dictColumnLen(vc)
				eager := dLen > 0 && survivingEst >= dLen/4
				fits, perr := ws.partDictCache[di].preparePart(
					batch, vc, dLen, eager, &globalDicts[di], &usedMem, &peakMem, maxMem,
				)
				if perr != nil {
					return perr
				}
				if !fits {
					fallbackHit.Store(true)
					return errUnnestEarlyStop
				}
				rd.isDictStr = true
				rd.dictLen = dLen
				if ws.partDictCache[di].allReady {
					rd.eagerLUT = ws.partDictCache[di].lut
				}
				if len(vc.DictCodesU32) == batch.Rows {
					rd.codesU32 = vc.DictCodesU32
				} else {
					rd.codesI64 = vc.DictCodes
				}
			}
			readers[di] = rd
		}

		isSingleStrKey := numKeys == 1 && !int64SingleMode && lockedKeyKinds[0] == collections.ProjectedColumnString
		var (
			keyCol0         *collections.ProjectedColumnSlice
			keyNullable0    bool
			useKeyDictCache bool
			keyCodesU32     []uint32
			keyCodesI64     []int64
			keyDictLen      int
			keyCodeMap      []int32
			keyInts0        []int64
		)
		if int64SingleMode {
			keyCol0 = &batch.Columns[p.keySlots[0]]
			keyNullable0 = keyCol0.Valid != nil || keyCol0.Missing != nil
			keyInts0 = keyCol0.Int64s
		} else if isSingleStrKey {
			keyCol0 = &batch.Columns[p.keySlots[0]]
			keyNullable0 = keyCol0.Valid != nil || keyCol0.Missing != nil
			if isDictStringColumn(keyCol0, batch.Rows) {
				keyDictLen = dictColumnLen(keyCol0)
				if err := ws.keyCodeCache.preparePart(batch, keyDictLen, &usedMem, &peakMem, maxMem); err != nil {
					return err
				}
				useKeyDictCache = true
				keyCodeMap = ws.keyCodeCache.codeToGID
				if len(keyCol0.DictCodesU32) == batch.Rows {
					keyCodesU32 = keyCol0.DictCodesU32
				} else {
					keyCodesI64 = keyCol0.DictCodes
				}
			}
		}

		updateDistinctCols := func(accBase []roaringColAccum, r int) error {
			for di := 0; di < numDist; di++ {
				rd := &readers[di]
				if rd.nullable && columnarRowIsNullOrMissing(rd.col, r) {
					continue
				}
				if p.distinctCols[di].kind == roaringDistinctColWideInt64 {
					if err := accBase[di].addWideU64(uint64(rd.ints[r]), &usedMem, &peakMem, maxMem); err != nil {
						return err
					}
					continue
				}
				var ord uint32
				if p.distinctCols[di].kind == roaringDistinctColInt {
					v := rd.ints[r]
					u := uint64(v) ^ rd.signBit
					if !rd.hasStatic {
						lo, width := dynAnchors[di].getOrInit(u)
						rd.winLo = lo
						rd.winWidth = width
						rd.hasStatic = true
					}
					off := u - rd.winLo
					if off > rd.winWidth {
						guardrailBailout.Store(true)
						return errUnnestEarlyStop
					}
					if !p.distinctCols[di].hasStaticWindow {
						if !ws.dynHasObs[di] {
							ws.dynHasObs[di] = true
							ws.dynMinOff[di] = off
							ws.dynMaxOff[di] = off
						} else {
							if off < ws.dynMinOff[di] {
								ws.dynMinOff[di] = off
							}
							if off > ws.dynMaxOff[di] {
								ws.dynMaxOff[di] = off
							}
							if ws.dynMaxOff[di]-ws.dynMinOff[di] > roaringMaxDynamicIntSpan {
								guardrailBailout.Store(true)
								return errUnnestEarlyStop
							}
						}
					}
					ord = uint32(off)
				} else if rd.isDictStr {
					var code int
					if rd.codesU32 != nil {
						code = int(rd.codesU32[r])
					} else {
						c64 := rd.codesI64[r]
						if c64 < 0 || c64 >= int64(rd.dictLen) {
							continue
						}
						code = int(c64)
					}
					if code >= rd.dictLen {
						continue
					}
					if rd.eagerLUT != nil {
						ord = rd.eagerLUT[code]
					} else {
						var fits bool
						var rerr error
						ord, fits, rerr = ws.partDictCache[di].resolveCode(rd.col, code, &globalDicts[di], &usedMem, &peakMem, maxMem)
						if rerr != nil {
							return rerr
						}
						if !fits {
							fallbackHit.Store(true)
							return errUnnestEarlyStop
						}
					}
				} else {
					b, ok := readColumnStringBytes(rd.col, r)
					if !ok {
						continue
					}
					var fits bool
					var rerr error
					ord, fits, rerr = globalDicts[di].resolveWithHash(b, xxh3.Hash(b), &usedMem, &peakMem, maxMem)
					if rerr != nil {
						return rerr
					}
					if !fits {
						fallbackHit.Store(true)
						return errUnnestEarlyStop
					}
				}

				if err := accBase[di].add(ord, &usedMem, &peakMem, maxMem); err != nil {
					return err
				}
			}
			return nil
		}

		var (
			hasLastIntKey bool
			lastIntKey    int64
			lastIntGID    int
		)

		handleRow := func(r int) error {
			switch {
			case numKeys == 0:
				ws.hasGlobalRows = true
				if numSib > 0 {
					safe, serr := updateTypedAggsRow(batch, p.siblingAggs, lockedSibKinds, ws.globalSibAggs, &ws.globalStrArena, r, sem, maxMem, &usedMem, &peakMem)
					if serr != nil {
						return serr
					}
					if !safe {
						fallbackHit.Store(true)
						return errUnnestEarlyStop
					}
				}
				return updateDistinctCols(ws.colAccums[:numDist], r)

			case int64SingleMode:
				if keyNullable0 && columnarRowIsNullOrMissing(keyCol0, r) {
					if !ws.hasNullIntKey {
						needBytes := int64(numDist)*roaringColAccumSize + int64(numSib)*int64(unsafe.Sizeof(typedAggAccum{}))
						if !pairHashChargeMem(&usedMem, &peakMem, maxMem, needBytes) {
							return ErrMemoryLimitExceeded
						}
						ws.hasNullIntKey = true
						ws.nullIntAccums = make([]roaringColAccum, numDist)
						ws.nullIntAccumsMem = needBytes
						if numSib > 0 {
							ws.nullIntSibAggs = make([]typedAggAccum, numSib)
						}
					}
					if numSib > 0 {
						safe, serr := updateTypedAggsRow(batch, p.siblingAggs, lockedSibKinds, ws.nullIntSibAggs, &ws.nullIntStrArena, r, sem, maxMem, &usedMem, &peakMem)
						if serr != nil {
							return serr
						}
						if !safe {
							fallbackHit.Store(true)
							return errUnnestEarlyStop
						}
					}
					return updateDistinctCols(ws.nullIntAccums[:numDist], r)
				}

				k := keyInts0[r]
				var gid int
				if hasLastIntKey && k == lastIntKey {
					gid = lastIntGID
				} else {
					var inserted bool
					var ierr error
					gid, inserted, ierr = ws.intTable.findOrInsertCharged(k, &ws.intTableBytes, maxMem, &usedMem, &peakMem)
					if ierr != nil {
						return ierr
					}
					if inserted {
						if err := ensureGroupAccums(ws, gid); err != nil {
							return err
						}
					}
					hasLastIntKey = true
					lastIntKey = k
					lastIntGID = gid
				}
				if numSib > 0 {
					base := gid * numSib
					safe, serr := updateTypedAggsRow(batch, p.siblingAggs, lockedSibKinds, ws.intTable.aggs[base:base+numSib], &ws.intTable.strArena, r, sem, maxMem, &usedMem, &peakMem)
					if serr != nil {
						return serr
					}
					if !safe {
						fallbackHit.Store(true)
						return errUnnestEarlyStop
					}
				}
				return updateDistinctCols(ws.colAccums[gid*numDist:(gid+1)*numDist], r)

			default:
				var gid int
				var inserted bool
				if isSingleStrKey {
					if keyNullable0 && columnarRowIsNullOrMissing(keyCol0, r) {
						var kerr error
						gid, inserted, kerr = ws.keys.findOrInsertNullCharged(&ws.keysBytes, maxMem, &usedMem, &peakMem)
						if kerr != nil {
							return kerr
						}
					} else if useKeyDictCache {
						var code int
						if keyCodesU32 != nil {
							code = int(keyCodesU32[r])
						} else {
							c64 := keyCodesI64[r]
							if c64 < 0 || c64 >= int64(keyDictLen) {
								code = -1
							} else {
								code = int(c64)
							}
						}
						if code < 0 || code >= keyDictLen {
							var kerr error
							gid, inserted, kerr = ws.keys.findOrInsertNullCharged(&ws.keysBytes, maxMem, &usedMem, &peakMem)
							if kerr != nil {
								return kerr
							}
						} else if cached := keyCodeMap[code]; cached >= 0 {
							gid = int(cached)
						} else {
							b := dictColumnBytesAt(keyCol0, code)
							var kh uint64
							if code < len(keyCol0.DictHashes) {
								kh = keyCol0.DictHashes[code]
							} else {
								kh = xxh3.Hash(b)
							}
							var fits bool
							var kerr error
							gid, inserted, fits, kerr = ws.keys.findOrInsertBytesCharged(b, kh, &ws.keysBytes, maxMem, &usedMem, &peakMem)
							if kerr != nil {
								return kerr
							}
							if !fits {
								fallbackHit.Store(true)
								return errUnnestEarlyStop
							}
							keyCodeMap[code] = int32(gid)
						}
					} else {
						b, ok := readColumnStringBytes(keyCol0, r)
						if !ok {
							var kerr error
							gid, inserted, kerr = ws.keys.findOrInsertNullCharged(&ws.keysBytes, maxMem, &usedMem, &peakMem)
							if kerr != nil {
								return kerr
							}
						} else {
							var fits bool
							var kerr error
							gid, inserted, fits, kerr = ws.keys.findOrInsertBytesCharged(b, xxh3.Hash(b), &ws.keysBytes, maxMem, &usedMem, &peakMem)
							if kerr != nil {
								return kerr
							}
							if !fits {
								fallbackHit.Store(true)
								return errUnnestEarlyStop
							}
						}
					}
				} else {
					needLen, ok := encodedMultiKeyRowLen(batch, p.keySlots, lockedKeyKinds, r)
					if !ok {
						fallbackHit.Store(true)
						return errUnnestEarlyStop
					}
					if needLen > cap(ws.multiKeyBuf) {
						newCap := max(cap(ws.multiKeyBuf)*2, max(needLen, 64))
						if maxMem > 0 && newCap > needLen {
							avail := maxMem - usedMem.Load() + ws.multiKeyBufBytes
							if avail >= int64(needLen) && avail < int64(newCap) {
								newCap = int(avail)
							}
						}
						delta := int64(newCap) - ws.multiKeyBufBytes
						if !pairHashChargeMem(&usedMem, &peakMem, maxMem, delta) {
							return ErrMemoryLimitExceeded
						}
						ws.multiKeyBuf = make([]byte, 0, newCap)
						ws.multiKeyBufBytes = int64(cap(ws.multiKeyBuf))
						if actualDelta := ws.multiKeyBufBytes - (int64(newCap) - delta); actualDelta != delta {
							usedMem.Add(actualDelta - delta)
						}
					}
					ws.multiKeyBuf, ok = encodeMultiKeyRow(ws.multiKeyBuf, batch, p.keySlots, lockedKeyKinds, r)
					if !ok {
						fallbackHit.Store(true)
						return errUnnestEarlyStop
					}
					var fits bool
					var kerr error
					gid, inserted, fits, kerr = ws.keys.findOrInsertBytesCharged(ws.multiKeyBuf, xxh3.Hash(ws.multiKeyBuf), &ws.keysBytes, maxMem, &usedMem, &peakMem)
					if kerr != nil {
						return kerr
					}
					if !fits {
						fallbackHit.Store(true)
						return errUnnestEarlyStop
					}
				}

				if inserted {
					if err := ensureGroupAccums(ws, gid); err != nil {
						return err
					}
				}
				if numSib > 0 {
					base := gid * numSib
					safe, serr := updateTypedAggsRow(batch, p.siblingAggs, lockedSibKinds, ws.keys.aggs[base:base+numSib], &ws.keys.aggStrArena, r, sem, maxMem, &usedMem, &peakMem)
					if serr != nil {
						return serr
					}
					if !safe {
						fallbackHit.Store(true)
						return errUnnestEarlyStop
					}
				}
				return updateDistinctCols(ws.colAccums[gid*numDist:(gid+1)*numDist], r)
			}
		}

		if batchHasFilter {
			for i, r := range matched {
				if err := handleRow(r); err != nil {
					return err
				}
				if i&1023 == 1023 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
			}
		} else {
			vis := batch.Visible
			for r := 0; r < batch.Rows; r++ {
				if vis != nil && !vis[r] {
					continue
				}
				if err := handleRow(r); err != nil {
					return err
				}
				if r&1023 == 1023 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
			}
		}
		return nil
	})

	if guardrailBailout.Load() {
		roaringCountDistinctGuardrail1Bailouts.Add(1)
		return nil, false, nil
	}
	if fallbackHit.Load() {
		return nil, false, nil
	}
	if err != nil && !errors.Is(err, errUnnestEarlyStop) {
		return nil, true, err
	}

	// Release global dictionary unifier tables & virtual-column scratch now that Phase 1 is complete.
	for i := range globalDicts {
		globalDicts[i].releaseAll(&usedMem)
	}
	for i := range workerVCols {
		workerVCols[i].release(&usedMem)
	}
	for _, ws := range workerStates {
		if ws != nil {
			for i := range ws.partDictCache {
				ws.partDictCache[i].release(&usedMem)
			}
			ws.keyCodeCache.release(&usedMem)
		}
	}

	// Cross-worker Guardrail-1 span check across all Phase-1 workers before publication.
	for di := range p.distinctCols {
		dc := &p.distinctCols[di]
		if dc.kind != roaringDistinctColInt || dc.hasStaticWindow {
			continue
		}
		var (
			hasObs bool
			gMin   uint64
			gMax   uint64
		)
		for _, ws := range workerStates {
			if ws == nil || !ws.dynHasObs[di] {
				continue
			}
			if !hasObs {
				hasObs = true
				gMin = ws.dynMinOff[di]
				gMax = ws.dynMaxOff[di]
			} else {
				if ws.dynMinOff[di] < gMin {
					gMin = ws.dynMinOff[di]
				}
				if ws.dynMaxOff[di] > gMax {
					gMax = ws.dynMaxOff[di]
				}
			}
		}
		if hasObs && gMax-gMin > roaringMaxDynamicIntSpan {
			roaringCountDistinctGuardrail1Bailouts.Add(1)
			return nil, false, nil
		}
	}

	totalScanned := scanCount.Load()
	if maxScan > 0 && totalScanned > maxScan {
		return nil, true, ErrScanLimitExceeded
	}

	emitEmptyResult := func() ([]Row, bool, error) {
		roaringCountDistinctExecHits.Add(1)
		stats.RowsExamined = totalScanned
		stats.PrimaryDocsRead = 0
		stats.FullDocsMaterialized = 0
		recordColumnarScanStats(stats, scanStats)
		notifyColumnarPreFilterStatsHook(scanStats)
		stats.MemoryBytesUsed = peakMem.Load()
		if numKeys > 0 {
			stats.GroupsCreated = 0
			return nil, true, nil
		}
		// SQL global aggregation without GROUP BY keys emits 1 implicit row on empty input.
		stats.GroupsCreated = 1
		tup := make([]Value, len(cp.groupAggs))
		for _, dc := range p.distinctCols {
			for _, ai := range dc.aggIdxs {
				tup[ai] = Int64Value(0)
			}
		}
		var zeroAcc typedAggAccum
		for _, sp := range p.siblingAggs {
			tup[sp.aggIdx] = finalizeTypedAggValue(&zeroAcc, sp.op, sibKindInt64, nil, sem, cp.opts.ExactIntSumString, false)
		}
		rows, ferr := cp.finalizeGroupedTuples(ctx, [][]Value{tup}, stats)
		return rows, true, ferr
	}

	if !schemaReady.Load() {
		return emitEmptyResult()
	}

	var activeWorkers []int
	for wi, ws := range workerStates {
		if ws == nil {
			continue
		}
		switch {
		case numKeys == 0:
			if ws.hasGlobalRows {
				activeWorkers = append(activeWorkers, wi)
			}
		case int64SingleMode:
			if (ws.intTable != nil && len(ws.intTable.keys) > 0) || ws.hasNullIntKey {
				activeWorkers = append(activeWorkers, wi)
			}
		default:
			if ws.keys != nil && len(ws.keys.keyHashes) > 0 {
				activeWorkers = append(activeWorkers, wi)
			}
		}
	}
	if len(activeWorkers) == 0 {
		return emitEmptyResult()
	}

	// Build unified global group index + merged sibling aggregates + flat contributor CSR.
	var (
		totalGroups      int
		globalNullIntGID = -1
		globalIntTbl     *int64TypedGroupTable
		globalIntTblMem  int64
		globalNullSibs   []typedAggAccum
		globalNullArena  []byte
		globalBytesTbl   *bytesKeyTypedGroupTable
		globalBytesMem   int64
		global0Sibs      []typedAggAccum
		global0Arena     []byte
		contribOffsets   []int32
		contribRefs      []uint64 // high 32 = workerID, low 32 = uint32(int32(localRef))
		csrBytesHeld     int64
	)
	releaseCSR := func() {
		contribOffsets = nil
		contribRefs = nil
		if csrBytesHeld > 0 {
			usedMem.Add(-csrBytesHeld)
			csrBytesHeld = 0
		}
	}
	defer releaseCSR()
	defer func() {
		if strCap := int64(cap(global0Arena)); strCap > 0 {
			usedMem.Add(-strCap)
			global0Arena = nil
		}
		if strCap := int64(cap(globalNullArena)); strCap > 0 {
			usedMem.Add(-strCap)
			globalNullArena = nil
		}
		if globalIntTbl != nil {
			if globalIntTblMem > 0 {
				usedMem.Add(-globalIntTblMem)
				globalIntTblMem = 0
			}
			if strCap := int64(cap(globalIntTbl.strArena)); strCap > 0 {
				usedMem.Add(-strCap)
				globalIntTbl.strArena = nil
			}
			releaseInt64TypedGroupTable(globalIntTbl)
			globalIntTbl = nil
		}
		if globalBytesTbl != nil {
			if globalBytesMem > 0 {
				usedMem.Add(-globalBytesMem)
				globalBytesMem = 0
			}
			if strCap := int64(cap(globalBytesTbl.aggStrArena)); strCap > 0 {
				usedMem.Add(-strCap)
				globalBytesTbl.aggStrArena = nil
			}
			releaseBytesKeyTypedGroupTable(globalBytesTbl)
			globalBytesTbl = nil
		}
	}()

	packRef := func(wi int, localRef int32) uint64 {
		return (uint64(uint32(wi)) << 32) | uint64(uint32(localRef))
	}
	unpackRef := func(ref uint64) (int, int32) {
		return int(uint32(ref >> 32)), int32(uint32(ref))
	}

	switch {
	case numKeys == 0:
		totalGroups = 1
		if numSib > 0 {
			global0Sibs = make([]typedAggAccum, numSib)
		}
		contribRefs = make([]uint64, 0, len(activeWorkers))
		for _, wi := range activeWorkers {
			ws := workerStates[wi]
			contribRefs = append(contribRefs, packRef(wi, 0))
			for si, sp := range p.siblingAggs {
				safe, merr := mergeTypedAgg(
					&global0Sibs[si],
					&ws.globalSibAggs[si],
					sp.op,
					lockedSibKinds[si],
					&global0Arena,
					ws.globalStrArena,
					sem,
					maxMem,
					&usedMem,
					&peakMem,
				)
				if merr != nil {
					return nil, true, merr
				}
				if !safe {
					return nil, false, nil
				}
			}
		}
		contribOffsets = []int32{0, int32(len(contribRefs))}

	case int64SingleMode && len(activeWorkers) == 1:
		wi := activeWorkers[0]
		ws := workerStates[wi]
		if numSib > 0 {
			if !validateAdoptedRoaringSibAggs(ws.intTable.aggs, len(ws.intTable.keys), p.siblingAggs, lockedSibKinds) ||
				(ws.hasNullIntKey && !validateAdoptedRoaringSibAggs(ws.nullIntSibAggs, 1, p.siblingAggs, lockedSibKinds)) {
				return nil, false, nil
			}
		}
		globalIntTbl = ws.intTable
		globalIntTblMem = ws.intTableBytes
		ws.intTable = nil
		ws.intTableBytes = 0
		nKeys := len(globalIntTbl.keys)
		totalGroups = nKeys
		if ws.hasNullIntKey {
			globalNullIntGID = nKeys
			globalNullSibs = ws.nullIntSibAggs
			globalNullArena = ws.nullIntStrArena
			ws.nullIntStrArena = nil
			totalGroups++
		}
		csrBytes := int64(totalGroups+1)*4 + int64(totalGroups)*8
		if !pairHashChargeMem(&usedMem, &peakMem, maxMem, csrBytes) {
			return nil, true, ErrMemoryLimitExceeded
		}
		csrBytesHeld = csrBytes
		contribOffsets = make([]int32, totalGroups+1)
		contribRefs = make([]uint64, totalGroups)
		for g := 0; g < nKeys; g++ {
			contribOffsets[g] = int32(g)
			contribRefs[g] = packRef(wi, int32(g))
		}
		if globalNullIntGID >= 0 {
			contribOffsets[globalNullIntGID] = int32(globalNullIntGID)
			contribRefs[globalNullIntGID] = packRef(wi, nullIntLocalRef)
		}
		contribOffsets[totalGroups] = int32(totalGroups)

	case int64SingleMode:
		estGroups := 64
		totalPairs := 0
		totalIntKeys := 0
		for _, wi := range activeWorkers {
			ws := workerStates[wi]
			n := len(ws.intTable.keys)
			totalIntKeys += n
			totalPairs += n
			if ws.hasNullIntKey {
				totalPairs++
			}
			if n > estGroups {
				estGroups = n
			}
		}
		var mergeBudget int64
		if maxMem > 0 {
			mergeBudget = max((maxMem-usedMem.Load())/2, 1)
		}
		globalIntTbl = acquireInt64TypedGroupTable(estGroups, numSib, mergeBudget)
		globalIntTblMem = globalIntTbl.approxBytes()
		if !pairHashChargeMem(&usedMem, &peakMem, maxMem, globalIntTblMem) {
			releaseInt64TypedGroupTable(globalIntTbl)
			globalIntTbl = nil
			globalIntTblMem = 0
			return nil, true, ErrMemoryLimitExceeded
		}

		type workerGroupMap struct {
			wi       int
			localMap []int32
			nullGID  int32
		}
		mapBytes := int64(totalIntKeys)*4 + int64(len(activeWorkers))*int64(unsafe.Sizeof(workerGroupMap{}))
		if mapBytes > 0 && !pairHashChargeMem(&usedMem, &peakMem, maxMem, mapBytes) {
			return nil, true, ErrMemoryLimitExceeded
		}
		mapHeld := mapBytes > 0
		defer func() {
			if mapHeld {
				usedMem.Add(-mapBytes)
				mapHeld = false
			}
		}()
		allLocalMaps := make([]int32, totalIntKeys)
		mapCursor := 0
		wMaps := make([]workerGroupMap, len(activeWorkers))
		for mi, wi := range activeWorkers {
			ws := workerStates[wi]
			nLocal := len(ws.intTable.keys)
			lMap := allLocalMaps[mapCursor : mapCursor+nLocal]
			mapCursor += nLocal
			for li, k := range ws.intTable.keys {
				gid, _, kerr := globalIntTbl.findOrInsertCharged(k, &globalIntTblMem, maxMem, &usedMem, &peakMem)
				if kerr != nil {
					return nil, true, kerr
				}
				lMap[li] = int32(gid)
				if numSib > 0 {
					gBase := gid * numSib
					lBase := li * numSib
					for si, sp := range p.siblingAggs {
						safe, merr := mergeTypedAgg(
							&globalIntTbl.aggs[gBase+si],
							&ws.intTable.aggs[lBase+si],
							sp.op,
							lockedSibKinds[si],
							&globalIntTbl.strArena,
							ws.intTable.strArena,
							sem,
							maxMem,
							&usedMem,
							&peakMem,
						)
						if merr != nil {
							return nil, true, merr
						}
						if !safe {
							return nil, false, nil
						}
					}
				}
			}
			wMaps[mi] = workerGroupMap{wi: wi, localMap: lMap, nullGID: -1}
		}

		totalGroups = len(globalIntTbl.keys)
		for mi, wi := range activeWorkers {
			ws := workerStates[wi]
			if !ws.hasNullIntKey {
				continue
			}
			if globalNullIntGID < 0 {
				globalNullIntGID = totalGroups
				totalGroups++
				if numSib > 0 {
					globalNullSibs = make([]typedAggAccum, numSib)
				}
			}
			wMaps[mi].nullGID = int32(globalNullIntGID)
			for si, sp := range p.siblingAggs {
				safe, merr := mergeTypedAgg(
					&globalNullSibs[si],
					&ws.nullIntSibAggs[si],
					sp.op,
					lockedSibKinds[si],
					&globalNullArena,
					ws.nullIntStrArena,
					sem,
					maxMem,
					&usedMem,
					&peakMem,
				)
				if merr != nil {
					return nil, true, merr
				}
				if !safe {
					return nil, false, nil
				}
			}
		}

		csrBytes := int64(totalGroups+1)*4 + int64(totalPairs)*8
		writePosBytes := int64(totalGroups) * 4
		if !pairHashChargeMem(&usedMem, &peakMem, maxMem, csrBytes+writePosBytes) {
			return nil, true, ErrMemoryLimitExceeded
		}
		csrBytesHeld = csrBytes
		contribOffsets = make([]int32, totalGroups+1)
		for _, wm := range wMaps {
			for _, gg := range wm.localMap {
				contribOffsets[gg+1]++
			}
			if wm.nullGID >= 0 {
				contribOffsets[wm.nullGID+1]++
			}
		}
		for g := 0; g < totalGroups; g++ {
			contribOffsets[g+1] += contribOffsets[g]
		}
		writePos := make([]int32, totalGroups)
		copy(writePos, contribOffsets[:totalGroups])
		contribRefs = make([]uint64, totalPairs)
		for _, wm := range wMaps {
			for li, gg := range wm.localMap {
				pos := writePos[gg]
				contribRefs[pos] = packRef(wm.wi, int32(li))
				writePos[gg] = pos + 1
			}
			if wm.nullGID >= 0 {
				pos := writePos[wm.nullGID]
				contribRefs[pos] = packRef(wm.wi, nullIntLocalRef)
				writePos[wm.nullGID] = pos + 1
			}
		}
		writePos = nil
		allLocalMaps = nil
		wMaps = nil
		if writePosBytes > 0 {
			usedMem.Add(-writePosBytes)
		}
		if mapHeld {
			usedMem.Add(-mapBytes)
			mapHeld = false
		}

	case len(activeWorkers) == 1:
		wi := activeWorkers[0]
		ws := workerStates[wi]
		if numSib > 0 && !validateAdoptedRoaringSibAggs(ws.keys.aggs, len(ws.keys.keyHashes), p.siblingAggs, lockedSibKinds) {
			return nil, false, nil
		}
		globalBytesTbl = ws.keys
		globalBytesMem = ws.keysBytes
		ws.keys = nil
		ws.keysBytes = 0
		totalGroups = len(globalBytesTbl.keyHashes)
		csrBytes := int64(totalGroups+1)*4 + int64(totalGroups)*8
		if !pairHashChargeMem(&usedMem, &peakMem, maxMem, csrBytes) {
			return nil, true, ErrMemoryLimitExceeded
		}
		csrBytesHeld = csrBytes
		contribOffsets = make([]int32, totalGroups+1)
		contribRefs = make([]uint64, totalGroups)
		for g := 0; g < totalGroups; g++ {
			contribOffsets[g] = int32(g)
			contribRefs[g] = packRef(wi, int32(g))
		}
		contribOffsets[totalGroups] = int32(totalGroups)

	default:
		estGroups := 64
		totalPairs := 0
		for _, wi := range activeWorkers {
			n := len(workerStates[wi].keys.keyHashes)
			totalPairs += n
			if n > estGroups {
				estGroups = n
			}
		}
		var mergeBudget int64
		if maxMem > 0 {
			mergeBudget = max((maxMem-usedMem.Load())/2, 1)
		}
		globalBytesTbl = acquireBytesKeyTypedGroupTable(estGroups, numSib, mergeBudget)
		// Drop retained pooled aggStrArena capacity so mergeTypedAgg -> appendArenaStr
		// accounts every byte from cap == 0.
		globalBytesTbl.aggStrArena = nil
		globalBytesMem = globalBytesTbl.approxBytes()
		if !pairHashChargeMem(&usedMem, &peakMem, maxMem, globalBytesMem) {
			releaseBytesKeyTypedGroupTable(globalBytesTbl)
			globalBytesTbl = nil
			globalBytesMem = 0
			return nil, true, ErrMemoryLimitExceeded
		}

		type workerBytesMap struct {
			wi       int
			localMap []int32
		}
		mapBytes := int64(totalPairs)*4 + int64(len(activeWorkers))*int64(unsafe.Sizeof(workerBytesMap{}))
		if mapBytes > 0 && !pairHashChargeMem(&usedMem, &peakMem, maxMem, mapBytes) {
			return nil, true, ErrMemoryLimitExceeded
		}
		mapHeld := mapBytes > 0
		defer func() {
			if mapHeld {
				usedMem.Add(-mapBytes)
				mapHeld = false
			}
		}()
		allLocalMaps := make([]int32, totalPairs)
		mapCursor := 0
		wMaps := make([]workerBytesMap, len(activeWorkers))
		for mi, wi := range activeWorkers {
			ws := workerStates[wi]
			wt := ws.keys
			nLocal := len(wt.keyHashes)
			lMap := allLocalMaps[mapCursor : mapCursor+nLocal]
			mapCursor += nLocal
			for li := 0; li < nLocal; li++ {
				kb, isNull := wt.keyBytes(li)
				var gid int
				if isNull {
					var kerr error
					gid, _, kerr = globalBytesTbl.findOrInsertNullCharged(&globalBytesMem, maxMem, &usedMem, &peakMem)
					if kerr != nil {
						return nil, true, kerr
					}
				} else {
					var fits bool
					var kerr error
					gid, _, fits, kerr = globalBytesTbl.findOrInsertBytesCharged(kb, wt.keyHashes[li], &globalBytesMem, maxMem, &usedMem, &peakMem)
					if kerr != nil {
						return nil, true, kerr
					}
					if !fits {
						return nil, false, nil
					}
				}
				lMap[li] = int32(gid)
				if numSib > 0 {
					gBase := gid * numSib
					lBase := li * numSib
					for si, sp := range p.siblingAggs {
						safe, merr := mergeTypedAgg(
							&globalBytesTbl.aggs[gBase+si],
							&wt.aggs[lBase+si],
							sp.op,
							lockedSibKinds[si],
							&globalBytesTbl.aggStrArena,
							wt.aggStrArena,
							sem,
							maxMem,
							&usedMem,
							&peakMem,
						)
						if merr != nil {
							return nil, true, merr
						}
						if !safe {
							return nil, false, nil
						}
					}
				}
			}
			wMaps[mi] = workerBytesMap{wi: wi, localMap: lMap}
		}

		totalGroups = len(globalBytesTbl.keyHashes)
		csrBytes := int64(totalGroups+1)*4 + int64(totalPairs)*8
		writePosBytes := int64(totalGroups) * 4
		if !pairHashChargeMem(&usedMem, &peakMem, maxMem, csrBytes+writePosBytes) {
			return nil, true, ErrMemoryLimitExceeded
		}
		csrBytesHeld = csrBytes
		contribOffsets = make([]int32, totalGroups+1)
		for _, wm := range wMaps {
			for _, gg := range wm.localMap {
				contribOffsets[gg+1]++
			}
		}
		for g := 0; g < totalGroups; g++ {
			contribOffsets[g+1] += contribOffsets[g]
		}
		writePos := make([]int32, totalGroups)
		copy(writePos, contribOffsets[:totalGroups])
		contribRefs = make([]uint64, totalPairs)
		for _, wm := range wMaps {
			for li, gg := range wm.localMap {
				pos := writePos[gg]
				contribRefs[pos] = packRef(wm.wi, int32(li))
				writePos[gg] = pos + 1
			}
		}
		writePos = nil
		allLocalMaps = nil
		wMaps = nil
		if writePosBytes > 0 {
			usedMem.Add(-writePosBytes)
		}
		if mapHeld {
			usedMem.Add(-mapBytes)
			mapHeld = false
		}
	}

	countsBytes := int64(totalGroups*numDist) * 8
	if !pairHashChargeMem(&usedMem, &peakMem, maxMem, countsBytes) {
		return nil, true, ErrMemoryLimitExceeded
	}
	defer usedMem.Add(-countsBytes)
	distinctCounts := make([]int64, totalGroups*numDist)

	getAccum := func(wi int, localRef int32, di int) *roaringColAccum {
		ws := workerStates[wi]
		if localRef == nullIntLocalRef {
			return &ws.nullIntAccums[di]
		}
		return &ws.colAccums[int(localRef)*numDist+di]
	}

	// Parallel Phase-2 Roaring union + POPCNT Count() across disjoint group ranges.
	mergeWorkers := min(workers, max(totalGroups/64, 1))
	var (
		hasMergeErr  atomic.Bool
		mergeErrOnce sync.Once
		mergeErr     error
		nextGroup    atomic.Int64
	)
	setMergeErr := func(e error) {
		if e != nil {
			mergeErrOnce.Do(func() {
				mergeErr = e
				hasMergeErr.Store(true)
			})
		}
	}

	runMergeWorker := func() {
		smallScratch := make([]uint32, 0, 64)
		wideSmallScratch := make([]uint64, 0, 32)
		const chunkGroups = 64
		for {
			if hasMergeErr.Load() {
				return
			}
			if cerr := ctx.Err(); cerr != nil {
				setMergeErr(cerr)
				return
			}
			end := int(nextGroup.Add(chunkGroups))
			start := end - chunkGroups
			if start >= totalGroups {
				return
			}
			if end > totalGroups {
				end = totalGroups
			}
			for g := start; g < end; g++ {
				refs := contribRefs[contribOffsets[g]:contribOffsets[g+1]]
				if len(refs) == 0 {
					continue
				}
				if len(refs) == 1 {
					wi, lref := unpackRef(refs[0])
					for di := 0; di < numDist; di++ {
						acc := getAccum(wi, lref, di)
						if p.distinctCols[di].kind == roaringDistinctColWideInt64 {
							distinctCounts[g*numDist+di] = acc.countWideSingleAndRelease(&usedMem)
							continue
						}
						cnt, cerr := acc.countSingleAndRelease(&usedMem, &peakMem, maxMem)
						if cerr != nil {
							setMergeErr(cerr)
							return
						}
						distinctCounts[g*numDist+di] = cnt
					}
					continue
				}

				for di := 0; di < numDist; di++ {
					if p.distinctCols[di].kind == roaringDistinctColWideInt64 {
						allInlineWide := true
						totalInlineWide := 0
						bestIdx := -1
						bestCount := -1
						for ri, ref := range refs {
							wi, lref := unpackRef(ref)
							acc := getAccum(wi, lref, di)
							if acc.wide != nil {
								allInlineWide = false
								if acc.wide.count > bestCount {
									bestCount = acc.wide.count
									bestIdx = ri
								}
							} else {
								totalInlineWide += int(acc.nInline)
							}
						}
						if allInlineWide {
							if totalInlineWide == 0 {
								distinctCounts[g*numDist+di] = 0
								continue
							}
							if cap(wideSmallScratch) < totalInlineWide {
								wideSmallScratch = make([]uint64, 0, max(totalInlineWide, 32))
							}
							wideSmallScratch = wideSmallScratch[:0]
							for _, ref := range refs {
								wi, lref := unpackRef(ref)
								acc := getAccum(wi, lref, di)
								n := int(acc.nInline)
								for k := 0; k < n; k++ {
									wideSmallScratch = append(wideSmallScratch, acc.inlineU64At(k))
								}
								acc.nInline = 0
							}
							unique := dedupSortedU64InPlace(wideSmallScratch)
							distinctCounts[g*numDist+di] = int64(len(unique))
							continue
						}
						// Adopt largest contributor's wide set in place and merge peers.
						bwi, blref := unpackRef(refs[bestIdx])
						bAcc := getAccum(bwi, blref, di)
						unionWide := bAcc.wide
						bAcc.wide = nil
						bAcc.releaseAll(&usedMem)
						for ri, ref := range refs {
							if ri == bestIdx {
								continue
							}
							wi, lref := unpackRef(ref)
							acc := getAccum(wi, lref, di)
							if acc.wide != nil {
								for si, tg := range acc.wide.tags {
									if tg == 0 {
										continue
									}
									if ierr := unionWide.insertCharged(acc.wide.slots[si], &usedMem, &peakMem, maxMem); ierr != nil {
										acc.releaseAll(&usedMem)
										unionWide.release(&usedMem)
										setMergeErr(ierr)
										return
									}
								}
							} else {
								n := int(acc.nInline)
								for k := 0; k < n; k++ {
									if ierr := unionWide.insertCharged(acc.inlineU64At(k), &usedMem, &peakMem, maxMem); ierr != nil {
										acc.releaseAll(&usedMem)
										unionWide.release(&usedMem)
										setMergeErr(ierr)
										return
									}
								}
							}
							acc.releaseAll(&usedMem)
						}
						distinctCounts[g*numDist+di] = int64(unionWide.count)
						unionWide.release(&usedMem)
						continue
					}
					allInline := true
					totalInline := 0
					for _, ref := range refs {
						wi, lref := unpackRef(ref)
						acc := getAccum(wi, lref, di)
						if acc.set != nil || acc.mid != nil || len(acc.buf) > 0 {
							allInline = false
							break
						}
						totalInline += int(acc.nInline)
					}
					if allInline {
						if totalInline == 0 {
							distinctCounts[g*numDist+di] = 0
							continue
						}
						if cap(smallScratch) < totalInline {
							smallScratch = make([]uint32, 0, max(totalInline, 64))
						}
						smallScratch = smallScratch[:0]
						for _, ref := range refs {
							wi, lref := unpackRef(ref)
							acc := getAccum(wi, lref, di)
							smallScratch = append(smallScratch, acc.inline[:acc.nInline]...)
							acc.nInline = 0
						}
						unique := dedupSortedU32InPlace(smallScratch)
						distinctCounts[g*numDist+di] = int64(len(unique))
						continue
					}

					var unionSet *ordinalset.Set
					var unionMem int64
					releaseUnion := func() {
						if unionSet != nil {
							ordinalset.ReleaseSet(unionSet)
							unionSet = nil
						}
						if unionMem > 0 {
							usedMem.Add(-unionMem)
							unionMem = 0
						}
					}

					for _, ref := range refs {
						wi, lref := unpackRef(ref)
						acc := getAccum(wi, lref, di)
						srcSet, merr := acc.materializeSet(&usedMem, &peakMem, maxMem)
						if merr != nil {
							acc.releaseAll(&usedMem)
							releaseUnion()
							setMergeErr(merr)
							return
						}
						if srcSet == nil || srcSet.IsEmpty() {
							acc.releaseAll(&usedMem)
							continue
						}
						if unionSet == nil {
							// Take ownership of srcSet directly without cloning.
							unionSet = srcSet
							unionMem = acc.setMem
							acc.set = nil
							acc.setMem = 0
							acc.releaseAll(&usedMem)
							continue
						}
						srcMem := acc.setMem
						acc.set = nil
						acc.setMem = 0
						acc.releaseAll(&usedMem)
						prevUnion, prevMem := unionSet, unionMem
						unionSet, unionMem = nil, 0
						nextUnion, nextMem, oerr := unionSetsChargedTake(prevUnion, prevMem, srcSet, srcMem, &usedMem, &peakMem, maxMem)
						if oerr != nil {
							setMergeErr(oerr)
							return
						}
						unionSet = nextUnion
						unionMem = nextMem
					}
					if unionSet != nil {
						distinctCounts[g*numDist+di] = int64(unionSet.Count())
						releaseUnion()
					}
				}
			}
		}
	}

	if mergeWorkers <= 1 {
		runMergeWorker()
	} else {
		var wg sync.WaitGroup
		wg.Add(mergeWorkers - 1)
		for w := 1; w < mergeWorkers; w++ {
			go func() {
				defer wg.Done()
				runMergeWorker()
			}()
		}
		runMergeWorker()
		wg.Wait()
	}
	if mergeErr != nil {
		return nil, true, mergeErr
	}

	// Release contributor CSR and Phase-1 worker accumulators before result
	// finalization so only global keys, sibling aggs, and distinctCounts remain live.
	releaseCSR()
	for i, ws := range workerStates {
		releaseWorker(ws)
		workerStates[i] = nil
	}

	isSingleStrKey := numKeys == 1 && !int64SingleMode && lockedKeyKinds[0] == collections.ProjectedColumnString
	tupleCols := numKeys + len(cp.groupAggs)
	fillGroup := func(idx int, dst []Value, borrowed bool) {
		switch {
		case numKeys == 0:
		case int64SingleMode:
			if idx == globalNullIntGID {
				dst[0] = NullValue()
			} else {
				dst[0] = Int64Value(globalIntTbl.keys[idx])
			}
		case isSingleStrKey:
			kb, isNull := globalBytesTbl.keyBytes(idx)
			if isNull {
				dst[0] = NullValue()
			} else if borrowed {
				dst[0] = StringBytesValue(kb)
			} else {
				cpBytes := make([]byte, len(kb))
				copy(cpBytes, kb)
				dst[0] = StringBytesValue(cpBytes)
			}
		default:
			kb, _ := globalBytesTbl.keyBytes(idx)
			decodeMultiKeyValues(kb, dst[:numKeys], numKeys, borrowed)
		}

		cBase := idx * numDist
		for di, dc := range p.distinctCols {
			val := Int64Value(distinctCounts[cBase+di])
			for _, ai := range dc.aggIdxs {
				dst[numKeys+ai] = val
			}
		}

		if numSib > 0 {
			switch {
			case numKeys == 0:
				for si, sp := range p.siblingAggs {
					dst[sp.aggIdx] = finalizeTypedAggValue(&global0Sibs[si], sp.op, lockedSibKinds[si], global0Arena, sem, cp.opts.ExactIntSumString, borrowed)
				}
			case int64SingleMode:
				if idx == globalNullIntGID {
					for si, sp := range p.siblingAggs {
						dst[1+sp.aggIdx] = finalizeTypedAggValue(&globalNullSibs[si], sp.op, lockedSibKinds[si], globalNullArena, sem, cp.opts.ExactIntSumString, borrowed)
					}
				} else {
					base := idx * numSib
					for si, sp := range p.siblingAggs {
						dst[1+sp.aggIdx] = finalizeTypedAggValue(&globalIntTbl.aggs[base+si], sp.op, lockedSibKinds[si], globalIntTbl.strArena, sem, cp.opts.ExactIntSumString, borrowed)
					}
				}
			default:
				base := idx * numSib
				for si, sp := range p.siblingAggs {
					dst[numKeys+sp.aggIdx] = finalizeTypedAggValue(&globalBytesTbl.aggs[base+si], sp.op, lockedSibKinds[si], globalBytesTbl.aggStrArena, sem, cp.opts.ExactIntSumString, borrowed)
				}
			}
		}
	}

	if maxMem > 0 && maxMem-usedMem.Load() <= 0 {
		return nil, true, ErrMemoryLimitExceeded
	}

	roaringCountDistinctExecHits.Add(1)
	stats.RowsExamined = totalScanned
	stats.PrimaryDocsRead = 0
	stats.FullDocsMaterialized = 0
	recordColumnarScanStats(stats, scanStats)
	notifyColumnarPreFilterStatsHook(scanStats)
	stats.GroupsCreated = int64(totalGroups)
	stats.MemoryBytesUsed = peakMem.Load()

	rows, ferr := cp.finalizeRoaringDistinctGroups(
		ctx,
		totalGroups,
		tupleCols,
		fillGroup,
		maxMem,
		&usedMem,
		&peakMem,
		stats,
	)
	if stats.MemoryBytesUsed < peakMem.Load() {
		stats.MemoryBytesUsed = peakMem.Load()
	}
	return rows, true, ferr
}

func validateAdoptedRoaringSibAggs(
	aggs []typedAggAccum,
	numGroups int,
	specs []distinctSiblingAggSpec,
	kinds []siblingAggKind,
) bool {
	numSib := len(specs)
	if numSib == 0 || numGroups == 0 {
		return true
	}
	for si, sp := range specs {
		if kinds[si] != sibKindFloat64 || (sp.op != AggSum && sp.op != AggAvg) {
			continue
		}
		for g := 0; g < numGroups; g++ {
			acc := &aggs[g*numSib+si]
			if acc.count > 0 && !checkFloatTypedAggSafe(acc, 0, false) {
				return false
			}
		}
	}
	return true
}

func roaringBorrowedPayloadBytes(vals []Value) int64 {
	var extra int64
	for i := range vals {
		if (vals[i].Kind == KindString || vals[i].Kind == KindBytes) && len(vals[i].Bytes) > 0 {
			extra += int64(len(vals[i].Bytes))
		}
	}
	return extra
}

func (cp *CompiledPlan) finalizeRoaringDistinctGroups(
	ctx context.Context,
	totalGroups int,
	tupleCols int,
	fillGroup func(idx int, dst []Value, borrowed bool),
	maxMem int64,
	usedMem, peakMem *atomic.Int64,
	stats *ExecutionStats,
) ([]Row, error) {
	if totalGroups == 0 {
		return nil, nil
	}
	fillBorrowed := func(idx int, dst []Value) { fillGroup(idx, dst, true) }
	materializeOwned := func(idx int) []Value {
		row := make([]Value, tupleCols)
		fillGroup(idx, row, false)
		return row
	}
	if cp.canStreamGroupRows() {
		rem := maxMem
		if maxMem > 0 {
			rem = max(maxMem-usedMem.Load(), 1)
		}
		return cp.streamGroupedEntriesToSink(ctx, totalGroups, tupleCols, fillBorrowed, materializeOwned, rem, stats)
	}

	var matHeld int64
	defer func() {
		if matHeld > 0 {
			usedMem.Add(-matHeld)
			matHeld = 0
		}
	}()
	chargeMat := func(delta int64) error {
		if delta <= 0 {
			return nil
		}
		if !pairHashChargeMem(usedMem, peakMem, maxMem, delta) {
			return ErrMemoryLimitExceeded
		}
		matHeld += delta
		return nil
	}

	tupScratch := make([]Value, tupleCols)
	tupleFixedBytes := int64(tupleCols) * int64(unsafe.Sizeof(Value{}))
	materializeCharged := func(idx int, borrowedReady bool) ([]Value, error) {
		if !borrowedReady {
			fillGroup(idx, tupScratch, true)
		}
		need := tupleFixedBytes + roaringBorrowedPayloadBytes(tupScratch)
		if err := chargeMat(need); err != nil {
			return nil, err
		}
		return materializeOwned(idx), nil
	}

	emitCharged := func(filtered [][]Value) ([]Row, error) {
		if len(filtered) == 0 {
			return nil, nil
		}
		var emitHeld int64
		defer func() {
			if emitHeld > 0 {
				usedMem.Add(-emitHeld)
				emitHeld = 0
			}
		}()
		chargeEmit := func(delta int64) error {
			if delta <= 0 {
				return nil
			}
			if !pairHashChargeMem(usedMem, peakMem, maxMem, delta) {
				return ErrMemoryLimitExceeded
			}
			emitHeld += delta
			return nil
		}

		remScratch := maxMem
		if maxMem > 0 {
			remScratch = max(maxMem-usedMem.Load(), 1)
		}
		scratch := AcquireExecutorScratch(remScratch)
		defer scratch.Release()

		if err := chargeEmit(int64(len(filtered)) * int64(unsafe.Sizeof(Row{}))); err != nil {
			return nil, err
		}
		rows := make([]Row, 0, len(filtered))

		var distinctSeen map[uint64][][]Value
		if cp.plan.Distinct {
			distinctSeen = make(map[uint64][][]Value, min(len(filtered), 256))
		}
		for i, tup := range filtered {
			if i&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
			}
			var vals []Value
			if len(cp.postProject) > 0 {
				if err := chargeEmit(int64(len(cp.postProject)) * int64(unsafe.Sizeof(Value{}))); err != nil {
					return nil, err
				}
				vals = make([]Value, len(cp.postProject))
				for pi, pp := range cp.postProject {
					v, err := pp.expr.Eval(tup, RowMeta{}, &scratch.RowArena, cp.opts.NullSemantics)
					if err != nil {
						scratch.RowArena.Reset()
						return nil, err
					}
					extra := max(ValueApproxBytes(v)-int64(unsafe.Sizeof(Value{})), 0)
					if err := chargeEmit(extra); err != nil {
						scratch.RowArena.Reset()
						return nil, err
					}
					vals[pi] = CloneValueOwned(v)
					scratch.RowArena.Reset()
				}
			} else {
				// Unprojected output reuses tup directly (already accounted in matHeld).
				vals = tup
			}
			if cp.plan.Distinct {
				h := HashValueTuple(vals)
				dup := false
				for _, prev := range distinctSeen[h] {
					if len(prev) == len(vals) {
						same := true
						for vi := range vals {
							if !ValuesEqualForGroup(prev[vi], vals[vi], cp.opts.NullSemantics) {
								same = false
								break
							}
						}
						if same {
							dup = true
							break
						}
					}
				}
				if dup {
					continue
				}
				if err := chargeEmit(int64(unsafe.Sizeof([]Value{})) + 32); err != nil {
					return nil, err
				}
				distinctSeen[h] = append(distinctSeen[h], vals)
			}
			rows = append(rows, Row{
				Columns: cp.outputCols,
				Values:  vals,
			})
		}
		if cp.plan.Distinct {
			if cp.plan.Offset > 0 {
				if cp.plan.Offset >= len(rows) {
					return nil, nil
				}
				rows = rows[cp.plan.Offset:]
			}
			if cp.plan.Limit > 0 && len(rows) > cp.plan.Limit {
				rows = rows[:cp.plan.Limit]
			}
		}
		return rows, nil
	}

	if !cp.plan.Distinct && cp.plan.Limit > 0 {
		offset := max(cp.plan.Offset, 0)
		if cp.havingExpr == nil && offset >= totalGroups {
			return nil, nil
		}
		keep := totalGroups
		if offset < totalGroups && cp.plan.Limit < totalGroups-offset {
			keep = offset + cp.plan.Limit
		}

		// Fast path A: no ORDER BY, no HAVING, LIMIT < totalGroups.
		if len(cp.orderBy) == 0 && cp.havingExpr == nil && keep < totalGroups {
			outCount := keep - offset
			if err := chargeMat(int64(outCount) * int64(unsafe.Sizeof([]Value{}))); err != nil {
				return nil, err
			}
			selected := make([][]Value, 0, outCount)
			for i := offset; i < keep; i++ {
				row, err := materializeCharged(i, false)
				if err != nil {
					return nil, err
				}
				selected = append(selected, row)
			}
			return emitCharged(selected)
		}

		// Fast path B: ORDER BY + LIMIT where keep < totalGroups/4.
		if len(cp.orderBy) > 0 && keep > 0 && keep < totalGroups/4 {
			var heapHeld int64
			defer func() {
				if heapHeld > 0 {
					usedMem.Add(-heapHeld)
					heapHeld = 0
				}
			}()
			chargeHeap := func(delta int64) error {
				if delta == 0 {
					return nil
				}
				if delta > 0 {
					if !pairHashChargeMem(usedMem, peakMem, maxMem, delta) {
						return ErrMemoryLimitExceeded
					}
				} else {
					usedMem.Add(delta)
				}
				heapHeld += delta
				return nil
			}
			if err := chargeHeap(int64(keep) * int64(unsafe.Sizeof(topKGroupEntry{}))); err != nil {
				return nil, err
			}

			remScratch := maxMem
			if maxMem > 0 {
				remScratch = max(maxMem-usedMem.Load(), 1)
			}
			scratch := AcquireExecutorScratch(remScratch)
			defer scratch.Release()

			keyScratch := make([]Value, len(cp.orderBy))
			h := make([]topKGroupEntry, 0, keep)
			worse := func(i, j int) bool {
				return cp.compareTopKGroup(h[i].keys, h[i].entryIdx, h[j].keys, h[j].entryIdx) > 0
			}
			siftUp := func(i int) {
				for i > 0 {
					p := (i - 1) / 2
					if !worse(i, p) {
						break
					}
					h[i], h[p] = h[p], h[i]
					i = p
				}
			}
			siftDown := func(i int) {
				hn := len(h)
				for {
					l := 2*i + 1
					if l >= hn {
						break
					}
					best := l
					if r := l + 1; r < hn && worse(r, l) {
						best = r
					}
					if !worse(best, i) {
						break
					}
					h[i], h[best] = h[best], h[i]
					i = best
				}
			}

			for i := 0; i < totalGroups; i++ {
				if i&1023 == 0 {
					if err := ctx.Err(); err != nil {
						return nil, err
					}
				}
				fillBorrowed(i, tupScratch)
				if cp.havingExpr != nil {
					ok, err := cp.havingExpr.EvalBool(tupScratch, RowMeta{}, &scratch.RowArena, cp.opts.NullSemantics)
					if err != nil {
						return nil, err
					}
					scratch.RowArena.Reset()
					if !ok {
						continue
					}
				}
				for oi, ob := range cp.orderBy {
					v, err := ob.expr.Eval(tupScratch, RowMeta{}, &scratch.RowArena, cp.opts.NullSemantics)
					if err != nil {
						return nil, err
					}
					keyScratch[oi] = v
				}
				if len(h) < keep {
					var entryBytes int64
					for oi := range keyScratch {
						entryBytes += ValueApproxBytes(keyScratch[oi])
					}
					if err := chargeHeap(entryBytes); err != nil {
						scratch.RowArena.Reset()
						return nil, err
					}
					owned := make([]Value, len(cp.orderBy))
					for oi := range owned {
						owned[oi] = CloneValueOwned(keyScratch[oi])
					}
					scratch.RowArena.Reset()
					h = append(h, topKGroupEntry{entryIdx: i, keys: owned})
					siftUp(len(h) - 1)
					continue
				}
				if cp.compareTopKGroup(keyScratch, i, h[0].keys, h[0].entryIdx) < 0 {
					owned := h[0].keys
					var oldBytes, newBytes int64
					for oi := range owned {
						oldBytes += ValueApproxBytes(owned[oi])
						newBytes += ValueApproxBytes(keyScratch[oi])
					}
					if err := chargeHeap(newBytes - oldBytes); err != nil {
						scratch.RowArena.Reset()
						return nil, err
					}
					for oi := range owned {
						owned[oi] = CloneValueOwned(keyScratch[oi])
					}
					scratch.RowArena.Reset()
					h[0] = topKGroupEntry{entryIdx: i, keys: owned}
					siftDown(0)
				} else {
					scratch.RowArena.Reset()
				}
			}

			slices.SortFunc(h, func(a, b topKGroupEntry) int {
				return cp.compareTopKGroup(a.keys, a.entryIdx, b.keys, b.entryIdx)
			})
			if offset >= len(h) {
				return nil, nil
			}
			win := h[offset:]
			if len(win) > cp.plan.Limit {
				win = win[:cp.plan.Limit]
			}
			entryIdxs := make([]int, len(win))
			for i, item := range win {
				entryIdxs[i] = item.entryIdx
			}
			h = nil
			win = nil
			if heapHeld > 0 {
				usedMem.Add(-heapHeld)
				heapHeld = 0
			}
			if err := chargeMat(int64(len(entryIdxs)) * int64(unsafe.Sizeof([]Value{}))); err != nil {
				return nil, err
			}
			selected := make([][]Value, len(entryIdxs))
			for i, eIdx := range entryIdxs {
				row, err := materializeCharged(eIdx, false)
				if err != nil {
					return nil, err
				}
				selected[i] = row
			}
			return emitCharged(selected)
		}
	}

	// Full materialization branch (with borrowed HAVING pre-filtering).
	remScratch := maxMem
	if maxMem > 0 {
		remScratch = max(maxMem-usedMem.Load(), 1)
	}
	scratch := AcquireExecutorScratch(remScratch)
	defer scratch.Release()

	var filtered [][]Value
	var sliceCapCharged int64
	if cp.havingExpr == nil {
		sliceBytes := int64(totalGroups) * int64(unsafe.Sizeof([]Value{}))
		if err := chargeMat(sliceBytes); err != nil {
			return nil, err
		}
		sliceCapCharged = sliceBytes
		filtered = make([][]Value, 0, totalGroups)
	}
	for i := 0; i < totalGroups; i++ {
		if i&1023 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		fillBorrowed(i, tupScratch)
		if cp.havingExpr != nil {
			ok, err := cp.havingExpr.EvalBool(tupScratch, RowMeta{}, &scratch.RowArena, cp.opts.NullSemantics)
			if err != nil {
				return nil, err
			}
			scratch.RowArena.Reset()
			if !ok {
				continue
			}
			if len(filtered)+1 > cap(filtered) {
				nextCap := max(cap(filtered)*2, 64)
				if nextCap > totalGroups {
					nextCap = totalGroups
				}
				nextBytes := int64(nextCap) * int64(unsafe.Sizeof([]Value{}))
				if err := chargeMat(nextBytes - sliceCapCharged); err != nil {
					return nil, err
				}
				grown := make([][]Value, len(filtered), nextCap)
				copy(grown, filtered)
				filtered = grown
				sliceCapCharged = int64(cap(filtered)) * int64(unsafe.Sizeof([]Value{}))
			}
		}
		row, err := materializeCharged(i, true)
		if err != nil {
			return nil, err
		}
		filtered = append(filtered, row)
	}

	if len(cp.orderBy) > 0 && len(filtered) > 1 {
		var sortHeld int64
		defer func() {
			if sortHeld > 0 {
				usedMem.Add(-sortHeld)
				sortHeld = 0
			}
		}()
		chargeSort := func(delta int64) error {
			if delta <= 0 {
				return nil
			}
			if !pairHashChargeMem(usedMem, peakMem, maxMem, delta) {
				return ErrMemoryLimitExceeded
			}
			sortHeld += delta
			return nil
		}
		n := len(filtered)
		sortOverhead := int64(n) * (int64(unsafe.Sizeof([]Value{}))*2 + int64(unsafe.Sizeof(int(0))) + int64(len(cp.orderBy))*int64(unsafe.Sizeof(Value{})))
		if err := chargeSort(sortOverhead); err != nil {
			return nil, err
		}
		keys := make([][]Value, n)
		for i, tup := range filtered {
			if i&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
			}
			k := make([]Value, len(cp.orderBy))
			for oi, ob := range cp.orderBy {
				v, err := ob.expr.Eval(tup, RowMeta{}, &scratch.RowArena, cp.opts.NullSemantics)
				if err != nil {
					scratch.RowArena.Reset()
					return nil, err
				}
				extra := max(ValueApproxBytes(v)-int64(unsafe.Sizeof(Value{})), 0)
				if err := chargeSort(extra); err != nil {
					scratch.RowArena.Reset()
					return nil, err
				}
				k[oi] = CloneValueOwned(v)
				scratch.RowArena.Reset()
			}
			keys[i] = k
		}
		idxs := make([]int, n)
		for i := range idxs {
			idxs[i] = i
		}
		slices.SortStableFunc(idxs, func(a, b int) int {
			ka, kb := keys[a], keys[b]
			for oi, ob := range cp.orderBy {
				c := CompareForSort(ka[oi], kb[oi], cp.opts.NullSemantics, ob.desc, ob.nullsLast)
				if c != 0 {
					return c
				}
			}
			return 0
		})
		ordered := make([][]Value, n)
		for i, idx := range idxs {
			ordered[i] = filtered[idx]
		}
		filtered = ordered
		keys = nil
		idxs = nil
		// ordered replaces filtered (same slice size); refund transient keys + idxs + key payloads before emit.
		if sortHeld > 0 {
			usedMem.Add(-sortHeld)
			sortHeld = 0
		}
	}

	if !cp.plan.Distinct {
		if cp.plan.Offset > 0 {
			if cp.plan.Offset >= len(filtered) {
				return nil, nil
			}
			filtered = filtered[cp.plan.Offset:]
		}
		if cp.plan.Limit > 0 && len(filtered) > cp.plan.Limit {
			filtered = filtered[:cp.plan.Limit]
		}
	}

	return emitCharged(filtered)
}
