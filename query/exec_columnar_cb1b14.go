package query

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"strings"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/zeebo/xxh3"
	"treedb.dev/collections"
	"treedb.dev/internal/queryspill"
)

// Test & observability knobs for CB1B-14 (#2577) columnar GROUP BY fast paths:
//   - T1: widening numeric fnCast unwrapping in AVG/SUM/MIN/MAX/COUNT (q084)
//   - T2: queryspill.Store hash-partitioned multi-COUNT(DISTINCT) with inline 1-2 value fast slots (q095)
//   - T3: queryspill.Store hash-partitioned string/date MIN/MAX GROUP BY fallback (q064)
var (
	cb1b14ForceDisable        atomic.Bool
	cb1b14PartExecHits        atomic.Int64
	cb1b14PartSpillBytes      atomic.Int64
	cb1b14PartRecursiveSplits atomic.Int64
)

// ============================================================================
// T1: Widening Numeric fnCast Unwrapping for Columnar Aggregates (q084)
// ============================================================================

type cb1b14AggCastMode uint8

const (
	cb1b14AggCastIdentity     cb1b14AggCastMode = iota
	cb1b14AggCastIntToFloat64                   // float64(col.Int64s[r])
	cb1b14AggCastIntToFloat32                   // float64(float32(col.Int64s[r]))
)

// unwrapCB1B14NumericAggCast unwraps infallible numeric widening CAST(col AS target)
// inside scalar aggregates (AVG, SUM, MIN, MAX, COUNT) under SQL null semantics.
func unwrapCB1B14NumericAggCast(
	e *CompiledExpr,
	nCols int,
	colTypeAt func(slot int) (collections.ColumnStoreValueType, bool),
	sem NullSemantics,
) (slot int, mode cb1b14AggCastMode, isFloatOut bool, ok bool) {
	if cb1b14ForceDisable.Load() || sem != NullSemanticsSQL || e == nil || e.kind != ExprFunc || e.fn != fnCast || len(e.args) != 2 {
		return -1, cb1b14AggCastIdentity, false, false
	}
	arg, targetLit := e.args[0], e.args[1]
	if arg == nil || arg.kind != ExprFieldRef || len(arg.subPath) != 0 || arg.slotIdx < 0 || arg.slotIdx >= nCols {
		return -1, cb1b14AggCastIdentity, false, false
	}
	if targetLit == nil || targetLit.kind != ExprLiteral || targetLit.lit.Kind != KindString {
		return -1, cb1b14AggCastIdentity, false, false
	}
	vt, valid := colTypeAt(arg.slotIdx)
	if !valid || vt == collections.ColumnStoreValueUint64 {
		return -1, cb1b14AggCastIdentity, false, false
	}
	upperTarget := strings.ToUpper(strings.TrimSpace(targetLit.lit.AsStringUnsafe()))
	if upperTarget == "" || strings.HasSuffix(upperTarget, "[]") {
		return -1, cb1b14AggCastIdentity, false, false
	}
	base, mods, err := parseQueryCastTarget(upperTarget)
	if err != nil || len(mods) > 0 {
		return -1, cb1b14AggCastIdentity, false, false
	}
	switch base {
	case "FLOAT", "FLOAT8", "FLOAT64", "DOUBLE", "DOUBLE PRECISION", "NUMERIC", "DECIMAL":
		if isRadixFloatColumnType(vt) {
			return arg.slotIdx, cb1b14AggCastIdentity, true, true
		}
		if isRoaringAnyIntType(vt) {
			return arg.slotIdx, cb1b14AggCastIntToFloat64, true, true
		}
	case "FLOAT4", "REAL":
		if vt == collections.ColumnStoreValueFloat32 {
			return arg.slotIdx, cb1b14AggCastIdentity, true, true
		}
		if isRoaringAnyIntType(vt) {
			return arg.slotIdx, cb1b14AggCastIntToFloat32, true, true
		}
	case "INT2", "SMALLINT", "INT", "INT4", "INTEGER", "INT8", "INT64", "BIGINT":
		if !isRoaringAnyIntType(vt) {
			return -1, cb1b14AggCastIdentity, false, false
		}
		bitSize := 64
		switch base {
		case "INT2", "SMALLINT":
			bitSize = 16
		case "INT", "INT4", "INTEGER":
			bitSize = 32
		}
		lo, hi := radixIntColumnBounds(vt)
		minB, maxB := signedBitBounds(bitSize)
		if lo >= minB && hi <= maxB {
			return arg.slotIdx, cb1b14AggCastIdentity, false, true
		}
	}
	return -1, cb1b14AggCastIdentity, false, false
}

// ============================================================================
// T2 & T3: queryspill.Store Partitioned Multi-COUNT(DISTINCT) & String MIN/MAX
// ============================================================================

type cb1b14DistKind uint8

const (
	cb1b14DistNarrowU32 cb1b14DistKind = iota + 1
	cb1b14DistInt64
	cb1b14DistString
)

type cb1b14DistSpec struct {
	colSlot   int
	aggIdxs   []int
	kind      cb1b14DistKind
	signBit   uint64
	staticLo  uint64
	staticMax uint64
}

type cb1b14PartPlan struct {
	keySlots      []int
	distinctCols  []cb1b14DistSpec
	siblingAggs   []distinctSiblingAggSpec
	virtualCols   []cb1b11VColSpec
	fastFilter    []columnarFastPred
	residualExprs []*CompiledExpr
	residualConds []*cb1b11CondNode
	zonePreds     []collections.ColumnZonePredicate
	hasFastFilter bool
}

func (cp *CompiledPlan) compileCB1B14PartGroupByPlan(allowAllShapes bool) (cb1b14PartPlan, bool) {
	if cb1b14ForceDisable.Load() {
		return cb1b14PartPlan{}, false
	}
	if !cp.hasGroupBy || cp.col == nil || len(cp.columnarFields) == 0 || len(cp.groupKeys) == 0 || len(cp.groupKeys) > 4 || len(cp.groupAggs) == 0 {
		return cb1b14PartPlan{}, false
	}
	if len(cp.preProject) != 0 || cp.opts.NullSemantics != NullSemanticsSQL || compiledExprHasDictRangePred(cp.filterExpr) {
		return cb1b14PartPlan{}, false
	}
	cachedLayout, err := cp.col.CachedTypedStorageLayout()
	if err != nil || cachedLayout == nil || !cachedLayout.Layout.Enabled || len(cachedLayout.Layout.Fields) == 0 {
		return cb1b14PartPlan{}, false
	}
	sc, sok := newCB1B11SchemaCtx(cp)
	if !sok {
		return cb1b14PartPlan{}, false
	}
	numPhys := len(cp.columnarFields)
	fieldAt := func(slot int) (collections.TypedStorageField, bool) {
		if slot < 0 || slot >= numPhys {
			return collections.TypedStorageField{}, false
		}
		f, ok := cachedLayout.FieldByNameOrPath(cp.columnarFields[slot])
		if !ok && slot < len(cp.projectedFields) {
			f, ok = cachedLayout.FieldByNameOrPath(cp.projectedFields[slot])
		}
		if !ok || f.Owner != collections.TypedStorageOwnerColumnPart || f.ValueType == collections.ColumnStoreValueUint64 {
			return collections.TypedStorageField{}, false
		}
		return f, true
	}
	colTypeAt := func(slot int) (collections.ColumnStoreValueType, bool) {
		f, ok := fieldAt(slot)
		if !ok {
			return "", false
		}
		return f.ValueType, true
	}

	var plan cb1b14PartPlan
	if cp.filterExpr != nil {
		var hasFallible, fok bool
		plan.fastFilter, plan.residualExprs, plan.residualConds, hasFallible, fok = sc.splitSchemaValidatedFilter(cp.filterExpr)
		if !fok {
			return cb1b14PartPlan{}, false
		}
		plan.zonePreds = sc.extractValidatedZonePreds(cp, hasFallible)
		plan.hasFastFilter = len(plan.fastFilter) > 0
	}

	addVCol := func(spec cb1b11VColSpec) (int, bool) {
		if len(plan.virtualCols) >= 16 {
			return -1, false
		}
		slot := numPhys + len(plan.virtualCols)
		plan.virtualCols = append(plan.virtualCols, spec)
		return slot, true
	}

	plan.keySlots = make([]int, len(cp.groupKeys))
	for i, gk := range cp.groupKeys {
		ke := gk.expr
		if ke == nil {
			return cb1b14PartPlan{}, false
		}
		if ke.kind == ExprFieldRef && len(ke.subPath) == 0 && ke.slotIdx >= 0 && ke.slotIdx < numPhys {
			kf, ok := fieldAt(ke.slotIdx)
			if !ok {
				return cb1b14PartPlan{}, false
			}
			if !isRoaringAnyIntType(kf.ValueType) && kf.ValueType != collections.ColumnStoreValueString && kf.ValueType != collections.ColumnStoreValueBool {
				return cb1b14PartPlan{}, false
			}
			if len(cp.groupKeys) == 1 && kf.ValueType == collections.ColumnStoreValueBool {
				// 1-key bool has <= 3 groups; in-memory executors handle it trivially.
				if !allowAllShapes {
					return cb1b14PartPlan{}, false
				}
			}
			plan.keySlots[i] = ke.slotIdx
			continue
		}
		if ts, tok := sc.matchTrimExpr(ke); tok {
			vSlot, vok := addVCol(cb1b11VColSpec{kind: cb1b11VColTrimString, trimSpec: ts})
			if !vok {
				return cb1b14PartPlan{}, false
			}
			plan.keySlots[i] = vSlot
			continue
		}
		if ie, iok := sc.compileIntExpr(ke, 0); iok {
			vSlot, vok := addVCol(cb1b11VColSpec{kind: cb1b11VColIntExpr, intExpr: ie})
			if !vok {
				return cb1b14PartPlan{}, false
			}
			plan.keySlots[i] = vSlot
			continue
		}
		return cb1b14PartPlan{}, false
	}

	distinctBySlot := make(map[int]int)
	hasStringMinMax := false
	hasFloatSumAvg := false

	for i, a := range cp.groupAggs {
		switch a.op {
		case AggCountStar:
			if len(plan.siblingAggs) >= 16 {
				return cb1b14PartPlan{}, false
			}
			plan.siblingAggs = append(plan.siblingAggs, distinctSiblingAggSpec{
				aggIdx:  i,
				op:      AggCountStar,
				colSlot: -1,
			})
		case AggCount, AggSum, AggAvg, AggMin, AggMax:
			if len(plan.siblingAggs) >= 16 || a.expr == nil {
				return cb1b14PartPlan{}, false
			}
			ae := a.expr
			if ae.kind == ExprFieldRef && len(ae.subPath) == 0 && ae.slotIdx >= 0 && ae.slotIdx < numPhys {
				sf, ok := fieldAt(ae.slotIdx)
				if !ok {
					return cb1b14PartPlan{}, false
				}
				if a.op != AggCount {
					isInt := isRoaringAnyIntType(sf.ValueType)
					isFlt := isRadixFloatColumnType(sf.ValueType)
					switch a.op {
					case AggSum, AggAvg:
						if !isInt && !isFlt {
							return cb1b14PartPlan{}, false
						}
						if isFlt {
							hasFloatSumAvg = true
						}
					case AggMin, AggMax:
						if isInt || isFlt {
							// numeric
						} else if sf.ValueType == collections.ColumnStoreValueString {
							hasStringMinMax = true
						} else {
							return cb1b14PartPlan{}, false
						}
					}
				}
				plan.siblingAggs = append(plan.siblingAggs, distinctSiblingAggSpec{
					aggIdx:  i,
					op:      a.op,
					colSlot: ae.slotIdx,
				})
				continue
			}
			if cSlot, cMode, isFltOut, cok := unwrapCB1B14NumericAggCast(ae, numPhys, colTypeAt, cp.opts.NullSemantics); cok {
				if isFltOut && cMode == cb1b14AggCastIdentity && (a.op == AggSum || a.op == AggAvg) {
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
			if (a.op == AggCount || a.op == AggMin || a.op == AggMax) && sc != nil {
				if target, fCond, hasF, uok := sc.unwrapFilteredDistinct(ae); uok && hasF {
					if ts, tok := sc.matchStrOperand(target); tok {
						vSlot, vok := addVCol(cb1b11VColSpec{kind: cb1b11VColTrimString, trimSpec: ts, filterCond: fCond})
						if !vok {
							return cb1b14PartPlan{}, false
						}
						if a.op == AggMin || a.op == AggMax {
							hasStringMinMax = true
						}
						plan.siblingAggs = append(plan.siblingAggs, distinctSiblingAggSpec{
							aggIdx:  i,
							op:      a.op,
							colSlot: vSlot,
						})
						continue
					}
					if a.op == AggCount {
						if ie, iok := sc.compileIntExpr(target, 0); iok {
							vSlot, vok := addVCol(cb1b11VColSpec{kind: cb1b11VColIntExpr, intExpr: ie, filterCond: fCond})
							if !vok {
								return cb1b14PartPlan{}, false
							}
							plan.siblingAggs = append(plan.siblingAggs, distinctSiblingAggSpec{
								aggIdx:  i,
								op:      a.op,
								colSlot: vSlot,
							})
							continue
						}
					}
				}
				if ts, tok := sc.matchTrimExpr(ae); tok {
					vSlot, vok := addVCol(cb1b11VColSpec{kind: cb1b11VColTrimString, trimSpec: ts})
					if !vok {
						return cb1b14PartPlan{}, false
					}
					if a.op == AggMin || a.op == AggMax {
						hasStringMinMax = true
					}
					plan.siblingAggs = append(plan.siblingAggs, distinctSiblingAggSpec{
						aggIdx:  i,
						op:      a.op,
						colSlot: vSlot,
					})
					continue
				}
			}
			if ie, iok := sc.compileIntExpr(ae, 0); iok {
				vSlot, vok := addVCol(cb1b11VColSpec{kind: cb1b11VColIntExpr, intExpr: ie})
				if !vok {
					return cb1b14PartPlan{}, false
				}
				plan.siblingAggs = append(plan.siblingAggs, distinctSiblingAggSpec{
					aggIdx:  i,
					op:      a.op,
					colSlot: vSlot,
				})
				continue
			}
			return cb1b14PartPlan{}, false

		case AggCountDistinct:
			target, fCond, hasDistFilter, uok := sc.unwrapFilteredDistinct(a.expr)
			if !uok || target == nil {
				return cb1b14PartPlan{}, false
			}
			if !hasDistFilter && target.kind == ExprFieldRef && len(target.subPath) == 0 && target.slotIdx >= 0 && target.slotIdx < numPhys {
				slot := target.slotIdx
				if existingIdx, exists := distinctBySlot[slot]; exists {
					plan.distinctCols[existingIdx].aggIdxs = append(plan.distinctCols[existingIdx].aggIdxs, i)
					continue
				}
				if len(plan.distinctCols) >= 8 {
					return cb1b14PartPlan{}, false
				}
				df, ok := fieldAt(slot)
				if !ok {
					return cb1b14PartPlan{}, false
				}
				spec := cb1b14DistSpec{colSlot: slot, aggIdxs: []int{i}}
				switch {
				case isRoaringNarrowIntType(df.ValueType):
					spec.kind = cb1b14DistNarrowU32
					switch df.ValueType {
					case collections.ColumnStoreValueUint8, collections.ColumnStoreValueUint16, collections.ColumnStoreValueUint32:
					default:
						spec.signBit = uint64(1) << 63
					}
					lo, hi := radixIntColumnBounds(df.ValueType)
					loU := uint64(lo) ^ spec.signBit
					hiU := uint64(hi) ^ spec.signBit
					spec.staticLo = loU
					spec.staticMax = hiU - loU
				case df.ValueType == collections.ColumnStoreValueInt64:
					spec.kind = cb1b14DistInt64
				case df.ValueType == collections.ColumnStoreValueString:
					spec.kind = cb1b14DistString
				default:
					return cb1b14PartPlan{}, false
				}
				distinctBySlot[slot] = len(plan.distinctCols)
				plan.distinctCols = append(plan.distinctCols, spec)
				continue
			}
			if len(plan.distinctCols) >= 8 {
				return cb1b14PartPlan{}, false
			}
			if ts, tok := sc.matchStrOperand(target); tok {
				vSlot, vok := addVCol(cb1b11VColSpec{kind: cb1b11VColTrimString, trimSpec: ts, filterCond: fCond})
				if !vok {
					return cb1b14PartPlan{}, false
				}
				plan.distinctCols = append(plan.distinctCols, cb1b14DistSpec{
					colSlot: vSlot,
					aggIdxs: []int{i},
					kind:    cb1b14DistString,
				})
				continue
			}
			if ie, iok := sc.compileIntExpr(target, 0); iok {
				vSlot, vok := addVCol(cb1b11VColSpec{kind: cb1b11VColIntExpr, intExpr: ie, filterCond: fCond})
				if !vok {
					return cb1b14PartPlan{}, false
				}
				spec := cb1b14DistSpec{colSlot: vSlot, aggIdxs: []int{i}, kind: cb1b14DistInt64}
				if !ie.allNull {
					sBit := uint64(1) << 63
					loU := uint64(ie.minVal) ^ sBit
					hiU := uint64(ie.maxVal) ^ sBit
					if hiU >= loU && hiU-loU <= math.MaxUint32-1 {
						spec.kind = cb1b14DistNarrowU32
						spec.signBit = sBit
						spec.staticLo = loU
						spec.staticMax = hiU - loU
					}
				}
				plan.distinctCols = append(plan.distinctCols, spec)
				continue
			}
			return cb1b14PartPlan{}, false

		default:
			return cb1b14PartPlan{}, false
		}
	}

	if (cp.opts.MaxScanDocs > 0 || cp.canStreamGroupRowsNoDistinct()) && hasFloatSumAvg {
		return cb1b14PartPlan{}, false
	}
	if !allowAllShapes && len(plan.distinctCols) < 2 && (!hasStringMinMax || cp.opts.MaxMemoryBytes <= 0) {
		return cb1b14PartPlan{}, false
	}
	return plan, true
}

const (
	cb1b14CompactStrSetStructBytes = int64(unsafe.Sizeof(cb1b14CompactStrSet{}))
	cb1b14WideSetPtrBytes          = int64(unsafe.Sizeof((*roaringWideU64Set)(nil)))
	cb1b14StrSetPtrBytes           = int64(unsafe.Sizeof((*cb1b14CompactStrSet)(nil)))
	cb1b14TypedAggAccumBytes       = int64(unsafe.Sizeof(typedAggAccum{}))
)

func newCB1B14SpillStore(numParts, maxOpenWriters int, maxMem int64, curMem, peakMem *atomic.Int64, parentDir string) *queryspill.Store {
	return queryspill.NewWithMaxOpen(
		numParts,
		maxOpenWriters,
		maxMem,
		curMem,
		peakMem,
		parentDir,
		queryspill.WithErrMemoryLimit(ErrMemoryLimitExceeded),
		queryspill.WithTempDirPrefix("treedb-cb1b14-spill-*"),
		queryspill.WithOnSpillDir(func(dir string) {
			if hooks := pairDistinctSpillHooks.Load(); hooks != nil && hooks.onSpillDir != nil {
				hooks.onSpillDir(dir)
			}
			if hooks := cb1b2SpillHooks.Load(); hooks != nil && hooks.onSpillDir != nil {
				hooks.onSpillDir(dir)
			}
		}),
	)
}

// cb1b14CompactStrSet is a budgeted open-addressed distinct byte-string set
// used only for the <1% of groups exceeding 2 inline distinct string values.
type cb1b14CompactStrSet struct {
	tags      []uint8
	slotIdx   []int32
	hashes    []uint64
	spans     []uint64 // low 32 = offset, high 32 = length
	arena     []byte
	limit     int
	accounted int64
}

func (s *cb1b14CompactStrSet) approxBytes() int64 {
	if s == nil {
		return 0
	}
	return int64(len(s.tags))*5 + int64(cap(s.hashes))*16 + int64(cap(s.arena)) + cb1b14CompactStrSetStructBytes
}

func (s *cb1b14CompactStrSet) release(mem *pairDistMemTracker) {
	if s == nil {
		return
	}
	if s.accounted > 0 {
		mem.release(s.accounted)
		s.accounted = 0
	}
	s.tags = nil
	s.slotIdx = nil
	s.hashes = nil
	s.spans = nil
	s.arena = nil
}

func (s *cb1b14CompactStrSet) insertCharged(b []byte, h uint64, mem *pairDistMemTracker) error {
	tag := bytesKeyTag(h)
	if len(s.tags) == 0 {
		const initCap = 16
		initArena := max(len(b)*2, 32)
		need := int64(initCap)*5 + int64(8)*16 + int64(initArena) + cb1b14CompactStrSetStructBytes
		if !mem.reserve(need) {
			return ErrMemoryLimitExceeded
		}
		s.tags = make([]uint8, initCap)
		s.slotIdx = make([]int32, initCap)
		s.hashes = make([]uint64, 0, 8)
		s.spans = make([]uint64, 0, 8)
		s.arena = make([]byte, 0, initArena)
		s.limit = (initCap * 7) / 10
		s.accounted = need
	}
	mask := uint64(len(s.tags) - 1)
	pos := h & mask
	for {
		tg := s.tags[pos]
		if tg == 0 {
			break
		}
		if tg == tag {
			idx := s.slotIdx[pos]
			if s.hashes[idx] == h {
				sp := s.spans[idx]
				off, blen := uint32(sp), uint32(sp>>32)
				if int(blen) == len(b) && bytes.Equal(s.arena[off:off+blen], b) {
					return nil
				}
			}
		}
		pos = (pos + 1) & mask
	}
	if uint64(len(s.arena))+uint64(len(b)) > math.MaxUint32 {
		return collections.ErrColumnQueryPlanUnsupported
	}
	projTags := len(s.tags)
	if len(s.hashes) >= s.limit {
		projTags *= 2
	}
	projHashes := cap(s.hashes)
	if len(s.hashes)+1 > projHashes {
		projHashes = max(projHashes*2, len(s.hashes)+1)
	}
	projArena := cap(s.arena)
	if len(s.arena)+len(b) > projArena {
		projArena = max(projArena*2, len(s.arena)+len(b))
	}
	projBytes := int64(projTags)*5 + int64(projHashes)*16 + int64(projArena) + cb1b14CompactStrSetStructBytes
	if delta := projBytes - s.accounted; delta > 0 {
		if !mem.reserve(delta) {
			return ErrMemoryLimitExceeded
		}
		s.accounted = projBytes
	}
	if len(s.hashes) >= s.limit {
		newCap := len(s.tags) * 2
		newTags := make([]uint8, newCap)
		newSlots := make([]int32, newCap)
		newMask := uint64(newCap - 1)
		for i, oh := range s.hashes {
			ot := bytesKeyTag(oh)
			p := oh & newMask
			for newTags[p] != 0 {
				p = (p + 1) & newMask
			}
			newTags[p] = ot
			newSlots[p] = int32(i)
		}
		s.tags = newTags
		s.slotIdx = newSlots
		s.limit = (newCap * 7) / 10
		mask = newMask
		pos = h & mask
		for s.tags[pos] != 0 {
			pos = (pos + 1) & mask
		}
	}
	idx := len(s.hashes)
	s.tags[pos] = tag
	s.slotIdx[pos] = int32(idx)
	s.hashes = append(s.hashes, h)
	off := uint32(len(s.arena))
	s.arena = append(s.arena, b...)
	s.spans = append(s.spans, uint64(off)|(uint64(len(b))<<32))
	actual := s.approxBytes()
	if actual > s.accounted {
		if !mem.reserve(actual - s.accounted) {
			return ErrMemoryLimitExceeded
		}
		s.accounted = actual
	} else if actual < s.accounted {
		mem.release(s.accounted - actual)
		s.accounted = actual
	}
	return nil
}

// cb1b14ColDistAccum stores per-group distinct values for one distinct column
// inside a single Phase-2 partition:
//   - states[gid] == 0: 0 values
//   - states[gid] == 1: 1 inline value at v0[gid]
//   - states[gid] == 2: 2 inline values at v0[gid], v1[gid]
//   - states[gid] == 3: promoted overflow set at index int(v0[gid])
//   - states[gid] == 4: finalized cardinality stored in v0[gid]
//
// For string columns, inline v0/v1 store (uint64(off) | (uint64(len) << 32)) into inlineArena.
type cb1b14ColDistAccum struct {
	kind          cb1b14DistKind
	states        []uint8
	v0            []uint64
	v1            []uint64
	slicesBytes   int64
	inlineArena   []byte
	narrowOver    []roaringColAccum
	narrowOverMem int64
	wideOver      []*roaringWideU64Set
	wideOverMem   int64
	strOver       []*cb1b14CompactStrSet
	strOverMem    int64
}

func (c *cb1b14ColDistAccum) release(mem *pairDistMemTracker) {
	for i := range c.narrowOver {
		c.narrowOver[i].releaseAll(mem.cur)
	}
	c.narrowOver = nil
	if c.narrowOverMem > 0 {
		mem.release(c.narrowOverMem)
		c.narrowOverMem = 0
	}
	for i := range c.wideOver {
		c.wideOver[i].release(mem.cur)
	}
	c.wideOver = nil
	if c.wideOverMem > 0 {
		mem.release(c.wideOverMem)
		c.wideOverMem = 0
	}
	for i := range c.strOver {
		c.strOver[i].release(mem)
	}
	c.strOver = nil
	if c.strOverMem > 0 {
		mem.release(c.strOverMem)
		c.strOverMem = 0
	}
	if cap(c.inlineArena) > 0 {
		mem.release(int64(cap(c.inlineArena)))
	}
	c.inlineArena = nil
	if c.slicesBytes > 0 {
		mem.release(c.slicesBytes)
		c.slicesBytes = 0
	}
	c.states = nil
	c.v0 = nil
	c.v1 = nil
}

func (c *cb1b14ColDistAccum) ensureGID(gid int, mem *pairDistMemTracker) error {
	if gid < len(c.states) {
		return nil
	}
	if gid < cap(c.states) {
		n := gid + 1
		c.states = c.states[:n]
		c.v0 = c.v0[:n]
		c.v1 = c.v1[:n]
		return nil
	}
	oldBytes := c.slicesBytes
	minCap := gid + 1
	newCap := max(cap(c.states)*2, max(minCap, 64))
	newBytes := int64(newCap) * 17 // 1B state + 8B v0 + 8B v1
	if !mem.reserve(newBytes) {
		if newCap == minCap {
			return ErrMemoryLimitExceeded
		}
		newCap = minCap
		newBytes = int64(newCap) * 17
		if !mem.reserve(newBytes) {
			return ErrMemoryLimitExceeded
		}
	}
	ns := make([]uint8, minCap, newCap)
	copy(ns, c.states)
	nv0 := make([]uint64, minCap, newCap)
	copy(nv0, c.v0)
	nv1 := make([]uint64, minCap, newCap)
	copy(nv1, c.v1)
	c.states = ns
	c.v0 = nv0
	c.v1 = nv1
	if oldBytes > 0 {
		mem.release(oldBytes)
	}
	c.slicesBytes = newBytes
	actual := int64(cap(c.states)) + int64(cap(c.v0))*8 + int64(cap(c.v1))*8
	if actual > c.slicesBytes {
		if !mem.reserve(actual - c.slicesBytes) {
			return ErrMemoryLimitExceeded
		}
		c.slicesBytes = actual
	} else if actual < c.slicesBytes {
		mem.release(c.slicesBytes - actual)
		c.slicesBytes = actual
	}
	return nil
}

func (c *cb1b14ColDistAccum) addU64(gid int, u uint64, mem *pairDistMemTracker) error {
	st := c.states[gid]
	switch st {
	case 0:
		c.v0[gid] = u
		c.states[gid] = 1
		return nil
	case 1:
		if c.v0[gid] == u {
			return nil
		}
		c.v1[gid] = u
		c.states[gid] = 2
		return nil
	case 2:
		a, b := c.v0[gid], c.v1[gid]
		if u == a || u == b {
			return nil
		}
		if c.kind == cb1b14DistNarrowU32 {
			if len(c.narrowOver) == cap(c.narrowOver) {
				newCap := max(cap(c.narrowOver)*2, 16)
				delta := int64(newCap)*roaringColAccumSize - c.narrowOverMem
				if delta > 0 && !mem.reserve(delta) {
					return ErrMemoryLimitExceeded
				}
				grown := make([]roaringColAccum, len(c.narrowOver), newCap)
				copy(grown, c.narrowOver)
				c.narrowOver = grown
				c.narrowOverMem += delta
			}
			ovIdx := len(c.narrowOver)
			c.narrowOver = append(c.narrowOver, roaringColAccum{})
			acc := &c.narrowOver[ovIdx]
			if err := acc.add(uint32(a), mem.cur, mem.peak, mem.maxMem); err != nil {
				return err
			}
			if err := acc.add(uint32(b), mem.cur, mem.peak, mem.maxMem); err != nil {
				return err
			}
			if err := acc.add(uint32(u), mem.cur, mem.peak, mem.maxMem); err != nil {
				return err
			}
			c.v0[gid] = uint64(ovIdx)
			c.states[gid] = 3
			return nil
		}
		if len(c.wideOver) == cap(c.wideOver) {
			newCap := max(cap(c.wideOver)*2, 16)
			delta := int64(newCap)*cb1b14WideSetPtrBytes - c.wideOverMem
			if delta > 0 && !mem.reserve(delta) {
				return ErrMemoryLimitExceeded
			}
			grown := make([]*roaringWideU64Set, len(c.wideOver), newCap)
			copy(grown, c.wideOver)
			c.wideOver = grown
			c.wideOverMem += delta
		}
		ws, err := newRoaringWideU64SetCharged(16, mem.cur, mem.peak, mem.maxMem)
		if err != nil {
			return err
		}
		if err := ws.insertCharged(a, mem.cur, mem.peak, mem.maxMem); err != nil {
			ws.release(mem.cur)
			return err
		}
		if err := ws.insertCharged(b, mem.cur, mem.peak, mem.maxMem); err != nil {
			ws.release(mem.cur)
			return err
		}
		if err := ws.insertCharged(u, mem.cur, mem.peak, mem.maxMem); err != nil {
			ws.release(mem.cur)
			return err
		}
		ovIdx := len(c.wideOver)
		c.wideOver = append(c.wideOver, ws)
		c.v0[gid] = uint64(ovIdx)
		c.states[gid] = 3
		return nil
	default:
		ovIdx := int(c.v0[gid])
		if c.kind == cb1b14DistNarrowU32 {
			return c.narrowOver[ovIdx].add(uint32(u), mem.cur, mem.peak, mem.maxMem)
		}
		return c.wideOver[ovIdx].insertCharged(u, mem.cur, mem.peak, mem.maxMem)
	}
}

func (c *cb1b14ColDistAccum) addBytes(gid int, b []byte, mem *pairDistMemTracker) error {
	st := c.states[gid]
	switch st {
	case 0:
		off, blen, fits, err := appendArenaStr(&c.inlineArena, b, mem.maxMem, mem.cur, mem.peak)
		if err != nil {
			return err
		}
		if !fits {
			return collections.ErrColumnQueryPlanUnsupported
		}
		c.v0[gid] = uint64(off) | (uint64(blen) << 32)
		c.states[gid] = 1
		return nil
	case 1:
		sp0 := c.v0[gid]
		off0, len0 := uint32(sp0), uint32(sp0>>32)
		if int(len0) == len(b) && bytes.Equal(c.inlineArena[off0:off0+len0], b) {
			return nil
		}
		off, blen, fits, err := appendArenaStr(&c.inlineArena, b, mem.maxMem, mem.cur, mem.peak)
		if err != nil {
			return err
		}
		if !fits {
			return collections.ErrColumnQueryPlanUnsupported
		}
		c.v1[gid] = uint64(off) | (uint64(blen) << 32)
		c.states[gid] = 2
		return nil
	case 2:
		sp0, sp1 := c.v0[gid], c.v1[gid]
		off0, len0 := uint32(sp0), uint32(sp0>>32)
		if int(len0) == len(b) && bytes.Equal(c.inlineArena[off0:off0+len0], b) {
			return nil
		}
		off1, len1 := uint32(sp1), uint32(sp1>>32)
		if int(len1) == len(b) && bytes.Equal(c.inlineArena[off1:off1+len1], b) {
			return nil
		}
		if len(c.strOver) == cap(c.strOver) {
			newCap := max(cap(c.strOver)*2, 16)
			delta := int64(newCap)*cb1b14StrSetPtrBytes - c.strOverMem
			if delta > 0 && !mem.reserve(delta) {
				return ErrMemoryLimitExceeded
			}
			grown := make([]*cb1b14CompactStrSet, len(c.strOver), newCap)
			copy(grown, c.strOver)
			c.strOver = grown
			c.strOverMem += delta
		}
		ss := &cb1b14CompactStrSet{}
		b0 := c.inlineArena[off0 : off0+len0]
		b1 := c.inlineArena[off1 : off1+len1]
		if err := ss.insertCharged(b0, xxh3.Hash(b0), mem); err != nil {
			ss.release(mem)
			return err
		}
		if err := ss.insertCharged(b1, xxh3.Hash(b1), mem); err != nil {
			ss.release(mem)
			return err
		}
		if err := ss.insertCharged(b, xxh3.Hash(b), mem); err != nil {
			ss.release(mem)
			return err
		}
		ovIdx := len(c.strOver)
		c.strOver = append(c.strOver, ss)
		c.v0[gid] = uint64(ovIdx)
		c.states[gid] = 3
		return nil
	default:
		ovIdx := int(c.v0[gid])
		return c.strOver[ovIdx].insertCharged(b, xxh3.Hash(b), mem)
	}
}

func (c *cb1b14ColDistAccum) finalizeGID(gid int, mem *pairDistMemTracker) error {
	if gid >= len(c.states) || c.states[gid] == 4 {
		return nil
	}
	cnt, err := c.cardinality(gid, mem)
	if err != nil {
		return err
	}
	if c.states[gid] == 3 {
		ovIdx := int(c.v0[gid])
		switch c.kind {
		case cb1b14DistInt64:
			c.wideOver[ovIdx].release(mem.cur)
		case cb1b14DistString:
			c.strOver[ovIdx].release(mem)
		}
	}
	c.v0[gid] = uint64(cnt)
	c.states[gid] = 4
	return nil
}

func (c *cb1b14ColDistAccum) cardinality(gid int, mem *pairDistMemTracker) (int64, error) {
	if gid >= len(c.states) {
		return 0, nil
	}
	st := c.states[gid]
	if st <= 2 {
		return int64(st), nil
	}
	if st == 4 {
		return int64(c.v0[gid]), nil
	}
	ovIdx := int(c.v0[gid])
	switch c.kind {
	case cb1b14DistNarrowU32:
		return c.narrowOver[ovIdx].countSingleAndRelease(mem.cur, mem.peak, mem.maxMem)
	case cb1b14DistInt64:
		return int64(c.wideOver[ovIdx].count), nil
	case cb1b14DistString:
		return int64(len(c.strOver[ovIdx].hashes)), nil
	default:
		return 0, nil
	}
}

// cb1b14SpillSchema holds the locked column kinds for encoding & decoding
// binary records in queryspill.Store.
type cb1b14SpillSchema struct {
	keyKinds   []collections.ProjectedColumnKind
	sibKinds   []siblingAggKind
	singleIntK bool
	singleStrK bool
	numKeys    int
	numDist    int
	numSib     int
	plan       cb1b14PartPlan
	sem        NullSemantics
	exactSum   bool
}

type cb1b14DecodedRec struct {
	keyHash   uint64
	keyNull   bool
	keyI64    int64
	keyBytes  []byte
	distNull  uint8
	distU64   [8]uint64
	distBytes [8][]byte
	sibMask   uint16
	sibU64    [16]uint64
	sibBytes  [16][]byte
	rawBytes  []byte
	nextOff   int
}

func (s *cb1b14SpillSchema) decodeRecord(chunk []byte, off int) (cb1b14DecodedRec, error) {
	var rec cb1b14DecodedRec
	start := off
	if off+9 > len(chunk) {
		return rec, fmt.Errorf("query: truncated cb1b14 spill record header at %d/%d", off, len(chunk))
	}
	rec.keyHash = binary.LittleEndian.Uint64(chunk[off : off+8])
	flags := chunk[off+8]
	off += 9
	rec.keyNull = (flags & 1) != 0
	if !rec.keyNull {
		if s.singleIntK {
			if off+8 > len(chunk) {
				return rec, fmt.Errorf("query: truncated cb1b14 int64 key")
			}
			rec.keyI64 = int64(binary.LittleEndian.Uint64(chunk[off : off+8]))
			off += 8
		} else {
			if off+4 > len(chunk) {
				return rec, fmt.Errorf("query: truncated cb1b14 key length")
			}
			kl := int(binary.LittleEndian.Uint32(chunk[off : off+4]))
			off += 4
			if kl < 0 || off+kl > len(chunk) {
				return rec, fmt.Errorf("query: truncated cb1b14 key bytes")
			}
			rec.keyBytes = chunk[off : off+kl]
			off += kl
		}
	}
	if s.numDist > 0 {
		if off+1 > len(chunk) {
			return rec, fmt.Errorf("query: truncated cb1b14 distinct null mask")
		}
		rec.distNull = chunk[off]
		off++
		for di := 0; di < s.numDist; di++ {
			if (rec.distNull & (uint8(1) << di)) != 0 {
				continue
			}
			switch s.plan.distinctCols[di].kind {
			case cb1b14DistNarrowU32:
				if off+4 > len(chunk) {
					return rec, fmt.Errorf("query: truncated cb1b14 u32 distinct val")
				}
				rec.distU64[di] = uint64(binary.LittleEndian.Uint32(chunk[off : off+4]))
				off += 4
			case cb1b14DistInt64:
				if off+8 > len(chunk) {
					return rec, fmt.Errorf("query: truncated cb1b14 i64 distinct val")
				}
				rec.distU64[di] = binary.LittleEndian.Uint64(chunk[off : off+8])
				off += 8
			case cb1b14DistString:
				if off+4 > len(chunk) {
					return rec, fmt.Errorf("query: truncated cb1b14 str distinct len")
				}
				vl := int(binary.LittleEndian.Uint32(chunk[off : off+4]))
				off += 4
				if vl < 0 || off+vl > len(chunk) {
					return rec, fmt.Errorf("query: truncated cb1b14 str distinct bytes")
				}
				rec.distBytes[di] = chunk[off : off+vl]
				off += vl
			}
		}
	}
	if s.numSib > 0 {
		if off+2 > len(chunk) {
			return rec, fmt.Errorf("query: truncated cb1b14 sib mask")
		}
		rec.sibMask = binary.LittleEndian.Uint16(chunk[off : off+2])
		off += 2
		for si := 0; si < s.numSib; si++ {
			if (rec.sibMask & (uint16(1) << si)) == 0 {
				continue
			}
			switch s.sibKinds[si] {
			case sibKindCountOnly:
				// +1 count encoded by presence bit alone.
			case sibKindInt64, sibKindFloat64:
				if off+8 > len(chunk) {
					return rec, fmt.Errorf("query: truncated cb1b14 numeric sib val")
				}
				rec.sibU64[si] = binary.LittleEndian.Uint64(chunk[off : off+8])
				off += 8
			case sibKindString:
				if off+4 > len(chunk) {
					return rec, fmt.Errorf("query: truncated cb1b14 str sib len")
				}
				sl := int(binary.LittleEndian.Uint32(chunk[off : off+4]))
				off += 4
				if sl < 0 || off+sl > len(chunk) {
					return rec, fmt.Errorf("query: truncated cb1b14 str sib bytes")
				}
				rec.sibBytes[si] = chunk[off : off+sl]
				off += sl
			}
		}
	}
	rec.rawBytes = chunk[start:off]
	rec.nextOff = off
	return rec, nil
}

func accumCB1B14SiblingRec(
	acc *typedAggAccum,
	op AggOp,
	kind siblingAggKind,
	u64 uint64,
	b []byte,
	strArena *[]byte,
	sem NullSemantics,
	mem *pairDistMemTracker,
) (bool, error) {
	switch kind {
	case sibKindCountOnly:
		acc.count++
	case sibKindInt64:
		v := int64(u64)
		switch op {
		case AggSum, AggAvg:
			acc.addInt(v)
		case AggMin:
			if acc.count == 0 || v < acc.ext {
				acc.ext = v
			}
			acc.count++
		case AggMax:
			if acc.count == 0 || v > acc.ext {
				acc.ext = v
			}
			acc.count++
		}
	case sibKindFloat64:
		v := math.Float64frombits(u64)
		switch op {
		case AggSum, AggAvg:
			if v == v {
				acc.setFloatSum(acc.floatSum() + v)
				acc.setFloatAbsSum(acc.floatAbsSum() + math.Abs(v))
				acc.count++
				if !checkFloatTypedAggSafe(acc, 0, false) {
					return false, nil
				}
			}
		case AggMin:
			if acc.count == 0 {
				acc.setFloatExt(v)
				acc.hasNaN = v != v
			} else if !acc.hasNaN && v == v {
				if v < acc.floatExt() {
					acc.setFloatExt(v)
				}
			} else if cmp, ok := CompareValues(Float64Value(v), Float64Value(acc.floatExt()), sem); ok && cmp < 0 {
				acc.setFloatExt(v)
				acc.hasNaN = v != v
			}
			acc.count++
		case AggMax:
			if acc.count == 0 {
				acc.setFloatExt(v)
				acc.hasNaN = v != v
			} else if !acc.hasNaN && v == v {
				if v > acc.floatExt() {
					acc.setFloatExt(v)
				}
			} else if cmp, ok := CompareValues(Float64Value(v), Float64Value(acc.floatExt()), sem); ok && cmp > 0 {
				acc.setFloatExt(v)
				acc.hasNaN = v != v
			}
			acc.count++
		}
	case sibKindString:
		if acc.count == 0 {
			off, blen, fits, err := appendArenaStr(strArena, b, mem.maxMem, mem.cur, mem.peak)
			if err != nil || !fits {
				return fits, err
			}
			acc.setStrRange(off, blen)
			acc.count = 1
		} else {
			off, blen := acc.strRange()
			cur := (*strArena)[off : off+blen]
			cmp := bytes.Compare(b, cur)
			if (op == AggMin && cmp < 0) || (op == AggMax && cmp > 0) {
				if len(b) <= int(blen) {
					copy((*strArena)[off:off+uint32(len(b))], b)
					acc.setStrRange(off, uint32(len(b)))
				} else {
					nOff, nLen, fits, err := appendArenaStr(strArena, b, mem.maxMem, mem.cur, mem.peak)
					if err != nil || !fits {
						return fits, err
					}
					acc.setStrRange(nOff, nLen)
				}
			}
			acc.count++
		}
	}
	return true, nil
}

type cb1b14PartTable struct {
	schema       *cb1b14SpillSchema
	mem          *pairDistMemTracker
	intKeys      *int64TypedGroupTable
	intKeysBytes int64
	hasNullInt   bool
	nullIntGID   int
	byteKeys     *bytesKeyTypedGroupTable
	byteKeysMem  int64
	numGroups    int
	sibAggs      []typedAggAccum
	sibAggsBytes int64
	sibStrArena  []byte
	distCols     []cb1b14ColDistAccum
}

func newCB1B14PartTable(schema *cb1b14SpillSchema, mem *pairDistMemTracker) (*cb1b14PartTable, error) {
	t := &cb1b14PartTable{
		schema:   schema,
		mem:      mem,
		distCols: make([]cb1b14ColDistAccum, schema.numDist),
	}
	for di := 0; di < schema.numDist; di++ {
		t.distCols[di].kind = schema.plan.distinctCols[di].kind
	}
	if schema.singleIntK {
		t.intKeys = acquireInt64TypedGroupTable(64, 0, mem.maxMem/4)
		nb := t.intKeys.approxBytes()
		if !mem.reserve(nb) {
			releaseInt64TypedGroupTable(t.intKeys)
			t.intKeys = nil
			return nil, ErrMemoryLimitExceeded
		}
		t.intKeysBytes = nb
	} else {
		t.byteKeys = acquireBytesKeyTypedGroupTable(64, 0, mem.maxMem/4)
		nb := t.byteKeys.approxBytes()
		if !mem.reserve(nb) {
			releaseBytesKeyTypedGroupTable(t.byteKeys)
			t.byteKeys = nil
			return nil, ErrMemoryLimitExceeded
		}
		t.byteKeysMem = nb
	}
	return t, nil
}

func (t *cb1b14PartTable) release() {
	if t == nil {
		return
	}
	for di := range t.distCols {
		t.distCols[di].release(t.mem)
	}
	t.distCols = nil
	if t.sibAggsBytes > 0 {
		t.mem.release(t.sibAggsBytes)
		t.sibAggsBytes = 0
	}
	t.sibAggs = nil
	if cap(t.sibStrArena) > 0 {
		t.mem.release(int64(cap(t.sibStrArena)))
	}
	t.sibStrArena = nil
	if t.intKeys != nil {
		if t.intKeysBytes > 0 {
			t.mem.release(t.intKeysBytes)
			t.intKeysBytes = 0
		}
		releaseInt64TypedGroupTable(t.intKeys)
		t.intKeys = nil
	}
	if t.byteKeys != nil {
		if t.byteKeysMem > 0 {
			t.mem.release(t.byteKeysMem)
			t.byteKeysMem = 0
		}
		releaseBytesKeyTypedGroupTable(t.byteKeys)
		t.byteKeys = nil
	}
}

func (t *cb1b14PartTable) ensureGroupSlots(gid int) error {
	if gid >= t.numGroups {
		t.numGroups = gid + 1
	}
	for di := range t.distCols {
		if err := t.distCols[di].ensureGID(gid, t.mem); err != nil {
			return err
		}
	}
	if t.schema.numSib > 0 {
		need := (gid + 1) * t.schema.numSib
		if need > len(t.sibAggs) {
			if need > cap(t.sibAggs) {
				oldBytes := t.sibAggsBytes
				newCap := max(cap(t.sibAggs)*2, max(need, 64*t.schema.numSib))
				newBytes := int64(newCap) * cb1b14TypedAggAccumBytes
				if !t.mem.reserve(newBytes) {
					if newCap == need {
						return ErrMemoryLimitExceeded
					}
					newCap = need
					newBytes = int64(newCap) * cb1b14TypedAggAccumBytes
					if !t.mem.reserve(newBytes) {
						return ErrMemoryLimitExceeded
					}
				}
				grown := make([]typedAggAccum, need, newCap)
				copy(grown, t.sibAggs)
				t.sibAggs = grown
				if oldBytes > 0 {
					t.mem.release(oldBytes)
				}
				t.sibAggsBytes = newBytes
				actual := int64(cap(t.sibAggs)) * cb1b14TypedAggAccumBytes
				if actual > t.sibAggsBytes {
					if !t.mem.reserve(actual - t.sibAggsBytes) {
						return ErrMemoryLimitExceeded
					}
					t.sibAggsBytes = actual
				} else if actual < t.sibAggsBytes {
					t.mem.release(t.sibAggsBytes - actual)
					t.sibAggsBytes = actual
				}
			} else {
				t.sibAggs = t.sibAggs[:need]
			}
		}
	}
	return nil
}

func (t *cb1b14PartTable) consumeRec(rec *cb1b14DecodedRec) (bool, error) {
	var gid int
	if t.schema.singleIntK {
		if rec.keyNull {
			if !t.hasNullInt {
				t.nullIntGID = 0
				t.hasNullInt = true
				if err := t.ensureGroupSlots(0); err != nil {
					return true, err
				}
			}
			gid = 0
		} else {
			idx, _, err := t.intKeys.findOrInsertCharged(rec.keyI64, &t.intKeysBytes, t.mem.maxMem, t.mem.cur, t.mem.peak)
			if err != nil {
				return true, err
			}
			// Slot 0 is dedicated to the NULL group key so non-null keys stably occupy idx+1.
			gid = idx + 1
			if err := t.ensureGroupSlots(gid); err != nil {
				return true, err
			}
		}
	} else {
		var (
			idx  int
			fits bool
			err  error
		)
		if rec.keyNull {
			idx, _, err = t.byteKeys.findOrInsertNullCharged(&t.byteKeysMem, t.mem.maxMem, t.mem.cur, t.mem.peak)
			fits = true
		} else {
			idx, _, fits, err = t.byteKeys.findOrInsertBytesCharged(rec.keyBytes, rec.keyHash, &t.byteKeysMem, t.mem.maxMem, t.mem.cur, t.mem.peak)
		}
		if err != nil {
			return true, err
		}
		if !fits {
			return false, nil
		}
		gid = idx
		if err := t.ensureGroupSlots(gid); err != nil {
			return true, err
		}
	}

	for di := 0; di < t.schema.numDist; di++ {
		if (rec.distNull & (uint8(1) << di)) != 0 {
			continue
		}
		if t.distCols[di].kind == cb1b14DistString {
			if err := t.distCols[di].addBytes(gid, rec.distBytes[di], t.mem); err != nil {
				return true, err
			}
		} else {
			if err := t.distCols[di].addU64(gid, rec.distU64[di], t.mem); err != nil {
				return true, err
			}
		}
	}

	if t.schema.numSib > 0 && rec.sibMask != 0 {
		base := gid * t.schema.numSib
		for si := 0; si < t.schema.numSib; si++ {
			if (rec.sibMask & (uint16(1) << si)) == 0 {
				continue
			}
			sp := t.schema.plan.siblingAggs[si]
			safe, err := accumCB1B14SiblingRec(
				&t.sibAggs[base+si],
				sp.op,
				t.schema.sibKinds[si],
				rec.sibU64[si],
				rec.sibBytes[si],
				&t.sibStrArena,
				t.schema.sem,
				t.mem,
			)
			if err != nil || !safe {
				return safe, err
			}
		}
	}
	return true, nil
}

func (cp *CompiledPlan) tryExecColumnarCB1B14PartitionedGroupBy(
	ctx context.Context,
	workers int,
	maxMem int64,
	maxScan int64,
	allowAllShapes bool,
	stats *ExecutionStats,
) ([]Row, bool, error) {
	p, ok := cp.compileCB1B14PartGroupByPlan(allowAllShapes)
	if !ok {
		return nil, false, nil
	}
	if maxMem > 0 && maxMem < cb1b2MinSpillBudgetBytes {
		return nil, true, ErrMemoryLimitExceeded
	}

	p1Workers, numParts, partBufCap := choosePairDistinctSpillLayout(workers, maxMem)
	partShift := 64 - bits.Len(uint(numParts-1))

	var (
		scanCount          atomic.Int64
		usedMem            atomic.Int64
		peakMem            atomic.Int64
		workerFlushes      atomic.Int64
		fallbackHit        atomic.Bool
		schemaReady        atomic.Bool
		schemaMu           sync.Mutex
		schema             cb1b14SpillSchema
		spilledBytesTotal  int64
		spilledChunksTotal int64
		partsProcessed     int64
		recKeySplits       int64
		distElemSplits     int64
	)
	mem := pairDistMemTracker{cur: &usedMem, peak: &peakMem, maxMem: maxMem}

	spillStore := newCB1B14SpillStore(numParts, pairDistinctSpillMaxOpenWriters, maxMem, &usedMem, &peakMem, "")
	defer spillStore.Close()

	type p1Worker struct {
		vcols       cb1b11VColWorkerState
		partLUTs    columnarPartLUTCache
		bufs        [][]byte
		bufMem      []int64
		recs        []int
		keyBuf      []byte
		keyBufMem   int64
		recBuf      []byte
		recBufMem   int64
		sliceHdrMem int64
	}
	wStates := make([]p1Worker, p1Workers)
	wStatesHdr := int64(p1Workers) * 256
	if !mem.reserve(wStatesHdr) {
		return nil, true, ErrMemoryLimitExceeded
	}
	for i := range wStates {
		wStates[i].partLUTs.setMemoryBudget(&usedMem, maxMem)
	}
	releaseP1 := func() {
		for i := range wStates {
			w := &wStates[i]
			w.vcols.release(&usedMem)
			w.partLUTs.release()
			for pi := range w.bufs {
				if w.bufMem[pi] > 0 {
					mem.release(w.bufMem[pi])
					w.bufMem[pi] = 0
				}
				w.bufs[pi] = nil
			}
			w.bufs = nil
			w.bufMem = nil
			w.recs = nil
			if w.sliceHdrMem > 0 {
				mem.release(w.sliceHdrMem)
				w.sliceHdrMem = 0
			}
			if w.keyBufMem > 0 {
				mem.release(w.keyBufMem)
				w.keyBufMem = 0
			}
			w.keyBuf = nil
			if w.recBufMem > 0 {
				mem.release(w.recBufMem)
				w.recBufMem = 0
			}
			w.recBuf = nil
		}
		if wStatesHdr > 0 {
			mem.release(wStatesHdr)
			wStatesHdr = 0
		}
	}
	defer releaseP1()

	flushWorkerPart := func(w *p1Worker, pi int) error {
		if w.recs[pi] == 0 {
			return nil
		}
		data := w.bufs[pi]
		cnt := w.recs[pi]
		w.bufs[pi] = data[:0]
		w.recs[pi] = 0
		workerFlushes.Add(1)
		return spillStore.AppendChunk(pi, data, cnt)
	}
	flushWorkerLargest := func(w *p1Worker) error {
		bestPI := -1
		bestLen := 0
		for pi, b := range w.bufs {
			if w.recs[pi] > 0 && len(b) > bestLen {
				bestLen = len(b)
				bestPI = pi
			}
		}
		if bestPI < 0 {
			return nil
		}
		return flushWorkerPart(w, bestPI)
	}
	appendRec := func(w *p1Worker, pi int, rec []byte) error {
		if len(rec) > partBufCap {
			if err := flushWorkerPart(w, pi); err != nil {
				return err
			}
			if maxMem > 0 && int64(len(rec)) > maxMem/2 {
				return ErrMemoryLimitExceeded
			}
			return spillStore.AppendChunk(pi, rec, 1)
		}
		if w.recs[pi] > 0 && len(w.bufs[pi])+len(rec) > partBufCap {
			if err := flushWorkerPart(w, pi); err != nil {
				return err
			}
		}
		need := len(w.bufs[pi]) + len(rec)
		if need > cap(w.bufs[pi]) {
			newCap := max(cap(w.bufs[pi])*2, 256)
			if newCap > partBufCap {
				newCap = partBufCap
			}
			if newCap < need {
				newCap = need
			}
			delta := int64(newCap - cap(w.bufs[pi]))
			if !mem.reserve(delta) {
				if err := flushWorkerLargest(w); err != nil {
					return err
				}
				if err := spillStore.DropWriterBuffers(); err != nil {
					return err
				}
				if !mem.reserve(delta) {
					return spillStore.AppendChunk(pi, rec, 1)
				}
			}
			nb := make([]byte, len(w.bufs[pi]), newCap)
			copy(nb, w.bufs[pi])
			w.bufs[pi] = nb
			w.bufMem[pi] = int64(newCap)
		}
		w.bufs[pi] = append(w.bufs[pi], rec...)
		w.recs[pi]++
		return nil
	}

	dictReqs := cp.computeGroupByDictRequirements(p.fastFilter, p.residualExprs, false)
	zonePreds, dictReqs := stripLightDictZonePreds(p.zonePreds, dictReqs, maxScan)
	bindColumnarFastPredsToZone(p.fastFilter, cp.columnarFields, zonePreds)

	var filterOnlyCols []bool
	if p.hasFastFilter && len(zonePreds) > 0 {
		nonFilterSlots := make(map[int]bool, len(cp.columnarFields))
		for _, re := range p.residualExprs {
			collectCompiledExprSlots(re, nonFilterSlots)
		}
		for _, gk := range cp.groupKeys {
			collectCompiledExprSlots(gk.expr, nonFilterSlots)
		}
		for _, a := range cp.groupAggs {
			collectCompiledExprSlots(a.expr, nonFilterSlots)
		}
		for _, ks := range p.keySlots {
			if ks >= 0 && ks < len(cp.columnarFields) {
				nonFilterSlots[ks] = true
			}
		}
		for _, dc := range p.distinctCols {
			if dc.colSlot >= 0 && dc.colSlot < len(cp.columnarFields) {
				nonFilterSlots[dc.colSlot] = true
			}
		}
		for _, sa := range p.siblingAggs {
			if sa.colSlot >= 0 && sa.colSlot < len(cp.columnarFields) {
				nonFilterSlots[sa.colSlot] = true
			}
		}
		filterOnlyCols = computeColumnarFilterOnlyColumns(
			cp.col.MetaView(),
			cp.projectedFields,
			cp.columnarFields,
			p.fastFilter,
			zonePreds,
			NullSemanticsSQL,
			nonFilterSlots,
		)
	}

	var preFilter *columnarPreFilterSpec
	if p.hasFastFilter {
		preFilter = buildColumnarPreFilterSpec(cp.columnarFields, cp.filterExpr, p.fastFilter, NullSemanticsSQL, p1Workers, false)
		preFilter.setMemoryBudget(&usedMem, maxMem)
		preFilter.setCollectSurvivors(true)
		defer preFilter.release()
	}

	scanOpts := collections.ColumnarBatchScanOptions{
		EnforceRLS:                    true,
		Workers:                       p1Workers,
		ZonePredicates:                zonePreds,
		FilterOnlyColumns:             filterOnlyCols,
		DictRequirements:              dictReqs,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
		ZeroCopyGranules:              preFilter == nil,
		AcceptDictCodesU32:            wantAcceptDictCodesU32(),
		PreFilterColumns:              preFilter.preFilterColumns(),
	}
	if preFilter != nil {
		scanOpts.PreFilterGranule = preFilter.makePreFilterGranuleFn(ctx, &scanCount, maxScan, nil)
	}

	lockOrValidateBatch := func(batch *collections.ProjectedColumnBatch) bool {
		n := batch.Rows
		validateOne := func(s *cb1b14SpillSchema) bool {
			for ki, slot := range p.keySlots {
				if slot >= len(batch.Columns) || batch.Columns[slot].Kind != s.keyKinds[ki] {
					return false
				}
				kc := &batch.Columns[slot]
				switch kc.Kind {
				case collections.ProjectedColumnInt64:
					if len(kc.Int64s) != n {
						return false
					}
				case collections.ProjectedColumnString:
					if (kc.DictBytes != nil || len(kc.DictOffsets) > 1 || kc.Dict != nil) && len(kc.DictCodes) != n && len(kc.DictCodesU32) != n {
						return false
					}
					if kc.DictBytes == nil && len(kc.DictOffsets) <= 1 && kc.Dict == nil && len(kc.Strings) != n {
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
			for _, dc := range p.distinctCols {
				if dc.colSlot >= len(batch.Columns) {
					return false
				}
				vc := &batch.Columns[dc.colSlot]
				if dc.kind == cb1b14DistString {
					if vc.Kind != collections.ProjectedColumnString {
						return false
					}
				} else if vc.Kind != collections.ProjectedColumnInt64 || len(vc.Int64s) != n {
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
				if s.sibKinds[si] == sibKindCountOnly {
					continue
				}
				if sp.castMode != cb1b14AggCastIdentity {
					if sc.Kind != collections.ProjectedColumnInt64 || len(sc.Int64s) != n {
						return false
					}
					continue
				}
				switch s.sibKinds[si] {
				case sibKindInt64:
					if sc.Kind != collections.ProjectedColumnInt64 || len(sc.Int64s) != n {
						return false
					}
				case sibKindFloat64:
					if sc.Kind != collections.ProjectedColumnFloat64 || len(sc.Float64s) != n {
						return false
					}
				case sibKindString:
					if sc.Kind != collections.ProjectedColumnString {
						return false
					}
				}
			}
			return true
		}

		if schemaReady.Load() {
			return validateOne(&schema)
		}
		schemaMu.Lock()
		defer schemaMu.Unlock()
		if schemaReady.Load() {
			return validateOne(&schema)
		}
		kk := make([]collections.ProjectedColumnKind, len(p.keySlots))
		for ki, slot := range p.keySlots {
			if slot >= len(batch.Columns) {
				return false
			}
			kk[ki] = batch.Columns[slot].Kind
		}
		sk := make([]siblingAggKind, len(p.siblingAggs))
		for si, sp := range p.siblingAggs {
			if sp.op == AggCountStar || sp.op == AggCount {
				sk[si] = sibKindCountOnly
				continue
			}
			if sp.colSlot >= len(batch.Columns) {
				return false
			}
			if sp.castMode != cb1b14AggCastIdentity {
				sk[si] = sibKindFloat64
				continue
			}
			switch batch.Columns[sp.colSlot].Kind {
			case collections.ProjectedColumnInt64:
				sk[si] = sibKindInt64
			case collections.ProjectedColumnFloat64:
				sk[si] = sibKindFloat64
			case collections.ProjectedColumnString:
				if sp.op != AggMin && sp.op != AggMax {
					return false
				}
				sk[si] = sibKindString
			default:
				return false
			}
		}
		cand := cb1b14SpillSchema{
			keyKinds:   kk,
			sibKinds:   sk,
			singleIntK: len(p.keySlots) == 1 && kk[0] == collections.ProjectedColumnInt64,
			singleStrK: len(p.keySlots) == 1 && kk[0] == collections.ProjectedColumnString,
			numKeys:    len(p.keySlots),
			numDist:    len(p.distinctCols),
			numSib:     len(p.siblingAggs),
			plan:       p,
			sem:        NullSemanticsSQL,
			exactSum:   cp.opts.ExactIntSumString,
		}
		if !validateOne(&cand) {
			return false
		}
		schema = cand
		schemaReady.Store(true)
		return true
	}

	scanStats, scanErr := cp.col.ScanProjectedColumnsParallel(ctx, cp.columnarFields, scanOpts, func(workerID int, batch *collections.ProjectedColumnBatch) error {
		if workerID < 0 || workerID >= p1Workers {
			return collections.ErrColumnQueryPlanUnsupported
		}
		if fallbackHit.Load() {
			return errUnnestEarlyStop
		}
		if preFilter == nil {
			vis := columnarBatchVisibleRows(batch)
			if n := scanCount.Add(vis); maxScan > 0 && n > maxScan {
				return ErrScanLimitExceeded
			}
		}
		if batch.Rows == 0 {
			return nil
		}
		w := &wStates[workerID]
		if w.bufs == nil {
			hdrBytes := int64(numParts) * (24 + 8 + 8)
			if !mem.reserve(hdrBytes) {
				return ErrMemoryLimitExceeded
			}
			w.bufs = make([][]byte, numParts)
			w.bufMem = make([]int64, numParts)
			w.recs = make([]int, numParts)
			w.sliceHdrMem = hdrBytes
		}

		var matched []int
		useMatched := false
		if p.hasFastFilter && !allColumnarFastPredsAlwaysTrue(batch, p.fastFilter, NullSemanticsSQL) {
			if preMatched, ok := preFilter.consumePreFilteredRows(workerID, batch); ok {
				matched = preMatched
				useMatched = true
			} else {
				luts, order, allTrue, impossible, valid := w.partLUTs.evalActiveLUTs(batch, p.fastFilter, NullSemanticsSQL)
				if berr := w.partLUTs.takeBudgetErr(); berr != nil {
					return berr
				}
				if !valid {
					fallbackHit.Store(true)
					return errUnnestEarlyStop
				}
				if impossible {
					return nil
				}
				if !allTrue {
					selBuf, serr := w.vcols.eval.ensureSelRows(batch.Rows, maxMem, &usedMem, &peakMem)
					if serr != nil {
						return serr
					}
					matched = evalColumnarDictFilterMaskWithLUTs(batch, p.fastFilter, luts, order, selBuf)
					useMatched = true
				}
			}
			if useMatched && len(matched) == 0 {
				return nil
			}
		}

		if len(p.residualConds) > 0 {
			if useMatched {
				wi := 0
				for _, r := range matched {
					keep := true
					for _, rc := range p.residualConds {
						tri, cerr := w.vcols.eval.evalCondTriRow(batch, rc, r, maxMem, &usedMem, &peakMem)
						if cerr != nil {
							return cerr
						}
						if tri != 1 {
							keep = false
							break
						}
					}
					if keep {
						matched[wi] = r
						wi++
					}
				}
				matched = matched[:wi]
			} else {
				dst, serr := w.vcols.eval.ensureSelRows(batch.Rows, maxMem, &usedMem, &peakMem)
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
						tri, cerr := w.vcols.eval.evalCondTriRow(batch, rc, r, maxMem, &usedMem, &peakMem)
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
				useMatched = true
			}
			if len(matched) == 0 {
				return nil
			}
		}

		evalBatch := batch
		var localBatch collections.ProjectedColumnBatch
		if len(p.virtualCols) > 0 {
			vCols, verr := w.vcols.prepareBatch(batch, len(cp.columnarFields), p.virtualCols, useMatched, matched, maxMem, &usedMem, &peakMem)
			if verr != nil {
				return verr
			}
			localBatch = *batch
			localBatch.Columns = vCols
			evalBatch = &localBatch
		}

		if !lockOrValidateBatch(evalBatch) {
			fallbackHit.Store(true)
			return errUnnestEarlyStop
		}

		encodeRow := func(r int) error {
			var (
				keyHash  uint64
				keyNull  bool
				keyI64   int64
				keyBytes []byte
			)
			switch {
			case schema.singleIntK:
				kc := &evalBatch.Columns[p.keySlots[0]]
				if columnarRowIsNullOrMissing(kc, r) {
					keyNull = true
					keyHash = pairDistinctSpillNullKeyHash
				} else {
					keyI64 = kc.Int64s[r]
					keyHash = fmix64(uint64(keyI64))
				}
			case schema.singleStrK:
				kc := &evalBatch.Columns[p.keySlots[0]]
				if columnarRowIsNullOrMissing(kc, r) {
					keyNull = true
					keyHash = pairDistinctSpillNullKeyHash
				} else {
					b, ok := readColumnStringBytes(kc, r)
					if !ok {
						keyNull = true
						keyHash = pairDistinctSpillNullKeyHash
					} else {
						keyBytes = b
						keyHash = xxh3.Hash(b)
					}
				}
			default:
				var needKey int64
				for ki, slot := range p.keySlots {
					kc := &evalBatch.Columns[slot]
					if columnarRowIsNullOrMissing(kc, r) {
						needKey++
						continue
					}
					switch schema.keyKinds[ki] {
					case collections.ProjectedColumnInt64:
						needKey += 9
					case collections.ProjectedColumnBool:
						needKey += 2
					case collections.ProjectedColumnString:
						b, ok := readColumnStringBytes(kc, r)
						if !ok {
							needKey++
						} else {
							needKey += 5 + int64(len(b))
						}
					}
				}
				if uint64(needKey) > math.MaxUint32 || (maxMem > 0 && needKey > maxMem/2) {
					return ErrMemoryLimitExceeded
				}
				if needKey > w.keyBufMem {
					if !mem.reserve(needKey - w.keyBufMem) {
						return ErrMemoryLimitExceeded
					}
					w.keyBuf = make([]byte, 0, int(needKey))
					w.keyBufMem = needKey
				}
				var eok bool
				w.keyBuf, eok = encodeMultiKeyRow(w.keyBuf, evalBatch, p.keySlots, schema.keyKinds, r)
				if !eok {
					fallbackHit.Store(true)
					return errUnnestEarlyStop
				}
				keyBytes = w.keyBuf
				keyHash = xxh3.Hash(keyBytes)
			}

			est := uint64(9)
			if !keyNull {
				if schema.singleIntK {
					est += 8
				} else {
					if uint64(len(keyBytes)) > math.MaxUint32 {
						return ErrMemoryLimitExceeded
					}
					est += 4 + uint64(len(keyBytes))
				}
			}

			var (
				distNull  uint8
				distU64   [8]uint64
				distBytes [8][]byte
			)
			if schema.numDist > 0 {
				est++
				for di, dc := range p.distinctCols {
					vc := &evalBatch.Columns[dc.colSlot]
					if columnarRowIsNullOrMissing(vc, r) {
						distNull |= uint8(1) << di
						continue
					}
					switch dc.kind {
					case cb1b14DistNarrowU32:
						u := (uint64(vc.Int64s[r]) ^ dc.signBit) - dc.staticLo
						if u > dc.staticMax {
							fallbackHit.Store(true)
							return errUnnestEarlyStop
						}
						distU64[di] = u
						est += 4
					case cb1b14DistInt64:
						distU64[di] = uint64(vc.Int64s[r])
						est += 8
					case cb1b14DistString:
						b, ok := readColumnStringBytes(vc, r)
						if !ok {
							distNull |= uint8(1) << di
							continue
						}
						if uint64(len(b)) > math.MaxUint32 {
							return ErrMemoryLimitExceeded
						}
						distBytes[di] = b
						est += 4 + uint64(len(b))
					}
				}
			}

			var (
				sibMask  uint16
				sibU64   [16]uint64
				sibBytes [16][]byte
			)
			if schema.numSib > 0 {
				est += 2
				for si, sp := range p.siblingAggs {
					if sp.op == AggCountStar {
						sibMask |= uint16(1) << si
						continue
					}
					sc := &evalBatch.Columns[sp.colSlot]
					if columnarRowIsNullOrMissing(sc, r) {
						continue
					}
					switch schema.sibKinds[si] {
					case sibKindCountOnly:
						if sc.Kind == collections.ProjectedColumnString {
							if _, ok := readColumnStringBytes(sc, r); !ok {
								continue
							}
						}
						sibMask |= uint16(1) << si
					case sibKindInt64:
						sibMask |= uint16(1) << si
						sibU64[si] = uint64(sc.Int64s[r])
						est += 8
					case sibKindFloat64:
						var fv float64
						switch sp.castMode {
						case cb1b14AggCastIntToFloat64:
							fv = float64(sc.Int64s[r])
						case cb1b14AggCastIntToFloat32:
							fv = float64(float32(sc.Int64s[r]))
						default:
							fv = sc.Float64s[r]
						}
						if (sp.op == AggSum || sp.op == AggAvg) && (math.IsNaN(fv) || math.IsInf(fv, 0) || math.Abs(fv) > maxSafeFloatPartSum) {
							fallbackHit.Store(true)
							return errUnnestEarlyStop
						}
						sibMask |= uint16(1) << si
						sibU64[si] = math.Float64bits(fv)
						est += 8
					case sibKindString:
						b, ok := readColumnStringBytes(sc, r)
						if !ok {
							continue
						}
						if uint64(len(b)) > math.MaxUint32 {
							return ErrMemoryLimitExceeded
						}
						sibMask |= uint16(1) << si
						sibBytes[si] = b
						est += 4 + uint64(len(b))
					}
				}
			}

			if est > math.MaxUint32 || (maxMem > 0 && int64(est) > maxMem/2) {
				return ErrMemoryLimitExceeded
			}
			if int64(est) > w.recBufMem {
				newCap := max(int64(est), w.recBufMem*2)
				if maxMem > 0 && newCap > maxMem/4 {
					newCap = int64(est)
				}
				if !mem.reserve(newCap - w.recBufMem) {
					return ErrMemoryLimitExceeded
				}
				w.recBuf = make([]byte, 0, int(newCap))
				w.recBufMem = int64(cap(w.recBuf))
			}

			buf := w.recBuf[:0]
			buf = binary.LittleEndian.AppendUint64(buf, keyHash)
			var flags uint8
			if keyNull {
				flags |= 1
			}
			buf = append(buf, flags)
			if !keyNull {
				if schema.singleIntK {
					buf = binary.LittleEndian.AppendUint64(buf, uint64(keyI64))
				} else {
					buf = binary.LittleEndian.AppendUint32(buf, uint32(len(keyBytes)))
					buf = append(buf, keyBytes...)
				}
			}
			if schema.numDist > 0 {
				buf = append(buf, distNull)
				for di, dc := range p.distinctCols {
					if (distNull & (uint8(1) << di)) != 0 {
						continue
					}
					switch dc.kind {
					case cb1b14DistNarrowU32:
						buf = binary.LittleEndian.AppendUint32(buf, uint32(distU64[di]))
					case cb1b14DistInt64:
						buf = binary.LittleEndian.AppendUint64(buf, distU64[di])
					case cb1b14DistString:
						buf = binary.LittleEndian.AppendUint32(buf, uint32(len(distBytes[di])))
						buf = append(buf, distBytes[di]...)
					}
				}
			}
			if schema.numSib > 0 {
				buf = binary.LittleEndian.AppendUint16(buf, sibMask)
				for si := 0; si < schema.numSib; si++ {
					if (sibMask & (uint16(1) << si)) == 0 {
						continue
					}
					switch schema.sibKinds[si] {
					case sibKindCountOnly:
					case sibKindInt64, sibKindFloat64:
						buf = binary.LittleEndian.AppendUint64(buf, sibU64[si])
					case sibKindString:
						buf = binary.LittleEndian.AppendUint32(buf, uint32(len(sibBytes[si])))
						buf = append(buf, sibBytes[si]...)
					}
				}
			}
			w.recBuf = buf
			pi := int(keyHash >> partShift)
			return appendRec(w, pi, buf)
		}

		if useMatched {
			for idx, r := range matched {
				if idx&1023 == 1023 {
					if cerr := ctx.Err(); cerr != nil {
						return cerr
					}
				}
				if err := encodeRow(r); err != nil {
					return err
				}
			}
		} else {
			vis := evalBatch.Visible
			for r := 0; r < evalBatch.Rows; r++ {
				if vis != nil && !vis[r] {
					continue
				}
				if r&1023 == 1023 {
					if cerr := ctx.Err(); cerr != nil {
						return cerr
					}
				}
				if err := encodeRow(r); err != nil {
					return err
				}
			}
		}
		return nil
	})

	if fallbackHit.Load() {
		if maxScan > 0 && scanCount.Load() > 0 {
			if stats != nil {
				stats.RowsExamined = scanCount.Load()
			}
			return nil, true, collections.ErrColumnQueryPlanUnsupported
		}
		return nil, false, nil
	}
	if scanErr != nil && !errors.Is(scanErr, errUnnestEarlyStop) {
		return nil, true, scanErr
	}
	if cerr := ctx.Err(); cerr != nil {
		return nil, true, cerr
	}

	if !schemaReady.Load() {
		cb1b14PartExecHits.Add(1)
		if stats != nil {
			stats.RowsExamined = scanCount.Load()
			recordColumnarScanStats(stats, scanStats)
			notifyColumnarPreFilterStatsHook(scanStats)
			stats.GroupsCreated = 0
			if pk := peakMem.Load(); pk > stats.MemoryBytesUsed {
				stats.MemoryBytesUsed = pk
			}
		}
		return nil, true, nil
	}

	for i := range wStates {
		w := &wStates[i]
		for pi := range w.bufs {
			if w.recs[pi] > 0 {
				if err := flushWorkerPart(w, pi); err != nil {
					return nil, true, err
				}
			}
			if w.bufMem[pi] > 0 {
				mem.release(w.bufMem[pi])
				w.bufMem[pi] = 0
			}
			w.bufs[pi] = nil
		}
	}
	releaseP1()
	preFilter.release()
	if err := spillStore.DropWriterBuffers(); err != nil {
		return nil, true, err
	}
	if err := spillStore.SealForRead(); err != nil {
		return nil, true, err
	}
	if cerr := ctx.Err(); cerr != nil {
		return nil, true, cerr
	}
	spilledBytesTotal += spillStore.SpilledBytes()
	spilledChunksTotal += spillStore.SpilledChunks()

	numKeys := len(p.keySlots)
	tupleCols := numKeys + len(cp.groupAggs)
	useSink := cp.canStreamGroupRowsNoDistinct()
	useTopK := false
	keep := 0
	offset := max(cp.plan.Offset, 0)
	limit := cp.plan.Limit
	if !useSink && len(cp.orderBy) > 0 && limit > 0 && !cp.plan.Distinct {
		if offset <= math.MaxInt-limit {
			k := offset + limit
			if k > 0 && k <= 100000 {
				useTopK = true
				keep = k
			}
		}
	}
	useDirectLim := !useSink && !useTopK && len(cp.orderBy) == 0 && limit > 0 && !cp.plan.Distinct

	emitter := pairDistSpillEmitter{
		cp:           cp,
		schema:       pairDistSpillSchema{sem: NullSemanticsSQL, exactIntSum: cp.opts.ExactIntSumString},
		mem:          mem,
		numKeys:      numKeys,
		tupleCols:    tupleCols,
		useSink:      useSink,
		useTopK:      useTopK,
		useDirectLim: useDirectLim,
		offset:       offset,
		limit:        limit,
		keep:         keep,
		scratch:      AcquireExecutorScratch(maxMem),
		tupScratch:   make([]Value, tupleCols),
		keyScratch:   make([]Value, len(cp.orderBy)),
		exactIntSum:  cp.opts.ExactIntSumString,
	}
	defer emitter.release()

	var (
		readScratch []byte
		totalGroups int64
	)

	var processPartition func(store *queryspill.Store, pi int, depth int) error
	processPartition = func(store *queryspill.Store, pi int, depth int) error {
		if emitter.stop || !store.HasSpilled(pi) {
			store.ReleasePartition(pi)
			return nil
		}
		if cerr := ctx.Err(); cerr != nil {
			return cerr
		}

		tbl, err := newCB1B14PartTable(&schema, &mem)
		if err != nil {
			return err
		}
		needSplit := false
		chunkErr := store.ForEachChunk(ctx, pi, &readScratch, func(chunk []byte, _ int) error {
			pos := 0
			for pos < len(chunk) {
				rec, derr := schema.decodeRecord(chunk, pos)
				if derr != nil {
					return derr
				}
				pos = rec.nextOff
				safe, cerr := tbl.consumeRec(&rec)
				if cerr != nil {
					if errors.Is(cerr, ErrMemoryLimitExceeded) && depth < pairDistinctSpillMaxDepth {
						needSplit = true
						return errUnnestEarlyStop
					}
					return cerr
				}
				if !safe {
					return collections.ErrColumnQueryPlanUnsupported
				}
			}
			return nil
		})
		if chunkErr != nil && !errors.Is(chunkErr, errUnnestEarlyStop) {
			if errors.Is(chunkErr, ErrMemoryLimitExceeded) && depth < pairDistinctSpillMaxDepth {
				needSplit = true
			} else {
				tbl.release()
				return chunkErr
			}
		}

		if !needSplit && schema.numDist > 0 {
			maxGID := tbl.numGroups
			for di := 0; di < schema.numDist && !needSplit; di++ {
				for gid := 0; gid < maxGID; gid++ {
					if ferr := tbl.distCols[di].finalizeGID(gid, &mem); ferr != nil {
						if errors.Is(ferr, ErrMemoryLimitExceeded) && depth < pairDistinctSpillMaxDepth {
							needSplit = true
							break
						}
						tbl.release()
						return ferr
					}
				}
			}
		}

		if !needSplit {
			partsProcessed++
			store.ReleasePartition(pi)
			// Emit aggregated groups from tbl directly to emitter (GroupRowSink / TopK / tuples).
			emitGID := func(gid int, keyNull bool, keyI64 int64, keyBytes []byte) error {
				var distCounts [8]int64
				for di := 0; di < schema.numDist; di++ {
					cnt, cerr := tbl.distCols[di].cardinality(gid, &mem)
					if cerr != nil {
						return cerr
					}
					distCounts[di] = cnt
				}
				totalGroups++
				fill := func(dst []Value, borrowed bool) {
					switch {
					case schema.singleIntK:
						if keyNull {
							dst[0] = NullValue()
						} else {
							dst[0] = Int64Value(keyI64)
						}
					case schema.singleStrK:
						if keyNull {
							dst[0] = NullValue()
						} else if len(keyBytes) == 0 {
							dst[0] = Value{Kind: KindString}
						} else if borrowed {
							dst[0] = StringBytesValue(keyBytes)
						} else {
							cpb := make([]byte, len(keyBytes))
							copy(cpb, keyBytes)
							dst[0] = StringBytesValue(cpb)
						}
					default:
						decodeMultiKeyValues(keyBytes, dst[:numKeys], numKeys, borrowed)
					}
					for di, dc := range p.distinctCols {
						for _, ai := range dc.aggIdxs {
							dst[numKeys+ai] = Int64Value(distCounts[di])
						}
					}
					if schema.numSib > 0 {
						base := gid * schema.numSib
						for si, sp := range p.siblingAggs {
							var acc typedAggAccum
							if base+si < len(tbl.sibAggs) {
								acc = tbl.sibAggs[base+si]
							}
							dst[numKeys+sp.aggIdx] = finalizeTypedAggValue(&acc, sp.op, schema.sibKinds[si], tbl.sibStrArena, NullSemanticsSQL, schema.exactSum, borrowed)
						}
					}
				}
				return emitter.emitGroup(
					func(dst []Value) { fill(dst, true) },
					func() []Value {
						row := make([]Value, tupleCols)
						fill(row, false)
						return row
					},
				)
			}

			if schema.singleIntK {
				if tbl.hasNullInt {
					if err := emitGID(tbl.nullIntGID, true, 0, nil); err != nil {
						tbl.release()
						return err
					}
				}
				for idx, k := range tbl.intKeys.keys {
					if emitter.stop {
						break
					}
					if idx&1023 == 1023 {
						if cerr := ctx.Err(); cerr != nil {
							tbl.release()
							return cerr
						}
					}
					if err := emitGID(idx+1, false, k, nil); err != nil {
						tbl.release()
						return err
					}
				}
			} else {
				bk := tbl.byteKeys
				for idx := 0; idx < len(bk.keyHashes); idx++ {
					if emitter.stop {
						break
					}
					if idx&1023 == 1023 {
						if cerr := ctx.Err(); cerr != nil {
							tbl.release()
							return cerr
						}
					}
					kb, isNull := bk.keyBytes(idx)
					if err := emitGID(idx, isNull, 0, kb); err != nil {
						tbl.release()
						return err
					}
				}
			}
			tbl.release()
			return nil
		}

		// Partition exceeded RAM budget: release partial table and recursively split into subParts.
		tbl.release()
		cb1b14PartRecursiveSplits.Add(1)
		recKeySplits++
		subParts := pairDistinctSpillSubParts
		if maxMem > 0 && maxMem < 512<<10 {
			subParts = pairDistinctSpillSubTightParts
		}
		subShift := 64 - bits.Len(uint(subParts-1))
		child := newCB1B14SpillStore(subParts, subParts, maxMem, &usedMem, &peakMem, store.Dir())
		defer child.Close()

		var (
			hasFirst    bool
			firstNull   bool
			firstI64    int64
			firstKey    []byte
			firstKeyMem int64
			multiKey    bool
			encBuf      []byte
			encBufMem   int64
		)
		defer func() {
			if firstKeyMem > 0 {
				mem.release(firstKeyMem)
			}
			if encBufMem > 0 {
				mem.release(encBufMem)
			}
		}()

		splitErr := store.ForEachChunk(ctx, pi, &readScratch, func(chunk []byte, _ int) error {
			pos := 0
			for pos < len(chunk) {
				rec, derr := schema.decodeRecord(chunk, pos)
				if derr != nil {
					return derr
				}
				pos = rec.nextOff
				if !hasFirst {
					hasFirst = true
					firstNull = rec.keyNull
					if schema.singleIntK {
						firstI64 = rec.keyI64
					} else if !rec.keyNull {
						needKey := len(rec.keyBytes)
						if needKey > 0 {
							if !mem.reserve(int64(needKey)) {
								return ErrMemoryLimitExceeded
							}
							firstKey = make([]byte, needKey)
							copy(firstKey, rec.keyBytes)
							actualCap := int64(cap(firstKey))
							if actualCap > int64(needKey) {
								if !mem.reserve(actualCap - int64(needKey)) {
									mem.release(int64(needKey))
									firstKey = nil
									return ErrMemoryLimitExceeded
								}
							}
							firstKeyMem = actualCap
						}
					}
				} else if !multiKey {
					if rec.keyNull != firstNull {
						multiKey = true
					} else if !rec.keyNull {
						if schema.singleIntK {
							if rec.keyI64 != firstI64 {
								multiKey = true
							}
						} else if !bytes.Equal(firstKey, rec.keyBytes) {
							multiKey = true
						}
					}
				}
				nkHash := mixPairDistHash(rec.keyHash, depth+1)
				subIdx := int(nkHash >> subShift)
				needLen := len(rec.rawBytes)
				if int64(needLen) > encBufMem {
					newCap := max(int64(needLen), encBufMem*2)
					if !mem.reserve(newCap - encBufMem) {
						return ErrMemoryLimitExceeded
					}
					encBuf = make([]byte, needLen, int(newCap))
					encBufMem = int64(cap(encBuf))
				} else {
					encBuf = encBuf[:needLen]
				}
				copy(encBuf, rec.rawBytes)
				binary.LittleEndian.PutUint64(encBuf[0:8], nkHash)
				if err := child.AppendChunk(subIdx, encBuf, 1); err != nil {
					return err
				}
			}
			return nil
		})
		if splitErr != nil {
			return splitErr
		}
		store.ReleasePartition(pi)
		if err := child.DropWriterBuffers(); err != nil {
			return err
		}
		if err := child.SealForRead(); err != nil {
			return err
		}
		spilledBytesTotal += child.SpilledBytes()
		spilledChunksTotal += child.SpilledChunks()

		if !multiKey && hasFirst {
			// Single hot group key whose distinct sets or string arenas exceeded RAM:
			// compute sibling aggs in O(1) state and (when schema.numDist > 0) count
			// each distinct column separately by hash-partitioning its values.
			var singleSib []typedAggAccum
			var singleSibArena []byte
			if schema.numSib > 0 {
				singleSibBytes := int64(schema.numSib) * 40
				if !mem.reserve(singleSibBytes) {
					return ErrMemoryLimitExceeded
				}
				defer mem.release(singleSibBytes)
				singleSib = make([]typedAggAccum, schema.numSib)
			}
			defer func() {
				if cap(singleSibArena) > 0 {
					mem.release(int64(cap(singleSibArena)))
				}
			}()

			var distCounts [8]int64
			if schema.numDist == 0 && schema.numSib > 0 {
				for si := 0; si < subParts; si++ {
					if !child.HasSpilled(si) {
						continue
					}
					ferr := child.ForEachChunk(ctx, si, &readScratch, func(chunk []byte, _ int) error {
						pos := 0
						for pos < len(chunk) {
							rec, derr := schema.decodeRecord(chunk, pos)
							if derr != nil {
								return derr
							}
							pos = rec.nextOff
							if rec.sibMask != 0 {
								for sIdx := 0; sIdx < schema.numSib; sIdx++ {
									if (rec.sibMask & (uint16(1) << sIdx)) == 0 {
										continue
									}
									sp := p.siblingAggs[sIdx]
									safe, serr := accumCB1B14SiblingRec(
										&singleSib[sIdx],
										sp.op,
										schema.sibKinds[sIdx],
										rec.sibU64[sIdx],
										rec.sibBytes[sIdx],
										&singleSibArena,
										schema.sem,
										&mem,
									)
									if serr != nil {
										return serr
									}
									if !safe {
										return collections.ErrColumnQueryPlanUnsupported
									}
								}
							}
						}
						return nil
					})
					if ferr != nil {
						return ferr
					}
				}
			}
			for di := 0; di < schema.numDist; di++ {
				distElemSplits++
				valStore := newCB1B14SpillStore(subParts, subParts, maxMem, &usedMem, &peakMem, child.Dir())
				isStr := p.distinctCols[di].kind == cb1b14DistString
				for si := 0; si < subParts; si++ {
					if !child.HasSpilled(si) {
						continue
					}
					ferr := child.ForEachChunk(ctx, si, &readScratch, func(chunk []byte, _ int) error {
						pos := 0
						for pos < len(chunk) {
							rec, derr := schema.decodeRecord(chunk, pos)
							if derr != nil {
								return derr
							}
							pos = rec.nextOff
							if di == 0 && schema.numSib > 0 && rec.sibMask != 0 {
								for sIdx := 0; sIdx < schema.numSib; sIdx++ {
									if (rec.sibMask & (uint16(1) << sIdx)) == 0 {
										continue
									}
									sp := p.siblingAggs[sIdx]
									safe, serr := accumCB1B14SiblingRec(
										&singleSib[sIdx],
										sp.op,
										schema.sibKinds[sIdx],
										rec.sibU64[sIdx],
										rec.sibBytes[sIdx],
										&singleSibArena,
										schema.sem,
										&mem,
									)
									if serr != nil {
										return serr
									}
									if !safe {
										return collections.ErrColumnQueryPlanUnsupported
									}
								}
							}
							if (rec.distNull & (uint8(1) << di)) != 0 {
								continue
							}
							var vh uint64
							encBuf = encBuf[:0]
							if isStr {
								vb := rec.distBytes[di]
								vh = xxh3.Hash(vb)
								encBuf = binary.LittleEndian.AppendUint64(encBuf, vh)
								encBuf = binary.LittleEndian.AppendUint32(encBuf, uint32(len(vb)))
								encBuf = append(encBuf, vb...)
							} else {
								vu := rec.distU64[di]
								vh = fmix64(vu)
								encBuf = binary.LittleEndian.AppendUint64(encBuf, vh)
								encBuf = binary.LittleEndian.AppendUint64(encBuf, vu)
							}
							if nc := int64(cap(encBuf)); nc > encBufMem {
								if !mem.reserve(nc - encBufMem) {
									return ErrMemoryLimitExceeded
								}
								encBufMem = nc
							}
							if aerr := valStore.AppendChunk(int(vh>>subShift), encBuf, 1); aerr != nil {
								return aerr
							}
						}
						return nil
					})
					if ferr != nil {
						valStore.Close()
						return ferr
					}
				}
				if err := valStore.DropWriterBuffers(); err != nil {
					valStore.Close()
					return err
				}
				if err := valStore.SealForRead(); err != nil {
					valStore.Close()
					return err
				}
				spilledBytesTotal += valStore.SpilledBytes()
				spilledChunksTotal += valStore.SpilledChunks()
				var countValPart func(vs *queryspill.Store, vpi int, vdepth int) (int64, error)
				countValPart = func(vs *queryspill.Store, vpi int, vdepth int) (int64, error) {
					if !vs.HasSpilled(vpi) {
						vs.ReleasePartition(vpi)
						return 0, nil
					}
					var uSet *roaringWideU64Set
					var sSet *cb1b14CompactStrSet
					var err error
					if isStr {
						sSet = &cb1b14CompactStrSet{}
					} else {
						uSet, err = newRoaringWideU64SetCharged(64, &usedMem, &peakMem, maxMem)
						if err != nil {
							return 0, err
						}
					}
					vSplit := false
					cerr := vs.ForEachChunk(ctx, vpi, &readScratch, func(chunk []byte, _ int) error {
						pos := 0
						for pos < len(chunk) {
							if isStr {
								if pos+12 > len(chunk) {
									return fmt.Errorf("query: truncated hot-key str val")
								}
								vh := binary.LittleEndian.Uint64(chunk[pos : pos+8])
								vl := int(binary.LittleEndian.Uint32(chunk[pos+8 : pos+12]))
								pos += 12
								if vl < 0 || pos+vl > len(chunk) {
									return fmt.Errorf("query: truncated hot-key str payload")
								}
								if ierr := sSet.insertCharged(chunk[pos:pos+vl], vh, &mem); ierr != nil {
									if errors.Is(ierr, ErrMemoryLimitExceeded) && vdepth < pairDistinctSpillMaxDepth {
										vSplit = true
										return errUnnestEarlyStop
									}
									return ierr
								}
								pos += vl
							} else {
								if pos+16 > len(chunk) {
									return fmt.Errorf("query: truncated hot-key u64 val")
								}
								vu := binary.LittleEndian.Uint64(chunk[pos+8 : pos+16])
								pos += 16
								if ierr := uSet.insertCharged(vu, &usedMem, &peakMem, maxMem); ierr != nil {
									if errors.Is(ierr, ErrMemoryLimitExceeded) && vdepth < pairDistinctSpillMaxDepth {
										vSplit = true
										return errUnnestEarlyStop
									}
									return ierr
								}
							}
						}
						return nil
					})
					if cerr != nil && !errors.Is(cerr, errUnnestEarlyStop) {
						if uSet != nil {
							uSet.release(&usedMem)
						}
						if sSet != nil {
							sSet.release(&mem)
						}
						return 0, cerr
					}
					if !vSplit {
						vs.ReleasePartition(vpi)
						var c int64
						if isStr {
							c = int64(len(sSet.hashes))
							sSet.release(&mem)
						} else {
							c = int64(uSet.count)
							uSet.release(&usedMem)
						}
						return c, nil
					}
					if uSet != nil {
						uSet.release(&usedMem)
					}
					if sSet != nil {
						sSet.release(&mem)
					}
					vChild := newCB1B14SpillStore(subParts, subParts, maxMem, &usedMem, &peakMem, vs.Dir())
					defer vChild.Close()
					serr := vs.ForEachChunk(ctx, vpi, &readScratch, func(chunk []byte, _ int) error {
						pos := 0
						for pos < len(chunk) {
							start := pos
							vh := binary.LittleEndian.Uint64(chunk[pos : pos+8])
							if isStr {
								vl := int(binary.LittleEndian.Uint32(chunk[pos+8 : pos+12]))
								pos += 12 + vl
							} else {
								pos += 16
							}
							nvh := mixPairDistHash(vh, vdepth+1)
							recLen := pos - start
							if int64(recLen) > encBufMem {
								if !mem.reserve(int64(recLen) - encBufMem) {
									return ErrMemoryLimitExceeded
								}
								encBuf = make([]byte, recLen)
								encBufMem = int64(cap(encBuf))
							} else {
								encBuf = encBuf[:recLen]
							}
							copy(encBuf, chunk[start:pos])
							binary.LittleEndian.PutUint64(encBuf[:8], nvh)
							if aerr := vChild.AppendChunk(int(nvh>>subShift), encBuf, 1); aerr != nil {
								return aerr
							}
						}
						return nil
					})
					vs.ReleasePartition(vpi)
					if serr != nil {
						return 0, serr
					}
					if err := vChild.DropWriterBuffers(); err != nil {
						return 0, err
					}
					if err := vChild.SealForRead(); err != nil {
						return 0, err
					}
					spilledBytesTotal += vChild.SpilledBytes()
					spilledChunksTotal += vChild.SpilledChunks()
					var sum int64
					for vsi := 0; vsi < subParts; vsi++ {
						c, rerr := countValPart(vChild, vsi, vdepth+1)
						if rerr != nil {
							return 0, rerr
						}
						sum += c
					}
					return sum, nil
				}
				var colCnt int64
				for vi := 0; vi < subParts; vi++ {
					c, verr := countValPart(valStore, vi, depth+1)
					if verr != nil {
						valStore.Close()
						return verr
					}
					colCnt += c
				}
				valStore.Close()
				distCounts[di] = colCnt
			}
			for si := 0; si < subParts; si++ {
				child.ReleasePartition(si)
			}
			totalGroups++
			fillHot := func(dst []Value, borrowed bool) {
				switch {
				case schema.singleIntK:
					if firstNull {
						dst[0] = NullValue()
					} else {
						dst[0] = Int64Value(firstI64)
					}
				case schema.singleStrK:
					if firstNull {
						dst[0] = NullValue()
					} else if len(firstKey) == 0 {
						dst[0] = Value{Kind: KindString}
					} else if borrowed {
						dst[0] = StringBytesValue(firstKey)
					} else {
						cpb := make([]byte, len(firstKey))
						copy(cpb, firstKey)
						dst[0] = StringBytesValue(cpb)
					}
				default:
					decodeMultiKeyValues(firstKey, dst[:numKeys], numKeys, borrowed)
				}
				for di, dc := range p.distinctCols {
					for _, ai := range dc.aggIdxs {
						dst[numKeys+ai] = Int64Value(distCounts[di])
					}
				}
				for si, sp := range p.siblingAggs {
					dst[numKeys+sp.aggIdx] = finalizeTypedAggValue(&singleSib[si], sp.op, schema.sibKinds[si], singleSibArena, NullSemanticsSQL, schema.exactSum, borrowed)
				}
			}
			return emitter.emitGroup(
				func(dst []Value) { fillHot(dst, true) },
				func() []Value {
					row := make([]Value, tupleCols)
					fillHot(row, false)
					return row
				},
			)
		}

		if firstKeyMem > 0 {
			mem.release(firstKeyMem)
			firstKeyMem = 0
		}
		firstKey = nil
		if encBufMem > 0 {
			mem.release(encBufMem)
			encBufMem = 0
		}
		encBuf = nil
		for si := 0; si < subParts; si++ {
			if err := processPartition(child, si, depth+1); err != nil {
				return err
			}
		}
		return nil
	}

	for pi := 0; pi < numParts; pi++ {
		if err := processPartition(spillStore, pi, 0); err != nil {
			if errors.Is(err, collections.ErrColumnQueryPlanUnsupported) {
				if emitter.sinkRows > 0 {
					return nil, true, fmt.Errorf("query: cannot fall back after GroupRowSink delivery (%d rows): %v", emitter.sinkRows, err)
				}
				if maxScan > 0 && scanCount.Load() > 0 {
					if stats != nil {
						stats.RowsExamined = scanCount.Load()
					}
					return nil, true, collections.ErrColumnQueryPlanUnsupported
				}
				return nil, false, nil
			}
			return nil, true, err
		}
	}

	rows, ferr := emitter.finalize(ctx, stats)
	if ferr != nil {
		return nil, true, ferr
	}

	cb1b14PartExecHits.Add(1)
	cb1b14PartSpillBytes.Add(spilledBytesTotal)
	if hooks := cb1b2SpillHooks.Load(); hooks != nil && hooks.onComplete != nil {
		hooks.onComplete(cb1b2SpillTelemetry{
			spilledBytes:        spilledBytesTotal,
			spilledChunks:       spilledChunksTotal,
			workerFlushes:       workerFlushes.Load(),
			recursiveKeySplits:  recKeySplits,
			distinctElemSplits:  distElemSplits,
			partitionsProcessed: partsProcessed,
		})
	}
	if stats != nil {
		stats.RowsExamined = scanCount.Load()
		stats.PrimaryDocsRead = 0
		stats.FullDocsMaterialized = 0
		recordColumnarScanStats(stats, scanStats)
		notifyColumnarPreFilterStatsHook(scanStats)
		stats.GroupsCreated = totalGroups
		if pk := peakMem.Load(); pk > stats.MemoryBytesUsed {
			stats.MemoryBytesUsed = pk
		}
	}
	return rows, true, nil
}
