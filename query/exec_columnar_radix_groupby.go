package query

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"math/bits"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/zeebo/xxh3"
	"treedb.dev/collections"
)

var (
	errRadixFallback           = errors.New("query: radix groupby fallback")
	errRadixPartitionTooLarge  = errors.New("query: radix partition exceeds memory budget")
	errRadixSharedBudgetDenied = errors.New("query: radix shared memory budget denied")
)

type radixSharedBudgetDeniedError struct {
	needBytes int64
}

func (e radixSharedBudgetDeniedError) Error() string { return errRadixSharedBudgetDenied.Error() }
func (e radixSharedBudgetDeniedError) Unwrap() error { return errRadixSharedBudgetDenied }

var (
	errRadixL2BudgetExceeded = errors.New("query: radix L2 sub-split exceeds budget")
)

type radixKeyShape uint8

const (
	radixShapeInt64 radixKeyShape = iota + 1
	radixShapeInt64Pair
	radixShapeString
	radixShapeInt64String
	radixShapeInt64Int64String
)

type radixExtractIntTransform uint8

const (
	radixExtractIntDirect radixExtractIntTransform = iota
	// radixExtractIntDiv1e6PGTS evaluates EXTRACT(field FROM TO_TIMESTAMP(DIV(col, 1000000)))
	// (and TOHOUR(TO_TIMESTAMP(DIV(col, 1000000)))): trunc-toward-zero / 1_000_000
	// with PostgreSQL to_timestamp range fallback outside [0000-01-01, 9999-12-31].
	radixExtractIntDiv1e6PGTS
	// radixExtractIntUnixMicro evaluates EXTRACT(field FROM fromUnixTimestamp64Micro(col))
	// (and TOHOUR(fromUnixTimestamp64Micro(col))): Euclidean floor / 1_000_000.
	radixExtractIntUnixMicro
)

type radixIntKeySource struct {
	colSlot          int
	isExtract        bool
	extractField     extractFieldKind
	extractTransform radixExtractIntTransform
	isStrExtract     bool // true if source column is string (e.g. ClickBench EventTime)
	isDateTrunc      bool
	dateTruncUnit    dateTruncUnit
	isStrDateTrunc   bool // true if source column is string (e.g. ClickBench EventTime)
	intExpr          *cb1b11IntExpr
	isStrIntExpr     bool
}

func (s radixIntKeySource) isComputed() bool {
	return s.isExtract || s.isDateTrunc || s.intExpr != nil
}

func (s radixIntKeySource) isStrComputed() bool {
	return s.isStrExtract || s.isStrDateTrunc || (s.intExpr != nil && s.isStrIntExpr)
}

type radixAggInput struct {
	colSlot int
	isFloat bool
	needVal bool // false when column is only referenced by COUNT(col)
	valPos  int  // index in packed 8-byte value slots (-1 when !needVal)
}

type radixAggSpec struct {
	op        AggOp
	colSlot   int
	inputIdx  int    // index into plan.aggInputs (-1 for AggCountStar)
	valPos    int    // direct index into packed 8-byte value slots (-1 when not needed)
	nullBit   uint64 // precomputed 1 << (aggNullBase + inputIdx)
	isFloat   bool
	wireBytes int // bytes in dictPreAggStrAggs wire encoding (8, 16, or 24)
}

type radixAggFastKind uint8

const (
	radixAggFastNone radixAggFastKind = iota
	radixAggFast1IntSumAvg
	radixAggFast1IntMin
	radixAggFast1IntMax
	radixAggFastCountStarIntSumAvg
	radixAggFastCountStar2IntSumAvg
	radixAggFastAllInt
)

const (
	radixKeyRoleInt0    uint8 = 0
	radixKeyRoleInt1    uint8 = 1
	radixKeyRoleStr     uint8 = 2
	radixKeyRoleDerived uint8 = 3 // pure deterministic expression solely of intKeys[0] (radixShapeInt64)
)

type radixGroupByPlan struct {
	shape                 radixKeyShape
	numIntKeys            int
	hasStrKey             bool
	intKeys               [2]radixIntKeySource
	strKeySlot            int
	origKeyRole           []uint8 // 0=int0, 1=int1, 2=str, 3=derived(int0); length == len(cp.groupKeys)
	hasDerivedKeys        bool
	hasDateTruncKey       bool
	hasFallibleExtract    bool
	derivedKeysInfallible bool
	derivedSafeMin        int64
	derivedSafeMax        int64
	derivedKeyExpr        []*CompiledExpr // len == len(origKeyRole); non-nil when origKeyRole[i] == radixKeyRoleDerived; references base int64 key at slot 0
	derivedValidateExprs  []*CompiledExpr // slot-0-remapped potentially-erroring PreProject + derived key exprs to validate eagerly in order
	aggs                  []radixAggSpec
	aggInputs             []radixAggInput
	aggFastKind           radixAggFastKind
	allAggNullMask        uint64 // bitwise OR of spec.nullBit for all aggs
	fastValPos            [4]int // precomputed valPos for fast-path aggs
	countStarOnly         bool
	dictPreAggStr         bool   // single string key + COUNT(*)-only: per-part O(dictLen) pre-agg
	dictPreAggStrAggs     bool   // single string key + general aggs: per-part O(dictLen) pre-agg
	dictPreAggStrNoAgg    bool   // single string key + 0 aggs: per-part O(dictLen) dedup
	supportsLocalPreAgg   bool   // Int64 / Int64Pair / Int64String / Int64Int64String adaptive local pre-agg
	preAggBit             uint64 // bit in byte 0 of nullMask marking a pre-aggregated tuple
	preAggFixedBytes      int    // fixed header bytes of a pre-aggregated tuple (before variable string)
	aggWireBytes          int    // total wire bytes for agg states when pre-aggregating general aggs
	nullMaskBytes         int    // 1, 4, or 8 bytes
	packHashMask          bool   // true: 8B packed [mask<<56 | h&56b]; false: 16B [mask uint64][h uint64]
	keyOffset             int    // byte offset of first key/payload after header (8 or 16)
	aggNullBase           uint   // first bit index in nullMask for aggInputs
	valInputCount         int
	fixedBytes            int // bytes before variable string payload (includes strLen4 if hasStrKey)
}

func isRadixIntColumnType(vt collections.ColumnStoreValueType) bool {
	switch vt {
	case collections.ColumnStoreValueInt8,
		collections.ColumnStoreValueInt16,
		collections.ColumnStoreValueInt32,
		collections.ColumnStoreValueInt64,
		collections.ColumnStoreValueUint8,
		collections.ColumnStoreValueUint16,
		collections.ColumnStoreValueUint32,
		collections.ColumnStoreValueUint64:
		return true
	default:
		return false
	}
}

func isRadixFloatColumnType(vt collections.ColumnStoreValueType) bool {
	return vt == collections.ColumnStoreValueDouble || vt == collections.ColumnStoreValueFloat32
}

// isRadixIntOnlyExtractField reports whether field always yields KindInt64 (or NULL)
// under CompiledExpr.evalExtract (excluding Julian/Milliseconds/Epoch which can yield Float64).
func isRadixIntOnlyExtractField(f extractFieldKind) bool {
	switch f {
	case extractFieldYear,
		extractFieldMonth,
		extractFieldDay,
		extractFieldHour,
		extractFieldMinute,
		extractFieldSecond,
		extractFieldDOW,
		extractFieldDOY,
		extractFieldMillennium,
		extractFieldCentury,
		extractFieldDecade,
		extractFieldISOYear,
		extractFieldISODOW,
		extractFieldQuarter,
		extractFieldWeek,
		extractFieldMicroseconds,
		extractFieldTimezone,
		extractFieldTimezoneHour,
		extractFieldTimezoneMinute:
		return true
	default:
		return false
	}
}

func (cp *CompiledPlan) compileRadixGroupByPlan() (*radixGroupByPlan, bool) {
	if hooks := radixTestHooks.Load(); hooks != nil && hooks.forceDisable {
		return nil, false
	}
	if !cp.hasGroupBy || cp.col == nil || len(cp.columnarFields) == 0 {
		return nil, false
	}
	numKeys := len(cp.groupKeys)
	if numKeys < 1 || numKeys > 64 {
		return nil, false
	}

	cachedLayout, err := cp.col.CachedTypedStorageLayout()
	if err != nil || cachedLayout == nil || !cachedLayout.Layout.Enabled || len(cachedLayout.Layout.Fields) == 0 {
		return nil, false
	}
	nCols := len(cp.columnarFields)
	colTypes := make([]collections.ColumnStoreValueType, nCols)
	colValid := make([]bool, nCols)
	for slot := 0; slot < nCols; slot++ {
		f, ok := cachedLayout.FieldByNameOrPath(cp.columnarFields[slot])
		if !ok && slot < len(cp.projectedFields) {
			f, ok = cachedLayout.FieldByNameOrPath(cp.projectedFields[slot])
		}
		if ok && f.Owner == collections.TypedStorageOwnerColumnPart {
			colTypes[slot] = f.ValueType
			colValid[slot] = true
		}
	}

	// Validate optional PreProject entries: allow safe direct field-refs,
	// supported EXTRACT expressions, or pure deterministic expressions over a
	// single valid typed integer columnar slot (for functional-dependency
	// group-key elimination) so we never bypass side-effecting/erroring
	// PreProject expressions.
	var preProjBySlot map[int]*CompiledExpr
	var preProjCost map[int]int
	type preProjFallibleEntry struct {
		slotIdx  int
		baseSlot int // -1 if constant-only
		resolved *CompiledExpr
	}
	var preProjFallible []preProjFallibleEntry
	var preProjFallibleExtractSlots []int
	if len(cp.preProject) > 0 {
		preProjBySlot = make(map[int]*CompiledExpr, len(cp.preProject))
		preProjCost = make(map[int]int, len(cp.preProject))
		for _, pp := range cp.preProject {
			if pp.expr == nil {
				return nil, false
			}
			cost := 0
			resolved, ok := resolveRadixPreProjectExpr(pp.expr, preProjBySlot, preProjCost, 0, &cost, radixMaxExpandedExprNodes)
			if !ok || resolved == nil {
				return nil, false
			}
			if resolved.kind == ExprFieldRef && resolved.slotIdx >= 0 && resolved.slotIdx < nCols && len(resolved.subPath) == 0 && colValid[resolved.slotIdx] {
				preProjBySlot[pp.slotIdx] = resolved
				preProjCost[pp.slotIdx] = cost
				continue
			}
			if extSrc, ok := matchRadixExtractIntExpr(resolved, nCols, colValid, colTypes); ok {
				preProjBySlot[pp.slotIdx] = resolved
				preProjCost[pp.slotIdx] = cost
				if extSrc.extractTransform == radixExtractIntDiv1e6PGTS && colTypes[extSrc.colSlot] == collections.ColumnStoreValueInt64 {
					preProjFallibleExtractSlots = append(preProjFallibleExtractSlots, pp.slotIdx)
				}
				continue
			}
			if _, ok := matchRadixDateTruncExpr(resolved, nCols, colValid, colTypes); ok {
				preProjBySlot[pp.slotIdx] = resolved
				preProjCost[pp.slotIdx] = cost
				continue
			}
			if cp.opts.NullSemantics == NullSemanticsSQL {
				if _, _, _, ok := compileSingleColRadixIntExpr(resolved, nCols, colValid, colTypes); ok {
					preProjBySlot[pp.slotIdx] = resolved
					preProjCost[pp.slotIdx] = cost
					continue
				}
				if baseSlot, ok := matchRadixSingleIntDerivedExpr(resolved, nCols, colValid, colTypes); ok {
					preProjBySlot[pp.slotIdx] = resolved
					preProjCost[pp.slotIdx] = cost
					if baseSlot >= 0 {
						remapped := remapRadixExprBaseSlotToZero(resolved, baseSlot)
						if inf, _, _ := radixDerivedSafeRange(remapped, colTypes[baseSlot]); !inf {
							preProjFallible = append(preProjFallible, preProjFallibleEntry{
								slotIdx:  pp.slotIdx,
								baseSlot: baseSlot,
								resolved: resolved,
							})
						}
					} else {
						if inf, _, _ := radixDerivedSafeRange(resolved, collections.ColumnStoreValueInt64); !inf {
							preProjFallible = append(preProjFallible, preProjFallibleEntry{
								slotIdx:  pp.slotIdx,
								baseSlot: -1,
								resolved: resolved,
							})
						}
					}
					continue
				}
			}
			return nil, false
		}
	}

	plan := &radixGroupByPlan{
		strKeySlot:  -1,
		origKeyRole: make([]uint8, numKeys),
	}

	resolvedKeys := make([]*CompiledExpr, numKeys)
	for i, gk := range cp.groupKeys {
		ke := gk.expr
		if ke == nil {
			return nil, false
		}
		if preProjBySlot != nil {
			cost := 0
			rke, ok := resolveRadixPreProjectExpr(ke, preProjBySlot, preProjCost, 0, &cost, radixMaxExpandedExprNodes)
			if !ok || rke == nil {
				return nil, false
			}
			ke = rke
		}
		resolvedKeys[i] = ke
	}

	// Functional-dependency group-key elimination: when the GROUP BY key list
	// contains a base typed integer column c alongside deterministic pure
	// expressions solely of c and constants (e.g. GROUP BY c, c-1, c-2, c-3),
	// group by c alone on the single-int64 radix fast path (radixShapeInt64)
	// and evaluate the derived key expressions once per surviving output group.
	if cp.opts.NullSemantics == NullSemanticsSQL && numKeys >= 2 {
		if tryCompileRadixFuncDepInt64Keys(plan, resolvedKeys, nCols, colValid, colTypes) {
			goto keysClassified
		}
	}

	if numKeys > 3 {
		return nil, false
	}

	for i, ke := range resolvedKeys {
		if ke.kind == ExprFieldRef && ke.slotIdx >= 0 && ke.slotIdx < nCols && len(ke.subPath) == 0 && colValid[ke.slotIdx] {
			vt := colTypes[ke.slotIdx]
			if isRadixIntColumnType(vt) {
				if plan.numIntKeys >= 2 {
					return nil, false
				}
				idx := plan.numIntKeys
				plan.intKeys[idx] = radixIntKeySource{colSlot: ke.slotIdx}
				plan.origKeyRole[i] = uint8(idx)
				plan.numIntKeys++
				continue
			}
			if vt == collections.ColumnStoreValueString {
				if plan.hasStrKey {
					return nil, false
				}
				plan.hasStrKey = true
				plan.strKeySlot = ke.slotIdx
				plan.origKeyRole[i] = radixKeyRoleStr
				continue
			}
			return nil, false
		}
		if ext, ok := matchRadixExtractIntExpr(ke, nCols, colValid, colTypes); ok {
			if plan.numIntKeys >= 2 {
				return nil, false
			}
			idx := plan.numIntKeys
			plan.intKeys[idx] = ext
			plan.origKeyRole[i] = uint8(idx)
			plan.numIntKeys++
			continue
		}
		if dt, ok := matchRadixDateTruncExpr(ke, nCols, colValid, colTypes); ok {
			if plan.numIntKeys >= 2 {
				return nil, false
			}
			idx := plan.numIntKeys
			plan.intKeys[idx] = dt
			plan.origKeyRole[i] = uint8(idx)
			plan.numIntKeys++
			plan.hasDateTruncKey = true
			continue
		}
		if cp.opts.NullSemantics == NullSemanticsSQL {
			if slot, isStr, ie, ok := compileSingleColRadixIntExpr(ke, nCols, colValid, colTypes); ok {
				if plan.numIntKeys >= 2 {
					return nil, false
				}
				idx := plan.numIntKeys
				plan.intKeys[idx] = radixIntKeySource{
					colSlot:      slot,
					intExpr:      ie,
					isStrIntExpr: isStr,
				}
				plan.origKeyRole[i] = uint8(idx)
				plan.numIntKeys++
				continue
			}
		}
		return nil, false
	}

keysClassified:
	// Preserve eager validation of every potentially-erroring PreProject alias
	// in PreProject order (e.g. boom = c - 1; safe = COALESCE(1, boom)) so
	// short-circuiting or unused aliases never suppress evaluation errors.
	if len(preProjFallible) > 0 {
		if !plan.hasDerivedKeys || plan.shape != radixShapeInt64 {
			return nil, false
		}
		baseSlot := plan.intKeys[0].colSlot
		baseType := colTypes[baseSlot]
		usedByGroupKey := make(map[int]bool, len(cp.groupKeys))
		for _, gk := range cp.groupKeys {
			if gk.expr != nil && gk.expr.kind == ExprFieldRef && len(gk.expr.subPath) == 0 {
				usedByGroupKey[gk.expr.slotIdx] = true
			}
		}
		// Any unreferenced potentially-erroring PreProject alias, or one that
		// references a column other than baseSlot, cannot be validated safely
		// without falling back to the reference executor.
		var ppValidate []*CompiledExpr
		for _, pf := range preProjFallible {
			if pf.baseSlot >= 0 && pf.baseSlot != baseSlot {
				return nil, false
			}
			// Even if referenced only transitively (e.g. inside COALESCE),
			// validate it eagerly in PreProject order; if completely unused,
			// reject the radix plan if it is not referenced anywhere in groupKeys.
			if !usedByGroupKey[pf.slotIdx] {
				// Check whether pf.slotIdx is transitively used by any group key.
				usedTrans := make(map[int]bool, len(cp.groupKeys)+len(cp.preProject))
				for _, gk := range cp.groupKeys {
					collectCompiledExprSlots(gk.expr, usedTrans)
				}
				for i := len(cp.preProject) - 1; i >= 0; i-- {
					if usedTrans[cp.preProject[i].slotIdx] {
						collectCompiledExprSlots(cp.preProject[i].expr, usedTrans)
					}
				}
				if !usedTrans[pf.slotIdx] {
					return nil, false
				}
			}
			remapped := remapRadixExprBaseSlotToZero(pf.resolved, baseSlot)
			inf, sMin, sMax := radixDerivedSafeRange(remapped, baseType)
			if !inf {
				plan.derivedKeysInfallible = false
				if sMin > plan.derivedSafeMin {
					plan.derivedSafeMin = sMin
				}
				if sMax < plan.derivedSafeMax {
					plan.derivedSafeMax = sMax
				}
				ppValidate = append(ppValidate, remapped)
			}
		}
		if len(ppValidate) > 0 {
			plan.derivedValidateExprs = append(ppValidate, plan.derivedValidateExprs...)
		}
	}

	// Any unreferenced fallible PreProject extract (e.g. TO_TIMESTAMP(DIV(int64_col, 1e6)))
	// would not be evaluated during radix grouping, so decline radix cleanly.
	if len(preProjFallibleExtractSlots) > 0 {
		usedByGroup := make(map[int]bool, len(cp.groupKeys)+len(cp.preProject))
		for _, gk := range cp.groupKeys {
			collectCompiledExprSlots(gk.expr, usedByGroup)
		}
		for i := len(cp.preProject) - 1; i >= 0; i-- {
			if usedByGroup[cp.preProject[i].slotIdx] {
				collectCompiledExprSlots(cp.preProject[i].expr, usedByGroup)
			}
		}
		for _, slotIdx := range preProjFallibleExtractSlots {
			if !usedByGroup[slotIdx] {
				return nil, false
			}
		}
	}
	for i := 0; i < plan.numIntKeys; i++ {
		if plan.intKeys[i].isExtract &&
			plan.intKeys[i].extractTransform == radixExtractIntDiv1e6PGTS &&
			colTypes[plan.intKeys[i].colSlot] == collections.ColumnStoreValueInt64 {
			plan.hasFallibleExtract = true
		}
	}

	switch {
	case plan.numIntKeys == 1 && !plan.hasStrKey:
		plan.shape = radixShapeInt64
	case plan.numIntKeys == 2 && !plan.hasStrKey:
		plan.shape = radixShapeInt64Pair
	case plan.numIntKeys == 0 && plan.hasStrKey:
		plan.shape = radixShapeString
	case plan.numIntKeys == 1 && plan.hasStrKey:
		plan.shape = radixShapeInt64String
	case plan.numIntKeys == 2 && plan.hasStrKey:
		plan.shape = radixShapeInt64Int64String
	default:
		return nil, false
	}

	// Classify aggregates and deduplicate aggregate input columns.
	plan.aggs = make([]radixAggSpec, len(cp.groupAggs))
	inputBySlot := make(map[int]int, len(cp.groupAggs))
	for i, a := range cp.groupAggs {
		switch a.op {
		case AggCountStar:
			plan.aggs[i] = radixAggSpec{op: AggCountStar, colSlot: -1, inputIdx: -1}
		case AggCount, AggSum, AggAvg, AggMin, AggMax:
			ae := a.expr
			if ae == nil {
				return nil, false
			}
			if ae.kind == ExprFieldRef && len(ae.subPath) == 0 && preProjBySlot != nil {
				if ppExpr, ok := preProjBySlot[ae.slotIdx]; ok {
					ae = ppExpr
				}
			}
			if ae.kind != ExprFieldRef && preProjBySlot == nil {
				if cSlot, cMode, _, cok := unwrapCB1B14NumericAggCast(ae, nCols, func(s int) (collections.ColumnStoreValueType, bool) {
					if s < 0 || s >= nCols || !colValid[s] {
						return "", false
					}
					return colTypes[s], true
				}, cp.opts.NullSemantics); cok && cMode == cb1b14AggCastIdentity {
					ae = &CompiledExpr{kind: ExprFieldRef, slotIdx: cSlot}
				}
			}
			if ae.kind != ExprFieldRef || ae.slotIdx < 0 || ae.slotIdx >= nCols || len(ae.subPath) != 0 || !colValid[ae.slotIdx] {
				return nil, false
			}
			slot := ae.slotIdx
			vt := colTypes[slot]
			var isFloat bool
			needVal := a.op != AggCount
			if needVal {
				if isRadixIntColumnType(vt) {
					isFloat = false
				} else if isRadixFloatColumnType(vt) {
					isFloat = true
				} else {
					return nil, false
				}
			} else {
				isFloat = isRadixFloatColumnType(vt)
			}
			inpIdx, exists := inputBySlot[slot]
			if !exists {
				inpIdx = len(plan.aggInputs)
				inputBySlot[slot] = inpIdx
				plan.aggInputs = append(plan.aggInputs, radixAggInput{
					colSlot: slot,
					isFloat: isFloat,
					needVal: needVal,
					valPos:  -1,
				})
			} else if needVal {
				plan.aggInputs[inpIdx].needVal = true
				plan.aggInputs[inpIdx].isFloat = isFloat
			}
			plan.aggs[i] = radixAggSpec{
				op:       a.op,
				colSlot:  slot,
				inputIdx: inpIdx,
				isFloat:  isFloat,
			}
		default:
			return nil, false
		}
	}

	for i := range plan.aggInputs {
		if plan.aggInputs[i].needVal {
			plan.aggInputs[i].valPos = plan.valInputCount
			plan.valInputCount++
		}
	}

	plan.countStarOnly = len(plan.aggs) == 1 && plan.aggs[0].op == AggCountStar
	plan.dictPreAggStr = plan.shape == radixShapeString && plan.countStarOnly
	plan.dictPreAggStrAggs = plan.shape == radixShapeString && !plan.countStarOnly && len(plan.aggs) > 0
	plan.dictPreAggStrNoAgg = plan.shape == radixShapeString && len(plan.aggs) == 0
	plan.supportsLocalPreAgg = plan.shape == radixShapeInt64 ||
		plan.shape == radixShapeInt64Pair ||
		plan.shape == radixShapeInt64String ||
		plan.shape == radixShapeInt64Int64String

	keyNullBits := plan.numIntKeys
	if plan.hasStrKey {
		keyNullBits++
	}
	if plan.supportsLocalPreAgg {
		plan.preAggBit = uint64(1) << uint(keyNullBits)
		plan.aggNullBase = uint(keyNullBits + 1)
	} else {
		plan.aggNullBase = uint(keyNullBits)
	}
	totalNullBits := int(plan.aggNullBase) + len(plan.aggInputs)
	switch {
	case totalNullBits <= 8:
		plan.nullMaskBytes = 1
	case totalNullBits <= 32:
		plan.nullMaskBytes = 4
	case totalNullBits <= 64:
		plan.nullMaskBytes = 8
	default:
		return nil, false
	}

	// Populate per-agg precomputed valPos, nullBit, and wireBytes.
	for i := range plan.aggs {
		spec := &plan.aggs[i]
		spec.valPos = -1
		if spec.inputIdx >= 0 {
			spec.valPos = plan.aggInputs[spec.inputIdx].valPos
			spec.nullBit = uint64(1) << (plan.aggNullBase + uint(spec.inputIdx))
		}
		switch spec.op {
		case AggCountStar, AggCount:
			spec.wireBytes = 8
		case AggSum, AggAvg:
			if spec.isFloat {
				spec.wireBytes = 16
			} else {
				spec.wireBytes = 24
			}
		case AggMin, AggMax:
			spec.wireBytes = 16
		}
		plan.aggWireBytes += spec.wireBytes
	}

	// Preclassify pure integer aggregate combinations for inline Phase-2 fast paths.
	allIntAggs := len(plan.aggs) > 0 && !plan.countStarOnly
	for i := range plan.aggs {
		spec := &plan.aggs[i]
		plan.allAggNullMask |= spec.nullBit
		if spec.isFloat {
			allIntAggs = false
		}
		if i < len(plan.fastValPos) {
			plan.fastValPos[i] = spec.valPos
		}
	}
	if allIntAggs {
		switch {
		case len(plan.aggs) == 1 && (plan.aggs[0].op == AggSum || plan.aggs[0].op == AggAvg):
			plan.aggFastKind = radixAggFast1IntSumAvg
		case len(plan.aggs) == 1 && plan.aggs[0].op == AggMin:
			plan.aggFastKind = radixAggFast1IntMin
		case len(plan.aggs) == 1 && plan.aggs[0].op == AggMax:
			plan.aggFastKind = radixAggFast1IntMax
		case len(plan.aggs) == 2 && plan.aggs[0].op == AggCountStar &&
			(plan.aggs[1].op == AggSum || plan.aggs[1].op == AggAvg):
			plan.aggFastKind = radixAggFastCountStarIntSumAvg
		case len(plan.aggs) == 3 && plan.aggs[0].op == AggCountStar &&
			(plan.aggs[1].op == AggSum || plan.aggs[1].op == AggAvg) &&
			(plan.aggs[2].op == AggSum || plan.aggs[2].op == AggAvg):
			plan.aggFastKind = radixAggFastCountStar2IntSumAvg
		default:
			plan.aggFastKind = radixAggFastAllInt
		}
	}

	// All single-string plans only carry a 1-bit key isNull flag in the record
	// header (agg states are pre-aggregated on the wire), so they always use
	// the compact 8-byte packed [isNull<<56 | hash56] header. Other shapes use
	// the 8-byte packed header whenever nullMaskBytes == 1, and a 16-byte
	// aligned [mask uint64][hash uint64] header otherwise.
	if plan.dictPreAggStr || plan.dictPreAggStrAggs || plan.dictPreAggStrNoAgg {
		plan.packHashMask = true
		plan.keyOffset = 8
	} else if plan.nullMaskBytes == 1 {
		plan.packHashMask = true
		plan.keyOffset = 8
	} else {
		plan.packHashMask = false
		plan.keyOffset = 16
	}

	var fixed int
	switch {
	case plan.dictPreAggStr:
		fixed = 8 + 8 + 4 // packed hdr (isNull+hash) + int64 count + uint32 strLen
	case plan.dictPreAggStrAggs:
		fixed = 8 + plan.aggWireBytes + 4 // packed hdr (isNull+hash) + agg states + uint32 strLen
	case plan.dictPreAggStrNoAgg:
		fixed = 8 + 4 // packed hdr (isNull+hash) + uint32 strLen
	default:
		fixed = plan.keyOffset + plan.numIntKeys*8 + plan.valInputCount*8
		if plan.hasStrKey {
			fixed += 4 // uint32 string length prefix
		}
	}
	plan.fixedBytes = fixed
	if plan.supportsLocalPreAgg {
		preFixed := plan.keyOffset + plan.numIntKeys*8
		if plan.countStarOnly {
			preFixed += 8 // int64 count
		} else if len(plan.aggs) > 0 {
			preFixed += plan.aggWireBytes
		}
		if plan.hasStrKey {
			preFixed += 4 // uint32 string length prefix
		}
		plan.preAggFixedBytes = preFixed
	}
	return plan, true
}

func matchRadixExtractIntExpr(
	ce *CompiledExpr,
	nCols int,
	colValid []bool,
	colTypes []collections.ColumnStoreValueType,
) (radixIntKeySource, bool) {
	if ce == nil || ce.kind != ExprFunc {
		return radixIntKeySource{}, false
	}
	if ce.fn == fnCast && !cb1b11ForceDisable.Load() {
		inner, minBits, ok := unwrapSafeIntCastExpr(ce)
		if !ok {
			return radixIntKeySource{}, false
		}
		src, mok := matchRadixExtractIntExpr(inner, nCols, colValid, colTypes)
		if !mok || !radixExtractFitsSignedBits(src, colTypes[src.colSlot], minBits) {
			return radixIntKeySource{}, false
		}
		return src, true
	}
	var (
		field extractFieldKind
		arg   *CompiledExpr
	)
	switch ce.fn {
	case fnExtract:
		if len(ce.args) != 2 || !isRadixIntOnlyExtractField(ce.extractField) {
			return radixIntKeySource{}, false
		}
		field = ce.extractField
		arg = ce.args[1]
	case fnToHour:
		if len(ce.args) != 1 {
			return radixIntKeySource{}, false
		}
		field = extractFieldHour
		arg = ce.args[0]
	default:
		return radixIntKeySource{}, false
	}
	if arg == nil {
		return radixIntKeySource{}, false
	}
	if arg.kind == ExprFieldRef && arg.slotIdx >= 0 && arg.slotIdx < nCols && len(arg.subPath) == 0 && colValid[arg.slotIdx] {
		if ce.fn != fnExtract {
			return radixIntKeySource{}, false
		}
		vt := colTypes[arg.slotIdx]
		if vt == collections.ColumnStoreValueString {
			return radixIntKeySource{
				colSlot:      arg.slotIdx,
				isExtract:    true,
				extractField: field,
				isStrExtract: true,
			}, true
		}
		if isRadixIntColumnType(vt) {
			return radixIntKeySource{
				colSlot:      arg.slotIdx,
				isExtract:    true,
				extractField: field,
				isStrExtract: false,
			}, true
		}
		return radixIntKeySource{}, false
	}
	// Unwrap TO_TIMESTAMP(DIV(col, 1000000)) (and INTDIV(col, 1000000), which
	// shares fnDiv). Do NOT unwrap float `/` because float division rounds
	// differently at xx:59:59.999999 boundaries. Exclude ColumnStoreValueUint64
	// because values > math.MaxInt64 wrap in ProjectedColumnInt64.
	if arg.kind == ExprFunc && arg.fn == fnToTimestamp && len(arg.args) == 1 {
		inner := arg.args[0]
		if inner != nil && inner.kind == ExprFunc && inner.fn == fnDiv && len(inner.args) == 2 {
			colExpr := inner.args[0]
			divExpr := inner.args[1]
			if colExpr != nil && colExpr.kind == ExprFieldRef &&
				colExpr.slotIdx >= 0 && colExpr.slotIdx < nCols &&
				len(colExpr.subPath) == 0 && colValid[colExpr.slotIdx] &&
				divExpr != nil && divExpr.kind == ExprLiteral &&
				((divExpr.lit.Kind == KindInt64 && divExpr.lit.I64 == 1_000_000) ||
					(divExpr.lit.Kind == KindUint64 && divExpr.lit.U64 == 1_000_000)) {
				vt := colTypes[colExpr.slotIdx]
				if isRadixIntColumnType(vt) && vt != collections.ColumnStoreValueUint64 {
					return radixIntKeySource{
						colSlot:          colExpr.slotIdx,
						isExtract:        true,
						extractField:     field,
						extractTransform: radixExtractIntDiv1e6PGTS,
						isStrExtract:     false,
					}, true
				}
			}
		}
		return radixIntKeySource{}, false
	}
	// Unwrap fromUnixTimestamp64Micro(col) for EXTRACT(field FROM ...) and
	// toHour(fromUnixTimestamp64Micro(col)). Exclude extractFieldMicroseconds
	// (sub-second microseconds depend on the remainder) and ColumnStoreValueUint64
	// (scalarValueAsInt64 returns NULL for uint64 > math.MaxInt64).
	if arg.kind == ExprFunc && arg.fn == fnFromUnixTimestamp64Micro && len(arg.args) == 1 && field != extractFieldMicroseconds {
		colExpr := arg.args[0]
		if colExpr != nil && colExpr.kind == ExprFieldRef &&
			colExpr.slotIdx >= 0 && colExpr.slotIdx < nCols &&
			len(colExpr.subPath) == 0 && colValid[colExpr.slotIdx] {
			vt := colTypes[colExpr.slotIdx]
			if isRadixIntColumnType(vt) && vt != collections.ColumnStoreValueUint64 {
				return radixIntKeySource{
					colSlot:          colExpr.slotIdx,
					isExtract:        true,
					extractField:     field,
					extractTransform: radixExtractIntUnixMicro,
					isStrExtract:     false,
				}, true
			}
		}
	}
	return radixIntKeySource{}, false
}

func matchRadixDateTruncExpr(
	ce *CompiledExpr,
	nCols int,
	colValid []bool,
	colTypes []collections.ColumnStoreValueType,
) (radixIntKeySource, bool) {
	if ce == nil || ce.kind != ExprFunc || ce.fn != fnDateTrunc || len(ce.args) != 2 {
		return radixIntKeySource{}, false
	}
	if ce.dateUnit < dateUnitSecond || ce.dateUnit > dateUnitYear {
		return radixIntKeySource{}, false
	}
	arg := ce.args[1]
	if arg == nil || arg.kind != ExprFieldRef || arg.slotIdx < 0 || arg.slotIdx >= nCols || len(arg.subPath) != 0 || !colValid[arg.slotIdx] {
		return radixIntKeySource{}, false
	}
	vt := colTypes[arg.slotIdx]
	if vt == collections.ColumnStoreValueString {
		return radixIntKeySource{
			colSlot:        arg.slotIdx,
			isDateTrunc:    true,
			dateTruncUnit:  ce.dateUnit,
			isStrDateTrunc: true,
		}, true
	}
	// Exclude ColumnStoreValueUint64 because values > math.MaxInt64 map to NULL
	// under parseTimestampValue whereas ProjectedColumnInt64 wraps them to negative int64.
	if isRadixIntColumnType(vt) && vt != collections.ColumnStoreValueUint64 {
		return radixIntKeySource{
			colSlot:        arg.slotIdx,
			isDateTrunc:    true,
			dateTruncUnit:  ce.dateUnit,
			isStrDateTrunc: false,
		}, true
	}
	return radixIntKeySource{}, false
}

const radixMaxExpandedExprNodes = 128

// resolveRadixPreProjectExpr recursively substitutes PreProject slot references
// (with empty subPath) so chained PreProject expressions resolve to underlying
// typed columnar slots, while bounding total expanded AST evaluation cost to
// maxNodes so doubling alias chains cannot cause exponential work.
func resolveRadixPreProjectExpr(
	ce *CompiledExpr,
	preProj map[int]*CompiledExpr,
	preProjCost map[int]int,
	depth int,
	cost *int,
	maxNodes int,
) (*CompiledExpr, bool) {
	if ce == nil {
		return nil, true
	}
	if depth > 16 {
		return nil, false
	}
	switch ce.kind {
	case ExprFieldRef:
		if len(ce.subPath) == 0 && len(preProj) > 0 {
			if pp, ok := preProj[ce.slotIdx]; ok {
				c := preProjCost[ce.slotIdx]
				if c <= 0 {
					c = 1
				}
				*cost += c
				if *cost > maxNodes {
					return nil, false
				}
				return pp, true
			}
		}
		*cost++
		if *cost > maxNodes {
			return nil, false
		}
		return ce, true
	case ExprLiteral:
		*cost++
		if *cost > maxNodes {
			return nil, false
		}
		return ce, true
	case ExprUnary:
		*cost++
		if *cost > maxNodes {
			return nil, false
		}
		ch, ok := resolveRadixPreProjectExpr(ce.child, preProj, preProjCost, depth+1, cost, maxNodes)
		if !ok {
			return nil, false
		}
		if ch == ce.child {
			return ce, true
		}
		cp := *ce
		cp.child = ch
		return &cp, true
	case ExprBinary:
		*cost++
		if *cost > maxNodes {
			return nil, false
		}
		l, ok := resolveRadixPreProjectExpr(ce.left, preProj, preProjCost, depth+1, cost, maxNodes)
		if !ok {
			return nil, false
		}
		r, ok := resolveRadixPreProjectExpr(ce.right, preProj, preProjCost, depth+1, cost, maxNodes)
		if !ok {
			return nil, false
		}
		if l == ce.left && r == ce.right {
			return ce, true
		}
		cp := *ce
		cp.left = l
		cp.right = r
		return &cp, true
	case ExprFunc:
		*cost++
		if *cost > maxNodes {
			return nil, false
		}
		var newArgs []*CompiledExpr
		for i, a := range ce.args {
			ra, ok := resolveRadixPreProjectExpr(a, preProj, preProjCost, depth+1, cost, maxNodes)
			if !ok {
				return nil, false
			}
			if ra != a && newArgs == nil {
				newArgs = make([]*CompiledExpr, len(ce.args))
				copy(newArgs, ce.args[:i])
			}
			if newArgs != nil {
				newArgs[i] = ra
			}
		}
		if newArgs == nil {
			return ce, true
		}
		cp := *ce
		cp.args = newArgs
		return &cp, true
	default:
		*cost++
		if *cost > maxNodes {
			return nil, false
		}
		return ce, true
	}
}

func isRadixPureDerivedUnaryOp(op UnaryOp) bool {
	switch op {
	case OpNeg, OpBitNot, OpNot, OpIsNull, OpIsNotNull:
		return true
	default:
		return false
	}
}

func isRadixPureDerivedBinaryOp(op BinaryOp) bool {
	switch op {
	case OpAdd, OpSub, OpMul, OpDiv, OpMod,
		OpBitAnd, OpBitOr, OpBitXor,
		OpEq, OpNeq, OpLt, OpLte, OpGt, OpGte,
		OpIsDistinctFrom, OpIsNotDistinctFrom,
		OpAnd, OpOr:
		return true
	default:
		return false
	}
}

func isRadixPureDerivedFunc(fn funcID) bool {
	switch fn {
	case fnAbs, fnCoalesce, fnNullIf, fnCase, fnCond:
		return true
	default:
		return false
	}
}

// isRadixPureDerivedIntExpr reports whether ce is a pure deterministic
// expression referencing ONLY baseSlot (with empty subPath) and constants.
func isRadixPureDerivedIntExpr(ce *CompiledExpr, baseSlot int) bool {
	if ce == nil {
		return false
	}
	switch ce.kind {
	case ExprLiteral:
		return true
	case ExprFieldRef:
		return ce.slotIdx == baseSlot && len(ce.subPath) == 0
	case ExprUnary:
		return isRadixPureDerivedUnaryOp(ce.unOp) && isRadixPureDerivedIntExpr(ce.child, baseSlot)
	case ExprBinary:
		return !ce.matchArrayElem && !ce.mongoTypeBracket &&
			isRadixPureDerivedBinaryOp(ce.binOp) &&
			isRadixPureDerivedIntExpr(ce.left, baseSlot) &&
			isRadixPureDerivedIntExpr(ce.right, baseSlot)
	case ExprFunc:
		if !isRadixPureDerivedFunc(ce.fn) {
			return false
		}
		for _, a := range ce.args {
			if !isRadixPureDerivedIntExpr(a, baseSlot) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

// matchRadixSingleIntDerivedExpr reports whether ce is a pure deterministic
// expression referencing at most one valid typed integer columnar slot.
func matchRadixSingleIntDerivedExpr(
	ce *CompiledExpr,
	nCols int,
	colValid []bool,
	colTypes []collections.ColumnStoreValueType,
) (int, bool) {
	foundSlot := -1
	var walk func(e *CompiledExpr) bool
	walk = func(e *CompiledExpr) bool {
		if e == nil {
			return false
		}
		switch e.kind {
		case ExprLiteral:
			return true
		case ExprFieldRef:
			if len(e.subPath) != 0 || e.slotIdx < 0 || e.slotIdx >= nCols || !colValid[e.slotIdx] || !isRadixIntColumnType(colTypes[e.slotIdx]) {
				return false
			}
			if foundSlot == -1 {
				foundSlot = e.slotIdx
			} else if foundSlot != e.slotIdx {
				return false
			}
			return true
		case ExprUnary:
			return isRadixPureDerivedUnaryOp(e.unOp) && walk(e.child)
		case ExprBinary:
			return !e.matchArrayElem && !e.mongoTypeBracket &&
				isRadixPureDerivedBinaryOp(e.binOp) && walk(e.left) && walk(e.right)
		case ExprFunc:
			if !isRadixPureDerivedFunc(e.fn) {
				return false
			}
			for _, a := range e.args {
				if !walk(a) {
					return false
				}
			}
			return true
		default:
			return false
		}
	}
	if !walk(ce) {
		return -1, false
	}
	return foundSlot, true
}

func remapRadixExprBaseSlotToZero(ce *CompiledExpr, baseSlot int) *CompiledExpr {
	if ce == nil {
		return nil
	}
	switch ce.kind {
	case ExprLiteral:
		return ce
	case ExprFieldRef:
		if ce.slotIdx == 0 {
			return ce
		}
		cp := *ce
		cp.slotIdx = 0
		return &cp
	case ExprUnary:
		cp := *ce
		cp.child = remapRadixExprBaseSlotToZero(ce.child, baseSlot)
		return &cp
	case ExprBinary:
		cp := *ce
		cp.left = remapRadixExprBaseSlotToZero(ce.left, baseSlot)
		cp.right = remapRadixExprBaseSlotToZero(ce.right, baseSlot)
		return &cp
	case ExprFunc:
		cp := *ce
		cp.args = make([]*CompiledExpr, len(ce.args))
		for i, a := range ce.args {
			cp.args[i] = remapRadixExprBaseSlotToZero(a, baseSlot)
		}
		return &cp
	default:
		return ce
	}
}

func radixIntColumnBounds(vt collections.ColumnStoreValueType) (int64, int64) {
	switch vt {
	case collections.ColumnStoreValueInt8:
		return math.MinInt8, math.MaxInt8
	case collections.ColumnStoreValueInt16:
		return math.MinInt16, math.MaxInt16
	case collections.ColumnStoreValueInt32:
		return math.MinInt32, math.MaxInt32
	case collections.ColumnStoreValueUint8:
		return 0, math.MaxUint8
	case collections.ColumnStoreValueUint16:
		return 0, math.MaxUint16
	case collections.ColumnStoreValueUint32:
		return 0, math.MaxUint32
	default:
		return math.MinInt64, math.MaxInt64
	}
}

// radixDerivedSafeRange determines whether a slot-0-remapped derived expression
// is guaranteed infallible across all values of baseType, or returns a
// conservative [safeMin, safeMax] int64 range where it cannot error.
// An empty range (safeMin > safeMax) indicates every non-null key must be validated.
func radixDerivedSafeRange(ce *CompiledExpr, baseType collections.ColumnStoreValueType) (infallible bool, safeMin, safeMax int64) {
	colMin, colMax := radixIntColumnBounds(baseType)
	if ce == nil {
		return true, math.MinInt64, math.MaxInt64
	}
	switch ce.kind {
	case ExprFieldRef, ExprLiteral:
		return true, math.MinInt64, math.MaxInt64
	case ExprUnary:
		if ce.child != nil {
			switch ce.unOp {
			case OpNeg, OpNot, OpIsNull, OpIsNotNull:
				if ce.child.kind == ExprFieldRef || ce.child.kind == ExprLiteral {
					return true, math.MinInt64, math.MaxInt64
				}
			case OpBitNot:
				if ce.child.kind == ExprFieldRef ||
					(ce.child.kind == ExprLiteral && (ce.child.lit.Kind == KindInt64 || ce.child.lit.Kind == KindUint64 || ce.child.lit.IsNullOrMissing())) {
					return true, math.MinInt64, math.MaxInt64
				}
			}
		}
		return false, 1, 0
	case ExprBinary:
		if ce.left == nil || ce.right == nil {
			return false, 1, 0
		}
		switch ce.binOp {
		case OpEq, OpNeq, OpLt, OpLte, OpGt, OpGte, OpIsDistinctFrom, OpIsNotDistinctFrom, OpAnd, OpOr:
			lInf, lMin, lMax := radixDerivedSafeRange(ce.left, baseType)
			rInf, rMin, rMax := radixDerivedSafeRange(ce.right, baseType)
			if lInf && rInf {
				return true, math.MinInt64, math.MaxInt64
			}
			sMin := max(lMin, rMin)
			sMax := min(lMax, rMax)
			return colMin >= sMin && colMax <= sMax && sMin <= sMax, sMin, sMax
		}
		// Fast exact bounds for 1-level arithmetic (c op k) and (k op c) with KindInt64 constant k.
		var k int64
		cLeft := ce.left.kind == ExprFieldRef && ce.right.kind == ExprLiteral && ce.right.lit.Kind == KindInt64
		cRight := ce.right.kind == ExprFieldRef && ce.left.kind == ExprLiteral && ce.left.lit.Kind == KindInt64
		if !cLeft && !cRight {
			return false, 1, 0
		}
		if cLeft {
			k = ce.right.lit.I64
		} else {
			k = ce.left.lit.I64
		}
		switch ce.binOp {
		case OpAdd:
			// Under SQL semantics, positive int64 overflow promotes to Uint64 (never errors);
			// negative overflow errors iff c < MinInt64 - k (when k < 0).
			if k >= 0 {
				return true, math.MinInt64, math.MaxInt64
			}
			sMin := math.MinInt64 - k
			return colMin >= sMin, sMin, math.MaxInt64
		case OpSub:
			if cLeft {
				// c - k: negative overflow errors iff k > 0 && c < MinInt64 + k.
				if k <= 0 {
					return true, math.MinInt64, math.MaxInt64
				}
				sMin := math.MinInt64 + k
				return colMin >= sMin, sMin, math.MaxInt64
			}
			// k - c: negative overflow errors iff c > 0 && k < MinInt64 + c (impossible when k >= -1).
			if k >= -1 {
				return true, math.MinInt64, math.MaxInt64
			}
			sMax := k - math.MinInt64 // positive, <= MaxInt64 - 1
			return colMax <= sMax, math.MinInt64, sMax
		case OpMul:
			if k == 0 || k == 1 || k == -1 {
				return true, math.MinInt64, math.MaxInt64
			}
			var sMin, sMax int64
			if k > 1 {
				sMin = math.MinInt64 / k
				sMax = math.MaxInt64 / k
			} else {
				// k < -1
				sMin = math.MaxInt64 / k // negative
				sMax = -(math.MaxInt64 / (-k))
				if sMax < 0 {
					sMax = -sMax
				}
			}
			return colMin >= sMin && colMax <= sMax, sMin, sMax
		case OpBitAnd, OpBitOr, OpBitXor:
			return true, math.MinInt64, math.MaxInt64
		default:
			return false, 1, 0
		}
	default:
		return false, 1, 0
	}
}

// tryCompileRadixFuncDepInt64Keys attempts to collapse a multi-key GROUP BY
// containing a base typed integer column c and deterministic pure expressions
// solely of c and constants (e.g. GROUP BY c, c-1, c-2, c-3) onto the
// single-int64 radix fast path (radixShapeInt64).
func tryCompileRadixFuncDepInt64Keys(
	plan *radixGroupByPlan,
	resolvedKeys []*CompiledExpr,
	nCols int,
	colValid []bool,
	colTypes []collections.ColumnStoreValueType,
) bool {
	baseSlot := -1
	for _, ke := range resolvedKeys {
		if ke != nil && ke.kind == ExprFieldRef && ke.slotIdx >= 0 && ke.slotIdx < nCols && len(ke.subPath) == 0 && colValid[ke.slotIdx] && isRadixIntColumnType(colTypes[ke.slotIdx]) {
			baseSlot = ke.slotIdx
			break
		}
	}
	if baseSlot < 0 {
		return false
	}

	hasDerived := false
	for _, ke := range resolvedKeys {
		if ke.kind == ExprFieldRef && ke.slotIdx == baseSlot && len(ke.subPath) == 0 {
			continue
		}
		if !isRadixPureDerivedIntExpr(ke, baseSlot) {
			return false
		}
		hasDerived = true
	}

	// Either we have derived expressions (e.g. c-1, c-2, c-3) or duplicate base
	// keys (e.g. GROUP BY c, c). Both collapse cleanly to radixShapeInt64.
	plan.numIntKeys = 1
	plan.intKeys[0] = radixIntKeySource{colSlot: baseSlot}
	plan.hasDerivedKeys = hasDerived
	if hasDerived {
		plan.derivedKeyExpr = make([]*CompiledExpr, len(resolvedKeys))
	}

	baseType := colTypes[baseSlot]
	allInf := true
	safeMin := int64(math.MinInt64)
	safeMax := int64(math.MaxInt64)
	for i, ke := range resolvedKeys {
		if ke.kind == ExprFieldRef && ke.slotIdx == baseSlot && len(ke.subPath) == 0 {
			plan.origKeyRole[i] = radixKeyRoleInt0
			continue
		}
		remapped := remapRadixExprBaseSlotToZero(ke, baseSlot)
		plan.origKeyRole[i] = radixKeyRoleDerived
		plan.derivedKeyExpr[i] = remapped
		inf, sMin, sMax := radixDerivedSafeRange(remapped, baseType)
		if !inf {
			allInf = false
			if sMin > safeMin {
				safeMin = sMin
			}
			if sMax < safeMax {
				safeMax = sMax
			}
			plan.derivedValidateExprs = append(plan.derivedValidateExprs, remapped)
		}
	}
	plan.derivedKeysInfallible = allInf
	plan.derivedSafeMin = safeMin
	plan.derivedSafeMax = safeMax
	plan.shape = radixShapeInt64
	return true
}

// evalRadixExtractBytes mirrors CompiledExpr.evalExtract for string/bytes
// inputs on integer-only extract fields.
func evalRadixExtractBytes(field extractFieldKind, b []byte) (int64, bool) {
	if y, mo, d, h, mi, s, _, ok := parseASCIIDateTimePrefix(b); ok {
		switch field {
		case extractFieldYear:
			return int64(y), false
		case extractFieldMonth:
			return int64(mo), false
		case extractFieldDay:
			return int64(d), false
		case extractFieldHour:
			return int64(h), false
		case extractFieldMinute:
			return int64(mi), false
		case extractFieldSecond:
			return int64(s), false
		default:
			if len(b) == 19 {
				v := extractFromTime(field, time.Date(y, time.Month(mo), d, h, mi, s, 0, time.UTC))
				if v.Kind == KindInt64 {
					return v.I64, false
				}
				return 0, true
			}
		}
	} else if y, mo, d, ok := parseASCIIDate(b); ok {
		switch field {
		case extractFieldYear:
			return int64(y), false
		case extractFieldMonth:
			return int64(mo), false
		case extractFieldDay:
			return int64(d), false
		case extractFieldHour, extractFieldMinute, extractFieldSecond:
			return 0, false
		default:
			v := extractFromTime(field, time.Date(y, time.Month(mo), d, 0, 0, 0, 0, time.UTC))
			if v.Kind == KindInt64 {
				return v.I64, false
			}
			return 0, true
		}
	}
	t, ok := parseTimestampValueW6(StringBytesValue(b))
	if !ok {
		return 0, true
	}
	v := extractFromTime(field, t)
	if v.Kind == KindInt64 {
		return v.I64, false
	}
	return 0, true
}

func isRadixFastInt64ExtractField(field extractFieldKind) bool {
	switch field {
	case extractFieldSecond, extractFieldMinute, extractFieldHour, extractFieldDOW, extractFieldISODOW:
		return true
	default:
		return false
	}
}

// evalRadixFastInt64Extract evaluates second/minute/hour/dow/isodow directly
// with Euclidean integer arithmetic for Unix timestamps inside
// [radixDateTruncMinUnix, radixDateTruncMaxUnix], matching time.Unix(sec, 0).UTC()
// identically (including negative pre-1970 timestamps) and falling back cleanly
// outside that range.
func evalRadixFastInt64Extract(field extractFieldKind, sec int64) int64 {
	if sec < radixDateTruncMinUnix || sec > radixDateTruncMaxUnix {
		v, _ := evalRadixExtractInt64Slow(field, sec)
		return v
	}
	switch field {
	case extractFieldSecond:
		rem := sec % 60
		if rem < 0 {
			rem += 60
		}
		return rem
	case extractFieldMinute:
		rem := sec % 3600
		if rem < 0 {
			rem += 3600
		}
		return rem / 60
	case extractFieldHour:
		rem := sec % 86400
		if rem < 0 {
			rem += 86400
		}
		return rem / 3600
	case extractFieldDOW:
		days := sec / 86400
		if sec%86400 < 0 {
			days--
		}
		dow := (days + 4) % 7
		if dow < 0 {
			dow += 7
		}
		return dow
	case extractFieldISODOW:
		days := sec / 86400
		if sec%86400 < 0 {
			days--
		}
		dow := (days + 4) % 7
		if dow < 0 {
			dow += 7
		}
		if dow == 0 {
			return 7
		}
		return dow
	default:
		v, _ := evalRadixExtractInt64Slow(field, sec)
		return v
	}
}

func evalRadixExtractInt64Slow(field extractFieldKind, sec int64) (int64, bool) {
	v := extractFromTime(field, time.Unix(sec, 0).UTC())
	if v.Kind == KindInt64 {
		return v.I64, false
	}
	return 0, true
}

func evalRadixExtractInt64(field extractFieldKind, sec int64) (int64, bool) {
	if isRadixFastInt64ExtractField(field) && sec >= radixDateTruncMinUnix && sec <= radixDateTruncMaxUnix {
		return evalRadixFastInt64Extract(field, sec), false
	}
	return evalRadixExtractInt64Slow(field, sec)
}

func evalRadixExtractInt64Transformed(
	field extractFieldKind,
	transform radixExtractIntTransform,
	raw int64,
) (val int64, isNull bool, fallback bool) {
	switch transform {
	case radixExtractIntDirect:
		v, n := evalRadixExtractInt64(field, raw)
		return v, n, false
	case radixExtractIntDiv1e6PGTS:
		// Go integer division truncates toward zero, matching SQL DIV(raw, 1000000)
		// across all int64 values including negative timestamps (e.g. -500_000 -> 0 -> hour 0).
		sec := raw / 1_000_000
		if sec < pgTimestampMinUnixSec || sec >= pgTimestampEndUnixSec {
			// Fall back to exact interpreter for PostgreSQL to_timestamp out-of-range errors.
			return 0, false, true
		}
		v, n := evalRadixExtractInt64(field, sec)
		return v, n, false
	case radixExtractIntUnixMicro:
		// fromUnixTimestamp64Micro uses time.UnixMicro(raw).UTC(), which floors
		// negative sub-second timestamps toward -infinity (e.g. -500_000 -> -1s -> hour 23).
		sec := raw / 1_000_000
		if raw < 0 && raw%1_000_000 != 0 {
			sec--
		}
		v, n := evalRadixExtractInt64(field, sec)
		return v, n, false
	default:
		return 0, false, true
	}
}

const (
	radixDateTruncMinUnix int64 = -62167219200 // 0000-01-01 00:00:00 UTC
	radixDateTruncMaxUnix int64 = 253402300799 // 9999-12-31 23:59:59 UTC
)

// civilDaysFromYMD returns days since 1970-01-01 (Unix epoch) for proleptic
// Gregorian date (y, m, d) with y in [0, 9999], m in [1, 12], d in [1, 31].
func civilDaysFromYMD(y, m, d int) int64 {
	if m <= 2 {
		y--
	}
	var era int
	if y >= 0 {
		era = y / 400
	} else {
		era = (y - 399) / 400
	}
	yoe := y - era*400
	var mp int
	if m > 2 {
		mp = m - 3
	} else {
		mp = m + 9
	}
	doy := (153*mp+2)/5 + d - 1
	doe := yoe*365 + yoe/4 - yoe/100 + doy
	return int64(era)*146097 + int64(doe) - 719468
}

// civilYMDFromDays converts days since 1970-01-01 to proleptic Gregorian (y, m, d).
func civilYMDFromDays(z int64) (y, m, d int) {
	z += 719468
	var era int64
	if z >= 0 {
		era = z / 146097
	} else {
		era = (z - 146096) / 146097
	}
	doe := uint64(z - era*146097)
	yoe := (doe - doe/1460 + doe/36524 - doe/146096) / 365
	y64 := int64(yoe) + era*400
	doy := doe - (365*yoe + yoe/4 - yoe/100)
	mp := (5*doy + 2) / 153
	d = int(doy - (153*mp+2)/5 + 1)
	if mp < 10 {
		m = int(mp) + 3
	} else {
		m = int(mp) - 9
	}
	if m <= 2 {
		y64++
	}
	return int(y64), m, d
}

// evalRadixDateTruncBytes mirrors CompiledExpr.evalDateTrunc for standard
// space-separated 4-digit-year ASCII timestamps ("YYYY-MM-DD HH:MM:SS...") and
// ASCII dates ("YYYY-MM-DD"). Returns ok=false for 'T' separators or any
// non-standard/invalid non-empty input so callers fall back to evalDateTrunc
// with 100% bit-for-bit parity.
func evalRadixDateTruncBytes(unit dateTruncUnit, b []byte) (sec int64, isNull bool, ok bool) {
	if len(b) == 0 {
		return 0, true, true
	}
	if y, mo, d, h, mi, s, sep, parsed := parseASCIIDateTimePrefix(b); parsed {
		if sep != ' ' {
			return 0, false, false
		}
		switch unit {
		case dateUnitSecond:
			return civilDaysFromYMD(y, mo, d)*86400 + int64(h*3600+mi*60+s), false, true
		case dateUnitMinute:
			return civilDaysFromYMD(y, mo, d)*86400 + int64(h*3600+mi*60), false, true
		case dateUnitHour:
			return civilDaysFromYMD(y, mo, d)*86400 + int64(h*3600), false, true
		case dateUnitDay:
			return civilDaysFromYMD(y, mo, d) * 86400, false, true
		case dateUnitMonth:
			return civilDaysFromYMD(y, mo, 1) * 86400, false, true
		case dateUnitYear:
			return civilDaysFromYMD(y, 1, 1) * 86400, false, true
		default:
			return 0, false, false
		}
	}
	if y, mo, d, parsed := parseASCIIDate(b); parsed {
		switch unit {
		case dateUnitSecond, dateUnitMinute, dateUnitHour, dateUnitDay:
			return civilDaysFromYMD(y, mo, d) * 86400, false, true
		case dateUnitMonth:
			return civilDaysFromYMD(y, mo, 1) * 86400, false, true
		case dateUnitYear:
			return civilDaysFromYMD(y, 1, 1) * 86400, false, true
		default:
			return 0, false, false
		}
	}
	return 0, false, false
}

// parseRadix2Digits parses two ASCII decimal digits using unsigned subtraction.
func parseRadix2Digits(a, b byte) (int, bool) {
	d0 := a - '0'
	d1 := b - '0'
	if d0 > 9 || d1 > 9 {
		return 0, false
	}
	return int(d0)*10 + int(d1), true
}

// parseRadix4Digits parses four ASCII decimal digits using unsigned subtraction.
func parseRadix4Digits(a, b, c, d byte) (int, bool) {
	d0 := a - '0'
	d1 := b - '0'
	d2 := c - '0'
	d3 := d - '0'
	if d0 > 9 || d1 > 9 || d2 > 9 || d3 > 9 {
		return 0, false
	}
	return int(d0)*1000 + int(d1)*100 + int(d2)*10 + int(d3), true
}

// radixDatePrefixCache caches the last parsed 10-byte "YYYY-MM-DD" prefix and
// its precomputed civil date/epoch base across consecutive dict entries.
type radixDatePrefixCache struct {
	keyLo   uint64
	keyHi   uint16
	valid   bool
	y       int
	mo      int
	d       int
	baseSec int64 // unit-truncated UTC epoch base for evalRadixDateTruncBytesCached
}

func evalRadixDateTruncBytesCached(unit dateTruncUnit, b []byte, cache *radixDatePrefixCache) (sec int64, isNull bool, ok bool) {
	if len(b) == 0 {
		return 0, true, true
	}
	if len(b) >= 19 {
		if b[10] != ' ' || b[13] != ':' || b[16] != ':' {
			return 0, false, false
		}
		kLo := binary.LittleEndian.Uint64(b[0:8])
		kHi := binary.LittleEndian.Uint16(b[8:10])
		var baseSec int64
		if cache.valid && kLo == cache.keyLo && kHi == cache.keyHi {
			baseSec = cache.baseSec
		} else {
			if b[4] != '-' || b[7] != '-' {
				return 0, false, false
			}
			y, yok := parseRadix4Digits(b[0], b[1], b[2], b[3])
			if !yok {
				return 0, false, false
			}
			mo, mook := parseRadix2Digits(b[5], b[6])
			if !mook || mo < 1 || mo > 12 {
				return 0, false, false
			}
			d, dok := parseRadix2Digits(b[8], b[9])
			if !dok || d < 1 || d > daysInMonth(y, mo) {
				return 0, false, false
			}
			switch unit {
			case dateUnitSecond, dateUnitMinute, dateUnitHour, dateUnitDay:
				baseSec = civilDaysFromYMD(y, mo, d) * 86400
			case dateUnitMonth:
				baseSec = civilDaysFromYMD(y, mo, 1) * 86400
			case dateUnitYear:
				baseSec = civilDaysFromYMD(y, 1, 1) * 86400
			default:
				return 0, false, false
			}
			cache.keyLo = kLo
			cache.keyHi = kHi
			cache.y = y
			cache.mo = mo
			cache.d = d
			cache.baseSec = baseSec
			cache.valid = true
		}
		h0, h1 := b[11]-'0', b[12]-'0'
		m0, m1 := b[14]-'0', b[15]-'0'
		s0, s1 := b[17]-'0', b[18]-'0'
		if h0 > 9 || h1 > 9 || m0 > 9 || m1 > 9 || s0 > 9 || s1 > 9 {
			return 0, false, false
		}
		h := int(h0)*10 + int(h1)
		mi := int(m0)*10 + int(m1)
		s := int(s0)*10 + int(s1)
		if h > 23 || mi > 59 || s > 59 {
			return 0, false, false
		}
		if len(b) > 19 && !validASCIIDateTimeSuffix(b[19:]) {
			return 0, false, false
		}
		switch unit {
		case dateUnitSecond:
			return baseSec + int64(h*3600+mi*60+s), false, true
		case dateUnitMinute:
			return baseSec + int64(h*3600+mi*60), false, true
		case dateUnitHour:
			return baseSec + int64(h*3600), false, true
		default:
			return baseSec, false, true
		}
	}
	return evalRadixDateTruncBytes(unit, b)
}

func evalRadixExtractBytesCached(field extractFieldKind, b []byte, cache *radixDatePrefixCache) (int64, bool) {
	if len(b) >= 19 && field <= extractFieldSecond {
		if (b[10] == ' ' || b[10] == 'T') && b[13] == ':' && b[16] == ':' {
			kLo := binary.LittleEndian.Uint64(b[0:8])
			kHi := binary.LittleEndian.Uint16(b[8:10])
			var y, mo, d int
			if cache.valid && kLo == cache.keyLo && kHi == cache.keyHi {
				y, mo, d = cache.y, cache.mo, cache.d
			} else {
				if b[4] != '-' || b[7] != '-' {
					return evalRadixExtractBytes(field, b)
				}
				var ok bool
				if y, ok = parseRadix4Digits(b[0], b[1], b[2], b[3]); !ok {
					return evalRadixExtractBytes(field, b)
				}
				if mo, ok = parseRadix2Digits(b[5], b[6]); !ok || mo < 1 || mo > 12 {
					return evalRadixExtractBytes(field, b)
				}
				if d, ok = parseRadix2Digits(b[8], b[9]); !ok || d < 1 || d > daysInMonth(y, mo) {
					return evalRadixExtractBytes(field, b)
				}
				cache.keyLo = kLo
				cache.keyHi = kHi
				cache.y = y
				cache.mo = mo
				cache.d = d
				cache.valid = true
			}
			h0, h1 := b[11]-'0', b[12]-'0'
			m0, m1 := b[14]-'0', b[15]-'0'
			s0, s1 := b[17]-'0', b[18]-'0'
			if h0 <= 9 && h1 <= 9 && m0 <= 9 && m1 <= 9 && s0 <= 9 && s1 <= 9 {
				h := int(h0)*10 + int(h1)
				mi := int(m0)*10 + int(m1)
				s := int(s0)*10 + int(s1)
				if h <= 23 && mi <= 59 && s <= 59 && (len(b) == 19 || validASCIIDateTimeSuffix(b[19:])) {
					switch field {
					case extractFieldYear:
						return int64(y), false
					case extractFieldMonth:
						return int64(mo), false
					case extractFieldDay:
						return int64(d), false
					case extractFieldHour:
						return int64(h), false
					case extractFieldMinute:
						return int64(mi), false
					case extractFieldSecond:
						return int64(s), false
					}
				}
			}
		}
	}
	return evalRadixExtractBytes(field, b)
}

// evalRadixDateTruncInt64 mirrors CompiledExpr.evalDateTrunc for UTC Unix-second
// int64 inputs in [0000-01-01 00:00:00, 9999-12-31 23:59:59]. Returns ok=false
// for out-of-range years where lexicographical order diverges from chronological order.
func evalRadixDateTruncInt64(unit dateTruncUnit, sec int64) (int64, bool) {
	if sec < radixDateTruncMinUnix || sec > radixDateTruncMaxUnix {
		return 0, false
	}
	switch unit {
	case dateUnitSecond:
		return sec, true
	case dateUnitMinute:
		rem := sec % 60
		if rem < 0 {
			rem += 60
		}
		return sec - rem, true
	case dateUnitHour:
		rem := sec % 3600
		if rem < 0 {
			rem += 3600
		}
		return sec - rem, true
	case dateUnitDay:
		rem := sec % 86400
		if rem < 0 {
			rem += 86400
		}
		return sec - rem, true
	case dateUnitMonth:
		rem := sec % 86400
		if rem < 0 {
			rem += 86400
		}
		days := (sec - rem) / 86400
		y, m, _ := civilYMDFromDays(days)
		return civilDaysFromYMD(y, m, 1) * 86400, true
	case dateUnitYear:
		rem := sec % 86400
		if rem < 0 {
			rem += 86400
		}
		days := (sec - rem) / 86400
		y, _, _ := civilYMDFromDays(days)
		return civilDaysFromYMD(y, 1, 1) * 86400, true
	default:
		return 0, false
	}
}

func writeDateTruncUnix19(dst []byte, sec int64) {
	rem := sec % 86400
	if rem < 0 {
		rem += 86400
	}
	days := (sec - rem) / 86400
	y, mo, d := civilYMDFromDays(days)
	sod := int(rem)
	h := sod / 3600
	sod -= h * 3600
	mi := sod / 60
	s := sod - mi*60

	dst[0] = byte('0' + y/1000)
	dst[1] = byte('0' + (y/100)%10)
	dst[2] = byte('0' + (y/10)%10)
	dst[3] = byte('0' + y%10)
	dst[4] = '-'
	dst[5] = byte('0' + mo/10)
	dst[6] = byte('0' + mo%10)
	dst[7] = '-'
	dst[8] = byte('0' + d/10)
	dst[9] = byte('0' + d%10)
	dst[10] = ' '
	dst[11] = byte('0' + h/10)
	dst[12] = byte('0' + h%10)
	dst[13] = ':'
	dst[14] = byte('0' + mi/10)
	dst[15] = byte('0' + mi%10)
	dst[16] = ':'
	dst[17] = byte('0' + s/10)
	dst[18] = byte('0' + s%10)
}

func formatRadixDateTruncUnix(sec int64, arena *ByteArena, clone bool) (Value, error) {
	if clone || arena == nil {
		var buf [19]byte
		writeDateTruncUnix19(buf[:], sec)
		return StringValue(string(buf[:])), nil
	}
	dst, err := arena.Alloc(19)
	if err != nil {
		return Value{}, err
	}
	writeDateTruncUnix19(dst, sec)
	return StringBytesValue(dst), nil
}

func materializeRadixIntKeyVal(k int64, isDateTrunc bool, cloneStrings bool, arena *ByteArena) (Value, error) {
	if !isDateTrunc {
		return Int64Value(k), nil
	}
	return formatRadixDateTruncUnix(k, arena, cloneStrings)
}

// ---------------------------------------------------------------------------
// Hashing helpers (top bits select partition; low bits select hash-table slot)
// ---------------------------------------------------------------------------

func radixHashInt64(k int64, isNull bool, seed uint64) uint64 {
	if isNull {
		return fmix64(0x9e3779b97f4a7c15 ^ seed)
	}
	return fmix64(uint64(k) ^ seed)
}

// radixHashInt64Pair0 computes an order-sensitive full-avalanche 64-bit hash
// for a non-null (k0, k1) pair using a two-multiply 128-bit wyhash-style mix.
// Kept compact so the Go compiler inlines it into hot Phase-1 scatter loops.
func radixHashInt64Pair0(k0, k1 int64) uint64 {
	hi1, lo1 := bits.Mul64(uint64(k0)^0x9e3779b97f4a7c15, uint64(k1)^0xbf58476d1ce4e5b9)
	hi2, lo2 := bits.Mul64(hi1^lo1^uint64(k0)^bits.RotateLeft64(uint64(k1), 17), 0x94d049bb133111eb)
	return hi2 ^ lo2
}

func radixHashInt64Pair(k0, k1 int64, keyNullMask uint8, seed uint64) uint64 {
	h := radixHashInt64Pair0(k0, k1)
	if keyNullMask != 0 {
		h ^= fmix64(uint64(keyNullMask) * 0x517cc1b727220a95)
	}
	if seed != 0 {
		h = fmix64(h ^ seed)
	}
	return h
}

func radixHashString(s []byte, isNull bool, seed uint64) uint64 {
	if isNull {
		return fmix64(0xbf58476d1ce4e5b9 ^ seed)
	}
	if seed == 0 {
		return xxh3.Hash(s)
	}
	return xxh3.HashSeed(s, seed)
}

const radixEmptyStrHash uint64 = 0x2d06800538d394c2 // xxh3.Hash(nil)

func radixHashStrBytes(s []byte) uint64 {
	if len(s) == 0 {
		return radixEmptyStrHash
	}
	return xxh3.Hash(s)
}

func radixHashStrString(s string) uint64 {
	if len(s) == 0 {
		return radixEmptyStrHash
	}
	return xxh3.HashString(s)
}

func radixCombineInt64StrHash(k0 int64, strHash uint64, keyNullMask uint8, seed uint64) uint64 {
	sSeed := fmix64(uint64(k0)^seed) ^ uint64(keyNullMask)*0x9e3779b97f4a7c15
	if keyNullMask&2 != 0 {
		return fmix64(sSeed ^ 0xbf58476d1ce4e5b9)
	}
	return fmix64(sSeed ^ (strHash*0x9e3779b97f4a7c15 + 0x517cc1b727220a95))
}

// radixMixI64I64Str0 computes an order-sensitive full-avalanche 64-bit hash
// for non-null (k0, k1, strHash) using a single Mul64 + SplitMix64 finalizer
// instead of chaining four fmix64 calls.
func radixMixI64I64Str0(k0, k1 int64, strHash uint64) uint64 {
	hi, lo := bits.Mul64(uint64(k0)^0x9e3779b97f4a7c15, uint64(k1)^0xbf58476d1ce4e5b9)
	x := hi ^ lo ^ uint64(k0) ^ (uint64(k1) * 0x9e3779b97f4a7c15) ^ (strHash*0xd6e8feb86659fd93 + 0x517cc1b727220a95)
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func radixCombineInt64Int64StrHash(k0, k1 int64, strHash uint64, keyNullMask uint8, seed uint64) uint64 {
	if keyNullMask == 0 && seed == 0 {
		return radixMixI64I64Str0(k0, k1, strHash)
	}
	hi, lo := bits.Mul64(uint64(k0)^0x9e3779b97f4a7c15, uint64(k1)^0xbf58476d1ce4e5b9)
	x := hi ^ lo ^ uint64(k0) ^ (uint64(k1) * 0x9e3779b97f4a7c15) ^ uint64(keyNullMask)*0x9e3779b97f4a7c15
	if seed != 0 {
		x ^= fmix64(seed)
	}
	if keyNullMask&4 != 0 {
		x ^= 0xbf58476d1ce4e5b9
	} else {
		x ^= strHash*0xd6e8feb86659fd93 + 0x517cc1b727220a95
	}
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func radixHashInt64String(k0 int64, s []byte, keyNullMask uint8, seed uint64) uint64 {
	if keyNullMask&2 != 0 {
		return radixCombineInt64StrHash(k0, 0, keyNullMask, seed)
	}
	return radixCombineInt64StrHash(k0, radixHashStrBytes(s), keyNullMask, seed)
}

func radixHashInt64Int64String(k0, k1 int64, s []byte, keyNullMask uint8, seed uint64) uint64 {
	if keyNullMask&4 != 0 {
		return radixCombineInt64Int64StrHash(k0, k1, 0, keyNullMask, seed)
	}
	return radixCombineInt64Int64StrHash(k0, k1, radixHashStrBytes(s), keyNullMask, seed)
}

func radixNextSeed(seed uint64, depth int) uint64 {
	return fmix64(seed ^ (uint64(depth+1) * 0x9e3779b97f4a7c15))
}

// ---------------------------------------------------------------------------
// Native little-endian fixed-stride word I/O (portable big-endian fallback)
// ---------------------------------------------------------------------------

const radixNativeLE = runtime.GOARCH == "amd64" ||
	runtime.GOARCH == "arm64" ||
	runtime.GOARCH == "386" ||
	runtime.GOARCH == "arm" ||
	runtime.GOARCH == "loong64" ||
	runtime.GOARCH == "mipsle" ||
	runtime.GOARCH == "mips64le" ||
	runtime.GOARCH == "ppc64le" ||
	runtime.GOARCH == "riscv64" ||
	runtime.GOARCH == "wasm"

type radixRec2U64 struct{ w0, w1 uint64 }
type radixRec3U64 struct{ w0, w1, w2 uint64 }
type radixRec4U64 struct{ w0, w1, w2, w3 uint64 }
type radixRec5U64 struct{ w0, w1, w2, w3, w4 uint64 }

func writeRadixRec2U64(b []byte, n int, w0, w1 uint64) {
	if radixNativeLE {
		dst := (*radixRec2U64)(unsafe.Add(unsafe.Pointer(unsafe.SliceData(b)), n))
		dst.w0 = w0
		dst.w1 = w1
		return
	}
	_ = b[n+15]
	binary.LittleEndian.PutUint64(b[n:], w0)
	binary.LittleEndian.PutUint64(b[n+8:], w1)
}

func writeRadixRec3U64(b []byte, n int, w0, w1, w2 uint64) {
	if radixNativeLE {
		dst := (*radixRec3U64)(unsafe.Add(unsafe.Pointer(unsafe.SliceData(b)), n))
		dst.w0 = w0
		dst.w1 = w1
		dst.w2 = w2
		return
	}
	_ = b[n+23]
	binary.LittleEndian.PutUint64(b[n:], w0)
	binary.LittleEndian.PutUint64(b[n+8:], w1)
	binary.LittleEndian.PutUint64(b[n+16:], w2)
}

func writeRadixRec4U64(b []byte, n int, w0, w1, w2, w3 uint64) {
	if radixNativeLE {
		dst := (*radixRec4U64)(unsafe.Add(unsafe.Pointer(unsafe.SliceData(b)), n))
		dst.w0 = w0
		dst.w1 = w1
		dst.w2 = w2
		dst.w3 = w3
		return
	}
	_ = b[n+31]
	binary.LittleEndian.PutUint64(b[n:], w0)
	binary.LittleEndian.PutUint64(b[n+8:], w1)
	binary.LittleEndian.PutUint64(b[n+16:], w2)
	binary.LittleEndian.PutUint64(b[n+24:], w3)
}

func writeRadixRec5U64(b []byte, n int, w0, w1, w2, w3, w4 uint64) {
	if radixNativeLE {
		dst := (*radixRec5U64)(unsafe.Add(unsafe.Pointer(unsafe.SliceData(b)), n))
		dst.w0 = w0
		dst.w1 = w1
		dst.w2 = w2
		dst.w3 = w3
		dst.w4 = w4
		return
	}
	_ = b[n+39]
	binary.LittleEndian.PutUint64(b[n:], w0)
	binary.LittleEndian.PutUint64(b[n+8:], w1)
	binary.LittleEndian.PutUint64(b[n+16:], w2)
	binary.LittleEndian.PutUint64(b[n+24:], w3)
	binary.LittleEndian.PutUint64(b[n+32:], w4)
}

// copyShortPtr copies n > 0 bytes from src to dst without calling
// runtime.memmove for short payloads (<= 64 B). Fixed-size byte arrays have
// alignment 1, so these assignments are checkptr-safe at arbitrary unaligned
// byte offsets and compile to 1-2 inline unaligned loads+stores.
// Callers must guarantee n > 0 and both src and dst point to >= n valid bytes.
func copyShortPtr(dst, src unsafe.Pointer, n int) {
	if n <= 64 {
		if n >= 32 {
			*(*[32]byte)(dst) = *(*[32]byte)(src)
			if n > 32 {
				*(*[32]byte)(unsafe.Add(dst, n-32)) = *(*[32]byte)(unsafe.Add(src, n-32))
			}
			return
		}
		if n >= 16 {
			*(*[16]byte)(dst) = *(*[16]byte)(src)
			if n > 16 {
				*(*[16]byte)(unsafe.Add(dst, n-16)) = *(*[16]byte)(unsafe.Add(src, n-16))
			}
			return
		}
		if n >= 8 {
			*(*[8]byte)(dst) = *(*[8]byte)(src)
			if n > 8 {
				*(*[8]byte)(unsafe.Add(dst, n-8)) = *(*[8]byte)(unsafe.Add(src, n-8))
			}
			return
		}
		if n >= 4 {
			*(*[4]byte)(dst) = *(*[4]byte)(src)
			if n > 4 {
				*(*[4]byte)(unsafe.Add(dst, n-4)) = *(*[4]byte)(unsafe.Add(src, n-4))
			}
			return
		}
		if n >= 2 {
			*(*[2]byte)(dst) = *(*[2]byte)(src)
			*(*byte)(unsafe.Add(dst, n-1)) = *(*byte)(unsafe.Add(src, n-1))
			return
		}
		*(*byte)(dst) = *(*byte)(src)
		return
	}
	copy(unsafe.Slice((*byte)(dst), n), unsafe.Slice((*byte)(src), n))
}

// radixSelChunkCap returns the per-worker row-selection chunk capacity used by
// bounded no-LUT/generic filter fallbacks when a query memory budget is active.
// Returning 0 indicates an unbounded query (no MaxMemoryBytes configured).
// Returning -1 indicates that even 1 index per worker exceeds the bounded
// selection sub-budget (maxMem/8), so the caller must reduce worker concurrency
// or reject the query with ErrMemoryLimitExceeded.
func radixSelChunkCap(maxMem int64, workers int) int {
	if maxMem <= 0 {
		return 0
	}
	if workers < 1 {
		workers = 1
	}
	const intBytes = int64(unsafe.Sizeof(int(0)))
	perWorkerSelBytes := (maxMem / 8) / int64(workers)
	capRows := perWorkerSelBytes / intBytes
	if capRows < 1 {
		return -1
	}
	if capRows > 4096 {
		capRows = 4096
	}
	return int(capRows)
}

// planRadixSelectionBudget reserves bounded Phase-1 selection-buffer memory
// from maxMem/8 and clamps worker concurrency when needed so total per-worker
// selection slices never exceed the query memory budget.
func planRadixSelectionBudget(maxMem int64, workers int, needsSelection bool) (effWorkers int, selChunkCap int, selMemCap int64, err error) {
	if workers < 1 {
		workers = 1
	}
	if maxMem <= 0 || !needsSelection {
		return workers, 0, 0, nil
	}
	const intBytes = int64(unsafe.Sizeof(int(0)))
	selBudget := maxMem / 8
	maxWorkers := selBudget / intBytes
	if maxWorkers < 1 {
		return 0, 0, 0, ErrMemoryLimitExceeded
	}
	effWorkers = workers
	if int64(effWorkers) > maxWorkers {
		effWorkers = int(maxWorkers)
	}
	selChunkCap = radixSelChunkCap(maxMem, effWorkers)
	if selChunkCap < 1 {
		return 0, 0, 0, ErrMemoryLimitExceeded
	}
	selMemCap = int64(effWorkers) * int64(selChunkCap) * intBytes
	return effWorkers, selChunkCap, selMemCap, nil
}

// emitVisibleRowChunks streams every visible row index in batch to flush in
// bounded chunks of at most chunkCap entries without growing chunkBuf.
func emitVisibleRowChunks(
	ctx context.Context,
	batch *collections.ProjectedColumnBatch,
	chunkBuf []int,
	chunkCap int,
	flush func([]int) error,
) error {
	n := batch.Rows
	if n == 0 {
		return nil
	}
	var out []int
	if chunkCap > 0 {
		if cap(chunkBuf) < chunkCap {
			out = make([]int, 0, chunkCap)
		} else {
			out = chunkBuf[:0:chunkCap]
		}
	} else {
		out = chunkBuf[:0]
	}
	vis := batch.Visible
	for r := 0; r < n; r++ {
		if r&1023 == 0 && ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		if vis != nil && !vis[r] {
			continue
		}
		out = append(out, r)
		if chunkCap > 0 && len(out) >= chunkCap {
			if err := flush(out); err != nil {
				return err
			}
			out = out[:0]
		}
	}
	if len(out) > 0 {
		return flush(out)
	}
	return nil
}

// evalColumnarDictFilterMaskWithLUTsChunked evaluates active pushed predicates
// using precomputed dictionary LUTs and selectivity order, streaming surviving
// row indices to flush in bounded chunks of at most chunkCap entries so peak
// row-selection memory never scales with batch size under MaxMemoryBytes.
func evalColumnarDictFilterMaskWithLUTsChunked(
	ctx context.Context,
	batch *collections.ProjectedColumnBatch,
	preds []columnarFastPred,
	luts [][]uint8,
	order []int,
	chunkBuf []int,
	chunkCap int,
	semantics NullSemantics,
	flush func([]int) error,
) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	n := batch.Rows
	if n == 0 {
		return nil
	}
	var activeStack [16]int
	if batch.AlwaysTrueZoneMask != 0 || len(batch.AlwaysTrueZonePreds) > 0 {
		var active []int
		if len(order) <= len(activeStack) {
			active = activeStack[:0]
		} else {
			active = make([]int, 0, len(order))
		}
		for _, pi := range order {
			if !fastPredAlwaysTrue(batch, &preds[pi], semantics) {
				active = append(active, pi)
			}
		}
		if len(active) == 0 && (len(order) > 0 || allColumnarFastPredsAlwaysTrue(batch, preds, semantics)) {
			return emitVisibleRowChunks(ctx, batch, chunkBuf, chunkCap, flush)
		}
		order = active
	}
	if len(order) == 0 {
		return nil
	}

	if chunkCap <= 0 {
		matched := evalColumnarDictFilterMaskWithLUTsRangePrepared(batch, preds, luts, order, 0, n, semantics, chunkBuf[:0])
		if len(matched) > 0 {
			return flush(matched)
		}
		return nil
	}
	var out []int
	if cap(chunkBuf) < chunkCap {
		out = make([]int, 0, chunkCap)
	} else {
		out = chunkBuf[:0:chunkCap]
	}

	// Evaluate bounded row windows using evalColumnarDictFilterMaskWithLUTsRange
	// and coalesce surviving rows into out up to chunkCap before flushing so
	// sparse selections avoid emitting tiny per-window chunks while strictly
	// bounding selection memory to <= chunkCap rows. Flush a nearly full chunk
	// before scanning the next window when remaining capacity drops below a
	// useful minimum window size so a long run of rejected rows never degrades
	// into 1-row evaluator/cancellation iterations.
	minWin := chunkCap / 4
	if minWin < 1 {
		minWin = 1
	} else if minWin > 64 {
		minWin = 64
	}
	for winStart := 0; winStart < n; {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		rem := chunkCap - len(out)
		if len(out) > 0 && rem < minWin && winStart+rem < n {
			if err := flush(out); err != nil {
				return err
			}
			out = out[:0]
			rem = chunkCap
		}
		winEnd := winStart + rem
		if winEnd > n {
			winEnd = n
		}
		tail := out[len(out):len(out):chunkCap]
		added := evalColumnarDictFilterMaskWithLUTsRangePrepared(batch, preds, luts, order, winStart, winEnd, semantics, tail)
		out = out[:len(out)+len(added)]
		winStart = winEnd
		if len(out) >= chunkCap {
			if err := flush(out); err != nil {
				return err
			}
			out = out[:0]
		}
	}
	if len(out) > 0 {
		return flush(out)
	}
	return nil
}

// evalColumnarFastFilterMaskNoLUT evaluates preds directly row-by-row without
// allocating per-dictionary LUT buffers. Unlike a generic cp.filterExpr.EvalBool
// fallback, it honors fastPredAlwaysTrue so FilterOnlyColumns whose value slices
// were legitimately omitted by zone metadata remain satisfied.
func evalColumnarFastFilterMaskNoLUT(
	ctx context.Context,
	batch *collections.ProjectedColumnBatch,
	preds []columnarFastPred,
	dstRows []int,
	semantics NullSemantics,
) ([]int, bool, error) {
	return evalColumnarFastFilterMaskNoLUTCore(ctx, batch, preds, dstRows, 0, semantics, nil)
}

// evalColumnarFastFilterMaskNoLUTChunked evaluates preds row-by-row without
// allocating LUTs, emitting matching row indices in bounded chunks of at most
// chunkCap entries so selection memory never grows with batch size under tight
// MaxMemoryBytes budgets.
func evalColumnarFastFilterMaskNoLUTChunked(
	ctx context.Context,
	batch *collections.ProjectedColumnBatch,
	preds []columnarFastPred,
	chunkBuf []int,
	chunkCap int,
	semantics NullSemantics,
	flush func([]int) error,
) (bool, error) {
	_, ok, err := evalColumnarFastFilterMaskNoLUTCore(ctx, batch, preds, chunkBuf, chunkCap, semantics, flush)
	return ok, err
}

func evalColumnarFastFilterMaskNoLUTCore(
	ctx context.Context,
	batch *collections.ProjectedColumnBatch,
	preds []columnarFastPred,
	dstRows []int,
	chunkCap int,
	semantics NullSemantics,
	flush func([]int) error,
) ([]int, bool, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
	}
	n := batch.Rows
	if n == 0 {
		return dstRows[:0], true, nil
	}
	var activeStack [16]int
	var active []int
	if len(preds) <= len(activeStack) {
		active = activeStack[:0]
	} else {
		active = make([]int, 0, len(preds))
	}
	for i := range preds {
		p := &preds[i]
		if p.slotIdx < 0 || p.slotIdx >= len(batch.Columns) {
			return nil, false, nil
		}
		if fastPredAlwaysTrue(batch, p, semantics) {
			continue
		}
		col := &batch.Columns[p.slotIdx]
		if !isNullPredKind(p.kind) && (col.Valid != nil || col.Missing != nil) && semantics != NullSemanticsSQL {
			return nil, false, nil
		}
		switch p.kind {
		case colPredIsNull, colPredIsNotNull:
			if (col.Valid != nil && len(col.Valid) < n) || (col.Missing != nil && len(col.Missing) < n) {
				return nil, false, nil
			}
		case colPredIntEq, colPredIntNeq, colPredIntLt, colPredIntLte, colPredIntGt, colPredIntGte, colPredIntIn:
			if col.Kind != collections.ProjectedColumnInt64 || len(col.Int64s) != n {
				return nil, false, nil
			}
		case colPredDictLike, colPredDictMultiLike, colPredDictEq, colPredDictNeq, colPredDictLt, colPredDictLte, colPredDictGt, colPredDictGte, colPredDictIn:
			if isLightDictEmptyPred(col, p) {
				if !isDictColumnCodeReady(col, n) {
					return nil, false, nil
				}
				if p.kind == colPredDictEq && col.DictEmptyCode < 0 {
					return dstRows[:0], true, nil
				}
				if p.kind == colPredDictNeq && col.DictEmptyCode < 0 && col.Valid == nil && col.Missing == nil {
					continue
				}
			} else if !isDictStringColumn(col, n) && !(col.Kind == collections.ProjectedColumnString && len(col.Strings) == n) {
				return nil, false, nil
			}
		default:
			return nil, false, nil
		}
		active = append(active, i)
	}

	var out []int
	if flush != nil && chunkCap > 0 {
		if cap(dstRows) < chunkCap {
			out = make([]int, 0, chunkCap)
		} else {
			out = dstRows[:0:chunkCap]
		}
	} else {
		out = dstRows[:0]
	}

	vis := batch.Visible
	if len(active) == 0 {
		if flush == nil || chunkCap <= 0 {
			return fillAllVisibleRowIndices(batch, out), true, nil
		}
		for r := 0; r < n; r++ {
			if r&1023 == 0 && ctx != nil {
				if err := ctx.Err(); err != nil {
					return nil, false, err
				}
			}
			if vis != nil && !vis[r] {
				continue
			}
			out = append(out, r)
			if len(out) >= chunkCap {
				if err := flush(out); err != nil {
					return nil, false, err
				}
				out = out[:0]
			}
		}
		if len(out) > 0 {
			if err := flush(out); err != nil {
				return nil, false, err
			}
			out = out[:0]
		}
		return out, true, nil
	}

	for r := 0; r < n; r++ {
		if r&1023 == 0 && ctx != nil {
			if err := ctx.Err(); err != nil {
				return nil, false, err
			}
		}
		if vis != nil && !vis[r] {
			continue
		}
		keep := true
		for _, pi := range active {
			p := &preds[pi]
			col := &batch.Columns[p.slotIdx]
			nullable := col.Valid != nil || col.Missing != nil
			switch p.kind {
			case colPredIsNull, colPredIsNotNull:
				isNotNull := p.kind == colPredIsNotNull
				if columnarColumnHasNoNulls(col, n) {
					keep = isNotNull
				} else {
					keep = columnarNullPredRowMatches(col, r, isNotNull, columnarColumnNeedsFullNullCheck(col, n))
				}
			case colPredIntEq:
				keep = (!nullable || !columnarRowIsNullOrMissing(col, r)) && col.Int64s[r] == p.intVal
			case colPredIntNeq:
				keep = (!nullable || !columnarRowIsNullOrMissing(col, r)) && col.Int64s[r] != p.intVal
			case colPredIntLt:
				keep = (!nullable || !columnarRowIsNullOrMissing(col, r)) && col.Int64s[r] < p.intVal
			case colPredIntLte:
				keep = (!nullable || !columnarRowIsNullOrMissing(col, r)) && col.Int64s[r] <= p.intVal
			case colPredIntGt:
				keep = (!nullable || !columnarRowIsNullOrMissing(col, r)) && col.Int64s[r] > p.intVal
			case colPredIntGte:
				keep = (!nullable || !columnarRowIsNullOrMissing(col, r)) && col.Int64s[r] >= p.intVal
			case colPredIntIn:
				if nullable && columnarRowIsNullOrMissing(col, r) {
					keep = false
				} else {
					_, ok := p.intSet[col.Int64s[r]]
					keep = ok != p.negated
				}
			case colPredDictLike, colPredDictMultiLike, colPredDictEq, colPredDictNeq, colPredDictLt, colPredDictLte, colPredDictGt, colPredDictGte, colPredDictIn:
				if nullable && columnarRowIsNullOrMissing(col, r) {
					keep = false
					break
				}
				if isLightDictEmptyPred(col, p) {
					keep = rowMatchesDictEmptyPred(col, p.kind == colPredDictEq, r)
					break
				}
				var b []byte
				if isDictStringColumn(col, n) {
					code, ok := colDictCodeAt(col, r)
					dictLen := dictColumnLen(col)
					if !ok || code < 0 || int(code) >= dictLen {
						keep = false
						break
					}
					b = dictColumnBytesAt(col, int(code))
				} else {
					s := col.Strings[r]
					if len(s) > 0 {
						b = unsafe.Slice(unsafe.StringData(s), len(s))
					}
				}
				keep = evalDictPredBytes(b, p)
			}
			if !keep {
				break
			}
		}
		if keep {
			out = append(out, r)
			if flush != nil && chunkCap > 0 && len(out) >= chunkCap {
				if err := flush(out); err != nil {
					return nil, false, err
				}
				out = out[:0]
			}
		}
	}
	if flush != nil && len(out) > 0 {
		if err := flush(out); err != nil {
			return nil, false, err
		}
		out = out[:0]
	}
	return out, true, nil
}

func evalDictPredBytes(b []byte, p *columnarFastPred) bool {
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
		m := false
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
			return !m
		}
		return m
	case colPredDictLike:
		return evalDictLikeEntry(b, p)
	default:
		return false
	}
}

// copyShortBytes copies len(src) bytes into dst using copyShortPtr when non-empty.
func copyShortBytes(dst, src []byte) {
	n := len(src)
	if n == 0 {
		return
	}
	_ = dst[n-1]
	copyShortPtr(unsafe.Pointer(unsafe.SliceData(dst)), unsafe.Pointer(unsafe.SliceData(src)), n)
}

// copyShortString copies len(src) bytes into dst using copyShortPtr when non-empty.
func copyShortString(dst []byte, src string) {
	n := len(src)
	if n == 0 {
		return
	}
	_ = dst[n-1]
	copyShortPtr(unsafe.Pointer(unsafe.SliceData(dst)), unsafe.Pointer(unsafe.StringData(src)), n)
}

// Fixed-width little-endian header writers for variable-length radix records.
// Casting to alignment-1 fixed byte arrays eliminates dynamic slice bounds
// checks while remaining checkptr-safe at arbitrary unaligned offsets and
// portable across little- and big-endian architectures.
func writeRadixVarHdr12(p unsafe.Pointer, w0 uint64, u32 uint32) {
	dst := (*[12]byte)(p)
	binary.LittleEndian.PutUint64(dst[0:8], w0)
	binary.LittleEndian.PutUint32(dst[8:12], u32)
}

func writeRadixVarHdr20(p unsafe.Pointer, w0, w1 uint64, u32 uint32) {
	dst := (*[20]byte)(p)
	binary.LittleEndian.PutUint64(dst[0:8], w0)
	binary.LittleEndian.PutUint64(dst[8:16], w1)
	binary.LittleEndian.PutUint32(dst[16:20], u32)
}

func writeRadixVarHdr28(p unsafe.Pointer, w0, w1, w2 uint64, u32 uint32) {
	dst := (*[28]byte)(p)
	binary.LittleEndian.PutUint64(dst[0:8], w0)
	binary.LittleEndian.PutUint64(dst[8:16], w1)
	binary.LittleEndian.PutUint64(dst[16:24], w2)
	binary.LittleEndian.PutUint32(dst[24:28], u32)
}

func writeRadixVarHdr36(p unsafe.Pointer, w0, w1, w2, w3 uint64, u32 uint32) {
	dst := (*[36]byte)(p)
	binary.LittleEndian.PutUint64(dst[0:8], w0)
	binary.LittleEndian.PutUint64(dst[8:16], w1)
	binary.LittleEndian.PutUint64(dst[16:24], w2)
	binary.LittleEndian.PutUint64(dst[24:32], w3)
	binary.LittleEndian.PutUint32(dst[32:36], u32)
}

// Alignment-1 fixed-width uint64 record writers safe at arbitrary offsets
// inside mixed inline + dict-ref variable-length partition buffers.
func writeRadixRec3U64Ptr(p unsafe.Pointer, w0, w1, w2 uint64) {
	dst := (*[24]byte)(p)
	binary.LittleEndian.PutUint64(dst[0:8], w0)
	binary.LittleEndian.PutUint64(dst[8:16], w1)
	binary.LittleEndian.PutUint64(dst[16:24], w2)
}

func writeRadixRec4U64Ptr(p unsafe.Pointer, w0, w1, w2, w3 uint64) {
	dst := (*[32]byte)(p)
	binary.LittleEndian.PutUint64(dst[0:8], w0)
	binary.LittleEndian.PutUint64(dst[8:16], w1)
	binary.LittleEndian.PutUint64(dst[16:24], w2)
	binary.LittleEndian.PutUint64(dst[24:32], w3)
}

func writeRadixRec5U64Ptr(p unsafe.Pointer, w0, w1, w2, w3, w4 uint64) {
	dst := (*[40]byte)(p)
	binary.LittleEndian.PutUint64(dst[0:8], w0)
	binary.LittleEndian.PutUint64(dst[8:16], w1)
	binary.LittleEndian.PutUint64(dst[16:24], w2)
	binary.LittleEndian.PutUint64(dst[24:32], w3)
	binary.LittleEndian.PutUint64(dst[32:40], w4)
}

func chunkIsZeroCopyUint64Words(chunk []byte) bool {
	n := len(chunk)
	return n >= 8 && radixNativeLE && n&7 == 0 && uintptr(unsafe.Pointer(unsafe.SliceData(chunk)))&7 == 0
}

// chunkAsUint64Words returns a zero-copy []uint64 view over an 8-byte-aligned
// little-endian chunk whose length is a multiple of 8 bytes. On big-endian
// platforms or misaligned slices (e.g. synthetic test inputs), it decodes into
// the reusable scratch slice.
func chunkAsUint64Words(chunk []byte, scratch *[]uint64) []uint64 {
	n := len(chunk)
	if n < 8 {
		return nil
	}
	wn := n >> 3
	if chunkIsZeroCopyUint64Words(chunk) {
		return unsafe.Slice((*uint64)(unsafe.Pointer(unsafe.SliceData(chunk))), wn)
	}
	buf := *scratch
	if cap(buf) < wn {
		buf = make([]uint64, wn)
	} else {
		buf = buf[:wn]
	}
	for i := 0; i < wn; i++ {
		buf[i] = binary.LittleEndian.Uint64(chunk[i*8:])
	}
	*scratch = buf
	return buf
}

// ---------------------------------------------------------------------------
// Fixed-stride / aligned record header helpers (carrying precomputed hash)
// ---------------------------------------------------------------------------

const (
	radixHashPayloadMask uint64 = 0x00FFFFFFFFFFFFFF
	// radixRawI64BlockFlag marks a self-delimiting raw 8-byte int64 key block
	// inside radixShapeInt64 + countStarOnly chunks:
	//   [ (radixRawI64BlockFlag<<56) | uint64(numKeys) ][ k0_0 ][ k0_1 ]...[ k0_{N-1} ]
	// Bits 0..1 of the top mask byte are reserved for isNull (1) and preAggBit (2),
	// so bit 7 (0x80) is strictly disjoint from all standard/pre-agg records and
	// lets raw 8-byte blocks coalesce freely with 16B/24B records inside the same
	// partition chunk and spill file.
	radixRawI64BlockFlag uint8 = 0x80
	// radixDictRefFlag marks a fixed-width dictionary-reference record inside
	// countStarOnly string-key radix plans (dictPreAggStr, Int64String,
	// Int64Int64String). It occupies bit 7 of the packed 8-byte header's top
	// mask byte, strictly disjoint from key null bits (bits 0..2) and preAggBit
	// (bit 2 or 3). Decoding is strictly gated on plan.supportsDictRef(), where
	// len(plan.aggInputs) == 0.
	radixDictRefFlag uint8 = 0x80
	// radixDictRefEmptyPacked is the canonical (refID=0, code=0xFFFFFFFF)
	// packed dict-ref sentinel representing the empty string "" across all parts.
	radixDictRefEmptyPacked uint64 = 0x00000000FFFFFFFF
	// radixPackedI32PairFlag marks a 32-byte (4-uint64, exact half cache line)
	// non-null Int64Pair + COUNT(*) + 2×int32 SUM/AVG record where word 3 packs
	// (int32(v0) | (int32(v1) << 32)). Bit 7 (0x80) is strictly disjoint from
	// key null bits (0..1), agg null bits (2..3), and preAggBit (4).
	radixPackedI32PairFlag uint8 = 0x80
)

func (p *radixGroupByPlan) supportsPackedI32Pair() bool {
	return p != nil &&
		p.shape == radixShapeInt64Pair &&
		p.packHashMask &&
		p.keyOffset == 8 &&
		p.fixedBytes == 40 &&
		p.aggFastKind == radixAggFastCountStar2IntSumAvg &&
		p.fastValPos[1] == 0 &&
		p.fastValPos[2] == 1 &&
		len(p.aggs) == 3 &&
		p.valInputCount == 2
}

// radixDictRefForceDisable is an internal test/benchmark toggle that disables
// zero-copy dictionary-reference scattering for deterministic A/B comparisons.
var (
	radixDictRefForceDisable        atomic.Bool
	radixDictRefLastPassRefs        atomic.Int64
	radixDictRefLastPassPinnedBytes atomic.Int64
)

func (p *radixGroupByPlan) supportsDictRef() bool {
	return p != nil && p.packHashMask && p.keyOffset == 8 && p.countStarOnly &&
		(p.dictPreAggStr || p.shape == radixShapeInt64String || p.shape == radixShapeInt64Int64String)
}

// radixDictRef holds an immutable per-part flat string dictionary backing slice
// pair pinned for the duration of a single radix GROUP BY query pass.
type radixDictRef struct {
	arena   []byte
	offsets []uint32
}

type radixDictRefKey struct {
	offPtr   unsafe.Pointer
	offLen   int
	arenaPtr unsafe.Pointer
	arenaLen int
}

// radixDictRefRegistry pins immutable per-part (DictArena, DictOffsets) slices
// during Phase 1 and exposes a lock-free immutable snapshot to Phase 2.
// Index 0 is reserved as an unused sentinel; valid refIDs are 1..len(refs)-1.
// When maxPinBytes > 0, cumulative pinned backing storage (arena + offsets +
// registry slice capacity) is strictly capped at maxPinBytes; parts exceeding
// the cap are declined so Phase 1 seamlessly emits inline string records.
// The registry is strictly query-scoped and must never be retained in any pool.
type radixDictRefRegistry struct {
	mu          sync.Mutex
	refs        []radixDictRef
	byKey       map[radixDictRefKey]uint32
	pinnedData  int64 // cumulative len(arena) + len(offsets)*4 across registered dicts
	maxPinBytes int64 // 0 = unbounded, >0 = hard cap on pinnedData + refs capacity
}

func newRadixDictRefRegistry(maxPinBytes int64) *radixDictRefRegistry {
	const initCap = 16
	return &radixDictRefRegistry{
		refs:        make([]radixDictRef, 1, initCap),
		byKey:       make(map[radixDictRefKey]uint32, initCap),
		maxPinBytes: maxPinBytes,
	}
}

func (r *radixDictRefRegistry) register(arena []byte, offsets []uint32) (uint32, bool) {
	if r == nil || len(offsets) < 2 {
		return 0, false
	}
	key := radixDictRefKey{
		offPtr:   unsafe.Pointer(unsafe.SliceData(offsets)),
		offLen:   len(offsets),
		arenaPtr: unsafe.Pointer(unsafe.SliceData(arena)),
		arenaLen: len(arena),
	}
	entryData := int64(len(arena)) + int64(len(offsets))*4
	const refElemBytes = int64(unsafe.Sizeof(radixDictRef{}))

	r.mu.Lock()
	if existing, ok := r.byKey[key]; ok {
		r.mu.Unlock()
		return existing, true
	}
	if len(r.refs) >= math.MaxUint32 {
		r.mu.Unlock()
		return 0, false
	}
	var nextCap int
	needGrow := len(r.refs)+1 > cap(r.refs)
	if needGrow {
		nextCap = cap(r.refs) * 2
		if nextCap < 16 {
			nextCap = 16
		}
	} else {
		nextCap = cap(r.refs)
	}
	if r.maxPinBytes > 0 {
		projected := r.pinnedData + entryData + int64(nextCap)*refElemBytes
		if projected > r.maxPinBytes {
			r.mu.Unlock()
			return 0, false
		}
	}
	if needGrow {
		grown := make([]radixDictRef, len(r.refs), nextCap)
		copy(grown, r.refs)
		r.refs = grown
	}
	id := uint32(len(r.refs))
	r.refs = append(r.refs, radixDictRef{
		arena:   arena,
		offsets: offsets,
	})
	r.byKey[key] = id
	r.pinnedData += entryData
	r.mu.Unlock()
	return id, true
}

func (r *radixDictRefRegistry) snapshot() []radixDictRef {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	refs := r.refs
	r.byKey = nil
	r.mu.Unlock()
	return refs
}

func (r *radixDictRefRegistry) pinnedBytes() int64 {
	if r == nil {
		return 0
	}
	r.mu.Lock()
	if len(r.refs) <= 1 {
		r.mu.Unlock()
		return 0
	}
	total := r.pinnedData + int64(cap(r.refs))*int64(unsafe.Sizeof(radixDictRef{}))
	r.mu.Unlock()
	return total
}

func resolveRadixDictRef(refs []radixDictRef, refCode uint64) []byte {
	refID := uint32(refCode >> 32)
	if refID == 0 {
		return nil
	}
	code := uint32(refCode)
	d := &refs[refID]
	sStart := d.offsets[code]
	sEnd := d.offsets[code+1]
	if sStart == sEnd {
		return nil
	}
	return d.arena[sStart:sEnd]
}

// findRadixDictEmptyCode checks whether the empty string "" sits at index 0 of
// sc.DictOffsets (guaranteed for sorted dictionaries containing ""). When exact
// is true, no other code in sc can represent the empty string.
func findRadixDictEmptyCode(sc *collections.ProjectedColumnSlice) (emptyCode uint32, exact bool) {
	if len(sc.DictOffsets) >= 2 && sc.DictOffsets[0] == sc.DictOffsets[1] {
		return 0, sc.DictSorted
	}
	return math.MaxUint32, sc.DictSorted
}

// packRadixHdr packs an 8-bit null/preAgg mask into bits 56..63 alongside
// bits 0..55 of the precomputed 64-bit hash h. Phase 2 hash-table probing
// only uses the low bucket-index bits (<= 32 bits) and radixH2 (bits 40..47),
// so the packed word can be passed directly to findOrInsert*WithHash without
// recomputing fmix64/xxh3 or masking.
func packRadixHdr(h uint64, mask uint8) uint64 {
	return (h & radixHashPayloadMask) | (uint64(mask) << 56)
}

func writeRadixRecordHeader(dst []byte, packHashMask bool, mask, h uint64) {
	if packHashMask {
		binary.LittleEndian.PutUint64(dst, packRadixHdr(h, uint8(mask)))
		return
	}
	binary.LittleEndian.PutUint64(dst, mask)
	binary.LittleEndian.PutUint64(dst[8:], h)
}

func readRadixRecordHeader(src []byte, packHashMask bool) (mask, h uint64) {
	if packHashMask {
		hdr := binary.LittleEndian.Uint64(src)
		return hdr >> 56, hdr
	}
	return binary.LittleEndian.Uint64(src), binary.LittleEndian.Uint64(src[8:])
}

// ---------------------------------------------------------------------------
// Phase 1 worker staging state & buffer pool
// ---------------------------------------------------------------------------

const (
	radixMaxPooledStagingSlabBytes = 8 << 20  // 8 MiB max staging slab returned to pool
	radixMaxPooledPartTableBytes   = 32 << 20 // 32 MiB max part table returned to pool
)

type radixPhase1Staging struct {
	slab    []byte
	bufs    [][]byte
	counts  []int64
	slotCap int
}

type radixPhase1ZeroCopyBufs struct {
	bufs        [][]byte
	counts      []int64
	flushes     []uint8
	rec5Cursors []radixRec5Cursor
	varCursors  []radixVarCursor
}

var (
	radixPhase1StagingPool  sync.Pool
	radixPhase1ZeroCopyPool sync.Pool
)

func acquireRadixPhase1ZeroCopyBufs(numParts int) *radixPhase1ZeroCopyBufs {
	if v := radixPhase1ZeroCopyPool.Get(); v != nil {
		zc := v.(*radixPhase1ZeroCopyBufs)
		if cap(zc.bufs) >= numParts && cap(zc.counts) >= numParts && cap(zc.flushes) >= numParts {
			zc.bufs = zc.bufs[:numParts]
			zc.counts = zc.counts[:numParts]
			zc.flushes = zc.flushes[:numParts]
			clear(zc.bufs)
			clear(zc.counts)
			clear(zc.flushes)
			return zc
		}
		if cap(zc.bufs) <= radixLargeMemPartitions {
			radixPhase1ZeroCopyPool.Put(zc)
		}
	}
	return &radixPhase1ZeroCopyBufs{
		bufs:    make([][]byte, numParts),
		counts:  make([]int64, numParts),
		flushes: make([]uint8, numParts),
	}
}

func acquireRadixPhase1Staging(numParts, slotCap int) *radixPhase1Staging {
	return acquireRadixPhase1StagingMode(numParts, slotCap, false)
}

func acquireRadixPhase1StagingBounded(numParts, slotCap int) *radixPhase1Staging {
	return acquireRadixPhase1StagingMode(numParts, slotCap, true)
}

func acquireRadixPhase1StagingMode(numParts, slotCap int, exactCap bool) *radixPhase1Staging {
	if slotCap < 256 {
		slotCap = 256
	}
	slotCap = (slotCap + 7) &^ 7
	total := numParts * slotCap
	if v := radixPhase1StagingPool.Get(); v != nil {
		st := v.(*radixPhase1Staging)
		capMatch := cap(st.slab) >= total
		if exactCap {
			capMatch = cap(st.slab) == total
		}
		if capMatch && cap(st.bufs) >= numParts && cap(st.counts) >= numParts {
			st.slab = st.slab[:total]
			st.bufs = st.bufs[:numParts]
			st.counts = st.counts[:numParts]
			clear(st.counts)
			st.slotCap = slotCap
			for p := 0; p < numParts; p++ {
				off := p * slotCap
				st.bufs[p] = st.slab[off : off : off+slotCap]
			}
			return st
		}
		if cap(st.slab) <= radixMaxPooledStagingSlabBytes {
			radixPhase1StagingPool.Put(st)
		}
	}
	st := &radixPhase1Staging{
		slab:    make([]byte, total),
		bufs:    make([][]byte, numParts),
		counts:  make([]int64, numParts),
		slotCap: slotCap,
	}
	for p := 0; p < numParts; p++ {
		off := p * slotCap
		st.bufs[p] = st.slab[off : off : off+slotCap]
	}
	return st
}

// radixRec5Cursor is a compact 16-byte per-partition write cursor used by
// hot fixed-stride Phase-1 scatter loops. Keeping only {base, off, cap} halves
// L1 metadata footprint vs (bufs [][]byte + counts []int64), eliminates per-row
// counts increments, and avoids GC write barriers on every row because only
// the uint32 off field is mutated in the inner loop.
type radixRec5Cursor struct {
	base unsafe.Pointer
	off  uint32
	cap  uint32
}

// radixVarCursor is a 24-byte per-partition write cursor for variable-length
// Phase-1 scatter loops (string / i64+str / i64+i64+str / dictPreAggStr).
// Keeping {base, off, cap, count} contiguous eliminates separate bufs+counts
// cache misses and avoids GC write barriers on every row because base is only
// updated on slab refill.
type radixVarCursor struct {
	base  unsafe.Pointer
	off   uint32
	cap   uint32
	count int64
}

type radixPhase1Worker struct {
	staging          *radixPhase1Staging
	zcMeta           *radixPhase1ZeroCopyBufs
	zeroCopy         bool
	maxSlab          int
	bufs             [][]byte
	counts           []int64
	flushes          []uint8
	rec5Cursors      []radixRec5Cursor
	varCursors       []radixVarCursor
	selRows          []int
	partLUTs         columnarPartLUTCache
	dictCounts       []int64
	dictHashes       []uint64
	dictGen          []uint32
	dictCurGen       uint32
	dictActive       []uint32
	dictAggs         []radixAggState
	extractVals      [2][]int64
	extractNull      [2][]uint8
	extractValsI8    [2][]int8
	extractI8HasNull [2]bool
	extractSharedI8  [2]bool
	extractSharedI64 [2]bool
	lutCache         *radixComputedLUTCache
	lastLUTKey       [2]radixComputedLUTKey
	lastLUTEntry     [2]*radixComputedLUTEntry
	localPreAgg      *radixLocalPreAgg
	scratch          *ExecutorScratch
	dictReg          *radixDictRefRegistry
	lastDictOffPtr   unsafe.Pointer
	lastDictOffLen   int
	lastDictArenaPtr unsafe.Pointer
	lastDictArenaLen int
	lastDictRefID    uint32
	l1StageWords     []uint64
	l1StageMem       int64
	// Worker-local part-scoped dictionary accumulator (used when dictPreAggStr
	// or dictPreAggStrAggs runs with PreFilterGranule across multiple granules
	// of the same part so intra-part parallelism can use all cores while
	// emitting each distinct dictionary code at most once per worker/part).
	partDictGen          uint64
	partDictPartID       uint64
	partDictLen          int
	partDictActive       bool
	partDictDense        bool
	partDictCurGen       uint32
	partDictNullCnt      int64
	partDictNullSeen     bool
	partDictNullAggStack [8]radixAggState
	partDictNullAggs     []radixAggState
	partDictPlan         *radixGroupByPlan
	partDictSlice        collections.ProjectedColumnSlice
	partDictShift        uint
	partDictLimit        int

	workerID            int
	creditStore         *radixSpillStore
	creditSlot          *radixPhase1CreditSlot // reclaimable pre-reserved credit slot in creditStore.phase1Credits
	phase1PendingLive   int64                  // batched liveMemBytes delta for unbounded (phase1Cap==0 && spillTrigger==0) stores
	phase1CreditQuantum int64                  // batch refill quantum (0 = disabled)
	allowFreeChunkBatch bool                   // true when worker's single freeChunkBatch is pre-charged in maxMem (or maxMem == 0)
	freeChunkBatch      *radixSpillChunkBatch  // query-scoped single active chunk batch (returned to GC-reclaimable sync.Pool on flush/release)
	freeChunkBatchCap   int

	ctx            context.Context
	phase1Store    *radixSpillStore
	oversizeMem    *atomic.Int64
	oversizeCap    int64
	oversizeByPart []int64
	onBudgetWait   func() // optional test hook invoked under store.phase1BudgetMu right before Cond.Wait
}

func (w *radixPhase1Worker) acquireChunk(slabCap int) []byte {
	if !w.allowFreeChunkBatch || (w.maxSlab > 0 && slabCap > w.maxSlab) {
		return acquireRadixSpillChunkShard(slabCap, w.workerID)
	}
	if b := w.freeChunkBatch; b != nil && w.freeChunkBatchCap == slabCap && b.n > 0 {
		b.n--
		ch := b.items[b.n]
		b.items[b.n] = nil
		if b.n == 0 {
			w.freeChunkBatch = nil
			w.freeChunkBatchCap = 0
			releaseRadixSpillChunkBatchShell(b)
		}
		return ch[:0:slabCap]
	}
	if w.freeChunkBatch != nil {
		w.releaseFreeChunkBatch()
	}
	b := acquireRadixSpillChunkBatchShard(slabCap, w.workerID)
	if b == nil || b.n <= 0 {
		if b != nil {
			releaseRadixSpillChunkBatchShell(b)
		}
		return make([]byte, 0, slabCap)
	}
	b.n--
	ch := b.items[b.n]
	b.items[b.n] = nil
	maxKeep := radixSpillChunkBatchLenForCap(slabCap) - 1
	if b.n > 0 && b.n <= maxKeep {
		w.freeChunkBatch = b
		w.freeChunkBatchCap = slabCap
	} else if b.n > 0 {
		releaseRadixSpillChunkBatchShard(slabCap, b, w.workerID)
	} else {
		releaseRadixSpillChunkBatchShell(b)
	}
	return ch[:0:slabCap]
}

func (w *radixPhase1Worker) releaseFreeChunkBatch() {
	if w == nil || w.freeChunkBatch == nil {
		return
	}
	b := w.freeChunkBatch
	capBytes := w.freeChunkBatchCap
	w.freeChunkBatch = nil
	w.freeChunkBatchCap = 0
	releaseRadixSpillChunkBatchShard(capBytes, b, w.workerID)
}

func (w *radixPhase1Worker) flushPhase1MemAccounting() {
	if w == nil || w.creditStore == nil {
		return
	}
	if w.creditSlot != nil {
		w.creditStore.releasePhase1MemCreditSlot(w.creditSlot)
	}
	if w.phase1PendingLive > 0 {
		w.creditStore.liveMemBytes.Add(w.phase1PendingLive)
		w.phase1PendingLive = 0
	}
}

func (w *radixPhase1Worker) selfOversizeBytes() int64 {
	var total int64
	for _, n := range w.oversizeByPart {
		total += n
	}
	return total
}

func (w *radixPhase1Worker) hasOversizePart(partIdx int) bool {
	return partIdx < len(w.oversizeByPart) && w.oversizeByPart[partIdx] > 0
}

func (w *radixPhase1Worker) flushOversizeVarCursor(partIdx int, c *radixVarCursor, store *radixSpillStore) error {
	if c.count > 0 {
		w.bufs[partIdx] = w.bufs[partIdx][:c.off]
		w.counts[partIdx] += c.count
		c.count = 0
	}
	if err := w.flushPart(partIdx, store); err != nil {
		c.base = nil
		c.off = 0
		c.cap = 0
		return err
	}
	b := w.bufs[partIdx]
	c.base = unsafe.Pointer(unsafe.SliceData(b))
	c.off = uint32(len(b))
	c.cap = uint32(cap(b))
	return nil
}

func (w *radixPhase1Worker) flushOtherOversizeParts(skipPart int, store *radixSpillStore) error {
	if store == nil || len(w.oversizeByPart) == 0 {
		return nil
	}
	for j, charged := range w.oversizeByPart {
		if j == skipPart || charged <= 0 {
			continue
		}
		if len(w.bufs[j]) > 0 && w.counts[j] > 0 {
			if err := w.flushPart(j, store); err != nil {
				return err
			}
		} else {
			if w.staging != nil && w.staging.slotCap > 0 {
				off := j * w.staging.slotCap
				w.bufs[j] = w.staging.slab[off : off : off+w.staging.slotCap]
			} else {
				w.bufs[j] = nil
			}
			w.releaseOversizePart(j)
		}
	}
	return nil
}

// errRadixOversizeAdmission marks a Phase-1 compact-mode oversize-record
// admission failure so execRadixGroupByPass can retry once without optional
// dictionary pinning/LUT reservations before failing closed.
type radixOversizeAdmissionErr struct{}

func (radixOversizeAdmissionErr) Error() string { return ErrMemoryLimitExceeded.Error() }
func (radixOversizeAdmissionErr) Unwrap() error { return ErrMemoryLimitExceeded }

var errRadixOversizeAdmission error = radixOversizeAdmissionErr{}

func (w *radixPhase1Worker) reserveOversizeBuf(partIdx, need int, store *radixSpillStore) error {
	if w == nil || w.oversizeCap <= 0 || w.oversizeMem == nil {
		return nil
	}
	need64 := int64(need)
	if partIdx < len(w.oversizeByPart) && w.oversizeByPart[partIdx] >= need64 {
		return nil
	}
	delta := need64
	if partIdx < len(w.oversizeByPart) {
		delta -= w.oversizeByPart[partIdx]
	}
	recordCharge := func() {
		if len(w.oversizeByPart) <= partIdx {
			next := make([]int64, len(w.bufs))
			copy(next, w.oversizeByPart)
			w.oversizeByPart = next
		}
		w.oversizeByPart[partIdx] += delta
	}
	if store != nil && store.phase1Cap > 0 {
		w.phase1Store = store
		w.releaseFreeChunkBatch()
		if w.creditSlot != nil {
			w.flushPhase1MemAccounting()
		}
		if store.tryReserveExtraMem(delta) {
			recordCharge()
			return nil
		}
		// Latch strict mode and reclaim any idle pre-reserved peer credits
		// immediately so finished scan workers cannot stall oversize admission.
		if store.reclaimPhase1Credits() > 0 {
			if store.tryReserveExtraMem(delta) {
				recordCharge()
				return nil
			}
		}
		// Flush any completed oversized records staged for other partitions on
		// this worker first so we never wait while holding a reservation a peer
		// worker needs.
		if err := w.flushOtherOversizeParts(partIdx, store); err != nil {
			return err
		}
		selfHeld := w.selfOversizeBytes()
		if selfHeld+delta > store.phase1Cap {
			return errRadixOversizeAdmission
		}
		var stopCancel func() bool
		defer func() {
			if stopCancel != nil {
				stopCancel()
			}
		}()
		for {
			genBeforeEvict := store.readPhase1BudgetGen()
			if store.tryReserveExtraMem(delta) {
				recordCharge()
				return nil
			}
			// Reclaim this worker's own idle retained L1 scratch before evicting
			// or waiting so a worker never blocks on its own scratch.
			if w.l1StageMem > 0 {
				w.releaseL1StageScratch()
				if store.tryReserveExtraMem(delta) {
					recordCharge()
					return nil
				}
			}
			liveBeforeEvict := store.liveMemBytes.Load()
			evictMadeProgress := false
			if liveBeforeEvict > 0 {
				if store.reclaimPhase1Credits() > 0 {
					evictMadeProgress = true
					if store.tryReserveExtraMem(delta) {
						recordCharge()
						return nil
					}
				}
				target := store.phase1Cap - w.oversizeMem.Load() - delta
				if target < 0 {
					target = 0
				}
				if err := store.evictToTarget(target); err != nil {
					return err
				}
				if store.liveMemBytes.Load() < liveBeforeEvict {
					evictMadeProgress = true
				}
				if store.tryReserveExtraMem(delta) {
					recordCharge()
					return nil
				}
			}
			store.phase1BudgetMu.Lock()
			if w.ctx != nil && w.ctx.Err() != nil {
				err := w.ctx.Err()
				store.phase1BudgetMu.Unlock()
				return err
			}
			liveNow := store.liveMemBytes.Load()
			curExtra := store.phase1ExtraMem.Load()
			if liveNow+curExtra+delta <= store.phase1Cap {
				store.phase1ExtraMem.Add(delta)
				store.phase1BudgetMu.Unlock()
				recordCharge()
				return nil
			}
			if store.phase1BudgetGen != genBeforeEvict {
				store.phase1BudgetMu.Unlock()
				continue
			}
			// Exclude retained per-worker L1 scratch (released only at scan end)
			// from releasable peer extra memory so a worker only parks when
			// transient peer oversized-record reservations can actually drain.
			peerExtra := curExtra - store.phase1ScratchMem.Load() - selfHeld
			if peerExtra <= 0 {
				// Only retry eviction if the previous eviction/reclaim pass
				// reduced liveMemBytes (or new live bytes appeared while
				// unlocked); otherwise no reclaimable bytes remain and we must
				// fail closed with errRadixOversizeAdmission so the caller can
				// retry cleanly with fewer workers instead of spinning forever.
				needEvict := liveNow > 0 && (evictMadeProgress || liveNow > liveBeforeEvict)
				store.phase1BudgetMu.Unlock()
				if needEvict {
					continue
				}
				return errRadixOversizeAdmission
			}
			if store.phase1BudgetCond == nil {
				store.phase1BudgetCond = sync.NewCond(&store.phase1BudgetMu)
			}
			if stopCancel == nil && w.ctx != nil {
				stopCancel = context.AfterFunc(w.ctx, store.broadcastPhase1Budget)
			}
			if w.onBudgetWait != nil {
				w.onBudgetWait()
			}
			store.phase1BudgetCond.Wait()
			store.phase1BudgetMu.Unlock()
		}
	}
	flushedOther := false
	evicted := false
	for {
		live := int64(0)
		if store != nil {
			live = store.liveMemBytes.Load()
		}
		cur := w.oversizeMem.Load()
		if live+cur+delta > w.oversizeCap {
			if !flushedOther && store != nil {
				flushedOther = true
				if err := w.flushOtherOversizeParts(partIdx, store); err != nil {
					return err
				}
				continue
			}
			if !evicted && store != nil && live > 0 {
				evicted = true
				target := w.oversizeCap - cur - delta
				if target < 0 {
					target = 0
				}
				if err := store.evictToTarget(target); err != nil {
					return err
				}
				continue
			}
			return ErrMemoryLimitExceeded
		}
		if !w.oversizeMem.CompareAndSwap(cur, cur+delta) {
			// CAS contention only: retry with fresh counters without consuming
			// eviction retries or falsely returning ErrMemoryLimitExceeded.
			continue
		}
		if store != nil && store.liveMemBytes.Load()+cur+delta > w.oversizeCap {
			w.oversizeMem.Add(-delta)
			if !evicted && store.liveMemBytes.Load() > 0 {
				evicted = true
				target := w.oversizeCap - cur - delta
				if target < 0 {
					target = 0
				}
				if err := store.evictToTarget(target); err != nil {
					return err
				}
				continue
			}
			return ErrMemoryLimitExceeded
		}
		recordCharge()
		return nil
	}
}

func (w *radixPhase1Worker) takeOversizePart(partIdx int, store *radixSpillStore) int64 {
	if w == nil || w.oversizeMem == nil || store == nil || store.phase1ExtraMem != w.oversizeMem || partIdx < 0 || partIdx >= len(w.oversizeByPart) {
		return 0
	}
	n := w.oversizeByPart[partIdx]
	w.oversizeByPart[partIdx] = 0
	return n
}

func (w *radixPhase1Worker) releaseOversizePart(partIdx int) {
	if w == nil || w.oversizeMem == nil || partIdx < 0 || partIdx >= len(w.oversizeByPart) {
		return
	}
	if n := w.oversizeByPart[partIdx]; n > 0 {
		w.oversizeByPart[partIdx] = 0
		if w.phase1Store != nil && w.phase1Store.phase1ExtraMem == w.oversizeMem {
			w.phase1Store.releaseExtraMem(n)
		} else {
			w.oversizeMem.Add(-n)
		}
	}
}

func (w *radixPhase1Worker) tryRegisterImmutableDict(sc *collections.ProjectedColumnSlice, dictLen int) (uint32, bool) {
	if w == nil || w.dictReg == nil || radixDictRefForceDisable.Load() {
		return 0, false
	}
	if !sc.DictImmutable || dictLen <= 0 || len(sc.DictOffsets) != dictLen+1 || len(sc.DictHashes) < dictLen {
		return 0, false
	}
	if int(sc.DictOffsets[dictLen]) > len(sc.DictArena) {
		return 0, false
	}
	offPtr := unsafe.Pointer(unsafe.SliceData(sc.DictOffsets))
	arenaPtr := unsafe.Pointer(unsafe.SliceData(sc.DictArena))
	if w.lastDictRefID != 0 &&
		w.lastDictOffPtr == offPtr && w.lastDictOffLen == len(sc.DictOffsets) &&
		w.lastDictArenaPtr == arenaPtr && w.lastDictArenaLen == len(sc.DictArena) {
		return w.lastDictRefID, true
	}
	id, registered := w.dictReg.register(sc.DictArena, sc.DictOffsets)
	if !registered {
		return 0, false
	}
	w.lastDictOffPtr = offPtr
	w.lastDictOffLen = len(sc.DictOffsets)
	w.lastDictArenaPtr = arenaPtr
	w.lastDictArenaLen = len(sc.DictArena)
	w.lastDictRefID = id
	return id, true
}

func (w *radixPhase1Worker) dictHashRetainedBytes() int64 {
	if w == nil {
		return 0
	}
	return int64(cap(w.dictHashes))*8 + int64(cap(w.dictGen))*4
}

func (w *radixPhase1Worker) releaseDictHashScratch() {
	if w == nil {
		return
	}
	if w.dictHashes != nil {
		releaseRadixUint64Slab(w.dictHashes)
		w.dictHashes = nil
	}
	if w.dictGen != nil {
		releaseUint32Slab(w.dictGen)
		w.dictGen = nil
	}
	w.dictCurGen = 0
}

const (
	radixMaxPooledWorkerSlabBytes = 8 << 20 // 8 MiB per-slab pooling cap
)

var (
	radixUint64SlabPool   sync.Pool // *[]uint64
	radixAggStateSlabPool sync.Pool // *[]radixAggState
	radixIntSelSlabPool   sync.Pool // *[]int
	radixInt8SlabPool     sync.Pool // *[]int8
)

func acquireRadixInt64SlabExactOrWarm(n int, maxCap int) []int64 {
	if n <= 0 {
		return nil
	}
	if p := columnarInt64SlabPool.Get(); p != nil {
		s := *p.(*[]int64)
		if cap(s) >= n && (maxCap <= 0 || cap(s) <= maxCap) {
			s = s[:n]
			clear(s)
			return s
		}
		if cap(s) > 0 && int64(cap(s))*8 <= radixMaxPooledWorkerSlabBytes {
			columnarInt64SlabPool.Put(p)
		}
	}
	return make([]int64, n)
}

func acquireRadixInt64SlabRaw(n int, maxCap int) []int64 {
	if n <= 0 {
		return nil
	}
	if p := columnarInt64SlabPool.Get(); p != nil {
		s := *p.(*[]int64)
		if cap(s) >= n && (maxCap <= 0 || cap(s) <= maxCap) {
			return s[:n]
		}
		if cap(s) > 0 && int64(cap(s))*8 <= radixMaxPooledWorkerSlabBytes {
			columnarInt64SlabPool.Put(p)
		}
	}
	return make([]int64, n)
}

func releaseRadixInt64Slab(s []int64) {
	if cap(s) == 0 || int64(cap(s))*8 > radixMaxPooledWorkerSlabBytes {
		return
	}
	s = s[:0]
	columnarInt64SlabPool.Put(&s)
}

func acquireRadixUint32SlabZero(n int, maxCap int) []uint32 {
	if n <= 0 {
		return nil
	}
	if p := columnarUint32SlabPool.Get(); p != nil {
		s := *p.(*[]uint32)
		if cap(s) >= n && (maxCap <= 0 || cap(s) <= maxCap) {
			s = s[:n]
			clear(s)
			return s
		}
		if cap(s) > 0 && int64(cap(s))*4 <= radixMaxPooledWorkerSlabBytes {
			columnarUint32SlabPool.Put(p)
		}
	}
	return make([]uint32, n)
}

func acquireRadixUint32SlabEmpty(n int, maxCap int) []uint32 {
	if n <= 0 {
		return nil
	}
	if p := columnarUint32SlabPool.Get(); p != nil {
		s := *p.(*[]uint32)
		if cap(s) >= n && (maxCap <= 0 || cap(s) <= maxCap) {
			return s[:0]
		}
		if cap(s) > 0 && int64(cap(s))*4 <= radixMaxPooledWorkerSlabBytes {
			columnarUint32SlabPool.Put(p)
		}
	}
	return make([]uint32, 0, n)
}

func releaseRadixUint32Slab(s []uint32) {
	if cap(s) == 0 || int64(cap(s))*4 > radixMaxPooledWorkerSlabBytes {
		return
	}
	s = s[:0]
	columnarUint32SlabPool.Put(&s)
}

func acquireRadixUint64SlabRaw(n int, maxCap int) []uint64 {
	if n <= 0 {
		return nil
	}
	if p := radixUint64SlabPool.Get(); p != nil {
		s := *p.(*[]uint64)
		if cap(s) >= n && (maxCap <= 0 || cap(s) <= maxCap) {
			return s[:n]
		}
		if cap(s) > 0 && int64(cap(s))*8 <= radixMaxPooledWorkerSlabBytes {
			radixUint64SlabPool.Put(p)
		}
	}
	return make([]uint64, n)
}

func releaseRadixUint64Slab(s []uint64) {
	if cap(s) == 0 || int64(cap(s))*8 > radixMaxPooledWorkerSlabBytes {
		return
	}
	s = s[:0]
	radixUint64SlabPool.Put(&s)
}

func acquireRadixAggStateSlabRaw(n int, maxCap int) []radixAggState {
	if n <= 0 {
		return nil
	}
	if p := radixAggStateSlabPool.Get(); p != nil {
		s := *p.(*[]radixAggState)
		if cap(s) >= n && (maxCap <= 0 || cap(s) <= maxCap) {
			return s[:n]
		}
		if cap(s) > 0 && int64(cap(s))*radixAggStateBytes <= radixMaxPooledWorkerSlabBytes {
			radixAggStateSlabPool.Put(p)
		}
	}
	return make([]radixAggState, n)
}

func releaseRadixAggStateSlab(s []radixAggState) {
	if cap(s) == 0 || int64(cap(s))*radixAggStateBytes > radixMaxPooledWorkerSlabBytes {
		return
	}
	s = s[:0]
	radixAggStateSlabPool.Put(&s)
}

func acquireRadixSelRowsSlab(n int, exact bool) []int {
	if n <= 0 {
		return nil
	}
	if p := radixIntSelSlabPool.Get(); p != nil {
		s := *p.(*[]int)
		if (exact && cap(s) == n) || (!exact && cap(s) >= n) {
			return s[:0]
		}
		if cap(s) > 0 && int64(cap(s))*8 <= radixMaxPooledWorkerSlabBytes {
			radixIntSelSlabPool.Put(p)
		}
	}
	return make([]int, 0, n)
}

func releaseRadixSelRowsSlab(s []int) {
	if cap(s) == 0 || int64(cap(s))*8 > radixMaxPooledWorkerSlabBytes {
		return
	}
	s = s[:0]
	radixIntSelSlabPool.Put(&s)
}

func releaseRadixInt8Slab(s []int8) {
	if cap(s) == 0 || int64(cap(s)) > radixMaxPooledWorkerSlabBytes {
		return
	}
	s = s[:0]
	radixInt8SlabPool.Put(&s)
}

func (w *radixPhase1Worker) releaseDictPreAggBuffers() {
	if w.dictCounts != nil {
		releaseRadixInt64Slab(w.dictCounts)
		w.dictCounts = nil
	}
	if w.dictAggs != nil {
		releaseRadixAggStateSlab(w.dictAggs)
		w.dictAggs = nil
	}
	if w.dictActive != nil {
		releaseRadixUint32Slab(w.dictActive)
		w.dictActive = nil
	}
	if w.dictGen != nil {
		releaseRadixUint32Slab(w.dictGen)
		w.dictGen = nil
	}
	w.dictCurGen = 0
}

func radixDictSliceSameBacking(a, b *collections.ProjectedColumnSlice) bool {
	if a == nil || b == nil {
		return false
	}
	if len(a.DictOffsets) > 1 && len(b.DictOffsets) > 1 {
		return len(a.DictOffsets) == len(b.DictOffsets) &&
			len(a.DictArena) == len(b.DictArena) &&
			unsafe.SliceData(a.DictOffsets) == unsafe.SliceData(b.DictOffsets) &&
			unsafe.SliceData(a.DictArena) == unsafe.SliceData(b.DictArena)
	}
	if len(a.DictBytes) > 0 && len(b.DictBytes) > 0 {
		return len(a.DictBytes) == len(b.DictBytes) &&
			unsafe.SliceData(a.DictBytes) == unsafe.SliceData(b.DictBytes)
	}
	if len(a.Dict) > 0 && len(b.Dict) > 0 {
		return len(a.Dict) == len(b.Dict) &&
			unsafe.SliceData(a.Dict) == unsafe.SliceData(b.Dict)
	}
	return false
}

// accumulatePartDictPreAggChunk accumulates filtered matching rows (or all
// visible rows when filtered == false) from batch into this worker's
// part-scoped dictPreAggStr accumulator (keyed by (Generation, PartID) and
// dictionary backing identity). Returns (handled, err). When handled == false,
// any prior pending part accumulator has been flushed and the caller must
// process the batch via the standard path.
func (w *radixPhase1Worker) accumulatePartDictPreAggChunk(
	ctx context.Context,
	cp *CompiledPlan,
	plan *radixGroupByPlan,
	batch *collections.ProjectedColumnBatch,
	store *radixSpillStore,
	shift uint,
	partLimit int,
	perWorkerPreAggBudget int64,
	filtered bool,
	matched []int,
) (bool, error) {
	if filtered && len(matched) == 0 {
		return true, nil
	}
	if !filtered && (batch == nil || batch.Rows == 0) {
		return true, nil
	}
	if batch == nil || batch.PartID == 0 || (!plan.dictPreAggStr && !plan.dictPreAggStrAggs) {
		if w.partDictActive {
			if err := w.flushPartDictPreAgg(ctx, cp, store); err != nil {
				return false, err
			}
		}
		return false, nil
	}
	sc := &batch.Columns[plan.strKeySlot]
	dictLen := radixDictLen(sc)
	if dictLen <= 0 || !sc.DictImmutable || len(sc.DictOffsets) != dictLen+1 || int(sc.DictOffsets[dictLen]) > len(sc.DictArena) {
		if w.partDictActive {
			if err := w.flushPartDictPreAgg(ctx, cp, store); err != nil {
				return false, err
			}
		}
		return false, nil
	}
	fits, allowSparse := admitRadixDictPreAgg(plan, dictLen, perWorkerPreAggBudget)
	if !fits {
		if w.partDictActive {
			if err := w.flushPartDictPreAgg(ctx, cp, store); err != nil {
				return false, err
			}
		}
		return false, nil
	}
	samePart := w.partDictActive &&
		w.partDictGen == batch.Generation &&
		w.partDictPartID == batch.PartID &&
		w.partDictLen == dictLen &&
		radixDictSliceSameBacking(&w.partDictSlice, sc)
	if plan.dictPreAggStrAggs {
		if hooks := radixTestHooks.Load(); hooks != nil && hooks.onPartDictGranule != nil {
			hooks.onPartDictGranule(batch.PartID, w.workerID)
		}
		numAggs := len(plan.aggs)
		if !samePart {
			if w.partDictActive {
				if err := w.flushPartDictPreAgg(ctx, cp, store); err != nil {
					return false, err
				}
			}
			curGen, _, active := w.prepareDictAggsBuffers(dictLen, numAggs, perWorkerPreAggBudget)
			w.partDictCurGen = curGen
			w.dictActive = active
			w.partDictDense = false
			w.partDictActive = true
			w.partDictPlan = plan
			w.partDictGen = batch.Generation
			w.partDictPartID = batch.PartID
			w.partDictLen = dictLen
			w.partDictNullSeen = false
			if numAggs <= len(w.partDictNullAggStack) {
				w.partDictNullAggs = w.partDictNullAggStack[:numAggs]
			} else if cap(w.partDictNullAggs) >= numAggs {
				w.partDictNullAggs = w.partDictNullAggs[:numAggs]
			} else {
				w.partDictNullAggs = make([]radixAggState, numAggs)
			}
			clear(w.partDictNullAggs)
			// Retain ONLY the immutable part-owned dictionary metadata (never
			// per-granule DictCodes/Valid/Missing or mutable colScratch slices).
			w.partDictSlice = collections.ProjectedColumnSlice{
				DictArena:     sc.DictArena,
				DictOffsets:   sc.DictOffsets,
				DictHashes:    sc.DictHashes,
				DictImmutable: sc.DictImmutable,
				DictAllASCII:  sc.DictAllASCII,
				DictValidUTF8: sc.DictValidUTF8,
				DictSorted:    sc.DictSorted,
			}
			w.partDictShift = shift
			w.partDictLimit = partLimit
		}
		var hAggStack [8]radixHoistedAggInput
		var hAggs []radixHoistedAggInput
		if len(plan.aggInputs) <= len(hAggStack) {
			hAggs = hAggStack[:len(plan.aggInputs)]
		} else {
			hAggs = make([]radixHoistedAggInput, len(plan.aggInputs))
		}
		hoistRadixAggInputs(batch, plan, hAggs)
		scValid := sc.Valid
		scMissing := sc.Missing
		nullable := scValid != nil || scMissing != nil
		uDict := uint32(dictLen)
		var (
			active   []uint32
			nullSeen bool
			accErr   error
		)
		if codesU32 := sc.DictCodesU32; len(codesU32) == batch.Rows {
			active, nullSeen, accErr = radixDictPreAggAccumAggs(ctx, codesU32, scValid, scMissing, nullable, uDict, batch.Rows, batch.Visible, filtered, matched, nil, w.partDictCurGen, w.dictGen, w.dictAggs, numAggs, plan.aggs, hAggs, cp.opts.NullSemantics, w.dictActive, w.partDictNullAggs)
		} else {
			active, nullSeen, accErr = radixDictPreAggAccumAggs(ctx, sc.DictCodes, scValid, scMissing, nullable, uDict, batch.Rows, batch.Visible, filtered, matched, nil, w.partDictCurGen, w.dictGen, w.dictAggs, numAggs, plan.aggs, hAggs, cp.opts.NullSemantics, w.dictActive, w.partDictNullAggs)
		}
		w.dictActive = active
		if nullSeen {
			w.partDictNullSeen = true
		}
		if accErr != nil {
			return false, accErr
		}
		return true, nil
	}
	incomingRows := len(matched)
	if !filtered {
		incomingRows = batch.Rows
	}
	if !samePart {
		if w.partDictActive {
			if err := w.flushPartDictPreAgg(ctx, cp, store); err != nil {
				return false, err
			}
		}
		useDense := !filtered || !allowSparse || incomingRows >= dictLen/4
		if useDense {
			w.prepareDictCountsDense(dictLen, perWorkerPreAggBudget)
			w.partDictDense = true
		} else {
			curGen, _, active := w.prepareDictSparseCountBuffers(dictLen, perWorkerPreAggBudget)
			w.partDictCurGen = curGen
			w.dictActive = active
			w.partDictDense = false
		}
		w.partDictActive = true
		w.partDictPlan = plan
		w.partDictGen = batch.Generation
		w.partDictPartID = batch.PartID
		w.partDictLen = dictLen
		w.partDictNullCnt = 0
		// Retain ONLY the immutable part-owned dictionary metadata (never
		// per-granule DictCodes/Valid/Missing or mutable colScratch slices).
		w.partDictSlice = collections.ProjectedColumnSlice{
			DictArena:     sc.DictArena,
			DictOffsets:   sc.DictOffsets,
			DictHashes:    sc.DictHashes,
			DictImmutable: sc.DictImmutable,
			DictAllASCII:  sc.DictAllASCII,
			DictValidUTF8: sc.DictValidUTF8,
			DictSorted:    sc.DictSorted,
		}
		w.partDictShift = shift
		w.partDictLimit = partLimit
	} else if !w.partDictDense && (!filtered || len(w.dictActive)+incomingRows >= dictLen/4) {
		dc := w.dictCounts[:dictLen]
		gen := w.dictGen[:dictLen]
		cg := w.partDictCurGen
		for c := 0; c < dictLen; c++ {
			if gen[c] != cg {
				dc[c] = 0
			}
		}
		w.dictActive = w.dictActive[:0]
		w.partDictDense = true
	}
	scValid := sc.Valid
	scMissing := sc.Missing
	nullable := scValid != nil || scMissing != nil
	uDict := uint32(dictLen)
	if w.partDictDense {
		var n int64
		if codesU32 := sc.DictCodesU32; len(codesU32) == batch.Rows {
			n = radixDictPreAggCountDense(codesU32, scValid, scMissing, nullable, uDict, batch.Rows, batch.Visible, filtered, matched, nil, w.dictCounts[:dictLen])
		} else {
			n = radixDictPreAggCountDense(sc.DictCodes, scValid, scMissing, nullable, uDict, batch.Rows, batch.Visible, filtered, matched, nil, w.dictCounts[:dictLen])
		}
		w.partDictNullCnt += n
	} else {
		var n int64
		if codesU32 := sc.DictCodesU32; len(codesU32) == batch.Rows {
			w.dictActive, n = radixDictPreAggCountSparse(codesU32, scValid, scMissing, nullable, uDict, w.partDictCurGen, w.dictGen, w.dictCounts, w.dictActive, matched)
		} else {
			w.dictActive, n = radixDictPreAggCountSparse(sc.DictCodes, scValid, scMissing, nullable, uDict, w.partDictCurGen, w.dictGen, w.dictCounts, w.dictActive, matched)
		}
		w.partDictNullCnt += n
	}
	return true, nil
}

// flushPartDictPreAgg emits any accumulated worker-local part-scoped
// dictPreAggStr or dictPreAggStrAggs state (used when PreFilterGranule delivers
// multiple granules from the same part to this worker).
func (w *radixPhase1Worker) flushPartDictPreAgg(ctx context.Context, cp *CompiledPlan, store *radixSpillStore) error {
	if w == nil || !w.partDictActive {
		return nil
	}
	w.partDictActive = false
	plan := w.partDictPlan
	sc := w.partDictSlice
	dictLen := w.partDictLen
	shift := w.partDictShift
	partLimit := w.partDictLimit
	nullCnt := w.partDictNullCnt
	nullSeen := w.partDictNullSeen
	nullAggs := w.partDictNullAggs
	dense := w.partDictDense
	w.partDictPlan = nil
	w.partDictSlice = collections.ProjectedColumnSlice{}
	w.partDictNullCnt = 0
	w.partDictNullSeen = false
	w.partDictNullAggs = nil
	w.partDictGen = 0
	w.partDictPartID = 0
	w.partDictLen = 0
	if plan != nil && plan.dictPreAggStrAggs {
		active := w.dictActive
		w.dictActive = active[:0]
		return cp.emitRadixDictPreAggAggs(ctx, plan, &sc, dictLen, w, store, shift, partLimit, active, w.dictAggs, len(plan.aggs), nullSeen, nullAggs)
	}
	if dense {
		return cp.emitRadixDictPreAggCountDense(ctx, &sc, dictLen, w, store, shift, partLimit, w.dictCounts[:dictLen], nil, nullCnt)
	}
	active := w.dictActive
	w.dictActive = active[:0]
	return cp.emitRadixDictPreAggCountSparse(ctx, &sc, dictLen, w, store, shift, partLimit, active, w.dictCounts[:dictLen], nullCnt)
}

func (w *radixPhase1Worker) clearPartDictPreAgg() {
	if w == nil {
		return
	}
	if w.partDictActive && w.dictActive != nil {
		w.dictActive = w.dictActive[:0]
	}
	w.partDictActive = false
	w.partDictDense = false
	w.partDictPlan = nil
	w.partDictSlice = collections.ProjectedColumnSlice{}
	w.partDictNullCnt = 0
	w.partDictNullSeen = false
	w.partDictNullAggs = nil
	w.partDictGen = 0
	w.partDictPartID = 0
	w.partDictLen = 0
}

const (
	radixL1StageWords16K = 16384 // 128 KiB (32 * 128 * 4 uint64)
	radixL1StageWords20K = 20480 // 160 KiB (32 * 120 * 5 uint64 + part index tail)
	radixL1StageWords32K = 32768 // 256 KiB (32 * 256 * 4 uint64)
	radixL1StageWords40K = 40960 // 320 KiB (32 * 256 * 5 uint64)
	radixL1StageWords5K  = 5120  // 40 KiB (32 * 128 * 1 uint64 + 4096 uint16 part tail)
)

var (
	radixL1Stage16KPool sync.Pool
	radixL1Stage20KPool sync.Pool
	radixL1Stage32KPool sync.Pool
	radixL1Stage40KPool sync.Pool
	radixL1Stage5KPool  sync.Pool
)

func acquireRadixL1StageWords(needWords int) []uint64 {
	switch needWords {
	case radixL1StageWords5K:
		if v := radixL1Stage5KPool.Get(); v != nil {
			arr := v.(*[radixL1StageWords5K]uint64)
			return arr[:]
		}
		return new([radixL1StageWords5K]uint64)[:]
	case radixL1StageWords16K:
		if v := radixL1Stage16KPool.Get(); v != nil {
			arr := v.(*[radixL1StageWords16K]uint64)
			return arr[:]
		}
		return new([radixL1StageWords16K]uint64)[:]
	case radixL1StageWords20K:
		if v := radixL1Stage20KPool.Get(); v != nil {
			arr := v.(*[radixL1StageWords20K]uint64)
			return arr[:]
		}
		return new([radixL1StageWords20K]uint64)[:]
	case radixL1StageWords32K:
		if v := radixL1Stage32KPool.Get(); v != nil {
			arr := v.(*[radixL1StageWords32K]uint64)
			return arr[:]
		}
		return new([radixL1StageWords32K]uint64)[:]
	case radixL1StageWords40K:
		if v := radixL1Stage40KPool.Get(); v != nil {
			arr := v.(*[radixL1StageWords40K]uint64)
			return arr[:]
		}
		return new([radixL1StageWords40K]uint64)[:]
	}
	return make([]uint64, needWords)
}

func releaseRadixL1StageWords(s []uint64) {
	switch cap(s) {
	case radixL1StageWords5K:
		arr := (*[radixL1StageWords5K]uint64)(s[:radixL1StageWords5K])
		radixL1Stage5KPool.Put(arr)
	case radixL1StageWords16K:
		arr := (*[radixL1StageWords16K]uint64)(s[:radixL1StageWords16K])
		radixL1Stage16KPool.Put(arr)
	case radixL1StageWords20K:
		arr := (*[radixL1StageWords20K]uint64)(s[:radixL1StageWords20K])
		radixL1Stage20KPool.Put(arr)
	case radixL1StageWords32K:
		arr := (*[radixL1StageWords32K]uint64)(s[:radixL1StageWords32K])
		radixL1Stage32KPool.Put(arr)
	case radixL1StageWords40K:
		arr := (*[radixL1StageWords40K]uint64)(s[:radixL1StageWords40K])
		radixL1Stage40KPool.Put(arr)
	}
}

func (w *radixPhase1Worker) releaseL1StageScratch() {
	if w == nil {
		return
	}
	if w.l1StageWords != nil {
		releaseRadixL1StageWords(w.l1StageWords)
		w.l1StageWords = nil
	}
	if w.l1StageMem > 0 {
		n := w.l1StageMem
		w.l1StageMem = 0
		if w.oversizeMem != nil {
			if w.phase1Store != nil && w.phase1Store.phase1ExtraMem == w.oversizeMem {
				w.phase1Store.releaseScratchMem(n)
			} else {
				w.oversizeMem.Add(-n)
			}
		}
	}
}

func (w *radixPhase1Worker) tryReserveL1StageDelta(delta int64, store *radixSpillStore) bool {
	if delta <= 0 {
		return true
	}
	if w.oversizeMem == nil || w.oversizeCap <= 0 {
		return true
	}
	if store != nil && store.phase1ExtraMem == w.oversizeMem && store.phase1Cap > 0 {
		if !store.tryReserveScratchMem(delta) {
			return false
		}
		w.phase1Store = store
		w.l1StageMem += delta
		return true
	}
	for {
		live := int64(0)
		if store != nil {
			live = store.liveMemBytes.Load()
		}
		cur := w.oversizeMem.Load()
		if live+cur+delta > w.oversizeCap {
			return false
		}
		if !w.oversizeMem.CompareAndSwap(cur, cur+delta) {
			continue
		}
		if store != nil && store.liveMemBytes.Load()+cur+delta > w.oversizeCap {
			w.oversizeMem.Add(-delta)
			return false
		}
		w.l1StageMem += delta
		return true
	}
}

func (w *radixPhase1Worker) releaseL1StageDelta(n int64) {
	if n <= 0 {
		return
	}
	if n > w.l1StageMem {
		n = w.l1StageMem
	}
	w.l1StageMem -= n
	if w.oversizeMem != nil {
		if w.phase1Store != nil && w.phase1Store.phase1ExtraMem == w.oversizeMem {
			w.phase1Store.releaseScratchMem(n)
		} else {
			w.oversizeMem.Add(-n)
		}
	}
}

func (w *radixPhase1Worker) tryEnsureL1StageWords(needWords int, store *radixSpillStore) bool {
	if cap(w.l1StageWords) >= needWords {
		w.l1StageWords = w.l1StageWords[:needWords]
		return true
	}
	wantBytes := int64(needWords) * 8
	oldMem := w.l1StageMem
	// Reserve the full replacement size while the old backing array is still
	// live so peak memory stays within budget, then release the old charge
	// after swapping the slice.
	if !w.tryReserveL1StageDelta(wantBytes, store) {
		return false
	}
	old := w.l1StageWords
	w.l1StageWords = acquireRadixL1StageWords(needWords)
	if old != nil {
		releaseRadixL1StageWords(old)
	}
	if oldMem > 0 {
		w.releaseL1StageDelta(oldMem)
	}
	return true
}

// tryAcquireL1RawI64WithParts acquires a pooled, budget-accounted L1 staging
// slab holding n uint64 keys and a trailing n-element []uint16 partition index
// slice (e.g. 32 super-buckets * 128 keys = 40 KiB, L1d-resident).
func (w *radixPhase1Worker) tryAcquireL1RawI64WithParts(n int, store *radixSpillStore) ([]uint64, []uint16, bool) {
	if n <= 0 {
		return nil, nil, true
	}
	partWords := (n + 3) / 4
	needWords := n + partWords
	if needWords <= radixL1StageWords5K {
		needWords = radixL1StageWords5K
	}
	if !w.tryEnsureL1StageWords(needWords, store) {
		return nil, nil, false
	}
	base := unsafe.Pointer(unsafe.SliceData(w.l1StageWords))
	keys := unsafe.Slice((*uint64)(base), n)
	parts := unsafe.Slice((*uint16)(unsafe.Add(base, uintptr(n)*8)), n)
	return keys, parts, true
}

func (w *radixPhase1Worker) tryAcquireL1PairStage(n int, store *radixSpillStore) ([]radixRec5U64, bool) {
	if n <= 0 {
		return nil, true
	}
	if !w.tryEnsureL1StageWords(n*5, store) {
		return nil, false
	}
	return unsafe.Slice((*radixRec5U64)(unsafe.Pointer(unsafe.SliceData(w.l1StageWords))), n), true
}

func (w *radixPhase1Worker) tryAcquireL1Rec4Stage(n int, store *radixSpillStore) ([]radixRec4U64, bool) {
	if n <= 0 {
		return nil, true
	}
	if !w.tryEnsureL1StageWords(n*4, store) {
		return nil, false
	}
	return unsafe.Slice((*radixRec4U64)(unsafe.Pointer(unsafe.SliceData(w.l1StageWords))), n), true
}

// tryAcquireL1Rec4WithParts acquires a pooled, budget-accounted staging slab
// holding n radixRec4U64 records and a trailing n-element []uint16 partition
// index slice in a single backing array, avoiding per-flush 8 KiB stack
// zero-initialization.
func (w *radixPhase1Worker) tryAcquireL1Rec4WithParts(n int, store *radixSpillStore) ([]radixRec4U64, []uint16, bool) {
	if n <= 0 {
		return nil, nil, true
	}
	recWords := n * 4
	partWords := (n + 3) / 4
	needWords := recWords + partWords
	if needWords <= radixL1StageWords16K {
		needWords = radixL1StageWords16K
	}
	if !w.tryEnsureL1StageWords(needWords, store) {
		return nil, nil, false
	}
	base := unsafe.Pointer(unsafe.SliceData(w.l1StageWords))
	recs := unsafe.Slice((*radixRec4U64)(base), n)
	parts := unsafe.Slice((*uint16)(unsafe.Add(base, uintptr(recWords)*8)), n)
	return recs, parts, true
}

// tryAcquireL1Rec5WithParts acquires a pooled, budget-accounted staging slab
// holding n radixRec5U64 records and a trailing n-element []uint16 partition
// index slice in a single backing array.
func (w *radixPhase1Worker) tryAcquireL1Rec5WithParts(n int, store *radixSpillStore) ([]radixRec5U64, []uint16, bool) {
	if n <= 0 {
		return nil, nil, true
	}
	recWords := n * 5
	partWords := (n + 3) / 4
	needWords := recWords + partWords
	if needWords <= radixL1StageWords20K {
		needWords = radixL1StageWords20K
	}
	if !w.tryEnsureL1StageWords(needWords, store) {
		return nil, nil, false
	}
	base := unsafe.Pointer(unsafe.SliceData(w.l1StageWords))
	recs := unsafe.Slice((*radixRec5U64)(base), n)
	parts := unsafe.Slice((*uint16)(unsafe.Add(base, uintptr(recWords)*8)), n)
	return recs, parts, true
}

func (w *radixPhase1Worker) prepareDictHashes(dictLen int, budget int64) (hashes []uint64, gen []uint32, curGen uint32, ok bool) {
	if dictLen <= 0 || dictLen > 1<<18 {
		return nil, nil, 0, false
	}
	if budget >= 0 {
		if int64(dictLen)*12 > budget {
			if int64(cap(w.dictHashes))*8+int64(cap(w.dictGen))*4 > budget {
				w.releaseDictHashScratch()
			}
			return nil, nil, 0, false
		}
		projHashCap := max(cap(w.dictHashes), dictLen)
		projGenCap := max(cap(w.dictGen), dictLen)
		peakBytes := int64(cap(w.dictHashes))*8 + int64(cap(w.dictGen))*4
		if cap(w.dictHashes) < dictLen {
			peakBytes += int64(dictLen) * 8
		}
		if cap(w.dictGen) < dictLen {
			peakBytes += int64(dictLen) * 4
		}
		if int64(projHashCap)*8+int64(projGenCap)*4 > budget || peakBytes > budget {
			w.releaseDictHashScratch()
		}
	}
	maxGenCap := 0
	maxHashCap := 0
	if budget >= 0 {
		// Leave room for both retained/required dictHashes (8B) and dictGen (4B) within budget.
		remGen := budget - int64(max(cap(w.dictHashes), dictLen))*8
		if remGen > 0 {
			maxGenCap = int(remGen / 4)
		}
		if maxGenCap < dictLen {
			maxGenCap = dictLen
		}
	}
	curGen = w.nextDictGenWithMaxCap(dictLen, maxGenCap)
	if budget >= 0 {
		remHash := budget - int64(cap(w.dictGen))*4
		if remHash > 0 {
			maxHashCap = int(remHash / 8)
		}
		if maxHashCap < dictLen {
			maxHashCap = dictLen
		}
	}
	if cap(w.dictHashes) < dictLen {
		if w.dictHashes != nil {
			releaseRadixUint64Slab(w.dictHashes)
		}
		w.dictHashes = acquireRadixUint64SlabRaw(dictLen, maxHashCap)
	} else {
		w.dictHashes = w.dictHashes[:dictLen]
	}
	return w.dictHashes, w.dictGen, curGen, true
}

func (w *radixPhase1Worker) nextSlabCap(partIdx int) int {
	var slab int
	switch w.flushes[partIdx] {
	case 0:
		slab = radixMemSlabTinyBytes
	case 1:
		slab = radixMemSlabSmallBytes
	case 2:
		slab = radixMemSlabMedBytes
	default:
		slab = radixMemSlabBytes
	}
	if slab > w.maxSlab {
		slab = w.maxSlab
	}
	return slab
}

func (w *radixPhase1Worker) nextDictGen(dictLen int) uint32 {
	return w.nextDictGenWithMaxCap(dictLen, 0)
}

func (w *radixPhase1Worker) nextDictGenWithMaxCap(dictLen int, maxCap int) uint32 {
	if cap(w.dictGen) < dictLen {
		if w.dictGen != nil {
			releaseRadixUint32Slab(w.dictGen)
		}
		w.dictGen = acquireRadixUint32SlabZero(dictLen, maxCap)
		w.dictCurGen = 1
		return 1
	}
	if len(w.dictGen) < dictLen {
		oldLen := len(w.dictGen)
		w.dictGen = w.dictGen[:dictLen]
		clear(w.dictGen[oldLen:dictLen])
	}
	w.dictCurGen++
	if w.dictCurGen == 0 {
		clear(w.dictGen)
		w.dictCurGen = 1
	}
	return w.dictCurGen
}

func (w *radixPhase1Worker) flushPart(partIdx int, store *radixSpillStore) error {
	if w.zeroCopy {
		ch := w.bufs[partIdx]
		if len(ch) == 0 {
			if ch != nil {
				w.bufs[partIdx] = nil
				releaseRadixSpillChunkShard(ch, w.workerID)
			}
			w.releaseOversizePart(partIdx)
			w.counts[partIdx] = 0
			return nil
		}
		cnt := w.counts[partIdx]
		w.bufs[partIdx] = nil
		w.counts[partIdx] = 0
		if w.flushes[partIdx] < 255 {
			w.flushes[partIdx]++
		}
		extra := w.takeOversizePart(partIdx, store)
		var creditSlot *radixPhase1CreditSlot
		var pendingPtr *int64
		var creditQuantum int64
		if w.creditStore == store && w.phase1CreditQuantum > 0 {
			creditSlot = w.creditSlot
			pendingPtr = &w.phase1PendingLive
			creditQuantum = w.phase1CreditQuantum
		}
		err := store.AppendOwnedChunkTransferWithCredit(partIdx, ch, cnt, extra, creditSlot, creditQuantum, pendingPtr)
		w.releaseOversizePart(partIdx)
		return err
	}
	if len(w.bufs[partIdx]) == 0 {
		return nil
	}
	err := store.AppendChunk(partIdx, w.bufs[partIdx], w.counts[partIdx])
	if w.staging != nil && cap(w.bufs[partIdx]) > w.staging.slotCap {
		off := partIdx * w.staging.slotCap
		w.bufs[partIdx] = w.staging.slab[off : off : off+w.staging.slotCap]
		w.releaseOversizePart(partIdx)
	} else {
		w.bufs[partIdx] = w.bufs[partIdx][:0]
	}
	w.counts[partIdx] = 0
	return err
}

// reserveBufSlow handles the cold path when appending need bytes overflows
// w.bufs[partIdx] (or on the first lazy write to partIdx in zero-copy mode).
// Hot scatter loops inline `if n+need <= cap(b) { b = b[:n+need] }` and call
// reserveBufSlow only on chunk boundaries.
func (w *radixPhase1Worker) reserveBufSlow(partIdx, need int, store *radixSpillStore) ([]byte, int, error) {
	b := w.bufs[partIdx]
	n := len(b)
	if n+need <= cap(b) {
		b = b[:n+need]
		w.bufs[partIdx] = b
		return b, n, nil
	}
	if n > 0 {
		if err := w.flushPart(partIdx, store); err != nil {
			return nil, 0, err
		}
	} else if w.zeroCopy && b != nil {
		w.bufs[partIdx] = nil
		releaseRadixSpillChunkShard(b, w.workerID)
	}
	if w.zeroCopy {
		slabCap := w.nextSlabCap(partIdx)
		var ch []byte
		if need <= slabCap {
			ch = w.acquireChunk(slabCap)
		} else {
			if err := w.reserveOversizeBuf(partIdx, need, store); err != nil {
				return nil, 0, err
			}
			ch = make([]byte, 0, need)
		}
		ch = ch[:need]
		w.bufs[partIdx] = ch
		return ch, 0, nil
	}
	b = w.bufs[partIdx]
	if need <= cap(b) {
		b = b[:need]
		w.bufs[partIdx] = b
		return b, 0, nil
	}
	if err := w.reserveOversizeBuf(partIdx, need, store); err != nil {
		return nil, 0, err
	}
	ch := make([]byte, need)
	w.bufs[partIdx] = ch
	return ch, 0, nil
}

// refillRec5Cursor syncs any buffered 40-byte records for partIdx back into
// w.bufs[partIdx] / w.counts[partIdx], flushes the full slab to store, and
// installs a fresh writable slab into c.
func (w *radixPhase1Worker) refillRec5Cursor(partIdx int, c *radixRec5Cursor, store *radixSpillStore) error {
	oldLen := len(w.bufs[partIdx])
	newLen := int(c.off)
	if newLen > oldLen {
		w.bufs[partIdx] = w.bufs[partIdx][:newLen]
		w.counts[partIdx] += int64((newLen - oldLen) / 40)
	}
	if len(w.bufs[partIdx]) > 0 {
		if err := w.flushPart(partIdx, store); err != nil {
			c.base = nil
			c.off = 0
			c.cap = 0
			return err
		}
	} else if w.zeroCopy && w.bufs[partIdx] != nil {
		ch := w.bufs[partIdx]
		w.bufs[partIdx] = nil
		releaseRadixSpillChunkShard(ch, w.workerID)
	}
	if w.zeroCopy {
		slabCap := w.nextSlabCap(partIdx)
		var ch []byte
		if 40 <= slabCap {
			ch = w.acquireChunk(slabCap)
		} else {
			ch = make([]byte, 0, 40)
		}
		w.bufs[partIdx] = ch
		c.base = unsafe.Pointer(unsafe.SliceData(ch))
		c.off = 0
		c.cap = uint32(cap(ch))
		return nil
	}
	b := w.bufs[partIdx]
	if cap(b) < 40 {
		b = make([]byte, 0, 40)
		w.bufs[partIdx] = b
	}
	c.base = unsafe.Pointer(unsafe.SliceData(b))
	c.off = uint32(len(b))
	c.cap = uint32(cap(b))
	return nil
}

func (w *radixPhase1Worker) initRec5Cursors(limit int) []radixRec5Cursor {
	if cap(w.rec5Cursors) < limit {
		if w.zcMeta != nil && cap(w.zcMeta.rec5Cursors) >= limit {
			w.rec5Cursors = w.zcMeta.rec5Cursors[:limit]
			w.zcMeta.rec5Cursors = nil
		} else {
			w.rec5Cursors = make([]radixRec5Cursor, limit)
		}
	} else {
		w.rec5Cursors = w.rec5Cursors[:limit]
	}
	cursors := w.rec5Cursors
	bufs := w.bufs[:limit]
	for p, b := range bufs {
		cursors[p] = radixRec5Cursor{
			base: unsafe.Pointer(unsafe.SliceData(b)),
			off:  uint32(len(b)),
			cap:  uint32(cap(b)),
		}
	}
	return cursors
}

func (w *radixPhase1Worker) syncRec5Cursors(cursors []radixRec5Cursor) {
	bufs := w.bufs
	counts := w.counts
	for p := range cursors {
		newLen := int(cursors[p].off)
		oldLen := len(bufs[p])
		if newLen > oldLen {
			bufs[p] = bufs[p][:newLen]
			counts[p] += int64((newLen - oldLen) / 40)
		}
	}
}

// initRawI64Cursors initializes compact 16-byte per-partition write cursors
// (reusing w.rec5Cursors) for raw 8-byte int64 key-only block scattering.
// Each active cursor reserves an 8-byte block header at len(w.bufs[p]) and
// writes raw uint64(k0) words starting at len(w.bufs[p])+8; refillRawI64Cursor
// and syncRawI64Cursors patch the block header only when >= 1 key was written.
func (w *radixPhase1Worker) initRawI64Cursors(limit int) []radixRec5Cursor {
	if cap(w.rec5Cursors) < limit {
		if w.zcMeta != nil && cap(w.zcMeta.rec5Cursors) >= limit {
			w.rec5Cursors = w.zcMeta.rec5Cursors[:limit]
			w.zcMeta.rec5Cursors = nil
		} else {
			w.rec5Cursors = make([]radixRec5Cursor, limit)
		}
	} else {
		w.rec5Cursors = w.rec5Cursors[:limit]
	}
	cursors := w.rec5Cursors
	bufs := w.bufs[:limit]
	for p, b := range bufs {
		n := len(b)
		if b != nil && n+16 <= cap(b) {
			cursors[p] = radixRec5Cursor{
				base: unsafe.Pointer(unsafe.SliceData(b)),
				off:  uint32(n + 8),
				cap:  uint32(cap(b)),
			}
		} else {
			cursors[p] = radixRec5Cursor{}
		}
	}
	return cursors
}

func (w *radixPhase1Worker) syncRawI64Cursors(cursors []radixRec5Cursor) {
	bufs := w.bufs
	counts := w.counts
	for p := range cursors {
		c := &cursors[p]
		if c.base == nil {
			continue
		}
		oldLen := len(bufs[p])
		newLen := int(c.off)
		keys := (newLen - (oldLen + 8)) >> 3
		if keys > 0 {
			b := bufs[p][:newLen]
			binary.LittleEndian.PutUint64(b[oldLen:], (uint64(radixRawI64BlockFlag)<<56)|uint64(keys))
			bufs[p] = b
			counts[p] += int64(keys)
		}
		c.base = nil
		c.off = 0
		c.cap = 0
	}
}

func (w *radixPhase1Worker) refillRawI64Cursor(partIdx int, c *radixRec5Cursor, store *radixSpillStore) error {
	if c.base != nil {
		oldLen := len(w.bufs[partIdx])
		newLen := int(c.off)
		keys := (newLen - (oldLen + 8)) >> 3
		if keys > 0 {
			b := w.bufs[partIdx][:newLen]
			binary.LittleEndian.PutUint64(b[oldLen:], (uint64(radixRawI64BlockFlag)<<56)|uint64(keys))
			w.bufs[partIdx] = b
			w.counts[partIdx] += int64(keys)
		}
	}
	if len(w.bufs[partIdx]) > 0 {
		if err := w.flushPart(partIdx, store); err != nil {
			c.base = nil
			c.off = 0
			c.cap = 0
			return err
		}
	} else if w.zeroCopy && w.bufs[partIdx] != nil {
		ch := w.bufs[partIdx]
		w.bufs[partIdx] = nil
		releaseRadixSpillChunkShard(ch, w.workerID)
	}
	if w.zeroCopy {
		slabCap := w.nextSlabCap(partIdx)
		var ch []byte
		if 16 <= slabCap {
			ch = w.acquireChunk(slabCap)
		} else {
			ch = make([]byte, 0, 16)
		}
		w.bufs[partIdx] = ch
		c.base = unsafe.Pointer(unsafe.SliceData(ch))
		c.off = 8
		c.cap = uint32(cap(ch))
		return nil
	}
	b := w.bufs[partIdx]
	if cap(b) < 16 {
		b = make([]byte, 0, 16)
		w.bufs[partIdx] = b
	}
	c.base = unsafe.Pointer(unsafe.SliceData(b))
	c.off = uint32(len(b) + 8)
	c.cap = uint32(cap(b))
	return nil
}

func (w *radixPhase1Worker) scatterDenseInt64Raw(
	ctx context.Context,
	vals []int64,
	startRow, endRow int,
	shift uint,
	partLimit int,
	store *radixSpillStore,
) error {
	if startRow >= endRow || partLimit <= 0 {
		return nil
	}
	vals = vals[:endRow]
	cursors := w.initRawI64Cursors(partLimit)
	cursorBase := unsafe.Pointer(unsafe.SliceData(cursors))
	numParts := 1 << (64 - shift)
	checkLimit := partLimit < numParts
	partMask := uint64(numParts - 1)

	// 32-super-bucket L1 staging for high-fanout (>= 256 partitions) full-pass
	// scatters: turns 512/1024-way random writes (dTLB thrashing across 512+
	// 4KB/64KB slabs) into 32 sequential L1d-resident staging writes followed by
	// cache-localized 16/32-way burst flushes.
	const (
		rawL1SuperBuckets = 32
		rawL1BucketCap    = 128
		rawL1TotalStage   = rawL1SuperBuckets * rawL1BucketCap
	)
	if !checkLimit && numParts >= 256 && endRow-startRow >= 256 {
		if stageKeys, stageParts, ok := w.tryAcquireL1RawI64WithParts(rawL1TotalStage, store); ok {
			subShift := uint(bits.TrailingZeros(uint(numParts)) - 5) // 5 bits => 32 super-buckets
			var stageLen [rawL1SuperBuckets]uint16
			flushSuper := func(sb int) error {
				cnt := int(stageLen[sb])
				if cnt == 0 {
					return nil
				}
				stageLen[sb] = 0
				baseOff := sb * rawL1BucketCap
				keys := stageKeys[baseOff : baseOff+cnt]
				parts := stageParts[baseOff : baseOff+cnt]
				for i, k := range keys {
					partIdx := int(parts[i])
					c := (*radixRec5Cursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixRec5Cursor{})))
					off := c.off
					if off+8 > c.cap {
						if err := w.refillRawI64Cursor(partIdx, c, store); err != nil {
							return err
						}
						off = c.off
					}
					*(*uint64)(unsafe.Add(c.base, uintptr(off))) = k
					c.off = off + 8
				}
				return nil
			}
			for blk := startRow; blk < endRow; blk += 4096 {
				if blk > startRow {
					if err := ctx.Err(); err != nil {
						w.syncRawI64Cursors(cursors)
						return err
					}
				}
				blkEnd := min(blk+4096, endRow)
				for r := blk; r < blkEnd; r++ {
					k0 := uint64(vals[r])
					h := fmix64(k0)
					partIdx := int((h >> shift) & partMask)
					sb := partIdx >> subShift
					n := int(stageLen[sb])
					slot := sb*rawL1BucketCap + n
					stageKeys[slot] = k0
					stageParts[slot] = uint16(partIdx)
					n++
					stageLen[sb] = uint16(n)
					if n == rawL1BucketCap {
						if err := flushSuper(sb); err != nil {
							w.syncRawI64Cursors(cursors)
							return err
						}
					}
				}
			}
			for sb := 0; sb < rawL1SuperBuckets; sb++ {
				if err := flushSuper(sb); err != nil {
					w.syncRawI64Cursors(cursors)
					return err
				}
			}
			w.syncRawI64Cursors(cursors)
			return nil
		}
	}

	for blk := startRow; blk < endRow; blk += 4096 {
		if err := ctx.Err(); err != nil {
			w.syncRawI64Cursors(cursors)
			return err
		}
		blkEnd := min(blk+4096, endRow)
		if !checkLimit {
			for r := blk; r < blkEnd; r++ {
				k0 := vals[r]
				h := fmix64(uint64(k0))
				partIdx := int((h >> shift) & partMask)
				c := (*radixRec5Cursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixRec5Cursor{})))
				off := c.off
				if off+8 > c.cap {
					if err := w.refillRawI64Cursor(partIdx, c, store); err != nil {
						w.syncRawI64Cursors(cursors)
						return err
					}
					off = c.off
				}
				*(*uint64)(unsafe.Add(c.base, uintptr(off))) = uint64(k0)
				c.off = off + 8
			}
		} else {
			for r := blk; r < blkEnd; r++ {
				k0 := vals[r]
				h := fmix64(uint64(k0))
				partIdx := int(h >> shift)
				if partIdx >= partLimit {
					continue
				}
				c := (*radixRec5Cursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixRec5Cursor{})))
				off := c.off
				if off+8 > c.cap {
					if err := w.refillRawI64Cursor(partIdx, c, store); err != nil {
						w.syncRawI64Cursors(cursors)
						return err
					}
					off = c.off
				}
				*(*uint64)(unsafe.Add(c.base, uintptr(off))) = uint64(k0)
				c.off = off + 8
			}
		}
	}
	w.syncRawI64Cursors(cursors)
	return nil
}

func (w *radixPhase1Worker) scatterDenseInt64RawFiltered(
	ctx context.Context,
	vals []int64,
	matched []int,
	shift uint,
	partLimit int,
	store *radixSpillStore,
) error {
	if len(matched) == 0 || partLimit <= 0 {
		return nil
	}
	cursors := w.initRawI64Cursors(partLimit)
	err := w.scatterDenseInt64RawFilteredWithCursors(ctx, vals, matched, shift, partLimit, store, cursors)
	w.syncRawI64Cursors(cursors)
	return err
}

func (w *radixPhase1Worker) scatterDenseInt64RawFilteredWithCursors(
	ctx context.Context,
	vals []int64,
	matched []int,
	shift uint,
	partLimit int,
	store *radixSpillStore,
	cursors []radixRec5Cursor,
) error {
	if len(matched) == 0 || partLimit <= 0 {
		return nil
	}
	cursorBase := unsafe.Pointer(unsafe.SliceData(cursors))
	numParts := 1 << (64 - shift)
	checkLimit := partLimit < numParts
	partMask := uint64(numParts - 1)

	for blk := 0; blk < len(matched); blk += 4096 {
		if err := ctx.Err(); err != nil {
			return err
		}
		blkEnd := min(blk+4096, len(matched))
		if !checkLimit {
			for _, r := range matched[blk:blkEnd] {
				k0 := vals[r]
				h := fmix64(uint64(k0))
				partIdx := int((h >> shift) & partMask)
				c := (*radixRec5Cursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixRec5Cursor{})))
				off := c.off
				if off+8 > c.cap {
					if err := w.refillRawI64Cursor(partIdx, c, store); err != nil {
						return err
					}
					off = c.off
				}
				*(*uint64)(unsafe.Add(c.base, uintptr(off))) = uint64(k0)
				c.off = off + 8
			}
		} else {
			for _, r := range matched[blk:blkEnd] {
				k0 := vals[r]
				h := fmix64(uint64(k0))
				partIdx := int(h >> shift)
				if partIdx >= partLimit {
					continue
				}
				c := (*radixRec5Cursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixRec5Cursor{})))
				off := c.off
				if off+8 > c.cap {
					if err := w.refillRawI64Cursor(partIdx, c, store); err != nil {
						return err
					}
					off = c.off
				}
				*(*uint64)(unsafe.Add(c.base, uintptr(off))) = uint64(k0)
				c.off = off + 8
			}
		}
	}
	return nil
}

func (w *radixPhase1Worker) initVarCursors(limit int) []radixVarCursor {
	if cap(w.varCursors) < limit {
		if w.zcMeta != nil && cap(w.zcMeta.varCursors) >= limit {
			w.varCursors = w.zcMeta.varCursors[:limit]
			w.zcMeta.varCursors = nil
		} else {
			w.varCursors = make([]radixVarCursor, limit)
		}
	} else {
		w.varCursors = w.varCursors[:limit]
	}
	cursors := w.varCursors
	bufs := w.bufs[:limit]
	for p, b := range bufs {
		cursors[p] = radixVarCursor{
			base:  unsafe.Pointer(unsafe.SliceData(b)),
			off:   uint32(len(b)),
			cap:   uint32(cap(b)),
			count: 0,
		}
	}
	return cursors
}

func (w *radixPhase1Worker) syncVarCursors(cursors []radixVarCursor) {
	bufs := w.bufs
	counts := w.counts
	for p := range cursors {
		if cursors[p].count > 0 {
			bufs[p] = bufs[p][:cursors[p].off]
			counts[p] += cursors[p].count
			cursors[p].count = 0
		}
	}
}

func (w *radixPhase1Worker) refillVarCursor(partIdx int, c *radixVarCursor, need int, store *radixSpillStore) error {
	if c.count > 0 {
		w.bufs[partIdx] = w.bufs[partIdx][:c.off]
		w.counts[partIdx] += c.count
		c.count = 0
	}
	if len(w.bufs[partIdx]) > 0 {
		if err := w.flushPart(partIdx, store); err != nil {
			c.base = nil
			c.off = 0
			c.cap = 0
			return err
		}
	} else if w.zeroCopy && w.bufs[partIdx] != nil {
		ch := w.bufs[partIdx]
		w.bufs[partIdx] = nil
		releaseRadixSpillChunkShard(ch, w.workerID)
	}
	if w.zeroCopy {
		slabCap := w.nextSlabCap(partIdx)
		var ch []byte
		if need <= slabCap {
			ch = w.acquireChunk(slabCap)
		} else {
			if err := w.reserveOversizeBuf(partIdx, need, store); err != nil {
				c.base = nil
				c.off = 0
				c.cap = 0
				return err
			}
			ch = make([]byte, 0, need)
		}
		w.bufs[partIdx] = ch
		c.base = unsafe.Pointer(unsafe.SliceData(ch))
		c.off = 0
		c.cap = uint32(cap(ch))
		return nil
	}
	b := w.bufs[partIdx]
	if cap(b) < need {
		if err := w.reserveOversizeBuf(partIdx, need, store); err != nil {
			c.base = nil
			c.off = 0
			c.cap = 0
			return err
		}
		b = make([]byte, 0, need)
		w.bufs[partIdx] = b
	}
	c.base = unsafe.Pointer(unsafe.SliceData(b))
	c.off = uint32(len(b))
	c.cap = uint32(cap(b))
	return nil
}

func (w *radixPhase1Worker) scatterDenseInt64Pair5U64(
	ctx context.Context,
	k0s, k1s, v0s, v1s []int64,
	startRow, endRow int,
	shift uint,
	partLimit int,
	store *radixSpillStore,
) error {
	if startRow >= endRow {
		return nil
	}
	// Hoist slice bounds checks once outside the scatter loop.
	k0s = k0s[:endRow]
	k1s = k1s[:endRow]
	v0s = v0s[:endRow]
	v1s = v1s[:endRow]
	cursors := w.initRec5Cursors(partLimit)
	cursorBase := unsafe.Pointer(unsafe.SliceData(cursors))
	numParts := 1 << (64 - shift)
	checkLimit := partLimit < numParts
	partMask := uint64(numParts - 1)

	for blk := startRow; blk < endRow; blk += 4096 {
		if err := ctx.Err(); err != nil {
			w.syncRec5Cursors(cursors)
			return err
		}
		blkEnd := min(blk+4096, endRow)
		if !checkLimit {
			for r := blk; r < blkEnd; r++ {
				k0 := k0s[r]
				k1 := k1s[r]
				h := radixHashInt64Pair0(k0, k1)
				partIdx := int((h >> shift) & partMask)
				c := (*radixRec5Cursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixRec5Cursor{})))
				off := c.off
				if off+40 > c.cap {
					if err := w.refillRec5Cursor(partIdx, c, store); err != nil {
						w.syncRec5Cursors(cursors)
						return err
					}
					off = c.off
				}
				dst := (*radixRec5U64)(unsafe.Add(c.base, uintptr(off)))
				dst.w0 = h & radixHashPayloadMask
				dst.w1 = uint64(k0)
				dst.w2 = uint64(k1)
				dst.w3 = uint64(v0s[r])
				dst.w4 = uint64(v1s[r])
				c.off = off + 40
			}
		} else {
			for r := blk; r < blkEnd; r++ {
				k0 := k0s[r]
				k1 := k1s[r]
				h := radixHashInt64Pair0(k0, k1)
				partIdx := int(h >> shift)
				if partIdx >= partLimit {
					continue
				}
				c := (*radixRec5Cursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixRec5Cursor{})))
				off := c.off
				if off+40 > c.cap {
					if err := w.refillRec5Cursor(partIdx, c, store); err != nil {
						w.syncRec5Cursors(cursors)
						return err
					}
					off = c.off
				}
				dst := (*radixRec5U64)(unsafe.Add(c.base, uintptr(off)))
				dst.w0 = h & radixHashPayloadMask
				dst.w1 = uint64(k0)
				dst.w2 = uint64(k1)
				dst.w3 = uint64(v0s[r])
				dst.w4 = uint64(v1s[r])
				c.off = off + 40
			}
		}
	}
	w.syncRec5Cursors(cursors)
	return nil
}

func (w *radixPhase1Worker) scatterDenseInt64Pair5U64Filtered(
	ctx context.Context,
	k0s, k1s, v0s, v1s []int64,
	matched []int,
	shift uint,
	partLimit int,
	store *radixSpillStore,
) error {
	if len(matched) == 0 {
		return nil
	}
	cursors := w.initRec5Cursors(partLimit)
	err := w.scatterDenseInt64Pair5U64FilteredWithCursors(ctx, k0s, k1s, v0s, v1s, matched, shift, partLimit, store, cursors)
	w.syncRec5Cursors(cursors)
	return err
}

func (w *radixPhase1Worker) scatterDenseInt64Pair5U64FilteredWithCursors(
	ctx context.Context,
	k0s, k1s, v0s, v1s []int64,
	matched []int,
	shift uint,
	partLimit int,
	store *radixSpillStore,
	cursors []radixRec5Cursor,
) error {
	if len(matched) == 0 || partLimit <= 0 {
		return nil
	}
	cursorBase := unsafe.Pointer(unsafe.SliceData(cursors))
	numParts := 1 << (64 - shift)
	checkLimit := partLimit < numParts
	partMask := uint64(numParts - 1)

	for blk := 0; blk < len(matched); blk += 4096 {
		if err := ctx.Err(); err != nil {
			return err
		}
		blkEnd := min(blk+4096, len(matched))
		if !checkLimit {
			for _, r := range matched[blk:blkEnd] {
				k0 := k0s[r]
				k1 := k1s[r]
				h := radixHashInt64Pair0(k0, k1)
				partIdx := int((h >> shift) & partMask)
				c := (*radixRec5Cursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixRec5Cursor{})))
				off := c.off
				if off+40 > c.cap {
					if err := w.refillRec5Cursor(partIdx, c, store); err != nil {
						return err
					}
					off = c.off
				}
				dst := (*radixRec5U64)(unsafe.Add(c.base, uintptr(off)))
				dst.w0 = h & radixHashPayloadMask
				dst.w1 = uint64(k0)
				dst.w2 = uint64(k1)
				dst.w3 = uint64(v0s[r])
				dst.w4 = uint64(v1s[r])
				c.off = off + 40
			}
		} else {
			for _, r := range matched[blk:blkEnd] {
				k0 := k0s[r]
				k1 := k1s[r]
				h := radixHashInt64Pair0(k0, k1)
				partIdx := int(h >> shift)
				if partIdx >= partLimit {
					continue
				}
				c := (*radixRec5Cursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixRec5Cursor{})))
				off := c.off
				if off+40 > c.cap {
					if err := w.refillRec5Cursor(partIdx, c, store); err != nil {
						return err
					}
					off = c.off
				}
				dst := (*radixRec5U64)(unsafe.Add(c.base, uintptr(off)))
				dst.w0 = h & radixHashPayloadMask
				dst.w1 = uint64(k0)
				dst.w2 = uint64(k1)
				dst.w3 = uint64(v0s[r])
				dst.w4 = uint64(v1s[r])
				c.off = off + 40
			}
		}
	}
	return nil
}

// scatterDenseInt64Pair5U64RLE scatters dense non-null (Int64, Int64) +
// COUNT(*) + 2 int64 SUM/AVG rows with 1-register run-length coalescing.
// Consecutive identical (k0, k1) rows are accumulated in registers with
// signed int64 overflow detection; single-row runs emit the compact 40B raw
// record, while multi-row runs emit a single 80B pre-aggregated record.
func (w *radixPhase1Worker) scatterDenseInt64Pair5U64RLE(
	ctx context.Context,
	k0s, k1s, v0s, v1s []int64,
	startRow, endRow int,
	shift uint,
	partLimit int,
	preFlag byte,
	store *radixSpillStore,
) error {
	if startRow >= endRow {
		return nil
	}
	k0s = k0s[:endRow]
	k1s = k1s[:endRow]
	v0s = v0s[:endRow]
	v1s = v1s[:endRow]
	cursors := w.initVarCursors(partLimit)
	cursorBase := unsafe.Pointer(unsafe.SliceData(cursors))
	numParts := 1 << (64 - shift)
	checkLimit := partLimit < numParts
	partMask := uint64(numParts - 1)

	emitRun := func(pk0, pk1, rCnt, rSum0, rSum1 int64) error {
		h := radixHashInt64Pair0(pk0, pk1)
		var partIdx int
		if !checkLimit {
			partIdx = int((h >> shift) & partMask)
		} else {
			partIdx = int(h >> shift)
			if partIdx >= partLimit {
				return nil
			}
		}
		c := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
		off := c.off
		if rCnt == 1 {
			if ((uint64(rSum0)+0x80000000)|(uint64(rSum1)+0x80000000))>>32 == 0 {
				if uint64(32) > uint64(c.cap-off) {
					if err := w.refillVarCursor(partIdx, c, 32, store); err != nil {
						return err
					}
					off = c.off
				}
				dst := (*radixRec4U64)(unsafe.Add(c.base, uintptr(off)))
				dst.w0 = packRadixHdr(h, radixPackedI32PairFlag)
				dst.w1 = uint64(pk0)
				dst.w2 = uint64(pk1)
				dst.w3 = uint64(uint32(int32(rSum0))) | (uint64(uint32(int32(rSum1))) << 32)
				c.off = off + 32
				c.count++
				return nil
			}
			if uint64(40) > uint64(c.cap-off) {
				if err := w.refillVarCursor(partIdx, c, 40, store); err != nil {
					return err
				}
				off = c.off
			}
			dst := (*radixRec5U64)(unsafe.Add(c.base, uintptr(off)))
			dst.w0 = h & radixHashPayloadMask
			dst.w1 = uint64(pk0)
			dst.w2 = uint64(pk1)
			dst.w3 = uint64(rSum0)
			dst.w4 = uint64(rSum1)
			c.off = off + 40
			c.count++
			return nil
		}
		if uint64(80) > uint64(c.cap-off) {
			if err := w.refillVarCursor(partIdx, c, 80, store); err != nil {
				return err
			}
			off = c.off
		}
		dst := (*[10]uint64)(unsafe.Add(c.base, uintptr(off)))
		dst[0] = packRadixHdr(h, preFlag)
		dst[1] = uint64(pk0)
		dst[2] = uint64(pk1)
		dst[3] = uint64(rCnt)
		dst[4] = uint64(rCnt)
		dst[5] = uint64(rSum0)
		dst[6] = uint64(rSum0 >> 63)
		dst[7] = uint64(rCnt)
		dst[8] = uint64(rSum1)
		dst[9] = uint64(rSum1 >> 63)
		c.off = off + 80
		c.count++
		return nil
	}

	prevK0 := k0s[startRow]
	prevK1 := k1s[startRow]
	runSum0 := v0s[startRow]
	runSum1 := v1s[startRow]
	var runCount int64 = 1

	// Two-pass L1/TLB-friendly 32-way super-bucket scatter when numParts >= 256:
	// Pass 1 writes into 32 staging buckets (32 active TLB entries); Pass 2
	// flushes each 256-record super-bucket into its <=32 destination cursors
	// (32 active TLB entries), eliminating 1024-way L1 DTLB thrashing.
	const (
		l1SuperBuckets   = 32
		l1SuperBucketCap = 256
	)
	useTwoPass := !checkLimit && numParts >= 256 && (endRow-startRow) >= 256
	if useTwoPass {
		subShift := (64 - shift) - 5
		const totalStage = l1SuperBuckets * l1SuperBucketCap
		var stagePart [totalStage]uint16
		var stageLen [l1SuperBuckets]uint16

		// Dynamic run-observability sample on the first 64 rows: when consecutive
		// duplicate hits == 0 (e.g. Q32 WatchID), take a tight non-RLE 32-way
		// super-bucket loop emitting 32-byte half-cache-line packed int32 records
		// whenever the sampled payloads fit in int32 (falling back per-row to 40B
		// on int32 overflow, or using 40B stage5 directly when sampled payloads
		// already exceed int32), cutting Phase-1/Phase-2 memory bandwidth by 20%.
		rleSampleEnd := min(startRow+65, endRow)
		hasConsecutiveDup := false
		sampleFitsI32 := ((uint64(v0s[startRow])+0x80000000)|(uint64(v1s[startRow])+0x80000000))>>32 == 0
		for sr := startRow + 1; sr < rleSampleEnd; sr++ {
			if k0s[sr] == k0s[sr-1] && k1s[sr] == k1s[sr-1] {
				hasConsecutiveDup = true
				break
			}
			if sampleFitsI32 && ((uint64(v0s[sr])+0x80000000)|(uint64(v1s[sr])+0x80000000))>>32 != 0 {
				sampleFitsI32 = false
			}
		}
		if !hasConsecutiveDup {
			if sampleFitsI32 {
				if stage, ok := w.tryAcquireL1Rec4Stage(totalStage, store); ok {
					flushSuper4 := func(sb int) error {
						cnt := int(stageLen[sb])
						if cnt == 0 {
							return nil
						}
						stageLen[sb] = 0
						baseOff := sb * l1SuperBucketCap
						recs := stage[baseOff : baseOff+cnt]
						parts := stagePart[baseOff : baseOff+cnt]
						for i := range recs {
							partIdx := int(parts[i])
							c := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
							off := c.off
							if uint64(32) > uint64(c.cap-off) {
								if err := w.refillVarCursor(partIdx, c, 32, store); err != nil {
									return err
								}
								off = c.off
							}
							r := recs[i]
							writeRadixRec4U64Ptr(unsafe.Add(c.base, uintptr(off)), r.w0, r.w1, r.w2, r.w3)
							c.off = off + 32
							c.count++
						}
						return nil
					}
					for blk := startRow; blk < endRow; blk += 4096 {
						if blk > startRow {
							if err := ctx.Err(); err != nil {
								w.syncVarCursors(cursors)
								return err
							}
						}
						blkEnd := min(blk+4096, endRow)
						for r := blk; r < blkEnd; r++ {
							k0 := k0s[r]
							k1 := k1s[r]
							v0 := v0s[r]
							v1 := v1s[r]
							h := radixHashInt64Pair0(k0, k1)
							partIdx := int(h >> shift)
							if ((uint64(v0)+0x80000000)|(uint64(v1)+0x80000000))>>32 == 0 {
								sb := partIdx >> subShift
								n := int(stageLen[sb])
								slot := sb*l1SuperBucketCap + n
								stage[slot] = radixRec4U64{
									w0: packRadixHdr(h, radixPackedI32PairFlag),
									w1: uint64(k0),
									w2: uint64(k1),
									w3: uint64(uint32(int32(v0))) | (uint64(uint32(int32(v1))) << 32),
								}
								stagePart[slot] = uint16(partIdx)
								n++
								stageLen[sb] = uint16(n)
								if n == l1SuperBucketCap {
									if err := flushSuper4(sb); err != nil {
										w.syncVarCursors(cursors)
										return err
									}
								}
							} else {
								c := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
								off := c.off
								if uint64(40) > uint64(c.cap-off) {
									if err := w.refillVarCursor(partIdx, c, 40, store); err != nil {
										w.syncVarCursors(cursors)
										return err
									}
									off = c.off
								}
								writeRadixRec5U64Ptr(unsafe.Add(c.base, uintptr(off)), h&radixHashPayloadMask, uint64(k0), uint64(k1), uint64(v0), uint64(v1))
								c.off = off + 40
								c.count++
							}
						}
					}
					for sb := 0; sb < l1SuperBuckets; sb++ {
						if err := flushSuper4(sb); err != nil {
							w.syncVarCursors(cursors)
							return err
						}
					}
					w.syncVarCursors(cursors)
					return nil
				}
			}
			if stage5, ok := w.tryAcquireL1PairStage(totalStage, store); ok {
				flushSuper5 := func(sb int) error {
					cnt := int(stageLen[sb])
					if cnt == 0 {
						return nil
					}
					stageLen[sb] = 0
					baseOff := sb * l1SuperBucketCap
					recs := stage5[baseOff : baseOff+cnt]
					parts := stagePart[baseOff : baseOff+cnt]
					for i := range recs {
						partIdx := int(parts[i])
						c := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
						off := c.off
						if uint64(40) > uint64(c.cap-off) {
							if err := w.refillVarCursor(partIdx, c, 40, store); err != nil {
								return err
							}
							off = c.off
						}
						r := recs[i]
						writeRadixRec5U64Ptr(unsafe.Add(c.base, uintptr(off)), r.w0, r.w1, r.w2, r.w3, r.w4)
						c.off = off + 40
						c.count++
					}
					return nil
				}
				for blk := startRow; blk < endRow; blk += 4096 {
					if blk > startRow {
						if err := ctx.Err(); err != nil {
							w.syncVarCursors(cursors)
							return err
						}
					}
					blkEnd := min(blk+4096, endRow)
					for r := blk; r < blkEnd; r++ {
						k0 := k0s[r]
						k1 := k1s[r]
						h := radixHashInt64Pair0(k0, k1)
						partIdx := int(h >> shift)
						sb := partIdx >> subShift
						n := int(stageLen[sb])
						slot := sb*l1SuperBucketCap + n
						stage5[slot] = radixRec5U64{
							w0: h & radixHashPayloadMask,
							w1: uint64(k0),
							w2: uint64(k1),
							w3: uint64(v0s[r]),
							w4: uint64(v1s[r]),
						}
						stagePart[slot] = uint16(partIdx)
						n++
						stageLen[sb] = uint16(n)
						if n == l1SuperBucketCap {
							if err := flushSuper5(sb); err != nil {
								w.syncVarCursors(cursors)
								return err
							}
						}
					}
				}
				for sb := 0; sb < l1SuperBuckets; sb++ {
					if err := flushSuper5(sb); err != nil {
						w.syncVarCursors(cursors)
						return err
					}
				}
				w.syncVarCursors(cursors)
				return nil
			}
		} else if stage, ok := w.tryAcquireL1Rec4Stage(totalStage, store); ok {
			flushSuper := func(sb int) error {
				cnt := int(stageLen[sb])
				if cnt == 0 {
					return nil
				}
				stageLen[sb] = 0
				baseOff := sb * l1SuperBucketCap
				recs := stage[baseOff : baseOff+cnt]
				parts := stagePart[baseOff : baseOff+cnt]
				for i := range recs {
					partIdx := int(parts[i])
					c := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
					off := c.off
					if uint64(32) > uint64(c.cap-off) {
						if err := w.refillVarCursor(partIdx, c, 32, store); err != nil {
							return err
						}
						off = c.off
					}
					r := recs[i]
					writeRadixRec4U64Ptr(unsafe.Add(c.base, uintptr(off)), r.w0, r.w1, r.w2, r.w3)
					c.off = off + 32
					c.count++
				}
				return nil
			}
			emitWide5 := func(partIdx int, h uint64, k0, k1, v0, v1 int64) error {
				c := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
				off := c.off
				if uint64(40) > uint64(c.cap-off) {
					if err := w.refillVarCursor(partIdx, c, 40, store); err != nil {
						return err
					}
					off = c.off
				}
				writeRadixRec5U64Ptr(unsafe.Add(c.base, uintptr(off)), h&radixHashPayloadMask, uint64(k0), uint64(k1), uint64(v0), uint64(v1))
				c.off = off + 40
				c.count++
				return nil
			}
			for blk := startRow + 1; blk < endRow; blk += 4096 {
				if blk > startRow+1 {
					if err := ctx.Err(); err != nil {
						w.syncVarCursors(cursors)
						return err
					}
				}
				blkEnd := min(blk+4096, endRow)
				for r := blk; r < blkEnd; r++ {
					k0 := k0s[r]
					k1 := k1s[r]
					v0 := v0s[r]
					v1 := v1s[r]
					if k0 == prevK0 && k1 == prevK1 {
						s0 := runSum0 + v0
						s1 := runSum1 + v1
						if ((s0^runSum0)&(s0^v0))|((s1^runSum1)&(s1^v1)) >= 0 {
							runSum0 = s0
							runSum1 = s1
							runCount++
							continue
						}
					}
					h := radixHashInt64Pair0(prevK0, prevK1)
					partIdx := int(h >> shift)
					if runCount == 1 {
						if ((uint64(runSum0)+0x80000000)|(uint64(runSum1)+0x80000000))>>32 != 0 {
							if err := emitWide5(partIdx, h, prevK0, prevK1, runSum0, runSum1); err != nil {
								w.syncVarCursors(cursors)
								return err
							}
						} else {
							sb := partIdx >> subShift
							n := int(stageLen[sb])
							slot := sb*l1SuperBucketCap + n
							stage[slot] = radixRec4U64{
								w0: packRadixHdr(h, radixPackedI32PairFlag),
								w1: uint64(prevK0),
								w2: uint64(prevK1),
								w3: uint64(uint32(int32(runSum0))) | (uint64(uint32(int32(runSum1))) << 32),
							}
							stagePart[slot] = uint16(partIdx)
							n++
							stageLen[sb] = uint16(n)
							if n == l1SuperBucketCap {
								if err := flushSuper(sb); err != nil {
									w.syncVarCursors(cursors)
									return err
								}
							}
						}
					} else {
						c := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
						off := c.off
						if uint64(80) > uint64(c.cap-off) {
							if err := w.refillVarCursor(partIdx, c, 80, store); err != nil {
								w.syncVarCursors(cursors)
								return err
							}
							off = c.off
						}
						dst := (*[10]uint64)(unsafe.Add(c.base, uintptr(off)))
						dst[0] = packRadixHdr(h, preFlag)
						dst[1] = uint64(prevK0)
						dst[2] = uint64(prevK1)
						dst[3] = uint64(runCount)
						dst[4] = uint64(runCount)
						dst[5] = uint64(runSum0)
						dst[6] = uint64(runSum0 >> 63)
						dst[7] = uint64(runCount)
						dst[8] = uint64(runSum1)
						dst[9] = uint64(runSum1 >> 63)
						c.off = off + 80
						c.count++
					}
					prevK0 = k0
					prevK1 = k1
					runSum0 = v0
					runSum1 = v1
					runCount = 1
				}
			}
			for sb := 0; sb < l1SuperBuckets; sb++ {
				if err := flushSuper(sb); err != nil {
					w.syncVarCursors(cursors)
					return err
				}
			}
			if err := emitRun(prevK0, prevK1, runCount, runSum0, runSum1); err != nil {
				w.syncVarCursors(cursors)
				return err
			}
			w.syncVarCursors(cursors)
			return nil
		}
	}

	for blk := startRow + 1; blk < endRow; blk += 4096 {
		if blk > startRow+1 {
			if err := ctx.Err(); err != nil {
				w.syncVarCursors(cursors)
				return err
			}
		}
		blkEnd := min(blk+4096, endRow)
		if !checkLimit {
			for r := blk; r < blkEnd; r++ {
				k0 := k0s[r]
				k1 := k1s[r]
				v0 := v0s[r]
				v1 := v1s[r]
				if k0 == prevK0 && k1 == prevK1 {
					s0 := runSum0 + v0
					s1 := runSum1 + v1
					if ((s0^runSum0)&(s0^v0))|((s1^runSum1)&(s1^v1)) >= 0 {
						runSum0 = s0
						runSum1 = s1
						runCount++
						continue
					}
				}
				h := radixHashInt64Pair0(prevK0, prevK1)
				partIdx := int(h >> shift)
				c := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
				off := c.off
				if runCount == 1 {
					if uint64(40) > uint64(c.cap-off) {
						if err := w.refillVarCursor(partIdx, c, 40, store); err != nil {
							w.syncVarCursors(cursors)
							return err
						}
						off = c.off
					}
					dst := (*radixRec5U64)(unsafe.Add(c.base, uintptr(off)))
					dst.w0 = h & radixHashPayloadMask
					dst.w1 = uint64(prevK0)
					dst.w2 = uint64(prevK1)
					dst.w3 = uint64(runSum0)
					dst.w4 = uint64(runSum1)
					c.off = off + 40
					c.count++
				} else {
					if uint64(80) > uint64(c.cap-off) {
						if err := w.refillVarCursor(partIdx, c, 80, store); err != nil {
							w.syncVarCursors(cursors)
							return err
						}
						off = c.off
					}
					dst := (*[10]uint64)(unsafe.Add(c.base, uintptr(off)))
					dst[0] = packRadixHdr(h, preFlag)
					dst[1] = uint64(prevK0)
					dst[2] = uint64(prevK1)
					dst[3] = uint64(runCount)
					dst[4] = uint64(runCount)
					dst[5] = uint64(runSum0)
					dst[6] = uint64(runSum0 >> 63)
					dst[7] = uint64(runCount)
					dst[8] = uint64(runSum1)
					dst[9] = uint64(runSum1 >> 63)
					c.off = off + 80
					c.count++
				}
				prevK0 = k0
				prevK1 = k1
				runSum0 = v0
				runSum1 = v1
				runCount = 1
			}
		} else {
			for r := blk; r < blkEnd; r++ {
				k0 := k0s[r]
				k1 := k1s[r]
				v0 := v0s[r]
				v1 := v1s[r]
				if k0 == prevK0 && k1 == prevK1 {
					s0 := runSum0 + v0
					s1 := runSum1 + v1
					if ((s0^runSum0)&(s0^v0))|((s1^runSum1)&(s1^v1)) >= 0 {
						runSum0 = s0
						runSum1 = s1
						runCount++
						continue
					}
				}
				if err := emitRun(prevK0, prevK1, runCount, runSum0, runSum1); err != nil {
					w.syncVarCursors(cursors)
					return err
				}
				prevK0 = k0
				prevK1 = k1
				runSum0 = v0
				runSum1 = v1
				runCount = 1
			}
		}
	}
	if err := emitRun(prevK0, prevK1, runCount, runSum0, runSum1); err != nil {
		w.syncVarCursors(cursors)
		return err
	}
	w.syncVarCursors(cursors)
	return nil
}

func (w *radixPhase1Worker) scatterDenseInt64Pair5U64RLEFiltered(
	ctx context.Context,
	k0s, k1s, v0s, v1s []int64,
	matched []int,
	shift uint,
	partLimit int,
	preFlag byte,
	store *radixSpillStore,
) error {
	if len(matched) == 0 {
		return nil
	}
	cursors := w.initVarCursors(partLimit)
	err := w.scatterDenseInt64Pair5U64RLEFilteredWithCursors(ctx, k0s, k1s, v0s, v1s, matched, shift, partLimit, preFlag, store, cursors)
	w.syncVarCursors(cursors)
	return err
}

func (w *radixPhase1Worker) scatterDenseInt64Pair5U64RLEFilteredWithCursors(
	ctx context.Context,
	k0s, k1s, v0s, v1s []int64,
	matched []int,
	shift uint,
	partLimit int,
	preFlag byte,
	store *radixSpillStore,
	cursors []radixVarCursor,
) error {
	if len(matched) == 0 || partLimit <= 0 {
		return nil
	}
	cursorBase := unsafe.Pointer(unsafe.SliceData(cursors))
	numParts := 1 << (64 - shift)
	checkLimit := partLimit < numParts
	partMask := uint64(numParts - 1)

	emitRun := func(pk0, pk1, rCnt, rSum0, rSum1 int64) error {
		h := radixHashInt64Pair0(pk0, pk1)
		var partIdx int
		if !checkLimit {
			partIdx = int((h >> shift) & partMask)
		} else {
			partIdx = int(h >> shift)
			if partIdx >= partLimit {
				return nil
			}
		}
		c := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
		off := c.off
		if rCnt == 1 {
			if ((uint64(rSum0)+0x80000000)|(uint64(rSum1)+0x80000000))>>32 == 0 {
				if uint64(32) > uint64(c.cap-off) {
					if err := w.refillVarCursor(partIdx, c, 32, store); err != nil {
						return err
					}
					off = c.off
				}
				dst := (*radixRec4U64)(unsafe.Add(c.base, uintptr(off)))
				dst.w0 = packRadixHdr(h, radixPackedI32PairFlag)
				dst.w1 = uint64(pk0)
				dst.w2 = uint64(pk1)
				dst.w3 = uint64(uint32(int32(rSum0))) | (uint64(uint32(int32(rSum1))) << 32)
				c.off = off + 32
				c.count++
				return nil
			}
			if uint64(40) > uint64(c.cap-off) {
				if err := w.refillVarCursor(partIdx, c, 40, store); err != nil {
					return err
				}
				off = c.off
			}
			dst := (*radixRec5U64)(unsafe.Add(c.base, uintptr(off)))
			dst.w0 = h & radixHashPayloadMask
			dst.w1 = uint64(pk0)
			dst.w2 = uint64(pk1)
			dst.w3 = uint64(rSum0)
			dst.w4 = uint64(rSum1)
			c.off = off + 40
			c.count++
			return nil
		}
		if uint64(80) > uint64(c.cap-off) {
			if err := w.refillVarCursor(partIdx, c, 80, store); err != nil {
				return err
			}
			off = c.off
		}
		dst := (*[10]uint64)(unsafe.Add(c.base, uintptr(off)))
		dst[0] = packRadixHdr(h, preFlag)
		dst[1] = uint64(pk0)
		dst[2] = uint64(pk1)
		dst[3] = uint64(rCnt)
		dst[4] = uint64(rCnt)
		dst[5] = uint64(rSum0)
		dst[6] = uint64(rSum0 >> 63)
		dst[7] = uint64(rCnt)
		dst[8] = uint64(rSum1)
		dst[9] = uint64(rSum1 >> 63)
		c.off = off + 80
		c.count++
		return nil
	}

	r0 := matched[0]
	prevK0 := k0s[r0]
	prevK1 := k1s[r0]
	runSum0 := v0s[r0]
	runSum1 := v1s[r0]
	var runCount int64 = 1

	const (
		l1SuperBuckets   = 32
		l1SuperBucketCap = 256
	)
	if !checkLimit && numParts >= 256 && len(matched) >= 256 {
		subShift := (64 - shift) - 5
		const totalStage = l1SuperBuckets * l1SuperBucketCap
		if stage, ok := w.tryAcquireL1Rec4Stage(totalStage, store); ok {
			var stagePart [totalStage]uint16
			var stageLen [l1SuperBuckets]uint16
			flushSuper := func(sb int) error {
				cnt := int(stageLen[sb])
				if cnt == 0 {
					return nil
				}
				stageLen[sb] = 0
				baseOff := sb * l1SuperBucketCap
				recs := stage[baseOff : baseOff+cnt]
				parts := stagePart[baseOff : baseOff+cnt]
				for i := range recs {
					partIdx := int(parts[i])
					c := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
					off := c.off
					if uint64(32) > uint64(c.cap-off) {
						if err := w.refillVarCursor(partIdx, c, 32, store); err != nil {
							return err
						}
						off = c.off
					}
					r := recs[i]
					writeRadixRec4U64Ptr(unsafe.Add(c.base, uintptr(off)), r.w0, r.w1, r.w2, r.w3)
					c.off = off + 32
					c.count++
				}
				return nil
			}
			emitWide5 := func(partIdx int, h uint64, k0, k1, v0, v1 int64) error {
				c := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
				off := c.off
				if uint64(40) > uint64(c.cap-off) {
					if err := w.refillVarCursor(partIdx, c, 40, store); err != nil {
						return err
					}
					off = c.off
				}
				writeRadixRec5U64Ptr(unsafe.Add(c.base, uintptr(off)), h&radixHashPayloadMask, uint64(k0), uint64(k1), uint64(v0), uint64(v1))
				c.off = off + 40
				c.count++
				return nil
			}
			for blk := 1; blk < len(matched); blk += 4096 {
				if blk > 1 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				blkEnd := min(blk+4096, len(matched))
				for _, r := range matched[blk:blkEnd] {
					k0 := k0s[r]
					k1 := k1s[r]
					v0 := v0s[r]
					v1 := v1s[r]
					if k0 == prevK0 && k1 == prevK1 {
						s0 := runSum0 + v0
						s1 := runSum1 + v1
						if ((s0^runSum0)&(s0^v0))|((s1^runSum1)&(s1^v1)) >= 0 {
							runSum0 = s0
							runSum1 = s1
							runCount++
							continue
						}
					}
					h := radixHashInt64Pair0(prevK0, prevK1)
					partIdx := int(h >> shift)
					if runCount == 1 {
						if ((uint64(runSum0)+0x80000000)|(uint64(runSum1)+0x80000000))>>32 != 0 {
							if err := emitWide5(partIdx, h, prevK0, prevK1, runSum0, runSum1); err != nil {
								return err
							}
						} else {
							sb := partIdx >> subShift
							n := int(stageLen[sb])
							slot := sb*l1SuperBucketCap + n
							stage[slot] = radixRec4U64{
								w0: packRadixHdr(h, radixPackedI32PairFlag),
								w1: uint64(prevK0),
								w2: uint64(prevK1),
								w3: uint64(uint32(int32(runSum0))) | (uint64(uint32(int32(runSum1))) << 32),
							}
							stagePart[slot] = uint16(partIdx)
							n++
							stageLen[sb] = uint16(n)
							if n == l1SuperBucketCap {
								if err := flushSuper(sb); err != nil {
									return err
								}
							}
						}
					} else {
						c := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
						off := c.off
						if uint64(80) > uint64(c.cap-off) {
							if err := w.refillVarCursor(partIdx, c, 80, store); err != nil {
								return err
							}
							off = c.off
						}
						dst := (*[10]uint64)(unsafe.Add(c.base, uintptr(off)))
						dst[0] = packRadixHdr(h, preFlag)
						dst[1] = uint64(prevK0)
						dst[2] = uint64(prevK1)
						dst[3] = uint64(runCount)
						dst[4] = uint64(runCount)
						dst[5] = uint64(runSum0)
						dst[6] = uint64(runSum0 >> 63)
						dst[7] = uint64(runCount)
						dst[8] = uint64(runSum1)
						dst[9] = uint64(runSum1 >> 63)
						c.off = off + 80
						c.count++
					}
					prevK0 = k0
					prevK1 = k1
					runSum0 = v0
					runSum1 = v1
					runCount = 1
				}
			}
			for sb := 0; sb < l1SuperBuckets; sb++ {
				if err := flushSuper(sb); err != nil {
					return err
				}
			}
			if err := emitRun(prevK0, prevK1, runCount, runSum0, runSum1); err != nil {
				return err
			}
			return nil
		}
	}

	for blk := 1; blk < len(matched); blk += 4096 {
		if blk > 1 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		blkEnd := min(blk+4096, len(matched))
		for _, r := range matched[blk:blkEnd] {
			k0 := k0s[r]
			k1 := k1s[r]
			v0 := v0s[r]
			v1 := v1s[r]
			if k0 == prevK0 && k1 == prevK1 {
				s0 := runSum0 + v0
				s1 := runSum1 + v1
				if ((s0^runSum0)&(s0^v0))|((s1^runSum1)&(s1^v1)) >= 0 {
					runSum0 = s0
					runSum1 = s1
					runCount++
					continue
				}
			}
			if err := emitRun(prevK0, prevK1, runCount, runSum0, runSum1); err != nil {
				return err
			}
			prevK0 = k0
			prevK1 = k1
			runSum0 = v0
			runSum1 = v1
			runCount = 1
		}
	}
	if err := emitRun(prevK0, prevK1, runCount, runSum0, runSum1); err != nil {
		return err
	}
	return nil
}

func (w *radixPhase1Worker) flushAll(store *radixSpillStore) error {
	return w.flushAllFrom(nil, store, 0)
}

func (w *radixPhase1Worker) flushAllFrom(ctx context.Context, store *radixSpillStore, startPart int) error {
	n := len(w.bufs)
	if n == 0 {
		return nil
	}
	if startPart < 0 || startPart >= n {
		startPart = 0
	}
	// Reconcile any pre-reserved worker memory credit / batched live bytes
	// and return any cached free chunk batch before tail compaction and again
	// on return so SealForRead always sees exact resident liveMemBytes.
	w.releaseFreeChunkBatch()
	w.flushPhase1MemAccounting()
	defer func() {
		w.releaseFreeChunkBatch()
		w.flushPhase1MemAccounting()
	}()
	if w.zeroCopy {
		for i := 0; i < n; i++ {
			if ctx != nil && i&15 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			p := startPart + i
			if p >= n {
				p -= n
			}
			ch := w.bufs[p]
			if ch == nil {
				continue
			}
			cnt := w.counts[p]
			w.bufs[p] = nil
			w.counts[p] = 0
			if len(ch) == 0 || cnt <= 0 {
				releaseRadixSpillChunkShard(ch, w.workerID)
				w.releaseOversizePart(p)
				continue
			}
			// Compact sparse end-of-Phase-1 tails via AppendChunk so multiple
			// workers' tiny partial slabs coalesce into one shared partition
			// chunk instead of pinning mostly-empty slabs under 512/1024 parts.
			if len(ch) < (cap(ch)*3)/4 {
				err := store.AppendChunk(p, ch, cnt)
				releaseRadixSpillChunkShard(ch, w.workerID)
				w.releaseOversizePart(p)
				if err != nil {
					return err
				}
				continue
			}
			extra := w.takeOversizePart(p, store)
			var creditSlot *radixPhase1CreditSlot
			var pendingPtr *int64
			var creditQuantum int64
			if w.creditStore == store && w.phase1CreditQuantum > 0 {
				creditSlot = w.creditSlot
				pendingPtr = &w.phase1PendingLive
				creditQuantum = w.phase1CreditQuantum
			}
			err := store.AppendOwnedChunkTransferWithCredit(p, ch, cnt, extra, creditSlot, creditQuantum, pendingPtr)
			w.releaseOversizePart(p)
			if err != nil {
				return err
			}
		}
		return nil
	}
	for i := 0; i < n; i++ {
		if ctx != nil && i&15 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		p := startPart + i
		if p >= n {
			p -= n
		}
		if err := w.flushPart(p, store); err != nil {
			return err
		}
	}
	return nil
}

func (w *radixPhase1Worker) release() {
	w.releaseFreeChunkBatch()
	w.flushPhase1MemAccounting()
	w.creditStore = nil
	w.creditSlot = nil
	w.clearPartDictPreAgg()
	w.releaseL1StageScratch()
	w.releaseDictHashScratch()
	w.releaseDictPreAggBuffers()
	if w.selRows != nil {
		releaseRadixSelRowsSlab(w.selRows)
		w.selRows = nil
	}
	for i := 0; i < 2; i++ {
		if !w.extractSharedI64[i] {
			if w.extractVals[i] != nil {
				releaseRadixInt64Slab(w.extractVals[i])
			}
			if w.extractNull[i] != nil {
				releaseUint8Slab(w.extractNull[i])
			}
		}
		if !w.extractSharedI8[i] && w.extractValsI8[i] != nil {
			releaseRadixInt8Slab(w.extractValsI8[i])
		}
		w.extractVals[i] = nil
		w.extractNull[i] = nil
		w.extractValsI8[i] = nil
		w.extractI8HasNull[i] = false
		w.extractSharedI8[i] = false
		w.extractSharedI64[i] = false
	}
	w.partLUTs.release()
	if w.localPreAgg != nil {
		releaseRadixLocalPreAgg(w.localPreAgg)
		w.localPreAgg = nil
	}
	if w.scratch != nil {
		w.scratch.Release()
		w.scratch = nil
	}
	if w.zeroCopy && w.bufs != nil {
		for i, ch := range w.bufs {
			if ch != nil {
				w.bufs[i] = nil
				releaseRadixSpillChunkShard(ch, w.workerID)
			}
		}
	}
	if cap(w.rec5Cursors) > 0 {
		clear(w.rec5Cursors[:cap(w.rec5Cursors)])
	}
	if cap(w.varCursors) > 0 {
		clear(w.varCursors[:cap(w.varCursors)])
	}
	if w.zcMeta != nil {
		if cap(w.zcMeta.bufs) <= radixLargeMemPartitions {
			clear(w.zcMeta.bufs)
			if cap(w.rec5Cursors) > 0 && cap(w.rec5Cursors) <= radixLargeMemPartitions {
				w.zcMeta.rec5Cursors = w.rec5Cursors[:0]
			}
			if cap(w.varCursors) > 0 && cap(w.varCursors) <= radixLargeMemPartitions {
				w.zcMeta.varCursors = w.varCursors[:0]
			}
			w.rec5Cursors = nil
			w.varCursors = nil
			radixPhase1ZeroCopyPool.Put(w.zcMeta)
		}
		w.zcMeta = nil
	}
	w.rec5Cursors = nil
	w.varCursors = nil
	if w.staging != nil {
		if cap(w.staging.slab) <= radixMaxPooledStagingSlabBytes {
			for i := range w.staging.bufs {
				w.staging.bufs[i] = nil
			}
			radixPhase1StagingPool.Put(w.staging)
		}
		w.staging = nil
	}
	for i := range w.oversizeByPart {
		w.releaseOversizePart(i)
	}
	w.oversizeByPart = nil
	w.oversizeMem = nil
	w.oversizeCap = 0
	w.phase1Store = nil
	w.ctx = nil
	w.bufs = nil
	w.counts = nil
	w.flushes = nil
	w.zeroCopy = false
	w.maxSlab = 0
	w.dictReg = nil
	w.lastDictOffPtr = nil
	w.lastDictOffLen = 0
	w.lastDictArenaPtr = nil
	w.lastDictArenaLen = 0
	w.lastDictRefID = 0
}

// ---------------------------------------------------------------------------
// Phase 1 adaptive L2-resident per-worker local pre-aggregator
// ---------------------------------------------------------------------------

const (
	radixLocalPreAggBuckets           = 8192
	radixLocalPreAggMaxEntries        = 4096 // 50% load -> 32 KiB directory (L1-resident)
	radixLocalPreAggMinBuckets        = 512
	radixLocalPreAggEarlyCheck        = 256
	radixLocalPreAggBypassInit        = 65536
	radixLocalPreAggBypassMax         = 1 << 20
	radixLocalPreAggPartSkipInit      = 4
	radixLocalPreAggPartSkipMax       = 32
	radixLocalPreAggNearUniqueStrikes = 3
	radixLocalPreAggLowHitStrikes     = 4
	radixMaxPooledLocalPreAgg         = 4 << 20 // 4 MiB max local pre-agg returned to pool
)

type radixLocalEntryI64Dict struct {
	k0       int64
	code     uint32
	nullMask uint8
}

type radixLocalEntryI64I64Dict struct {
	k0       int64
	k1       int64
	code     uint32
	nullMask uint8
}

type radixLocalPreAgg struct {
	plan       *radixGroupByPlan
	sem        NullSemantics
	buckets    int
	maxEntries int
	earlyCheck int
	mask       uint64

	slotMeta []uint16 // packed (gen<<8) | h2
	slots    []uint16 // entry index (< maxEntries <= 4096)
	gen      uint8
	count    int

	// Direct-addressed 16-byte flat table for plan.useFlatI64Table()
	// (radixShapeInt64 + countStarOnly). count == 0 marks an empty slot;
	// NULL keys are tracked separately in flatNullCount.
	isFlatI64        bool
	flatI64          []radixFlatI64Slot
	flatMask         uint64
	flatNonNullCount int
	flatNullCount    uint64

	entI64        []radixEntryI64
	entPair       []radixEntryI64Pair
	entI64Dict    []radixLocalEntryI64Dict
	entI64I64Dict []radixLocalEntryI64I64Dict
	counts        []int64
	aggs          []radixAggState

	// Adaptive hit-rate bypass state
	windowRows        int
	earlyChecked      bool
	bypassLeft        int
	bypassStep        int
	partSkipLeft      int
	partSkipStep      int
	nearUniqueStrikes uint8
	lowHitStrikes     uint8
	disabled          bool
}

var (
	radixLocalPreAggPool        sync.Pool
	radixLocalPreAggFlatI64Pool sync.Pool
)

func (p *radixGroupByPlan) localPreAggBytes(buckets, maxEntries int) int64 {
	if p.useFlatI64Table() {
		return int64(buckets) * radixFlatI64SlotBytes
	}
	n := int64(buckets) * 4 // slotMeta (2B) + slots (2B)
	switch p.shape {
	case radixShapeInt64:
		n += int64(maxEntries) * radixEntryI64Bytes
	case radixShapeInt64Pair:
		n += int64(maxEntries) * radixEntryPairBytes
	case radixShapeInt64String:
		n += int64(maxEntries) * 16
	case radixShapeInt64Int64String:
		n += int64(maxEntries) * 24
	}
	if p.countStarOnly {
		n += int64(maxEntries) * 8
	} else if len(p.aggs) > 0 {
		n += int64(maxEntries) * int64(len(p.aggs)) * radixAggStateBytes
	}
	return n
}

func (lp *radixLocalPreAgg) retainedCapBytes() int64 {
	if lp == nil {
		return 0
	}
	return int64(cap(lp.slotMeta))*2 +
		int64(cap(lp.slots))*2 +
		int64(cap(lp.flatI64))*16 +
		int64(cap(lp.entI64))*int64(unsafe.Sizeof(radixEntryI64{})) +
		int64(cap(lp.entPair))*int64(unsafe.Sizeof(radixEntryI64Pair{})) +
		int64(cap(lp.entI64Dict))*int64(unsafe.Sizeof(radixLocalEntryI64Dict{})) +
		int64(cap(lp.entI64I64Dict))*int64(unsafe.Sizeof(radixLocalEntryI64I64Dict{})) +
		int64(cap(lp.counts))*8 +
		int64(cap(lp.aggs))*radixAggStateBytes
}

func chooseRadixLocalPreAggSize(plan *radixGroupByPlan, budget int64) (buckets, maxEntries int, ok bool) {
	buckets = radixLocalPreAggBuckets
	maxEntries = radixLocalPreAggMaxEntries
	if budget >= 0 {
		for buckets > radixLocalPreAggMinBuckets && plan.localPreAggBytes(buckets, maxEntries) > budget {
			buckets >>= 1
			maxEntries >>= 1
		}
		if plan.localPreAggBytes(buckets, maxEntries) > budget {
			return 0, 0, false
		}
	}
	return buckets, maxEntries, true
}

func (lp *radixLocalPreAgg) projectedCapBytesFor(plan *radixGroupByPlan, buckets, maxEntries int) int64 {
	if lp == nil {
		return 0
	}
	if plan.useFlatI64Table() {
		return int64(max(cap(lp.flatI64), buckets)) * 16
	}
	slotMetaCap := cap(lp.slotMeta)
	slotsCap := cap(lp.slots)
	if slotMetaCap < buckets || slotsCap < buckets {
		slotMetaCap = buckets
		slotsCap = buckets
	}
	entI64Cap := cap(lp.entI64)
	entPairCap := cap(lp.entPair)
	entI64DictCap := cap(lp.entI64Dict)
	entI64I64DictCap := cap(lp.entI64I64Dict)
	switch plan.shape {
	case radixShapeInt64:
		entI64Cap = max(entI64Cap, maxEntries)
	case radixShapeInt64Pair:
		entPairCap = max(entPairCap, maxEntries)
	case radixShapeInt64String:
		entI64DictCap = max(entI64DictCap, maxEntries)
	case radixShapeInt64Int64String:
		entI64I64DictCap = max(entI64I64DictCap, maxEntries)
	}
	countsCap := cap(lp.counts)
	aggsCap := cap(lp.aggs)
	if plan.countStarOnly {
		countsCap = max(countsCap, maxEntries)
	} else if len(plan.aggs) > 0 {
		aggsCap = max(aggsCap, maxEntries*len(plan.aggs))
	}
	return int64(slotMetaCap)*2 +
		int64(slotsCap)*2 +
		int64(cap(lp.flatI64))*16 +
		int64(entI64Cap)*int64(unsafe.Sizeof(radixEntryI64{})) +
		int64(entPairCap)*int64(unsafe.Sizeof(radixEntryI64Pair{})) +
		int64(entI64DictCap)*int64(unsafe.Sizeof(radixLocalEntryI64Dict{})) +
		int64(entI64I64DictCap)*int64(unsafe.Sizeof(radixLocalEntryI64I64Dict{})) +
		int64(countsCap)*8 +
		int64(aggsCap)*radixAggStateBytes
}

func acquireRadixLocalPreAgg(plan *radixGroupByPlan, sem NullSemantics, budget int64) *radixLocalPreAgg {
	buckets, maxEntries, ok := chooseRadixLocalPreAggSize(plan, budget)
	if !ok {
		return &radixLocalPreAgg{plan: plan, sem: sem, disabled: true}
	}
	useFlat := plan.useFlatI64Table()
	var lp *radixLocalPreAgg
	if useFlat {
		if v := radixLocalPreAggFlatI64Pool.Get(); v != nil {
			cand := v.(*radixLocalPreAgg)
			if budget >= 0 && cand.projectedCapBytesFor(plan, buckets, maxEntries) > budget {
				radixLocalPreAggFlatI64Pool.Put(cand)
			} else {
				lp = cand
			}
		}
		if lp == nil {
			lp = &radixLocalPreAgg{}
		}
	} else {
		if v := radixLocalPreAggPool.Get(); v != nil {
			cand := v.(*radixLocalPreAgg)
			if budget >= 0 && cand.projectedCapBytesFor(plan, buckets, maxEntries) > budget {
				radixLocalPreAggPool.Put(cand)
			} else {
				lp = cand
			}
		}
		if lp == nil {
			lp = &radixLocalPreAgg{}
		}
	}
	lp.plan = plan
	lp.sem = sem
	lp.isFlatI64 = useFlat
	lp.buckets = buckets
	lp.maxEntries = maxEntries
	lp.earlyCheck = min(radixLocalPreAggEarlyCheck, maxEntries/2)
	lp.mask = uint64(buckets - 1)
	lp.count = 0
	lp.flatNonNullCount = 0
	lp.flatNullCount = 0
	lp.windowRows = 0
	lp.earlyChecked = false
	lp.bypassLeft = 0
	lp.bypassStep = radixLocalPreAggBypassInit
	lp.partSkipLeft = 0
	lp.partSkipStep = 0
	lp.nearUniqueStrikes = 0
	lp.lowHitStrikes = 0
	lp.disabled = false

	if useFlat {
		if cap(lp.flatI64) < buckets {
			lp.flatI64 = make([]radixFlatI64Slot, buckets)
		} else {
			lp.flatI64 = lp.flatI64[:buckets]
			clear(lp.flatI64)
		}
		lp.flatMask = uint64(buckets - 1)
		return lp
	}
	lp.flatMask = 0

	if cap(lp.slotMeta) < buckets || cap(lp.slots) < buckets {
		lp.slotMeta = make([]uint16, buckets)
		lp.slots = make([]uint16, buckets)
		lp.gen = 1
	} else {
		lp.advanceEpoch(buckets)
	}

	switch plan.shape {
	case radixShapeInt64:
		if cap(lp.entI64) < maxEntries {
			lp.entI64 = make([]radixEntryI64, maxEntries)
		} else {
			lp.entI64 = lp.entI64[:maxEntries]
		}
	case radixShapeInt64Pair:
		if cap(lp.entPair) < maxEntries {
			lp.entPair = make([]radixEntryI64Pair, maxEntries)
		} else {
			lp.entPair = lp.entPair[:maxEntries]
		}
	case radixShapeInt64String:
		if cap(lp.entI64Dict) < maxEntries {
			lp.entI64Dict = make([]radixLocalEntryI64Dict, maxEntries)
		} else {
			lp.entI64Dict = lp.entI64Dict[:maxEntries]
		}
	case radixShapeInt64Int64String:
		if cap(lp.entI64I64Dict) < maxEntries {
			lp.entI64I64Dict = make([]radixLocalEntryI64I64Dict, maxEntries)
		} else {
			lp.entI64I64Dict = lp.entI64I64Dict[:maxEntries]
		}
	}

	if plan.countStarOnly {
		if cap(lp.counts) < maxEntries {
			lp.counts = make([]int64, maxEntries)
		} else {
			lp.counts = lp.counts[:maxEntries]
		}
	} else if len(plan.aggs) > 0 {
		need := maxEntries * len(plan.aggs)
		if cap(lp.aggs) < need {
			lp.aggs = make([]radixAggState, need)
		} else {
			lp.aggs = lp.aggs[:need]
		}
	}
	return lp
}

func releaseRadixLocalPreAgg(lp *radixLocalPreAgg) {
	if lp == nil {
		return
	}
	if lp.isFlatI64 {
		if cap(lp.flatI64) == 0 {
			return
		}
		if int64(cap(lp.flatI64))*radixFlatI64SlotBytes > radixMaxPooledLocalPreAgg {
			return
		}
		lp.plan = nil
		lp.count = 0
		lp.flatNonNullCount = 0
		lp.flatNullCount = 0
		lp.windowRows = 0
		radixLocalPreAggFlatI64Pool.Put(lp)
		return
	}
	if cap(lp.slotMeta) == 0 {
		return
	}
	totalCap := int64(cap(lp.slotMeta))*2 +
		int64(cap(lp.slots))*2 +
		int64(cap(lp.counts))*8 +
		int64(cap(lp.aggs))*radixAggStateBytes +
		int64(cap(lp.entI64))*radixEntryI64Bytes +
		int64(cap(lp.entPair))*radixEntryPairBytes +
		int64(cap(lp.entI64Dict))*16 +
		int64(cap(lp.entI64I64Dict))*24
	if totalCap > radixMaxPooledLocalPreAgg {
		return
	}
	lp.plan = nil
	lp.count = 0
	lp.flatNonNullCount = 0
	lp.flatNullCount = 0
	lp.windowRows = 0
	radixLocalPreAggPool.Put(lp)
}

func (lp *radixLocalPreAgg) advanceEpoch(wantBuckets int) {
	lp.gen++
	if lp.gen == 0 {
		clear(lp.slotMeta[:cap(lp.slotMeta)])
		lp.gen = 1
	}
	lp.slotMeta = lp.slotMeta[:wantBuckets]
	lp.slots = lp.slots[:wantBuckets]
}

func (lp *radixLocalPreAgg) resetWindow() {
	if lp.plan != nil && lp.plan.useFlatI64Table() {
		if lp.flatNonNullCount > 0 {
			clear(lp.flatI64)
		}
		lp.flatNonNullCount = 0
		lp.flatNullCount = 0
	} else {
		lp.advanceEpoch(lp.buckets)
	}
	lp.count = 0
	lp.windowRows = 0
	lp.earlyChecked = false
}

func (lp *radixLocalPreAgg) addFlatI64(k int64, isNull bool, delta uint64) bool {
	if isNull {
		wasEmpty := lp.flatNullCount == 0
		lp.flatNullCount += delta
		if wasEmpty {
			lp.count++
			return true
		}
		return false
	}
	tbl := lp.flatI64
	mask := lp.flatMask
	slot := fmix64(uint64(k)) & mask
	for {
		s := &tbl[slot]
		if s.count == 0 {
			s.key = k
			s.count = delta
			lp.flatNonNullCount++
			lp.count++
			return true
		}
		if s.key == k {
			s.count += delta
			return false
		}
		slot = (slot + 1) & mask
	}
}

func (lp *radixLocalPreAgg) findOrInsertI64(k int64, isNull uint8) (idx int, isNew bool) {
	h := radixHashInt64(k, isNull != 0, 0)
	curGenHi := uint16(lp.gen) << 8
	wantMeta := curGenHi | uint16(radixH2(h))
	meta := lp.slotMeta
	slots := lp.slots
	mask := lp.mask
	slot := h & mask
	for {
		m := meta[slot]
		if m&0xFF00 != curGenHi {
			break
		}
		if m == wantMeta {
			i := int(slots[slot])
			e := &lp.entI64[i]
			if e.key == k && e.isNull == isNull {
				return i, false
			}
		}
		slot = (slot + 1) & mask
	}
	idx = lp.count
	lp.count++
	lp.entI64[idx] = radixEntryI64{key: k, isNull: isNull}
	meta[slot] = wantMeta
	slots[slot] = uint16(idx)
	return idx, true
}

func (lp *radixLocalPreAgg) findOrInsertPair(k0, k1 int64, nullMask uint8) (idx int, isNew bool) {
	h := radixHashInt64Pair(k0, k1, nullMask, 0)
	curGenHi := uint16(lp.gen) << 8
	wantMeta := curGenHi | uint16(radixH2(h))
	meta := lp.slotMeta
	slots := lp.slots
	mask := lp.mask
	slot := h & mask
	for {
		m := meta[slot]
		if m&0xFF00 != curGenHi {
			break
		}
		if m == wantMeta {
			i := int(slots[slot])
			e := &lp.entPair[i]
			if e.k0 == k0 && e.k1 == k1 && e.nullMask == nullMask {
				return i, false
			}
		}
		slot = (slot + 1) & mask
	}
	idx = lp.count
	lp.count++
	lp.entPair[idx] = radixEntryI64Pair{k0: k0, k1: k1, nullMask: nullMask}
	meta[slot] = wantMeta
	slots[slot] = uint16(idx)
	return idx, true
}

func (lp *radixLocalPreAgg) findOrInsertI64Dict(k0 int64, code uint32, nullMask uint8) (idx int, isNew bool) {
	h := pairHash(k0, int64(code))
	if nullMask != 0 {
		h ^= fmix64(uint64(nullMask) * 0x517cc1b727220a95)
	}
	curGenHi := uint16(lp.gen) << 8
	wantMeta := curGenHi | uint16(radixH2(h))
	meta := lp.slotMeta
	slots := lp.slots
	mask := lp.mask
	slot := h & mask
	for {
		m := meta[slot]
		if m&0xFF00 != curGenHi {
			break
		}
		if m == wantMeta {
			i := int(slots[slot])
			e := &lp.entI64Dict[i]
			if e.k0 == k0 && e.code == code && e.nullMask == nullMask {
				return i, false
			}
		}
		slot = (slot + 1) & mask
	}
	idx = lp.count
	lp.count++
	lp.entI64Dict[idx] = radixLocalEntryI64Dict{k0: k0, code: code, nullMask: nullMask}
	meta[slot] = wantMeta
	slots[slot] = uint16(idx)
	return idx, true
}

func (lp *radixLocalPreAgg) findOrInsertI64I64Dict(k0, k1 int64, code uint32, nullMask uint8) (idx int, isNew bool) {
	hi0, lo0 := bits.Mul64(uint64(k0)^0x9e3779b97f4a7c15, uint64(k1)^0xbf58476d1ce4e5b9)
	hi1, lo1 := bits.Mul64((hi0^lo0)^0x94d049bb133111eb, uint64(code)^0xd6e8feb86659fd93)
	h := hi1 ^ lo1
	if nullMask != 0 {
		h ^= uint64(nullMask) * 0x517cc1b727220a95
	}
	curGenHi := uint16(lp.gen) << 8
	wantMeta := curGenHi | uint16(radixH2(h))
	meta := lp.slotMeta
	slots := lp.slots
	mask := lp.mask
	slot := h & mask
	for {
		m := meta[slot]
		if m&0xFF00 != curGenHi {
			break
		}
		if m == wantMeta {
			i := int(slots[slot])
			e := &lp.entI64I64Dict[i]
			if e.k0 == k0 && e.k1 == k1 && e.code == code && e.nullMask == nullMask {
				return i, false
			}
		}
		slot = (slot + 1) & mask
	}
	idx = lp.count
	lp.count++
	lp.entI64I64Dict[idx] = radixLocalEntryI64I64Dict{k0: k0, k1: k1, code: code, nullMask: nullMask}
	meta[slot] = wantMeta
	slots[slot] = uint16(idx)
	return idx, true
}

// flushCrossPart emits all buffered Int64 / Int64Pair pre-aggregated tuples
// into w.bufs and resets the local pre-agg epoch.
func (w *radixPhase1Worker) flushLocalPreAggCrossPart(
	ctx context.Context,
	store *radixSpillStore,
	shift uint,
) error {
	lp := w.localPreAgg
	if lp == nil || lp.count == 0 {
		return nil
	}
	plan := lp.plan
	packHdr := plan.packHashMask
	keyOff := plan.keyOffset
	preFlag := byte(plan.preAggBit)
	numAggs := len(plan.aggs)
	need := plan.preAggFixedBytes
	if numAggs == 0 {
		preFlag = 0
		need = plan.fixedBytes
	}
	bufs := w.bufs
	counts := w.counts

	switch plan.shape {
	case radixShapeInt64:
		if plan.useFlatI64Table() {
			if lp.flatNonNullCount > 0 {
				tbl := lp.flatI64
				rem := lp.flatNonNullCount
				for i := range tbl {
					if i&1023 == 0 {
						if err := ctx.Err(); err != nil {
							return err
						}
					}
					s := tbl[i]
					if s.count == 0 {
						continue
					}
					h := fmix64(uint64(s.key))
					partIdx := int(h >> shift)
					b := bufs[partIdx]
					n := len(b)
					if n+24 <= cap(b) {
						b = b[:n+24]
					} else {
						var err error
						b, n, err = w.reserveBufSlow(partIdx, 24, store)
						if err != nil {
							return err
						}
					}
					writeRadixRec3U64(b, n, packRadixHdr(h, preFlag), uint64(s.key), s.count)
					bufs[partIdx] = b
					counts[partIdx]++
					rem--
					if rem == 0 {
						break
					}
				}
			}
			if lp.flatNullCount > 0 {
				h := radixHashInt64(0, true, 0)
				partIdx := int(h >> shift)
				b := bufs[partIdx]
				n := len(b)
				if n+24 <= cap(b) {
					b = b[:n+24]
				} else {
					var err error
					b, n, err = w.reserveBufSlow(partIdx, 24, store)
					if err != nil {
						return err
					}
				}
				writeRadixRec3U64(b, n, packRadixHdr(h, 1|preFlag), 0, lp.flatNullCount)
				bufs[partIdx] = b
				counts[partIdx]++
			}
			lp.resetWindow()
			return nil
		}
		for i := 0; i < lp.count; i++ {
			if i&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			e := &lp.entI64[i]
			h := radixHashInt64(e.key, e.isNull != 0, 0)
			partIdx := int(h >> shift)
			b := bufs[partIdx]
			n := len(b)
			if n+need <= cap(b) {
				b = b[:n+need]
			} else {
				var err error
				b, n, err = w.reserveBufSlow(partIdx, need, store)
				if err != nil {
					return err
				}
			}
			writeRadixRecordHeader(b[n:], packHdr, uint64(e.isNull|preFlag), h)
			off := n + keyOff
			binary.LittleEndian.PutUint64(b[off:], uint64(e.key))
			off += 8
			if plan.countStarOnly {
				binary.LittleEndian.PutUint64(b[off:], uint64(lp.counts[i]))
			} else if numAggs > 0 {
				base := i * numAggs
				writePreAggStates(b[off:], plan.aggs, lp.aggs[base:base+numAggs])
			}
			bufs[partIdx] = b
			counts[partIdx]++
			if w.hasOversizePart(partIdx) {
				if err := w.flushPart(partIdx, store); err != nil {
					return err
				}
			}
		}

	case radixShapeInt64Pair:
		for i := 0; i < lp.count; i++ {
			if i&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			e := &lp.entPair[i]
			h := radixHashInt64Pair(e.k0, e.k1, e.nullMask, 0)
			partIdx := int(h >> shift)
			b := bufs[partIdx]
			n := len(b)
			if n+need <= cap(b) {
				b = b[:n+need]
			} else {
				var err error
				b, n, err = w.reserveBufSlow(partIdx, need, store)
				if err != nil {
					return err
				}
			}
			writeRadixRecordHeader(b[n:], packHdr, uint64(e.nullMask|preFlag), h)
			off := n + keyOff
			binary.LittleEndian.PutUint64(b[off:], uint64(e.k0))
			binary.LittleEndian.PutUint64(b[off+8:], uint64(e.k1))
			off += 16
			if plan.countStarOnly {
				binary.LittleEndian.PutUint64(b[off:], uint64(lp.counts[i]))
			} else if numAggs > 0 {
				base := i * numAggs
				writePreAggStates(b[off:], plan.aggs, lp.aggs[base:base+numAggs])
			}
			bufs[partIdx] = b
			counts[partIdx]++
			if w.hasOversizePart(partIdx) {
				if err := w.flushPart(partIdx, store); err != nil {
					return err
				}
			}
		}
	}
	lp.resetWindow()
	return nil
}

// flushLocalPreAggDictPart emits all buffered (Int64, DictCode) or
// (Int64, Int64, DictCode) pre-aggregated tuples for the current batch's
// string dictionary into w.bufs and resets the local pre-agg epoch.
func (w *radixPhase1Worker) flushLocalPreAggDictPart(
	ctx context.Context,
	sc *collections.ProjectedColumnSlice,
	store *radixSpillStore,
	shift uint,
	budget int64,
) error {
	lp := w.localPreAgg
	if lp == nil || lp.count == 0 {
		return nil
	}
	plan := lp.plan
	packHdr := plan.packHashMask
	keyOff := plan.keyOffset
	preFlag := byte(plan.preAggBit)
	numAggs := len(plan.aggs)
	hdrNeed := plan.preAggFixedBytes
	if numAggs == 0 {
		preFlag = 0
		hdrNeed = plan.fixedBytes
	}
	dictBytes := sc.DictBytes
	dictArena := sc.DictArena
	dictOffsets := sc.DictOffsets
	dictStrs := sc.Dict
	var dictKind uint8
	var dictLen int
	switch {
	case dictBytes != nil:
		dictKind = 0
		dictLen = len(dictBytes)
	case len(dictOffsets) > 1:
		dictKind = 1
		dictLen = len(dictOffsets) - 1
	default:
		dictKind = 2
		dictLen = len(dictStrs)
	}
	preHashes := sc.DictHashes
	hasPreHashes := len(preHashes) >= dictLen
	var (
		dHashes     []uint64
		dGen        []uint32
		dCurGen     uint32
		useDictHash bool
	)
	if hasPreHashes {
		preHashes = preHashes[:dictLen]
	} else {
		hashBudget := budget
		if hashBudget >= 0 {
			if used := lp.retainedCapBytes(); used >= hashBudget {
				hashBudget = 0
			} else {
				hashBudget -= used
			}
		}
		dHashes, dGen, dCurGen, useDictHash = w.prepareDictHashes(dictLen, hashBudget)
	}
	cursors := w.initVarCursors(len(w.bufs))
	cursorBase := unsafe.Pointer(unsafe.SliceData(cursors))
	var dictArenaBase unsafe.Pointer
	if dictKind == 1 && len(dictArena) > 0 {
		dictArenaBase = unsafe.Pointer(unsafe.SliceData(dictArena))
	}

	switch plan.shape {
	case radixShapeInt64String:
		fastCountStar := packHdr && plan.countStarOnly
		if fastCountStar && plan.supportsDictRef() {
			if refID, ok := w.tryRegisterImmutableDict(sc, dictLen); ok {
				refHashes := sc.DictHashes[:dictLen]
				refOffsets := sc.DictOffsets
				emptyCode, emptyExact := findRadixDictEmptyCode(sc)
				refBase := uint64(refID) << 32
				ents := lp.entI64Dict[:lp.count]
				cnts := lp.counts[:lp.count]
				numParts := len(cursors)
				const (
					l1SuperBuckets   = 32
					l1SuperBucketCap = 120
					totalStage       = l1SuperBuckets * l1SuperBucketCap
				)
				if numParts >= 256 && (numParts&(numParts-1)) == 0 && lp.count >= 256 {
					subShift := bits.TrailingZeros(uint(numParts)) - 5
					if stage4, stagePart, ok := w.tryAcquireL1Rec4WithParts(totalStage, store); ok {
						var stageLen [l1SuperBuckets]uint16
						flushSuper4 := func(sb int) error {
							cnt := int(stageLen[sb])
							if cnt == 0 {
								return nil
							}
							stageLen[sb] = 0
							baseOff := sb * l1SuperBucketCap
							recs := stage4[baseOff : baseOff+cnt]
							parts := stagePart[baseOff : baseOff+cnt]
							for j := range recs {
								partIdx := int(parts[j])
								c := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
								off := c.off
								r := recs[j]
								if preFlag == 0 || (r.w0>>56)&uint64(preFlag) == 0 {
									if uint64(24) > uint64(c.cap-off) {
										if err := w.refillVarCursor(partIdx, c, 24, store); err != nil {
											return err
										}
										off = c.off
									}
									writeRadixRec3U64Ptr(unsafe.Add(c.base, uintptr(off)), r.w0, r.w1, r.w2)
									c.off = off + 24
								} else {
									if uint64(32) > uint64(c.cap-off) {
										if err := w.refillVarCursor(partIdx, c, 32, store); err != nil {
											return err
										}
										off = c.off
									}
									writeRadixRec4U64Ptr(unsafe.Add(c.base, uintptr(off)), r.w0, r.w1, r.w2, r.w3)
									c.off = off + 32
								}
								c.count++
							}
							return nil
						}
						for i := range ents {
							if i&4095 == 0 {
								if err := ctx.Err(); err != nil {
									w.syncVarCursors(cursors)
									return err
								}
							}
							e := &ents[i]
							cnt := cnts[i]
							if e.nullMask&2 != 0 {
								h := radixCombineInt64StrHash(e.k0, 0, e.nullMask, 0)
								partIdx := int(h >> shift)
								c := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
								off := c.off
								if uint64(28) > uint64(c.cap-off) {
									if err := w.refillVarCursor(partIdx, c, 28, store); err != nil {
										w.syncVarCursors(cursors)
										return err
									}
									off = c.off
								}
								writeRadixVarHdr28(unsafe.Add(c.base, uintptr(off)), packRadixHdr(h, e.nullMask|preFlag), uint64(e.k0), uint64(cnt), 0)
								c.off = off + 28
								c.count++
								continue
							}
							strHash := refHashes[e.code]
							h := radixCombineInt64StrHash(e.k0, strHash, e.nullMask, 0)
							partIdx := int(h >> shift)
							refCode := refBase | uint64(e.code)
							if e.code == emptyCode || (!emptyExact && strHash == radixEmptyStrHash && refOffsets[e.code] == refOffsets[e.code+1]) {
								refCode = radixDictRefEmptyPacked
							}
							sb := partIdx >> subShift
							n := int(stageLen[sb])
							slot := sb*l1SuperBucketCap + n
							if cnt == 1 || preFlag == 0 {
								stage4[slot] = radixRec4U64{
									w0: packRadixHdr(h, e.nullMask|radixDictRefFlag),
									w1: uint64(e.k0),
									w2: refCode,
								}
							} else {
								stage4[slot] = radixRec4U64{
									w0: packRadixHdr(h, e.nullMask|preFlag|radixDictRefFlag),
									w1: uint64(e.k0),
									w2: uint64(cnt),
									w3: refCode,
								}
							}
							stagePart[slot] = uint16(partIdx)
							n++
							stageLen[sb] = uint16(n)
							if n == l1SuperBucketCap {
								if err := flushSuper4(sb); err != nil {
									w.syncVarCursors(cursors)
									return err
								}
							}
						}
						for sb := 0; sb < l1SuperBuckets; sb++ {
							if err := flushSuper4(sb); err != nil {
								w.syncVarCursors(cursors)
								return err
							}
						}
						break
					}
				}
				for i := range ents {
					if i&4095 == 0 {
						if err := ctx.Err(); err != nil {
							w.syncVarCursors(cursors)
							return err
						}
					}
					e := &ents[i]
					cnt := cnts[i]
					if e.nullMask&2 != 0 {
						h := radixCombineInt64StrHash(e.k0, 0, e.nullMask, 0)
						partIdx := int(h >> shift)
						c := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
						off := c.off
						if uint64(28) > uint64(c.cap-off) {
							if err := w.refillVarCursor(partIdx, c, 28, store); err != nil {
								w.syncVarCursors(cursors)
								return err
							}
							off = c.off
						}
						writeRadixVarHdr28(unsafe.Add(c.base, uintptr(off)), packRadixHdr(h, e.nullMask|preFlag), uint64(e.k0), uint64(cnt), 0)
						c.off = off + 28
						c.count++
						continue
					}
					strHash := refHashes[e.code]
					h := radixCombineInt64StrHash(e.k0, strHash, e.nullMask, 0)
					partIdx := int(h >> shift)
					refCode := refBase | uint64(e.code)
					if e.code == emptyCode || (!emptyExact && strHash == radixEmptyStrHash && refOffsets[e.code] == refOffsets[e.code+1]) {
						refCode = radixDictRefEmptyPacked
					}
					c := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
					off := c.off
					if cnt == 1 || preFlag == 0 {
						if uint64(24) > uint64(c.cap-off) {
							if err := w.refillVarCursor(partIdx, c, 24, store); err != nil {
								w.syncVarCursors(cursors)
								return err
							}
							off = c.off
						}
						writeRadixRec3U64Ptr(unsafe.Add(c.base, uintptr(off)), packRadixHdr(h, e.nullMask|radixDictRefFlag), uint64(e.k0), refCode)
						c.off = off + 24
					} else {
						if uint64(32) > uint64(c.cap-off) {
							if err := w.refillVarCursor(partIdx, c, 32, store); err != nil {
								w.syncVarCursors(cursors)
								return err
							}
							off = c.off
						}
						writeRadixRec4U64Ptr(unsafe.Add(c.base, uintptr(off)), packRadixHdr(h, e.nullMask|preFlag|radixDictRefFlag), uint64(e.k0), uint64(cnt), refCode)
						c.off = off + 32
					}
					c.count++
				}
				break
			}
		}
		for i := 0; i < lp.count; i++ {
			if i&4095 == 0 {
				if err := ctx.Err(); err != nil {
					w.syncVarCursors(cursors)
					return err
				}
			}
			e := &lp.entI64Dict[i]
			var sb []byte
			var ss string
			var useStr bool
			var strLen int
			var srcPtr unsafe.Pointer
			var h uint64
			if e.nullMask&2 != 0 {
				h = radixCombineInt64StrHash(e.k0, 0, e.nullMask, 0)
			} else {
				var strHash uint64
				switch dictKind {
				case 0:
					sb = dictBytes[e.code]
					strLen = len(sb)
					if strLen > 0 {
						srcPtr = unsafe.Pointer(unsafe.SliceData(sb))
					}
				case 1:
					sStart := dictOffsets[e.code]
					sEnd := dictOffsets[e.code+1]
					strLen = int(sEnd - sStart)
					if strLen > 0 {
						srcPtr = unsafe.Add(dictArenaBase, uintptr(sStart))
					}
					if !hasPreHashes {
						sb = dictArena[sStart:sEnd]
					}
				default:
					ss = dictStrs[e.code]
					useStr = true
					strLen = len(ss)
					if strLen > 0 {
						srcPtr = unsafe.Pointer(unsafe.StringData(ss))
					}
				}
				if hasPreHashes {
					strHash = preHashes[e.code]
				} else if strLen == 0 {
					strHash = radixEmptyStrHash
				} else if useDictHash && dGen[e.code] == dCurGen {
					strHash = dHashes[e.code]
				} else {
					if useStr {
						strHash = xxh3.HashString(ss)
					} else {
						strHash = xxh3.Hash(sb)
					}
					if useDictHash {
						dHashes[e.code] = strHash
						dGen[e.code] = dCurGen
					}
				}
				h = radixCombineInt64StrHash(e.k0, strHash, e.nullMask, 0)
			}
			partIdx := int(h >> shift)
			need := hdrNeed + strLen
			c := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
			off := c.off
			if uint64(need) > uint64(c.cap-off) {
				if err := w.refillVarCursor(partIdx, c, need, store); err != nil {
					w.syncVarCursors(cursors)
					return err
				}
				off = c.off
			}
			p := unsafe.Add(c.base, uintptr(off))
			if fastCountStar {
				writeRadixVarHdr28(p, packRadixHdr(h, e.nullMask|preFlag), uint64(e.k0), uint64(lp.counts[i]), uint32(strLen))
				if strLen > 0 {
					copyShortPtr(unsafe.Add(p, 28), srcPtr, strLen)
				}
			} else {
				dst := unsafe.Slice((*byte)(p), need)
				writeRadixRecordHeader(dst, packHdr, uint64(e.nullMask|preFlag), h)
				doff := keyOff
				binary.LittleEndian.PutUint64(dst[doff:], uint64(e.k0))
				doff += 8
				if plan.countStarOnly {
					binary.LittleEndian.PutUint64(dst[doff:], uint64(lp.counts[i]))
					doff += 8
				} else if numAggs > 0 {
					base := i * numAggs
					doff += writePreAggStates(dst[doff:], plan.aggs, lp.aggs[base:base+numAggs])
				}
				binary.LittleEndian.PutUint32(dst[doff:], uint32(strLen))
				doff += 4
				if strLen > 0 {
					copyShortPtr(unsafe.Add(p, uintptr(doff)), srcPtr, strLen)
				}
			}
			c.off = off + uint32(need)
			c.count++
			if w.hasOversizePart(partIdx) {
				if err := w.flushOversizeVarCursor(partIdx, c, store); err != nil {
					w.syncVarCursors(cursors)
					return err
				}
			}
		}

	case radixShapeInt64Int64String:
		fastCountStar := packHdr && plan.countStarOnly
		if fastCountStar && plan.supportsDictRef() {
			if refID, ok := w.tryRegisterImmutableDict(sc, dictLen); ok {
				refHashes := sc.DictHashes[:dictLen]
				refOffsets := sc.DictOffsets
				emptyCode, emptyExact := findRadixDictEmptyCode(sc)
				refBase := uint64(refID) << 32
				ents := lp.entI64I64Dict[:lp.count]
				cnts := lp.counts[:lp.count]
				numParts := len(cursors)
				const (
					l1SuperBuckets   = 32
					l1SuperBucketCap = 120
					totalStage       = l1SuperBuckets * l1SuperBucketCap
				)
				if numParts >= 256 && (numParts&(numParts-1)) == 0 && lp.count >= 256 {
					subShift := bits.TrailingZeros(uint(numParts)) - 5
					if stage5, stagePart, ok := w.tryAcquireL1Rec5WithParts(totalStage, store); ok {
						var stageLen [l1SuperBuckets]uint16
						flushSuper5 := func(sb int) error {
							cnt := int(stageLen[sb])
							if cnt == 0 {
								return nil
							}
							stageLen[sb] = 0
							baseOff := sb * l1SuperBucketCap
							recs := stage5[baseOff : baseOff+cnt]
							parts := stagePart[baseOff : baseOff+cnt]
							for j := range recs {
								partIdx := int(parts[j])
								c := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
								off := c.off
								r := recs[j]
								if preFlag == 0 || (r.w0>>56)&uint64(preFlag) == 0 {
									if uint64(32) > uint64(c.cap-off) {
										if err := w.refillVarCursor(partIdx, c, 32, store); err != nil {
											return err
										}
										off = c.off
									}
									writeRadixRec4U64Ptr(unsafe.Add(c.base, uintptr(off)), r.w0, r.w1, r.w2, r.w3)
									c.off = off + 32
								} else {
									if uint64(40) > uint64(c.cap-off) {
										if err := w.refillVarCursor(partIdx, c, 40, store); err != nil {
											return err
										}
										off = c.off
									}
									writeRadixRec5U64Ptr(unsafe.Add(c.base, uintptr(off)), r.w0, r.w1, r.w2, r.w3, r.w4)
									c.off = off + 40
								}
								c.count++
							}
							return nil
						}
						for i := range ents {
							if i&4095 == 0 {
								if err := ctx.Err(); err != nil {
									w.syncVarCursors(cursors)
									return err
								}
							}
							e := &ents[i]
							cnt := cnts[i]
							if e.nullMask&4 != 0 {
								h := radixCombineInt64Int64StrHash(e.k0, e.k1, 0, e.nullMask, 0)
								partIdx := int(h >> shift)
								c := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
								off := c.off
								if uint64(36) > uint64(c.cap-off) {
									if err := w.refillVarCursor(partIdx, c, 36, store); err != nil {
										w.syncVarCursors(cursors)
										return err
									}
									off = c.off
								}
								writeRadixVarHdr36(unsafe.Add(c.base, uintptr(off)), packRadixHdr(h, e.nullMask|preFlag), uint64(e.k0), uint64(e.k1), uint64(cnt), 0)
								c.off = off + 36
								c.count++
								continue
							}
							strHash := refHashes[e.code]
							h := radixCombineInt64Int64StrHash(e.k0, e.k1, strHash, e.nullMask, 0)
							partIdx := int(h >> shift)
							refCode := refBase | uint64(e.code)
							if e.code == emptyCode || (!emptyExact && strHash == radixEmptyStrHash && refOffsets[e.code] == refOffsets[e.code+1]) {
								refCode = radixDictRefEmptyPacked
							}
							sb := partIdx >> subShift
							n := int(stageLen[sb])
							slot := sb*l1SuperBucketCap + n
							if cnt == 1 || preFlag == 0 {
								stage5[slot] = radixRec5U64{
									w0: packRadixHdr(h, e.nullMask|radixDictRefFlag),
									w1: uint64(e.k0),
									w2: uint64(e.k1),
									w3: refCode,
								}
							} else {
								stage5[slot] = radixRec5U64{
									w0: packRadixHdr(h, e.nullMask|preFlag|radixDictRefFlag),
									w1: uint64(e.k0),
									w2: uint64(e.k1),
									w3: uint64(cnt),
									w4: refCode,
								}
							}
							stagePart[slot] = uint16(partIdx)
							n++
							stageLen[sb] = uint16(n)
							if n == l1SuperBucketCap {
								if err := flushSuper5(sb); err != nil {
									w.syncVarCursors(cursors)
									return err
								}
							}
						}
						for sb := 0; sb < l1SuperBuckets; sb++ {
							if err := flushSuper5(sb); err != nil {
								w.syncVarCursors(cursors)
								return err
							}
						}
						break
					}
				}
				for i := range ents {
					if i&4095 == 0 {
						if err := ctx.Err(); err != nil {
							w.syncVarCursors(cursors)
							return err
						}
					}
					e := &ents[i]
					cnt := cnts[i]
					if e.nullMask&4 != 0 {
						h := radixCombineInt64Int64StrHash(e.k0, e.k1, 0, e.nullMask, 0)
						partIdx := int(h >> shift)
						c := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
						off := c.off
						if uint64(36) > uint64(c.cap-off) {
							if err := w.refillVarCursor(partIdx, c, 36, store); err != nil {
								w.syncVarCursors(cursors)
								return err
							}
							off = c.off
						}
						writeRadixVarHdr36(unsafe.Add(c.base, uintptr(off)), packRadixHdr(h, e.nullMask|preFlag), uint64(e.k0), uint64(e.k1), uint64(cnt), 0)
						c.off = off + 36
						c.count++
						continue
					}
					strHash := refHashes[e.code]
					h := radixCombineInt64Int64StrHash(e.k0, e.k1, strHash, e.nullMask, 0)
					partIdx := int(h >> shift)
					refCode := refBase | uint64(e.code)
					if e.code == emptyCode || (!emptyExact && strHash == radixEmptyStrHash && refOffsets[e.code] == refOffsets[e.code+1]) {
						refCode = radixDictRefEmptyPacked
					}
					c := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
					off := c.off
					if cnt == 1 || preFlag == 0 {
						if uint64(32) > uint64(c.cap-off) {
							if err := w.refillVarCursor(partIdx, c, 32, store); err != nil {
								w.syncVarCursors(cursors)
								return err
							}
							off = c.off
						}
						writeRadixRec4U64Ptr(unsafe.Add(c.base, uintptr(off)), packRadixHdr(h, e.nullMask|radixDictRefFlag), uint64(e.k0), uint64(e.k1), refCode)
						c.off = off + 32
					} else {
						if uint64(40) > uint64(c.cap-off) {
							if err := w.refillVarCursor(partIdx, c, 40, store); err != nil {
								w.syncVarCursors(cursors)
								return err
							}
							off = c.off
						}
						writeRadixRec5U64Ptr(unsafe.Add(c.base, uintptr(off)), packRadixHdr(h, e.nullMask|preFlag|radixDictRefFlag), uint64(e.k0), uint64(e.k1), uint64(cnt), refCode)
						c.off = off + 40
					}
					c.count++
				}
				break
			}
		}
		for i := 0; i < lp.count; i++ {
			if i&4095 == 0 {
				if err := ctx.Err(); err != nil {
					w.syncVarCursors(cursors)
					return err
				}
			}
			e := &lp.entI64I64Dict[i]
			var sb []byte
			var ss string
			var useStr bool
			var strLen int
			var srcPtr unsafe.Pointer
			var h uint64
			if e.nullMask&4 != 0 {
				h = radixCombineInt64Int64StrHash(e.k0, e.k1, 0, e.nullMask, 0)
			} else {
				var strHash uint64
				switch dictKind {
				case 0:
					sb = dictBytes[e.code]
					strLen = len(sb)
					if strLen > 0 {
						srcPtr = unsafe.Pointer(unsafe.SliceData(sb))
					}
				case 1:
					sStart := dictOffsets[e.code]
					sEnd := dictOffsets[e.code+1]
					strLen = int(sEnd - sStart)
					if strLen > 0 {
						srcPtr = unsafe.Add(dictArenaBase, uintptr(sStart))
					}
					if !hasPreHashes {
						sb = dictArena[sStart:sEnd]
					}
				default:
					ss = dictStrs[e.code]
					useStr = true
					strLen = len(ss)
					if strLen > 0 {
						srcPtr = unsafe.Pointer(unsafe.StringData(ss))
					}
				}
				if hasPreHashes {
					strHash = preHashes[e.code]
				} else if strLen == 0 {
					strHash = radixEmptyStrHash
				} else if useDictHash && dGen[e.code] == dCurGen {
					strHash = dHashes[e.code]
				} else {
					if useStr {
						strHash = xxh3.HashString(ss)
					} else {
						strHash = xxh3.Hash(sb)
					}
					if useDictHash {
						dHashes[e.code] = strHash
						dGen[e.code] = dCurGen
					}
				}
				h = radixCombineInt64Int64StrHash(e.k0, e.k1, strHash, e.nullMask, 0)
			}
			partIdx := int(h >> shift)
			need := hdrNeed + strLen
			c := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
			off := c.off
			if uint64(need) > uint64(c.cap-off) {
				if err := w.refillVarCursor(partIdx, c, need, store); err != nil {
					w.syncVarCursors(cursors)
					return err
				}
				off = c.off
			}
			p := unsafe.Add(c.base, uintptr(off))
			if fastCountStar {
				writeRadixVarHdr36(p, packRadixHdr(h, e.nullMask|preFlag), uint64(e.k0), uint64(e.k1), uint64(lp.counts[i]), uint32(strLen))
				if strLen > 0 {
					copyShortPtr(unsafe.Add(p, 36), srcPtr, strLen)
				}
			} else {
				dst := unsafe.Slice((*byte)(p), need)
				writeRadixRecordHeader(dst, packHdr, uint64(e.nullMask|preFlag), h)
				doff := keyOff
				binary.LittleEndian.PutUint64(dst[doff:], uint64(e.k0))
				binary.LittleEndian.PutUint64(dst[doff+8:], uint64(e.k1))
				doff += 16
				if plan.countStarOnly {
					binary.LittleEndian.PutUint64(dst[doff:], uint64(lp.counts[i]))
					doff += 8
				} else if numAggs > 0 {
					base := i * numAggs
					doff += writePreAggStates(dst[doff:], plan.aggs, lp.aggs[base:base+numAggs])
				}
				binary.LittleEndian.PutUint32(dst[doff:], uint32(strLen))
				doff += 4
				if strLen > 0 {
					copyShortPtr(unsafe.Add(p, uintptr(doff)), srcPtr, strLen)
				}
			}
			c.off = off + uint32(need)
			c.count++
			if w.hasOversizePart(partIdx) {
				if err := w.flushOversizeVarCursor(partIdx, c, store); err != nil {
					w.syncVarCursors(cursors)
					return err
				}
			}
		}
	}
	w.syncVarCursors(cursors)
	lp.resetWindow()
	return nil
}

// ---------------------------------------------------------------------------
// Phase 2 compact zero-pointer typed open-addressed hash table
// ---------------------------------------------------------------------------

type radixEntryI64 struct {
	key    int64
	isNull uint8
}

type radixEntryI64Pair struct {
	k0       int64
	k1       int64
	nullMask uint8
}

type radixEntryStr struct {
	off       uint64
	length    uint32
	h3        uint16 // extra 16-bit hash fingerprint (bits 24..39 of h) in former padding bytes; sizeof stays 16
	isNull    uint8
	isDictRef uint8
}

type radixEntryI64Str struct {
	k0        int64
	off       uint64
	length    uint32
	nullMask  uint8
	isDictRef uint8
}

type radixEntryI64I64Str struct {
	k0        int64
	k1        int64
	off       uint64
	length    uint32
	nullMask  uint8
	isDictRef uint8
}

// radixAggState is a 24-byte pointer-free accumulator supporting exact 128-bit
// int64 sums, float64 sums/avgs, counts, and int64/float64 min/max.
type radixAggState struct {
	count int64
	i64   int64 // int64 sumLo, or int64 min/max, or math.Float64bits(f64)
	hi    int64 // int64 sumHi (for exact 128-bit int64 SUM/AVG)
}

// radixFlatI64Slot is a 16-byte direct-addressed hash table slot for
// radixShapeInt64 + countStarOnly. count == 0 marks an empty slot (valid groups
// always have count >= 1); NULL keys are tracked separately in flatNullCount.
type radixFlatI64Slot struct {
	key   int64
	count uint64
}

const (
	radixBucketBytes          = 6 // 2 bytes slotMeta (epoch<<8 | h2) + 4 bytes slots (entryIdx)
	radixFlatI64SlotBytes     = 16
	radixAggStateBytes        = 24
	radixEntryI64Bytes        = 16
	radixEntryPairBytes       = 24
	radixEntryStrBytes        = 16
	radixEntryI64StrBytes     = 24
	radixEntryPairStrBytes    = 32
	radixMaxInitBuckets       = 1 << 22  // 4M buckets (24 MiB) max uncapped pre-size
	radixMaxPreSizeEntries    = 262144   // cap eager entry/agg slice pre-size
	radixMaxPreSizeArenaBytes = 16 << 20 // 16 MiB cap for eager string arena pre-size
)

func (p *radixGroupByPlan) useFlatI64Table() bool {
	return p != nil && p.shape == radixShapeInt64 && p.countStarOnly && p.packHashMask && p.keyOffset == 8 && p.fixedBytes == 16
}

func radixGrowAt(buckets int) int {
	return (buckets * 6) / 10
}

func radixH2(h uint64) uint8 {
	// Bits 40..47 are disjoint from both the top partition-selection bits
	// (up to top 10 bits for <= 1024 partitions) and the low bucket-index bits
	// (up to bottom 32 bits), preserving all 8 bits of H2 entropy per partition.
	return uint8(h >> 40)
}

func radixH3(h uint64) uint16 {
	// Bits 24..39 provide an additional 16-bit fingerprint stored in
	// radixEntryStr's existing 2-byte tail padding (0 extra bytes), rejecting
	// 99.998% of 8-bit H2 false positives before resolving dictRefs or calling
	// bytes.Equal.
	return uint16(h >> 24)
}

type radixPartTable struct {
	plan             *radixGroupByPlan
	seed             uint64
	semantics        NullSemantics
	exactSumStr      bool
	budgetBytes      int64
	slotMeta         []uint16           // packed (epoch<<8) | h2; 32 slots per 64B cache line
	slots            []uint32           // entry index into ent* / counts / aggs
	flatI64          []radixFlatI64Slot // direct-addressed 16B slots for radixShapeInt64 + countStarOnly
	flatNonNullCount int                // occupied non-null slots in flatI64
	flatNullCount    uint64             // COUNT(*) for NULL key when using flatI64 (0 = absent)
	gen              uint8              // active epoch in [1, 255]; 0 triggers full-cap clear
	count            int
	growAt           int
	growCount        int64
	allSingleRow     bool  // true while every group in this partition has COUNT(*) == 1
	maxCountStar     int64 // upper bound on COUNT(*) in countStarOnly mode (0 if untracked)
	zeroCopyChunks   bool  // true when string offsets point directly into chunkRefs (unspilled partition)
	chunkRefs        [][]byte
	dictRefs         []radixDictRef // query-scoped immutable dict registry snapshot (never retained in pool)
	entI64           []radixEntryI64
	entPair          []radixEntryI64Pair
	entStr           []radixEntryStr
	entI64Str        []radixEntryI64Str
	entI64I64Str     []radixEntryI64I64Str
	strArena         []byte
	counts           []int64
	aggs             []radixAggState
	valBufScratch    []uint64
	aggStateScratch  []radixAggState
	wordsScratch     []uint64
	sharedBudget     *radixPhase2Collector
	sharedReserved   int64
}

func (t *radixPartTable) ensureSharedBudget(targetBytes int64) error {
	if t == nil || t.sharedBudget == nil || t.sharedBudget.maxMem <= 0 || targetBytes <= t.sharedReserved {
		return nil
	}
	delta := targetBytes - t.sharedReserved
	if t.sharedReserved == 0 {
		if !t.sharedBudget.tryReserveActiveMemHeld(delta) {
			return radixSharedBudgetDeniedError{needBytes: targetBytes}
		}
	} else {
		if !t.sharedBudget.tryReserveActiveMem(delta) {
			return radixSharedBudgetDeniedError{needBytes: targetBytes}
		}
	}
	t.sharedReserved = targetBytes
	return nil
}

func (t *radixPartTable) shrinkSharedBudget(curBytes int64) {
	if t == nil || t.sharedBudget == nil || t.sharedBudget.maxMem <= 0 {
		return
	}
	if curBytes < 0 {
		curBytes = 0
	}
	if curBytes >= t.sharedReserved {
		return
	}
	if curBytes == 0 {
		t.sharedBudget.releaseHeldHTMem(t.sharedReserved)
		t.sharedReserved = 0
		return
	}
	t.sharedBudget.releaseActiveMem(t.sharedReserved - curBytes)
	t.sharedReserved = curBytes
}

func (t *radixPartTable) releaseSharedBudget() {
	if t == nil || t.sharedBudget == nil {
		return
	}
	if t.sharedReserved > 0 {
		t.sharedBudget.releaseHeldHTMem(t.sharedReserved)
		t.sharedReserved = 0
	}
	t.sharedBudget = nil
}

func (t *radixPartTable) entryStrBytes(off uint64, length uint32, isDictRef uint8) []byte {
	if isDictRef != 0 {
		return resolveRadixDictRef(t.dictRefs, off)
	}
	if length == 0 {
		return nil
	}
	if t.zeroCopyChunks {
		ch := t.chunkRefs[off>>32]
		so := off & 0xFFFFFFFF
		return ch[so : so+uint64(length)]
	}
	return t.strArena[off : off+uint64(length)]
}

func (p *radixGroupByPlan) entryBytesEstimate() int64 {
	if p.useFlatI64Table() {
		// 16-byte direct-addressed slots at ~60% load (~27 B/entry).
		return 28
	}
	var kb int64
	switch p.shape {
	case radixShapeInt64:
		kb = radixEntryI64Bytes
	case radixShapeInt64Pair:
		kb = radixEntryPairBytes
	case radixShapeString:
		kb = radixEntryStrBytes + 24
	case radixShapeInt64String:
		kb = radixEntryI64StrBytes + 16
	case radixShapeInt64Int64String:
		kb = radixEntryPairStrBytes + 16
	}
	var ab int64
	if p.countStarOnly {
		ab = 8
	} else {
		ab = int64(len(p.aggs)) * radixAggStateBytes
	}
	// Include ~2x bucket array overhead (16 bytes per entry).
	return kb + ab + 16
}

func (p *radixGroupByPlan) entryStructBytes() int64 {
	switch p.shape {
	case radixShapeInt64:
		return radixEntryI64Bytes
	case radixShapeInt64Pair:
		return radixEntryPairBytes
	case radixShapeString:
		return radixEntryStrBytes
	case radixShapeInt64String:
		return radixEntryI64StrBytes
	default:
		return radixEntryPairStrBytes
	}
}

func (p *radixGroupByPlan) estimateStrBytes(estRows, estTotalBytes int64) int64 {
	if !p.hasStrKey || estRows <= 0 {
		return 0
	}
	if estTotalBytes > 0 {
		minFixed := int64(p.fixedBytes)
		if p.supportsLocalPreAgg && p.preAggFixedBytes > 0 && int64(p.preAggFixedBytes) < minFixed {
			minFixed = int64(p.preAggFixedBytes)
		}
		if est := estTotalBytes - estRows*minFixed; est > 0 {
			return est
		}
		return 0
	}
	return estRows * 24
}

func (t *radixPartTable) preSizeSlices(initBuckets int, estRows, estTotalBytes, budgetBytes int64) {
	t.preSizeSlicesMode(initBuckets, estRows, estTotalBytes, budgetBytes, false)
}

func (t *radixPartTable) preSizeSlicesMode(initBuckets int, estRows, estTotalBytes, budgetBytes int64, exactPreSize bool) {
	plan := t.plan
	if plan == nil {
		return
	}
	var maxExtra int64 = math.MaxInt64
	hasCap := budgetBytes > 0
	if budgetBytes > 0 {
		// On normal partitions, cap eager pre-sizing at half of budgetBytes so
		// skewed/repeating partitions never trigger false recursive splits.
		// On verified L2 sub-partitions (exactPreSize), worstCasePhase2TableBytes
		// has already proven estRows fits within budgetBytes, so pre-size up to
		// the full budget to eliminate dynamic slice doubling during consumeChunk.
		preLimit := budgetBytes / 2
		if exactPreSize {
			preLimit = budgetBytes
		}
		cur := t.memBytes()
		if cur >= preLimit {
			return
		}
		maxExtra = preLimit - cur
	}
	if t.sharedBudget != nil && t.sharedBudget.maxMem > 0 {
		hasCap = true
		rem := t.sharedReserved - t.memBytes()
		if rem <= 0 {
			return
		}
		if rem < maxExtra {
			maxExtra = rem
		}
	}

	var initEnt int
	if exactPreSize {
		if estRows > 0 {
			// Match worstCasePhase2TableBytes's entCap = max(64, rows+rows/8) so
			// verified L2 sub-tables never trigger mid-chunk slice doubling under
			// their exact pre-reserved budget.
			initEnt = max(64, int(estRows+estRows/8))
		}
	} else {
		initEnt = min(radixGrowAt(initBuckets), radixMaxPreSizeEntries)
		if estRows > 0 && int64(initEnt) > estRows {
			initEnt = int(estRows)
		}
	}
	if initEnt >= 32 {
		perEnt := plan.entryStructBytes()
		var aggPerEnt int64
		if plan.countStarOnly {
			aggPerEnt = 8
		} else if len(plan.aggs) > 0 {
			aggPerEnt = int64(len(plan.aggs)) * radixAggStateBytes
		}
		var curEntCap int
		switch plan.shape {
		case radixShapeInt64:
			curEntCap = cap(t.entI64)
		case radixShapeInt64Pair:
			curEntCap = cap(t.entPair)
		case radixShapeString:
			curEntCap = cap(t.entStr)
		case radixShapeInt64String:
			curEntCap = cap(t.entI64Str)
		case radixShapeInt64Int64String:
			curEntCap = cap(t.entI64I64Str)
		}
		needEnt := curEntCap < initEnt
		needCounts := plan.countStarOnly && cap(t.counts) < initEnt
		needAggs := !plan.countStarOnly && len(plan.aggs) > 0 && cap(t.aggs) < initEnt*len(plan.aggs)

		if needEnt || needCounts || needAggs {
			var unitBytes int64
			if needEnt {
				unitBytes += perEnt
			}
			if needCounts || needAggs {
				unitBytes += aggPerEnt
			}
			targetEnt := initEnt
			if hasCap && unitBytes > 0 {
				var curHeld int64
				if needEnt {
					curHeld += int64(curEntCap) * perEnt
				}
				if needCounts {
					curHeld += int64(cap(t.counts)) * 8
				} else if needAggs {
					curHeld += int64(cap(t.aggs)) * radixAggStateBytes
				}
				if maxEnt := int((maxExtra + curHeld) / unitBytes); maxEnt < targetEnt {
					targetEnt = maxEnt
				}
			}
			if targetEnt >= 32 {
				if needEnt && curEntCap < targetEnt {
					entCap := targetEnt
					if hasCap {
						if maxAllowed := curEntCap + int(maxExtra/perEnt); entCap > maxAllowed {
							entCap = maxAllowed
						}
					}
					if entCap >= 32 && entCap > curEntCap {
						delta := int64(entCap-curEntCap) * perEnt
						switch plan.shape {
						case radixShapeInt64:
							t.entI64 = nil
							t.entI64 = make([]radixEntryI64, 0, entCap)
						case radixShapeInt64Pair:
							t.entPair = nil
							t.entPair = make([]radixEntryI64Pair, 0, entCap)
						case radixShapeString:
							t.entStr = nil
							t.entStr = make([]radixEntryStr, 0, entCap)
						case radixShapeInt64String:
							t.entI64Str = nil
							t.entI64Str = make([]radixEntryI64Str, 0, entCap)
						case radixShapeInt64Int64String:
							t.entI64I64Str = nil
							t.entI64I64Str = make([]radixEntryI64I64Str, 0, entCap)
						}
						if hasCap {
							maxExtra -= delta
						}
					}
				}
				if needCounts && cap(t.counts) < targetEnt && maxExtra > 0 {
					cntCap := targetEnt
					if hasCap {
						if maxAllowed := cap(t.counts) + int(maxExtra/8); cntCap > maxAllowed {
							cntCap = maxAllowed
						}
					}
					if cntCap >= 32 && cntCap > cap(t.counts) {
						delta := int64(cntCap-cap(t.counts)) * 8
						t.counts = nil
						t.counts = make([]int64, 0, cntCap)
						if hasCap {
							maxExtra -= delta
						}
					}
				} else if needAggs && cap(t.aggs) < targetEnt*len(plan.aggs) && maxExtra > 0 {
					nAggs := len(plan.aggs)
					wantAggs := targetEnt * nAggs
					if hasCap {
						if maxAllowed := cap(t.aggs) + int(maxExtra/radixAggStateBytes); wantAggs > maxAllowed {
							wantAggs = (maxAllowed / nAggs) * nAggs
						}
					}
					if wantAggs >= 32*nAggs && wantAggs > cap(t.aggs) {
						delta := int64(wantAggs-cap(t.aggs)) * radixAggStateBytes
						t.aggs = nil
						t.aggs = make([]radixAggState, 0, wantAggs)
						if hasCap {
							maxExtra -= delta
						}
					}
				}
			}
		}
	}

	if plan.hasStrKey && !t.zeroCopyChunks && maxExtra > 0 {
		wantArena := plan.estimateStrBytes(estRows, estTotalBytes)
		if wantArena > radixMaxPreSizeArenaBytes {
			wantArena = radixMaxPreSizeArenaBytes
		}
		if hasCap {
			avail := maxExtra + int64(cap(t.strArena))
			if wantArena > avail {
				if exactPreSize {
					wantArena = avail
				} else {
					// Under a tight budget where the estimated string payload
					// already exceeds the half-budget pre-size cap, skip eager
					// half-sized pre-allocation so small leading strings do not
					// hold a large arena that must be copied when a wide string
					// arrives.
					wantArena = 0
				}
			}
		}
		if wantArena >= 4096 && int(wantArena) > cap(t.strArena) {
			t.strArena = nil
			t.strArena = make([]byte, 0, int(wantArena))
		}
	}
}

var (
	radixPartTablePool  sync.Pool     // legacy fallback / direct test injection
	radixPartTablePools [16]sync.Pool // sharded by (shape, useFlatI64, countStarOnly)
)

func radixPartTablePoolSlot(plan *radixGroupByPlan) int {
	if plan == nil {
		return 0
	}
	if plan.useFlatI64Table() {
		return 1
	}
	base := int(plan.shape) // 1..5
	if base < 1 || base > 5 {
		return 0
	}
	slot := base * 2 // 2, 4, 6, 8, 10
	if !plan.countStarOnly {
		slot++ // 3, 5, 7, 9, 11
	}
	return slot
}

func radixPartTablePoolSlotForTable(t *radixPartTable) int {
	if t == nil {
		return 0
	}
	if t.plan != nil {
		return radixPartTablePoolSlot(t.plan)
	}
	if cap(t.flatI64) > 0 {
		return 1
	}
	hasCounts := cap(t.counts) > 0 && cap(t.aggs) == 0
	var shape radixKeyShape
	switch {
	case cap(t.entI64) > 0:
		shape = radixShapeInt64
	case cap(t.entPair) > 0:
		shape = radixShapeInt64Pair
	case cap(t.entStr) > 0:
		shape = radixShapeString
	case cap(t.entI64Str) > 0:
		shape = radixShapeInt64String
	case cap(t.entI64I64Str) > 0:
		shape = radixShapeInt64Int64String
	default:
		return 0
	}
	slot := int(shape) * 2
	if !hasCounts {
		slot++
	}
	return slot
}

func computeRadixInitBuckets(estRows, budgetBytes int64) int {
	initBuckets := 64
	if estRows > 32 {
		// At 60% load factor ((count+1)*10 <= buckets*6), need > estRows*10/6
		// buckets so growBuckets runs 0 times even at 100% distinctness.
		target := (estRows*10+5)/6 + 1
		if target > radixMaxInitBuckets {
			target = radixMaxInitBuckets
		}
		p2 := 64
		for int64(p2) < target && p2 < radixMaxInitBuckets {
			p2 <<= 1
		}
		initBuckets = p2
	}
	if budgetBytes > 0 {
		maxBuckets := int(budgetBytes / (radixBucketBytes * 4))
		if maxBuckets < 16 {
			maxBuckets = 16
		}
		for initBuckets > maxBuckets && initBuckets > 16 {
			initBuckets >>= 1
		}
	}
	return initBuckets
}

func newRadixPartTable(
	plan *radixGroupByPlan,
	seed uint64,
	estRows int64,
	budgetBytes int64,
	semantics NullSemantics,
	exactSumStr bool,
) (*radixPartTable, error) {
	return newRadixPartTableWithBytes(plan, seed, estRows, 0, budgetBytes, semantics, exactSumStr)
}

func newRadixPartTableWithBytes(
	plan *radixGroupByPlan,
	seed uint64,
	estRows int64,
	estTotalBytes int64,
	budgetBytes int64,
	semantics NullSemantics,
	exactSumStr bool,
) (*radixPartTable, error) {
	return newRadixPartTableWithOpts(plan, seed, estRows, estTotalBytes, budgetBytes, semantics, exactSumStr, false)
}

func newRadixPartTableWithOpts(
	plan *radixGroupByPlan,
	seed uint64,
	estRows int64,
	estTotalBytes int64,
	budgetBytes int64,
	semantics NullSemantics,
	exactSumStr bool,
	zeroCopyChunks bool,
) (*radixPartTable, error) {
	return newRadixPartTableInternal(plan, seed, estRows, estTotalBytes, budgetBytes, semantics, exactSumStr, zeroCopyChunks, false)
}

func computeRadixFlatI64InitBuckets(estRows, budgetBytes int64, exactPreSize bool) int {
	initBuckets := computeRadixInitBuckets(estRows, 0)
	if exactPreSize {
		for int64(radixGrowAt(initBuckets)) <= estRows && initBuckets < (1<<30) {
			initBuckets <<= 1
		}
		if budgetBytes > 0 {
			maxB := int(budgetBytes / radixFlatI64SlotBytes)
			for initBuckets > maxB && initBuckets > 16 {
				initBuckets >>= 1
			}
		}
		return initBuckets
	}
	if budgetBytes > 0 {
		// Cap eager initial sizing at budgetBytes/2 on normal partitions so
		// skewed/low-cardinality partitions stay well under budget while
		// high-cardinality partitions can still double up to budgetBytes.
		maxB := int(budgetBytes / (radixFlatI64SlotBytes * 2))
		if maxB < 16 {
			maxB = int(budgetBytes / radixFlatI64SlotBytes)
		}
		if maxB < 16 {
			maxB = 16
		}
		for initBuckets > maxB && initBuckets > 16 {
			initBuckets >>= 1
		}
	}
	return initBuckets
}

func newRadixPartTableInternal(
	plan *radixGroupByPlan,
	seed uint64,
	estRows int64,
	estTotalBytes int64,
	budgetBytes int64,
	semantics NullSemantics,
	exactSumStr bool,
	zeroCopyChunks bool,
	exactPreSize bool,
) (*radixPartTable, error) {
	return newRadixPartTableWithSharedBudget(plan, seed, estRows, estTotalBytes, budgetBytes, semantics, exactSumStr, zeroCopyChunks, exactPreSize, nil)
}

func (p *radixGroupByPlan) phase2TableValScratchLen() int {
	if p == nil || p.useFlatI64Table() || p.valInputCount <= 8 {
		return 0
	}
	return p.valInputCount
}

func (p *radixGroupByPlan) phase2TableAggStateScratchLen() int {
	if p == nil || p.useFlatI64Table() || len(p.aggs) <= 8 {
		return 0
	}
	return len(p.aggs)
}

func (p *radixGroupByPlan) phase2TableScratchBytes() int64 {
	return int64(p.phase2TableValScratchLen())*8 + int64(p.phase2TableAggStateScratchLen())*radixAggStateBytes
}

func minRadixPartTableInitBytes(plan *radixGroupByPlan) int64 {
	if plan != nil && plan.useFlatI64Table() {
		return 16 * radixFlatI64SlotBytes
	}
	return 16*radixBucketBytes + plan.phase2TableScratchBytes()
}

func newRadixPartTableWithPreReservedBudget(
	plan *radixGroupByPlan,
	seed uint64,
	estRows int64,
	estTotalBytes int64,
	budgetBytes int64,
	semantics NullSemantics,
	exactSumStr bool,
	zeroCopyChunks bool,
	exactPreSize bool,
	shared *radixPhase2Collector,
	preReservedTbl int64,
) (*radixPartTable, error) {
	releasePreReserved := func() {
		if shared != nil && preReservedTbl > 0 {
			shared.releaseHeldHTMem(preReservedTbl)
			preReservedTbl = 0
		}
	}
	if plan.useFlatI64Table() {
		initBuckets := computeRadixFlatI64InitBuckets(estRows, budgetBytes, exactPreSize)
		initBytes := int64(initBuckets) * radixFlatI64SlotBytes
		if budgetBytes > 0 && initBytes > budgetBytes {
			releasePreReserved()
			return nil, errRadixPartitionTooLarge
		}
		reserved := preReservedTbl
		if shared != nil && shared.maxMem > 0 {
			if reserved == 0 {
				if !shared.tryReserveActiveMemHeld(initBytes) {
					return nil, radixSharedBudgetDeniedError{needBytes: initBytes}
				}
				reserved = initBytes
			} else if initBytes > reserved {
				if !shared.tryReserveActiveMem(initBytes - reserved) {
					releasePreReserved()
					return nil, radixSharedBudgetDeniedError{needBytes: initBytes}
				}
				reserved = initBytes
			}
		}
		t := &radixPartTable{
			plan:        plan,
			seed:        seed,
			semantics:   semantics,
			exactSumStr: exactSumStr,
			budgetBytes: budgetBytes,
			flatI64:     make([]radixFlatI64Slot, initBuckets),
			growAt:      radixGrowAt(initBuckets),
		}
		if shared != nil && shared.maxMem > 0 && reserved > 0 {
			t.sharedBudget = shared
			t.sharedReserved = reserved
			preReservedTbl = 0
		}
		if budgetBytes > 0 && t.memBytes() > budgetBytes {
			t.releaseSharedBudget()
			return nil, errRadixPartitionTooLarge
		}
		if t.sharedReserved > 0 {
			t.shrinkSharedBudget(t.memBytes())
		}
		return t, nil
	}

	var initBuckets int
	if exactPreSize {
		initBuckets = computeRadixInitBuckets(estRows, 0)
		for int64(radixGrowAt(initBuckets)) <= estRows && initBuckets < (1<<30) {
			initBuckets <<= 1
		}
		if budgetBytes > 0 {
			maxB := int(budgetBytes / radixBucketBytes)
			for initBuckets > maxB && initBuckets > 16 {
				initBuckets >>= 1
			}
		}
	} else {
		initBuckets = computeRadixInitBuckets(estRows, budgetBytes)
	}
	scratchBytes := plan.phase2TableScratchBytes()
	bucketBytes := int64(initBuckets) * radixBucketBytes
	minInitBytes := bucketBytes + scratchBytes
	if budgetBytes > 0 && minInitBytes > budgetBytes {
		releasePreReserved()
		return nil, errRadixPartitionTooLarge
	}
	preReserved := preReservedTbl
	if shared != nil && shared.maxMem > 0 {
		// Reserve upfront before allocating bucket/scratch/entry/arena slices.
		estInit := minInitBytes
		if plan != nil {
			estTotal := plan.worstCasePhase2TableBytes(estRows, estTotalBytes, zeroCopyChunks && plan.hasStrKey)
			if budgetBytes > 0 && estTotal > budgetBytes {
				estTotal = budgetBytes
			}
			if estTotal > estInit {
				estInit = estTotal
			}
		}
		if preReserved == 0 {
			if shared.tryReserveActiveMemHeld(estInit) {
				preReserved = estInit
			} else if estInit > minInitBytes && shared.tryReserveActiveMemHeld(minInitBytes) {
				preReserved = minInitBytes
			} else {
				return nil, radixSharedBudgetDeniedError{needBytes: minInitBytes}
			}
		} else if minInitBytes > preReserved {
			if shared.tryReserveActiveMem(minInitBytes - preReserved) {
				preReserved = minInitBytes
			} else {
				releasePreReserved()
				return nil, radixSharedBudgetDeniedError{needBytes: minInitBytes}
			}
		} else if estInit > preReserved && shared.tryReserveActiveMem(estInit-preReserved) {
			preReserved = estInit
		}
	}

	t := &radixPartTable{
		plan:           plan,
		seed:           seed,
		semantics:      semantics,
		exactSumStr:    exactSumStr,
		budgetBytes:    budgetBytes,
		slotMeta:       make([]uint16, initBuckets),
		slots:          make([]uint32, initBuckets),
		gen:            1,
		growAt:         radixGrowAt(initBuckets),
		zeroCopyChunks: zeroCopyChunks && plan.hasStrKey,
	}
	if preReserved > 0 {
		t.sharedBudget = shared
		t.sharedReserved = preReserved
		preReservedTbl = 0
	}
	if n := plan.phase2TableValScratchLen(); n > 0 {
		t.valBufScratch = make([]uint64, n)
	}
	if n := plan.phase2TableAggStateScratchLen(); n > 0 {
		t.aggStateScratch = make([]radixAggState, n)
	}
	// Cap pre-sizing to the actual shared reservation so preSizeSlicesMode never
	// allocates past what was reserved from the shared collector.
	preSizeBudget := budgetBytes
	if preReserved > 0 && (preSizeBudget <= 0 || preReserved < preSizeBudget) {
		preSizeBudget = preReserved
	}
	t.preSizeSlicesMode(initBuckets, estRows, estTotalBytes, preSizeBudget, exactPreSize)
	curMem := t.memBytes()
	if budgetBytes > 0 && curMem > budgetBytes {
		t.releaseSharedBudget()
		return nil, errRadixPartitionTooLarge
	}
	if preReserved > 0 {
		if err := t.ensureSharedBudget(curMem); err != nil {
			t.releaseSharedBudget()
			return nil, err
		}
		t.shrinkSharedBudget(curMem)
	}
	return t, nil
}

func newRadixPartTableWithSharedBudget(
	plan *radixGroupByPlan,
	seed uint64,
	estRows int64,
	estTotalBytes int64,
	budgetBytes int64,
	semantics NullSemantics,
	exactSumStr bool,
	zeroCopyChunks bool,
	exactPreSize bool,
	shared *radixPhase2Collector,
) (*radixPartTable, error) {
	return newRadixPartTableWithPreReservedBudget(plan, seed, estRows, estTotalBytes, budgetBytes, semantics, exactSumStr, zeroCopyChunks, exactPreSize, shared, 0)
}

func acquireRadixPartTable(
	plan *radixGroupByPlan,
	seed uint64,
	estRows int64,
	budgetBytes int64,
	semantics NullSemantics,
	exactSumStr bool,
) (*radixPartTable, error) {
	return acquireRadixPartTableWithOpts(plan, seed, estRows, 0, budgetBytes, semantics, exactSumStr, false)
}

func acquireRadixPartTableWithBytes(
	plan *radixGroupByPlan,
	seed uint64,
	estRows int64,
	estTotalBytes int64,
	budgetBytes int64,
	semantics NullSemantics,
	exactSumStr bool,
) (*radixPartTable, error) {
	return acquireRadixPartTableWithOpts(plan, seed, estRows, estTotalBytes, budgetBytes, semantics, exactSumStr, false)
}

func acquireRadixPartTableWithOpts(
	plan *radixGroupByPlan,
	seed uint64,
	estRows int64,
	estTotalBytes int64,
	budgetBytes int64,
	semantics NullSemantics,
	exactSumStr bool,
	zeroCopyChunks bool,
) (*radixPartTable, error) {
	return acquireRadixPartTableInternal(plan, seed, estRows, estTotalBytes, budgetBytes, semantics, exactSumStr, zeroCopyChunks, false)
}

func acquireRadixPartTableInternal(
	plan *radixGroupByPlan,
	seed uint64,
	estRows int64,
	estTotalBytes int64,
	budgetBytes int64,
	semantics NullSemantics,
	exactSumStr bool,
	zeroCopyChunks bool,
	exactPreSize bool,
) (*radixPartTable, error) {
	return acquireRadixPartTableWithSharedBudget(plan, seed, estRows, estTotalBytes, budgetBytes, semantics, exactSumStr, zeroCopyChunks, exactPreSize, nil)
}

func acquireRadixPartTableWithSharedBudget(
	plan *radixGroupByPlan,
	seed uint64,
	estRows int64,
	estTotalBytes int64,
	budgetBytes int64,
	semantics NullSemantics,
	exactSumStr bool,
	zeroCopyChunks bool,
	exactPreSize bool,
	shared *radixPhase2Collector,
) (*radixPartTable, error) {
	slot := radixPartTablePoolSlot(plan)
	var v any
	if slot > 0 {
		v = radixPartTablePools[slot].Get()
	}
	if v == nil {
		v = radixPartTablePool.Get()
	}
	if v != nil {
		t := v.(*radixPartTable)
		t.plan = plan
		t.seed = seed
		t.semantics = semantics
		t.exactSumStr = exactSumStr
		t.budgetBytes = budgetBytes
		if budgetBytes > 0 || (shared != nil && shared.maxMem > 0) {
			// Drop slices from other shapes so memory accounting is exact under tight budgets.
			if plan.useFlatI64Table() {
				t.slotMeta = nil
				t.slots = nil
				t.entI64 = nil
				t.entPair = nil
				t.entStr = nil
				t.entI64Str = nil
				t.entI64I64Str = nil
				t.strArena = nil
				t.counts = nil
				t.aggs = nil
			} else {
				t.flatI64 = nil
				if plan.shape != radixShapeInt64 {
					t.entI64 = nil
				}
				if plan.shape != radixShapeInt64Pair {
					t.entPair = nil
				}
				if plan.shape != radixShapeString {
					t.entStr = nil
				}
				if plan.shape != radixShapeInt64String {
					t.entI64Str = nil
				}
				if plan.shape != radixShapeInt64Int64String {
					t.entI64I64Str = nil
				}
				if !plan.hasStrKey || zeroCopyChunks {
					t.strArena = nil
				}
				if plan.countStarOnly {
					t.aggs = nil
				} else {
					t.counts = nil
				}
			}
		}
		curMem := t.memBytes()
		if budgetBytes <= 0 || (curMem <= budgetBytes && reusableTableFitsBudget(t, plan, estRows, estTotalBytes, zeroCopyChunks, budgetBytes)) {
			if shared != nil && shared.maxMem > 0 {
				var haveBuckets int
				var curBucketMem, wantBucketMem int64
				if plan.useFlatI64Table() {
					haveBuckets = cap(t.flatI64)
					if haveBuckets > 0 {
						wantBuckets := computeRadixFlatI64InitBuckets(estRows, budgetBytes, exactPreSize)
						curBucketMem = int64(haveBuckets) * radixFlatI64SlotBytes
						allocBuckets := wantBuckets
						if allocBuckets > haveBuckets && budgetBytes > 0 {
							avail := budgetBytes - (curMem - curBucketMem)
							maxB := int(avail / radixFlatI64SlotBytes)
							for allocBuckets > maxB && allocBuckets > 16 {
								allocBuckets >>= 1
							}
						}
						if allocBuckets > haveBuckets {
							wantBucketMem = int64(allocBuckets) * radixFlatI64SlotBytes
						} else {
							wantBucketMem = curBucketMem
						}
					}
				} else {
					haveBuckets = min(cap(t.slotMeta), cap(t.slots))
					if haveBuckets > 0 {
						var wantBuckets int
						if exactPreSize {
							wantBuckets = computeRadixInitBuckets(estRows, 0)
							for int64(radixGrowAt(wantBuckets)) <= estRows && wantBuckets < (1<<30) {
								wantBuckets <<= 1
							}
						} else {
							wantBuckets = computeRadixInitBuckets(estRows, budgetBytes)
						}
						curBucketMem = int64(cap(t.slotMeta))*2 + int64(cap(t.slots))*4
						allocBuckets := wantBuckets
						if allocBuckets > haveBuckets && budgetBytes > 0 {
							avail := budgetBytes - (curMem - curBucketMem)
							maxB := int(avail / radixBucketBytes)
							for allocBuckets > maxB && allocBuckets > 16 {
								allocBuckets >>= 1
							}
						}
						if allocBuckets > haveBuckets {
							wantBucketMem = int64(allocBuckets) * radixBucketBytes
						} else {
							wantBucketMem = curBucketMem
						}
					}
				}
				// Incompatible pooled layout (zero reusable buckets, e.g., non-flat
				// table popped for flat COUNT(*) or scratch-only retained state):
				// bypass pooled reset and use the upfront-reserving constructor so
				// replacement buckets are never allocated before reserving shared memory.
				if haveBuckets == 0 {
					releaseRadixPartTable(t)
					return newRadixPartTableWithSharedBudget(plan, seed, estRows, estTotalBytes, budgetBytes, semantics, exactSumStr, zeroCopyChunks, exactPreSize, shared)
				}
				needValScratch := plan.phase2TableValScratchLen()
				needAggScratch := plan.phase2TableAggStateScratchLen()
				curValScratchMem := int64(cap(t.valBufScratch)) * 8
				wantValScratchMem := curValScratchMem
				if needValScratch > cap(t.valBufScratch) {
					wantValScratchMem = int64(needValScratch) * 8
				}
				curAggScratchMem := int64(cap(t.aggStateScratch)) * radixAggStateBytes
				wantAggScratchMem := curAggScratchMem
				if needAggScratch > cap(t.aggStateScratch) {
					wantAggScratchMem = int64(needAggScratch) * radixAggStateBytes
				}
				needMem := (curMem - curBucketMem - curValScratchMem - curAggScratchMem) + wantBucketMem + wantValScratchMem + wantAggScratchMem
				if curMem > needMem {
					needMem = curMem
				}
				if budgetBytes > 0 && needMem > budgetBytes {
					releaseRadixPartTable(t)
					return newRadixPartTableWithSharedBudget(plan, seed, estRows, estTotalBytes, budgetBytes, semantics, exactSumStr, zeroCopyChunks, exactPreSize, shared)
				}
				reserveBytes := needMem
				if !plan.useFlatI64Table() && plan != nil {
					estTotal := plan.worstCasePhase2TableBytes(estRows, estTotalBytes, zeroCopyChunks && plan.hasStrKey)
					if budgetBytes > 0 && estTotal > budgetBytes {
						estTotal = budgetBytes
					}
					if estTotal > shared.maxMem {
						estTotal = shared.maxMem
					}
					if estTotal > reserveBytes {
						reserveBytes = estTotal
					}
				}
				if shared.tryReserveActiveMemHeld(reserveBytes) {
					t.sharedBudget = shared
					t.sharedReserved = reserveBytes
				} else if reserveBytes > needMem && shared.tryReserveActiveMemHeld(needMem) {
					t.sharedBudget = shared
					t.sharedReserved = needMem
				} else {
					releaseRadixPartTable(t)
					return newRadixPartTableWithSharedBudget(plan, seed, estRows, estTotalBytes, budgetBytes, semantics, exactSumStr, zeroCopyChunks, exactPreSize, shared)
				}
			}
			if n := plan.phase2TableValScratchLen(); n > cap(t.valBufScratch) {
				t.valBufScratch = nil
				t.valBufScratch = make([]uint64, n)
			} else if n > len(t.valBufScratch) {
				t.valBufScratch = t.valBufScratch[:n]
			}
			if n := plan.phase2TableAggStateScratchLen(); n > cap(t.aggStateScratch) {
				t.aggStateScratch = nil
				t.aggStateScratch = make([]radixAggState, n)
			} else if n > len(t.aggStateScratch) {
				t.aggStateScratch = t.aggStateScratch[:n]
			}
			t.resetForNextPartitionInternal(seed, estRows, estTotalBytes, budgetBytes, zeroCopyChunks, exactPreSize)
			postMem := t.memBytes()
			if (budgetBytes <= 0 || postMem <= budgetBytes) && t.ensureSharedBudget(postMem) == nil {
				t.shrinkSharedBudget(postMem)
				return t, nil
			}
		}
		releaseRadixPartTable(t)
	}
	return newRadixPartTableWithSharedBudget(plan, seed, estRows, estTotalBytes, budgetBytes, semantics, exactSumStr, zeroCopyChunks, exactPreSize, shared)
}

func releaseRadixPartTable(t *radixPartTable) {
	if t == nil {
		return
	}
	t.releaseSharedBudget()
	// Always drop chunk and dict slice references before returning or discarding
	// so partition buffers and query-scoped dict registries can be reclaimed immediately.
	clear(t.chunkRefs)
	t.chunkRefs = t.chunkRefs[:0]
	t.dictRefs = nil
	t.zeroCopyChunks = false
	t.allSingleRow = false
	t.maxCountStar = 0
	t.flatNonNullCount = 0
	t.flatNullCount = 0
	totalCap := int64(cap(t.slotMeta))*2 +
		int64(cap(t.slots))*4 +
		int64(cap(t.flatI64))*radixFlatI64SlotBytes +
		int64(cap(t.counts))*8 +
		int64(cap(t.aggs))*radixAggStateBytes +
		int64(cap(t.strArena)) +
		int64(cap(t.entI64))*radixEntryI64Bytes +
		int64(cap(t.entPair))*radixEntryPairBytes +
		int64(cap(t.entStr))*radixEntryStrBytes +
		int64(cap(t.entI64Str))*radixEntryI64StrBytes +
		int64(cap(t.entI64I64Str))*radixEntryPairStrBytes +
		int64(cap(t.wordsScratch))*8 +
		int64(cap(t.chunkRefs))*radixChunkRefBytes
	if totalCap > radixMaxPooledPartTableBytes {
		return
	}
	poolSlot := radixPartTablePoolSlotForTable(t)
	if cap(t.chunkRefs) > 256 {
		t.chunkRefs = nil
	}
	t.plan = nil
	t.count = 0
	if len(t.flatI64) > 0 {
		clear(t.flatI64)
		t.flatI64 = t.flatI64[:0]
	}
	t.entI64 = t.entI64[:0]
	t.entPair = t.entPair[:0]
	t.entStr = t.entStr[:0]
	t.entI64Str = t.entI64Str[:0]
	t.entI64I64Str = t.entI64I64Str[:0]
	t.strArena = t.strArena[:0]
	t.counts = t.counts[:0]
	t.aggs = t.aggs[:0]
	if cap(t.wordsScratch) > 8192 {
		t.wordsScratch = nil
	} else {
		t.wordsScratch = t.wordsScratch[:0]
	}
	if poolSlot > 0 {
		radixPartTablePools[poolSlot].Put(t)
	} else {
		radixPartTablePool.Put(t)
	}
}

// tryReuseRadixPartTableWithSharedBudget reuses a worker-local reusable
// radixPartTable across consecutive partitions under both maxMem == 0 and
// maxMem > 0. Under maxMem > 0, it reserves/reconciles shared budget cleanly
// before resetting and returns (nil, false) on denial (releasing the old table)
// so callers fall back to acquireRadixPartTableWithSharedBudget without leaking
// uncharged memory.
func tryReuseRadixPartTableWithSharedBudget(
	reusableTbl **radixPartTable,
	plan *radixGroupByPlan,
	seed uint64,
	estRows int64,
	estTotalBytes int64,
	budgetBytes int64,
	zeroCopyChunks bool,
	exactPreSize bool,
	shared *radixPhase2Collector,
) (*radixPartTable, bool) {
	if reusableTbl == nil || *reusableTbl == nil {
		return nil, false
	}
	t := *reusableTbl
	if t.plan != plan {
		return nil, false
	}
	if budgetBytes > 0 && (t.memBytes() > budgetBytes || !reusableTableFitsBudget(t, plan, estRows, estTotalBytes, zeroCopyChunks, budgetBytes)) {
		return nil, false
	}
	if shared != nil && shared.maxMem > 0 {
		if t.sharedBudget != nil && t.sharedBudget != shared {
			return nil, false
		}
		curMem := t.memBytes()
		var haveBuckets int
		var curBucketMem, wantBucketMem int64
		if plan.useFlatI64Table() {
			haveBuckets = cap(t.flatI64)
			if haveBuckets > 0 {
				wantBuckets := computeRadixFlatI64InitBuckets(estRows, budgetBytes, exactPreSize)
				curBucketMem = int64(haveBuckets) * radixFlatI64SlotBytes
				allocBuckets := wantBuckets
				if allocBuckets > haveBuckets && budgetBytes > 0 {
					avail := budgetBytes - (curMem - curBucketMem)
					maxB := int(avail / radixFlatI64SlotBytes)
					for allocBuckets > maxB && allocBuckets > 16 {
						allocBuckets >>= 1
					}
				}
				if allocBuckets > haveBuckets {
					wantBucketMem = int64(allocBuckets) * radixFlatI64SlotBytes
				} else {
					wantBucketMem = curBucketMem
				}
			}
		} else {
			haveBuckets = min(cap(t.slotMeta), cap(t.slots))
			if haveBuckets > 0 {
				var wantBuckets int
				if exactPreSize {
					wantBuckets = computeRadixInitBuckets(estRows, 0)
					for int64(radixGrowAt(wantBuckets)) <= estRows && wantBuckets < (1<<30) {
						wantBuckets <<= 1
					}
				} else {
					wantBuckets = computeRadixInitBuckets(estRows, budgetBytes)
				}
				curBucketMem = int64(cap(t.slotMeta))*2 + int64(cap(t.slots))*4
				allocBuckets := wantBuckets
				if allocBuckets > haveBuckets && budgetBytes > 0 {
					avail := budgetBytes - (curMem - curBucketMem)
					maxB := int(avail / radixBucketBytes)
					for allocBuckets > maxB && allocBuckets > 16 {
						allocBuckets >>= 1
					}
				}
				if allocBuckets > haveBuckets {
					wantBucketMem = int64(allocBuckets) * radixBucketBytes
				} else {
					wantBucketMem = curBucketMem
				}
			}
		}
		if haveBuckets == 0 {
			return nil, false
		}
		needMem := (curMem - curBucketMem) + wantBucketMem
		if curMem > needMem {
			needMem = curMem
		}
		if budgetBytes > 0 && needMem > budgetBytes {
			return nil, false
		}
		// Reserve any needed memory BEFORE resetForNextPartitionInternal can
		// grow replacement buckets so unreserved slices are never allocated.
		if t.sharedBudget == nil {
			if !shared.tryReserveActiveMemHeld(needMem) {
				return nil, false
			}
			t.sharedBudget = shared
			t.sharedReserved = needMem
		} else if needMem > t.sharedReserved {
			if t.ensureSharedBudget(needMem) != nil {
				return nil, false
			}
		}
	}
	*reusableTbl = nil
	t.resetForNextPartitionInternal(seed, estRows, estTotalBytes, budgetBytes, zeroCopyChunks, exactPreSize)
	postMem := t.memBytes()
	if (budgetBytes > 0 && postMem > budgetBytes) || t.ensureSharedBudget(postMem) != nil {
		releaseRadixPartTable(t)
		return nil, false
	}
	t.shrinkSharedBudget(postMem)
	return t, true
}

func (t *radixPartTable) advanceEpoch(wantBuckets int) {
	t.gen++
	if t.gen == 0 {
		// Wraparound (once every 255 partitions): clear the full backing array
		// so resizing up to any length <= cap(t.slotMeta) never observes stale epochs.
		clear(t.slotMeta[:cap(t.slotMeta)])
		t.gen = 1
	}
	t.slotMeta = t.slotMeta[:wantBuckets]
	t.slots = t.slots[:wantBuckets]
	t.growAt = radixGrowAt(wantBuckets)
}

func (t *radixPartTable) resetForNextPartition(seed uint64, estRows, budgetBytes int64) {
	t.resetForNextPartitionWithOpts(seed, estRows, 0, budgetBytes, false)
}

func (t *radixPartTable) resetForNextPartitionWithBytes(seed uint64, estRows, estTotalBytes, budgetBytes int64) {
	t.resetForNextPartitionWithOpts(seed, estRows, estTotalBytes, budgetBytes, false)
}

func (t *radixPartTable) resetForNextPartitionWithOpts(seed uint64, estRows, estTotalBytes, budgetBytes int64, zeroCopyChunks bool) {
	t.resetForNextPartitionInternal(seed, estRows, estTotalBytes, budgetBytes, zeroCopyChunks, false)
}

func (t *radixPartTable) resetForNextPartitionInternal(seed uint64, estRows, estTotalBytes, budgetBytes int64, zeroCopyChunks, exactPreSize bool) {
	t.seed = seed
	t.budgetBytes = budgetBytes
	clear(t.chunkRefs)
	t.chunkRefs = t.chunkRefs[:0]
	t.zeroCopyChunks = zeroCopyChunks && t.plan != nil && t.plan.hasStrKey
	t.allSingleRow = false
	t.maxCountStar = 0
	t.flatNonNullCount = 0
	t.flatNullCount = 0
	if exactPreSize && budgetBytes > 0 {
		// Drop any undersized pooled decode scratch on budgeted L2 sub-tables so
		// chunk decoding never overlaps an old pooled buffer with a new allocation.
		t.wordsScratch = nil
	}
	if len(t.flatI64) > 0 {
		clear(t.flatI64)
		t.flatI64 = t.flatI64[:0]
	}
	if t.plan.useFlatI64Table() {
		wantBuckets := computeRadixFlatI64InitBuckets(estRows, budgetBytes, exactPreSize)
		if wantBuckets <= cap(t.flatI64) {
			t.flatI64 = t.flatI64[:wantBuckets]
		} else {
			if budgetBytes > 0 {
				curFlatMem := int64(cap(t.flatI64)) * radixFlatI64SlotBytes
				avail := budgetBytes - (t.memBytes() - curFlatMem)
				maxB := int(avail / radixFlatI64SlotBytes)
				for wantBuckets > maxB && wantBuckets > 16 {
					wantBuckets >>= 1
				}
			}
			if wantBuckets <= cap(t.flatI64) {
				t.flatI64 = t.flatI64[:wantBuckets]
			} else {
				// Drop the undersized pooled array BEFORE allocating the
				// replacement so old+new arrays are never simultaneously live.
				t.flatI64 = nil
				t.flatI64 = make([]radixFlatI64Slot, wantBuckets)
			}
		}
		t.growAt = radixGrowAt(len(t.flatI64))
		t.count = 0
		return
	}
	var wantBuckets int
	if exactPreSize {
		wantBuckets = computeRadixInitBuckets(estRows, 0)
		for int64(radixGrowAt(wantBuckets)) <= estRows && wantBuckets < (1<<30) {
			wantBuckets <<= 1
		}
	} else {
		wantBuckets = computeRadixInitBuckets(estRows, budgetBytes)
	}
	bucketCap := min(cap(t.slotMeta), cap(t.slots))
	if wantBuckets <= bucketCap {
		t.advanceEpoch(wantBuckets)
	} else {
		if budgetBytes > 0 {
			curBucketMem := int64(cap(t.slotMeta))*2 + int64(cap(t.slots))*4
			avail := budgetBytes - (t.memBytes() - curBucketMem)
			maxB := int(avail / radixBucketBytes)
			for wantBuckets > maxB && wantBuckets > 16 {
				wantBuckets >>= 1
			}
		}
		if wantBuckets <= bucketCap {
			t.advanceEpoch(wantBuckets)
		} else {
			t.slotMeta = nil
			t.slots = nil
			t.slotMeta = make([]uint16, wantBuckets)
			t.slots = make([]uint32, wantBuckets)
			t.gen = 1
			t.growAt = radixGrowAt(wantBuckets)
		}
	}
	t.count = 0
	t.entI64 = t.entI64[:0]
	t.entPair = t.entPair[:0]
	t.entStr = t.entStr[:0]
	t.entI64Str = t.entI64Str[:0]
	t.entI64I64Str = t.entI64I64Str[:0]
	t.strArena = t.strArena[:0]
	t.counts = t.counts[:0]
	t.aggs = t.aggs[:0]
	t.preSizeSlicesMode(len(t.slotMeta), estRows, estTotalBytes, budgetBytes, exactPreSize)
}

const radixChunkRefBytes = int64(unsafe.Sizeof([]byte{}))

func radixChunkRefsWorstCaseBytes(numChunks int) int64 {
	if numChunks <= 0 {
		return 0
	}
	c := 8
	for c < numChunks {
		c <<= 1
	}
	if c > 8 {
		return int64(c+c/2) * radixChunkRefBytes
	}
	return int64(c) * radixChunkRefBytes
}

func (t *radixPartTable) appendZeroCopyChunkRef(chunk []byte) (int, error) {
	if len(t.chunkRefs) == cap(t.chunkRefs) && (t.budgetBytes > 0 || (t.sharedBudget != nil && t.sharedBudget.maxMem > 0)) {
		newCap := cap(t.chunkRefs) * 2
		if newCap < 8 {
			newCap = 8
		}
		if len(t.chunkRefs) == 0 && cap(t.chunkRefs) > 0 {
			t.chunkRefs = nil
			t.shrinkSharedBudget(t.memBytes())
		}
		if err := t.checkBudget(int64(newCap) * radixChunkRefBytes); err != nil {
			return 0, err
		}
		next := make([][]byte, len(t.chunkRefs), newCap)
		copy(next, t.chunkRefs)
		t.chunkRefs = next
		t.shrinkSharedBudget(t.memBytes())
	}
	idx := len(t.chunkRefs)
	t.chunkRefs = append(t.chunkRefs, chunk)
	return idx, nil
}

func (t *radixPartTable) memBytes() int64 {
	n := int64(cap(t.slotMeta))*2 +
		int64(cap(t.slots))*4 +
		int64(cap(t.flatI64))*radixFlatI64SlotBytes +
		int64(cap(t.counts))*8 +
		int64(cap(t.aggs))*radixAggStateBytes +
		int64(cap(t.strArena)) +
		int64(cap(t.valBufScratch))*8 +
		int64(cap(t.aggStateScratch))*radixAggStateBytes +
		int64(cap(t.wordsScratch))*8 +
		int64(cap(t.chunkRefs))*radixChunkRefBytes
	switch t.plan.shape {
	case radixShapeInt64:
		n += int64(cap(t.entI64)) * radixEntryI64Bytes
	case radixShapeInt64Pair:
		n += int64(cap(t.entPair)) * radixEntryPairBytes
	case radixShapeString:
		n += int64(cap(t.entStr)) * radixEntryStrBytes
	case radixShapeInt64String:
		n += int64(cap(t.entI64Str)) * radixEntryI64StrBytes
	case radixShapeInt64Int64String:
		n += int64(cap(t.entI64I64Str)) * radixEntryPairStrBytes
	}
	return n
}

func radixSubTableDecodeScratchBytes(plan *radixGroupByPlan, buf []byte) int64 {
	if plan == nil || plan.hasStrKey || len(buf) < 8 || chunkIsZeroCopyUint64Words(buf) {
		return 0
	}
	return int64(len(buf)>>3) * 8
}

func (t *radixPartTable) decodeChunkWords(chunk []byte) ([]uint64, error) {
	n := len(chunk)
	if n < 8 {
		return nil, nil
	}
	wn := n >> 3
	if chunkIsZeroCopyUint64Words(chunk) {
		return unsafe.Slice((*uint64)(unsafe.Pointer(unsafe.SliceData(chunk))), wn), nil
	}
	if wn > cap(t.wordsScratch) {
		oldBytes := int64(cap(t.wordsScratch)) * 8
		newBytes := int64(wn) * 8
		if t.budgetBytes > 0 {
			otherMem := t.memBytes() - oldBytes
			if otherMem+newBytes > t.budgetBytes {
				return nil, errRadixPartitionTooLarge
			}
		}
		// Because old wordsScratch is discarded before allocating its replacement,
		// reserve only the post-replacement size (memBytes - oldBytes + newBytes)
		// and keep the old slice intact if reservation fails.
		if err := t.ensureSharedBudget(t.memBytes() - oldBytes + newBytes); err != nil {
			return nil, err
		}
		t.wordsScratch = nil
		t.wordsScratch = make([]uint64, wn)
		t.shrinkSharedBudget(t.memBytes())
	} else {
		t.wordsScratch = t.wordsScratch[:wn]
	}
	buf := t.wordsScratch
	for i := 0; i < wn; i++ {
		buf[i] = binary.LittleEndian.Uint64(chunk[i*8:])
	}
	return buf, nil
}

func (t *radixPartTable) growFlatI64() error {
	newCap := len(t.flatI64) * 2
	if newCap < 16 {
		newCap = 16
	}
	newBytes := int64(newCap) * radixFlatI64SlotBytes
	if t.budgetBytes > 0 {
		otherMem := t.memBytes() - int64(cap(t.flatI64))*radixFlatI64SlotBytes
		if otherMem+newBytes > t.budgetBytes {
			return errRadixPartitionTooLarge
		}
	}
	// Reserve peak memory (old + new flatI64 coexisting during rehash) before allocating.
	if err := t.ensureSharedBudget(t.memBytes() + newBytes); err != nil {
		return err
	}
	t.growCount++
	newTbl := make([]radixFlatI64Slot, newCap)
	mask := uint64(newCap - 1)
	seed := t.seed
	if seed == 0 {
		for _, s := range t.flatI64 {
			if s.count == 0 {
				continue
			}
			slot := fmix64(uint64(s.key)) & mask
			for newTbl[slot].count != 0 {
				slot = (slot + 1) & mask
			}
			newTbl[slot] = s
		}
	} else {
		for _, s := range t.flatI64 {
			if s.count == 0 {
				continue
			}
			slot := fmix64(uint64(s.key)^seed) & mask
			for newTbl[slot].count != 0 {
				slot = (slot + 1) & mask
			}
			newTbl[slot] = s
		}
	}
	t.flatI64 = newTbl
	t.growAt = radixGrowAt(newCap)
	t.shrinkSharedBudget(t.memBytes())
	return nil
}

func (t *radixPartTable) checkBudget(extra int64) error {
	nextMem := t.memBytes() + extra
	if t.budgetBytes > 0 && nextMem > t.budgetBytes {
		return errRadixPartitionTooLarge
	}
	if err := t.ensureSharedBudget(nextMem); err != nil {
		return err
	}
	return nil
}

func (t *radixPartTable) growBuckets() error {
	newCap := len(t.slotMeta) * 2
	if newCap < 16 {
		newCap = 16
	}
	newBucketBytes := int64(newCap) * radixBucketBytes
	// Check total memory including the doubled bucket table.
	if t.budgetBytes > 0 {
		curBucketMem := int64(cap(t.slotMeta))*2 + int64(cap(t.slots))*4
		projected := t.memBytes() - curBucketMem + newBucketBytes
		if projected > t.budgetBytes {
			return errRadixPartitionTooLarge
		}
	}
	// Reserve peak memory (old + new buckets coexisting during rehash) before allocating.
	if err := t.ensureSharedBudget(t.memBytes() + newBucketBytes); err != nil {
		return err
	}
	t.growCount++
	newMeta := make([]uint16, newCap)
	newSlots := make([]uint32, newCap)
	const curGenHi uint16 = 1 << 8
	mask := uint64(newCap - 1)
	switch t.plan.shape {
	case radixShapeInt64:
		for i := range t.entI64 {
			e := &t.entI64[i]
			h := radixHashInt64(e.key, e.isNull != 0, t.seed)
			slot := h & mask
			for newMeta[slot]&0xFF00 == curGenHi {
				slot = (slot + 1) & mask
			}
			newMeta[slot] = curGenHi | uint16(radixH2(h))
			newSlots[slot] = uint32(i)
		}
	case radixShapeInt64Pair:
		for i := range t.entPair {
			e := &t.entPair[i]
			h := radixHashInt64Pair(e.k0, e.k1, e.nullMask, t.seed)
			slot := h & mask
			for newMeta[slot]&0xFF00 == curGenHi {
				slot = (slot + 1) & mask
			}
			newMeta[slot] = curGenHi | uint16(radixH2(h))
			newSlots[slot] = uint32(i)
		}
	case radixShapeString:
		for i := range t.entStr {
			e := &t.entStr[i]
			var s []byte
			if e.isNull == 0 {
				s = t.entryStrBytes(e.off, e.length, e.isDictRef)
			}
			h := radixHashString(s, e.isNull != 0, t.seed)
			slot := h & mask
			for newMeta[slot]&0xFF00 == curGenHi {
				slot = (slot + 1) & mask
			}
			newMeta[slot] = curGenHi | uint16(radixH2(h))
			newSlots[slot] = uint32(i)
		}
	case radixShapeInt64String:
		for i := range t.entI64Str {
			e := &t.entI64Str[i]
			var s []byte
			if e.nullMask&2 == 0 {
				s = t.entryStrBytes(e.off, e.length, e.isDictRef)
			}
			h := radixHashInt64String(e.k0, s, e.nullMask, t.seed)
			slot := h & mask
			for newMeta[slot]&0xFF00 == curGenHi {
				slot = (slot + 1) & mask
			}
			newMeta[slot] = curGenHi | uint16(radixH2(h))
			newSlots[slot] = uint32(i)
		}
	case radixShapeInt64Int64String:
		for i := range t.entI64I64Str {
			e := &t.entI64I64Str[i]
			var s []byte
			if e.nullMask&4 == 0 {
				s = t.entryStrBytes(e.off, e.length, e.isDictRef)
			}
			h := radixHashInt64Int64String(e.k0, e.k1, s, e.nullMask, t.seed)
			slot := h & mask
			for newMeta[slot]&0xFF00 == curGenHi {
				slot = (slot + 1) & mask
			}
			newMeta[slot] = curGenHi | uint16(radixH2(h))
			newSlots[slot] = uint32(i)
		}
	}
	t.slotMeta = newMeta
	t.slots = newSlots
	t.gen = 1
	t.growAt = radixGrowAt(newCap)
	t.shrinkSharedBudget(t.memBytes())
	return nil
}

func (t *radixPartTable) ensureEntryBudget(strAdd int) error {
	if t.budgetBytes <= 0 && (t.sharedBudget == nil || t.sharedBudget.maxMem <= 0) {
		return nil
	}
	// Grow any slice that would reallocate explicitly right here while
	// reserving the FULL replacement backing array alongside the still-live
	// old array, then drop the old array and reconcile sharedBudget down to
	// the retained capacity. Subsequent appends are guaranteed zero-realloc.
	//
	// Grow fixed-width agg and entry slices BEFORE strArena so a doubled
	// strArena capacity cannot starve sibling slice allocations needed for the
	// same entry under tight budgets. For strArena, when a doubled capacity
	// exceeds the budget, retry with the exact minimum capacity needed before
	// failing.
	minStrCap := 4096
	if t.budgetBytes > 0 && t.budgetBytes <= 64<<10 {
		minStrCap = 256
	}
	if t.plan.countStarOnly {
		if len(t.counts)+1 > cap(t.counts) {
			newCap := max(cap(t.counts)*2, 64)
			if len(t.counts) == 0 && cap(t.counts) > 0 {
				t.counts = nil
				t.shrinkSharedBudget(t.memBytes())
			}
			if err := t.checkBudget(int64(newCap) * 8); err != nil {
				return err
			}
			next := make([]int64, len(t.counts), newCap)
			copy(next, t.counts)
			t.counts = next
			t.shrinkSharedBudget(t.memBytes())
		}
	} else if len(t.plan.aggs) > 0 {
		need := len(t.aggs) + len(t.plan.aggs)
		if need > cap(t.aggs) {
			newCap := t.nextAggCap(need)
			if len(t.aggs) == 0 && cap(t.aggs) > 0 {
				t.aggs = nil
				t.shrinkSharedBudget(t.memBytes())
			}
			if err := t.checkBudget(int64(newCap) * radixAggStateBytes); err != nil {
				return err
			}
			next := make([]radixAggState, len(t.aggs), newCap)
			copy(next, t.aggs)
			t.aggs = next
			t.shrinkSharedBudget(t.memBytes())
		}
	}
	switch t.plan.shape {
	case radixShapeInt64:
		if len(t.entI64)+1 > cap(t.entI64) {
			newCap := max(cap(t.entI64)*2, 64)
			if len(t.entI64) == 0 && cap(t.entI64) > 0 {
				t.entI64 = nil
				t.shrinkSharedBudget(t.memBytes())
			}
			if err := t.checkBudget(int64(newCap) * radixEntryI64Bytes); err != nil {
				return err
			}
			next := make([]radixEntryI64, len(t.entI64), newCap)
			copy(next, t.entI64)
			t.entI64 = next
			t.shrinkSharedBudget(t.memBytes())
		}
	case radixShapeInt64Pair:
		if len(t.entPair)+1 > cap(t.entPair) {
			newCap := max(cap(t.entPair)*2, 64)
			if len(t.entPair) == 0 && cap(t.entPair) > 0 {
				t.entPair = nil
				t.shrinkSharedBudget(t.memBytes())
			}
			if err := t.checkBudget(int64(newCap) * radixEntryPairBytes); err != nil {
				return err
			}
			next := make([]radixEntryI64Pair, len(t.entPair), newCap)
			copy(next, t.entPair)
			t.entPair = next
			t.shrinkSharedBudget(t.memBytes())
		}
	case radixShapeString:
		if len(t.entStr)+1 > cap(t.entStr) {
			newCap := max(cap(t.entStr)*2, 64)
			if len(t.entStr) == 0 && cap(t.entStr) > 0 {
				t.entStr = nil
				t.shrinkSharedBudget(t.memBytes())
			}
			if err := t.checkBudget(int64(newCap) * radixEntryStrBytes); err != nil {
				return err
			}
			next := make([]radixEntryStr, len(t.entStr), newCap)
			copy(next, t.entStr)
			t.entStr = next
			t.shrinkSharedBudget(t.memBytes())
		}
	case radixShapeInt64String:
		if len(t.entI64Str)+1 > cap(t.entI64Str) {
			newCap := max(cap(t.entI64Str)*2, 64)
			if len(t.entI64Str) == 0 && cap(t.entI64Str) > 0 {
				t.entI64Str = nil
				t.shrinkSharedBudget(t.memBytes())
			}
			if err := t.checkBudget(int64(newCap) * radixEntryI64StrBytes); err != nil {
				return err
			}
			next := make([]radixEntryI64Str, len(t.entI64Str), newCap)
			copy(next, t.entI64Str)
			t.entI64Str = next
			t.shrinkSharedBudget(t.memBytes())
		}
	case radixShapeInt64Int64String:
		if len(t.entI64I64Str)+1 > cap(t.entI64I64Str) {
			newCap := max(cap(t.entI64I64Str)*2, 64)
			if len(t.entI64I64Str) == 0 && cap(t.entI64I64Str) > 0 {
				t.entI64I64Str = nil
				t.shrinkSharedBudget(t.memBytes())
			}
			if err := t.checkBudget(int64(newCap) * radixEntryPairStrBytes); err != nil {
				return err
			}
			next := make([]radixEntryI64I64Str, len(t.entI64I64Str), newCap)
			copy(next, t.entI64I64Str)
			t.entI64I64Str = next
			t.shrinkSharedBudget(t.memBytes())
		}
	}
	if strAdd > 0 && len(t.strArena)+strAdd > cap(t.strArena) {
		minCap := len(t.strArena) + strAdd
		if len(t.strArena) == 0 && cap(t.strArena) > 0 {
			t.strArena = nil
			t.shrinkSharedBudget(t.memBytes())
		}
		newCap := cap(t.strArena) * 2
		if newCap < minCap {
			newCap = minCap
		}
		if newCap < minStrCap {
			newCap = minStrCap
		}
		if err := t.checkBudget(int64(newCap)); err != nil {
			if newCap > minCap {
				// When 2x doubling exceeds the budget, converge geometrically
				// toward the remaining available budget (midpoint between
				// minCap and avail) so subsequent distinct short strings do
				// not trigger O(N^2) single-string copies while still leaving
				// headroom for entry/aggregate slices; fall back to minCap if
				// shared-budget contention rejects the midpoint.
				curMem := t.memBytes()
				availCap := int64(newCap)
				if t.budgetBytes > 0 {
					if bAvail := t.budgetBytes - curMem; bAvail < availCap {
						availCap = bAvail
					}
				}
				if t.sharedBudget != nil && t.sharedBudget.maxMem > 0 {
					sAvail := t.sharedBudget.currentHeadroomBytes() + (t.sharedReserved - curMem)
					if sAvail < availCap {
						availCap = sAvail
					}
				}
				fitted := false
				if availCap > int64(minCap) {
					midCap := minCap + int((availCap-int64(minCap))/2)
					if midCap > minCap && midCap < newCap {
						if t.checkBudget(int64(midCap)) == nil {
							newCap = midCap
							fitted = true
						}
					}
				}
				if !fitted {
					if err2 := t.checkBudget(int64(minCap)); err2 == nil {
						newCap = minCap
					} else {
						return err2
					}
				}
			} else {
				return err
			}
		}
		next := make([]byte, len(t.strArena), newCap)
		copy(next, t.strArena)
		t.strArena = next
		t.shrinkSharedBudget(t.memBytes())
	}
	return nil
}

func (t *radixPartTable) nextAggCap(need int) int {
	nAggs := len(t.plan.aggs)
	minSlots := 64
	if t.budgetBytes > 0 {
		perSlot := int64(nAggs)*radixAggStateBytes + t.plan.entryStructBytes()
		if perSlot > 0 {
			if budgetSlots := int(t.budgetBytes / (perSlot * 2)); budgetSlots < minSlots {
				minSlots = max(budgetSlots, 8)
			}
		}
	}
	newCap := cap(t.aggs) * 2
	if newCap < minSlots*nAggs {
		newCap = minSlots * nAggs
	}
	if newCap < need {
		newCap = need
	}
	return newCap
}

func (t *radixPartTable) appendNewAggSlotsNoClear() {
	if t.plan.countStarOnly {
		t.counts = append(t.counts, 0)
		return
	}
	nAggs := len(t.plan.aggs)
	if nAggs == 0 {
		return
	}
	oldLen := len(t.aggs)
	newLen := oldLen + nAggs
	if newLen <= cap(t.aggs) {
		t.aggs = t.aggs[:newLen]
		return
	}
	newCap := t.nextAggCap(newLen)
	na := make([]radixAggState, newLen, newCap)
	copy(na, t.aggs)
	t.aggs = na
}

func (t *radixPartTable) appendNewAggSlots() {
	if t.plan.countStarOnly {
		t.counts = append(t.counts, 0)
		return
	}
	nAggs := len(t.plan.aggs)
	if nAggs == 0 {
		return
	}
	oldLen := len(t.aggs)
	newLen := oldLen + nAggs
	if newLen <= cap(t.aggs) {
		t.aggs = t.aggs[:newLen]
		clear(t.aggs[oldLen:newLen])
		return
	}
	newCap := t.nextAggCap(newLen)
	na := make([]radixAggState, newLen, newCap)
	copy(na, t.aggs)
	t.aggs = na
}

func (t *radixPartTable) findOrInsertI64(k int64, isNull uint8) (int, error) {
	return t.findOrInsertI64WithHash(k, isNull, radixHashInt64(k, isNull != 0, t.seed))
}

func (t *radixPartTable) findOrInsertI64WithHash(k int64, isNull uint8, h uint64) (int, error) {
	idx, isNew, err := t.findOrInsertI64ExWithHash(k, isNull, h)
	if err != nil {
		return -1, err
	}
	if isNew && !t.plan.countStarOnly && len(t.plan.aggs) > 0 {
		base := idx * len(t.plan.aggs)
		clear(t.aggs[base : base+len(t.plan.aggs)])
	}
	return idx, nil
}

func (t *radixPartTable) findOrInsertI64ExWithHash(k int64, isNull uint8, h uint64) (int, bool, error) {
	curGenHi := uint16(t.gen) << 8
	wantMeta := curGenHi | uint16(radixH2(h))
	meta := t.slotMeta
	slots := t.slots
	mask := uint64(len(meta) - 1)
	slot := h & mask
	for {
		m := meta[slot]
		if m&0xFF00 != curGenHi {
			break
		}
		if m == wantMeta {
			idx := slots[slot]
			e := &t.entI64[idx]
			if e.key == k && e.isNull == isNull {
				return int(idx), false, nil
			}
		}
		slot = (slot + 1) & mask
	}
	if t.count >= t.growAt {
		if err := t.growBuckets(); err != nil {
			return -1, false, err
		}
		curGenHi = uint16(t.gen) << 8
		wantMeta = curGenHi | uint16(radixH2(h))
		meta = t.slotMeta
		slots = t.slots
		mask = uint64(len(meta) - 1)
		slot = h & mask
		for meta[slot]&0xFF00 == curGenHi {
			slot = (slot + 1) & mask
		}
	}
	if t.budgetBytes > 0 {
		if err := t.ensureEntryBudget(0); err != nil {
			return -1, false, err
		}
	}
	idx := t.count
	t.count++
	t.entI64 = append(t.entI64, radixEntryI64{key: k, isNull: isNull})
	t.appendNewAggSlotsNoClear()
	meta[slot] = wantMeta
	slots[slot] = uint32(idx)
	return idx, true, nil
}

func (t *radixPartTable) findOrInsertPair(k0, k1 int64, nullMask uint8) (int, error) {
	return t.findOrInsertPairWithHash(k0, k1, nullMask, radixHashInt64Pair(k0, k1, nullMask, t.seed))
}

func (t *radixPartTable) findOrInsertPairWithHash(k0, k1 int64, nullMask uint8, h uint64) (int, error) {
	idx, isNew, err := t.findOrInsertPairExWithHash(k0, k1, nullMask, h)
	if err != nil {
		return -1, err
	}
	if isNew && !t.plan.countStarOnly && len(t.plan.aggs) > 0 {
		base := idx * len(t.plan.aggs)
		clear(t.aggs[base : base+len(t.plan.aggs)])
	}
	return idx, nil
}

// findOrInsertPairEx inserts or locates (k0, k1, nullMask) and reports whether
// the entry is newly created. When isNew is true and !countStarOnly, the caller
// must initialize all aggregate slots for idx (via initAggs or copy).
func (t *radixPartTable) findOrInsertPairEx(k0, k1 int64, nullMask uint8) (int, bool, error) {
	return t.findOrInsertPairExWithHash(k0, k1, nullMask, radixHashInt64Pair(k0, k1, nullMask, t.seed))
}

func (t *radixPartTable) findOrInsertPairExWithHash(k0, k1 int64, nullMask uint8, h uint64) (int, bool, error) {
	curGenHi := uint16(t.gen) << 8
	wantMeta := curGenHi | uint16(radixH2(h))
	meta := t.slotMeta
	slots := t.slots
	mask := uint64(len(meta) - 1)
	slot := h & mask
	for {
		m := meta[slot]
		if m&0xFF00 != curGenHi {
			break
		}
		if m == wantMeta {
			idx := slots[slot]
			e := &t.entPair[idx]
			if e.k0 == k0 && e.k1 == k1 && e.nullMask == nullMask {
				return int(idx), false, nil
			}
		}
		slot = (slot + 1) & mask
	}
	if t.count >= t.growAt {
		if err := t.growBuckets(); err != nil {
			return -1, false, err
		}
		curGenHi = uint16(t.gen) << 8
		wantMeta = curGenHi | uint16(radixH2(h))
		meta = t.slotMeta
		slots = t.slots
		mask = uint64(len(meta) - 1)
		slot = h & mask
		for meta[slot]&0xFF00 == curGenHi {
			slot = (slot + 1) & mask
		}
	}
	if t.budgetBytes > 0 {
		if err := t.ensureEntryBudget(0); err != nil {
			return -1, false, err
		}
	}
	idx := t.count
	t.count++
	t.entPair = append(t.entPair, radixEntryI64Pair{k0: k0, k1: k1, nullMask: nullMask})
	t.appendNewAggSlotsNoClear()
	meta[slot] = wantMeta
	slots[slot] = uint32(idx)
	return idx, true, nil
}

func (t *radixPartTable) findOrInsertStr(s []byte, isNull uint8) (int, error) {
	return t.findOrInsertStrWithHash(s, isNull, radixHashString(s, isNull != 0, t.seed))
}

func (t *radixPartTable) findOrInsertStrWithHash(s []byte, isNull uint8, h uint64) (int, error) {
	idx, isNew, err := t.findOrInsertStrExWithHash(s, isNull, h, 0, false)
	if err != nil {
		return -1, err
	}
	if isNew && !t.plan.countStarOnly && len(t.plan.aggs) > 0 {
		base := idx * len(t.plan.aggs)
		clear(t.aggs[base : base+len(t.plan.aggs)])
	}
	return idx, nil
}

func (t *radixPartTable) findOrInsertStrExWithHash(s []byte, isNull uint8, h uint64, zcOff uint64, useZC bool) (int, bool, error) {
	curGenHi := uint16(t.gen) << 8
	wantMeta := curGenHi | uint16(radixH2(h))
	meta := t.slotMeta
	slots := t.slots
	mask := uint64(len(meta) - 1)
	wantH3 := radixH3(h)
	slot := h & mask
	for {
		m := meta[slot]
		if m&0xFF00 != curGenHi {
			break
		}
		if m == wantMeta {
			idx := slots[slot]
			e := &t.entStr[idx]
			if e.h3 == wantH3 && e.isNull == isNull {
				if isNull != 0 {
					return int(idx), false, nil
				}
				if e.isDictRef != 0 {
					existing := resolveRadixDictRef(t.dictRefs, e.off)
					if len(existing) == len(s) && (len(s) == 0 || bytes.Equal(existing, s)) {
						return int(idx), false, nil
					}
				} else if int(e.length) == len(s) && bytes.Equal(t.entryStrBytes(e.off, e.length, 0), s) {
					return int(idx), false, nil
				}
			}
		}
		slot = (slot + 1) & mask
	}
	if t.count >= t.growAt {
		if err := t.growBuckets(); err != nil {
			return -1, false, err
		}
		curGenHi = uint16(t.gen) << 8
		wantMeta = curGenHi | uint16(radixH2(h))
		meta = t.slotMeta
		slots = t.slots
		mask = uint64(len(meta) - 1)
		slot = h & mask
		for meta[slot]&0xFF00 == curGenHi {
			slot = (slot + 1) & mask
		}
	}
	strAdd := 0
	if isNull == 0 && !useZC {
		strAdd = len(s)
	}
	if t.budgetBytes > 0 {
		if err := t.ensureEntryBudget(strAdd); err != nil {
			return -1, false, err
		}
	}
	idx := t.count
	t.count++
	var off uint64
	var length uint32
	if isNull == 0 {
		length = uint32(len(s))
		if useZC {
			if length > 0 {
				off = zcOff
			}
		} else {
			off = uint64(len(t.strArena))
			t.strArena = append(t.strArena, s...)
		}
	}
	t.entStr = append(t.entStr, radixEntryStr{off: off, length: length, h3: wantH3, isNull: isNull})
	t.appendNewAggSlotsNoClear()
	meta[slot] = wantMeta
	slots[slot] = uint32(idx)
	return idx, true, nil
}

func (t *radixPartTable) findOrInsertI64Str(k0 int64, s []byte, nullMask uint8) (int, error) {
	return t.findOrInsertI64StrWithHash(k0, s, nullMask, radixHashInt64String(k0, s, nullMask, t.seed))
}

func (t *radixPartTable) findOrInsertI64StrWithHash(k0 int64, s []byte, nullMask uint8, h uint64) (int, error) {
	idx, isNew, err := t.findOrInsertI64StrExWithHash(k0, s, nullMask, h, 0, false)
	if err != nil {
		return -1, err
	}
	if isNew && !t.plan.countStarOnly && len(t.plan.aggs) > 0 {
		base := idx * len(t.plan.aggs)
		clear(t.aggs[base : base+len(t.plan.aggs)])
	}
	return idx, nil
}

func (t *radixPartTable) findOrInsertI64StrExWithHash(k0 int64, s []byte, nullMask uint8, h uint64, zcOff uint64, useZC bool) (int, bool, error) {
	curGenHi := uint16(t.gen) << 8
	wantMeta := curGenHi | uint16(radixH2(h))
	meta := t.slotMeta
	slots := t.slots
	mask := uint64(len(meta) - 1)
	slot := h & mask
	for {
		m := meta[slot]
		if m&0xFF00 != curGenHi {
			break
		}
		if m == wantMeta {
			idx := slots[slot]
			e := &t.entI64Str[idx]
			if e.k0 == k0 && e.nullMask == nullMask {
				if nullMask&2 != 0 {
					return int(idx), false, nil
				}
				if e.isDictRef != 0 {
					existing := resolveRadixDictRef(t.dictRefs, e.off)
					if len(existing) == len(s) && (len(s) == 0 || bytes.Equal(existing, s)) {
						return int(idx), false, nil
					}
				} else if int(e.length) == len(s) && bytes.Equal(t.entryStrBytes(e.off, e.length, 0), s) {
					return int(idx), false, nil
				}
			}
		}
		slot = (slot + 1) & mask
	}
	if t.count >= t.growAt {
		if err := t.growBuckets(); err != nil {
			return -1, false, err
		}
		curGenHi = uint16(t.gen) << 8
		wantMeta = curGenHi | uint16(radixH2(h))
		meta = t.slotMeta
		slots = t.slots
		mask = uint64(len(meta) - 1)
		slot = h & mask
		for meta[slot]&0xFF00 == curGenHi {
			slot = (slot + 1) & mask
		}
	}
	strAdd := 0
	if nullMask&2 == 0 && !useZC {
		strAdd = len(s)
	}
	if t.budgetBytes > 0 {
		if err := t.ensureEntryBudget(strAdd); err != nil {
			return -1, false, err
		}
	}
	idx := t.count
	t.count++
	var off uint64
	var length uint32
	if nullMask&2 == 0 {
		length = uint32(len(s))
		if useZC {
			if length > 0 {
				off = zcOff
			}
		} else {
			off = uint64(len(t.strArena))
			t.strArena = append(t.strArena, s...)
		}
	}
	t.entI64Str = append(t.entI64Str, radixEntryI64Str{k0: k0, off: off, length: length, nullMask: nullMask})
	t.appendNewAggSlotsNoClear()
	meta[slot] = wantMeta
	slots[slot] = uint32(idx)
	return idx, true, nil
}

func (t *radixPartTable) findOrInsertI64I64Str(k0, k1 int64, s []byte, nullMask uint8) (int, error) {
	return t.findOrInsertI64I64StrWithHash(k0, k1, s, nullMask, radixHashInt64Int64String(k0, k1, s, nullMask, t.seed))
}

func (t *radixPartTable) findOrInsertI64I64StrWithHash(k0, k1 int64, s []byte, nullMask uint8, h uint64) (int, error) {
	idx, isNew, err := t.findOrInsertI64I64StrExWithHash(k0, k1, s, nullMask, h, 0, false)
	if err != nil {
		return -1, err
	}
	if isNew && !t.plan.countStarOnly && len(t.plan.aggs) > 0 {
		base := idx * len(t.plan.aggs)
		clear(t.aggs[base : base+len(t.plan.aggs)])
	}
	return idx, nil
}

func (t *radixPartTable) findOrInsertI64I64StrExWithHash(k0, k1 int64, s []byte, nullMask uint8, h uint64, zcOff uint64, useZC bool) (int, bool, error) {
	curGenHi := uint16(t.gen) << 8
	wantMeta := curGenHi | uint16(radixH2(h))
	meta := t.slotMeta
	slots := t.slots
	mask := uint64(len(meta) - 1)
	slot := h & mask
	for {
		m := meta[slot]
		if m&0xFF00 != curGenHi {
			break
		}
		if m == wantMeta {
			idx := slots[slot]
			e := &t.entI64I64Str[idx]
			if e.k0 == k0 && e.k1 == k1 && e.nullMask == nullMask {
				if nullMask&4 != 0 {
					return int(idx), false, nil
				}
				if e.isDictRef != 0 {
					existing := resolveRadixDictRef(t.dictRefs, e.off)
					if len(existing) == len(s) && (len(s) == 0 || bytes.Equal(existing, s)) {
						return int(idx), false, nil
					}
				} else if int(e.length) == len(s) && bytes.Equal(t.entryStrBytes(e.off, e.length, 0), s) {
					return int(idx), false, nil
				}
			}
		}
		slot = (slot + 1) & mask
	}
	if t.count >= t.growAt {
		if err := t.growBuckets(); err != nil {
			return -1, false, err
		}
		curGenHi = uint16(t.gen) << 8
		wantMeta = curGenHi | uint16(radixH2(h))
		meta = t.slotMeta
		slots = t.slots
		mask = uint64(len(meta) - 1)
		slot = h & mask
		for meta[slot]&0xFF00 == curGenHi {
			slot = (slot + 1) & mask
		}
	}
	strAdd := 0
	if nullMask&4 == 0 && !useZC {
		strAdd = len(s)
	}
	if t.budgetBytes > 0 {
		if err := t.ensureEntryBudget(strAdd); err != nil {
			return -1, false, err
		}
	}
	idx := t.count
	t.count++
	var off uint64
	var length uint32
	if nullMask&4 == 0 {
		length = uint32(len(s))
		if useZC {
			if length > 0 {
				off = zcOff
			}
		} else {
			off = uint64(len(t.strArena))
			t.strArena = append(t.strArena, s...)
		}
	}
	t.entI64I64Str = append(t.entI64I64Str, radixEntryI64I64Str{k0: k0, k1: k1, off: off, length: length, nullMask: nullMask})
	t.appendNewAggSlotsNoClear()
	meta[slot] = wantMeta
	slots[slot] = uint32(idx)
	return idx, true, nil
}

// initAggs initializes every aggregate slot for a brand-new group entryIdx
// without requiring the caller to pre-zero t.aggs[base:base+numAggs].
func (t *radixPartTable) initAggs(entryIdx int, nullMask uint64, vals []uint64) {
	numAggs := len(t.plan.aggs)
	if numAggs == 0 {
		return
	}
	base := entryIdx * numAggs
	aggs := t.aggs[base : base+numAggs]
	if t.plan.aggFastKind != radixAggFastNone && nullMask&t.plan.allAggNullMask == 0 {
		initAggsAllIntNoNull(aggs, t.plan.aggs, vals)
		return
	}
	initAggsSlice(aggs, t.plan.aggs, nullMask, vals, t.semantics)
}

func initAggsAllIntNoNull(aggs []radixAggState, specs []radixAggSpec, vals []uint64) {
	for ai, spec := range specs {
		switch spec.op {
		case AggCountStar, AggCount:
			aggs[ai] = radixAggState{count: 1}
		case AggSum, AggAvg:
			v := int64(vals[spec.valPos])
			aggs[ai] = radixAggState{count: 1, i64: v, hi: v >> 63}
		case AggMin, AggMax:
			aggs[ai] = radixAggState{count: 1, i64: int64(vals[spec.valPos])}
		default:
			aggs[ai] = radixAggState{}
		}
	}
}

func initAggsSlice(aggs []radixAggState, specs []radixAggSpec, nullMask uint64, vals []uint64, sem NullSemantics) {
	for ai, spec := range specs {
		if spec.op == AggCountStar {
			aggs[ai] = radixAggState{count: 1}
			continue
		}
		if nullMask&spec.nullBit != 0 {
			aggs[ai] = radixAggState{}
			continue
		}
		if spec.op == AggCount {
			aggs[ai] = radixAggState{count: 1}
			continue
		}
		raw := vals[spec.valPos]
		if !spec.isFloat {
			v := int64(raw)
			switch spec.op {
			case AggSum, AggAvg:
				aggs[ai] = radixAggState{count: 1, i64: v, hi: v >> 63}
			case AggMin, AggMax:
				aggs[ai] = radixAggState{count: 1, i64: v}
			default:
				aggs[ai] = radixAggState{}
			}
		} else {
			f := math.Float64frombits(raw)
			switch spec.op {
			case AggSum, AggAvg:
				if sem == NullSemanticsMongo || !math.IsNaN(f) {
					aggs[ai] = radixAggState{count: 1, i64: int64(raw)}
				} else {
					aggs[ai] = radixAggState{}
				}
			case AggMin, AggMax:
				aggs[ai] = radixAggState{count: 1, i64: int64(raw)}
			default:
				aggs[ai] = radixAggState{}
			}
		}
	}
}

func updateAggsAllIntNoNull(aggs []radixAggState, specs []radixAggSpec, vals []uint64) {
	for ai, spec := range specs {
		st := &aggs[ai]
		switch spec.op {
		case AggCountStar, AggCount:
			st.count++
		case AggSum, AggAvg:
			raw := vals[spec.valPos]
			v := int64(raw)
			prev := uint64(st.i64)
			next := prev + raw
			st.i64 = int64(next)
			if next < prev {
				st.hi++
			}
			st.hi += v >> 63
			st.count++
		case AggMin:
			v := int64(vals[spec.valPos])
			if st.count == 0 || v < st.i64 {
				st.i64 = v
			}
			st.count++
		case AggMax:
			v := int64(vals[spec.valPos])
			if st.count == 0 || v > st.i64 {
				st.i64 = v
			}
			st.count++
		}
	}
}

func (t *radixPartTable) updateAggs(entryIdx int, nullMask uint64, vals []uint64) {
	numAggs := len(t.plan.aggs)
	if numAggs == 0 {
		return
	}
	base := entryIdx * numAggs
	aggs := t.aggs[base : base+numAggs]
	if t.plan.aggFastKind != radixAggFastNone && nullMask&t.plan.allAggNullMask == 0 {
		updateAggsAllIntNoNull(aggs, t.plan.aggs, vals)
		return
	}
	updateAggsSlice(aggs, t.plan.aggs, nullMask, vals, t.semantics)
}

func updateAggsSlice(aggs []radixAggState, specs []radixAggSpec, nullMask uint64, vals []uint64, sem NullSemantics) {
	for ai, spec := range specs {
		st := &aggs[ai]
		if spec.op == AggCountStar {
			st.count++
			continue
		}
		if nullMask&spec.nullBit != 0 {
			continue
		}
		if spec.op == AggCount {
			st.count++
			continue
		}
		raw := vals[spec.valPos]
		if !spec.isFloat {
			v := int64(raw)
			switch spec.op {
			case AggSum, AggAvg:
				prev := uint64(st.i64)
				next := prev + raw
				st.i64 = int64(next)
				if next < prev {
					st.hi++
				}
				st.hi += v >> 63
				st.count++
			case AggMin:
				if st.count == 0 || v < st.i64 {
					st.i64 = v
				}
				st.count++
			case AggMax:
				if st.count == 0 || v > st.i64 {
					st.i64 = v
				}
				st.count++
			}
		} else {
			f := math.Float64frombits(raw)
			switch spec.op {
			case AggSum, AggAvg:
				if sem == NullSemanticsMongo || !math.IsNaN(f) {
					cur := math.Float64frombits(uint64(st.i64))
					if st.count == 0 {
						cur = 0
					}
					st.i64 = int64(math.Float64bits(cur + f))
					st.count++
				}
			case AggMin:
				if st.count == 0 {
					st.i64 = int64(raw)
				} else {
					cur := math.Float64frombits(uint64(st.i64))
					if f == f && cur == cur {
						if f < cur {
							st.i64 = int64(raw)
						}
					} else if cmp, ok := CompareValues(Float64Value(f), Float64Value(cur), sem); ok && cmp < 0 {
						st.i64 = int64(raw)
					}
				}
				st.count++
			case AggMax:
				if st.count == 0 {
					st.i64 = int64(raw)
				} else {
					cur := math.Float64frombits(uint64(st.i64))
					if f == f && cur == cur {
						if f > cur {
							st.i64 = int64(raw)
						}
					} else if cmp, ok := CompareValues(Float64Value(f), Float64Value(cur), sem); ok && cmp > 0 {
						st.i64 = int64(raw)
					}
				}
				st.count++
			}
		}
	}
}

func (t *radixPartTable) mergeAggStates(entryIdx int, src []radixAggState) {
	numAggs := len(t.plan.aggs)
	if numAggs == 0 {
		return
	}
	base := entryIdx * numAggs
	dsts := t.aggs[base : base+numAggs]
	sem := t.semantics
	for ai, spec := range t.plan.aggs {
		s := src[ai]
		if s.count == 0 {
			continue
		}
		d := &dsts[ai]
		switch spec.op {
		case AggCountStar, AggCount:
			d.count += s.count
		case AggSum, AggAvg:
			if !spec.isFloat {
				lo, carry := bits.Add64(uint64(d.i64), uint64(s.i64), 0)
				d.i64 = int64(lo)
				d.hi += s.hi + int64(carry)
				d.count += s.count
			} else {
				if d.count == 0 {
					d.i64 = s.i64
					d.count = s.count
				} else {
					cur := math.Float64frombits(uint64(d.i64))
					add := math.Float64frombits(uint64(s.i64))
					d.i64 = int64(math.Float64bits(cur + add))
					d.count += s.count
				}
			}
		case AggMin:
			if !spec.isFloat {
				if d.count == 0 || s.i64 < d.i64 {
					d.i64 = s.i64
				}
				d.count += s.count
			} else {
				if d.count == 0 {
					d.i64 = s.i64
				} else {
					f := math.Float64frombits(uint64(s.i64))
					cur := math.Float64frombits(uint64(d.i64))
					if f == f && cur == cur {
						if f < cur {
							d.i64 = s.i64
						}
					} else if cmp, ok := CompareValues(Float64Value(f), Float64Value(cur), sem); ok && cmp < 0 {
						d.i64 = s.i64
					}
				}
				d.count += s.count
			}
		case AggMax:
			if !spec.isFloat {
				if d.count == 0 || s.i64 > d.i64 {
					d.i64 = s.i64
				}
				d.count += s.count
			} else {
				if d.count == 0 {
					d.i64 = s.i64
				} else {
					f := math.Float64frombits(uint64(s.i64))
					cur := math.Float64frombits(uint64(d.i64))
					if f == f && cur == cur {
						if f > cur {
							d.i64 = s.i64
						}
					} else if cmp, ok := CompareValues(Float64Value(f), Float64Value(cur), sem); ok && cmp > 0 {
						d.i64 = s.i64
					}
				}
				d.count += s.count
			}
		}
	}
}

func writePreAggStates(dst []byte, aggs []radixAggSpec, states []radixAggState) int {
	off := 0
	for ai, spec := range aggs {
		st := states[ai]
		binary.LittleEndian.PutUint64(dst[off:], uint64(st.count))
		off += 8
		if spec.wireBytes >= 16 {
			binary.LittleEndian.PutUint64(dst[off:], uint64(st.i64))
			off += 8
		}
		if spec.wireBytes == 24 {
			binary.LittleEndian.PutUint64(dst[off:], uint64(st.hi))
			off += 8
		}
	}
	return off
}

func readPreAggStates(src []byte, aggs []radixAggSpec, dst []radixAggState) int {
	off := 0
	for ai, spec := range aggs {
		cnt := int64(binary.LittleEndian.Uint64(src[off:]))
		off += 8
		var i64Val, hiVal int64
		if spec.wireBytes >= 16 {
			i64Val = int64(binary.LittleEndian.Uint64(src[off:]))
			off += 8
		}
		if spec.wireBytes == 24 {
			hiVal = int64(binary.LittleEndian.Uint64(src[off:]))
			off += 8
		}
		dst[ai] = radixAggState{count: cnt, i64: i64Val, hi: hiVal}
	}
	return off
}

func readPreAggStatesWords(src []uint64, aggs []radixAggSpec, dst []radixAggState) int {
	wi := 0
	for ai, spec := range aggs {
		cnt := int64(src[wi])
		wi++
		var i64Val, hiVal int64
		if spec.wireBytes >= 16 {
			i64Val = int64(src[wi])
			wi++
		}
		if spec.wireBytes == 24 {
			hiVal = int64(src[wi])
			wi++
		}
		dst[ai] = radixAggState{count: cnt, i64: i64Val, hi: hiVal}
	}
	return wi
}

func (t *radixPartTable) prepareInsertSlow(h uint64, strAdd int, slotOut *uint64, wantMetaOut *uint16) error {
	if t.count >= t.growAt {
		if err := t.growBuckets(); err != nil {
			return err
		}
		curGenHi := uint16(t.gen) << 8
		*wantMetaOut = curGenHi | uint16(radixH2(h))
		meta := t.slotMeta
		mask := uint64(len(meta) - 1)
		slot := h & mask
		for meta[slot]&0xFF00 == curGenHi {
			slot = (slot + 1) & mask
		}
		*slotOut = slot
	}
	if t.budgetBytes > 0 {
		return t.ensureEntryBudget(strAdd)
	}
	return nil
}

func (t *radixPartTable) consumeChunk(ctx context.Context, chunk []byte) error {
	switch t.plan.shape {
	case radixShapeInt64:
		return t.consumeChunkInt64(ctx, chunk)
	case radixShapeInt64Pair:
		return t.consumeChunkInt64Pair(ctx, chunk)
	case radixShapeString:
		return t.consumeChunkString(ctx, chunk)
	case radixShapeInt64String:
		return t.consumeChunkI64Str(ctx, chunk)
	case radixShapeInt64Int64String:
		return t.consumeChunkI64I64Str(ctx, chunk)
	}
	return nil
}

func (t *radixPartTable) consumeChunkInt64Flat(ctx context.Context, chunk []byte) error {
	words, err := t.decodeChunkWords(chunk)
	if err != nil {
		return err
	}
	wn := len(words)
	if wn == 0 {
		return nil
	}
	tbl := t.flatI64
	tblBase := unsafe.Pointer(unsafe.SliceData(tbl))
	mask := uint64(len(tbl) - 1)
	growAt := t.growAt
	nonNullCount := t.flatNonNullCount
	totalCount := t.count
	flatNullCount := t.flatNullCount
	maxCountStar := uint64(t.maxCountStar)
	seed := t.seed
	preBitMask := uint64(byte(t.plan.preAggBit)) << 56
	const rawFlagMask uint64 = uint64(radixRawI64BlockFlag) << 56
	const slotSize = unsafe.Sizeof(radixFlatI64Slot{})

	syncOut := func() {
		t.count = totalCount
		t.flatNonNullCount = nonNullCount
		t.flatNullCount = flatNullCount
		if totalCount > 0 && maxCountStar == 0 {
			maxCountStar = 1
		}
		t.maxCountStar = int64(maxCountStar)
		t.allSingleRow = maxCountStar <= 1
	}

	wi := 0
	stdIter := 0
	for wi < wn {
		hdr := words[wi]
		if hdr&rawFlagMask != 0 {
			nKeys := int(hdr & radixHashPayloadMask)
			wi++
			keys := words[wi : wi+nKeys]
			wi += nKeys
			if nKeys == 0 {
				continue
			}
			if seed == 0 {
				for blk := 0; blk < nKeys; blk += 4096 {
					if err := ctx.Err(); err != nil {
						syncOut()
						return err
					}
					blkEnd := min(blk+4096, nKeys)
					_ = keys[blkEnd-1]
					j := blk
					for j < blkEnd {
						// 4-way unrolled key load + hash computation to hide fmix64
						// latency and overlap direct-addressed 16-byte slot probes
						// when at least 4 inserts remain before growAt.
						for j+3 < blkEnd && nonNullCount+4 <= growAt {
							k0 := int64(keys[j])
							k1 := int64(keys[j+1])
							k2 := int64(keys[j+2])
							k3 := int64(keys[j+3])
							h0 := fmix64(uint64(k0))
							h1 := fmix64(uint64(k1))
							h2 := fmix64(uint64(k2))
							h3 := fmix64(uint64(k3))

							slot := h0 & mask
							for {
								s := (*radixFlatI64Slot)(unsafe.Add(tblBase, uintptr(slot)*slotSize))
								c := s.count
								if c == 0 {
									s.key = k0
									s.count = 1
									nonNullCount++
									totalCount++
									break
								}
								if s.key == k0 {
									c++
									s.count = c
									if c > maxCountStar {
										maxCountStar = c
									}
									break
								}
								slot = (slot + 1) & mask
							}

							slot = h1 & mask
							for {
								s := (*radixFlatI64Slot)(unsafe.Add(tblBase, uintptr(slot)*slotSize))
								c := s.count
								if c == 0 {
									s.key = k1
									s.count = 1
									nonNullCount++
									totalCount++
									break
								}
								if s.key == k1 {
									c++
									s.count = c
									if c > maxCountStar {
										maxCountStar = c
									}
									break
								}
								slot = (slot + 1) & mask
							}

							slot = h2 & mask
							for {
								s := (*radixFlatI64Slot)(unsafe.Add(tblBase, uintptr(slot)*slotSize))
								c := s.count
								if c == 0 {
									s.key = k2
									s.count = 1
									nonNullCount++
									totalCount++
									break
								}
								if s.key == k2 {
									c++
									s.count = c
									if c > maxCountStar {
										maxCountStar = c
									}
									break
								}
								slot = (slot + 1) & mask
							}

							slot = h3 & mask
							for {
								s := (*radixFlatI64Slot)(unsafe.Add(tblBase, uintptr(slot)*slotSize))
								c := s.count
								if c == 0 {
									s.key = k3
									s.count = 1
									nonNullCount++
									totalCount++
									break
								}
								if s.key == k3 {
									c++
									s.count = c
									if c > maxCountStar {
										maxCountStar = c
									}
									break
								}
								slot = (slot + 1) & mask
							}
							j += 4
						}
						for j < blkEnd {
							k := int64(keys[j])
							h := fmix64(uint64(k))
							slot := h & mask
							for {
								s := (*radixFlatI64Slot)(unsafe.Add(tblBase, uintptr(slot)*slotSize))
								c := s.count
								if c == 0 {
									if nonNullCount >= growAt {
										t.flatNonNullCount = nonNullCount
										t.count = totalCount
										tbl = nil
										tblBase = nil
										if err := t.growFlatI64(); err != nil {
											syncOut()
											return err
										}
										tbl = t.flatI64
										tblBase = unsafe.Pointer(unsafe.SliceData(tbl))
										mask = uint64(len(tbl) - 1)
										growAt = t.growAt
										slot = h & mask
										for {
											s = (*radixFlatI64Slot)(unsafe.Add(tblBase, uintptr(slot)*slotSize))
											if s.count == 0 {
												break
											}
											slot = (slot + 1) & mask
										}
									}
									s.key = k
									s.count = 1
									nonNullCount++
									totalCount++
									break
								}
								if s.key == k {
									c++
									s.count = c
									if c > maxCountStar {
										maxCountStar = c
									}
									break
								}
								slot = (slot + 1) & mask
							}
							j++
							if nonNullCount+4 <= growAt && j+3 < blkEnd {
								break
							}
						}
					}
				}
			} else {
				for blk := 0; blk < nKeys; blk += 4096 {
					if err := ctx.Err(); err != nil {
						syncOut()
						return err
					}
					blkEnd := min(blk+4096, nKeys)
					for j := blk; j < blkEnd; j++ {
						k := int64(keys[j])
						h := fmix64(uint64(k) ^ seed)
						slot := h & mask
						for {
							s := (*radixFlatI64Slot)(unsafe.Add(tblBase, uintptr(slot)*slotSize))
							c := s.count
							if c == 0 {
								if nonNullCount >= growAt {
									t.flatNonNullCount = nonNullCount
									t.count = totalCount
									tbl = nil
									tblBase = nil
									if err := t.growFlatI64(); err != nil {
										syncOut()
										return err
									}
									tbl = t.flatI64
									tblBase = unsafe.Pointer(unsafe.SliceData(tbl))
									mask = uint64(len(tbl) - 1)
									growAt = t.growAt
									slot = h & mask
									for {
										s = (*radixFlatI64Slot)(unsafe.Add(tblBase, uintptr(slot)*slotSize))
										if s.count == 0 {
											break
										}
										slot = (slot + 1) & mask
									}
								}
								s.key = k
								s.count = 1
								nonNullCount++
								totalCount++
								break
							}
							if s.key == k {
								c++
								s.count = c
								if c > maxCountStar {
									maxCountStar = c
								}
								break
							}
							slot = (slot + 1) & mask
						}
					}
				}
			}
			continue
		}

		// Standard 16B or pre-aggregated 24B record (including NULLs).
		if stdIter&1023 == 0 {
			if err := ctx.Err(); err != nil {
				syncOut()
				return err
			}
		}
		stdIter++
		isNull := uint8((hdr >> 56) & 1)
		isPre := preBitMask != 0 && hdr&preBitMask != 0
		k0 := int64(words[wi+1])
		var rowCnt uint64 = 1
		if isPre {
			rowCnt = words[wi+2]
			wi += 3
		} else {
			wi += 2
		}
		if rowCnt == 0 {
			continue
		}
		if isNull != 0 {
			if flatNullCount == 0 {
				totalCount++
			}
			flatNullCount += rowCnt
			if flatNullCount > maxCountStar {
				maxCountStar = flatNullCount
			}
			continue
		}
		h := fmix64(uint64(k0) ^ seed)
		slot := h & mask
		for {
			s := (*radixFlatI64Slot)(unsafe.Add(tblBase, uintptr(slot)*slotSize))
			c := s.count
			if c == 0 {
				if nonNullCount >= growAt {
					t.flatNonNullCount = nonNullCount
					t.count = totalCount
					tbl = nil
					tblBase = nil
					if err := t.growFlatI64(); err != nil {
						syncOut()
						return err
					}
					tbl = t.flatI64
					tblBase = unsafe.Pointer(unsafe.SliceData(tbl))
					mask = uint64(len(tbl) - 1)
					growAt = t.growAt
					slot = h & mask
					for {
						s = (*radixFlatI64Slot)(unsafe.Add(tblBase, uintptr(slot)*slotSize))
						if s.count == 0 {
							break
						}
						slot = (slot + 1) & mask
					}
				}
				s.key = k0
				s.count = rowCnt
				nonNullCount++
				totalCount++
				if rowCnt > maxCountStar {
					maxCountStar = rowCnt
				}
				break
			}
			if s.key == k0 {
				c += rowCnt
				s.count = c
				if c > maxCountStar {
					maxCountStar = c
				}
				break
			}
			slot = (slot + 1) & mask
		}
	}
	syncOut()
	return nil
}

func (t *radixPartTable) consumeChunkInt64(ctx context.Context, chunk []byte) error {
	if t.plan.useFlatI64Table() && len(t.flatI64) > 0 {
		return t.consumeChunkInt64Flat(ctx, chunk)
	}
	words, err := t.decodeChunkWords(chunk)
	if err != nil {
		return err
	}
	wn := len(words)
	if wn == 0 {
		return nil
	}
	p := t.plan
	packHdr := p.packHashMask
	keyOffW := p.keyOffset >> 3
	preFlag := byte(p.preAggBit)
	preFixedW := p.preAggFixedBytes >> 3
	fixedW := p.fixedBytes >> 3
	wi := 0
	rowIter := 0

	curGenHi := uint16(t.gen) << 8
	meta := t.slotMeta
	slots := t.slots
	mask := uint64(len(meta) - 1)
	growAt := t.growAt
	count := t.count
	budgetBytes := t.budgetBytes
	entI64 := t.entI64
	allSingleRow := t.allSingleRow

	if p.countStarOnly {
		counts := t.counts
		maxCountStar := t.maxCountStar
		syncOut := func() {
			t.count = count
			t.entI64 = entI64
			t.counts = counts
			t.allSingleRow = allSingleRow
			if count > 0 && maxCountStar == 0 {
				maxCountStar = 1
			}
			t.maxCountStar = maxCountStar
		}
		if packHdr && keyOffW == 1 && fixedW == 2 && preFixedW == 3 {
			preBitMask := uint64(preFlag) << 56
			for wi < wn {
				if err := ctx.Err(); err != nil {
					syncOut()
					return err
				}
				blkEnd := wi + 8192
				if blkEnd > wn {
					blkEnd = wn
				}
				for wi < blkEnd {
					h := words[wi]
					k0 := int64(words[wi+1])
					var rowCnt int64 = 1
					isPre := preBitMask != 0 && h&preBitMask != 0
					if isPre {
						rowCnt = int64(words[wi+2])
						wi += 3
					} else {
						wi += 2
					}
					isNull := uint8((h >> 56) & 1)
					wantMeta := curGenHi | uint16(radixH2(h))
					slot := h & mask
					found := -1
					for {
						m := meta[slot]
						if m&0xFF00 != curGenHi {
							break
						}
						if m == wantMeta {
							idx := slots[slot]
							e := &entI64[idx]
							if e.key == k0 && e.isNull == isNull {
								found = int(idx)
								break
							}
						}
						slot = (slot + 1) & mask
					}
					if found >= 0 {
						allSingleRow = false
						c := counts[found] + rowCnt
						counts[found] = c
						if c > maxCountStar {
							maxCountStar = c
						}
						continue
					}
					if count >= growAt || (budgetBytes > 0 && (count >= cap(entI64) || count >= cap(counts))) {
						t.count = count
						t.entI64 = entI64
						t.counts = counts
						// Release fast-path aliases BEFORE prepareInsertSlow so t
						// is the sole owner during growth/refund, then reload on
						// both success and failure so syncOut never resurrects
						// pre-growth slices.
						meta = nil
						slots = nil
						entI64 = nil
						counts = nil
						prepErr := t.prepareInsertSlow(h, 0, &slot, &wantMeta)
						curGenHi = uint16(t.gen) << 8
						meta = t.slotMeta
						slots = t.slots
						mask = uint64(len(meta) - 1)
						growAt = t.growAt
						entI64 = t.entI64
						counts = t.counts
						if prepErr != nil {
							syncOut()
							return prepErr
						}
					}
					idx := count
					count++
					if idx < cap(entI64) {
						entI64 = entI64[:idx+1]
						entI64[idx] = radixEntryI64{key: k0, isNull: isNull}
					} else {
						entI64 = append(entI64, radixEntryI64{key: k0, isNull: isNull})
					}
					if idx < cap(counts) {
						counts = counts[:idx+1]
						counts[idx] = rowCnt
					} else {
						counts = append(counts, rowCnt)
					}
					meta[slot] = wantMeta
					slots[slot] = uint32(idx)
					if isPre {
						if rowCnt != 1 {
							allSingleRow = false
						}
						if rowCnt > maxCountStar {
							maxCountStar = rowCnt
						}
					}
				}
			}
			syncOut()
			return nil
		}
		for wi < wn {
			if rowIter&1023 == 0 {
				if err := ctx.Err(); err != nil {
					syncOut()
					return err
				}
			}
			rowIter++
			var recMask, h uint64
			if packHdr {
				hdr := words[wi]
				recMask = hdr >> 56
				h = hdr
			} else {
				recMask = words[wi]
				h = words[wi+1]
			}
			var k0 int64
			var rowCnt int64 = 1
			isPre := preFlag != 0 && byte(recMask)&preFlag != 0
			if isPre {
				_ = words[wi+preFixedW-1]
				k0 = int64(words[wi+keyOffW])
				rowCnt = int64(words[wi+keyOffW+1])
				wi += preFixedW
			} else {
				_ = words[wi+fixedW-1]
				k0 = int64(words[wi+keyOffW])
				wi += fixedW
			}
			isNull := uint8(recMask & 1)
			wantMeta := curGenHi | uint16(radixH2(h))
			slot := h & mask
			found := -1
			for {
				m := meta[slot]
				if m&0xFF00 != curGenHi {
					break
				}
				if m == wantMeta {
					idx := slots[slot]
					e := &entI64[idx]
					if e.key == k0 && e.isNull == isNull {
						found = int(idx)
						break
					}
				}
				slot = (slot + 1) & mask
			}
			if found >= 0 {
				allSingleRow = false
				c := counts[found] + rowCnt
				counts[found] = c
				if c > maxCountStar {
					maxCountStar = c
				}
				continue
			}
			if count >= growAt || (budgetBytes > 0 && (count >= cap(entI64) || count >= cap(counts))) {
				t.count = count
				t.entI64 = entI64
				t.counts = counts
				meta = nil
				slots = nil
				entI64 = nil
				counts = nil
				prepErr := t.prepareInsertSlow(h, 0, &slot, &wantMeta)
				curGenHi = uint16(t.gen) << 8
				meta = t.slotMeta
				slots = t.slots
				mask = uint64(len(meta) - 1)
				growAt = t.growAt
				entI64 = t.entI64
				counts = t.counts
				if prepErr != nil {
					syncOut()
					return prepErr
				}
			}
			idx := count
			count++
			if idx < cap(entI64) {
				entI64 = entI64[:idx+1]
				entI64[idx] = radixEntryI64{key: k0, isNull: isNull}
			} else {
				entI64 = append(entI64, radixEntryI64{key: k0, isNull: isNull})
			}
			if idx < cap(counts) {
				counts = counts[:idx+1]
				counts[idx] = rowCnt
			} else {
				counts = append(counts, rowCnt)
			}
			meta[slot] = wantMeta
			slots[slot] = uint32(idx)
			if isPre {
				if rowCnt != 1 {
					allSingleRow = false
				}
				if rowCnt > maxCountStar {
					maxCountStar = rowCnt
				}
			}
		}
		syncOut()
		return nil
	}

	var valStack [8]uint64
	var valBuf []uint64
	if p.valInputCount <= len(valStack) {
		valBuf = valStack[:p.valInputCount]
	} else {
		valBuf = t.valBufScratch[:p.valInputCount]
	}
	var stateStack [8]radixAggState
	var states []radixAggState
	numAggs := len(p.aggs)
	if numAggs > 0 && p.supportsLocalPreAgg {
		if numAggs <= len(stateStack) {
			states = stateStack[:numAggs]
		} else {
			if cap(t.aggStateScratch) < numAggs {
				oldBytes := int64(cap(t.aggStateScratch)) * radixAggStateBytes
				newBytes := int64(numAggs) * radixAggStateBytes
				if t.budgetBytes > 0 && t.memBytes()-oldBytes+newBytes > t.budgetBytes {
					return errRadixPartitionTooLarge
				}
				if err := t.ensureSharedBudget(t.memBytes() - oldBytes + newBytes); err != nil {
					return err
				}
				t.aggStateScratch = nil
				t.aggStateScratch = make([]radixAggState, numAggs)
			}
			states = t.aggStateScratch[:numAggs]
		}
	}

	valStartW := keyOffW + 1
	aggs := t.aggs
	aggFastKind := p.aggFastKind
	allAggNullMask := p.allAggNullMask
	vp1 := p.fastValPos[1]
	vp2 := p.fastValPos[2]
	specs := p.aggs
	sem := t.semantics
	syncOut := func() {
		t.count = count
		t.entI64 = entI64
		t.aggs = aggs
		t.allSingleRow = allSingleRow
	}

	for wi < wn {
		if rowIter&1023 == 0 {
			if err := ctx.Err(); err != nil {
				syncOut()
				return err
			}
		}
		rowIter++
		recWi := wi
		var recMask, h uint64
		if packHdr {
			hdr := words[wi]
			recMask = hdr >> 56
			h = hdr
		} else {
			recMask = words[wi]
			h = words[wi+1]
		}
		if preFlag != 0 && byte(recMask)&preFlag != 0 {
			_ = words[wi+preFixedW-1]
			k0 := int64(words[wi+keyOffW])
			readPreAggStatesWords(words[wi+valStartW:], specs, states)
			wi += preFixedW
			allSingleRow = false
			syncOut()
			idx, isNew, err := t.findOrInsertI64ExWithHash(k0, uint8(recMask&1), h)
			if err != nil {
				return err
			}
			curGenHi = uint16(t.gen) << 8
			meta = t.slotMeta
			slots = t.slots
			mask = uint64(len(meta) - 1)
			growAt = t.growAt
			count = t.count
			entI64 = t.entI64
			aggs = t.aggs
			if numAggs > 0 {
				if isNew {
					base := idx * numAggs
					copy(aggs[base:base+numAggs], states)
				} else {
					t.mergeAggStates(idx, states)
				}
			}
			continue
		}
		_ = words[wi+fixedW-1]
		k0 := int64(words[wi+keyOffW])
		wi += fixedW

		isNull := uint8(recMask & 1)
		wantMeta := curGenHi | uint16(radixH2(h))
		slot := h & mask
		found := -1
		for {
			m := meta[slot]
			if m&0xFF00 != curGenHi {
				break
			}
			if m == wantMeta {
				idx := slots[slot]
				e := &entI64[idx]
				if e.key == k0 && e.isNull == isNull {
					found = int(idx)
					break
				}
			}
			slot = (slot + 1) & mask
		}
		if found >= 0 {
			allSingleRow = false
			if numAggs > 0 {
				base := found * numAggs
				if aggFastKind != radixAggFastNone && recMask&allAggNullMask == 0 {
					switch aggFastKind {
					case radixAggFastCountStar2IntSumAvg:
						v1 := int64(words[recWi+valStartW+vp1])
						v2 := int64(words[recWi+valStartW+vp2])
						dst := aggs[base : base+3]
						dst[0].count++
						p1 := uint64(dst[1].i64)
						n1 := p1 + uint64(v1)
						dst[1].i64 = int64(n1)
						if n1 < p1 {
							dst[1].hi++
						}
						dst[1].hi += v1 >> 63
						dst[1].count++
						p2 := uint64(dst[2].i64)
						n2 := p2 + uint64(v2)
						dst[2].i64 = int64(n2)
						if n2 < p2 {
							dst[2].hi++
						}
						dst[2].hi += v2 >> 63
						dst[2].count++
					case radixAggFastCountStarIntSumAvg:
						v1 := int64(words[recWi+valStartW+vp1])
						dst := aggs[base : base+2]
						dst[0].count++
						p1 := uint64(dst[1].i64)
						n1 := p1 + uint64(v1)
						dst[1].i64 = int64(n1)
						if n1 < p1 {
							dst[1].hi++
						}
						dst[1].hi += v1 >> 63
						dst[1].count++
					case radixAggFast1IntSumAvg:
						v0 := int64(words[recWi+valStartW])
						st := &aggs[base]
						p0 := uint64(st.i64)
						n0 := p0 + uint64(v0)
						st.i64 = int64(n0)
						if n0 < p0 {
							st.hi++
						}
						st.hi += v0 >> 63
						st.count++
					case radixAggFast1IntMin:
						v0 := int64(words[recWi+valStartW])
						st := &aggs[base]
						if st.count == 0 || v0 < st.i64 {
							st.i64 = v0
						}
						st.count++
					case radixAggFast1IntMax:
						v0 := int64(words[recWi+valStartW])
						st := &aggs[base]
						if st.count == 0 || v0 > st.i64 {
							st.i64 = v0
						}
						st.count++
					default:
						for vi := 0; vi < p.valInputCount; vi++ {
							valBuf[vi] = words[recWi+valStartW+vi]
						}
						updateAggsAllIntNoNull(aggs[base:base+numAggs], specs, valBuf)
					}
				} else {
					for vi := 0; vi < p.valInputCount; vi++ {
						valBuf[vi] = words[recWi+valStartW+vi]
					}
					updateAggsSlice(aggs[base:base+numAggs], specs, recMask, valBuf, sem)
				}
			}
			continue
		}

		if count >= growAt || (budgetBytes > 0 && (count >= cap(entI64) || len(aggs)+numAggs > cap(aggs))) {
			t.count = count
			t.entI64 = entI64
			t.aggs = aggs
			meta = nil
			slots = nil
			entI64 = nil
			aggs = nil
			prepErr := t.prepareInsertSlow(h, 0, &slot, &wantMeta)
			curGenHi = uint16(t.gen) << 8
			meta = t.slotMeta
			slots = t.slots
			mask = uint64(len(meta) - 1)
			growAt = t.growAt
			entI64 = t.entI64
			aggs = t.aggs
			if prepErr != nil {
				syncOut()
				return prepErr
			}
		}
		idx := count
		count++
		if idx < cap(entI64) {
			entI64 = entI64[:idx+1]
			entI64[idx] = radixEntryI64{key: k0, isNull: isNull}
		} else {
			entI64 = append(entI64, radixEntryI64{key: k0, isNull: isNull})
		}
		meta[slot] = wantMeta
		slots[slot] = uint32(idx)
		if numAggs > 0 {
			base := len(aggs)
			newLen := base + numAggs
			if newLen <= cap(aggs) {
				aggs = aggs[:newLen]
			} else {
				t.aggs = aggs
				t.appendNewAggSlotsNoClear()
				aggs = t.aggs
			}
			if aggFastKind != radixAggFastNone && recMask&allAggNullMask == 0 {
				switch aggFastKind {
				case radixAggFastCountStar2IntSumAvg:
					v1 := int64(words[recWi+valStartW+vp1])
					v2 := int64(words[recWi+valStartW+vp2])
					dst := aggs[base : base+3]
					dst[0] = radixAggState{count: 1}
					dst[1] = radixAggState{count: 1, i64: v1, hi: v1 >> 63}
					dst[2] = radixAggState{count: 1, i64: v2, hi: v2 >> 63}
				case radixAggFastCountStarIntSumAvg:
					v1 := int64(words[recWi+valStartW+vp1])
					dst := aggs[base : base+2]
					dst[0] = radixAggState{count: 1}
					dst[1] = radixAggState{count: 1, i64: v1, hi: v1 >> 63}
				case radixAggFast1IntSumAvg:
					v0 := int64(words[recWi+valStartW])
					aggs[base] = radixAggState{count: 1, i64: v0, hi: v0 >> 63}
				case radixAggFast1IntMin, radixAggFast1IntMax:
					v0 := int64(words[recWi+valStartW])
					aggs[base] = radixAggState{count: 1, i64: v0}
				default:
					for vi := 0; vi < p.valInputCount; vi++ {
						valBuf[vi] = words[recWi+valStartW+vi]
					}
					initAggsAllIntNoNull(aggs[base:base+numAggs], specs, valBuf)
				}
			} else {
				for vi := 0; vi < p.valInputCount; vi++ {
					valBuf[vi] = words[recWi+valStartW+vi]
				}
				initAggsSlice(aggs[base:base+numAggs], specs, recMask, valBuf, sem)
			}
		}
	}
	syncOut()
	return nil
}

func (t *radixPartTable) consumeChunkInt64Pair(ctx context.Context, chunk []byte) error {
	words, err := t.decodeChunkWords(chunk)
	if err != nil {
		return err
	}
	wn := len(words)
	if wn == 0 {
		return nil
	}
	p := t.plan
	packHdr := p.packHashMask
	keyOffW := p.keyOffset >> 3
	preFlag := byte(p.preAggBit)
	preFixedW := p.preAggFixedBytes >> 3
	fixedW := p.fixedBytes >> 3
	wi := 0
	rowIter := 0

	curGenHi := uint16(t.gen) << 8
	meta := t.slotMeta
	slots := t.slots
	mask := uint64(len(meta) - 1)
	growAt := t.growAt
	count := t.count
	budgetBytes := t.budgetBytes
	entPair := t.entPair
	allSingleRow := t.allSingleRow

	if p.countStarOnly {
		counts := t.counts
		maxCountStar := t.maxCountStar
		fastLimit := min(growAt, min(cap(entPair), cap(counts)))
		syncOut := func() {
			t.count = count
			t.entPair = entPair
			t.counts = counts
			t.allSingleRow = allSingleRow
			if count > 0 && maxCountStar == 0 {
				maxCountStar = 1
			}
			t.maxCountStar = maxCountStar
		}
		for wi < wn {
			if rowIter&4095 == 0 {
				if err := ctx.Err(); err != nil {
					syncOut()
					return err
				}
			}
			rowIter++
			var recMask, h uint64
			if packHdr {
				hdr := words[wi]
				recMask = hdr >> 56
				h = hdr
			} else {
				recMask = words[wi]
				h = words[wi+1]
			}
			var k0, k1 int64
			var rowCnt int64 = 1
			isPre := preFlag != 0 && byte(recMask)&preFlag != 0
			if isPre {
				_ = words[wi+preFixedW-1]
				k0 = int64(words[wi+keyOffW])
				k1 = int64(words[wi+keyOffW+1])
				rowCnt = int64(words[wi+keyOffW+2])
				wi += preFixedW
			} else {
				_ = words[wi+fixedW-1]
				k0 = int64(words[wi+keyOffW])
				k1 = int64(words[wi+keyOffW+1])
				wi += fixedW
			}
			keyMask := uint8(recMask & 3)
			wantMeta := curGenHi | uint16(radixH2(h))
			slot := h & mask
			found := -1
			for {
				m := meta[slot]
				if m&0xFF00 != curGenHi {
					break
				}
				if m == wantMeta {
					idx := slots[slot]
					e := &entPair[idx]
					if e.k0 == k0 && e.k1 == k1 && e.nullMask == keyMask {
						found = int(idx)
						break
					}
				}
				slot = (slot + 1) & mask
			}
			if found >= 0 {
				allSingleRow = false
				c := counts[found] + rowCnt
				counts[found] = c
				if c > maxCountStar {
					maxCountStar = c
				}
				continue
			}
			if count < fastLimit {
				idx := count
				count++
				entPair = entPair[:idx+1]
				entPair[idx] = radixEntryI64Pair{k0: k0, k1: k1, nullMask: keyMask}
				counts = counts[:idx+1]
				counts[idx] = rowCnt
				meta[slot] = wantMeta
				slots[slot] = uint32(idx)
				if isPre {
					if rowCnt != 1 {
						allSingleRow = false
					}
					if rowCnt > maxCountStar {
						maxCountStar = rowCnt
					}
				}
				continue
			}
			if count >= growAt || (budgetBytes > 0 && (count >= cap(entPair) || count >= cap(counts))) {
				t.count = count
				t.entPair = entPair
				t.counts = counts
				meta = nil
				slots = nil
				entPair = nil
				counts = nil
				prepErr := t.prepareInsertSlow(h, 0, &slot, &wantMeta)
				curGenHi = uint16(t.gen) << 8
				meta = t.slotMeta
				slots = t.slots
				mask = uint64(len(meta) - 1)
				growAt = t.growAt
				entPair = t.entPair
				counts = t.counts
				if prepErr != nil {
					syncOut()
					return prepErr
				}
			}
			idx := count
			count++
			if idx < cap(entPair) {
				entPair = entPair[:idx+1]
				entPair[idx] = radixEntryI64Pair{k0: k0, k1: k1, nullMask: keyMask}
			} else {
				entPair = append(entPair, radixEntryI64Pair{k0: k0, k1: k1, nullMask: keyMask})
			}
			if idx < cap(counts) {
				counts = counts[:idx+1]
				counts[idx] = rowCnt
			} else {
				counts = append(counts, rowCnt)
			}
			fastLimit = min(growAt, min(cap(entPair), cap(counts)))
			meta[slot] = wantMeta
			slots[slot] = uint32(idx)
			if isPre {
				if rowCnt != 1 {
					allSingleRow = false
				}
				if rowCnt > maxCountStar {
					maxCountStar = rowCnt
				}
			}
		}
		syncOut()
		return nil
	}

	var valStack [8]uint64
	var valBuf []uint64
	if p.valInputCount <= len(valStack) {
		valBuf = valStack[:p.valInputCount]
	} else {
		valBuf = t.valBufScratch[:p.valInputCount]
	}
	var stateStack [8]radixAggState
	var states []radixAggState
	numAggs := len(p.aggs)
	if numAggs > 0 && p.supportsLocalPreAgg {
		if numAggs <= len(stateStack) {
			states = stateStack[:numAggs]
		} else {
			if cap(t.aggStateScratch) < numAggs {
				oldBytes := int64(cap(t.aggStateScratch)) * radixAggStateBytes
				newBytes := int64(numAggs) * radixAggStateBytes
				if t.budgetBytes > 0 && t.memBytes()-oldBytes+newBytes > t.budgetBytes {
					return errRadixPartitionTooLarge
				}
				if err := t.ensureSharedBudget(t.memBytes() - oldBytes + newBytes); err != nil {
					return err
				}
				t.aggStateScratch = nil
				t.aggStateScratch = make([]radixAggState, numAggs)
			}
			states = t.aggStateScratch[:numAggs]
		}
	}

	valStartW := keyOffW + 2
	aggs := t.aggs
	aggFastKind := p.aggFastKind
	allAggNullMask := p.allAggNullMask
	vp1 := p.fastValPos[1]
	vp2 := p.fastValPos[2]
	specs := p.aggs
	sem := t.semantics
	syncOut := func() {
		t.count = count
		t.entPair = entPair
		t.aggs = aggs
		t.allSingleRow = allSingleRow
	}

	// Specialized tight loop for 5-word packed Int64Pair + COUNT(*) + 2 int SUM/AVG
	// (e.g. Q32): eliminates per-row packHdr/aggFastKind switches and collapses
	// grow+capacity checks into a single fastLimit comparison on every insert.
	if packHdr && aggFastKind == radixAggFastCountStar2IntSumAvg && fixedW == 5 && keyOffW == 1 && vp1 == 0 && vp2 == 1 && numAggs == 3 {
		fastLimit := min(growAt, min(cap(entPair), cap(aggs)/3))
		for wi < wn {
			if rowIter&4095 == 0 {
				if err := ctx.Err(); err != nil {
					syncOut()
					return err
				}
			}
			rowIter++
			hdr := words[wi]
			var k0, k1, v1, v2 int64
			if hdr>>56 == uint64(radixPackedI32PairFlag) {
				_ = words[wi+3]
				k0 = int64(words[wi+1])
				k1 = int64(words[wi+2])
				packed := words[wi+3]
				v1 = int64(int32(uint32(packed)))
				v2 = int64(int32(uint32(packed >> 32)))
				wi += 4
			} else if hdr>>56 != 0 {
				// Cold path: NULL key/agg bits or pre-aggregated record.
				recWi := wi
				recMask := hdr >> 56
				if preFlag != 0 && byte(recMask)&preFlag != 0 {
					_ = words[wi+preFixedW-1]
					k0 := int64(words[wi+1])
					k1 := int64(words[wi+2])
					readPreAggStatesWords(words[wi+3:], specs, states)
					wi += preFixedW
					allSingleRow = false
					syncOut()
					idx, isNew, err := t.findOrInsertPairExWithHash(k0, k1, uint8(recMask&3), hdr)
					if err != nil {
						return err
					}
					curGenHi = uint16(t.gen) << 8
					meta = t.slotMeta
					slots = t.slots
					mask = uint64(len(meta) - 1)
					growAt = t.growAt
					count = t.count
					entPair = t.entPair
					aggs = t.aggs
					fastLimit = min(growAt, min(cap(entPair), cap(aggs)/3))
					if isNew {
						base := idx * 3
						copy(aggs[base:base+3], states)
					} else {
						t.mergeAggStates(idx, states)
					}
					continue
				}
				_ = words[wi+4]
				k0 := int64(words[wi+1])
				k1 := int64(words[wi+2])
				valBuf[0] = words[recWi+3]
				valBuf[1] = words[recWi+4]
				wi += 5
				syncOut()
				idx, isNew, err := t.findOrInsertPairExWithHash(k0, k1, uint8(recMask&3), hdr)
				if err != nil {
					return err
				}
				curGenHi = uint16(t.gen) << 8
				meta = t.slotMeta
				slots = t.slots
				mask = uint64(len(meta) - 1)
				growAt = t.growAt
				count = t.count
				entPair = t.entPair
				aggs = t.aggs
				fastLimit = min(growAt, min(cap(entPair), cap(aggs)/3))
				base := idx * 3
				if isNew {
					initAggsSlice(aggs[base:base+3], specs, recMask, valBuf, sem)
				} else {
					allSingleRow = false
					updateAggsSlice(aggs[base:base+3], specs, recMask, valBuf, sem)
				}
				continue
			} else {
				_ = words[wi+4]
				k0 = int64(words[wi+1])
				k1 = int64(words[wi+2])
				v1 = int64(words[wi+3])
				v2 = int64(words[wi+4])
				wi += 5
			}

			wantMeta := curGenHi | uint16(radixH2(hdr))
			slot := hdr & mask
			found := -1
			for {
				m := meta[slot]
				if m&0xFF00 != curGenHi {
					break
				}
				if m == wantMeta {
					idx := slots[slot]
					e := &entPair[idx]
					if e.k0 == k0 && e.k1 == k1 && e.nullMask == 0 {
						found = int(idx)
						break
					}
				}
				slot = (slot + 1) & mask
			}
			if found >= 0 {
				allSingleRow = false
				base := found * 3
				dst := aggs[base : base+3]
				dst[0].count++
				n1, c1 := bits.Add64(uint64(dst[1].i64), uint64(v1), 0)
				dst[1].i64 = int64(n1)
				dst[1].hi += int64(c1) + (v1 >> 63)
				dst[1].count++
				n2, c2 := bits.Add64(uint64(dst[2].i64), uint64(v2), 0)
				dst[2].i64 = int64(n2)
				dst[2].hi += int64(c2) + (v2 >> 63)
				dst[2].count++
				continue
			}
			if count < fastLimit {
				idx := count
				count++
				entPair = entPair[:idx+1]
				entPair[idx] = radixEntryI64Pair{k0: k0, k1: k1}
				meta[slot] = wantMeta
				slots[slot] = uint32(idx)
				base := len(aggs)
				aggs = aggs[:base+3]
				dst := aggs[base : base+3]
				dst[0] = radixAggState{count: 1}
				dst[1] = radixAggState{count: 1, i64: v1, hi: v1 >> 63}
				dst[2] = radixAggState{count: 1, i64: v2, hi: v2 >> 63}
				continue
			}
			if count >= growAt || (budgetBytes > 0 && (count >= cap(entPair) || len(aggs)+3 > cap(aggs))) {
				t.count = count
				t.entPair = entPair
				t.aggs = aggs
				meta = nil
				slots = nil
				entPair = nil
				aggs = nil
				prepErr := t.prepareInsertSlow(hdr, 0, &slot, &wantMeta)
				curGenHi = uint16(t.gen) << 8
				meta = t.slotMeta
				slots = t.slots
				mask = uint64(len(meta) - 1)
				growAt = t.growAt
				entPair = t.entPair
				aggs = t.aggs
				if prepErr != nil {
					syncOut()
					return prepErr
				}
			}
			idx := count
			count++
			if idx < cap(entPair) {
				entPair = entPair[:idx+1]
				entPair[idx] = radixEntryI64Pair{k0: k0, k1: k1}
			} else {
				entPair = append(entPair, radixEntryI64Pair{k0: k0, k1: k1})
			}
			meta[slot] = wantMeta
			slots[slot] = uint32(idx)
			base := len(aggs)
			if base+3 <= cap(aggs) {
				aggs = aggs[:base+3]
			} else {
				t.aggs = aggs
				t.appendNewAggSlotsNoClear()
				aggs = t.aggs
			}
			dst := aggs[base : base+3]
			dst[0] = radixAggState{count: 1}
			dst[1] = radixAggState{count: 1, i64: v1, hi: v1 >> 63}
			dst[2] = radixAggState{count: 1, i64: v2, hi: v2 >> 63}
			fastLimit = min(growAt, min(cap(entPair), cap(aggs)/3))
		}
		syncOut()
		return nil
	}

	for wi < wn {
		if rowIter&4095 == 0 {
			if err := ctx.Err(); err != nil {
				syncOut()
				return err
			}
		}
		rowIter++
		recWi := wi
		var recMask, h uint64
		if packHdr {
			hdr := words[wi]
			recMask = hdr >> 56
			h = hdr
		} else {
			recMask = words[wi]
			h = words[wi+1]
		}
		if preFlag != 0 && byte(recMask)&preFlag != 0 {
			_ = words[wi+preFixedW-1]
			k0 := int64(words[wi+keyOffW])
			k1 := int64(words[wi+keyOffW+1])
			readPreAggStatesWords(words[wi+valStartW:], specs, states)
			wi += preFixedW
			allSingleRow = false
			syncOut()
			idx, isNew, err := t.findOrInsertPairExWithHash(k0, k1, uint8(recMask&3), h)
			if err != nil {
				return err
			}
			curGenHi = uint16(t.gen) << 8
			meta = t.slotMeta
			slots = t.slots
			mask = uint64(len(meta) - 1)
			growAt = t.growAt
			count = t.count
			entPair = t.entPair
			aggs = t.aggs
			if numAggs > 0 {
				if isNew {
					base := idx * numAggs
					copy(aggs[base:base+numAggs], states)
				} else {
					t.mergeAggStates(idx, states)
				}
			}
			continue
		}
		_ = words[wi+fixedW-1]
		k0 := int64(words[wi+keyOffW])
		k1 := int64(words[wi+keyOffW+1])
		wi += fixedW

		keyMask := uint8(recMask & 3)
		wantMeta := curGenHi | uint16(radixH2(h))
		slot := h & mask
		found := -1
		for {
			m := meta[slot]
			if m&0xFF00 != curGenHi {
				break
			}
			if m == wantMeta {
				idx := slots[slot]
				e := &entPair[idx]
				if e.k0 == k0 && e.k1 == k1 && e.nullMask == keyMask {
					found = int(idx)
					break
				}
			}
			slot = (slot + 1) & mask
		}
		if found >= 0 {
			allSingleRow = false
			if numAggs > 0 {
				base := found * numAggs
				if aggFastKind != radixAggFastNone && recMask&allAggNullMask == 0 {
					switch aggFastKind {
					case radixAggFastCountStar2IntSumAvg:
						v1 := int64(words[recWi+valStartW+vp1])
						v2 := int64(words[recWi+valStartW+vp2])
						dst := aggs[base : base+3]
						dst[0].count++
						p1 := uint64(dst[1].i64)
						n1 := p1 + uint64(v1)
						dst[1].i64 = int64(n1)
						if n1 < p1 {
							dst[1].hi++
						}
						dst[1].hi += v1 >> 63
						dst[1].count++
						p2 := uint64(dst[2].i64)
						n2 := p2 + uint64(v2)
						dst[2].i64 = int64(n2)
						if n2 < p2 {
							dst[2].hi++
						}
						dst[2].hi += v2 >> 63
						dst[2].count++
					case radixAggFastCountStarIntSumAvg:
						v1 := int64(words[recWi+valStartW+vp1])
						dst := aggs[base : base+2]
						dst[0].count++
						p1 := uint64(dst[1].i64)
						n1 := p1 + uint64(v1)
						dst[1].i64 = int64(n1)
						if n1 < p1 {
							dst[1].hi++
						}
						dst[1].hi += v1 >> 63
						dst[1].count++
					case radixAggFast1IntSumAvg:
						v0 := int64(words[recWi+valStartW])
						st := &aggs[base]
						p0 := uint64(st.i64)
						n0 := p0 + uint64(v0)
						st.i64 = int64(n0)
						if n0 < p0 {
							st.hi++
						}
						st.hi += v0 >> 63
						st.count++
					case radixAggFast1IntMin:
						v0 := int64(words[recWi+valStartW])
						st := &aggs[base]
						if st.count == 0 || v0 < st.i64 {
							st.i64 = v0
						}
						st.count++
					case radixAggFast1IntMax:
						v0 := int64(words[recWi+valStartW])
						st := &aggs[base]
						if st.count == 0 || v0 > st.i64 {
							st.i64 = v0
						}
						st.count++
					default:
						for vi := 0; vi < p.valInputCount; vi++ {
							valBuf[vi] = words[recWi+valStartW+vi]
						}
						updateAggsAllIntNoNull(aggs[base:base+numAggs], specs, valBuf)
					}
				} else {
					for vi := 0; vi < p.valInputCount; vi++ {
						valBuf[vi] = words[recWi+valStartW+vi]
					}
					updateAggsSlice(aggs[base:base+numAggs], specs, recMask, valBuf, sem)
				}
			}
			continue
		}

		if count >= growAt || (budgetBytes > 0 && (count >= cap(entPair) || len(aggs)+numAggs > cap(aggs))) {
			t.count = count
			t.entPair = entPair
			t.aggs = aggs
			meta = nil
			slots = nil
			entPair = nil
			aggs = nil
			prepErr := t.prepareInsertSlow(h, 0, &slot, &wantMeta)
			curGenHi = uint16(t.gen) << 8
			meta = t.slotMeta
			slots = t.slots
			mask = uint64(len(meta) - 1)
			growAt = t.growAt
			entPair = t.entPair
			aggs = t.aggs
			if prepErr != nil {
				syncOut()
				return prepErr
			}
		}
		idx := count
		count++
		if idx < cap(entPair) {
			entPair = entPair[:idx+1]
			entPair[idx] = radixEntryI64Pair{k0: k0, k1: k1, nullMask: keyMask}
		} else {
			entPair = append(entPair, radixEntryI64Pair{k0: k0, k1: k1, nullMask: keyMask})
		}
		meta[slot] = wantMeta
		slots[slot] = uint32(idx)
		if numAggs > 0 {
			base := len(aggs)
			newLen := base + numAggs
			if newLen <= cap(aggs) {
				aggs = aggs[:newLen]
			} else {
				t.aggs = aggs
				t.appendNewAggSlotsNoClear()
				aggs = t.aggs
			}
			if aggFastKind != radixAggFastNone && recMask&allAggNullMask == 0 {
				switch aggFastKind {
				case radixAggFastCountStar2IntSumAvg:
					v1 := int64(words[recWi+valStartW+vp1])
					v2 := int64(words[recWi+valStartW+vp2])
					dst := aggs[base : base+3]
					dst[0] = radixAggState{count: 1}
					dst[1] = radixAggState{count: 1, i64: v1, hi: v1 >> 63}
					dst[2] = radixAggState{count: 1, i64: v2, hi: v2 >> 63}
				case radixAggFastCountStarIntSumAvg:
					v1 := int64(words[recWi+valStartW+vp1])
					dst := aggs[base : base+2]
					dst[0] = radixAggState{count: 1}
					dst[1] = radixAggState{count: 1, i64: v1, hi: v1 >> 63}
				case radixAggFast1IntSumAvg:
					v0 := int64(words[recWi+valStartW])
					aggs[base] = radixAggState{count: 1, i64: v0, hi: v0 >> 63}
				case radixAggFast1IntMin, radixAggFast1IntMax:
					v0 := int64(words[recWi+valStartW])
					aggs[base] = radixAggState{count: 1, i64: v0}
				default:
					for vi := 0; vi < p.valInputCount; vi++ {
						valBuf[vi] = words[recWi+valStartW+vi]
					}
					initAggsAllIntNoNull(aggs[base:base+numAggs], specs, valBuf)
				}
			} else {
				for vi := 0; vi < p.valInputCount; vi++ {
					valBuf[vi] = words[recWi+valStartW+vi]
				}
				initAggsSlice(aggs[base:base+numAggs], specs, recMask, valBuf, sem)
			}
		}
	}
	syncOut()
	return nil
}

func (t *radixPartTable) consumeChunkString(ctx context.Context, chunk []byte) error {
	p := t.plan
	n := len(chunk)
	if n == 0 {
		return nil
	}
	useZC := t.zeroCopyChunks
	var chunkHi uint64
	if useZC {
		chunkIdx, err := t.appendZeroCopyChunkRef(chunk)
		if err != nil {
			return err
		}
		chunkHi = uint64(chunkIdx) << 32
	}
	chunkRefs := t.chunkRefs
	pos := 0
	chunkBase := unsafe.Pointer(unsafe.SliceData(chunk))
	rowIter := 0

	if p.dictPreAggStr {
		dictRefs := t.dictRefs
		curGenHi := uint16(t.gen) << 8
		meta := t.slotMeta
		slots := t.slots
		mask := uint64(len(meta) - 1)
		growAt := t.growAt
		count := t.count
		budgetBytes := t.budgetBytes
		entStr := t.entStr
		counts := t.counts
		strArena := t.strArena
		allSingleRow := t.allSingleRow
		maxCountStar := t.maxCountStar
		syncOut := func() {
			t.count = count
			t.entStr = entStr
			t.counts = counts
			t.strArena = strArena
			t.allSingleRow = allSingleRow
			if count > 0 && maxCountStar == 0 {
				maxCountStar = 1
			}
			t.maxCountStar = maxCountStar
		}
		var (
			pfHdrs     [8]uint64
			pfRefs     [8]uint64
			pfCnts     [8]int64
			pfSlots    [8]uint64
			pfPtrsA    [8]*byte
			pfPtrsB    [8]*byte
			pfResolved [8][]byte
			pfResReady [8]bool
		)
		for pos < n {
			for pos+8*24 <= n && count+8 < growAt && (budgetBytes <= 0 || (count+8 <= cap(entStr) && count+8 <= cap(counts))) {
				if rowIter&4095 == 0 {
					if err := ctx.Err(); err != nil {
						syncOut()
						return err
					}
				}
				allRef := uint64(radixDictRefFlag) << 56
				for k := 0; k < 8; k++ {
					rec := (*[24]byte)(unsafe.Add(chunkBase, uintptr(pos+k*24)))
					h := binary.LittleEndian.Uint64(rec[0:8])
					pfHdrs[k] = h
					pfRefs[k] = binary.LittleEndian.Uint64(rec[8:16])
					pfCnts[k] = int64(binary.LittleEndian.Uint64(rec[16:24]))
					allRef &= h
				}
				if uint8(allRef>>56)&radixDictRefFlag == 0 {
					break
				}
				rowIter += 8

				// Stage 1: inspect L1/L2-resident primary hash slots; for cross-part hit
				// candidates (e.h3 == wantH3 && e.off != refCode), pre-resolve both
				// incoming and existing dictRefs and issue batched PREFETCHT0 across all
				// 8 lanes so cold 144 MB DictArena string cache lines fetch from DRAM in
				// parallel across hardware MSHRs before bytes.Equal runs in Stage 2.
				hasStrPF := false
				for k := 0; k < 8; k++ {
					h := pfHdrs[k]
					s := h & mask
					pfSlots[k] = s
					pfResReady[k] = false
					pfPtrsA[k] = nil
					pfPtrsB[k] = nil
					wantMeta := curGenHi | uint16(radixH2(h))
					if meta[s] != wantMeta {
						continue
					}
					e := &entStr[slots[s]]
					if e.h3 != radixH3(h) || e.isNull != 0 || (e.isDictRef != 0 && e.off == pfRefs[k]) {
						continue
					}
					res := resolveRadixDictRef(dictRefs, pfRefs[k])
					pfResolved[k] = res
					pfResReady[k] = true
					if len(res) > 0 {
						pfPtrsA[k] = &res[0]
						hasStrPF = true
					}
					if e.isDictRef != 0 {
						ex := resolveRadixDictRef(dictRefs, e.off)
						if len(ex) > 0 {
							pfPtrsB[k] = &ex[0]
							hasStrPF = true
						}
					}
				}
				if hasStrPF {
					prefetchReadBatch8(&pfPtrsA)
					prefetchReadBatch8(&pfPtrsB)
				}

				// Stage 2: probe, compare (with DictArena lines prefetched), and update/insert.
				for k := 0; k < 8; k++ {
					hdr := pfHdrs[k]
					refCode := pfRefs[k]
					rowCnt := pfCnts[k]
					wantMeta := curGenHi | uint16(radixH2(hdr))
					wantH3 := radixH3(hdr)
					slot := pfSlots[k]
					found := -1
					resolved := pfResolved[k]
					resolvedReady := pfResReady[k]
					for {
						m := meta[slot]
						if m&0xFF00 != curGenHi {
							break
						}
						if m == wantMeta {
							idx := slots[slot]
							e := &entStr[idx]
							if e.h3 == wantH3 && e.isNull == 0 {
								if e.isDictRef != 0 && e.off == refCode {
									found = int(idx)
									break
								}
								if !resolvedReady {
									resolved = resolveRadixDictRef(dictRefs, refCode)
									resolvedReady = true
								}
								var existing []byte
								if e.isDictRef != 0 {
									existing = resolveRadixDictRef(dictRefs, e.off)
								} else if e.length > 0 {
									if useZC {
										so := e.off & 0xFFFFFFFF
										existing = chunkRefs[e.off>>32][so : so+uint64(e.length)]
									} else {
										existing = strArena[e.off : e.off+uint64(e.length)]
									}
								}
								if len(existing) == len(resolved) && (len(resolved) == 0 || bytes.Equal(existing, resolved)) {
									found = int(idx)
									break
								}
							}
						}
						slot = (slot + 1) & mask
					}
					if found >= 0 {
						allSingleRow = false
						c := counts[found] + rowCnt
						counts[found] = c
						if c > maxCountStar {
							maxCountStar = c
						}
						continue
					}
					idx := count
					count++
					if idx < cap(entStr) {
						entStr = entStr[:idx+1]
						entStr[idx] = radixEntryStr{off: refCode, h3: wantH3, isDictRef: 1}
					} else {
						entStr = append(entStr, radixEntryStr{off: refCode, h3: wantH3, isDictRef: 1})
					}
					if idx < cap(counts) {
						counts = counts[:idx+1]
						counts[idx] = rowCnt
					} else {
						counts = append(counts, rowCnt)
					}
					meta[slot] = wantMeta
					slots[slot] = uint32(idx)
					if rowCnt != 1 {
						allSingleRow = false
					}
					if rowCnt > maxCountStar {
						maxCountStar = rowCnt
					}
				}
				pos += 8 * 24
			}
			if pos >= n {
				break
			}
			if rowIter&4095 == 0 {
				if err := ctx.Err(); err != nil {
					syncOut()
					return err
				}
			}
			rowIter++
			_ = chunk[pos+7]
			hdr := binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(chunkBase, uintptr(pos))))[:])
			hdrFlags := uint8(hdr >> 56)
			if hdrFlags&radixDictRefFlag != 0 {
				_ = chunk[pos+23]
				rec := (*[24]byte)(unsafe.Add(chunkBase, uintptr(pos)))
				refCode := binary.LittleEndian.Uint64(rec[8:16])
				rowCnt := int64(binary.LittleEndian.Uint64(rec[16:24]))
				pos += 24

				wantMeta := curGenHi | uint16(radixH2(hdr))
				wantH3 := radixH3(hdr)
				slot := hdr & mask
				found := -1
				var resolved []byte
				resolvedReady := false
				for {
					m := meta[slot]
					if m&0xFF00 != curGenHi {
						break
					}
					if m == wantMeta {
						idx := slots[slot]
						e := &entStr[idx]
						if e.h3 == wantH3 && e.isNull == 0 {
							if e.isDictRef != 0 && e.off == refCode {
								found = int(idx)
								break
							}
							if !resolvedReady {
								resolved = resolveRadixDictRef(dictRefs, refCode)
								resolvedReady = true
							}
							var existing []byte
							if e.isDictRef != 0 {
								existing = resolveRadixDictRef(dictRefs, e.off)
							} else if e.length > 0 {
								if useZC {
									so := e.off & 0xFFFFFFFF
									existing = chunkRefs[e.off>>32][so : so+uint64(e.length)]
								} else {
									existing = strArena[e.off : e.off+uint64(e.length)]
								}
							}
							if len(existing) == len(resolved) && (len(resolved) == 0 || bytes.Equal(existing, resolved)) {
								found = int(idx)
								break
							}
						}
					}
					slot = (slot + 1) & mask
				}
				if found >= 0 {
					allSingleRow = false
					c := counts[found] + rowCnt
					counts[found] = c
					if c > maxCountStar {
						maxCountStar = c
					}
					continue
				}
				if count >= growAt || (budgetBytes > 0 && (count >= cap(entStr) || count >= cap(counts))) {
					t.count = count
					t.entStr = entStr
					t.counts = counts
					t.strArena = strArena
					meta = nil
					slots = nil
					entStr = nil
					counts = nil
					strArena = nil
					prepErr := t.prepareInsertSlow(hdr, 0, &slot, &wantMeta)
					curGenHi = uint16(t.gen) << 8
					meta = t.slotMeta
					slots = t.slots
					mask = uint64(len(meta) - 1)
					growAt = t.growAt
					entStr = t.entStr
					counts = t.counts
					strArena = t.strArena
					if prepErr != nil {
						syncOut()
						return prepErr
					}
				}
				idx := count
				count++
				if idx < cap(entStr) {
					entStr = entStr[:idx+1]
					entStr[idx] = radixEntryStr{off: refCode, h3: wantH3, isDictRef: 1}
				} else {
					entStr = append(entStr, radixEntryStr{off: refCode, h3: wantH3, isDictRef: 1})
				}
				if idx < cap(counts) {
					counts = counts[:idx+1]
					counts[idx] = rowCnt
				} else {
					counts = append(counts, rowCnt)
				}
				meta[slot] = wantMeta
				slots[slot] = uint32(idx)
				if rowCnt != 1 {
					allSingleRow = false
				}
				if rowCnt > maxCountStar {
					maxCountStar = rowCnt
				}
				continue
			}

			_ = chunk[pos+19]
			rec := (*[20]byte)(unsafe.Add(chunkBase, uintptr(pos)))
			isNull := hdrFlags & 1
			rowCnt := int64(binary.LittleEndian.Uint64(rec[8:16]))
			strLen := int(binary.LittleEndian.Uint32(rec[16:20]))
			sStart := pos + 20
			sEnd := sStart + strLen
			pos = sEnd
			s := chunk[sStart:sEnd]

			wantMeta := curGenHi | uint16(radixH2(hdr))
			wantH3 := radixH3(hdr)
			slot := hdr & mask
			found := -1
			for {
				m := meta[slot]
				if m&0xFF00 != curGenHi {
					break
				}
				if m == wantMeta {
					idx := slots[slot]
					e := &entStr[idx]
					if e.h3 == wantH3 && e.isNull == isNull {
						if isNull != 0 {
							found = int(idx)
							break
						}
						if e.isDictRef != 0 {
							existing := resolveRadixDictRef(dictRefs, e.off)
							if len(existing) == strLen && (strLen == 0 || bytes.Equal(existing, s)) {
								found = int(idx)
								break
							}
						} else if e.length == uint32(strLen) {
							if strLen == 0 {
								found = int(idx)
								break
							}
							var existing []byte
							if useZC {
								so := e.off & 0xFFFFFFFF
								existing = chunkRefs[e.off>>32][so : so+uint64(e.length)]
							} else {
								existing = strArena[e.off : e.off+uint64(e.length)]
							}
							if bytes.Equal(existing, s) {
								found = int(idx)
								break
							}
						}
					}
				}
				slot = (slot + 1) & mask
			}
			if found >= 0 {
				allSingleRow = false
				c := counts[found] + rowCnt
				counts[found] = c
				if c > maxCountStar {
					maxCountStar = c
				}
				continue
			}
			strAdd := 0
			if isNull == 0 && !useZC {
				strAdd = strLen
			}
			if count >= growAt || (budgetBytes > 0 && (count >= cap(entStr) || count >= cap(counts) || (strAdd > 0 && len(strArena)+strAdd > cap(strArena)))) {
				t.count = count
				t.entStr = entStr
				t.counts = counts
				t.strArena = strArena
				meta = nil
				slots = nil
				entStr = nil
				counts = nil
				strArena = nil
				prepErr := t.prepareInsertSlow(hdr, strAdd, &slot, &wantMeta)
				curGenHi = uint16(t.gen) << 8
				meta = t.slotMeta
				slots = t.slots
				mask = uint64(len(meta) - 1)
				growAt = t.growAt
				entStr = t.entStr
				counts = t.counts
				strArena = t.strArena
				if prepErr != nil {
					syncOut()
					return prepErr
				}
			}
			idx := count
			count++
			var off uint64
			var length uint32
			if isNull == 0 {
				length = uint32(strLen)
				if strLen > 0 {
					if useZC {
						off = chunkHi | uint64(sStart)
					} else {
						off = uint64(len(strArena))
						strArena = append(strArena, s...)
					}
				}
			}
			if idx < cap(entStr) {
				entStr = entStr[:idx+1]
				entStr[idx] = radixEntryStr{off: off, length: length, h3: wantH3, isNull: isNull}
			} else {
				entStr = append(entStr, radixEntryStr{off: off, length: length, h3: wantH3, isNull: isNull})
			}
			if idx < cap(counts) {
				counts = counts[:idx+1]
				counts[idx] = rowCnt
			} else {
				counts = append(counts, rowCnt)
			}
			meta[slot] = wantMeta
			slots[slot] = uint32(idx)
			if rowCnt != 1 {
				allSingleRow = false
			}
			if rowCnt > maxCountStar {
				maxCountStar = rowCnt
			}
		}
		syncOut()
		return nil
	}

	if p.dictPreAggStrAggs {
		var stateStack [8]radixAggState
		var states []radixAggState
		numAggs := len(p.aggs)
		if numAggs <= len(stateStack) {
			states = stateStack[:numAggs]
		} else {
			if cap(t.aggStateScratch) < numAggs {
				oldBytes := int64(cap(t.aggStateScratch)) * radixAggStateBytes
				newBytes := int64(numAggs) * radixAggStateBytes
				if t.budgetBytes > 0 && t.memBytes()-oldBytes+newBytes > t.budgetBytes {
					return errRadixPartitionTooLarge
				}
				if err := t.ensureSharedBudget(t.memBytes() - oldBytes + newBytes); err != nil {
					return err
				}
				t.aggStateScratch = nil
				t.aggStateScratch = make([]radixAggState, numAggs)
			}
			states = t.aggStateScratch[:numAggs]
		}
		t.allSingleRow = false
		fixed := p.fixedBytes
		lenOff := fixed - 4
		for pos < n {
			if rowIter&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			rowIter++
			_ = chunk[pos+fixed-1]
			hdr := binary.LittleEndian.Uint64(chunk[pos:])
			isNull := uint8(hdr>>56) & 1
			readPreAggStates(chunk[pos+8:], p.aggs, states)
			strLen := int(binary.LittleEndian.Uint32(chunk[pos+lenOff:]))
			sStart := pos + fixed
			sEnd := sStart + strLen
			pos = sEnd
			idx, isNew, err := t.findOrInsertStrExWithHash(chunk[sStart:sEnd], isNull, hdr, chunkHi|uint64(sStart), useZC)
			if err != nil {
				return err
			}
			if isNew {
				base := idx * numAggs
				copy(t.aggs[base:base+numAggs], states)
			} else {
				t.mergeAggStates(idx, states)
			}
		}
		return nil
	}

	if p.dictPreAggStrNoAgg {
		fixed := p.fixedBytes
		for pos < n {
			if rowIter&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			rowIter++
			_ = chunk[pos+fixed-1]
			hdr := binary.LittleEndian.Uint64(chunk[pos:])
			isNull := uint8(hdr>>56) & 1
			strLen := int(binary.LittleEndian.Uint32(chunk[pos+8:]))
			sStart := pos + fixed
			sEnd := sStart + strLen
			pos = sEnd
			if _, _, err := t.findOrInsertStrExWithHash(chunk[sStart:sEnd], isNull, hdr, chunkHi|uint64(sStart), useZC); err != nil {
				return err
			}
		}
		return nil
	}

	var valStack [8]uint64
	var valBuf []uint64
	if p.valInputCount <= len(valStack) {
		valBuf = valStack[:p.valInputCount]
	} else {
		valBuf = t.valBufScratch[:p.valInputCount]
	}
	packHdr := p.packHashMask
	keyOff := p.keyOffset
	lenOff := keyOff + p.valInputCount*8
	fixed := p.fixedBytes
	numAggs := len(p.aggs)
	for pos < n {
		if rowIter&1023 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		rowIter++
		_ = chunk[pos+fixed-1]
		recMask, h := readRadixRecordHeader(chunk[pos:], packHdr)
		for vi := 0; vi < p.valInputCount; vi++ {
			valBuf[vi] = binary.LittleEndian.Uint64(chunk[pos+keyOff+vi*8:])
		}
		strLen := int(binary.LittleEndian.Uint32(chunk[pos+lenOff:]))
		sStart := pos + fixed
		sEnd := sStart + strLen
		pos = sEnd
		idx, isNew, err := t.findOrInsertStrExWithHash(chunk[sStart:sEnd], uint8(recMask&1), h, chunkHi|uint64(sStart), useZC)
		if err != nil {
			return err
		}
		if numAggs > 0 {
			if isNew {
				t.initAggs(idx, recMask, valBuf)
			} else {
				t.allSingleRow = false
				t.updateAggs(idx, recMask, valBuf)
			}
		} else if !isNew {
			t.allSingleRow = false
		}
	}
	return nil
}

func (t *radixPartTable) consumeChunkI64Str(ctx context.Context, chunk []byte) error {
	p := t.plan
	n := len(chunk)
	if n == 0 {
		return nil
	}
	useZC := t.zeroCopyChunks
	var chunkHi uint64
	if useZC {
		chunkIdx, err := t.appendZeroCopyChunkRef(chunk)
		if err != nil {
			return err
		}
		chunkHi = uint64(chunkIdx) << 32
	}
	chunkRefs := t.chunkRefs
	packHdr := p.packHashMask
	keyOff := p.keyOffset
	preFlag := byte(p.preAggBit)
	preFixed := p.preAggFixedBytes
	fixed := p.fixedBytes
	pos := 0
	chunkBase := unsafe.Pointer(unsafe.SliceData(chunk))
	rowIter := 0

	if p.countStarOnly {
		dictRefs := t.dictRefs
		allowDictRef := p.supportsDictRef()
		lenOff := keyOff + 8
		preLenOff := preFixed - 4
		curGenHi := uint16(t.gen) << 8
		meta := t.slotMeta
		slots := t.slots
		mask := uint64(len(meta) - 1)
		growAt := t.growAt
		count := t.count
		budgetBytes := t.budgetBytes
		entI64Str := t.entI64Str
		counts := t.counts
		strArena := t.strArena
		allSingleRow := t.allSingleRow
		maxCountStar := t.maxCountStar
		syncOut := func() {
			t.count = count
			t.entI64Str = entI64Str
			t.counts = counts
			t.strArena = strArena
			t.allSingleRow = allSingleRow
			if count > 0 && maxCountStar == 0 {
				maxCountStar = 1
			}
			t.maxCountStar = maxCountStar
		}
		for pos < n {
			if rowIter&4095 == 0 {
				if err := ctx.Err(); err != nil {
					syncOut()
					return err
				}
			}
			rowIter++
			recMask, h := readRadixRecordHeader(chunk[pos:], packHdr)
			keyMask := uint8(recMask & 3)
			isPre := preFlag != 0 && byte(recMask)&preFlag != 0
			if allowDictRef && byte(recMask)&radixDictRefFlag != 0 {
				var k0 int64
				var rowCnt int64 = 1
				var refCode uint64
				if isPre {
					_ = chunk[pos+31]
					rec := (*[32]byte)(unsafe.Add(chunkBase, uintptr(pos)))
					k0 = int64(binary.LittleEndian.Uint64(rec[8:16]))
					rowCnt = int64(binary.LittleEndian.Uint64(rec[16:24]))
					refCode = binary.LittleEndian.Uint64(rec[24:32])
					pos += 32
				} else {
					_ = chunk[pos+23]
					rec := (*[24]byte)(unsafe.Add(chunkBase, uintptr(pos)))
					k0 = int64(binary.LittleEndian.Uint64(rec[8:16]))
					refCode = binary.LittleEndian.Uint64(rec[16:24])
					pos += 24
				}

				wantMeta := curGenHi | uint16(radixH2(h))
				slot := h & mask
				found := -1
				var resolved []byte
				resolvedReady := false
				for {
					m := meta[slot]
					if m&0xFF00 != curGenHi {
						break
					}
					if m == wantMeta {
						idx := slots[slot]
						e := &entI64Str[idx]
						if e.k0 == k0 && e.nullMask == keyMask {
							if e.isDictRef != 0 && e.off == refCode {
								found = int(idx)
								break
							}
							if !resolvedReady {
								resolved = resolveRadixDictRef(dictRefs, refCode)
								resolvedReady = true
							}
							var existing []byte
							if e.isDictRef != 0 {
								existing = resolveRadixDictRef(dictRefs, e.off)
							} else if e.length > 0 {
								if useZC {
									so := e.off & 0xFFFFFFFF
									existing = chunkRefs[e.off>>32][so : so+uint64(e.length)]
								} else {
									existing = strArena[e.off : e.off+uint64(e.length)]
								}
							}
							if len(existing) == len(resolved) && (len(resolved) == 0 || bytes.Equal(existing, resolved)) {
								found = int(idx)
								break
							}
						}
					}
					slot = (slot + 1) & mask
				}
				if found >= 0 {
					allSingleRow = false
					c := counts[found] + rowCnt
					counts[found] = c
					if c > maxCountStar {
						maxCountStar = c
					}
					continue
				}
				if count >= growAt || (budgetBytes > 0 && (count >= cap(entI64Str) || count >= cap(counts))) {
					t.count = count
					t.entI64Str = entI64Str
					t.counts = counts
					t.strArena = strArena
					meta = nil
					slots = nil
					entI64Str = nil
					counts = nil
					strArena = nil
					prepErr := t.prepareInsertSlow(h, 0, &slot, &wantMeta)
					curGenHi = uint16(t.gen) << 8
					meta = t.slotMeta
					slots = t.slots
					mask = uint64(len(meta) - 1)
					growAt = t.growAt
					entI64Str = t.entI64Str
					counts = t.counts
					strArena = t.strArena
					if prepErr != nil {
						syncOut()
						return prepErr
					}
				}
				idx := count
				count++
				if idx < cap(entI64Str) {
					entI64Str = entI64Str[:idx+1]
					entI64Str[idx] = radixEntryI64Str{k0: k0, off: refCode, nullMask: keyMask, isDictRef: 1}
				} else {
					entI64Str = append(entI64Str, radixEntryI64Str{k0: k0, off: refCode, nullMask: keyMask, isDictRef: 1})
				}
				if idx < cap(counts) {
					counts = counts[:idx+1]
					counts[idx] = rowCnt
				} else {
					counts = append(counts, rowCnt)
				}
				meta[slot] = wantMeta
				slots[slot] = uint32(idx)
				if isPre {
					if rowCnt != 1 {
						allSingleRow = false
					}
					if rowCnt > maxCountStar {
						maxCountStar = rowCnt
					}
				}
				continue
			}

			var k0 int64
			var rowCnt int64 = 1
			var strLen, sStart, sEnd int
			if isPre {
				_ = chunk[pos+preFixed-1]
				k0 = int64(binary.LittleEndian.Uint64(chunk[pos+keyOff:]))
				rowCnt = int64(binary.LittleEndian.Uint64(chunk[pos+keyOff+8:]))
				strLen = int(binary.LittleEndian.Uint32(chunk[pos+preLenOff:]))
				sStart = pos + preFixed
				sEnd = sStart + strLen
				pos = sEnd
			} else {
				_ = chunk[pos+fixed-1]
				k0 = int64(binary.LittleEndian.Uint64(chunk[pos+keyOff:]))
				strLen = int(binary.LittleEndian.Uint32(chunk[pos+lenOff:]))
				sStart = pos + fixed
				sEnd = sStart + strLen
				pos = sEnd
			}
			s := chunk[sStart:sEnd]

			wantMeta := curGenHi | uint16(radixH2(h))
			slot := h & mask
			found := -1
			for {
				m := meta[slot]
				if m&0xFF00 != curGenHi {
					break
				}
				if m == wantMeta {
					idx := slots[slot]
					e := &entI64Str[idx]
					if e.k0 == k0 && e.nullMask == keyMask {
						if keyMask&2 != 0 {
							found = int(idx)
							break
						}
						if e.isDictRef != 0 {
							existing := resolveRadixDictRef(dictRefs, e.off)
							if len(existing) == strLen && (strLen == 0 || bytes.Equal(existing, s)) {
								found = int(idx)
								break
							}
						} else if int(e.length) == strLen {
							if strLen == 0 {
								found = int(idx)
								break
							}
							var existing []byte
							if useZC {
								so := e.off & 0xFFFFFFFF
								existing = chunkRefs[e.off>>32][so : so+uint64(e.length)]
							} else {
								existing = strArena[e.off : e.off+uint64(e.length)]
							}
							if bytes.Equal(existing, s) {
								found = int(idx)
								break
							}
						}
					}
				}
				slot = (slot + 1) & mask
			}
			if found >= 0 {
				allSingleRow = false
				c := counts[found] + rowCnt
				counts[found] = c
				if c > maxCountStar {
					maxCountStar = c
				}
				continue
			}
			strAdd := 0
			if keyMask&2 == 0 && !useZC {
				strAdd = strLen
			}
			if count >= growAt || (budgetBytes > 0 && (count >= cap(entI64Str) || count >= cap(counts) || (strAdd > 0 && len(strArena)+strAdd > cap(strArena)))) {
				t.count = count
				t.entI64Str = entI64Str
				t.counts = counts
				t.strArena = strArena
				meta = nil
				slots = nil
				entI64Str = nil
				counts = nil
				strArena = nil
				prepErr := t.prepareInsertSlow(h, strAdd, &slot, &wantMeta)
				curGenHi = uint16(t.gen) << 8
				meta = t.slotMeta
				slots = t.slots
				mask = uint64(len(meta) - 1)
				growAt = t.growAt
				entI64Str = t.entI64Str
				counts = t.counts
				strArena = t.strArena
				if prepErr != nil {
					syncOut()
					return prepErr
				}
			}
			idx := count
			count++
			var off uint64
			var length uint32
			if keyMask&2 == 0 {
				length = uint32(strLen)
				if strLen > 0 {
					if useZC {
						off = chunkHi | uint64(sStart)
					} else {
						off = uint64(len(strArena))
						strArena = append(strArena, s...)
					}
				}
			}
			if idx < cap(entI64Str) {
				entI64Str = entI64Str[:idx+1]
				entI64Str[idx] = radixEntryI64Str{k0: k0, off: off, length: length, nullMask: keyMask}
			} else {
				entI64Str = append(entI64Str, radixEntryI64Str{k0: k0, off: off, length: length, nullMask: keyMask})
			}
			if idx < cap(counts) {
				counts = counts[:idx+1]
				counts[idx] = rowCnt
			} else {
				counts = append(counts, rowCnt)
			}
			meta[slot] = wantMeta
			slots[slot] = uint32(idx)
			if isPre {
				if rowCnt != 1 {
					allSingleRow = false
				}
				if rowCnt > maxCountStar {
					maxCountStar = rowCnt
				}
			}
		}
		syncOut()
		return nil
	}

	var valStack [8]uint64
	var valBuf []uint64
	if p.valInputCount <= len(valStack) {
		valBuf = valStack[:p.valInputCount]
	} else {
		valBuf = t.valBufScratch[:p.valInputCount]
	}
	var stateStack [8]radixAggState
	var states []radixAggState
	numAggs := len(p.aggs)
	if numAggs > 0 && p.supportsLocalPreAgg {
		if numAggs <= len(stateStack) {
			states = stateStack[:numAggs]
		} else {
			if cap(t.aggStateScratch) < numAggs {
				oldBytes := int64(cap(t.aggStateScratch)) * radixAggStateBytes
				newBytes := int64(numAggs) * radixAggStateBytes
				if t.budgetBytes > 0 && t.memBytes()-oldBytes+newBytes > t.budgetBytes {
					return errRadixPartitionTooLarge
				}
				if err := t.ensureSharedBudget(t.memBytes() - oldBytes + newBytes); err != nil {
					return err
				}
				t.aggStateScratch = nil
				t.aggStateScratch = make([]radixAggState, numAggs)
			}
			states = t.aggStateScratch[:numAggs]
		}
	}
	valStart := keyOff + 8
	lenOff := valStart + p.valInputCount*8
	preLenOff := preFixed - 4
	for pos < n {
		if rowIter&1023 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		rowIter++
		recMask, h := readRadixRecordHeader(chunk[pos:], packHdr)
		if preFlag != 0 && byte(recMask)&preFlag != 0 {
			_ = chunk[pos+preFixed-1]
			keyMask := uint8(recMask & 3)
			k0 := int64(binary.LittleEndian.Uint64(chunk[pos+keyOff:]))
			readPreAggStates(chunk[pos+valStart:], p.aggs, states)
			strLen := int(binary.LittleEndian.Uint32(chunk[pos+preLenOff:]))
			sStart := pos + preFixed
			sEnd := sStart + strLen
			pos = sEnd
			t.allSingleRow = false
			idx, isNew, err := t.findOrInsertI64StrExWithHash(k0, chunk[sStart:sEnd], keyMask, h, chunkHi|uint64(sStart), useZC)
			if err != nil {
				return err
			}
			if numAggs > 0 {
				if isNew {
					base := idx * numAggs
					copy(t.aggs[base:base+numAggs], states)
				} else {
					t.mergeAggStates(idx, states)
				}
			}
			continue
		}
		_ = chunk[pos+fixed-1]
		k0 := int64(binary.LittleEndian.Uint64(chunk[pos+keyOff:]))
		for vi := 0; vi < p.valInputCount; vi++ {
			valBuf[vi] = binary.LittleEndian.Uint64(chunk[pos+valStart+vi*8:])
		}
		strLen := int(binary.LittleEndian.Uint32(chunk[pos+lenOff:]))
		sStart := pos + fixed
		sEnd := sStart + strLen
		pos = sEnd
		idx, isNew, err := t.findOrInsertI64StrExWithHash(k0, chunk[sStart:sEnd], uint8(recMask&3), h, chunkHi|uint64(sStart), useZC)
		if err != nil {
			return err
		}
		if numAggs > 0 {
			if isNew {
				t.initAggs(idx, recMask, valBuf)
			} else {
				t.allSingleRow = false
				t.updateAggs(idx, recMask, valBuf)
			}
		} else if !isNew {
			t.allSingleRow = false
		}
	}
	return nil
}

func (t *radixPartTable) consumeChunkI64I64Str(ctx context.Context, chunk []byte) error {
	p := t.plan
	n := len(chunk)
	if n == 0 {
		return nil
	}
	useZC := t.zeroCopyChunks
	var chunkHi uint64
	if useZC {
		chunkIdx, err := t.appendZeroCopyChunkRef(chunk)
		if err != nil {
			return err
		}
		chunkHi = uint64(chunkIdx) << 32
	}
	chunkRefs := t.chunkRefs
	packHdr := p.packHashMask
	keyOff := p.keyOffset
	preFlag := byte(p.preAggBit)
	preFixed := p.preAggFixedBytes
	fixed := p.fixedBytes
	pos := 0
	chunkBase := unsafe.Pointer(unsafe.SliceData(chunk))
	rowIter := 0

	if p.countStarOnly {
		dictRefs := t.dictRefs
		allowDictRef := p.supportsDictRef()
		lenOff := keyOff + 16
		preLenOff := preFixed - 4
		curGenHi := uint16(t.gen) << 8
		meta := t.slotMeta
		slots := t.slots
		mask := uint64(len(meta) - 1)
		growAt := t.growAt
		count := t.count
		budgetBytes := t.budgetBytes
		entI64I64Str := t.entI64I64Str
		counts := t.counts
		strArena := t.strArena
		allSingleRow := t.allSingleRow
		maxCountStar := t.maxCountStar
		syncOut := func() {
			t.count = count
			t.entI64I64Str = entI64I64Str
			t.counts = counts
			t.strArena = strArena
			t.allSingleRow = allSingleRow
			if count > 0 && maxCountStar == 0 {
				maxCountStar = 1
			}
			t.maxCountStar = maxCountStar
		}
		fastLimit := min(growAt, min(cap(entI64I64Str), cap(counts)))
		for pos < n {
			if rowIter&4095 == 0 {
				if err := ctx.Err(); err != nil {
					syncOut()
					return err
				}
			}
			rowIter++
			// Fast path for packed non-null dict-ref records (both 32B raw and 40B preAgg, e.g. Q18).
			if packHdr && allowDictRef {
				hdr := binary.LittleEndian.Uint64((*[8]byte)(unsafe.Add(chunkBase, uintptr(pos)))[:])
				hdrHi := uint8(hdr >> 56)
				if hdrHi == radixDictRefFlag || (preFlag != 0 && hdrHi == (preFlag|radixDictRefFlag)) {
					var k0, k1 int64
					var rowCnt int64 = 1
					var refCode uint64
					isPreRec := hdrHi != radixDictRefFlag
					if isPreRec {
						_ = chunk[pos+39]
						rec := (*[40]byte)(unsafe.Add(chunkBase, uintptr(pos)))
						k0 = int64(binary.LittleEndian.Uint64(rec[8:16]))
						k1 = int64(binary.LittleEndian.Uint64(rec[16:24]))
						rowCnt = int64(binary.LittleEndian.Uint64(rec[24:32]))
						refCode = binary.LittleEndian.Uint64(rec[32:40])
						pos += 40
					} else {
						_ = chunk[pos+31]
						rec := (*[32]byte)(unsafe.Add(chunkBase, uintptr(pos)))
						k0 = int64(binary.LittleEndian.Uint64(rec[8:16]))
						k1 = int64(binary.LittleEndian.Uint64(rec[16:24]))
						refCode = binary.LittleEndian.Uint64(rec[24:32])
						pos += 32
					}

					wantMeta := curGenHi | uint16(radixH2(hdr))
					slot := hdr & mask
					found := -1
					var resolved []byte
					resolvedReady := false
					for {
						m := meta[slot]
						if m&0xFF00 != curGenHi {
							break
						}
						if m == wantMeta {
							idx := slots[slot]
							e := &entI64I64Str[idx]
							if e.k0 == k0 && e.k1 == k1 && e.nullMask == 0 {
								if e.isDictRef != 0 && e.off == refCode {
									found = int(idx)
									break
								}
								if !resolvedReady {
									resolved = resolveRadixDictRef(dictRefs, refCode)
									resolvedReady = true
								}
								var existing []byte
								if e.isDictRef != 0 {
									existing = resolveRadixDictRef(dictRefs, e.off)
								} else if e.length > 0 {
									if useZC {
										so := e.off & 0xFFFFFFFF
										existing = chunkRefs[e.off>>32][so : so+uint64(e.length)]
									} else {
										existing = strArena[e.off : e.off+uint64(e.length)]
									}
								}
								if len(existing) == len(resolved) && (len(resolved) == 0 || bytes.Equal(existing, resolved)) {
									found = int(idx)
									break
								}
							}
						}
						slot = (slot + 1) & mask
					}
					if found >= 0 {
						allSingleRow = false
						c := counts[found] + rowCnt
						counts[found] = c
						if c > maxCountStar {
							maxCountStar = c
						}
						continue
					}
					if count < fastLimit {
						idx := count
						count++
						entI64I64Str = entI64I64Str[:idx+1]
						entI64I64Str[idx] = radixEntryI64I64Str{k0: k0, k1: k1, off: refCode, isDictRef: 1}
						counts = counts[:idx+1]
						counts[idx] = rowCnt
						meta[slot] = wantMeta
						slots[slot] = uint32(idx)
						if isPreRec {
							if rowCnt != 1 {
								allSingleRow = false
							}
							if rowCnt > maxCountStar {
								maxCountStar = rowCnt
							}
						}
						continue
					}
					if count >= growAt || (budgetBytes > 0 && (count >= cap(entI64I64Str) || count >= cap(counts))) {
						t.count = count
						t.entI64I64Str = entI64I64Str
						t.counts = counts
						t.strArena = strArena
						meta = nil
						slots = nil
						entI64I64Str = nil
						counts = nil
						strArena = nil
						prepErr := t.prepareInsertSlow(hdr, 0, &slot, &wantMeta)
						curGenHi = uint16(t.gen) << 8
						meta = t.slotMeta
						slots = t.slots
						mask = uint64(len(meta) - 1)
						growAt = t.growAt
						entI64I64Str = t.entI64I64Str
						counts = t.counts
						strArena = t.strArena
						if prepErr != nil {
							syncOut()
							return prepErr
						}
					}
					idx := count
					count++
					if idx < cap(entI64I64Str) {
						entI64I64Str = entI64I64Str[:idx+1]
						entI64I64Str[idx] = radixEntryI64I64Str{k0: k0, k1: k1, off: refCode, isDictRef: 1}
					} else {
						entI64I64Str = append(entI64I64Str, radixEntryI64I64Str{k0: k0, k1: k1, off: refCode, isDictRef: 1})
					}
					if idx < cap(counts) {
						counts = counts[:idx+1]
						counts[idx] = rowCnt
					} else {
						counts = append(counts, rowCnt)
					}
					fastLimit = min(growAt, min(cap(entI64I64Str), cap(counts)))
					meta[slot] = wantMeta
					slots[slot] = uint32(idx)
					if isPreRec {
						if rowCnt != 1 {
							allSingleRow = false
						}
						if rowCnt > maxCountStar {
							maxCountStar = rowCnt
						}
					}
					continue
				}
			}
			recMask, h := readRadixRecordHeader(chunk[pos:], packHdr)
			keyMask := uint8(recMask & 7)
			isPre := preFlag != 0 && byte(recMask)&preFlag != 0
			if allowDictRef && byte(recMask)&radixDictRefFlag != 0 {
				var k0, k1 int64
				var rowCnt int64 = 1
				var refCode uint64
				if isPre {
					_ = chunk[pos+39]
					rec := (*[40]byte)(unsafe.Add(chunkBase, uintptr(pos)))
					k0 = int64(binary.LittleEndian.Uint64(rec[8:16]))
					k1 = int64(binary.LittleEndian.Uint64(rec[16:24]))
					rowCnt = int64(binary.LittleEndian.Uint64(rec[24:32]))
					refCode = binary.LittleEndian.Uint64(rec[32:40])
					pos += 40
				} else {
					_ = chunk[pos+31]
					rec := (*[32]byte)(unsafe.Add(chunkBase, uintptr(pos)))
					k0 = int64(binary.LittleEndian.Uint64(rec[8:16]))
					k1 = int64(binary.LittleEndian.Uint64(rec[16:24]))
					refCode = binary.LittleEndian.Uint64(rec[24:32])
					pos += 32
				}

				wantMeta := curGenHi | uint16(radixH2(h))
				slot := h & mask
				found := -1
				var resolved []byte
				resolvedReady := false
				for {
					m := meta[slot]
					if m&0xFF00 != curGenHi {
						break
					}
					if m == wantMeta {
						idx := slots[slot]
						e := &entI64I64Str[idx]
						if e.k0 == k0 && e.k1 == k1 && e.nullMask == keyMask {
							if e.isDictRef != 0 && e.off == refCode {
								found = int(idx)
								break
							}
							if !resolvedReady {
								resolved = resolveRadixDictRef(dictRefs, refCode)
								resolvedReady = true
							}
							var existing []byte
							if e.isDictRef != 0 {
								existing = resolveRadixDictRef(dictRefs, e.off)
							} else if e.length > 0 {
								if useZC {
									so := e.off & 0xFFFFFFFF
									existing = chunkRefs[e.off>>32][so : so+uint64(e.length)]
								} else {
									existing = strArena[e.off : e.off+uint64(e.length)]
								}
							}
							if len(existing) == len(resolved) && (len(resolved) == 0 || bytes.Equal(existing, resolved)) {
								found = int(idx)
								break
							}
						}
					}
					slot = (slot + 1) & mask
				}
				if found >= 0 {
					allSingleRow = false
					c := counts[found] + rowCnt
					counts[found] = c
					if c > maxCountStar {
						maxCountStar = c
					}
					continue
				}
				if count >= growAt || (budgetBytes > 0 && (count >= cap(entI64I64Str) || count >= cap(counts))) {
					t.count = count
					t.entI64I64Str = entI64I64Str
					t.counts = counts
					t.strArena = strArena
					meta = nil
					slots = nil
					entI64I64Str = nil
					counts = nil
					strArena = nil
					prepErr := t.prepareInsertSlow(h, 0, &slot, &wantMeta)
					curGenHi = uint16(t.gen) << 8
					meta = t.slotMeta
					slots = t.slots
					mask = uint64(len(meta) - 1)
					growAt = t.growAt
					entI64I64Str = t.entI64I64Str
					counts = t.counts
					strArena = t.strArena
					if prepErr != nil {
						syncOut()
						return prepErr
					}
				}
				idx := count
				count++
				if idx < cap(entI64I64Str) {
					entI64I64Str = entI64I64Str[:idx+1]
					entI64I64Str[idx] = radixEntryI64I64Str{k0: k0, k1: k1, off: refCode, nullMask: keyMask, isDictRef: 1}
				} else {
					entI64I64Str = append(entI64I64Str, radixEntryI64I64Str{k0: k0, k1: k1, off: refCode, nullMask: keyMask, isDictRef: 1})
				}
				if idx < cap(counts) {
					counts = counts[:idx+1]
					counts[idx] = rowCnt
				} else {
					counts = append(counts, rowCnt)
				}
				meta[slot] = wantMeta
				slots[slot] = uint32(idx)
				if isPre {
					if rowCnt != 1 {
						allSingleRow = false
					}
					if rowCnt > maxCountStar {
						maxCountStar = rowCnt
					}
				}
				continue
			}

			var k0, k1 int64
			var rowCnt int64 = 1
			var strLen, sStart, sEnd int
			if isPre {
				_ = chunk[pos+preFixed-1]
				k0 = int64(binary.LittleEndian.Uint64(chunk[pos+keyOff:]))
				k1 = int64(binary.LittleEndian.Uint64(chunk[pos+keyOff+8:]))
				rowCnt = int64(binary.LittleEndian.Uint64(chunk[pos+keyOff+16:]))
				strLen = int(binary.LittleEndian.Uint32(chunk[pos+preLenOff:]))
				sStart = pos + preFixed
				sEnd = sStart + strLen
				pos = sEnd
			} else {
				_ = chunk[pos+fixed-1]
				k0 = int64(binary.LittleEndian.Uint64(chunk[pos+keyOff:]))
				k1 = int64(binary.LittleEndian.Uint64(chunk[pos+keyOff+8:]))
				strLen = int(binary.LittleEndian.Uint32(chunk[pos+lenOff:]))
				sStart = pos + fixed
				sEnd = sStart + strLen
				pos = sEnd
			}
			s := chunk[sStart:sEnd]

			wantMeta := curGenHi | uint16(radixH2(h))
			slot := h & mask
			found := -1
			for {
				m := meta[slot]
				if m&0xFF00 != curGenHi {
					break
				}
				if m == wantMeta {
					idx := slots[slot]
					e := &entI64I64Str[idx]
					if e.k0 == k0 && e.k1 == k1 && e.nullMask == keyMask {
						if keyMask&4 != 0 {
							found = int(idx)
							break
						}
						if e.isDictRef != 0 {
							existing := resolveRadixDictRef(dictRefs, e.off)
							if len(existing) == strLen && (strLen == 0 || bytes.Equal(existing, s)) {
								found = int(idx)
								break
							}
						} else if int(e.length) == strLen {
							if strLen == 0 {
								found = int(idx)
								break
							}
							var existing []byte
							if useZC {
								so := e.off & 0xFFFFFFFF
								existing = chunkRefs[e.off>>32][so : so+uint64(e.length)]
							} else {
								existing = strArena[e.off : e.off+uint64(e.length)]
							}
							if bytes.Equal(existing, s) {
								found = int(idx)
								break
							}
						}
					}
				}
				slot = (slot + 1) & mask
			}
			if found >= 0 {
				allSingleRow = false
				c := counts[found] + rowCnt
				counts[found] = c
				if c > maxCountStar {
					maxCountStar = c
				}
				continue
			}
			strAdd := 0
			if keyMask&4 == 0 && !useZC {
				strAdd = strLen
			}
			if count >= growAt || (budgetBytes > 0 && (count >= cap(entI64I64Str) || count >= cap(counts) || (strAdd > 0 && len(strArena)+strAdd > cap(strArena)))) {
				t.count = count
				t.entI64I64Str = entI64I64Str
				t.counts = counts
				t.strArena = strArena
				meta = nil
				slots = nil
				entI64I64Str = nil
				counts = nil
				strArena = nil
				prepErr := t.prepareInsertSlow(h, strAdd, &slot, &wantMeta)
				curGenHi = uint16(t.gen) << 8
				meta = t.slotMeta
				slots = t.slots
				mask = uint64(len(meta) - 1)
				growAt = t.growAt
				entI64I64Str = t.entI64I64Str
				counts = t.counts
				strArena = t.strArena
				if prepErr != nil {
					syncOut()
					return prepErr
				}
			}
			idx := count
			count++
			var off uint64
			var length uint32
			if keyMask&4 == 0 {
				length = uint32(strLen)
				if strLen > 0 {
					if useZC {
						off = chunkHi | uint64(sStart)
					} else {
						off = uint64(len(strArena))
						strArena = append(strArena, s...)
					}
				}
			}
			if idx < cap(entI64I64Str) {
				entI64I64Str = entI64I64Str[:idx+1]
				entI64I64Str[idx] = radixEntryI64I64Str{k0: k0, k1: k1, off: off, length: length, nullMask: keyMask}
			} else {
				entI64I64Str = append(entI64I64Str, radixEntryI64I64Str{k0: k0, k1: k1, off: off, length: length, nullMask: keyMask})
			}
			if idx < cap(counts) {
				counts = counts[:idx+1]
				counts[idx] = rowCnt
			} else {
				counts = append(counts, rowCnt)
			}
			meta[slot] = wantMeta
			slots[slot] = uint32(idx)
			if isPre {
				if rowCnt != 1 {
					allSingleRow = false
				}
				if rowCnt > maxCountStar {
					maxCountStar = rowCnt
				}
			}
		}
		syncOut()
		return nil
	}

	var valStack [8]uint64
	var valBuf []uint64
	if p.valInputCount <= len(valStack) {
		valBuf = valStack[:p.valInputCount]
	} else {
		valBuf = t.valBufScratch[:p.valInputCount]
	}
	var stateStack [8]radixAggState
	var states []radixAggState
	numAggs := len(p.aggs)
	if numAggs > 0 && p.supportsLocalPreAgg {
		if numAggs <= len(stateStack) {
			states = stateStack[:numAggs]
		} else {
			if cap(t.aggStateScratch) < numAggs {
				oldBytes := int64(cap(t.aggStateScratch)) * radixAggStateBytes
				newBytes := int64(numAggs) * radixAggStateBytes
				if t.budgetBytes > 0 && t.memBytes()-oldBytes+newBytes > t.budgetBytes {
					return errRadixPartitionTooLarge
				}
				if err := t.ensureSharedBudget(t.memBytes() - oldBytes + newBytes); err != nil {
					return err
				}
				t.aggStateScratch = nil
				t.aggStateScratch = make([]radixAggState, numAggs)
			}
			states = t.aggStateScratch[:numAggs]
		}
	}
	valStart := keyOff + 16
	lenOff := valStart + p.valInputCount*8
	preLenOff := preFixed - 4
	for pos < n {
		if rowIter&1023 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		rowIter++
		recMask, h := readRadixRecordHeader(chunk[pos:], packHdr)
		if preFlag != 0 && byte(recMask)&preFlag != 0 {
			_ = chunk[pos+preFixed-1]
			keyMask := uint8(recMask & 7)
			k0 := int64(binary.LittleEndian.Uint64(chunk[pos+keyOff:]))
			k1 := int64(binary.LittleEndian.Uint64(chunk[pos+keyOff+8:]))
			readPreAggStates(chunk[pos+valStart:], p.aggs, states)
			strLen := int(binary.LittleEndian.Uint32(chunk[pos+preLenOff:]))
			sStart := pos + preFixed
			sEnd := sStart + strLen
			pos = sEnd
			t.allSingleRow = false
			idx, isNew, err := t.findOrInsertI64I64StrExWithHash(k0, k1, chunk[sStart:sEnd], keyMask, h, chunkHi|uint64(sStart), useZC)
			if err != nil {
				return err
			}
			if numAggs > 0 {
				if isNew {
					base := idx * numAggs
					copy(t.aggs[base:base+numAggs], states)
				} else {
					t.mergeAggStates(idx, states)
				}
			}
			continue
		}
		_ = chunk[pos+fixed-1]
		k0 := int64(binary.LittleEndian.Uint64(chunk[pos+keyOff:]))
		k1 := int64(binary.LittleEndian.Uint64(chunk[pos+keyOff+8:]))
		for vi := 0; vi < p.valInputCount; vi++ {
			valBuf[vi] = binary.LittleEndian.Uint64(chunk[pos+valStart+vi*8:])
		}
		strLen := int(binary.LittleEndian.Uint32(chunk[pos+lenOff:]))
		sStart := pos + fixed
		sEnd := sStart + strLen
		pos = sEnd
		idx, isNew, err := t.findOrInsertI64I64StrExWithHash(k0, k1, chunk[sStart:sEnd], uint8(recMask&7), h, chunkHi|uint64(sStart), useZC)
		if err != nil {
			return err
		}
		if numAggs > 0 {
			if isNew {
				t.initAggs(idx, recMask, valBuf)
			} else {
				t.allSingleRow = false
				t.updateAggs(idx, recMask, valBuf)
			}
		} else if !isNew {
			t.allSingleRow = false
		}
	}
	return nil
}

func (t *radixPartTable) finalizeAggValue(entryIdx, ai int) Value {
	if t.plan.countStarOnly {
		if t.plan.useFlatI64Table() {
			if entryIdx == len(t.flatI64) {
				return Int64Value(int64(t.flatNullCount))
			}
			return Int64Value(int64(t.flatI64[entryIdx].count))
		}
		return Int64Value(t.counts[entryIdx])
	}
	spec := t.plan.aggs[ai]
	st := &t.aggs[entryIdx*len(t.plan.aggs)+ai]
	switch spec.op {
	case AggCountStar, AggCount:
		return Int64Value(st.count)
	case AggSum:
		if st.count == 0 {
			if t.semantics == NullSemanticsMongo {
				return Int64Value(0)
			}
			return NullValue()
		}
		if spec.isFloat {
			return Float64Value(math.Float64frombits(uint64(st.i64)))
		}
		if st.hi == st.i64>>63 {
			return Int64Value(st.i64)
		}
		sb := int128ToBigInt(uint64(st.i64), st.hi)
		if sb.IsInt64() {
			return Int64Value(sb.Int64())
		}
		if t.semantics != NullSemanticsMongo && sb.IsUint64() {
			return Uint64Value(sb.Uint64())
		}
		if t.exactSumStr {
			return StringValue(sb.String())
		}
		f, _ := new(big.Float).SetInt(sb).Float64()
		return Float64Value(f)
	case AggAvg:
		if st.count == 0 {
			return NullValue()
		}
		if spec.isFloat {
			return Float64Value(math.Float64frombits(uint64(st.i64)) / float64(st.count))
		}
		var sumF float64
		if st.hi == st.i64>>63 {
			sumF = float64(st.i64)
		} else {
			sumF, _ = new(big.Float).SetInt(int128ToBigInt(uint64(st.i64), st.hi)).Float64()
		}
		return Float64Value(sumF / float64(st.count))
	case AggMin, AggMax:
		if st.count == 0 {
			return NullValue()
		}
		if spec.isFloat {
			return Float64Value(math.Float64frombits(uint64(st.i64)))
		}
		return Int64Value(st.i64)
	default:
		return NullValue()
	}
}

// validateDerivedKeys verifies that no distinct key in t.entI64 / t.flatI64
// triggers an evaluation error (e.g. int64 overflow or division by zero) in any
// derived functional-dependency key expression. Called only when
// plan.hasDerivedKeys && !plan.derivedKeysInfallible, before Top-K pruning can
// skip entries.
func (t *radixPartTable) validateDerivedKeys(ctx context.Context, arena *ByteArena) error {
	p := t.plan
	if !p.hasDerivedKeys || p.derivedKeysInfallible {
		return nil
	}
	safeMin := p.derivedSafeMin
	safeMax := p.derivedSafeMax
	var baseTup [1]Value
	emptyMeta := RowMeta{}
	if p.useFlatI64Table() {
		flat := t.flatI64
		for blk := 0; blk < len(flat); blk += 4096 {
			if err := ctx.Err(); err != nil {
				return err
			}
			end := min(blk+4096, len(flat))
			for i := blk; i < end; i++ {
				if flat[i].count == 0 {
					continue
				}
				k := flat[i].key
				if k >= safeMin && k <= safeMax {
					continue
				}
				baseTup[0] = Int64Value(k)
				for _, expr := range p.derivedValidateExprs {
					if _, err := expr.Eval(baseTup[:], emptyMeta, arena, t.semantics); err != nil {
						arena.Reset()
						return err
					}
					arena.Reset()
				}
			}
		}
		if t.flatNullCount > 0 {
			baseTup[0] = NullValue()
			for _, expr := range p.derivedValidateExprs {
				if _, err := expr.Eval(baseTup[:], emptyMeta, arena, t.semantics); err != nil {
					arena.Reset()
					return err
				}
				arena.Reset()
			}
		}
		return nil
	}
	for i := 0; i < t.count; i++ {
		if i&1023 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		e := &t.entI64[i]
		if e.isNull == 0 && e.key >= safeMin && e.key <= safeMax {
			continue
		}
		if e.isNull != 0 {
			baseTup[0] = NullValue()
		} else {
			baseTup[0] = Int64Value(e.key)
		}
		for _, expr := range p.derivedValidateExprs {
			if _, err := expr.Eval(baseTup[:], emptyMeta, arena, t.semantics); err != nil {
				arena.Reset()
				return err
			}
			arena.Reset()
		}
	}
	return nil
}

func (t *radixPartTable) fillTuple(entryIdx int, dst []Value, cloneStrings bool, arena *ByteArena) error {
	p := t.plan
	var k0Val, k1Val, strVal Value
	var err error
	switch p.shape {
	case radixShapeInt64:
		if p.useFlatI64Table() {
			if entryIdx == len(t.flatI64) {
				k0Val = NullValue()
			} else {
				k0Val, err = materializeRadixIntKeyVal(t.flatI64[entryIdx].key, p.intKeys[0].isDateTrunc, cloneStrings, arena)
				if err != nil {
					return err
				}
			}
		} else {
			e := &t.entI64[entryIdx]
			if e.isNull != 0 {
				k0Val = NullValue()
			} else {
				k0Val, err = materializeRadixIntKeyVal(e.key, p.intKeys[0].isDateTrunc, cloneStrings, arena)
				if err != nil {
					return err
				}
			}
		}
	case radixShapeInt64Pair:
		e := &t.entPair[entryIdx]
		if e.nullMask&1 != 0 {
			k0Val = NullValue()
		} else {
			k0Val, err = materializeRadixIntKeyVal(e.k0, p.intKeys[0].isDateTrunc, cloneStrings, arena)
			if err != nil {
				return err
			}
		}
		if e.nullMask&2 != 0 {
			k1Val = NullValue()
		} else {
			k1Val, err = materializeRadixIntKeyVal(e.k1, p.intKeys[1].isDateTrunc, cloneStrings, arena)
			if err != nil {
				return err
			}
		}
	case radixShapeString:
		e := &t.entStr[entryIdx]
		if e.isNull != 0 {
			strVal = NullValue()
		} else {
			b := t.entryStrBytes(e.off, e.length, e.isDictRef)
			if cloneStrings {
				strVal = StringValue(string(b))
			} else {
				strVal = StringBytesValue(b)
			}
		}
	case radixShapeInt64String:
		e := &t.entI64Str[entryIdx]
		if e.nullMask&1 != 0 {
			k0Val = NullValue()
		} else {
			k0Val, err = materializeRadixIntKeyVal(e.k0, p.intKeys[0].isDateTrunc, cloneStrings, arena)
			if err != nil {
				return err
			}
		}
		if e.nullMask&2 != 0 {
			strVal = NullValue()
		} else {
			b := t.entryStrBytes(e.off, e.length, e.isDictRef)
			if cloneStrings {
				strVal = StringValue(string(b))
			} else {
				strVal = StringBytesValue(b)
			}
		}
	case radixShapeInt64Int64String:
		e := &t.entI64I64Str[entryIdx]
		if e.nullMask&1 != 0 {
			k0Val = NullValue()
		} else {
			k0Val, err = materializeRadixIntKeyVal(e.k0, p.intKeys[0].isDateTrunc, cloneStrings, arena)
			if err != nil {
				return err
			}
		}
		if e.nullMask&2 != 0 {
			k1Val = NullValue()
		} else {
			k1Val, err = materializeRadixIntKeyVal(e.k1, p.intKeys[1].isDateTrunc, cloneStrings, arena)
			if err != nil {
				return err
			}
		}
		if e.nullMask&4 != 0 {
			strVal = NullValue()
		} else {
			b := t.entryStrBytes(e.off, e.length, e.isDictRef)
			if cloneStrings {
				strVal = StringValue(string(b))
			} else {
				strVal = StringBytesValue(b)
			}
		}
	}

	numKeys := len(p.origKeyRole)
	var baseTup [1]Value
	if p.hasDerivedKeys {
		baseTup[0] = k0Val
	}
	emptyMeta := RowMeta{}
	for i, role := range p.origKeyRole {
		switch role {
		case radixKeyRoleInt0:
			dst[i] = k0Val
		case radixKeyRoleInt1:
			dst[i] = k1Val
		case radixKeyRoleDerived:
			v, err := p.derivedKeyExpr[i].Eval(baseTup[:], emptyMeta, arena, t.semantics)
			if err != nil {
				return err
			}
			if cloneStrings {
				v = CloneValueOwned(v)
			}
			dst[i] = v
		default:
			dst[i] = strVal
		}
	}
	for ai := range p.aggs {
		dst[numKeys+ai] = t.finalizeAggValue(entryIdx, ai)
	}
	return nil
}

// entryOwnedBytesBound returns a zero-allocation conservative upper bound on
// tupleOwnedBytes(row) for the row produced by materializeEntryOwned(entryIdx).
func (t *radixPartTable) entryOwnedBytesBound(entryIdx int) int64 {
	p := t.plan
	// tupleOwnedBytes counts valueElemSize for the slice slot plus
	// ValueApproxBytes(v), which adds another valueElemSize per Value plus
	// string/bytes payload length.
	b := int64(len(p.origKeyRole)+len(p.aggs)) * (2 * valueElemSize)
	switch p.shape {
	case radixShapeString:
		e := &t.entStr[entryIdx]
		if e.isNull == 0 {
			b += int64(len(t.entryStrBytes(e.off, e.length, e.isDictRef)))
		}
	case radixShapeInt64String:
		e := &t.entI64Str[entryIdx]
		if e.nullMask&2 == 0 {
			b += int64(len(t.entryStrBytes(e.off, e.length, e.isDictRef)))
		}
	case radixShapeInt64Int64String:
		e := &t.entI64I64Str[entryIdx]
		if e.nullMask&4 == 0 {
			b += int64(len(t.entryStrBytes(e.off, e.length, e.isDictRef)))
		}
	}
	if p.hasDateTruncKey {
		for i := 0; i < p.numIntKeys; i++ {
			if p.intKeys[i].isDateTrunc {
				b += 32
			}
		}
	}
	if t.exactSumStr && !p.countStarOnly {
		nAggs := len(p.aggs)
		base := entryIdx * nAggs
		for ai, spec := range p.aggs {
			if spec.op == AggSum && !spec.isFloat {
				st := &t.aggs[base+ai]
				if st.count != 0 && st.hi != st.i64>>63 {
					b += 48
				}
			}
		}
	}
	return b
}

func (t *radixPartTable) materializeEntryOwned(entryIdx int, arena *ByteArena) ([]Value, error) {
	row := make([]Value, len(t.plan.origKeyRole)+len(t.plan.aggs))
	err := t.fillTuple(entryIdx, row, true, arena)
	if arena != nil && (t.plan.hasDerivedKeys || t.plan.hasDateTruncKey) {
		arena.Reset()
	}
	if err != nil {
		return nil, err
	}
	return row, nil
}

// readSlotValue reads a single group-tuple slot (group key or finalized aggregate)
// without materializing the rest of the tuple. String keys are returned uncloned
// (backed by t.strArena) matching fillTuple(..., false).
func (t *radixPartTable) readSlotValue(entryIdx, slot int, arena *ByteArena) (Value, error) {
	p := t.plan
	numKeys := len(p.origKeyRole)
	if slot >= numKeys {
		return t.finalizeAggValue(entryIdx, slot-numKeys), nil
	}
	role := p.origKeyRole[slot]
	if role == radixKeyRoleDerived {
		var baseTup [1]Value
		if p.useFlatI64Table() {
			if entryIdx == len(t.flatI64) {
				baseTup[0] = NullValue()
			} else {
				baseTup[0] = Int64Value(t.flatI64[entryIdx].key)
			}
		} else {
			e := &t.entI64[entryIdx]
			if e.isNull != 0 {
				baseTup[0] = NullValue()
			} else {
				baseTup[0] = Int64Value(e.key)
			}
		}
		return p.derivedKeyExpr[slot].Eval(baseTup[:], RowMeta{}, arena, t.semantics)
	}
	switch p.shape {
	case radixShapeInt64:
		if p.useFlatI64Table() {
			if entryIdx == len(t.flatI64) {
				return NullValue(), nil
			}
			return materializeRadixIntKeyVal(t.flatI64[entryIdx].key, p.intKeys[0].isDateTrunc, false, arena)
		}
		e := &t.entI64[entryIdx]
		if e.isNull != 0 {
			return NullValue(), nil
		}
		return materializeRadixIntKeyVal(e.key, p.intKeys[0].isDateTrunc, false, arena)
	case radixShapeInt64Pair:
		e := &t.entPair[entryIdx]
		if role == 0 {
			if e.nullMask&1 != 0 {
				return NullValue(), nil
			}
			return materializeRadixIntKeyVal(e.k0, p.intKeys[0].isDateTrunc, false, arena)
		}
		if e.nullMask&2 != 0 {
			return NullValue(), nil
		}
		return materializeRadixIntKeyVal(e.k1, p.intKeys[1].isDateTrunc, false, arena)
	case radixShapeString:
		e := &t.entStr[entryIdx]
		if e.isNull != 0 {
			return NullValue(), nil
		}
		return StringBytesValue(t.entryStrBytes(e.off, e.length, e.isDictRef)), nil
	case radixShapeInt64String:
		e := &t.entI64Str[entryIdx]
		if role == 0 {
			if e.nullMask&1 != 0 {
				return NullValue(), nil
			}
			return materializeRadixIntKeyVal(e.k0, p.intKeys[0].isDateTrunc, false, arena)
		}
		if e.nullMask&2 != 0 {
			return NullValue(), nil
		}
		return StringBytesValue(t.entryStrBytes(e.off, e.length, e.isDictRef)), nil
	case radixShapeInt64Int64String:
		e := &t.entI64I64Str[entryIdx]
		switch role {
		case 0:
			if e.nullMask&1 != 0 {
				return NullValue(), nil
			}
			return materializeRadixIntKeyVal(e.k0, p.intKeys[0].isDateTrunc, false, arena)
		case 1:
			if e.nullMask&2 != 0 {
				return NullValue(), nil
			}
			return materializeRadixIntKeyVal(e.k1, p.intKeys[1].isDateTrunc, false, arena)
		default:
			if e.nullMask&4 != 0 {
				return NullValue(), nil
			}
			return StringBytesValue(t.entryStrBytes(e.off, e.length, e.isDictRef)), nil
		}
	}
	return NullValue(), nil
}

// ---------------------------------------------------------------------------
// Adaptive Phase-2 in-memory L2 sub-partitioning (zero re-hashing)
// ---------------------------------------------------------------------------

const (
	radixPhase2L2SubShift            = 32 // bits 32..37: independent of top partition bits (>=54), H2 (40..47), and low L2 slot bits
	radixPhase2L2MinRows             = 24_000
	radixPhase2L2SplitThresholdBytes = 1 << 20   // 1 MiB working set threshold
	radixPhase2L2TargetBytes         = 768 << 10 // 768 KiB target per L2-resident sub-partition
	radixPhase2L2MinSubParts         = 8
	radixPhase2L2MaxSubParts         = 16
	radixMaxRetainedL2SubBufBytes    = 4 << 20 // cap retained/pooled per-worker temporary sub-buffers
)

// alignGoAllocBytes rounds large (>32 KiB) slice byte requests up to Go's
// 8 KiB span page size so worst-case Phase-2 budget checks remain sound
// without 2x over-estimation.
func alignGoAllocBytes(n int64) int64 {
	if n > 32768 {
		return (n + 8191) &^ 8191
	}
	return n
}

func (p *radixGroupByPlan) estimatePhase2TableBytes(rows int64) int64 {
	if rows <= 0 {
		return 0
	}
	buckets := computeRadixInitBuckets(rows, 0)
	if p.useFlatI64Table() {
		return int64(buckets) * radixFlatI64SlotBytes
	}
	perRow := p.entryStructBytes()
	if p.countStarOnly {
		perRow += 8
	} else {
		perRow += int64(len(p.aggs)) * radixAggStateBytes
	}
	return int64(buckets)*radixBucketBytes + rows*perRow
}

// worstCasePhase2TableBytes returns a tight conservative upper bound on
// radixPartTable.memBytes() for a sub-partition with rows tuples and totalBytes
// bytes. Because Phase-2 L2 sub-splits pre-size entry/agg slices directly to
// exact initCnt (<= rows distinct entries), entry capacity only needs Go size-
// class headroom (rows + rows/8) rather than 2x slice doubling.
func (p *radixGroupByPlan) worstCasePhase2TableBytes(rows, totalBytes int64, zeroCopyChunks bool) int64 {
	if rows <= 0 {
		return 0
	}
	buckets := computeRadixInitBuckets(rows, 0)
	for int64(radixGrowAt(buckets)) <= rows && buckets < (1<<30) {
		buckets <<= 1
	}
	if p.useFlatI64Table() {
		return alignGoAllocBytes(int64(buckets) * radixFlatI64SlotBytes)
	}
	entCap := max(int64(64), rows+rows/8)
	n := int64(buckets)*radixBucketBytes + alignGoAllocBytes(entCap*p.entryStructBytes()) + p.phase2TableScratchBytes()
	if p.countStarOnly {
		n += alignGoAllocBytes(entCap * 8)
	} else if len(p.aggs) > 0 {
		n += alignGoAllocBytes(entCap * int64(len(p.aggs)) * radixAggStateBytes)
	}
	if p.hasStrKey {
		if zeroCopyChunks {
			n += radixChunkRefsWorstCaseBytes(1)
		} else {
			strCap := totalBytes * 2
			if strCap < 4096 {
				strCap = 4096
			}
			n += strCap
		}
	}
	return n
}

// reusableTableFitsBudget reports whether reusing t for a sub-partition of
// (rows, totalBytes) stays strictly within budget (accounting for max of
// existing slice capacities and required pre-sized capacities).
func reusableTableFitsBudget(t *radixPartTable, plan *radixGroupByPlan, rows, totalBytes int64, zeroCopyChunks bool, budget int64) bool {
	if budget <= 0 {
		return true
	}
	needBuckets := computeRadixInitBuckets(rows, 0)
	for int64(radixGrowAt(needBuckets)) <= rows && needBuckets < (1<<30) {
		needBuckets <<= 1
	}
	if plan.useFlatI64Table() {
		otherMem := t.memBytes() - int64(cap(t.flatI64))*radixFlatI64SlotBytes
		flatMem := max(int64(cap(t.flatI64))*radixFlatI64SlotBytes, alignGoAllocBytes(int64(needBuckets)*radixFlatI64SlotBytes))
		return otherMem+flatMem <= budget
	}
	bCap := max(int64(cap(t.slotMeta)), int64(needBuckets))
	sCap := max(int64(cap(t.slots)), int64(needBuckets))
	entNeed := max(int64(64), rows+rows/8)
	var entCur int64
	switch plan.shape {
	case radixShapeInt64:
		entCur = int64(cap(t.entI64))
	case radixShapeInt64Pair:
		entCur = int64(cap(t.entPair))
	case radixShapeString:
		entCur = int64(cap(t.entStr))
	case radixShapeInt64String:
		entCur = int64(cap(t.entI64Str))
	case radixShapeInt64Int64String:
		entCur = int64(cap(t.entI64I64Str))
	}
	entryBytes := plan.entryStructBytes()
	n := bCap*2 + sCap*4 + max(entCur*entryBytes, alignGoAllocBytes(entNeed*entryBytes))
	if plan.countStarOnly {
		n += max(int64(cap(t.counts))*8, alignGoAllocBytes(entNeed*8))
	} else if len(plan.aggs) > 0 {
		n += max(int64(cap(t.aggs))*radixAggStateBytes, alignGoAllocBytes(entNeed*int64(len(plan.aggs))*radixAggStateBytes))
	}
	if plan.hasStrKey {
		if zeroCopyChunks {
			n += int64(cap(t.strArena)) + max(int64(cap(t.chunkRefs))*radixChunkRefBytes, radixChunkRefsWorstCaseBytes(1))
		} else {
			n += max(int64(cap(t.strArena)), max(int64(4096), totalBytes*2)) + int64(cap(t.chunkRefs))*radixChunkRefBytes
		}
	} else {
		n += int64(cap(t.chunkRefs)) * radixChunkRefBytes
	}
	n += int64(cap(t.wordsScratch)) * 8
	n += max(int64(cap(t.valBufScratch))*8, int64(plan.phase2TableValScratchLen())*8)
	n += max(int64(cap(t.aggStateScratch))*radixAggStateBytes, int64(plan.phase2TableAggStateScratchLen())*radixAggStateBytes)
	return n <= budget
}

// estimateRadixPartitionDistinct estimates distinct keys in a partition of
// radixShapeInt64 / radixShapeInt64Pair from a bounded sample of in-memory
// chunks (<= 1024 keys, zero heap allocation via a stack 4096-entry open
// addressed set) so chooseRadixL2SubPartitions does not trigger an expensive
// L2 re-scatter when raw row count rc is high (e.g. 200k ClientIP rows/part)
// but actual distinct cardinality per partition is L2-resident (~7.4k/part).
// Returns (estDistinct, ok). When ok == false (e.g. spilled partition or
// unsupported layout), callers fall back conservatively to rc.
func estimateRadixPartitionDistinct(plan *radixGroupByPlan, st *radixSpillStore, partIdx int, rc int64) (int64, bool) {
	if plan == nil || st == nil || rc < radixPhase2L2MinRows {
		return rc, false
	}
	if plan.shape != radixShapeInt64 && plan.shape != radixShapeInt64Pair {
		return rc, false
	}
	p := &st.parts[partIdx]
	if p.spilled || len(p.chunks) == 0 {
		return rc, false
	}
	const (
		sampleTarget = 1024
		setSize      = 4096
		setMask      = setSize - 1
	)
	var seen [setSize]uint64
	var used [setSize]uint8
	sampled := 0
	distinct := 0
	insert := func(fp uint64) {
		sampled++
		slot := fp & setMask
		for {
			if used[slot] == 0 {
				used[slot] = 1
				seen[slot] = fp
				distinct++
				return
			}
			if seen[slot] == fp {
				return
			}
			slot = (slot + 1) & setMask
		}
	}
	nChunks := len(p.chunks)
	chunkStep := 1
	if nChunks > 16 {
		chunkStep = nChunks / 16
	}
	perChunkBudget := (sampleTarget + 15) / 16
	if nChunks < 16 {
		perChunkBudget = (sampleTarget + nChunks - 1) / nChunks
	}
	rawFlag := plan.useFlatI64Table()
	preFlag := byte(plan.preAggBit)
	fixedW := plan.fixedBytes >> 3
	preFixedW := plan.preAggFixedBytes >> 3
	packedI32 := plan.supportsPackedI32Pair()
	if fixedW < 2 {
		return rc, false
	}
	for ci := 0; ci < nChunks && sampled < sampleTarget; ci += chunkStep {
		ch := p.chunks[ci]
		if len(ch) < 8 || !chunkIsZeroCopyUint64Words(ch) {
			return rc, false
		}
		words := unsafe.Slice((*uint64)(unsafe.Pointer(unsafe.SliceData(ch))), len(ch)>>3)
		wn := len(words)
		wi := 0
		chunkSampled := 0
		for wi < wn && chunkSampled < perChunkBudget && sampled < sampleTarget {
			hdr := words[wi]
			if rawFlag && byte(hdr>>56) == radixRawI64BlockFlag {
				cnt := int(hdr & 0x00FFFFFFFFFFFFFF)
				wi++
				if cnt <= 0 || wi+cnt > wn {
					return rc, false
				}
				stride := 1
				if cnt > perChunkBudget-chunkSampled && perChunkBudget-chunkSampled > 0 {
					stride = cnt / (perChunkBudget - chunkSampled)
					if stride < 1 {
						stride = 1
					}
				}
				for j := 0; j < cnt && chunkSampled < perChunkBudget && sampled < sampleTarget; j += stride {
					insert(fmix64(words[wi+j]))
					chunkSampled++
				}
				wi += cnt
				continue
			}
			flag := byte(hdr >> 56)
			step := fixedW
			if preFlag != 0 && flag&preFlag != 0 {
				step = preFixedW
			} else if packedI32 && flag&radixPackedI32PairFlag != 0 {
				step = 4
			}
			if step < 2 || wi+step > wn {
				return rc, false
			}
			if plan.shape == radixShapeInt64 {
				insert(fmix64(words[wi+1] ^ uint64(flag&1)))
			} else {
				if wi+2 >= wn {
					return rc, false
				}
				insert(radixHashInt64Pair0(int64(words[wi+1]), int64(words[wi+2])) ^ uint64(flag&3))
			}
			chunkSampled++
			wi += step
		}
	}
	if sampled < 256 {
		return rc, false
	}
	if distinct*10 >= sampled*9 {
		return rc, true
	}
	est := (rc * int64(distinct) * 2) / int64(sampled)
	if est < int64(distinct) {
		est = int64(distinct)
	}
	if est > rc {
		est = rc
	}
	return est, true
}

func chooseRadixL2SubPartitions(plan *radixGroupByPlan, rc, tb, budget int64) int {
	if hooks := radixTestHooks.Load(); hooks != nil {
		if hooks.forceL2SubParts < 0 {
			return 0
		}
		if hooks.forceL2SubParts > 0 {
			k := hooks.forceL2SubParts
			if k >= 2 && k <= radixPhase2L2MaxSubParts && k&(k-1) == 0 {
				if budget > 0 {
					estSubHT := plan.estimatePhase2TableBytes((rc + int64(k) - 1) / int64(k))
					if tb*2+estSubHT > budget {
						return 0
					}
				}
				return k
			}
		}
	}
	// Restrict adaptive Phase-2 L2 sub-splitting to compact fixed-width numeric
	// shapes. Variable-length string shapes pay prohibitive extra string copying
	// during scatterChunk compared to direct zero-copy probing.
	if plan.shape != radixShapeInt64 && plan.shape != radixShapeInt64Pair {
		return 0
	}
	if rc < radixPhase2L2MinRows {
		return 0
	}
	if plan.estimatePhase2TableBytes(rc) <= radixPhase2L2SplitThresholdBytes {
		return 0
	}
	k := radixPhase2L2MinSubParts
	for k < radixPhase2L2MaxSubParts && plan.estimatePhase2TableBytes((rc+int64(k)-1)/int64(k)) > radixPhase2L2TargetBytes {
		k <<= 1
	}
	if budget > 0 {
		estSubHT := plan.estimatePhase2TableBytes((rc + int64(k) - 1) / int64(k))
		if tb*2+estSubHT > budget {
			return 0
		}
	}
	return k
}

type radixL2SubSplitter struct {
	bufs         [][]byte
	counts       []int64
	wordsSc      []uint64
	budget       *radixPhase2Collector
	budgetMax    int64
	chargedBytes int64
	heldHolder   bool
}

func (s *radixL2SubSplitter) reserve(delta int64) bool {
	if delta <= 0 {
		return true
	}
	if s.budgetMax > 0 && s.chargedBytes+delta > s.budgetMax {
		return false
	}
	if s.budget != nil && s.budget.maxMem > 0 {
		if !s.heldHolder {
			if !s.budget.tryReserveActiveMemHeld(delta) {
				return false
			}
			s.heldHolder = true
		} else {
			if !s.budget.tryReserveActiveMem(delta) {
				return false
			}
		}
	}
	s.chargedBytes += delta
	return true
}

func (s *radixL2SubSplitter) refund(delta int64) {
	if delta <= 0 {
		return
	}
	if delta > s.chargedBytes {
		delta = s.chargedBytes
	}
	s.chargedBytes -= delta
	if s.budget != nil && s.budget.maxMem > 0 {
		s.budget.releaseActiveMem(delta)
		s.budget.broadcastMemReleased()
	}
}

func (s *radixL2SubSplitter) releaseSubBuf(sp int) {
	if s == nil || sp < 0 || sp >= len(s.bufs) {
		return
	}
	bufCap := int64(cap(s.bufs[sp]))
	s.bufs[sp] = nil
	if bufCap <= 0 {
		return
	}
	if bufCap > s.chargedBytes {
		bufCap = s.chargedBytes
	}
	s.chargedBytes -= bufCap
	if s.budget != nil && s.budget.maxMem > 0 {
		if s.heldHolder && s.chargedBytes == 0 {
			s.heldHolder = false
			s.budget.releaseActiveMemHolder(bufCap)
		} else {
			s.budget.releaseActiveMem(bufCap)
			s.budget.broadcastMemReleased()
		}
	}
}

func (s *radixL2SubSplitter) releaseBudget() {
	if s == nil {
		return
	}
	if s.budget != nil && s.budget.maxMem > 0 {
		if s.heldHolder {
			s.budget.releaseActiveMemHolder(s.chargedBytes)
		} else if s.chargedBytes > 0 {
			s.budget.releaseActiveMem(s.chargedBytes)
			s.budget.broadcastMemReleased()
		}
	}
	s.chargedBytes = 0
	s.heldHolder = false
	s.budget = nil
	s.budgetMax = 0
}

func (s *radixL2SubSplitter) prepareWithBudget(k, estPerSub int, budget *radixPhase2Collector, budgetMax int64) bool {
	s.budget = budget
	s.budgetMax = budgetMax
	s.chargedBytes = 0
	s.heldHolder = false
	if budget != nil && budget.maxMem > 0 {
		// Drop any uncharged pooled/retained buffers before reserving fresh
		// capacity so retained memory never bypasses the shared budget.
		s.release()
	}
	estPerSub = (estPerSub + 63) &^ 63
	if estPerSub < 1024 {
		estPerSub = 1024
	}
	var need int64
	for i := 0; i < k; i++ {
		var existingCap int
		if i < len(s.bufs) {
			existingCap = cap(s.bufs[i])
		}
		if existingCap < estPerSub {
			need += int64(estPerSub)
		} else {
			need += int64(existingCap)
		}
	}
	need += int64(cap(s.wordsSc)) * 8
	if !s.reserve(need) {
		s.budget = nil
		s.budgetMax = 0
		return false
	}
	s.prepare(k, estPerSub)
	return true
}

func (s *radixL2SubSplitter) growSubBuf(sp int, need int) ([]byte, error) {
	dst := s.bufs[sp]
	curCap := cap(dst)
	var newCap int
	if curCap >= 64<<10 {
		newCap = curCap + curCap/4
	} else {
		newCap = curCap * 2
	}
	if newCap < len(dst)+need {
		newCap = len(dst) + need
	}
	if newCap < 4096 {
		newCap = 4096
	}
	newCap = (newCap + 63) &^ 63
	if s.budget != nil || s.budgetMax > 0 {
		// Reserve the new backing array BEFORE allocating it while dst is
		// still live, publish the replacement into s.bufs[sp] so the old array
		// is no longer reachable, and only then refund dst's capacity.
		if !s.reserve(int64(newCap)) {
			return dst, errRadixL2BudgetExceeded
		}
		nb := make([]byte, len(dst), newCap)
		copy(nb, dst)
		s.bufs[sp] = nb
		if curCap > 0 {
			s.refund(int64(curCap))
		}
		return nb, nil
	}
	nb := make([]byte, len(dst), newCap)
	copy(nb, dst)
	s.bufs[sp] = nb
	return nb, nil
}

var radixL2SubSplitterPool sync.Pool

func acquireRadixL2SubSplitter() *radixL2SubSplitter {
	if v := radixL2SubSplitterPool.Get(); v != nil {
		return v.(*radixL2SubSplitter)
	}
	return &radixL2SubSplitter{}
}

func releaseRadixL2SubSplitter(s *radixL2SubSplitter) {
	if s == nil {
		return
	}
	s.shrinkIfOversized(radixMaxRetainedL2SubBufBytes)
	if s.totalCapBytes() > radixMaxRetainedL2SubBufBytes {
		s.release()
		return
	}
	for i := range s.bufs {
		s.bufs[i] = s.bufs[i][:0]
	}
	clear(s.counts)
	radixL2SubSplitterPool.Put(s)
}

func (s *radixL2SubSplitter) prepare(k, estPerSub int) {
	if cap(s.bufs) < k {
		s.bufs = make([][]byte, k)
	} else {
		s.bufs = s.bufs[:k]
	}
	if cap(s.counts) < k {
		s.counts = make([]int64, k)
	} else {
		s.counts = s.counts[:k]
		clear(s.counts)
	}
	estPerSub = (estPerSub + 63) &^ 63
	if estPerSub < 1024 {
		estPerSub = 1024
	}
	for i := 0; i < k; i++ {
		if cap(s.bufs[i]) < estPerSub {
			s.bufs[i] = make([]byte, 0, estPerSub)
		} else {
			s.bufs[i] = s.bufs[i][:0]
		}
	}
}

func (s *radixL2SubSplitter) totalCapBytes() int64 {
	var total int64
	for _, b := range s.bufs[:cap(s.bufs)] {
		total += int64(cap(b))
	}
	total += int64(cap(s.wordsSc)) * 8
	return total
}

func (s *radixL2SubSplitter) decodeChunkWords(chunk []byte) ([]uint64, error) {
	n := len(chunk)
	if n < 8 {
		return nil, nil
	}
	wn := n >> 3
	if chunkIsZeroCopyUint64Words(chunk) {
		return unsafe.Slice((*uint64)(unsafe.Pointer(unsafe.SliceData(chunk))), wn), nil
	}
	if wn > cap(s.wordsSc) {
		oldBytes := int64(cap(s.wordsSc)) * 8
		newBytes := int64(wn) * 8
		if s.budget != nil || s.budgetMax > 0 {
			// Reserve peak overlap (old + new wordsSc coexisting until replaced)
			// before allocating, then refund oldBytes immediately after replace.
			if !s.reserve(newBytes) {
				return nil, errRadixL2BudgetExceeded
			}
		}
		s.wordsSc = make([]uint64, wn)
		if oldBytes > 0 && (s.budget != nil || s.budgetMax > 0) {
			s.refund(oldBytes)
		}
	} else {
		s.wordsSc = s.wordsSc[:wn]
	}
	buf := s.wordsSc
	for i := 0; i < wn; i++ {
		buf[i] = binary.LittleEndian.Uint64(chunk[i*8:])
	}
	return buf, nil
}

func (s *radixL2SubSplitter) shrinkIfOversized(maxRetain int64) {
	if s == nil {
		return
	}
	total := s.totalCapBytes()
	if total > maxRetain {
		// Drop only oversized individual sub-buffers (largest first) until total
		// retained capacity is within maxRetain, avoiding full-array churn when
		// one skewed sub-bucket slightly exceeds the target.
		all := s.bufs[:cap(s.bufs)]
		for total > maxRetain {
			bestIdx := -1
			var bestCap int64
			for i, b := range all {
				if c := int64(cap(b)); c > bestCap {
					bestCap = c
					bestIdx = i
				}
			}
			if bestIdx < 0 || bestCap == 0 {
				break
			}
			all[bestIdx] = nil
			total -= bestCap
		}
	}
	if cap(s.wordsSc) > 8192 {
		s.wordsSc = nil
	} else {
		s.wordsSc = s.wordsSc[:0]
	}
}

func (s *radixL2SubSplitter) release() {
	if s == nil {
		return
	}
	s.bufs = nil
	s.counts = nil
	s.wordsSc = nil
}

func growRadixL2SubBuf(dst []byte, need int) []byte {
	curCap := cap(dst)
	var newCap int
	if curCap >= 64<<10 {
		// Grow large L2 sub-buffers by +25% rather than 2x to keep retained
		// buffers under radixMaxRetainedL2SubBufBytes (4 MiB) and avoid large
		// over-allocation spikes under tight memory budgets.
		newCap = curCap + curCap/4
	} else {
		newCap = curCap * 2
	}
	if newCap < len(dst)+need {
		newCap = len(dst) + need
	}
	if newCap < 4096 {
		newCap = 4096
	}
	newCap = (newCap + 63) &^ 63
	nb := make([]byte, len(dst), newCap)
	copy(nb, dst)
	return nb
}

func writeRadixWords(dst []byte, off int, words []uint64) {
	switch len(words) {
	case 4:
		d := dst[off:]
		_ = d[31]
		binary.LittleEndian.PutUint64(d[0:8], words[0])
		binary.LittleEndian.PutUint64(d[8:16], words[1])
		binary.LittleEndian.PutUint64(d[16:24], words[2])
		binary.LittleEndian.PutUint64(d[24:32], words[3])
		return
	case 3:
		d := dst[off:]
		_ = d[23]
		binary.LittleEndian.PutUint64(d[0:8], words[0])
		binary.LittleEndian.PutUint64(d[8:16], words[1])
		binary.LittleEndian.PutUint64(d[16:24], words[2])
		return
	case 2:
		d := dst[off:]
		_ = d[15]
		binary.LittleEndian.PutUint64(d[0:8], words[0])
		binary.LittleEndian.PutUint64(d[8:16], words[1])
		return
	case 1:
		binary.LittleEndian.PutUint64(dst[off:off+8], words[0])
		return
	case 0:
		return
	}
	if radixNativeLE {
		srcBytes := unsafe.Slice((*byte)(unsafe.Pointer(unsafe.SliceData(words))), len(words)<<3)
		copy(dst[off:], srcBytes)
		return
	}
	for i, w := range words {
		binary.LittleEndian.PutUint64(dst[off+i*8:], w)
	}
}

func (s *radixL2SubSplitter) scatterChunk(
	ctx context.Context,
	plan *radixGroupByPlan,
	chunk []byte,
	subMask uint64,
) error {
	if len(chunk) == 0 {
		return nil
	}
	bufs := s.bufs
	counts := s.counts
	packHdr := plan.packHashMask
	preFlag := byte(plan.preAggBit)
	fixed := plan.fixedBytes
	preFixed := plan.preAggFixedBytes

	if !plan.hasStrKey {
		words, err := s.decodeChunkWords(chunk)
		if err != nil {
			return err
		}
		wn := len(words)
		if wn == 0 {
			return nil
		}
		fixedW := fixed >> 3
		preFixedW := preFixed >> 3
		wi := 0
		rowIter := 0

		if packHdr {
			allowPackedI32 := plan.supportsPackedI32Pair()
			switch fixedW {
			case 5:
				for wi < wn {
					if rowIter&4095 == 0 {
						if err := ctx.Err(); err != nil {
							return err
						}
					}
					rowIter++
					hdr := words[wi]
					if allowPackedI32 && byte(hdr>>56) == radixPackedI32PairFlag {
						_ = words[wi+3]
						sp := int((hdr >> radixPhase2L2SubShift) & subMask)
						dst := bufs[sp]
						dLen := len(dst)
						if dLen+32 > cap(dst) {
							var err error
							dst, err = s.growSubBuf(sp, 32)
							if err != nil {
								return err
							}
						}
						dst = dst[:dLen+32]
						writeRadixRec4U64(dst, dLen, hdr, words[wi+1], words[wi+2], words[wi+3])
						bufs[sp] = dst
						counts[sp]++
						wi += 4
						continue
					}
					if preFlag != 0 && byte(hdr>>56)&preFlag != 0 {
						sp := int((hdr >> radixPhase2L2SubShift) & subMask)
						dst := bufs[sp]
						dLen := len(dst)
						if dLen+preFixed > cap(dst) {
							var err error
							dst, err = s.growSubBuf(sp, preFixed)
							if err != nil {
								return err
							}
						}
						dst = dst[:dLen+preFixed]
						writeRadixWords(dst, dLen, words[wi:wi+preFixedW])
						bufs[sp] = dst
						counts[sp]++
						wi += preFixedW
						continue
					}
					_ = words[wi+4]
					sp := int((hdr >> radixPhase2L2SubShift) & subMask)
					dst := bufs[sp]
					dLen := len(dst)
					if dLen+40 > cap(dst) {
						var err error
						dst, err = s.growSubBuf(sp, 40)
						if err != nil {
							return err
						}
					}
					dst = dst[:dLen+40]
					writeRadixRec5U64(dst, dLen, hdr, words[wi+1], words[wi+2], words[wi+3], words[wi+4])
					bufs[sp] = dst
					counts[sp]++
					wi += 5
				}
				return nil
			case 4:
				for wi < wn {
					if rowIter&4095 == 0 {
						if err := ctx.Err(); err != nil {
							return err
						}
					}
					rowIter++
					hdr := words[wi]
					if preFlag != 0 && byte(hdr>>56)&preFlag != 0 {
						sp := int((hdr >> radixPhase2L2SubShift) & subMask)
						dst := bufs[sp]
						dLen := len(dst)
						if dLen+preFixed > cap(dst) {
							var err error
							dst, err = s.growSubBuf(sp, preFixed)
							if err != nil {
								return err
							}
						}
						dst = dst[:dLen+preFixed]
						writeRadixWords(dst, dLen, words[wi:wi+preFixedW])
						bufs[sp] = dst
						counts[sp]++
						wi += preFixedW
						continue
					}
					_ = words[wi+3]
					sp := int((hdr >> radixPhase2L2SubShift) & subMask)
					dst := bufs[sp]
					dLen := len(dst)
					if dLen+32 > cap(dst) {
						var err error
						dst, err = s.growSubBuf(sp, 32)
						if err != nil {
							return err
						}
					}
					dst = dst[:dLen+32]
					writeRadixRec4U64(dst, dLen, hdr, words[wi+1], words[wi+2], words[wi+3])
					bufs[sp] = dst
					counts[sp]++
					wi += 4
				}
				return nil
			case 3:
				for wi < wn {
					if rowIter&4095 == 0 {
						if err := ctx.Err(); err != nil {
							return err
						}
					}
					rowIter++
					hdr := words[wi]
					if preFlag != 0 && byte(hdr>>56)&preFlag != 0 {
						sp := int((hdr >> radixPhase2L2SubShift) & subMask)
						dst := bufs[sp]
						dLen := len(dst)
						if dLen+preFixed > cap(dst) {
							var err error
							dst, err = s.growSubBuf(sp, preFixed)
							if err != nil {
								return err
							}
						}
						dst = dst[:dLen+preFixed]
						writeRadixWords(dst, dLen, words[wi:wi+preFixedW])
						bufs[sp] = dst
						counts[sp]++
						wi += preFixedW
						continue
					}
					_ = words[wi+2]
					sp := int((hdr >> radixPhase2L2SubShift) & subMask)
					dst := bufs[sp]
					dLen := len(dst)
					if dLen+24 > cap(dst) {
						var err error
						dst, err = s.growSubBuf(sp, 24)
						if err != nil {
							return err
						}
					}
					dst = dst[:dLen+24]
					writeRadixRec3U64(dst, dLen, hdr, words[wi+1], words[wi+2])
					bufs[sp] = dst
					counts[sp]++
					wi += 3
				}
				return nil
			case 2:
				allowRawI64 := plan.useFlatI64Table()
				const rawFlagMask uint64 = uint64(radixRawI64BlockFlag) << 56
				for wi < wn {
					if rowIter&4095 == 0 {
						if err := ctx.Err(); err != nil {
							return err
						}
					}
					rowIter++
					hdr := words[wi]
					if allowRawI64 && hdr&rawFlagMask != 0 {
						nKeys := int(hdr & radixHashPayloadMask)
						wi++
						keys := words[wi : wi+nKeys]
						wi += nKeys
						if nKeys == 0 {
							continue
						}
						k := len(bufs)
						var hdrOffStack [radixPhase2L2MaxSubParts]int
						var startCntStack [radixPhase2L2MaxSubParts]int64
						var hdrOff []int
						var startCnt []int64
						if k <= len(hdrOffStack) {
							hdrOff = hdrOffStack[:k]
							startCnt = startCntStack[:k]
						} else {
							hdrOff = make([]int, k)
							startCnt = make([]int64, k)
						}
						for sp := 0; sp < k; sp++ {
							dst := bufs[sp]
							dLen := len(dst)
							if dLen+8 > cap(dst) {
								var err error
								dst, err = s.growSubBuf(sp, 8)
								if err != nil {
									return err
								}
							}
							bufs[sp] = dst[:dLen+8]
							hdrOff[sp] = dLen
							startCnt[sp] = counts[sp]
						}
						finalizeRawSubBlocks := func() {
							for sp := 0; sp < k; sp++ {
								written := counts[sp] - startCnt[sp]
								if written > 0 {
									binary.LittleEndian.PutUint64(bufs[sp][hdrOff[sp]:], (uint64(radixRawI64BlockFlag)<<56)|uint64(written))
								} else {
									bufs[sp] = bufs[sp][:hdrOff[sp]]
								}
							}
						}
						for blk := 0; blk < nKeys; blk += 4096 {
							if err := ctx.Err(); err != nil {
								finalizeRawSubBlocks()
								return err
							}
							blkEnd := min(blk+4096, nKeys)
							for j := blk; j < blkEnd; j++ {
								k0 := keys[j]
								h := fmix64(k0)
								sp := int((h >> radixPhase2L2SubShift) & subMask)
								dst := bufs[sp]
								dLen := len(dst)
								if dLen+8 > cap(dst) {
									var err error
									dst, err = s.growSubBuf(sp, 8)
									if err != nil {
										finalizeRawSubBlocks()
										return err
									}
								}
								dst = dst[:dLen+8]
								binary.LittleEndian.PutUint64(dst[dLen:], k0)
								bufs[sp] = dst
								counts[sp]++
							}
						}
						finalizeRawSubBlocks()
						continue
					}
					if preFlag != 0 && byte(hdr>>56)&preFlag != 0 {
						sp := int((hdr >> radixPhase2L2SubShift) & subMask)
						dst := bufs[sp]
						dLen := len(dst)
						if dLen+preFixed > cap(dst) {
							var err error
							dst, err = s.growSubBuf(sp, preFixed)
							if err != nil {
								return err
							}
						}
						dst = dst[:dLen+preFixed]
						writeRadixWords(dst, dLen, words[wi:wi+preFixedW])
						bufs[sp] = dst
						counts[sp]++
						wi += preFixedW
						continue
					}
					_ = words[wi+1]
					sp := int((hdr >> radixPhase2L2SubShift) & subMask)
					dst := bufs[sp]
					dLen := len(dst)
					if dLen+16 > cap(dst) {
						var err error
						dst, err = s.growSubBuf(sp, 16)
						if err != nil {
							return err
						}
					}
					dst = dst[:dLen+16]
					writeRadixRec2U64(dst, dLen, hdr, words[wi+1])
					bufs[sp] = dst
					counts[sp]++
					wi += 2
				}
				return nil
			}
		}

		// General fixed-stride integer loop (arbitrary fixedW or unpacked 16B header).
		allowPackedI32 := plan.supportsPackedI32Pair()
		for wi < wn {
			if rowIter&4095 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			rowIter++
			var recMask, h uint64
			if packHdr {
				hdr := words[wi]
				recMask = hdr >> 56
				h = hdr
			} else {
				recMask = words[wi]
				h = words[wi+1]
			}
			recW := fixedW
			recBytes := fixed
			if allowPackedI32 && byte(recMask) == radixPackedI32PairFlag {
				recW = 4
				recBytes = 32
			} else if preFlag != 0 && byte(recMask)&preFlag != 0 {
				recW = preFixedW
				recBytes = preFixed
			}
			sp := int((h >> radixPhase2L2SubShift) & subMask)
			dst := bufs[sp]
			dLen := len(dst)
			if dLen+recBytes > cap(dst) {
				var err error
				dst, err = s.growSubBuf(sp, recBytes)
				if err != nil {
					return err
				}
			}
			dst = dst[:dLen+recBytes]
			writeRadixWords(dst, dLen, words[wi:wi+recW])
			bufs[sp] = dst
			counts[sp]++
			wi += recW
		}
		return nil
	}

	// Variable-length string shapes (String, Int64String, Int64Int64String).
	allowDictRef := plan.supportsDictRef()
	lenOff := fixed - 4
	preLenOff := preFixed - 4
	pos := 0
	n := len(chunk)
	rowIter := 0

	if packHdr && preFlag == 0 {
		for pos < n {
			if rowIter&4095 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			rowIter++
			_ = chunk[pos+fixed-1]
			hdr := binary.LittleEndian.Uint64(chunk[pos:])
			var recLen int
			if allowDictRef && byte(hdr>>56)&radixDictRefFlag != 0 {
				recLen = fixed + 4
			} else {
				strLen := int(binary.LittleEndian.Uint32(chunk[pos+lenOff:]))
				recLen = fixed + strLen
			}
			sp := int((hdr >> radixPhase2L2SubShift) & subMask)
			dst := bufs[sp]
			dLen := len(dst)
			if dLen+recLen > cap(dst) {
				var err error
				dst, err = s.growSubBuf(sp, recLen)
				if err != nil {
					return err
				}
			}
			dst = dst[:dLen+recLen]
			copy(dst[dLen:], chunk[pos:pos+recLen])
			bufs[sp] = dst
			counts[sp]++
			pos += recLen
		}
		return nil
	}

	if packHdr && fixed == 28 && preFlag != 0 {
		for pos < n {
			if rowIter&4095 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			rowIter++
			hdr := binary.LittleEndian.Uint64(chunk[pos:])
			maskByte := byte(hdr >> 56)
			if allowDictRef && maskByte&radixDictRefFlag != 0 {
				recLen := 32
				if maskByte&preFlag != 0 {
					recLen = preFixed + 4
				}
				sp := int((hdr >> radixPhase2L2SubShift) & subMask)
				dst := bufs[sp]
				dLen := len(dst)
				if dLen+recLen > cap(dst) {
					var err error
					dst, err = s.growSubBuf(sp, recLen)
					if err != nil {
						return err
					}
				}
				dst = dst[:dLen+recLen]
				copy(dst[dLen:dLen+recLen], chunk[pos:pos+recLen])
				bufs[sp] = dst
				counts[sp]++
				pos += recLen
				continue
			}
			if maskByte&preFlag == 0 {
				strLen := int(binary.LittleEndian.Uint32(chunk[pos+24:]))
				recLen := 28 + strLen
				sp := int((hdr >> radixPhase2L2SubShift) & subMask)
				dst := bufs[sp]
				dLen := len(dst)
				if dLen+recLen > cap(dst) {
					var err error
					dst, err = s.growSubBuf(sp, recLen)
					if err != nil {
						return err
					}
				}
				dst = dst[:dLen+recLen]
				if strLen == 0 {
					copy(dst[dLen:dLen+28], chunk[pos:pos+28])
				} else {
					copy(dst[dLen:], chunk[pos:pos+recLen])
				}
				bufs[sp] = dst
				counts[sp]++
				pos += recLen
				continue
			}
			strLen := int(binary.LittleEndian.Uint32(chunk[pos+preLenOff:]))
			recLen := preFixed + strLen
			sp := int((hdr >> radixPhase2L2SubShift) & subMask)
			dst := bufs[sp]
			dLen := len(dst)
			if dLen+recLen > cap(dst) {
				var err error
				dst, err = s.growSubBuf(sp, recLen)
				if err != nil {
					return err
				}
			}
			dst = dst[:dLen+recLen]
			copy(dst[dLen:], chunk[pos:pos+recLen])
			bufs[sp] = dst
			counts[sp]++
			pos += recLen
		}
		return nil
	}

	for pos < n {
		if rowIter&4095 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		rowIter++
		recMask, h := readRadixRecordHeader(chunk[pos:], packHdr)
		hdrBytes := fixed
		sLenOff := lenOff
		if preFlag != 0 && byte(recMask)&preFlag != 0 {
			hdrBytes = preFixed
			sLenOff = preLenOff
		}
		var recLen int
		if allowDictRef && byte(recMask)&radixDictRefFlag != 0 {
			recLen = hdrBytes + 4
		} else {
			strLen := int(binary.LittleEndian.Uint32(chunk[pos+sLenOff:]))
			recLen = hdrBytes + strLen
		}
		sp := int((h >> radixPhase2L2SubShift) & subMask)
		dst := bufs[sp]
		dLen := len(dst)
		if dLen+recLen > cap(dst) {
			var err error
			dst, err = s.growSubBuf(sp, recLen)
			if err != nil {
				return err
			}
		}
		dst = dst[:dLen+recLen]
		copy(dst[dLen:], chunk[pos:pos+recLen])
		bufs[sp] = dst
		counts[sp]++
		pos += recLen
	}
	return nil
}

// ---------------------------------------------------------------------------
// Recursive re-partitioning of a chunk into sub-partitions
// ---------------------------------------------------------------------------

func repartitionRadixChunk(
	ctx context.Context,
	plan *radixGroupByPlan,
	chunk []byte,
	nextSeed uint64,
	shift uint,
	subBufs [][]byte,
	subCounts []int64,
	subBufLimit int,
	subStore *radixSpillStore,
) error {
	return repartitionRadixChunkWithDictRefs(ctx, plan, chunk, nextSeed, shift, subBufs, subCounts, subBufLimit, subStore, nil)
}

func repartitionRadixChunkWithDictRefs(
	ctx context.Context,
	plan *radixGroupByPlan,
	chunk []byte,
	nextSeed uint64,
	shift uint,
	subBufs [][]byte,
	subCounts []int64,
	subBufLimit int,
	subStore *radixSpillStore,
	dictRefs []radixDictRef,
) error {
	return repartitionRadixChunkWithBudget(ctx, plan, chunk, nextSeed, shift, subBufs, subCounts, subBufLimit, subStore, dictRefs, nil, nil)
}

func repartitionRadixChunkWithBudget(
	ctx context.Context,
	plan *radixGroupByPlan,
	chunk []byte,
	nextSeed uint64,
	shift uint,
	subBufs [][]byte,
	subCounts []int64,
	subBufLimit int,
	subStore *radixSpillStore,
	dictRefs []radixDictRef,
	budget *radixPhase2Collector,
	subBufsCharged *int64,
) error {
	ensureSubBufCap := func(sp int, extra int, closeRaw func()) (bool, error) {
		dst := subBufs[sp]
		if len(dst)+extra <= cap(dst) {
			return true, nil
		}
		if budget == nil || budget.maxMem <= 0 || subBufsCharged == nil {
			return true, nil
		}
		oldCap := cap(dst)
		newCap := oldCap * 2
		if newCap < subBufLimit {
			newCap = subBufLimit
		}
		if newCap < len(dst)+extra {
			newCap = len(dst) + extra
		}
		if newCap < 256 {
			newCap = 256
		}
		newCap = (newCap + 63) &^ 63
		if !budget.tryReserveActiveMem(int64(newCap)) {
			// Reclaim capacity from other sub-buffers and in-memory child slabs
			// first so tight shared budgets do not OOM during recursive scatter.
			if closeRaw != nil {
				closeRaw()
			}
			for j := range subBufs {
				if j == sp {
					continue
				}
				if len(subBufs[j]) > 0 {
					if err := subStore.AppendChunk(j, subBufs[j], subCounts[j]); err != nil {
						return false, err
					}
					subCounts[j] = 0
				}
				if c := int64(cap(subBufs[j])); c > 0 {
					subBufs[j] = nil
					rel := min(c, *subBufsCharged)
					*subBufsCharged -= rel
					budget.releaseActiveMem(rel)
					budget.broadcastMemReleased()
				}
			}
			if subStore != nil && subStore.LiveMemBytes() > 0 {
				if err := subStore.evictToTarget(0); err != nil {
					return false, err
				}
			}
			// Retry with exact minimum needed capacity if full subBufLimit still
			// does not fit alongside the live parent partition.
			if !budget.tryReserveActiveMem(int64(newCap)) {
				minCap := ((len(dst) + extra + 63) &^ 63)
				if minCap < newCap && budget.tryReserveActiveMem(int64(minCap)) {
					newCap = minCap
				} else {
					return false, nil
				}
			}
		}
		*subBufsCharged += int64(newCap)
		nb := make([]byte, len(dst), newCap)
		copy(nb, dst)
		subBufs[sp] = nb
		if oldCap > 0 {
			rel := min(int64(oldCap), *subBufsCharged)
			*subBufsCharged -= rel
			budget.releaseActiveMem(rel)
			budget.broadcastMemReleased()
		}
		return true, nil
	}
	packHdr := plan.packHashMask
	keyOff := plan.keyOffset
	pos := 0
	n := len(chunk)
	rowIter := 0

	var lenOff, preLenOff int
	if plan.hasStrKey {
		lenOff = plan.fixedBytes - 4
		preLenOff = plan.preAggFixedBytes - 4
	}
	preFlag := byte(plan.preAggBit)
	allowRawI64 := plan.useFlatI64Table()
	allowDictRef := plan.supportsDictRef()

	for pos < n {
		if rowIter&1023 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		rowIter++
		start := pos
		mask, _ := readRadixRecordHeader(chunk[pos:], packHdr)
		if allowRawI64 && byte(mask)&radixRawI64BlockFlag != 0 {
			nKeys := int(binary.LittleEndian.Uint64(chunk[pos:]) & radixHashPayloadMask)
			pos += 8
			k := len(subBufs)
			var rawHdrOffStack [16]int
			var rawBlkCntStack [16]int64
			var rawHdrOff []int
			var rawBlkCnt []int64
			if k <= len(rawHdrOffStack) {
				rawHdrOff = rawHdrOffStack[:k]
				rawBlkCnt = rawBlkCntStack[:k]
			} else {
				rawHdrOff = make([]int, k)
				rawBlkCnt = make([]int64, k)
			}
			for sp := 0; sp < k; sp++ {
				rawHdrOff[sp] = -1
			}
			closeRawBlocks := func() {
				for sp := 0; sp < k; sp++ {
					if rawHdrOff[sp] >= 0 {
						binary.LittleEndian.PutUint64(subBufs[sp][rawHdrOff[sp]:], (uint64(radixRawI64BlockFlag)<<56)|uint64(rawBlkCnt[sp]))
						rawHdrOff[sp] = -1
						rawBlkCnt[sp] = 0
					}
				}
			}
			closeRawOther := func(excludeSP int) {
				for j := 0; j < k; j++ {
					if j != excludeSP && rawHdrOff[j] >= 0 {
						binary.LittleEndian.PutUint64(subBufs[j][rawHdrOff[j]:], (uint64(radixRawI64BlockFlag)<<56)|uint64(rawBlkCnt[j]))
						rawHdrOff[j] = -1
						rawBlkCnt[j] = 0
					}
				}
			}
			for ki := 0; ki < nKeys; ki++ {
				if ki&4095 == 0 {
					if err := ctx.Err(); err != nil {
						closeRawBlocks()
						return err
					}
				}
				k0 := int64(binary.LittleEndian.Uint64(chunk[pos:]))
				pos += 8
				h := radixHashInt64(k0, false, nextSeed)
				sp := int(h >> shift)
				if rawHdrOff[sp] < 0 {
					ok, err := ensureSubBufCap(sp, 16, func() { closeRawOther(sp) })
					if err != nil {
						closeRawBlocks()
						return err
					}
					if !ok {
						if len(subBufs[sp]) > 0 {
							if fErr := subStore.AppendChunk(sp, subBufs[sp], subCounts[sp]); fErr != nil {
								closeRawBlocks()
								return fErr
							}
							subCounts[sp] = 0
						}
						if c := int64(cap(subBufs[sp])); c > 0 && budget != nil && budget.maxMem > 0 && subBufsCharged != nil {
							subBufs[sp] = nil
							rel := min(c, *subBufsCharged)
							*subBufsCharged -= rel
							budget.releaseActiveMem(rel)
							budget.broadcastMemReleased()
						} else {
							subBufs[sp] = subBufs[sp][:0]
						}
						var oneRec [16]byte
						binary.LittleEndian.PutUint64(oneRec[0:8], (uint64(radixRawI64BlockFlag)<<56)|1)
						binary.LittleEndian.PutUint64(oneRec[8:16], uint64(k0))
						if aErr := subStore.AppendChunk(sp, oneRec[:], 1); aErr != nil {
							closeRawBlocks()
							return aErr
						}
						continue
					}
					rawHdrOff[sp] = len(subBufs[sp])
					subBufs[sp] = append(subBufs[sp], 0, 0, 0, 0, 0, 0, 0, 0)
					rawBlkCnt[sp] = 0
				} else {
					ok, err := ensureSubBufCap(sp, 8, func() { closeRawOther(sp) })
					if err != nil {
						closeRawBlocks()
						return err
					}
					if !ok {
						binary.LittleEndian.PutUint64(subBufs[sp][rawHdrOff[sp]:], (uint64(radixRawI64BlockFlag)<<56)|uint64(rawBlkCnt[sp]))
						rawHdrOff[sp] = -1
						rawBlkCnt[sp] = 0
						if fErr := subStore.AppendChunk(sp, subBufs[sp], subCounts[sp]); fErr != nil {
							closeRawBlocks()
							return fErr
						}
						subCounts[sp] = 0
						if c := int64(cap(subBufs[sp])); c > 0 && budget != nil && budget.maxMem > 0 && subBufsCharged != nil {
							subBufs[sp] = nil
							rel := min(c, *subBufsCharged)
							*subBufsCharged -= rel
							budget.releaseActiveMem(rel)
							budget.broadcastMemReleased()
						} else {
							subBufs[sp] = subBufs[sp][:0]
						}
						var oneRec [16]byte
						binary.LittleEndian.PutUint64(oneRec[0:8], (uint64(radixRawI64BlockFlag)<<56)|1)
						binary.LittleEndian.PutUint64(oneRec[8:16], uint64(k0))
						if aErr := subStore.AppendChunk(sp, oneRec[:], 1); aErr != nil {
							closeRawBlocks()
							return aErr
						}
						continue
					}
				}
				subBufs[sp] = binary.LittleEndian.AppendUint64(subBufs[sp], uint64(k0))
				rawBlkCnt[sp]++
				subCounts[sp]++
				if len(subBufs[sp]) >= subBufLimit {
					binary.LittleEndian.PutUint64(subBufs[sp][rawHdrOff[sp]:], (uint64(radixRawI64BlockFlag)<<56)|uint64(rawBlkCnt[sp]))
					rawHdrOff[sp] = -1
					rawBlkCnt[sp] = 0
					if err := subStore.AppendChunk(sp, subBufs[sp], subCounts[sp]); err != nil {
						closeRawBlocks()
						return err
					}
					subBufs[sp] = subBufs[sp][:0]
					subCounts[sp] = 0
				}
			}
			closeRawBlocks()
			continue
		}
		isPre := preFlag != 0 && byte(mask)&preFlag != 0
		isDictRef := allowDictRef && byte(mask)&radixDictRefFlag != 0
		isPackedI32Pair := plan.supportsPackedI32Pair() && byte(mask) == radixPackedI32PairFlag
		hdrBytes := plan.fixedBytes
		strLenOff := lenOff
		if isPackedI32Pair {
			hdrBytes = 32
		} else if isPre {
			hdrBytes = plan.preAggFixedBytes
			strLenOff = preLenOff
		}
		var h uint64
		switch plan.shape {
		case radixShapeInt64:
			isNull := (mask & 1) != 0
			k0 := int64(binary.LittleEndian.Uint64(chunk[pos+keyOff:]))
			pos += hdrBytes
			h = radixHashInt64(k0, isNull, nextSeed)
		case radixShapeInt64Pair:
			keyMask := uint8(mask & 3)
			k0 := int64(binary.LittleEndian.Uint64(chunk[pos+keyOff:]))
			k1 := int64(binary.LittleEndian.Uint64(chunk[pos+keyOff+8:]))
			pos += hdrBytes
			h = radixHashInt64Pair(k0, k1, keyMask, nextSeed)
		case radixShapeString:
			if isDictRef {
				refCode := binary.LittleEndian.Uint64(chunk[pos+8:])
				pos += 24
				s := resolveRadixDictRef(dictRefs, refCode)
				h = radixHashString(s, false, nextSeed)
			} else {
				isNull := (mask & 1) != 0
				strLen := int(binary.LittleEndian.Uint32(chunk[pos+strLenOff:]))
				sStart := pos + hdrBytes
				sEnd := sStart + strLen
				pos = sEnd
				h = radixHashString(chunk[sStart:sEnd], isNull, nextSeed)
			}
		case radixShapeInt64String:
			keyMask := uint8(mask & 3)
			k0 := int64(binary.LittleEndian.Uint64(chunk[pos+keyOff:]))
			if isDictRef {
				var refCode uint64
				if isPre {
					refCode = binary.LittleEndian.Uint64(chunk[pos+24:])
					pos += 32
				} else {
					refCode = binary.LittleEndian.Uint64(chunk[pos+16:])
					pos += 24
				}
				s := resolveRadixDictRef(dictRefs, refCode)
				h = radixHashInt64String(k0, s, keyMask, nextSeed)
			} else {
				strLen := int(binary.LittleEndian.Uint32(chunk[pos+strLenOff:]))
				sStart := pos + hdrBytes
				sEnd := sStart + strLen
				pos = sEnd
				h = radixHashInt64String(k0, chunk[sStart:sEnd], keyMask, nextSeed)
			}
		case radixShapeInt64Int64String:
			keyMask := uint8(mask & 7)
			k0 := int64(binary.LittleEndian.Uint64(chunk[pos+keyOff:]))
			k1 := int64(binary.LittleEndian.Uint64(chunk[pos+keyOff+8:]))
			if isDictRef {
				var refCode uint64
				if isPre {
					refCode = binary.LittleEndian.Uint64(chunk[pos+32:])
					pos += 40
				} else {
					refCode = binary.LittleEndian.Uint64(chunk[pos+24:])
					pos += 32
				}
				s := resolveRadixDictRef(dictRefs, refCode)
				h = radixHashInt64Int64String(k0, k1, s, keyMask, nextSeed)
			} else {
				strLen := int(binary.LittleEndian.Uint32(chunk[pos+strLenOff:]))
				sStart := pos + hdrBytes
				sEnd := sStart + strLen
				pos = sEnd
				h = radixHashInt64Int64String(k0, k1, chunk[sStart:sEnd], keyMask, nextSeed)
			}
		}
		sp := int(h >> shift)
		recLen := pos - start
		ok, err := ensureSubBufCap(sp, recLen, nil)
		if err != nil {
			return err
		}
		if !ok {
			// Flush subBufs[sp] and reclaim its capacity, then retry or stream
			// small records directly via a stack buffer with zero heap allocation.
			if len(subBufs[sp]) > 0 {
				if fErr := subStore.AppendChunk(sp, subBufs[sp], subCounts[sp]); fErr != nil {
					return fErr
				}
				subCounts[sp] = 0
			}
			if c := int64(cap(subBufs[sp])); c > 0 && budget != nil && budget.maxMem > 0 && subBufsCharged != nil {
				subBufs[sp] = nil
				rel := min(c, *subBufsCharged)
				*subBufsCharged -= rel
				budget.releaseActiveMem(rel)
				budget.broadcastMemReleased()
			} else {
				subBufs[sp] = subBufs[sp][:0]
			}
			ok2, err2 := ensureSubBufCap(sp, recLen, nil)
			if err2 != nil {
				return err2
			}
			if !ok2 {
				// Stream the rewritten record directly to the child spill file
				// using only a 16-byte stack header + the existing payload slice
				// from the parent chunk, regardless of record width.
				hdrLen := 16
				if packHdr {
					hdrLen = 8
				}
				var recHdr [16]byte
				writeRadixRecordHeader(recHdr[:hdrLen], packHdr, mask, h)
				if aErr := subStore.AppendFramedRecordDirect(sp, recHdr[:hdrLen], chunk[start+hdrLen:pos], 1); aErr != nil {
					return aErr
				}
				continue
			}
		}
		dstOff := len(subBufs[sp])
		subBufs[sp] = append(subBufs[sp], chunk[start:pos]...)
		writeRadixRecordHeader(subBufs[sp][dstOff:], packHdr, mask, h)
		subCounts[sp]++
		if len(subBufs[sp]) >= subBufLimit {
			if err := subStore.AppendChunk(sp, subBufs[sp], subCounts[sp]); err != nil {
				return err
			}
			subBufs[sp] = subBufs[sp][:0]
			subCounts[sp] = 0
		}
	}
	return nil
}

// ---------------------------------------------------------------------------
// Phase 2 output collector (Unordered LIMIT / Bounded Top-K / Full Materialize)
// ---------------------------------------------------------------------------

type radixOutputMode uint8

const (
	radixOutAll radixOutputMode = iota
	radixOutUnorderedLimit
	radixOutTopK
)

type radixTopKKeyPin struct {
	keyMem   int64
	pinBytes int64
	heapIdx  int
	refs     int32
	evicted  bool
}

func swapTopKHeapEntries(h []radixTopKItem, i, j int) {
	h[i], h[j] = h[j], h[i]
	if h[i].keyPin != nil {
		h[i].keyPin.heapIdx = i
	}
	if h[j].keyPin != nil {
		h[j].keyPin.heapIdx = j
	}
}

const radixTopKKeyPinStructBytes = int64(unsafe.Sizeof(radixTopKKeyPin{}))

type radixTopKItem struct {
	orderKeys []Value
	row       []Value
	partSeq   int64 // deterministic tie-break across partitions
	entryIdx  int
	memBytes  int64
	keyPin    *radixTopKKeyPin
}

type radixPartChunkRows struct {
	partSeq int64
	rows    [][]Value
}

type radixGlobalTopKBound struct {
	key0    Value
	partSeq int64
}

type radixPhase2Collector struct {
	cp                 *CompiledPlan
	mode               radixOutputMode
	keep               int
	maxMem             int64
	store              *radixSpillStore
	pinnedDictMem      int64
	foundGroups        atomic.Int64
	totalGroups        atomic.Int64
	activeHTMem        atomic.Int64
	topKMemAtomic      atomic.Int64
	collectedMemAtomic atomic.Int64
	memHolders         atomic.Int32
	peakMem            atomic.Int64
	recSplits          atomic.Int64
	l2SubSplits        atomic.Int64
	earlyStop          atomic.Bool
	globalBound        atomic.Pointer[radixGlobalTopKBound]
	hasHeapGlobalBound atomic.Bool

	memWaitMu           sync.Mutex
	memWaitCond         *sync.Cond
	waiterHeldCount     int32
	waiterWorkers       int32
	waiterHeldGen       uint64
	activePhase2Workers atomic.Int32
	mu                  sync.Mutex
	useSink             bool
	sinkRows            atomic.Int64
	sinkErr             error
	topKHeap            []radixTopKItem
	topKMem             int64
	topKHeapCapMem      int64
	partRows            []radixPartChunkRows
	collectedMem        int64
}

func (c *radixPhase2Collector) liveStoreBytes() int64 {
	if c == nil || c.store == nil {
		return 0
	}
	return c.store.LiveMemBytes()
}

func (c *radixPhase2Collector) broadcastMemWaitersLocked() {
	if c == nil || c.memWaitCond == nil {
		return
	}
	// All currently sleeping waiters are being woken and are no longer blocked
	// on memory; clear waiterHeldCount/waiterWorkers and bump waiterHeldGen so
	// a goroutine that immediately re-enters acquireActiveMemWait does not
	// falsely see woken-but-not-yet-resumed peers as deadlocked, and woken
	// peers do not double-subtract their old count.
	c.waiterHeldCount = 0
	c.waiterWorkers = 0
	c.waiterHeldGen++
	c.memWaitCond.Broadcast()
}

func (c *radixPhase2Collector) broadcastMemReleased() {
	if c == nil {
		return
	}
	c.memWaitMu.Lock()
	c.broadcastMemWaitersLocked()
	c.memWaitMu.Unlock()
}

func (c *radixPhase2Collector) tryReserveActiveMemLocked(delta int64) bool {
	if c == nil || delta <= 0 {
		return true
	}
	if c.maxMem > 0 && c.liveStoreBytes()+c.activeHTMem.Load()+c.topKMem+c.collectedMem+delta > c.maxMem {
		return false
	}
	c.activeHTMem.Add(delta)
	return true
}

func (c *radixPhase2Collector) acquireSpillReadMem(delta int64) bool {
	return c.acquireActiveMemWait(context.Background(), delta, 0, 0)
}

func (c *radixPhase2Collector) acquireActiveMemWait(ctx context.Context, delta int64, selfHolders int32, selfHeldBytes int64) bool {
	if c == nil || delta <= 0 {
		return true
	}
	c.memWaitMu.Lock()
	if c.tryReserveActiveMemLocked(delta) {
		c.memHolders.Add(1)
		c.observePeakMemLocked(c.liveStoreBytes() + c.pinnedDictMem)
		c.memWaitMu.Unlock()
		return true
	}
	if c.maxMem <= 0 {
		c.memWaitMu.Unlock()
		return true
	}
	var stopCancel func() bool
	if ctx != nil {
		stopCancel = context.AfterFunc(ctx, c.broadcastMemReleased)
	}
	for {
		if ctx != nil && ctx.Err() != nil {
			c.memWaitMu.Unlock()
			if stopCancel != nil {
				stopCancel()
			}
			return false
		}
		// Wait when at least one OTHER active holder or Phase 2 worker is NOT
		// blocked waiting here (so it can release active memory or an in-memory
		// spill partition via ReleasePartition), and the truly irreducible
		// memory (excluding reclaimable live spill-store partitions while peers
		// remain runnable) still leaves enough headroom for self + delta.
		hasRunnablePeer := c.memHolders.Load() > c.waiterHeldCount+selfHolders ||
			(c.store != nil && c.activePhase2Workers.Load() > c.waiterWorkers+1)
		irreducibleStore := c.liveStoreBytes()
		if hasRunnablePeer && c.store != nil {
			irreducibleStore = 0
		}
		if !hasRunnablePeer ||
			irreducibleStore+c.topKMem+c.collectedMem+selfHeldBytes+delta > c.maxMem {
			c.memWaitMu.Unlock()
			if stopCancel != nil {
				stopCancel()
			}
			return false
		}
		if c.memWaitCond == nil {
			c.memWaitCond = sync.NewCond(&c.memWaitMu)
		}
		waitGen := c.waiterHeldGen
		c.waiterHeldCount += selfHolders
		c.waiterWorkers++
		c.memWaitCond.Wait()
		if c.waiterHeldGen == waitGen {
			c.waiterHeldCount -= selfHolders
			c.waiterWorkers--
		}
		if c.tryReserveActiveMemLocked(delta) {
			c.memHolders.Add(1)
			c.observePeakMemLocked(c.liveStoreBytes() + c.pinnedDictMem)
			c.memWaitMu.Unlock()
			if stopCancel != nil {
				stopCancel()
			}
			return true
		}
	}
}

// acquireActiveMemDeltaWait reserves delta additional bytes for a caller that
// already owns a holder count in c.memHolders, waiting if other non-blocked
// holders can free enough headroom.
func (c *radixPhase2Collector) acquireActiveMemDeltaWait(ctx context.Context, delta int64, selfHolders int32, selfHeldBytes int64) bool {
	if c == nil || delta <= 0 {
		return true
	}
	c.memWaitMu.Lock()
	if c.tryReserveActiveMemLocked(delta) {
		c.observePeakMemLocked(c.liveStoreBytes() + c.pinnedDictMem)
		c.memWaitMu.Unlock()
		return true
	}
	if c.maxMem <= 0 {
		c.memWaitMu.Unlock()
		return true
	}
	var stopCancel func() bool
	if ctx != nil {
		stopCancel = context.AfterFunc(ctx, c.broadcastMemReleased)
	}
	for {
		if ctx != nil && ctx.Err() != nil {
			c.memWaitMu.Unlock()
			if stopCancel != nil {
				stopCancel()
			}
			return false
		}
		hasRunnablePeer := c.memHolders.Load() > c.waiterHeldCount+selfHolders ||
			(c.store != nil && c.activePhase2Workers.Load() > c.waiterWorkers+1)
		irreducibleStore := c.liveStoreBytes()
		if hasRunnablePeer && c.store != nil {
			irreducibleStore = 0
		}
		if !hasRunnablePeer ||
			irreducibleStore+c.topKMem+c.collectedMem+selfHeldBytes+delta > c.maxMem {
			c.memWaitMu.Unlock()
			if stopCancel != nil {
				stopCancel()
			}
			return false
		}
		if c.memWaitCond == nil {
			c.memWaitCond = sync.NewCond(&c.memWaitMu)
		}
		waitGen := c.waiterHeldGen
		c.waiterHeldCount += selfHolders
		c.waiterWorkers++
		c.memWaitCond.Wait()
		if c.waiterHeldGen == waitGen {
			c.waiterHeldCount -= selfHolders
			c.waiterWorkers--
		}
		if c.tryReserveActiveMemLocked(delta) {
			c.observePeakMemLocked(c.liveStoreBytes() + c.pinnedDictMem)
			c.memWaitMu.Unlock()
			if stopCancel != nil {
				stopCancel()
			}
			return true
		}
	}
}

func (c *radixPhase2Collector) releaseSpillReadMem(delta int64) {
	if c == nil || delta <= 0 {
		return
	}
	c.releaseActiveMemHolder(delta)
}

// waitSharedBudgetProgress waits for another runnable holder/worker to release
// memory when at least needBytes could fit once peer/reclaimable memory frees.
// Returns true if headroom is already >= needBytes or a peer released memory
// while waiting; returns false if no runnable peer can make progress, needBytes
// exceeds irreducible capacity, or ctx is canceled.
func (c *radixPhase2Collector) waitSharedBudgetProgress(ctx context.Context, needBytes int64, selfHolders int32, selfHeldBytes int64) bool {
	if c == nil || c.maxMem <= 0 || needBytes <= 0 {
		return false
	}
	c.memWaitMu.Lock()
	curHeadroom := func() int64 {
		return c.maxMem - c.liveStoreBytes() - c.activeHTMem.Load() - c.topKMem - c.collectedMem
	}
	if curHeadroom() >= needBytes {
		c.memWaitMu.Unlock()
		return true
	}
	var stopCancel func() bool
	if ctx != nil {
		stopCancel = context.AfterFunc(ctx, c.broadcastMemReleased)
	}
	for {
		if ctx != nil && ctx.Err() != nil {
			c.memWaitMu.Unlock()
			if stopCancel != nil {
				stopCancel()
			}
			return false
		}
		hasRunnablePeer := c.memHolders.Load() > c.waiterHeldCount+selfHolders ||
			(c.store != nil && c.activePhase2Workers.Load() > c.waiterWorkers+1)
		irreducibleStore := c.liveStoreBytes()
		if hasRunnablePeer && c.store != nil {
			irreducibleStore = 0
		}
		if !hasRunnablePeer ||
			irreducibleStore+c.topKMem+c.collectedMem+selfHeldBytes+needBytes > c.maxMem {
			c.memWaitMu.Unlock()
			if stopCancel != nil {
				stopCancel()
			}
			return false
		}
		if c.memWaitCond == nil {
			c.memWaitCond = sync.NewCond(&c.memWaitMu)
		}
		waitGen := c.waiterHeldGen
		c.waiterHeldCount += selfHolders
		c.waiterWorkers++
		c.memWaitCond.Wait()
		if c.waiterHeldGen == waitGen {
			c.waiterHeldCount -= selfHolders
			c.waiterWorkers--
		}
		if curHeadroom() >= needBytes {
			c.memWaitMu.Unlock()
			if stopCancel != nil {
				stopCancel()
			}
			return true
		}
	}
}

func (c *radixPhase2Collector) splitHeldMemHolder() {
	if c == nil {
		return
	}
	c.memWaitMu.Lock()
	c.memHolders.Add(1)
	c.memWaitMu.Unlock()
}

func (c *radixPhase2Collector) currentHeadroomBytes() int64 {
	if c == nil || c.maxMem <= 0 {
		return 0
	}
	c.memWaitMu.Lock()
	rem := c.maxMem - c.liveStoreBytes() - c.activeHTMem.Load() - c.topKMem - c.collectedMem
	c.memWaitMu.Unlock()
	return rem
}

func (c *radixPhase2Collector) persistentHeadroomBytes() int64 {
	if c == nil || c.maxMem <= 0 {
		return 0
	}
	c.memWaitMu.Lock()
	rem := c.maxMem - c.liveStoreBytes() - c.topKMem - c.collectedMem
	c.memWaitMu.Unlock()
	if rem < 0 {
		return 0
	}
	return rem
}

func (c *radixPhase2Collector) releaseActiveMemHolder(delta int64) {
	c.releaseActiveMemHolders(delta, 1)
}

func (c *radixPhase2Collector) releaseActiveMemHolders(delta int64, holders int32) {
	if c == nil {
		return
	}
	c.memWaitMu.Lock()
	if delta > 0 {
		c.activeHTMem.Add(-delta)
	}
	if holders > 0 {
		c.memHolders.Add(-holders)
	}
	c.broadcastMemWaitersLocked()
	c.memWaitMu.Unlock()
}

func (c *radixPhase2Collector) addHeldHTMem(delta int64) {
	if c == nil || delta <= 0 {
		return
	}
	c.memWaitMu.Lock()
	c.activeHTMem.Add(delta)
	c.memHolders.Add(1)
	c.memWaitMu.Unlock()
}

func (c *radixPhase2Collector) releaseHeldHTMem(delta int64) {
	if c == nil || delta <= 0 {
		return
	}
	c.releaseActiveMemHolder(delta)
}

func (c *radixPhase2Collector) tryReserveActiveMem(delta int64) bool {
	if c == nil || delta <= 0 {
		return true
	}
	c.memWaitMu.Lock()
	ok := c.tryReserveActiveMemLocked(delta)
	if ok {
		c.observePeakMemLocked(c.liveStoreBytes() + c.pinnedDictMem)
	}
	c.memWaitMu.Unlock()
	return ok
}

func (c *radixPhase2Collector) tryReserveActiveMemHeld(delta int64) bool {
	if c == nil || delta <= 0 {
		return true
	}
	c.memWaitMu.Lock()
	ok := c.tryReserveActiveMemLocked(delta)
	if ok {
		c.memHolders.Add(1)
		c.observePeakMemLocked(c.liveStoreBytes() + c.pinnedDictMem)
	}
	c.memWaitMu.Unlock()
	return ok
}

func (c *radixPhase2Collector) releaseActiveMem(delta int64) {
	if c == nil || delta <= 0 {
		return
	}
	c.memWaitMu.Lock()
	c.activeHTMem.Add(-delta)
	c.broadcastMemWaitersLocked()
	c.memWaitMu.Unlock()
}

func (c *radixPhase2Collector) observePeakMemLocked(liveChunks int64) {
	cur := liveChunks + c.activeHTMem.Load() + c.topKMem + c.collectedMem
	for {
		prev := c.peakMem.Load()
		if cur <= prev {
			return
		}
		if c.peakMem.CompareAndSwap(prev, cur) {
			return
		}
	}
}

func (c *radixPhase2Collector) commitCollectedMem(reserved int64, held bool, fallbackBytes int64) {
	if c == nil {
		return
	}
	c.memWaitMu.Lock()
	if reserved > 0 {
		c.activeHTMem.Add(-reserved)
		c.collectedMem += reserved
		c.collectedMemAtomic.Store(c.collectedMem)
	} else if fallbackBytes > 0 {
		c.collectedMem += fallbackBytes
		c.collectedMemAtomic.Store(c.collectedMem)
	}
	if held {
		c.memHolders.Add(-1)
		c.broadcastMemWaitersLocked()
	}
	c.observePeakMemLocked(c.liveStoreBytes() + c.pinnedDictMem)
	c.memWaitMu.Unlock()
}

func (c *radixPhase2Collector) observePeakMem(liveChunks int64) {
	c.memWaitMu.Lock()
	c.observePeakMemLocked(liveChunks)
	c.memWaitMu.Unlock()
}

func (c *radixPhase2Collector) compareTopK(aKeys []Value, aPart int64, aEntry int, bKeys []Value, bPart int64, bEntry int) int {
	for oi, ob := range c.cp.orderBy {
		cmp := CompareForSort(aKeys[oi], bKeys[oi], c.cp.opts.NullSemantics, ob.desc, ob.nullsLast)
		if cmp != 0 {
			return cmp
		}
	}
	if aPart < bPart {
		return -1
	}
	if aPart > bPart {
		return 1
	}
	if aEntry < bEntry {
		return -1
	}
	if aEntry > bEntry {
		return 1
	}
	return 0
}

const radixTopKItemStructBytes = int64(unsafe.Sizeof(radixTopKItem{}))

// estimateCappedTopKReserve computes keep * perWinnerBytes saturated at
// capBytes without risking signed int64 multiplication overflow when keep is
// near math.MaxInt.
func estimateCappedTopKReserve(keep int, perWinnerBytes, capBytes int64) int64 {
	if keep <= 0 || perWinnerBytes <= 0 || capBytes <= 0 {
		return 0
	}
	if int64(keep) >= capBytes/perWinnerBytes {
		return capBytes
	}
	est := int64(keep) * perWinnerBytes
	if est > capBytes {
		return capBytes
	}
	return est
}

func encodeRadixSpillValue(w io.Writer, v Value) error {
	var buf [10]byte
	buf[0] = byte(v.Kind)
	switch v.Kind {
	case KindNull, KindMissing:
		_, err := w.Write(buf[:1])
		return err
	case KindBool:
		if v.Bool {
			buf[1] = 1
		}
		_, err := w.Write(buf[:2])
		return err
	case KindInt64:
		buf[1] = v.tsUnit
		binary.LittleEndian.PutUint64(buf[2:10], uint64(v.I64))
		_, err := w.Write(buf[:10])
		return err
	case KindDateTime:
		binary.LittleEndian.PutUint64(buf[1:9], uint64(v.I64))
		_, err := w.Write(buf[:9])
		return err
	case KindUint64:
		binary.LittleEndian.PutUint64(buf[1:9], v.U64)
		_, err := w.Write(buf[:9])
		return err
	case KindFloat64:
		binary.LittleEndian.PutUint64(buf[1:9], math.Float64bits(v.F64))
		_, err := w.Write(buf[:9])
		return err
	case KindString, KindObjectID:
		binary.LittleEndian.PutUint32(buf[1:5], uint32(len(v.Bytes)))
		if _, err := w.Write(buf[:5]); err != nil {
			return err
		}
		_, err := w.Write(v.Bytes)
		return err
	case KindBytes:
		buf[1] = byte(v.I64)
		binary.LittleEndian.PutUint32(buf[2:6], uint32(len(v.Bytes)))
		if _, err := w.Write(buf[:6]); err != nil {
			return err
		}
		_, err := w.Write(v.Bytes)
		return err
	case KindArray, KindObject:
		binary.LittleEndian.PutUint32(buf[1:5], uint32(len(v.Elems)))
		if _, err := w.Write(buf[:5]); err != nil {
			return err
		}
		for _, el := range v.Elems {
			if err := encodeRadixSpillValue(w, el); err != nil {
				return err
			}
		}
		return nil
	default:
		_, err := w.Write(buf[:1])
		return err
	}
}

func readOneByte(r io.Reader) (byte, error) {
	if br, ok := r.(io.ByteReader); ok {
		return br.ReadByte()
	}
	var b [1]byte
	if _, err := io.ReadFull(r, b[:]); err != nil {
		return 0, err
	}
	return b[0], nil
}

type spillDecodeBudget struct {
	remEnc int64
	remMem int64 // < 0 means unbounded
}

func (b *spillDecodeBudget) consumeEnc(n int64) error {
	if n < 0 || n > b.remEnc {
		return io.ErrUnexpectedEOF
	}
	b.remEnc -= n
	return nil
}

func (b *spillDecodeBudget) consumeMem(n int64) error {
	if n < 0 {
		return io.ErrUnexpectedEOF
	}
	if b.remMem >= 0 {
		if n > b.remMem {
			return io.ErrUnexpectedEOF
		}
		b.remMem -= n
	}
	return nil
}

func decodeRadixSpillValue(r io.Reader) (Value, error) {
	k, err := readOneByte(r)
	if err != nil {
		return Value{}, err
	}
	return decodeRadixSpillValueAfterKindBounded(r, ValueKind(k), nil)
}

func decodeRadixSpillValueBounded(r io.Reader, b *spillDecodeBudget) (Value, error) {
	if b != nil {
		if err := b.consumeEnc(1); err != nil {
			return Value{}, err
		}
	}
	k, err := readOneByte(r)
	if err != nil {
		return Value{}, err
	}
	return decodeRadixSpillValueAfterKindBounded(r, ValueKind(k), b)
}

func decodeRadixSpillValueAfterKindBounded(r io.Reader, kind ValueKind, b *spillDecodeBudget) (Value, error) {
	var buf [8]byte
	switch kind {
	case KindNull:
		return NullValue(), nil
	case KindMissing:
		return MissingValue(), nil
	case KindBool:
		if b != nil {
			if err := b.consumeEnc(1); err != nil {
				return Value{}, err
			}
		}
		bv, err := readOneByte(r)
		if err != nil {
			return Value{}, err
		}
		return BoolValue(bv != 0), nil
	case KindInt64:
		if b != nil {
			if err := b.consumeEnc(9); err != nil {
				return Value{}, err
			}
		}
		unit, err := readOneByte(r)
		if err != nil {
			return Value{}, err
		}
		if _, err := io.ReadFull(r, buf[:]); err != nil {
			return Value{}, err
		}
		return Value{Kind: KindInt64, tsUnit: unit, I64: int64(binary.LittleEndian.Uint64(buf[:]))}, nil
	case KindDateTime:
		if b != nil {
			if err := b.consumeEnc(8); err != nil {
				return Value{}, err
			}
		}
		if _, err := io.ReadFull(r, buf[:]); err != nil {
			return Value{}, err
		}
		return DateTimeValue(int64(binary.LittleEndian.Uint64(buf[:]))), nil
	case KindUint64:
		if b != nil {
			if err := b.consumeEnc(8); err != nil {
				return Value{}, err
			}
		}
		if _, err := io.ReadFull(r, buf[:]); err != nil {
			return Value{}, err
		}
		return Uint64Value(binary.LittleEndian.Uint64(buf[:])), nil
	case KindFloat64:
		if b != nil {
			if err := b.consumeEnc(8); err != nil {
				return Value{}, err
			}
		}
		if _, err := io.ReadFull(r, buf[:]); err != nil {
			return Value{}, err
		}
		return Float64Value(math.Float64frombits(binary.LittleEndian.Uint64(buf[:]))), nil
	case KindString, KindObjectID:
		if b != nil {
			if err := b.consumeEnc(4); err != nil {
				return Value{}, err
			}
		}
		if _, err := io.ReadFull(r, buf[:4]); err != nil {
			return Value{}, err
		}
		n := binary.LittleEndian.Uint32(buf[:4])
		if b != nil {
			if err := b.consumeEnc(int64(n)); err != nil {
				return Value{}, err
			}
			if err := b.consumeMem(int64(n)); err != nil {
				return Value{}, err
			}
		}
		data := make([]byte, n)
		if n > 0 {
			if _, err := io.ReadFull(r, data); err != nil {
				return Value{}, err
			}
		}
		return Value{Kind: kind, Bytes: data}, nil
	case KindBytes:
		if b != nil {
			if err := b.consumeEnc(5); err != nil {
				return Value{}, err
			}
		}
		sub, err := readOneByte(r)
		if err != nil {
			return Value{}, err
		}
		if _, err := io.ReadFull(r, buf[:4]); err != nil {
			return Value{}, err
		}
		n := binary.LittleEndian.Uint32(buf[:4])
		if b != nil {
			if err := b.consumeEnc(int64(n)); err != nil {
				return Value{}, err
			}
			if err := b.consumeMem(int64(n)); err != nil {
				return Value{}, err
			}
		}
		data := make([]byte, n)
		if n > 0 {
			if _, err := io.ReadFull(r, data); err != nil {
				return Value{}, err
			}
		}
		return BytesWithSubtypeValue(data, sub), nil
	case KindArray, KindObject:
		if b != nil {
			if err := b.consumeEnc(4); err != nil {
				return Value{}, err
			}
		}
		if _, err := io.ReadFull(r, buf[:4]); err != nil {
			return Value{}, err
		}
		n := binary.LittleEndian.Uint32(buf[:4])
		if b != nil {
			// Each nested element encodes at least 1 byte on disk and costs valueElemSize in Elems.
			if int64(n) > b.remEnc || int64(n) > math.MaxInt64/valueElemSize {
				return Value{}, io.ErrUnexpectedEOF
			}
			if err := b.consumeMem(int64(n) * valueElemSize); err != nil {
				return Value{}, err
			}
		}
		elems := make([]Value, n)
		for i := range elems {
			el, err := decodeRadixSpillValueBounded(r, b)
			if err != nil {
				return Value{}, err
			}
			elems[i] = el
		}
		return Value{Kind: kind, Elems: elems}, nil
	default:
		return NullValue(), nil
	}
}

func radixSpillValueEncodedLen(v Value) int64 {
	switch v.Kind {
	case KindNull, KindMissing:
		return 1
	case KindBool:
		return 2
	case KindInt64:
		return 10
	case KindDateTime, KindUint64, KindFloat64:
		return 9
	case KindString, KindObjectID:
		return 5 + int64(len(v.Bytes))
	case KindBytes:
		return 6 + int64(len(v.Bytes))
	case KindArray, KindObject:
		total := int64(5)
		for _, el := range v.Elems {
			total += radixSpillValueEncodedLen(el)
		}
		return total
	default:
		return 1
	}
}

func encodeRadixTopKItem(w io.Writer, item radixTopKItem) error {
	keyEncodedBytes := int64(0)
	for _, k := range item.orderKeys {
		// Each key is prefixed with (encLen uint64, memBytes uint64) so Pass 1
		// replay can reserve/compare keys in ORDER BY order and skip trailing
		// keys as soon as a leading key loses.
		keyEncodedBytes += 16 + radixSpillValueEncodedLen(k)
	}
	rowEncodedBytes := int64(4)
	for _, v := range item.row {
		rowEncodedBytes += radixSpillValueEncodedLen(v)
	}
	keyBytes := tupleOwnedBytes(item.orderKeys)
	if keyBytes > item.memBytes {
		keyBytes = item.memBytes
	}
	rowMemBytes := tupleOwnedBytes(item.row)
	var hdr [60]byte
	binary.LittleEndian.PutUint64(hdr[0:8], uint64(item.partSeq))
	binary.LittleEndian.PutUint64(hdr[8:16], uint64(item.entryIdx))
	binary.LittleEndian.PutUint64(hdr[16:24], uint64(item.memBytes))
	binary.LittleEndian.PutUint64(hdr[24:32], uint64(keyBytes))
	binary.LittleEndian.PutUint32(hdr[32:36], uint32(len(item.orderKeys)))
	binary.LittleEndian.PutUint64(hdr[36:44], uint64(keyEncodedBytes))
	binary.LittleEndian.PutUint64(hdr[44:52], uint64(rowEncodedBytes))
	binary.LittleEndian.PutUint64(hdr[52:60], uint64(rowMemBytes))
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	var keyHdr [16]byte
	for _, k := range item.orderKeys {
		kEncLen := radixSpillValueEncodedLen(k)
		kMemBytes := ValueApproxBytes(k)
		binary.LittleEndian.PutUint64(keyHdr[0:8], uint64(kEncLen))
		binary.LittleEndian.PutUint64(keyHdr[8:16], uint64(kMemBytes))
		if _, err := w.Write(keyHdr[:]); err != nil {
			return err
		}
		if err := encodeRadixSpillValue(w, k); err != nil {
			return err
		}
	}
	var rowLen [4]byte
	binary.LittleEndian.PutUint32(rowLen[:], uint32(len(item.row)))
	if _, err := w.Write(rowLen[:]); err != nil {
		return err
	}
	for _, v := range item.row {
		if err := encodeRadixSpillValue(w, v); err != nil {
			return err
		}
	}
	return nil
}

type radixTopKItemHeader struct {
	partSeq         int64
	entryIdx        int
	memBytes        int64
	keyBytes        int64
	nKeys           uint32
	keyEncodedBytes int64
	rowEncodedBytes int64
	rowMemBytes     int64
}

func readRadixTopKItemHeader(r io.Reader) (radixTopKItemHeader, error) {
	var hdr [60]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return radixTopKItemHeader{}, err
	}
	return radixTopKItemHeader{
		partSeq:         int64(binary.LittleEndian.Uint64(hdr[0:8])),
		entryIdx:        int(binary.LittleEndian.Uint64(hdr[8:16])),
		memBytes:        int64(binary.LittleEndian.Uint64(hdr[16:24])),
		keyBytes:        int64(binary.LittleEndian.Uint64(hdr[24:32])),
		nKeys:           binary.LittleEndian.Uint32(hdr[32:36]),
		keyEncodedBytes: int64(binary.LittleEndian.Uint64(hdr[36:44])),
		rowEncodedBytes: int64(binary.LittleEndian.Uint64(hdr[44:52])),
		rowMemBytes:     int64(binary.LittleEndian.Uint64(hdr[52:60])),
	}, nil
}

func readRadixTopKKeyHeader(r io.Reader) (encLen, memBytes int64, err error) {
	var hdr [16]byte
	if _, err = io.ReadFull(r, hdr[:]); err != nil {
		return 0, 0, err
	}
	return int64(binary.LittleEndian.Uint64(hdr[0:8])), int64(binary.LittleEndian.Uint64(hdr[8:16])), nil
}

func decodeRadixTopKItemKeys(r io.Reader, nKeys uint32) ([]Value, error) {
	if nKeys == 0 {
		return nil, nil
	}
	keys := make([]Value, nKeys)
	for i := range keys {
		if _, _, err := readRadixTopKKeyHeader(r); err != nil {
			return nil, err
		}
		v, err := decodeRadixSpillValue(r)
		if err != nil {
			return nil, err
		}
		keys[i] = v
	}
	return keys, nil
}

func decodeRadixTopKItemRow(r io.Reader) ([]Value, error) {
	return decodeRadixTopKItemRowBounded(r, -1, -1)
}

func decodeRadixTopKItemRowBounded(r io.Reader, rowEncodedBytes, rowMemBudget int64) ([]Value, error) {
	var bPtr *spillDecodeBudget
	var budget spillDecodeBudget
	if rowEncodedBytes >= 0 {
		budget = spillDecodeBudget{remEnc: rowEncodedBytes, remMem: rowMemBudget}
		bPtr = &budget
		if err := budget.consumeEnc(4); err != nil {
			return nil, err
		}
	}
	var rowLen [4]byte
	if _, err := io.ReadFull(r, rowLen[:]); err != nil {
		return nil, err
	}
	nRow := binary.LittleEndian.Uint32(rowLen[:])
	if nRow == 0 {
		return nil, nil
	}
	if bPtr != nil {
		if int64(nRow) > budget.remEnc || int64(nRow) > math.MaxInt64/valueElemSize {
			return nil, io.ErrUnexpectedEOF
		}
		if err := budget.consumeMem(int64(nRow) * valueElemSize); err != nil {
			return nil, err
		}
	}
	row := make([]Value, nRow)
	for i := range row {
		v, err := decodeRadixSpillValueBounded(r, bPtr)
		if err != nil {
			return nil, err
		}
		row[i] = v
	}
	return row, nil
}

func decodeRadixTopKItemBody(r *bufio.Reader, hdr radixTopKItemHeader) (radixTopKItem, error) {
	keys, err := decodeRadixTopKItemKeys(r, hdr.nKeys)
	if err != nil {
		return radixTopKItem{}, err
	}
	row, err := decodeRadixTopKItemRow(r)
	if err != nil {
		return radixTopKItem{}, err
	}
	return radixTopKItem{
		orderKeys: keys,
		row:       row,
		partSeq:   hdr.partSeq,
		entryIdx:  hdr.entryIdx,
		memBytes:  hdr.memBytes,
	}, nil
}

func decodeRadixTopKItem(r *bufio.Reader) (radixTopKItem, error) {
	hdr, err := readRadixTopKItemHeader(r)
	if err != nil {
		return radixTopKItem{}, err
	}
	return decodeRadixTopKItemBody(r, hdr)
}

// topKHeapGrowAllocBytesLocked returns the exact backing-array allocation size
// (in bytes) required if pushing one more item into c.topKHeap grows the slice,
// or 0 if len(c.topKHeap) < cap(c.topKHeap) or the heap is already full.
func (c *radixPhase2Collector) topKHeapGrowAllocBytesLocked() (nextCap int, allocBytes int64) {
	h := c.topKHeap
	if len(h) >= c.keep || len(h) < cap(h) {
		return 0, 0
	}
	nextCap = cap(h) * 2
	if nextCap == 0 {
		nextCap = 8
	}
	if nextCap > c.keep {
		nextCap = c.keep
	}
	if nextCap < len(h)+1 {
		nextCap = len(h) + 1
	}
	return nextCap, int64(nextCap) * radixTopKItemStructBytes
}

func (c *radixPhase2Collector) topKHeapMinGrowAllocBytesLocked() (nextCap int, allocBytes int64) {
	h := c.topKHeap
	if len(h) >= c.keep || len(h) < cap(h) {
		return 0, 0
	}
	nextCap = len(h) + 1
	return nextCap, int64(nextCap) * radixTopKItemStructBytes
}

func (c *radixPhase2Collector) pushGlobalTopKLocked(item radixTopKItem) error {
	return c.pushGlobalTopKFromReservedLocked(item, nil)
}

func (c *radixPhase2Collector) pushGlobalTopKFromReservedLocked(item radixTopKItem, preReserved *int64) error {
	h := c.topKHeap
	worse := func(i, j int) bool {
		return c.compareTopK(h[i].orderKeys, h[i].partSeq, h[i].entryIdx, h[j].orderKeys, h[j].partSeq, h[j].entryIdx) > 0
	}
	transfer := int64(0)
	if preReserved != nil && item.memBytes > 0 {
		transfer = min(item.memBytes, *preReserved)
	}
	if len(h) < c.keep {
		nextCap, growAllocBytes := c.topKHeapGrowAllocBytesLocked()
		needTotal := item.memBytes + growAllocBytes
		if preReserved != nil && needTotal > 0 {
			transfer = min(needTotal, *preReserved)
		}
		// Atomically transfer any pre-reserved payload/growth bytes from
		// activeHTMem to topKMem and reserve any remaining delta under
		// memWaitMu so concurrent spill-read/table reservations cannot race in
		// between release and commit.
		addMem := needTotal - transfer
		c.memWaitMu.Lock()
		if c.maxMem > 0 && addMem > 0 && c.liveStoreBytes()+c.activeHTMem.Load()+c.topKMem+c.collectedMem+addMem > c.maxMem {
			// Fall back from geometric doubling to minimum len(h)+1 growth
			// when doubling would exceed maxMem.
			minCap, minGrowAllocBytes := c.topKHeapMinGrowAllocBytesLocked()
			if minGrowAllocBytes > 0 && minGrowAllocBytes < growAllocBytes {
				minNeedTotal := item.memBytes + minGrowAllocBytes
				minTransfer := int64(0)
				if preReserved != nil && minNeedTotal > 0 {
					minTransfer = min(minNeedTotal, *preReserved)
				}
				minAddMem := minNeedTotal - minTransfer
				if minAddMem <= 0 || c.liveStoreBytes()+c.activeHTMem.Load()+c.topKMem+c.collectedMem+minAddMem <= c.maxMem {
					nextCap = minCap
					growAllocBytes = minGrowAllocBytes
					transfer = minTransfer
				} else {
					c.memWaitMu.Unlock()
					return ErrMemoryLimitExceeded
				}
			} else {
				c.memWaitMu.Unlock()
				return ErrMemoryLimitExceeded
			}
		}
		if transfer > 0 {
			c.activeHTMem.Add(-transfer)
			*preReserved -= transfer
		}
		oldCapMem := c.topKHeapCapMem
		c.topKMem += item.memBytes + growAllocBytes
		c.topKMemAtomic.Store(c.topKMem)
		c.observePeakMemLocked(c.liveStoreBytes() + c.pinnedDictMem)
		c.memWaitMu.Unlock()
		if growAllocBytes > 0 {
			next := make([]radixTopKItem, len(h), nextCap)
			copy(next, h)
			h = next
			// Publish the grown slice on the collector BEFORE refunding the old
			// backing array or waking waiters so no concurrent reservation can
			// claim the refund while both arrays remain referenced.
			c.topKHeap = h
			c.memWaitMu.Lock()
			c.topKMem -= oldCapMem
			c.topKHeapCapMem = growAllocBytes
			c.topKMemAtomic.Store(c.topKMem)
			if oldCapMem > 0 {
				c.broadcastMemWaitersLocked()
			}
			c.memWaitMu.Unlock()
		}
		h = append(h, item)
		i := len(h) - 1
		if h[i].keyPin != nil {
			h[i].keyPin.heapIdx = i
		}
		for i > 0 {
			p := (i - 1) / 2
			if !worse(i, p) {
				break
			}
			swapTopKHeapEntries(h, i, p)
			i = p
		}
		c.topKHeap = h
		if len(h) == c.keep && len(h[0].orderKeys) > 0 {
			c.setGlobalBoundLocked(h[0].orderKeys[0], h[0].partSeq)
		}
		return nil
	}
	if c.compareTopK(item.orderKeys, item.partSeq, item.entryIdx, h[0].orderKeys, h[0].partSeq, h[0].entryIdx) < 0 {
		evicted := h[0]
		// If a concurrent replay still holds a pinned snapshot of evicted's
		// orderKeys, keep those key bytes charged in topKMem until the last
		// replay unpins them.
		evictedRetained := int64(0)
		if evicted.keyPin != nil && evicted.keyPin.refs > 0 {
			evictedRetained = evicted.keyPin.keyMem
			if evictedRetained > evicted.memBytes {
				evictedRetained = evicted.memBytes
			}
			evicted.keyPin.keyMem = evictedRetained
		}
		refund := evicted.memBytes - evictedRetained
		delta := item.memBytes - refund
		netAdd := delta - transfer
		preAdd := transfer
		if netAdd > 0 {
			preAdd += netAdd
		}
		postRefund := preAdd - delta // == max(-netAdd, 0)
		c.memWaitMu.Lock()
		if c.maxMem > 0 && netAdd > 0 && c.liveStoreBytes()+c.activeHTMem.Load()+c.topKMem+c.collectedMem+netAdd > c.maxMem {
			c.memWaitMu.Unlock()
			return ErrMemoryLimitExceeded
		}
		if transfer > 0 {
			c.activeHTMem.Add(-transfer)
			*preReserved -= transfer
		}
		// Never release any net freed bytes or wake waiters until h[0] has been
		// replaced and the evicted reference dropped, while keeping peak usage
		// strictly within maxMem (activeHTMem+topKMem changes by max(netAdd,0)).
		if preAdd != 0 {
			c.topKMem += preAdd
			c.topKMemAtomic.Store(c.topKMem)
		}
		c.observePeakMemLocked(c.liveStoreBytes() + c.pinnedDictMem)
		c.memWaitMu.Unlock()
		if evicted.keyPin != nil {
			evicted.keyPin.heapIdx = -1
			if evicted.keyPin.refs > 0 {
				evicted.keyPin.evicted = true
			}
		}
		h[0] = item
		if h[0].keyPin != nil {
			h[0].keyPin.heapIdx = 0
		}
		evicted = radixTopKItem{}
		hn := len(h)
		i := 0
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
			swapTopKHeapEntries(h, i, best)
			i = best
		}
		c.topKHeap = h
		if len(h[0].orderKeys) > 0 {
			c.setGlobalBoundLocked(h[0].orderKeys[0], h[0].partSeq)
		}
		if postRefund > 0 {
			c.memWaitMu.Lock()
			c.topKMem -= postRefund
			c.topKMemAtomic.Store(c.topKMem)
			c.broadcastMemWaitersLocked()
			c.memWaitMu.Unlock()
		}
		return nil
	}
	if transfer > 0 {
		c.memWaitMu.Lock()
		c.activeHTMem.Add(-transfer)
		*preReserved -= transfer
		c.broadcastMemWaitersLocked()
		c.memWaitMu.Unlock()
	}
	return nil
}

// columnarMixedFilterHasFallibleResidual reports whether a split filter
// contains any residual conjunct that may return a runtime evaluation error.
// Pushing fastFilter or zone predicates (including zone-only predicates when
// fastFilter is empty) ahead of a fallible residual could skip rows that must
// error under left-to-right evaluation of the original WHERE expression.
func columnarMixedFilterHasFallibleResidual(_ []columnarFastPred, residualFilter []*CompiledExpr) bool {
	if len(residualFilter) == 0 {
		return false
	}
	for _, r := range residualFilter {
		if !isInfallibleRadixExpr(r) {
			return true
		}
	}
	return false
}

// isInfallibleRadixExpr reports whether e is guaranteed not to return an
// evaluation error, allowing Top-K threshold pruning to skip entries before
// evaluating HAVING and secondary ORDER BY expressions.
func isInfallibleRadixExpr(e *CompiledExpr) bool {
	if e == nil {
		return true
	}
	switch e.kind {
	case ExprFieldRef:
		return e.slotIdx >= 0 && len(e.subPath) == 0
	case ExprLiteral:
		return true
	case ExprUnary:
		switch e.unOp {
		case OpNot, OpNeg, OpIsNull, OpIsNotNull:
			return isInfallibleRadixExpr(e.child)
		default:
			return false
		}
	case ExprInList, ExprLike:
		return isInfallibleRadixExpr(e.child)
	case ExprBinary:
		switch e.binOp {
		case OpEq, OpNeq, OpLt, OpLte, OpGt, OpGte,
			OpIsDistinctFrom, OpIsNotDistinctFrom,
			OpAnd, OpOr:
			return isInfallibleRadixExpr(e.left) && isInfallibleRadixExpr(e.right)
		default:
			return false
		}
	default:
		return false
	}
}

func isRadixIntAggSpec(spec radixAggSpec) bool {
	switch spec.op {
	case AggCountStar, AggCount:
		return true
	case AggMin, AggMax, AggSum:
		return !spec.isFloat
	default:
		return false
	}
}

// matchRadixTopKIntAggDiff matches an ORDER BY[0] expression of the form
// `aggA - aggB` or `DIV(aggA - aggB, constDiv)` (with non-zero integer
// constDiv fitting in int64), where aggA and aggB are integer-producing
// radix aggregate slots.
func matchRadixTopKIntAggDiff(expr *CompiledExpr, numKeys int, aggs []radixAggSpec, countStarOnly bool) (aggA, aggB int, div int64, ok bool) {
	if expr == nil || countStarOnly || len(aggs) == 0 {
		return 0, 0, 0, false
	}
	div = 1
	sub := expr
	if expr.kind == ExprFunc && expr.fn == fnDiv && len(expr.args) == 2 {
		rhs := expr.args[1]
		if rhs == nil || rhs.kind != ExprLiteral {
			return 0, 0, 0, false
		}
		switch rhs.lit.Kind {
		case KindInt64:
			if rhs.lit.I64 == 0 {
				return 0, 0, 0, false
			}
			div = rhs.lit.I64
		case KindUint64:
			if rhs.lit.U64 == 0 || rhs.lit.U64 > math.MaxInt64 {
				return 0, 0, 0, false
			}
			div = int64(rhs.lit.U64)
		default:
			return 0, 0, 0, false
		}
		sub = expr.args[0]
	}
	if sub == nil || sub.kind != ExprBinary || sub.binOp != OpSub {
		return 0, 0, 0, false
	}
	if sub.left == nil || sub.right == nil ||
		sub.left.kind != ExprFieldRef || len(sub.left.subPath) != 0 ||
		sub.right.kind != ExprFieldRef || len(sub.right.subPath) != 0 {
		return 0, 0, 0, false
	}
	slotA := sub.left.slotIdx
	slotB := sub.right.slotIdx
	if slotA < numKeys || slotA >= numKeys+len(aggs) || slotB < numKeys || slotB >= numKeys+len(aggs) {
		return 0, 0, 0, false
	}
	aggA = slotA - numKeys
	aggB = slotB - numKeys
	if !isRadixIntAggSpec(aggs[aggA]) || !isRadixIntAggSpec(aggs[aggB]) {
		return 0, 0, 0, false
	}
	return aggA, aggB, div, true
}

// computeRadixAggDiffCut converts a truncation-toward-zero quotient cutoff
// intCut (with positive divisor d > 0) into an exact cutoff on diff = a - b:
//   - desc == true:  diff <= diffCut  <=>  diff / d <= intCut
//   - desc == false: diff >= diffCut  <=>  diff / d >= intCut
//
// Returns ok == false when d <= 0 or when no int64 diff satisfies the bound.
func computeRadixAggDiffCut(intCut, d int64, desc bool) (int64, bool) {
	if d <= 0 {
		return 0, false
	}
	if d == 1 {
		return intCut, true
	}
	if desc {
		if intCut >= 0 {
			if intCut > (math.MaxInt64-(d-1))/d {
				return math.MaxInt64, true
			}
			return intCut*d + (d - 1), true
		}
		if intCut < math.MinInt64/d {
			return 0, false
		}
		return intCut * d, true
	}
	if intCut > 0 {
		if intCut > math.MaxInt64/d {
			return 0, false
		}
		return intCut * d, true
	}
	if intCut < (math.MinInt64+(d-1))/d {
		return math.MinInt64, true
	}
	return intCut*d - (d - 1), true
}

func readRadixIntAgg(st *radixAggState, spec radixAggSpec, isMongo bool) (val int64, isNull bool, ok bool) {
	switch spec.op {
	case AggCountStar, AggCount:
		return st.count, false, true
	case AggMin, AggMax:
		if st.count == 0 {
			return 0, true, true
		}
		return st.i64, false, true
	case AggSum:
		if st.count == 0 {
			if isMongo {
				return 0, false, true
			}
			return 0, true, true
		}
		if st.hi != st.i64>>63 {
			return 0, false, false
		}
		return st.i64, false, true
	default:
		return 0, false, false
	}
}

func tupleOwnedBytes(row []Value) int64 {
	b := int64(len(row)) * valueElemSize
	for i := range row {
		b += ValueApproxBytes(row[i])
	}
	return b
}

func valueHasHeapRef(v Value) bool {
	switch v.Kind {
	case KindNull, KindMissing, KindBool, KindInt64, KindUint64, KindFloat64, KindDateTime:
		return false
	default:
		return true
	}
}

func (c *radixPhase2Collector) setGlobalBoundLocked(key0 Value, partSeq int64) {
	if c.maxMem > 0 && valueHasHeapRef(key0) {
		// Never retain unpinned reference-backed keys (strings, bytes, arrays,
		// objects, etc.) in globalBound under a finite memory budget; workers
		// pin topKHeap[0] via pinGlobalBound.
		c.globalBound.Store(nil)
		c.hasHeapGlobalBound.Store(true)
		return
	}
	c.hasHeapGlobalBound.Store(false)
	c.globalBound.Store(&radixGlobalTopKBound{
		key0:    key0,
		partSeq: partSeq,
	})
}

func (c *radixPhase2Collector) pinGlobalBound() (*radixGlobalTopKBound, *radixTopKKeyPin) {
	if !c.hasHeapGlobalBound.Load() {
		return c.globalBound.Load(), nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.topKHeap) < c.keep || len(c.topKHeap[0].orderKeys) == 0 {
		return nil, nil
	}
	pin, ok := c.tryPinTopKItemLocked(0)
	if !ok {
		return nil, nil
	}
	return &radixGlobalTopKBound{
		key0:    c.topKHeap[0].orderKeys[0],
		partSeq: c.topKHeap[0].partSeq,
	}, pin
}

func valueZeroCopyBytes(v Value) []byte {
	return v.Bytes
}

func (c *radixPhase2Collector) tryPinTopKItemLocked(idx int) (*radixTopKKeyPin, bool) {
	item := &c.topKHeap[idx]
	if item.keyPin != nil {
		item.keyPin.heapIdx = idx
		item.keyPin.refs++
		return item.keyPin, true
	}
	var pinCharge int64
	if c.maxMem > 0 {
		pinCharge = radixTopKKeyPinStructBytes
		c.memWaitMu.Lock()
		if c.liveStoreBytes()+c.activeHTMem.Load()+c.topKMem+c.collectedMem+pinCharge > c.maxMem {
			c.memWaitMu.Unlock()
			return nil, false
		}
		c.topKMem += pinCharge
		c.topKMemAtomic.Store(c.topKMem)
		c.observePeakMemLocked(c.liveStoreBytes() + c.pinnedDictMem)
		c.memWaitMu.Unlock()
	}
	km := tupleOwnedBytes(item.orderKeys)
	if km > item.memBytes {
		km = item.memBytes
	}
	item.keyPin = &radixTopKKeyPin{
		keyMem:   km,
		pinBytes: pinCharge,
		heapIdx:  idx,
		refs:     1,
	}
	return item.keyPin, true
}

// reclaimTopKRootForReplayLocked evicts the worst item from a full global Top-K
// heap when the incoming Pass-2 winner strictly beats it, preserving any active
// keyPin charges and atomically transferring up to wantCredit of the freed
// topKMem directly into activeHTMem so the caller can decode the replacement
// row without exceeding maxMem or racing with concurrent workers.
func (c *radixPhase2Collector) popTopKRootForReplayLocked(wantCredit int64) (credited int64) {
	evicted := c.topKHeap[0]
	evictedRetained := int64(0)
	if evicted.keyPin != nil {
		evicted.keyPin.heapIdx = -1
		if evicted.keyPin.refs > 0 {
			evictedRetained = evicted.keyPin.keyMem
			if evictedRetained > evicted.memBytes {
				evictedRetained = evicted.memBytes
			}
			evicted.keyPin.keyMem = evictedRetained
			evicted.keyPin.evicted = true
		}
	}
	freed := evicted.memBytes - evictedRetained
	h := c.topKHeap
	last := len(h) - 1
	h[0] = h[last]
	h[last] = radixTopKItem{}
	h = h[:last]
	if len(h) > 0 && h[0].keyPin != nil {
		h[0].keyPin.heapIdx = 0
	}
	if len(h) > 1 {
		worse := func(i, j int) bool {
			return c.compareTopK(h[i].orderKeys, h[i].partSeq, h[i].entryIdx, h[j].orderKeys, h[j].partSeq, h[j].entryIdx) > 0
		}
		i := 0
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
			swapTopKHeapEntries(h, i, best)
			i = best
		}
	}
	c.topKHeap = h
	if freed > 0 {
		credit := freed
		if wantCredit >= 0 && credit > wantCredit {
			credit = wantCredit
		}
		c.memWaitMu.Lock()
		c.topKMem -= freed
		c.topKMemAtomic.Store(c.topKMem)
		if credit > 0 {
			c.activeHTMem.Add(credit)
			c.memHolders.Add(1)
		}
		if freed > credit {
			c.broadcastMemWaitersLocked()
		}
		c.memWaitMu.Unlock()
		credited = credit
	}
	return credited
}

func compareSpillKindsWithoutPayload(kindA, kindB ValueKind, sem NullSemantics, desc, nullsLast bool) (int, bool) {
	if sem == NullSemanticsMongo && (kindA == KindArray || kindB == KindArray) {
		return 0, false
	}
	aNull := kindA == KindNull || kindA == KindMissing
	bNull := kindB == KindNull || kindB == KindMissing
	if aNull && bNull {
		return 0, true
	}
	if aNull {
		if nullsLast {
			return 1, true
		}
		return -1, true
	}
	if bNull {
		if nullsLast {
			return -1, true
		}
		return 1, true
	}
	ra := bsonTypeRankWith(kindA, sem)
	rb := bsonTypeRankWith(kindB, sem)
	if ra != rb {
		c := -1
		if ra > rb {
			c = 1
		}
		if desc {
			c = -c
		}
		return c, true
	}
	return 0, false
}

func (c *radixPhase2Collector) reclaimTopKRootForReplayLocked(orderKeys []Value, partSeq int64, entryIdx int, wantCredit int64) (canWin bool, credited int64) {
	if c.keep <= 0 || len(c.topKHeap) < c.keep {
		return true, 0
	}
	if c.compareTopK(orderKeys, partSeq, entryIdx, c.topKHeap[0].orderKeys, c.topKHeap[0].partSeq, c.topKHeap[0].entryIdx) >= 0 {
		return false, 0
	}
	return true, c.popTopKRootForReplayLocked(wantCredit)
}

func (c *radixPhase2Collector) unpinTopKKey(pin *radixTopKKeyPin) {
	if pin == nil {
		return
	}
	c.mu.Lock()
	pin.refs--
	releaseMem := int64(0)
	if pin.refs == 0 {
		if pin.evicted {
			releaseMem = pin.keyMem + pin.pinBytes
			pin.keyMem = 0
			pin.pinBytes = 0
		} else {
			if idx := pin.heapIdx; idx >= 0 && idx < len(c.topKHeap) && c.topKHeap[idx].keyPin == pin {
				c.topKHeap[idx].keyPin = nil
			}
			pin.heapIdx = -1
			releaseMem = pin.pinBytes
			pin.pinBytes = 0
		}
	}
	c.mu.Unlock()
	if releaseMem > 0 {
		c.memWaitMu.Lock()
		c.topKMem -= releaseMem
		c.topKMemAtomic.Store(c.topKMem)
		c.broadcastMemWaitersLocked()
		c.memWaitMu.Unlock()
	}
}

func (c *radixPhase2Collector) replaySpilledTopKWinners(
	ctx context.Context,
	path string,
	curSelfHolders int32,
	curSelfHeldBytes int64,
) error {
	rf, openErr := os.Open(path)
	if openErr != nil {
		return openErr
	}
	defer func() { _ = rf.Close() }()
	fi, statErr := rf.Stat()
	if statErr != nil {
		return statErr
	}
	spillSize := fi.Size()
	const spillWinnerReaderMaxBytes = 4096
	spillWinnerReaderBytes := int64(spillWinnerReaderMaxBytes)
	if c.maxMem > 0 && c.maxMem <= 256<<10 {
		spillWinnerReaderBytes = 512
	}
	var (
		br                  *bufio.Reader
		reader              io.Reader = rf
		readerBufHeld       int64
		readerSelfHolders   = curSelfHolders
		readerSelfHeldBytes = curSelfHeldBytes
	)
	if c.maxMem <= 0 || c.tryReserveActiveMemHeld(spillWinnerReaderBytes) {
		if c.maxMem > 0 {
			readerBufHeld = spillWinnerReaderBytes
			readerSelfHolders++
			readerSelfHeldBytes += spillWinnerReaderBytes
		}
		br = bufio.NewReaderSize(rf, int(spillWinnerReaderBytes))
		reader = br
	}
	shedReaderBuf := func() bool {
		if br == nil {
			return false
		}
		if buffered := br.Buffered(); buffered > 0 {
			if _, err := rf.Seek(-int64(buffered), io.SeekCurrent); err != nil {
				return false
			}
		}
		br = nil
		reader = rf
		if readerBufHeld > 0 {
			c.releaseActiveMemHolder(readerBufHeld)
			readerSelfHolders--
			readerSelfHeldBytes -= readerBufHeld
			readerBufHeld = 0
		}
		return true
	}
	defer func() {
		if readerBufHeld > 0 {
			c.releaseActiveMemHolder(readerBufHeld)
			readerBufHeld = 0
		}
	}()
	acquireReplayMem := func(delta int64, extraHolders int32, extraHeld int64) bool {
		if c.acquireActiveMemWait(ctx, delta, readerSelfHolders+extraHolders, readerSelfHeldBytes+extraHeld) {
			return true
		}
		if shedReaderBuf() {
			return c.acquireActiveMemWait(ctx, delta, readerSelfHolders+extraHolders, readerSelfHeldBytes+extraHeld)
		}
		return false
	}
	skipSpillBytesCtx := func(n int64) error {
		if n <= 0 {
			return nil
		}
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		if br != nil {
			buffered := int64(br.Buffered())
			if n <= buffered {
				discarded, err := br.Discard(int(n))
				if err != nil {
					return err
				}
				if int64(discarded) != n {
					return io.ErrUnexpectedEOF
				}
				return nil
			}
			rawPos, err := rf.Seek(0, io.SeekCurrent)
			if err != nil {
				return err
			}
			logicalPos := rawPos - buffered
			if logicalPos < 0 || logicalPos > spillSize || n > spillSize-logicalPos {
				return io.ErrUnexpectedEOF
			}
			if _, err := rf.Seek(logicalPos+n, io.SeekStart); err != nil {
				return err
			}
			br.Reset(rf)
			return nil
		}
		cur, err := rf.Seek(0, io.SeekCurrent)
		if err != nil {
			return err
		}
		if cur < 0 || cur > spillSize || n > spillSize-cur {
			return io.ErrUnexpectedEOF
		}
		_, err = rf.Seek(n, io.SeekCurrent)
		return err
	}
	// Pass 1: budgeted key-only selection pass seeded with pinned references to
	// the current global Top-K heap candidates (itemIdx == -1, keyPin keeps
	// evicted keys charged in topKMem until released). Keys are reserved and
	// decoded individually in ORDER BY order (reserving the full key slice
	// before heap allocation) against the tighter of pass1Heap[0] and the
	// pinned live global heap root so losing candidates are rejected before
	// reserving trailing keys or row payloads.
	type pass1Candidate struct {
		itemIdx         int // -1 for seeded global-heap entries
		partSeq         int64
		entryIdx        int
		orderKeys       []Value
		keyMem          int64
		holders         int32
		keyPin          *radixTopKKeyPin
		keysOffset      int64
		keyEncodedBytes int64
		nKeys           uint32
		keysOnDisk      bool
	}
	const pass1CandidateStructBytes = int64(unsafe.Sizeof(pass1Candidate{}))
	var (
		pass1Heap       []pass1Candidate
		pass1HeldBytes  int64
		pass1Holders    int32
		pass1CapMem     int64
		pass1CapHolders int32
	)
	releasePass1 := func() {
		for i := range pass1Heap {
			if pass1Heap[i].keyPin != nil {
				c.unpinTopKKey(pass1Heap[i].keyPin)
				pass1Heap[i].keyPin = nil
			}
		}
		totalBytes := pass1HeldBytes + pass1CapMem
		totalHolders := pass1Holders + pass1CapHolders
		if totalHolders > 0 {
			c.releaseActiveMemHolders(totalBytes, totalHolders)
			pass1HeldBytes = 0
			pass1Holders = 0
			pass1CapMem = 0
			pass1CapHolders = 0
		}
		pass1Heap = nil
	}
	defer releasePass1()

	tryEnsurePass1HeapCap := func(wantLen int, extraHolders int32, extraHeld int64, allowMinimalFallback bool) (bool, error) {
		if wantLen <= cap(pass1Heap) {
			return true, nil
		}
		nextCap := cap(pass1Heap) * 2
		if nextCap < 8 {
			nextCap = 8
		}
		if nextCap > c.keep && c.keep > 0 {
			nextCap = c.keep
		}
		if nextCap < wantLen {
			nextCap = wantLen
		}
		newCapBytes := int64(nextCap) * pass1CandidateStructBytes
		if !acquireReplayMem(newCapBytes,
			pass1Holders+pass1CapHolders+extraHolders,
			pass1HeldBytes+pass1CapMem+extraHeld) {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			if !allowMinimalFallback || nextCap == wantLen {
				return false, nil
			}
			nextCap = wantLen
			newCapBytes = int64(nextCap) * pass1CandidateStructBytes
			if !acquireReplayMem(newCapBytes,
				pass1Holders+pass1CapHolders+extraHolders,
				pass1HeldBytes+pass1CapMem+extraHeld) {
				if err := ctx.Err(); err != nil {
					return false, err
				}
				return false, nil
			}
		}
		oldCapMem := pass1CapMem
		oldCapHolders := pass1CapHolders
		next := make([]pass1Candidate, len(pass1Heap), nextCap)
		copy(next, pass1Heap)
		pass1Heap = next
		pass1CapMem = newCapBytes
		pass1CapHolders = 1
		if oldCapHolders > 0 {
			c.releaseActiveMemHolders(oldCapMem, oldCapHolders)
		}
		return true, nil
	}
	ensurePass1HeapCap := func(wantLen int, extraHolders int32, extraHeld int64) error {
		ok, err := tryEnsurePass1HeapCap(wantLen, extraHolders, extraHeld, true)
		if err != nil {
			return err
		}
		if !ok {
			return ErrMemoryLimitExceeded
		}
		return nil
	}

	// Bounded comparator for pass1Candidate items whose keys exceeded Pass 1 RAM
	// (keysOnDisk == true) and are read on demand via io.NewSectionReader(rf, ...)
	// without disturbing the sequential reader. String/bytes keys stream in O(1)
	// stack memory; compound keys (arrays/objects) acquire real shared-budget
	// reservations in activeHTMem before decoding and release them immediately.
	var (
		pass1CmpErr          error
		errOnDiskCmpNeedWait = errors.New("radix topk on-disk compare need wait")
		onDiskCmpWaitNeed    int64
	)
	demotePass1KeysToDisk := func(avoidKeys []Value) bool {
		var avoidPtr *Value
		if len(avoidKeys) > 0 {
			avoidPtr = &avoidKeys[0]
		}
		freed := false
		for i := range pass1Heap {
			p := &pass1Heap[i]
			if p.itemIdx < 0 || p.keysOnDisk || p.holders <= 0 {
				continue
			}
			if avoidPtr != nil && len(p.orderKeys) > 0 && &p.orderKeys[0] == avoidPtr {
				continue
			}
			c.releaseActiveMemHolders(p.keyMem, p.holders)
			pass1HeldBytes -= p.keyMem
			pass1Holders -= p.holders
			p.orderKeys = nil
			p.keyMem = 0
			p.holders = 0
			p.keysOnDisk = true
			freed = true
		}
		return freed
	}
	acquireOnDiskCmpMem := func(need int64, avoidKeys []Value, extraHolders int32, extraHeld int64, holdingMu bool, preReserved int64) (int64, error) {
		if need <= 0 || c.maxMem <= 0 || preReserved >= need {
			return 0, nil
		}
		remNeed := need - preReserved
		if holdingMu {
			if c.tryReserveActiveMemHeld(remNeed) {
				return remNeed, nil
			}
			if shedReaderBuf() && c.tryReserveActiveMemHeld(remNeed) {
				return remNeed, nil
			}
			if demotePass1KeysToDisk(avoidKeys) && c.tryReserveActiveMemHeld(remNeed) {
				return remNeed, nil
			}
			onDiskCmpWaitNeed = need
			return 0, errOnDiskCmpNeedWait
		}
		if acquireReplayMem(remNeed, pass1Holders+pass1CapHolders+extraHolders, pass1HeldBytes+pass1CapMem+extraHeld) {
			return remNeed, nil
		}
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return 0, err
			}
		}
		if demotePass1KeysToDisk(avoidKeys) &&
			acquireReplayMem(remNeed, pass1Holders+pass1CapHolders+extraHolders, pass1HeldBytes+pass1CapMem+extraHeld) {
			return remNeed, nil
		}
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return 0, err
			}
		}
		return 0, ErrMemoryLimitExceeded
	}
	streamCompareStringBytesToSlice := func(r *io.SectionReader, n int, sub byte, kind ValueKind, cutVal Value, ob compiledOrderBy) (int, error) {
		cutBytes := cutVal.Bytes
		if kind == KindBytes && c.cp.opts.NullSemantics == NullSemanticsMongo {
			if n != len(cutBytes) {
				cmp := -1
				if n > len(cutBytes) {
					cmp = 1
				}
				if ob.desc {
					cmp = -cmp
				}
				return cmp, nil
			}
			if int64(sub) != cutVal.I64 {
				cmp := -1
				if int64(sub) > cutVal.I64 {
					cmp = 1
				}
				if ob.desc {
					cmp = -cmp
				}
				return cmp, nil
			}
		}
		var buf [256]byte
		off := 0
		minLen := n
		if len(cutBytes) < minLen {
			minLen = len(cutBytes)
		}
		for off < minLen {
			if ctx != nil && (off&4095) == 0 {
				if err := ctx.Err(); err != nil {
					return 0, err
				}
			}
			want := minLen - off
			if want > len(buf) {
				want = len(buf)
			}
			if _, err := io.ReadFull(r, buf[:want]); err != nil {
				return 0, err
			}
			if rawCmp := bytes.Compare(buf[:want], cutBytes[off:off+want]); rawCmp != 0 {
				if ob.desc {
					return -rawCmp, nil
				}
				return rawCmp, nil
			}
			off += want
		}
		rawCmp := 0
		if n < len(cutBytes) {
			rawCmp = -1
		} else if n > len(cutBytes) {
			rawCmp = 1
		}
		if ob.desc {
			return -rawCmp, nil
		}
		return rawCmp, nil
	}
	streamCompareStringBytesStreams := func(ra *io.SectionReader, na int, subA byte, rb *io.SectionReader, nb int, subB byte, kind ValueKind, ob compiledOrderBy) (int, error) {
		if kind == KindBytes && c.cp.opts.NullSemantics == NullSemanticsMongo {
			if na != nb {
				cmp := -1
				if na > nb {
					cmp = 1
				}
				if ob.desc {
					cmp = -cmp
				}
				return cmp, nil
			}
			if subA != subB {
				cmp := -1
				if subA > subB {
					cmp = 1
				}
				if ob.desc {
					cmp = -cmp
				}
				return cmp, nil
			}
		}
		var bufA, bufB [256]byte
		off := 0
		minLen := na
		if nb < minLen {
			minLen = nb
		}
		for off < minLen {
			if ctx != nil && (off&4095) == 0 {
				if err := ctx.Err(); err != nil {
					return 0, err
				}
			}
			want := minLen - off
			if want > len(bufA) {
				want = len(bufA)
			}
			if _, err := io.ReadFull(ra, bufA[:want]); err != nil {
				return 0, err
			}
			if _, err := io.ReadFull(rb, bufB[:want]); err != nil {
				return 0, err
			}
			if rawCmp := bytes.Compare(bufA[:want], bufB[:want]); rawCmp != 0 {
				if ob.desc {
					return -rawCmp, nil
				}
				return rawCmp, nil
			}
			off += want
		}
		rawCmp := 0
		if na < nb {
			rawCmp = -1
		} else if na > nb {
			rawCmp = 1
		}
		if ob.desc {
			return -rawCmp, nil
		}
		return rawCmp, nil
	}
	compareOnDiskToKeys := func(a pass1Candidate, bKeys []Value, bPart int64, bEntry int, extraHolders int32, extraHeld int64, holdingMu bool, preReserved int64) (int, error) {
		sr := io.NewSectionReader(rf, a.keysOffset, a.keyEncodedBytes)
		var pos int64
		nCheck := int(a.nKeys)
		if len(bKeys) < nCheck {
			nCheck = len(bKeys)
		}
		if len(c.cp.orderBy) < nCheck {
			nCheck = len(c.cp.orderBy)
		}
		for ki := 0; ki < nCheck; ki++ {
			kEncLen, kMemBytes, err := readRadixTopKKeyHeader(sr)
			if err != nil {
				return 0, err
			}
			pos += 16
			nextPos := pos + kEncLen
			if kEncLen < 1 || nextPos > a.keyEncodedBytes {
				return 0, io.ErrUnexpectedEOF
			}
			kb, err := readOneByte(sr)
			if err != nil {
				return 0, err
			}
			kind := ValueKind(kb)
			ob := c.cp.orderBy[ki]
			var cmp int
			cutVal := bKeys[ki]
			if c.cp.opts.NullSemantics == NullSemanticsMongo {
				cutVal = mongoSortKey(cutVal, ob.desc)
			}
			var rankDecided bool
			if c.cp.opts.NullSemantics == NullSemanticsMongo && cutVal.Kind == KindArray && kind != KindArray {
				cmp = CompareForSort(Value{Kind: kind}, bKeys[ki], c.cp.opts.NullSemantics, ob.desc, ob.nullsLast)
				rankDecided = true
			} else {
				cmp, rankDecided = compareSpillKindsWithoutPayload(kind, cutVal.Kind, c.cp.opts.NullSemantics, ob.desc, ob.nullsLast)
			}
			if rankDecided {
				// Resolved purely from null placement and type rank without payload decode.
			} else if kind == KindString || kind == KindBytes {
				if cutVal.Kind != kind {
					cmp = CompareForSort(Value{Kind: kind}, bKeys[ki], c.cp.opts.NullSemantics, ob.desc, ob.nullsLast)
				} else {
					var sub byte
					hdrExtra := int64(5)
					if kind == KindBytes {
						sub, err = readOneByte(sr)
						if err != nil {
							return 0, err
						}
						hdrExtra = 6
					}
					var lb [4]byte
					if _, err := io.ReadFull(sr, lb[:]); err != nil {
						return 0, err
					}
					n := int(binary.LittleEndian.Uint32(lb[:]))
					if int64(n) > kEncLen-hdrExtra {
						return 0, io.ErrUnexpectedEOF
					}
					cmp, err = streamCompareStringBytesToSlice(sr, n, sub, kind, cutVal, ob)
					if err != nil {
						return 0, err
					}
				}
			} else {
				needMem := max(int64(0), kMemBytes-valueElemSize)
				reservedMem, resErr := acquireOnDiskCmpMem(needMem, bKeys, extraHolders, extraHeld, holdingMu, preReserved)
				if resErr != nil {
					return 0, resErr
				}
				decB := spillDecodeBudget{remEnc: kEncLen - 1, remMem: needMem}
				kv, err := decodeRadixSpillValueAfterKindBounded(sr, kind, &decB)
				if err != nil {
					if reservedMem > 0 {
						c.releaseActiveMemHolder(reservedMem)
					}
					return 0, err
				}
				cmp = CompareForSort(kv, bKeys[ki], c.cp.opts.NullSemantics, ob.desc, ob.nullsLast)
				if reservedMem > 0 {
					c.releaseActiveMemHolder(reservedMem)
				}
			}
			if cmp != 0 {
				return cmp, nil
			}
			if _, err := sr.Seek(nextPos, io.SeekStart); err != nil {
				return 0, err
			}
			pos = nextPos
		}
		if a.partSeq != bPart {
			if a.partSeq < bPart {
				return -1, nil
			}
			return 1, nil
		}
		if a.entryIdx != bEntry {
			if a.entryIdx < bEntry {
				return -1, nil
			}
			return 1, nil
		}
		return 0, nil
	}
	compareOnDiskToOnDisk := func(a, b pass1Candidate, extraHolders int32, extraHeld int64) (int, error) {
		srA := io.NewSectionReader(rf, a.keysOffset, a.keyEncodedBytes)
		srB := io.NewSectionReader(rf, b.keysOffset, b.keyEncodedBytes)
		var posA, posB int64
		nCheck := int(a.nKeys)
		if int(b.nKeys) < nCheck {
			nCheck = int(b.nKeys)
		}
		if len(c.cp.orderBy) < nCheck {
			nCheck = len(c.cp.orderBy)
		}
		for ki := 0; ki < nCheck; ki++ {
			kEncA, kMemA, err := readRadixTopKKeyHeader(srA)
			if err != nil {
				return 0, err
			}
			kEncB, kMemB, err := readRadixTopKKeyHeader(srB)
			if err != nil {
				return 0, err
			}
			posA += 16
			posB += 16
			nextA := posA + kEncA
			nextB := posB + kEncB
			if kEncA < 1 || nextA > a.keyEncodedBytes || kEncB < 1 || nextB > b.keyEncodedBytes {
				return 0, io.ErrUnexpectedEOF
			}
			kbA, err := readOneByte(srA)
			if err != nil {
				return 0, err
			}
			kbB, err := readOneByte(srB)
			if err != nil {
				return 0, err
			}
			kindA, kindB := ValueKind(kbA), ValueKind(kbB)
			ob := c.cp.orderBy[ki]
			var cmp int
			if rankCmp, decided := compareSpillKindsWithoutPayload(kindA, kindB, c.cp.opts.NullSemantics, ob.desc, ob.nullsLast); decided {
				cmp = rankCmp
			} else if (kindA == KindString || kindA == KindBytes) && kindA == kindB {
				var subA, subB byte
				hdrExtra := int64(5)
				if kindA == KindBytes {
					if subA, err = readOneByte(srA); err != nil {
						return 0, err
					}
					if subB, err = readOneByte(srB); err != nil {
						return 0, err
					}
					hdrExtra = 6
				}
				var lbA, lbB [4]byte
				if _, err := io.ReadFull(srA, lbA[:]); err != nil {
					return 0, err
				}
				if _, err := io.ReadFull(srB, lbB[:]); err != nil {
					return 0, err
				}
				nA := int(binary.LittleEndian.Uint32(lbA[:]))
				nB := int(binary.LittleEndian.Uint32(lbB[:]))
				if int64(nA) > kEncA-hdrExtra || int64(nB) > kEncB-hdrExtra {
					return 0, io.ErrUnexpectedEOF
				}
				cmp, err = streamCompareStringBytesStreams(srA, nA, subA, srB, nB, subB, kindA, ob)
				if err != nil {
					return 0, err
				}
			} else if (kindA == KindString || kindA == KindBytes) && (kindB == KindString || kindB == KindBytes) {
				cmp = CompareForSort(Value{Kind: kindA}, Value{Kind: kindB}, c.cp.opts.NullSemantics, ob.desc, ob.nullsLast)
			} else if (kindA == KindString || kindA == KindBytes) && kindB != KindArray {
				cmp = CompareForSort(Value{Kind: kindA}, Value{Kind: kindB}, c.cp.opts.NullSemantics, ob.desc, ob.nullsLast)
			} else if (kindB == KindString || kindB == KindBytes) && kindA != KindArray {
				cmp = CompareForSort(Value{Kind: kindA}, Value{Kind: kindB}, c.cp.opts.NullSemantics, ob.desc, ob.nullsLast)
			} else {
				needA := max(int64(0), kMemA-valueElemSize)
				needB := max(int64(0), kMemB-valueElemSize)
				reservedMem, resErr := acquireOnDiskCmpMem(needA+needB, nil, extraHolders, extraHeld, false, 0)
				if resErr != nil {
					return 0, resErr
				}
				decA := spillDecodeBudget{remEnc: kEncA - 1, remMem: needA}
				vA, err := decodeRadixSpillValueAfterKindBounded(srA, kindA, &decA)
				if err != nil {
					if reservedMem > 0 {
						c.releaseActiveMemHolder(reservedMem)
					}
					return 0, err
				}
				decB := spillDecodeBudget{remEnc: kEncB - 1, remMem: needB}
				vB, err := decodeRadixSpillValueAfterKindBounded(srB, kindB, &decB)
				if err != nil {
					if reservedMem > 0 {
						c.releaseActiveMemHolder(reservedMem)
					}
					return 0, err
				}
				cmp = CompareForSort(vA, vB, c.cp.opts.NullSemantics, ob.desc, ob.nullsLast)
				if reservedMem > 0 {
					c.releaseActiveMemHolder(reservedMem)
				}
			}
			if cmp != 0 {
				return cmp, nil
			}
			if _, err := srA.Seek(nextA, io.SeekStart); err != nil {
				return 0, err
			}
			if _, err := srB.Seek(nextB, io.SeekStart); err != nil {
				return 0, err
			}
			posA = nextA
			posB = nextB
		}
		if a.partSeq != b.partSeq {
			if a.partSeq < b.partSeq {
				return -1, nil
			}
			return 1, nil
		}
		if a.entryIdx != b.entryIdx {
			if a.entryIdx < b.entryIdx {
				return -1, nil
			}
			return 1, nil
		}
		return 0, nil
	}
	comparePass1CandExtra := func(a, b pass1Candidate, extraHolders int32, extraHeld int64) int {
		if !a.keysOnDisk && !b.keysOnDisk {
			return c.compareTopK(a.orderKeys, a.partSeq, a.entryIdx, b.orderKeys, b.partSeq, b.entryIdx)
		}
		var (
			cmp int
			err error
		)
		switch {
		case a.keysOnDisk && !b.keysOnDisk:
			cmp, err = compareOnDiskToKeys(a, b.orderKeys, b.partSeq, b.entryIdx, extraHolders, extraHeld, false, 0)
		case !a.keysOnDisk && b.keysOnDisk:
			cmp, err = compareOnDiskToKeys(b, a.orderKeys, a.partSeq, a.entryIdx, extraHolders, extraHeld, false, 0)
			cmp = -cmp
		default:
			cmp, err = compareOnDiskToOnDisk(a, b, extraHolders, extraHeld)
		}
		if err != nil && pass1CmpErr == nil {
			pass1CmpErr = err
		}
		return cmp
	}
	comparePass1Cand := func(a, b pass1Candidate) int {
		return comparePass1CandExtra(a, b, 0, 0)
	}
	pass1Worse := func(i, j int) bool {
		return comparePass1Cand(pass1Heap[i], pass1Heap[j]) > 0
	}
	pass1Push := func(cand pass1Candidate) {
		pass1Heap = append(pass1Heap, cand)
		pass1HeldBytes += cand.keyMem
		pass1Holders += cand.holders
		i := len(pass1Heap) - 1
		for i > 0 {
			p := (i - 1) / 2
			if !pass1Worse(i, p) {
				break
			}
			pass1Heap[i], pass1Heap[p] = pass1Heap[p], pass1Heap[i]
			i = p
		}
	}
	pass1ReplaceRoot := func(cand pass1Candidate) {
		evicted := pass1Heap[0]
		pass1Heap[0] = cand
		pass1HeldBytes += cand.keyMem - evicted.keyMem
		pass1Holders += cand.holders - evicted.holders
		if evicted.keyPin != nil {
			c.unpinTopKKey(evicted.keyPin)
		}
		if evicted.holders > 0 {
			c.releaseActiveMemHolders(evicted.keyMem, evicted.holders)
		}
		hn := len(pass1Heap)
		i := 0
		for {
			l := 2*i + 1
			if l >= hn {
				break
			}
			best := l
			if r := l + 1; r < hn && pass1Worse(r, l) {
				best = r
			}
			if !pass1Worse(best, i) {
				break
			}
			pass1Heap[i], pass1Heap[best] = pass1Heap[best], pass1Heap[i]
			i = best
		}
	}

	// Incremental budgeted key decoder shared by Pass 1 and Pass 2:
	// reserves slice backing lazily (always starting on an 8-slot stack array
	// regardless of hdr.nKeys and only growing a heap slice once >8 keys survive
	// leading cutoff checks), stream-compares variable-width string/bytes keys
	// against the cutoff in bounded stack chunks BEFORE reserving payload bytes,
	// and skips remaining key+row bytes as soon as any leading key loses.
	decodeKeysIncremental := func(
		hdr radixTopKItemHeader,
		hasCutoff bool,
		cutKeys []Value,
		cutPart int64,
		cutEntry int,
		extraBaseHolders int32,
		extraBaseHeld int64,
		allowOnDiskFallback bool,
		preCredit int64,
	) (keys []Value, keyHeld int64, keyHolders int32, creditUsed int64, lost bool, keysOnDisk bool, err error) {
		remKeyBytes := hdr.keyEncodedBytes
		var keyStack [8]Value
		useStack := true
		var sliceFromCredit, sliceFromAcquire int64
		if hdr.nKeys > 0 {
			keys = keyStack[:0]
		}
		availCredit := preCredit
		acquireKeyBytes := func(need int64) (fromCredit, fromAcquire int64, ok bool) {
			if need <= 0 {
				return 0, 0, true
			}
			if availCredit > 0 {
				use := need
				if use > availCredit {
					use = availCredit
				}
				rem := need - use
				if rem > 0 {
					if !acquireReplayMem(rem, extraBaseHolders+keyHolders, extraBaseHeld+keyHeld) {
						return 0, 0, false
					}
				}
				availCredit -= use
				creditUsed += use
				return use, rem, true
			}
			if !acquireReplayMem(need, extraBaseHolders+keyHolders, extraBaseHeld+keyHeld) {
				return 0, 0, false
			}
			return 0, need, true
		}
		ensureKeySlot := func() error {
			if len(keys) < cap(keys) {
				return nil
			}
			nextCap := cap(keys) * 2
			if nextCap < 16 {
				nextCap = 16
			}
			if uint32(nextCap) > hdr.nKeys {
				nextCap = int(hdr.nKeys)
			}
			if nextCap < len(keys)+1 {
				nextCap = len(keys) + 1
			}
			newSliceMem := int64(nextCap) * valueElemSize
			fromCred, fromAcq, ok := acquireKeyBytes(newSliceMem)
			if !ok {
				if cErr := ctx.Err(); cErr != nil {
					return cErr
				}
				return ErrMemoryLimitExceeded
			}
			next := make([]Value, len(keys), nextCap)
			copy(next, keys)
			keys = next
			if useStack {
				useStack = false
				sliceFromCredit = fromCred
				sliceFromAcquire = fromAcq
				if fromAcq > 0 {
					keyHeld += fromAcq
					keyHolders++
				}
			} else {
				oldCred, oldAcq := sliceFromCredit, sliceFromAcquire
				sliceFromCredit = fromCred
				sliceFromAcquire = fromAcq
				if fromAcq > 0 {
					keyHeld += fromAcq
					keyHolders++
				}
				if oldAcq > 0 {
					keyHeld -= oldAcq
					keyHolders--
					c.releaseActiveMemHolder(oldAcq)
				}
				if oldCred > 0 {
					creditUsed -= oldCred
					availCredit += oldCred
				}
			}
			return nil
		}
		releaseKeyMem := func() {
			if keyHolders > 0 {
				c.releaseActiveMemHolders(keyHeld, keyHolders)
				keyHeld = 0
				keyHolders = 0
			}
			creditUsed = 0
			availCredit = preCredit
			sliceFromCredit = 0
			sliceFromAcquire = 0
			keys = nil
		}
		cmpState := 0
		cmpUndecided := false
		for ki := uint32(0); ki < hdr.nKeys; ki++ {
			kEncLen, kMemBytes, khErr := readRadixTopKKeyHeader(reader)
			if khErr != nil {
				releaseKeyMem()
				return nil, 0, 0, 0, false, false, khErr
			}
			remKeyBytes -= 16
			if kEncLen < 1 || kEncLen > remKeyBytes {
				releaseKeyMem()
				return nil, 0, 0, 0, false, false, io.ErrUnexpectedEOF
			}
			// Charge only payload bytes per key; slice element slots are
			// reserved lazily when growing past the 8-slot stack buffer or on clone.
			kPayloadMem := kMemBytes - valueElemSize
			if kPayloadMem < 0 {
				kPayloadMem = 0
			}
			kindByte, kErr := readOneByte(reader)
			if kErr != nil {
				releaseKeyMem()
				return nil, 0, 0, 0, false, false, kErr
			}
			remKeyBytes--
			keyRemEnc := kEncLen - 1
			kind := ValueKind(kindByte)
			var kv Value
			compared := false
			if hasCutoff && cmpState == 0 && !cmpUndecided && int(ki) < len(c.cp.orderBy) && int(ki) < len(cutKeys) {
				ob := c.cp.orderBy[ki]
				cutVal := cutKeys[ki]
				if c.cp.opts.NullSemantics == NullSemanticsMongo {
					cutVal = mongoSortKey(cutVal, ob.desc)
				}
				var (
					rankCmp int
					decided bool
				)
				if c.cp.opts.NullSemantics == NullSemanticsMongo && cutVal.Kind == KindArray && kind != KindArray {
					rankCmp = CompareForSort(Value{Kind: kind}, cutKeys[ki], c.cp.opts.NullSemantics, ob.desc, ob.nullsLast)
					decided = true
				} else {
					rankCmp, decided = compareSpillKindsWithoutPayload(kind, cutVal.Kind, c.cp.opts.NullSemantics, ob.desc, ob.nullsLast)
				}
				if decided {
					compared = true
					if rankCmp > 0 {
						lost = true
						break
					}
					if rankCmp < 0 {
						cmpState = -1
					}
				} else if kind == KindString || kind == KindBytes {
					var sub byte
					if kind == KindBytes {
						if keyRemEnc < 1 {
							releaseKeyMem()
							return nil, 0, 0, 0, false, false, io.ErrUnexpectedEOF
						}
						var sErr error
						sub, sErr = readOneByte(reader)
						if sErr != nil {
							releaseKeyMem()
							return nil, 0, 0, 0, false, false, sErr
						}
						remKeyBytes--
						keyRemEnc--
					}
					if keyRemEnc < 4 {
						releaseKeyMem()
						return nil, 0, 0, 0, false, false, io.ErrUnexpectedEOF
					}
					var lenBuf [4]byte
					if _, lErr := io.ReadFull(reader, lenBuf[:]); lErr != nil {
						releaseKeyMem()
						return nil, 0, 0, 0, false, false, lErr
					}
					remKeyBytes -= 4
					keyRemEnc -= 4
					n := int(binary.LittleEndian.Uint32(lenBuf[:]))
					if int64(n) > keyRemEnc || int64(n) > kPayloadMem {
						releaseKeyMem()
						return nil, 0, 0, 0, false, false, io.ErrUnexpectedEOF
					}
					cutBytes := cutVal.Bytes
					strDecided := false
					sortCmp := 0
					if kind == KindBytes && c.cp.opts.NullSemantics == NullSemanticsMongo {
						if n != len(cutBytes) {
							if n < len(cutBytes) {
								sortCmp = -1
							} else {
								sortCmp = 1
							}
							if ob.desc {
								sortCmp = -sortCmp
							}
							strDecided = true
						} else if int64(sub) != cutVal.I64 {
							if int64(sub) < cutVal.I64 {
								sortCmp = -1
							} else {
								sortCmp = 1
							}
							if ob.desc {
								sortCmp = -sortCmp
							}
							strDecided = true
						}
					}
					var cmpBuf [256]byte
					off := 0
					chunkLen := 0
					if !strDecided {
						minLen := n
						if len(cutBytes) < minLen {
							minLen = len(cutBytes)
						}
						for off < minLen {
							if ctx != nil && (off&4095) == 0 {
								if cErr := ctx.Err(); cErr != nil {
									releaseKeyMem()
									return nil, 0, 0, 0, false, false, cErr
								}
							}
							want := minLen - off
							if want > len(cmpBuf) {
								want = len(cmpBuf)
							}
							if _, rErr := io.ReadFull(reader, cmpBuf[:want]); rErr != nil {
								releaseKeyMem()
								return nil, 0, 0, 0, false, false, rErr
							}
							remKeyBytes -= int64(want)
							keyRemEnc -= int64(want)
							if rawCmp := bytes.Compare(cmpBuf[:want], cutBytes[off:off+want]); rawCmp != 0 {
								sortCmp = rawCmp
								if ob.desc {
									sortCmp = -sortCmp
								}
								chunkLen = want
								strDecided = true
								break
							}
							off += want
						}
						if !strDecided {
							if n < len(cutBytes) {
								sortCmp = -1
							} else if n > len(cutBytes) {
								sortCmp = 1
							}
							if ob.desc {
								sortCmp = -sortCmp
							}
						}
					}
					compared = true
					if sortCmp > 0 {
						lost = true
						break
					}
					if sortCmp < 0 {
						cmpState = -1
					}
					// If we already switched to keysOnDisk mode or cannot reserve
					// kPayloadMem in Pass 1, skip the unread tail of this key and
					// continue evaluating remaining keys/tie-breakers before deciding!
					var fromAcq int64
					var resOK bool
					if !keysOnDisk {
						_, fromAcq, resOK = acquireKeyBytes(kPayloadMem)
					}
					if keysOnDisk || !resOK {
						if !keysOnDisk {
							if cErr := ctx.Err(); cErr != nil {
								releaseKeyMem()
								return nil, 0, 0, 0, false, false, cErr
							}
							if !allowOnDiskFallback {
								releaseKeyMem()
								return nil, 0, 0, 0, false, false, ErrMemoryLimitExceeded
							}
							releaseKeyMem()
							keysOnDisk = true
						}
						if keyRemEnc > 0 {
							if skipErr := skipSpillBytesCtx(keyRemEnc); skipErr != nil {
								return nil, 0, 0, 0, false, false, skipErr
							}
							remKeyBytes -= keyRemEnc
						}
						continue
					}
					if fromAcq > 0 {
						keyHeld += fromAcq
						keyHolders++
					}
					data := make([]byte, n)
					if off > 0 {
						copy(data[:off], cutBytes[:off])
					}
					if chunkLen > 0 {
						copy(data[off:off+chunkLen], cmpBuf[:chunkLen])
						off += chunkLen
					}
					if off < n {
						if _, rErr := io.ReadFull(reader, data[off:]); rErr != nil {
							releaseKeyMem()
							return nil, 0, 0, 0, false, false, rErr
						}
						remKeyBytes -= int64(n - off)
					}
					if kind == KindBytes {
						kv = BytesWithSubtypeValue(data, sub)
					} else {
						kv = Value{Kind: KindString, Bytes: data}
					}
					if err := ensureKeySlot(); err != nil {
						if errors.Is(err, ErrMemoryLimitExceeded) && allowOnDiskFallback {
							releaseKeyMem()
							keysOnDisk = true
							continue
						}
						releaseKeyMem()
						return nil, 0, 0, 0, false, false, err
					}
					keys = append(keys, kv)
					continue
				}
			}
			if keysOnDisk && (!hasCutoff || cmpState != 0 || cmpUndecided || compared || int(ki) >= len(c.cp.orderBy) || int(ki) >= len(cutKeys)) {
				if keyRemEnc > 0 {
					if skipErr := skipSpillBytesCtx(keyRemEnc); skipErr != nil {
						return nil, 0, 0, 0, false, false, skipErr
					}
					remKeyBytes -= keyRemEnc
				}
				continue
			}
			if kPayloadMem > 0 {
				_, fromAcq, resOK := acquireKeyBytes(kPayloadMem)
				if !resOK {
					if cErr := ctx.Err(); cErr != nil {
						releaseKeyMem()
						return nil, 0, 0, 0, false, false, cErr
					}
					if !allowOnDiskFallback {
						releaseKeyMem()
						return nil, 0, 0, 0, false, false, ErrMemoryLimitExceeded
					}
					releaseKeyMem()
					keysOnDisk = true
					if !compared && hasCutoff && cmpState == 0 {
						cmpUndecided = true
					}
					if keyRemEnc > 0 {
						if skipErr := skipSpillBytesCtx(keyRemEnc); skipErr != nil {
							return nil, 0, 0, 0, false, false, skipErr
						}
						remKeyBytes -= keyRemEnc
					}
					continue
				}
				if fromAcq > 0 {
					keyHeld += fromAcq
					keyHolders++
				}
			}
			decBudget := spillDecodeBudget{remEnc: keyRemEnc, remMem: kPayloadMem}
			var kvErr error
			kv, kvErr = decodeRadixSpillValueAfterKindBounded(reader, kind, &decBudget)
			if kvErr != nil {
				releaseKeyMem()
				return nil, 0, 0, 0, false, false, kvErr
			}
			remKeyBytes -= keyRemEnc - decBudget.remEnc
			if decBudget.remEnc > 0 {
				if skipErr := skipSpillBytesCtx(decBudget.remEnc); skipErr != nil {
					releaseKeyMem()
					return nil, 0, 0, 0, false, false, skipErr
				}
				remKeyBytes -= decBudget.remEnc
			}
			if !compared && hasCutoff && cmpState == 0 && !cmpUndecided && int(ki) < len(c.cp.orderBy) && int(ki) < len(cutKeys) {
				ob := c.cp.orderBy[ki]
				cmp := CompareForSort(kv, cutKeys[ki], c.cp.opts.NullSemantics, ob.desc, ob.nullsLast)
				if cmp > 0 {
					lost = true
					break
				}
				if cmp < 0 {
					cmpState = -1
				}
			}
			if keysOnDisk {
				if kPayloadMem > 0 {
					releaseKeyMem()
				}
				continue
			}
			if err := ensureKeySlot(); err != nil {
				if errors.Is(err, ErrMemoryLimitExceeded) && allowOnDiskFallback {
					releaseKeyMem()
					keysOnDisk = true
					continue
				}
				releaseKeyMem()
				return nil, 0, 0, 0, false, false, err
			}
			keys = append(keys, kv)
		}
		if !lost && hasCutoff && cmpState == 0 && !cmpUndecided {
			if hdr.partSeq > cutPart || (hdr.partSeq == cutPart && hdr.entryIdx >= cutEntry) {
				lost = true
			}
		}
		if lost || c.keep <= 0 {
			releaseKeyMem()
			if skipBytes := remKeyBytes + hdr.rowEncodedBytes; skipBytes > 0 {
				if skipErr := skipSpillBytesCtx(skipBytes); skipErr != nil {
					return nil, 0, 0, 0, true, false, skipErr
				}
			}
			return nil, 0, 0, 0, true, false, nil
		}
		if keysOnDisk {
			releaseKeyMem()
			return nil, 0, 0, 0, false, true, nil
		}
		if useStack && len(keys) > 0 {
			sliceMem := int64(len(keys)) * valueElemSize
			_, fromAcq, resOK := acquireKeyBytes(sliceMem)
			if !resOK {
				releaseKeyMem()
				if cErr := ctx.Err(); cErr != nil {
					return nil, 0, 0, 0, false, false, cErr
				}
				if allowOnDiskFallback {
					return nil, 0, 0, 0, false, true, nil
				}
				return nil, 0, 0, 0, false, false, ErrMemoryLimitExceeded
			}
			if fromAcq > 0 {
				keyHeld += fromAcq
				keyHolders++
			}
			owned := make([]Value, len(keys))
			copy(owned, keys)
			keys = owned
		}
		return keys, keyHeld, keyHolders, creditUsed, false, false, nil
	}

	// Lazily seed pass1Heap with pinned references to existing global heap
	// candidates only once a spilled candidate actually survives the live
	// global cutoff, and fall back to bounded unseeded spill selection if the
	// O(K) global snapshot metadata does not fit in the remaining budget.
	pass1Seeded := false
	seedPass1FromGlobal := func(extraHolders int32, extraHeld int64) error {
		if pass1Seeded || c.keep <= 0 {
			return nil
		}
		pass1Seeded = true
		c.mu.Lock()
		nGlobal := len(c.topKHeap)
		if nGlobal > c.keep {
			nGlobal = c.keep
		}
		c.mu.Unlock()
		if nGlobal == 0 {
			return nil
		}
		ok, err := tryEnsurePass1HeapCap(nGlobal, extraHolders, extraHeld, false)
		if err != nil {
			return err
		}
		if !ok {
			// Bounded-memory fallback: keep pass1Heap unseeded so a small set of
			// spilled replacements only reserves slots for surviving spill items
			// while snapshotCutoff continues to filter against live c.topKHeap[0].
			return nil
		}
		pinFailed := false
		c.mu.Lock()
		for i := 0; i < len(c.topKHeap) && len(pass1Heap) < cap(pass1Heap); i++ {
			gr := &c.topKHeap[i]
			pin, ok := c.tryPinTopKItemLocked(i)
			if !ok {
				pinFailed = true
				break
			}
			pass1Push(pass1Candidate{
				itemIdx:   -1,
				partSeq:   gr.partSeq,
				entryIdx:  gr.entryIdx,
				orderKeys: gr.orderKeys,
				keyPin:    pin,
			})
		}
		c.mu.Unlock()
		if pinFailed {
			releasePass1()
		}
		return nil
	}

	snapshotCutoff := func(includePass1 bool) (hasCutoff bool, keys []Value, partSeq int64, entryIdx int, pin *radixTopKKeyPin) {
		if includePass1 && len(pass1Heap) >= c.keep && c.keep > 0 && !pass1Heap[0].keysOnDisk {
			r := pass1Heap[0]
			hasCutoff, keys, partSeq, entryIdx = true, r.orderKeys, r.partSeq, r.entryIdx
		}
		for attempt := 0; attempt < 2; attempt++ {
			needShed := false
			c.mu.Lock()
			if len(c.topKHeap) >= c.keep && c.keep > 0 {
				gr := &c.topKHeap[0]
				if !hasCutoff || c.compareTopK(gr.orderKeys, gr.partSeq, gr.entryIdx, keys, partSeq, entryIdx) < 0 {
					if p, ok := c.tryPinTopKItemLocked(0); ok {
						pin = p
						hasCutoff, keys, partSeq, entryIdx = true, gr.orderKeys, gr.partSeq, gr.entryIdx
					} else if attempt == 0 {
						needShed = true
					}
				}
			}
			c.mu.Unlock()
			if !needShed || !shedReaderBuf() {
				break
			}
		}
		return hasCutoff, keys, partSeq, entryIdx, pin
	}

	// Exact bounded-memory eviction helper for Pass 1: when c.topKHeap fills
	// the shared budget so pass1Heap cannot even reserve another slot, prove
	// and reclaim c.topKHeap[0] under c.mu whenever at least
	// needBetter = c.keep - (len(c.topKHeap) - 1) distinct spilled candidates
	// across {cand} U {p in pass1Heap : p.itemIdx >= 0} strictly beat it.
	reclaimProvenGlobalLoserForPass1 := func(cand pass1Candidate) (bool, error) {
		if c.keep <= 0 {
			return false, nil
		}
		var (
			preRes        int64
			preResHolders int32
		)
		releasePreRes := func() {
			if preResHolders > 0 {
				c.releaseActiveMemHolders(preRes, preResHolders)
				preRes = 0
				preResHolders = 0
			}
		}
		defer releasePreRes()
		for {
			var (
				needWait bool
				cmpErr   error
				evicted  bool
			)
			c.mu.Lock()
			if len(c.topKHeap) == 0 {
				c.mu.Unlock()
				return false, nil
			}
			needBetter := c.keep - (len(c.topKHeap) - 1)
			if needBetter <= 0 {
				c.mu.Unlock()
				return false, nil
			}
			gr := &c.topKHeap[0]
			betterCount := 0
			checkCand := func(p pass1Candidate) bool {
				if !p.keysOnDisk {
					if c.compareTopK(p.orderKeys, p.partSeq, p.entryIdx, gr.orderKeys, gr.partSeq, gr.entryIdx) < 0 {
						betterCount++
					}
					return true
				}
				cmp, err := compareOnDiskToKeys(
					p, gr.orderKeys, gr.partSeq, gr.entryIdx,
					pass1Holders+pass1CapHolders+cand.holders+preResHolders,
					pass1HeldBytes+pass1CapMem+cand.keyMem+preRes,
					true, preRes,
				)
				if errors.Is(err, errOnDiskCmpNeedWait) {
					needWait = true
					return false
				}
				if err != nil {
					cmpErr = err
					return false
				}
				if cmp < 0 {
					betterCount++
				}
				return true
			}
			if checkCand(cand) && betterCount < needBetter {
				for i := range pass1Heap {
					if pass1Heap[i].itemIdx < 0 {
						continue
					}
					if !checkCand(pass1Heap[i]) {
						break
					}
					if betterCount >= needBetter {
						break
					}
				}
			}
			if !needWait && cmpErr == nil && betterCount >= needBetter {
				_ = c.popTopKRootForReplayLocked(0)
				evicted = true
			}
			c.mu.Unlock()
			if evicted {
				return true, nil
			}
			if cmpErr != nil {
				return false, cmpErr
			}
			if !needWait {
				return false, nil
			}
			want := onDiskCmpWaitNeed
			releasePreRes()
			if !acquireReplayMem(want, pass1Holders+pass1CapHolders+cand.holders, pass1HeldBytes+pass1CapMem+cand.keyMem) {
				if cErr := ctx.Err(); cErr != nil {
					return false, cErr
				}
				if demotePass1KeysToDisk(nil) && acquireReplayMem(want, pass1Holders+pass1CapHolders+cand.holders, pass1HeldBytes+pass1CapMem+cand.keyMem) {
					preRes = want
					preResHolders = 1
					continue
				}
				return false, nil
			}
			preRes = want
			preResHolders = 1
		}
	}

	var filePos int64
	for itemIdx := 0; ; itemIdx++ {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		hdr, hdrErr := readRadixTopKItemHeader(reader)
		if errors.Is(hdrErr, io.EOF) {
			if ctx != nil {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			break
		}
		if hdrErr != nil {
			return hdrErr
		}
		keysOffset := filePos + 60
		filePos = keysOffset + hdr.keyEncodedBytes + hdr.rowEncodedBytes
		hasCutoff, cutKeys, cutPart, cutEntry, cutPin := snapshotCutoff(true)
		candKeys, candKeyHeld, candHolders, _, lost, candOnDisk, decErr := decodeKeysIncremental(
			hdr, hasCutoff, cutKeys, cutPart, cutEntry,
			pass1Holders+pass1CapHolders,
			pass1HeldBytes+pass1CapMem,
			true,
			0,
		)
		c.unpinTopKKey(cutPin)
		if decErr != nil {
			return decErr
		}
		if lost {
			continue
		}
		// Skip the row payload during Pass 1; only final Pass 1 winners will
		// decode their row payloads in Pass 2.
		if hdr.rowEncodedBytes > 0 {
			if skipErr := skipSpillBytesCtx(hdr.rowEncodedBytes); skipErr != nil {
				if candHolders > 0 {
					c.releaseActiveMemHolders(candKeyHeld, candHolders)
				}
				return skipErr
			}
		}
		cand := pass1Candidate{
			itemIdx:         itemIdx,
			partSeq:         hdr.partSeq,
			entryIdx:        hdr.entryIdx,
			orderKeys:       candKeys,
			keyMem:          candKeyHeld,
			holders:         candHolders,
			keysOffset:      keysOffset,
			keyEncodedBytes: hdr.keyEncodedBytes,
			nKeys:           hdr.nKeys,
			keysOnDisk:      candOnDisk,
		}
		if !pass1Seeded {
			if err := seedPass1FromGlobal(cand.holders, cand.keyMem); err != nil {
				if cand.holders > 0 {
					c.releaseActiveMemHolders(cand.keyMem, cand.holders)
				}
				return err
			}
		}
		if len(pass1Heap) < c.keep {
			if err := ensurePass1HeapCap(len(pass1Heap)+1, cand.holders, cand.keyMem); err != nil {
				if errors.Is(err, ErrMemoryLimitExceeded) && !cand.keysOnDisk && cand.holders > 0 {
					c.releaseActiveMemHolders(cand.keyMem, cand.holders)
					cand.orderKeys = nil
					cand.keyMem = 0
					cand.holders = 0
					cand.keysOnDisk = true
					err = ensurePass1HeapCap(len(pass1Heap)+1, 0, 0)
				}
				if errors.Is(err, ErrMemoryLimitExceeded) && demotePass1KeysToDisk(nil) {
					err = ensurePass1HeapCap(len(pass1Heap)+1, cand.holders, cand.keyMem)
				}
				for errors.Is(err, ErrMemoryLimitExceeded) {
					evicted, evErr := reclaimProvenGlobalLoserForPass1(cand)
					if evErr != nil {
						err = evErr
						break
					}
					if !evicted {
						break
					}
					err = ensurePass1HeapCap(len(pass1Heap)+1, cand.holders, cand.keyMem)
				}
				if err != nil {
					if cand.holders > 0 {
						c.releaseActiveMemHolders(cand.keyMem, cand.holders)
					}
					return err
				}
			}
			pass1Push(cand)
		} else if comparePass1CandExtra(cand, pass1Heap[0], cand.holders, cand.keyMem) < 0 {
			pass1ReplaceRoot(cand)
		} else if cand.holders > 0 {
			c.releaseActiveMemHolders(cand.keyMem, cand.holders)
		}
		if pass1CmpErr != nil {
			return pass1CmpErr
		}
	}

	// Keep ONLY spill candidates (itemIdx >= 0) first, releasing any seeded
	// global pins immediately, then merge against the live global heap in
	// best-first order with zero extra memory so Pass 2 never materializes a
	// provisional wide row that loses to a better spill or global candidate.
	nSpill := 0
	for i := range pass1Heap {
		if pass1Heap[i].keyPin != nil {
			c.unpinTopKKey(pass1Heap[i].keyPin)
			pass1Heap[i].keyPin = nil
		}
		if pass1Heap[i].itemIdx >= 0 {
			if nSpill != i {
				pass1Heap[nSpill] = pass1Heap[i]
			}
			nSpill++
		}
	}
	for i := nSpill; i < len(pass1Heap); i++ {
		pass1Heap[i] = pass1Candidate{}
	}
	pass1Heap = pass1Heap[:nSpill]
	if nSpill == 0 {
		releasePass1()
		return nil
	}
	if nSpill > 1 {
		sort.Slice(pass1Heap, func(i, j int) bool {
			return comparePass1Cand(pass1Heap[i], pass1Heap[j]) < 0
		})
		if pass1CmpErr != nil {
			return pass1CmpErr
		}
	}
	// Exact merged Top-K cutoff against live c.topKHeap: pass1Heap[mid] belongs
	// in the merged top c.keep iff mid + betterGlobal(pass1Heap[mid]) < c.keep.
	keepSpill := nSpill
	if c.keep > 0 {
		var (
			preReserved        int64
			preReservedHolders int32
		)
		releasePreReserved := func() {
			if preReservedHolders > 0 {
				c.releaseActiveMemHolders(preReserved, preReservedHolders)
				preReserved = 0
				preReservedHolders = 0
			}
		}
		defer releasePreReserved()
		lo, hi := 0, nSpill
		for lo < hi {
			mid := lo + (hi-lo)/2
			cand := pass1Heap[mid]
			var betterGlobal int
			for {
				betterGlobal = 0
				needWait := false
				c.mu.Lock()
				for gi := range c.topKHeap {
					gr := &c.topKHeap[gi]
					var gBetter bool
					if !cand.keysOnDisk {
						gBetter = c.compareTopK(gr.orderKeys, gr.partSeq, gr.entryIdx, cand.orderKeys, cand.partSeq, cand.entryIdx) < 0
					} else {
						cmp, err := compareOnDiskToKeys(cand, gr.orderKeys, gr.partSeq, gr.entryIdx, preReservedHolders, preReserved, true, preReserved)
						if errors.Is(err, errOnDiskCmpNeedWait) {
							needWait = true
							break
						}
						if err != nil && pass1CmpErr == nil {
							pass1CmpErr = err
							break
						}
						gBetter = cmp > 0
					}
					if gBetter {
						betterGlobal++
						if mid+betterGlobal >= c.keep {
							break
						}
					}
				}
				c.mu.Unlock()
				if !needWait {
					break
				}
				want := onDiskCmpWaitNeed
				releasePreReserved()
				if !acquireReplayMem(want, pass1Holders+pass1CapHolders, pass1HeldBytes+pass1CapMem) {
					if cErr := ctx.Err(); cErr != nil {
						return cErr
					}
					if demotePass1KeysToDisk(nil) && acquireReplayMem(want, pass1Holders+pass1CapHolders, pass1HeldBytes+pass1CapMem) {
						preReserved = want
						preReservedHolders = 1
						continue
					}
					if cErr := ctx.Err(); cErr != nil {
						return cErr
					}
					return ErrMemoryLimitExceeded
				}
				preReserved = want
				preReservedHolders = 1
			}
			if pass1CmpErr != nil {
				return pass1CmpErr
			}
			if mid+betterGlobal < c.keep {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		releasePreReserved()
		keepSpill = lo
		if pass1CmpErr != nil {
			return pass1CmpErr
		}
	}
	// Reclaim resident global-heap rows already proven to lose to the merged
	// Top-K cutoff (remaining resident rows + this worker's keepSpill selected
	// spill winners) BEFORE Pass 2 materializes any wide spill payload.
	// Because c.topKHeap is a max-heap, c.topKHeap[0] is the worst resident
	// row; if (len(c.topKHeap)-1) + needSpill == c.keep and the (needSpill-1)-th
	// best spill winner strictly beats c.topKHeap[0] under c.mu, then at least
	// c.keep strictly better rows exist across resident + selected spill winners
	// and c.topKHeap[0] is guaranteed to lose.
	if keepSpill > 0 && c.keep > 0 {
		var (
			evictPreRes        int64
			evictPreResHolders int32
		)
		releaseEvictPreRes := func() {
			if evictPreResHolders > 0 {
				c.releaseActiveMemHolders(evictPreRes, evictPreResHolders)
				evictPreRes = 0
				evictPreResHolders = 0
			}
		}
		defer releaseEvictPreRes()
		for {
			c.mu.Lock()
			if len(c.topKHeap) == 0 {
				c.mu.Unlock()
				break
			}
			needSpill := c.keep - (len(c.topKHeap) - 1)
			if needSpill <= 0 || needSpill > keepSpill {
				c.mu.Unlock()
				break
			}
			cand := pass1Heap[needSpill-1]
			gr := &c.topKHeap[0]
			var spillBetter bool
			var needWait bool
			var cmpErr error
			if !cand.keysOnDisk {
				spillBetter = c.compareTopK(cand.orderKeys, cand.partSeq, cand.entryIdx, gr.orderKeys, gr.partSeq, gr.entryIdx) < 0
			} else {
				cmp, err := compareOnDiskToKeys(cand, gr.orderKeys, gr.partSeq, gr.entryIdx, pass1Holders+pass1CapHolders+evictPreResHolders, pass1HeldBytes+pass1CapMem+evictPreRes, true, evictPreRes)
				if errors.Is(err, errOnDiskCmpNeedWait) {
					needWait = true
				} else if err != nil {
					cmpErr = err
				} else {
					spillBetter = cmp < 0
				}
			}
			if !needWait && cmpErr == nil && spillBetter {
				_ = c.popTopKRootForReplayLocked(0)
				c.mu.Unlock()
				continue
			}
			c.mu.Unlock()
			if cmpErr != nil {
				return cmpErr
			}
			if !needWait {
				break
			}
			want := onDiskCmpWaitNeed
			releaseEvictPreRes()
			if !acquireReplayMem(want, pass1Holders+pass1CapHolders, pass1HeldBytes+pass1CapMem) {
				if cErr := ctx.Err(); cErr != nil {
					return cErr
				}
				if demotePass1KeysToDisk(nil) && acquireReplayMem(want, pass1Holders+pass1CapHolders, pass1HeldBytes+pass1CapMem) {
					evictPreRes = want
					evictPreResHolders = 1
					continue
				}
				break
			}
			evictPreRes = want
			evictPreResHolders = 1
		}
		releaseEvictPreRes()
	}
	// Release all Pass 1 decoded keys IN PLACE while retaining only the exact
	// surviving spill item indices inside the existing pass1Heap backing array.
	for i := range pass1Heap {
		pass1Heap[i].orderKeys = nil
		pass1Heap[i].keyMem = 0
		pass1Heap[i].holders = 0
	}
	for i := keepSpill; i < len(pass1Heap); i++ {
		pass1Heap[i] = pass1Candidate{}
	}
	if pass1Holders > 0 {
		c.releaseActiveMemHolders(pass1HeldBytes, pass1Holders)
		pass1HeldBytes = 0
		pass1Holders = 0
	}
	if keepSpill == 0 {
		releasePass1()
		return nil
	}
	pass1Heap = pass1Heap[:keepSpill]

	// Carry forward only the compact 8-byte key offsets for the surviving spill
	// winners (stack-backed for <=64 rows) and immediately release the Pass 1
	// backing array and pass1CapMem reservation so Pass 2 decoding is never
	// starved by oversized Pass 1 selection metadata.
	var (
		selOffsetStack [64]int64
		selOffsets     []int64
		selCapMem      int64
		selCapHolders  int32
		selOwnsCap     bool
	)
	defer func() {
		selOffsets = nil
		if selOwnsCap && selCapHolders > 0 {
			c.releaseActiveMemHolders(selCapMem, selCapHolders)
			selCapMem = 0
			selCapHolders = 0
			selOwnsCap = false
		}
	}()
	if keepSpill <= len(selOffsetStack) {
		selOffsets = selOffsetStack[:keepSpill]
		for i := 0; i < keepSpill; i++ {
			selOffsets[i] = pass1Heap[i].keysOffset
		}
		releasePass1()
	} else {
		wantSelBytes := int64(keepSpill) * 8
		if c.maxMem <= 0 {
			selOffsets = make([]int64, keepSpill)
			for i := 0; i < keepSpill; i++ {
				selOffsets[i] = pass1Heap[i].keysOffset
			}
			releasePass1()
		} else if wantSelBytes < pass1CapMem && acquireReplayMem(wantSelBytes, pass1CapHolders, pass1CapMem) {
			selCapMem = wantSelBytes
			selCapHolders = 1
			selOwnsCap = true
			selOffsets = make([]int64, keepSpill)
			for i := 0; i < keepSpill; i++ {
				selOffsets[i] = pass1Heap[i].keysOffset
			}
			releasePass1()
		} else {
			// Retain pass1Heap in place; defer releasePass1() remains the sole
			// cleanup owner of pass1CapMem/pass1CapHolders.
			selCapMem = pass1CapMem
			selCapHolders = pass1CapHolders
		}
	}

	// Pass 2: replay the selected winners in best-first ranking order by
	// seeking directly to each selected record's header offset. Replaying
	// best-first lets smaller higher-ranked winners evict worse entries from
	// the global heap before wide lower-ranked winners are materialized, so
	// tight budgets succeed whenever the final Top-K fits.
	for selIdx := 0; selIdx < keepSpill; selIdx++ {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		var keysOff int64
		if selOffsets != nil {
			keysOff = selOffsets[selIdx]
		} else {
			keysOff = pass1Heap[selIdx].keysOffset
		}
		if _, err := rf.Seek(keysOff-60, io.SeekStart); err != nil {
			return err
		}
		if br != nil {
			br.Reset(rf)
		}
		hdr, hdrErr := readRadixTopKItemHeader(reader)
		if hdrErr != nil {
			return hdrErr
		}
		cand := pass1Candidate{
			partSeq:         hdr.partSeq,
			entryIdx:        hdr.entryIdx,
			keysOffset:      keysOff,
			keyEncodedBytes: hdr.keyEncodedBytes,
			nKeys:           hdr.nKeys,
			keysOnDisk:      true,
		}
		reclaimedRoot := false
		hasCutoff, cutKeys, cutPart, cutEntry, cutPin := snapshotCutoff(false)
		orderKeys, keyHeld, itemHolders, _, lost, _, keyErr := decodeKeysIncremental(
			hdr, hasCutoff, cutKeys, cutPart, cutEntry,
			selCapHolders, selCapMem,
			false,
			0,
		)
		c.unpinTopKKey(cutPin)
		if errors.Is(keyErr, ErrMemoryLimitExceeded) && c.keep > 0 {
			// Revalidate disk-backed candidate against live c.topKHeap[0] and
			// reclaim the displaced outgoing winner (atomically reserving its
			// freed bytes before unlocking) before decoding wide replacement
			// keys, or retry once if a peer already opened a heap slot.
			var (
				reclaimPreRes         int64
				reclaimPreResHolders  int32
				reclaimedCredit       int64
				reclaimedCreditHolder int32
				skipCand              bool
				didReclaim            bool
				retryDecode           bool
			)
			releaseReclaimPreRes := func() {
				if reclaimPreResHolders > 0 {
					c.releaseActiveMemHolders(reclaimPreRes, reclaimPreResHolders)
					reclaimPreRes = 0
					reclaimPreResHolders = 0
				}
			}
			releaseReclaimedCredit := func() {
				if reclaimedCreditHolder > 0 {
					c.releaseActiveMemHolders(reclaimedCredit, reclaimedCreditHolder)
					reclaimedCredit = 0
					reclaimedCreditHolder = 0
				}
			}
			wantKeyCredit := hdr.keyBytes
			if minSlots := int64(hdr.nKeys) * valueElemSize; wantKeyCredit < minSlots {
				wantKeyCredit = minSlots
			}
			for {
				c.mu.Lock()
				if len(c.topKHeap) < c.keep {
					c.mu.Unlock()
					releaseReclaimPreRes()
					retryDecode = true
					break
				}
				gr := &c.topKHeap[0]
				cmp, cmpErr := compareOnDiskToKeys(cand, gr.orderKeys, gr.partSeq, gr.entryIdx, selCapHolders+reclaimPreResHolders, selCapMem+reclaimPreRes, true, reclaimPreRes)
				if errors.Is(cmpErr, errOnDiskCmpNeedWait) {
					want := onDiskCmpWaitNeed
					c.mu.Unlock()
					releaseReclaimPreRes()
					if !acquireReplayMem(want, selCapHolders, selCapMem) {
						if cErr := ctx.Err(); cErr != nil {
							return cErr
						}
						break
					}
					reclaimPreRes = want
					reclaimPreResHolders = 1
					continue
				}
				if cmpErr != nil {
					c.mu.Unlock()
					releaseReclaimPreRes()
					return cmpErr
				}
				if cmp >= 0 {
					c.mu.Unlock()
					releaseReclaimPreRes()
					skipCand = true
					break
				}
				// Atomically transfer up to wantKeyCredit of the evicted root's
				// freed bytes into an active replay reservation before unlocking
				// so concurrent Phase-2 workers cannot steal the reclaimed budget.
				reclaimedCredit = c.popTopKRootForReplayLocked(wantKeyCredit)
				if reclaimedCredit > 0 {
					reclaimedCreditHolder = 1
				}
				c.mu.Unlock()
				releaseReclaimPreRes()
				didReclaim = true
				reclaimedRoot = true
				break
			}
			releaseReclaimPreRes()
			if skipCand {
				releaseReclaimedCredit()
				if _, seekErr := rf.Seek(cand.keysOffset+hdr.keyEncodedBytes+hdr.rowEncodedBytes, io.SeekStart); seekErr != nil {
					return seekErr
				}
				if br != nil {
					br.Reset(rf)
				}
				continue
			}
			if didReclaim || retryDecode {
				if _, seekErr := rf.Seek(cand.keysOffset, io.SeekStart); seekErr != nil {
					releaseReclaimedCredit()
					return seekErr
				}
				if br != nil {
					br.Reset(rf)
				}
				hasCutoff, cutKeys, cutPart, cutEntry, cutPin = snapshotCutoff(false)
				var creditUsed int64
				orderKeys, keyHeld, itemHolders, creditUsed, lost, _, keyErr = decodeKeysIncremental(
					hdr, hasCutoff, cutKeys, cutPart, cutEntry,
					selCapHolders+reclaimedCreditHolder, selCapMem+reclaimedCredit,
					false,
					reclaimedCredit,
				)
				c.unpinTopKKey(cutPin)
				if keyErr == nil && !lost && creditUsed > 0 && reclaimedCreditHolder > 0 {
					if unused := reclaimedCredit - creditUsed; unused > 0 {
						c.releaseActiveMem(unused)
					}
					keyHeld += creditUsed
					itemHolders += reclaimedCreditHolder
					reclaimedCredit = 0
					reclaimedCreditHolder = 0
				} else {
					releaseReclaimedCredit()
				}
			} else {
				releaseReclaimedCredit()
			}
		}
		if keyErr != nil {
			return keyErr
		}
		if lost {
			continue
		}
		c.mu.Lock()
		canWin := len(c.topKHeap) < c.keep ||
			c.compareTopK(orderKeys, hdr.partSeq, hdr.entryIdx, c.topKHeap[0].orderKeys, c.topKHeap[0].partSeq, c.topKHeap[0].entryIdx) < 0
		_, growBytes := c.topKHeapGrowAllocBytesLocked()
		c.mu.Unlock()
		if !canWin {
			if itemHolders > 0 {
				c.releaseActiveMemHolders(keyHeld, itemHolders)
			}
			continue
		}
		rowMem := hdr.rowMemBytes
		if rowMem < 0 {
			rowMem = 0
		}
		extraHeld := int64(0)
		for {
			needExtra := rowMem + growBytes - extraHeld
			if needExtra <= 0 {
				break
			}
			if acquireReplayMem(needExtra, selCapHolders+itemHolders, selCapMem+keyHeld+extraHeld) {
				extraHeld += needExtra
				itemHolders++
				break
			}
			if err := ctx.Err(); err != nil {
				if itemHolders > 0 {
					c.releaseActiveMemHolders(keyHeld+extraHeld, itemHolders)
				}
				return err
			}
			c.mu.Lock()
			canWinNow := len(c.topKHeap) < c.keep ||
				c.compareTopK(orderKeys, hdr.partSeq, hdr.entryIdx, c.topKHeap[0].orderKeys, c.topKHeap[0].partSeq, c.topKHeap[0].entryIdx) < 0
			_, newGrowBytes := c.topKHeapGrowAllocBytesLocked()
			_, minGrowBytes := c.topKHeapMinGrowAllocBytesLocked()
			if !canWinNow {
				c.mu.Unlock()
				canWin = false
				break
			}
			if newGrowBytes < growBytes {
				c.mu.Unlock()
				growBytes = newGrowBytes
				continue
			}
			if minGrowBytes < growBytes {
				c.mu.Unlock()
				growBytes = minGrowBytes
				continue
			}
			if !reclaimedRoot && len(c.topKHeap) >= c.keep {
				winAfterReclaim, credited := c.reclaimTopKRootForReplayLocked(orderKeys, hdr.partSeq, hdr.entryIdx, needExtra)
				c.mu.Unlock()
				reclaimedRoot = true
				if !winAfterReclaim {
					canWin = false
					break
				}
				if credited > 0 {
					extraHeld += credited
					itemHolders++
					growBytes = 0
					continue
				}
			} else {
				c.mu.Unlock()
			}
			if itemHolders > 0 {
				c.releaseActiveMemHolders(keyHeld+extraHeld, itemHolders)
			}
			return ErrMemoryLimitExceeded
		}
		if !canWin {
			if itemHolders > 0 {
				c.releaseActiveMemHolders(keyHeld+extraHeld, itemHolders)
			}
			continue
		}
		rowVals, rowErr := decodeRadixTopKItemRowBounded(reader, hdr.rowEncodedBytes, rowMem)
		if rowErr != nil {
			if itemHolders > 0 {
				c.releaseActiveMemHolders(keyHeld+extraHeld, itemHolders)
			}
			return rowErr
		}
		rw := radixTopKItem{
			orderKeys: orderKeys,
			row:       rowVals,
			partSeq:   hdr.partSeq,
			entryIdx:  hdr.entryIdx,
			memBytes:  keyHeld + rowMem,
		}
		held := keyHeld + extraHeld
		var pErr error
		for {
			c.mu.Lock()
			pErr = c.pushGlobalTopKFromReservedLocked(rw, &held)
			if pErr == nil || !errors.Is(pErr, ErrMemoryLimitExceeded) {
				c.mu.Unlock()
				break
			}
			canWinNow := len(c.topKHeap) < c.keep ||
				c.compareTopK(rw.orderKeys, rw.partSeq, rw.entryIdx, c.topKHeap[0].orderKeys, c.topKHeap[0].partSeq, c.topKHeap[0].entryIdx) < 0
			if !canWinNow {
				c.mu.Unlock()
				pErr = nil
				break
			}
			_, needGrowNow := c.topKHeapGrowAllocBytesLocked()
			_, minGrowNow := c.topKHeapMinGrowAllocBytesLocked()
			c.mu.Unlock()
			availForGrow := held - rw.memBytes
			if availForGrow < 0 {
				availForGrow = 0
			}
			missing := needGrowNow - availForGrow
			if missing <= 0 {
				break
			}
			if !acquireReplayMem(missing, selCapHolders+itemHolders, selCapMem+held) {
				if err := ctx.Err(); err != nil {
					pErr = err
					break
				}
				minMissing := minGrowNow - availForGrow
				if minMissing > 0 && minMissing < missing && acquireReplayMem(minMissing, selCapHolders+itemHolders, selCapMem+held) {
					held += minMissing
					itemHolders++
					continue
				}
				if err := ctx.Err(); err != nil {
					pErr = err
				}
				break
			}
			held += missing
			itemHolders++
		}
		if itemHolders > 0 {
			c.releaseActiveMemHolders(held, itemHolders)
		}
		if pErr != nil {
			return pErr
		}
	}
	return nil
}

func (c *radixPhase2Collector) harvestTable(
	ctx context.Context,
	tbl *radixPartTable,
	partSeq int64,
	scratch *ExecutorScratch,
) error {
	return c.harvestTableWithRelease(ctx, tbl, partSeq, scratch, nil, 0, 0)
}

func (c *radixPhase2Collector) harvestTableWithRelease(
	ctx context.Context,
	tbl *radixPartTable,
	partSeq int64,
	scratch *ExecutorScratch,
	onTableDone func() (int32, int64),
	selfHolders int32,
	selfHeldBytes int64,
) error {
	n := tbl.count
	if n == 0 {
		return nil
	}
	var (
		arenaHeldBytes int64
		arenaHeldFlag  bool
		extraHeldFn    func() (int32, int64)
	)
	if c.maxMem > 0 && scratch != nil {
		scratch.RowArena.Release()
		scratch.RowArena.SetBudgetHooks(
			func(delta int64) bool {
				if delta <= 0 {
					return true
				}
				curH, curB := selfHolders, selfHeldBytes
				if extraHeldFn != nil {
					eh, eb := extraHeldFn()
					curH += eh
					curB += eb
				}
				if !arenaHeldFlag {
					if c.tryReserveActiveMemHeld(delta) || c.acquireActiveMemWait(ctx, delta, curH, curB) {
						arenaHeldFlag = true
						arenaHeldBytes += delta
						return true
					}
					return false
				}
				if c.tryReserveActiveMem(delta) || c.acquireActiveMemDeltaWait(ctx, delta, curH+1, curB+arenaHeldBytes) {
					arenaHeldBytes += delta
					return true
				}
				return false
			},
			func(delta int64) {
				if delta <= 0 {
					return
				}
				if delta >= arenaHeldBytes {
					rem := arenaHeldBytes
					arenaHeldBytes = 0
					if arenaHeldFlag {
						arenaHeldFlag = false
						c.releaseActiveMemHolder(rem)
					} else if rem > 0 {
						c.releaseActiveMem(rem)
						c.broadcastMemReleased()
					}
					return
				}
				arenaHeldBytes -= delta
				c.releaseActiveMem(delta)
				c.broadcastMemReleased()
			},
		)
		defer func() {
			scratch.RowArena.Release()
			scratch.RowArena.SetBudgetHooks(nil, nil)
		}()
	}
	c.totalGroups.Add(int64(n))
	if tbl.plan.hasDerivedKeys && !tbl.plan.derivedKeysInfallible {
		if err := tbl.validateDerivedKeys(ctx, &scratch.RowArena); err != nil {
			return err
		}
	}
	cp := c.cp
	numCols := len(tbl.plan.origKeyRole) + len(tbl.plan.aggs)
	var tupStack [16]Value
	var tupScratch []Value
	if numCols <= len(tupStack) {
		tupScratch = tupStack[:numCols]
	} else {
		tupScratch = make([]Value, numCols)
	}
	emptyMeta := RowMeta{}
	useFlatI64 := tbl.plan.useFlatI64Table()
	flat := tbl.flatI64
	flatLen := len(flat)
	flatNullCount := int64(tbl.flatNullCount)
	scanEnd := n
	if useFlatI64 {
		scanEnd = flatLen
		if flatNullCount > 0 {
			scanEnd++
		}
	}

	const rowSliceHdrBytes = int64(unsafe.Sizeof([]Value{}))
	appendBudgetedRow := func(dst *[][]Value, capLimit int, row []Value, reserveFn func(int64) bool, refundFn func(int64), localMemPtr *int64) bool {
		s := *dst
		if len(s) == cap(s) {
			oldCap := cap(s)
			newCap := oldCap * 2
			if newCap < 8 {
				newCap = 8
			}
			if capLimit > 0 && newCap > capLimit {
				newCap = capLimit
			}
			if newCap < len(s)+1 {
				newCap = len(s) + 1
			}
			if c.maxMem > 0 {
				newBytes := int64(newCap) * rowSliceHdrBytes
				if !reserveFn(newBytes) {
					if newCap > len(s)+1 {
						newCap = len(s) + 1
						newBytes = int64(newCap) * rowSliceHdrBytes
						if !reserveFn(newBytes) {
							return false
						}
					} else {
						return false
					}
				}
				next := make([][]Value, len(s), newCap)
				copy(next, s)
				*dst = next
				oldBytes := int64(oldCap) * rowSliceHdrBytes
				if oldBytes > 0 {
					refundFn(oldBytes)
				}
				*localMemPtr += newBytes - oldBytes
				s = next
			} else {
				next := make([][]Value, len(s), newCap)
				copy(next, s)
				*dst = next
				*localMemPtr += int64(newCap-oldCap) * rowSliceHdrBytes
				s = next
			}
		}
		*dst = append(s, row)
		return true
	}
	switch c.mode {
	case radixOutUnorderedLimit:
		var (
			local         [][]Value
			localMem      int64
			localReserved int64
			localHeld     bool
		)
		defer func() {
			if localHeld {
				c.releaseActiveMemHolder(localReserved)
			} else if localReserved > 0 {
				c.releaseActiveMem(localReserved)
			}
		}()
		extraHeldFn = func() (int32, int64) {
			if localHeld {
				return 1, localReserved
			}
			return 0, localReserved
		}
		reserveLocal := func(delta int64) bool {
			if c.maxMem <= 0 || delta <= 0 {
				return true
			}
			tryNow := func() bool {
				if !localHeld {
					if c.tryReserveActiveMemHeld(delta) {
						localHeld = true
						localReserved += delta
						return true
					}
					return false
				}
				if c.tryReserveActiveMem(delta) {
					localReserved += delta
					return true
				}
				return false
			}
			if tryNow() {
				return true
			}
			if scratch != nil && scratch.RowArena.AllocatedBytes() > 0 && scratch.RowArena.UsedBytes() == 0 {
				scratch.RowArena.Release()
				if tryNow() {
					return true
				}
			}
			aHolders := int32(0)
			if arenaHeldFlag {
				aHolders = 1
			}
			if !localHeld {
				if c.acquireActiveMemWait(ctx, delta, selfHolders+aHolders, selfHeldBytes+arenaHeldBytes) {
					localHeld = true
					localReserved += delta
					return true
				}
				return false
			}
			if c.acquireActiveMemDeltaWait(ctx, delta, selfHolders+aHolders+1, selfHeldBytes+arenaHeldBytes+localReserved) {
				localReserved += delta
				return true
			}
			return false
		}
		refundLocal := func(delta int64) {
			if c.maxMem <= 0 || delta <= 0 || localReserved <= 0 {
				return
			}
			rel := min(delta, localReserved)
			localReserved -= rel
			c.releaseActiveMem(rel)
			c.broadcastMemReleased()
		}
		needsDynamicRowSizing := tbl.plan.hasDerivedKeys || tbl.plan.hasDateTruncKey || tbl.exactSumStr
		keep64 := int64(c.keep)
		for i := 0; i < scanEnd; i++ {
			if i&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			if useFlatI64 && i < flatLen && flat[i].count == 0 {
				continue
			}
			if c.foundGroups.Load() >= keep64 {
				c.earlyStop.Store(true)
				break
			}
			if cp.havingExpr != nil {
				if err := tbl.fillTuple(i, tupScratch, false, &scratch.RowArena); err != nil {
					scratch.RowArena.Reset()
					return err
				}
				ok, err := cp.havingExpr.EvalBool(tupScratch, emptyMeta, &scratch.RowArena, cp.opts.NullSemantics)
				scratch.RowArena.Reset()
				if err != nil {
					return err
				}
				if !ok {
					continue
				}
			}
			var estRowBytes int64
			if c.maxMem > 0 {
				if needsDynamicRowSizing {
					if err := tbl.fillTuple(i, tupScratch, false, &scratch.RowArena); err != nil {
						scratch.RowArena.Reset()
						return err
					}
					estRowBytes = tupleOwnedBytes(tupScratch)
					scratch.RowArena.Reset()
				} else {
					estRowBytes = tbl.entryOwnedBytesBound(i)
				}
				if !reserveLocal(estRowBytes) {
					if ctx != nil && ctx.Err() != nil {
						return ctx.Err()
					}
					if c.foundGroups.Load() >= keep64 {
						c.earlyStop.Store(true)
						break
					}
					return ErrMemoryLimitExceeded
				}
			}
			row, err := tbl.materializeEntryOwned(i, &scratch.RowArena)
			if err != nil {
				if estRowBytes > 0 {
					refundLocal(estRowBytes)
				}
				return err
			}
			rowBytes := tupleOwnedBytes(row)
			if c.maxMem > 0 {
				if estRowBytes > rowBytes {
					refundLocal(estRowBytes - rowBytes)
				} else if rowBytes > estRowBytes {
					if !reserveLocal(rowBytes - estRowBytes) {
						if ctx != nil && ctx.Err() != nil {
							return ctx.Err()
						}
						if estRowBytes > 0 {
							refundLocal(estRowBytes)
						}
						if c.foundGroups.Load() >= keep64 {
							c.earlyStop.Store(true)
							break
						}
						return ErrMemoryLimitExceeded
					}
				}
			}
			if !appendBudgetedRow(&local, c.keep, row, reserveLocal, refundLocal, &localMem) {
				if c.maxMem > 0 && rowBytes > 0 {
					refundLocal(rowBytes)
				}
				if ctx != nil && ctx.Err() != nil {
					return ctx.Err()
				}
				if c.foundGroups.Load() >= keep64 {
					c.earlyStop.Store(true)
					break
				}
				return ErrMemoryLimitExceeded
			}
			localMem += rowBytes
			if c.foundGroups.Add(1) >= keep64 {
				c.earlyStop.Store(true)
				break
			}
		}
		if len(local) > 0 {
			c.mu.Lock()
			c.partRows = append(c.partRows, radixPartChunkRows{partSeq: partSeq, rows: local})
			c.mu.Unlock()
			c.commitCollectedMem(localReserved, localHeld, localMem)
			localReserved = 0
			localHeld = false
		}
		return nil

	case radixOutTopK:
		keep := c.keep
		if keep <= 0 {
			return nil
		}
		localCap := keep
		if n < localCap {
			localCap = n
		}
		var keyStack [8]Value
		var keyScratch []Value
		if len(cp.orderBy) <= len(keyStack) {
			keyScratch = keyStack[:len(cp.orderBy)]
		} else {
			keyScratch = make([]Value, len(cp.orderBy))
		}
		type localTopK struct {
			entryIdx  int
			orderKeys []Value
			keyBytes  int64
		}
		const localTopKStructBytes = int64(unsafe.Sizeof(localTopK{}))
		var (
			lh         []localTopK
			lhReserved int64
			lhCapBytes int64
			lhHeld     bool
		)
		releaseAllLH := func() {
			if lhHeld {
				c.releaseActiveMemHolder(lhReserved)
				lhReserved = 0
				lhCapBytes = 0
				lhHeld = false
			} else if lhReserved > 0 {
				c.releaseActiveMem(lhReserved)
				c.broadcastMemReleased()
				lhReserved = 0
				lhCapBytes = 0
			}
		}
		defer releaseAllLH()
		var contendedSpillBufRes int64
		extraHeldFn = func() (int32, int64) {
			if lhHeld {
				return 1, lhReserved + contendedSpillBufRes
			}
			return 0, lhReserved + contendedSpillBufRes
		}
		reserveLH := func(delta int64) bool {
			if c.maxMem <= 0 || delta <= 0 {
				return true
			}
			aHolders := int32(0)
			if arenaHeldFlag {
				aHolders = 1
			}
			if !lhHeld {
				if c.tryReserveActiveMemHeld(delta) || c.acquireActiveMemWait(ctx, delta, selfHolders+aHolders, selfHeldBytes+arenaHeldBytes) {
					lhHeld = true
					lhReserved += delta
					return true
				}
				return false
			}
			if c.tryReserveActiveMem(delta) || c.acquireActiveMemDeltaWait(ctx, delta, selfHolders+aHolders+1, selfHeldBytes+arenaHeldBytes+lhReserved) {
				lhReserved += delta
				return true
			}
			return false
		}
		refundLH := func(delta int64) {
			if c.maxMem <= 0 || delta <= 0 || lhReserved <= 0 {
				return
			}
			rel := min(delta, lhReserved)
			lhReserved -= rel
			c.releaseActiveMem(rel)
			c.broadcastMemReleased()
		}
		worse := func(i, j int) bool {
			return c.compareTopK(lh[i].orderKeys, partSeq, lh[i].entryIdx, lh[j].orderKeys, partSeq, lh[j].entryIdx) > 0
		}

		// Classify direct-slot Top-K threshold pruning on orderBy[0] (both
		// aggregates and group keys), raw-int64 aggregate difference/DIV
		// pruning, and direct multi-column orderBy slot reads.
		const (
			pruneNone uint8 = iota
			pruneAggCountStarOnly
			pruneAggCount
			pruneAggSumInt
			pruneAggSumFloat
			pruneAggAvgInt
			pruneAggAvgFloat
			pruneAggMinMaxInt
			pruneAggMinMaxFloat
			pruneAggDiffInt
			pruneKeyInt0
			pruneKeyInt1
			pruneKeyDateTrunc0
			pruneKeyDateTrunc1
			pruneKeyStr
		)
		var (
			pruneKind         uint8
			fastPruneAgg      int
			fastPruneAggB     int
			fastPruneDiv      int64
			fastPruneMinMaxAB bool
			ob0Desc           bool
			ob0NullsLast      bool
			singleOrderBy     = len(cp.orderBy) == 1
			allDirectOrder    = len(cp.orderBy) > 0
			topKPruneDiffHook func(bool, int64)
			prunedDiffCount   int64
		)
		allowAggDiffPrune := true
		if hooks := radixTestHooks.Load(); hooks != nil {
			if hooks.forceDisableAggDiffPrune {
				allowAggDiffPrune = false
			}
			topKPruneDiffHook = hooks.onTopKPruneDiff
		}
		numAggs := len(tbl.plan.aggs)
		numKeys := len(tbl.plan.origKeyRole)
		allOrderInfallible := len(cp.orderBy) > 0
		otherOrderInfallible := len(cp.orderBy) > 0
		for oi := range cp.orderBy {
			oe := cp.orderBy[oi].expr
			if !isInfallibleRadixExpr(oe) {
				allOrderInfallible = false
				if oi > 0 {
					otherOrderInfallible = false
				}
			}
			if oe == nil || oe.kind != ExprFieldRef || len(oe.subPath) != 0 || oe.slotIdx < 0 || oe.slotIdx >= numCols {
				allDirectOrder = false
			}
		}
		havingInfallible := isInfallibleRadixExpr(cp.havingExpr)
		if allOrderInfallible && havingInfallible {
			ob0 := cp.orderBy[0]
			ob0Desc = ob0.desc
			ob0NullsLast = ob0.nullsLast
			if ob0.expr != nil && ob0.expr.kind == ExprFieldRef && len(ob0.expr.subPath) == 0 {
				slot := ob0.expr.slotIdx
				if slot >= numKeys && slot < numKeys+numAggs {
					fastPruneAgg = slot - numKeys
					if tbl.plan.countStarOnly {
						pruneKind = pruneAggCountStarOnly
					} else {
						spec := tbl.plan.aggs[fastPruneAgg]
						switch spec.op {
						case AggCountStar, AggCount:
							pruneKind = pruneAggCount
						case AggSum:
							if spec.isFloat {
								pruneKind = pruneAggSumFloat
							} else {
								pruneKind = pruneAggSumInt
							}
						case AggAvg:
							if spec.isFloat {
								pruneKind = pruneAggAvgFloat
							} else {
								pruneKind = pruneAggAvgInt
							}
						case AggMin, AggMax:
							if spec.isFloat {
								pruneKind = pruneAggMinMaxFloat
							} else {
								pruneKind = pruneAggMinMaxInt
							}
						}
					}
				} else if slot >= 0 && slot < numKeys {
					switch tbl.plan.origKeyRole[slot] {
					case radixKeyRoleInt0:
						if tbl.plan.intKeys[0].isDateTrunc {
							pruneKind = pruneKeyDateTrunc0
						} else {
							pruneKind = pruneKeyInt0
						}
					case radixKeyRoleInt1:
						if tbl.plan.intKeys[1].isDateTrunc {
							pruneKind = pruneKeyDateTrunc1
						} else {
							pruneKind = pruneKeyInt1
						}
					case radixKeyRoleStr:
						pruneKind = pruneKeyStr
					default:
						pruneKind = pruneNone
					}
				}
			}
		} else if allowAggDiffPrune && otherOrderInfallible && havingInfallible {
			ob0 := cp.orderBy[0]
			if aggA, aggB, div, ok := matchRadixTopKIntAggDiff(ob0.expr, numKeys, tbl.plan.aggs, tbl.plan.countStarOnly); ok {
				ob0Desc = ob0.desc
				ob0NullsLast = ob0.nullsLast
				fastPruneAgg = aggA
				fastPruneAggB = aggB
				fastPruneDiv = div
				opA := tbl.plan.aggs[aggA].op
				opB := tbl.plan.aggs[aggB].op
				fastPruneMinMaxAB = (opA == AggMin || opA == AggMax) && (opB == AggMin || opB == AggMax)
				pruneKind = pruneAggDiffInt
			}
		}
		if topKPruneDiffHook != nil {
			defer func() {
				topKPruneDiffHook(pruneKind == pruneAggDiffInt, prunedDiffCount)
			}()
		}

		// Scalar-hoisted effective Top-K threshold combining the local heap root
		// (when full) and the monotonic cross-partition global Top-K bound.
		var (
			threshActive       bool
			threshKind         ValueKind
			threshI64          int64
			threshF64          float64
			threshBytes        []byte
			threshPruneEq      bool
			hasIntCut          bool
			intCut             int64
			hasDiffCut         bool
			diffCut            int64
			hasDateTruncThresh bool
			threshDateTruncI64 int64
			gbPin              *radixTopKKeyPin
			sem                = cp.opts.NullSemantics
		)
		unpinGlobalBound := func() {
			if gbPin != nil {
				c.unpinTopKKey(gbPin)
				gbPin = nil
			}
			if threshKind == KindString {
				threshActive = false
				threshKind = KindMissing
			}
			threshBytes = nil
		}
		defer unpinGlobalBound()
		loadPinnedGlobalBound := func() *radixGlobalTopKBound {
			unpinGlobalBound()
			gb, pin := c.pinGlobalBound()
			gbPin = pin
			return gb
		}
		setThresh := func(k Value, pruneEq bool) {
			threshActive = true
			threshKind = k.Kind
			threshI64 = k.I64
			threshF64 = k.F64
			hasDateTruncThresh = false
			if k.Kind == KindString {
				threshBytes = valueZeroCopyBytes(k)
				if pruneKind == pruneKeyDateTrunc0 || pruneKind == pruneKeyDateTrunc1 {
					if sec, isNull, ok := evalRadixDateTruncBytes(dateUnitSecond, threshBytes); ok && !isNull {
						threshDateTruncI64 = sec
						hasDateTruncThresh = true
					}
				}
			} else {
				threshBytes = nil
			}
			threshPruneEq = pruneEq
			hasIntCut = false
			hasDiffCut = false
			if k.Kind == KindInt64 {
				if ob0Desc {
					if pruneEq {
						hasIntCut = true
						intCut = k.I64
					} else if k.I64 > math.MinInt64 {
						hasIntCut = true
						intCut = k.I64 - 1
					}
				} else {
					if pruneEq {
						hasIntCut = true
						intCut = k.I64
					} else if k.I64 < math.MaxInt64 {
						hasIntCut = true
						intCut = k.I64 + 1
					}
				}
				if hasIntCut && pruneKind == pruneAggDiffInt && fastPruneDiv > 0 {
					diffCut, hasDiffCut = computeRadixAggDiffCut(intCut, fastPruneDiv, ob0Desc)
				}
			}
		}
		refreshThresh := func(gb *radixGlobalTopKBound) {
			hasLocal := len(lh) == keep
			hasGlobal := gb != nil
			switch {
			case hasLocal && hasGlobal:
				cmp := CompareForSort(lh[0].orderKeys[0], gb.key0, sem, ob0Desc, ob0NullsLast)
				if cmp < 0 {
					setThresh(lh[0].orderKeys[0], singleOrderBy)
				} else if cmp > 0 {
					setThresh(gb.key0, singleOrderBy && partSeq > gb.partSeq)
				} else {
					setThresh(lh[0].orderKeys[0], singleOrderBy)
				}
			case hasLocal:
				setThresh(lh[0].orderKeys[0], singleOrderBy)
			case hasGlobal:
				setThresh(gb.key0, singleOrderBy && partSeq > gb.partSeq)
			default:
				threshActive = false
				threshBytes = nil
				hasIntCut = false
				hasDiffCut = false
			}
		}
		if pruneKind != pruneNone {
			refreshThresh(loadPinnedGlobalBound())
		}

		pruneInt64 := func(v int64, isNull bool) bool {
			if isNull {
				if threshKind == KindNull {
					return threshPruneEq
				}
				return ob0NullsLast
			}
			if threshKind == KindNull {
				return !ob0NullsLast
			}
			if threshKind == KindInt64 {
				if ob0Desc {
					return v < threshI64 || (threshPruneEq && v == threshI64)
				}
				return v > threshI64 || (threshPruneEq && v == threshI64)
			}
			return false
		}
		pruneFloat64 := func(f float64, isNull bool) bool {
			if isNull {
				if threshKind == KindNull {
					return threshPruneEq
				}
				return ob0NullsLast
			}
			if threshKind == KindNull {
				return !ob0NullsLast
			}
			if threshKind == KindFloat64 && f == f && threshF64 == threshF64 {
				if ob0Desc {
					return f < threshF64 || (threshPruneEq && f == threshF64)
				}
				return f > threshF64 || (threshPruneEq && f == threshF64)
			}
			return false
		}
		pruneDateTruncInt64 := func(v int64, isNull bool) bool {
			if isNull {
				if threshKind == KindNull {
					return threshPruneEq
				}
				return ob0NullsLast
			}
			if threshKind == KindNull {
				return !ob0NullsLast
			}
			if hasDateTruncThresh {
				if ob0Desc {
					return v < threshDateTruncI64 || (threshPruneEq && v == threshDateTruncI64)
				}
				return v > threshDateTruncI64 || (threshPruneEq && v == threshDateTruncI64)
			}
			return false
		}
		pruneStr := func(sb []byte, isNull bool) bool {
			if isNull {
				if threshKind == KindNull {
					return threshPruneEq
				}
				return ob0NullsLast
			}
			if threshKind == KindNull {
				return !ob0NullsLast
			}
			if threshKind == KindString {
				cmp := bytes.Compare(sb, threshBytes)
				if ob0Desc {
					return cmp < 0 || (threshPruneEq && cmp == 0)
				}
				return cmp > 0 || (threshPruneEq && cmp == 0)
			}
			return false
		}

		var lhMem int64
		counts := tbl.counts
		aggs := tbl.aggs
		isMongo := tbl.semantics == NullSemanticsMongo

		// O(1) partition-level Top-K skip when the partition's exact COUNT(*)
		// upper bound already loses to the active global Top-K threshold.
		if threshActive && threshKind == KindInt64 {
			switch pruneKind {
			case pruneAggCountStarOnly:
				if (tbl.allSingleRow && pruneInt64(1, false)) ||
					(ob0Desc && tbl.maxCountStar > 0 && pruneInt64(tbl.maxCountStar, false)) {
					return nil
				}
			case pruneAggCount:
				if tbl.allSingleRow && tbl.plan.aggs[fastPruneAgg].op == AggCountStar && pruneInt64(1, false) {
					return nil
				}
			}
		}

		borrowOrderKeys := allDirectOrder && !tbl.plan.hasDerivedKeys && !tbl.plan.hasDateTruncKey
		numGroupKeySlots := len(tbl.plan.origKeyRole)
		// Only direct group-key slots are table-backed and zero-copy borrowed;
		// aggregate slots (e.g. ExactIntSumString decimal strings) allocate
		// owned payloads during readSlotValue and must be charged immediately
		// while retained in lh.
		orderKeyIsTableBacked := func(oi int) bool {
			return borrowOrderKeys && cp.orderBy[oi].expr.slotIdx < numGroupKeySlots
		}
		orderKeyPayloadBytes := func(keys []Value) int64 {
			var b int64
			for oi := range keys {
				if !orderKeyIsTableBacked(oi) {
					if extra := ValueApproxBytes(keys[oi]) - valueElemSize; extra > 0 {
						b += extra
					}
				}
			}
			return b
		}
		extraBorrowedKeyBytes := func(keys []Value) int64 {
			if !borrowOrderKeys {
				return 0
			}
			var extra int64
			for oi := range keys {
				if orderKeyIsTableBacked(oi) {
					extra += ValueApproxBytes(keys[oi])
				}
			}
			return extra
		}
		sliceHeaderBytes := int64(len(cp.orderBy)) * valueElemSize

		// When workers contend on temporary memory during the local Top-K scan,
		// spill already-collected local candidates + remaining surviving entries
		// directly to disk, drop lh and tbl to unblock peers, and replay cleanly
		// via replaySpilledTopKWinners instead of aborting Phase 2.
		var (
			contendedSpill       bool
			contendedSpillPath   string
			contendedSpillFile   *os.File
			contendedSpillBuf    *bufio.Writer
			contendedSpillWriter io.Writer
		)
		releaseContendedSpillWriter := func() {
			contendedSpillBuf = nil
			contendedSpillWriter = nil
			if contendedSpillBufRes > 0 {
				c.releaseActiveMem(contendedSpillBufRes)
				c.broadcastMemReleased()
				contendedSpillBufRes = 0
			}
		}
		shedContendedSpillBuf := func() error {
			if contendedSpillBufRes <= 0 {
				return nil
			}
			var flushErr error
			if contendedSpillBuf != nil {
				flushErr = contendedSpillBuf.Flush()
			}
			contendedSpillBuf = nil
			contendedSpillWriter = contendedSpillFile
			c.releaseActiveMem(contendedSpillBufRes)
			c.broadcastMemReleased()
			contendedSpillBufRes = 0
			return flushErr
		}
		defer func() {
			releaseContendedSpillWriter()
			if contendedSpillFile != nil {
				_ = contendedSpillFile.Close()
			}
			if contendedSpillPath != "" {
				_ = os.Remove(contendedSpillPath)
			}
		}()
		enterContendedSpill := func(curEntryIdx int, curKeys []Value, curTupFilled bool) error {
			if c.store == nil {
				return ErrMemoryLimitExceeded
			}
			c.store.spillMu.Lock()
			spillDir, dirErr := c.store.ensureSpillDirLocked()
			c.store.spillMu.Unlock()
			if dirErr != nil {
				return dirErr
			}
			f, createErr := os.CreateTemp(spillDir, "topk_contended_*.bin")
			if createErr != nil {
				return createErr
			}
			contendedSpillPath = f.Name()
			contendedSpillFile = f
			contendedSpillWriter = f
			// Spill the current candidate first while curKeys is still backed by
			// scratch.RowArena (and before reserving an optional bufio buffer so
			// buffer reservation cannot starve materialization of the current row).
			gbNow := loadPinnedGlobalBound()
			if curEntryIdx >= 0 {
				curBeaten := false
				if gbNow != nil && len(curKeys) > 0 {
					cmp := CompareForSort(curKeys[0], gbNow.key0, sem, cp.orderBy[0].desc, cp.orderBy[0].nullsLast)
					if cmp > 0 || (cmp == 0 && singleOrderBy && partSeq > gbNow.partSeq) {
						curBeaten = true
					}
				}
				if !curBeaten {
					if !curTupFilled {
						if err := tbl.fillTuple(curEntryIdx, tupScratch, false, &scratch.RowArena); err != nil {
							return err
						}
					}
					kb := sliceHeaderBytes + orderKeyPayloadBytes(curKeys)
					if err := encodeRadixTopKItem(contendedSpillWriter, radixTopKItem{
						orderKeys: curKeys,
						row:       tupScratch,
						partSeq:   partSeq,
						entryIdx:  curEntryIdx,
						memBytes:  kb + extraBorrowedKeyBytes(curKeys) + tupleOwnedBytes(tupScratch),
					}); err != nil {
						return err
					}
				}
				scratch.RowArena.Reset()
			}
			writerBufBytes := int64(4096)
			if c.maxMem > 0 && c.maxMem <= 256<<10 {
				writerBufBytes = 512
			}
			if c.maxMem <= 0 || c.tryReserveActiveMem(writerBufBytes) {
				if c.maxMem > 0 {
					contendedSpillBufRes = writerBufBytes
				}
				contendedSpillBuf = bufio.NewWriterSize(f, int(writerBufBytes))
				contendedSpillWriter = contendedSpillBuf
			}
			// Spill all previously retained local winners and release lh immediately.
			for li, item := range lh {
				if gbNow != nil && len(item.orderKeys) > 0 {
					cmp := CompareForSort(item.orderKeys[0], gbNow.key0, sem, cp.orderBy[0].desc, cp.orderBy[0].nullsLast)
					if cmp > 0 || (cmp == 0 && singleOrderBy && partSeq > gbNow.partSeq) {
						lh[li].orderKeys = nil
						continue
					}
				}
				if err := tbl.fillTuple(item.entryIdx, tupScratch, false, &scratch.RowArena); err != nil {
					scratch.RowArena.Reset()
					if errors.Is(err, ErrMemoryLimitExceeded) && contendedSpillBufRes > 0 {
						if flushErr := shedContendedSpillBuf(); flushErr != nil {
							return flushErr
						}
						if retryErr := tbl.fillTuple(item.entryIdx, tupScratch, false, &scratch.RowArena); retryErr != nil {
							scratch.RowArena.Reset()
							return retryErr
						}
					} else {
						return err
					}
				}
				err := encodeRadixTopKItem(contendedSpillWriter, radixTopKItem{
					orderKeys: item.orderKeys,
					row:       tupScratch,
					partSeq:   partSeq,
					entryIdx:  item.entryIdx,
					memBytes:  item.keyBytes + extraBorrowedKeyBytes(item.orderKeys) + tupleOwnedBytes(tupScratch),
				})
				scratch.RowArena.Reset()
				if err != nil {
					return err
				}
				lh[li].orderKeys = nil
			}
			lh = nil
			releaseAllLH()
			threshActive = false
			threshKind = KindMissing
			threshBytes = nil
			hasIntCut = false
			hasDiffCut = false
			contendedSpill = true
			return nil
		}

		for i := 0; i < scanEnd; i++ {
			if i&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
				if i&4095 == 0 && i > 0 && pruneKind != pruneNone && !contendedSpill {
					refreshThresh(loadPinnedGlobalBound())
				}
			}
			if useFlatI64 && i < flatLen {
				if hasIntCut && pruneKind == pruneAggCountStarOnly {
					chunkEnd := (i &^ 4095) + 4096
					if chunkEnd > flatLen {
						chunkEnd = flatLen
					}
					if ob0Desc {
						if intCut >= 0 {
							uCut := uint64(intCut)
							for i < chunkEnd && flat[i].count <= uCut {
								i++
							}
						} else {
							for i < chunkEnd && flat[i].count == 0 {
								i++
							}
						}
					} else {
						if intCut > 0 {
							uCut := uint64(intCut)
							for i < chunkEnd && (flat[i].count == 0 || flat[i].count >= uCut) {
								i++
							}
						} else {
							i = chunkEnd
						}
					}
					if i >= chunkEnd {
						i--
						continue
					}
				} else if flat[i].count == 0 {
					continue
				}
			} else if hasIntCut && !useFlatI64 {
				chunkEnd := (i &^ 4095) + 4096
				if chunkEnd > n {
					chunkEnd = n
				}
				switch pruneKind {
				case pruneAggCountStarOnly:
					if ob0Desc {
						for i < chunkEnd && counts[i] <= intCut {
							i++
						}
					} else {
						for i < chunkEnd && counts[i] >= intCut {
							i++
						}
					}
					if i >= chunkEnd {
						i--
						continue
					}
				case pruneAggCount:
					off := i*numAggs + fastPruneAgg
					if ob0Desc {
						for i < chunkEnd && aggs[off].count <= intCut {
							i++
							off += numAggs
						}
					} else {
						for i < chunkEnd && aggs[off].count >= intCut {
							i++
							off += numAggs
						}
					}
					if i >= chunkEnd {
						i--
						continue
					}
				case pruneAggSumInt:
					off := i*numAggs + fastPruneAgg
					if ob0Desc {
						for i < chunkEnd {
							st := &aggs[off]
							if st.count != 0 && st.hi == st.i64>>63 && st.i64 <= intCut {
								i++
								off += numAggs
								continue
							}
							break
						}
					} else {
						for i < chunkEnd {
							st := &aggs[off]
							if st.count != 0 && st.hi == st.i64>>63 && st.i64 >= intCut {
								i++
								off += numAggs
								continue
							}
							break
						}
					}
					if i >= chunkEnd {
						i--
						continue
					}
				case pruneAggMinMaxInt:
					off := i*numAggs + fastPruneAgg
					if ob0Desc {
						for i < chunkEnd {
							st := &aggs[off]
							if st.count != 0 && st.i64 <= intCut {
								i++
								off += numAggs
								continue
							}
							break
						}
					} else {
						for i < chunkEnd {
							st := &aggs[off]
							if st.count != 0 && st.i64 >= intCut {
								i++
								off += numAggs
								continue
							}
							break
						}
					}
					if i >= chunkEnd {
						i--
						continue
					}
				case pruneAggDiffInt:
					if hasDiffCut && fastPruneMinMaxAB {
						startI := i
						offA := i*numAggs + fastPruneAgg
						offB := i*numAggs + fastPruneAggB
						if ob0Desc {
							for i < chunkEnd {
								stA := &aggs[offA]
								stB := &aggs[offB]
								if stA.count != 0 && stB.count != 0 {
									a, b := stA.i64, stB.i64
									diff := a - b
									if ((a^b)&(a^diff)) >= 0 && diff <= diffCut {
										i++
										offA += numAggs
										offB += numAggs
										continue
									}
								}
								break
							}
						} else {
							for i < chunkEnd {
								stA := &aggs[offA]
								stB := &aggs[offB]
								if stA.count != 0 && stB.count != 0 {
									a, b := stA.i64, stB.i64
									diff := a - b
									if ((a^b)&(a^diff)) >= 0 && diff >= diffCut {
										i++
										offA += numAggs
										offB += numAggs
										continue
									}
								}
								break
							}
						}
						if topKPruneDiffHook != nil {
							prunedDiffCount += int64(i - startI)
						}
						if i >= chunkEnd {
							i--
							continue
						}
					}
				}
			}
			if threshActive {
				switch pruneKind {
				case pruneAggCountStarOnly:
					if threshKind == KindInt64 {
						var v int64
						if useFlatI64 {
							if i == flatLen {
								v = flatNullCount
							} else {
								v = int64(flat[i].count)
							}
						} else {
							v = counts[i]
						}
						if ob0Desc {
							if v < threshI64 || (threshPruneEq && v == threshI64) {
								continue
							}
						} else if v > threshI64 || (threshPruneEq && v == threshI64) {
							continue
						}
					}
				case pruneAggCount:
					if threshKind == KindInt64 {
						v := aggs[i*numAggs+fastPruneAgg].count
						if ob0Desc {
							if v < threshI64 || (threshPruneEq && v == threshI64) {
								continue
							}
						} else if v > threshI64 || (threshPruneEq && v == threshI64) {
							continue
						}
					}
				case pruneAggSumInt:
					st := &aggs[i*numAggs+fastPruneAgg]
					if st.count == 0 {
						if isMongo {
							if pruneInt64(0, false) {
								continue
							}
						} else if pruneInt64(0, true) {
							continue
						}
					} else if st.hi == st.i64>>63 {
						if pruneInt64(st.i64, false) {
							continue
						}
					}
				case pruneAggSumFloat:
					st := &aggs[i*numAggs+fastPruneAgg]
					if st.count == 0 {
						if isMongo {
							if pruneInt64(0, false) {
								continue
							}
						} else if pruneFloat64(0, true) {
							continue
						}
					} else if pruneFloat64(math.Float64frombits(uint64(st.i64)), false) {
						continue
					}
				case pruneAggAvgInt:
					st := &aggs[i*numAggs+fastPruneAgg]
					if st.count == 0 {
						if pruneFloat64(0, true) {
							continue
						}
					} else if st.hi == st.i64>>63 {
						if pruneFloat64(float64(st.i64)/float64(st.count), false) {
							continue
						}
					}
				case pruneAggAvgFloat:
					st := &aggs[i*numAggs+fastPruneAgg]
					if st.count == 0 {
						if pruneFloat64(0, true) {
							continue
						}
					} else if pruneFloat64(math.Float64frombits(uint64(st.i64))/float64(st.count), false) {
						continue
					}
				case pruneAggMinMaxInt:
					st := &aggs[i*numAggs+fastPruneAgg]
					if st.count == 0 {
						if pruneInt64(0, true) {
							continue
						}
					} else if pruneInt64(st.i64, false) {
						continue
					}
				case pruneAggMinMaxFloat:
					st := &aggs[i*numAggs+fastPruneAgg]
					if st.count == 0 {
						if pruneFloat64(0, true) {
							continue
						}
					} else if pruneFloat64(math.Float64frombits(uint64(st.i64)), false) {
						continue
					}
				case pruneAggDiffInt:
					base := i * numAggs
					valA, nullA, okA := readRadixIntAgg(&aggs[base+fastPruneAgg], tbl.plan.aggs[fastPruneAgg], isMongo)
					valB, nullB, okB := readRadixIntAgg(&aggs[base+fastPruneAggB], tbl.plan.aggs[fastPruneAggB], isMongo)
					if okA && okB {
						if nullA || nullB {
							if pruneInt64(0, true) {
								if topKPruneDiffHook != nil {
									prunedDiffCount++
								}
								continue
							}
						} else {
							diff := valA - valB
							if ((valA ^ valB) & (valA ^ diff)) >= 0 {
								if fastPruneDiv == 1 {
									if pruneInt64(diff, false) {
										if topKPruneDiffHook != nil {
											prunedDiffCount++
										}
										continue
									}
								} else if !(fastPruneDiv == -1 && diff == math.MinInt64) {
									if pruneInt64(diff/fastPruneDiv, false) {
										if topKPruneDiffHook != nil {
											prunedDiffCount++
										}
										continue
									}
								}
							}
						}
					}
				case pruneKeyInt0:
					switch tbl.plan.shape {
					case radixShapeInt64:
						if useFlatI64 {
							if i == flatLen {
								if pruneInt64(0, true) {
									continue
								}
							} else if pruneInt64(flat[i].key, false) {
								continue
							}
						} else {
							e := &tbl.entI64[i]
							if pruneInt64(e.key, e.isNull != 0) {
								continue
							}
						}
					case radixShapeInt64Pair:
						e := &tbl.entPair[i]
						if pruneInt64(e.k0, e.nullMask&1 != 0) {
							continue
						}
					case radixShapeInt64String:
						e := &tbl.entI64Str[i]
						if pruneInt64(e.k0, e.nullMask&1 != 0) {
							continue
						}
					case radixShapeInt64Int64String:
						e := &tbl.entI64I64Str[i]
						if pruneInt64(e.k0, e.nullMask&1 != 0) {
							continue
						}
					}
				case pruneKeyInt1:
					switch tbl.plan.shape {
					case radixShapeInt64Pair:
						e := &tbl.entPair[i]
						if pruneInt64(e.k1, e.nullMask&2 != 0) {
							continue
						}
					case radixShapeInt64Int64String:
						e := &tbl.entI64I64Str[i]
						if pruneInt64(e.k1, e.nullMask&2 != 0) {
							continue
						}
					}
				case pruneKeyDateTrunc0:
					switch tbl.plan.shape {
					case radixShapeInt64:
						if useFlatI64 {
							if i == flatLen {
								if pruneDateTruncInt64(0, true) {
									continue
								}
							} else if pruneDateTruncInt64(flat[i].key, false) {
								continue
							}
						} else {
							e := &tbl.entI64[i]
							if pruneDateTruncInt64(e.key, e.isNull != 0) {
								continue
							}
						}
					case radixShapeInt64Pair:
						e := &tbl.entPair[i]
						if pruneDateTruncInt64(e.k0, e.nullMask&1 != 0) {
							continue
						}
					case radixShapeInt64String:
						e := &tbl.entI64Str[i]
						if pruneDateTruncInt64(e.k0, e.nullMask&1 != 0) {
							continue
						}
					case radixShapeInt64Int64String:
						e := &tbl.entI64I64Str[i]
						if pruneDateTruncInt64(e.k0, e.nullMask&1 != 0) {
							continue
						}
					}
				case pruneKeyDateTrunc1:
					switch tbl.plan.shape {
					case radixShapeInt64Pair:
						e := &tbl.entPair[i]
						if pruneDateTruncInt64(e.k1, e.nullMask&2 != 0) {
							continue
						}
					case radixShapeInt64Int64String:
						e := &tbl.entI64I64Str[i]
						if pruneDateTruncInt64(e.k1, e.nullMask&2 != 0) {
							continue
						}
					}
				case pruneKeyStr:
					switch tbl.plan.shape {
					case radixShapeString:
						e := &tbl.entStr[i]
						var sb []byte
						if e.isNull == 0 {
							sb = tbl.entryStrBytes(e.off, e.length, e.isDictRef)
						}
						if pruneStr(sb, e.isNull != 0) {
							continue
						}
					case radixShapeInt64String:
						e := &tbl.entI64Str[i]
						var sb []byte
						if e.nullMask&2 == 0 {
							sb = tbl.entryStrBytes(e.off, e.length, e.isDictRef)
						}
						if pruneStr(sb, e.nullMask&2 != 0) {
							continue
						}
					case radixShapeInt64Int64String:
						e := &tbl.entI64I64Str[i]
						var sb []byte
						if e.nullMask&4 == 0 {
							sb = tbl.entryStrBytes(e.off, e.length, e.isDictRef)
						}
						if pruneStr(sb, e.nullMask&4 != 0) {
							continue
						}
					}
				}
			}

		retryEntry:
			tupFilled := false
			if cp.havingExpr != nil {
				if err := tbl.fillTuple(i, tupScratch, false, &scratch.RowArena); err != nil {
					scratch.RowArena.Reset()
					if errors.Is(err, ErrMemoryLimitExceeded) {
						if contendedSpill && contendedSpillBufRes > 0 {
							if flushErr := shedContendedSpillBuf(); flushErr != nil {
								return flushErr
							}
							goto retryEntry
						}
						if !contendedSpill && c.store != nil && len(lh) > 0 {
							if spillErr := enterContendedSpill(-1, nil, false); spillErr != nil {
								return spillErr
							}
							goto retryEntry
						}
					}
					return err
				}
				tupFilled = true
				ok, err := cp.havingExpr.EvalBool(tupScratch, emptyMeta, &scratch.RowArena, sem)
				if err != nil {
					scratch.RowArena.Reset()
					if errors.Is(err, ErrMemoryLimitExceeded) {
						if contendedSpill && contendedSpillBufRes > 0 {
							if flushErr := shedContendedSpillBuf(); flushErr != nil {
								return flushErr
							}
							goto retryEntry
						}
						if !contendedSpill && c.store != nil && len(lh) > 0 {
							if spillErr := enterContendedSpill(-1, nil, false); spillErr != nil {
								return spillErr
							}
							goto retryEntry
						}
					}
					return err
				}
				if !ok {
					scratch.RowArena.Reset()
					continue
				}
				if !tbl.plan.hasDateTruncKey && !tbl.plan.hasDerivedKeys {
					scratch.RowArena.Reset()
				}
				for oi, ob := range cp.orderBy {
					v, err := ob.expr.Eval(tupScratch, emptyMeta, &scratch.RowArena, sem)
					if err != nil {
						scratch.RowArena.Reset()
						if errors.Is(err, ErrMemoryLimitExceeded) {
							if contendedSpill && contendedSpillBufRes > 0 {
								if flushErr := shedContendedSpillBuf(); flushErr != nil {
									return flushErr
								}
								goto retryEntry
							}
							if !contendedSpill && c.store != nil && len(lh) > 0 {
								if spillErr := enterContendedSpill(-1, nil, false); spillErr != nil {
									return spillErr
								}
								goto retryEntry
							}
						}
						return err
					}
					keyScratch[oi] = v
				}
			} else if allDirectOrder {
				for oi, ob := range cp.orderBy {
					v, err := tbl.readSlotValue(i, ob.expr.slotIdx, &scratch.RowArena)
					if err != nil {
						scratch.RowArena.Reset()
						if errors.Is(err, ErrMemoryLimitExceeded) {
							if contendedSpill && contendedSpillBufRes > 0 {
								if flushErr := shedContendedSpillBuf(); flushErr != nil {
									return flushErr
								}
								goto retryEntry
							}
							if !contendedSpill && c.store != nil && len(lh) > 0 {
								if spillErr := enterContendedSpill(-1, nil, false); spillErr != nil {
									return spillErr
								}
								goto retryEntry
							}
						}
						return err
					}
					keyScratch[oi] = v
				}
			} else {
				if err := tbl.fillTuple(i, tupScratch, false, &scratch.RowArena); err != nil {
					scratch.RowArena.Reset()
					if errors.Is(err, ErrMemoryLimitExceeded) {
						if contendedSpill && contendedSpillBufRes > 0 {
							if flushErr := shedContendedSpillBuf(); flushErr != nil {
								return flushErr
							}
							goto retryEntry
						}
						if !contendedSpill && c.store != nil && len(lh) > 0 {
							if spillErr := enterContendedSpill(-1, nil, false); spillErr != nil {
								return spillErr
							}
							goto retryEntry
						}
					}
					return err
				}
				tupFilled = true
				for oi, ob := range cp.orderBy {
					v, err := ob.expr.Eval(tupScratch, emptyMeta, &scratch.RowArena, sem)
					if err != nil {
						scratch.RowArena.Reset()
						if errors.Is(err, ErrMemoryLimitExceeded) {
							if contendedSpill && contendedSpillBufRes > 0 {
								if flushErr := shedContendedSpillBuf(); flushErr != nil {
									return flushErr
								}
								goto retryEntry
							}
							if !contendedSpill && c.store != nil && len(lh) > 0 {
								if spillErr := enterContendedSpill(-1, nil, false); spillErr != nil {
									return spillErr
								}
								goto retryEntry
							}
						}
						return err
					}
					keyScratch[oi] = v
				}
			}
			if contendedSpill {
				gbNow := loadPinnedGlobalBound()
				beaten := false
				if gbNow != nil && len(keyScratch) > 0 {
					cmp := CompareForSort(keyScratch[0], gbNow.key0, sem, cp.orderBy[0].desc, cp.orderBy[0].nullsLast)
					if cmp > 0 || (cmp == 0 && singleOrderBy && partSeq > gbNow.partSeq) {
						beaten = true
					}
				}
				if !beaten {
					if !tupFilled {
						if err := tbl.fillTuple(i, tupScratch, false, &scratch.RowArena); err != nil {
							scratch.RowArena.Reset()
							if errors.Is(err, ErrMemoryLimitExceeded) && contendedSpillBufRes > 0 {
								if flushErr := shedContendedSpillBuf(); flushErr != nil {
									return flushErr
								}
								goto retryEntry
							}
							return err
						}
					}
					kb := sliceHeaderBytes + orderKeyPayloadBytes(keyScratch)
					if err := encodeRadixTopKItem(contendedSpillWriter, radixTopKItem{
						orderKeys: keyScratch,
						row:       tupScratch,
						partSeq:   partSeq,
						entryIdx:  i,
						memBytes:  kb + extraBorrowedKeyBytes(keyScratch) + tupleOwnedBytes(tupScratch),
					}); err != nil {
						scratch.RowArena.Reset()
						return err
					}
				}
				scratch.RowArena.Reset()
				continue
			}
			if len(lh) < keep {
				kb := sliceHeaderBytes + orderKeyPayloadBytes(keyScratch)
				if len(lh) == cap(lh) {
					nextCap := cap(lh) * 2
					if nextCap == 0 {
						if c.maxMem > 0 {
							nextCap = min(localCap, 64)
						} else {
							nextCap = localCap
						}
					}
					if nextCap > localCap {
						nextCap = localCap
					}
					if nextCap < len(lh)+1 {
						nextCap = len(lh) + 1
					}
					newSliceBytes := int64(nextCap) * localTopKStructBytes
					if !reserveLH(newSliceBytes) {
						if ctx != nil && ctx.Err() != nil {
							scratch.RowArena.Reset()
							return ctx.Err()
						}
						if err := enterContendedSpill(i, keyScratch, tupFilled); err != nil {
							scratch.RowArena.Reset()
							return err
						}
						continue
					}
					next := make([]localTopK, len(lh), nextCap)
					copy(next, lh)
					oldCapBytes := lhCapBytes
					lh = next
					lhCapBytes = newSliceBytes
					if oldCapBytes > 0 {
						refundLH(oldCapBytes)
					}
				}
				if !reserveLH(kb) {
					if ctx != nil && ctx.Err() != nil {
						scratch.RowArena.Reset()
						return ctx.Err()
					}
					if err := enterContendedSpill(i, keyScratch, tupFilled); err != nil {
						scratch.RowArena.Reset()
						return err
					}
					continue
				}
				owned := make([]Value, len(cp.orderBy))
				if borrowOrderKeys {
					copy(owned, keyScratch)
				} else {
					for oi := range owned {
						owned[oi] = CloneValueOwned(keyScratch[oi])
					}
				}
				if !allDirectOrder || cp.havingExpr != nil || tbl.plan.hasDerivedKeys || tbl.plan.hasDateTruncKey {
					scratch.RowArena.Reset()
				}
				lhMem += kb
				if c.maxMem > 0 && lhMem > c.maxMem {
					return ErrMemoryLimitExceeded
				}
				lh = append(lh, localTopK{entryIdx: i, orderKeys: owned, keyBytes: kb})
				idx := len(lh) - 1
				for idx > 0 {
					p := (idx - 1) / 2
					if !worse(idx, p) {
						break
					}
					lh[idx], lh[p] = lh[p], lh[idx]
					idx = p
				}
				if len(lh) == keep && pruneKind != pruneNone {
					refreshThresh(loadPinnedGlobalBound())
				}
				continue
			}
			if c.compareTopK(keyScratch, partSeq, i, lh[0].orderKeys, partSeq, lh[0].entryIdx) < 0 {
				newPayload := orderKeyPayloadBytes(keyScratch)
				oldPayload := lh[0].keyBytes - sliceHeaderBytes
				if oldPayload < 0 {
					oldPayload = 0
				}
				newKB := sliceHeaderBytes + newPayload
				// Reserve replacement payload BEFORE overwriting/cloning into
				// the reused slice so peak concurrent live bytes stay within
				// the shared budget, then refund the replaced payload after.
				if newPayload > 0 && !reserveLH(newPayload) {
					if ctx != nil && ctx.Err() != nil {
						scratch.RowArena.Reset()
						return ctx.Err()
					}
					if err := enterContendedSpill(i, keyScratch, tupFilled); err != nil {
						scratch.RowArena.Reset()
						return err
					}
					continue
				}
				owned := lh[0].orderKeys
				if borrowOrderKeys {
					copy(owned, keyScratch)
				} else {
					for oi := range owned {
						owned[oi] = CloneValueOwned(keyScratch[oi])
					}
				}
				if !allDirectOrder || cp.havingExpr != nil || tbl.plan.hasDerivedKeys || tbl.plan.hasDateTruncKey {
					scratch.RowArena.Reset()
				}
				if oldPayload > 0 {
					refundLH(oldPayload)
				}
				lhMem += newKB - lh[0].keyBytes
				if c.maxMem > 0 && lhMem > c.maxMem {
					return ErrMemoryLimitExceeded
				}
				lh[0] = localTopK{entryIdx: i, orderKeys: owned, keyBytes: newKB}
				hn := len(lh)
				idx := 0
				for {
					l := 2*idx + 1
					if l >= hn {
						break
					}
					best := l
					if r := l + 1; r < hn && worse(r, l) {
						best = r
					}
					if !worse(best, idx) {
						break
					}
					lh[idx], lh[best] = lh[best], lh[idx]
					idx = best
				}
				if pruneKind != pruneNone {
					refreshThresh(loadPinnedGlobalBound())
				}
			} else if !allDirectOrder || cp.havingExpr != nil || tbl.plan.hasDerivedKeys || tbl.plan.hasDateTruncKey {
				scratch.RowArena.Reset()
			}
		}
		if contendedSpill {
			if contendedSpillBuf != nil {
				if err := contendedSpillBuf.Flush(); err != nil {
					return err
				}
			}
			releaseContendedSpillWriter()
			if err := contendedSpillFile.Close(); err != nil {
				contendedSpillFile = nil
				return err
			}
			contendedSpillFile = nil
			if onTableDone != nil {
				selfHolders, selfHeldBytes = onTableDone()
			}
			if scratch != nil {
				scratch.RowArena.Release()
			}
			unpinGlobalBound()
			return c.replaySpilledTopKWinners(ctx, contendedSpillPath, selfHolders, selfHeldBytes)
		}
		if len(lh) == 0 {
			return nil
		}
		materializeOrderKeys := func(keys []Value) []Value {
			if !borrowOrderKeys {
				return keys
			}
			for oi := range keys {
				if orderKeyIsTableBacked(oi) {
					keys[oi] = CloneValueOwned(keys[oi])
				}
			}
			return keys
		}
		// Final check against the latest global bound before materializing owned
		// tuples so entries already beaten by other partitions skip allocation.
		gbFinal := loadPinnedGlobalBound()
		if c.maxMem > 0 {
			// tryMaterializeWinner reserves the full owned row + borrowed key
			// cost BEFORE cloning so derived keys / exact SUM string payloads
			// never allocate uncharged owned rows. Returns ok=false when the
			// budget cannot accommodate the winner so callers spill directly.
			needsDynamicRowSizing := tbl.plan.hasDerivedKeys || tbl.plan.hasDateTruncKey || tbl.exactSumStr
			tryMaterializeWinner := func(entryIdx int, extraKeyB int64) (row []Value, matCharge int64, actualRowBytes int64, ok bool, err error) {
				if needsDynamicRowSizing {
					if err := tbl.fillTuple(entryIdx, tupScratch, false, &scratch.RowArena); err != nil {
						scratch.RowArena.Reset()
						return nil, 0, 0, false, err
					}
					exactRowBytes := tupleOwnedBytes(tupScratch)
					matNeed := extraKeyB + exactRowBytes
					if !c.tryReserveActiveMem(matNeed) {
						scratch.RowArena.Reset()
						return nil, 0, 0, false, nil
					}
					ownedRow := make([]Value, len(tupScratch))
					for k := range tupScratch {
						ownedRow[k] = CloneValueOwned(tupScratch[k])
					}
					scratch.RowArena.Reset()
					return ownedRow, matNeed, exactRowBytes, true, nil
				}
				rowBound := tbl.entryOwnedBytesBound(entryIdx)
				matReserve := extraKeyB + rowBound
				if !c.tryReserveActiveMem(matReserve) {
					return nil, 0, 0, false, nil
				}
				ownedRow, matErr := tbl.materializeEntryOwned(entryIdx, &scratch.RowArena)
				if matErr != nil {
					c.releaseActiveMem(matReserve)
					c.broadcastMemReleased()
					return nil, 0, 0, false, matErr
				}
				exactRowBytes := tupleOwnedBytes(ownedRow)
				actualMat := extraKeyB + exactRowBytes
				if matReserve > actualMat {
					c.releaseActiveMem(matReserve - actualMat)
					c.broadcastMemReleased()
					return ownedRow, actualMat, exactRowBytes, true, nil
				}
				if actualMat > matReserve {
					if !c.tryReserveActiveMem(actualMat - matReserve) {
						c.releaseActiveMem(matReserve)
						c.broadcastMemReleased()
						return nil, 0, 0, false, nil
					}
					return ownedRow, actualMat, exactRowBytes, true, nil
				}
				return ownedRow, matReserve, exactRowBytes, true, nil
			}
			// Stream one materialized winner at a time first, reserving a
			// conservative bound for the owned row BEFORE materializing it. If
			// reserving or pushing hits ErrMemoryLimitExceeded while tbl is
			// still live, buffer or spill remaining winners without uncharged
			// owned copies, release tbl via onTableDone, and replay cleanly.
			for li, item := range lh {
				if gbFinal != nil && len(item.orderKeys) > 0 {
					cmp := CompareForSort(item.orderKeys[0], gbFinal.key0, sem, cp.orderBy[0].desc, cp.orderBy[0].nullsLast)
					if cmp > 0 || (cmp == 0 && singleOrderBy && partSeq > gbFinal.partSeq) {
						lh[li].orderKeys = nil
						refundLH(item.keyBytes)
						continue
					}
				}
				extraKeyB := extraBorrowedKeyBytes(item.orderKeys)
				var (
					hasFirstMat bool
					firstW      radixTopKItem
					firstRes    int64
				)
				row, matCharge, actualRowBytes, matOK, matErr := tryMaterializeWinner(item.entryIdx, extraKeyB)
				if matErr != nil {
					return matErr
				}
				if matOK {
					actualMat := extraKeyB + actualRowBytes
					keyTransfer := min(item.keyBytes, lhReserved)
					lhReserved -= keyTransfer
					ownedKeys := materializeOrderKeys(item.orderKeys)
					lh[li].orderKeys = nil
					itemRes := keyTransfer + matCharge
					w := radixTopKItem{
						orderKeys: ownedKeys,
						row:       row,
						partSeq:   partSeq,
						entryIdx:  item.entryIdx,
						memBytes:  item.keyBytes + actualMat,
					}
					c.mu.Lock()
					pushErr := c.pushGlobalTopKFromReservedLocked(w, &itemRes)
					c.mu.Unlock()
					if pushErr == nil {
						if itemRes > 0 {
							c.releaseActiveMem(itemRes)
							c.broadcastMemReleased()
						}
						gbFinal = loadPinnedGlobalBound()
						continue
					}
					if !errors.Is(pushErr, ErrMemoryLimitExceeded) || onTableDone == nil {
						if itemRes > 0 {
							c.releaseActiveMem(itemRes)
							c.broadcastMemReleased()
						}
						return pushErr
					}
					hasFirstMat = true
					firstW = w
					firstRes = itemRes
				} else if onTableDone == nil {
					return ErrMemoryLimitExceeded
				}

				remCount := len(lh) - li
				sliceBytes := int64(remCount) * radixTopKItemStructBytes
				var winnersReserved int64
				winnersHeld := false
				releaseWinners := func() {
					if firstRes > 0 {
						c.releaseActiveMem(firstRes)
						c.broadcastMemReleased()
						firstRes = 0
					}
					if winnersHeld {
						c.releaseActiveMemHolder(winnersReserved)
						winnersReserved = 0
						winnersHeld = false
					}
				}
				defer releaseWinners()

				var remWinners []radixTopKItem
				spilledWinners := false
				var spillPath string
				var spillFile *os.File
				var spillBuf *bufio.Writer
				var spillWriter io.Writer
				var spillWriterReserved int64
				prevExtraHeldFn := extraHeldFn
				extraHeldFn = func() (int32, int64) {
					var h int32
					var b int64
					if prevExtraHeldFn != nil {
						h, b = prevExtraHeldFn()
					}
					if winnersHeld {
						h++
						b += winnersReserved
					}
					b += firstRes + spillWriterReserved
					return h, b
				}
				defer func() {
					extraHeldFn = prevExtraHeldFn
				}()
				releaseSpillWriter := func() {
					spillBuf = nil
					spillWriter = nil
					if spillWriterReserved > 0 {
						c.releaseActiveMem(spillWriterReserved)
						c.broadcastMemReleased()
						spillWriterReserved = 0
					}
				}
				shedSpillWriterBuf := func() error {
					if spillBuf != nil {
						if err := spillBuf.Flush(); err != nil {
							return err
						}
						spillBuf = nil
					}
					if spillFile != nil {
						spillWriter = spillFile
					}
					if spillWriterReserved > 0 {
						c.releaseActiveMem(spillWriterReserved)
						c.broadcastMemReleased()
						spillWriterReserved = 0
					}
					return nil
				}
				// Stream an entry straight from tbl into the spill file via
				// zero-copy tupScratch without allocating an owned row copy.
				// If RowArena hits the budget while the optional spill writer
				// buffer is still charged, flush & shed the buffer and retry once.
				spillEntryDirect := func(item localTopK) error {
					if err := tbl.fillTuple(item.entryIdx, tupScratch, false, &scratch.RowArena); err != nil {
						scratch.RowArena.Release()
						if !errors.Is(err, ErrMemoryLimitExceeded) || spillWriterReserved == 0 {
							return err
						}
						if sErr := shedSpillWriterBuf(); sErr != nil {
							return sErr
						}
						if err2 := tbl.fillTuple(item.entryIdx, tupScratch, false, &scratch.RowArena); err2 != nil {
							scratch.RowArena.Reset()
							return err2
						}
					}
					err := encodeRadixTopKItem(spillWriter, radixTopKItem{
						orderKeys: item.orderKeys,
						row:       tupScratch,
						partSeq:   partSeq,
						entryIdx:  item.entryIdx,
						memBytes:  item.keyBytes + extraBorrowedKeyBytes(item.orderKeys) + tupleOwnedBytes(tupScratch),
					})
					scratch.RowArena.Reset()
					return err
				}
				startSpillWinners := func() error {
					if c.store == nil {
						return ErrMemoryLimitExceeded
					}
					c.store.spillMu.Lock()
					spillDir, dirErr := c.store.ensureSpillDirLocked()
					c.store.spillMu.Unlock()
					if dirErr != nil {
						return dirErr
					}
					f, createErr := os.CreateTemp(spillDir, "topk_winners_*.bin")
					if createErr != nil {
						return createErr
					}
					spillPath = f.Name()
					spillFile = f
					// Reserve the writer buffer from the shared budget before
					// constructing it; if no headroom remains, write directly
					// to the file with zero extra heap allocation.
					writerBufBytes := int64(4096)
					if c.maxMem > 0 && c.maxMem <= 256<<10 {
						writerBufBytes = 512
					}
					if c.maxMem <= 0 || c.tryReserveActiveMem(writerBufBytes) {
						if c.maxMem > 0 {
							spillWriterReserved = writerBufBytes
						}
						spillBuf = bufio.NewWriterSize(f, int(writerBufBytes))
						spillWriter = spillBuf
					} else {
						spillWriter = f
					}
					spilledWinners = true
					for _, prev := range remWinners {
						if err := encodeRadixTopKItem(spillWriter, prev); err != nil {
							return err
						}
					}
					remWinners = nil
					if winnersHeld {
						c.releaseActiveMemHolder(winnersReserved)
						winnersReserved = 0
						winnersHeld = false
					}
					return nil
				}
				defer func() {
					releaseSpillWriter()
					if spillFile != nil {
						_ = spillFile.Close()
					}
					if spillPath != "" {
						_ = os.Remove(spillPath)
					}
				}()

				if hasFirstMat {
					if c.tryReserveActiveMemHeld(sliceBytes) {
						winnersHeld = true
						winnersReserved = sliceBytes + firstRes
						firstRes = 0
						remWinners = make([]radixTopKItem, 1, remCount)
						remWinners[0] = firstW
					} else {
						if err := startSpillWinners(); err != nil {
							return err
						}
						if err := encodeRadixTopKItem(spillWriter, firstW); err != nil {
							return err
						}
						if firstRes > 0 {
							c.releaseActiveMem(firstRes)
							c.broadcastMemReleased()
							firstRes = 0
						}
					}
				} else {
					if err := startSpillWinners(); err != nil {
						return err
					}
					if err := spillEntryDirect(item); err != nil {
						return err
					}
					lh[li].orderKeys = nil
					refundLH(item.keyBytes)
				}

				gbFinal = loadPinnedGlobalBound()
				for ri := li + 1; ri < len(lh); ri++ {
					remItem := lh[ri]
					if gbFinal != nil && len(remItem.orderKeys) > 0 {
						cmp := CompareForSort(remItem.orderKeys[0], gbFinal.key0, sem, cp.orderBy[0].desc, cp.orderBy[0].nullsLast)
						if cmp > 0 || (cmp == 0 && singleOrderBy && partSeq > gbFinal.partSeq) {
							lh[ri].orderKeys = nil
							refundLH(remItem.keyBytes)
							continue
						}
					}
					if spilledWinners {
						if err := spillEntryDirect(remItem); err != nil {
							return err
						}
						lh[ri].orderKeys = nil
						refundLH(remItem.keyBytes)
						continue
					}
					remExtraKeyB := extraBorrowedKeyBytes(remItem.orderKeys)
					remRow, remMatCharge, actualRemRowBytes, remOK, matErr := tryMaterializeWinner(remItem.entryIdx, remExtraKeyB)
					if matErr != nil {
						return matErr
					}
					if remOK {
						actualRemMat := remExtraKeyB + actualRemRowBytes
						keyTransfer := min(remItem.keyBytes, lhReserved)
						lhReserved -= keyTransfer
						ownedRemKeys := materializeOrderKeys(remItem.orderKeys)
						lh[ri].orderKeys = nil
						winnersReserved += keyTransfer + remMatCharge
						remWinners = append(remWinners, radixTopKItem{
							orderKeys: ownedRemKeys,
							row:       remRow,
							partSeq:   partSeq,
							entryIdx:  remItem.entryIdx,
							memBytes:  remItem.keyBytes + actualRemMat,
						})
						continue
					}
					if err := startSpillWinners(); err != nil {
						return err
					}
					if err := spillEntryDirect(remItem); err != nil {
						return err
					}
					lh[ri].orderKeys = nil
					refundLH(remItem.keyBytes)
				}

				// All surviving entries are now either in remWinners or spilled to
				// disk: drop lh and release its slice reservation BEFORE releasing
				// tbl and retrying global Top-K insertion.
				lh = nil
				releaseAllLH()

				if spilledWinners {
					if spillBuf != nil {
						if err := spillBuf.Flush(); err != nil {
							return err
						}
					}
					releaseSpillWriter()
					if err := spillFile.Close(); err != nil {
						spillFile = nil
						return err
					}
					spillFile = nil
					// Release tbl and consumed partition chunks BEFORE streaming
					// winners back, refreshing remaining selfHolders/selfHeldBytes.
					selfHolders, selfHeldBytes = onTableDone()
					if scratch != nil {
						scratch.RowArena.Release()
					}
					unpinGlobalBound()
					return c.replaySpilledTopKWinners(ctx, spillPath, selfHolders, selfHeldBytes)
				}

				selfHolders, selfHeldBytes = onTableDone()
				if scratch != nil {
					scratch.RowArena.Release()
				}
				c.mu.Lock()
				for idx := range remWinners {
					rw := remWinners[idx]
					// Transfer ONLY this winner's payload reservation so global
					// Top-K heap growth is checked separately against the shared
					// budget while remWinners and later winners remain live.
					itemRes := min(rw.memBytes, winnersReserved)
					winnersReserved -= itemRes
					if err := c.pushGlobalTopKFromReservedLocked(rw, &itemRes); err != nil {
						winnersReserved += itemRes
						c.mu.Unlock()
						if !errors.Is(err, ErrMemoryLimitExceeded) || c.store == nil {
							return err
						}
						// Global heap growth could not fit while remWinners and
						// remaining buffered winners stayed in RAM: spill only
						// the failed winner and unprocessed suffix, release all
						// buffered reservations, and stream them back from disk.
						remWinners = remWinners[idx:]
						if sErr := startSpillWinners(); sErr != nil {
							return sErr
						}
						if spillBuf != nil {
							if fErr := spillBuf.Flush(); fErr != nil {
								return fErr
							}
						}
						releaseSpillWriter()
						if cErr := spillFile.Close(); cErr != nil {
							spillFile = nil
							return cErr
						}
						spillFile = nil
						if scratch != nil {
							scratch.RowArena.Release()
						}
						unpinGlobalBound()
						return c.replaySpilledTopKWinners(ctx, spillPath, selfHolders, selfHeldBytes)
					}
					remWinners[idx] = radixTopKItem{}
					if itemRes > 0 {
						c.releaseActiveMem(itemRes)
						c.broadcastMemReleased()
					}
				}
				c.mu.Unlock()
				return nil
			}
			return nil
		}
		winners := make([]radixTopKItem, 0, len(lh))
		for _, item := range lh {
			if gbFinal != nil && len(item.orderKeys) > 0 {
				cmp := CompareForSort(item.orderKeys[0], gbFinal.key0, sem, cp.orderBy[0].desc, cp.orderBy[0].nullsLast)
				if cmp > 0 || (cmp == 0 && singleOrderBy && partSeq > gbFinal.partSeq) {
					continue
				}
			}
			row, err := tbl.materializeEntryOwned(item.entryIdx, &scratch.RowArena)
			if err != nil {
				return err
			}
			extraKeyB := extraBorrowedKeyBytes(item.orderKeys)
			winners = append(winners, radixTopKItem{
				orderKeys: materializeOrderKeys(item.orderKeys),
				row:       row,
				partSeq:   partSeq,
				entryIdx:  item.entryIdx,
				memBytes:  item.keyBytes + extraKeyB + tupleOwnedBytes(row),
			})
		}
		if len(winners) == 0 {
			return nil
		}
		c.mu.Lock()
		for _, w := range winners {
			if err := c.pushGlobalTopKLocked(w); err != nil {
				c.mu.Unlock()
				return err
			}
		}
		c.mu.Unlock()
		return nil

	default: // radixOutAll
		if c.useSink {
			for i := 0; i < scanEnd; i++ {
				if i&1023 == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				if useFlatI64 && i < flatLen && flat[i].count == 0 {
					continue
				}
				if cp.havingExpr != nil {
					if err := tbl.fillTuple(i, tupScratch, false, &scratch.RowArena); err != nil {
						scratch.RowArena.Reset()
						return err
					}
					ok, err := cp.havingExpr.EvalBool(tupScratch, emptyMeta, &scratch.RowArena, cp.opts.NullSemantics)
					scratch.RowArena.Reset()
					if err != nil {
						return err
					}
					if !ok {
						continue
					}
				}
				vals := make([]Value, numCols)
				if err := tbl.fillTuple(i, vals, true, &scratch.RowArena); err != nil {
					scratch.RowArena.Reset()
					return err
				}
				scratch.RowArena.Reset()
				outVals := vals
				if len(cp.postProject) > 0 {
					outVals = make([]Value, len(cp.postProject))
					for pi, pp := range cp.postProject {
						v, err := pp.expr.Eval(vals, emptyMeta, &scratch.RowArena, cp.opts.NullSemantics)
						scratch.RowArena.Reset()
						if err != nil {
							return err
						}
						outVals[pi] = CloneValueOwned(v)
					}
				}
				c.mu.Lock()
				if c.sinkErr != nil {
					err := c.sinkErr
					c.mu.Unlock()
					return err
				}
				c.sinkRows.Add(1)
				err := cp.opts.GroupRowSink(Row{Columns: cp.outputCols, Values: outVals})
				if err != nil {
					c.sinkErr = err
				}
				c.mu.Unlock()
				if err != nil {
					return err
				}
			}
			return nil
		}
		var (
			local         [][]Value
			localMem      int64
			localReserved int64
			localHeld     bool
		)
		if c.maxMem <= 0 {
			initCap := min(n, 1024)
			local = make([][]Value, 0, initCap)
			localMem += int64(initCap) * rowSliceHdrBytes
		}
		defer func() {
			if localHeld {
				c.releaseActiveMemHolder(localReserved)
			} else if localReserved > 0 {
				c.releaseActiveMem(localReserved)
			}
		}()
		extraHeldFn = func() (int32, int64) {
			if localHeld {
				return 1, localReserved
			}
			return 0, localReserved
		}
		reserveLocal := func(delta int64) bool {
			if c.maxMem <= 0 || delta <= 0 {
				return true
			}
			tryNow := func() bool {
				if !localHeld {
					if c.tryReserveActiveMemHeld(delta) {
						localHeld = true
						localReserved += delta
						return true
					}
					return false
				}
				if c.tryReserveActiveMem(delta) {
					localReserved += delta
					return true
				}
				return false
			}
			if tryNow() {
				return true
			}
			if scratch != nil && scratch.RowArena.AllocatedBytes() > 0 && scratch.RowArena.UsedBytes() == 0 {
				scratch.RowArena.Release()
				if tryNow() {
					return true
				}
			}
			aHolders := int32(0)
			if arenaHeldFlag {
				aHolders = 1
			}
			if !localHeld {
				if c.acquireActiveMemWait(ctx, delta, selfHolders+aHolders, selfHeldBytes+arenaHeldBytes) {
					localHeld = true
					localReserved += delta
					return true
				}
				return false
			}
			if c.acquireActiveMemDeltaWait(ctx, delta, selfHolders+aHolders+1, selfHeldBytes+arenaHeldBytes+localReserved) {
				localReserved += delta
				return true
			}
			return false
		}
		refundLocal := func(delta int64) {
			if c.maxMem <= 0 || delta <= 0 || localReserved <= 0 {
				return
			}
			rel := min(delta, localReserved)
			localReserved -= rel
			c.releaseActiveMem(rel)
			c.broadcastMemReleased()
		}
		needsDynamicRowSizing := tbl.plan.hasDerivedKeys || tbl.plan.hasDateTruncKey || tbl.exactSumStr
		rowSlotBytes := int64(numCols) * valueElemSize
		var valSlab []Value
		slabPos := 0
		emitted := 0
		maxSlabRows := 256
		if c.maxMem > 0 {
			maxSlabRows = 16
		}
		deferredArenaIdx := -1
		entryDominatesStrArena := func(entryIdx int) bool {
			if c.maxMem <= 0 || tbl.zeroCopyChunks || !tbl.plan.hasStrKey || len(tbl.strArena) == 0 ||
				tbl.plan.hasDerivedKeys || tbl.plan.hasDateTruncKey || tbl.exactSumStr ||
				tbl.sharedBudget != c || tbl.sharedReserved <= int64(cap(tbl.strArena)) {
				return false
			}
			var isNull, isDictRef uint8
			var length uint32
			switch tbl.plan.shape {
			case radixShapeString:
				e := &tbl.entStr[entryIdx]
				isNull, isDictRef, length = e.isNull, e.isDictRef, e.length
			case radixShapeInt64String:
				e := &tbl.entI64Str[entryIdx]
				if e.nullMask&2 != 0 {
					isNull = 1
				}
				isDictRef, length = e.isDictRef, e.length
			case radixShapeInt64Int64String:
				e := &tbl.entI64I64Str[entryIdx]
				if e.nullMask&4 != 0 {
					isNull = 1
				}
				isDictRef, length = e.isDictRef, e.length
			default:
				return false
			}
			return isNull == 0 && isDictRef == 0 && int(length)*2 > cap(tbl.strArena)
		}
		for i := 0; i < scanEnd; i++ {
			if i&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			if useFlatI64 && i < flatLen && flat[i].count == 0 {
				continue
			}
			if cp.havingExpr != nil {
				if err := tbl.fillTuple(i, tupScratch, false, &scratch.RowArena); err != nil {
					scratch.RowArena.Reset()
					return err
				}
				ok, err := cp.havingExpr.EvalBool(tupScratch, emptyMeta, &scratch.RowArena, cp.opts.NullSemantics)
				scratch.RowArena.Reset()
				if err != nil {
					return err
				}
				if !ok {
					emitted++
					continue
				}
			}
			needNewSlab := slabPos+numCols > len(valSlab)
			var (
				slabRows    int
				slabBytes   int64
				estExtra    int64
				preReserved int64
			)
			if needNewSlab {
				slabRows = n - emitted
				if slabRows < 1 {
					slabRows = 1
				}
				if slabRows > maxSlabRows {
					slabRows = maxSlabRows
				}
			}
			if c.maxMem > 0 {
				var estRowTotal int64
				if needsDynamicRowSizing {
					if err := tbl.fillTuple(i, tupScratch, false, &scratch.RowArena); err != nil {
						scratch.RowArena.Reset()
						return err
					}
					estRowTotal = tupleOwnedBytes(tupScratch)
					scratch.RowArena.Reset()
				} else {
					estRowTotal = tbl.entryOwnedBytesBound(i)
				}
				estExtra = estRowTotal - rowSlotBytes
				if estExtra < 0 {
					estExtra = 0
				}
				if needNewSlab {
					// When headroom is tight, shrink slabRows down to fit the
					// remaining budget (at least 1 row) so unused tail slots
					// cannot cause a spurious OOM.
					if slabRows > 1 && rowSlotBytes > 0 {
						used := c.liveStoreBytes() + c.pinnedDictMem + c.activeHTMem.Load() + c.collectedMemAtomic.Load()
						avail := c.maxMem - used
						if int64(slabRows)*rowSlotBytes+estExtra > avail {
							fit := int((avail - estExtra) / rowSlotBytes)
							if fit < 1 {
								fit = 1
							}
							if fit < slabRows {
								slabRows = fit
							}
						}
					}
					slabBytes = int64(slabRows) * rowSlotBytes
				}
				preReserved = slabBytes + estExtra
				if !reserveLocal(preReserved) {
					if ctx != nil && ctx.Err() != nil {
						return ctx.Err()
					}
					// If this single wide string dominates tbl.strArena (>50% of cap),
					// defer it until all other entries have been copied out, then
					// transfer ownership of tbl.strArena directly to this row without
					// holding two copies simultaneously.
					if deferredArenaIdx < 0 && entryDominatesStrArena(i) {
						deferredArenaIdx = i
						emitted++
						continue
					}
					return ErrMemoryLimitExceeded
				}
			}
			if needNewSlab {
				valSlab = make([]Value, slabRows*numCols)
				slabPos = 0
				localMem += slabBytes
			}
			emitted++
			row := valSlab[slabPos : slabPos+numCols : slabPos+numCols]
			slabPos += numCols
			if err := tbl.fillTuple(i, row, true, &scratch.RowArena); err != nil {
				scratch.RowArena.Reset()
				if preReserved > 0 {
					refundLocal(preReserved)
				}
				return err
			}
			if tbl.plan.hasDerivedKeys || tbl.plan.hasDateTruncKey {
				scratch.RowArena.Reset()
			}
			actualRowBytes := tupleOwnedBytes(row)
			if c.maxMem > 0 {
				actualExtra := actualRowBytes - rowSlotBytes
				if actualExtra < 0 {
					actualExtra = 0
				}
				if estExtra > actualExtra {
					refundLocal(estExtra - actualExtra)
				} else if actualExtra > estExtra {
					if !reserveLocal(actualExtra - estExtra) {
						if ctx != nil && ctx.Err() != nil {
							return ctx.Err()
						}
						return ErrMemoryLimitExceeded
					}
				}
				localMem += actualExtra
			} else {
				localMem += actualRowBytes
			}
			if !appendBudgetedRow(&local, n, row, reserveLocal, refundLocal, &localMem) {
				if ctx != nil && ctx.Err() != nil {
					return ctx.Err()
				}
				return ErrMemoryLimitExceeded
			}
		}
		if deferredArenaIdx >= 0 {
			needNewSlab := slabPos+numCols > len(valSlab)
			var slabBytes int64
			if needNewSlab {
				slabBytes = rowSlotBytes
				if !reserveLocal(slabBytes) {
					if ctx != nil && ctx.Err() != nil {
						return ctx.Err()
					}
					return ErrMemoryLimitExceeded
				}
				valSlab = make([]Value, numCols)
				slabPos = 0
				localMem += slabBytes
			}
			row := valSlab[slabPos : slabPos+numCols : slabPos+numCols]
			slabPos += numCols
			arenaCap := int64(cap(tbl.strArena))
			if err := tbl.fillTuple(deferredArenaIdx, row, false, &scratch.RowArena); err != nil {
				scratch.RowArena.Reset()
				if slabBytes > 0 {
					refundLocal(slabBytes)
				}
				return err
			}
			// Detach tbl.strArena and atomically transfer its reservation into
			// localReserved/localMem so the retained backing array stays fully
			// accounted without allocating a second copy of the wide string.
			tbl.strArena = nil
			tbl.sharedReserved -= arenaCap
			localReserved += arenaCap
			localMem += arenaCap
			if !appendBudgetedRow(&local, n, row, reserveLocal, refundLocal, &localMem) {
				if ctx != nil && ctx.Err() != nil {
					return ctx.Err()
				}
				return ErrMemoryLimitExceeded
			}
		}
		if len(local) > 0 {
			c.mu.Lock()
			c.partRows = append(c.partRows, radixPartChunkRows{partSeq: partSeq, rows: local})
			c.mu.Unlock()
			c.commitCollectedMem(localReserved, localHeld, localMem)
			localReserved = 0
			localHeld = false
		}
		return nil
	}
}

// ---------------------------------------------------------------------------
// Phase 1 batch ingestion helpers
// ---------------------------------------------------------------------------

func batchMatchesRadixPlan(batch *collections.ProjectedColumnBatch, plan *radixGroupByPlan) bool {
	n := batch.Rows
	for i := 0; i < plan.numIntKeys; i++ {
		src := plan.intKeys[i]
		if src.colSlot < 0 || src.colSlot >= len(batch.Columns) {
			return false
		}
		c := &batch.Columns[src.colSlot]
		if src.isComputed() {
			if src.isStrComputed() {
				if !stringColReady(c, n) {
					return false
				}
			} else if c.Kind != collections.ProjectedColumnInt64 || len(c.Int64s) != n {
				return false
			}
		} else {
			if c.Kind != collections.ProjectedColumnInt64 || len(c.Int64s) != n {
				return false
			}
		}
	}
	if plan.hasStrKey {
		if plan.strKeySlot < 0 || plan.strKeySlot >= len(batch.Columns) {
			return false
		}
		if !stringColReady(&batch.Columns[plan.strKeySlot], n) {
			return false
		}
	}
	for _, inp := range plan.aggInputs {
		if inp.colSlot < 0 || inp.colSlot >= len(batch.Columns) {
			return false
		}
		c := &batch.Columns[inp.colSlot]
		if inp.needVal {
			if inp.isFloat {
				if c.Kind != collections.ProjectedColumnFloat64 || len(c.Float64s) != n {
					return false
				}
			} else {
				if c.Kind != collections.ProjectedColumnInt64 || len(c.Int64s) != n {
					return false
				}
			}
		}
	}
	return true
}

func radixDictLen(c *collections.ProjectedColumnSlice) int {
	if c.DictBytes != nil {
		return len(c.DictBytes)
	}
	if len(c.DictOffsets) > 1 {
		return len(c.DictOffsets) - 1
	}
	if c.Dict != nil {
		return len(c.Dict)
	}
	return 0
}

func radixDictEntry(c *collections.ProjectedColumnSlice, code uint32) (sb []byte, ss string, useStr bool) {
	if c.DictBytes != nil {
		return c.DictBytes[code], "", false
	}
	if len(c.DictOffsets) > 1 {
		return c.DictArena[c.DictOffsets[code]:c.DictOffsets[code+1]], "", false
	}
	return nil, c.Dict[code], true
}

func stringColReady(c *collections.ProjectedColumnSlice, n int) bool {
	if c.Kind != collections.ProjectedColumnString {
		return false
	}
	if c.DictBytes != nil || len(c.DictOffsets) > 1 || c.Dict != nil {
		return len(c.DictCodesU32) == n || len(c.DictCodes) == n
	}
	return len(c.Strings) == n
}

type radixHoistedIntKey struct {
	int64s           []int64
	valid            []bool
	missing          []bool
	dictCodes        []int64
	dictCodesU32     []uint32
	lutVals          []int64
	lutNulls         []uint8
	dictBytes        [][]byte
	dictArena        []byte
	dictOffsets      []uint32
	dict             []string
	strings          []string
	extractField     extractFieldKind
	extractTransform radixExtractIntTransform
	dateTruncUnit    dateTruncUnit
	intExpr          *cb1b11IntExpr
	strKind          uint8 // 0 = DictBytes, 1 = FlatDict, 2 = Dict, 3 = Strings
	hasNull          bool
	isExtract        bool
	isDateTrunc      bool
	hasLUT           bool
	isStrExtract     bool
	isStrDateTrunc   bool
	isStrIntExpr     bool
	fallback         bool
}

func hoistRadixIntKey(
	c *collections.ProjectedColumnSlice,
	src radixIntKeySource,
	hasLUT bool,
	lutVals []int64,
	lutNulls []uint8,
) radixHoistedIntKey {
	var strKind uint8 = 3
	if c.DictBytes != nil {
		strKind = 0
	} else if len(c.DictOffsets) > 1 {
		strKind = 1
	} else if c.Dict != nil {
		strKind = 2
	}
	return radixHoistedIntKey{
		int64s:           c.Int64s,
		valid:            c.Valid,
		missing:          c.Missing,
		dictCodes:        c.DictCodes,
		dictCodesU32:     c.DictCodesU32,
		lutVals:          lutVals,
		lutNulls:         lutNulls,
		dictBytes:        c.DictBytes,
		dictArena:        c.DictArena,
		dictOffsets:      c.DictOffsets,
		dict:             c.Dict,
		strings:          c.Strings,
		extractField:     src.extractField,
		extractTransform: src.extractTransform,
		dateTruncUnit:    src.dateTruncUnit,
		intExpr:          src.intExpr,
		strKind:          strKind,
		hasNull:          c.Valid != nil || c.Missing != nil,
		isExtract:        src.isExtract,
		isDateTrunc:      src.isDateTrunc,
		hasLUT:           hasLUT,
		isStrExtract:     src.isStrExtract,
		isStrDateTrunc:   src.isStrDateTrunc,
		isStrIntExpr:     src.isStrIntExpr,
	}
}

func (k *radixHoistedIntKey) readStrBytes(r int) ([]byte, bool) {
	switch k.strKind {
	case 0:
		var code int64
		if k.dictCodesU32 != nil {
			code = int64(k.dictCodesU32[r])
		} else {
			code = k.dictCodes[r]
		}
		if uint64(code) >= uint64(len(k.dictBytes)) {
			return nil, true
		}
		return k.dictBytes[code], false
	case 1:
		var code int64
		if k.dictCodesU32 != nil {
			code = int64(k.dictCodesU32[r])
		} else {
			code = k.dictCodes[r]
		}
		if len(k.dictOffsets) < 2 || uint64(code) >= uint64(len(k.dictOffsets)-1) {
			return nil, true
		}
		return k.dictArena[k.dictOffsets[code]:k.dictOffsets[code+1]], false
	case 2:
		var code int64
		if k.dictCodesU32 != nil {
			code = int64(k.dictCodesU32[r])
		} else {
			code = k.dictCodes[r]
		}
		if uint64(code) >= uint64(len(k.dict)) {
			return nil, true
		}
		return []byte(k.dict[code]), false
	default:
		if uint64(r) >= uint64(len(k.strings)) {
			return nil, true
		}
		return []byte(k.strings[r]), false
	}
}

func (k *radixHoistedIntKey) read(r int) (int64, bool) {
	if !k.hasNull && !k.isExtract && !k.isDateTrunc && k.intExpr == nil {
		return k.int64s[r], false
	}
	return k.readSlow(r)
}

func (k *radixHoistedIntKey) readSlow(r int) (int64, bool) {
	if k.hasNull && ((k.missing != nil && k.missing[r]) || (k.valid != nil && !k.valid[r])) {
		return 0, true
	}
	if !k.isExtract && !k.isDateTrunc && k.intExpr == nil {
		return k.int64s[r], false
	}
	if k.hasLUT {
		var code int64
		if k.dictCodesU32 != nil {
			code = int64(k.dictCodesU32[r])
		} else {
			code = k.dictCodes[r]
		}
		if uint64(code) >= uint64(len(k.lutVals)) || k.lutNulls[code] != 0 {
			return 0, true
		}
		return k.lutVals[code], false
	}
	if k.intExpr != nil {
		if k.isStrIntExpr {
			b, isNull := k.readStrBytes(r)
			if isNull {
				return 0, true
			}
			var cache radixDatePrefixCache
			v, ok := evalCB1B11SingleStrColBytes(k.intExpr, b, &cache)
			return v, !ok
		}
		v, ok, fb := evalCB1B11SingleIntColVal(k.intExpr, k.int64s[r])
		if fb {
			k.fallback = true
			return 0, true
		}
		return v, !ok
	}
	if k.isDateTrunc {
		if k.isStrDateTrunc {
			b, isNull := k.readStrBytes(r)
			if isNull {
				return 0, true
			}
			v, dtNull, ok := evalRadixDateTruncBytes(k.dateTruncUnit, b)
			if !ok {
				k.fallback = true
				return 0, true
			}
			return v, dtNull
		}
		v, ok := evalRadixDateTruncInt64(k.dateTruncUnit, k.int64s[r])
		if !ok {
			k.fallback = true
			return 0, true
		}
		return v, false
	}
	if k.isStrExtract {
		b, isNull := k.readStrBytes(r)
		if isNull {
			return 0, true
		}
		return evalRadixExtractBytes(k.extractField, b)
	}
	v, isNull, fb := evalRadixExtractInt64Transformed(k.extractField, k.extractTransform, k.int64s[r])
	if fb {
		k.fallback = true
		return 0, true
	}
	return v, isNull
}

type radixHoistedStrKey struct {
	dictBytes    [][]byte
	dictArena    []byte
	dictOffsets  []uint32
	dict         []string
	dictCodes    []int64
	dictCodesU32 []uint32
	dictHashes   []uint64
	strings      []string
	valid        []bool
	missing      []bool
	hasNull      bool
	kind         uint8 // 0 = DictBytes, 1 = FlatDict (DictArena+DictOffsets), 2 = Dict, 3 = Strings
}

func hoistRadixStrKey(c *collections.ProjectedColumnSlice) radixHoistedStrKey {
	var kind uint8
	if c.DictBytes != nil {
		kind = 0
	} else if len(c.DictOffsets) > 1 {
		kind = 1
	} else if c.Dict != nil {
		kind = 2
	} else {
		kind = 3
	}
	return radixHoistedStrKey{
		dictBytes:    c.DictBytes,
		dictArena:    c.DictArena,
		dictOffsets:  c.DictOffsets,
		dict:         c.Dict,
		dictCodes:    c.DictCodes,
		dictCodesU32: c.DictCodesU32,
		dictHashes:   c.DictHashes,
		strings:      c.Strings,
		valid:        c.Valid,
		missing:      c.Missing,
		hasNull:      c.Valid != nil || c.Missing != nil,
		kind:         kind,
	}
}

func (s *radixHoistedStrKey) read(r int) (strBytes []byte, strVal string, useStr bool, strHash uint64, hasHash bool, isNull bool) {
	if s.hasNull && ((s.missing != nil && s.missing[r]) || (s.valid != nil && !s.valid[r])) {
		return nil, "", false, 0, false, true
	}
	switch s.kind {
	case 0:
		var code int64
		if s.dictCodesU32 != nil {
			code = int64(s.dictCodesU32[r])
		} else {
			code = s.dictCodes[r]
		}
		if uint64(code) >= uint64(len(s.dictBytes)) {
			return nil, "", false, 0, false, true
		}
		if uint64(code) < uint64(len(s.dictHashes)) {
			return s.dictBytes[code], "", false, s.dictHashes[code], true, false
		}
		return s.dictBytes[code], "", false, 0, false, false
	case 1:
		var code int64
		if s.dictCodesU32 != nil {
			code = int64(s.dictCodesU32[r])
		} else {
			code = s.dictCodes[r]
		}
		if len(s.dictOffsets) < 2 || uint64(code) >= uint64(len(s.dictOffsets)-1) {
			return nil, "", false, 0, false, true
		}
		if uint64(code) < uint64(len(s.dictHashes)) {
			return s.dictArena[s.dictOffsets[code]:s.dictOffsets[code+1]], "", false, s.dictHashes[code], true, false
		}
		return s.dictArena[s.dictOffsets[code]:s.dictOffsets[code+1]], "", false, 0, false, false
	case 2:
		var code int64
		if s.dictCodesU32 != nil {
			code = int64(s.dictCodesU32[r])
		} else {
			code = s.dictCodes[r]
		}
		if uint64(code) >= uint64(len(s.dict)) {
			return nil, "", false, 0, false, true
		}
		if uint64(code) < uint64(len(s.dictHashes)) {
			return nil, s.dict[code], true, s.dictHashes[code], true, false
		}
		return nil, s.dict[code], true, 0, false, false
	default:
		return nil, s.strings[r], true, 0, false, false
	}
}

type radixHoistedAggInput struct {
	int64s   []int64
	float64s []float64
	valid    []bool
	missing  []bool
	hasNull  bool
	isFloat  bool
	needVal  bool
	nullBit  uint64
}

func hoistRadixAggInputs(batch *collections.ProjectedColumnBatch, plan *radixGroupByPlan, dst []radixHoistedAggInput) bool {
	anyNull := false
	for j, inp := range plan.aggInputs {
		ac := &batch.Columns[inp.colSlot]
		hasNull := ac.Valid != nil || ac.Missing != nil
		if hasNull {
			anyNull = true
		}
		dst[j] = radixHoistedAggInput{
			int64s:   ac.Int64s,
			float64s: ac.Float64s,
			valid:    ac.Valid,
			missing:  ac.Missing,
			hasNull:  hasNull,
			isFloat:  inp.isFloat,
			needVal:  inp.needVal,
			nullBit:  uint64(1) << (plan.aggNullBase + uint(j)),
		}
	}
	return anyNull
}

func accumulateRowIntoAggStates(
	dst []radixAggState,
	aggs []radixAggSpec,
	hAggs []radixHoistedAggInput,
	r int,
	sem NullSemantics,
) {
	for ai, spec := range aggs {
		st := &dst[ai]
		if spec.op == AggCountStar {
			st.count++
			continue
		}
		hi := &hAggs[spec.inputIdx]
		if hi.hasNull && ((hi.missing != nil && hi.missing[r]) || (hi.valid != nil && !hi.valid[r])) {
			continue
		}
		if spec.op == AggCount {
			st.count++
			continue
		}
		if !spec.isFloat {
			v := hi.int64s[r]
			switch spec.op {
			case AggSum, AggAvg:
				prev := uint64(st.i64)
				next := prev + uint64(v)
				st.i64 = int64(next)
				if next < prev {
					st.hi++
				}
				if v < 0 {
					st.hi--
				}
				st.count++
			case AggMin:
				if st.count == 0 || v < st.i64 {
					st.i64 = v
				}
				st.count++
			case AggMax:
				if st.count == 0 || v > st.i64 {
					st.i64 = v
				}
				st.count++
			}
		} else {
			f := hi.float64s[r]
			raw := math.Float64bits(f)
			switch spec.op {
			case AggSum, AggAvg:
				if sem == NullSemanticsMongo || !math.IsNaN(f) {
					cur := math.Float64frombits(uint64(st.i64))
					if st.count == 0 {
						cur = 0
					}
					st.i64 = int64(math.Float64bits(cur + f))
					st.count++
				}
			case AggMin:
				if st.count == 0 {
					st.i64 = int64(raw)
				} else {
					cur := math.Float64frombits(uint64(st.i64))
					if f == f && cur == cur {
						if f < cur {
							st.i64 = int64(raw)
						}
					} else if cmp, ok := CompareValues(Float64Value(f), Float64Value(cur), sem); ok && cmp < 0 {
						st.i64 = int64(raw)
					}
				}
				st.count++
			case AggMax:
				if st.count == 0 {
					st.i64 = int64(raw)
				} else {
					cur := math.Float64frombits(uint64(st.i64))
					if f == f && cur == cur {
						if f > cur {
							st.i64 = int64(raw)
						}
					} else if cmp, ok := CompareValues(Float64Value(f), Float64Value(cur), sem); ok && cmp > 0 {
						st.i64 = int64(raw)
					}
				}
				st.count++
			}
		}
	}
}

func writePreAggStrStates(dst []byte, isNull byte, h uint64, aggs []radixAggSpec, states []radixAggState, sb []byte, ss string, useStr bool) {
	binary.LittleEndian.PutUint64(dst, packRadixHdr(h, isNull))
	off := 8
	for ai, spec := range aggs {
		st := states[ai]
		binary.LittleEndian.PutUint64(dst[off:], uint64(st.count))
		off += 8
		if spec.wireBytes >= 16 {
			binary.LittleEndian.PutUint64(dst[off:], uint64(st.i64))
			off += 8
		}
		if spec.wireBytes == 24 {
			binary.LittleEndian.PutUint64(dst[off:], uint64(st.hi))
			off += 8
		}
	}
	if isNull != 0 {
		binary.LittleEndian.PutUint32(dst[off:], 0)
	} else if useStr {
		binary.LittleEndian.PutUint32(dst[off:], uint32(len(ss)))
		copyShortString(dst[off+4:], ss)
	} else {
		binary.LittleEndian.PutUint32(dst[off:], uint32(len(sb)))
		copyShortBytes(dst[off+4:], sb)
	}
}

// prepareExtractLUTI8 precomputes extract(field FROM dict[code]) into a
// compact []int8 LUT (-1 = NULL) for bounded date/time fields
// (month 1..12, day 1..31, hour 0..23, minute 0..59, second 0..59).
// At 1 byte/entry (vs 9 bytes for []int64 + []uint8), a 60K-entry EventTime
// dictionary fits in 60 KiB of L2 cache instead of spilling to L3 (Q18!).
func prepareExtractLUTI8(c *collections.ProjectedColumnSlice, field extractFieldKind, vals *[]int8) (ok bool, hasNull bool) {
	if c.Kind != collections.ProjectedColumnString || field < extractFieldMonth || field > extractFieldSecond {
		return false, false
	}
	dictLen := radixDictLen(c)
	if dictLen == 0 {
		return false, false
	}
	if cap(*vals) < dictLen {
		*vals = make([]int8, dictLen)
	} else {
		*vals = (*vals)[:dictLen]
	}
	vs := *vals
	var cache radixDatePrefixCache
	parseEntry := func(b []byte) (int8, bool) {
		if len(b) >= 19 && (b[10] == ' ' || b[10] == 'T') && b[13] == ':' && b[16] == ':' {
			kLo := binary.LittleEndian.Uint64(b[0:8])
			kHi := binary.LittleEndian.Uint16(b[8:10])
			var y, mo, d int
			if cache.valid && kLo == cache.keyLo && kHi == cache.keyHi {
				y, mo, d = cache.y, cache.mo, cache.d
			} else {
				if b[4] != '-' || b[7] != '-' {
					v, isNull := evalRadixExtractBytes(field, b)
					if isNull {
						return -1, true
					}
					return int8(v), false
				}
				var pOK bool
				if y, pOK = parseRadix4Digits(b[0], b[1], b[2], b[3]); !pOK {
					v, isNull := evalRadixExtractBytes(field, b)
					if isNull {
						return -1, true
					}
					return int8(v), false
				}
				if mo, pOK = parseRadix2Digits(b[5], b[6]); !pOK || mo < 1 || mo > 12 {
					v, isNull := evalRadixExtractBytes(field, b)
					if isNull {
						return -1, true
					}
					return int8(v), false
				}
				if d, pOK = parseRadix2Digits(b[8], b[9]); !pOK || d < 1 || d > daysInMonth(y, mo) {
					v, isNull := evalRadixExtractBytes(field, b)
					if isNull {
						return -1, true
					}
					return int8(v), false
				}
				cache.keyLo = kLo
				cache.keyHi = kHi
				cache.y = y
				cache.mo = mo
				cache.d = d
				cache.valid = true
			}
			h0, h1 := b[11]-'0', b[12]-'0'
			m0, m1 := b[14]-'0', b[15]-'0'
			s0, s1 := b[17]-'0', b[18]-'0'
			if h0 <= 9 && h1 <= 9 && m0 <= 9 && m1 <= 9 && s0 <= 9 && s1 <= 9 {
				h := int(h0)*10 + int(h1)
				mi := int(m0)*10 + int(m1)
				s := int(s0)*10 + int(s1)
				if h <= 23 && mi <= 59 && s <= 59 && (len(b) == 19 || validASCIIDateTimeSuffix(b[19:])) {
					switch field {
					case extractFieldMonth:
						return int8(mo), false
					case extractFieldDay:
						return int8(d), false
					case extractFieldHour:
						return int8(h), false
					case extractFieldMinute:
						return int8(mi), false
					case extractFieldSecond:
						return int8(s), false
					}
				}
			}
		}
		v, isNull := evalRadixExtractBytes(field, b)
		if isNull {
			return -1, true
		}
		return int8(v), false
	}

	if c.DictBytes != nil {
		for ci, b := range c.DictBytes {
			v, isNull := parseEntry(b)
			vs[ci] = v
			if isNull {
				hasNull = true
			}
		}
	} else if len(c.DictOffsets) > 1 {
		arena := c.DictArena
		offs := c.DictOffsets
		// Hoisted ultra-fast loop for standard 19-byte YYYY-MM-DD HH:MM:SS
		// flat dictionaries (ClickBench EventTime Q18!).
		switch field {
		case extractFieldMinute:
			for ci := 0; ci < dictLen; ci++ {
				b := arena[offs[ci]:offs[ci+1]]
				if len(b) == 19 && (b[10] == ' ' || b[10] == 'T') && b[13] == ':' && b[16] == ':' {
					kLo := binary.LittleEndian.Uint64(b[0:8])
					kHi := binary.LittleEndian.Uint16(b[8:10])
					if cache.valid && kLo == cache.keyLo && kHi == cache.keyHi {
						h0, h1 := b[11]-'0', b[12]-'0'
						m0, m1 := b[14]-'0', b[15]-'0'
						s0, s1 := b[17]-'0', b[18]-'0'
						if h0 <= 9 && h1 <= 9 && m0 <= 9 && m1 <= 9 && s0 <= 9 && s1 <= 9 {
							h := int(h0)*10 + int(h1)
							mi := int(m0)*10 + int(m1)
							s := int(s0)*10 + int(s1)
							if h <= 23 && mi <= 59 && s <= 59 {
								vs[ci] = int8(mi)
								continue
							}
						}
					}
				}
				v, isNull := parseEntry(b)
				vs[ci] = v
				if isNull {
					hasNull = true
				}
			}
		case extractFieldSecond:
			for ci := 0; ci < dictLen; ci++ {
				b := arena[offs[ci]:offs[ci+1]]
				if len(b) == 19 && (b[10] == ' ' || b[10] == 'T') && b[13] == ':' && b[16] == ':' {
					kLo := binary.LittleEndian.Uint64(b[0:8])
					kHi := binary.LittleEndian.Uint16(b[8:10])
					if cache.valid && kLo == cache.keyLo && kHi == cache.keyHi {
						h0, h1 := b[11]-'0', b[12]-'0'
						m0, m1 := b[14]-'0', b[15]-'0'
						s0, s1 := b[17]-'0', b[18]-'0'
						if h0 <= 9 && h1 <= 9 && m0 <= 9 && m1 <= 9 && s0 <= 9 && s1 <= 9 {
							h := int(h0)*10 + int(h1)
							mi := int(m0)*10 + int(m1)
							s := int(s0)*10 + int(s1)
							if h <= 23 && mi <= 59 && s <= 59 {
								vs[ci] = int8(s)
								continue
							}
						}
					}
				}
				v, isNull := parseEntry(b)
				vs[ci] = v
				if isNull {
					hasNull = true
				}
			}
		case extractFieldHour:
			for ci := 0; ci < dictLen; ci++ {
				b := arena[offs[ci]:offs[ci+1]]
				if len(b) == 19 && (b[10] == ' ' || b[10] == 'T') && b[13] == ':' && b[16] == ':' {
					kLo := binary.LittleEndian.Uint64(b[0:8])
					kHi := binary.LittleEndian.Uint16(b[8:10])
					if cache.valid && kLo == cache.keyLo && kHi == cache.keyHi {
						h0, h1 := b[11]-'0', b[12]-'0'
						m0, m1 := b[14]-'0', b[15]-'0'
						s0, s1 := b[17]-'0', b[18]-'0'
						if h0 <= 9 && h1 <= 9 && m0 <= 9 && m1 <= 9 && s0 <= 9 && s1 <= 9 {
							h := int(h0)*10 + int(h1)
							mi := int(m0)*10 + int(m1)
							s := int(s0)*10 + int(s1)
							if h <= 23 && mi <= 59 && s <= 59 {
								vs[ci] = int8(h)
								continue
							}
						}
					}
				}
				v, isNull := parseEntry(b)
				vs[ci] = v
				if isNull {
					hasNull = true
				}
			}
		default:
			for ci := 0; ci < dictLen; ci++ {
				v, isNull := parseEntry(arena[offs[ci]:offs[ci+1]])
				vs[ci] = v
				if isNull {
					hasNull = true
				}
			}
		}
	} else {
		for ci, s := range c.Dict {
			v, isNull := parseEntry([]byte(s))
			vs[ci] = v
			if isNull {
				hasNull = true
			}
		}
	}
	return true, hasNull
}

// prepareExtractLUT precomputes extract(field FROM dict[code]) once per part
// when an extract key's source column is dictionary-encoded (Q18 EventTime!).
func prepareExtractLUT(c *collections.ProjectedColumnSlice, field extractFieldKind, vals *[]int64, nulls *[]uint8) bool {
	if c.Kind != collections.ProjectedColumnString {
		return false
	}
	dictLen := radixDictLen(c)
	if dictLen == 0 {
		return false
	}
	if cap(*vals) < dictLen {
		*vals = make([]int64, dictLen)
		*nulls = make([]uint8, dictLen)
	} else {
		*vals = (*vals)[:dictLen]
		*nulls = (*nulls)[:dictLen]
	}
	vs := *vals
	ns := *nulls
	var cache radixDatePrefixCache
	if c.DictBytes != nil {
		for ci, b := range c.DictBytes {
			v, isNull := evalRadixExtractBytesCached(field, b, &cache)
			vs[ci] = v
			if isNull {
				ns[ci] = 1
			} else {
				ns[ci] = 0
			}
		}
	} else if len(c.DictOffsets) > 1 {
		arena := c.DictArena
		offs := c.DictOffsets
		for ci := 0; ci < dictLen; ci++ {
			v, isNull := evalRadixExtractBytesCached(field, arena[offs[ci]:offs[ci+1]], &cache)
			vs[ci] = v
			if isNull {
				ns[ci] = 1
			} else {
				ns[ci] = 0
			}
		}
	} else {
		for ci, s := range c.Dict {
			v, isNull := evalRadixExtractBytesCached(field, []byte(s), &cache)
			vs[ci] = v
			if isNull {
				ns[ci] = 1
			} else {
				ns[ci] = 0
			}
		}
	}
	return true
}

func prepareIntExprStrLUT(c *collections.ProjectedColumnSlice, ie *cb1b11IntExpr, vals *[]int64, nulls *[]uint8) bool {
	if c.Kind != collections.ProjectedColumnString || ie == nil {
		return false
	}
	dictLen := radixDictLen(c)
	if dictLen == 0 {
		return false
	}
	if cap(*vals) < dictLen {
		*vals = make([]int64, dictLen)
		*nulls = make([]uint8, dictLen)
	} else {
		*vals = (*vals)[:dictLen]
		*nulls = (*nulls)[:dictLen]
	}
	vs := *vals
	ns := *nulls
	var cache radixDatePrefixCache
	if c.DictBytes != nil {
		for ci, b := range c.DictBytes {
			v, ok := evalCB1B11SingleStrColBytes(ie, b, &cache)
			vs[ci] = v
			if !ok {
				ns[ci] = 1
			} else {
				ns[ci] = 0
			}
		}
	} else if len(c.DictOffsets) > 1 {
		arena := c.DictArena
		offs := c.DictOffsets
		for ci := 0; ci < dictLen; ci++ {
			v, ok := evalCB1B11SingleStrColBytes(ie, arena[offs[ci]:offs[ci+1]], &cache)
			vs[ci] = v
			if !ok {
				ns[ci] = 1
			} else {
				ns[ci] = 0
			}
		}
	} else {
		for ci, s := range c.Dict {
			v, ok := evalCB1B11SingleStrColBytes(ie, []byte(s), &cache)
			vs[ci] = v
			if !ok {
				ns[ci] = 1
			} else {
				ns[ci] = 0
			}
		}
	}
	return true
}

// prepareDateTruncLUT precomputes DATE_TRUNC(unit, dict[code]) as UTC Unix
// seconds once per part when the source column is dictionary-encoded (Q42
// EventTime). Returns (false, true) when the column is not dictionary-encoded,
// and (false, false) when any entry uses a 'T' separator or non-standard/invalid
// format so the caller falls back cleanly with 100% bit-exact evalDateTrunc parity.
func prepareDateTruncLUT(c *collections.ProjectedColumnSlice, unit dateTruncUnit, vals *[]int64, nulls *[]uint8) (hasLUT bool, ok bool) {
	if c.Kind != collections.ProjectedColumnString {
		return false, true
	}
	dictLen := radixDictLen(c)
	if dictLen == 0 {
		return false, true
	}
	if cap(*vals) < dictLen {
		*vals = make([]int64, dictLen)
		*nulls = make([]uint8, dictLen)
	} else {
		*vals = (*vals)[:dictLen]
		*nulls = (*nulls)[:dictLen]
	}
	vs := *vals
	ns := *nulls
	var cache radixDatePrefixCache
	if c.DictBytes != nil {
		for ci, b := range c.DictBytes {
			v, isNull, valid := evalRadixDateTruncBytesCached(unit, b, &cache)
			if !valid {
				return false, false
			}
			vs[ci] = v
			if isNull {
				ns[ci] = 1
			} else {
				ns[ci] = 0
			}
		}
	} else if len(c.DictOffsets) > 1 {
		arena := c.DictArena
		offs := c.DictOffsets
		for ci := 0; ci < dictLen; ci++ {
			v, isNull, valid := evalRadixDateTruncBytesCached(unit, arena[offs[ci]:offs[ci+1]], &cache)
			if !valid {
				return false, false
			}
			vs[ci] = v
			if isNull {
				ns[ci] = 1
			} else {
				ns[ci] = 0
			}
		}
	} else {
		for ci, s := range c.Dict {
			v, isNull, valid := evalRadixDateTruncBytesCached(unit, []byte(s), &cache)
			if !valid {
				return false, false
			}
			vs[ci] = v
			if isNull {
				ns[ci] = 1
			} else {
				ns[ci] = 0
			}
		}
	}
	return true, true
}

func (w *radixPhase1Worker) handleFlatI64PreAggNewKey(
	ctx context.Context,
	store *radixSpillStore,
	shift uint,
) (bailed bool, flushed bool, err error) {
	lp := w.localPreAgg
	if !lp.earlyChecked && lp.count == lp.earlyCheck {
		lp.earlyChecked = true
		nearUnique := lp.windowRows*20 < lp.count*21
		// Require >= 11.1% hit rate (>= 1.125x reduction) at earlyCheck so
		// 12–25% duplicate streams stay pre-aggregated while near-unique
		// streams (< 4.8% hit rate) fast-bail immediately.
		lowHitRate := nearUnique || lp.windowRows*8 < lp.count*9
		if lowHitRate {
			if ferr := w.flushLocalPreAggCrossPart(ctx, store, shift); ferr != nil {
				return false, false, ferr
			}
			store.recordPreAggWindow(nearUnique, true)
			lp.lowHitStrikes++
			if nearUnique {
				lp.nearUniqueStrikes++
			} else {
				lp.nearUniqueStrikes = 0
			}
			if lp.nearUniqueStrikes >= radixLocalPreAggNearUniqueStrikes || lp.lowHitStrikes >= radixLocalPreAggLowHitStrikes || store.isPreAggDisabled() {
				lp.disabled = true
			}
			if !lp.disabled {
				lp.bypassLeft = lp.bypassStep
				lp.bypassStep = min(lp.bypassStep*2, radixLocalPreAggBypassMax)
			}
			return true, true, nil
		}
		if lp.windowRows*7 >= lp.count*8 {
			store.recordPreAggWindow(false, false)
		}
		lp.nearUniqueStrikes = 0
	}
	if lp.count == lp.maxEntries {
		nearUnique := lp.windowRows*20 < lp.maxEntries*21
		// Require >= 12.5% hit rate (>= 1.143x cardinality reduction) at full
		// table flush while preserving fast-bail for near-unique streams.
		lowHitRate := nearUnique || lp.windowRows*7 < lp.maxEntries*8
		if ferr := w.flushLocalPreAggCrossPart(ctx, store, shift); ferr != nil {
			return false, false, ferr
		}
		store.recordPreAggWindow(nearUnique, lowHitRate)
		if lowHitRate {
			lp.lowHitStrikes++
			if nearUnique {
				lp.nearUniqueStrikes++
			} else {
				lp.nearUniqueStrikes = 0
			}
			if lp.nearUniqueStrikes >= radixLocalPreAggNearUniqueStrikes || lp.lowHitStrikes >= radixLocalPreAggLowHitStrikes || store.isPreAggDisabled() {
				lp.disabled = true
			}
			if !lp.disabled {
				lp.bypassLeft = lp.bypassStep
				lp.bypassStep = min(lp.bypassStep*2, radixLocalPreAggBypassMax)
			}
			return true, true, nil
		}
		lp.nearUniqueStrikes = 0
		lp.lowHitStrikes = 0
		lp.bypassStep = radixLocalPreAggBypassInit
		return false, true, nil
	}
	return false, false, nil
}

func (cp *CompiledPlan) tryLocalPreAggDenseFlatI64(
	ctx context.Context,
	vals []int64,
	batchRows int,
	w *radixPhase1Worker,
	store *radixSpillStore,
	shift uint,
	filtered bool,
	matched []int,
) (done bool, startRow int, remMatched []int, err error) {
	n := batchRows
	if filtered {
		n = len(matched)
	}
	if n == 0 {
		return true, 0, nil, nil
	}
	if err := ctx.Err(); err != nil {
		return false, 0, nil, err
	}

	lp := w.localPreAgg
	tbl := lp.flatI64
	tblBase := unsafe.Pointer(unsafe.SliceData(tbl))
	mask := lp.flatMask
	const slotSize = unsafe.Sizeof(radixFlatI64Slot{})

	earlyCheck := lp.earlyCheck
	maxEntries := lp.maxEntries
	nonNullCount := lp.flatNonNullCount
	count := lp.count
	windowRows := lp.windowRows
	earlyChecked := lp.earlyChecked

	var prevKey int64
	var prevCount uint64 = 1

	if filtered {
		prevKey = vals[matched[0]]
		for blk := 1; blk < n; {
			if blk > 1 {
				if err := ctx.Err(); err != nil {
					return false, 0, nil, err
				}
			}
			blkEnd := min(blk+4096, n)
			_ = matched[blkEnd-1]
			for iter := blk; iter < blkEnd; iter++ {
				k0 := vals[matched[iter]]
				if k0 == prevKey {
					prevCount++
					continue
				}
				slot := fmix64(uint64(prevKey)) & mask
				isNew := false
				for {
					s := (*radixFlatI64Slot)(unsafe.Add(tblBase, uintptr(slot)*slotSize))
					c := s.count
					if c == 0 {
						s.key = prevKey
						s.count = prevCount
						nonNullCount++
						count++
						isNew = true
						break
					}
					if s.key == prevKey {
						s.count = c + prevCount
						break
					}
					slot = (slot + 1) & mask
				}
				windowRows += int(prevCount)
				if isNew && ((!earlyChecked && count == earlyCheck) || count == maxEntries) {
					lp.flatNonNullCount = nonNullCount
					lp.count = count
					lp.windowRows = windowRows
					lp.earlyChecked = earlyChecked
					bailed, flushed, herr := w.handleFlatI64PreAggNewKey(ctx, store, shift)
					if herr != nil {
						return false, 0, nil, herr
					}
					if bailed {
						return false, 0, matched[iter:], nil
					}
					earlyChecked = lp.earlyChecked
					if flushed {
						nonNullCount = 0
						count = 0
						windowRows = 0
					}
				}
				prevKey = k0
				prevCount = 1
			}
			blk = blkEnd
		}
	} else {
		vals = vals[:n]
		prevKey = vals[0]
		for blk := 1; blk < n; {
			if blk > 1 {
				if err := ctx.Err(); err != nil {
					return false, 0, nil, err
				}
			}
			blkEnd := min(blk+4096, n)
			_ = vals[blkEnd-1]
			for iter := blk; iter < blkEnd; iter++ {
				k0 := vals[iter]
				if k0 == prevKey {
					prevCount++
					continue
				}
				slot := fmix64(uint64(prevKey)) & mask
				isNew := false
				for {
					s := (*radixFlatI64Slot)(unsafe.Add(tblBase, uintptr(slot)*slotSize))
					c := s.count
					if c == 0 {
						s.key = prevKey
						s.count = prevCount
						nonNullCount++
						count++
						isNew = true
						break
					}
					if s.key == prevKey {
						s.count = c + prevCount
						break
					}
					slot = (slot + 1) & mask
				}
				windowRows += int(prevCount)
				if isNew && ((!earlyChecked && count == earlyCheck) || count == maxEntries) {
					lp.flatNonNullCount = nonNullCount
					lp.count = count
					lp.windowRows = windowRows
					lp.earlyChecked = earlyChecked
					bailed, flushed, herr := w.handleFlatI64PreAggNewKey(ctx, store, shift)
					if herr != nil {
						return false, 0, nil, herr
					}
					if bailed {
						return false, iter, nil, nil
					}
					earlyChecked = lp.earlyChecked
					if flushed {
						nonNullCount = 0
						count = 0
						windowRows = 0
					}
				}
				prevKey = k0
				prevCount = 1
			}
			blk = blkEnd
		}
	}

	// Flush the final coalesced run into flatI64.
	slot := fmix64(uint64(prevKey)) & mask
	isNew := false
	for {
		s := (*radixFlatI64Slot)(unsafe.Add(tblBase, uintptr(slot)*slotSize))
		c := s.count
		if c == 0 {
			s.key = prevKey
			s.count = prevCount
			nonNullCount++
			count++
			isNew = true
			break
		}
		if s.key == prevKey {
			s.count = c + prevCount
			break
		}
		slot = (slot + 1) & mask
	}
	windowRows += int(prevCount)
	lp.flatNonNullCount = nonNullCount
	lp.count = count
	lp.windowRows = windowRows
	lp.earlyChecked = earlyChecked
	if isNew && ((!earlyChecked && count == earlyCheck) || count == maxEntries) {
		if _, _, herr := w.handleFlatI64PreAggNewKey(ctx, store, shift); herr != nil {
			return false, 0, nil, herr
		}
	}
	return true, 0, nil, nil
}

// tryLocalPreAggDenseLUTFlatI64 is the dictionary-LUT counterpart of
// tryLocalPreAggDenseFlatI64 for single-key EXTRACT/DATE_TRUNC + COUNT(*)
// queries over non-null dictionary-encoded timestamp columns (e.g. ClickBench Q42).
func tryLocalPreAggDenseLUTFlatI64[C ~int64 | ~uint32](
	ctx context.Context,
	codes []C,
	lutVals []int64,
	batchRows int,
	w *radixPhase1Worker,
	store *radixSpillStore,
	shift uint,
	filtered bool,
	matched []int,
) (done bool, startRow int, remMatched []int, err error) {
	n := batchRows
	if filtered {
		n = len(matched)
	}
	if n == 0 {
		return true, 0, nil, nil
	}
	if err := ctx.Err(); err != nil {
		return false, 0, nil, err
	}
	uLut := uint64(len(lutVals))
	if uLut == 0 {
		return false, 0, matched, nil
	}

	lp := w.localPreAgg
	tbl := lp.flatI64
	tblBase := unsafe.Pointer(unsafe.SliceData(tbl))
	mask := lp.flatMask
	const slotSize = unsafe.Sizeof(radixFlatI64Slot{})

	earlyCheck := lp.earlyCheck
	maxEntries := lp.maxEntries
	nonNullCount := lp.flatNonNullCount
	count := lp.count
	windowRows := lp.windowRows
	earlyChecked := lp.earlyChecked

	var firstCode uint64
	if filtered {
		firstCode = uint64(codes[matched[0]])
	} else {
		firstCode = uint64(codes[0])
	}
	if firstCode >= uLut {
		return false, 0, matched, nil
	}
	prevKey := lutVals[firstCode]
	var prevCount uint64 = 1

	flushRun := func(k int64, cnt uint64) (bailed bool, herr error) {
		slot := fmix64(uint64(k)) & mask
		isNew := false
		for {
			s := (*radixFlatI64Slot)(unsafe.Add(tblBase, uintptr(slot)*slotSize))
			c := s.count
			if c == 0 {
				s.key = k
				s.count = cnt
				nonNullCount++
				count++
				isNew = true
				break
			}
			if s.key == k {
				s.count = c + cnt
				break
			}
			slot = (slot + 1) & mask
		}
		windowRows += int(cnt)
		if isNew && ((!earlyChecked && count == earlyCheck) || count == maxEntries) {
			lp.flatNonNullCount = nonNullCount
			lp.count = count
			lp.windowRows = windowRows
			lp.earlyChecked = earlyChecked
			var flushed bool
			bailed, flushed, herr = w.handleFlatI64PreAggNewKey(ctx, store, shift)
			if herr != nil {
				return false, herr
			}
			earlyChecked = lp.earlyChecked
			if flushed {
				nonNullCount = 0
				count = 0
				windowRows = 0
			}
			return bailed, nil
		}
		return false, nil
	}

	if filtered {
		for blk := 1; blk < n; {
			if blk > 1 {
				if err := ctx.Err(); err != nil {
					return false, 0, nil, err
				}
			}
			blkEnd := min(blk+4096, n)
			_ = matched[blkEnd-1]
			for iter := blk; iter < blkEnd; iter++ {
				code := uint64(codes[matched[iter]])
				if code >= uLut {
					if _, herr := flushRun(prevKey, prevCount); herr != nil {
						return false, 0, nil, herr
					}
					lp.flatNonNullCount = nonNullCount
					lp.count = count
					lp.windowRows = windowRows
					lp.earlyChecked = earlyChecked
					return false, 0, matched[iter:], nil
				}
				k0 := lutVals[code]
				if k0 == prevKey {
					prevCount++
					continue
				}
				bailed, herr := flushRun(prevKey, prevCount)
				if herr != nil {
					return false, 0, nil, herr
				}
				if bailed {
					return false, 0, matched[iter:], nil
				}
				prevKey = k0
				prevCount = 1
			}
			blk = blkEnd
		}
	} else {
		codes = codes[:n]
		for blk := 1; blk < n; {
			if blk > 1 {
				if err := ctx.Err(); err != nil {
					return false, 0, nil, err
				}
			}
			blkEnd := min(blk+4096, n)
			_ = codes[blkEnd-1]
			for iter := blk; iter < blkEnd; iter++ {
				code := uint64(codes[iter])
				if code >= uLut {
					if _, herr := flushRun(prevKey, prevCount); herr != nil {
						return false, 0, nil, herr
					}
					lp.flatNonNullCount = nonNullCount
					lp.count = count
					lp.windowRows = windowRows
					lp.earlyChecked = earlyChecked
					return false, iter, nil, nil
				}
				k0 := lutVals[code]
				if k0 == prevKey {
					prevCount++
					continue
				}
				bailed, herr := flushRun(prevKey, prevCount)
				if herr != nil {
					return false, 0, nil, herr
				}
				if bailed {
					return false, iter, nil, nil
				}
				prevKey = k0
				prevCount = 1
			}
			blk = blkEnd
		}
	}

	if _, herr := flushRun(prevKey, prevCount); herr != nil {
		return false, 0, nil, herr
	}
	lp.flatNonNullCount = nonNullCount
	lp.count = count
	lp.windowRows = windowRows
	lp.earlyChecked = earlyChecked
	return true, 0, nil, nil
}

func (w *radixPhase1Worker) handleDictPreAggNewKey(
	ctx context.Context,
	sc *collections.ProjectedColumnSlice,
	store *radixSpillStore,
	shift uint,
	perWorkerPreAggBudget int64,
) (bailed bool, err error) {
	lp := w.localPreAgg
	if !lp.earlyChecked && lp.count == lp.earlyCheck {
		lp.earlyChecked = true
		nearUnique := lp.windowRows*20 < lp.count*21
		lowHitRate := nearUnique || lp.windowRows*8 < lp.count*9
		if lowHitRate {
			if ferr := w.flushLocalPreAggDictPart(ctx, sc, store, shift, perWorkerPreAggBudget); ferr != nil {
				return false, ferr
			}
			store.recordPreAggWindow(nearUnique, true)
			lp.lowHitStrikes++
			if nearUnique {
				lp.nearUniqueStrikes++
			} else {
				lp.nearUniqueStrikes = 0
			}
			if lp.nearUniqueStrikes >= radixLocalPreAggNearUniqueStrikes || lp.lowHitStrikes >= radixLocalPreAggLowHitStrikes || store.isPreAggDisabled() {
				lp.disabled = true
			}
			if !lp.disabled {
				if lp.partSkipStep == 0 {
					lp.partSkipStep = radixLocalPreAggPartSkipInit
				} else {
					lp.partSkipStep = min(lp.partSkipStep*2, radixLocalPreAggPartSkipMax)
				}
				lp.partSkipLeft = lp.partSkipStep
			}
			return true, nil
		}
		if lp.windowRows*7 >= lp.count*8 {
			store.recordPreAggWindow(false, false)
		}
		lp.nearUniqueStrikes = 0
	}
	if lp.count == lp.maxEntries {
		nearUnique := lp.windowRows*20 < lp.maxEntries*21
		lowHitRate := nearUnique || lp.windowRows*7 < lp.maxEntries*8
		if ferr := w.flushLocalPreAggDictPart(ctx, sc, store, shift, perWorkerPreAggBudget); ferr != nil {
			return false, ferr
		}
		store.recordPreAggWindow(nearUnique, lowHitRate)
		if lowHitRate {
			lp.lowHitStrikes++
			if nearUnique {
				lp.nearUniqueStrikes++
			} else {
				lp.nearUniqueStrikes = 0
			}
			if lp.nearUniqueStrikes >= radixLocalPreAggNearUniqueStrikes || lp.lowHitStrikes >= radixLocalPreAggLowHitStrikes || store.isPreAggDisabled() {
				lp.disabled = true
			}
			if !lp.disabled {
				if lp.partSkipStep == 0 {
					lp.partSkipStep = radixLocalPreAggPartSkipInit
				} else {
					lp.partSkipStep = min(lp.partSkipStep*2, radixLocalPreAggPartSkipMax)
				}
				lp.partSkipLeft = lp.partSkipStep
			}
			return true, nil
		}
		lp.nearUniqueStrikes = 0
		lp.lowHitStrikes = 0
		lp.partSkipStep = 0
	}
	return false, nil
}

func (w *radixPhase1Worker) finishLocalPreAggDictBatch(
	ctx context.Context,
	sc *collections.ProjectedColumnSlice,
	store *radixSpillStore,
	shift uint,
	perWorkerPreAggBudget int64,
) error {
	lp := w.localPreAgg
	if lp == nil || (lp.count == 0 && lp.windowRows == 0) {
		return nil
	}
	batchCount := lp.count
	batchRowsSeen := lp.windowRows
	if err := w.flushLocalPreAggDictPart(ctx, sc, store, shift, perWorkerPreAggBudget); err != nil {
		return err
	}
	if batchCount >= 64 && batchRowsSeen*8 < batchCount*9 {
		nearU := batchRowsSeen*20 < batchCount*21
		store.recordPreAggWindow(nearU, true)
		lp.lowHitStrikes++
		if nearU {
			lp.nearUniqueStrikes++
		} else {
			lp.nearUniqueStrikes = 0
		}
		if lp.nearUniqueStrikes >= radixLocalPreAggNearUniqueStrikes || lp.lowHitStrikes >= radixLocalPreAggLowHitStrikes || store.isPreAggDisabled() {
			lp.disabled = true
		} else {
			if lp.partSkipStep == 0 {
				lp.partSkipStep = radixLocalPreAggPartSkipInit
			} else {
				lp.partSkipStep = min(lp.partSkipStep*2, radixLocalPreAggPartSkipMax)
			}
			lp.partSkipLeft = lp.partSkipStep
		}
	} else if batchCount < 64 || batchRowsSeen*7 >= batchCount*8 {
		if batchRowsSeen >= 64 && batchRowsSeen*7 >= batchCount*8 {
			store.recordPreAggWindow(false, false)
		}
		lp.nearUniqueStrikes = 0
		lp.lowHitStrikes = 0
		lp.partSkipStep = 0
	}
	return nil
}

func tryLocalPreAggDenseI64DictCountStar[C ~int64 | ~uint32](
	ctx context.Context,
	k0s []int64,
	strCodes []C,
	sc *collections.ProjectedColumnSlice,
	uDict uint32,
	batchRows int,
	w *radixPhase1Worker,
	store *radixSpillStore,
	shift uint,
	perWorkerPreAggBudget int64,
	filtered bool,
	matched []int,
	deferDictFlush bool,
) (done bool, startRow int, remMatched []int, err error) {
	n := batchRows
	if filtered {
		n = len(matched)
	}
	if n == 0 {
		return true, 0, nil, nil
	}
	if err := ctx.Err(); err != nil {
		return false, 0, nil, err
	}
	lp := w.localPreAgg

	flushRun := func(pk0 int64, pCode C, runCnt int64) (bool, error) {
		var code uint32
		var nm uint8
		if uc := uint32(pCode); uc < uDict {
			code = uc
		} else {
			nm = 2
		}
		idx, isNew := lp.findOrInsertI64Dict(pk0, code, nm)
		if isNew {
			lp.counts[idx] = runCnt
		} else {
			lp.counts[idx] += runCnt
		}
		lp.windowRows += int(runCnt)
		if isNew && ((!lp.earlyChecked && lp.count == lp.earlyCheck) || lp.count == lp.maxEntries) {
			return w.handleDictPreAggNewKey(ctx, sc, store, shift, perWorkerPreAggBudget)
		}
		return false, nil
	}

	var prevK0 int64
	var prevCode C
	var runCount int64 = 1

	if filtered {
		r0 := matched[0]
		prevK0 = k0s[r0]
		prevCode = strCodes[r0]
		for blk := 1; blk < n; {
			if blk > 1 {
				if err := ctx.Err(); err != nil {
					return false, 0, nil, err
				}
			}
			blkEnd := min(blk+4096, n)
			_ = matched[blkEnd-1]
			for iter := blk; iter < blkEnd; iter++ {
				r := matched[iter]
				k0 := k0s[r]
				c := strCodes[r]
				if k0 == prevK0 && c == prevCode {
					runCount++
					continue
				}
				bailed, herr := flushRun(prevK0, prevCode, runCount)
				if herr != nil {
					return false, 0, nil, herr
				}
				if bailed {
					return false, 0, matched[iter:], nil
				}
				prevK0 = k0
				prevCode = c
				runCount = 1
			}
			blk = blkEnd
		}
	} else {
		k0s = k0s[:n]
		strCodes = strCodes[:n]
		prevK0 = k0s[0]
		prevCode = strCodes[0]
		for blk := 1; blk < n; {
			if blk > 1 {
				if err := ctx.Err(); err != nil {
					return false, 0, nil, err
				}
			}
			blkEnd := min(blk+4096, n)
			_ = k0s[blkEnd-1]
			_ = strCodes[blkEnd-1]
			for iter := blk; iter < blkEnd; iter++ {
				k0 := k0s[iter]
				c := strCodes[iter]
				if k0 == prevK0 && c == prevCode {
					runCount++
					continue
				}
				bailed, herr := flushRun(prevK0, prevCode, runCount)
				if herr != nil {
					return false, 0, nil, herr
				}
				if bailed {
					return false, iter, nil, nil
				}
				prevK0 = k0
				prevCode = c
				runCount = 1
			}
			blk = blkEnd
		}
	}

	bailed, herr := flushRun(prevK0, prevCode, runCount)
	if herr != nil {
		return false, 0, nil, herr
	}
	if bailed {
		return true, 0, nil, nil
	}

	if !deferDictFlush {
		if err := w.finishLocalPreAggDictBatch(ctx, sc, store, shift, perWorkerPreAggBudget); err != nil {
			return false, 0, nil, err
		}
	}
	return true, 0, nil, nil
}

// radixSample256SliceNearUnique performs a zero-allocation 256-row batch-local
// cardinality probe on a dense key or dictionary-code slice using a 2 KiB stack
// tag table. Returning true (>= 245/256 = 95.7% distinct in the current batch,
// calibrated to maxEntries=4096) guarantees that any single or composite group
// key containing vals[0..255] has >= 95.7% distinct tuples in that window.
func radixSample256SliceNearUnique[T ~int64 | ~uint32](vals []T) bool {
	if len(vals) < 256 {
		return false
	}
	var tags [512]uint32
	distinct := 0
	_ = vals[255]
	for i := 0; i < 256; i++ {
		h := fmix64(uint64(vals[i]))
		tag := uint32(h>>32) | 1
		slot := h & 511
		for {
			cur := tags[slot]
			if cur == 0 {
				tags[slot] = tag
				distinct++
				break
			}
			if cur == tag {
				break
			}
			slot = (slot + 1) & 511
		}
	}
	return distinct >= 245
}

func radixSample256Int64NearUnique(vals []int64) bool {
	return radixSample256SliceNearUnique(vals)
}

func tryLocalPreAggDenseI64I64DictCountStar[C1, C2 ~int64 | ~uint32](
	ctx context.Context,
	k0s []int64,
	c1 *collections.ProjectedColumnSlice,
	k1Codes []C1,
	k1IsLUT bool,
	k1IntExtField extractFieldKind,
	lutVals []int64,
	lutNulls []uint8,
	strCodes []C2,
	sc *collections.ProjectedColumnSlice,
	uDict uint32,
	batchRows int,
	w *radixPhase1Worker,
	store *radixSpillStore,
	shift uint,
	perWorkerPreAggBudget int64,
	filtered bool,
	matched []int,
	deferDictFlush bool,
) (done bool, startRow int, remMatched []int, err error) {
	n := batchRows
	if filtered {
		n = len(matched)
	}
	if n == 0 {
		return true, 0, nil, nil
	}
	if err := ctx.Err(); err != nil {
		return false, 0, nil, err
	}
	lp := w.localPreAgg
	lutI8 := w.extractValsI8[1]
	useI8 := k1IsLUT && len(lutI8) > 0 && !w.extractI8HasNull[1] && !filtered
	if useI8 {
		uLutI8 := uint32(len(lutI8))
		k0s = k0s[:n]
		k1Codes = k1Codes[:n]
		strCodes = strCodes[:n]

		prevK0 := k0s[0]
		prevC1 := k1Codes[0]
		prevCode := strCodes[0]
		var runCount int64 = 1
		for blk := 1; blk < n; {
			if blk > 1 {
				if err := ctx.Err(); err != nil {
					return false, 0, nil, err
				}
			}
			blkEnd := min(blk+4096, n)
			_ = k0s[blkEnd-1]
			_ = k1Codes[blkEnd-1]
			_ = strCodes[blkEnd-1]
			for iter := blk; iter < blkEnd; iter++ {
				k0 := k0s[iter]
				c1v := k1Codes[iter]
				cv := strCodes[iter]
				if k0 == prevK0 && c1v == prevC1 && cv == prevCode {
					runCount++
					continue
				}
				var k1 int64
				var nm uint8
				if uc1 := uint32(prevC1); uc1 < uLutI8 {
					k1 = int64(lutI8[uc1])
				} else {
					nm |= 2
				}
				var code uint32
				if uc := uint32(prevCode); uc < uDict {
					code = uc
				} else {
					nm |= 4
				}
				idx, isNew := lp.findOrInsertI64I64Dict(prevK0, k1, code, nm)
				if isNew {
					lp.counts[idx] = runCount
				} else {
					lp.counts[idx] += runCount
				}
				lp.windowRows += int(runCount)
				if isNew && ((!lp.earlyChecked && lp.count == lp.earlyCheck) || lp.count == lp.maxEntries) {
					bailed, herr := w.handleDictPreAggNewKey(ctx, sc, store, shift, perWorkerPreAggBudget)
					if herr != nil {
						return false, 0, nil, herr
					}
					if bailed {
						return false, iter, nil, nil
					}
				}
				prevK0 = k0
				prevC1 = c1v
				prevCode = cv
				runCount = 1
			}
			blk = blkEnd
		}
		var k1 int64
		var nm uint8
		if uc1 := uint32(prevC1); uc1 < uLutI8 {
			k1 = int64(lutI8[uc1])
		} else {
			nm |= 2
		}
		var code uint32
		if uc := uint32(prevCode); uc < uDict {
			code = uc
		} else {
			nm |= 4
		}
		idx, isNew := lp.findOrInsertI64I64Dict(prevK0, k1, code, nm)
		if isNew {
			lp.counts[idx] = runCount
		} else {
			lp.counts[idx] += runCount
		}
		lp.windowRows += int(runCount)
		if isNew && ((!lp.earlyChecked && lp.count == lp.earlyCheck) || lp.count == lp.maxEntries) {
			bailed, herr := w.handleDictPreAggNewKey(ctx, sc, store, shift, perWorkerPreAggBudget)
			if herr != nil {
				return false, 0, nil, herr
			}
			if bailed {
				return true, 0, nil, nil
			}
		}
	} else {
		uLut := uint32(len(lutVals))
		lutHasNull := false
		if k1IsLUT {
			for _, nl := range lutNulls {
				if nl != 0 {
					lutHasNull = true
					break
				}
			}
		}

		if k1IsLUT && !lutHasNull && !filtered {
			k0s = k0s[:n]
			k1Codes = k1Codes[:n]
			strCodes = strCodes[:n]
			flushRunLUT := func(pk0 int64, pC1 C1, pCode C2, runCnt int64) (bool, error) {
				var k1 int64
				var nm uint8
				if uc1 := uint32(pC1); uc1 < uLut {
					k1 = lutVals[uc1]
				} else {
					nm |= 2
				}
				var code uint32
				if uc := uint32(pCode); uc < uDict {
					code = uc
				} else {
					nm |= 4
				}
				idx, isNew := lp.findOrInsertI64I64Dict(pk0, k1, code, nm)
				if isNew {
					lp.counts[idx] = runCnt
				} else {
					lp.counts[idx] += runCnt
				}
				lp.windowRows += int(runCnt)
				if isNew && ((!lp.earlyChecked && lp.count == lp.earlyCheck) || lp.count == lp.maxEntries) {
					return w.handleDictPreAggNewKey(ctx, sc, store, shift, perWorkerPreAggBudget)
				}
				return false, nil
			}

			prevK0 := k0s[0]
			prevC1 := k1Codes[0]
			prevCode := strCodes[0]
			var runCount int64 = 1
			for blk := 1; blk < n; {
				if blk > 1 {
					if err := ctx.Err(); err != nil {
						return false, 0, nil, err
					}
				}
				blkEnd := min(blk+4096, n)
				_ = k0s[blkEnd-1]
				_ = k1Codes[blkEnd-1]
				_ = strCodes[blkEnd-1]
				for iter := blk; iter < blkEnd; iter++ {
					k0 := k0s[iter]
					c1v := k1Codes[iter]
					cv := strCodes[iter]
					if k0 == prevK0 && c1v == prevC1 && cv == prevCode {
						runCount++
						continue
					}
					bailed, herr := flushRunLUT(prevK0, prevC1, prevCode, runCount)
					if herr != nil {
						return false, 0, nil, herr
					}
					if bailed {
						return false, iter, nil, nil
					}
					prevK0 = k0
					prevC1 = c1v
					prevCode = cv
					runCount = 1
				}
				blk = blkEnd
			}
			bailed, herr := flushRunLUT(prevK0, prevC1, prevCode, runCount)
			if herr != nil {
				return false, 0, nil, herr
			}
			if bailed {
				return true, 0, nil, nil
			}
		} else if !k1IsLUT && k1IntExtField != 0 && !filtered {
			k1s := c1.Int64s
			k0s = k0s[:n]
			k1s = k1s[:n]
			strCodes = strCodes[:n]
			prevK0 := k0s[0]
			prevK1 := evalRadixFastInt64Extract(k1IntExtField, k1s[0])
			prevCode := strCodes[0]
			var runCount int64 = 1
			for blk := 1; blk < n; {
				if blk > 1 {
					if err := ctx.Err(); err != nil {
						return false, 0, nil, err
					}
				}
				blkEnd := min(blk+4096, n)
				_ = k0s[blkEnd-1]
				_ = k1s[blkEnd-1]
				_ = strCodes[blkEnd-1]
				for iter := blk; iter < blkEnd; iter++ {
					k0 := k0s[iter]
					k1 := evalRadixFastInt64Extract(k1IntExtField, k1s[iter])
					cv := strCodes[iter]
					if k0 == prevK0 && k1 == prevK1 && cv == prevCode {
						runCount++
						continue
					}
					var nm uint8
					var code uint32
					if uc := uint32(prevCode); uc < uDict {
						code = uc
					} else {
						nm |= 4
					}
					idx, isNew := lp.findOrInsertI64I64Dict(prevK0, prevK1, code, nm)
					if isNew {
						lp.counts[idx] = runCount
					} else {
						lp.counts[idx] += runCount
					}
					lp.windowRows += int(runCount)
					if isNew && ((!lp.earlyChecked && lp.count == lp.earlyCheck) || lp.count == lp.maxEntries) {
						bailed, herr := w.handleDictPreAggNewKey(ctx, sc, store, shift, perWorkerPreAggBudget)
						if herr != nil {
							return false, 0, nil, herr
						}
						if bailed {
							return false, iter, nil, nil
						}
					}
					prevK0 = k0
					prevK1 = k1
					prevCode = cv
					runCount = 1
				}
				blk = blkEnd
			}
			var nm uint8
			var code uint32
			if uc := uint32(prevCode); uc < uDict {
				code = uc
			} else {
				nm |= 4
			}
			idx, isNew := lp.findOrInsertI64I64Dict(prevK0, prevK1, code, nm)
			if isNew {
				lp.counts[idx] = runCount
			} else {
				lp.counts[idx] += runCount
			}
			lp.windowRows += int(runCount)
			if isNew && ((!lp.earlyChecked && lp.count == lp.earlyCheck) || lp.count == lp.maxEntries) {
				bailed, herr := w.handleDictPreAggNewKey(ctx, sc, store, shift, perWorkerPreAggBudget)
				if herr != nil {
					return false, 0, nil, herr
				}
				if bailed {
					return true, 0, nil, nil
				}
			}
		} else {
			k1s := c1.Int64s
			useI8Fallback := k1IsLUT && len(lutI8) > 0 && !w.extractI8HasNull[1]
			uLutFallback := uLut
			if useI8Fallback {
				uLutFallback = uint32(len(lutI8))
			}
			readK1 := func(r int) (int64, uint8) {
				if !k1IsLUT {
					if k1IntExtField != 0 {
						return evalRadixFastInt64Extract(k1IntExtField, k1s[r]), 0
					}
					return k1s[r], 0
				}
				uc1 := uint32(k1Codes[r])
				if useI8Fallback {
					if uc1 < uLutFallback {
						return int64(lutI8[uc1]), 0
					}
					return 0, 2
				}
				if uc1 < uLut && (!lutHasNull || lutNulls[uc1] == 0) {
					return lutVals[uc1], 0
				}
				return 0, 2
			}
			flushRunGen := func(pk0, pk1 int64, pnm1 uint8, pCode C2, runCnt int64) (bool, error) {
				nm := pnm1
				var code uint32
				if uc := uint32(pCode); uc < uDict {
					code = uc
				} else {
					nm |= 4
				}
				idx, isNew := lp.findOrInsertI64I64Dict(pk0, pk1, code, nm)
				if isNew {
					lp.counts[idx] = runCnt
				} else {
					lp.counts[idx] += runCnt
				}
				lp.windowRows += int(runCnt)
				if isNew && ((!lp.earlyChecked && lp.count == lp.earlyCheck) || lp.count == lp.maxEntries) {
					return w.handleDictPreAggNewKey(ctx, sc, store, shift, perWorkerPreAggBudget)
				}
				return false, nil
			}
			r0 := 0
			if filtered {
				r0 = matched[0]
			}
			prevK0 := k0s[r0]
			prevK1, prevNM1 := readK1(r0)
			prevCode := strCodes[r0]
			var runCount int64 = 1
			for blk := 1; blk < n; {
				if blk > 1 {
					if err := ctx.Err(); err != nil {
						return false, 0, nil, err
					}
				}
				blkEnd := min(blk+4096, n)
				for iter := blk; iter < blkEnd; iter++ {
					r := iter
					if filtered {
						r = matched[iter]
					}
					k0 := k0s[r]
					k1, nm1 := readK1(r)
					cv := strCodes[r]
					if k0 == prevK0 && k1 == prevK1 && nm1 == prevNM1 && cv == prevCode {
						runCount++
						continue
					}
					bailed, herr := flushRunGen(prevK0, prevK1, prevNM1, prevCode, runCount)
					if herr != nil {
						return false, 0, nil, herr
					}
					if bailed {
						if filtered {
							return false, 0, matched[iter:], nil
						}
						return false, iter, nil, nil
					}
					prevK0 = k0
					prevK1 = k1
					prevNM1 = nm1
					prevCode = cv
					runCount = 1
				}
				blk = blkEnd
			}
			bailed, herr := flushRunGen(prevK0, prevK1, prevNM1, prevCode, runCount)
			if herr != nil {
				return false, 0, nil, herr
			}
			if bailed {
				return true, 0, nil, nil
			}
		}
	}

	if !deferDictFlush {
		if err := w.finishLocalPreAggDictBatch(ctx, sc, store, shift, perWorkerPreAggBudget); err != nil {
			return false, 0, nil, err
		}
	}
	return true, 0, nil, nil
}

func (cp *CompiledPlan) tryLocalPreAggDensePairCountStar(
	ctx context.Context,
	k0s, k1s []int64,
	batchRows int,
	w *radixPhase1Worker,
	store *radixSpillStore,
	shift uint,
	filtered bool,
	matched []int,
) (done bool, startRow int, remMatched []int, err error) {
	n := batchRows
	if filtered {
		n = len(matched)
	}
	if n == 0 {
		return true, 0, nil, nil
	}
	if err := ctx.Err(); err != nil {
		return false, 0, nil, err
	}
	lp := w.localPreAgg

	flushRun := func(pk0, pk1, runCnt int64) (bool, error) {
		idx, isNew := lp.findOrInsertPair(pk0, pk1, 0)
		if isNew {
			lp.counts[idx] = runCnt
		} else {
			lp.counts[idx] += runCnt
		}
		lp.windowRows += int(runCnt)
		if isNew && ((!lp.earlyChecked && lp.count == lp.earlyCheck) || lp.count == lp.maxEntries) {
			bailed, _, herr := w.handleFlatI64PreAggNewKey(ctx, store, shift)
			return bailed, herr
		}
		return false, nil
	}

	var prevK0, prevK1 int64
	var runCount int64 = 1

	if filtered {
		r0 := matched[0]
		prevK0 = k0s[r0]
		prevK1 = k1s[r0]
		for blk := 1; blk < n; {
			if blk > 1 {
				if err := ctx.Err(); err != nil {
					return false, 0, nil, err
				}
			}
			blkEnd := min(blk+4096, n)
			_ = matched[blkEnd-1]
			for iter := blk; iter < blkEnd; iter++ {
				r := matched[iter]
				k0 := k0s[r]
				k1 := k1s[r]
				if k0 == prevK0 && k1 == prevK1 {
					runCount++
					continue
				}
				bailed, herr := flushRun(prevK0, prevK1, runCount)
				if herr != nil {
					return false, 0, nil, herr
				}
				if bailed {
					return false, 0, matched[iter:], nil
				}
				prevK0 = k0
				prevK1 = k1
				runCount = 1
			}
			blk = blkEnd
		}
	} else {
		k0s = k0s[:n]
		k1s = k1s[:n]
		prevK0 = k0s[0]
		prevK1 = k1s[0]
		for blk := 1; blk < n; {
			if blk > 1 {
				if err := ctx.Err(); err != nil {
					return false, 0, nil, err
				}
			}
			blkEnd := min(blk+4096, n)
			_ = k0s[blkEnd-1]
			_ = k1s[blkEnd-1]
			for iter := blk; iter < blkEnd; iter++ {
				k0 := k0s[iter]
				k1 := k1s[iter]
				if k0 == prevK0 && k1 == prevK1 {
					runCount++
					continue
				}
				bailed, herr := flushRun(prevK0, prevK1, runCount)
				if herr != nil {
					return false, 0, nil, herr
				}
				if bailed {
					return false, iter, nil, nil
				}
				prevK0 = k0
				prevK1 = k1
				runCount = 1
			}
			blk = blkEnd
		}
	}

	if _, herr := flushRun(prevK0, prevK1, runCount); herr != nil {
		return false, 0, nil, herr
	}
	return true, 0, nil, nil
}

func (cp *CompiledPlan) tryLocalPreAggDensePairCountStar2IntSumAvg(
	ctx context.Context,
	k0s, k1s, v0s, v1s []int64,
	cIdx, s0Idx, s1Idx int,
	batchRows int,
	w *radixPhase1Worker,
	store *radixSpillStore,
	shift uint,
	filtered bool,
	matched []int,
) (done bool, startRow int, remMatched []int, err error) {
	n := batchRows
	if filtered {
		n = len(matched)
	}
	if n == 0 {
		return true, 0, nil, nil
	}
	if err := ctx.Err(); err != nil {
		return false, 0, nil, err
	}
	lp := w.localPreAgg

	flushRun := func(pk0, pk1, rCnt, rSum0, rSum1 int64) (bool, error) {
		idx, isNew := lp.findOrInsertPair(pk0, pk1, 0)
		base := idx * 3
		if isNew {
			lp.aggs[base+cIdx] = radixAggState{count: rCnt}
			lp.aggs[base+s0Idx] = radixAggState{count: rCnt, i64: rSum0, hi: rSum0 >> 63}
			lp.aggs[base+s1Idx] = radixAggState{count: rCnt, i64: rSum1, hi: rSum1 >> 63}
		} else {
			lp.aggs[base+cIdx].count += rCnt

			st0 := &lp.aggs[base+s0Idx]
			prev0 := uint64(st0.i64)
			next0 := prev0 + uint64(rSum0)
			st0.i64 = int64(next0)
			if next0 < prev0 {
				st0.hi++
			}
			if rSum0 < 0 {
				st0.hi--
			}
			st0.count += rCnt

			st1 := &lp.aggs[base+s1Idx]
			prev1 := uint64(st1.i64)
			next1 := prev1 + uint64(rSum1)
			st1.i64 = int64(next1)
			if next1 < prev1 {
				st1.hi++
			}
			if rSum1 < 0 {
				st1.hi--
			}
			st1.count += rCnt
		}
		lp.windowRows += int(rCnt)
		if isNew && ((!lp.earlyChecked && lp.count == lp.earlyCheck) || lp.count == lp.maxEntries) {
			bailed, _, herr := w.handleFlatI64PreAggNewKey(ctx, store, shift)
			return bailed, herr
		}
		return false, nil
	}

	var prevK0, prevK1, runSum0, runSum1 int64
	var runCount int64 = 1

	if filtered {
		r0 := matched[0]
		prevK0 = k0s[r0]
		prevK1 = k1s[r0]
		runSum0 = v0s[r0]
		runSum1 = v1s[r0]
		for blk := 1; blk < n; {
			if blk > 1 {
				if err := ctx.Err(); err != nil {
					return false, 0, nil, err
				}
			}
			blkEnd := min(blk+4096, n)
			_ = matched[blkEnd-1]
			for iter := blk; iter < blkEnd; iter++ {
				r := matched[iter]
				k0 := k0s[r]
				k1 := k1s[r]
				v0 := v0s[r]
				v1 := v1s[r]
				if k0 == prevK0 && k1 == prevK1 {
					s0 := runSum0 + v0
					s1 := runSum1 + v1
					if ((s0^runSum0)&(s0^v0))|((s1^runSum1)&(s1^v1)) >= 0 {
						runSum0 = s0
						runSum1 = s1
						runCount++
						continue
					}
				}
				bailed, herr := flushRun(prevK0, prevK1, runCount, runSum0, runSum1)
				if herr != nil {
					return false, 0, nil, herr
				}
				if bailed {
					return false, 0, matched[iter:], nil
				}
				prevK0 = k0
				prevK1 = k1
				runSum0 = v0
				runSum1 = v1
				runCount = 1
			}
			blk = blkEnd
		}
	} else {
		k0s = k0s[:n]
		k1s = k1s[:n]
		v0s = v0s[:n]
		v1s = v1s[:n]
		prevK0 = k0s[0]
		prevK1 = k1s[0]
		runSum0 = v0s[0]
		runSum1 = v1s[0]
		for blk := 1; blk < n; {
			if blk > 1 {
				if err := ctx.Err(); err != nil {
					return false, 0, nil, err
				}
			}
			blkEnd := min(blk+4096, n)
			_ = k0s[blkEnd-1]
			_ = k1s[blkEnd-1]
			_ = v0s[blkEnd-1]
			_ = v1s[blkEnd-1]
			for iter := blk; iter < blkEnd; iter++ {
				k0 := k0s[iter]
				k1 := k1s[iter]
				v0 := v0s[iter]
				v1 := v1s[iter]
				if k0 == prevK0 && k1 == prevK1 {
					s0 := runSum0 + v0
					s1 := runSum1 + v1
					if ((s0^runSum0)&(s0^v0))|((s1^runSum1)&(s1^v1)) >= 0 {
						runSum0 = s0
						runSum1 = s1
						runCount++
						continue
					}
				}
				bailed, herr := flushRun(prevK0, prevK1, runCount, runSum0, runSum1)
				if herr != nil {
					return false, 0, nil, herr
				}
				if bailed {
					return false, iter, nil, nil
				}
				prevK0 = k0
				prevK1 = k1
				runSum0 = v0
				runSum1 = v1
				runCount = 1
			}
			blk = blkEnd
		}
	}

	if _, herr := flushRun(prevK0, prevK1, runCount, runSum0, runSum1); herr != nil {
		return false, 0, nil, herr
	}
	return true, 0, nil, nil
}

func (cp *CompiledPlan) tryLocalPreAggBatch(
	ctx context.Context,
	plan *radixGroupByPlan,
	batch *collections.ProjectedColumnBatch,
	w *radixPhase1Worker,
	store *radixSpillStore,
	shift uint,
	perWorkerPreAggBudget int64,
	hasExtLUT [2]bool,
	hasExtLUTNull [2]bool,
	preparedLUTs *radixBatchComputedLUTs,
	filtered bool,
	matched []int,
) (done bool, startRow int, remMatched []int, err error) {
	if !plan.supportsLocalPreAgg {
		return false, 0, matched, nil
	}
	if store.isPreAggDisabled() {
		if w.localPreAgg == nil {
			w.localPreAgg = &radixLocalPreAgg{
				plan:      plan,
				sem:       cp.opts.NullSemantics,
				isFlatI64: plan.useFlatI64Table(),
				disabled:  true,
			}
		} else {
			w.localPreAgg.disabled = true
		}
		return false, 0, matched, nil
	}
	var sc *collections.ProjectedColumnSlice
	var strCodes []int64
	var strCodesU32 []uint32
	var scValid, scMissing []bool
	var strNullable bool
	var uDict uint32
	isDictShape := plan.shape == radixShapeInt64String || plan.shape == radixShapeInt64Int64String
	if isDictShape {
		sc = &batch.Columns[plan.strKeySlot]
		dLen := radixDictLen(sc)
		if dLen <= 0 {
			return false, 0, matched, nil
		}
		strCodes = sc.DictCodes
		strCodesU32 = sc.DictCodesU32
		scValid = sc.Valid
		scMissing = sc.Missing
		strNullable = scValid != nil || scMissing != nil
		uDict = uint32(dLen)
	}

	if w.localPreAgg == nil {
		if _, _, ok := chooseRadixLocalPreAggSize(plan, perWorkerPreAggBudget); !ok {
			w.localPreAgg = &radixLocalPreAgg{
				plan:      plan,
				sem:       cp.opts.NullSemantics,
				isFlatI64: plan.useFlatI64Table(),
				disabled:  true,
			}
			return false, 0, matched, nil
		}
		// Start with a lightweight zero-slice strike tracker; backing hash-table
		// slices are materialized only once the batch-local 256-row uniqueness
		// probe confirms the stream is not near-unique.
		w.localPreAgg = &radixLocalPreAgg{
			plan:       plan,
			sem:        cp.opts.NullSemantics,
			isFlatI64:  plan.useFlatI64Table(),
			bypassStep: radixLocalPreAggBypassInit,
		}
	}
	lp := w.localPreAgg
	if lp.disabled || store.isPreAggDisabled() {
		lp.disabled = true
		return false, 0, matched, nil
	}

	deferDictFlush := isDictShape && preparedLUTs != nil && preparedLUTs.deferDictFlush
	if isDictShape {
		if preparedLUTs != nil && preparedLUTs.deferDictFlush {
			if !preparedLUTs.dictPreAggChecked {
				preparedLUTs.dictPreAggChecked = true
				if lp.partSkipLeft > 0 {
					lp.partSkipLeft--
					preparedLUTs.skipDictPreAgg = true
					return false, 0, matched, nil
				}
			} else if preparedLUTs.skipDictPreAgg || lp.partSkipLeft > 0 {
				return false, 0, matched, nil
			}
		} else if lp.partSkipLeft > 0 {
			lp.partSkipLeft--
			return false, 0, matched, nil
		}
	} else {
		rowCount := batch.Rows
		if filtered {
			rowCount = len(matched)
		}
		if lp.bypassLeft > 0 {
			if lp.bypassLeft >= rowCount {
				lp.bypassLeft -= rowCount
				return false, 0, matched, nil
			}
			lp.bypassLeft = 0
		}
	}

	// Local pre-aggregation is about to aggregate and may flush into w.bufs;
	// finalize and invalidate any batch-scoped raw int64 scatter cursors first
	// so open raw blocks are never overwritten or invalidated.
	preparedLUTs.syncOpenScatterCursors(w)

	unallocatedLP := (lp.isFlatI64 && cap(lp.flatI64) == 0) || (!lp.isFlatI64 && cap(lp.slotMeta) == 0)
	if unallocatedLP {
		sampleNearUnique := false
		if !filtered && batch.Visible == nil && batch.Rows >= 512 {
			if plan.numIntKeys >= 1 && !plan.intKeys[0].isComputed() {
				c0 := &batch.Columns[plan.intKeys[0].colSlot]
				if c0.Valid == nil && c0.Missing == nil && len(c0.Int64s) >= 256 {
					sampleNearUnique = radixSample256SliceNearUnique(c0.Int64s[:256])
				}
			}
			if !sampleNearUnique && isDictShape && !strNullable {
				if len(strCodesU32) >= 256 {
					sampleNearUnique = radixSample256SliceNearUnique(strCodesU32[:256])
				} else if len(strCodes) >= 256 {
					sampleNearUnique = radixSample256SliceNearUnique(strCodes[:256])
				}
			}
		}
		if sampleNearUnique {
			store.recordPreAggWindow(true, true)
			lp.lowHitStrikes++
			lp.nearUniqueStrikes++
			if lp.nearUniqueStrikes >= radixLocalPreAggNearUniqueStrikes || lp.lowHitStrikes >= radixLocalPreAggLowHitStrikes || store.isPreAggDisabled() {
				lp.disabled = true
			} else if isDictShape {
				if lp.partSkipStep == 0 {
					lp.partSkipStep = radixLocalPreAggPartSkipInit
				} else {
					lp.partSkipStep = min(lp.partSkipStep*2, radixLocalPreAggPartSkipMax)
				}
				lp.partSkipLeft = lp.partSkipStep
			} else {
				lp.bypassLeft = lp.bypassStep
				lp.bypassStep = min(lp.bypassStep*2, radixLocalPreAggBypassMax)
			}
			return false, 0, matched, nil
		}
		savedNU := lp.nearUniqueStrikes
		savedLH := lp.lowHitStrikes
		savedBS := lp.bypassStep
		savedPS := lp.partSkipStep
		lp = acquireRadixLocalPreAgg(plan, cp.opts.NullSemantics, perWorkerPreAggBudget)
		lp.nearUniqueStrikes = savedNU
		lp.lowHitStrikes = savedLH
		lp.bypassStep = savedBS
		lp.partSkipStep = savedPS
		w.localPreAgg = lp
		if lp.disabled {
			return false, 0, matched, nil
		}
	}

	useFlatI64 := plan.useFlatI64Table()
	if useFlatI64 && !plan.intKeys[0].isComputed() && batch.Visible == nil {
		kc := &batch.Columns[plan.intKeys[0].colSlot]
		if kc.Valid == nil && kc.Missing == nil && (filtered || len(kc.Int64s) >= batch.Rows) {
			return cp.tryLocalPreAggDenseFlatI64(ctx, kc.Int64s, batch.Rows, w, store, shift, filtered, matched)
		}
	}
	if useFlatI64 && hasExtLUT[0] && batch.Visible == nil {
		kc := &batch.Columns[plan.intKeys[0].colSlot]
		if kc.Valid == nil && kc.Missing == nil && (filtered || len(kc.DictCodesU32) >= batch.Rows || len(kc.DictCodes) >= batch.Rows) &&
			len(w.extractVals[0]) > 0 && !hasExtLUTNull[0] {
			if len(kc.DictCodesU32) >= batch.Rows || (filtered && len(kc.DictCodesU32) > 0) {
				return tryLocalPreAggDenseLUTFlatI64(ctx, kc.DictCodesU32, w.extractVals[0], batch.Rows, w, store, shift, filtered, matched)
			}
			return tryLocalPreAggDenseLUTFlatI64(ctx, kc.DictCodes, w.extractVals[0], batch.Rows, w, store, shift, filtered, matched)
		}
	}
	if plan.shape == radixShapeInt64String && plan.countStarOnly && !plan.intKeys[0].isComputed() && batch.Visible == nil && !strNullable {
		c0 := &batch.Columns[plan.intKeys[0].colSlot]
		if c0.Valid == nil && c0.Missing == nil && (filtered || (len(c0.Int64s) >= batch.Rows && (len(strCodesU32) >= batch.Rows || len(strCodes) >= batch.Rows))) {
			if len(strCodesU32) >= batch.Rows || (filtered && len(strCodesU32) > 0) {
				return tryLocalPreAggDenseI64DictCountStar(ctx, c0.Int64s, strCodesU32, sc, uDict, batch.Rows, w, store, shift, perWorkerPreAggBudget, filtered, matched, deferDictFlush)
			}
			return tryLocalPreAggDenseI64DictCountStar(ctx, c0.Int64s, strCodes, sc, uDict, batch.Rows, w, store, shift, perWorkerPreAggBudget, filtered, matched, deferDictFlush)
		}
	}
	if plan.shape == radixShapeInt64Int64String && plan.countStarOnly && !plan.intKeys[0].isComputed() &&
		(!plan.intKeys[1].isComputed() || hasExtLUT[1] || (plan.intKeys[1].isExtract && !plan.intKeys[1].isStrExtract && plan.intKeys[1].extractTransform == radixExtractIntDirect && isRadixFastInt64ExtractField(plan.intKeys[1].extractField))) &&
		batch.Visible == nil && !strNullable {
		c0 := &batch.Columns[plan.intKeys[0].colSlot]
		c1 := &batch.Columns[plan.intKeys[1].colSlot]
		k1IsLUT := hasExtLUT[1]
		var k1IntExtField extractFieldKind
		if !k1IsLUT && plan.intKeys[1].isExtract && !plan.intKeys[1].isStrExtract {
			k1IntExtField = plan.intKeys[1].extractField
		}
		c1OK := c1.Valid == nil && c1.Missing == nil &&
			(filtered || (!k1IsLUT && len(c1.Int64s) >= batch.Rows) || (k1IsLUT && (len(c1.DictCodesU32) >= batch.Rows || len(c1.DictCodes) >= batch.Rows)))
		if c0.Valid == nil && c0.Missing == nil && c1OK &&
			(filtered || (len(c0.Int64s) >= batch.Rows && (len(strCodesU32) >= batch.Rows || len(strCodes) >= batch.Rows))) {
			k1U32 := k1IsLUT && (len(c1.DictCodesU32) >= batch.Rows || (filtered && len(c1.DictCodesU32) > 0))
			strU32 := len(strCodesU32) >= batch.Rows || (filtered && len(strCodesU32) > 0)
			switch {
			case k1U32 && strU32:
				return tryLocalPreAggDenseI64I64DictCountStar(ctx, c0.Int64s, c1, c1.DictCodesU32, k1IsLUT, k1IntExtField, w.extractVals[1], w.extractNull[1], strCodesU32, sc, uDict, batch.Rows, w, store, shift, perWorkerPreAggBudget, filtered, matched, deferDictFlush)
			case strU32:
				return tryLocalPreAggDenseI64I64DictCountStar(ctx, c0.Int64s, c1, c1.DictCodes, k1IsLUT, k1IntExtField, w.extractVals[1], w.extractNull[1], strCodesU32, sc, uDict, batch.Rows, w, store, shift, perWorkerPreAggBudget, filtered, matched, deferDictFlush)
			case k1U32:
				return tryLocalPreAggDenseI64I64DictCountStar(ctx, c0.Int64s, c1, c1.DictCodesU32, k1IsLUT, k1IntExtField, w.extractVals[1], w.extractNull[1], strCodes, sc, uDict, batch.Rows, w, store, shift, perWorkerPreAggBudget, filtered, matched, deferDictFlush)
			default:
				return tryLocalPreAggDenseI64I64DictCountStar(ctx, c0.Int64s, c1, c1.DictCodes, k1IsLUT, k1IntExtField, w.extractVals[1], w.extractNull[1], strCodes, sc, uDict, batch.Rows, w, store, shift, perWorkerPreAggBudget, filtered, matched, deferDictFlush)
			}
		}
	}
	if plan.shape == radixShapeInt64Pair && !plan.intKeys[0].isComputed() && !plan.intKeys[1].isComputed() && batch.Visible == nil {
		c0 := &batch.Columns[plan.intKeys[0].colSlot]
		c1 := &batch.Columns[plan.intKeys[1].colSlot]
		if c0.Valid == nil && c0.Missing == nil && c1.Valid == nil && c1.Missing == nil &&
			(filtered || (len(c0.Int64s) >= batch.Rows && len(c1.Int64s) >= batch.Rows)) {
			if plan.countStarOnly {
				return cp.tryLocalPreAggDensePairCountStar(ctx, c0.Int64s, c1.Int64s, batch.Rows, w, store, shift, filtered, matched)
			}
			if len(plan.aggs) == 3 {
				cIdx, s0Idx, s1Idx := -1, -1, -1
				for ai, spec := range plan.aggs {
					if spec.op == AggCountStar {
						cIdx = ai
					} else if !spec.isFloat && (spec.op == AggSum || spec.op == AggAvg) {
						if s0Idx < 0 {
							s0Idx = ai
						} else if s1Idx < 0 {
							s1Idx = ai
						}
					}
				}
				if cIdx >= 0 && s0Idx >= 0 && s1Idx >= 0 {
					ac0 := &batch.Columns[plan.aggs[s0Idx].colSlot]
					ac1 := &batch.Columns[plan.aggs[s1Idx].colSlot]
					if ac0.Valid == nil && ac0.Missing == nil && ac1.Valid == nil && ac1.Missing == nil &&
						(filtered || (len(ac0.Int64s) >= batch.Rows && len(ac1.Int64s) >= batch.Rows)) {
						return cp.tryLocalPreAggDensePairCountStar2IntSumAvg(
							ctx, c0.Int64s, c1.Int64s, ac0.Int64s, ac1.Int64s,
							cIdx, s0Idx, s1Idx, batch.Rows, w, store, shift, filtered, matched,
						)
					}
				}
			}
		}
	}

	var hk0, hk1 radixHoistedIntKey
	if plan.numIntKeys >= 1 {
		hk0 = hoistRadixIntKey(&batch.Columns[plan.intKeys[0].colSlot], plan.intKeys[0], hasExtLUT[0], w.extractVals[0], w.extractNull[0])
	}
	if plan.numIntKeys == 2 {
		hk1 = hoistRadixIntKey(&batch.Columns[plan.intKeys[1].colSlot], plan.intKeys[1], hasExtLUT[1], w.extractVals[1], w.extractNull[1])
	}

	numAggs := len(plan.aggs)
	var hAggStack [8]radixHoistedAggInput
	var hAggs []radixHoistedAggInput
	if !plan.countStarOnly && numAggs > 0 {
		if len(plan.aggInputs) <= len(hAggStack) {
			hAggs = hAggStack[:len(plan.aggInputs)]
		} else {
			hAggs = make([]radixHoistedAggInput, len(plan.aggInputs))
		}
		hoistRadixAggInputs(batch, plan, hAggs)
	}

	sem := cp.opts.NullSemantics
	aggs := plan.aggs
	countStarOnly := plan.countStarOnly
	shape := plan.shape
	vis := batch.Visible
	iterN := batch.Rows
	if filtered {
		iterN = len(matched)
	}

	for iter := 0; iter < iterN; iter++ {
		if iter&4095 == 0 {
			if err := ctx.Err(); err != nil {
				return false, 0, nil, err
			}
		}
		var r int
		if filtered {
			r = matched[iter]
		} else {
			if vis != nil && !vis[iter] {
				continue
			}
			r = iter
		}

		var idx int
		var isNew bool
		switch shape {
		case radixShapeInt64:
			k0, isNull := hk0.read(r)
			if useFlatI64 {
				isNew = lp.addFlatI64(k0, isNull, 1)
			} else {
				var nm uint8
				if isNull {
					nm = 1
					k0 = 0
				}
				idx, isNew = lp.findOrInsertI64(k0, nm)
			}
		case radixShapeInt64Pair:
			k0, n0 := hk0.read(r)
			k1, n1 := hk1.read(r)
			var nm uint8
			if n0 {
				nm |= 1
				k0 = 0
			}
			if n1 {
				nm |= 2
				k1 = 0
			}
			idx, isNew = lp.findOrInsertPair(k0, k1, nm)
		case radixShapeInt64String:
			k0, n0 := hk0.read(r)
			var nm uint8
			if n0 {
				nm |= 1
				k0 = 0
			}
			var code uint32
			if strNullable && ((scMissing != nil && scMissing[r]) || (scValid != nil && !scValid[r])) {
				nm |= 2
			} else if strCodesU32 != nil {
				if uc := strCodesU32[r]; uc < uDict {
					code = uc
				} else {
					nm |= 2
				}
			} else if uc := uint32(strCodes[r]); uc < uDict {
				code = uc
			} else {
				nm |= 2
			}
			idx, isNew = lp.findOrInsertI64Dict(k0, code, nm)
		case radixShapeInt64Int64String:
			k0, n0 := hk0.read(r)
			k1, n1 := hk1.read(r)
			var nm uint8
			if n0 {
				nm |= 1
				k0 = 0
			}
			if n1 {
				nm |= 2
				k1 = 0
			}
			var code uint32
			if strNullable && ((scMissing != nil && scMissing[r]) || (scValid != nil && !scValid[r])) {
				nm |= 4
			} else if strCodesU32 != nil {
				if uc := strCodesU32[r]; uc < uDict {
					code = uc
				} else {
					nm |= 4
				}
			} else if uc := uint32(strCodes[r]); uc < uDict {
				code = uc
			} else {
				nm |= 4
			}
			idx, isNew = lp.findOrInsertI64I64Dict(k0, k1, code, nm)
		}
		if hk0.fallback || hk1.fallback {
			return false, 0, nil, errRadixFallback
		}

		if !useFlatI64 {
			if countStarOnly {
				if isNew {
					lp.counts[idx] = 1
				} else {
					lp.counts[idx]++
				}
			} else if numAggs > 0 {
				base := idx * numAggs
				dst := lp.aggs[base : base+numAggs]
				if isNew {
					clear(dst)
				}
				accumulateRowIntoAggStates(dst, aggs, hAggs, r, sem)
			}
		}

		lp.windowRows++
		if !isNew {
			continue
		}

		if !lp.earlyChecked && lp.count == lp.earlyCheck {
			lp.earlyChecked = true
			nearUnique := lp.windowRows*20 < lp.count*21
			// Require >= 11.1% hit rate (>= 1.125x reduction) at earlyCheck so
			// 12–25% duplicate streams stay pre-aggregated while near-unique
			// streams (< 4.8% hit rate) fast-bail immediately.
			lowHitRate := nearUnique || lp.windowRows*8 < lp.count*9
			if lowHitRate {
				var ferr error
				if isDictShape {
					ferr = w.flushLocalPreAggDictPart(ctx, sc, store, shift, perWorkerPreAggBudget)
				} else {
					ferr = w.flushLocalPreAggCrossPart(ctx, store, shift)
				}
				if ferr != nil {
					return false, 0, nil, ferr
				}
				store.recordPreAggWindow(nearUnique, true)
				lp.lowHitStrikes++
				if nearUnique {
					lp.nearUniqueStrikes++
				} else {
					lp.nearUniqueStrikes = 0
				}
				if lp.nearUniqueStrikes >= radixLocalPreAggNearUniqueStrikes || lp.lowHitStrikes >= radixLocalPreAggLowHitStrikes || store.isPreAggDisabled() {
					lp.disabled = true
				}
				if !lp.disabled {
					if isDictShape {
						if lp.partSkipStep == 0 {
							lp.partSkipStep = radixLocalPreAggPartSkipInit
						} else {
							lp.partSkipStep = min(lp.partSkipStep*2, radixLocalPreAggPartSkipMax)
						}
						lp.partSkipLeft = lp.partSkipStep
					} else {
						lp.bypassLeft = lp.bypassStep
						lp.bypassStep = min(lp.bypassStep*2, radixLocalPreAggBypassMax)
					}
				}
				if filtered {
					return false, 0, matched[iter+1:], nil
				}
				return false, iter + 1, nil, nil
			}
			if lp.windowRows*7 >= lp.count*8 {
				store.recordPreAggWindow(false, false)
			}
			lp.nearUniqueStrikes = 0
		}
		if lp.count == lp.maxEntries {
			nearUnique := lp.windowRows*20 < lp.maxEntries*21
			// Require >= 12.5% hit rate (>= 1.143x cardinality reduction) at full
			// table flush while preserving fast-bail for near-unique streams.
			lowHitRate := nearUnique || lp.windowRows*7 < lp.maxEntries*8
			var ferr error
			if isDictShape {
				ferr = w.flushLocalPreAggDictPart(ctx, sc, store, shift, perWorkerPreAggBudget)
			} else {
				ferr = w.flushLocalPreAggCrossPart(ctx, store, shift)
			}
			if ferr != nil {
				return false, 0, nil, ferr
			}
			store.recordPreAggWindow(nearUnique, lowHitRate)
			if lowHitRate {
				lp.lowHitStrikes++
				if nearUnique {
					lp.nearUniqueStrikes++
				} else {
					lp.nearUniqueStrikes = 0
				}
				if lp.nearUniqueStrikes >= radixLocalPreAggNearUniqueStrikes || lp.lowHitStrikes >= radixLocalPreAggLowHitStrikes || store.isPreAggDisabled() {
					lp.disabled = true
				}
				if !lp.disabled {
					if isDictShape {
						if lp.partSkipStep == 0 {
							lp.partSkipStep = radixLocalPreAggPartSkipInit
						} else {
							lp.partSkipStep = min(lp.partSkipStep*2, radixLocalPreAggPartSkipMax)
						}
						lp.partSkipLeft = lp.partSkipStep
					} else {
						lp.bypassLeft = lp.bypassStep
						lp.bypassStep = min(lp.bypassStep*2, radixLocalPreAggBypassMax)
					}
				}
				if filtered {
					return false, 0, matched[iter+1:], nil
				}
				return false, iter + 1, nil, nil
			}
			lp.nearUniqueStrikes = 0
			lp.lowHitStrikes = 0
			if isDictShape {
				lp.partSkipStep = 0
			} else {
				lp.bypassStep = radixLocalPreAggBypassInit
			}
		}
	}

	if isDictShape && !deferDictFlush {
		if err := w.finishLocalPreAggDictBatch(ctx, sc, store, shift, perWorkerPreAggBudget); err != nil {
			return false, 0, nil, err
		}
	}
	return true, 0, nil, nil
}

type radixChunkedDictPreAggKind uint8

const (
	radixChunkedDictNone radixChunkedDictPreAggKind = iota
	radixChunkedDictCountSparse
	radixChunkedDictCountDense
	radixChunkedDictAggs
	radixChunkedDictDistinct
)

// radixChunkedDictPreAgg accumulates dictionary pre-aggregation state across
// bounded selection chunks from the same batch and emits Phase-1 records once
// when the batch finishes, preserving batch-level deduplication without
// unbounded per-batch selection slices.
type radixChunkedDictPreAgg struct {
	kind                  radixChunkedDictPreAggKind
	initialized           bool
	plan                  *radixGroupByPlan
	batch                 *collections.ProjectedColumnBatch
	sc                    *collections.ProjectedColumnSlice
	dictLen               int
	perWorkerPreAggBudget int64
	matchedRows           int
	w                     *radixPhase1Worker
	curGen                uint32
	active                []uint32
	nullCnt               int64
	nullSeen              bool
	numAggs               int
	hAggStack             [8]radixHoistedAggInput
	hAggs                 []radixHoistedAggInput
	nullAggStack          [8]radixAggState
	nullAggs              []radixAggState
}

// admitRadixDictPreAgg reports whether dictLen fits within perWorkerPreAggBudget
// for plan's dictionary pre-aggregation fast path (and for dictPreAggStr,
// whether sparse count mode also fits). Shared across the same-column filter
// dispatcher, chunked accumulator, and partitionBatchRadixWithLUTs so admission
// and buffer budgeting never diverge.
func admitRadixDictPreAgg(plan *radixGroupByPlan, dictLen int, perWorkerPreAggBudget int64) (fits bool, allowSparse bool) {
	if plan == nil || dictLen <= 0 {
		return false, false
	}
	switch {
	case plan.dictPreAggStr:
		maxDictBytes := int64(8 << 20)
		if perWorkerPreAggBudget >= 0 && perWorkerPreAggBudget < maxDictBytes {
			maxDictBytes = perWorkerPreAggBudget
		}
		if dictLen <= 1<<20 && int64(dictLen)*8 <= maxDictBytes {
			return true, int64(dictLen)*16 <= maxDictBytes
		}
	case plan.dictPreAggStrAggs:
		numAggs := len(plan.aggs)
		maxPreAggBytes := int64(16 << 20)
		if perWorkerPreAggBudget >= 0 && perWorkerPreAggBudget < maxPreAggBytes {
			maxPreAggBytes = perWorkerPreAggBudget
		}
		needBytes := int64(dictLen) * (int64(numAggs)*radixAggStateBytes + 8)
		if dictLen <= 1<<19 && needBytes <= maxPreAggBytes {
			return true, true
		}
	case plan.dictPreAggStrNoAgg:
		maxDictBytes := int64(8 << 20)
		if perWorkerPreAggBudget >= 0 && perWorkerPreAggBudget < maxDictBytes {
			maxDictBytes = perWorkerPreAggBudget
		}
		if dictLen <= 1<<20 && int64(dictLen)*8 <= maxDictBytes {
			return true, true
		}
	}
	return false, false
}

// prepareDictActive ensures w.dictActive has capacity for dictLen active codes
// without exceeding maxBudgetBytes (when >= 0) or triggering append growth past
// the worker's pre-aggregation memory budget when all codes are selected.
func (w *radixPhase1Worker) prepareDictActive(dictLen int, maxBudgetBytes int64) []uint32 {
	maxCap := 0
	if maxBudgetBytes >= 0 {
		maxCap = int(maxBudgetBytes / 4)
		if maxCap < dictLen {
			maxCap = dictLen
		}
	}
	if cap(w.dictActive) < dictLen || (maxCap > 0 && cap(w.dictActive) > maxCap) {
		if w.dictActive != nil {
			releaseRadixUint32Slab(w.dictActive)
		}
		w.dictActive = acquireRadixUint32SlabEmpty(dictLen, maxCap)
	} else {
		w.dictActive = w.dictActive[:0]
	}
	return w.dictActive
}

// prepareDictGenBounded resets or grows w.dictGen for dictLen codes while
// keeping retained capacity within maxBudgetBytes (when >= 0) instead of
// reallocating on every slight dictLen shrink.
func (w *radixPhase1Worker) prepareDictGenBounded(dictLen int, maxBudgetBytes int64) uint32 {
	maxCap := 0
	if maxBudgetBytes >= 0 {
		maxCap = int(maxBudgetBytes / 4)
		if maxCap < dictLen {
			maxCap = dictLen
		}
		if cap(w.dictGen) > maxCap {
			releaseRadixUint32Slab(w.dictGen)
			w.dictGen = nil
			w.dictCurGen = 0
		}
	}
	return w.nextDictGenWithMaxCap(dictLen, maxCap)
}

// prepareDictCountsSparse ensures w.dictCounts fits dictLen without zeroing
// (entries are guarded by dictGen == curGen) while respecting maxBudgetBytes.
func (w *radixPhase1Worker) prepareDictCountsSparse(dictLen int, maxBudgetBytes int64) []int64 {
	maxCap := 0
	if maxBudgetBytes >= 0 {
		maxCap = int(maxBudgetBytes / 8)
		if maxCap < dictLen {
			maxCap = dictLen
		}
		if cap(w.dictCounts) > maxCap {
			releaseRadixInt64Slab(w.dictCounts)
			w.dictCounts = nil
		}
	}
	if cap(w.dictCounts) < dictLen {
		if w.dictCounts != nil {
			releaseRadixInt64Slab(w.dictCounts)
		}
		w.dictCounts = acquireRadixInt64SlabRaw(dictLen, maxCap)
	} else {
		w.dictCounts = w.dictCounts[:dictLen]
	}
	return w.dictCounts
}

// prepareDictCountsDense releases unused sparse buffers (dictGen/dictActive)
// only when total retained pre-agg bytes would exceed perWorkerPreAggBudget,
// keeping warm buffers alive across parts under production maxMem > 0 budgets.
func (w *radixPhase1Worker) prepareDictCountsDense(dictLen int, perWorkerPreAggBudget int64) []int64 {
	maxCap := 0
	if perWorkerPreAggBudget >= 0 {
		if w.dictAggs != nil && int64(cap(w.dictAggs))*radixAggStateBytes+int64(dictLen)*8 > perWorkerPreAggBudget {
			releaseRadixAggStateSlab(w.dictAggs)
			w.dictAggs = nil
		}
		if int64(max(cap(w.dictCounts), dictLen))*8+int64(cap(w.dictGen))*4+int64(cap(w.dictActive))*4 > perWorkerPreAggBudget {
			if w.dictGen != nil {
				releaseRadixUint32Slab(w.dictGen)
				w.dictGen = nil
				w.dictCurGen = 0
			}
			if w.dictActive != nil {
				releaseRadixUint32Slab(w.dictActive)
				w.dictActive = nil
			}
		}
		rem := perWorkerPreAggBudget - int64(cap(w.dictGen))*4 - int64(cap(w.dictActive))*4 - int64(cap(w.dictAggs))*radixAggStateBytes
		if rem < int64(dictLen)*8 {
			rem = int64(dictLen) * 8
		}
		maxCap = int(rem / 8)
		if cap(w.dictCounts) > maxCap {
			releaseRadixInt64Slab(w.dictCounts)
			w.dictCounts = nil
		}
	}
	if cap(w.dictCounts) < dictLen {
		if w.dictCounts != nil {
			releaseRadixInt64Slab(w.dictCounts)
		}
		w.dictCounts = acquireRadixInt64SlabExactOrWarm(dictLen, maxCap)
	} else {
		w.dictCounts = w.dictCounts[:dictLen]
		clear(w.dictCounts)
	}
	return w.dictCounts
}

// prepareDictSparseCountBuffers ensures dictGen, dictCounts, and dictActive fit
// dictLen while keeping total retained bytes <= perWorkerPreAggBudget when >= 0.
func (w *radixPhase1Worker) prepareDictSparseCountBuffers(dictLen int, perWorkerPreAggBudget int64) (curGen uint32, counts []int64, active []uint32) {
	if perWorkerPreAggBudget >= 0 {
		if w.dictAggs != nil {
			releaseRadixAggStateSlab(w.dictAggs)
			w.dictAggs = nil
		}
		// Total required minimum is dictLen*16 bytes (gen 4B + active 4B + counts 8B).
		// Check if existing retained buffers fit alongside any needed growth.
		projGen := max(cap(w.dictGen), dictLen)
		projCounts := max(cap(w.dictCounts), dictLen)
		projActive := max(cap(w.dictActive), dictLen)
		if int64(projGen)*4+int64(projCounts)*8+int64(projActive)*4 > perWorkerPreAggBudget {
			if cap(w.dictGen) > dictLen {
				releaseRadixUint32Slab(w.dictGen)
				w.dictGen = nil
				w.dictCurGen = 0
			}
			if cap(w.dictCounts) > dictLen {
				releaseRadixInt64Slab(w.dictCounts)
				w.dictCounts = nil
			}
			if cap(w.dictActive) > dictLen {
				releaseRadixUint32Slab(w.dictActive)
				w.dictActive = nil
			}
		}
		genMaxBytes := perWorkerPreAggBudget - int64(max(cap(w.dictCounts), dictLen))*8 - int64(max(cap(w.dictActive), dictLen))*4
		curGen = w.prepareDictGenBounded(dictLen, genMaxBytes)
		countsMaxBytes := perWorkerPreAggBudget - int64(cap(w.dictGen))*4 - int64(max(cap(w.dictActive), dictLen))*4
		counts = w.prepareDictCountsSparse(dictLen, countsMaxBytes)
		activeMaxBytes := perWorkerPreAggBudget - int64(cap(w.dictGen))*4 - int64(cap(w.dictCounts))*8
		active = w.prepareDictActive(dictLen, activeMaxBytes)
		return curGen, counts, active
	}
	curGen = w.prepareDictGenBounded(dictLen, -1)
	counts = w.prepareDictCountsSparse(dictLen, -1)
	active = w.prepareDictActive(dictLen, -1)
	return curGen, counts, active
}

// prepareDictAggsBuffers ensures dictGen, dictAggs, and dictActive fit dictLen
// and numAggs while keeping total retained bytes <= perWorkerPreAggBudget when >= 0.
func (w *radixPhase1Worker) prepareDictAggsBuffers(dictLen, numAggs int, perWorkerPreAggBudget int64) (curGen uint32, aggs []radixAggState, active []uint32) {
	needStates := dictLen * numAggs
	if perWorkerPreAggBudget >= 0 {
		if w.dictCounts != nil {
			releaseRadixInt64Slab(w.dictCounts)
			w.dictCounts = nil
		}
		projGen := max(cap(w.dictGen), dictLen)
		projAggs := max(cap(w.dictAggs), needStates)
		projActive := max(cap(w.dictActive), dictLen)
		if int64(projGen)*4+int64(projAggs)*radixAggStateBytes+int64(projActive)*4 > perWorkerPreAggBudget {
			if cap(w.dictGen) > dictLen {
				releaseRadixUint32Slab(w.dictGen)
				w.dictGen = nil
				w.dictCurGen = 0
			}
			if cap(w.dictAggs) > needStates {
				releaseRadixAggStateSlab(w.dictAggs)
				w.dictAggs = nil
			}
			if cap(w.dictActive) > dictLen {
				releaseRadixUint32Slab(w.dictActive)
				w.dictActive = nil
			}
		}
		genMaxBytes := perWorkerPreAggBudget - int64(max(cap(w.dictAggs), needStates))*radixAggStateBytes - int64(max(cap(w.dictActive), dictLen))*4
		curGen = w.prepareDictGenBounded(dictLen, genMaxBytes)
		aggsMaxBytes := perWorkerPreAggBudget - int64(cap(w.dictGen))*4 - int64(max(cap(w.dictActive), dictLen))*4
		maxAggCap := int(aggsMaxBytes / radixAggStateBytes)
		if maxAggCap < needStates {
			maxAggCap = needStates
		}
		if cap(w.dictAggs) < needStates || cap(w.dictAggs) > maxAggCap {
			if w.dictAggs != nil {
				releaseRadixAggStateSlab(w.dictAggs)
			}
			w.dictAggs = acquireRadixAggStateSlabRaw(needStates, maxAggCap)
		} else {
			w.dictAggs = w.dictAggs[:needStates]
		}
		activeMaxBytes := perWorkerPreAggBudget - int64(cap(w.dictGen))*4 - int64(cap(w.dictAggs))*radixAggStateBytes
		active = w.prepareDictActive(dictLen, activeMaxBytes)
		return curGen, w.dictAggs, active
	}
	curGen = w.prepareDictGenBounded(dictLen, -1)
	if cap(w.dictAggs) < needStates {
		if w.dictAggs != nil {
			releaseRadixAggStateSlab(w.dictAggs)
		}
		w.dictAggs = acquireRadixAggStateSlabRaw(needStates, 0)
	} else {
		w.dictAggs = w.dictAggs[:needStates]
	}
	active = w.prepareDictActive(dictLen, -1)
	return curGen, w.dictAggs, active
}

// prepareDictDistinctBuffers ensures dictGen and dictActive fit dictLen while
// keeping total retained bytes <= perWorkerPreAggBudget when >= 0.
func (w *radixPhase1Worker) prepareDictDistinctBuffers(dictLen int, perWorkerPreAggBudget int64) (curGen uint32, active []uint32) {
	if perWorkerPreAggBudget >= 0 {
		if w.dictCounts != nil {
			releaseRadixInt64Slab(w.dictCounts)
			w.dictCounts = nil
		}
		if w.dictAggs != nil {
			releaseRadixAggStateSlab(w.dictAggs)
			w.dictAggs = nil
		}
		projGen := max(cap(w.dictGen), dictLen)
		projActive := max(cap(w.dictActive), dictLen)
		if int64(projGen)*4+int64(projActive)*4 > perWorkerPreAggBudget {
			if cap(w.dictGen) > dictLen {
				releaseRadixUint32Slab(w.dictGen)
				w.dictGen = nil
				w.dictCurGen = 0
			}
			if cap(w.dictActive) > dictLen {
				releaseRadixUint32Slab(w.dictActive)
				w.dictActive = nil
			}
		}
		genMaxBytes := perWorkerPreAggBudget - int64(max(cap(w.dictActive), dictLen))*4
		curGen = w.prepareDictGenBounded(dictLen, genMaxBytes)
		activeMaxBytes := perWorkerPreAggBudget - int64(cap(w.dictGen))*4
		active = w.prepareDictActive(dictLen, activeMaxBytes)
		return curGen, active
	}
	curGen = w.prepareDictGenBounded(dictLen, -1)
	active = w.prepareDictActive(dictLen, -1)
	return curGen, active
}

func initRadixChunkedDictPreAgg(
	plan *radixGroupByPlan,
	batch *collections.ProjectedColumnBatch,
	w *radixPhase1Worker,
	perWorkerPreAggBudget int64,
) radixChunkedDictPreAgg {
	if plan == nil || batch == nil || w == nil {
		return radixChunkedDictPreAgg{}
	}
	if plan.dictPreAggStr {
		sc := &batch.Columns[plan.strKeySlot]
		if dictLen := radixDictLen(sc); dictLen > 0 {
			if fits, allowSparse := admitRadixDictPreAgg(plan, dictLen, perWorkerPreAggBudget); fits {
				kind := radixChunkedDictCountDense
				if allowSparse {
					kind = radixChunkedDictCountSparse
				}
				return radixChunkedDictPreAgg{
					kind:                  kind,
					plan:                  plan,
					batch:                 batch,
					sc:                    sc,
					dictLen:               dictLen,
					perWorkerPreAggBudget: perWorkerPreAggBudget,
					w:                     w,
				}
			}
		}
		return radixChunkedDictPreAgg{}
	}
	if plan.dictPreAggStrAggs {
		sc := &batch.Columns[plan.strKeySlot]
		if dictLen := radixDictLen(sc); dictLen > 0 {
			if fits, _ := admitRadixDictPreAgg(plan, dictLen, perWorkerPreAggBudget); fits {
				return radixChunkedDictPreAgg{
					kind:                  radixChunkedDictAggs,
					plan:                  plan,
					batch:                 batch,
					sc:                    sc,
					dictLen:               dictLen,
					perWorkerPreAggBudget: perWorkerPreAggBudget,
					w:                     w,
					numAggs:               len(plan.aggs),
				}
			}
		}
		return radixChunkedDictPreAgg{}
	}
	if plan.dictPreAggStrNoAgg {
		sc := &batch.Columns[plan.strKeySlot]
		if dictLen := radixDictLen(sc); dictLen > 0 {
			if fits, _ := admitRadixDictPreAgg(plan, dictLen, perWorkerPreAggBudget); fits {
				return radixChunkedDictPreAgg{
					kind:                  radixChunkedDictDistinct,
					plan:                  plan,
					batch:                 batch,
					sc:                    sc,
					dictLen:               dictLen,
					perWorkerPreAggBudget: perWorkerPreAggBudget,
					w:                     w,
				}
			}
		}
	}
	return radixChunkedDictPreAgg{}
}

func (a *radixChunkedDictPreAgg) enabled() bool {
	return a != nil && a.kind != radixChunkedDictNone
}

func (a *radixChunkedDictPreAgg) initOnFirstChunk(firstChunkLen int) {
	a.initialized = true
	w := a.w
	dictLen := a.dictLen
	budget := a.perWorkerPreAggBudget
	if a.kind == radixChunkedDictCountSparse && firstChunkLen >= dictLen/4 {
		a.kind = radixChunkedDictCountDense
	}
	switch a.kind {
	case radixChunkedDictCountSparse:
		a.curGen, _, a.active = w.prepareDictSparseCountBuffers(dictLen, budget)
	case radixChunkedDictCountDense:
		w.prepareDictCountsDense(dictLen, budget)
	case radixChunkedDictAggs:
		a.curGen, _, a.active = w.prepareDictAggsBuffers(dictLen, a.numAggs, budget)
		if len(a.plan.aggInputs) <= len(a.hAggStack) {
			a.hAggs = a.hAggStack[:len(a.plan.aggInputs)]
		} else {
			a.hAggs = make([]radixHoistedAggInput, len(a.plan.aggInputs))
		}
		hoistRadixAggInputs(a.batch, a.plan, a.hAggs)
		if a.numAggs <= len(a.nullAggStack) {
			a.nullAggs = a.nullAggStack[:a.numAggs]
		} else {
			a.nullAggs = make([]radixAggState, a.numAggs)
		}
	case radixChunkedDictDistinct:
		a.curGen, a.active = w.prepareDictDistinctBuffers(dictLen, budget)
	}
}

func (a *radixChunkedDictPreAgg) promoteSparseCountToDense() {
	w := a.w
	dictLen := a.dictLen
	counts := w.dictCounts[:dictLen]
	gens := w.dictGen[:dictLen]
	curGen := a.curGen
	for c := 0; c < dictLen; c++ {
		if gens[c] != curGen {
			counts[c] = 0
		}
	}
	if a.active != nil {
		w.dictActive = a.active[:0]
		a.active = nil
	}
	a.kind = radixChunkedDictCountDense
}

func (a *radixChunkedDictPreAgg) consumeChunk(ctx context.Context, chunk []int, sem NullSemantics) error {
	if len(chunk) == 0 {
		return nil
	}
	if !a.initialized {
		a.initOnFirstChunk(len(chunk))
	} else if a.kind == radixChunkedDictCountSparse && a.matchedRows+len(chunk) >= a.dictLen/4 {
		a.promoteSparseCountToDense()
	}
	a.matchedRows += len(chunk)
	sc := a.sc
	scValid := sc.Valid
	scMissing := sc.Missing
	nullable := scValid != nil || scMissing != nil
	uDict := uint32(a.dictLen)
	w := a.w

	switch a.kind {
	case radixChunkedDictCountSparse:
		var n int64
		if codesU32 := sc.DictCodesU32; len(codesU32) == a.batch.Rows {
			a.active, n = radixDictPreAggCountSparse(codesU32, scValid, scMissing, nullable, uDict, a.curGen, w.dictGen, w.dictCounts, a.active, chunk)
		} else {
			a.active, n = radixDictPreAggCountSparse(sc.DictCodes, scValid, scMissing, nullable, uDict, a.curGen, w.dictGen, w.dictCounts, a.active, chunk)
		}
		a.nullCnt += n
		return nil
	case radixChunkedDictCountDense:
		var n int64
		if codesU32 := sc.DictCodesU32; len(codesU32) == a.batch.Rows {
			n = radixDictPreAggCountDense(codesU32, scValid, scMissing, nullable, uDict, a.batch.Rows, a.batch.Visible, true, chunk, nil, w.dictCounts)
		} else {
			n = radixDictPreAggCountDense(sc.DictCodes, scValid, scMissing, nullable, uDict, a.batch.Rows, a.batch.Visible, true, chunk, nil, w.dictCounts)
		}
		a.nullCnt += n
		return nil
	case radixChunkedDictAggs:
		var ns bool
		var err error
		if codesU32 := sc.DictCodesU32; len(codesU32) == a.batch.Rows {
			a.active, ns, err = radixDictPreAggAccumAggs(ctx, codesU32, scValid, scMissing, nullable, uDict, a.batch.Rows, a.batch.Visible, true, chunk, nil, a.curGen, w.dictGen, w.dictAggs, a.numAggs, a.plan.aggs, a.hAggs, sem, a.active, a.nullAggs)
		} else {
			a.active, ns, err = radixDictPreAggAccumAggs(ctx, sc.DictCodes, scValid, scMissing, nullable, uDict, a.batch.Rows, a.batch.Visible, true, chunk, nil, a.curGen, w.dictGen, w.dictAggs, a.numAggs, a.plan.aggs, a.hAggs, sem, a.active, a.nullAggs)
		}
		if ns {
			a.nullSeen = true
		}
		return err
	case radixChunkedDictDistinct:
		var ns bool
		if codesU32 := sc.DictCodesU32; len(codesU32) == a.batch.Rows {
			a.active, ns = radixDictPreAggMarkDistinct(codesU32, scValid, scMissing, nullable, uDict, a.batch.Rows, a.batch.Visible, true, chunk, nil, a.curGen, w.dictGen, a.active)
		} else {
			a.active, ns = radixDictPreAggMarkDistinct(sc.DictCodes, scValid, scMissing, nullable, uDict, a.batch.Rows, a.batch.Visible, true, chunk, nil, a.curGen, w.dictGen, a.active)
		}
		if ns {
			a.nullSeen = true
		}
		return nil
	}
	return nil
}

func (a *radixChunkedDictPreAgg) abort() {
	if a == nil || !a.initialized {
		return
	}
	if a.w != nil && a.active != nil {
		a.w.dictActive = a.active[:0]
	}
	a.active = nil
	a.initialized = false
}

func (a *radixChunkedDictPreAgg) flush(
	ctx context.Context,
	cp *CompiledPlan,
	store *radixSpillStore,
	shift uint,
	partLimit int,
) error {
	if a == nil || !a.initialized {
		return nil
	}
	w := a.w
	active := a.active
	if active != nil {
		w.dictActive = active[:0]
	}
	a.active = nil
	a.initialized = false

	switch a.kind {
	case radixChunkedDictCountSparse:
		return cp.emitRadixDictPreAggCountSparse(ctx, a.sc, a.dictLen, w, store, shift, partLimit, active, w.dictCounts, a.nullCnt)
	case radixChunkedDictCountDense:
		return cp.emitRadixDictPreAggCountDense(ctx, a.sc, a.dictLen, w, store, shift, partLimit, w.dictCounts, nil, a.nullCnt)
	case radixChunkedDictAggs:
		return cp.emitRadixDictPreAggAggs(ctx, a.plan, a.sc, a.dictLen, w, store, shift, partLimit, active, w.dictAggs, a.numAggs, a.nullSeen, a.nullAggs)
	case radixChunkedDictDistinct:
		return cp.emitRadixDictPreAggDistinct(ctx, a.sc, a.dictLen, w, store, shift, partLimit, active, a.nullSeen)
	}
	return nil
}

func (cp *CompiledPlan) emitRadixDictPreAggCountNull(
	w *radixPhase1Worker,
	store *radixSpillStore,
	shift uint,
	partLimit int,
	nullCnt int64,
) error {
	if nullCnt <= 0 {
		return nil
	}
	h := radixHashString(nil, true, 0)
	partIdx := int(h >> shift)
	if partIdx < partLimit {
		b := w.bufs[partIdx]
		n := len(b)
		if n+20 <= cap(b) {
			b = b[:n+20]
		} else {
			var err error
			b, n, err = w.reserveBufSlow(partIdx, 20, store)
			if err != nil {
				return err
			}
		}
		binary.LittleEndian.PutUint64(b[n:], packRadixHdr(h, 1))
		binary.LittleEndian.PutUint64(b[n+8:], uint64(nullCnt))
		binary.LittleEndian.PutUint32(b[n+16:], 0)
		w.bufs[partIdx] = b
		w.counts[partIdx]++
	}
	return nil
}

func (cp *CompiledPlan) emitRadixDictPreAggCountSparse(
	ctx context.Context,
	sc *collections.ProjectedColumnSlice,
	dictLen int,
	w *radixPhase1Worker,
	store *radixSpillStore,
	shift uint,
	partLimit int,
	active []uint32,
	dc []int64,
	nullCnt int64,
) error {
	dictBytes := sc.DictBytes
	dictArena := sc.DictArena
	dictOffsets := sc.DictOffsets
	dictStrs := sc.Dict
	preHashes := sc.DictHashes
	hasPreHashes := len(preHashes) >= dictLen
	if hasPreHashes {
		preHashes = preHashes[:dictLen]
	}
	var dictKind uint8
	switch {
	case dictBytes != nil:
		dictKind = 0
	case len(dictOffsets) > 1:
		dictKind = 1
	default:
		dictKind = 2
	}
	cursors := w.initVarCursors(partLimit)
	cursorBase := unsafe.Pointer(unsafe.SliceData(cursors))
	if refID, ok := w.tryRegisterImmutableDict(sc, dictLen); ok {
		refHashes := sc.DictHashes[:dictLen]
		refOffsets := sc.DictOffsets
		emptyCode, emptyExact := findRadixDictEmptyCode(sc)
		refBase := uint64(refID) << 32
		checkLimit := partLimit < (1 << (64 - shift))
		for i, uc := range active {
			if i&4095 == 0 {
				if err := ctx.Err(); err != nil {
					w.syncVarCursors(cursors)
					return err
				}
			}
			cnt := dc[uc]
			h := refHashes[uc]
			partIdx := int(h >> shift)
			if checkLimit && partIdx >= partLimit {
				continue
			}
			refCode := refBase | uint64(uc)
			if uc == emptyCode || (!emptyExact && h == radixEmptyStrHash && refOffsets[uc] == refOffsets[uc+1]) {
				refCode = radixDictRefEmptyPacked
			}
			c := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
			off := c.off
			if uint64(24) > uint64(c.cap-off) {
				if err := w.refillVarCursor(partIdx, c, 24, store); err != nil {
					w.syncVarCursors(cursors)
					return err
				}
				off = c.off
			}
			writeRadixRec3U64Ptr(unsafe.Add(c.base, uintptr(off)), packRadixHdr(h, radixDictRefFlag), refCode, uint64(cnt))
			c.off = off + 24
			c.count++
		}
		w.syncVarCursors(cursors)
	} else {
		var dictArenaBase unsafe.Pointer
		if dictKind == 1 && len(dictArena) > 0 {
			dictArenaBase = unsafe.Pointer(unsafe.SliceData(dictArena))
		}
		for i, uc := range active {
			if i&4095 == 0 {
				if err := ctx.Err(); err != nil {
					w.syncVarCursors(cursors)
					return err
				}
			}
			cnt := dc[uc]
			var h uint64
			var strLen int
			var srcPtr unsafe.Pointer
			switch dictKind {
			case 0:
				sb := dictBytes[uc]
				strLen = len(sb)
				if strLen > 0 {
					srcPtr = unsafe.Pointer(unsafe.SliceData(sb))
				}
				if hasPreHashes {
					h = preHashes[uc]
				} else {
					h = xxh3.Hash(sb)
				}
			case 1:
				sStart := dictOffsets[uc]
				sEnd := dictOffsets[uc+1]
				strLen = int(sEnd - sStart)
				if strLen > 0 {
					srcPtr = unsafe.Add(dictArenaBase, uintptr(sStart))
				}
				if hasPreHashes {
					h = preHashes[uc]
				} else {
					h = xxh3.Hash(dictArena[sStart:sEnd])
				}
			default:
				ss := dictStrs[uc]
				strLen = len(ss)
				if strLen > 0 {
					srcPtr = unsafe.Pointer(unsafe.StringData(ss))
				}
				if hasPreHashes {
					h = preHashes[uc]
				} else {
					h = xxh3.HashString(ss)
				}
			}
			partIdx := int(h >> shift)
			if partIdx >= partLimit {
				continue
			}
			need := 20 + strLen
			c := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
			off := c.off
			if uint64(need) > uint64(c.cap-off) {
				if err := w.refillVarCursor(partIdx, c, need, store); err != nil {
					w.syncVarCursors(cursors)
					return err
				}
				off = c.off
			}
			p := unsafe.Add(c.base, uintptr(off))
			writeRadixVarHdr20(p, packRadixHdr(h, 0), uint64(cnt), uint32(strLen))
			if strLen > 0 {
				copyShortPtr(unsafe.Add(p, 20), srcPtr, strLen)
			}
			c.off = off + uint32(need)
			c.count++
			if w.hasOversizePart(partIdx) {
				if err := w.flushOversizeVarCursor(partIdx, c, store); err != nil {
					w.syncVarCursors(cursors)
					return err
				}
			}
		}
		w.syncVarCursors(cursors)
	}
	return cp.emitRadixDictPreAggCountNull(w, store, shift, partLimit, nullCnt)
}

func (cp *CompiledPlan) emitRadixDictPreAggCountDense(
	ctx context.Context,
	sc *collections.ProjectedColumnSlice,
	dictLen int,
	w *radixPhase1Worker,
	store *radixSpillStore,
	shift uint,
	partLimit int,
	dc []int64,
	dictFilterLUT []uint8,
	nullCnt int64,
) error {
	dictBytes := sc.DictBytes
	dictArena := sc.DictArena
	dictOffsets := sc.DictOffsets
	dictStrs := sc.Dict
	preHashes := sc.DictHashes
	hasPreHashes := len(preHashes) >= dictLen
	if hasPreHashes {
		preHashes = preHashes[:dictLen]
	}
	var dictKind uint8
	switch {
	case dictBytes != nil:
		dictKind = 0
	case len(dictOffsets) > 1:
		dictKind = 1
	default:
		dictKind = 2
	}
	cursors := w.initVarCursors(partLimit)
	cursorBase := unsafe.Pointer(unsafe.SliceData(cursors))
	if refID, ok := w.tryRegisterImmutableDict(sc, dictLen); ok {
		// Zero-copy dict-ref path: fixed 24B records [hdr, (refID<<32)|code, cnt],
		// zero dictArena touch and zero string byte copies (e.g. Q33/Q34).
		refHashes := sc.DictHashes[:dictLen]
		refOffsets := sc.DictOffsets
		emptyCode, emptyExact := findRadixDictEmptyCode(sc)
		refBase := uint64(refID) << 32
		checkLimit := partLimit < (1 << (64 - shift))
		_ = refHashes[dictLen-1]
		if dictFilterLUT == nil {
			for ci, cnt := range dc {
				if ci&4095 == 0 {
					if err := ctx.Err(); err != nil {
						w.syncVarCursors(cursors)
						return err
					}
				}
				if cnt == 0 {
					continue
				}
				h := refHashes[ci]
				partIdx := int(h >> shift)
				if checkLimit && partIdx >= partLimit {
					continue
				}
				refCode := refBase | uint64(ci)
				if uint32(ci) == emptyCode || (!emptyExact && h == radixEmptyStrHash && refOffsets[ci] == refOffsets[ci+1]) {
					refCode = radixDictRefEmptyPacked
				}
				c := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
				off := c.off
				if uint64(24) > uint64(c.cap-off) {
					if err := w.refillVarCursor(partIdx, c, 24, store); err != nil {
						w.syncVarCursors(cursors)
						return err
					}
					off = c.off
				}
				writeRadixRec3U64Ptr(unsafe.Add(c.base, uintptr(off)), packRadixHdr(h, radixDictRefFlag), refCode, uint64(cnt))
				c.off = off + 24
				c.count++
			}
		} else {
			for ci, cnt := range dc {
				if ci&4095 == 0 {
					if err := ctx.Err(); err != nil {
						w.syncVarCursors(cursors)
						return err
					}
				}
				if cnt == 0 || dictFilterLUT[ci] == 0 {
					continue
				}
				h := refHashes[ci]
				partIdx := int(h >> shift)
				if checkLimit && partIdx >= partLimit {
					continue
				}
				refCode := refBase | uint64(ci)
				if uint32(ci) == emptyCode || (!emptyExact && h == radixEmptyStrHash && refOffsets[ci] == refOffsets[ci+1]) {
					refCode = radixDictRefEmptyPacked
				}
				c := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
				off := c.off
				if uint64(24) > uint64(c.cap-off) {
					if err := w.refillVarCursor(partIdx, c, 24, store); err != nil {
						w.syncVarCursors(cursors)
						return err
					}
					off = c.off
				}
				writeRadixRec3U64Ptr(unsafe.Add(c.base, uintptr(off)), packRadixHdr(h, radixDictRefFlag), refCode, uint64(cnt))
				c.off = off + 24
				c.count++
			}
		}
	} else if dictKind == 1 && hasPreHashes && dictFilterLUT == nil {
		// Hottest production path: FlatDict + cached DictHashes (Q33/Q34).
		var dictArenaBase unsafe.Pointer
		if len(dictArena) > 0 {
			dictArenaBase = unsafe.Pointer(unsafe.SliceData(dictArena))
		}
		checkLimit := partLimit < (1 << (64 - shift))
		_ = dictOffsets[dictLen]
		_ = preHashes[dictLen-1]
		for ci, cnt := range dc {
			if ci&4095 == 0 {
				if err := ctx.Err(); err != nil {
					w.syncVarCursors(cursors)
					return err
				}
			}
			if cnt == 0 {
				continue
			}
			h := preHashes[ci]
			partIdx := int(h >> shift)
			if checkLimit && partIdx >= partLimit {
				continue
			}
			sStart := dictOffsets[ci]
			strLen := int(dictOffsets[ci+1] - sStart)
			need := 20 + strLen
			c := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
			off := c.off
			if uint64(need) > uint64(c.cap-off) {
				if err := w.refillVarCursor(partIdx, c, need, store); err != nil {
					w.syncVarCursors(cursors)
					return err
				}
				off = c.off
			}
			p := unsafe.Add(c.base, uintptr(off))
			writeRadixVarHdr20(p, packRadixHdr(h, 0), uint64(cnt), uint32(strLen))
			if strLen > 0 {
				copyShortPtr(unsafe.Add(p, 20), unsafe.Add(dictArenaBase, uintptr(sStart)), strLen)
			}
			c.off = off + uint32(need)
			c.count++
			if w.hasOversizePart(partIdx) {
				if err := w.flushOversizeVarCursor(partIdx, c, store); err != nil {
					w.syncVarCursors(cursors)
					return err
				}
			}
		}
	} else {
		var dictArenaBase unsafe.Pointer
		if dictKind == 1 && len(dictArena) > 0 {
			dictArenaBase = unsafe.Pointer(unsafe.SliceData(dictArena))
		}
		for ci, cnt := range dc {
			if ci&4095 == 0 {
				if err := ctx.Err(); err != nil {
					w.syncVarCursors(cursors)
					return err
				}
			}
			if cnt == 0 || (dictFilterLUT != nil && dictFilterLUT[ci] == 0) {
				continue
			}
			var h uint64
			var strLen int
			var srcPtr unsafe.Pointer
			switch dictKind {
			case 0:
				sb := dictBytes[ci]
				strLen = len(sb)
				if strLen > 0 {
					srcPtr = unsafe.Pointer(unsafe.SliceData(sb))
				}
				if hasPreHashes {
					h = preHashes[ci]
				} else {
					h = xxh3.Hash(sb)
				}
			case 1:
				sStart := dictOffsets[ci]
				sEnd := dictOffsets[ci+1]
				strLen = int(sEnd - sStart)
				if strLen > 0 {
					srcPtr = unsafe.Add(dictArenaBase, uintptr(sStart))
				}
				if hasPreHashes {
					h = preHashes[ci]
				} else {
					h = xxh3.Hash(dictArena[sStart:sEnd])
				}
			default:
				ss := dictStrs[ci]
				strLen = len(ss)
				if strLen > 0 {
					srcPtr = unsafe.Pointer(unsafe.StringData(ss))
				}
				if hasPreHashes {
					h = preHashes[ci]
				} else {
					h = xxh3.HashString(ss)
				}
			}
			partIdx := int(h >> shift)
			if partIdx >= partLimit {
				continue
			}
			need := 20 + strLen
			c := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
			off := c.off
			if uint64(need) > uint64(c.cap-off) {
				if err := w.refillVarCursor(partIdx, c, need, store); err != nil {
					w.syncVarCursors(cursors)
					return err
				}
				off = c.off
			}
			p := unsafe.Add(c.base, uintptr(off))
			writeRadixVarHdr20(p, packRadixHdr(h, 0), uint64(cnt), uint32(strLen))
			if strLen > 0 {
				copyShortPtr(unsafe.Add(p, 20), srcPtr, strLen)
			}
			c.off = off + uint32(need)
			c.count++
			if w.hasOversizePart(partIdx) {
				if err := w.flushOversizeVarCursor(partIdx, c, store); err != nil {
					w.syncVarCursors(cursors)
					return err
				}
			}
		}
	}
	w.syncVarCursors(cursors)
	if dictFilterLUT == nil {
		return cp.emitRadixDictPreAggCountNull(w, store, shift, partLimit, nullCnt)
	}
	return nil
}

func (cp *CompiledPlan) emitRadixDictPreAggAggs(
	ctx context.Context,
	plan *radixGroupByPlan,
	sc *collections.ProjectedColumnSlice,
	dictLen int,
	w *radixPhase1Worker,
	store *radixSpillStore,
	shift uint,
	partLimit int,
	active []uint32,
	dictAggs []radixAggState,
	numAggs int,
	nullSeen bool,
	nullAggs []radixAggState,
) error {
	bufs := w.bufs
	counts := w.counts
	fixedBytes := plan.fixedBytes
	aggs := plan.aggs
	dictBytes := sc.DictBytes
	dictArena := sc.DictArena
	dictOffsets := sc.DictOffsets
	dictStrs := sc.Dict
	preHashes := sc.DictHashes
	hasPreHashes := len(preHashes) >= dictLen
	if hasPreHashes {
		preHashes = preHashes[:dictLen]
	}
	var dictKind uint8
	switch {
	case dictBytes != nil:
		dictKind = 0
	case len(dictOffsets) > 1:
		dictKind = 1
	default:
		dictKind = 2
	}

	for i, uc := range active {
		if i&1023 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		var sb []byte
		var ss string
		var useStr bool
		var h uint64
		var strLen int
		switch dictKind {
		case 0:
			sb = dictBytes[uc]
			strLen = len(sb)
			if hasPreHashes {
				h = preHashes[uc]
			} else {
				h = xxh3.Hash(sb)
			}
		case 1:
			sb = dictArena[dictOffsets[uc]:dictOffsets[uc+1]]
			strLen = len(sb)
			if hasPreHashes {
				h = preHashes[uc]
			} else {
				h = xxh3.Hash(sb)
			}
		default:
			ss = dictStrs[uc]
			useStr = true
			strLen = len(ss)
			if hasPreHashes {
				h = preHashes[uc]
			} else {
				h = xxh3.HashString(ss)
			}
		}
		partIdx := int(h >> shift)
		if partIdx >= partLimit {
			continue
		}
		base := int(uc) * numAggs
		need := fixedBytes + strLen
		b := bufs[partIdx]
		n := len(b)
		if n+need <= cap(b) {
			b = b[:n+need]
		} else {
			var err error
			b, n, err = w.reserveBufSlow(partIdx, need, store)
			if err != nil {
				return err
			}
		}
		writePreAggStrStates(b[n:], 0, h, aggs, dictAggs[base:base+numAggs], sb, ss, useStr)
		bufs[partIdx] = b
		counts[partIdx]++
		if w.hasOversizePart(partIdx) {
			if err := w.flushPart(partIdx, store); err != nil {
				return err
			}
		}
	}
	if nullSeen {
		h := radixHashString(nil, true, 0)
		partIdx := int(h >> shift)
		if partIdx < partLimit {
			b := bufs[partIdx]
			n := len(b)
			if n+fixedBytes <= cap(b) {
				b = b[:n+fixedBytes]
			} else {
				var err error
				b, n, err = w.reserveBufSlow(partIdx, fixedBytes, store)
				if err != nil {
					return err
				}
			}
			writePreAggStrStates(b[n:], 1, h, aggs, nullAggs, nil, "", false)
			bufs[partIdx] = b
			counts[partIdx]++
			if w.hasOversizePart(partIdx) {
				if err := w.flushPart(partIdx, store); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func (cp *CompiledPlan) emitRadixDictPreAggDistinct(
	ctx context.Context,
	sc *collections.ProjectedColumnSlice,
	dictLen int,
	w *radixPhase1Worker,
	store *radixSpillStore,
	shift uint,
	partLimit int,
	active []uint32,
	nullSeen bool,
) error {
	bufs := w.bufs
	counts := w.counts
	dictBytes := sc.DictBytes
	dictArena := sc.DictArena
	dictOffsets := sc.DictOffsets
	dictStrs := sc.Dict
	preHashes := sc.DictHashes
	hasPreHashes := len(preHashes) >= dictLen
	if hasPreHashes {
		preHashes = preHashes[:dictLen]
	}
	var dictKind uint8
	switch {
	case dictBytes != nil:
		dictKind = 0
	case len(dictOffsets) > 1:
		dictKind = 1
	default:
		dictKind = 2
	}
	cursors := w.initVarCursors(partLimit)
	cursorBase := unsafe.Pointer(unsafe.SliceData(cursors))
	var dictArenaBase unsafe.Pointer
	if dictKind == 1 && len(dictArena) > 0 {
		dictArenaBase = unsafe.Pointer(unsafe.SliceData(dictArena))
	}
	for i, uc := range active {
		if i&4095 == 0 {
			if err := ctx.Err(); err != nil {
				w.syncVarCursors(cursors)
				return err
			}
		}
		var h uint64
		var strLen int
		var srcPtr unsafe.Pointer
		switch dictKind {
		case 0:
			sb := dictBytes[uc]
			strLen = len(sb)
			if strLen > 0 {
				srcPtr = unsafe.Pointer(unsafe.SliceData(sb))
			}
			if hasPreHashes {
				h = preHashes[uc]
			} else {
				h = xxh3.Hash(sb)
			}
		case 1:
			sStart := dictOffsets[uc]
			sEnd := dictOffsets[uc+1]
			strLen = int(sEnd - sStart)
			if strLen > 0 {
				srcPtr = unsafe.Add(dictArenaBase, uintptr(sStart))
			}
			if hasPreHashes {
				h = preHashes[uc]
			} else {
				h = xxh3.Hash(dictArena[sStart:sEnd])
			}
		default:
			ss := dictStrs[uc]
			strLen = len(ss)
			if strLen > 0 {
				srcPtr = unsafe.Pointer(unsafe.StringData(ss))
			}
			if hasPreHashes {
				h = preHashes[uc]
			} else {
				h = xxh3.HashString(ss)
			}
		}
		partIdx := int(h >> shift)
		if partIdx >= partLimit {
			continue
		}
		need := 12 + strLen
		c := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
		off := c.off
		if uint64(need) > uint64(c.cap-off) {
			if err := w.refillVarCursor(partIdx, c, need, store); err != nil {
				w.syncVarCursors(cursors)
				return err
			}
			off = c.off
		}
		p := unsafe.Add(c.base, uintptr(off))
		writeRadixVarHdr12(p, packRadixHdr(h, 0), uint32(strLen))
		if strLen > 0 {
			copyShortPtr(unsafe.Add(p, 12), srcPtr, strLen)
		}
		c.off = off + uint32(need)
		c.count++
		if w.hasOversizePart(partIdx) {
			if err := w.flushOversizeVarCursor(partIdx, c, store); err != nil {
				w.syncVarCursors(cursors)
				return err
			}
		}
	}
	w.syncVarCursors(cursors)
	if nullSeen {
		h := radixHashString(nil, true, 0)
		partIdx := int(h >> shift)
		if partIdx < partLimit {
			b := bufs[partIdx]
			n := len(b)
			if n+12 <= cap(b) {
				b = b[:n+12]
			} else {
				var err error
				b, n, err = w.reserveBufSlow(partIdx, 12, store)
				if err != nil {
					return err
				}
			}
			binary.LittleEndian.PutUint64(b[n:], packRadixHdr(h, 1))
			binary.LittleEndian.PutUint32(b[n+8:], 0)
			bufs[partIdx] = b
			counts[partIdx]++
		}
	}
	return nil
}

type radixBatchComputedLUTs struct {
	prepared          bool
	deferDictFlush    bool
	deferRawI64Sync   bool
	rawI64Cursors     []radixRec5Cursor
	pair5Cursors      []radixRec5Cursor
	pair5VarCursors   []radixVarCursor
	dictPreAggChecked bool
	skipDictPreAgg    bool
	hasExtLUT         [2]bool
	extLUTHasNull     [2]bool
}

func (b *radixBatchComputedLUTs) syncOpenScatterCursors(w *radixPhase1Worker) {
	if b == nil || w == nil {
		return
	}
	if b.rawI64Cursors != nil {
		w.syncRawI64Cursors(b.rawI64Cursors)
		b.rawI64Cursors = nil
	}
	if b.pair5Cursors != nil {
		w.syncRec5Cursors(b.pair5Cursors)
		b.pair5Cursors = nil
	}
	if b.pair5VarCursors != nil {
		w.syncVarCursors(b.pair5VarCursors)
		b.pair5VarCursors = nil
	}
}

type radixComputedLUTKey struct {
	dictKey      radixDictRefKey
	intExpr      *cb1b11IntExpr
	isDateTrunc  bool
	extractField extractFieldKind
	dateTruncU   dateTruncUnit
	isI8         bool
}

type radixComputedLUTEntry struct {
	ready    chan struct{}
	valsI8   []int8
	vals     []int64
	nulls    []uint8
	hasLUT   bool
	hasNull  bool
	fallback bool
}

// radixComputedLUTCache shares immutable per-part extract/DATE_TRUNC dictionary
// lookup tables across Phase-1 workers and zero-copy granule batches within a
// single radix GROUP BY query pass. Strictly query-scoped and memory-budgeted,
// accounting for both computed LUT storage and newly pinned immutable dictionary
// backing slices (arena + offsets) retained via map keys.
type radixComputedLUTCache struct {
	mu          sync.Mutex
	entries     map[radixComputedLUTKey]*radixComputedLUTEntry
	pinnedDicts map[radixDictRefKey]struct{}
	usedBytes   int64
	maxBytes    int64 // 0 = unbounded, >0 = hard cap
}

func newRadixComputedLUTCache(maxBytes int64) *radixComputedLUTCache {
	return &radixComputedLUTCache{
		entries:     make(map[radixComputedLUTKey]*radixComputedLUTEntry, 8),
		pinnedDicts: make(map[radixDictRefKey]struct{}, 8),
		maxBytes:    maxBytes,
	}
}

func makeRadixComputedLUTKey(
	c *collections.ProjectedColumnSlice,
	isDateTrunc bool,
	extractField extractFieldKind,
	dateTruncU dateTruncUnit,
	isI8 bool,
) (radixComputedLUTKey, int64, bool) {
	if c == nil || !c.DictImmutable || len(c.DictOffsets) < 2 || len(c.DictArena) == 0 {
		return radixComputedLUTKey{}, 0, false
	}
	dictRetainedBytes := int64(cap(c.DictArena)) + int64(cap(c.DictOffsets))*4
	return radixComputedLUTKey{
		dictKey: radixDictRefKey{
			offPtr:   unsafe.Pointer(unsafe.SliceData(c.DictOffsets)),
			offLen:   len(c.DictOffsets),
			arenaPtr: unsafe.Pointer(unsafe.SliceData(c.DictArena)),
			arenaLen: len(c.DictArena),
		},
		isDateTrunc:  isDateTrunc,
		extractField: extractField,
		dateTruncU:   dateTruncU,
		isI8:         isI8,
	}, dictRetainedBytes, true
}

func (c *radixComputedLUTCache) getOrBuild(
	key radixComputedLUTKey,
	estBytes int64,
	dictRetainedBytes int64,
	build func(e *radixComputedLUTEntry),
) (*radixComputedLUTEntry, bool, bool) {
	if c == nil || estBytes <= 0 {
		return nil, false, false
	}
	c.mu.Lock()
	if existing, ok := c.entries[key]; ok {
		c.mu.Unlock()
		<-existing.ready
		return existing, true, false
	}
	const entryOverhead = 128
	const dictPinOverhead = 64
	need := estBytes + entryOverhead
	_, dictPinned := c.pinnedDicts[key.dictKey]
	if !dictPinned {
		need += dictRetainedBytes + dictPinOverhead
	}
	if c.maxBytes > 0 && c.usedBytes+need > c.maxBytes {
		c.mu.Unlock()
		return nil, false, false
	}
	c.usedBytes += need
	if !dictPinned {
		c.pinnedDicts[key.dictKey] = struct{}{}
	}
	ent := &radixComputedLUTEntry{ready: make(chan struct{})}
	c.entries[key] = ent
	c.mu.Unlock()

	build(ent)
	close(ent.ready)
	return ent, true, true
}

func (w *radixPhase1Worker) computedLUTRetainedBytes() int64 {
	var total int64
	for i := range w.extractVals {
		if !w.extractSharedI64[i] {
			total += int64(cap(w.extractVals[i])) * 8
			total += int64(cap(w.extractNull[i]))
		}
		if !w.extractSharedI8[i] {
			total += int64(cap(w.extractValsI8[i]))
		}
	}
	return total
}

func (w *radixPhase1Worker) releaseComputedLUTSlot(i int) {
	w.extractVals[i] = nil
	w.extractNull[i] = nil
	w.extractValsI8[i] = nil
	w.extractI8HasNull[i] = false
	w.extractSharedI8[i] = false
	w.extractSharedI64[i] = false
}

func (w *radixPhase1Worker) detachSharedLUTI8(i int) {
	if w.extractSharedI8[i] {
		w.extractValsI8[i] = nil
		w.extractSharedI8[i] = false
	}
}

func (w *radixPhase1Worker) detachSharedLUTI64(i int) {
	if w.extractSharedI64[i] {
		w.extractVals[i] = nil
		w.extractNull[i] = nil
		w.extractSharedI64[i] = false
	}
}

func prepareRadixBatchComputedLUTs(
	plan *radixGroupByPlan,
	batch *collections.ProjectedColumnBatch,
	w *radixPhase1Worker,
	filtered bool,
) (radixBatchComputedLUTs, error) {
	return prepareRadixBatchComputedLUTsWithBudget(plan, batch, w, filtered, -1)
}

func prepareRadixBatchComputedLUTsWithBudget(
	plan *radixGroupByPlan,
	batch *collections.ProjectedColumnBatch,
	w *radixPhase1Worker,
	filtered bool,
	budgetBytes int64, // < 0 means unbounded; >= 0 bounds retained+projected LUT capacities
) (radixBatchComputedLUTs, error) {
	out := radixBatchComputedLUTs{prepared: true}
	builtAny := false
	fitsSlot := func(slot int, wantI64, wantNull, wantI8 int) bool {
		if budgetBytes < 0 {
			return true
		}
		var otherBytes int64
		if w.localPreAgg != nil {
			otherBytes += w.localPreAgg.retainedCapBytes()
		}
		dictHashBytes := w.dictHashRetainedBytes()
		otherBytes += dictHashBytes
		for j := range w.extractVals {
			if j == slot {
				continue
			}
			if !w.extractSharedI64[j] {
				otherBytes += int64(cap(w.extractVals[j])) * 8
				otherBytes += int64(cap(w.extractNull[j]))
			}
			if !w.extractSharedI8[j] {
				otherBytes += int64(cap(w.extractValsI8[j]))
			}
		}
		i64Cap := 0
		nullCap := 0
		if !w.extractSharedI64[slot] {
			i64Cap = cap(w.extractVals[slot])
			nullCap = cap(w.extractNull[slot])
		}
		if wantI64 > i64Cap {
			i64Cap = wantI64
		}
		if wantNull > nullCap {
			nullCap = wantNull
		}
		i8Cap := 0
		if !w.extractSharedI8[slot] {
			i8Cap = cap(w.extractValsI8[slot])
		}
		if wantI8 > i8Cap {
			i8Cap = wantI8
		}
		projected := otherBytes + int64(i64Cap)*8 + int64(nullCap) + int64(i8Cap)
		if projected > budgetBytes && dictHashBytes > 0 {
			w.releaseDictHashScratch()
			otherBytes -= dictHashBytes
			projected -= dictHashBytes
		}
		if projected > budgetBytes {
			if wantI64 == 0 {
				w.extractVals[slot] = nil
				w.extractSharedI64[slot] = false
				i64Cap = 0
			}
			if wantNull == 0 {
				w.extractNull[slot] = nil
				w.extractSharedI64[slot] = false
				nullCap = 0
			}
			if wantI8 == 0 {
				w.extractValsI8[slot] = nil
				w.extractSharedI8[slot] = false
				i8Cap = 0
			}
			projected = otherBytes + int64(i64Cap)*8 + int64(nullCap) + int64(i8Cap)
			if projected > budgetBytes {
				return false
			}
		}
		// Avoid peak overlap exceeding budgetBytes when a populated LUT slot
		// must allocate larger replacement slices before overwriting old fields.
		curI64Cap, curNullCap, curI8Cap := 0, 0, 0
		if !w.extractSharedI64[slot] {
			curI64Cap = cap(w.extractVals[slot])
			curNullCap = cap(w.extractNull[slot])
		}
		if !w.extractSharedI8[slot] {
			curI8Cap = cap(w.extractValsI8[slot])
		}
		peak := otherBytes + int64(curI64Cap)*8 + int64(curNullCap) + int64(curI8Cap)
		if wantI64 > curI64Cap {
			peak += int64(wantI64) * 8
		}
		if wantNull > curNullCap {
			peak += int64(wantNull)
		}
		if wantI8 > curI8Cap {
			peak += int64(wantI8)
		}
		if peak > budgetBytes {
			if wantI64 > curI64Cap || wantNull > curNullCap {
				// Keep value and null slices paired when clearing before growth.
				w.extractVals[slot] = nil
				w.extractNull[slot] = nil
				w.extractSharedI64[slot] = false
			}
			if wantI8 > curI8Cap {
				w.extractValsI8[slot] = nil
				w.extractSharedI8[slot] = false
			}
		}
		return true
	}
	for i := 0; i < plan.numIntKeys; i++ {
		if w.extractSharedI8[i] {
			w.extractValsI8[i] = nil
			w.extractSharedI8[i] = false
		} else {
			w.extractValsI8[i] = w.extractValsI8[i][:0]
		}
		w.extractI8HasNull[i] = false
		src := plan.intKeys[i]
		if src.isExtract && src.isStrExtract {
			cSrc := &batch.Columns[src.colSlot]
			dLen := radixDictLen(cSrc)
			if dLen == 0 {
				if budgetBytes >= 0 {
					w.releaseComputedLUTSlot(i)
				}
				continue
			}
			if i == 1 && !filtered && batch.Visible == nil &&
				plan.shape == radixShapeInt64Int64String && plan.countStarOnly && plan.packHashMask &&
				src.extractField >= extractFieldMonth && src.extractField <= extractFieldSecond {
				sc := &batch.Columns[plan.strKeySlot]
				c0 := &batch.Columns[plan.intKeys[0].colSlot]
				c1 := cSrc
				if !plan.intKeys[0].isComputed() &&
					c0.Valid == nil && c0.Missing == nil && len(c0.Int64s) >= batch.Rows &&
					c1.Valid == nil && c1.Missing == nil && (len(c1.DictCodesU32) >= batch.Rows || len(c1.DictCodes) >= batch.Rows) &&
					sc.Valid == nil && sc.Missing == nil && radixDictLen(sc) > 0 && (len(sc.DictCodesU32) >= batch.Rows || len(sc.DictCodes) >= batch.Rows) {
					cachedI8Rejected := false
					if w.lutCache != nil {
						if ck, dictBytes, okKey := makeRadixComputedLUTKey(c1, false, src.extractField, 0, true); okKey {
							var ent *radixComputedLUTEntry
							var cachedOK, didBuild bool
							if w.lastLUTEntry[i] != nil && w.lastLUTKey[i] == ck {
								ent = w.lastLUTEntry[i]
								cachedOK = true
							} else {
								ent, cachedOK, didBuild = w.lutCache.getOrBuild(ck, int64(dLen), dictBytes, func(e *radixComputedLUTEntry) {
									var vs []int8
									okI8, hn := prepareExtractLUTI8(c1, src.extractField, &vs)
									e.valsI8 = vs
									e.hasLUT = okI8 && !hn
									e.hasNull = hn
								})
								if cachedOK {
									w.lastLUTKey[i] = ck
									w.lastLUTEntry[i] = ent
								}
							}
							if didBuild {
								builtAny = true
								if hooks := radixTestHooks.Load(); hooks != nil && hooks.onComputedLUTCacheBuild != nil {
									hooks.onComputedLUTCacheBuild(true, true)
								}
							}
							if cachedOK {
								if ent.hasLUT {
									w.extractValsI8[i] = ent.valsI8
									w.extractSharedI8[i] = true
									w.extractI8HasNull[i] = false
									if w.extractSharedI64[i] {
										w.extractVals[i] = nil
										w.extractNull[i] = nil
										w.extractSharedI64[i] = false
									} else {
										w.extractVals[i] = w.extractVals[i][:0]
										w.extractNull[i] = w.extractNull[i][:0]
									}
									out.hasExtLUT[i] = true
									out.extLUTHasNull[i] = false
									continue
								}
								cachedI8Rejected = true
							}
						}
					}
					if !cachedI8Rejected && fitsSlot(i, 0, 0, dLen) {
						w.detachSharedLUTI8(i)
						builtAny = true
						if hooks := radixTestHooks.Load(); hooks != nil && hooks.onComputedLUTCacheBuild != nil {
							hooks.onComputedLUTCacheBuild(true, false)
						}
						okI8, hn := prepareExtractLUTI8(c1, src.extractField, &w.extractValsI8[i])
						if okI8 && !hn {
							w.extractI8HasNull[i] = false
							w.detachSharedLUTI64(i)
							w.extractVals[i] = w.extractVals[i][:0]
							w.extractNull[i] = w.extractNull[i][:0]
							out.hasExtLUT[i] = true
							out.extLUTHasNull[i] = false
							continue
						}
						w.extractValsI8[i] = w.extractValsI8[i][:0]
						w.extractI8HasNull[i] = false
					}
				}
			}
			if w.lutCache != nil {
				if ck, dictBytes, okKey := makeRadixComputedLUTKey(cSrc, false, src.extractField, 0, false); okKey {
					var ent *radixComputedLUTEntry
					var cachedOK, didBuild bool
					if w.lastLUTEntry[i] != nil && w.lastLUTKey[i] == ck {
						ent = w.lastLUTEntry[i]
						cachedOK = true
					} else {
						ent, cachedOK, didBuild = w.lutCache.getOrBuild(ck, int64(dLen)*9, dictBytes, func(e *radixComputedLUTEntry) {
							var vs []int64
							var ns []uint8
							e.hasLUT = prepareExtractLUT(cSrc, src.extractField, &vs, &ns)
							e.vals = vs
							e.nulls = ns
							if e.hasLUT && len(vs) > 0 {
								e.hasNull = bytes.IndexByte(ns, 1) >= 0
							}
						})
						if cachedOK {
							w.lastLUTKey[i] = ck
							w.lastLUTEntry[i] = ent
						}
					}
					if didBuild {
						builtAny = true
						if hooks := radixTestHooks.Load(); hooks != nil && hooks.onComputedLUTCacheBuild != nil {
							hooks.onComputedLUTCacheBuild(false, true)
						}
					}
					if cachedOK {
						w.extractVals[i] = ent.vals
						w.extractNull[i] = ent.nulls
						w.extractSharedI64[i] = true
						out.hasExtLUT[i] = ent.hasLUT
						out.extLUTHasNull[i] = ent.hasNull
						continue
					}
				}
			}
			if !fitsSlot(i, dLen, dLen, 0) {
				w.releaseComputedLUTSlot(i)
				continue
			}
			w.detachSharedLUTI64(i)
			builtAny = true
			if hooks := radixTestHooks.Load(); hooks != nil && hooks.onComputedLUTCacheBuild != nil {
				hooks.onComputedLUTCacheBuild(false, false)
			}
			out.hasExtLUT[i] = prepareExtractLUT(
				cSrc,
				src.extractField,
				&w.extractVals[i],
				&w.extractNull[i],
			)
			if out.hasExtLUT[i] && len(w.extractVals[i]) > 0 {
				out.extLUTHasNull[i] = bytes.IndexByte(w.extractNull[i], 1) >= 0
			}
		} else if src.isDateTrunc && src.isStrDateTrunc {
			cSrc := &batch.Columns[src.colSlot]
			dLen := radixDictLen(cSrc)
			if dLen == 0 {
				if budgetBytes >= 0 {
					w.releaseComputedLUTSlot(i)
				}
				continue
			}
			if w.lutCache != nil {
				if ck, dictBytes, okKey := makeRadixComputedLUTKey(cSrc, true, 0, src.dateTruncUnit, false); okKey {
					var ent *radixComputedLUTEntry
					var cachedOK, didBuild bool
					if w.lastLUTEntry[i] != nil && w.lastLUTKey[i] == ck {
						ent = w.lastLUTEntry[i]
						cachedOK = true
					} else {
						ent, cachedOK, didBuild = w.lutCache.getOrBuild(ck, int64(dLen)*9, dictBytes, func(e *radixComputedLUTEntry) {
							var vs []int64
							var ns []uint8
							hasLUT, ok := prepareDateTruncLUT(cSrc, src.dateTruncUnit, &vs, &ns)
							if !ok {
								e.fallback = true
								return
							}
							e.hasLUT = hasLUT
							e.vals = vs
							e.nulls = ns
							if hasLUT && len(vs) > 0 {
								e.hasNull = bytes.IndexByte(ns, 1) >= 0
							}
						})
						if cachedOK {
							w.lastLUTKey[i] = ck
							w.lastLUTEntry[i] = ent
						}
					}
					if didBuild {
						builtAny = true
					}
					if cachedOK {
						if ent.fallback {
							return radixBatchComputedLUTs{}, errRadixFallback
						}
						w.extractVals[i] = ent.vals
						w.extractNull[i] = ent.nulls
						w.extractSharedI64[i] = true
						out.hasExtLUT[i] = ent.hasLUT
						out.extLUTHasNull[i] = ent.hasNull
						continue
					}
				}
			}
			if !fitsSlot(i, dLen, dLen, 0) {
				w.releaseComputedLUTSlot(i)
				continue
			}
			w.detachSharedLUTI64(i)
			builtAny = true
			hasLUT, ok := prepareDateTruncLUT(
				cSrc,
				src.dateTruncUnit,
				&w.extractVals[i],
				&w.extractNull[i],
			)
			if !ok {
				return radixBatchComputedLUTs{}, errRadixFallback
			}
			out.hasExtLUT[i] = hasLUT
			if hasLUT && len(w.extractVals[i]) > 0 {
				out.extLUTHasNull[i] = bytes.IndexByte(w.extractNull[i], 1) >= 0
			}
		} else if src.intExpr != nil && src.isStrIntExpr {
			cSrc := &batch.Columns[src.colSlot]
			dLen := radixDictLen(cSrc)
			if dLen == 0 {
				if budgetBytes >= 0 {
					w.releaseComputedLUTSlot(i)
				}
				continue
			}
			if w.lutCache != nil {
				if ck, dictBytes, okKey := makeRadixComputedLUTKey(cSrc, false, 0, 0, false); okKey {
					ck.intExpr = src.intExpr
					var ent *radixComputedLUTEntry
					var cachedOK, didBuild bool
					if w.lastLUTEntry[i] != nil && w.lastLUTKey[i] == ck {
						ent = w.lastLUTEntry[i]
						cachedOK = true
					} else {
						ent, cachedOK, didBuild = w.lutCache.getOrBuild(ck, int64(dLen)*9, dictBytes, func(e *radixComputedLUTEntry) {
							var vs []int64
							var ns []uint8
							e.hasLUT = prepareIntExprStrLUT(cSrc, src.intExpr, &vs, &ns)
							e.vals = vs
							e.nulls = ns
							if e.hasLUT && len(vs) > 0 {
								e.hasNull = bytes.IndexByte(ns, 1) >= 0
							}
						})
						if cachedOK {
							w.lastLUTKey[i] = ck
							w.lastLUTEntry[i] = ent
						}
					}
					if didBuild {
						builtAny = true
					}
					if cachedOK {
						w.extractVals[i] = ent.vals
						w.extractNull[i] = ent.nulls
						w.extractSharedI64[i] = true
						out.hasExtLUT[i] = ent.hasLUT
						out.extLUTHasNull[i] = ent.hasNull
						continue
					}
				}
			}
			if !fitsSlot(i, dLen, dLen, 0) {
				w.releaseComputedLUTSlot(i)
				continue
			}
			w.detachSharedLUTI64(i)
			builtAny = true
			out.hasExtLUT[i] = prepareIntExprStrLUT(
				cSrc,
				src.intExpr,
				&w.extractVals[i],
				&w.extractNull[i],
			)
			if out.hasExtLUT[i] && len(w.extractVals[i]) > 0 {
				out.extLUTHasNull[i] = bytes.IndexByte(w.extractNull[i], 1) >= 0
			}
		}
	}
	if builtAny {
		if hooks := radixTestHooks.Load(); hooks != nil && hooks.onComputedLUTBuild != nil {
			hooks.onComputedLUTBuild()
		}
	}
	return out, nil
}

func (cp *CompiledPlan) partitionBatchRadix(
	ctx context.Context,
	plan *radixGroupByPlan,
	batch *collections.ProjectedColumnBatch,
	w *radixPhase1Worker,
	store *radixSpillStore,
	shift uint,
	partLimit int, // == numParts in full pass, or sampleParts < numParts in sampled LIMIT pass
	isSampled bool,
	perWorkerPreAggBudget int64, // < 0 means unbounded; >= 0 caps per-worker dict pre-agg bytes
	filtered bool,
	matched []int,
	dictFilterLUT []uint8, // non-nil when all filter preds are dict preds on plan.strKeySlot
) error {
	return cp.partitionBatchRadixWithLUTs(ctx, plan, batch, w, store, shift, partLimit, isSampled, perWorkerPreAggBudget, filtered, matched, dictFilterLUT, nil)
}

func (cp *CompiledPlan) partitionBatchRadixWithLUTs(
	ctx context.Context,
	plan *radixGroupByPlan,
	batch *collections.ProjectedColumnBatch,
	w *radixPhase1Worker,
	store *radixSpillStore,
	shift uint,
	partLimit int, // == numParts in full pass, or sampleParts < numParts in sampled LIMIT pass
	isSampled bool,
	perWorkerPreAggBudget int64, // < 0 means unbounded; >= 0 caps per-worker dict pre-agg bytes
	filtered bool,
	matched []int,
	dictFilterLUT []uint8, // non-nil when all filter preds are dict preds on plan.strKeySlot
	preparedLUTs *radixBatchComputedLUTs, // optional batch-scoped computed-key dict LUT cache
) error {
	// Ultra-fast path 1: single dictionary-encoded string key + COUNT(*)-only.
	// Aggregate per-part dictionary counts in O(dictLen) with zero hashing per
	// row, then emit only surviving local dictionary entries.
	if plan.dictPreAggStr {
		sc := &batch.Columns[plan.strKeySlot]
		if dictLen := radixDictLen(sc); dictLen > 0 {
			if fits, allowSparse := admitRadixDictPreAgg(plan, dictLen, perWorkerPreAggBudget); fits {
				var nullCnt int64
				scValid := sc.Valid
				scMissing := sc.Missing
				nullable := scValid != nil || scMissing != nil
				uDict := uint32(dictLen)
				useSparse := filtered && dictFilterLUT == nil && len(matched) < dictLen/4 && allowSparse

				if useSparse {
					curGen, dc, active := w.prepareDictSparseCountBuffers(dictLen, perWorkerPreAggBudget)
					gen := w.dictGen
					if codesU32 := sc.DictCodesU32; len(codesU32) == batch.Rows {
						active, nullCnt = radixDictPreAggCountSparse(codesU32, scValid, scMissing, nullable, uDict, curGen, gen, dc, active, matched)
					} else {
						active, nullCnt = radixDictPreAggCountSparse(sc.DictCodes, scValid, scMissing, nullable, uDict, curGen, gen, dc, active, matched)
					}
					w.dictActive = active[:0]
					return cp.emitRadixDictPreAggCountSparse(ctx, sc, dictLen, w, store, shift, partLimit, active, dc, nullCnt)
				}
				dc := w.prepareDictCountsDense(dictLen, perWorkerPreAggBudget)
				if codesU32 := sc.DictCodesU32; len(codesU32) == batch.Rows {
					nullCnt = radixDictPreAggCountDense(codesU32, scValid, scMissing, nullable, uDict, batch.Rows, batch.Visible, filtered, matched, dictFilterLUT, dc)
				} else {
					nullCnt = radixDictPreAggCountDense(sc.DictCodes, scValid, scMissing, nullable, uDict, batch.Rows, batch.Visible, filtered, matched, dictFilterLUT, dc)
				}
				return cp.emitRadixDictPreAggCountDense(ctx, sc, dictLen, w, store, shift, partLimit, dc, dictFilterLUT, nullCnt)
			}
		}
	}

	// Ultra-fast path 2: single dictionary-encoded string key + general aggs
	// (COUNT(*)/COUNT(col)/SUM/MIN/MAX/AVG). Pre-aggregate per-part directly into
	// a dense slice indexed by uint32 dict code (O(1) array indexing, zero
	// per-row string hashing/memmove), then emit only active unique local groups.
	if plan.dictPreAggStrAggs {
		sc := &batch.Columns[plan.strKeySlot]
		if dictLen := radixDictLen(sc); dictLen > 0 {
			numAggs := len(plan.aggs)
			if fits, _ := admitRadixDictPreAgg(plan, dictLen, perWorkerPreAggBudget); fits {
				curGen, dictAggs, active := w.prepareDictAggsBuffers(dictLen, numAggs, perWorkerPreAggBudget)
				gen := w.dictGen

				var hAggStack [8]radixHoistedAggInput
				var hAggs []radixHoistedAggInput
				if len(plan.aggInputs) <= len(hAggStack) {
					hAggs = hAggStack[:len(plan.aggInputs)]
				} else {
					hAggs = make([]radixHoistedAggInput, len(plan.aggInputs))
				}
				hoistRadixAggInputs(batch, plan, hAggs)

				var nullAggStack [8]radixAggState
				var nullAggs []radixAggState
				if numAggs <= len(nullAggStack) {
					nullAggs = nullAggStack[:numAggs]
				} else {
					nullAggs = make([]radixAggState, numAggs)
				}
				nullSeen := false

				scValid := sc.Valid
				scMissing := sc.Missing
				nullable := scValid != nil || scMissing != nil
				uDict := uint32(dictLen)
				sem := cp.opts.NullSemantics
				aggs := plan.aggs

				var accErr error
				if codesU32 := sc.DictCodesU32; len(codesU32) == batch.Rows {
					active, nullSeen, accErr = radixDictPreAggAccumAggs(ctx, codesU32, scValid, scMissing, nullable, uDict, batch.Rows, batch.Visible, filtered, matched, dictFilterLUT, curGen, gen, dictAggs, numAggs, aggs, hAggs, sem, active, nullAggs)
				} else {
					active, nullSeen, accErr = radixDictPreAggAccumAggs(ctx, sc.DictCodes, scValid, scMissing, nullable, uDict, batch.Rows, batch.Visible, filtered, matched, dictFilterLUT, curGen, gen, dictAggs, numAggs, aggs, hAggs, sem, active, nullAggs)
				}
				if accErr != nil {
					return accErr
				}
				w.dictActive = active[:0]
				return cp.emitRadixDictPreAggAggs(ctx, plan, sc, dictLen, w, store, shift, partLimit, active, dictAggs, numAggs, nullSeen, nullAggs)
			}
		}
	}

	// Ultra-fast path 3: single dictionary-encoded string key with 0 aggregates (DISTINCT).
	if plan.dictPreAggStrNoAgg {
		sc := &batch.Columns[plan.strKeySlot]
		if dictLen := radixDictLen(sc); dictLen > 0 {
			if fits, _ := admitRadixDictPreAgg(plan, dictLen, perWorkerPreAggBudget); fits {
				curGen, active := w.prepareDictDistinctBuffers(dictLen, perWorkerPreAggBudget)
				gen := w.dictGen
				nullSeen := false
				scValid := sc.Valid
				scMissing := sc.Missing
				nullable := scValid != nil || scMissing != nil
				uDict := uint32(dictLen)

				if codesU32 := sc.DictCodesU32; len(codesU32) == batch.Rows {
					active, nullSeen = radixDictPreAggMarkDistinct(codesU32, scValid, scMissing, nullable, uDict, batch.Rows, batch.Visible, filtered, matched, dictFilterLUT, curGen, gen, active)
				} else {
					active, nullSeen = radixDictPreAggMarkDistinct(sc.DictCodes, scValid, scMissing, nullable, uDict, batch.Rows, batch.Visible, filtered, matched, dictFilterLUT, curGen, gen, active)
				}
				w.dictActive = active[:0]
				return cp.emitRadixDictPreAggDistinct(ctx, sc, dictLen, w, store, shift, partLimit, active, nullSeen)
			}
		}
	}

	// If a same-column dictionary filter LUT was deferred for pre-aggregation
	// but the batch did not enter any pre-agg fast path, apply dictFilterLUT to
	// row selection before generic row-wise partitioning so the filter is never lost.
	if dictFilterLUT != nil {
		sc := &batch.Columns[plan.strKeySlot]
		lutLen := uint32(len(dictFilterLUT))
		scValid := sc.Valid
		scMissing := sc.Missing
		nullable := scValid != nil || scMissing != nil
		vis := batch.Visible
		codesU32 := sc.DictCodesU32
		codesI64 := sc.DictCodes
		useU32 := len(codesU32) == batch.Rows
		sel := w.selRows[:0]
		if filtered {
			for _, r := range matched {
				if nullable && ((scValid != nil && !scValid[r]) || (scMissing != nil && scMissing[r])) {
					continue
				}
				var code uint32
				if useU32 {
					code = codesU32[r]
				} else {
					c := codesI64[r]
					if c < 0 {
						continue
					}
					code = uint32(c)
				}
				if code < lutLen && dictFilterLUT[code] != 0 {
					sel = append(sel, r)
				}
			}
		} else {
			for r := 0; r < batch.Rows; r++ {
				if vis != nil && !vis[r] {
					continue
				}
				if nullable && ((scValid != nil && !scValid[r]) || (scMissing != nil && scMissing[r])) {
					continue
				}
				var code uint32
				if useU32 {
					code = codesU32[r]
				} else {
					c := codesI64[r]
					if c < 0 {
						continue
					}
					code = uint32(c)
				}
				if code < lutLen && dictFilterLUT[code] != 0 {
					sel = append(sel, r)
				}
			}
		}
		w.selRows = sel
		matched = sel
		filtered = true
		if len(matched) == 0 {
			return nil
		}
	}

	// Precompute extract/DATE_TRUNC LUTs once per batch for dictionary-encoded
	// timestamp columns (e.g. Q18, Q42), reusing preparedLUTs across chunks.
	var hasExtLUT [2]bool
	var hasExtLUTNull [2]bool
	if preparedLUTs != nil && preparedLUTs.prepared {
		hasExtLUT = preparedLUTs.hasExtLUT
		hasExtLUTNull = preparedLUTs.extLUTHasNull
	} else {
		built, lutErr := prepareRadixBatchComputedLUTsWithBudget(plan, batch, w, filtered, perWorkerPreAggBudget)
		if lutErr != nil {
			return lutErr
		}
		hasExtLUT = built.hasExtLUT
		hasExtLUTNull = built.extLUTHasNull
		if preparedLUTs != nil {
			preparedLUTs.prepared = true
			preparedLUTs.hasExtLUT = built.hasExtLUT
			preparedLUTs.extLUTHasNull = built.extLUTHasNull
		}
	}

	// Adaptive two-level per-worker local pre-aggregation for Int64, Int64Pair,
	// (Int64, DictCode), and (Int64, Int64, DictCode). Skipped in sampled-partition
	// LIMIT mode where direct hash filtering rejects ~97% of rows immediately.
	startRow := 0
	if plan.supportsLocalPreAgg && !isSampled && (w.localPreAgg == nil || !w.localPreAgg.disabled) {
		localPreAggBudget := perWorkerPreAggBudget
		if localPreAggBudget >= 0 {
			if w.localPreAgg == nil && w.dictHashRetainedBytes() > 0 {
				// Release transient dictionary hash scratch from prior dense batches
				// before sizing a new local pre-aggregation table so retained scratch
				// cannot stack with the newly allocated table on precomputed-hash batches.
				w.releaseDictHashScratch()
			}
			used := w.computedLUTRetainedBytes() + w.dictHashRetainedBytes()
			if used >= localPreAggBudget {
				localPreAggBudget = 0
			} else {
				localPreAggBudget -= used
			}
		}
		done, sr, remM, err := cp.tryLocalPreAggBatch(ctx, plan, batch, w, store, shift, localPreAggBudget, hasExtLUT, hasExtLUTNull, preparedLUTs, filtered, matched)
		if err != nil {
			return err
		}
		if done {
			return nil
		}
		startRow = sr
		if filtered {
			matched = remM
			if len(matched) == 0 {
				return nil
			}
		} else if startRow >= batch.Rows {
			return nil
		}
	}

	// Fast inner loops for the hottest non-null dense fixed-stride shapes with
	// 8-byte aligned records carrying the precomputed 64-bit hash.
	if batch.Visible == nil && plan.shape == radixShapeInt64 && !plan.intKeys[0].isComputed() && plan.packHashMask {
		kc := &batch.Columns[plan.intKeys[0].colSlot]
		if kc.Valid == nil && kc.Missing == nil {
			if plan.countStarOnly {
				vals := kc.Int64s
				if radixNativeLE && plan.keyOffset == 8 && plan.fixedBytes == 16 {
					if filtered {
						if preparedLUTs != nil && preparedLUTs.deferRawI64Sync {
							if preparedLUTs.rawI64Cursors == nil {
								preparedLUTs.rawI64Cursors = w.initRawI64Cursors(partLimit)
							}
							return w.scatterDenseInt64RawFilteredWithCursors(ctx, vals, matched, shift, partLimit, store, preparedLUTs.rawI64Cursors)
						}
						return w.scatterDenseInt64RawFiltered(ctx, vals, matched, shift, partLimit, store)
					}
					return w.scatterDenseInt64Raw(ctx, vals, startRow, len(vals), shift, partLimit, store)
				}
				bufs := w.bufs
				counts := w.counts
				if filtered {
					for i, r := range matched {
						if i&4095 == 0 {
							if err := ctx.Err(); err != nil {
								return err
							}
						}
						k0 := vals[r]
						h := radixHashInt64(k0, false, 0)
						partIdx := int(h >> shift)
						if partIdx >= partLimit {
							continue
						}
						b := bufs[partIdx]
						n := len(b)
						if n+16 <= cap(b) {
							b = b[:n+16]
						} else {
							var err error
							b, n, err = w.reserveBufSlow(partIdx, 16, store)
							if err != nil {
								return err
							}
						}
						writeRadixRec2U64(b, n, packRadixHdr(h, 0), uint64(k0))
						bufs[partIdx] = b
						counts[partIdx]++
					}
				} else {
					for r := startRow; r < len(vals); r++ {
						if r&4095 == 0 {
							if err := ctx.Err(); err != nil {
								return err
							}
						}
						k0 := vals[r]
						h := radixHashInt64(k0, false, 0)
						partIdx := int(h >> shift)
						if partIdx >= partLimit {
							continue
						}
						b := bufs[partIdx]
						n := len(b)
						if n+16 <= cap(b) {
							b = b[:n+16]
						} else {
							var err error
							b, n, err = w.reserveBufSlow(partIdx, 16, store)
							if err != nil {
								return err
							}
						}
						writeRadixRec2U64(b, n, packRadixHdr(h, 0), uint64(k0))
						bufs[partIdx] = b
						counts[partIdx]++
					}
				}
				return nil
			}
			if plan.valInputCount == 1 {
				allDense := true
				v0Slot := -1
				v0Float := false
				for _, inp := range plan.aggInputs {
					ac := &batch.Columns[inp.colSlot]
					if ac.Valid != nil || ac.Missing != nil {
						allDense = false
						break
					}
					if inp.needVal {
						v0Slot = inp.colSlot
						v0Float = inp.isFloat
					}
				}
				if allDense && v0Slot >= 0 {
					k0s := kc.Int64s
					bufs := w.bufs
					counts := w.counts
					if !v0Float {
						v0s := batch.Columns[v0Slot].Int64s
						if filtered {
							for i, r := range matched {
								if i&4095 == 0 {
									if err := ctx.Err(); err != nil {
										return err
									}
								}
								k0 := k0s[r]
								h := radixHashInt64(k0, false, 0)
								partIdx := int(h >> shift)
								if partIdx >= partLimit {
									continue
								}
								b := bufs[partIdx]
								n := len(b)
								if n+24 <= cap(b) {
									b = b[:n+24]
								} else {
									var err error
									b, n, err = w.reserveBufSlow(partIdx, 24, store)
									if err != nil {
										return err
									}
								}
								writeRadixRec3U64(b, n, packRadixHdr(h, 0), uint64(k0), uint64(v0s[r]))
								bufs[partIdx] = b
								counts[partIdx]++
							}
						} else {
							if batch.Rows > startRow {
								_ = k0s[batch.Rows-1]
								_ = v0s[batch.Rows-1]
							}
							for r := startRow; r < batch.Rows; r++ {
								if r&4095 == 0 {
									if err := ctx.Err(); err != nil {
										return err
									}
								}
								k0 := k0s[r]
								h := radixHashInt64(k0, false, 0)
								partIdx := int(h >> shift)
								if partIdx >= partLimit {
									continue
								}
								b := bufs[partIdx]
								n := len(b)
								if n+24 <= cap(b) {
									b = b[:n+24]
								} else {
									var err error
									b, n, err = w.reserveBufSlow(partIdx, 24, store)
									if err != nil {
										return err
									}
								}
								writeRadixRec3U64(b, n, packRadixHdr(h, 0), uint64(k0), uint64(v0s[r]))
								bufs[partIdx] = b
								counts[partIdx]++
							}
						}
					} else {
						v0s := batch.Columns[v0Slot].Float64s
						if filtered {
							for i, r := range matched {
								if i&4095 == 0 {
									if err := ctx.Err(); err != nil {
										return err
									}
								}
								k0 := k0s[r]
								h := radixHashInt64(k0, false, 0)
								partIdx := int(h >> shift)
								if partIdx >= partLimit {
									continue
								}
								b := bufs[partIdx]
								n := len(b)
								if n+24 <= cap(b) {
									b = b[:n+24]
								} else {
									var err error
									b, n, err = w.reserveBufSlow(partIdx, 24, store)
									if err != nil {
										return err
									}
								}
								writeRadixRec3U64(b, n, packRadixHdr(h, 0), uint64(k0), math.Float64bits(v0s[r]))
								bufs[partIdx] = b
								counts[partIdx]++
							}
						} else {
							if batch.Rows > startRow {
								_ = k0s[batch.Rows-1]
								_ = v0s[batch.Rows-1]
							}
							for r := startRow; r < batch.Rows; r++ {
								if r&4095 == 0 {
									if err := ctx.Err(); err != nil {
										return err
									}
								}
								k0 := k0s[r]
								h := radixHashInt64(k0, false, 0)
								partIdx := int(h >> shift)
								if partIdx >= partLimit {
									continue
								}
								b := bufs[partIdx]
								n := len(b)
								if n+24 <= cap(b) {
									b = b[:n+24]
								} else {
									var err error
									b, n, err = w.reserveBufSlow(partIdx, 24, store)
									if err != nil {
										return err
									}
								}
								writeRadixRec3U64(b, n, packRadixHdr(h, 0), uint64(k0), math.Float64bits(v0s[r]))
								bufs[partIdx] = b
								counts[partIdx]++
							}
						}
					}
					return nil
				}
			}
		}
	}

	if batch.Visible == nil && plan.shape == radixShapeInt64Pair && !plan.intKeys[0].isComputed() && !plan.intKeys[1].isComputed() && plan.packHashMask {
		c0 := &batch.Columns[plan.intKeys[0].colSlot]
		c1 := &batch.Columns[plan.intKeys[1].colSlot]
		allDense := c0.Valid == nil && c0.Missing == nil && c1.Valid == nil && c1.Missing == nil
		if allDense {
			for _, inp := range plan.aggInputs {
				ac := &batch.Columns[inp.colSlot]
				if ac.Valid != nil || ac.Missing != nil {
					allDense = false
					break
				}
			}
		}
		if allDense && plan.countStarOnly {
			k0s := c0.Int64s
			k1s := c1.Int64s
			bufs := w.bufs
			counts := w.counts
			preFlag := byte(plan.preAggBit)
			emitPairRun := func(pk0, pk1, runCnt int64) error {
				h := radixHashInt64Pair0(pk0, pk1)
				partIdx := int(h >> shift)
				if partIdx >= partLimit {
					return nil
				}
				if runCnt == 1 || preFlag == 0 {
					b := bufs[partIdx]
					n := len(b)
					if n+24 <= cap(b) {
						b = b[:n+24]
					} else {
						var err error
						b, n, err = w.reserveBufSlow(partIdx, 24, store)
						if err != nil {
							return err
						}
					}
					writeRadixRec3U64(b, n, packRadixHdr(h, 0), uint64(pk0), uint64(pk1))
					bufs[partIdx] = b
					counts[partIdx]++
					return nil
				}
				b := bufs[partIdx]
				n := len(b)
				if n+32 <= cap(b) {
					b = b[:n+32]
				} else {
					var err error
					b, n, err = w.reserveBufSlow(partIdx, 32, store)
					if err != nil {
						return err
					}
				}
				writeRadixRec4U64(b, n, packRadixHdr(h, preFlag), uint64(pk0), uint64(pk1), uint64(runCnt))
				bufs[partIdx] = b
				counts[partIdx]++
				return nil
			}
			if filtered {
				if len(matched) > 0 {
					r0 := matched[0]
					prevK0 := k0s[r0]
					prevK1 := k1s[r0]
					var runCount int64 = 1
					for i := 1; i < len(matched); i++ {
						if i&4095 == 0 {
							if err := ctx.Err(); err != nil {
								return err
							}
						}
						r := matched[i]
						k0 := k0s[r]
						k1 := k1s[r]
						if k0 == prevK0 && k1 == prevK1 {
							runCount++
							continue
						}
						if err := emitPairRun(prevK0, prevK1, runCount); err != nil {
							return err
						}
						prevK0 = k0
						prevK1 = k1
						runCount = 1
					}
					if err := emitPairRun(prevK0, prevK1, runCount); err != nil {
						return err
					}
				}
			} else if batch.Rows > startRow {
				_ = k0s[batch.Rows-1]
				_ = k1s[batch.Rows-1]
				prevK0 := k0s[startRow]
				prevK1 := k1s[startRow]
				var runCount int64 = 1
				for r := startRow + 1; r < batch.Rows; r++ {
					if r&4095 == 0 {
						if err := ctx.Err(); err != nil {
							return err
						}
					}
					k0 := k0s[r]
					k1 := k1s[r]
					if k0 == prevK0 && k1 == prevK1 {
						runCount++
						continue
					}
					if err := emitPairRun(prevK0, prevK1, runCount); err != nil {
						return err
					}
					prevK0 = k0
					prevK1 = k1
					runCount = 1
				}
				if err := emitPairRun(prevK0, prevK1, runCount); err != nil {
					return err
				}
			}
			return nil
		}
		if allDense && plan.valInputCount == 1 {
			v0Slot := -1
			v0Float := false
			for _, inp := range plan.aggInputs {
				if inp.needVal {
					v0Slot = inp.colSlot
					v0Float = inp.isFloat
					break
				}
			}
			if v0Slot >= 0 {
				k0s := c0.Int64s
				k1s := c1.Int64s
				bufs := w.bufs
				counts := w.counts
				if !v0Float {
					v0s := batch.Columns[v0Slot].Int64s
					if filtered {
						for i, r := range matched {
							if i&4095 == 0 {
								if err := ctx.Err(); err != nil {
									return err
								}
							}
							k0 := k0s[r]
							k1 := k1s[r]
							h := radixHashInt64Pair0(k0, k1)
							partIdx := int(h >> shift)
							if partIdx >= partLimit {
								continue
							}
							b := bufs[partIdx]
							n := len(b)
							if n+32 <= cap(b) {
								b = b[:n+32]
							} else {
								var err error
								b, n, err = w.reserveBufSlow(partIdx, 32, store)
								if err != nil {
									return err
								}
							}
							writeRadixRec4U64(b, n, packRadixHdr(h, 0), uint64(k0), uint64(k1), uint64(v0s[r]))
							bufs[partIdx] = b
							counts[partIdx]++
						}
					} else {
						if batch.Rows > startRow {
							_ = k0s[batch.Rows-1]
							_ = k1s[batch.Rows-1]
							_ = v0s[batch.Rows-1]
						}
						for r := startRow; r < batch.Rows; r++ {
							if r&4095 == 0 {
								if err := ctx.Err(); err != nil {
									return err
								}
							}
							k0 := k0s[r]
							k1 := k1s[r]
							h := radixHashInt64Pair0(k0, k1)
							partIdx := int(h >> shift)
							if partIdx >= partLimit {
								continue
							}
							b := bufs[partIdx]
							n := len(b)
							if n+32 <= cap(b) {
								b = b[:n+32]
							} else {
								var err error
								b, n, err = w.reserveBufSlow(partIdx, 32, store)
								if err != nil {
									return err
								}
							}
							writeRadixRec4U64(b, n, packRadixHdr(h, 0), uint64(k0), uint64(k1), uint64(v0s[r]))
							bufs[partIdx] = b
							counts[partIdx]++
						}
					}
				} else {
					v0s := batch.Columns[v0Slot].Float64s
					if filtered {
						for i, r := range matched {
							if i&4095 == 0 {
								if err := ctx.Err(); err != nil {
									return err
								}
							}
							k0 := k0s[r]
							k1 := k1s[r]
							h := radixHashInt64Pair0(k0, k1)
							partIdx := int(h >> shift)
							if partIdx >= partLimit {
								continue
							}
							b := bufs[partIdx]
							n := len(b)
							if n+32 <= cap(b) {
								b = b[:n+32]
							} else {
								var err error
								b, n, err = w.reserveBufSlow(partIdx, 32, store)
								if err != nil {
									return err
								}
							}
							writeRadixRec4U64(b, n, packRadixHdr(h, 0), uint64(k0), uint64(k1), math.Float64bits(v0s[r]))
							bufs[partIdx] = b
							counts[partIdx]++
						}
					} else {
						if batch.Rows > startRow {
							_ = k0s[batch.Rows-1]
							_ = k1s[batch.Rows-1]
							_ = v0s[batch.Rows-1]
						}
						for r := startRow; r < batch.Rows; r++ {
							if r&4095 == 0 {
								if err := ctx.Err(); err != nil {
									return err
								}
							}
							k0 := k0s[r]
							k1 := k1s[r]
							h := radixHashInt64Pair0(k0, k1)
							partIdx := int(h >> shift)
							if partIdx >= partLimit {
								continue
							}
							b := bufs[partIdx]
							n := len(b)
							if n+32 <= cap(b) {
								b = b[:n+32]
							} else {
								var err error
								b, n, err = w.reserveBufSlow(partIdx, 32, store)
								if err != nil {
									return err
								}
							}
							writeRadixRec4U64(b, n, packRadixHdr(h, 0), uint64(k0), uint64(k1), math.Float64bits(v0s[r]))
							bufs[partIdx] = b
							counts[partIdx]++
						}
					}
				}
				return nil
			}
		}
		if allDense && plan.valInputCount == 2 {
			v0Slot, v1Slot := -1, -1
			for _, inp := range plan.aggInputs {
				if !inp.needVal {
					continue
				}
				if inp.isFloat {
					v0Slot, v1Slot = -1, -1
					break
				}
				switch inp.valPos {
				case 0:
					v0Slot = inp.colSlot
				case 1:
					v1Slot = inp.colSlot
				}
			}
			if v0Slot >= 0 && v1Slot >= 0 {
				k0s := c0.Int64s
				k1s := c1.Int64s
				v0s := batch.Columns[v0Slot].Int64s
				v1s := batch.Columns[v1Slot].Int64s
				bufs := w.bufs
				counts := w.counts
				useRLE5U64 := radixNativeLE &&
					plan.aggFastKind == radixAggFastCountStar2IntSumAvg &&
					plan.fastValPos[1] == 0 && plan.fastValPos[2] == 1 &&
					plan.preAggFixedBytes == 80 && plan.preAggBit != 0
				if filtered {
					if useRLE5U64 && len(matched) > 0 {
						if preparedLUTs != nil && preparedLUTs.deferRawI64Sync {
							if preparedLUTs.pair5VarCursors == nil {
								preparedLUTs.syncOpenScatterCursors(w)
								preparedLUTs.pair5VarCursors = w.initVarCursors(partLimit)
							}
							return w.scatterDenseInt64Pair5U64RLEFilteredWithCursors(ctx, k0s, k1s, v0s, v1s, matched, shift, partLimit, byte(plan.preAggBit), store, preparedLUTs.pair5VarCursors)
						}
						return w.scatterDenseInt64Pair5U64RLEFiltered(ctx, k0s, k1s, v0s, v1s, matched, shift, partLimit, byte(plan.preAggBit), store)
					}
					if radixNativeLE && len(matched) > 0 {
						if preparedLUTs != nil && preparedLUTs.deferRawI64Sync {
							if preparedLUTs.pair5Cursors == nil {
								preparedLUTs.syncOpenScatterCursors(w)
								preparedLUTs.pair5Cursors = w.initRec5Cursors(partLimit)
							}
							return w.scatterDenseInt64Pair5U64FilteredWithCursors(ctx, k0s, k1s, v0s, v1s, matched, shift, partLimit, store, preparedLUTs.pair5Cursors)
						}
						return w.scatterDenseInt64Pair5U64Filtered(ctx, k0s, k1s, v0s, v1s, matched, shift, partLimit, store)
					}
					for blk := 0; blk < len(matched); blk += 4096 {
						if err := ctx.Err(); err != nil {
							return err
						}
						blkEnd := min(blk+4096, len(matched))
						for _, r := range matched[blk:blkEnd] {
							k0 := k0s[r]
							k1 := k1s[r]
							h := radixHashInt64Pair0(k0, k1)
							partIdx := int(h >> shift)
							if partIdx >= partLimit {
								continue
							}
							b := bufs[partIdx]
							n := len(b)
							if n+40 <= cap(b) {
								b = b[:n+40]
							} else {
								var err error
								b, n, err = w.reserveBufSlow(partIdx, 40, store)
								if err != nil {
									return err
								}
							}
							writeRadixRec5U64(b, n, h&radixHashPayloadMask, uint64(k0), uint64(k1), uint64(v0s[r]), uint64(v1s[r]))
							bufs[partIdx] = b
							counts[partIdx]++
						}
					}
				} else {
					if batch.Rows > startRow {
						_ = k0s[batch.Rows-1]
						_ = k1s[batch.Rows-1]
						_ = v0s[batch.Rows-1]
						_ = v1s[batch.Rows-1]
					}
					if useRLE5U64 && batch.Rows > startRow {
						return w.scatterDenseInt64Pair5U64RLE(ctx, k0s, k1s, v0s, v1s, startRow, batch.Rows, shift, partLimit, byte(plan.preAggBit), store)
					}
					if radixNativeLE && batch.Rows > startRow {
						return w.scatterDenseInt64Pair5U64(ctx, k0s, k1s, v0s, v1s, startRow, batch.Rows, shift, partLimit, store)
					}
					for blk := startRow; blk < batch.Rows; blk += 4096 {
						if err := ctx.Err(); err != nil {
							return err
						}
						blkEnd := min(blk+4096, batch.Rows)
						for r := blk; r < blkEnd; r++ {
							k0 := k0s[r]
							k1 := k1s[r]
							h := radixHashInt64Pair0(k0, k1)
							partIdx := int(h >> shift)
							if partIdx >= partLimit {
								continue
							}
							b := bufs[partIdx]
							n := len(b)
							if n+40 <= cap(b) {
								b = b[:n+40]
							} else {
								var err error
								b, n, err = w.reserveBufSlow(partIdx, 40, store)
								if err != nil {
									return err
								}
							}
							writeRadixRec5U64(b, n, h&radixHashPayloadMask, uint64(k0), uint64(k1), uint64(v0s[r]), uint64(v1s[r]))
							bufs[partIdx] = b
							counts[partIdx]++
						}
					}
				}
				return nil
			}
		}
	}

	// Fast dense path for (Int64, DictBytes/FlatDict String) + COUNT(*) (e.g. Q16, Q17).
	if batch.Visible == nil && plan.shape == radixShapeInt64String && plan.countStarOnly && !plan.intKeys[0].isComputed() {
		c0 := &batch.Columns[plan.intKeys[0].colSlot]
		sc := &batch.Columns[plan.strKeySlot]
		if c0.Valid == nil && c0.Missing == nil && sc.Valid == nil && sc.Missing == nil && (sc.DictBytes != nil || len(sc.DictOffsets) > 1) {
			denseHashBudget := perWorkerPreAggBudget
			if denseHashBudget >= 0 {
				used := w.computedLUTRetainedBytes() + w.localPreAgg.retainedCapBytes()
				if used >= denseHashBudget {
					denseHashBudget = 0
				} else {
					denseHashBudget -= used
				}
			}
			return scatterDenseI64Str(ctx, w, store, shift, partLimit, denseHashBudget, byte(plan.preAggBit), c0.Int64s, sc, startRow, batch.Rows, filtered, matched)
		}
	}

	// Fast dense path for (Int64, Int64/LUT-Extract/Int64-Extract, DictBytes/FlatDict String) + COUNT(*) (e.g. Q18).
	if batch.Visible == nil && plan.shape == radixShapeInt64Int64String && plan.countStarOnly &&
		!plan.intKeys[0].isComputed() && (!plan.intKeys[1].isComputed() || hasExtLUT[1] || (plan.intKeys[1].isExtract && !plan.intKeys[1].isStrExtract && plan.intKeys[1].extractTransform == radixExtractIntDirect && isRadixFastInt64ExtractField(plan.intKeys[1].extractField))) {
		c0 := &batch.Columns[plan.intKeys[0].colSlot]
		c1 := &batch.Columns[plan.intKeys[1].colSlot]
		sc := &batch.Columns[plan.strKeySlot]
		if c0.Valid == nil && c0.Missing == nil && c1.Valid == nil && c1.Missing == nil &&
			sc.Valid == nil && sc.Missing == nil && (sc.DictBytes != nil || len(sc.DictOffsets) > 1) {
			denseHashBudget := perWorkerPreAggBudget
			if denseHashBudget >= 0 {
				used := w.computedLUTRetainedBytes() + w.localPreAgg.retainedCapBytes()
				if used >= denseHashBudget {
					denseHashBudget = 0
				} else {
					denseHashBudget -= used
				}
			}
			k1IsLUT := hasExtLUT[1]
			var k1IntExtField extractFieldKind
			if !k1IsLUT && plan.intKeys[1].isExtract && !plan.intKeys[1].isStrExtract {
				k1IntExtField = plan.intKeys[1].extractField
			}
			return scatterDenseI64I64Str(ctx, w, store, shift, partLimit, denseHashBudget, c0.Int64s, c1, k1IsLUT, k1IntExtField, sc, startRow, batch.Rows, filtered, matched)
		}
	}

	// General hoisted typed row emitter covering all 5 shapes, filters, NULLs,
	// extracts, all aggregates, and non-dict string fallbacks (de-closured).
	var hk0, hk1 radixHoistedIntKey
	var hStr radixHoistedStrKey
	if plan.numIntKeys >= 1 {
		hk0 = hoistRadixIntKey(&batch.Columns[plan.intKeys[0].colSlot], plan.intKeys[0], hasExtLUT[0], w.extractVals[0], w.extractNull[0])
	}
	if plan.numIntKeys == 2 {
		hk1 = hoistRadixIntKey(&batch.Columns[plan.intKeys[1].colSlot], plan.intKeys[1], hasExtLUT[1], w.extractVals[1], w.extractNull[1])
	}
	if plan.hasStrKey {
		hStr = hoistRadixStrKey(&batch.Columns[plan.strKeySlot])
	}

	var hAggStack [8]radixHoistedAggInput
	var hAggs []radixHoistedAggInput
	if len(plan.aggInputs) <= len(hAggStack) {
		hAggs = hAggStack[:len(plan.aggInputs)]
	} else {
		hAggs = make([]radixHoistedAggInput, len(plan.aggInputs))
	}
	anyAggNull := hoistRadixAggInputs(batch, plan, hAggs)

	var singleRowStateStack [8]radixAggState
	var singleRowStates []radixAggState
	if plan.dictPreAggStrAggs {
		if len(plan.aggs) <= len(singleRowStateStack) {
			singleRowStates = singleRowStateStack[:len(plan.aggs)]
		} else {
			singleRowStates = make([]radixAggState, len(plan.aggs))
		}
	}

	packHdr := plan.packHashMask
	keyOff := plan.keyOffset
	sem := cp.opts.NullSemantics
	bufs := w.bufs
	counts := w.counts
	vis := batch.Visible
	iterStart := startRow
	iterEnd := batch.Rows
	if filtered {
		iterStart = 0
		iterEnd = len(matched)
	}

	for iter := iterStart; iter < iterEnd; iter++ {
		if iter&1023 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		var r int
		if filtered {
			r = matched[iter]
		} else {
			if vis != nil && !vis[iter] {
				continue
			}
			r = iter
		}

		var mask uint64
		var k0, k1 int64
		var sb []byte
		var ss string
		var useStr bool

		if plan.numIntKeys >= 1 {
			v, isNull := hk0.read(r)
			if isNull {
				mask |= 1
			} else {
				k0 = v
			}
		}
		if plan.numIntKeys == 2 {
			v, isNull := hk1.read(r)
			if isNull {
				mask |= 2
			} else {
				k1 = v
			}
		}
		if hk0.fallback || hk1.fallback {
			return errRadixFallback
		}
		var strHash uint64
		var hasStrHash bool
		if plan.hasStrKey {
			var isNull bool
			sb, ss, useStr, strHash, hasStrHash, isNull = hStr.read(r)
			if isNull {
				mask |= 1 << uint(plan.numIntKeys)
			}
		}

		var h uint64
		switch plan.shape {
		case radixShapeInt64:
			h = radixHashInt64(k0, mask&1 != 0, 0)
		case radixShapeInt64Pair:
			h = radixHashInt64Pair(k0, k1, uint8(mask&3), 0)
		case radixShapeString:
			if mask&1 != 0 {
				h = radixHashString(nil, true, 0)
			} else if hasStrHash {
				h = strHash
			} else if useStr {
				h = xxh3.HashString(ss)
			} else {
				h = radixHashString(sb, false, 0)
			}
		case radixShapeInt64String:
			if mask&2 != 0 {
				h = radixCombineInt64StrHash(k0, 0, uint8(mask&3), 0)
			} else if hasStrHash {
				h = radixCombineInt64StrHash(k0, strHash, uint8(mask&3), 0)
			} else if useStr {
				h = radixCombineInt64StrHash(k0, radixHashStrString(ss), uint8(mask&3), 0)
			} else {
				h = radixHashInt64String(k0, sb, uint8(mask&3), 0)
			}
		case radixShapeInt64Int64String:
			if mask&4 != 0 {
				h = radixCombineInt64Int64StrHash(k0, k1, 0, uint8(mask&7), 0)
			} else if hasStrHash {
				h = radixCombineInt64Int64StrHash(k0, k1, strHash, uint8(mask&7), 0)
			} else if useStr {
				h = radixCombineInt64Int64StrHash(k0, k1, radixHashStrString(ss), uint8(mask&7), 0)
			} else {
				h = radixHashInt64Int64String(k0, k1, sb, uint8(mask&7), 0)
			}
		}

		partIdx := int(h >> shift)
		if partIdx >= partLimit {
			continue
		}

		if plan.dictPreAggStrAggs {
			clear(singleRowStates)
			accumulateRowIntoAggStates(singleRowStates, plan.aggs, hAggs, r, sem)
			strLen := 0
			if mask&1 == 0 {
				if useStr {
					strLen = len(ss)
				} else {
					strLen = len(sb)
				}
			}
			need := plan.fixedBytes + strLen
			b := bufs[partIdx]
			n := len(b)
			if n+need <= cap(b) {
				b = b[:n+need]
			} else {
				var err error
				b, n, err = w.reserveBufSlow(partIdx, need, store)
				if err != nil {
					return err
				}
			}
			writePreAggStrStates(b[n:], byte(mask&1), h, plan.aggs, singleRowStates, sb, ss, useStr)
			bufs[partIdx] = b
			counts[partIdx]++
			if w.hasOversizePart(partIdx) {
				if err := w.flushPart(partIdx, store); err != nil {
					return err
				}
			}
			continue
		}
		if plan.dictPreAggStrNoAgg {
			strLen := 0
			if mask&1 == 0 {
				if useStr {
					strLen = len(ss)
				} else {
					strLen = len(sb)
				}
			}
			need := 12 + strLen
			b := bufs[partIdx]
			n := len(b)
			if n+need <= cap(b) {
				b = b[:n+need]
			} else {
				var err error
				b, n, err = w.reserveBufSlow(partIdx, need, store)
				if err != nil {
					return err
				}
			}
			binary.LittleEndian.PutUint64(b[n:], packRadixHdr(h, byte(mask&1)))
			binary.LittleEndian.PutUint32(b[n+8:], uint32(strLen))
			if strLen > 0 {
				if useStr {
					copyShortString(b[n+12:], ss)
				} else {
					copyShortBytes(b[n+12:], sb)
				}
			}
			bufs[partIdx] = b
			counts[partIdx]++
			if w.hasOversizePart(partIdx) {
				if err := w.flushPart(partIdx, store); err != nil {
					return err
				}
			}
			continue
		}

		if anyAggNull {
			for j := range hAggs {
				hi := &hAggs[j]
				if hi.hasNull && ((hi.missing != nil && hi.missing[r]) || (hi.valid != nil && !hi.valid[r])) {
					mask |= hi.nullBit
				}
			}
		}

		strLen := 0
		strIsNull := plan.hasStrKey && (mask>>uint(plan.numIntKeys))&1 != 0
		if plan.hasStrKey && !strIsNull {
			if useStr {
				strLen = len(ss)
			} else {
				strLen = len(sb)
			}
		}
		need := plan.fixedBytes + strLen
		b := bufs[partIdx]
		n := len(b)
		if n+need <= cap(b) {
			b = b[:n+need]
		} else {
			var err error
			b, n, err = w.reserveBufSlow(partIdx, need, store)
			if err != nil {
				return err
			}
		}
		off := n
		writeRadixRecordHeader(b[off:], packHdr, mask, h)
		off += keyOff
		if plan.numIntKeys >= 1 {
			binary.LittleEndian.PutUint64(b[off:], uint64(k0))
			off += 8
		}
		if plan.numIntKeys == 2 {
			binary.LittleEndian.PutUint64(b[off:], uint64(k1))
			off += 8
		}
		if plan.dictPreAggStr {
			binary.LittleEndian.PutUint64(b[off:], 1)
			off += 8
		}
		for j := range hAggs {
			hi := &hAggs[j]
			if !hi.needVal {
				continue
			}
			if mask&hi.nullBit != 0 {
				binary.LittleEndian.PutUint64(b[off:], 0)
			} else if hi.isFloat {
				binary.LittleEndian.PutUint64(b[off:], math.Float64bits(hi.float64s[r]))
			} else {
				binary.LittleEndian.PutUint64(b[off:], uint64(hi.int64s[r]))
			}
			off += 8
		}
		if plan.hasStrKey {
			binary.LittleEndian.PutUint32(b[off:], uint32(strLen))
			off += 4
			if strLen > 0 {
				if useStr {
					copyShortString(b[off:], ss)
				} else {
					copyShortBytes(b[off:], sb)
				}
			}
		}
		bufs[partIdx] = b
		counts[partIdx]++
		if w.hasOversizePart(partIdx) {
			if err := w.flushPart(partIdx, store); err != nil {
				return err
			}
		}
	}
	return nil
}

// scatterDenseI64Str scatters dense non-null (Int64, DictBytes/FlatDict String) + COUNT(*)
// rows into w.bufs without closure indirection or per-row dict-kind branching.
func scatterDenseI64Str(
	ctx context.Context,
	w *radixPhase1Worker,
	store *radixSpillStore,
	shift uint,
	partLimit int,
	budget int64,
	preFlag byte,
	k0s []int64,
	sc *collections.ProjectedColumnSlice,
	startRow int,
	batchRows int,
	filtered bool,
	matched []int,
) error {
	if codesU32 := sc.DictCodesU32; len(codesU32) >= batchRows || (filtered && len(codesU32) > 0) {
		return scatterDenseI64StrCodes(ctx, w, store, shift, partLimit, budget, preFlag, k0s, codesU32, sc, startRow, batchRows, filtered, matched)
	}
	return scatterDenseI64StrCodes(ctx, w, store, shift, partLimit, budget, preFlag, k0s, sc.DictCodes, sc, startRow, batchRows, filtered, matched)
}

func scatterDenseI64StrCodes[C ~int64 | ~uint32](
	ctx context.Context,
	w *radixPhase1Worker,
	store *radixSpillStore,
	shift uint,
	partLimit int,
	budget int64,
	preFlag byte,
	k0s []int64,
	codes []C,
	sc *collections.ProjectedColumnSlice,
	startRow int,
	batchRows int,
	filtered bool,
	matched []int,
) error {
	iterStart := startRow
	iterEnd := batchRows
	if filtered {
		iterStart = 0
		iterEnd = len(matched)
	}
	if iterStart >= iterEnd {
		return nil
	}
	dictBytes := sc.DictBytes
	dictArena := sc.DictArena
	dictOffsets := sc.DictOffsets
	useFlat := dictBytes == nil
	var uDict uint32
	if useFlat {
		uDict = uint32(len(dictOffsets) - 1)
	} else {
		uDict = uint32(len(dictBytes))
	}
	checkLimit := partLimit < (1 << (64 - shift))
	preHashes := sc.DictHashes
	hasPreHashes := len(preHashes) >= int(uDict)
	var (
		dHashes     []uint64
		dGen        []uint32
		dCurGen     uint32
		useDictHash bool
	)
	if hasPreHashes {
		preHashes = preHashes[:uDict]
	} else if !filtered || len(matched) >= 64 || int(uDict) <= len(matched)*4 {
		dHashes, dGen, dCurGen, useDictHash = w.prepareDictHashes(int(uDict), budget)
	}
	cursors := w.initVarCursors(partLimit)
	cursorBase := unsafe.Pointer(unsafe.SliceData(cursors))
	if flatDictLen := len(dictOffsets) - 1; flatDictLen > 0 {
		if refID, ok := w.tryRegisterImmutableDict(sc, flatDictLen); ok {
			uFlat := uint32(flatDictLen)
			refHashes := sc.DictHashes[:uFlat]
			emptyCode, emptyExact := findRadixDictEmptyCode(sc)
			refBase := uint64(refID) << 32
			emitDictRefRun := func(k0 int64, rawCode C, runCnt int64) error {
				uc := uint32(rawCode)
				if uc < uFlat {
					strHash := refHashes[uc]
					h := fmix64(fmix64(uint64(k0)) ^ (strHash*0x9e3779b97f4a7c15 + 0x517cc1b727220a95))
					partIdx := int(h >> shift)
					if checkLimit && partIdx >= partLimit {
						return nil
					}
					refCode := refBase | uint64(uc)
					if uc == emptyCode || (!emptyExact && strHash == radixEmptyStrHash && dictOffsets[uc] == dictOffsets[uc+1]) {
						refCode = radixDictRefEmptyPacked
					}
					c := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
					off := c.off
					if runCnt == 1 || preFlag == 0 {
						if uint64(24) > uint64(c.cap-off) {
							if err := w.refillVarCursor(partIdx, c, 24, store); err != nil {
								return err
							}
							off = c.off
						}
						writeRadixRec3U64Ptr(unsafe.Add(c.base, uintptr(off)), packRadixHdr(h, radixDictRefFlag), uint64(k0), refCode)
						c.off = off + 24
						c.count++
						return nil
					}
					if uint64(32) > uint64(c.cap-off) {
						if err := w.refillVarCursor(partIdx, c, 32, store); err != nil {
							return err
						}
						off = c.off
					}
					writeRadixRec4U64Ptr(unsafe.Add(c.base, uintptr(off)), packRadixHdr(h, preFlag|radixDictRefFlag), uint64(k0), uint64(runCnt), refCode)
					c.off = off + 32
					c.count++
					return nil
				}
				h := radixHashInt64String(k0, nil, 2, 0)
				partIdx := int(h >> shift)
				if checkLimit && partIdx >= partLimit {
					return nil
				}
				c := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
				off := c.off
				if runCnt == 1 || preFlag == 0 {
					if uint64(20) > uint64(c.cap-off) {
						if err := w.refillVarCursor(partIdx, c, 20, store); err != nil {
							return err
						}
						off = c.off
					}
					writeRadixVarHdr20(unsafe.Add(c.base, uintptr(off)), packRadixHdr(h, 2), uint64(k0), 0)
					c.off = off + 20
					c.count++
					return nil
				}
				if uint64(28) > uint64(c.cap-off) {
					if err := w.refillVarCursor(partIdx, c, 28, store); err != nil {
						return err
					}
					off = c.off
				}
				writeRadixVarHdr28(unsafe.Add(c.base, uintptr(off)), packRadixHdr(h, 2|preFlag), uint64(k0), uint64(runCnt), 0)
				c.off = off + 28
				c.count++
				return nil
			}
			if !filtered {
				_ = k0s[batchRows-1]
				_ = codes[batchRows-1]
				numParts := 1 << (64 - shift)
				const (
					l1SuperBuckets   = 32
					l1SuperBucketCap = 120
					totalStage       = l1SuperBuckets * l1SuperBucketCap
				)
				if !checkLimit && numParts >= 256 && (numParts&(numParts-1)) == 0 && (batchRows-startRow) >= 512 {
					subShift := (64 - shift) - 5
					if stage4, stagePart, ok := w.tryAcquireL1Rec4WithParts(totalStage, store); ok {
						var stageLen [l1SuperBuckets]uint16
						flushSuper4 := func(sb int) error {
							cnt := int(stageLen[sb])
							if cnt == 0 {
								return nil
							}
							stageLen[sb] = 0
							baseOff := sb * l1SuperBucketCap
							recs := stage4[baseOff : baseOff+cnt]
							parts := stagePart[baseOff : baseOff+cnt]
							for j := range recs {
								partIdx := int(parts[j])
								c := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
								off := c.off
								r := recs[j]
								if preFlag == 0 || (r.w0>>56)&uint64(preFlag) == 0 {
									if uint64(24) > uint64(c.cap-off) {
										if err := w.refillVarCursor(partIdx, c, 24, store); err != nil {
											return err
										}
										off = c.off
									}
									writeRadixRec3U64Ptr(unsafe.Add(c.base, uintptr(off)), r.w0, r.w1, r.w2)
									c.off = off + 24
								} else {
									if uint64(32) > uint64(c.cap-off) {
										if err := w.refillVarCursor(partIdx, c, 32, store); err != nil {
											return err
										}
										off = c.off
									}
									writeRadixRec4U64Ptr(unsafe.Add(c.base, uintptr(off)), r.w0, r.w1, r.w2, r.w3)
									c.off = off + 32
								}
								c.count++
							}
							return nil
						}
						prevK0 := k0s[startRow]
						prevCode := codes[startRow]
						var runCount int64 = 1
						for blk := startRow + 1; blk < batchRows; blk += 4096 {
							if blk > startRow+1 {
								if err := ctx.Err(); err != nil {
									w.syncVarCursors(cursors)
									return err
								}
							}
							blkEnd := min(blk+4096, batchRows)
							for r := blk; r < blkEnd; r++ {
								k0 := k0s[r]
								code := codes[r]
								if k0 == prevK0 && code == prevCode {
									runCount++
									continue
								}
								uc := uint32(prevCode)
								if uc < uFlat {
									strHash := refHashes[uc]
									h := fmix64(fmix64(uint64(prevK0)) ^ (strHash*0x9e3779b97f4a7c15 + 0x517cc1b727220a95))
									partIdx := int(h >> shift)
									refCode := refBase | uint64(uc)
									if uc == emptyCode || (!emptyExact && strHash == radixEmptyStrHash && dictOffsets[uc] == dictOffsets[uc+1]) {
										refCode = radixDictRefEmptyPacked
									}
									sb := partIdx >> subShift
									n := int(stageLen[sb])
									slot := sb*l1SuperBucketCap + n
									if runCount == 1 || preFlag == 0 {
										stage4[slot] = radixRec4U64{
											w0: packRadixHdr(h, radixDictRefFlag),
											w1: uint64(prevK0),
											w2: refCode,
										}
									} else {
										stage4[slot] = radixRec4U64{
											w0: packRadixHdr(h, preFlag|radixDictRefFlag),
											w1: uint64(prevK0),
											w2: uint64(runCount),
											w3: refCode,
										}
									}
									stagePart[slot] = uint16(partIdx)
									n++
									stageLen[sb] = uint16(n)
									if n == l1SuperBucketCap {
										if err := flushSuper4(sb); err != nil {
											w.syncVarCursors(cursors)
											return err
										}
									}
								} else {
									if err := emitDictRefRun(prevK0, prevCode, runCount); err != nil {
										w.syncVarCursors(cursors)
										return err
									}
								}
								prevK0 = k0
								prevCode = code
								runCount = 1
							}
						}
						if err := emitDictRefRun(prevK0, prevCode, runCount); err != nil {
							w.syncVarCursors(cursors)
							return err
						}
						for sb := 0; sb < l1SuperBuckets; sb++ {
							if err := flushSuper4(sb); err != nil {
								w.syncVarCursors(cursors)
								return err
							}
						}
						w.syncVarCursors(cursors)
						return nil
					}
				}
				prevK0 := k0s[startRow]
				prevCode := codes[startRow]
				var runCount int64 = 1
				for blk := startRow + 1; blk < batchRows; blk += 4096 {
					if blk > startRow+1 {
						if err := ctx.Err(); err != nil {
							w.syncVarCursors(cursors)
							return err
						}
					}
					blkEnd := min(blk+4096, batchRows)
					for r := blk; r < blkEnd; r++ {
						k0 := k0s[r]
						code := codes[r]
						if k0 == prevK0 && code == prevCode {
							runCount++
							continue
						}
						uc := uint32(prevCode)
						if uc < uFlat {
							strHash := refHashes[uc]
							h := fmix64(fmix64(uint64(prevK0)) ^ (strHash*0x9e3779b97f4a7c15 + 0x517cc1b727220a95))
							partIdx := int(h >> shift)
							if !checkLimit || partIdx < partLimit {
								refCode := refBase | uint64(uc)
								if uc == emptyCode || (!emptyExact && strHash == radixEmptyStrHash && dictOffsets[uc] == dictOffsets[uc+1]) {
									refCode = radixDictRefEmptyPacked
								}
								c := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
								off := c.off
								if runCount == 1 || preFlag == 0 {
									if uint64(24) > uint64(c.cap-off) {
										if err := w.refillVarCursor(partIdx, c, 24, store); err != nil {
											w.syncVarCursors(cursors)
											return err
										}
										off = c.off
									}
									writeRadixRec3U64Ptr(unsafe.Add(c.base, uintptr(off)), packRadixHdr(h, radixDictRefFlag), uint64(prevK0), refCode)
									c.off = off + 24
									c.count++
								} else {
									if uint64(32) > uint64(c.cap-off) {
										if err := w.refillVarCursor(partIdx, c, 32, store); err != nil {
											w.syncVarCursors(cursors)
											return err
										}
										off = c.off
									}
									writeRadixRec4U64Ptr(unsafe.Add(c.base, uintptr(off)), packRadixHdr(h, preFlag|radixDictRefFlag), uint64(prevK0), uint64(runCount), refCode)
									c.off = off + 32
									c.count++
								}
							}
						} else {
							if err := emitDictRefRun(prevK0, prevCode, runCount); err != nil {
								w.syncVarCursors(cursors)
								return err
							}
						}
						prevK0 = k0
						prevCode = code
						runCount = 1
					}
				}
				if err := emitDictRefRun(prevK0, prevCode, runCount); err != nil {
					w.syncVarCursors(cursors)
					return err
				}
				w.syncVarCursors(cursors)
				return nil
			}
			r0 := matched[0]
			prevK0 := k0s[r0]
			prevCode := codes[r0]
			var runCount int64 = 1
			for blk := 1; blk < len(matched); blk += 4096 {
				if blk > 1 {
					if err := ctx.Err(); err != nil {
						w.syncVarCursors(cursors)
						return err
					}
				}
				blkEnd := min(blk+4096, len(matched))
				for iter := blk; iter < blkEnd; iter++ {
					r := matched[iter]
					k0 := k0s[r]
					code := codes[r]
					if k0 == prevK0 && code == prevCode {
						runCount++
						continue
					}
					if err := emitDictRefRun(prevK0, prevCode, runCount); err != nil {
						w.syncVarCursors(cursors)
						return err
					}
					prevK0 = k0
					prevCode = code
					runCount = 1
				}
			}
			if err := emitDictRefRun(prevK0, prevCode, runCount); err != nil {
				w.syncVarCursors(cursors)
				return err
			}
			w.syncVarCursors(cursors)
			return nil
		}
	}
	var dictArenaBase unsafe.Pointer
	if useFlat && len(dictArena) > 0 {
		dictArenaBase = unsafe.Pointer(unsafe.SliceData(dictArena))
	}

	if useFlat {
		emitFlatRun := func(k0 int64, rawCode C, runCnt int64) error {
			uc := uint32(rawCode)
			if uc < uDict {
				sStart := dictOffsets[uc]
				sEnd := dictOffsets[uc+1]
				strLen := int(sEnd - sStart)
				var strHash uint64
				if hasPreHashes {
					strHash = preHashes[uc]
				} else if strLen == 0 {
					strHash = radixEmptyStrHash
				} else if useDictHash {
					if dGen[uc] == dCurGen {
						strHash = dHashes[uc]
					} else {
						strHash = xxh3.Hash(dictArena[sStart:sEnd])
						dHashes[uc] = strHash
						dGen[uc] = dCurGen
					}
				} else {
					strHash = xxh3.Hash(dictArena[sStart:sEnd])
				}
				h := fmix64(fmix64(uint64(k0)) ^ (strHash*0x9e3779b97f4a7c15 + 0x517cc1b727220a95))
				partIdx := int(h >> shift)
				if checkLimit && partIdx >= partLimit {
					return nil
				}
				c := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
				off := c.off
				if runCnt == 1 || preFlag == 0 {
					need := 20 + strLen
					if uint64(need) > uint64(c.cap-off) {
						if err := w.refillVarCursor(partIdx, c, need, store); err != nil {
							return err
						}
						off = c.off
					}
					p := unsafe.Add(c.base, uintptr(off))
					writeRadixVarHdr20(p, packRadixHdr(h, 0), uint64(k0), uint32(strLen))
					if strLen > 0 {
						copyShortPtr(unsafe.Add(p, 20), unsafe.Add(dictArenaBase, uintptr(sStart)), strLen)
					}
					c.off = off + uint32(need)
					c.count++
					if w.hasOversizePart(partIdx) {
						if err := w.flushOversizeVarCursor(partIdx, c, store); err != nil {
							return err
						}
					}
					return nil
				}
				need := 28 + strLen
				if uint64(need) > uint64(c.cap-off) {
					if err := w.refillVarCursor(partIdx, c, need, store); err != nil {
						return err
					}
					off = c.off
				}
				p := unsafe.Add(c.base, uintptr(off))
				writeRadixVarHdr28(p, packRadixHdr(h, preFlag), uint64(k0), uint64(runCnt), uint32(strLen))
				if strLen > 0 {
					copyShortPtr(unsafe.Add(p, 28), unsafe.Add(dictArenaBase, uintptr(sStart)), strLen)
				}
				c.off = off + uint32(need)
				c.count++
				if w.hasOversizePart(partIdx) {
					if err := w.flushOversizeVarCursor(partIdx, c, store); err != nil {
						return err
					}
				}
				return nil
			}
			h := radixHashInt64String(k0, nil, 2, 0)
			partIdx := int(h >> shift)
			if checkLimit && partIdx >= partLimit {
				return nil
			}
			c := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
			off := c.off
			if runCnt == 1 || preFlag == 0 {
				if uint64(20) > uint64(c.cap-off) {
					if err := w.refillVarCursor(partIdx, c, 20, store); err != nil {
						return err
					}
					off = c.off
				}
				writeRadixVarHdr20(unsafe.Add(c.base, uintptr(off)), packRadixHdr(h, 2), uint64(k0), 0)
				c.off = off + 20
				c.count++
				return nil
			}
			if uint64(28) > uint64(c.cap-off) {
				if err := w.refillVarCursor(partIdx, c, 28, store); err != nil {
					return err
				}
				off = c.off
			}
			writeRadixVarHdr28(unsafe.Add(c.base, uintptr(off)), packRadixHdr(h, 2|preFlag), uint64(k0), uint64(runCnt), 0)
			c.off = off + 28
			c.count++
			return nil
		}

		if !filtered {
			_ = k0s[batchRows-1]
			_ = codes[batchRows-1]
			prevK0 := k0s[startRow]
			prevCode := codes[startRow]
			var runCount int64 = 1
			for blk := startRow + 1; blk < batchRows; blk += 4096 {
				if blk > startRow+1 {
					if err := ctx.Err(); err != nil {
						w.syncVarCursors(cursors)
						return err
					}
				}
				blkEnd := min(blk+4096, batchRows)
				for r := blk; r < blkEnd; r++ {
					k0 := k0s[r]
					code := codes[r]
					if k0 == prevK0 && code == prevCode {
						runCount++
						continue
					}
					if err := emitFlatRun(prevK0, prevCode, runCount); err != nil {
						w.syncVarCursors(cursors)
						return err
					}
					prevK0 = k0
					prevCode = code
					runCount = 1
				}
			}
			if err := emitFlatRun(prevK0, prevCode, runCount); err != nil {
				w.syncVarCursors(cursors)
				return err
			}
			w.syncVarCursors(cursors)
			return nil
		}

		r0 := matched[0]
		prevK0 := k0s[r0]
		prevCode := codes[r0]
		var runCount int64 = 1
		for blk := 1; blk < len(matched); blk += 4096 {
			if blk > 1 {
				if err := ctx.Err(); err != nil {
					w.syncVarCursors(cursors)
					return err
				}
			}
			blkEnd := min(blk+4096, len(matched))
			for iter := blk; iter < blkEnd; iter++ {
				r := matched[iter]
				k0 := k0s[r]
				code := codes[r]
				if k0 == prevK0 && code == prevCode {
					runCount++
					continue
				}
				if err := emitFlatRun(prevK0, prevCode, runCount); err != nil {
					w.syncVarCursors(cursors)
					return err
				}
				prevK0 = k0
				prevCode = code
				runCount = 1
			}
		}
		if err := emitFlatRun(prevK0, prevCode, runCount); err != nil {
			w.syncVarCursors(cursors)
			return err
		}
		w.syncVarCursors(cursors)
		return nil
	}

	emitBytesRun := func(k0 int64, rawCode C, runCnt int64) error {
		uc := uint32(rawCode)
		if uc < uDict {
			sb := dictBytes[uc]
			strLen := len(sb)
			var strHash uint64
			if hasPreHashes {
				strHash = preHashes[uc]
			} else if strLen == 0 {
				strHash = radixEmptyStrHash
			} else if useDictHash {
				if dGen[uc] == dCurGen {
					strHash = dHashes[uc]
				} else {
					strHash = xxh3.Hash(sb)
					dHashes[uc] = strHash
					dGen[uc] = dCurGen
				}
			} else {
				strHash = xxh3.Hash(sb)
			}
			h := fmix64(fmix64(uint64(k0)) ^ (strHash*0x9e3779b97f4a7c15 + 0x517cc1b727220a95))
			partIdx := int(h >> shift)
			if checkLimit && partIdx >= partLimit {
				return nil
			}
			c := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
			off := c.off
			if runCnt == 1 || preFlag == 0 {
				need := 20 + strLen
				if uint64(need) > uint64(c.cap-off) {
					if err := w.refillVarCursor(partIdx, c, need, store); err != nil {
						return err
					}
					off = c.off
				}
				p := unsafe.Add(c.base, uintptr(off))
				writeRadixVarHdr20(p, packRadixHdr(h, 0), uint64(k0), uint32(strLen))
				if strLen > 0 {
					copyShortPtr(unsafe.Add(p, 20), unsafe.Pointer(unsafe.SliceData(sb)), strLen)
				}
				c.off = off + uint32(need)
				c.count++
				if w.hasOversizePart(partIdx) {
					if err := w.flushOversizeVarCursor(partIdx, c, store); err != nil {
						return err
					}
				}
				return nil
			}
			need := 28 + strLen
			if uint64(need) > uint64(c.cap-off) {
				if err := w.refillVarCursor(partIdx, c, need, store); err != nil {
					return err
				}
				off = c.off
			}
			p := unsafe.Add(c.base, uintptr(off))
			writeRadixVarHdr28(p, packRadixHdr(h, preFlag), uint64(k0), uint64(runCnt), uint32(strLen))
			if strLen > 0 {
				copyShortPtr(unsafe.Add(p, 28), unsafe.Pointer(unsafe.SliceData(sb)), strLen)
			}
			c.off = off + uint32(need)
			c.count++
			if w.hasOversizePart(partIdx) {
				if err := w.flushOversizeVarCursor(partIdx, c, store); err != nil {
					return err
				}
			}
			return nil
		}
		h := radixHashInt64String(k0, nil, 2, 0)
		partIdx := int(h >> shift)
		if checkLimit && partIdx >= partLimit {
			return nil
		}
		c := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
		off := c.off
		if runCnt == 1 || preFlag == 0 {
			if uint64(20) > uint64(c.cap-off) {
				if err := w.refillVarCursor(partIdx, c, 20, store); err != nil {
					return err
				}
				off = c.off
			}
			writeRadixVarHdr20(unsafe.Add(c.base, uintptr(off)), packRadixHdr(h, 2), uint64(k0), 0)
			c.off = off + 20
			c.count++
			return nil
		}
		if uint64(28) > uint64(c.cap-off) {
			if err := w.refillVarCursor(partIdx, c, 28, store); err != nil {
				return err
			}
			off = c.off
		}
		writeRadixVarHdr28(unsafe.Add(c.base, uintptr(off)), packRadixHdr(h, 2|preFlag), uint64(k0), uint64(runCnt), 0)
		c.off = off + 28
		c.count++
		return nil
	}

	r0 := iterStart
	if filtered {
		r0 = matched[0]
	}
	prevK0 := k0s[r0]
	prevCode := codes[r0]
	var runCount int64 = 1
	for blk := iterStart + 1; blk < iterEnd; blk += 4096 {
		if blk > iterStart+1 {
			if err := ctx.Err(); err != nil {
				w.syncVarCursors(cursors)
				return err
			}
		}
		blkEnd := min(blk+4096, iterEnd)
		for iter := blk; iter < blkEnd; iter++ {
			r := iter
			if filtered {
				r = matched[iter]
			}
			k0 := k0s[r]
			code := codes[r]
			if k0 == prevK0 && code == prevCode {
				runCount++
				continue
			}
			if err := emitBytesRun(prevK0, prevCode, runCount); err != nil {
				w.syncVarCursors(cursors)
				return err
			}
			prevK0 = k0
			prevCode = code
			runCount = 1
		}
	}
	if err := emitBytesRun(prevK0, prevCode, runCount); err != nil {
		w.syncVarCursors(cursors)
		return err
	}
	w.syncVarCursors(cursors)
	return nil
}

// scatterDenseI64I64Str scatters dense non-null (Int64, Int64/LUT-Extract,
// DictBytes/FlatDict String) + COUNT(*) rows into w.bufs without closure
// indirection or per-row dict-kind / extract-kind branching.
func scatterDenseI64I64Str(
	ctx context.Context,
	w *radixPhase1Worker,
	store *radixSpillStore,
	shift uint,
	partLimit int,
	budget int64,
	k0s []int64,
	c1 *collections.ProjectedColumnSlice,
	k1IsLUT bool,
	k1IntExtField extractFieldKind,
	sc *collections.ProjectedColumnSlice,
	startRow int,
	batchRows int,
	filtered bool,
	matched []int,
) error {
	k1U32 := k1IsLUT && (len(c1.DictCodesU32) >= batchRows || (filtered && len(c1.DictCodesU32) > 0))
	strU32 := len(sc.DictCodesU32) >= batchRows || (filtered && len(sc.DictCodesU32) > 0)
	switch {
	case k1U32 && strU32:
		return scatterDenseI64I64StrCodes(ctx, w, store, shift, partLimit, budget, k0s, c1, c1.DictCodesU32, k1IsLUT, k1IntExtField, sc, sc.DictCodesU32, startRow, batchRows, filtered, matched)
	case strU32:
		return scatterDenseI64I64StrCodes(ctx, w, store, shift, partLimit, budget, k0s, c1, c1.DictCodes, k1IsLUT, k1IntExtField, sc, sc.DictCodesU32, startRow, batchRows, filtered, matched)
	case k1U32:
		return scatterDenseI64I64StrCodes(ctx, w, store, shift, partLimit, budget, k0s, c1, c1.DictCodesU32, k1IsLUT, k1IntExtField, sc, sc.DictCodes, startRow, batchRows, filtered, matched)
	default:
		return scatterDenseI64I64StrCodes(ctx, w, store, shift, partLimit, budget, k0s, c1, c1.DictCodes, k1IsLUT, k1IntExtField, sc, sc.DictCodes, startRow, batchRows, filtered, matched)
	}
}

func scatterDenseI64I64StrCodes[C1, C2 ~int64 | ~uint32](
	ctx context.Context,
	w *radixPhase1Worker,
	store *radixSpillStore,
	shift uint,
	partLimit int,
	budget int64,
	k0s []int64,
	c1 *collections.ProjectedColumnSlice,
	k1Codes []C1,
	k1IsLUT bool,
	k1IntExtField extractFieldKind,
	sc *collections.ProjectedColumnSlice,
	strCodes []C2,
	startRow int,
	batchRows int,
	filtered bool,
	matched []int,
) error {
	k1s := c1.Int64s
	lutVals := w.extractVals[1]
	lutNulls := w.extractNull[1]
	lutValsI8 := w.extractValsI8[1]
	useLutI8 := k1IsLUT && len(lutValsI8) > 0 && !w.extractI8HasNull[1]
	uLut := uint32(len(lutVals))
	if useLutI8 {
		uLut = uint32(len(lutValsI8))
	}
	lutHasNull := false
	if k1IsLUT && !useLutI8 {
		for _, nl := range lutNulls {
			if nl != 0 {
				lutHasNull = true
				break
			}
		}
	}
	dictBytes := sc.DictBytes
	dictArena := sc.DictArena
	dictOffsets := sc.DictOffsets
	useFlat := dictBytes == nil
	var uDict uint32
	if useFlat {
		uDict = uint32(len(dictOffsets) - 1)
	} else {
		uDict = uint32(len(dictBytes))
	}
	checkLimit := partLimit < (1 << (64 - shift))
	preHashes := sc.DictHashes
	hasPreHashes := len(preHashes) >= int(uDict)
	var (
		dHashes     []uint64
		dGen        []uint32
		dCurGen     uint32
		useDictHash bool
	)
	if hasPreHashes {
		preHashes = preHashes[:uDict]
	} else if !filtered || len(matched) >= 64 || int(uDict) <= len(matched)*4 {
		dHashes, dGen, dCurGen, useDictHash = w.prepareDictHashes(int(uDict), budget)
	}
	cursors := w.initVarCursors(partLimit)
	cursorBase := unsafe.Pointer(unsafe.SliceData(cursors))
	if flatDictLen := len(dictOffsets) - 1; flatDictLen > 0 {
		if refID, ok := w.tryRegisterImmutableDict(sc, flatDictLen); ok {
			uFlat := uint32(flatDictLen)
			refHashes := sc.DictHashes[:uFlat]
			emptyCode, emptyExact := findRadixDictEmptyCode(sc)
			refBase := uint64(refID) << 32

			// Hottest path: unfiltered immutable FlatDict + non-null LUT-extracted k1 (e.g. Q18).
			if k1IsLUT && !filtered && !lutHasNull {
				if batchRows > startRow {
					_ = k0s[batchRows-1]
					_ = k1Codes[batchRows-1]
					_ = strCodes[batchRows-1]
				}
				numParts := 1 << (64 - shift)
				const (
					l1SuperBuckets   = 32
					l1SuperBucketCap = 120
					totalStage       = l1SuperBuckets * l1SuperBucketCap
				)
				if !checkLimit && numParts >= 256 && (batchRows-startRow) >= 256 {
					subShift := (64 - shift) - 5
					if stage, stagePart, ok := w.tryAcquireL1Rec4WithParts(totalStage, store); ok {
						var stageLen [l1SuperBuckets]uint16
						flushSuper := func(sb int) error {
							cnt := int(stageLen[sb])
							if cnt == 0 {
								return nil
							}
							stageLen[sb] = 0
							baseOff := sb * l1SuperBucketCap
							recs := stage[baseOff : baseOff+cnt]
							parts := stagePart[baseOff : baseOff+cnt]
							for j := range recs {
								partIdx := int(parts[j])
								cur := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
								off := cur.off
								if uint64(32) > uint64(cur.cap-off) {
									if err := w.refillVarCursor(partIdx, cur, 32, store); err != nil {
										return err
									}
									off = cur.off
								}
								r := recs[j]
								writeRadixRec4U64Ptr(unsafe.Add(cur.base, uintptr(off)), r.w0, r.w1, r.w2, r.w3)
								cur.off = off + 32
								cur.count++
							}
							return nil
						}
						for blk := startRow; blk < batchRows; blk += 4096 {
							if err := ctx.Err(); err != nil {
								w.syncVarCursors(cursors)
								return err
							}
							blkEnd := min(blk+4096, batchRows)
							if useLutI8 {
								for r := blk; r < blkEnd; r++ {
									k0 := k0s[r]
									c1Code := uint32(k1Codes[r])
									uc := uint32(strCodes[r])
									if c1Code < uLut && uc < uFlat {
										k1 := int64(lutValsI8[c1Code])
										strHash := refHashes[uc]
										h := radixMixI64I64Str0(k0, k1, strHash)
										partIdx := int(h >> shift)
										refCode := refBase | uint64(uc)
										if uc == emptyCode || (!emptyExact && strHash == radixEmptyStrHash && dictOffsets[uc] == dictOffsets[uc+1]) {
											refCode = radixDictRefEmptyPacked
										}
										sb := partIdx >> subShift
										n := int(stageLen[sb])
										slot := sb*l1SuperBucketCap + n
										stage[slot] = radixRec4U64{
											w0: packRadixHdr(h, radixDictRefFlag),
											w1: uint64(k0),
											w2: uint64(k1),
											w3: refCode,
										}
										stagePart[slot] = uint16(partIdx)
										n++
										stageLen[sb] = uint16(n)
										if n == l1SuperBucketCap {
											if err := flushSuper(sb); err != nil {
												w.syncVarCursors(cursors)
												return err
											}
										}
										continue
									}
									var k1 int64
									var keyMask uint8
									if c1Code < uLut {
										k1 = int64(lutValsI8[c1Code])
									} else {
										keyMask = 2
									}
									if uc < uFlat {
										strHash := refHashes[uc]
										h := radixCombineInt64Int64StrHash(k0, k1, strHash, keyMask, 0)
										partIdx := int(h >> shift)
										refCode := refBase | uint64(uc)
										if uc == emptyCode || (!emptyExact && strHash == radixEmptyStrHash && dictOffsets[uc] == dictOffsets[uc+1]) {
											refCode = radixDictRefEmptyPacked
										}
										sb := partIdx >> subShift
										n := int(stageLen[sb])
										slot := sb*l1SuperBucketCap + n
										stage[slot] = radixRec4U64{
											w0: packRadixHdr(h, keyMask|radixDictRefFlag),
											w1: uint64(k0),
											w2: uint64(k1),
											w3: refCode,
										}
										stagePart[slot] = uint16(partIdx)
										n++
										stageLen[sb] = uint16(n)
										if n == l1SuperBucketCap {
											if err := flushSuper(sb); err != nil {
												w.syncVarCursors(cursors)
												return err
											}
										}
										continue
									}
									keyMask |= 4
									h := radixCombineInt64Int64StrHash(k0, k1, 0, keyMask, 0)
									partIdx := int(h >> shift)
									cur := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
									off := cur.off
									if uint64(28) > uint64(cur.cap-off) {
										if err := w.refillVarCursor(partIdx, cur, 28, store); err != nil {
											w.syncVarCursors(cursors)
											return err
										}
										off = cur.off
									}
									writeRadixVarHdr28(unsafe.Add(cur.base, uintptr(off)), packRadixHdr(h, keyMask), uint64(k0), uint64(k1), 0)
									cur.off = off + 28
									cur.count++
								}
								continue
							}
							for r := blk; r < blkEnd; r++ {
								k0 := k0s[r]
								c1Code := uint32(k1Codes[r])
								uc := uint32(strCodes[r])
								if c1Code < uLut && uc < uFlat {
									k1 := lutVals[c1Code]
									strHash := refHashes[uc]
									h := radixMixI64I64Str0(k0, k1, strHash)
									partIdx := int(h >> shift)
									refCode := refBase | uint64(uc)
									if uc == emptyCode || (!emptyExact && strHash == radixEmptyStrHash && dictOffsets[uc] == dictOffsets[uc+1]) {
										refCode = radixDictRefEmptyPacked
									}
									sb := partIdx >> subShift
									n := int(stageLen[sb])
									slot := sb*l1SuperBucketCap + n
									stage[slot] = radixRec4U64{
										w0: packRadixHdr(h, radixDictRefFlag),
										w1: uint64(k0),
										w2: uint64(k1),
										w3: refCode,
									}
									stagePart[slot] = uint16(partIdx)
									n++
									stageLen[sb] = uint16(n)
									if n == l1SuperBucketCap {
										if err := flushSuper(sb); err != nil {
											w.syncVarCursors(cursors)
											return err
										}
									}
									continue
								}
								var k1 int64
								var keyMask uint8
								if c1Code < uLut {
									k1 = lutVals[c1Code]
								} else {
									keyMask = 2
								}
								if uc < uFlat {
									strHash := refHashes[uc]
									h := radixCombineInt64Int64StrHash(k0, k1, strHash, keyMask, 0)
									partIdx := int(h >> shift)
									refCode := refBase | uint64(uc)
									if uc == emptyCode || (!emptyExact && strHash == radixEmptyStrHash && dictOffsets[uc] == dictOffsets[uc+1]) {
										refCode = radixDictRefEmptyPacked
									}
									sb := partIdx >> subShift
									n := int(stageLen[sb])
									slot := sb*l1SuperBucketCap + n
									stage[slot] = radixRec4U64{
										w0: packRadixHdr(h, keyMask|radixDictRefFlag),
										w1: uint64(k0),
										w2: uint64(k1),
										w3: refCode,
									}
									stagePart[slot] = uint16(partIdx)
									n++
									stageLen[sb] = uint16(n)
									if n == l1SuperBucketCap {
										if err := flushSuper(sb); err != nil {
											w.syncVarCursors(cursors)
											return err
										}
									}
									continue
								}
								keyMask |= 4
								h := radixCombineInt64Int64StrHash(k0, k1, 0, keyMask, 0)
								partIdx := int(h >> shift)
								cur := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
								off := cur.off
								if uint64(28) > uint64(cur.cap-off) {
									if err := w.refillVarCursor(partIdx, cur, 28, store); err != nil {
										w.syncVarCursors(cursors)
										return err
									}
									off = cur.off
								}
								writeRadixVarHdr28(unsafe.Add(cur.base, uintptr(off)), packRadixHdr(h, keyMask), uint64(k0), uint64(k1), 0)
								cur.off = off + 28
								cur.count++
							}
						}
						for sb := 0; sb < l1SuperBuckets; sb++ {
							if err := flushSuper(sb); err != nil {
								w.syncVarCursors(cursors)
								return err
							}
						}
						w.syncVarCursors(cursors)
						return nil
					}
				}
				for blk := startRow; blk < batchRows; blk += 4096 {
					if err := ctx.Err(); err != nil {
						w.syncVarCursors(cursors)
						return err
					}
					blkEnd := blk + 4096
					if blkEnd > batchRows {
						blkEnd = batchRows
					}
					for r := blk; r < blkEnd; r++ {
						k0 := k0s[r]
						c1Code := uint32(k1Codes[r])
						uc := uint32(strCodes[r])
						if c1Code < uLut && uc < uFlat {
							var k1 int64
							if useLutI8 {
								k1 = int64(lutValsI8[c1Code])
							} else {
								k1 = lutVals[c1Code]
							}
							strHash := refHashes[uc]
							h := radixMixI64I64Str0(k0, k1, strHash)
							partIdx := int(h >> shift)
							if checkLimit && partIdx >= partLimit {
								continue
							}
							refCode := refBase | uint64(uc)
							if uc == emptyCode || (!emptyExact && strHash == radixEmptyStrHash && dictOffsets[uc] == dictOffsets[uc+1]) {
								refCode = radixDictRefEmptyPacked
							}
							cur := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
							off := cur.off
							if uint64(32) > uint64(cur.cap-off) {
								if err := w.refillVarCursor(partIdx, cur, 32, store); err != nil {
									w.syncVarCursors(cursors)
									return err
								}
								off = cur.off
							}
							writeRadixRec4U64Ptr(unsafe.Add(cur.base, uintptr(off)), packRadixHdr(h, radixDictRefFlag), uint64(k0), uint64(k1), refCode)
							cur.off = off + 32
							cur.count++
							continue
						}
						var k1 int64
						var keyMask uint8
						if c1Code < uLut {
							if useLutI8 {
								k1 = int64(lutValsI8[c1Code])
							} else {
								k1 = lutVals[c1Code]
							}
						} else {
							keyMask = 2
						}
						if uc < uFlat {
							strHash := refHashes[uc]
							h := radixCombineInt64Int64StrHash(k0, k1, strHash, keyMask, 0)
							partIdx := int(h >> shift)
							if checkLimit && partIdx >= partLimit {
								continue
							}
							refCode := refBase | uint64(uc)
							if uc == emptyCode || (!emptyExact && strHash == radixEmptyStrHash && dictOffsets[uc] == dictOffsets[uc+1]) {
								refCode = radixDictRefEmptyPacked
							}
							cur := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
							off := cur.off
							if uint64(32) > uint64(cur.cap-off) {
								if err := w.refillVarCursor(partIdx, cur, 32, store); err != nil {
									w.syncVarCursors(cursors)
									return err
								}
								off = cur.off
							}
							writeRadixRec4U64Ptr(unsafe.Add(cur.base, uintptr(off)), packRadixHdr(h, keyMask|radixDictRefFlag), uint64(k0), uint64(k1), refCode)
							cur.off = off + 32
							cur.count++
							continue
						}
						keyMask |= 4
						h := radixCombineInt64Int64StrHash(k0, k1, 0, keyMask, 0)
						partIdx := int(h >> shift)
						if checkLimit && partIdx >= partLimit {
							continue
						}
						cur := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
						off := cur.off
						if uint64(28) > uint64(cur.cap-off) {
							if err := w.refillVarCursor(partIdx, cur, 28, store); err != nil {
								w.syncVarCursors(cursors)
								return err
							}
							off = cur.off
						}
						writeRadixVarHdr28(unsafe.Add(cur.base, uintptr(off)), packRadixHdr(h, keyMask), uint64(k0), uint64(k1), 0)
						cur.off = off + 28
						cur.count++
					}
				}
				w.syncVarCursors(cursors)
				return nil
			}

			iterStart := startRow
			iterEnd := batchRows
			if filtered {
				iterStart = 0
				iterEnd = len(matched)
			}
			if k1IsLUT {
				for blk := iterStart; blk < iterEnd; blk += 4096 {
					if err := ctx.Err(); err != nil {
						w.syncVarCursors(cursors)
						return err
					}
					blkEnd := blk + 4096
					if blkEnd > iterEnd {
						blkEnd = iterEnd
					}
					for iter := blk; iter < blkEnd; iter++ {
						r := iter
						if filtered {
							r = matched[iter]
						}
						k0 := k0s[r]
						var k1 int64
						var keyMask uint8
						c1Code := uint32(k1Codes[r])
						if c1Code < uLut && (useLutI8 || !lutHasNull || lutNulls[c1Code] == 0) {
							if useLutI8 {
								k1 = int64(lutValsI8[c1Code])
							} else {
								k1 = lutVals[c1Code]
							}
						} else {
							keyMask = 2
						}
						uc := uint32(strCodes[r])
						if uc < uFlat {
							strHash := refHashes[uc]
							h := radixCombineInt64Int64StrHash(k0, k1, strHash, keyMask, 0)
							partIdx := int(h >> shift)
							if checkLimit && partIdx >= partLimit {
								continue
							}
							refCode := refBase | uint64(uc)
							if uc == emptyCode || (!emptyExact && strHash == radixEmptyStrHash && dictOffsets[uc] == dictOffsets[uc+1]) {
								refCode = radixDictRefEmptyPacked
							}
							cur := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
							off := cur.off
							if uint64(32) > uint64(cur.cap-off) {
								if err := w.refillVarCursor(partIdx, cur, 32, store); err != nil {
									w.syncVarCursors(cursors)
									return err
								}
								off = cur.off
							}
							writeRadixRec4U64Ptr(unsafe.Add(cur.base, uintptr(off)), packRadixHdr(h, keyMask|radixDictRefFlag), uint64(k0), uint64(k1), refCode)
							cur.off = off + 32
							cur.count++
							continue
						}
						keyMask |= 4
						h := radixCombineInt64Int64StrHash(k0, k1, 0, keyMask, 0)
						partIdx := int(h >> shift)
						if checkLimit && partIdx >= partLimit {
							continue
						}
						cur := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
						off := cur.off
						if uint64(28) > uint64(cur.cap-off) {
							if err := w.refillVarCursor(partIdx, cur, 28, store); err != nil {
								w.syncVarCursors(cursors)
								return err
							}
							off = cur.off
						}
						writeRadixVarHdr28(unsafe.Add(cur.base, uintptr(off)), packRadixHdr(h, keyMask), uint64(k0), uint64(k1), 0)
						cur.off = off + 28
						cur.count++
					}
				}
				w.syncVarCursors(cursors)
				return nil
			}

			if !filtered && batchRows > startRow {
				_ = k0s[batchRows-1]
				_ = k1s[batchRows-1]
				_ = strCodes[batchRows-1]
			}
			for blk := iterStart; blk < iterEnd; blk += 4096 {
				if err := ctx.Err(); err != nil {
					w.syncVarCursors(cursors)
					return err
				}
				blkEnd := blk + 4096
				if blkEnd > iterEnd {
					blkEnd = iterEnd
				}
				for iter := blk; iter < blkEnd; iter++ {
					r := iter
					if filtered {
						r = matched[iter]
					}
					k0 := k0s[r]
					k1 := k1s[r]
					if k1IntExtField != 0 {
						k1 = evalRadixFastInt64Extract(k1IntExtField, k1)
					}
					uc := uint32(strCodes[r])
					if uc < uFlat {
						strHash := refHashes[uc]
						h := radixMixI64I64Str0(k0, k1, strHash)
						partIdx := int(h >> shift)
						if checkLimit && partIdx >= partLimit {
							continue
						}
						refCode := refBase | uint64(uc)
						if uc == emptyCode || (!emptyExact && strHash == radixEmptyStrHash && dictOffsets[uc] == dictOffsets[uc+1]) {
							refCode = radixDictRefEmptyPacked
						}
						cur := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
						off := cur.off
						if uint64(32) > uint64(cur.cap-off) {
							if err := w.refillVarCursor(partIdx, cur, 32, store); err != nil {
								w.syncVarCursors(cursors)
								return err
							}
							off = cur.off
						}
						writeRadixRec4U64Ptr(unsafe.Add(cur.base, uintptr(off)), packRadixHdr(h, radixDictRefFlag), uint64(k0), uint64(k1), refCode)
						cur.off = off + 32
						cur.count++
						continue
					}
					h := radixCombineInt64Int64StrHash(k0, k1, 0, 4, 0)
					partIdx := int(h >> shift)
					if checkLimit && partIdx >= partLimit {
						continue
					}
					cur := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
					off := cur.off
					if uint64(28) > uint64(cur.cap-off) {
						if err := w.refillVarCursor(partIdx, cur, 28, store); err != nil {
							w.syncVarCursors(cursors)
							return err
						}
						off = cur.off
					}
					writeRadixVarHdr28(unsafe.Add(cur.base, uintptr(off)), packRadixHdr(h, 4), uint64(k0), uint64(k1), 0)
					cur.off = off + 28
					cur.count++
				}
			}
			w.syncVarCursors(cursors)
			return nil
		}
	}
	var dictArenaBase unsafe.Pointer
	if useFlat && len(dictArena) > 0 {
		dictArenaBase = unsafe.Pointer(unsafe.SliceData(dictArena))
	}

	// Hottest path: unfiltered flat DictArena+DictOffsets with non-null LUT-extracted k1 (e.g. EXTRACT(MINUTE FROM EventTime)).
	if useFlat && k1IsLUT && !filtered && !lutHasNull {
		if batchRows > startRow {
			_ = k0s[batchRows-1]
			_ = k1Codes[batchRows-1]
			_ = strCodes[batchRows-1]
		}
		for blk := startRow; blk < batchRows; blk += 4096 {
			if err := ctx.Err(); err != nil {
				w.syncVarCursors(cursors)
				return err
			}
			blkEnd := blk + 4096
			if blkEnd > batchRows {
				blkEnd = batchRows
			}
			for r := blk; r < blkEnd; r++ {
				k0 := k0s[r]
				c1Code := uint32(k1Codes[r])
				uc := uint32(strCodes[r])
				if c1Code < uLut && uc < uDict {
					var k1 int64
					if useLutI8 {
						k1 = int64(lutValsI8[c1Code])
					} else {
						k1 = lutVals[c1Code]
					}
					sStart := dictOffsets[uc]
					sEnd := dictOffsets[uc+1]
					strLen := int(sEnd - sStart)
					var strHash uint64
					if hasPreHashes {
						strHash = preHashes[uc]
					} else if strLen == 0 {
						strHash = radixEmptyStrHash
					} else if useDictHash {
						if dGen[uc] == dCurGen {
							strHash = dHashes[uc]
						} else {
							strHash = xxh3.Hash(dictArena[sStart:sEnd])
							dHashes[uc] = strHash
							dGen[uc] = dCurGen
						}
					} else {
						strHash = xxh3.Hash(dictArena[sStart:sEnd])
					}
					h := radixMixI64I64Str0(k0, k1, strHash)
					partIdx := int(h >> shift)
					if checkLimit && partIdx >= partLimit {
						continue
					}
					need := 28 + strLen
					cur := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
					off := cur.off
					if uint64(need) > uint64(cur.cap-off) {
						if err := w.refillVarCursor(partIdx, cur, need, store); err != nil {
							w.syncVarCursors(cursors)
							return err
						}
						off = cur.off
					}
					p := unsafe.Add(cur.base, uintptr(off))
					writeRadixVarHdr28(p, packRadixHdr(h, 0), uint64(k0), uint64(k1), uint32(strLen))
					if strLen > 0 {
						copyShortPtr(unsafe.Add(p, 28), unsafe.Add(dictArenaBase, uintptr(sStart)), strLen)
					}
					cur.off = off + uint32(need)
					cur.count++
					if w.hasOversizePart(partIdx) {
						if err := w.flushOversizeVarCursor(partIdx, cur, store); err != nil {
							w.syncVarCursors(cursors)
							return err
						}
					}
					continue
				}
				var k1 int64
				var keyMask uint8
				if c1Code < uLut {
					if useLutI8 {
						k1 = int64(lutValsI8[c1Code])
					} else {
						k1 = lutVals[c1Code]
					}
				} else {
					keyMask = 2
				}
				var strLen int
				var sStart uint32
				var h uint64
				if uc < uDict {
					sStart = dictOffsets[uc]
					sEnd := dictOffsets[uc+1]
					strLen = int(sEnd - sStart)
					if hasPreHashes {
						h = radixCombineInt64Int64StrHash(k0, k1, preHashes[uc], keyMask, 0)
					} else {
						h = radixHashInt64Int64String(k0, k1, dictArena[sStart:sEnd], keyMask, 0)
					}
				} else {
					keyMask |= 4
					h = radixCombineInt64Int64StrHash(k0, k1, 0, keyMask, 0)
				}
				partIdx := int(h >> shift)
				if checkLimit && partIdx >= partLimit {
					continue
				}
				need := 28 + strLen
				cur := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
				off := cur.off
				if uint64(need) > uint64(cur.cap-off) {
					if err := w.refillVarCursor(partIdx, cur, need, store); err != nil {
						w.syncVarCursors(cursors)
						return err
					}
					off = cur.off
				}
				p := unsafe.Add(cur.base, uintptr(off))
				writeRadixVarHdr28(p, packRadixHdr(h, keyMask), uint64(k0), uint64(k1), uint32(strLen))
				if strLen > 0 {
					copyShortPtr(unsafe.Add(p, 28), unsafe.Add(dictArenaBase, uintptr(sStart)), strLen)
				}
				cur.off = off + uint32(need)
				cur.count++
				if w.hasOversizePart(partIdx) {
					if err := w.flushOversizeVarCursor(partIdx, cur, store); err != nil {
						w.syncVarCursors(cursors)
						return err
					}
				}
			}
		}
		w.syncVarCursors(cursors)
		return nil
	}

	iterStart := startRow
	iterEnd := batchRows
	if filtered {
		iterStart = 0
		iterEnd = len(matched)
	}

	// Flat DictArena+DictOffsets with LUT-extracted k1 (filtered or nullable LUT).
	if useFlat && k1IsLUT {
		for blk := iterStart; blk < iterEnd; blk += 4096 {
			if err := ctx.Err(); err != nil {
				w.syncVarCursors(cursors)
				return err
			}
			blkEnd := blk + 4096
			if blkEnd > iterEnd {
				blkEnd = iterEnd
			}
			for iter := blk; iter < blkEnd; iter++ {
				r := iter
				if filtered {
					r = matched[iter]
				}
				k0 := k0s[r]
				var k1 int64
				var keyMask uint8
				c1Code := uint32(k1Codes[r])
				if c1Code < uLut && (useLutI8 || !lutHasNull || lutNulls[c1Code] == 0) {
					if useLutI8 {
						k1 = int64(lutValsI8[c1Code])
					} else {
						k1 = lutVals[c1Code]
					}
				} else {
					keyMask = 2
				}
				uc := uint32(strCodes[r])
				var sStart uint32
				var strLen int
				var strHash uint64
				if uc < uDict {
					sStart = dictOffsets[uc]
					sEnd := dictOffsets[uc+1]
					strLen = int(sEnd - sStart)
					if hasPreHashes {
						strHash = preHashes[uc]
					} else if strLen == 0 {
						strHash = radixEmptyStrHash
					} else if useDictHash {
						if dGen[uc] == dCurGen {
							strHash = dHashes[uc]
						} else {
							strHash = xxh3.Hash(dictArena[sStart:sEnd])
							dHashes[uc] = strHash
							dGen[uc] = dCurGen
						}
					} else {
						strHash = xxh3.Hash(dictArena[sStart:sEnd])
					}
				} else {
					keyMask |= 4
				}
				h := radixCombineInt64Int64StrHash(k0, k1, strHash, keyMask, 0)
				partIdx := int(h >> shift)
				if checkLimit && partIdx >= partLimit {
					continue
				}
				need := 28 + strLen
				cur := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
				off := cur.off
				if uint64(need) > uint64(cur.cap-off) {
					if err := w.refillVarCursor(partIdx, cur, need, store); err != nil {
						w.syncVarCursors(cursors)
						return err
					}
					off = cur.off
				}
				p := unsafe.Add(cur.base, uintptr(off))
				writeRadixVarHdr28(p, packRadixHdr(h, keyMask), uint64(k0), uint64(k1), uint32(strLen))
				if strLen > 0 {
					copyShortPtr(unsafe.Add(p, 28), unsafe.Add(dictArenaBase, uintptr(sStart)), strLen)
				}
				cur.off = off + uint32(need)
				cur.count++
				if w.hasOversizePart(partIdx) {
					if err := w.flushOversizeVarCursor(partIdx, cur, store); err != nil {
						w.syncVarCursors(cursors)
						return err
					}
				}
			}
		}
		w.syncVarCursors(cursors)
		return nil
	}

	// Second hot path: flat DictArena+DictOffsets with direct int64 k1 (or fast int64 extract).
	if useFlat {
		if !filtered && batchRows > startRow {
			_ = k0s[batchRows-1]
			_ = k1s[batchRows-1]
			_ = strCodes[batchRows-1]
		}
		for blk := iterStart; blk < iterEnd; blk += 4096 {
			if err := ctx.Err(); err != nil {
				w.syncVarCursors(cursors)
				return err
			}
			blkEnd := blk + 4096
			if blkEnd > iterEnd {
				blkEnd = iterEnd
			}
			for iter := blk; iter < blkEnd; iter++ {
				r := iter
				if filtered {
					r = matched[iter]
				}
				k0 := k0s[r]
				k1 := k1s[r]
				if k1IntExtField != 0 {
					k1 = evalRadixFastInt64Extract(k1IntExtField, k1)
				}
				uc := uint32(strCodes[r])
				var sStart uint32
				var strLen int
				var keyMask uint8
				var h uint64
				if uc < uDict {
					sStart = dictOffsets[uc]
					sEnd := dictOffsets[uc+1]
					strLen = int(sEnd - sStart)
					var strHash uint64
					if hasPreHashes {
						strHash = preHashes[uc]
					} else if strLen == 0 {
						strHash = radixEmptyStrHash
					} else if useDictHash {
						if dGen[uc] == dCurGen {
							strHash = dHashes[uc]
						} else {
							strHash = xxh3.Hash(dictArena[sStart:sEnd])
							dHashes[uc] = strHash
							dGen[uc] = dCurGen
						}
					} else {
						strHash = xxh3.Hash(dictArena[sStart:sEnd])
					}
					h = radixMixI64I64Str0(k0, k1, strHash)
				} else {
					keyMask = 4
					h = radixCombineInt64Int64StrHash(k0, k1, 0, 4, 0)
				}
				partIdx := int(h >> shift)
				if checkLimit && partIdx >= partLimit {
					continue
				}
				need := 28 + strLen
				cur := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
				off := cur.off
				if uint64(need) > uint64(cur.cap-off) {
					if err := w.refillVarCursor(partIdx, cur, need, store); err != nil {
						w.syncVarCursors(cursors)
						return err
					}
					off = cur.off
				}
				p := unsafe.Add(cur.base, uintptr(off))
				writeRadixVarHdr28(p, packRadixHdr(h, keyMask), uint64(k0), uint64(k1), uint32(strLen))
				if strLen > 0 {
					copyShortPtr(unsafe.Add(p, 28), unsafe.Add(dictArenaBase, uintptr(sStart)), strLen)
				}
				cur.off = off + uint32(need)
				cur.count++
				if w.hasOversizePart(partIdx) {
					if err := w.flushOversizeVarCursor(partIdx, cur, store); err != nil {
						w.syncVarCursors(cursors)
						return err
					}
				}
			}
		}
		w.syncVarCursors(cursors)
		return nil
	}

	// Fallback for materialized DictBytes batches.
	for blk := iterStart; blk < iterEnd; blk += 4096 {
		if err := ctx.Err(); err != nil {
			w.syncVarCursors(cursors)
			return err
		}
		blkEnd := blk + 4096
		if blkEnd > iterEnd {
			blkEnd = iterEnd
		}
		for iter := blk; iter < blkEnd; iter++ {
			r := iter
			if filtered {
				r = matched[iter]
			}
			k0 := k0s[r]
			var k1 int64
			var keyMask uint8
			if k1IsLUT {
				c1Code := uint32(k1Codes[r])
				if c1Code < uLut && (useLutI8 || !lutHasNull || lutNulls[c1Code] == 0) {
					if useLutI8 {
						k1 = int64(lutValsI8[c1Code])
					} else {
						k1 = lutVals[c1Code]
					}
				} else {
					keyMask = 2
				}
			} else {
				k1 = k1s[r]
				if k1IntExtField != 0 {
					k1 = evalRadixFastInt64Extract(k1IntExtField, k1)
				}
			}
			uc := uint32(strCodes[r])
			var sb []byte
			var strLen int
			var strHash uint64
			if uc < uDict {
				sb = dictBytes[uc]
				strLen = len(sb)
				if hasPreHashes {
					strHash = preHashes[uc]
				} else if strLen == 0 {
					strHash = radixEmptyStrHash
				} else if useDictHash {
					if dGen[uc] == dCurGen {
						strHash = dHashes[uc]
					} else {
						strHash = xxh3.Hash(sb)
						dHashes[uc] = strHash
						dGen[uc] = dCurGen
					}
				} else {
					strHash = xxh3.Hash(sb)
				}
			} else {
				keyMask |= 4
			}
			h := radixCombineInt64Int64StrHash(k0, k1, strHash, keyMask, 0)
			partIdx := int(h >> shift)
			if checkLimit && partIdx >= partLimit {
				continue
			}
			need := 28 + strLen
			cur := (*radixVarCursor)(unsafe.Add(cursorBase, uintptr(partIdx)*unsafe.Sizeof(radixVarCursor{})))
			off := cur.off
			if uint64(need) > uint64(cur.cap-off) {
				if err := w.refillVarCursor(partIdx, cur, need, store); err != nil {
					w.syncVarCursors(cursors)
					return err
				}
				off = cur.off
			}
			p := unsafe.Add(cur.base, uintptr(off))
			writeRadixVarHdr28(p, packRadixHdr(h, keyMask), uint64(k0), uint64(k1), uint32(strLen))
			if strLen > 0 {
				copyShortPtr(unsafe.Add(p, 28), unsafe.Pointer(unsafe.SliceData(sb)), strLen)
			}
			cur.off = off + uint32(need)
			cur.count++
			if w.hasOversizePart(partIdx) {
				if err := w.flushOversizeVarCursor(partIdx, cur, store); err != nil {
					w.syncVarCursors(cursors)
					return err
				}
			}
		}
	}
	w.syncVarCursors(cursors)
	return nil
}

// ---------------------------------------------------------------------------
// Top-level 2-Phase Radix-Partitioned Parallel GROUP BY + Disk Spill entry
// ---------------------------------------------------------------------------

// chooseRadixSampleParts selects the number of leading hash partitions M to
// materialize during Phase 1 for unordered GROUP BY ... LIMIT K (no ORDER BY,
// no HAVING, no DISTINCT). Because hash partitions are disjoint, every group
// landing in partitions [0, M) receives 100% of its rows and exact global
// aggregates; if [0, M) yields >= Offset+Limit groups, Phase 1 skips writing
// the remaining (numParts-M)/numParts (~97%) of rows.
func chooseRadixSampleParts(numParts int, mode radixOutputMode, havingExpr *CompiledExpr, keep int) int {
	if mode != radixOutUnorderedLimit || havingExpr != nil || keep <= 0 || keep > 4096 {
		return 0
	}
	if hooks := radixTestHooks.Load(); hooks != nil && hooks.forceSampleParts > 0 {
		m := hooks.forceSampleParts
		if m >= numParts {
			return 0
		}
		return m
	}
	if numParts < 32 {
		return 0
	}
	m := max(16, numParts/32)
	if numParts == 32 {
		m = 8
	}
	if keep > 256 {
		need := min(numParts/4, 64)
		if need > m {
			m = need
		}
	}
	if m >= numParts {
		return 0
	}
	return m
}

func (cp *CompiledPlan) tryExecColumnarRadixGroupBy(
	ctx context.Context,
	workers int,
	maxMem int64,
	maxScan int64,
	stats *ExecutionStats,
) ([]Row, bool, error) {
	var scanCount atomic.Int64
	return cp.tryExecColumnarRadixGroupByWithScanCount(ctx, workers, maxMem, maxScan, &scanCount, stats)
}

func (cp *CompiledPlan) tryExecColumnarRadixGroupByWithScanCount(
	ctx context.Context,
	workers int,
	maxMem int64,
	maxScan int64,
	scanCount *atomic.Int64,
	stats *ExecutionStats,
) ([]Row, bool, error) {
	if scanCount == nil {
		scanCount = new(atomic.Int64)
	}
	plan, ok := cp.compileRadixGroupByPlan()
	if !ok {
		return nil, false, nil
	}
	if workers < 1 {
		workers = 1
	}

	numParts, workerBufBytes := chooseRadixPartitionLayout(workers, maxMem)

	// Determine Phase 2 output mode & bounded Top-K / unordered LIMIT target.
	mode := radixOutAll
	keep := 0
	offset := cp.plan.Offset
	if offset < 0 {
		offset = 0
	}
	if !cp.plan.Distinct && cp.plan.Limit > 0 {
		if int64(cp.plan.Limit) <= math.MaxInt-int64(offset) {
			keep = offset + cp.plan.Limit
			if len(cp.orderBy) == 0 {
				// Fallible derived-key or fallible extract plans (e.g.
				// TO_TIMESTAMP(DIV(int64_col, 1e6))) must validate every row
				// and partition before applying unordered LIMIT (no leading-key
				// sampling, partition sampling, or early-stop) so out-of-range
				// errors on non-sampled groups are never hidden.
				if (!plan.hasDerivedKeys || plan.derivedKeysInfallible) && !plan.hasFallibleExtract {
					mode = radixOutUnorderedLimit
				}
			} else {
				mode = radixOutTopK
			}
		}
	}

	sampleParts := chooseRadixSampleParts(numParts, mode, cp.havingExpr, keep)
	if sampleParts > 0 && maxScan > 0 {
		if hooks := radixTestHooks.Load(); hooks == nil || hooks.forceSampleParts == 0 {
			if cp.radixBudgetTightForSpeculative(ctx, maxScan, scanCount, 3, true) {
				// Avoid speculative sampling + retry passes exhausting a tight
				// MaxScanDocs budget when one direct full pass fits without
				// enough headroom for speculative work.
				sampleParts = 0
			}
		}
	}
	if sampleParts > 0 {
		rows, used, enough, err := cp.execRadixGroupByPassWithScanCount(
			ctx, plan, workers, maxMem, maxScan,
			numParts, workerBufBytes, sampleParts,
			mode, keep, offset, false, scanCount, stats,
		)
		if err != nil || !used || enough {
			return rows, used, err
		}
		// Sampled partitions yielded < offset+limit groups while matching rows
		// existed: fall back cleanly to a full scan over all numParts partitions,
		// carrying the same cumulative scanCount and MaxScanDocs budget.
		rows, used, _, err = cp.execRadixGroupByPassWithScanCount(
			ctx, plan, workers, maxMem, maxScan,
			numParts, workerBufBytes, 0,
			mode, keep, offset, true, scanCount, stats,
		)
		return rows, used, err
	}

	rows, used, _, err := cp.execRadixGroupByPassWithScanCount(
		ctx, plan, workers, maxMem, maxScan,
		numParts, workerBufBytes, 0,
		mode, keep, offset, false, scanCount, stats,
	)
	return rows, used, err
}

type radixLeadSampleTestStats struct {
	usedValueSet        bool
	sampleSize          int
	contiguous          bool
	populateDictHashes  bool
	partsTotal          int64
	partsPruned         int64
	granulesScanned     int64
	granulesPruned      int64
	preFilterGranPruned int64
	probeChunkCap       int
	probeMaxChunkLen    int
	probeMaxBatchRows   int
}

type radixLeadProbeMeta struct {
	chunkCap     int
	maxChunkLen  int
	maxBatchRows int
	rowsExamined int64
}

var radixLeadSampleStatsHook atomic.Pointer[func(radixLeadSampleTestStats)]
var radixForceFallbackAfterScan atomic.Bool

var errRadixSampleProbeDone = errors.New("query: radix leading-key sample probe done")

// radixLeadKeySample describes the leading int64 key sampling predicate used
// during Phase 1 for unordered GROUP BY k0, ... LIMIT K (no ORDER BY, no
// HAVING, no DISTINCT).
//
// Two modes are supported:
//   - Value-set mode (useValueSet == true): matches rows whose non-null k0 is
//     an exact member of the sorted, deduplicated slice values (len <= 64,
//     minVal = values[0], maxVal = values[len-1]). Because the exact value set
//     is also pushed via ZonePredicates (Eq / Gte+Lte / In), parts and granules
//     whose [Min, Max] are disjoint from values are pruned before decoding k0
//     or secondary columns, and surviving granules still prune via
//     PreFilterGranule before decoding secondary string columns/dictionaries.
//   - Hash mode (useValueSet == false): matches rows whose leading-key hash
//     fmix64(k0)>>leadShift < leadSampleLimit (and NULLs when radixHashInt64
//     hashes NULL into [0, leadSampleLimit)).
type radixLeadKeySample struct {
	useValueSet     bool
	contiguous      bool
	values          []int64
	minVal          int64
	maxVal          int64
	leadShift       uint
	leadSampleLimit uint64
}

func (s *radixLeadKeySample) allowsNull() bool {
	if s.useValueSet {
		return false
	}
	return radixHashInt64(0, true, 0)>>s.leadShift < s.leadSampleLimit
}

// containsInRange reports whether k0 (already known to satisfy
// s.minVal <= k0 <= s.maxVal) belongs to s.values.
func (s *radixLeadKeySample) containsInRange(k0 int64) bool {
	if s.contiguous || k0 == s.minVal || k0 == s.maxVal {
		return true
	}
	vals := s.values
	lo, hi := 1, len(vals)-1
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if vals[mid] < k0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo < len(vals) && vals[lo] == k0
}

func (s *radixLeadKeySample) containsInt64(k0 int64) bool {
	if !s.useValueSet {
		return fmix64(uint64(k0))>>s.leadShift < s.leadSampleLimit
	}
	if k0 < s.minVal || k0 > s.maxVal {
		return false
	}
	return s.containsInRange(k0)
}

// zonePredicates returns exact conjunctive zone predicates restricting colName
// to s.values without integer overflow (safe for math.MinInt64/math.MaxInt64).
func (s *radixLeadKeySample) zonePredicates(colName string) []collections.ColumnZonePredicate {
	if !s.useValueSet || len(s.values) == 0 {
		return nil
	}
	if len(s.values) == 1 {
		return []collections.ColumnZonePredicate{
			{Column: colName, Op: collections.ColumnZoneOpEq, IntVal: s.minVal},
		}
	}
	if s.contiguous {
		return []collections.ColumnZonePredicate{
			{Column: colName, Op: collections.ColumnZoneOpGte, IntVal: s.minVal},
			{Column: colName, Op: collections.ColumnZoneOpLte, IntVal: s.maxVal},
		}
	}
	return []collections.ColumnZonePredicate{
		{Column: colName, Op: collections.ColumnZoneOpIn, IntSet: s.values},
	}
}

// radixColumnBlockCacheDisabled reports whether TREEDB_COLUMN_BLOCK_CACHE_MB
// disables the column block cache (matching collections/column_block_cache.go).
// When the block cache is disabled, ScanProjectedColumnsParallel cannot use
// ZeroCopyGranules and falls back to decoding whole parts before invoking the
// callback, so the leading-key value-set probe is skipped to avoid decoding
// parts larger than its 65,536-row cap.
func radixColumnBlockCacheDisabled() bool {
	raw := strings.TrimSpace(os.Getenv("TREEDB_COLUMN_BLOCK_CACHE_MB"))
	if raw == "" {
		return false
	}
	mb, err := strconv.ParseInt(raw, 10, 64)
	return err == nil && mb == 0
}

const radixLeadSampleProbeMaxRows = 65536

// radixBudgetTightForSpeculative reports whether remaining MaxScanDocs fits one
// direct full pass (totalRows <= remaining) but lacks headroom for worst-case
// speculative passes (worstCasePasses*totalRows + probeReserve > remaining).
// When remaining has ample headroom, speculative sampling stays enabled to
// preserve value-set zone/granule pruning; when remaining < totalRows, normal
// execution is kept so early-stop / ErrScanLimitExceeded semantics stay intact.
// Under RLS, only a planner-bound single-tenant equality predicate is queried
// (via QueryColumnMetadataAggregatesForBoundRLSEq) so this preflight never
// falls back to scanning rows without honoring MaxScanDocs.
func (cp *CompiledPlan) radixBudgetTightForSpeculative(
	ctx context.Context,
	maxScan int64,
	scanCount *atomic.Int64,
	worstCasePasses int64,
	includeProbe bool,
) bool {
	if maxScan <= 0 || cp == nil || cp.col == nil {
		return false
	}
	var (
		metaRes collections.ColumnMetadataAggResult
		err     error
	)
	specs := []collections.ColumnMetadataAggSpec{
		{Op: collections.ColumnMetadataAggCountStar},
	}
	if cp.rlsOnlyFilter {
		metaRes, err = cp.col.QueryColumnMetadataAggregatesForBoundRLSEq(ctx, specs, cp.rlsOnlyTenantField, cp.rlsOnlyTenantVal)
	} else if cp.col.RLSEnabled() {
		// Generic QueryColumnMetadataAggregates can fall back to scanning
		// mixed-tenant parts without honoring MaxScanDocs.
		return false
	} else {
		metaRes, err = cp.col.QueryColumnMetadataAggregates(ctx, specs)
	}
	if err != nil || len(metaRes.Values) == 0 || !metaRes.Values[0].HasValue {
		return false
	}
	totalRows := metaRes.Values[0].Int64
	if totalRows <= 0 {
		return false
	}
	var used int64
	if scanCount != nil {
		used = scanCount.Load()
	}
	remaining := maxScan - used
	if remaining <= 0 || totalRows > remaining {
		return false
	}
	if worstCasePasses <= 1 {
		return true
	}
	var probeReserve int64
	if includeProbe {
		probeReserve = radixLeadSampleProbeMaxRows
		if totalRows < probeReserve {
			probeReserve = totalRows
		}
	}
	if totalRows > (math.MaxInt64-probeReserve)/worstCasePasses {
		return true
	}
	return remaining < totalRows*worstCasePasses+probeReserve
}

// shouldProbeRadixLeadingKey reports whether the collection is large enough
// (>= 16 parts, or > 8,192 rows / > 1 standard granule) and supports bounded
// granule-level decoding (block cache enabled, non-evolved parts, and a
// zero-copy-cacheable int64 leading column) so a leading-key value-set probe
// amortizes over subsequent zone/granule pruning without decoding an entire
// >65,536-row part before the callback runs.
func (cp *CompiledPlan) shouldProbeRadixLeadingKey(ctx context.Context, leadColName string) bool {
	if cp == nil || cp.col == nil || radixColumnBlockCacheDisabled() {
		return false
	}
	if meta := cp.col.MetaView(); meta.Options.ColumnStore != nil {
		if meta.Options.ColumnStore.SchemaEvolved {
			return false
		}
		for _, col := range meta.Options.ColumnStore.Columns {
			if col.Name == leadColName || col.Path == leadColName {
				// Non-int64 integer columns (e.g. UINT32) are excluded from
				// zero-copy granule caching and fall back to whole-part decode.
				if col.ValueType != collections.ColumnStoreValueInt64 {
					return false
				}
				break
			}
		}
	}
	parts, err := cp.col.ColumnStoreActivePartCount(ctx)
	if err != nil || parts <= 0 {
		return false
	}
	if parts >= 16 {
		return true
	}
	metaRes, metaErr := cp.col.QueryColumnMetadataAggregates(ctx, []collections.ColumnMetadataAggSpec{
		{Op: collections.ColumnMetadataAggCountStar},
	})
	if metaErr != nil || len(metaRes.Values) == 0 || !metaRes.Values[0].HasValue {
		return false
	}
	return metaRes.Values[0].Int64 > 8192
}

// probeRadixLeadingKeySample scans a tiny bounded prefix (typically 1 granule
// on 1 worker, capped at 65,536 visible rows) of the leading int64 GROUP BY
// column (plus any pure non-dictionary fast-filter columns) to collect up to
// targetK smallest distinct non-null leading-key values. Every visible probed
// batch is charged to scanCount (even when no usable value set is produced) so
// MaxScanDocs and ExecutionStats.RowsExamined account for combined probe +
// aggregation work. When evaluating fastFilter, row selection uses a bounded
// chunk buffer (<= min(1024, selChunkCap) when selChunkCap > 0, or 1024) so
// whole-part non-zero-copy scans (e.g. block cache disabled) never allocate an
// unbounded selection slice. Returns an empty radixLeadKeySample
// (useValueSet=false) when probing cannot gather at least minRequired distinct
// values or encounters an unsupported column layout, so the caller falls back
// seamlessly to leading-key hash sampling.
func (cp *CompiledPlan) probeRadixLeadingKeySample(
	ctx context.Context,
	leadColName string,
	fastFilter []columnarFastPred,
	zonePreds []collections.ColumnZonePredicate,
	targetK int,
	minRequired int,
	selChunkCap int,
	scanCount *atomic.Int64,
	maxScan int64,
) (radixLeadKeySample, radixLeadProbeMeta, error) {
	if targetK <= 0 {
		return radixLeadKeySample{}, radixLeadProbeMeta{}, nil
	}
	if targetK > 64 {
		targetK = 64
	}
	if minRequired < 1 {
		minRequired = 1
	}
	const defaultProbeSelChunkCap = 1024
	probeChunkCap := defaultProbeSelChunkCap
	if selChunkCap > 0 && selChunkCap < probeChunkCap {
		probeChunkCap = selChunkCap
	}
	meta := radixLeadProbeMeta{chunkCap: probeChunkCap}

	probeCols := make([]string, 1, 1+len(fastFilter))
	probeCols[0] = leadColName
	var remapped []columnarFastPred
	if len(fastFilter) > 0 {
		remapped = make([]columnarFastPred, len(fastFilter))
		for i, p := range fastFilter {
			if p.slotIdx < 0 || p.slotIdx >= len(cp.columnarFields) {
				return radixLeadKeySample{}, meta, nil
			}
			colName := cp.columnarFields[p.slotIdx]
			slot := -1
			for j, existing := range probeCols {
				if existing == colName {
					slot = j
					break
				}
			}
			if slot < 0 {
				slot = len(probeCols)
				probeCols = append(probeCols, colName)
			}
			p.slotIdx = slot
			remapped[i] = p
		}
	}

	const (
		probeGranuleWindow = 8192
		maxProbeRows       = 65536
	)
	var (
		pickedBuf     [64]int64
		picked        = pickedBuf[:0]
		probeExamined int64
		probeInvalid  bool
		selBuf        []int
	)
	addVal := func(v int64) {
		n := len(picked)
		if n == targetK && v >= picked[n-1] {
			return
		}
		lo, hi := 0, n
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			if picked[mid] < v {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		if lo < n && picked[lo] == v {
			return
		}
		if n < targetK {
			picked = append(picked, 0)
			copy(picked[lo+1:], picked[lo:n])
			picked[lo] = v
		} else {
			copy(picked[lo+1:], picked[lo:n-1])
			picked[lo] = v
		}
	}

	probeOpts := collections.ColumnarBatchScanOptions{
		EnforceRLS:                    true,
		Workers:                       1,
		ZonePredicates:                zonePreds,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
		PopulateDictHashes:            false,
		ZeroCopyGranules:              true,
		AcceptDictCodesU32:            wantAcceptDictCodesU32(),
	}

	_, err := cp.col.ScanProjectedColumnsParallel(ctx, probeCols, probeOpts, func(_ int, batch *collections.ProjectedColumnBatch) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if batch.Rows > meta.maxBatchRows {
			meta.maxBatchRows = batch.Rows
		}
		vc := columnarBatchVisibleRows(batch)
		probeExamined += vc
		meta.rowsExamined = probeExamined
		if scanCount != nil {
			if n := scanCount.Add(vc); maxScan > 0 && n > maxScan {
				return ErrScanLimitExceeded
			}
		} else if maxScan > 0 && probeExamined > maxScan {
			return ErrScanLimitExceeded
		}
		if batch.Rows == 0 || vc == 0 {
			return nil
		}
		leadCol := &batch.Columns[0]
		if leadCol.Kind != collections.ProjectedColumnInt64 || len(leadCol.Int64s) != batch.Rows {
			probeInvalid = true
			return errRadixSampleProbeDone
		}
		vals := leadCol.Int64s
		valid := leadCol.Valid
		missing := leadCol.Missing
		vis := batch.Visible

		if len(remapped) == 0 || allColumnarFastPredsAlwaysTrue(batch, remapped, cp.opts.NullSemantics) {
			if vis == nil && valid == nil && missing == nil {
				for r, v := range vals {
					addVal(v)
					if len(picked) >= targetK && r+1 >= probeGranuleWindow {
						return errRadixSampleProbeDone
					}
				}
			} else {
				for r, v := range vals {
					if vis != nil && !vis[r] {
						continue
					}
					if (missing != nil && missing[r]) || (valid != nil && !valid[r]) {
						continue
					}
					addVal(v)
					if len(picked) >= targetK && r+1 >= probeGranuleWindow {
						return errRadixSampleProbeDone
					}
				}
			}
		} else {
			if cap(selBuf) != probeChunkCap {
				selBuf = make([]int, 0, probeChunkCap)
			}
			seenMatched := 0
			ok, fErr := evalColumnarFastFilterMaskNoLUTChunked(
				ctx, batch, remapped, selBuf[:0:probeChunkCap], probeChunkCap, cp.opts.NullSemantics,
				func(chunk []int) error {
					if len(chunk) > meta.maxChunkLen {
						meta.maxChunkLen = len(chunk)
					}
					if valid == nil && missing == nil {
						for _, r := range chunk {
							addVal(vals[r])
							seenMatched++
							if len(picked) >= targetK && seenMatched >= probeGranuleWindow {
								return errRadixSampleProbeDone
							}
						}
					} else {
						for _, r := range chunk {
							if (missing != nil && missing[r]) || (valid != nil && !valid[r]) {
								continue
							}
							addVal(vals[r])
							seenMatched++
							if len(picked) >= targetK && seenMatched >= probeGranuleWindow {
								return errRadixSampleProbeDone
							}
						}
					}
					return nil
				},
			)
			if fErr != nil {
				return fErr
			}
			if !ok {
				probeInvalid = true
				return errRadixSampleProbeDone
			}
		}

		// Stop before decoding another granule that could overshoot maxProbeRows.
		if len(picked) >= targetK || probeExamined+probeGranuleWindow > maxProbeRows {
			return errRadixSampleProbeDone
		}
		return nil
	})
	if err != nil && !errors.Is(err, errRadixSampleProbeDone) {
		if errors.Is(err, ErrScanLimitExceeded) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return radixLeadKeySample{}, meta, err
		}
		return radixLeadKeySample{}, meta, nil
	}
	if probeInvalid || len(picked) == 0 || len(picked) < minRequired {
		return radixLeadKeySample{}, meta, nil
	}
	outVals := make([]int64, len(picked))
	copy(outVals, picked)
	minV := outVals[0]
	maxV := outVals[len(outVals)-1]
	contiguous := uint64(maxV)-uint64(minV) == uint64(len(outVals)-1)
	return radixLeadKeySample{
		useValueSet: true,
		contiguous:  contiguous,
		values:      outVals,
		minVal:      minV,
		maxVal:      maxV,
	}, meta, nil
}

func granuleHasLeadingKeySample(batch *collections.ProjectedColumnBatch, colSlot int, leadShift uint, leadSampleLimit uint64) bool {
	sample := radixLeadKeySample{
		leadShift:       leadShift,
		leadSampleLimit: leadSampleLimit,
	}
	return granuleHasLeadingKeySampleSpec(batch, colSlot, &sample)
}

// granuleHasLeadingKeySampleSpec reports whether any visible row in batch has a
// leading int64 key k0 matching sample (either exact value-set membership or
// hash partition [0, leadSampleLimit)). Fails open (returns true) if colSlot is
// not a materialized ProjectedColumnInt64 so the batch callback can trigger
// clean fallback.
func granuleHasLeadingKeySampleSpec(batch *collections.ProjectedColumnBatch, colSlot int, sample *radixLeadKeySample) bool {
	if colSlot < 0 || colSlot >= len(batch.Columns) {
		return true
	}
	c := &batch.Columns[colSlot]
	if c.Kind != collections.ProjectedColumnInt64 || len(c.Int64s) != batch.Rows {
		return true
	}
	vals := c.Int64s
	vis := batch.Visible
	valid := c.Valid
	missing := c.Missing
	if vis == nil && valid == nil && missing == nil {
		if sample.useValueSet {
			lo, hi := sample.minVal, sample.maxVal
			if sample.contiguous {
				for _, k0 := range vals {
					if k0 >= lo && k0 <= hi {
						return true
					}
				}
				return false
			}
			for _, k0 := range vals {
				if k0 >= lo && k0 <= hi && sample.containsInRange(k0) {
					return true
				}
			}
			return false
		}
		leadShift := sample.leadShift
		leadSampleLimit := sample.leadSampleLimit
		for _, k0 := range vals {
			if fmix64(uint64(k0))>>leadShift < leadSampleLimit {
				return true
			}
		}
		return false
	}
	nullInSample := sample.allowsNull()
	for r, k0 := range vals {
		if vis != nil && !vis[r] {
			continue
		}
		if (missing != nil && missing[r]) || (valid != nil && !valid[r]) {
			if nullInSample {
				return true
			}
			continue
		}
		if sample.containsInt64(k0) {
			return true
		}
	}
	return false
}

func filterRowsByLeadingKeySample(
	batch *collections.ProjectedColumnBatch,
	colSlot int,
	leadShift uint,
	leadSampleLimit uint64,
	filtered bool,
	matched []int,
	dst []int,
) []int {
	sample := radixLeadKeySample{
		leadShift:       leadShift,
		leadSampleLimit: leadSampleLimit,
	}
	return filterRowsByLeadingKeySampleSpec(batch, colSlot, &sample, filtered, matched, dst)
}

// filterRowsByLeadingKeySampleSpec selects visible (or already-filtered) rows whose
// leading int64 key k0 matches sample. When filtered is true, dst may alias
// matched[:0] for zero-allocation in-place compaction.
func filterRowsByLeadingKeySampleSpec(
	batch *collections.ProjectedColumnBatch,
	colSlot int,
	sample *radixLeadKeySample,
	filtered bool,
	matched []int,
	dst []int,
) []int {
	c := &batch.Columns[colSlot]
	vals := c.Int64s
	valid := c.Valid
	missing := c.Missing
	nullInSample := sample.allowsNull()
	out := dst[:0]
	if filtered {
		if valid == nil && missing == nil {
			if sample.useValueSet {
				lo, hi := sample.minVal, sample.maxVal
				if sample.contiguous {
					for _, r := range matched {
						if k0 := vals[r]; k0 >= lo && k0 <= hi {
							out = append(out, r)
						}
					}
					return out
				}
				for _, r := range matched {
					if k0 := vals[r]; k0 >= lo && k0 <= hi && sample.containsInRange(k0) {
						out = append(out, r)
					}
				}
				return out
			}
			leadShift := sample.leadShift
			leadSampleLimit := sample.leadSampleLimit
			for _, r := range matched {
				if fmix64(uint64(vals[r]))>>leadShift < leadSampleLimit {
					out = append(out, r)
				}
			}
			return out
		}
		for _, r := range matched {
			if (missing != nil && missing[r]) || (valid != nil && !valid[r]) {
				if nullInSample {
					out = append(out, r)
				}
				continue
			}
			if sample.containsInt64(vals[r]) {
				out = append(out, r)
			}
		}
		return out
	}
	vis := batch.Visible
	if vis == nil && valid == nil && missing == nil {
		if sample.useValueSet {
			lo, hi := sample.minVal, sample.maxVal
			if sample.contiguous {
				for r, k0 := range vals {
					if k0 >= lo && k0 <= hi {
						out = append(out, r)
					}
				}
				return out
			}
			for r, k0 := range vals {
				if k0 >= lo && k0 <= hi && sample.containsInRange(k0) {
					out = append(out, r)
				}
			}
			return out
		}
		leadShift := sample.leadShift
		leadSampleLimit := sample.leadSampleLimit
		for r, k0 := range vals {
			if fmix64(uint64(k0))>>leadShift < leadSampleLimit {
				out = append(out, r)
			}
		}
		return out
	}
	for r, k0 := range vals {
		if vis != nil && !vis[r] {
			continue
		}
		if (missing != nil && missing[r]) || (valid != nil && !valid[r]) {
			if nullInSample {
				out = append(out, r)
			}
			continue
		}
		if sample.containsInt64(k0) {
			out = append(out, r)
		}
	}
	return out
}

func emitLeadingKeySampleRowChunks(
	ctx context.Context,
	batch *collections.ProjectedColumnBatch,
	colSlot int,
	leadShift uint,
	leadSampleLimit uint64,
	selBuf []int,
	chunkCap int,
	fn func([]int) error,
) error {
	sample := radixLeadKeySample{
		leadShift:       leadShift,
		leadSampleLimit: leadSampleLimit,
	}
	return emitLeadingKeySampleRowChunksSpec(ctx, batch, colSlot, &sample, selBuf, chunkCap, fn)
}

// emitLeadingKeySampleRowChunksSpec streams leading-key sampled row indices from an
// unfiltered batch in bounded chunks of at most chunkCap using selBuf without
// allocating an unbounded batch-wide selection slice.
func emitLeadingKeySampleRowChunksSpec(
	ctx context.Context,
	batch *collections.ProjectedColumnBatch,
	colSlot int,
	sample *radixLeadKeySample,
	selBuf []int,
	chunkCap int,
	fn func([]int) error,
) error {
	c := &batch.Columns[colSlot]
	vals := c.Int64s
	valid := c.Valid
	missing := c.Missing
	vis := batch.Visible
	nullInSample := sample.allowsNull()
	chunk := selBuf[:0]
	if vis == nil && valid == nil && missing == nil {
		for r, k0 := range vals {
			if r&1023 == 0 && ctx != nil {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			if sample.containsInt64(k0) {
				chunk = append(chunk, r)
				if len(chunk) >= chunkCap {
					if err := fn(chunk); err != nil {
						return err
					}
					chunk = chunk[:0]
				}
			}
		}
	} else {
		for r, k0 := range vals {
			if r&1023 == 0 && ctx != nil {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			if vis != nil && !vis[r] {
				continue
			}
			if (missing != nil && missing[r]) || (valid != nil && !valid[r]) {
				if nullInSample {
					chunk = append(chunk, r)
					if len(chunk) >= chunkCap {
						if err := fn(chunk); err != nil {
							return err
						}
						chunk = chunk[:0]
					}
				}
				continue
			}
			if sample.containsInt64(k0) {
				chunk = append(chunk, r)
				if len(chunk) >= chunkCap {
					if err := fn(chunk); err != nil {
						return err
					}
					chunk = chunk[:0]
				}
			}
		}
	}
	if len(chunk) > 0 {
		return fn(chunk)
	}
	return nil
}

// radixLUTSubBudget returns a monotonically non-decreasing per-query Phase-1
// dictionary-LUT sub-budget for maxMem > 0. Keeping a 2 KiB floor (capped at
// maxMem) eliminates non-monotonic cliffs across the 4 KiB and 8 KiB
// boundaries while converging to maxMem/8 for larger query budgets.
func radixLUTSubBudget(maxMem int64) int64 {
	if maxMem <= 0 {
		return 0
	}
	capBytes := maxMem / 8
	if floor := min(maxMem, int64(2048)); capBytes < floor {
		capBytes = floor
	}
	return capBytes
}

// computeRadixLUTMemCap returns the Phase-1 LUT sub-budget only when the
// pushed fast filter actually contains a dictionary predicate. Integer-only
// filters never allocate dictionary LUTs and leave store.spillTrigger intact.
func computeRadixLUTMemCap(hasPushedFilter bool, fastFilter []columnarFastPred, maxMem int64) int64 {
	if !hasPushedFilter || maxMem <= 0 || !fastFilterHasDictPred(fastFilter) {
		return 0
	}
	return radixLUTSubBudget(maxMem)
}

// fitRadixCompactPhase1Budget fits Phase-1 compact staging, reserved sub-budgets
// (dictPinCap + lutMemCap + selMemCap), and the spill trigger strictly within
// maxMem. It clamps worker concurrency if needed so at least one spill chunk
// (workerBufBytes) fits alongside compact staging and Phase-1 reserves, returns
// ErrMemoryLimitExceeded if even a single worker + one spill chunk cannot fit,
// and guarantees the returned spill trigger is strictly positive (never 0,
// which disables eviction in radixSpillStore) and <= remaining budget.
func fitRadixCompactPhase1Budget(maxMem, curTrigger, phase1Reserved int64, workers, activeParts, workerBufBytes int) (effWorkers int, effTrigger int64, err error) {
	if workers < 1 {
		workers = 1
	}
	if maxMem <= 0 {
		return workers, curTrigger, nil
	}
	if activeParts < 1 || workerBufBytes < 1 {
		return 0, 0, ErrMemoryLimitExceeded
	}
	perWorker := int64(activeParts) * int64(workerBufBytes)
	minChunk := int64(workerBufBytes)
	avail := maxMem - phase1Reserved
	if avail < perWorker+minChunk {
		return 0, 0, ErrMemoryLimitExceeded
	}
	maxWorkers := int((avail - minChunk) / perWorker)
	if maxWorkers < 1 {
		return 0, 0, ErrMemoryLimitExceeded
	}
	effWorkers = workers
	if effWorkers > maxWorkers {
		effWorkers = maxWorkers
	}
	compactStaging := int64(effWorkers) * perWorker
	remaining := avail - compactStaging // guaranteed >= minChunk >= 1
	headroom := maxMem / 8
	if maxMem >= 1<<30 {
		if minHeadroom := int64(2) * radixMaxZeroCopyWorkerBudgetBytes; headroom < minHeadroom {
			headroom = minHeadroom
		}
	}
	target := remaining - headroom
	if target < minChunk {
		target = minChunk
	}
	if target > remaining {
		target = remaining
	}
	effTrigger = curTrigger
	if effTrigger <= 0 || effTrigger > target {
		effTrigger = target
	}
	if effTrigger > remaining {
		effTrigger = remaining
	}
	if effTrigger < 1 {
		effTrigger = 1
	}
	return effWorkers, effTrigger, nil
}

func (cp *CompiledPlan) execRadixGroupByPass(
	ctx context.Context,
	plan *radixGroupByPlan,
	workers int,
	maxMem int64,
	maxScan int64,
	numParts int,
	workerBufBytes int,
	sampleParts int, // > 0: only materialize partitions [0, sampleParts)
	mode radixOutputMode,
	keep int,
	offset int,
	isFallbackFromSample bool,
	stats *ExecutionStats,
) ([]Row, bool, bool, error) {
	var sharedScanCount atomic.Int64
	return cp.execRadixGroupByPassWithScanCount(
		ctx, plan, workers, maxMem, maxScan, numParts, workerBufBytes,
		sampleParts, mode, keep, offset, isFallbackFromSample, &sharedScanCount, stats,
	)
}

func (cp *CompiledPlan) execRadixGroupByPassWithScanCount(
	ctx context.Context,
	plan *radixGroupByPlan,
	workers int,
	maxMem int64,
	maxScan int64,
	numParts int,
	workerBufBytes int,
	sampleParts int, // > 0: only materialize partitions [0, sampleParts)
	mode radixOutputMode,
	keep int,
	offset int,
	isFallbackFromSample bool,
	sharedScanCount *atomic.Int64,
	stats *ExecutionStats,
) ([]Row, bool, bool, error) {
	if sharedScanCount == nil {
		sharedScanCount = new(atomic.Int64)
	}
	runAttempt := func(allowValueSetProbe bool) ([]Row, bool, bool, bool, error) {
		var usedVS bool
		rows, used, enough, err := cp.execRadixGroupByPassWithOpts(
			ctx, plan, workers, maxMem, maxScan, numParts, workerBufBytes,
			sampleParts, mode, keep, offset, isFallbackFromSample, true, allowValueSetProbe, &usedVS, sharedScanCount, stats,
		)
		if errors.Is(err, errRadixOversizeAdmission) {
			usedVS = false
			rows, used, enough, err = cp.execRadixGroupByPassWithOpts(
				ctx, plan, workers, maxMem, maxScan, numParts, workerBufBytes,
				sampleParts, mode, keep, offset, isFallbackFromSample, false, allowValueSetProbe, &usedVS, sharedScanCount, stats,
			)
		}
		if errors.Is(err, errRadixOversizeAdmission) && workers > 1 {
			usedVS = false
			rows, used, enough, err = cp.execRadixGroupByPassWithOpts(
				ctx, plan, 1, maxMem, maxScan, numParts, workerBufBytes,
				sampleParts, mode, keep, offset, isFallbackFromSample, false, allowValueSetProbe, &usedVS, sharedScanCount, stats,
			)
		}
		if errors.Is(err, errRadixOversizeAdmission) {
			return rows, used, enough, usedVS, ErrMemoryLimitExceeded
		}
		return rows, used, enough, usedVS, err
	}

	rows, used, enough, usedValueSet, err := runAttempt(sampleParts > 0)
	if err == nil && used && !enough && sampleParts > 0 && usedValueSet {
		if maxScan > 0 && cp.radixBudgetTightForSpeculative(ctx, maxScan, sharedScanCount, 2, false) {
			return rows, used, false, nil
		}
		// Composite-key value-set sampling (e.g., skewed prefix yielding < keep
		// groups, or concurrent deletes of sampled keys) did not satisfy LIMIT.
		// Retry with leading-key hash sampling and the original zone predicates
		// under the same cumulative scanCount before falling back to a full
		// scan over all numParts partitions.
		rows, used, enough, _, err = runAttempt(false)
	}
	return rows, used, enough, err
}

// flushRadixPhase1Workers drains all initialized Phase-1 workers into store,
// staggering starting partition across workers in parallel when >1 worker is
// active, cancelling siblings on first error, and releasing every worker state
// before returning.
func flushRadixPhase1Workers(
	ctx context.Context,
	wStates []*radixPhase1Worker,
	store *radixSpillStore,
	scatterShift uint,
	activeParts int,
) error {
	var activeBuf [phase1ScatterMaxWorkers]int
	activeWorkers := activeBuf[:0]
	for i, ws := range wStates {
		if ws != nil {
			activeWorkers = append(activeWorkers, i)
		}
	}
	if len(activeWorkers) == 0 {
		return nil
	}
	if len(activeWorkers) == 1 {
		idx := activeWorkers[0]
		ws := wStates[idx]
		defer func() {
			ws.release()
			wStates[idx] = nil
		}()
		if ws.localPreAgg != nil && ws.localPreAgg.count > 0 {
			if err := ws.flushLocalPreAggCrossPart(ctx, store, scatterShift); err != nil {
				return err
			}
		}
		return ws.flushAllFrom(ctx, store, 0)
	}
	flushCtx, cancelFlush := context.WithCancel(ctx)
	var (
		flushErr     error
		flushErrOnce sync.Once
		flushWG      sync.WaitGroup
	)
	setFlushErr := func(e error) {
		if e != nil {
			flushErrOnce.Do(func() {
				flushErr = e
				cancelFlush()
			})
		}
	}
	for k, idx := range activeWorkers {
		startPart := 0
		if activeParts > 0 {
			startPart = (k * activeParts) / len(activeWorkers)
		}
		flushWG.Add(1)
		go func(idx, startPart int) {
			defer flushWG.Done()
			ws := wStates[idx]
			defer func() {
				ws.release()
				wStates[idx] = nil
			}()
			if err := flushCtx.Err(); err != nil {
				setFlushErr(err)
				return
			}
			if ws.localPreAgg != nil && ws.localPreAgg.count > 0 {
				if err := ws.flushLocalPreAggCrossPart(flushCtx, store, scatterShift); err != nil {
					setFlushErr(err)
					return
				}
			}
			if err := flushCtx.Err(); err != nil {
				setFlushErr(err)
				return
			}
			if err := ws.flushAllFrom(flushCtx, store, startPart); err != nil {
				setFlushErr(err)
				return
			}
		}(idx, startPart)
	}
	flushWG.Wait()
	cancelFlush()
	return flushErr
}

func radixPhase1NeedsScratch(plan *radixGroupByPlan, isSampled bool) bool {
	if plan == nil {
		return false
	}
	for i := 0; i < plan.numIntKeys; i++ {
		if plan.intKeys[i].isComputed() {
			return true
		}
	}
	return (!isSampled && plan.supportsLocalPreAgg) || plan.dictPreAggStr || plan.hasStrKey
}

func (cp *CompiledPlan) execRadixGroupByPassWithDictReserve(
	ctx context.Context,
	plan *radixGroupByPlan,
	workers int,
	maxMem int64,
	maxScan int64,
	numParts int,
	workerBufBytes int,
	sampleParts int, // > 0: only materialize partitions [0, sampleParts)
	mode radixOutputMode,
	keep int,
	offset int,
	isFallbackFromSample bool,
	allowOptionalDictReserve bool,
	scanCount *atomic.Int64,
	stats *ExecutionStats,
) ([]Row, bool, bool, error) {
	return cp.execRadixGroupByPassWithOpts(
		ctx, plan, workers, maxMem, maxScan, numParts, workerBufBytes,
		sampleParts, mode, keep, offset, isFallbackFromSample, allowOptionalDictReserve,
		sampleParts > 0, nil, scanCount, stats,
	)
}

func (cp *CompiledPlan) execRadixGroupByPassWithOpts(
	ctx context.Context,
	plan *radixGroupByPlan,
	workers int,
	maxMem int64,
	maxScan int64,
	numParts int,
	workerBufBytes int,
	sampleParts int, // > 0: only materialize partitions [0, sampleParts)
	mode radixOutputMode,
	keep int,
	offset int,
	isFallbackFromSample bool,
	allowOptionalDictReserve bool,
	allowValueSetProbe bool,
	usedValueSetOut *bool,
	scanCount *atomic.Int64,
	stats *ExecutionStats,
) ([]Row, bool, bool, error) {
	isSampled := sampleParts > 0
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
	dictReqs := cp.computeGroupByDictRequirements(fastFilter, residualFilter, false)
	zonePreds, dictReqs = stripLightDictZonePreds(zonePreds, dictReqs, maxScan)
	if hasPushedFilter {
		bindColumnarFastPredsToZone(fastFilter, cp.columnarFields, zonePreds)
	}
	// Leading-key hash sampling + PreFilterGranule for unordered GROUP BY
	// k0, k1 ... LIMIT K (K <= 1024): push radixHashInt64(k0)>>leadShift < sampleParts
	// into PreFilterGranule so non-sampled granules skip decoding secondary
	// string/payload columns, and non-sampled rows in surviving granules skip
	// secondary key hashing and aggregate column reads. Because every group
	// with the same k0 lands in the same leading-key bucket, sampled groups
	// receive 100% of their rows and exact global aggregates.
	// Only enable granule-level leading-key pruning when the WHERE filter is
	// proven infallible (or absent / fast-filter) so potentially-erroring
	// WHERE expressions are never skipped on non-sampled granules.
	useLeadingKeySample := isSampled &&
		keep <= 1024 &&
		plan.numIntKeys >= 1 &&
		!plan.intKeys[0].isComputed() &&
		(plan.shape != radixShapeInt64 || len(plan.aggInputs) > 0) &&
		(cp.filterExpr == nil || isInfallibleRadixExpr(cp.filterExpr) || hasFastFilter)

	leadShift := uint(64 - bits.TrailingZeros(uint(numParts)))
	leadSampleLimit := uint64(sampleParts)
	activeParts := numParts
	scatterShift := leadShift
	if isSampled {
		if useLeadingKeySample {
			// Ensure activeParts is a power of 2 so full-key scatter
			// int(h>>scatterShift) maps 100% of leading-key-sampled rows into
			// [0, activeParts) with uniform skew distribution.
			ap := 1
			for ap < sampleParts && ap < numParts {
				ap <<= 1
			}
			if ap > numParts {
				ap = numParts
			}
			activeParts = ap
			scatterShift = uint(64 - bits.TrailingZeros(uint(activeParts)))
		} else {
			activeParts = sampleParts
		}
	}

	store := newRadixSpillStore(activeParts, maxMem, "")
	defer store.Close()

	var dictReg *radixDictRefRegistry
	var dictPinCap int64
	if plan.supportsDictRef() && !useLeadingKeySample && (allowOptionalDictReserve || maxMem == 0) {
		if maxMem == 0 {
			dictReg = newRadixDictRefRegistry(0)
		} else if maxMem >= 4096 {
			// Cap cumulative pinned dictionary backing bytes at maxMem/4 and
			// deduct dictPinCap from store.spillTrigger so Phase-1 live chunks
			// plus pinned dictionary backing storage stay strictly within maxMem.
			dictPinCap = maxMem / 4
			dictReg = newRadixDictRefRegistry(dictPinCap)
			if store.spillTrigger > 0 {
				if reduced := store.spillTrigger - dictPinCap; reduced >= 4096 {
					store.spillTrigger = reduced
				} else if maxMem/4 >= 1024 {
					store.spillTrigger = maxMem / 4
				} else {
					store.spillTrigger = 1024
				}
			}
		}
	}

	// Precompute sameColDictFilter before choosing Phase-1 worker count and
	// PreFilterGranule mode so selective-filtered dictPreAggStr queries (e.g.
	// ClickBench Q39) can scale across all cores with intra-part granule splits.
	sameColDictFilter := false
	if hasFastFilter && len(fastFilter) > 0 &&
		(plan.dictPreAggStr || plan.dictPreAggStrAggs || plan.dictPreAggStrNoAgg) {
		sameColDictFilter = true
		for i := range fastFilter {
			if !isDictPredKind(fastFilter[i].kind) || fastFilter[i].slotIdx != plan.strKeySlot {
				sameColDictFilter = false
				break
			}
		}
	}

	// Allow higher Phase-1 concurrency for compact single-int64 shapes
	// (e.g. Q36 8-byte raw ClientIP COUNT(*) with L1 32-super-bucket staging)
	// and selective-filtered dictPreAggStr (e.g. Q39 running PreFilterGranule
	// with intra-part granule splitting). Keep wider multi-key/multi-agg int64
	// shapes (e.g. Q33 WatchID+ClientIP with 40B tuples = 4 GB total) on
	// phase1ScatterWorkers(workers) so zeroCopyMaxSlab stays >= 8 KiB instead
	// of shrinking to 4 KiB and quadrupling partition mutex & refill traffic.
	phase1Workers := phase1ScatterWorkers(workers)
	if workers > phase1Workers {
		compactInt64 := plan.shape == radixShapeInt64 && !plan.hasStrKey && plan.fixedBytes <= 24
		filteredDictStr := plan.dictPreAggStr && hasPushedFilter && !sameColDictFilter && !useLeadingKeySample && !isSampled
		if (compactInt64 || filteredDictStr) && (maxMem == 0 || maxMem >= int64(2)<<30) {
			p1Target := workers
			if p1Target > 192 {
				p1Target = 192
			}
			if maxMem == 0 || int64(p1Target)*int64(activeParts)*radixMemSlabTinyBytes <= maxMem/4 {
				phase1Workers = p1Target
			}
		}
	}
	needsSelection := cp.filterExpr != nil || useLeadingKeySample
	var selChunkCap int
	var selMemCap int64
	phase1Workers, selChunkCap, selMemCap, err := planRadixSelectionBudget(maxMem, phase1Workers, needsSelection)
	if err != nil {
		// Fall back to the general executor when the pre-scan radix selection
		// budget cannot fit even one row index: a filter that prunes every part
		// before any batch callback can still return an empty result without
		// allocating a group table, while surviving batches still enforce maxMem.
		return nil, false, false, nil
	}
	if selMemCap > 0 && store.spillTrigger > 0 {
		if reduced := store.spillTrigger - selMemCap; reduced >= 4096 {
			store.spillTrigger = reduced
		} else if maxMem/4 >= 1024 {
			store.spillTrigger = maxMem / 4
		} else {
			store.spillTrigger = 1024
		}
	}

	var lutMem atomic.Int64
	var lutMemCap int64
	if allowOptionalDictReserve || maxMem == 0 {
		lutMemCap = computeRadixLUTMemCap(hasPushedFilter, fastFilter, maxMem)
	}
	if maxMem > 0 && lutMemCap > 0 {
		remForLUT := maxMem - dictPinCap - selMemCap
		if remForLUT < 0 {
			remForLUT = 0
		}
		if lutMemCap > remForLUT {
			lutMemCap = remForLUT
		}
	}
	hasDictFilterPred := hasPushedFilter && fastFilterHasDictPred(fastFilter)
	if lutMemCap > 0 {
		// Reserve a monotonic bounded slice of the Phase-1 budget for PREWHERE
		// and worker dictionary-filter LUTs and deduct it from store.spillTrigger
		// so live spill chunks, pinned dictionaries, selection buffers, and LUTs
		// stay strictly within maxMem. Non-dictionary (e.g. integer-only) filters
		// never allocate LUTs and leave store.spillTrigger unchanged.
		if store.spillTrigger > 0 {
			if reduced := store.spillTrigger - lutMemCap; reduced >= 4096 {
				store.spillTrigger = reduced
			} else if maxMem/4 >= 1024 {
				store.spillTrigger = maxMem / 4
			} else {
				store.spillTrigger = 1024
			}
		}
	}

	// Reserve a bounded slice of the Phase-1 budget for worker pre-aggregation
	// buffers (dictCounts, dictAggs, dictGen/Active/Hashes, localPreAgg,
	// computed-key LUTs) BEFORE fitting either zero-copy or compact staging so
	// live pre-agg buffers and oversized admissions cannot together exceed maxMem.
	// Skip the reserve when the plan and pass have no consumers (e.g. a sampled
	// plain-integer GROUP BY where local pre-aggregation is disabled).
	var preAggMemCap int64
	if maxMem > 0 && allowOptionalDictReserve && radixPhase1NeedsScratch(plan, isSampled) {
		preAggMemCap = maxMem / 8
		remForPreAgg := maxMem - dictPinCap - selMemCap - lutMemCap
		if remForPreAgg < 0 {
			remForPreAgg = 0
		}
		if preAggMemCap > remForPreAgg {
			preAggMemCap = remForPreAgg
		}
		if preAggMemCap > 0 && store.spillTrigger > 0 {
			if reduced := store.spillTrigger - preAggMemCap; reduced >= 4096 {
				store.spillTrigger = reduced
			} else if maxMem/4 >= 1024 {
				store.spillTrigger = maxMem / 4
			} else {
				store.spillTrigger = 1024
			}
		}
	}

	// Phase 1: Parallel scan & radix partitioning into hash-disjoint partitions.
	var (
		disableDictLUTs = !allowOptionalDictReserve && maxMem > 0
		oversizeMem     atomic.Int64
		oversizeCap     int64
	)
	phase1Reserved := dictPinCap + lutMemCap + selMemCap + preAggMemCap
	var zeroCopyMaxSlab int
	if allowOptionalDictReserve {
		zeroCopyMaxSlab = chooseRadixZeroCopyMaxSlabWithReserved(phase1Workers, activeParts, maxMem, store.spillTrigger, phase1Reserved)
	}
	allowFreeChunkBatch := maxMem == 0 && zeroCopyMaxSlab > 0
	if maxMem > 0 && zeroCopyMaxSlab == 0 {
		// Fit compact staging + Phase-1 reserves + spill trigger strictly within
		// maxMem. Before failing closed, retry with optional reserves
		// (pre-aggregation, LUTs, then dictionary pinning) disabled so tight
		// budgets still run on bounded no-LUT filtering and inline string records.
		effWorkers, effTrigger, fitErr := fitRadixCompactPhase1Budget(maxMem, store.spillTrigger, phase1Reserved, phase1Workers, activeParts, workerBufBytes)
		if fitErr != nil && preAggMemCap > 0 {
			preAggMemCap = 0
			phase1Reserved = dictPinCap + lutMemCap + selMemCap
			effWorkers, effTrigger, fitErr = fitRadixCompactPhase1Budget(maxMem, store.spillTrigger, phase1Reserved, phase1Workers, activeParts, workerBufBytes)
		}
		if fitErr != nil && lutMemCap > 0 {
			lutMemCap = 0
			disableDictLUTs = true
			phase1Reserved = dictPinCap + selMemCap + preAggMemCap
			effWorkers, effTrigger, fitErr = fitRadixCompactPhase1Budget(maxMem, store.spillTrigger, phase1Reserved, phase1Workers, activeParts, workerBufBytes)
		}
		if fitErr != nil && dictPinCap > 0 {
			dictPinCap = 0
			dictReg = nil
			phase1Reserved = lutMemCap + selMemCap + preAggMemCap
			effWorkers, effTrigger, fitErr = fitRadixCompactPhase1Budget(maxMem, store.spillTrigger, phase1Reserved, phase1Workers, activeParts, workerBufBytes)
		}
		if fitErr != nil {
			// Pre-scan radix layout admission failed before scanning any rows:
			// return unused with no error so the caller can fall back to the
			// general GROUP BY executor under the same memory budget.
			return nil, false, false, nil
		}
		phase1Workers = effWorkers
		store.spillTrigger = effTrigger
		compactStaging := int64(phase1Workers) * int64(activeParts) * int64(workerBufBytes)
		oversizeCap = maxMem - compactStaging - phase1Reserved
		if oversizeCap < 1 {
			oversizeCap = 1
		}
		store.setPhase1SharedBudget(&oversizeMem, oversizeCap)
	} else if maxMem > 0 && zeroCopyMaxSlab > 0 {
		zcStaging := int64(phase1Workers) * int64(activeParts) * int64(zeroCopyMaxSlab)
		oversizeCap = maxMem - zcStaging - phase1Reserved
		if oversizeCap < 1 {
			oversizeCap = 1
		}
		// Explicitly pre-charge worker-local spare chunk batches into the
		// bounded Phase-1 budget when generous headroom remains (<= oversizeCap/16);
		// otherwise bounded workers use single-slab acquisition with 0 spares.
		if freeBatchPerWorker := radixMaxFreeChunkBatchBytes(zeroCopyMaxSlab); freeBatchPerWorker > 0 {
			freeBatchTotal := int64(phase1Workers) * freeBatchPerWorker
			if oversizeCap >= 64<<20 && freeBatchTotal > 0 && freeBatchTotal <= oversizeCap/16 {
				oversizeCap -= freeBatchTotal
				allowFreeChunkBatch = true
			}
		}
		// Avoid false disk spills when dictPinCap/preAggMemCap deductions
		// compressed store.spillTrigger below the actual remaining Phase-1
		// headroom (oversizeCap = maxMem - zcStaging - phase1Reserved).
		if store.spillTrigger > 0 && oversizeCap > store.spillTrigger {
			if raised := min(oversizeCap, maxMem/2); raised > store.spillTrigger {
				store.spillTrigger = raised
			}
		}
		store.setPhase1SharedBudget(&oversizeMem, oversizeCap)
	}

	var (
		matchedRows atomic.Int64
		wStates     = make([]*radixPhase1Worker, phase1Workers)
	)
	defer func() {
		for _, ws := range wStates {
			if ws != nil {
				ws.release()
			}
		}
	}()

	var computedLUTCache *radixComputedLUTCache
	var computedLUTCacheCap int64
	hasStrComputedKey := (plan.numIntKeys >= 1 && plan.intKeys[0].isStrComputed()) ||
		(plan.numIntKeys >= 2 && plan.intKeys[1].isStrComputed())
	if hasStrComputedKey && (maxMem == 0 || preAggMemCap >= 32<<10) {
		if maxMem > 0 {
			computedLUTCacheCap = preAggMemCap / 2
		}
		computedLUTCache = newRadixComputedLUTCache(computedLUTCacheCap)
	}

	var phase1CreditQuantum int64
	if maxMem == 0 {
		phase1CreditQuantum = 2 << 20
	} else if oversizeCap >= 64<<20 {
		// Keep worst-case aggregate idle worker credit <= oversizeCap/16 (and
		// <= spillTrigger/8) so pre-reserved credits cut liveMemBytes atomic
		// contention by 32x-512x without triggering premature disk spills.
		perWorkerHeadroom := oversizeCap / int64(max(phase1Workers*16, 1))
		if store.spillTrigger > 0 {
			if trigShare := store.spillTrigger / int64(max(phase1Workers*8, 1)); trigShare < perWorkerHeadroom {
				perWorkerHeadroom = trigShare
			}
		}
		switch {
		case perWorkerHeadroom >= 2<<20:
			phase1CreditQuantum = 2 << 20
		case perWorkerHeadroom >= 1<<20:
			phase1CreditQuantum = 1 << 20
		case perWorkerHeadroom >= 512<<10:
			phase1CreditQuantum = 512 << 10
		case perWorkerHeadroom >= 256<<10:
			phase1CreditQuantum = 256 << 10
		}
	}

	if maxMem > 0 && phase1CreditQuantum > 0 {
		store.initPhase1Credits(phase1Workers)
	}

	getWorker := func(workerID int) (*radixPhase1Worker, error) {
		if workerID < 0 || workerID >= len(wStates) {
			return nil, collections.ErrColumnQueryPlanUnsupported
		}
		if wStates[workerID] != nil {
			return wStates[workerID], nil
		}
		var ws *radixPhase1Worker
		if zeroCopyMaxSlab > 0 {
			zc := acquireRadixPhase1ZeroCopyBufs(activeParts)
			ws = &radixPhase1Worker{
				workerID:            workerID,
				creditStore:         store,
				creditSlot:          store.phase1CreditSlot(workerID),
				phase1CreditQuantum: phase1CreditQuantum,
				allowFreeChunkBatch: allowFreeChunkBatch,
				ctx:                 ctx,
				zcMeta:              zc,
				zeroCopy:            true,
				maxSlab:             zeroCopyMaxSlab,
				bufs:                zc.bufs,
				counts:              zc.counts,
				flushes:             zc.flushes,
				oversizeMem:         &oversizeMem,
				oversizeCap:         oversizeCap,
			}
		} else {
			var st *radixPhase1Staging
			if maxMem > 0 {
				st = acquireRadixPhase1StagingBounded(activeParts, workerBufBytes)
			} else {
				st = acquireRadixPhase1Staging(activeParts, workerBufBytes)
			}
			ws = &radixPhase1Worker{
				workerID:            workerID,
				creditStore:         store,
				creditSlot:          store.phase1CreditSlot(workerID),
				phase1CreditQuantum: phase1CreditQuantum,
				ctx:                 ctx,
				staging:             st,
				bufs:                st.bufs,
				counts:              st.counts,
				oversizeMem:         &oversizeMem,
				oversizeCap:         oversizeCap,
			}
		}
		ws.dictReg = dictReg
		ws.lutCache = computedLUTCache
		if hasDictFilterPred {
			if disableDictLUTs {
				ws.partLUTs.setDisableLUT(true)
			} else {
				ws.partLUTs.setMemoryBudget(&lutMem, lutMemCap)
				ws.partLUTs.setFailOpenOnBudget(lutMemCap > 0 && lutMemCap < maxMem)
			}
		}
		wStates[workerID] = ws
		return ws, nil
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
		for i := 0; i < plan.numIntKeys; i++ {
			nonFilterSlots[plan.intKeys[i].colSlot] = true
		}
		if plan.hasStrKey && plan.strKeySlot >= 0 {
			nonFilterSlots[plan.strKeySlot] = true
		}
		for _, inp := range plan.aggInputs {
			nonFilterSlots[inp.colSlot] = true
		}
		filterOnlyCols = computeColumnarFilterOnlyColumns(cp.col.MetaView(), cp.projectedFields, cp.columnarFields, fastFilter, zonePreds, cp.opts.NullSemantics, nonFilterSlots)
	}
	var preFilter *columnarPreFilterSpec
	if hasPushedFilter {
		preFilter = buildColumnarPreFilterSpec(cp.columnarFields, cp.filterExpr, fastFilter, cp.opts.NullSemantics, phase1Workers, false)
		if hasDictFilterPred {
			if disableDictLUTs {
				preFilter.setDisableLUT(true)
			} else if lutMemCap > 0 {
				preFilter.setMemoryBudget(&lutMem, lutMemCap)
				if lutMemCap < maxMem {
					preFilter.setFailOpenOnBudget(true)
				}
			}
		}
		defer preFilter.release()
	}
	emptyMeta := RowMeta{}

	// For dictPreAggStr and dictPreAggStrAggs with a selective non-same-column
	// filter (e.g. ClickBench Q39 or JSONBench Q4/Q5), drop partDictBeneficial
	// so PreFilterGranule enables zero-copy granules AND full intra-part
	// multi-core splitting. Worker-local part-scoped accumulation keyed by
	// (Generation, PartID) preserves O(dictLen) pre-aggregation across
	// consecutive granules of the same part.
	allowPartAggSplit := true
	if hooks := radixTestHooks.Load(); hooks != nil && hooks.forceDisablePartAggSplit {
		allowPartAggSplit = false
	}
	if plan.dictPreAggStrAggs && allowPartAggSplit {
		// Floating-point SUM/AVG addition is non-associative; splitting a single
		// part across workers can change rounding/cancellation order.
		for _, spec := range plan.aggs {
			if spec.isFloat && (spec.op == AggSum || spec.op == AggAvg) {
				allowPartAggSplit = false
				break
			}
		}
	}
	usePartScopedGranuleDictPreAgg := (plan.dictPreAggStr || (plan.dictPreAggStrAggs && allowPartAggSplit)) &&
		preFilter != nil &&
		!sameColDictFilter &&
		!useLeadingKeySample &&
		!isSampled

	partDictBeneficial := sameColDictFilter ||
		(plan.dictPreAggStr && !usePartScopedGranuleDictPreAgg) ||
		(plan.dictPreAggStrAggs && !usePartScopedGranuleDictPreAgg) ||
		plan.dictPreAggStrNoAgg ||
		(computedLUTCache == nil && hasStrComputedKey)

	var (
		preCols             []string
		usePreFilterGranule bool
		preFilterCountsScan bool
		leadPreSlot         = -1
		leadSample          = radixLeadKeySample{
			leadShift:       leadShift,
			leadSampleLimit: leadSampleLimit,
		}
		probeMeta     radixLeadProbeMeta
		scanZonePreds = zonePreds
	)
	if useLeadingKeySample {
		leadName := cp.columnarFields[plan.intKeys[0].colSlot]
		if allowValueSetProbe && keep <= 64 {
			hooks := radixTestHooks.Load()
			allowProbe := (hooks == nil || hooks.forceSampleParts == 0) &&
				(cp.filterExpr == nil || (hasFastFilter && !hasDictFilterPred)) &&
				cp.shouldProbeRadixLeadingKey(ctx, leadName)
			if allowProbe {
				targetK := keep + min(max(keep/4, 2), 8)
				if targetK > 64 {
					targetK = 64
				}
				minRequired := 1
				if plan.numIntKeys == 1 && !plan.hasStrKey {
					minRequired = keep
				}
				var probeFilter []columnarFastPred
				if cp.filterExpr != nil {
					probeFilter = fastFilter
				}
				probed, pMeta, probeErr := cp.probeRadixLeadingKeySample(ctx, leadName, probeFilter, zonePreds, targetK, minRequired, selChunkCap, scanCount, maxScan)
				probeMeta = pMeta
				if probeErr != nil {
					return nil, true, false, probeErr
				}
				if probed.useValueSet {
					leadSample = probed
					if usedValueSetOut != nil {
						*usedValueSetOut = true
					}
					sampleZPs := leadSample.zonePredicates(leadName)
					if len(sampleZPs) > 0 {
						merged := make([]collections.ColumnZonePredicate, len(zonePreds), len(zonePreds)+len(sampleZPs))
						copy(merged, zonePreds)
						merged = append(merged, sampleZPs...)
						scanZonePreds = merged
					}
				}
			}
		}
		if preFilter != nil {
			baseCols := preFilter.preFilterColumns()
			preCols = make([]string, len(baseCols), len(baseCols)+1)
			copy(preCols, baseCols)
			for i, name := range preCols {
				if name == leadName {
					leadPreSlot = i
					break
				}
			}
			if leadPreSlot < 0 {
				leadPreSlot = len(preCols)
				preCols = append(preCols, leadName)
			}
		} else {
			preCols = []string{leadName}
			leadPreSlot = 0
		}
		usePreFilterGranule = true
		preFilterCountsScan = true
	} else {
		usePreFilterGranule = preFilter != nil && !partDictBeneficial
		preFilterCountsScan = preFilter != nil
		preCols = preFilter.preFilterColumns()
	}
	useZeroCopyGranules := !usePreFilterGranule && preFilter == nil && !partDictBeneficial && !(hasPushedFilter && fastFilterHasNonEmptyDictPred(fastFilter, cp.columnarFields, dictReqs))
	populateDictHashes := wantPopulateDictHashes(plan.hasStrKey && !useLeadingKeySample && len(dictReqs) == 0)

	scanOpts := collections.ColumnarBatchScanOptions{
		EnforceRLS:                    true,
		Workers:                       phase1Workers,
		ZonePredicates:                scanZonePreds,
		FilterOnlyColumns:             filterOnlyCols,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
		PopulateDictHashes:            populateDictHashes,
		DictRequirements:              dictReqs,
		ZeroCopyGranules:              useZeroCopyGranules,
		AcceptDictCodesU32:            wantAcceptDictCodesU32(),
		PreFilterColumns:              preCols,
	}
	if useLeadingKeySample {
		if preFilter != nil {
			basePreFn := preFilter.makePreFilterGranuleFn(ctx, scanCount, maxScan, nil)
			scanOpts.PreFilterGranule = func(workerID int, preBatch *collections.ProjectedColumnBatch) (bool, error) {
				keepGran, err := basePreFn(workerID, preBatch)
				if err != nil || !keepGran {
					return false, err
				}
				matchedRows.Add(1)
				return granuleHasLeadingKeySampleSpec(preBatch, leadPreSlot, &leadSample), nil
			}
		} else {
			scanOpts.PreFilterGranule = func(_ int, preBatch *collections.ProjectedColumnBatch) (bool, error) {
				if err := ctx.Err(); err != nil {
					return false, err
				}
				vc := columnarBatchVisibleRows(preBatch)
				if n := scanCount.Add(vc); maxScan > 0 && n > maxScan {
					return false, ErrScanLimitExceeded
				}
				if preBatch.Rows == 0 || vc == 0 {
					return false, nil
				}
				matchedRows.Add(vc)
				return granuleHasLeadingKeySampleSpec(preBatch, leadPreSlot, &leadSample), nil
			}
		}
	} else if usePreFilterGranule {
		scanOpts.PreFilterGranule = preFilter.makePreFilterGranuleFn(ctx, scanCount, maxScan, nil)
	} else {
		scanOpts.PreFilter = preFilter.makePreFilterFn(ctx, scanCount, maxScan, nil)
	}

	scanStats, err := cp.col.ScanProjectedColumnsParallel(ctx, cp.columnarFields, scanOpts, func(workerID int, batch *collections.ProjectedColumnBatch) error {
		ws, err := getWorker(workerID)
		if err != nil {
			return err
		}
		var visCount int64
		if !preFilterCountsScan {
			visCount = columnarBatchVisibleRows(batch)
			if n := scanCount.Add(visCount); maxScan > 0 && n > maxScan {
				return ErrScanLimitExceeded
			}
		}
		if batch.Rows == 0 {
			return nil
		}
		if !batchMatchesRadixPlan(batch, plan) || radixForceFallbackAfterScan.Load() {
			return errRadixFallback
		}

		perWorkerPreAggBudget := int64(-1)
		if maxMem > 0 {
			remPreAgg := preAggMemCap - computedLUTCacheCap
			if remPreAgg > 0 {
				perWorkerPreAggBudget = remPreAgg / int64(phase1Workers)
			} else {
				perWorkerPreAggBudget = 0
			}
		}

		allPredsTrue := hasFastFilter && allColumnarFastPredsAlwaysTrue(batch, fastFilter, cp.opts.NullSemantics)
		filtered := false
		var matched []int
		var dictFilterLUT []uint8
		if cp.filterExpr != nil && !allPredsTrue {
			pushedDictFilter := false
			partLUTsBudgetFailed := false
			var (
				fetchedLUTs     [][]uint8
				fetchedOrder    []int
				haveFetchedLUTs bool
			)
			if sameColDictFilter && validateDictFilterBatch(batch, fastFilter, cp.opts.NullSemantics) {
				sc := &batch.Columns[plan.strKeySlot]
				dictLen := radixDictLen(sc)
				fitsPreAgg, _ := admitRadixDictPreAgg(plan, dictLen, perWorkerPreAggBudget)
				if fitsPreAgg {
					var luts [][]uint8
					var order []int
					var allTrue, impossible bool
					haveLUTs := false
					if cachedLuts, cachedOrder, cached := preFilter.consumeCachedActiveLUTs(workerID, batch); cached {
						luts, order = cachedLuts, cachedOrder
						haveLUTs = true
					} else {
						var ok bool
						luts, order, allTrue, impossible, ok = ws.partLUTs.evalActiveLUTs(batch, fastFilter, cp.opts.NullSemantics)
						if err := ws.partLUTs.takeBudgetErr(); err != nil {
							if !(errors.Is(err, ErrMemoryLimitExceeded) && lutMemCap > 0 && lutMemCap < maxMem) {
								return err
							}
							partLUTsBudgetFailed = true
							ok = false
						}
						if impossible {
							return nil
						}
						haveLUTs = ok
					}
					if haveLUTs {
						if allTrue || len(order) == 0 {
							pushedDictFilter = true
						} else if len(order) == 1 {
							dictFilterLUT = luts[order[0]]
							pushedDictFilter = true
						} else {
							src0 := luts[order[0]]
							lut, lutErr := ws.partLUTs.ensureLUTBuf(len(fastFilter), len(src0))
							if lutErr != nil {
								if !(errors.Is(lutErr, ErrMemoryLimitExceeded) && lutMemCap > 0 && lutMemCap < maxMem) {
									return lutErr
								}
								// Retain the already-fetched individual LUTs so the
								// row-mask fallback below reuses them directly instead
								// of re-consuming the invalidated PREWHERE cache or
								// falling back to per-row string evaluation.
								fetchedLUTs = luts
								fetchedOrder = order
								haveFetchedLUTs = true
								if hooks := radixTestHooks.Load(); hooks != nil && hooks.onCombinedLUTFallback != nil {
									hooks.onCombinedLUTFallback()
								}
							} else {
								copy(lut, src0)
								anyCombined := true
								for oi := 1; oi < len(order); oi++ {
									other := luts[order[oi]]
									anyHit := false
									for ci := range lut {
										if lut[ci] != 0 && other[ci] != 0 {
											anyHit = true
										} else {
											lut[ci] = 0
										}
									}
									if !anyHit {
										anyCombined = false
										break
									}
								}
								if !anyCombined {
									return nil
								}
								dictFilterLUT = lut
								pushedDictFilter = true
							}
						}
					}
				}
			}
			if !pushedDictFilter {
				filtered = true
				fastMatched := false
				ensureBoundedSelBuf := func() []int {
					if cap(ws.selRows) != selChunkCap {
						if ws.selRows != nil {
							releaseRadixSelRowsSlab(ws.selRows)
						}
						ws.selRows = acquireRadixSelRowsSlab(selChunkCap, true)
					}
					return ws.selRows[:0:selChunkCap]
				}
				var dictAcc radixChunkedDictPreAgg
				batchComputedLUTs := radixBatchComputedLUTs{
					deferDictFlush:  selChunkCap > 0,
					deferRawI64Sync: selChunkCap > 0,
				}
				if selChunkCap > 0 && !usePartScopedGranuleDictPreAgg {
					dictAcc = initRadixChunkedDictPreAgg(plan, batch, ws, perWorkerPreAggBudget)
				}
				isCompositeDictPreAgg := plan.shape == radixShapeInt64String || plan.shape == radixShapeInt64Int64String
				finishChunked := func(chunkErr error) error {
					batchComputedLUTs.syncOpenScatterCursors(ws)
					if chunkErr != nil {
						dictAcc.abort()
						if isCompositeDictPreAgg && batchComputedLUTs.deferDictFlush && ws.localPreAgg != nil {
							ws.localPreAgg.resetWindow()
						}
						return chunkErr
					}
					if err := dictAcc.flush(ctx, cp, store, scatterShift, activeParts); err != nil {
						return err
					}
					if isCompositeDictPreAgg && batchComputedLUTs.deferDictFlush && ws.localPreAgg != nil &&
						(ws.localPreAgg.count > 0 || ws.localPreAgg.windowRows > 0) {
						flushBudget := perWorkerPreAggBudget
						if flushBudget >= 0 {
							if used := ws.computedLUTRetainedBytes(); used >= flushBudget {
								flushBudget = 0
							} else {
								flushBudget -= used
							}
						}
						return ws.finishLocalPreAggDictBatch(ctx, &batch.Columns[plan.strKeySlot], store, scatterShift, flushBudget)
					}
					return nil
				}
				// dispatchPartitionChunk sends rows that have already satisfied
				// the full WHERE clause directly to sampling and partitioning
				// (without re-evaluating residual conjuncts). When a dictionary
				// pre-agg fast path applies, chunks accumulate into batch-wide
				// state and emit once when the batch finishes.
				dispatchPartitionChunk := func(chunk []int) error {
					if len(chunk) == 0 {
						return nil
					}
					if hooks := radixTestHooks.Load(); hooks != nil && hooks.onSelectionChunk != nil {
						hooks.onSelectionChunk()
					}
					if useLeadingKeySample {
						chunk = filterRowsByLeadingKeySampleSpec(batch, plan.intKeys[0].colSlot, &leadSample, true, chunk, chunk[:0])
						if len(chunk) == 0 {
							return nil
						}
					} else if isSampled {
						matchedRows.Add(int64(len(chunk)))
					}
					if usePartScopedGranuleDictPreAgg {
						handled, err := ws.accumulatePartDictPreAggChunk(ctx, cp, plan, batch, store, scatterShift, activeParts, perWorkerPreAggBudget, true, chunk)
						if err != nil || handled {
							return err
						}
					}
					if dictAcc.enabled() {
						return dictAcc.consumeChunk(ctx, chunk, cp.opts.NullSemantics)
					}
					return cp.partitionBatchRadixWithLUTs(ctx, plan, batch, ws, store, scatterShift, activeParts, isSampled, perWorkerPreAggBudget, true, chunk, nil, &batchComputedLUTs)
				}
				// dispatchPushedChunk evaluates any residual conjuncts on rows
				// selected by pushed predicates before dispatching to partition.
				dispatchPushedChunk := func(chunk []int) error {
					if len(chunk) == 0 {
						return nil
					}
					if hasResidualFilter {
						if ws.scratch == nil {
							ws.scratch = AcquireExecutorScratch(maxMem)
							ws.scratch.EnsureTuple(cp.totalRowSlots)
						}
						w := 0
						for i, r := range chunk {
							if i&1023 == 0 {
								if err := ctx.Err(); err != nil {
									return err
								}
							}
							fillTupleFromColumnBatch(ws.scratch.Tuple, batch.Columns, r)
							pass, evalErr := evalResidualExprs(residualFilter, ws.scratch.Tuple, emptyMeta, &ws.scratch.RowArena, cp.opts.NullSemantics)
							ws.scratch.RowArena.Reset()
							if evalErr != nil {
								return evalErr
							}
							if pass {
								chunk[w] = r
								w++
							}
						}
						chunk = chunk[:w]
						if len(chunk) == 0 {
							return nil
						}
					}
					return dispatchPartitionChunk(chunk)
				}
				if hasPushedFilter {
					if haveFetchedLUTs {
						if selChunkCap > 0 {
							return finishChunked(evalColumnarDictFilterMaskWithLUTsChunked(ctx, batch, fastFilter, fetchedLUTs, fetchedOrder, ensureBoundedSelBuf(), selChunkCap, cp.opts.NullSemantics, dispatchPushedChunk))
						}
						matched = evalColumnarDictFilterMaskWithLUTs(batch, fastFilter, fetchedLUTs, fetchedOrder, ws.selRows[:0])
						ws.selRows = matched[:0]
						fastMatched = true
					} else if cachedLuts, cachedOrder, cached := preFilter.consumeCachedActiveLUTs(workerID, batch); cached {
						if selChunkCap > 0 {
							return finishChunked(evalColumnarDictFilterMaskWithLUTsChunked(ctx, batch, fastFilter, cachedLuts, cachedOrder, ensureBoundedSelBuf(), selChunkCap, cp.opts.NullSemantics, dispatchPushedChunk))
						}
						matched = evalColumnarDictFilterMaskWithLUTs(batch, fastFilter, cachedLuts, cachedOrder, ws.selRows[:0])
						ws.selRows = matched[:0]
						fastMatched = true
					} else if !partLUTsBudgetFailed {
						if luts, order, allTrue, impossible, ok := ws.partLUTs.evalActiveLUTs(batch, fastFilter, cp.opts.NullSemantics); ok {
							if impossible {
								return nil
							}
							if allTrue || len(order) == 0 {
								if hasResidualFilter {
									if selChunkCap > 0 {
										return finishChunked(emitVisibleRowChunks(ctx, batch, ensureBoundedSelBuf(), selChunkCap, dispatchPushedChunk))
									}
									matched = fillAllVisibleRowIndices(batch, ws.selRows[:0])
									ws.selRows = matched[:0]
								} else {
									filtered = false
								}
							} else {
								if selChunkCap > 0 {
									return finishChunked(evalColumnarDictFilterMaskWithLUTsChunked(ctx, batch, fastFilter, luts, order, ensureBoundedSelBuf(), selChunkCap, cp.opts.NullSemantics, dispatchPushedChunk))
								}
								matched = evalColumnarDictFilterMaskWithLUTs(batch, fastFilter, luts, order, ws.selRows[:0])
								ws.selRows = matched[:0]
							}
							fastMatched = true
						} else if err := ws.partLUTs.takeBudgetErr(); err != nil {
							if !(errors.Is(err, ErrMemoryLimitExceeded) && lutMemCap > 0 && lutMemCap < maxMem) {
								return err
							}
						}
					}
					if !fastMatched {
						if selChunkCap > 0 {
							ok, err := evalColumnarFastFilterMaskNoLUTChunked(ctx, batch, fastFilter, ensureBoundedSelBuf(), selChunkCap, cp.opts.NullSemantics, dispatchPushedChunk)
							if err != nil {
								return finishChunked(err)
							}
							if ok {
								return finishChunked(nil)
							}
						} else {
							rows, ok, err := evalColumnarFastFilterMaskNoLUT(ctx, batch, fastFilter, ws.selRows[:0], cp.opts.NullSemantics)
							if err != nil {
								return err
							}
							if ok {
								matched = rows
								ws.selRows = matched[:0]
								fastMatched = true
							}
						}
					}
				}
				if fastMatched && hasResidualFilter && len(matched) > 0 {
					if ws.scratch == nil {
						ws.scratch = AcquireExecutorScratch(maxMem)
						ws.scratch.EnsureTuple(cp.totalRowSlots)
					}
					w := 0
					for i, r := range matched {
						if i&1023 == 0 {
							if err := ctx.Err(); err != nil {
								return err
							}
						}
						fillTupleFromColumnBatch(ws.scratch.Tuple, batch.Columns, r)
						pass, evalErr := evalResidualExprs(residualFilter, ws.scratch.Tuple, emptyMeta, &ws.scratch.RowArena, cp.opts.NullSemantics)
						ws.scratch.RowArena.Reset()
						if evalErr != nil {
							return evalErr
						}
						if pass {
							matched[w] = r
							w++
						}
					}
					matched = matched[:w]
					ws.selRows = matched[:0]
				}
				if !fastMatched {
					if batchHasLightDictOnlyColumn(batch) {
						return collections.ErrColumnQueryPlanUnsupported
					}
					if ws.scratch == nil {
						ws.scratch = AcquireExecutorScratch(maxMem)
						ws.scratch.EnsureTuple(cp.totalRowSlots)
					}
					vis := batch.Visible
					if selChunkCap > 0 {
						sel := ensureBoundedSelBuf()
						for r := 0; r < batch.Rows; r++ {
							if r&1023 == 0 {
								if err := ctx.Err(); err != nil {
									return finishChunked(err)
								}
							}
							if vis != nil && !vis[r] {
								continue
							}
							fillTupleFromColumnBatch(ws.scratch.Tuple, batch.Columns, r)
							pass, evalErr := cp.filterExpr.EvalBool(ws.scratch.Tuple, emptyMeta, &ws.scratch.RowArena, cp.opts.NullSemantics)
							ws.scratch.RowArena.Reset()
							if evalErr != nil {
								return finishChunked(evalErr)
							}
							if pass {
								sel = append(sel, r)
								if len(sel) >= selChunkCap {
									if err := dispatchPartitionChunk(sel); err != nil {
										return finishChunked(err)
									}
									sel = sel[:0]
								}
							}
						}
						if len(sel) > 0 {
							if err := dispatchPartitionChunk(sel); err != nil {
								return finishChunked(err)
							}
						}
						return finishChunked(nil)
					}
					sel := ws.selRows[:0]
					for r := 0; r < batch.Rows; r++ {
						if r&1023 == 0 {
							if err := ctx.Err(); err != nil {
								return err
							}
						}
						if vis != nil && !vis[r] {
							continue
						}
						fillTupleFromColumnBatch(ws.scratch.Tuple, batch.Columns, r)
						pass, evalErr := cp.filterExpr.EvalBool(ws.scratch.Tuple, emptyMeta, &ws.scratch.RowArena, cp.opts.NullSemantics)
						ws.scratch.RowArena.Reset()
						if evalErr != nil {
							return evalErr
						}
						if pass {
							sel = append(sel, r)
						}
					}
					matched = sel
					ws.selRows = sel[:0]
				}
				if filtered && len(matched) == 0 {
					return nil
				}
			}
		}

		if useLeadingKeySample {
			if selChunkCap > 0 && !filtered {
				if cap(ws.selRows) < selChunkCap || cap(ws.selRows) > selChunkCap {
					ws.selRows = make([]int, 0, selChunkCap)
				}
				selBuf := ws.selRows[:0:selChunkCap]
				isCompositeDictPreAgg := plan.shape == radixShapeInt64String || plan.shape == radixShapeInt64Int64String
				batchComputedLUTs := radixBatchComputedLUTs{deferDictFlush: true}
				chunkErr := emitLeadingKeySampleRowChunksSpec(ctx, batch, plan.intKeys[0].colSlot, &leadSample, selBuf, selChunkCap, func(chunk []int) error {
					return cp.partitionBatchRadixWithLUTs(ctx, plan, batch, ws, store, scatterShift, activeParts, isSampled, perWorkerPreAggBudget, true, chunk, dictFilterLUT, &batchComputedLUTs)
				})
				if chunkErr != nil {
					if isCompositeDictPreAgg && ws.localPreAgg != nil {
						ws.localPreAgg.resetWindow()
					}
					return chunkErr
				}
				if isCompositeDictPreAgg && ws.localPreAgg != nil &&
					(ws.localPreAgg.count > 0 || ws.localPreAgg.windowRows > 0) {
					return ws.finishLocalPreAggDictBatch(ctx, &batch.Columns[plan.strKeySlot], store, scatterShift, perWorkerPreAggBudget)
				}
				return nil
			}
			matched = filterRowsByLeadingKeySampleSpec(batch, plan.intKeys[0].colSlot, &leadSample, filtered, matched, ws.selRows[:0])
			ws.selRows = matched[:0]
			filtered = true
			if len(matched) == 0 {
				return nil
			}
		} else if isSampled {
			if filtered {
				matchedRows.Add(int64(len(matched)))
			} else {
				if preFilter != nil {
					visCount = columnarBatchVisibleRows(batch)
				}
				matchedRows.Add(visCount)
			}
		}

		if usePartScopedGranuleDictPreAgg && dictFilterLUT == nil {
			handled, accErr := ws.accumulatePartDictPreAggChunk(ctx, cp, plan, batch, store, scatterShift, activeParts, perWorkerPreAggBudget, filtered, matched)
			if accErr != nil {
				return accErr
			}
			if handled {
				if selChunkCap > 0 && cap(ws.selRows) > selChunkCap {
					releaseRadixSelRowsSlab(ws.selRows)
					ws.selRows = nil
				}
				return nil
			}
		} else if ws.partDictActive {
			if ferr := ws.flushPartDictPreAgg(ctx, cp, store); ferr != nil {
				return ferr
			}
		}

		err = cp.partitionBatchRadix(ctx, plan, batch, ws, store, scatterShift, activeParts, isSampled, perWorkerPreAggBudget, filtered, matched, dictFilterLUT)
		if selChunkCap > 0 && cap(ws.selRows) > selChunkCap {
			releaseRadixSelRowsSlab(ws.selRows)
			ws.selRows = nil
		}
		return err
	})
	preFilter.release()
	for _, ws := range wStates {
		if ws != nil {
			ws.partLUTs.release()
			ws.releaseL1StageScratch()
			ws.lutCache = nil
			ws.lastLUTKey = [2]radixComputedLUTKey{}
			ws.lastLUTEntry = [2]*radixComputedLUTEntry{}
		}
	}
	computedLUTCache = nil
	if err != nil {
		for _, ws := range wStates {
			if ws != nil {
				ws.clearPartDictPreAgg()
			}
		}
		if errors.Is(err, errRadixFallback) {
			return nil, false, false, nil
		}
		canRetryDict := allowOptionalDictReserve && maxMem > 0 && (dictPinCap > 0 || lutMemCap > 0 || preAggMemCap > 0)
		canRetryFewerWorkers := maxMem > 0 && workers > 1
		if errors.Is(err, errRadixOversizeAdmission) && !canRetryDict && !canRetryFewerWorkers {
			return nil, true, false, ErrMemoryLimitExceeded
		}
		return nil, true, false, err
	}
	// Flush any pending worker-local part-scoped dictPreAggStr accumulators
	// before flushRadixPhase1Workers flushes worker staging slabs to store.
	if usePartScopedGranuleDictPreAgg {
		for _, ws := range wStates {
			if ws != nil && ws.partDictActive {
				if ferr := ws.flushPartDictPreAgg(ctx, cp, store); ferr != nil {
					return nil, true, false, ferr
				}
			}
		}
	}
	if useLeadingKeySample {
		if hook := radixLeadSampleStatsHook.Load(); hook != nil && *hook != nil {
			(*hook)(radixLeadSampleTestStats{
				usedValueSet:        leadSample.useValueSet,
				sampleSize:          len(leadSample.values),
				contiguous:          leadSample.contiguous,
				populateDictHashes:  populateDictHashes,
				partsTotal:          scanStats.PartsTotal,
				partsPruned:         scanStats.PartsPruned,
				granulesScanned:     scanStats.GranulesScanned,
				granulesPruned:      scanStats.GranulesPruned,
				preFilterGranPruned: scanStats.PreFilterGranulesPruned,
				probeChunkCap:       probeMeta.chunkCap,
				probeMaxChunkLen:    probeMeta.maxChunkLen,
				probeMaxBatchRows:   probeMeta.maxBatchRows,
			})
		}
	}

	// Flush all remaining worker local pre-aggregators and staging buffers into
	// partition store in parallel across active Phase-1 workers (staggered start
	// partition per worker to avoid lockstep contention on partition mutexes).
	if err := flushRadixPhase1Workers(ctx, wStates, store, scatterShift, activeParts); err != nil {
		return nil, true, false, err
	}
	if err := store.SealForRead(); err != nil {
		return nil, true, false, err
	}
	dictRefs := dictReg.snapshot()
	pinnedDictMem := dictReg.pinnedBytes()
	if plan.supportsDictRef() {
		if len(dictRefs) > 1 {
			radixDictRefLastPassRefs.Store(int64(len(dictRefs) - 1))
		} else {
			radixDictRefLastPassRefs.Store(0)
		}
		radixDictRefLastPassPinnedBytes.Store(pinnedDictMem)
	}

	// Check if any non-empty partitions exist.
	var totalRows int64
	var totalBytes int64
	var maxPartRows int64
	var maxPartTblEst int64
	nonEmptyParts := 0
	for p := 0; p < activeParts; p++ {
		rc := store.PartitionRowCount(p)
		if rc > 0 {
			nonEmptyParts++
			totalRows += rc
			tb := store.PartitionTotalBytes(p)
			totalBytes += tb
			if rc > maxPartRows {
				maxPartRows = rc
			}
			canZC := plan.hasStrKey && !store.parts[p].spilled && uint64(tb) <= math.MaxUint32
			tblEst := plan.worstCasePhase2TableBytes(rc, tb, canZC)
			if canZC {
				tblEst += radixChunkRefsWorstCaseBytes(len(store.parts[p].chunks))
			}
			if tblEst > maxPartTblEst {
				maxPartTblEst = tblEst
			}
		}
	}
	if totalRows == 0 {
		if isSampled && (matchedRows.Load() > 0 || leadSample.useValueSet) {
			// Matching rows existed outside the sampled partitions or value-set
			// zone predicates may have pruned non-empty parts/granules: fall back.
			return nil, true, false, nil
		}
		stats.RowsExamined = scanCount.Load()
		stats.PrimaryDocsRead = 0
		stats.FullDocsMaterialized = 0
		recordColumnarScanStats(stats, scanStats)
		notifyColumnarPreFilterStatsHook(scanStats)
		stats.GroupsCreated = 0
		stats.MemoryBytesUsed = 0
		recordRadixTelemetry(numParts, store, 0, 0, false, isSampled, isFallbackFromSample)
		return nil, true, true, nil
	}

	estTopKWinners := keep
	if totalRows > 0 && int64(estTopKWinners) > totalRows {
		estTopKWinners = int(totalRows)
	}

	// Ensure Phase 2 has enough RAM headroom for active hash tables. On large
	// budgets (>= 1 GiB) where 512/1024 partitions keep per-worker working sets
	// small, reserve max(maxMem/8, 2*p2Workers*estPartMem) (capped at maxMem/2)
	// instead of unconditionally spilling down to maxMem/2.
	if maxMem > 0 {
		p2TargetLive := maxMem / 2
		if maxMem >= 1<<30 {
			estPartMem := maxPartRows * plan.entryBytesEstimate()
			if estPartMem < 4096 {
				estPartMem = 4096
			}
			p2CapWorkers := workers
			if nonEmptyParts < p2CapWorkers {
				p2CapWorkers = nonEmptyParts
			}
			reserve := int64(p2CapWorkers) * estPartMem * 2
			if minReserve := maxMem / 8; reserve < minReserve {
				reserve = minReserve
			}
			if reserve < maxMem/2 {
				p2TargetLive = maxMem - reserve
			}
		}
		topKReserve := int64(0)
		if mode == radixOutTopK && estTopKWinners > 0 {
			avgRowBytes := plan.entryBytesEstimate() + 256
			if totalRows > 0 {
				if est := (totalBytes / totalRows) * 3; est > avgRowBytes {
					avgRowBytes = est
				}
			}
			// Reserve headroom in the shared Phase-2 budget for the global Top-K
			// heap (backing array + materialized winner tuples) without clamping
			// away the adaptive large-memory target for small LIMIT queries.
			topKReserve = estimateCappedTopKReserve(estTopKWinners, radixTopKItemStructBytes+avgRowBytes, maxMem/2)
			p2TargetLive -= topKReserve
			if p2TargetLive < 0 {
				p2TargetLive = 0
			}
		}
		if pinnedDictMem > 0 {
			if p2TargetLive > pinnedDictMem {
				p2TargetLive -= pinnedDictMem
			} else {
				p2TargetLive = 0
			}
		}
		if err := store.EnsureMaxLiveBytes(p2TargetLive); err != nil {
			return nil, true, false, err
		}
	}

	// Choose bounded Phase 2 worker concurrency based on per-partition memory estimate.
	p2Workers := workers
	if nonEmptyParts < p2Workers {
		p2Workers = nonEmptyParts
	}
	if mode == radixOutUnorderedLimit && cp.havingExpr == nil && keep <= 4096 {
		// On unordered LIMIT (e.g. Q17), aggregate 1 partition at a time so we
		// stop after the very first partition that supplies Offset+Limit groups
		// instead of speculatively hashing P2 workers' worth of partitions.
		p2Workers = 1
	}
	var partBudget int64
	if maxMem > 0 {
		htTotalBudget := maxMem - store.LiveMemBytes() - pinnedDictMem
		if mode == radixOutTopK && estTopKWinners > 0 {
			avgRowBytes := plan.entryBytesEstimate() + 256
			if totalRows > 0 {
				if est := (totalBytes / totalRows) * 3; est > avgRowBytes {
					avgRowBytes = est
				}
			}
			topKReserve := estimateCappedTopKReserve(estTopKWinners, radixTopKItemStructBytes+avgRowBytes, htTotalBudget/2)
			htTotalBudget -= topKReserve
		}
		minHTBudget := maxMem / 2
		if mode == radixOutTopK && keep > 0 {
			minHTBudget = max(maxMem/4, int64(16*1024))
		}
		if maxMem >= 1<<30 {
			minHTBudget = maxMem / 8
		}
		if avail := maxMem - store.LiveMemBytes() - pinnedDictMem; minHTBudget > avail {
			minHTBudget = avail
		}
		if htTotalBudget < minHTBudget {
			htTotalBudget = minHTBudget
		}
		estPartMem := maxPartRows * plan.entryBytesEstimate()
		if (mode == radixOutTopK || maxMem <= 4<<20) && maxPartTblEst > estPartMem {
			estPartMem = maxPartTblEst
		}
		if estPartMem < 4096 {
			estPartMem = 4096
		}
		for p2Workers > 1 && int64(p2Workers)*estPartMem > htTotalBudget {
			p2Workers--
		}
		if p2Workers > 1 {
			var maxSpillRead int64
			for p := 0; p < activeParts; p++ {
				if r := store.PartitionSpillReadMemBytes(p); r > maxSpillRead {
					maxSpillRead = r
				}
			}
			if maxSpillRead > 0 {
				for p2Workers > 1 && int64(p2Workers)*maxSpillRead > htTotalBudget/2 {
					p2Workers--
				}
			}
		}
		partBudget = htTotalBudget / int64(p2Workers)
		if partBudget < 1024 {
			partBudget = 1024
		}
	}

	collectorMaxMem := maxMem
	if maxMem > 0 && pinnedDictMem > 0 {
		if collectorMaxMem > pinnedDictMem {
			collectorMaxMem -= pinnedDictMem
		} else {
			collectorMaxMem = 1
		}
	}
	collector := &radixPhase2Collector{
		cp:            cp,
		mode:          mode,
		keep:          keep,
		maxMem:        collectorMaxMem,
		store:         store,
		pinnedDictMem: pinnedDictMem,
		useSink:       cp.canStreamGroupRowsNoDistinct() && mode == radixOutAll,
	}
	store.readBudget = collector
	collector.observePeakMem(store.LiveMemBytes() + pinnedDictMem)

	p2Ctx, cancelP2 := context.WithCancel(ctx)
	defer cancelP2()

	var (
		nextPart atomic.Int64
		p2Err    error
		errOnce  sync.Once
		wg       sync.WaitGroup
	)
	setErr := func(e error) {
		if e != nil {
			errOnce.Do(func() {
				p2Err = e
				cancelP2()
			})
		}
	}

	var aggregatePartitionRec func(
		wCtx context.Context,
		st *radixSpillStore,
		partIdx int,
		partSeq int64,
		depth int,
		seed uint64,
		budget int64,
		reusableTbl **radixPartTable,
		l2Split **radixL2SubSplitter,
		chunkScratch *[]byte,
		scratch *ExecutorScratch,
		heldBytesFn func() int64,
	) error

	aggregatePartitionRec = func(
		wCtx context.Context,
		st *radixSpillStore,
		partIdx int,
		partSeq int64,
		depth int,
		seed uint64,
		budget int64,
		reusableTbl **radixPartTable,
		l2Split **radixL2SubSplitter,
		chunkScratch *[]byte,
		scratch *ExecutorScratch,
		heldBytesFn func() int64,
	) error {
		curHeldBytes := func() int64 {
			if heldBytesFn == nil {
				return 0
			}
			return heldBytesFn()
		}
		if err := wCtx.Err(); err != nil {
			return err
		}
		if mode == radixOutUnorderedLimit && collector.foundGroups.Load() >= int64(keep) {
			collector.earlyStop.Store(true)
			st.ReleasePartition(partIdx)
			return nil
		}
		rc := st.PartitionRowCount(partIdx)
		if rc == 0 {
			st.ReleasePartition(partIdx)
			return nil
		}
		tb := st.PartitionTotalBytes(partIdx)

		// Bound this partition's working table/L2/sub-store budget against the
		// live remaining persistent Phase-2 headroom (excluding transient peer
		// activeHTMem, which live shared admission enforces concurrently so
		// transient worker contention waits instead of causing recursive splits).
		effBudget := budget
		if collector.maxMem > 0 && budget > 0 {
			rem := collector.persistentHeadroomBytes()
			if depth == 0 && mode != radixOutTopK {
				if livePerWorker := rem / int64(max(p2Workers, 1)); livePerWorker > effBudget {
					effBudget = livePerWorker
				}
			}
			if rem < effBudget {
				effBudget = rem
			}
			if effBudget < 4096 {
				effBudget = 4096
			}
		}

		// Adaptive Phase-2 in-memory L2 sub-partitioning: when a depth-0
		// partition's hash table would overflow L2 cache (> 512 KiB), scatter
		// its tuples once into K L2-resident sub-buffers using the already-stored
		// middle hash bits (zero re-hashing) and probe each sub-partition
		// independently in a reusable L2-resident table. Also enabled for spilled
		// fixed-width numeric partitions whenever sub-buffers + sub-table fit
		// inside budget so tight-budget numeric queries retain L2 speed.
		if depth == 0 && (!st.parts[partIdx].spilled || !plan.hasStrKey) && l2Split != nil {
			l2EstRows := rc
			if estDistinct, ok := estimateRadixPartitionDistinct(plan, st, partIdx, rc); ok {
				l2EstRows = estDistinct
			}
			if l2SubParts := chooseRadixL2SubPartitions(plan, l2EstRows, tb, effBudget); l2SubParts > 0 {
				// Release any worker-local reusable table holding a shared
				// budget reservation BEFORE entering L2 so splitter/subTbl
				// holder accounting never misses a held reservation.
				if reusableTbl != nil && *reusableTbl != nil && (*reusableTbl).sharedBudget != nil {
					releaseRadixPartTable(*reusableTbl)
					*reusableTbl = nil
				}
				splitter := *l2Split
				if splitter == nil {
					splitter = acquireRadixL2SubSplitter()
					*l2Split = splitter
				}
				estPerSub := int(tb/int64(l2SubParts)) + int(tb/int64(l2SubParts*16)) + 1024
				if effBudget > 0 {
					maxPerSub := int(effBudget / int64(l2SubParts*2))
					if maxPerSub < 4096 {
						maxPerSub = 4096
					}
					if estPerSub > maxPerSub {
						estPerSub = maxPerSub
					}
				}
				var l2Budget *radixPhase2Collector
				if collector.maxMem > 0 {
					l2Budget = collector
				}
				canRunL2 := splitter.prepareWithBudget(l2SubParts, estPerSub, l2Budget, effBudget)
				subMask := uint64(l2SubParts - 1)
				if canRunL2 {
					splitterHolders := int32(0)
					if splitter.heldHolder {
						splitterHolders = 1
					}
					scatErr := st.ForEachChunkWithHeld(wCtx, partIdx, chunkScratch, splitterHolders, splitter.chargedBytes+curHeldBytes(), func(ch []byte) error {
						if err := splitter.scatterChunk(wCtx, plan, ch, subMask); err != nil {
							return err
						}
						if effBudget > 0 {
							curBufMem := splitter.totalCapBytes()
							if curBufMem > effBudget {
								return errRadixL2BudgetExceeded
							}
							var curMaxCnt, curMaxTB int64
							for sp := 0; sp < l2SubParts; sp++ {
								if sc := splitter.counts[sp]; sc > curMaxCnt {
									curMaxCnt = sc
									curMaxTB = int64(len(splitter.bufs[sp]))
								}
							}
							if curMaxCnt > 0 {
								canSubZC := plan.hasStrKey && uint64(curMaxTB) <= math.MaxUint32
								if curBufMem+plan.worstCasePhase2TableBytes(curMaxCnt, curMaxTB, canSubZC) > effBudget {
									return errRadixL2BudgetExceeded
								}
							}
						}
						return nil
					})
					if scatErr != nil && !errors.Is(scatErr, errRadixL2BudgetExceeded) && !errors.Is(scatErr, errRadixSpillReadBudgetDenied) {
						if collector.maxMem > 0 {
							splitter.release()
						} else {
							splitter.shrinkIfOversized(radixMaxRetainedL2SubBufBytes)
						}
						splitter.releaseBudget()
						st.ReleasePartition(partIdx)
						return scatErr
					}
					canRunL2 = scatErr == nil
				}

				var subBufMem, maxSubCnt, maxSubTB, maxSubDecodeSc, maxSubTblNeed int64
				if canRunL2 {
					subBufMem = splitter.totalCapBytes()
					for sp := 0; sp < l2SubParts; sp++ {
						sc := splitter.counts[sp]
						if sc == 0 {
							continue
						}
						sbLen := int64(len(splitter.bufs[sp]))
						if sc > maxSubCnt {
							maxSubCnt = sc
						}
						if sbLen > maxSubTB {
							maxSubTB = sbLen
						}
						canSubZC := plan.hasStrKey && uint64(sbLen) <= math.MaxUint32
						decodeSc := radixSubTableDecodeScratchBytes(plan, splitter.bufs[sp])
						if decodeSc > maxSubDecodeSc {
							maxSubDecodeSc = decodeSc
						}
						need := plan.worstCasePhase2TableBytes(sc, sbLen, canSubZC) + decodeSc
						if need > maxSubTblNeed {
							maxSubTblNeed = need
						}
						if effBudget > 0 && subBufMem+need > effBudget {
							canRunL2 = false
							break
						}
					}
				}

				// Reserve sub-table headroom separately from splitter buffers so
				// Top-K retries can refund the released sub-table charge while
				// keeping the live splitter buffers charged.
				var subTblReserved int64
				subTblHeld := false
				if canRunL2 && collector.maxMem > 0 && maxSubTblNeed > 0 {
					if collector.tryReserveActiveMemHeld(maxSubTblNeed) {
						subTblReserved = maxSubTblNeed
						subTblHeld = true
					} else {
						canRunL2 = false
					}
				}
				if canRunL2 {
					st.ReleasePartition(partIdx)
					collector.l2SubSplits.Add(1)
					collector.observePeakMem(store.LiveMemBytes() + pinnedDictMem)

					// Precompute suffix-max sub-table requirement for remaining
					// unprocessed sub-partitions so neither per-sub-partition
					// shrinking nor Top-K release callbacks can ever drop the
					// reservation floor below a later larger sub-partition.
					var suffixMaxNeedBuf [16]int64
					var suffixMaxNeed []int64
					if l2SubParts <= len(suffixMaxNeedBuf) {
						suffixMaxNeed = suffixMaxNeedBuf[:l2SubParts]
					} else {
						suffixMaxNeed = make([]int64, l2SubParts)
					}
					if collector.maxMem > 0 && maxSubTblNeed > 0 {
						var runningMax int64
						for sp := l2SubParts - 1; sp >= 0; sp-- {
							sc := splitter.counts[sp]
							if sc > 0 {
								sbLen := int64(len(splitter.bufs[sp]))
								canSubZC := plan.hasStrKey && uint64(sbLen) <= math.MaxUint32
								n := plan.worstCasePhase2TableBytes(sc, sbLen, canSubZC) + radixSubTableDecodeScratchBytes(plan, splitter.bufs[sp])
								if n > maxSubTblNeed {
									n = maxSubTblNeed
								}
								if n < 1024 {
									n = 1024
								}
								if n > runningMax {
									runningMax = n
								}
							}
							suffixMaxNeed[sp] = runningMax
						}
					}

					var subBudget int64
					if effBudget > 0 {
						subBudget = effBudget - subBufMem
						if subBudget < 1024 {
							subBudget = 1024
						}
					}
					if collector.maxMem > 0 && maxSubTblNeed > 0 && (subBudget <= 0 || maxSubTblNeed < subBudget) {
						subBudget = maxSubTblNeed
					}
					releaseSubTblCharge := func() {
						if subTblHeld {
							collector.releaseActiveMemHolder(subTblReserved)
							subTblReserved = 0
							subTblHeld = false
						}
					}
					shrinkSubTblChargeToFloor := func(floor int64) {
						if !subTblHeld {
							return
						}
						// Release any parked worker-local L2 table whose retained
						// footprint exceeds the new floor BEFORE refunding shared
						// memory so peers cannot spend bytes still pinned by it.
						if reusableTbl != nil && *reusableTbl != nil && (floor <= 0 || (*reusableTbl).memBytes() > floor) {
							releaseRadixPartTable(*reusableTbl)
							*reusableTbl = nil
						}
						if floor <= 0 {
							releaseSubTblCharge()
							return
						}
						if subTblReserved > floor {
							excess := subTblReserved - floor
							collector.releaseActiveMem(excess)
							collector.broadcastMemReleased()
							subTblReserved = floor
						}
					}
					var firstErr error
					firstSub := true
					for sp := 0; sp < l2SubParts; sp++ {
						if err := wCtx.Err(); err != nil {
							firstErr = err
							break
						}
						if mode == radixOutUnorderedLimit && collector.foundGroups.Load() >= int64(keep) {
							collector.earlyStop.Store(true)
							break
						}
						subCnt := splitter.counts[sp]
						if subCnt == 0 {
							continue
						}
						subBuf := splitter.bufs[sp]
						subTB := int64(len(subBuf))
						canSubZC := plan.hasStrKey && uint64(subTB) <= math.MaxUint32

						// Pre-size reusableTbl once to maxSubCnt on the first
						// non-empty sub-partition so subsequent sub-partitions
						// incur zero slice reallocations.
						initCnt := subCnt
						initTB := subTB
						if firstSub && (subBudget <= 0 || plan.worstCasePhase2TableBytes(maxSubCnt, maxSubTB, canSubZC)+maxSubDecodeSc <= subBudget) {
							initCnt = maxSubCnt
							initTB = maxSubTB
						}
						firstSub = false

						// Keep the sub-table reservation at or above the suffix-max
						// floor of this and all remaining sub-partitions so
						// subsequent larger sub-partitions never lose headroom.
						if collector.maxMem > 0 && maxSubTblNeed > 0 {
							need := plan.worstCasePhase2TableBytes(initCnt, initTB, canSubZC) + radixSubTableDecodeScratchBytes(plan, subBuf)
							if need > maxSubTblNeed {
								need = maxSubTblNeed
							}
							if need < 1024 {
								need = 1024
							}
							if floor := suffixMaxNeed[sp]; floor > need {
								need = floor
							}
							splitterHolders := int32(0)
							if splitter.heldHolder {
								splitterHolders = 1
							}
							if !subTblHeld {
								if !collector.acquireActiveMemWait(wCtx, need, splitterHolders, splitter.chargedBytes+curHeldBytes()) {
									if err := wCtx.Err(); err != nil {
										firstErr = err
									} else {
										firstErr = ErrMemoryLimitExceeded
									}
									break
								}
								subTblReserved = need
								subTblHeld = true
							} else if need > subTblReserved {
								delta := need - subTblReserved
								if !collector.acquireActiveMemDeltaWait(wCtx, delta, splitterHolders+1, splitter.chargedBytes+subTblReserved+curHeldBytes()) {
									if err := wCtx.Err(); err != nil {
										firstErr = err
									} else {
										firstErr = ErrMemoryLimitExceeded
									}
									break
								}
								subTblReserved = need
							} else if need < subTblReserved {
								shrinkSubTblChargeToFloor(need)
							}
						}
						curSubBudget := subBudget
						if collector.maxMem > 0 && subTblReserved > 0 && (curSubBudget <= 0 || subTblReserved < curSubBudget) {
							curSubBudget = subTblReserved
						}

						var subTbl *radixPartTable
						var err error
						// Under L2 sub-splitting, subTblReserved is already reserved in
						// collector.activeHTMem and curSubBudget <= subTblReserved, so we can
						// reuse a worker-local subTbl directly across sub-partitions even when
						// collector.maxMem > 0 as long as its retained footprint fits curSubBudget.
						reusableFits := reusableTbl != nil && *reusableTbl != nil &&
							(*reusableTbl).sharedBudget == nil &&
							reusableTableFitsBudget(*reusableTbl, plan, initCnt, initTB, canSubZC, curSubBudget)
						if reusableFits {
							subTbl = *reusableTbl
							*reusableTbl = nil
							subTbl.resetForNextPartitionInternal(seed, initCnt, initTB, curSubBudget, canSubZC, true)
						} else {
							if reusableTbl != nil && *reusableTbl != nil {
								releaseRadixPartTable(*reusableTbl)
								*reusableTbl = nil
							}
							// subTblReserved is already reserved in collector.activeHTMem,
							// so pass shared=nil and bound subTbl strictly by curSubBudget <= subTblReserved.
							subTbl, err = acquireRadixPartTableWithSharedBudget(plan, seed, initCnt, initTB, curSubBudget, cp.opts.NullSemantics, cp.opts.ExactIntSumString, canSubZC, true, nil)
						}
						if err == nil {
							subTbl.dictRefs = dictRefs
							subTbl.allSingleRow = true
							subTbl.maxCountStar = 0
							err = subTbl.consumeChunk(wCtx, subBuf)
						}
						if err != nil {
							releaseRadixPartTable(subTbl)
							if errors.Is(err, errRadixPartitionTooLarge) || errors.Is(err, errRadixSharedBudgetDenied) {
								firstErr = ErrMemoryLimitExceeded
							} else {
								firstErr = err
							}
							break
						}
						htMem := subTbl.memBytes()
						collector.observePeakMem(store.LiveMemBytes() + pinnedDictMem)
						subTblReleased := false
						splitterHolders := int32(0)
						if splitter.heldHolder {
							splitterHolders = 1
						}
						l2SelfHolders := splitterHolders
						if subTblHeld {
							l2SelfHolders++
						}
						nextFloor := int64(0)
						if sp+1 < l2SubParts {
							nextFloor = suffixMaxNeed[sp+1]
						}
						var onSubTblDone func() (int32, int64)
						if collector.maxMem > 0 && mode == radixOutTopK {
							onSubTblDone = func() (int32, int64) {
								if !subTblReleased {
									subTblReleased = true
									if len(subTbl.chunkRefs) > 0 {
										clear(subTbl.chunkRefs)
										subTbl.chunkRefs = subTbl.chunkRefs[:0]
									}
									subTbl.dictRefs = nil
									subTbl.zeroCopyChunks = false
									releaseRadixPartTable(subTbl)
									subTbl = nil
									shrinkSubTblChargeToFloor(nextFloor)
									splitter.releaseSubBuf(sp)
								}
								remHolders := int32(0)
								if splitter.heldHolder {
									remHolders++
								}
								if subTblHeld {
									remHolders++
								}
								return remHolders, splitter.chargedBytes + subTblReserved + curHeldBytes()
							}
						}
						harvestErr := collector.harvestTableWithRelease(wCtx, subTbl, partSeq+int64(sp), scratch, onSubTblDone, l2SelfHolders, splitter.chargedBytes+subTblReserved+curHeldBytes())
						if !subTblReleased {
							// Drop chunk and dict references BEFORE advancing to the next sub-partition or resetting splitter.bufs.
							if len(subTbl.chunkRefs) > 0 {
								clear(subTbl.chunkRefs)
								subTbl.chunkRefs = subTbl.chunkRefs[:0]
							}
							subTbl.dictRefs = nil
							subTbl.zeroCopyChunks = false
							if harvestErr == nil && reusableTbl != nil && (curSubBudget <= 0 || htMem <= curSubBudget) && (collector.maxMem <= 0 || sp+1 < l2SubParts) {
								*reusableTbl = subTbl
							} else {
								releaseRadixPartTable(subTbl)
							}
							if collector.maxMem > 0 {
								splitter.releaseSubBuf(sp)
							}
						}
						if harvestErr != nil {
							firstErr = harvestErr
							break
						}
					}
					if collector.maxMem > 0 && reusableTbl != nil && *reusableTbl != nil {
						// Release worker-local reusable table BEFORE releasing subTblCharge
						// so no live table buffers remain uncharged after L2 finishes.
						releaseRadixPartTable(*reusableTbl)
						*reusableTbl = nil
					}
					releaseSubTblCharge()
					if collector.maxMem > 0 {
						// Drop buffers BEFORE releasing their shared budget charge so
						// retained buffers are never left live and uncharged.
						splitter.release()
					} else {
						splitter.shrinkIfOversized(radixMaxRetainedL2SubBufBytes)
					}
					splitter.releaseBudget()
					return firstErr
				}
				// Skew or budget exceeded in L2: drop all temporary buffers BEFORE
				// releasing their shared charge so fallback does not retain
				// unaccounted L2 splitter memory.
				splitter.release()
				splitter.releaseBudget()
			}
		}

		canZeroCopyStr := false
		if plan.hasStrKey && !st.parts[partIdx].spilled {
			canZeroCopyStr = true
			for _, ch := range st.parts[partIdx].chunks {
				if uint64(len(ch)) > math.MaxUint32 {
					canZeroCopyStr = false
					break
				}
			}
		}

		spillReadNeed := int64(0)
		forceDirectRead := false
		if st.parts[partIdx].spilled && st.readBudget != nil && st.readBudget.maxMem > 0 {
			spillReadNeed = st.PartitionSpillReadMemBytes(partIdx)
			minReadNeed := st.PartitionSpillMinReadMemBytes(partIdx)
			if collector.maxMem > 0 {
				if spillReadNeed+4096 > collector.persistentHeadroomBytes() {
					spillReadNeed = minReadNeed
					forceDirectRead = true
				}
			}
		}
		tblBudget := effBudget
		if spillReadNeed > 0 {
			if tblBudget > 0 {
				tblBudget -= spillReadNeed
				if tblBudget < 4096 {
					tblBudget = 4096
				}
			}
			if collector.maxMem > 0 {
				remAfterRead := collector.persistentHeadroomBytes() - spillReadNeed
				if remAfterRead < 4096 {
					remAfterRead = 4096
				}
				if tblBudget <= 0 || remAfterRead < tblBudget {
					tblBudget = remAfterRead
				}
			}
		}

		var tbl *radixPartTable
		var err error
		const maxSharedAttempts = 8
		var (
			jointPreReservedTbl  int64
			jointPreReservedRead int64
			retriedDirect        bool
			retriedJointRead     bool
		)
		releaseJointPreReserved := func() {
			if jointPreReservedTbl > 0 {
				collector.releaseHeldHTMem(jointPreReservedTbl)
				jointPreReservedTbl = 0
			}
			if jointPreReservedRead > 0 {
				collector.releaseSpillReadMem(jointPreReservedRead)
				jointPreReservedRead = 0
			}
		}
		for attempt := 0; attempt < maxSharedAttempts; attempt++ {
			if attempt == 0 && jointPreReservedTbl == 0 {
				if reused, ok := tryReuseRadixPartTableWithSharedBudget(reusableTbl, plan, seed, rc, tb, tblBudget, canZeroCopyStr, false, collector); ok {
					tbl = reused
				}
			}
			if tbl == nil {
				if reusableTbl != nil && *reusableTbl != nil {
					releaseRadixPartTable(*reusableTbl)
					*reusableTbl = nil
				}
				if jointPreReservedTbl > 0 {
					preTbl := jointPreReservedTbl
					jointPreReservedTbl = 0
					tbl, err = newRadixPartTableWithPreReservedBudget(plan, seed, rc, tb, tblBudget, cp.opts.NullSemantics, cp.opts.ExactIntSumString, canZeroCopyStr, false, collector, preTbl)
				} else {
					tbl, err = acquireRadixPartTableWithSharedBudget(plan, seed, rc, tb, tblBudget, cp.opts.NullSemantics, cp.opts.ExactIntSumString, canZeroCopyStr, false, collector)
				}
			}
			if err == nil {
				tbl.dictRefs = dictRefs
				tbl.allSingleRow = true
				tbl.maxCountStar = 0
				tblHolders := int32(0)
				tblHeldBytes := curHeldBytes()
				if tbl.sharedReserved > 0 {
					tblHolders = 1
					tblHeldBytes += tbl.sharedReserved
				}
				if jointPreReservedRead > 0 {
					preRead := jointPreReservedRead
					err = st.ForEachChunkWithHeldPreReserved(wCtx, partIdx, chunkScratch, tblHolders+1, tblHeldBytes+preRead, preRead, func(ch []byte) error {
						return tbl.consumeChunk(wCtx, ch)
					})
					collector.releaseSpillReadMem(preRead)
					jointPreReservedRead = 0
				} else {
					err = st.ForEachChunkWithHeldOpts(wCtx, partIdx, chunkScratch, tblHolders, tblHeldBytes, forceDirectRead, func(ch []byte) error {
						return tbl.consumeChunk(wCtx, ch)
					})
				}
			}
			if err == nil {
				releaseJointPreReserved()
				break
			}
			releaseRadixPartTable(tbl)
			tbl = nil
			releaseJointPreReserved()

			if collector.maxMem <= 0 {
				break
			}
			minReadNeed := int64(0)
			if st.parts[partIdx].spilled && st.readBudget != nil && st.readBudget.maxMem > 0 {
				minReadNeed = st.PartitionSpillMinReadMemBytes(partIdx)
			}
			minTblNeed := minRadixPartTableInitBytes(plan)
			if errors.Is(err, errRadixSpillReadBudgetDenied) && st.parts[partIdx].spilled && !retriedJointRead {
				retriedJointRead = true
				// Reserve table initial buckets and largest direct-read frame
				// atomically so competing workers serialize cleanly instead of
				// grabbing tables and starving each other of spill-read budget.
				jointNeed := minTblNeed + minReadNeed
				if collector.acquireActiveMemWait(wCtx, jointNeed, 0, curHeldBytes()) {
					if minReadNeed > 0 {
						collector.splitHeldMemHolder()
						jointPreReservedRead = minReadNeed
					}
					jointPreReservedTbl = minTblNeed
					spillReadNeed = minReadNeed
					forceDirectRead = true
					sharedCap := collector.currentHeadroomBytes() + jointPreReservedTbl
					if effBudget > 0 && effBudget-minReadNeed >= 4096 && effBudget-minReadNeed < sharedCap {
						sharedCap = effBudget - minReadNeed
					}
					if sharedCap < minTblNeed {
						sharedCap = minTblNeed
					}
					tblBudget = sharedCap
					continue
				}
				break
			}
			if errors.Is(err, errRadixSharedBudgetDenied) {
				failedTblNeed := minTblNeed
				var deniedErr radixSharedBudgetDeniedError
				if errors.As(err, &deniedErr) && deniedErr.needBytes > failedTblNeed {
					failedTblNeed = deniedErr.needBytes
				}
				// If table growth was denied while holding a buffered spill
				// reader, switch to an unbuffered direct reader and recompute
				// table headroom using only the largest frame reservation.
				if st.parts[partIdx].spilled && !forceDirectRead && spillReadNeed > minReadNeed {
					forceDirectRead = true
					spillReadNeed = minReadNeed
				}
				activeReadNeed := spillReadNeed
				if forceDirectRead {
					activeReadNeed = minReadNeed
				}
				waitNeed := failedTblNeed + activeReadNeed
				if collector.waitSharedBudgetProgress(wCtx, waitNeed, 0, curHeldBytes()) {
					persistRem := collector.persistentHeadroomBytes()
					if activeReadNeed > 0 {
						if !forceDirectRead && activeReadNeed+failedTblNeed > persistRem && activeReadNeed > minReadNeed {
							forceDirectRead = true
							spillReadNeed = minReadNeed
							activeReadNeed = minReadNeed
						}
						sharedCap := persistRem - activeReadNeed
						if effBudget > 0 && effBudget-activeReadNeed >= 4096 && effBudget-activeReadNeed < sharedCap {
							sharedCap = effBudget - activeReadNeed
						}
						if sharedCap >= failedTblNeed {
							tblBudget = sharedCap
							continue
						}
					} else {
						sharedCap := persistRem
						if effBudget > 0 && effBudget < sharedCap {
							sharedCap = effBudget
						}
						if sharedCap >= failedTblNeed {
							tblBudget = sharedCap
							continue
						}
					}
				}
				break
			}
			// Before recursively re-splitting (which cannot shrink a single wide
			// inline string record and is unnecessary under transient peer
			// contention), retry once after switching spilled input to unbuffered
			// direct reads or waiting for reclaimable peer memory to release.
			if !retriedDirect && errors.Is(err, errRadixPartitionTooLarge) {
				retriedDirect = true
				persistRem := collector.persistentHeadroomBytes()
				if st.parts[partIdx].spilled {
					sharedCap := persistRem - minReadNeed
					if sharedCap >= 4096 && (sharedCap > tblBudget || spillReadNeed > minReadNeed) {
						tblBudget = sharedCap
						spillReadNeed = minReadNeed
						forceDirectRead = true
						continue
					}
				} else if collector.activeHTMem.Load() > 0 && persistRem > tblBudget {
					waitNeed := tblBudget + 1
					if waitNeed > persistRem {
						waitNeed = persistRem
					}
					if collector.waitSharedBudgetProgress(wCtx, waitNeed, 0, curHeldBytes()) {
						if persistRem >= 4096 {
							tblBudget = persistRem
							continue
						}
					}
				}
			}
			break
		}
		releaseJointPreReserved()

		if err == nil {
			htMem := tbl.memBytes()
			collector.observePeakMem(store.LiveMemBytes() + pinnedDictMem)
			tblReleased := false
			partReleased := false
			tblHolders := int32(0)
			tblHeld := int64(0)
			if tbl.sharedReserved > 0 {
				tblHolders = 1
				tblHeld = tbl.sharedReserved
			}
			var onTblDone func() (int32, int64)
			if collector.maxMem > 0 && mode == radixOutTopK {
				onTblDone = func() (int32, int64) {
					if !tblReleased {
						tblReleased = true
						if len(tbl.chunkRefs) > 0 {
							clear(tbl.chunkRefs)
							tbl.chunkRefs = tbl.chunkRefs[:0]
						}
						tbl.dictRefs = nil
						tbl.zeroCopyChunks = false
						// Release consumed partition chunks (and any recursive subStore
						// live charge) BEFORE releaseRadixPartTable wakes memory
						// waiters so Top-K retries see full freed headroom.
						if !partReleased {
							partReleased = true
							st.ReleasePartition(partIdx)
						}
						releaseRadixPartTable(tbl)
						tbl = nil
					}
					return 0, curHeldBytes()
				}
			}
			harvestErr := collector.harvestTableWithRelease(wCtx, tbl, partSeq, scratch, onTblDone, tblHolders, tblHeld+curHeldBytes())
			if !tblReleased {
				// Drop chunk and dict references BEFORE st.ReleasePartition recycles partition slabs,
				// and release partition chunks BEFORE releaseRadixPartTable wakes budget waiters.
				if len(tbl.chunkRefs) > 0 {
					clear(tbl.chunkRefs)
					tbl.chunkRefs = tbl.chunkRefs[:0]
				}
				tbl.dictRefs = nil
				tbl.zeroCopyChunks = false
				if !partReleased {
					partReleased = true
					st.ReleasePartition(partIdx)
				}
				// Retain the worker-local table across partitions when it fits
				// within budget (and under maxMem > 0 only while its shared
				// budget reservation remains held and no peers are waiting for
				// memory, avoiding holding idle RAM across tight-budget retries).
				keepReusable := harvestErr == nil && reusableTbl != nil && (effBudget <= 0 || htMem <= effBudget)
				if keepReusable && collector.maxMem > 0 {
					// Keep the table's shared budget reservation live while held
					// in *reusableTbl ONLY when plenty of headroom remains (no
					// waiters and table <= maxMem/4). Otherwise release to pool
					// immediately so tight-budget peers see full freed headroom.
					keepReusable = tbl.sharedBudget == collector &&
						tbl.sharedReserved > 0 &&
						htMem <= collector.maxMem/4 &&
						collector.activeHTMem.Load()+collector.liveStoreBytes()+collector.topKMemAtomic.Load()+collector.collectedMemAtomic.Load() < (collector.maxMem*3)/4
				}
				if keepReusable {
					*reusableTbl = tbl
				} else {
					releaseRadixPartTable(tbl)
				}
				tbl = nil
			}
			if !partReleased {
				st.ReleasePartition(partIdx)
			}
			return harvestErr
		}

		releaseRadixPartTable(tbl)
		tbl = nil
		if !errors.Is(err, errRadixPartitionTooLarge) && !errors.Is(err, errRadixSpillReadBudgetDenied) && !errors.Is(err, errRadixSharedBudgetDenied) {
			st.ReleasePartition(partIdx)
			return err
		}

		// Partition hash table exceeded budget: recursively sub-partition on disk
		// with a fresh hash seed so arbitrarily tight MaxMemoryBytes or skewed
		// keys complete cleanly within RAM bounds.
		if depth >= radixMaxRecursiveDepth || effBudget < 4096 {
			st.ReleasePartition(partIdx)
			return ErrMemoryLimitExceeded
		}
		collector.recSplits.Add(1)

		const subParts = 16
		subShift := uint(64 - bits.TrailingZeros(uint(subParts)))
		nextSeed := radixNextSeed(seed, depth)
		subBufLimit := 2048
		if effBudget/int64(subParts*4) < int64(subBufLimit) {
			subBufLimit = max(int(effBudget/int64(subParts*4)), 256)
		}

		// Ensure parent store has a spill dir so sub-partitions nest cleanly under it.
		subStore := newRadixSpillStore(subParts, effBudget, store.SpillDir())
		subStore.readBudget = collector
		if collector.maxMem > 0 {
			subStore.sharedLiveBudget = collector
		}
		defer subStore.Close()
		// Force sub-partitions to spill aggressively so sub-partition RAM stays tiny.
		if subStore.spillTrigger > effBudget/4 {
			subStore.spillTrigger = max(effBudget/4, 4096)
		}

		subBufs := make([][]byte, subParts)
		subCounts := make([]int64, subParts)
		var subBufsCharged int64
		releaseSubBufs := func() {
			for sp := range subBufs {
				subBufs[sp] = nil
			}
			if subBufsCharged > 0 && collector.maxMem > 0 {
				collector.releaseActiveMem(subBufsCharged)
				collector.broadcastMemReleased()
				subBufsCharged = 0
			}
		}
		defer releaseSubBufs()
		repartErr := st.ForEachChunkWithHeld(wCtx, partIdx, chunkScratch, 0, curHeldBytes(), func(ch []byte) error {
			return repartitionRadixChunkWithBudget(wCtx, plan, ch, nextSeed, subShift, subBufs, subCounts, subBufLimit, subStore, dictRefs, collector, &subBufsCharged)
		})
		// Release the parent partition now that all its tuples have been re-scattered.
		st.ReleasePartition(partIdx)
		if repartErr != nil {
			return repartErr
		}
		for sp := 0; sp < subParts; sp++ {
			if len(subBufs[sp]) > 0 {
				if err := subStore.AppendChunk(sp, subBufs[sp], subCounts[sp]); err != nil {
					return err
				}
			}
			if c := int64(cap(subBufs[sp])); c > 0 && collector.maxMem > 0 && subBufsCharged > 0 {
				subBufs[sp] = nil
				rel := min(c, subBufsCharged)
				subBufsCharged -= rel
				collector.releaseActiveMem(rel)
				collector.broadcastMemReleased()
			} else {
				subBufs[sp] = nil
			}
		}
		releaseSubBufs()
		if err := subStore.SealForRead(); err != nil {
			return err
		}
		subLiveTarget := effBudget / 4
		if collector.maxMem > 0 && (effBudget <= 64*1024 || depth > 0) {
			subLiveTarget = 0
		}
		if err := subStore.EnsureMaxLiveBytes(subLiveTarget); err != nil {
			return err
		}

		// Propagate sub-spill observability back to parent store counters.
		defer func() {
			store.spillCount.Add(subStore.spillCount.Load())
			store.spilledParts.Add(subStore.spilledParts.Load())
			store.spilledBytes.Add(subStore.spilledBytes.Load())
		}()

		subBudget := effBudget - subStore.LiveMemBytes()
		if subBudget < effBudget/2 {
			subBudget = effBudget / 2
		}
		subShiftSeq := uint(4 * (radixMaxRecursiveDepth - (depth + 1)))
		var subReusable *radixPartTable
		defer func() {
			if subReusable != nil {
				releaseRadixPartTable(subReusable)
			}
		}()
		nextHeldFn := func() int64 {
			return curHeldBytes() + subStore.LiveMemBytes()
		}
		for sp := 0; sp < subParts; sp++ {
			subSeq := partSeq + (int64(sp) << subShiftSeq)
			if err := aggregatePartitionRec(wCtx, subStore, sp, subSeq, depth+1, nextSeed, subBudget, &subReusable, nil, chunkScratch, scratch, nextHeldFn); err != nil {
				return err
			}
		}
		return nil
	}
	aggregatePartition := func(
		wCtx context.Context,
		st *radixSpillStore,
		partIdx int,
		partSeq int64,
		depth int,
		seed uint64,
		budget int64,
		reusableTbl **radixPartTable,
		l2Split **radixL2SubSplitter,
		chunkScratch *[]byte,
		scratch *ExecutorScratch,
	) error {
		return aggregatePartitionRec(wCtx, st, partIdx, partSeq, depth, seed, budget, reusableTbl, l2Split, chunkScratch, scratch, nil)
	}

	if cp.canUseDictPreAggTopKCensus(plan, mode, keep) && !isSampled &&
		(plan.dictPreAggStr || (keep <= 64 && totalRows >= int64(activeParts)*64)) {
		var dictRefsSlice []radixDictRef
		if dictReg != nil {
			dictRefsSlice = dictReg.snapshot()
		}
		if err := cp.execDictPreAggTopKCensus(ctx, plan, store, pinnedDictMem, dictRefsSlice, activeParts, p2Workers, partBudget, keep, collector, aggregatePartition); err != nil {
			return nil, true, false, err
		}
		stats.RowsExamined = scanCount.Load()
		stats.PrimaryDocsRead = 0
		stats.FullDocsMaterialized = 0
		recordColumnarScanStats(stats, scanStats)
		notifyColumnarPreFilterStatsHook(scanStats)
		stats.GroupsCreated = collector.totalGroups.Load()
		if pm := collector.peakMem.Load(); pm > stats.MemoryBytesUsed {
			stats.MemoryBytesUsed = pm
		}
		recordRadixTelemetry(numParts, store, collector.recSplits.Load(), collector.l2SubSplits.Load(), false, false, isFallbackFromSample)
		h := collector.topKHeap
		if len(h) == 0 {
			return nil, true, true, nil
		}
		sort.Slice(h, func(i, j int) bool {
			return collector.compareTopK(h[i].orderKeys, h[i].partSeq, h[i].entryIdx, h[j].orderKeys, h[j].partSeq, h[j].entryIdx) < 0
		})
		if offset >= len(h) {
			return nil, true, true, nil
		}
		h = h[offset:]
		if len(h) > cp.plan.Limit {
			h = h[:cp.plan.Limit]
		}
		selected := make([][]Value, len(h))
		for i, item := range h {
			selected[i] = item.row
		}
		rows, err := cp.emitGroupedRows(ctx, selected, stats)
		return rows, true, true, err
	}

	for wi := 0; wi < p2Workers; wi++ {
		wg.Add(1)
		collector.activePhase2Workers.Add(1)
		go func() {
			defer func() {
				collector.activePhase2Workers.Add(-1)
				collector.broadcastMemReleased()
				wg.Done()
			}()
			scratch := AcquireExecutorScratch(maxMem)
			defer scratch.Release()
			var chunkScratch []byte
			var reusableTbl *radixPartTable
			var l2Split *radixL2SubSplitter
			defer func() {
				if reusableTbl != nil {
					releaseRadixPartTable(reusableTbl)
				}
				if l2Split != nil {
					releaseRadixL2SubSplitter(l2Split)
				}
			}()
			for {
				if mode == radixOutUnorderedLimit && collector.foundGroups.Load() >= int64(keep) {
					collector.earlyStop.Store(true)
					return
				}
				p := int(nextPart.Add(1) - 1)
				if p >= activeParts {
					return
				}
				if store.PartitionRowCount(p) == 0 {
					continue
				}
				if err := aggregatePartition(p2Ctx, store, p, int64(p)<<uint(4*radixMaxRecursiveDepth), 0, 0, partBudget, &reusableTbl, &l2Split, &chunkScratch, scratch); err != nil {
					setErr(err)
					return
				}
			}
		}()
	}
	wg.Wait()

	if p2Err != nil {
		return nil, true, false, p2Err
	}

	if isSampled && collector.foundGroups.Load() < int64(keep) {
		if delivered := collector.sinkRows.Load(); delivered > 0 {
			return nil, true, false, fmt.Errorf("query: cannot retry sampled radix pass after GroupRowSink delivery (%d rows)", delivered)
		}
		// Sampled partitions yielded fewer than offset+limit groups: fall back
		// cleanly to a full scan over all numParts partitions.
		return nil, true, false, nil
	}

	stats.RowsExamined = scanCount.Load()
	stats.PrimaryDocsRead = 0
	stats.FullDocsMaterialized = 0
	recordColumnarScanStats(stats, scanStats)
	notifyColumnarPreFilterStatsHook(scanStats)
	stats.GroupsCreated = collector.totalGroups.Load()
	if pm := collector.peakMem.Load(); pm > stats.MemoryBytesUsed {
		stats.MemoryBytesUsed = pm
	}
	earlyStopped := collector.earlyStop.Load() || isSampled
	recordRadixTelemetry(numParts, store, collector.recSplits.Load(), collector.l2SubSplits.Load(), earlyStopped, isSampled, isFallbackFromSample)

	// Finalize output according to mode.
	switch mode {
	case radixOutUnorderedLimit:
		sort.Slice(collector.partRows, func(i, j int) bool {
			return collector.partRows[i].partSeq < collector.partRows[j].partSeq
		})
		total := 0
		for _, pr := range collector.partRows {
			total += len(pr.rows)
		}
		if offset >= total {
			return nil, true, true, nil
		}
		selected := make([][]Value, 0, min(cp.plan.Limit, total-offset))
		skipped := 0
		for _, pr := range collector.partRows {
			for _, row := range pr.rows {
				if skipped < offset {
					skipped++
					continue
				}
				selected = append(selected, row)
				if len(selected) >= cp.plan.Limit {
					rows, err := cp.emitGroupedRows(ctx, selected, stats)
					return rows, true, true, err
				}
			}
		}
		rows, err := cp.emitGroupedRows(ctx, selected, stats)
		return rows, true, true, err

	case radixOutTopK:
		h := collector.topKHeap
		if len(h) == 0 {
			return nil, true, true, nil
		}
		sort.Slice(h, func(i, j int) bool {
			return collector.compareTopK(h[i].orderKeys, h[i].partSeq, h[i].entryIdx, h[j].orderKeys, h[j].partSeq, h[j].entryIdx) < 0
		})
		if offset >= len(h) {
			return nil, true, true, nil
		}
		h = h[offset:]
		if len(h) > cp.plan.Limit {
			h = h[:cp.plan.Limit]
		}
		selected := make([][]Value, len(h))
		for i, item := range h {
			selected[i] = item.row
		}
		rows, err := cp.emitGroupedRows(ctx, selected, stats)
		return rows, true, true, err

	default: // radixOutAll
		if collector.useSink {
			return nil, true, true, nil
		}
		sort.Slice(collector.partRows, func(i, j int) bool {
			return collector.partRows[i].partSeq < collector.partRows[j].partSeq
		})
		total := 0
		for _, pr := range collector.partRows {
			total += len(pr.rows)
		}
		if total == 0 {
			return nil, true, true, nil
		}
		all := make([][]Value, 0, total)
		for _, pr := range collector.partRows {
			all = append(all, pr.rows...)
		}
		// HAVING was already applied inside Phase 2; run ORDER BY / OFFSET / LIMIT / PostProject / DISTINCT.
		cpNoHaving := *cp
		cpNoHaving.havingExpr = nil
		rows, err := cpNoHaving.finalizeGroupedTuples(ctx, all, stats)
		return rows, true, true, err
	}
}

func recordRadixTelemetry(numParts int, store *radixSpillStore, recSplits, l2SubSplits int64, earlyStopped, sampledFastPath, sampledFallback bool) {
	if hooks := radixTestHooks.Load(); hooks != nil && hooks.onComplete != nil {
		hooks.onComplete(radixExecTelemetry{
			partitions:      numParts,
			spillCount:      store.spillCount.Load(),
			spilledParts:    store.spilledParts.Load(),
			spilledBytes:    store.spilledBytes.Load(),
			recursiveSplits: recSplits,
			l2SubSplits:     l2SubSplits,
			earlyStopped:    earlyStopped,
			sampledFastPath: sampledFastPath,
			sampledFallback: sampledFallback,
			usedRadix:       true,
		})
	}
}

func radixDictPreAggCountSparse[C ~int64 | ~uint32](
	codes []C,
	scValid []bool,
	scMissing []bool,
	nullable bool,
	uDict uint32,
	curGen uint32,
	gen []uint32,
	dc []int64,
	active []uint32,
	matched []int,
) ([]uint32, int64) {
	var nullCnt int64
	if !nullable {
		if len(matched) > 0 {
			prevCode := codes[matched[0]]
			var run int64 = 1
			for _, r := range matched[1:] {
				c := codes[r]
				if c == prevCode {
					run++
					continue
				}
				if uc := uint32(prevCode); uc < uDict {
					if gen[uc] != curGen {
						gen[uc] = curGen
						dc[uc] = run
						active = append(active, uc)
					} else {
						dc[uc] += run
					}
				} else {
					nullCnt += run
				}
				prevCode = c
				run = 1
			}
			if uc := uint32(prevCode); uc < uDict {
				if gen[uc] != curGen {
					gen[uc] = curGen
					dc[uc] = run
					active = append(active, uc)
				} else {
					dc[uc] += run
				}
			} else {
				nullCnt += run
			}
		}
		return active, nullCnt
	}
	var prevCode C
	var run int64
	hasRun := false
	for _, r := range matched {
		if (scMissing != nil && scMissing[r]) || (scValid != nil && !scValid[r]) {
			nullCnt++
			continue
		}
		c := codes[r]
		if hasRun && c == prevCode {
			run++
			continue
		}
		if hasRun {
			if uc := uint32(prevCode); uc < uDict {
				if gen[uc] != curGen {
					gen[uc] = curGen
					dc[uc] = run
					active = append(active, uc)
				} else {
					dc[uc] += run
				}
			} else {
				nullCnt += run
			}
		}
		prevCode = c
		run = 1
		hasRun = true
	}
	if hasRun {
		if uc := uint32(prevCode); uc < uDict {
			if gen[uc] != curGen {
				gen[uc] = curGen
				dc[uc] = run
				active = append(active, uc)
			} else {
				dc[uc] += run
			}
		} else {
			nullCnt += run
		}
	}
	return active, nullCnt
}

func radixDictPreAggCountDense[C ~int64 | ~uint32](
	codes []C,
	scValid []bool,
	scMissing []bool,
	nullable bool,
	uDict uint32,
	batchRows int,
	vis []bool,
	filtered bool,
	matched []int,
	dictFilterLUT []uint8,
	dc []int64,
) int64 {
	var nullCnt int64
	if filtered {
		if !nullable {
			if len(matched) > 0 {
				prevCode := codes[matched[0]]
				var run int64 = 1
				for _, r := range matched[1:] {
					c := codes[r]
					if c == prevCode {
						run++
						continue
					}
					if uc := uint32(prevCode); uc < uDict {
						dc[uc] += run
					} else {
						nullCnt += run
					}
					prevCode = c
					run = 1
				}
				if uc := uint32(prevCode); uc < uDict {
					dc[uc] += run
				} else {
					nullCnt += run
				}
			}
		} else {
			var prevCode C
			var run int64
			hasRun := false
			for _, r := range matched {
				if (scMissing != nil && scMissing[r]) || (scValid != nil && !scValid[r]) {
					nullCnt++
					continue
				}
				c := codes[r]
				if hasRun && c == prevCode {
					run++
					continue
				}
				if hasRun {
					if uc := uint32(prevCode); uc < uDict {
						dc[uc] += run
					} else {
						nullCnt += run
					}
				}
				prevCode = c
				run = 1
				hasRun = true
			}
			if hasRun {
				if uc := uint32(prevCode); uc < uDict {
					dc[uc] += run
				} else {
					nullCnt += run
				}
			}
		}
		return nullCnt
	}
	if !nullable && vis == nil {
		if len(codes) > 0 {
			prevCode := codes[0]
			var run int64 = 1
			for _, c := range codes[1:] {
				if c == prevCode {
					run++
					continue
				}
				if uc := uint32(prevCode); uc < uDict {
					dc[uc] += run
				} else if dictFilterLUT == nil {
					nullCnt += run
				}
				prevCode = c
				run = 1
			}
			if uc := uint32(prevCode); uc < uDict {
				dc[uc] += run
			} else if dictFilterLUT == nil {
				nullCnt += run
			}
		}
		return nullCnt
	}
	var prevCode C
	var run int64
	hasRun := false
	for r := 0; r < batchRows; r++ {
		if vis != nil && !vis[r] {
			continue
		}
		if nullable && ((scMissing != nil && scMissing[r]) || (scValid != nil && !scValid[r])) {
			if dictFilterLUT == nil {
				nullCnt++
			}
			continue
		}
		c := codes[r]
		if hasRun && c == prevCode {
			run++
			continue
		}
		if hasRun {
			if uc := uint32(prevCode); uc < uDict {
				dc[uc] += run
			} else if dictFilterLUT == nil {
				nullCnt += run
			}
		}
		prevCode = c
		run = 1
		hasRun = true
	}
	if hasRun {
		if uc := uint32(prevCode); uc < uDict {
			dc[uc] += run
		} else if dictFilterLUT == nil {
			nullCnt += run
		}
	}
	return nullCnt
}

func radixDictPreAggAccumAggs[C ~int64 | ~uint32](
	ctx context.Context,
	codes []C,
	scValid []bool,
	scMissing []bool,
	nullable bool,
	uDict uint32,
	batchRows int,
	vis []bool,
	filtered bool,
	matched []int,
	dictFilterLUT []uint8,
	curGen uint32,
	gen []uint32,
	dictAggs []radixAggState,
	numAggs int,
	aggs []radixAggSpec,
	hAggs []radixHoistedAggInput,
	sem NullSemantics,
	active []uint32,
	nullAggs []radixAggState,
) ([]uint32, bool, error) {
	nullSeen := false
	if filtered {
		for i, r := range matched {
			if i&4095 == 0 {
				if err := ctx.Err(); err != nil {
					return active, nullSeen, err
				}
			}
			if nullable && ((scMissing != nil && scMissing[r]) || (scValid != nil && !scValid[r])) {
				nullSeen = true
				accumulateRowIntoAggStates(nullAggs, aggs, hAggs, r, sem)
				continue
			}
			uc := uint32(codes[r])
			if uc >= uDict {
				nullSeen = true
				accumulateRowIntoAggStates(nullAggs, aggs, hAggs, r, sem)
				continue
			}
			base := int(uc) * numAggs
			dst := dictAggs[base : base+numAggs]
			if gen[uc] != curGen {
				gen[uc] = curGen
				clear(dst)
				active = append(active, uc)
			}
			accumulateRowIntoAggStates(dst, aggs, hAggs, r, sem)
		}
		return active, nullSeen, nil
	}
	if dictFilterLUT != nil {
		for r := 0; r < batchRows; r++ {
			if r&4095 == 0 {
				if err := ctx.Err(); err != nil {
					return active, nullSeen, err
				}
			}
			if vis != nil && !vis[r] {
				continue
			}
			if nullable && ((scMissing != nil && scMissing[r]) || (scValid != nil && !scValid[r])) {
				continue
			}
			uc := uint32(codes[r])
			if uc >= uDict || dictFilterLUT[uc] == 0 {
				continue
			}
			base := int(uc) * numAggs
			dst := dictAggs[base : base+numAggs]
			if gen[uc] != curGen {
				gen[uc] = curGen
				clear(dst)
				active = append(active, uc)
			}
			accumulateRowIntoAggStates(dst, aggs, hAggs, r, sem)
		}
		return active, nullSeen, nil
	}
	if !nullable && vis == nil {
		for r := 0; r < batchRows; r++ {
			if r&4095 == 0 {
				if err := ctx.Err(); err != nil {
					return active, nullSeen, err
				}
			}
			uc := uint32(codes[r])
			if uc >= uDict {
				nullSeen = true
				accumulateRowIntoAggStates(nullAggs, aggs, hAggs, r, sem)
				continue
			}
			base := int(uc) * numAggs
			dst := dictAggs[base : base+numAggs]
			if gen[uc] != curGen {
				gen[uc] = curGen
				clear(dst)
				active = append(active, uc)
			}
			accumulateRowIntoAggStates(dst, aggs, hAggs, r, sem)
		}
		return active, nullSeen, nil
	}
	for r := 0; r < batchRows; r++ {
		if r&4095 == 0 {
			if err := ctx.Err(); err != nil {
				return active, nullSeen, err
			}
		}
		if vis != nil && !vis[r] {
			continue
		}
		if nullable && ((scMissing != nil && scMissing[r]) || (scValid != nil && !scValid[r])) {
			nullSeen = true
			accumulateRowIntoAggStates(nullAggs, aggs, hAggs, r, sem)
			continue
		}
		uc := uint32(codes[r])
		if uc >= uDict {
			nullSeen = true
			accumulateRowIntoAggStates(nullAggs, aggs, hAggs, r, sem)
			continue
		}
		base := int(uc) * numAggs
		dst := dictAggs[base : base+numAggs]
		if gen[uc] != curGen {
			gen[uc] = curGen
			clear(dst)
			active = append(active, uc)
		}
		accumulateRowIntoAggStates(dst, aggs, hAggs, r, sem)
	}
	return active, nullSeen, nil
}

func radixDictPreAggMarkDistinct[C ~int64 | ~uint32](
	codes []C,
	scValid []bool,
	scMissing []bool,
	nullable bool,
	uDict uint32,
	batchRows int,
	vis []bool,
	filtered bool,
	matched []int,
	dictFilterLUT []uint8,
	curGen uint32,
	gen []uint32,
	active []uint32,
) ([]uint32, bool) {
	nullSeen := false
	if filtered {
		for _, r := range matched {
			if nullable && ((scMissing != nil && scMissing[r]) || (scValid != nil && !scValid[r])) {
				nullSeen = true
				continue
			}
			if uc := uint32(codes[r]); uc < uDict {
				if gen[uc] != curGen {
					gen[uc] = curGen
					active = append(active, uc)
				}
			} else {
				nullSeen = true
			}
		}
		return active, nullSeen
	}
	if dictFilterLUT != nil {
		for r := 0; r < batchRows; r++ {
			if vis != nil && !vis[r] {
				continue
			}
			if nullable && ((scMissing != nil && scMissing[r]) || (scValid != nil && !scValid[r])) {
				continue
			}
			if uc := uint32(codes[r]); uc < uDict && dictFilterLUT[uc] != 0 {
				if gen[uc] != curGen {
					gen[uc] = curGen
					active = append(active, uc)
				}
			}
		}
		return active, nullSeen
	}
	for r := 0; r < batchRows; r++ {
		if vis != nil && !vis[r] {
			continue
		}
		if nullable && ((scMissing != nil && scMissing[r]) || (scValid != nil && !scValid[r])) {
			nullSeen = true
			continue
		}
		if uc := uint32(codes[r]); uc < uDict {
			if gen[uc] != curGen {
				gen[uc] = curGen
				active = append(active, uc)
			}
		} else {
			nullSeen = true
		}
	}
	return active, nullSeen
}
