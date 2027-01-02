package query

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"math/big"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"unsafe"

	"treedb.dev/collections"
)

var (
	// Test/benchmark observability & A/B toggle for CB1B-11 (#2568) and CB1B-17 (#2583).
	cb1b11ForceDisable          atomic.Bool
	cb1b17ForceDisable          atomic.Bool
	cb1b11GlobalFastAggExecHits atomic.Int64
)

// canCompileCB1B11BitmaskDistinct64 reports whether a grouped query containing
// AggCountDistinct compiles as a 64-way partitioned MultiKey bitmask64 plan
// (e.g. q086: GROUP BY UserID, COUNT(DISTINCT (EXTRACT(HOUR FROM a) - EXTRACT(HOUR FROM b) + 24) % 24)).
func canCompileCB1B11BitmaskDistinct64(cp *CompiledPlan) bool {
	if cb1b11ForceDisable.Load() || cp == nil || len(cp.groupKeys) == 0 {
		return false
	}
	hasDistinct := false
	for i := range cp.groupAggs {
		if cp.groupAggs[i].op == AggCountDistinct {
			hasDistinct = true
			break
		}
	}
	if !hasDistinct {
		return false
	}
	_, ok := cp.compileColumnarMultiKeyPlan()
	return ok
}

// ============================================================================
// T1: Integer CAST(EXTRACT(...)) Unwrap & Exact Static Bounds
// ============================================================================

// unwrapSafeIntCastExpr unwraps zero or more outer integer CAST(expr AS <INT>)
// nodes, returning the innermost non-CAST expression and the tightest signed
// target bit width (16, 32, or 64). Returns ok == false if an outer fnCast has
// a non-integer target, array suffix, or typmod.
func unwrapSafeIntCastExpr(ce *CompiledExpr) (inner *CompiledExpr, minBitSize int, ok bool) {
	if ce == nil {
		return nil, 0, false
	}
	minBitSize = 64
	cur := ce
	for cur != nil && cur.kind == ExprFunc && cur.fn == fnCast {
		if len(cur.args) != 2 || cur.args[0] == nil || cur.args[1] == nil ||
			cur.args[1].kind != ExprLiteral || cur.args[1].lit.Kind != KindString {
			return nil, 0, false
		}
		upper := strings.ToUpper(strings.TrimSpace(cur.args[1].lit.AsStringUnsafe()))
		if strings.HasSuffix(upper, "[]") {
			return nil, 0, false
		}
		base, mods, err := parseQueryCastTarget(upper)
		if err != nil || len(mods) != 0 {
			return nil, 0, false
		}
		var bitsWidth int
		switch base {
		case "BIGINT", "INT8", "INT64":
			bitsWidth = 64
		case "INTEGER", "INT", "INT4":
			bitsWidth = 32
		case "SMALLINT", "INT2":
			bitsWidth = 16
		default:
			return nil, 0, false
		}
		if bitsWidth < minBitSize {
			minBitSize = bitsWidth
		}
		cur = cur.args[0]
	}
	if cur == nil {
		return nil, 0, false
	}
	return cur, minBitSize, true
}

// radixExtractStaticBounds returns conservative guaranteed inclusive [lo, hi]
// bounds for any non-null KindInt64 result produced by src on colType.
func radixExtractStaticBounds(src radixIntKeySource, colType collections.ColumnStoreValueType) (lo, hi int64) {
	switch src.extractField {
	case extractFieldMonth:
		return 1, 12
	case extractFieldDay:
		return 1, 31
	case extractFieldHour:
		return 0, 23
	case extractFieldMinute:
		return 0, 59
	case extractFieldSecond:
		return 0, 60
	case extractFieldDOW:
		return 0, 6
	case extractFieldDOY:
		return 1, 366
	case extractFieldISODOW:
		return 1, 7
	case extractFieldQuarter:
		return 1, 4
	case extractFieldWeek:
		return 1, 53
	case extractFieldTimezoneHour:
		// Go time.Parse -07:00 layout accepts signed 2-digit offset hours [-99, +99].
		return -99, 99
	case extractFieldTimezoneMinute:
		return -59, 59
	case extractFieldTimezone:
		// Signed ±99:59 offset in seconds = ±359,940.
		return -360_000, 360_000
	case extractFieldMicroseconds:
		return 0, 60_999_999
	case extractFieldYear, extractFieldISOYear, extractFieldDecade, extractFieldCentury, extractFieldMillennium:
		isNarrowUnix := colType == collections.ColumnStoreValueInt8 ||
			colType == collections.ColumnStoreValueUint8 ||
			colType == collections.ColumnStoreValueInt16 ||
			colType == collections.ColumnStoreValueUint16 ||
			colType == collections.ColumnStoreValueInt32 ||
			colType == collections.ColumnStoreValueUint32
		if isNarrowUnix {
			return -10000, 10000
		}
		if src.isStrExtract {
			// parseExtendedYearTimestamp accepts signed up-to-7-digit years [-9_999_999, +9_999_999]
			// (ISOYear within [-10_000_000, +10_000_000]). Fits INT4 and Roaring static window,
			// while rightly declining SMALLINT casts.
			return -10_000_000, 10_000_000
		}
		if src.extractTransform == radixExtractIntDiv1e6PGTS || src.extractTransform == radixExtractIntUnixMicro {
			return -300_000, 300_000
		}
		return -300_000_000_000, 300_000_000_000
	default:
		return math.MinInt64, math.MaxInt64
	}
}

func signedBitBounds(bitSize int) (int64, int64) {
	switch bitSize {
	case 16:
		return math.MinInt16, math.MaxInt16
	case 32:
		return math.MinInt32, math.MaxInt32
	default:
		return math.MinInt64, math.MaxInt64
	}
}

func radixExtractFitsSignedBits(src radixIntKeySource, colType collections.ColumnStoreValueType, bitSize int) bool {
	if bitSize >= 64 {
		return true
	}
	lo, hi := radixExtractStaticBounds(src, colType)
	minB, maxB := signedBitBounds(bitSize)
	return lo >= minB && hi <= maxB
}

// ============================================================================
// T4: Dictionary-Level TRIM & CHAR_LENGTH(TRIM) Specifications
// ============================================================================

type cb1b11TrimMode uint8

const (
	cb1b11TrimNone cb1b11TrimMode = iota
	cb1b11TrimBoth
	cb1b11TrimLeft
	cb1b11TrimRight
)

type cb1b11TrimSpec struct {
	slot        int
	mode        cb1b11TrimMode
	cutset      string // " " by default
	spaceOnly   bool   // true when cutset == " " (fast ASCII 0x20 trim)
	checkMaxLen bool   // true for BTRIM/LTRIM/RTRIM (enforces maxScalarStringBytes); false for RTRIM_SPACES/none
}

func cb1b11ScalarStringTooLongErr(n int) error {
	return fmt.Errorf("string result length %d exceeds maximum %d bytes", n, maxScalarStringBytes)
}

func cb1b11ApplyTrimString(s string, mode cb1b11TrimMode, cutset string, spaceOnly bool) string {
	if mode == cb1b11TrimNone || len(s) == 0 {
		return s
	}
	if spaceOnly {
		start, end := 0, len(s)
		if mode == cb1b11TrimBoth || mode == cb1b11TrimLeft {
			for start < end && s[start] == ' ' {
				start++
			}
		}
		if mode == cb1b11TrimBoth || mode == cb1b11TrimRight {
			for end > start && s[end-1] == ' ' {
				end--
			}
		}
		return s[start:end]
	}
	if cutset == "" {
		return s
	}
	switch mode {
	case cb1b11TrimBoth:
		return strings.Trim(s, cutset)
	case cb1b11TrimLeft:
		return strings.TrimLeft(s, cutset)
	case cb1b11TrimRight:
		return strings.TrimRight(s, cutset)
	default:
		return s
	}
}

func cb1b11ApplyTrimBytes(b []byte, mode cb1b11TrimMode, cutset string, spaceOnly bool) []byte {
	if mode == cb1b11TrimNone || len(b) == 0 {
		return b
	}
	if spaceOnly {
		start, end := 0, len(b)
		if mode == cb1b11TrimBoth || mode == cb1b11TrimLeft {
			for start < end && b[start] == ' ' {
				start++
			}
		}
		if mode == cb1b11TrimBoth || mode == cb1b11TrimRight {
			for end > start && b[end-1] == ' ' {
				end--
			}
		}
		return b[start:end]
	}
	if cutset == "" {
		return b
	}
	switch mode {
	case cb1b11TrimBoth:
		return bytes.Trim(b, cutset)
	case cb1b11TrimLeft:
		return bytes.TrimLeft(b, cutset)
	case cb1b11TrimRight:
		return bytes.TrimRight(b, cutset)
	default:
		return b
	}
}

func cb1b11EvalStrLenBytes(b []byte, lenMode dictEvalLenMode) int64 {
	switch lenMode {
	case dictEvalLenBytes:
		return int64(len(b))
	case dictEvalLenBits:
		return int64(len(b)) * 8
	default:
		return int64(dictRuneCountBytes(b))
	}
}

// ============================================================================
// T2 & T3: General Columnar Fast Condition, Computed Int Expr, & Virtual Slices
// ============================================================================

type cb1b11SchemaCtx struct {
	numPhysCols int
	colValid    []bool
	colIsDict   []bool
	colNullable []bool
	colTypes    []collections.ColumnStoreValueType
	semantics   NullSemantics
}

func newCB1B11SchemaCtx(cp *CompiledPlan) (*cb1b11SchemaCtx, bool) {
	// Require physical-only plans (len(cp.preProject) == 0): SQL queries never
	// populate PreProject, and declining PreProject plans preserves exact post-
	// Filter sequential PreProject assignment & eager error semantics in fallback.
	return newCB1B11SchemaCtxAllowPreProj(cp, false)
}

func newCB1B11SchemaCtxAllowPreProj(cp *CompiledPlan, allowPreProj bool) (*cb1b11SchemaCtx, bool) {
	if cp == nil || cp.col == nil || len(cp.columnarFields) == 0 {
		return nil, false
	}
	if !allowPreProj && len(cp.preProject) != 0 {
		return nil, false
	}
	cachedLayout, err := cp.col.CachedTypedStorageLayout()
	if err != nil || cachedLayout == nil || !cachedLayout.Layout.Enabled || len(cachedLayout.Layout.Fields) == 0 {
		return nil, false
	}
	n := len(cp.columnarFields)
	valid := make([]bool, n)
	isDict := make([]bool, n)
	nullable := make([]bool, n)
	types := make([]collections.ColumnStoreValueType, n)
	for s := 0; s < n; s++ {
		f, ok := cachedLayout.FieldByNameOrPath(cp.columnarFields[s])
		if !ok && s < len(cp.projectedFields) {
			f, ok = cachedLayout.FieldByNameOrPath(cp.projectedFields[s])
		}
		if ok && f.Owner == collections.TypedStorageOwnerColumnPart {
			// Under MaxScanDocs > 0, decline uint64 physical slots whose > MaxInt64
			// values fail signed projected-column decoding mid-scan.
			if cp.opts.MaxScanDocs > 0 && f.ValueType == collections.ColumnStoreValueUint64 {
				return nil, false
			}
			valid[s] = true
			isDict[s] = f.Dictionary
			nullable[s] = f.Nullable
			types[s] = f.ValueType
		}
	}
	return &cb1b11SchemaCtx{
		numPhysCols: n,
		colValid:    valid,
		colIsDict:   isDict,
		colNullable: nullable,
		colTypes:    types,
		semantics:   cp.opts.NullSemantics,
	}, true
}

// fastPredMatchesSchema reports whether pred is schema-guaranteed to pass
// validateDictFilterBatch without mid-scan rejection.
func (sc *cb1b11SchemaCtx) fastPredMatchesSchema(p *columnarFastPred) bool {
	if p == nil || p.slotIdx < 0 || p.slotIdx >= sc.numPhysCols || !sc.colValid[p.slotIdx] {
		return false
	}
	if isNullPredKind(p.kind) {
		return true
	}
	if isDictPredKind(p.kind) {
		return sc.colTypes[p.slotIdx] == collections.ColumnStoreValueString && sc.colIsDict[p.slotIdx]
	}
	return sc.isValidSignedProjIntSlot(p.slotIdx)
}

// splitSchemaValidatedFilter splits top-level AND conjuncts into schema-valid
// fastFilter predicates and cb1b11CondNode residual predicates, demoting
// mixed-type or flat-string predicates (e.g. double_col = 1) into residualConds
// before scanning so validateDictFilterBatch never rejects mid-scan. When any
// residual conjunct is fallible (e.g. BTRIM > 10 MiB), only leading non-NULL-
// producing fastFilter conjuncts strictly preceding the first non-pushed
// conjunct are pushed, and remaining conjuncts are chained left-to-right in a
// single cb1b11CondAnd tree to preserve exact SQL 3-valued AND error semantics.
func (sc *cb1b11SchemaCtx) splitSchemaValidatedFilter(
	ce *CompiledExpr,
) (pushed []columnarFastPred, residualExprs []*CompiledExpr, residualConds []*cb1b11CondNode, hasFallible bool, ok bool) {
	if ce == nil {
		return nil, nil, nil, false, true
	}
	ok = true
	var walk func(e *CompiledExpr)
	walk = func(e *CompiledExpr) {
		if !ok || e == nil {
			return
		}
		if e.kind == ExprBinary && e.binOp == OpAnd {
			walk(e.left)
			walk(e.right)
			return
		}
		if pred, pok := compileColumnarFastPredConjunct(e); pok && sc.fastPredMatchesSchema(&pred) {
			pushed = append(pushed, pred)
			return
		}
		cn, cok := sc.compileCond(e, 0)
		if !cok {
			ok = false
			return
		}
		if cb1b11CondCanError(cn) {
			hasFallible = true
		}
		residualExprs = append(residualExprs, e)
		residualConds = append(residualConds, cn)
	}
	walk(ce)
	if !ok {
		return nil, nil, nil, false, false
	}
	if !hasFallible {
		return pushed, residualExprs, residualConds, false, true
	}
	var (
		safePushed        []columnarFastPred
		safeResidualExprs []*CompiledExpr
		combinedResidual  *cb1b11CondNode
		allowPush         = true
	)
	var walkOrdered func(e *CompiledExpr)
	walkOrdered = func(e *CompiledExpr) {
		if !ok || e == nil {
			return
		}
		if e.kind == ExprBinary && e.binOp == OpAnd {
			walkOrdered(e.left)
			walkOrdered(e.right)
			return
		}
		if allowPush {
			if pred, pok := compileColumnarFastPredConjunct(e); pok && sc.fastPredMatchesSchema(&pred) &&
				(isNullPredKind(pred.kind) || !sc.colNullable[pred.slotIdx]) {
				safePushed = append(safePushed, pred)
				return
			}
			allowPush = false
		}
		cn, cok := sc.compileCond(e, 0)
		if !cok {
			ok = false
			return
		}
		safeResidualExprs = append(safeResidualExprs, e)
		if combinedResidual == nil {
			combinedResidual = cn
		} else {
			combinedResidual = &cb1b11CondNode{kind: cb1b11CondAnd, left: combinedResidual, right: cn}
		}
	}
	walkOrdered(ce)
	if !ok {
		return nil, nil, nil, false, false
	}
	var safeResidualConds []*cb1b11CondNode
	if combinedResidual != nil {
		safeResidualConds = []*cb1b11CondNode{combinedResidual}
	}
	return safePushed, safeResidualExprs, safeResidualConds, true, true
}

func (sc *cb1b11SchemaCtx) extractValidatedZonePreds(cp *CompiledPlan, hasFallible bool) []collections.ColumnZonePredicate {
	if cp == nil {
		return nil
	}
	if hasFallible {
		return sc.filterCompatibleZonePreds(cp, cp.extractLeadingSafeZonePredicates())
	}
	return sc.filterCompatibleZonePreds(cp, cp.extractColumnarZonePredicates())
}

func (sc *cb1b11SchemaCtx) filterCompatibleZonePreds(
	cp *CompiledPlan,
	zonePreds []collections.ColumnZonePredicate,
) []collections.ColumnZonePredicate {
	if len(zonePreds) == 0 || cp == nil {
		return nil
	}
	out := make([]collections.ColumnZonePredicate, 0, len(zonePreds))
	for i := range zonePreds {
		zp := &zonePreds[i]
		slot := -1
		for s, name := range cp.columnarFields {
			if name == zp.Column {
				slot = s
				break
			}
		}
		if slot < 0 || slot >= sc.numPhysCols || !sc.colValid[slot] {
			continue
		}
		vt := sc.colTypes[slot]
		if zp.IsString {
			if vt != collections.ColumnStoreValueString {
				continue
			}
		} else if !isColumnarIntZoneType(vt) {
			continue
		}
		out = append(out, *zp)
	}
	return out
}

func (sc *cb1b11SchemaCtx) resolveExpr(e *CompiledExpr, depth int) (*CompiledExpr, bool) {
	if e == nil || depth > 8 {
		return nil, false
	}
	return e, true
}

func (sc *cb1b11SchemaCtx) isValidStringSlot(slot int) bool {
	return slot >= 0 && slot < sc.numPhysCols && sc.colValid[slot] && sc.colTypes[slot] == collections.ColumnStoreValueString
}

func (sc *cb1b11SchemaCtx) isValidSignedProjIntSlot(slot int) bool {
	if slot < 0 || slot >= sc.numPhysCols || !sc.colValid[slot] {
		return false
	}
	vt := sc.colTypes[slot]
	return isRadixIntColumnType(vt) && vt != collections.ColumnStoreValueUint64
}

// matchTrimExpr matches TRIM/BTRIM/LTRIM/RTRIM(strCol [, constStr]) and
// RTRIM_SPACES(strCol) over a valid string columnar slot (including nested
// same-direction or space trims when safe, e.g. direct field ref).
func (sc *cb1b11SchemaCtx) matchTrimExpr(raw *CompiledExpr) (cb1b11TrimSpec, bool) {
	if sc.semantics != NullSemanticsSQL {
		return cb1b11TrimSpec{}, false
	}
	ce, ok := sc.resolveExpr(raw, 0)
	if !ok || ce == nil || ce.kind != ExprFunc {
		return cb1b11TrimSpec{}, false
	}
	var mode cb1b11TrimMode
	cutset := " "
	checkMaxLen := true
	switch ce.fn {
	case fnBTrim:
		mode = cb1b11TrimBoth
	case fnLTrim:
		mode = cb1b11TrimLeft
	case fnRTrim:
		mode = cb1b11TrimRight
	case fnRTrimSpaces:
		if len(ce.args) != 1 {
			return cb1b11TrimSpec{}, false
		}
		mode = cb1b11TrimRight
		checkMaxLen = false
	default:
		return cb1b11TrimSpec{}, false
	}
	if len(ce.args) < 1 || len(ce.args) > 2 {
		return cb1b11TrimSpec{}, false
	}
	if len(ce.args) == 2 {
		ca, cok := sc.resolveExpr(ce.args[1], 0)
		if !cok || ca == nil || ca.kind != ExprLiteral || ca.lit.Kind != KindString {
			return cb1b11TrimSpec{}, false
		}
		cutset = ca.lit.AsString()
	}
	arg0, aok := sc.resolveExpr(ce.args[0], 0)
	if !aok || arg0 == nil || arg0.kind != ExprFieldRef || len(arg0.subPath) != 0 || !sc.isValidStringSlot(arg0.slotIdx) {
		return cb1b11TrimSpec{}, false
	}
	return cb1b11TrimSpec{
		slot:        arg0.slotIdx,
		mode:        mode,
		cutset:      cutset,
		spaceOnly:   cutset == " ",
		checkMaxLen: checkMaxLen,
	}, true
}

type cb1b11StrLenSpec struct {
	slot        int
	lenMode     dictEvalLenMode
	trimMode    cb1b11TrimMode
	cutset      string
	spaceOnly   bool
	checkMaxLen bool
}

// matchStrLenExpr matches LENGTH/CHAR_LENGTH/OCTET_LENGTH/BIT_LENGTH applied
// either directly to a string column or to TRIM/LTRIM/RTRIM(strCol [, const]).
func (sc *cb1b11SchemaCtx) matchStrLenExpr(raw *CompiledExpr) (cb1b11StrLenSpec, bool) {
	if sc.semantics != NullSemanticsSQL {
		return cb1b11StrLenSpec{}, false
	}
	ce, ok := sc.resolveExpr(raw, 0)
	if !ok || ce == nil || ce.kind != ExprFunc || len(ce.args) != 1 {
		return cb1b11StrLenSpec{}, false
	}
	var lmode dictEvalLenMode
	switch ce.fn {
	case fnLength:
		lmode = dictEvalLenRunes
	case fnOctetLength:
		lmode = dictEvalLenBytes
	case fnBitLength:
		lmode = dictEvalLenBits
	default:
		return cb1b11StrLenSpec{}, false
	}
	arg, aok := sc.resolveExpr(ce.args[0], 0)
	if !aok || arg == nil {
		return cb1b11StrLenSpec{}, false
	}
	if arg.kind == ExprFieldRef && len(arg.subPath) == 0 && sc.isValidStringSlot(arg.slotIdx) {
		return cb1b11StrLenSpec{
			slot:    arg.slotIdx,
			lenMode: lmode,
		}, true
	}
	if ts, tok := sc.matchTrimExpr(arg); tok {
		return cb1b11StrLenSpec{
			slot:        ts.slot,
			lenMode:     lmode,
			trimMode:    ts.mode,
			cutset:      ts.cutset,
			spaceOnly:   ts.spaceOnly,
			checkMaxLen: ts.checkMaxLen,
		}, true
	}
	return cb1b11StrLenSpec{}, false
}

// matchInfallibleExtractExpr matches [CAST](EXTRACT(field FROM col)) / TO_HOUR
// excluding fallible radixExtractIntDiv1e6PGTS on int64 so evaluation never errors.
func (sc *cb1b11SchemaCtx) matchInfallibleExtractExpr(raw *CompiledExpr) (radixIntKeySource, int64, int64, bool) {
	if sc.semantics != NullSemanticsSQL {
		return radixIntKeySource{}, 0, 0, false
	}
	ce, ok := sc.resolveExpr(raw, 0)
	if !ok || ce == nil {
		return radixIntKeySource{}, 0, 0, false
	}
	src, mok := matchRadixExtractIntExpr(ce, sc.numPhysCols, sc.colValid, sc.colTypes)
	if !mok {
		return radixIntKeySource{}, 0, 0, false
	}
	vt := sc.colTypes[src.colSlot]
	if vt == collections.ColumnStoreValueUint64 {
		return radixIntKeySource{}, 0, 0, false
	}
	if src.extractTransform == radixExtractIntDiv1e6PGTS && vt == collections.ColumnStoreValueInt64 {
		return radixIntKeySource{}, 0, 0, false
	}
	lo, hi := radixExtractStaticBounds(src, vt)
	return src, lo, hi, true
}

type cb1b11CondKind uint8

const (
	cb1b11CondConst cb1b11CondKind = iota + 1
	cb1b11CondAnd
	cb1b11CondOr
	cb1b11CondNot
	cb1b11CondIsNotTrue // 1 when child != 1 (FALSE or UNKNOWN), 0 when child == 1 (TRUE)
	cb1b11CondIsNull
	cb1b11CondIsNotNull
	cb1b11CondBoolTruthy
	cb1b11CondBoolEqLit
	cb1b11CondIntTruthy
	cb1b11CondIntExprCmpLit
	cb1b11CondIntExprCmpExpr
	cb1b11CondIntExprIn
	cb1b11CondFloatCmpLit
	cb1b11CondStrCmpLit
	cb1b11CondStrIn
)

type cb1b11CondNode struct {
	kind     cb1b11CondKind
	triVal   int8
	left     *cb1b11CondNode
	right    *cb1b11CondNode
	slot     int
	op       mkCmpOp
	boolVal  bool
	intVal   int64
	fltLit   Value
	negated  bool
	intExprA *cb1b11IntExpr
	intExprB *cb1b11IntExpr
	intSet   map[int64]struct{}
	trimSpec cb1b11TrimSpec // slot + optional trim for string predicates
	strVal   []byte
	strSet   map[string]struct{}
}

type cb1b11IntExprKind uint8

const (
	cb1b11IntConst cb1b11IntExprKind = iota + 1
	cb1b11IntNull
	cb1b11IntCol
	cb1b11IntExtract
	cb1b11IntStrLen
	cb1b11IntUnaryNeg
	cb1b11IntUnaryAbs
	cb1b11IntBinary // OpAdd, OpSub, OpMul, OpMod
	cb1b11IntDiv    // fnDiv (SQL integer division truncating toward zero)
	cb1b11IntCase
)

type cb1b11IntCaseBranch struct {
	cond *cb1b11CondNode
	val  *cb1b11IntExpr
}

type cb1b11IntExpr struct {
	kind     cb1b11IntExprKind
	constVal int64
	slot     int
	extSrc   radixIntKeySource
	lenSpec  cb1b11StrLenSpec
	binOp    BinaryOp
	left     *cb1b11IntExpr
	right    *cb1b11IntExpr
	branches []cb1b11IntCaseBranch
	elseExpr *cb1b11IntExpr
	minVal   int64
	maxVal   int64
	allNull  bool
}

func (sc *cb1b11SchemaCtx) matchStrOperand(raw *CompiledExpr) (cb1b11TrimSpec, bool) {
	e, ok := sc.resolveExpr(raw, 0)
	if !ok || e == nil {
		return cb1b11TrimSpec{}, false
	}
	if e.kind == ExprFieldRef && len(e.subPath) == 0 && sc.isValidStringSlot(e.slotIdx) {
		return cb1b11TrimSpec{slot: e.slotIdx, mode: cb1b11TrimNone}, true
	}
	return sc.matchTrimExpr(e)
}

func (sc *cb1b11SchemaCtx) compileCond(raw *CompiledExpr, depth int) (*cb1b11CondNode, bool) {
	if sc.semantics != NullSemanticsSQL || depth > 16 {
		return nil, false
	}
	e, ok := sc.resolveExpr(raw, 0)
	if !ok || e == nil {
		return nil, false
	}
	switch e.kind {
	case ExprLiteral:
		return &cb1b11CondNode{
			kind:   cb1b11CondConst,
			triVal: valueTriBoolWith(e.lit, NullSemanticsSQL),
		}, true
	case ExprFieldRef:
		if len(e.subPath) != 0 || e.slotIdx < 0 || e.slotIdx >= sc.numPhysCols || !sc.colValid[e.slotIdx] {
			return nil, false
		}
		vt := sc.colTypes[e.slotIdx]
		if vt == collections.ColumnStoreValueBool {
			return &cb1b11CondNode{kind: cb1b11CondBoolTruthy, slot: e.slotIdx}, true
		}
		if sc.isValidSignedProjIntSlot(e.slotIdx) {
			return &cb1b11CondNode{kind: cb1b11CondIntTruthy, slot: e.slotIdx}, true
		}
		return nil, false
	case ExprUnary:
		switch e.unOp {
		case OpNot:
			ch, cok := sc.compileCond(e.child, depth+1)
			if !cok {
				return nil, false
			}
			return &cb1b11CondNode{kind: cb1b11CondNot, left: ch}, true
		case OpIsNull, OpIsNotNull:
			ch, cok := sc.resolveExpr(e.child, 0)
			if !cok || ch == nil {
				return nil, false
			}
			k := cb1b11CondIsNull
			if e.unOp == OpIsNotNull {
				k = cb1b11CondIsNotNull
			}
			if ch.kind == ExprFieldRef && len(ch.subPath) == 0 && ch.slotIdx >= 0 && ch.slotIdx < sc.numPhysCols && sc.colValid[ch.slotIdx] {
				return &cb1b11CondNode{kind: k, slot: ch.slotIdx}, true
			}
			if ts, tok := sc.matchTrimExpr(ch); tok && !ts.checkMaxLen {
				// RTRIM_SPACES(col) has no maxScalarStringBytes limit and is NULL iff col IS NULL.
				return &cb1b11CondNode{kind: k, slot: ts.slot}, true
			}
			return nil, false
		default:
			return nil, false
		}
	case ExprInList:
		if e.inHasNull || e.matchArrayElem || len(e.inList) == 0 {
			return nil, false
		}
		if ts, tok := sc.matchStrOperand(e.child); tok {
			set := make(map[string]struct{}, len(e.inList))
			for _, v := range e.inList {
				if v.Kind != KindString {
					return nil, false
				}
				set[v.AsString()] = struct{}{}
			}
			return &cb1b11CondNode{
				kind:     cb1b11CondStrIn,
				slot:     ts.slot,
				trimSpec: ts,
				strSet:   set,
				negated:  e.negated,
			}, true
		}
		if ie, iok := sc.compileIntExpr(e.child, depth+1); iok {
			set := make(map[int64]struct{}, len(e.inList))
			for _, v := range e.inList {
				if v.Kind != KindInt64 {
					return nil, false
				}
				set[v.I64] = struct{}{}
			}
			return &cb1b11CondNode{
				kind:     cb1b11CondIntExprIn,
				intExprA: ie,
				intSet:   set,
				negated:  e.negated,
			}, true
		}
		return nil, false
	case ExprBinary:
		if e.binOp == OpAnd || e.binOp == OpOr {
			l, lok := sc.compileCond(e.left, depth+1)
			r, rok := sc.compileCond(e.right, depth+1)
			if !lok || !rok {
				return nil, false
			}
			k := cb1b11CondAnd
			if e.binOp == OpOr {
				k = cb1b11CondOr
			}
			return &cb1b11CondNode{kind: k, left: l, right: r}, true
		}
		cmpOp, isCmp := binOpToMKCmp(e.binOp)
		if !isCmp {
			return nil, false
		}
		le, lok := sc.resolveExpr(e.left, 0)
		re, rok := sc.resolveExpr(e.right, 0)
		if !lok || !rok || le == nil || re == nil {
			return nil, false
		}
		// 1. Null literal comparison -> SQL Unknown (-1) provided other operand is completely infallible.
		if re.kind == ExprLiteral && re.lit.IsNullOrMissing() {
			if ts, ok1 := sc.matchStrOperand(le); ok1 && !ts.checkMaxLen {
				return &cb1b11CondNode{kind: cb1b11CondConst, triVal: -1}, true
			}
			if ie, ok2 := sc.compileIntExpr(le, depth+1); ok2 && !cb1b11IntExprCanError(ie) {
				return &cb1b11CondNode{kind: cb1b11CondConst, triVal: -1}, true
			}
			return nil, false
		}
		if le.kind == ExprLiteral && le.lit.IsNullOrMissing() {
			if ts, ok1 := sc.matchStrOperand(re); ok1 && !ts.checkMaxLen {
				return &cb1b11CondNode{kind: cb1b11CondConst, triVal: -1}, true
			}
			if ie, ok2 := sc.compileIntExpr(re, depth+1); ok2 && !cb1b11IntExprCanError(ie) {
				return &cb1b11CondNode{kind: cb1b11CondConst, triVal: -1}, true
			}
			return nil, false
		}

		// 2. String / TRIM(string) <op> string literal:
		if ts, tok := sc.matchStrOperand(le); tok && re.kind == ExprLiteral && re.lit.Kind == KindString {
			var sb []byte
			if len(re.lit.Bytes) > 0 {
				sb = append([]byte(nil), re.lit.Bytes...)
			}
			return &cb1b11CondNode{
				kind:     cb1b11CondStrCmpLit,
				slot:     ts.slot,
				trimSpec: ts,
				op:       cmpOp,
				strVal:   sb,
			}, true
		}
		if ts, tok := sc.matchStrOperand(re); tok && le.kind == ExprLiteral && le.lit.Kind == KindString {
			var sb []byte
			if len(le.lit.Bytes) > 0 {
				sb = append([]byte(nil), le.lit.Bytes...)
			}
			return &cb1b11CondNode{
				kind:     cb1b11CondStrCmpLit,
				slot:     ts.slot,
				trimSpec: ts,
				op:       flipMKCmp(cmpOp),
				strVal:   sb,
			}, true
		}

		// 3. Bool column == / != bool literal:
		if le.kind == ExprFieldRef && len(le.subPath) == 0 && le.slotIdx >= 0 && le.slotIdx < sc.numPhysCols &&
			sc.colValid[le.slotIdx] && sc.colTypes[le.slotIdx] == collections.ColumnStoreValueBool &&
			re.kind == ExprLiteral && re.lit.Kind == KindBool && (cmpOp == mkCmpEq || cmpOp == mkCmpNeq) {
			return &cb1b11CondNode{kind: cb1b11CondBoolEqLit, slot: le.slotIdx, op: cmpOp, boolVal: re.lit.Bool}, true
		}
		if re.kind == ExprFieldRef && len(re.subPath) == 0 && re.slotIdx >= 0 && re.slotIdx < sc.numPhysCols &&
			sc.colValid[re.slotIdx] && sc.colTypes[re.slotIdx] == collections.ColumnStoreValueBool &&
			le.kind == ExprLiteral && le.lit.Kind == KindBool && (cmpOp == mkCmpEq || cmpOp == mkCmpNeq) {
			return &cb1b11CondNode{kind: cb1b11CondBoolEqLit, slot: re.slotIdx, op: cmpOp, boolVal: le.lit.Bool}, true
		}

		// 4. Float column <op> numeric literal (exact CompareValues parity for float64/int64/uint64/NaN):
		if le.kind == ExprFieldRef && len(le.subPath) == 0 && le.slotIdx >= 0 && le.slotIdx < sc.numPhysCols &&
			sc.colValid[le.slotIdx] && isRadixFloatColumnType(sc.colTypes[le.slotIdx]) &&
			re.kind == ExprLiteral && (re.lit.Kind == KindFloat64 || re.lit.Kind == KindInt64 || re.lit.Kind == KindUint64) {
			return &cb1b11CondNode{kind: cb1b11CondFloatCmpLit, slot: le.slotIdx, op: cmpOp, fltLit: re.lit}, true
		}
		if re.kind == ExprFieldRef && len(re.subPath) == 0 && re.slotIdx >= 0 && re.slotIdx < sc.numPhysCols &&
			sc.colValid[re.slotIdx] && isRadixFloatColumnType(sc.colTypes[re.slotIdx]) &&
			le.kind == ExprLiteral && (le.lit.Kind == KindFloat64 || le.lit.Kind == KindInt64 || le.lit.Kind == KindUint64) {
			return &cb1b11CondNode{kind: cb1b11CondFloatCmpLit, slot: re.slotIdx, op: flipMKCmp(cmpOp), fltLit: le.lit}, true
		}

		// 5. General infallible integer expression <op> literal or <op> integer expression:
		if ieL, okL := sc.compileIntExpr(le, depth+1); okL {
			if re.kind == ExprLiteral && re.lit.Kind == KindInt64 {
				return &cb1b11CondNode{
					kind:     cb1b11CondIntExprCmpLit,
					intExprA: ieL,
					op:       cmpOp,
					intVal:   re.lit.I64,
				}, true
			}
			if ieR, okR := sc.compileIntExpr(re, depth+1); okR {
				return &cb1b11CondNode{
					kind:     cb1b11CondIntExprCmpExpr,
					intExprA: ieL,
					intExprB: ieR,
					op:       cmpOp,
				}, true
			}
		}
		if le.kind == ExprLiteral && le.lit.Kind == KindInt64 {
			if ieR, okR := sc.compileIntExpr(re, depth+1); okR {
				return &cb1b11CondNode{
					kind:     cb1b11CondIntExprCmpLit,
					intExprA: ieR,
					op:       flipMKCmp(cmpOp),
					intVal:   le.lit.I64,
				}, true
			}
		}
		return nil, false
	default:
		return nil, false
	}
}

// cb1b11SamePureIntExpr reports whether two infallible cb1b11IntExpr trees are
// structurally identical pure deterministic expressions over the same row.
func cb1b11SamePureIntExpr(a, b *cb1b11IntExpr) bool {
	if a == nil || b == nil || a.kind != b.kind || a.allNull != b.allNull {
		return false
	}
	switch a.kind {
	case cb1b11IntConst:
		return a.constVal == b.constVal
	case cb1b11IntCol:
		return a.slot == b.slot
	case cb1b11IntExtract:
		return a.slot == b.slot && a.extSrc == b.extSrc
	case cb1b11IntUnaryNeg, cb1b11IntUnaryAbs:
		return cb1b11SamePureIntExpr(a.left, b.left)
	case cb1b11IntDiv:
		return cb1b11SamePureIntExpr(a.left, b.left) && cb1b11SamePureIntExpr(a.right, b.right)
	case cb1b11IntBinary:
		return a.binOp == b.binOp && cb1b11SamePureIntExpr(a.left, b.left) && cb1b11SamePureIntExpr(a.right, b.right)
	default:
		return false
	}
}

// cb1b11BigBoundsFitsInt64 reports whether [lo, hi] fits strictly within signed int64.
func cb1b11BigBoundsFitsInt64(lo, hi *big.Int) (int64, int64, bool) {
	if !lo.IsInt64() || !hi.IsInt64() {
		return 0, 0, false
	}
	return lo.Int64(), hi.Int64(), true
}

// compileIntExpr compiles a pure, statically overflow-free, infallible SQL
// integer expression with exact guaranteed inclusive [minVal, maxVal] bounds.
func (sc *cb1b11SchemaCtx) compileIntExpr(raw *CompiledExpr, depth int) (*cb1b11IntExpr, bool) {
	if sc.semantics != NullSemanticsSQL || depth > 16 {
		return nil, false
	}
	e, ok := sc.resolveExpr(raw, 0)
	if !ok || e == nil {
		return nil, false
	}

	// Unwrap outer integer CAST(expr AS INT2/INT4/INT8) when inner static bounds fit.
	if e.kind == ExprFunc && e.fn == fnCast {
		innerRaw, bitWidth, cok := unwrapSafeIntCastExpr(e)
		if !cok {
			return nil, false
		}
		// Check direct EXTRACT first (handles CAST(EXTRACT(...) AS INT)).
		if extSrc, lo, hi, eok := sc.matchInfallibleExtractExpr(e); eok {
			return &cb1b11IntExpr{
				kind:   cb1b11IntExtract,
				slot:   extSrc.colSlot,
				extSrc: extSrc,
				minVal: lo,
				maxVal: hi,
			}, true
		}
		innerIE, iok := sc.compileIntExpr(innerRaw, depth+1)
		if !iok {
			return nil, false
		}
		if innerIE.allNull {
			return innerIE, true
		}
		minB, maxB := signedBitBounds(bitWidth)
		if innerIE.minVal < minB || innerIE.maxVal > maxB {
			return nil, false
		}
		return innerIE, true
	}

	switch e.kind {
	case ExprLiteral:
		if e.lit.IsNullOrMissing() {
			return &cb1b11IntExpr{kind: cb1b11IntNull, allNull: true}, true
		}
		if e.lit.Kind == KindInt64 {
			return &cb1b11IntExpr{
				kind:     cb1b11IntConst,
				constVal: e.lit.I64,
				minVal:   e.lit.I64,
				maxVal:   e.lit.I64,
			}, true
		}
		return nil, false

	case ExprFieldRef:
		if len(e.subPath) != 0 || !sc.isValidSignedProjIntSlot(e.slotIdx) {
			return nil, false
		}
		lo, hi := radixIntColumnBounds(sc.colTypes[e.slotIdx])
		return &cb1b11IntExpr{
			kind:   cb1b11IntCol,
			slot:   e.slotIdx,
			minVal: lo,
			maxVal: hi,
		}, true

	case ExprUnary:
		if e.unOp != OpNeg {
			return nil, false
		}
		ch, cok := sc.compileIntExpr(e.child, depth+1)
		if !cok {
			return nil, false
		}
		if ch.allNull {
			return &cb1b11IntExpr{kind: cb1b11IntNull, allNull: true}, true
		}
		if ch.minVal == math.MinInt64 {
			return nil, false
		}
		return &cb1b11IntExpr{
			kind:   cb1b11IntUnaryNeg,
			left:   ch,
			minVal: -ch.maxVal,
			maxVal: -ch.minVal,
		}, true

	case ExprBinary:
		switch e.binOp {
		case OpAdd, OpSub, OpMul:
			l, lok := sc.compileIntExpr(e.left, depth+1)
			r, rok := sc.compileIntExpr(e.right, depth+1)
			if !lok || !rok {
				return nil, false
			}
			if l.allNull || r.allNull {
				if cb1b11IntExprCanError(l) || cb1b11IntExprCanError(r) {
					return nil, false
				}
				return &cb1b11IntExpr{kind: cb1b11IntNull, allNull: true}, true
			}
			lLo, lHi := big.NewInt(l.minVal), big.NewInt(l.maxVal)
			rLo, rHi := big.NewInt(r.minVal), big.NewInt(r.maxVal)
			var outLo, outHi *big.Int
			switch e.binOp {
			case OpAdd:
				outLo = new(big.Int).Add(lLo, rLo)
				outHi = new(big.Int).Add(lHi, rHi)
			case OpSub:
				if r.kind == cb1b11IntBinary && r.binOp == OpMod && cb1b11SamePureIntExpr(l, r.left) {
					// Truncating remainder r = l % m always has the same sign as l and |r| <= |l|,
					// so l - (l % m) lies inside [min(l.minVal, 0), max(l.maxVal, 0)] without overflow
					// even when l spans the full signed int64 range [MinInt64, MaxInt64].
					outLo = big.NewInt(min(l.minVal, 0))
					outHi = big.NewInt(max(l.maxVal, 0))
				} else {
					outLo = new(big.Int).Sub(lLo, rHi)
					outHi = new(big.Int).Sub(lHi, rLo)
				}
			case OpMul:
				p1 := new(big.Int).Mul(lLo, rLo)
				p2 := new(big.Int).Mul(lLo, rHi)
				p3 := new(big.Int).Mul(lHi, rLo)
				p4 := new(big.Int).Mul(lHi, rHi)
				outLo, outHi = p1, p1
				for _, p := range []*big.Int{p2, p3, p4} {
					if p.Cmp(outLo) < 0 {
						outLo = p
					}
					if p.Cmp(outHi) > 0 {
						outHi = p
					}
				}
			}
			lo64, hi64, fits := cb1b11BigBoundsFitsInt64(outLo, outHi)
			if !fits {
				return nil, false
			}
			return &cb1b11IntExpr{
				kind:   cb1b11IntBinary,
				binOp:  e.binOp,
				left:   l,
				right:  r,
				minVal: lo64,
				maxVal: hi64,
			}, true

		case OpMod:
			return sc.compileModIntExpr(e.left, e.right, depth)
		default:
			return nil, false
		}

	case ExprFunc:
		if extSrc, lo, hi, eok := sc.matchInfallibleExtractExpr(e); eok {
			return &cb1b11IntExpr{
				kind:   cb1b11IntExtract,
				slot:   extSrc.colSlot,
				extSrc: extSrc,
				minVal: lo,
				maxVal: hi,
			}, true
		}
		if ls, lok := sc.matchStrLenExpr(e); lok {
			var maxLen int64
			if ls.checkMaxLen {
				// Checked BTRIM/LTRIM/RTRIM raises an error on > maxScalarStringBytes.
				maxLen = int64(maxScalarStringBytes)
				if ls.lenMode == dictEvalLenBits {
					maxLen *= 8
				}
			} else {
				// Stored untrimmed / RTRIM_SPACES strings are not capped at maxScalarStringBytes;
				// use conservative non-negative int64 bounds so near-MaxInt64 arithmetic
				// declines to scalar uint64-promoting evaluation.
				if ls.lenMode == dictEvalLenBits {
					maxLen = math.MaxInt64
				} else {
					maxLen = math.MaxInt64 / 8
				}
			}
			return &cb1b11IntExpr{
				kind:    cb1b11IntStrLen,
				slot:    ls.slot,
				lenSpec: ls,
				minVal:  0,
				maxVal:  maxLen,
			}, true
		}
		switch e.fn {
		case fnMod:
			if len(e.args) != 2 {
				return nil, false
			}
			return sc.compileModIntExpr(e.args[0], e.args[1], depth)
		case fnDiv:
			if len(e.args) != 2 {
				return nil, false
			}
			return sc.compileDivIntExpr(e.args[0], e.args[1], depth)
		case fnAbs:
			if len(e.args) != 1 {
				return nil, false
			}
			ch, cok := sc.compileIntExpr(e.args[0], depth+1)
			if !cok {
				return nil, false
			}
			if ch.allNull {
				return &cb1b11IntExpr{kind: cb1b11IntNull, allNull: true}, true
			}
			if ch.minVal == math.MinInt64 {
				return nil, false // ABS(MinInt64) yields KindUint64 in evalFunc
			}
			var lo, hi int64
			if ch.minVal >= 0 {
				lo, hi = ch.minVal, ch.maxVal
			} else if ch.maxVal <= 0 {
				lo, hi = -ch.maxVal, -ch.minVal
			} else {
				lo = 0
				hi = max(-ch.minVal, ch.maxVal)
			}
			return &cb1b11IntExpr{
				kind:   cb1b11IntUnaryAbs,
				left:   ch,
				minVal: lo,
				maxVal: hi,
			}, true
		case fnCase:
			if len(e.args) < 2 {
				return nil, false
			}
			nArgs := len(e.args)
			branches := make([]cb1b11IntCaseBranch, 0, nArgs/2)
			haveBounds := false
			var lo, hi int64
			mergeBounds := func(sub *cb1b11IntExpr) {
				if sub.allNull {
					return
				}
				if !haveBounds {
					lo, hi = sub.minVal, sub.maxVal
					haveBounds = true
					return
				}
				if sub.minVal < lo {
					lo = sub.minVal
				}
				if sub.maxVal > hi {
					hi = sub.maxVal
				}
			}
			for j := 0; j+1 < nArgs; j += 2 {
				cond, cok := sc.compileCond(e.args[j], depth+1)
				if !cok {
					return nil, false
				}
				tv, tok := sc.compileIntExpr(e.args[j+1], depth+1)
				if !tok {
					return nil, false
				}
				mergeBounds(tv)
				branches = append(branches, cb1b11IntCaseBranch{cond: cond, val: tv})
			}
			var elseIE *cb1b11IntExpr
			if nArgs%2 == 1 {
				var eok bool
				elseIE, eok = sc.compileIntExpr(e.args[nArgs-1], depth+1)
				if !eok {
					return nil, false
				}
				mergeBounds(elseIE)
			} else {
				elseIE = &cb1b11IntExpr{kind: cb1b11IntNull, allNull: true}
			}
			if !haveBounds {
				for i := range branches {
					if cb1b11CondCanError(branches[i].cond) {
						return nil, false
					}
				}
				return &cb1b11IntExpr{kind: cb1b11IntNull, allNull: true}, true
			}
			return &cb1b11IntExpr{
				kind:     cb1b11IntCase,
				branches: branches,
				elseExpr: elseIE,
				minVal:   lo,
				maxVal:   hi,
			}, true
		case fnCond:
			if len(e.args) != 3 {
				return nil, false
			}
			cond, cok := sc.compileCond(e.args[0], depth+1)
			if !cok {
				return nil, false
			}
			tv, tok := sc.compileIntExpr(e.args[1], depth+1)
			ev, eok := sc.compileIntExpr(e.args[2], depth+1)
			if !tok || !eok {
				return nil, false
			}
			if tv.allNull && ev.allNull {
				if cb1b11CondCanError(cond) {
					return nil, false
				}
				return &cb1b11IntExpr{kind: cb1b11IntNull, allNull: true}, true
			}
			var lo, hi int64
			switch {
			case tv.allNull:
				lo, hi = ev.minVal, ev.maxVal
			case ev.allNull:
				lo, hi = tv.minVal, tv.maxVal
			default:
				lo = min(tv.minVal, ev.minVal)
				hi = max(tv.maxVal, ev.maxVal)
			}
			return &cb1b11IntExpr{
				kind:     cb1b11IntCase,
				branches: []cb1b11IntCaseBranch{{cond: cond, val: tv}},
				elseExpr: ev,
				minVal:   lo,
				maxVal:   hi,
			}, true
		}
	}
	return nil, false
}

func (sc *cb1b11SchemaCtx) compileModIntExpr(leftRaw, rightRaw *CompiledExpr, depth int) (*cb1b11IntExpr, bool) {
	re, rok := sc.resolveExpr(rightRaw, 0)
	if !rok || re == nil || re.kind != ExprLiteral {
		return nil, false
	}
	if re.lit.IsNullOrMissing() {
		// Ensure left operand cannot raise a TRIM result-size error before folding x % NULL -> NULL.
		if ieL, lok := sc.compileIntExpr(leftRaw, depth+1); !lok || cb1b11IntExprCanError(ieL) {
			return nil, false
		}
		return &cb1b11IntExpr{kind: cb1b11IntNull, allNull: true}, true
	}
	if re.lit.Kind != KindInt64 || re.lit.I64 == 0 || re.lit.I64 == math.MinInt64 {
		return nil, false
	}
	m := re.lit.I64
	l, lok := sc.compileIntExpr(leftRaw, depth+1)
	if !lok {
		return nil, false
	}
	if l.allNull {
		return &cb1b11IntExpr{kind: cb1b11IntNull, allNull: true}, true
	}
	if m == -1 && l.minVal == math.MinInt64 {
		return nil, false
	}
	absM := m
	if absM < 0 {
		absM = -absM
	}
	var lo, hi int64
	if absM == 1 {
		lo, hi = 0, 0
	} else if l.minVal >= 0 {
		lo = 0
		hi = min(l.maxVal, absM-1)
	} else if l.maxVal <= 0 {
		lo = max(l.minVal, -(absM - 1))
		hi = 0
	} else {
		lo = -(absM - 1)
		hi = absM - 1
	}
	return &cb1b11IntExpr{
		kind:   cb1b11IntBinary,
		binOp:  OpMod,
		left:   l,
		right:  &cb1b11IntExpr{kind: cb1b11IntConst, constVal: m, minVal: m, maxVal: m},
		minVal: lo,
		maxVal: hi,
	}, true
}

func (sc *cb1b11SchemaCtx) compileDivIntExpr(leftRaw, rightRaw *CompiledExpr, depth int) (*cb1b11IntExpr, bool) {
	if cb1b17ForceDisable.Load() {
		return nil, false
	}
	re, rok := sc.resolveExpr(rightRaw, 0)
	if !rok || re == nil || re.kind != ExprLiteral {
		return nil, false
	}
	if re.lit.IsNullOrMissing() {
		if ieL, lok := sc.compileIntExpr(leftRaw, depth+1); !lok || cb1b11IntExprCanError(ieL) {
			return nil, false
		}
		return &cb1b11IntExpr{kind: cb1b11IntNull, allNull: true}, true
	}
	if re.lit.Kind != KindInt64 || re.lit.I64 == 0 {
		return nil, false
	}
	d := re.lit.I64
	l, lok := sc.compileIntExpr(leftRaw, depth+1)
	if !lok {
		return nil, false
	}
	if l.allNull {
		return &cb1b11IntExpr{kind: cb1b11IntNull, allNull: true}, true
	}
	if d == -1 && l.minVal == math.MinInt64 {
		return nil, false
	}
	q1, q2 := l.minVal/d, l.maxVal/d
	lo, hi := min(q1, q2), max(q1, q2)
	return &cb1b11IntExpr{
		kind:   cb1b11IntDiv,
		left:   l,
		right:  &cb1b11IntExpr{kind: cb1b11IntConst, constVal: d, minVal: d, maxVal: d},
		minVal: lo,
		maxVal: hi,
	}, true
}

func cb1b11IntExprCanError(e *cb1b11IntExpr) bool {
	if e == nil {
		return false
	}
	switch e.kind {
	case cb1b11IntStrLen:
		return e.lenSpec.checkMaxLen
	case cb1b11IntUnaryNeg, cb1b11IntUnaryAbs:
		return cb1b11IntExprCanError(e.left)
	case cb1b11IntBinary, cb1b11IntDiv:
		return cb1b11IntExprCanError(e.left) || cb1b11IntExprCanError(e.right)
	case cb1b11IntCase:
		for i := range e.branches {
			if cb1b11CondCanError(e.branches[i].cond) || cb1b11IntExprCanError(e.branches[i].val) {
				return true
			}
		}
		return cb1b11IntExprCanError(e.elseExpr)
	default:
		return false
	}
}

func cb1b11CondCanError(c *cb1b11CondNode) bool {
	if c == nil {
		return false
	}
	switch c.kind {
	case cb1b11CondAnd, cb1b11CondOr:
		return cb1b11CondCanError(c.left) || cb1b11CondCanError(c.right)
	case cb1b11CondNot, cb1b11CondIsNotTrue:
		return cb1b11CondCanError(c.left)
	case cb1b11CondStrCmpLit, cb1b11CondStrIn:
		return c.trimSpec.checkMaxLen
	case cb1b11CondIntExprCmpLit, cb1b11CondIntExprIn:
		return cb1b11IntExprCanError(c.intExprA)
	case cb1b11CondIntExprCmpExpr:
		return cb1b11IntExprCanError(c.intExprA) || cb1b11IntExprCanError(c.intExprB)
	default:
		return false
	}
}

func collectCB1B11IntSlots(e *cb1b11IntExpr, dst []bool) {
	if e == nil {
		return
	}
	switch e.kind {
	case cb1b11IntCol, cb1b11IntExtract, cb1b11IntStrLen:
		if e.slot >= 0 && e.slot < len(dst) {
			dst[e.slot] = true
		}
	case cb1b11IntUnaryNeg, cb1b11IntUnaryAbs:
		collectCB1B11IntSlots(e.left, dst)
	case cb1b11IntBinary, cb1b11IntDiv:
		collectCB1B11IntSlots(e.left, dst)
		collectCB1B11IntSlots(e.right, dst)
	case cb1b11IntCase:
		for i := range e.branches {
			collectCB1B11CondSlots(e.branches[i].cond, dst)
			collectCB1B11IntSlots(e.branches[i].val, dst)
		}
		collectCB1B11IntSlots(e.elseExpr, dst)
	}
}

// compileSingleColRadixIntExpr compiles a single-column statically overflow-free
// integer arithmetic or compound time-part expression (e.g. ClickBench q014
// RemoteIP - RemoteIP % 256 and EXTRACT(HOUR FROM EventTime)*60 + EXTRACT(MINUTE FROM EventTime))
// into a pure stack-evaluable cb1b11IntExpr for Radix GROUP BY.
func compileSingleColRadixIntExpr(
	ce *CompiledExpr,
	nCols int,
	colValid []bool,
	colTypes []collections.ColumnStoreValueType,
) (colSlot int, isStr bool, ie *cb1b11IntExpr, ok bool) {
	if cb1b17ForceDisable.Load() || ce == nil || nCols <= 0 {
		return -1, false, nil, false
	}
	sc := &cb1b11SchemaCtx{
		numPhysCols: nCols,
		colTypes:    colTypes,
		colValid:    colValid,
		semantics:   NullSemanticsSQL,
	}
	compiled, cok := sc.compileIntExpr(ce, 0)
	if !cok || compiled == nil || compiled.allNull {
		return -1, false, nil, false
	}
	foundSlot := -1
	var walk func(e *cb1b11IntExpr) bool
	walk = func(e *cb1b11IntExpr) bool {
		if e == nil || e.allNull {
			return false
		}
		switch e.kind {
		case cb1b11IntConst:
			return true
		case cb1b11IntCol, cb1b11IntExtract:
			if e.slot < 0 || e.slot >= nCols || !colValid[e.slot] {
				return false
			}
			if foundSlot < 0 {
				foundSlot = e.slot
			} else if foundSlot != e.slot {
				return false
			}
			return true
		case cb1b11IntUnaryNeg, cb1b11IntUnaryAbs:
			return walk(e.left)
		case cb1b11IntBinary, cb1b11IntDiv:
			return walk(e.left) && walk(e.right)
		default:
			return false
		}
	}
	if !walk(compiled) || foundSlot < 0 {
		return -1, false, nil, false
	}
	return foundSlot, colTypes[foundSlot] == collections.ColumnStoreValueString, compiled, true
}

func evalCB1B11SingleIntColVal(e *cb1b11IntExpr, colVal int64) (val int64, valid bool, fallback bool) {
	switch e.kind {
	case cb1b11IntConst:
		return e.constVal, true, false
	case cb1b11IntCol:
		return colVal, true, false
	case cb1b11IntExtract:
		v, isNull, fb := evalRadixExtractInt64Transformed(e.extSrc.extractField, e.extSrc.extractTransform, colVal)
		if fb {
			return 0, false, true
		}
		return v, !isNull, false
	case cb1b11IntUnaryNeg:
		v, ok, fb := evalCB1B11SingleIntColVal(e.left, colVal)
		if fb || !ok {
			return 0, false, fb
		}
		return -v, true, false
	case cb1b11IntUnaryAbs:
		v, ok, fb := evalCB1B11SingleIntColVal(e.left, colVal)
		if fb || !ok {
			return 0, false, fb
		}
		if v < 0 {
			v = -v
		}
		return v, true, false
	case cb1b11IntDiv:
		lv, lok, lfb := evalCB1B11SingleIntColVal(e.left, colVal)
		if lfb || !lok {
			return 0, false, lfb
		}
		rv, rok, rfb := evalCB1B11SingleIntColVal(e.right, colVal)
		if rfb || !rok {
			return 0, false, rfb
		}
		return lv / rv, true, false
	case cb1b11IntBinary:
		lv, lok, lfb := evalCB1B11SingleIntColVal(e.left, colVal)
		if lfb || !lok {
			return 0, false, lfb
		}
		rv, rok, rfb := evalCB1B11SingleIntColVal(e.right, colVal)
		if rfb || !rok {
			return 0, false, rfb
		}
		switch e.binOp {
		case OpAdd:
			return lv + rv, true, false
		case OpSub:
			return lv - rv, true, false
		case OpMul:
			return lv * rv, true, false
		case OpMod:
			return lv % rv, true, false
		}
	}
	return 0, false, false
}

func evalCB1B11SingleStrColBytes(e *cb1b11IntExpr, b []byte, cache *radixDatePrefixCache) (int64, bool) {
	switch e.kind {
	case cb1b11IntConst:
		return e.constVal, true
	case cb1b11IntExtract:
		var v int64
		var isNull bool
		if cache != nil {
			v, isNull = evalRadixExtractBytesCached(e.extSrc.extractField, b, cache)
		} else {
			v, isNull = evalRadixExtractBytes(e.extSrc.extractField, b)
		}
		return v, !isNull
	case cb1b11IntUnaryNeg:
		v, ok := evalCB1B11SingleStrColBytes(e.left, b, cache)
		if !ok {
			return 0, false
		}
		return -v, true
	case cb1b11IntUnaryAbs:
		v, ok := evalCB1B11SingleStrColBytes(e.left, b, cache)
		if !ok {
			return 0, false
		}
		if v < 0 {
			v = -v
		}
		return v, true
	case cb1b11IntDiv:
		lv, lok := evalCB1B11SingleStrColBytes(e.left, b, cache)
		if !lok {
			return 0, false
		}
		rv, rok := evalCB1B11SingleStrColBytes(e.right, b, cache)
		if !rok {
			return 0, false
		}
		return lv / rv, true
	case cb1b11IntBinary:
		lv, lok := evalCB1B11SingleStrColBytes(e.left, b, cache)
		if !lok {
			return 0, false
		}
		rv, rok := evalCB1B11SingleStrColBytes(e.right, b, cache)
		if !rok {
			return 0, false
		}
		switch e.binOp {
		case OpAdd:
			return lv + rv, true
		case OpSub:
			return lv - rv, true
		case OpMul:
			return lv * rv, true
		case OpMod:
			return lv % rv, true
		}
	}
	return 0, false
}

func collectCB1B11CondSlots(c *cb1b11CondNode, dst []bool) {
	if c == nil {
		return
	}
	switch c.kind {
	case cb1b11CondAnd, cb1b11CondOr:
		collectCB1B11CondSlots(c.left, dst)
		collectCB1B11CondSlots(c.right, dst)
	case cb1b11CondNot, cb1b11CondIsNotTrue:
		collectCB1B11CondSlots(c.left, dst)
	case cb1b11CondIsNull, cb1b11CondIsNotNull, cb1b11CondBoolTruthy, cb1b11CondBoolEqLit,
		cb1b11CondIntTruthy, cb1b11CondFloatCmpLit, cb1b11CondStrCmpLit, cb1b11CondStrIn:
		if c.slot >= 0 && c.slot < len(dst) {
			dst[c.slot] = true
		}
	case cb1b11CondIntExprCmpLit, cb1b11CondIntExprIn:
		collectCB1B11IntSlots(c.intExprA, dst)
	case cb1b11CondIntExprCmpExpr:
		collectCB1B11IntSlots(c.intExprA, dst)
		collectCB1B11IntSlots(c.intExprB, dst)
	}
}

// cb1b11UnwrapFilteredDistinct unwraps single-branch filtered COUNT(DISTINCT):
//   - CASE WHEN cond THEN target [ELSE NULL] END
//   - CASE WHEN cond THEN NULL ELSE target END
//   - COND(cond, target, NULL) / COND(cond, NULL, target)
func (sc *cb1b11SchemaCtx) unwrapFilteredDistinct(raw *CompiledExpr) (target *CompiledExpr, cond *cb1b11CondNode, hasFilter bool, ok bool) {
	e, rok := sc.resolveExpr(raw, 0)
	if !rok || e == nil {
		return nil, nil, false, false
	}
	if e.kind == ExprFunc && e.fn == fnCase && (len(e.args) == 2 || len(e.args) == 3) {
		thenE, tok := sc.resolveExpr(e.args[1], 0)
		if !tok || thenE == nil {
			return nil, nil, false, false
		}
		var elseE *CompiledExpr
		if len(e.args) == 3 {
			var eok bool
			elseE, eok = sc.resolveExpr(e.args[2], 0)
			if !eok || elseE == nil {
				return nil, nil, false, false
			}
		}
		elseIsNull := elseE == nil || (elseE.kind == ExprLiteral && elseE.lit.IsNullOrMissing())
		thenIsNull := thenE.kind == ExprLiteral && thenE.lit.IsNullOrMissing()
		if elseIsNull && !thenIsNull {
			cNode, cok := sc.compileCond(e.args[0], 0)
			if !cok {
				return nil, nil, false, false
			}
			return thenE, cNode, true, true
		}
		if thenIsNull && elseE != nil && !elseIsNull {
			cNode, cok := sc.compileCond(e.args[0], 0)
			if !cok {
				return nil, nil, false, false
			}
			return elseE, &cb1b11CondNode{kind: cb1b11CondIsNotTrue, left: cNode}, true, true
		}
		return nil, nil, false, false
	}
	if e.kind == ExprFunc && e.fn == fnCond && len(e.args) == 3 {
		thenE, tok := sc.resolveExpr(e.args[1], 0)
		elseE, eok := sc.resolveExpr(e.args[2], 0)
		if !tok || !eok || thenE == nil || elseE == nil {
			return nil, nil, false, false
		}
		elseIsNull := elseE.kind == ExprLiteral && elseE.lit.IsNullOrMissing()
		thenIsNull := thenE.kind == ExprLiteral && thenE.lit.IsNullOrMissing()
		if elseIsNull && !thenIsNull {
			cNode, cok := sc.compileCond(e.args[0], 0)
			if !cok {
				return nil, nil, false, false
			}
			return thenE, cNode, true, true
		}
		if thenIsNull && !elseIsNull {
			cNode, cok := sc.compileCond(e.args[0], 0)
			if !cok {
				return nil, nil, false, false
			}
			return elseE, &cb1b11CondNode{kind: cb1b11CondIsNotTrue, left: cNode}, true, true
		}
		return nil, nil, false, false
	}
	return e, nil, false, true
}

// ============================================================================
// Per-Part Dictionary Memoized Evaluation State (O(D) per part, Charged Memory)
// ============================================================================

type cb1b11DictStrKey struct {
	slot        int
	field       extractFieldKind
	lenMode     dictEvalLenMode
	trimMode    cb1b11TrimMode
	spaceOnly   bool
	checkMaxLen bool
	cutset      string
}

type cb1b11DictIntMemo struct {
	key       cb1b11DictStrKey
	gen       uint64
	partID    uint64
	partIdx   int
	dictLen   int
	canCache  bool
	vals      []int64
	valid     []bool
	accounted int64
}

type cb1b11DictPredMemo struct {
	node      *cb1b11CondNode
	gen       uint64
	partID    uint64
	partIdx   int
	dictLen   int
	canCache  bool
	lut       []int8 // -1 = null, 0 = false, 1 = true
	accounted int64
}

type cb1b11EvalWorker struct {
	intMemos     []cb1b11DictIntMemo
	predMemos    []cb1b11DictPredMemo
	selRows      []int
	selRowsBytes int64
}

func (w *cb1b11EvalWorker) ensureSelRows(needCap int, maxMem int64, usedMem, peakMem *atomic.Int64) ([]int, error) {
	if cap(w.selRows) >= needCap {
		return w.selRows[:0], nil
	}
	newCap := max(needCap, cap(w.selRows)*2)
	const intBytes = int64(8)
	newBytes := int64(newCap) * intBytes
	delta := newBytes - w.selRowsBytes
	if delta > 0 && usedMem != nil && !pairHashChargeMem(usedMem, peakMem, maxMem, delta) {
		return nil, ErrMemoryLimitExceeded
	}
	w.selRows = make([]int, 0, newCap)
	actualBytes := int64(cap(w.selRows)) * intBytes
	if usedMem != nil && actualBytes != w.selRowsBytes+delta {
		usedMem.Add(actualBytes - (w.selRowsBytes + delta))
	}
	w.selRowsBytes = actualBytes
	return w.selRows[:0], nil
}

func (w *cb1b11EvalWorker) release(usedMem *atomic.Int64) {
	if w == nil {
		return
	}
	for i := range w.intMemos {
		if w.intMemos[i].accounted > 0 && usedMem != nil {
			usedMem.Add(-w.intMemos[i].accounted)
			w.intMemos[i].accounted = 0
		}
		w.intMemos[i].vals = nil
		w.intMemos[i].valid = nil
		w.intMemos[i].canCache = false
	}
	w.intMemos = w.intMemos[:0]
	for i := range w.predMemos {
		if w.predMemos[i].accounted > 0 && usedMem != nil {
			usedMem.Add(-w.predMemos[i].accounted)
			w.predMemos[i].accounted = 0
		}
		w.predMemos[i].lut = nil
		w.predMemos[i].canCache = false
	}
	w.predMemos = w.predMemos[:0]
	if w.selRowsBytes > 0 && usedMem != nil {
		usedMem.Add(-w.selRowsBytes)
		w.selRowsBytes = 0
	}
	w.selRows = nil
}

func (w *cb1b11EvalWorker) getOrBuildDictExtractMemo(
	batch *collections.ProjectedColumnBatch,
	src radixIntKeySource,
	maxMem int64,
	usedMem, peakMem *atomic.Int64,
) (*cb1b11DictIntMemo, error) {
	col := &batch.Columns[src.colSlot]
	dLen := dictColumnLen(col)
	key := cb1b11DictStrKey{slot: src.colSlot, field: src.extractField}
	canCache := batch.Generation != 0 || batch.PartID != 0
	idx := -1
	for i := range w.intMemos {
		if w.intMemos[i].key == key {
			idx = i
			break
		}
	}
	if idx < 0 {
		w.intMemos = append(w.intMemos, cb1b11DictIntMemo{key: key})
		idx = len(w.intMemos) - 1
	}
	m := &w.intMemos[idx]
	if m.canCache && canCache && m.gen == batch.Generation && m.partID == batch.PartID && m.partIdx == batch.PartIdx && m.dictLen == dLen {
		return m, nil
	}
	if cap(m.vals) < dLen || cap(m.valid) < dLen {
		newCap := max(dLen, cap(m.vals)*2)
		needBytes := int64(newCap) * 9
		if usedMem != nil && !pairHashChargeMem(usedMem, peakMem, maxMem, needBytes) {
			return nil, ErrMemoryLimitExceeded
		}
		oldAccounted := m.accounted
		m.vals = make([]int64, dLen, newCap)
		m.valid = make([]bool, dLen, newCap)
		actual := int64(cap(m.vals))*8 + int64(cap(m.valid))
		if usedMem != nil {
			usedMem.Add(actual - needBytes - oldAccounted)
		}
		m.accounted = actual
	} else {
		m.vals = m.vals[:dLen]
		m.valid = m.valid[:dLen]
	}
	for ci := 0; ci < dLen; ci++ {
		b := dictColumnBytesAt(col, ci)
		v, isNull := evalRadixExtractBytes(src.extractField, b)
		m.vals[ci] = v
		m.valid[ci] = !isNull
	}
	m.canCache = canCache
	m.gen = batch.Generation
	m.partID = batch.PartID
	m.partIdx = batch.PartIdx
	m.dictLen = dLen
	return m, nil
}

func (w *cb1b11EvalWorker) getOrBuildDictStrLenMemo(
	batch *collections.ProjectedColumnBatch,
	ls cb1b11StrLenSpec,
	maxMem int64,
	usedMem, peakMem *atomic.Int64,
) (*cb1b11DictIntMemo, error) {
	col := &batch.Columns[ls.slot]
	dLen := dictColumnLen(col)
	key := cb1b11DictStrKey{
		slot:        ls.slot,
		field:       extractFieldKind(250),
		lenMode:     ls.lenMode,
		trimMode:    ls.trimMode,
		spaceOnly:   ls.spaceOnly,
		checkMaxLen: ls.checkMaxLen,
		cutset:      ls.cutset,
	}
	canCache := batch.Generation != 0 || batch.PartID != 0
	idx := -1
	for i := range w.intMemos {
		if w.intMemos[i].key == key {
			idx = i
			break
		}
	}
	if idx < 0 {
		w.intMemos = append(w.intMemos, cb1b11DictIntMemo{key: key})
		idx = len(w.intMemos) - 1
	}
	m := &w.intMemos[idx]
	if m.canCache && canCache && m.gen == batch.Generation && m.partID == batch.PartID && m.partIdx == batch.PartIdx && m.dictLen == dLen {
		return m, nil
	}
	if cap(m.vals) < dLen {
		newCap := max(dLen, cap(m.vals)*2)
		needBytes := int64(newCap) * 8
		if usedMem != nil && !pairHashChargeMem(usedMem, peakMem, maxMem, needBytes) {
			return nil, ErrMemoryLimitExceeded
		}
		oldAccounted := m.accounted
		m.vals = make([]int64, dLen, newCap)
		actual := int64(cap(m.vals)) * 8
		if usedMem != nil {
			usedMem.Add(actual - needBytes - oldAccounted)
		}
		m.accounted = actual
	} else {
		m.vals = m.vals[:dLen]
	}
	if ls.trimMode == cb1b11TrimNone && ls.lenMode == dictEvalLenRunes && len(col.DictRuneLens) >= dLen {
		rl := col.DictRuneLens[:dLen]
		for ci := 0; ci < dLen; ci++ {
			m.vals[ci] = int64(rl[ci])
		}
	} else {
		for ci := 0; ci < dLen; ci++ {
			b := dictColumnBytesAt(col, ci)
			tb := cb1b11ApplyTrimBytes(b, ls.trimMode, ls.cutset, ls.spaceOnly)
			if ls.checkMaxLen && len(tb) > maxScalarStringBytes {
				// Record negative sentinel so error fires iff a qualifying row references ci.
				m.vals[ci] = -int64(len(tb))
			} else {
				m.vals[ci] = cb1b11EvalStrLenBytes(tb, ls.lenMode)
			}
		}
	}
	m.canCache = canCache
	m.gen = batch.Generation
	m.partID = batch.PartID
	m.partIdx = batch.PartIdx
	m.dictLen = dLen
	return m, nil
}

func (w *cb1b11EvalWorker) getOrBuildDictPredMemo(
	batch *collections.ProjectedColumnBatch,
	c *cb1b11CondNode,
	maxMem int64,
	usedMem, peakMem *atomic.Int64,
) (*cb1b11DictPredMemo, error) {
	col := &batch.Columns[c.slot]
	dLen := dictColumnLen(col)
	canCache := batch.Generation != 0 || batch.PartID != 0
	idx := -1
	for i := range w.predMemos {
		if w.predMemos[i].node == c {
			idx = i
			break
		}
	}
	if idx < 0 {
		w.predMemos = append(w.predMemos, cb1b11DictPredMemo{node: c})
		idx = len(w.predMemos) - 1
	}
	m := &w.predMemos[idx]
	if m.canCache && canCache && m.gen == batch.Generation && m.partID == batch.PartID && m.partIdx == batch.PartIdx && m.dictLen == dLen {
		return m, nil
	}
	if cap(m.lut) < dLen {
		newCap := max(dLen, cap(m.lut)*2)
		needBytes := int64(newCap)
		if usedMem != nil && !pairHashChargeMem(usedMem, peakMem, maxMem, needBytes) {
			return nil, ErrMemoryLimitExceeded
		}
		oldAccounted := m.accounted
		m.lut = make([]int8, dLen, newCap)
		actual := int64(cap(m.lut))
		if usedMem != nil {
			usedMem.Add(actual - needBytes - oldAccounted)
		}
		m.accounted = actual
	} else {
		m.lut = m.lut[:dLen]
	}
	ts := c.trimSpec
	for ci := 0; ci < dLen; ci++ {
		b := dictColumnBytesAt(col, ci)
		tb := cb1b11ApplyTrimBytes(b, ts.mode, ts.cutset, ts.spaceOnly)
		if ts.checkMaxLen && len(tb) > maxScalarStringBytes {
			// Sentinel -2: raises scalarStringResult error iff a row evaluates ci.
			m.lut[ci] = -2
			continue
		}
		var match bool
		if c.kind == cb1b11CondStrCmpLit {
			match = mkEvalBytesCmp(tb, "", false, c.strVal, c.op)
		} else {
			_, found := c.strSet[string(tb)]
			match = found != c.negated
		}
		if match {
			m.lut[ci] = 1
		} else {
			m.lut[ci] = 0
		}
	}
	m.canCache = canCache
	m.gen = batch.Generation
	m.partID = batch.PartID
	m.partIdx = batch.PartIdx
	m.dictLen = dLen
	return m, nil
}

func (w *cb1b11EvalWorker) evalIntRow(
	batch *collections.ProjectedColumnBatch,
	e *cb1b11IntExpr,
	r int,
	maxMem int64,
	usedMem, peakMem *atomic.Int64,
) (int64, bool, error) {
	switch e.kind {
	case cb1b11IntConst:
		return e.constVal, true, nil
	case cb1b11IntNull:
		return 0, false, nil
	case cb1b11IntCol:
		col := &batch.Columns[e.slot]
		if columnarRowIsNullOrMissing(col, r) || r >= len(col.Int64s) {
			return 0, false, nil
		}
		return col.Int64s[r], true, nil
	case cb1b11IntExtract:
		col := &batch.Columns[e.slot]
		if columnarRowIsNullOrMissing(col, r) {
			return 0, false, nil
		}
		if e.extSrc.isStrExtract {
			if isDictStringColumn(col, batch.Rows) {
				memo, err := w.getOrBuildDictExtractMemo(batch, e.extSrc, maxMem, usedMem, peakMem)
				if err != nil {
					return 0, false, err
				}
				code, ok := colDictCodeAt(col, r)
				if !ok || code < 0 || int(code) >= memo.dictLen || !memo.valid[code] {
					return 0, false, nil
				}
				return memo.vals[code], true, nil
			}
			b, ok := readColumnStringBytes(col, r)
			if !ok {
				return 0, false, nil
			}
			v, isNull := evalRadixExtractBytes(e.extSrc.extractField, b)
			return v, !isNull, nil
		}
		if r >= len(col.Int64s) {
			return 0, false, nil
		}
		v, isNull, fallback := evalRadixExtractInt64Transformed(e.extSrc.extractField, e.extSrc.extractTransform, col.Int64s[r])
		if fallback {
			return 0, false, nil
		}
		return v, !isNull, nil
	case cb1b11IntStrLen:
		col := &batch.Columns[e.slot]
		if columnarRowIsNullOrMissing(col, r) {
			return 0, false, nil
		}
		if isDictStringColumn(col, batch.Rows) {
			memo, err := w.getOrBuildDictStrLenMemo(batch, e.lenSpec, maxMem, usedMem, peakMem)
			if err != nil {
				return 0, false, err
			}
			code, ok := colDictCodeAt(col, r)
			if !ok || code < 0 || int(code) >= memo.dictLen {
				return 0, false, nil
			}
			v := memo.vals[code]
			if v < 0 {
				return 0, false, cb1b11ScalarStringTooLongErr(int(-v))
			}
			return v, true, nil
		}
		b, ok := readColumnStringBytes(col, r)
		if !ok {
			return 0, false, nil
		}
		tb := cb1b11ApplyTrimBytes(b, e.lenSpec.trimMode, e.lenSpec.cutset, e.lenSpec.spaceOnly)
		if e.lenSpec.checkMaxLen && len(tb) > maxScalarStringBytes {
			return 0, false, cb1b11ScalarStringTooLongErr(len(tb))
		}
		return cb1b11EvalStrLenBytes(tb, e.lenSpec.lenMode), true, nil
	case cb1b11IntUnaryNeg:
		v, ok, err := w.evalIntRow(batch, e.left, r, maxMem, usedMem, peakMem)
		if err != nil || !ok {
			return 0, false, err
		}
		return -v, true, nil
	case cb1b11IntUnaryAbs:
		v, ok, err := w.evalIntRow(batch, e.left, r, maxMem, usedMem, peakMem)
		if err != nil || !ok {
			return 0, false, err
		}
		if v < 0 {
			v = -v
		}
		return v, true, nil
	case cb1b11IntDiv:
		lv, lok, err := w.evalIntRow(batch, e.left, r, maxMem, usedMem, peakMem)
		if err != nil {
			return 0, false, err
		}
		rv, rok, err := w.evalIntRow(batch, e.right, r, maxMem, usedMem, peakMem)
		if err != nil || !lok || !rok {
			return 0, false, err
		}
		return lv / rv, true, nil
	case cb1b11IntBinary:
		lv, lok, err := w.evalIntRow(batch, e.left, r, maxMem, usedMem, peakMem)
		if err != nil {
			return 0, false, err
		}
		rv, rok, err := w.evalIntRow(batch, e.right, r, maxMem, usedMem, peakMem)
		if err != nil || !lok || !rok {
			return 0, false, err
		}
		switch e.binOp {
		case OpAdd:
			return lv + rv, true, nil
		case OpSub:
			return lv - rv, true, nil
		case OpMul:
			return lv * rv, true, nil
		case OpMod:
			return lv % rv, true, nil
		}
	case cb1b11IntCase:
		for i := range e.branches {
			tri, err := w.evalCondTriRow(batch, e.branches[i].cond, r, maxMem, usedMem, peakMem)
			if err != nil {
				return 0, false, err
			}
			if tri == 1 {
				return w.evalIntRow(batch, e.branches[i].val, r, maxMem, usedMem, peakMem)
			}
		}
		return w.evalIntRow(batch, e.elseExpr, r, maxMem, usedMem, peakMem)
	}
	return 0, false, nil
}

func (w *cb1b11EvalWorker) evalCondTriRow(
	batch *collections.ProjectedColumnBatch,
	c *cb1b11CondNode,
	r int,
	maxMem int64,
	usedMem, peakMem *atomic.Int64,
) (int8, error) {
	switch c.kind {
	case cb1b11CondConst:
		return c.triVal, nil
	case cb1b11CondAnd:
		l, err := w.evalCondTriRow(batch, c.left, r, maxMem, usedMem, peakMem)
		if err != nil || l == 0 {
			return 0, err
		}
		rv, err := w.evalCondTriRow(batch, c.right, r, maxMem, usedMem, peakMem)
		if err != nil || rv == 0 {
			return 0, err
		}
		if l < 0 || rv < 0 {
			return -1, nil
		}
		return 1, nil
	case cb1b11CondOr:
		l, err := w.evalCondTriRow(batch, c.left, r, maxMem, usedMem, peakMem)
		if err != nil {
			return 0, err
		}
		if l == 1 {
			return 1, nil
		}
		rv, err := w.evalCondTriRow(batch, c.right, r, maxMem, usedMem, peakMem)
		if err != nil {
			return 0, err
		}
		if rv == 1 {
			return 1, nil
		}
		if l < 0 || rv < 0 {
			return -1, nil
		}
		return 0, nil
	case cb1b11CondNot:
		v, err := w.evalCondTriRow(batch, c.left, r, maxMem, usedMem, peakMem)
		if err != nil || v < 0 {
			return -1, err
		}
		if v == 0 {
			return 1, nil
		}
		return 0, nil
	case cb1b11CondIsNotTrue:
		v, err := w.evalCondTriRow(batch, c.left, r, maxMem, usedMem, peakMem)
		if err != nil {
			return -1, err
		}
		if v == 1 {
			return 0, nil
		}
		return 1, nil
	case cb1b11CondIsNull, cb1b11CondIsNotNull:
		col := &batch.Columns[c.slot]
		isNull := columnarRowIsNullOrMissing(col, r)
		if !isNull && col.Kind == collections.ProjectedColumnString {
			_, ok := readColumnStringBytes(col, r)
			isNull = !ok
		}
		if c.kind == cb1b11CondIsNull {
			if isNull {
				return 1, nil
			}
			return 0, nil
		}
		if isNull {
			return 0, nil
		}
		return 1, nil
	case cb1b11CondBoolTruthy:
		col := &batch.Columns[c.slot]
		if columnarRowIsNullOrMissing(col, r) || r >= len(col.Bools) {
			return -1, nil
		}
		if col.Bools[r] {
			return 1, nil
		}
		return 0, nil
	case cb1b11CondBoolEqLit:
		col := &batch.Columns[c.slot]
		if columnarRowIsNullOrMissing(col, r) || r >= len(col.Bools) {
			return -1, nil
		}
		eq := col.Bools[r] == c.boolVal
		if c.op == mkCmpNeq {
			eq = !eq
		}
		if eq {
			return 1, nil
		}
		return 0, nil
	case cb1b11CondIntTruthy:
		col := &batch.Columns[c.slot]
		if columnarRowIsNullOrMissing(col, r) || r >= len(col.Int64s) {
			return -1, nil
		}
		if col.Int64s[r] != 0 {
			return 1, nil
		}
		return 0, nil
	case cb1b11CondFloatCmpLit:
		col := &batch.Columns[c.slot]
		if columnarRowIsNullOrMissing(col, r) || r >= len(col.Float64s) {
			return -1, nil
		}
		cmp, ok := CompareValues(Float64Value(col.Float64s[r]), c.fltLit, NullSemanticsSQL)
		if !ok {
			return -1, nil
		}
		var match bool
		switch c.op {
		case mkCmpEq:
			match = cmp == 0
		case mkCmpNeq:
			match = cmp != 0
		case mkCmpLt:
			match = cmp < 0
		case mkCmpLte:
			match = cmp <= 0
		case mkCmpGt:
			match = cmp > 0
		case mkCmpGte:
			match = cmp >= 0
		}
		if match {
			return 1, nil
		}
		return 0, nil
	case cb1b11CondIntExprCmpLit:
		v, ok, err := w.evalIntRow(batch, c.intExprA, r, maxMem, usedMem, peakMem)
		if err != nil || !ok {
			return -1, err
		}
		if mkEvalIntCmp(v, c.intVal, c.op) {
			return 1, nil
		}
		return 0, nil
	case cb1b11CondIntExprCmpExpr:
		lv, lok, err := w.evalIntRow(batch, c.intExprA, r, maxMem, usedMem, peakMem)
		if err != nil {
			return -1, err
		}
		rv, rok, err := w.evalIntRow(batch, c.intExprB, r, maxMem, usedMem, peakMem)
		if err != nil || !lok || !rok {
			return -1, err
		}
		if mkEvalIntCmp(lv, rv, c.op) {
			return 1, nil
		}
		return 0, nil
	case cb1b11CondIntExprIn:
		v, ok, err := w.evalIntRow(batch, c.intExprA, r, maxMem, usedMem, peakMem)
		if err != nil || !ok {
			return -1, err
		}
		_, found := c.intSet[v]
		if found != c.negated {
			return 1, nil
		}
		return 0, nil
	case cb1b11CondStrCmpLit, cb1b11CondStrIn:
		col := &batch.Columns[c.slot]
		if columnarRowIsNullOrMissing(col, r) {
			return -1, nil
		}
		if isDictStringColumn(col, batch.Rows) {
			memo, err := w.getOrBuildDictPredMemo(batch, c, maxMem, usedMem, peakMem)
			if err != nil {
				return -1, err
			}
			code, ok := colDictCodeAt(col, r)
			if !ok || code < 0 || int(code) >= memo.dictLen {
				return -1, nil
			}
			res := memo.lut[code]
			if res == -2 {
				tb := cb1b11ApplyTrimBytes(dictColumnBytesAt(col, int(code)), c.trimSpec.mode, c.trimSpec.cutset, c.trimSpec.spaceOnly)
				return -1, cb1b11ScalarStringTooLongErr(len(tb))
			}
			return res, nil
		}
		b, ok := readColumnStringBytes(col, r)
		if !ok {
			return -1, nil
		}
		tb := cb1b11ApplyTrimBytes(b, c.trimSpec.mode, c.trimSpec.cutset, c.trimSpec.spaceOnly)
		if c.trimSpec.checkMaxLen && len(tb) > maxScalarStringBytes {
			return -1, cb1b11ScalarStringTooLongErr(len(tb))
		}
		var match bool
		if c.kind == cb1b11CondStrCmpLit {
			match = mkEvalBytesCmp(tb, "", false, c.strVal, c.op)
		} else {
			_, found := c.strSet[string(tb)]
			match = found != c.negated
		}
		if match {
			return 1, nil
		}
		return 0, nil
	}
	return -1, nil
}

// ============================================================================
// Virtual ProjectedColumnSlice Batch Materializer for MultiKey Fast Path
// ============================================================================

type cb1b11VColKind uint8

const (
	cb1b11VColTrimString cb1b11VColKind = iota + 1
	cb1b11VColIntExpr
	cb1b11VColCastFloat64
)

type cb1b11VColSpec struct {
	kind       cb1b11VColKind
	trimSpec   cb1b11TrimSpec
	intExpr    *cb1b11IntExpr
	filterCond *cb1b11CondNode // optional filter (for filtered COUNT(DISTINCT CASE WHEN ...))
	castSlot   int
	castMode   cb1b14AggCastMode
}

type cb1b11VColBuf struct {
	// For cb1b11VColTrimString:
	gen              uint64
	partID           uint64
	partIdx          int
	dictLen          int
	canCacheDict     bool
	hasOversizedDict bool
	dictArena        []byte
	dictOffsets      []uint32
	dictHashes       []uint64
	flatStrs         []string
	flatPayloadBytes int64

	// For cb1b11VColIntExpr, cb1b11VColCastFloat64, & filtered cb1b11VColTrimString:
	ints   []int64
	floats []float64
	valid  []bool

	accounted int64
}

type cb1b11VColWorkerState struct {
	eval      cb1b11EvalWorker
	cols      []collections.ProjectedColumnSlice
	bufs      []cb1b11VColBuf
	colsBytes int64
}

func (vs *cb1b11VColWorkerState) release(usedMem *atomic.Int64) {
	if vs == nil {
		return
	}
	vs.eval.release(usedMem)
	fullBufs := vs.bufs[:cap(vs.bufs)]
	for i := range fullBufs {
		if fullBufs[i].accounted > 0 && usedMem != nil {
			usedMem.Add(-fullBufs[i].accounted)
			fullBufs[i].accounted = 0
		}
		fullBufs[i] = cb1b11VColBuf{}
	}
	vs.bufs = nil
	if vs.colsBytes > 0 && usedMem != nil {
		usedMem.Add(-vs.colsBytes)
		vs.colsBytes = 0
	}
	vs.cols = nil
}

func (vs *cb1b11VColWorkerState) prepareBatch(
	batch *collections.ProjectedColumnBatch,
	numPhys int,
	specs []cb1b11VColSpec,
	useMatched bool,
	matched []int,
	maxMem int64,
	usedMem, peakMem *atomic.Int64,
) ([]collections.ProjectedColumnSlice, error) {
	totalCols := numPhys + len(specs)
	if cap(vs.cols) < totalCols || cap(vs.bufs) < len(specs) {
		needColsBytes := int64(max(cap(vs.cols), totalCols))*int64(unsafe.Sizeof(collections.ProjectedColumnSlice{})) +
			int64(max(cap(vs.bufs), len(specs)))*int64(unsafe.Sizeof(cb1b11VColBuf{}))
		delta := needColsBytes - vs.colsBytes
		if delta > 0 && usedMem != nil && !pairHashChargeMem(usedMem, peakMem, maxMem, delta) {
			return nil, ErrMemoryLimitExceeded
		}
		if cap(vs.cols) < totalCols {
			vs.cols = make([]collections.ProjectedColumnSlice, totalCols)
		} else {
			vs.cols = vs.cols[:totalCols]
		}
		if cap(vs.bufs) < len(specs) {
			grown := make([]cb1b11VColBuf, len(specs))
			copy(grown, vs.bufs[:cap(vs.bufs)])
			vs.bufs = grown
		} else {
			vs.bufs = vs.bufs[:len(specs)]
		}
		vs.colsBytes = needColsBytes
	} else {
		vs.cols = vs.cols[:totalCols]
		vs.bufs = vs.bufs[:len(specs)]
	}
	copy(vs.cols[:numPhys], batch.Columns[:numPhys])

	rows := batch.Rows
	for vi := range specs {
		sp := &specs[vi]
		vb := &vs.bufs[vi]
		dstSlot := numPhys + vi

		switch sp.kind {
		case cb1b11VColTrimString:
			srcCol := &batch.Columns[sp.trimSpec.slot]
			validSlice := srcCol.Valid
			missingSlice := srcCol.Missing
			if sp.filterCond != nil {
				if cap(vb.valid) < rows {
					newValidCap := max(rows, cap(vb.valid)*2)
					if usedMem != nil && !pairHashChargeMem(usedMem, peakMem, maxMem, int64(newValidCap)) {
						return nil, ErrMemoryLimitExceeded
					}
					oldValidCap := int64(cap(vb.valid))
					vb.valid = make([]bool, rows, newValidCap)
					actualValidCap := int64(cap(vb.valid))
					if usedMem != nil {
						usedMem.Add(actualValidCap - int64(newValidCap) - oldValidCap)
					}
					vb.accounted += actualValidCap - oldValidCap
				} else {
					vb.valid = vb.valid[:rows]
				}
				evalFilterRow := func(r int) error {
					tri, ferr := vs.eval.evalCondTriRow(batch, sp.filterCond, r, maxMem, usedMem, peakMem)
					if ferr != nil {
						return ferr
					}
					vb.valid[r] = tri == 1 && !columnarRowIsNullOrMissing(srcCol, r)
					return nil
				}
				if useMatched {
					for _, r := range matched {
						if err := evalFilterRow(r); err != nil {
							return nil, err
						}
					}
				} else {
					vis := batch.Visible
					for r := 0; r < rows; r++ {
						if vis != nil && !vis[r] {
							continue
						}
						if err := evalFilterRow(r); err != nil {
							return nil, err
						}
					}
				}
				validSlice = vb.valid[:rows]
				missingSlice = nil
			}
			if isDictStringColumn(srcCol, rows) {
				// Evaluate TRIM + XXH3 hash once per unique dictionary entry per part!
				dLen := dictColumnLen(srcCol)
				canCache := batch.Generation != 0 || batch.PartID != 0
				if !(vb.canCacheDict && canCache && vb.gen == batch.Generation && vb.partID == batch.PartID && vb.partIdx == batch.PartIdx && vb.dictLen == dLen) {
					var totalBytes uint64
					hasOversized := false
					for ci := 0; ci < dLen; ci++ {
						tb := cb1b11ApplyTrimBytes(dictColumnBytesAt(srcCol, ci), sp.trimSpec.mode, sp.trimSpec.cutset, sp.trimSpec.spaceOnly)
						if sp.trimSpec.checkMaxLen && len(tb) > maxScalarStringBytes {
							hasOversized = true
							continue
						}
						totalBytes += uint64(len(tb))
					}
					if totalBytes > math.MaxUint32 || totalBytes > uint64(math.MaxInt/2) {
						return nil, collections.ErrColumnQueryPlanUnsupported
					}
					totalArenaBytes := int(totalBytes)
					var reserveBytes int64
					needGrowArena := cap(vb.dictArena) < totalArenaBytes
					needGrowOff := cap(vb.dictOffsets) < dLen+1
					needGrowHash := cap(vb.dictHashes) < dLen
					if needGrowArena {
						reserveBytes += int64(max(totalArenaBytes, cap(vb.dictArena)*2))
					}
					if needGrowOff {
						reserveBytes += int64(max(dLen+1, cap(vb.dictOffsets)*2)) * 4
					}
					if needGrowHash {
						reserveBytes += int64(max(dLen, cap(vb.dictHashes)*2)) * 8
					}
					if reserveBytes > 0 && usedMem != nil && !pairHashChargeMem(usedMem, peakMem, maxMem, reserveBytes) {
						return nil, ErrMemoryLimitExceeded
					}
					oldDictBytes := int64(cap(vb.dictArena)) + int64(cap(vb.dictOffsets))*4 + int64(cap(vb.dictHashes))*8
					if needGrowArena {
						vb.dictArena = make([]byte, 0, max(totalArenaBytes, cap(vb.dictArena)*2))
					} else {
						vb.dictArena = vb.dictArena[:0]
					}
					if needGrowOff {
						vb.dictOffsets = make([]uint32, dLen+1, max(dLen+1, cap(vb.dictOffsets)*2))
					} else {
						vb.dictOffsets = vb.dictOffsets[:dLen+1]
					}
					if needGrowHash {
						vb.dictHashes = make([]uint64, dLen, max(dLen, cap(vb.dictHashes)*2))
					} else {
						vb.dictHashes = vb.dictHashes[:dLen]
					}
					newDictBytes := int64(cap(vb.dictArena)) + int64(cap(vb.dictOffsets))*4 + int64(cap(vb.dictHashes))*8
					if usedMem != nil && (reserveBytes > 0 || newDictBytes != oldDictBytes) {
						usedMem.Add(newDictBytes - oldDictBytes - reserveBytes)
					}
					vb.accounted += newDictBytes - oldDictBytes
					vb.dictOffsets[0] = 0
					for ci := 0; ci < dLen; ci++ {
						tb := cb1b11ApplyTrimBytes(dictColumnBytesAt(srcCol, ci), sp.trimSpec.mode, sp.trimSpec.cutset, sp.trimSpec.spaceOnly)
						if sp.trimSpec.checkMaxLen && len(tb) > maxScalarStringBytes {
							vb.dictOffsets[ci+1] = uint32(len(vb.dictArena))
							vb.dictHashes[ci] = radixEmptyStrHash
							continue
						}
						vb.dictArena = append(vb.dictArena, tb...)
						vb.dictOffsets[ci+1] = uint32(len(vb.dictArena))
						vb.dictHashes[ci] = radixHashStrBytes(tb)
					}
					vb.hasOversizedDict = hasOversized
					vb.canCacheDict = canCache
					vb.gen = batch.Generation
					vb.partID = batch.PartID
					vb.partIdx = batch.PartIdx
					vb.dictLen = dLen
				}
				if vb.hasOversizedDict {
					checkOversizedRow := func(r int) error {
						if validSlice != nil && !validSlice[r] {
							return nil
						}
						if columnarRowIsNullOrMissing(srcCol, r) {
							return nil
						}
						code, cok := colDictCodeAt(srcCol, r)
						if !cok || code < 0 || int(code) >= dLen {
							return nil
						}
						tb := cb1b11ApplyTrimBytes(dictColumnBytesAt(srcCol, int(code)), sp.trimSpec.mode, sp.trimSpec.cutset, sp.trimSpec.spaceOnly)
						if len(tb) > maxScalarStringBytes {
							return cb1b11ScalarStringTooLongErr(len(tb))
						}
						return nil
					}
					if useMatched {
						for _, r := range matched {
							if err := checkOversizedRow(r); err != nil {
								return nil, err
							}
						}
					} else {
						vis := batch.Visible
						for r := 0; r < rows; r++ {
							if vis != nil && !vis[r] {
								continue
							}
							if err := checkOversizedRow(r); err != nil {
								return nil, err
							}
						}
					}
				}
				vs.cols[dstSlot] = collections.ProjectedColumnSlice{
					Kind:         collections.ProjectedColumnString,
					Valid:        validSlice,
					Missing:      missingSlice,
					DictCodes:    srcCol.DictCodes,
					DictCodesU32: srcCol.DictCodesU32,
					DictArena:    vb.dictArena,
					DictOffsets:  vb.dictOffsets[:dLen+1],
					DictHashes:   vb.dictHashes[:dLen],
				}
			} else {
				// Flat non-dictionary string slice: release prior batch copied-payload
				// charge, clear skipped slots so stale payloads are never retained,
				// borrow zero-copy substrings when srcCol.Strings is populated, and
				// reserve payload bytes when copying from srcCol.Bytes.
				if vb.flatPayloadBytes > 0 {
					if usedMem != nil {
						usedMem.Add(-vb.flatPayloadBytes)
					}
					vb.accounted -= vb.flatPayloadBytes
					vb.flatPayloadBytes = 0
				}
				if cap(vb.flatStrs) < rows {
					newCap := max(rows, cap(vb.flatStrs)*2)
					reserveBytes := int64(newCap) * 16
					if usedMem != nil && !pairHashChargeMem(usedMem, peakMem, maxMem, reserveBytes) {
						return nil, ErrMemoryLimitExceeded
					}
					oldFlatBytes := int64(cap(vb.flatStrs)) * 16
					vb.flatStrs = make([]string, rows, newCap)
					newFlatBytes := int64(cap(vb.flatStrs)) * 16
					if usedMem != nil {
						usedMem.Add(newFlatBytes - oldFlatBytes - reserveBytes)
					}
					vb.accounted += newFlatBytes - oldFlatBytes
				} else {
					clear(vb.flatStrs)
					vb.flatStrs = vb.flatStrs[:rows]
				}
				trimFlatRow := func(r int) error {
					if validSlice != nil && !validSlice[r] {
						return nil
					}
					if columnarRowIsNullOrMissing(srcCol, r) {
						return nil
					}
					if r < len(srcCol.Strings) {
						ts := cb1b11ApplyTrimString(srcCol.Strings[r], sp.trimSpec.mode, sp.trimSpec.cutset, sp.trimSpec.spaceOnly)
						if sp.trimSpec.checkMaxLen && len(ts) > maxScalarStringBytes {
							return cb1b11ScalarStringTooLongErr(len(ts))
						}
						vb.flatStrs[r] = ts
						return nil
					}
					b, ok := readColumnStringBytes(srcCol, r)
					if !ok {
						return nil
					}
					tb := cb1b11ApplyTrimBytes(b, sp.trimSpec.mode, sp.trimSpec.cutset, sp.trimSpec.spaceOnly)
					if sp.trimSpec.checkMaxLen && len(tb) > maxScalarStringBytes {
						return cb1b11ScalarStringTooLongErr(len(tb))
					}
					if n := int64(len(tb)); n > 0 {
						if usedMem != nil && !pairHashChargeMem(usedMem, peakMem, maxMem, n) {
							return ErrMemoryLimitExceeded
						}
						vb.flatPayloadBytes += n
						vb.accounted += n
					}
					vb.flatStrs[r] = string(tb)
					return nil
				}
				if useMatched {
					for _, r := range matched {
						if err := trimFlatRow(r); err != nil {
							return nil, err
						}
					}
				} else {
					vis := batch.Visible
					for r := 0; r < rows; r++ {
						if vis != nil && !vis[r] {
							continue
						}
						if err := trimFlatRow(r); err != nil {
							return nil, err
						}
					}
				}
				vs.cols[dstSlot] = collections.ProjectedColumnSlice{
					Kind:    collections.ProjectedColumnString,
					Valid:   validSlice,
					Missing: missingSlice,
					Strings: vb.flatStrs[:rows],
				}
			}

		case cb1b11VColIntExpr:
			if cap(vb.ints) < rows || cap(vb.valid) < rows {
				newCap := max(rows, max(cap(vb.ints)*2, cap(vb.valid)*2))
				reserveBytes := int64(newCap) * 9
				if usedMem != nil && !pairHashChargeMem(usedMem, peakMem, maxMem, reserveBytes) {
					return nil, ErrMemoryLimitExceeded
				}
				oldIntValidBytes := int64(cap(vb.ints))*8 + int64(cap(vb.valid))
				vb.ints = make([]int64, rows, newCap)
				vb.valid = make([]bool, rows, newCap)
				actual := int64(cap(vb.ints))*8 + int64(cap(vb.valid))
				if usedMem != nil {
					usedMem.Add(actual - reserveBytes - oldIntValidBytes)
				}
				vb.accounted += actual - oldIntValidBytes
			} else {
				vb.ints = vb.ints[:rows]
				vb.valid = vb.valid[:rows]
			}
			evalOne := func(r int) error {
				if sp.filterCond != nil {
					tri, err := vs.eval.evalCondTriRow(batch, sp.filterCond, r, maxMem, usedMem, peakMem)
					if err != nil {
						return err
					}
					if tri != 1 {
						vb.valid[r] = false
						return nil
					}
				}
				v, ok, err := vs.eval.evalIntRow(batch, sp.intExpr, r, maxMem, usedMem, peakMem)
				if err != nil {
					return err
				}
				vb.ints[r] = v
				vb.valid[r] = ok
				return nil
			}
			if useMatched {
				for _, r := range matched {
					if err := evalOne(r); err != nil {
						return nil, err
					}
				}
			} else {
				vis := batch.Visible
				for r := 0; r < rows; r++ {
					if vis != nil && !vis[r] {
						continue
					}
					if err := evalOne(r); err != nil {
						return nil, err
					}
				}
			}
			vs.cols[dstSlot] = collections.ProjectedColumnSlice{
				Kind:   collections.ProjectedColumnInt64,
				Valid:  vb.valid[:rows],
				Int64s: vb.ints[:rows],
			}

		case cb1b11VColCastFloat64:
			srcCol := &batch.Columns[sp.castSlot]
			if cap(vb.floats) < rows {
				newCap := max(rows, cap(vb.floats)*2)
				reserveBytes := int64(newCap) * 8
				if usedMem != nil && !pairHashChargeMem(usedMem, peakMem, maxMem, reserveBytes) {
					return nil, ErrMemoryLimitExceeded
				}
				oldFloatBytes := int64(cap(vb.floats)) * 8
				vb.floats = make([]float64, rows, newCap)
				actual := int64(cap(vb.floats)) * 8
				if usedMem != nil {
					usedMem.Add(actual - reserveBytes - oldFloatBytes)
				}
				vb.accounted += actual - oldFloatBytes
			} else {
				vb.floats = vb.floats[:rows]
			}
			ints := srcCol.Int64s
			toF32 := sp.castMode == cb1b14AggCastIntToFloat32
			convRow := func(r int) {
				if columnarRowIsNullOrMissing(srcCol, r) || r >= len(ints) {
					return
				}
				if toF32 {
					vb.floats[r] = float64(float32(ints[r]))
				} else {
					vb.floats[r] = float64(ints[r])
				}
			}
			if useMatched {
				for _, r := range matched {
					convRow(r)
				}
			} else {
				vis := batch.Visible
				for r := 0; r < rows; r++ {
					if vis != nil && !vis[r] {
						continue
					}
					convRow(r)
				}
			}
			vs.cols[dstSlot] = collections.ProjectedColumnSlice{
				Kind:     collections.ProjectedColumnFloat64,
				Valid:    srcCol.Valid,
				Missing:  srcCol.Missing,
				Float64s: vb.floats[:rows],
			}
		}
	}
	return vs.cols, nil
}

// ============================================================================
// T3: Budgeted Wide-64-Bit Distinct Set for Multi/Filtered COUNT(DISTINCT)
// ============================================================================

type roaringWideU64Set struct {
	tags      []uint8
	slots     []uint64
	count     int
	limit     int
	accounted int64
}

func (s *roaringWideU64Set) approxBytes() int64 {
	if s == nil {
		return 0
	}
	return int64(len(s.tags)) + int64(len(s.slots))*8 + int64(unsafe.Sizeof(roaringWideU64Set{}))
}

func newRoaringWideU64SetCharged(initCap int, usedMem, peakMem *atomic.Int64, maxMem int64) (*roaringWideU64Set, error) {
	c := 16
	for c < initCap {
		c <<= 1
	}
	need := int64(c)*9 + int64(unsafe.Sizeof(roaringWideU64Set{}))
	if !pairHashChargeMem(usedMem, peakMem, maxMem, need) {
		return nil, ErrMemoryLimitExceeded
	}
	return &roaringWideU64Set{
		tags:      make([]uint8, c),
		slots:     make([]uint64, c),
		limit:     (c * 7) / 10,
		accounted: need,
	}, nil
}

func (s *roaringWideU64Set) release(usedMem *atomic.Int64) {
	if s == nil {
		return
	}
	if s.accounted > 0 && usedMem != nil {
		usedMem.Add(-s.accounted)
		s.accounted = 0
	}
	s.tags = nil
	s.slots = nil
	s.count = 0
}

func (s *roaringWideU64Set) insertCharged(u uint64, usedMem, peakMem *atomic.Int64, maxMem int64) error {
	h := fmix64(u)
	tag := uint8(h>>56) | 1
	mask := uint64(len(s.tags) - 1)
	pos := h & mask
	for {
		tg := s.tags[pos]
		if tg == 0 {
			break
		}
		if tg == tag && s.slots[pos] == u {
			return nil
		}
		pos = (pos + 1) & mask
	}
	if s.count >= s.limit {
		oldCapBytes := int64(len(s.tags)) * 9
		newCap := len(s.tags) * 2
		newCapBytes := int64(newCap) * 9
		// Reserve full replacement backing arrays while old s.tags and s.slots
		// remain live during rehashing, then refund oldCapBytes after replacement.
		if !pairHashChargeMem(usedMem, peakMem, maxMem, newCapBytes) {
			return ErrMemoryLimitExceeded
		}
		newTags := make([]uint8, newCap)
		newSlots := make([]uint64, newCap)
		newMask := uint64(newCap - 1)
		for i, ot := range s.tags {
			if ot == 0 {
				continue
			}
			v := s.slots[i]
			vh := fmix64(v)
			vtag := uint8(vh>>56) | 1
			p := vh & newMask
			for newTags[p] != 0 {
				p = (p + 1) & newMask
			}
			newTags[p] = vtag
			newSlots[p] = v
		}
		s.tags = newTags
		s.slots = newSlots
		if usedMem != nil && oldCapBytes > 0 {
			usedMem.Add(-oldCapBytes)
		}
		s.limit = (newCap * 7) / 10
		s.accounted = newCapBytes + int64(unsafe.Sizeof(roaringWideU64Set{}))
		mask = newMask
		pos = h & mask
		for s.tags[pos] != 0 {
			pos = (pos + 1) & mask
		}
	}
	s.tags[pos] = tag
	s.slots[pos] = u
	s.count++
	return nil
}

func dedupSortedU64InPlace(vals []uint64) []uint64 {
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

// ============================================================================
// T2 & T4: Parallel Columnar Global Fast Aggregates (len(cp.groupKeys) == 0)
// ============================================================================

type cb1b11GlobalAggSpec struct {
	op      AggOp
	intExpr *cb1b11IntExpr
}

// tryExecColumnarGlobalFastAggs executes 0-key global scalar aggregate queries
// containing conditional SUM/AVG/MIN/MAX/COUNT(CASE WHEN ...) or dict-level
// CHAR_LENGTH(TRIM(col)) / CAST(EXTRACT(...)) without row-tuple materialization.
func (cp *CompiledPlan) tryExecColumnarGlobalFastAggs(
	ctx context.Context,
	workers int,
	maxMem int64,
	maxScan int64,
	scanCountOut *atomic.Int64,
	stats *ExecutionStats,
) ([]Row, bool, error) {
	if cb1b11ForceDisable.Load() || len(cp.groupKeys) != 0 || len(cp.groupAggs) == 0 || cp.opts.NullSemantics != NullSemanticsSQL || cp.col == nil || len(cp.columnarFields) == 0 {
		return nil, false, nil
	}
	sc, ok := newCB1B11SchemaCtx(cp)
	if !ok {
		return nil, false, nil
	}

	var fastFilter []columnarFastPred
	var residualExprs []*CompiledExpr
	var residualConds []*cb1b11CondNode
	var zonePreds []collections.ColumnZonePredicate
	var dictReqs map[string]collections.ProjectedDictRequirement
	if cp.filterExpr != nil {
		var hasFallible bool
		var fok bool
		fastFilter, residualExprs, residualConds, hasFallible, fok = sc.splitSchemaValidatedFilter(cp.filterExpr)
		if !fok {
			return nil, false, nil
		}
		zonePreds = sc.extractValidatedZonePreds(cp, hasFallible)
		dictReqs = cp.computeGroupByDictRequirements(fastFilter, residualExprs, false)
		zonePreds, dictReqs = stripLightDictZonePreds(zonePreds, dictReqs, maxScan)
		bindColumnarFastPredsToZone(fastFilter, cp.columnarFields, zonePreds)
	}
	// Yield 0-key queries already handled by dictEvalKeyGlobal (e.g. untrimmed
	// SUM(LENGTH(col))) so DLEN v1 ProjectedDictLengthsOnly avoids dictionary I/O.
	if len(residualExprs) == 0 {
		if _, hasDictEval := cp.compileColumnarDictEvalPlan(); hasDictEval {
			return nil, false, nil
		}
	}

	specs := make([]cb1b11GlobalAggSpec, len(cp.groupAggs))
	needsCB1B11 := len(residualConds) > 0
	for i, a := range cp.groupAggs {
		switch a.op {
		case AggCountStar:
			specs[i] = cb1b11GlobalAggSpec{op: AggCountStar}
		case AggCount, AggSum, AggAvg, AggMin, AggMax:
			ie, iok := sc.compileIntExpr(a.expr, 0)
			if !iok {
				return nil, false, nil
			}
			if ie.kind != cb1b11IntCol {
				needsCB1B11 = true
			}
			specs[i] = cb1b11GlobalAggSpec{op: a.op, intExpr: ie}
		default:
			return nil, false, nil
		}
	}
	if !needsCB1B11 {
		return nil, false, nil
	}

	if workers < 1 {
		workers = 1
	}
	var (
		localScanCount atomic.Int64
		usedMem        atomic.Int64
		peakMem        atomic.Int64
	)
	scanCount := scanCountOut
	if scanCount == nil {
		scanCount = &localScanCount
	}

	var filterOnlyCols []bool
	if len(fastFilter) > 0 && len(zonePreds) > 0 {
		nonFilterSlots := make(map[int]bool, len(cp.columnarFields))
		for _, re := range residualExprs {
			collectCompiledExprSlots(re, nonFilterSlots)
		}
		for _, pp := range cp.preProject {
			collectCompiledExprSlots(pp.expr, nonFilterSlots)
		}
		for _, a := range cp.groupAggs {
			collectCompiledExprSlots(a.expr, nonFilterSlots)
		}
		filterOnlyCols = computeColumnarFilterOnlyColumns(
			cp.col.MetaView(),
			cp.projectedFields,
			cp.columnarFields,
			fastFilter,
			zonePreds,
			NullSemanticsSQL,
			nonFilterSlots,
		)
	}

	var preFilter *columnarPreFilterSpec
	if len(fastFilter) > 0 {
		preFilter = buildColumnarPreFilterSpec(cp.columnarFields, cp.filterExpr, fastFilter, NullSemanticsSQL, workers, false)
		preFilter.setMemoryBudget(&usedMem, maxMem)
		preFilter.setCollectSurvivors(true)
		defer preFilter.release()
	}

	type globalWorker struct {
		eval      cb1b11EvalWorker
		aggs      []fastIntAggAccum
		aggsBytes int64
		hasRows   bool
		partLUTs  columnarPartLUTCache
		mu        sync.Mutex
	}
	const (
		globalWorkerApproxBytes = int64(256)
		fastIntAggAccumBytes    = int64(32)
	)
	if maxMem > 0 && workers > 1 {
		for workers > 1 && int64(workers)*(globalWorkerApproxBytes+int64(len(specs))*fastIntAggAccumBytes) > maxMem/4 {
			workers >>= 1
		}
	}
	wStatesBytes := int64(workers) * globalWorkerApproxBytes
	if !pairHashChargeMem(&usedMem, &peakMem, maxMem, wStatesBytes) {
		return nil, true, ErrMemoryLimitExceeded
	}
	wStates := make([]globalWorker, workers)
	for i := range wStates {
		wStates[i].partLUTs.setMemoryBudget(&usedMem, maxMem)
	}
	defer func() {
		for i := range wStates {
			wStates[i].eval.release(&usedMem)
			wStates[i].partLUTs.release()
			if wStates[i].aggsBytes > 0 {
				usedMem.Add(-wStates[i].aggsBytes)
				wStates[i].aggsBytes = 0
			}
			wStates[i].aggs = nil
		}
		if wStatesBytes > 0 {
			usedMem.Add(-wStatesBytes)
		}
	}()

	scanOpts := collections.ColumnarBatchScanOptions{
		EnforceRLS:                    true,
		Workers:                       workers,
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
		scanOpts.PreFilterGranule = preFilter.makePreFilterGranuleFn(ctx, scanCount, maxScan, nil)
	}

	scanStats, err := cp.col.ScanProjectedColumnsParallel(ctx, cp.columnarFields, scanOpts, func(workerID int, batch *collections.ProjectedColumnBatch) error {
		if workerID < 0 || workerID >= workers {
			return collections.ErrColumnQueryPlanUnsupported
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
		ws := &wStates[workerID]
		if ws.aggs == nil {
			needAggBytes := int64(len(specs)) * fastIntAggAccumBytes
			if !pairHashChargeMem(&usedMem, &peakMem, maxMem, needAggBytes) {
				return ErrMemoryLimitExceeded
			}
			ws.aggs = make([]fastIntAggAccum, len(specs))
			ws.aggsBytes = needAggBytes
		}
		var matched []int
		useMatched := false
		if len(fastFilter) > 0 && !allColumnarFastPredsAlwaysTrue(batch, fastFilter, NullSemanticsSQL) {
			if preMatched, ok := preFilter.consumePreFilteredRows(workerID, batch); ok {
				matched = preMatched
				useMatched = true
			} else {
				luts, order, allTrue, impossible, valid := ws.partLUTs.evalActiveLUTs(batch, fastFilter, NullSemanticsSQL)
				if berr := ws.partLUTs.takeBudgetErr(); berr != nil {
					return berr
				}
				if !valid {
					return collections.ErrColumnQueryPlanUnsupported
				}
				if impossible {
					return nil
				}
				if !allTrue {
					selBuf, serr := ws.eval.ensureSelRows(batch.Rows, maxMem, &usedMem, &peakMem)
					if serr != nil {
						return serr
					}
					matched = evalColumnarDictFilterMaskWithLUTs(batch, fastFilter, luts, order, selBuf)
					useMatched = true
				}
			}
			if useMatched && len(matched) == 0 {
				return nil
			}
		}

		procRow := func(r int) error {
			for _, rc := range residualConds {
				tri, cerr := ws.eval.evalCondTriRow(batch, rc, r, maxMem, &usedMem, &peakMem)
				if cerr != nil {
					return cerr
				}
				if tri != 1 {
					return nil
				}
			}
			ws.hasRows = true
			for ai, sp := range specs {
				acc := &ws.aggs[ai]
				if sp.op == AggCountStar {
					acc.count++
					continue
				}
				v, ok, ierr := ws.eval.evalIntRow(batch, sp.intExpr, r, maxMem, &usedMem, &peakMem)
				if ierr != nil {
					return ierr
				}
				if !ok {
					continue
				}
				switch sp.op {
				case AggCount:
					acc.count++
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
			}
			return nil
		}

		if useMatched {
			for i, r := range matched {
				if i&1023 == 1023 {
					if cerr := ctx.Err(); cerr != nil {
						return cerr
					}
				}
				if err := procRow(r); err != nil {
					return err
				}
			}
		} else {
			vis := batch.Visible
			for r := 0; r < batch.Rows; r++ {
				if vis != nil && !vis[r] {
					continue
				}
				if r&1023 == 1023 {
					if cerr := ctx.Err(); cerr != nil {
						return cerr
					}
				}
				if err := procRow(r); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err != nil {
		return nil, true, err
	}

	merged := make([]fastIntAggAccum, len(specs))
	for wi := range wStates {
		if !wStates[wi].hasRows {
			continue
		}
		for ai, sp := range specs {
			src := &wStates[wi].aggs[ai]
			if sp.op == AggCountStar || sp.op == AggCount {
				merged[ai].count += src.count
			} else if src.count > 0 {
				merged[ai].mergeInt(src, sp.op)
			}
		}
	}

	// SQL global aggregate without GROUP BY ALWAYS emits 1 row (even on 0 matching rows).
	tup := make([]Value, len(specs))
	for ai, sp := range specs {
		acc := &merged[ai]
		switch sp.op {
		case AggCountStar, AggCount:
			tup[ai] = Int64Value(acc.count)
		case AggSum:
			if acc.count == 0 {
				tup[ai] = NullValue()
			} else {
				tAcc := typedAggAccum{count: acc.count, sumLo: acc.sumLo, sumHi: acc.sumHi}
				tup[ai] = finalizeTypedAggValue(&tAcc, AggSum, sibKindInt64, nil, NullSemanticsSQL, cp.opts.ExactIntSumString, false)
			}
		case AggAvg:
			if acc.count == 0 {
				tup[ai] = NullValue()
			} else {
				tAcc := typedAggAccum{count: acc.count, sumLo: acc.sumLo, sumHi: acc.sumHi}
				tup[ai] = finalizeTypedAggValue(&tAcc, AggAvg, sibKindInt64, nil, NullSemanticsSQL, cp.opts.ExactIntSumString, false)
			}
		case AggMin, AggMax:
			if acc.count == 0 {
				tup[ai] = NullValue()
			} else {
				tup[ai] = Int64Value(acc.ext)
			}
		}
	}

	cb1b11GlobalFastAggExecHits.Add(1)
	if stats != nil {
		stats.RowsExamined = scanCount.Load()
		stats.PrimaryDocsRead = 0
		stats.FullDocsMaterialized = 0
		recordColumnarScanStats(stats, scanStats)
		notifyColumnarPreFilterStatsHook(scanStats)
		stats.GroupsCreated = 1
		if peak := peakMem.Load(); peak > stats.MemoryBytesUsed {
			stats.MemoryBytesUsed = peak
		}
	}
	rows, ferr := cp.finalizeGroupedTuples(ctx, [][]Value{tup}, stats)
	return rows, true, ferr
}
