package query

import (
	"math/bits"

	"treedb.dev/collections"
)

type columnarFastPredKind uint8

const (
	colPredIntEq columnarFastPredKind = iota + 1
	colPredIntNeq
	colPredIntLt
	colPredIntLte
	colPredIntGt
	colPredIntGte
	colPredIntIn
	colPredDictLike
	colPredDictMultiLike
	colPredDictEq
	colPredDictNeq
	colPredDictLt
	colPredDictLte
	colPredDictGt
	colPredDictGte
	colPredDictIn
	colPredIsNull
	colPredIsNotNull
)

// columnarFastPred is a compiled single-column predicate that can execute
// directly on a ProjectedColumnBatch (compressed-domain int64 / dictionary-LUT)
// before materializing row tuples or calling EvalBool.
type columnarFastPred struct {
	slotIdx          int
	zonePredIdx      int // 0=unbound, >0 => ZonePredicates[zonePredIdx-1], <0 => no matching zone pred
	kind             columnarFastPredKind
	intVal           int64
	intSet           map[int64]struct{}
	strVal           []byte
	strSet           map[string]struct{}
	likeFast         likeFastKind
	likeNeedle       []byte
	likePattern      []byte
	prefilterLiteral []byte
	ac               *ahoCorasickMatcher
	acNeedles        [][]byte
	caseInsensitive  bool
	negated          bool
}

func isNullPredKind(k columnarFastPredKind) bool {
	return k == colPredIsNull || k == colPredIsNotNull
}

// columnarColumnHasNoNulls reports whether col is guaranteed to contain zero
// NULL/Missing values across [0, n) without consulting per-row bitmaps or
// dictionary code bounds.
func columnarColumnHasNoNulls(col *collections.ProjectedColumnSlice, n int) bool {
	if col.Valid != nil || col.Missing != nil {
		return false
	}
	switch col.Kind {
	case collections.ProjectedColumnInt64:
		return len(col.Int64s) >= n
	case collections.ProjectedColumnFloat64:
		return len(col.Float64s) >= n
	case collections.ProjectedColumnBool:
		return len(col.Bools) >= n
	case collections.ProjectedColumnBytes:
		return len(col.Bytes) >= n
	case collections.ProjectedColumnString:
		if col.DictBytes == nil && len(col.DictOffsets) <= 1 && col.Dict == nil {
			return len(col.Strings) >= n
		}
		return false
	default:
		return false
	}
}

// columnarColumnNeedsFullNullCheck reports whether determining NULL/Missing for
// a row in col must check dictionary code bounds or backing-slice lengths in
// addition to Valid/Missing bitmaps (matching fillTupleFromColumnBatch).
func columnarColumnNeedsFullNullCheck(col *collections.ProjectedColumnSlice, n int) bool {
	switch col.Kind {
	case collections.ProjectedColumnInt64:
		return len(col.Int64s) < n
	case collections.ProjectedColumnFloat64:
		return len(col.Float64s) < n
	case collections.ProjectedColumnBool:
		return len(col.Bools) < n
	case collections.ProjectedColumnBytes:
		return len(col.Bytes) < n
	case collections.ProjectedColumnString:
		if col.DictBytes != nil || len(col.DictOffsets) > 1 || col.Dict != nil {
			return true
		}
		return len(col.Strings) < n
	default:
		return true
	}
}

// columnarRowIsNullOrMissingFull reports whether row r of col materializes to
// KindNull or KindMissing in fillTupleFromColumnBatch.
func columnarRowIsNullOrMissingFull(col *collections.ProjectedColumnSlice, r int) bool {
	if (col.Missing != nil && col.Missing[r]) || (col.Valid != nil && !col.Valid[r]) {
		return true
	}
	switch col.Kind {
	case collections.ProjectedColumnInt64:
		return r >= len(col.Int64s)
	case collections.ProjectedColumnFloat64:
		return r >= len(col.Float64s)
	case collections.ProjectedColumnBool:
		return r >= len(col.Bools)
	case collections.ProjectedColumnBytes:
		return r >= len(col.Bytes)
	case collections.ProjectedColumnString:
		if col.DictBytes != nil {
			code, ok := colDictCodeAt(col, r)
			return !ok || code < 0 || int(code) >= len(col.DictBytes)
		}
		if len(col.DictOffsets) > 1 {
			code, ok := colDictCodeAt(col, r)
			return !ok || code < 0 || int(code)+1 >= len(col.DictOffsets)
		}
		if col.Dict != nil {
			code, ok := colDictCodeAt(col, r)
			return !ok || code < 0 || int(code) >= len(col.Dict)
		}
		return r >= len(col.Strings)
	default:
		return true
	}
}

func columnarNullPredRowMatches(col *collections.ProjectedColumnSlice, r int, isNotNull bool, fullCheck bool) bool {
	var isNull bool
	if fullCheck {
		isNull = columnarRowIsNullOrMissingFull(col, r)
	} else {
		isNull = columnarRowIsNullOrMissing(col, r)
	}
	if isNotNull {
		return !isNull
	}
	return isNull
}

// evalResidualExprs evaluates a slice of residual AND-conjunct expressions on a
// materialized row tuple, returning true iff every conjunct evaluates truthy.
func evalResidualExprs(residual []*CompiledExpr, tuple []Value, meta RowMeta, arena *ByteArena, semantics NullSemantics) (bool, error) {
	for _, re := range residual {
		ok, err := re.EvalBool(tuple, meta, arena, semantics)
		if err != nil {
			return false, err
		}
		if !ok {
			return false, nil
		}
	}
	return true, nil
}

// compileColumnarFastFilterSplit extracts every top-level AND conjunct that
// compiles into a columnarFastPred and returns any remaining conjuncts as
// residual EvalBool expressions.
func compileColumnarFastFilterSplit(ce *CompiledExpr) (pushed []columnarFastPred, residual []*CompiledExpr) {
	if ce == nil {
		return nil, nil
	}
	var walk func(e *CompiledExpr)
	walk = func(e *CompiledExpr) {
		if e == nil {
			return
		}
		if e.kind == ExprBinary && e.binOp == OpAnd {
			walk(e.left)
			walk(e.right)
			return
		}
		if pred, ok := compileColumnarFastPredConjunct(e); ok {
			pushed = append(pushed, pred)
			return
		}
		residual = append(residual, e)
	}
	walk(ce)
	return pushed, residual
}

func compileColumnarFastPredConjunct(e *CompiledExpr) (columnarFastPred, bool) {
	if e == nil {
		return columnarFastPred{}, false
	}
	if e.kind == ExprUnary && (e.unOp == OpIsNull || e.unOp == OpIsNotNull) &&
		e.child != nil && e.child.kind == ExprFieldRef && e.child.slotIdx >= 0 && len(e.child.subPath) == 0 {
		k := colPredIsNull
		if e.unOp == OpIsNotNull {
			k = colPredIsNotNull
		}
		return columnarFastPred{
			slotIdx: e.child.slotIdx,
			kind:    k,
		}, true
	}
	if e.kind == ExprInList && !e.inHasNull && !e.matchArrayElem && len(e.inList) > 0 && e.child != nil && e.child.kind == ExprFieldRef && e.child.slotIdx >= 0 && len(e.child.subPath) == 0 {
		allInt := true
		allStr := true
		for _, v := range e.inList {
			if v.Kind != KindInt64 {
				allInt = false
			}
			if v.Kind != KindString {
				allStr = false
			}
		}
		if allInt {
			set := make(map[int64]struct{}, len(e.inList))
			for _, v := range e.inList {
				set[v.I64] = struct{}{}
			}
			return columnarFastPred{
				slotIdx: e.child.slotIdx,
				kind:    colPredIntIn,
				intSet:  set,
				negated: e.negated,
			}, true
		}
		if allStr {
			set := make(map[string]struct{}, len(e.inList))
			for _, v := range e.inList {
				set[v.AsString()] = struct{}{}
			}
			return columnarFastPred{
				slotIdx: e.child.slotIdx,
				kind:    colPredDictIn,
				strSet:  set,
				negated: e.negated,
			}, true
		}
	}
	if e.kind == ExprBinary && e.binOp == OpOr {
		if slot, needles, ok := extractOrContainsLike(e); ok {
			var ac *ahoCorasickMatcher
			if len(needles) >= ahoCorasickNeedleThreshold {
				ac = compileAhoCorasick(needles)
			}
			return columnarFastPred{
				slotIdx:   slot,
				kind:      colPredDictMultiLike,
				ac:        ac,
				acNeedles: needles,
			}, true
		}
	}
	if e.kind == ExprLike && e.child != nil && e.child.kind == ExprFieldRef && e.child.slotIdx >= 0 && len(e.child.subPath) == 0 {
		pred := columnarFastPred{
			slotIdx:         e.child.slotIdx,
			kind:            colPredDictLike,
			likeFast:        e.likeFast,
			likeNeedle:      e.likeNeedle,
			likePattern:     e.patternBytes,
			caseInsensitive: e.caseInsensitive,
			negated:         e.negated,
		}
		if !pred.caseInsensitive && pred.likeFast == likeFastGeneral {
			if lit := extractLongestLikeLiteral(pred.likePattern); len(lit) >= 2 {
				pred.prefilterLiteral = lit
			}
		}
		return pred, true
	}
	if e.kind == ExprBinary && e.left != nil && e.right != nil {
		var slot int
		var lit Value
		var op BinaryOp
		if e.left.kind == ExprFieldRef && e.left.slotIdx >= 0 && len(e.left.subPath) == 0 && e.right.kind == ExprLiteral {
			slot = e.left.slotIdx
			lit = e.right.lit
			op = e.binOp
		} else if e.right.kind == ExprFieldRef && e.right.slotIdx >= 0 && len(e.right.subPath) == 0 && e.left.kind == ExprLiteral {
			slot = e.right.slotIdx
			lit = e.left.lit
			op = flipZoneBinOp(e.binOp)
		} else {
			return columnarFastPred{}, false
		}
		if lit.Kind == KindInt64 {
			var k columnarFastPredKind
			switch op {
			case OpEq:
				k = colPredIntEq
			case OpNeq:
				k = colPredIntNeq
			case OpLt:
				k = colPredIntLt
			case OpLte:
				k = colPredIntLte
			case OpGt:
				k = colPredIntGt
			case OpGte:
				k = colPredIntGte
			default:
				return columnarFastPred{}, false
			}
			return columnarFastPred{
				slotIdx: slot,
				kind:    k,
				intVal:  lit.I64,
			}, true
		}
		if lit.Kind == KindString {
			var k columnarFastPredKind
			switch op {
			case OpEq:
				k = colPredDictEq
			case OpNeq:
				k = colPredDictNeq
			case OpLt:
				k = colPredDictLt
			case OpLte:
				k = colPredDictLte
			case OpGt:
				k = colPredDictGt
			case OpGte:
				k = colPredDictGte
			default:
				return columnarFastPred{}, false
			}
			return columnarFastPred{
				slotIdx: slot,
				kind:    k,
				strVal:  lit.Bytes,
			}, true
		}
	}
	return columnarFastPred{}, false
}

// compileColumnarFastFilter compiles an AND-conjunction of simple int64
// comparisons, dictionary-string LIKE/EQ/NEQ predicates, and single-column
// IS NULL / IS NOT NULL predicates into a flat slice of columnarFastPreds.
// Returns (preds, true) only when the entire filter is covered (zero residual);
// otherwise returns (nil, false) to use EvalBool.
func compileColumnarFastFilter(ce *CompiledExpr) ([]columnarFastPred, bool) {
	if ce == nil {
		return nil, false
	}
	pushed, residual := compileColumnarFastFilterSplit(ce)
	if len(residual) != 0 || len(pushed) == 0 {
		return nil, false
	}
	return pushed, true
}

func compiledExprHasDictRangePred(ce *CompiledExpr) bool {
	if ce == nil {
		return false
	}
	if ce.kind == ExprBinary {
		if ce.binOp == OpAnd {
			return compiledExprHasDictRangePred(ce.left) || compiledExprHasDictRangePred(ce.right)
		}
		switch ce.binOp {
		case OpLt, OpLte, OpGt, OpGte:
			if ce.left != nil && ce.right != nil {
				if (ce.left.kind == ExprFieldRef && ce.right.kind == ExprLiteral && ce.right.lit.Kind == KindString) ||
					(ce.right.kind == ExprFieldRef && ce.left.kind == ExprLiteral && ce.left.lit.Kind == KindString) {
					return true
				}
			}
		}
	}
	return false
}

func normalizeZonePredOp(op collections.ColumnZoneOp, neg bool) (collections.ColumnZoneOp, bool) {
	if !neg {
		return op, false
	}
	switch op {
	case collections.ColumnZoneOpEq:
		return collections.ColumnZoneOpNeq, false
	case collections.ColumnZoneOpNeq:
		return collections.ColumnZoneOpEq, false
	case collections.ColumnZoneOpLt:
		return collections.ColumnZoneOpGte, false
	case collections.ColumnZoneOpLte:
		return collections.ColumnZoneOpGt, false
	case collections.ColumnZoneOpGt:
		return collections.ColumnZoneOpLte, false
	case collections.ColumnZoneOpGte:
		return collections.ColumnZoneOpLt, false
	default:
		return op, true
	}
}

// fastPredMatchesZonePred reports whether an always-true proof on zp implies
// fast predicate p on column colName is guaranteed TRUE for every row.
func fastPredMatchesZonePred(p *columnarFastPred, colName string, zp *collections.ColumnZonePredicate) bool {
	if p == nil || zp == nil || colName == "" || zp.Column != colName {
		return false
	}
	op, neg := normalizeZonePredOp(zp.Op, zp.Negated)
	switch p.kind {
	case colPredIntEq:
		return !zp.IsString && !neg && op == collections.ColumnZoneOpEq && zp.IntVal == p.intVal
	case colPredIntNeq:
		return !zp.IsString && !neg && op == collections.ColumnZoneOpNeq && zp.IntVal == p.intVal
	case colPredIntLt:
		return !zp.IsString && !neg && op == collections.ColumnZoneOpLt && zp.IntVal == p.intVal
	case colPredIntLte:
		return !zp.IsString && !neg && op == collections.ColumnZoneOpLte && zp.IntVal == p.intVal
	case colPredIntGt:
		return !zp.IsString && !neg && op == collections.ColumnZoneOpGt && zp.IntVal == p.intVal
	case colPredIntGte:
		return !zp.IsString && !neg && op == collections.ColumnZoneOpGte && zp.IntVal == p.intVal
	case colPredIntIn:
		if zp.IsString || op != collections.ColumnZoneOpIn || neg != p.negated {
			return false
		}
		if !p.negated {
			if len(zp.IntSet) == 0 || len(zp.IntSet) > len(p.intSet) {
				return false
			}
			for _, v := range zp.IntSet {
				if _, ok := p.intSet[v]; !ok {
					return false
				}
			}
			return true
		}
		if len(p.intSet) > len(zp.IntSet) {
			return false
		}
		for v := range p.intSet {
			found := false
			for _, zv := range zp.IntSet {
				if zv == v {
					found = true
					break
				}
			}
			if !found {
				return false
			}
		}
		return true
	case colPredDictEq:
		return zp.IsString && !neg && op == collections.ColumnZoneOpEq && zp.StrVal == string(p.strVal)
	case colPredDictNeq:
		return zp.IsString && !neg && op == collections.ColumnZoneOpNeq && zp.StrVal == string(p.strVal)
	case colPredDictLt:
		return zp.IsString && !neg && op == collections.ColumnZoneOpLt && zp.StrVal == string(p.strVal)
	case colPredDictLte:
		return zp.IsString && !neg && op == collections.ColumnZoneOpLte && zp.StrVal == string(p.strVal)
	case colPredDictGt:
		return zp.IsString && !neg && op == collections.ColumnZoneOpGt && zp.StrVal == string(p.strVal)
	case colPredDictGte:
		return zp.IsString && !neg && op == collections.ColumnZoneOpGte && zp.StrVal == string(p.strVal)
	case colPredDictIn:
		if !zp.IsString || op != collections.ColumnZoneOpIn || neg != p.negated {
			return false
		}
		if !p.negated {
			if len(zp.StrSet) == 0 || len(zp.StrSet) > len(p.strSet) {
				return false
			}
			for _, s := range zp.StrSet {
				if _, ok := p.strSet[s]; !ok {
					return false
				}
			}
			return true
		}
		if len(p.strSet) > len(zp.StrSet) {
			return false
		}
		for s := range p.strSet {
			found := false
			for _, zs := range zp.StrSet {
				if zs == s {
					found = true
					break
				}
			}
			if !found {
				return false
			}
		}
		return true
	default:
		return false
	}
}

// bindColumnarFastPredsToZone binds each fast-filter predicate to its matching
// index in zonePreds for O(1) AlwaysTrueZoneMask checks during batch execution.
func bindColumnarFastPredsToZone(preds []columnarFastPred, scanCols []string, zonePreds []collections.ColumnZonePredicate) {
	if len(preds) == 0 {
		return
	}
	if len(zonePreds) == 0 {
		for i := range preds {
			preds[i].zonePredIdx = -1
		}
		return
	}
	for i := range preds {
		slot := preds[i].slotIdx
		if slot < 0 || slot >= len(scanCols) {
			preds[i].zonePredIdx = -1
			continue
		}
		colName := scanCols[slot]
		bound := -1
		for z := range zonePreds {
			if fastPredMatchesZonePred(&preds[i], colName, &zonePreds[z]) {
				bound = z + 1
				break
			}
		}
		preds[i].zonePredIdx = bound
	}
}

// fastPredAlwaysTrue reports whether p is proven guaranteed TRUE for every row
// in batch by batch.AlwaysTrueZoneMask / batch.AlwaysTrueZonePreds.
func fastPredAlwaysTrue(batch *collections.ProjectedColumnBatch, p *columnarFastPred, semantics NullSemantics) bool {
	if batch == nil || p == nil || semantics != NullSemanticsSQL {
		return false
	}
	if batch.AlwaysTrueZoneMask == 0 && len(batch.AlwaysTrueZonePreds) == 0 {
		return false
	}
	if p.zonePredIdx > 0 {
		return batch.IsZonePredicateAlwaysTrue(p.zonePredIdx - 1)
	}
	if p.zonePredIdx < 0 {
		return false
	}
	// Unbound predicate (e.g., caller did not bind zonePredIdx): match against
	// set always-true bits on batch.ZonePredicates using batch.Columns[slot].Name.
	if p.slotIdx < 0 || p.slotIdx >= len(batch.Columns) || len(batch.ZonePredicates) == 0 {
		return false
	}
	colName := batch.Columns[p.slotIdx].Name
	if colName == "" {
		return false
	}
	mask := batch.AlwaysTrueZoneMask
	for mask != 0 {
		z := bits.TrailingZeros64(mask)
		mask &= mask - 1
		if z < len(batch.ZonePredicates) && fastPredMatchesZonePred(p, colName, &batch.ZonePredicates[z]) {
			return true
		}
	}
	for z := 64; z < len(batch.AlwaysTrueZonePreds) && z < len(batch.ZonePredicates); z++ {
		if batch.AlwaysTrueZonePreds[z] && fastPredMatchesZonePred(p, colName, &batch.ZonePredicates[z]) {
			return true
		}
	}
	return false
}

// allColumnarFastPredsAlwaysTrue reports whether every predicate in preds is
// guaranteed TRUE for every row in batch by zone metadata.
func allColumnarFastPredsAlwaysTrue(batch *collections.ProjectedColumnBatch, preds []columnarFastPred, semantics NullSemantics) bool {
	if len(preds) == 0 || batch == nil || semantics != NullSemanticsSQL {
		return false
	}
	if batch.AlwaysTrueZoneMask == 0 && len(batch.AlwaysTrueZonePreds) == 0 {
		return false
	}
	for i := range preds {
		if !fastPredAlwaysTrue(batch, &preds[i], semantics) {
			return false
		}
	}
	return true
}

func fillAllVisibleRowIndices(batch *collections.ProjectedColumnBatch, dstRows []int) []int {
	n := batch.Rows
	out := dstRows[:0]
	if n <= 0 {
		return out
	}
	if cap(out) < n {
		out = make([]int, 0, n)
	}
	vis := batch.Visible
	if vis == nil {
		out = out[:n]
		for r := 0; r < n; r++ {
			out[r] = r
		}
		return out
	}
	for r := 0; r < n; r++ {
		if vis[r] {
			out = append(out, r)
		}
	}
	return out
}

// evalColumnarFastFilterMask evaluates preds directly over batch's typed slices
// and dictionary LUTs, writing passing row indices into dstRows. Returns
// (dstRows, true) when all predicates matched fast-path column types, or
// (nil, false) to fall back to per-row EvalBool.
func columnarRowIsNullOrMissing(col *collections.ProjectedColumnSlice, r int) bool {
	return (col.Missing != nil && col.Missing[r]) || (col.Valid != nil && !col.Valid[r])
}

func evalColumnarFastFilterMask(
	batch *collections.ProjectedColumnBatch,
	preds []columnarFastPred,
	dstRows []int,
	lutScratch *[]uint8,
	semantics NullSemantics,
) ([]int, bool) {
	n := batch.Rows
	if n == 0 {
		return dstRows[:0], true
	}
	// Collect active (not guaranteed always-true) predicate indices and verify
	// their column types.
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
			return nil, false
		}
		if fastPredAlwaysTrue(batch, p, semantics) {
			continue
		}
		col := &batch.Columns[p.slotIdx]
		if !isNullPredKind(p.kind) && (col.Valid != nil || col.Missing != nil) && semantics != NullSemanticsSQL {
			return nil, false
		}
		switch p.kind {
		case colPredIsNull, colPredIsNotNull:
			if (col.Valid != nil && len(col.Valid) < n) || (col.Missing != nil && len(col.Missing) < n) {
				return nil, false
			}
		case colPredIntEq, colPredIntNeq, colPredIntLt, colPredIntLte, colPredIntGt, colPredIntGte, colPredIntIn:
			if col.Kind != collections.ProjectedColumnInt64 || len(col.Int64s) != n {
				return nil, false
			}
		case colPredDictLike, colPredDictMultiLike, colPredDictEq, colPredDictNeq, colPredDictLt, colPredDictLte, colPredDictGt, colPredDictGte, colPredDictIn:
			if isLightDictEmptyPred(col, p) {
				if !isDictColumnCodeReady(col, n) {
					return nil, false
				}
				if p.kind == colPredDictEq && col.DictEmptyCode < 0 {
					return dstRows[:0], true
				}
				if p.kind == colPredDictNeq && col.DictEmptyCode < 0 && col.Valid == nil && col.Missing == nil {
					continue
				}
			} else if !isDictStringColumn(col, n) {
				return nil, false
			}
		}
		active = append(active, i)
	}
	if len(active) == 0 {
		return fillAllVisibleRowIndices(batch, dstRows), true
	}

	// Build per-predicate dictionary match LUTs once per part (O(dict_size) instead of O(rows)).
	// Track estimated selectivity (0..100, lower = more selective) to pick the
	// tightest leading predicate when multiple predicates are active.
	var lutsStack [16][]uint8
	var luts [][]uint8
	if len(preds) <= len(lutsStack) {
		luts = lutsStack[:len(preds)]
	} else {
		luts = make([][]uint8, len(preds))
	}
	bestActivePos := 0
	bestScore := 101
	usedScratch := false
	for pos, i := range active {
		p := &preds[i]
		score := 50
		if isDictPredKind(p.kind) {
			col := &batch.Columns[p.slotIdx]
			if isLightDictEmptyPred(col, p) {
				if p.kind == colPredDictEq {
					score = 5
				} else {
					score = 90
				}
			} else {
				dictLen := dictColumnLen(col)
				if dictLen == 0 {
					return dstRows[:0], true
				}
				var lut []uint8
				if !usedScratch && lutScratch != nil {
					if cap(*lutScratch) < dictLen {
						*lutScratch = make([]uint8, dictLen)
					} else {
						*lutScratch = (*lutScratch)[:dictLen]
					}
					lut = *lutScratch
					usedScratch = true
				} else {
					lut = make([]uint8, dictLen)
				}
				hits := buildDictPredLUT(col, p, lut)
				if hits == 0 {
					// No dictionary code matches (and NULL/Missing cannot match under
					// NullSemanticsSQL, guaranteed above when nullable), so the entire
					// conjunction is impossible for this batch.
					return dstRows[:0], true
				}
				luts[i] = lut
				score = (hits * 100) / dictLen
			}
		} else {
			switch p.kind {
			case colPredIntEq:
				score = 1
			case colPredIntIn:
				if p.negated {
					score = 85
				} else {
					score = 5
				}
			case colPredIsNull:
				if columnarColumnHasNoNulls(&batch.Columns[p.slotIdx], n) {
					return dstRows[:0], true
				}
				score = 10
			case colPredIntLt, colPredIntLte, colPredIntGt, colPredIntGte:
				score = 30
			case colPredIntNeq:
				score = 90
			case colPredIsNotNull:
				score = 95
			}
		}
		if score < bestScore {
			bestScore = score
			bestActivePos = pos
		}
	}
	if bestActivePos != 0 {
		active[0], active[bestActivePos] = active[bestActivePos], active[0]
	}

	out := dstRows[:0]
	vis := batch.Visible
	// Evaluate most selective active predicate to seed surviving rows, then refine by remaining predicates.
	p0Idx := active[0]
	p0 := &preds[p0Idx]
	col0 := &batch.Columns[p0.slotIdx]
	nullable0 := col0.Valid != nil || col0.Missing != nil
	switch p0.kind {
	case colPredIsNull, colPredIsNotNull:
		isNotNull := p0.kind == colPredIsNotNull
		if columnarColumnHasNoNulls(col0, n) {
			if isNotNull {
				out = fillAllVisibleRowIndices(batch, out)
			}
			break
		}
		fullCheck := columnarColumnNeedsFullNullCheck(col0, n)
		for r := 0; r < n; r++ {
			if (vis == nil || vis[r]) && columnarNullPredRowMatches(col0, r, isNotNull, fullCheck) {
				out = append(out, r)
			}
		}
	case colPredIntEq:
		v, vals := p0.intVal, col0.Int64s
		if !nullable0 && vis == nil {
			for r, x := range vals {
				if x == v {
					out = append(out, r)
				}
			}
		} else if !nullable0 {
			for r, x := range vals {
				if vis[r] && x == v {
					out = append(out, r)
				}
			}
		} else {
			for r, x := range vals {
				if (vis == nil || vis[r]) && !columnarRowIsNullOrMissing(col0, r) && x == v {
					out = append(out, r)
				}
			}
		}
	case colPredIntNeq:
		v, vals := p0.intVal, col0.Int64s
		if !nullable0 && vis == nil {
			for r, x := range vals {
				if x != v {
					out = append(out, r)
				}
			}
		} else if !nullable0 {
			for r, x := range vals {
				if vis[r] && x != v {
					out = append(out, r)
				}
			}
		} else {
			for r, x := range vals {
				if (vis == nil || vis[r]) && !columnarRowIsNullOrMissing(col0, r) && x != v {
					out = append(out, r)
				}
			}
		}
	case colPredIntLt:
		v, vals := p0.intVal, col0.Int64s
		if !nullable0 && vis == nil {
			for r, x := range vals {
				if x < v {
					out = append(out, r)
				}
			}
		} else if !nullable0 {
			for r, x := range vals {
				if vis[r] && x < v {
					out = append(out, r)
				}
			}
		} else {
			for r, x := range vals {
				if (vis == nil || vis[r]) && !columnarRowIsNullOrMissing(col0, r) && x < v {
					out = append(out, r)
				}
			}
		}
	case colPredIntLte:
		v, vals := p0.intVal, col0.Int64s
		if !nullable0 && vis == nil {
			for r, x := range vals {
				if x <= v {
					out = append(out, r)
				}
			}
		} else if !nullable0 {
			for r, x := range vals {
				if vis[r] && x <= v {
					out = append(out, r)
				}
			}
		} else {
			for r, x := range vals {
				if (vis == nil || vis[r]) && !columnarRowIsNullOrMissing(col0, r) && x <= v {
					out = append(out, r)
				}
			}
		}
	case colPredIntGt:
		v, vals := p0.intVal, col0.Int64s
		if !nullable0 && vis == nil {
			for r, x := range vals {
				if x > v {
					out = append(out, r)
				}
			}
		} else if !nullable0 {
			for r, x := range vals {
				if vis[r] && x > v {
					out = append(out, r)
				}
			}
		} else {
			for r, x := range vals {
				if (vis == nil || vis[r]) && !columnarRowIsNullOrMissing(col0, r) && x > v {
					out = append(out, r)
				}
			}
		}
	case colPredIntGte:
		v, vals := p0.intVal, col0.Int64s
		if !nullable0 && vis == nil {
			for r, x := range vals {
				if x >= v {
					out = append(out, r)
				}
			}
		} else if !nullable0 {
			for r, x := range vals {
				if vis[r] && x >= v {
					out = append(out, r)
				}
			}
		} else {
			for r, x := range vals {
				if (vis == nil || vis[r]) && !columnarRowIsNullOrMissing(col0, r) && x >= v {
					out = append(out, r)
				}
			}
		}
	case colPredIntIn:
		set, neg, vals := p0.intSet, p0.negated, col0.Int64s
		if !nullable0 && vis == nil {
			for r, x := range vals {
				_, ok := set[x]
				if ok != neg {
					out = append(out, r)
				}
			}
		} else {
			for r, x := range vals {
				if (vis != nil && !vis[r]) || (nullable0 && columnarRowIsNullOrMissing(col0, r)) {
					continue
				}
				_, ok := set[x]
				if ok != neg {
					out = append(out, r)
				}
			}
		}
	case colPredDictLike, colPredDictMultiLike, colPredDictEq, colPredDictNeq, colPredDictLt, colPredDictLte, colPredDictGt, colPredDictGte, colPredDictIn:
		lut := luts[p0Idx]
		if lut == nil && isLightDictEmptyPred(col0, p0) {
			isEq := p0.kind == colPredDictEq
			if codesU32 := col0.DictCodesU32; len(codesU32) == n {
				out = evalDictEmptyPredFirstRange(codesU32, col0, isEq, vis, nullable0, 0, n, out)
			} else {
				out = evalDictEmptyPredFirstRange(col0.DictCodes, col0, isEq, vis, nullable0, 0, n, out)
			}
			break
		}
		codes := col0.DictCodes
		lutLen := int64(len(lut))
		if !nullable0 && vis == nil {
			for r, c := range codes {
				if c >= 0 && c < lutLen && lut[c] != 0 {
					out = append(out, r)
				}
			}
		} else if !nullable0 {
			for r, c := range codes {
				if !vis[r] {
					continue
				}
				if c >= 0 && c < lutLen && lut[c] != 0 {
					out = append(out, r)
				}
			}
		} else {
			for r, c := range codes {
				if (vis != nil && !vis[r]) || columnarRowIsNullOrMissing(col0, r) {
					continue
				}
				if c >= 0 && c < lutLen && lut[c] != 0 {
					out = append(out, r)
				}
			}
		}
	}

	// Refine surviving rows by remaining active conjuncts in-place.
	for ai := 1; ai < len(active) && len(out) > 0; ai++ {
		pi := active[ai]
		p := &preds[pi]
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
			lut := luts[pi]
			if lut == nil && isLightDictEmptyPred(col, p) {
				isEq := p.kind == colPredDictEq
				if codesU32 := col.DictCodesU32; len(codesU32) > 0 {
					w = evalDictEmptyPredRefine(codesU32, col, isEq, nullable, out)
				} else {
					w = evalDictEmptyPredRefine(col.DictCodes, col, isEq, nullable, out)
				}
				break
			}
			codes := col.DictCodes
			lutLen := int64(len(lut))
			for _, r := range out {
				if nullable && columnarRowIsNullOrMissing(col, r) {
					continue
				}
				c := codes[r]
				if c >= 0 && c < lutLen && lut[c] != 0 {
					out[w] = r
					w++
				}
			}
		}
		out = out[:w]
	}

	return out, true
}
