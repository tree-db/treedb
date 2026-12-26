package sql

import (
	"bytes"
	"context"
	"math"
	"slices"
	"strings"
	"sync"

	"treedb.dev/collections"
	"treedb.dev/query"
)

type pkShapePred struct {
	op       query.BinaryOp
	isParam  bool
	paramIdx int
	lit      query.Value
}

type pkSelectFastShape struct {
	eligible       bool
	tableName      string
	colNames       []string
	outCols        []string
	whereColName   string
	preds          []pkShapePred
	hasOrderBy     bool
	reverse        bool
	hasLimit       bool
	limitIsParam   bool
	limitParamIdx  int
	limitLit       int64
	hasOffset      bool
	offsetIsParam  bool
	offsetParamIdx int
	offsetLit      int64
}

// pkSelectFastShapeSmall holds inline backing arrays for the most common OLTP
// PK point/range SELECTs (<=2 unaliased columns, 1 predicate) in a single
// compact allocation without inflating ParseUncached byte budgets.
type pkSelectFastShapeSmall struct {
	pkSelectFastShape
	colNamesBuf [2]string
	predsBuf    [1]pkShapePred
}

// pkSelectFastShapeMedium holds inline backing arrays for <=4 projected columns
// (including aliases) and <=2 predicates in a single heap allocation.
type pkSelectFastShapeMedium struct {
	pkSelectFastShape
	colNamesBuf [4]string
	outColsBuf  [4]string
	predsBuf    [2]pkShapePred
}

var ineligiblePKFastShape pkSelectFastShape

func (sel *SelectStmt) getPKFastShape() *pkSelectFastShape {
	if sel == nil {
		return nil
	}
	if sel.pkFast != nil {
		return sel.pkFast
	}
	return analyzePKFastShape(sel)
}

func extractSimpleColRef(e Expr, tableName, tableAlias string) (string, bool) {
	id, ok := e.(*IdentExpr)
	if !ok || id == nil {
		return "", false
	}
	switch len(id.Parts) {
	case 1:
		name := id.Parts[0]
		if name == "" || name == "_id" || name == "_doc" {
			return "", false
		}
		return name, true
	case 2:
		qual := id.Parts[0]
		name := id.Parts[1]
		if name == "" || name == "_id" || name == "_doc" {
			return "", false
		}
		if qual == tableName || (tableAlias != "" && qual == tableAlias) {
			return name, true
		}
		return "", false
	default:
		return "", false
	}
}

func extractLitOrParamExpr(e Expr) (isParam bool, paramIdx int, lit query.Value, ok bool) {
	switch x := e.(type) {
	case *ParamExpr:
		if x == nil || x.Index < 0 {
			return false, 0, query.Value{}, false
		}
		return true, x.Index, query.Value{}, true
	case *LiteralExpr:
		if x == nil {
			return false, 0, query.Value{}, false
		}
		return false, 0, x.Val, true
	default:
		return false, 0, query.Value{}, false
	}
}

func flipComparisonOp(op query.BinaryOp) (query.BinaryOp, bool) {
	switch op {
	case query.OpEq:
		return query.OpEq, true
	case query.OpLt:
		return query.OpGt, true
	case query.OpLte:
		return query.OpGte, true
	case query.OpGt:
		return query.OpLt, true
	case query.OpGte:
		return query.OpLte, true
	default:
		return 0, false
	}
}

type pkWhereCollector struct {
	whereCol string
	buf      [2]pkShapePred
	n        int
	overflow []pkShapePred
}

func (c *pkWhereCollector) add(p pkShapePred) {
	if c.n < len(c.buf) {
		c.buf[c.n] = p
		c.n++
		return
	}
	if c.overflow == nil {
		c.overflow = make([]pkShapePred, 0, 4)
		c.overflow = append(c.overflow, c.buf[:]...)
	}
	c.overflow = append(c.overflow, p)
	c.n++
}

func flattenPKFastWhere(e Expr, tableName, tableAlias string, c *pkWhereCollector) bool {
	if e == nil {
		return false
	}
	switch x := e.(type) {
	case *BinaryExpr:
		if x == nil {
			return false
		}
		if x.Op == query.OpAnd {
			return flattenPKFastWhere(x.Left, tableName, tableAlias, c) &&
				flattenPKFastWhere(x.Right, tableName, tableAlias, c)
		}
		switch x.Op {
		case query.OpEq, query.OpGte, query.OpGt, query.OpLte, query.OpLt:
			if col, ok := extractSimpleColRef(x.Left, tableName, tableAlias); ok {
				isParam, paramIdx, lit, ok := extractLitOrParamExpr(x.Right)
				if !ok {
					return false
				}
				if c.whereCol == "" {
					c.whereCol = col
				} else if c.whereCol != col {
					return false
				}
				c.add(pkShapePred{op: x.Op, isParam: isParam, paramIdx: paramIdx, lit: lit})
				return true
			}
			if col, ok := extractSimpleColRef(x.Right, tableName, tableAlias); ok {
				flipped, ok := flipComparisonOp(x.Op)
				if !ok {
					return false
				}
				isParam, paramIdx, lit, ok := extractLitOrParamExpr(x.Left)
				if !ok {
					return false
				}
				if c.whereCol == "" {
					c.whereCol = col
				} else if c.whereCol != col {
					return false
				}
				c.add(pkShapePred{op: flipped, isParam: isParam, paramIdx: paramIdx, lit: lit})
				return true
			}
			return false
		default:
			return false
		}
	case *BetweenExpr:
		if x == nil || x.Negated {
			return false
		}
		col, ok := extractSimpleColRef(x.Child, tableName, tableAlias)
		if !ok {
			return false
		}
		lowIsParam, lowParamIdx, lowLit, ok := extractLitOrParamExpr(x.Low)
		if !ok {
			return false
		}
		highIsParam, highParamIdx, highLit, ok := extractLitOrParamExpr(x.High)
		if !ok {
			return false
		}
		if c.whereCol == "" {
			c.whereCol = col
		} else if c.whereCol != col {
			return false
		}
		c.add(pkShapePred{op: query.OpGte, isParam: lowIsParam, paramIdx: lowParamIdx, lit: lowLit})
		c.add(pkShapePred{op: query.OpLte, isParam: highIsParam, paramIdx: highParamIdx, lit: highLit})
		return true
	default:
		return false
	}
}

func analyzePKFastShape(sel *SelectStmt) *pkSelectFastShape {
	if sel == nil || sel.Explain || sel.HasExtended || sel.Distinct ||
		len(sel.With) > 0 || len(sel.Values) > 0 ||
		sel.From.Name == "" || sel.From.Subquery != nil || sel.From.TableFunc != nil ||
		sel.Unnest != nil || sel.Join != nil || len(sel.ExtraJoins) > 0 ||
		len(sel.GroupBy) > 0 || sel.Having != nil ||
		len(sel.Select) == 0 || sel.Where == nil {
		return &ineligiblePKFastShape
	}
	if len(sel.OrderBy) > 1 {
		return &ineligiblePKFastShape
	}

	tableName := sel.From.Name
	tableAlias := sel.From.Alias

	nSel := len(sel.Select)
	var colNamesStack [4]string
	var outColsStack [4]string
	var colNamesHeap []string
	var outColsHeap []string
	var colNames []string
	var outCols []string
	if nSel <= len(colNamesStack) {
		colNames = colNamesStack[:nSel]
		outCols = outColsStack[:nSel]
	} else {
		colNamesHeap = make([]string, nSel)
		outColsHeap = make([]string, nSel)
		colNames = colNamesHeap
		outCols = outColsHeap
	}
	hasAlias := false
	for i, item := range sel.Select {
		if item.Star {
			return &ineligiblePKFastShape
		}
		col, ok := extractSimpleColRef(item.Expr, tableName, tableAlias)
		if !ok {
			return &ineligiblePKFastShape
		}
		colNames[i] = col
		if item.Alias != "" && item.Alias != col {
			outCols[i] = item.Alias
			hasAlias = true
		} else {
			outCols[i] = col
		}
	}

	var wc pkWhereCollector
	if !flattenPKFastWhere(sel.Where, tableName, tableAlias, &wc) || wc.whereCol == "" || wc.n == 0 {
		return &ineligiblePKFastShape
	}
	whereCol := wc.whereCol

	hasOrderBy := false
	reverse := false
	if len(sel.OrderBy) == 1 {
		ob := sel.OrderBy[0]
		if ob.HasNullsOrder {
			return &ineligiblePKFastShape
		}
		orderCol, ok := extractSimpleColRef(ob.Expr, tableName, tableAlias)
		if !ok || orderCol != whereCol {
			return &ineligiblePKFastShape
		}
		if obID, ok := ob.Expr.(*IdentExpr); ok && len(obID.Parts) == 1 {
			aliasHits := 0
			for _, item := range sel.Select {
				if item.Alias != "" && strings.EqualFold(item.Alias, obID.Parts[0]) {
					aliasHits++
					if aliasHits > 1 {
						return &ineligiblePKFastShape
					}
				}
			}
		}
		hasOrderBy = true
		reverse = ob.Desc
	}

	var (
		hasLimit       bool
		limitIsParam   bool
		limitParamIdx  int
		limitLit       int64
		hasOffset      bool
		offsetIsParam  bool
		offsetParamIdx int
		offsetLit      int64
	)
	if sel.Limit != nil {
		isParam, paramIdx, lit, ok := extractLitOrParamExpr(sel.Limit)
		if !ok {
			return &ineligiblePKFastShape
		}
		hasLimit = true
		if isParam {
			limitIsParam = true
			limitParamIdx = paramIdx
		} else {
			if lit.Kind != query.KindInt64 || lit.I64 < 0 {
				return &ineligiblePKFastShape
			}
			limitLit = lit.I64
		}
	}
	if sel.Offset != nil {
		isParam, paramIdx, lit, ok := extractLitOrParamExpr(sel.Offset)
		if !ok {
			return &ineligiblePKFastShape
		}
		hasOffset = true
		if isParam {
			offsetIsParam = true
			offsetParamIdx = paramIdx
		} else {
			if lit.Kind != query.KindInt64 || lit.I64 < 0 {
				return &ineligiblePKFastShape
			}
			offsetLit = lit.I64
		}
	}

	base := pkSelectFastShape{
		eligible:       true,
		tableName:      tableName,
		whereColName:   whereCol,
		hasOrderBy:     hasOrderBy,
		reverse:        reverse,
		hasLimit:       hasLimit,
		limitIsParam:   limitIsParam,
		limitParamIdx:  limitParamIdx,
		limitLit:       limitLit,
		hasOffset:      hasOffset,
		offsetIsParam:  offsetIsParam,
		offsetParamIdx: offsetParamIdx,
		offsetLit:      offsetLit,
	}
	if !hasAlias && nSel <= 2 && wc.n == 1 {
		small := &pkSelectFastShapeSmall{pkSelectFastShape: base}
		copy(small.colNamesBuf[:nSel], colNamesStack[:nSel])
		small.predsBuf[0] = wc.buf[0]
		small.colNames = small.colNamesBuf[:nSel]
		small.outCols = small.colNames
		small.preds = small.predsBuf[:1]
		return &small.pkSelectFastShape
	}
	if nSel <= 4 && wc.n <= 2 {
		med := &pkSelectFastShapeMedium{pkSelectFastShape: base}
		copy(med.colNamesBuf[:nSel], colNamesStack[:nSel])
		med.colNames = med.colNamesBuf[:nSel]
		if hasAlias {
			copy(med.outColsBuf[:nSel], outColsStack[:nSel])
			med.outCols = med.outColsBuf[:nSel]
		} else {
			med.outCols = med.colNames
		}
		copy(med.predsBuf[:wc.n], wc.buf[:wc.n])
		med.preds = med.predsBuf[:wc.n]
		return &med.pkSelectFastShape
	}
	shape := &pkSelectFastShape{}
	*shape = base
	if nSel <= len(colNamesStack) {
		shape.colNames = append([]string(nil), colNamesStack[:nSel]...)
		if hasAlias {
			shape.outCols = append([]string(nil), outColsStack[:nSel]...)
		} else {
			shape.outCols = shape.colNames
		}
	} else {
		shape.colNames = colNamesHeap
		if hasAlias {
			shape.outCols = outColsHeap
		} else {
			shape.outCols = shape.colNames
		}
	}
	if wc.overflow != nil {
		shape.preds = wc.overflow
	} else {
		shape.preds = append([]pkShapePred(nil), wc.buf[:wc.n]...)
	}
	return shape
}

func encodeOrderedUint64HexInto(buf *[16]byte, u uint64) []byte {
	for i := 15; i >= 0; i-- {
		buf[i] = pkLowerHexDigits[u&0xf]
		u >>= 4
	}
	return buf[:]
}

func encodePKQueryValueForSeekInto(col collections.RowColumnDef, v query.Value, buf *[16]byte) ([]byte, bool) {
	if v.IsNullOrMissing() {
		return nil, false
	}
	switch col.Type {
	case collections.RowColInt64:
		switch v.Kind {
		case query.KindInt64:
			return encodeOrderedUint64HexInto(buf, uint64(v.I64)^(uint64(1)<<63)), true
		case query.KindUint64:
			if v.U64 <= math.MaxInt64 {
				return encodeOrderedUint64HexInto(buf, v.U64^(uint64(1)<<63)), true
			}
		}
		return nil, false
	case collections.RowColUint64:
		switch v.Kind {
		case query.KindUint64:
			return encodeOrderedUint64HexInto(buf, v.U64), true
		case query.KindInt64:
			if v.I64 >= 0 {
				return encodeOrderedUint64HexInto(buf, uint64(v.I64)), true
			}
		}
		return nil, false
	case collections.RowColFloat64:
		var f float64
		switch v.Kind {
		case query.KindFloat64:
			if math.IsNaN(v.F64) || math.IsInf(v.F64, 0) {
				return nil, false
			}
			f = v.F64
		case query.KindInt64:
			f = float64(v.I64)
			if f >= 0x1p63 || int64(f) != v.I64 {
				return nil, false
			}
		case query.KindUint64:
			f = float64(v.U64)
			if f >= 0x1p64 || uint64(f) != v.U64 {
				return nil, false
			}
		default:
			return nil, false
		}
		if f == 0 {
			f = 0
		}
		bits := math.Float64bits(f)
		if bits&(uint64(1)<<63) != 0 {
			bits = ^bits
		} else {
			bits ^= uint64(1) << 63
		}
		return encodeOrderedUint64HexInto(buf, bits), true
	case collections.RowColString:
		if v.Kind == query.KindString && len(v.Bytes) > 0 {
			if isUUIDDeclaredType(col.DeclaredType) {
				norm, ok := query.NormalizeUUID(v.AsString())
				if !ok {
					return nil, false
				}
				return []byte(norm), true
			}
			return v.Bytes, true
		}
		return nil, false
	case collections.RowColBytes:
		if v.Kind == query.KindBytes && len(v.Bytes) > 0 {
			return v.Bytes, true
		}
		return nil, false
	case collections.RowColBool:
		if v.Kind == query.KindBool {
			if v.Bool {
				return pkBoolTrueBytes, true
			}
			return pkBoolFalseBytes, true
		}
		return nil, false
	default:
		return nil, false
	}
}

var (
	pkBoolTrueBytes  = []byte("true")
	pkBoolFalseBytes = []byte("false")
	pkPointDocPool   = sync.Pool{
		New: func() any {
			b := make([]byte, 0, 512)
			return &b
		},
	}
)

type preparedPKFastExec struct {
	shape      *pkSelectFastShape
	fastProj   collections.RowSchemaFastProjection
	scanOpts   collections.PrimaryKeyRangeScanOptions
	isPointEq  bool
	empty      bool
	hasLimit   bool
	limit      int64
	offset     int64
	startStack [16]byte
	endStack   [16]byte
	slotStack  [16]int
}

func preparePKFastExec(
	col *collections.Collection,
	sel *SelectStmt,
	params []ParamValue,
	validateCols func(cols []string, schema *collections.RowSchema) bool,
	dst *preparedPKFastExec,
) bool {
	shape := sel.getPKFastShape()
	if shape == nil || !shape.eligible || col == nil || col.RLSEnabled() {
		return false
	}
	fastProj, pkCol, ok := col.BuildRowSchemaFastProjectionWithPK(shape.colNames, dst.slotStack[:0])
	if !ok || shape.whereColName != pkCol.Name {
		return false
	}
	var limit int64
	if shape.hasLimit {
		if shape.limitIsParam {
			if shape.limitParamIdx >= len(params) || params[shape.limitParamIdx].IsVec {
				return false
			}
			lv := params[shape.limitParamIdx].Val
			if lv.Kind != query.KindInt64 || lv.I64 < 0 {
				return false
			}
			limit = lv.I64
		} else {
			limit = shape.limitLit
		}
	}
	var offset int64
	if shape.hasOffset {
		if shape.offsetIsParam {
			if shape.offsetParamIdx >= len(params) || params[shape.offsetParamIdx].IsVec {
				return false
			}
			ov := params[shape.offsetParamIdx].Val
			if ov.Kind != query.KindInt64 || ov.I64 < 0 {
				return false
			}
			offset = ov.I64
		} else {
			offset = shape.offsetLit
		}
	}

	var (
		hasStart   bool
		startInc   bool
		startBound []byte
		hasEnd     bool
		endInc     bool
		endBound   []byte
		tmpBuf     [16]byte
	)
	for i := range shape.preds {
		p := &shape.preds[i]
		var v query.Value
		if p.isParam {
			if p.paramIdx >= len(params) || params[p.paramIdx].IsVec {
				return false
			}
			v = params[p.paramIdx].Val
		} else {
			v = p.lit
		}
		enc, ok := encodePKQueryValueForSeekInto(pkCol, v, &tmpBuf)
		if !ok {
			return false
		}
		isLower := p.op == query.OpEq || p.op == query.OpGte || p.op == query.OpGt
		isUpper := p.op == query.OpEq || p.op == query.OpLte || p.op == query.OpLt
		if isLower {
			inc := p.op != query.OpGt
			if !hasStart {
				if len(enc) == 16 && &enc[0] == &tmpBuf[0] {
					dst.startStack = tmpBuf
					startBound = dst.startStack[:]
				} else {
					startBound = enc
				}
				hasStart = true
				startInc = inc
			} else {
				cmp := bytes.Compare(enc, startBound)
				if cmp > 0 || (cmp == 0 && startInc && !inc) {
					if len(enc) == 16 && &enc[0] == &tmpBuf[0] {
						dst.startStack = tmpBuf
						startBound = dst.startStack[:]
					} else {
						startBound = enc
					}
					startInc = inc
				}
			}
		}
		if isUpper {
			inc := p.op != query.OpLt
			if !hasEnd {
				if len(enc) == 16 && &enc[0] == &tmpBuf[0] {
					dst.endStack = tmpBuf
					endBound = dst.endStack[:]
				} else {
					endBound = enc
				}
				hasEnd = true
				endInc = inc
			} else {
				cmp := bytes.Compare(enc, endBound)
				if cmp < 0 || (cmp == 0 && endInc && !inc) {
					if len(enc) == 16 && &enc[0] == &tmpBuf[0] {
						dst.endStack = tmpBuf
						endBound = dst.endStack[:]
					} else {
						endBound = enc
					}
					endInc = inc
				}
			}
		}
	}

	if validateCols != nil && !validateCols(slices.Clone(shape.outCols), fastProj.Schema) {
		return false
	}

	empty := shape.hasLimit && limit == 0
	isPointEq := false
	if !empty && hasStart && hasEnd {
		cmp := bytes.Compare(startBound, endBound)
		if cmp > 0 || (cmp == 0 && (!startInc || !endInc)) {
			empty = true
		} else if cmp == 0 && startInc && endInc {
			isPointEq = true
		}
	}

	dst.shape = shape
	dst.fastProj = fastProj
	dst.scanOpts = collections.PrimaryKeyRangeScanOptions{
		Start:          startBound,
		HasStart:       hasStart,
		StartInclusive: startInc,
		End:            endBound,
		HasEnd:         hasEnd,
		EndInclusive:   endInc,
		Reverse:        shape.reverse,
	}
	dst.isPointEq = isPointEq
	dst.empty = empty
	dst.hasLimit = shape.hasLimit
	dst.limit = limit
	dst.offset = offset
	return true
}

func projectedScalarIntoQueryValue(dst *query.Value, ps *collections.ProjectedScalar) {
	switch ps.Kind {
	case collections.ProjectedScalarMissing:
		dst.Kind = query.KindMissing
	case collections.ProjectedScalarNull:
		dst.Kind = query.KindNull
	case collections.ProjectedScalarBool:
		dst.Kind = query.KindBool
		dst.Bool = ps.Bool
	case collections.ProjectedScalarInt64:
		dst.Kind = query.KindInt64
		dst.I64 = ps.Int64
	case collections.ProjectedScalarUint64:
		dst.Kind = query.KindUint64
		dst.U64 = ps.Uint64
	case collections.ProjectedScalarFloat64:
		dst.Kind = query.KindFloat64
		dst.F64 = ps.Float64
	case collections.ProjectedScalarString:
		dst.Kind = query.KindString
		dst.Bytes = ps.Bytes
	case collections.ProjectedScalarBytes:
		dst.Kind = query.KindBytes
		dst.Bytes = ps.Bytes
	default:
		if len(ps.Bytes) > 0 {
			dst.Kind = query.KindBytes
			dst.Bytes = ps.Bytes
		} else {
			dst.Kind = query.KindNull
		}
	}
}

func runPKFastExec(
	ctx context.Context,
	col *collections.Collection,
	exec *preparedPKFastExec,
	maxScanDocs int64,
	emit func(vals []query.Value) error,
) (handled bool, err error) {
	if exec.empty {
		return true, nil
	}
	nCols := len(exec.shape.colNames)
	var projStack [16]collections.ProjectedScalar
	// emit can retain its argument until it returns. The compiler moves
	// the entire value buffer to the heap, even for a one-column SELECT.
	// Allocate only the projected width and reuse it across the scan.
	vals := make([]query.Value, nCols)
	var projected []collections.ProjectedScalar
	if nCols <= len(projStack) {
		projected = projStack[:nCols]
	} else {
		projected = make([]collections.ProjectedScalar, nCols)
	}

	if exec.isPointEq {
		if err := ctx.Err(); err != nil {
			return true, err
		}
		if exec.offset > 0 {
			return true, nil
		}
		if maxScanDocs > 0 && 1 > maxScanDocs {
			return true, query.ErrScanLimitExceeded
		}
		bufPtr := pkPointDocPool.Get().(*[]byte)
		raw, found, gerr := col.GetInto(exec.scanOpts.Start, (*bufPtr)[:0])
		if cap(raw) <= 1<<20 {
			*bufPtr = raw[:0]
		}
		defer pkPointDocPool.Put(bufPtr)
		if gerr != nil {
			return true, gerr
		}
		if !found {
			return true, nil
		}
		matched, eerr := exec.fastProj.Extract(raw, projected)
		if eerr != nil {
			return true, eerr
		}
		if !matched {
			return false, nil
		}
		for i := 0; i < nCols; i++ {
			projectedScalarIntoQueryValue(&vals[i], &projected[i])
		}
		return true, emit(vals)
	}

	var fallbackProj *collections.RowFieldProjector
	defer func() {
		if fallbackProj != nil {
			_ = fallbackProj.Close()
		}
	}()

	offsetRemaining := exec.offset
	hasLimit := exec.hasLimit
	limitTarget := exec.limit
	var emitted int64
	var scanned int64

	_, serr := col.ScanBorrowedDocumentsRangeFuncContext(ctx, exec.scanOpts, math.MaxInt, func(rec collections.BorrowedDocumentRecord) (bool, error) {
		if scanned&1023 == 0 {
			if err := ctx.Err(); err != nil {
				return false, err
			}
		}
		scanned++
		if maxScanDocs > 0 && scanned > maxScanDocs {
			return false, query.ErrScanLimitExceeded
		}
		if offsetRemaining > 0 {
			offsetRemaining--
			return true, nil
		}
		matched, eerr := exec.fastProj.Extract(rec.Document, projected)
		if eerr != nil {
			return false, eerr
		}
		if !matched {
			if fallbackProj == nil {
				var perr error
				fallbackProj, perr = col.NewRowFieldProjector(exec.shape.colNames, collections.RowFieldProjectorOptions{})
				if perr != nil {
					return false, perr
				}
			}
			if _, perr := fallbackProj.Extract(rec.Document, projected); perr != nil {
				return false, perr
			}
		}
		for i := 0; i < nCols; i++ {
			projectedScalarIntoQueryValue(&vals[i], &projected[i])
		}
		if err := emit(vals); err != nil {
			return false, err
		}
		emitted++
		if hasLimit && emitted >= limitTarget {
			return false, nil
		}
		return true, nil
	})
	return true, serr
}
