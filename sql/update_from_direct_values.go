package sql

import (
	"context"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"unsafe"

	"treedb.dev/collections"
	"treedb.dev/query"
)

const (
	directValuesMaxAssigns          = 4
	directValuesOverlaySlotEstBytes = int64(32) // txnSortedBatchOverlaySlot: []byte (24) + kind (1, padded to 8)
)

func directValuesFoldAlias(s string) (string, bool) {
	hasUpper := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 0x80 {
			return "", false
		}
		if c >= 'A' && c <= 'Z' {
			hasUpper = true
		}
	}
	if !hasUpper {
		return s, true
	}
	b := make([]byte, len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		b[i] = c
	}
	return string(b), true
}

func directValuesNonOpsPerRowBytes(nAssign int, hasGuard bool) (preRowBytes int64, survMetaBytes int64, opsPerRowBytes int64) {
	compiledOpSize := int64(unsafe.Sizeof(compiledUpdateOp{}))
	rowSliceHdrSize := int64(unsafe.Sizeof([]compiledUpdateOp(nil)))
	byteSliceHdrSize := int64(unsafe.Sizeof([]byte(nil)))
	intSize := int64(unsafe.Sizeof(int(0)))
	parsedRowSize := int64(unsafe.Sizeof(directValuesParsedRow{}))
	guardElemSize := int64(0)
	if hasGuard {
		guardElemSize = int64(unsafe.Sizeof(sqlSimpleIntGuard{}))
	}
	preRowBytes = parsedRowSize + intSize +
		byteSliceHdrSize + 16 + // candIDs header + 16-byte encoded PK ID
		directValuesOverlaySlotEstBytes // worst-case txnSortedBatchOverlaySlot slice
	survMetaBytes = byteSliceHdrSize + byteSliceHdrSize + // survIDs + survRawDocs headers
		rowSliceHdrSize + // allOps[si] slice header
		guardElemSize // simpleIntGuards[si]
	opsPerRowBytes = int64(nAssign) * compiledOpSize
	return preRowBytes, survMetaBytes, opsPerRowBytes
}

func directValuesEstPerRow(nAssign int, hasGuard bool) int64 {
	pre, meta, ops := directValuesNonOpsPerRowBytes(nAssign, hasGuard)
	return pre + meta + ops
}

func releaseDirectValuesRawDocChunks(chunks []*[]byte) {
	for i, h := range chunks {
		if h != nil {
			releaseSQLPatchDocSlabChunk(h)
			chunks[i] = nil
		}
	}
}

func tryReserveAtomicBytes(used *atomic.Int64, limit, delta int64) bool {
	if delta <= 0 {
		return true
	}
	for {
		cur := used.Load()
		if delta > limit-cur {
			return false
		}
		if used.CompareAndSwap(cur, cur+delta) {
			return true
		}
	}
}

type directValuesParsedRow struct {
	pk     int64
	deltas [directValuesMaxAssigns]int64
	guard  sqlSimpleIntGuard
}

type directValuesScratch struct {
	rows    []directValuesParsedRow
	origIdx []int
}

var directValuesScratchPool = sync.Pool{
	New: func() any {
		return &directValuesScratch{
			rows:    make([]directValuesParsedRow, 0, 512),
			origIdx: make([]int, 0, 512),
		}
	},
}

func getPooledDirectValuesScratch(n int) ([]directValuesParsedRow, []int, *directValuesScratch) {
	if n <= 0 || n > 8192 {
		return make([]directValuesParsedRow, n), make([]int, 0, n), nil
	}
	sc := directValuesScratchPool.Get().(*directValuesScratch)
	if cap(sc.rows) < n {
		c := 512
		for c < n {
			c <<= 1
		}
		if c > 8192 {
			c = 8192
		}
		sc.rows = make([]directValuesParsedRow, n, c)
	} else {
		sc.rows = sc.rows[:n]
	}
	if cap(sc.origIdx) < n {
		c := 512
		for c < n {
			c <<= 1
		}
		if c > 8192 {
			c = 8192
		}
		sc.origIdx = make([]int, 0, c)
	} else {
		sc.origIdx = sc.origIdx[:0]
	}
	return sc.rows, sc.origIdx, sc
}

func putPooledDirectValuesScratch(sc *directValuesScratch) {
	if sc == nil {
		return
	}
	if cap(sc.rows) == 0 || cap(sc.rows) > 8192 || cap(sc.origIdx) > 8192 {
		return
	}
	sc.rows = sc.rows[:0]
	sc.origIdx = sc.origIdx[:0]
	directValuesScratchPool.Put(sc)
}

const maxPooledDirectValuesWorkerCap = 4096

type directValuesWorkerScratch struct {
	ids  [][]byte
	docs [][]byte
	idxs []int
}

var directValuesWorkerScratchPool = sync.Pool{
	New: func() any {
		return &directValuesWorkerScratch{}
	},
}

func getDirectValuesWorkerScratch(nPart int) *directValuesWorkerScratch {
	if nPart < 0 {
		nPart = 0
	}
	if nPart > maxPooledDirectValuesWorkerCap {
		return &directValuesWorkerScratch{
			ids:  make([][]byte, 0, nPart),
			docs: make([][]byte, 0, nPart),
			idxs: make([]int, 0, nPart),
		}
	}
	ws := directValuesWorkerScratchPool.Get().(*directValuesWorkerScratch)
	if cap(ws.ids) < nPart {
		ws.ids = make([][]byte, 0, nPart)
	} else {
		ws.ids = ws.ids[:0]
	}
	if cap(ws.docs) < nPart {
		ws.docs = make([][]byte, 0, nPart)
	} else {
		ws.docs = ws.docs[:0]
	}
	if cap(ws.idxs) < nPart {
		ws.idxs = make([]int, 0, nPart)
	} else {
		ws.idxs = ws.idxs[:0]
	}
	return ws
}

func putDirectValuesWorkerScratch(ws *directValuesWorkerScratch) {
	if ws == nil {
		return
	}
	if cap(ws.ids) == 0 || cap(ws.ids) > maxPooledDirectValuesWorkerCap {
		ws.ids = nil
	} else {
		clear(ws.ids)
		ws.ids = ws.ids[:0]
	}
	if cap(ws.docs) == 0 || cap(ws.docs) > maxPooledDirectValuesWorkerCap {
		ws.docs = nil
	} else {
		clear(ws.docs)
		ws.docs = ws.docs[:0]
	}
	if cap(ws.idxs) == 0 || cap(ws.idxs) > maxPooledDirectValuesWorkerCap {
		ws.idxs = nil
	} else {
		ws.idxs = ws.idxs[:0]
	}
	if ws.ids != nil || ws.docs != nil || ws.idxs != nil {
		directValuesWorkerScratchPool.Put(ws)
	}
}

// tryFastFlatJSONSimpleIntGuard checks a simple signed-int64 guard directly on
// a raw flat JSON document without constructing a memTable or RowFieldProjector.
// Returns handled=false on any non-flat, non-integer, or unsupported value so
// the caller falls back cleanly to the general SQL path.
func tryFastFlatJSONSimpleIntGuard(doc []byte, colName string, sg sqlSimpleIntGuard) (matched bool, handled bool) {
	var fieldsBuf [16]flatJSONField
	fields, ok := scanFlatJSONFields(doc, fieldsBuf[:])
	if !ok || len(fields) > len(fieldsBuf) {
		return false, false
	}
	for _, f := range fields {
		kb := doc[f.ks:f.ke]
		if len(kb) != len(colName) || string(kb) != colName {
			continue
		}
		switch f.kind {
		case 'z':
			return false, true
		case 'n':
			v, pok := parseASCIIInt64(doc[f.vs:f.ve])
			if !pok {
				return false, false
			}
			return sg.evalInt64(v)
		default:
			return false, false
		}
	}
	return false, true
}

// tryExecDirectValuesIntDeltaRebaseUpdate executes pure-PK READ COMMITTED
// UPDATE ... SET col = col ± v.delta FROM (VALUES ...) AS v(...) WHERE t.pk = v.id
// [AND simple_int_guard] in a single pass over VALUES + a single VisitSortedBatch
// / RunSortedBatchRanges scan, completely bypassing valuesHasDuplicateJoinKeys,
// evalValuesListWithOptions, memTable construction, RowFieldProjector extraction
// (for JSON docs), evalMultiDMLJoin, and filterGuardedCandidatesWithDocs.
//
// Any unsupported shape, duplicate PK, tight memory limit, exclusive row lock,
// non-flat JSON document, ambiguous column, invalid unused VALUES expression,
// or overflow fails closed cleanly (handled=false, err=nil) so execUpdateInTx
// falls back to the general UPDATE ... FROM path.
func tryExecDirectValuesIntDeltaRebaseUpdate(
	ctx context.Context,
	conn *sqlConn,
	mgr *collections.CollectionManager,
	tx *collections.Transaction,
	col *collections.Collection,
	meta collections.CollectionMeta,
	format collections.DocumentFormat,
	effSchema *collections.RowSchema,
	pkCol collections.RowColumnDef,
	schemaColNames []string,
	stmt *UpdateStmt,
	params []ParamValue,
	qOpts query.QueryOptions,
	stageDeltaRebasesWithDocs func(targetIDs [][]byte, preloadedDocs [][]byte, single []compiledUpdateOp, perRow [][]compiledUpdateOp, guardSpec *sqlRCGuardSpec) (int64, error),
) (affected int64, handled bool, err error) {
	if tx == nil || col == nil || effSchema == nil || stmt == nil || stmt.From == nil || stmt.From.Subquery == nil {
		return 0, false, nil
	}
	if pkCol.Type != collections.RowColInt64 {
		return 0, false, nil
	}
	if format != collections.DocumentFormatJSON && format != collections.DocumentFormatTemplateV1 {
		return 0, false, nil
	}
	sub := stmt.From.Subquery
	vals := sub.Values
	nRows := len(vals)
	nFromCols := len(stmt.From.ColumnAliases)
	nAssign := len(stmt.Assignments)
	if nRows == 0 || nFromCols == 0 || nAssign == 0 || nAssign > directValuesMaxAssigns {
		return 0, false, nil
	}
	// Validate first VALUES row width before allocating alias/column maps or
	// checking alias uniqueness.
	if len(vals[0]) != nFromCols {
		return 0, false, nil
	}

	// Reject duplicate aliases (case-insensitive ASCII) in linear time before
	// allocating target/from lookup maps. Fail closed on non-ASCII aliases so
	// Unicode EqualFold semantics stay on the general path.
	seenAliases := make(map[string]struct{}, nFromCols)
	for _, cn := range stmt.From.ColumnAliases {
		if cn == "" || strings.IndexByte(cn, '.') >= 0 {
			return 0, false, nil
		}
		folded, asciiOK := directValuesFoldAlias(cn)
		if !asciiOK {
			return 0, false, nil
		}
		if _, dup := seenAliases[folded]; dup {
			return 0, false, nil
		}
		seenAliases[folded] = struct{}{}
	}

	targetQuals := buildDMLTargetQuals(stmt.Table, stmt.Alias)
	targetColSet := make(map[string]struct{}, len(schemaColNames)+1)
	targetColSet["_id"] = struct{}{}
	for _, cn := range schemaColNames {
		targetColSet[cn] = struct{}{}
	}

	fromAlias := stmt.From.Alias
	fromCols := make(map[string]struct{}, nFromCols*2)
	fromColSlot := make(map[string]int, nFromCols*2)
	for i, cn := range stmt.From.ColumnAliases {
		fromCols[cn] = struct{}{}
		if _, isT := targetColSet[cn]; !isT {
			fromColSlot[cn] = i
		}
		if fromAlias != "" {
			qName := fromAlias + "." + cn
			fromCols[qName] = struct{}{}
			if _, isT := targetQuals[fromAlias]; !isT {
				fromColSlot[qName] = i
			}
		}
	}

	resolveFromSlot := func(e Expr) (int, bool) {
		id, ok := e.(*IdentExpr)
		if !ok || id == nil {
			return -1, false
		}
		switch len(id.Parts) {
		case 1:
			if _, isT := targetColSet[id.Parts[0]]; isT {
				return -1, false
			}
			slot, ok := fromColSlot[id.Parts[0]]
			return slot, ok
		case 2:
			if _, isT := targetQuals[id.Parts[0]]; isT {
				return -1, false
			}
			slot, ok := fromColSlot[id.Parts[0]+"."+id.Parts[1]]
			return slot, ok
		default:
			return -1, false
		}
	}

	pkJoinWhere, guardConjuncts, okSplit := splitPureTargetPKJoinAndGuard(stmt.Where, stmt.Table, stmt.Alias, pkCol.Name, schemaColNames, fromCols)
	if !okSplit || len(guardConjuncts) > 1 {
		return 0, false, nil
	}

	// Parse pkJoinWhere: require a single target.pk = from.col equality.
	pkBin, isBin := pkJoinWhere.(*BinaryExpr)
	if !isBin || pkBin == nil || pkBin.Op != query.OpEq {
		return 0, false, nil
	}
	isTargetPKIdent := func(e Expr) bool {
		id, ok := e.(*IdentExpr)
		if !ok || id == nil {
			return false
		}
		switch len(id.Parts) {
		case 2:
			_, isT := targetQuals[id.Parts[0]]
			return isT && id.Parts[1] == pkCol.Name
		case 1:
			if _, collides := fromCols[id.Parts[0]]; collides {
				return false
			}
			return id.Parts[0] == pkCol.Name
		default:
			return false
		}
	}
	pkFromSlot := -1
	if isTargetPKIdent(pkBin.Left) {
		slot, ok := resolveFromSlot(pkBin.Right)
		if !ok {
			return 0, false, nil
		}
		pkFromSlot = slot
	} else if isTargetPKIdent(pkBin.Right) {
		slot, ok := resolveFromSlot(pkBin.Left)
		if !ok {
			return 0, false, nil
		}
		pkFromSlot = slot
	} else {
		return 0, false, nil
	}

	// Parse assignments: each must be target.col = target.col ± (from.col | int64 const).
	var (
		assignFromSlot   [directValuesMaxAssigns]int
		assignConstDelta [directValuesMaxAssigns]int64
		assignIsSub      [directValuesMaxAssigns]bool
	)
	rowColCopies := make([]collections.RowColumnDef, nAssign)
	var tmplOpsBuf [directValuesMaxAssigns]compiledUpdateOp
	tmplOps := tmplOpsBuf[:nAssign]
	for i, a := range stmt.Assignments {
		assignFromSlot[i] = -1
		if a.Column == "_id" || strings.IndexByte(a.Column, '.') >= 0 {
			return 0, false, nil
		}
		// Fail closed if an unqualified assignment LHS also exists in fromCols.
		if _, collides := fromCols[a.Column]; collides {
			return 0, false, nil
		}
		sc, ok := rowSchemaColumnByName(effSchema, a.Column)
		if !ok || sc.PrimaryKey || sc.GeneratedExpr != "" || !isSignedIntKind(TypeFromRowColumn(sc).Kind) {
			return 0, false, nil
		}
		if isColCoveredByUniqueTextOrVectorIndex(meta, sc.Name) {
			return 0, false, nil
		}
		for j := 0; j < i; j++ {
			if rowColCopies[j].Name == sc.Name {
				return 0, false, nil
			}
		}
		bin, ok := a.Value.(*BinaryExpr)
		if !ok || bin == nil || (bin.Op != query.OpAdd && bin.Op != query.OpSub) {
			return 0, false, nil
		}
		leftID, ok := bin.Left.(*IdentExpr)
		if !ok || leftID == nil {
			return 0, false, nil
		}
		leftMatch := false
		if len(leftID.Parts) == 1 && leftID.Parts[0] == a.Column {
			leftMatch = true
		} else if len(leftID.Parts) == 2 && leftID.Parts[1] == a.Column {
			_, leftMatch = targetQuals[leftID.Parts[0]]
		}
		if !leftMatch {
			return 0, false, nil
		}
		if slot, ok := resolveFromSlot(bin.Right); ok {
			assignFromSlot[i] = slot
		} else if c, ok := extractSimpleIntGuardConst(bin.Right, params); ok {
			if bin.Op == query.OpSub {
				if c == math.MinInt64 {
					return 0, false, nil
				}
				c = -c
			}
			assignConstDelta[i] = c
		} else {
			return 0, false, nil
		}
		assignIsSub[i] = bin.Op == query.OpSub
		rowColCopies[i] = sc
		tmplOps[i] = compiledUpdateOp{
			Path:     a.Column,
			Kind:     updateOpInc,
			DeltaI64: 1,
			RowCol:   &rowColCopies[i],
		}
	}
	if !isDeltaRebaseOpsEligible(tmplOps, nAssign, meta) {
		return 0, false, nil
	}

	// Parse optional single simple int guard.
	var (
		hasGuard      bool
		guardColName  string
		guardOp       query.BinaryOp
		guardAddSlot  = -1
		guardAddConst int64
		guardAddSub   bool
		guardRhsSlot  = -1
		guardRhsConst int64
	)
	if len(guardConjuncts) == 1 {
		rawGuard := guardConjuncts[0]
		if !guardRefsOnlyNativeScalarTargetCols(rawGuard, targetQuals, targetColSet, meta) ||
			guardExprHasJSONPath(rawGuard) ||
			exprReferencesUUIDTargetCol(rawGuard, targetQuals, targetColSet, meta) ||
			fromGuardHasUnsafeBindExpr(rawGuard, targetQuals, targetColSet) {
			return 0, false, nil
		}
		be, isBin := rawGuard.(*BinaryExpr)
		if !isBin || be == nil {
			return 0, false, nil
		}
		switch be.Op {
		case query.OpGte, query.OpGt, query.OpLte, query.OpLt, query.OpEq, query.OpNeq:
		default:
			return 0, false, nil
		}
		guardOp = be.Op
		if c, ok := extractSimpleIntGuardConst(be.Right, params); ok {
			guardRhsConst = c
		} else if s, ok := resolveFromSlot(be.Right); ok {
			guardRhsSlot = s
		} else {
			return 0, false, nil
		}
		if name, cok := matchSimpleIntGuardTargetCol(be.Left, targetQuals, targetColSet, effSchema); cok {
			guardColName = name
		} else {
			lhsBin, lIsBin := be.Left.(*BinaryExpr)
			if !lIsBin || lhsBin == nil || (lhsBin.Op != query.OpAdd && lhsBin.Op != query.OpSub) {
				return 0, false, nil
			}
			if name, cok := matchSimpleIntGuardTargetCol(lhsBin.Left, targetQuals, targetColSet, effSchema); cok {
				guardColName = name
				if c, ok := extractSimpleIntGuardConst(lhsBin.Right, params); ok {
					if lhsBin.Op == query.OpSub {
						if c == math.MinInt64 {
							return 0, false, nil
						}
						c = -c
					}
					guardAddConst = c
				} else if s, ok := resolveFromSlot(lhsBin.Right); ok {
					guardAddSlot = s
					guardAddSub = lhsBin.Op == query.OpSub
				} else {
					return 0, false, nil
				}
			} else if lhsBin.Op == query.OpAdd {
				if name, cok := matchSimpleIntGuardTargetCol(lhsBin.Right, targetQuals, targetColSet, effSchema); cok {
					guardColName = name
					if c, ok := extractSimpleIntGuardConst(lhsBin.Left, params); ok {
						guardAddConst = c
					} else if s, ok := resolveFromSlot(lhsBin.Left); ok {
						guardAddSlot = s
					} else {
						return 0, false, nil
					}
				} else {
					return 0, false, nil
				}
			} else {
				return 0, false, nil
			}
		}
		hasGuard = true
	}

	// Conservative memory budget check upfront using actual compiledUpdateOp
	// and per-row slice storage sizes so tight-memory queries fall back to the
	// general budget-enforcing join path.
	limit := qOpts.MaxMemoryBytes
	if limit <= 0 {
		limit = query.DefaultMaxMemoryBytes
	}
	preRowBytes, survMetaBytes, opsPerRowBytes := directValuesNonOpsPerRowBytes(nAssign, hasGuard)
	estPerRow := preRowBytes + survMetaBytes + opsPerRowBytes
	if int64(nRows) > limit/estPerRow {
		return 0, false, nil
	}
	valueStructSize := int64(unsafe.Sizeof(query.Value{}))
	if valueStructSize <= 0 || int64(nFromCols) > limit/valueStructSize {
		return 0, false, nil
	}
	valuesRowBase := 24 + int64(nFromCols)*valueStructSize
	if valuesRowBase > limit || int64(nRows) > limit/valuesRowBase {
		return 0, false, nil
	}

	// Track which VALUES columns are referenced so every unused column cell is
	// validated with evalSimpleValuesScalar (fails closed on out-of-bounds $N,
	// invalid unary ops like -'abc', -MinInt64 overflow, array literals, etc.).
	var usedColsMask uint64
	if nFromCols <= 64 {
		usedColsMask |= uint64(1) << uint(pkFromSlot)
		for i := 0; i < nAssign; i++ {
			if assignFromSlot[i] >= 0 {
				usedColsMask |= uint64(1) << uint(assignFromSlot[i])
			}
		}
		if hasGuard {
			if guardAddSlot >= 0 {
				usedColsMask |= uint64(1) << uint(guardAddSlot)
			}
			if guardRhsSlot >= 0 {
				usedColsMask |= uint64(1) << uint(guardRhsSlot)
			}
		}
	}

	// Validate enum columns once up front (every row targets the same columns).
	if err := validatePerRowUpdateOpsEnumColumns(ctx, mgr, stmt.Table, [][]compiledUpdateOp{tmplOps}); err != nil {
		return 0, true, err
	}

	// Single pass over VALUES: evaluate PK, deltas, optional guard, and unused cells.
	parsedRows, pooledOrigIdx, scratchH := getPooledDirectValuesScratch(nRows)
	defer putPooledDirectValuesScratch(scratchH)

	isAsc := true
	var prevPK int64
	var valuesBytes int64
	for ri, row := range vals {
		if ri&255 == 0 {
			if cErr := ctx.Err(); cErr != nil {
				return 0, true, cErr
			}
		}
		if len(row) != nFromCols {
			return 0, false, nil
		}
		if valuesRowBase > limit-valuesBytes {
			return 0, false, nil
		}
		valuesBytes += valuesRowBase
		if nFromCols <= 64 {
			allUsed := (uint64(1) << uint(nFromCols)) - 1
			if nFromCols == 64 {
				allUsed = ^uint64(0)
			}
			if unused := allUsed &^ usedColsMask; unused != 0 {
				for c := 0; c < nFromCols; c++ {
					if unused&(uint64(1)<<uint(c)) != 0 {
						uv, ok := evalSimpleValuesScalar(row[c], params)
						if !ok {
							return 0, false, nil
						}
						dyn := estimateValueDynamicBytes(uv)
						if dyn > limit-valuesBytes {
							return 0, false, nil
						}
						valuesBytes += dyn
					}
				}
			}
		} else {
			for c := 0; c < nFromCols; c++ {
				if c == pkFromSlot || c == guardAddSlot || c == guardRhsSlot || slices.Contains(assignFromSlot[:nAssign], c) {
					continue
				}
				uv, ok := evalSimpleValuesScalar(row[c], params)
				if !ok {
					return 0, false, nil
				}
				dyn := estimateValueDynamicBytes(uv)
				if dyn > limit-valuesBytes {
					return 0, false, nil
				}
				valuesBytes += dyn
			}
		}

		pkVal, ok := evalSimpleValuesScalar(row[pkFromSlot], params)
		if !ok || pkVal.Kind != query.KindInt64 {
			return 0, false, nil
		}
		pk := pkVal.I64
		if ri > 0 {
			if pk == prevPK {
				return 0, false, nil
			}
			if pk < prevPK {
				isAsc = false
			}
		}
		prevPK = pk

		pr := directValuesParsedRow{pk: pk}
		for i := 0; i < nAssign; i++ {
			if slot := assignFromSlot[i]; slot >= 0 {
				dv, ok := evalSimpleValuesScalar(row[slot], params)
				if !ok || dv.Kind != query.KindInt64 {
					return 0, false, nil
				}
				if assignIsSub[i] {
					if dv.I64 == math.MinInt64 {
						return 0, false, nil
					}
					pr.deltas[i] = -dv.I64
				} else {
					pr.deltas[i] = dv.I64
				}
			} else {
				pr.deltas[i] = assignConstDelta[i]
			}
		}
		if hasGuard {
			add := guardAddConst
			if guardAddSlot >= 0 {
				av, ok := evalSimpleValuesScalar(row[guardAddSlot], params)
				if !ok || av.Kind != query.KindInt64 {
					return 0, false, nil
				}
				if guardAddSub {
					if av.I64 == math.MinInt64 {
						return 0, false, nil
					}
					add = -av.I64
				} else {
					add = av.I64
				}
			}
			rhs := guardRhsConst
			if guardRhsSlot >= 0 {
				rv, ok := evalSimpleValuesScalar(row[guardRhsSlot], params)
				if !ok || rv.Kind != query.KindInt64 {
					return 0, false, nil
				}
				rhs = rv.I64
			}
			pr.guard = sqlSimpleIntGuard{op: guardOp, addend: add, rhs: rhs}
		}
		parsedRows[ri] = pr
	}

	if !isAsc {
		slices.SortFunc(parsedRows, func(a, b directValuesParsedRow) int {
			if a.pk < b.pk {
				return -1
			}
			if a.pk > b.pk {
				return 1
			}
			return 0
		})
		for i := 1; i < nRows; i++ {
			if parsedRows[i].pk == parsedRows[i-1].pk {
				return 0, false, nil
			}
		}
	}

	// Encode sorted 16-byte ordered PK IDs into pooled <=64 KiB chunks.
	const maxChunkBytes = 64 << 10
	candIDs, candIDsH := getPooledMatchedIDs(nRows)
	defer func() {
		if candIDsH != nil {
			*candIDsH = candIDs
			putPooledMatchedIDs(candIDsH)
		}
	}()
	var idChunks []*[]byte
	defer func() {
		if len(idChunks) > 0 {
			putPooledIDChunks(idChunks)
		}
	}()
	{
		needBytes := nRows * 16
		firstCap := needBytes
		if firstCap > maxChunkBytes {
			firstCap = maxChunkBytes
		}
		chunk, chH := getPooledIDChunk(firstCap)
		if chH != nil {
			idChunks = append(idChunks, chH)
		}
		var hexBuf [16]byte
		for i := 0; i < nRows; i++ {
			if len(chunk)+16 > cap(chunk) {
				remBytes := (nRows - i) * 16
				cCap := remBytes
				if cCap > maxChunkBytes {
					cCap = maxChunkBytes
				}
				chunk, chH = getPooledIDChunk(cCap)
				if chH != nil {
					idChunks = append(idChunks, chH)
				}
			}
			start := len(chunk)
			chunk = append(chunk, encodeInt64PKIDInto(&hexBuf, parsedRows[i].pk)...)
			candIDs = append(candIDs, chunk[start:start+16:start+16])
		}
	}

	// Fail closed BEFORE scanning if this transaction holds exclusive row locks
	// on any candidate key, avoiding unnecessary sorted scan and locked-read
	// overlay copies.
	if tx.HasRowLocks() && tx.HasAnyExclusiveRowLock(stmt.Table, candIDs) {
		return 0, false, nil
	}

	// Reserve actual parsed/ID/overlay/update-op storage and any excess VALUES
	// payload bytes BEFORE acquiring parallel batch worker tokens so no early
	// fallback return can leak activeBatchReadWorkers.
	parsedRowSize := int64(unsafe.Sizeof(directValuesParsedRow{}))
	valuesExtra := valuesBytes - int64(nRows)*parsedRowSize
	if valuesExtra < 0 {
		valuesExtra = 0
	}
	baseReserve := int64(nRows) * estPerRow
	if valuesExtra > limit-baseReserve {
		return 0, false, nil
	}
	rawBudgetLimit := limit - (baseReserve + valuesExtra)
	var survRawBytes int64

	// Single VisitSortedBatch / RunSortedBatchRanges scan: filter by optional
	// simple int guard inline and capture surviving raw docs directly.
	var baseProj *collections.RowFieldProjector
	var guardPath string
	if hasGuard {
		guardPath = escapeRowFieldProjectorPath(guardColName)
		if format == collections.DocumentFormatTemplateV1 {
			p, pErr := col.NewRowFieldProjector([]string{guardPath}, collections.RowFieldProjectorOptions{})
			if pErr != nil {
				return 0, true, pErr
			}
			baseProj = p
			defer func() { _ = baseProj.Close() }()
		}
	}

	workers := 0
	if nRows >= collections.SortedBatchParallelMinIDs {
		workers = collections.AcquireSortedBatchWorkers(nRows)
		if workers > 0 {
			defer collections.ReleaseSortedBatchWorkers(workers)
		}
	}

	var (
		survIDs      [][]byte
		survIDsH     *[][]byte
		survRawDocs  [][]byte
		survRawDocsH *[][]byte
		survOrigIdx  []int
		rawDocChunks []*[]byte
		fallbackNeed atomic.Bool
	)
	defer func() {
		if survIDsH != nil {
			*survIDsH = survIDs
			putPooledMatchedIDs(survIDsH)
		}
		if survRawDocsH != nil {
			*survRawDocsH = survRawDocs
			putPooledMatchedIDs(survRawDocsH)
		}
		if len(rawDocChunks) > 0 {
			releaseDirectValuesRawDocChunks(rawDocChunks)
		}
	}()

	if workers > 1 {
		sortedBatchParallelBatches.Add(1)
		sortedBatchParallelWorkers.Add(int64(workers))

		var projs []*collections.RowFieldProjector
		if baseProj != nil {
			projs = make([]*collections.RowFieldProjector, workers)
			projs[0] = baseProj
			defer func() {
				for i := 1; i < workers; i++ {
					if projs[i] != nil {
						_ = projs[i].Close()
					}
				}
			}()
			for i := 1; i < workers; i++ {
				cp, cErr := baseProj.Clone()
				if cErr != nil {
					return 0, true, cErr
				}
				projs[i] = cp
			}
		}

		partIDs := make([][][]byte, workers)
		partDocs := make([][][]byte, workers)
		partIdxs := make([][]int, workers)
		partHandles := make([]*directValuesWorkerScratch, workers)
		partRawChunks := make([][]*[]byte, workers)
		var parRawBytes atomic.Int64

		defer func() {
			for w := range partHandles {
				if h := partHandles[w]; h != nil {
					putDirectValuesWorkerScratch(h)
					partHandles[w] = nil
				}
			}
			for w := range partRawChunks {
				if len(partRawChunks[w]) > 0 {
					releaseDirectValuesRawDocChunks(partRawChunks[w])
				}
			}
		}()

		scanErr := tx.RunSortedBatchRanges(ctx, stmt.Table, candIDs, workers, func(workerID, start, end int, readSub func([]byte, func(int, []byte, []byte, bool) error) error) error {
			nPart := end - start
			ws := getDirectValuesWorkerScratch(nPart)
			pIDs := ws.ids
			pDocs := ws.docs
			pIdxs := ws.idxs
			defer func() {
				ws.ids = pIDs
				ws.docs = pDocs
				ws.idxs = pIdxs
				partHandles[workerID] = ws
			}()
			var (
				pChunks    []*[]byte
				rawChunk   []byte
				nextRawCap = 4 << 10
				rawBuf     [512]byte
				scalars    [1]collections.ProjectedScalar
				proj       *collections.RowFieldProjector
			)
			if projs != nil {
				proj = projs[workerID]
			}
			copyRaw := func(src []byte) ([]byte, bool) {
				if len(src) == 0 {
					return nil, true
				}
				if len(src) > 16<<10 {
					if !tryReserveAtomicBytes(&parRawBytes, rawBudgetLimit, int64(len(src))) {
						return nil, false
					}
					return append([]byte(nil), src...), true
				}
				if len(rawChunk)+len(src) > cap(rawChunk) {
					cCap := nextRawCap
					if cCap < len(src) {
						cCap = len(src)
					}
					_, chunkCap := sqlPatchDocSlabPoolBucket(cCap)
					if !tryReserveAtomicBytes(&parRawBytes, rawBudgetLimit, int64(chunkCap)) {
						_, minCap := sqlPatchDocSlabPoolBucket(len(src))
						if minCap >= chunkCap || !tryReserveAtomicBytes(&parRawBytes, rawBudgetLimit, int64(minCap)) {
							return nil, false
						}
						chunkCap = minCap
					}
					h := acquireSQLPatchDocSlabChunk(chunkCap)
					pChunks = append(pChunks, h)
					rawChunk = (*h)[:0]
					if nextRawCap < maxChunkBytes {
						nextRawCap *= 4
						if nextRawCap > maxChunkBytes {
							nextRawCap = maxChunkBytes
						}
					}
				}
				off := len(rawChunk)
				rawChunk = append(rawChunk, src...)
				return rawChunk[off : off+len(src) : off+len(src)], true
			}

			rErr := readSub(rawBuf[:0], func(localIdx int, id, doc []byte, found bool) error {
				if fallbackNeed.Load() {
					return nil
				}
				if localIdx&255 == 0 {
					if cErr := ctx.Err(); cErr != nil {
						return cErr
					}
				}
				if !found || doc == nil {
					return nil
				}
				globalIdx := start + localIdx
				if hasGuard {
					var matched, gHandled bool
					if format == collections.DocumentFormatJSON {
						matched, gHandled = tryFastFlatJSONSimpleIntGuard(doc, guardColName, parsedRows[globalIdx].guard)
					} else {
						pOK, pErr := proj.Extract(doc, scalars[:])
						if pErr != nil || !pOK {
							fallbackNeed.Store(true)
							return nil
						}
						matched, gHandled = evalSimpleIntGuardScalar(parsedRows[globalIdx].guard, scalars[0])
					}
					if !gHandled {
						fallbackNeed.Store(true)
						return nil
					}
					if !matched {
						return nil
					}
				}
				copied, ok := copyRaw(doc)
				if !ok {
					fallbackNeed.Store(true)
					return nil
				}
				pIDs = append(pIDs, id)
				pDocs = append(pDocs, copied)
				pIdxs = append(pIdxs, globalIdx)
				return nil
			})
			partIDs[workerID] = pIDs
			partDocs[workerID] = pDocs
			partIdxs[workerID] = pIdxs
			partRawChunks[workerID] = pChunks
			return rErr
		})
		if scanErr != nil {
			return 0, true, scanErr
		}
		if fallbackNeed.Load() {
			return 0, false, nil
		}
		totalSurv := 0
		for w := 0; w < workers; w++ {
			totalSurv += len(partIDs[w])
		}
		if totalSurv == 0 {
			return 0, true, nil
		}
		survRawBytes = parRawBytes.Load()
		survIDs, survIDsH = getPooledMatchedIDs(totalSurv)
		survRawDocs, survRawDocsH = getPooledMatchedIDs(totalSurv)
		survOrigIdx = pooledOrigIdx[:0]
		for w := 0; w < workers; w++ {
			survIDs = append(survIDs, partIDs[w]...)
			survRawDocs = append(survRawDocs, partDocs[w]...)
			survOrigIdx = append(survOrigIdx, partIdxs[w]...)
			if len(partRawChunks[w]) > 0 {
				rawDocChunks = append(rawDocChunks, partRawChunks[w]...)
				partRawChunks[w] = nil
			}
		}
	} else {
		survIDs, survIDsH = getPooledMatchedIDs(nRows)
		survRawDocs, survRawDocsH = getPooledMatchedIDs(nRows)
		survOrigIdx = pooledOrigIdx[:0]

		var (
			rawBuf       []byte
			rawBufHandle *[]byte
		)
		if v := loadRowsRawBufPool.Get(); v != nil {
			if h, ok := v.(*[]byte); ok {
				rawBufHandle = h
				rawBuf = (*h)[:0]
			}
		}
		if rawBuf == nil {
			rawBuf = make([]byte, 0, 512)
		}
		defer func() {
			if cap(rawBuf) == 0 || cap(rawBuf) > maxPooledLoadRowsRawBufCap {
				return
			}
			if rawBufHandle == nil {
				b := rawBuf[:0]
				rawBufHandle = &b
			} else {
				*rawBufHandle = rawBuf[:0]
			}
			loadRowsRawBufPool.Put(rawBufHandle)
		}()

		var (
			rawChunk   []byte
			nextRawCap = 4 << 10
			rawBytes   int64
			scalars    [1]collections.ProjectedScalar
			needFB     bool
		)
		copyRaw := func(src []byte) ([]byte, bool) {
			if len(src) == 0 {
				return nil, true
			}
			if len(src) > 16<<10 {
				if int64(len(src)) > rawBudgetLimit-rawBytes {
					return nil, false
				}
				rawBytes += int64(len(src))
				return append([]byte(nil), src...), true
			}
			if len(rawChunk)+len(src) > cap(rawChunk) {
				cCap := nextRawCap
				if cCap < len(src) {
					cCap = len(src)
				}
				_, chunkCap := sqlPatchDocSlabPoolBucket(cCap)
				if int64(chunkCap) > rawBudgetLimit-rawBytes {
					_, minCap := sqlPatchDocSlabPoolBucket(len(src))
					if minCap >= chunkCap || int64(minCap) > rawBudgetLimit-rawBytes {
						return nil, false
					}
					chunkCap = minCap
				}
				rawBytes += int64(chunkCap)
				h := acquireSQLPatchDocSlabChunk(chunkCap)
				rawDocChunks = append(rawDocChunks, h)
				rawChunk = (*h)[:0]
				if nextRawCap < maxChunkBytes {
					nextRawCap *= 4
					if nextRawCap > maxChunkBytes {
						nextRawCap = maxChunkBytes
					}
				}
			}
			off := len(rawChunk)
			rawChunk = append(rawChunk, src...)
			return rawChunk[off : off+len(src) : off+len(src)], true
		}

		scanErr := tx.VisitSortedBatch(stmt.Table, candIDs, rawBuf[:0], func(i int, id, doc []byte, found bool) error {
			if needFB {
				return nil
			}
			if i&255 == 0 {
				if cErr := ctx.Err(); cErr != nil {
					return cErr
				}
			}
			if cap(doc) > cap(rawBuf) && cap(doc) <= maxPooledLoadRowsRawBufCap {
				rawBuf = doc[:0]
			}
			if !found || doc == nil {
				return nil
			}
			if hasGuard {
				var matched, gHandled bool
				if format == collections.DocumentFormatJSON {
					matched, gHandled = tryFastFlatJSONSimpleIntGuard(doc, guardColName, parsedRows[i].guard)
				} else {
					pOK, pErr := baseProj.Extract(doc, scalars[:])
					if pErr != nil || !pOK {
						needFB = true
						return nil
					}
					matched, gHandled = evalSimpleIntGuardScalar(parsedRows[i].guard, scalars[0])
				}
				if !gHandled {
					needFB = true
					return nil
				}
				if !matched {
					return nil
				}
			}
			copied, ok := copyRaw(doc)
			if !ok {
				needFB = true
				return nil
			}
			survIDs = append(survIDs, id)
			survRawDocs = append(survRawDocs, copied)
			survOrigIdx = append(survOrigIdx, i)
			return nil
		})
		if scanErr != nil {
			return 0, true, scanErr
		}
		if needFB {
			return 0, false, nil
		}
		if len(survIDs) == 0 {
			return 0, true, nil
		}
		survRawBytes = rawBytes
	}

	// Build pooled per-row compiledUpdateOp slices and optional simpleIntGuards.
	nSurv := len(survIDs)
	poolDeltaOps := canAttachTxUpdateOpsLease(conn, tx)

	var (
		deltaLease updateOpsLease
		opsSlab    []compiledUpdateOp
		firstSlab  *pooledUpdateOpsSlab
		allOps     [][]compiledUpdateOp
	)
	keepDeltaLease := false
	defer func() {
		if !keepDeltaLease {
			deltaLease.release()
		}
	}()
	if nSurv > 0 {
		nonOpsUsed := int64(nRows)*preRowBytes + valuesExtra + int64(nSurv)*survMetaBytes + survRawBytes
		opsBudget := memBudget{limit: limit, used: nonOpsUsed}
		opsSlab, firstSlab = acquireUpdateOpsSlabForBudget(&opsBudget, nSurv, nAssign, poolDeltaOps)
		if opsSlab == nil {
			return 0, false, nil
		}
		deltaLease.add(firstSlab)
		if poolDeltaOps && firstSlab != nil && nSurv <= cap(firstSlab.buf) {
			if cap(firstSlab.rowSlices) < nSurv {
				firstSlab.rowSlices = make([][]compiledUpdateOp, nSurv)
			} else {
				firstSlab.rowSlices = firstSlab.rowSlices[:nSurv]
			}
			firstSlab.usedRows = nSurv
			allOps = firstSlab.rowSlices[:nSurv:nSurv]
		} else {
			allOps = make([][]compiledUpdateOp, nSurv)
		}
		pos := 0
		for si, origIdx := range survOrigIdx {
			pr := &parsedRows[origIdx]
			rowOps := opsSlab[pos : pos+nAssign : pos+nAssign]
			pos += nAssign
			for aIdx, a := range stmt.Assignments {
				rowOps[aIdx] = compiledUpdateOp{
					Path:     a.Column,
					Kind:     updateOpInc,
					DeltaI64: pr.deltas[aIdx],
					RowCol:   &rowColCopies[aIdx],
				}
			}
			allOps[si] = rowOps
		}
	}

	var (
		guardSpec           *sqlRCGuardSpec
		pooledSimpleGuardsH *[]sqlSimpleIntGuard
		keepSimpleGuardsH   bool
	)
	defer func() {
		if !keepSimpleGuardsH && pooledSimpleGuardsH != nil {
			putPooledSimpleIntGuards(pooledSimpleGuardsH)
		}
	}()
	if hasGuard {
		var guards []sqlSimpleIntGuard
		if poolDeltaOps {
			guards, pooledSimpleGuardsH = getPooledSimpleIntGuards(nSurv)
		} else {
			guards = make([]sqlSimpleIntGuard, nSurv)
		}
		for si, origIdx := range survOrigIdx {
			guards[si] = parsedRows[origIdx].guard
		}
		guardSpec = &sqlRCGuardSpec{
			ctx:              context.WithoutCancel(ctx),
			col:              col,
			meta:             meta,
			tableName:        stmt.Table,
			alias:            stmt.Alias,
			qOpts:            qOpts,
			simpleIntCol:     guardPath,
			simpleIntColName: guardColName,
			simpleIntGuards:  guards,
		}
	}

	// Transfer only commit-time referenced buffers (target IDs, update ops,
	// simpleIntGuards) to tx post-commit/post-abort cleanup BEFORE staging
	// rebase closures. Preloaded raw documents (survRawDocsH, rawDocChunks,
	// and partRawChunks) are never retained past StageReadCommittedRebaseBatchIndexedWithPreloadedDocs
	// and remain statement-owned so defer releases them immediately after staging.
	if poolDeltaOps {
		if !deltaLease.isEmpty() {
			attachTxUpdateOpsLease(tx, deltaLease)
			keepDeltaLease = true
		}
		if pooledSimpleGuardsH != nil {
			attachTxSimpleIntGuards(tx, pooledSimpleGuardsH)
			keepSimpleGuardsH = true
		}
		if survIDsH != nil {
			*survIDsH = survIDs
		}
		attachTxJoinResultBuffers(tx, &multiDMLJoinResult{
			pooledMatchedIDs: survIDsH,
			pooledIDChunks:   idChunks,
		})
		survIDsH = nil
		idChunks = nil
	} else {
		// Unattached path: intentionally detach commit-retained handles for GC
		// without returning slices to pools while rebase closures retain references.
		keepDeltaLease = true
		keepSimpleGuardsH = true
		survIDsH = nil
		idChunks = nil
	}

	aff, sErr := stageDeltaRebasesWithDocs(survIDs, survRawDocs, nil, allOps, guardSpec)
	return aff, true, sErr
}
