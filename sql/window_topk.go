package sql

import (
	"context"
	"fmt"
	"math"
	"sort"
	"strings"
	"unsafe"

	"treedb.dev/query"
)

// rowNumberTopKHint instructs evalSelectWithModeHint to replace full window
// materialization + sort with a bounded per-partition max-heap of size maxRN
// when the sole window function is ROW_NUMBER() OVER (...) and the outer query
// enforces rn <= maxRN (or rn < maxRN+1 / rn = 1 / rn BETWEEN lo AND maxRN).
type rowNumberTopKHint struct {
	rnColName string // exposed column name in inner SELECT (or renamed alias)
	rnColIdx  int    // 0-based projection ordinal in inner SELECT (-1 if unknown)
	maxRN     int    // maximum row number that can survive the outer predicate (>= 0)
}

func exprIsPureDeterministicWindowKey(e Expr) bool {
	if e == nil {
		return false
	}
	switch n := e.(type) {
	case *IdentExpr, *LiteralExpr:
		return true
	case *FuncExpr:
		if n.Distinct || len(n.OrderBy) > 0 || len(n.WithinGroup) > 0 {
			return false
		}
		if strings.EqualFold(n.Name, "COUNT") {
			if n.Star {
				return len(n.Args) == 0
			}
			for _, a := range n.Args {
				if !exprIsPureDeterministicWindowKey(a) {
					return false
				}
			}
			return true
		}
		return false
	default:
		return false
	}
}

func isSimpleRowNumberWindow(we *WindowExpr) bool {
	if we == nil || we.Func == nil || we.Over == nil {
		return false
	}
	if !strings.EqualFold(we.Func.Name, "ROW_NUMBER") || we.Func.Star || len(we.Func.Args) != 0 {
		return false
	}
	if we.Over.Frame != nil {
		return false
	}
	for _, pe := range we.Over.PartitionBy {
		if !exprIsPureDeterministicWindowKey(pe) {
			return false
		}
	}
	for _, ob := range we.Over.OrderBy {
		if !exprIsPureDeterministicWindowKey(ob.Expr) {
			return false
		}
	}
	return true
}

func exprHasWindow(e Expr) bool {
	found := false
	_, _, _ = transformExpr(e, func(cur Expr) (Expr, bool, bool, error) {
		if found {
			return cur, false, false, nil
		}
		if _, ok := cur.(*WindowExpr); ok {
			found = true
			return cur, false, false, nil
		}
		return cur, false, true, nil
	})
	return found
}

func orderByHasWindow(items []OrderByItem) bool {
	for _, ob := range items {
		if exprHasWindow(ob.Expr) {
			return true
		}
	}
	return false
}

func exprIsNonFallibleForTopK(e Expr) bool {
	if e == nil {
		return true
	}
	switch n := e.(type) {
	case *LiteralExpr, *ParamExpr, *IdentExpr:
		return true
	case *UnaryExpr:
		switch n.Op {
		case query.OpNot, query.OpIsNull, query.OpIsNotNull:
			return exprIsNonFallibleForTopK(n.Child)
		}
		return false
	case *BinaryExpr:
		switch n.Op {
		case query.OpAnd, query.OpOr,
			query.OpEq, query.OpNeq, query.OpLt, query.OpLte, query.OpGt, query.OpGte,
			query.OpIsDistinctFrom, query.OpIsNotDistinctFrom:
			return exprIsNonFallibleForTopK(n.Left) && exprIsNonFallibleForTopK(n.Right)
		}
		return false
	case *BetweenExpr:
		return exprIsNonFallibleForTopK(n.Child) && exprIsNonFallibleForTopK(n.Low) && exprIsNonFallibleForTopK(n.High)
	case *InExpr:
		if !exprIsNonFallibleForTopK(n.Child) {
			return false
		}
		for _, item := range n.List {
			if !exprIsNonFallibleForTopK(item) {
				return false
			}
		}
		return true
	case *LikeExpr:
		return exprIsNonFallibleForTopK(n.Child) && exprIsNonFallibleForTopK(n.Pattern)
	case *CaseExpr:
		if !exprIsNonFallibleForTopK(n.Operand) || !exprIsNonFallibleForTopK(n.Else) {
			return false
		}
		for _, w := range n.Whens {
			if !exprIsNonFallibleForTopK(w.Cond) || !exprIsNonFallibleForTopK(w.Result) {
				return false
			}
		}
		return true
	case *FuncExpr:
		if n.Distinct || len(n.OrderBy) > 0 || len(n.WithinGroup) > 0 {
			return false
		}
		switch strings.ToUpper(n.Name) {
		case "COUNT":
			if n.Star {
				return len(n.Args) == 0
			}
			for _, a := range n.Args {
				if !exprIsNonFallibleForTopK(a) {
					return false
				}
			}
			return true
		case "COALESCE", "LOWER", "UPPER", "TRIM", "BTRIM", "LTRIM", "RTRIM", "LENGTH", "CHAR_LENGTH":
			if n.Star {
				return false
			}
			for _, a := range n.Args {
				if !exprIsNonFallibleForTopK(a) {
					return false
				}
			}
			return true
		}
		return false
	default:
		return false
	}
}

func countCTERefsInExpr(e Expr, name string) int {
	if e == nil || name == "" {
		return 0
	}
	count := 0
	switch n := e.(type) {
	case *SubqueryExpr:
		count += countCTERefsInSelect(n.Query, name)
	case *InSubqueryExpr:
		count += countCTERefsInExpr(n.Child, name)
		count += countCTERefsInSelect(n.Query, name)
	case *ExistsExpr:
		count += countCTERefsInSelect(n.Query, name)
	case *resolvedInSubqueryExpr:
		count += countCTERefsInExpr(n.Child, name)
	case *resolvedExistsExpr:
		for _, oe := range n.OuterExprs {
			count += countCTERefsInExpr(oe, name)
		}
	case *resolvedScalarAggSubqueryExpr:
		for _, oe := range n.OuterExprs {
			count += countCTERefsInExpr(oe, name)
		}
	case *BinaryExpr:
		count += countCTERefsInExpr(n.Left, name)
		count += countCTERefsInExpr(n.Right, name)
	case *UnaryExpr:
		count += countCTERefsInExpr(n.Child, name)
	case *BetweenExpr:
		count += countCTERefsInExpr(n.Child, name)
		count += countCTERefsInExpr(n.Low, name)
		count += countCTERefsInExpr(n.High, name)
	case *InExpr:
		count += countCTERefsInExpr(n.Child, name)
		for _, item := range n.List {
			count += countCTERefsInExpr(item, name)
		}
	case *LikeExpr:
		count += countCTERefsInExpr(n.Child, name)
		count += countCTERefsInExpr(n.Pattern, name)
	case *JSONPathExpr:
		count += countCTERefsInExpr(n.Target, name)
	case *FuncExpr:
		for _, a := range n.Args {
			count += countCTERefsInExpr(a, name)
		}
		for _, ob := range n.OrderBy {
			count += countCTERefsInExpr(ob.Expr, name)
		}
		for _, ob := range n.WithinGroup {
			count += countCTERefsInExpr(ob.Expr, name)
		}
	case *CastExpr:
		count += countCTERefsInExpr(n.Expr, name)
	case *ArrayExpr:
		for _, elem := range n.Elements {
			count += countCTERefsInExpr(elem, name)
		}
	case *SubscriptExpr:
		count += countCTERefsInExpr(n.Target, name)
		count += countCTERefsInExpr(n.Index, name)
	case *CaseExpr:
		count += countCTERefsInExpr(n.Operand, name)
		count += countCTERefsInExpr(n.Else, name)
		for _, w := range n.Whens {
			count += countCTERefsInExpr(w.Cond, name)
			count += countCTERefsInExpr(w.Result, name)
		}
	case *WindowExpr:
		count += countCTERefsInExpr(n.Func, name)
		if n.Over != nil {
			for _, pe := range n.Over.PartitionBy {
				count += countCTERefsInExpr(pe, name)
			}
			for _, ob := range n.Over.OrderBy {
				count += countCTERefsInExpr(ob.Expr, name)
			}
			if n.Over.Frame != nil {
				count += countCTERefsInExpr(n.Over.Frame.Start.Offset, name)
				count += countCTERefsInExpr(n.Over.Frame.End.Offset, name)
			}
		}
	}
	return count
}

func countCTERefsInJoin(j *JoinClause, name string) int {
	if j == nil || name == "" {
		return 0
	}
	count := 0
	if j.Subquery != nil {
		count += countCTERefsInSelect(j.Subquery, name)
	} else if j.TableFunc != nil {
		if j.TableFunc.JSONTable != nil {
			// Conservatively fail closed on JSON_TABLE expressions.
			count += 2
		}
		for _, a := range j.TableFunc.Args {
			count += countCTERefsInExpr(a, name)
		}
	} else if strings.EqualFold(j.Table, name) {
		count++
	}
	count += countCTERefsInExpr(j.OnExpr, name)
	return count
}

func countCTERefsInSelect(stmt *SelectStmt, name string) int {
	if stmt == nil || name == "" {
		return 0
	}
	count := 0
	for _, c := range stmt.With {
		if c != nil {
			count += countCTERefsInSelect(c.Query, name)
		}
	}
	if stmt.From.Subquery != nil {
		count += countCTERefsInSelect(stmt.From.Subquery, name)
	} else if stmt.From.TableFunc != nil {
		if stmt.From.TableFunc.JSONTable != nil {
			count += 2
		}
		for _, a := range stmt.From.TableFunc.Args {
			count += countCTERefsInExpr(a, name)
		}
	} else if strings.EqualFold(stmt.From.Name, name) {
		count++
	}
	if stmt.Unnest != nil {
		count += countCTERefsInExpr(stmt.Unnest.PathIdent, name)
	}
	count += countCTERefsInJoin(stmt.Join, name)
	for _, ej := range stmt.ExtraJoins {
		count += countCTERefsInJoin(ej, name)
	}
	for _, item := range stmt.Select {
		if !item.Star {
			count += countCTERefsInExpr(item.Expr, name)
		}
	}
	for _, row := range stmt.Values {
		for _, e := range row {
			count += countCTERefsInExpr(e, name)
		}
	}
	count += countCTERefsInExpr(stmt.Where, name)
	for _, g := range stmt.GroupBy {
		count += countCTERefsInExpr(g, name)
	}
	count += countCTERefsInExpr(stmt.Having, name)
	for _, ob := range stmt.OrderBy {
		count += countCTERefsInExpr(ob.Expr, name)
	}
	count += countCTERefsInExpr(stmt.Limit, name)
	count += countCTERefsInExpr(stmt.Offset, name)
	if stmt.setOp != nil {
		for _, br := range stmt.setOp.branches {
			count += countCTERefsInSelect(br.rhs, name)
		}
		for _, ob := range stmt.setOp.orderBy {
			count += countCTERefsInExpr(ob.Expr, name)
		}
		count += countCTERefsInExpr(stmt.setOp.limit, name)
		count += countCTERefsInExpr(stmt.setOp.offset, name)
	}
	if stmt.recursive != nil {
		count += countCTERefsInSelect(stmt.recursive.term, name)
	}
	return count
}

// rnIdentMatches reports whether e resolves via outerSchema.resolveIdentParts
// directly to the exact window slot rnIdx with no JSON sub-path.
func rnIdentMatches(e Expr, outerSchema *memTable, rnIdx int) bool {
	id, ok := e.(*IdentExpr)
	if !ok || outerSchema == nil || rnIdx < 0 {
		return false
	}
	slot, subParts, found := outerSchema.resolveIdentParts(id)
	return found && slot == rnIdx && len(subParts) == 0
}

func clampInt64ToMaxRN(v int64) int {
	if v <= 0 {
		return 0
	}
	if v > math.MaxInt {
		return math.MaxInt
	}
	return int(v)
}

// extractRowNumberMaxRN inspects top-level AND conjuncts of where for strict
// upper bounds on the window column rnIdx resolved against outerSchema
// (`rn = k`, `rn <= k`, `rn < k`, `rn BETWEEN a AND b`, and reversed literal
// forms). It never descends into OR or NOT.
func extractRowNumberMaxRN(where Expr, outerSchema *memTable, rnIdx int, params []ParamValue) (int, bool) {
	if where == nil || outerSchema == nil || rnIdx < 0 {
		return 0, false
	}
	switch n := where.(type) {
	case *BinaryExpr:
		if n.Op == query.OpAnd {
			lm, lok := extractRowNumberMaxRN(n.Left, outerSchema, rnIdx, params)
			if lok {
				if exprIsNonFallibleForTopK(n.Left) {
					if rm, rok := extractRowNumberMaxRN(n.Right, outerSchema, rnIdx, params); rok && rm < lm {
						return rm, true
					}
				}
				return lm, true
			}
			// Only push down a bound from the right operand when all preceding
			// left-side conjuncts are provably non-fallible so pruning never
			// suppresses errors raised before the rank predicate runs.
			if exprIsNonFallibleForTopK(n.Left) {
				return extractRowNumberMaxRN(n.Right, outerSchema, rnIdx, params)
			}
			return 0, false
		}
		if rnIdentMatches(n.Left, outerSchema, rnIdx) {
			if v, ok := qrdEvalConstInt64(n.Right, params); ok {
				switch n.Op {
				case query.OpEq, query.OpLte:
					return clampInt64ToMaxRN(v), true
				case query.OpLt:
					if v <= 1 {
						return 0, true
					}
					return clampInt64ToMaxRN(v - 1), true
				}
			}
		}
		if rnIdentMatches(n.Right, outerSchema, rnIdx) {
			if v, ok := qrdEvalConstInt64(n.Left, params); ok {
				switch n.Op {
				case query.OpEq, query.OpGte:
					return clampInt64ToMaxRN(v), true
				case query.OpGt:
					if v <= 1 {
						return 0, true
					}
					return clampInt64ToMaxRN(v - 1), true
				}
			}
		}
	case *BetweenExpr:
		if !n.Negated && rnIdentMatches(n.Child, outerSchema, rnIdx) &&
			exprIsNonFallibleForTopK(n.Low) && exprIsNonFallibleForTopK(n.High) {
			if hi, ok := qrdEvalConstInt64(n.High, params); ok {
				return clampInt64ToMaxRN(hi), true
			}
		}
	}
	return 0, false
}

// matchSingleRowNumberSubquery checks whether sub is a SELECT whose sole
// window function is a top-level ROW_NUMBER() OVER (...) column and outerWhere
// enforces an upper bound `rn <= K` (or `< K`, `= 1`, etc.).
func matchSingleRowNumberSubquery(
	sub *SelectStmt,
	outerWhere Expr,
	outerAlias, outerTableName string,
	colAliases []string,
	params []ParamValue,
) (*rowNumberTopKHint, bool) {
	if sub == nil || outerWhere == nil {
		return nil, false
	}
	if sub.Distinct || sub.Limit != nil || sub.Offset != nil || sub.setOp != nil || sub.recursive != nil || sub.Values != nil {
		return nil, false
	}
	if exprHasWindow(sub.Where) || exprHasWindow(sub.Having) || orderByHasWindow(sub.OrderBy) {
		return nil, false
	}
	for _, g := range sub.GroupBy {
		if exprHasWindow(g) {
			return nil, false
		}
	}
	// Decline the hint when the inner query has its own ORDER BY so ordinal/expression
	// validation (e.g. ORDER BY 99) and tie-ordering semantics are preserved.
	if len(sub.OrderBy) > 0 {
		return nil, false
	}
	rnIdx := -1
	rnName := ""
	for i, item := range sub.Select {
		// Fail closed on any star projection so expanded columns (e.g. t.rn)
		// can never shadow the window alias.
		if item.Star {
			return nil, false
		}
		if we, ok := item.Expr.(*WindowExpr); ok {
			if rnIdx >= 0 || !isSimpleRowNumberWindow(we) {
				return nil, false
			}
			rnIdx = i
			rnName = item.Alias
			continue
		}
		if exprHasWindow(item.Expr) || !exprIsNonFallibleForTopK(item.Expr) {
			return nil, false
		}
	}
	if rnIdx < 0 {
		return nil, false
	}
	// Compute the exact effective output column names matching evalSelectWithModeHint
	// + normalizeDerivedMemTable + partial ColumnAliases overrides.
	outCols := make([]string, len(sub.Select))
	for i, item := range sub.Select {
		var name string
		if item.Alias != "" {
			name = item.Alias
		} else {
			name = defaultExprName(item.Expr, fmt.Sprintf("col%d", i))
			if id, ok := item.Expr.(*IdentExpr); ok && len(id.Parts) > 1 {
				name = id.Parts[len(id.Parts)-1]
			}
		}
		outCols[i] = name
	}
	if len(colAliases) > 0 {
		// Fail closed on partial or mismatched alias lists so exact qualified
		// bindings of unaliased trailing columns cannot disagree with the hint.
		if len(colAliases) != len(outCols) {
			return nil, false
		}
		for i, ca := range colAliases {
			if ca != "" {
				outCols[i] = ca
			}
		}
	}
	exposedName := outCols[rnIdx]
	if exposedName == "" {
		return nil, false
	}
	// Fail closed if any output column can trigger synthetic/raw doc fallback
	// in memTable.resolveIdentParts (e.g. d."RN" resolving through d._doc).
	for _, col := range outCols {
		if col == "_doc" || col == memTableRawDocCol || col == memTableRawBSONDocCol {
			return nil, false
		}
	}
	// Construct the exact outer schema produced by cloneWithAlias and verify
	// resolveIdentParts binds bare and qualified references directly to rnIdx.
	outerSchema := newMemTable(outCols).cloneWithAlias(outerAlias, outerTableName)
	if slot, subParts, ok := outerSchema.resolveIdentParts(&IdentExpr{Parts: []string{exposedName}}); !ok || slot != rnIdx || len(subParts) != 0 {
		return nil, false
	}
	if outerAlias != "" {
		if slot, subParts, ok := outerSchema.resolveIdentParts(&IdentExpr{Parts: []string{outerAlias, exposedName}}); !ok || slot != rnIdx || len(subParts) != 0 {
			return nil, false
		}
	}
	if outerTableName != "" {
		if slot, subParts, ok := outerSchema.resolveIdentParts(&IdentExpr{Parts: []string{outerTableName, exposedName}}); !ok || slot != rnIdx || len(subParts) != 0 {
			return nil, false
		}
	}
	// Reject any case-insensitive duplicate elsewhere in outCols so case-folding
	// lookups (e.g. "RN" vs rn) can never bind to a different slot.
	for i, col := range outCols {
		if i != rnIdx && strings.EqualFold(col, exposedName) {
			return nil, false
		}
	}

	maxRN, ok := extractRowNumberMaxRN(outerWhere, outerSchema, rnIdx, params)
	// Fall back to full evalWindows for zero/negative bounds so fallible window
	// keys (e.g. mod(1, denom)) still evaluate and raise errors on nonempty input.
	if !ok || maxRN <= 0 {
		return nil, false
	}
	return &rowNumberTopKHint{
		rnColName: rnName,
		rnColIdx:  rnIdx,
		maxRN:     maxRN,
	}, true
}

// matchSingleRowNumberCTE detects the common single-use trailing CTE pattern:
//
//	WITH ..., r AS (SELECT ..., ROW_NUMBER() OVER (...) AS rn FROM ...)
//	SELECT ... FROM r WHERE rn <= K ...
func matchSingleRowNumberCTE(stmt *SelectStmt, cteIdx int, params []ParamValue) (*rowNumberTopKHint, bool) {
	if stmt == nil || cteIdx < 0 || cteIdx >= len(stmt.With) {
		return nil, false
	}
	cte := stmt.With[cteIdx]
	if cte == nil || cte.Query == nil || cte.Name == "" {
		return nil, false
	}
	if stmt.Unnest != nil || stmt.Join != nil || len(stmt.ExtraJoins) > 0 || stmt.From.Subquery != nil || stmt.From.TableFunc != nil {
		return nil, false
	}
	// Require exact case-sensitive CTE name match (matching ec.ctes[name]) and
	// reject FROM-level column alias overrides.
	if stmt.From.Name != cte.Name || len(stmt.From.ColumnAliases) > 0 {
		return nil, false
	}
	// Require zero self-references and exactly one total reference across all
	// later CTEs and the main query (including IN/EXISTS/scalar subqueries).
	if countCTERefsInSelect(cte.Query, cte.Name) != 0 {
		return nil, false
	}
	totalRefs := 0
	for i := cteIdx + 1; i < len(stmt.With); i++ {
		if stmt.With[i] != nil {
			totalRefs += countCTERefsInSelect(stmt.With[i].Query, cte.Name)
		}
	}
	mainCopy := *stmt
	mainCopy.With = nil
	totalRefs += countCTERefsInSelect(&mainCopy, cte.Name)
	if totalRefs != 1 {
		return nil, false
	}
	return matchSingleRowNumberSubquery(cte.Query, stmt.Where, stmt.From.Alias, cte.Name, cte.Columns, params)
}

func rnHintMatchesPlan(stmt *SelectStmt, selItems []SelectItem, winPlan *windowEvalPlan, hint *rowNumberTopKHint) bool {
	if hint == nil || winPlan == nil || len(winPlan.exprs) != 1 {
		return false
	}
	if stmt.Distinct || stmt.Limit != nil || stmt.Offset != nil {
		return false
	}
	if !isSimpleRowNumberWindow(winPlan.exprs[0]) {
		return false
	}
	winName := winPlan.names[0]
	// Confirm the synthetic window column is only exposed directly as a bare
	// identifier in SELECT (never fed into a wider expression or duplicate ref).
	// ORDER BY referencing winName is safe because surviving rows keep exact rn.
	refs := 0
	refIdx := -1
	for i, item := range selItems {
		if item.Star || item.Expr == nil {
			continue
		}
		if id, ok := item.Expr.(*IdentExpr); ok && len(id.Parts) == 1 && id.Parts[0] == winName {
			refs++
			refIdx = i
			continue
		}
		// Reject any expression wrapping the synthetic window column.
		wrapped := false
		_, _, _ = transformExpr(item.Expr, func(cur Expr) (Expr, bool, bool, error) {
			if id, ok := cur.(*IdentExpr); ok && len(id.Parts) == 1 && id.Parts[0] == winName {
				wrapped = true
				return cur, false, false, nil
			}
			return cur, false, !wrapped, nil
		})
		if wrapped {
			return false
		}
	}
	if refs != 1 {
		return false
	}
	if hint.rnColIdx >= 0 && len(selItems) == len(stmt.Select) && refIdx != hint.rnColIdx {
		return false
	}
	return true
}

func rowNumberKeyExtraBytes(keys []query.Value) int64 {
	valSlotBytes := int64(unsafe.Sizeof(query.Value{}))
	var extra int64
	for _, v := range keys {
		if b := estimateValueBytes(v) - valSlotBytes; b > 0 {
			extra += b
		}
	}
	return extra
}

func compareRowNumberKeys(ka, kb []query.Value, rowA, rowB int, orderBy []OrderByItem) int {
	for k, ob := range orderBy {
		nullsLast := ob.NullsLast
		if !ob.HasNullsOrder {
			nullsLast = !ob.Desc
		}
		if cmp := query.CompareForSort(ka[k], kb[k], query.NullSemanticsSQL, ob.Desc, nullsLast); cmp != 0 {
			return cmp
		}
	}
	if rowA < rowB {
		return -1
	}
	if rowA > rowB {
		return 1
	}
	return 0
}

// evalRowNumberTopK evaluates a single ROW_NUMBER() OVER (...) window keeping
// only rows with rn <= maxRN per partition via a bounded max-heap. Ties in
// ORDER BY break by ascending input row index to match sort.SliceStable in
// evalSingleWindow bit-for-bit.
func evalRowNumberTopK(
	ctx context.Context,
	tbl *memTable,
	we *WindowExpr,
	colName string,
	maxRN int,
	params []ParamValue,
	budget *memBudget,
) error {
	if !isSimpleRowNumberWindow(we) {
		return fmt.Errorf("%w: unsupported Top-K window expression", ErrSyntax)
	}
	over := we.Over

	// Precompile PARTITION BY and ORDER BY expressions even for empty inputs or
	// maxRN == 0 so syntax/compilation errors match evalSingleWindow.
	partExprs := make([]*compiledMemExpr, len(over.PartitionBy))
	for i, pe := range over.PartitionBy {
		ce, err := compileMemExpr(pe, tbl, params)
		if err != nil {
			return err
		}
		partExprs[i] = ce
	}
	orderExprs := make([]*compiledMemExpr, len(over.OrderBy))
	for i, oe := range over.OrderBy {
		ce, err := compileMemExpr(oe.Expr, tbl, params)
		if err != nil {
			return err
		}
		orderExprs[i] = ce
	}

	// Detach schema metadata from any shared CTE backing slices.
	newCols := make([]string, len(tbl.columns), len(tbl.columns)+1)
	copy(newCols, tbl.columns)
	newCols = append(newCols, colName)

	var newArrCols []bool
	if len(tbl.asPGArrayCols) > 0 {
		newArrCols = make([]bool, len(tbl.asPGArrayCols), len(newCols))
		copy(newArrCols, tbl.asPGArrayCols)
	}

	newColIdx := make(map[string]int, len(tbl.colIndex)+1)
	for k, v := range tbl.colIndex {
		newColIdx[k] = v
	}
	newColIdx[colName] = len(newCols) - 1

	numRows := len(tbl.rows)
	if maxRN <= 0 || numRows == 0 {
		tbl.columns = newCols
		tbl.asPGArrayCols = newArrCols
		tbl.colIndex = newColIdx
		tbl.rows = nil
		return nil
	}

	type rnHeapItem struct {
		rowIdx    int
		orderKeys []query.Value
	}
	type partHeap struct {
		key   []query.Value
		items []rnHeapItem
		count int
	}
	type rankedSurvivor struct {
		rowIdx int
		rn     int64
	}

	valSlotBytes := int64(unsafe.Sizeof(query.Value{}))
	heapItemBytes := int64(unsafe.Sizeof(rnHeapItem{}))
	survivorBytes := int64(unsafe.Sizeof(rankedSurvivor{}))
	entryKeyBytes := int64(len(orderExprs)) * valSlotBytes
	if len(orderExprs) > 0 {
		entryKeyBytes += 24 // slice header
	}

	siftUp := func(items []rnHeapItem, i int) {
		for i > 0 {
			parent := (i - 1) / 2
			// Max-heap: root holds the worst kept element (largest key / rowIdx).
			if compareRowNumberKeys(items[i].orderKeys, items[parent].orderKeys, items[i].rowIdx, items[parent].rowIdx, over.OrderBy) <= 0 {
				break
			}
			items[i], items[parent] = items[parent], items[i]
			i = parent
		}
	}
	siftDown := func(items []rnHeapItem, i int) {
		n := len(items)
		for {
			l := 2*i + 1
			if l >= n {
				break
			}
			worst := l
			if r := l + 1; r < n && compareRowNumberKeys(items[r].orderKeys, items[l].orderKeys, items[r].rowIdx, items[l].rowIdx, over.OrderBy) > 0 {
				worst = r
			}
			if compareRowNumberKeys(items[worst].orderKeys, items[i].orderKeys, items[worst].rowIdx, items[i].rowIdx, over.OrderBy) <= 0 {
				break
			}
			items[i], items[worst] = items[worst], items[i]
			i = worst
		}
	}

	var partList []partHeap
	var buckets map[uint64][]int
	var keyBuf []query.Value
	var unorderedSurvivors []rankedSurvivor
	if len(partExprs) == 0 {
		partList = make([]partHeap, 1)
	} else {
		buckets = make(map[uint64][]int)
		keyBuf = make([]query.Value, len(partExprs))
	}
	ordBuf := make([]query.Value, len(orderExprs))
	hasOrder := len(orderExprs) > 0
	maxUnorderedSurv := numRows
	if len(partExprs) == 0 && maxRN < maxUnorderedSurv {
		maxUnorderedSurv = maxRN
	}

	for r := 0; r < numRows; r++ {
		if r&1023 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		row := tbl.rows[r]
		var pIdx int
		if len(partExprs) == 0 {
			pIdx = 0
		} else {
			for i, ce := range partExprs {
				v, err := ce.eval(row)
				if err != nil {
					return err
				}
				keyBuf[i] = v
			}
			h := query.HashValueTuple(keyBuf)
			found := -1
			for _, idx := range buckets[h] {
				if valueTuplesEqual(partList[idx].key, keyBuf) {
					found = idx
					break
				}
			}
			if found >= 0 {
				pIdx = found
			} else {
				keyCopy := make([]query.Value, len(keyBuf))
				copy(keyCopy, keyBuf)
				if err := budget.addValues(keyCopy); err != nil {
					return err
				}
				if err := budget.addBytes(32); err != nil {
					return err
				}
				pIdx = len(partList)
				partList = append(partList, partHeap{key: keyCopy})
				buckets[h] = append(buckets[h], pIdx)
			}
		}

		ph := &partList[pIdx]
		// Without ORDER BY, rows are already visited in ascending rowIdx order:
		// record the first maxRN rows per partition directly in scan order with
		// zero per-partition item slices and zero global sort.
		if !hasOrder {
			if ph.count >= maxRN {
				continue
			}
			ph.count++
			if len(unorderedSurvivors) == cap(unorderedSurvivors) {
				nextCap := cap(unorderedSurvivors) * 2
				if nextCap < 1 {
					nextCap = 1
				}
				if nextCap > maxUnorderedSurv {
					nextCap = maxUnorderedSurv
				}
				growBytes := int64(nextCap-cap(unorderedSurvivors)) * survivorBytes
				if err := budget.addBytes(growBytes); err != nil {
					return err
				}
				grown := make([]rankedSurvivor, len(unorderedSurvivors), nextCap)
				copy(grown, unorderedSurvivors)
				unorderedSurvivors = grown
			}
			unorderedSurvivors = append(unorderedSurvivors, rankedSurvivor{rowIdx: r, rn: int64(ph.count)})
			continue
		}

		for i, ce := range orderExprs {
			v, err := ce.eval(row)
			if err != nil {
				return err
			}
			ordBuf[i] = v
		}

		if len(ph.items) < maxRN {
			if len(ph.items) == cap(ph.items) {
				nextCap := cap(ph.items) * 2
				if nextCap < 1 {
					nextCap = 1
				}
				if nextCap > maxRN {
					nextCap = maxRN
				}
				growBytes := int64(nextCap-cap(ph.items)) * heapItemBytes
				if err := budget.addBytes(growBytes); err != nil {
					return err
				}
				grown := make([]rnHeapItem, len(ph.items), nextCap)
				copy(grown, ph.items)
				ph.items = grown
			}
			ownedKeys := make([]query.Value, len(ordBuf))
			copy(ownedKeys, ordBuf)
			extra := rowNumberKeyExtraBytes(ownedKeys)
			if err := budget.addBytes(entryKeyBytes + extra); err != nil {
				return err
			}
			ph.items = append(ph.items, rnHeapItem{rowIdx: r, orderKeys: ownedKeys})
			siftUp(ph.items, len(ph.items)-1)
			continue
		}

		// Heap full: compare against worst kept entry (root). Because r strictly
		// increases, replace only when strictly better.
		worst := &ph.items[0]
		if compareRowNumberKeys(ordBuf, worst.orderKeys, r, worst.rowIdx, over.OrderBy) < 0 {
			oldExtra := rowNumberKeyExtraBytes(worst.orderKeys)
			newExtra := rowNumberKeyExtraBytes(ordBuf)
			if delta := newExtra - oldExtra; delta > 0 {
				if err := budget.addBytes(delta); err != nil {
					return err
				}
			} else if delta < 0 && budget != nil && budget.limit > 0 {
				budget.used += delta
			}
			worst.rowIdx = r
			copy(worst.orderKeys, ordBuf)
			siftDown(ph.items, 0)
		}
	}

	var survivors []rankedSurvivor
	if !hasOrder {
		survivors = unorderedSurvivors
		if len(survivors) > 0 {
			totalSlots := int64(len(newCols))
			perRowBytes := int64(24) + totalSlots*valSlotBytes
			if err := reserveMatrixBytes(budget, len(survivors), perRowBytes); err != nil {
				return err
			}
		}
	} else {
		surviving := 0
		for i := range partList {
			surviving += len(partList[i].items)
		}
		if surviving > 0 {
			totalSlots := int64(len(newCols))
			perRowBytes := int64(24) + totalSlots*valSlotBytes + survivorBytes
			if err := reserveMatrixBytes(budget, surviving, perRowBytes); err != nil {
				return err
			}
		}

		survivors = make([]rankedSurvivor, 0, surviving)
		for i := range partList {
			items := partList[i].items
			if len(items) > 1 {
				sort.Slice(items, func(a, b int) bool {
					return compareRowNumberKeys(items[a].orderKeys, items[b].orderKeys, items[a].rowIdx, items[b].rowIdx, over.OrderBy) < 0
				})
			}
			for pos, it := range items {
				survivors = append(survivors, rankedSurvivor{rowIdx: it.rowIdx, rn: int64(pos + 1)})
			}
		}
		// Restore ascending original row index order so outer ORDER BY tie-breaking
		// matches evalWindows bit-for-bit.
		if len(survivors) > 1 {
			sort.Slice(survivors, func(a, b int) bool {
				return survivors[a].rowIdx < survivors[b].rowIdx
			})
		}
	}
	newRows := make([][]query.Value, len(survivors))
	for i, sv := range survivors {
		orig := tbl.rows[sv.rowIdx]
		cloned := make([]query.Value, len(orig)+1)
		copy(cloned, orig)
		cloned[len(orig)] = query.Int64Value(sv.rn)
		newRows[i] = cloned
	}

	tbl.columns = newCols
	tbl.asPGArrayCols = newArrCols
	tbl.colIndex = newColIdx
	tbl.rows = newRows
	return nil
}
