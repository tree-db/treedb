package sql

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"unsafe"

	"treedb.dev/collections"
	"treedb.dev/internal/queryspill"
	"treedb.dev/query"
)

type windowTopKKind uint8

const (
	windowTopKRowNumber windowTopKKind = iota
	windowTopKRank
	windowTopKDenseRank
)

// rowNumberTopKHint instructs evalSelectWithModeHint to replace full window
// materialization + sort with a bounded per-partition reducer of bound maxRN
// when the sole window function is ROW_NUMBER()/RANK()/DENSE_RANK() OVER (...)
// and the outer query enforces rn <= maxRN (or < maxRN+1 / = 1 / BETWEEN).
type rowNumberTopKHint struct {
	kind      windowTopKKind
	rnColName string // exposed column name in inner SELECT (or renamed alias)
	rnColIdx  int    // 0-based projection ordinal in inner SELECT (-1 if unknown)
	maxRN     int    // maximum rank that can survive the outer predicate (>= 0)
}

func matchSimpleTopKWindow(we *WindowExpr) (windowTopKKind, bool) {
	if we == nil || we.Func == nil || we.Over == nil {
		return 0, false
	}
	if we.Func.Star || len(we.Func.Args) != 0 || we.Over.Frame != nil {
		return 0, false
	}
	var kind windowTopKKind
	switch strings.ToUpper(we.Func.Name) {
	case "ROW_NUMBER":
		kind = windowTopKRowNumber
	case "RANK":
		kind = windowTopKRank
	case "DENSE_RANK":
		kind = windowTopKDenseRank
	default:
		return 0, false
	}
	// Anti-Hydra allowlist: only pure deterministic window keys may bypass full
	// evalWindows (rejects volatile functions, sequences, OpConcat, fallible exprs).
	for _, pe := range we.Over.PartitionBy {
		if !exprIsPureDeterministicWindowKey(pe) {
			return 0, false
		}
	}
	for _, ob := range we.Over.OrderBy {
		if !exprIsPureDeterministicWindowKey(ob.Expr) {
			return 0, false
		}
	}
	return kind, true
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
	kind, ok := matchSimpleTopKWindow(we)
	return ok && kind == windowTopKRowNumber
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

// rnIdentMatchesWithMode reports whether e resolves via outerSchema.resolveIdentParts
// directly to the exact window slot rnIdx with no JSON sub-path. When allowBare
// is false (JOIN queries), require a direct two-part alias.col reference so
// neither unqualified names nor 3+-part paths (e.g. public.r.rn) can alias a
// joined source column.
func rnIdentMatchesWithMode(e Expr, outerSchema *memTable, rnIdx int, allowBare bool) bool {
	id, ok := e.(*IdentExpr)
	if !ok || outerSchema == nil || rnIdx < 0 {
		return false
	}
	if !allowBare && len(id.Parts) != 2 {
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

func extractRowNumberMaxRNWithMode(where Expr, outerSchema *memTable, rnIdx int, params []ParamValue, allowBare bool) (int, bool) {
	if where == nil || outerSchema == nil || rnIdx < 0 {
		return 0, false
	}
	switch n := where.(type) {
	case *BinaryExpr:
		if n.Op == query.OpAnd {
			lm, lok := extractRowNumberMaxRNWithMode(n.Left, outerSchema, rnIdx, params, allowBare)
			if lok {
				if exprIsNonFallibleForTopK(n.Left) {
					if rm, rok := extractRowNumberMaxRNWithMode(n.Right, outerSchema, rnIdx, params, allowBare); rok && rm < lm {
						return rm, true
					}
				}
				return lm, true
			}
			// Only push down a bound from the right operand when all preceding
			// left-side conjuncts are provably non-fallible so pruning never
			// suppresses errors raised before the rank predicate runs.
			if exprIsNonFallibleForTopK(n.Left) {
				return extractRowNumberMaxRNWithMode(n.Right, outerSchema, rnIdx, params, allowBare)
			}
			return 0, false
		}
		if rnIdentMatchesWithMode(n.Left, outerSchema, rnIdx, allowBare) {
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
		if rnIdentMatchesWithMode(n.Right, outerSchema, rnIdx, allowBare) {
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
		if !n.Negated && rnIdentMatchesWithMode(n.Child, outerSchema, rnIdx, allowBare) &&
			exprIsNonFallibleForTopK(n.Low) && exprIsNonFallibleForTopK(n.High) {
			if hi, ok := qrdEvalConstInt64(n.High, params); ok {
				return clampInt64ToMaxRN(hi), true
			}
		}
	}
	return 0, false
}

// extractRowNumberMaxRN inspects top-level AND conjuncts of where for strict
// upper bounds on the window column rnIdx resolved against outerSchema
// (`rn = k`, `rn <= k`, `rn < k`, `rn BETWEEN a AND b`, and reversed literal
// forms). It never descends into OR or NOT.
func extractRowNumberMaxRN(where Expr, outerSchema *memTable, rnIdx int, params []ParamValue) (int, bool) {
	return extractRowNumberMaxRNWithMode(where, outerSchema, rnIdx, params, true)
}

func matchSingleTopKSubqueryShape(
	sub *SelectStmt,
	outerAlias, outerTableName string,
	colAliases []string,
) (kind windowTopKKind, rnIdx int, rnName string, exposedName string, outerSchema *memTable, ok bool) {
	if sub == nil {
		return 0, -1, "", "", nil, false
	}
	if sub.Distinct || sub.Limit != nil || sub.Offset != nil || sub.setOp != nil || sub.recursive != nil || sub.Values != nil {
		return 0, -1, "", "", nil, false
	}
	if exprHasWindow(sub.Where) || exprHasWindow(sub.Having) || orderByHasWindow(sub.OrderBy) {
		return 0, -1, "", "", nil, false
	}
	for _, g := range sub.GroupBy {
		if exprHasWindow(g) {
			return 0, -1, "", "", nil, false
		}
	}
	// Decline the hint when the inner query has its own ORDER BY so ordinal/expression
	// validation (e.g. ORDER BY 99) and tie-ordering semantics are preserved.
	if len(sub.OrderBy) > 0 {
		return 0, -1, "", "", nil, false
	}
	rnIdx = -1
	for i, item := range sub.Select {
		// Fail closed on any star projection so expanded columns (e.g. t.rn)
		// can never shadow the window alias.
		if item.Star {
			return 0, -1, "", "", nil, false
		}
		if we, isWin := item.Expr.(*WindowExpr); isWin {
			wk, matched := matchSimpleTopKWindow(we)
			if rnIdx >= 0 || !matched {
				return 0, -1, "", "", nil, false
			}
			kind = wk
			rnIdx = i
			rnName = item.Alias
			continue
		}
		if exprHasWindow(item.Expr) || !exprIsNonFallibleForTopK(item.Expr) {
			return 0, -1, "", "", nil, false
		}
	}
	if rnIdx < 0 {
		return 0, -1, "", "", nil, false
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
			if id, isID := item.Expr.(*IdentExpr); isID && len(id.Parts) > 1 {
				name = id.Parts[len(id.Parts)-1]
			}
		}
		outCols[i] = name
	}
	if len(colAliases) > 0 {
		// Fail closed on partial or mismatched alias lists so exact qualified
		// bindings of unaliased trailing columns cannot disagree with the hint.
		if len(colAliases) != len(outCols) {
			return 0, -1, "", "", nil, false
		}
		for i, ca := range colAliases {
			if ca != "" {
				outCols[i] = ca
			}
		}
	}
	exposedName = outCols[rnIdx]
	if exposedName == "" {
		return 0, -1, "", "", nil, false
	}
	// Fail closed if any output column can trigger synthetic/raw doc fallback
	// in memTable.resolveIdentParts (e.g. d."RN" resolving through d._doc).
	for _, col := range outCols {
		if col == "_doc" || col == memTableRawDocCol || col == memTableRawBSONDocCol {
			return 0, -1, "", "", nil, false
		}
	}
	// Construct the exact outer schema produced by cloneWithAlias and verify
	// resolveIdentParts binds bare and qualified references directly to rnIdx.
	outerSchema = newMemTable(outCols).cloneWithAlias(outerAlias, outerTableName)
	if slot, subParts, found := outerSchema.resolveIdentParts(&IdentExpr{Parts: []string{exposedName}}); !found || slot != rnIdx || len(subParts) != 0 {
		return 0, -1, "", "", nil, false
	}
	if outerAlias != "" {
		if slot, subParts, found := outerSchema.resolveIdentParts(&IdentExpr{Parts: []string{outerAlias, exposedName}}); !found || slot != rnIdx || len(subParts) != 0 {
			return 0, -1, "", "", nil, false
		}
	}
	if outerTableName != "" {
		if slot, subParts, found := outerSchema.resolveIdentParts(&IdentExpr{Parts: []string{outerTableName, exposedName}}); !found || slot != rnIdx || len(subParts) != 0 {
			return 0, -1, "", "", nil, false
		}
	}
	// Reject any case-insensitive duplicate elsewhere in outCols so case-folding
	// lookups (e.g. "RN" vs rn) can never bind to a different slot.
	for i, col := range outCols {
		if i != rnIdx && strings.EqualFold(col, exposedName) {
			return 0, -1, "", "", nil, false
		}
	}
	return kind, rnIdx, rnName, exposedName, outerSchema, true
}

// matchSingleRowNumberSubquery checks whether sub is a SELECT whose sole
// window function is a top-level ROW_NUMBER()/RANK()/DENSE_RANK() OVER (...)
// column and outerWhere enforces an upper bound `rn <= K` (or `< K`, `= 1`, etc.).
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
	kind, rnIdx, rnName, _, outerSchema, ok := matchSingleTopKSubqueryShape(sub, outerAlias, outerTableName, colAliases)
	if !ok {
		return nil, false
	}
	maxRN, ok := extractRowNumberMaxRNWithMode(outerWhere, outerSchema, rnIdx, params, true)
	// Fall back to full evalWindows for zero/negative bounds so fallible window
	// keys (e.g. mod(1, denom)) still evaluate and raise errors on nonempty input.
	if !ok || maxRN <= 0 {
		return nil, false
	}
	return &rowNumberTopKHint{
		kind:      kind,
		rnColName: rnName,
		rnColIdx:  rnIdx,
		maxRN:     maxRN,
	}, true
}

func joinIsStrictInner(j *JoinClause) bool {
	return j != nil && j.Kind != query.JoinLeft && !j.IsRight && !j.IsFull && !j.IsCross
}

// matchSingleRowNumberCTE detects single-consumer window Top-K CTEs at any
// position cteIdx in stmt.With, provided zero self-references, zero references
// from later sibling CTEs, and exactly one reference in the main query.
// Supports both standalone FROM and INNER/LEFT JOIN consumers (including
// INNER JOIN ... ON alias.rn = 1 bounds). Never pushes right-side WHERE
// bounds across LEFT/FULL joins.
func matchSingleRowNumberCTE(stmt *SelectStmt, cteIdx int, params []ParamValue) (*rowNumberTopKHint, bool) {
	if stmt == nil || cteIdx < 0 || cteIdx >= len(stmt.With) {
		return nil, false
	}
	cte := stmt.With[cteIdx]
	if cte == nil || cte.Query == nil || cte.Name == "" {
		return nil, false
	}
	if stmt.Unnest != nil || stmt.From.TableFunc != nil {
		return nil, false
	}
	// Require zero self-references and zero sibling-CTE references.
	if countCTERefsInSelect(cte.Query, cte.Name) != 0 {
		return nil, false
	}
	for i := cteIdx + 1; i < len(stmt.With); i++ {
		if stmt.With[i] != nil && countCTERefsInSelect(stmt.With[i].Query, cte.Name) != 0 {
			return nil, false
		}
	}
	mainCopy := *stmt
	mainCopy.With = nil
	if countCTERefsInSelect(&mainCopy, cte.Name) != 1 {
		return nil, false
	}

	hasJoins := stmt.Join != nil || len(stmt.ExtraJoins) > 0
	if !hasJoins {
		// Require exact case-sensitive CTE name match (matching ec.ctes[name]) and
		// reject FROM-level column alias overrides.
		if stmt.From.Subquery != nil || stmt.From.Name != cte.Name || len(stmt.From.ColumnAliases) > 0 {
			return nil, false
		}
		return matchSingleRowNumberSubquery(cte.Query, stmt.Where, stmt.From.Alias, cte.Name, cte.Columns, params)
	}

	// JOIN query: require explicit outerAlias.rn qualification so ambiguous bare
	// column references can never bind to another joined input.
	allJoins := make([]*JoinClause, 0, 1+len(stmt.ExtraJoins))
	if stmt.Join != nil {
		allJoins = append(allJoins, stmt.Join)
	}
	allJoins = append(allJoins, stmt.ExtraJoins...)

	allInner := true
	allOnNonFallible := true
	hasLateral := false
	for _, j := range allJoins {
		if j == nil || j.Kind == query.JoinLeft || j.IsRight || j.IsFull {
			allInner = false
		}
		if j != nil && j.Lateral {
			hasLateral = true
		}
		if j != nil && !exprIsNonFallibleForTopK(j.OnExpr) {
			allOnNonFallible = false
		}
	}

	bestMax := 0
	hasBound := false
	tighten := func(v int, ok bool) {
		if !ok {
			return
		}
		if !hasBound || v < bestMax {
			bestMax = v
			hasBound = true
		}
	}

	var (
		kind   windowTopKKind
		rnIdx  int
		rnName string
	)

	nameCollides := func(cteAlias, cteName, otherAlias, otherTable string) bool {
		check := func(a, b string) bool {
			return a != "" && b != "" && strings.EqualFold(a, b)
		}
		return check(cteAlias, otherAlias) || check(cteAlias, otherTable) ||
			check(cteName, otherAlias) || check(cteName, otherTable)
	}

	joinEffNames := func(j *JoinClause) (string, string) {
		if j == nil {
			return "", ""
		}
		alias := j.Alias
		if alias == "" && j.TableFunc != nil {
			alias = j.TableFunc.Name
		}
		return alias, j.Table
	}
	fromEffAlias := stmt.From.Alias
	if fromEffAlias == "" && stmt.From.TableFunc != nil {
		fromEffAlias = stmt.From.TableFunc.Name
	}

	if stmt.From.Subquery == nil && stmt.From.TableFunc == nil && stmt.From.Name == cte.Name && len(stmt.From.ColumnAliases) == 0 {
		// Fail closed if any joined source alias (including implicit table-function
		// name) or table name collides with the ranked CTE's alias or name.
		for _, j := range allJoins {
			jAlias, jTable := joinEffNames(j)
			if j == nil || nameCollides(stmt.From.Alias, cte.Name, jAlias, jTable) {
				return nil, false
			}
		}
		var (
			outerSchema *memTable
			ok          bool
		)
		kind, rnIdx, rnName, _, outerSchema, ok = matchSingleTopKSubqueryShape(cte.Query, stmt.From.Alias, cte.Name, cte.Columns)
		if !ok {
			return nil, false
		}
		// Never extract from ON of a LEFT/RIGHT/FULL join where the CTE row
		// might still be emitted as a preserved row even when ON is false.
		if allInner {
			for _, j := range allJoins {
				// Treat LATERAL joins as barriers: execLateralJoin evaluates the
				// right source per left row before applying ON, so pushing bounds
				// from this ON or later ONs could suppress errors/volatile calls.
				if !joinIsStrictInner(j) || j.Lateral {
					break
				}
				tighten(extractRowNumberMaxRNWithMode(j.OnExpr, outerSchema, rnIdx, params, false))
				// Stop scanning later JOIN ON clauses once an earlier ON clause is
				// not proven non-fallible so pushdown never suppresses its errors.
				if !exprIsNonFallibleForTopK(j.OnExpr) {
					break
				}
			}
		}
		// For WHERE, the FROM side is never null-extended by LEFT joins; fail
		// closed if any RIGHT/FULL join is present, any ON expr is fallible, or
		// any LATERAL join runs per left row before WHERE filters it.
		fromNeverNullExtended := true
		for _, j := range allJoins {
			if j == nil || j.IsRight || j.IsFull {
				fromNeverNullExtended = false
				break
			}
		}
		if fromNeverNullExtended && allOnNonFallible && !hasLateral {
			tighten(extractRowNumberMaxRNWithMode(stmt.Where, outerSchema, rnIdx, params, false))
		}
	} else {
		// Check each join slot (exact case-sensitive CTE name match, no column alias overrides).
		matchedSlot := false
		for jIdx, j := range allJoins {
			if j == nil || j.Subquery != nil || j.TableFunc != nil || j.Table != cte.Name || len(j.ColumnAliases) > 0 {
				continue
			}
			// Fail closed if FROM or any other JOIN alias/table name (including
			// implicit table-function names) collides with the ranked CTE.
			if nameCollides(j.Alias, cte.Name, fromEffAlias, stmt.From.Name) {
				return nil, false
			}
			for k, other := range allJoins {
				if k != jIdx && other != nil {
					oAlias, oTable := joinEffNames(other)
					if nameCollides(j.Alias, cte.Name, oAlias, oTable) {
						return nil, false
					}
				}
			}
			// Never push predicates across LEFT or FULL joins on the right side.
			if !joinIsStrictInner(j) {
				return nil, false
			}
			// Ensure no subsequent join is a RIGHT/FULL join that could alter
			// visibility of j's rows.
			laterSafe := true
			for k := jIdx + 1; k < len(allJoins); k++ {
				if allJoins[k] == nil || allJoins[k].IsRight || allJoins[k].IsFull {
					laterSafe = false
					break
				}
			}
			if !laterSafe {
				return nil, false
			}
			var (
				outerSchema *memTable
				ok          bool
			)
			kind, rnIdx, rnName, _, outerSchema, ok = matchSingleTopKSubqueryShape(cte.Query, j.Alias, cte.Name, cte.Columns)
			if !ok {
				return nil, false
			}
			matchedSlot = true
			// ON conjuncts of this strict INNER JOIN directly filter cte rows.
			tighten(extractRowNumberMaxRNWithMode(j.OnExpr, outerSchema, rnIdx, params, false))
			// Also allow subsequent inner joins' ON conjuncts and outer WHERE
			// only when all joins are inner, non-fallible, and non-LATERAL.
			if allInner && allOnNonFallible {
				for k := jIdx + 1; k < len(allJoins); k++ {
					if !joinIsStrictInner(allJoins[k]) || allJoins[k].Lateral {
						break
					}
					tighten(extractRowNumberMaxRNWithMode(allJoins[k].OnExpr, outerSchema, rnIdx, params, false))
				}
				if !hasLateral {
					tighten(extractRowNumberMaxRNWithMode(stmt.Where, outerSchema, rnIdx, params, false))
				}
			}
			break
		}
		if !matchedSlot {
			return nil, false
		}
	}

	if !hasBound || bestMax <= 0 {
		return nil, false
	}
	return &rowNumberTopKHint{
		kind:      kind,
		rnColName: rnName,
		rnColIdx:  rnIdx,
		maxRN:     bestMax,
	}, true
}

func rnHintMatchesPlan(stmt *SelectStmt, selItems []SelectItem, winPlan *windowEvalPlan, hint *rowNumberTopKHint) bool {
	if hint == nil || winPlan == nil || len(winPlan.exprs) != 1 {
		return false
	}
	if stmt.Distinct || stmt.Limit != nil || stmt.Offset != nil {
		return false
	}
	wk, ok := matchSimpleTopKWindow(winPlan.exprs[0])
	if !ok || wk != hint.kind {
		return false
	}
	winName := winPlan.names[0]
	// Confirm the synthetic window column is only exposed directly as a bare
	// identifier in SELECT (never fed into a wider expression or duplicate ref).
	refs := 0
	refIdx := -1
	for i, item := range selItems {
		if item.Star || item.Expr == nil {
			continue
		}
		if id, isID := item.Expr.(*IdentExpr); isID && len(id.Parts) == 1 && id.Parts[0] == winName {
			refs++
			refIdx = i
			continue
		}
		wrapped := false
		_, _, _ = transformExpr(item.Expr, func(cur Expr) (Expr, bool, bool, error) {
			if id, isID := cur.(*IdentExpr); isID && len(id.Parts) == 1 && id.Parts[0] == winName {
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

func compareOrderKeysOnly(ka, kb []query.Value, orderBy []OrderByItem) int {
	for k, ob := range orderBy {
		nullsLast := ob.NullsLast
		if !ob.HasNullsOrder {
			nullsLast = !ob.Desc
		}
		if cmp := query.CompareForSort(ka[k], kb[k], query.NullSemanticsSQL, ob.Desc, nullsLast); cmp != 0 {
			return cmp
		}
	}
	return 0
}

func compareRowNumberKeysSeq(ka, kb []query.Value, rowA, rowB uint64, orderBy []OrderByItem) int {
	if cmp := compareOrderKeysOnly(ka, kb, orderBy); cmp != 0 {
		return cmp
	}
	if rowA < rowB {
		return -1
	}
	if rowA > rowB {
		return 1
	}
	return 0
}

// --- Shared lossless binary value/tuple codec for internal/queryspill.Store ---
// Note: query.Value.tsUnit is unexported in package query, so microsecond
// timestamp unit tags on KindInt64 values are not preserved across spill/reload.

func cb1b4AppendSpillValue(dst []byte, v query.Value) []byte {
	dst = append(dst, byte(v.Kind))
	switch v.Kind {
	case query.KindMissing, query.KindNull:
		return dst
	case query.KindBool:
		if v.Bool {
			return append(dst, 1)
		}
		return append(dst, 0)
	case query.KindInt64, query.KindDateTime:
		var buf [8]byte
		binary.LittleEndian.PutUint64(buf[:], uint64(v.I64))
		return append(dst, buf[:]...)
	case query.KindUint64:
		var buf [8]byte
		binary.LittleEndian.PutUint64(buf[:], v.U64)
		return append(dst, buf[:]...)
	case query.KindFloat64:
		var buf [8]byte
		binary.LittleEndian.PutUint64(buf[:], math.Float64bits(v.F64))
		return append(dst, buf[:]...)
	case query.KindBytes:
		// Preserve KindBytes subtype tag carried in v.I64 alongside raw bytes.
		var buf [12]byte
		binary.LittleEndian.PutUint64(buf[0:8], uint64(v.I64))
		binary.LittleEndian.PutUint32(buf[8:12], uint32(len(v.Bytes)))
		dst = append(dst, buf[:]...)
		return append(dst, v.Bytes...)
	case query.KindString, query.KindObjectID:
		var buf [4]byte
		binary.LittleEndian.PutUint32(buf[:], uint32(len(v.Bytes)))
		dst = append(dst, buf[:]...)
		return append(dst, v.Bytes...)
	case query.KindArray, query.KindObject:
		var buf [4]byte
		binary.LittleEndian.PutUint32(buf[:], uint32(len(v.Elems)))
		dst = append(dst, buf[:]...)
		for _, el := range v.Elems {
			dst = cb1b4AppendSpillValue(dst, el)
		}
		return dst
	default:
		return dst
	}
}

func cb1b4ReadSpillValue(src []byte) (query.Value, []byte, error) {
	if len(src) < 1 {
		return query.Value{}, nil, errors.New("window spill: truncated value kind")
	}
	kind := query.ValueKind(src[0])
	src = src[1:]
	switch kind {
	case query.KindMissing:
		return query.MissingValue(), src, nil
	case query.KindNull:
		return query.NullValue(), src, nil
	case query.KindBool:
		if len(src) < 1 {
			return query.Value{}, nil, errors.New("window spill: truncated bool")
		}
		return query.BoolValue(src[0] != 0), src[1:], nil
	case query.KindInt64:
		if len(src) < 8 {
			return query.Value{}, nil, errors.New("window spill: truncated int64")
		}
		return query.Int64Value(int64(binary.LittleEndian.Uint64(src[:8]))), src[8:], nil
	case query.KindDateTime:
		if len(src) < 8 {
			return query.Value{}, nil, errors.New("window spill: truncated datetime")
		}
		return query.DateTimeValue(int64(binary.LittleEndian.Uint64(src[:8]))), src[8:], nil
	case query.KindUint64:
		if len(src) < 8 {
			return query.Value{}, nil, errors.New("window spill: truncated uint64")
		}
		return query.Uint64Value(binary.LittleEndian.Uint64(src[:8])), src[8:], nil
	case query.KindFloat64:
		if len(src) < 8 {
			return query.Value{}, nil, errors.New("window spill: truncated float64")
		}
		return query.Float64Value(math.Float64frombits(binary.LittleEndian.Uint64(src[:8]))), src[8:], nil
	case query.KindBytes:
		if len(src) < 12 {
			return query.Value{}, nil, errors.New("window spill: truncated bytes header")
		}
		sub := int64(binary.LittleEndian.Uint64(src[0:8]))
		n := int(binary.LittleEndian.Uint32(src[8:12]))
		src = src[12:]
		if n < 0 || len(src) < n {
			return query.Value{}, nil, errors.New("window spill: truncated bytes body")
		}
		cp := make([]byte, n)
		copy(cp, src[:n])
		return query.Value{Kind: kind, I64: sub, Bytes: cp}, src[n:], nil
	case query.KindString, query.KindObjectID:
		if len(src) < 4 {
			return query.Value{}, nil, errors.New("window spill: truncated bytes len")
		}
		n := int(binary.LittleEndian.Uint32(src[:4]))
		src = src[4:]
		if n < 0 || len(src) < n {
			return query.Value{}, nil, errors.New("window spill: truncated bytes body")
		}
		cp := make([]byte, n)
		copy(cp, src[:n])
		v := query.Value{Kind: kind, Bytes: cp}
		return v, src[n:], nil
	case query.KindArray, query.KindObject:
		if len(src) < 4 {
			return query.Value{}, nil, errors.New("window spill: truncated elems len")
		}
		n := int(binary.LittleEndian.Uint32(src[:4]))
		src = src[4:]
		if n < 0 || n > len(src) {
			return query.Value{}, nil, errors.New("window spill: invalid elems len")
		}
		elems := make([]query.Value, n)
		for i := 0; i < n; i++ {
			var err error
			elems[i], src, err = cb1b4ReadSpillValue(src)
			if err != nil {
				return query.Value{}, nil, err
			}
		}
		return query.Value{Kind: kind, Elems: elems}, src, nil
	default:
		return query.Value{}, nil, fmt.Errorf("window spill: unsupported value kind %d", kind)
	}
}

func cb1b4AppendSpillTuple(dst []byte, vals []query.Value) []byte {
	for _, v := range vals {
		dst = cb1b4AppendSpillValue(dst, v)
	}
	return dst
}

func cb1b4ReadSpillTuple(src []byte, count int) ([]query.Value, []byte, error) {
	if count == 0 {
		return nil, src, nil
	}
	out := make([]query.Value, count)
	var err error
	for i := 0; i < count; i++ {
		out[i], src, err = cb1b4ReadSpillValue(src)
		if err != nil {
			return nil, nil, err
		}
	}
	return out, src, nil
}

func cb1b4CloneValue(v query.Value) query.Value {
	switch v.Kind {
	case query.KindBytes:
		if len(v.Bytes) == 0 {
			return query.Value{Kind: v.Kind, I64: v.I64}
		}
		cp := make([]byte, len(v.Bytes))
		copy(cp, v.Bytes)
		return query.Value{Kind: v.Kind, I64: v.I64, Bytes: cp}
	case query.KindString, query.KindObjectID:
		if len(v.Bytes) == 0 {
			return query.Value{Kind: v.Kind}
		}
		cp := make([]byte, len(v.Bytes))
		copy(cp, v.Bytes)
		return query.Value{Kind: v.Kind, Bytes: cp}
	case query.KindArray, query.KindObject:
		if len(v.Elems) == 0 {
			return query.Value{Kind: v.Kind}
		}
		cp := make([]query.Value, len(v.Elems))
		for i, el := range v.Elems {
			cp[i] = cb1b4CloneValue(el)
		}
		return query.Value{Kind: v.Kind, Elems: cp}
	default:
		return v
	}
}

func cb1b4CloneInto(dst, src []query.Value) []query.Value {
	if len(src) == 0 {
		return dst[:0]
	}
	if cap(dst) < len(src) {
		dst = make([]query.Value, len(src))
	} else {
		dst = dst[:len(src)]
	}
	for i, v := range src {
		dst[i] = cb1b4CloneValue(v)
	}
	return dst
}

func cb1b4CloneTuple(vals []query.Value) []query.Value {
	if len(vals) == 0 {
		return nil
	}
	cp := make([]query.Value, len(vals))
	for i, v := range vals {
		cp[i] = cb1b4CloneValue(v)
	}
	return cp
}

// --- Unified bounded Top-K reducer (ROW_NUMBER, RANK, DENSE_RANK) ---

type cb1b4TopKEntry struct {
	seq       uint64
	orderKeys []query.Value
	payload   []query.Value // nil when referencing tbl.rows[seq] directly
}

type cb1b4RankGroup struct {
	orderKeys []query.Value
	entries   []cb1b4TopKEntry
	hash      uint64
	heapIdx   int
}

type cb1b4TopKPartition struct {
	key []query.Value
	// Used when kind == windowTopKRowNumber: max-heap ordered by worst (orderKeys, seq).
	rnItems []cb1b4TopKEntry
	// Used when kind == windowTopKRank or windowTopKDenseRank: max-heap of peer groups.
	groups    []*cb1b4RankGroup
	groupMap  map[uint64][]*cb1b4RankGroup
	totalRows int
}

type cb1b4TopKReducer struct {
	kind       windowTopKKind
	maxRN      int
	orderBy    []OrderByItem
	hasOrder   bool
	hasPart    bool
	parts      []cb1b4TopKPartition
	buckets    map[uint64][]int
	bytesUsed  int64
	rowCount   int
	clonePay   bool
	valSlotSz  int64
	entryBase  int64
	rankGrpSz  int64
	partBaseSz int64
}

func newCB1B4TopKReducer(kind windowTopKKind, maxRN int, orderBy []OrderByItem, hasPart bool, clonePayload bool) *cb1b4TopKReducer {
	valSlotSz := int64(unsafe.Sizeof(query.Value{}))
	entryBase := int64(unsafe.Sizeof(cb1b4TopKEntry{})) + int64(len(orderBy))*valSlotSz
	r := &cb1b4TopKReducer{
		kind:       kind,
		maxRN:      maxRN,
		orderBy:    orderBy,
		hasOrder:   len(orderBy) > 0,
		hasPart:    hasPart,
		clonePay:   clonePayload,
		valSlotSz:  valSlotSz,
		entryBase:  entryBase,
		rankGrpSz:  64 + int64(len(orderBy))*valSlotSz,
		partBaseSz: 64,
	}
	if !hasPart {
		r.parts = make([]cb1b4TopKPartition, 1)
	} else {
		r.buckets = make(map[uint64][]int)
	}
	return r
}

func (r *cb1b4TopKReducer) reset() {
	clear(r.parts)
	if !r.hasPart {
		r.parts = make([]cb1b4TopKPartition, 1)
		r.buckets = nil
	} else {
		r.parts = nil
		clear(r.buckets)
	}
	r.bytesUsed = 0
	r.rowCount = 0
}

func (r *cb1b4TopKReducer) rnSiftUp(items []cb1b4TopKEntry, i int) {
	for i > 0 {
		parent := (i - 1) / 2
		if compareRowNumberKeysSeq(items[i].orderKeys, items[parent].orderKeys, items[i].seq, items[parent].seq, r.orderBy) <= 0 {
			break
		}
		items[i], items[parent] = items[parent], items[i]
		i = parent
	}
}

func (r *cb1b4TopKReducer) rnSiftDown(items []cb1b4TopKEntry, i int) {
	n := len(items)
	for {
		l := 2*i + 1
		if l >= n {
			break
		}
		worst := l
		if rr := l + 1; rr < n && compareRowNumberKeysSeq(items[rr].orderKeys, items[l].orderKeys, items[rr].seq, items[l].seq, r.orderBy) > 0 {
			worst = rr
		}
		if compareRowNumberKeysSeq(items[worst].orderKeys, items[i].orderKeys, items[worst].seq, items[i].seq, r.orderBy) <= 0 {
			break
		}
		items[i], items[worst] = items[worst], items[i]
		i = worst
	}
}

func (r *cb1b4TopKReducer) grpSiftUp(gs []*cb1b4RankGroup, i int) {
	for i > 0 {
		parent := (i - 1) / 2
		if compareOrderKeysOnly(gs[i].orderKeys, gs[parent].orderKeys, r.orderBy) <= 0 {
			break
		}
		gs[i], gs[parent] = gs[parent], gs[i]
		gs[i].heapIdx = i
		gs[parent].heapIdx = parent
		i = parent
	}
}

func (r *cb1b4TopKReducer) grpSiftDown(gs []*cb1b4RankGroup, i int) {
	n := len(gs)
	for {
		l := 2*i + 1
		if l >= n {
			break
		}
		worst := l
		if rr := l + 1; rr < n && compareOrderKeysOnly(gs[rr].orderKeys, gs[l].orderKeys, r.orderBy) > 0 {
			worst = rr
		}
		if compareOrderKeysOnly(gs[worst].orderKeys, gs[i].orderKeys, r.orderBy) <= 0 {
			break
		}
		gs[i], gs[worst] = gs[worst], gs[i]
		gs[i].heapIdx = i
		gs[worst].heapIdx = worst
		i = worst
	}
}

func (r *cb1b4TopKReducer) entryExtraBytes(orderKeys, payload []query.Value) int64 {
	var extra int64
	if r.hasOrder {
		extra += rowNumberKeyExtraBytes(orderKeys)
	}
	if r.clonePay && len(payload) > 0 {
		extra += int64(len(payload)) * r.valSlotSz
		for _, v := range payload {
			if b := estimateValueBytes(v) - r.valSlotSz; b > 0 {
				extra += b
			}
		}
	}
	return extra
}

func (r *cb1b4TopKReducer) findOrAddPartWithHash(partKey []query.Value, h uint64, charge func(delta int64) error) (*cb1b4TopKPartition, error) {
	if !r.hasPart {
		return &r.parts[0], nil
	}
	for _, idx := range r.buckets[h] {
		if valueTuplesEqual(r.parts[idx].key, partKey) {
			return &r.parts[idx], nil
		}
	}
	keyCopy := partKey
	if r.clonePay {
		keyCopy = cb1b4CloneTuple(partKey)
	} else {
		keyCopy = make([]query.Value, len(partKey))
		copy(keyCopy, partKey)
	}
	delta := r.partBaseSz + int64(len(keyCopy))*r.valSlotSz + rowNumberKeyExtraBytes(keyCopy)
	if charge != nil {
		if err := charge(delta); err != nil {
			return nil, err
		}
	}
	r.bytesUsed += delta
	idx := len(r.parts)
	r.parts = append(r.parts, cb1b4TopKPartition{key: keyCopy})
	r.buckets[h] = append(r.buckets[h], idx)
	return &r.parts[idx], nil
}

func (r *cb1b4TopKReducer) lookupPart(partKey []query.Value) (*cb1b4TopKPartition, uint64) {
	if !r.hasPart {
		return &r.parts[0], 0
	}
	h := query.HashValueTuple(partKey)
	for _, idx := range r.buckets[h] {
		if valueTuplesEqual(r.parts[idx].key, partKey) {
			return &r.parts[idx], h
		}
	}
	return nil, h
}

// shouldAccept checks whether a candidate row can enter the reducer without
// allocating or evaluating payload expressions. Callers must only skip payload
// evaluation when payload expressions are proven non-fallible.
func (r *cb1b4TopKReducer) shouldAccept(partKey, ordKey []query.Value, seq uint64) (*cb1b4TopKPartition, uint64, bool) {
	if r.maxRN <= 0 {
		return nil, 0, false
	}
	ph, h := r.lookupPart(partKey)
	if ph != nil {
		if r.kind == windowTopKRowNumber {
			if !r.hasOrder && len(ph.rnItems) >= r.maxRN {
				return ph, h, false
			}
			if len(ph.rnItems) >= r.maxRN {
				worst := &ph.rnItems[0]
				if compareRowNumberKeysSeq(ordKey, worst.orderKeys, seq, worst.seq, r.orderBy) >= 0 {
					return ph, h, false
				}
			}
		} else if r.hasOrder && len(ph.groups) > 0 {
			if r.kind == windowTopKRank {
				if ph.totalRows >= r.maxRN && compareOrderKeysOnly(ordKey, ph.groups[0].orderKeys, r.orderBy) > 0 {
					return ph, h, false
				}
			} else { // windowTopKDenseRank
				if len(ph.groups) >= r.maxRN && compareOrderKeysOnly(ordKey, ph.groups[0].orderKeys, r.orderBy) > 0 {
					return ph, h, false
				}
			}
		}
	}
	return ph, h, true
}

func (r *cb1b4TopKReducer) popWorstRankGroup(ph *cb1b4TopKPartition, release func(delta int64)) {
	n := len(ph.groups)
	if n == 0 {
		return
	}
	worst := ph.groups[0]
	last := ph.groups[n-1]
	ph.groups[n-1] = nil
	ph.groups = ph.groups[:n-1]
	if len(ph.groups) > 0 {
		ph.groups[0] = last
		last.heapIdx = 0
		r.grpSiftDown(ph.groups, 0)
	}
	if ph.groupMap != nil {
		bucket := ph.groupMap[worst.hash]
		for bi, g := range bucket {
			if g == worst {
				bucket[bi] = bucket[len(bucket)-1]
				bucket[len(bucket)-1] = nil
				bucket = bucket[:len(bucket)-1]
				if len(bucket) == 0 {
					delete(ph.groupMap, worst.hash)
				} else {
					ph.groupMap[worst.hash] = bucket
				}
				break
			}
		}
	}
	var freed int64 = r.rankGrpSz + rowNumberKeyExtraBytes(worst.orderKeys)
	perEntryBase := r.entryBase - int64(len(r.orderBy))*r.valSlotSz
	for _, en := range worst.entries {
		freed += perEntryBase + r.entryExtraBytes(nil, en.payload)
	}
	ph.totalRows -= len(worst.entries)
	r.rowCount -= len(worst.entries)
	r.bytesUsed -= freed
	if release != nil {
		release(freed)
	}
}

func (r *cb1b4TopKReducer) ensureGroupMap(ph *cb1b4TopKPartition) {
	if ph.groupMap != nil || len(ph.groups) <= 16 {
		return
	}
	ph.groupMap = make(map[uint64][]*cb1b4RankGroup, len(ph.groups))
	for _, g := range ph.groups {
		g.hash = query.HashValueTuple(g.orderKeys)
		ph.groupMap[g.hash] = append(ph.groupMap[g.hash], g)
	}
}

func (r *cb1b4TopKReducer) findRankGroup(ph *cb1b4TopKPartition, ordKey []query.Value) *cb1b4RankGroup {
	if !r.hasOrder {
		if len(ph.groups) > 0 {
			return ph.groups[0]
		}
		return nil
	}
	if ph.groupMap != nil {
		h := query.HashValueTuple(ordKey)
		for _, g := range ph.groupMap[h] {
			if compareOrderKeysOnly(g.orderKeys, ordKey, r.orderBy) == 0 {
				return g
			}
		}
		return nil
	}
	for _, g := range ph.groups {
		if compareOrderKeysOnly(g.orderKeys, ordKey, r.orderBy) == 0 {
			return g
		}
	}
	return nil
}

// add inserts one candidate row. charge/release report incremental memory
// changes to the caller's budget (or return ErrMemoryLimitExceeded).
func (r *cb1b4TopKReducer) add(
	partKey []query.Value,
	ordKey []query.Value,
	seq uint64,
	payload []query.Value,
	charge func(delta int64) error,
	release func(delta int64),
) error {
	ph, h, ok := r.shouldAccept(partKey, ordKey, seq)
	if !ok {
		return nil
	}
	return r.addWithPart(ph, h, partKey, ordKey, seq, payload, charge, release)
}

func (r *cb1b4TopKReducer) addWithPart(
	ph *cb1b4TopKPartition,
	h uint64,
	partKey []query.Value,
	ordKey []query.Value,
	seq uint64,
	payload []query.Value,
	charge func(delta int64) error,
	release func(delta int64),
) error {
	if r.maxRN <= 0 {
		return nil
	}
	if ph == nil {
		var err error
		ph, err = r.findOrAddPartWithHash(partKey, h, charge)
		if err != nil {
			return err
		}
	}

	if r.kind == windowTopKRowNumber {
		if !r.hasOrder && len(ph.rnItems) >= r.maxRN {
			return nil
		}
		if len(ph.rnItems) < r.maxRN {
			// Charge before cloning so an oversized candidate cannot allocate past budget.
			delta := r.entryBase + r.entryExtraBytes(ordKey, payload)
			if charge != nil {
				if err := charge(delta); err != nil {
					return err
				}
			}
			var ownedOrd, ownedPay []query.Value
			if r.hasOrder {
				if r.clonePay {
					ownedOrd = cb1b4CloneTuple(ordKey)
				} else {
					ownedOrd = make([]query.Value, len(ordKey))
					copy(ownedOrd, ordKey)
				}
			}
			if len(payload) > 0 {
				if r.clonePay {
					ownedPay = cb1b4CloneTuple(payload)
				} else {
					ownedPay = payload
				}
			}
			r.bytesUsed += delta
			r.rowCount++
			ph.rnItems = append(ph.rnItems, cb1b4TopKEntry{seq: seq, orderKeys: ownedOrd, payload: ownedPay})
			if r.hasOrder {
				r.rnSiftUp(ph.rnItems, len(ph.rnItems)-1)
			}
			return nil
		}
		// Replace worst entry.
		worst := &ph.rnItems[0]
		if compareRowNumberKeysSeq(ordKey, worst.orderKeys, seq, worst.seq, r.orderBy) >= 0 {
			return nil
		}
		oldExtra := r.entryExtraBytes(worst.orderKeys, worst.payload)
		newExtra := r.entryExtraBytes(ordKey, payload)
		if delta := newExtra - oldExtra; delta > 0 {
			if charge != nil {
				if err := charge(delta); err != nil {
					return err
				}
			}
			r.bytesUsed += delta
		} else if delta < 0 {
			r.bytesUsed += delta
			if release != nil {
				release(-delta)
			}
		}
		if r.hasOrder {
			if r.clonePay {
				worst.orderKeys = cb1b4CloneInto(worst.orderKeys, ordKey)
			} else {
				copy(worst.orderKeys, ordKey)
			}
		}
		if len(payload) > 0 {
			if r.clonePay {
				worst.payload = cb1b4CloneInto(worst.payload, payload)
			} else {
				worst.payload = payload
			}
		}
		worst.seq = seq
		r.rnSiftDown(ph.rnItems, 0)
		return nil
	}

	// RANK / DENSE_RANK: peer-group heap.
	grp := r.findRankGroup(ph, ordKey)
	if grp != nil {
		// Tie with an existing kept group.
		var ownedPay []query.Value
		if len(payload) > 0 {
			if r.clonePay {
				ownedPay = cb1b4CloneTuple(payload)
			} else {
				ownedPay = payload
			}
		}
		// Store nil orderKeys on subsequent group entries (key lives on grp).
		delta := r.entryBase - int64(len(r.orderBy))*r.valSlotSz + r.entryExtraBytes(nil, ownedPay)
		if charge != nil {
			if err := charge(delta); err != nil {
				return err
			}
		}
		r.bytesUsed += delta
		r.rowCount++
		grp.entries = append(grp.entries, cb1b4TopKEntry{seq: seq, payload: ownedPay})
		ph.totalRows++
	} else {
		// New distinct order key.
		var ownedOrd, ownedPay []query.Value
		if r.hasOrder {
			if r.clonePay {
				ownedOrd = cb1b4CloneTuple(ordKey)
			} else {
				ownedOrd = make([]query.Value, len(ordKey))
				copy(ownedOrd, ordKey)
			}
		}
		if len(payload) > 0 {
			if r.clonePay {
				ownedPay = cb1b4CloneTuple(payload)
			} else {
				ownedPay = payload
			}
		}
		delta := r.rankGrpSz + rowNumberKeyExtraBytes(ownedOrd) + r.entryBase - int64(len(r.orderBy))*r.valSlotSz + r.entryExtraBytes(nil, ownedPay)
		if charge != nil {
			if err := charge(delta); err != nil {
				return err
			}
		}
		r.bytesUsed += delta
		r.rowCount++
		ng := &cb1b4RankGroup{
			orderKeys: ownedOrd,
			entries:   []cb1b4TopKEntry{{seq: seq, payload: ownedPay}},
			heapIdx:   len(ph.groups),
		}
		ph.groups = append(ph.groups, ng)
		ph.totalRows++
		if r.hasOrder {
			r.grpSiftUp(ph.groups, ng.heapIdx)
			if ph.groupMap != nil {
				ng.hash = query.HashValueTuple(ownedOrd)
				ph.groupMap[ng.hash] = append(ph.groupMap[ng.hash], ng)
			} else if len(ph.groups) > 16 {
				r.ensureGroupMap(ph)
			}
		}
	}

	// Evict worst peer groups that can no longer satisfy rank <= maxRN.
	if r.hasOrder {
		if r.kind == windowTopKRank {
			for len(ph.groups) > 0 && ph.totalRows-len(ph.groups[0].entries) >= r.maxRN {
				r.popWorstRankGroup(ph, release)
			}
		} else {
			for len(ph.groups) > r.maxRN {
				r.popWorstRankGroup(ph, release)
			}
		}
	}
	return nil
}

func (r *cb1b4TopKReducer) emitPartition(ph *cb1b4TopKPartition, fn func(entry cb1b4TopKEntry, rank int64) error) error {
	if r.kind == windowTopKRowNumber {
		items := ph.rnItems
		if r.hasOrder && len(items) > 1 {
			sort.Slice(items, func(a, b int) bool {
				return compareRowNumberKeysSeq(items[a].orderKeys, items[b].orderKeys, items[a].seq, items[b].seq, r.orderBy) < 0
			})
		}
		for pos, it := range items {
			if err := fn(it, int64(pos+1)); err != nil {
				return err
			}
		}
		return nil
	}

	gs := ph.groups
	if r.hasOrder && len(gs) > 1 {
		sort.Slice(gs, func(a, b int) bool {
			return compareOrderKeysOnly(gs[a].orderKeys, gs[b].orderKeys, r.orderBy) < 0
		})
	}
	running := int64(0)
	for gIdx, g := range gs {
		var rank int64
		if r.kind == windowTopKRank {
			rank = running + 1
		} else {
			rank = int64(gIdx + 1)
		}
		if len(g.entries) > 1 {
			sort.Slice(g.entries, func(a, b int) bool {
				return g.entries[a].seq < g.entries[b].seq
			})
		}
		for _, en := range g.entries {
			if err := fn(en, rank); err != nil {
				return err
			}
		}
		running += int64(len(g.entries))
	}
	return nil
}

func (r *cb1b4TopKReducer) flushToSpillStore(
	store *queryspill.Store,
	numParts int,
	partKeyLen, ordKeyLen, payloadLen int,
	curMem, pkMem *atomic.Int64,
	maxMem int64,
	liveBytes int64,
) error {
	if r.rowCount == 0 {
		return nil
	}
	chunkFlushBytes := int(64 << 10)
	if maxMem >= 64<<20 {
		chunkFlushBytes = 512 << 10
	} else if maxMem > 0 && int(maxMem/16) < chunkFlushBytes {
		chunkFlushBytes = int(maxMem / 16)
		if chunkFlushBytes < 512 {
			chunkFlushBytes = 512
		}
	}
	bufs := make([][]byte, numParts)
	bufCaps := make([]int64, numParts)
	counts := make([]int, numParts)
	releaseBuf := func(pIdx int) {
		if bufCaps[pIdx] > 0 && curMem != nil {
			curMem.Add(-bufCaps[pIdx])
		}
		bufCaps[pIdx] = 0
		bufs[pIdx] = nil
		counts[pIdx] = 0
	}
	defer func() {
		for i := range bufs {
			releaseBuf(i)
		}
	}()
	flushPart := func(pIdx int, release bool) error {
		if counts[pIdx] == 0 {
			if release {
				releaseBuf(pIdx)
			}
			return nil
		}
		err := store.AppendChunk(pIdx, bufs[pIdx], counts[pIdx])
		if release || err != nil {
			releaseBuf(pIdx)
		} else {
			bufs[pIdx] = bufs[pIdx][:0]
			counts[pIdx] = 0
		}
		return err
	}
	evictLargestBuf := func() (bool, error) {
		victim := -1
		var best int64
		for i := range bufs {
			// Include flushed empty buffers (counts[i] == 0) that still hold
			// reserved capacity so memory pressure releases idle scratch too.
			if bufCaps[i] > best {
				best = bufCaps[i]
				victim = i
			}
		}
		if victim < 0 {
			return false, nil
		}
		return true, flushPart(victim, true)
	}
	// Reserve staging buffer bytes against maxMem excluding liveBytes held by the reducer.
	stageMax := int64(0)
	if maxMem > 0 {
		stageMax = maxMem - liveBytes
		if stageMax <= 0 {
			return fmt.Errorf("%w: query memory limit exceeded (%d > %d bytes)", query.ErrMemoryLimitExceeded, liveBytes, maxMem)
		}
	}
	var recBuf []byte
	for i := range r.parts {
		ph := &r.parts[i]
		var pIdx int
		if r.hasPart {
			pIdx = int(query.HashValueTuple(ph.key) % uint64(numParts))
		}
		appendEntry := func(seq uint64, ordKey, pay []query.Value) error {
			var seqBuf [8]byte
			binary.LittleEndian.PutUint64(seqBuf[:], seq)
			recBuf = append(recBuf[:0], seqBuf[:]...)
			if partKeyLen > 0 {
				recBuf = cb1b4AppendSpillTuple(recBuf, ph.key)
			}
			if ordKeyLen > 0 {
				recBuf = cb1b4AppendSpillTuple(recBuf, ordKey)
			}
			if payloadLen > 0 {
				recBuf = cb1b4AppendSpillTuple(recBuf, pay)
			}
			need := int64(len(bufs[pIdx]) + len(recBuf))
			if need > bufCaps[pIdx] && counts[pIdx] > 0 && len(bufs[pIdx]) >= chunkFlushBytes {
				if err := flushPart(pIdx, false); err != nil {
					return err
				}
				need = int64(len(recBuf))
			}
			for need > bufCaps[pIdx] {
				targetCap := bufCaps[pIdx] * 2
				if targetCap < need {
					targetCap = need
				}
				if targetCap > int64(chunkFlushBytes) && need <= int64(chunkFlushBytes) {
					targetCap = int64(chunkFlushBytes)
				}
				delta := targetCap - bufCaps[pIdx]
				if curMem == nil || queryspill.TryReserveAtomicMem(curMem, pkMem, delta, stageMax) {
					nb := make([]byte, len(bufs[pIdx]), int(targetCap))
					copy(nb, bufs[pIdx])
					bufs[pIdx] = nb
					bufCaps[pIdx] = targetCap
					break
				}
				if targetCap > need {
					delta = need - bufCaps[pIdx]
					if queryspill.TryReserveAtomicMem(curMem, pkMem, delta, stageMax) {
						nb := make([]byte, len(bufs[pIdx]), int(need))
						copy(nb, bufs[pIdx])
						bufs[pIdx] = nb
						bufCaps[pIdx] = need
						break
					}
				}
				if counts[pIdx] > 0 {
					if err := flushPart(pIdx, true); err != nil {
						return err
					}
					need = int64(len(recBuf))
					continue
				}
				evicted, evErr := evictLargestBuf()
				if evErr != nil {
					return evErr
				}
				if !evicted {
					return fmt.Errorf("%w: query memory limit exceeded (%d > %d bytes)", query.ErrMemoryLimitExceeded, curMem.Load()+liveBytes+delta, maxMem)
				}
			}
			bufs[pIdx] = append(bufs[pIdx], recBuf...)
			counts[pIdx]++
			if len(bufs[pIdx]) >= chunkFlushBytes {
				return flushPart(pIdx, false)
			}
			return nil
		}
		if r.kind == windowTopKRowNumber {
			for _, en := range ph.rnItems {
				if err := appendEntry(en.seq, en.orderKeys, en.payload); err != nil {
					return err
				}
			}
		} else {
			for _, g := range ph.groups {
				for _, en := range g.entries {
					if err := appendEntry(en.seq, g.orderKeys, en.payload); err != nil {
						return err
					}
				}
			}
		}
	}
	for pIdx := 0; pIdx < numParts; pIdx++ {
		if err := flushPart(pIdx, true); err != nil {
			return err
		}
	}
	return nil
}

// evalRowNumberTopK keeps its original signature for existing tests and delegates
// to evalWindowTopK with windowTopKRowNumber.
func evalRowNumberTopK(
	ctx context.Context,
	tbl *memTable,
	we *WindowExpr,
	colName string,
	maxRN int,
	params []ParamValue,
	budget *memBudget,
) error {
	return evalWindowTopK(ctx, tbl, we, windowTopKRowNumber, colName, maxRN, params, budget)
}

// evalWindowTopK evaluates a single ROW_NUMBER(), RANK(), or DENSE_RANK()
// window keeping only rows with rank <= maxRN per partition. Ties break by
// ascending input row index to match sort.SliceStable in evalSingleWindow.
func evalWindowTopK(
	ctx context.Context,
	tbl *memTable,
	we *WindowExpr,
	kind windowTopKKind,
	colName string,
	maxRN int,
	params []ParamValue,
	budget *memBudget,
) error {
	wk, ok := matchSimpleTopKWindow(we)
	if !ok || wk != kind {
		return fmt.Errorf("%w: unsupported Top-K window expression", ErrSyntax)
	}
	over := we.Over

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

	if kind == windowTopKRowNumber {
		// Preserve PR #2475 Round-3/5 ROW_NUMBER fast path: unordered survivor
		// tracking with zero per-partition slices, cap-growth charging, and
		// ascending original rowIdx order restoration.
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
				if compareRowNumberKeysSeq(items[i].orderKeys, items[parent].orderKeys, uint64(items[i].rowIdx), uint64(items[parent].rowIdx), over.OrderBy) <= 0 {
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
				if r := l + 1; r < n && compareRowNumberKeysSeq(items[r].orderKeys, items[l].orderKeys, uint64(items[r].rowIdx), uint64(items[l].rowIdx), over.OrderBy) > 0 {
					worst = r
				}
				if compareRowNumberKeysSeq(items[worst].orderKeys, items[i].orderKeys, uint64(items[worst].rowIdx), uint64(items[i].rowIdx), over.OrderBy) <= 0 {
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

			worst := &ph.items[0]
			if compareRowNumberKeysSeq(ordBuf, worst.orderKeys, uint64(r), uint64(worst.rowIdx), over.OrderBy) < 0 {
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
						return compareRowNumberKeysSeq(items[a].orderKeys, items[b].orderKeys, uint64(items[a].rowIdx), uint64(items[b].rowIdx), over.OrderBy) < 0
					})
				}
				for pos, it := range items {
					survivors = append(survivors, rankedSurvivor{rowIdx: it.rowIdx, rn: int64(pos + 1)})
				}
			}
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

	charge := func(delta int64) error {
		return budget.addBytes(delta)
	}
	release := func(delta int64) {
		budget.releaseBytes(delta)
	}

	red := newCB1B4TopKReducer(kind, maxRN, over.OrderBy, len(partExprs) > 0, false)
	keyBuf := make([]query.Value, len(partExprs))
	ordBuf := make([]query.Value, len(orderExprs))

	for r := 0; r < numRows; r++ {
		if r&1023 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		row := tbl.rows[r]
		for i, ce := range partExprs {
			v, err := ce.eval(row)
			if err != nil {
				return err
			}
			keyBuf[i] = v
		}
		for i, ce := range orderExprs {
			v, err := ce.eval(row)
			if err != nil {
				return err
			}
			ordBuf[i] = v
		}
		if err := red.add(keyBuf, ordBuf, uint64(r), nil, charge, release); err != nil {
			return err
		}
	}

	type rankedSurvivor struct {
		rowIdx int
		rank   int64
	}
	valSlotBytes := int64(unsafe.Sizeof(query.Value{}))
	survivorBytes := int64(unsafe.Sizeof(rankedSurvivor{}))
	if red.rowCount > 0 {
		totalSlots := int64(len(newCols))
		perRowBytes := int64(24) + totalSlots*valSlotBytes + survivorBytes
		if err := reserveMatrixBytes(budget, red.rowCount, perRowBytes); err != nil {
			return err
		}
	}

	survivors := make([]rankedSurvivor, 0, red.rowCount)
	for i := range red.parts {
		_ = red.emitPartition(&red.parts[i], func(en cb1b4TopKEntry, rank int64) error {
			survivors = append(survivors, rankedSurvivor{rowIdx: int(en.seq), rank: rank})
			return nil
		})
	}
	if len(survivors) > 1 {
		sort.Slice(survivors, func(a, b int) bool {
			return survivors[a].rowIdx < survivors[b].rowIdx
		})
	}
	newRows := make([][]query.Value, len(survivors))
	for i, sv := range survivors {
		orig := tbl.rows[sv.rowIdx]
		cloned := make([]query.Value, len(orig)+1)
		copy(cloned, orig)
		cloned[len(orig)] = query.Int64Value(sv.rank)
		newRows[i] = cloned
	}

	tbl.columns = newCols
	tbl.asPGArrayCols = newArrCols
	tbl.colIndex = newColIdx
	tbl.rows = newRows
	return nil
}

// --- Streaming physical columnar Top-K with internal/queryspill.Store (q007) ---

// testCB1B4TopKSpillHook is an optional test-only observer fired when
// tryEvalColumnarWindowTopK spills partitions via internal/queryspill.Store.
var testCB1B4TopKSpillHook atomic.Pointer[func(spilledBytes, spilledChunks int64)]

// Observability counters for CB1B-9 / CB1B-16 columnar Window Top-K paths.
var (
	windowTopKColumnarHits       atomic.Int64
	windowTopKZonePredsCount     atomic.Int64
	windowTopKPreFilterActive    atomic.Int64
	windowTopKTypedInt64Top1Hits atomic.Int64
	testDisableTypedInt64Top1    atomic.Bool
)

func cb1b9ExtractTopKZonePredicates(
	whereExpr Expr,
	colTypeByLower map[string]collections.ColumnStoreColumn,
	fromAlias, fromName string,
	schemaTbl *memTable,
	params []ParamValue,
) []collections.ColumnZonePredicate {
	if whereExpr == nil {
		return nil
	}
	var conjuncts []Expr
	var flatten func(e Expr)
	flatten = func(e Expr) {
		if e == nil {
			return
		}
		if b, ok := e.(*BinaryExpr); ok && b.Op == query.OpAnd {
			flatten(b.Left)
			flatten(b.Right)
			return
		}
		conjuncts = append(conjuncts, e)
	}
	flatten(whereExpr)
	hasFallible := false
	for _, c := range conjuncts {
		if !exprIsNonFallibleForTopK(c) {
			hasFallible = true
			break
		}
	}
	resolveCol := func(e Expr) (collections.ColumnStoreColumn, int, bool) {
		id, ok := e.(*IdentExpr)
		if !ok {
			return collections.ColumnStoreColumn{}, -1, false
		}
		var name string
		if len(id.Parts) == 1 {
			name = id.Parts[0]
		} else if len(id.Parts) == 2 && (strings.EqualFold(id.Parts[0], fromAlias) || strings.EqualFold(id.Parts[0], fromName)) {
			name = id.Parts[1]
		} else {
			return collections.ColumnStoreColumn{}, -1, false
		}
		f, found := colTypeByLower[strings.ToLower(name)]
		if !found {
			return collections.ColumnStoreColumn{}, -1, false
		}
		slot, subPath, ok := schemaTbl.resolveIdent(&IdentExpr{Parts: []string{f.Name}})
		if !ok || subPath != "" {
			return collections.ColumnStoreColumn{}, -1, false
		}
		return f, slot, true
	}
	evalLit := func(e Expr) (query.Value, bool) {
		switch n := e.(type) {
		case *LiteralExpr:
			return n.Val, true
		case *ParamExpr:
			v, err := evalStaticParamExpr(n, params)
			if err != nil {
				return query.Value{}, false
			}
			return v, true
		}
		return query.Value{}, false
	}
	isSignedIntCol := func(vt collections.ColumnStoreValueType) bool {
		switch vt {
		case collections.ColumnStoreValueInt8,
			collections.ColumnStoreValueInt16,
			collections.ColumnStoreValueInt32,
			collections.ColumnStoreValueInt64:
			return true
		default:
			return false
		}
	}
	makePred := func(f collections.ColumnStoreColumn, slot int, op collections.ColumnZoneOp, v query.Value) (collections.ColumnZonePredicate, bool) {
		if v.IsNullOrMissing() {
			return collections.ColumnZonePredicate{}, false
		}
		p := collections.ColumnZonePredicate{
			Column:                f.Name,
			Op:                    op,
			RequireNoNullsToPrune: hasFallible,
		}
		if isSignedIntCol(f.ValueType) && v.Kind == query.KindInt64 {
			if slot < len(schemaTbl.scalarTypes) && schemaTbl.scalarTypes[slot] != "" && !isPlainIntDeclaredType(schemaTbl.scalarTypes[slot]) {
				return collections.ColumnZonePredicate{}, false
			}
			p.IntVal = v.I64
			return p, true
		}
		if f.ValueType == collections.ColumnStoreValueString && v.Kind == query.KindString {
			if slot < len(schemaTbl.scalarTypes) && schemaTbl.scalarTypes[slot] != "" && !isPlainStringDeclaredType(schemaTbl.scalarTypes[slot]) {
				return collections.ColumnZonePredicate{}, false
			}
			p.IsString = true
			p.StrVal = v.AsString()
			return p, true
		}
		return collections.ColumnZonePredicate{}, false
	}
	flipOp := func(op collections.ColumnZoneOp) (collections.ColumnZoneOp, bool) {
		switch op {
		case collections.ColumnZoneOpEq:
			return collections.ColumnZoneOpEq, true
		case collections.ColumnZoneOpNeq:
			return collections.ColumnZoneOpNeq, true
		case collections.ColumnZoneOpLt:
			return collections.ColumnZoneOpGt, true
		case collections.ColumnZoneOpLte:
			return collections.ColumnZoneOpGte, true
		case collections.ColumnZoneOpGt:
			return collections.ColumnZoneOpLt, true
		case collections.ColumnZoneOpGte:
			return collections.ColumnZoneOpLte, true
		default:
			return 0, false
		}
	}
	mapBinOp := func(op query.BinaryOp) (collections.ColumnZoneOp, bool) {
		switch op {
		case query.OpEq:
			return collections.ColumnZoneOpEq, true
		case query.OpNeq:
			return collections.ColumnZoneOpNeq, true
		case query.OpLt:
			return collections.ColumnZoneOpLt, true
		case query.OpLte:
			return collections.ColumnZoneOpLte, true
		case query.OpGt:
			return collections.ColumnZoneOpGt, true
		case query.OpGte:
			return collections.ColumnZoneOpGte, true
		default:
			return 0, false
		}
	}
	var preds []collections.ColumnZonePredicate
	for _, c := range conjuncts {
		// Stop at the first fallible conjunct so zone pruning never skips a
		// granule/part before an earlier conjunct could raise a runtime error.
		// Leading infallible conjuncts ahead of a later fallible conjunct still
		// carry RequireNoNullsToPrune: hasFallible for SQL 3-valued AND semantics.
		if !exprIsNonFallibleForTopK(c) {
			break
		}
		switch n := c.(type) {
		case *BinaryExpr:
			zop, ok := mapBinOp(n.Op)
			if !ok {
				continue
			}
			if f, slot, fok := resolveCol(n.Left); fok {
				if v, vok := evalLit(n.Right); vok {
					if p, pok := makePred(f, slot, zop, v); pok {
						preds = append(preds, p)
					}
				}
			} else if f, slot, fok := resolveCol(n.Right); fok {
				if fop, okFlip := flipOp(zop); okFlip {
					if v, vok := evalLit(n.Left); vok {
						if p, pok := makePred(f, slot, fop, v); pok {
							preds = append(preds, p)
						}
					}
				}
			}
		case *BetweenExpr:
			if n.Negated {
				continue
			}
			if f, slot, fok := resolveCol(n.Child); fok {
				if lo, ok1 := evalLit(n.Low); ok1 {
					if p, pok := makePred(f, slot, collections.ColumnZoneOpGte, lo); pok {
						preds = append(preds, p)
					}
				}
				if hi, ok2 := evalLit(n.High); ok2 {
					if p, pok := makePred(f, slot, collections.ColumnZoneOpLte, hi); pok {
						preds = append(preds, p)
					}
				}
			}
		}
	}
	return preds
}

func cb1b4IsUnsignedColType(vt collections.ColumnStoreValueType) bool {
	switch vt {
	case collections.ColumnStoreValueUint8,
		collections.ColumnStoreValueUint16,
		collections.ColumnStoreValueUint32,
		collections.ColumnStoreValueUint64:
		return true
	default:
		return false
	}
}

func cb1b4ReadProjectedValue(sl *collections.ProjectedColumnSlice, row int, isUnsigned bool, strBuf *[]byte) query.Value {
	if sl.Valid != nil && !sl.Valid[row] {
		if sl.Missing != nil && sl.Missing[row] {
			return query.MissingValue()
		}
		return query.NullValue()
	}
	switch sl.Kind {
	case collections.ProjectedColumnInt64:
		if row < len(sl.Int64s) {
			if isUnsigned {
				return query.Uint64Value(uint64(sl.Int64s[row]))
			}
			return query.Int64Value(sl.Int64s[row])
		}
	case collections.ProjectedColumnFloat64:
		if row < len(sl.Float64s) {
			return query.Float64Value(sl.Float64s[row])
		}
	case collections.ProjectedColumnBool:
		if row < len(sl.Bools) {
			return query.BoolValue(sl.Bools[row])
		}
	case collections.ProjectedColumnString:
		if len(sl.DictCodesU32) > 0 {
			code := int(sl.DictCodesU32[row])
			if code < 0 {
				return query.NullValue()
			}
			if len(sl.Dict) > 0 && code < len(sl.Dict) {
				return query.StringValue(sl.Dict[code])
			}
			if len(sl.DictBytes) > 0 && code < len(sl.DictBytes) {
				return query.StringValue(string(sl.DictBytes[code]))
			}
			if len(sl.DictOffsets) > code+1 {
				raw := sl.DictArena[sl.DictOffsets[code]:sl.DictOffsets[code+1]]
				return query.StringValue(string(raw))
			}
		} else if len(sl.DictCodes) > 0 {
			code := int(sl.DictCodes[row])
			if code < 0 {
				return query.NullValue()
			}
			if len(sl.Dict) > 0 && code < len(sl.Dict) {
				return query.StringValue(sl.Dict[code])
			}
			if len(sl.DictBytes) > 0 && code < len(sl.DictBytes) {
				return query.StringValue(string(sl.DictBytes[code]))
			}
			if len(sl.DictOffsets) > code+1 {
				raw := sl.DictArena[sl.DictOffsets[code]:sl.DictOffsets[code+1]]
				return query.StringValue(string(raw))
			}
		} else if row < len(sl.Strings) {
			return query.StringValue(sl.Strings[row])
		}
	case collections.ProjectedColumnBytes:
		if row < len(sl.Bytes) {
			raw := sl.Bytes[row]
			cp := make([]byte, len(raw))
			copy(cp, raw)
			return query.BytesValue(cp)
		}
	}
	_ = strBuf
	return query.NullValue()
}

// tryEvalColumnarWindowTopK streams only the columns referenced by a single
// physical columnar table Top-K query (e.g., q007 `firsts`) directly through a
// bounded per-partition reducer, spilling hash-partitioned mini-reduced chunks
// via internal/queryspill.Store whenever memory approaches ec.budget.limit.
func (ec *extendedExecCtx) tryEvalColumnarWindowTopK(
	stmt *SelectStmt,
	preResolvedWhere Expr,
	rnHint *rowNumberTopKHint,
) (*memTable, bool, error) {
	var outTbl *memTable
	handled, err := ec.evalColumnarWindowTopKCore(stmt, preResolvedWhere, rnHint, 0,
		func(schema *memTable) error {
			outTbl = schema
			return nil
		},
		func(outRow []query.Value) error {
			if err := ec.budget.addValues(outRow); err != nil {
				return err
			}
			outTbl.rows = append(outTbl.rows, outRow)
			return nil
		},
	)
	if err != nil || !handled {
		return nil, handled, err
	}
	return outTbl, true, nil
}

// tryEvalColumnarWindowTopKSpillable runs single-table columnar Window Top-K
// and streams reduced Top-K rows directly into a spillRowCollector partitioned
// on partColHint (e.g., q007 `firsts` partitioned on UserID to align with
// spilled `utot`). Returns an in-memory *memTable when output stays under
// spillTrigger, or a hash-partitioned *spilledCTERel backed by
// internal/queryspill.Store when output exceeds spillTrigger.
func (ec *extendedExecCtx) tryEvalColumnarWindowTopKSpillable(
	stmt *SelectStmt,
	cteName string,
	colAliases []string,
	rnHint *rowNumberTopKHint,
	partColHint string,
) (*memTable, *spilledCTERel, bool, error) {
	if !ec.canUseJoinCTESpill() || stmt == nil || rnHint == nil || rnHint.maxRN <= 0 {
		return nil, nil, false, nil
	}
	remBudget := ec.remainingSpillBudget()
	if remBudget <= 0 {
		return nil, nil, true, fmt.Errorf("%w: query memory limit exceeded (%d > %d bytes)", query.ErrMemoryLimitExceeded, ec.budget.used, ec.budget.limit)
	}
	// Reserve disjoint memory slices for the Top-K reducer and the output
	// spillRowCollector so overlapping replay + emit allocations never exceed ec.budget.
	workBudget := remBudget / 2
	collectorBudget := remBudget - workBudget
	if workBudget < 16<<10 {
		workBudget = remBudget
		collectorBudget = remBudget
	}
	numParts, maxOpen := chooseJoinSpillLayout(collectorBudget)
	spillTrigger := chooseJoinSpillTrigger(collectorBudget)

	var collector *spillRowCollector
	handled, err := ec.evalColumnarWindowTopKCore(stmt, nil, rnHint, workBudget,
		func(baseSchema *memTable) error {
			schema := normalizeDerivedMemTable(baseSchema, stmt)
			if len(colAliases) > 0 {
				if len(colAliases) != len(schema.columns) {
					return fmt.Errorf("%w: CTE %q declares %d columns, query produces %d", ErrSyntax, cteName, len(colAliases), len(schema.columns))
				}
				renamed := newMemTable(colAliases)
				renamed.inheritColumnMetadata(schema)
				schema = renamed
			}
			partSlot := -1
			if partColHint != "" {
				for i, cn := range schema.columns {
					if strings.EqualFold(cn, partColHint) {
						partSlot = i
						break
					}
				}
			}
			if partSlot < 0 && len(schema.columns) > 0 {
				partSlot = 0
			}
			collector = newSpillRowCollector(ec.ctx, schema, ec.budget, partSlot, numParts, maxOpen, collectorBudget, spillTrigger, "treedb-topk-cte-spill-*")
			return nil
		},
		func(outRow []query.Value) error {
			return collector.addRow(outRow)
		},
	)
	if err != nil {
		if collector != nil {
			collector.closeOnError()
		}
		return nil, nil, handled, err
	}
	if !handled || collector == nil {
		if collector != nil {
			collector.closeOnError()
		}
		return nil, nil, false, nil
	}
	tbl, spilledRel, fErr := collector.finish(ec.budget)
	if fErr != nil {
		return nil, nil, true, fErr
	}
	if spilledRel != nil {
		if hk := testJoinCTESpillHooks.Load(); hk != nil && hk.onCTESpill != nil {
			pCol := ""
			if spilledRel.partKeySlot >= 0 && spilledRel.partKeySlot < len(spilledRel.schema.columns) {
				pCol = spilledRel.schema.columns[spilledRel.partKeySlot]
			}
			hk.onCTESpill(cteName, pCol, spilledRel.totalRows, spilledRel.store.SpilledBytes())
		}
		return nil, spilledRel, true, nil
	}
	return tbl, nil, true, nil
}

func (ec *extendedExecCtx) evalColumnarWindowTopKCore(
	stmt *SelectStmt,
	preResolvedWhere Expr,
	rnHint *rowNumberTopKHint,
	maxWorkBudget int64,
	onSchema func(*memTable) error,
	emitRow func([]query.Value) error,
) (bool, error) {
	if ec == nil || stmt == nil || rnHint == nil || rnHint.maxRN <= 0 || ec.loadTable != nil {
		return false, nil
	}
	if len(stmt.With) > 0 || stmt.setOp != nil || stmt.recursive != nil || stmt.Values != nil {
		return false, nil
	}
	if ec.opts.MaxScanDocs > 0 {
		return false, nil
	}
	if stmt.From.Name == "" || stmt.From.Subquery != nil || stmt.From.TableFunc != nil || stmt.From.Lateral {
		return false, nil
	}
	if stmt.Join != nil || len(stmt.ExtraJoins) > 0 || stmt.Unnest != nil {
		return false, nil
	}
	if stmt.Distinct || stmt.Limit != nil || stmt.Offset != nil || len(stmt.GroupBy) > 0 || stmt.Having != nil || len(stmt.OrderBy) > 0 {
		return false, nil
	}
	if ec.hasCTE(stmt.From.Name) {
		return false, nil
	}

	whereExpr := stmt.Where
	if preResolvedWhere != nil {
		whereExpr = preResolvedWhere
	}
	if cb1b9ExprHasSubquery(whereExpr) {
		return false, nil
	}

	// Verify sole top-level simple Top-K window matching rnHint.
	rnIdx := -1
	var winExpr *WindowExpr
	for i, item := range stmt.Select {
		if item.Star || cb1b9ExprHasSubquery(item.Expr) || containsNonWindowAggregate(item.Expr) {
			return false, nil
		}
		if we, isWin := item.Expr.(*WindowExpr); isWin {
			wk, ok := matchSimpleTopKWindow(we)
			if rnIdx >= 0 || !ok || wk != rnHint.kind {
				return false, nil
			}
			rnIdx = i
			winExpr = we
			continue
		}
		if exprHasWindow(item.Expr) || !exprIsNonFallibleForTopK(item.Expr) {
			return false, nil
		}
	}
	if rnIdx < 0 || winExpr == nil {
		return false, nil
	}
	if rnHint.rnColIdx >= 0 && rnIdx != rnHint.rnColIdx {
		return false, nil
	}
	for _, ob := range stmt.OrderBy {
		if exprHasWindow(ob.Expr) || cb1b9ExprHasSubquery(ob.Expr) || containsNonWindowAggregate(ob.Expr) {
			return false, nil
		}
	}

	selIsPart, pErr := selectInvolvesPartitionedParent(ec.mgr, stmt)
	if pErr != nil {
		return false, pErr
	}
	if selIsPart {
		return false, nil
	}

	col, err := ec.mgr.OpenCollection(stmt.From.Name)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return false, nil
		}
		return false, err
	}
	meta := col.Meta()
	if meta.Options.ColumnStore == nil || !meta.Options.ColumnStore.Enabled {
		return false, nil
	}
	if selectHasMixedJSONWithLookup(stmt, meta, nil) {
		return false, nil
	}

	colTypeByLower := make(map[string]collections.ColumnStoreColumn, len(meta.Options.ColumnStore.Columns))
	allDeclaredLower := make(map[string]bool, len(meta.Options.ColumnStore.Columns))
	for _, f := range meta.Options.ColumnStore.Columns {
		low := strings.ToLower(f.Name)
		// Decline streaming Top-K when declared column names collide under
		// case folding (e.g. "AMOUNT" and "amount") so exact bindings survive.
		if allDeclaredLower[low] {
			return false, nil
		}
		allDeclaredLower[low] = true
		if !collections.ColumnarProjectedScanSupportsType(f.ValueType) {
			continue
		}
		if _, needsDecode := rowSchemaArrayReadDecodeTarget(meta.Options.RowSchema, f.Name); needsDecode {
			continue
		}
		colTypeByLower[low] = f
	}
	if len(colTypeByLower) == 0 {
		return false, nil
	}

	// Collect minimal set of referenced declared columns.
	fromAlias := stmt.From.Alias
	if fromAlias == "" {
		fromAlias = stmt.From.Name
	}
	reqSeen := make(map[string]bool)
	var reqCols []string
	var reqUnsigned []bool
	collectOk := true
	var collectCols func(e Expr)
	collectCols = func(e Expr) {
		if e == nil || !collectOk {
			return
		}
		switch n := e.(type) {
		case *IdentExpr:
			var name string
			if len(n.Parts) == 1 {
				name = n.Parts[0]
			} else if len(n.Parts) == 2 && (strings.EqualFold(n.Parts[0], fromAlias) || strings.EqualFold(n.Parts[0], stmt.From.Name)) {
				name = n.Parts[1]
			} else {
				collectOk = false
				return
			}
			low := strings.ToLower(name)
			f, ok := colTypeByLower[low]
			if !ok {
				collectOk = false
				return
			}
			if !reqSeen[low] {
				reqSeen[low] = true
				reqCols = append(reqCols, f.Name)
				reqUnsigned = append(reqUnsigned, cb1b4IsUnsignedColType(f.ValueType))
			}
		case *LiteralExpr, *ParamExpr:
		case *UnaryExpr:
			collectCols(n.Child)
		case *BinaryExpr:
			collectCols(n.Left)
			collectCols(n.Right)
		case *BetweenExpr:
			collectCols(n.Child)
			collectCols(n.Low)
			collectCols(n.High)
		case *InExpr:
			collectCols(n.Child)
			for _, item := range n.List {
				collectCols(item)
			}
		case *LikeExpr:
			collectCols(n.Child)
			collectCols(n.Pattern)
		case *CaseExpr:
			collectCols(n.Operand)
			collectCols(n.Else)
			for _, w := range n.Whens {
				collectCols(w.Cond)
				collectCols(w.Result)
			}
		case *FuncExpr:
			for _, a := range n.Args {
				collectCols(a)
			}
		case *CastExpr:
			collectCols(n.Expr)
		default:
			collectOk = false
		}
	}
	collectCols(whereExpr)
	whereCols := append([]string(nil), reqCols...)
	whereUnsigned := append([]bool(nil), reqUnsigned...)
	for i, item := range stmt.Select {
		if i == rnIdx {
			continue
		}
		collectCols(item.Expr)
	}
	for _, pe := range winExpr.Over.PartitionBy {
		collectCols(pe)
	}
	for _, ob := range winExpr.Over.OrderBy {
		collectCols(ob.Expr)
	}
	if !collectOk || len(reqCols) == 0 {
		return false, nil
	}

	// Build minimal schema memTable for expression compilation, preserving
	// statement context / database name / session lookup identically to sql/subquery.go.
	schemaTbl := newMemTable(reqCols)
	applyCollectionMemTableTypes(schemaTbl, meta)
	if stmt.From.Alias != "" {
		schemaTbl = schemaTbl.cloneWithAlias(stmt.From.Alias, stmt.From.Name)
	} else {
		schemaTbl = schemaTbl.cloneWithAlias(stmt.From.Name, stmt.From.Name)
	}
	schemaTbl.databaseName = DatabaseNameFromContext(ec.ctx)
	schemaTbl.catalogCtx = ec.ctx
	schemaTbl.sessionLookup = SessionParamLookupFromContext(ec.ctx)

	var whereCE *compiledMemExpr
	if whereExpr != nil {
		whereCE, err = compileMemExpr(whereExpr, schemaTbl, ec.params)
		if err != nil {
			return false, nil
		}
	}
	partCEs := make([]*compiledMemExpr, len(winExpr.Over.PartitionBy))
	for i, pe := range winExpr.Over.PartitionBy {
		partCEs[i], err = compileMemExpr(pe, schemaTbl, ec.params)
		if err != nil {
			return false, nil
		}
	}
	orderCEs := make([]*compiledMemExpr, len(winExpr.Over.OrderBy))
	for i, oe := range winExpr.Over.OrderBy {
		orderCEs[i], err = compileMemExpr(oe.Expr, schemaTbl, ec.params)
		if err != nil {
			return false, nil
		}
	}
	// Non-window payload projections in original SELECT order (excluding rnIdx).
	payloadExprs := make([]*compiledMemExpr, 0, len(stmt.Select)-1)
	outCols := make([]string, len(stmt.Select))
	for i, item := range stmt.Select {
		name := item.Alias
		if name == "" {
			name = schemaTbl.defaultProjectionName(item.Expr, fmt.Sprintf("col%d", i))
		}
		outCols[i] = name
		if i == rnIdx {
			continue
		}
		ce, cErr := compileMemExpr(item.Expr, schemaTbl, ec.params)
		if cErr != nil {
			return false, nil
		}
		payloadExprs = append(payloadExprs, ce)
	}

	// Set up bounded reducer with lazy internal/queryspill.Store fallback.
	var (
		budgetLimit  int64
		spillTrigger int64
		miniCap      int64
		numParts     = 32
		maxOpenFDs   = 32
	)
	if ec.budget != nil && ec.budget.limit > 0 {
		remaining := ec.budget.limit - ec.budget.used
		if remaining <= 0 {
			return true, fmt.Errorf("%w: query memory limit exceeded (%d > %d bytes)", query.ErrMemoryLimitExceeded, ec.budget.used, ec.budget.limit)
		}
		if maxWorkBudget > 0 && maxWorkBudget < remaining {
			remaining = maxWorkBudget
		}
		budgetLimit = remaining
		spillTrigger = remaining / 2
		if spillTrigger < 16<<10 {
			spillTrigger = 16 << 10
		}
		if spillTrigger > remaining {
			spillTrigger = remaining
		}
		miniCap = spillTrigger / 4
		if miniCap < 8<<10 {
			miniCap = 8 << 10
		}
		if miniCap > spillTrigger {
			miniCap = spillTrigger
		}
	}

	var (
		spillStore  *queryspill.Store
		spillCurMem atomic.Int64
		spillPkMem  atomic.Int64
		spilled     bool
		rowSeq      uint64
		errSpillHit = errors.New("window_topk: spill threshold reached")
	)
	defer func() {
		if spillStore != nil {
			spillStore.Close()
		}
	}()

	red := newCB1B4TopKReducer(rnHint.kind, rnHint.maxRN, winExpr.Over.OrderBy, len(partCEs) > 0, true)
	activateSpill := func() error {
		spilled = true
		spillStore = queryspill.NewWithMaxOpen(
			numParts,
			maxOpenFDs,
			budgetLimit,
			&spillCurMem,
			&spillPkMem,
			"",
			queryspill.WithTempDirPrefix("treedb-win-topk-*"),
			queryspill.WithErrMemoryLimit(query.ErrMemoryLimitExceeded),
		)
		if err := red.flushToSpillStore(spillStore, numParts, len(partCEs), len(orderCEs), len(payloadExprs), &spillCurMem, &spillPkMem, budgetLimit, red.bytesUsed); err != nil {
			return err
		}
		red.reset()
		return nil
	}

	rowBuf := make([]query.Value, len(reqCols))
	partBuf := make([]query.Value, len(partCEs))
	ordBuf := make([]query.Value, len(orderCEs))
	payBuf := make([]query.Value, len(payloadExprs))
	var strBuf []byte

	inMemCharge := func(delta int64) error {
		if spilled {
			if miniCap > 0 && red.bytesUsed+delta > miniCap {
				return errSpillHit
			}
			return nil
		}
		if spillTrigger > 0 && red.bytesUsed+delta > spillTrigger {
			return errSpillHit
		}
		return nil
	}

	zonePreds := cb1b9ExtractTopKZonePredicates(whereExpr, colTypeByLower, fromAlias, stmt.From.Name, schemaTbl, ec.params)
	if len(zonePreds) > 0 {
		windowTopKZonePredsCount.Add(int64(len(zonePreds)))
	}

	// CB1B-16: Typed, parallel, zero-boxing int64-partition-key Top-1 reducer
	// (e.g., q007 `firsts`: ROW_NUMBER() OVER (PARTITION BY UserID ORDER BY EventTime, WatchID) = 1).
	if !testDisableTypedInt64Top1.Load() &&
		rnHint.kind == windowTopKRowNumber && rnHint.maxRN == 1 &&
		len(winExpr.Over.PartitionBy) == 1 &&
		(len(winExpr.Over.OrderBy) == 1 || len(winExpr.Over.OrderBy) == 2) {
		if handled, tErr := ec.tryEvalTypedParallelInt64Top1(
			col, stmt, whereExpr, winExpr, rnIdx,
			fromAlias, colTypeByLower, reqCols, reqUnsigned, whereCols,
			schemaTbl, outCols, zonePreds, budgetLimit, onSchema, emitRow,
		); tErr != nil || handled {
			return handled, tErr
		}
	}

	var emittedAny bool
	scanOpts := collections.ColumnarBatchScanOptions{
		Workers:                       1, // deterministic global rowSeq tie-breaking & zero lock contention
		ZeroCopyGranules:              true,
		ZonePredicates:                zonePreds,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
	}
	if whereExpr != nil && len(whereCols) > 0 && len(whereCols) < len(reqCols) && exprIsNonFallibleForTopK(whereExpr) {
		whereSchemaTbl := newMemTable(whereCols)
		applyCollectionMemTableTypes(whereSchemaTbl, meta)
		if stmt.From.Alias != "" {
			whereSchemaTbl = whereSchemaTbl.cloneWithAlias(stmt.From.Alias, stmt.From.Name)
		} else {
			whereSchemaTbl = whereSchemaTbl.cloneWithAlias(stmt.From.Name, stmt.From.Name)
		}
		whereSchemaTbl.databaseName = schemaTbl.databaseName
		whereSchemaTbl.catalogCtx = schemaTbl.catalogCtx
		whereSchemaTbl.sessionLookup = schemaTbl.sessionLookup
		if wherePreCE, preErr := compileMemExpr(whereExpr, whereSchemaTbl, ec.params); preErr == nil {
			whereRowBuf := make([]query.Value, len(whereCols))
			var whereStrBuf []byte
			scanOpts.PreFilterColumns = whereCols
			scanOpts.PreFilterGranule = func(_ int, batch *collections.ProjectedColumnBatch) (bool, error) {
				for r := 0; r < batch.Rows; r++ {
					if r&1023 == 0 {
						if err := ec.ctx.Err(); err != nil {
							return false, err
						}
					}
					if batch.Visible != nil && !batch.Visible[r] {
						continue
					}
					for ci := range whereCols {
						whereRowBuf[ci] = cb1b4ReadProjectedValue(&batch.Columns[ci], r, whereUnsigned[ci], &whereStrBuf)
					}
					ok, err := wherePreCE.evalBool(whereRowBuf)
					if err != nil {
						return false, err
					}
					if ok {
						return true, nil
					}
				}
				return false, nil
			}
			windowTopKPreFilterActive.Add(1)
		}
	}
	// whereCols is the exact prefix reqCols[:nWhere]; decode only those columns
	// before evaluating whereCE so filtered-out rows skip decoding payload columns.
	nWhere := len(whereCols)
	windowTopKColumnarHits.Add(1)
	_, scanErr := col.ScanProjectedColumnsParallel(ec.ctx, reqCols, scanOpts, func(_ int, batch *collections.ProjectedColumnBatch) error {
		emittedAny = true
		for r := 0; r < batch.Rows; r++ {
			if r&1023 == 0 {
				if err := ec.ctx.Err(); err != nil {
					return err
				}
			}
			if batch.Visible != nil && !batch.Visible[r] {
				continue
			}
			if whereCE != nil && nWhere > 0 && nWhere < len(reqCols) {
				for ci := 0; ci < nWhere; ci++ {
					rowBuf[ci] = cb1b4ReadProjectedValue(&batch.Columns[ci], r, reqUnsigned[ci], &strBuf)
				}
				ok, err := whereCE.evalBool(rowBuf)
				if err != nil {
					return err
				}
				if !ok {
					continue
				}
				for ci := nWhere; ci < len(reqCols); ci++ {
					rowBuf[ci] = cb1b4ReadProjectedValue(&batch.Columns[ci], r, reqUnsigned[ci], &strBuf)
				}
			} else {
				for ci := range reqCols {
					rowBuf[ci] = cb1b4ReadProjectedValue(&batch.Columns[ci], r, reqUnsigned[ci], &strBuf)
				}
				if whereCE != nil {
					ok, err := whereCE.evalBool(rowBuf)
					if err != nil {
						return err
					}
					if !ok {
						continue
					}
				}
			}
			for i, ce := range partCEs {
				v, err := ce.eval(rowBuf)
				if err != nil {
					return err
				}
				partBuf[i] = v
			}
			for i, ce := range orderCEs {
				v, err := ce.eval(rowBuf)
				if err != nil {
					return err
				}
				ordBuf[i] = v
			}
			seq := rowSeq
			rowSeq++
			// Fast pre-check skips payload evaluation for rejected candidates.
			// Safe because matchSimpleTopKWindow/tryEvalColumnarWindowTopK require
			// exprIsNonFallibleForTopK on every payload projection.
			ph, h, accept := red.shouldAccept(partBuf, ordBuf, seq)
			if !accept {
				continue
			}
			for i, ce := range payloadExprs {
				v, err := ce.eval(rowBuf)
				if err != nil {
					return err
				}
				payBuf[i] = v
			}
			addErr := red.addWithPart(ph, h, partBuf, ordBuf, seq, payBuf, inMemCharge, nil)
			if errors.Is(addErr, errSpillHit) {
				if !spilled {
					if err := activateSpill(); err != nil {
						return err
					}
				} else {
					if err := red.flushToSpillStore(spillStore, numParts, len(partCEs), len(orderCEs), len(payloadExprs), &spillCurMem, &spillPkMem, budgetLimit, red.bytesUsed); err != nil {
						return err
					}
					red.reset()
				}
				// Insert the triggering row into the empty mini-reducer, bypassing
				// miniCap but still enforcing the hard remaining query budget.
				hardCharge := func(delta int64) error {
					if ec.budget != nil && ec.budget.limit > 0 && ec.budget.used+spillCurMem.Load()+red.bytesUsed+delta > ec.budget.limit {
						return fmt.Errorf("%w: query memory limit exceeded (%d > %d bytes)", query.ErrMemoryLimitExceeded, ec.budget.used+spillCurMem.Load()+red.bytesUsed+delta, ec.budget.limit)
					}
					return nil
				}
				if err := red.add(partBuf, ordBuf, seq, payBuf, hardCharge, nil); err != nil {
					return err
				}
				continue
			}
			if addErr != nil {
				return addErr
			}
		}
		return nil
	})
	if scanErr != nil {
		if !emittedAny && errors.Is(scanErr, collections.ErrColumnQueryPlanUnsupported) {
			return false, nil
		}
		return false, scanErr
	}

	outTbl := buildColumnarTopKOutputSchema(stmt, rnIdx, outCols, schemaTbl)
	if onSchema != nil {
		if err := onSchema(outTbl); err != nil {
			return true, err
		}
	}

	emitFromReducer := func(rd *cb1b4TopKReducer) error {
		for i := range rd.parts {
			err := rd.emitPartition(&rd.parts[i], func(en cb1b4TopKEntry, rank int64) error {
				outRow := make([]query.Value, len(outCols))
				pIdx := 0
				for ci := range outCols {
					if ci == rnIdx {
						outRow[ci] = query.Int64Value(rank)
					} else {
						outRow[ci] = en.payload[pIdx]
						pIdx++
					}
				}
				return emitRow(outRow)
			})
			rd.parts[i] = cb1b4TopKPartition{}
			if err != nil {
				return err
			}
		}
		return nil
	}

	if !spilled {
		redBytes := red.bytesUsed
		if ec.budget != nil && redBytes > 0 {
			if err := ec.budget.addBytes(redBytes); err != nil {
				ec.budget.releaseBytes(redBytes)
				red.reset()
				return false, err
			}
		}
		emitErr := emitFromReducer(red)
		red.reset()
		if ec.budget != nil && redBytes > 0 {
			ec.budget.releaseBytes(redBytes)
		}
		if emitErr != nil {
			return false, emitErr
		}
	} else {
		// Flush remaining mini-reducer rows, seal, and reduce partition-by-partition.
		if err := red.flushToSpillStore(spillStore, numParts, len(partCEs), len(orderCEs), len(payloadExprs), &spillCurMem, &spillPkMem, budgetLimit, red.bytesUsed); err != nil {
			return false, err
		}
		red.reset()
		if err := spillStore.SealForRead(); err != nil {
			return false, err
		}
		if hk := testCB1B4TopKSpillHook.Load(); hk != nil && *hk != nil {
			(*hk)(spillStore.SpilledBytes(), spillStore.SpilledChunks())
		}
		var scratch []byte
		partRed := newCB1B4TopKReducer(rnHint.kind, rnHint.maxRN, winExpr.Over.OrderBy, len(partCEs) > 0, true)
		for p := 0; p < numParts; p++ {
			if !spillStore.HasSpilled(p) {
				continue
			}
			if ec.budget != nil && ec.budget.limit > 0 {
				readNeed := int64(spillStore.ReaderBufSize()) + spillStore.PartitionMaxChunkBytes(p)
				if ec.budget.used+spillCurMem.Load()+readNeed > ec.budget.limit {
					return false, fmt.Errorf("%w: query memory limit exceeded (%d > %d bytes)", query.ErrMemoryLimitExceeded, ec.budget.used+spillCurMem.Load()+readNeed, ec.budget.limit)
				}
			}
			partRed.reset()
			var bucketCharged int64
			replayCharge := func(delta int64) error {
				if delta <= 0 {
					return nil
				}
				if ec.budget != nil && ec.budget.limit > 0 && ec.budget.used+spillCurMem.Load()+delta > ec.budget.limit {
					return fmt.Errorf("%w: query memory limit exceeded (%d > %d bytes)", query.ErrMemoryLimitExceeded, ec.budget.used+spillCurMem.Load()+delta, ec.budget.limit)
				}
				if err := ec.budget.addBytes(delta); err != nil {
					return err
				}
				bucketCharged += delta
				return nil
			}
			replayRelease := func(delta int64) {
				if delta <= 0 {
					return
				}
				if delta > bucketCharged {
					delta = bucketCharged
				}
				ec.budget.releaseBytes(delta)
				bucketCharged -= delta
			}
			releaseBucket := func() {
				if bucketCharged > 0 {
					ec.budget.releaseBytes(bucketCharged)
					bucketCharged = 0
				}
			}
			readErr := spillStore.ForEachChunk(ec.ctx, p, &scratch, func(chunk []byte, recs int) error {
				cur := chunk
				for i := 0; i < recs; i++ {
					if len(cur) < 8 {
						return errors.New("window topk spill: truncated seq")
					}
					seq := binary.LittleEndian.Uint64(cur[:8])
					cur = cur[8:]
					pk, rest, err := cb1b4ReadSpillTuple(cur, len(partCEs))
					if err != nil {
						return err
					}
					okv, rest, err := cb1b4ReadSpillTuple(rest, len(orderCEs))
					if err != nil {
						return err
					}
					pay, rest, err := cb1b4ReadSpillTuple(rest, len(payloadExprs))
					if err != nil {
						return err
					}
					cur = rest
					if err := partRed.add(pk, okv, seq, pay, replayCharge, replayRelease); err != nil {
						return err
					}
				}
				return nil
			})
			spillStore.ReleasePartition(p)
			if readErr != nil {
				partRed.reset()
				releaseBucket()
				return false, readErr
			}
			emitErr := emitFromReducer(partRed)
			partRed.reset()
			releaseBucket()
			if emitErr != nil {
				return false, emitErr
			}
		}
		partRed.reset()
	}

	return true, nil
}

func buildColumnarTopKOutputSchema(stmt *SelectStmt, rnIdx int, outCols []string, schemaTbl *memTable) *memTable {
	outTbl := newMemTable(outCols)
	for i, item := range stmt.Select {
		if i == rnIdx {
			continue
		}
		if id, ok := item.Expr.(*IdentExpr); ok {
			if slot, subPath, resolved := schemaTbl.resolveIdent(id); resolved && subPath == "" {
				if slot < len(schemaTbl.scalarTypes) && schemaTbl.scalarTypes[slot] != "" {
					setMemScalarType(&outTbl.scalarTypes, i, schemaTbl.scalarTypes[slot])
				}
				if slot < len(schemaTbl.dbTypes) && schemaTbl.dbTypes[slot] != "" {
					setMemScalarType(&outTbl.dbTypes, i, schemaTbl.dbTypes[slot])
				}
				if schemaTbl.isPGArray(slot) {
					markAsPGArrayCol(&outTbl.asPGArrayCols, i)
				}
				if schemaTbl.isJSONB(slot) {
					markAsPGArrayCol(&outTbl.asJSONBCols, i)
				}
				if schemaTbl.isDecodedJSON(slot) {
					markAsPGArrayCol(&outTbl.decodedJSONCols, i)
				}
			}
		}
	}
	return outTbl
}

// --- CB1B-16: Typed parallel zero-boxing int64-key Top-1 reducer (q007) ---

const (
	maxTypedTop1Payloads   = 4
	typedTop1EntryMemBytes = int64(96) // map key + 56B pointer-free entry + Go map bucket overhead
)

type typedTop1PayKind uint8

const (
	typedPayInt64 typedTop1PayKind = iota + 1
	typedPayUint64
	typedPayFloat64
	typedPayBool
)

type typedTop1Entry struct {
	ord0, ord1             int64
	pay                    [maxTypedTop1Payloads]int64
	ordNull, payNull, miss uint8
}

type typedTop1Row struct {
	key int64
	en  typedTop1Entry
}

type typedTop1OrderSpec struct {
	nOrd, colIdx0, colIdx1             int
	unsigned0, unsigned1, desc0, desc1 bool
	nullsLast0, nullsLast1             bool
}

type typedTop1OutCol struct {
	isRN, fromPartKey bool
	payIdx            int
	kind              typedTop1PayKind
}

type typedTop1Pred struct {
	kind    uint8 // 1=int64, 2=string, 3=isNull, 4=isNotNull
	colIdx  int
	op      collections.ColumnZoneOp
	intVal  int64
	strB    []byte
	zoneIdx int
}

func typedTop1HashShard(k int64, mask uint64) int {
	x := uint64(k)
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return int(x & mask)
}

func typedTop1BetterVals(ord0, ord1 int64, ordNull uint8, cur *typedTop1Entry, s *typedTop1OrderSpec) bool {
	if cN, eN := (ordNull&1) != 0, (cur.ordNull&1) != 0; cN != eN {
		return cN != s.nullsLast0
	} else if !cN && ord0 != cur.ord0 {
		less := ord0 < cur.ord0
		if s.unsigned0 {
			less = uint64(ord0) < uint64(cur.ord0)
		}
		return less != s.desc0
	}
	if s.nOrd < 2 {
		return false
	}
	if cN, eN := (ordNull&2) != 0, (cur.ordNull&2) != 0; cN != eN {
		return cN != s.nullsLast1
	} else if !cN && ord1 != cur.ord1 {
		less := ord1 < cur.ord1
		if s.unsigned1 {
			less = uint64(ord1) < uint64(cur.ord1)
		}
		return less != s.desc1
	}
	return false
}

func typedTop1PayKindForCol(vt collections.ColumnStoreValueType) (typedTop1PayKind, bool) {
	switch vt {
	case collections.ColumnStoreValueInt8, collections.ColumnStoreValueInt16,
		collections.ColumnStoreValueInt32, collections.ColumnStoreValueInt64:
		return typedPayInt64, true
	case collections.ColumnStoreValueUint8, collections.ColumnStoreValueUint16,
		collections.ColumnStoreValueUint32, collections.ColumnStoreValueUint64:
		return typedPayUint64, true
	case collections.ColumnStoreValueFloat32, collections.ColumnStoreValueDouble:
		return typedPayFloat64, true
	case collections.ColumnStoreValueBool:
		return typedPayBool, true
	}
	return 0, false
}

func typedTop1EvalZoneCmp(c int, op collections.ColumnZoneOp) bool {
	switch op {
	case collections.ColumnZoneOpEq:
		return c == 0
	case collections.ColumnZoneOpNeq:
		return c != 0
	case collections.ColumnZoneOpLt:
		return c < 0
	case collections.ColumnZoneOpLte:
		return c <= 0
	case collections.ColumnZoneOpGt:
		return c > 0
	case collections.ColumnZoneOpGte:
		return c >= 0
	}
	return false
}

func resolveTypedTop1Ident(
	e Expr, fromAlias, fromName string,
	colTypeByLower map[string]collections.ColumnStoreColumn,
	reqColIdxByLower map[string]int,
) (collections.ColumnStoreColumn, int, bool) {
	id, ok := e.(*IdentExpr)
	if !ok {
		return collections.ColumnStoreColumn{}, -1, false
	}
	var name string
	if len(id.Parts) == 1 {
		name = id.Parts[0]
	} else if len(id.Parts) == 2 && (strings.EqualFold(id.Parts[0], fromAlias) || strings.EqualFold(id.Parts[0], fromName)) {
		name = id.Parts[1]
	} else {
		return collections.ColumnStoreColumn{}, -1, false
	}
	low := strings.ToLower(name)
	f, ok1 := colTypeByLower[low]
	idx, ok2 := reqColIdxByLower[low]
	return f, idx, ok1 && ok2
}

// compileTypedTop1Preds binds conjunctive WHERE predicates directly to the exact
// ColumnZonePredicates extracted by cb1b9ExtractTopKZonePredicates plus IS [NOT] NULL.
func compileTypedTop1Preds(
	whereExpr Expr, fromAlias, fromName string,
	colTypeByLower map[string]collections.ColumnStoreColumn,
	reqColIdxByLower map[string]int,
	zonePreds []collections.ColumnZonePredicate,
) ([]typedTop1Pred, bool) {
	if whereExpr == nil {
		return nil, true
	}
	var preds []typedTop1Pred
	expectedZone, okAll := 0, true
	var walk func(Expr)
	walk = func(e Expr) {
		if !okAll || e == nil {
			return
		}
		if b, ok := e.(*BinaryExpr); ok && b.Op == query.OpAnd {
			walk(b.Left)
			walk(b.Right)
			return
		}
		if !exprIsNonFallibleForTopK(e) {
			okAll = false
			return
		}
		switch n := e.(type) {
		case *BinaryExpr:
			switch n.Op {
			case query.OpEq, query.OpNeq, query.OpLt, query.OpLte, query.OpGt, query.OpGte:
				expectedZone++
			default:
				okAll = false
			}
		case *BetweenExpr:
			if n.Negated {
				okAll = false
				return
			}
			expectedZone += 2
		case *UnaryExpr:
			if n.Op != query.OpIsNull && n.Op != query.OpIsNotNull {
				okAll = false
				return
			}
			_, colIdx, ok := resolveTypedTop1Ident(n.Child, fromAlias, fromName, colTypeByLower, reqColIdxByLower)
			if !ok {
				okAll = false
				return
			}
			k := uint8(3)
			if n.Op == query.OpIsNotNull {
				k = 4
			}
			preds = append(preds, typedTop1Pred{kind: k, colIdx: colIdx, zoneIdx: -1})
		default:
			okAll = false
		}
	}
	walk(whereExpr)
	if !okAll || len(zonePreds) != expectedZone {
		return nil, false
	}
	for zi, zp := range zonePreds {
		colIdx, ok := reqColIdxByLower[strings.ToLower(zp.Column)]
		if !ok {
			return nil, false
		}
		if zp.IsString {
			preds = append(preds, typedTop1Pred{kind: 2, colIdx: colIdx, op: zp.Op, strB: []byte(zp.StrVal), zoneIdx: zi})
		} else {
			preds = append(preds, typedTop1Pred{kind: 1, colIdx: colIdx, op: zp.Op, intVal: zp.IntVal, zoneIdx: zi})
		}
	}
	return preds, true
}

func buildTypedTop1DictLUT(sl *collections.ProjectedColumnSlice, p *typedTop1Pred, lutBuf *[]uint8) bool {
	if len(sl.DictCodesU32) == 0 && len(sl.DictCodes) == 0 {
		return false
	}
	nDict := max(len(sl.Dict), len(sl.DictBytes), len(sl.DictOffsets)-1)
	if cap(*lutBuf) < nDict {
		*lutBuf = make([]uint8, nDict)
	} else {
		*lutBuf = (*lutBuf)[:nDict]
	}
	lut := *lutBuf
	for c := 0; c < nDict; c++ {
		var raw []byte
		if len(sl.DictOffsets) > nDict {
			raw = sl.DictArena[sl.DictOffsets[c]:sl.DictOffsets[c+1]]
		} else if len(sl.DictBytes) >= nDict {
			raw = sl.DictBytes[c]
		} else {
			raw = []byte(sl.Dict[c])
		}
		if typedTop1EvalZoneCmp(bytes.Compare(raw, p.strB), p.op) {
			lut[c] = 1
		} else {
			lut[c] = 0
		}
	}
	return true
}

func evalTypedTop1PredsBatch(
	batch *collections.ProjectedColumnBatch, preds []typedTop1Pred, luts [][]uint8,
	actBuf []int, lutBuf []bool,
) ([]int, []bool) {
	if len(preds) > len(lutBuf) {
		actBuf, lutBuf = make([]int, 0, len(preds)), make([]bool, len(preds))
	} else {
		actBuf, lutBuf = actBuf[:0], lutBuf[:len(preds)]
	}
	for pi := range preds {
		if preds[pi].zoneIdx >= 0 && batch.IsZonePredicateAlwaysTrue(preds[pi].zoneIdx) {
			continue
		}
		actBuf = append(actBuf, pi)
		if preds[pi].kind == 2 {
			lutBuf[pi] = buildTypedTop1DictLUT(&batch.Columns[preds[pi].colIdx], &preds[pi], &luts[pi])
		}
	}
	return actBuf, lutBuf
}

func evalTypedTop1PredRow(batch *collections.ProjectedColumnBatch, p *typedTop1Pred, lut []uint8, hasLUT bool, r int) bool {
	sl := &batch.Columns[p.colIdx]
	isNull := sl.Valid != nil && !sl.Valid[r]
	switch p.kind {
	case 3:
		return isNull
	case 4:
		return !isNull
	case 1:
		return !isNull && r < len(sl.Int64s) && typedTop1EvalZoneCmp(cmp.Compare(sl.Int64s[r], p.intVal), p.op)
	case 2:
		if isNull {
			return false
		}
		if hasLUT {
			if len(sl.DictCodesU32) > 0 {
				if r >= len(sl.DictCodesU32) {
					return false
				}
				code := sl.DictCodesU32[r]
				return uint64(code) < uint64(len(lut)) && lut[code] != 0
			}
			return r < len(sl.DictCodes) && sl.DictCodes[r] >= 0 && int(sl.DictCodes[r]) < len(lut) && lut[sl.DictCodes[r]] != 0
		}
		return r < len(sl.Strings) && typedTop1EvalZoneCmp(bytes.Compare([]byte(sl.Strings[r]), p.strB), p.op)
	}
	return false
}

func (ec *extendedExecCtx) tryEvalTypedParallelInt64Top1(
	col *collections.Collection, stmt *SelectStmt, whereExpr Expr, winExpr *WindowExpr,
	rnIdx int, fromAlias string, colTypeByLower map[string]collections.ColumnStoreColumn,
	reqCols []string, reqUnsigned []bool, whereCols []string,
	schemaTbl *memTable, outCols []string, zonePreds []collections.ColumnZonePredicate,
	budgetLimit int64, onSchema func(*memTable) error, emitRow func([]query.Value) error,
) (bool, error) {
	reqColIdxByLower := make(map[string]int, len(reqCols))
	for i, name := range reqCols {
		reqColIdxByLower[strings.ToLower(name)] = i
	}
	partCol, partColIdx, ok := resolveTypedTop1Ident(winExpr.Over.PartitionBy[0], fromAlias, stmt.From.Name, colTypeByLower, reqColIdxByLower)
	partKind, pkOK := typedTop1PayKindForCol(partCol.ValueType)
	if !ok || !pkOK || (partKind != typedPayInt64 && partKind != typedPayUint64) {
		return false, nil
	}
	partUnsigned := reqUnsigned[partColIdx]

	ordSpec := typedTop1OrderSpec{nOrd: len(winExpr.Over.OrderBy)}
	for i, ob := range winExpr.Over.OrderBy {
		oc, oIdx, oOk := resolveTypedTop1Ident(ob.Expr, fromAlias, stmt.From.Name, colTypeByLower, reqColIdxByLower)
		okKind, okK := typedTop1PayKindForCol(oc.ValueType)
		if !oOk || !okK || (okKind != typedPayInt64 && okKind != typedPayUint64) {
			return false, nil
		}
		nullsLast := ob.NullsLast
		if !ob.HasNullsOrder {
			nullsLast = !ob.Desc
		}
		if i == 0 {
			ordSpec.colIdx0, ordSpec.unsigned0, ordSpec.desc0, ordSpec.nullsLast0 = oIdx, reqUnsigned[oIdx], ob.Desc, nullsLast
		} else {
			ordSpec.colIdx1, ordSpec.unsigned1, ordSpec.desc1, ordSpec.nullsLast1 = oIdx, reqUnsigned[oIdx], ob.Desc, nullsLast
		}
	}

	outPlan := make([]typedTop1OutCol, len(stmt.Select))
	var payColIdx [maxTypedTop1Payloads]int
	var payKind [maxTypedTop1Payloads]typedTop1PayKind
	nPay := 0
	for i, item := range stmt.Select {
		if i == rnIdx {
			outPlan[i] = typedTop1OutCol{isRN: true}
			continue
		}
		pc, pIdx, pOk := resolveTypedTop1Ident(item.Expr, fromAlias, stmt.From.Name, colTypeByLower, reqColIdxByLower)
		if !pOk {
			return false, nil
		}
		if pIdx == partColIdx {
			outPlan[i] = typedTop1OutCol{fromPartKey: true}
			continue
		}
		pk, kOk := typedTop1PayKindForCol(pc.ValueType)
		if !kOk {
			return false, nil
		}
		slot := -1
		for j := 0; j < nPay; j++ {
			if payColIdx[j] == pIdx {
				slot = j
				break
			}
		}
		if slot < 0 {
			if nPay >= maxTypedTop1Payloads {
				return false, nil
			}
			slot, payColIdx[nPay], payKind[nPay] = nPay, pIdx, pk
			nPay++
		}
		outPlan[i] = typedTop1OutCol{payIdx: slot, kind: pk}
	}

	preds, predsOK := compileTypedTop1Preds(whereExpr, fromAlias, stmt.From.Name, colTypeByLower, reqColIdxByLower, zonePreds)
	if !predsOK {
		return false, nil
	}

	scanWorkers := ec.opts.Workers
	if scanWorkers <= 0 {
		scanWorkers = runtime.GOMAXPROCS(0)
	}
	scanWorkers = max(1, min(scanWorkers, 16))
	var spillTrigger, stageMax, shardMapCap int64
	numParts := 32
	if scanWorkers >= 4 && (budgetLimit == 0 || budgetLimit > 4<<20) {
		numParts = 64
	}
	maxOpenFDs := 32
	shardBatchCap := 64
	if budgetLimit > 0 {
		if budgetLimit < 32<<10 {
			return false, nil
		}
		if budgetLimit <= 4<<20 {
			spillTrigger = min(max(budgetLimit/8, int64(16<<10)), budgetLimit-16<<10)
		} else {
			spillTrigger = budgetLimit / 2
		}
		stageMax = budgetLimit - spillTrigger
		// Preserve full 32-way spill fan-out under tight budgets (never collapsing
		// numParts below 32) so per-partition replay memory matches the boxed path.
		shardMapCap = max(int64(1024), spillTrigger/int64(numParts))
		if budgetLimit < 512<<10 {
			maxOpenFDs = min(numParts, 8)
		} else {
			maxOpenFDs = min(numParts, 32)
		}
		// Bound total per-worker shard staging buffers to <= stageMax/4; drop to
		// scanWorkers=1 (zero shardBufs) when budget is too tight for parallel staging.
		rowBytes := int64(unsafe.Sizeof(typedTop1Row{}))
		scratchLimit := stageMax / 4
		for scanWorkers > 1 && int64(scanWorkers)*int64(numParts)*int64(shardBatchCap)*rowBytes > scratchLimit {
			if shardBatchCap > 8 {
				shardBatchCap >>= 1
			} else {
				scanWorkers--
			}
		}
	}
	shardMask := uint64(numParts - 1)
	recSize := 8 + 8*ordSpec.nOrd + 8*nPay + 3

	var (
		spillInitMu    sync.Mutex
		spillStore     *queryspill.Store
		spillCurMem    atomic.Int64
		spillPkMem     atomic.Int64
		liveShardBytes atomic.Int64
		spilled        atomic.Bool
		emittedAny     atomic.Bool
	)
	defer func() {
		if spillStore != nil {
			spillStore.Close()
		}
	}()

	ensureSpillStore := func() *queryspill.Store {
		spillInitMu.Lock()
		defer spillInitMu.Unlock()
		if spillStore == nil {
			spillStore = queryspill.NewWithMaxOpen(
				numParts, maxOpenFDs, stageMax, &spillCurMem, &spillPkMem, "",
				queryspill.WithTempDirPrefix("treedb-win-topk-*"),
				queryspill.WithErrMemoryLimit(query.ErrMemoryLimitExceeded),
			)
			spilled.Store(true)
		}
		return spillStore
	}

	// 1:1 shard-to-spill-partition table: each shard owns disjoint hash keys,
	// eliminating cross-worker map duplication and serial merge overhead, and
	// flushing a shard writes straight into its single matching spill partition.
	type typedTop1Shard struct {
		mu         sync.Mutex
		entries    map[int64]typedTop1Entry
		entryBytes int64
	}
	shards := make([]typedTop1Shard, numParts)

	flushShardLocked := func(p int, sh *typedTop1Shard) error {
		if len(sh.entries) == 0 {
			return nil
		}
		store := ensureSpillStore()
		chunkCap := 64 << 10
		if stageMax > 0 {
			chunkCap = int(min(int64(chunkCap), max(int64(recSize*16), stageMax/4)))
		}
		allocCap := min(chunkCap, len(sh.entries)*recSize)
		if stageMax > 0 && !queryspill.TryReserveAtomicMem(&spillCurMem, &spillPkMem, int64(allocCap), stageMax) {
			allocCap = recSize
			if !queryspill.TryReserveAtomicMem(&spillCurMem, &spillPkMem, int64(allocCap), stageMax) {
				return fmt.Errorf("%w: query memory limit exceeded (%d > %d bytes)", query.ErrMemoryLimitExceeded, spillCurMem.Load()+int64(allocCap), budgetLimit)
			}
		} else if stageMax <= 0 {
			spillCurMem.Add(int64(allocCap))
		}
		defer spillCurMem.Add(-int64(allocCap))
		buf := make([]byte, 0, allocCap)
		count := 0
		var rec [8 + 16 + 8*maxTypedTop1Payloads + 3]byte
		for k, en := range sh.entries {
			binary.LittleEndian.PutUint64(rec[0:8], uint64(k))
			binary.LittleEndian.PutUint64(rec[8:16], uint64(en.ord0))
			off := 16
			if ordSpec.nOrd == 2 {
				binary.LittleEndian.PutUint64(rec[off:off+8], uint64(en.ord1))
				off += 8
			}
			for j := 0; j < nPay; j++ {
				binary.LittleEndian.PutUint64(rec[off:off+8], uint64(en.pay[j]))
				off += 8
			}
			rec[off], rec[off+1], rec[off+2] = en.ordNull, en.payNull, en.miss
			buf = append(buf, rec[:recSize]...)
			count++
			if len(buf)+recSize > allocCap {
				if err := store.AppendChunk(p, buf, count); err != nil {
					return err
				}
				buf, count = buf[:0], 0
			}
		}
		if count > 0 {
			if err := store.AppendChunk(p, buf, count); err != nil {
				return err
			}
		}
		if sh.entryBytes > 0 {
			liveShardBytes.Add(-sh.entryBytes)
		}
		sh.entries, sh.entryBytes = nil, 0
		return nil
	}

	applyShardBatch := func(p int, rows []typedTop1Row) error {
		sh := &shards[p]
		if scanWorkers > 1 {
			sh.mu.Lock()
			defer sh.mu.Unlock()
		}
		for i := range rows {
			r := &rows[i]
			if cur, exists := sh.entries[r.key]; exists {
				if typedTop1BetterVals(r.en.ord0, r.en.ord1, r.en.ordNull, &cur, &ordSpec) {
					sh.entries[r.key] = r.en
				}
				continue
			}
			if (shardMapCap > 0 && sh.entryBytes+typedTop1EntryMemBytes > shardMapCap) ||
				(spillTrigger > 0 && len(sh.entries) > 0 && liveShardBytes.Load()+typedTop1EntryMemBytes > spillTrigger) {
				if err := flushShardLocked(p, sh); err != nil {
					return err
				}
			}
			if sh.entries == nil {
				initCap := 256
				if shardMapCap > 0 {
					initCap = max(16, min(initCap, int(shardMapCap/typedTop1EntryMemBytes)))
				}
				sh.entries = make(map[int64]typedTop1Entry, initCap)
			}
			sh.entries[r.key] = r.en
			sh.entryBytes += typedTop1EntryMemBytes
			liveShardBytes.Add(typedTop1EntryMemBytes)
		}
		return nil
	}

	type typedTop1Worker struct {
		hasNullPart, nullMiss bool
		nullEntry             typedTop1Entry
		dictLUTs, preLUTs     [][]uint8
		shardBufs             [][]typedTop1Row
	}
	workers := make([]typedTop1Worker, scanWorkers)
	for i := range workers {
		if len(preds) > 0 {
			workers[i].dictLUTs = make([][]uint8, len(preds))
			workers[i].preLUTs = make([][]uint8, len(preds))
		}
		if scanWorkers > 1 {
			workers[i].shardBufs = make([][]typedTop1Row, numParts)
		}
	}

	readPayloads := func(batch *collections.ProjectedColumnBatch, r int, dst *typedTop1Entry) {
		var pNull, pMiss uint8
		for j := 0; j < nPay; j++ {
			sl := &batch.Columns[payColIdx[j]]
			if sl.Valid != nil && !sl.Valid[r] {
				pNull |= 1 << uint(j)
				if sl.Missing != nil && sl.Missing[r] {
					pMiss |= 1 << uint(j)
				}
				continue
			}
			switch payKind[j] {
			case typedPayInt64, typedPayUint64:
				if r < len(sl.Int64s) {
					dst.pay[j] = sl.Int64s[r]
				} else {
					pNull |= 1 << uint(j)
				}
			case typedPayFloat64:
				if r < len(sl.Float64s) {
					dst.pay[j] = int64(math.Float64bits(sl.Float64s[r]))
				} else {
					pNull |= 1 << uint(j)
				}
			case typedPayBool:
				if r < len(sl.Bools) {
					if sl.Bools[r] {
						dst.pay[j] = 1
					}
				} else {
					pNull |= 1 << uint(j)
				}
			}
		}
		dst.payNull, dst.miss = pNull, pMiss
	}

	scanOpts := collections.ColumnarBatchScanOptions{
		Workers: scanWorkers, ZeroCopyGranules: true, ZonePredicates: zonePreds,
		AcceptDictCodesU32: true, SkipStringDictMaterialization: true, SkipDictBytesMaterialization: true,
	}
	hasPreFilter := len(preds) > 0 && len(whereCols) > 0 && len(whereCols) < len(reqCols)
	if hasPreFilter {
		scanOpts.PreFilterColumns = whereCols
		scanOpts.PreFilterGranule = func(workerID int, batch *collections.ProjectedColumnBatch) (bool, error) {
			if batch.Rows == 0 {
				return false, nil
			}
			w := &workers[workerID]
			var actBuf [16]int
			var lutBuf [16]bool
			active, hasLUT := evalTypedTop1PredsBatch(batch, preds, w.preLUTs, actBuf[:], lutBuf[:])
			vis := batch.Visible
			if len(active) == 0 {
				if vis == nil {
					return true, nil
				}
				for r := 0; r < batch.Rows; r++ {
					if vis[r] {
						return true, nil
					}
				}
				return false, nil
			}
			for r := 0; r < batch.Rows; r++ {
				if r&4095 == 0 {
					if err := ec.ctx.Err(); err != nil {
						return false, err
					}
				}
				if vis != nil && !vis[r] {
					continue
				}
				pass := true
				for _, pi := range active {
					if !evalTypedTop1PredRow(batch, &preds[pi], w.preLUTs[pi], hasLUT[pi], r) {
						pass = false
						break
					}
				}
				if pass {
					return true, nil
				}
			}
			return false, nil
		}
	}

	_, scanErr := col.ScanProjectedColumnsParallel(ec.ctx, reqCols, scanOpts, func(workerID int, batch *collections.ProjectedColumnBatch) error {
		emittedAny.Store(true)
		if batch.Rows == 0 {
			return nil
		}
		w := &workers[workerID]
		var actBuf [16]int
		var lutBuf [16]bool
		var active []int
		var hasLUT []bool
		if len(preds) > 0 {
			active, hasLUT = evalTypedTop1PredsBatch(batch, preds, w.dictLUTs, actBuf[:], lutBuf[:])
		}

		vis := batch.Visible
		partSl := &batch.Columns[partColIdx]
		partInts, partValid, partMiss := partSl.Int64s, partSl.Valid, partSl.Missing
		ord0Ints, ord0Valid := batch.Columns[ordSpec.colIdx0].Int64s, batch.Columns[ordSpec.colIdx0].Valid
		var ord1Ints []int64
		var ord1Valid []bool
		if ordSpec.nOrd == 2 {
			ord1Ints, ord1Valid = batch.Columns[ordSpec.colIdx1].Int64s, batch.Columns[ordSpec.colIdx1].Valid
		}

		for r := 0; r < batch.Rows; r++ {
			if r&4095 == 0 {
				if err := ec.ctx.Err(); err != nil {
					return err
				}
			}
			if vis != nil && !vis[r] {
				continue
			}
			if len(active) > 0 {
				pass := true
				for _, pi := range active {
					if !evalTypedTop1PredRow(batch, &preds[pi], w.dictLUTs[pi], hasLUT[pi], r) {
						pass = false
						break
					}
				}
				if !pass {
					continue
				}
			}

			var ord0, ord1 int64
			var ordNull uint8
			if (ord0Valid != nil && !ord0Valid[r]) || r >= len(ord0Ints) {
				ordNull |= 1
			} else {
				ord0 = ord0Ints[r]
			}
			if ordSpec.nOrd == 2 {
				if (ord1Valid != nil && !ord1Valid[r]) || r >= len(ord1Ints) {
					ordNull |= 2
				} else {
					ord1 = ord1Ints[r]
				}
			}

			if (partValid != nil && !partValid[r]) || r >= len(partInts) {
				if !w.hasNullPart || typedTop1BetterVals(ord0, ord1, ordNull, &w.nullEntry, &ordSpec) {
					en := typedTop1Entry{ord0: ord0, ord1: ord1, ordNull: ordNull}
					readPayloads(batch, r, &en)
					w.nullEntry, w.hasNullPart = en, true
					w.nullMiss = partMiss != nil && r < len(partMiss) && partMiss[r]
				}
				continue
			}

			k := partInts[r]
			p := typedTop1HashShard(k, shardMask)
			if scanWorkers == 1 {
				sh := &shards[p]
				if cur, exists := sh.entries[k]; exists {
					if !typedTop1BetterVals(ord0, ord1, ordNull, &cur, &ordSpec) {
						continue
					}
					en := typedTop1Entry{ord0: ord0, ord1: ord1, ordNull: ordNull}
					readPayloads(batch, r, &en)
					sh.entries[k] = en
					continue
				}
				if (shardMapCap > 0 && sh.entryBytes+typedTop1EntryMemBytes > shardMapCap) ||
					(spillTrigger > 0 && len(sh.entries) > 0 && liveShardBytes.Load()+typedTop1EntryMemBytes > spillTrigger) {
					if err := flushShardLocked(p, sh); err != nil {
						return err
					}
				}
				if sh.entries == nil {
					initCap := 256
					if shardMapCap > 0 {
						initCap = max(16, min(initCap, int(shardMapCap/typedTop1EntryMemBytes)))
					}
					sh.entries = make(map[int64]typedTop1Entry, initCap)
				}
				en := typedTop1Entry{ord0: ord0, ord1: ord1, ordNull: ordNull}
				readPayloads(batch, r, &en)
				sh.entries[k] = en
				sh.entryBytes += typedTop1EntryMemBytes
				liveShardBytes.Add(typedTop1EntryMemBytes)
				continue
			}

			en := typedTop1Entry{ord0: ord0, ord1: ord1, ordNull: ordNull}
			readPayloads(batch, r, &en)
			sb := w.shardBufs[p]
			if sb == nil {
				sb = make([]typedTop1Row, 0, shardBatchCap)
			}
			sb = append(sb, typedTop1Row{key: k, en: en})
			if len(sb) == shardBatchCap {
				if err := applyShardBatch(p, sb); err != nil {
					return err
				}
				sb = sb[:0]
			}
			w.shardBufs[p] = sb
		}
		if scanWorkers > 1 {
			for p, sb := range w.shardBufs {
				if len(sb) > 0 {
					if err := applyShardBatch(p, sb); err != nil {
						return err
					}
					w.shardBufs[p] = sb[:0]
				}
			}
		}
		return nil
	})
	// Release scan-phase per-worker scratch before replay and emission.
	for i := range workers {
		workers[i].shardBufs = nil
		workers[i].dictLUTs = nil
		workers[i].preLUTs = nil
	}
	if scanErr != nil {
		if !emittedAny.Load() && errors.Is(scanErr, collections.ErrColumnQueryPlanUnsupported) {
			return false, nil
		}
		return false, scanErr
	}
	windowTopKColumnarHits.Add(1)
	windowTopKTypedInt64Top1Hits.Add(1)
	if hasPreFilter {
		windowTopKPreFilterActive.Add(1)
	}

	outTbl := buildColumnarTopKOutputSchema(stmt, rnIdx, outCols, schemaTbl)
	if onSchema != nil {
		if err := onSchema(outTbl); err != nil {
			return true, err
		}
	}

	nOut := len(outCols)
	fillRow := func(outRow []query.Value, partKey int64, partIsNull, partIsMiss bool, en *typedTop1Entry) {
		for ci, spec := range outPlan {
			switch {
			case spec.isRN:
				outRow[ci] = query.Int64Value(1)
			case spec.fromPartKey:
				if partIsNull {
					if partIsMiss {
						outRow[ci] = query.MissingValue()
					} else {
						outRow[ci] = query.NullValue()
					}
				} else if partUnsigned {
					outRow[ci] = query.Uint64Value(uint64(partKey))
				} else {
					outRow[ci] = query.Int64Value(partKey)
				}
			case (en.payNull & (1 << uint(spec.payIdx))) != 0:
				if (en.miss & (1 << uint(spec.payIdx))) != 0 {
					outRow[ci] = query.MissingValue()
				} else {
					outRow[ci] = query.NullValue()
				}
			case spec.kind == typedPayInt64:
				outRow[ci] = query.Int64Value(en.pay[spec.payIdx])
			case spec.kind == typedPayUint64:
				outRow[ci] = query.Uint64Value(uint64(en.pay[spec.payIdx]))
			case spec.kind == typedPayFloat64:
				outRow[ci] = query.Float64Value(math.Float64frombits(uint64(en.pay[spec.payIdx])))
			case spec.kind == typedPayBool:
				outRow[ci] = query.BoolValue(en.pay[spec.payIdx] != 0)
			}
		}
	}
	emitMap := func(m map[int64]typedTop1Entry) error {
		rem := len(m)
		if rem == 0 {
			return nil
		}
		const slabRows = 4096
		slab := make([]query.Value, min(rem, slabRows)*nOut)
		off := 0
		for k, en := range m {
			if off+nOut > len(slab) {
				slab = make([]query.Value, min(rem, slabRows)*nOut)
				off = 0
			}
			row := slab[off : off+nOut : off+nOut]
			off += nOut
			rem--
			fillRow(row, k, false, false, &en)
			if err := emitRow(row); err != nil {
				return err
			}
		}
		return nil
	}

	var mergedHasNull, mergedNullMiss bool
	var mergedNullEntry typedTop1Entry
	for i := range workers {
		if workers[i].hasNullPart && (!mergedHasNull || typedTop1BetterVals(workers[i].nullEntry.ord0, workers[i].nullEntry.ord1, workers[i].nullEntry.ordNull, &mergedNullEntry, &ordSpec)) {
			mergedNullEntry, mergedHasNull, mergedNullMiss = workers[i].nullEntry, true, workers[i].nullMiss
		}
	}

	if !spilled.Load() {
		var totalBytes int64
		for p := range shards {
			totalBytes += shards[p].entryBytes
		}
		if ec.budget != nil && totalBytes > 0 {
			if err := ec.budget.addBytes(totalBytes); err != nil {
				ec.budget.releaseBytes(totalBytes)
				return true, err
			}
		}
		var emitErr error
		for p := range shards {
			if emitErr = emitMap(shards[p].entries); emitErr != nil {
				break
			}
			shards[p].entries = nil
		}
		if ec.budget != nil && totalBytes > 0 {
			ec.budget.releaseBytes(totalBytes)
		}
		if emitErr != nil {
			return true, emitErr
		}
		if mergedHasNull {
			row := make([]query.Value, nOut)
			fillRow(row, 0, true, mergedNullMiss, &mergedNullEntry)
			return true, emitRow(row)
		}
		return true, nil
	}

	for p := range shards {
		if err := flushShardLocked(p, &shards[p]); err != nil {
			return true, err
		}
	}
	if err := spillStore.SealForRead(); err != nil {
		return true, err
	}
	if hk := testCB1B4TopKSpillHook.Load(); hk != nil && *hk != nil {
		(*hk)(spillStore.SpilledBytes(), spillStore.SpilledChunks())
	}

	var scratch []byte
	for p := 0; p < numParts; p++ {
		if !spillStore.HasSpilled(p) {
			continue
		}
		if ec.budget != nil && ec.budget.limit > 0 {
			readNeed := int64(spillStore.ReaderBufSize()) + spillStore.PartitionMaxChunkBytes(p)
			if ec.budget.used+spillCurMem.Load()+readNeed > ec.budget.limit {
				return true, fmt.Errorf("%w: query memory limit exceeded (%d > %d bytes)", query.ErrMemoryLimitExceeded, ec.budget.used+spillCurMem.Load()+readNeed, ec.budget.limit)
			}
		}
		partMap := make(map[int64]typedTop1Entry)
		var bucketCharged int64
		releaseBucket := func() {
			if bucketCharged > 0 {
				ec.budget.releaseBytes(bucketCharged)
				bucketCharged = 0
			}
		}
		readErr := spillStore.ForEachChunk(ec.ctx, p, &scratch, func(chunk []byte, recs int) error {
			if len(chunk) < recs*recSize {
				return errors.New("window topk typed spill: truncated chunk")
			}
			cur := chunk
			for i := 0; i < recs; i++ {
				k := int64(binary.LittleEndian.Uint64(cur[0:8]))
				en := typedTop1Entry{ord0: int64(binary.LittleEndian.Uint64(cur[8:16]))}
				off := 16
				if ordSpec.nOrd == 2 {
					en.ord1 = int64(binary.LittleEndian.Uint64(cur[off : off+8]))
					off += 8
				}
				for j := 0; j < nPay; j++ {
					en.pay[j] = int64(binary.LittleEndian.Uint64(cur[off : off+8]))
					off += 8
				}
				en.ordNull, en.payNull, en.miss = cur[off], cur[off+1], cur[off+2]
				cur = cur[recSize:]

				if existing, exists := partMap[k]; exists {
					if typedTop1BetterVals(en.ord0, en.ord1, en.ordNull, &existing, &ordSpec) {
						partMap[k] = en
					}
					continue
				}
				if ec.budget != nil && ec.budget.limit > 0 {
					if ec.budget.used+spillCurMem.Load()+typedTop1EntryMemBytes > ec.budget.limit {
						return fmt.Errorf("%w: query memory limit exceeded (%d > %d bytes)", query.ErrMemoryLimitExceeded, ec.budget.used+spillCurMem.Load()+typedTop1EntryMemBytes, ec.budget.limit)
					}
					if err := ec.budget.addBytes(typedTop1EntryMemBytes); err != nil {
						ec.budget.releaseBytes(typedTop1EntryMemBytes)
						return err
					}
					bucketCharged += typedTop1EntryMemBytes
				}
				partMap[k] = en
			}
			return nil
		})
		spillStore.ReleasePartition(p)
		if readErr != nil {
			releaseBucket()
			return true, readErr
		}
		emitErr := emitMap(partMap)
		partMap = nil
		releaseBucket()
		if emitErr != nil {
			return true, emitErr
		}
	}
	if mergedHasNull {
		row := make([]query.Value, nOut)
		fillRow(row, 0, true, mergedNullMiss, &mergedNullEntry)
		return true, emitRow(row)
	}
	return true, nil
}
