package sql

import (
	"fmt"
	"strings"

	"treedb.dev/query"
)

const maxFlattenClonedASTNodes = 4096

type flattenCloneBudget struct {
	remaining int
}

func (b *flattenCloneBudget) take() bool {
	if b == nil {
		return true
	}
	if b.remaining <= 0 {
		return false
	}
	b.remaining--
	return true
}

// flattenSelectDerivedTables returns a copy-on-write rewritten *SelectStmt with
// provably equivalent single-table derived tables flattened into their parent
// query so the native columnar fast path can execute them directly without
// materializing an intermediate memTable.
//
// It never mutates the input AST (parsed ASTs may be cached/shared across
// executions). Only call this when evaluating at top-level (outer == nil).
func flattenSelectDerivedTables(stmt *SelectStmt) *SelectStmt {
	budget := &flattenCloneBudget{remaining: maxFlattenClonedASTNodes}
	return flattenSelectDerivedTablesWithBudget(stmt, budget)
}

func flattenSelectDerivedTablesWithBudget(stmt *SelectStmt, budget *flattenCloneBudget) *SelectStmt {
	if stmt == nil || stmt.recursive != nil || stmt.Values != nil {
		return stmt
	}

	var out *SelectStmt
	ensureCopy := func() *SelectStmt {
		if out == nil {
			cp := *stmt
			cp.pkFast = nil
			out = &cp
		}
		return out
	}

	// 1. Recursively flatten CTE bodies (independent scopes with outer == nil).
	if len(stmt.With) > 0 {
		var newWith []*CTEDef
		for i, cte := range stmt.With {
			if cte == nil || cte.Query == nil {
				continue
			}
			flatQ := flattenSelectDerivedTablesWithBudget(cte.Query, budget)
			if flatQ != cte.Query {
				if newWith == nil {
					newWith = make([]*CTEDef, len(stmt.With))
					copy(newWith, stmt.With)
				}
				cteCopy := *cte
				cteCopy.Query = flatQ
				newWith[i] = &cteCopy
			}
		}
		if newWith != nil {
			ensureCopy().With = newWith
		}
	}

	// Set-op queries flatten each branch individually when evaluated; only CTEs
	// needed rewriting at the wrapper level.
	if stmt.setOp != nil {
		if out != nil {
			return out
		}
		return stmt
	}

	// 2. Recursively flatten FROM subquery bottom-up.
	cur := stmt
	if out != nil {
		cur = out
	}
	if cur.From.Subquery != nil {
		flatSub := flattenSelectDerivedTablesWithBudget(cur.From.Subquery, budget)
		if flatSub != cur.From.Subquery {
			ensureCopy().From.Subquery = flatSub
			cur = out
		}
	}

	// 3. Recursively flatten JOIN subqueries internally (without pulling them
	// into the outer join).
	if cur.Join != nil && cur.Join.Subquery != nil {
		flatJ := flattenSelectDerivedTablesWithBudget(cur.Join.Subquery, budget)
		if flatJ != cur.Join.Subquery {
			jCopy := *cur.Join
			jCopy.Subquery = flatJ
			ensureCopy().Join = &jCopy
			cur = out
		}
	}
	if len(cur.ExtraJoins) > 0 {
		var newExtra []*JoinClause
		for i, ej := range cur.ExtraJoins {
			if ej == nil || ej.Subquery == nil {
				continue
			}
			flatEJ := flattenSelectDerivedTablesWithBudget(ej.Subquery, budget)
			if flatEJ != ej.Subquery {
				if newExtra == nil {
					newExtra = make([]*JoinClause, len(cur.ExtraJoins))
					copy(newExtra, cur.ExtraJoins)
				}
				ejCopy := *ej
				ejCopy.Subquery = flatEJ
				newExtra[i] = &ejCopy
			}
		}
		if newExtra != nil {
			ensureCopy().ExtraJoins = newExtra
			cur = out
		}
	}

	// 4. Attempt to flatten cur.From.Subquery into cur itself.
	if flat := tryFlattenSingleTableDerivedWithBudget(cur, budget); flat != nil {
		return flat
	}
	if out != nil {
		return out
	}
	return stmt
}

// tryFlattenSingleTableDerived flattens:
//
//	SELECT <outer...> FROM (SELECT <inner_expr AS alias, ...> FROM <base> [WHERE <inner_where>]) [AS t] [WHERE <outer_where>] ...
//
// into a single SELECT over <base>. Returns nil if any soundness guard declines
// flattening.
func tryFlattenSingleTableDerived(outer *SelectStmt) *SelectStmt {
	return tryFlattenSingleTableDerivedWithBudget(outer, &flattenCloneBudget{remaining: maxFlattenClonedASTNodes})
}

func tryFlattenSingleTableDerivedWithBudget(outer *SelectStmt, budget *flattenCloneBudget) *SelectStmt {
	if outer == nil || outer.setOp != nil || outer.recursive != nil || outer.Values != nil {
		return nil
	}
	if outer.Join != nil || len(outer.ExtraJoins) > 0 || outer.Unnest != nil {
		return nil
	}
	if outer.From.Lateral || outer.From.Subquery == nil || outer.From.Name != "" || outer.From.TableFunc != nil {
		return nil
	}
	if len(outer.From.ColumnAliases) > 0 {
		return nil
	}

	inner := outer.From.Subquery
	if inner.setOp != nil || inner.recursive != nil || inner.Values != nil {
		return nil
	}
	if len(inner.With) > 0 {
		return nil
	}
	if inner.From.Name == "" || inner.From.Subquery != nil || inner.From.TableFunc != nil || inner.From.Lateral {
		return nil
	}
	if len(inner.From.ColumnAliases) > 0 {
		return nil
	}
	if inner.Join != nil || len(inner.ExtraJoins) > 0 || inner.Unnest != nil {
		return nil
	}
	if len(inner.GroupBy) > 0 || inner.Having != nil || inner.Distinct {
		return nil
	}
	if inner.Limit != nil || inner.Offset != nil || len(inner.OrderBy) > 0 || inner.Locking != nil {
		return nil
	}
	if len(inner.Select) == 0 {
		return nil
	}

	// Build inner output column -> expression map. Reject *, unaliased non-ident
	// expressions, duplicate output names, aggregates, windows, volatile funcs,
	// subqueries, and unknown AST nodes.
	innerMap := make(map[string]Expr, len(inner.Select))
	for _, item := range inner.Select {
		if item.Star || item.Expr == nil {
			return nil
		}
		var outName string
		if item.Alias != "" {
			outName = item.Alias
		} else if id, ok := item.Expr.(*IdentExpr); ok && len(id.Parts) > 0 {
			outName = id.Parts[len(id.Parts)-1]
		} else {
			return nil
		}
		if _, dup := innerMap[outName]; dup {
			return nil
		}
		if !flattenExprIsPureInnerSelect(item.Expr) || containsAggregate(item.Expr) {
			return nil
		}
		innerMap[outName] = item.Expr
	}

	// Validate inner.Where (moved intact, never duplicated; uncorrelated scalar
	// subqueries such as q024's CounterID = (SELECT ...) are allowed).
	if inner.Where != nil && !flattenExprIsSafeInnerWhere(inner.Where) {
		return nil
	}

	// Decline if any outer expression contains a subquery (prevents accidental
	// capture or missed substitution inside nested scopes) or *.
	for _, item := range outer.Select {
		if item.Star || item.Expr == nil {
			return nil
		}
		if flattenExprHasSubquery(item.Expr) {
			return nil
		}
	}
	if flattenExprHasSubquery(outer.Where) || flattenExprHasSubquery(outer.Having) ||
		flattenExprHasSubquery(outer.Limit) || flattenExprHasSubquery(outer.Offset) {
		return nil
	}
	for _, ge := range outer.GroupBy {
		if flattenExprHasSubquery(ge) {
			return nil
		}
	}
	for _, ob := range outer.OrderBy {
		if flattenExprHasSubquery(ob.Expr) {
			return nil
		}
	}

	derivedAlias := outer.From.Alias

	// Collect explicit outer SELECT aliases (exact for bare ORDER BY binding;
	// lower-cased for collision detection when synthesizing aliases).
	explicitAliasCount := make(map[string]int, len(outer.Select))
	explicitAliasFold := make(map[string]bool, len(outer.Select))
	for _, item := range outer.Select {
		if item.Alias != "" {
			explicitAliasCount[item.Alias]++
			explicitAliasFold[strings.ToLower(item.Alias)] = true
		}
	}
	unambigExplicitOuterAlias := func(name string) bool {
		return name != "" && explicitAliasCount[name] == 1
	}

	// Substitute derived-table column references simultaneously (never
	// recursively into replacement expressions). Save remaining budget so a
	// rejected rewrite does not consume the budget of outer levels.
	savedBudget := 0
	if budget != nil {
		savedBudget = budget.remaining
	}
	restoreBudget := func() {
		if budget != nil {
			budget.remaining = savedBudget
		}
	}
	subst := &derivedSubst{
		derivedAlias: derivedAlias,
		innerMap:     innerMap,
		usedCols:     make(map[string]bool, len(innerMap)),
		budget:       budget,
		ok:           true,
	}

	newSelect := make([]SelectItem, len(outer.Select))
	outerHasAgg := len(outer.GroupBy) > 0 || outer.Having != nil
	for i, item := range outer.Select {
		newExpr := subst.expr(item.Expr)
		if !subst.ok {
			restoreBudget()
			return nil
		}
		newAlias := item.Alias
		if newAlias == "" {
			fallback := fmt.Sprintf("col%d", i)
			origTop, origDerived := selectItemLabels(item, fallback)
			candTop, candDerived := selectItemLabels(SelectItem{Expr: newExpr}, fallback)
			if candTop != origTop || candDerived != origDerived {
				// Never synthesize an explicit alias when derivedLabel differs from
				// topLabel (e.g. d.a -> breaks normalizeDerivedMemTable shortening),
				// or when origTop collides case-insensitively with an existing
				// explicit outer SELECT alias.
				if origDerived != origTop || explicitAliasFold[strings.ToLower(origTop)] {
					restoreBudget()
					return nil
				}
				newAlias = origTop
			}
		}
		if !outerHasAgg && containsNonWindowAggregate(newExpr) {
			outerHasAgg = true
		}
		newSelect[i] = SelectItem{Expr: newExpr, Alias: newAlias}
	}

	var newWhere Expr
	if outer.Where != nil {
		newWhere = subst.expr(outer.Where)
		if !subst.ok || (inner.Where != nil && exprHasEvalRiskForFilterReorder(newWhere)) {
			restoreBudget()
			return nil
		}
	}

	var newGroupBy []Expr
	if len(outer.GroupBy) > 0 {
		newGroupBy = make([]Expr, len(outer.GroupBy))
		for i, ge := range outer.GroupBy {
			if lit, ok := ge.(*LiteralExpr); ok && lit.Val.Kind == query.KindInt64 {
				newGroupBy[i] = ge
				continue
			}
			if id, ok := ge.(*IdentExpr); ok && len(id.Parts) == 1 {
				if _, inInner := innerMap[id.Parts[0]]; !inInner && unambigExplicitOuterAlias(id.Parts[0]) {
					newGroupBy[i] = ge
					continue
				}
			}
			ne := subst.expr(ge)
			if !subst.ok {
				restoreBudget()
				return nil
			}
			// Never let a substituted bare integer literal be reinterpreted as a positional ordinal.
			if lit, ok := ne.(*LiteralExpr); ok && lit.Val.Kind == query.KindInt64 {
				restoreBudget()
				return nil
			}
			newGroupBy[i] = ne
		}
	}

	var newHaving Expr
	if outer.Having != nil {
		newHaving = subst.expr(outer.Having)
		if !subst.ok {
			restoreBudget()
			return nil
		}
	}

	var newOrderBy []OrderByItem
	if len(outer.OrderBy) > 0 {
		newOrderBy = make([]OrderByItem, len(outer.OrderBy))
		for i, ob := range outer.OrderBy {
			if lit, ok := ob.Expr.(*LiteralExpr); ok && lit.Val.Kind == query.KindInt64 {
				newOrderBy[i] = ob
				continue
			}
			if id, ok := ob.Expr.(*IdentExpr); ok && len(id.Parts) == 1 && unambigExplicitOuterAlias(id.Parts[0]) {
				newOrderBy[i] = ob
				continue
			}
			ne := subst.expr(ob.Expr)
			if !subst.ok {
				restoreBudget()
				return nil
			}
			// Never let a substituted bare integer literal be reinterpreted as a positional ordinal.
			if lit, ok := ne.(*LiteralExpr); ok && lit.Val.Kind == query.KindInt64 {
				restoreBudget()
				return nil
			}
			// Never let a substituted ORDER BY column become a bare identifier
			// that collides (case-insensitively) with an outer SELECT alias.
			if id, ok := ne.(*IdentExpr); ok && len(id.Parts) == 1 {
				for _, selItem := range newSelect {
					if selItem.Alias != "" && strings.EqualFold(selItem.Alias, id.Parts[0]) {
						restoreBudget()
						return nil
					}
				}
			}
			if !outerHasAgg && containsNonWindowAggregate(ne) {
				outerHasAgg = true
			}
			newOrderBy[i] = OrderByItem{
				Expr:          ne,
				Desc:          ob.Desc,
				NullsLast:     ob.NullsLast,
				HasNullsOrder: ob.HasNullsOrder,
			}
		}
	}

	// Do not move outer WHERE ahead of any fallible inner projection (even if
	// referenced), and do not drop unused inner projections that can fail.
	for name, innerExpr := range innerMap {
		if outer.Where == nil && subst.usedCols[name] {
			continue
		}
		if !flattenExprIsProvablyNonFallible(innerExpr) {
			restoreBudget()
			return nil
		}
	}

	// Native GROUP BY substitutes output aliases ahead of base columns; decline
	// flattening if an explicit/preserved outer alias collides with a different
	// base column referenced inside substituted expressions.
	if outerHasAgg {
		aliasExprs := make(map[string]Expr, len(newSelect))
		for _, item := range newSelect {
			if item.Alias != "" {
				aliasExprs[item.Alias] = item.Expr
			}
		}
		if len(aliasExprs) > 0 {
			isSafeRef := func(name string) bool {
				ae, exists := aliasExprs[name]
				if !exists {
					return true
				}
				if id, ok := ae.(*IdentExpr); ok && len(id.Parts) == 1 && id.Parts[0] == name {
					return true
				}
				return false
			}
			checkNoCollision := func(e Expr) bool {
				return !exprHasUnsafeBaseColRef(e, isSafeRef)
			}
			for _, item := range newSelect {
				if !checkNoCollision(item.Expr) {
					restoreBudget()
					return nil
				}
			}
			for _, ge := range newGroupBy {
				if !checkNoCollision(ge) {
					restoreBudget()
					return nil
				}
			}
			if !checkNoCollision(newHaving) {
				restoreBudget()
				return nil
			}
			for _, ob := range newOrderBy {
				if id, ok := ob.Expr.(*IdentExpr); ok && len(id.Parts) == 1 && unambigExplicitOuterAlias(id.Parts[0]) {
					continue
				}
				if !checkNoCollision(ob.Expr) {
					restoreBudget()
					return nil
				}
			}
		}
	}

	// Combine inner.Where and rewritten outer.Where with inner.Where on the left.
	var combinedWhere Expr
	switch {
	case inner.Where != nil && newWhere != nil:
		combinedWhere = &BinaryExpr{Op: query.OpAnd, Left: inner.Where, Right: newWhere}
	case inner.Where != nil:
		combinedWhere = inner.Where
	default:
		combinedWhere = newWhere
	}

	flat := *outer
	flat.pkFast = nil
	flat.From = inner.From
	flat.Select = newSelect
	flat.Where = combinedWhere
	flat.GroupBy = newGroupBy
	flat.Having = newHaving
	flat.OrderBy = newOrderBy
	flat.HasExtended = selectStmtNeedsExtended(&flat)
	return &flat
}

// flattenExprIsPureInnerSelect reports whether e is safe to substitute (and
// potentially duplicate) from an inner derived-table SELECT list into the outer
// query.
func flattenExprIsPureInnerSelect(e Expr) bool {
	return flattenExprCheck(e, false)
}

// flattenExprIsSafeInnerWhere reports whether e is safe to lift intact from an
// inner derived-table WHERE clause into the outer WHERE clause. Uncorrelated
// scalar/IN/EXISTS subqueries are allowed here (e.g. q024).
func flattenExprIsSafeInnerWhere(e Expr) bool {
	return flattenExprCheck(e, true)
}

func flattenExprCheck(e Expr, allowSubquery bool) bool {
	if e == nil {
		return true
	}
	switch n := e.(type) {
	case *IdentExpr, *LiteralExpr, *ParamExpr:
		return true
	case *BinaryExpr:
		return flattenExprCheck(n.Left, allowSubquery) && flattenExprCheck(n.Right, allowSubquery)
	case *UnaryExpr:
		return flattenExprCheck(n.Child, allowSubquery)
	case *CastExpr:
		if isFixedCharCastExpr(n) {
			return false
		}
		return flattenExprCheck(n.Expr, allowSubquery)
	case *InExpr:
		if !flattenExprCheck(n.Child, allowSubquery) {
			return false
		}
		for _, item := range n.List {
			if !flattenExprCheck(item, allowSubquery) {
				return false
			}
		}
		return true
	case *BetweenExpr:
		return flattenExprCheck(n.Child, allowSubquery) &&
			flattenExprCheck(n.Low, allowSubquery) &&
			flattenExprCheck(n.High, allowSubquery)
	case *LikeExpr:
		return flattenExprCheck(n.Child, allowSubquery) && flattenExprCheck(n.Pattern, allowSubquery)
	case *JSONPathExpr:
		return flattenExprCheck(n.Target, allowSubquery)
	case *ArrayExpr:
		for _, el := range n.Elements {
			if !flattenExprCheck(el, allowSubquery) {
				return false
			}
		}
		return true
	case *SubscriptExpr:
		return flattenExprCheck(n.Target, allowSubquery) && flattenExprCheck(n.Index, allowSubquery)
	case *CaseExpr:
		if !flattenExprCheck(n.Operand, allowSubquery) || !flattenExprCheck(n.Else, allowSubquery) {
			return false
		}
		for _, w := range n.Whens {
			if !flattenExprCheck(w.Cond, allowSubquery) || !flattenExprCheck(w.Result, allowSubquery) {
				return false
			}
		}
		return true
	case *FuncExpr:
		if isVolatileDecorrelateFuncName(n.Name) || isAggregateFuncName(n.Name) || len(n.OrderBy) > 0 || len(n.WithinGroup) > 0 || n.Distinct {
			return false
		}
		switch n.Name {
		case "JSONB_AGG", "JSON_AGG", "PERCENTILE_CONT", "PERCENTILE_DISC",
			"BIT_AND", "BIT_OR", "STDDEV", "STDDEV_POP", "STDDEV_SAMP",
			"VARIANCE", "VAR_POP", "VAR_SAMP":
			return false
		}
		for _, a := range n.Args {
			if !flattenExprCheck(a, allowSubquery) {
				return false
			}
		}
		return true
	case *SubqueryExpr:
		return allowSubquery && !selectHasVolatileDecorrelate(n.Query)
	case *InSubqueryExpr:
		return allowSubquery && flattenExprCheck(n.Child, true) && !selectHasVolatileDecorrelate(n.Query)
	case *ExistsExpr:
		return allowSubquery && !selectHasVolatileDecorrelate(n.Query)
	case *WindowExpr:
		return false
	default:
		// Fail closed on any internal or future AST node type.
		return false
	}
}

func flattenExprHasSubquery(e Expr) bool {
	if e == nil {
		return false
	}
	switch n := e.(type) {
	case *SubqueryExpr, *InSubqueryExpr, *ExistsExpr:
		return true
	case *BinaryExpr:
		return flattenExprHasSubquery(n.Left) || flattenExprHasSubquery(n.Right)
	case *UnaryExpr:
		return flattenExprHasSubquery(n.Child)
	case *CastExpr:
		return flattenExprHasSubquery(n.Expr)
	case *InExpr:
		if flattenExprHasSubquery(n.Child) {
			return true
		}
		for _, it := range n.List {
			if flattenExprHasSubquery(it) {
				return true
			}
		}
		return false
	case *BetweenExpr:
		return flattenExprHasSubquery(n.Child) || flattenExprHasSubquery(n.Low) || flattenExprHasSubquery(n.High)
	case *LikeExpr:
		return flattenExprHasSubquery(n.Child) || flattenExprHasSubquery(n.Pattern)
	case *JSONPathExpr:
		return flattenExprHasSubquery(n.Target)
	case *ArrayExpr:
		for _, el := range n.Elements {
			if flattenExprHasSubquery(el) {
				return true
			}
		}
		return false
	case *SubscriptExpr:
		return flattenExprHasSubquery(n.Target) || flattenExprHasSubquery(n.Index)
	case *CaseExpr:
		if flattenExprHasSubquery(n.Operand) || flattenExprHasSubquery(n.Else) {
			return true
		}
		for _, w := range n.Whens {
			if flattenExprHasSubquery(w.Cond) || flattenExprHasSubquery(w.Result) {
				return true
			}
		}
		return false
	case *FuncExpr:
		for _, a := range n.Args {
			if flattenExprHasSubquery(a) {
				return true
			}
		}
		for _, ob := range n.OrderBy {
			if flattenExprHasSubquery(ob.Expr) {
				return true
			}
		}
		for _, ob := range n.WithinGroup {
			if flattenExprHasSubquery(ob.Expr) {
				return true
			}
		}
		return false
	case *WindowExpr:
		if flattenExprHasSubquery(n.Func) {
			return true
		}
		if n.Over != nil {
			for _, pb := range n.Over.PartitionBy {
				if flattenExprHasSubquery(pb) {
					return true
				}
			}
			for _, ob := range n.Over.OrderBy {
				if flattenExprHasSubquery(ob.Expr) {
					return true
				}
			}
			if n.Over.Frame != nil {
				if flattenExprHasSubquery(n.Over.Frame.Start.Offset) ||
					flattenExprHasSubquery(n.Over.Frame.End.Offset) {
					return true
				}
			}
		}
		return false
	default:
		return false
	}
}

func exprHasEvalRiskForFilterReorder(e Expr) bool {
	if e == nil {
		return false
	}
	switch n := e.(type) {
	case *BinaryExpr:
		if n.Op == query.OpDiv || n.Op == query.OpMod {
			return true
		}
		return exprHasEvalRiskForFilterReorder(n.Left) || exprHasEvalRiskForFilterReorder(n.Right)
	case *UnaryExpr:
		return exprHasEvalRiskForFilterReorder(n.Child)
	case *CastExpr:
		return true
	case *InExpr:
		if exprHasEvalRiskForFilterReorder(n.Child) {
			return true
		}
		for _, it := range n.List {
			if exprHasEvalRiskForFilterReorder(it) {
				return true
			}
		}
		return false
	case *BetweenExpr:
		return exprHasEvalRiskForFilterReorder(n.Child) || exprHasEvalRiskForFilterReorder(n.Low) || exprHasEvalRiskForFilterReorder(n.High)
	case *LikeExpr:
		return exprHasEvalRiskForFilterReorder(n.Child) || exprHasEvalRiskForFilterReorder(n.Pattern)
	case *JSONPathExpr:
		return exprHasEvalRiskForFilterReorder(n.Target)
	case *ArrayExpr:
		for _, el := range n.Elements {
			if exprHasEvalRiskForFilterReorder(el) {
				return true
			}
		}
		return false
	case *SubscriptExpr:
		return exprHasEvalRiskForFilterReorder(n.Target) || exprHasEvalRiskForFilterReorder(n.Index)
	case *CaseExpr:
		if exprHasEvalRiskForFilterReorder(n.Operand) || exprHasEvalRiskForFilterReorder(n.Else) {
			return true
		}
		for _, w := range n.Whens {
			if exprHasEvalRiskForFilterReorder(w.Cond) || exprHasEvalRiskForFilterReorder(w.Result) {
				return true
			}
		}
		return false
	case *IdentExpr, *LiteralExpr, *ParamExpr:
		return false
	case *FuncExpr:
		// Fail closed on functions (e.g. MOD, SQRT, LOG, TO_DATE) that may error
		// on rows filtered out by inner.Where.
		return true
	default:
		return true
	}
}

func exprHasUnsafeBaseColRef(e Expr, isSafeRef func(string) bool) bool {
	if e == nil {
		return false
	}
	switch n := e.(type) {
	case *IdentExpr:
		if len(n.Parts) == 0 {
			return false
		}
		return !isSafeRef(n.Parts[len(n.Parts)-1])
	case *BinaryExpr:
		return exprHasUnsafeBaseColRef(n.Left, isSafeRef) || exprHasUnsafeBaseColRef(n.Right, isSafeRef)
	case *UnaryExpr:
		return exprHasUnsafeBaseColRef(n.Child, isSafeRef)
	case *CastExpr:
		return exprHasUnsafeBaseColRef(n.Expr, isSafeRef)
	case *InExpr:
		if exprHasUnsafeBaseColRef(n.Child, isSafeRef) {
			return true
		}
		for _, it := range n.List {
			if exprHasUnsafeBaseColRef(it, isSafeRef) {
				return true
			}
		}
		return false
	case *BetweenExpr:
		return exprHasUnsafeBaseColRef(n.Child, isSafeRef) || exprHasUnsafeBaseColRef(n.Low, isSafeRef) || exprHasUnsafeBaseColRef(n.High, isSafeRef)
	case *LikeExpr:
		return exprHasUnsafeBaseColRef(n.Child, isSafeRef) || exprHasUnsafeBaseColRef(n.Pattern, isSafeRef)
	case *JSONPathExpr:
		return exprHasUnsafeBaseColRef(n.Target, isSafeRef)
	case *ArrayExpr:
		for _, el := range n.Elements {
			if exprHasUnsafeBaseColRef(el, isSafeRef) {
				return true
			}
		}
		return false
	case *SubscriptExpr:
		return exprHasUnsafeBaseColRef(n.Target, isSafeRef) || exprHasUnsafeBaseColRef(n.Index, isSafeRef)
	case *CaseExpr:
		if exprHasUnsafeBaseColRef(n.Operand, isSafeRef) || exprHasUnsafeBaseColRef(n.Else, isSafeRef) {
			return true
		}
		for _, w := range n.Whens {
			if exprHasUnsafeBaseColRef(w.Cond, isSafeRef) || exprHasUnsafeBaseColRef(w.Result, isSafeRef) {
				return true
			}
		}
		return false
	case *FuncExpr:
		for _, a := range n.Args {
			if exprHasUnsafeBaseColRef(a, isSafeRef) {
				return true
			}
		}
		for _, ob := range n.OrderBy {
			if exprHasUnsafeBaseColRef(ob.Expr, isSafeRef) {
				return true
			}
		}
		for _, ob := range n.WithinGroup {
			if exprHasUnsafeBaseColRef(ob.Expr, isSafeRef) {
				return true
			}
		}
		return false
	case *WindowExpr:
		if exprHasUnsafeBaseColRef(n.Func, isSafeRef) {
			return true
		}
		if n.Over != nil {
			for _, pb := range n.Over.PartitionBy {
				if exprHasUnsafeBaseColRef(pb, isSafeRef) {
					return true
				}
			}
			for _, ob := range n.Over.OrderBy {
				if exprHasUnsafeBaseColRef(ob.Expr, isSafeRef) {
					return true
				}
			}
			if n.Over.Frame != nil {
				if exprHasUnsafeBaseColRef(n.Over.Frame.Start.Offset, isSafeRef) ||
					exprHasUnsafeBaseColRef(n.Over.Frame.End.Offset, isSafeRef) {
					return true
				}
			}
		}
		return false
	default:
		return false
	}
}

// selectItemLabels returns (topLabel, derivedLabel) matching defaultExprName
// and normalizeDerivedMemTable shortening rules for unaliased multi-part idents.
func selectItemLabels(item SelectItem, fallback string) (topLabel, derivedLabel string) {
	if item.Alias != "" {
		return item.Alias, item.Alias
	}
	topLabel = defaultExprName(item.Expr, fallback)
	if id, ok := item.Expr.(*IdentExpr); ok && len(id.Parts) > 1 {
		return topLabel, id.Parts[len(id.Parts)-1]
	}
	return topLabel, topLabel
}

// flattenExprIsProvablyNonFallible reports whether an unused inner derived
// projection can safely be dropped without skipping compile-time or runtime
// validation errors (e.g. CAST('not-a-uuid' AS UUID), out-of-range $99 params,
// division, functions, or non-total comparisons such as uuid_col = 'invalid').
func flattenExprIsProvablyNonFallible(e Expr) bool {
	if e == nil {
		return true
	}
	switch n := e.(type) {
	case *IdentExpr, *LiteralExpr:
		return true
	case *UnaryExpr:
		if n.Op == query.OpIsNull || n.Op == query.OpIsNotNull {
			return flattenExprIsProvablyNonFallible(n.Child)
		}
		return false
	default:
		return false
	}
}

type derivedSubst struct {
	derivedAlias string
	innerMap     map[string]Expr
	usedCols     map[string]bool
	budget       *flattenCloneBudget
	ok           bool
}

func (s *derivedSubst) expr(e Expr) Expr {
	if e == nil || !s.ok {
		return nil
	}
	switch n := e.(type) {
	case *IdentExpr:
		var col string
		switch len(n.Parts) {
		case 1:
			col = n.Parts[0]
		case 2:
			if s.derivedAlias == "" || n.Parts[0] != s.derivedAlias {
				s.ok = false
				return nil
			}
			col = n.Parts[1]
		default:
			s.ok = false
			return nil
		}
		repl, found := s.innerMap[col]
		if !found {
			s.ok = false
			return nil
		}
		s.usedCols[col] = true
		cloned, ok := cloneASTExprWithBudget(repl, s.budget)
		if !ok {
			s.ok = false
			return nil
		}
		return cloned
	case *LiteralExpr, *ParamExpr:
		return e
	case *BinaryExpr:
		l := s.expr(n.Left)
		r := s.expr(n.Right)
		if !s.ok {
			return nil
		}
		if l == n.Left && r == n.Right {
			return n
		}
		return &BinaryExpr{Op: n.Op, Left: l, Right: r}
	case *UnaryExpr:
		ch := s.expr(n.Child)
		if !s.ok {
			return nil
		}
		if ch == n.Child {
			return n
		}
		return &UnaryExpr{Op: n.Op, Child: ch}
	case *CastExpr:
		ch := s.expr(n.Expr)
		if !s.ok {
			return nil
		}
		if ch == n.Expr {
			return n
		}
		return &CastExpr{Expr: ch, TargetType: n.TargetType}
	case *InExpr:
		ch := s.expr(n.Child)
		if !s.ok {
			return nil
		}
		changed := ch != n.Child
		list := make([]Expr, len(n.List))
		for i, it := range n.List {
			ri := s.expr(it)
			if !s.ok {
				return nil
			}
			if ri != it {
				changed = true
			}
			list[i] = ri
		}
		if !changed {
			return n
		}
		return &InExpr{Child: ch, List: list, Negated: n.Negated}
	case *BetweenExpr:
		ch := s.expr(n.Child)
		lo := s.expr(n.Low)
		hi := s.expr(n.High)
		if !s.ok {
			return nil
		}
		if ch == n.Child && lo == n.Low && hi == n.High {
			return n
		}
		return &BetweenExpr{Child: ch, Low: lo, High: hi, Negated: n.Negated}
	case *LikeExpr:
		ch := s.expr(n.Child)
		pat := s.expr(n.Pattern)
		if !s.ok {
			return nil
		}
		if ch == n.Child && pat == n.Pattern {
			return n
		}
		return &LikeExpr{Child: ch, Pattern: pat, CaseInsensitive: n.CaseInsensitive, Negated: n.Negated}
	case *JSONPathExpr:
		t := s.expr(n.Target)
		if !s.ok {
			return nil
		}
		if t == n.Target {
			return n
		}
		return &JSONPathExpr{Target: t, Path: n.Path, AsText: n.AsText}
	case *ArrayExpr:
		changed := false
		elems := make([]Expr, len(n.Elements))
		for i, el := range n.Elements {
			re := s.expr(el)
			if !s.ok {
				return nil
			}
			if re != el {
				changed = true
			}
			elems[i] = re
		}
		if !changed {
			return n
		}
		return &ArrayExpr{Elements: elems}
	case *SubscriptExpr:
		t := s.expr(n.Target)
		idx := s.expr(n.Index)
		if !s.ok {
			return nil
		}
		if t == n.Target && idx == n.Index {
			return n
		}
		return &SubscriptExpr{Target: t, Index: idx}
	case *CaseExpr:
		op := s.expr(n.Operand)
		el := s.expr(n.Else)
		if !s.ok {
			return nil
		}
		changed := op != n.Operand || el != n.Else
		whens := make([]CaseWhen, len(n.Whens))
		for i, w := range n.Whens {
			c := s.expr(w.Cond)
			r := s.expr(w.Result)
			if !s.ok {
				return nil
			}
			if c != w.Cond || r != w.Result {
				changed = true
			}
			whens[i] = CaseWhen{Cond: c, Result: r}
		}
		if !changed {
			return n
		}
		return &CaseExpr{Operand: op, Whens: whens, Else: el}
	case *FuncExpr:
		changed := false
		args := make([]Expr, len(n.Args))
		for i, a := range n.Args {
			ra := s.expr(a)
			if !s.ok {
				return nil
			}
			if ra != a {
				changed = true
			}
			args[i] = ra
		}
		var orderBy []OrderByItem
		if len(n.OrderBy) > 0 {
			orderBy = make([]OrderByItem, len(n.OrderBy))
			for i, ob := range n.OrderBy {
				re := s.expr(ob.Expr)
				if !s.ok {
					return nil
				}
				if re != ob.Expr {
					changed = true
				}
				orderBy[i] = OrderByItem{
					Expr:          re,
					Desc:          ob.Desc,
					NullsLast:     ob.NullsLast,
					HasNullsOrder: ob.HasNullsOrder,
				}
			}
		}
		var withinGroup []OrderByItem
		if len(n.WithinGroup) > 0 {
			withinGroup = make([]OrderByItem, len(n.WithinGroup))
			for i, ob := range n.WithinGroup {
				re := s.expr(ob.Expr)
				if !s.ok {
					return nil
				}
				if re != ob.Expr {
					changed = true
				}
				withinGroup[i] = OrderByItem{
					Expr:          re,
					Desc:          ob.Desc,
					NullsLast:     ob.NullsLast,
					HasNullsOrder: ob.HasNullsOrder,
				}
			}
		}
		if !changed {
			return n
		}
		cp := *n
		cp.Args = args
		if len(n.OrderBy) > 0 {
			cp.OrderBy = orderBy
		}
		if len(n.WithinGroup) > 0 {
			cp.WithinGroup = withinGroup
		}
		return &cp
	case *WindowExpr:
		var newFn *FuncExpr
		changed := false
		if n.Func != nil {
			rf := s.expr(n.Func)
			if !s.ok {
				return nil
			}
			var ok bool
			newFn, ok = rf.(*FuncExpr)
			if !ok {
				s.ok = false
				return nil
			}
			if newFn != n.Func {
				changed = true
			}
		}
		var newOver *WindowSpec
		if n.Over != nil {
			over := *n.Over
			overChanged := false
			if len(n.Over.PartitionBy) > 0 {
				pb := make([]Expr, len(n.Over.PartitionBy))
				for i, p := range n.Over.PartitionBy {
					rp := s.expr(p)
					if !s.ok {
						return nil
					}
					if rp != p {
						overChanged = true
					}
					pb[i] = rp
				}
				over.PartitionBy = pb
			}
			if len(n.Over.OrderBy) > 0 {
				obs := make([]OrderByItem, len(n.Over.OrderBy))
				for i, ob := range n.Over.OrderBy {
					re := s.expr(ob.Expr)
					if !s.ok {
						return nil
					}
					if re != ob.Expr {
						overChanged = true
					}
					obs[i] = OrderByItem{
						Expr:          re,
						Desc:          ob.Desc,
						NullsLast:     ob.NullsLast,
						HasNullsOrder: ob.HasNullsOrder,
					}
				}
				over.OrderBy = obs
			}
			if n.Over.Frame != nil {
				fr := *n.Over.Frame
				if fr.Start.Offset != nil {
					ro := s.expr(fr.Start.Offset)
					if !s.ok {
						return nil
					}
					if ro != fr.Start.Offset {
						overChanged = true
					}
					fr.Start.Offset = ro
				}
				if fr.End.Offset != nil {
					ro := s.expr(fr.End.Offset)
					if !s.ok {
						return nil
					}
					if ro != fr.End.Offset {
						overChanged = true
					}
					fr.End.Offset = ro
				}
				if overChanged {
					over.Frame = &fr
				}
			}
			if overChanged {
				changed = true
				newOver = &over
			} else {
				newOver = n.Over
			}
		}
		if !changed {
			return n
		}
		return &WindowExpr{Func: newFn, Over: newOver}
	default:
		// Fail closed on any unexpected AST node (incl. subqueries, custom nodes).
		s.ok = false
		return nil
	}
}

func cloneASTExprWithBudget(e Expr, budget *flattenCloneBudget) (Expr, bool) {
	if e == nil {
		return nil, true
	}
	if !budget.take() {
		return nil, false
	}
	switch n := e.(type) {
	case *IdentExpr:
		cp := *n
		cp.Parts = append([]string(nil), n.Parts...)
		if len(n.quotedParts) > 0 {
			cp.quotedParts = append([]bool(nil), n.quotedParts...)
		}
		return &cp, true
	case *LiteralExpr, *ParamExpr:
		return e, true
	case *BinaryExpr:
		l, ok := cloneASTExprWithBudget(n.Left, budget)
		if !ok {
			return nil, false
		}
		r, ok := cloneASTExprWithBudget(n.Right, budget)
		if !ok {
			return nil, false
		}
		return &BinaryExpr{Op: n.Op, Left: l, Right: r}, true
	case *UnaryExpr:
		ch, ok := cloneASTExprWithBudget(n.Child, budget)
		if !ok {
			return nil, false
		}
		return &UnaryExpr{Op: n.Op, Child: ch}, true
	case *CastExpr:
		ch, ok := cloneASTExprWithBudget(n.Expr, budget)
		if !ok {
			return nil, false
		}
		return &CastExpr{Expr: ch, TargetType: n.TargetType}, true
	case *InExpr:
		ch, ok := cloneASTExprWithBudget(n.Child, budget)
		if !ok {
			return nil, false
		}
		list := make([]Expr, len(n.List))
		for i, it := range n.List {
			ri, ok := cloneASTExprWithBudget(it, budget)
			if !ok {
				return nil, false
			}
			list[i] = ri
		}
		return &InExpr{Child: ch, List: list, Negated: n.Negated}, true
	case *BetweenExpr:
		ch, ok := cloneASTExprWithBudget(n.Child, budget)
		if !ok {
			return nil, false
		}
		lo, ok := cloneASTExprWithBudget(n.Low, budget)
		if !ok {
			return nil, false
		}
		hi, ok := cloneASTExprWithBudget(n.High, budget)
		if !ok {
			return nil, false
		}
		return &BetweenExpr{Child: ch, Low: lo, High: hi, Negated: n.Negated}, true
	case *LikeExpr:
		ch, ok := cloneASTExprWithBudget(n.Child, budget)
		if !ok {
			return nil, false
		}
		pat, ok := cloneASTExprWithBudget(n.Pattern, budget)
		if !ok {
			return nil, false
		}
		return &LikeExpr{Child: ch, Pattern: pat, CaseInsensitive: n.CaseInsensitive, Negated: n.Negated}, true
	case *JSONPathExpr:
		t, ok := cloneASTExprWithBudget(n.Target, budget)
		if !ok {
			return nil, false
		}
		return &JSONPathExpr{Target: t, Path: append([]string(nil), n.Path...), AsText: n.AsText}, true
	case *ArrayExpr:
		elems := make([]Expr, len(n.Elements))
		for i, el := range n.Elements {
			re, ok := cloneASTExprWithBudget(el, budget)
			if !ok {
				return nil, false
			}
			elems[i] = re
		}
		return &ArrayExpr{Elements: elems}, true
	case *SubscriptExpr:
		t, ok := cloneASTExprWithBudget(n.Target, budget)
		if !ok {
			return nil, false
		}
		idx, ok := cloneASTExprWithBudget(n.Index, budget)
		if !ok {
			return nil, false
		}
		return &SubscriptExpr{Target: t, Index: idx}, true
	case *CaseExpr:
		op, ok := cloneASTExprWithBudget(n.Operand, budget)
		if !ok {
			return nil, false
		}
		el, ok := cloneASTExprWithBudget(n.Else, budget)
		if !ok {
			return nil, false
		}
		whens := make([]CaseWhen, len(n.Whens))
		for i, w := range n.Whens {
			c, ok := cloneASTExprWithBudget(w.Cond, budget)
			if !ok {
				return nil, false
			}
			r, ok := cloneASTExprWithBudget(w.Result, budget)
			if !ok {
				return nil, false
			}
			whens[i] = CaseWhen{Cond: c, Result: r}
		}
		return &CaseExpr{Operand: op, Whens: whens, Else: el}, true
	case *FuncExpr:
		cp := *n
		if len(n.Args) > 0 {
			cp.Args = make([]Expr, len(n.Args))
			for i, a := range n.Args {
				ra, ok := cloneASTExprWithBudget(a, budget)
				if !ok {
					return nil, false
				}
				cp.Args[i] = ra
			}
		}
		if len(n.OrderBy) > 0 {
			cp.OrderBy = make([]OrderByItem, len(n.OrderBy))
			for i, ob := range n.OrderBy {
				re, ok := cloneASTExprWithBudget(ob.Expr, budget)
				if !ok {
					return nil, false
				}
				cp.OrderBy[i] = OrderByItem{
					Expr:          re,
					Desc:          ob.Desc,
					NullsLast:     ob.NullsLast,
					HasNullsOrder: ob.HasNullsOrder,
				}
			}
		}
		if len(n.WithinGroup) > 0 {
			cp.WithinGroup = make([]OrderByItem, len(n.WithinGroup))
			for i, ob := range n.WithinGroup {
				re, ok := cloneASTExprWithBudget(ob.Expr, budget)
				if !ok {
					return nil, false
				}
				cp.WithinGroup[i] = OrderByItem{
					Expr:          re,
					Desc:          ob.Desc,
					NullsLast:     ob.NullsLast,
					HasNullsOrder: ob.HasNullsOrder,
				}
			}
		}
		return &cp, true
	default:
		return e, true
	}
}
